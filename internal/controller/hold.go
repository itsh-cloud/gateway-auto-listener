package controller

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"
)

const (
	// heldAnnotationPrefix marks a listener taken off the Gateway because its certificate
	// cannot be issued, as `<prefix><listenerName>` on the Gateway. The value is the owning
	// route's generation when the hold began, so any later change to the route releases it.
	heldAnnotationPrefix = "gateway-auto-listener.itsh.dev/held."

	// holdRecheckInterval is how often every managed route is reconciled again while holds
	// are enabled: certificate expiry and DNS changes raise no event the controller watches.
	holdRecheckInterval = 15 * time.Minute

	// dnsCacheTTL bounds how often one hostname is resolved. Every Gateway event reconciles
	// every route, so without it a held listener would be resolved on each of them.
	dnsCacheTTL      = 5 * time.Minute
	dnsLookupTimeout = 5 * time.Second
)

// CertificateGVK is cert-manager's Certificate. It is read as unstructured so the
// controller does not depend on cert-manager's API module.
var CertificateGVK = schema.GroupVersionKind{Group: "cert-manager.io", Version: "v1", Kind: "Certificate"}

// HostResolver resolves a hostname to its addresses. *net.Resolver satisfies it.
type HostResolver interface {
	LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
}

type dnsVerdict int

const (
	dnsUnknown   dnsVerdict = iota // the lookup failed, or the Gateway publishes no address
	dnsGateway                     // at least one address is the Gateway's
	dnsElsewhere                   // the name does not exist, or none of its addresses is the Gateway's
)

type dnsAnswer struct {
	addrs    []net.IP
	notFound bool
	err      error
	at       time.Time
}

func (a dnsAnswer) verdict(gateway []net.IP) dnsVerdict {
	if a.err != nil || len(gateway) == 0 {
		return dnsUnknown
	}
	for _, ip := range a.addrs {
		for _, g := range gateway {
			if ip.Equal(g) {
				return dnsGateway
			}
		}
	}
	return dnsElsewhere
}

func (a dnsAnswer) String() string {
	if a.notFound || len(a.addrs) == 0 {
		return "no address"
	}
	out := make([]string, len(a.addrs))
	for i, ip := range a.addrs {
		out[i] = ip.String()
	}
	return strings.Join(out, ", ")
}

func (r *HTTPRouteReconciler) now() time.Time {
	if r.clock != nil {
		return r.clock()
	}
	return time.Now()
}

// resolve looks hostname up, reusing an answer younger than dnsCacheTTL. fresh reports
// whether this call did the lookup.
func (r *HTTPRouteReconciler) resolve(ctx context.Context, hostname string) (answer dnsAnswer, fresh bool) {
	now := r.now()
	if v, ok := r.dnsAnswers.Load(hostname); ok {
		if cached := v.(dnsAnswer); now.Sub(cached.at) < dnsCacheTTL {
			return cached, false
		}
	}

	lookupCtx, cancel := context.WithTimeout(ctx, dnsLookupTimeout)
	defer cancel()
	// The trailing dot skips the pod's search domains.
	addrs, err := r.Resolver.LookupIPAddr(lookupCtx, hostname+".")
	answer = dnsAnswer{at: now}
	var dnsErr *net.DNSError
	switch {
	case err == nil:
		for _, a := range addrs {
			answer.addrs = append(answer.addrs, a.IP)
		}
	case errors.As(err, &dnsErr) && dnsErr.IsNotFound:
		answer.notFound = true
	default:
		answer.err = err
	}
	r.dnsAnswers.Store(hostname, answer)
	return answer, true
}

// gatewayAddresses returns the IP addresses in the Gateway's status.
func gatewayAddresses(gw *gatewayv1.Gateway) []net.IP {
	var out []net.IP
	for _, a := range gw.Status.Addresses {
		if a.Type != nil && *a.Type != gatewayv1.IPAddressType {
			continue
		}
		if ip := net.ParseIP(a.Value); ip != nil {
			out = append(out, ip)
		}
	}
	return out
}

// certificateInvalidSince returns when a cert-manager Certificate stopped being valid: its
// notAfter once that has passed, or its creation if it was never issued. It is zero while
// the Certificate is Ready or still valid. A released listener gets a new Certificate that
// finds the expired Secret, so a Certificate counts from its creation at the earliest:
// otherwise it would be held again before cert-manager had tried to issue it.
func certificateInvalidSince(u *unstructured.Unstructured, now time.Time) time.Time {
	conditions, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
	for _, c := range conditions {
		if m, ok := c.(map[string]any); ok && m["type"] == "Ready" && m["status"] == "True" {
			return time.Time{}
		}
	}
	created := u.GetCreationTimestamp().Time
	notAfter, found, _ := unstructured.NestedString(u.Object, "status", "notAfter")
	if !found {
		return created
	}
	// An unparsable notAfter leaves the certificate counted as valid.
	expiry, err := time.Parse(time.RFC3339, notAfter)
	if err != nil || expiry.After(now) {
		return time.Time{}
	}
	if created.After(expiry) {
		return created
	}
	return expiry
}

// listenerInvalidSince returns certificateInvalidSince for the Certificate cert-manager keeps
// for a listener, which it names after the listener's Secret. It is zero when the listener
// has no Secret in the Gateway's namespace or no Certificate exists for it.
func (r *HTTPRouteReconciler) listenerInvalidSince(ctx context.Context, l *gatewayv1.Listener) (time.Time, error) {
	if l.TLS == nil || len(l.TLS.CertificateRefs) != 1 {
		return time.Time{}, nil
	}
	ref := l.TLS.CertificateRefs[0]
	if ref.Namespace != nil && string(*ref.Namespace) != r.GatewayNamespace {
		return time.Time{}, nil
	}
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(CertificateGVK)
	if err := r.Get(ctx, types.NamespacedName{Namespace: r.GatewayNamespace, Name: string(ref.Name)}, u); err != nil {
		return time.Time{}, client.IgnoreNotFound(err)
	}
	return certificateInvalidSince(u, r.now()), nil
}

// holdListeners decides which of the route's listeners stay off the Gateway because their
// certificate cannot be issued, and records holds and releases in gw's annotations.
// current is the set of listener names the route validly claims. It returns the held
// listener names and whether gw's annotations changed.
//
// A listener is held once its certificate has not been valid for HoldAfter and its
// hostname resolves only to addresses that are not the Gateway's, or does not exist. A
// certificate can renew through a proxy in front of the cluster, so DNS alone never
// holds. A hold ends when the hostname resolves to the Gateway or the route changes.
func (r *HTTPRouteReconciler) holdListeners(ctx context.Context, route *gatewayv1.HTTPRoute, gw *gatewayv1.Gateway, current map[string]bool) (held map[string]bool, changed bool) {
	log := log.FromContext(ctx)
	held = make(map[string]bool)
	if gw.Annotations == nil {
		gw.Annotations = make(map[string]string)
	}
	ownerKey := routeOwnerKey(route.Namespace, route.Name)
	generation := strconv.FormatInt(route.Generation, 10)
	gatewayIPs := gatewayAddresses(gw)
	listeners := make(map[string]*gatewayv1.Listener, len(gw.Spec.Listeners))
	for i := range gw.Spec.Listeners {
		listeners[string(gw.Spec.Listeners[i].Name)] = &gw.Spec.Listeners[i]
	}

	seen := make(map[string]bool)
	for _, h := range route.Spec.Hostnames {
		hostname := string(h)
		name := hostnameToListenerName(hostname)
		if seen[name] || !current[name] || gw.Annotations[ownerAnnotationPrefix+name] != ownerKey {
			continue
		}
		seen[name] = true
		heldKey := heldAnnotationPrefix + name
		// A wildcard name cannot be resolved, and its certificate needs DNS-01 anyway.
		holdable := r.HoldAfter > 0 && !strings.HasPrefix(hostname, "*.")

		if heldGeneration, isHeld := gw.Annotations[heldKey]; isHeld {
			var reason string
			switch {
			case !holdable:
				reason = "holds are disabled for this listener"
			case heldGeneration != generation:
				reason = "the route changed"
			default:
				answer, fresh := r.resolve(ctx, hostname)
				verdict := answer.verdict(gatewayIPs)
				if verdict == dnsGateway {
					reason = "the hostname resolves to the Gateway"
				} else if fresh && verdict == dnsElsewhere {
					r.Recorder.Eventf(route, nil, corev1.EventTypeWarning, "ListenerHeld", "Hold",
						"listener for %s is held: the hostname resolves to %s, not to this Gateway; it returns once the hostname resolves to the Gateway or the route changes",
						hostname, answer)
				}
			}
			if reason == "" {
				held[name] = true
				continue
			}
			delete(gw.Annotations, heldKey)
			changed = true
			log.Info("releasing held listener", "listener", name, "reason", reason)
			r.Recorder.Eventf(route, nil, corev1.EventTypeNormal, "ListenerReleased", "Release",
				"listener for %s restored: %s", hostname, reason)
			continue
		}

		l := listeners[name]
		if !holdable || l == nil {
			continue
		}
		invalidSince, err := r.listenerInvalidSince(ctx, l)
		if err != nil {
			log.Error(err, "failed to read the listener's certificate", "listener", name)
			continue
		}
		if invalidSince.IsZero() || r.now().Sub(invalidSince) < r.HoldAfter {
			continue
		}
		answer, _ := r.resolve(ctx, hostname)
		if answer.verdict(gatewayIPs) != dnsElsewhere {
			continue
		}
		gw.Annotations[heldKey] = generation
		held[name] = true
		changed = true
		since := invalidSince.UTC().Format(time.RFC3339)
		log.Info("holding listener", "listener", name, "hostname", hostname, "invalidSince", since, "addresses", answer.String())
		r.Recorder.Eventf(route, nil, corev1.EventTypeWarning, "ListenerHeld", "Hold",
			"listener for %s is held: its certificate has not been valid since %s and the hostname resolves to %s, not to this Gateway; it returns once the hostname resolves to the Gateway or the route changes",
			hostname, since, answer)
	}
	return held, changed
}
