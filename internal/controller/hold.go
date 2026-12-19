package controller

import (
	"context"
	"fmt"
	"net"
	"slices"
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
	// route's UID and generation when the hold began, so any later change to the route, or
	// another route under the same name, releases it.
	heldAnnotationPrefix = "gateway-auto-listener.itsh.dev/held."

	// holdRecheckInterval is how often every managed route is reconciled again while holds
	// are enabled: certificate expiry and DNS changes raise no event the controller watches.
	holdRecheckInterval = 15 * time.Minute
)

// CertificateGVK is cert-manager's Certificate. It is read as unstructured so the
// controller does not depend on cert-manager's API module.
var CertificateGVK = schema.GroupVersionKind{Group: "cert-manager.io", Version: "v1", Kind: "Certificate"}

func (r *HTTPRouteReconciler) now() time.Time {
	if r.clock != nil {
		return r.clock()
	}
	return time.Now()
}

func (r *HTTPRouteReconciler) dnsAnswers() *dnsCache {
	r.dnsOnce.Do(func() { r.dns = newDNSCache(r.Resolver, r.now) })
	return r.dns
}

// holdMark is the value of a held annotation for route.
func holdMark(route *gatewayv1.HTTPRoute) string {
	return string(route.UID) + "/" + strconv.FormatInt(route.Generation, 10)
}

// routeEvent is an event for the reconciled route, recorded once the Gateway write it
// describes has succeeded.
type routeEvent struct {
	eventtype, reason, action, note string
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
// claimed maps each listener name the route validly claims to its validated hostname. It
// returns the held listener names, whether gw's annotations changed, and the events to
// record once gw is written.
//
// A listener is held once its certificate has not been valid for HoldAfter and its
// hostname resolves only to addresses that are not the Gateway's, or does not exist. A
// certificate can renew through a proxy in front of the cluster, so DNS alone never
// holds. A hold ends when the hostname resolves to the Gateway or the route changes.
func (r *HTTPRouteReconciler) holdListeners(ctx context.Context, route *gatewayv1.HTTPRoute, gw *gatewayv1.Gateway, claimed map[string]string) (held map[string]bool, changed bool, events []routeEvent) {
	log := log.FromContext(ctx)
	held = make(map[string]bool)
	if gw.Annotations == nil {
		gw.Annotations = make(map[string]string)
	}
	ownerKey := routeOwnerKey(route.Namespace, route.Name)
	mark := holdMark(route)
	gatewayIPs := gatewayAddresses(gw)
	listeners := make(map[string]*gatewayv1.Listener, len(gw.Spec.Listeners))
	for i := range gw.Spec.Listeners {
		listeners[string(gw.Spec.Listeners[i].Name)] = &gw.Spec.Listeners[i]
	}

	names := make([]string, 0, len(claimed))
	for name := range claimed {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		hostname := claimed[name]
		// Holds act only on names the Gateway records as this route's; an adopted name waits for its owner annotation.
		if gw.Annotations[ownerAnnotationPrefix+name] != ownerKey {
			continue
		}
		heldKey := heldAnnotationPrefix + name
		// A wildcard name cannot be resolved, and its certificate needs DNS-01 anyway.
		holdable := r.HoldAfter > 0 && !strings.HasPrefix(hostname, "*.")

		if heldMark, isHeld := gw.Annotations[heldKey]; isHeld {
			var reason string
			switch {
			case !holdable:
				reason = "holds are disabled for this listener"
			case heldMark != mark:
				reason = "the route changed"
			default:
				answer, ok, first := r.dnsAnswers().get(hostname)
				verdict := answer.verdict(gatewayIPs)
				if ok && verdict == dnsGateway {
					reason = "the hostname resolves to the Gateway"
				} else if ok && first && verdict == dnsElsewhere {
					events = append(events, routeEvent{corev1.EventTypeWarning, "ListenerHeld", "Hold", fmt.Sprintf(
						"listener for %s is held: the hostname resolves to %s, not to this Gateway; it returns once the hostname resolves to the Gateway or the route changes",
						hostname, answer)})
				}
			}
			if reason == "" {
				held[name] = true
				continue
			}
			delete(gw.Annotations, heldKey)
			changed = true
			log.Info("releasing held listener", "listener", name, "reason", reason)
			events = append(events, routeEvent{corev1.EventTypeNormal, "ListenerReleased", "Release",
				fmt.Sprintf("listener for %s restored: %s", hostname, reason)})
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
		answer, ok, _ := r.dnsAnswers().get(hostname)
		if !ok || answer.verdict(gatewayIPs) != dnsElsewhere {
			continue
		}
		gw.Annotations[heldKey] = mark
		held[name] = true
		changed = true
		since := invalidSince.UTC().Format(time.RFC3339)
		log.Info("holding listener", "listener", name, "hostname", hostname, "invalidSince", since, "addresses", answer.String())
		events = append(events, routeEvent{corev1.EventTypeWarning, "ListenerHeld", "Hold", fmt.Sprintf(
			"listener for %s is held: its certificate has not been valid since %s and the hostname resolves to %s, not to this Gateway; it returns once the hostname resolves to the Gateway or the route changes",
			hostname, since, answer)})
	}
	return held, changed, events
}
