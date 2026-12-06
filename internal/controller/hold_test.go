package controller

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"
)

var holdNow = time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

const (
	holdGatewayIP   = "203.0.113.10"
	holdElsewhereIP = "198.51.100.7"
	holdHostname    = "app.shop.org"
	holdListener    = "https-app-shop-org"
	holdSecret      = "app-shop-org-tls"
	holdOwner       = "apps/web"
)

type fakeResolver struct {
	answers map[string][]string
	errs    map[string]error
	calls   int
}

func (f *fakeResolver) LookupIPAddr(_ context.Context, host string) ([]net.IPAddr, error) {
	f.calls++
	host = strings.TrimSuffix(host, ".")
	if err := f.errs[host]; err != nil {
		return nil, err
	}
	var out []net.IPAddr
	for _, a := range f.answers[host] {
		out = append(out, net.IPAddr{IP: net.ParseIP(a)})
	}
	return out, nil
}

func resolvesTo(addrs ...string) *fakeResolver {
	return &fakeResolver{answers: map[string][]string{holdHostname: addrs}}
}

func resolveFails(err error) *fakeResolver {
	return &fakeResolver{errs: map[string]error{holdHostname: err}}
}

// certificate returns a cert-manager Certificate for the test listener. An empty notAfter
// leaves the field out, as for a certificate that was never issued.
func certificate(ready bool, notAfter string, created time.Time) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(CertificateGVK)
	u.SetNamespace("nginx-gateway")
	u.SetName(holdSecret)
	u.SetCreationTimestamp(metav1.NewTime(created))
	status := "False"
	if ready {
		status = "True"
	}
	st := map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": status}}}
	if notAfter != "" {
		st["notAfter"] = notAfter
	}
	u.Object["status"] = st
	return u
}

func expiredCertificate(daysAgo int) *unstructured.Unstructured {
	notAfter := holdNow.Add(-time.Duration(daysAgo) * 24 * time.Hour).Format(time.RFC3339)
	return certificate(false, notAfter, holdNow.Add(-200*24*time.Hour))
}

func validCertificate() *unstructured.Unstructured {
	return certificate(true, holdNow.Add(60*24*time.Hour).Format(time.RFC3339), holdNow.Add(-30*24*time.Hour))
}

// holdGateway returns a Gateway publishing holdGatewayIP with the test listener owned by
// holdOwner.
func holdGateway() *gatewayv1.Gateway {
	gw := ownedListenerGateway(holdHostname, holdOwner)
	ns := gatewayv1.Namespace("nginx-gateway")
	gw.Spec.Listeners[0].TLS = &gatewayv1.ListenerTLSConfig{
		CertificateRefs: []gatewayv1.SecretObjectReference{{Name: holdSecret, Namespace: &ns}},
	}
	ipType := gatewayv1.IPAddressType
	gw.Status.Addresses = []gatewayv1.GatewayStatusAddress{{Type: &ipType, Value: holdGatewayIP}}
	return gw
}

// heldGateway returns holdGateway with its listener already held at generation.
func heldGateway(generation string) *gatewayv1.Gateway {
	gw := holdGateway()
	gw.Spec.Listeners = nil
	gw.Annotations[heldAnnotationPrefix+holdListener] = generation
	return gw
}

func holdRoute() *gatewayv1.HTTPRoute {
	route := certRoute("apps", "web", holdHostname)
	route.Finalizers = []string{finalizerName}
	route.Generation = 1
	return route
}

func newHoldReconciler(resolver HostResolver, objs []client.Object, certs ...*unstructured.Unstructured) (*HTTPRouteReconciler, *fakeEventRecorder) {
	all := append([]client.Object{}, objs...)
	for _, c := range certs {
		all = append(all, c)
	}
	recorder := newFakeEventRecorder(10)
	return &HTTPRouteReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme.Scheme).
			WithObjects(all...).WithStatusSubresource(objs...).Build(),
		Scheme:                     scheme.Scheme,
		Recorder:                   recorder,
		GatewayName:                "default",
		GatewayNamespace:           "nginx-gateway",
		AllowedHostnamesAnnotation: "gateway-auto-listener/allowed-hostnames",
		HoldAfter:                  14 * 24 * time.Hour,
		Resolver:                   resolver,
		clock:                      func() time.Time { return holdNow },
	}, recorder
}

func reconcileRoute(t *testing.T, r *HTTPRouteReconciler, namespace, name string) ctrl.Result {
	t.Helper()
	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: namespace, Name: name}})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	return res
}

func drainEvents(rec *fakeEventRecorder) []string {
	var out []string
	for {
		select {
		case e := <-rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

func assertHeld(t *testing.T, r *HTTPRouteReconciler) {
	t.Helper()
	gw := getGateway(t, r)
	if hasListener(gw, holdListener) {
		t.Errorf("expected the listener to be held off the Gateway, got %v", gw.Spec.Listeners)
	}
	if gw.Annotations[ownerAnnotationPrefix+holdListener] != holdOwner {
		t.Errorf("a held listener must stay owned by its route, got annotations %v", gw.Annotations)
	}
	if _, ok := gw.Annotations[heldAnnotationPrefix+holdListener]; !ok {
		t.Errorf("expected the held annotation, got %v", gw.Annotations)
	}
}

func assertServed(t *testing.T, r *HTTPRouteReconciler) {
	t.Helper()
	gw := getGateway(t, r)
	if !hasListener(gw, holdListener) {
		t.Errorf("expected the listener on the Gateway, got %v", gw.Spec.Listeners)
	}
	if v, ok := gw.Annotations[heldAnnotationPrefix+holdListener]; ok {
		t.Errorf("expected no held annotation, got %q", v)
	}
}

func TestHold_DeadCertificateWithHostnameElsewhereIsHeld(t *testing.T) {
	r, rec := newHoldReconciler(resolvesTo(holdElsewhereIP),
		[]client.Object{holdGateway(), holdRoute()}, expiredCertificate(20))

	res := reconcileRoute(t, r, "apps", "web")

	assertHeld(t, r)
	if got := getGateway(t, r).Annotations[heldAnnotationPrefix+holdListener]; got != "1" {
		t.Errorf("expected the hold to record route generation 1, got %q", got)
	}
	if res.RequeueAfter != holdRecheckInterval {
		t.Errorf("expected a recheck after %v, got %v", holdRecheckInterval, res.RequeueAfter)
	}
	events := drainEvents(rec)
	if len(events) != 1 || !strings.Contains(events[0], "ListenerHeld") || !strings.Contains(events[0], holdElsewhereIP) {
		t.Errorf("expected one ListenerHeld event naming the address, got %v", events)
	}
}

func TestHold_NonexistentHostnameIsHeld(t *testing.T) {
	r, _ := newHoldReconciler(resolveFails(&net.DNSError{Err: "no such host", Name: holdHostname, IsNotFound: true}),
		[]client.Object{holdGateway(), holdRoute()}, expiredCertificate(20))

	reconcileRoute(t, r, "apps", "web")

	assertHeld(t, r)
}

func TestHold_NeverIssuedCertificateCountsFromCreation(t *testing.T) {
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP),
		[]client.Object{holdGateway(), holdRoute()}, certificate(false, "", holdNow.Add(-15*24*time.Hour)))

	reconcileRoute(t, r, "apps", "web")

	assertHeld(t, r)
}

// A proxy in front of the cluster: the hostname resolves elsewhere, but the certificate
// renews through it.
func TestHold_ValidCertificateIsKeptWhateverDNSSays(t *testing.T) {
	resolver := resolvesTo(holdElsewhereIP)
	r, _ := newHoldReconciler(resolver, []client.Object{holdGateway(), holdRoute()}, validCertificate())

	reconcileRoute(t, r, "apps", "web")

	assertServed(t, r)
	if resolver.calls != 0 {
		t.Errorf("a valid certificate needs no lookup, got %d", resolver.calls)
	}
}

func TestHold_DeadCertificateForHostnameOnTheGatewayIsKept(t *testing.T) {
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP, holdGatewayIP),
		[]client.Object{holdGateway(), holdRoute()}, expiredCertificate(20))

	reconcileRoute(t, r, "apps", "web")

	assertServed(t, r)
}

func TestHold_FailedLookupNeverHolds(t *testing.T) {
	r, _ := newHoldReconciler(resolveFails(&net.DNSError{Err: "i/o timeout", Name: holdHostname, IsTimeout: true}),
		[]client.Object{holdGateway(), holdRoute()}, expiredCertificate(20))

	reconcileRoute(t, r, "apps", "web")

	assertServed(t, r)
}

func TestHold_GatewayWithoutAddressNeverHolds(t *testing.T) {
	gw := holdGateway()
	gw.Status.Addresses = nil
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{gw, holdRoute()}, expiredCertificate(20))

	reconcileRoute(t, r, "apps", "web")

	assertServed(t, r)
}

func TestHold_NotBeforeHoldAfter(t *testing.T) {
	resolver := resolvesTo(holdElsewhereIP)
	r, _ := newHoldReconciler(resolver, []client.Object{holdGateway(), holdRoute()}, expiredCertificate(13))

	reconcileRoute(t, r, "apps", "web")

	assertServed(t, r)
	if resolver.calls != 0 {
		t.Errorf("no lookup is needed before HoldAfter has passed, got %d", resolver.calls)
	}
}

func TestHold_DisabledByDefault(t *testing.T) {
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP),
		[]client.Object{holdGateway(), holdRoute()}, expiredCertificate(20))
	r.HoldAfter = 0

	res := reconcileRoute(t, r, "apps", "web")

	assertServed(t, r)
	if res.RequeueAfter != 0 {
		t.Errorf("expected no periodic recheck with holds disabled, got %v", res.RequeueAfter)
	}
}

func TestHold_WildcardHostnameIsNeverHeld(t *testing.T) {
	const wildcard = "*.shop.org"
	gw := ownedListenerGateway(wildcard, holdOwner)
	ns := gatewayv1.Namespace("nginx-gateway")
	gw.Spec.Listeners[0].TLS = &gatewayv1.ListenerTLSConfig{
		CertificateRefs: []gatewayv1.SecretObjectReference{{Name: holdSecret, Namespace: &ns}},
	}
	route := certRoute("apps", "web", wildcard)
	route.Finalizers = []string{finalizerName}
	resolver := resolvesTo(holdElsewhereIP)
	r, _ := newHoldReconciler(resolver, []client.Object{gw, route}, expiredCertificate(20))

	reconcileRoute(t, r, "apps", "web")

	if got := getGateway(t, r); !hasListener(got, hostnameToListenerName(wildcard)) {
		t.Errorf("expected the wildcard listener to stay, got %v", got.Spec.Listeners)
	}
	if resolver.calls != 0 {
		t.Errorf("a wildcard name must not be looked up, got %d", resolver.calls)
	}
}

// A route can only hold the listeners it owns: another tenant's route naming the same
// hostname leaves that listener alone.
func TestHold_ListenerOwnedByAnotherRouteIsNeverHeld(t *testing.T) {
	gw := holdGateway()
	gw.Annotations[ownerAnnotationPrefix+holdListener] = "other/site"
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{gw, holdRoute()}, expiredCertificate(20))

	reconcileRoute(t, r, "apps", "web")

	got := getGateway(t, r)
	if !hasListener(got, holdListener) {
		t.Errorf("expected the other route's listener to stay, got %v", got.Spec.Listeners)
	}
	if _, ok := got.Annotations[heldAnnotationPrefix+holdListener]; ok {
		t.Error("expected no hold on a listener the route does not own")
	}
}

func TestHold_StaysHeldWhileHostnameResolvesElsewhere(t *testing.T) {
	r, rec := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{heldGateway("1"), holdRoute()})

	res := reconcileRoute(t, r, "apps", "web")

	assertHeld(t, r)
	if res.RequeueAfter != holdRecheckInterval {
		t.Errorf("expected a recheck after %v, got %v", holdRecheckInterval, res.RequeueAfter)
	}
	if events := drainEvents(rec); len(events) != 1 || !strings.Contains(events[0], "ListenerHeld") {
		t.Errorf("expected the hold to be reported again on a fresh lookup, got %v", events)
	}
}

// A failed lookup keeps the hold, but says nothing about where the hostname points, so it
// is not reported as an answer.
func TestHold_StaysHeldQuietlyWhenLookupFails(t *testing.T) {
	r, rec := newHoldReconciler(resolveFails(&net.DNSError{Err: "i/o timeout", Name: holdHostname, IsTimeout: true}),
		[]client.Object{heldGateway("1"), holdRoute()})

	reconcileRoute(t, r, "apps", "web")

	assertHeld(t, r)
	if events := drainEvents(rec); len(events) != 0 {
		t.Errorf("expected no event for a failed lookup, got %v", events)
	}
}

func TestHold_ReleasedOnceHostnameResolvesToGateway(t *testing.T) {
	r, rec := newHoldReconciler(resolvesTo(holdGatewayIP), []client.Object{heldGateway("1"), holdRoute()})

	reconcileRoute(t, r, "apps", "web")

	assertServed(t, r)
	if gw := getGateway(t, r); gw.Annotations[ownerAnnotationPrefix+holdListener] != holdOwner {
		t.Errorf("expected the route to keep owning the listener, got %v", gw.Annotations)
	}
	if events := drainEvents(rec); len(events) != 1 || !strings.Contains(events[0], "ListenerReleased") {
		t.Errorf("expected one ListenerReleased event, got %v", events)
	}
}

func TestHold_ReleasedWhenRouteChanges(t *testing.T) {
	route := holdRoute()
	route.Generation = 2
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{heldGateway("1"), route})

	reconcileRoute(t, r, "apps", "web")

	assertServed(t, r)
}

// After a release cert-manager creates a new Certificate, which reads the old expired
// Secret. The listener must get a full HoldAfter for the new attempt, not be held again on
// the next reconcile.
func TestHold_ReleasedListenerGetsAFullGracePeriod(t *testing.T) {
	route := holdRoute()
	route.Generation = 2
	recreated := certificate(false, holdNow.Add(-100*24*time.Hour).Format(time.RFC3339), holdNow)
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{heldGateway("1"), route}, recreated)

	reconcileRoute(t, r, "apps", "web")
	reconcileRoute(t, r, "apps", "web")

	assertServed(t, r)
}

func TestHold_ReleasedWhenHoldsAreDisabled(t *testing.T) {
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{heldGateway("1"), holdRoute()})
	r.HoldAfter = 0

	reconcileRoute(t, r, "apps", "web")

	assertServed(t, r)
}

func TestHold_HostnameDroppedFromRouteClearsHold(t *testing.T) {
	route := holdRoute()
	route.Spec.Hostnames = []gatewayv1.Hostname{"other.shop.org"}
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{heldGateway("1"), route})

	reconcileRoute(t, r, "apps", "web")

	gw := getGateway(t, r)
	for _, key := range []string{ownerAnnotationPrefix + holdListener, heldAnnotationPrefix + holdListener} {
		if _, ok := gw.Annotations[key]; ok {
			t.Errorf("expected %s to be released with the hostname, got %v", key, gw.Annotations)
		}
	}
}

func TestHold_RouteDeletionClearsHold(t *testing.T) {
	route := holdRoute()
	deleting := metav1.NewTime(holdNow)
	route.DeletionTimestamp = &deleting
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{heldGateway("1"), route})

	reconcileRoute(t, r, "apps", "web")

	if gw := getGateway(t, r); len(gw.Annotations) != 0 {
		t.Errorf("expected the owner and held annotations to go with the route, got %v", gw.Annotations)
	}
}

func TestHold_LookupIsCached(t *testing.T) {
	resolver := resolvesTo(holdElsewhereIP)
	r, _ := newHoldReconciler(resolver, []client.Object{heldGateway("1"), holdRoute()})

	reconcileRoute(t, r, "apps", "web")
	reconcileRoute(t, r, "apps", "web")
	if resolver.calls != 1 {
		t.Fatalf("expected one lookup within the cache TTL, got %d", resolver.calls)
	}

	r.clock = func() time.Time { return holdNow.Add(dnsCacheTTL) }
	reconcileRoute(t, r, "apps", "web")
	if resolver.calls != 2 {
		t.Errorf("expected a new lookup once the cached answer expired, got %d", resolver.calls)
	}
}

func TestCertificateInvalidSince(t *testing.T) {
	created := holdNow.Add(-20 * 24 * time.Hour)
	expired := holdNow.Add(-24 * time.Hour)
	tests := []struct {
		name string
		cert *unstructured.Unstructured
		want time.Time
	}{
		{"valid", validCertificate(), time.Time{}},
		{"ready after notAfter passed", certificate(true, expired.Format(time.RFC3339), created), time.Time{}},
		{"expired", certificate(false, expired.Format(time.RFC3339), created), expired},
		{"renewal failing, still valid", certificate(false, holdNow.Add(time.Hour).Format(time.RFC3339), created), time.Time{}},
		{"never issued", certificate(false, "", created), created},
		{"created after it expired", certificate(false, expired.Format(time.RFC3339), holdNow.Add(-time.Hour)), holdNow.Add(-time.Hour)},
		{"unparsable notAfter", certificate(false, "soon", created), time.Time{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := certificateInvalidSince(tt.cert, holdNow); !got.Equal(tt.want) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestDNSAnswerVerdict(t *testing.T) {
	gateway := []net.IP{net.ParseIP(holdGatewayIP), net.ParseIP("2001:db8::1")}
	tests := []struct {
		name    string
		answer  dnsAnswer
		gateway []net.IP
		want    dnsVerdict
	}{
		{"lookup failed", dnsAnswer{err: errors.New("timeout")}, gateway, dnsUnknown},
		{"gateway without address", dnsAnswer{addrs: []net.IP{net.ParseIP(holdElsewhereIP)}}, nil, dnsUnknown},
		{"no such host", dnsAnswer{notFound: true}, gateway, dnsElsewhere},
		{"elsewhere", dnsAnswer{addrs: []net.IP{net.ParseIP(holdElsewhereIP)}}, gateway, dnsElsewhere},
		{"one address on the gateway", dnsAnswer{addrs: []net.IP{net.ParseIP(holdElsewhereIP), net.ParseIP("2001:db8::1")}}, gateway, dnsGateway},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.answer.verdict(tt.gateway); got != tt.want {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}
