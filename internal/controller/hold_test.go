package controller

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
	holdRouteUID    = "web-uid"
	holdMarkGen1    = holdRouteUID + "/1"
)

// fakeResolver answers from fixed tables. Lookups run in the background, so it locks.
type fakeResolver struct {
	answers map[string][]string
	errs    map[string]error

	mu    sync.Mutex
	hosts []string
}

func (f *fakeResolver) LookupIPAddr(_ context.Context, host string) ([]net.IPAddr, error) {
	f.mu.Lock()
	f.hosts = append(f.hosts, host)
	f.mu.Unlock()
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

func (f *fakeResolver) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.hosts)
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

// heldGateway returns holdGateway with its listener already held under mark.
func heldGateway(mark string) *gatewayv1.Gateway {
	gw := holdGateway()
	gw.Spec.Listeners = nil
	gw.Annotations[heldAnnotationPrefix+holdListener] = mark
	return gw
}

func holdRoute() *gatewayv1.HTTPRoute {
	route := certRoute("apps", "web", holdHostname)
	route.Finalizers = []string{finalizerName}
	route.UID = holdRouteUID
	route.Generation = 1
	return route
}

func newHoldReconciler(resolver *fakeResolver, objs []client.Object, certs ...*unstructured.Unstructured) (*HTTPRouteReconciler, *fakeEventRecorder) {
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

// settle reconciles the route, waits for the lookups that reconcile started, and
// reconciles again, as the periodic recheck would.
func settle(t *testing.T, r *HTTPRouteReconciler, namespace, name string) ctrl.Result {
	t.Helper()
	reconcileRoute(t, r, namespace, name)
	r.dnsAnswers().wait()
	return reconcileRoute(t, r, namespace, name)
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
	resolver := resolvesTo(holdElsewhereIP)
	r, rec := newHoldReconciler(resolver, []client.Object{holdGateway(), holdRoute()}, expiredCertificate(20))

	reconcileRoute(t, r, "apps", "web")
	if gw := getGateway(t, r); !hasListener(gw, holdListener) {
		t.Fatal("a reconcile must not wait for DNS: the first one only starts the lookup")
	}
	r.dnsAnswers().wait()
	res := reconcileRoute(t, r, "apps", "web")

	assertHeld(t, r)
	if got := getGateway(t, r).Annotations[heldAnnotationPrefix+holdListener]; got != holdMarkGen1 {
		t.Errorf("expected the hold to record the route's UID and generation, got %q", got)
	}
	if res.RequeueAfter != holdRecheckInterval {
		t.Errorf("expected a recheck after %v, got %v", holdRecheckInterval, res.RequeueAfter)
	}
	if resolver.hosts[0] != holdHostname+"." {
		t.Errorf("expected an absolute lookup that skips the search domains, got %q", resolver.hosts[0])
	}
	events := drainEvents(rec)
	if len(events) != 1 || !strings.Contains(events[0], "ListenerHeld") || !strings.Contains(events[0], holdElsewhereIP) {
		t.Errorf("expected one ListenerHeld event naming the address, got %v", events)
	}
}

func TestHold_NonexistentHostnameIsHeld(t *testing.T) {
	r, _ := newHoldReconciler(resolveFails(&net.DNSError{Err: "no such host", Name: holdHostname, IsNotFound: true}),
		[]client.Object{holdGateway(), holdRoute()}, expiredCertificate(20))

	settle(t, r, "apps", "web")

	assertHeld(t, r)
}

func TestHold_NeverIssuedCertificateCountsFromCreation(t *testing.T) {
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP),
		[]client.Object{holdGateway(), holdRoute()}, certificate(false, "", holdNow.Add(-15*24*time.Hour)))

	settle(t, r, "apps", "web")

	assertHeld(t, r)
}

// A proxy in front of the cluster: the hostname resolves elsewhere, but the certificate
// renews through it.
func TestHold_ValidCertificateIsKeptWhateverDNSSays(t *testing.T) {
	resolver := resolvesTo(holdElsewhereIP)
	r, _ := newHoldReconciler(resolver, []client.Object{holdGateway(), holdRoute()}, validCertificate())

	settle(t, r, "apps", "web")

	assertServed(t, r)
	if resolver.calls() != 0 {
		t.Errorf("a valid certificate needs no lookup, got %d", resolver.calls())
	}
}

func TestHold_DeadCertificateForHostnameOnTheGatewayIsKept(t *testing.T) {
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP, holdGatewayIP),
		[]client.Object{holdGateway(), holdRoute()}, expiredCertificate(20))

	settle(t, r, "apps", "web")

	assertServed(t, r)
}

func TestHold_FailedLookupNeverHolds(t *testing.T) {
	r, _ := newHoldReconciler(resolveFails(&net.DNSError{Err: "i/o timeout", Name: holdHostname, IsTimeout: true}),
		[]client.Object{holdGateway(), holdRoute()}, expiredCertificate(20))

	settle(t, r, "apps", "web")

	assertServed(t, r)
}

func TestHold_GatewayWithoutAddressNeverHolds(t *testing.T) {
	gw := holdGateway()
	gw.Status.Addresses = nil
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{gw, holdRoute()}, expiredCertificate(20))

	settle(t, r, "apps", "web")

	assertServed(t, r)
}

func TestHold_NotBeforeHoldAfter(t *testing.T) {
	resolver := resolvesTo(holdElsewhereIP)
	r, _ := newHoldReconciler(resolver, []client.Object{holdGateway(), holdRoute()}, expiredCertificate(13))

	settle(t, r, "apps", "web")

	assertServed(t, r)
	if resolver.calls() != 0 {
		t.Errorf("no lookup is needed before HoldAfter has passed, got %d", resolver.calls())
	}
}

func TestHold_DisabledByDefault(t *testing.T) {
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP),
		[]client.Object{holdGateway(), holdRoute()}, expiredCertificate(20))
	r.HoldAfter = 0

	res := settle(t, r, "apps", "web")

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

	settle(t, r, "apps", "web")

	if got := getGateway(t, r); !hasListener(got, hostnameToListenerName(wildcard)) {
		t.Errorf("expected the wildcard listener to stay, got %v", got.Spec.Listeners)
	}
	if resolver.calls() != 0 {
		t.Errorf("a wildcard name must not be looked up, got %d", resolver.calls())
	}
}

// A route can only hold the listeners it owns: another tenant's route naming the same
// hostname leaves that listener alone.
func TestHold_ListenerOwnedByAnotherRouteIsNeverHeld(t *testing.T) {
	gw := holdGateway()
	gw.Annotations[ownerAnnotationPrefix+holdListener] = "other/site"
	site := certRoute("other", "site", holdHostname)
	site.Finalizers = []string{finalizerName}
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{gw, holdRoute(), site}, expiredCertificate(20))

	settle(t, r, "apps", "web")

	got := getGateway(t, r)
	if !hasListener(got, holdListener) {
		t.Errorf("expected the other route's listener to stay, got %v", got.Spec.Listeners)
	}
	if _, ok := got.Annotations[heldAnnotationPrefix+holdListener]; ok {
		t.Error("expected no hold on a listener the route does not own")
	}
}

// Of two hostnames that map to one listener name, the hold resolves the one that passed
// validation.
func TestHold_ResolvesTheValidatedHostname(t *testing.T) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:        "tenant-1",
		Annotations: map[string]string{"gateway-auto-listener/allowed-hostnames": holdHostname},
	}}
	route := holdRoute()
	route.Namespace = "tenant-1"
	route.Spec.Hostnames = []gatewayv1.Hostname{"app-shop.org", holdHostname}
	gw := holdGateway()
	gw.Annotations[ownerAnnotationPrefix+holdListener] = "tenant-1/web"
	resolver := resolvesTo(holdElsewhereIP)
	r, _ := newHoldReconciler(resolver, []client.Object{ns, gw, route}, expiredCertificate(20))
	r.ValidatedNSPrefix = "tenant-"

	settle(t, r, "tenant-1", "web")

	if hosts := resolver.hosts; len(hosts) != 1 || hosts[0] != holdHostname+"." {
		t.Errorf("expected only the validated hostname to be resolved, got %v", hosts)
	}
}

func TestHold_StaysHeldWhileHostnameResolvesElsewhere(t *testing.T) {
	r, rec := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{heldGateway(holdMarkGen1), holdRoute()})

	res := settle(t, r, "apps", "web")

	assertHeld(t, r)
	if res.RequeueAfter != holdRecheckInterval {
		t.Errorf("expected a recheck after %v, got %v", holdRecheckInterval, res.RequeueAfter)
	}
	if events := drainEvents(rec); len(events) != 1 || !strings.Contains(events[0], "ListenerHeld") {
		t.Errorf("expected the hold to be reported once per new answer, got %v", events)
	}
}

// A failed lookup keeps the hold, but says nothing about where the hostname points, so it
// is not reported as an answer.
func TestHold_StaysHeldQuietlyWhenLookupFails(t *testing.T) {
	r, rec := newHoldReconciler(resolveFails(&net.DNSError{Err: "i/o timeout", Name: holdHostname, IsTimeout: true}),
		[]client.Object{heldGateway(holdMarkGen1), holdRoute()})

	settle(t, r, "apps", "web")

	assertHeld(t, r)
	if events := drainEvents(rec); len(events) != 0 {
		t.Errorf("expected no event for a failed lookup, got %v", events)
	}
}

func TestHold_ReleasedOnceHostnameResolvesToGateway(t *testing.T) {
	r, rec := newHoldReconciler(resolvesTo(holdGatewayIP), []client.Object{heldGateway(holdMarkGen1), holdRoute()})

	settle(t, r, "apps", "web")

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
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{heldGateway(holdMarkGen1), route})

	reconcileRoute(t, r, "apps", "web")

	assertServed(t, r)
}

// A route recreated under the same name starts at generation 1 again; its UID tells it
// apart from the route the hold was made for.
func TestHold_ReleasedForARecreatedRoute(t *testing.T) {
	previous := holdRoute()
	previous.UID = "previous-uid"
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{heldGateway(holdMark(previous)), holdRoute()})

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
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{heldGateway(holdMarkGen1), route}, recreated)

	settle(t, r, "apps", "web")
	settle(t, r, "apps", "web")

	assertServed(t, r)
}

func TestHold_ReleasedWhenHoldsAreDisabled(t *testing.T) {
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{heldGateway(holdMarkGen1), holdRoute()})
	r.HoldAfter = 0

	reconcileRoute(t, r, "apps", "web")

	assertServed(t, r)
}

func TestHold_HostnameDroppedFromRouteClearsHold(t *testing.T) {
	route := holdRoute()
	route.Spec.Hostnames = []gatewayv1.Hostname{"other.shop.org"}
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{heldGateway(holdMarkGen1), route})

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
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{heldGateway(holdMarkGen1), route})

	reconcileRoute(t, r, "apps", "web")

	if gw := getGateway(t, r); len(gw.Annotations) != 0 {
		t.Errorf("expected the owner and held annotations to go with the route, got %v", gw.Annotations)
	}
}

// A second route naming the held hostname must not put the listener back: the owner would
// take it off again, and every Gateway write reconciles every route.
func TestHold_SecondRouteForTheSameHostnameLeavesTheHoldAlone(t *testing.T) {
	api := certRoute("apps", "api", holdHostname)
	api.Finalizers = []string{finalizerName}
	r, _ := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{heldGateway(holdMarkGen1), holdRoute(), api})
	before := getGateway(t, r).ResourceVersion

	for range 3 {
		settle(t, r, "apps", "api")
		settle(t, r, "apps", "web")
	}

	gw := getGateway(t, r)
	if hasListener(gw, holdListener) {
		t.Errorf("expected the listener to stay held, got %v", gw.Spec.Listeners)
	}
	if gw.ResourceVersion != before {
		t.Errorf("expected no Gateway writes while the listener is held, resourceVersion %s -> %s", before, gw.ResourceVersion)
	}
}

// app-shop.org maps to the same listener name as app.shop.org. While app.shop.org is held,
// another namespace's route for app-shop.org must not create a listener under that name:
// the owner would keep it as its own once its hold ends.
func TestHold_LookalikeHostnameCannotTakeAHeldName(t *testing.T) {
	other := certRoute("other", "shop", "app-shop.org")
	other.Finalizers = []string{finalizerName}
	resolver := &fakeResolver{answers: map[string][]string{holdHostname: {holdGatewayIP}}}
	r, _ := newHoldReconciler(resolver, []client.Object{heldGateway(holdMarkGen1), holdRoute(), other})

	reconcileRoute(t, r, "other", "shop")
	if gw := getGateway(t, r); hasListener(gw, holdListener) {
		t.Fatalf("expected no listener under the held name, got %v", gw.Spec.Listeners)
	}

	settle(t, r, "apps", "web")
	gw := getGateway(t, r)
	for _, l := range gw.Spec.Listeners {
		if string(l.Name) == holdListener && (l.Hostname == nil || string(*l.Hostname) != holdHostname) {
			t.Errorf("the released listener must serve the owner's hostname, got %v", l.Hostname)
		}
	}
	assertServed(t, r)
}

// Events describe a Gateway write, so a write that fails records none.
func TestHold_NoEventWhenTheGatewayWriteFails(t *testing.T) {
	r, rec := newHoldReconciler(resolvesTo(holdElsewhereIP), []client.Object{holdGateway(), holdRoute()}, expiredCertificate(20))
	reconcileRoute(t, r, "apps", "web")
	r.dnsAnswers().wait()
	stale := getGateway(t, r)
	stale.ResourceVersion = "1"
	r.Client = &staleGatewayClient{Client: r.Client, gateway: &stale}

	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "apps", Name: "web"}})

	if !apierrors.IsConflict(err) {
		t.Fatalf("expected a conflict, got %v", err)
	}
	if events := drainEvents(rec); len(events) != 0 {
		t.Errorf("expected no event for a hold that was not written, got %v", events)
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
		{"no such host", dnsAnswer{}, gateway, dnsElsewhere},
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

func TestDNSAnswerString_ShowsAtMostEightAddresses(t *testing.T) {
	var a dnsAnswer
	for i := range 10 {
		a.addrs = append(a.addrs, net.ParseIP(fmt.Sprintf("198.51.100.%d", i)))
	}
	if got := a.String(); !strings.HasSuffix(got, "198.51.100.7 and 2 more") || strings.Contains(got, "198.51.100.8") {
		t.Errorf("got %q", got)
	}
}

func TestDNSCache_AnswersAreReusedUntilTheyExpire(t *testing.T) {
	now := holdNow
	resolver := resolvesTo(holdElsewhereIP)
	c := newDNSCache(resolver, func() time.Time { return now })

	if _, ok, _ := c.get(holdHostname); ok {
		t.Fatal("expected no answer before the first lookup completes")
	}
	c.wait()
	if _, ok, first := c.get(holdHostname); !ok || !first {
		t.Fatalf("expected the new answer, reported as first: ok=%v first=%v", ok, first)
	}
	if _, _, first := c.get(holdHostname); first {
		t.Error("an answer is first only once")
	}
	if resolver.calls() != 1 {
		t.Fatalf("expected one lookup within the TTL, got %d", resolver.calls())
	}

	now = now.Add(dnsAnswerTTL)
	c.get(holdHostname)
	c.wait()
	if resolver.calls() != 2 {
		t.Errorf("expected a new lookup once the answer expired, got %d", resolver.calls())
	}
}

func TestDNSCache_FailuresAreRetriedLessOften(t *testing.T) {
	now := holdNow
	resolver := resolveFails(errors.New("timeout"))
	c := newDNSCache(resolver, func() time.Time { return now })
	c.get(holdHostname)
	c.wait()

	now = now.Add(dnsAnswerTTL)
	c.get(holdHostname)
	c.wait()
	if resolver.calls() != 1 {
		t.Fatalf("a failure must not be retried after %v, got %d lookups", dnsAnswerTTL, resolver.calls())
	}

	now = holdNow.Add(dnsFailureTTL)
	c.get(holdHostname)
	c.wait()
	if resolver.calls() != 2 {
		t.Errorf("expected a retry after %v, got %d lookups", dnsFailureTTL, resolver.calls())
	}
}

// blockingResolver holds every lookup until release is closed.
type blockingResolver struct{ release chan struct{} }

func (b *blockingResolver) LookupIPAddr(ctx context.Context, _ string) ([]net.IPAddr, error) {
	select {
	case <-b.release:
	case <-ctx.Done():
	}
	return nil, nil
}

func TestDNSCache_BoundsConcurrentLookups(t *testing.T) {
	resolver := &blockingResolver{release: make(chan struct{})}
	c := newDNSCache(resolver, func() time.Time { return holdNow })

	for i := range dnsConcurrentLookups + 1 {
		c.get(fmt.Sprintf("host%d.shop.org", i))
	}

	c.mu.Lock()
	running := 0
	for _, e := range c.entries {
		if e.resolving {
			running++
		}
	}
	c.mu.Unlock()
	close(resolver.release)
	c.wait()
	if running != dnsConcurrentLookups {
		t.Errorf("expected %d lookups at once, got %d", dnsConcurrentLookups, running)
	}
}

func TestDNSCache_ForgetsHostnamesNobodyAsksFor(t *testing.T) {
	now := holdNow
	c := newDNSCache(resolvesTo(holdElsewhereIP), func() time.Time { return now })
	c.get(holdHostname)
	c.wait()

	now = now.Add(2*dnsFailureTTL + time.Minute)
	c.get("other.shop.org")
	c.wait()

	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.entries[holdHostname]; ok {
		t.Error("expected the unused answer to be swept")
	}
}

func TestHeldListenersCollector(t *testing.T) {
	gw := heldGateway(holdMarkGen1)
	gw.Annotations[ownerAnnotationPrefix+"https-other-org"] = "apps/other"
	reader := fake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(gw).Build()
	registry := prometheus.NewRegistry()
	registry.MustRegister(&heldListenersCollector{reader: reader, gateway: types.NamespacedName{Namespace: "nginx-gateway", Name: "default"}})

	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	if len(families) != 1 || len(families[0].GetMetric()) != 1 {
		t.Fatalf("expected one held listener, got %v", families)
	}
	labels := map[string]string{}
	for _, l := range families[0].GetMetric()[0].GetLabel() {
		labels[l.GetName()] = l.GetValue()
	}
	if labels["listener"] != holdListener || labels["route"] != holdOwner {
		t.Errorf("got labels %v", labels)
	}
}

func TestHeldListenersCollector_MissingGatewayKeepsTheScrapeWorking(t *testing.T) {
	reader := fake.NewClientBuilder().WithScheme(scheme.Scheme).Build()
	registry := prometheus.NewRegistry()
	registry.MustRegister(&heldListenersCollector{reader: reader, gateway: types.NamespacedName{Namespace: "nginx-gateway", Name: "default"}})

	families, err := registry.Gather()
	if err != nil || len(families) != 0 {
		t.Errorf("expected an empty, successful gather, got %v, err %v", families, err)
	}
}
