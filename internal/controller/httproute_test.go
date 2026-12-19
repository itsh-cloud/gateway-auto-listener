package controller

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"
)

// fakeEventRecorder satisfies the events.EventRecorder interface for tests.
// k8s.io/client-go/tools/events doesn't ship a stub equivalent to
// record.NewFakeRecorder, so we provide a minimal channel-based one.
type fakeEventRecorder struct {
	Events chan string
}

func newFakeEventRecorder(buf int) *fakeEventRecorder {
	return &fakeEventRecorder{Events: make(chan string, buf)}
}

func (f *fakeEventRecorder) Eventf(_, _ runtime.Object, eventtype, reason, action, note string, args ...interface{}) {
	msg := fmt.Sprintf("%s %s %s: "+note, append([]interface{}{eventtype, reason, action}, args...)...)
	select {
	case f.Events <- msg:
	default:
	}
}

func init() {
	_ = gatewayv1.Install(scheme.Scheme)
}

func TestHostnameToListenerName(t *testing.T) {
	tests := []struct {
		hostname string
		expected string
	}{
		{"example.com", "https-example-com"},
		{"sub.example.com", "https-sub-example-com"},
		{"*.example.com", "https-wildcard-example-com"},
		{"a.b.c.d.example.com", "https-a-b-c-d-example-com"},
		{"example", "https-example"},
		{"", "https-"},
	}

	for _, tt := range tests {
		t.Run(tt.hostname, func(t *testing.T) {
			result := hostnameToListenerName(tt.hostname)
			if result != tt.expected {
				t.Errorf("hostnameToListenerName(%q) = %q, want %q", tt.hostname, result, tt.expected)
			}
		})
	}
}

func TestHostnameToSecretName(t *testing.T) {
	tests := []struct {
		hostname string
		expected string
	}{
		{"example.com", "example-com-tls"},
		{"sub.example.com", "sub-example-com-tls"},
		{"*.example.com", "wildcard-example-com-tls"},
		{"a.b.c.d.example.com", "a-b-c-d-example-com-tls"},
		{"example", "example-tls"},
		{"", "-tls"},
	}

	for _, tt := range tests {
		t.Run(tt.hostname, func(t *testing.T) {
			result := hostnameToSecretName(tt.hostname)
			if result != tt.expected {
				t.Errorf("hostnameToSecretName(%q) = %q, want %q", tt.hostname, result, tt.expected)
			}
		})
	}
}

// parentRefsToDefault returns ParentRefs pointing at the managed Gateway used in test setups.
// Tests must include this so the reconciler's ParentRefs check accepts the route.
func parentRefsToDefault() []gatewayv1.ParentReference {
	ns := gatewayv1.Namespace("nginx-gateway")
	return []gatewayv1.ParentReference{
		{Name: gatewayv1.ObjectName("default"), Namespace: &ns},
	}
}

func newReconciler(objs ...client.Object) *HTTPRouteReconciler {
	cb := fake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(objs...)
	cb = cb.WithStatusSubresource(objs...)

	return &HTTPRouteReconciler{
		Client:                     cb.Build(),
		Scheme:                     scheme.Scheme,
		Recorder:                   newFakeEventRecorder(10),
		GatewayName:                "default",
		GatewayNamespace:           "nginx-gateway",
		AllowedDomainSuffix:        "example.com",
		ValidatedNSPrefix:          "tenant-",
		AllowedHostnamesAnnotation: "gateway-auto-listener/allowed-hostnames",
	}
}

func TestValidateHostname_PlatformNamespace(t *testing.T) {
	r := newReconciler()
	ctx := context.Background()

	err := r.validateHostname(ctx, "anything.example.com", "nginx-gateway")
	if err != nil {
		t.Errorf("platform namespace should allow any hostname, got: %v", err)
	}
}

func TestValidateHostname_ValidatedNSPrefix_Disabled(t *testing.T) {
	r := newReconciler()
	r.ValidatedNSPrefix = ""
	ctx := context.Background()

	err := r.validateHostname(ctx, "evil.example.com", "tenant-123")
	if err != nil {
		t.Errorf("empty validated-ns-prefix should disable validation, got: %v", err)
	}
}

func TestValidateHostname_TenantDefaultSuffix(t *testing.T) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-123"}}
	r := newReconciler(ns)
	ctx := context.Background()

	// Allowed: matches <hostname>.<namespace>.<suffix>
	err := r.validateHostname(ctx, "app.tenant-123.example.com", "tenant-123")
	if err != nil {
		t.Errorf("default suffix hostname should be allowed, got: %v", err)
	}

	// Disallowed: doesn't match
	err = r.validateHostname(ctx, "evil.other.com", "tenant-123")
	if err == nil {
		t.Error("non-matching hostname should be rejected")
	}
}

func TestValidateHostname_CustomDomains(t *testing.T) {
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "tenant-456",
			Annotations: map[string]string{
				"gateway-auto-listener/allowed-hostnames": "custom.org, another.net",
			},
		},
	}
	r := newReconciler(ns)
	ctx := context.Background()

	// Exact match
	err := r.validateHostname(ctx, "custom.org", "tenant-456")
	if err != nil {
		t.Errorf("exact match custom domain should be allowed, got: %v", err)
	}

	// Subdomain match
	err = r.validateHostname(ctx, "sub.custom.org", "tenant-456")
	if err != nil {
		t.Errorf("subdomain of custom domain should be allowed, got: %v", err)
	}

	// Subdomain of second entry
	err = r.validateHostname(ctx, "test.another.net", "tenant-456")
	if err != nil {
		t.Errorf("subdomain of allowed domain should be allowed, got: %v", err)
	}

	// Not allowed
	err = r.validateHostname(ctx, "evil.example.com", "tenant-456")
	if err == nil {
		t.Error("non-matching hostname should be rejected")
	}
}

func TestValidateHostname_WildcardEntries(t *testing.T) {
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "tenant-321",
			Annotations: map[string]string{
				"gateway-auto-listener/allowed-hostnames": "*.tenant-321.apps.example.org, plain.org",
			},
		},
	}
	r := newReconciler(ns)
	ctx := context.Background()

	// Subdomain covered by wildcard entry
	err := r.validateHostname(ctx, "app.tenant-321.apps.example.org", "tenant-321")
	if err != nil {
		t.Errorf("hostname under wildcard entry should be allowed, got: %v", err)
	}

	// Deeper subdomains are covered too
	err = r.validateHostname(ctx, "a.b.tenant-321.apps.example.org", "tenant-321")
	if err != nil {
		t.Errorf("nested subdomain under wildcard entry should be allowed, got: %v", err)
	}

	// The wildcard's apex itself is NOT covered
	err = r.validateHostname(ctx, "tenant-321.apps.example.org", "tenant-321")
	if err == nil {
		t.Error("wildcard entry must not match its apex")
	}

	// Suffix match must be label-aligned
	err = r.validateHostname(ctx, "evil-tenant-321.apps.example.org", "tenant-321")
	if err == nil {
		t.Error("hostname merely ending in the apex string must be rejected")
	}

	// Plain entries in the same annotation still work
	err = r.validateHostname(ctx, "plain.org", "tenant-321")
	if err != nil {
		t.Errorf("plain entry alongside wildcard should be allowed, got: %v", err)
	}

	// Wildcard HTTPRoute hostnames below the apex are covered (they drive
	// wildcard listener/cert creation and must stay within the entry's grant)
	err = r.validateHostname(ctx, "*.tenant-321.apps.example.org", "tenant-321")
	if err != nil {
		t.Errorf("wildcard hostname under wildcard entry should be allowed, got: %v", err)
	}
	err = r.validateHostname(ctx, "*.x.tenant-321.apps.example.org", "tenant-321")
	if err != nil {
		t.Errorf("nested wildcard hostname under wildcard entry should be allowed, got: %v", err)
	}
}

func TestValidateHostname_MalformedWildcardEntriesFailClosed(t *testing.T) {
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "tenant-321",
			Annotations: map[string]string{
				"gateway-auto-listener/allowed-hostnames": "*foo.example.org, *., *, *.., *.*.example.org, *. example.org, ,",
			},
		},
	}
	r := newReconciler(ns)
	ctx := context.Background()

	for _, hostname := range []string{"foo.example.org", "bar.foo.example.org", "anything.at.all"} {
		if err := r.validateHostname(ctx, hostname, "tenant-321"); err == nil {
			t.Errorf("malformed wildcard entries must not allow %q", hostname)
		}
	}
}

func TestValidateHostname_EmptyAllowedDomainSuffix(t *testing.T) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-789"}}
	r := newReconciler(ns)
	r.AllowedDomainSuffix = ""
	ctx := context.Background()

	// Without domain suffix, only annotation-based validation applies
	err := r.validateHostname(ctx, "app.tenant-789.example.com", "tenant-789")
	if err == nil {
		t.Error("without domain suffix and no annotation, hostname should be rejected")
	}
}

func TestReconcile_SkipWithoutAnnotation(t *testing.T) {
	gateway := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "nginx-gateway"},
		Spec: gatewayv1.GatewaySpec{
			GatewayClassName: "nginx",
			Listeners:        []gatewayv1.Listener{},
		},
	}
	httpRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-route",
			Namespace: "default",
		},
		Spec: gatewayv1.HTTPRouteSpec{
			Hostnames:       []gatewayv1.Hostname{"test.example.com"},
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: parentRefsToDefault()},
		},
	}

	r := newReconciler(gateway, httpRoute)
	ctx := context.Background()

	result, err := r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "test-route", Namespace: "default"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.RequeueAfter != 0 {
		t.Error("should not requeue")
	}

	// Gateway should have no new listeners
	var gw gatewayv1.Gateway
	_ = r.Get(ctx, types.NamespacedName{Name: "default", Namespace: "nginx-gateway"}, &gw)
	if len(gw.Spec.Listeners) != 0 {
		t.Errorf("expected 0 listeners, got %d", len(gw.Spec.Listeners))
	}
}

func TestReconcile_CreatesListener(t *testing.T) {
	gateway := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "nginx-gateway"},
		Spec: gatewayv1.GatewaySpec{
			GatewayClassName: "nginx",
			Listeners:        []gatewayv1.Listener{},
		},
	}
	httpRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-route",
			Namespace: "default",
			Annotations: map[string]string{
				"cert-manager.io/cluster-issuer": "letsencrypt",
			},
		},
		Spec: gatewayv1.HTTPRouteSpec{
			Hostnames:       []gatewayv1.Hostname{"test.example.com"},
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: parentRefsToDefault()},
		},
	}

	r := newReconciler(gateway, httpRoute)
	ctx := context.Background()

	// First reconcile: add finalizer
	_, err := r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "test-route", Namespace: "default"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Second reconcile: create listener
	_, err = r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "test-route", Namespace: "default"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var gw gatewayv1.Gateway
	_ = r.Get(ctx, types.NamespacedName{Name: "default", Namespace: "nginx-gateway"}, &gw)

	if len(gw.Spec.Listeners) != 1 {
		t.Fatalf("expected 1 listener, got %d", len(gw.Spec.Listeners))
	}

	listener := gw.Spec.Listeners[0]
	if string(listener.Name) != "https-test-example-com" {
		t.Errorf("expected listener name 'https-test-example-com', got %q", listener.Name)
	}
	if listener.Port != 443 {
		t.Errorf("expected port 443, got %d", listener.Port)
	}
	if listener.Protocol != gatewayv1.HTTPSProtocolType {
		t.Errorf("expected HTTPS protocol, got %s", listener.Protocol)
	}
	if listener.TLS == nil || len(listener.TLS.CertificateRefs) != 1 {
		t.Fatal("expected TLS config with 1 certificate ref")
	}
	if string(listener.TLS.CertificateRefs[0].Name) != "test-example-com-tls" {
		t.Errorf("expected secret name 'test-example-com-tls', got %q", listener.TLS.CertificateRefs[0].Name)
	}
	if listener.AllowedRoutes == nil || listener.AllowedRoutes.Namespaces == nil {
		t.Fatal("expected AllowedRoutes with namespace config")
	}
	if *listener.AllowedRoutes.Namespaces.From != gatewayv1.NamespacesFromSelector {
		t.Errorf("expected NamespacesFromSelector, got %s", *listener.AllowedRoutes.Namespaces.From)
	}
	if listener.AllowedRoutes.Namespaces.Selector == nil {
		t.Fatal("expected namespace selector")
	}
	if listener.AllowedRoutes.Namespaces.Selector.MatchLabels["kubernetes.io/metadata.name"] != "default" {
		t.Errorf("expected namespace selector for 'default', got %v", listener.AllowedRoutes.Namespaces.Selector.MatchLabels)
	}

	// Verify finalizer was added
	var route gatewayv1.HTTPRoute
	_ = r.Get(ctx, types.NamespacedName{Name: "test-route", Namespace: "default"}, &route)
	if !controllerutil.ContainsFinalizer(&route, finalizerName) {
		t.Error("expected finalizer to be present")
	}
}

func TestReconcile_IssuerAnnotation(t *testing.T) {
	gateway := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "nginx-gateway"},
		Spec: gatewayv1.GatewaySpec{
			GatewayClassName: "nginx",
			Listeners:        []gatewayv1.Listener{},
		},
	}
	httpRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-route",
			Namespace: "default",
			Annotations: map[string]string{
				"cert-manager.io/issuer": "letsencrypt",
			},
		},
		Spec: gatewayv1.HTTPRouteSpec{
			Hostnames:       []gatewayv1.Hostname{"test.example.com"},
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: parentRefsToDefault()},
		},
	}

	r := newReconciler(gateway, httpRoute)
	ctx := context.Background()

	_, _ = r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "test-route", Namespace: "default"},
	})
	_, _ = r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "test-route", Namespace: "default"},
	})

	var gw gatewayv1.Gateway
	_ = r.Get(ctx, types.NamespacedName{Name: "default", Namespace: "nginx-gateway"}, &gw)

	if len(gw.Spec.Listeners) != 1 {
		t.Fatalf("expected 1 listener for issuer annotation, got %d", len(gw.Spec.Listeners))
	}
}

func TestReconcile_DeleteRemovesListener(t *testing.T) {
	ns := gatewayv1.Namespace("nginx-gateway")
	hostname := gatewayv1.Hostname("test.example.com")
	tlsMode := gatewayv1.TLSModeTerminate
	allowAll := gatewayv1.NamespacesFromAll

	gateway := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "default",
			Namespace: "nginx-gateway",
			// Pre-existing owner annotation: this listener was claimed by test-route in a
			// prior reconcile. Deletion of the route should release ownership and remove it.
			Annotations: map[string]string{
				ownerAnnotationPrefix + "https-test-example-com": "default/test-route",
			},
		},
		Spec: gatewayv1.GatewaySpec{
			GatewayClassName: "nginx",
			Listeners: []gatewayv1.Listener{
				{
					Name:     "https-test-example-com",
					Hostname: &hostname,
					Port:     443,
					Protocol: gatewayv1.HTTPSProtocolType,
					AllowedRoutes: &gatewayv1.AllowedRoutes{
						Namespaces: &gatewayv1.RouteNamespaces{From: &allowAll},
					},
					TLS: &gatewayv1.ListenerTLSConfig{
						Mode: &tlsMode,
						CertificateRefs: []gatewayv1.SecretObjectReference{
							{Name: "test-example-com-tls", Namespace: &ns},
						},
					},
				},
			},
		},
	}

	now := metav1.NewTime(time.Now())
	httpRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "test-route",
			Namespace:         "default",
			DeletionTimestamp: &now,
			Finalizers:        []string{finalizerName},
			Annotations: map[string]string{
				"cert-manager.io/cluster-issuer": "letsencrypt",
			},
		},
		Spec: gatewayv1.HTTPRouteSpec{
			Hostnames:       []gatewayv1.Hostname{"test.example.com"},
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: parentRefsToDefault()},
		},
	}

	r := newReconciler(gateway, httpRoute)
	ctx := context.Background()

	_, err := r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "test-route", Namespace: "default"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var gw gatewayv1.Gateway
	_ = r.Get(ctx, types.NamespacedName{Name: "default", Namespace: "nginx-gateway"}, &gw)

	if len(gw.Spec.Listeners) != 0 {
		t.Errorf("expected 0 listeners after deletion, got %d", len(gw.Spec.Listeners))
	}
	if _, present := gw.Annotations[ownerAnnotationPrefix+"https-test-example-com"]; present {
		t.Errorf("expected owner annotation to be released on deletion, but it persists")
	}
}

func TestReconcile_MultipleHostnames(t *testing.T) {
	gateway := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "nginx-gateway"},
		Spec: gatewayv1.GatewaySpec{
			GatewayClassName: "nginx",
			Listeners:        []gatewayv1.Listener{},
		},
	}
	httpRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "multi-route",
			Namespace: "default",
			Annotations: map[string]string{
				"cert-manager.io/cluster-issuer": "letsencrypt",
			},
		},
		Spec: gatewayv1.HTTPRouteSpec{
			Hostnames:       []gatewayv1.Hostname{"one.example.com", "two.example.com"},
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: parentRefsToDefault()},
		},
	}

	r := newReconciler(gateway, httpRoute)
	ctx := context.Background()

	// Reconcile twice: first adds finalizer, second creates listeners
	_, _ = r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "multi-route", Namespace: "default"},
	})
	_, err := r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "multi-route", Namespace: "default"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var gw gatewayv1.Gateway
	_ = r.Get(ctx, types.NamespacedName{Name: "default", Namespace: "nginx-gateway"}, &gw)

	if len(gw.Spec.Listeners) != 2 {
		t.Fatalf("expected 2 listeners, got %d", len(gw.Spec.Listeners))
	}

	names := make(map[string]bool)
	for _, l := range gw.Spec.Listeners {
		names[string(l.Name)] = true
	}
	if !names["https-one-example-com"] || !names["https-two-example-com"] {
		t.Errorf("expected listeners for both hostnames, got: %v", names)
	}
}

func TestReconcile_HostnameChangeRemovesOldListener(t *testing.T) {
	ns := gatewayv1.Namespace("nginx-gateway")
	oldHostname := gatewayv1.Hostname("old.example.com")
	tlsMode := gatewayv1.TLSModeTerminate
	allowAll := gatewayv1.NamespacesFromAll

	gateway := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "nginx-gateway"},
		Spec: gatewayv1.GatewaySpec{
			GatewayClassName: "nginx",
			Listeners: []gatewayv1.Listener{
				{
					Name:     "https-old-example-com",
					Hostname: &oldHostname,
					Port:     443,
					Protocol: gatewayv1.HTTPSProtocolType,
					AllowedRoutes: &gatewayv1.AllowedRoutes{
						Namespaces: &gatewayv1.RouteNamespaces{From: &allowAll},
					},
					TLS: &gatewayv1.ListenerTLSConfig{
						Mode: &tlsMode,
						CertificateRefs: []gatewayv1.SecretObjectReference{
							{Name: "old-example-com-tls", Namespace: &ns},
						},
					},
				},
			},
		},
	}

	// HTTPRoute has finalizer and annotation tracking the old hostname
	httpRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "test-route",
			Namespace:  "default",
			Finalizers: []string{finalizerName},
			Annotations: map[string]string{
				"cert-manager.io/cluster-issuer": "letsencrypt",
				managedHostnamesAnnotation:       "https-old-example-com",
			},
		},
		Spec: gatewayv1.HTTPRouteSpec{
			Hostnames:       []gatewayv1.Hostname{"new.example.com"},
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: parentRefsToDefault()},
		},
	}

	r := newReconciler(gateway, httpRoute)
	ctx := context.Background()

	_, err := r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "test-route", Namespace: "default"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var gw gatewayv1.Gateway
	_ = r.Get(ctx, types.NamespacedName{Name: "default", Namespace: "nginx-gateway"}, &gw)

	if len(gw.Spec.Listeners) != 1 {
		t.Fatalf("expected 1 listener, got %d", len(gw.Spec.Listeners))
	}

	if string(gw.Spec.Listeners[0].Name) != "https-new-example-com" {
		t.Errorf("expected listener 'https-new-example-com', got %q", gw.Spec.Listeners[0].Name)
	}

	// Ownership should be tracked on the Gateway, not on the route.
	expectedOwner := "default/test-route"
	if gw.Annotations[ownerAnnotationPrefix+"https-new-example-com"] != expectedOwner {
		t.Errorf("expected owner annotation for new listener, got %q",
			gw.Annotations[ownerAnnotationPrefix+"https-new-example-com"])
	}
	if _, ok := gw.Annotations[ownerAnnotationPrefix+"https-old-example-com"]; ok {
		t.Errorf("expected owner annotation for old listener to be released, but it's still present")
	}

	// Legacy route-side annotation should be stripped after migration.
	var route gatewayv1.HTTPRoute
	_ = r.Get(ctx, types.NamespacedName{Name: "test-route", Namespace: "default"}, &route)
	if v, ok := route.Annotations[managedHostnamesAnnotation]; ok {
		t.Errorf("legacy managed-hostnames annotation should have been removed, still present: %q", v)
	}
}

func TestReconcile_BootstrapSetsAnnotation(t *testing.T) {
	gateway := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "nginx-gateway"},
		Spec: gatewayv1.GatewaySpec{
			GatewayClassName: "nginx",
			Listeners:        []gatewayv1.Listener{},
		},
	}

	// Existing route with finalizer but no managed-hostnames annotation (pre-upgrade)
	httpRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "test-route",
			Namespace:  "default",
			Finalizers: []string{finalizerName},
			Annotations: map[string]string{
				"cert-manager.io/cluster-issuer": "letsencrypt",
			},
		},
		Spec: gatewayv1.HTTPRouteSpec{
			Hostnames:       []gatewayv1.Hostname{"example.com"},
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: parentRefsToDefault()},
		},
	}

	r := newReconciler(gateway, httpRoute)
	ctx := context.Background()

	_, err := r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "test-route", Namespace: "default"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Owner annotation should be set on the Gateway after first reconcile.
	var gw gatewayv1.Gateway
	_ = r.Get(ctx, types.NamespacedName{Name: "default", Namespace: "nginx-gateway"}, &gw)
	if got := gw.Annotations[ownerAnnotationPrefix+"https-example-com"]; got != "default/test-route" {
		t.Errorf("expected owner annotation 'default/test-route', got %q", got)
	}
}

func TestReconcile_ManualListenerNotRemoved(t *testing.T) {
	manualHostname := gatewayv1.Hostname("manual.example.com")
	tlsMode := gatewayv1.TLSModeTerminate
	allowAll := gatewayv1.NamespacesFromAll
	ns := gatewayv1.Namespace("nginx-gateway")

	gateway := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "nginx-gateway"},
		Spec: gatewayv1.GatewaySpec{
			GatewayClassName: "nginx",
			Listeners: []gatewayv1.Listener{
				{
					Name:     "https-manual-example-com",
					Hostname: &manualHostname,
					Port:     443,
					Protocol: gatewayv1.HTTPSProtocolType,
					AllowedRoutes: &gatewayv1.AllowedRoutes{
						Namespaces: &gatewayv1.RouteNamespaces{From: &allowAll},
					},
					TLS: &gatewayv1.ListenerTLSConfig{
						Mode: &tlsMode,
						CertificateRefs: []gatewayv1.SecretObjectReference{
							{Name: "manual-example-com-tls", Namespace: &ns},
						},
					},
				},
			},
		},
	}

	httpRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "test-route",
			Namespace:  "default",
			Finalizers: []string{finalizerName},
			Annotations: map[string]string{
				"cert-manager.io/cluster-issuer": "letsencrypt",
				managedHostnamesAnnotation:       "https-other-example-com",
			},
		},
		Spec: gatewayv1.HTTPRouteSpec{
			Hostnames:       []gatewayv1.Hostname{"app.example.com"},
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: parentRefsToDefault()},
		},
	}

	r := newReconciler(gateway, httpRoute)
	ctx := context.Background()

	_, err := r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "test-route", Namespace: "default"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var gw gatewayv1.Gateway
	_ = r.Get(ctx, types.NamespacedName{Name: "default", Namespace: "nginx-gateway"}, &gw)

	// Manual listener should still be there, plus the new one
	if len(gw.Spec.Listeners) != 2 {
		t.Fatalf("expected 2 listeners (manual + new), got %d", len(gw.Spec.Listeners))
	}

	names := make(map[string]bool)
	for _, l := range gw.Spec.Listeners {
		names[string(l.Name)] = true
	}
	if !names["https-manual-example-com"] {
		t.Error("manual listener was incorrectly removed")
	}
	if !names["https-app-example-com"] {
		t.Error("new listener was not added")
	}
}

func TestReconcile_DisallowedHostname_RecordsEvent(t *testing.T) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-bad"}}
	gateway := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "nginx-gateway"},
		Spec: gatewayv1.GatewaySpec{
			GatewayClassName: "nginx",
			Listeners:        []gatewayv1.Listener{},
		},
	}
	httpRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "bad-route",
			Namespace: "tenant-bad",
			Annotations: map[string]string{
				"cert-manager.io/cluster-issuer": "letsencrypt",
			},
		},
		Spec: gatewayv1.HTTPRouteSpec{
			Hostnames:       []gatewayv1.Hostname{"evil.hacker.com"},
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: parentRefsToDefault()},
		},
	}

	r := newReconciler(ns, gateway, httpRoute)
	fakeRecorder := newFakeEventRecorder(10)
	r.Recorder = fakeRecorder
	ctx := context.Background()

	// First reconcile: add finalizer
	_, _ = r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "bad-route", Namespace: "tenant-bad"},
	})
	// Second reconcile: attempt to create listener (should fail validation)
	_, err := r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "bad-route", Namespace: "tenant-bad"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Should have no listeners
	var gw gatewayv1.Gateway
	_ = r.Get(ctx, types.NamespacedName{Name: "default", Namespace: "nginx-gateway"}, &gw)
	if len(gw.Spec.Listeners) != 0 {
		t.Errorf("expected 0 listeners for disallowed hostname, got %d", len(gw.Spec.Listeners))
	}

	// Check event was recorded
	select {
	case event := <-fakeRecorder.Events:
		if event == "" {
			t.Error("expected a non-empty event")
		}
	default:
		t.Error("expected an event to be recorded for hostname validation failure")
	}
}

func TestReconcile_NotFound(t *testing.T) {
	r := newReconciler()
	ctx := context.Background()

	result, err := r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "nonexistent", Namespace: "default"},
	})
	if err != nil {
		t.Fatalf("unexpected error for not-found: %v", err)
	}
	if result.RequeueAfter != 0 {
		t.Error("should not requeue for not-found")
	}
}

func TestNamespaceToHTTPRoutes_EnqueuesManagedRoutes(t *testing.T) {
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "tenant-abc",
			Annotations: map[string]string{
				"gateway-auto-listener/allowed-hostnames": "custom.org",
			},
		},
	}
	gateway := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "nginx-gateway"},
		Spec: gatewayv1.GatewaySpec{
			GatewayClassName: "nginx",
			Listeners:        []gatewayv1.Listener{},
		},
	}
	managedRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "managed-route",
			Namespace:  "tenant-abc",
			Finalizers: []string{finalizerName},
			Annotations: map[string]string{
				"cert-manager.io/cluster-issuer": "letsencrypt",
			},
		},
		Spec: gatewayv1.HTTPRouteSpec{
			Hostnames:       []gatewayv1.Hostname{"app.custom.org"},
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: parentRefsToDefault()},
		},
	}
	unmanagedRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "unmanaged-route",
			Namespace: "tenant-abc",
		},
		Spec: gatewayv1.HTTPRouteSpec{
			Hostnames:       []gatewayv1.Hostname{"other.example.com"},
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: parentRefsToDefault()},
		},
	}
	otherNSRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "other-ns-route",
			Namespace:  "tenant-xyz",
			Finalizers: []string{finalizerName},
			Annotations: map[string]string{
				"cert-manager.io/cluster-issuer": "letsencrypt",
			},
		},
		Spec: gatewayv1.HTTPRouteSpec{
			Hostnames:       []gatewayv1.Hostname{"app.other.com"},
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: parentRefsToDefault()},
		},
	}

	r := newReconciler(ns, gateway, managedRoute, unmanagedRoute, otherNSRoute)
	ctx := context.Background()

	requests := r.namespaceToHTTPRoutes(ctx, ns)

	if len(requests) != 1 {
		t.Fatalf("expected 1 request, got %d", len(requests))
	}
	if requests[0].Name != "managed-route" || requests[0].Namespace != "tenant-abc" {
		t.Errorf("expected managed-route in tenant-abc, got %s/%s", requests[0].Namespace, requests[0].Name)
	}
}

func TestNamespaceToHTTPRoutes_SkipsNonMatchingPrefix(t *testing.T) {
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "kube-system",
			Annotations: map[string]string{
				"gateway-auto-listener/allowed-hostnames": "something.com",
			},
		},
	}

	r := newReconciler(ns)
	ctx := context.Background()

	requests := r.namespaceToHTTPRoutes(ctx, ns)

	if len(requests) != 0 {
		t.Errorf("expected 0 requests for non-matching prefix, got %d", len(requests))
	}
}

func TestNamespaceAnnotationChanged_Predicate(t *testing.T) {
	r := newReconciler()
	pred := r.namespaceAnnotationChanged()

	t.Run("create with annotation", func(t *testing.T) {
		e := event.CreateEvent{
			Object: &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name: "tenant-new",
					Annotations: map[string]string{
						"gateway-auto-listener/allowed-hostnames": "example.com",
					},
				},
			},
		}
		if !pred.Create(e) {
			t.Error("expected create with annotation to return true")
		}
	})

	t.Run("create without annotation", func(t *testing.T) {
		e := event.CreateEvent{
			Object: &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{Name: "tenant-plain"},
			},
		}
		if pred.Create(e) {
			t.Error("expected create without annotation to return false")
		}
	})

	t.Run("update annotation changed", func(t *testing.T) {
		e := event.UpdateEvent{
			ObjectOld: &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name: "tenant-x",
					Annotations: map[string]string{
						"gateway-auto-listener/allowed-hostnames": "old.com",
					},
				},
			},
			ObjectNew: &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name: "tenant-x",
					Annotations: map[string]string{
						"gateway-auto-listener/allowed-hostnames": "new.com",
					},
				},
			},
		}
		if !pred.Update(e) {
			t.Error("expected update with changed annotation to return true")
		}
	})

	t.Run("update annotation added", func(t *testing.T) {
		e := event.UpdateEvent{
			ObjectOld: &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{Name: "tenant-x"},
			},
			ObjectNew: &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name: "tenant-x",
					Annotations: map[string]string{
						"gateway-auto-listener/allowed-hostnames": "new.com",
					},
				},
			},
		}
		if !pred.Update(e) {
			t.Error("expected update with added annotation to return true")
		}
	})

	t.Run("update unrelated change", func(t *testing.T) {
		e := event.UpdateEvent{
			ObjectOld: &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name:   "tenant-x",
					Labels: map[string]string{"foo": "bar"},
				},
			},
			ObjectNew: &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name:   "tenant-x",
					Labels: map[string]string{"foo": "baz"},
				},
			},
		}
		if pred.Update(e) {
			t.Error("expected update without annotation change to return false")
		}
	})

	t.Run("delete returns false", func(t *testing.T) {
		e := event.DeleteEvent{
			Object: &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{Name: "tenant-gone"},
			},
		}
		if pred.Delete(e) {
			t.Error("expected delete to return false")
		}
	})
}

// TestReconcile_TenantAnnotationCannotDeleteForeignListener verifies the security fix
// for the cross-tenant listener-deletion bug. A tenant-controlled HTTPRoute that puts
// a foreign listener name in the legacy managed-hostnames annotation must not cause
// that listener to be removed.
func TestReconcile_TenantAnnotationCannotDeleteForeignListener(t *testing.T) {
	victimHostname := gatewayv1.Hostname("victim.example.com")
	tlsMode := gatewayv1.TLSModeTerminate
	allowAll := gatewayv1.NamespacesFromAll
	ns := gatewayv1.Namespace("nginx-gateway")

	// Pre-existing listener owned by victim-route.
	gateway := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "default",
			Namespace: "nginx-gateway",
			Annotations: map[string]string{
				ownerAnnotationPrefix + "https-victim-example-com": "default/victim-route",
			},
		},
		Spec: gatewayv1.GatewaySpec{
			GatewayClassName: "nginx",
			Listeners: []gatewayv1.Listener{
				{
					Name:     "https-victim-example-com",
					Hostname: &victimHostname,
					Port:     443,
					Protocol: gatewayv1.HTTPSProtocolType,
					AllowedRoutes: &gatewayv1.AllowedRoutes{
						Namespaces: &gatewayv1.RouteNamespaces{From: &allowAll},
					},
					TLS: &gatewayv1.ListenerTLSConfig{
						Mode: &tlsMode,
						CertificateRefs: []gatewayv1.SecretObjectReference{
							{Name: "victim-example-com-tls", Namespace: &ns},
						},
					},
				},
			},
		},
	}

	// Attacker's tenant route claims it previously managed the victim's listener
	// (legacy annotation forgery) and asks to remove it by not listing the hostname.
	tenantNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-attacker"}}
	attackerRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "attacker-route",
			Namespace:  "tenant-attacker",
			Finalizers: []string{finalizerName},
			Annotations: map[string]string{
				"cert-manager.io/cluster-issuer":          "letsencrypt",
				"gateway-auto-listener/managed-hostnames": "https-victim-example-com",
			},
		},
		Spec: gatewayv1.HTTPRouteSpec{
			Hostnames:       []gatewayv1.Hostname{"app.tenant-attacker.example.com"},
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: parentRefsToDefault()},
		},
	}

	r := newReconciler(gateway, attackerRoute, tenantNS, certRoute("default", "victim-route", "victim.example.com"))
	ctx := context.Background()

	_, err := r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "attacker-route", Namespace: "tenant-attacker"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var gw gatewayv1.Gateway
	_ = r.Get(ctx, types.NamespacedName{Name: "default", Namespace: "nginx-gateway"}, &gw)

	// Victim listener must still be present.
	found := false
	for _, l := range gw.Spec.Listeners {
		if string(l.Name) == "https-victim-example-com" {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("victim listener was deleted via tenant-controllable annotation — security regression")
	}

	// Owner of victim listener must remain victim-route.
	if got := gw.Annotations[ownerAnnotationPrefix+"https-victim-example-com"]; got != "default/victim-route" {
		t.Errorf("victim listener ownership changed to %q (expected default/victim-route)", got)
	}
}

// TestReconcile_SkipsRouteWithoutManagedGatewayParentRef verifies the controller
// ignores HTTPRoutes that don't list the managed Gateway as a ParentRef.
func TestReconcile_SkipsRouteWithoutManagedGatewayParentRef(t *testing.T) {
	gateway := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "nginx-gateway"},
		Spec: gatewayv1.GatewaySpec{
			GatewayClassName: "nginx",
			Listeners:        []gatewayv1.Listener{},
		},
	}
	otherGwNS := gatewayv1.Namespace("other-namespace")
	httpRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "other-route",
			Namespace: "default",
			Annotations: map[string]string{
				"cert-manager.io/cluster-issuer": "letsencrypt",
			},
		},
		Spec: gatewayv1.HTTPRouteSpec{
			Hostnames: []gatewayv1.Hostname{"unrelated.example.com"},
			CommonRouteSpec: gatewayv1.CommonRouteSpec{
				ParentRefs: []gatewayv1.ParentReference{
					{Name: gatewayv1.ObjectName("other-gateway"), Namespace: &otherGwNS},
				},
			},
		},
	}

	r := newReconciler(gateway, httpRoute)
	ctx := context.Background()

	_, err := r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "other-route", Namespace: "default"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var gw gatewayv1.Gateway
	_ = r.Get(ctx, types.NamespacedName{Name: "default", Namespace: "nginx-gateway"}, &gw)
	if len(gw.Spec.Listeners) != 0 {
		t.Errorf("expected 0 listeners (route doesn't reference managed Gateway), got %d", len(gw.Spec.Listeners))
	}
}

// TestRemoveListeners_TenantDeletionCannotRemoveForeignListener guards BLOCKER #1
// from the implementation review: the finalizer (delete) path must not derive
// listener names from tenant-writable fields. An attacker route with `Hostnames:
// [victim]` or with a forged legacy `managed-hostnames` annotation must not cause
// the victim's listener to be removed when the attacker's route is deleted.
func TestRemoveListeners_TenantDeletionCannotRemoveForeignListener(t *testing.T) {
	victimHostname := gatewayv1.Hostname("victim.example.com")
	tlsMode := gatewayv1.TLSModeTerminate
	allowAll := gatewayv1.NamespacesFromAll
	ns := gatewayv1.Namespace("nginx-gateway")

	gateway := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "default",
			Namespace: "nginx-gateway",
			Annotations: map[string]string{
				ownerAnnotationPrefix + "https-victim-example-com": "default/victim-route",
			},
		},
		Spec: gatewayv1.GatewaySpec{
			GatewayClassName: "nginx",
			Listeners: []gatewayv1.Listener{
				{
					Name:     "https-victim-example-com",
					Hostname: &victimHostname,
					Port:     443,
					Protocol: gatewayv1.HTTPSProtocolType,
					AllowedRoutes: &gatewayv1.AllowedRoutes{
						Namespaces: &gatewayv1.RouteNamespaces{From: &allowAll},
					},
					TLS: &gatewayv1.ListenerTLSConfig{
						Mode: &tlsMode,
						CertificateRefs: []gatewayv1.SecretObjectReference{
							{Name: "victim-example-com-tls", Namespace: &ns},
						},
					},
				},
			},
		},
	}

	now := metav1.NewTime(time.Now())
	tenantNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-attacker"}}
	attackerRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "attacker-route",
			Namespace:         "tenant-attacker",
			DeletionTimestamp: &now,
			Finalizers:        []string{finalizerName},
			Annotations: map[string]string{
				"cert-manager.io/cluster-issuer":          "letsencrypt",
				"gateway-auto-listener/managed-hostnames": "https-victim-example-com",
			},
		},
		Spec: gatewayv1.HTTPRouteSpec{
			// Spec.Hostnames also targets victim — pre-fix code would derive listeners
			// to remove from this and delete the foreign listener.
			Hostnames:       []gatewayv1.Hostname{"victim.example.com"},
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: parentRefsToDefault()},
		},
	}

	r := newReconciler(gateway, attackerRoute, tenantNS)
	ctx := context.Background()

	_, err := r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "attacker-route", Namespace: "tenant-attacker"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var gw gatewayv1.Gateway
	_ = r.Get(ctx, types.NamespacedName{Name: "default", Namespace: "nginx-gateway"}, &gw)

	found := false
	for _, l := range gw.Spec.Listeners {
		if string(l.Name) == "https-victim-example-com" {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("victim listener was deleted via attacker-route deletion — security regression in removeListeners")
	}
	if got := gw.Annotations[ownerAnnotationPrefix+"https-victim-example-com"]; got != "default/victim-route" {
		t.Errorf("victim ownership annotation changed to %q (expected default/victim-route)", got)
	}
}

// TestReconcile_LegacyAnnotationCannotForgeOnUnownedListener guards BLOCKER #2.
// During the v0.1.x → v0.2.0 migration window, legitimate listeners have no owner
// annotations yet. A tenant attacker reconciling first with a forged legacy
// managed-hostnames annotation must not be able to claim a victim hostname's
// listener even though no owner annotation exists, because the listener's actual
// hostname fails validateHostname() for the attacker's namespace.
func TestReconcile_LegacyAnnotationCannotForgeOnUnownedListener(t *testing.T) {
	victimHostname := gatewayv1.Hostname("victim.example.com")
	tlsMode := gatewayv1.TLSModeTerminate
	allowAll := gatewayv1.NamespacesFromAll
	ns := gatewayv1.Namespace("nginx-gateway")

	// Gateway has the victim listener but NO owner annotation — simulating the
	// migration window before v0.2.0 has annotated existing listeners.
	gateway := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "nginx-gateway"},
		Spec: gatewayv1.GatewaySpec{
			GatewayClassName: "nginx",
			Listeners: []gatewayv1.Listener{
				{
					Name:     "https-victim-example-com",
					Hostname: &victimHostname,
					Port:     443,
					Protocol: gatewayv1.HTTPSProtocolType,
					AllowedRoutes: &gatewayv1.AllowedRoutes{
						Namespaces: &gatewayv1.RouteNamespaces{From: &allowAll},
					},
					TLS: &gatewayv1.ListenerTLSConfig{
						Mode: &tlsMode,
						CertificateRefs: []gatewayv1.SecretObjectReference{
							{Name: "victim-example-com-tls", Namespace: &ns},
						},
					},
				},
			},
		},
	}

	tenantNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-attacker"}}
	attackerRoute := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "attacker-route",
			Namespace:  "tenant-attacker",
			Finalizers: []string{finalizerName},
			Annotations: map[string]string{
				"cert-manager.io/cluster-issuer":          "letsencrypt",
				"gateway-auto-listener/managed-hostnames": "https-victim-example-com",
			},
		},
		Spec: gatewayv1.HTTPRouteSpec{
			// Attacker's own (validation-passing) hostname; legacy-claim is the attack.
			Hostnames:       []gatewayv1.Hostname{"app.tenant-attacker.example.com"},
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: parentRefsToDefault()},
		},
	}

	r := newReconciler(gateway, attackerRoute, tenantNS)
	ctx := context.Background()

	_, err := r.Reconcile(ctx, ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "attacker-route", Namespace: "tenant-attacker"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var gw gatewayv1.Gateway
	_ = r.Get(ctx, types.NamespacedName{Name: "default", Namespace: "nginx-gateway"}, &gw)

	found := false
	for _, l := range gw.Spec.Listeners {
		if string(l.Name) == "https-victim-example-com" {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("victim listener was claimed/deleted via legacy-annotation forgery on unowned listener")
	}
	if got := gw.Annotations[ownerAnnotationPrefix+"https-victim-example-com"]; got != "" {
		t.Errorf("attacker successfully claimed ownership of victim listener: %q", got)
	}
}

func newAllNamespacesReconciler(objs ...client.Object) *HTTPRouteReconciler {
	r := newReconciler(objs...)
	r.ValidatedNSPrefix = ""
	r.ValidateAllNamespaces = true
	r.TrustedNamespaces = []string{"platform"}
	return r
}

func TestValidateHostname_AllNamespaces(t *testing.T) {
	apps := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:        "apps",
		Annotations: map[string]string{"gateway-auto-listener/allowed-hostnames": "shop.org"},
	}}
	tenant := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-1"}}
	r := newAllNamespacesReconciler(apps, tenant)
	ctx := context.Background()

	tests := []struct {
		namespace, hostname string
		allowed             bool
	}{
		{"platform", "dashboard.example.org", true},
		{"apps", "dashboard.example.org", false},
		{"apps", "www.shop.org", true},
		{"apps", "web.apps.example.com", true},
		{"apps", "web.platform.example.com", false},
		{"tenant-1", "dashboard.example.org", false},
		{"tenant-1", "web.tenant-1.example.com", true},
	}
	for _, tt := range tests {
		t.Run(tt.namespace+"/"+tt.hostname, func(t *testing.T) {
			err := r.validateHostname(ctx, tt.hostname, tt.namespace)
			if tt.allowed && err != nil {
				t.Errorf("expected %s to be allowed in %s, got: %v", tt.hostname, tt.namespace, err)
			}
			if !tt.allowed && err == nil {
				t.Errorf("expected %s to be rejected in %s", tt.hostname, tt.namespace)
			}
		})
	}
}

// reconcileTwice runs the finalizer pass and the listener pass for one route.
func reconcileTwice(t *testing.T, r *HTTPRouteReconciler, namespace, name string) {
	t.Helper()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: namespace}}
	for range 2 {
		if _, err := r.Reconcile(context.Background(), req); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}
}

func certRoute(namespace, name, hostname string) *gatewayv1.HTTPRoute {
	return &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   namespace,
			Annotations: map[string]string{"cert-manager.io/cluster-issuer": "letsencrypt"},
		},
		Spec: gatewayv1.HTTPRouteSpec{
			Hostnames:       []gatewayv1.Hostname{gatewayv1.Hostname(hostname)},
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: parentRefsToDefault()},
		},
	}
}

func emptyGateway() *gatewayv1.Gateway {
	return &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "nginx-gateway"},
		Spec:       gatewayv1.GatewaySpec{GatewayClassName: "nginx"},
	}
}

// getGateway returns the managed Gateway, failing the test if it cannot be read.
func getGateway(t *testing.T, r *HTTPRouteReconciler) gatewayv1.Gateway {
	t.Helper()
	var gw gatewayv1.Gateway
	if err := r.Get(context.Background(), types.NamespacedName{Name: "default", Namespace: "nginx-gateway"}, &gw); err != nil {
		t.Fatalf("failed to get gateway: %v", err)
	}
	return gw
}

// assertOnlyPlatformListener checks that the platform route's listener is the only one
// and that the apps route owns none.
func assertOnlyPlatformListener(t *testing.T, r *HTTPRouteReconciler) {
	t.Helper()
	gw := getGateway(t, r)
	if len(gw.Spec.Listeners) != 1 || string(gw.Spec.Listeners[0].Name) != "https-metrics-example-org" {
		t.Fatalf("expected only the trusted namespace's listener, got %v", gw.Spec.Listeners)
	}
	if _, owned := gw.Annotations[ownerAnnotationPrefix+"https-dashboard-example-org"]; owned {
		t.Error("the untrusted route must not own a listener")
	}
}

// A hostname served only by a ListenerSet has no Gateway listener, so a Gateway listener
// created for it takes precedence over the ListenerSet's and diverts its traffic. Only
// trusted namespaces may get one without passing validation.
func TestReconcile_AllNamespaces_UntrustedNamespaceCannotClaimListener(t *testing.T) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "apps"}}
	r := newAllNamespacesReconciler(ns, emptyGateway(),
		certRoute("apps", "takeover", "dashboard.example.org"),
		certRoute("platform", "dashboard", "metrics.example.org"))

	reconcileTwice(t, r, "apps", "takeover")
	reconcileTwice(t, r, "platform", "dashboard")

	assertOnlyPlatformListener(t, r)
}

// Prefix mode lets every namespace without the prefix claim any hostname. Switching to
// all-namespaces mode removes the listeners of routes whose hostnames now fail validation,
// while trusted namespaces keep theirs.
func TestReconcile_AllNamespaces_RemovesListenerOfNowUntrustedNamespace(t *testing.T) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "apps"}}
	r := newReconciler(ns, emptyGateway(),
		certRoute("apps", "takeover", "dashboard.example.org"),
		certRoute("platform", "dashboard", "metrics.example.org"))
	reconcileTwice(t, r, "apps", "takeover")
	reconcileTwice(t, r, "platform", "dashboard")
	if gw := getGateway(t, r); len(gw.Spec.Listeners) != 2 {
		t.Fatalf("expected prefix mode to create both listeners, got %v", gw.Spec.Listeners)
	}

	r.ValidatedNSPrefix = ""
	r.ValidateAllNamespaces = true
	r.TrustedNamespaces = []string{"platform"}
	reconcileTwice(t, r, "apps", "takeover")
	reconcileTwice(t, r, "platform", "dashboard")

	assertOnlyPlatformListener(t, r)
}

func TestNamespaceToHTTPRoutes_AllNamespaces(t *testing.T) {
	apps := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "apps"}}
	platform := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "platform"}}
	appsRoute := certRoute("apps", "web", "www.shop.org")
	appsRoute.Finalizers = []string{finalizerName}
	platformRoute := certRoute("platform", "dashboard", "metrics.example.org")
	platformRoute.Finalizers = []string{finalizerName}
	r := newAllNamespacesReconciler(apps, platform, appsRoute, platformRoute)
	ctx := context.Background()

	if got := r.namespaceToHTTPRoutes(ctx, apps); len(got) != 1 || got[0].Name != "web" {
		t.Errorf("expected the validated namespace's route to be enqueued, got %v", got)
	}
	if got := r.namespaceToHTTPRoutes(ctx, platform); len(got) != 0 {
		t.Errorf("expected no requests for a trusted namespace, got %v", got)
	}
}

// ownedListenerGateway returns a Gateway with one listener for hostname owned by ownerKey.
func ownedListenerGateway(hostname, ownerKey string) *gatewayv1.Gateway {
	gw := emptyGateway()
	name := hostnameToListenerName(hostname)
	h := gatewayv1.Hostname(hostname)
	gw.Annotations = map[string]string{ownerAnnotationPrefix + name: ownerKey}
	gw.Spec.Listeners = []gatewayv1.Listener{{
		Name:     gatewayv1.SectionName(name),
		Hostname: &h,
		Port:     443,
		Protocol: gatewayv1.HTTPSProtocolType,
	}}
	return gw
}

func TestReconcile_DeletionWithoutCertAnnotationReleasesFinalizer(t *testing.T) {
	route := certRoute("apps", "web", "www.shop.org")
	route.Annotations = nil
	route.Finalizers = []string{finalizerName}
	now := metav1.NewTime(time.Now())
	route.DeletionTimestamp = &now
	r := newReconciler(ownedListenerGateway("www.shop.org", "apps/web"), route)
	ctx := context.Background()
	key := types.NamespacedName{Name: "web", Namespace: "apps"}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var got gatewayv1.HTTPRoute
	if err := r.Get(ctx, key, &got); !apierrors.IsNotFound(err) {
		t.Errorf("expected the route to be gone once its finalizer is dropped, got err %v, finalizers %v", err, got.Finalizers)
	}
	if gw := getGateway(t, r); len(gw.Spec.Listeners) != 0 || len(gw.Annotations) != 0 {
		t.Errorf("expected the owned listener to be released, got listeners %v annotations %v", gw.Spec.Listeners, gw.Annotations)
	}
}

func TestReconcile_RemovedCertAnnotationReleasesFinalizer(t *testing.T) {
	route := certRoute("apps", "web", "www.shop.org")
	route.Annotations = nil
	route.Finalizers = []string{finalizerName}
	r := newReconciler(ownedListenerGateway("www.shop.org", "apps/web"), route)
	ctx := context.Background()
	key := types.NamespacedName{Name: "web", Namespace: "apps"}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var got gatewayv1.HTTPRoute
	if err := r.Get(ctx, key, &got); err != nil {
		t.Fatalf("failed to get route: %v", err)
	}
	if controllerutil.ContainsFinalizer(&got, finalizerName) {
		t.Error("expected the finalizer to be dropped once the cert annotation is gone")
	}
	if gw := getGateway(t, r); len(gw.Spec.Listeners) != 0 || len(gw.Annotations) != 0 {
		t.Errorf("expected the owned listener to be released, got listeners %v annotations %v", gw.Spec.Listeners, gw.Annotations)
	}
}

func hasListener(gw gatewayv1.Gateway, name string) bool {
	for _, l := range gw.Spec.Listeners {
		if string(l.Name) == name {
			return true
		}
	}
	return false
}

// staleGatewayClient serves a fixed Gateway snapshot, as an informer cache does before it
// has seen the latest write.
type staleGatewayClient struct {
	client.Client
	gateway *gatewayv1.Gateway
}

func (c *staleGatewayClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if gw, ok := obj.(*gatewayv1.Gateway); ok {
		c.gateway.DeepCopyInto(gw)
		return nil
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// A reconcile working from a Gateway read taken before another reconcile removed a
// listener must not write that listener back. Without the lock its patch restores the
// listener with no owner annotation, and nothing removes it after that.
func TestReconcile_StaleGatewayReadCannotRestoreRemovedListener(t *testing.T) {
	web := certRoute("apps", "web", "new.shop.org")
	web.Finalizers = []string{finalizerName}
	other := certRoute("apps", "other", "other.shop.org")
	other.Finalizers = []string{finalizerName}
	r := newReconciler(ownedListenerGateway("old.shop.org", "apps/web"), web, other)
	stale := getGateway(t, r)

	reconcileTwice(t, r, "apps", "web")
	if gw := getGateway(t, r); hasListener(gw, "https-old-shop-org") {
		t.Fatalf("expected the dropped hostname's listener to be removed, got %v", gw.Spec.Listeners)
	}

	fresh := r.Client
	r.Client = &staleGatewayClient{Client: fresh, gateway: &stale}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "apps", Name: "other"}})
	if !apierrors.IsConflict(err) {
		t.Errorf("expected the stale patch to be refused with a conflict, got %v", err)
	}

	r.Client = fresh
	if gw := getGateway(t, r); hasListener(gw, "https-old-shop-org") {
		t.Errorf("the stale read wrote the removed listener back: %v, annotations %v", gw.Spec.Listeners, gw.Annotations)
	}
}

// hasEvent reports whether one of r's recorded events has reason, draining the recorder.
func hasEvent(r *HTTPRouteReconciler, reason string) bool {
	return slices.ContainsFunc(drainEvents(r.Recorder.(*fakeEventRecorder)), func(e string) bool {
		return strings.Contains(e, " "+reason+" ")
	})
}

func listenerHostname(t *testing.T, gw gatewayv1.Gateway, name string) string {
	t.Helper()
	for _, l := range gw.Spec.Listeners {
		if string(l.Name) == name && l.Hostname != nil {
			return string(*l.Hostname)
		}
	}
	t.Fatalf("no listener %s with a hostname, got %v", name, gw.Spec.Listeners)
	return ""
}

// app-shop.org and app.shop.org share the listener name https-app-shop-org.
func TestReconcile_LookalikeHostnameIsRefusedAnotherRoutesListener(t *testing.T) {
	lookalike := certRoute("other", "shop", "app-shop.org")
	lookalike.Finalizers = []string{finalizerName}
	r := newReconciler(ownedListenerGateway("app.shop.org", "apps/web"), certRoute("apps", "web", "app.shop.org"), lookalike)

	reconcileTwice(t, r, "other", "shop")

	gw := getGateway(t, r)
	if len(gw.Spec.Listeners) != 1 || listenerHostname(t, gw, "https-app-shop-org") != "app.shop.org" {
		t.Errorf("expected the owner's listener to stay as it was, got %v", gw.Spec.Listeners)
	}
	if got := gw.Annotations[ownerAnnotationPrefix+"https-app-shop-org"]; got != "apps/web" {
		t.Errorf("expected apps/web to keep the listener, owner is %q", got)
	}
	if !hasEvent(r, "ListenerNameConflict") {
		t.Error("expected a ListenerNameConflict event on the refused route")
	}
}

// An unowned listener, such as one created before owner annotations existed, goes only to
// a route for the hostname it serves.
func TestReconcile_LookalikeHostnameCannotClaimAnUnownedListener(t *testing.T) {
	gateway := ownedListenerGateway("app.shop.org", "apps/web")
	gateway.Annotations = nil
	lookalike := certRoute("other", "shop", "app-shop.org")
	lookalike.Finalizers = []string{finalizerName}
	web := certRoute("apps", "web", "app.shop.org")
	web.Finalizers = []string{finalizerName}
	r := newReconciler(gateway, web, lookalike)

	reconcileTwice(t, r, "other", "shop")
	gw := getGateway(t, r)
	if owner, owned := gw.Annotations[ownerAnnotationPrefix+"https-app-shop-org"]; owned {
		t.Fatalf("the lookalike route claimed the listener for app.shop.org: owner %q", owner)
	}
	if !hasEvent(r, "ListenerNameConflict") {
		t.Error("expected a ListenerNameConflict event on the refused route")
	}

	reconcileTwice(t, r, "apps", "web")
	gw = getGateway(t, r)
	if got := gw.Annotations[ownerAnnotationPrefix+"https-app-shop-org"]; got != "apps/web" {
		t.Errorf("expected the route for app.shop.org to claim its listener, owner is %q", got)
	}
	if len(gw.Spec.Listeners) != 1 || listenerHostname(t, gw, "https-app-shop-org") != "app.shop.org" {
		t.Errorf("expected the listener to stay as it was, got %v", gw.Spec.Listeners)
	}
}

// Two listeners under one name make the Gateway refuse the patch on every retry.
func TestReconcile_RouteHostnamesSharingAListenerNameGetOneListener(t *testing.T) {
	route := certRoute("apps", "web", "app.shop.org")
	route.Spec.Hostnames = append(route.Spec.Hostnames, "app-shop.org")
	r := newReconciler(emptyGateway(), route)

	reconcileTwice(t, r, "apps", "web")

	gw := getGateway(t, r)
	if len(gw.Spec.Listeners) != 1 || listenerHostname(t, gw, "https-app-shop-org") != "app.shop.org" {
		t.Errorf("expected one listener for the first hostname, got %v", gw.Spec.Listeners)
	}
	if !hasEvent(r, "ListenerNameConflict") {
		t.Error("expected a ListenerNameConflict event for the second hostname")
	}
}

// A route that switches to a hostname sharing its listener's name must not keep serving
// the hostname it dropped.
func TestReconcile_OwnListenerFollowsAHostnameSharingItsName(t *testing.T) {
	route := certRoute("apps", "web", "app-shop.org")
	route.Finalizers = []string{finalizerName}
	r := newReconciler(ownedListenerGateway("app.shop.org", "apps/web"), route)

	reconcileTwice(t, r, "apps", "web")

	gw := getGateway(t, r)
	if len(gw.Spec.Listeners) != 1 || listenerHostname(t, gw, "https-app-shop-org") != "app-shop.org" {
		t.Errorf("expected the listener to serve the route's new hostname, got %v", gw.Spec.Listeners)
	}
	if got := gw.Annotations[ownerAnnotationPrefix+"https-app-shop-org"]; got != "apps/web" {
		t.Errorf("expected the route to keep its listener, owner is %q", got)
	}
}

// A route whose finalizer was removed before it was deleted never ran removeListeners.
func TestReconcile_ListenersOfARouteDeletedWithoutItsFinalizerAreReclaimed(t *testing.T) {
	gateway := ownedListenerGateway("app.shop.org", "apps/gone")
	gateway.Annotations[ownerAnnotationPrefix+"https-old-shop-org"] = "apps/gone"
	gateway.Annotations[heldAnnotationPrefix+"https-old-shop-org"] = "uid/1"
	r := newReconciler(gateway)

	reconcileRoute(t, r, "apps", "gone")

	if gw := getGateway(t, r); len(gw.Spec.Listeners) != 0 || len(gw.Annotations) != 0 {
		t.Errorf("expected the vanished route's listener and annotations to be reclaimed, got listeners %v annotations %v", gw.Spec.Listeners, gw.Annotations)
	}
}

// The reconcile of any route reclaims names held by routes that are gone, so a route
// whose hostname shares a name with a vanished route's gets its listener.
func TestReconcile_AnyRouteReclaimsTheListenerOfAVanishedRoute(t *testing.T) {
	web := certRoute("apps", "web", "app.shop.org")
	web.Finalizers = []string{finalizerName}
	r := newReconciler(ownedListenerGateway("app-shop.org", "other/gone"), web)

	reconcileTwice(t, r, "apps", "web")

	gw := getGateway(t, r)
	if len(gw.Spec.Listeners) != 1 || listenerHostname(t, gw, "https-app-shop-org") != "app.shop.org" {
		t.Errorf("expected the vanished route's listener to give way to the route's own, got %v", gw.Spec.Listeners)
	}
	if got := gw.Annotations[ownerAnnotationPrefix+"https-app-shop-org"]; got != "apps/web" {
		t.Errorf("expected apps/web to own the listener name, owner is %q", got)
	}
}

// laggingRouteCache answers NotFound for one route that exists, as a cache does before it
// has seen the route.
type laggingRouteCache struct {
	client.Client
	missing types.NamespacedName
}

func (c *laggingRouteCache) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*gatewayv1.HTTPRoute); ok && key == c.missing {
		return apierrors.NewNotFound(gatewayv1.Resource("httproutes"), key.Name)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func TestReconcile_ListenerOfAnExistingRouteIsNeverReclaimed(t *testing.T) {
	web := certRoute("apps", "web", "app.shop.org")
	web.Finalizers = []string{finalizerName}
	api := certRoute("apps", "api", "api.shop.org")
	api.Finalizers = []string{finalizerName}
	r := newReconciler(ownedListenerGateway("app.shop.org", "apps/web"), web, api)
	r.APIReader = r.Client
	r.Client = &laggingRouteCache{Client: r.Client, missing: types.NamespacedName{Namespace: "apps", Name: "web"}}

	reconcileTwice(t, r, "apps", "api")
	reconcileRoute(t, r, "apps", "web")

	gw := getGateway(t, r)
	if !hasListener(gw, "https-app-shop-org") || gw.Annotations[ownerAnnotationPrefix+"https-app-shop-org"] != "apps/web" {
		t.Errorf("expected the existing route to keep its listener, got listeners %v annotations %v", gw.Spec.Listeners, gw.Annotations)
	}
}

// legacyClaimRoute is a route in a validated namespace that names listener in the legacy
// managed-hostnames annotation and lists no hostname of its own.
func legacyClaimRoute(listener string) *gatewayv1.HTTPRoute {
	route := certRoute("tenant-attacker", "claim", "")
	route.Spec.Hostnames = nil
	route.Finalizers = []string{finalizerName}
	route.Annotations[managedHostnamesAnnotation] = listener
	return route
}

// A listener without a hostname has nothing to validate, and the shared HTTP listener
// is one: a legacy entry naming it must not remove it.
func TestReconcile_LegacyAnnotationCannotRemoveAListenerWithoutHostname(t *testing.T) {
	gateway := emptyGateway()
	gateway.Spec.Listeners = []gatewayv1.Listener{{Name: "http", Port: 80, Protocol: gatewayv1.HTTPProtocolType}}
	want := gateway.Spec.Listeners[0]
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-attacker"}}
	r := newReconciler(gateway, ns, legacyClaimRoute("http"))

	reconcileTwice(t, r, "tenant-attacker", "claim")

	gw := getGateway(t, r)
	if len(gw.Spec.Listeners) != 1 || !reflect.DeepEqual(gw.Spec.Listeners[0], want) {
		t.Errorf("expected the http listener unchanged, got %v", gw.Spec.Listeners)
	}
}

func TestReconcile_LegacyAnnotationNamingNoListenerChangesNothing(t *testing.T) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-attacker"}}
	r := newReconciler(emptyGateway(), ns, legacyClaimRoute("https-missing-example-org"))
	before := getGateway(t, r).ResourceVersion

	reconcileTwice(t, r, "tenant-attacker", "claim")

	if gw := getGateway(t, r); gw.ResourceVersion != before {
		t.Errorf("expected no Gateway write, got listeners %v annotations %v", gw.Spec.Listeners, gw.Annotations)
	}
	var route gatewayv1.HTTPRoute
	if err := r.Get(context.Background(), types.NamespacedName{Namespace: "tenant-attacker", Name: "claim"}, &route); err != nil {
		t.Fatalf("failed to get route: %v", err)
	}
	if _, ok := route.Annotations[managedHostnamesAnnotation]; ok {
		t.Error("expected the legacy annotation to be stripped")
	}
}

func assertReleased(t *testing.T, r *HTTPRouteReconciler, namespace, name string, finalizerKept bool) {
	t.Helper()
	if gw := getGateway(t, r); len(gw.Spec.Listeners) != 0 || len(gw.Annotations) != 0 {
		t.Errorf("expected the route's listener and owner annotation to be released, got listeners %v annotations %v", gw.Spec.Listeners, gw.Annotations)
	}
	var route gatewayv1.HTTPRoute
	if err := r.Get(context.Background(), types.NamespacedName{Namespace: namespace, Name: name}, &route); err != nil {
		t.Fatalf("failed to get route: %v", err)
	}
	if controllerutil.ContainsFinalizer(&route, finalizerName) != finalizerKept {
		t.Errorf("expected finalizer kept %v, got finalizers %v", finalizerKept, route.Finalizers)
	}
}

func TestReconcile_DroppedParentRefReleasesListener(t *testing.T) {
	route := certRoute("apps", "web", "app.web.example.org")
	route.Finalizers = []string{finalizerName}
	route.Spec.ParentRefs = []gatewayv1.ParentReference{{Name: "other-gateway"}}
	r := newReconciler(ownedListenerGateway("app.web.example.org", "apps/web"), route)

	reconcileRoute(t, r, "apps", "web")

	assertReleased(t, r, "apps", "web", true)
}

// Whoever may patch a route can drop the finalizer together with the cert annotation.
func TestReconcile_FinalizerAndCertAnnotationRemovedTogetherReleaseListener(t *testing.T) {
	route := certRoute("apps", "web", "app.web.example.org")
	route.Annotations = nil
	r := newReconciler(ownedListenerGateway("app.web.example.org", "apps/web"), route)

	reconcileRoute(t, r, "apps", "web")

	assertReleased(t, r, "apps", "web", false)
}

func TestReconcile_UnmanagedRouteLeavesOtherListenersAlone(t *testing.T) {
	web := certRoute("apps", "web", "app.web.example.org")
	web.Finalizers = []string{finalizerName}
	other := certRoute("apps", "other", "app.web.example.org")
	other.Annotations = nil
	r := newReconciler(ownedListenerGateway("app.web.example.org", "apps/web"), web, other)

	reconcileRoute(t, r, "apps", "other")

	gw := getGateway(t, r)
	if !hasListener(gw, "https-app-web-example-org") || gw.Annotations[ownerAnnotationPrefix+"https-app-web-example-org"] != "apps/web" {
		t.Errorf("expected the managed route's listener untouched, got listeners %v annotations %v", gw.Spec.Listeners, gw.Annotations)
	}
}

// The owner's listener is held, so the Gateway shows no hostname for the name.
func TestReconcile_NameOwnedByAnotherRouteIsReportedWhileItsListenerIsHeld(t *testing.T) {
	gateway := ownedListenerGateway("app.web.example.org", "apps/web")
	gateway.Spec.Listeners = nil
	gateway.Annotations[heldAnnotationPrefix+"https-app-web-example-org"] = "uid/1"
	shop := certRoute("other", "shop", "app.web.example.org")
	shop.Finalizers = []string{finalizerName}
	r := newReconciler(gateway, certRoute("apps", "web", "app.web.example.org"), shop)

	reconcileRoute(t, r, "other", "shop")

	found := false
	for _, e := range drainEvents(r.Recorder.(*fakeEventRecorder)) {
		if strings.Contains(e, "ListenerNameConflict") && strings.Contains(e, "belongs to another route") {
			found = true
		}
	}
	if !found {
		t.Error("expected a ListenerNameConflict event saying the name belongs to another route")
	}
}

// A hostname added ahead of one the route's listener already serves must not move the
// listener: its shared Secret would be reissued for the new hostname.
func TestReconcile_OwnListenerKeepsItsHostnameWhenALookalikeIsListedFirst(t *testing.T) {
	route := certRoute("apps", "web", "app.web.example.org")
	route.Spec.Hostnames = append(route.Spec.Hostnames, "app-web.example.org")
	route.Finalizers = []string{finalizerName}
	gateway := ownedListenerGateway("app-web.example.org", "apps/web")
	want := gateway.Spec.Listeners[0]
	r := newReconciler(gateway, route)

	reconcileRoute(t, r, "apps", "web")

	gw := getGateway(t, r)
	if len(gw.Spec.Listeners) != 1 || !reflect.DeepEqual(gw.Spec.Listeners[0], want) {
		t.Errorf("expected the listener for app-web.example.org unchanged, got %v", gw.Spec.Listeners)
	}
	found := false
	for _, e := range drainEvents(r.Recorder.(*fakeEventRecorder)) {
		if strings.Contains(e, "ListenerNameConflict") && strings.Contains(e, "hostname app.web.example.org ") {
			found = true
		}
	}
	if !found {
		t.Error("expected a ListenerNameConflict event for app.web.example.org")
	}
}

// failingReader fails every read with err, as an API server that refuses or errors does.
type failingReader struct{ err error }

func (f failingReader) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return f.err
}

func (f failingReader) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return f.err
}

// assertOwnedListenerKept checks that apps/web still has its listener and owner annotation.
func assertOwnedListenerKept(t *testing.T, r *HTTPRouteReconciler) {
	t.Helper()
	gw := getGateway(t, r)
	if !hasListener(gw, "https-app-web-example-org") || gw.Annotations[ownerAnnotationPrefix+"https-app-web-example-org"] != "apps/web" {
		t.Errorf("expected apps/web to keep its listener, got listeners %v annotations %v", gw.Spec.Listeners, gw.Annotations)
	}
}

// Only a live NotFound proves the owner is gone; any other error leaves the listener.
func TestReconcile_FailedLiveReadNeverReclaims(t *testing.T) {
	webKey := types.NamespacedName{Namespace: "apps", Name: "web"}
	gr := gatewayv1.Resource("httproutes")
	for _, err := range []error{
		apierrors.NewInternalError(fmt.Errorf("etcd unavailable")),
		apierrors.NewForbidden(gr, "web", fmt.Errorf("denied")),
	} {
		t.Run(string(apierrors.ReasonForError(err)), func(t *testing.T) {
			api := certRoute("apps", "api", "api.example.org")
			api.Finalizers = []string{finalizerName}
			r := newReconciler(ownedListenerGateway("app.web.example.org", "apps/web"), certRoute("apps", "web", "app.web.example.org"), api)
			r.APIReader = failingReader{err: err}
			r.Client = &laggingRouteCache{Client: r.Client, missing: webKey}

			reconcileTwice(t, r, "apps", "api")
			reconcileRoute(t, r, "apps", "web")

			assertOwnedListenerKept(t, r)
		})
	}
}

func TestReconcile_OwnerBeingDeletedIsNotReclaimed(t *testing.T) {
	web := certRoute("apps", "web", "app.web.example.org")
	deleting := metav1.NewTime(time.Now())
	web.DeletionTimestamp = &deleting
	web.Finalizers = []string{"example.org/pending"}
	api := certRoute("apps", "api", "api.example.org")
	api.Finalizers = []string{finalizerName}
	r := newReconciler(ownedListenerGateway("app.web.example.org", "apps/web"), web, api)

	reconcileTwice(t, r, "apps", "api")

	assertOwnedListenerKept(t, r)
}

// Ownership is recorded by namespace and name, so a route recreated under the same name
// is the owner.
func TestReconcile_RouteRecreatedUnderTheSameNameIsNotReclaimed(t *testing.T) {
	web := certRoute("apps", "web", "app.web.example.org")
	web.UID = "recreated-uid"
	web.Finalizers = []string{finalizerName}
	api := certRoute("apps", "api", "api.example.org")
	api.Finalizers = []string{finalizerName}
	r := newReconciler(ownedListenerGateway("app.web.example.org", "apps/web"), web, api)

	reconcileTwice(t, r, "apps", "api")
	reconcileRoute(t, r, "apps", "web")

	assertOwnedListenerKept(t, r)
}

func TestReconcile_MalformedOwnerIsNotReclaimed(t *testing.T) {
	api := certRoute("apps", "api", "api.example.org")
	api.Finalizers = []string{finalizerName}
	r := newReconciler(ownedListenerGateway("app.web.example.org", "no-slash"), api)

	reconcileTwice(t, r, "apps", "api")

	gw := getGateway(t, r)
	if !hasListener(gw, "https-app-web-example-org") || gw.Annotations[ownerAnnotationPrefix+"https-app-web-example-org"] != "no-slash" {
		t.Errorf("expected the listener with a malformed owner untouched, got listeners %v annotations %v", gw.Spec.Listeners, gw.Annotations)
	}
}

// One instance runs per Gateway and all share the finalizer name, so an instance for
// another Gateway must leave the finalizer of a route it does not manage alone.
func TestReconcile_InstanceForAnotherGatewayLeavesTheFinalizer(t *testing.T) {
	route := certRoute("apps", "web", "app.web.example.org")
	gatewayNS := gatewayv1.Namespace("nginx-gateway")
	route.Spec.ParentRefs = []gatewayv1.ParentReference{{Name: "b", Namespace: &gatewayNS}}
	gwA, gwB := emptyGateway(), emptyGateway()
	gwA.Name, gwB.Name = "a", "b"
	a := newReconciler(gwA, gwB, route)
	a.GatewayName = "a"
	b := &HTTPRouteReconciler{Client: a.Client, Scheme: a.Scheme, Recorder: newFakeEventRecorder(10), GatewayName: "b", GatewayNamespace: "nginx-gateway"}
	key := types.NamespacedName{Namespace: "apps", Name: "web"}
	ctx := context.Background()

	reconcileRoute(t, b, "apps", "web")
	var before gatewayv1.HTTPRoute
	if err := a.Get(ctx, key, &before); err != nil {
		t.Fatalf("failed to get route: %v", err)
	}
	if !controllerutil.ContainsFinalizer(&before, finalizerName) {
		t.Fatalf("expected the instance for b to add its finalizer, got %v", before.Finalizers)
	}
	var gwBefore gatewayv1.Gateway
	if err := a.Get(ctx, types.NamespacedName{Namespace: "nginx-gateway", Name: "a"}, &gwBefore); err != nil {
		t.Fatalf("failed to get gateway a: %v", err)
	}

	reconcileRoute(t, a, "apps", "web")

	var after gatewayv1.HTTPRoute
	if err := a.Get(ctx, key, &after); err != nil {
		t.Fatalf("failed to get route: %v", err)
	}
	if after.ResourceVersion != before.ResourceVersion || !controllerutil.ContainsFinalizer(&after, finalizerName) {
		t.Errorf("expected the instance for a to leave the route alone, finalizers %v, resourceVersion %s -> %s", after.Finalizers, before.ResourceVersion, after.ResourceVersion)
	}
	var gwAfter gatewayv1.Gateway
	if err := a.Get(ctx, types.NamespacedName{Namespace: "nginx-gateway", Name: "a"}, &gwAfter); err != nil {
		t.Fatalf("failed to get gateway a: %v", err)
	}
	if gwAfter.ResourceVersion != gwBefore.ResourceVersion {
		t.Errorf("expected no write to gateway a, resourceVersion %s -> %s", gwBefore.ResourceVersion, gwAfter.ResourceVersion)
	}
}

// Routes splitting one hostname by path in one namespace share the first route's listener.
func TestReconcile_PathSplitRouteGetsNoConflictEvent(t *testing.T) {
	web := certRoute("apps", "web", "app.web.example.org")
	api := certRoute("apps", "api", "app.web.example.org")
	other := certRoute("other", "shop", "app.web.example.org")
	r := newReconciler(emptyGateway(), web, api, other)
	reconcileTwice(t, r, "apps", "web")
	drainEvents(r.Recorder.(*fakeEventRecorder))

	reconcileTwice(t, r, "apps", "api")
	if hasEvent(r, "ListenerNameConflict") {
		t.Error("expected no ListenerNameConflict event for a route the owner's listener admits")
	}

	reconcileTwice(t, r, "other", "shop")
	if !hasEvent(r, "ListenerNameConflict") {
		t.Error("expected a ListenerNameConflict event for a route in a namespace the listener does not admit")
	}
}
