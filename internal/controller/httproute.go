package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"
)

const (
	finalizerName              = "gateway-auto-listener/finalizer"
	clusterIssuerAnnotation    = "cert-manager.io/cluster-issuer"
	issuerAnnotation           = "cert-manager.io/issuer"
	managedByLabel             = "gateway-auto-listener/managed-by"
	managedByValue             = "gateway-auto-listener"
	managedHostnamesAnnotation = "gateway-auto-listener/managed-hostnames" // legacy: read for migration only
	// ownerAnnotationPrefix is applied to the Gateway as `<prefix><listenerName>` and
	// records "<routeNamespace>/<routeName>" as the canonical owner of that listener.
	// Replaces the route-local managed-hostnames annotation, which was tenant-writable
	// and could be exploited to drive cross-tenant listener deletion or rewriting.
	ownerAnnotationPrefix = "gateway-auto-listener.itsh.dev/owner."

	reconcileTimeout = time.Minute
)

type HTTPRouteReconciler struct {
	client.Client
	Scheme                     *runtime.Scheme
	Recorder                   events.EventRecorder
	GatewayName                string
	GatewayNamespace           string
	AllowedDomainSuffix        string
	ValidatedNSPrefix          string
	ValidateAllNamespaces      bool
	TrustedNamespaces          []string
	AllowedHostnamesAnnotation string
	// HoldAfter enables listener holds (see holdListeners); zero disables them.
	HoldAfter time.Duration
	Resolver  HostResolver
	// APIReader bypasses the cache to confirm that a route owning a listener is gone
	// before the listener is reclaimed. Nil uses Client.
	APIReader client.Reader

	clock   func() time.Time
	dnsOnce sync.Once
	dns     *dnsCache
}

// namespaceValidated reports whether hostnames of routes in namespace must pass validation.
func (r *HTTPRouteReconciler) namespaceValidated(namespace string) bool {
	if r.ValidateAllNamespaces {
		return !slices.Contains(r.TrustedNamespaces, namespace)
	}
	return r.ValidatedNSPrefix != "" && strings.HasPrefix(namespace, r.ValidatedNSPrefix)
}

func (r *HTTPRouteReconciler) hasCertAnnotation(httpRoute *gatewayv1.HTTPRoute) bool {
	if _, ok := httpRoute.Annotations[clusterIssuerAnnotation]; ok {
		return true
	}
	if _, ok := httpRoute.Annotations[issuerAnnotation]; ok {
		return true
	}
	return false
}

func (r *HTTPRouteReconciler) validateHostname(ctx context.Context, hostname, namespace string) error {
	if !r.namespaceValidated(namespace) {
		return nil
	}

	if r.AllowedDomainSuffix != "" {
		defaultSuffix := fmt.Sprintf(".%s.%s", namespace, r.AllowedDomainSuffix)
		if strings.HasSuffix(hostname, defaultSuffix) {
			return nil
		}
	}

	var ns corev1.Namespace
	if err := r.Get(ctx, types.NamespacedName{Name: namespace}, &ns); err != nil {
		return fmt.Errorf("failed to get namespace: %w", err)
	}

	if r.AllowedHostnamesAnnotation != "" {
		allowedHostnames := ns.Annotations[r.AllowedHostnamesAnnotation]
		if allowedHostnames != "" {
			for _, allowed := range strings.Split(allowedHostnames, ",") {
				allowed = strings.TrimSpace(allowed)
				if allowed == "" {
					continue
				}
				// A "*.apex" entry allows any hostname strictly below apex, not
				// apex itself. Malformed entries ("*", "*foo.bar", "*..", "*.*.foo")
				// match nothing. The apex checks don't rely on CRD hostname
				// validation so the matcher fails closed on its own.
				if apex, isWildcard := strings.CutPrefix(allowed, "*."); isWildcard {
					if apex == "" || strings.HasPrefix(apex, ".") ||
						strings.Contains(apex, "..") || strings.ContainsAny(apex, "* ") {
						continue
					}
					if strings.HasSuffix(hostname, "."+apex) {
						return nil
					}
					continue
				}
				if hostname == allowed || strings.HasSuffix(hostname, "."+allowed) {
					return nil
				}
			}
		}
	}

	return fmt.Errorf("hostname %s not allowed for namespace %s", hostname, namespace)
}

func (r *HTTPRouteReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := log.FromContext(ctx)

	var httpRoute gatewayv1.HTTPRoute
	if err := r.Get(ctx, req.NamespacedName, &httpRoute); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, r.reclaimVanishedRoute(ctx, req.NamespacedName)
		}
		return ctrl.Result{}, err
	}

	// Deletion, a removed cert annotation and a dropped parentRef all end management. The
	// listeners to release are the ones the Gateway records for the route, whether or not the
	// finalizer is still there: whoever may patch the route can remove the finalizer together
	// with the annotation, and the route would otherwise keep its listener name for good.
	// Routes for other Gateways get no listeners, so none are created for them.
	deleting := !httpRoute.DeletionTimestamp.IsZero() || !r.hasCertAnnotation(&httpRoute)
	if deleting || !r.routeReferencesManagedGateway(&httpRoute) {
		if err := r.removeListeners(ctx, r.Client, routeOwnerKey(httpRoute.Namespace, httpRoute.Name)); err != nil {
			return ctrl.Result{}, err
		}
		// The finalizer name is shared by every instance, one per Gateway: an instance for
		// another Gateway the route still names would add it back on every update.
		if deleting && controllerutil.ContainsFinalizer(&httpRoute, finalizerName) {
			controllerutil.RemoveFinalizer(&httpRoute, finalizerName)
			if err := r.Update(ctx, &httpRoute); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{}, nil
	}

	// Add finalizer if not present
	if !controllerutil.ContainsFinalizer(&httpRoute, finalizerName) {
		controllerutil.AddFinalizer(&httpRoute, finalizerName)
		if err := r.Update(ctx, &httpRoute); err != nil {
			return ctrl.Result{}, err
		}
	}

	if err := r.reconcileListeners(ctx, &httpRoute, httpRoute.Namespace); err != nil {
		log.Error(err, "failed to reconcile listeners")
		return ctrl.Result{}, err
	}

	if r.HoldAfter > 0 {
		return ctrl.Result{RequeueAfter: holdRecheckInterval}, nil
	}
	return ctrl.Result{}, nil
}

func (r *HTTPRouteReconciler) reconcileListeners(ctx context.Context, httpRoute *gatewayv1.HTTPRoute, routeNamespace string) error {
	log := log.FromContext(ctx)

	var gateway gatewayv1.Gateway
	if err := r.Get(ctx, types.NamespacedName{
		Name:      r.GatewayName,
		Namespace: r.GatewayNamespace,
	}, &gateway); err != nil {
		return fmt.Errorf("failed to get gateway: %w", err)
	}

	ownerKey := routeOwnerKey(httpRoute.Namespace, httpRoute.Name)
	// The lock makes a patch built from a stale read fail instead of writing the stale
	// listener list back: spec.listeners is replaced whole, while annotation removals merge
	// key by key, so a stale write restores a removed listener without its owner annotation.
	gwPatch := client.MergeFromWithOptions(gateway.DeepCopy(), client.MergeFromWithOptimisticLock{})
	reclaimed := r.reclaimOrphanedListeners(ctx, &gateway, ownerKey)

	listenerByName := make(map[string]*gatewayv1.Listener, len(gateway.Spec.Listeners))
	for i := range gateway.Spec.Listeners {
		listenerByName[string(gateway.Spec.Listeners[i].Name)] = &gateway.Spec.Listeners[i]
	}

	var valid []string
	for _, hostname := range httpRoute.Spec.Hostnames {
		if err := r.validateHostname(ctx, string(hostname), httpRoute.Namespace); err != nil {
			log.Error(err, "hostname validation failed", "hostname", hostname)
			r.Recorder.Eventf(httpRoute, nil, corev1.EventTypeWarning, "HostnameValidationFailed", "Reject",
				"hostname %s not allowed for namespace %s", string(hostname), httpRoute.Namespace)
			continue
		}
		valid = append(valid, string(hostname))
	}

	// claimed maps each listener name this route may use to the validated hostname behind
	// it. Different hostnames can share a name (app.web.example.org and app-web.example.org). A name
	// whose listener this route owns stays with the hostname that listener serves while the
	// route lists it, whatever the order: moving it would reissue the shared Secret for the
	// other hostname and end HTTPS for the one being served. Otherwise a name goes to the
	// first of the route's hostnames, if no other route owns it and no listener for another
	// hostname already carries it.
	claimed := make(map[string]string)
	for _, hostname := range valid {
		name := hostnameToListenerName(hostname)
		if l := listenerByName[name]; l != nil && servesHostname(l, hostname) && gateway.Annotations[ownerAnnotationPrefix+name] == ownerKey {
			claimed[name] = hostname
		}
	}
	for _, hostname := range valid {
		name := hostnameToListenerName(hostname)
		var taken bool
		var why string
		if prev, ok := claimed[name]; ok {
			if prev == hostname {
				continue
			}
			taken, why = true, "is already used by this route for "+prev
		} else {
			taken, why = r.listenerNameTaken(&gateway, listenerByName[name], ownerKey, httpRoute.Namespace, name, hostname)
		}
		if !taken {
			claimed[name] = hostname
			continue
		}
		if why == "" {
			continue
		}
		log.Info("listener name not available", "hostname", hostname, "listener", name, "reason", why)
		r.Recorder.Eventf(httpRoute, nil, corev1.EventTypeWarning, "ListenerNameConflict", "Reject",
			"hostname %s gets no listener of its own: its listener name %s %s", hostname, name, why)
	}
	currentListeners := make(map[string]bool, len(claimed))
	for name := range claimed {
		currentListeners[name] = true
	}

	// previousListeners are ones the Gateway records as owned by THIS route via its annotations.
	// Authoritative source: never trusts annotations on the (tenant-writable) HTTPRoute.
	previousListeners := listenersOwnedBy(&gateway, ownerKey)

	// One-shot legacy migration: if the Gateway has no owner annotation for THIS route AND
	// the route still carries the legacy managed-hostnames annotation, claim listener names
	// from that annotation. Two safety gates prevent the original cross-tenant-deletion
	// attack from being re-introduced through this fallback:
	//   1. The listener must not already be owned by a different route.
	//   2. The listener's existing hostname must pass validateHostname() for THIS route's
	//      namespace. During the v0.1.x → v0.2.0 upgrade window, legitimate listeners have
	//      no owner annotations yet, so check (1) alone is insufficient. Without (2) an
	//      attacker tenant could race in with a forged legacy annotation and claim
	//      victim.example.org because no owner exists yet. validateHostname rejects
	//      victim.example.org for the attacker's namespace.
	if len(previousListeners) == 0 {
		if prev := httpRoute.Annotations[managedHostnamesAnnotation]; prev != "" {
			for _, name := range strings.Split(prev, ",") {
				name = strings.TrimSpace(name)
				if name == "" {
					continue
				}
				if owner, owned := gateway.Annotations[ownerAnnotationPrefix+name]; owned && owner != ownerKey {
					log.Info("ignoring legacy managed-hostnames entry: listener owned by another route",
						"listener", name, "current_owner", owner, "claimant", ownerKey)
					continue
				}
				// A listener without a hostname, such as a shared HTTP listener, has nothing
				// to validate and was never created by this controller.
				l, exists := listenerByName[name]
				if !exists || l.Hostname == nil {
					log.Info("ignoring legacy managed-hostnames entry: no listener with a hostname under that name",
						"listener", name, "claimant", ownerKey)
					continue
				}
				if err := r.validateHostname(ctx, string(*l.Hostname), httpRoute.Namespace); err != nil {
					log.Info("ignoring legacy managed-hostnames entry: hostname not allowed for namespace",
						"listener", name, "hostname", *l.Hostname, "namespace", httpRoute.Namespace, "reason", err)
					continue
				}
				previousListeners[name] = true
			}
		}
	}

	held, holdsChanged, events := r.holdListeners(ctx, httpRoute, &gateway, claimed)
	var newGWListeners []gatewayv1.Listener
	var removed, added int

	// Pass 1: walk existing listeners. Drop those owned by this route that are no longer desired,
	// are held, or serve another hostname under the same name (the route switched between
	// hostnames that share it; Pass 2 recreates the listener for the one it lists now).
	// Listeners owned by other routes (or unowned) are preserved unchanged.
	for _, l := range gateway.Spec.Listeners {
		name := string(l.Name)
		if previousListeners[name] && (!currentListeners[name] || held[name] || !servesHostname(&l, claimed[name])) {
			log.Info("removing stale listener", "listener", name)
			removed++
			continue
		}
		newGWListeners = append(newGWListeners, l)
	}
	present := make(map[string]bool, len(newGWListeners))
	for _, l := range newGWListeners {
		present[string(l.Name)] = true
	}

	// Pass 2: add listeners for claimed names not present on the Gateway. A present unowned
	// listener serves the claimed hostname, and Pass 3 claims it without modifying spec.
	allowFrom := gatewayv1.NamespacesFromSelector
	for _, hostname := range httpRoute.Spec.Hostnames {
		listenerName := hostnameToListenerName(string(hostname))
		if claimed[listenerName] != string(hostname) || held[listenerName] || present[listenerName] {
			continue
		}

		secretName := hostnameToSecretName(string(hostname))
		ns := gatewayv1.Namespace(r.GatewayNamespace)
		hostnameVal := gatewayv1.Hostname(hostname)
		tlsMode := gatewayv1.TLSModeTerminate
		listener := gatewayv1.Listener{
			Name:     gatewayv1.SectionName(listenerName),
			Hostname: &hostnameVal,
			Port:     443,
			Protocol: gatewayv1.HTTPSProtocolType,
			AllowedRoutes: &gatewayv1.AllowedRoutes{
				Namespaces: &gatewayv1.RouteNamespaces{
					From: &allowFrom,
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{
							"kubernetes.io/metadata.name": routeNamespace,
						},
					},
				},
			},
			TLS: &gatewayv1.ListenerTLSConfig{
				Mode: &tlsMode,
				CertificateRefs: []gatewayv1.SecretObjectReference{
					{
						Name:      gatewayv1.ObjectName(secretName),
						Namespace: &ns,
					},
				},
			},
		}
		newGWListeners = append(newGWListeners, listener)
		present[listenerName] = true
		added++
		log.Info("adding listener", "listener", listenerName, "hostname", hostname, "secret", secretName)
	}

	// Pass 3: reconcile owner annotations on the Gateway.
	// Claim listeners we now own (currentListeners ∪ unowned-but-matching), release listeners
	// we previously owned but no longer desire.
	annotationsChanged := updateOwnerAnnotations(&gateway, ownerKey, currentListeners, previousListeners)

	if added > 0 || removed > 0 || annotationsChanged || holdsChanged || reclaimed {
		gateway.Spec.Listeners = newGWListeners
		if gateway.Labels == nil {
			gateway.Labels = make(map[string]string)
		}
		gateway.Labels[managedByLabel] = managedByValue
		if err := r.Patch(ctx, &gateway, gwPatch); err != nil {
			return fmt.Errorf("failed to patch gateway: %w", err)
		}
	}
	for _, e := range events {
		r.Recorder.Eventf(httpRoute, nil, e.eventtype, e.reason, e.action, "%s", e.note)
	}

	// Strip the legacy managed-hostnames annotation off the route once we've migrated.
	// Removing it eliminates the tenant-writable surface that drove the original vulnerability.
	if _, ok := httpRoute.Annotations[managedHostnamesAnnotation]; ok {
		delete(httpRoute.Annotations, managedHostnamesAnnotation)
		if err := r.Update(ctx, httpRoute); err != nil {
			return fmt.Errorf("failed to remove legacy managed-hostnames annotation: %w", err)
		}
	}

	return nil
}

// routeOwnerKey returns the canonical "namespace/name" string used as ownership annotation value.
func routeOwnerKey(namespace, name string) string {
	return namespace + "/" + name
}

// listenerNameTaken reports whether the listener name for hostname is unavailable to a
// route ownerKey in routeNamespace, and if so why, for the route's event. The owning route is not
// named: it may sit in a namespace the route's author cannot see. why is empty when
// another route's listener already serves the hostname to this route, as for a path split
// across routes, which needs no warning.
// A name another route owns stays with that route even while its listener is off the
// Gateway, as a held one is: recreating it would fight the owner's removal on every
// reconcile, and the owner would later keep this route's listener as its own. An unowned
// listener is claimed only if it serves the same hostname. The route's own listener is
// never taken; if it serves another hostname, Pass 1 drops it and Pass 2 recreates it.
func (r *HTTPRouteReconciler) listenerNameTaken(gw *gatewayv1.Gateway, l *gatewayv1.Listener, ownerKey, routeNamespace, name, hostname string) (taken bool, why string) {
	switch owner, owned := gw.Annotations[ownerAnnotationPrefix+name]; {
	case owned && owner == ownerKey:
		return false, ""
	case owned && l != nil && servesHostname(l, hostname) && r.listenerAdmits(l, routeNamespace):
		return true, ""
	case owned:
		why = "belongs to another route"
	case l != nil && !servesHostname(l, hostname):
		why = "is already in use"
	default:
		return false, ""
	}
	switch {
	case l == nil:
	case l.Hostname == nil:
		why += " for a listener without a hostname"
	case string(*l.Hostname) != hostname:
		why += " for " + string(*l.Hostname)
	}
	return true, why
}

// listenerAdmits reports whether l accepts routes from namespace. A selector is matched
// against the namespace's name label alone, so one on other labels counts as refusing.
func (r *HTTPRouteReconciler) listenerAdmits(l *gatewayv1.Listener, namespace string) bool {
	from := gatewayv1.NamespacesFromSame
	var selector *metav1.LabelSelector
	if l.AllowedRoutes != nil && l.AllowedRoutes.Namespaces != nil {
		if l.AllowedRoutes.Namespaces.From != nil {
			from = *l.AllowedRoutes.Namespaces.From
		}
		selector = l.AllowedRoutes.Namespaces.Selector
	}
	switch from {
	case gatewayv1.NamespacesFromAll:
		return true
	case gatewayv1.NamespacesFromSame:
		return namespace == r.GatewayNamespace
	case gatewayv1.NamespacesFromSelector:
		if selector == nil {
			return false
		}
		sel, err := metav1.LabelSelectorAsSelector(selector)
		return err == nil && sel.Matches(labels.Set{"kubernetes.io/metadata.name": namespace})
	}
	return false
}

// servesHostname reports whether l is the listener for hostname.
func servesHostname(l *gatewayv1.Listener, hostname string) bool {
	return l.Hostname != nil && string(*l.Hostname) == hostname
}

// listenersOwnedBy returns the set of listener names whose owner annotation matches ownerKey.
func listenersOwnedBy(gw *gatewayv1.Gateway, ownerKey string) map[string]bool {
	out := make(map[string]bool)
	for k, v := range gw.Annotations {
		if !strings.HasPrefix(k, ownerAnnotationPrefix) {
			continue
		}
		if v == ownerKey {
			out[strings.TrimPrefix(k, ownerAnnotationPrefix)] = true
		}
	}
	return out
}

// updateOwnerAnnotations adjusts the Gateway's owner annotations so the union of
// (currentListeners) is claimed for ownerKey, and any listener formerly owned by ownerKey
// but no longer in currentListeners is released. Returns true if annotations changed.
func updateOwnerAnnotations(gw *gatewayv1.Gateway, ownerKey string, currentListeners, previousListeners map[string]bool) bool {
	if gw.Annotations == nil {
		gw.Annotations = make(map[string]string)
	}
	changed := false

	for name := range currentListeners {
		key := ownerAnnotationPrefix + name
		existing, present := gw.Annotations[key]
		if !present {
			gw.Annotations[key] = ownerKey
			changed = true
			continue
		}
		if existing != ownerKey {
			// Owned by another route. Don't steal — current behavior is "first owner wins".
			continue
		}
	}

	for name := range previousListeners {
		if currentListeners[name] {
			continue
		}
		key := ownerAnnotationPrefix + name
		if existing, present := gw.Annotations[key]; present && existing == ownerKey {
			delete(gw.Annotations, key)
			delete(gw.Annotations, heldAnnotationPrefix+name)
			changed = true
		}
	}

	return changed
}

// routeReferencesManagedGateway returns true if the HTTPRoute has at least one ParentRef
// pointing at the Gateway this controller manages. Routes attached to other Gateways are
// ignored to prevent the controller from creating phantom listeners on this Gateway based
// solely on a cert-manager annotation.
func (r *HTTPRouteReconciler) routeReferencesManagedGateway(httpRoute *gatewayv1.HTTPRoute) bool {
	for _, p := range httpRoute.Spec.ParentRefs {
		if string(p.Name) != r.GatewayName {
			continue
		}
		// Default to route's namespace when ParentRef.Namespace is unset.
		ns := httpRoute.Namespace
		if p.Namespace != nil && *p.Namespace != "" {
			ns = string(*p.Namespace)
		}
		if ns != r.GatewayNamespace {
			continue
		}
		return true
	}
	return false
}

// removeListeners removes the listeners ownerKey owns and their annotations, reading the
// Gateway through reader.
func (r *HTTPRouteReconciler) removeListeners(ctx context.Context, reader client.Reader, ownerKey string) error {
	log := log.FromContext(ctx)

	var gateway gatewayv1.Gateway
	if err := reader.Get(ctx, types.NamespacedName{
		Name:      r.GatewayName,
		Namespace: r.GatewayNamespace,
	}, &gateway); err != nil {
		return client.IgnoreNotFound(err)
	}

	// Only remove listeners we actually own — derive the set from the Gateway's owner
	// annotations, never from tenant-writable fields on the HTTPRoute. The route's
	// Spec.Hostnames and the legacy managed-hostnames annotation are tenant-controllable
	// and were the original cross-tenant deletion vector.
	listenersToRemove := listenersOwnedBy(&gateway, ownerKey)
	if len(listenersToRemove) == 0 {
		return nil
	}

	patch := client.MergeFromWithOptions(gateway.DeepCopy(), client.MergeFromWithOptimisticLock{})

	var newListeners []gatewayv1.Listener
	for _, l := range gateway.Spec.Listeners {
		if listenersToRemove[string(l.Name)] {
			log.Info("removing listener", "listener", l.Name)
			continue
		}
		newListeners = append(newListeners, l)
	}

	// Release the owner annotations alongside listener removal. Do this before the
	// listener-count guard so orphan annotations (listeners removed externally) get
	// cleaned up too.
	annotationsRemoved := false
	for name := range listenersToRemove {
		for _, key := range []string{ownerAnnotationPrefix + name, heldAnnotationPrefix + name} {
			if _, present := gateway.Annotations[key]; present {
				delete(gateway.Annotations, key)
				annotationsRemoved = true
			}
		}
	}

	listenersChanged := len(newListeners) != len(gateway.Spec.Listeners)
	if !listenersChanged && !annotationsRemoved {
		return nil
	}
	if listenersChanged {
		gateway.Spec.Listeners = newListeners
	}
	if err := r.Patch(ctx, &gateway, patch); err != nil {
		return fmt.Errorf("failed to patch gateway: %w", err)
	}

	return nil
}

// reclaimVanishedRoute removes the listeners of a route that is gone without having
// released them. The Gateway is read live for the removal: right after a route released its
// listeners itself, the cache can still show them.
func (r *HTTPRouteReconciler) reclaimVanishedRoute(ctx context.Context, route types.NamespacedName) error {
	ownerKey := routeOwnerKey(route.Namespace, route.Name)
	var gateway gatewayv1.Gateway
	if err := r.Get(ctx, types.NamespacedName{Name: r.GatewayName, Namespace: r.GatewayNamespace}, &gateway); err != nil {
		return client.IgnoreNotFound(err)
	}
	if len(listenersOwnedBy(&gateway, ownerKey)) == 0 || !r.routeGone(ctx, ownerKey) {
		return nil
	}
	log.FromContext(ctx).Info("reclaiming listeners of a route that no longer exists", "owner", ownerKey)
	return r.removeListeners(ctx, r.apiReader(), ownerKey)
}

// routeGone reports whether the route ownerKey names no longer exists. The cache answers
// for routes that exist; a NotFound there is confirmed by a live read, because reclaiming
// a live route's listener would take its traffic.
func (r *HTTPRouteReconciler) routeGone(ctx context.Context, ownerKey string) bool {
	namespace, name, ok := strings.Cut(ownerKey, "/")
	if !ok {
		return false
	}
	key := types.NamespacedName{Namespace: namespace, Name: name}
	if err := r.Get(ctx, key, &gatewayv1.HTTPRoute{}); !apierrors.IsNotFound(err) {
		return false
	}
	return apierrors.IsNotFound(r.apiReader().Get(ctx, key, &gatewayv1.HTTPRoute{}))
}

func (r *HTTPRouteReconciler) apiReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// reclaimOrphanedListeners drops from gw the listeners and the owner and held annotations
// of every route other than skipOwner that no longer exists. Whoever may patch a route can
// remove its finalizer, and a route deleted then never releases its listener, whose name
// would stay taken for good. It reports whether gw changed.
func (r *HTTPRouteReconciler) reclaimOrphanedListeners(ctx context.Context, gw *gatewayv1.Gateway, skipOwner string) bool {
	log := log.FromContext(ctx)
	gone := make(map[string]bool)
	orphaned := make(map[string]bool)
	for key, owner := range gw.Annotations {
		name, ok := strings.CutPrefix(key, ownerAnnotationPrefix)
		if !ok || owner == skipOwner {
			continue
		}
		isGone, checked := gone[owner]
		if !checked {
			isGone = r.routeGone(ctx, owner)
			gone[owner] = isGone
		}
		if isGone {
			orphaned[name] = true
		}
	}
	for name := range orphaned {
		log.Info("reclaiming listener of a route that no longer exists", "listener", name, "owner", gw.Annotations[ownerAnnotationPrefix+name])
		delete(gw.Annotations, ownerAnnotationPrefix+name)
		delete(gw.Annotations, heldAnnotationPrefix+name)
	}
	gw.Spec.Listeners = slices.DeleteFunc(gw.Spec.Listeners, func(l gatewayv1.Listener) bool {
		return orphaned[string(l.Name)]
	})
	return len(orphaned) > 0
}

func hostnameToListenerName(hostname string) string {
	sanitized := strings.ReplaceAll(hostname, ".", "-")
	sanitized = strings.ReplaceAll(sanitized, "*", "wildcard")
	return fmt.Sprintf("https-%s", sanitized)
}

func hostnameToSecretName(hostname string) string {
	sanitized := strings.ReplaceAll(hostname, ".", "-")
	sanitized = strings.ReplaceAll(sanitized, "*", "wildcard")
	return fmt.Sprintf("%s-tls", sanitized)
}

func (r *HTTPRouteReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.HoldAfter > 0 {
		if err := metrics.Registry.Register(&heldListenersCollector{
			reader:  mgr.GetCache(),
			gateway: types.NamespacedName{Namespace: r.GatewayNamespace, Name: r.GatewayName},
		}); err != nil {
			return err
		}
	}
	return ctrl.NewControllerManagedBy(mgr).
		// The controller has one worker, so a reconcile that hangs (a cache read whose
		// informer never syncs) would stop every route; this turns it into an error.
		WithOptions(crcontroller.Options{ReconciliationTimeout: reconcileTimeout}).
		For(&gatewayv1.HTTPRoute{}).
		Watches(&gatewayv1.Gateway{}, handler.EnqueueRequestsFromMapFunc(r.gatewayToHTTPRoutes)).
		Watches(&corev1.Namespace{},
			handler.EnqueueRequestsFromMapFunc(r.namespaceToHTTPRoutes),
			builder.WithPredicates(r.namespaceAnnotationChanged()),
		).
		Complete(r)
}

// namespaceToHTTPRoutes maps a Namespace event to all managed HTTPRoutes in that namespace,
// enabling re-reconciliation when the allowed-hostnames annotation changes.
func (r *HTTPRouteReconciler) namespaceToHTTPRoutes(ctx context.Context, obj client.Object) []reconcile.Request {
	ns, ok := obj.(*corev1.Namespace)
	if !ok {
		return nil
	}

	if !r.namespaceValidated(ns.Name) {
		return nil
	}

	var httpRouteList gatewayv1.HTTPRouteList
	if err := r.List(ctx, &httpRouteList, client.InNamespace(ns.Name)); err != nil {
		return nil
	}

	var requests []reconcile.Request
	for _, route := range httpRouteList.Items {
		if !r.hasCertAnnotation(&route) {
			continue
		}
		if !controllerutil.ContainsFinalizer(&route, finalizerName) {
			continue
		}
		requests = append(requests, reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      route.Name,
				Namespace: route.Namespace,
			},
		})
	}
	return requests
}

func (r *HTTPRouteReconciler) namespaceAnnotationChanged() predicate.Predicate {
	annotation := r.AllowedHostnamesAnnotation
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			if annotation == "" {
				return false
			}
			_, exists := e.Object.GetAnnotations()[annotation]
			return exists
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			if annotation == "" {
				return false
			}
			oldVal := e.ObjectOld.GetAnnotations()[annotation]
			newVal := e.ObjectNew.GetAnnotations()[annotation]
			return oldVal != newVal
		},
		DeleteFunc:  func(e event.DeleteEvent) bool { return false },
		GenericFunc: func(e event.GenericEvent) bool { return false },
	}
}

// gatewayToHTTPRoutes maps a Gateway event back to all HTTPRoutes that reference it,
// enabling re-reconciliation when a managed listener is manually deleted.
func (r *HTTPRouteReconciler) gatewayToHTTPRoutes(ctx context.Context, obj client.Object) []reconcile.Request {
	gateway, ok := obj.(*gatewayv1.Gateway)
	if !ok {
		return nil
	}

	if gateway.Name != r.GatewayName || gateway.Namespace != r.GatewayNamespace {
		return nil
	}

	var httpRouteList gatewayv1.HTTPRouteList
	if err := r.List(ctx, &httpRouteList); err != nil {
		return nil
	}

	var requests []reconcile.Request
	for _, route := range httpRouteList.Items {
		if !r.hasCertAnnotation(&route) {
			continue
		}
		if !controllerutil.ContainsFinalizer(&route, finalizerName) {
			continue
		}
		requests = append(requests, reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      route.Name,
				Namespace: route.Namespace,
			},
		})
	}
	return requests
}
