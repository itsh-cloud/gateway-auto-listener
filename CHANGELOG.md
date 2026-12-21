# Changelog

## Unreleased

### Security

- **A legacy annotation could remove listeners without a hostname.** An entry
  in a route's `gateway-auto-listener/managed-hostnames` annotation that named
  a listener without a hostname, such as a shared HTTP listener on port 80,
  skipped hostname validation, and the route removed that listener for every
  route on the Gateway. An entry is now honoured only for an existing listener
  with a hostname that is unowned or owned by the route, and that hostname
  must be allowed in the route's namespace. Every other entry is ignored.
  Affected: v0.4.0 and earlier, where users who may edit HTTPRoutes that
  reference the managed Gateway are not trusted to change the Gateway itself.
  Upgrade, and check the Gateway for missing listeners without a hostname: the
  controller does not recreate them, so restore any from the Gateway manifest.

### Changed

- The container image build upgrades the Alpine base image's packages, so a
  release includes fixes published after the base image was built.

### Fixed

- Listener names replace dots with dashes, so different hostnames such as
  `app.web.example.org` and `app-web.example.org` map to the same listener
  name. A route no longer takes over an unowned listener that serves another hostname,
  and a route listing two such hostnames gets one listener instead of a Gateway
  patch that fails on every retry. The refused hostname gets a `ListenerNameConflict`
  event. A route that switches between two such hostnames has its listener
  recreated for the hostname it now lists, while a route that keeps listing the
  hostname its listener serves keeps that listener whatever the order.
- A route deleted after its finalizer was removed left its listener and its
  owner and held annotations on the Gateway, and the listener name stayed taken
  for every other route. The controller now reclaims the listeners of a route
  that no longer exists, confirmed by a read that bypasses its cache, when the
  route's deletion is observed and on the reconcile of any other route the
  controller manages.
- A route that stopped being managed without being deleted kept its listener
  and its listener name: one that dropped its parentRef to the managed Gateway,
  or lost its finalizer and cert annotation in one update. Such a route now
  releases the listeners the Gateway records for it, whether or not it still
  carries the finalizer. A route that only drops the parentRef keeps the
  finalizer, since an instance for another Gateway may hold it.
- A route refused a listener name that another route owns gets a
  `ListenerNameConflict` event saying so, also while that listener is held. A
  route whose hostname another route's listener already serves to it, as when
  routes in one namespace split a hostname by path, gets no event.

## v0.4.0

### Added

- **Listener holds.** `--hold-listeners-after` (chart: `listenerHold.after`)
  takes a route's listener off the Gateway once its certificate has not been
  valid for that long and its hostname does not resolve to the Gateway.
  cert-manager then removes the Certificate with its pending Order and
  Challenge. The listener returns once the hostname resolves to the Gateway or
  the route changes. Each held listener is exported as
  `gateway_auto_listener_held_listener`. Off by default; see
  [Listener Holds](README.md#listener-holds).
- `metrics.serviceMonitor.labels` adds labels to the chart's ServiceMonitor,
  such as the ones a Prometheus `serviceMonitorSelector` matches on.

### Changed

- A route no longer creates a listener under a name another route owns while
  that listener is missing from the Gateway, for example because it is held.
- The controller refuses to start with an empty `--gateway-name` or
  `--gateway-namespace`, and a reconcile that takes longer than a minute is
  cancelled and retried.

### Fixed

- A reconcile working from a Gateway read older than the controller's last
  write could put a removed listener back without its owner annotation, and
  nothing removed it after that. Gateway patches now carry the resource
  version they were built from, so such a write fails and is retried from a
  fresh read.

## v0.3.0

### Security

- **Hostname validation can now cover every namespace.** With
  `--validated-ns-prefix`, routes in any namespace without the prefix could
  claim any hostname. Because a Gateway listener takes precedence over a
  ListenerSet listener for the same hostname, such a route could take over
  traffic and certificates for hostnames served through ListenerSets. The new
  `--validate-all-namespaces` flag validates every namespace except those
  named in `--trusted-namespaces` (chart: `hostnameValidation.allNamespaces`
  and `hostnameValidation.trustedNamespaces`).

### Deprecated

- `--validated-ns-prefix` (chart: `hostnameValidation.namespacePrefix`). It
  keeps working, with a warning at startup, so existing listeners are not
  removed on upgrade. The chart default stays on prefix mode for the same
  reason.

### Fixed

- A route carrying the controller's finalizer but no cert-manager annotation
  could not be deleted: the finalizer was only handled for annotated routes.
  Deletion and removal of the annotation now both release the listeners the
  route owns and drop the finalizer. Removing the annotation from a live route
  now also removes its listeners.

### Migration

Before switching to `--validate-all-namespaces`, find each namespace outside
the prefix whose routes own listeners (the Gateway's
`gateway-auto-listener.itsh.dev/owner.<listener>` annotations name the owning
route as `<namespace>/<name>`). Then either allow its hostnames through the
namespace annotation or add it to `--trusted-namespaces`. A listener whose
owning route no longer validates is removed on the next reconcile. The
controller refuses to start if `--trusted-namespaces` is set without
`--validate-all-namespaces`, if both modes are set, or if a trusted entry is
not a valid namespace name.

## v0.2.5

- The project moved from `an0nfunc` to the `itsh-cloud` organisation. A GitHub
  transfer redirects the repository and the git remote, but it does **not** move
  GHCR packages, so `ghcr.io/an0nfunc/gateway-auto-listener` is frozen at v0.2.4
  and will never receive another version. Update your references:
  - Image: `ghcr.io/itsh-cloud/gateway-auto-listener`
  - Chart: `oci://ghcr.io/itsh-cloud/charts/gateway-auto-listener`
  - Module: `go install github.com/itsh-cloud/gateway-auto-listener/cmd/gateway-auto-listener@latest`
- **Breaking:** the leader election lease is renamed from
  `gateway-auto-listener.an0nfunc.github.io` to `gateway-auto-listener.itsh.dev`.
  Pods on either side of the rename do not see each other's lease, so a rolling
  update leaves two active leaders reconciling the same Gateway.

  **Migration:** scale the deployment to 0, wait for the old lease to expire,
  then roll out v0.2.5. If you run under a GitOps controller with self-heal,
  set the replica count to 0 through the controller rather than with
  `kubectl scale`, which will simply be reverted.
- The chart is now actually published by CI. Earlier versions documented a Helm
  OCI install that no release ever pushed, so `helm install` from the registry
  could only fail. Releases also fail fast if `Chart.yaml` and the tag disagree.
- Dependency updates: gateway-api v1.6.1, Go toolchain 1.26.6 and
  golang.org/x/text v0.39.0 to clear govulncheck findings (GO-2026-6218,
  GO-2026-6090, GO-2026-6089, GO-2026-5972, GO-2026-5970, GO-2026-5026).

## v0.2.4

- Dependency updates: controller-runtime v0.24.1, k8s.io v0.36.2,
  gateway-api v1.6.0, actions/checkout v7. Go toolchain pinned to
  1.26.5 and golang.org/x/net bumped to v0.55.0 to clear govulncheck
  findings (GO-2026-5856, GO-2026-5039, GO-2026-5038, GO-2026-5037,
  GO-2026-5026).
- Note: the v0.2.3 tag exists but produced no release artifacts (CI
  failed on the govulncheck findings above before building). v0.2.4 is
  the first release shipping the wildcard allowed-hostnames support
  listed under v0.2.3.

## v0.2.3

- The allowed-hostnames namespace annotation now supports `*.apex`
  wildcard entries: such an entry allows any hostname strictly below
  `apex` (the apex itself is not matched). Malformed or empty entries
  (`*`, `*.`, `*foo.bar`, `*..`) match nothing and fail closed.
  Previously a wildcard entry was compared literally, so it only
  matched the wildcard hostname `*.apex` itself — concrete hostnames
  below the apex were rejected.

## v0.2.2

- Migrated from the deprecated `record.EventRecorder` to the new
  `k8s.io/client-go/tools/events.EventRecorder` (controller-runtime
  v0.23 ships both; the old API was deprecation-warned by staticcheck).
  Code change is a no-op for chart consumers, but the chart ClusterRole
  now also grants `events.k8s.io/events: create,patch` alongside the
  legacy core `events` grant. `helm upgrade` adds the new permission
  automatically.

## v0.2.1

- Bump Go toolchain to 1.25.9 to pick up stdlib fixes for GO-2026-4870
  (TLS 1.3 KeyUpdate DoS), GO-2026-4946 (x509 inefficient policy
  validation), and GO-2026-4947 (x509 chain-building work). v0.2.0 was
  built with go 1.25.8 and tripped govulncheck in CI.

## v0.2.0

### Security

- **Cross-tenant listener tampering fixed.** Ownership of managed listeners is now tracked
  via annotations on the Gateway resource (`gateway-auto-listener.itsh.dev/owner.<listener>`)
  instead of the route-local `gateway-auto-listener/managed-hostnames` annotation. Tenants
  can no longer forge that annotation to delete or hijack another tenant's listeners.
- **HTTPRoute ParentRefs are now checked.** A route must list the managed Gateway in its
  `spec.parentRefs` to be processed. Routes that target unrelated Gateways but happen to
  carry a cert-manager annotation no longer create phantom listeners on the managed Gateway.
- **`hostnameValidation.enabled` defaults to `true`** in the chart. Multi-tenant deployments
  get safe defaults out of the box. Set `hostnameValidation.enabled: false` explicitly if
  you trust every namespace to claim any hostname.

### Migration

The first reconcile after upgrade reads each route's existing `managed-hostnames`
annotation exactly once to seed the new Gateway-side ownership annotations. Two
safety gates make this fallback safe even during the migration window when
listeners have no owner annotations yet:

1. The fallback never claims a listener whose Gateway-side owner annotation already
   names a different route.
2. The fallback never claims a listener whose actual hostname does not pass
   `validateHostname()` for the route's namespace. This blocks the original
   cross-tenant attack: an attacker tenant can no longer claim `victim.com`
   because that hostname fails validation against `tenant-attacker`.

After the first reconcile:

- The legacy annotation is removed from the route.
- All ownership decisions consult the Gateway annotations only.

No manual action is required for existing deployments. The deletion path
(finalizer) also derives the listener set strictly from Gateway-side ownership,
so a tenant deleting a forged route can no longer cause foreign-listener removal.

For cluster operators who relied on the previous `from: All` behavior of allowing routes
from any namespace, ensure routes you want auto-listened set `parentRefs` correctly.

## v0.1.4 and earlier

See git history.
