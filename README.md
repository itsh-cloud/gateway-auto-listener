# gateway-auto-listener

[![CI](https://github.com/itsh-cloud/gateway-auto-listener/actions/workflows/ci.yaml/badge.svg)](https://github.com/itsh-cloud/gateway-auto-listener/actions/workflows/ci.yaml)
[![Go Report Card](https://goreportcard.com/badge/github.com/itsh-cloud/gateway-auto-listener)](https://goreportcard.com/report/github.com/itsh-cloud/gateway-auto-listener)
[![License](https://img.shields.io/github/license/itsh-cloud/gateway-auto-listener)](LICENSE)
[![Release](https://img.shields.io/github/v/release/itsh-cloud/gateway-auto-listener)](https://github.com/itsh-cloud/gateway-auto-listener/releases)

Kubernetes controller that automatically creates Gateway API HTTPS listeners from HTTPRoutes annotated with cert-manager issuer annotations.

## Problem

The Gateway API requires HTTPS listeners to be explicitly defined on a Gateway before HTTPRoutes can attach to them. When using cert-manager to provision TLS certificates, you need to manually create a listener for each hostname. This controller closes the gap by watching HTTPRoutes and auto-creating the corresponding Gateway listeners with TLS configuration.

## How It Works

```
HTTPRoute (with cert-manager annotation)
    |
    v
gateway-auto-listener detects new/updated HTTPRoute
    |
    v
Creates HTTPS listener on Gateway
  - Port 443, TLS terminate mode
  - Certificate reference: <hostname>-tls
  - AllowedRoutes: from all namespaces
    |
    v
cert-manager sees the listener and provisions a certificate
    |
    v
HTTPRoute attaches to the new listener
```

### Comparison with cert-manager gateway-shim

cert-manager's [gateway-shim](https://cert-manager.io/docs/usage/gateway/) works in the opposite direction: given an existing Gateway listener, it creates a Certificate resource. **gateway-auto-listener** creates the listener itself from HTTPRoute annotations — they complement each other.

## Prerequisites

- Kubernetes >= 1.28
- [Gateway API](https://gateway-api.sigs.k8s.io/) CRDs installed
- [cert-manager](https://cert-manager.io/) installed
- A Gateway implementation (e.g., NGINX Gateway Fabric, Envoy Gateway, Istio)

## Compatibility

| Implementation | Status |
|----------------|--------|
| NGINX Gateway Fabric | Tested |
| Envoy Gateway | Untested (should work) |
| Istio | Untested (should work) |
| Other | Untested |

## Quick Start

```bash
# Install CRDs (if not already present)
kubectl apply -f https://github.com/kubernetes-sigs/gateway-api/releases/latest/download/standard-install.yaml

# Deploy gateway-auto-listener
kubectl apply -f https://raw.githubusercontent.com/itsh-cloud/gateway-auto-listener/main/deploy/manifests.yaml

# Create an HTTPRoute with a cert-manager annotation
kubectl apply -f - <<EOF
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: my-app
  annotations:
    cert-manager.io/cluster-issuer: letsencrypt-prod
spec:
  hostnames:
    - my-app.example.com
  parentRefs:
    - name: default
      namespace: nginx-gateway
  rules:
    - backendRefs:
        - name: my-app
          port: 80
EOF
```

The controller will automatically create an HTTPS listener for `my-app.example.com` on the Gateway.

## Installation

### Helm

```bash
helm install gateway-auto-listener oci://ghcr.io/itsh-cloud/charts/gateway-auto-listener \
  --namespace nginx-gateway \
  --set gateway.name=default \
  --set gateway.namespace=nginx-gateway
```

Or from source:

```bash
git clone https://github.com/itsh-cloud/gateway-auto-listener.git
helm install gateway-auto-listener ./chart/gateway-auto-listener \
  --namespace nginx-gateway
```

### Raw Manifests

```bash
kubectl apply -f https://raw.githubusercontent.com/itsh-cloud/gateway-auto-listener/main/deploy/manifests.yaml
```

## Configuration

| Flag | Default | Description |
|------|---------|-------------|
| `--gateway-name` | `default` | Name of the Gateway to manage listeners on |
| `--gateway-namespace` | `nginx-gateway` | Namespace of the Gateway |
| `--validate-all-namespaces` | `false` | Validate hostnames in every namespace except those in `--trusted-namespaces` |
| `--trusted-namespaces` | `""` | Comma-separated namespaces whose routes may claim any hostname (requires `--validate-all-namespaces`) |
| `--validated-ns-prefix` | `""` (disabled) | Deprecated. Namespace prefix triggering hostname validation |
| `--allowed-domain-suffix` | `""` | Domain suffix for tenant default subdomains |
| `--allowed-hostnames-annotation` | `gateway-auto-listener/allowed-hostnames` | Namespace annotation key for allowed custom hostnames |
| `--hold-listeners-after` | `0` (disabled) | Take a listener off the Gateway once its certificate has not been valid for this long and its hostname does not resolve to the Gateway (see [Listener Holds](#listener-holds)) |
| `--metrics-bind-address` | `:8080` | Metrics endpoint bind address |
| `--health-probe-bind-address` | `:8081` | Health probe bind address |
| `--version` | | Print version and exit |

### Helm Values

See [values.yaml](chart/gateway-auto-listener/values.yaml) for all available Helm values.

## Hostname Validation

With `--validate-all-namespaces`, routes in every namespace are subject to hostname validation, except namespaces named in `--trusted-namespaces`. Trust only namespaces whose HTTPRoutes are written by the cluster operator: a route there can claim any hostname, including one served by a ListenerSet, and a Gateway listener takes precedence over a ListenerSet listener for the same hostname.

A validated namespace may use:

1. **Default subdomain**: `<anything>.<namespace>.<domain-suffix>` is always allowed (when `--allowed-domain-suffix` is set).
2. **Custom domains**: Listed in the namespace annotation (comma-separated). Subdomains are also allowed. A `*.apex` entry allows any hostname strictly below `apex` (not `apex` itself); malformed wildcard entries (`*`, `*foo.bar`) match nothing.

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: tenant-acme
  annotations:
    gateway-auto-listener/allowed-hostnames: "acme.com, shop.acme.org, *.staging.acme.org"
```

### Deprecated: `--validated-ns-prefix`

With `--validated-ns-prefix` (e.g., `tenant-`), only namespaces matching the prefix are validated, and every other namespace can use any hostname. Any namespace where someone other than the cluster operator can create HTTPRoutes can then take over listeners and certificates for other hostnames. The flag still works and logs a deprecation warning at startup. It cannot be combined with `--validate-all-namespaces`.

To migrate:

1. List the namespaces outside the prefix whose routes own listeners: the Gateway annotations `gateway-auto-listener.itsh.dev/owner.<listener>` name each owning route as `<namespace>/<name>`.
2. For each, either add its hostnames to its allowed-hostnames annotation or add the namespace to `--trusted-namespaces`.
3. Replace `--validated-ns-prefix` with `--validate-all-namespaces`. A listener owned by a route whose hostname no longer validates is removed on the next reconcile.

With the Helm chart, set `hostnameValidation.allNamespaces: true` and `hostnameValidation.trustedNamespaces`.

## Listener Holds

A route keeps its listener after its hostname moves to another server. cert-manager then cannot renew the certificate over HTTP-01, so the Certificate expires and its Order, Challenge and solver route stay pending.

With `--hold-listeners-after` (chart: `listenerHold.after`), the controller takes such a listener off the Gateway once both hold:

- its cert-manager Certificate has not been valid for the configured time: it expired that long ago, or it was never issued and was created that long ago;
- its hostname does not exist, or resolves only to addresses that are not in the Gateway's `status.addresses`.

A certificate can renew through a proxy in front of the Gateway, so DNS alone never holds a listener, and neither does a failed lookup. Wildcard hostnames are never held.

Without the listener, cert-manager removes the Certificate with its pending Order and Challenge. The route keeps ownership: the Gateway records the hold in a `gateway-auto-listener.itsh.dev/held.<listener>` annotation, and the route gets a `ListenerHeld` warning event. The listener returns once the hostname resolves to the Gateway, the route's spec changes or holds are turned off, and the route gets a `ListenerReleased` event. While a listener is held, its name stays with its route: another route naming the same hostname does not get a listener for it.

Hostnames are resolved in the background, a few at a time, so a slow name server never holds up the controller. While holds are enabled, every route is rechecked every 15 minutes; a hold or release takes effect on the first recheck after the answer arrives. Answers are kept for 5 minutes, failed lookups for 30.

Each held listener is exported as `gateway_auto_listener_held_listener{listener, route}` with the value 1, read from the Gateway when scraped, so every replica reports the same set. A proxy that accepts an expired origin certificate keeps a site up after its renewals stop, until the hold takes it down: alerting on a new series of this metric shows each hold as it happens.

The controller then needs `get`, `list` and `watch` on `certificates.cert-manager.io` in the Gateway's namespace, and it exits at startup if it cannot list and watch them there. The chart adds that Role when `listenerHold.after` is set; with the raw manifests, grant it yourself.

## Uninstall

Before uninstalling, ensure you clean up managed listeners. The controller uses finalizers to remove listeners when HTTPRoutes are deleted. If you remove the controller first, finalizers on existing HTTPRoutes will prevent their deletion.

```bash
# Option 1: Delete all managed HTTPRoutes first, then uninstall
kubectl delete httproutes -A -l cert-manager.io/cluster-issuer

# Option 2: Remove finalizers manually
kubectl get httproutes -A -o json | jq '.items[] | select(.metadata.finalizers[]? == "gateway-auto-listener/finalizer") | .metadata.name + " -n " + .metadata.namespace' -r | xargs -I {} kubectl patch httproute {} --type=json -p='[{"op":"remove","path":"/metadata/finalizers"}]'

# Then uninstall
helm uninstall gateway-auto-listener
# or
kubectl delete -f deploy/manifests.yaml
```

## Troubleshooting

**Listener not created**: Check that the HTTPRoute has a `cert-manager.io/cluster-issuer` or `cert-manager.io/issuer` annotation.

**Hostname rejected**: Check the namespace annotation for allowed hostnames and verify the `--trusted-namespaces` (or deprecated `--validated-ns-prefix`) and `--allowed-domain-suffix` flags.

**Listener missing for a hostname**: Look for a `gateway-auto-listener.itsh.dev/held.<listener>` annotation on the Gateway and a `ListenerHeld` event on the route (see [Listener Holds](#listener-holds)).

**`ListenerNameConflict` event**: A listener name is the hostname with dots replaced by dashes and `*` by `wildcard`, so `app.web.example.org` and `app-web.example.org` share `https-app-web-example-org`, and `*.example.org` and `wildcard.example.org` share `https-wildcard-example-org`. Names can also coincide across namespaces under the default suffix: with `--allowed-domain-suffix=example.org`, `a-b.c.example.org` in namespace `c` and `a.b-c.example.org` in namespace `b-c` both become `https-a-b-c-example-org`. Only one hostname per name gets a listener: the one whose listener is already on the Gateway, or else the one whose route claims the name first, and within one route the hostname listed first. The other gets this event, which also says when the name belongs to another route. A route whose hostname another route's listener already serves to it, as when routes in one namespace split a hostname by path, gets no event.

**Route no longer managed**: A route that drops its parentRef to the managed Gateway or its cert-manager issuer annotation releases its listeners, with or without the finalizer. A route that only drops the parentRef keeps the finalizer, since an instance for another Gateway may hold it.

**Finalizer stuck on HTTPRoute**: The controller must be running to process finalizer removal. If the controller is gone, manually remove the finalizer.

**Route deleted without its finalizer**: The controller removes the listener and annotations of a route that no longer exists once it sees the deletion, or else on the next reconcile of any other route the controller manages (one with a cert-manager issuer annotation and a parentRef to the managed Gateway). This cleanup never touches a listener whose owner route still exists.

## License

Apache 2.0 - see [LICENSE](LICENSE).

Built and maintained by [ITSH](https://itsh.dev), where it runs in production.
