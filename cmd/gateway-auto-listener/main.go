package main

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	"github.com/itsh-cloud/gateway-auto-listener/internal/controller"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
	version  = "dev"
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(gatewayv1.Install(scheme))
}

func main() {
	var (
		metricsAddr                string
		probeAddr                  string
		gatewayName                string
		gatewayNamespace           string
		allowedDomainSuffix        string
		validatedNSPrefix          string
		validateAllNamespaces      bool
		trustedNamespacesFlag      string
		allowedHostnamesAnnotation string
		holdAfter                  time.Duration
		showVersion                bool
	)

	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "The address the metric endpoint binds to.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.StringVar(&gatewayName, "gateway-name", "default", "Name of the Gateway to manage listeners on.")
	flag.StringVar(&gatewayNamespace, "gateway-namespace", "nginx-gateway", "Namespace of the Gateway.")
	flag.StringVar(&allowedDomainSuffix, "allowed-domain-suffix", "", "Domain suffix for tenant hostnames (e.g., example.com). Empty disables suffix validation.")
	flag.BoolVar(&validateAllNamespaces, "validate-all-namespaces", false, "Validate hostnames in every namespace except those listed in --trusted-namespaces.")
	flag.StringVar(&trustedNamespacesFlag, "trusted-namespaces", "", "Comma-separated namespaces whose routes may claim any hostname. Requires --validate-all-namespaces.")
	flag.StringVar(&validatedNSPrefix, "validated-ns-prefix", "", "Deprecated: use --validate-all-namespaces. Namespace prefix triggering hostname validation; namespaces without it may claim any hostname. Empty disables validation entirely.")
	flag.StringVar(&allowedHostnamesAnnotation, "allowed-hostnames-annotation", "gateway-auto-listener/allowed-hostnames", "Namespace annotation key for allowed custom hostnames.")
	flag.DurationVar(&holdAfter, "hold-listeners-after", 0, "Take a route's listener off the Gateway once its cert-manager Certificate has not been valid for this long and its hostname does not resolve to the Gateway (e.g. 336h). 0 disables it.")
	flag.BoolVar(&showVersion, "version", false, "Print version and exit.")

	opts := zap.Options{Development: false}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	if showVersion {
		fmt.Println(version)
		os.Exit(0)
	}

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	trustedNamespaces, err := parseNamespaceValidation(validateAllNamespaces, trustedNamespacesFlag, validatedNSPrefix)
	if err != nil {
		setupLog.Error(err, "invalid hostname validation flags")
		os.Exit(1)
	}
	if holdAfter < 0 {
		setupLog.Error(errors.New("must not be negative"), "invalid --hold-listeners-after", "value", holdAfter)
		os.Exit(1)
	}
	if validatedNSPrefix != "" {
		setupLog.Info("--validated-ns-prefix is deprecated: routes in namespaces without the prefix may claim any hostname; use --validate-all-namespaces with --trusted-namespaces",
			"prefix", validatedNSPrefix)
	}

	mgrOptions := ctrl.Options{
		Scheme:                 scheme,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         true,
		LeaderElectionID:       "gateway-auto-listener.itsh.dev",
		Metrics: metricsserver.Options{
			BindAddress: metricsAddr,
		},
	}
	if holdAfter > 0 {
		// Every Gateway event reconciles every route, and each reads its listeners'
		// Certificates, so they come from a cache limited to the Gateway's namespace.
		certificate := &unstructured.Unstructured{}
		certificate.SetGroupVersionKind(controller.CertificateGVK)
		mgrOptions.Cache.ByObject = map[client.Object]cache.ByObject{
			certificate: {Namespaces: map[string]cache.Config{gatewayNamespace: {}}},
		}
		mgrOptions.Client.Cache = &client.CacheOptions{Unstructured: true}
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), mgrOptions)
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	if err = (&controller.HTTPRouteReconciler{
		Client:                     mgr.GetClient(),
		Scheme:                     mgr.GetScheme(),
		Recorder:                   mgr.GetEventRecorder("gateway-auto-listener"),
		GatewayName:                gatewayName,
		GatewayNamespace:           gatewayNamespace,
		AllowedDomainSuffix:        allowedDomainSuffix,
		ValidatedNSPrefix:          validatedNSPrefix,
		ValidateAllNamespaces:      validateAllNamespaces,
		TrustedNamespaces:          trustedNamespaces,
		AllowedHostnamesAnnotation: allowedHostnamesAnnotation,
		HoldAfter:                  holdAfter,
		Resolver:                   net.DefaultResolver,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "HTTPRoute")
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("starting manager", "version", version)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}

// parseNamespaceValidation checks the hostname validation flags and returns the trusted
// namespaces. Names must be exact: a pattern such as "tenant-*" would match nothing and
// silently strip the listeners of the namespaces it was meant to trust.
func parseNamespaceValidation(validateAll bool, trusted, prefix string) ([]string, error) {
	if validateAll && prefix != "" {
		return nil, errors.New("--validate-all-namespaces and --validated-ns-prefix are mutually exclusive")
	}
	var names []string
	for _, name := range strings.Split(trusted, ",") {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		if errs := validation.IsDNS1123Label(name); len(errs) > 0 {
			return nil, fmt.Errorf("--trusted-namespaces: %q is not a namespace name: %s", name, strings.Join(errs, "; "))
		}
		names = append(names, name)
	}
	if len(names) > 0 && !validateAll {
		return nil, errors.New("--trusted-namespaces requires --validate-all-namespaces")
	}
	return names, nil
}
