/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"crypto/tls"
	"flag"
	"os"
	"strings"
	"time"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	workspacev1alpha1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/controller"
	wswebhook "github.com/scclabs/workspace/internal/webhook"
	"github.com/scclabs/workspace/pkg/harbor"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(workspacev1alpha1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

// nolint:gocyclo
func main() {
	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var webhookCertPath, webhookCertName, webhookCertKey string
	var webhookPort int
	var enableLeaderElection bool
	var probeAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var enableKueue bool
	var enableWebhook bool
	var enableResourcePoolController bool
	var harborURL, harborUsername, harborPassword string
	var harborInsecure bool
	var harborClusterName, harborProjectPrefix, harborPublicProject string
	var harborStorageQuotaBytes int64
	var harborRobotTTL, harborRotationGrace time.Duration
	var trustedSAPrefixesCSV string
	var platformClientSA string
	var accountsNamespace, managersNamespace string
	var tlsOpts []func(*tls.Config)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0",
		"The address the metrics endpoint binds to (e.g. :8443 for HTTPS, :8080 for HTTP, 0 to disable).")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081",
		"The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS.")
	flag.StringVar(&webhookCertPath, "webhook-cert-path", "",
		"The directory that contains the webhook certificate.")
	flag.StringVar(&webhookCertName, "webhook-cert-name", "tls.crt",
		"The name of the webhook certificate file.")
	flag.StringVar(&webhookCertKey, "webhook-cert-key", "tls.key",
		"The name of the webhook key file.")
	flag.IntVar(&webhookPort, "webhook-port", 9443,
		"Port the webhook server listens on when --enable-webhook is true.")
	flag.BoolVar(&enableWebhook, "enable-webhook", false,
		"Serve the Pod admission webhook that applies InstanceType defaults.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt",
		"The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key",
		"The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers.")
	flag.BoolVar(&enableKueue, "enable-kueue", true,
		"Maintain Kueue ClusterQueues, LocalQueues, Cohorts and ResourceFlavors when Kueue is installed.")
	flag.BoolVar(&enableResourcePoolController, "enable-resourcepool-controller", true,
		"Run the ResourcePool, CohortProjection, and NodeHardwareProbe controllers.")
	flag.StringVar(&harborURL, "harbor-url", os.Getenv("HARBOR_URL"),
		"Base URL of Harbor for workspace project and robot credential provisioning (empty disables Harbor integration).")
	flag.StringVar(&harborUsername, "harbor-username", os.Getenv("HARBOR_USERNAME"),
		"Harbor admin or system robot username.")
	flag.StringVar(&harborPassword, "harbor-password", os.Getenv("HARBOR_PASSWORD"),
		"Harbor admin or system robot password/secret.")
	flag.BoolVar(&harborInsecure, "harbor-insecure", false,
		"Skip TLS verification when connecting to Harbor.")
	flag.StringVar(&harborClusterName, "harbor-cluster-name", os.Getenv("HARBOR_CLUSTER_NAME"),
		"Cluster identifier recorded in Harbor project ownership labels and robot names.")
	flag.StringVar(&harborProjectPrefix, "harbor-project-prefix", harbor.DefaultProjectPrefix,
		"Optional prefix for Harbor projects provisioned per workspace (empty uses 1:1 namespace name).")
	flag.StringVar(&harborPublicProject, "harbor-public-project", harbor.DefaultPublicProject,
		"Public Harbor project included in workspace pull robot permissions.")
	flag.Int64Var(&harborStorageQuotaBytes, "harbor-storage-quota-bytes", -1,
		"Default Harbor project storage quota in bytes (-1 for unlimited).")
	flag.DurationVar(&harborRobotTTL, "harbor-robot-ttl", harbor.DefaultRobotTTL,
		"Lifetime of Harbor robot accounts provisioned for workspaces.")
	flag.DurationVar(&harborRotationGrace, "harbor-rotation-grace-period", harbor.DefaultRotationGracePeriod,
		"Grace period before retiring the previous robot slot after Secret update.")
	flag.StringVar(&trustedSAPrefixesCSV, "trusted-sa-prefixes", "",
		"Comma-separated ServiceAccount username prefixes exempted from tenant admission restrictions.")
	flag.StringVar(&platformClientSA, "platform-client-sa", "",
		"Optional platform client ServiceAccount name bound to workspace-admin inside each Workspace namespace.")
	flag.StringVar(&accountsNamespace, "accounts-namespace", naming.AccountsNamespace,
		"Namespace holding Tier 2 per-Workspace tenant ServiceAccounts.")
	flag.StringVar(&managersNamespace, "managers-namespace", naming.ManagersNamespace,
		"Namespace holding Tier 1 global platform and workspace manager ServiceAccounts.")
	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	trustedSAPrefixesSet := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "trusted-sa-prefixes" {
			trustedSAPrefixesSet = true
		}
	})

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("Disabling HTTP/2")
		c.NextProtos = []string{"http/1.1"}
	}
	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	effectiveWebhookPort := -1
	if enableWebhook {
		effectiveWebhookPort = webhookPort
	}
	webhookServerOptions := webhook.Options{
		TLSOpts: tlsOpts,
		Port:    effectiveWebhookPort,
	}
	if enableWebhook && len(webhookCertPath) > 0 {
		setupLog.Info("Initializing webhook certificate watcher",
			"webhook-cert-path", webhookCertPath,
			"webhook-cert-name", webhookCertName,
			"webhook-cert-key", webhookCertKey)
		webhookServerOptions.CertDir = webhookCertPath
		webhookServerOptions.CertName = webhookCertName
		webhookServerOptions.KeyName = webhookCertKey
	}
	webhookServer := webhook.NewServer(webhookServerOptions)

	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}
	if secureMetrics {
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}
	if len(metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher",
			"metrics-cert-path", metricsCertPath,
			"metrics-cert-name", metricsCertName,
			"metrics-cert-key", metricsCertKey)
		metricsServerOptions.CertDir = metricsCertPath
		metricsServerOptions.CertName = metricsCertName
		metricsServerOptions.KeyName = metricsCertKey
	}

	managed := cache.ByObject{
		Label: labels.SelectorFromSet(labels.Set{naming.LabelManagedBy: naming.ManagedBy}),
	}
	platformNS := cache.ByObject{
		Namespaces: map[string]cache.Config{platform.Namespace(): {}},
	}
	// Only platform-manager ServiceAccounts are watched (workspace-managers); all other
	// ServiceAccount reads go through the uncached APIReader, so a cluster-wide cache
	// would be a needless memory/etcd-watch cost on large clusters.
	identitySA := cache.ByObject{
		Namespaces: map[string]cache.Config{managersNamespace: {}},
	}
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme: scheme,
		Cache: cache.Options{
			DefaultTransform: cache.TransformStripManagedFields(),
			ByObject: map[client.Object]cache.ByObject{
				&corev1.ResourceQuota{}:       managed,
				&corev1.ConfigMap{}:           platformNS,
				&networkingv1.NetworkPolicy{}: managed,
				&rbacv1.RoleBinding{}:         managed,
				&corev1.ServiceAccount{}:      identitySA,
			},
		},
		Client:                 client.Options{Cache: &client.CacheOptions{Unstructured: true}},
		Metrics:                metricsServerOptions,
		WebhookServer:          webhookServer,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "workspace.scclabs.dev",
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	cfg := &platform.Loader{Reader: mgr.GetAPIReader(), Namespace: platform.Namespace()}
	kueue := enableKueue && kf.KueueInstalled(mgr.GetRESTMapper())
	if !kueue {
		setupLog.Info("Kueue API not in use; queues, cohorts and flavors are skipped")
	}

	var harborClient *harbor.Client
	if strings.TrimSpace(harborURL) != "" {
		var hErr error
		harborClient, hErr = harbor.NewClient(harbor.Config{
			URL:                 harborURL,
			Username:            harborUsername,
			Password:            harborPassword,
			Insecure:            harborInsecure,
			ClusterName:         harborClusterName,
			ProjectPrefix:       harborProjectPrefix,
			PublicProject:       harborPublicProject,
			StorageQuotaBytes:   harborStorageQuotaBytes,
			RobotTTL:            harborRobotTTL,
			RotationGracePeriod: harborRotationGrace,
		})
		if hErr != nil {
			setupLog.Error(hErr, "Failed to initialize Harbor client")
			os.Exit(1)
		}
		setupLog.Info("Harbor integration enabled",
			"harborURL", harborURL, "clusterName", harborClusterName,
			"projectPrefix", harborProjectPrefix, "publicProject", harborPublicProject)
		if strings.TrimSpace(harborClusterName) == "" {
			setupLog.Info("WARNING: --harbor-cluster-name is empty; robot names are not cluster-scoped, " +
				"so clusters sharing this Harbor without distinct names will rotate each other's robots")
		}
	}

	reconcilers := map[string]interface{ SetupWithManager(ctrl.Manager) error }{
		"workspace": &controller.WorkspaceReconciler{
			Client:                  mgr.GetClient(),
			APIReader:               mgr.GetAPIReader(),
			Scheme:                  mgr.GetScheme(),
			RESTMapper:              mgr.GetRESTMapper(),
			Config:                  cfg,
			Kueue:                   kueue,
			ResourcePoolEnabled:     enableResourcePoolController,
			Harbor:                  harborClient,
			PlatformClientSA:        platformClientSA,
			PlatformClientNamespace: platform.Namespace(),
			AccountsNamespace:       accountsNamespace,
			ManagersNamespace:       managersNamespace,
		},
	}
	if enableResourcePoolController {
		reconcilers["resourcepool"] = &controller.ResourcePoolReconciler{
			Client: mgr.GetClient(),
			Config: cfg,
		}
		if kueue {
			reconcilers["cohort"] = &controller.CohortProjectionReconciler{Client: mgr.GetClient(), Config: cfg}
		}
		reconcilers["hardware-probe"] = &controller.NodeHardwareProbeReconciler{
			Client: mgr.GetClient(),
			Config: cfg,
		}
		if err := mgr.Add(controller.PriorityClassInstaller{Client: mgr.GetClient()}); err != nil {
			setupLog.Error(err, "Failed to add PriorityClass installer")
			os.Exit(1)
		}
	}
	for name, r := range reconcilers {
		if err := r.SetupWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create controller", "controller", name)
			os.Exit(1)
		}
	}
	if enableWebhook {
		trustedPrefixes := wswebhook.BuildTrustedSAPrefixes(platform.Namespace(), trustedSAPrefixesCSV, trustedSAPrefixesSet)
		identityNamespaces := []string{accountsNamespace, managersNamespace}
		decoder := admission.NewDecoder(mgr.GetScheme())
		ws := mgr.GetWebhookServer()
		ws.Register("/mutate--v1-pod", &admission.Webhook{
			Handler: &wswebhook.PodMutator{
				Client:             mgr.GetAPIReader(),
				Decoder:            decoder,
				Config:             cfg,
				KueueEnabled:       kueue,
				TrustedSAPrefixes:  trustedPrefixes,
				IdentityNamespaces: identityNamespaces,
			},
		})
		ws.Register("/mutate-workload", &admission.Webhook{
			Handler: &wswebhook.WorkloadMutator{
				Client:             mgr.GetAPIReader(),
				Config:             cfg,
				KueueEnabled:       kueue,
				TrustedSAPrefixes:  trustedPrefixes,
				IdentityNamespaces: identityNamespaces,
			},
		})
		setupLog.Info("Registered admission webhooks", "port", effectiveWebhookPort)
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}
