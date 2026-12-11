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
	"fmt"
	"os"
	"strings"
	"time"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	corev1 "k8s.io/api/core/v1"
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
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
	"github.com/scclabs/workspace/pkg/registry"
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
	var metricsCardinality string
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
	var enableIdleReaper bool
	var controllersCSV string
	var registryProviderKind string
	var harborURL, harborUsername, harborPassword string
	var harborInsecure bool
	var harborClusterName, harborProjectPrefix, harborPublicProject string
	var harborStorageQuotaBytes int64
	var harborRobotTTL, harborRotationGrace time.Duration
	var trustedSAPrefixesCSV string
	var platformClientSA string
	var accountsNamespace, managersNamespace string
	var kubeAPIQPS float64
	var kubeAPIBurst, maxConcurrentReconciles int
	var shardID, shardCount int
	var tlsOpts []func(*tls.Config)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0",
		"The address the metrics endpoint binds to (e.g. :8443 for HTTPS, :8080 for HTTP, 0 to disable).")
	flag.StringVar(&metricsCardinality, "metrics-cardinality", controller.MetricsCardinalityFull,
		"Prometheus metrics cardinality mode (full or compact).")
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
	flag.BoolVar(&enableHTTP2, "enable-http2", true,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers.")
	flag.BoolVar(&enableKueue, "enable-kueue", true,
		"Maintain Kueue ClusterQueues, LocalQueues, Cohorts and ResourceFlavors when Kueue is installed.")
	flag.BoolVar(&enableResourcePoolController, "enable-resourcepool-controller", true,
		"Run the ResourcePool, CohortProjection, and NodeHardwareProbe controllers.")
	flag.BoolVar(&enableIdleReaper, "enable-idle-reaper", false,
		"Run the optional IdleReaper controller to warn or evict idle GPU Pods via DCGM metrics.")
	flag.StringVar(&controllersCSV, "controllers", controller.DefaultControllersCSV(),
		"Comma-separated list of controllers to enable ("+controller.DefaultControllersCSV()+").")
	flag.StringVar(&registryProviderKind, "registry-provider", "harbor",
		"Container registry provider kind (harbor, generic, zot).")
	flag.StringVar(&harborURL, "harbor-url", os.Getenv("HARBOR_URL"),
		"Base URL of Harbor for workspace project and robot credential provisioning (empty disables Harbor integration).")
	flag.StringVar(&harborUsername, "harbor-username", os.Getenv("HARBOR_USERNAME"),
		"Harbor admin or system robot username.")
	flag.StringVar(&harborPassword, "harbor-password", os.Getenv("HARBOR_PASSWORD"),
		"Harbor admin or system robot password/secret.")
	flag.BoolVar(&harborInsecure, "harbor-insecure", false,
		"Skip TLS verification and permit plain HTTP when connecting to Harbor.")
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
	flag.Float64Var(&kubeAPIQPS, "kube-api-qps", 100,
		"Maximum queries per second to the Kubernetes API server from controller clients.")
	flag.IntVar(&kubeAPIBurst, "kube-api-burst", 200,
		"Maximum burst queries to the Kubernetes API server from controller clients.")
	flag.IntVar(&maxConcurrentReconciles, "max-concurrent-reconciles", 8,
		"Maximum concurrent reconciles for controllers.")
	flag.IntVar(&shardID, "shard-id", 0,
		"Zero-based shard index for horizontal scaling of tenant-scoped controllers.")
	flag.IntVar(&shardCount, "shard-count", 1,
		"Total number of shards; tenant namespaces are partitioned by fnv32a(namespace) %% shardCount.")
	opts := zap.Options{
		Development: false,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	trustedSAPrefixesSet := false
	controllersSet := false
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "trusted-sa-prefixes":
			trustedSAPrefixesSet = true
		case "controllers":
			controllersSet = true
		}
	})

	if shardCount < 1 || shardID < 0 || shardID >= shardCount {
		setupLog.Error(fmt.Errorf("shard-id %d out of range [0,%d)", shardID, shardCount),
			"Invalid --shard-id/--shard-count flags")
		os.Exit(1)
	}

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	if shardCount > 1 {
		setupLog.Info("Sharding enabled", "shardID", shardID, "shardCount", shardCount)
	}

	compactMetrics, err := controller.ParseMetricsCardinality(metricsCardinality)
	if err != nil {
		setupLog.Error(err, "Invalid --metrics-cardinality flag")
		os.Exit(1)
	}
	if compactMetrics {
		metrics.SetCardinalityMode(true)
		setupLog.Info("Enabled compact Prometheus metrics cardinality mode")
	}

	enabledControllers, err := controller.ParseControllers(controllersCSV, controllersSet, enableResourcePoolController)
	if err != nil {
		setupLog.Error(err, "Invalid --controllers flag")
		os.Exit(1)
	}
	if enableWebhook && !enabledControllers[controller.NameWorkspace] && !enabledControllers[controller.NameQueue] {
		setupLog.Info("Disabling admission webhooks because neither workspace nor queue controller is enabled")
		enableWebhook = false
	}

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

	cacheOpts := controller.BuildManagerCacheOptions(
		enabledControllers,
		enableKueue,
		platform.Namespace(),
		accountsNamespace,
		managersNamespace,
	)

	restCfg := ctrl.GetConfigOrDie()
	if kubeAPIQPS > 0 {
		restCfg.QPS = float32(kubeAPIQPS)
	}
	if kubeAPIBurst > 0 {
		restCfg.Burst = kubeAPIBurst
	}
	mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
		Scheme:                 scheme,
		Cache:                  cacheOpts,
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

	cfg := &platform.Loader{Reader: mgr.GetClient(), Namespace: platform.Namespace()}
	kueue := enableKueue && kf.KueueInstalled(mgr.GetRESTMapper())
	if !kueue {
		setupLog.Info("Kueue API not in use; queues, cohorts and flavors are skipped")
	}
	if err := controller.SetupManagerFieldIndexes(mgr, enabledControllers, kueue); err != nil {
		setupLog.Error(err, "Failed to register cache field indexes")
		os.Exit(1)
	}

	needHarbor := enabledControllers[controller.NameWorkspace] || enabledControllers[controller.NameRegistry]
	var regProvider registry.Provider
	if strings.TrimSpace(harborURL) != "" && needHarbor {
		prov, hErr := registry.NewProvider(registry.ProviderConfig{
			Kind: registry.ProviderKind(registryProviderKind),
			Config: registry.Config{
				URL:                 harborURL,
				Username:            harborUsername,
				Password:            harborPassword,
				Insecure:            harborInsecure,
				AllowInsecureHTTP:   harborInsecure,
				ClusterName:         harborClusterName,
				ProjectPrefix:       harborProjectPrefix,
				PublicProject:       harborPublicProject,
				StorageQuotaBytes:   harborStorageQuotaBytes,
				RobotTTL:            harborRobotTTL,
				RotationGracePeriod: harborRotationGrace,
			},
		})
		if hErr != nil {
			setupLog.Error(hErr, "Failed to initialize registry provider", "provider", registryProviderKind)
			os.Exit(1)
		}
		regProvider = prov
		setupLog.Info("Registry integration enabled",
			"provider", registryProviderKind, "url", harborURL, "clusterName", harborClusterName,
			"projectPrefix", harborProjectPrefix, "publicProject", harborPublicProject)
		if (registryProviderKind == "" || registryProviderKind == "harbor") && strings.TrimSpace(harborClusterName) == "" {
			setupLog.Info("WARNING: --harbor-cluster-name is empty; robot names are not cluster-scoped, " +
				"so clusters sharing this Harbor without distinct names will rotate each other's robots")
		}
	}

	var hardwareCatalog *controller.ClusterHardwareCatalog
	if enabledControllers[controller.NameResourcePool] && kueue {
		hardwareCatalog = controller.NewClusterHardwareCatalog()
	}
	var nodeAccounting *controller.NodeAccountingStore
	// Cluster-global controllers must run on exactly one shard so that
	// ResourcePool accounting, cohort projection and node hardware probing do not
	// race across replicas.
	clusterGlobal := shardID == 0
	if enabledControllers[controller.NameResourcePool] && clusterGlobal {
		nodeAccounting = controller.NewNodeAccountingStore()
	}

	reconcilers := map[string]interface{ SetupWithManager(ctrl.Manager) error }{}
	var sharedSecretCache cache.Cache
	if enabledControllers[controller.NameSync] || enabledControllers[controller.NameWorkspace] {
		var cacheErr error
		sharedSecretCache, cacheErr = cache.New(mgr.GetConfig(), cache.Options{
			Scheme: mgr.GetScheme(),
			Mapper: mgr.GetRESTMapper(),
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Secret{}: {
					Namespaces: map[string]cache.Config{
						platform.Namespace(): {
							LabelSelector: labels.SelectorFromSet(labels.Set{naming.LabelShareable: "true"}),
						},
					},
				},
			},
		})
		if cacheErr != nil {
			setupLog.Error(cacheErr, "Failed to create shared Secret watch cache")
			os.Exit(1)
		}
		if addErr := mgr.Add(sharedSecretCache); addErr != nil {
			setupLog.Error(addErr, "Failed to register shared Secret watch cache")
			os.Exit(1)
		}
	}
	if enabledControllers[controller.NameWorkspace] {
		reconcilers[controller.NameWorkspace] = &controller.WorkspaceReconciler{
			Client:                  mgr.GetClient(),
			APIReader:               mgr.GetAPIReader(),
			SharedSecretCache:       sharedSecretCache,
			Scheme:                  mgr.GetScheme(),
			RESTMapper:              mgr.GetRESTMapper(),
			Config:                  cfg,
			Recorder:                mgr.GetEventRecorder("workspace-controller"),
			Kueue:                   kueue,
			ResourcePoolEnabled:     enabledControllers[controller.NameResourcePool],
			AccessDisabled:          !enabledControllers[controller.NameAccess],
			StorageDisabled:         !enabledControllers[controller.NameStorage],
			RegistryDisabled:        !enabledControllers[controller.NameRegistry],
			ObservabilityDisabled:   !enabledControllers[controller.NameObservability],
			SyncDisabled:            !enabledControllers[controller.NameSync],
			Harbor:                  regProvider,
			PlatformClientSA:        platformClientSA,
			PlatformClientNamespace: platform.Namespace(),
			AccountsNamespace:       accountsNamespace,
			ManagersNamespace:       managersNamespace,
			MaxConcurrentReconciles: maxConcurrentReconciles,
		}
	}
	if enabledControllers[controller.NameSync] {
		reconcilers[controller.NameSync] = &controller.NamespaceSyncReconciler{
			Client:                  mgr.GetClient(),
			APIReader:               mgr.GetAPIReader(),
			Config:                  cfg,
			Recorder:                mgr.GetEventRecorder("workspace-sync"),
			SharedSecretCache:       sharedSecretCache,
			PlatformNamespace:       platform.Namespace(),
			AccountsNamespace:       accountsNamespace,
			ManagersNamespace:       managersNamespace,
			MaxConcurrentReconciles: maxConcurrentReconciles,
		}
	}
	if enabledControllers[controller.NameResourcePool] && !clusterGlobal {
		setupLog.Info("Skipping cluster-global controllers on non-zero shard",
			"shardID", shardID, "shardCount", shardCount,
			"controllers", "resourcepool,cohort,hardware-probe,PriorityClassInstaller")
	}
	if enabledControllers[controller.NameResourcePool] && clusterGlobal {
		reconcilers[controller.NameResourcePool] = &controller.ResourcePoolReconciler{
			Client:                  mgr.GetClient(),
			Config:                  cfg,
			Recorder:                mgr.GetEventRecorder("workspace-resourcepool"),
			Accounting:              nodeAccounting,
			ClusterIndex:            controller.NewClusterStateIndex(),
			MaxConcurrentReconciles: maxConcurrentReconciles,
		}
		if kueue {
			reconcilers["cohort"] = &controller.CohortProjectionReconciler{
				Client:   mgr.GetClient(),
				Config:   cfg,
				Recorder: mgr.GetEventRecorder("workspace-cohort"),
				Catalog:  hardwareCatalog,
			}
		}
		reconcilers["hardware-probe"] = &controller.NodeHardwareProbeReconciler{
			Client:                  mgr.GetClient(),
			Config:                  cfg,
			Recorder:                mgr.GetEventRecorder("workspace-hardware-probe"),
			MaxConcurrentReconciles: maxConcurrentReconciles,
		}
		if err := mgr.Add(controller.PriorityClassInstaller{
			Client: mgr.GetClient(),
			Config: cfg,
		}); err != nil {
			setupLog.Error(err, "Failed to add PriorityClass installer")
			os.Exit(1)
		}
	}
	if enabledControllers[controller.NameNetwork] {
		reconcilers[controller.NameNetwork] = &controller.NamespaceNetworkReconciler{
			Client:                  mgr.GetClient(),
			APIReader:               mgr.GetAPIReader(),
			RESTMapper:              mgr.GetRESTMapper(),
			Config:                  cfg,
			Recorder:                mgr.GetEventRecorder("workspace-network"),
			AccountsNamespace:       accountsNamespace,
			ManagersNamespace:       managersNamespace,
			MaxConcurrentReconciles: maxConcurrentReconciles,
		}
	}
	if enabledControllers[controller.NameQuota] {
		reconcilers[controller.NameQuota] = &controller.NamespaceQuotaReconciler{
			Client:                  mgr.GetClient(),
			APIReader:               mgr.GetAPIReader(),
			Config:                  cfg,
			Recorder:                mgr.GetEventRecorder("workspace-quota"),
			PlatformNamespace:       platform.Namespace(),
			AccountsNamespace:       accountsNamespace,
			ManagersNamespace:       managersNamespace,
			MaxConcurrentReconciles: maxConcurrentReconciles,
		}
	}
	if enabledControllers[controller.NameQueue] {
		reconcilers[controller.NameQueue] = &controller.NamespaceQueueReconciler{
			Client:                  mgr.GetClient(),
			APIReader:               mgr.GetAPIReader(),
			Config:                  cfg,
			Recorder:                mgr.GetEventRecorder("workspace-queue"),
			Catalog:                 hardwareCatalog,
			Kueue:                   kueue,
			ResourcePoolEnabled:     enabledControllers[controller.NameResourcePool],
			PlatformNamespace:       platform.Namespace(),
			AccountsNamespace:       accountsNamespace,
			ManagersNamespace:       managersNamespace,
			MaxConcurrentReconciles: maxConcurrentReconciles,
		}
	}
	if enabledControllers[controller.NameAccess] {
		reconcilers[controller.NameAccess] = &controller.NamespaceAccessReconciler{
			Client:                  mgr.GetClient(),
			APIReader:               mgr.GetAPIReader(),
			Config:                  cfg,
			Recorder:                mgr.GetEventRecorder("workspace-access"),
			PlatformNamespace:       platform.Namespace(),
			AccountsNamespace:       accountsNamespace,
			ManagersNamespace:       managersNamespace,
			MaxConcurrentReconciles: maxConcurrentReconciles,
		}
	}
	if enabledControllers[controller.NameRegistry] {
		reconcilers[controller.NameRegistry] = &controller.NamespaceRegistryReconciler{
			Client:                  mgr.GetClient(),
			APIReader:               mgr.GetAPIReader(),
			Config:                  cfg,
			Harbor:                  regProvider,
			Recorder:                mgr.GetEventRecorder("workspace-registry"),
			WorkspaceEnabled:        enabledControllers[controller.NameWorkspace],
			PlatformNamespace:       platform.Namespace(),
			AccountsNamespace:       accountsNamespace,
			ManagersNamespace:       managersNamespace,
			MaxConcurrentReconciles: maxConcurrentReconciles,
		}
	}
	if enabledControllers[controller.NameStorage] {
		reconcilers[controller.NameStorage] = &controller.NamespaceStorageReconciler{
			Client:                  mgr.GetClient(),
			APIReader:               mgr.GetAPIReader(),
			Config:                  cfg,
			Recorder:                mgr.GetEventRecorder("workspace-storage"),
			PlatformNamespace:       platform.Namespace(),
			AccountsNamespace:       accountsNamespace,
			ManagersNamespace:       managersNamespace,
			MaxConcurrentReconciles: maxConcurrentReconciles,
		}
	}
	if enabledControllers[controller.NameObservability] {
		reconcilers[controller.NameObservability] = &controller.NamespaceObservabilityReconciler{
			Client:                  mgr.GetClient(),
			APIReader:               mgr.GetAPIReader(),
			RESTMapper:              mgr.GetRESTMapper(),
			Config:                  cfg,
			Recorder:                mgr.GetEventRecorder("workspace-observability"),
			PlatformNamespace:       platform.Namespace(),
			AccountsNamespace:       accountsNamespace,
			ManagersNamespace:       managersNamespace,
			MaxConcurrentReconciles: maxConcurrentReconciles,
		}
	}
	if enableIdleReaper {
		reconcilers["idle-reaper"] = &controller.IdleReaperReconciler{
			Client:                  mgr.GetClient(),
			APIReader:               mgr.GetAPIReader(),
			Config:                  cfg,
			Recorder:                mgr.GetEventRecorder("workspace-idle-reaper"),
			MaxConcurrentReconciles: maxConcurrentReconciles,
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
		quotaCacheEnabled := enabledControllers[controller.NameWorkspace] || enabledControllers[controller.NameQuota]
		secretCacheEnabled := enabledControllers[controller.NameWorkspace] || enabledControllers[controller.NameRegistry]
		decoder := admission.NewDecoder(mgr.GetScheme())
		ws := mgr.GetWebhookServer()
		ws.Register("/mutate--v1-pod", &admission.Webhook{
			Handler: &wswebhook.PodMutator{
				Client:             mgr.GetAPIReader(),
				CatalogReader:      mgr.GetClient(),
				Decoder:            decoder,
				Config:             cfg,
				KueueEnabled:       kueue,
				TrustedSAPrefixes:  trustedPrefixes,
				IdentityNamespaces: identityNamespaces,
				QuotaCacheEnabled:  quotaCacheEnabled,
				SecretCacheEnabled: secretCacheEnabled,
			},
		})
		ws.Register("/mutate-workload", &admission.Webhook{
			Handler: &wswebhook.WorkloadMutator{
				Client:             mgr.GetAPIReader(),
				CatalogReader:      mgr.GetClient(),
				Config:             cfg,
				KueueEnabled:       kueue,
				TrustedSAPrefixes:  trustedPrefixes,
				IdentityNamespaces: identityNamespaces,
				SecretCacheEnabled: secretCacheEnabled,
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
