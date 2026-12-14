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
	"strconv"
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
	"k8s.io/client-go/rest"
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
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/platformloader"
	wswebhook "github.com/scclabs/workspace/internal/webhook"
	"github.com/scclabs/workspace/pkg/harbor"
	"github.com/scclabs/workspace/pkg/metrics"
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
	var controllersCSV string
	var enabledIntegrationsCSV string
	var mode string
	var trustedSAPrefixesCSV string
	var managerSAName string
	var accountsNamespace, managersNamespace string
	var kubeAPIQPS float64
	var kubeAPIBurst int
	var webhookKubeAPIQPS float64
	var webhookKubeAPIBurst int
	var maxConcurrentReconciles int
	var shardID, shardCount int
	var harborURL, harborCAFile, harborClusterName, harborProjectPrefix, harborPublicProject string
	var harborInsecure, harborAllowInsecureHTTP bool
	var harborStorageQuotaBytes int64
	var harborRobotTTL, harborRotationGracePeriod time.Duration
	var harborRotationThreshold float64
	var tlsOpts []func(*tls.Config)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0",
		"The address the metrics endpoint binds to (e.g. :8443 for HTTPS, :8080 for HTTP, 0 to disable).")
	flag.StringVar(&metricsCardinality, "metrics-cardinality", controller.MetricsCardinalityCompact,
		"Prometheus metrics cardinality mode (compact or full).")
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
		"Serve admission webhooks for Pods, workloads, and Workspaces.")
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
	flag.StringVar(&controllersCSV, "controllers", controller.DefaultControllersCSV(),
		"Comma-separated list of controllers to enable ("+controller.DefaultControllersCSV()+").")
	flag.StringVar(&enabledIntegrationsCSV, "enabled-integrations", "",
		"Comma-separated list of optional third-party integrations enabled for admission webhooks.")
	flag.StringVar(&mode, "mode", "all",
		"Operating mode: all (controllers + optional webhook), controller (controllers only), or webhook (webhooks only).")
	flag.StringVar(&trustedSAPrefixesCSV, "trusted-sa-prefixes", "",
		"Comma-separated ServiceAccount username prefixes exempted from tenant admission restrictions.")
	flag.StringVar(&managerSAName, "manager-sa-name", "workspace-controller-manager",
		"ServiceAccount name of this controller-manager trusted by admission webhooks.")
	flag.StringVar(&accountsNamespace, "accounts-namespace", naming.AccountsNamespace,
		"Namespace holding Tier 2 per-Workspace tenant ServiceAccounts.")
	flag.StringVar(&managersNamespace, "managers-namespace", naming.ManagersNamespace,
		"Namespace holding Tier 1 global platform and workspace manager ServiceAccounts.")
	flag.Float64Var(&kubeAPIQPS, "kube-api-qps", 100,
		"Maximum queries per second to the Kubernetes API server from controller clients.")
	flag.IntVar(&kubeAPIBurst, "kube-api-burst", 200,
		"Maximum burst queries to the Kubernetes API server from controller clients.")
	flag.Float64Var(&webhookKubeAPIQPS, "webhook-kube-api-qps", 1000,
		"Maximum queries per second to the Kubernetes API server from admission webhook clients.")
	flag.IntVar(&webhookKubeAPIBurst, "webhook-kube-api-burst", 2000,
		"Maximum burst queries to the Kubernetes API server from admission webhook clients.")
	flag.IntVar(&maxConcurrentReconciles, "max-concurrent-reconciles", 8,
		"Maximum concurrent reconciles for controllers.")
	flag.IntVar(&shardID, "shard-id", 0,
		"Zero-based shard index for horizontal scaling of tenant-scoped controllers "+
			"(auto-resolved from POD_INDEX env var if unset).")
	flag.IntVar(&shardCount, "shard-count", 1,
		"Total number of shards; tenants are partitioned by fnv32a(workspace) %% shardCount.")
	flag.StringVar(&harborURL, "harbor-url", "",
		"Base HTTPS URL of Harbor v2 (empty disables Harbor project and pull-credential provisioning).")
	flag.StringVar(&harborCAFile, "harbor-ca-file", "",
		"Optional PEM root CA bundle file appended to system roots when connecting to Harbor.")
	flag.BoolVar(&harborInsecure, "harbor-insecure", false,
		"Skip TLS certificate verification when connecting to Harbor.")
	flag.BoolVar(&harborAllowInsecureHTTP, "harbor-allow-insecure-http", false,
		"Allow plain http:// Harbor URLs (intended for local development/tests only).")
	flag.StringVar(&harborClusterName, "harbor-cluster-name", "",
		"Distinct cluster identifier written into Harbor project owner labels and pull robot names.")
	flag.StringVar(&harborProjectPrefix, "harbor-project-prefix", harbor.DefaultProjectPrefix,
		"Optional Harbor project name prefix (empty maps 1:1 with the Kubernetes namespace name).")
	flag.StringVar(&harborPublicProject, "harbor-public-project", harbor.DefaultPublicProject,
		"Shared platform public Harbor project granted read-only pull access to tenant pull robots (empty disables).")
	flag.Int64Var(&harborStorageQuotaBytes, "harbor-storage-quota-bytes", harbor.DefaultStorageQuotaBytes,
		"Default Harbor project storage quota in bytes (-1 means unlimited).")
	flag.DurationVar(&harborRobotTTL, "harbor-robot-ttl", harbor.DefaultRobotTTL,
		"Lifetime of provisioned Harbor pull robot accounts.")
	flag.DurationVar(&harborRotationGracePeriod, "harbor-rotation-grace-period", harbor.DefaultRotationGracePeriod,
		"Grace period before retiring a previous Harbor pull robot slot after Secret rotation.")
	flag.Float64Var(&harborRotationThreshold, "harbor-rotation-threshold", harbor.DefaultRotationThreshold,
		"Remaining TTL fraction (0 < threshold < 1) triggering proactive dual-slot pull robot rotation.")
	opts := zap.Options{
		Development: false,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	controllersSet := false
	shardIDSet := false
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "controllers":
			controllersSet = true
		case "shard-id":
			shardIDSet = true
		}
	})

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	// X1: auto-resolve --shard-id from Kubernetes StatefulSet Downward API POD_INDEX env var.
	if !shardIDSet {
		if rawIdx := strings.TrimSpace(os.Getenv("POD_INDEX")); rawIdx != "" {
			parsedIdx, parseErr := strconv.Atoi(rawIdx)
			if parseErr != nil {
				setupLog.Error(parseErr, "Invalid POD_INDEX environment variable", "podIndex", rawIdx)
				os.Exit(1)
			}
			shardID = parsedIdx
		}
	}

	mode = strings.ToLower(strings.TrimSpace(mode))
	runControllers := true
	switch mode {
	case "", "all":
		mode = "all"
	case "controller", "controllers":
		mode = "controller"
		enableWebhook = false
	case "webhook":
		runControllers = false
		enableWebhook = true
		enableLeaderElection = false
	default:
		setupLog.Error(fmt.Errorf("unknown mode %q (valid: all, controller, webhook)", mode),
			"Invalid --mode flag")
		os.Exit(1)
	}

	if err := controller.ValidateShardConfig(shardID, shardCount); err != nil {
		setupLog.Error(err, "Invalid --shard-id/--shard-count flags")
		os.Exit(1)
	}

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
	enabledIntegrations := parseCSVSet(enabledIntegrationsCSV)
	if runControllers && enableWebhook &&
		!enabledControllers[controller.NameWorkspace] && !enabledControllers[controller.NameQueue] {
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

	var cacheOpts cache.Options
	if runControllers {
		cacheOpts = controller.BuildManagerCacheOptions(
			enabledControllers,
			enableKueue,
			platform.Namespace(),
			managersNamespace,
			shardID,
			shardCount,
		)
	} else {
		cacheOpts = controller.BuildWebhookCacheOptions(platform.Namespace())
	}

	baseRestCfg := ctrl.GetConfigOrDie()
	mgrRestCfg := rest.CopyConfig(baseRestCfg)
	if runControllers {
		if kubeAPIQPS > 0 {
			mgrRestCfg.QPS = float32(kubeAPIQPS)
		}
		if kubeAPIBurst > 0 {
			mgrRestCfg.Burst = kubeAPIBurst
		}
	} else {
		// Dedicated webhook mode uses the high-priority webhook API rate limits (P1).
		if webhookKubeAPIQPS > 0 {
			mgrRestCfg.QPS = float32(webhookKubeAPIQPS)
		}
		if webhookKubeAPIBurst > 0 {
			mgrRestCfg.Burst = webhookKubeAPIBurst
		}
	}

	leaderElectionID := "workspace.scclabs.dev"
	if shardCount > 1 {
		leaderElectionID = fmt.Sprintf("%s-shard-%d", leaderElectionID, shardID)
	}
	mgr, err := ctrl.NewManager(mgrRestCfg, ctrl.Options{
		Scheme:                 scheme,
		Cache:                  cacheOpts,
		Client:                 client.Options{Cache: &client.CacheOptions{Unstructured: true}},
		Metrics:                metricsServerOptions,
		WebhookServer:          webhookServer,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       leaderElectionID,
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	cfg := &platformloader.Loader{
		Reader:           mgr.GetClient(),
		Namespace:        platform.Namespace(),
		OnValidityChange: metrics.SetPlatformConfigValid,
	}
	kueueActive := enableKueue && kueue.Installed(mgr.GetRESTMapper())
	if !kueueActive {
		setupLog.Info("Kueue API not in use; queues, cohorts and flavors are skipped")
	}
	if runControllers {
		if err := controller.SetupManagerFieldIndexes(mgr, enabledControllers, kueueActive); err != nil {
			setupLog.Error(err, "Failed to register cache field indexes")
			os.Exit(1)
		}

		var hardwareCatalog *controller.ClusterHardwareCatalog
		if enabledControllers[controller.NameResourcePool] && kueueActive {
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
		var harborClient harbor.Provider
		if strings.TrimSpace(harborURL) != "" {
			hc, hErr := harbor.NewClient(harbor.Config{
				URL:                 harborURL,
				Username:            os.Getenv("HARBOR_USERNAME"),
				Password:            os.Getenv("HARBOR_PASSWORD"),
				CAFile:              harborCAFile,
				Insecure:            harborInsecure,
				AllowInsecureHTTP:   harborAllowInsecureHTTP,
				ClusterName:         harborClusterName,
				ProjectPrefix:       harborProjectPrefix,
				PublicProject:       harborPublicProject,
				StorageQuotaBytes:   harborStorageQuotaBytes,
				RobotTTL:            harborRobotTTL,
				RotationGracePeriod: harborRotationGracePeriod,
				RotationThreshold:   harborRotationThreshold,
			})
			if hErr != nil {
				setupLog.Error(hErr, "Failed to initialize Harbor registry client")
				os.Exit(1)
			}
			harborClient = hc
			setupLog.Info("Initialized Harbor registry client",
				"url", hc.BaseURL(),
				"clusterName", harborClusterName,
				"projectPrefix", harborProjectPrefix,
				"publicProject", hc.Config().PublicProject)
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
				Catalog:                 hardwareCatalog,
				Harbor:                  harborClient,
				Kueue:                   kueueActive,
				ResourcePoolEnabled:     enabledControllers[controller.NameResourcePool],
				NetworkDisabled:         !enabledControllers[controller.NameNetwork],
				QuotaDisabled:           !enabledControllers[controller.NameQuota],
				QueueDisabled:           !enabledControllers[controller.NameQueue],
				SyncDisabled:            !enabledControllers[controller.NameSync],
				AccountsNamespace:       accountsNamespace,
				ManagersNamespace:       managersNamespace,
				MaxConcurrentReconciles: maxConcurrentReconciles,
				ShardID:                 shardID,
				ShardCount:              shardCount,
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
				ShardID:                 shardID,
				ShardCount:              shardCount,
			}
		}
		if enabledControllers[controller.NameResourcePool] && !clusterGlobal {
			setupLog.Info("Skipping cluster-global controllers on non-zero shard",
				"shardID", shardID, "shardCount", shardCount,
				"controllers", "resourcepool,cohort,hardware-probe,PriorityClassInstaller")
			if hardwareCatalog != nil {
				reconcilers["hardware-catalog-sync"] = &controller.HardwareCatalogSyncReconciler{
					Client:  mgr.GetClient(),
					Config:  cfg,
					Catalog: hardwareCatalog,
				}
			}
		}
		if enabledControllers[controller.NameResourcePool] && clusterGlobal {
			reconcilers[controller.NameResourcePool] = &controller.ResourcePoolReconciler{
				Client:                  mgr.GetClient(),
				Config:                  cfg,
				Recorder:                mgr.GetEventRecorder("workspace-resourcepool"),
				Accounting:              nodeAccounting,
				MaxConcurrentReconciles: maxConcurrentReconciles,
			}
			if kueueActive {
				reconcilers["cohort"] = &controller.CohortProjectionReconciler{
					Client:   mgr.GetClient(),
					Config:   cfg,
					Recorder: mgr.GetEventRecorder("workspace-cohort"),
					Catalog:  hardwareCatalog,
				}
				if kueue.WorkloadInstalled(mgr.GetRESTMapper()) {
					reconcilers["workload-accounting"] = &controller.WorkloadAccountingReconciler{
						Client: mgr.GetClient(),
						Config: cfg,
					}
				}
			}
			reconcilers["hardware-probe"] = &controller.NodeHardwareProbeReconciler{
				Client:                  mgr.GetClient(),
				Config:                  cfg,
				Recorder:                mgr.GetEventRecorder("workspace-hardware-probe"),
				MaxConcurrentReconciles: maxConcurrentReconciles,
			}
		}
		// B8: install platform PriorityClasses whenever kueue, webhook, queue, or
		// resourcepool is active on Shard 0 so disabling resourcepool never breaks admission.
		installPriorityClasses := kueueActive ||
			enableWebhook ||
			enabledControllers[controller.NameResourcePool] ||
			enabledControllers[controller.NameQueue]
		if clusterGlobal && installPriorityClasses {
			if err := mgr.Add(controller.PriorityClassInstaller{
				Client: mgr.GetClient(),
				Config: cfg,
			}); err != nil {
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
	}
	if enableWebhook {
		// P1: isolate admission webhook API client from controller QPS throttling.
		webhookAPIReader := mgr.GetAPIReader()
		if runControllers {
			webhookRestCfg := rest.CopyConfig(baseRestCfg)
			if webhookKubeAPIQPS > 0 {
				webhookRestCfg.QPS = float32(webhookKubeAPIQPS)
			}
			if webhookKubeAPIBurst > 0 {
				webhookRestCfg.Burst = webhookKubeAPIBurst
			}
			whClient, whErr := client.New(webhookRestCfg, client.Options{
				Scheme: mgr.GetScheme(),
				Mapper: mgr.GetRESTMapper(),
			})
			if whErr != nil {
				setupLog.Error(whErr, "Failed to create dedicated webhook API client")
				os.Exit(1)
			}
			webhookAPIReader = whClient
		}

		trustedPrefixes := wswebhook.BuildTrustedSAPrefixes(
			platform.Namespace(),
			managerSAName,
			splitCSVList(trustedSAPrefixesCSV),
		)
		identityNamespaces := []string{accountsNamespace, managersNamespace}
		quotaCacheEnabled := runControllers &&
			(enabledControllers[controller.NameWorkspace] || enabledControllers[controller.NameQuota])
		secretCacheEnabled := runControllers &&
			(enabledControllers[controller.NameWorkspace] || enabledControllers[controller.NameSync])
		decoder := admission.NewDecoder(mgr.GetScheme())
		ws := mgr.GetWebhookServer()
		ws.Register("/mutate--v1-pod", &admission.Webhook{
			Handler: &wswebhook.PodMutator{
				Client:              webhookAPIReader,
				CatalogReader:       mgr.GetClient(),
				MetadataReader:      mgr.GetCache(),
				Decoder:             decoder,
				Config:              cfg,
				KueueEnabled:        kueueActive,
				EnabledIntegrations: enabledIntegrations,
				TrustedSAPrefixes:   trustedPrefixes,
				IdentityNamespaces:  identityNamespaces,
				QuotaCacheEnabled:   quotaCacheEnabled,
				SecretCacheEnabled:  secretCacheEnabled,
			},
		})
		ws.Register("/mutate-workload", &admission.Webhook{
			Handler: &wswebhook.WorkloadMutator{
				Client:              webhookAPIReader,
				CatalogReader:       mgr.GetClient(),
				MetadataReader:      mgr.GetCache(),
				Config:              cfg,
				KueueEnabled:        kueueActive,
				EnabledIntegrations: enabledIntegrations,
				TrustedSAPrefixes:   trustedPrefixes,
				IdentityNamespaces:  identityNamespaces,
				SecretCacheEnabled:  secretCacheEnabled,
			},
		})
		ws.Register("/mutate-workspace-scclabs-dev-v1alpha1-workspace", &admission.Webhook{
			Handler: &wswebhook.WorkspaceMutator{
				Client:     mgr.GetClient(),
				Config:     cfg,
				ShardCount: shardCount,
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

	setupLog.Info("Starting manager", "mode", mode)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}

func splitCSVList(csv string) []string {
	if strings.TrimSpace(csv) == "" {
		return nil
	}
	var out []string
	for part := range strings.SplitSeq(csv, ",") {
		if s := strings.TrimSpace(part); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func parseCSVSet(csv string) map[string]bool {
	items := splitCSVList(csv)
	if len(items) == 0 {
		return nil
	}
	out := make(map[string]bool, len(items))
	for _, s := range items {
		out[strings.ToLower(s)] = true
	}
	return out
}
