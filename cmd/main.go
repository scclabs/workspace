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
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"maps"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	workspacev1alpha1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/controller"
	"github.com/scclabs/workspace/internal/integration/harbor"
	"github.com/scclabs/workspace/internal/metrics"
	"github.com/scclabs/workspace/internal/platformloader"
	wswebhook "github.com/scclabs/workspace/internal/webhook"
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
	var webhookShutdownDelay time.Duration
	var enableLeaderElection bool
	var probeAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var enableKueue bool
	var enableWebhook bool
	var enableResourcePoolController bool
	var enableSharedSecretSync bool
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
	var omitNodeSlotsInStatus bool
	var harborURL, harborCAFile, harborClusterName, harborProjectPrefix, harborPublicProject string
	var harborPullSecretName string
	var harborInsecure, harborAdoptLegacySecret bool
	var harborStorageQuotaBytes int64
	var harborRobotTTL, harborRotationGracePeriod time.Duration
	var harborRotationThreshold, harborQPS float64
	var harborBurst int
	var tlsOpts []func(*tls.Config)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0",
		"The address the metrics endpoint binds to (e.g. :8443 for HTTPS, :8080 for HTTP, 0 to disable).")
	flag.StringVar(&metricsCardinality, "metrics-cardinality", controller.MetricsCardinalityCompact,
		"Prometheus metrics cardinality mode (full, compact, or summary).")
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
	flag.DurationVar(&webhookShutdownDelay, "webhook-shutdown-delay", 5*time.Second,
		"Graceful pre-shutdown drain window after SIGTERM/SIGINT while failing /readyz "+
			"so EndpointSlice propagation completes before closing the webhook server.")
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
	flag.BoolVar(&enableSharedSecretSync, "enable-shared-secret-sync", false,
		"Enable cross-namespace mirroring of shareable platform Secrets into tenant namespaces "+
			"(requires cluster-wide Secret RBAC).")
	flag.StringVar(&controllersCSV, "controllers", controller.DefaultControllersCSV(),
		"Comma-separated list of controllers to enable ("+controller.DefaultControllersCSV()+").")
	flag.StringVar(&enabledIntegrationsCSV, "enabled-integrations", "",
		"Comma-separated list of optional third-party integrations enabled for admission webhooks.")
	flag.StringVar(&mode, "mode", controller.ModeAll,
		"Operating mode: all, controller, global, workspace-shard, or webhook.")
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
	flag.BoolVar(&omitNodeSlotsInStatus, "omit-node-slots-in-status", false,
		"Omit per-node ResourcePool.status.nodeSlots (retaining FreeGPUBuckets) to minimize etcd writes on large clusters.")
	flag.StringVar(&harborURL, "harbor-url", "",
		"Base HTTPS URL of Harbor v2 (empty disables Harbor project and pull-credential provisioning).")
	flag.StringVar(&harborCAFile, "harbor-ca-file", "",
		"Optional PEM root CA bundle file appended to system roots when connecting to Harbor.")
	flag.BoolVar(&harborInsecure, "harbor-insecure", false,
		"Skip TLS certificate verification when connecting to Harbor.")
	flag.StringVar(&harborClusterName, "harbor-cluster-name", "",
		"Distinct cluster identifier written into Harbor project owner labels and pull robot names.")
	flag.StringVar(&harborProjectPrefix, "harbor-project-prefix", harbor.DefaultProjectPrefix,
		"Optional Harbor project name prefix (empty maps 1:1 with the Kubernetes namespace name).")
	flag.StringVar(&harborPublicProject, "harbor-public-project", harbor.DefaultPublicProject,
		"Shared platform public Harbor project granted read-only pull access to tenant pull robots (empty disables).")
	flag.StringVar(&harborPullSecretName, "harbor-pull-secret-name", naming.DefaultRegistryPullSecretName,
		"Kubernetes Secret name provisioned in each Workspace namespace for Harbor pull credentials.")
	flag.BoolVar(&harborAdoptLegacySecret, "harbor-adopt-legacy-secret", false,
		"Opt in to adopting legacy imgbuild-managed pull Secrets in existing Workspace namespaces.")
	flag.Int64Var(&harborStorageQuotaBytes, "harbor-storage-quota-bytes", harbor.DefaultStorageQuotaBytes,
		"Default Harbor project storage quota in bytes (-1 means unlimited).")
	flag.DurationVar(&harborRobotTTL, "harbor-robot-ttl", harbor.DefaultRobotTTL,
		"Lifetime of provisioned Harbor pull robot accounts.")
	flag.DurationVar(&harborRotationGracePeriod, "harbor-rotation-grace-period", harbor.DefaultRotationGracePeriod,
		"Grace period before retiring a previous Harbor pull robot slot after Secret rotation.")
	flag.Float64Var(&harborRotationThreshold, "harbor-rotation-threshold", harbor.DefaultRotationThreshold,
		"Remaining TTL fraction (0 < threshold < 1) triggering proactive dual-slot pull robot rotation.")
	flag.Float64Var(&harborQPS, "harbor-qps", harbor.DefaultRateLimitQPS,
		"Client-side Harbor API rate limit (requests per second per controller process).")
	flag.IntVar(&harborBurst, "harbor-burst", harbor.DefaultRateLimitBurst,
		"Client-side Harbor API burst capacity.")
	opts := zap.Options{
		Development: false,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	controllersSet := false
	shardIDSet := false
	enabledIntegrationsSet := false
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "controllers":
			controllersSet = true
		case "shard-id":
			shardIDSet = true
		case "enabled-integrations":
			enabledIntegrationsSet = true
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
	runGlobalControllers := false
	runTenantControllers := false
	switch mode {
	case "", controller.ModeAll:
		mode = controller.ModeAll
		runGlobalControllers = true
		runTenantControllers = true
	case controller.ModeController:
		mode = controller.ModeController
		enableWebhook = false
		runGlobalControllers = true
		runTenantControllers = true
	case controller.ModeGlobal:
		enableWebhook = false
		runGlobalControllers = true
		runTenantControllers = false
	case controller.ModeWorkspaceShard:
		enableWebhook = false
		runGlobalControllers = false
		runTenantControllers = true
	case controller.ModeWebhook:
		runControllers = false
		enableWebhook = true
		enableLeaderElection = false
	default:
		setupLog.Error(fmt.Errorf("unknown mode %q (valid: all, controller, global, workspace-shard, webhook)", mode),
			"Invalid --mode flag")
		os.Exit(1)
	}

	if err := controller.ValidateShardConfig(shardID, shardCount); err != nil {
		setupLog.Error(err, "Invalid --shard-id/--shard-count flags")
		os.Exit(1)
	}
	// SEC-13: Never allow in-process admission webhooks on a sharded controller
	// process; a shard-filtered Namespace/Workspace informer silently skips (N-1)/N
	// tenant namespaces during admission.
	if enableWebhook && shardCount > 1 && mode != controller.ModeWebhook {
		setupLog.Error(
			fmt.Errorf("--enable-webhook cannot be combined with --shard-count=%d in --mode=%s; "+
				"run a dedicated --mode=webhook deployment", shardCount, mode),
			"Invalid sharding and webhook flag combination",
		)
		os.Exit(1)
	}

	if shardCount > 1 {
		setupLog.Info("Sharding enabled", "mode", mode, "shardID", shardID, "shardCount", shardCount)
	}

	cardinalityMode, err := controller.ParseMetricsCardinality(metricsCardinality)
	if err != nil {
		setupLog.Error(err, "Invalid --metrics-cardinality flag")
		os.Exit(1)
	}
	switch cardinalityMode {
	case controller.MetricsCardinalitySummary:
		metrics.SetSummaryCardinalityMode(true)
		setupLog.Info("Enabled summary Prometheus metrics cardinality mode")
	case controller.MetricsCardinalityCompact:
		metrics.SetCardinalityMode(true)
		setupLog.Info("Enabled compact Prometheus metrics cardinality mode")
	}

	enabledControllers, err := controller.ParseControllers(controllersCSV, controllersSet, enableResourcePoolController)
	if err != nil {
		setupLog.Error(err, "Invalid --controllers flag")
		os.Exit(1)
	}
	rawControllerSet := parseCSVSet(controllersCSV)
	coreWorkspaceDisabled := controllersSet && !rawControllerSet[controller.NameWorkspace]
	cacheControllers := maps.Clone(enabledControllers)
	if coreWorkspaceDisabled {
		cacheControllers[controller.NameWorkspace] = false
	}
	enabledIntegrations := parseCSVSet(enabledIntegrationsCSV)
	if enabledIntegrationsSet && enabledIntegrations == nil {
		enabledIntegrations = map[string]bool{}
	}
	if runControllers && enableWebhook &&
		!cacheControllers[controller.NameWorkspace] && !cacheControllers[controller.NameQueue] {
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

	hasClusterSecretCache := shouldEnableClusterSecretCache(
		enableSharedSecretSync, harborURL, coreWorkspaceDisabled, enabledControllers[controller.NameSync],
	)
	// Optional integration CRDs (Cilium, Gateway API, MultiNetworkPolicy, Kueue) are only
	// informed when the API server serves them; controller-runtime fails manager creation
	// on an unmapped kind, which would crash-loop default and generic-Kubernetes installs.
	baseRestCfg := ctrl.GetConfigOrDie()
	var probeGVs []string
	if runControllers && enabledControllers[controller.NameNetwork] {
		if enabledIntegrations == nil || enabledIntegrations["cilium"] {
			probeGVs = append(probeGVs, "cilium.io/v2")
		}
		if enabledIntegrations == nil || enabledIntegrations["multus"] {
			probeGVs = append(probeGVs, "k8s.cni.cncf.io/v1beta1")
		}
		if enabledIntegrations == nil || enabledIntegrations["gatewayapi"] {
			probeGVs = append(probeGVs, "gateway.networking.k8s.io/v1beta1")
		}
	}
	if enableKueue {
		probeGVs = append(probeGVs, controller.KueueWorkloadGVK().GroupVersion().String())
	}
	optionalAPIServed, err := controller.OptionalAPIDiscoveryForGroupVersions(baseRestCfg, probeGVs)
	if err != nil {
		setupLog.Error(err, "Unable to build optional API discovery")
		os.Exit(1)
	}
	// Decided once from the memoized discovery predicate. The cache options and kueueActive
	// below both use this value, so they cannot disagree.
	kueueServed := enableKueue && controller.KueueServed(optionalAPIServed)
	var cacheOpts cache.Options
	if runControllers {
		cacheOpts = controller.BuildManagerCacheOptionsForMode(controller.ManagerCacheOptionsInput{
			Mode:                mode,
			EnabledControllers:  cacheControllers,
			EnableKueue:         kueueServed,
			ClusterSecretCache:  hasClusterSecretCache,
			EnabledIntegrations: enabledIntegrations,
			OptionalAPIServed:   optionalAPIServed,
			PlatformNamespace:   platform.Namespace(),
			ManagersNamespace:   managersNamespace,
			AccountsNamespace:   accountsNamespace,
			ShardID:             shardID,
			ShardCount:          shardCount,
		})
	} else {
		cacheOpts = controller.BuildWebhookCacheOptions(platform.Namespace())
	}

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

	leaderElectionID := buildLeaderElectionID(mode, shardID, shardCount, controllersSet, cacheControllers)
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

	if !runControllers && enableWebhook {
		if err := controller.PrewarmWebhookCache(context.Background(), mgr.GetCache(), platform.Namespace()); err != nil {
			setupLog.Error(err, "Failed to prewarm webhook informer cache")
			os.Exit(1)
		}
	}

	cfg := &platformloader.Loader{
		Reader:           mgr.GetClient(),
		Namespace:        platform.Namespace(),
		OnValidityChange: metrics.SetPlatformConfigValid,
	}
	kueueActive := kueueServed
	if !kueueActive {
		setupLog.Info("Kueue disabled or not fully served; queues, cohorts and flavors are skipped")
	}
	if runControllers {
		indexControllers := cacheControllers
		if mode == controller.ModeGlobal {
			indexControllers = map[string]bool{
				controller.NameResourcePool: enabledControllers[controller.NameResourcePool],
				controller.NameQueue:        enabledControllers[controller.NameQueue],
			}
		}
		if err := controller.SetupManagerFieldIndexes(mgr, indexControllers, kueueActive); err != nil {
			setupLog.Error(err, "Failed to register cache field indexes")
			os.Exit(1)
		}

		var hardwareCatalog *controller.ClusterHardwareCatalog
		if enabledControllers[controller.NameResourcePool] ||
			(kueueActive && (enabledControllers[controller.NameQueue] || mode == controller.ModeGlobal)) {
			hardwareCatalog = controller.NewClusterHardwareCatalog()
		}
		// Cluster-global controllers run exclusively in --mode=global, or on Shard 0
		// in combined (--mode=all / --mode=controller) deployments.
		clusterGlobal := runGlobalControllers && (mode == controller.ModeGlobal || shardID == 0)
		var nodeAccounting *controller.NodeAccountingStore
		var topologyIndex *controller.ClusterTopologyIndex
		if enabledControllers[controller.NameResourcePool] && clusterGlobal {
			nodeAccounting = controller.NewNodeAccountingStore()
			topologyIndex = controller.NewClusterTopologyIndex()
		}

		reconcilers := map[string]interface{ SetupWithManager(ctrl.Manager) error }{}
		var harborClient harbor.Provider
		if runTenantControllers && enabledControllers[controller.NameWorkspace] &&
			!coreWorkspaceDisabled && strings.TrimSpace(harborURL) != "" {
			effectiveQPS := harborQPS
			if shardCount > 1 && effectiveQPS > 1 {
				effectiveQPS = max(1, effectiveQPS/float64(shardCount))
			}
			hc, hErr := harbor.NewClient(harbor.Config{
				URL:                 harborURL,
				Username:            os.Getenv("HARBOR_USERNAME"),
				Password:            os.Getenv("HARBOR_PASSWORD"),
				CAFile:              harborCAFile,
				Insecure:            harborInsecure,
				ClusterName:         harborClusterName,
				ProjectPrefix:       harborProjectPrefix,
				PublicProject:       harborPublicProject,
				PullSecretName:      harborPullSecretName,
				AdoptLegacySecret:   harborAdoptLegacySecret,
				StorageQuotaBytes:   harborStorageQuotaBytes,
				RobotTTL:            harborRobotTTL,
				RotationGracePeriod: harborRotationGracePeriod,
				RotationThreshold:   harborRotationThreshold,
				RateLimitQPS:        effectiveQPS,
				RateLimitBurst:      harborBurst,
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
				"publicProject", hc.Config().PublicProject,
				"pullSecretName", harborPullSecretName)
		}
		if runTenantControllers && enabledControllers[controller.NameWorkspace] {
			reconcilers[controller.NameWorkspace] = &controller.WorkspaceReconciler{
				Client:                   mgr.GetClient(),
				APIReader:                mgr.GetAPIReader(),
				Scheme:                   mgr.GetScheme(),
				RESTMapper:               mgr.GetRESTMapper(),
				Config:                   cfg,
				Recorder:                 mgr.GetEventRecorder("workspace-controller"),
				Catalog:                  hardwareCatalog,
				RegistryAsyncEnabled:     harborClient != nil,
				EnabledIntegrations:      enabledIntegrations,
				OptionalAPIServed:        optionalAPIServed,
				Kueue:                    kueueActive,
				ResourcePoolEnabled:      enabledControllers[controller.NameResourcePool],
				NetworkDisabled:          !enabledControllers[controller.NameNetwork],
				QuotaDisabled:            !enabledControllers[controller.NameQuota],
				QueueDisabled:            !enabledControllers[controller.NameQueue],
				CoreWorkspaceDisabled:    coreWorkspaceDisabled,
				SharedSecretSyncDisabled: !enableSharedSecretSync || coreWorkspaceDisabled,
				AccountsNamespace:        accountsNamespace,
				ManagersNamespace:        managersNamespace,
				MaxConcurrentReconciles:  maxConcurrentReconciles,
				ShardID:                  shardID,
				ShardCount:               shardCount,
			}
			if harborClient != nil {
				reconcilers["workspace-registry"] = &controller.WorkspaceRegistryReconciler{
					Client:            mgr.GetClient(),
					APIReader:         mgr.GetAPIReader(),
					Config:            cfg,
					Recorder:          mgr.GetEventRecorder("workspace-registry"),
					Harbor:            harborClient,
					PullSecretName:    harborPullSecretName,
					AdoptLegacySecret: harborAdoptLegacySecret,
					ShardID:           shardID,
					ShardCount:        shardCount,
				}
			}
		}
		if runTenantControllers && enabledControllers[controller.NameSync] {
			reconcilers[controller.NameSync] = &controller.NamespaceSyncReconciler{
				Client:                   mgr.GetClient(),
				APIReader:                mgr.GetAPIReader(),
				Config:                   cfg,
				Recorder:                 mgr.GetEventRecorder("workspace-sync"),
				PlatformNamespace:        platform.Namespace(),
				AccountsNamespace:        accountsNamespace,
				ManagersNamespace:        managersNamespace,
				SharedSecretSyncDisabled: !enableSharedSecretSync,
				MaxConcurrentReconciles:  maxConcurrentReconciles,
				ShardID:                  shardID,
				ShardCount:               shardCount,
			}
		}
		needsCatalogSync := enabledControllers[controller.NameResourcePool] ||
			enabledControllers[controller.NameQueue]
		if runTenantControllers && !clusterGlobal && needsCatalogSync {
			setupLog.Info("Using ConfigMap hardware catalog on non-global shard",
				"mode", mode, "shardID", shardID, "shardCount", shardCount)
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
				APIReader:               mgr.GetAPIReader(),
				Config:                  cfg,
				Recorder:                mgr.GetEventRecorder("workspace-resourcepool"),
				Accounting:              nodeAccounting,
				Topology:                topologyIndex,
				OmitNodeSlotsInStatus:   omitNodeSlotsInStatus,
				MaxConcurrentReconciles: maxConcurrentReconciles,
			}
			reconcilers["cohort"] = &controller.CohortProjectionReconciler{
				Client:                  mgr.GetClient(),
				APIReader:               mgr.GetAPIReader(),
				Config:                  cfg,
				Recorder:                mgr.GetEventRecorder("workspace-cohort"),
				Catalog:                 hardwareCatalog,
				PublishCatalogConfigMap: true,
				KueueDisabled:           !kueueActive,
				OptionalAPIServed:       optionalAPIServed,
			}
			if kueueActive && optionalAPIServed(controller.KueueWorkloadGVK()) {
				reconcilers["workload-accounting"] = &controller.WorkloadAccountingReconciler{
					Client:                  mgr.GetClient(),
					Config:                  cfg,
					MaxConcurrentReconciles: maxConcurrentReconciles,
				}
			}
			reconcilers["hardware-probe"] = &controller.NodeHardwareProbeReconciler{
				Client:                  mgr.GetClient(),
				Config:                  cfg,
				Recorder:                mgr.GetEventRecorder("workspace-hardware-probe"),
				MaxConcurrentReconciles: maxConcurrentReconciles,
			}
		} else if kueueActive && clusterGlobal && hardwareCatalog != nil &&
			(enabledControllers[controller.NameQueue] || mode == controller.ModeGlobal) {
			reconcilers["cohort"] = &controller.CohortProjectionReconciler{
				Client:                  mgr.GetClient(),
				APIReader:               mgr.GetAPIReader(),
				Config:                  cfg,
				Recorder:                mgr.GetEventRecorder("workspace-cohort"),
				Catalog:                 hardwareCatalog,
				PublishCatalogConfigMap: mode == controller.ModeGlobal || shardCount > 1,
				KueueDisabled:           false,
				OptionalAPIServed:       optionalAPIServed,
			}
		}
		if clusterGlobal && shardCount > 1 {
			if err := mgr.Add(controller.ShardRebalancer{
				Client:              mgr.GetClient(),
				APIReader:           mgr.GetAPIReader(),
				Config:              cfg,
				ShardCount:          shardCount,
				EnabledIntegrations: enabledIntegrations,
				KueueDisabled:       !kueueActive,
			}); err != nil {
				setupLog.Error(err, "Failed to add ShardRebalancer")
				os.Exit(1)
			}
			reconcilers["workspace-shard-labeler"] = &controller.WorkspaceShardReconciler{
				Client:     mgr.GetClient(),
				ShardCount: shardCount,
			}
			reconcilers["standalone-namespace-shard"] = &controller.StandaloneNamespaceShardReconciler{
				Client:     mgr.GetClient(),
				ShardCount: shardCount,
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
		// PERF-05: dedicated --mode=webhook explicitly caches managed ResourceQuotas
		// so QuotaCacheEnabled is true, while SecretCacheEnabled is false (bounded
		// secretSummaryCache + ReaderFailOnMissingInformer prevents Secret informer OOM).
		quotaCacheEnabled := !runControllers ||
			cacheControllers[controller.NameWorkspace] || cacheControllers[controller.NameQuota]
		secretCacheEnabled := runControllers && hasClusterSecretCache &&
			(cacheControllers[controller.NameWorkspace] || cacheControllers[controller.NameSync])
		var webhookMetaReader client.Reader
		if !runControllers {
			webhookMetaReader = mgr.GetCache()
		}
		decoder := admission.NewDecoder(mgr.GetScheme())
		ws := mgr.GetWebhookServer()
		ws.Register("/mutate--v1-pod", &admission.Webhook{
			Handler: &wswebhook.PodMutator{
				Client:              webhookAPIReader,
				CatalogReader:       mgr.GetClient(),
				MetadataReader:      webhookMetaReader,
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
				MetadataReader:      webhookMetaReader,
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

	var cacheSynced atomic.Bool
	var shuttingDown atomic.Bool
	if err := mgr.Add(cacheSyncTracker{
		cache:  mgr.GetCache(),
		synced: &cacheSynced,
	}); err != nil {
		setupLog.Error(err, "Failed to add cache sync readiness tracker")
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", func(_ *http.Request) error {
		if shuttingDown.Load() {
			return fmt.Errorf("manager is shutting down")
		}
		if !cacheSynced.Load() {
			return fmt.Errorf("manager informer cache not yet synced")
		}
		return nil
	}); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	drainDelay := time.Duration(0)
	if enableWebhook && webhookShutdownDelay > 0 {
		drainDelay = webhookShutdownDelay
	}
	runCtx, cancelRun := buildShutdownContext(ctrl.SetupSignalHandler(), drainDelay, &shuttingDown)
	defer cancelRun()

	setupLog.Info("Starting manager", "mode", mode)
	if err := mgr.Start(runCtx); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}

// buildShutdownContext marks the readiness probe unhealthy upon signalCtx cancellation
// and waits drainDelay before cancelling the manager context so kube-proxy/Cilium
// EndpointSlice removal completes before the webhook TLS listener closes.
func buildShutdownContext(
	signalCtx context.Context,
	drainDelay time.Duration,
	shuttingDown *atomic.Bool,
) (context.Context, context.CancelFunc) {
	runCtx, cancel := context.WithCancel(context.Background())
	go func() {
		<-signalCtx.Done()
		if shuttingDown != nil {
			shuttingDown.Store(true)
		}
		if drainDelay > 0 {
			setupLog.Info("Draining webhook traffic before shutdown", "delay", drainDelay.String())
			timer := time.NewTimer(drainDelay)
			<-timer.C
		}
		cancel()
	}()
	return runCtx, cancel
}

func buildLeaderElectionID(
	mode string,
	shardID, shardCount int,
	controllersSet bool,
	activeControllers map[string]bool,
) string {
	const baseID = "workspace.scclabs.dev"
	if mode == controller.ModeGlobal {
		return baseID + "-global"
	}
	id := baseID
	if (mode == controller.ModeAll || mode == controller.ModeController) && controllersSet {
		defaultSet, _ := controller.ParseControllers(controller.DefaultControllersCSV(), false, true)
		var defaultNames []string
		for name, on := range defaultSet {
			if on {
				defaultNames = append(defaultNames, name)
			}
		}
		slices.Sort(defaultNames)
		var activeNames []string
		for name, on := range activeControllers {
			if on {
				activeNames = append(activeNames, name)
			}
		}
		slices.Sort(activeNames)
		if len(activeNames) > 0 && !slices.Equal(activeNames, defaultNames) {
			id += "-" + strings.Join(activeNames, "-")
		}
	}
	if shardCount > 1 {
		id = fmt.Sprintf("%s-shard-%d", id, shardID)
	}
	return id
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

func shouldEnableClusterSecretCache(
	enableSharedSecretSync bool, harborURL string, coreWorkspaceDisabled, syncEnabled bool,
) bool {
	clusterSecretCache := enableSharedSecretSync || strings.TrimSpace(harborURL) != ""
	return clusterSecretCache && (!coreWorkspaceDisabled || (enableSharedSecretSync && syncEnabled))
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

// cacheSyncTracker marks the manager's /readyz probe healthy as soon as its
// informer cache has synced, without waiting for leader election so HA standby
// replicas and RollingUpdate replacement pods can serve webhooks and become
// Ready before the old leader terminates.
type cacheSyncTracker struct {
	cache  cache.Cache
	synced *atomic.Bool
}

var _ manager.LeaderElectionRunnable = cacheSyncTracker{}

func (c cacheSyncTracker) NeedLeaderElection() bool { return false }

func (c cacheSyncTracker) Start(ctx context.Context) error {
	if !c.cache.WaitForCacheSync(ctx) {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("informer cache failed to sync before manager shutdown")
	}
	c.synced.Store(true)
	<-ctx.Done()
	return nil
}
