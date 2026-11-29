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

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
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
	var enableInstanceTypeController bool
	var enableResourcePoolController bool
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
		"Serve admission webhooks for InstanceType defaulting and Workspace quota guards.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt",
		"The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key",
		"The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers.")
	flag.BoolVar(&enableKueue, "enable-kueue", true,
		"Maintain Kueue ClusterQueues, LocalQueues and ResourceFlavors when Kueue is installed.")
	flag.BoolVar(&enableInstanceTypeController, "enable-instancetype-controller", true,
		"Run the InstanceType controller that derives InstanceTypes from nodes.")
	flag.BoolVar(&enableResourcePoolController, "enable-resourcepool-controller", true,
		"Run the ResourcePool controller that manages physical node pools and flavors.")
	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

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
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme: scheme,
		Cache: cache.Options{
			DefaultTransform: cache.TransformStripManagedFields(),
			ByObject: map[client.Object]cache.ByObject{
				&corev1.ResourceQuota{}:       managed,
				&corev1.LimitRange{}:          managed,
				&corev1.ConfigMap{}:           platformNS,
				&networkingv1.NetworkPolicy{}: managed,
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
	kueueKV, kueueOK := kf.ResolveKueueVersions(mgr.GetRESTMapper())
	kueue := enableKueue && kueueOK
	if !kueue {
		setupLog.Info("Kueue API not in use; queues and flavors are skipped")
	}
	priorityClasses := kueue && kueueKV.HasPriorityClass &&
		workloadPriorityClassInstalled(mgr.GetRESTMapper(), kueueKV.WorkloadPriorityClass)

	reconcilers := map[string]interface{ SetupWithManager(ctrl.Manager) error }{
		"workspace": &controller.WorkspaceReconciler{
			Client:     mgr.GetClient(),
			APIReader:  mgr.GetAPIReader(),
			Scheme:     mgr.GetScheme(),
			RESTMapper: mgr.GetRESTMapper(),
			Config:     cfg,
			Kueue:      kueue,
		},
	}
	if enableResourcePoolController {
		reconcilers["resourcepool"] = &controller.ResourcePoolReconciler{
			Client:          mgr.GetClient(),
			Config:          cfg,
			Kueue:           kueue,
			PriorityClasses: priorityClasses,
		}
	}
	if enableInstanceTypeController {
		reconcilers["instancetype"] = &controller.InstanceTypeReconciler{
			Client: mgr.GetClient(),
			Config: cfg,
			Kueue:  kueue,
		}
	}
	for name, r := range reconcilers {
		if err := r.SetupWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create controller", "controller", name)
			os.Exit(1)
		}
	}
	if enableWebhook {
		decoder := admission.NewDecoder(mgr.GetScheme())
		ws := mgr.GetWebhookServer()
		ws.Register("/mutate--v1-pod", &admission.Webhook{
			Handler: &wswebhook.PodMutator{Client: mgr.GetAPIReader(), Decoder: decoder},
		})
		ws.Register("/validate--v1-pod", &admission.Webhook{
			Handler: &wswebhook.QuotaGuardValidator{Client: mgr.GetAPIReader(), Decoder: decoder},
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

func workloadPriorityClassInstalled(m meta.RESTMapper, gvk schema.GroupVersionKind) bool {
	_, err := m.RESTMapping(gvk.GroupKind(), gvk.Version)
	if err != nil && !meta.IsNoMatchError(err) {
		setupLog.Error(err, "Failed to look up Kueue WorkloadPriorityClass API")
	}
	return err == nil
}
