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

package controller

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	workspacev1alpha1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const configNamespace = "workspace-system"

const testPlatformConfig = `
ingress: {className: nginx, domain: example.com, port: 7443}
gateway: {name: workspace-gateway, namespace: workspace-system, scheme: http, port: 8080}
instanceTypes:
  reserved: {cpu: "8", memory: 64Gi}
network:
  systemNamespaces: [ingress-nginx]
`

var (
	ctx       context.Context
	cancel    context.CancelFunc
	testEnv   *envtest.Environment
	cfg       *rest.Config
	k8sClient client.Client
)

func TestControllers(t *testing.T) {
	RegisterFailHandler(Fail)

	RunSpecs(t, "Controller Suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))

	ctx, cancel = context.WithCancel(context.TODO())

	var err error
	err = workspacev1alpha1.AddToScheme(scheme.Scheme)
	Expect(err).NotTo(HaveOccurred())

	By("bootstrapping test environment")
	testEnv = &envtest.Environment{
		CRDDirectoryPaths: []string{
			filepath.Join("..", "..", "config", "crd", "bases"),
			filepath.Join("testdata", "crds"),
		},
		ErrorIfCRDPathMissing: true,
	}

	if getFirstFoundEnvTestBinaryDir() != "" {
		testEnv.BinaryAssetsDirectory = getFirstFoundEnvTestBinaryDir()
	}

	cfg, err = testEnv.Start()
	Expect(err).NotTo(HaveOccurred())
	Expect(cfg).NotTo(BeNil())

	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme.Scheme})
	Expect(err).NotTo(HaveOccurred())
	Expect(k8sClient).NotTo(BeNil())

	Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: configNamespace}})).To(Succeed())
	Expect(k8sClient.Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   naming.AccountsNamespace,
			Labels: map[string]string{naming.LabelIdentity: naming.IdentityAccounts},
		},
	})).To(Succeed())
	Expect(k8sClient.Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: configNamespace},
		Data:       map[string]string{platform.ConfigKey: testPlatformConfig},
	})).To(Succeed())

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  scheme.Scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		Client:  client.Options{Cache: &client.CacheOptions{Unstructured: true}},
	})
	Expect(err).NotTo(HaveOccurred())
	Expect(SetupManagerFieldIndexes(mgr, nil, true)).To(Succeed())
	loader := &platform.Loader{Reader: mgr.GetClient(), Namespace: configNamespace}
	catalog := NewClusterHardwareCatalog()
	accounting := NewNodeAccountingStore()
	for _, r := range []interface{ SetupWithManager(ctrl.Manager) error }{
		&NodeHardwareProbeReconciler{Client: mgr.GetClient(), Config: loader},
		&ResourcePoolReconciler{Client: mgr.GetClient(), Config: loader, Accounting: accounting},
		&CohortProjectionReconciler{Client: mgr.GetClient(), Config: loader, Catalog: catalog},
		&WorkspaceReconciler{
			Client:              mgr.GetClient(),
			APIReader:           mgr.GetAPIReader(),
			Scheme:              mgr.GetScheme(),
			RESTMapper:          mgr.GetRESTMapper(),
			Config:              loader,
			Kueue:               true,
			ResourcePoolEnabled: true,
		},
		&NamespaceNetworkReconciler{
			Client:     mgr.GetClient(),
			APIReader:  mgr.GetAPIReader(),
			RESTMapper: mgr.GetRESTMapper(),
			Config:     loader,
		},
		&NamespaceQuotaReconciler{
			Client:            mgr.GetClient(),
			APIReader:         mgr.GetAPIReader(),
			Config:            loader,
			PlatformNamespace: configNamespace,
		},
		&NamespaceQueueReconciler{
			Client:              mgr.GetClient(),
			APIReader:           mgr.GetAPIReader(),
			Config:              loader,
			Catalog:             catalog,
			Kueue:               true,
			ResourcePoolEnabled: true,
		},
		&NamespaceAccessReconciler{
			Client:            mgr.GetClient(),
			APIReader:         mgr.GetAPIReader(),
			Config:            loader,
			PlatformNamespace: configNamespace,
		},
		&NamespaceRegistryReconciler{
			Client:            mgr.GetClient(),
			APIReader:         mgr.GetAPIReader(),
			Config:            loader,
			WorkspaceEnabled:  true,
			PlatformNamespace: configNamespace,
		},
		&NamespaceStorageReconciler{
			Client:            mgr.GetClient(),
			APIReader:         mgr.GetAPIReader(),
			Config:            loader,
			PlatformNamespace: configNamespace,
		},
		&NamespaceObservabilityReconciler{
			Client:    mgr.GetClient(),
			APIReader: mgr.GetAPIReader(),
			Config:    loader,
		},
	} {
		Expect(r.SetupWithManager(mgr)).To(Succeed())
	}

	go func() {
		defer GinkgoRecover()
		Expect(mgr.Start(ctx)).To(Succeed())
	}()
})

var _ = AfterSuite(func() {
	By("tearing down the test environment")
	cancel()
	err := testEnv.Stop()
	Expect(err).NotTo(HaveOccurred())
})

func getFirstFoundEnvTestBinaryDir() string {
	basePath := filepath.Join("..", "..", "bin", "k8s")
	entries, err := os.ReadDir(basePath)
	if err != nil {
		logf.Log.Error(err, "Failed to read directory", "path", basePath)
		return ""
	}
	for _, entry := range entries {
		if entry.IsDir() {
			return filepath.Join(basePath, entry.Name())
		}
	}
	return ""
}
