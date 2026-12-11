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
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/managedfields"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/harbor"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestWorkspaceDelegatesRegistryAndProjectsObservability(t *testing.T) {
	s := controllerUnitScheme(t)
	ctx := t.Context()

	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: "workspace-system"},
		Data: map[string]string{
			platform.ConfigKey: `
observability:
  metricsGatewayURL: https://metrics.example.com
  logsGatewayURL: https://logs.example.com
  grafanaURL: https://grafana.example.com
`,
		},
	}
	quota50Gi := resource.MustParse("50Gi")
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-split", UID: "uid-split", Generation: 1},
		Spec: v1.WorkspaceSpec{
			Registry: &v1.WorkspaceRegistrySpec{
				Project:      "custom-split",
				StorageQuota: &quota50Gi,
				AllowAdopt:   true,
			},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithTypeConverters(managedfields.NewDeducedTypeConverter()).WithStatusSubresource(
		ws,
		&v1.NamespaceQuota{},
		&v1.NamespaceNetwork{},
		&v1.NamespaceQueue{},
		&v1.NamespaceRegistry{},
	).WithObjects(cfgCM, ws).Build()

	_, srv := newFakeHarbor(t)
	hc, err := harbor.NewClientWithOptions(harbor.Config{
		URL:         srv.URL,
		Username:    "admin",
		Password:    "secret",
		ClusterName: "bz1-dev1",
	}, harbor.Options{AllowInsecureHTTP: true})
	if err != nil {
		t.Fatalf("new harbor client: %v", err)
	}

	loader := &platform.Loader{Reader: c, Namespace: "workspace-system"}
	rec := events.NewFakeRecorder(32)
	wsRec := &WorkspaceReconciler{
		Client:          c,
		APIReader:       c,
		Scheme:          s,
		Config:          loader,
		Recorder:        rec,
		RegistryEnabled: true,
	}
	regRec := &NamespaceRegistryReconciler{
		Client:            c,
		APIReader:         c,
		Config:            loader,
		Harbor:            hc,
		Recorder:          rec,
		WorkspaceEnabled:  true,
		PlatformNamespace: "workspace-system",
	}

	wsReq := ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-split"}}
	if _, err := wsRec.Reconcile(ctx, wsReq); err != nil {
		t.Fatalf("WorkspaceReconciler initial reconcile: %v", err)
	}

	// Verify Workspace projected NamespaceRegistry/default with CompanionBuildNamespace.
	nr := &v1.NamespaceRegistry{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "team-split", Name: singletonCRName}, nr); err != nil {
		t.Fatalf("get projected NamespaceRegistry: %v", err)
	}
	if nr.Spec.PushSecret != v1.PushSecretCompanionBuildNamespace || nr.Spec.Project != "custom-split" ||
		!nr.Spec.AllowAdopt {
		t.Fatalf("unexpected projected NamespaceRegistry spec: %+v", nr.Spec)
	}
	if !ownedByWorkspace(nr, "team-split") {
		t.Fatalf("projected NamespaceRegistry missing Workspace OwnerReference: %+v", nr.OwnerReferences)
	}

	// Reconcile delegated registry controller.
	childReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "team-split", Name: singletonCRName}}
	if _, err := regRec.Reconcile(ctx, childReq); err != nil {
		t.Fatalf("NamespaceRegistryReconciler reconcile: %v", err)
	}

	// Verify companion build namespace and push/pull secrets were provisioned by NamespaceRegistryReconciler.
	if err := c.Get(ctx, types.NamespacedName{Namespace: "team-split", Name: naming.RegistryPullSecretName}, &corev1.Secret{}); err != nil {
		t.Fatalf("expected pull secret in team-split: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "team-split-build", Name: naming.RegistryPushSecretName}, &corev1.Secret{}); err != nil {
		t.Fatalf("expected push secret in team-split-build: %v", err)
	}

	// Re-reconcile Workspace and verify status aggregation.
	if _, err := wsRec.Reconcile(ctx, wsReq); err != nil {
		t.Fatalf("WorkspaceReconciler status aggregate reconcile: %v", err)
	}
	gotWS := &v1.Workspace{}
	if err := c.Get(ctx, types.NamespacedName{Name: "team-split"}, gotWS); err != nil {
		t.Fatal(err)
	}
	if gotWS.Status.Registry == nil || gotWS.Status.Registry.Phase != registryPhaseReady || gotWS.Status.Registry.Project != "custom-split" {
		t.Fatalf("unexpected aggregated Workspace.Status.Registry: %+v", gotWS.Status.Registry)
	}
	if !meta.IsStatusConditionTrue(gotWS.Status.Conditions, v1.ConditionRegistry) {
		t.Fatalf("expected ConditionRegistry=True, got %+v", gotWS.Status.Conditions)
	}
	if gotWS.Status.Observability == nil || gotWS.Status.Observability.MetricsURL == "" || gotWS.Status.Observability.GrafanaURL != "https://grafana.example.com" {
		t.Fatalf("unexpected Workspace.Status.Observability: %+v", gotWS.Status.Observability)
	}
}

func TestNamespaceSyncStandaloneOptInAndOptOut(t *testing.T) {
	s := controllerUnitScheme(t)
	ctx := t.Context()

	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: "workspace-system"},
		Data: map[string]string{
			platform.ConfigKey: `
sharedResources:
  configMaps:
    - name: ca-bundle
storage:
  csiConfigMasks:
    - provisioner: csi.juicefs.com
      configMapName: workspace-jfs-mask
      maskFileName: empty
      mountSubPath: .juicefs-config
`,
		},
	}
	srcCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "ca-bundle", Namespace: "workspace-system"},
		Data:       map[string]string{"ca.crt": "STANDALONE-CA"},
	}
	standaloneNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "existing-team",
			Labels: map[string]string{naming.LabelSyncShared: valueTrue},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(cfgCM, srcCM, standaloneNS).Build()
	syncRec := &NamespaceSyncReconciler{
		Client:            c,
		APIReader:         c,
		Config:            &platform.Loader{Reader: c, Namespace: "workspace-system"},
		Recorder:          events.NewFakeRecorder(16),
		PlatformNamespace: "workspace-system",
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "existing-team"}}
	if _, err := syncRec.Reconcile(ctx, req); err != nil {
		t.Fatalf("NamespaceSyncReconciler opt-in reconcile: %v", err)
	}

	mirrored := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "existing-team", Name: "ca-bundle"}, mirrored); err != nil {
		t.Fatalf("expected ca-bundle mirrored into standalone namespace: %v", err)
	}
	if mirrored.Data["ca.crt"] != "STANDALONE-CA" {
		t.Fatalf("unexpected mirrored data: %+v", mirrored.Data)
	}
	maskCM := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "existing-team", Name: "workspace-jfs-mask"}, maskCM); err != nil {
		t.Fatalf("expected CSI mask ConfigMap created in standalone namespace: %v", err)
	}

	// Opt out -> mirrored ConfigMap is pruned.
	curNS := &corev1.Namespace{}
	if err := c.Get(ctx, types.NamespacedName{Name: "existing-team"}, curNS); err != nil {
		t.Fatal(err)
	}
	delete(curNS.Labels, naming.LabelSyncShared)
	if err := c.Update(ctx, curNS); err != nil {
		t.Fatal(err)
	}
	if _, err := syncRec.Reconcile(ctx, req); err != nil {
		t.Fatalf("NamespaceSyncReconciler opt-out reconcile: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "existing-team", Name: "ca-bundle"}, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected ca-bundle pruned after opt-out, got err=%v", err)
	}
}
