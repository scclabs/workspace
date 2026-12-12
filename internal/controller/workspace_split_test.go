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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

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
