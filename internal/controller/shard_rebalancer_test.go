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
	"errors"
	"maps"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/cilium"
	"github.com/scclabs/workspace/internal/integration/gateway"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/integration/multus"
	"github.com/scclabs/workspace/pkg/naming"
)

func newShardRebalancerScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	for _, gvk := range []schema.GroupVersionKind{
		cilium.NetworkPolicyGVK,
		multus.MultiNetworkPolicyGVK,
		gateway.ReferenceGrantGVK,
		kueue.LocalQueueGVK,
		kueue.ClusterQueueGVK,
	} {
		s.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		s.AddKnownTypeWithName(gvk.GroupVersion().WithKind(gvk.Kind+"List"), &unstructured.UnstructuredList{})
	}
	return s
}

func makeManagedUnstructured(gvk schema.GroupVersionKind, ns, name string, extraLabels map[string]string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(gvk)
	u.SetNamespace(ns)
	u.SetName(name)
	lbls := map[string]string{naming.LabelManagedBy: naming.ManagedBy}
	maps.Copy(lbls, extraLabels)
	u.SetLabels(lbls)
	return u
}

func TestShardRebalancerSkipsDisabledIntegrationsAndForbiddenOptionalLists(t *testing.T) {
	s := newShardRebalancerScheme(t)

	ws1 := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "ws-alpha"},
		Status:     v1.WorkspaceStatus{Namespace: "ws-alpha"},
	}
	ws2 := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "ws-beta"},
		Status:     v1.WorkspaceStatus{Namespace: "ws-beta"},
	}
	ns1 := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "ws-alpha",
			Labels: map[string]string{naming.LabelWorkspace: "ws-alpha"},
		},
	}
	ns2 := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "ws-beta",
			Labels: map[string]string{naming.LabelWorkspace: "ws-beta"},
		},
	}
	lq1 := makeManagedUnstructured(kueue.LocalQueueGVK, "ws-alpha", "ondemand", nil)
	lq2 := makeManagedUnstructured(kueue.LocalQueueGVK, "ws-beta", "ondemand", nil)
	cq1 := makeManagedUnstructured(kueue.ClusterQueueGVK, "", "ws-alpha-reserved", map[string]string{
		naming.LabelQueueNamespace: "ws-alpha",
	})
	rq1 := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "namespace-quota",
			Namespace: "ws-alpha",
			Labels:    map[string]string{naming.LabelManagedBy: naming.ManagedBy},
		},
	}

	listedRefGrants := 0
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(ws1, ws2, ns1, ns2, lq1, lq2, cq1, rq1).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				switch l := list.(type) {
				case *corev1.SecretList:
					// Simulates default Helm minimal RBAC (sync.secrets.enabled=false && registry.enabled=false).
					return apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, "", errors.New("forbidden"))
				case *unstructured.UnstructuredList:
					if l.GroupVersionKind().Group == gateway.ReferenceGrantGVK.Group {
						listedRefGrants++
						return apierrors.NewForbidden(
							schema.GroupResource{Group: gateway.ReferenceGrantGVK.Group, Resource: "referencegrants"},
							"", errors.New("forbidden"),
						)
					}
				}
				return c.List(ctx, list, opts...)
			},
		}).
		Build()

	reb := ShardRebalancer{
		Client:              cl,
		APIReader:           cl,
		ShardCount:          4,
		EnabledIntegrations: map[string]bool{"cilium": true, "multus": true},
	}

	updated, err := reb.RebalanceOnce(context.Background())
	if err != nil {
		t.Fatalf("RebalanceOnce must succeed when disabled integrations/Secrets are forbidden, got: %v", err)
	}
	if updated == 0 {
		t.Fatal("expected ShardRebalancer to patch mismatched shard labels")
	}
	if listedRefGrants != 0 {
		t.Fatalf("expected disabled gatewayapi integration not to list ReferenceGrants, got %d calls", listedRefGrants)
	}

	// Verify LocalQueue, ClusterQueue, ResourceQuota, and both Workspaces received deterministic shard labels.
	want1 := ShardLabelValue("ws-alpha", 4)
	want2 := ShardLabelValue("ws-beta", 4)

	gotLQ1 := &unstructured.Unstructured{}
	gotLQ1.SetGroupVersionKind(kueue.LocalQueueGVK)
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "ws-alpha", Name: "ondemand"}, gotLQ1); err != nil {
		t.Fatal(err)
	}
	if got := gotLQ1.GetLabels()[naming.LabelShard]; got != want1 {
		t.Errorf("ws-alpha LocalQueue shard label = %q, want %q", got, want1)
	}

	gotCQ1 := &unstructured.Unstructured{}
	gotCQ1.SetGroupVersionKind(kueue.ClusterQueueGVK)
	if err := cl.Get(context.Background(), types.NamespacedName{Name: "ws-alpha-reserved"}, gotCQ1); err != nil {
		t.Fatal(err)
	}
	if got := gotCQ1.GetLabels()[naming.LabelShard]; got != want1 {
		t.Errorf("ws-alpha ClusterQueue shard label = %q, want %q", got, want1)
	}

	gotLQ2 := &unstructured.Unstructured{}
	gotLQ2.SetGroupVersionKind(kueue.LocalQueueGVK)
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "ws-beta", Name: "ondemand"}, gotLQ2); err != nil {
		t.Fatal(err)
	}
	if got := gotLQ2.GetLabels()[naming.LabelShard]; got != want2 {
		t.Errorf("ws-beta LocalQueue shard label = %q, want %q", got, want2)
	}

	gotRQ1 := &corev1.ResourceQuota{}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "ws-alpha", Name: "namespace-quota"}, gotRQ1); err != nil {
		t.Fatal(err)
	}
	if got := gotRQ1.Labels[naming.LabelShard]; got != want1 {
		t.Errorf("ws-alpha ResourceQuota shard label = %q, want %q", got, want1)
	}
}

func TestShardRebalancerSkipsForbiddenReferenceGrantEvenWhenIntegrationsNil(t *testing.T) {
	s := newShardRebalancerScheme(t)

	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "ws-gamma"},
		Status:     v1.WorkspaceStatus{Namespace: "ws-gamma"},
	}
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "ws-gamma",
			Labels: map[string]string{naming.LabelWorkspace: "ws-gamma"},
		},
	}
	lq := makeManagedUnstructured(kueue.LocalQueueGVK, "ws-gamma", "ondemand", nil)

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(ws, ns, lq).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if l, ok := list.(*unstructured.UnstructuredList); ok &&
					l.GroupVersionKind().Group == gateway.ReferenceGrantGVK.Group {
					return apierrors.NewForbidden(
						schema.GroupResource{Group: gateway.ReferenceGrantGVK.Group, Resource: "referencegrants"},
						"", errors.New("forbidden"),
					)
				}
				return c.List(ctx, list, opts...)
			},
		}).
		Build()

	reb := ShardRebalancer{
		Client:     cl,
		APIReader:  cl,
		ShardCount: 4,
	}
	if _, err := reb.RebalanceOnce(context.Background()); err != nil {
		t.Fatalf("expected 403 Forbidden on optional ReferenceGrant to be skipped, got: %v", err)
	}

	gotLQ := &unstructured.Unstructured{}
	gotLQ.SetGroupVersionKind(kueue.LocalQueueGVK)
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "ws-gamma", Name: "ondemand"}, gotLQ); err != nil {
		t.Fatal(err)
	}
	if want := ShardLabelValue("ws-gamma", 4); gotLQ.GetLabels()[naming.LabelShard] != want {
		t.Errorf("ws-gamma LocalQueue shard label = %q, want %q", gotLQ.GetLabels()[naming.LabelShard], want)
	}
}

func TestShardRebalancerPropagatesTransientErrors(t *testing.T) {
	s := newShardRebalancerScheme(t)

	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "ws-err"},
		Status:     v1.WorkspaceStatus{Namespace: "ws-err"},
	}
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "ws-err",
			Labels: map[string]string{naming.LabelWorkspace: "ws-err"},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(ws, ns).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if l, ok := list.(*unstructured.UnstructuredList); ok &&
					l.GroupVersionKind().Group == kueue.LocalQueueGVK.Group {
					return apierrors.NewInternalError(errors.New("apiserver unavailable"))
				}
				return c.List(ctx, list, opts...)
			},
		}).
		Build()

	reb := ShardRebalancer{
		Client:              cl,
		APIReader:           cl,
		ShardCount:          4,
		EnabledIntegrations: map[string]bool{},
	}
	if _, err := reb.RebalanceOnce(context.Background()); err == nil {
		t.Fatal("expected non-forbidden transient List error to be returned for retry")
	}
}

func TestWorkspaceShardReconcilerAndForbiddenConfigMapPatch(t *testing.T) {
	s := newShardRebalancerScheme(t)
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "ws-unlabeled"},
		Status:     v1.WorkspaceStatus{Namespace: "ws-unlabeled"},
	}
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "ws-unlabeled",
			Labels: map[string]string{naming.LabelWorkspace: "ws-unlabeled"},
		},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "shared-cm",
			Namespace: "ws-unlabeled",
			Labels: map[string]string{
				naming.LabelManagedBy: naming.ManagedBy,
				naming.LabelShard:     "99",
			},
		},
	}
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(ws, ns, cm).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if _, ok := obj.(*corev1.ConfigMap); ok {
					return apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, obj.GetName(), errors.New("global mode read-only configmaps"))
				}
				return c.Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()

	wsR := &WorkspaceShardReconciler{Client: cl, ShardCount: 4}
	if _, err := wsR.Reconcile(context.Background(), reconcileRequest("ws-unlabeled")); err != nil {
		t.Fatalf("WorkspaceShardReconciler.Reconcile: %v", err)
	}
	gotWS := &v1.Workspace{}
	if err := cl.Get(context.Background(), types.NamespacedName{Name: "ws-unlabeled"}, gotWS); err != nil {
		t.Fatal(err)
	}
	wantShard := ShardLabelValue("ws-unlabeled", 4)
	if gotWS.Labels[naming.LabelShard] != wantShard {
		t.Fatalf("Workspace shard label = %q, want %q", gotWS.Labels[naming.LabelShard], wantShard)
	}

	reb := ShardRebalancer{
		Client:              cl,
		APIReader:           cl,
		ShardCount:          4,
		EnabledIntegrations: map[string]bool{},
		KueueDisabled:       true,
	}
	if _, err := reb.RebalanceOnce(context.Background()); err != nil {
		t.Fatalf("expected 403 Forbidden on tenant ConfigMap patch to be skipped cleanly, got: %v", err)
	}
}

func reconcileRequest(name string) ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Name: name}}
}
