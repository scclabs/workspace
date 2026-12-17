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
	"encoding/json"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func gatherControllerMetric(t *testing.T, name string, wantLabels map[string]string) (float64, bool) {
	t.Helper()
	mfs, err := crmetrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			matched := true
			for k, v := range wantLabels {
				found := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == v {
						found = true
						break
					}
				}
				if !found {
					matched = false
					break
				}
			}
			if !matched {
				continue
			}
			if g := m.GetGauge(); g != nil {
				return g.GetValue(), true
			}
			if c := m.GetCounter(); c != nil {
				return c.GetValue(), true
			}
		}
	}
	return 0, false
}

func newWorkspaceTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := networkingv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := rbacv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := storagev1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestWorkspaceConsolidatedOnDemandStagesAndThreeTierQueues(t *testing.T) {
	s := newControllerTestScheme(t)
	mapper := newKueueTestRESTMapper(false)
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: ""},
	}
	sc := &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "fast-nvme"}}
	node := readyTestH800Node("h800-1")
	pool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true},
	}

	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-hybrid", UID: types.UID("ws-uid-1"), Generation: 1},
		Spec: v1.WorkspaceSpec{
			Network: &v1.WorkspaceNetworkSpec{IsolateCrossWorkspace: new(true)},
			Quota:   &v1.WorkspaceQuota{MaxPods: 64},
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					MaxExecutionTime: &metav1.Duration{Duration: 168 * time.Hour},
					Quotas:           []v1.WorkspaceReservedQuota{{GPUModel: "h800", RDMA: true, GPUs: 8}},
				},
				OnDemand: &v1.WorkspaceElasticQueueSpec{
					Enabled:             new(true),
					MaxExecutionTime:    &metav1.Duration{Duration: 72 * time.Hour},
					BorrowLimitByFamily: map[string]int32{"h800-rdma": 16},
				},
				Spot: &v1.WorkspaceElasticQueueSpec{
					Enabled:          new(true),
					MaxExecutionTime: &metav1.Duration{Duration: 12 * time.Hour},
				},
			},
		},
	}

	upsertApply := interceptor.Funcs{
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			raw, err := json.Marshal(obj)
			if err != nil {
				return err
			}
			var hdr struct {
				Kind string `json:"kind"`
			}
			if json.Unmarshal(raw, &hdr) == nil && hdr.Kind == "NetworkPolicy" {
				np := &networkingv1.NetworkPolicy{}
				if err := json.Unmarshal(raw, np); err != nil {
					return err
				}
				cur := &networkingv1.NetworkPolicy{}
				if err := c.Get(ctx, client.ObjectKeyFromObject(np), cur); apierrors.IsNotFound(err) {
					return c.Create(ctx, np)
				} else if err != nil {
					return err
				}
				np.ResourceVersion = cur.ResourceVersion
				return c.Update(ctx, np)
			}
			return c.Apply(ctx, obj, opts...)
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.Workspace{}).
		WithObjects(cfgCM, sc, node, pool, ws).
		WithInterceptorFuncs(upsertApply).
		Build()

	r := &WorkspaceReconciler{
		Client:              cl,
		APIReader:           cl,
		Scheme:              s,
		RESTMapper:          mapper,
		Config:              &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace},
		Kueue:               true,
		ResourcePoolEnabled: true,
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-hybrid"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile 1: %v", err)
	}

	gotWS := &v1.Workspace{}
	if err := cl.Get(context.Background(), req.NamespacedName, gotWS); err != nil {
		t.Fatal(err)
	}
	if gotWS.Status.Phase != phaseRunning || !meta.IsStatusConditionTrue(gotWS.Status.Conditions, v1.ConditionReady) {
		t.Fatalf("expected Running/Ready, got phase=%q conds=%+v", gotWS.Status.Phase, gotWS.Status.Conditions)
	}
	if gotWS.Status.LocalQueue != naming.ReservedQueueName {
		t.Fatalf("default LocalQueue = %q, want reserved", gotWS.Status.LocalQueue)
	}
	if len(gotWS.Status.Queues) != 3 {
		t.Fatalf("expected 3 queues (ondemand, reserved, spot), got %+v", gotWS.Status.Queues)
	}

	// Verify Namespace keeps minimal governance labels and no longer relays queue config labels.
	ns := &corev1.Namespace{}
	if err := cl.Get(context.Background(), types.NamespacedName{Name: "team-hybrid"}, ns); err != nil {
		t.Fatal(err)
	}
	if ns.Labels[naming.LabelKueueManaged] != "true" ||
		ns.Labels[naming.LabelQueueManaged] != "true" ||
		ns.Labels[naming.LabelWebhookMutate] != "true" {
		t.Fatalf("unexpected governance labels on namespace: %+v", ns.Labels)
	}

	// Verify NetworkPolicy, ResourceQuota, and 3 LocalQueues exist.
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "team-hybrid", Name: naming.NamespaceNetworkPolicyName}, &networkingv1.NetworkPolicy{}); err != nil {
		t.Fatalf("expected NetworkPolicy: %v", err)
	}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "team-hybrid", Name: naming.NamespaceResourceQuotaName}, &corev1.ResourceQuota{}); err != nil {
		t.Fatalf("expected ResourceQuota: %v", err)
	}
	for _, qName := range []string{naming.ReservedQueueName, naming.OndemandQueueName, naming.SpotQueueName} {
		lq := &unstructured.Unstructured{}
		lq.SetGroupVersionKind(kueue.LocalQueueGVK)
		if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "team-hybrid", Name: qName}, lq); err != nil {
			t.Fatalf("expected LocalQueue %s: %v", qName, err)
		}
	}

	// Clearing spec.network no longer removes isolation (omitted means platform default
	// isolation), while clearing spec.quota still tears down the projected ResourceQuota.
	gotWS.Spec.Network = nil
	gotWS.Spec.Quota = nil
	gotWS.Generation++
	if err := cl.Update(context.Background(), gotWS); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile after clearing optional stages: %v", err)
	}
	np := &networkingv1.NetworkPolicy{}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "team-hybrid", Name: naming.NamespaceNetworkPolicyName}, np); err != nil {
		t.Fatalf("expected NetworkPolicy retained for omitted spec.network, got err=%v", err)
	}
	// IMDS must be denied via IPBlock.Except on a deny-everything peer, not merely mentioned.
	inExcept, allowPeer := imdsDenyShape(np)
	if !inExcept || allowPeer {
		t.Fatalf("expected IMDS deny (inExcept=%v allowPeer=%v) in retained NetworkPolicy, got egress=%+v",
			inExcept, allowPeer, np.Spec.Egress)
	}
	gotNS := &corev1.Namespace{}
	if err := cl.Get(context.Background(), types.NamespacedName{Name: "team-hybrid"}, gotNS); err != nil {
		t.Fatal(err)
	}
	if gotNS.Labels[naming.LabelNetworkIsolated] != valueTrue {
		t.Fatalf("expected %s=true retained after clearing spec.network, got labels=%v",
			naming.LabelNetworkIsolated, gotNS.Labels)
	}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "team-hybrid", Name: naming.NamespaceResourceQuotaName}, &corev1.ResourceQuota{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected ResourceQuota cleaned up, got err=%v", err)
	}
}

func TestWorkspaceRoleBindingTTLExpiryAndFreeze(t *testing.T) {
	s := newWorkspaceTestScheme(t)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: ""},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-ttl", UID: types.UID("ws-uid-ttl"), Generation: 1},
		Spec:       v1.WorkspaceSpec{},
	}
	expiredRB := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "ws-rb-user-expired",
			Namespace:   "team-ttl",
			Labels:      map[string]string{naming.LabelManagedBy: naming.ManagedBy},
			Annotations: map[string]string{naming.AnnotationExpiresAt: now.Add(-time.Minute).Format(time.RFC3339)},
		},
	}
	activeRB := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "ws-rb-user-active",
			Namespace:   "team-ttl",
			Labels:      map[string]string{naming.LabelManagedBy: naming.ManagedBy},
			Annotations: map[string]string{naming.AnnotationExpiresAt: now.Add(time.Hour).Format(time.RFC3339)},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.Workspace{}).
		WithObjects(cfgCM, ws, expiredRB, activeRB).
		WithInterceptorFuncs(newUpsertNetworkPolicyInterceptor()).
		Build()

	r := &WorkspaceReconciler{
		Client:    cl,
		APIReader: cl,
		Scheme:    s,
		Config:    &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace},
		Now:       func() time.Time { return now },
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-ttl"}}
	res, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if res.RequeueAfter != time.Hour {
		t.Fatalf("RequeueAfter = %v, want 1h for activeRB expiry", res.RequeueAfter)
	}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "team-ttl", Name: "ws-rb-user-expired"}, &rbacv1.RoleBinding{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected expired RoleBinding deleted, got err=%v", err)
	}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "team-ttl", Name: "ws-rb-user-active"}, &rbacv1.RoleBinding{}); err != nil {
		t.Fatalf("expected active RoleBinding retained, got err=%v", err)
	}
}

func TestWorkspaceTemplateSyncOnceDoesNotReapplyMutatedTemplate(t *testing.T) {
	s := newWorkspaceTestScheme(t)
	ctx := context.Background()
	tpl := &v1.WorkspaceTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: "tpl-once", Generation: 1},
		Spec: v1.WorkspaceTemplateSpec{
			Defaults: v1.WorkspaceTemplateDefaults{
				Network: &v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeDenyAll},
			},
		},
	}
	wsOnce := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "ws-once", Generation: 1},
		Spec: v1.WorkspaceSpec{
			TemplateRef: &v1.WorkspaceTemplateRef{Name: "tpl-once", SyncPolicy: v1.TemplateSyncOnce},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(tpl, wsOnce).Build()
	r := &WorkspaceReconciler{Client: cl, Scheme: s}

	// First pass materializes template generation 1 onto persisted wsOnce.Spec.
	if err := r.resolveTemplateDefaults(ctx, wsOnce, nil); err != nil {
		t.Fatalf("resolveTemplateDefaults(wsOnce, gen 1): %v", err)
	}
	if wsOnce.Status.AppliedTemplate == nil || wsOnce.Status.AppliedTemplate.Generation != 1 {
		t.Fatalf("expected AppliedTemplate generation 1, got %+v", wsOnce.Status.AppliedTemplate)
	}
	if wsOnce.Spec.Network == nil || wsOnce.Spec.Network.EgressMode != v1.EgressModeDenyAll {
		t.Fatalf("expected initial template defaults merged into wsOnce, got %+v", wsOnce.Spec.Network)
	}
	if wsOnce.Annotations[naming.AnnotationTemplateApplied] != "tpl-once@1" {
		t.Fatalf("expected template-applied annotation tpl-once@1, got %q", wsOnce.Annotations[naming.AnnotationTemplateApplied])
	}

	// Verify persisted Workspace in API server now holds materialized spec (B1).
	persisted := &v1.Workspace{}
	if err := cl.Get(ctx, types.NamespacedName{Name: "ws-once"}, persisted); err != nil {
		t.Fatalf("get persisted wsOnce: %v", err)
	}
	if persisted.Spec.Network == nil || persisted.Spec.Network.EgressMode != v1.EgressModeDenyAll {
		t.Fatalf("expected persisted spec.network.egressMode=DenyAll, got %+v", persisted.Spec.Network)
	}

	// Mutate template to generation 2 with a different EgressMode.
	tpl.Generation = 2
	tpl.Spec.Defaults.Network = &v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowAll}
	if err := cl.Update(ctx, tpl); err != nil {
		t.Fatalf("update template: %v", err)
	}

	// Subsequent reconcile of already-materialized workspace must preserve gen-1
	// defaults (DenyAll) rather than re-applying the mutated template (AllowAll).
	persisted.Status = wsOnce.Status
	if err := r.resolveTemplateDefaults(ctx, persisted, nil); err != nil {
		t.Fatalf("resolveTemplateDefaults(wsOnce, gen 2): %v", err)
	}
	if persisted.Status.AppliedTemplate.Generation != 1 {
		t.Fatalf("expected Once workspace to keep generation 1, got %d", persisted.Status.AppliedTemplate.Generation)
	}
	if persisted.Spec.Network == nil || persisted.Spec.Network.EgressMode != v1.EgressModeDenyAll {
		t.Fatalf("expected Once workspace to preserve materialized gen-1 default (DenyAll), got %+v", persisted.Spec.Network)
	}
}

func TestResourcePoolCheckAndConsumeDebounceNilSafe(t *testing.T) {
	r := &ResourcePoolReconciler{}
	if got := r.checkAndConsumeDebounce(nil); got != 0 {
		t.Fatalf("checkAndConsumeDebounce(nil) = %v, want 0", got)
	}
}

func TestNodeAccountingResyncPodsOnExtraGPUChange(t *testing.T) {
	store := NewNodeAccountingStore()
	pod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "ns1", UID: types.UID("uid-p1")},
		Spec: corev1.PodSpec{
			NodeName: "node-1",
			Containers: []corev1.Container{{
				Name: "c",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceName("acme.example.com/xpu"): resource.MustParse("4"),
					},
				},
			}},
		},
	}
	store.UpsertPod(&pod)
	if gpus := store.SnapshotNode("node-1").UsedGPUs; gpus != 0 {
		t.Fatalf("expected 0 GPUs before extra GPU resource configured, got %d", gpus)
	}
	store.SetExtraGPUResources([]string{"acme.example.com/xpu"})
	store.ResyncPods([]corev1.Pod{pod})
	if gpus := store.SnapshotNode("node-1").UsedGPUs; gpus != 4 {
		t.Fatalf("expected 4 GPUs after SetExtraGPUResources + ResyncPods, got %d", gpus)
	}
}
