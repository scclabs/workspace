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
	"errors"
	"math"
	"net/netip"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/gateway"
	"github.com/scclabs/workspace/internal/integration/harbor"
	"github.com/scclabs/workspace/internal/metrics"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestH05_ShardRebalancerIncludesOptedOutStandaloneHasSharedResources(t *testing.T) {
	s := newShardRebalancerScheme(t)
	nsOptOut := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "standalone-optout",
			Annotations: map[string]string{
				naming.AnnotationHasSharedResources: valueTrue,
			},
			Labels: map[string]string{
				naming.LabelShard: "99",
			},
		},
	}
	cmChild := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "shared-ca",
			Namespace: "standalone-optout",
			Labels: map[string]string{
				naming.LabelManagedBy: naming.ManagedBy,
				naming.LabelShard:     "99",
			},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(nsOptOut, cmChild).Build()
	reb := ShardRebalancer{Client: cl, APIReader: cl, ShardCount: 4, KueueDisabled: true}
	updated, err := reb.RebalanceOnce(context.Background())
	if err != nil {
		t.Fatalf("RebalanceOnce: %v", err)
	}
	if updated < 2 {
		t.Fatalf("expected both standalone namespace and child ConfigMap relabeled, updated=%d", updated)
	}
	wantShard := ShardLabelValue("standalone-optout", 4)
	gotNS := &corev1.Namespace{}
	if err := cl.Get(context.Background(), types.NamespacedName{Name: "standalone-optout"}, gotNS); err != nil {
		t.Fatal(err)
	}
	if gotNS.Labels[naming.LabelShard] != wantShard {
		t.Fatalf("standalone namespace shard label = %q, want %q", gotNS.Labels[naming.LabelShard], wantShard)
	}
	gotCM := &corev1.ConfigMap{}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "standalone-optout", Name: "shared-ca"}, gotCM); err != nil {
		t.Fatal(err)
	}
	if gotCM.Labels[naming.LabelShard] != wantShard {
		t.Fatalf("standalone child ConfigMap shard label = %q, want %q", gotCM.Labels[naming.LabelShard], wantShard)
	}
}

func TestH07_M06_AllowCIDRWithDeniesFailsClosedAndMultiNetworkPolicyHonorsPlatformConfig(t *testing.T) {
	denies := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	for _, invalid := range []string{"10.0.0.1", "not-a-cidr", "", "10.0.0.0/99"} {
		if blk, ok := allowCIDRWithDenies(invalid, denies); ok {
			t.Fatalf("allowCIDRWithDenies(%q) must fail closed, got (%+v, true)", invalid, blk)
		}
	}
	if blk, ok := allowCIDRWithDenies("0.0.0.0/0", denies); !ok || !slices.Contains(blk.Except, "10.0.0.0/8") {
		t.Fatalf("valid CIDR should subtract denies, got (%+v, %v)", blk, ok)
	}

	cfg, err := platform.Parse([]byte(`
security:
  exemptNamespaceSuffixes:
    - -corp-infra
network:
  reservedNamespaces:
    - custom-vault
`))
	if err != nil {
		t.Fatalf("platform.Parse: %v", err)
	}
	mnp := buildMultiNetworkPolicy(
		"team-roce",
		"kube-system/roce-net",
		cfg,
		map[string]string{naming.LabelManagedBy: naming.ManagedBy},
		[]string{"peer-team", "custom-vault", "billing-corp-infra"},
		"peer-egress", "audit-corp-infra", "custom-vault",
	)
	raw, _ := json.Marshal(mnp.Object)
	for _, forbidden := range []string{"custom-vault", "billing-corp-infra", "audit-corp-infra"} {
		if containsJSONString(string(raw), forbidden) {
			t.Fatalf("MultiNetworkPolicy leaked platform-reserved namespace %q: %s", forbidden, raw)
		}
	}
	for _, allowed := range []string{"team-roce", "peer-team", "peer-egress"} {
		if !containsJSONString(string(raw), allowed) {
			t.Fatalf("MultiNetworkPolicy omitted allowed peer namespace %q: %s", allowed, raw)
		}
	}
}

func containsJSONString(haystack, needle string) bool {
	q := `"` + needle + `"`
	return len(haystack) >= len(q) && (stringContains(haystack, q))
}

func stringContains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func TestH10_WorkspaceReconcileRechecksDeletionAfterFinalizerAndStaleCacheRefresh(t *testing.T) {
	s := newWorkspaceTestScheme(t)
	ctx := context.Background()
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: ""},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "ws-race-del",
			UID:        "uid-race-del",
			Generation: 1,
			Finalizers: []string{naming.FinalizerWorkspace},
		},
	}
	baseClient := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.Workspace{}).
		WithObjects(cfgCM, ws).
		Build()

	// Simulate stale informer cache returning a non-deleting Workspace with ObservedGeneration=0
	// while the authoritative APIReader already has DeletionTimestamp set!
	staleCopy := ws.DeepCopy()
	now := metav1.Now()
	deletingLive := ws.DeepCopy()
	deletingLive.DeletionTimestamp = &now
	apiReader := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.Workspace{}).
		WithObjects(cfgCM, deletingLive).
		Build()

	staleCachedClient := interceptor.NewClient(baseClient, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if out, ok := obj.(*v1.Workspace); ok && key.Name == "ws-race-del" {
				staleCopy.DeepCopyInto(out)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})

	r := &WorkspaceReconciler{
		Client:                  staleCachedClient,
		APIReader:               apiReader,
		Scheme:                  s,
		Config:                  &platformloader.Loader{Reader: apiReader, Namespace: platform.DefaultNamespace},
		EnableStageShortCircuit: true,
	}
	// Seed syncState so refreshIfStaleCache triggers and discovers DeletionTimestamp on apiReader.
	r.syncState = map[string]workspaceSyncState{
		"ws-race-del": {synced: true, generation: 1, namespace: "ws-race-del"},
	}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "ws-race-del"}}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	// Namespace must NOT have been created by a resurrected normal reconcile pass!
	ns := &corev1.Namespace{}
	if err := baseClient.Get(ctx, types.NamespacedName{Name: "ws-race-del"}, ns); !apierrors.IsNotFound(err) {
		t.Fatalf("expected deleting workspace not to provision Namespace after stale-cache refresh, err=%v", err)
	}
}

func TestH11_CrossNamespaceSharedPredicatesAndBoundedPeriodicResync(t *testing.T) {
	var watchSets sharedSourceWatchSets
	cfg, err := platform.Parse([]byte(`
sharedResources:
  configMaps:
    - name: ext-ca
      namespace: cert-manager
  secrets:
    - name: ext-pull
      namespace: infra-secrets
`))
	if err != nil {
		t.Fatalf("platform.Parse: %v", err)
	}
	watchSets.update(cfg, platform.DefaultNamespace)

	cmPred := watchSets.platformOrSharedConfigMapPredicate(platform.DefaultNamespace)
	extCM := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "ext-ca", Namespace: "cert-manager"}}
	if !cmPred.Create(event.CreateEvent{Object: extCM}) {
		t.Fatal("expected platformOrSharedConfigMapPredicate to match cross-namespace shared ConfigMap")
	}
	otherCM := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: "cert-manager"}}
	if cmPred.Create(event.CreateEvent{Object: otherCM}) {
		t.Fatal("platform ConfigMap name outside platformNS must not match unless listed in sharedResources")
	}

	secPred := watchSets.sharedSourceSecretPredicate(platform.DefaultNamespace)
	extSec := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "ext-pull", Namespace: "infra-secrets"}}
	if !secPred.Create(event.CreateEvent{Object: extSec}) {
		t.Fatal("expected sharedSourceSecretPredicate to match cross-namespace shared Secret")
	}

	// Verify WorkspaceReconciler schedules bounded periodic resync and refreshes external ConfigMap after interval,
	// while platform-local sharedResources keep RequeueAfter == 0.
	s := newWorkspaceTestScheme(t)
	ctx := context.Background()
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: "sharedResources:\n  configMaps:\n    - name: ext-ca\n      namespace: cert-manager\n",
		},
	}
	srcCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "ext-ca", Namespace: "cert-manager"},
		Data:       map[string]string{"ca.crt": "v1"},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-cross-shared", UID: "uid-cross", Generation: 1},
		Spec:       v1.WorkspaceSpec{Network: &v1.WorkspaceNetworkSpec{IsolateCrossWorkspace: new(false)}},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&v1.Workspace{}).WithObjects(cfgCM, srcCM, ws).Build()
	fakeNow := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	r := &WorkspaceReconciler{
		Client:                  cl,
		APIReader:               cl,
		Scheme:                  s,
		Config:                  &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace},
		EnableStageShortCircuit: true,
		NetworkDisabled:         true,
		QuotaDisabled:           true,
		QueueDisabled:           true,
		Now:                     func() time.Time { return fakeNow },
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-cross-shared"}}
	res1, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("Reconcile 1: %v", err)
	}
	if res1.RequeueAfter != crossNSSharedResyncInterval {
		t.Fatalf("expected RequeueAfter=%v for cross-NS sharedResources, got %v", crossNSSharedResyncInterval, res1.RequeueAfter)
	}

	// Update unmanaged external ConfigMap directly (no watch event); after interval elapses, Reconcile refreshes it!
	srcCM.Data["ca.crt"] = "v2"
	if err := cl.Update(ctx, srcCM); err != nil {
		t.Fatal(err)
	}
	fakeNow = fakeNow.Add(crossNSSharedResyncInterval + time.Second)
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile after interval: %v", err)
	}
	mirrored := &corev1.ConfigMap{}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "team-cross-shared", Name: "ext-ca"}, mirrored); err != nil {
		t.Fatal(err)
	}
	if mirrored.Data["ca.crt"] != "v2" {
		t.Fatalf("expected cross-NS ConfigMap refreshed to v2 after resync interval, got %q", mirrored.Data["ca.crt"])
	}
}

func TestH11_ClusterTopologyIndexStripsNodeGuardsStaleRVAndNeverResurrectsDeletedPool(t *testing.T) {
	idx := NewClusterTopologyIndex()
	heavyNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "gpu-node-1",
			UID:             "uid-node-1",
			ResourceVersion: "200",
			Labels:          map[string]string{"pool": "p1"},
			Annotations: map[string]string{
				"heavy.example.com/payload":        "drop-me",
				naming.AnnotationManagedPoolTaints: `{"p1":[]}`,
			},
		},
		Status: corev1.NodeStatus{
			Images: []corev1.ContainerImage{{Names: []string{"huge-image:latest"}, SizeBytes: 1024 * 1024 * 1024}},
			Allocatable: corev1.ResourceList{
				instancetype.ResourceGPU: resource.MustParse("8"),
			},
		},
	}
	idx.UpsertNode(heavyNode)

	// Caller's node must NOT be mutated in-place.
	if len(heavyNode.Status.Images) != 1 || heavyNode.Annotations["heavy.example.com/payload"] != "drop-me" {
		t.Fatal("UpsertNode mutated caller's Node in-place")
	}

	pool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "p1"},
		Spec:       v1.ResourcePoolSpec{NodeSelector: map[string]string{"pool": "p1"}},
	}
	idx.UpsertPool(pool)
	views := idx.RelevantNodesForPool("p1")
	if len(views) != 1 {
		t.Fatalf("expected 1 node view, got %d", len(views))
	}
	if len(views[0].Node.Status.Images) != 0 || views[0].Node.Annotations["heavy.example.com/payload"] != "" {
		t.Fatalf("expected cached topology Node stripped of Images and non-managed annotations, got %+v", views[0].Node)
	}

	// Stale ResourceVersion with same UID must NOT overwrite newer cached view.
	staleNode := heavyNode.DeepCopy()
	staleNode.ResourceVersion = "150"
	staleNode.Labels = map[string]string{"pool": "other"}
	idx.UpsertNode(staleNode)
	if got := idx.PoolsForNode("gpu-node-1"); !slices.Equal(got, []string{"p1"}) {
		t.Fatalf("stale RV overwrote newer Node view; PoolsForNode=%v", got)
	}

	// DeletePool followed by concurrent ResourcePoolReconciler.resolvePoolNodes must NOT resurrect pool in idx!
	idx.DeletePool("p1")
	s := newControllerTestScheme(t)
	cl := fake.NewClientBuilder().WithScheme(s).Build()
	rpRec := &ResourcePoolReconciler{Client: cl, Topology: idx}
	matched, _, _, err := rpRec.resolvePoolNodes(context.Background(), pool, nil)
	if err != nil {
		t.Fatalf("resolvePoolNodes: %v", err)
	}
	if idx.HasPool("p1") {
		t.Fatal("resolvePoolNodes resurrected deleted pool p1 in ClusterTopologyIndex")
	}
	_ = matched
	if nodes := idx.NodesMatchingPoolSpec(pool); len(nodes) != 1 || nodes[0].Name != "gpu-node-1" {
		t.Fatalf("NodesMatchingPoolSpec = %v, want [gpu-node-1]", nodes)
	}
}

func TestM07_ResourcePoolUrgentSeqPreservesMidReconcileUrgencyAndAccountingResyncRetry(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	r := &ResourcePoolReconciler{
		PodStatusDebounceInterval: 10 * time.Second,
		Now:                       func() time.Time { return now },
	}
	pool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Generation: 1},
		Status:     v1.ResourcePoolStatus{ObservedGeneration: 1},
	}

	// Urgent event 1 arrives before reconcile starts.
	r.markPoolUrgent("pool-a")
	if wait := r.checkAndConsumeDebounce(pool); wait != 0 {
		t.Fatalf("expected 0 wait for urgent reconcile, got %v", wait)
	}
	// Mid-reconcile, urgent event 2 arrives (plus a pod event)!
	r.markPoolUrgent("pool-a")
	r.markPoolPodDriven("pool-a")
	// Worker 1 finishes and records status synced.
	r.recordStatusSynced("pool-a")

	// Next reconcile MUST still see urgentSeq > consumed and bypass the 10s debounce window!
	now = now.Add(time.Second)
	if wait := r.checkAndConsumeDebounce(pool); wait != 0 {
		t.Fatalf("mid-reconcile urgent event was lost; got debounce wait %v, want 0", wait)
	}
	r.recordStatusSynced("pool-a")

	// Subsequent pod-driven event without new urgency DOES debounce.
	r.markPoolPodDriven("pool-a")
	now = now.Add(time.Second)
	if wait := r.checkAndConsumeDebounce(pool); wait <= 0 {
		t.Fatalf("expected positive pod debounce wait after urgency cleared, got %v", wait)
	}

	// L-01: syncAccountingExtraGPUs retries when Pod list fails and only records lastExtraGPUs on success.
	s := newControllerTestScheme(t)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "xpu-pod", Namespace: "default", UID: "uid-xpu"},
		Spec: corev1.PodSpec{
			NodeName: "node-xpu",
			Containers: []corev1.Container{{
				Name: "c",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{"vendor.example.com/xpu": resource.MustParse("2")},
				},
			}},
		},
	}
	failList := true
	fc := fake.NewClientBuilder().WithScheme(s).WithObjects(pod).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, isPodList := list.(*corev1.PodList); isPodList && failList {
				return apierrors.NewInternalError(errors.New("transient apiserver list failure"))
			}
			return c.List(ctx, list, opts...)
		},
	}).Build()

	store := NewNodeAccountingStore()
	r.Client = fc
	r.Accounting = store
	if err := r.syncAccountingExtraGPUs(context.Background(), []string{"vendor.example.com/xpu"}); err == nil {
		t.Fatal("expected syncAccountingExtraGPUs to return error when ResyncFromFunc fails")
	}
	failList = false
	if err := r.syncAccountingExtraGPUs(context.Background(), []string{"vendor.example.com/xpu"}); err != nil {
		t.Fatalf("expected retry of syncAccountingExtraGPUs to succeed, got %v", err)
	}
	if snap := store.SnapshotNode("node-xpu"); snap.UsedGPUs != 2 {
		t.Fatalf("expected 2 UsedGPUs after successful retry, got %d", snap.UsedGPUs)
	}
}

func TestM07_HandleReconcileErrorPreservesAppliedTemplateAcrossRegistryConflict(t *testing.T) {
	s := newWorkspaceTestScheme(t)
	ctx := context.Background()
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: ""},
	}
	tpl := &v1.WorkspaceTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: "tpl-base", Generation: 3},
		Spec: v1.WorkspaceTemplateSpec{
			Defaults: v1.WorkspaceTemplateDefaults{
				Quota: &v1.WorkspaceQuota{MaxPods: 20},
			},
		},
	}
	otherNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "conflict-ns",
			Labels: map[string]string{naming.LabelWorkspace: "other-owner"},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "ws-tpl-conflict",
			UID:        "uid-tpl-conflict",
			Generation: 1,
			Finalizers: []string{naming.FinalizerWorkspace},
		},
		Spec: v1.WorkspaceSpec{
			Namespace:   "conflict-ns",
			TemplateRef: &v1.WorkspaceTemplateRef{Name: "tpl-base"},
			Registry:    &v1.WorkspaceRegistrySpec{Enabled: new(true)},
		},
	}
	baseClient := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.Workspace{}).
		WithObjects(cfgCM, tpl, otherNS, ws).
		Build()

	// Simulate WorkspaceRegistryReconciler concurrently writing Status.Registry right before
	// handleReconcileError's first Status().Patch, triggering a 409 Conflict!
	injectedConflict := false
	cl := interceptor.NewClient(baseClient, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if subResourceName == "status" && !injectedConflict {
				injectedConflict = true
				live := &v1.Workspace{}
				if err := baseClient.Get(ctx, types.NamespacedName{Name: ws.Name}, live); err == nil {
					liveBase := live.DeepCopy()
					live.Status.Registry = &v1.WorkspaceRegistryStatus{Phase: registryPhaseReady, Project: "p1"}
					meta.SetStatusCondition(&live.Status.Conditions, metav1.Condition{
						Type: v1.ConditionRegistry, Status: metav1.ConditionTrue, Reason: reasonApplied,
					})
					_ = baseClient.Status().Patch(ctx, live, client.MergeFrom(liveBase))
				}
				return apierrors.NewConflict(v1.GroupVersion.WithResource("workspaces").GroupResource(), obj.GetName(), errors.New("concurrent registry status update"))
			}
			return c.SubResource(subResourceName).Patch(ctx, obj, patch, opts...)
		},
	})

	r := &WorkspaceReconciler{
		Client:               cl,
		APIReader:            baseClient,
		Scheme:               s,
		Config:               &platformloader.Loader{Reader: baseClient, Namespace: platform.DefaultNamespace},
		RegistryAsyncEnabled: true,
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: ws.Name}}); err != nil {
		t.Fatalf("Reconcile NamespaceConflict: %v", err)
	}
	got := &v1.Workspace{}
	if err := baseClient.Get(ctx, types.NamespacedName{Name: ws.Name}, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.AppliedTemplate == nil || got.Status.AppliedTemplate.Name != "tpl-base" {
		t.Fatalf("expected Status.AppliedTemplate preserved across 409 Conflict, got %+v", got.Status.AppliedTemplate)
	}
	if got.Status.Registry == nil || got.Status.Registry.Phase != registryPhaseReady {
		t.Fatalf("expected concurrent Status.Registry preserved, got %+v", got.Status.Registry)
	}
	if conditionReason(got.Status.Conditions, v1.ConditionReady) != reasonNamespaceConflict {
		t.Fatalf("expected ConditionReady Reason=%s, got %+v", reasonNamespaceConflict, got.Status.Conditions)
	}
}

func TestM08_AdoptMissingNamespaceFailsWithNamespaceNotFound(t *testing.T) {
	s := newWorkspaceTestScheme(t)
	ctx := context.Background()
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: ""},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "ws-adopt-missing", UID: "uid-adopt-missing", Generation: 1},
		Spec: v1.WorkspaceSpec{
			Namespace:              "missing-brownfield-ns",
			AdoptExistingNamespace: true,
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&v1.Workspace{}).WithObjects(cfgCM, ws).Build()
	r := &WorkspaceReconciler{
		Client:    cl,
		APIReader: cl,
		Scheme:    s,
		Config:    &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace},
	}
	res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: ws.Name}})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if res.RequeueAfter == 0 {
		t.Fatal("expected bounded RequeueAfter while waiting for brownfield Namespace to exist")
	}
	ns := &corev1.Namespace{}
	if err := cl.Get(ctx, types.NamespacedName{Name: "missing-brownfield-ns"}, ns); !apierrors.IsNotFound(err) {
		t.Fatalf("AdoptExistingNamespace=true must not fabricate missing Namespace, err=%v", err)
	}
	gotWS := &v1.Workspace{}
	if err := cl.Get(ctx, types.NamespacedName{Name: ws.Name}, gotWS); err != nil {
		t.Fatal(err)
	}
	if conditionReason(gotWS.Status.Conditions, v1.ConditionNamespace) != reasonNamespaceNotFound ||
		conditionReason(gotWS.Status.Conditions, v1.ConditionReady) != reasonNamespaceNotFound {
		t.Fatalf("expected NamespaceNotFound on Namespace and Ready conditions, got %+v", gotWS.Status.Conditions)
	}
}

func TestM08_CustomMetadataHashZeroWriteWithStrippedNamespaceCacheAndProtectedPrefixUpdate(t *testing.T) {
	s := newWorkspaceTestScheme(t)
	ctx := context.Background()
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: ""},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-custom-meta", UID: "uid-custom-meta", Generation: 1},
		Spec: v1.WorkspaceSpec{
			NamespaceMetadata: &v1.NamespaceMetadataSpec{
				Labels:      map[string]string{"corp.example.com/dept": "ai"},
				Annotations: map[string]string{"corp.example.com/cost-center": "cc-42"},
			},
		},
	}
	baseClient := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.Workspace{}).
		WithObjects(cfgCM, ws).
		Build()

	// Wrap Get(&corev1.Namespace{}) to apply StripNamespaceCacheTransform just like the real informer cache!
	stripNS := StripNamespaceCacheTransform()
	strippedClient := interceptor.NewClient(baseClient, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if nsObj, ok := obj.(*corev1.Namespace); ok {
				_, _ = stripNS(nsObj)
			}
			return nil
		},
	})
	cc := &countingClient{Client: strippedClient}
	loader := &platformloader.Loader{Reader: baseClient, Namespace: platform.DefaultNamespace}
	r := &WorkspaceReconciler{
		Client:          cc,
		APIReader:       baseClient,
		Scheme:          s,
		Config:          loader,
		NetworkDisabled: true,
		QuotaDisabled:   true,
		QueueDisabled:   true,
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: ws.Name}}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile 1: %v", err)
	}

	rawNS := &corev1.Namespace{}
	if err := baseClient.Get(ctx, types.NamespacedName{Name: "team-custom-meta"}, rawNS); err != nil {
		t.Fatal(err)
	}
	if rawNS.Annotations["corp.example.com/cost-center"] != "cc-42" ||
		rawNS.Annotations[annotationCustomMetadataHash] == "" {
		t.Fatalf("expected custom annotation and %s stamped, got %v", annotationCustomMetadataHash, rawNS.Annotations)
	}

	// Simulate controller restart (fresh WorkspaceReconciler with empty syncState) against stripped Namespace cache:
	// MUST perform 0 SSA applies!
	cc.resetCounts()
	rRestarted := &WorkspaceReconciler{
		Client:          cc,
		APIReader:       baseClient,
		Scheme:          s,
		Config:          loader,
		NetworkDisabled: true,
		QuotaDisabled:   true,
		QueueDisabled:   true,
	}
	if _, err := rRestarted.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile after restart: %v", err)
	}
	if cc.applies.Load() != 0 {
		t.Fatalf("expected 0 SSA applies on restart with StripNamespaceCacheTransform, got %d", cc.applies.Load())
	}

	// Now add corp.example.com/ to security.protectedMetadataPrefixes WITHOUT bumping ws.Generation:
	// custom-metadata-hash changes to empty, triggering an SSA apply!
	cfgCM.Data[platform.ConfigKey] = "security:\n  protectedMetadataPrefixes:\n    - corp.example.com/\n"
	if err := baseClient.Update(ctx, cfgCM); err != nil {
		t.Fatal(err)
	}
	loader.Invalidate()
	cc.resetCounts()
	if _, err := rRestarted.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile after protectedMetadataPrefixes update: %v", err)
	}
	if cc.applies.Load() == 0 {
		t.Fatal("expected SSA apply when protectedMetadataPrefixes filters out custom metadata")
	}
}

func TestM08_PruneEmptyAutoManagedResourcePoolsHonorsPreserveAndCustomizations(t *testing.T) {
	s := newControllerTestScheme(t)
	ctx := context.Background()

	flappingNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "node-5090-flap",
			Labels: map[string]string{naming.LabelGPUProduct: "NVIDIA-GeForce-RTX-5090"},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("64"),
				corev1.ResourceMemory: resource.MustParse("256Gi"),
			},
		},
	}
	emptyPrunablePool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "elastic-a100",
			Annotations: map[string]string{naming.AnnotationAutoManaged: valueTrue},
		},
		Spec: v1.ResourcePoolSpec{GPUModel: "a100"},
	}
	preservedFlapPool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "elastic-5090",
			Annotations: map[string]string{naming.AnnotationAutoManaged: valueTrue},
		},
		Spec: v1.ResourcePoolSpec{GPUModel: "5090"},
	}
	hotSpare := int32(1)
	customizedAutoPool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "elastic-h800",
			Annotations: map[string]string{naming.AnnotationAutoManaged: valueTrue},
		},
		Spec: v1.ResourcePoolSpec{GPUModel: "h800", HotSpareNodes: &hotSpare},
	}
	manualEmptyPool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "manual-vip"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "h100"},
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(flappingNode, emptyPrunablePool, preservedFlapPool, customizedAutoPool, manualEmptyPool).
		Build()
	cfg, _ := platform.Parse(nil)
	if err := reconcileHardwareInstanceTypes(ctx, cl, cfg.InstanceTypes, cfg.GPU); err != nil {
		t.Fatalf("reconcileHardwareInstanceTypes: %v", err)
	}

	var got v1.ResourcePool
	if err := cl.Get(ctx, client.ObjectKey{Name: "elastic-a100"}, &got); !apierrors.IsNotFound(err) {
		t.Fatalf("expected empty auto-managed elastic-a100 pruned, err=%v", err)
	}
	for _, keep := range []string{"elastic-5090", "elastic-h800", "manual-vip"} {
		if err := cl.Get(ctx, client.ObjectKey{Name: keep}, &got); err != nil {
			t.Fatalf("expected ResourcePool %s preserved, got %v", keep, err)
		}
	}
}

func TestM09_SyncHarborProjectPoliciesSetsClearAutoScanOnRemoval(t *testing.T) {
	fh := newFakeHarborProvider(nil)
	rec := &WorkspaceRegistryReconciler{Harbor: fh}
	autoTrue := true
	proj := &harbor.Project{
		ProjectID:   11,
		Name:        "team-reg",
		HasMetadata: true,
		AutoScan:    &autoTrue,
	}
	wsWithAutoScan := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-reg"},
		Spec: v1.WorkspaceSpec{
			Registry: &v1.WorkspaceRegistrySpec{
				Enabled:  new(true),
				AutoScan: new(true),
			},
		},
	}
	oldHash := computeRegistryPolicyHash(wsWithAutoScan.Spec.Registry)

	wsCleared := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-reg"},
		Spec: v1.WorkspaceSpec{
			Registry: &v1.WorkspaceRegistrySpec{
				Enabled: new(true),
			},
		},
	}
	newHash := computeRegistryPolicyHash(wsCleared.Spec.Registry)
	if err := rec.syncHarborProjectPolicies(context.Background(), wsCleared, proj, newHash, oldHash, false); err != nil {
		t.Fatalf("syncHarborProjectPolicies: %v", err)
	}
	pol, ok := fh.syncedPolicies["team-reg"]
	if !ok || !pol.ClearAutoScan || pol.AutoScan != nil {
		t.Fatalf("expected ClearAutoScan=true and AutoScan=nil synced to Harbor, got ok=%v pol=%+v", ok, pol)
	}
}

func TestL01_L02_NumericWorkloadGPUQuantitiesClampingMetricsAndRetainedReferenceGrant(t *testing.T) {
	// 1. extractWorkloadGPUUsage parses int64, int, float64, json.Number, and string GPU quantities.
	wl := &unstructured.Unstructured{
		Object: map[string]any{
			"spec": map[string]any{"queueName": naming.ReservedQueueName},
			"status": map[string]any{
				"admission": map[string]any{
					"podSetAssignments": []any{
						map[string]any{
							"flavors": map[string]any{
								"nvidia.com/gpu": "h800-rdma",
								"amd.com/gpu":    "mi300x",
								"custom.io/xpu":  "xpu",
							},
							"resourceUsage": map[string]any{
								"nvidia.com/gpu": int64(4),
								"amd.com/gpu":    json.Number("2"),
								"custom.io/xpu":  float64(8),
							},
						},
					},
				},
			},
		},
	}
	usage := extractWorkloadGPUUsage(wl, []string{"custom.io/xpu"})
	if usage[metrics.GPUUsageKey{Family: "h800-rdma", QueueClass: naming.QueueClassReserved}] != 4 ||
		usage[metrics.GPUUsageKey{Family: "mi300x", QueueClass: naming.QueueClassReserved}] != 2 ||
		usage[metrics.GPUUsageKey{Family: "xpu", QueueClass: naming.QueueClassReserved}] != 8 {
		t.Fatalf("unexpected numeric workload GPU usage: %+v", usage)
	}

	// 2. SummarizeNode clamps UsedGPUs and ReclaimableGPUs to [0, math.MaxInt32].
	if clampInt64ToNonNegativeInt32(-5) != 0 || clampInt64ToNonNegativeInt32(int64(math.MaxInt32)+100) != math.MaxInt32 {
		t.Fatal("clampInt64ToNonNegativeInt32 failed bounds check")
	}
	store := NewNodeAccountingStore()
	nb := &store.nodeBuckets[nodeBucketIdx("node-overflow")]
	nb.byNode["node-overflow"] = NodeAccounting{
		UsedGPUs:        int64(math.MaxInt32) + 50,
		ReclaimableGPUs: -3,
	}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-overflow"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{instancetype.ResourceGPU: resource.MustParse("8")},
		},
	}
	stats, _ := store.SummarizeNode(node)
	if stats.AllocGPU < 0 || stats.ReclaimGPU != 0 {
		t.Fatalf("expected non-negative clamped GPU stats, got %+v", stats)
	}

	// 3. Reconcile NotFound when syncState has no recorded namespace does NOT wipe unrelated namespace queue metrics!
	s := newWorkspaceTestScheme(t)
	s.AddKnownTypeWithName(gateway.ReferenceGrantGVK, &unstructured.Unstructured{})
	ctx := context.Background()
	metrics.ObserveNamespaceQueue("shared-ns", true, false, nil)
	metrics.ObserveWorkspace("shared-ns", true, nil)
	defer metrics.DeleteNamespaceQueue("shared-ns")
	defer metrics.DeleteWorkspace("shared-ns")

	hasNamespaceQueueMetric := func(ns string) bool {
		mfs, err := crmetrics.Registry.Gather()
		if err != nil {
			t.Fatalf("gather metrics: %v", err)
		}
		for _, mf := range mfs {
			for _, m := range mf.GetMetric() {
				for _, lp := range m.GetLabel() {
					if lp.GetName() == "namespace" && lp.GetValue() == ns {
						return true
					}
				}
			}
		}
		return false
	}
	if !hasNamespaceQueueMetric("shared-ns") {
		t.Fatal("expected ObserveNamespaceQueue to register metric for shared-ns")
	}

	cl := fake.NewClientBuilder().WithScheme(s).Build()
	r := &WorkspaceReconciler{Client: cl, APIReader: cl, Scheme: s}
	// Workspace named "shared-ns" was never in syncState (e.g. deleted rejected Workspace while another Workspace owns Namespace "shared-ns").
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "shared-ns"}}); err != nil {
		t.Fatalf("Reconcile NotFound: %v", err)
	}
	if !hasNamespaceQueueMetric("shared-ns") {
		t.Fatal("NotFound Reconcile without syncState wiped active namespace queue metric for shared-ns")
	}
	if _, wsFound := gatherControllerMetric(t, "workspace_ready", map[string]string{"workspace": "shared-ns"}); wsFound {
		t.Fatal("expected workspace-keyed metric for shared-ns deleted on NotFound")
	}

	// 4. finalizeRetainedWorkspace deletes managed ReferenceGrant so retained deleted Workspaces reject Gateway routing.
	retainedNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-retained-gw",
			Labels: map[string]string{naming.LabelManagedBy: naming.ManagedBy, naming.LabelWorkspace: "team-retained-gw"},
		},
	}
	rg := &unstructured.Unstructured{}
	rg.SetGroupVersionKind(gateway.ReferenceGrantGVK)
	rg.SetNamespace("team-retained-gw")
	rg.SetName(referenceGrantName)
	rg.SetLabels(map[string]string{naming.LabelManagedBy: naming.ManagedBy})

	now := metav1.Now()
	delWS := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "team-retained-gw",
			DeletionTimestamp: &now,
			Finalizers:        []string{naming.FinalizerWorkspace},
		},
		Spec: v1.WorkspaceSpec{DeletionPolicy: v1.DeletionRetain},
	}
	cfgGW := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: "integrations:\n  gatewayAPI: true\ngateway:\n  enabled: true\n  namespace: envoy-gateway-system\n",
		},
	}
	clRetain := fake.NewClientBuilder().WithScheme(s).WithObjects(cfgGW, retainedNS, rg, delWS).Build()
	rRetain := &WorkspaceReconciler{
		Client:    clRetain,
		APIReader: clRetain,
		Scheme:    s,
		Config:    &platformloader.Loader{Reader: clRetain, Namespace: platform.DefaultNamespace},
		OptionalAPIServed: func(gvk schema.GroupVersionKind) bool {
			return gvk == gateway.ReferenceGrantGVK
		},
	}
	if _, err := rRetain.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-retained-gw"}}); err != nil {
		t.Fatalf("Reconcile retained deletion: %v", err)
	}
	checkRG := &unstructured.Unstructured{}
	checkRG.SetGroupVersionKind(gateway.ReferenceGrantGVK)
	if err := clRetain.Get(ctx, types.NamespacedName{Namespace: "team-retained-gw", Name: referenceGrantName}, checkRG); !apierrors.IsNotFound(err) {
		t.Fatalf("expected managed ReferenceGrant deleted on retained Workspace finalization, err=%v", err)
	}
	checkWS := &v1.Workspace{}
	if err := clRetain.Get(ctx, types.NamespacedName{Name: "team-retained-gw"}, checkWS); err == nil &&
		controllerutil.ContainsFinalizer(checkWS, naming.FinalizerWorkspace) {
		t.Fatal("expected Workspace finalizer removed after retained finalization")
	}
}
