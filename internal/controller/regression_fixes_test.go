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
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/capacity"
	"github.com/scclabs/workspace/internal/integration/cilium"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func newCiliumTestRESTMapper(withCilium bool) meta.RESTMapper {
	m := meta.NewDefaultRESTMapper([]schema.GroupVersion{
		corev1.SchemeGroupVersion,
		networkingv1.SchemeGroupVersion,
		v1.GroupVersion,
		kueue.GroupVersion,
		cilium.NetworkPolicyGVK.GroupVersion(),
	})
	m.Add(corev1.SchemeGroupVersion.WithKind("Namespace"), meta.RESTScopeRoot)
	m.Add(networkingv1.SchemeGroupVersion.WithKind("NetworkPolicy"), meta.RESTScopeNamespace)
	m.Add(v1.GroupVersion.WithKind("Workspace"), meta.RESTScopeRoot)
	m.Add(kueue.ResourceFlavorGVK, meta.RESTScopeRoot)
	m.Add(kueue.CohortGVK, meta.RESTScopeRoot)
	m.Add(kueue.ClusterQueueGVK, meta.RESTScopeRoot)
	m.Add(kueue.LocalQueueGVK, meta.RESTScopeNamespace)
	if withCilium {
		m.Add(cilium.NetworkPolicyGVK, meta.RESTScopeNamespace)
	}
	return m
}

func newUpsertNetworkPolicyInterceptor() interceptor.Funcs {
	return interceptor.Funcs{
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
}

// B1: WorkspaceTemplate materialization onto persisted Workspace.spec, defaultDeletionProtection,
// and error+requeue when template is missing until template appears.
func TestB1TemplateMaterializationAndMissingTemplateRetry(t *testing.T) {
	s := newWorkspaceTestScheme(t)
	ctx := context.Background()

	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{platform.ConfigKey: `
lifecycle:
  defaultDeletionProtection: true
`},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-tpl", UID: types.UID("uid-tpl"), Generation: 1},
		Spec: v1.WorkspaceSpec{
			TemplateRef: &v1.WorkspaceTemplateRef{Name: "tier-gold"},
		},
	}
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.Workspace{}).
		WithObjects(cfgCM, ws).
		WithInterceptorFuncs(newUpsertNetworkPolicyInterceptor()).
		Build()

	r := &WorkspaceReconciler{
		Client:    cl,
		APIReader: cl,
		Scheme:    s,
		Config:    &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace},
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-tpl"}}

	// Missing template must return an error (requeue) and NOT advance ObservedGeneration (B7).
	if _, err := r.Reconcile(ctx, req); err == nil {
		t.Fatal("expected error when WorkspaceTemplate is missing")
	}
	got := &v1.Workspace{}
	if err := cl.Get(ctx, req.NamespacedName, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.ObservedGeneration != 0 {
		t.Fatalf("expected ObservedGeneration=0 on template-not-found failure, got %d", got.Status.ObservedGeneration)
	}
	if cond := meta.FindStatusCondition(got.Status.Conditions, naming.ConditionTemplateResolved); cond == nil || cond.Status != metav1.ConditionFalse {
		t.Fatalf("expected ConditionTemplateResolved=False, got %+v", cond)
	}

	// Create the template; next reconcile materializes defaults + defaultDeletionProtection onto Workspace.spec.
	tpl := &v1.WorkspaceTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: "tier-gold", Generation: 3},
		Spec: v1.WorkspaceTemplateSpec{
			Defaults: v1.WorkspaceTemplateDefaults{
				Quota: &v1.WorkspaceQuota{MaxPods: 42},
			},
		},
	}
	if err := cl.Create(ctx, tpl); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile after template creation: %v", err)
	}
	if err := cl.Get(ctx, req.NamespacedName, got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[naming.AnnotationTemplateApplied] != "tier-gold@3" {
		t.Fatalf("template-applied annotation = %q, want tier-gold@3", got.Annotations[naming.AnnotationTemplateApplied])
	}
	if got.Spec.Quota == nil || got.Spec.Quota.MaxPods != 42 {
		t.Fatalf("expected materialized quota.maxPods=42 on persisted Workspace.spec, got %+v", got.Spec.Quota)
	}
	if got.Spec.DeletionProtection == nil || !*got.Spec.DeletionProtection {
		t.Fatalf("expected platform lifecycle.defaultDeletionProtection materialized to true, got %v", got.Spec.DeletionProtection)
	}
	if got.Status.ObservedGeneration != got.Generation {
		t.Fatalf("expected ObservedGeneration=%d after success, got %d", got.Generation, got.Status.ObservedGeneration)
	}
}

// S2 + B7: Namespace labels decouple webhook-mutate from queue-managed, and toggling features
// removes stale conditional labels and preserves ObservedGeneration on failure.
func TestS2AndB7NamespaceLabelsAndObservedGeneration(t *testing.T) {
	s := newWorkspaceTestScheme(t)
	ctx := context.Background()

	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: ""},
	}
	// Workspace without spec.compute still gets webhook-mutate=true (enforceSecurityPolicy defaults true),
	// but must NOT get queue-managed or kueue-managed.
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-nocompute", UID: types.UID("uid-nc"), Generation: 1},
		Spec:       v1.WorkspaceSpec{},
	}
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.Workspace{}).
		WithObjects(cfgCM, ws).
		WithInterceptorFuncs(newUpsertNetworkPolicyInterceptor()).
		Build()

	r := &WorkspaceReconciler{
		Client:    cl,
		APIReader: cl,
		Scheme:    s,
		Config:    &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace},
		Kueue:     true,
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-nocompute"}}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile 1: %v", err)
	}
	ns := &corev1.Namespace{}
	if err := cl.Get(ctx, types.NamespacedName{Name: "team-nocompute"}, ns); err != nil {
		t.Fatal(err)
	}
	if ns.Labels[naming.LabelWebhookMutate] != "true" {
		t.Fatalf("expected webhook-mutate=true even when spec.compute is nil, got %+v", ns.Labels)
	}
	if ns.Labels[naming.LabelQueueManaged] != "" || ns.Labels[naming.LabelKueueManaged] != "" {
		t.Fatalf("expected queue-managed/kueue-managed unset when spec.compute is nil, got %+v", ns.Labels)
	}

	// Toggle enforceSecurityPolicy=false and syncSharedResources=false: stale labels must be removed!
	gotWS := &v1.Workspace{}
	if err := cl.Get(ctx, req.NamespacedName, gotWS); err != nil {
		t.Fatal(err)
	}
	f := false
	gotWS.Spec.EnforceSecurityPolicy = &f
	gotWS.Spec.SyncSharedResources = &f
	gotWS.Generation = 2
	if err := cl.Update(ctx, gotWS); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile 2: %v", err)
	}
	if err := cl.Get(ctx, types.NamespacedName{Name: "team-nocompute"}, ns); err != nil {
		t.Fatal(err)
	}
	for _, removed := range []string{naming.LabelWebhookMutate, naming.LabelSecurityPolicy, naming.LabelSyncShared} {
		if ns.Labels[removed] != "" {
			t.Fatalf("expected toggled-off label %s removed, got %+v", removed, ns.Labels)
		}
	}
}

// S8 + S13: Cilium engine auto deletes overlapping native NetworkPolicy, always denies
// DefaultDeniedNodePorts on host/remote-node/kube-apiserver, honors globalIngressAllowNamespaces,
// and strips reserved namespaces from tenant egressAllowNamespaces/ingressAllowNamespaces.
func TestS8AndS13NetworkEngineAndReservedFiltering(t *testing.T) {
	s := newControllerTestScheme(t)
	ctx := context.Background()

	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{platform.ConfigKey: `
network:
  engine: auto
  globalIngressAllowNamespaces: [platform-ingress]
  reservedNamespaces: [secret-ops]
security:
  exemptNamespaceSuffixes: ["-build"]
`},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-net", UID: types.UID("uid-net"), Generation: 1},
		Spec: v1.WorkspaceSpec{
			Network: &v1.WorkspaceNetworkSpec{
				EgressMode:             v1.EgressModeAllowAll,
				EgressAllowNamespaces:  []string{"kube-system", "workspace-system", "secret-ops", "foo-build", "team-peer"},
				IngressAllowNamespaces: []string{"kube-system", "workspace-accounts", "team-peer"},
			},
		},
	}
	// Seed a legacy native NetworkPolicy to prove engine=auto deletes it when Cilium is installed.
	staleNP := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.NamespaceNetworkPolicyName,
			Namespace: "team-net",
			Labels:    map[string]string{naming.LabelManagedBy: naming.ManagedBy},
		},
	}
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.Workspace{}).
		WithObjects(cfgCM, ws, staleNP).
		WithInterceptorFuncs(newUpsertNetworkPolicyInterceptor()).
		Build()

	r := &WorkspaceReconciler{
		Client:     cl,
		APIReader:  cl,
		Scheme:     s,
		RESTMapper: newCiliumTestRESTMapper(true),
		Config:     &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace},
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-net"}}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	// Native NetworkPolicy must be deleted under auto+Cilium to prevent 0.0.0.0/0 union bypass.
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "team-net", Name: naming.NamespaceNetworkPolicyName}, &networkingv1.NetworkPolicy{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected native NetworkPolicy deleted under auto+Cilium, got err=%v", err)
	}

	// CiliumNetworkPolicy must exist with ingress, egressDeny node ports, and filtered namespaces.
	cnp := &unstructured.Unstructured{}
	cnp.SetGroupVersionKind(cilium.NetworkPolicyGVK)
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "team-net", Name: naming.NamespaceCiliumNetworkPolicyName}, cnp); err != nil {
		t.Fatalf("expected CiliumNetworkPolicy: %v", err)
	}
	rawCNP, _ := json.Marshal(cnp.Object)
	text := string(rawCNP)
	for _, forbidden := range []string{"workspace-system", "workspace-accounts", "secret-ops", "foo-build"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("CiliumNetworkPolicy leaked reserved namespace %q: %s", forbidden, text)
		}
	}
	for _, required := range []string{"team-peer", "platform-ingress", "remote-node", "kube-apiserver", "10250", "2379"} {
		if !strings.Contains(text, required) {
			t.Fatalf("CiliumNetworkPolicy missing expected token %q: %s", required, text)
		}
	}
	// Verify kube-system is NOT allowed in ingress (and only appears in port-53 DNS egress).
	ingressSlice, found, _ := unstructured.NestedSlice(cnp.Object, "spec", "ingress")
	if !found {
		t.Fatalf("expected CiliumNetworkPolicy to enforce ingress rules in pure Cilium mode: %s", text)
	}
	rawIngress, _ := json.Marshal(ingressSlice)
	if strings.Contains(string(rawIngress), "kube-system") {
		t.Fatalf("CiliumNetworkPolicy ingress leaked kube-system: %s", string(rawIngress))
	}
	egressSlice, _, _ := unstructured.NestedSlice(cnp.Object, "spec", "egress")
	for _, ruleRaw := range egressSlice {
		rule, _ := ruleRaw.(map[string]any)
		if _, hasPorts := rule["toPorts"]; hasPorts {
			continue // DNS port-53 rule legitimately targets DNSNamespace (kube-system)
		}
		rawRule, _ := json.Marshal(rule)
		if strings.Contains(string(rawRule), "kube-system") {
			t.Fatalf("CiliumNetworkPolicy unrestricted egress leaked kube-system: %s", string(rawRule))
		}
	}
}

// B3 + R2: Unified shard key, no shared ClusterQueue writes from WorkspaceReconciler,
// HardwareCatalogSyncReconciler cold-start warmup, and server-side shard selector on non-zero shards.
func TestB3AndR2HorizontalSharding(t *testing.T) {
	// 1. Unified shard key: custom Namespace name with LabelWorkspace hashes by Workspace name.
	nsObj := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "custom-ns-xyz",
			Labels: map[string]string{naming.LabelWorkspace: "team-alpha"},
		},
	}
	if got := NamespaceShardKey(nsObj); got != "team-alpha" {
		t.Fatalf("NamespaceShardKey = %q, want team-alpha", got)
	}
	standaloneNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "standalone-sync"}}
	if got := NamespaceShardKey(standaloneNS); got != "standalone-sync" {
		t.Fatalf("standalone NamespaceShardKey = %q, want standalone-sync", got)
	}

	// 2. BuildManagerCacheOptionsForMode attaches server-side shard selector on non-zero shards only.
	all, _ := ParseControllers(DefaultControllersCSV(), false, true)
	optsShard1 := BuildManagerCacheOptionsForMode(ManagerCacheOptionsInput{
		Mode:               ModeAll,
		EnabledControllers: all,
		EnableKueue:        true,
		PlatformNamespace:  "workspace-system",
		ManagersNamespace:  "workspace-managers",
		AccountsNamespace:  naming.AccountsNamespace,
		ShardID:            1,
		ShardCount:         4,
	})
	foundWSOpt := false
	for obj, bo := range optsShard1.ByObject {
		if _, ok := obj.(*v1.Workspace); ok {
			foundWSOpt = true
			if bo.Label == nil || bo.Label.String() != naming.LabelShard+"=1" {
				t.Fatalf("expected Workspace shard=1 selector on non-zero shard, got %+v", bo)
			}
		}
	}
	if !foundWSOpt {
		t.Fatal("expected Workspace ByObject entry on non-zero shard")
	}
	optsShard0 := BuildManagerCacheOptionsForMode(ManagerCacheOptionsInput{
		Mode:               ModeAll,
		EnabledControllers: all,
		EnableKueue:        true,
		PlatformNamespace:  "workspace-system",
		ManagersNamespace:  "workspace-managers",
		AccountsNamespace:  naming.AccountsNamespace,
		ShardID:            0,
		ShardCount:         4,
	})
	for obj := range optsShard0.ByObject {
		if _, ok := obj.(*v1.Workspace); ok {
			t.Fatal("Shard 0 must watch all Workspaces without shard selector")
		}
	}

	// 3. WorkspaceReconciler must NEVER write global shared ClusterQueues (B3).
	s := newControllerTestScheme(t)
	ctx := context.Background()
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: ""},
	}
	node := readyTestH800Node("h800-1")
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-shared-only", UID: types.UID("uid-sh"), Generation: 1},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				OnDemand: &v1.WorkspaceElasticQueueSpec{Enabled: new(true)},
			},
		},
	}
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.Workspace{}).
		WithObjects(cfgCM, node, ws).
		WithInterceptorFuncs(newUpsertNetworkPolicyInterceptor()).
		Build()

	shardID := ShardOrdinal(ws.Name, 4)
	r := &WorkspaceReconciler{
		Client:              cl,
		APIReader:           cl,
		Scheme:              s,
		RESTMapper:          newKueueTestRESTMapper(false),
		Config:              &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace},
		Kueue:               true,
		ResourcePoolEnabled: true,
		ShardID:             shardID,
		ShardCount:          4,
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: ws.Name}}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	sharedCQ := &unstructured.Unstructured{}
	sharedCQ.SetGroupVersionKind(kueue.ClusterQueueGVK)
	sharedName := naming.SharedClusterQueue(naming.RootCohort, naming.OndemandQueueName)
	if err := cl.Get(ctx, client.ObjectKey{Name: sharedName}, sharedCQ); !apierrors.IsNotFound(err) {
		t.Fatalf("WorkspaceReconciler must not create global shared ClusterQueue %s, got err=%v", sharedName, err)
	}
	// Workspace and LocalQueue must carry LabelShard.
	gotWS := &v1.Workspace{}
	if err := cl.Get(ctx, types.NamespacedName{Name: ws.Name}, gotWS); err != nil {
		t.Fatal(err)
	}
	wantShard := ShardLabelValue(ws.Name, 4)
	if gotWS.Labels[naming.LabelShard] != wantShard {
		t.Fatalf("Workspace shard label = %q, want %q", gotWS.Labels[naming.LabelShard], wantShard)
	}

	// 4. HardwareCatalogSyncReconciler populates Catalog from ConfigMap/workspace-hardware-catalog.
	cat := NewClusterHardwareCatalog()
	pubClient := fake.NewClientBuilder().WithScheme(s).Build()
	srcCat := NewClusterHardwareCatalog()
	srcCat.Update(capacity.ClusterCapacityResult{Phase: "Ready", InvariantHeld: true}, nil, nil, nil)
	if err := publishHardwareCatalogConfigMap(ctx, pubClient, platform.Namespace(), srcCat.Load()); err != nil {
		t.Fatalf("publishHardwareCatalogConfigMap: %v", err)
	}
	syncR := &HardwareCatalogSyncReconciler{Client: pubClient, Catalog: cat}
	if _, err := syncR.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: naming.RootCohort}}); err != nil {
		t.Fatalf("HardwareCatalogSyncReconciler.Reconcile: %v", err)
	}
	if cat.Load() == nil {
		t.Fatal("expected Catalog.Load() non-nil after ConfigMap warmup")
	}
}

// B8: applyLocalQueue returns requeue=true (Progressing) instead of error when an old
// LocalQueue is still terminating behind Kueue's resource-in-use finalizer.
func TestB8ApplyLocalQueueAsyncFinalizerRequeue(t *testing.T) {
	s := newControllerTestScheme(t)
	ctx := context.Background()
	now := metav1.Now()
	existing := kueue.LocalQueueWithOptions(kueue.LocalQueueOptions{
		Namespace:    "team-a",
		Name:         naming.OndemandQueueName,
		ClusterQueue: "old-cq",
	})
	existing.SetFinalizers([]string{"kueue.x-k8s.io/resource-in-use"})
	existing.SetDeletionTimestamp(&now)

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(existing).Build()
	desired := kueue.LocalQueueWithOptions(kueue.LocalQueueOptions{
		Namespace:    "team-a",
		Name:         naming.OndemandQueueName,
		ClusterQueue: "new-cq",
	})
	requeue, err := applyLocalQueue(ctx, cl, desired)
	if err != nil {
		t.Fatalf("expected nil error during async LocalQueue deletion, got %v", err)
	}
	if !requeue {
		t.Fatal("expected requeue=true while terminating LocalQueue waits on finalizer")
	}
}

// B9: Node taint patches carry resourceVersion optimistic lock so concurrent updates fail cleanly.
func TestB9NodeTaintPatchOptimisticLock(t *testing.T) {
	s := newControllerTestScheme(t)
	ctx := context.Background()
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "gpu-node-1",
			ResourceVersion: "10",
			Annotations: map[string]string{
				naming.AnnotationManagedPoolTaints: `{"pool-a":[{"key":"dedicated","value":"a","effect":"NoSchedule"}]}`,
			},
		},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{Key: "dedicated", Value: "a", Effect: corev1.TaintEffectNoSchedule}},
		},
	}

	var sawResourceVersion bool
	checkPatch := interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			data, err := patch.Data(obj)
			if err != nil {
				return err
			}
			if strings.Contains(string(data), `"resourceVersion":"10"`) {
				sawResourceVersion = true
			}
			return nil
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(node).WithInterceptorFuncs(checkPatch).Build()

	// 1. Raw-patch path when clearing only AnnotationManagedPoolTaints.
	orig := node.DeepCopy()
	mod := node.DeepCopy()
	delete(mod.Annotations, naming.AnnotationManagedPoolTaints)
	mod.Spec.Taints = nil
	if err := patchNodePoolMetadata(ctx, cl, orig, mod); err != nil {
		t.Fatalf("patchNodePoolMetadata: %v", err)
	}
	if !sawResourceVersion {
		t.Fatal("expected resourceVersion optimistic lock in raw node taint patch")
	}

	// 2. stripTaintKeyFromNode path (must not mutate caller's shared cache Node in place).
	sawResourceVersion = false
	rp := &ResourcePoolReconciler{Client: cl}
	nodeSnap := node.DeepCopy()
	if _, err := rp.stripTaintKeyFromNode(ctx, nodeSnap, "dedicated"); err != nil {
		t.Fatalf("stripTaintKeyFromNode: %v", err)
	}
	if !instancetype.NodeHasTaintKey(nodeSnap, "dedicated") {
		t.Fatal("stripTaintKeyFromNode must not mutate the input shared informer cache Node in place (BUG-05)")
	}
	if !sawResourceVersion {
		t.Fatal("expected resourceVersion optimistic lock in stripTaintKeyFromNode patch")
	}
}

// B10: effectivePoolHealthCheck propagates Reason from platform config.
func TestB10EffectivePoolHealthCheckPropagatesReason(t *testing.T) {
	cfg := &platform.Config{
		ResourcePool: platform.ResourcePoolConfig{
			UnhealthyNodeConditions: []platform.NodeConditionMatcher{
				{Type: "GpuXidError", Status: "True", Reason: "Xid79FallenOffBus"},
			},
		},
	}
	hc := effectivePoolHealthCheck(nil, cfg)
	if hc == nil || len(hc.UnhealthyNodeConditions) != 1 || hc.UnhealthyNodeConditions[0].Reason != "Xid79FallenOffBus" {
		t.Fatalf("expected Reason propagated into effectivePoolHealthCheck, got %+v", hc)
	}
}

// B11: Reversible freeze/unfreeze on Workspace expiry and pinned targetNamespace.
func TestB11FreezeUnfreezeAndPinnedNamespace(t *testing.T) {
	// 1. Pinned targetNamespace ignores namespacePrefix changes once Status.Namespace is bound.
	wsPinned := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-pin"},
		Status:     v1.WorkspaceStatus{Namespace: "old-prefix-team-pin"},
	}
	if got := targetNamespace(wsPinned, &platform.Config{NamespacePrefix: "new-prefix-"}); got != "old-prefix-team-pin" {
		t.Fatalf("targetNamespace = %q, want pinned old-prefix-team-pin", got)
	}

	// 2. Reversible freeze and restore on RoleBinding + Tier 2 SA.
	s := newWorkspaceTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	past := metav1.NewTime(now.Add(-time.Hour))
	future := metav1.NewTime(now.Add(24 * time.Hour))

	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: ""},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-freeze", UID: types.UID("uid-fr"), Generation: 1},
		Spec: v1.WorkspaceSpec{
			ExpiresAt: &past,
			Lifecycle: &v1.WorkspaceLifecycleSpec{FreezeAccessOnExpiry: new(true)},
		},
	}
	sa := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wsa-team-freeze-alice",
			Namespace: naming.AccountsNamespace,
			Labels: map[string]string{
				naming.LabelManagedBy:    naming.ManagedBy,
				naming.LabelIdentityTier: naming.IdentityTierTenant,
				naming.LabelWorkspace:    "team-freeze",
			},
		},
	}
	rb := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wsa-team-freeze-alice-binding",
			Namespace: "team-freeze",
			Labels:    map[string]string{naming.LabelManagedBy: naming.ManagedBy},
		},
		RoleRef: rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: naming.ClusterRoleWorkspaceEdit},
		Subjects: []rbacv1.Subject{
			{Kind: rbacv1.ServiceAccountKind, Name: sa.Name, Namespace: naming.AccountsNamespace},
		},
	}
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.Workspace{}).
		WithObjects(cfgCM, ws, sa, rb).
		WithInterceptorFuncs(newUpsertNetworkPolicyInterceptor()).
		Build()

	r := &WorkspaceReconciler{
		Client:    cl,
		APIReader: cl,
		Scheme:    s,
		Config:    &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace},
		Now:       func() time.Time { return now },
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-freeze"}}

	// Expired -> freeze (must NOT delete RoleBinding; clears Subjects and saves backup).
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile freeze: %v", err)
	}
	gotRB := &rbacv1.RoleBinding{}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "team-freeze", Name: rb.Name}, gotRB); err != nil {
		t.Fatalf("expected frozen RoleBinding preserved, got err=%v", err)
	}
	if gotRB.Annotations[naming.AnnotationAccessFrozen] != valueTrue || len(gotRB.Subjects) != 0 || gotRB.Annotations[naming.AnnotationFrozenRoleRef] == "" {
		t.Fatalf("unexpected frozen RoleBinding state: anns=%v subjects=%v", gotRB.Annotations, gotRB.Subjects)
	}
	gotSA := &corev1.ServiceAccount{}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: sa.Name}, gotSA); err != nil {
		t.Fatal(err)
	}
	if gotSA.Annotations[naming.AnnotationAccessFrozen] != valueTrue {
		t.Fatalf("expected Tier 2 SA marked frozen, got anns=%v", gotSA.Annotations)
	}

	// Extend expiresAt into future -> RoleBinding subjects and SA annotation restored cleanly!
	gotWS := &v1.Workspace{}
	if err := cl.Get(ctx, req.NamespacedName, gotWS); err != nil {
		t.Fatal(err)
	}
	gotWS.Spec.ExpiresAt = &future
	gotWS.Generation = 2
	if err := cl.Update(ctx, gotWS); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile restore: %v", err)
	}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "team-freeze", Name: rb.Name}, gotRB); err != nil {
		t.Fatal(err)
	}
	if gotRB.Annotations[naming.AnnotationAccessFrozen] != "" || gotRB.Annotations[naming.AnnotationFrozenRoleRef] != "" {
		t.Fatalf("expected freeze annotations cleared after restore, got %v", gotRB.Annotations)
	}
	if len(gotRB.Subjects) != 1 || gotRB.Subjects[0].Name != sa.Name {
		t.Fatalf("expected RoleBinding subjects restored, got %+v", gotRB.Subjects)
	}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: sa.Name}, gotSA); err != nil {
		t.Fatal(err)
	}
	if gotSA.Annotations[naming.AnnotationAccessFrozen] != "" {
		t.Fatalf("expected Tier 2 SA freeze annotation cleared, got %v", gotSA.Annotations)
	}
}

// B12 + P3 + R1: Multi-preemption Workload accounting tracks distinct sessions without
// zero-timestamp dedup collision, dedupRing evicts in O(1), and StripKueueWorkloadTransform
// strips spec.podSets while preserving accounting fields.
func TestB12AndP3WorkloadAccountingPreemptionAndTransform(t *testing.T) {
	s := newControllerTestScheme(t)
	ctx := context.Background()
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-preempt", Labels: map[string]string{naming.LabelWorkspace: "team-preempt"}},
	}

	t1 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(30 * time.Second)
	t3 := t1.Add(60 * time.Second)
	t4 := t1.Add(90 * time.Second)

	makeWL := func(admittedStatus string, admittedTime time.Time, evictedStatus string, evictedTime time.Time) *unstructured.Unstructured {
		conds := []any{
			map[string]any{"type": "Admitted", "status": admittedStatus, "lastTransitionTime": admittedTime.Format(time.RFC3339)},
		}
		if evictedStatus != "" {
			conds = append(conds, map[string]any{"type": "Evicted", "status": evictedStatus, "lastTransitionTime": evictedTime.Format(time.RFC3339)})
		}
		wl := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata": map[string]any{
				"name":      "job-preempt",
				"namespace": "team-preempt",
				"uid":       "wl-uid-preempt",
			},
			"spec": map[string]any{
				"queueName": naming.SpotQueueName,
				"podSets":   []any{map[string]any{"name": "main", "template": map[string]any{"spec": map[string]any{"containers": []any{"huge-template"}}}}},
			},
			"status": map[string]any{
				"admission": map[string]any{
					"clusterQueue": "shared-root-gpu-pool-spot",
					"podSetAssignments": []any{map[string]any{
						"flavors":       map[string]any{"nvidia.com/gpu": "h800-rdma"},
						"resourceUsage": map[string]any{"nvidia.com/gpu": "4"},
					}},
				},
				"conditions": conds,
			},
		}}
		wl.SetGroupVersionKind(kueue.WorkloadGVK)
		return wl
	}

	// Verify R1 StripKueueWorkloadTransform strips spec.podSets while keeping accounting fields.
	wl := makeWL("True", t1, "", time.Time{})
	strippedAny, err := StripKueueWorkloadTransform()(wl.DeepCopy())
	if err != nil {
		t.Fatal(err)
	}
	stripped := strippedAny.(*unstructured.Unstructured)
	if _, hasPodSets, _ := unstructured.NestedSlice(stripped.Object, "spec", "podSets"); hasPodSets {
		t.Fatal("expected StripKueueWorkloadTransform to strip spec.podSets")
	}
	if qn, _, _ := unstructured.NestedString(stripped.Object, "spec", "queueName"); qn != naming.SpotQueueName {
		t.Fatalf("expected spec.queueName preserved, got %q", qn)
	}

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, wl).Build()
	curNow := t1
	r := &WorkloadAccountingReconciler{Client: cl, Now: func() time.Time { return curNow }}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "team-preempt", Name: "job-preempt"}}

	updateWL := func(next *unstructured.Unstructured) {
		t.Helper()
		cur := &unstructured.Unstructured{}
		cur.SetGroupVersionKind(kueue.WorkloadGVK)
		if err := cl.Get(ctx, req.NamespacedName, cur); err != nil {
			t.Fatal(err)
		}
		next.SetResourceVersion(cur.GetResourceVersion())
		if err := cl.Update(ctx, next); err != nil {
			t.Fatal(err)
		}
	}

	// Cycle 1: Admitted at t1 -> Evicted at t2 (Admitted becomes False!).
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	curNow = t2
	updateWL(makeWL("False", t2, "True", t2))
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if r.recorded.count() != 1 {
		t.Fatalf("expected 1 recorded session after first preemption, got %d", r.recorded.count())
	}

	// Cycle 2: Re-admitted at t3 -> Evicted at t4 (must NOT collide with Cycle 1 dedup key!).
	curNow = t3
	updateWL(makeWL("True", t3, "False", t3))
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	curNow = t4
	updateWL(makeWL("False", t4, "True", t4))
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if r.recorded.count() != 2 {
		t.Fatalf("expected 2 distinct recorded preemption sessions, got %d", r.recorded.count())
	}

	// Verify O(1) TTL FIFO dedup cache evicts entries older than 24h.
	r.recorded.prune(t4.Add(25 * time.Hour))
	if r.recorded.count() != 0 {
		t.Fatalf("expected dedupRing empty after >24h prune, got %d", r.recorded.count())
	}
}

// P2: Steady-state digest short-circuiting skips unchanged stages and performs 0 API writes.
func TestP2SteadyStateShortCircuit(t *testing.T) {
	s := newWorkspaceTestScheme(t)
	ctx := context.Background()
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: ""},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-fast", UID: types.UID("uid-fast"), Generation: 1},
		Spec: v1.WorkspaceSpec{
			Network: &v1.WorkspaceNetworkSpec{IsolateCrossWorkspace: new(true)},
			Quota:   &v1.WorkspaceQuota{MaxPods: 10},
		},
	}
	fc := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.Workspace{}).
		WithObjects(cfgCM, ws).
		WithInterceptorFuncs(newUpsertNetworkPolicyInterceptor()).
		Build()
	cc := &countingClient{Client: fc}
	r := &WorkspaceReconciler{
		Client:                  cc,
		APIReader:               cc,
		Scheme:                  s,
		Config:                  &platformloader.Loader{Reader: cc, Namespace: platform.DefaultNamespace},
		EnableStageShortCircuit: true,
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-fast"}}

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile 1: %v", err)
	}
	cc.resetCounts()
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile 2 (steady-state): %v", err)
	}
	if cc.applies.Load() != 0 || cc.patches.Load() != 0 || cc.deletes.Load() != 0 {
		t.Fatalf("expected 0 writes on steady-state short-circuit, got applies=%d patches=%d deletes=%d",
			cc.applies.Load(), cc.patches.Load(), cc.deletes.Load())
	}
}

// P3: NodeHardwareProbeReconciler returns 0 node requests on unrelated platform ConfigMap edits.
func TestP3HardwareProbeIgnoresUnrelatedConfigEdits(t *testing.T) {
	s := newControllerTestScheme(t)
	ctx := context.Background()
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{platform.ConfigKey: `
network:
  dnsNamespace: kube-system
gpu:
  resourceNames: [nvidia.com/gpu]
`},
	}
	node := readyTestH800Node("node-1")
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(cm, node).Build()
	loader := &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace}
	r := &NodeHardwareProbeReconciler{Client: cl, Config: loader}

	// First config event records initial hash and enqueues nodes.
	reqs1 := r.handlePlatformConfigEvent(ctx)
	if len(reqs1) != 1 {
		t.Fatalf("expected 1 node on initial config event, got %d", len(reqs1))
	}

	// Unrelated network edit keeps HardwareProbeHash unchanged -> 0 node requests!
	cm.Data[platform.ConfigKey] = `
network:
  dnsNamespace: coredns-custom
gpu:
  resourceNames: [nvidia.com/gpu]
`
	if err := cl.Update(ctx, cm); err != nil {
		t.Fatal(err)
	}
	reqs2 := r.handlePlatformConfigEvent(ctx)
	if len(reqs2) != 0 {
		t.Fatalf("expected 0 node requests on unrelated network config edit, got %d", len(reqs2))
	}

	// Hardware-related edit changes HardwareProbeHash -> enqueues node!
	cm.Data[platform.ConfigKey] = `
network:
  dnsNamespace: coredns-custom
gpu:
  resourceNames: [nvidia.com/gpu, amd.com/gpu]
`
	if err := cl.Update(ctx, cm); err != nil {
		t.Fatal(err)
	}
	reqs3 := r.handlePlatformConfigEvent(ctx)
	if len(reqs3) != 1 {
		t.Fatalf("expected 1 node request on GPU resourceNames edit, got %d", len(reqs3))
	}
}

// Ensure unused errors import is exercised via error check helper.
func TestTemplateNotFoundErrorType(t *testing.T) {
	var err error = &templateNotFoundError{name: "missing"}
	if _, ok := errors.AsType[*templateNotFoundError](err); !ok {
		t.Fatal("expected errors.AsType to match templateNotFoundError")
	}
	// Ensure resource package stays exercised for Quantity check.
	if q := resource.MustParse("1"); q.IsZero() {
		t.Fatal("unexpected zero quantity")
	}
}

func TestCrossShardNamespaceConflictNotHijackedAndSafeFinalization(t *testing.T) {
	s := newControllerTestScheme(t)
	ctx := context.Background()

	victimNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "payments-prod",
			Labels: map[string]string{
				naming.LabelWorkspace: "payments",
				naming.LabelShard:     "0",
			},
		},
	}
	victimSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wsa-payments-alice",
			Namespace: naming.AccountsNamespace,
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelWorkspace:       "payments",
				naming.LabelAccessNamespace: "payments-prod",
			},
		},
	}
	victimLQ := kueue.LocalQueueWithOptions(kueue.LocalQueueOptions{
		Namespace:    "payments-prod",
		Name:         naming.OndemandQueueName,
		ClusterQueue: "shared-root-ondemand",
	})
	victimLQ.SetLabels(map[string]string{naming.LabelManagedBy: naming.ManagedBy})
	attackerWS := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "attacker"},
		Spec: v1.WorkspaceSpec{
			Namespace:              "payments-prod",
			AdoptExistingNamespace: false,
		},
	}

	// Simulate shard-filtered cached client where Get(Namespace/payments-prod) returns NotFound
	// while APIReader sees the real cluster Namespace.
	fullClient := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.Workspace{}).
		WithObjects(victimNS, victimSA, victimLQ, attackerWS).
		Build()
	shardedCacheClient := interceptor.NewClient(fullClient, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, isNS := obj.(*corev1.Namespace); isNS && key.Name == "payments-prod" {
				return apierrors.NewNotFound(corev1.Resource("namespaces"), key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})

	r := &WorkspaceReconciler{
		Client:    shardedCacheClient,
		APIReader: fullClient,
		Scheme:    s,
		Kueue:     true,
	}
	// First reconcile attaches FinalizerWorkspace and hits NamespaceConflict via APIReader.
	_, _ = r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "attacker"}})

	gotNS := &corev1.Namespace{}
	if err := fullClient.Get(ctx, types.NamespacedName{Name: "payments-prod"}, gotNS); err != nil {
		t.Fatal(err)
	}
	if gotNS.Labels[naming.LabelWorkspace] != "payments" {
		t.Fatalf("victim Namespace owner hijacked: got %q, want payments", gotNS.Labels[naming.LabelWorkspace])
	}

	// Now delete attacker Workspace: victim's LocalQueue and ServiceAccount MUST NOT be deleted!
	if err := fullClient.Delete(ctx, attackerWS); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "attacker"}}); err != nil {
		t.Fatalf("reconcile attacker deletion: %v", err)
	}
	if err := fullClient.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: "wsa-payments-alice"}, &corev1.ServiceAccount{}); err != nil {
		t.Fatalf("victim ServiceAccount was destroyed during conflicting Workspace deletion: %v", err)
	}
	checkLQ := &unstructured.Unstructured{}
	checkLQ.SetGroupVersionKind(kueue.LocalQueueGVK)
	if err := fullClient.Get(ctx, types.NamespacedName{Namespace: "payments-prod", Name: naming.OndemandQueueName}, checkLQ); err != nil {
		t.Fatalf("victim LocalQueue was destroyed during conflicting Workspace deletion: %v", err)
	}
}

func TestOrphanedRegistryFinalizerClearedWhenAsyncRegistryDisabled(t *testing.T) {
	s := newControllerTestScheme(t)
	ctx := context.Background()
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "ws-orphan-reg",
			Finalizers: []string{naming.FinalizerWorkspace, naming.FinalizerWorkspaceRegistry},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&v1.Workspace{}).WithObjects(ws).Build()
	if err := cl.Delete(ctx, ws); err != nil {
		t.Fatal(err)
	}
	r := &WorkspaceReconciler{
		Client:               cl,
		APIReader:            cl,
		Scheme:               s,
		RegistryAsyncEnabled: false,
	}
	res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "ws-orphan-reg"}})
	if err != nil {
		t.Fatalf("Reconcile deletion with orphaned registry finalizer: %v", err)
	}
	if res.RequeueAfter != 0 {
		t.Fatalf("expected immediate finalization without requeue deadlock, got %+v", res)
	}
	if getErr := cl.Get(ctx, types.NamespacedName{Name: "ws-orphan-reg"}, &v1.Workspace{}); !apierrors.IsNotFound(getErr) {
		t.Fatalf("expected Workspace to finish deletion, got err=%v", getErr)
	}
}
