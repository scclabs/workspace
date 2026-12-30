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
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func newKueueTestRESTMapper(includeTopology bool) meta.RESTMapper {
	m := meta.NewDefaultRESTMapper([]schema.GroupVersion{
		corev1.SchemeGroupVersion,
		v1.GroupVersion,
		kueue.GroupVersion,
	})
	m.Add(corev1.SchemeGroupVersion.WithKind("Node"), meta.RESTScopeRoot)
	m.Add(corev1.SchemeGroupVersion.WithKind("ConfigMap"), meta.RESTScopeNamespace)
	m.Add(corev1.SchemeGroupVersion.WithKind("Namespace"), meta.RESTScopeRoot)
	m.Add(v1.GroupVersion.WithKind("ResourcePool"), meta.RESTScopeRoot)
	m.Add(v1.GroupVersion.WithKind("Workspace"), meta.RESTScopeRoot)
	m.Add(kueue.ResourceFlavorGVK, meta.RESTScopeRoot)
	m.Add(kueue.CohortGVK, meta.RESTScopeRoot)
	m.Add(kueue.ClusterQueueGVK, meta.RESTScopeRoot)
	m.Add(kueue.LocalQueueGVK, meta.RESTScopeNamespace)
	if includeTopology {
		m.Add(kueue.TopologyGVK, meta.RESTScopeRoot)
	}
	return m
}

func newControllerTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func drainRecorderEvents(rec *events.FakeRecorder) []string {
	var out []string
	for {
		select {
		case e := <-rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

func readyTestH800Node(name string) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			Labels: map[string]string{
				naming.LabelGPUProduct:  "NVIDIA-H800",
				naming.LabelNetworkRDMA: valueTrue,
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:       resource.MustParse("64"),
				corev1.ResourceMemory:    resource.MustParse("512Gi"),
				instancetype.ResourceGPU: resource.MustParse("8"),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
}

func TestCohortProjectionMetricsAndTransitionEvents(t *testing.T) {
	s := newControllerTestScheme(t)
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: "compute:\n  defaultHotSpareNodes: 1\n"},
	}
	pool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{{
						GPUModel: "h800",
						RDMA:     true,
						GPUs:     8,
					}},
				},
			},
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithRESTMapper(newKueueTestRESTMapper(false)).
		WithObjects(cfgCM, pool, ws, readyTestH800Node("h800-1"), readyTestH800Node("h800-2"), readyTestH800Node("h800-3")).
		Build()

	rec := events.NewFakeRecorder(16)
	r := &CohortProjectionReconciler{
		Client:   c,
		Config:   &platformloader.Loader{Reader: c, Namespace: platform.DefaultNamespace},
		Recorder: rec,
	}
	req := ctrl.Request{NamespacedName: client.ObjectKey{Name: naming.RootCohort}}

	// 1. Initial reconcile in Ready: metrics recorded, no spurious startup event.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile Ready: %v", err)
	}
	if got, ok := gatherControllerMetric(t, "workspace_cohort_invariant_held", map[string]string{}); !ok || got != 1 {
		t.Fatalf("workspace_cohort_invariant_held = %v (ok=%v), want 1", got, ok)
	}
	if got, ok := gatherControllerMetric(t, "workspace_cohort_phase", map[string]string{"phase": "Ready"}); !ok || got != 1 {
		t.Fatalf("workspace_cohort_phase{Ready} = %v (ok=%v), want 1", got, ok)
	}
	if got, ok := gatherControllerMetric(t, "workspace_cohort_flavor_hot_spare_gpus", map[string]string{"flavor": "h800-rdma"}); !ok || got != 8 {
		t.Fatalf("workspace_cohort_flavor_hot_spare_gpus = %v (ok=%v), want 8", got, ok)
	}
	if evs := drainRecorderEvents(rec); len(evs) != 0 {
		t.Fatalf("expected no event on healthy startup, got %v", evs)
	}

	// 2. Increase reservation to 20 GPUs (> 16 usable, <= 24 schedulable) => Degraded + 1 Warning event.
	ws.Spec.Compute.Reserved.Quotas[0].GPUs = 20
	if err := c.Update(context.Background(), ws); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile Degraded: %v", err)
	}
	if got, _ := gatherControllerMetric(t, "workspace_cohort_phase", map[string]string{"phase": "Degraded"}); got != 1 {
		t.Fatalf("workspace_cohort_phase{Degraded} = %v, want 1", got)
	}
	if got, _ := gatherControllerMetric(t, "workspace_cohort_flavor_shortfall_gpus", map[string]string{"flavor": "h800-rdma"}); got != 4 {
		t.Fatalf("shortfall = %v, want 4", got)
	}
	evs := drainRecorderEvents(rec)
	if len(evs) != 1 || !strings.Contains(evs[0], corev1.EventTypeWarning) || !strings.Contains(evs[0], "HotSpareConsumed") {
		t.Fatalf("expected single Warning HotSpareConsumed event, got %v", evs)
	}

	// Repeat reconcile in same Degraded state => no duplicate event.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if evs := drainRecorderEvents(rec); len(evs) != 0 {
		t.Fatalf("expected no duplicate event on steady Degraded reconcile, got %v", evs)
	}

	// 3. Increase reservation to 28 GPUs (> 24 schedulable) => Oversubscribed + 1 Warning event.
	ws.Spec.Compute.Reserved.Quotas[0].GPUs = 28
	if err := c.Update(context.Background(), ws); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile Oversubscribed: %v", err)
	}
	if got, _ := gatherControllerMetric(t, "workspace_cohort_invariant_held", map[string]string{}); got != 0 {
		t.Fatalf("workspace_cohort_invariant_held = %v, want 0", got)
	}
	if got, _ := gatherControllerMetric(t, "workspace_cohort_phase", map[string]string{"phase": "Oversubscribed"}); got != 1 {
		t.Fatalf("workspace_cohort_phase{Oversubscribed} = %v, want 1", got)
	}
	evs = drainRecorderEvents(rec)
	if len(evs) != 1 || !strings.Contains(evs[0], corev1.EventTypeWarning) || !strings.Contains(evs[0], "InsufficientHealthyCapacity") {
		t.Fatalf("expected single Warning InsufficientHealthyCapacity event, got %v", evs)
	}

	// 4. Lower reservation back to 8 GPUs => recover to Ready + 1 Normal InvariantHeld event.
	ws.Spec.Compute.Reserved.Quotas[0].GPUs = 8
	if err := c.Update(context.Background(), ws); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile Recovery: %v", err)
	}
	if got, _ := gatherControllerMetric(t, "workspace_cohort_invariant_held", map[string]string{}); got != 1 {
		t.Fatalf("workspace_cohort_invariant_held after recovery = %v, want 1", got)
	}
	evs = drainRecorderEvents(rec)
	if len(evs) != 1 || !strings.Contains(evs[0], corev1.EventTypeNormal) || !strings.Contains(evs[0], "InvariantHeld") {
		t.Fatalf("expected single Normal InvariantHeld recovery event, got %v", evs)
	}

	// Repeat reconcile in Ready => no duplicate recovery event.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if evs := drainRecorderEvents(rec); len(evs) != 0 {
		t.Fatalf("expected no duplicate recovery event, got %v", evs)
	}
}

func TestCohortProjectionBugB1SpotOnlyConfigIgnoresStaleGuarantees(t *testing.T) {
	s := newControllerTestScheme(t)
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: "compute:\n  defaultHotSpareNodes: 1\n  reservedEnabled: false\n  ondemandEnabled: false\n",
		},
	}
	pool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "legacy-team"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{{
						GPUModel: "h800",
						RDMA:     true,
						GPUs:     12,
					}},
				},
			},
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithRESTMapper(newKueueTestRESTMapper(false)).
		WithObjects(cfgCM, pool, ws, readyTestH800Node("h800-1"), readyTestH800Node("h800-2")).
		Build()

	r := &CohortProjectionReconciler{
		Client: c,
		Config: &platformloader.Loader{Reader: c, Namespace: platform.DefaultNamespace},
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKey{Name: naming.RootCohort}}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if got, _ := gatherControllerMetric(t, "workspace_cohort_flavor_reserved_gpus", map[string]string{"flavor": "h800-rdma"}); got != 0 {
		t.Fatalf("reserved GPUs = %v, want 0 when compute.ondemandEnabled=false", got)
	}
	if got, _ := gatherControllerMetric(t, "workspace_cohort_flavor_hot_spare_gpus", map[string]string{"flavor": "h800-rdma"}); got != 0 {
		t.Fatalf("hotSpare GPUs = %v, want 0 when compute.ondemandEnabled=false", got)
	}
}

func TestCohortProjectionHierarchicalCohortsAndPruning(t *testing.T) {
	s := newControllerTestScheme(t)
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: "compute:\n  enableFairSharing: true\n",
		},
	}
	nqAI := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-ai"},
		Spec:       v1.WorkspaceSpec{Compute: &v1.WorkspaceComputeSpec{Cohort: "dept-ai"}},
	}
	nqCV := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-cv"},
		Spec:       v1.WorkspaceSpec{Compute: &v1.WorkspaceComputeSpec{Cohort: "dept-cv"}},
	}
	staleManaged := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{
			"name": "dept-old",
			"labels": map[string]any{
				naming.LabelManagedBy:     naming.ManagedBy,
				naming.LabelCohortManaged: valueTrue,
			},
		},
		"spec": map[string]any{"parentName": naming.RootCohort},
	}}
	staleManaged.SetGroupVersionKind(kueue.CohortGVK)
	externalCohort := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{
			"name": "manual-external",
		},
		"spec": map[string]any{"parentName": naming.RootCohort},
	}}
	externalCohort.SetGroupVersionKind(kueue.CohortGVK)

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithRESTMapper(newKueueTestRESTMapper(false)).
		WithObjects(cfgCM, nqAI, nqCV, staleManaged, externalCohort, readyTestH800Node("h800-1")).
		Build()

	r := &CohortProjectionReconciler{
		Client: c,
		Config: &platformloader.Loader{Reader: c, Namespace: platform.DefaultNamespace},
	}
	req := ctrl.Request{NamespacedName: client.ObjectKey{Name: naming.RootCohort}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	for _, dept := range []string{"dept-ai", "dept-cv"} {
		got := &unstructured.Unstructured{}
		got.SetGroupVersionKind(kueue.CohortGVK)
		if err := c.Get(context.Background(), client.ObjectKey{Name: dept}, got); err != nil {
			t.Fatalf("expected department Cohort %s: %v", dept, err)
		}
		if parent, _, _ := unstructured.NestedString(got.Object, "spec", "parentName"); parent != naming.RootCohort {
			t.Fatalf("Cohort %s parentName = %q, want %s", dept, parent, naming.RootCohort)
		}
		if w, _, _ := unstructured.NestedString(got.Object, "spec", "fairSharing", "weight"); w != "1" {
			t.Fatalf("Cohort %s fairSharing.weight = %q, want 1", dept, w)
		}
		if got.GetLabels()[naming.LabelCohortManaged] != valueTrue {
			t.Fatalf("Cohort %s missing cohort-managed label: %v", dept, got.GetLabels())
		}
	}

	// Stale managed department cohort was pruned; external unmanaged cohort & root cohort remain.
	checkGone := &unstructured.Unstructured{}
	checkGone.SetGroupVersionKind(kueue.CohortGVK)
	if !apierrors.IsNotFound(c.Get(context.Background(), client.ObjectKey{Name: "dept-old"}, checkGone)) {
		t.Fatalf("expected stale managed department Cohort dept-old to be pruned")
	}
	for _, keep := range []string{naming.RootCohort, "manual-external"} {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(kueue.CohortGVK)
		if err := c.Get(context.Background(), client.ObjectKey{Name: keep}, obj); err != nil {
			t.Fatalf("expected Cohort %s to be preserved: %v", keep, err)
		}
	}

	// Clearing spec.cohort on team-cv prunes dept-cv on next reconcile.
	nqCV.Spec.Compute.Cohort = ""
	if err := c.Update(context.Background(), nqCV); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if !apierrors.IsNotFound(c.Get(context.Background(), client.ObjectKey{Name: "dept-cv"}, checkGone)) {
		t.Fatalf("expected dept-cv to be pruned after no NamespaceQueue references it")
	}
}

func TestCohortProjectionTopologyAndFallbackAndMultiVendor(t *testing.T) {
	s := newControllerTestScheme(t)
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: `compute:
  defaultTopologyLevels:
    - topology.kubernetes.io/zone
    - kubernetes.io/hostname
gpu:
  resourceNames:
    - enflame.com/gcu
`,
		},
	}
	h800Node := readyTestH800Node("h800-1")
	h800Node.Status.Allocatable["nvidia.com/mig-1g.10gb"] = resource.MustParse("2")
	amdNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "amd-1",
			Labels: map[string]string{"amd.com/gpu.product-name": "AMD-Instinct-MI300X"},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("64"),
				corev1.ResourceMemory: resource.MustParse("512Gi"),
				"amd.com/gpu":         resource.MustParse("8"),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	gcuNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gcu-1"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("32"),
				corev1.ResourceMemory: resource.MustParse("128Gi"),
				"enflame.com/gcu":     resource.MustParse("4"),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	cpuNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-1"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("32"),
				corev1.ResourceMemory: resource.MustParse("128Gi"),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	poolH800 := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"},
		Spec: v1.ResourcePoolSpec{
			GPUModel:       "h800",
			RDMA:           true,
			TopologyLevels: []string{"nvidia.com/superpod-su", "kubernetes.io/hostname"},
		},
	}
	poolAMD := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-mi300x"},
		Spec: v1.ResourcePoolSpec{
			GPUModel:     "mi300x",
			TopologyName: "external-amd-topo",
		},
	}
	staleTopo := kueue.Topology("ws-topo-stale", []string{"kubernetes.io/hostname"})
	extTopo := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "external-amd-topo"},
		"spec":     map[string]any{"levels": []any{map[string]any{"nodeLabel": "rack"}}},
	}}
	extTopo.SetGroupVersionKind(kueue.TopologyGVK)

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithRESTMapper(newKueueTestRESTMapper(true)).
		WithObjects(cfgCM, h800Node, amdNode, gcuNode, cpuNode, poolH800, poolAMD, staleTopo, extTopo).
		Build()

	r := &CohortProjectionReconciler{
		Client: c,
		Config: &platformloader.Loader{Reader: c, Namespace: platform.DefaultNamespace},
	}
	req := ctrl.Request{NamespacedName: client.ObjectKey{Name: naming.RootCohort}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile TAS: %v", err)
	}

	// Verify projected Topologies exist (including ws-topo-cpu for CPU flavor) and stale managed Topology is pruned while external stays.
	for _, name := range []string{
		naming.PoolTopologyName("elastic-h800-rdma"),
		naming.DefaultClusterTopologyName,
		naming.DefaultCPUTopologyName,
		"external-amd-topo",
	} {
		topo := &unstructured.Unstructured{}
		topo.SetGroupVersionKind(kueue.TopologyGVK)
		if err := c.Get(context.Background(), client.ObjectKey{Name: name}, topo); err != nil {
			t.Fatalf("expected Topology %s: %v", name, err)
		}
		if name == naming.DefaultCPUTopologyName {
			levels, _, _ := unstructured.NestedSlice(topo.Object, "spec", "levels")
			if len(levels) != 1 || levels[0].(map[string]any)["nodeLabel"] != corev1.LabelHostname {
				t.Fatalf("Topology %s levels = %v, want [{nodeLabel:%s}]", name, levels, corev1.LabelHostname)
			}
		}
	}
	goneTopo := &unstructured.Unstructured{}
	goneTopo.SetGroupVersionKind(kueue.TopologyGVK)
	if !apierrors.IsNotFound(c.Get(context.Background(), client.ObjectKey{Name: "ws-topo-stale"}, goneTopo)) {
		t.Fatalf("expected ws-topo-stale to be pruned")
	}

	// Verify ResourceFlavor.spec.topologyName bindings.
	assertRFTopo := func(rfName, wantTopo string) {
		t.Helper()
		rf := &unstructured.Unstructured{}
		rf.SetGroupVersionKind(kueue.ResourceFlavorGVK)
		if err := c.Get(context.Background(), client.ObjectKey{Name: rfName}, rf); err != nil {
			t.Fatalf("get ResourceFlavor %s: %v", rfName, err)
		}
		got, found, _ := unstructured.NestedString(rf.Object, "spec", "topologyName")
		if wantTopo == "" {
			if found && got != "" {
				t.Fatalf("ResourceFlavor %s topologyName = %q, want empty", rfName, got)
			}
			return
		}
		if got != wantTopo {
			t.Fatalf("ResourceFlavor %s topologyName = %q, want %q", rfName, got, wantTopo)
		}
	}
	assertRFTopo("h800-rdma", naming.PoolTopologyName("elastic-h800-rdma"))
	assertRFTopo("mi300x", "external-amd-topo")
	assertRFTopo("gcu", naming.DefaultClusterTopologyName)
	assertRFTopo("cpu", naming.DefaultCPUTopologyName)

	// Verify multi-vendor GPU + MIG coverage on root Cohort.
	root := &unstructured.Unstructured{}
	root.SetGroupVersionKind(kueue.CohortGVK)
	if err := c.Get(context.Background(), client.ObjectKey{Name: naming.RootCohort}, root); err != nil {
		t.Fatal(err)
	}
	rgs, _, _ := unstructured.NestedSlice(root.Object, "spec", "resourceGroups")
	covered, _, _ := unstructured.NestedStringSlice(rgs[0].(map[string]any), "coveredResources")
	for _, wantRes := range []string{"nvidia.com/gpu", "amd.com/gpu", "enflame.com/gcu", "nvidia.com/mig-1g.10gb"} {
		if !slices.Contains(covered, wantRes) {
			t.Fatalf("root Cohort coveredResources = %v, missing %s", covered, wantRes)
		}
	}

	// Verify graceful fallback when Topology CRD is NOT installed in RESTMapper.
	cNoTopo := fake.NewClientBuilder().
		WithScheme(s).
		WithRESTMapper(newKueueTestRESTMapper(false)).
		WithObjects(cfgCM, h800Node.DeepCopy(), cpuNode.DeepCopy(), poolH800.DeepCopy()).
		Build()
	rNoTopo := &CohortProjectionReconciler{
		Client: cNoTopo,
		Config: &platformloader.Loader{Reader: cNoTopo, Namespace: platform.DefaultNamespace},
	}
	if _, err := rNoTopo.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile without Topology CRD should succeed: %v", err)
	}
	for _, rfName := range []string{"h800-rdma", naming.GPUModelCPU} {
		rfNoTopo := &unstructured.Unstructured{}
		rfNoTopo.SetGroupVersionKind(kueue.ResourceFlavorGVK)
		if err := cNoTopo.Get(context.Background(), client.ObjectKey{Name: rfName}, rfNoTopo); err != nil {
			t.Fatalf("get ResourceFlavor %s: %v", rfName, err)
		}
		if got, found, _ := unstructured.NestedString(rfNoTopo.Object, "spec", "topologyName"); found && got != "" {
			t.Fatalf("expected ResourceFlavor %s topologyName omitted when Topology CRD is absent, got %q", rfName, got)
		}
	}
}

func TestCohortProjectionPreservesUnmanagedCohortAndTopology(t *testing.T) {
	s := newControllerTestScheme(t)
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: "compute:\n  enableFairSharing: true\n"},
	}
	userCohort := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{
			"name":   "dept-user",
			"labels": map[string]any{"owner": "platform-team"},
		},
		"spec": map[string]any{
			"parentName":  "custom-parent",
			"fairSharing": map[string]any{"weight": "99"},
		},
	}}
	userCohort.SetGroupVersionKind(kueue.CohortGVK)

	topoName := naming.PoolTopologyName("elastic-h800-rdma")
	userTopo := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{
			"name":   topoName,
			"labels": map[string]any{"owner": "net-ops"},
		},
		"spec": map[string]any{
			"levels": []any{map[string]any{"nodeLabel": "custom.io/rack"}},
		},
	}}
	userTopo.SetGroupVersionKind(kueue.TopologyGVK)

	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-user"},
		Spec:       v1.WorkspaceSpec{Compute: &v1.WorkspaceComputeSpec{Cohort: "dept-user"}},
	}
	pool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"},
		Spec: v1.ResourcePoolSpec{
			GPUModel:       "h800",
			RDMA:           true,
			TopologyLevels: []string{"nvidia.com/superpod-su", "kubernetes.io/hostname"},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithRESTMapper(newKueueTestRESTMapper(true)).
		WithObjects(cfgCM, userCohort, userTopo, ws, pool, readyTestH800Node("h800-1")).
		Build()
	rec := events.NewFakeRecorder(16)
	r := &CohortProjectionReconciler{
		Client:   c,
		Config:   &platformloader.Loader{Reader: c, Namespace: platform.DefaultNamespace},
		Recorder: rec,
	}
	req := ctrl.Request{NamespacedName: client.ObjectKey{Name: naming.RootCohort}}

	// 1. First reconcile detects both conflicts, skips overwriting, and emits Warning events once.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	gotCohort := &unstructured.Unstructured{}
	gotCohort.SetGroupVersionKind(kueue.CohortGVK)
	if err := c.Get(context.Background(), client.ObjectKey{Name: "dept-user"}, gotCohort); err != nil {
		t.Fatalf("get user Cohort: %v", err)
	}
	if parent, _, _ := unstructured.NestedString(gotCohort.Object, "spec", "parentName"); parent != "custom-parent" {
		t.Fatalf("user-managed Cohort was overwritten: parentName=%q", parent)
	}
	if w, _, _ := unstructured.NestedString(gotCohort.Object, "spec", "fairSharing", "weight"); w != "99" {
		t.Fatalf("user-managed Cohort weight was overwritten: weight=%q", w)
	}
	if gotCohort.GetLabels()[naming.LabelCohortManaged] != "" {
		t.Fatalf("user-managed Cohort must not gain cohort-managed label: %v", gotCohort.GetLabels())
	}

	gotTopo := &unstructured.Unstructured{}
	gotTopo.SetGroupVersionKind(kueue.TopologyGVK)
	if err := c.Get(context.Background(), client.ObjectKey{Name: topoName}, gotTopo); err != nil {
		t.Fatalf("get user Topology: %v", err)
	}
	levels, _, _ := unstructured.NestedSlice(gotTopo.Object, "spec", "levels")
	if len(levels) != 1 || levels[0].(map[string]any)["nodeLabel"] != "custom.io/rack" {
		t.Fatalf("user-managed Topology was overwritten: levels=%v", levels)
	}
	if gotTopo.GetLabels()[naming.LabelManagedBy] != "" {
		t.Fatalf("user-managed Topology must not gain managed-by label: %v", gotTopo.GetLabels())
	}

	evs := strings.Join(drainRecorderEvents(rec), "\n")
	if !strings.Contains(evs, reasonCohortConflict) || !strings.Contains(evs, reasonTopologyConflict) {
		t.Fatalf("expected CohortConflict and TopologyConflict Warning events, got:\n%s", evs)
	}

	// 2. Second reconcile in steady conflict state emits NO duplicate events.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("second Reconcile: %v", err)
	}
	if dup := drainRecorderEvents(rec); len(dup) != 0 {
		t.Fatalf("expected no duplicate conflict events on steady reconcile, got %v", dup)
	}

	// 3. Clearing references must NOT delete either user-managed Cohort or user-managed Topology!
	ws.Spec.Compute.Cohort = ""
	if err := c.Update(context.Background(), ws); err != nil {
		t.Fatal(err)
	}
	pool.Spec.TopologyLevels = nil
	if err := c.Update(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile after removing references: %v", err)
	}
	if err := c.Get(context.Background(), client.ObjectKey{Name: "dept-user"}, gotCohort); err != nil {
		t.Fatalf("user-managed Cohort must never be pruned: %v", err)
	}
	if err := c.Get(context.Background(), client.ObjectKey{Name: topoName}, gotTopo); err != nil {
		t.Fatalf("user-managed Topology must never be pruned: %v", err)
	}
}

func TestWorkspaceReservationPredicate(t *testing.T) {
	pred := workspaceReservationPredicate()
	base := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a", Generation: 1},
		Spec:       v1.WorkspaceSpec{Compute: &v1.WorkspaceComputeSpec{}},
		Status: v1.WorkspaceStatus{
			Conditions: []metav1.Condition{{
				Type:   v1.ConditionReady,
				Status: metav1.ConditionTrue,
				Reason: reasonApplied,
			}},
		},
	}

	// Unrelated status change (same active state & same generation) -> false.
	sameActive := base.DeepCopy()
	sameActive.Status.AllocatedGPUs = map[string]int32{"h800-rdma": 8}
	if pred.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: sameActive}) {
		t.Fatal("expected unrelated status update to be ignored")
	}

	// Transition into each inactive reason (NamespaceNotFound / ReservedNamespace / NamespaceConflict) -> true,
	// and recovery back to active -> true.
	for _, reason := range []string{reasonNamespaceNotFound, reasonReservedNamespace, reasonNamespaceConflict} {
		inactive := base.DeepCopy()
		inactive.Status.Conditions = []metav1.Condition{{
			Type:   v1.ConditionReady,
			Status: metav1.ConditionFalse,
			Reason: reason,
		}}
		if !pred.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: inactive}) {
			t.Fatalf("expected active -> %s status transition to trigger reconcile", reason)
		}
		if !pred.Update(event.UpdateEvent{ObjectOld: inactive, ObjectNew: base}) {
			t.Fatalf("expected %s -> active status transition to trigger reconcile", reason)
		}
		if pred.Update(event.UpdateEvent{ObjectOld: inactive, ObjectNew: inactive.DeepCopy()}) {
			t.Fatalf("expected steady %s status update to be ignored", reason)
		}
	}

	// Non-reservation spec edits (e.g. network/quota/registry) must NOT wake Cohort/ResourcePool (PERF-04).
	netChanged := base.DeepCopy()
	netChanged.Generation = 2
	netChanged.Spec.Network = &v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeDenyAll}
	if pred.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: netChanged}) {
		t.Fatal("PERF-04: expected non-reservation spec edit to be ignored")
	}

	// Reservation/compute spec change -> true.
	computeChanged := base.DeepCopy()
	computeChanged.Generation = 3
	computeChanged.Spec.Suspend = true
	if !pred.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: computeChanged}) {
		t.Fatal("expected compute/suspend spec change to trigger reconcile")
	}

	// Deletion timestamp transition -> true.
	deleting := base.DeepCopy()
	now := metav1.NewTime(time.Now())
	deleting.DeletionTimestamp = &now
	if !pred.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: deleting}) {
		t.Fatal("expected deletion transition to trigger reconcile")
	}
}

func TestCohortProjectionDebounceCatalogAndZeroSteadyStateApplies(t *testing.T) {
	s := newControllerTestScheme(t)
	pool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true},
	}
	fc := fake.NewClientBuilder().
		WithScheme(s).
		WithRESTMapper(newKueueTestRESTMapper(false)).
		WithObjects(pool, readyTestH800Node("h800-1"), readyTestH800Node("h800-2")).
		Build()
	cc := &countingClient{Client: fc}
	cat := NewClusterHardwareCatalog()
	sub := cat.Subscribe()

	now := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	r := &CohortProjectionReconciler{
		Client:           cc,
		Catalog:          cat,
		DebounceInterval: 250 * time.Millisecond,
		Now:              func() time.Time { return now },
	}
	req := ctrl.Request{NamespacedName: client.ObjectKey{Name: naming.RootCohort}}

	// 1. Initial reconcile applies ResourceFlavor + Cohort and publishes Catalog.
	res, err := r.Reconcile(context.Background(), req)
	if err != nil || res.RequeueAfter != 0 {
		t.Fatalf("initial Reconcile: res=%+v err=%v", res, err)
	}
	if cc.applies.Load() != 2 {
		t.Fatalf("expected 2 initial applies (ResourceFlavor + Cohort), got %d", cc.applies.Load())
	}
	if cat.Load() == nil || len(cat.Load().Flavors) != 1 || cat.Load().Flavors[0].Flavor != "h800-rdma" {
		t.Fatalf("unexpected Catalog snapshot: %+v", cat.Load())
	}
	select {
	case <-sub:
	case <-time.After(time.Second):
		t.Fatal("expected initial Catalog notification")
	}

	// 2. Rapid burst within 250ms returns RequeueAfter without listing or applying.
	now = now.Add(100 * time.Millisecond)
	cc.resetCounts()
	res, err = r.Reconcile(context.Background(), req)
	if err != nil || res.RequeueAfter != 150*time.Millisecond || cc.nodeLists.Load() != 0 {
		t.Fatalf("expected debounced RequeueAfter=150ms and 0 lists, got res=%+v lists=%d err=%v", res, cc.nodeLists.Load(), err)
	}

	// 3. Steady-state reconcile after debounce window executes 0 Apply calls!
	now = now.Add(200 * time.Millisecond)
	cc.resetCounts()
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if cc.applies.Load() != 0 {
		t.Fatalf("expected 0 steady-state applies via applyIfChanged, got %d", cc.applies.Load())
	}

	// 4. Cordoning 1 of 2 nodes updates Cohort capacity but keeps CatalogHash unchanged (0 queue fanout!).
	var n2 corev1.Node
	if err := fc.Get(context.Background(), client.ObjectKey{Name: "h800-2"}, &n2); err != nil {
		t.Fatal(err)
	}
	n2.Spec.Unschedulable = true
	if err := fc.Update(context.Background(), &n2); err != nil {
		t.Fatal(err)
	}
	prevHash := cat.Hash()
	now = now.Add(300 * time.Millisecond)
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if cat.Hash() != prevHash {
		t.Fatalf("expected CatalogHash unchanged on 1-node cordon: prev=%s new=%s", prevHash, cat.Hash())
	}
	select {
	case ev := <-sub:
		t.Fatalf("expected 0 Catalog notifications on 1-node cordon, got %v", ev)
	default:
	}
}

func TestManagedWPCSelfHealPredicate(t *testing.T) {
	pred := managedWPCSelfHealPredicate()
	managed := kueue.WorkloadPriorityClass(naming.WorkloadPriorityOnDemand, "desc", naming.WorkloadPriorityOnDemandValue)
	unmanaged := managed.DeepCopy()
	unmanaged.SetLabels(nil)

	if pred.Create(event.CreateEvent{Object: managed}) {
		t.Fatal("Create must not trigger WPC self-heal")
	}
	if !pred.Delete(event.DeleteEvent{Object: managed}) {
		t.Fatal("Delete of managed WPC must trigger self-heal")
	}
	if pred.Delete(event.DeleteEvent{Object: unmanaged}) {
		t.Fatal("Delete of unmanaged WPC must not trigger self-heal")
	}
	if pred.Update(event.UpdateEvent{ObjectOld: managed, ObjectNew: managed.DeepCopy()}) {
		t.Fatal("no-op Update of managed WPC must not trigger self-heal")
	}
	driftedVal := managed.DeepCopy()
	driftedVal.Object["value"] = int64(99999)
	if !pred.Update(event.UpdateEvent{ObjectOld: managed, ObjectNew: driftedVal}) {
		t.Fatal("value mutation on managed WPC must trigger self-heal")
	}
	strippedLabel := managed.DeepCopy()
	strippedLabel.SetLabels(nil)
	if !pred.Update(event.UpdateEvent{ObjectOld: managed, ObjectNew: strippedLabel}) {
		t.Fatal("removing managed-by label on WPC must trigger self-heal")
	}

	// Verify managedObjectMatches compares top-level value/description for WorkloadPriorityClass.
	if !managedObjectMatches(managed, managed.DeepCopy()) {
		t.Fatal("identical WorkloadPriorityClass should match")
	}
	if managedObjectMatches(managed, driftedVal) {
		t.Fatal("drifted WorkloadPriorityClass.value must not match so applyIfChanged self-heals it")
	}
}

func TestCohortProjectionPrunesStaleManagedResourceFlavorsAndTopologies(t *testing.T) {
	ctx := context.Background()
	scheme := newControllerTestScheme(t)

	managedStaleRF := kueue.ResourceFlavorWithTopology("stale-pool-flavor", "old-pool", map[string]string{
		naming.LabelGPUModel:    "5090",
		naming.LabelNetworkRDMA: "false",
	}, nil, naming.PoolTopologyName("old-pool"))
	unmanagedRF := kueue.ResourceFlavorWithTopology("admin-custom-flavor", "", map[string]string{
		"custom": "true",
	}, nil, "")
	unmanagedRF.SetLabels(nil)
	staleTopo := kueue.Topology(naming.PoolTopologyName("old-pool"), []string{"kubernetes.io/hostname"})

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(managedStaleRF, unmanagedRF, staleTopo).
		Build()

	r := &CohortProjectionReconciler{
		Client:            fakeClient,
		OptionalAPIServed: func(schema.GroupVersionKind) bool { return true },
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: naming.RootCohort}}); err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}

	gotStaleRF := &unstructured.Unstructured{}
	gotStaleRF.SetGroupVersionKind(kueue.ResourceFlavorGVK)
	if err := fakeClient.Get(ctx, client.ObjectKey{Name: "stale-pool-flavor"}, gotStaleRF); !apierrors.IsNotFound(err) {
		t.Fatalf("expected stale managed ResourceFlavor to be pruned, got err=%v", err)
	}

	gotUnmanagedRF := &unstructured.Unstructured{}
	gotUnmanagedRF.SetGroupVersionKind(kueue.ResourceFlavorGVK)
	if err := fakeClient.Get(ctx, client.ObjectKey{Name: "admin-custom-flavor"}, gotUnmanagedRF); err != nil {
		t.Fatalf("expected unmanaged ResourceFlavor to remain intact, got err=%v", err)
	}

	gotStaleTopo := &unstructured.Unstructured{}
	gotStaleTopo.SetGroupVersionKind(kueue.TopologyGVK)
	if err := fakeClient.Get(ctx, client.ObjectKey{Name: naming.PoolTopologyName("old-pool")}, gotStaleTopo); !apierrors.IsNotFound(err) {
		t.Fatalf("expected stale managed Topology to be pruned, got err=%v", err)
	}
}

// PLAT-017 regression: when compute.defaultTopologyLevels is set alongside both GPU and CPU pools,
// CohortProjectionReconciler upgrades any legacy non-TAS CPU ResourceFlavor in-place to ws-topo-cpu
// (kubernetes.io/hostname), keeps ClusterQueue resourceGroups 100% TAS-consistent, reaches zero
// steady-state applies, and prunes ws-topo-cpu cleanly when CPU pools/nodes disappear.
func TestCohortProjectionPLAT017CPUTopologyUpgradeAndPruning(t *testing.T) {
	ctx := context.Background()
	s := newControllerTestScheme(t)
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: `compute:
  defaultTopologyLevels:
    - nvidia.com/superpod-su
    - kubernetes.io/hostname
`,
		},
	}
	gpuNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gpu-5090-1",
			Labels: map[string]string{
				naming.LabelGPUProduct:  "NVIDIA-GeForce-RTX-5090",
				naming.LabelNetworkRDMA: "false",
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:       resource.MustParse("64"),
				corev1.ResourceMemory:    resource.MustParse("256Gi"),
				instancetype.ResourceGPU: resource.MustParse("4"),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	cpuNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "cpu-worker-1",
			Labels: map[string]string{naming.LabelGPUModel: naming.GPUModelCPU},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("32"),
				corev1.ResourceMemory: resource.MustParse("128Gi"),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	gpuPool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-5090"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "5090"},
	}
	cpuPool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-cpu"},
		Spec:       v1.ResourcePoolSpec{GPUModel: naming.GPUModelCPU},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-infer"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				OnDemand: &v1.WorkspaceElasticQueueSpec{Enabled: new(true)},
			},
		},
	}
	// Pre-existing legacy CPU ResourceFlavor without topologyName (pre-PLAT-017 state).
	legacyCPURF := kueue.ResourceFlavorWithTopology(naming.GPUModelCPU, "elastic-cpu", map[string]string{
		naming.LabelGPUModel: naming.GPUModelCPU,
	}, nil, "")

	fc := fake.NewClientBuilder().
		WithScheme(s).
		WithRESTMapper(newKueueTestRESTMapper(true)).
		WithObjects(cfgCM, gpuNode, cpuNode, gpuPool, cpuPool, ws, legacyCPURF).
		Build()
	cc := &countingClient{Client: fc}
	r := &CohortProjectionReconciler{
		Client: cc,
		Config: &platformloader.Loader{Reader: cc, Namespace: platform.DefaultNamespace},
	}
	req := ctrl.Request{NamespacedName: client.ObjectKey{Name: naming.RootCohort}}

	// 1. Reconcile upgrades legacy ResourceFlavor/cpu to ws-topo-cpu and creates both Topologies.
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("first Reconcile: %v", err)
	}

	cpuTopo := &unstructured.Unstructured{}
	cpuTopo.SetGroupVersionKind(kueue.TopologyGVK)
	if err := fc.Get(ctx, client.ObjectKey{Name: naming.DefaultCPUTopologyName}, cpuTopo); err != nil {
		t.Fatalf("expected Topology %s: %v", naming.DefaultCPUTopologyName, err)
	}
	levels, _, _ := unstructured.NestedSlice(cpuTopo.Object, "spec", "levels")
	if len(levels) != 1 || levels[0].(map[string]any)["nodeLabel"] != corev1.LabelHostname {
		t.Fatalf("Topology %s levels = %v, want [{nodeLabel:%s}]", naming.DefaultCPUTopologyName, levels, corev1.LabelHostname)
	}

	// Verify shared ClusterQueue has ZERO non-TAS flavors mixed with TAS flavors.
	sharedCQ := &unstructured.Unstructured{}
	sharedCQ.SetGroupVersionKind(kueue.ClusterQueueGVK)
	cqName := naming.SharedClusterQueue(naming.RootCohort, naming.OndemandQueueName)
	if err := fc.Get(ctx, client.ObjectKey{Name: cqName}, sharedCQ); err != nil {
		t.Fatalf("get shared ClusterQueue %s: %v", cqName, err)
	}
	rgs, _, _ := unstructured.NestedSlice(sharedCQ.Object, "spec", "resourceGroups")
	if len(rgs) != 1 {
		t.Fatalf("expected 1 resourceGroup in %s, got %d", cqName, len(rgs))
	}
	flavors, _, _ := unstructured.NestedSlice(rgs[0].(map[string]any), "flavors")
	if len(flavors) < 2 {
		t.Fatalf("expected both GPU and CPU flavors in %s, got %v", cqName, flavors)
	}
	for _, rawFl := range flavors {
		flName, _ := rawFl.(map[string]any)["name"].(string)
		rf := &unstructured.Unstructured{}
		rf.SetGroupVersionKind(kueue.ResourceFlavorGVK)
		if err := fc.Get(ctx, client.ObjectKey{Name: flName}, rf); err != nil {
			t.Fatalf("get ResourceFlavor %s: %v", flName, err)
		}
		topo, _, _ := unstructured.NestedString(rf.Object, "spec", "topologyName")
		wantTopo := naming.DefaultClusterTopologyName
		if flName == naming.GPUModelCPU {
			wantTopo = naming.DefaultCPUTopologyName
		}
		if topo != wantTopo {
			t.Fatalf("ClusterQueue %s flavor %s topologyName = %q, want %q", cqName, flName, topo, wantTopo)
		}
	}

	// 2. Steady-state reconcile issues 0 API Apply calls.
	cc.resetCounts()
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("steady-state Reconcile: %v", err)
	}
	if cc.applies.Load() != 0 {
		t.Fatalf("expected 0 steady-state applies, got %d", cc.applies.Load())
	}

	// 3. Removing CPU node & CPU pool prunes both ResourceFlavor/cpu and Topology/ws-topo-cpu.
	if err := fc.Delete(ctx, cpuNode); err != nil {
		t.Fatal(err)
	}
	if err := fc.Delete(ctx, cpuPool); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("post-CPU-removal Reconcile: %v", err)
	}
	goneCPURF := &unstructured.Unstructured{}
	goneCPURF.SetGroupVersionKind(kueue.ResourceFlavorGVK)
	if err := fc.Get(ctx, client.ObjectKey{Name: naming.GPUModelCPU}, goneCPURF); !apierrors.IsNotFound(err) {
		t.Fatalf("expected ResourceFlavor/cpu to be pruned, got err=%v", err)
	}
	goneCPUTopo := &unstructured.Unstructured{}
	goneCPUTopo.SetGroupVersionKind(kueue.TopologyGVK)
	if err := fc.Get(ctx, client.ObjectKey{Name: naming.DefaultCPUTopologyName}, goneCPUTopo); !apierrors.IsNotFound(err) {
		t.Fatalf("expected Topology/%s to be pruned, got err=%v", naming.DefaultCPUTopologyName, err)
	}
	keepGPUTopo := &unstructured.Unstructured{}
	keepGPUTopo.SetGroupVersionKind(kueue.TopologyGVK)
	if err := fc.Get(ctx, client.ObjectKey{Name: naming.DefaultClusterTopologyName}, keepGPUTopo); err != nil {
		t.Fatalf("expected GPU Topology/%s to remain intact: %v", naming.DefaultClusterTopologyName, err)
	}
}
