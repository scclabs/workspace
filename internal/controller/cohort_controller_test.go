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
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func newKueueTestRESTMapper(includeTopology bool) meta.RESTMapper {
	m := meta.NewDefaultRESTMapper([]schema.GroupVersion{
		corev1.SchemeGroupVersion,
		v1.GroupVersion,
		kf.KueueGroupVersion,
	})
	m.Add(corev1.SchemeGroupVersion.WithKind("Node"), meta.RESTScopeRoot)
	m.Add(corev1.SchemeGroupVersion.WithKind("ConfigMap"), meta.RESTScopeNamespace)
	m.Add(corev1.SchemeGroupVersion.WithKind("Namespace"), meta.RESTScopeRoot)
	m.Add(v1.GroupVersion.WithKind("ResourcePool"), meta.RESTScopeRoot)
	m.Add(v1.GroupVersion.WithKind("NamespaceQueue"), meta.RESTScopeRoot)
	m.Add(kf.ResourceFlavorGVK, meta.RESTScopeRoot)
	m.Add(kf.CohortGVK, meta.RESTScopeRoot)
	m.Add(kf.ClusterQueueGVK, meta.RESTScopeRoot)
	m.Add(kf.LocalQueueGVK, meta.RESTScopeNamespace)
	if includeTopology {
		m.Add(kf.TopologyGVK, meta.RESTScopeRoot)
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

func gatherControllerMetric(t *testing.T, name string, wantLabels map[string]string) (float64, bool) {
	t.Helper()
	families, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		t.Fatalf("Gather metrics: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			if len(m.GetLabel()) != len(wantLabels) {
				continue
			}
			matched := true
			for _, lp := range m.GetLabel() {
				if wantLabels[lp.GetName()] != lp.GetValue() {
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
		}
	}
	return 0, false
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
		Data:       map[string]string{platform.ConfigKey: "defaultHotSpareNodes: 1\n"},
	}
	pool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true},
	}
	nq := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Spec: v1.NamespaceQueueSpec{
			Guarantees: []v1.WorkspaceComputeQuota{{
				GPUModel:       "h800",
				RDMA:           true,
				GuaranteedGPUs: 8,
			}},
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithRESTMapper(newKueueTestRESTMapper(false)).
		WithObjects(cfgCM, pool, nq, readyTestH800Node("h800-1"), readyTestH800Node("h800-2"), readyTestH800Node("h800-3")).
		Build()

	rec := events.NewFakeRecorder(16)
	r := &CohortProjectionReconciler{
		Client:   c,
		Config:   &platform.Loader{Reader: c, Namespace: platform.DefaultNamespace},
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
	nq.Spec.Guarantees[0].GuaranteedGPUs = 20
	if err := c.Update(context.Background(), nq); err != nil {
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
	nq.Spec.Guarantees[0].GuaranteedGPUs = 28
	if err := c.Update(context.Background(), nq); err != nil {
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
	nq.Spec.Guarantees[0].GuaranteedGPUs = 8
	if err := c.Update(context.Background(), nq); err != nil {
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
			platform.ConfigKey: "defaultHotSpareNodes: 1\ncompute:\n  ondemandEnabled: false\n",
		},
	}
	pool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true},
	}
	nq := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "legacy-team"},
		Spec: v1.NamespaceQueueSpec{
			Guarantees: []v1.WorkspaceComputeQuota{{
				GPUModel:       "h800",
				RDMA:           true,
				GuaranteedGPUs: 12,
			}},
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithRESTMapper(newKueueTestRESTMapper(false)).
		WithObjects(cfgCM, pool, nq, readyTestH800Node("h800-1"), readyTestH800Node("h800-2")).
		Build()

	r := &CohortProjectionReconciler{
		Client: c,
		Config: &platform.Loader{Reader: c, Namespace: platform.DefaultNamespace},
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
	nqAI := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "team-ai"},
		Spec:       v1.NamespaceQueueSpec{Cohort: "dept-ai"},
	}
	nqCV := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "team-cv"},
		Spec:       v1.NamespaceQueueSpec{Cohort: "dept-cv"},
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
	staleManaged.SetGroupVersionKind(kf.CohortGVK)
	externalCohort := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{
			"name": "manual-external",
		},
		"spec": map[string]any{"parentName": naming.RootCohort},
	}}
	externalCohort.SetGroupVersionKind(kf.CohortGVK)

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithRESTMapper(newKueueTestRESTMapper(false)).
		WithObjects(cfgCM, nqAI, nqCV, staleManaged, externalCohort, readyTestH800Node("h800-1")).
		Build()

	r := &CohortProjectionReconciler{
		Client: c,
		Config: &platform.Loader{Reader: c, Namespace: platform.DefaultNamespace},
	}
	req := ctrl.Request{NamespacedName: client.ObjectKey{Name: naming.RootCohort}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	for _, dept := range []string{"dept-ai", "dept-cv"} {
		got := &unstructured.Unstructured{}
		got.SetGroupVersionKind(kf.CohortGVK)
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
	checkGone.SetGroupVersionKind(kf.CohortGVK)
	if !apierrors.IsNotFound(c.Get(context.Background(), client.ObjectKey{Name: "dept-old"}, checkGone)) {
		t.Fatalf("expected stale managed department Cohort dept-old to be pruned")
	}
	for _, keep := range []string{naming.RootCohort, "manual-external"} {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(kf.CohortGVK)
		if err := c.Get(context.Background(), client.ObjectKey{Name: keep}, obj); err != nil {
			t.Fatalf("expected Cohort %s to be preserved: %v", keep, err)
		}
	}

	// Clearing spec.cohort on team-cv prunes dept-cv on next reconcile.
	nqCV.Spec.Cohort = ""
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
	staleTopo := kf.Topology("ws-topo-stale", []string{"kubernetes.io/hostname"})
	extTopo := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "external-amd-topo"},
		"spec":     map[string]any{"levels": []any{map[string]any{"nodeLabel": "rack"}}},
	}}
	extTopo.SetGroupVersionKind(kf.TopologyGVK)

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithRESTMapper(newKueueTestRESTMapper(true)).
		WithObjects(cfgCM, h800Node, amdNode, gcuNode, cpuNode, poolH800, poolAMD, staleTopo, extTopo).
		Build()

	r := &CohortProjectionReconciler{
		Client: c,
		Config: &platform.Loader{Reader: c, Namespace: platform.DefaultNamespace},
	}
	req := ctrl.Request{NamespacedName: client.ObjectKey{Name: naming.RootCohort}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile TAS: %v", err)
	}

	// Verify projected Topologies exist and stale managed Topology is pruned while external stays.
	for _, name := range []string{naming.PoolTopologyName("elastic-h800-rdma"), naming.DefaultClusterTopologyName, "external-amd-topo"} {
		topo := &unstructured.Unstructured{}
		topo.SetGroupVersionKind(kf.TopologyGVK)
		if err := c.Get(context.Background(), client.ObjectKey{Name: name}, topo); err != nil {
			t.Fatalf("expected Topology %s: %v", name, err)
		}
	}
	goneTopo := &unstructured.Unstructured{}
	goneTopo.SetGroupVersionKind(kf.TopologyGVK)
	if !apierrors.IsNotFound(c.Get(context.Background(), client.ObjectKey{Name: "ws-topo-stale"}, goneTopo)) {
		t.Fatalf("expected ws-topo-stale to be pruned")
	}

	// Verify ResourceFlavor.spec.topologyName bindings.
	assertRFTopo := func(rfName, wantTopo string) {
		t.Helper()
		rf := &unstructured.Unstructured{}
		rf.SetGroupVersionKind(kf.ResourceFlavorGVK)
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
	assertRFTopo("cpu", "")

	// Verify multi-vendor GPU + MIG coverage on root Cohort.
	root := &unstructured.Unstructured{}
	root.SetGroupVersionKind(kf.CohortGVK)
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
		WithObjects(cfgCM, h800Node.DeepCopy(), poolH800.DeepCopy()).
		Build()
	rNoTopo := &CohortProjectionReconciler{
		Client: cNoTopo,
		Config: &platform.Loader{Reader: cNoTopo, Namespace: platform.DefaultNamespace},
	}
	if _, err := rNoTopo.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile without Topology CRD should succeed: %v", err)
	}
	rfNoTopo := &unstructured.Unstructured{}
	rfNoTopo.SetGroupVersionKind(kf.ResourceFlavorGVK)
	if err := cNoTopo.Get(context.Background(), client.ObjectKey{Name: "h800-rdma"}, rfNoTopo); err != nil {
		t.Fatal(err)
	}
	if got, found, _ := unstructured.NestedString(rfNoTopo.Object, "spec", "topologyName"); found && got != "" {
		t.Fatalf("expected ResourceFlavor topologyName omitted when Topology CRD is absent, got %q", got)
	}
}
