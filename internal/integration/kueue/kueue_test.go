package kueue

import (
	"math"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

func TestKueueCoveredResourcesIncludeRDMAAndExtra(t *testing.T) {
	flavors := []FlavorQuota{{Name: "5090-rdma", NominalGPU: 8}}
	extra := []string{"rdma/rdma_shared_device_a", "nvidia.com/roce", "rdma/hca", "nvidia.com/gpu"}

	cq := ClusterQueue(ClusterQueueOptions{
		Namespace:      "team-a",
		QueueName:      "ondemand",
		Cohort:         "root-gpu-pool",
		Flavors:        flavors,
		ExtraResources: extra,
	})
	cohort := RootCohort("root-gpu-pool", flavors, extra...)

	want := []string{
		"nvidia.com/gpu",
		"rdma/hca",
		"cpu",
		"memory",
		"ephemeral-storage",
		"nvidia.com/roce",
		"rdma/rdma_shared_device_a",
	}

	for name, obj := range map[string]*unstructured.Unstructured{"ClusterQueue": cq, "RootCohort": cohort} {
		rgs, found, err := unstructured.NestedSlice(obj.Object, "spec", "resourceGroups")
		if err != nil || !found || len(rgs) != 1 {
			t.Fatalf("%s: resourceGroups missing: found=%v err=%v", name, found, err)
		}
		rg := rgs[0].(map[string]any)
		rawCovered, _, _ := unstructured.NestedStringSlice(rg, "coveredResources")
		if !slices.Equal(rawCovered, want) {
			t.Fatalf("%s: coveredResources = %v, want %v", name, rawCovered, want)
		}
	}

	nsLabels, found, err := unstructured.NestedStringMap(cq.Object, "spec", "namespaceSelector", "matchLabels")
	if err != nil || !found || nsLabels[corev1.LabelMetadataName] != "team-a" {
		t.Fatalf("ClusterQueue namespaceSelector = %v (found=%v, err=%v), want %s=team-a",
			nsLabels, found, err, corev1.LabelMetadataName)
	}
}

func TestTopologyInstalledAndBuilders(t *testing.T) {
	if TopologyInstalled(nil) {
		t.Fatalf("expected TopologyInstalled(nil) == false")
	}
	emptyMapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{GroupVersion})
	if TopologyInstalled(emptyMapper) {
		t.Fatalf("expected TopologyInstalled == false when TopologyGVK not mapped")
	}
	emptyMapper.Add(TopologyGVK, meta.RESTScopeRoot)
	if !TopologyInstalled(emptyMapper) {
		t.Fatalf("expected TopologyInstalled == true when TopologyGVK is mapped")
	}

	topo := Topology("ws-topo-h800", []string{"nvidia.com/superpod-su", "kubernetes.io/hostname", ""})
	if topo.GroupVersionKind() != TopologyGVK {
		t.Fatalf("Topology GVK = %v, want %v", topo.GroupVersionKind(), TopologyGVK)
	}
	if topo.GetName() != "ws-topo-h800" || topo.GetLabels()[naming.LabelManagedBy] != naming.ManagedBy {
		t.Fatalf("unexpected Topology metadata: name=%s labels=%v", topo.GetName(), topo.GetLabels())
	}
	levels, found, err := unstructured.NestedSlice(topo.Object, "spec", "levels")
	if err != nil || !found || len(levels) != 2 {
		t.Fatalf("Topology levels = %v (found=%v, err=%v), want 2 entries", levels, found, err)
	}
	if levels[0].(map[string]any)["nodeLabel"] != "nvidia.com/superpod-su" ||
		levels[1].(map[string]any)["nodeLabel"] != "kubernetes.io/hostname" {
		t.Fatalf("unexpected Topology levels: %v", levels)
	}

	rfWithTopo := ResourceFlavorWithTopology(
		"h800-rdma", "elastic-h800-rdma",
		map[string]string{naming.LabelGPUModel: "h800"},
		[]v1.ResourcePoolTaint{{Key: "dedicated", Value: "team-a", Effect: "NoSchedule"}},
		"ws-topo-h800",
	)
	gotTopo, found, err := unstructured.NestedString(rfWithTopo.Object, "spec", "topologyName")
	if err != nil || !found || gotTopo != "ws-topo-h800" {
		t.Fatalf("ResourceFlavor topologyName = %q (found=%v, err=%v), want ws-topo-h800", gotTopo, found, err)
	}

	rfNoTopo := ResourceFlavorWithTaints("a100", "elastic-a100", nil, nil)
	if _, found, _ := unstructured.NestedString(rfNoTopo.Object, "spec", "topologyName"); found {
		t.Fatalf("expected ResourceFlavorWithTaints to omit topologyName")
	}
}

func TestFairSharingStopPolicyAndDepartmentCohort(t *testing.T) {
	weight := int32(5)
	cqDrain := ClusterQueue(ClusterQueueOptions{
		Namespace:         "team-a",
		QueueName:         "ondemand",
		Cohort:            "dept-ai",
		Flavors:           []FlavorQuota{{Name: "h800-rdma", NominalGPU: 8}},
		Suspend:           true,
		StopPolicy:        string(v1.SuspendPolicyHoldAndDrain),
		FairSharingWeight: &weight,
	})
	if sp, _, _ := unstructured.NestedString(cqDrain.Object, "spec", "stopPolicy"); sp != "HoldAndDrain" {
		t.Fatalf("stopPolicy = %q, want HoldAndDrain", sp)
	}
	if w, _, _ := unstructured.NestedString(cqDrain.Object, "spec", "fairSharing", "weight"); w != "5" {
		t.Fatalf("fairSharing.weight = %q, want 5", w)
	}
	if cn, _, _ := unstructured.NestedString(cqDrain.Object, "spec", "cohortName"); cn != "dept-ai" {
		t.Fatalf("cohortName = %q, want dept-ai", cn)
	}

	// Backward compatibility: Suspend=true with empty StopPolicy defaults to Hold.
	cqHold := ClusterQueue(ClusterQueueOptions{
		Namespace: "team-a",
		QueueName: "spot",
		Flavors:   []FlavorQuota{{Name: "h800-rdma", NominalGPU: 0}},
		Suspend:   true,
	})
	if sp, _, _ := unstructured.NestedString(cqHold.Object, "spec", "stopPolicy"); sp != "Hold" {
		t.Fatalf("default suspend stopPolicy = %q, want Hold", sp)
	}
	if _, found, _ := unstructured.NestedMap(cqHold.Object, "spec", "fairSharing"); found {
		t.Fatalf("expected fairSharing omitted when FairSharingWeight is nil")
	}

	// Suspend=false omits stopPolicy even if StopPolicy is HoldAndDrain.
	cqOpen := ClusterQueue(ClusterQueueOptions{
		Namespace:  "team-a",
		QueueName:  "ondemand",
		Flavors:    []FlavorQuota{{Name: "h800-rdma", NominalGPU: 4}},
		Suspend:    false,
		StopPolicy: string(v1.SuspendPolicyHoldAndDrain),
	})
	if _, found, _ := unstructured.NestedString(cqOpen.Object, "spec", "stopPolicy"); found {
		t.Fatalf("expected stopPolicy omitted when Suspend is false")
	}

	if QueueState("Hold") != "Suspended" || QueueState("HoldAndDrain") != "Suspended" || QueueState("") != "Open" {
		t.Fatalf("unexpected QueueState mapping")
	}

	deptWeight := int32(2)
	dept := DepartmentCohort("dept-ai", naming.RootCohort, &deptWeight)
	if dept.GroupVersionKind() != CohortGVK || dept.GetName() != "dept-ai" {
		t.Fatalf("unexpected DepartmentCohort identity: %v %s", dept.GroupVersionKind(), dept.GetName())
	}
	if dept.GetLabels()[naming.LabelManagedBy] != naming.ManagedBy ||
		dept.GetLabels()[naming.LabelCohortManaged] != "true" {
		t.Fatalf("unexpected DepartmentCohort labels: %v", dept.GetLabels())
	}
	if parent, _, _ := unstructured.NestedString(dept.Object, "spec", "parentName"); parent != naming.RootCohort {
		t.Fatalf("parentName = %q, want %s", parent, naming.RootCohort)
	}
	if w, _, _ := unstructured.NestedString(dept.Object, "spec", "fairSharing", "weight"); w != "2" {
		t.Fatalf("department fairSharing.weight = %q, want 2", w)
	}

	deptNoFS := DepartmentCohort("dept-cv", naming.RootCohort, nil)
	if _, found, _ := unstructured.NestedMap(deptNoFS.Object, "spec", "fairSharing"); found {
		t.Fatalf("expected department fairSharing omitted when weight is nil")
	}
}

func TestMultiVendorGPUResourcesAndUsageExtraction(t *testing.T) {
	borrow := int32(4)
	flavors := []FlavorQuota{
		{Name: "h800-rdma", GPUResource: "nvidia.com/gpu", NominalGPU: 8, BorrowLimitPtr: &borrow},
		{Name: "mi300x", GPUResource: "amd.com/gpu", NominalGPU: 4, BorrowLimitPtr: &borrow},
		{Name: "910b", GPUResource: "huawei.com/Ascend910", NominalGPU: 16},
	}
	gpuRes := []string{"amd.com/gpu", "enflame.com/gcu", "huawei.com/Ascend910", "nvidia.com/gpu", "nvidia.com/mig-1g.10gb"}
	extraRes := []string{"rdma/roce_gdr"}

	cq := ClusterQueue(ClusterQueueOptions{
		Namespace:      "team-mv",
		QueueName:      "ondemand",
		Cohort:         naming.RootCohort,
		Flavors:        flavors,
		GPUResources:   gpuRes,
		ExtraResources: extraRes,
	})
	root := RootCohortWithResources(naming.RootCohort, flavors, gpuRes, extraRes)

	wantCovered := []string{
		"nvidia.com/gpu",
		"amd.com/gpu",
		"enflame.com/gcu",
		"huawei.com/Ascend910",
		"rdma/hca",
		"cpu",
		"memory",
		"ephemeral-storage",
		"nvidia.com/mig-1g.10gb",
		"rdma/roce_gdr",
	}

	for label, obj := range map[string]*unstructured.Unstructured{"ClusterQueue": cq, "RootCohort": root} {
		rgs, _, _ := unstructured.NestedSlice(obj.Object, "spec", "resourceGroups")
		rg := rgs[0].(map[string]any)
		covered, _, _ := unstructured.NestedStringSlice(rg, "coveredResources")
		if !slices.Equal(covered, wantCovered) {
			t.Fatalf("%s coveredResources = %v, want %v", label, covered, wantCovered)
		}
		flList, _, _ := unstructured.NestedSlice(rg, "flavors")
		if len(flList) != 3 {
			t.Fatalf("%s flavors len = %d, want 3", label, len(flList))
		}
		// Inspect mi300x flavor: amd.com/gpu gets 4, nvidia.com/gpu gets 0, mig gets 1000000.
		mi := flList[1].(map[string]any)
		resByName := map[string]map[string]any{}
		for _, r := range mi["resources"].([]any) {
			rm := r.(map[string]any)
			resByName[rm["name"].(string)] = rm
		}
		if resByName["amd.com/gpu"]["nominalQuota"] != int64(4) {
			t.Fatalf("%s mi300x amd.com/gpu = %v, want nominalQuota=4", label, resByName["amd.com/gpu"])
		}
		if resByName["nvidia.com/gpu"]["nominalQuota"] != int64(0) {
			t.Fatalf("%s mi300x nvidia.com/gpu = %v, want nominalQuota=0", label, resByName["nvidia.com/gpu"])
		}
		if resByName["nvidia.com/mig-1g.10gb"]["nominalQuota"] != "1000000" {
			t.Fatalf("%s mi300x mig = %v, want uncapped 1000000", label, resByName["nvidia.com/mig-1g.10gb"])
		}
		if label == "ClusterQueue" {
			if resByName["amd.com/gpu"]["borrowingLimit"] != int64(4) {
				t.Fatalf("CQ mi300x amd.com/gpu borrowingLimit = %v, want 4", resByName["amd.com/gpu"])
			}
			if resByName["nvidia.com/gpu"]["borrowingLimit"] != int64(0) {
				t.Fatalf("CQ mi300x nvidia.com/gpu borrowingLimit = %v, want 0", resByName["nvidia.com/gpu"])
			}
		}
	}

	// Test ExtractClusterQueueFlavorUsageWithGPU across NVIDIA, AMD, Ascend, MIG, and custom GPU.
	liveCQ := &unstructured.Unstructured{Object: map[string]any{
		"status": map[string]any{
			"flavorsUsage": []any{
				map[string]any{
					"name": "h800-rdma",
					"resources": []any{
						map[string]any{"name": "nvidia.com/gpu", "total": "4"},
						map[string]any{"name": "cpu", "total": "32"},
					},
				},
				map[string]any{
					"name": "mi300x",
					"resources": []any{
						map[string]any{"name": "amd.com/gpu", "total": int64(2)},
					},
				},
				map[string]any{
					"name": "910b",
					"resources": []any{
						map[string]any{"name": "huawei.com/Ascend910", "total": "8"},
					},
				},
				map[string]any{
					"name": "gcu",
					"resources": []any{
						map[string]any{"name": "enflame.com/gcu", "total": "3"},
					},
				},
				map[string]any{
					"name": "h100",
					"resources": []any{
						map[string]any{"name": "nvidia.com/mig-1g.10gb", "total": "2"},
					},
				},
			},
		},
	}}
	got := ExtractClusterQueueFlavorUsageWithGPU(liveCQ, "enflame.com/gcu")
	if got["h800-rdma"] != 4 || got["mi300x"] != 2 || got["910b"] != 8 || got["gcu"] != 3 || got["h100"] != 2 {
		t.Fatalf("ExtractClusterQueueFlavorUsageWithGPU = %v, want h800-rdma=4 mi300x=2 910b=8 gcu=3 h100=2", got)
	}
}

func BenchmarkExtractClusterQueueFlavorUsage(b *testing.B) {
	liveCQ := &unstructured.Unstructured{Object: map[string]any{
		"status": map[string]any{
			"flavorsUsage": []any{
				map[string]any{
					"name": "h800-rdma",
					"resources": []any{
						map[string]any{"name": "nvidia.com/gpu", "total": "8"},
						map[string]any{"name": "cpu", "total": "64"},
						map[string]any{"name": "memory", "total": "512Gi"},
					},
				},
				map[string]any{
					"name": "5090",
					"resources": []any{
						map[string]any{"name": "nvidia.com/gpu", "total": "0"},
					},
				},
			},
		},
	}}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		got := ExtractClusterQueueFlavorUsage(liveCQ)
		if got["h800-rdma"] != 8 {
			b.Fatalf("unexpected usage: %v", got)
		}
	}
}

func TestParseUnstructuredGPUQtyClampsOverflow(t *testing.T) {
	cases := []struct {
		raw  any
		want int32
	}{
		{int64(-5), 0},
		{int64(8), 8},
		{int64(math.MaxInt32) + 100, math.MaxInt32},
		{float64(-1.5), 0},
		{math.NaN(), 0},
		{float64(math.MaxInt32) * 2, math.MaxInt32},
		{"-10", 0},
		{"9999999999999", math.MaxInt32},
		{"4", 4},
	}
	for _, tc := range cases {
		if got := parseUnstructuredGPUQty(tc.raw); got != tc.want {
			t.Errorf("parseUnstructuredGPUQty(%v) = %d, want %d", tc.raw, got, tc.want)
		}
	}
}

func TestLocalQueueWithOptionsStopPolicy(t *testing.T) {
	openLQ := LocalQueueWithOptions(LocalQueueOptions{
		Namespace:    "team-a",
		Name:         "ondemand",
		ClusterQueue: "ws-shared-root-gpu-pool-ondemand",
		ShardLabel:   "2",
		Suspend:      false,
		StopPolicy:   string(v1.SuspendPolicyHoldAndDrain),
	})
	if sp, _, _ := unstructured.NestedString(openLQ.Object, "spec", "stopPolicy"); sp != "None" {
		t.Fatalf("open LocalQueue stopPolicy = %q, want None", sp)
	}
	if cq, _, _ := unstructured.NestedString(openLQ.Object, "spec", "clusterQueue"); cq != "ws-shared-root-gpu-pool-ondemand" {
		t.Fatalf("open LocalQueue clusterQueue = %q", cq)
	}

	holdLQ := LocalQueueWithOptions(LocalQueueOptions{
		Namespace:    "team-a",
		Name:         "ondemand",
		ClusterQueue: "ws-shared-root-gpu-pool-ondemand",
		Suspend:      true,
	})
	if sp, _, _ := unstructured.NestedString(holdLQ.Object, "spec", "stopPolicy"); sp != "Hold" {
		t.Fatalf("default suspended LocalQueue stopPolicy = %q, want Hold", sp)
	}

	drainLQ := LocalQueueWithOptions(LocalQueueOptions{
		Namespace:    "team-a",
		Name:         "ondemand",
		ClusterQueue: "ws-shared-root-gpu-pool-ondemand",
		Suspend:      true,
		StopPolicy:   string(v1.SuspendPolicyHoldAndDrain),
	})
	if sp, _, _ := unstructured.NestedString(drainLQ.Object, "spec", "stopPolicy"); sp != "HoldAndDrain" {
		t.Fatalf("drain suspended LocalQueue stopPolicy = %q, want HoldAndDrain", sp)
	}
}
