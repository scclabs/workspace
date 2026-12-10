package capacity

import (
	"errors"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func makeReadyH800Node(name string) corev1.Node {
	labels := map[string]string{
		naming.LabelGPUProduct:  "NVIDIA-H800",
		naming.LabelNetworkRDMA: "true",
	}
	return corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:       resource.MustParse("64"),
				corev1.ResourceMemory:    resource.MustParse("512Gi"),
				instancetype.ResourceGPU: *resource.NewQuantity(8, resource.DecimalSI),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
}

func TestComputeClusterCapacityHotSpareStates(t *testing.T) {
	nodes := []corev1.Node{
		makeReadyH800Node("h800-01"),
		makeReadyH800Node("h800-02"),
		makeReadyH800Node("h800-03"),
	}
	pools := []v1.ResourcePool{{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"},
		Spec: v1.ResourcePoolSpec{
			GPUModel: "h800",
			RDMA:     true,
		},
	}}

	// When no tenant holds guaranteed GPUs (pure tidal/spot cluster), defaultHotSpareNodes is not deducted.
	resNoGuar := ComputeClusterCapacity(ClusterCapacityOptions{DefaultHotSpareNodes: 1}, nodes, pools, nil)
	if len(resNoGuar.Flavors) != 1 || resNoGuar.Flavors[0].Flavor != "h800-rdma" {
		t.Fatalf("expected single h800-rdma flavor, got %+v", resNoGuar.Flavors)
	}
	if resNoGuar.Flavors[0].HotSpareGPUs != 0 || resNoGuar.Flavors[0].EffectiveCohortGPUs != 24 {
		t.Fatalf("expected 0 hot-spare and 24 cohort GPUs when reservedGPUs==0, got %+v", resNoGuar.Flavors[0])
	}

	queues := []v1.NamespaceQueue{{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Spec: v1.NamespaceQueueSpec{
			WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
				Guarantees: []v1.WorkspaceComputeQuota{{
					GPUModel:       "h800",
					RDMA:           true,
					GuaranteedGPUs: 12,
				}},
			},
		},
	}}

	// 24 GPUs - 1 hot-spare node (8 GPUs) = 16 usable; 12 reserved => 4 elastic cohort headroom.
	res := ComputeClusterCapacity(ClusterCapacityOptions{DefaultHotSpareNodes: 1}, nodes, pools, queues)
	if !res.InvariantHeld || res.Phase != "Ready" || len(res.Flavors) != 1 {
		t.Fatalf("unexpected normal capacity result: %+v", res)
	}
	fl := res.Flavors[0]
	if fl.HotSpareGPUs != 8 || fl.EffectiveCohortGPUs != 4 || fl.SellableGuaranteeGPUs != 4 {
		t.Fatalf("unexpected flavor status: %+v", fl)
	}

	// Reserve 20 GPUs (> 16 usable, <= 24 schedulable) => Degraded, hot-spare consumed.
	queues[0].Spec.Guarantees[0].GuaranteedGPUs = 20
	resDeg := ComputeClusterCapacity(ClusterCapacityOptions{DefaultHotSpareNodes: 1}, nodes, pools, queues)
	if !resDeg.InvariantHeld || resDeg.Phase != "Degraded" {
		t.Fatalf("expected Degraded, got %+v", resDeg)
	}
	if resDeg.Flavors[0].DegradedShortfallGPUs != 4 || resDeg.Flavors[0].EffectiveCohortGPUs != 4 {
		t.Fatalf("unexpected degraded status: %+v", resDeg.Flavors[0])
	}

	// Reserve 28 GPUs (> 24 schedulable) => Oversubscribed.
	queues[0].Spec.Guarantees[0].GuaranteedGPUs = 28
	resOver := ComputeClusterCapacity(ClusterCapacityOptions{DefaultHotSpareNodes: 1}, nodes, pools, queues)
	if resOver.InvariantHeld || resOver.Phase != "Oversubscribed" {
		t.Fatalf("expected Oversubscribed, got %+v", resOver)
	}

	// External cordon drops node from schedulable cohort capacity.
	nodes[0].Spec.Unschedulable = true
	resCordon := ComputeClusterCapacity(ClusterCapacityOptions{}, nodes, pools, nil)
	if resCordon.Flavors[0].SchedulableGPUs != 16 || resCordon.Flavors[0].EffectiveCohortGPUs != 16 {
		t.Fatalf("expected cordoned node excluded (16 GPUs), got %+v", resCordon.Flavors[0])
	}
}

func TestBuildNamespaceQueuesAntiBypassAndSpotOnly(t *testing.T) {
	nodes := []corev1.Node{makeReadyH800Node("h800-01")}
	pools := []v1.ResourcePool{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"},
			Spec:       v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "elastic-a100"},
			Spec:       v1.ResourcePoolSpec{GPUModel: "a100"},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "elastic-cpu"},
			Spec:       v1.ResourcePoolSpec{GPUModel: "cpu"},
		},
	}

	borrow := int32(4)
	nq := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "team-llm"},
		Spec: v1.NamespaceQueueSpec{
			WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
				Guarantees: []v1.WorkspaceComputeQuota{{
					GPUModel:        "h800",
					RDMA:            true,
					GuaranteedGPUs:  4,
					BorrowLimitGPUs: &borrow,
				}},
				Spot: &v1.WorkspaceSpotQuota{
					BorrowLimitByFamily: map[string]int32{"h800-rdma": 16},
				},
			},
		},
	}

	capRes := ComputeClusterCapacity(ClusterCapacityOptions{}, nodes, pools, []v1.NamespaceQueue{*nq})
	qs, err := BuildNamespaceQueues(nq, &capRes, pools, platform.ComputeConfig{})
	if err != nil {
		t.Fatalf("BuildNamespaceQueues failed: %v", err)
	}
	if len(qs) != 2 {
		t.Fatalf("expected 2 queues (ondemand, spot), got %d", len(qs))
	}

	od := qs[0]
	if od.Name != naming.OndemandQueueName || od.Cohort != naming.RootCohort {
		t.Fatalf("unexpected ondemand queue: %+v", od)
	}
	if od.BorrowMaxPriorityThreshold == nil || *od.BorrowMaxPriorityThreshold != -100 {
		t.Fatalf("expected -100 borrow threshold, got %+v", od.BorrowMaxPriorityThreshold)
	}
	byName := map[string]kf.FlavorQuota{}
	for _, f := range od.Flavors {
		byName[f.Name] = f
	}
	// h800-rdma is guaranteed with borrowLimit=4.
	if f := byName["h800-rdma"]; f.NominalGPU != 4 || f.BorrowLimitPtr == nil || *f.BorrowLimitPtr != 4 {
		t.Fatalf("unexpected h800-rdma ondemand flavor: %+v", f)
	}
	// a100 is NOT in guarantees => borrowingLimit MUST be 0 (preventing unlimited borrow bypass!).
	if f := byName["a100"]; f.NominalGPU != 0 || f.BorrowLimitPtr == nil || *f.BorrowLimitPtr != 0 {
		t.Fatalf("expected a100 unconfigured GPU flavor to have borrowingLimit=0, got %+v", f)
	}
	// cpu is uncapped (BorrowLimitPtr == nil).
	if f := byName["cpu"]; f.BorrowLimitPtr != nil {
		t.Fatalf("expected cpu flavor uncapped, got %+v", f)
	}

	// Spot queue uses the same single hardware family flavor names with Never preemption.
	sp := qs[1]
	if sp.Name != naming.SpotQueueName || sp.WithinClusterQueue != policyNever || sp.BorrowWithinCohortPolicy != policyNever {
		t.Fatalf("unexpected spot queue: %+v", sp)
	}
	spotByName := map[string]kf.FlavorQuota{}
	for _, f := range sp.Flavors {
		spotByName[f.Name] = f
	}
	if f := spotByName["h800-rdma"]; f.NominalGPU != 0 || f.BorrowLimitPtr == nil || *f.BorrowLimitPtr != 16 {
		t.Fatalf("unexpected spot h800-rdma flavor: %+v", f)
	}

	// Pure tidal/spot-only cluster via platform ComputeConfig{OnDemandEnabled: false}.
	odDisabled := false
	tidalCfg := platform.ComputeConfig{OnDemandEnabled: &odDisabled}
	emptyNQ := &v1.NamespaceQueue{ObjectMeta: metav1.ObjectMeta{Name: "tidal-team"}}
	spotOnly, err := BuildNamespaceQueues(emptyNQ, &capRes, pools, tidalCfg)
	if err != nil {
		t.Fatalf("spot-only BuildNamespaceQueues failed: %v", err)
	}
	if len(spotOnly) != 1 || spotOnly[0].Name != naming.SpotQueueName {
		t.Fatalf("expected only spot queue on tidal cluster, got %+v", spotOnly)
	}
	if def := EffectiveDefaultQueue(emptyNQ, spotOnly, tidalCfg); def != naming.SpotQueueName {
		t.Fatalf("EffectiveDefaultQueue = %q, want spot", def)
	}

	// Both ondemand and spot disabled => ErrNoQueuesEnabled.
	spotFalse := false
	noneNQ := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "none"},
		Spec: v1.NamespaceQueueSpec{
			WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
				OnDemandEnabled: &odDisabled,
				Spot:            &v1.WorkspaceSpotQuota{Enabled: &spotFalse},
			},
		},
	}
	if _, err := BuildNamespaceQueues(noneNQ, &capRes, pools, platform.ComputeConfig{}); !errors.Is(err, ErrNoQueuesEnabled) {
		t.Fatalf("expected ErrNoQueuesEnabled, got %v", err)
	}
}

func TestBuildNamespaceQueuesRestrictedToResourcePools(t *testing.T) {
	nodes := []corev1.Node{makeReadyH800Node("h800-01")}
	pools := []v1.ResourcePool{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"},
			Spec:       v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "elastic-a100"},
			Spec:       v1.ResourcePoolSpec{GPUModel: "a100"},
		},
	}
	capRes := ComputeClusterCapacity(ClusterCapacityOptions{}, nodes, pools, nil)
	flavorNames := func(fs []kf.FlavorQuota) []string {
		out := make([]string, 0, len(fs))
		for _, f := range fs {
			out = append(out, f.Name)
		}
		return out
	}

	open := &v1.NamespaceQueue{ObjectMeta: metav1.ObjectMeta{Name: "open"}}
	qs, err := BuildNamespaceQueues(open, &capRes, pools, platform.ComputeConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if got := flavorNames(qs[0].Flavors); !slices.Equal(got, []string{"a100", "h800-rdma"}) {
		t.Fatalf("unrestricted ondemand flavors = %v", got)
	}

	limited := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "limited"},
		Spec:       v1.NamespaceQueueSpec{ResourcePools: []string{"elastic-h800-rdma"}},
	}
	qs, err = BuildNamespaceQueues(limited, &capRes, pools, platform.ComputeConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if got := flavorNames(qs[0].Flavors); !slices.Equal(got, []string{"h800-rdma"}) {
		t.Fatalf("restricted ondemand flavors = %v", got)
	}
	if got := flavorNames(qs[1].Flavors); !slices.Equal(got, []string{"h800-rdma"}) {
		t.Fatalf("restricted spot flavors = %v", got)
	}
}

func TestBugB1DisabledOnDemandQueuesNeverReserveCapacityOrHotSpare(t *testing.T) {
	nodes := []corev1.Node{
		makeReadyH800Node("h800-01"),
		makeReadyH800Node("h800-02"),
	}
	pools := []v1.ResourcePool{{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true},
	}}

	odFalse := false
	odTrue := true

	// 1. Explicit spec.ondemandEnabled=false with stale guarantees must NOT reserve GPUs or deduct hot spares.
	queues := []v1.NamespaceQueue{{
		ObjectMeta: metav1.ObjectMeta{Name: "spot-only-team"},
		Spec: v1.NamespaceQueueSpec{
			WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
				OnDemandEnabled: &odFalse,
				Guarantees: []v1.WorkspaceComputeQuota{{
					GPUModel:       "h800",
					RDMA:           true,
					GuaranteedGPUs: 12,
				}},
			},
		},
	}}
	res := ComputeClusterCapacity(ClusterCapacityOptions{DefaultHotSpareNodes: 1}, nodes, pools, queues)
	if !res.InvariantHeld || res.Phase != "Ready" {
		t.Fatalf("expected Ready, got %+v", res)
	}
	fl := res.Flavors[0]
	if fl.ReservedWorkspaceGPUs != 0 || fl.HotSpareGPUs != 0 || fl.EffectiveCohortGPUs != 16 {
		t.Fatalf("explicit ondemandEnabled=false reserved capacity: %+v", fl)
	}

	// 2. Nil spec.ondemandEnabled while platform compute.ondemandEnabled=false must NOT reserve GPUs or deduct hot spares.
	queues[0].Spec.OnDemandEnabled = nil
	resPlatformOff := ComputeClusterCapacity(ClusterCapacityOptions{
		DefaultHotSpareNodes: 1,
		ComputeConfig:        platform.ComputeConfig{OnDemandEnabled: &odFalse},
	}, nodes, pools, queues)
	fl = resPlatformOff.Flavors[0]
	if fl.ReservedWorkspaceGPUs != 0 || fl.HotSpareGPUs != 0 || fl.EffectiveCohortGPUs != 16 {
		t.Fatalf("inherited ondemandEnabled=false reserved capacity: %+v", fl)
	}

	// 3. Explicit spec.ondemandEnabled=true overrides platform false and DOES reserve GPUs & trigger hot spare.
	queues[0].Spec.OnDemandEnabled = &odTrue
	queues[0].Spec.Guarantees[0].GuaranteedGPUs = 8
	resOverride := ComputeClusterCapacity(ClusterCapacityOptions{
		DefaultHotSpareNodes: 1,
		ComputeConfig:        platform.ComputeConfig{OnDemandEnabled: &odFalse},
	}, nodes, pools, queues)
	fl = resOverride.Flavors[0]
	if fl.ReservedWorkspaceGPUs != 8 || fl.HotSpareGPUs != 8 || fl.EffectiveCohortGPUs != 0 {
		t.Fatalf("explicit ondemandEnabled=true override failed: %+v", fl)
	}
}

func TestComputeClusterCapacityTopologyAndMultiVendorGPU(t *testing.T) {
	amdNode := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "amd-01",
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
	gcuNode := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gcu-01"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("64"),
				corev1.ResourceMemory: resource.MustParse("256Gi"),
				"enflame.com/gcu":     resource.MustParse("4"),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	cpuNode := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-01"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("32"),
				corev1.ResourceMemory: resource.MustParse("128Gi"),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}

	nodes := []corev1.Node{makeReadyH800Node("h800-01"), amdNode, gcuNode, cpuNode}
	pools := []v1.ResourcePool{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"},
			Spec: v1.ResourcePoolSpec{
				GPUModel:       "h800",
				RDMA:           true,
				TopologyLevels: []string{"nvidia.com/superpod-su", "kubernetes.io/hostname"},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "elastic-mi300x"},
			Spec: v1.ResourcePoolSpec{
				GPUModel:     "mi300x",
				TopologyName: "external-amd-topo",
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "elastic-gcu"},
			Spec: v1.ResourcePoolSpec{
				GPUModel: "gcu",
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "elastic-cpu"},
			Spec:       v1.ResourcePoolSpec{GPUModel: "cpu"},
		},
	}

	opts := ClusterCapacityOptions{
		ComputeConfig: platform.ComputeConfig{
			DefaultTopologyLevels: []string{"topology.kubernetes.io/zone", "kubernetes.io/hostname"},
		},
		GPUResources: []string{"enflame.com/gcu"},
	}
	res := ComputeClusterCapacity(opts, nodes, pools, nil)

	projByName := map[string]FlavorProjection{}
	for _, p := range res.Projections {
		projByName[p.Name] = p
	}
	if p := projByName["h800-rdma"]; p.TopologyName != naming.PoolTopologyName("elastic-h800-rdma") ||
		!slices.Equal(p.TopologyLevels, []string{"nvidia.com/superpod-su", "kubernetes.io/hostname"}) ||
		p.GPUResource != "nvidia.com/gpu" {
		t.Fatalf("unexpected h800-rdma projection: %+v", p)
	}
	if p := projByName["mi300x"]; p.TopologyName != "external-amd-topo" || len(p.TopologyLevels) != 0 ||
		p.GPUResource != "amd.com/gpu" || p.EffectiveCohortGPUs != 8 {
		t.Fatalf("unexpected mi300x projection: %+v", p)
	}
	if p := projByName["gcu"]; p.TopologyName != naming.DefaultClusterTopologyName ||
		!slices.Equal(p.TopologyLevels, []string{"topology.kubernetes.io/zone", "kubernetes.io/hostname"}) ||
		p.GPUResource != "enflame.com/gcu" || p.EffectiveCohortGPUs != 4 {
		t.Fatalf("unexpected gcu projection: %+v", p)
	}
	if p := projByName["cpu"]; p.TopologyName != "" || len(p.TopologyLevels) != 0 {
		t.Fatalf("expected cpu flavor to skip defaultTopologyLevels, got %+v", p)
	}

	// BuildNamespaceQueues carries GPUResource, DepartmentCohort, FairSharingWeight, and StopPolicy.
	fsOn := true
	nq := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "team-ai"},
		Spec: v1.NamespaceQueueSpec{
			Suspend:              true,
			SuspendPolicy:        v1.SuspendPolicyHoldAndDrain,
			WorkspaceComputeSpec: v1.WorkspaceComputeSpec{Cohort: "dept-ai"},
		},
	}
	lanes, err := BuildNamespaceQueues(nq, &res, pools, platform.ComputeConfig{EnableFairSharing: &fsOn})
	if err != nil {
		t.Fatalf("BuildNamespaceQueues: %v", err)
	}
	for _, lane := range lanes {
		if lane.Cohort != "dept-ai" || lane.DepartmentCohort != "dept-ai" {
			t.Fatalf("lane %s cohort=%q dept=%q, want dept-ai", lane.Name, lane.Cohort, lane.DepartmentCohort)
		}
		if lane.FairSharingWeight == nil || *lane.FairSharingWeight != 1 {
			t.Fatalf("lane %s FairSharingWeight = %v, want 1", lane.Name, lane.FairSharingWeight)
		}
		if lane.StopPolicy != string(v1.SuspendPolicyHoldAndDrain) {
			t.Fatalf("lane %s StopPolicy = %q, want HoldAndDrain", lane.Name, lane.StopPolicy)
		}
		byFlavor := map[string]kf.FlavorQuota{}
		for _, f := range lane.Flavors {
			byFlavor[f.Name] = f
		}
		if byFlavor["mi300x"].GPUResource != "amd.com/gpu" || byFlavor["gcu"].GPUResource != "enflame.com/gcu" {
			t.Fatalf("lane %s multi-vendor GPUResource missing: %+v", lane.Name, byFlavor)
		}
	}

	// Explicit FairSharingWeight overrides default even when platform EnableFairSharing is false.
	w := int32(7)
	nq.Spec.FairSharingWeight = &w
	nq.Spec.SuspendPolicy = ""
	lanes2, err := BuildNamespaceQueues(nq, &res, pools, platform.ComputeConfig{})
	if err != nil {
		t.Fatalf("BuildNamespaceQueues explicit weight: %v", err)
	}
	if lanes2[0].FairSharingWeight == nil || *lanes2[0].FairSharingWeight != 7 || lanes2[0].StopPolicy != "Hold" {
		t.Fatalf("unexpected explicit weight / default stopPolicy: %+v", lanes2[0])
	}
}

func TestPoolIndexLabelGroupingAndCustomSelectorFallback(t *testing.T) {
	// Pool A selects via LabelPool value distinct from pool name (O(1) byPoolLabel).
	// Pool B selects via LabelAutoPool value (O(1) byAutoLabel).
	// Pool C selects via custom multi-label selector (customMatchers fallback).
	pools := []v1.ResourcePool{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "custom-named-pool"},
			Spec: v1.ResourcePoolSpec{
				GPUModel:     "h800",
				RDMA:         true,
				NodeSelector: map[string]string{naming.LabelPool: "h800-dedicated"},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "auto-a100-pool"},
			Spec: v1.ResourcePoolSpec{
				NodeSelector: map[string]string{naming.LabelAutoPool: "auto-a100-key"},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "zone-custom-pool"},
			Spec: v1.ResourcePoolSpec{
				GPUModel: "l40s",
				NodeSelector: map[string]string{
					naming.LabelTopologyZone: "az-1",
					"rack":                   "r1",
				},
			},
		},
	}

	n1 := makeReadyH800Node("h800-ded-1")
	n1.Labels[naming.LabelPool] = "h800-dedicated"

	n2 := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "a100-auto-1",
			Labels: map[string]string{
				naming.LabelAutoPool:   "auto-a100-key",
				naming.LabelGPUProduct: "NVIDIA-A100-80GB",
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				instancetype.ResourceGPU: *resource.NewQuantity(4, resource.DecimalSI),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	n3 := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "l40s-custom-1",
			Labels: map[string]string{
				naming.LabelTopologyZone: "az-1",
				"rack":                   "r1",
				naming.LabelGPUProduct:   "NVIDIA-L40S",
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				instancetype.ResourceGPU: *resource.NewQuantity(2, resource.DecimalSI),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}

	res := ComputeClusterCapacity(ClusterCapacityOptions{}, []corev1.Node{n1, n2, n3}, pools, nil)
	byFlavor := map[string]FlavorStatus{}
	for _, f := range res.Flavors {
		byFlavor[f.Flavor] = f
	}
	if byFlavor["h800-rdma"].SchedulableGPUs != 8 {
		t.Fatalf("expected h800-rdma=8 via byPoolLabel, got %+v", byFlavor["h800-rdma"])
	}
	if byFlavor["a100"].SchedulableGPUs != 4 {
		t.Fatalf("expected a100=4 via byAutoLabel, got %+v", byFlavor["a100"])
	}
	if byFlavor["l40s"].SchedulableGPUs != 2 {
		t.Fatalf("expected l40s=2 via customMatchers, got %+v", byFlavor["l40s"])
	}
}

func TestEffectiveGuaranteesOverlaysActiveWindow(t *testing.T) {
	now := time.Date(2026, 3, 2, 10, 0, 0, 0, time.UTC)
	nq := &v1.NamespaceQueue{
		Spec: v1.NamespaceQueueSpec{
			WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
				Guarantees: []v1.WorkspaceComputeQuota{
					{GPUModel: "h800", RDMA: true, GuaranteedGPUs: 8},
					{GPUModel: "5090", GuaranteedGPUs: 4},
				},
				Schedules: []v1.QuotaScheduleWindow{{
					Name:     "business-hours",
					Cron:     "0 9 * * *",
					Duration: metav1.Duration{Duration: 8 * time.Hour},
					Guarantees: []v1.WorkspaceComputeQuota{
						{GPUModel: "h800", RDMA: true, GuaranteedGPUs: 16},
					},
				}},
			},
		},
	}

	active := EffectiveGuarantees(nq, now)
	if len(active) != 2 {
		t.Fatalf("guarantees = %+v, want baseline families preserved", active)
	}
	byFamily := map[string]int32{}
	for _, g := range active {
		byFamily[g.GPUModel] = g.GuaranteedGPUs
	}
	if byFamily["h800"] != 16 {
		t.Fatalf("active window h800 = %d, want 16", byFamily["h800"])
	}
	if byFamily["5090"] != 4 {
		t.Fatalf("baseline 5090 = %d, want 4", byFamily["5090"])
	}

	outside := EffectiveGuarantees(nq, now.Add(12*time.Hour))
	if !slices.Equal(outside, nq.Spec.Guarantees) {
		t.Fatalf("outside window guarantees = %+v, want baseline", outside)
	}

	if EffectiveGuarantees(nil, now) != nil {
		t.Fatalf("nil queue must return nil guarantees")
	}
}
