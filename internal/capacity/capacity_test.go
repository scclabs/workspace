package capacity

import (
	"errors"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func makeReadyH800Node(name string) corev1.Node {
	return corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			Labels: map[string]string{
				naming.LabelGPUProduct:  "NVIDIA-H800",
				naming.LabelNetworkRDMA: "true",
			},
		},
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
		Spec:       v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true},
	}}

	// Pure elastic/spot cluster (no reserved quotas): defaultHotSpareNodes is not deducted.
	resNoRes := ComputeClusterCapacity(ClusterCapacityOptions{DefaultHotSpareNodes: 1}, nodes, pools, nil)
	if len(resNoRes.Flavors) != 1 || resNoRes.Flavors[0].Flavor != "h800-rdma" {
		t.Fatalf("expected single h800-rdma flavor, got %+v", resNoRes.Flavors)
	}
	if resNoRes.Flavors[0].HotSpareGPUs != 0 || resNoRes.Flavors[0].EffectiveCohortGPUs != 24 {
		t.Fatalf("expected 0 hot-spare and 24 cohort GPUs, got %+v", resNoRes.Flavors[0])
	}

	workspaces := []v1.Workspace{{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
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
	}}

	// 24 GPUs - 8 hot-spare = 16 usable; 12 reserved => 4 cohort headroom.
	res := ComputeClusterCapacity(ClusterCapacityOptions{DefaultHotSpareNodes: 1}, nodes, pools, workspaces)
	if !res.InvariantHeld || res.Phase != "Ready" || len(res.Flavors) != 1 {
		t.Fatalf("unexpected normal capacity result: %+v", res)
	}
	fl := res.Flavors[0]
	if fl.HotSpareGPUs != 8 || fl.EffectiveCohortGPUs != 4 || fl.SellableGuaranteeGPUs != 4 {
		t.Fatalf("unexpected flavor status: %+v", fl)
	}

	// 20 reserved (> 16 usable, <= 24 schedulable) => Degraded.
	workspaces[0].Spec.Compute.Reserved.Quotas[0].GPUs = 20
	resDeg := ComputeClusterCapacity(ClusterCapacityOptions{DefaultHotSpareNodes: 1}, nodes, pools, workspaces)
	if !resDeg.InvariantHeld || resDeg.Phase != "Degraded" || resDeg.Flavors[0].DegradedShortfallGPUs != 4 {
		t.Fatalf("expected Degraded with shortfall 4, got %+v", resDeg)
	}

	// 28 reserved (> 24 schedulable) => Oversubscribed.
	workspaces[0].Spec.Compute.Reserved.Quotas[0].GPUs = 28
	resOver := ComputeClusterCapacity(ClusterCapacityOptions{DefaultHotSpareNodes: 1}, nodes, pools, workspaces)
	if resOver.InvariantHeld || resOver.Phase != "Oversubscribed" {
		t.Fatalf("expected Oversubscribed, got %+v", resOver)
	}

	// Cordoned node excluded.
	nodes[0].Spec.Unschedulable = true
	resCordon := ComputeClusterCapacity(ClusterCapacityOptions{}, nodes, pools, nil)
	if resCordon.Flavors[0].SchedulableGPUs != 16 || resCordon.Flavors[0].EffectiveCohortGPUs != 16 {
		t.Fatalf("expected 16 schedulable GPUs, got %+v", resCordon.Flavors[0])
	}
}

func TestBuildWorkspaceQueuesThreeTierOrthogonal(t *testing.T) {
	nodes := []corev1.Node{makeReadyH800Node("h800-01")}
	pools := []v1.ResourcePool{
		{ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"}, Spec: v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true}},
		{ObjectMeta: metav1.ObjectMeta{Name: "elastic-a100"}, Spec: v1.ResourcePoolSpec{GPUModel: "a100"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "elastic-cpu"}, Spec: v1.ResourcePoolSpec{GPUModel: "cpu"}},
	}
	capRes := ComputeClusterCapacity(ClusterCapacityOptions{}, nodes, pools, nil)

	// 1. All 3 queues enabled: reserved (8 H800, strict borrow=0), ondemand (borrow cap 16), spot (borrow cap 32).
	lendZero := int32(0)
	wsAll := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-hybrid"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Cohort: "dept-ai",
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{{
						GPUModel:         "h800",
						RDMA:             true,
						GPUs:             8,
						LendingLimitGPUs: &lendZero,
					}},
				},
				OnDemand: &v1.WorkspaceElasticQueueSpec{
					Enabled:             new(true),
					BorrowLimitByFamily: map[string]int32{"h800-rdma": 16},
				},
				Spot: &v1.WorkspaceElasticQueueSpec{
					Enabled:             new(true),
					BorrowLimitByFamily: map[string]int32{"h800-rdma": 32},
				},
			},
		},
	}
	lanes, err := BuildWorkspaceQueues(wsAll, &capRes, pools, platform.ComputeConfig{})
	if err != nil {
		t.Fatalf("BuildWorkspaceQueues: %v", err)
	}
	if len(lanes) != 3 {
		t.Fatalf("expected 3 lanes (reserved, ondemand, spot), got %d", len(lanes))
	}
	resLane, odLane, spotLane := lanes[0], lanes[1], lanes[2]
	if resLane.Name != "reserved" || resLane.QueueClass != "Reserved" || resLane.BorrowWithinCohortPolicy != policyNever {
		t.Fatalf("unexpected reserved lane: %+v", resLane)
	}
	if odLane.Name != "ondemand" || odLane.QueueClass != "OnDemand" || odLane.BorrowMaxPriorityThreshold == nil || *odLane.BorrowMaxPriorityThreshold != -100 {
		t.Fatalf("unexpected ondemand lane: %+v", odLane)
	}
	if spotLane.Name != "spot" || spotLane.QueueClass != "Spot" || spotLane.WithinClusterQueue != policyNever {
		t.Fatalf("unexpected spot lane: %+v", spotLane)
	}

	findFlavor := func(flavors []kueue.FlavorQuota, name string) (kueue.FlavorQuota, bool) {
		for _, f := range flavors {
			if f.Name == name {
				return f, true
			}
		}
		return kueue.FlavorQuota{}, false
	}
	h800Res, ok := findFlavor(resLane.Flavors, "h800-rdma")
	if !ok || h800Res.NominalGPU != 8 || h800Res.BorrowLimitPtr == nil || *h800Res.BorrowLimitPtr != 0 || h800Res.LendingLimit == nil || *h800Res.LendingLimit != 0 {
		t.Fatalf("reserved h800-rdma must have nominal=8, borrow=0, lend=0; got %+v", h800Res)
	}
	a100Res, ok := findFlavor(resLane.Flavors, "a100")
	if !ok || a100Res.NominalGPU != 0 || a100Res.BorrowLimitPtr == nil || *a100Res.BorrowLimitPtr != 0 {
		t.Fatalf("unlisted reserved a100 must have nominal=0, borrow=0; got %+v", a100Res)
	}
	h800OD, ok := findFlavor(odLane.Flavors, "h800-rdma")
	if !ok || h800OD.NominalGPU != 0 || h800OD.BorrowLimitPtr == nil || *h800OD.BorrowLimitPtr != 16 {
		t.Fatalf("ondemand h800-rdma must have nominal=0, borrow=16; got %+v", h800OD)
	}
	h800Spot, ok := findFlavor(spotLane.Flavors, "h800-rdma")
	if !ok || h800Spot.NominalGPU != 0 || h800Spot.BorrowLimitPtr == nil || *h800Spot.BorrowLimitPtr != 32 {
		t.Fatalf("spot h800-rdma must have nominal=0, borrow=32; got %+v", h800Spot)
	}

	// Default queue falls back to reserved when reserved is enabled and platform default is unset.
	if def := EffectiveDefaultQueue(wsAll, lanes, platform.ComputeConfig{}); def != "reserved" {
		t.Fatalf("EffectiveDefaultQueue = %q, want reserved", def)
	}

	// 2. Pure pre-paid reserved-only package (ondemand=false, spot=false).
	wsPrepaidOnly := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-prepaid"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{{GPUModel: "h800", RDMA: true, GPUs: 8}},
				},
				OnDemand: &v1.WorkspaceElasticQueueSpec{Enabled: new(false)},
				Spot:     &v1.WorkspaceElasticQueueSpec{Enabled: new(false)},
			},
		},
	}
	prepaidLanes, err := BuildWorkspaceQueues(wsPrepaidOnly, &capRes, pools, platform.ComputeConfig{})
	if err != nil || len(prepaidLanes) != 1 || prepaidLanes[0].Name != "reserved" {
		t.Fatalf("expected single reserved lane, got lanes=%+v err=%v", prepaidLanes, err)
	}
	if def := EffectiveDefaultQueue(wsPrepaidOnly, prepaidLanes, platform.ComputeConfig{}); def != "reserved" {
		t.Fatalf("EffectiveDefaultQueue = %q, want reserved", def)
	}

	// 3. Pure tidal spot-only cluster.
	tidalCfg := platform.ComputeConfig{
		ReservedEnabled: new(false),
		OnDemandEnabled: new(false),
		DefaultQueue:    "spot",
	}
	wsTidal := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-tidal"},
		Spec:       v1.WorkspaceSpec{Compute: &v1.WorkspaceComputeSpec{}},
	}
	tidalLanes, err := BuildWorkspaceQueues(wsTidal, &capRes, pools, tidalCfg)
	if err != nil || len(tidalLanes) != 1 || tidalLanes[0].Name != "spot" {
		t.Fatalf("expected single spot lane, got lanes=%+v err=%v", tidalLanes, err)
	}

	// 4. All disabled => ErrNoQueuesEnabled.
	wsNone := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-none"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{Enabled: new(false)},
				OnDemand: &v1.WorkspaceElasticQueueSpec{Enabled: new(false)},
				Spot:     &v1.WorkspaceElasticQueueSpec{Enabled: new(false)},
			},
		},
	}
	if _, err := BuildWorkspaceQueues(wsNone, &capRes, pools, platform.ComputeConfig{}); !errors.Is(err, ErrNoQueuesEnabled) {
		t.Fatalf("expected ErrNoQueuesEnabled, got %v", err)
	}
}

func TestComputeClusterCapacityDefaultTopologyIncludesCPUTopology(t *testing.T) {
	gpuNode := corev1.Node{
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
				instancetype.ResourceGPU: *resource.NewQuantity(4, resource.DecimalSI),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	gpuRDMANode := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gpu-5090-rdma-1",
			Labels: map[string]string{
				naming.LabelGPUProduct:  "NVIDIA-GeForce-RTX-5090",
				naming.LabelNetworkRDMA: "true",
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:       resource.MustParse("64"),
				corev1.ResourceMemory:    resource.MustParse("256Gi"),
				instancetype.ResourceGPU: *resource.NewQuantity(8, resource.DecimalSI),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	cpuNode := corev1.Node{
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
	vipCPUNode := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "cpu-vip-1",
			Labels: map[string]string{
				naming.LabelGPUModel: naming.GPUModelCPU,
				"dedicated":          "vip-cpu",
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("32"),
				corev1.ResourceMemory: resource.MustParse("128Gi"),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}

	pools := []v1.ResourcePool{
		{ObjectMeta: metav1.ObjectMeta{Name: "elastic-5090"}, Spec: v1.ResourcePoolSpec{GPUModel: "5090"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "elastic-5090-rdma"}, Spec: v1.ResourcePoolSpec{GPUModel: "5090", RDMA: true}},
		{ObjectMeta: metav1.ObjectMeta{Name: "elastic-cpu"}, Spec: v1.ResourcePoolSpec{GPUModel: naming.GPUModelCPU}},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "vip-cpu"},
			Spec: v1.ResourcePoolSpec{
				GPUModel:     naming.GPUModelCPU,
				NodeSelector: map[string]string{"dedicated": "vip-cpu"},
				Taints: []v1.ResourcePoolTaint{{
					Key:    naming.TaintDedicatedPool,
					Value:  "vip-cpu",
					Effect: "NoSchedule",
				}},
			},
		},
	}

	defaultLevels := []string{"nvidia.com/superpod-su", corev1.LabelHostname}
	computeCfg := platform.ComputeConfig{DefaultTopologyLevels: defaultLevels}
	res := ComputeClusterCapacity(
		ClusterCapacityOptions{ComputeConfig: computeCfg},
		[]corev1.Node{gpuNode, gpuRDMANode, cpuNode, vipCPUNode},
		pools,
		nil,
	)

	projByName := make(map[string]FlavorProjection, len(res.Projections))
	for _, p := range res.Projections {
		projByName[p.Name] = p
	}
	for _, gpuFlavor := range []string{"5090", "5090-rdma"} {
		p, ok := projByName[gpuFlavor]
		if !ok {
			t.Fatalf("missing projection for %s", gpuFlavor)
		}
		if p.TopologyName != naming.DefaultClusterTopologyName || !slices.Equal(p.TopologyLevels, defaultLevels) {
			t.Fatalf("flavor %s topology = (%q, %v), want (%q, %v)",
				gpuFlavor, p.TopologyName, p.TopologyLevels, naming.DefaultClusterTopologyName, defaultLevels)
		}
	}
	for _, cpuFlavor := range []string{"cpu", "cpu-vip-cpu"} {
		p, ok := projByName[cpuFlavor]
		if !ok {
			t.Fatalf("missing projection for %s", cpuFlavor)
		}
		wantLevels := []string{corev1.LabelHostname}
		if p.TopologyName != naming.DefaultCPUTopologyName || !slices.Equal(p.TopologyLevels, wantLevels) {
			t.Fatalf("flavor %s topology = (%q, %v), want (%q, %v)",
				cpuFlavor, p.TopologyName, p.TopologyLevels, naming.DefaultCPUTopologyName, wantLevels)
		}
		if len(p.NodeLabels) == 0 {
			t.Fatalf("CPU flavor %s must carry at least one nodeLabel for Kueue TAS CEL validation", cpuFlavor)
		}
	}

	// Verify ClusterQueue lanes (both workspace-scoped and cohort-shared) never mix TAS and non-TAS flavors.
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-infer"},
		Spec: v1.WorkspaceSpec{
			ResourcePools: []string{"elastic-5090", "elastic-5090-rdma", "elastic-cpu", "vip-cpu"},
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{{GPUModel: "5090", GPUs: 2}},
				},
				OnDemand: &v1.WorkspaceElasticQueueSpec{Enabled: new(true)},
			},
		},
	}
	lanes, err := BuildWorkspaceQueues(ws, &res, pools, computeCfg)
	if err != nil {
		t.Fatalf("BuildWorkspaceQueues: %v", err)
	}
	sharedOD := BuildSharedElasticClusterQueue(naming.RootCohort, naming.OndemandQueueName, &res, pools, computeCfg)
	allLanes := append(lanes, sharedOD)
	for _, lane := range allLanes {
		if len(lane.Flavors) == 0 {
			t.Fatalf("lane %s has no flavors", lane.Name)
		}
		for _, fl := range lane.Flavors {
			p, ok := projByName[fl.Name]
			if !ok || p.TopologyName == "" {
				t.Fatalf("lane %s includes flavor %q without TopologyName (would disable Kueue implicit TAS)", lane.Name, fl.Name)
			}
		}
	}

	// Explicit pool-level topology on a CPU pool takes precedence over DefaultCPUTopologyName.
	explicitPools := []v1.ResourcePool{
		{ObjectMeta: metav1.ObjectMeta{Name: "elastic-5090"}, Spec: v1.ResourcePoolSpec{GPUModel: "5090"}},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "elastic-cpu"},
			Spec: v1.ResourcePoolSpec{
				GPUModel:       naming.GPUModelCPU,
				TopologyLevels: []string{"topology.kubernetes.io/zone", corev1.LabelHostname},
			},
		},
	}
	resExplicit := ComputeClusterCapacity(
		ClusterCapacityOptions{ComputeConfig: computeCfg},
		[]corev1.Node{gpuNode, cpuNode},
		explicitPools,
		nil,
	)
	for _, p := range resExplicit.Projections {
		if p.Name == naming.GPUModelCPU {
			wantName := naming.PoolTopologyName("elastic-cpu")
			wantLevels := []string{"topology.kubernetes.io/zone", corev1.LabelHostname}
			if p.TopologyName != wantName || !slices.Equal(p.TopologyLevels, wantLevels) {
				t.Fatalf("explicit CPU pool topology = (%q, %v), want (%q, %v)",
					p.TopologyName, p.TopologyLevels, wantName, wantLevels)
			}
		}
	}

	// Without DefaultTopologyLevels, neither GPU nor CPU receives a default topology.
	resNoDefault := ComputeClusterCapacity(
		ClusterCapacityOptions{},
		[]corev1.Node{gpuNode, cpuNode},
		pools[:3],
		nil,
	)
	for _, p := range resNoDefault.Projections {
		if p.TopologyName != "" || len(p.TopologyLevels) != 0 {
			t.Fatalf("expected empty topology when DefaultTopologyLevels is unset, got flavor %s=(%q, %v)",
				p.Name, p.TopologyName, p.TopologyLevels)
		}
	}
}
