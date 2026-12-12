package capacity

import (
	"errors"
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
