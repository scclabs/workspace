package capacity

import (
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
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
			GPUModel:     "h800",
			RDMA:         true,
			Provisioning: v1.ResourcePoolProvisioningOnDemand,
		},
	}}
	ws := []v1.Workspace{{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Guarantees: []v1.WorkspaceComputeQuota{{
					GPUModel:       "h800",
					RDMA:           true,
					GuaranteedGPUs: 12,
				}},
			},
		},
	}}

	// 24 GPUs - 1 hot-spare node (8 GPUs) = 16 usable; 12 reserved => 4 elastic cohort headroom.
	res := ComputeClusterCapacity(ClusterCapacityOptions{DefaultHotSpareNodes: 1}, nodes, pools, ws)
	if !res.InvariantHeld || res.Phase != "Ready" || len(res.Flavors) != 1 {
		t.Fatalf("unexpected normal capacity result: %+v", res)
	}
	fl := res.Flavors[0]
	if fl.HotSpareGPUs != 8 || fl.EffectiveCohortGPUs != 4 || fl.SellableGuaranteeGPUs != 4 {
		t.Fatalf("unexpected flavor status: %+v", fl)
	}

	// Reserve 20 GPUs (> 16 usable, <= 24 schedulable) => Degraded, hot-spare consumed.
	ws[0].Spec.Compute.Guarantees[0].GuaranteedGPUs = 20
	resDeg := ComputeClusterCapacity(ClusterCapacityOptions{DefaultHotSpareNodes: 1}, nodes, pools, ws)
	if !resDeg.InvariantHeld || resDeg.Phase != "Degraded" {
		t.Fatalf("expected Degraded, got %+v", resDeg)
	}
	if resDeg.Flavors[0].DegradedShortfallGPUs != 4 || resDeg.Flavors[0].EffectiveCohortGPUs != 4 {
		t.Fatalf("unexpected degraded status: %+v", resDeg.Flavors[0])
	}

	// Reserve 28 GPUs (> 24 schedulable) => Oversubscribed.
	ws[0].Spec.Compute.Guarantees[0].GuaranteedGPUs = 28
	resOver := ComputeClusterCapacity(ClusterCapacityOptions{DefaultHotSpareNodes: 1}, nodes, pools, ws)
	if resOver.InvariantHeld || resOver.Phase != "Oversubscribed" {
		t.Fatalf("expected Oversubscribed, got %+v", resOver)
	}
}

func TestBuildWorkspaceQueuesWaterfallAndThreshold(t *testing.T) {
	nodes := []corev1.Node{makeReadyH800Node("h800-01")}
	pools := []v1.ResourcePool{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"},
			Spec:       v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true, Provisioning: v1.ResourcePoolProvisioningOnDemand},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "tidal-h800"},
			Spec: v1.ResourcePoolSpec{
				GPUModel:     "h800",
				RDMA:         true,
				Provisioning: v1.ResourcePoolProvisioningTidal,
				Tidal:        &v1.ResourcePoolTidalSpec{},
			},
			Status: v1.ResourcePoolStatus{
				AvailabilityState: v1.ResourcePoolAvailabilityStateOnline,
				SchedulableNodes:  1,
				SchedulableGPU:    8,
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "iaas-h800"},
			Spec: v1.ResourcePoolSpec{
				GPUModel:     "h800",
				RDMA:         true,
				Provisioning: v1.ResourcePoolProvisioningIaaSSpot,
				IaaSSpot: &v1.ResourcePoolIaaSSpotSpec{
					CapGPUs:        16,
					AdmissionCheck: "kueue-provisioning",
				},
			},
		},
	}
	allowTrue := true
	borrow := int32(4)
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-llm"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Guarantees: []v1.WorkspaceComputeQuota{{
					GPUModel:        "h800",
					RDMA:            true,
					GuaranteedGPUs:  4,
					BorrowLimitGPUs: &borrow,
				}},
				Spot: &v1.WorkspaceSpotQuota{
					Enabled:             &allowTrue,
					AllowTidal:          &allowTrue,
					AllowIaaSSpot:       &allowTrue,
					BorrowLimitByFamily: map[string]int32{"h800-rdma": 16},
				},
				SubQueues: []v1.WorkspaceSubQueue{{
					Name:                "eval",
					QueueClass:          "OnDemand",
					BorrowLimitByFamily: map[string]int32{"h800-rdma": 2},
				}},
			},
		},
	}

	capRes := ComputeClusterCapacity(ClusterCapacityOptions{}, nodes, pools, []v1.Workspace{*ws})
	qs := BuildWorkspaceQueues(ws, &capRes, pools)
	if len(qs) != 3 {
		t.Fatalf("expected 3 queues (ondemand, spot, eval), got %d", len(qs))
	}

	od := qs[0]
	if od.Name != naming.OndemandQueueName || od.Cohort != naming.RootCohort {
		t.Fatalf("unexpected ondemand queue: %+v", od)
	}
	if od.BorrowMaxPriorityThreshold == nil || *od.BorrowMaxPriorityThreshold != -100 {
		t.Fatalf("expected -100 borrow threshold, got %+v", od.BorrowMaxPriorityThreshold)
	}
	if len(od.Flavors) != 1 || od.Flavors[0].Name != "h800-rdma-ondemand" || od.Flavors[0].NominalGPU != 4 {
		t.Fatalf("unexpected ondemand flavors: %+v", od.Flavors)
	}

	sp := qs[1]
	if sp.Name != naming.SpotQueueName || len(sp.Flavors) != 3 {
		t.Fatalf("expected 3 waterfall spot flavors, got %+v", sp)
	}
	if sp.Flavors[0].Name != "h800-rdma-ondemand" || sp.Flavors[1].Name != "h800-rdma-tidal" || sp.Flavors[2].Name != "h800-rdma-iaas-spot" {
		t.Fatalf("unexpected spot waterfall order: %+v", sp.Flavors)
	}
	if len(sp.AdmissionChecks) != 1 || sp.AdmissionChecks[0].Name != "kueue-provisioning" {
		t.Fatalf("expected admissionCheck on spot queue, got %+v", sp.AdmissionChecks)
	}
}

func TestBuildWorkspaceQueuesRestrictedToResourcePools(t *testing.T) {
	nodes := []corev1.Node{makeReadyH800Node("h800-01")}
	pools := []v1.ResourcePool{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"},
			Spec:       v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true, Provisioning: v1.ResourcePoolProvisioningOnDemand},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "elastic-a100"},
			Spec:       v1.ResourcePoolSpec{GPUModel: "a100", Provisioning: v1.ResourcePoolProvisioningOnDemand},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "tidal-h800"},
			Spec: v1.ResourcePoolSpec{
				GPUModel: "h800", RDMA: true,
				Provisioning: v1.ResourcePoolProvisioningTidal, Tidal: &v1.ResourcePoolTidalSpec{},
			},
			Status: v1.ResourcePoolStatus{AvailabilityState: v1.ResourcePoolAvailabilityStateOnline, SchedulableGPU: 8},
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

	open := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "open"}}
	qs := BuildWorkspaceQueues(open, &capRes, pools)
	if got := flavorNames(qs[0].Flavors); !slices.Equal(got, []string{"a100-ondemand", "h800-rdma-ondemand"}) {
		t.Fatalf("unrestricted ondemand flavors = %v", got)
	}

	// Only the h800 on-demand pool: no a100, and no tidal even though spot allows it.
	limited := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "limited"},
		Spec:       v1.WorkspaceSpec{ResourcePools: []string{"elastic-h800-rdma"}},
	}
	qs = BuildWorkspaceQueues(limited, &capRes, pools)
	if got := flavorNames(qs[0].Flavors); !slices.Equal(got, []string{"h800-rdma-ondemand"}) {
		t.Fatalf("restricted ondemand flavors = %v", got)
	}
	if got := flavorNames(qs[1].Flavors); !slices.Equal(got, []string{"h800-rdma-ondemand"}) {
		t.Fatalf("restricted spot flavors = %v", got)
	}

	// Only the tidal pool: spot gets tidal, on-demand falls back to the CPU flavor.
	tidalOnly := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "tidal-only"},
		Spec:       v1.WorkspaceSpec{ResourcePools: []string{"tidal-h800"}},
	}
	qs = BuildWorkspaceQueues(tidalOnly, &capRes, pools)
	if got := flavorNames(qs[0].Flavors); !slices.Equal(got, []string{"cpu-ondemand"}) {
		t.Fatalf("tidal-only ondemand flavors = %v", got)
	}
	if got := flavorNames(qs[1].Flavors); !slices.Equal(got, []string{"h800-rdma-tidal"}) {
		t.Fatalf("tidal-only spot flavors = %v", got)
	}
}
