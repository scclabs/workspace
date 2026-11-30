package resourcepool

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
)

func TestCronAndTidalEvaluation(t *testing.T) {
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	preDrain := int32(900)
	spec := &v1.ResourcePoolAvailabilitySpec{
		Kind:            v1.ResourcePoolAvailabilityTidal,
		DesiredState:    v1.ResourcePoolDesiredAuto,
		Timezone:        "Asia/Shanghai",
		OnlineCron:      "0 21 * * *",
		DrainStartCron:  "30 7 * * *",
		OfflineCron:     "0 8 * * *",
		PreDrainSeconds: &preDrain,
	}

	atNight := time.Date(2026, 11, 10, 22, 0, 0, 0, shanghai)
	evalNight := EvaluateTidalAvailability(spec, atNight, 2, 1)
	if !evalNight.WindowOpen || evalNight.State != v1.ResourcePoolAvailabilityStateOnline {
		t.Fatalf("expected Online at 22:00, got %+v", evalNight)
	}

	atPreDrain := time.Date(2026, 11, 11, 7, 35, 0, 0, shanghai)
	evalPre := EvaluateTidalAvailability(spec, atPreDrain, 2, 1)
	if evalPre.WindowOpen || evalPre.State != v1.ResourcePoolAvailabilityStatePreDrain {
		t.Fatalf("expected PreDrain at 07:35, got %+v", evalPre)
	}

	atDrainActive := time.Date(2026, 11, 11, 7, 50, 0, 0, shanghai)
	evalDrain := EvaluateTidalAvailability(spec, atDrainActive, 2, 2)
	if evalDrain.State != v1.ResourcePoolAvailabilityStateDraining || evalDrain.Drained {
		t.Fatalf("expected Draining at 07:50 with active workloads, got %+v", evalDrain)
	}

	evalDrained := EvaluateTidalAvailability(spec, atDrainActive, 2, 0)
	if evalDrained.State != v1.ResourcePoolAvailabilityStateDrained || !evalDrained.Drained {
		t.Fatalf("expected Drained at 07:50 with 0 workloads, got %+v", evalDrained)
	}

	atDay := time.Date(2026, 11, 11, 12, 0, 0, 0, shanghai)
	evalDay := EvaluateTidalAvailability(spec, atDay, 0, 0)
	if evalDay.State != v1.ResourcePoolAvailabilityStateOffline || !evalDay.Drained {
		t.Fatalf("expected Offline at 12:00 with 0 nodes, got %+v", evalDay)
	}
}

func TestEffectivePoolSpecAndReconcileNodeTaints(t *testing.T) {
	rp := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "tidal-h800"},
		Spec: v1.ResourcePoolSpec{
			NodeSelector: map[string]string{"pool": "tidal-h800"},
			Availability: &v1.ResourcePoolAvailabilitySpec{Kind: v1.ResourcePoolAvailabilityTidal},
		},
	}
	eff := EffectivePoolSpec(rp)
	if EffectiveProvisioning(&eff) != naming.ProvisioningTidal {
		t.Fatalf("EffectiveProvisioning = %q, want tidal", EffectiveProvisioning(&eff))
	}
	if len(eff.Taints) != 1 || eff.Taints[0].Key != naming.TaintTidalPool || eff.Taints[0].Value != "tidal-h800" {
		t.Fatalf("expected synthesized tidal taint, got %+v", eff.Taints)
	}

	existing := []corev1.Taint{
		{Key: "admin-custom", Value: "keep", Effect: corev1.TaintEffectNoSchedule},
		{Key: "old-pool", Value: "v1", Effect: corev1.TaintEffectNoSchedule},
	}
	prev := []v1.ResourcePoolTaint{{Key: "old-pool", Value: "v1", Effect: "NoSchedule"}}
	next := ReconcileNodeTaints(existing, prev, eff.Taints, nil)
	if len(next) != 2 || next[0].Key != "admin-custom" || next[1].Key != naming.TaintTidalPool {
		t.Fatalf("unexpected reconciled taints: %+v", next)
	}
}

func TestSummarizeNodeAllocationAndReclaimable(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-01"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:       resource.MustParse("64"),
				corev1.ResourceMemory:    resource.MustParse("512Gi"),
				instancetype.ResourceGPU: resource.MustParse("8"),
			},
		},
	}
	spotPrio := int32(-1000)
	pods := []corev1.Pod{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "od-job"},
			Spec: corev1.PodSpec{
				NodeName: "gpu-01",
				Containers: []corev1.Container{{
					Name: "c",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:       resource.MustParse("16"),
							corev1.ResourceMemory:    resource.MustParse("128Gi"),
							instancetype.ResourceGPU: resource.MustParse("4"),
						},
					},
				}},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "spot-job", Labels: map[string]string{naming.LabelQueueClass: "Spot"}},
			Spec: corev1.PodSpec{
				NodeName: "gpu-01",
				Priority: &spotPrio,
				Containers: []corev1.Container{{
					Name: "c",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:       resource.MustParse("8"),
							corev1.ResourceMemory:    resource.MustParse("64Gi"),
							instancetype.ResourceGPU: resource.MustParse("2"),
						},
					},
				}},
			},
		},
	}
	stats, slot := SummarizeNodeAllocation(node, pods, true)
	if stats.AllocGPU != 6 || stats.ReclaimGPU != 2 || slot.FreeGPU != 2 || slot.ReclaimableSpotGPU != 2 {
		t.Fatalf("unexpected node stats=%+v slot=%+v", stats, slot)
	}
	if slot.FreeCPU != 40 || slot.ReclaimableSpotCPU != 8 || slot.FreeMemoryGiB != 320 || slot.ReclaimableSpotMemoryGiB != 64 {
		t.Fatalf("unexpected CPU/Mem slot accounting: %+v", slot)
	}
}
