package resourcepool

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
)

func TestReconcileNodeTaints(t *testing.T) {
	want := []v1.ResourcePoolTaint{{Key: naming.TaintDedicatedPool, Value: "team-a", Effect: "NoSchedule"}}
	existing := []corev1.Taint{
		{Key: "admin-custom", Value: "keep", Effect: corev1.TaintEffectNoSchedule},
		{Key: "old-pool", Value: "v1", Effect: corev1.TaintEffectNoSchedule},
	}
	prev := []v1.ResourcePoolTaint{{Key: "old-pool", Value: "v1", Effect: "NoSchedule"}}
	next := ReconcileNodeTaints(existing, prev, want, nil)
	if len(next) != 2 || next[0].Key != "admin-custom" || next[1].Key != naming.TaintDedicatedPool {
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
	stats, slot := SummarizeNodeAllocationWithGPU(node, pods)
	if stats.AllocGPU != 6 || stats.ReclaimGPU != 2 || slot.FreeGPU != 2 || slot.ReclaimableSpotGPU != 2 {
		t.Fatalf("unexpected node stats=%+v slot=%+v", stats, slot)
	}
	if slot.FreeCPU != 40 || slot.ReclaimableSpotCPU != 8 || slot.FreeMemoryGiB != 320 || slot.ReclaimableSpotMemoryGiB != 64 {
		t.Fatalf("unexpected CPU/Mem slot accounting: %+v", slot)
	}
}

func TestSummarizeNodeAllocationWithExtraGPUResources(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gcu-01"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("64"),
				corev1.ResourceMemory: resource.MustParse("256Gi"),
				"enflame.com/gcu":     resource.MustParse("8"),
			},
		},
	}
	pods := []corev1.Pod{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "od-gcu"},
			Spec: corev1.PodSpec{
				NodeName: "gcu-01",
				Containers: []corev1.Container{{
					Name: "c",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							"enflame.com/gcu": resource.MustParse("3"),
						},
					},
				}},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "spot-gcu",
				Labels: map[string]string{naming.LabelQueueClass: "Spot"},
			},
			Spec: corev1.PodSpec{
				NodeName: "gcu-01",
				Containers: []corev1.Container{{
					Name: "c",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							"enflame.com/gcu": resource.MustParse("2"),
						},
					},
				}},
			},
		},
	}

	stats, slot := SummarizeNodeAllocationWithGPU(node, pods, "enflame.com/gcu")
	if stats.AllocGPU != 5 || stats.ReclaimGPU != 2 || slot.FreeGPU != 3 || slot.ReclaimableSpotGPU != 2 {
		t.Fatalf("unexpected custom GPU stats=%+v slot=%+v", stats, slot)
	}
}

func BenchmarkSummarizeNodeAllocation_64Pods(b *testing.B) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-01"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:       resource.MustParse("128"),
				corev1.ResourceMemory:    resource.MustParse("1024Gi"),
				instancetype.ResourceGPU: resource.MustParse("8"),
			},
		},
	}
	pods := make([]corev1.Pod, 64)
	for i := range pods {
		lbls := map[string]string{}
		if i%4 == 0 {
			lbls[naming.LabelQueueClass] = "Spot"
		}
		pods[i] = corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Labels: lbls},
			Spec: corev1.PodSpec{
				NodeName: "gpu-01",
				Containers: []corev1.Container{{
					Name: "c",
					Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
						corev1.ResourceCPU:       resource.MustParse("1"),
						corev1.ResourceMemory:    resource.MustParse("8Gi"),
						instancetype.ResourceGPU: resource.MustParse("1"),
					}},
				}},
			},
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		stats, slot := SummarizeNodeAllocationWithGPU(node, pods)
		if stats.AllocGPU != 64 || slot.Node != "gpu-01" {
			b.Fatalf("unexpected stats=%+v slot=%+v", stats, slot)
		}
	}
}

func TestNodeHardwareUnhealthyConditionsAndLabels(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "gpu-xid",
			Labels: map[string]string{"scclabs.dev/hw-degraded": "true"},
		},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
			{Type: "XidError", Status: corev1.ConditionTrue},
			{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
		}},
	}
	hc := &v1.ResourcePoolHealthCheck{
		UnhealthyNodeConditions: []v1.ResourcePoolNodeCondition{{Type: "XidError"}},
	}
	if !NodeHardwareUnhealthy(node, hc) {
		t.Fatalf("expected default True condition status to mark node unhealthy")
	}

	hc = &v1.ResourcePoolHealthCheck{
		UnhealthyNodeConditions: []v1.ResourcePoolNodeCondition{{Type: "XidError", Status: "False"}},
	}
	if NodeHardwareUnhealthy(node, hc) {
		t.Fatalf("condition status mismatch must stay healthy")
	}

	hc = &v1.ResourcePoolHealthCheck{UnhealthyNodeLabels: map[string]string{"scclabs.dev/hw-degraded": "true"}}
	if !NodeHardwareUnhealthy(node, hc) {
		t.Fatalf("expected matching label to mark node unhealthy")
	}
	if NodeHardwareUnhealthy(node, nil) {
		t.Fatalf("nil health check must never flag a node")
	}
}

func TestNodeExcludedFromSchedulableHonorsManagedTaint(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-tainted"},
		Spec: corev1.NodeSpec{Taints: []corev1.Taint{{
			Key:    naming.TaintHardwareUnhealthy,
			Value:  "true",
			Effect: corev1.TaintEffectNoSchedule,
		}}},
	}
	if !NodeExcludedFromSchedulable(node, nil) {
		t.Fatalf("node carrying the hardware-unhealthy taint must be excluded")
	}
	if NodeExcludedFromSchedulable(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "healthy"}}, nil) {
		t.Fatalf("healthy node must stay schedulable")
	}
}

func TestReconcileNodeTaintsRemovesHardwareUnhealthyOnRecovery(t *testing.T) {
	unhealthy := NodeHardwareUnhealthyTaint()
	existing := []corev1.Taint{
		{Key: "admin-custom", Value: "keep", Effect: corev1.TaintEffectNoSchedule},
		{Key: unhealthy.Key, Value: unhealthy.Value, Effect: corev1.TaintEffectNoSchedule},
	}
	next := ReconcileNodeTaints(existing, []v1.ResourcePoolTaint{unhealthy}, nil, nil)
	if len(next) != 1 || next[0].Key != "admin-custom" {
		t.Fatalf("expected only the admin taint to remain, got %+v", next)
	}
}
