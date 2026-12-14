// Package resourcepool provides pure physical ResourcePool helpers:
// ownership-tracked node taint reconciliation and per-node capacity/slot accounting.
package resourcepool

import (
	"encoding/json"
	"math"
	"strings"

	corev1 "k8s.io/api/core/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
)

func saturatingAddInt32(a, b int32) int32 {
	sum := int64(a) + int64(b)
	if sum <= 0 {
		return 0
	}
	if sum > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(sum)
}

func clampInt32(v int64) int32 {
	if v <= 0 {
		return 0
	}
	if v > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(v)
}

const (
	gib       = int64(1) << 30
	milliCore = int64(1000)
)

// NodeHardwareUnhealthy reports whether node is flagged hardware-degraded by the
// ResourcePool health check, either through a matching Node condition or a
// matching Node label. A nil health check never flags a node.
func NodeHardwareUnhealthy(node *corev1.Node, hc *v1.ResourcePoolHealthCheck) bool {
	if node == nil || hc == nil {
		return false
	}
	for i := range hc.UnhealthyNodeConditions {
		matcher := hc.UnhealthyNodeConditions[i]
		want := matcher.Status
		if want == "" {
			want = string(corev1.ConditionTrue)
		}
		for _, cond := range node.Status.Conditions {
			if cond.Type == corev1.NodeConditionType(matcher.Type) && string(cond.Status) == want {
				if matcher.Reason == "" || cond.Reason == matcher.Reason {
					return true
				}
			}
		}
	}
	for key, want := range hc.UnhealthyNodeLabels {
		if got, ok := node.Labels[key]; ok && got == want {
			return true
		}
	}
	return false
}

// NodeHardwareUnhealthyTaint returns the NoSchedule taint applied to unhealthy nodes
// when autoTaintUnhealthy is enabled.
func NodeHardwareUnhealthyTaint() v1.ResourcePoolTaint {
	return v1.ResourcePoolTaint{
		Key:    naming.TaintHardwareUnhealthy,
		Value:  "true",
		Effect: string(corev1.TaintEffectNoSchedule),
	}
}

// NodeExcludedFromSchedulable reports whether node must be treated as hardware
// unavailable for pool capacity accounting: either the pool health check flags it
// or it already carries the operator-managed hardware-unhealthy taint.
func NodeExcludedFromSchedulable(node *corev1.Node, hc *v1.ResourcePoolHealthCheck) bool {
	if node == nil {
		return true
	}
	if instancetype.NodeHasTaintKey(node, naming.TaintHardwareUnhealthy) {
		return true
	}
	return NodeHardwareUnhealthy(node, hc)
}

// ParseManagedPoolTaints decodes the per-pool taint ownership JSON annotation on a Node.
func ParseManagedPoolTaints(raw string) map[string][]v1.ResourcePoolTaint {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out map[string][]v1.ResourcePoolTaint
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil
	}
	return out
}

// SetManagedPoolTaints updates or clears AnnotationManagedPoolTaints on node.
func SetManagedPoolTaints(node *corev1.Node, managed map[string][]v1.ResourcePoolTaint) {
	if node == nil {
		return
	}
	if len(managed) == 0 {
		if node.Annotations != nil {
			delete(node.Annotations, naming.AnnotationManagedPoolTaints)
		}
		return
	}
	raw, err := json.Marshal(managed)
	if err != nil {
		return
	}
	if node.Annotations == nil {
		node.Annotations = map[string]string{}
	}
	node.Annotations[naming.AnnotationManagedPoolTaints] = string(raw)
}

// ReconcileNodeTaints updates existing node taints for one ResourcePool while
// preserving administrator taints and taints owned by other pools.
func ReconcileNodeTaints(
	existing []corev1.Taint,
	prev []v1.ResourcePoolTaint,
	want []v1.ResourcePoolTaint,
	otherManaged map[string][]v1.ResourcePoolTaint,
) []corev1.Taint {
	taintOwnedElsewhere := func(t corev1.Taint) bool {
		for _, pt := range want {
			if SameTaint(t, pt) {
				return true
			}
		}
		for _, list := range otherManaged {
			for _, pt := range list {
				if SameTaint(t, pt) {
					return true
				}
			}
		}
		return false
	}
	wasPrev := func(t corev1.Taint) bool {
		for _, pt := range prev {
			if SameTaint(t, pt) {
				return true
			}
		}
		return false
	}

	out := make([]corev1.Taint, 0, len(existing)+len(want))
	for _, t := range existing {
		if wasPrev(t) && !taintOwnedElsewhere(t) {
			continue
		}
		out = append(out, t)
	}
	for _, pt := range want {
		found := false
		for _, t := range out {
			if SameTaint(t, pt) {
				found = true
				break
			}
		}
		if !found {
			eff := corev1.TaintEffect(pt.Effect)
			if eff == "" {
				eff = corev1.TaintEffectNoSchedule
			}
			out = append(out, corev1.Taint{
				Key:    pt.Key,
				Value:  pt.Value,
				Effect: eff,
			})
		}
	}
	return out
}

// SameTaint reports whether a corev1.Taint matches a ResourcePoolTaint.
func SameTaint(a corev1.Taint, b v1.ResourcePoolTaint) bool {
	eff := b.Effect
	if eff == "" {
		eff = string(corev1.TaintEffectNoSchedule)
	}
	return a.Key == b.Key && a.Value == b.Value && string(a.Effect) == eff
}

// IsReclaimableSpotPod reports whether a pod is low-priority Spot capacity
// that OnDemand workloads may preempt and reclaim.
func IsReclaimableSpotPod(p *corev1.Pod) bool {
	if p == nil {
		return false
	}
	if p.Spec.PriorityClassName == naming.PrioritySpot {
		return true
	}
	if p.Labels["kueue.x-k8s.io/queue-name"] == naming.SpotQueueName ||
		p.Labels["kueue.x-k8s.io/local-queue-name"] == naming.SpotQueueName ||
		p.Labels[naming.LabelKueuePriorityClass] == naming.WorkloadPrioritySpot {
		return true
	}
	if qc := p.Labels[naming.LabelQueueClass]; qc == "Spot" || strings.EqualFold(qc, "Spot") {
		return true
	}
	if p.Spec.Priority != nil && *p.Spec.Priority <= naming.DefaultBorrowMaxPriorityThreshold {
		return true
	}
	return false
}

// NodeAllocationStats summarizes active and reclaimable pod resource requests on a Node.
type NodeAllocationStats struct {
	AllocGPU      int32
	ReclaimGPU    int32
	UsedCPU       int32
	ReclaimCPU    int32
	UsedMemGiB    int32
	ReclaimMemGiB int32
}

// SummarizeNodeFromTotals computes a node's allocation stats and discrete free-capacity slot
// from pre-aggregated pod request totals (shared by NodeAccountingStore and SummarizeNodeAllocationWithGPU).
func SummarizeNodeFromTotals(
	node *corev1.Node,
	allocGPU, reclaimGPU int32,
	usedMilliCPU, reclaimMilliCPU, usedMemBytes, reclaimMemBytes int64,
	extraGPUResources ...string,
) (NodeAllocationStats, v1.ResourcePoolNodeSlot) {
	if node == nil {
		return NodeAllocationStats{}, v1.ResourcePoolNodeSlot{}
	}
	stats := NodeAllocationStats{
		AllocGPU:   max(allocGPU, 0),
		ReclaimGPU: max(reclaimGPU, 0),
	}
	if usedMilliCPU > 0 {
		stats.UsedCPU = clampInt32((usedMilliCPU + milliCore - 1) / milliCore)
	}
	if reclaimMilliCPU > 0 {
		stats.ReclaimCPU = clampInt32((reclaimMilliCPU + milliCore - 1) / milliCore)
	}
	if usedMemBytes > 0 {
		stats.UsedMemGiB = clampInt32((usedMemBytes + gib - 1) >> 30)
	}
	if reclaimMemBytes > 0 {
		stats.ReclaimMemGiB = clampInt32((reclaimMemBytes + gib - 1) >> 30)
	}

	totalGPU := instancetype.NodeGPUCountWithExtra(node, extraGPUResources...)
	// Floor fractional allocatable CPU millicores so we never overstate whole-core capacity.
	totalCPU := clampInt32(instancetype.NodeResourceMilli(node, corev1.ResourceCPU) / milliCore)
	totalMemGiB := clampInt32(instancetype.NodeResource(node, corev1.ResourceMemory) / gib)
	availGPU := max(totalGPU-stats.AllocGPU, 0)
	slot := v1.ResourcePoolNodeSlot{
		Node:               node.Name,
		TotalCPU:           totalCPU,
		TotalMemoryGiB:     totalMemGiB,
		FreeGPU:            availGPU,
		ReclaimableSpotGPU: stats.ReclaimGPU,
	}
	if totalCPU > 0 {
		slot.FreeCPU = max(totalCPU-stats.UsedCPU, 0)
		slot.ReclaimableSpotCPU = stats.ReclaimCPU
	}
	if totalMemGiB > 0 {
		slot.FreeMemoryGiB = max(totalMemGiB-stats.UsedMemGiB, 0)
		slot.ReclaimableSpotMemoryGiB = stats.ReclaimMemGiB
	}
	return stats, slot
}

// SummarizeNodeAllocationWithGPU computes allocated and reclaimable resources on node across pods,
// recognizing optional platform-configured multi-vendor GPU extended resource names.
func SummarizeNodeAllocationWithGPU(
	node *corev1.Node, pods []corev1.Pod, extraGPUResources ...string,
) (NodeAllocationStats, v1.ResourcePoolNodeSlot) {
	if node == nil {
		return NodeAllocationStats{}, v1.ResourcePoolNodeSlot{}
	}
	var (
		allocGPU        int32
		reclaimGPU      int32
		usedMilliCPU    int64
		reclaimMilliCPU int64
		usedMemBytes    int64
		reclaimMemBytes int64
	)
	nodeName := node.Name
	for i := range pods {
		p := &pods[i]
		if p.Spec.NodeName != nodeName {
			continue
		}
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		gpuReq, milliCPU, memBytes := instancetype.PodEffectiveRequestsWithExtra(p, extraGPUResources...)
		allocGPU = saturatingAddInt32(allocGPU, gpuReq)
		usedMilliCPU += milliCPU
		usedMemBytes += memBytes
		if IsReclaimableSpotPod(p) {
			reclaimGPU = saturatingAddInt32(reclaimGPU, gpuReq)
			reclaimMilliCPU += milliCPU
			reclaimMemBytes += memBytes
		}
	}
	return SummarizeNodeFromTotals(
		node, allocGPU, reclaimGPU,
		usedMilliCPU, reclaimMilliCPU, usedMemBytes, reclaimMemBytes,
		extraGPUResources...,
	)
}
