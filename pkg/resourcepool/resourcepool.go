// Package resourcepool provides pure physical ResourcePool helpers:
// provisioning classification, ownership-tracked node taint reconciliation,
// Tidal availability evaluation, and per-node capacity/slot accounting.
package resourcepool

import (
	"encoding/json"
	"strings"

	corev1 "k8s.io/api/core/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
)

const (
	valueTrue = "true"
	gib       = int64(1) << 30
	milliCore = int64(1000)
)

// EffectiveProvisioning resolves the canonical provisioning tier of spec
// ("ondemand", "tidal", "iaas-spot", or "shared-devbox").
func EffectiveProvisioning(spec *v1.ResourcePoolSpec) string {
	if spec == nil {
		return naming.ProvisioningOnDemand
	}
	if p := strings.TrimSpace(spec.Provisioning); p != "" {
		return p
	}
	if IsTidalPoolSpec(spec) {
		return naming.ProvisioningTidal
	}
	return naming.ProvisioningOnDemand
}

// EffectivePoolSpec returns a copy of pool.Spec with implicit provisioning taints
// materialized when nodeSelector is configured.
func EffectivePoolSpec(pool *v1.ResourcePool) v1.ResourcePoolSpec {
	if pool == nil {
		return v1.ResourcePoolSpec{}
	}
	out := *pool.Spec.DeepCopy()
	if len(out.NodeSelector) == 0 {
		return out
	}
	switch EffectiveProvisioning(&out) {
	case naming.ProvisioningTidal:
		out.Taints = appendPoolTaintIfMissing(out.Taints, naming.TaintTidalPool, pool.Name)
	case naming.ProvisioningIaaSSpot:
		out.Taints = appendPoolTaintIfMissing(out.Taints, naming.TaintIaaSSpotPool, valueTrue)
	case naming.ProvisioningSharedDevBox:
		out.Taints = appendPoolTaintIfMissing(out.Taints, naming.TaintSharedDevBox, valueTrue)
	}
	return out
}

func appendPoolTaintIfMissing(taints []v1.ResourcePoolTaint, key, value string) []v1.ResourcePoolTaint {
	for _, t := range taints {
		if t.Key == key && t.Value == value {
			return taints
		}
	}
	return append(taints, v1.ResourcePoolTaint{
		Key:    key,
		Value:  value,
		Effect: string(corev1.TaintEffectNoSchedule),
	})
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

// IsReclaimableSpotPod reports whether a pod is low-priority Spot/Tidal capacity
// that OnDemand workloads may preempt and reclaim.
func IsReclaimableSpotPod(p *corev1.Pod) bool {
	if p == nil {
		return false
	}
	if strings.EqualFold(p.Labels[naming.LabelQueueClass], "Spot") {
		return true
	}
	if p.Spec.PriorityClassName == naming.PrioritySpotOpportunistic ||
		p.Spec.PriorityClassName == naming.PriorityTidalBatch {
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

// SummarizeNodeAllocation computes allocated and reclaimable resources on node across pods.
func SummarizeNodeAllocation(
	node *corev1.Node, pods []corev1.Pod, isOnDemandPool bool,
) (NodeAllocationStats, v1.ResourcePoolNodeSlot) {
	var (
		stats           NodeAllocationStats
		usedMilliCPU    int64
		reclaimMilliCPU int64
		usedMemBytes    int64
		reclaimMemBytes int64
	)
	for i := range pods {
		p := &pods[i]
		if node == nil || p.Spec.NodeName != node.Name {
			continue
		}
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		gpuReq, milliCPU, memBytes := instancetype.PodEffectiveRequests(p)
		stats.AllocGPU += gpuReq
		usedMilliCPU += milliCPU
		usedMemBytes += memBytes
		if isOnDemandPool && IsReclaimableSpotPod(p) {
			stats.ReclaimGPU += gpuReq
			reclaimMilliCPU += milliCPU
			reclaimMemBytes += memBytes
		}
	}
	if usedMilliCPU > 0 {
		stats.UsedCPU = int32((usedMilliCPU + milliCore - 1) / milliCore)
	}
	if reclaimMilliCPU > 0 {
		stats.ReclaimCPU = int32((reclaimMilliCPU + milliCore - 1) / milliCore)
	}
	if usedMemBytes > 0 {
		stats.UsedMemGiB = int32((usedMemBytes + gib - 1) >> 30)
	}
	if reclaimMemBytes > 0 {
		stats.ReclaimMemGiB = int32((reclaimMemBytes + gib - 1) >> 30)
	}

	if node == nil {
		return stats, v1.ResourcePoolNodeSlot{}
	}
	totalGPU := instancetype.NodeGPUCount(node)
	totalCPU := int32(instancetype.NodeResource(node, corev1.ResourceCPU))
	totalMemGiB := int32(instancetype.NodeResource(node, corev1.ResourceMemory) / gib)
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
