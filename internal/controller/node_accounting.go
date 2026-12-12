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
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/resourcepool"
)

const (
	accountingMilliCore = int64(1000)
	accountingGiB       = int64(1) << 30

	// MaxUnhealthyNodeNames caps ResourcePool.status.unhealthyNodeNames so a wide
	// hardware incident never inflates the object past etcd size limits.
	MaxUnhealthyNodeNames = 20
)

// PoolNodeSchedulable reports whether node can host new Pods for a ResourcePool:
// Ready, uncordoned, not warming, and not excluded by the pool hardware health check.
func PoolNodeSchedulable(node *corev1.Node, ready, warming bool, hc *v1.ResourcePoolHealthCheck) bool {
	if node == nil || !ready || node.Spec.Unschedulable || warming {
		return false
	}
	return !resourcepool.NodeExcludedFromSchedulable(node, hc)
}

// NodeHardwareUnhealthy reports whether node is flagged by the pool health check or
// already carries the operator-managed hardware-unhealthy taint.
func NodeHardwareUnhealthy(node *corev1.Node, hc *v1.ResourcePoolHealthCheck) bool {
	if node == nil {
		return false
	}
	if resourcepool.NodeHardwareUnhealthy(node, hc) {
		return true
	}
	return instancetype.NodeHasTaintKey(node, naming.TaintHardwareUnhealthy)
}

// appendUnhealthyNodeName records name in the bounded status list.
func appendUnhealthyNodeName(names []string, name string) []string {
	if len(names) >= MaxUnhealthyNodeNames || name == "" {
		return names
	}
	return append(names, name)
}

// podSummary stores the compact (~48 byte) accounting footprint of one active
// scheduled Pod keyed by Pod UID inside NodeAccountingStore.
type podSummary struct {
	nodeName    string
	milliCPU    int64
	memBytes    int64
	gpuCount    int64
	reclaimable bool
	active      bool
}

// NodeAccounting holds O(1)-maintained aggregated Pod requests for one Node.
type NodeAccounting struct {
	UsedMilliCPU    int64
	UsedMemBytes    int64
	UsedGPUs        int64
	ReclaimMilliCPU int64
	ReclaimMemBytes int64
	ReclaimableGPUs int64
	PodCount        int32
}

// NodeAccountingStore maintains incremental O(1) per-node Pod CPU, memory, and
// GPU totals via Kubernetes Pod informer event handlers, avoiding O(Pods) cache
// scans and PodRequests map allocations inside ResourcePoolReconciler.
type NodeAccountingStore struct {
	extraGPUs atomic.Pointer[[]string]

	mu     sync.RWMutex
	byUID  map[types.UID]podSummary
	byNode map[string]NodeAccounting
}

// NewNodeAccountingStore creates an empty incremental Pod accounting store.
func NewNodeAccountingStore(extraGPUResources ...string) *NodeAccountingStore {
	s := &NodeAccountingStore{
		byUID:  make(map[types.UID]podSummary),
		byNode: make(map[string]NodeAccounting),
	}
	if len(extraGPUResources) > 0 {
		s.SetExtraGPUResources(extraGPUResources)
	}
	return s
}

// SetExtraGPUResources updates the optional custom GPU extended resource names
// recognized on subsequent Pod accounting events.
func (s *NodeAccountingStore) SetExtraGPUResources(extra []string) {
	if s == nil {
		return
	}
	cp := slices.Clone(extra)
	s.extraGPUs.Store(&cp)
}

// ResyncPods rebuilds the incremental per-node accounting tables from pods using
// the store's current extra GPU resource list. Call this after SetExtraGPUResources
// changes so already-cached Pods are re-summarized under the updated GPU names.
func (s *NodeAccountingStore) ResyncPods(pods []corev1.Pod) {
	if s == nil {
		return
	}
	extra := s.loadExtraGPUs()
	byUID := make(map[types.UID]podSummary, len(pods))
	byNode := make(map[string]NodeAccounting)
	for i := range pods {
		p := &pods[i]
		sum := summarizePod(p, extra)
		if !sum.active {
			continue
		}
		uid := podKey(p)
		byUID[uid] = sum
		acc := byNode[sum.nodeName]
		applySummaryDelta(&acc, sum, +1)
		byNode[sum.nodeName] = acc
	}
	s.mu.Lock()
	s.byUID = byUID
	s.byNode = byNode
	s.mu.Unlock()
}

func (s *NodeAccountingStore) loadExtraGPUs() []string {
	if p := s.extraGPUs.Load(); p != nil {
		return *p
	}
	return nil
}

// AttachToManager registers this store as a ResourceEventHandler on mgr's Pod informer.
func (s *NodeAccountingStore) AttachToManager(ctx context.Context, mgr ctrl.Manager) error {
	if s == nil || mgr == nil {
		return nil
	}
	inf, err := mgr.GetCache().GetInformer(ctx, &corev1.Pod{})
	if err != nil {
		return fmt.Errorf("get pod informer for node accounting: %w", err)
	}
	if _, err := inf.AddEventHandler(s); err != nil {
		return fmt.Errorf("register pod accounting handler: %w", err)
	}
	return nil
}

// OnAdd implements cache.ResourceEventHandler.
func (s *NodeAccountingStore) OnAdd(obj any, _ bool) {
	if pod := extractPodFromEvent(obj); pod != nil {
		s.UpsertPod(pod)
	}
}

// OnUpdate implements cache.ResourceEventHandler.
func (s *NodeAccountingStore) OnUpdate(_, newObj any) {
	if pod := extractPodFromEvent(newObj); pod != nil {
		s.UpsertPod(pod)
	}
}

// OnDelete implements cache.ResourceEventHandler.
func (s *NodeAccountingStore) OnDelete(obj any) {
	if pod := extractPodFromEvent(obj); pod != nil {
		s.DeletePod(podKey(pod))
	}
}

func extractPodFromEvent(obj any) *corev1.Pod {
	switch v := obj.(type) {
	case *corev1.Pod:
		return v
	case toolscache.DeletedFinalStateUnknown:
		if p, ok := v.Obj.(*corev1.Pod); ok {
			return p
		}
	case *toolscache.DeletedFinalStateUnknown:
		if v != nil {
			if p, ok := v.Obj.(*corev1.Pod); ok {
				return p
			}
		}
	}
	return nil
}

func podKey(p *corev1.Pod) types.UID {
	if p.UID != "" {
		return p.UID
	}
	// Fallback key for synthetic unit-test pods without UIDs.
	return types.UID(p.Namespace + "/" + p.Name)
}

func summarizePod(pod *corev1.Pod, extraGPUs []string) podSummary {
	if pod == nil || pod.Spec.NodeName == "" ||
		pod.Status.Phase == corev1.PodSucceeded ||
		pod.Status.Phase == corev1.PodFailed {
		return podSummary{}
	}
	milliCPU, memBytes, gpuCount, _ := instancetype.PodEffectiveRequestsScalar(pod, extraGPUs...)
	return podSummary{
		nodeName:    pod.Spec.NodeName,
		milliCPU:    milliCPU,
		memBytes:    memBytes,
		gpuCount:    gpuCount,
		reclaimable: resourcepool.IsReclaimableSpotPod(pod),
		active:      true,
	}
}

func applySummaryDelta(cur *NodeAccounting, sum podSummary, sign int64) {
	cur.UsedMilliCPU += sign * sum.milliCPU
	cur.UsedMemBytes += sign * sum.memBytes
	cur.UsedGPUs += sign * sum.gpuCount
	cur.PodCount += int32(sign)
	if sum.reclaimable {
		cur.ReclaimMilliCPU += sign * sum.milliCPU
		cur.ReclaimMemBytes += sign * sum.memBytes
		cur.ReclaimableGPUs += sign * sum.gpuCount
	}
}

// UpsertPod applies an O(1) incremental delta for pod into the store.
func (s *NodeAccountingStore) UpsertPod(pod *corev1.Pod) {
	if s == nil || pod == nil {
		return
	}
	uid := podKey(pod)
	next := summarizePod(pod, s.loadExtraGPUs())

	s.mu.Lock()
	defer s.mu.Unlock()

	prev, existed := s.byUID[uid]
	if !next.active {
		if !existed {
			return
		}
		if prev.active {
			s.subtractLocked(prev)
		}
		delete(s.byUID, uid)
		return
	}
	if existed && prev == next {
		return
	}
	if existed && prev.active {
		if prev.nodeName == next.nodeName {
			acc := s.byNode[next.nodeName]
			applySummaryDelta(&acc, prev, -1)
			applySummaryDelta(&acc, next, +1)
			s.byNode[next.nodeName] = acc
			s.byUID[uid] = next
			return
		}
		s.subtractLocked(prev)
	}
	acc := s.byNode[next.nodeName]
	applySummaryDelta(&acc, next, +1)
	s.byNode[next.nodeName] = acc
	s.byUID[uid] = next
}

// DeletePod removes a Pod's contribution in O(1).
func (s *NodeAccountingStore) DeletePod(uid types.UID) {
	if s == nil || uid == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	prev, existed := s.byUID[uid]
	if !existed {
		return
	}
	if prev.active {
		s.subtractLocked(prev)
	}
	delete(s.byUID, uid)
}

func (s *NodeAccountingStore) subtractLocked(prev podSummary) {
	acc, ok := s.byNode[prev.nodeName]
	if !ok {
		return
	}
	applySummaryDelta(&acc, prev, -1)
	if acc.PodCount <= 0 {
		delete(s.byNode, prev.nodeName)
		return
	}
	s.byNode[prev.nodeName] = acc
}

// NodeTotals returns aggregated active Pod usage for nodeName in O(1).
func (s *NodeAccountingStore) NodeTotals(
	nodeName string,
) (usedMilliCPU, usedMemBytes, usedGPUs, reclaimableGPUs int64, podCount int32) {
	if s == nil || nodeName == "" {
		return 0, 0, 0, 0, 0
	}
	s.mu.RLock()
	acc := s.byNode[nodeName]
	s.mu.RUnlock()
	return acc.UsedMilliCPU, acc.UsedMemBytes, acc.UsedGPUs, acc.ReclaimableGPUs, acc.PodCount
}

// SnapshotNode returns a value copy of the aggregated NodeAccounting for nodeName in O(1).
func (s *NodeAccountingStore) SnapshotNode(nodeName string) NodeAccounting {
	if s == nil || nodeName == "" {
		return NodeAccounting{}
	}
	s.mu.RLock()
	acc := s.byNode[nodeName]
	s.mu.RUnlock()
	return acc
}

// PodCount returns the total number of active Pods currently tracked across all nodes.
func (s *NodeAccountingStore) PodCount() int {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	n := len(s.byUID)
	s.mu.RUnlock()
	return n
}

// SummarizeNode builds NodeAllocationStats and ResourcePoolNodeSlot for node in O(1)
// using the exact ceiling-division semantics of pkg/resourcepool.SummarizeNodeAllocationWithGPU.
func (s *NodeAccountingStore) SummarizeNode(
	node *corev1.Node, extraGPUResources ...string,
) (resourcepool.NodeAllocationStats, v1.ResourcePoolNodeSlot) {
	if node == nil {
		return resourcepool.NodeAllocationStats{}, v1.ResourcePoolNodeSlot{}
	}
	acc := s.SnapshotNode(node.Name)
	stats := resourcepool.NodeAllocationStats{
		AllocGPU:   int32(acc.UsedGPUs),
		ReclaimGPU: int32(acc.ReclaimableGPUs),
	}
	if acc.UsedMilliCPU > 0 {
		stats.UsedCPU = int32((acc.UsedMilliCPU + accountingMilliCore - 1) / accountingMilliCore)
	}
	if acc.ReclaimMilliCPU > 0 {
		stats.ReclaimCPU = int32((acc.ReclaimMilliCPU + accountingMilliCore - 1) / accountingMilliCore)
	}
	if acc.UsedMemBytes > 0 {
		stats.UsedMemGiB = int32((acc.UsedMemBytes + accountingGiB - 1) >> 30)
	}
	if acc.ReclaimMemBytes > 0 {
		stats.ReclaimMemGiB = int32((acc.ReclaimMemBytes + accountingGiB - 1) >> 30)
	}

	totalGPU := instancetype.NodeGPUCountWithExtra(node, extraGPUResources...)
	totalCPU := int32(instancetype.NodeResource(node, corev1.ResourceCPU))
	totalMemGiB := int32(instancetype.NodeResource(node, corev1.ResourceMemory) / accountingGiB)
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
