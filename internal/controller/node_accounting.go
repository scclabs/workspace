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
	"math"
	"slices"
	"sync"
	"sync/atomic"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/resourcepool"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
)

const (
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

const accountingShardCount = 64

type uidAccountingBucket struct {
	mu    sync.Mutex
	byUID map[types.UID]podSummary
}

type nodeAccountingBucket struct {
	mu     sync.RWMutex
	byNode map[string]NodeAccounting
}

// NodeAccountingStore maintains incremental O(1) per-node Pod CPU, memory, and
// GPU totals via Kubernetes Pod informer event handlers across 64 sharded lock
// buckets, avoiding global lock contention and O(Pods) cache scans inside
// ResourcePoolReconciler.
type NodeAccountingStore struct {
	extraGPUs atomic.Pointer[[]string]
	podCount  atomic.Int64

	resyncMu    sync.RWMutex
	uidBuckets  [accountingShardCount]uidAccountingBucket
	nodeBuckets [accountingShardCount]nodeAccountingBucket
}

// NewNodeAccountingStore creates an empty sharded incremental Pod accounting store.
func NewNodeAccountingStore(extraGPUResources ...string) *NodeAccountingStore {
	s := &NodeAccountingStore{}
	for i := range accountingShardCount {
		s.uidBuckets[i].byUID = make(map[types.UID]podSummary)
		s.nodeBuckets[i].byNode = make(map[string]NodeAccounting)
	}
	if len(extraGPUResources) > 0 {
		s.SetExtraGPUResources(extraGPUResources)
	}
	return s
}

func uidBucketIdx(uid types.UID) int {
	return int(fnv32a(string(uid)) & (accountingShardCount - 1))
}

func nodeBucketIdx(nodeName string) int {
	return int(fnv32a(nodeName) & (accountingShardCount - 1))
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
	s.resyncMu.Lock()
	defer s.resyncMu.Unlock()
	s.resyncPodsLocked(pods)
}

// ResyncFromFunc acquires the exclusive resync lock before listing Pods from the
// informer cache so concurrent Pod Add/Update/Delete events cannot be lost between
// snapshot listing and table replacement.
func (s *NodeAccountingStore) ResyncFromFunc(listPods func() ([]corev1.Pod, error)) error {
	if s == nil || listPods == nil {
		return nil
	}
	s.resyncMu.Lock()
	defer s.resyncMu.Unlock()
	pods, err := listPods()
	if err != nil {
		return err
	}
	s.resyncPodsLocked(pods)
	return nil
}

func (s *NodeAccountingStore) resyncPodsLocked(pods []corev1.Pod) {
	extra := s.loadExtraGPUs()
	var nextUID [accountingShardCount]map[types.UID]podSummary
	var nextNode [accountingShardCount]map[string]NodeAccounting
	for i := range accountingShardCount {
		nextUID[i] = make(map[types.UID]podSummary)
		nextNode[i] = make(map[string]NodeAccounting)
	}
	var total int64
	for i := range pods {
		p := &pods[i]
		sum := summarizePod(p, extra)
		if !sum.active {
			continue
		}
		uid := podKey(p)
		uIdx := uidBucketIdx(uid)
		nextUID[uIdx][uid] = sum
		nIdx := nodeBucketIdx(sum.nodeName)
		acc := nextNode[nIdx][sum.nodeName]
		applySummaryDelta(&acc, sum, +1)
		nextNode[nIdx][sum.nodeName] = acc
		total++
	}
	for i := range accountingShardCount {
		s.uidBuckets[i].byUID = nextUID[i]
		s.nodeBuckets[i].byNode = nextNode[i]
	}
	s.podCount.Store(total)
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
func (s *NodeAccountingStore) OnUpdate(oldObj, newObj any) {
	newPod := extractPodFromEvent(newObj)
	if newPod == nil {
		return
	}
	if oldPod := extractPodFromEvent(oldObj); oldPod != nil {
		extra := s.loadExtraGPUs()
		if summarizePod(oldPod, extra) == summarizePod(newPod, extra) {
			return
		}
	}
	s.UpsertPod(newPod)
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

// UpsertPod applies an O(1) incremental delta for pod into the sharded store.
func (s *NodeAccountingStore) UpsertPod(pod *corev1.Pod) {
	if s == nil || pod == nil {
		return
	}
	uid := podKey(pod)
	next := summarizePod(pod, s.loadExtraGPUs())

	s.resyncMu.RLock()
	defer s.resyncMu.RUnlock()

	ub := &s.uidBuckets[uidBucketIdx(uid)]
	ub.mu.Lock()
	defer ub.mu.Unlock()

	prev, existed := ub.byUID[uid]
	if !next.active {
		if !existed {
			return
		}
		if prev.active {
			s.subtractNode(prev)
		}
		delete(ub.byUID, uid)
		s.podCount.Add(-1)
		return
	}
	if existed && prev == next {
		return
	}
	if existed && prev.active {
		if prev.nodeName == next.nodeName {
			nb := &s.nodeBuckets[nodeBucketIdx(next.nodeName)]
			nb.mu.Lock()
			acc := nb.byNode[next.nodeName]
			applySummaryDelta(&acc, prev, -1)
			applySummaryDelta(&acc, next, +1)
			nb.byNode[next.nodeName] = acc
			nb.mu.Unlock()
			ub.byUID[uid] = next
			return
		}
		s.subtractNode(prev)
	} else {
		s.podCount.Add(1)
	}
	nb := &s.nodeBuckets[nodeBucketIdx(next.nodeName)]
	nb.mu.Lock()
	if nb.byNode == nil {
		nb.byNode = make(map[string]NodeAccounting)
	}
	acc := nb.byNode[next.nodeName]
	applySummaryDelta(&acc, next, +1)
	nb.byNode[next.nodeName] = acc
	nb.mu.Unlock()
	if ub.byUID == nil {
		ub.byUID = make(map[types.UID]podSummary)
	}
	ub.byUID[uid] = next
}

// DeletePod removes a Pod's contribution in O(1).
func (s *NodeAccountingStore) DeletePod(uid types.UID) {
	if s == nil || uid == "" {
		return
	}
	s.resyncMu.RLock()
	defer s.resyncMu.RUnlock()

	ub := &s.uidBuckets[uidBucketIdx(uid)]
	ub.mu.Lock()
	defer ub.mu.Unlock()

	prev, existed := ub.byUID[uid]
	if !existed {
		return
	}
	if prev.active {
		s.subtractNode(prev)
	}
	delete(ub.byUID, uid)
	s.podCount.Add(-1)
}

func (s *NodeAccountingStore) subtractNode(prev podSummary) {
	nb := &s.nodeBuckets[nodeBucketIdx(prev.nodeName)]
	nb.mu.Lock()
	defer nb.mu.Unlock()
	acc, ok := nb.byNode[prev.nodeName]
	if !ok {
		return
	}
	applySummaryDelta(&acc, prev, -1)
	if acc.PodCount <= 0 {
		delete(nb.byNode, prev.nodeName)
		return
	}
	nb.byNode[prev.nodeName] = acc
}

// SnapshotNode returns a value copy of the aggregated NodeAccounting for nodeName in O(1).
func (s *NodeAccountingStore) SnapshotNode(nodeName string) NodeAccounting {
	if s == nil || nodeName == "" {
		return NodeAccounting{}
	}
	s.resyncMu.RLock()
	nb := &s.nodeBuckets[nodeBucketIdx(nodeName)]
	nb.mu.RLock()
	acc := nb.byNode[nodeName]
	nb.mu.RUnlock()
	s.resyncMu.RUnlock()
	return acc
}

func clampInt64ToNonNegativeInt32(v int64) int32 {
	if v <= 0 {
		return 0
	}
	if v >= math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(v)
}

// SummarizeNode builds NodeAllocationStats and ResourcePoolNodeSlot for node in O(1)
// by delegating slot arithmetic to pkg/resourcepool.SummarizeNodeFromTotals.
func (s *NodeAccountingStore) SummarizeNode(
	node *corev1.Node, extraGPUResources ...string,
) (resourcepool.NodeAllocationStats, v1.ResourcePoolNodeSlot) {
	if node == nil {
		return resourcepool.NodeAllocationStats{}, v1.ResourcePoolNodeSlot{}
	}
	acc := s.SnapshotNode(node.Name)
	return resourcepool.SummarizeNodeFromTotals(
		node,
		clampInt64ToNonNegativeInt32(acc.UsedGPUs),
		clampInt64ToNonNegativeInt32(acc.ReclaimableGPUs),
		acc.UsedMilliCPU,
		acc.ReclaimMilliCPU,
		acc.UsedMemBytes,
		acc.ReclaimMemBytes,
		extraGPUResources...,
	)
}
