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
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	toolscache "k8s.io/client-go/tools/cache"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/capacity"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
)

// clusterSnapshotNodeBuckets shards the node map so a single Node event copies only
// one immutable bucket instead of the full cluster-wide map.
const clusterSnapshotNodeBuckets = 64

// NodeSummary is the fixed-size (~48 byte) per-Node footprint materialized into a
// ClusterSnapshot. It intentionally excludes the bulk Node payload (Images,
// VolumesInUse, ManagedFields, NodeInfo, full conditions) so 10k Node clusters stay
// in the low megabytes instead of gigabytes.
type NodeSummary struct {
	Ready         bool
	Unschedulable bool
	Unhealthy     bool
	GPUModel      string
	RDMA          bool
	TotalGPU      int32
	FreeGPU       int32
	SpotGPU       int32
}

// Schedulable reports whether the node can currently accept new Pods.
func (s NodeSummary) Schedulable() bool {
	return s.Ready && !s.Unschedulable && !s.Unhealthy
}

// FamilyCapacity is the aggregated hardware-family capacity exposed by a snapshot.
// All values are maintained incrementally by ClusterStateIndex; reading one is O(1)
// and allocation free.
type FamilyCapacity struct {
	Family           string
	Nodes            int32
	SchedulableNodes int32
	UnhealthyNodes   int32
	TotalGPU         int32
	AllocatedGPU     int32
	FreeGPU          int32
	SpotGPU          int32
	GuaranteedGPU    int32
	Queues           int32
}

// PoolSummary is the aggregated ResourcePool capacity exposed by a snapshot.
type PoolSummary struct {
	Name             string
	GPUModel         string
	RDMA             bool
	Nodes            int32
	SchedulableNodes int32
	UnhealthyNodes   int32
	TotalGPU         int32
	AllocatedGPU     int32
	FreeGPU          int32
	SpotGPU          int32
}

// poolState is the internal per-ResourcePool bookkeeping: the immutable summary
// plus the selector and member set used to apply O(1) Node deltas.
type poolState struct {
	summary  PoolSummary
	selector labels.Selector
	members  map[string]struct{}
}

func (p poolState) isMember(nodeName string) bool {
	if p.members == nil {
		return false
	}
	_, ok := p.members[nodeName]
	return ok
}

// queueState holds the effective guaranteed GPU quota of one NamespaceQueue,
// keyed by hardware family.
type queueState struct {
	families map[string]int32
}

// ClusterSnapshot is an immutable, point-in-time view of cluster capacity.
// It is published through atomic.Pointer and must never be mutated after Store.
// Untouched node buckets are shared between successive snapshots (copy-on-write),
// so publishing a snapshot never copies the whole cluster.
type ClusterSnapshot struct {
	version uint64

	nodeBuckets [clusterSnapshotNodeBuckets]map[string]NodeSummary
	nodeLabels  [clusterSnapshotNodeBuckets]map[string]map[string]string
	nodeCount   int

	families map[string]FamilyCapacity
	pools    map[string]poolState
	queues   map[string]queueState
}

var emptyClusterSnapshot = &ClusterSnapshot{
	families: map[string]FamilyCapacity{},
	pools:    map[string]poolState{},
	queues:   map[string]queueState{},
}

// Version returns the monotonically increasing snapshot version.
func (s *ClusterSnapshot) Version() uint64 {
	if s == nil {
		return 0
	}
	return s.version
}

// NodeCount returns the number of Nodes currently materialized.
func (s *ClusterSnapshot) NodeCount() int {
	if s == nil {
		return 0
	}
	return s.nodeCount
}

// Node returns the compact summary for name in O(1).
func (s *ClusterSnapshot) Node(name string) (NodeSummary, bool) {
	if s == nil || name == "" {
		return NodeSummary{}, false
	}
	sum, ok := s.nodeBuckets[nodeBucketIndex(name)][name]
	return sum, ok
}

// FamilyCapacity returns the aggregated capacity for a hardware family key
// (e.g. "h800-rdma") in O(1) without allocating.
func (s *ClusterSnapshot) FamilyCapacity(family string) (FamilyCapacity, bool) {
	if s == nil {
		return FamilyCapacity{}, false
	}
	fc, ok := s.families[family]
	if !ok {
		return FamilyCapacity{Family: family}, false
	}
	return fc, true
}

// PoolSummary returns the aggregated capacity for a ResourcePool in O(1).
func (s *ClusterSnapshot) PoolSummary(poolName string) (PoolSummary, bool) {
	if s == nil {
		return PoolSummary{}, false
	}
	ps, ok := s.pools[poolName]
	if !ok {
		return PoolSummary{Name: poolName}, false
	}
	return ps.summary, true
}

// QueueCount returns the number of NamespaceQueues tracked.
func (s *ClusterSnapshot) QueueCount() int {
	if s == nil {
		return 0
	}
	return len(s.queues)
}

// ClusterStateIndex maintains an O(1) readable, lock-free-on-read ClusterSnapshot
// from incremental Node/ResourcePool/NamespaceQueue events. Writers are serialized
// by a mutex and publish a fresh copy-on-write snapshot via atomic.Pointer, so
// reconcile hot paths never list Nodes, Pools, or Queues through the API cache.
type ClusterStateIndex struct {
	mu      sync.Mutex
	current atomic.Pointer[ClusterSnapshot]

	extraGPU atomic.Pointer[[]string]
	// Now optionally overrides time.Now when resolving active QuotaSchedule windows.
	Now func() time.Time
}

// NewClusterStateIndex creates an empty index. extraGPUResources optionally lists
// platform custom GPU extended resource names recognized on Node events.
func NewClusterStateIndex(extraGPUResources ...string) *ClusterStateIndex {
	i := &ClusterStateIndex{}
	if len(extraGPUResources) > 0 {
		cp := slices.Clone(extraGPUResources)
		i.extraGPU.Store(&cp)
	}
	i.current.Store(emptyClusterSnapshot)
	return i
}

func (i *ClusterStateIndex) now() time.Time {
	if i != nil && i.Now != nil {
		return i.Now()
	}
	return time.Now()
}

// SetExtraGPUResources updates the custom GPU extended resource names recognized
// on subsequent Node events.
func (i *ClusterStateIndex) SetExtraGPUResources(extra []string) {
	if i == nil {
		return
	}
	cp := slices.Clone(extra)
	i.extraGPU.Store(&cp)
}

func (i *ClusterStateIndex) loadExtraGPUs() []string {
	if p := i.extraGPU.Load(); p != nil {
		return *p
	}
	return nil
}

// Snapshot returns the current immutable snapshot in O(1) with zero allocations.
func (i *ClusterStateIndex) Snapshot() *ClusterSnapshot {
	if i == nil {
		return emptyClusterSnapshot
	}
	if s := i.current.Load(); s != nil {
		return s
	}
	return emptyClusterSnapshot
}

// FamilyCapacity returns the aggregated capacity for family in O(1).
func (i *ClusterStateIndex) FamilyCapacity(family string) (FamilyCapacity, bool) {
	return i.Snapshot().FamilyCapacity(family)
}

// PoolSummary returns the aggregated capacity for poolName in O(1).
func (i *ClusterStateIndex) PoolSummary(poolName string) (PoolSummary, bool) {
	return i.Snapshot().PoolSummary(poolName)
}

func nodeBucketIndex(name string) int {
	return int(fnv32a(name) % uint32(clusterSnapshotNodeBuckets))
}

// UpsertNode inserts or replaces the compact summary of node. usedGPU is the number
// of GPUs currently allocated on the node (from Pod accounting) and spotGPU the
// reclaimable Spot GPUs; FreeGPU is derived as max(TotalGPU-usedGPU, 0).
func (i *ClusterStateIndex) UpsertNode(node *corev1.Node, usedGPU, spotGPU int32) {
	if i == nil || node == nil || node.Name == "" {
		return
	}
	sum := summarizeClusterNode(node, usedGPU, spotGPU, i.loadExtraGPUs())
	nodeLabels := labels.Set(node.Labels)
	copiedLabels := maps.Clone(node.Labels)

	i.mu.Lock()
	defer i.mu.Unlock()

	cur := i.current.Load()
	idx := nodeBucketIndex(node.Name)
	prev, existed := cur.nodeBuckets[idx][node.Name]

	next := *cur
	next.version = cur.version + 1

	bucket := maps.Clone(cur.nodeBuckets[idx])
	if bucket == nil {
		bucket = make(map[string]NodeSummary, 16)
	}
	bucket[node.Name] = sum
	next.nodeBuckets[idx] = bucket

	labelBucket := maps.Clone(cur.nodeLabels[idx])
	if labelBucket == nil || copiedLabels != nil {
		if labelBucket == nil {
			labelBucket = make(map[string]map[string]string, 16)
		}
		labelBucket[node.Name] = copiedLabels
	}
	next.nodeLabels[idx] = labelBucket

	if !existed {
		next.nodeCount = cur.nodeCount + 1
	}

	next.families = maps.Clone(cur.families)
	if existed {
		addNodeFamilyDelta(next.families, prev, -1)
	}
	addNodeFamilyDelta(next.families, sum, +1)

	if len(cur.pools) > 0 {
		next.pools = maps.Clone(cur.pools)
		applyPoolNodeDelta(&next, cur, node.Name, nodeLabels, prev, existed, sum)
	}

	i.current.Store(&next)
}

// DeleteNode removes name from the index in O(1) for the node itself; pool
// membership is resolved through the stored member sets without re-reading Nodes.
func (i *ClusterStateIndex) DeleteNode(name string) {
	if i == nil || name == "" {
		return
	}

	i.mu.Lock()
	defer i.mu.Unlock()

	cur := i.current.Load()
	idx := nodeBucketIndex(name)
	prev, existed := cur.nodeBuckets[idx][name]
	if !existed {
		return
	}

	next := *cur
	next.version = cur.version + 1

	bucket := maps.Clone(cur.nodeBuckets[idx])
	delete(bucket, name)
	next.nodeBuckets[idx] = bucket

	labelBucket := maps.Clone(cur.nodeLabels[idx])
	delete(labelBucket, name)
	next.nodeLabels[idx] = labelBucket

	next.nodeCount = cur.nodeCount - 1

	next.families = maps.Clone(cur.families)
	addNodeFamilyDelta(next.families, prev, -1)

	if len(cur.pools) > 0 {
		next.pools = maps.Clone(cur.pools)
		for poolName, ps := range cur.pools {
			if !ps.isMember(name) {
				continue
			}
			updated := ps
			updated.summary = ps.summary
			applyPoolSummaryDelta(&updated.summary, prev, -1)
			updated.members = maps.Clone(ps.members)
			delete(updated.members, name)
			next.pools[poolName] = updated
		}
	}

	i.current.Store(&next)
}

// UpsertPool recomputes the aggregate for pool from the current Node summaries.
// Pool changes are rare, so the O(Nodes) rebuild keeps Node events on the O(1) path.
func (i *ClusterStateIndex) UpsertPool(pool *v1.ResourcePool) {
	if i == nil || pool == nil || pool.Name == "" {
		return
	}
	selector := labels.SelectorFromSet(labels.Set(pool.Spec.NodeSelector))

	i.mu.Lock()
	defer i.mu.Unlock()

	cur := i.current.Load()
	next := *cur
	next.version = cur.version + 1
	next.pools = maps.Clone(cur.pools)
	next.pools[pool.Name] = buildPoolState(cur, pool, selector)
	i.current.Store(&next)
}

// DeletePool removes a ResourcePool aggregate.
func (i *ClusterStateIndex) DeletePool(poolName string) {
	if i == nil || poolName == "" {
		return
	}
	i.mu.Lock()
	defer i.mu.Unlock()

	cur := i.current.Load()
	if _, ok := cur.pools[poolName]; !ok {
		return
	}
	next := *cur
	next.version = cur.version + 1
	next.pools = maps.Clone(cur.pools)
	delete(next.pools, poolName)
	i.current.Store(&next)
}

// UpsertQueue records the effective guaranteed GPU quota of a NamespaceQueue,
// honoring the active QuotaSchedule window at the index clock. A queue marked for
// deletion is treated as removed.
func (i *ClusterStateIndex) UpsertQueue(nq *v1.NamespaceQueue) {
	if i == nil || nq == nil || nq.Name == "" {
		return
	}
	if !nq.DeletionTimestamp.IsZero() {
		i.DeleteQueue(nq.Namespace, nq.Name)
		return
	}
	families := effectiveQueueFamilies(nq, i.now())
	key := queueKey(nq.Namespace, nq.Name)

	i.mu.Lock()
	defer i.mu.Unlock()

	cur := i.current.Load()
	next := *cur
	next.version = cur.version + 1
	next.queues = maps.Clone(cur.queues)
	next.families = maps.Clone(cur.families)

	if prev, ok := cur.queues[key]; ok {
		applyQueueFamilyDelta(next.families, prev.families, -1)
	}
	next.queues[key] = queueState{families: families}
	applyQueueFamilyDelta(next.families, families, +1)

	i.current.Store(&next)
}

// DeleteQueue removes a NamespaceQueue from the index.
func (i *ClusterStateIndex) DeleteQueue(namespace, name string) {
	if i == nil || name == "" {
		return
	}
	key := queueKey(namespace, name)

	i.mu.Lock()
	defer i.mu.Unlock()

	cur := i.current.Load()
	prev, ok := cur.queues[key]
	if !ok {
		return
	}
	next := *cur
	next.version = cur.version + 1
	next.queues = maps.Clone(cur.queues)
	next.families = maps.Clone(cur.families)
	delete(next.queues, key)
	applyQueueFamilyDelta(next.families, prev.families, -1)
	i.current.Store(&next)
}

func queueKey(namespace, name string) string {
	return namespace + "/" + name
}

func summarizeClusterNode(node *corev1.Node, usedGPU, spotGPU int32, extra []string) NodeSummary {
	total := instancetype.NodeGPUCountWithExtra(node, extra...)
	free := max(total-usedGPU, 0)
	spot := min(max(spotGPU, 0), free)
	ready := instancetype.NodeReady(node)
	return NodeSummary{
		Ready:         ready,
		Unschedulable: node.Spec.Unschedulable,
		Unhealthy:     !ready || instancetype.NodeHasTaintKey(node, naming.TaintHardwareUnhealthy),
		GPUModel:      instancetype.NodeGPUModel(node),
		RDMA:          instancetype.NodeHasRDMA(node),
		TotalGPU:      total,
		FreeGPU:       free,
		SpotGPU:       spot,
	}
}

func nodeFamily(sum NodeSummary) string {
	return naming.HardwareFamilyKey(sum.GPUModel, sum.RDMA)
}

func addNodeFamilyDelta(families map[string]FamilyCapacity, sum NodeSummary, sign int32) {
	fam := nodeFamily(sum)
	fc := families[fam]
	fc.Family = fam
	fc.Nodes += sign
	if sum.Schedulable() {
		fc.SchedulableNodes += sign
	}
	if sum.Unhealthy {
		fc.UnhealthyNodes += sign
	}
	fc.TotalGPU += sign * sum.TotalGPU
	fc.AllocatedGPU += sign * max(sum.TotalGPU-sum.FreeGPU, 0)
	fc.FreeGPU += sign * sum.FreeGPU
	fc.SpotGPU += sign * sum.SpotGPU
	if fc.Nodes <= 0 && fc.GuaranteedGPU <= 0 && fc.Queues <= 0 {
		delete(families, fam)
		return
	}
	families[fam] = fc
}

func applyQueueFamilyDelta(families map[string]FamilyCapacity, guarantees map[string]int32, sign int32) {
	for fam, gpus := range guarantees {
		fc := families[fam]
		fc.Family = fam
		fc.GuaranteedGPU += sign * gpus
		if sign > 0 {
			fc.Queues++
		} else {
			fc.Queues--
		}
		if fc.Nodes <= 0 && fc.GuaranteedGPU <= 0 && fc.Queues <= 0 {
			delete(families, fam)
			continue
		}
		families[fam] = fc
	}
}

func applyPoolSummaryDelta(ps *PoolSummary, sum NodeSummary, sign int32) {
	ps.Nodes += sign
	if sum.Schedulable() {
		ps.SchedulableNodes += sign
	}
	if sum.Unhealthy {
		ps.UnhealthyNodes += sign
	}
	ps.TotalGPU += sign * sum.TotalGPU
	ps.AllocatedGPU += sign * max(sum.TotalGPU-sum.FreeGPU, 0)
	ps.FreeGPU += sign * sum.FreeGPU
	ps.SpotGPU += sign * sum.SpotGPU
}

// applyPoolNodeDelta updates only the pools whose selector or membership relates to
// the changed node, cloning just those pools' member sets.
func applyPoolNodeDelta(
	next, cur *ClusterSnapshot,
	nodeName string,
	nodeLabels labels.Set,
	prev NodeSummary,
	existed bool,
	sum NodeSummary,
) {
	for poolName, ps := range cur.pools {
		wasMember := ps.isMember(nodeName)
		isMember := ps.selector.Matches(nodeLabels)
		if !wasMember && !isMember {
			continue
		}
		updated := ps
		updated.members = maps.Clone(ps.members)
		if updated.members == nil {
			updated.members = make(map[string]struct{}, 8)
		}
		switch {
		case wasMember && isMember:
			if existed {
				applyPoolSummaryDelta(&updated.summary, prev, -1)
			}
			applyPoolSummaryDelta(&updated.summary, sum, +1)
		case wasMember:
			if existed {
				applyPoolSummaryDelta(&updated.summary, prev, -1)
			}
			delete(updated.members, nodeName)
		default:
			applyPoolSummaryDelta(&updated.summary, sum, +1)
			updated.members[nodeName] = struct{}{}
		}
		next.pools[poolName] = updated
	}
}

func buildPoolState(cur *ClusterSnapshot, pool *v1.ResourcePool, selector labels.Selector) poolState {
	ps := poolState{
		summary: PoolSummary{
			Name:     pool.Name,
			GPUModel: pool.Spec.GPUModel,
			RDMA:     pool.Spec.RDMA,
		},
		selector: selector,
		members:  make(map[string]struct{}),
	}
	for i := range cur.nodeBuckets {
		bucket := cur.nodeBuckets[i]
		if len(bucket) == 0 {
			continue
		}
		labelBucket := cur.nodeLabels[i]
		for name, sum := range bucket {
			if !selector.Matches(labels.Set(labelBucket[name])) {
				continue
			}
			ps.members[name] = struct{}{}
			applyPoolSummaryDelta(&ps.summary, sum, +1)
		}
	}
	if len(ps.members) == 0 {
		ps.members = nil
	}
	return ps
}

func effectiveQueueFamilies(nq *v1.NamespaceQueue, now time.Time) map[string]int32 {
	var out map[string]int32
	for _, g := range capacity.EffectiveGuarantees(nq, now) {
		if g.GuaranteedGPUs <= 0 {
			continue
		}
		if out == nil {
			out = make(map[string]int32, 4)
		}
		out[naming.HardwareFamilyKey(g.GPUModel, g.RDMA)] += g.GuaranteedGPUs
	}
	return out
}

// clusterIndexNodeHandler feeds Node informer events into a ClusterStateIndex.
// usage resolves the allocated and reclaimable Spot GPUs for a Node; it is typically
// backed by NodeAccountingStore so the index never lists Pods.
type clusterIndexNodeHandler struct {
	index *ClusterStateIndex
	usage func(*corev1.Node) (usedGPU, spotGPU int32)
}

func (h clusterIndexNodeHandler) usageFor(node *corev1.Node) (int32, int32) {
	if h.usage == nil {
		return 0, 0
	}
	return h.usage(node)
}

// OnAdd implements toolscache.ResourceEventHandler.
func (h clusterIndexNodeHandler) OnAdd(obj any, _ bool) {
	if node := extractNodeFromEvent(obj); node != nil && h.index != nil {
		used, spot := h.usageFor(node)
		h.index.UpsertNode(node, used, spot)
	}
}

// OnUpdate implements toolscache.ResourceEventHandler.
func (h clusterIndexNodeHandler) OnUpdate(_, newObj any) {
	// Fall back to the new object only; deleted pods and allocatable changes are
	// reflected through usage recomputation.
	if node := extractNodeFromEvent(newObj); node != nil && h.index != nil {
		used, spot := h.usageFor(node)
		h.index.UpsertNode(node, used, spot)
	}
}

// OnDelete implements toolscache.ResourceEventHandler.
func (h clusterIndexNodeHandler) OnDelete(obj any) {
	if node := extractNodeFromEvent(obj); node != nil && h.index != nil {
		h.index.DeleteNode(node.Name)
	}
}

func extractNodeFromEvent(obj any) *corev1.Node {
	switch v := obj.(type) {
	case *corev1.Node:
		return v
	case toolscache.DeletedFinalStateUnknown:
		if n, ok := v.Obj.(*corev1.Node); ok {
			return n
		}
	case *toolscache.DeletedFinalStateUnknown:
		if v != nil {
			if n, ok := v.Obj.(*corev1.Node); ok {
				return n
			}
		}
	}
	return nil
}
