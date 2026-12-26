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
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/capacity"
	"github.com/scclabs/workspace/internal/resourcepool"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// ImmutableNodeView holds pre-parsed, read-only Node metadata maintained once per
// Node informer event so ResourcePoolReconciler avoids O(P*N) json.Unmarshal and
// NodeList DeepCopy churn.
type ImmutableNodeView struct {
	Node              *corev1.Node
	ManagedPoolTaints map[string][]v1.ResourcePoolTaint
	PoolLabel         string
	AutoPoolLabel     string
}

type compiledPoolView struct {
	Name          string
	RawSelector   map[string]string
	Selector      labels.Selector
	EmptySelector bool
}

// ClusterTopologyIndex maintains event-driven, zero-DeepCopy reverse indexes
// between Nodes, ResourcePools, and Workspace guaranteed GPU reservations inside
// the cluster-global control plane (PERF-04).
type ClusterTopologyIndex struct {
	mu                    sync.RWMutex
	nodeSynced            func() bool
	wsSynced              func() bool
	nodes                 map[string]*ImmutableNodeView
	pools                 map[string]*compiledPoolView
	nodeToPools           map[string][]string
	poolToNodes           map[string]map[string]struct{}
	wsReservedFamilies    map[string][]string
	reservedCountByFamily map[string]int32
}

// NewClusterTopologyIndex creates an empty ClusterTopologyIndex.
func NewClusterTopologyIndex() *ClusterTopologyIndex {
	return &ClusterTopologyIndex{
		nodes:                 make(map[string]*ImmutableNodeView),
		pools:                 make(map[string]*compiledPoolView),
		nodeToPools:           make(map[string][]string),
		poolToNodes:           make(map[string]map[string]struct{}),
		wsReservedFamilies:    make(map[string][]string),
		reservedCountByFamily: make(map[string]int32),
	}
}

// AttachToManager registers Node, ResourcePool, and Workspace informer handlers.
func (idx *ClusterTopologyIndex) AttachToManager(ctx context.Context, mgr ctrl.Manager) error {
	if idx == nil || mgr == nil {
		return nil
	}
	nodeInf, err := mgr.GetCache().GetInformer(ctx, &corev1.Node{})
	if err != nil {
		return fmt.Errorf("get node informer for topology index: %w", err)
	}
	nodeReg, err := nodeInf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if n := extractNodeFromEvent(obj); n != nil {
				idx.UpsertNode(n)
			}
		},
		UpdateFunc: func(_, newObj any) {
			if n := extractNodeFromEvent(newObj); n != nil {
				idx.UpsertNode(n)
			}
		},
		DeleteFunc: func(obj any) {
			if n := extractNodeFromEvent(obj); n != nil {
				idx.DeleteNode(n.Name)
			}
		},
	})
	if err != nil {
		return fmt.Errorf("register node topology handler: %w", err)
	}
	idx.mu.Lock()
	idx.nodeSynced = nodeReg.HasSynced
	idx.mu.Unlock()

	poolInf, err := mgr.GetCache().GetInformer(ctx, &v1.ResourcePool{})
	if err != nil {
		return fmt.Errorf("get resourcepool informer for topology index: %w", err)
	}
	if _, err := poolInf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if p := extractPoolFromEvent(obj); p != nil {
				idx.UpsertPool(p)
			}
		},
		UpdateFunc: func(_, newObj any) {
			if p := extractPoolFromEvent(newObj); p != nil {
				idx.UpsertPool(p)
			}
		},
		DeleteFunc: func(obj any) {
			if p := extractPoolFromEvent(obj); p != nil {
				idx.DeletePool(p.Name)
			}
		},
	}); err != nil {
		return fmt.Errorf("register resourcepool topology handler: %w", err)
	}

	wsInf, err := mgr.GetCache().GetInformer(ctx, &v1.Workspace{})
	if err != nil {
		return fmt.Errorf("get workspace informer for topology index: %w", err)
	}
	wsReg, err := wsInf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if ws := extractWorkspaceFromEvent(obj); ws != nil {
				idx.UpsertWorkspace(ws)
			}
		},
		UpdateFunc: func(_, newObj any) {
			if ws := extractWorkspaceFromEvent(newObj); ws != nil {
				idx.UpsertWorkspace(ws)
			}
		},
		DeleteFunc: func(obj any) {
			if ws := extractWorkspaceFromEvent(obj); ws != nil {
				idx.DeleteWorkspace(ws.Name)
			}
		},
	})
	if err != nil {
		return fmt.Errorf("register workspace topology handler: %w", err)
	}
	idx.mu.Lock()
	idx.wsSynced = wsReg.HasSynced
	idx.mu.Unlock()
	return nil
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

func extractPoolFromEvent(obj any) *v1.ResourcePool {
	switch v := obj.(type) {
	case *v1.ResourcePool:
		return v
	case toolscache.DeletedFinalStateUnknown:
		if p, ok := v.Obj.(*v1.ResourcePool); ok {
			return p
		}
	case *toolscache.DeletedFinalStateUnknown:
		if v != nil {
			if p, ok := v.Obj.(*v1.ResourcePool); ok {
				return p
			}
		}
	}
	return nil
}

func extractWorkspaceFromEvent(obj any) *v1.Workspace {
	switch v := obj.(type) {
	case *v1.Workspace:
		return v
	case toolscache.DeletedFinalStateUnknown:
		if w, ok := v.Obj.(*v1.Workspace); ok {
			return w
		}
	case *toolscache.DeletedFinalStateUnknown:
		if v != nil {
			if w, ok := v.Obj.(*v1.Workspace); ok {
				return w
			}
		}
	}
	return nil
}

func nodeMatchesPool(nv *ImmutableNodeView, pv *compiledPoolView) bool {
	if nv == nil || pv == nil || nv.Node == nil {
		return false
	}
	if _, ownsTaint := nv.ManagedPoolTaints[pv.Name]; ownsTaint {
		return true
	}
	if nv.PoolLabel == pv.Name || nv.AutoPoolLabel == pv.Name {
		return true
	}
	return !pv.EmptySelector && pv.Selector.Matches(labels.Set(nv.Node.Labels))
}

var stripTopologyNode = StripNodeCacheTransform()

func isOlderNodeResourceVersion(existing, incoming *corev1.Node) bool {
	if existing == nil || incoming == nil || existing.UID == "" || existing.UID != incoming.UID {
		return false
	}
	oldRV, errOld := strconv.ParseUint(existing.ResourceVersion, 10, 64)
	newRV, errNew := strconv.ParseUint(incoming.ResourceVersion, 10, 64)
	return errOld == nil && errNew == nil && oldRV > 0 && newRV > 0 && newRV < oldRV
}

// UpsertNode updates the pre-parsed Node view and refreshes its reverse pool links.
func (idx *ClusterTopologyIndex) UpsertNode(node *corev1.Node) {
	if idx == nil || node == nil || node.Name == "" {
		return
	}
	copied := node.DeepCopy()
	if strippedObj, err := stripTopologyNode(copied); err == nil {
		if strippedNode, ok := strippedObj.(*corev1.Node); ok && strippedNode != nil {
			copied = strippedNode
		}
	}
	view := &ImmutableNodeView{
		Node:              copied,
		ManagedPoolTaints: resourcepool.ParseManagedPoolTaints(copied.Annotations[naming.AnnotationManagedPoolTaints]),
		PoolLabel:         copied.Labels[naming.LabelPool],
		AutoPoolLabel:     copied.Labels[naming.LabelAutoPool],
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()

	if prev := idx.nodes[copied.Name]; prev != nil && isOlderNodeResourceVersion(prev.Node, copied) {
		return
	}

	if prevPools := idx.nodeToPools[copied.Name]; len(prevPools) > 0 {
		for _, pn := range prevPools {
			if set := idx.poolToNodes[pn]; set != nil {
				delete(set, copied.Name)
			}
		}
	}
	idx.nodes[copied.Name] = view

	matched := make([]string, 0, 2)
	for pn, pv := range idx.pools {
		if nodeMatchesPool(view, pv) {
			matched = append(matched, pn)
			set := idx.poolToNodes[pn]
			if set == nil {
				set = make(map[string]struct{})
				idx.poolToNodes[pn] = set
			}
			set[copied.Name] = struct{}{}
		}
	}
	slices.Sort(matched)
	if len(matched) == 0 {
		delete(idx.nodeToPools, copied.Name)
	} else {
		idx.nodeToPools[copied.Name] = matched
	}
}

// DeleteNode removes nodeName from the topology index.
func (idx *ClusterTopologyIndex) DeleteNode(nodeName string) {
	if idx == nil || nodeName == "" {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if prevPools := idx.nodeToPools[nodeName]; len(prevPools) > 0 {
		for _, pn := range prevPools {
			if set := idx.poolToNodes[pn]; set != nil {
				delete(set, nodeName)
			}
		}
		delete(idx.nodeToPools, nodeName)
	}
	delete(idx.nodes, nodeName)
}

// UpsertPool updates the compiled pool selector and refreshes affected node links.
func (idx *ClusterTopologyIndex) UpsertPool(pool *v1.ResourcePool) {
	if idx == nil || pool == nil || pool.Name == "" || !pool.DeletionTimestamp.IsZero() {
		return
	}
	sel := labels.SelectorFromSet(pool.Spec.NodeSelector)
	pv := &compiledPoolView{
		Name:          pool.Name,
		RawSelector:   maps.Clone(pool.Spec.NodeSelector),
		Selector:      sel,
		EmptySelector: sel.Empty(),
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()

	idx.pools[pool.Name] = pv
	prevSet := idx.poolToNodes[pool.Name]
	nextSet := make(map[string]struct{})
	for nodeName, nv := range idx.nodes {
		if nodeMatchesPool(nv, pv) {
			nextSet[nodeName] = struct{}{}
			if _, had := prevSet[nodeName]; !had {
				list := idx.nodeToPools[nodeName]
				if !slices.Contains(list, pool.Name) {
					list = append(list, pool.Name)
					slices.Sort(list)
					idx.nodeToPools[nodeName] = list
				}
			}
		} else if _, had := prevSet[nodeName]; had {
			idx.removePoolFromNodeLocked(nodeName, pool.Name)
		}
	}
	if len(nextSet) == 0 {
		delete(idx.poolToNodes, pool.Name)
	} else {
		idx.poolToNodes[pool.Name] = nextSet
	}
}

// DeletePool removes poolName from the topology index.
func (idx *ClusterTopologyIndex) DeletePool(poolName string) {
	if idx == nil || poolName == "" {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if prevSet := idx.poolToNodes[poolName]; len(prevSet) > 0 {
		for nodeName := range prevSet {
			idx.removePoolFromNodeLocked(nodeName, poolName)
		}
		delete(idx.poolToNodes, poolName)
	}
	delete(idx.pools, poolName)
}

func (idx *ClusterTopologyIndex) removePoolFromNodeLocked(nodeName, poolName string) {
	list := idx.nodeToPools[nodeName]
	out := make([]string, 0, len(list))
	for _, p := range list {
		if p != poolName {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		delete(idx.nodeToPools, nodeName)
	} else {
		idx.nodeToPools[nodeName] = out
	}
}

// UpsertWorkspace incrementally updates the guaranteed-GPU reference counts by family.
func (idx *ClusterTopologyIndex) UpsertWorkspace(ws *v1.Workspace) {
	if idx == nil || ws == nil || ws.Name == "" {
		return
	}
	var nextFams []string
	if !capacity.IsInactiveWorkspaceForReservations(ws) && capacity.EffectiveReservedEnabled(ws, platform.ComputeConfig{}) {
		nextFams = ExtractWorkspaceReservedFamilies(ws)
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	for _, fam := range idx.wsReservedFamilies[ws.Name] {
		idx.reservedCountByFamily[fam]--
		if idx.reservedCountByFamily[fam] <= 0 {
			delete(idx.reservedCountByFamily, fam)
		}
	}
	if len(nextFams) == 0 {
		delete(idx.wsReservedFamilies, ws.Name)
		return
	}
	idx.wsReservedFamilies[ws.Name] = nextFams
	for _, fam := range nextFams {
		idx.reservedCountByFamily[fam]++
	}
}

// DeleteWorkspace removes wsName's guaranteed-GPU family reference counts.
func (idx *ClusterTopologyIndex) DeleteWorkspace(wsName string) {
	if idx == nil || wsName == "" {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	for _, fam := range idx.wsReservedFamilies[wsName] {
		idx.reservedCountByFamily[fam]--
		if idx.reservedCountByFamily[fam] <= 0 {
			delete(idx.reservedCountByFamily, fam)
		}
	}
	delete(idx.wsReservedFamilies, wsName)
}

// PoolsForNode returns the sorted slice of pool names referencing nodeName in O(1).
func (idx *ClusterTopologyIndex) PoolsForNode(nodeName string) []string {
	if idx == nil || nodeName == "" {
		return nil
	}
	idx.mu.RLock()
	pools := idx.nodeToPools[nodeName]
	out := slices.Clone(pools)
	idx.mu.RUnlock()
	return out
}

// RelevantNodesForPool returns pre-parsed ImmutableNodeViews for all nodes that
// either match poolName's selector, carry its managed taint, or carry its pool label,
// sorted deterministically by Node name. Zero NodeList DeepCopy or json.Unmarshal.
func (idx *ClusterTopologyIndex) RelevantNodesForPool(poolName string) []*ImmutableNodeView {
	if idx == nil || poolName == "" {
		return nil
	}
	idx.mu.RLock()
	set := idx.poolToNodes[poolName]
	if len(set) == 0 {
		idx.mu.RUnlock()
		return nil
	}
	out := make([]*ImmutableNodeView, 0, len(set))
	for nodeName := range set {
		if nv := idx.nodes[nodeName]; nv != nil {
			out = append(out, nv)
		}
	}
	idx.mu.RUnlock()
	slices.SortFunc(out, func(a, b *ImmutableNodeView) int {
		return cmp.Compare(a.Node.Name, b.Node.Name)
	})
	return out
}

// RelevantNodesForPoolSpec evaluates pool's relevant ImmutableNodeViews strictly under
// RLock without mutating idx.pools, using the O(1) reverse index when idx.pools[pool.Name]
// matches pool.Spec.NodeSelector and scanning idx.nodes read-only when the informer index
// has not yet processed a selector update or already deleted the pool.
func (idx *ClusterTopologyIndex) RelevantNodesForPoolSpec(pool *v1.ResourcePool) ([]*ImmutableNodeView, bool) {
	if idx == nil || pool == nil || pool.Name == "" {
		return nil, false
	}
	idx.mu.RLock()
	synced := idx.nodeSynced == nil || idx.nodeSynced()
	if !synced {
		idx.mu.RUnlock()
		return nil, false
	}
	var out []*ImmutableNodeView
	if curPV, ok := idx.pools[pool.Name]; ok && maps.Equal(curPV.RawSelector, pool.Spec.NodeSelector) {
		set := idx.poolToNodes[pool.Name]
		if len(set) > 0 {
			out = make([]*ImmutableNodeView, 0, len(set))
			for nodeName := range set {
				if nv := idx.nodes[nodeName]; nv != nil {
					out = append(out, nv)
				}
			}
		}
		idx.mu.RUnlock()
	} else {
		sel := labels.SelectorFromSet(pool.Spec.NodeSelector)
		tempPV := &compiledPoolView{
			Name:          pool.Name,
			RawSelector:   pool.Spec.NodeSelector,
			Selector:      sel,
			EmptySelector: sel.Empty(),
		}
		for _, nv := range idx.nodes {
			if nodeMatchesPool(nv, tempPV) {
				out = append(out, nv)
			}
		}
		idx.mu.RUnlock()
	}
	slices.SortFunc(out, func(a, b *ImmutableNodeView) int {
		return cmp.Compare(a.Node.Name, b.Node.Name)
	})
	return out, true
}

// NodesMatchingPoolSpec returns cached Nodes matching pool.Spec.NodeSelector under RLock
// without mutating idx.pools.
func (idx *ClusterTopologyIndex) NodesMatchingPoolSpec(pool *v1.ResourcePool) []*corev1.Node {
	if idx == nil || pool == nil || len(pool.Spec.NodeSelector) == 0 {
		return nil
	}
	sel := labels.SelectorFromSet(pool.Spec.NodeSelector)
	views, ok := idx.RelevantNodesForPoolSpec(pool)
	if !ok || len(views) == 0 {
		return nil
	}
	out := make([]*corev1.Node, 0, len(views))
	for _, nv := range views {
		if nv != nil && nv.Node != nil && sel.Matches(labels.Set(nv.Node.Labels)) {
			out = append(out, nv.Node)
		}
	}
	return out
}

// HasPool reports whether poolName has been indexed and initial Node events have synced.
func (idx *ClusterTopologyIndex) HasPool(poolName string) bool {
	if idx == nil || poolName == "" {
		return false
	}
	idx.mu.RLock()
	synced := idx.nodeSynced == nil || idx.nodeSynced()
	_, ok := idx.pools[poolName]
	idx.mu.RUnlock()
	return synced && ok
}

// HasSyncedWorkspaces reports whether initial Workspace events have synced into the index.
func (idx *ClusterTopologyIndex) HasSyncedWorkspaces() bool {
	if idx == nil {
		return false
	}
	idx.mu.RLock()
	synced := idx.wsSynced == nil || idx.wsSynced()
	idx.mu.RUnlock()
	return synced
}

// FamilyHasGuaranteedGPUs reports in O(1) whether at least one active Workspace
// holds a positive guaranteed GPU quota for family.
func (idx *ClusterTopologyIndex) FamilyHasGuaranteedGPUs(family string) bool {
	if idx == nil || family == "" {
		return false
	}
	idx.mu.RLock()
	count := idx.reservedCountByFamily[family]
	idx.mu.RUnlock()
	return count > 0
}
