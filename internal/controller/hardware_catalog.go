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
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/capacity"
	"github.com/scclabs/workspace/pkg/naming"
)

// HardwareCatalogSnapshot is an immutable, compact (<2 KB) cluster hardware
// summary published atomically by CohortProjectionReconciler and read lock-free
// by NamespaceQueueReconciler to eliminate per-queue Node/ResourcePool lists and
// ComputeClusterCapacity recomputation.
type HardwareCatalogSnapshot struct {
	Flavors        []capacity.FlavorStatus
	GPUResources   []string
	RDMAResources  []string
	PoolFamilies   map[string]string
	Pools          []v1.ResourcePool
	CapacityResult capacity.ClusterCapacityResult
	CatalogHash    string
}

// HasPool reports whether a ResourcePool named name existed in this snapshot.
func (s *HardwareCatalogSnapshot) HasPool(name string) bool {
	if s == nil {
		return false
	}
	_, ok := s.PoolFamilies[name]
	return ok
}

// ClusterHardwareCatalog holds the latest atomic HardwareCatalogSnapshot and
// notifies subscribers (e.g. NamespaceQueueReconciler) only when CatalogHash
// changes — never on individual node count fluctuations, cordons, or Ready flaps.
type ClusterHardwareCatalog struct {
	snap atomic.Pointer[HardwareCatalogSnapshot]

	subMu sync.RWMutex
	subs  []chan event.GenericEvent
}

// NewClusterHardwareCatalog creates an empty atomic hardware catalog.
func NewClusterHardwareCatalog() *ClusterHardwareCatalog {
	return &ClusterHardwareCatalog{}
}

// Load returns the current immutable snapshot in O(1) without locking, or nil
// before the first CohortProjectionReconciler publication.
func (c *ClusterHardwareCatalog) Load() *HardwareCatalogSnapshot {
	if c == nil {
		return nil
	}
	return c.snap.Load()
}

// Hash returns the current structural CatalogHash, or empty if uninitialized.
func (c *ClusterHardwareCatalog) Hash() string {
	if snap := c.Load(); snap != nil {
		return snap.CatalogHash
	}
	return ""
}

// Subscribe returns a coalescing channel that receives an event whenever
// Update detects a structural CatalogHash change.
func (c *ClusterHardwareCatalog) Subscribe() <-chan event.GenericEvent {
	ch := make(chan event.GenericEvent, 1)
	if c == nil {
		return ch
	}
	c.subMu.Lock()
	c.subs = append(c.subs, ch)
	c.subMu.Unlock()
	return ch
}

// Update builds a compact immutable snapshot from the latest cluster capacity
// calculation, stores it atomically, and notifies subscribers only when
// CatalogHash changed. It returns whether CatalogHash changed.
func (c *ClusterHardwareCatalog) Update(
	res capacity.ClusterCapacityResult,
	pools []v1.ResourcePool,
	gpuResources, rdmaResources []string,
) bool {
	if c == nil {
		return false
	}

	flavors := slices.Clone(res.Flavors)
	slices.SortFunc(flavors, func(a, b capacity.FlavorStatus) int {
		return cmp.Compare(a.Flavor, b.Flavor)
	})

	gpus := sortedUniqueStrings(gpuResources)
	rdmas := sortedUniqueStrings(rdmaResources)

	poolStubs := make([]v1.ResourcePool, 0, len(pools))
	poolFamilies := make(map[string]string, len(pools))
	for i := range pools {
		p := &pools[i]
		if !p.DeletionTimestamp.IsZero() {
			continue
		}
		fam := ""
		if strings.TrimSpace(p.Spec.GPUModel) != "" {
			fam = naming.HardwareFamilyKey(p.Spec.GPUModel, p.Spec.RDMA)
		}
		poolFamilies[p.Name] = fam
		poolStubs = append(poolStubs, v1.ResourcePool{
			ObjectMeta: metav1.ObjectMeta{Name: p.Name},
			Spec: v1.ResourcePoolSpec{
				GPUModel: p.Spec.GPUModel,
				RDMA:     p.Spec.RDMA,
			},
		})
	}
	slices.SortFunc(poolStubs, func(a, b v1.ResourcePool) int {
		return cmp.Compare(a.Name, b.Name)
	})

	hash := computeCatalogHash(flavors, gpus, rdmas, poolStubs, poolFamilies)
	compactRes := capacity.ClusterCapacityResult{
		Phase:         res.Phase,
		InvariantHeld: res.InvariantHeld,
		Reason:        res.Reason,
		Message:       res.Message,
		Flavors:       flavors,
	}
	next := &HardwareCatalogSnapshot{
		Flavors:        flavors,
		GPUResources:   gpus,
		RDMAResources:  rdmas,
		PoolFamilies:   poolFamilies,
		Pools:          poolStubs,
		CapacityResult: compactRes,
		CatalogHash:    hash,
	}

	prev := c.snap.Swap(next)
	changed := prev == nil || prev.CatalogHash != hash
	if changed {
		c.notifySubscribers(hash)
	}
	return changed
}

func (c *ClusterHardwareCatalog) notifySubscribers(hash string) {
	ev := event.GenericEvent{
		Object: &v1.NamespaceQueue{
			ObjectMeta: metav1.ObjectMeta{Name: hash},
		},
	}
	c.subMu.RLock()
	for _, ch := range c.subs {
		select {
		case ch <- ev:
		default:
		}
	}
	c.subMu.RUnlock()
}

func sortedUniqueStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	for _, raw := range in {
		if s := strings.TrimSpace(raw); s != "" {
			out = append(out, s)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// computeCatalogHash hashes ONLY the structural hardware catalog properties that
// affect NamespaceQueue projections (flavors, GPU/RDMA resource names, and pool
// family bindings). Mutable capacity counts and node cordons are excluded.
func computeCatalogHash(
	flavors []capacity.FlavorStatus,
	gpus, rdmas []string,
	poolStubs []v1.ResourcePool,
	poolFamilies map[string]string,
) string {
	h := sha256.New()
	writePart := func(parts ...string) {
		for _, p := range parts {
			_, _ = h.Write([]byte(p))
			_, _ = h.Write([]byte{0})
		}
		_, _ = h.Write([]byte{'\n'})
	}
	writePart("flavors")
	for i := range flavors {
		fl := &flavors[i]
		rdmaFlag := valueFalse
		if fl.RDMA {
			rdmaFlag = valueTrue
		}
		writePart(fl.Flavor, fl.GPUModel, rdmaFlag, fl.GPUResource)
	}
	writePart("gpus")
	for _, g := range gpus {
		writePart(g)
	}
	writePart("rdmas")
	for _, r := range rdmas {
		writePart(r)
	}
	writePart("pools")
	for i := range poolStubs {
		name := poolStubs[i].Name
		writePart(name, poolFamilies[name])
	}
	return hex.EncodeToString(h.Sum(nil))
}
