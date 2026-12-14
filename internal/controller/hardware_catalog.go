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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/capacity"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// HardwareCatalogSnapshot is an immutable, compact (<2 KB) cluster hardware
// summary published atomically by CohortProjectionReconciler and read lock-free
// by WorkspaceReconciler to eliminate per-queue Node/ResourcePool lists and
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
// notifies subscribers (e.g. WorkspaceReconciler) only when CatalogHash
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
		Object: &v1.Workspace{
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
// affect Workspace queue projections (flavors, GPU/RDMA resource names, and pool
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

const hardwareCatalogConfigMapKey = "catalog.json"

type hardwareCatalogWirePool struct {
	Name     string `json:"name"`
	GPUModel string `json:"gpuModel,omitempty"`
	RDMA     bool   `json:"rdma,omitempty"`
}

type hardwareCatalogWire struct {
	Phase         string                    `json:"phase,omitempty"`
	InvariantHeld bool                      `json:"invariantHeld,omitempty"`
	Reason        string                    `json:"reason,omitempty"`
	Message       string                    `json:"message,omitempty"`
	Flavors       []capacity.FlavorStatus   `json:"flavors,omitempty"`
	GPUResources  []string                  `json:"gpuResources,omitempty"`
	RDMAResources []string                  `json:"rdmaResources,omitempty"`
	Pools         []hardwareCatalogWirePool `json:"pools,omitempty"`
}

func publishHardwareCatalogConfigMap(
	ctx context.Context, c client.Client, platformNS string, snap *HardwareCatalogSnapshot,
) error {
	if c == nil || platformNS == "" || snap == nil {
		return nil
	}
	wire := hardwareCatalogWire{
		Phase:         snap.CapacityResult.Phase,
		InvariantHeld: snap.CapacityResult.InvariantHeld,
		Reason:        snap.CapacityResult.Reason,
		Message:       snap.CapacityResult.Message,
		Flavors:       snap.Flavors,
		GPUResources:  snap.GPUResources,
		RDMAResources: snap.RDMAResources,
		Pools:         make([]hardwareCatalogWirePool, 0, len(snap.Pools)),
	}
	for i := range snap.Pools {
		wire.Pools = append(wire.Pools, hardwareCatalogWirePool{
			Name:     snap.Pools[i].Name,
			GPUModel: snap.Pools[i].Spec.GPUModel,
			RDMA:     snap.Pools[i].Spec.RDMA,
		})
	}
	raw, err := json.Marshal(wire)
	if err != nil {
		return fmt.Errorf("marshal hardware catalog: %w", err)
	}
	cm := &corev1.ConfigMap{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.HardwareCatalogConfigMapName,
			Namespace: platformNS,
			Labels:    map[string]string{naming.LabelManagedBy: naming.ManagedBy},
		},
		Data: map[string]string{hardwareCatalogConfigMapKey: string(raw)},
	}
	_, err = applyIfChanged(ctx, c, cm)
	return err
}

// UpdateFromConfigMap decodes a compact HardwareCatalog ConfigMap published by
// the global CohortProjectionReconciler and updates the atomic catalog snapshot.
func (c *ClusterHardwareCatalog) UpdateFromConfigMap(cm *corev1.ConfigMap) (bool, error) {
	if c == nil || cm == nil {
		return false, nil
	}
	raw := strings.TrimSpace(cm.Data[hardwareCatalogConfigMapKey])
	if raw == "" {
		return false, nil
	}
	var wire hardwareCatalogWire
	if err := json.Unmarshal([]byte(raw), &wire); err != nil {
		return false, fmt.Errorf("unmarshal hardware catalog ConfigMap: %w", err)
	}
	pools := make([]v1.ResourcePool, 0, len(wire.Pools))
	for _, p := range wire.Pools {
		pools = append(pools, v1.ResourcePool{
			ObjectMeta: metav1.ObjectMeta{Name: p.Name},
			Spec: v1.ResourcePoolSpec{
				GPUModel: p.GPUModel,
				RDMA:     p.RDMA,
			},
		})
	}
	res := capacity.ClusterCapacityResult{
		Phase:         wire.Phase,
		InvariantHeld: wire.InvariantHeld,
		Reason:        wire.Reason,
		Message:       wire.Message,
		Flavors:       wire.Flavors,
	}
	return c.Update(res, pools, wire.GPUResources, wire.RDMAResources), nil
}

// HardwareCatalogSyncReconciler is a read-only reconciler used on non-global shards
// where CohortProjectionReconciler does not run. When ReadFromConfigMap is true
// (default for sharded/split deployments), it watches only the compact
// ConfigMap/workspace-hardware-catalog in platformNamespace with ZERO Node watches (RES-01).
type HardwareCatalogSyncReconciler struct {
	client.Client
	Config            *platformloader.Loader
	Catalog           *ClusterHardwareCatalog
	ReadFromConfigMap bool
}

type catalogWarmupRunnable struct {
	cache cache.Cache
	sync  func(context.Context) error
}

func (catalogWarmupRunnable) NeedLeaderElection() bool { return false }

func (w catalogWarmupRunnable) Start(ctx context.Context) error {
	if w.cache != nil && !w.cache.WaitForCacheSync(ctx) {
		return ctx.Err()
	}
	return w.sync(ctx)
}

func (r *HardwareCatalogSyncReconciler) platformNamespace() string {
	if r.Config != nil && strings.TrimSpace(r.Config.Namespace) != "" {
		return strings.TrimSpace(r.Config.Namespace)
	}
	return platform.Namespace()
}

// SetupWithManager registers read-only watches and a cold-start warmup runnable
// so Catalog.Load() is populated immediately on non-zero shards even on an empty cluster (B3).
func (r *HardwareCatalogSyncReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.Add(catalogWarmupRunnable{
		cache: mgr.GetCache(),
		sync: func(ctx context.Context) error {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: naming.RootCohort}})
			return err
		},
	}); err != nil {
		return fmt.Errorf("register hardware catalog warmup runnable: %w", err)
	}
	mapToCatalog := handler.EnqueueRequestsFromMapFunc(func(context.Context, client.Object) []reconcile.Request {
		return []reconcile.Request{{NamespacedName: client.ObjectKey{Name: naming.RootCohort}}}
	})
	if r.ReadFromConfigMap {
		platformNS := r.platformNamespace()
		isCatalogCM := predicate.NewPredicateFuncs(func(o client.Object) bool {
			return o != nil && o.GetNamespace() == platformNS && o.GetName() == naming.HardwareCatalogConfigMapName
		})
		return ctrl.NewControllerManagedBy(mgr).
			Watches(&corev1.ConfigMap{}, mapToCatalog, builder.WithPredicates(isCatalogCM)).
			Named("hardware-catalog-sync").
			Complete(r)
	}
	configChanged := handler.EnqueueRequestsFromMapFunc(func(context.Context, client.Object) []reconcile.Request {
		if r.Config != nil {
			r.Config.Invalidate()
		}
		return []reconcile.Request{{NamespacedName: client.ObjectKey{Name: naming.RootCohort}}}
	})
	isPlatformConfig := predicate.NewPredicateFuncs(func(o client.Object) bool {
		return o.GetNamespace() == r.platformNamespace() && o.GetName() == platform.ConfigMapName
	})
	return ctrl.NewControllerManagedBy(mgr).
		Watches(&corev1.Node{}, mapToCatalog, builder.WithPredicates(nodeHardwareChangedPredicate())).
		Watches(&v1.ResourcePool{}, mapToCatalog, builder.WithPredicates(specOrDeletionPredicate)).
		Watches(&corev1.ConfigMap{}, configChanged, builder.WithPredicates(isPlatformConfig)).
		Named("hardware-catalog-sync").
		Complete(r)
}

// Start satisfies manager.Runnable so callers can also run an initial cold-start sync directly.
func (r *HardwareCatalogSyncReconciler) Start(ctx context.Context) error {
	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: naming.RootCohort}})
	return err
}

// Reconcile refreshes the in-memory ClusterHardwareCatalog without modifying cluster state.
func (r *HardwareCatalogSyncReconciler) Reconcile(ctx context.Context, _ ctrl.Request) (ctrl.Result, error) {
	if r.Catalog == nil {
		return ctrl.Result{}, nil
	}
	if r.ReadFromConfigMap {
		cm := &corev1.ConfigMap{}
		err := r.Get(ctx, types.NamespacedName{
			Namespace: r.platformNamespace(),
			Name:      naming.HardwareCatalogConfigMapName,
		}, cm)
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("get hardware catalog ConfigMap: %w", err)
		}
		if _, err := r.Catalog.UpdateFromConfigMap(cm); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}
	var (
		defaultHotSpare int32
		rdmaCfg         platform.InstanceTypeRDMA
		computeCfg      platform.ComputeConfig
		rpCfg           platform.ResourcePoolConfig
		gpuCfg          platform.GPUConfig
	)
	if r.Config != nil {
		cfg, err := r.Config.Get(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
		defaultHotSpare = cfg.DefaultHotSpareNodes
		rdmaCfg = cfg.InstanceTypes.RDMA
		computeCfg = cfg.Compute
		rpCfg = cfg.ResourcePool
		gpuCfg = cfg.GPU
	}

	var (
		nodes corev1.NodeList
		pools v1.ResourcePoolList
	)
	if err := r.List(ctx, &nodes); err != nil {
		return ctrl.Result{}, fmt.Errorf("list nodes: %w", err)
	}
	if err := r.List(ctx, &pools); err != nil {
		return ctrl.Result{}, fmt.Errorf("list resourcepools: %w", err)
	}
	opts := capacity.ClusterCapacityOptions{
		DefaultHotSpareNodes: defaultHotSpare,
		ComputeConfig:        computeCfg,
		ResourcePoolConfig:   rpCfg,
		GPUResources:         gpuCfg.ResourceNames,
	}
	res := capacity.ComputeClusterCapacity(opts, nodes.Items, pools.Items, nil)
	gpuResources := instancetype.ClusterGPUResourceNames(nodes.Items, gpuCfg.ResourceNames)
	extraResources := instancetype.ClusterRDMAResourceNames(nodes.Items, rdmaCfg)
	r.Catalog.Update(res, pools.Items, gpuResources, extraResources)
	return ctrl.Result{}, nil
}
