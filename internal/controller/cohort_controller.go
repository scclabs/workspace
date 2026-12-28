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
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/capacity"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/metrics"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// DefaultCohortDebounce coalesces bursty Node, ResourcePool, and Workspace
// updates into a single cluster capacity projection pass.
const DefaultCohortDebounce = 250 * time.Millisecond

// CohortProjectionReconciler computes cluster-wide N+1 hot-spare capacity across
// Nodes, ResourcePools, and Workspaces (the single source of truth for
// guaranteed quotas), publishes the compact ClusterHardwareCatalog snapshot, and
// projects single-tier hardware-family Kueue ResourceFlavors, optional TAS
// Topologies, department Cohorts, cohort-shared ClusterQueues, WorkloadPriorityClasses,
// and the cluster root Cohort ("root-gpu-pool").
type CohortProjectionReconciler struct {
	client.Client
	APIReader client.Reader
	Config    *platformloader.Loader
	Recorder  events.EventRecorder
	Catalog   *ClusterHardwareCatalog
	// PublishCatalogConfigMap publishes the compact HardwareCatalogSnapshot to
	// ConfigMap/workspace-hardware-catalog in platformNamespace so shard workers
	// eliminate cluster-wide Node informers (RES-01).
	PublishCatalogConfigMap bool
	// KueueDisabled skips Kueue ResourceFlavor/Cohort/ClusterQueue/Topology/WPC
	// projection while still maintaining and publishing ClusterHardwareCatalog
	// so sharded WorkspaceReconcilers never stall when Kueue is absent/disabled.
	KueueDisabled bool
	// OptionalAPIServed gates optional Kueue CRDs (Topology, WorkloadPriorityClass)
	// consistently with BuildManagerCacheOptionsForMode. Nil falls back to RESTMapper.
	OptionalAPIServed func(schema.GroupVersionKind) bool

	// DebounceInterval optionally overrides DefaultCohortDebounce (250ms) when
	// managed via SetupWithManager. Set negative to disable debouncing.
	DebounceInterval time.Duration
	// Now optionally overrides time.Now in tests.
	Now func() time.Time

	stateMu           sync.Mutex
	watchEnabled      bool
	lastReconcileAt   time.Time
	lastPhase         string
	lastMessage       string
	cohortConflicts   map[string]bool
	topologyConflicts map[string]bool
}

// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=resourcepools;workspaces,verbs=get;list;watch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=resourceflavors;cohorts;clusterqueues;workloadpriorityclasses,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=topologies,verbs=get;list;watch;create;update;patch;delete

func (r *CohortProjectionReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *CohortProjectionReconciler) debounceWindow() time.Duration {
	if r.DebounceInterval < 0 {
		return 0
	}
	if r.DebounceInterval > 0 {
		return r.DebounceInterval
	}
	r.stateMu.Lock()
	enabled := r.watchEnabled
	r.stateMu.Unlock()
	if enabled {
		return DefaultCohortDebounce
	}
	return 0
}

func (r *CohortProjectionReconciler) checkDebounce() time.Duration {
	window := r.debounceWindow()
	if window <= 0 {
		return 0
	}
	r.stateMu.Lock()
	last := r.lastReconcileAt
	r.stateMu.Unlock()
	if last.IsZero() {
		return 0
	}
	if elapsed := r.now().Sub(last); elapsed < window {
		return window - elapsed
	}
	return 0
}

func (r *CohortProjectionReconciler) recordReconciled() {
	r.stateMu.Lock()
	r.lastReconcileAt = r.now()
	r.stateMu.Unlock()
}

func (r *CohortProjectionReconciler) platformNamespace() string {
	if r.Config != nil && r.Config.Namespace != "" {
		return r.Config.Namespace
	}
	return platform.Namespace()
}

// SetupWithManager registers the cohort projection reconciler.
func (r *CohortProjectionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.stateMu.Lock()
	r.watchEnabled = true
	r.stateMu.Unlock()

	mapToRoot := handler.EnqueueRequestsFromMapFunc(func(context.Context, client.Object) []reconcile.Request {
		return []reconcile.Request{{NamespacedName: client.ObjectKey{Name: naming.RootCohort}}}
	})
	configChanged := handler.EnqueueRequestsFromMapFunc(func(context.Context, client.Object) []reconcile.Request {
		if r.Config != nil {
			r.Config.Invalidate()
		}
		return []reconcile.Request{{NamespacedName: client.ObjectKey{Name: naming.RootCohort}}}
	})
	isPlatformConfig := predicate.NewPredicateFuncs(func(o client.Object) bool {
		return o.GetNamespace() == r.platformNamespace() && o.GetName() == platform.ConfigMapName
	})
	managedKueueSelfHeal := managedKueueSelfHealPredicate()
	managedSharedCQSelfHeal := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		DeleteFunc: func(e event.DeleteEvent) bool {
			return e.Object != nil &&
				e.Object.GetLabels()[naming.LabelManagedBy] == naming.ManagedBy &&
				e.Object.GetLabels()[naming.LabelSharedQueue] == valueTrue
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return false
			}
			isShared := func(o client.Object) bool {
				return o.GetLabels()[naming.LabelManagedBy] == naming.ManagedBy &&
					o.GetLabels()[naming.LabelSharedQueue] == valueTrue
			}
			oldShared, newShared := isShared(e.ObjectOld), isShared(e.ObjectNew)
			if !oldShared && !newShared {
				return false
			}
			return oldShared != newShared ||
				e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() ||
				e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero()
		},
	}
	managedWPCSelfHeal := managedWPCSelfHealPredicate()
	b := ctrl.NewControllerManagedBy(mgr).
		Watches(&corev1.Node{}, mapToRoot, builder.WithPredicates(nodeHardwareChangedPredicate())).
		Watches(&v1.ResourcePool{}, mapToRoot, builder.WithPredicates(specOrDeletionPredicate)).
		Watches(&v1.Workspace{}, mapToRoot, builder.WithPredicates(workspaceReservationPredicate())).
		Watches(&corev1.ConfigMap{}, configChanged, builder.WithPredicates(isPlatformConfig))
	if !r.KueueDisabled {
		b = b.Watches(unstructuredCacheKey(kueue.CohortGVK), mapToRoot, builder.WithPredicates(managedKueueSelfHeal)).
			Watches(unstructuredCacheKey(kueue.ResourceFlavorGVK), mapToRoot, builder.WithPredicates(managedKueueSelfHeal)).
			Watches(unstructuredCacheKey(kueue.ClusterQueueGVK), mapToRoot, builder.WithPredicates(managedSharedCQSelfHeal))
		if r.isTopologyServed(mgr.GetRESTMapper()) {
			b = b.Watches(unstructuredCacheKey(kueue.TopologyGVK), mapToRoot, builder.WithPredicates(managedKueueSelfHeal))
		}
		if r.isWPCServed(mgr.GetRESTMapper()) {
			b = b.Watches(unstructuredCacheKey(kueue.WorkloadPriorityClassGVK), mapToRoot, builder.WithPredicates(managedWPCSelfHeal))
		}
	}
	return b.Named("cohort-projection").Complete(r)
}

func (r *CohortProjectionReconciler) isTopologyServed(rm meta.RESTMapper) bool {
	if r.OptionalAPIServed != nil {
		return r.OptionalAPIServed(kueue.TopologyGVK)
	}
	return kueue.TopologyInstalled(rm)
}

func (r *CohortProjectionReconciler) isWPCServed(rm meta.RESTMapper) bool {
	if r.OptionalAPIServed != nil {
		return r.OptionalAPIServed(kueue.WorkloadPriorityClassGVK)
	}
	return kueue.WorkloadPriorityClassInstalled(rm)
}

// Reconcile recomputes cluster capacity, publishes the ClusterHardwareCatalog
// snapshot, and projects Kueue ResourceFlavors, optional TAS Topologies,
// department Cohorts, and the root Cohort ("root-gpu-pool"). It is only
// registered when Kueue v1beta2 is installed and enabled.
func (r *CohortProjectionReconciler) Reconcile(ctx context.Context, _ ctrl.Request) (ctrl.Result, error) {
	if waitFor := r.checkDebounce(); waitFor > 0 {
		return ctrl.Result{RequeueAfter: waitFor}, nil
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
		defaultHotSpare = cfg.Compute.DefaultHotSpareNodes
		rdmaCfg = cfg.InstanceTypes.RDMA
		computeCfg = cfg.Compute
		rpCfg = cfg.ResourcePool
		gpuCfg = cfg.GPU
	}

	var (
		nodes      corev1.NodeList
		pools      v1.ResourcePoolList
		workspaces v1.WorkspaceList
	)
	if err := r.List(ctx, &nodes); err != nil {
		return ctrl.Result{}, fmt.Errorf("list nodes: %w", err)
	}
	if err := r.List(ctx, &pools); err != nil {
		return ctrl.Result{}, fmt.Errorf("list resourcepools: %w", err)
	}
	if err := r.List(ctx, &workspaces); err != nil && !meta.IsNoMatchError(err) {
		return ctrl.Result{}, fmt.Errorf("list workspaces: %w", err)
	}

	opts := capacity.ClusterCapacityOptions{
		DefaultHotSpareNodes: defaultHotSpare,
		ComputeConfig:        computeCfg,
		ResourcePoolConfig:   rpCfg,
		GPUResources:         gpuCfg.ResourceNames,
	}
	res := capacity.ComputeClusterCapacity(opts, nodes.Items, pools.Items, workspaces.Items)
	observeCohortMetrics(res)

	gpuResources := instancetype.ClusterGPUResourceNames(nodes.Items, gpuCfg.ResourceNames)
	extraResources := instancetype.ClusterRDMAResourceNames(nodes.Items, rdmaCfg)

	if !r.KueueDisabled {
		topologySupported := r.isTopologyServed(r.RESTMapper())
		desiredFlavors := map[string]bool{}
		desiredTopologies := map[string]bool{}
		appliedTopologies := map[string]bool{}
		activeTopoConflicts := map[string]bool{}
		cohortFlavors := make([]kueue.FlavorQuota, 0, len(res.Projections))
		for _, proj := range res.Projections {
			poolName := ""
			if proj.OwningPool != nil {
				poolName = proj.OwningPool.Name
			}
			topologyName := proj.TopologyName
			if len(proj.TopologyLevels) > 0 {
				if topologySupported && topologyName != "" {
					if !appliedTopologies[topologyName] {
						supported, err := r.ensureManagedTopology(ctx, topologyName, proj.TopologyLevels, activeTopoConflicts)
						if err != nil {
							return ctrl.Result{}, err
						}
						if !supported {
							topologySupported = false
							topologyName = ""
						} else {
							appliedTopologies[topologyName] = true
							desiredTopologies[topologyName] = true
						}
					}
				} else {
					topologyName = ""
				}
			} else if topologyName != "" && !topologySupported {
				topologyName = ""
			}

			desiredFlavors[proj.Name] = true
			rf := kueue.ResourceFlavorWithTopology(proj.Name, poolName, proj.NodeLabels, proj.Taints, topologyName)
			if _, err := applyIfChanged(ctx, r.Client, rf); err != nil {
				return ctrl.Result{}, fmt.Errorf("apply ResourceFlavor %s: %w", proj.Name, err)
			}
			cohortFlavors = append(cohortFlavors, kueue.FlavorQuota{
				Name:        proj.Name,
				GPUResource: proj.GPUResource,
				NominalGPU:  proj.EffectiveCohortGPUs,
			})
		}
		r.setActiveConflicts(&r.topologyConflicts, activeTopoConflicts)

		rootCohort := kueue.RootCohortWithResources(naming.RootCohort, cohortFlavors, gpuResources, extraResources)
		if _, err := applyIfChanged(ctx, r.Client, rootCohort); err != nil {
			return ctrl.Result{}, fmt.Errorf("apply Cohort %s: %w", naming.RootCohort, err)
		}
		r.observeCapacityTransition(ctx, rootCohort, res)

		if err := r.reconcileDepartmentCohorts(ctx, workspaces.Items, computeCfg); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.reconcileWorkloadPriorityClasses(ctx); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.reconcileSharedElasticClusterQueues(ctx, workspaces.Items, &res, pools.Items, computeCfg, gpuResources, extraResources); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.pruneStaleResourceFlavors(ctx, desiredFlavors); err != nil {
			return ctrl.Result{}, err
		}
		if topologySupported {
			if err := r.pruneStaleTopologies(ctx, desiredTopologies); err != nil {
				return ctrl.Result{}, err
			}
		}
	}
	if r.Catalog != nil {
		r.Catalog.Update(res, pools.Items, gpuResources, extraResources)
		if r.PublishCatalogConfigMap {
			if err := publishHardwareCatalogConfigMap(ctx, r.Client, r.platformNamespace(), r.Catalog.Load()); err != nil {
				return ctrl.Result{}, fmt.Errorf("publish hardware catalog ConfigMap: %w", err)
			}
		}
	}
	r.recordReconciled()
	return ctrl.Result{}, nil
}

func observeCohortMetrics(res capacity.ClusterCapacityResult) {
	flavorMetrics := make([]metrics.CohortFlavorMetric, 0, len(res.Flavors))
	for _, f := range res.Flavors {
		flavorMetrics = append(flavorMetrics, metrics.CohortFlavorMetric{
			Flavor:                f.Flavor,
			SchedulableGPUs:       f.SchedulableGPUs,
			ReservedGPUs:          f.ReservedWorkspaceGPUs,
			HotSpareGPUs:          f.HotSpareGPUs,
			SellableGuaranteeGPUs: f.SellableGuaranteeGPUs,
			ShortfallGPUs:         f.DegradedShortfallGPUs,
		})
	}
	metrics.ObserveCohort(res.Phase, res.InvariantHeld, flavorMetrics)
}

func (r *CohortProjectionReconciler) observeCapacityTransition(
	ctx context.Context,
	rootCohort *unstructured.Unstructured,
	res capacity.ClusterCapacityResult,
) {
	r.stateMu.Lock()
	prevPhase := r.lastPhase
	prevMsg := r.lastMessage
	changed := prevPhase != res.Phase || prevMsg != res.Message
	if changed {
		r.lastPhase = res.Phase
		r.lastMessage = res.Message
	}
	r.stateMu.Unlock()

	if !changed {
		return
	}
	log := logf.FromContext(ctx)
	if res.Phase == phaseReady {
		if prevPhase == "" || prevPhase == phaseReady {
			return
		}
		log.Info("Cohort capacity invariant recovered",
			"cohort", naming.RootCohort,
			"previousPhase", prevPhase,
			"phase", res.Phase,
			"reason", res.Reason,
			"message", res.Message)
		r.recordCohortEvent(ctx, rootCohort, corev1.EventTypeNormal, res.Reason, "Reconcile", "%s", res.Message)
		return
	}
	log.Info("Cohort capacity invariant degraded",
		"cohort", naming.RootCohort,
		"previousPhase", prevPhase,
		"phase", res.Phase,
		"invariantHeld", res.InvariantHeld,
		"reason", res.Reason,
		"message", res.Message)
	r.recordCohortEvent(ctx, rootCohort, corev1.EventTypeWarning, res.Reason, "Reconcile", "%s", res.Message)
}

func (r *CohortProjectionReconciler) recordCohortEvent(
	ctx context.Context,
	fallback *unstructured.Unstructured,
	eventType, reason, action, note string,
	args ...any,
) {
	if r.Recorder == nil {
		return
	}
	target := fallback
	live := &unstructured.Unstructured{}
	live.SetGroupVersionKind(kueue.CohortGVK)
	if err := r.Get(ctx, client.ObjectKey{Name: naming.RootCohort}, live); err == nil {
		target = live
	}
	if target == nil {
		return
	}
	r.Recorder.Eventf(target, nil, eventType, reason, action, note, args...)
}

func isManagedDepartmentCohort(cohort *unstructured.Unstructured) bool {
	if cohort == nil || cohort.GetName() == naming.RootCohort {
		return false
	}
	lbls := cohort.GetLabels()
	return lbls[naming.LabelManagedBy] == naming.ManagedBy &&
		lbls[naming.LabelCohortManaged] == valueTrue
}

func isManagedTopology(topo *unstructured.Unstructured) bool {
	return topo != nil && topo.GetLabels()[naming.LabelManagedBy] == naming.ManagedBy
}

func (r *CohortProjectionReconciler) markConflictOnce(conflicts *map[string]bool, active map[string]bool, name string) bool {
	if active != nil {
		if active[name] {
			return false
		}
		active[name] = true
	}
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	return *conflicts == nil || !(*conflicts)[name]
}

func (r *CohortProjectionReconciler) setActiveConflicts(dst *map[string]bool, active map[string]bool) {
	r.stateMu.Lock()
	*dst = active
	r.stateMu.Unlock()
}

func (r *CohortProjectionReconciler) getForConflictCheck(
	ctx context.Context, key client.ObjectKey, dst client.Object,
) error {
	err := r.Get(ctx, key, dst)
	if apierrors.IsNotFound(err) && r.APIReader != nil {
		// SEC-10: The manager cache filters Kueue objects by managed-by=workspace,
		// so a pre-existing unmanaged Topology/Cohort/WPC returns 404 from cache.
		// Re-check via uncached APIReader before creating/applying so unmanaged
		// admin objects are never hijacked or subsequently pruned.
		return r.APIReader.Get(ctx, key, dst)
	}
	return err
}

func (r *CohortProjectionReconciler) ensureManagedTopology(
	ctx context.Context,
	topologyName string,
	levels []string,
	activeConflicts map[string]bool,
) (bool, error) {
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(kueue.TopologyGVK)
	err := r.getForConflictCheck(ctx, client.ObjectKey{Name: topologyName}, existing)
	foundExisting := false
	switch {
	case meta.IsNoMatchError(err):
		return false, nil
	case err == nil:
		foundExisting = true
		if !isManagedTopology(existing) {
			if r.markConflictOnce(&r.topologyConflicts, activeConflicts, topologyName) {
				logf.FromContext(ctx).Info("Skipping unmanaged Topology conflict", "topology", topologyName)
				recordEventf(r.Recorder, existing, corev1.EventTypeWarning, reasonTopologyConflict, "Reconcile",
					"Topology %s already exists without %s=%s; skipping overwrite",
					topologyName, naming.LabelManagedBy, naming.ManagedBy)
			}
			return true, nil
		}
	case !apierrors.IsNotFound(err):
		return true, fmt.Errorf("get Topology %s: %w", topologyName, err)
	}

	topo := kueue.Topology(topologyName, levels)
	if foundExisting && managedObjectMatches(topo, existing) {
		return true, nil
	}
	if err := apply(ctx, r.Client, topo); err != nil {
		if meta.IsNoMatchError(err) {
			return false, nil
		}
		return true, fmt.Errorf("apply Topology %s: %w", topologyName, err)
	}
	return true, nil
}

func (r *CohortProjectionReconciler) reconcileDepartmentCohorts(
	ctx context.Context,
	workspaces []v1.Workspace,
	computeCfg platform.ComputeConfig,
) error {
	desired := map[string]bool{}
	for i := range workspaces {
		ws := &workspaces[i]
		if capacity.IsInactiveWorkspaceForReservations(ws) {
			continue
		}
		if dept := naming.DepartmentCohortName(ws.Spec.Compute.Cohort); dept != "" {
			desired[dept] = true
		}
	}
	deptNames := make([]string, 0, len(desired))
	for name := range desired {
		deptNames = append(deptNames, name)
	}
	slices.Sort(deptNames)

	var deptWeight *int32
	if computeCfg.EffectiveFairSharingEnabled() {
		w := int32(1)
		deptWeight = &w
	}
	activeConflicts := map[string]bool{}
	for _, dept := range deptNames {
		if dept == naming.RootCohort {
			continue
		}
		existing := &unstructured.Unstructured{}
		existing.SetGroupVersionKind(kueue.CohortGVK)
		err := r.getForConflictCheck(ctx, client.ObjectKey{Name: dept}, existing)
		foundExisting := false
		switch {
		case meta.IsNoMatchError(err):
			return nil
		case err == nil:
			foundExisting = true
			if !isManagedDepartmentCohort(existing) {
				if r.markConflictOnce(&r.cohortConflicts, activeConflicts, dept) {
					logf.FromContext(ctx).Info("Skipping unmanaged department Cohort conflict", "cohort", dept)
					recordEventf(r.Recorder, existing, corev1.EventTypeWarning, reasonCohortConflict, "Reconcile",
						"Cohort %s already exists without %s=%s and %s=%s; skipping overwrite",
						dept, naming.LabelManagedBy, naming.ManagedBy, naming.LabelCohortManaged, valueTrue)
				}
				continue
			}
		case !apierrors.IsNotFound(err):
			return fmt.Errorf("get department Cohort %s: %w", dept, err)
		}

		obj := kueue.DepartmentCohort(dept, naming.RootCohort, deptWeight)
		if foundExisting && managedObjectMatches(obj, existing) {
			continue
		}
		if err := apply(ctx, r.Client, obj); err != nil {
			return fmt.Errorf("apply department Cohort %s: %w", dept, err)
		}
	}
	r.setActiveConflicts(&r.cohortConflicts, activeConflicts)
	return r.pruneStaleDepartmentCohorts(ctx, desired)
}

func (r *CohortProjectionReconciler) reconcileWorkloadPriorityClasses(ctx context.Context) error {
	if !r.isWPCServed(r.RESTMapper()) {
		return nil
	}
	specs := []struct {
		name  string
		desc  string
		value int32
	}{
		{naming.WorkloadPriorityReserved, "Kueue workload priority for pre-paid reserved queue", naming.WorkloadPriorityReservedValue},
		{naming.WorkloadPriorityOnDemand, "Kueue workload priority for post-paid ondemand queue", naming.WorkloadPriorityOnDemandValue},
		{naming.WorkloadPrioritySpot, "Kueue workload priority for preemptible spot queue", naming.WorkloadPrioritySpotValue},
	}
	for _, s := range specs {
		existing := &unstructured.Unstructured{}
		existing.SetGroupVersionKind(kueue.WorkloadPriorityClassGVK)
		if getErr := r.getForConflictCheck(ctx, client.ObjectKey{Name: s.name}, existing); getErr == nil {
			if existing.GetLabels()[naming.LabelManagedBy] != naming.ManagedBy {
				logf.FromContext(ctx).Info("Skipping unmanaged WorkloadPriorityClass conflict", "workloadPriorityClass", s.name)
				continue
			}
		} else if meta.IsNoMatchError(getErr) {
			return nil
		} else if !apierrors.IsNotFound(getErr) {
			return fmt.Errorf("get WorkloadPriorityClass %s: %w", s.name, getErr)
		}
		wpc := kueue.WorkloadPriorityClass(s.name, s.desc, s.value)
		if _, err := applyIfChanged(ctx, r.Client, wpc); err != nil {
			if meta.IsNoMatchError(err) {
				return nil
			}
			return fmt.Errorf("apply WorkloadPriorityClass %s: %w", s.name, err)
		}
	}
	return nil
}

type sharedCQKey struct {
	cohort    string
	queueName string
}

func (r *CohortProjectionReconciler) reconcileSharedElasticClusterQueues(
	ctx context.Context,
	workspaces []v1.Workspace,
	capRes *capacity.ClusterCapacityResult,
	pools []v1.ResourcePool,
	computeCfg platform.ComputeConfig,
	gpuResources, extraResources []string,
) error {
	desired := map[string]sharedCQKey{}
	if computeCfg.EffectiveSharedElasticClusterQueue() {
		for i := range workspaces {
			ws := &workspaces[i]
			if capacity.IsInactiveWorkspaceForReservations(ws) {
				continue
			}
			cohort, wantOnDemand, wantSpot := capacity.ActiveSharedElasticQueues(ws, computeCfg)
			if wantOnDemand {
				cqName := naming.SharedClusterQueue(cohort, naming.OndemandQueueName)
				desired[cqName] = sharedCQKey{cohort: cohort, queueName: naming.OndemandQueueName}
			}
			if wantSpot {
				cqName := naming.SharedClusterQueue(cohort, naming.SpotQueueName)
				desired[cqName] = sharedCQKey{cohort: cohort, queueName: naming.SpotQueueName}
			}
		}
	}

	names := make([]string, 0, len(desired))
	for name := range desired {
		names = append(names, name)
	}
	slices.Sort(names)

	for _, cqName := range names {
		key := desired[cqName]
		lane := capacity.BuildSharedElasticClusterQueue(key.cohort, key.queueName, capRes, pools, computeCfg)
		cq := kueue.ClusterQueue(kueue.ClusterQueueOptions{
			Name:                       cqName,
			QueueName:                  lane.Name,
			Cohort:                     lane.Cohort,
			QueueClass:                 lane.QueueClass,
			Shared:                     true,
			QueueingStrategy:           lane.QueueingStrategy,
			Flavors:                    lane.Flavors,
			FairSharingWeight:          lane.FairSharingWeight,
			WithinClusterQueue:         lane.WithinClusterQueue,
			ReclaimWithinCohort:        lane.ReclaimWithinCohort,
			BorrowWithinCohortPolicy:   lane.BorrowWithinCohortPolicy,
			BorrowMaxPriorityThreshold: lane.BorrowMaxPriorityThreshold,
			ExtraResources:             extraResources,
			GPUResources:               gpuResources,
		})
		if _, err := applyIfChanged(ctx, r.Client, cq); err != nil {
			if meta.IsNoMatchError(err) {
				return nil
			}
			return fmt.Errorf("apply shared ClusterQueue %s: %w", cqName, err)
		}
	}

	return r.pruneStaleSharedClusterQueues(ctx, desired)
}

func (r *CohortProjectionReconciler) pruneStaleSharedClusterQueues(
	ctx context.Context,
	desired map[string]sharedCQKey,
) error {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(kueue.GroupVersion.WithKind("ClusterQueueList"))
	if err := r.List(ctx, list, client.MatchingLabels{
		naming.LabelManagedBy:   naming.ManagedBy,
		naming.LabelSharedQueue: valueTrue,
	}); err != nil {
		if meta.IsNoMatchError(err) {
			return nil
		}
		return fmt.Errorf("list managed shared ClusterQueues: %w", err)
	}
	for i := range list.Items {
		cq := &list.Items[i]
		if _, keep := desired[cq.GetName()]; keep || !cq.GetDeletionTimestamp().IsZero() {
			continue
		}
		if err := r.Delete(ctx, cq); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete stale shared ClusterQueue %s: %w", cq.GetName(), err)
		}
	}
	return nil
}

func (r *CohortProjectionReconciler) pruneStaleDepartmentCohorts(ctx context.Context, desired map[string]bool) error {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(kueue.GroupVersion.WithKind("CohortList"))
	if err := r.List(ctx, list, client.MatchingLabels{
		naming.LabelManagedBy:     naming.ManagedBy,
		naming.LabelCohortManaged: valueTrue,
	}); err != nil {
		if meta.IsNoMatchError(err) {
			return nil
		}
		return fmt.Errorf("list managed department Cohorts: %w", err)
	}
	for i := range list.Items {
		cohort := &list.Items[i]
		name := cohort.GetName()
		if !isManagedDepartmentCohort(cohort) || desired[name] || !cohort.GetDeletionTimestamp().IsZero() {
			continue
		}
		if err := r.Delete(ctx, cohort); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete stale department Cohort %s: %w", name, err)
		}
	}
	return nil
}

func isManagedResourceFlavor(rf *unstructured.Unstructured) bool {
	return rf != nil && rf.GetLabels()[naming.LabelManagedBy] == naming.ManagedBy
}

func (r *CohortProjectionReconciler) pruneStaleResourceFlavors(ctx context.Context, desired map[string]bool) error {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(kueue.GroupVersion.WithKind("ResourceFlavorList"))
	if err := r.List(ctx, list, client.MatchingLabels{naming.LabelManagedBy: naming.ManagedBy}); err != nil {
		if meta.IsNoMatchError(err) {
			return nil
		}
		return fmt.Errorf("list managed ResourceFlavors: %w", err)
	}
	for i := range list.Items {
		rf := &list.Items[i]
		name := rf.GetName()
		if !isManagedResourceFlavor(rf) || desired[name] || !rf.GetDeletionTimestamp().IsZero() {
			continue
		}
		if err := r.Delete(ctx, rf); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete stale ResourceFlavor %s: %w", name, err)
		}
	}
	return nil
}

func (r *CohortProjectionReconciler) pruneStaleTopologies(ctx context.Context, desired map[string]bool) error {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(kueue.GroupVersion.WithKind("TopologyList"))
	if err := r.List(ctx, list, client.MatchingLabels{naming.LabelManagedBy: naming.ManagedBy}); err != nil {
		if meta.IsNoMatchError(err) {
			return nil
		}
		return fmt.Errorf("list managed Topologies: %w", err)
	}
	for i := range list.Items {
		topo := &list.Items[i]
		name := topo.GetName()
		if !isManagedTopology(topo) || desired[name] || !topo.GetDeletionTimestamp().IsZero() {
			continue
		}
		if err := r.Delete(ctx, topo); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete stale Topology %s: %w", name, err)
		}
	}
	return nil
}

func managedKueueSelfHealPredicate() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		DeleteFunc: func(e event.DeleteEvent) bool {
			return e.Object != nil && e.Object.GetLabels()[naming.LabelManagedBy] == naming.ManagedBy
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return false
			}
			oldManaged := e.ObjectOld.GetLabels()[naming.LabelManagedBy] == naming.ManagedBy
			newManaged := e.ObjectNew.GetLabels()[naming.LabelManagedBy] == naming.ManagedBy
			if !oldManaged && !newManaged {
				return false
			}
			return oldManaged != newManaged ||
				e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() ||
				e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero() ||
				unstructuredSpecChanged(e.ObjectOld, e.ObjectNew)
		},
	}
}

func managedWPCSelfHealPredicate() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		DeleteFunc: func(e event.DeleteEvent) bool {
			return e.Object != nil && e.Object.GetLabels()[naming.LabelManagedBy] == naming.ManagedBy
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return false
			}
			oldManaged := e.ObjectOld.GetLabels()[naming.LabelManagedBy] == naming.ManagedBy
			newManaged := e.ObjectNew.GetLabels()[naming.LabelManagedBy] == naming.ManagedBy
			if !oldManaged && !newManaged {
				return false
			}
			if oldManaged != newManaged ||
				e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero() {
				return true
			}
			oldU, okOld := e.ObjectOld.(*unstructured.Unstructured)
			newU, okNew := e.ObjectNew.(*unstructured.Unstructured)
			if !okOld || !okNew {
				return e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration()
			}
			return !unstructuredValueEqual(oldU.Object["value"], newU.Object["value"]) ||
				unstructuredString(oldU.Object["description"]) != unstructuredString(newU.Object["description"])
		},
	}
}
