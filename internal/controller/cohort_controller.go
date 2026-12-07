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
	"strings"
	"sync"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/capacity"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// CohortProjectionReconciler computes cluster-wide N+1 hot-spare capacity across
// Nodes, ResourcePools, and NamespaceQueues (the single source of truth for
// guaranteed quotas), and projects single-tier hardware-family Kueue ResourceFlavors,
// optional TAS Topologies, department Cohorts, and the cluster root Cohort ("root-gpu-pool").
type CohortProjectionReconciler struct {
	client.Client
	Config   *platform.Loader
	Recorder events.EventRecorder

	stateMu     sync.Mutex
	lastPhase   string
	lastMessage string
}

// +kubebuilder:rbac:groups="",resources=nodes;configmaps,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=resourcepools;namespacequeues,verbs=get;list;watch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=resourceflavors;cohorts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=topologies,verbs=get;list;watch;create;update;patch;delete

func (r *CohortProjectionReconciler) platformNamespace() string {
	if r.Config != nil && r.Config.Namespace != "" {
		return r.Config.Namespace
	}
	return platform.DefaultNamespace
}

// SetupWithManager registers the cohort projection reconciler.
func (r *CohortProjectionReconciler) SetupWithManager(mgr ctrl.Manager) error {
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
	return ctrl.NewControllerManagedBy(mgr).
		Watches(&corev1.Node{}, mapToRoot, builder.WithPredicates(nodeHardwareChangedPredicate())).
		Watches(&v1.ResourcePool{}, mapToRoot, builder.WithPredicates(specOrDeletionPredicate)).
		Watches(&v1.NamespaceQueue{}, mapToRoot, builder.WithPredicates(specOrDeletionPredicate)).
		Watches(&corev1.ConfigMap{}, configChanged, builder.WithPredicates(isPlatformConfig)).
		Named("cohort-projection").
		Complete(r)
}

// Reconcile recomputes cluster capacity and projects Kueue ResourceFlavors, optional
// TAS Topologies, department Cohorts, and the root Cohort ("root-gpu-pool"). It is
// only registered when Kueue v1beta2 is installed and enabled.
func (r *CohortProjectionReconciler) Reconcile(ctx context.Context, _ ctrl.Request) (ctrl.Result, error) {
	var (
		defaultHotSpare int32
		rdmaCfg         platform.InstanceTypeRDMA
		computeCfg      platform.ComputeConfig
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
		gpuCfg = cfg.GPU
	}

	var (
		nodes  corev1.NodeList
		pools  v1.ResourcePoolList
		queues v1.NamespaceQueueList
	)
	if err := r.List(ctx, &nodes); err != nil {
		return ctrl.Result{}, fmt.Errorf("list nodes: %w", err)
	}
	if err := r.List(ctx, &pools); err != nil {
		return ctrl.Result{}, fmt.Errorf("list resourcepools: %w", err)
	}
	if err := r.List(ctx, &queues); err != nil && !meta.IsNoMatchError(err) {
		return ctrl.Result{}, fmt.Errorf("list namespacequeues: %w", err)
	}

	opts := capacity.ClusterCapacityOptions{
		DefaultHotSpareNodes: defaultHotSpare,
		ComputeConfig:        computeCfg,
		GPUResources:         gpuCfg.ResourceNames,
	}
	res := capacity.ComputeClusterCapacity(opts, nodes.Items, pools.Items, queues.Items)
	observeCohortMetrics(res)

	topologySupported := kf.TopologyInstalled(r.RESTMapper())
	desiredTopologies := map[string]bool{}
	appliedTopologies := map[string]bool{}
	cohortFlavors := make([]kf.FlavorQuota, 0, len(res.Projections))
	desiredFlavors := make(map[string]bool, len(res.Projections))
	for _, proj := range res.Projections {
		poolName := ""
		if proj.OwningPool != nil {
			poolName = proj.OwningPool.Name
		}
		topologyName := proj.TopologyName
		if len(proj.TopologyLevels) > 0 {
			if topologySupported && topologyName != "" {
				if !appliedTopologies[topologyName] {
					topo := kf.Topology(topologyName, proj.TopologyLevels)
					if err := apply(ctx, r.Client, topo); err != nil {
						if meta.IsNoMatchError(err) {
							topologySupported = false
							topologyName = ""
						} else {
							return ctrl.Result{}, fmt.Errorf("apply Topology %s: %w", topologyName, err)
						}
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

		rf := kf.ResourceFlavorWithTopology(proj.Name, poolName, proj.NodeLabels, proj.Taints, topologyName)
		if err := apply(ctx, r.Client, rf); err != nil {
			return ctrl.Result{}, fmt.Errorf("apply ResourceFlavor %s: %w", proj.Name, err)
		}
		desiredFlavors[proj.Name] = true
		cohortFlavors = append(cohortFlavors, kf.FlavorQuota{
			Name:        proj.Name,
			GPUResource: proj.GPUResource,
			NominalGPU:  proj.EffectiveCohortGPUs,
		})
	}

	gpuResources := instancetype.ClusterGPUResourceNames(nodes.Items, gpuCfg.ResourceNames)
	extraResources := instancetype.ClusterRDMAResourceNames(nodes.Items, rdmaCfg)
	rootCohort := kf.RootCohortWithResources(naming.RootCohort, cohortFlavors, gpuResources, extraResources)
	if err := apply(ctx, r.Client, rootCohort); err != nil {
		return ctrl.Result{}, fmt.Errorf("apply Cohort %s: %w", naming.RootCohort, err)
	}
	r.observeCapacityTransition(ctx, rootCohort, res)

	if err := r.reconcileDepartmentCohorts(ctx, queues.Items, computeCfg); err != nil {
		return ctrl.Result{}, err
	}
	if topologySupported {
		if err := r.pruneStaleTopologies(ctx, desiredTopologies); err != nil {
			return ctrl.Result{}, err
		}
	}
	if err := r.pruneLegacyFlavors(ctx, desiredFlavors); err != nil {
		return ctrl.Result{}, err
	}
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
	live.SetGroupVersionKind(kf.CohortGVK)
	if err := r.Get(ctx, client.ObjectKey{Name: naming.RootCohort}, live); err == nil {
		target = live
	}
	if target == nil {
		return
	}
	r.Recorder.Eventf(target, nil, eventType, reason, action, note, args...)
}

func (r *CohortProjectionReconciler) reconcileDepartmentCohorts(
	ctx context.Context,
	queues []v1.NamespaceQueue,
	computeCfg platform.ComputeConfig,
) error {
	desired := map[string]bool{}
	for i := range queues {
		nq := &queues[i]
		if capacity.IsInactiveQueueForReservations(nq) {
			continue
		}
		if dept := naming.DepartmentCohortName(nq.Spec.Cohort); dept != "" {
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
	for _, dept := range deptNames {
		obj := kf.DepartmentCohort(dept, naming.RootCohort, deptWeight)
		if err := apply(ctx, r.Client, obj); err != nil {
			return fmt.Errorf("apply department Cohort %s: %w", dept, err)
		}
	}
	return r.pruneStaleDepartmentCohorts(ctx, desired)
}

func (r *CohortProjectionReconciler) pruneStaleDepartmentCohorts(ctx context.Context, desired map[string]bool) error {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(kf.KueueGroupVersion.WithKind("CohortList"))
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
		if name == naming.RootCohort || desired[name] || !cohort.GetDeletionTimestamp().IsZero() {
			continue
		}
		if err := r.Delete(ctx, cohort); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete stale department Cohort %s: %w", name, err)
		}
	}
	return nil
}

func (r *CohortProjectionReconciler) pruneStaleTopologies(ctx context.Context, desired map[string]bool) error {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(kf.KueueGroupVersion.WithKind("TopologyList"))
	if err := r.List(ctx, list, client.MatchingLabels{naming.LabelManagedBy: naming.ManagedBy}); err != nil {
		if meta.IsNoMatchError(err) {
			return nil
		}
		return fmt.Errorf("list managed Topologies: %w", err)
	}
	for i := range list.Items {
		topo := &list.Items[i]
		name := topo.GetName()
		if desired[name] || !topo.GetDeletionTimestamp().IsZero() {
			continue
		}
		if err := r.Delete(ctx, topo); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete stale Topology %s: %w", name, err)
		}
	}
	return nil
}

// pruneLegacyFlavors removes pre-0.22.0 operator-managed ResourceFlavors suffixed
// with -ondemand, -tidal, or -iaas-spot once superseded by single-tier hardware
// family flavors. If Kueue holds a resource-in-use finalizer while old workloads
// drain, Delete marks the flavor Terminating without interrupting running Pods.
func (r *CohortProjectionReconciler) pruneLegacyFlavors(ctx context.Context, desired map[string]bool) error {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(kf.KueueGroupVersion.WithKind("ResourceFlavorList"))
	if err := r.List(ctx, list, client.MatchingLabels{naming.LabelManagedBy: naming.ManagedBy}); err != nil {
		if meta.IsNoMatchError(err) {
			return nil
		}
		return fmt.Errorf("list managed ResourceFlavors: %w", err)
	}
	for i := range list.Items {
		rf := &list.Items[i]
		name := rf.GetName()
		if desired[name] || !rf.GetDeletionTimestamp().IsZero() {
			continue
		}
		if !hasLegacyFlavorSuffix(name) {
			continue
		}
		if err := r.Delete(ctx, rf); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete legacy ResourceFlavor %s: %w", name, err)
		}
	}
	return nil
}

func hasLegacyFlavorSuffix(name string) bool {
	for _, suf := range naming.LegacyFlavorSuffixes {
		if strings.HasSuffix(name, suf) {
			return true
		}
	}
	return false
}
