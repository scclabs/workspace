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
	"maps"
	"reflect"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
	"github.com/scclabs/workspace/pkg/resourcepool"
)

const (
	phaseReady    = "Ready"
	phaseInvalid  = "Invalid"
	phasePending  = "Pending"
	phaseDegraded = "Degraded"
	phaseDraining = "Draining"
	phaseOffline  = "Offline"
	valueFalse    = "false"
)

// ResourcePoolReconciler manages physical node pool taints, Tidal availability
// windows, N+1 hot-spare capacity, and per-node capacity slot accounting.
type ResourcePoolReconciler struct {
	client.Client
	Config *platform.Loader
	// Now is injectable for deterministic Tidal schedule tests.
	Now func() time.Time
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=resourcepools,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=resourcepools/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=resourcepools/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups="",resources=pods;configmaps,verbs=get;list;watch
// +kubebuilder:rbac:groups=storage.k8s.io,resources=volumeattachments,verbs=get;list;watch

func (r *ResourcePoolReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// SetupWithManager registers the ResourcePool controller and pod nodeName index.
func (r *ResourcePoolReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &corev1.Pod{}, "spec.nodeName", func(obj client.Object) []string {
		pod, ok := obj.(*corev1.Pod)
		if !ok || pod.Spec.NodeName == "" {
			return nil
		}
		return []string{pod.Spec.NodeName}
	}); err != nil {
		return fmt.Errorf("index pods by spec.nodeName: %w", err)
	}

	deletionTransition := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld != nil && e.ObjectNew != nil &&
				e.ObjectOld.GetDeletionTimestamp().IsZero() &&
				!e.ObjectNew.GetDeletionTimestamp().IsZero()
		},
	}
	nodeChanged := predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return true },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			o, n := e.ObjectOld.(*corev1.Node), e.ObjectNew.(*corev1.Node)
			return !maps.Equal(o.Labels, n.Labels) || o.Spec.Unschedulable != n.Spec.Unschedulable ||
				!equality.Semantic.DeepEqual(o.Spec.Taints, n.Spec.Taints) ||
				!equality.Semantic.DeepEqual(o.Status.Allocatable, n.Status.Allocatable) ||
				instancetype.NodeReady(o) != instancetype.NodeReady(n)
		},
	}
	podChanged := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return scheduledPod(e.Object) },
		DeleteFunc: func(e event.DeleteEvent) bool { return scheduledPod(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			o, n := e.ObjectOld.(*corev1.Pod), e.ObjectNew.(*corev1.Pod)
			return o.Spec.NodeName != n.Spec.NodeName || o.Status.Phase != n.Status.Phase
		},
	}
	configChanged := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		if r.Config != nil {
			r.Config.Invalidate()
		}
		var list v1.ResourcePoolList
		if err := r.List(ctx, &list); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKey{Name: list.Items[i].Name}})
		}
		return out
	})
	isPlatformConfig := predicate.NewPredicateFuncs(func(o client.Object) bool {
		return o.GetName() == platform.ConfigMapName
	})

	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.ResourcePool{}, builder.WithPredicates(predicate.Or(predicate.GenerationChangedPredicate{}, deletionTransition))).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.poolsForNode), builder.WithPredicates(nodeChanged)).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.poolsForPod), builder.WithPredicates(podChanged)).
		Watches(&corev1.ConfigMap{}, configChanged, builder.WithPredicates(isPlatformConfig)).
		Named("resourcepool").
		Complete(r)
}

func scheduledPod(o client.Object) bool {
	p, ok := o.(*corev1.Pod)
	return ok && p.Spec.NodeName != ""
}

func (r *ResourcePoolReconciler) poolsForPod(ctx context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*corev1.Pod)
	if !ok || pod.Spec.NodeName == "" {
		return nil
	}
	var node corev1.Node
	if err := r.Get(ctx, client.ObjectKey{Name: pod.Spec.NodeName}, &node); err != nil {
		return nil
	}
	return r.poolsForNode(ctx, &node)
}

func (r *ResourcePoolReconciler) poolsForNode(ctx context.Context, obj client.Object) []reconcile.Request {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return nil
	}
	var pools v1.ResourcePoolList
	if err := r.List(ctx, &pools); err != nil {
		return nil
	}
	managed := resourcepool.ParseManagedPoolTaints(node.Annotations[naming.AnnotationManagedPoolTaints])
	out := make([]reconcile.Request, 0, len(pools.Items))
	for i := range pools.Items {
		p := &pools.Items[i]
		eff := resourcepool.EffectivePoolSpec(p)
		sel := labels.SelectorFromSet(eff.NodeSelector)
		_, ownsTaint := managed[p.Name]
		ownsLabel := node.Labels[naming.LabelPool] == p.Name
		autoShrink := p.Annotations[naming.AnnotationAutoManaged] == valueTrue && p.Status.TotalNodes > 0
		if sel.Matches(labels.Set(node.Labels)) || ownsTaint || ownsLabel || autoShrink {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKey{Name: p.Name}})
		}
	}
	slices.SortFunc(out, func(a, b reconcile.Request) int {
		return stringsCompare(a.Name, b.Name)
	})
	return out
}

func stringsCompare(a, b string) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

// Reconcile enforces pool taints / Tidal availability windows and recomputes pool
// capacity and nodeSlots from matching nodes.
func (r *ResourcePoolReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var pool v1.ResourcePool
	if err := r.Get(ctx, req.NamespacedName, &pool); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	base := pool.DeepCopy()

	if !pool.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.cleanup(ctx, &pool, base)
	}

	cfg, err := r.platformConfig(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}

	if resourcepool.IsTidalPool(&pool) && len(pool.Spec.NodeSelector) == 0 {
		if err := r.releasePoolOwnership(ctx, &pool, &base); err != nil {
			return ctrl.Result{}, err
		}
		clearInvalidPoolStatus(&pool, "SelectorRequired", "nodeSelector is required for Tidal ResourcePool")
		if err := r.patchPoolStatus(ctx, &pool, base); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	eff := resourcepool.EffectivePoolSpec(&pool)
	isTidal := resourcepool.IsTidalPool(&pool)
	sel := labels.SelectorFromSet(eff.NodeSelector)

	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes); err != nil {
		return ctrl.Result{}, fmt.Errorf("list nodes: %w", err)
	}
	matchedNodes, matchedSet := matchPoolNodes(nodes.Items, sel)

	var activeDrainingCount int32
	if isTidal && len(matchedSet) > 0 {
		cnt, err := r.countDrainingWorkloads(ctx, matchedSet)
		if err != nil {
			return ctrl.Result{}, err
		}
		activeDrainingCount = cnt
	}

	var tidalSpec *v1.ResourcePoolTidalSpec
	if isTidal {
		tidalSpec = pool.Spec.Tidal
	}
	eval := resourcepool.EvaluateTidalAvailability(tidalSpec, r.now(), int32(len(matchedNodes)), activeDrainingCount)
	if err := r.reconcileTidalNodeState(ctx, &pool, matchedNodes, isTidal, eval); err != nil {
		return ctrl.Result{}, err
	}

	wantTaints := buildDesiredPoolTaints(&pool, eff, isTidal, eval)
	hasManagedTaints := len(eff.NodeSelector) > 0 && (len(wantTaints) > 0 || isTidal)
	if hasManagedTaints && controllerutil.AddFinalizer(&pool, naming.FinalizerResourcePool) {
		if err := r.Patch(ctx, &pool, client.MergeFrom(base)); err != nil {
			return ctrl.Result{}, fmt.Errorf("add resourcepool finalizer: %w", err)
		}
		base = pool.DeepCopy()
	}

	if len(eff.NodeSelector) > 0 {
		if err := r.syncNodeTaintsAndLabels(ctx, &pool, wantTaints, sel, nodes.Items); err != nil {
			return ctrl.Result{}, err
		}
	} else if controllerutil.ContainsFinalizer(&pool, naming.FinalizerResourcePool) {
		if err := r.cleanupPoolTaints(ctx, pool.Name); err != nil {
			return ctrl.Result{}, err
		}
	}

	if err := ensureHardwareInstanceTypes(ctx, r.Client, matchedNodes, cfg.InstanceTypes); err != nil {
		return ctrl.Result{}, err
	}

	prov := resourcepool.EffectiveProvisioning(&pool.Spec)
	hasWarmingNodes, err := r.computePoolStatus(ctx, &pool, matchedNodes, cfg, isTidal, prov, eval, activeDrainingCount)
	if err != nil {
		return ctrl.Result{}, err
	}
	metrics.ObservePool(pool.Name, prov, pool.Status)

	if err := r.patchPoolStatus(ctx, &pool, base); err != nil {
		return ctrl.Result{}, err
	}
	return r.finishPoolReconcile(ctx, &pool, hasManagedTaints, isTidal, eval, hasWarmingNodes)
}

// finishPoolReconcile removes the resource-pool finalizer when the pool no longer
// owns taints and schedules the next Tidal transition.
func (r *ResourcePoolReconciler) finishPoolReconcile(
	ctx context.Context,
	pool *v1.ResourcePool,
	hasManagedTaints, isTidal bool,
	eval resourcepool.TidalEvaluation,
	hasWarmingNodes bool,
) (ctrl.Result, error) {
	if !hasManagedTaints && controllerutil.ContainsFinalizer(pool, naming.FinalizerResourcePool) {
		metaBase := pool.DeepCopy()
		controllerutil.RemoveFinalizer(pool, naming.FinalizerResourcePool)
		if err := r.Patch(ctx, pool, client.MergeFrom(metaBase)); err != nil {
			return ctrl.Result{}, fmt.Errorf("remove resourcepool finalizer: %w", err)
		}
	}
	if isTidal {
		if requeue := resourcepool.TidalRequeueInterval(eval, r.now(), hasWarmingNodes); requeue > 0 {
			return ctrl.Result{RequeueAfter: requeue}, nil
		}
	}
	return ctrl.Result{}, nil
}

func (r *ResourcePoolReconciler) platformConfig(ctx context.Context) (*platform.Config, error) {
	if r.Config != nil {
		return r.Config.Get(ctx)
	}
	return platform.Parse(nil)
}

func matchPoolNodes(nodes []corev1.Node, sel labels.Selector) ([]*corev1.Node, map[string]bool) {
	if sel.Empty() {
		return nil, nil
	}
	matched := make([]*corev1.Node, 0, len(nodes))
	set := make(map[string]bool)
	for i := range nodes {
		n := &nodes[i]
		if !sel.Matches(labels.Set(n.Labels)) {
			continue
		}
		matched = append(matched, n)
		set[n.Name] = true
	}
	return matched, set
}

func (r *ResourcePoolReconciler) reconcileTidalNodeState(
	ctx context.Context,
	pool *v1.ResourcePool,
	matchedNodes []*corev1.Node,
	isTidal bool,
	eval resourcepool.TidalEvaluation,
) error {
	if !isTidal {
		return nil
	}
	if eval.WindowOpen {
		for _, node := range matchedNodes {
			if instancetype.NodeHasTaintKey(node, naming.TaintTidalDraining) {
				if err := r.stripTaintKeyFromNode(ctx, node, naming.TaintTidalDraining); err != nil {
					return err
				}
			}
			warmingReady := !instancetype.NodeHasTaintKey(node, naming.TaintNodeWarming) || instancetype.NodeWarmingReady(node, pool)
			if instancetype.NodeHasTaintKey(node, naming.TaintNodeWarming) && warmingReady {
				if err := r.stripTaintKeyFromNode(ctx, node, naming.TaintNodeWarming); err != nil {
					return err
				}
			}
			if warmingReady && node.Spec.Unschedulable && node.Annotations[naming.AnnotationTidalCordoned] == pool.Name {
				if err := r.setTidalCordonOnNode(ctx, node, pool.Name, false); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if eval.State == v1.ResourcePoolAvailabilityStateDraining || eval.State == v1.ResourcePoolAvailabilityStateDrained {
		for _, node := range matchedNodes {
			if !node.Spec.Unschedulable {
				if err := r.setTidalCordonOnNode(ctx, node, pool.Name, true); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func buildDesiredPoolTaints(
	pool *v1.ResourcePool,
	eff v1.ResourcePoolSpec,
	isTidal bool,
	eval resourcepool.TidalEvaluation,
) []v1.ResourcePoolTaint {
	want := append([]v1.ResourcePoolTaint(nil), eff.Taints...)
	if isTidal && (eval.State == v1.ResourcePoolAvailabilityStatePreDrain ||
		eval.State == v1.ResourcePoolAvailabilityStateDraining ||
		eval.State == v1.ResourcePoolAvailabilityStateDrained) {
		want = append(want, v1.ResourcePoolTaint{
			Key:    naming.TaintTidalDraining,
			Value:  pool.Name,
			Effect: string(corev1.TaintEffectNoSchedule),
		})
	}
	return want
}

func (r *ResourcePoolReconciler) computePoolStatus(
	ctx context.Context,
	pool *v1.ResourcePool,
	matchedNodes []*corev1.Node,
	cfg *platform.Config,
	isTidal bool,
	prov string,
	eval resourcepool.TidalEvaluation,
	activeDrainingCount int32,
) (bool, error) {
	isOnDemandPool := prov == naming.ProvisioningOnDemand
	var (
		total, healthy, totalGPU, maxGPUPerNode, schedulableNodes int32
		schedulableGPU, schedulableFreeGPU, reclaimableSpotGPU    int32
		allocated                                                 int32
		nodeSlots                                                 []v1.ResourcePoolNodeSlot
		hasWarmingNodes                                           bool
	)

	for _, node := range matchedNodes {
		total++
		ready := instancetype.NodeReady(node)
		if ready {
			healthy++
		}
		gpu := instancetype.NodeGPUCount(node)
		totalGPU += gpu
		if gpu > maxGPUPerNode {
			maxGPUPerNode = gpu
		}
		nodePods, err := r.podsOnNode(ctx, node.Name)
		if err != nil {
			return false, err
		}
		stats, slot := resourcepool.SummarizeNodeAllocation(node, nodePods, isOnDemandPool)
		allocated += stats.AllocGPU

		warming := instancetype.NodeHasTaintKey(node, naming.TaintNodeWarming)
		draining := instancetype.NodeHasTaintKey(node, naming.TaintTidalDraining)
		if warming {
			hasWarmingNodes = true
		}
		if ready && !node.Spec.Unschedulable && !warming && !draining {
			schedulableNodes++
			schedulableGPU += gpu
			schedulableFreeGPU += max(gpu-stats.AllocGPU, 0)
			reclaimableSpotGPU += stats.ReclaimGPU
			nodeSlots = append(nodeSlots, slot)
		}
	}
	slices.SortFunc(nodeSlots, func(a, b v1.ResourcePoolNodeSlot) int {
		return stringsCompare(a.Node, b.Node)
	})

	var hotSpareGPUs int32
	if isOnDemandPool && totalGPU > 0 {
		hotSpareNodes := cfg.DefaultHotSpareNodes
		if pool.Spec.HotSpareNodes != nil {
			hotSpareNodes = *pool.Spec.HotSpareNodes
		}
		hotSpareGPUs = hotSpareNodes * maxGPUPerNode
	}

	free := max(schedulableFreeGPU, 0)
	if isTidal && !eval.WindowOpen {
		schedulableNodes = 0
		schedulableGPU = 0
		free = 0
		reclaimableSpotGPU = 0
		nodeSlots = nil
	}

	pool.Status.TotalNodes = total
	pool.Status.HealthyNodes = healthy
	pool.Status.TotalGPU = totalGPU
	pool.Status.HotSpareGPU = hotSpareGPUs
	pool.Status.AllocatedGPU = allocated
	pool.Status.FreeGPU = free
	pool.Status.ReclaimableSpotGPU = reclaimableSpotGPU
	pool.Status.NodeSlots = nodeSlots
	pool.Status.SchedulableNodes = schedulableNodes
	pool.Status.SchedulableGPU = schedulableGPU
	pool.Status.DrainingWorkloads = activeDrainingCount
	pool.Status.ObservedGeneration = pool.Generation

	applyPoolPhaseAndConditions(pool, isTidal, eval, total, healthy, schedulableNodes, totalGPU, free)
	return hasWarmingNodes, nil
}

func applyPoolPhaseAndConditions(
	pool *v1.ResourcePool,
	isTidal bool,
	eval resourcepool.TidalEvaluation,
	total, healthy, schedulableNodes, totalGPU, free int32,
) {
	if !isTidal {
		pool.Status.AvailabilityState = v1.ResourcePoolAvailabilityStateOnline
		pool.Status.NextTransitionAt = nil
		meta.RemoveStatusCondition(&pool.Status.Conditions, v1.ConditionTidalWindow)
		meta.RemoveStatusCondition(&pool.Status.Conditions, v1.ConditionPoolDrained)
		pool.Status.Phase = phaseRunning
		if healthy < total {
			pool.Status.Phase = phaseDegraded
		}
		if total == 0 {
			pool.Status.Phase = phasePending
		}
		setStatusCondition(&pool.Status.Conditions, metav1.Condition{
			Type:               v1.ConditionPoolCapacity,
			Status:             metav1.ConditionTrue,
			Reason:             "Observed",
			Message:            fmt.Sprintf("%d nodes, %d GPUs, %d free", total, totalGPU, free),
			ObservedGeneration: pool.Generation,
		})
		return
	}

	pool.Status.AvailabilityState = eval.State
	if eval.NextTransitionAt != nil {
		nt := metav1.NewTime(*eval.NextTransitionAt)
		pool.Status.NextTransitionAt = &nt
	} else {
		pool.Status.NextTransitionAt = nil
	}

	switch eval.State {
	case v1.ResourcePoolAvailabilityStateOnline:
		pool.Status.Phase = phaseRunning
		if healthy < total || schedulableNodes == 0 {
			pool.Status.Phase = phaseDegraded
		}
		setStatusCondition(&pool.Status.Conditions, metav1.Condition{
			Type:               v1.ConditionPoolCapacity,
			Status:             metav1.ConditionTrue,
			Reason:             "Observed",
			Message:            fmt.Sprintf("%d nodes (%d schedulable), %d GPUs (%d free)", total, schedulableNodes, totalGPU, free),
			ObservedGeneration: pool.Generation,
		})
	case v1.ResourcePoolAvailabilityStatePreDrain, v1.ResourcePoolAvailabilityStateDraining:
		pool.Status.Phase = phaseDraining
		setStatusCondition(&pool.Status.Conditions, metav1.Condition{
			Type:               v1.ConditionPoolCapacity,
			Status:             metav1.ConditionTrue,
			Reason:             "TidalDraining",
			Message:            eval.Message,
			ObservedGeneration: pool.Generation,
		})
	case v1.ResourcePoolAvailabilityStateDrained:
		pool.Status.Phase = phaseDraining
		setStatusCondition(&pool.Status.Conditions, metav1.Condition{
			Type:               v1.ConditionPoolCapacity,
			Status:             metav1.ConditionTrue,
			Reason:             "PoolDrained",
			Message:            eval.Message,
			ObservedGeneration: pool.Generation,
		})
	default:
		pool.Status.Phase = phaseOffline
		setStatusCondition(&pool.Status.Conditions, metav1.Condition{
			Type:               v1.ConditionPoolCapacity,
			Status:             metav1.ConditionTrue,
			Reason:             "TidalOffline",
			Message:            eval.Message,
			ObservedGeneration: pool.Generation,
		})
	}

	winStatus := metav1.ConditionFalse
	if eval.WindowOpen {
		winStatus = metav1.ConditionTrue
	}
	setStatusCondition(&pool.Status.Conditions, metav1.Condition{
		Type:               v1.ConditionTidalWindow,
		Status:             winStatus,
		Reason:             eval.Reason,
		Message:            eval.Message,
		ObservedGeneration: pool.Generation,
	})

	drainedStatus := metav1.ConditionFalse
	drainedReason := "WorkloadsActive"
	switch {
	case eval.Drained && !eval.WindowOpen:
		drainedStatus = metav1.ConditionTrue
		drainedReason = "Drained"
	case eval.WindowOpen:
		drainedReason = "WindowOpen"
	}
	setStatusCondition(&pool.Status.Conditions, metav1.Condition{
		Type:               v1.ConditionPoolDrained,
		Status:             drainedStatus,
		Reason:             drainedReason,
		Message:            eval.Message,
		ObservedGeneration: pool.Generation,
	})
}

func (r *ResourcePoolReconciler) podsOnNode(ctx context.Context, nodeName string) ([]corev1.Pod, error) {
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.MatchingFields{"spec.nodeName": nodeName}); err != nil {
		if err := r.List(ctx, &pods); err != nil {
			return nil, fmt.Errorf("list pods for node %s: %w", nodeName, err)
		}
	}
	return pods.Items, nil
}

func (r *ResourcePoolReconciler) patchPoolStatus(ctx context.Context, pool, base *v1.ResourcePool) error {
	if reflect.DeepEqual(pool.Status, base.Status) {
		return nil
	}
	if err := r.Status().Patch(ctx, pool, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("patch resourcepool status: %w", err)
	}
	return nil
}

func (r *ResourcePoolReconciler) releasePoolOwnership(ctx context.Context, pool *v1.ResourcePool, base **v1.ResourcePool) error {
	if controllerutil.ContainsFinalizer(pool, naming.FinalizerResourcePool) {
		if err := r.cleanupPoolTaints(ctx, pool.Name); err != nil {
			return err
		}
		controllerutil.RemoveFinalizer(pool, naming.FinalizerResourcePool)
		if err := r.Patch(ctx, pool, client.MergeFrom(*base)); err != nil {
			return fmt.Errorf("remove resourcepool finalizer: %w", err)
		}
		*base = pool.DeepCopy()
	}
	return nil
}

func (r *ResourcePoolReconciler) cleanup(ctx context.Context, pool, base *v1.ResourcePool) error {
	if err := r.cleanupPoolTaints(ctx, pool.Name); err != nil {
		return err
	}
	metrics.DeletePool(pool.Name)
	if controllerutil.RemoveFinalizer(pool, naming.FinalizerResourcePool) {
		if err := r.Patch(ctx, pool, client.MergeFrom(base)); err != nil {
			return fmt.Errorf("remove resourcepool finalizer: %w", err)
		}
		logf.FromContext(ctx).Info("Cleaned up ResourcePool", "resourcepool", pool.Name)
	}
	return nil
}

func (r *ResourcePoolReconciler) cleanupPoolTaints(ctx context.Context, poolName string) error {
	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes); err != nil {
		return fmt.Errorf("list nodes for pool cleanup: %w", err)
	}
	for i := range nodes.Items {
		node := &nodes.Items[i]
		managed := resourcepool.ParseManagedPoolTaints(node.Annotations[naming.AnnotationManagedPoolTaints])
		prev, ok := managed[poolName]
		cordonedByPool := node.Annotations[naming.AnnotationTidalCordoned] == poolName
		if !ok && !cordonedByPool {
			continue
		}
		orig := node.DeepCopy()
		if ok {
			delete(managed, poolName)
			node.Spec.Taints = resourcepool.ReconcileNodeTaints(node.Spec.Taints, prev, nil, managed)
			resourcepool.SetManagedPoolTaints(node, managed)
		}
		if cordonedByPool {
			node.Spec.Unschedulable = false
			delete(node.Annotations, naming.AnnotationTidalCordoned)
		}
		if !equality.Semantic.DeepEqual(orig, node) {
			if err := r.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
				return fmt.Errorf("cleanup taints on node %s: %w", node.Name, err)
			}
		}
	}
	return nil
}

func (r *ResourcePoolReconciler) syncNodeTaintsAndLabels(
	ctx context.Context,
	pool *v1.ResourcePool,
	wantTaints []v1.ResourcePoolTaint,
	sel labels.Selector,
	nodes []corev1.Node,
) error {
	isAutoPool := pool.Annotations[naming.AnnotationAutoManaged] == valueTrue
	for i := range nodes {
		node := &nodes[i]
		matched := sel.Matches(labels.Set(node.Labels))
		managed := resourcepool.ParseManagedPoolTaints(node.Annotations[naming.AnnotationManagedPoolTaints])
		prev, hadManaged := managed[pool.Name]
		if !matched && !hadManaged {
			continue
		}

		orig := node.DeepCopy()
		if matched {
			if !isAutoPool && node.Labels[naming.LabelAutoPool] != "" {
				delete(node.Labels, naming.LabelAutoPool)
			}
			if len(wantTaints) > 0 || hadManaged {
				if managed == nil {
					managed = map[string][]v1.ResourcePoolTaint{}
				}
				node.Spec.Taints = resourcepool.ReconcileNodeTaints(node.Spec.Taints, prev, wantTaints, managed)
				if len(wantTaints) > 0 {
					managed[pool.Name] = append([]v1.ResourcePoolTaint(nil), wantTaints...)
				} else {
					delete(managed, pool.Name)
				}
				resourcepool.SetManagedPoolTaints(node, managed)
			}
		} else {
			delete(managed, pool.Name)
			node.Spec.Taints = resourcepool.ReconcileNodeTaints(node.Spec.Taints, prev, nil, managed)
			resourcepool.SetManagedPoolTaints(node, managed)
		}

		if !equality.Semantic.DeepEqual(orig, node) {
			if err := r.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
				return fmt.Errorf("sync node %s for pool %s: %w", node.Name, pool.Name, err)
			}
		}
	}
	return nil
}

func (r *ResourcePoolReconciler) setTidalCordonOnNode(ctx context.Context, node *corev1.Node, poolName string, cordon bool) error {
	orig := node.DeepCopy()
	if cordon {
		if node.Spec.Unschedulable {
			return nil
		}
		node.Spec.Unschedulable = true
		if node.Annotations == nil {
			node.Annotations = map[string]string{}
		}
		node.Annotations[naming.AnnotationTidalCordoned] = poolName
	} else {
		if !node.Spec.Unschedulable || node.Annotations[naming.AnnotationTidalCordoned] != poolName {
			return nil
		}
		node.Spec.Unschedulable = false
		delete(node.Annotations, naming.AnnotationTidalCordoned)
	}
	if err := r.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
		return fmt.Errorf("tidal cordon=%v node %s: %w", cordon, node.Name, err)
	}
	return nil
}

func (r *ResourcePoolReconciler) countDrainingWorkloads(ctx context.Context, matchedNodes map[string]bool) (int32, error) {
	var pods corev1.PodList
	if err := r.List(ctx, &pods); err != nil {
		return 0, fmt.Errorf("list pods for tidal drain check: %w", err)
	}
	var count int32
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Spec.NodeName == "" || !matchedNodes[p.Spec.NodeName] {
			continue
		}
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		gpuReq, _, _ := instancetype.PodEffectiveRequests(p)
		if p.Labels[naming.LabelWorkspace] != "" || gpuReq > 0 {
			count++
		}
	}
	if r.Scheme() != nil && r.Scheme().Recognizes(storagev1.SchemeGroupVersion.WithKind("VolumeAttachment")) {
		var vas storagev1.VolumeAttachmentList
		err := r.List(ctx, &vas)
		if err == nil {
			for i := range vas.Items {
				va := &vas.Items[i]
				if va.Status.Attached && matchedNodes[va.Spec.NodeName] {
					count++
				}
			}
		} else if !meta.IsNoMatchError(err) && !runtime.IsNotRegisteredError(err) {
			return 0, fmt.Errorf("list volumeattachments for tidal drain check: %w", err)
		}
	}
	return count, nil
}

func (r *ResourcePoolReconciler) stripTaintKeyFromNode(ctx context.Context, node *corev1.Node, key string) error {
	if !instancetype.NodeHasTaintKey(node, key) {
		return nil
	}
	orig := node.DeepCopy()
	kept := make([]corev1.Taint, 0, len(node.Spec.Taints))
	for _, t := range node.Spec.Taints {
		if t.Key == key {
			continue
		}
		kept = append(kept, t)
	}
	node.Spec.Taints = kept
	if !equality.Semantic.DeepEqual(orig, node) {
		if err := r.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
			return fmt.Errorf("strip taint %s from node %s: %w", key, node.Name, err)
		}
	}
	return nil
}

func clearInvalidPoolStatus(pool *v1.ResourcePool, reason, msg string) {
	pool.Status.Phase = phaseInvalid
	pool.Status.TotalNodes = 0
	pool.Status.HealthyNodes = 0
	pool.Status.TotalGPU = 0
	pool.Status.HotSpareGPU = 0
	pool.Status.AllocatedGPU = 0
	pool.Status.FreeGPU = 0
	pool.Status.ReclaimableSpotGPU = 0
	pool.Status.NodeSlots = nil
	pool.Status.SchedulableNodes = 0
	pool.Status.SchedulableGPU = 0
	pool.Status.DrainingWorkloads = 0
	pool.Status.NextTransitionAt = nil
	if resourcepool.IsTidalPool(pool) {
		pool.Status.AvailabilityState = v1.ResourcePoolAvailabilityStateOffline
	}
	pool.Status.ObservedGeneration = pool.Generation
	setStatusCondition(&pool.Status.Conditions, metav1.Condition{
		Type:               v1.ConditionPoolCapacity,
		Status:             metav1.ConditionFalse,
		Reason:             reason,
		Message:            msg,
		ObservedGeneration: pool.Generation,
	})
}

func setStatusCondition(conditions *[]metav1.Condition, cond metav1.Condition) {
	if conditions == nil {
		return
	}
	meta.SetStatusCondition(conditions, cond)
}
