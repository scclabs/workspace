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
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/tools/events"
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
	"github.com/scclabs/workspace/pkg/capacity"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
	"github.com/scclabs/workspace/pkg/resourcepool"
)

const (
	phaseReady    = "Ready"
	phasePending  = "Pending"
	phaseDegraded = "Degraded"
	valueFalse    = "false"
)

// ResourcePoolReconciler manages physical node pool taints, node warming clearance,
// N+1 hot-spare accounting, and per-node capacity slot observation.
type ResourcePoolReconciler struct {
	client.Client
	Config   *platform.Loader
	Recorder events.EventRecorder
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=resourcepools,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=resourcepools/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=resourcepools/finalizers,verbs=update
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespacequeues,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups="",resources=pods;configmaps,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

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
	podTerminal := func(p *corev1.Pod) bool {
		return p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed
	}
	podChanged := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return scheduledPod(e.Object) },
		DeleteFunc: func(e event.DeleteEvent) bool { return scheduledPod(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			o, n := e.ObjectOld.(*corev1.Pod), e.ObjectNew.(*corev1.Pod)
			return o.Spec.NodeName != n.Spec.NodeName || podTerminal(o) != podTerminal(n)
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

	allPools := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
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
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.ResourcePool{}, builder.WithPredicates(predicate.Or(predicate.GenerationChangedPredicate{}, deletionTransition))).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.poolsForNode), builder.WithPredicates(nodeChanged)).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.poolsForPod), builder.WithPredicates(podChanged)).
		Watches(&v1.NamespaceQueue{}, allPools, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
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
	return r.poolsForNodeOrPod(ctx, &node, false)
}

func (r *ResourcePoolReconciler) poolsForNode(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.poolsForNodeOrPod(ctx, obj, true)
}

func (r *ResourcePoolReconciler) poolsForNodeOrPod(ctx context.Context, obj client.Object, includeAutoShrink bool) []reconcile.Request {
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
	nodeLabels := labels.Set(node.Labels)
	for i := range pools.Items {
		p := &pools.Items[i]
		sel := labels.SelectorFromSet(p.Spec.NodeSelector)
		_, ownsTaint := managed[p.Name]
		ownsLabel := node.Labels[naming.LabelPool] == p.Name
		autoShrink := includeAutoShrink && p.Annotations[naming.AnnotationAutoManaged] == valueTrue && p.Status.TotalNodes > 0
		if sel.Matches(nodeLabels) || ownsTaint || ownsLabel || autoShrink {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKey{Name: p.Name}})
		}
	}
	slices.SortFunc(out, func(a, b reconcile.Request) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

// Reconcile enforces pool taints, clears warming taints once hardware is ready,
// and recomputes pool capacity and per-node slots from matching nodes.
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

	sel := labels.SelectorFromSet(pool.Spec.NodeSelector)

	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes); err != nil {
		return ctrl.Result{}, fmt.Errorf("list nodes: %w", err)
	}
	matchedNodes := matchPoolNodes(nodes.Items, sel)

	if err := r.clearReadyWarmingTaints(ctx, &pool, matchedNodes, cfg.GPU.ResourceNames); err != nil {
		return ctrl.Result{}, err
	}

	wantTaints := append([]v1.ResourcePoolTaint(nil), pool.Spec.Taints...)
	hasManagedTaints := len(pool.Spec.NodeSelector) > 0 && len(wantTaints) > 0
	if hasManagedTaints && controllerutil.AddFinalizer(&pool, naming.FinalizerResourcePool) {
		if err := r.Patch(ctx, &pool, client.MergeFrom(base)); err != nil {
			return ctrl.Result{}, fmt.Errorf("add resourcepool finalizer: %w", err)
		}
		base = pool.DeepCopy()
	}

	if len(pool.Spec.NodeSelector) > 0 {
		if err := r.syncNodeTaintsAndLabels(ctx, &pool, wantTaints, sel, nodes.Items); err != nil {
			return ctrl.Result{}, err
		}
	} else if controllerutil.ContainsFinalizer(&pool, naming.FinalizerResourcePool) {
		if err := r.cleanupPoolTaints(ctx, pool.Name); err != nil {
			return ctrl.Result{}, err
		}
	}

	hasWarmingNodes, err := r.computePoolStatus(ctx, &pool, matchedNodes, cfg)
	if err != nil {
		return ctrl.Result{}, err
	}
	metrics.ObservePool(pool.Name, pool.Status)

	if err := r.patchPoolStatus(ctx, &pool, base); err != nil {
		return ctrl.Result{}, err
	}
	r.emitPoolPhaseEvent(base.Status.Phase, &pool)
	if !hasManagedTaints && controllerutil.ContainsFinalizer(&pool, naming.FinalizerResourcePool) {
		metaBase := pool.DeepCopy()
		controllerutil.RemoveFinalizer(&pool, naming.FinalizerResourcePool)
		if err := r.Patch(ctx, &pool, client.MergeFrom(metaBase)); err != nil {
			return ctrl.Result{}, fmt.Errorf("remove resourcepool finalizer: %w", err)
		}
	}
	if hasWarmingNodes {
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}
	return ctrl.Result{}, nil
}

func (r *ResourcePoolReconciler) emitPoolPhaseEvent(prevPhase string, pool *v1.ResourcePool) {
	if r.Recorder == nil || pool == nil || prevPhase == pool.Status.Phase {
		return
	}
	switch pool.Status.Phase {
	case phaseDegraded:
		r.Recorder.Eventf(pool, nil, corev1.EventTypeWarning, "PoolDegraded", "Reconcile",
			"ResourcePool degraded: %d/%d nodes healthy (%d/%d schedulable)",
			pool.Status.HealthyNodes, pool.Status.TotalNodes,
			pool.Status.SchedulableNodes, pool.Status.TotalNodes)
	case phaseRunning:
		if prevPhase == phaseDegraded {
			r.Recorder.Eventf(pool, nil, corev1.EventTypeNormal, "PoolRecovered", "Reconcile",
				"ResourcePool recovered: %d/%d nodes healthy",
				pool.Status.HealthyNodes, pool.Status.TotalNodes)
		}
	}
}

func (r *ResourcePoolReconciler) platformConfig(ctx context.Context) (*platform.Config, error) {
	if r.Config != nil {
		return r.Config.Get(ctx)
	}
	return platform.Parse(nil)
}

func matchPoolNodes(nodes []corev1.Node, sel labels.Selector) []*corev1.Node {
	if sel.Empty() {
		return nil
	}
	matched := make([]*corev1.Node, 0, len(nodes))
	for i := range nodes {
		n := &nodes[i]
		if !sel.Matches(labels.Set(n.Labels)) {
			continue
		}
		matched = append(matched, n)
	}
	return matched
}

func (r *ResourcePoolReconciler) clearReadyWarmingTaints(
	ctx context.Context,
	pool *v1.ResourcePool,
	matchedNodes []*corev1.Node,
	extraGPUs []string,
) error {
	for _, node := range matchedNodes {
		if instancetype.NodeHasTaintKey(node, naming.TaintNodeWarming) &&
			instancetype.NodeWarmingReadyWithGPU(node, pool, extraGPUs...) {
			if err := r.stripTaintKeyFromNode(ctx, node, naming.TaintNodeWarming); err != nil {
				return err
			}
			if r.Recorder != nil {
				r.Recorder.Eventf(pool, node, corev1.EventTypeNormal, "NodeWarmingCleared", "ClearTaint",
					"Cleared %s taint on ready node %s", naming.TaintNodeWarming, node.Name)
			}
		}
	}
	return nil
}

func (r *ResourcePoolReconciler) computePoolStatus(
	ctx context.Context,
	pool *v1.ResourcePool,
	matchedNodes []*corev1.Node,
	cfg *platform.Config,
) (bool, error) {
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
		gpu := instancetype.NodeGPUCountWithExtra(node, cfg.GPU.ResourceNames...)
		totalGPU += gpu
		if gpu > maxGPUPerNode {
			maxGPUPerNode = gpu
		}
		nodePods, err := r.podsOnNode(ctx, node.Name)
		if err != nil {
			return false, err
		}
		stats, slot := resourcepool.SummarizeNodeAllocationWithGPU(node, nodePods, cfg.GPU.ResourceNames...)
		allocated += stats.AllocGPU

		warming := instancetype.NodeHasTaintKey(node, naming.TaintNodeWarming)
		if warming {
			hasWarmingNodes = true
		}
		if ready && !node.Spec.Unschedulable && !warming {
			schedulableNodes++
			schedulableGPU += gpu
			schedulableFreeGPU += max(gpu-stats.AllocGPU, 0)
			reclaimableSpotGPU += stats.ReclaimGPU
			nodeSlots = append(nodeSlots, slot)
		}
	}
	slices.SortFunc(nodeSlots, func(a, b v1.ResourcePoolNodeSlot) int {
		return strings.Compare(a.Node, b.Node)
	})

	var hotSpareGPUs int32
	if totalGPU > 0 {
		var hotSpareNodes int32
		if pool.Spec.HotSpareNodes != nil {
			hotSpareNodes = *pool.Spec.HotSpareNodes
		} else {
			hasReserved, rErr := r.familyHasGuaranteedGPUsWithConfig(ctx, pool, matchedNodes, cfg.Compute)
			if rErr != nil {
				return false, rErr
			}
			if hasReserved {
				hotSpareNodes = cfg.DefaultHotSpareNodes
			}
		}
		hotSpareGPUs = hotSpareNodes * maxGPUPerNode
	}

	free := max(schedulableFreeGPU, 0)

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
	pool.Status.ObservedGeneration = pool.Generation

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
	return hasWarmingNodes, nil
}

func (r *ResourcePoolReconciler) familyHasGuaranteedGPUs(
	ctx context.Context,
	pool *v1.ResourcePool,
	matchedNodes []*corev1.Node,
) (bool, error) {
	return r.familyHasGuaranteedGPUsWithConfig(ctx, pool, matchedNodes, platform.ComputeConfig{})
}

func (r *ResourcePoolReconciler) familyHasGuaranteedGPUsWithConfig(
	ctx context.Context,
	pool *v1.ResourcePool,
	matchedNodes []*corev1.Node,
	computeCfg platform.ComputeConfig,
) (bool, error) {
	gpuModel := pool.Spec.GPUModel
	if strings.TrimSpace(gpuModel) == "" && len(matchedNodes) > 0 {
		gpuModel = instancetype.NodeGPUModel(matchedNodes[0])
		if strings.TrimSpace(gpuModel) == "" {
			gpuModel = strings.TrimSpace(matchedNodes[0].Labels[naming.LabelGPUModel])
		}
	}
	poolFam := naming.HardwareFamilyKey(gpuModel, pool.Spec.RDMA)
	var queues v1.NamespaceQueueList
	err := r.List(ctx, &queues, client.MatchingFields{IndexQueueGuaranteeFamily: poolFam})
	if err == nil {
		for i := range queues.Items {
			nq := &queues.Items[i]
			if capacity.IsInactiveQueueForReservations(nq) || !capacity.EffectiveOnDemandEnabled(nq, computeCfg) {
				continue
			}
			return true, nil
		}
		return false, nil
	}
	if !isMissingIndexError(err) {
		if meta.IsNoMatchError(err) {
			return false, nil
		}
		return false, fmt.Errorf("list namespacequeues: %w", err)
	}
	if err := r.List(ctx, &queues); err != nil {
		if meta.IsNoMatchError(err) {
			return false, nil
		}
		return false, fmt.Errorf("list namespacequeues: %w", err)
	}
	for i := range queues.Items {
		nq := &queues.Items[i]
		if capacity.IsInactiveQueueForReservations(nq) || !capacity.EffectiveOnDemandEnabled(nq, computeCfg) {
			continue
		}
		for _, g := range nq.Spec.Guarantees {
			if g.GuaranteedGPUs > 0 && naming.HardwareFamilyKey(g.GPUModel, g.RDMA) == poolFam {
				return true, nil
			}
		}
	}
	return false, nil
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
	if equality.Semantic.DeepEqual(&pool.Status, &base.Status) {
		return nil
	}
	if err := r.Status().Patch(ctx, pool, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("patch resourcepool status: %w", err)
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
		if !ok {
			continue
		}
		orig := node.DeepCopy()
		delete(managed, poolName)
		node.Spec.Taints = resourcepool.ReconcileNodeTaints(node.Spec.Taints, prev, nil, managed)
		resourcepool.SetManagedPoolTaints(node, managed)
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

func setStatusCondition(conditions *[]metav1.Condition, cond metav1.Condition) {
	if conditions == nil {
		return
	}
	meta.SetStatusCondition(conditions, cond)
}
