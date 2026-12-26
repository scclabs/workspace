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
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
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
	"github.com/scclabs/workspace/internal/capacity"
	"github.com/scclabs/workspace/internal/metrics"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/internal/resourcepool"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	phaseReady    = "Ready"
	phasePending  = "Pending"
	phaseDegraded = "Degraded"
	valueFalse    = "false"

	// DefaultMaxNodeSlotsInStatus caps pool.Status.NodeSlots to stay well under
	// etcd's 1.5 MiB object size limit; larger pools rely on FreeGPUBuckets.
	DefaultMaxNodeSlotsInStatus = 256
	// DefaultPodStatusDebounce coalesces high-frequency Pod scheduling/termination
	// churn into at most one ResourcePool status refresh per interval per pool.
	DefaultPodStatusDebounce = 5 * time.Second
)

// ResourcePoolReconciler manages physical node pool taints, node warming clearance,
// N+1 hot-spare accounting, and per-node capacity slot observation.
type ResourcePoolReconciler struct {
	client.Client
	APIReader               client.Reader
	Config                  *platformloader.Loader
	Recorder                events.EventRecorder
	Accounting              *NodeAccountingStore
	Topology                *ClusterTopologyIndex
	MaxConcurrentReconciles int

	// MaxNodeSlotsInStatus optionally overrides DefaultMaxNodeSlotsInStatus (256).
	MaxNodeSlotsInStatus int
	// OmitNodeSlotsInStatus omits pool.Status.NodeSlots entirely (keeping compact
	// FreeGPUBuckets) to minimize etcd write amplification on large pools (RES-01).
	OmitNodeSlotsInStatus bool
	// PodStatusDebounceInterval optionally overrides DefaultPodStatusDebounce (5s).
	// Set negative to disable Pod-churn debouncing.
	PodStatusDebounceInterval time.Duration
	// Now optionally overrides time.Now in tests.
	Now func() time.Time

	debounceMu     sync.Mutex
	lastStatusSync map[string]time.Time
	podDriven      map[string]bool
	urgentSeq      map[string]uint64
	consumedUrgent map[string]uint64
	lastExtraGPUs  []string
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=resourcepools,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=resourcepools/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=resourcepools/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups="",resources=pods;configmaps,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *ResourcePoolReconciler) apiReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *ResourcePoolReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *ResourcePoolReconciler) maxNodeSlots() int {
	if r.MaxNodeSlotsInStatus > 0 {
		return r.MaxNodeSlotsInStatus
	}
	return DefaultMaxNodeSlotsInStatus
}

func (r *ResourcePoolReconciler) podStatusDebounce() time.Duration {
	if r.PodStatusDebounceInterval < 0 {
		return 0
	}
	if r.PodStatusDebounceInterval > 0 {
		return r.PodStatusDebounceInterval
	}
	return DefaultPodStatusDebounce
}

func (r *ResourcePoolReconciler) markPoolUrgent(name string) {
	if name == "" {
		return
	}
	r.debounceMu.Lock()
	if r.urgentSeq == nil {
		r.urgentSeq = map[string]uint64{}
	}
	r.urgentSeq[name]++
	delete(r.podDriven, name)
	r.debounceMu.Unlock()
}

func (r *ResourcePoolReconciler) markPoolPodDriven(name string) {
	if name == "" {
		return
	}
	r.debounceMu.Lock()
	if r.urgentSeq[name] > 0 {
		r.debounceMu.Unlock()
		return
	}
	if r.podDriven == nil {
		r.podDriven = map[string]bool{}
	}
	if _, exists := r.lastStatusSync[name]; exists {
		r.podDriven[name] = true
	}
	r.debounceMu.Unlock()
}

func (r *ResourcePoolReconciler) checkAndConsumeDebounce(pool *v1.ResourcePool) time.Duration {
	if pool == nil {
		return 0
	}
	window := r.podStatusDebounce()
	r.debounceMu.Lock()
	defer r.debounceMu.Unlock()
	seq := r.urgentSeq[pool.Name]
	if r.consumedUrgent == nil {
		r.consumedUrgent = map[string]uint64{}
	}
	if window <= 0 || pool.Generation != pool.Status.ObservedGeneration {
		r.consumedUrgent[pool.Name] = seq
		delete(r.podDriven, pool.Name)
		return 0
	}
	if seq > 0 {
		r.consumedUrgent[pool.Name] = seq
		delete(r.podDriven, pool.Name)
		return 0
	}
	if !r.podDriven[pool.Name] {
		r.consumedUrgent[pool.Name] = 0
		return 0
	}
	last, ok := r.lastStatusSync[pool.Name]
	if !ok {
		r.consumedUrgent[pool.Name] = 0
		delete(r.podDriven, pool.Name)
		return 0
	}
	if elapsed := r.now().Sub(last); elapsed < window {
		return window - elapsed
	}
	r.consumedUrgent[pool.Name] = 0
	delete(r.podDriven, pool.Name)
	return 0
}

func (r *ResourcePoolReconciler) recordStatusSynced(name string) {
	r.debounceMu.Lock()
	if r.lastStatusSync == nil {
		r.lastStatusSync = map[string]time.Time{}
	}
	r.lastStatusSync[name] = r.now()
	consumed := r.consumedUrgent[name]
	delete(r.consumedUrgent, name)
	if r.urgentSeq[name] == consumed {
		delete(r.urgentSeq, name)
		delete(r.podDriven, name)
	}
	r.debounceMu.Unlock()
}

func (r *ResourcePoolReconciler) clearPoolDebounceState(name string) {
	r.debounceMu.Lock()
	delete(r.lastStatusSync, name)
	delete(r.podDriven, name)
	delete(r.urgentSeq, name)
	delete(r.consumedUrgent, name)
	r.debounceMu.Unlock()
}

func (r *ResourcePoolReconciler) platformNamespace() string {
	if r.Config != nil && strings.TrimSpace(r.Config.Namespace) != "" {
		return strings.TrimSpace(r.Config.Namespace)
	}
	return platform.Namespace()
}

func (r *ResourcePoolReconciler) syncAccountingExtraGPUs(ctx context.Context, extra []string) error {
	if r.Accounting == nil {
		return nil
	}
	r.debounceMu.Lock()
	changed := !slices.Equal(r.lastExtraGPUs, extra)
	r.debounceMu.Unlock()
	if !changed {
		return nil
	}
	r.Accounting.SetExtraGPUResources(extra)
	if r.Client != nil {
		if err := r.Accounting.ResyncFromFunc(func() ([]corev1.Pod, error) {
			var pods corev1.PodList
			if err := r.List(ctx, &pods); err != nil {
				return nil, err
			}
			return pods.Items, nil
		}); err != nil {
			return fmt.Errorf("resync pod accounting for extra GPU resources: %w", err)
		}
	}
	r.debounceMu.Lock()
	r.lastExtraGPUs = slices.Clone(extra)
	r.debounceMu.Unlock()
	return nil
}

// SetupWithManager registers the ResourcePool controller and Pod accounting.
func (r *ResourcePoolReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Topology != nil {
		if err := r.Topology.AttachToManager(context.Background(), mgr); err != nil {
			return err
		}
	}
	if r.Accounting != nil {
		if initCfg, err := platformloader.Load(context.Background(), mgr.GetAPIReader(), r.platformNamespace()); err == nil && initCfg != nil {
			r.debounceMu.Lock()
			r.lastExtraGPUs = slices.Clone(initCfg.GPU.ResourceNames)
			r.debounceMu.Unlock()
			r.Accounting.SetExtraGPUResources(initCfg.GPU.ResourceNames)
		}
	} else {
		if err := mgr.GetFieldIndexer().IndexField(context.Background(), &corev1.Pod{}, "spec.nodeName", func(obj client.Object) []string {
			pod, ok := obj.(*corev1.Pod)
			if !ok || pod.Spec.NodeName == "" {
				return nil
			}
			return []string{pod.Spec.NodeName}
		}); err != nil {
			return fmt.Errorf("index pods by spec.nodeName: %w", err)
		}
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
		reqs := r.allPoolRequests(ctx)
		for _, req := range reqs {
			r.markPoolUrgent(req.Name)
		}
		return reqs
	})
	isPlatformConfig := predicate.NewPredicateFuncs(func(o client.Object) bool {
		return o.GetNamespace() == r.platformNamespace() && o.GetName() == platform.ConfigMapName
	})

	allPools := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		reqs := r.allPoolRequests(ctx)
		for _, req := range reqs {
			r.markPoolUrgent(req.Name)
		}
		return reqs
	})

	b := ctrl.NewControllerManagedBy(mgr).
		For(&v1.ResourcePool{}, builder.WithPredicates(specOrDeletionPredicate)).
		Watches(&corev1.Node{}, r.nodeWatchHandler(), builder.WithPredicates(nodeChangedPredicate())).
		Watches(&v1.Workspace{}, allPools, builder.WithPredicates(workspaceReservationPredicate())).
		Watches(&corev1.ConfigMap{}, configChanged, builder.WithPredicates(isPlatformConfig))
	if r.Accounting != nil {
		// Single Pod informer handler updates NodeAccountingStore strictly BEFORE
		// enqueueing ResourcePool reconciles (eliminating cross-listener races).
		b = b.Watches(&corev1.Pod{}, r.podWatchHandler())
	} else {
		b = b.Watches(&corev1.Pod{}, r.podWatchHandler(), builder.WithPredicates(podChanged))
	}
	return b.
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("resourcepool").
		Complete(r)
}

func (r *ResourcePoolReconciler) allPoolRequests(ctx context.Context) []reconcile.Request {
	var list v1.ResourcePoolList
	if err := r.List(ctx, &list); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, reconcile.Request{NamespacedName: client.ObjectKey{Name: list.Items[i].Name}})
	}
	return out
}

func (r *ResourcePoolReconciler) nodeWatchHandler() handler.EventHandler {
	enqueue := func(q workqueue.TypedRateLimitingInterface[reconcile.Request], reqs []reconcile.Request) {
		for _, req := range reqs {
			r.markPoolUrgent(req.Name)
			q.Add(req)
		}
	}
	return handler.Funcs{
		CreateFunc: func(ctx context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueue(q, r.poolsForNode(ctx, e.Object))
		},
		DeleteFunc: func(ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueue(q, r.poolsForNode(ctx, e.Object))
		},
		UpdateFunc: func(ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			seen := map[string]struct{}{}
			for _, obj := range []client.Object{e.ObjectOld, e.ObjectNew} {
				for _, req := range r.poolsForNode(ctx, obj) {
					if _, dup := seen[req.Name]; dup {
						continue
					}
					seen[req.Name] = struct{}{}
					r.markPoolUrgent(req.Name)
					q.Add(req)
				}
			}
		},
	}
}

func (r *ResourcePoolReconciler) podWatchHandler() handler.EventHandler {
	enqueuePod := func(ctx context.Context, obj client.Object, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
		for _, req := range r.poolsForPod(ctx, obj) {
			r.markPoolPodDriven(req.Name)
			q.Add(req)
		}
	}
	podTerminal := func(p *corev1.Pod) bool {
		return p != nil && (p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed)
	}
	return handler.Funcs{
		CreateFunc: func(ctx context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if r.Accounting != nil {
				r.Accounting.OnAdd(e.Object, false)
			}
			if scheduledPod(e.Object) {
				enqueuePod(ctx, e.Object, q)
			}
		},
		DeleteFunc: func(ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if r.Accounting != nil {
				r.Accounting.OnDelete(e.Object)
			}
			if scheduledPod(e.Object) {
				enqueuePod(ctx, e.Object, q)
			}
		},
		UpdateFunc: func(ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			oldPod, _ := e.ObjectOld.(*corev1.Pod)
			newPod, _ := e.ObjectNew.(*corev1.Pod)
			summaryChanged := false
			if r.Accounting != nil {
				extra := r.Accounting.loadExtraGPUs()
				summaryChanged = summarizePod(oldPod, extra) != summarizePod(newPod, extra)
				if summaryChanged {
					r.Accounting.UpsertPod(newPod)
				}
			}
			if !summaryChanged &&
				(oldPod == nil || newPod == nil ||
					(oldPod.Spec.NodeName == newPod.Spec.NodeName && podTerminal(oldPod) == podTerminal(newPod))) {
				return
			}
			if newPod != nil && newPod.Spec.NodeName != "" {
				enqueuePod(ctx, newPod, q)
			}
			if oldPod != nil && oldPod.Spec.NodeName != "" && (newPod == nil || oldPod.Spec.NodeName != newPod.Spec.NodeName) {
				enqueuePod(ctx, oldPod, q)
			}
		},
	}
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
	if r.Topology != nil {
		poolNames := r.Topology.PoolsForNode(pod.Spec.NodeName)
		if len(poolNames) == 0 {
			return nil
		}
		out := make([]reconcile.Request, len(poolNames))
		for i, pn := range poolNames {
			out[i] = reconcile.Request{NamespacedName: client.ObjectKey{Name: pn}}
		}
		return out
	}
	var node corev1.Node
	if err := r.Get(ctx, client.ObjectKey{Name: pod.Spec.NodeName}, &node); err != nil {
		return nil
	}
	return r.poolsForNode(ctx, &node)
}

func (r *ResourcePoolReconciler) poolsForNode(ctx context.Context, obj client.Object) []reconcile.Request {
	node, ok := obj.(*corev1.Node)
	if !ok || node == nil {
		return nil
	}
	var pools v1.ResourcePoolList
	if err := r.List(ctx, &pools); err != nil {
		return nil
	}
	managed := resourcepool.ParseManagedPoolTaints(node.Annotations[naming.AnnotationManagedPoolTaints])
	out := make([]reconcile.Request, 0, 2)
	nodeLabels := labels.Set(node.Labels)
	poolLabel := node.Labels[naming.LabelPool]
	autoPoolLabel := node.Labels[naming.LabelAutoPool]
	for i := range pools.Items {
		p := &pools.Items[i]
		sel := labels.SelectorFromSet(p.Spec.NodeSelector)
		_, ownsTaint := managed[p.Name]
		matchedSelector := !sel.Empty() && sel.Matches(nodeLabels)
		ownsLabel := poolLabel == p.Name || autoPoolLabel == p.Name
		if matchedSelector || ownsTaint || ownsLabel {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKey{Name: p.Name}})
		}
	}
	slices.SortFunc(out, func(a, b reconcile.Request) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

// Reconcile enforces pool taints, clears warming taints once hardware is ready,
// and recomputes pool capacity, free GPU buckets, and bounded per-node slots.
func (r *ResourcePoolReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var pool v1.ResourcePool
	if err := r.Get(ctx, req.NamespacedName, &pool); err != nil {
		if apierrors.IsNotFound(err) {
			metrics.DeletePool(req.Name)
			r.clearPoolDebounceState(req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	base := pool.DeepCopy()

	if !pool.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.cleanup(ctx, &pool, base)
	}

	if waitFor := r.checkAndConsumeDebounce(&pool); waitFor > 0 {
		return ctrl.Result{RequeueAfter: waitFor}, nil
	}

	cfg, err := r.platformConfig(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := r.syncAccountingExtraGPUs(ctx, cfg.GPU.ResourceNames); err != nil {
		return ctrl.Result{}, err
	}

	sel := labels.SelectorFromSet(pool.Spec.NodeSelector)
	matchedNodes, relevantViews, allNodes, err := r.resolvePoolNodes(ctx, &pool, sel)
	if err != nil {
		return ctrl.Result{}, err
	}

	warmingUpdated, err := r.clearReadyWarmingTaints(ctx, &pool, matchedNodes, cfg.GPU.ResourceNames)
	if err != nil {
		return ctrl.Result{}, err
	}
	relevantViews = r.refreshWarmingNodeViews(&pool, warmingUpdated, relevantViews, allNodes)

	wantTaints := append([]v1.ResourcePoolTaint(nil), pool.Spec.Taints...)
	effectiveHC := effectivePoolHealthCheck(pool.Spec.HealthCheck, cfg)
	hasManagedTaints := len(pool.Spec.NodeSelector) > 0 &&
		(len(wantTaints) > 0 || healthAutoTaintEnabled(effectiveHC))
	if hasManagedTaints && controllerutil.AddFinalizer(&pool, naming.FinalizerResourcePool) {
		if err := r.Patch(ctx, &pool, client.MergeFrom(base)); err != nil {
			return ctrl.Result{}, fmt.Errorf("add resourcepool finalizer: %w", err)
		}
		base = pool.DeepCopy()
	}

	if len(pool.Spec.NodeSelector) > 0 {
		var updatedByName map[string]*corev1.Node
		if relevantViews != nil {
			updatedByName, err = r.syncNodeTaintsAndLabelsFromViews(ctx, &pool, wantTaints, effectiveHC, sel, relevantViews)
		} else {
			updatedByName, err = r.syncNodeTaintsAndLabels(ctx, &pool, wantTaints, effectiveHC, sel, allNodes)
		}
		if err != nil {
			return ctrl.Result{}, err
		}
		for i, n := range matchedNodes {
			if mod, ok := updatedByName[n.Name]; ok {
				matchedNodes[i] = mod
			}
		}
	} else if controllerutil.ContainsFinalizer(&pool, naming.FinalizerResourcePool) {
		if err := r.cleanupPoolTaints(ctx, pool.Name); err != nil {
			return ctrl.Result{}, err
		}
	}

	if err := r.computePoolStatus(ctx, &pool, matchedNodes, cfg); err != nil {
		return ctrl.Result{}, err
	}
	metrics.ObservePool(pool.Name, pool.Status)

	if err := patchStatusIfChanged(ctx, r, &pool, base, &pool.Status, &base.Status); err != nil {
		return ctrl.Result{}, fmt.Errorf("patch resourcepool status: %w", err)
	}
	r.recordStatusSynced(pool.Name)
	r.emitPoolPhaseEvent(base.Status.Phase, &pool)
	r.emitHardwareHealthEvent(base.Status.UnhealthyNodes, &pool)
	if !hasManagedTaints && controllerutil.ContainsFinalizer(&pool, naming.FinalizerResourcePool) {
		metaBase := pool.DeepCopy()
		controllerutil.RemoveFinalizer(&pool, naming.FinalizerResourcePool)
		if err := r.Patch(ctx, &pool, client.MergeFrom(metaBase)); err != nil {
			return ctrl.Result{}, fmt.Errorf("remove resourcepool finalizer: %w", err)
		}
	}
	return ctrl.Result{}, nil
}

func (r *ResourcePoolReconciler) resolvePoolNodes(
	ctx context.Context, pool *v1.ResourcePool, sel labels.Selector,
) (matchedNodes []*corev1.Node, relevantViews []*ImmutableNodeView, allNodes []corev1.Node, err error) {
	if r.Topology != nil {
		if views, ok := r.Topology.RelevantNodesForPoolSpec(pool); ok {
			relevantViews = views
			matchedNodes = make([]*corev1.Node, 0, len(relevantViews))
			if sel != nil && !sel.Empty() {
				for _, nv := range relevantViews {
					if sel.Matches(labels.Set(nv.Node.Labels)) {
						matchedNodes = append(matchedNodes, nv.Node)
					}
				}
			}
			return matchedNodes, relevantViews, nil, nil
		}
	}
	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes); err != nil {
		return nil, nil, nil, fmt.Errorf("list nodes: %w", err)
	}
	return matchPoolNodes(nodes.Items, sel), nil, nodes.Items, nil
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

// emitHardwareHealthEvent records a Warning when the pool newly observes
// hardware-unhealthy nodes and a Normal event once every node recovered.
func (r *ResourcePoolReconciler) emitHardwareHealthEvent(prevUnhealthy int32, pool *v1.ResourcePool) {
	if r.Recorder == nil || pool == nil {
		return
	}
	cur := pool.Status.UnhealthyNodes
	switch {
	case cur > prevUnhealthy:
		r.Recorder.Eventf(pool, nil, corev1.EventTypeWarning, "HardwareUnhealthy", "ObserveHealth",
			"%d node(s) flagged hardware-unhealthy: %s",
			cur, strings.Join(pool.Status.UnhealthyNodeNames, ","))
	case cur == 0 && prevUnhealthy > 0:
		r.Recorder.Eventf(pool, nil, corev1.EventTypeNormal, "HardwareRecovered", "ObserveHealth",
			"All nodes report healthy hardware again")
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
	slices.SortFunc(matched, func(a, b *corev1.Node) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return matched
}

func (r *ResourcePoolReconciler) refreshWarmingNodeViews(
	pool *v1.ResourcePool,
	warmingUpdated map[string]*corev1.Node,
	relevantViews []*ImmutableNodeView,
	allNodes []corev1.Node,
) []*ImmutableNodeView {
	if len(warmingUpdated) == 0 {
		return relevantViews
	}
	if r.Topology != nil && relevantViews != nil {
		if refreshed, ok := r.Topology.RelevantNodesForPoolSpec(pool); ok {
			relevantViews = refreshed
		}
	}
	for i := range allNodes {
		if mod, ok := warmingUpdated[allNodes[i].Name]; ok {
			allNodes[i] = *mod
		}
	}
	return relevantViews
}

func (r *ResourcePoolReconciler) clearReadyWarmingTaints(
	ctx context.Context,
	pool *v1.ResourcePool,
	matchedNodes []*corev1.Node,
	extraGPUs []string,
) (map[string]*corev1.Node, error) {
	var modified map[string]*corev1.Node
	for i, node := range matchedNodes {
		if instancetype.NodeHasTaintKey(node, naming.TaintNodeWarming) &&
			instancetype.NodeWarmingReadyWithGPU(node, pool, extraGPUs...) {
			updated, err := r.stripTaintKeyFromNode(ctx, node, naming.TaintNodeWarming)
			if err != nil {
				return nil, err
			}
			if updated != nil {
				matchedNodes[i] = updated
				if modified == nil {
					modified = map[string]*corev1.Node{}
				}
				modified[updated.Name] = updated
				if r.Topology != nil {
					r.Topology.UpsertNode(updated)
				}
			}
			if r.Recorder != nil {
				r.Recorder.Eventf(pool, node, corev1.EventTypeNormal, "NodeWarmingCleared", "ClearTaint",
					"Cleared %s taint on ready node %s", naming.TaintNodeWarming, node.Name)
			}
		}
	}
	return modified, nil
}

func (r *ResourcePoolReconciler) computePoolStatus(
	ctx context.Context,
	pool *v1.ResourcePool,
	matchedNodes []*corev1.Node,
	cfg *platform.Config,
) error {
	maxSlots := r.maxNodeSlots()
	healthCheck := effectivePoolHealthCheck(pool.Spec.HealthCheck, cfg)
	var (
		total, healthy, totalGPU, maxGPUPerNode, schedulableNodes int32
		schedulableGPU, schedulableFreeGPU, reclaimableSpotGPU    int32
		allocated, unhealthy                                      int32
		nodeSlots                                                 []v1.ResourcePoolNodeSlot
		unhealthyNames                                            []string
		freeGPUBuckets                                            map[string]int32
		truncated                                                 bool
	)

	for _, node := range matchedNodes {
		total++
		ready := instancetype.NodeReady(node)
		if ready {
			healthy++
		}
		if NodeHardwareUnhealthy(node, healthCheck) {
			unhealthy++
			unhealthyNames = appendUnhealthyNodeName(unhealthyNames, node.Name)
		}
		gpu := instancetype.NodeGPUCountWithExtra(node, cfg.GPU.ResourceNames...)
		totalGPU += gpu
		if gpu > maxGPUPerNode {
			maxGPUPerNode = gpu
		}

		var (
			stats resourcepool.NodeAllocationStats
			slot  v1.ResourcePoolNodeSlot
		)
		if r.Accounting != nil {
			stats, slot = r.Accounting.SummarizeNode(node, cfg.GPU.ResourceNames...)
		} else {
			nodePods, err := r.podsOnNode(ctx, node.Name)
			if err != nil {
				return err
			}
			stats, slot = resourcepool.SummarizeNodeAllocationWithGPU(node, nodePods, cfg.GPU.ResourceNames...)
		}
		allocated += stats.AllocGPU

		warming := instancetype.NodeHasTaintKey(node, naming.TaintNodeWarming)
		if PoolNodeSchedulable(node, ready, warming, healthCheck) {
			schedulableNodes++
			schedulableGPU += gpu
			freeOnNode := max(gpu-stats.AllocGPU, 0)
			schedulableFreeGPU += freeOnNode
			reclaimableSpotGPU += stats.ReclaimGPU
			if freeGPUBuckets == nil {
				freeGPUBuckets = map[string]int32{}
			}
			freeGPUBuckets[strconv.Itoa(int(freeOnNode))]++
			if r.OmitNodeSlotsInStatus {
				truncated = true
			} else if !truncated {
				if len(nodeSlots) < maxSlots {
					nodeSlots = append(nodeSlots, slot)
				} else {
					truncated = true
					nodeSlots = nil
				}
			}
		}
	}
	if !truncated && len(nodeSlots) > 1 {
		slices.SortFunc(nodeSlots, func(a, b v1.ResourcePoolNodeSlot) int {
			return strings.Compare(a.Node, b.Node)
		})
	}

	var hotSpareGPUs int32
	if totalGPU > 0 {
		var hotSpareNodes int32
		if pool.Spec.HotSpareNodes != nil {
			hotSpareNodes = *pool.Spec.HotSpareNodes
		} else {
			hasReserved, rErr := r.familyHasGuaranteedGPUsWithConfig(ctx, pool, matchedNodes, cfg.Compute)
			if rErr != nil {
				return rErr
			}
			if hasReserved {
				hotSpareNodes = cfg.Compute.DefaultHotSpareNodes
			}
		}
		hotSpareGPUs = hotSpareNodes * maxGPUPerNode
	}

	free := max(schedulableFreeGPU, 0)

	pool.Status.TotalNodes = total
	pool.Status.HealthyNodes = healthy
	pool.Status.UnhealthyNodes = unhealthy
	pool.Status.UnhealthyNodeNames = unhealthyNames
	pool.Status.TotalGPU = totalGPU
	pool.Status.HotSpareGPU = hotSpareGPUs
	pool.Status.AllocatedGPU = allocated
	pool.Status.FreeGPU = free
	pool.Status.ReclaimableSpotGPU = reclaimableSpotGPU
	pool.Status.NodeSlots = nodeSlots
	pool.Status.FreeGPUBuckets = freeGPUBuckets
	pool.Status.NodeSlotsTruncated = truncated
	pool.Status.SchedulableNodes = schedulableNodes
	pool.Status.SchedulableGPU = schedulableGPU
	pool.Status.ObservedGeneration = pool.Generation

	pool.Status.Phase = phaseRunning
	if healthy < total || unhealthy > 0 {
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
	return nil
}

func (r *ResourcePoolReconciler) familyHasGuaranteedGPUsWithConfig(
	ctx context.Context,
	pool *v1.ResourcePool,
	matchedNodes []*corev1.Node,
	computeCfg platform.ComputeConfig,
) (bool, error) {
	gpuModel := pool.Spec.GPUModel
	rdma := pool.Spec.RDMA
	if strings.TrimSpace(gpuModel) == "" && len(matchedNodes) > 0 {
		// Sort defensively so callers passing an unsorted slice still resolve deterministically.
		sorted := matchedNodes
		if len(matchedNodes) > 1 && !slices.IsSortedFunc(matchedNodes, func(a, b *corev1.Node) int {
			return cmp.Compare(a.Name, b.Name)
		}) {
			sorted = slices.Clone(matchedNodes)
			slices.SortFunc(sorted, func(a, b *corev1.Node) int {
				return cmp.Compare(a.Name, b.Name)
			})
		}
		for _, n := range sorted {
			gpuModel = instancetype.NodeGPUModel(n)
			if strings.TrimSpace(gpuModel) == "" {
				gpuModel = strings.TrimSpace(n.Labels[naming.LabelGPUModel])
			}
			if strings.TrimSpace(gpuModel) != "" {
				rdma = instancetype.NodeHasRDMA(n)
				break
			}
		}
	}
	poolFam := naming.HardwareFamilyKey(gpuModel, rdma)
	if r.Topology != nil && r.Topology.HasSyncedWorkspaces() && computeCfg.EffectiveReservedEnabled() {
		return r.Topology.FamilyHasGuaranteedGPUs(poolFam), nil
	}
	var workspaces v1.WorkspaceList
	err := r.List(ctx, &workspaces, client.MatchingFields{IndexQueueGuaranteeFamily: poolFam})
	if err == nil {
		for i := range workspaces.Items {
			ws := &workspaces.Items[i]
			if capacity.IsInactiveWorkspaceForReservations(ws) || !capacity.EffectiveReservedEnabled(ws, computeCfg) {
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
		return false, fmt.Errorf("list workspaces: %w", err)
	}
	if err := r.List(ctx, &workspaces); err != nil {
		if meta.IsNoMatchError(err) {
			return false, nil
		}
		return false, fmt.Errorf("list workspaces: %w", err)
	}
	for i := range workspaces.Items {
		ws := &workspaces.Items[i]
		if capacity.IsInactiveWorkspaceForReservations(ws) || !capacity.EffectiveReservedEnabled(ws, computeCfg) {
			continue
		}
		for _, rq := range ws.Spec.Compute.Reserved.Quotas {
			if rq.GPUs > 0 && naming.HardwareFamilyKey(rq.GPUModel, rq.RDMA) == poolFam {
				return true, nil
			}
		}
	}
	return false, nil
}

func (r *ResourcePoolReconciler) podsOnNode(ctx context.Context, nodeName string) ([]corev1.Pod, error) {
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.MatchingFields{"spec.nodeName": nodeName}); err != nil {
		if !isMissingIndexError(err) {
			return nil, fmt.Errorf("list pods for node %s: %w", nodeName, err)
		}
		if err := r.List(ctx, &pods); err != nil {
			return nil, fmt.Errorf("list pods for node %s: %w", nodeName, err)
		}
	}
	return pods.Items, nil
}

func (r *ResourcePoolReconciler) cleanup(ctx context.Context, pool, base *v1.ResourcePool) error {
	if err := r.cleanupPoolTaints(ctx, pool.Name); err != nil {
		return err
	}
	metrics.DeletePool(pool.Name)
	r.clearPoolDebounceState(pool.Name)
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
		delete(managed, poolName)
		nextTaints := resourcepool.ReconcileNodeTaints(node.Spec.Taints, prev, nil, managed)
		orig := node.DeepCopy()
		node.Spec.Taints = nextTaints
		resourcepool.SetManagedPoolTaints(node, managed)
		if err := patchNodePoolMetadata(ctx, r.Client, orig, node); err != nil {
			return fmt.Errorf("cleanup taints on node %s: %w", node.Name, err)
		}
	}
	return nil
}

func (r *ResourcePoolReconciler) syncNodeTaintsAndLabelsFromViews(
	ctx context.Context,
	pool *v1.ResourcePool,
	wantTaints []v1.ResourcePoolTaint,
	healthCheck *v1.ResourcePoolHealthCheck,
	sel labels.Selector,
	views []*ImmutableNodeView,
) (map[string]*corev1.Node, error) {
	isAutoPool := pool.Annotations[naming.AnnotationAutoManaged] == valueTrue
	autoTaint := healthAutoTaintEnabled(healthCheck)
	var updated map[string]*corev1.Node
	for _, nv := range views {
		node := nv.Node
		matched := sel.Matches(labels.Set(node.Labels))
		prev, hadManaged := nv.ManagedPoolTaints[pool.Name]
		if !matched && !hadManaged {
			continue
		}
		mod, err := r.syncSingleNodeTaintsAndLabels(ctx, pool, node, nv.ManagedPoolTaints, prev, hadManaged, matched, isAutoPool, autoTaint, wantTaints, healthCheck)
		if err != nil {
			return updated, err
		}
		if mod != nil {
			if updated == nil {
				updated = map[string]*corev1.Node{}
			}
			updated[mod.Name] = mod
			if r.Topology != nil {
				r.Topology.UpsertNode(mod)
			}
		}
	}
	return updated, nil
}

func (r *ResourcePoolReconciler) syncSingleNodeTaintsAndLabels(
	ctx context.Context,
	pool *v1.ResourcePool,
	node *corev1.Node,
	parsedManaged map[string][]v1.ResourcePoolTaint,
	prev []v1.ResourcePoolTaint,
	hadManaged, matched, isAutoPool, autoTaint bool,
	wantTaints []v1.ResourcePoolTaint,
	healthCheck *v1.ResourcePoolHealthCheck,
) (*corev1.Node, error) {
	dropAutoPool := matched && !isAutoPool && node.Labels[naming.LabelAutoPool] != ""
	var targetTaints []v1.ResourcePoolTaint
	if matched {
		targetTaints = wantTaints
		if autoTaint && resourcepool.NodeHardwareUnhealthy(node, healthCheck) {
			targetTaints = appendHardwareUnhealthyTaint(targetTaints)
		}
	}
	needTaintSync := len(targetTaints) > 0 || hadManaged
	var nextTaints []corev1.Taint
	var managed map[string][]v1.ResourcePoolTaint
	taintsChanged := false
	managedChanged := false
	if needTaintSync {
		managed = make(map[string][]v1.ResourcePoolTaint, len(parsedManaged)+1)
		maps.Copy(managed, parsedManaged)
		delete(managed, pool.Name)
		nextTaints = resourcepool.ReconcileNodeTaints(node.Spec.Taints, prev, targetTaints, managed)
		taintsChanged = !taintsEqual(node.Spec.Taints, nextTaints)
		managedChanged = hadManaged != (len(targetTaints) > 0) || !poolTaintsEqual(prev, targetTaints)
	}
	if !dropAutoPool && !taintsChanged && !managedChanged {
		return nil, nil
	}

	orig := node.DeepCopy()
	mod := node.DeepCopy()
	if dropAutoPool {
		delete(mod.Labels, naming.LabelAutoPool)
	}
	if needTaintSync {
		mod.Spec.Taints = nextTaints
		if len(targetTaints) > 0 {
			managed[pool.Name] = append([]v1.ResourcePoolTaint(nil), targetTaints...)
		}
		resourcepool.SetManagedPoolTaints(mod, managed)
	}
	if err := patchNodePoolMetadata(ctx, r.Client, orig, mod); err != nil {
		return nil, fmt.Errorf("sync node %s for pool %s: %w", node.Name, pool.Name, err)
	}
	return mod, nil
}

func (r *ResourcePoolReconciler) syncNodeTaintsAndLabels(
	ctx context.Context,
	pool *v1.ResourcePool,
	wantTaints []v1.ResourcePoolTaint,
	healthCheck *v1.ResourcePoolHealthCheck,
	sel labels.Selector,
	nodes []corev1.Node,
) (map[string]*corev1.Node, error) {
	isAutoPool := pool.Annotations[naming.AnnotationAutoManaged] == valueTrue
	autoTaint := healthAutoTaintEnabled(healthCheck)
	var updated map[string]*corev1.Node
	for i := range nodes {
		node := &nodes[i]
		matched := sel.Matches(labels.Set(node.Labels))
		managed := resourcepool.ParseManagedPoolTaints(node.Annotations[naming.AnnotationManagedPoolTaints])
		prev, hadManaged := managed[pool.Name]
		if !matched && !hadManaged {
			continue
		}
		mod, err := r.syncSingleNodeTaintsAndLabels(ctx, pool, node, managed, prev, hadManaged, matched, isAutoPool, autoTaint, wantTaints, healthCheck)
		if err != nil {
			return updated, err
		}
		if mod != nil {
			if updated == nil {
				updated = map[string]*corev1.Node{}
			}
			updated[mod.Name] = mod
		}
	}
	return updated, nil
}

// patchNodePoolMetadata patches pool-managed labels, taints, and the single
// AnnotationManagedPoolTaints key. When clearing AnnotationManagedPoolTaints
// leaves a stripped cached Node with an empty Annotations map, it emits an
// explicit key-level JSON merge patch rather than {"annotations": null} so
// unrelated server-side Node annotations are never wiped.
func patchNodePoolMetadata(ctx context.Context, c client.Client, orig, mod *corev1.Node) error {
	clearedOnlyManagedAnn := orig.Annotations[naming.AnnotationManagedPoolTaints] != "" &&
		len(mod.Annotations) == 0 && len(orig.Annotations) == 1
	if !clearedOnlyManagedAnn {
		return c.Patch(ctx, mod, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}))
	}
	metaPatch := map[string]any{
		"annotations": map[string]any{
			naming.AnnotationManagedPoolTaints: nil,
		},
	}
	if orig.ResourceVersion != "" {
		metaPatch["resourceVersion"] = orig.ResourceVersion
	}
	if !maps.Equal(orig.Labels, mod.Labels) {
		lblPatch := map[string]any{}
		for k, v := range mod.Labels {
			if orig.Labels[k] != v {
				lblPatch[k] = v
			}
		}
		for k := range orig.Labels {
			if _, ok := mod.Labels[k]; !ok {
				lblPatch[k] = nil
			}
		}
		metaPatch["labels"] = lblPatch
	}
	patchDoc := map[string]any{
		"metadata": metaPatch,
	}
	if !taintsEqual(orig.Spec.Taints, mod.Spec.Taints) {
		taints := mod.Spec.Taints
		if taints == nil {
			taints = []corev1.Taint{}
		}
		patchDoc["spec"] = map[string]any{
			"taints": taints,
		}
	}
	raw, err := json.Marshal(patchDoc)
	if err != nil {
		return err
	}
	return c.Patch(ctx, mod, client.RawPatch(types.MergePatchType, raw))
}

func taintsEqual(a, b []corev1.Taint) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Key != b[i].Key || a[i].Value != b[i].Value || a[i].Effect != b[i].Effect {
			return false
		}
	}
	return true
}

func poolTaintsEqual(a, b []v1.ResourcePoolTaint) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (r *ResourcePoolReconciler) stripTaintKeyFromNode(ctx context.Context, node *corev1.Node, key string) (*corev1.Node, error) {
	if !instancetype.NodeHasTaintKey(node, key) {
		return nil, nil
	}
	orig := node.DeepCopy()
	mod := node.DeepCopy()
	kept := make([]corev1.Taint, 0, len(mod.Spec.Taints))
	for _, t := range mod.Spec.Taints {
		if t.Key == key {
			continue
		}
		kept = append(kept, t)
	}
	mod.Spec.Taints = kept
	if !taintsEqual(orig.Spec.Taints, mod.Spec.Taints) {
		if err := r.Patch(ctx, mod, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})); err != nil {
			return nil, fmt.Errorf("strip taint %s from node %s: %w", key, node.Name, err)
		}
		return mod, nil
	}
	return nil, nil
}

func setStatusCondition(conditions *[]metav1.Condition, cond metav1.Condition) {
	if conditions == nil {
		return
	}
	meta.SetStatusCondition(conditions, cond)
}

// healthAutoTaintEnabled reports whether the pool opts into automatic
// hardware-unhealthy tainting.
func healthAutoTaintEnabled(hc *v1.ResourcePoolHealthCheck) bool {
	return hc != nil && hc.AutoTaintUnhealthy != nil && *hc.AutoTaintUnhealthy
}

// effectivePoolHealthCheck returns the pool's effective healthCheck merged with
// cluster-wide defaults from workspace-platform.
func effectivePoolHealthCheck(poolHC *v1.ResourcePoolHealthCheck, cfg *platform.Config) *v1.ResourcePoolHealthCheck {
	var rpCfg platform.ResourcePoolConfig
	if cfg != nil {
		rpCfg = cfg.ResourcePool
	}
	hc := capacity.EffectiveHealthCheck(poolHC, rpCfg)
	if hc == nil {
		return nil
	}
	if len(hc.UnhealthyNodeLabels) > 0 {
		hc.UnhealthyNodeLabels = maps.Clone(hc.UnhealthyNodeLabels)
	}
	return hc
}

// appendHardwareUnhealthyTaint returns a copy of taints with the managed
// hardware-unhealthy NoSchedule taint appended unless it is already declared.
func appendHardwareUnhealthyTaint(taints []v1.ResourcePoolTaint) []v1.ResourcePoolTaint {
	out := make([]v1.ResourcePoolTaint, len(taints), len(taints)+1)
	copy(out, taints)
	want := resourcepool.NodeHardwareUnhealthyTaint()
	for _, t := range out {
		if t.Key == want.Key && t.Effect == want.Effect {
			return out
		}
	}
	return append(out, want)
}
