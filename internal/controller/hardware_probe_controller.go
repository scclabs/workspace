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
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/internal/resourcepool"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// DefaultInstanceTypeSyncDebounce coalesces cluster-wide InstanceType synthesis
// across large Node startup bursts so synthesis runs once per burst instead of
// once per Node.
const DefaultInstanceTypeSyncDebounce = 500 * time.Millisecond

// coalescedSingletonTrigger debounces rapid bursts of Trigger calls into a
// single GenericEvent on a buffered channel for a singleton worker controller.
type coalescedSingletonTrigger struct {
	debounce time.Duration
	ch       chan event.GenericEvent

	mu      sync.Mutex
	pending bool
	stopped bool
	timer   *time.Timer
}

func newCoalescedSingletonTrigger(debounce time.Duration) *coalescedSingletonTrigger {
	return &coalescedSingletonTrigger{
		debounce: debounce,
		ch:       make(chan event.GenericEvent, 1),
	}
}

func (t *coalescedSingletonTrigger) Channel() <-chan event.GenericEvent {
	return t.ch
}

func (t *coalescedSingletonTrigger) emit() {
	select {
	case t.ch <- event.GenericEvent{
		Object: &v1.InstanceType{ObjectMeta: metav1.ObjectMeta{Name: singletonCRName}},
	}:
	default:
	}
}

func (t *coalescedSingletonTrigger) Trigger() {
	if t == nil {
		return
	}
	if t.debounce <= 0 {
		t.emit()
		return
	}
	t.mu.Lock()
	if t.stopped || t.pending {
		t.mu.Unlock()
		return
	}
	t.pending = true
	t.timer = time.AfterFunc(t.debounce, func() {
		t.mu.Lock()
		stopped := t.stopped
		t.pending = false
		t.timer = nil
		t.mu.Unlock()
		if !stopped {
			t.emit()
		}
	})
	t.mu.Unlock()
}

func (t *coalescedSingletonTrigger) Stop() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.stopped = true
	if t.timer != nil {
		t.timer.Stop()
		t.timer = nil
	}
	t.pending = false
	t.mu.Unlock()
}

// NodeHardwareProbeReconciler watches cluster Nodes to stamp normalized hardware
// labels, synthesize initial InstanceType flavors via a coalesced singleton
// worker (without overwriting admin customizations), and create homogeneous
// auto-managed elastic ResourcePools for unclaimed nodes.
type NodeHardwareProbeReconciler struct {
	client.Client
	Config                  *platformloader.Loader
	Recorder                events.EventRecorder
	MaxConcurrentReconciles int

	// InstanceTypeSyncDebounce optionally overrides DefaultInstanceTypeSyncDebounce (500ms).
	// Set negative to run without debounce.
	InstanceTypeSyncDebounce time.Duration

	itTrigger     *coalescedSingletonTrigger
	lastProbeHash atomic.Uint64
}

// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=instancetypes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=resourcepools,verbs=get;list;watch;create;update;patch

func (r *NodeHardwareProbeReconciler) effectiveDebounce() time.Duration {
	if r.InstanceTypeSyncDebounce < 0 {
		return 0
	}
	if r.InstanceTypeSyncDebounce > 0 {
		return r.InstanceTypeSyncDebounce
	}
	return DefaultInstanceTypeSyncDebounce
}

// SetupWithManager registers the per-Node hardware probe controller and its
// coalesced singleton InstanceType synthesis controller.
func (r *NodeHardwareProbeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	trigger := newCoalescedSingletonTrigger(r.effectiveDebounce())
	r.itTrigger = trigger
	if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		<-ctx.Done()
		trigger.Stop()
		return nil
	})); err != nil {
		return fmt.Errorf("register instancetype trigger lifecycle: %w", err)
	}

	itReconciler := reconcile.Func(func(ctx context.Context, _ ctrl.Request) (ctrl.Result, error) {
		return ctrl.Result{}, r.reconcileClusterInstanceTypes(ctx)
	})
	if err := ctrl.NewControllerManagedBy(mgr).
		WatchesRawSource(source.Channel(trigger.Channel(), &handler.EnqueueRequestForObject{})).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1}).
		Named("hardware-probe-instancetypes").
		Complete(itReconciler); err != nil {
		return fmt.Errorf("setup hardware-probe-instancetypes controller: %w", err)
	}

	platformNS := platform.Namespace()
	if r.Config != nil && strings.TrimSpace(r.Config.Namespace) != "" {
		platformNS = strings.TrimSpace(r.Config.Namespace)
	}
	if initCfg, err := platformloader.Load(context.Background(), mgr.GetAPIReader(), platformNS); err == nil && initCfg != nil {
		r.lastProbeHash.Store(initCfg.HardwareProbeHash())
	}

	configChanged := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		return r.handlePlatformConfigEvent(ctx)
	})
	isPlatformConfig := predicate.NewPredicateFuncs(func(o client.Object) bool {
		return o != nil && o.GetNamespace() == platformNS && o.GetName() == platform.ConfigMapName
	})
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Node{}, builder.WithPredicates(nodeChangedPredicate())).
		Watches(&v1.ResourcePool{}, r.resourcePoolWatchHandler()).
		Watches(&corev1.ConfigMap{}, configChanged, builder.WithPredicates(isPlatformConfig)).
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("hardware-probe").
		Complete(r)
}

// handlePlatformConfigEvent invalidates the cached platform config and returns
// Node reconcile requests only when HardwareProbeHash actually changed (P3).
func (r *NodeHardwareProbeReconciler) handlePlatformConfigEvent(ctx context.Context) []reconcile.Request {
	if r.Config != nil {
		r.Config.Invalidate()
	}
	if updatedCfg, err := r.loadPlatformConfig(ctx); err == nil && updatedCfg != nil {
		nextHash := updatedCfg.HardwareProbeHash()
		prevHash := r.lastProbeHash.Swap(nextHash)
		if prevHash != 0 && prevHash == nextHash {
			return nil
		}
	}
	if r.itTrigger != nil {
		r.itTrigger.Trigger()
	}
	var list corev1.NodeList
	if err := r.List(ctx, &list); err != nil {
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: list.Items[i].Name}})
	}
	return reqs
}

// resourcePoolWatchHandler scopes ResourcePool events so auto-managed pool
// creations and updates enqueue 0 Nodes, auto-managed pool deletions enqueue
// only Nodes carrying that LabelAutoPool, and manual pool events enqueue only
// Nodes matching the affected pool's NodeSelector(s).
func (r *NodeHardwareProbeReconciler) resourcePoolWatchHandler() handler.EventHandler {
	enqueueMatching := func(
		ctx context.Context,
		q workqueue.TypedRateLimitingInterface[reconcile.Request],
		autoPoolName string,
		selectors ...labels.Selector,
	) {
		var list corev1.NodeList
		if err := r.List(ctx, &list); err != nil {
			return
		}
		for i := range list.Items {
			n := &list.Items[i]
			matched := autoPoolName != "" && n.Labels[naming.LabelAutoPool] == autoPoolName
			if !matched {
				nLabels := labels.Set(n.Labels)
				for _, sel := range selectors {
					if sel != nil && !sel.Empty() && sel.Matches(nLabels) {
						matched = true
						break
					}
				}
			}
			if matched {
				q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: n.Name}})
			}
		}
	}

	return handler.Funcs{
		CreateFunc: func(ctx context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			rp, ok := e.Object.(*v1.ResourcePool)
			if !ok || rp.Annotations[naming.AnnotationAutoManaged] == valueTrue || len(rp.Spec.NodeSelector) == 0 {
				return
			}
			enqueueMatching(ctx, q, "", labels.SelectorFromSet(rp.Spec.NodeSelector))
		},
		DeleteFunc: func(ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			rp, ok := e.Object.(*v1.ResourcePool)
			if !ok {
				return
			}
			if rp.Annotations[naming.AnnotationAutoManaged] == valueTrue {
				enqueueMatching(ctx, q, rp.Name)
				return
			}
			if len(rp.Spec.NodeSelector) == 0 {
				return
			}
			enqueueMatching(ctx, q, "", labels.SelectorFromSet(rp.Spec.NodeSelector))
		},
		UpdateFunc: func(ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			oldRP, ok1 := e.ObjectOld.(*v1.ResourcePool)
			newRP, ok2 := e.ObjectNew.(*v1.ResourcePool)
			if !ok1 || !ok2 {
				return
			}
			oldAuto := oldRP.Annotations[naming.AnnotationAutoManaged] == valueTrue
			newAuto := newRP.Annotations[naming.AnnotationAutoManaged] == valueTrue
			if oldAuto && newAuto {
				if oldRP.Spec.GPUModel != newRP.Spec.GPUModel || oldRP.Spec.RDMA != newRP.Spec.RDMA {
					enqueueMatching(ctx, q, newRP.Name)
				}
				return
			}
			if oldAuto == newAuto && maps.Equal(oldRP.Spec.NodeSelector, newRP.Spec.NodeSelector) {
				return
			}
			var sels []labels.Selector
			if !oldAuto && len(oldRP.Spec.NodeSelector) > 0 {
				sels = append(sels, labels.SelectorFromSet(oldRP.Spec.NodeSelector))
			}
			if !newAuto && len(newRP.Spec.NodeSelector) > 0 {
				sels = append(sels, labels.SelectorFromSet(newRP.Spec.NodeSelector))
			}
			if len(sels) > 0 {
				enqueueMatching(ctx, q, "", sels...)
			}
		},
	}
}

func (r *NodeHardwareProbeReconciler) loadPlatformConfig(ctx context.Context) (*platform.Config, error) {
	if r.Config != nil {
		return r.Config.Get(ctx)
	}
	return platform.Parse(nil)
}

func (r *NodeHardwareProbeReconciler) reconcileClusterInstanceTypes(ctx context.Context) error {
	cfg, err := r.loadPlatformConfig(ctx)
	if err != nil {
		return err
	}
	return reconcileHardwareInstanceTypes(ctx, r.Client, cfg.InstanceTypes, cfg.GPU)
}

// Reconcile probes one Node, merges normalized hardware + auto-pool labels in
// a single Node patch, ensures its auto-managed ResourcePool, and triggers the
// coalesced cluster-wide InstanceType synthesizer.
func (r *NodeHardwareProbeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	cfg, err := r.loadPlatformConfig(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	var node corev1.Node
	nodeErr := r.Get(ctx, req.NamespacedName, &node)
	if nodeErr != nil && !apierrors.IsNotFound(nodeErr) {
		return ctrl.Result{}, nodeErr
	}

	var errs []error
	if nodeErr == nil {
		errs = append(errs, reconcileNodeHardwareAndAutoPool(ctx, r.Client, &node, cfg.GPU.ResourceNames, r.Recorder))
	}
	if r.itTrigger != nil {
		r.itTrigger.Trigger()
	} else {
		errs = append(errs, r.reconcileClusterInstanceTypes(ctx))
	}
	if err := errors.Join(errs...); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// reconcileNodeHardwareAndAutoPool merges canonical hardware flavor labels
// (gpu-model, rdma, removing legacy provisioning) and LabelAutoPool into a
// single Node patch, then ensures the node's auto-managed elastic ResourcePool.
func reconcileNodeHardwareAndAutoPool(
	ctx context.Context,
	c client.Client,
	node *corev1.Node,
	extraGPUs []string,
	recorder events.EventRecorder,
) error {
	if node == nil || !instancetype.IsComputeNode(node) {
		return nil
	}

	gpuModel, _, rdma := resolvedNodeHardware(node, extraGPUs)
	rdmaVal := valueFalse
	if rdma {
		rdmaVal = valueTrue
	}

	var pools v1.ResourcePoolList
	if err := c.List(ctx, &pools); err != nil {
		return fmt.Errorf("list resourcepools: %w", err)
	}

	effectiveLabels := effectiveNormalizedLabels(node.Labels, gpuModel, rdmaVal)
	eligible := isNodeEligibleForAutoPoolWithLabels(node, effectiveLabels, pools.Items, extraGPUs)

	var (
		wantAutoPool string
		displayName  string
		poolGPU      string
		poolRDMA     bool
	)
	if eligible {
		wantAutoPool, displayName, poolGPU, poolRDMA = autoElasticPoolIdentity(node, extraGPUs)
	}

	labelsChanged := node.Labels[naming.LabelGPUModel] != gpuModel ||
		node.Labels[naming.LabelNetworkRDMA] != rdmaVal ||
		node.Labels[naming.LabelAutoPool] != wantAutoPool

	if labelsChanged {
		orig := node.DeepCopy()
		if node.Labels == nil {
			node.Labels = map[string]string{}
		}
		node.Labels[naming.LabelGPUModel] = gpuModel
		node.Labels[naming.LabelNetworkRDMA] = rdmaVal
		if wantAutoPool != "" {
			node.Labels[naming.LabelAutoPool] = wantAutoPool
		} else {
			delete(node.Labels, naming.LabelAutoPool)
		}
		if err := c.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
			return fmt.Errorf("patch hardware labels on node %s: %w", node.Name, err)
		}
	}

	if !eligible {
		return nil
	}
	return ensureAutoManagedPoolObject(ctx, c, node, pools.Items, wantAutoPool, displayName, poolGPU, poolRDMA, recorder)
}

func effectiveNormalizedLabels(cur map[string]string, gpuModel, rdmaVal string) map[string]string {
	if cur[naming.LabelGPUModel] == gpuModel && cur[naming.LabelNetworkRDMA] == rdmaVal {
		return cur
	}
	out := make(map[string]string, len(cur)+2)
	maps.Copy(out, cur)
	out[naming.LabelGPUModel] = gpuModel
	out[naming.LabelNetworkRDMA] = rdmaVal
	return out
}

func ensureAutoManagedPoolObject(
	ctx context.Context,
	c client.Client,
	node *corev1.Node,
	pools []v1.ResourcePool,
	poolName, displayName, gpuModel string,
	rdma bool,
	recorder events.EventRecorder,
) error {
	var existing *v1.ResourcePool
	for i := range pools {
		if pools[i].Name == poolName {
			existing = &pools[i]
			break
		}
	}
	if existing == nil {
		var fetched v1.ResourcePool
		err := c.Get(ctx, client.ObjectKey{Name: poolName}, &fetched)
		if apierrors.IsNotFound(err) {
			rp := &v1.ResourcePool{
				ObjectMeta: metav1.ObjectMeta{
					Name: poolName,
					Annotations: map[string]string{
						naming.AnnotationAutoManaged: valueTrue,
					},
				},
				Spec: v1.ResourcePoolSpec{
					DisplayName:  displayName,
					RDMA:         rdma,
					GPUModel:     gpuModel,
					NodeSelector: map[string]string{naming.LabelAutoPool: poolName},
				},
			}
			if err := c.Create(ctx, rp); err != nil {
				if apierrors.IsAlreadyExists(err) {
					return nil
				}
				return fmt.Errorf("create auto resourcepool %s: %w", poolName, err)
			}
			logf.FromContext(ctx).Info("Created auto-managed ResourcePool", "resourcepool", poolName)
			if recorder != nil {
				recorder.Eventf(rp, node, corev1.EventTypeNormal, "AutoPoolCreated", "Create",
					"Created auto-managed ResourcePool %s for node %s (gpuModel=%s, rdma=%t)",
					poolName, node.Name, gpuModel, rdma)
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("get auto resourcepool %s: %w", poolName, err)
		}
		existing = &fetched
	}

	// The operator owns auto-managed pools: keep their hardware identity in
	// line with the nodes they select, since flavors and spec.resourcePools
	// access are derived from it.
	if existing.Annotations[naming.AnnotationAutoManaged] != valueTrue ||
		(existing.Spec.GPUModel == gpuModel && existing.Spec.RDMA == rdma) {
		return nil
	}
	orig := existing.DeepCopy()
	existing.Spec.GPUModel = gpuModel
	existing.Spec.RDMA = rdma
	if err := c.Patch(ctx, existing, client.MergeFrom(orig)); err != nil {
		return fmt.Errorf("correct auto resourcepool %s hardware: %w", poolName, err)
	}
	logf.FromContext(ctx).Info("Corrected auto-managed ResourcePool hardware",
		"resourcepool", poolName, "gpuModel", gpuModel, "rdma", rdma)
	return nil
}

func isNodeEligibleForAutoPoolWithLabels(
	node *corev1.Node,
	nodeLabels map[string]string,
	pools []v1.ResourcePool,
	extraGPUs []string,
) bool {
	if !instancetype.IsComputeNode(node) {
		return false
	}
	if nodeLabels[naming.LabelPool] != "" {
		return false
	}
	// BUG-06: Exempt platform-managed hardware-unhealthy, node-warming, and
	// pool-owned taints recorded in AnnotationManagedPoolTaints so auto-managed
	// pools never enter an add/strip oscillation loop with ResourcePoolReconciler
	// or permanently strand warming nodes.
	managedPoolTaints := resourcepool.ParseManagedPoolTaints(node.Annotations[naming.AnnotationManagedPoolTaints])
	isManagedPoolTaint := func(t corev1.Taint) bool {
		for _, poolTaints := range managedPoolTaints {
			for _, mt := range poolTaints {
				eff := corev1.TaintEffect(mt.Effect)
				if eff == "" {
					eff = corev1.TaintEffectNoSchedule
				}
				if mt.Key == t.Key && mt.Value == t.Value && eff == t.Effect {
					return true
				}
			}
		}
		return false
	}
	for _, t := range node.Spec.Taints {
		if t.Effect != corev1.TaintEffectNoSchedule && t.Effect != corev1.TaintEffectNoExecute {
			continue
		}
		if instancetype.IsGPUResourceNameWithExtra(corev1.ResourceName(t.Key), extraGPUs) ||
			strings.HasPrefix(t.Key, "node.kubernetes.io/") ||
			t.Key == naming.TaintHardwareUnhealthy ||
			t.Key == naming.TaintNodeWarming ||
			isManagedPoolTaint(t) {
			continue
		}
		return false
	}
	labelSet := labels.Set(nodeLabels)
	for i := range pools {
		rp := &pools[i]
		if rp.Annotations[naming.AnnotationAutoManaged] == valueTrue || len(rp.Spec.NodeSelector) == 0 {
			continue
		}
		if labels.SelectorFromSet(rp.Spec.NodeSelector).Matches(labelSet) {
			return false
		}
	}
	return true
}

func resolvedNodeHardware(node *corev1.Node, extraGPUs []string) (gpuSlug, displayModel string, rdma bool) {
	rdma = instancetype.NodeHasRDMA(node)
	if node == nil {
		return naming.GPUModelCPU, "", rdma
	}
	rawModel := instancetype.NodeGPUModel(node)
	gpuRes, gpuCount := instancetype.NodeGPUInfo(node, extraGPUs...)
	switch {
	case rawModel != "":
		return naming.GPUSlug(rawModel), rawModel, rdma
	case gpuCount > 0:
		if cur := strings.TrimSpace(node.Labels[naming.LabelGPUModel]); cur != "" && !strings.EqualFold(cur, naming.GPUModelCPU) {
			slug := naming.GPUSlug(cur)
			return slug, strings.ToUpper(slug), rdma
		}
		if gpuRes != "" && gpuRes != instancetype.ResourceGPU {
			slug := naming.GPUSlugFromResourceName(string(gpuRes))
			return slug, string(gpuRes), rdma
		}
		slug := naming.GPUSlug("")
		return slug, strings.ToUpper(slug), rdma
	default:
		if cur := strings.TrimSpace(node.Labels[naming.LabelGPUModel]); cur != "" {
			slug := naming.GPUSlug(cur)
			if slug == naming.GPUModelCPU {
				return naming.GPUModelCPU, "", rdma
			}
			return slug, strings.ToUpper(slug), rdma
		}
		return naming.GPUModelCPU, "", rdma
	}
}

func autoElasticPoolIdentity(node *corev1.Node, extraGPUs []string) (poolName, displayName, gpuSlug string, rdma bool) {
	slug, displayModel, rdma := resolvedNodeHardware(node, extraGPUs)
	if instancetype.NodeGPUCountWithExtra(node, extraGPUs...) <= 0 && slug == naming.GPUModelCPU {
		return "elastic-cpu", "Public Elastic Pool (CPU)", naming.GPUModelCPU, false
	}
	if displayModel == "" {
		displayModel = strings.ToUpper(slug)
	}
	if rdma {
		return "elastic-" + slug + "-rdma", fmt.Sprintf("Public Elastic Pool (%s RDMA)", displayModel), slug, true
	}
	return "elastic-" + slug, fmt.Sprintf("Public Elastic Pool (%s)", displayModel), slug, false
}

func instanceTypeNameGPUSlug(name string) string {
	trimmed, ok := strings.CutPrefix(name, "gpu-")
	if !ok {
		return ""
	}
	idx := strings.LastIndex(trimmed, "-")
	if idx <= 0 {
		return ""
	}
	return trimmed[:idx]
}

// reconcileHardwareInstanceTypes probes all active compute nodes, creates
// missing sliced InstanceType CRDs, keeps RDMA settings in sync on existing
// auto-managed InstanceTypes without overwriting manual admin edits, and prunes
// stale auto-managed InstanceTypes that no current node can produce. Auto-managed
// GPU flavors whose node still carries GPU identity labels while its device
// plugin reports 0 GPUs are preserved to avoid churn during plugin restarts.
func reconcileHardwareInstanceTypes(
	ctx context.Context,
	c client.Client,
	cfg platform.InstanceTypes,
	gpuCfg platform.GPUConfig,
) error {
	var nodeList corev1.NodeList
	if err := c.List(ctx, &nodeList); err != nil {
		return fmt.Errorf("list nodes for instancetype reconciliation: %w", err)
	}
	nodes := make([]*corev1.Node, 0, len(nodeList.Items))
	preserveGPUSlugs := map[string]bool{}
	preserveAllGPU := false
	for i := range nodeList.Items {
		n := &nodeList.Items[i]
		if !instancetype.IsComputeNode(n) {
			continue
		}
		if instancetype.NodeGPUCountWithExtra(n, gpuCfg.ResourceNames...) <= 0 && instancetype.NodeHasGPUIdentity(n) {
			if model := instancetype.NodeGPUModel(n); model != "" {
				preserveGPUSlugs[naming.GPUSlug(model)] = true
			} else if cur := strings.TrimSpace(n.Labels[naming.LabelGPUModel]); cur != "" && !strings.EqualFold(cur, naming.GPUModelCPU) {
				preserveGPUSlugs[naming.GPUSlug(cur)] = true
			} else {
				preserveAllGPU = true
			}
			continue
		}
		nodes = append(nodes, n)
	}

	slices.SortFunc(nodes, func(a, b *corev1.Node) int {
		return cmp.Compare(a.Name, b.Name)
	})
	var existingList v1.InstanceTypeList
	if err := c.List(ctx, &existingList); err != nil {
		return fmt.Errorf("list instancetypes: %w", err)
	}
	existingByName := make(map[string]*v1.InstanceType, len(existingList.Items))
	for i := range existingList.Items {
		it := &existingList.Items[i]
		existingByName[it.Name] = it
	}

	candidates := instancetype.SynthesizeInstanceTypesFromNodesWithGPU(nodes, cfg, gpuCfg)
	desired := make(map[string]bool, len(candidates))
	var errs []error
	log := logf.FromContext(ctx)
	for _, it := range candidates {
		desired[it.Name] = true
		existing, found := existingByName[it.Name]
		if found {
			// Preserve existing Spec.RDMA during transient RDMA node drains (do not
			// wipe Spec.RDMA when only non-RDMA nodes remain temporarily).
			if existing.Annotations[naming.AnnotationAutoManaged] != valueTrue ||
				it.Spec.RDMA == nil ||
				equality.Semantic.DeepEqual(existing.Spec.RDMA, it.Spec.RDMA) {
				continue
			}
			orig := existing.DeepCopy()
			existing.Spec.RDMA = it.Spec.RDMA.DeepCopy()
			if err := c.Patch(ctx, existing, client.MergeFrom(orig)); err != nil {
				errs = append(errs, fmt.Errorf("sync instancetype %s rdma: %w", it.Name, err))
				continue
			}
			log.Info("Synced auto-managed InstanceType RDMA", "instancetype", it.Name, "mode", existing.Spec.RDMA.Mode)
			continue
		}
		if err := c.Create(ctx, it); err != nil && !apierrors.IsAlreadyExists(err) {
			errs = append(errs, fmt.Errorf("create instancetype %s: %w", it.Name, err))
			continue
		}
		log.Info("Created InstanceType", "instancetype", it.Name)
	}

	for i := range existingList.Items {
		it := &existingList.Items[i]
		if it.Annotations[naming.AnnotationAutoManaged] != valueTrue || desired[it.Name] {
			continue
		}
		if it.Spec.GPU > 0 && (preserveAllGPU ||
			preserveGPUSlugs[naming.GPUSlug(it.Spec.GPUModel)] ||
			preserveGPUSlugs[instanceTypeNameGPUSlug(it.Name)]) {
			continue
		}
		if err := c.Delete(ctx, it); err != nil && !apierrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("delete stale instancetype %s: %w", it.Name, err))
			continue
		}
		log.Info("Deleted stale InstanceType", "instancetype", it.Name)
	}
	errs = append(errs, pruneEmptyAutoManagedPools(ctx, c, nodeList.Items, gpuCfg, preserveGPUSlugs, preserveAllGPU)...)
	return errors.Join(errs...)
}

func pruneEmptyAutoManagedPools(
	ctx context.Context,
	c client.Client,
	nodes []corev1.Node,
	gpuCfg platform.GPUConfig,
	preserveGPUSlugs map[string]bool,
	preserveAllGPU bool,
) []error {
	var poolList v1.ResourcePoolList
	if err := c.List(ctx, &poolList); err != nil {
		return []error{fmt.Errorf("list resourcepools for pruning: %w", err)}
	}
	activePoolNodes := make(map[string]bool, len(poolList.Items))
	for i := range nodes {
		n := &nodes[i]
		if !instancetype.IsComputeNode(n) {
			continue
		}
		if pName := n.Labels[naming.LabelPool]; pName != "" {
			activePoolNodes[pName] = true
		} else if apName := n.Labels[naming.LabelAutoPool]; apName != "" {
			activePoolNodes[apName] = true
		} else if isNodeEligibleForAutoPoolWithLabels(n, n.Labels, poolList.Items, gpuCfg.ResourceNames) {
			if wantPool, _, _, _ := autoElasticPoolIdentity(n, gpuCfg.ResourceNames); wantPool != "" {
				activePoolNodes[wantPool] = true
			}
		}
	}
	log := logf.FromContext(ctx)
	var errs []error
	for i := range poolList.Items {
		pool := &poolList.Items[i]
		if !isPrunableEmptyAutoPool(pool, activePoolNodes, preserveGPUSlugs, preserveAllGPU) {
			continue
		}
		if err := c.Delete(ctx, pool); err != nil && !apierrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("delete empty auto-managed resourcepool %s: %w", pool.Name, err))
			continue
		}
		log.Info("Deleted empty auto-managed ResourcePool", "resourcepool", pool.Name)
	}
	return errs
}

func isPrunableEmptyAutoPool(
	pool *v1.ResourcePool,
	activePoolNodes map[string]bool,
	preserveGPUSlugs map[string]bool,
	preserveAllGPU bool,
) bool {
	if pool.Annotations[naming.AnnotationAutoManaged] != valueTrue ||
		!pool.DeletionTimestamp.IsZero() ||
		activePoolNodes[pool.Name] {
		return false
	}
	if len(pool.Spec.Taints) > 0 || pool.Spec.HotSpareNodes != nil || pool.Spec.HealthCheck != nil {
		return false
	}
	nameSlug := strings.TrimSuffix(strings.TrimPrefix(pool.Name, "elastic-"), "-rdma")
	modelSlug := ""
	if pool.Spec.GPUModel != "" && !strings.EqualFold(pool.Spec.GPUModel, naming.GPUModelCPU) {
		modelSlug = naming.GPUSlug(pool.Spec.GPUModel)
	}
	isGPUPool := modelSlug != "" || (pool.Spec.GPUModel == "" && nameSlug != "" && nameSlug != naming.GPUModelCPU)
	if isGPUPool && (preserveAllGPU ||
		(modelSlug != "" && preserveGPUSlugs[modelSlug]) ||
		(nameSlug != "" && nameSlug != naming.GPUModelCPU && preserveGPUSlugs[nameSlug])) {
		return false
	}
	return true
}
