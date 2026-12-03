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
	"time"

	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
	"github.com/scclabs/workspace/pkg/resourcepool"
)

// NodeHardwareProbeReconciler watches cluster Nodes to stamp normalized hardware
// labels, maintain platform PriorityClasses, synthesize initial InstanceType
// flavors (without overwriting admin customizations), and create homogeneous
// auto-managed elastic ResourcePools for unclaimed nodes.
type NodeHardwareProbeReconciler struct {
	client.Client
	Config *platform.Loader
}

// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch
// +kubebuilder:rbac:groups=scheduling.k8s.io,resources=priorityclasses,verbs=create
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=instancetypes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=resourcepools,verbs=get;list;watch;create;update;patch

// SetupWithManager registers the node hardware probe controller.
func (r *NodeHardwareProbeReconciler) SetupWithManager(mgr ctrl.Manager) error {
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
	allNodes := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		var list corev1.NodeList
		if err := r.List(ctx, &list); err != nil {
			return nil
		}
		reqs := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: list.Items[i].Name}})
		}
		return reqs
	})
	configChanged := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		if r.Config != nil {
			r.Config.Invalidate()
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
	})
	isPlatformConfig := predicate.NewPredicateFuncs(func(o client.Object) bool {
		if o.GetName() != platform.ConfigMapName {
			return false
		}
		if r.Config != nil && r.Config.Namespace != "" {
			return o.GetNamespace() == r.Config.Namespace
		}
		return true
	})
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Node{}, builder.WithPredicates(nodeChanged)).
		Watches(&v1.ResourcePool{}, allNodes, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&corev1.ConfigMap{}, configChanged, builder.WithPredicates(isPlatformConfig)).
		Named("hardware-probe").
		Complete(r)
}

// Reconcile probes one Node, updates normalized hardware labels, ensures platform
// PriorityClasses, and reconciles auto-managed InstanceTypes and elastic ResourcePools.
func (r *NodeHardwareProbeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var cfg *platform.Config
	if r.Config != nil {
		var err error
		cfg, err = r.Config.Get(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
	} else {
		cfg, _ = platform.Parse(nil)
	}
	var node corev1.Node
	nodeErr := r.Get(ctx, req.NamespacedName, &node)
	if nodeErr != nil && !apierrors.IsNotFound(nodeErr) {
		return ctrl.Result{}, nodeErr
	}

	var errs []error
	if nodeErr == nil {
		errs = append(errs,
			ensureNormalizedNodeLabels(ctx, r.Client, &node),
			ensureAutoElasticPoolForNode(ctx, r.Client, &node),
		)
	}
	errs = append(errs, reconcileHardwareInstanceTypes(ctx, r.Client, cfg.InstanceTypes))
	if err := errors.Join(errs...); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// PriorityClassInstaller creates the platform PriorityClasses once the manager
// starts, retrying until they exist. They are cluster-wide constants, so there
// is no need to revisit them on every Node event.
type PriorityClassInstaller struct {
	Client client.Client
}

// NeedLeaderElection makes only the leader create the PriorityClasses.
func (PriorityClassInstaller) NeedLeaderElection() bool { return true }

// Start creates the PriorityClasses and returns once they exist or ctx ends.
func (p PriorityClassInstaller) Start(ctx context.Context) error {
	log := logf.FromContext(ctx).WithName("priorityclass-installer")
	return wait.PollUntilContextCancel(ctx, 10*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := ensurePlatformPriorityClasses(ctx, p.Client); err != nil {
			log.Error(err, "Failed to ensure platform PriorityClasses, retrying")
			return false, nil
		}
		return true, nil
	})
}

func ensurePlatformPriorityClasses(ctx context.Context, c client.Client) error {
	never := corev1.PreemptNever
	lower := corev1.PreemptLowerPriority
	classes := []schedulingv1.PriorityClass{
		{
			ObjectMeta:       metav1.ObjectMeta{Name: naming.PriorityInferHigh},
			Value:            10000,
			PreemptionPolicy: &lower,
			Description:      "High priority for online inference serving workloads.",
		},
		{
			ObjectMeta:       metav1.ObjectMeta{Name: naming.PriorityDevBox},
			Value:            5000,
			PreemptionPolicy: &lower,
			Description:      "Standard priority for interactive development sandboxes.",
		},
		{
			ObjectMeta:       metav1.ObjectMeta{Name: naming.PriorityTrain},
			Value:            1000,
			PreemptionPolicy: &lower,
			Description:      "Standard priority for guaranteed training and batch jobs.",
		},
		{
			ObjectMeta:       metav1.ObjectMeta{Name: naming.PriorityTidalBatch},
			Value:            -500,
			PreemptionPolicy: &lower,
			Description:      "Nighttime tidal batch priority; preempts opportunistic Spot (-1000) while yielding to on-demand workloads.",
		},
		{
			ObjectMeta:       metav1.ObjectMeta{Name: naming.PrioritySpotOpportunistic},
			Value:            -1000,
			PreemptionPolicy: &never,
			Description:      "Opportunistic preemptible priority for Spot workloads; yields to all regular workloads.",
		},
	}
	var errs []error
	log := logf.FromContext(ctx)
	for i := range classes {
		err := c.Create(ctx, &classes[i])
		if apierrors.IsAlreadyExists(err) {
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("create priorityclass %s: %w", classes[i].Name, err))
			continue
		}
		log.Info("Created PriorityClass", "name", classes[i].Name, "value", classes[i].Value)
	}
	return errors.Join(errs...)
}

// ensureNormalizedNodeLabels stamps the mutually exclusive Kueue ResourceFlavor
// label keys (gpu-model, rdma, provisioning) onto eligible compute nodes.
func ensureNormalizedNodeLabels(ctx context.Context, c client.Client, node *corev1.Node) error {
	if !instancetype.IsComputeNode(node) {
		return nil
	}

	gpuModel, _, rdma := resolvedNodeHardware(node)
	rdmaVal := valueFalse
	if rdma {
		rdmaVal = valueTrue
	}

	var pools v1.ResourcePoolList
	if err := c.List(ctx, &pools); err != nil {
		return fmt.Errorf("list resourcepools for node labeling: %w", err)
	}
	prov := resolveNodeProvisioning(node, pools.Items)

	orig := node.DeepCopy()
	if node.Labels == nil {
		node.Labels = map[string]string{}
	}
	changed := false
	if node.Labels[naming.LabelGPUModel] != gpuModel {
		node.Labels[naming.LabelGPUModel] = gpuModel
		changed = true
	}
	if node.Labels[naming.LabelNetworkRDMA] != rdmaVal {
		node.Labels[naming.LabelNetworkRDMA] = rdmaVal
		changed = true
	}
	if prov != "" && node.Labels[naming.LabelCapacityProvisioning] != prov {
		node.Labels[naming.LabelCapacityProvisioning] = prov
		changed = true
	}
	if !changed {
		return nil
	}
	if err := c.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
		return fmt.Errorf("normalize flavor labels on node %s: %w", node.Name, err)
	}
	return nil
}

func resolveNodeProvisioning(node *corev1.Node, pools []v1.ResourcePool) string {
	switch {
	case node.Labels[naming.LabelNodeLifecycle] == naming.NodeLifecycleTidal ||
		instancetype.NodeHasTaintKey(node, naming.TaintTidalPool) ||
		nodeMatchesPoolKind(node, pools, resourcepool.IsTidalPool):
		return naming.ProvisioningTidal
	case instancetype.NodeHasTaintKey(node, naming.TaintIaaSSpotPool) ||
		nodeMatchesPoolKind(node, pools, func(rp *v1.ResourcePool) bool {
			return rp != nil && resourcepool.EffectiveProvisioning(&rp.Spec) == naming.ProvisioningIaaSSpot
		}):
		return naming.ProvisioningIaaSSpot
	case strings.TrimSpace(node.Labels[naming.LabelCapacityProvisioning]) != "":
		return strings.TrimSpace(node.Labels[naming.LabelCapacityProvisioning])
	case nodeMatchesPoolKind(node, pools, func(rp *v1.ResourcePool) bool {
		return rp != nil && !resourcepool.IsTidalPool(rp) &&
			resourcepool.EffectiveProvisioning(&rp.Spec) == naming.ProvisioningOnDemand
	}) || isNodeEligibleForAutoPool(node, pools):
		return naming.ProvisioningOnDemand
	default:
		return ""
	}
}

func nodeMatchesPoolKind(node *corev1.Node, pools []v1.ResourcePool, pred func(*v1.ResourcePool) bool) bool {
	if node == nil {
		return false
	}
	for i := range pools {
		rp := &pools[i]
		if !pred(rp) {
			continue
		}
		if len(rp.Spec.NodeSelector) > 0 && labels.SelectorFromSet(rp.Spec.NodeSelector).Matches(labels.Set(node.Labels)) {
			return true
		}
		if node.Labels[naming.LabelPool] == rp.Name {
			return true
		}
	}
	return false
}

func ensureAutoElasticPoolForNode(
	ctx context.Context,
	c client.Client,
	node *corev1.Node,
) error {
	if node == nil {
		return nil
	}
	var pools v1.ResourcePoolList
	if err := c.List(ctx, &pools); err != nil {
		return fmt.Errorf("list resourcepools: %w", err)
	}
	if !isNodeEligibleForAutoPool(node, pools.Items) {
		if node.Labels[naming.LabelAutoPool] != "" {
			orig := node.DeepCopy()
			delete(node.Labels, naming.LabelAutoPool)
			if err := c.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
				return fmt.Errorf("remove auto-pool label from node %s: %w", node.Name, err)
			}
		}
		return nil
	}

	poolName, displayName, gpuModel, rdma := autoElasticPoolIdentity(node)
	if node.Labels[naming.LabelAutoPool] != poolName {
		orig := node.DeepCopy()
		if node.Labels == nil {
			node.Labels = map[string]string{}
		}
		node.Labels[naming.LabelAutoPool] = poolName
		if err := c.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
			return fmt.Errorf("label node %s for auto pool %s: %w", node.Name, poolName, err)
		}
	}

	var existing v1.ResourcePool
	err := c.Get(ctx, client.ObjectKey{Name: poolName}, &existing)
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
				Provisioning: v1.ResourcePoolProvisioningOnDemand,
				NodeSelector: map[string]string{naming.LabelAutoPool: poolName},
			},
		}
		if err := c.Create(ctx, rp); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create auto resourcepool %s: %w", poolName, err)
		}
		logf.FromContext(ctx).Info("Created auto-managed ResourcePool", "resourcepool", poolName)
		return nil
	}
	if err != nil {
		return fmt.Errorf("get auto resourcepool %s: %w", poolName, err)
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
	if err := c.Patch(ctx, &existing, client.MergeFrom(orig)); err != nil {
		return fmt.Errorf("correct auto resourcepool %s hardware: %w", poolName, err)
	}
	logf.FromContext(ctx).Info("Corrected auto-managed ResourcePool hardware",
		"resourcepool", poolName, "gpuModel", gpuModel, "rdma", rdma)
	return nil
}

func isNodeEligibleForAutoPool(node *corev1.Node, pools []v1.ResourcePool) bool {
	if !instancetype.IsComputeNode(node) {
		return false
	}
	if node.Labels[naming.LabelPool] != "" ||
		node.Labels[naming.LabelNodeLifecycle] == naming.NodeLifecycleTidal {
		return false
	}
	for _, t := range node.Spec.Taints {
		if t.Effect != corev1.TaintEffectNoSchedule && t.Effect != corev1.TaintEffectNoExecute {
			continue
		}
		if t.Key == string(instancetype.ResourceGPU) || strings.HasPrefix(t.Key, "node.kubernetes.io/") {
			continue
		}
		return false
	}
	for i := range pools {
		rp := &pools[i]
		if rp.Annotations[naming.AnnotationAutoManaged] == valueTrue || len(rp.Spec.NodeSelector) == 0 {
			continue
		}
		if labels.SelectorFromSet(rp.Spec.NodeSelector).Matches(labels.Set(node.Labels)) {
			return false
		}
	}
	return true
}

func resolvedNodeHardware(node *corev1.Node) (gpuSlug, displayModel string, rdma bool) {
	rdma = instancetype.NodeHasRDMA(node)
	if node == nil {
		return naming.GPUModelCPU, "", rdma
	}
	rawModel := instancetype.NodeGPUModel(node)
	gpuCount := instancetype.NodeGPUCount(node)
	switch {
	case rawModel != "":
		return naming.GPUSlug(rawModel), rawModel, rdma
	case gpuCount > 0:
		if cur := strings.TrimSpace(node.Labels[naming.LabelGPUModel]); cur != "" && !strings.EqualFold(cur, naming.GPUModelCPU) {
			slug := naming.GPUSlug(cur)
			return slug, strings.ToUpper(slug), rdma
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

func autoElasticPoolIdentity(node *corev1.Node) (poolName, displayName, gpuSlug string, rdma bool) {
	slug, displayModel, rdma := resolvedNodeHardware(node)
	if instancetype.NodeGPUCount(node) <= 0 && slug == naming.GPUModelCPU {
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
		if instancetype.NodeGPUCount(n) <= 0 && instancetype.NodeHasGPUIdentity(n) {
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
	candidates := instancetype.SynthesizeInstanceTypesFromNodes(nodes, cfg)
	desired := make(map[string]bool, len(candidates))
	var errs []error
	log := logf.FromContext(ctx)
	for _, it := range candidates {
		desired[it.Name] = true
		var existing v1.InstanceType
		err := c.Get(ctx, client.ObjectKey{Name: it.Name}, &existing)
		if err == nil {
			if existing.Annotations[naming.AnnotationAutoManaged] != valueTrue ||
				it.Spec.RDMA == nil ||
				equality.Semantic.DeepEqual(existing.Spec.RDMA, it.Spec.RDMA) {
				continue
			}
			orig := existing.DeepCopy()
			existing.Spec.RDMA = it.Spec.RDMA.DeepCopy()
			if err := c.Patch(ctx, &existing, client.MergeFrom(orig)); err != nil {
				errs = append(errs, fmt.Errorf("sync instancetype %s rdma: %w", it.Name, err))
				continue
			}
			log.Info("Synced auto-managed InstanceType RDMA", "instancetype", it.Name, "mode", it.Spec.RDMA.Mode)
			continue
		}
		if !apierrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("get instancetype %s: %w", it.Name, err))
			continue
		}
		if err := c.Create(ctx, it); err != nil && !apierrors.IsAlreadyExists(err) {
			errs = append(errs, fmt.Errorf("create instancetype %s: %w", it.Name, err))
			continue
		}
		log.Info("Created InstanceType", "instancetype", it.Name)
	}

	var existingList v1.InstanceTypeList
	if err := c.List(ctx, &existingList); err != nil {
		errs = append(errs, fmt.Errorf("list instancetypes for pruning: %w", err))
		return errors.Join(errs...)
	}
	for i := range existingList.Items {
		it := &existingList.Items[i]
		if it.Annotations[naming.AnnotationAutoManaged] != valueTrue || desired[it.Name] {
			continue
		}
		if it.Spec.GPU > 0 && (preserveAllGPU || preserveGPUSlugs[naming.GPUSlug(it.Spec.GPUModel)]) {
			continue
		}
		if err := c.Delete(ctx, it); err != nil && !apierrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("delete stale instancetype %s: %w", it.Name, err))
			continue
		}
		log.Info("Deleted stale InstanceType", "instancetype", it.Name)
	}
	return errors.Join(errs...)
}
