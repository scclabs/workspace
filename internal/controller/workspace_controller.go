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
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	fieldOwner      = client.FieldOwner("workspace")
	keyNominalQuota = "nominalQuota"

	// Kueue and unstructured field names shared by the queue builders.
	keyResources         = "resources"
	keyCPU               = "cpu"
	keyMemory            = "memory"
	keyCoveredResources  = "coveredResources"
	keyFlavors           = "flavors"
	keyResourceGroups    = "resourceGroups"
	keyOwnerReferences   = "ownerReferences"
	keyMatchLabels       = "matchLabels"
	keyBorrowingLimit    = "borrowingLimit"
	keyLendingLimit      = "lendingLimit"
	keyCohortName        = "cohortName"
	keyNamespaceSelector = "namespaceSelector"
	keyQueueingStrategy  = "queueingStrategy"
	keyUseValue          = "value"
	keyToEndpoints       = "toEndpoints"
	keyToEntities        = "toEntities"
	keyToPorts           = "toPorts"
	keyToCIDR            = "toCIDR"
	keyPort              = "port"
	keyProtocol          = "protocol"
	entityCluster        = "cluster"
	queueingBestEffort   = "BestEffortFIFO"
	valueTrue            = "true"

	phaseRunning   = "Running"
	phaseSuspended = "Suspended"
)

// WorkspaceReconciler turns a Workspace into a labelled namespace with quota,
// network isolation, Kueue queues, shared storage and projected datasets.
type WorkspaceReconciler struct {
	client.Client
	// APIReader reads objects outside the label-filtered cache.
	APIReader  client.Reader
	Scheme     *runtime.Scheme
	RESTMapper meta.RESTMapper
	Config     *platform.Loader
	// Kueue is false when the cluster has no Kueue API: no queues are kept
	// and the ResourceQuota alone limits the workspace.
	Kueue bool
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=namespaces;resourcequotas;limitranges;persistentvolumeclaims;configmaps,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=pods;nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cilium.io,resources=ciliumnetworkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=clusterqueues;localqueues;resourceflavors;cohorts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=instancetypes;resourcepools,verbs=get;list;watch

func (r *WorkspaceReconciler) restMapper() meta.RESTMapper {
	if r.RESTMapper != nil {
		return r.RESTMapper
	}
	if r.Client != nil {
		return r.Client.RESTMapper()
	}
	return nil
}

func (r *WorkspaceReconciler) resolveKueue() (kf.KueueVersions, bool) {
	if !r.Kueue {
		return kf.KueueVersions{}, false
	}
	if kv, ok := kf.ResolveKueueVersions(r.restMapper()); ok {
		return kv, true
	}
	// Fallback for fake clients / envtest where RESTMapper already verified v1beta2 in setup.
	return kf.KueueVersions{
		Version:               kf.KueueVersionV1Beta2,
		ResourceFlavor:        kf.ResourceFlavorGVK,
		ClusterQueue:          kf.ClusterQueueGVK,
		LocalQueue:            kf.LocalQueueGVK,
		WorkloadPriorityClass: kf.WorkloadPriorityClassGVK,
	}, true
}

func targetNamespace(ws *v1.Workspace, cfg *platform.Config) string {
	if ws.Spec.Namespace != "" {
		return ws.Spec.Namespace
	}
	return naming.Namespace(cfg.NamespacePrefix, ws.Name)
}

func (r *WorkspaceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	ws := &v1.Workspace{}
	if err := r.Get(ctx, req.NamespacedName, ws); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	cfg, err := r.Config.Get(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	ns := targetNamespace(ws, cfg)

	if !ws.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(ws, naming.FinalizerWorkspace) {
			return ctrl.Result{}, nil
		}
		done, err := r.finalize(ctx, ws, ns)
		if err != nil || !done {
			return ctrl.Result{RequeueAfter: 5 * time.Second}, err
		}
		metrics.DeleteWorkspace(ws.Name)
		controllerutil.RemoveFinalizer(ws, naming.FinalizerWorkspace)
		return ctrl.Result{}, r.Update(ctx, ws)
	}
	if controllerutil.AddFinalizer(ws, naming.FinalizerWorkspace) {
		if err := r.Update(ctx, ws); err != nil {
			return ctrl.Result{}, err
		}
	}

	orig := ws.DeepCopy()
	ws.Status.Namespace = ns
	ws.Status.ObservedGeneration = ws.Generation
	if err := r.reconcileWorkspace(ctx, ws, cfg, ns); err != nil {
		metrics.ObserveWorkspace(ws.Name, false, nil)
		return r.handleReconcileError(ctx, ws, orig, err)
	}
	setCondition(ws, v1.ConditionReady, metav1.ConditionTrue, "Ready", "")
	if ws.Spec.Suspend {
		ws.Status.Phase = phaseSuspended
	} else {
		ws.Status.Phase = phaseRunning
	}
	if !meta.IsStatusConditionTrue(orig.Status.Conditions, v1.ConditionReady) {
		log.Info("Reconciled Workspace", "namespace", ns)
	}
	return ctrl.Result{}, r.Status().Patch(ctx, ws, statusPatch(orig))
}

func (r *WorkspaceReconciler) handleReconcileError(
	ctx context.Context, ws, orig *v1.Workspace, err error,
) (ctrl.Result, error) {
	ws.Status.Phase = "Failed"
	if _, ok := errors.AsType[*namespaceConflictError](err); ok {
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, "NamespaceConflict", err.Error())
		return ctrl.Result{}, r.Status().Patch(ctx, ws, statusPatch(orig))
	}
	if pae, ok := errors.AsType[*poolAccessError](err); ok {
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, pae.reason, pae.Error())
		return ctrl.Result{}, r.Status().Patch(ctx, ws, statusPatch(orig))
	}
	if dae, ok := errors.AsType[*datasetAccessError](err); ok {
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, dae.reason, dae.Error())
		return ctrl.Result{}, r.Status().Patch(ctx, ws, statusPatch(orig))
	}
	setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, "ReconcileError", err.Error())
	_ = r.Status().Patch(ctx, ws, statusPatch(orig))
	return ctrl.Result{}, err
}

func setCondition(ws *v1.Workspace, condType string, s metav1.ConditionStatus, reason, msg string) {
	meta.SetStatusCondition(&ws.Status.Conditions, metav1.Condition{
		Type: condType, Status: s, Reason: reason, Message: msg, ObservedGeneration: ws.Generation,
	})
}

type namespaceConflictError struct{ ns string }

func (e *namespaceConflictError) Error() string {
	return fmt.Sprintf("namespace %s exists and does not belong to this workspace", e.ns)
}

func workspaceLabels(ws *v1.Workspace) map[string]string {
	return map[string]string{naming.LabelManagedBy: naming.ManagedBy, naming.LabelWorkspace: ws.Name}
}

// apply server-side applies obj (typed or unstructured) as the workspace field owner.
func apply(ctx context.Context, c client.Client, obj client.Object) error {
	u := &unstructured.Unstructured{}
	if uo, ok := obj.(*unstructured.Unstructured); ok {
		u = uo
	} else {
		m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
		if err != nil {
			return err
		}
		u.Object = m
		gvk, err := c.GroupVersionKindFor(obj)
		if err != nil {
			return err
		}
		u.SetGroupVersionKind(gvk)
	}
	unstructured.RemoveNestedField(u.Object, naming.KeyMetadata, "creationTimestamp")
	unstructured.RemoveNestedField(u.Object, naming.KeyStatus)
	return c.Apply(ctx, client.ApplyConfigurationFromUnstructured(u), fieldOwner, client.ForceOwnership)
}

func (r *WorkspaceReconciler) reconcileWorkspace(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string,
) error {
	if err := r.ensureNamespace(ctx, ws, cfg, ns); err != nil {
		return err
	}
	classes, err := r.gpuClasses(ctx)
	if err != nil {
		return err
	}
	pools, poolNames, err := r.listPools(ctx)
	if err != nil {
		return err
	}
	qRes, err := r.reconcileQueues(ctx, ws, cfg, ns, classes, pools, poolNames)
	if err != nil {
		setCondition(ws, v1.ConditionQueues, metav1.ConditionFalse, "QueueFailed", err.Error())
		return err
	}
	setCondition(ws, v1.ConditionQueues, metav1.ConditionTrue, "Applied", fmt.Sprintf("projected %d queue(s)", len(qRes.queues)))

	platformConfig, err := r.platformConfig(ctx, ws, ns)
	if err != nil {
		return err
	}
	for _, obj := range []client.Object{platformConfig, resourceQuota(ws, cfg, ns, classes), limitRange(ws, ns)} {
		if err := apply(ctx, r.Client, obj); err != nil {
			setCondition(ws, v1.ConditionQuota, metav1.ConditionFalse, "ApplyFailed", err.Error())
			return fmt.Errorf("apply %T: %w", obj, err)
		}
	}
	setCondition(ws, v1.ConditionQuota, metav1.ConditionTrue, "Applied", "resource quota is current")

	if err := r.reconcileNetwork(ctx, ws, cfg, ns); err != nil {
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionFalse, "ApplyFailed", err.Error())
		return err
	}

	sharedVol, err := r.reconcileSharedVolume(ctx, ws, cfg, ns)
	if err != nil {
		return err
	}
	datasets, err := r.reconcilePublicDatasets(ctx, ws, cfg, ns)
	if err != nil {
		return err
	}

	ws.Status.ClusterQueue = qRes.defaultCQ
	ws.Status.LocalQueue = qRes.defaultLQ
	ws.Status.Queues = qRes.queues
	ws.Status.SharedVolume = sharedVol
	ws.Status.Datasets = datasets
	if len(qRes.allocatedGPUs) > 0 {
		ws.Status.AllocatedGPUs = qRes.allocatedGPUs
	} else {
		ws.Status.AllocatedGPUs = nil
	}

	metrics.ObserveWorkspace(ws.Name, true, qRes.gpuQuotasByPool)
	return nil
}

func (r *WorkspaceReconciler) ensureNamespace(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string,
) error {
	cur := &corev1.Namespace{}
	err := r.APIReader.Get(ctx, types.NamespacedName{Name: ns}, cur)
	if err == nil && cur.Labels[naming.LabelWorkspace] != ws.Name {
		return &namespaceConflictError{ns: ns}
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	labels := workspaceLabels(ws)
	if cfg.PodSecurity.Enforce != "" {
		labels["pod-security.kubernetes.io/enforce"] = cfg.PodSecurity.Enforce
	}
	if cfg.PodSecurity.Audit != "" {
		labels["pod-security.kubernetes.io/audit"] = cfg.PodSecurity.Audit
	}
	if cfg.PodSecurity.Warn != "" {
		labels["pod-security.kubernetes.io/warn"] = cfg.PodSecurity.Warn
	}
	return apply(ctx, r.Client, &corev1.Namespace{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
		ObjectMeta: metav1.ObjectMeta{
			Name:        ns,
			Labels:      labels,
			Annotations: map[string]string{naming.AnnotationTrashRetention: trashRetentionValue(ws, cfg)},
		},
	})
}

func (r *WorkspaceReconciler) platformConfig(
	ctx context.Context, ws *v1.Workspace, ns string,
) (*corev1.ConfigMap, error) {
	src := &corev1.ConfigMap{}
	key := types.NamespacedName{Namespace: r.Config.Namespace, Name: platform.ConfigMapName}
	if err := r.APIReader.Get(ctx, key, src); err != nil {
		return nil, fmt.Errorf("get platform config: %w", err)
	}
	return &corev1.ConfigMap{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: ns, Labels: workspaceLabels(ws)},
		Data:       map[string]string{platform.ConfigKey: src.Data[platform.ConfigKey]},
	}, nil
}

func (r *WorkspaceReconciler) gpuClasses(ctx context.Context) ([]instancetype.Class, error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(instancetype.GVK.GroupVersion().WithKind(instancetype.GVK.Kind + "List"))
	if err := r.List(ctx, list); err != nil {
		return nil, err
	}
	byName := map[string]*instancetype.Class{}
	for _, it := range list.Items {
		shared, _, _ := unstructured.NestedBool(it.Object, "spec", "shared")
		if shared {
			continue
		}
		class, _, _ := unstructured.NestedString(it.Object, "spec", "gpu", "class")
		product, _, _ := unstructured.NestedString(it.Object, "spec", "gpu", "product")
		count, _, _ := unstructured.NestedInt64(it.Object, "spec", "gpu", "count")
		if count < 1 {
			continue
		}
		cpuText, _, _ := unstructured.NestedString(it.Object, "spec", "cpu")
		memText, _, _ := unstructured.NestedString(it.Object, "spec", "memory")
		cpu, err := resource.ParseQuantity(cpuText)
		if err != nil {
			return nil, fmt.Errorf("InstanceType %s cpu: %w", it.GetName(), err)
		}
		mem, err := resource.ParseQuantity(memText)
		if err != nil {
			return nil, fmt.Errorf("InstanceType %s memory: %w", it.GetName(), err)
		}
		c := byName[class]
		if c == nil {
			c = &instancetype.Class{Name: class, Product: product}
			byName[class] = c
		}
		if count == 1 || c.MilliCPU == 0 {
			c.MilliCPU = cpu.MilliValue() / count
			c.Memory = mem.Value() / count
		}
	}
	out := make([]instancetype.Class, 0, len(byName))
	for _, c := range byName {
		out = append(out, *c)
	}
	slices.SortFunc(out, func(a, b instancetype.Class) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

func gpuQuota(ws *v1.Workspace, cfg *platform.Config, class string) int64 {
	for _, q := range ws.Spec.Quota.GPUs {
		if q.Class == class {
			return int64(q.Count)
		}
	}
	return int64(cfg.DefaultQuota.GPUCount(class))
}

func totalWorkspaceGPUs(ws *v1.Workspace, cfg *platform.Config, classes []instancetype.Class) (gpus, milliCPU, mem int64) {
	byClass := classMap(classes)
	switch {
	case len(ws.Spec.ComputeQuotas) > 0:
		for _, cq := range ws.Spec.ComputeQuotas {
			n := int64(cq.GuaranteedGPUs)
			if cq.BorrowLimitGPUs != nil {
				n += int64(*cq.BorrowLimitGPUs)
			}
			c := byClass[naming.HardwareFamilyKey(cq.GPUModel, false)]
			gpus += n
			milliCPU += n * c.MilliCPU
			mem += n * c.Memory
		}
	case len(ws.Spec.PoolQuotas) > 0:
		for _, pq := range ws.Spec.PoolQuotas {
			for _, g := range pq.GPUs {
				n := int64(g.Count)
				if pq.BorrowingLimit != nil {
					n += int64(*pq.BorrowingLimit)
				}
				c := byClass[g.Class]
				gpus += n
				milliCPU += n * c.MilliCPU
				mem += n * c.Memory
			}
		}
	default:
		for _, c := range classes {
			n := gpuQuota(ws, cfg, c.Name)
			gpus += n
			milliCPU += n * c.MilliCPU
			mem += n * c.Memory
		}
	}
	if ws.Spec.Spot != nil && ws.Spec.Spot.Enabled {
		for _, g := range ws.Spec.Spot.GPUs {
			n := int64(g.Count)
			c := byClass[g.Class]
			gpus += n
			milliCPU += n * c.MilliCPU
			mem += n * c.Memory
		}
	}
	return gpus, milliCPU, mem
}

func resourceQuota(
	ws *v1.Workspace, cfg *platform.Config, ns string, classes []instancetype.Class,
) *corev1.ResourceQuota {
	q := ws.Spec.Quota
	storage := cfg.DefaultQuota.Storage
	if q.Storage != nil {
		storage = *q.Storage
	} else if q.MaxStorageGiB > 0 {
		storage = *resource.NewQuantity(int64(q.MaxStorageGiB)<<30, resource.BinarySI)
	}
	volumes, pods := cfg.DefaultQuota.Volumes, cfg.DefaultQuota.Pods
	if q.Volumes != nil {
		volumes = *q.Volumes
	}
	if ws.Spec.Suspend {
		pods = 0
	} else if q.Pods != nil {
		pods = *q.Pods
	} else if q.MaxPods > 0 {
		pods = q.MaxPods
	}

	gpus, milliCPU, mem := totalWorkspaceGPUs(ws, cfg, classes)
	milliCPU += cfg.DefaultQuota.Headroom.CPU.MilliValue()
	mem += cfg.DefaultQuota.Headroom.Memory.Value()

	cpuQty := *resource.NewMilliQuantity(milliCPU, resource.DecimalSI)
	if q.CPU != nil {
		cpuQty = q.CPU.DeepCopy()
	}
	memQty := *resource.NewQuantity(mem, resource.BinarySI)
	if q.Memory != nil {
		memQty = q.Memory.DeepCopy()
	}

	hard := corev1.ResourceList{
		corev1.ResourceRequestsStorage:         storage,
		corev1.ResourcePersistentVolumeClaims:  *resource.NewQuantity(int64(volumes), resource.DecimalSI),
		corev1.ResourcePods:                    *resource.NewQuantity(int64(pods), resource.DecimalSI),
		corev1.ResourceRequestsCPU:             cpuQty,
		corev1.ResourceRequestsMemory:          memQty,
		"requests." + instancetype.ResourceGPU: *resource.NewQuantity(gpus, resource.DecimalSI),
	}
	for _, scq := range q.StorageClasses {
		prefix := scq.StorageClassName + ".storageclass.storage.k8s.io/"
		if scq.Storage != nil {
			hard[corev1.ResourceName(prefix+"requests.storage")] = scq.Storage.DeepCopy()
		}
		if scq.Volumes != nil {
			hard[corev1.ResourceName(prefix+"persistentvolumeclaims")] = *resource.NewQuantity(int64(*scq.Volumes), resource.DecimalSI)
		}
	}
	for resName, qty := range q.ExtendedResources {
		key := resName
		if !strings.HasPrefix(string(resName), "requests.") {
			key = "requests." + resName
		}
		hard[key] = qty.DeepCopy()
	}

	return &corev1.ResourceQuota{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ResourceQuota"},
		ObjectMeta: metav1.ObjectMeta{Name: naming.ResourceQuotaName, Namespace: ns, Labels: workspaceLabels(ws)},
		Spec:       corev1.ResourceQuotaSpec{Hard: hard},
	}
}

func limitRange(ws *v1.Workspace, ns string) *corev1.LimitRange {
	return &corev1.LimitRange{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "LimitRange"},
		ObjectMeta: metav1.ObjectMeta{Name: naming.LimitRangeName, Namespace: ns, Labels: workspaceLabels(ws)},
		Spec: corev1.LimitRangeSpec{Limits: []corev1.LimitRangeItem{{
			Type: corev1.LimitTypeContainer,
			DefaultRequest: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("256Mi"),
			},
		}}},
	}
}

func nsPeer(name string) networkingv1.NetworkPolicyPeer {
	return networkingv1.NetworkPolicyPeer{NamespaceSelector: &metav1.LabelSelector{
		MatchLabels: map[string]string{corev1.LabelMetadataName: name},
	}}
}

func effectiveEgressMode(net v1.WorkspaceNetworkSpec) v1.EgressMode {
	if net.EgressMode != "" && net.EgressMode != v1.EgressModeAllowAll {
		return net.EgressMode
	}
	if net.DenyInternet {
		return v1.EgressModeDenyAll
	}
	return v1.EgressModeAllowAll
}

func (r *WorkspaceReconciler) reconcileNetwork(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string,
) error {
	ciliumAvailable := kf.CiliumInstalled(r.restMapper())
	if ws.Spec.Network.Isolation == v1.NetworkNone {
		if err := client.IgnoreNotFound(r.Delete(ctx, &networkingv1.NetworkPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: naming.NetworkPolicyName, Namespace: ns},
		})); err != nil {
			return err
		}
		if ciliumAvailable {
			if err := r.deleteCiliumPolicy(ctx, ns); err != nil {
				return err
			}
		}
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionTrue, "Disabled", "network isolation disabled")
		return nil
	}

	np := networkPolicy(ws, cfg, ns)
	if err := apply(ctx, r.Client, np); err != nil {
		return fmt.Errorf("apply NetworkPolicy: %w", err)
	}
	if ciliumAvailable {
		cnp := ciliumNetworkPolicy(ws, cfg, ns)
		if err := apply(ctx, r.Client, cnp); err != nil {
			return fmt.Errorf("apply CiliumNetworkPolicy: %w", err)
		}
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionTrue, "CiliumEnforced", "network isolation enforced via CiliumNetworkPolicy")
		return nil
	}
	if len(ws.Spec.Network.EgressAllowDomains) > 0 {
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionTrue, "DegradedNoCilium",
			"egressAllowDomains requires CiliumNetworkPolicy; L3/L4 NetworkPolicy applied")
		return nil
	}
	setCondition(ws, v1.ConditionNetwork, metav1.ConditionTrue, "Applied", "network isolation active")
	return nil
}

func (r *WorkspaceReconciler) deleteCiliumPolicy(ctx context.Context, ns string) error {
	cnp := &unstructured.Unstructured{}
	cnp.SetGroupVersionKind(kf.CiliumNetworkPolicyGVK)
	cnp.SetName(naming.CiliumNetworkPolicyName)
	cnp.SetNamespace(ns)
	err := r.Delete(ctx, cnp)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil
	}
	return err
}

func networkPolicy(ws *v1.Workspace, cfg *platform.Config, ns string) *networkingv1.NetworkPolicy {
	agents := nsPeer(cfg.Network.SandboxNamespace)
	same := networkingv1.NetworkPolicyPeer{PodSelector: &metav1.LabelSelector{}}

	var ingressRules []networkingv1.NetworkPolicyIngressRule
	if ws.Spec.Network.IsolateCrossWorkspace == nil || *ws.Spec.Network.IsolateCrossWorkspace {
		from := []networkingv1.NetworkPolicyPeer{same}
		for _, n := range cfg.Network.SystemNamespaces {
			from = append(from, nsPeer(n))
		}
		from = append(from, agents)
		if cfg.Gateway.Enabled() {
			from = append(from, nsPeer(cfg.Gateway.Namespace))
		}
		ingressRules = []networkingv1.NetworkPolicyIngressRule{{From: from}}
	} else {
		ingressRules = []networkingv1.NetworkPolicyIngressRule{{}}
	}

	np := &networkingv1.NetworkPolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy"},
		ObjectMeta: metav1.ObjectMeta{Name: naming.NetworkPolicyName, Namespace: ns, Labels: workspaceLabels(ws)},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{},
			Ingress:     ingressRules,
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
		},
	}

	mode := effectiveEgressMode(ws.Spec.Network)
	if mode == v1.EgressModeAllowAll && len(ws.Spec.Network.EgressDenyCIDRs) == 0 {
		return np
	}

	udp, tcp := corev1.ProtocolUDP, corev1.ProtocolTCP
	dns := intstr.FromInt32(53)
	np.Spec.PolicyTypes = append(np.Spec.PolicyTypes, networkingv1.PolicyTypeEgress)

	egressTo := []networkingv1.NetworkPolicyPeer{same, agents}
	for _, allowedNS := range cfg.Network.AllowedEgressNamespaces {
		if allowedNS != "" {
			egressTo = append(egressTo, nsPeer(allowedNS))
		}
	}
	for _, cidr := range cfg.Network.AllowedEgressCIDRs {
		if cidr != "" {
			egressTo = append(egressTo, networkingv1.NetworkPolicyPeer{IPBlock: &networkingv1.IPBlock{CIDR: cidr}})
		}
	}

	switch mode {
	case v1.EgressModeAllowlist:
		for _, cidr := range ws.Spec.Network.EgressAllowCIDRs {
			if cidr != "" {
				egressTo = append(egressTo, networkingv1.NetworkPolicyPeer{IPBlock: &networkingv1.IPBlock{CIDR: cidr}})
			}
		}
	case v1.EgressModeBlocklist, v1.EgressModeAllowAll:
		if len(ws.Spec.Network.EgressDenyCIDRs) > 0 {
			egressTo = append(egressTo, networkingv1.NetworkPolicyPeer{
				IPBlock: &networkingv1.IPBlock{CIDR: "0.0.0.0/0", Except: slices.Clone(ws.Spec.Network.EgressDenyCIDRs)},
			})
		}
	}

	np.Spec.Egress = []networkingv1.NetworkPolicyEgressRule{
		{To: egressTo},
		{
			To:    []networkingv1.NetworkPolicyPeer{nsPeer(cfg.Network.DNSNamespace)},
			Ports: []networkingv1.NetworkPolicyPort{{Protocol: &udp, Port: &dns}, {Protocol: &tcp, Port: &dns}},
		},
	}
	return np
}

func dnsToPorts(interceptDNS bool) []any {
	entry := map[string]any{
		"ports": []any{
			map[string]any{keyPort: "53", keyProtocol: "UDP"},
			map[string]any{keyPort: "53", keyProtocol: "TCP"},
		},
	}
	if interceptDNS {
		// Cilium DNS proxy interception is required so toFQDNs rules learn resolved IPs.
		entry["rules"] = map[string]any{
			"dns": []any{map[string]any{"matchPattern": "*"}},
		}
	}
	return []any{entry}
}

func platformAllowedNamespaces(cfg *platform.Config) []string {
	var out []string
	add := func(ns string) {
		if ns != "" && !slices.Contains(out, ns) {
			out = append(out, ns)
		}
	}
	add(cfg.Network.SandboxNamespace)
	for _, n := range cfg.Network.SystemNamespaces {
		add(n)
	}
	for _, n := range cfg.Network.AllowedEgressNamespaces {
		add(n)
	}
	if cfg.Gateway.Enabled() {
		add(cfg.Gateway.Namespace)
	}
	return out
}

func nonEmptyStrings(vals []string) []any {
	var out []any
	for _, v := range vals {
		if v != "" {
			out = append(out, v)
		}
	}
	return out
}

func ciliumNetworkPolicy(ws *v1.Workspace, cfg *platform.Config, ns string) *unstructured.Unstructured {
	mode := effectiveEgressMode(ws.Spec.Network)
	allowFQDNs := nonEmptyStrings(ws.Spec.Network.EgressAllowDomains)
	interceptDNS := mode == v1.EgressModeAllowlist && len(allowFQDNs) > 0

	// Allow intra-workspace pods and both CoreDNS pod endpoints and host-network NodeLocalDNS.
	egress := []any{
		map[string]any{keyToEndpoints: []any{map[string]any{}}},
		map[string]any{
			keyToEntities: []any{"host"},
			keyToPorts:    dnsToPorts(interceptDNS),
		},
	}
	if cfg.Network.DNSNamespace != "" {
		egress = append(egress, map[string]any{
			keyToEndpoints: []any{map[string]any{
				keyMatchLabels: map[string]any{"k8s:io.kubernetes.pod.namespace": cfg.Network.DNSNamespace},
			}},
			keyToPorts: dnsToPorts(interceptDNS),
		})
	}

	if allowedNS := platformAllowedNamespaces(cfg); len(allowedNS) > 0 {
		peers := make([]any, 0, len(allowedNS))
		for _, n := range allowedNS {
			peers = append(peers, map[string]any{
				keyMatchLabels: map[string]any{"k8s:io.kubernetes.pod.namespace": n},
			})
		}
		egress = append(egress, map[string]any{keyToEndpoints: peers})
	}
	if allowedCIDRs := nonEmptyStrings(cfg.Network.AllowedEgressCIDRs); len(allowedCIDRs) > 0 {
		egress = append(egress, map[string]any{keyToCIDR: allowedCIDRs})
	}
	if cfg.Ingress.Domain != "" && (mode == v1.EgressModeAllowlist || mode == v1.EgressModeDenyAll) {
		port := cfg.Ingress.Port
		if port == 0 {
			port = 443
		}
		// Under kube-proxy IPVS, Ingress/Harbor VIPs map to reserved:host/remote-node/cluster entities.
		egress = append(egress, map[string]any{
			keyToEntities: []any{"host", "remote-node", entityCluster},
			keyToPorts: []any{map[string]any{
				"ports": []any{map[string]any{keyPort: fmt.Sprintf("%d", port), keyProtocol: "TCP"}},
			}},
		})
	}

	var egressDeny []any
	for _, cidr := range ws.Spec.Network.EgressDenyCIDRs {
		if cidr != "" {
			egressDeny = append(egressDeny, map[string]any{keyToCIDR: []any{cidr}})
		}
	}

	switch mode {
	case v1.EgressModeAllowlist:
		if cidrs := nonEmptyStrings(ws.Spec.Network.EgressAllowCIDRs); len(cidrs) > 0 {
			egress = append(egress, map[string]any{keyToCIDR: cidrs})
		}
		if len(allowFQDNs) > 0 {
			fqdns := make([]any, 0, len(allowFQDNs))
			for _, raw := range allowFQDNs {
				dom := raw.(string)
				if strings.Contains(dom, "*") {
					fqdns = append(fqdns, map[string]any{"matchPattern": dom})
				} else {
					fqdns = append(fqdns, map[string]any{"matchName": dom})
				}
			}
			egress = append(egress, map[string]any{"toFQDNs": fqdns})
		}
	case v1.EgressModeBlocklist, v1.EgressModeAllowAll:
		// Cover ClusterIPs and LoadBalancer VIPs classified as host/remote-node alongside world;
		// cross-workspace east-west isolation remains enforced by Ingress rules on each Workspace.
		egress = append(egress, map[string]any{keyToEntities: []any{"all"}})
	}

	spec := map[string]any{
		"endpointSelector": map[string]any{},
		"egress":           egress,
	}
	if len(egressDeny) > 0 {
		spec["egressDeny"] = egressDeny
	}

	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: map[string]any{
			naming.KeyName:      naming.CiliumNetworkPolicyName,
			naming.KeyNamespace: ns,
			naming.KeyLabels:    toAny(workspaceLabels(ws)),
		},
		naming.KeySpec: spec,
	}}
	u.SetGroupVersionKind(kf.CiliumNetworkPolicyGVK)
	return u
}

func toAny(m map[string]string) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

const cpuFlavor = "cpu"

func cpuResourceFlavor(gvk schema.GroupVersionKind) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: map[string]any{
			naming.KeyName:   naming.ResourceFlavor(cpuFlavor),
			naming.KeyLabels: map[string]any{naming.LabelManagedBy: naming.ManagedBy},
		},
	}}
	u.SetGroupVersionKind(gvk)
	return u
}

func flavor(name string, milliCPU, memory, gpus int64) map[string]any {
	return map[string]any{
		naming.KeyName: name,
		keyResources: []any{
			map[string]any{naming.KeyName: keyCPU, keyNominalQuota: resource.NewMilliQuantity(milliCPU, resource.DecimalSI).String()},
			map[string]any{naming.KeyName: keyMemory, keyNominalQuota: resource.NewQuantity(memory, resource.BinarySI).String()},
			map[string]any{naming.KeyName: string(instancetype.ResourceGPU), keyNominalQuota: fmt.Sprint(gpus)},
		},
	}
}

func clusterQueue(
	gvk schema.GroupVersionKind, ws *v1.Workspace, cfg *platform.Config, ns string, classes []instancetype.Class,
) *unstructured.Unstructured {
	flavors := make([]any, 0, len(classes)+1)
	for _, c := range classes {
		n := gpuQuota(ws, cfg, c.Name)
		flavors = append(flavors, flavor(naming.ResourceFlavor(c.Name), n*c.MilliCPU, n*c.Memory, n))
	}
	headroom := cfg.DefaultQuota.Headroom
	flavors = append(flavors, flavor(naming.ResourceFlavor(cpuFlavor), headroom.CPU.MilliValue(), headroom.Memory.Value(), 0))
	groups := []any{map[string]any{
		keyCoveredResources: []any{keyCPU, keyMemory, string(instancetype.ResourceGPU)},
		keyFlavors:          flavors,
	}}
	spec := map[string]any{
		keyNamespaceSelector: map[string]any{keyMatchLabels: map[string]any{corev1.LabelMetadataName: ns}},
		keyQueueingStrategy:  queueingBestEffort,
		keyResourceGroups:    groups,
	}
	applyStopPolicy(spec, ws.Spec.Suspend)
	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: map[string]any{
			naming.KeyName: naming.ClusterQueue(ns), naming.KeyLabels: toAny(workspaceLabels(ws)),
			keyOwnerReferences: []any{ownerRef(ws)},
		},
		naming.KeySpec: spec,
	}}
	u.SetGroupVersionKind(gvk)
	return u
}

func ownerRef(ws *v1.Workspace) map[string]any {
	return map[string]any{
		naming.KeyAPIVersion: v1.GroupVersion.String(), naming.KeyKind: "Workspace", naming.KeyName: ws.Name, "uid": string(ws.UID),
		"controller": true, "blockOwnerDeletion": true,
	}
}

func (r *WorkspaceReconciler) finalize(ctx context.Context, ws *v1.Workspace, ns string) (bool, error) {
	log := logf.FromContext(ctx)
	if err := r.deleteAllWorkspaceClusterQueues(ctx, ws, ns); err != nil {
		return false, err
	}
	if ws.Spec.DeletionPolicy != v1.DeletionDelete {
		return true, nil
	}
	cur := &corev1.Namespace{}
	err := r.APIReader.Get(ctx, types.NamespacedName{Name: ns}, cur)
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if cur.Labels[naming.LabelWorkspace] != ws.Name {
		return true, nil
	}
	if cur.DeletionTimestamp.IsZero() {
		log.Info("Deleting Workspace Namespace", "namespace", ns)
		if err := r.Delete(ctx, cur); err != nil && !apierrors.IsNotFound(err) {
			return false, err
		}
	}
	return true, nil
}

func (r *WorkspaceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.RESTMapper == nil {
		r.RESTMapper = mgr.GetRESTMapper()
	}
	byWorkspaceLabel := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		if w := o.GetLabels()[naming.LabelWorkspace]; w != "" {
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: w}}}
		}
		return nil
	})
	managed := builder.WithPredicates(predicate.NewPredicateFuncs(func(o client.Object) bool {
		return o.GetLabels()[naming.LabelWorkspace] != ""
	}))
	workspaceRequests := func(ctx context.Context) []reconcile.Request {
		list := &v1.WorkspaceList{}
		if err := mgr.GetClient().List(ctx, list); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for _, ws := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: ws.Name}})
		}
		return out
	}
	allWorkspaces := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		return workspaceRequests(ctx)
	})
	platformConfigChanged := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		r.Config.Invalidate()
		return workspaceRequests(ctx)
	})
	b := ctrl.NewControllerManagedBy(mgr).
		For(&v1.Workspace{}).
		Watches(&corev1.Namespace{}, byWorkspaceLabel, managed).
		Watches(&corev1.ResourceQuota{}, byWorkspaceLabel, managed).
		Watches(&corev1.LimitRange{}, byWorkspaceLabel, managed).
		Watches(&networkingv1.NetworkPolicy{}, byWorkspaceLabel, managed)
	if kv, ok := r.resolveKueue(); ok {
		lq := &unstructured.Unstructured{}
		lq.SetGroupVersionKind(kv.LocalQueue)
		cq := &unstructured.Unstructured{}
		cq.SetGroupVersionKind(kv.ClusterQueue)
		b = b.Watches(lq, byWorkspaceLabel, managed).Watches(cq, byWorkspaceLabel, managed)
	}
	if kf.CiliumInstalled(r.restMapper()) {
		cnp := &unstructured.Unstructured{}
		cnp.SetGroupVersionKind(kf.CiliumNetworkPolicyGVK)
		b = b.Watches(cnp, byWorkspaceLabel, managed)
	}
	return b.
		Watches(instanceTypeObject(), allWorkspaces, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&v1.ResourcePool{}, allWorkspaces, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&corev1.ConfigMap{}, platformConfigChanged, builder.WithPredicates(predicate.NewPredicateFuncs(func(o client.Object) bool {
			return o.GetNamespace() == r.Config.Namespace && o.GetName() == platform.ConfigMapName
		}))).
		Named("workspace").
		Complete(r)
}

func instanceTypeObject() *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(instancetype.GVK)
	return u
}

func statusPatch(orig *v1.Workspace) client.Patch {
	return client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})
}
