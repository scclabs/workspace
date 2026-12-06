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
	"net/url"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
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
	"github.com/scclabs/workspace/pkg/harbor"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	fieldOwner           = client.FieldOwner("workspace")
	keyMatchLabels       = "matchLabels"
	keyToEndpoints       = "toEndpoints"
	keyToEntities        = "toEntities"
	keyToPorts           = "toPorts"
	keyToCIDR            = "toCIDR"
	keyToCIDRSet         = "toCIDRSet"
	keyPorts             = "ports"
	keyPort              = "port"
	keyEndPort           = "endPort"
	keyProtocol          = "protocol"
	protoTCP             = "TCP"
	entityHost           = "host"
	entityCluster        = "cluster"
	entityKubeAPIServer  = "kube-apiserver"
	valueTrue            = "true"
	phaseRunning         = "Running"
	phaseSuspended       = "Suspended"
	gatewayDedicatedMode = "Dedicated"
)

// WorkspaceReconciler is a composite controller: it manages the Workspace
// Namespace lifecycle, security baseline, platform manager RoleBinding, and
// Harbor project/build-namespace credentials, while delegating network isolation,
// ResourceQuota, and Kueue queues to owned NamespaceNetwork, NamespaceQuota,
// and NamespaceQueue CRs.
type WorkspaceReconciler struct {
	client.Client
	// APIReader reads objects outside the label-filtered cache.
	APIReader  client.Reader
	Scheme     *runtime.Scheme
	RESTMapper meta.RESTMapper
	Config     *platform.Loader
	// Kueue is false when the cluster serves no Kueue v1beta2 API or --enable-kueue=false.
	Kueue bool
	// ResourcePoolEnabled mirrors --enable-resourcepool-controller.
	ResourcePoolEnabled bool
	// Harbor optionally provisions workspace Harbor projects and dual-slot pull/push robot Secrets.
	Harbor *harbor.Client
	// PlatformClientSA optionally names the legacy static platform ServiceAccount
	// merged into workspace-platform-managers inside each managed Workspace namespace.
	PlatformClientSA        string
	PlatformClientNamespace string
	// AccountsNamespace holds Tier 2 per-Workspace tenant ServiceAccounts.
	AccountsNamespace string
	// ManagersNamespace holds Tier 1 global platform/workspace manager ServiceAccounts.
	ManagersNamespace string
	// MaxConcurrentReconciles optionally overrides worker concurrency.
	MaxConcurrentReconciles int
	// Now overrides time.Now in tests.
	Now func() time.Time
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces/finalizers,verbs=update
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespacenetworks;namespacequotas;namespacequeues,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=namespaces;secrets;configmaps,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=rolebindings,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=clusterroles,resourceNames=workspace-admin,verbs=bind
// +kubebuilder:rbac:groups="",resources=pods;persistentvolumeclaims,verbs=get;list;watch
// +kubebuilder:rbac:groups=apps,resources=deployments;replicasets;statefulsets,verbs=get
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get
// +kubebuilder:rbac:groups=jobset.x-k8s.io,resources=jobsets,verbs=get
// +kubebuilder:rbac:groups=leaderworkerset.x-k8s.io,resources=leaderworkersets,verbs=get
// +kubebuilder:rbac:groups=kubeflow.org,resources=mpijobs;pytorchjobs;tfjobs;paddlejobs;xgboostjobs;jaxjobs,verbs=get
// +kubebuilder:rbac:groups=trainer.kubeflow.org,resources=trainjobs,verbs=get
// +kubebuilder:rbac:groups=ray.io,resources=rayclusters;rayjobs,verbs=get

type poolAccessError struct {
	reason string
	msg    string
}

func (e *poolAccessError) Error() string { return e.msg }

func (r *WorkspaceReconciler) restMapper() meta.RESTMapper {
	if r.RESTMapper != nil {
		return r.RESTMapper
	}
	if r.Client != nil {
		return r.Client.RESTMapper()
	}
	return nil
}

func (r *WorkspaceReconciler) apiReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *WorkspaceReconciler) accountsNamespace() string {
	if ns := strings.TrimSpace(r.AccountsNamespace); ns != "" {
		return ns
	}
	return naming.AccountsNamespace
}

func (r *WorkspaceReconciler) managersNamespace() string {
	if ns := strings.TrimSpace(r.ManagersNamespace); ns != "" {
		return ns
	}
	return naming.ManagersNamespace
}

func (r *WorkspaceReconciler) platformNamespace() string {
	if r.Config != nil && strings.TrimSpace(r.Config.Namespace) != "" {
		return strings.TrimSpace(r.Config.Namespace)
	}
	return platform.Namespace()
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
			return ctrl.Result{RequeueAfter: time.Second}, err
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
	allChildrenReady, requeueAfter, err := r.reconcileWorkspace(ctx, ws, cfg, ns)
	if err != nil {
		metrics.ObserveWorkspace(ws.Name, false, nil)
		return r.handleReconcileError(ctx, ws, orig, err)
	}
	if allChildrenReady {
		setCondition(ws, v1.ConditionReady, metav1.ConditionTrue, phaseReady, "")
		if ws.Spec.Suspend {
			ws.Status.Phase = phaseSuspended
		} else {
			ws.Status.Phase = phaseRunning
		}
		if !meta.IsStatusConditionTrue(orig.Status.Conditions, v1.ConditionReady) {
			log.Info("Reconciled Workspace", "namespace", ns)
		}
	} else {
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, "ChildrenReconciling",
			"waiting for owned NamespaceNetwork, NamespaceQuota, and NamespaceQueue controllers")
		ws.Status.Phase = phasePending
	}
	return ctrl.Result{RequeueAfter: requeueAfter}, patchStatusIfChanged(ctx, r, ws, orig, &ws.Status, &orig.Status)
}

func (r *WorkspaceReconciler) handleReconcileError(
	ctx context.Context, ws, orig *v1.Workspace, err error,
) (ctrl.Result, error) {
	ws.Status.Phase = "Failed"
	if _, ok := errors.AsType[*namespaceConflictError](err); ok {
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, "NamespaceConflict", err.Error())
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, ws, orig, &ws.Status, &orig.Status)
	}
	if pae, ok := errors.AsType[*poolAccessError](err); ok {
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, pae.reason, pae.Error())
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, ws, orig, &ws.Status, &orig.Status)
	}
	if cce, ok := errors.AsType[*childConflictError](err); ok {
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, reasonChildConflict, cce.Error())
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, ws, orig, &ws.Status, &orig.Status)
	}
	setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, "ReconcileError", err.Error())
	_ = patchStatusIfChanged(ctx, r, ws, orig, &ws.Status, &orig.Status)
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

type childConflictError struct{ msg string }

func (e *childConflictError) Error() string { return e.msg }

func (r *WorkspaceReconciler) prepareChildAnnotations(
	ctx context.Context,
	ws *v1.Workspace,
	ns string,
	adopted bool,
	kind string,
	probe client.Object,
) (map[string]string, error) {
	err := r.Get(ctx, types.NamespacedName{Name: ns}, probe)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	ctrlRef := metav1.GetControllerOf(probe)
	if ctrlRef != nil && (ctrlRef.Kind != naming.OwnerKindWorkspace || ctrlRef.Name != ws.Name) {
		return nil, &childConflictError{
			msg: fmt.Sprintf("%s %s is already controlled by %s/%s", kind, ns, ctrlRef.Kind, ctrlRef.Name),
		}
	}
	if ctrlRef == nil {
		if !adopted {
			return nil, &childConflictError{
				msg: fmt.Sprintf("standalone %s %s already exists; set adoptExistingNamespace=true or delete it first", kind, ns),
			}
		}
		return map[string]string{naming.AnnotationPreExistingChild: valueTrue}, nil
	}
	if probe.GetAnnotations()[naming.AnnotationPreExistingChild] == valueTrue {
		return map[string]string{naming.AnnotationPreExistingChild: valueTrue}, nil
	}
	return nil, nil
}

func workspaceLabels(ws *v1.Workspace) map[string]string {
	return map[string]string{naming.LabelManagedBy: naming.ManagedBy, naming.LabelWorkspace: ws.Name}
}

func workspaceOwnerRef(ws *v1.Workspace) metav1.OwnerReference {
	t := true
	return metav1.OwnerReference{
		APIVersion:         v1.GroupVersion.String(),
		Kind:               naming.OwnerKindWorkspace,
		Name:               ws.Name,
		UID:                ws.UID,
		Controller:         &t,
		BlockOwnerDeletion: &t,
	}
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
) (bool, time.Duration, error) {
	adopted, err := r.ensureNamespaceWithAdopted(ctx, ws, cfg, ns)
	if err != nil {
		setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "CreateFailed", err.Error())
		return false, 0, err
	}
	if !adopted {
		if err := r.ensureDefaultServiceAccount(ctx, ns); err != nil {
			setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "ServiceAccountFailed", err.Error())
			return false, 0, err
		}
	}
	if err := r.ensureJuiceFSMaskConfigMap(ctx, ws, ns); err != nil {
		setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "MaskConfigMapFailed", err.Error())
		return false, 0, err
	}
	if err := r.ensurePlatformClientRoleBinding(ctx, ws, ns); err != nil {
		setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "RoleBindingFailed", err.Error())
		return false, 0, err
	}
	setCondition(ws, v1.ConditionNamespace, metav1.ConditionTrue, "Provisioned", "namespace "+ns+" is ready")

	quotaReady, err := r.reconcileChildQuota(ctx, ws, ns, adopted)
	if err != nil {
		reason := "ApplyFailed"
		if _, ok := errors.AsType[*childConflictError](err); ok {
			reason = reasonChildConflict
		}
		setCondition(ws, v1.ConditionQuota, metav1.ConditionFalse, reason, err.Error())
		return false, 0, err
	}

	netReady, err := r.reconcileChildNetwork(ctx, ws, ns, adopted)
	if err != nil {
		reason := "ApplyFailed"
		if _, ok := errors.AsType[*childConflictError](err); ok {
			reason = reasonChildConflict
		}
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionFalse, reason, err.Error())
		return false, 0, err
	}

	queueReady, guaranteedByFamily, err := r.reconcileChildQueue(ctx, ws, ns, adopted)
	if err != nil {
		reason := "QueueFailed"
		if _, ok := errors.AsType[*childConflictError](err); ok {
			reason = reasonChildConflict
		}
		setCondition(ws, v1.ConditionQueues, metav1.ConditionFalse, reason, err.Error())
		return false, 0, err
	}

	obsSt, obsPending, err := projectObservabilityStatus(ctx, r.apiReader(), cfg, ns)
	if err != nil {
		return false, 0, err
	}
	ws.Status.Observability = obsSt

	// Registry runs last so a Harbor outage never blocks queue projection.
	requeueAfter, err := r.reconcileRegistry(ctx, ws, ns)
	if err != nil {
		return false, 0, err
	}
	if obsPending && (requeueAfter == 0 || requeueAfter > 2*time.Second) {
		requeueAfter = 2 * time.Second
	}

	allReady := quotaReady && netReady && queueReady
	metrics.ObserveWorkspace(ws.Name, allReady, guaranteedByFamily)
	return allReady, requeueAfter, nil
}

func (r *WorkspaceReconciler) reconcileChildQuota(
	ctx context.Context, ws *v1.Workspace, ns string, adopted bool,
) (bool, error) {
	anns, err := r.prepareChildAnnotations(ctx, ws, ns, adopted, naming.OwnerKindNamespaceQuota, &v1.NamespaceQuota{})
	if err != nil {
		return false, err
	}
	desired := &v1.NamespaceQuota{
		TypeMeta: metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: naming.OwnerKindNamespaceQuota},
		ObjectMeta: metav1.ObjectMeta{
			Name:            ns,
			Labels:          workspaceLabels(ws),
			Annotations:     anns,
			OwnerReferences: []metav1.OwnerReference{workspaceOwnerRef(ws)},
		},
		Spec: v1.NamespaceQuotaSpec{
			Suspend:               ws.Spec.Suspend,
			StoragePools:          ws.Spec.StoragePools,
			ApplyPlatformDefaults: !adopted,
			Quota:                 ws.Spec.Quota,
		},
	}
	if err := apply(ctx, r.Client, desired); err != nil {
		return false, fmt.Errorf("apply NamespaceQuota %s: %w", ns, err)
	}

	live := &v1.NamespaceQuota{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, live); err != nil {
		return false, err
	}
	cond := meta.FindStatusCondition(live.Status.Conditions, v1.ConditionReady)
	if live.Status.ObservedGeneration != live.Generation || cond == nil {
		setCondition(ws, v1.ConditionQuota, metav1.ConditionFalse, "Reconciling", "waiting for NamespaceQuota to reconcile")
		return false, nil
	}
	setCondition(ws, v1.ConditionQuota, cond.Status, cond.Reason, cond.Message)
	if cond.Status != metav1.ConditionTrue {
		return false, nil
	}
	// Zero-window cutover from pre-0.22.0 Workspace-owned ResourceQuota.
	if err := client.IgnoreNotFound(r.Delete(ctx, &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: naming.ResourceQuotaName, Namespace: ns},
	})); err != nil {
		return false, fmt.Errorf("delete legacy ResourceQuota %s/%s: %w", ns, naming.ResourceQuotaName, err)
	}
	return true, nil
}

func (r *WorkspaceReconciler) reconcileChildNetwork(
	ctx context.Context, ws *v1.Workspace, ns string, adopted bool,
) (bool, error) {
	anns, err := r.prepareChildAnnotations(ctx, ws, ns, adopted, naming.OwnerKindNamespaceNetwork, &v1.NamespaceNetwork{})
	if err != nil {
		return false, err
	}
	desired := &v1.NamespaceNetwork{
		TypeMeta: metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: naming.OwnerKindNamespaceNetwork},
		ObjectMeta: metav1.ObjectMeta{
			Name:            ns,
			Labels:          workspaceLabels(ws),
			Annotations:     anns,
			OwnerReferences: []metav1.OwnerReference{workspaceOwnerRef(ws)},
		},
		Spec: v1.NamespaceNetworkSpec{
			WorkspaceNetworkSpec: ws.Spec.Network,
		},
	}
	if err := apply(ctx, r.Client, desired); err != nil {
		return false, fmt.Errorf("apply NamespaceNetwork %s: %w", ns, err)
	}

	live := &v1.NamespaceNetwork{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, live); err != nil {
		return false, err
	}
	cond := meta.FindStatusCondition(live.Status.Conditions, v1.ConditionReady)
	if live.Status.ObservedGeneration != live.Generation || cond == nil {
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionFalse, "Reconciling", "waiting for NamespaceNetwork to reconcile")
		return false, nil
	}
	setCondition(ws, v1.ConditionNetwork, cond.Status, cond.Reason, cond.Message)
	if cond.Status != metav1.ConditionTrue {
		return false, nil
	}
	// Zero-window cutover from pre-0.22.0 Workspace-owned NetworkPolicy / CiliumNetworkPolicy.
	if err := r.deleteLegacyNetworkPolicies(ctx, ns); err != nil {
		return false, err
	}
	return true, nil
}

func (r *WorkspaceReconciler) reconcileChildQueue(
	ctx context.Context, ws *v1.Workspace, ns string, adopted bool,
) (bool, map[string]int32, error) {
	spec := v1.NamespaceQueueSpec{
		Suspend:       ws.Spec.Suspend,
		ResourcePools: ws.Spec.ResourcePools,
	}
	guaranteedByFamily := map[string]int32{}
	if ws.Spec.Compute != nil {
		spec.DefaultQueue = ws.Spec.Compute.DefaultQueue
		spec.DefaultInstanceType = ws.Spec.Compute.DefaultInstanceType
		spec.OnDemandEnabled = ws.Spec.Compute.OnDemandEnabled
		spec.Guarantees = ws.Spec.Compute.Guarantees
		spec.Spot = ws.Spec.Compute.Spot
		for _, cq := range ws.Spec.Compute.Guarantees {
			fam := naming.HardwareFamilyKey(cq.GPUModel, cq.RDMA)
			guaranteedByFamily[fam] += cq.GuaranteedGPUs
		}
	}
	anns, err := r.prepareChildAnnotations(ctx, ws, ns, adopted, naming.OwnerKindNamespaceQueue, &v1.NamespaceQueue{})
	if err != nil {
		return false, guaranteedByFamily, err
	}
	desired := &v1.NamespaceQueue{
		TypeMeta: metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: naming.OwnerKindNamespaceQueue},
		ObjectMeta: metav1.ObjectMeta{
			Name:            ns,
			Labels:          workspaceLabels(ws),
			Annotations:     anns,
			OwnerReferences: []metav1.OwnerReference{workspaceOwnerRef(ws)},
		},
		Spec: spec,
	}
	if err := apply(ctx, r.Client, desired); err != nil {
		return false, guaranteedByFamily, fmt.Errorf("apply NamespaceQueue %s: %w", ns, err)
	}

	live := &v1.NamespaceQueue{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, live); err != nil {
		return false, guaranteedByFamily, err
	}

	ws.Status.ClusterQueue = live.Status.ClusterQueue
	ws.Status.LocalQueue = live.Status.LocalQueue
	ws.Status.Queues = live.Status.Queues
	if len(live.Status.AllocatedGPUs) > 0 {
		ws.Status.AllocatedGPUs = live.Status.AllocatedGPUs
	} else {
		ws.Status.AllocatedGPUs = nil
	}

	readyCond := meta.FindStatusCondition(live.Status.Conditions, v1.ConditionReady)
	queueCond := meta.FindStatusCondition(live.Status.Conditions, v1.ConditionQueues)
	if live.Status.ObservedGeneration != live.Generation || readyCond == nil {
		setCondition(ws, v1.ConditionQueues, metav1.ConditionFalse, "Reconciling", "waiting for NamespaceQueue to reconcile")
		return false, guaranteedByFamily, nil
	}
	if queueCond != nil {
		setCondition(ws, v1.ConditionQueues, queueCond.Status, queueCond.Reason, queueCond.Message)
	} else {
		setCondition(ws, v1.ConditionQueues, readyCond.Status, readyCond.Reason, readyCond.Message)
	}
	if readyCond.Status != metav1.ConditionTrue {
		switch readyCond.Reason {
		case reasonPoolNotFound, reasonResourcePoolOff, reasonNoQueuesEnabled:
			return false, guaranteedByFamily, &poolAccessError{reason: readyCond.Reason, msg: readyCond.Message}
		}
		return false, guaranteedByFamily, nil
	}
	return true, guaranteedByFamily, nil
}

func (r *WorkspaceReconciler) deleteLegacyNetworkPolicies(ctx context.Context, ns string) error {
	if err := client.IgnoreNotFound(r.Delete(ctx, &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: naming.NetworkPolicyName, Namespace: ns},
	})); err != nil {
		return fmt.Errorf("delete legacy NetworkPolicy %s/%s: %w", ns, naming.NetworkPolicyName, err)
	}
	if kf.CiliumInstalled(r.restMapper()) {
		if err := deleteCiliumPolicyNamed(ctx, r.Client, ns, naming.CiliumNetworkPolicyName); err != nil {
			return fmt.Errorf("delete legacy CiliumNetworkPolicy %s/%s: %w", ns, naming.CiliumNetworkPolicyName, err)
		}
	}
	return nil
}

// observabilityStatus derives the workspace monitoring endpoints from the
// platform config; nil when the platform publishes none.
func observabilityStatus(cfg *platform.Config, ns string) *v1.WorkspaceObservabilityStatus {
	o := cfg.Observability
	if o.MetricsGatewayURL == "" && o.GrafanaURL == "" {
		return nil
	}
	st := &v1.WorkspaceObservabilityStatus{GrafanaURL: o.GrafanaURL}
	if o.MetricsGatewayURL != "" {
		st.MetricsURL = o.MetricsGatewayURL + "/ns/" + url.PathEscape(ns) + "/prometheus"
	}
	return st
}

func trashRetentionValue(ws *v1.Workspace, cfg *platform.Config) string {
	if ws.Spec.TrashRetention != nil && ws.Spec.TrashRetention.Duration > 0 {
		return ws.Spec.TrashRetention.Duration.String()
	}
	return cfg.Storage.DefaultTrashRetention
}

func effectiveInstanceTypePolicy(ws *v1.Workspace, cfg *platform.Config) v1.InstanceTypePolicy {
	if ws != nil && ws.Spec.Compute != nil && ws.Spec.Compute.InstanceTypePolicy != "" {
		return ws.Spec.Compute.InstanceTypePolicy
	}
	if cfg != nil && cfg.InstanceTypes.DefaultPolicy == string(v1.InstanceTypePolicyOptional) {
		return v1.InstanceTypePolicyOptional
	}
	return v1.InstanceTypePolicyStrict
}

func (r *WorkspaceReconciler) ensureNamespaceWithAdopted(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string,
) (bool, error) {
	if isReservedOrSystemNamespace(ns, r.platformNamespace(), r.accountsNamespace(), r.managersNamespace(), cfg) {
		return false, &namespaceConflictError{ns: ns}
	}
	cur := &corev1.Namespace{}
	err := r.apiReader().Get(ctx, types.NamespacedName{Name: ns}, cur)
	var adopted bool
	switch {
	case err == nil:
		owner := cur.Labels[naming.LabelWorkspace]
		switch {
		case owner == ws.Name:
			adopted = cur.Annotations[naming.AnnotationAdopted] == valueTrue
		case owner == "" && ws.Spec.AdoptExistingNamespace:
			adopted = true
		default:
			return false, &namespaceConflictError{ns: ns}
		}
	case apierrors.IsNotFound(err):
		adopted = false
	default:
		return false, err
	}

	labels := workspaceLabels(ws)
	instanceTypePolicy := effectiveInstanceTypePolicy(ws, cfg)
	if adopted && (ws.Spec.Compute == nil || ws.Spec.Compute.InstanceTypePolicy == "") {
		// An adopted Namespace already runs third-party workloads. security-policy=enforce
		// treats a missing instance-type-policy as Strict, which would reject every Pod that
		// does not declare an InstanceType, so adoption defaults to Optional unless the
		// Workspace explicitly asks for Strict.
		instanceTypePolicy = v1.InstanceTypePolicyOptional
	}
	labels[naming.LabelInstanceTypePolicy] = string(instanceTypePolicy)
	if ws.Spec.Network.IsolateCrossWorkspace == nil || *ws.Spec.Network.IsolateCrossWorkspace {
		labels[naming.LabelNetworkIsolated] = valueTrue
	}
	labels[naming.LabelWebhookMutate] = valueTrue
	labels[naming.LabelSecurityPolicy] = naming.SecurityPolicyEnforce
	if r.Kueue {
		labels[naming.LabelKueueManaged] = valueTrue
	}
	if (cfg.Observability.MetricsGatewayURL != "" || cfg.Observability.GrafanaURL != "") && !ws.Spec.Suspend {
		labels[naming.LabelObservabilityEnabled] = valueTrue
	}
	if !adopted {
		if cfg.PodSecurity.Enforce != "" {
			labels["pod-security.kubernetes.io/enforce"] = cfg.PodSecurity.Enforce
		}
		if cfg.PodSecurity.Audit != "" {
			labels["pod-security.kubernetes.io/audit"] = cfg.PodSecurity.Audit
		}
		if cfg.PodSecurity.Warn != "" {
			labels["pod-security.kubernetes.io/warn"] = cfg.PodSecurity.Warn
		}
	}
	annotations := map[string]string{naming.AnnotationTrashRetention: trashRetentionValue(ws, cfg)}
	if adopted {
		annotations[naming.AnnotationAdopted] = valueTrue
	}
	return adopted, apply(ctx, r.Client, &corev1.Namespace{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
		ObjectMeta: metav1.ObjectMeta{
			Name:        ns,
			Labels:      labels,
			Annotations: annotations,
		},
	})
}

// ensureDefaultServiceAccount disables automountServiceAccountToken on the
// workspace namespace's default ServiceAccount so tenant workloads do not
// receive an unnecessary Kubernetes API token by default.
func (r *WorkspaceReconciler) ensureDefaultServiceAccount(ctx context.Context, ns string) error {
	automount := false
	return apply(ctx, r.Client, &corev1.ServiceAccount{
		TypeMeta:                     metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceAccount"},
		ObjectMeta:                   metav1.ObjectMeta{Name: "default", Namespace: ns},
		AutomountServiceAccountToken: &automount,
	})
}

// ensureJuiceFSMaskConfigMap provisions an immutable empty-file ConfigMap used
// by PodMutator to mask JuiceFS virtual .config files inside tenant containers.
func (r *WorkspaceReconciler) ensureJuiceFSMaskConfigMap(ctx context.Context, ws *v1.Workspace, ns string) error {
	immutable := true
	return apply(ctx, r.Client, &corev1.ConfigMap{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.JuiceFSMaskConfigMapName,
			Namespace: ns,
			Labels:    workspaceLabels(ws),
		},
		Immutable: &immutable,
		Data:      map[string]string{"empty": ""},
	})
}

func (r *WorkspaceReconciler) ensurePlatformClientRoleBinding(ctx context.Context, ws *v1.Workspace, ns string) error {
	// Pre-0.18 releases bound the static platform client via "<sa>-admin"; that
	// binding is now merged into workspace-platform-managers, so drop the legacy
	// copy on upgrade or it would keep granting workspace-admin after suspend.
	if legacy := strings.TrimSpace(r.PlatformClientSA); legacy != "" {
		legacyRB := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: legacy + "-admin", Namespace: ns}}
		if err := r.Delete(ctx, legacyRB); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	subjects, err := r.activePlatformSubjects(ctx)
	if err != nil {
		return err
	}
	if len(subjects) == 0 {
		rb := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{
			Name:      naming.PlatformManagersRoleBindingName,
			Namespace: ns,
		}}
		return client.IgnoreNotFound(r.Delete(ctx, rb))
	}
	return apply(ctx, r.Client, &rbacv1.RoleBinding{
		TypeMeta: metav1.TypeMeta{APIVersion: rbacAPIVersion, Kind: "RoleBinding"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.PlatformManagersRoleBindingName,
			Namespace: ns,
			Labels:    workspaceLabels(ws),
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: "rbac.authorization.k8s.io",
			Kind:     "ClusterRole",
			Name:     naming.ClusterRoleWorkspaceAdmin,
		},
		Subjects: subjects,
	})
}

func (r *WorkspaceReconciler) activePlatformSubjects(ctx context.Context) ([]rbacv1.Subject, error) {
	managersNS := r.managersNamespace()
	saList := &corev1.ServiceAccountList{}
	if err := r.List(ctx, saList,
		client.InNamespace(managersNS),
		client.MatchingFields{IndexIdentityTier: naming.IdentityTierPlatform},
	); err != nil {
		if !isMissingIndexError(err) {
			if !apierrors.IsNotFound(err) {
				return nil, err
			}
		} else if lErr := r.apiReader().List(ctx, saList,
			client.InNamespace(managersNS),
			client.MatchingLabels{
				naming.LabelManagedBy:    naming.ManagedBy,
				naming.LabelIdentityTier: naming.IdentityTierPlatform,
			},
		); lErr != nil && !apierrors.IsNotFound(lErr) {
			return nil, lErr
		}
	}

	subjects := make([]rbacv1.Subject, 0, len(saList.Items)+1)
	for i := range saList.Items {
		sa := &saList.Items[i]
		if sa.Labels[naming.LabelManagedBy] != naming.ManagedBy ||
			sa.Labels[naming.LabelIdentityTier] != naming.IdentityTierPlatform ||
			!sa.DeletionTimestamp.IsZero() ||
			sa.Annotations[naming.AnnotationSuspended] == valueTrue {
			continue
		}
		subjects = append(subjects, rbacv1.Subject{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      sa.Name,
			Namespace: managersNS,
		})
	}

	if legacyName := strings.TrimSpace(r.PlatformClientSA); legacyName != "" {
		legacyNS := strings.TrimSpace(r.PlatformClientNamespace)
		if legacyNS == "" {
			legacyNS = r.platformNamespace()
		}
		legacySA := &corev1.ServiceAccount{}
		err := r.apiReader().Get(ctx, types.NamespacedName{Namespace: legacyNS, Name: legacyName}, legacySA)
		if err == nil && legacySA.DeletionTimestamp.IsZero() &&
			legacySA.Annotations[naming.AnnotationSuspended] != valueTrue {
			subjects = append(subjects, rbacv1.Subject{
				Kind:      rbacv1.ServiceAccountKind,
				Name:      legacyName,
				Namespace: legacyNS,
			})
		} else if err != nil && !apierrors.IsNotFound(err) {
			return nil, err
		}
	}

	slices.SortFunc(subjects, func(a, b rbacv1.Subject) int {
		if c := strings.Compare(a.Namespace, b.Namespace); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	subjects = slices.CompactFunc(subjects, func(a, b rbacv1.Subject) bool {
		return a.Kind == b.Kind && a.Namespace == b.Namespace && a.Name == b.Name
	})
	return subjects, nil
}

func (r *WorkspaceReconciler) deleteOwnedChild(ctx context.Context, wsName string, obj client.Object, detachPreExisting bool) (bool, error) {
	err := r.Get(ctx, types.NamespacedName{Name: obj.GetName()}, obj)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if !ownedByWorkspace(obj, wsName) {
		return true, nil
	}
	if obj.GetAnnotations()[naming.AnnotationPreExistingChild] == valueTrue {
		if !detachPreExisting {
			return true, nil
		}
		orig := obj.DeepCopyObject().(client.Object)
		var kept []metav1.OwnerReference
		for _, ref := range obj.GetOwnerReferences() {
			if ref.Kind == naming.OwnerKindWorkspace && ref.Name == wsName {
				continue
			}
			kept = append(kept, ref)
		}
		obj.SetOwnerReferences(kept)
		if lbls := obj.GetLabels(); lbls != nil {
			delete(lbls, naming.LabelWorkspace)
			obj.SetLabels(lbls)
		}
		if anns := obj.GetAnnotations(); anns != nil {
			delete(anns, naming.AnnotationPreExistingChild)
			obj.SetAnnotations(anns)
		}
		if err := client.IgnoreNotFound(r.Patch(ctx, obj, client.MergeFrom(orig))); err != nil {
			return false, err
		}
		return true, nil
	}
	if obj.GetDeletionTimestamp().IsZero() {
		if delErr := r.Delete(ctx, obj); delErr != nil && !apierrors.IsNotFound(delErr) {
			return false, delErr
		}
	}
	return false, nil
}

func (r *WorkspaceReconciler) finalize(ctx context.Context, ws *v1.Workspace, ns string) (bool, error) {
	log := logf.FromContext(ctx)

	newChildren := func() []client.Object {
		return []client.Object{
			&v1.NamespaceQueue{ObjectMeta: metav1.ObjectMeta{Name: ns}},
			&v1.NamespaceQuota{ObjectMeta: metav1.ObjectMeta{Name: ns}},
			&v1.NamespaceNetwork{ObjectMeta: metav1.ObjectMeta{Name: ns}},
		}
	}
	// First delete Workspace-created child CRs and wait for their finalizers, keeping
	// any pre-existing adopted child CRs owned until LabelWorkspace is cleared below.
	allGone := true
	for _, child := range newChildren() {
		gone, err := r.deleteOwnedChild(ctx, ws.Name, child, false)
		if err != nil {
			return false, err
		}
		if !gone {
			allGone = false
		}
	}
	if !allGone {
		return false, nil
	}

	cur := &corev1.Namespace{}
	nsErr := r.apiReader().Get(ctx, types.NamespacedName{Name: ns}, cur)
	if nsErr != nil && !apierrors.IsNotFound(nsErr) {
		return false, nsErr
	}
	nsOwned := nsErr == nil && cur.Labels[naming.LabelWorkspace] == ws.Name
	adopted := nsOwned && cur.Annotations[naming.AnnotationAdopted] == valueTrue

	if nsOwned {
		if err := client.IgnoreNotFound(r.Delete(ctx, &corev1.ResourceQuota{
			ObjectMeta: metav1.ObjectMeta{Name: naming.ResourceQuotaName, Namespace: ns},
		})); err != nil {
			return false, err
		}
		if err := r.deleteLegacyNetworkPolicies(ctx, ns); err != nil {
			return false, err
		}
	}

	if err := r.finalizeRegistryWithOptions(ctx, ws, ns, adopted); err != nil {
		return false, err
	}
	if err := r.finalizeIdentity(ctx, ws, ns); err != nil {
		return false, err
	}
	if adopted {
		if err := r.cleanupAdoptedNamespace(ctx, cur); err != nil {
			return false, err
		}
		for _, child := range newChildren() {
			if _, err := r.deleteOwnedChild(ctx, ws.Name, child, true); err != nil {
				return false, err
			}
		}
		log.Info("Cleaned up adopted Workspace Namespace without deleting it", "namespace", ns)
		return true, nil
	}
	for _, child := range newChildren() {
		if _, err := r.deleteOwnedChild(ctx, ws.Name, child, true); err != nil {
			return false, err
		}
	}
	if ws.Spec.DeletionPolicy != v1.DeletionDelete {
		return true, nil
	}
	if apierrors.IsNotFound(nsErr) || !nsOwned {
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

func (r *WorkspaceReconciler) cleanupAdoptedNamespace(ctx context.Context, cur *corev1.Namespace) error {
	// Strip only Workspace-managed labels and annotations while preserving the Namespace itself.
	orig := cur.DeepCopy()
	for _, k := range []string{
		naming.LabelManagedBy,
		naming.LabelWorkspace,
		naming.LabelInstanceTypePolicy,
		naming.LabelNetworkIsolated,
		naming.LabelWebhookMutate,
		naming.LabelSecurityPolicy,
		naming.LabelKueueManaged,
		naming.LabelDefaultQueue,
		naming.LabelDefaultInstanceType,
	} {
		delete(cur.Labels, k)
	}
	for _, k := range []string{
		naming.AnnotationTrashRetention,
		naming.AnnotationAdopted,
	} {
		delete(cur.Annotations, k)
	}
	return client.IgnoreNotFound(r.Patch(ctx, cur, client.MergeFrom(orig)))
}

// finalizeIdentity deletes all tenant ServiceAccounts scoped to ws in accountsNamespace
// and removes Workspace-owned RoleBindings from ns (when ns is genuinely owned by ws)
// so both Delete and Retain deletion policies immediately revoke external access.
func (r *WorkspaceReconciler) finalizeIdentity(ctx context.Context, ws *v1.Workspace, ns string) error {
	reader := r.apiReader()
	accountsNS := r.accountsNamespace()

	saList := &corev1.ServiceAccountList{}
	if err := reader.List(ctx, saList,
		client.InNamespace(accountsNS),
		client.MatchingLabels{naming.LabelWorkspace: ws.Name},
	); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	// The accounts-cleaner Role ships only with the Helm chart; when it is absent the
	// RoleBinding cleanup below still cuts access, so a Forbidden SA delete must
	// not wedge Workspace deletion behind the finalizer.
	deleteSA := func(sa *corev1.ServiceAccount) error {
		err := r.Delete(ctx, sa)
		switch {
		case err == nil, apierrors.IsNotFound(err):
			return nil
		case apierrors.IsForbidden(err):
			logf.FromContext(ctx).Info("Skipping tenant ServiceAccount cleanup without delete permission",
				"serviceAccount", client.ObjectKeyFromObject(sa).String(), "workspace", ws.Name)
			return nil
		default:
			return err
		}
	}
	for i := range saList.Items {
		if err := deleteSA(&saList.Items[i]); err != nil {
			return err
		}
	}
	// Clean up legacy unlabelled tenant-<ws> ServiceAccount if it belongs to this workspace.
	legacySAName := naming.LegacyTenantServiceAccountName(ws.Name)
	legacySA := &corev1.ServiceAccount{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: accountsNS, Name: legacySAName}, legacySA); err == nil {
		if owner := legacySA.Labels[naming.LabelWorkspace]; owner == "" || owner == ws.Name {
			if delErr := deleteSA(legacySA); delErr != nil {
				return delErr
			}
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}

	// Never touch RoleBindings inside reserved namespaces or namespaces not owned by ws.
	if naming.IsReservedNamespace(ns, r.platformNamespace(), accountsNS, r.managersNamespace()) {
		return nil
	}
	curNS := &corev1.Namespace{}
	if err := reader.Get(ctx, types.NamespacedName{Name: ns}, curNS); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if curNS.Labels[naming.LabelWorkspace] != ws.Name {
		return nil
	}

	knownRBs := []string{
		naming.PlatformManagersRoleBindingName,
		naming.LegacyTenantRoleBindingName(ws.Name),
	}
	if legacySA := strings.TrimSpace(r.PlatformClientSA); legacySA != "" {
		knownRBs = append(knownRBs, legacySA+"-admin")
	}
	for _, rbName := range knownRBs {
		rb := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: rbName, Namespace: ns}}
		if err := r.Delete(ctx, rb); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}

	rbList := &rbacv1.RoleBindingList{}
	if err := reader.List(ctx, rbList,
		client.InNamespace(ns),
		client.MatchingLabels{naming.LabelWorkspace: ws.Name},
	); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	for i := range rbList.Items {
		if err := r.Delete(ctx, &rbList.Items[i]); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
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
	managed := builder.WithPredicates(namespaceRelevantPredicate, predicate.NewPredicateFuncs(func(o client.Object) bool {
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

	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.Workspace{}, builder.WithPredicates(specOrDeletionPredicate)).
		Owns(&v1.NamespaceNetwork{}).
		Owns(&v1.NamespaceQuota{}).
		Owns(&v1.NamespaceQueue{}).
		Watches(&corev1.Namespace{}, byWorkspaceLabel, managed).
		Watches(&corev1.ServiceAccount{}, allWorkspaces, builder.WithPredicates(platformSAPredicate(r.managersNamespace()))).
		Watches(&corev1.ConfigMap{}, platformConfigChanged, builder.WithPredicates(predicate.NewPredicateFuncs(func(o client.Object) bool {
			return o.GetNamespace() == r.Config.Namespace && o.GetName() == platform.ConfigMapName
		}))).
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("workspace").
		Complete(r)
}

func isPlatformManagerSA(obj client.Object, managersNS string) bool {
	if obj == nil || obj.GetNamespace() != managersNS {
		return false
	}
	lbls := obj.GetLabels()
	return lbls[naming.LabelManagedBy] == naming.ManagedBy &&
		lbls[naming.LabelIdentityTier] == naming.IdentityTierPlatform
}

func platformSAPredicate(managersNS string) predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return isPlatformManagerSA(e.Object, managersNS)
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			return isPlatformManagerSA(e.Object, managersNS)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldMatch := isPlatformManagerSA(e.ObjectOld, managersNS)
			newMatch := isPlatformManagerSA(e.ObjectNew, managersNS)
			if !oldMatch && !newMatch {
				return false
			}
			if oldMatch != newMatch {
				return true
			}
			oldSuspended := e.ObjectOld.GetAnnotations()[naming.AnnotationSuspended] == valueTrue
			newSuspended := e.ObjectNew.GetAnnotations()[naming.AnnotationSuspended] == valueTrue
			oldDeleting := !e.ObjectOld.GetDeletionTimestamp().IsZero()
			newDeleting := !e.ObjectNew.GetDeletionTimestamp().IsZero()
			return oldSuspended != newSuspended || oldDeleting != newDeleting
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// storageClassAddedOrRemoved passes StorageClass create/delete events only; the
// storagePools allowlist depends on which classes exist, not on their contents.
var storageClassAddedOrRemoved = predicate.Funcs{
	UpdateFunc: func(event.UpdateEvent) bool { return false },
}

func statusPatch(orig client.Object) client.Patch {
	return client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})
}
