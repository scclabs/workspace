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
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
	"github.com/scclabs/workspace/pkg/registry"
	"github.com/scclabs/workspace/pkg/template"
)

const (
	fieldOwner                       = client.FieldOwner("workspace")
	annotationSharedAttachPullSecret = "workspace.scclabs.dev/attach-image-pull-secret"
	keyMatchLabels                   = "matchLabels"
	keyToEndpoints                   = "toEndpoints"
	keyToEntities                    = "toEntities"
	keyToPorts                       = "toPorts"
	keyToCIDR                        = "toCIDR"
	keyToCIDRSet                     = "toCIDRSet"
	keyPorts                         = "ports"
	keyPort                          = "port"
	keyEndPort                       = "endPort"
	keyProtocol                      = "protocol"
	keyGroup                         = "group"
	keyKind                          = "kind"
	keyNamespace                     = "namespace"
	protoTCP                         = "TCP"
	entityHost                       = "host"
	entityCluster                    = "cluster"
	entityKubeAPIServer              = "kube-apiserver"
	valueTrue                        = "true"
	phaseRunning                     = "Running"
	phaseSuspended                   = "Suspended"
	gatewayDedicatedMode             = "Dedicated"
	kindRoleBinding                  = "RoleBinding"

	reasonGracePeriod      = "GracePeriod"
	reasonRetentionExpired = "RetentionExpired"
	reasonTemplateNotFound = "TemplateNotFound"
	reasonTemplateApplied  = "TemplateApplied"
	reasonStorageDisabled  = "StorageControllerDisabled"
)

type workspaceSyncState struct {
	synced     bool
	needsFull  bool
	statusOnly bool
	configGen  uint64
	suspended  bool
	frozen     bool
	generation int64
}

// WorkspaceReconciler is a composite controller: it manages the Workspace
// Namespace lifecycle, security baseline, platform manager RoleBinding,
// shared platform ConfigMaps/Secrets, and Harbor project/build-namespace
// credentials, while delegating network isolation, ResourceQuota/LimitRange,
// Kueue queues, and optional tenant access to owned NamespaceNetwork,
// NamespaceQuota, NamespaceQueue, and NamespaceAccess CRs.
type WorkspaceReconciler struct {
	client.Client
	// APIReader reads objects outside the label-filtered cache.
	APIReader  client.Reader
	Scheme     *runtime.Scheme
	RESTMapper meta.RESTMapper
	Config     *platform.Loader
	Recorder   events.EventRecorder
	// Kueue is false when the cluster serves no Kueue v1beta2 API or --enable-kueue=false.
	Kueue bool
	// ResourcePoolEnabled mirrors --enable-resourcepool-controller.
	ResourcePoolEnabled bool
	// AccessDisabled is true when the NamespaceAccess controller is disabled via --controllers.
	AccessDisabled bool
	// StorageDisabled is true when the NamespaceStorage controller is disabled via --controllers.
	StorageDisabled bool
	// Harbor optionally provisions workspace Harbor projects and dual-slot pull/push robot Secrets.
	Harbor registry.Provider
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
	// SharedSecretCache optionally supplies a namespace+shareable-label-scoped cache
	// for watching platform sharedResources source Secrets without widening the main Secret cache.
	SharedSecretCache cache.Cache
	// Now overrides time.Now in tests.
	Now func() time.Time

	configGen            atomic.Uint64
	stateMu              sync.Mutex
	syncState            map[string]workspaceSyncState
	billingSampleAt      map[string]time.Time
	registryOIDCGroup    map[string]string
	sharedCMKeys         map[types.NamespacedName]struct{}
	sharedSecretKeys     map[types.NamespacedName]struct{}
	metricsTenantWatched bool
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces/finalizers,verbs=update
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespacenetworks;namespacequotas;namespacequeues;namespaceaccesses;namespacestorages,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspacetemplates,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=namespaces;secrets;configmaps,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=rolebindings,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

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

func (r *WorkspaceReconciler) platformConfig(ctx context.Context) (*platform.Config, error) {
	var cfg *platform.Config
	var err error
	if r.Config != nil {
		cfg, err = r.Config.Get(ctx)
	} else {
		cfg, err = platform.Parse(nil)
	}
	if err != nil {
		return nil, err
	}
	r.updateSharedSourceWatchSets(cfg)
	return cfg, nil
}

func (r *WorkspaceReconciler) updateSharedSourceWatchSets(cfg *platform.Config) {
	if cfg == nil {
		return
	}
	platformNS := r.platformNamespace()
	cmKeys := make(map[types.NamespacedName]struct{}, len(cfg.SharedResources.ConfigMaps))
	for _, ref := range cfg.SharedResources.ConfigMaps {
		if ref.Name != "" {
			cmKeys[types.NamespacedName{Namespace: ref.EffectiveNamespace(platformNS), Name: ref.Name}] = struct{}{}
		}
	}
	secKeys := make(map[types.NamespacedName]struct{}, len(cfg.SharedResources.Secrets))
	for _, ref := range cfg.SharedResources.Secrets {
		if ref.Name != "" {
			secKeys[types.NamespacedName{Namespace: ref.EffectiveNamespace(platformNS), Name: ref.Name}] = struct{}{}
		}
	}
	r.stateMu.Lock()
	r.sharedCMKeys = cmKeys
	r.sharedSecretKeys = secKeys
	r.stateMu.Unlock()
}

func (r *WorkspaceReconciler) isSharedSourceConfigMap(ns, name string) bool {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	_, ok := r.sharedCMKeys[types.NamespacedName{Namespace: ns, Name: name}]
	return ok
}

func (r *WorkspaceReconciler) isSharedSourceSecret(ns, name string) bool {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	_, ok := r.sharedSecretKeys[types.NamespacedName{Namespace: ns, Name: name}]
	return ok
}

func (r *WorkspaceReconciler) markNeedsFull(wsName string) {
	if wsName == "" {
		return
	}
	r.stateMu.Lock()
	if r.syncState == nil {
		r.syncState = map[string]workspaceSyncState{}
	}
	st := r.syncState[wsName]
	st.needsFull = true
	st.statusOnly = false
	r.syncState[wsName] = st
	r.stateMu.Unlock()
}

func (r *WorkspaceReconciler) markAllNeedsFull() {
	r.stateMu.Lock()
	for name, st := range r.syncState {
		st.needsFull = true
		st.statusOnly = false
		r.syncState[name] = st
	}
	r.stateMu.Unlock()
}

func (r *WorkspaceReconciler) markStatusOnly(wsName string) {
	if wsName == "" {
		return
	}
	r.stateMu.Lock()
	if st, ok := r.syncState[wsName]; ok && st.synced && !st.needsFull {
		st.statusOnly = true
		r.syncState[wsName] = st
	}
	r.stateMu.Unlock()
}

func (r *WorkspaceReconciler) clearWorkspaceState(wsName string) {
	r.stateMu.Lock()
	delete(r.syncState, wsName)
	delete(r.registryOIDCGroup, wsName)
	r.stateMu.Unlock()
}

func (r *WorkspaceReconciler) recordFullSync(ws *v1.Workspace, cfgGen uint64, suspended, frozen bool) {
	if ws == nil {
		return
	}
	r.stateMu.Lock()
	if r.syncState == nil {
		r.syncState = map[string]workspaceSyncState{}
	}
	r.syncState[ws.Name] = workspaceSyncState{
		synced:     true,
		needsFull:  false,
		statusOnly: false,
		configGen:  cfgGen,
		suspended:  suspended,
		frozen:     frozen,
		generation: ws.Generation,
	}
	r.stateMu.Unlock()
}

func (r *WorkspaceReconciler) consumeStatusOnly(ws *v1.Workspace, effectiveSuspend, frozen bool) bool {
	if ws == nil || !ws.DeletionTimestamp.IsZero() ||
		ws.Status.ObservedGeneration != ws.Generation ||
		ws.Status.Namespace == "" ||
		!meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionNamespace) {
		return false
	}
	if !isNilRegistryProvider(r.Harbor) {
		if ws.Status.Registry == nil ||
			(ws.Status.Registry.Phase != registryPhaseReady && ws.Status.Registry.Phase != registryPhaseDisabled) {
			return false
		}
	}
	curCfgGen := r.configGen.Load()
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	st, ok := r.syncState[ws.Name]
	if !ok || !st.synced || !st.statusOnly || st.needsFull {
		return false
	}
	if st.configGen != curCfgGen || st.generation != ws.Generation ||
		st.suspended != effectiveSuspend || st.frozen != frozen {
		return false
	}
	st.statusOnly = false
	r.syncState[ws.Name] = st
	return true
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
		if apierrors.IsNotFound(err) {
			r.clearWorkspaceState(req.Name)
			r.clearBillingSample(req.Name)
			deleteWorkspaceMetrics(req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	cfg, err := r.platformConfig(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	ns := targetNamespace(ws, cfg)

	if !ws.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(ws, naming.FinalizerWorkspace) {
			r.clearWorkspaceState(ws.Name)
			r.clearBillingSample(ws.Name)
			deleteWorkspaceMetrics(ws.Name)
			return ctrl.Result{}, nil
		}
		done, err := r.finalize(ctx, ws, cfg, ns)
		if err != nil || !done {
			return ctrl.Result{RequeueAfter: time.Second}, err
		}
		r.clearWorkspaceState(ws.Name)
		r.clearBillingSample(ws.Name)
		deleteWorkspaceMetrics(ws.Name)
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
	cfgGen := r.configGen.Load()

	if err := r.resolveTemplateDefaults(ctx, ws); err != nil {
		metrics.ObserveWorkspace(ws.Name, false, nil)
		return r.handleReconcileError(ctx, ws, orig, err)
	}

	expired, ttlRequeue := r.evaluateWorkspaceTTL(ws, orig)
	budgetSuspend, budgetPolicy := r.evaluateWorkspaceBilling(ws, orig)
	if budgetPolicy != "" {
		ws.Spec.SuspendPolicy = budgetPolicy
	}
	effectiveSuspend := ws.Spec.Suspend || expired || budgetSuspend
	accessFrozen := accessFreezeActive(ws, expired)

	var allChildrenReady bool
	var requeueAfter time.Duration
	if r.consumeStatusOnly(orig, effectiveSuspend, accessFrozen) {
		var ok bool
		allChildrenReady, ok, err = r.reconcileChildStatusOnly(ctx, ws, cfg, ns)
		if err != nil {
			metrics.ObserveWorkspace(ws.Name, false, nil)
			return r.handleReconcileError(ctx, ws, orig, err)
		}
		if ok {
			requeueAfter = ttlRequeue
		} else {
			// A child CR disappeared; fall back to full reconcile to recreate it.
			r.markNeedsFull(ws.Name)
			allChildrenReady, effectiveSuspend, requeueAfter, err = r.reconcileWorkspace(
				ctx, ws, orig, cfg, ns, effectiveSuspend, accessFrozen, ttlRequeue)
			if err != nil {
				metrics.ObserveWorkspace(ws.Name, false, nil)
				return r.handleReconcileError(ctx, ws, orig, err)
			}
			r.recordFullSync(ws, cfgGen, effectiveSuspend, accessFrozen)
		}
	} else {
		allChildrenReady, effectiveSuspend, requeueAfter, err = r.reconcileWorkspace(
			ctx, ws, orig, cfg, ns, effectiveSuspend, accessFrozen, ttlRequeue)
		if err != nil {
			metrics.ObserveWorkspace(ws.Name, false, nil)
			return r.handleReconcileError(ctx, ws, orig, err)
		}
		r.recordFullSync(ws, cfgGen, effectiveSuspend, accessFrozen)
	}

	if allChildrenReady {
		setCondition(ws, v1.ConditionReady, metav1.ConditionTrue, phaseReady, "")
		if effectiveSuspend {
			ws.Status.Phase = phaseSuspended
			if orig.Status.Phase != phaseSuspended {
				recordEventf(r.Recorder, ws, corev1.EventTypeNormal, phaseSuspended, "Suspend",
					"Workspace %s suspended", ws.Name)
			}
		} else {
			ws.Status.Phase = phaseRunning
			if orig.Status.Phase == phaseSuspended {
				recordEventf(r.Recorder, ws, corev1.EventTypeNormal, reasonResumed, "Resume",
					"Workspace %s resumed", ws.Name)
			}
		}
		if !meta.IsStatusConditionTrue(orig.Status.Conditions, v1.ConditionReady) {
			log.Info("Reconciled Workspace", "namespace", ns)
		}
	} else {
		if r.AccessDisabled && ws.Spec.Access != nil &&
			conditionReason(ws.Status.Conditions, v1.ConditionAccess) == reasonAccessControllerDisabled &&
			meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionQuota) &&
			meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionNetwork) &&
			meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionQueues) {
			setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, reasonAccessControllerDisabled,
				"spec.access is configured but NamespaceAccess controller is disabled")
		} else {
			setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, "ChildrenReconciling",
				"waiting for owned NamespaceNetwork, NamespaceQuota, NamespaceQueue, and NamespaceAccess controllers")
		}
		ws.Status.Phase = phasePending
	}
	return ctrl.Result{RequeueAfter: requeueAfter}, patchStatusIfChanged(ctx, r, ws, orig, &ws.Status, &orig.Status)
}

func (r *WorkspaceReconciler) handleReconcileError(
	ctx context.Context, ws, orig *v1.Workspace, err error,
) (ctrl.Result, error) {
	ws.Status.Phase = "Failed"
	if _, ok := errors.AsType[*namespaceConflictError](err); ok {
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, reasonNamespaceConflict, err.Error())
		if conditionReason(orig.Status.Conditions, v1.ConditionReady) != reasonNamespaceConflict {
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonNamespaceConflict, "EnsureNamespace", "%s", err.Error())
		}
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, ws, orig, &ws.Status, &orig.Status)
	}
	if pae, ok := errors.AsType[*poolAccessError](err); ok {
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, pae.reason, pae.Error())
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, ws, orig, &ws.Status, &orig.Status)
	}
	if cce, ok := errors.AsType[*childConflictError](err); ok {
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, reasonChildConflict, cce.Error())
		if conditionReason(orig.Status.Conditions, v1.ConditionReady) != reasonChildConflict {
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonChildConflict, "ReconcileChildren", "%s", cce.Error())
		}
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

func (r *WorkspaceReconciler) isWorkspaceExpired(ws *v1.Workspace) bool {
	return ws != nil && ws.Spec.ExpiresAt != nil && !r.now().Before(ws.Spec.ExpiresAt.Time)
}

func deleteWorkspaceMetrics(name string) {
	metrics.DeleteWorkspace(name)
	metrics.DeleteExpired(name)
	metrics.DeleteBudgetUtilization(name)
	metrics.DeleteComputeGPUSeconds(name)
}

func (r *WorkspaceReconciler) clearBillingSample(name string) {
	r.stateMu.Lock()
	delete(r.billingSampleAt, name)
	r.stateMu.Unlock()
}

const (
	expiredStageSuspended        = "suspended"
	expiredStageRetentionExpired = "retention_expired"
)

func (r *WorkspaceReconciler) evaluateWorkspaceTTL(ws, orig *v1.Workspace) (bool, time.Duration) {
	if ws.Spec.ExpiresAt == nil {
		meta.RemoveStatusCondition(&ws.Status.Conditions, v1.ConditionExpired)
		meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionRetentionExpired)
		metrics.ObserveExpiredState(ws.Name, map[string]bool{
			expiredStageSuspended:        false,
			expiredStageRetentionExpired: false,
		})
		return false, 0
	}
	now := r.now()
	expStr := ws.Spec.ExpiresAt.UTC().Format(time.RFC3339)
	if !now.Before(ws.Spec.ExpiresAt.Time) {
		setCondition(ws, v1.ConditionExpired, metav1.ConditionTrue, reasonWorkspaceExpired,
			fmt.Sprintf("workspace expired at %s", expStr))
		if !meta.IsStatusConditionTrue(orig.Status.Conditions, v1.ConditionExpired) {
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonWorkspaceExpired, "Expire",
				"Workspace %s expired at %s and has been suspended", ws.Name, expStr)
		}
		requeue := r.evaluateRetentionGrace(ws, orig, now, expStr)
		metrics.ObserveExpiredState(ws.Name, map[string]bool{
			expiredStageSuspended:        true,
			expiredStageRetentionExpired: meta.IsStatusConditionTrue(ws.Status.Conditions, naming.ConditionRetentionExpired),
		})
		return true, requeue
	}
	setCondition(ws, v1.ConditionExpired, metav1.ConditionFalse, "Active",
		fmt.Sprintf("workspace expires at %s", expStr))
	meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionRetentionExpired)
	metrics.ObserveExpiredState(ws.Name, map[string]bool{
		expiredStageSuspended:        false,
		expiredStageRetentionExpired: false,
	})
	return false, ws.Spec.ExpiresAt.Sub(now)
}

const (
	budgetStateWithin   = "WithinBudget"
	budgetStateWarning  = "Warning"
	budgetStateExceeded = "Exceeded"
)

func (r *WorkspaceReconciler) sampleBillingUsage(ws *v1.Workspace, st *v1.WorkspaceBillingStatus, now time.Time) {
	r.stateMu.Lock()
	if r.billingSampleAt == nil {
		r.billingSampleAt = make(map[string]time.Time)
	}
	prev, hasPrev := r.billingSampleAt[ws.Name]
	r.billingSampleAt[ws.Name] = now
	r.stateMu.Unlock()

	if !hasPrev || !now.After(prev) || len(ws.Status.AllocatedGPUs) == 0 {
		return
	}
	elapsedSec := now.Sub(prev).Seconds()
	usage := make(map[metrics.GPUUsageKey]int32, len(ws.Status.AllocatedGPUs))
	var totalGPUs int64
	for family, count := range ws.Status.AllocatedGPUs {
		if count <= 0 {
			continue
		}
		totalGPUs += int64(count)
		usage[metrics.GPUUsageKey{Family: family, QueueClass: "OnDemand"}] = count
	}
	if totalGPUs <= 0 {
		return
	}
	metrics.AddComputeGPUSeconds(ws.Name, usage, elapsedSec)
	addedMilliHours := int64((float64(totalGPUs) * elapsedSec / 3600.0) * 1000.0)
	if addedMilliHours <= 0 {
		return
	}
	cur := int64(0)
	if st.ConsumedGPUHours != nil {
		cur = st.ConsumedGPUHours.MilliValue()
	}
	st.ConsumedGPUHours = resource.NewMilliQuantity(cur+addedMilliHours, resource.DecimalSI)
}

func (r *WorkspaceReconciler) evaluateWorkspaceBilling(ws, orig *v1.Workspace) (bool, v1.SuspendPolicy) {
	if ws.Spec.Billing == nil {
		ws.Status.Billing = nil
		meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionBudgetWarning)
		metrics.DeleteBudgetUtilization(ws.Name)
		r.clearBillingSample(ws.Name)
		return false, ""
	}
	now := r.now().UTC()
	st := &v1.WorkspaceBillingStatus{}
	if ws.Status.Billing != nil {
		st = ws.Status.Billing.DeepCopy()
	}
	period := v1.BillingPeriodMonthly
	if ws.Spec.Billing.Budget != nil && ws.Spec.Billing.Budget.Period != "" {
		period = ws.Spec.Billing.Budget.Period
	}
	monthStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	if st.PeriodStart == nil || (period == v1.BillingPeriodMonthly && st.PeriodStart.UTC().Before(monthStart)) {
		ps := metav1.NewTime(monthStart)
		if period == v1.BillingPeriodTotal {
			ps = metav1.NewTime(now)
		}
		st.PeriodStart = &ps
		zero := resource.MustParse("0")
		st.ConsumedGPUHours = &zero
	}

	r.sampleBillingUsage(ws, st, now)

	budget := ws.Spec.Billing.Budget
	if budget == nil || budget.LimitGPUHours <= 0 {
		st.BudgetState = budgetStateWithin
		ws.Status.Billing = st
		meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionBudgetWarning)
		metrics.DeleteBudgetUtilization(ws.Name)
		return false, ""
	}
	return r.applyBudgetThresholds(ws, orig, st, budget)
}

func (r *WorkspaceReconciler) applyBudgetThresholds(
	ws, orig *v1.Workspace, st *v1.WorkspaceBillingStatus, budget *v1.WorkspaceBudgetSpec,
) (bool, v1.SuspendPolicy) {
	consumedHours := float64(0)
	if st.ConsumedGPUHours != nil {
		consumedHours = float64(st.ConsumedGPUHours.MilliValue()) / 1000.0
	}
	ratio := consumedHours / float64(budget.LimitGPUHours)
	metrics.ObserveBudgetUtilization(ws.Name, ratio)

	warnPct := int32(80)
	if budget.WarningThresholdPercent != nil && *budget.WarningThresholdPercent > 0 {
		warnPct = *budget.WarningThresholdPercent
	}
	switch {
	case ratio >= 1.0:
		st.BudgetState = budgetStateExceeded
		setCondition(ws, naming.ConditionBudgetWarning, metav1.ConditionTrue, budgetStateExceeded,
			fmt.Sprintf("consumed %.2f / %d GPU-hours (%.0f%%)", consumedHours, budget.LimitGPUHours, ratio*100))
		if orig.Status.Billing == nil || orig.Status.Billing.BudgetState != budgetStateExceeded {
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, budgetStateExceeded, "Budget",
				"Workspace %s exceeded GPU-hour budget (%.2f / %d)", ws.Name, consumedHours, budget.LimitGPUHours)
		}
		ws.Status.Billing = st
		if budget.ExceededAction == v1.BudgetExceededSuspendHold {
			return true, v1.SuspendPolicyHold
		}
		if budget.ExceededAction == v1.BudgetExceededSuspendHoldAndDrain {
			return true, v1.SuspendPolicyHoldAndDrain
		}
		return false, ""
	case ratio*100 >= float64(warnPct):
		st.BudgetState = budgetStateWarning
		setCondition(ws, naming.ConditionBudgetWarning, metav1.ConditionTrue, "BudgetWarning",
			fmt.Sprintf("consumed %.2f / %d GPU-hours (%.0f%%)", consumedHours, budget.LimitGPUHours, ratio*100))
		if orig.Status.Billing == nil || orig.Status.Billing.BudgetState != budgetStateWarning {
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, "BudgetWarning", "Budget",
				"Workspace %s reached %.0f%% of GPU-hour budget", ws.Name, ratio*100)
		}
		ws.Status.Billing = st
		return false, ""
	default:
		st.BudgetState = budgetStateWithin
		setCondition(ws, naming.ConditionBudgetWarning, metav1.ConditionFalse, budgetStateWithin,
			fmt.Sprintf("consumed %.2f / %d GPU-hours", consumedHours, budget.LimitGPUHours))
		ws.Status.Billing = st
		return false, ""
	}
}

// evaluateRetentionGrace gates post-expiry deletion on lifecycle.gracePeriodAfterExpiry.
// The namespace is never deleted automatically: the RetentionExpired condition marks
// the workspace as eligible for external retention policy or manual cleanup.
func (r *WorkspaceReconciler) evaluateRetentionGrace(
	ws, orig *v1.Workspace, now time.Time, expStr string,
) time.Duration {
	var grace time.Duration
	if ws.Spec.Lifecycle != nil && ws.Spec.Lifecycle.GracePeriodAfterExpiry != nil {
		grace = ws.Spec.Lifecycle.GracePeriodAfterExpiry.Duration
	}
	if grace <= 0 {
		meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionRetentionExpired)
		return 0
	}
	deadline := ws.Spec.ExpiresAt.Add(grace)
	deadlineStr := deadline.UTC().Format(time.RFC3339)
	if now.Before(deadline) {
		setCondition(ws, naming.ConditionRetentionExpired, metav1.ConditionFalse, reasonGracePeriod,
			fmt.Sprintf("workspace expired at %s and is retained until %s", expStr, deadlineStr))
		if conditionReason(orig.Status.Conditions, naming.ConditionRetentionExpired) != reasonGracePeriod {
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonGracePeriod, "Expire",
				"Workspace %s expired at %s and is retained until %s", ws.Name, expStr, deadlineStr)
		}
		return deadline.Sub(now)
	}
	setCondition(ws, naming.ConditionRetentionExpired, metav1.ConditionTrue, reasonRetentionExpired,
		fmt.Sprintf("workspace retention grace period ended at %s", deadlineStr))
	if !meta.IsStatusConditionTrue(orig.Status.Conditions, naming.ConditionRetentionExpired) {
		recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonRetentionExpired, "Expire",
			"Workspace %s retention grace period ended at %s", ws.Name, deadlineStr)
	}
	return 0
}

// accessFreezeActive reports whether expired workspace access must be frozen.
func accessFreezeActive(ws *v1.Workspace, expired bool) bool {
	return expired && ws.Spec.Lifecycle != nil &&
		ws.Spec.Lifecycle.FreezeAccessOnExpiry != nil && *ws.Spec.Lifecycle.FreezeAccessOnExpiry
}

// resolveTemplateDefaults merges WorkspaceTemplate defaults into the in-memory
// spec projection used to build child CRs for this reconcile pass. Workspace.spec
// itself is never written back, so removing templateRef reverts the projection.
func (r *WorkspaceReconciler) resolveTemplateDefaults(ctx context.Context, ws *v1.Workspace) error {
	ref := ws.Spec.TemplateRef
	if ref == nil {
		ws.Status.AppliedTemplate = nil
		meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionTemplateResolved)
		return nil
	}
	policy := ref.SyncPolicy
	if policy == "" {
		policy = v1.TemplateSyncOnce
	}
	tpl := &v1.WorkspaceTemplate{}
	if err := r.Get(ctx, types.NamespacedName{Name: ref.Name}, tpl); err != nil {
		if apierrors.IsNotFound(err) {
			setCondition(ws, naming.ConditionTemplateResolved, metav1.ConditionFalse, reasonTemplateNotFound,
				fmt.Sprintf("WorkspaceTemplate %s does not exist", ref.Name))
			return nil
		}
		return err
	}

	ws.Spec = template.Merge(ws.Spec, &tpl.Spec.Defaults)

	applied := ws.Status.AppliedTemplate
	if applied == nil || applied.Name != ref.Name ||
		applied.Generation != tpl.Generation || applied.SyncPolicy != string(policy) {
		appliedAt := metav1.NewTime(r.now())
		if applied != nil && applied.Name == ref.Name && applied.AppliedAt != nil {
			appliedAt = *applied.AppliedAt
		}
		ws.Status.AppliedTemplate = &v1.WorkspaceAppliedTemplateStatus{
			Name:       ref.Name,
			Generation: tpl.Generation,
			SyncPolicy: string(policy),
			AppliedAt:  &appliedAt,
		}
		if applied == nil || applied.Name != ref.Name {
			recordEventf(r.Recorder, ws, corev1.EventTypeNormal, reasonTemplateApplied, "ApplyTemplate",
				"Applied WorkspaceTemplate %s to Workspace %s", ref.Name, ws.Name)
		}
	}
	setCondition(ws, naming.ConditionTemplateResolved, metav1.ConditionTrue, reasonTemplateApplied,
		fmt.Sprintf("applied WorkspaceTemplate %s generation %d", ref.Name, tpl.Generation))
	return nil
}

// applyIfChangedWithReader compares desired obj against the object read via reader
// before issuing a server-side Apply. Use this for objects outside the manager's
// filtered cache (e.g. tenant default ServiceAccounts, CSI mask ConfigMaps, or
// namespace-scoped Roles in accountsNamespace).
func applyIfChangedWithReader(ctx context.Context, c client.Client, reader client.Reader, obj client.Object) error {
	if obj == nil {
		return nil
	}
	if reader == nil {
		reader = c
	}
	existing := newEmptyObjectLike(obj)
	if existing == nil {
		return apply(ctx, c, obj)
	}
	err := reader.Get(ctx, client.ObjectKeyFromObject(obj), existing)
	if apierrors.IsNotFound(err) {
		return apply(ctx, c, obj)
	}
	if err != nil {
		return err
	}
	if managedObjectMatches(obj, existing) {
		return nil
	}
	return apply(ctx, c, obj)
}

// deleteIfPresentWithReader reads via reader before issuing Delete, avoiding
// unnecessary 404 Delete calls for objects outside the manager's filtered cache.
func deleteIfPresentWithReader(ctx context.Context, c client.Client, reader client.Reader, obj client.Object) error {
	if obj == nil {
		return nil
	}
	if reader == nil {
		reader = c
	}
	existing := newEmptyObjectLike(obj)
	if existing == nil {
		if err := c.Delete(ctx, obj); err != nil {
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				return nil
			}
			return err
		}
		return nil
	}
	err := reader.Get(ctx, client.ObjectKeyFromObject(obj), existing)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !existing.GetDeletionTimestamp().IsZero() {
		return nil
	}
	if err := c.Delete(ctx, existing); err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return nil
		}
		return err
	}
	return nil
}

func workspaceGuaranteedByFamily(ws *v1.Workspace) map[string]int32 {
	guaranteedByFamily := map[string]int32{}
	if ws != nil && ws.Spec.Compute != nil {
		for _, cq := range ws.Spec.Compute.Guarantees {
			fam := naming.HardwareFamilyKey(cq.GPUModel, cq.RDMA)
			guaranteedByFamily[fam] += cq.GuaranteedGPUs
		}
	}
	return guaranteedByFamily
}

func (r *WorkspaceReconciler) metricsTenantReader() client.Reader {
	if r.metricsTenantWatched {
		return r.Client
	}
	return r.apiReader()
}

// reconcileChildStatusOnly aggregates child CR conditions, queue status, and
// observability projection directly from the local cache without re-applying
// Namespace/SA/ConfigMap/RB/child CRs or making Harbor HTTP calls.
// Returns (allReady, handled, err); handled==false requests a fallback to full reconcile.
func (r *WorkspaceReconciler) reconcileChildStatusOnly(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string,
) (bool, bool, error) {
	liveQuota := &v1.NamespaceQuota{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, liveQuota); err != nil {
		if apierrors.IsNotFound(err) {
			return false, false, nil
		}
		return false, true, err
	}
	quotaReady, err := r.aggregateQuotaStatus(ctx, ws, ns, liveQuota)
	if err != nil {
		return false, true, err
	}

	liveNet := &v1.NamespaceNetwork{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, liveNet); err != nil {
		if apierrors.IsNotFound(err) {
			return false, false, nil
		}
		return false, true, err
	}
	netReady, err := r.aggregateNetworkStatus(ctx, ws, ns, liveNet)
	if err != nil {
		return false, true, err
	}

	liveQueue := &v1.NamespaceQueue{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, liveQueue); err != nil {
		if apierrors.IsNotFound(err) {
			return false, false, nil
		}
		return false, true, err
	}
	guaranteedByFamily := workspaceGuaranteedByFamily(ws)
	queueReady, err := r.aggregateQueueStatus(ws, liveQueue)
	if err != nil {
		return false, true, err
	}

	accessReady := true
	if ws.Spec.Access == nil {
		meta.RemoveStatusCondition(&ws.Status.Conditions, v1.ConditionAccess)
	} else if r.AccessDisabled {
		setCondition(ws, v1.ConditionAccess, metav1.ConditionFalse, reasonAccessControllerDisabled,
			"NamespaceAccess controller is disabled on this operator")
		accessReady = false
	} else {
		liveAccess := &v1.NamespaceAccess{}
		if err := r.Get(ctx, types.NamespacedName{Name: ns}, liveAccess); err != nil {
			if apierrors.IsNotFound(err) {
				return false, false, nil
			}
			return false, true, err
		}
		accessReady = r.aggregateAccessStatus(ws, liveAccess)
	}

	storageReady := true
	if ws.Spec.Storage == nil {
		meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionStorage)
	} else if r.StorageDisabled {
		setCondition(ws, naming.ConditionStorage, metav1.ConditionFalse, reasonStorageDisabled,
			"NamespaceStorage controller is disabled on this operator")
		storageReady = false
	} else {
		liveStorage := &v1.NamespaceStorage{}
		if err := r.Get(ctx, types.NamespacedName{Name: ns}, liveStorage); err != nil {
			if apierrors.IsNotFound(err) {
				return false, false, nil
			}
			return false, true, err
		}
		storageReady = r.aggregateStorageStatus(ws, liveStorage)
	}

	obsSt, _, err := projectObservabilityStatus(ctx, r.metricsTenantReader(), r.restMapper(), cfg, ns)
	if err != nil {
		return false, true, err
	}
	ws.Status.Observability = obsSt

	allReady := quotaReady && netReady && queueReady && accessReady && storageReady
	metrics.ObserveWorkspace(ws.Name, allReady, guaranteedByFamily)
	return allReady, true, nil
}

func (r *WorkspaceReconciler) reconcileWorkspace(
	ctx context.Context, ws, orig *v1.Workspace, cfg *platform.Config, ns string,
	effectiveSuspend, accessFrozen bool, ttlRequeue time.Duration,
) (bool, bool, time.Duration, error) {
	adopted, hadShared, err := r.ensureNamespaceWithAdopted(ctx, ws, orig, cfg, ns)
	if err != nil {
		setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "CreateFailed", err.Error())
		return false, effectiveSuspend, 0, err
	}
	if !adopted {
		if err := r.ensureDefaultServiceAccount(ctx, ns); err != nil {
			setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "ServiceAccountFailed", err.Error())
			return false, effectiveSuspend, 0, err
		}
	}
	if err := r.ensureCSIMaskConfigMaps(ctx, ws, cfg, ns); err != nil {
		setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "MaskConfigMapFailed", err.Error())
		return false, effectiveSuspend, 0, err
	}
	if err := r.ensurePlatformClientRoleBinding(ctx, ws, ns); err != nil {
		setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "RoleBindingFailed", err.Error())
		return false, effectiveSuspend, 0, err
	}
	sharedRequeue, err := r.reconcileSharedResources(ctx, ws, cfg, ns, hadShared)
	if err != nil {
		setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "SharedResourcesFailed", err.Error())
		return false, effectiveSuspend, 0, err
	}
	setCondition(ws, v1.ConditionNamespace, metav1.ConditionTrue, "Provisioned", "namespace "+ns+" is ready")

	quotaReady, err := r.reconcileChildQuota(ctx, ws, ns, adopted, effectiveSuspend)
	if err != nil {
		reason := reasonQueuesApplyFailed
		if _, ok := errors.AsType[*childConflictError](err); ok {
			reason = reasonChildConflict
		}
		setCondition(ws, v1.ConditionQuota, metav1.ConditionFalse, reason, err.Error())
		return false, effectiveSuspend, 0, err
	}

	netReady, err := r.reconcileChildNetwork(ctx, ws, ns, adopted)
	if err != nil {
		reason := reasonQueuesApplyFailed
		if _, ok := errors.AsType[*childConflictError](err); ok {
			reason = reasonChildConflict
		}
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionFalse, reason, err.Error())
		return false, effectiveSuspend, 0, err
	}

	queueReady, guaranteedByFamily, err := r.reconcileChildQueue(ctx, ws, ns, adopted, effectiveSuspend)
	if err != nil {
		reason := "QueueFailed"
		if _, ok := errors.AsType[*childConflictError](err); ok {
			reason = reasonChildConflict
		}
		setCondition(ws, v1.ConditionQueues, metav1.ConditionFalse, reason, err.Error())
		return false, effectiveSuspend, 0, err
	}

	accessReady, err := r.reconcileChildAccess(ctx, ws, ns, adopted, accessFrozen)
	if err != nil {
		reason := "AccessFailed"
		if _, ok := errors.AsType[*childConflictError](err); ok {
			reason = reasonChildConflict
		}
		setCondition(ws, v1.ConditionAccess, metav1.ConditionFalse, reason, err.Error())
		return false, effectiveSuspend, 0, err
	}

	storageReady, err := r.reconcileChildStorage(ctx, ws, ns, adopted)
	if err != nil {
		reason := reasonStorageApplyFailed
		if _, ok := errors.AsType[*childConflictError](err); ok {
			reason = reasonChildConflict
		}
		setCondition(ws, naming.ConditionStorage, metav1.ConditionFalse, reason, err.Error())
		return false, effectiveSuspend, 0, err
	}

	obsSt, _, err := projectObservabilityStatus(ctx, r.metricsTenantReader(), r.restMapper(), cfg, ns)
	if err != nil {
		return false, effectiveSuspend, 0, err
	}
	ws.Status.Observability = obsSt

	// Registry runs last so a Harbor outage never blocks queue projection.
	regRequeue, err := r.reconcileRegistryWithConfig(ctx, ws, orig, cfg, ns)
	if err != nil {
		return false, effectiveSuspend, 0, err
	}
	requeueAfter := minPositiveDuration(ttlRequeue, sharedRequeue, regRequeue)

	allReady := quotaReady && netReady && queueReady && accessReady && storageReady
	metrics.ObserveWorkspace(ws.Name, allReady, guaranteedByFamily)
	return allReady, effectiveSuspend, requeueAfter, nil
}

func (r *WorkspaceReconciler) aggregateQuotaStatus(
	ctx context.Context, ws *v1.Workspace, ns string, live *v1.NamespaceQuota,
) (bool, error) {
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
	if _, err := deleteIfPresentInCache(ctx, r.Client, &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: naming.ResourceQuotaName, Namespace: ns},
	}); err != nil {
		return false, fmt.Errorf("delete legacy ResourceQuota %s/%s: %w", ns, naming.ResourceQuotaName, err)
	}
	return true, nil
}

func (r *WorkspaceReconciler) reconcileChildQuota(
	ctx context.Context, ws *v1.Workspace, ns string, adopted, effectiveSuspend bool,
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
			Suspend:               effectiveSuspend,
			StoragePools:          ws.Spec.StoragePools,
			ApplyPlatformDefaults: !adopted,
			Quota:                 ws.Spec.Quota,
		},
	}
	if _, err := applyIfChanged(ctx, r.Client, desired); err != nil {
		return false, fmt.Errorf("apply NamespaceQuota %s: %w", ns, err)
	}

	live := &v1.NamespaceQuota{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, live); err != nil {
		if apierrors.IsNotFound(err) {
			setCondition(ws, v1.ConditionQuota, metav1.ConditionFalse, "Reconciling", "waiting for NamespaceQuota to reconcile")
			return false, nil
		}
		return false, err
	}
	return r.aggregateQuotaStatus(ctx, ws, ns, live)
}

func (r *WorkspaceReconciler) aggregateNetworkStatus(
	ctx context.Context, ws *v1.Workspace, ns string, live *v1.NamespaceNetwork,
) (bool, error) {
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
	if _, err := applyIfChanged(ctx, r.Client, desired); err != nil {
		return false, fmt.Errorf("apply NamespaceNetwork %s: %w", ns, err)
	}

	live := &v1.NamespaceNetwork{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, live); err != nil {
		if apierrors.IsNotFound(err) {
			setCondition(ws, v1.ConditionNetwork, metav1.ConditionFalse, "Reconciling", "waiting for NamespaceNetwork to reconcile")
			return false, nil
		}
		return false, err
	}
	return r.aggregateNetworkStatus(ctx, ws, ns, live)
}

func (r *WorkspaceReconciler) aggregateQueueStatus(ws *v1.Workspace, live *v1.NamespaceQueue) (bool, error) {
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
		return false, nil
	}
	if queueCond != nil {
		setCondition(ws, v1.ConditionQueues, queueCond.Status, queueCond.Reason, queueCond.Message)
	} else {
		setCondition(ws, v1.ConditionQueues, readyCond.Status, readyCond.Reason, readyCond.Message)
	}
	if readyCond.Status != metav1.ConditionTrue {
		switch readyCond.Reason {
		case reasonPoolNotFound, reasonResourcePoolOff, reasonNoQueuesEnabled:
			return false, &poolAccessError{reason: readyCond.Reason, msg: readyCond.Message}
		}
		return false, nil
	}
	return true, nil
}

func (r *WorkspaceReconciler) reconcileChildQueue(
	ctx context.Context, ws *v1.Workspace, ns string, adopted, effectiveSuspend bool,
) (bool, map[string]int32, error) {
	spec := v1.NamespaceQueueSpec{
		Suspend:       effectiveSuspend,
		SuspendPolicy: ws.Spec.SuspendPolicy,
		ResourcePools: ws.Spec.ResourcePools,
	}
	guaranteedByFamily := workspaceGuaranteedByFamily(ws)
	if ws.Spec.Compute != nil {
		spec.WorkspaceComputeSpec = *ws.Spec.Compute.DeepCopy()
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
	if _, err := applyIfChanged(ctx, r.Client, desired); err != nil {
		return false, guaranteedByFamily, fmt.Errorf("apply NamespaceQueue %s: %w", ns, err)
	}

	live := &v1.NamespaceQueue{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, live); err != nil {
		if apierrors.IsNotFound(err) {
			setCondition(ws, v1.ConditionQueues, metav1.ConditionFalse, "Reconciling", "waiting for NamespaceQueue to reconcile")
			return false, guaranteedByFamily, nil
		}
		return false, guaranteedByFamily, err
	}
	ready, err := r.aggregateQueueStatus(ws, live)
	return ready, guaranteedByFamily, err
}

func (r *WorkspaceReconciler) aggregateAccessStatus(ws *v1.Workspace, live *v1.NamespaceAccess) bool {
	cond := meta.FindStatusCondition(live.Status.Conditions, v1.ConditionReady)
	if live.Status.ObservedGeneration != live.Generation || cond == nil {
		setCondition(ws, v1.ConditionAccess, metav1.ConditionFalse, "Reconciling", "waiting for NamespaceAccess to reconcile")
		return false
	}
	setCondition(ws, v1.ConditionAccess, cond.Status, cond.Reason, cond.Message)
	return cond.Status == metav1.ConditionTrue
}

func (r *WorkspaceReconciler) reconcileChildAccess(
	ctx context.Context, ws *v1.Workspace, ns string, adopted, frozen bool,
) (bool, error) {
	if ws.Spec.Access == nil {
		meta.RemoveStatusCondition(&ws.Status.Conditions, v1.ConditionAccess)
		if !r.AccessDisabled {
			if _, err := r.deleteOwnedChild(ctx, ws.Name, &v1.NamespaceAccess{
				ObjectMeta: metav1.ObjectMeta{Name: ns},
			}, true); err != nil {
				return false, fmt.Errorf("cleanup NamespaceAccess %s: %w", ns, err)
			}
		}
		return true, nil
	}
	if r.AccessDisabled {
		setCondition(ws, v1.ConditionAccess, metav1.ConditionFalse, reasonAccessControllerDisabled,
			"NamespaceAccess controller is disabled on this operator")
		return false, nil
	}
	anns, err := r.prepareChildAnnotations(ctx, ws, ns, adopted, naming.OwnerKindNamespaceAccess, &v1.NamespaceAccess{})
	if err != nil {
		return false, err
	}
	desired := &v1.NamespaceAccess{
		TypeMeta: metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: naming.OwnerKindNamespaceAccess},
		ObjectMeta: metav1.ObjectMeta{
			Name:            ns,
			Labels:          workspaceLabels(ws),
			Annotations:     anns,
			OwnerReferences: []metav1.OwnerReference{workspaceOwnerRef(ws)},
		},
		Spec: freezeAccessSpec(*ws.Spec.Access.DeepCopy(), frozen),
	}
	if _, err := applyIfChanged(ctx, r.Client, desired); err != nil {
		return false, fmt.Errorf("apply NamespaceAccess %s: %w", ns, err)
	}

	live := &v1.NamespaceAccess{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, live); err != nil {
		if apierrors.IsNotFound(err) {
			setCondition(ws, v1.ConditionAccess, metav1.ConditionFalse, "Reconciling", "waiting for NamespaceAccess to reconcile")
			return false, nil
		}
		return false, err
	}
	return r.aggregateAccessStatus(ws, live), nil
}

// freezeAccessSpec projects an expired workspace's access policy with every
// tenant RoleBinding revoked; the frozen spec is applied to the NamespaceAccess
// child and never written back into Workspace.spec.
func freezeAccessSpec(spec v1.NamespaceAccessSpec, frozen bool) v1.NamespaceAccessSpec {
	if !frozen || len(spec.Subjects) == 0 {
		return spec
	}
	subjects := make([]v1.NamespaceAccessSubject, len(spec.Subjects))
	for i, subject := range spec.Subjects {
		subject.Suspended = true
		subjects[i] = subject
	}
	spec.Subjects = subjects
	return spec
}

// namespaceStorageSpec projects Workspace.spec.storage as a NamespaceStorage spec,
// inheriting the Workspace StorageClass allowlist when storage.storagePools is unset.
func namespaceStorageSpec(ws *v1.Workspace) v1.NamespaceStorageSpec {
	out := v1.NamespaceStorageSpec{
		Volumes:        make([]v1.StorageVolumeSpec, len(ws.Spec.Storage.Volumes)),
		SharedDatasets: make([]v1.SharedDatasetSpec, len(ws.Spec.Storage.SharedDatasets)),
	}
	for i := range ws.Spec.Storage.Volumes {
		out.Volumes[i] = *ws.Spec.Storage.Volumes[i].DeepCopy()
	}
	for i := range ws.Spec.Storage.SharedDatasets {
		out.SharedDatasets[i] = *ws.Spec.Storage.SharedDatasets[i].DeepCopy()
	}
	if pools := ws.Spec.Storage.StoragePools; len(pools) > 0 {
		out.StoragePools = slices.Clone(pools)
	} else {
		out.StoragePools = slices.Clone(ws.Spec.StoragePools)
	}
	return out
}

// reconcileChildStorage projects spec.storage into the Workspace-owned
// NamespaceStorage child and aggregates its readiness.
func (r *WorkspaceReconciler) reconcileChildStorage(
	ctx context.Context, ws *v1.Workspace, ns string, adopted bool,
) (bool, error) {
	if ws.Spec.Storage == nil {
		meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionStorage)
		if !r.StorageDisabled {
			if _, err := r.deleteOwnedChild(ctx, ws.Name, &v1.NamespaceStorage{
				ObjectMeta: metav1.ObjectMeta{Name: ns},
			}, true); err != nil {
				return false, fmt.Errorf("cleanup NamespaceStorage %s: %w", ns, err)
			}
		}
		return true, nil
	}
	if r.StorageDisabled {
		setCondition(ws, naming.ConditionStorage, metav1.ConditionFalse, reasonStorageDisabled,
			"NamespaceStorage controller is disabled on this operator")
		return false, nil
	}
	anns, err := r.prepareChildAnnotations(ctx, ws, ns, adopted, naming.OwnerKindNamespaceStorage, &v1.NamespaceStorage{})
	if err != nil {
		return false, err
	}
	desired := &v1.NamespaceStorage{
		TypeMeta: metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: naming.OwnerKindNamespaceStorage},
		ObjectMeta: metav1.ObjectMeta{
			Name:            ns,
			Labels:          workspaceLabels(ws),
			Annotations:     anns,
			OwnerReferences: []metav1.OwnerReference{workspaceOwnerRef(ws)},
		},
		Spec: namespaceStorageSpec(ws),
	}
	if _, err := applyIfChanged(ctx, r.Client, desired); err != nil {
		return false, fmt.Errorf("apply NamespaceStorage %s: %w", ns, err)
	}

	live := &v1.NamespaceStorage{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, live); err != nil {
		if apierrors.IsNotFound(err) {
			setCondition(ws, naming.ConditionStorage, metav1.ConditionFalse, "Reconciling",
				"waiting for NamespaceStorage to reconcile")
			return false, nil
		}
		return false, err
	}
	return r.aggregateStorageStatus(ws, live), nil
}

func (r *WorkspaceReconciler) aggregateStorageStatus(ws *v1.Workspace, live *v1.NamespaceStorage) bool {
	cond := meta.FindStatusCondition(live.Status.Conditions, v1.ConditionReady)
	if live.Status.ObservedGeneration != live.Generation || cond == nil {
		setCondition(ws, naming.ConditionStorage, metav1.ConditionFalse, "Reconciling",
			"waiting for NamespaceStorage to reconcile")
		return false
	}
	setCondition(ws, naming.ConditionStorage, cond.Status, cond.Reason, cond.Message)
	return cond.Status == metav1.ConditionTrue
}

func (r *WorkspaceReconciler) deleteLegacyNetworkPolicies(ctx context.Context, ns string) error {
	if _, err := deleteIfPresentInCache(ctx, r.Client, &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: naming.NetworkPolicyName, Namespace: ns},
	}); err != nil {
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
	if cfg == nil {
		return nil
	}
	o := cfg.Observability
	if o.MetricsGatewayURL == "" && o.LogsGatewayURL == "" && o.GrafanaURL == "" {
		return nil
	}
	st := &v1.WorkspaceObservabilityStatus{GrafanaURL: o.GrafanaURL}
	if o.MetricsGatewayURL != "" {
		st.MetricsURL = o.MetricsGatewayURL + "/ns/" + url.PathEscape(ns) + "/prometheus"
	}
	if o.LogsGatewayURL != "" {
		st.LogsURL = o.LogsGatewayURL + "/ns/" + url.PathEscape(ns) + "/logs"
	}
	return st
}

func isForbiddenNamespaceMetadataKey(key string) bool {
	k := strings.TrimSpace(key)
	if k == "" {
		return true
	}
	return strings.HasPrefix(k, "workspace.scclabs.dev/") ||
		strings.Contains(k, ".workspace.scclabs.dev/") ||
		strings.HasPrefix(k, "pod-security.kubernetes.io/") ||
		strings.HasPrefix(k, "kubernetes.io/") ||
		strings.Contains(k, ".kubernetes.io/") ||
		strings.HasPrefix(k, "k8s.io/") ||
		strings.Contains(k, ".k8s.io/") ||
		strings.HasPrefix(k, "kueue.x-k8s.io/") ||
		strings.HasPrefix(k, "obs.scclabs.dev/") ||
		strings.HasPrefix(k, naming.PrefixGateway)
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

var workspaceConditionalNamespaceLabels = []string{
	naming.LabelNetworkIsolated,
	naming.LabelKueueManaged,
	naming.LabelObservabilityEnabled,
}

func workspaceNamespaceNeedsApply(desired, cur *corev1.Namespace, ws, orig *v1.Workspace) bool {
	if cur == nil {
		return true
	}
	if orig == nil || orig.Status.ObservedGeneration != ws.Generation {
		// Spec changed (e.g. removed custom namespaceMetadata key); run SSA so removed keys clear.
		return true
	}
	if !managedObjectMatches(desired, cur) {
		return true
	}
	for _, k := range workspaceConditionalNamespaceLabels {
		if _, want := desired.Labels[k]; !want {
			if _, have := cur.Labels[k]; have {
				return true
			}
		}
	}
	if _, want := desired.Annotations[naming.AnnotationHasSharedResources]; !want {
		if _, have := cur.Annotations[naming.AnnotationHasSharedResources]; have {
			return true
		}
	}
	return false
}

func (r *WorkspaceReconciler) ensureNamespaceWithAdopted(
	ctx context.Context, ws, orig *v1.Workspace, cfg *platform.Config, ns string,
) (bool, bool, error) {
	if isReservedOrSystemNamespace(ns, r.platformNamespace(), r.accountsNamespace(), r.managersNamespace(), cfg) {
		return false, false, &namespaceConflictError{ns: ns}
	}
	cur := &corev1.Namespace{}
	err := r.Get(ctx, types.NamespacedName{Name: ns}, cur)
	var adopted, hadShared bool
	var existing *corev1.Namespace
	switch {
	case err == nil:
		existing = cur
		hadShared = cur.Annotations[naming.AnnotationHasSharedResources] == valueTrue
		owner := cur.Labels[naming.LabelWorkspace]
		switch {
		case owner == ws.Name:
			adopted = cur.Annotations[naming.AnnotationAdopted] == valueTrue
		case owner == "" && ws.Spec.AdoptExistingNamespace:
			adopted = true
		default:
			return false, false, &namespaceConflictError{ns: ns}
		}
	case apierrors.IsNotFound(err):
		adopted = false
	default:
		return false, false, err
	}

	labels, annotations := r.buildWorkspaceNamespaceMeta(ws, cfg, adopted, hadShared)
	desired := &corev1.Namespace{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
		ObjectMeta: metav1.ObjectMeta{
			Name:        ns,
			Labels:      labels,
			Annotations: annotations,
		},
	}
	if !workspaceNamespaceNeedsApply(desired, existing, ws, orig) {
		return adopted, hadShared, nil
	}
	return adopted, hadShared, apply(ctx, r.Client, desired)
}

func (r *WorkspaceReconciler) buildWorkspaceNamespaceMeta(
	ws *v1.Workspace, cfg *platform.Config, adopted, hadShared bool,
) (map[string]string, map[string]string) {
	labels := map[string]string{}
	annotations := map[string]string{}
	if ws.Spec.NamespaceMetadata != nil {
		for k, v := range ws.Spec.NamespaceMetadata.Labels {
			if !isForbiddenNamespaceMetadataKey(k) {
				labels[k] = v
			}
		}
		for k, v := range ws.Spec.NamespaceMetadata.Annotations {
			if !isForbiddenNamespaceMetadataKey(k) {
				annotations[k] = v
			}
		}
	}

	maps.Copy(labels, workspaceLabels(ws))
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
	effectiveSuspend := ws.Spec.Suspend || r.isWorkspaceExpired(ws)
	if cfg != nil && cfg.Integrations.MetricsTenant && !effectiveSuspend {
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
	annotations[naming.AnnotationTrashRetention] = trashRetentionValue(ws, cfg)
	if adopted {
		annotations[naming.AnnotationAdopted] = valueTrue
	}
	hasSharedConfigured := len(cfg.SharedResources.ConfigMaps) > 0 || len(cfg.SharedResources.Secrets) > 0
	if hasSharedConfigured || hadShared {
		annotations[naming.AnnotationHasSharedResources] = valueTrue
	}
	return labels, annotations
}

func sharedResourceLabels(ws *v1.Workspace) map[string]string {
	lbls := workspaceLabels(ws)
	lbls[naming.LabelSharedResource] = valueTrue
	return lbls
}

func isManagedSharedResource(labels map[string]string, wsName string) bool {
	return labels[naming.LabelManagedBy] == naming.ManagedBy &&
		labels[naming.LabelWorkspace] == wsName &&
		labels[naming.LabelSharedResource] == valueTrue
}

func cloneByteMap(src map[string][]byte) map[string][]byte {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string][]byte, len(src))
	for k, v := range src {
		dst[k] = bytes.Clone(v)
	}
	return dst
}

func byteMapsEqual(a, b map[string][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		vb, ok := b[k]
		if !ok || !bytes.Equal(va, vb) {
			return false
		}
	}
	return true
}

func secretPayloadData(src *corev1.Secret) map[string][]byte {
	if len(src.Data) == 0 && len(src.StringData) == 0 {
		return nil
	}
	dst := cloneByteMap(src.Data)
	if len(src.StringData) > 0 {
		if dst == nil {
			dst = make(map[string][]byte, len(src.StringData))
		}
		for k, v := range src.StringData {
			dst[k] = []byte(v)
		}
	}
	return dst
}

func effectiveSecretType(t corev1.SecretType) corev1.SecretType {
	if t == "" {
		return corev1.SecretTypeOpaque
	}
	return t
}

func (r *WorkspaceReconciler) reconcileSharedResources(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string, hadShared bool,
) (time.Duration, error) {
	hasConfiguredCM := len(cfg.SharedResources.ConfigMaps) > 0
	hasConfiguredSec := len(cfg.SharedResources.Secrets) > 0
	if !hasConfiguredCM && !hasConfiguredSec && !hadShared {
		return 0, nil
	}
	if hasConfiguredCM || hadShared {
		desiredCMs, err := r.syncSharedConfigMaps(ctx, ws, cfg.SharedResources.ConfigMaps, ns)
		if err != nil {
			return 0, err
		}
		if err := r.pruneSharedConfigMaps(ctx, ws.Name, ns, desiredCMs); err != nil {
			return 0, err
		}
	}
	var requeue time.Duration
	if hasConfiguredSec || hadShared {
		var desiredSecrets map[string]struct{}
		var err error
		desiredSecrets, requeue, err = r.syncSharedSecrets(ctx, ws, cfg, cfg.SharedResources.Secrets, ns)
		if err != nil {
			return 0, err
		}
		if err := r.pruneSharedSecrets(ctx, ws.Name, ns, desiredSecrets); err != nil {
			return 0, err
		}
	}
	if !hasConfiguredCM && !hasConfiguredSec && hadShared {
		curNS := &corev1.Namespace{}
		if err := r.Get(ctx, types.NamespacedName{Name: ns}, curNS); err == nil {
			if patchErr := patchNamespaceLabelsAndAnnotations(ctx, r.Client, curNS, nil, map[string]string{
				naming.AnnotationHasSharedResources: "",
			}); patchErr != nil {
				return requeue, fmt.Errorf("clear shared resources annotation on Namespace %s: %w", ns, patchErr)
			}
		} else if !apierrors.IsNotFound(err) {
			return requeue, err
		}
	}
	return requeue, nil
}

func (r *WorkspaceReconciler) syncSharedConfigMaps(
	ctx context.Context, ws *v1.Workspace, refs []platform.SharedObjectRef, ns string,
) (map[string]struct{}, error) {
	log := logf.FromContext(ctx)
	reader := r.apiReader()
	platformNS := r.platformNamespace()
	desired := make(map[string]struct{}, len(refs))

	for _, ref := range refs {
		targetName := ref.EffectiveTargetName()
		if targetName == "" {
			continue
		}
		desired[targetName] = struct{}{}
		srcNS := ref.EffectiveNamespace(platformNS)
		src := &corev1.ConfigMap{}
		if err := reader.Get(ctx, types.NamespacedName{Namespace: srcNS, Name: ref.Name}, src); err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
				log.Info("Skipping unavailable shared ConfigMap", "workspace", ws.Name, "source", srcNS+"/"+ref.Name)
				recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonSharedResourceMissing, "SyncSharedResource",
					"Source ConfigMap %s/%s is unavailable", srcNS, ref.Name)
				continue
			}
			return desired, fmt.Errorf("get shared ConfigMap %s/%s: %w", srcNS, ref.Name, err)
		}

		labels := sharedResourceLabels(ws)
		data := maps.Clone(src.Data)
		binData := cloneByteMap(src.BinaryData)

		existing := &corev1.ConfigMap{}
		err := reader.Get(ctx, types.NamespacedName{Namespace: ns, Name: targetName}, existing)
		if apierrors.IsNotFound(err) {
			if createErr := r.Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: targetName, Namespace: ns, Labels: labels},
				Data:       data,
				BinaryData: binData,
			}); createErr != nil {
				return desired, fmt.Errorf("create shared ConfigMap %s/%s: %w", ns, targetName, createErr)
			}
			continue
		}
		if err != nil {
			return desired, err
		}
		if !isManagedSharedResource(existing.Labels, ws.Name) {
			log.Info("Skipping shared ConfigMap conflict with unmanaged object",
				"workspace", ws.Name, "namespace", ns, "configMap", targetName)
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonSharedResourceConflict, "SyncSharedResource",
				"ConfigMap %s/%s already exists and is not managed as a shared resource", ns, targetName)
			continue
		}
		if !maps.Equal(existing.Labels, labels) || !maps.Equal(existing.Data, data) || !byteMapsEqual(existing.BinaryData, binData) {
			existing.Labels = labels
			existing.Data = data
			existing.BinaryData = binData
			if updErr := r.Update(ctx, existing); updErr != nil {
				return desired, fmt.Errorf("update shared ConfigMap %s/%s: %w", ns, targetName, updErr)
			}
		}
	}
	return desired, nil
}

func (r *WorkspaceReconciler) syncSharedSecrets(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, refs []platform.SharedObjectRef, ns string,
) (map[string]struct{}, time.Duration, error) {
	log := logf.FromContext(ctx)
	reader := r.apiReader()
	platformNS := r.platformNamespace()
	desired := make(map[string]struct{}, len(refs))
	var blockedNames []string
	if cfg != nil {
		blockedNames = cfg.Security.BlockedSharedSecretNames
	}
	var requeue time.Duration

	for _, ref := range refs {
		targetName := ref.EffectiveTargetName()
		if targetName == "" {
			continue
		}
		desired[targetName] = struct{}{}
		srcNS := ref.EffectiveNamespace(platformNS)
		src := &corev1.Secret{}
		if err := reader.Get(ctx, types.NamespacedName{Namespace: srcNS, Name: ref.Name}, src); err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
				log.Info("Skipping unavailable shared Secret", "workspace", ws.Name, "source", srcNS+"/"+ref.Name)
				recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonSharedResourceMissing, "SyncSharedResource",
					"Source Secret %s/%s is unavailable", srcNS, ref.Name)
				continue
			}
			return desired, requeue, fmt.Errorf("get shared Secret %s/%s: %w", srcNS, ref.Name, err)
		}
		if blockErr := platform.ValidateSharedSecretSource(src, platformNS, blockedNames...); blockErr != nil {
			delete(desired, targetName)
			log.Info("Blocked unsafe shared Secret",
				"workspace", ws.Name, "source", srcNS+"/"+ref.Name, "reason", blockErr.Error())
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonSharedResourceBlocked, "SyncSharedResource",
				"Blocked mirroring Secret %s/%s: %s", srcNS, ref.Name, blockErr.Error())
			continue
		}

		labels := sharedResourceLabels(ws)
		var anns map[string]string
		if ref.AttachImagePullSecret {
			anns = map[string]string{annotationSharedAttachPullSecret: valueTrue}
		}
		data := secretPayloadData(src)
		secType := effectiveSecretType(src.Type)

		existing := &corev1.Secret{}
		err := reader.Get(ctx, types.NamespacedName{Namespace: ns, Name: targetName}, existing)
		wasAttached := false
		switch {
		case apierrors.IsNotFound(err):
			if createErr := r.Create(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: targetName, Namespace: ns, Labels: labels, Annotations: anns},
				Type:       secType,
				Data:       data,
			}); createErr != nil {
				return desired, requeue, fmt.Errorf("create shared Secret %s/%s: %w", ns, targetName, createErr)
			}
		case err != nil:
			return desired, requeue, err
		case !isManagedSharedResource(existing.Labels, ws.Name):
			log.Info("Skipping shared Secret conflict with unmanaged object",
				"workspace", ws.Name, "namespace", ns, "secret", targetName)
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonSharedResourceConflict, "SyncSharedResource",
				"Secret %s/%s already exists and is not managed as a shared resource", ns, targetName)
			continue
		default:
			wasAttached = existing.Annotations[annotationSharedAttachPullSecret] == valueTrue
			if effectiveSecretType(existing.Type) != secType {
				if delErr := client.IgnoreNotFound(r.Delete(ctx, existing)); delErr != nil {
					return desired, requeue, delErr
				}
				if createErr := r.Create(ctx, &corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: targetName, Namespace: ns, Labels: labels, Annotations: anns},
					Type:       secType,
					Data:       data,
				}); createErr != nil {
					return desired, requeue, fmt.Errorf("recreate shared Secret %s/%s: %w", ns, targetName, createErr)
				}
			} else if !maps.Equal(existing.Labels, labels) || !maps.Equal(existing.Annotations, anns) || !byteMapsEqual(existing.Data, data) {
				existing.Labels = labels
				existing.Annotations = anns
				existing.Data = data
				if updErr := r.Update(ctx, existing); updErr != nil {
					return desired, requeue, fmt.Errorf("update shared Secret %s/%s: %w", ns, targetName, updErr)
				}
			}
		}

		if ref.AttachImagePullSecret {
			saReq, saErr := ensureDefaultSAPullSecret(ctx, r.Client, reader, ns, targetName)
			if saErr != nil {
				return desired, requeue, fmt.Errorf("attach shared imagePullSecret %s/%s: %w", ns, targetName, saErr)
			}
			requeue = minPositiveDuration(requeue, saReq)
		} else if wasAttached {
			if rmErr := removeDefaultSAPullSecret(ctx, r.Client, reader, ns, targetName); rmErr != nil {
				return desired, requeue, fmt.Errorf("detach shared imagePullSecret %s/%s: %w", ns, targetName, rmErr)
			}
		}
	}
	return desired, requeue, nil
}

func (r *WorkspaceReconciler) pruneSharedConfigMaps(
	ctx context.Context, wsName, ns string, desired map[string]struct{},
) error {
	cmList := &corev1.ConfigMapList{}
	if err := r.apiReader().List(ctx, cmList,
		client.InNamespace(ns),
		client.MatchingLabels{
			naming.LabelManagedBy:      naming.ManagedBy,
			naming.LabelWorkspace:      wsName,
			naming.LabelSharedResource: valueTrue,
		},
	); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	for i := range cmList.Items {
		cm := &cmList.Items[i]
		if !isManagedSharedResource(cm.Labels, wsName) {
			continue
		}
		if _, keep := desired[cm.Name]; keep {
			continue
		}
		if err := client.IgnoreNotFound(r.Delete(ctx, cm)); err != nil {
			return err
		}
	}
	return nil
}

func (r *WorkspaceReconciler) pruneSharedSecrets(
	ctx context.Context, wsName, ns string, desired map[string]struct{},
) error {
	reader := r.apiReader()
	secList := &corev1.SecretList{}
	if err := reader.List(ctx, secList,
		client.InNamespace(ns),
		client.MatchingLabels{
			naming.LabelManagedBy:      naming.ManagedBy,
			naming.LabelWorkspace:      wsName,
			naming.LabelSharedResource: valueTrue,
		},
	); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	for i := range secList.Items {
		sec := &secList.Items[i]
		if !isManagedSharedResource(sec.Labels, wsName) {
			continue
		}
		if _, keep := desired[sec.Name]; keep {
			continue
		}
		if sec.Annotations[annotationSharedAttachPullSecret] == valueTrue {
			if err := removeDefaultSAPullSecret(ctx, r.Client, reader, ns, sec.Name); err != nil {
				return err
			}
		}
		if err := client.IgnoreNotFound(r.Delete(ctx, sec)); err != nil {
			return err
		}
	}
	return nil
}

func (r *WorkspaceReconciler) cleanupSharedResources(ctx context.Context, wsName, ns string) error {
	if err := r.pruneSharedConfigMaps(ctx, wsName, ns, nil); err != nil {
		return err
	}
	return r.pruneSharedSecrets(ctx, wsName, ns, nil)
}

// ensureDefaultServiceAccount disables automountServiceAccountToken on the
// workspace namespace's default ServiceAccount so tenant workloads do not
// receive an unnecessary Kubernetes API token by default.
func (r *WorkspaceReconciler) ensureDefaultServiceAccount(ctx context.Context, ns string) error {
	automount := false
	return applyIfChangedWithReader(ctx, r.Client, r.apiReader(), &corev1.ServiceAccount{
		TypeMeta:                     metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceAccount"},
		ObjectMeta:                   metav1.ObjectMeta{Name: defaultServiceAccount, Namespace: ns},
		AutomountServiceAccountToken: &automount,
	})
}

// ensureCSIMaskConfigMaps provisions immutable empty-file ConfigMaps declared in
// cfg.Storage.CSIConfigMasks (used by PodMutator to mask sensitive CSI driver
// config files inside tenant containers). Creates nothing when unconfigured.
func (r *WorkspaceReconciler) ensureCSIMaskConfigMaps(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string,
) error {
	if cfg == nil || len(cfg.Storage.CSIConfigMasks) == 0 {
		return nil
	}
	byName := make(map[string]map[string]string, len(cfg.Storage.CSIConfigMasks))
	order := make([]string, 0, len(cfg.Storage.CSIConfigMasks))
	for _, rule := range cfg.Storage.CSIConfigMasks {
		cmName := strings.TrimSpace(rule.ConfigMapName)
		if cmName == "" {
			continue
		}
		maskFile := strings.TrimSpace(rule.MaskFileName)
		if maskFile == "" {
			maskFile = "empty"
		}
		if _, ok := byName[cmName]; !ok {
			byName[cmName] = map[string]string{}
			order = append(order, cmName)
		}
		byName[cmName][maskFile] = ""
	}
	immutable := true
	labels := workspaceLabels(ws)
	for _, cmName := range order {
		if err := applyIfChangedWithReader(ctx, r.Client, r.apiReader(), &corev1.ConfigMap{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
			ObjectMeta: metav1.ObjectMeta{
				Name:      cmName,
				Namespace: ns,
				Labels:    labels,
			},
			Immutable: &immutable,
			Data:      byName[cmName],
		}); err != nil {
			return err
		}
	}
	return nil
}

func (r *WorkspaceReconciler) ensurePlatformClientRoleBinding(ctx context.Context, ws *v1.Workspace, ns string) error {
	// Pre-0.18 releases bound the static platform client via "<sa>-admin"; that
	// binding is now merged into workspace-platform-managers, so drop the legacy
	// copy on upgrade or it would keep granting workspace-admin after suspend.
	if legacy := strings.TrimSpace(r.PlatformClientSA); legacy != "" {
		legacyRB := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: legacy + "-admin", Namespace: ns}}
		if _, err := deleteIfPresentInCache(ctx, r.Client, legacyRB); err != nil {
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
		_, err := deleteIfPresentInCache(ctx, r.Client, rb)
		return err
	}
	_, err = applyIfChanged(ctx, r.Client, &rbacv1.RoleBinding{
		TypeMeta: metav1.TypeMeta{APIVersion: rbacAPIVersion, Kind: kindRoleBinding},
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
	return err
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

func (r *WorkspaceReconciler) detachOwnedChild(ctx context.Context, wsName string, obj client.Object) error {
	err := r.Get(ctx, types.NamespacedName{Name: obj.GetName()}, obj)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !ownedByWorkspace(obj, wsName) {
		return nil
	}
	return r.patchDetachChild(ctx, wsName, obj)
}

func (r *WorkspaceReconciler) patchDetachChild(ctx context.Context, wsName string, obj client.Object) error {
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
	return client.IgnoreNotFound(r.Patch(ctx, obj, client.MergeFrom(orig)))
}

func (r *WorkspaceReconciler) ownedChildExists(ctx context.Context, wsName string, obj client.Object) bool {
	if err := r.Get(ctx, types.NamespacedName{Name: obj.GetName()}, obj); err != nil {
		return false
	}
	return ownedByWorkspace(obj, wsName)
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
		if err := r.patchDetachChild(ctx, wsName, obj); err != nil {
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

func (r *WorkspaceReconciler) finalize(ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string) (bool, error) {
	log := logf.FromContext(ctx)

	cur := &corev1.Namespace{}
	nsErr := r.Get(ctx, types.NamespacedName{Name: ns}, cur)
	if nsErr != nil && !apierrors.IsNotFound(nsErr) {
		return false, nsErr
	}
	nsOwned := nsErr == nil && cur.Labels[naming.LabelWorkspace] == ws.Name
	adopted := nsOwned && cur.Annotations[naming.AnnotationAdopted] == valueTrue
	retainPolicy := !adopted && ws.Spec.DeletionPolicy != v1.DeletionDelete

	// Delete Workspace-created child CRs and wait for their finalizers, keeping
	// pre-existing adopted CRs owned until LabelWorkspace is cleared below.
	// On DeletionRetain, NamespaceNetwork and NamespaceQuota are preserved and
	// detached into standalone CRs after stripping Workspace governance labels.
	allGone, err := r.deleteFinalizeChildren(ctx, ws.Name, ns, retainPolicy)
	if err != nil || !allGone {
		return false, err
	}

	if nsOwned {
		if _, err := deleteIfPresentInCache(ctx, r.Client, &corev1.ResourceQuota{
			ObjectMeta: metav1.ObjectMeta{Name: naming.ResourceQuotaName, Namespace: ns},
		}); err != nil {
			return false, err
		}
		if err := r.deleteLegacyNetworkPolicies(ctx, ns); err != nil {
			return false, err
		}
	}

	if err := r.finalizeRegistryWithOptions(ctx, ws, ns, adopted || retainPolicy); err != nil {
		return false, err
	}
	if err := r.finalizeIdentity(ctx, ws, ns); err != nil {
		return false, err
	}
	if r.AccessDisabled {
		if err := r.finalizeAccessWhenDisabled(ctx, ws, cfg, ns, nsOwned); err != nil {
			return false, err
		}
	}

	if adopted {
		if err := r.finalizeAdoptedWorkspace(ctx, ws, ns, cur); err != nil {
			return false, err
		}
		log.Info("Cleaned up adopted Workspace Namespace without deleting it", "namespace", ns)
		return true, nil
	}
	if retainPolicy {
		if err := r.finalizeRetainedWorkspace(ctx, ws, ns, cur, nsOwned); err != nil {
			return false, err
		}
		log.Info("Retained Workspace Namespace with detached standalone network and quota policies", "namespace", ns)
		return true, nil
	}
	if err := r.finalizeDeletedWorkspace(ctx, ws, ns, cur, nsOwned); err != nil {
		return false, err
	}
	return true, nil
}

func workspaceChildObjects(ns string) []client.Object {
	return []client.Object{
		&v1.NamespaceQueue{ObjectMeta: metav1.ObjectMeta{Name: ns}},
		&v1.NamespaceQuota{ObjectMeta: metav1.ObjectMeta{Name: ns}},
		&v1.NamespaceNetwork{ObjectMeta: metav1.ObjectMeta{Name: ns}},
		&v1.NamespaceAccess{ObjectMeta: metav1.ObjectMeta{Name: ns}},
		&v1.NamespaceStorage{ObjectMeta: metav1.ObjectMeta{Name: ns}},
	}
}

func (r *WorkspaceReconciler) deleteFinalizeChildren(
	ctx context.Context, wsName, ns string, retainPolicy bool,
) (bool, error) {
	children := []client.Object{
		&v1.NamespaceQueue{ObjectMeta: metav1.ObjectMeta{Name: ns}},
	}
	if !retainPolicy {
		children = append(children,
			&v1.NamespaceQuota{ObjectMeta: metav1.ObjectMeta{Name: ns}},
			&v1.NamespaceNetwork{ObjectMeta: metav1.ObjectMeta{Name: ns}},
		)
	}
	if !r.AccessDisabled {
		children = append(children, &v1.NamespaceAccess{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	}
	if !r.StorageDisabled && !retainPolicy {
		children = append(children, &v1.NamespaceStorage{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	}
	allGone := true
	for _, child := range children {
		gone, err := r.deleteOwnedChild(ctx, wsName, child, false)
		if err != nil {
			return false, err
		}
		if !gone {
			allGone = false
		}
	}
	return allGone, nil
}

func (r *WorkspaceReconciler) finalizeDeletedWorkspace(
	ctx context.Context, ws *v1.Workspace, ns string, cur *corev1.Namespace, nsOwned bool,
) error {
	for _, child := range workspaceChildObjects(ns) {
		if _, err := r.deleteOwnedChild(ctx, ws.Name, child, true); err != nil {
			return err
		}
	}
	if nsOwned && cur.DeletionTimestamp.IsZero() {
		logf.FromContext(ctx).Info("Deleting Workspace Namespace", "namespace", ns)
		if err := r.Delete(ctx, cur); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return r.deleteOwnedBuildNamespace(ctx, ws, ns)
}

func (r *WorkspaceReconciler) finalizeAdoptedWorkspace(
	ctx context.Context, ws *v1.Workspace, ns string, cur *corev1.Namespace,
) error {
	if err := r.cleanupSharedResources(ctx, ws.Name, ns); err != nil {
		return err
	}
	if err := r.cleanupAdoptedNamespace(ctx, cur); err != nil {
		return err
	}
	for _, child := range workspaceChildObjects(ns) {
		if _, err := r.deleteOwnedChild(ctx, ws.Name, child, true); err != nil {
			return err
		}
	}
	return r.deleteOwnedBuildNamespace(ctx, ws, ns)
}

func (r *WorkspaceReconciler) finalizeRetainedWorkspace(
	ctx context.Context, ws *v1.Workspace, ns string, cur *corev1.Namespace, nsOwned bool,
) error {
	hasRetainedNetwork := r.ownedChildExists(ctx, ws.Name, &v1.NamespaceNetwork{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	if nsOwned {
		if err := r.cleanupSharedResources(ctx, ws.Name, ns); err != nil {
			return err
		}
		// Strip Workspace governance labels (including kueue-managed, webhook-mutate,
		// instance-type-policy, and workspace.scclabs.dev/name) before detaching
		// NamespaceNetwork and NamespaceQuota so the retained Namespace stays
		// cleanly isolated and quota-bound without broken Workspace/Kueue state.
		if err := r.cleanupRetainedNamespace(ctx, cur, hasRetainedNetwork); err != nil {
			return err
		}
	}
	detached := []client.Object{
		&v1.NamespaceNetwork{ObjectMeta: metav1.ObjectMeta{Name: ns}},
		&v1.NamespaceQuota{ObjectMeta: metav1.ObjectMeta{Name: ns}},
	}
	if !r.StorageDisabled {
		detached = append(detached, &v1.NamespaceStorage{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	}
	for _, child := range detached {
		if err := r.detachOwnedChild(ctx, ws.Name, child); err != nil {
			return err
		}
	}
	for _, child := range []client.Object{
		&v1.NamespaceQueue{ObjectMeta: metav1.ObjectMeta{Name: ns}},
		&v1.NamespaceAccess{ObjectMeta: metav1.ObjectMeta{Name: ns}},
	} {
		if _, err := r.deleteOwnedChild(ctx, ws.Name, child, true); err != nil {
			return err
		}
	}
	return r.deleteOwnedBuildNamespace(ctx, ws, ns)
}

func (r *WorkspaceReconciler) deleteOwnedBuildNamespace(ctx context.Context, ws *v1.Workspace, ns string) error {
	bns := naming.BuildNamespace(ns)
	buildNS := &corev1.Namespace{}
	if err := r.Get(ctx, types.NamespacedName{Name: bns}, buildNS); err != nil {
		return client.IgnoreNotFound(err)
	}
	if buildNS.Labels[naming.LabelBuildFor] != ws.Name && buildNS.Labels[naming.LabelWorkspace] != ws.Name {
		return nil
	}
	if buildNS.DeletionTimestamp.IsZero() {
		logf.FromContext(ctx).Info("Deleting Workspace build Namespace", "workspace", ws.Name, "namespace", bns)
		if err := r.Delete(ctx, buildNS); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

// finalizeAccessWhenDisabled cleans up Workspace-owned NamespaceAccess CRs and
// LabelAccessNamespace identities when the NamespaceAccess controller is disabled
// so Workspace deletion neither deadlocks on NamespaceAccess finalizers nor leaks
// active tenant ServiceAccounts/RoleBindings.
func (r *WorkspaceReconciler) finalizeAccessWhenDisabled(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string, nsOwned bool,
) error {
	na := &v1.NamespaceAccess{}
	naErr := r.Get(ctx, types.NamespacedName{Name: ns}, na)
	if naErr != nil && !apierrors.IsNotFound(naErr) && !meta.IsNoMatchError(naErr) {
		return naErr
	}
	naOwned := naErr == nil && ownedByWorkspace(na, ws.Name)
	if naOwned && na.Annotations[naming.AnnotationPreExistingChild] == valueTrue {
		// Pre-existing standalone NamespaceAccess will be detached without revoking its accounts.
		return nil
	}

	accountsNS := r.accountsNamespace()
	if !isReservedOrSystemNamespace(ns, r.platformNamespace(), accountsNS, r.managersNamespace(), cfg) && (nsOwned || naOwned) {
		if err := r.cleanupNamespaceAccessIdentities(ctx, ws.Name, accountsNS, ns, nsOwned); err != nil {
			return err
		}
	}
	if !naOwned {
		return nil
	}
	if controllerutil.ContainsFinalizer(na, naming.FinalizerNamespaceAccess) {
		controllerutil.RemoveFinalizer(na, naming.FinalizerNamespaceAccess)
		if err := client.IgnoreNotFound(r.Update(ctx, na)); err != nil {
			return err
		}
	}
	return client.IgnoreNotFound(r.Delete(ctx, na))
}

func (r *WorkspaceReconciler) cleanupNamespaceAccessIdentities(
	ctx context.Context, wsName, accountsNS, ns string, nsOwned bool,
) error {
	reader := r.apiReader()
	match := client.MatchingLabels{
		naming.LabelOwnerKind:       naming.OwnerKindNamespaceAccess,
		naming.LabelAccessNamespace: ns,
	}
	saList := &corev1.ServiceAccountList{}
	if err := reader.List(ctx, saList, client.InNamespace(accountsNS), match); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsForbidden(err) {
		return err
	}
	for i := range saList.Items {
		sa := &saList.Items[i]
		if !namespaceAccessOwned(sa.Labels, ns) {
			continue
		}
		if err := r.Delete(ctx, sa); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsForbidden(err) {
			return err
		}
	}
	if err := r.cleanupNamespaceAccessIssuerRBAC(ctx, reader, accountsNS, ns); err != nil {
		return err
	}
	if !nsOwned {
		return nil
	}
	return r.cleanupNamespaceAccessRoleBindings(ctx, reader, wsName, ns, match)
}

func (r *WorkspaceReconciler) cleanupNamespaceAccessIssuerRBAC(
	ctx context.Context, reader client.Reader, accountsNS, ns string,
) error {
	issuerName := naming.NamespaceIssuerRoleName(ns)
	if issuerName == "" {
		return nil
	}
	for _, obj := range []client.Object{&rbacv1.RoleBinding{}, &rbacv1.Role{}} {
		err := reader.Get(ctx, types.NamespacedName{Namespace: accountsNS, Name: issuerName}, obj)
		if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
			continue
		}
		if err != nil {
			return err
		}
		if !namespaceAccessOwned(obj.GetLabels(), ns) {
			continue
		}
		if delErr := r.Delete(ctx, obj); delErr != nil && !apierrors.IsNotFound(delErr) && !apierrors.IsForbidden(delErr) {
			return delErr
		}
	}
	return nil
}

func (r *WorkspaceReconciler) cleanupNamespaceAccessRoleBindings(
	ctx context.Context, reader client.Reader, wsName, ns string, match client.MatchingLabels,
) error {
	rbList := &rbacv1.RoleBindingList{}
	if err := reader.List(ctx, rbList, client.InNamespace(ns), match); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	for i := range rbList.Items {
		rb := &rbList.Items[i]
		if !namespaceAccessOwned(rb.Labels, ns) {
			continue
		}
		if err := r.Delete(ctx, rb); err != nil && !apierrors.IsNotFound(err) {
			logf.FromContext(ctx).Error(err, "Failed to delete NamespaceAccess RoleBinding during Workspace finalize",
				"workspace", wsName, "namespace", ns, "roleBinding", rb.Name)
			return err
		}
	}
	return nil
}

func (r *WorkspaceReconciler) cleanupAdoptedNamespace(ctx context.Context, cur *corev1.Namespace) error {
	return r.cleanupRetainedNamespace(ctx, cur, false)
}

func (r *WorkspaceReconciler) cleanupRetainedNamespace(
	ctx context.Context, cur *corev1.Namespace, keepNetworkIsolated bool,
) error {
	// Strip Workspace-managed labels and annotations while preserving user labels and the Namespace itself.
	orig := cur.DeepCopy()
	for _, k := range []string{
		naming.LabelManagedBy,
		naming.LabelWorkspace,
		naming.LabelInstanceTypePolicy,
		naming.LabelWebhookMutate,
		naming.LabelSecurityPolicy,
		naming.LabelKueueManaged,
		naming.LabelDefaultQueue,
		naming.LabelDefaultInstanceType,
		naming.LabelDefaultMaxExecTimeOnDemand,
		naming.LabelDefaultMaxExecTimeSpot,
		naming.LabelObservabilityEnabled,
	} {
		delete(cur.Labels, k)
	}
	if !keepNetworkIsolated {
		delete(cur.Labels, naming.LabelNetworkIsolated)
	}
	for _, k := range []string{
		naming.AnnotationTrashRetention,
		naming.AnnotationAdopted,
		naming.AnnotationHasSharedResources,
	} {
		delete(cur.Annotations, k)
	}
	if maps.Equal(orig.Labels, cur.Labels) && maps.Equal(orig.Annotations, cur.Annotations) {
		return nil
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

type conditionTuple struct {
	present bool
	status  metav1.ConditionStatus
	reason  string
	message string
	gen     int64
}

func findConditionTuple(conds []metav1.Condition, condType string) conditionTuple {
	c := meta.FindStatusCondition(conds, condType)
	if c == nil {
		return conditionTuple{}
	}
	return conditionTuple{
		present: true,
		status:  c.Status,
		reason:  c.Reason,
		message: c.Message,
		gen:     c.ObservedGeneration,
	}
}

func ownedByAnyWorkspace(obj client.Object) bool {
	if obj == nil {
		return false
	}
	ref := metav1.GetControllerOf(obj)
	return ref != nil && ref.Kind == naming.OwnerKindWorkspace && ref.Name != ""
}

func childDriftChanged(oldObj, newObj client.Object) bool {
	if oldObj == nil || newObj == nil {
		return true
	}
	return oldObj.GetGeneration() != newObj.GetGeneration() ||
		oldObj.GetDeletionTimestamp().IsZero() != newObj.GetDeletionTimestamp().IsZero() ||
		!maps.Equal(oldObj.GetLabels(), newObj.GetLabels()) ||
		!maps.Equal(oldObj.GetAnnotations(), newObj.GetAnnotations()) ||
		!equality.Semantic.DeepEqual(oldObj.GetOwnerReferences(), newObj.GetOwnerReferences())
}

func childStatusChanged(oldObj, newObj client.Object) bool {
	switch o := oldObj.(type) {
	case *v1.NamespaceNetwork:
		n, ok := newObj.(*v1.NamespaceNetwork)
		return !ok || o.Status.ObservedGeneration != n.Status.ObservedGeneration ||
			findConditionTuple(o.Status.Conditions, v1.ConditionReady) != findConditionTuple(n.Status.Conditions, v1.ConditionReady)
	case *v1.NamespaceQuota:
		n, ok := newObj.(*v1.NamespaceQuota)
		return !ok || o.Status.ObservedGeneration != n.Status.ObservedGeneration ||
			findConditionTuple(o.Status.Conditions, v1.ConditionReady) != findConditionTuple(n.Status.Conditions, v1.ConditionReady)
	case *v1.NamespaceAccess:
		n, ok := newObj.(*v1.NamespaceAccess)
		return !ok || o.Status.ObservedGeneration != n.Status.ObservedGeneration ||
			findConditionTuple(o.Status.Conditions, v1.ConditionReady) != findConditionTuple(n.Status.Conditions, v1.ConditionReady)
	case *v1.NamespaceQueue:
		n, ok := newObj.(*v1.NamespaceQueue)
		return !ok || o.Status.ObservedGeneration != n.Status.ObservedGeneration ||
			o.Status.ClusterQueue != n.Status.ClusterQueue ||
			o.Status.LocalQueue != n.Status.LocalQueue ||
			findConditionTuple(o.Status.Conditions, v1.ConditionReady) != findConditionTuple(n.Status.Conditions, v1.ConditionReady) ||
			findConditionTuple(o.Status.Conditions, v1.ConditionQueues) != findConditionTuple(n.Status.Conditions, v1.ConditionQueues) ||
			!equality.Semantic.DeepEqual(o.Status.Queues, n.Status.Queues) ||
			!equality.Semantic.DeepEqual(o.Status.AllocatedGPUs, n.Status.AllocatedGPUs)
	default:
		return true
	}
}

func workspaceChildWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return ownedByAnyWorkspace(e.Object) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return ownedByAnyWorkspace(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !ownedByAnyWorkspace(e.ObjectOld) && !ownedByAnyWorkspace(e.ObjectNew) {
				return false
			}
			return childDriftChanged(e.ObjectOld, e.ObjectNew) || childStatusChanged(e.ObjectOld, e.ObjectNew)
		},
	}
}

func (r *WorkspaceReconciler) childWatchHandler() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if ref := metav1.GetControllerOf(e.Object); ref != nil && ref.Kind == naming.OwnerKindWorkspace {
				r.markStatusOnly(ref.Name)
				q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
			}
		},
		UpdateFunc: func(_ context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			ref := metav1.GetControllerOf(e.ObjectNew)
			if ref == nil || ref.Kind != naming.OwnerKindWorkspace {
				ref = metav1.GetControllerOf(e.ObjectOld)
			}
			if ref == nil || ref.Kind != naming.OwnerKindWorkspace {
				return
			}
			if childDriftChanged(e.ObjectOld, e.ObjectNew) {
				r.markNeedsFull(ref.Name)
			} else {
				r.markStatusOnly(ref.Name)
			}
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
		},
		DeleteFunc: func(_ context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if ref := metav1.GetControllerOf(e.Object); ref != nil && ref.Kind == naming.OwnerKindWorkspace {
				r.markNeedsFull(ref.Name)
				q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
			}
		},
	}
}

// templateGenerationPredicate reacts to WorkspaceTemplate default changes.
var templateGenerationPredicate = predicate.GenerationChangedPredicate{}

// workspacesUsingTemplate enqueues Continuous-sync workspaces referencing the
// changed WorkspaceTemplate. Once-sync workspaces keep their applied defaults.
func (r *WorkspaceReconciler) workspacesUsingTemplate(
	ctx context.Context, c client.Reader, name string,
) []reconcile.Request {
	list := &v1.WorkspaceList{}
	if err := c.List(ctx, list, client.MatchingFields{IndexTemplateRefName: name}); err != nil {
		// Field index unavailable (e.g. unit tests): fall back to a full scan.
		list = &v1.WorkspaceList{}
		if err := c.List(ctx, list); err != nil {
			return nil
		}
	}
	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		ws := &list.Items[i]
		if ws.Spec.TemplateRef == nil || ws.Spec.TemplateRef.Name != name {
			continue
		}
		if ws.Spec.TemplateRef.SyncPolicy != v1.TemplateSyncContinuous {
			continue
		}
		r.markNeedsFull(ws.Name)
		out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: ws.Name}})
	}
	return out
}

func (r *WorkspaceReconciler) platformOrSharedConfigMapPredicate(platformNS string) predicate.Predicate {
	matches := func(o client.Object) bool {
		if o == nil || o.GetNamespace() != platformNS {
			return false
		}
		return o.GetName() == platform.ConfigMapName || r.isSharedSourceConfigMap(o.GetNamespace(), o.GetName())
	}
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return matches(e.Object) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return matches(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !matches(e.ObjectNew) && !matches(e.ObjectOld) {
				return false
			}
			oldCM, okOld := e.ObjectOld.(*corev1.ConfigMap)
			newCM, okNew := e.ObjectNew.(*corev1.ConfigMap)
			if !okOld || !okNew {
				return true
			}
			return !maps.Equal(oldCM.Data, newCM.Data) || !byteMapsEqual(oldCM.BinaryData, newCM.BinaryData)
		},
	}
}

func (r *WorkspaceReconciler) sharedSourceSecretPredicate(platformNS string) predicate.Predicate {
	matches := func(o client.Object) bool {
		return o != nil && o.GetNamespace() == platformNS && r.isSharedSourceSecret(o.GetNamespace(), o.GetName())
	}
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return matches(e.Object) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return matches(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !matches(e.ObjectNew) && !matches(e.ObjectOld) {
				return false
			}
			oldSec, okOld := e.ObjectOld.(*corev1.Secret)
			newSec, okNew := e.ObjectNew.(*corev1.Secret)
			if !okOld || !okNew {
				return true
			}
			return oldSec.Type != newSec.Type ||
				oldSec.Labels[naming.LabelShareable] != newSec.Labels[naming.LabelShareable] ||
				!byteMapsEqual(oldSec.Data, newSec.Data)
		},
	}
}

func (r *WorkspaceReconciler) sharedSourceSecretTypedPredicate(platformNS string) predicate.TypedPredicate[*corev1.Secret] {
	matches := func(s *corev1.Secret) bool {
		return s != nil && s.Namespace == platformNS && r.isSharedSourceSecret(s.Namespace, s.Name)
	}
	return predicate.TypedFuncs[*corev1.Secret]{
		CreateFunc:  func(e event.TypedCreateEvent[*corev1.Secret]) bool { return matches(e.Object) },
		DeleteFunc:  func(e event.TypedDeleteEvent[*corev1.Secret]) bool { return matches(e.Object) },
		GenericFunc: func(event.TypedGenericEvent[*corev1.Secret]) bool { return false },
		UpdateFunc: func(e event.TypedUpdateEvent[*corev1.Secret]) bool {
			if !matches(e.ObjectNew) && !matches(e.ObjectOld) {
				return false
			}
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return true
			}
			return e.ObjectOld.Type != e.ObjectNew.Type ||
				e.ObjectOld.Labels[naming.LabelShareable] != e.ObjectNew.Labels[naming.LabelShareable] ||
				!byteMapsEqual(e.ObjectOld.Data, e.ObjectNew.Data)
		},
	}
}

func (r *WorkspaceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.RESTMapper == nil {
		r.RESTMapper = mgr.GetRESTMapper()
	}
	platformNS := r.platformNamespace()
	initCfg, _ := platform.Load(context.Background(), mgr.GetAPIReader(), platformNS)
	if initCfg != nil {
		r.updateSharedSourceWatchSets(initCfg)
	}

	byWorkspaceLabel := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		if w := o.GetLabels()[naming.LabelWorkspace]; w != "" {
			r.markNeedsFull(w)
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
		for i := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: list.Items[i].Name}})
		}
		return out
	}
	allWorkspacesFull := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		r.markAllNeedsFull()
		return workspaceRequests(ctx)
	})
	platformOrSharedCMChanged := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		if o != nil && o.GetNamespace() == platformNS && o.GetName() == platform.ConfigMapName {
			if r.Config != nil {
				r.Config.Invalidate()
				if updatedCfg, err := r.Config.Get(ctx); err == nil {
					r.updateSharedSourceWatchSets(updatedCfg)
				}
			}
			r.configGen.Add(1)
		}
		r.markAllNeedsFull()
		return workspaceRequests(ctx)
	})

	childHandler := r.childWatchHandler()
	childPred := builder.WithPredicates(workspaceChildWatchPredicate())
	templateChanged := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		if o == nil {
			return nil
		}
		return r.workspacesUsingTemplate(ctx, mgr.GetClient(), o.GetName())
	})

	b := ctrl.NewControllerManagedBy(mgr).
		For(&v1.Workspace{}, builder.WithPredicates(specOrDeletionPredicate)).
		Watches(&v1.NamespaceNetwork{}, childHandler, childPred).
		Watches(&v1.NamespaceQuota{}, childHandler, childPred).
		Watches(&v1.NamespaceQueue{}, childHandler, childPred)
	if !r.AccessDisabled {
		b = b.Watches(&v1.NamespaceAccess{}, childHandler, childPred)
	}
	if !r.StorageDisabled {
		b = b.Watches(&v1.NamespaceStorage{}, childHandler, childPred)
	}
	b = b.
		Watches(&v1.WorkspaceTemplate{}, templateChanged, builder.WithPredicates(templateGenerationPredicate)).
		Watches(&corev1.Namespace{}, byWorkspaceLabel, managed).
		Watches(&corev1.ServiceAccount{}, allWorkspacesFull, builder.WithPredicates(platformSAPredicate(r.managersNamespace()))).
		Watches(&corev1.ConfigMap{}, platformOrSharedCMChanged, builder.WithPredicates(r.platformOrSharedConfigMapPredicate(platformNS)))
	if r.SharedSecretCache != nil {
		allWorkspacesForSecret := handler.TypedEnqueueRequestsFromMapFunc(func(ctx context.Context, _ *corev1.Secret) []reconcile.Request {
			r.markAllNeedsFull()
			return workspaceRequests(ctx)
		})
		b = b.WatchesRawSource(source.Kind(
			r.SharedSecretCache,
			&corev1.Secret{},
			allWorkspacesForSecret,
			r.sharedSourceSecretTypedPredicate(platformNS),
		))
	} else {
		b = b.Watches(&corev1.Secret{}, allWorkspacesFull, builder.WithPredicates(r.sharedSourceSecretPredicate(platformNS)))
	}

	if initCfg != nil && initCfg.Integrations.MetricsTenant && metricsTenantInstalled(r.restMapper()) {
		byMetricsTenant := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
			if o.GetNamespace() == "" {
				return nil
			}
			nsObj := &corev1.Namespace{}
			if err := mgr.GetClient().Get(ctx, types.NamespacedName{Name: o.GetNamespace()}, nsObj); err != nil {
				return nil
			}
			if wsName := nsObj.Labels[naming.LabelWorkspace]; wsName != "" {
				r.markStatusOnly(wsName)
				return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: wsName}}}
			}
			return nil
		})
		b = b.Watches(metricsTenantObject(), byMetricsTenant, builder.WithPredicates(metricsTenantPredicate(false)))
		r.metricsTenantWatched = true
	}

	return b.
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
