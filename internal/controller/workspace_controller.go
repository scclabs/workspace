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
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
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
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
	"github.com/scclabs/workspace/pkg/registry"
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
	kindNamespace                    = "Namespace"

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
	// RegistryDisabled is true when the NamespaceRegistry controller is disabled via --controllers.
	RegistryDisabled bool
	// ObservabilityDisabled is true when the NamespaceObservability controller is disabled via --controllers.
	ObservabilityDisabled bool
	// SyncDisabled is true when the NamespaceSync controller is disabled via --controllers.
	SyncDisabled bool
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
	// BillingSampleInterval optionally overrides the steady-state requeue cadence
	// used to accrue spec.billing usage. Defaults to one minute.
	BillingSampleInterval time.Duration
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
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespacenetworks;namespacequotas;namespacequeues;namespaceaccesses;namespacestorages;namespaceregistries;namespaceobservabilities,verbs=get;list;watch;create;update;patch;delete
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
	effectiveSuspend := ws.Spec.Suspend || expired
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
		if effectiveSuspend || isWorkspaceBudgetSuspended(ws) {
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

func deleteWorkspaceMetrics(name string) {
	metrics.DeleteWorkspace(name)
	metrics.DeleteExpired(name)
	metrics.DeleteBudgetUtilization(name)
	metrics.DeleteComputeGPUSeconds(name)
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
	if !r.RegistryDisabled {
		b = b.Watches(&v1.NamespaceRegistry{}, childHandler, childPred)
	}
	if !r.ObservabilityDisabled {
		b = b.Watches(&v1.NamespaceObservability{}, childHandler, childPred)
	}
	b = b.
		Watches(&v1.WorkspaceTemplate{}, templateChanged, builder.WithPredicates(templateGenerationPredicate)).
		Watches(&corev1.Namespace{}, byWorkspaceLabel, managed).
		Watches(&corev1.ServiceAccount{}, allWorkspacesFull, builder.WithPredicates(platformSAPredicate(r.managersNamespace()))).
		Watches(&corev1.ConfigMap{}, platformOrSharedCMChanged, builder.WithPredicates(r.platformOrSharedConfigMapPredicate(platformNS)))
	if r.SyncDisabled {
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
	}

	if r.ObservabilityDisabled && initCfg != nil && initCfg.Integrations.MetricsTenant && metricsTenantInstalled(r.restMapper()) {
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

// storageClassAddedOrRemoved passes StorageClass create/delete events only; the
// storagePools allowlist depends on which classes exist, not on their contents.
var storageClassAddedOrRemoved = predicate.Funcs{
	UpdateFunc: func(event.UpdateEvent) bool { return false },
}

func statusPatch(orig client.Object) client.Patch {
	return client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})
}
