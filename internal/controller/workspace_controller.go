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
	"maps"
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
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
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
)

type workspaceSyncState struct {
	synced     bool
	needsFull  bool
	statusOnly bool
	configGen  uint64
	suspended  bool
	frozen     bool
	generation int64
	namespace  string
}

// WorkspaceReconciler manages the Workspace Namespace lifecycle, security
// baseline, platform manager RoleBinding, shared platform ConfigMaps/Secrets,
// and in-process stateless projection stages for network isolation,
// ResourceQuota/LimitRange, three-tier Kueue queues, and managed RoleBinding
// TTL/expiry lifecycle.
type WorkspaceReconciler struct {
	client.Client
	// APIReader reads objects outside the label-filtered cache.
	APIReader  client.Reader
	Scheme     *runtime.Scheme
	RESTMapper meta.RESTMapper
	Config     *platform.Loader
	Recorder   events.EventRecorder
	// Catalog optionally supplies the lock-free hardware snapshot published by CohortProjectionReconciler.
	Catalog *ClusterHardwareCatalog
	// Kueue is false when the cluster serves no Kueue v1beta2 API or --enable-kueue=false.
	Kueue bool
	// ResourcePoolEnabled mirrors --enable-resourcepool-controller.
	ResourcePoolEnabled bool
	// NetworkDisabled is true when the network stage is disabled via --controllers.
	NetworkDisabled bool
	// QuotaDisabled is true when the quota stage is disabled via --controllers.
	QuotaDisabled bool
	// QueueDisabled is true when the queue stage is disabled via --controllers.
	QueueDisabled bool
	// SyncDisabled is true when the NamespaceSync controller is disabled via --controllers.
	SyncDisabled bool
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
	// ShardID and ShardCount partition Workspace ownership across horizontal shards.
	ShardID    int
	ShardCount int
	// SharedSecretCache optionally supplies a namespace+shareable-label-scoped cache
	// for watching platform sharedResources source Secrets without widening the main Secret cache.
	SharedSecretCache cache.Cache
	// Now overrides time.Now in tests.
	Now func() time.Time

	configGen       atomic.Uint64
	stateMu         sync.Mutex
	syncState       map[string]workspaceSyncState
	gpuAccrual      map[string]gpuAccrualSample
	sharedWatchSets sharedSourceWatchSets
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces/finalizers,verbs=update
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspacetemplates;resourcepools,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=namespaces;secrets;configmaps;resourcequotas;limitranges,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups="",resources=nodes;pods,verbs=get;list;watch
// +kubebuilder:rbac:groups=storage.k8s.io,resources=storageclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cilium.io,resources=ciliumnetworkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=k8s.cni.cncf.io,resources=multi-networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=referencegrants,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=clusterqueues;localqueues,verbs=get;list;watch;create;update;patch;delete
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

func (r *WorkspaceReconciler) clearWorkspaceState(wsName string) string {
	r.stateMu.Lock()
	ns := r.syncState[wsName].namespace
	delete(r.syncState, wsName)
	delete(r.gpuAccrual, wsName)
	r.stateMu.Unlock()
	return ns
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
		namespace:  ws.Status.Namespace,
	}
	r.stateMu.Unlock()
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
			ns := r.clearWorkspaceState(req.Name)
			if ns == "" {
				ns = req.Name
			}
			deleteWorkspaceMetrics(req.Name, ns)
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
			deleteWorkspaceMetrics(ws.Name, ns)
			return ctrl.Result{}, nil
		}
		if err := r.finalize(ctx, ws, cfg, ns); err != nil {
			return ctrl.Result{}, err
		}
		r.clearWorkspaceState(ws.Name)
		deleteWorkspaceMetrics(ws.Name, ns)
		base := ws.DeepCopy()
		controllerutil.RemoveFinalizer(ws, naming.FinalizerWorkspace)
		return ctrl.Result{}, r.Patch(ctx, ws, client.MergeFrom(base))
	}
	if !controllerutil.ContainsFinalizer(ws, naming.FinalizerWorkspace) {
		base := ws.DeepCopy()
		controllerutil.AddFinalizer(ws, naming.FinalizerWorkspace)
		if err := r.Patch(ctx, ws, client.MergeFrom(base)); err != nil {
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

	allReady, effectiveSuspend, requeueAfter, err := r.reconcileWorkspace(
		ctx, ws, orig, cfg, ns, effectiveSuspend, accessFrozen, ttlRequeue)
	if err != nil {
		metrics.ObserveWorkspace(ws.Name, false, nil)
		return r.handleReconcileError(ctx, ws, orig, err)
	}
	r.recordFullSync(ws, cfgGen, effectiveSuspend, accessFrozen)

	if allReady {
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
		reason := "StageNotReady"
		msg := "one or more workspace stages are not ready"
		for _, ct := range []string{v1.ConditionNetwork, v1.ConditionQuota, v1.ConditionQueues} {
			if c := meta.FindStatusCondition(ws.Status.Conditions, ct); c != nil && c.Status == metav1.ConditionFalse {
				reason = c.Reason
				msg = c.Message
				break
			}
		}
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, reason, msg)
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

func deleteWorkspaceMetrics(name, ns string) {
	metrics.DeleteWorkspace(name)
	metrics.DeleteExpired(name)
	metrics.DeleteComputeGPUSeconds(name)
	if ns != "" {
		metrics.DeleteNamespaceQueue(ns)
	}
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

func isManagedByWorkspace(o client.Object) bool {
	return o != nil && o.GetLabels()[naming.LabelManagedBy] == naming.ManagedBy
}

func workspaceNameForObject(ctx context.Context, c client.Reader, o client.Object) string {
	if o == nil {
		return ""
	}
	if w := o.GetLabels()[naming.LabelWorkspace]; w != "" {
		return w
	}
	for _, ref := range o.GetOwnerReferences() {
		if ref.Kind == naming.OwnerKindWorkspace && ref.Name != "" {
			return ref.Name
		}
	}
	nsName := o.GetNamespace()
	if nsName == "" {
		nsName = o.GetLabels()[naming.LabelQueueNamespace]
	}
	if nsName != "" && c != nil {
		ns := &corev1.Namespace{}
		if err := c.Get(ctx, types.NamespacedName{Name: nsName}, ns); err == nil {
			return ns.Labels[naming.LabelWorkspace]
		}
	}
	return ""
}

func roleBindingWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return isManagedByWorkspace(e.Object) && e.Object.GetName() != naming.PlatformManagersRoleBindingName
		},
		DeleteFunc:  func(e event.DeleteEvent) bool { return isManagedByWorkspace(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldRB, ok1 := e.ObjectOld.(*rbacv1.RoleBinding)
			newRB, ok2 := e.ObjectNew.(*rbacv1.RoleBinding)
			if !ok1 || !ok2 {
				return false
			}
			if !isManagedByWorkspace(oldRB) && !isManagedByWorkspace(newRB) {
				return false
			}
			return oldRB.DeletionTimestamp.IsZero() != newRB.DeletionTimestamp.IsZero() ||
				oldRB.Annotations[naming.AnnotationExpiresAt] != newRB.Annotations[naming.AnnotationExpiresAt] ||
				!maps.Equal(oldRB.Labels, newRB.Labels) ||
				oldRB.RoleRef != newRB.RoleRef ||
				!equality.Semantic.DeepEqual(oldRB.Subjects, newRB.Subjects)
		},
	}
}

func networkPolicyWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(e event.DeleteEvent) bool { return isManagedByWorkspace(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNP, ok1 := e.ObjectOld.(*networkingv1.NetworkPolicy)
			newNP, ok2 := e.ObjectNew.(*networkingv1.NetworkPolicy)
			if !ok1 || !ok2 {
				return false
			}
			if !isManagedByWorkspace(oldNP) && !isManagedByWorkspace(newNP) {
				return false
			}
			return oldNP.DeletionTimestamp.IsZero() != newNP.DeletionTimestamp.IsZero() ||
				!maps.Equal(oldNP.Labels, newNP.Labels) ||
				!equality.Semantic.DeepEqual(oldNP.Spec, newNP.Spec)
		},
	}
}

func resourceQuotaWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(e event.DeleteEvent) bool { return isManagedByWorkspace(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldRQ, ok1 := e.ObjectOld.(*corev1.ResourceQuota)
			newRQ, ok2 := e.ObjectNew.(*corev1.ResourceQuota)
			if !ok1 || !ok2 {
				return false
			}
			if !isManagedByWorkspace(oldRQ) && !isManagedByWorkspace(newRQ) {
				return false
			}
			// Ignore status-only ResourceQuota updates (Pod create/delete churn).
			return oldRQ.DeletionTimestamp.IsZero() != newRQ.DeletionTimestamp.IsZero() ||
				!maps.Equal(oldRQ.Labels, newRQ.Labels) ||
				!equality.Semantic.DeepEqual(oldRQ.Spec, newRQ.Spec)
		},
	}
}

func limitRangeWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(e event.DeleteEvent) bool { return isManagedByWorkspace(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldLR, ok1 := e.ObjectOld.(*corev1.LimitRange)
			newLR, ok2 := e.ObjectNew.(*corev1.LimitRange)
			if !ok1 || !ok2 {
				return false
			}
			if !isManagedByWorkspace(oldLR) && !isManagedByWorkspace(newLR) {
				return false
			}
			return oldLR.DeletionTimestamp.IsZero() != newLR.DeletionTimestamp.IsZero() ||
				!maps.Equal(oldLR.Labels, newLR.Labels) ||
				!equality.Semantic.DeepEqual(oldLR.Spec, newLR.Spec)
		},
	}
}

func clusterQueueWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(e event.DeleteEvent) bool { return isManagedByWorkspace(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldCQ, ok1 := e.ObjectOld.(*unstructured.Unstructured)
			newCQ, ok2 := e.ObjectNew.(*unstructured.Unstructured)
			if !ok1 || !ok2 {
				return false
			}
			if !isManagedByWorkspace(oldCQ) && !isManagedByWorkspace(newCQ) {
				return false
			}
			if oldCQ.GetGeneration() != newCQ.GetGeneration() ||
				oldCQ.GetDeletionTimestamp().IsZero() != newCQ.GetDeletionTimestamp().IsZero() ||
				!maps.Equal(oldCQ.GetLabels(), newCQ.GetLabels()) {
				return true
			}
			// StripClusterQueueCacheTransform retains only flavorsUsage and flavorsReservation in status.
			oldUsage, _, _ := unstructured.NestedFieldNoCopy(oldCQ.Object, naming.KeyStatus, "flavorsUsage")
			newUsage, _, _ := unstructured.NestedFieldNoCopy(newCQ.Object, naming.KeyStatus, "flavorsUsage")
			if !equality.Semantic.DeepEqual(oldUsage, newUsage) {
				return true
			}
			oldRes, _, _ := unstructured.NestedFieldNoCopy(oldCQ.Object, naming.KeyStatus, "flavorsReservation")
			newRes, _, _ := unstructured.NestedFieldNoCopy(newCQ.Object, naming.KeyStatus, "flavorsReservation")
			return !equality.Semantic.DeepEqual(oldRes, newRes)
		},
	}
}

func localQueueWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(e event.DeleteEvent) bool { return isManagedByWorkspace(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return false
			}
			if !isManagedByWorkspace(e.ObjectOld) && !isManagedByWorkspace(e.ObjectNew) {
				return false
			}
			return e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() ||
				e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero() ||
				!maps.Equal(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels())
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

	byWorkspaceChild := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		w := workspaceNameForObject(ctx, mgr.GetClient(), o)
		if w != "" && ShardFor(w, r.ShardID, r.ShardCount) {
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
			name := list.Items[i].Name
			if !ShardFor(name, r.ShardID, r.ShardCount) {
				continue
			}
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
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

	b := ctrl.NewControllerManagedBy(mgr).
		For(&v1.Workspace{}, builder.WithPredicates(ShardPredicate(r.ShardID, r.ShardCount), specOrDeletionPredicate)).
		Watches(&corev1.Namespace{}, byWorkspaceChild, managed).
		Watches(&corev1.ServiceAccount{}, allWorkspacesFull, builder.WithPredicates(platformSAPredicate(r.managersNamespace()))).
		Watches(&corev1.ConfigMap{}, platformOrSharedCMChanged, builder.WithPredicates(r.platformOrSharedConfigMapPredicate(platformNS))).
		Watches(&rbacv1.RoleBinding{}, byWorkspaceChild, builder.WithPredicates(roleBindingWatchPredicate()))
	if !r.NetworkDisabled {
		b = b.Watches(&networkingv1.NetworkPolicy{}, byWorkspaceChild, builder.WithPredicates(networkPolicyWatchPredicate()))
	}
	if !r.QuotaDisabled {
		b = b.Watches(&corev1.ResourceQuota{}, byWorkspaceChild, builder.WithPredicates(resourceQuotaWatchPredicate())).
			Watches(&corev1.LimitRange{}, byWorkspaceChild, builder.WithPredicates(limitRangeWatchPredicate()))
	}
	if r.Kueue && !r.QueueDisabled {
		b = b.Watches(unstructuredCacheKey(kf.ClusterQueueGVK), byWorkspaceChild, builder.WithPredicates(clusterQueueWatchPredicate())).
			Watches(unstructuredCacheKey(kf.LocalQueueGVK), byWorkspaceChild, builder.WithPredicates(localQueueWatchPredicate()))
	}
	if r.Catalog != nil && !r.QueueDisabled {
		b = b.WatchesRawSource(source.Channel(r.Catalog.Subscribe(), allWorkspacesFull))
	}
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

	return b.
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("workspace").
		Complete(r)
}

func statusPatch(orig client.Object) client.Patch {
	return client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})
}
