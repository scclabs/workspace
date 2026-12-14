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
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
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
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/harbor"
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

type workspaceStageDigests struct {
	network  uint64
	quota    uint64
	queue    uint64
	shared   uint64
	registry uint64
}

type workspaceSyncState struct {
	synced            bool
	needsFull         bool
	statusOnly        bool
	configGen         uint64
	cfgHash           uint64
	catalogHash       string
	suspended         bool
	frozen            bool
	generation        int64
	namespace         string
	rotateNonce       string
	nextRegistryAt    time.Time
	digests           workspaceStageDigests
	lastProxyProf     string
	lastNetReady      bool
	lastQuotaReady    bool
	lastQueueReady    bool
	lastRegistryReady bool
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
	Config     *platformloader.Loader
	Recorder   events.EventRecorder
	// Catalog optionally supplies the lock-free hardware snapshot published by CohortProjectionReconciler.
	Catalog *ClusterHardwareCatalog
	// Harbor optionally supplies the Harbor v2 client when --harbor-url is configured.
	Harbor harbor.Provider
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
	// EnableStageShortCircuit forces per-stage digest short-circuiting even when
	// SetupWithManager was not invoked (for unit tests and benchmarks).
	EnableStageShortCircuit bool
	// Now overrides time.Now in tests.
	Now func() time.Time

	configGen       atomic.Uint64
	watchEnabled    atomic.Bool
	stateMu         sync.Mutex
	syncState       map[string]workspaceSyncState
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
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=clusterroles,verbs=bind
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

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

func (r *WorkspaceReconciler) catalogHash() string {
	if r.Catalog != nil {
		return r.Catalog.Hash()
	}
	return ""
}

func (r *WorkspaceReconciler) stageShortCircuitEnabled() bool {
	return r.EnableStageShortCircuit || r.watchEnabled.Load()
}

func (r *WorkspaceReconciler) loadSyncState(wsName string) (workspaceSyncState, bool) {
	r.stateMu.Lock()
	st, ok := r.syncState[wsName]
	r.stateMu.Unlock()
	return st, ok
}

func (r *WorkspaceReconciler) markStatusOnly(wsName string) {
	if wsName == "" {
		return
	}
	r.stateMu.Lock()
	if r.syncState == nil {
		r.syncState = map[string]workspaceSyncState{}
	}
	st := r.syncState[wsName]
	if st.synced && !st.needsFull {
		st.statusOnly = true
		r.syncState[wsName] = st
	}
	r.stateMu.Unlock()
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
	r.stateMu.Unlock()
	return ns
}

func (r *WorkspaceReconciler) recordFullSync(
	ws *v1.Workspace,
	cfgGen, cfgHash uint64,
	catHash string,
	suspended, frozen bool,
	digests workspaceStageDigests,
	stageRes reconcileStageResult,
) {
	if ws == nil {
		return
	}
	r.stateMu.Lock()
	if r.syncState == nil {
		r.syncState = map[string]workspaceSyncState{}
	}
	r.syncState[ws.Name] = workspaceSyncState{
		synced:            true,
		needsFull:         false,
		statusOnly:        false,
		configGen:         cfgGen,
		cfgHash:           cfgHash,
		catalogHash:       catHash,
		suspended:         suspended,
		frozen:            frozen,
		generation:        ws.Generation,
		namespace:         ws.Status.Namespace,
		rotateNonce:       strings.TrimSpace(ws.Annotations[naming.AnnotationRotateRegistryAt]),
		nextRegistryAt:    stageRes.nextRegistryAt,
		digests:           digests,
		lastProxyProf:     stageRes.proxyProfile,
		lastNetReady:      stageRes.netReady,
		lastQuotaReady:    stageRes.quotaReady,
		lastQueueReady:    stageRes.queueReady,
		lastRegistryReady: stageRes.registryReady,
	}
	r.stateMu.Unlock()
}

func (r *WorkspaceReconciler) clearStatusOnlyFlag(wsName string) {
	r.stateMu.Lock()
	if st, ok := r.syncState[wsName]; ok {
		st.statusOnly = false
		r.syncState[wsName] = st
	}
	r.stateMu.Unlock()
}

func hashStageInput(v any) uint64 {
	raw, _ := json.Marshal(v)
	h := fnv.New64a()
	_, _ = h.Write(raw)
	return h.Sum64()
}

func computeWorkspaceStageDigests(ws *v1.Workspace, cfg *platform.Config, catHash string, effectiveSuspend, harborEnabled bool) workspaceStageDigests {
	var netHash, sharedHash, quotaDefaultHash uint64
	var gpuRes []string
	if cfg != nil {
		netHash = cfg.NetworkHash()
		sharedHash = cfg.SharedResourcesHash()
		quotaDefaultHash = hashStageInput(cfg.DefaultQuota)
		gpuRes = cfg.GPU.ResourceNames
	}
	return workspaceStageDigests{
		network: hashStageInput(struct {
			Net     *v1.WorkspaceNetworkSpec
			Adopt   bool
			CfgHash uint64
		}{ws.Spec.Network, ws.Spec.AdoptExistingNamespace, netHash}),
		quota: hashStageInput(struct {
			Quota        *v1.WorkspaceQuota
			StoragePools []string
			Adopt        bool
			Suspend      bool
			DefaultHash  uint64
			GPURes       []string
		}{ws.Spec.Quota, ws.Spec.StoragePools, ws.Spec.AdoptExistingNamespace, effectiveSuspend, quotaDefaultHash, gpuRes}),
		queue: hashStageInput(struct {
			Compute  *v1.WorkspaceComputeSpec
			Pools    []string
			Suspend  bool
			Policy   v1.SuspendPolicy
			CatHash  string
			CompHash uint64
		}{ws.Spec.Compute, ws.Spec.ResourcePools, effectiveSuspend, ws.Spec.SuspendPolicy, catHash, hashStageInput(cfg.Compute)}),
		shared: hashStageInput(struct {
			SyncShared *bool
			Adopt      bool
			SharedHash uint64
		}{ws.Spec.SyncSharedResources, ws.Spec.AdoptExistingNamespace, sharedHash}),
		registry: hashStageInput(struct {
			Reg           *v1.WorkspaceRegistrySpec
			RotateNonce   string
			HarborEnabled bool
		}{ws.Spec.Registry, strings.TrimSpace(ws.Annotations[naming.AnnotationRotateRegistryAt]), harborEnabled}),
	}
}

func targetNamespace(ws *v1.Workspace, cfg *platform.Config) string {
	if ws.Spec.Namespace != "" {
		return ws.Spec.Namespace
	}
	// Pin already-bound namespace so changing global namespacePrefix never orphans
	// an existing Workspace Namespace (B11).
	if ws.Status.Namespace != "" {
		return ws.Status.Namespace
	}
	return naming.Namespace(cfg.NamespacePrefix, ws.Name)
}

func (r *WorkspaceReconciler) ensureShardAndOwnership(ctx context.Context, ws *v1.Workspace) (owned bool, err error) {
	if r.ShardCount <= 1 {
		return true, nil
	}
	wantShard := ShardLabelValue(ws.Name, r.ShardCount)
	if ws.Labels[naming.LabelShard] != wantShard && ws.DeletionTimestamp.IsZero() {
		base := ws.DeepCopy()
		if ws.Labels == nil {
			ws.Labels = map[string]string{}
		}
		ws.Labels[naming.LabelShard] = wantShard
		if err := r.Patch(ctx, ws, client.MergeFrom(base)); err != nil {
			return false, err
		}
	}
	return ShardFor(ws.Name, r.ShardID, r.ShardCount), nil
}

func (r *WorkspaceReconciler) handleDeletion(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string,
) (ctrl.Result, error) {
	statusNS := ws.Status.Namespace
	if !controllerutil.ContainsFinalizer(ws, naming.FinalizerWorkspace) {
		r.clearWorkspaceState(ws.Name)
		deleteWorkspaceMetrics(ws.Name, ns, statusNS)
		return ctrl.Result{}, nil
	}
	if err := r.finalize(ctx, ws, cfg, ns); err != nil {
		return ctrl.Result{}, err
	}
	r.clearWorkspaceState(ws.Name)
	deleteWorkspaceMetrics(ws.Name, ns, statusNS)
	base := ws.DeepCopy()
	controllerutil.RemoveFinalizer(ws, naming.FinalizerWorkspace)
	return ctrl.Result{}, r.Patch(ctx, ws, client.MergeFrom(base))
}

func (r *WorkspaceReconciler) canRunUsageFastPath(
	ws *v1.Workspace, prev workspaceSyncState, hasPrev bool,
	ns string, cfgHash uint64, catHash string, effectiveSuspend, accessFrozen bool,
) bool {
	return hasPrev && prev.synced && !prev.needsFull && prev.statusOnly &&
		prev.generation == ws.Generation &&
		prev.namespace == ns &&
		prev.cfgHash == cfgHash &&
		prev.catalogHash == catHash &&
		prev.suspended == effectiveSuspend &&
		prev.frozen == accessFrozen &&
		prev.rotateNonce == strings.TrimSpace(ws.Annotations[naming.AnnotationRotateRegistryAt]) &&
		(prev.nextRegistryAt.IsZero() || r.now().Before(prev.nextRegistryAt)) &&
		r.Kueue && !r.QueueDisabled && ws.Spec.Compute != nil
}

func (r *WorkspaceReconciler) finalizeWorkspaceStatus(
	ws, orig *v1.Workspace, ns string, allReady, effectiveSuspend bool,
) {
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
			logf.Log.WithName("workspace").Info("Reconciled Workspace", "workspace", ws.Name, "namespace", ns)
		}
		return
	}
	reason := "StageNotReady"
	msg := "one or more workspace stages are not ready"
	for _, ct := range []string{v1.ConditionNetwork, v1.ConditionQuota, v1.ConditionQueues, v1.ConditionRegistry} {
		if c := meta.FindStatusCondition(ws.Status.Conditions, ct); c != nil && c.Status == metav1.ConditionFalse {
			reason = c.Reason
			msg = c.Message
			break
		}
	}
	setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, reason, msg)
	ws.Status.Phase = phasePending
}

func (r *WorkspaceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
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

	owned, err := r.ensureShardAndOwnership(ctx, ws)
	if err != nil || !owned {
		return ctrl.Result{}, err
	}

	cfg, err := r.platformConfig(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	ns := targetNamespace(ws, cfg)

	if !ws.DeletionTimestamp.IsZero() {
		return r.handleDeletion(ctx, ws, cfg, ns)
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
	cfgGen := r.configGen.Load()

	if err := r.resolveTemplateDefaults(ctx, ws, cfg); err != nil {
		metrics.ObserveWorkspace(ws.Name, false, nil)
		return r.handleReconcileError(ctx, ws, orig, err)
	}
	orig.ResourceVersion = ws.ResourceVersion

	expired, ttlRequeue := r.evaluateWorkspaceTTL(ws, orig)
	effectiveSuspend := ws.Spec.Suspend || expired
	accessFrozen := accessFreezeActive(ws, expired)

	cfgHash := cfg.ConfigHash()
	catHash := r.catalogHash()

	prevState, hasPrev := r.loadSyncState(ws.Name)
	if r.canRunUsageFastPath(ws, prevState, hasPrev, ns, cfgHash, catHash, effectiveSuspend, accessFrozen) {
		r.refreshWorkspaceQueueUsage(ctx, ws, cfg, ns, effectiveSuspend)
		r.clearStatusOnlyFlag(ws.Name)
		ws.Status.ObservedGeneration = ws.Generation
		if err := patchStatusIfChanged(ctx, r, ws, orig, &ws.Status, &orig.Status); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: ttlRequeue}, nil
	}

	digests := computeWorkspaceStageDigests(ws, cfg, catHash, effectiveSuspend, !harbor.IsNil(r.Harbor))
	var prevPtr *workspaceSyncState
	if r.stageShortCircuitEnabled() && hasPrev && prevState.synced && !prevState.needsFull &&
		prevState.generation == ws.Generation &&
		prevState.namespace == ns &&
		prevState.suspended == effectiveSuspend &&
		prevState.frozen == accessFrozen {
		prevPtr = &prevState
	}

	allReady, effectiveSuspend, requeueAfter, stageRes, err := r.reconcileWorkspace(
		ctx, ws, orig, cfg, ns, effectiveSuspend, accessFrozen, ttlRequeue, prevPtr, digests)
	if err != nil {
		metrics.ObserveWorkspace(ws.Name, false, nil)
		return r.handleReconcileError(ctx, ws, orig, err)
	}

	ws.Status.ObservedGeneration = ws.Generation
	r.recordFullSync(ws, cfgGen, cfgHash, catHash, effectiveSuspend, accessFrozen, digests, stageRes)

	r.finalizeWorkspaceStatus(ws, orig, ns, allReady, effectiveSuspend)
	if err := patchStatusIfChanged(ctx, r, ws, orig, &ws.Status, &orig.Status); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: requeueAfter}, nil
}

func (r *WorkspaceReconciler) handleReconcileError(
	ctx context.Context, ws, orig *v1.Workspace, err error,
) (ctrl.Result, error) {
	// B7: preserve the previous ObservedGeneration on failure so retries always
	// re-run full alignment.
	ws.Status.ObservedGeneration = orig.Status.ObservedGeneration
	if _, ok := errors.AsType[*namespaceConflictError](err); ok {
		ws.Status.Phase = "Failed"
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, reasonNamespaceConflict, err.Error())
		if conditionReason(orig.Status.Conditions, v1.ConditionReady) != reasonNamespaceConflict {
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonNamespaceConflict, "EnsureNamespace", "%s", err.Error())
		}
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, ws, orig, &ws.Status, &orig.Status)
	}
	if _, ok := errors.AsType[*templateNotFoundError](err); ok {
		ws.Status.Phase = phasePending
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, reasonTemplateNotFound, err.Error())
		_ = patchStatusIfChanged(ctx, r, ws, orig, &ws.Status, &orig.Status)
		return ctrl.Result{}, err
	}
	ws.Status.Phase = "Failed"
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

type templateNotFoundError struct{ name string }

func (e *templateNotFoundError) Error() string {
	return fmt.Sprintf("WorkspaceTemplate %s does not exist", e.name)
}

func workspaceLabels(ws *v1.Workspace) map[string]string {
	return map[string]string{naming.LabelManagedBy: naming.ManagedBy, naming.LabelWorkspace: ws.Name}
}

func (r *WorkspaceReconciler) workspaceLabels(ws *v1.Workspace) map[string]string {
	lbls := workspaceLabels(ws)
	if shardVal := ShardLabelValue(ws.Name, r.ShardCount); shardVal != "" {
		lbls[naming.LabelShard] = shardVal
	}
	return lbls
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

func deleteWorkspaceMetrics(name string, namespaces ...string) {
	metrics.DeleteWorkspace(name)
	metrics.DeleteExpired(name)
	metrics.DeleteComputeGPUSeconds(name)
	seen := make(map[string]struct{}, len(namespaces))
	for _, ns := range namespaces {
		if ns == "" {
			continue
		}
		if _, dup := seen[ns]; dup {
			continue
		}
		seen[ns] = struct{}{}
		metrics.DeleteNamespaceQueue(ns)
	}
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
				oldRB.Annotations[naming.AnnotationAccessFrozen] != newRB.Annotations[naming.AnnotationAccessFrozen] ||
				oldRB.Annotations[naming.AnnotationFrozenRoleRef] != newRB.Annotations[naming.AnnotationFrozenRoleRef] ||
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

func queueUsageFieldsChanged(oldObj, newObj *unstructured.Unstructured) bool {
	if oldObj == nil || newObj == nil {
		return false
	}
	oldUsage, _, _ := unstructured.NestedFieldNoCopy(oldObj.Object, naming.KeyStatus, "flavorsUsage")
	newUsage, _, _ := unstructured.NestedFieldNoCopy(newObj.Object, naming.KeyStatus, "flavorsUsage")
	if !equality.Semantic.DeepEqual(oldUsage, newUsage) {
		return true
	}
	oldRes, _, _ := unstructured.NestedFieldNoCopy(oldObj.Object, naming.KeyStatus, "flavorsReservation")
	newRes, _, _ := unstructured.NestedFieldNoCopy(newObj.Object, naming.KeyStatus, "flavorsReservation")
	return !equality.Semantic.DeepEqual(oldRes, newRes)
}

func queueSpecOrMetaChanged(oldObj, newObj client.Object) bool {
	return oldObj.GetGeneration() != newObj.GetGeneration() ||
		oldObj.GetDeletionTimestamp().IsZero() != newObj.GetDeletionTimestamp().IsZero() ||
		!maps.Equal(oldObj.GetLabels(), newObj.GetLabels())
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
			return queueSpecOrMetaChanged(oldCQ, newCQ) || queueUsageFieldsChanged(oldCQ, newCQ)
		},
	}
}

func localQueueWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(e event.DeleteEvent) bool { return isManagedByWorkspace(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldLQ, ok1 := e.ObjectOld.(*unstructured.Unstructured)
			newLQ, ok2 := e.ObjectNew.(*unstructured.Unstructured)
			if !ok1 || !ok2 {
				return false
			}
			if !isManagedByWorkspace(oldLQ) && !isManagedByWorkspace(newLQ) {
				return false
			}
			return queueSpecOrMetaChanged(oldLQ, newLQ) || queueUsageFieldsChanged(oldLQ, newLQ)
		},
	}
}

func (r *WorkspaceReconciler) queueWatchHandler(c client.Reader) handler.EventHandler {
	enqueue := func(ctx context.Context, o client.Object, statusOnly bool, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
		w := workspaceNameForObject(ctx, c, o)
		if w == "" || !ShardFor(w, r.ShardID, r.ShardCount) {
			return
		}
		if statusOnly {
			r.markStatusOnly(w)
		} else {
			r.markNeedsFull(w)
		}
		q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: w}})
	}
	return handler.Funcs{
		CreateFunc: func(ctx context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueue(ctx, e.Object, false, q)
		},
		DeleteFunc: func(ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueue(ctx, e.Object, false, q)
		},
		UpdateFunc: func(ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			statusOnly := e.ObjectOld != nil && e.ObjectNew != nil && !queueSpecOrMetaChanged(e.ObjectOld, e.ObjectNew)
			enqueue(ctx, e.ObjectNew, statusOnly, q)
		},
	}
}

func workspaceShardPredicate(shardID, shardCount int) predicate.Predicate {
	base := ShardPredicate(shardID, shardCount)
	if shardCount <= 1 || shardID != 0 {
		return base
	}
	// Shard 0 also accepts unlabelled Workspaces created without the mutating
	// webhook so it can stamp LabelShard for the owning shard.
	return predicate.Or(base, predicate.NewPredicateFuncs(func(o client.Object) bool {
		return o != nil && o.GetLabels()[naming.LabelShard] == ""
	}))
}

func (r *WorkspaceReconciler) listShardedWorkspaceRequests(ctx context.Context, c client.Client) []reconcile.Request {
	list := &v1.WorkspaceList{}
	if err := c.List(ctx, list); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		name := list.Items[i].Name
		if ShardFor(name, r.ShardID, r.ShardCount) {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
		}
	}
	return out
}

func (r *WorkspaceReconciler) templateCreatedRequests(ctx context.Context, c client.Client, o client.Object) []reconcile.Request {
	if o == nil {
		return nil
	}
	tplName := o.GetName()
	list := &v1.WorkspaceList{}
	if err := c.List(ctx, list); err != nil {
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		ws := &list.Items[i]
		if ws.Spec.TemplateRef == nil || ws.Spec.TemplateRef.Name != tplName ||
			ws.Annotations[naming.AnnotationTemplateApplied] != "" ||
			!ShardFor(ws.Name, r.ShardID, r.ShardCount) {
			continue
		}
		r.markNeedsFull(ws.Name)
		out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: ws.Name}})
	}
	return out
}

func (r *WorkspaceReconciler) storageClassChangedRequests(ctx context.Context, c client.Client) []reconcile.Request {
	list := &v1.WorkspaceList{}
	if err := c.List(ctx, list); err != nil {
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		ws := &list.Items[i]
		if len(ws.Spec.StoragePools) == 0 || !ShardFor(ws.Name, r.ShardID, r.ShardCount) {
			continue
		}
		r.markNeedsFull(ws.Name)
		out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: ws.Name}})
	}
	return out
}

func (r *WorkspaceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.watchEnabled.Store(true)
	if r.RESTMapper == nil {
		r.RESTMapper = mgr.GetRESTMapper()
	}
	platformNS := r.platformNamespace()
	initCfg, _ := platformloader.Load(context.Background(), mgr.GetAPIReader(), platformNS)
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
	allWorkspacesFull := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		r.markAllNeedsFull()
		return r.listShardedWorkspaceRequests(ctx, mgr.GetClient())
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
		return r.listShardedWorkspaceRequests(ctx, mgr.GetClient())
	})
	templateCreated := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		return r.templateCreatedRequests(ctx, mgr.GetClient(), o)
	})
	templateCreateOnly := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return true },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
	storageClassChanged := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		return r.storageClassChangedRequests(ctx, mgr.GetClient())
	})
	createOrDeleteOnly := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return true },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}

	b := ctrl.NewControllerManagedBy(mgr).
		For(&v1.Workspace{}, builder.WithPredicates(
			workspaceShardPredicate(r.ShardID, r.ShardCount),
			predicate.Or(specOrDeletionPredicate, rotateRegistryAnnotationChangedPredicate()),
		)).
		Watches(&corev1.Namespace{}, byWorkspaceChild, managed).
		Watches(&v1.WorkspaceTemplate{}, templateCreated, builder.WithPredicates(templateCreateOnly)).
		Watches(&corev1.ServiceAccount{}, allWorkspacesFull, builder.WithPredicates(platformSAPredicate(r.managersNamespace()))).
		Watches(&corev1.ConfigMap{}, platformOrSharedCMChanged, builder.WithPredicates(r.platformOrSharedConfigMapPredicate(platformNS))).
		Watches(&rbacv1.RoleBinding{}, byWorkspaceChild, builder.WithPredicates(roleBindingWatchPredicate()))
	if !harbor.IsNil(r.Harbor) {
		b = b.Watches(&corev1.Secret{}, byWorkspaceChild, builder.WithPredicates(registryPullSecretWatchPredicate()))
	}
	if !r.NetworkDisabled {
		b = b.Watches(&networkingv1.NetworkPolicy{}, byWorkspaceChild, builder.WithPredicates(networkPolicyWatchPredicate()))
	}
	if !r.QuotaDisabled {
		b = b.Watches(&corev1.ResourceQuota{}, byWorkspaceChild, builder.WithPredicates(resourceQuotaWatchPredicate())).
			Watches(&corev1.LimitRange{}, byWorkspaceChild, builder.WithPredicates(limitRangeWatchPredicate())).
			Watches(storageClassPartialMetadata(), storageClassChanged, builder.WithPredicates(createOrDeleteOnly), builder.OnlyMetadata)
	}
	if r.Kueue && !r.QueueDisabled {
		qHandler := r.queueWatchHandler(mgr.GetClient())
		b = b.Watches(unstructuredCacheKey(kueue.ClusterQueueGVK), qHandler, builder.WithPredicates(clusterQueueWatchPredicate())).
			Watches(unstructuredCacheKey(kueue.LocalQueueGVK), qHandler, builder.WithPredicates(localQueueWatchPredicate()))
	}
	if r.Catalog != nil && !r.QueueDisabled {
		b = b.WatchesRawSource(source.Channel(r.Catalog.Subscribe(), allWorkspacesFull))
	}
	if r.SyncDisabled {
		if r.SharedSecretCache != nil {
			allWorkspacesForSecret := handler.TypedEnqueueRequestsFromMapFunc(func(ctx context.Context, _ *corev1.Secret) []reconcile.Request {
				r.markAllNeedsFull()
				return r.listShardedWorkspaceRequests(ctx, mgr.GetClient())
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
