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
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/retry"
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
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/cilium"
	"github.com/scclabs/workspace/internal/integration/gateway"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/integration/multus"
	"github.com/scclabs/workspace/internal/metrics"
	"github.com/scclabs/workspace/internal/platformloader"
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
	protoUDP                         = "UDP"
	entityHost                       = "host"
	entityCluster                    = "cluster"
	entityKubeAPIServer              = "kube-apiserver"
	valueTrue                        = "true"
	phaseRunning                     = "Running"
	phaseSuspended                   = "Suspended"
	phaseFailed                      = "Failed"
	gatewayDedicatedMode             = "Dedicated"
	kindRoleBinding                  = "RoleBinding"
	kindNamespace                    = "Namespace"

	reasonGracePeriod      = "GracePeriod"
	reasonRetentionExpired = "RetentionExpired"
	reasonTemplateNotFound = "TemplateNotFound"
	reasonTemplateApplied  = "TemplateApplied"

	// DefaultQueueUsageStatusDebounce coalesces high-frequency status-only
	// Kueue usage updates into at most one Workspace/status etcd patch per window (PERF-02).
	DefaultQueueUsageStatusDebounce = 5 * time.Second
)

const (
	stageNamespace uint8 = 1 << iota
	stageNetwork
	stageQuota
	stageQueue
	stageShared
	stageIdentity
	numWorkspaceStages       = 6
	stageAll           uint8 = stageNamespace | stageNetwork | stageQuota | stageQueue | stageShared | stageIdentity
)

type workspaceStageDigests struct {
	namespace uint64
	network   uint64
	quota     uint64
	queue     uint64
	shared    uint64
	identity  uint64
}

type workspaceSyncState struct {
	synced              bool
	dirtyStages         uint8
	stageSeq            [numWorkspaceStages]uint64
	statusOnly          bool
	statusOnlySeq       uint64
	configGen           uint64
	cfgHash             uint64
	catalogHash         string
	suspended           bool
	frozen              bool
	generation          int64
	namespace           string
	lastUsagePatchAt    time.Time
	lastSharedSyncAt    time.Time
	nextSharedResyncAt  time.Time
	nextRBExpiryAt      time.Time
	digests             workspaceStageDigests
	lastProxyProf       string
	lastNetReady        bool
	lastQuotaReady      bool
	lastQueueReady      bool
	lastSharedReady     bool
	sharedRequeueActive bool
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
	// RegistryAsyncEnabled is true when WorkspaceRegistryReconciler runs independently
	// to provision Harbor projects/robots without blocking WorkspaceReconciler (PERF-03).
	RegistryAsyncEnabled bool
	// EnabledIntegrations holds lowercase integration names enabled via --enabled-integrations
	// (e.g. cilium, multus, gatewayapi). When nil (unit tests), all installed CRDs are eligible.
	EnabledIntegrations map[string]bool
	// OptionalAPIServed holds the startup discovery predicate for optional CRDs so
	// reconcilers never query uncached GVKs omitted from BuildManagerCacheOptionsForMode.
	// Nil falls back to RESTMapper checks in standalone unit tests.
	OptionalAPIServed func(schema.GroupVersionKind) bool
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
	// CoreWorkspaceDisabled is true when --controllers omits "workspace" explicitly
	// (stage-only mode where only enabled network/quota/queue stages run under minimal RBAC).
	CoreWorkspaceDisabled bool
	// SharedSecretSyncDisabled disables cross-namespace shared Secret mirroring when
	// --enable-shared-secret-sync=false so minimal RBAC never touches cluster Secrets (BUG-01).
	SharedSecretSyncDisabled bool
	// AccountsNamespace holds Tier 2 per-Workspace tenant ServiceAccounts.
	AccountsNamespace string
	// ManagersNamespace holds Tier 1 global platform/workspace manager ServiceAccounts.
	ManagersNamespace string
	// MaxConcurrentReconciles optionally overrides worker concurrency.
	MaxConcurrentReconciles int
	// ShardID and ShardCount partition Workspace ownership across horizontal shards.
	ShardID    int
	ShardCount int
	// EnableStageShortCircuit forces per-stage digest short-circuiting even when
	// SetupWithManager was not invoked (for unit tests and benchmarks).
	EnableStageShortCircuit bool
	// UsageStatusDebounce optionally overrides DefaultQueueUsageStatusDebounce (5s)
	// when watch-enabled. Set negative to disable debouncing.
	UsageStatusDebounce time.Duration
	// Now overrides time.Now in tests.
	Now func() time.Time

	configGen       atomic.Uint64
	watchEnabled    atomic.Bool
	stateMu         sync.Mutex
	syncState       map[string]workspaceSyncState
	sharedWatchSets sharedSourceWatchSets
	sharedNegCache  sharedSourceNegativeCache
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces/finalizers,verbs=update
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspacetemplates;resourcepools,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=namespaces;secrets;configmaps;resourcequotas;limitranges,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=nodes;pods,verbs=get;list;watch
// +kubebuilder:rbac:groups=storage.k8s.io,resources=storageclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cilium.io,resources=ciliumnetworkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=k8s.cni.cncf.io,resources=multi-networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=referencegrants,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=clusterqueues;localqueues,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=rolebindings,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=clusterroles,resourceNames=workspace-admin;workspace-edit;workspace-view;workspace-external-runner;workspace-agent-runner,verbs=bind
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

func (r *WorkspaceReconciler) apiReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *WorkspaceReconciler) integrationEnabled(name string) bool {
	if r.EnabledIntegrations == nil {
		return true
	}
	return r.EnabledIntegrations[strings.ToLower(name)]
}

func (r *WorkspaceReconciler) optionalKindAvailable(integration string, gvk schema.GroupVersionKind, installed func(meta.RESTMapper) bool) bool {
	if !r.integrationEnabled(integration) {
		return false
	}
	if r.OptionalAPIServed != nil {
		return r.OptionalAPIServed(gvk)
	}
	return installed(r.restMapper())
}

func (r *WorkspaceReconciler) restMapper() meta.RESTMapper {
	if r.RESTMapper != nil {
		return r.RESTMapper
	}
	if r.Client != nil {
		return r.Client.RESTMapper()
	}
	return nil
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

func (r *WorkspaceReconciler) usageStatusDebounce() time.Duration {
	if r.UsageStatusDebounce < 0 {
		return 0
	}
	if r.UsageStatusDebounce > 0 {
		return r.UsageStatusDebounce
	}
	if r.watchEnabled.Load() {
		return DefaultQueueUsageStatusDebounce
	}
	return 0
}

func bumpStageSeq(seq *[numWorkspaceStages]uint64, mask uint8) {
	for i := range numWorkspaceStages {
		if (mask & (1 << i)) != 0 {
			seq[i]++
		}
	}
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
	if st.synced && st.dirtyStages == 0 {
		st.statusOnly = true
		st.statusOnlySeq++
		r.syncState[wsName] = st
	}
	r.stateMu.Unlock()
}

func (r *WorkspaceReconciler) markStagesDirty(wsName string, mask uint8) {
	if wsName == "" || mask == 0 {
		return
	}
	r.stateMu.Lock()
	if r.syncState == nil {
		r.syncState = map[string]workspaceSyncState{}
	}
	st := r.syncState[wsName]
	st.dirtyStages |= mask
	bumpStageSeq(&st.stageSeq, mask)
	st.statusOnly = false
	r.syncState[wsName] = st
	r.stateMu.Unlock()
}

func (r *WorkspaceReconciler) markAllStagesDirty(mask uint8) {
	if mask == 0 {
		return
	}
	r.stateMu.Lock()
	for name, st := range r.syncState {
		st.dirtyStages |= mask
		bumpStageSeq(&st.stageSeq, mask)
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
	nextRBExpiryAt time.Time,
	snapStageSeq [numWorkspaceStages]uint64,
	snapStatusOnlySeq uint64,
) {
	if ws == nil {
		return
	}
	r.stateMu.Lock()
	if r.syncState == nil {
		r.syncState = map[string]workspaceSyncState{}
	}
	prev := r.syncState[ws.Name]
	var remainingDirty uint8
	for i := range numWorkspaceStages {
		if prev.stageSeq[i] != snapStageSeq[i] {
			remainingDirty |= 1 << i
		}
	}
	keepStatusOnly := prev.statusOnly && remainingDirty == 0 && prev.statusOnlySeq != snapStatusOnlySeq
	now := r.now()
	lastSharedSyncAt := prev.lastSharedSyncAt
	if stageRes.sharedRan {
		lastSharedSyncAt = now
	}
	var nextSharedResyncAt time.Time
	if stageRes.sharedResync > 0 {
		nextSharedResyncAt = now.Add(stageRes.sharedResync)
	}
	r.syncState[ws.Name] = workspaceSyncState{
		synced:              true,
		dirtyStages:         remainingDirty,
		stageSeq:            prev.stageSeq,
		statusOnly:          keepStatusOnly,
		statusOnlySeq:       prev.statusOnlySeq,
		configGen:           cfgGen,
		cfgHash:             cfgHash,
		catalogHash:         catHash,
		suspended:           suspended,
		frozen:              frozen,
		generation:          ws.Generation,
		namespace:           ws.Status.Namespace,
		lastUsagePatchAt:    prev.lastUsagePatchAt,
		lastSharedSyncAt:    lastSharedSyncAt,
		nextSharedResyncAt:  nextSharedResyncAt,
		nextRBExpiryAt:      nextRBExpiryAt,
		digests:             digests,
		lastProxyProf:       stageRes.proxyProfile,
		lastNetReady:        stageRes.netReady,
		lastQuotaReady:      stageRes.quotaReady,
		lastQueueReady:      stageRes.queueReady,
		lastSharedReady:     stageRes.sharedReady,
		sharedRequeueActive: !stageRes.sharedReady,
	}
	r.stateMu.Unlock()
}

func (r *WorkspaceReconciler) recordUsagePatched(wsName string, at time.Time, snapStatusOnlySeq uint64) {
	r.stateMu.Lock()
	if st, ok := r.syncState[wsName]; ok {
		if st.statusOnlySeq == snapStatusOnlySeq {
			st.statusOnly = false
		}
		st.lastUsagePatchAt = at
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

func computeWorkspaceStageDigests(ws *v1.Workspace, cfg *platform.Config, catHash string, effectiveSuspend, accessFrozen bool) workspaceStageDigests {
	var netHash, sharedHash, quotaDefaultHash, computeHash uint64
	var gpuRes, protectedMetaPrefixes []string
	var psCfg platform.PodSecurityConfig
	var defaultITPolicy, defaultTrash string
	var hasCSIMasks, hasShared, hasAgentViewHelpers bool
	if cfg != nil {
		netHash = cfg.NetworkHash()
		sharedHash = cfg.SharedResourcesHash()
		quotaDefaultHash = cfg.DefaultQuotaHash()
		computeHash = cfg.ComputeHash()
		gpuRes = cfg.GPU.ResourceNames
		protectedMetaPrefixes = cfg.Security.ProtectedMetadataPrefixes
		psCfg = cfg.PodSecurity
		defaultITPolicy = cfg.InstanceTypes.DefaultPolicy
		defaultTrash = cfg.Storage.DefaultTrashRetention
		hasCSIMasks = len(cfg.Storage.CSIConfigMasks) > 0
		hasShared = len(cfg.SharedResources.ConfigMaps) > 0 || len(cfg.SharedResources.Secrets) > 0
		hasAgentViewHelpers = len(cfg.Security.AgentViewHelperNamespaces) > 0
	}
	// An omitted spec.network is reconciled as the platform-default isolation, so the network spec
	// is hashed in its normalized form (nil and {} yield the same network-stage input). HasNet is
	// still encoded below because the namespace stage can legitimately distinguish the two: the
	// platform-default isolation is not projected for an omitted spec when the platform restores
	// legacy omission handling or when this operator's network stage is off.
	netSpec := ws.EffectiveNetwork()
	return workspaceStageDigests{
		namespace: hashStageInput(struct {
			Meta          *v1.NamespaceMetadataSpec
			Adopt         bool
			EnforceSec    *bool
			SyncShared    *bool
			RegEnabled    bool
			HasCompute    bool
			ITPolicy      v1.InstanceTypePolicy
			Trash         *metav1.Duration
			IsolateNet    *bool
			HasNet        bool
			EgressMode    v1.EgressMode
			InjectProxy   *bool
			Profiles      []string
			NetHash       uint64
			PodSec        platform.PodSecurityConfig
			DefITPolicy   string
			DefTrash      string
			HasCSIMasks   bool
			HasShared     bool
			AgentAccess   v1.AgentAccessMode
			AccessFrozen  bool
			ProtectedMeta []string
		}{
			Meta:       ws.Spec.NamespaceMetadata,
			Adopt:      ws.Spec.AdoptExistingNamespace,
			EnforceSec: ws.Spec.EnforceSecurityPolicy,
			SyncShared: ws.Spec.SyncSharedResources,
			RegEnabled: ws.Spec.Registry.IsEnabled(),
			HasCompute: ws.Spec.Compute != nil,
			ITPolicy: func() v1.InstanceTypePolicy {
				if ws.Spec.Compute != nil {
					return ws.Spec.Compute.InstanceTypePolicy
				}
				return ""
			}(),
			Trash:         ws.Spec.TrashRetention,
			IsolateNet:    netSpec.IsolateCrossWorkspace,
			HasNet:        ws.Spec.Network != nil,
			EgressMode:    netSpec.EgressMode,
			InjectProxy:   netSpec.InjectProxy,
			Profiles:      netSpec.EgressProfiles,
			NetHash:       netHash,
			PodSec:        psCfg,
			DefITPolicy:   defaultITPolicy,
			DefTrash:      defaultTrash,
			HasCSIMasks:   hasCSIMasks,
			HasShared:     hasShared,
			AgentAccess:   ws.EffectiveAgentAccessMode(),
			AccessFrozen:  accessFrozen,
			ProtectedMeta: protectedMetaPrefixes,
		}),
		network: hashStageInput(struct {
			Net                 v1.WorkspaceNetworkSpec
			HasNet              bool
			Adopt               bool
			EnforceSec          *bool
			AgentAccess         v1.AgentAccessMode
			HasAgentViewHelpers bool
			CfgHash             uint64
		}{netSpec, ws.Spec.Network != nil, ws.Spec.AdoptExistingNamespace, ws.Spec.EnforceSecurityPolicy, ws.EffectiveAgentAccessMode(), hasAgentViewHelpers, netHash}),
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
			Quota    *v1.WorkspaceQuota
			Pools    []string
			Suspend  bool
			Policy   v1.SuspendPolicy
			CatHash  string
			CompHash uint64
		}{ws.Spec.Compute, ws.Spec.Quota, ws.Spec.ResourcePools, effectiveSuspend, ws.Spec.SuspendPolicy, catHash, computeHash}),
		shared: hashStageInput(struct {
			SyncShared *bool
			Adopt      bool
			SharedHash uint64
		}{ws.Spec.SyncSharedResources, ws.Spec.AdoptExistingNamespace, sharedHash}),
		identity: hashStageInput(struct {
			Adopt               bool
			AgentAccess         v1.AgentAccessMode
			AccessFrozen        bool
			HasAgentViewHelpers bool
		}{ws.Spec.AdoptExistingNamespace, ws.EffectiveAgentAccessMode(), accessFrozen, hasAgentViewHelpers}),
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
	if !r.CoreWorkspaceDisabled && ws.Labels[naming.LabelShard] != wantShard && ws.DeletionTimestamp.IsZero() {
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

func (r *WorkspaceReconciler) shouldDeleteNamespaceMetrics(ctx context.Context, wsName, ns, statusNS string) bool {
	if statusNS != "" && statusNS == ns {
		return true
	}
	if ns == "" {
		return false
	}
	cur := &corev1.Namespace{}
	err := r.Get(ctx, types.NamespacedName{Name: ns}, cur)
	if apierrors.IsNotFound(err) && r.APIReader != nil {
		err = r.APIReader.Get(ctx, types.NamespacedName{Name: ns}, cur)
	}
	if apierrors.IsNotFound(err) {
		return statusNS != ""
	}
	return err == nil && cur.Labels[naming.LabelWorkspace] == wsName
}

func (r *WorkspaceReconciler) handleDeletion(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string,
) (ctrl.Result, error) {
	statusNS := ws.Status.Namespace
	cleanMetrics := func(deleteNS bool) {
		if deleteNS {
			deleteWorkspaceMetrics(ws.Name, ns, statusNS)
		} else {
			metrics.DeleteWorkspace(ws.Name)
		}
	}
	if r.CoreWorkspaceDisabled {
		deleteNS := r.shouldDeleteNamespaceMetrics(ctx, ws.Name, ns, statusNS)
		if err := r.finalize(ctx, ws, cfg, ns); err != nil {
			return ctrl.Result{}, err
		}
		r.clearWorkspaceState(ws.Name)
		cleanMetrics(deleteNS)
		return ctrl.Result{}, nil
	}
	if !controllerutil.ContainsFinalizer(ws, naming.FinalizerWorkspace) {
		deleteNS := r.shouldDeleteNamespaceMetrics(ctx, ws.Name, ns, statusNS)
		r.clearWorkspaceState(ws.Name)
		cleanMetrics(deleteNS)
		return ctrl.Result{}, nil
	}
	// BUG-08: Wait for WorkspaceRegistryReconciler to finish revoking Harbor robots,
	// deleting the pull Secret, and optionally deleting the Harbor project while the
	// Namespace still carries workspace.scclabs.dev/name=<ws> and its UID.
	// If Harbor async registry reconciliation was disabled after FinalizerWorkspaceRegistry
	// was attached, clear the orphaned registry finalizer so deletion never deadlocks.
	if controllerutil.ContainsFinalizer(ws, naming.FinalizerWorkspaceRegistry) {
		if r.RegistryAsyncEnabled {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		if err := mutateWorkspaceFinalizer(ctx, r.Client, r.apiReader(), ws.Name, naming.FinalizerWorkspaceRegistry, false); err != nil {
			return ctrl.Result{}, err
		}
	}
	deleteNS := r.shouldDeleteNamespaceMetrics(ctx, ws.Name, ns, statusNS)
	if err := r.finalize(ctx, ws, cfg, ns); err != nil {
		return ctrl.Result{}, err
	}
	r.clearWorkspaceState(ws.Name)
	cleanMetrics(deleteNS)
	return ctrl.Result{}, mutateWorkspaceFinalizer(ctx, r.Client, r.apiReader(), ws.Name, naming.FinalizerWorkspace, false)
}

func (r *WorkspaceReconciler) canRunUsageFastPath(
	ws *v1.Workspace, prev workspaceSyncState, hasPrev bool,
	ns string, cfgHash uint64, catHash string, effectiveSuspend, accessFrozen bool,
) bool {
	if prev.sharedRequeueActive {
		return false
	}
	now := r.now()
	if !prev.nextRBExpiryAt.IsZero() && !now.Before(prev.nextRBExpiryAt) {
		return false
	}
	if !prev.nextSharedResyncAt.IsZero() && !now.Before(prev.nextSharedResyncAt) {
		return false
	}
	return hasPrev && prev.synced && prev.dirtyStages == 0 && prev.statusOnly &&
		prev.generation == ws.Generation &&
		prev.namespace == ns &&
		prev.cfgHash == cfgHash &&
		prev.catalogHash == catHash &&
		prev.suspended == effectiveSuspend &&
		prev.frozen == accessFrozen &&
		meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionReady) &&
		r.evaluateRegistryReadiness(ws) &&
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
	if !r.CoreWorkspaceDisabled && !controllerutil.ContainsFinalizer(ws, naming.FinalizerWorkspace) {
		if err := mutateWorkspaceFinalizer(ctx, r.Client, r.apiReader(), ws.Name, naming.FinalizerWorkspace, true); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.apiReader().Get(ctx, req.NamespacedName, ws); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		ns = targetNamespace(ws, cfg)
		if !ws.DeletionTimestamp.IsZero() {
			return r.handleDeletion(ctx, ws, cfg, ns)
		}
	}

	orig := ws.DeepCopy()
	cfgGen := r.configGen.Load()

	if err := r.resolveTemplateDefaults(ctx, ws, cfg); err != nil {
		metrics.ObserveWorkspace(ws.Name, false, nil)
		return r.handleReconcileError(ctx, ws, orig, err)
	}
	orig.Generation = ws.Generation
	orig.ResourceVersion = ws.ResourceVersion

	expired, ttlRequeue := r.evaluateWorkspaceTTL(ws, orig)
	effectiveSuspend := ws.Spec.Suspend || expired
	accessFrozen := accessFreezeActive(ws, expired)

	cfgHash := cfg.ConfigHash()
	catHash := r.catalogHash()

	prevState, hasPrev := r.loadSyncState(ws.Name)
	ws, orig, ttlRequeue, effectiveSuspend, accessFrozen, err = r.refreshIfStaleCache(
		ctx, req.NamespacedName, ws, orig, cfg, prevState, hasPrev, ttlRequeue, effectiveSuspend, accessFrozen)
	if err != nil {
		metrics.ObserveWorkspace(ws.Name, false, nil)
		return r.handleReconcileError(ctx, ws, orig, err)
	}
	if !ws.DeletionTimestamp.IsZero() {
		ns = targetNamespace(ws, cfg)
		return r.handleDeletion(ctx, ws, cfg, ns)
	}
	if ws.Status.Namespace != "" {
		ns = ws.Status.Namespace
	}

	if r.canRunUsageFastPath(ws, prevState, hasPrev, ns, cfgHash, catHash, effectiveSuspend, accessFrozen) {
		return r.runUsageFastPath(ctx, ws, orig, cfg, ns, effectiveSuspend, ttlRequeue, prevState)
	}

	digests := computeWorkspaceStageDigests(ws, cfg, catHash, effectiveSuspend, accessFrozen)
	var prevPtr *workspaceSyncState
	// BUG-20: Do not gate per-stage digest short-circuiting on ObservedGeneration == Generation;
	// every stage's input digest (including namespace/network/quota/queue/shared/identity)
	// independently tracks its own spec/config dependencies.
	if r.stageShortCircuitEnabled() && hasPrev && prevState.synced &&
		prevState.namespace == ns &&
		prevState.suspended == effectiveSuspend &&
		prevState.frozen == accessFrozen &&
		meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionNamespace) {
		prevPtr = &prevState
	}

	allReady, effectiveSuspend, requeueAfter, stageRes, err := r.reconcileWorkspace(
		ctx, ws, orig, cfg, ns, effectiveSuspend, accessFrozen, ttlRequeue, prevPtr, digests)
	if err != nil {
		metrics.ObserveWorkspace(ws.Name, false, nil)
		return r.handleReconcileError(ctx, ws, orig, err)
	}

	ws.Status.ObservedGeneration = ws.Generation
	r.finalizeWorkspaceStatus(ws, orig, ns, allReady, effectiveSuspend)
	if err := r.patchCoreStatus(ctx, ws, orig, ns, effectiveSuspend); err != nil {
		return ctrl.Result{}, err
	}
	var nextRBExpiryAt time.Time
	if stageRes.rbRequeue > 0 {
		nextRBExpiryAt = r.now().Add(stageRes.rbRequeue)
	}
	r.recordFullSync(
		ws, cfgGen, cfgHash, catHash, effectiveSuspend, accessFrozen,
		digests, stageRes, nextRBExpiryAt, prevState.stageSeq, prevState.statusOnlySeq,
	)
	return ctrl.Result{RequeueAfter: requeueAfter}, nil
}

func (r *WorkspaceReconciler) runUsageFastPath(
	ctx context.Context,
	ws, orig *v1.Workspace,
	cfg *platform.Config,
	ns string,
	effectiveSuspend bool,
	ttlRequeue time.Duration,
	prevState workspaceSyncState,
) (ctrl.Result, error) {
	r.refreshWorkspaceQueueUsage(ctx, ws, cfg, ns, effectiveSuspend)
	now := r.now()
	var rbRemaining time.Duration
	if !prevState.nextRBExpiryAt.IsZero() {
		if rem := prevState.nextRBExpiryAt.Sub(now); rem > 0 {
			rbRemaining = rem
		} else {
			rbRemaining = time.Millisecond
		}
	}
	var sharedRemaining time.Duration
	if !prevState.nextSharedResyncAt.IsZero() {
		if rem := prevState.nextSharedResyncAt.Sub(now); rem > 0 {
			sharedRemaining = rem
		} else {
			sharedRemaining = time.Millisecond
		}
	}
	debounce := r.usageStatusDebounce()
	if debounce > 0 && !prevState.lastUsagePatchAt.IsZero() {
		if elapsed := now.Sub(prevState.lastUsagePatchAt); elapsed < debounce {
			return ctrl.Result{RequeueAfter: minPositiveDuration(ttlRequeue, rbRemaining, sharedRemaining, debounce-elapsed)}, nil
		}
	}
	r.recordUsagePatched(ws.Name, now, prevState.statusOnlySeq)
	ws.Status.ObservedGeneration = ws.Generation
	if err := r.patchCoreStatus(ctx, ws, orig, ns, effectiveSuspend); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: minPositiveDuration(ttlRequeue, rbRemaining, sharedRemaining)}, nil
}

// refreshIfStaleCache guards against stale informer cache snapshots immediately
// after our own status write: if in-memory syncState already recorded this
// generation as synced, but the cached Workspace is behind (missing
// ObservedGeneration or NamespaceReady), refresh via apiReader so stage
// short-circuits and status merges never clobber persisted conditions.
func (r *WorkspaceReconciler) refreshIfStaleCache(
	ctx context.Context,
	key types.NamespacedName,
	ws, orig *v1.Workspace,
	cfg *platform.Config,
	prevState workspaceSyncState,
	hasPrev bool,
	ttlRequeue time.Duration,
	effectiveSuspend, accessFrozen bool,
) (*v1.Workspace, *v1.Workspace, time.Duration, bool, bool, error) {
	if !hasPrev || !prevState.synced ||
		(ws.Status.ObservedGeneration >= prevState.generation &&
			meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionNamespace)) {
		return ws, orig, ttlRequeue, effectiveSuspend, accessFrozen, nil
	}
	fresh := &v1.Workspace{}
	if getErr := r.apiReader().Get(ctx, key, fresh); getErr != nil {
		return ws, orig, ttlRequeue, effectiveSuspend, accessFrozen, nil
	}
	ws = fresh
	orig = ws.DeepCopy()
	if !ws.DeletionTimestamp.IsZero() {
		return ws, orig, ttlRequeue, effectiveSuspend, accessFrozen, nil
	}
	ns := targetNamespace(ws, cfg)
	if err := r.resolveTemplateDefaults(ctx, ws, cfg); err != nil {
		return ws, orig, ttlRequeue, effectiveSuspend, accessFrozen, err
	}
	ws.Status.Namespace = ns
	orig.Generation = ws.Generation
	orig.ResourceVersion = ws.ResourceVersion
	expired, nextTTL := r.evaluateWorkspaceTTL(ws, orig)
	effectiveSuspend = ws.Spec.Suspend || expired
	accessFrozen = accessFreezeActive(ws, expired)
	return ws, orig, nextTTL, effectiveSuspend, accessFrozen, nil
}

// mutateWorkspaceFinalizer atomically adds or removes a single finalizer on a
// Workspace using optimistic locking and retry-on-conflict against a fresh read,
// preventing concurrent WorkspaceReconciler and WorkspaceRegistryReconciler
// finalizer patches from clobbering or re-adding each other's finalizers.
func mutateWorkspaceFinalizer(
	ctx context.Context,
	c client.Client,
	reader client.Reader,
	wsName, finalizer string,
	add bool,
) error {
	if reader == nil {
		reader = c
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &v1.Workspace{}
		if err := reader.Get(ctx, types.NamespacedName{Name: wsName}, latest); err != nil {
			return client.IgnoreNotFound(err)
		}
		if add {
			if !latest.DeletionTimestamp.IsZero() || controllerutil.ContainsFinalizer(latest, finalizer) {
				return nil
			}
		} else if !controllerutil.ContainsFinalizer(latest, finalizer) {
			return nil
		}
		base := latest.DeepCopy()
		if add {
			controllerutil.AddFinalizer(latest, finalizer)
		} else {
			controllerutil.RemoveFinalizer(latest, finalizer)
		}
		err := c.Patch(ctx, latest, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
		if !add && apierrors.IsNotFound(err) {
			return nil
		}
		return err
	})
}

// patchCoreStatus commits WorkspaceReconciler's status fields and retries once
// on optimistic-lock conflicts while preserving WorkspaceRegistryReconciler's
// authoritative Status.Registry and ConditionRegistry when async registry mode is active.
func (r *WorkspaceReconciler) patchCoreStatus(
	ctx context.Context,
	ws, orig *v1.Workspace,
	ns string,
	effectiveSuspend bool,
) error {
	err := patchStatusIfChanged(ctx, r, ws, orig, &ws.Status, &orig.Status)
	if err == nil || !apierrors.IsConflict(err) || !r.RegistryAsyncEnabled {
		return err
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &v1.Workspace{}
		if getErr := r.apiReader().Get(ctx, types.NamespacedName{Name: ws.Name}, latest); getErr != nil {
			return client.IgnoreNotFound(getErr)
		}
		latestOrig := latest.DeepCopy()
		latestReg := latest.Status.Registry.DeepCopy()
		latestRegCond := meta.FindStatusCondition(latest.Status.Conditions, v1.ConditionRegistry)
		latest.Status = *ws.Status.DeepCopy()
		latest.Status.Registry = latestReg
		// BUG-20: Authoritatively replace core-owned conditions from this reconcile
		// (so intentionally removed conditions such as cleared Network/Quota/Queues/Expired
		// are never resurrected as zombies on 409 retry), while preserving only
		// ConditionRegistry owned by WorkspaceRegistryReconciler.
		mergedConds := make([]metav1.Condition, 0, len(ws.Status.Conditions)+1)
		for _, c := range ws.Status.Conditions {
			if c.Type == v1.ConditionRegistry {
				continue
			}
			mergedConds = append(mergedConds, c)
		}
		if latestRegCond != nil {
			meta.SetStatusCondition(&mergedConds, *latestRegCond)
		}
		latest.Status.Conditions = mergedConds
		allReady := meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionReady)
		if !allReady && r.evaluateRegistryReadiness(latest) {
			// Re-evaluate Ready when the concurrent update just turned RegistryReady=True.
			allReady = meta.IsStatusConditionTrue(latest.Status.Conditions, v1.ConditionNamespace) &&
				!hasFalseStageCondition(latest.Status.Conditions)
		} else if allReady && !r.evaluateRegistryReadiness(latest) {
			allReady = false
		}
		r.finalizeWorkspaceStatus(latest, latestOrig, ns, allReady, effectiveSuspend)
		return patchStatusIfChanged(ctx, r, latest, latestOrig, &latest.Status, &latestOrig.Status)
	})
}

func hasFalseStageCondition(conds []metav1.Condition) bool {
	for _, ct := range []string{v1.ConditionNetwork, v1.ConditionQuota, v1.ConditionQueues, v1.ConditionRegistry} {
		if c := meta.FindStatusCondition(conds, ct); c != nil && c.Status == metav1.ConditionFalse {
			return true
		}
	}
	return false
}

func (r *WorkspaceReconciler) patchErrorStatus(ctx context.Context, ws, orig *v1.Workspace) error {
	err := patchStatusIfChanged(ctx, r, ws, orig, &ws.Status, &orig.Status)
	if err == nil || !apierrors.IsConflict(err) {
		return err
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &v1.Workspace{}
		if getErr := r.apiReader().Get(ctx, types.NamespacedName{Name: ws.Name}, latest); getErr != nil {
			return client.IgnoreNotFound(getErr)
		}
		latestOrig := latest.DeepCopy()
		latestReg := latest.Status.Registry.DeepCopy()
		latestRegCond := meta.FindStatusCondition(latest.Status.Conditions, v1.ConditionRegistry)
		latest.Status = *ws.Status.DeepCopy()
		if r.RegistryAsyncEnabled {
			latest.Status.Registry = latestReg
		}
		if latest.Status.AppliedTemplate == nil && latestOrig.Status.AppliedTemplate != nil && ws.Spec.TemplateRef != nil {
			latest.Status.AppliedTemplate = latestOrig.Status.AppliedTemplate.DeepCopy()
		}
		if r.RegistryAsyncEnabled {
			mergedConds := make([]metav1.Condition, 0, len(ws.Status.Conditions)+1)
			for _, c := range ws.Status.Conditions {
				if c.Type == v1.ConditionRegistry {
					continue
				}
				mergedConds = append(mergedConds, c)
			}
			if latestRegCond != nil {
				meta.SetStatusCondition(&mergedConds, *latestRegCond)
			}
			latest.Status.Conditions = mergedConds
		}
		return patchStatusIfChanged(ctx, r, latest, latestOrig, &latest.Status, &latestOrig.Status)
	})
}

func (r *WorkspaceReconciler) handleReconcileError(
	ctx context.Context, ws, orig *v1.Workspace, err error,
) (ctrl.Result, error) {
	// B7: preserve the previous ObservedGeneration on failure so retries always
	// re-run full alignment.
	ws.Status.ObservedGeneration = orig.Status.ObservedGeneration
	if _, ok := errors.AsType[*namespaceConflictError](err); ok {
		ws.Status.Phase = phaseFailed
		setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, reasonNamespaceConflict, err.Error())
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, reasonNamespaceConflict, err.Error())
		if conditionReason(orig.Status.Conditions, v1.ConditionReady) != reasonNamespaceConflict {
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonNamespaceConflict, "EnsureNamespace", "%s", err.Error())
		}
		return ctrl.Result{}, r.patchErrorStatus(ctx, ws, orig)
	}
	if _, ok := errors.AsType[*namespaceNotFoundError](err); ok {
		ws.Status.Phase = phaseFailed
		setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, reasonNamespaceNotFound, err.Error())
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, reasonNamespaceNotFound, err.Error())
		if conditionReason(orig.Status.Conditions, v1.ConditionReady) != reasonNamespaceNotFound {
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonNamespaceNotFound, "EnsureNamespace", "%s", err.Error())
		}
		if patchErr := r.patchErrorStatus(ctx, ws, orig); patchErr != nil {
			return ctrl.Result{}, patchErr
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}
	if _, ok := errors.AsType[*namespaceTerminatingError](err); ok {
		ws.Status.Phase = phasePending
		setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "NamespaceTerminating", err.Error())
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, "NamespaceTerminating", err.Error())
		if patchErr := r.patchErrorStatus(ctx, ws, orig); patchErr != nil {
			return ctrl.Result{}, patchErr
		}
		return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}
	if _, ok := errors.AsType[*templateNotFoundError](err); ok {
		ws.Status.Phase = phasePending
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, reasonTemplateNotFound, err.Error())
		_ = r.patchErrorStatus(ctx, ws, orig)
		return ctrl.Result{}, err
	}
	ws.Status.Phase = phaseFailed
	setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, "ReconcileError", err.Error())
	_ = r.patchErrorStatus(ctx, ws, orig)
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

type namespaceNotFoundError struct{ ns string }

func (e *namespaceNotFoundError) Error() string {
	return fmt.Sprintf("target namespace %s does not exist (adoptExistingNamespace=true requires an existing namespace)", e.ns)
}

type namespaceTerminatingError struct{ ns string }

func (e *namespaceTerminatingError) Error() string {
	return fmt.Sprintf("namespace %s is terminating; waiting for deletion to complete", e.ns)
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
	metrics.DeleteRegistry(name)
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

func unstructuredSpecChanged(oldObj, newObj client.Object) bool {
	oldU, ok1 := oldObj.(*unstructured.Unstructured)
	newU, ok2 := newObj.(*unstructured.Unstructured)
	if !ok1 || !ok2 {
		return false
	}
	return !equality.Semantic.DeepEqual(oldU.Object["spec"], newU.Object["spec"])
}

func unstructuredManagedChildWatchPredicate() predicate.Predicate {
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
			// CRDs without subresources.status (ReferenceGrant, MultiNetworkPolicy)
			// do not bump metadata.generation on spec mutations, and MultiNetworkPolicy
			// binds to its RoCE NAD via annotation k8s.v1.cni.cncf.io/policy-for.
			return e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() ||
				e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero() ||
				!maps.Equal(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels()) ||
				e.ObjectOld.GetAnnotations()["k8s.v1.cni.cncf.io/policy-for"] != e.ObjectNew.GetAnnotations()["k8s.v1.cni.cncf.io/policy-for"] ||
				unstructuredSpecChanged(e.ObjectOld, e.ObjectNew)
		},
	}
}

func managedTenantConfigMapWatchPredicate(platformNS string) predicate.Predicate {
	isTenantManagedCM := func(o client.Object) bool {
		return o != nil && o.GetNamespace() != platformNS && isManagedByWorkspace(o) &&
			o.GetLabels()[naming.LabelWorkspace] != ""
	}
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(e event.DeleteEvent) bool { return isTenantManagedCM(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldCM, ok1 := e.ObjectOld.(*corev1.ConfigMap)
			newCM, ok2 := e.ObjectNew.(*corev1.ConfigMap)
			if !ok1 || !ok2 {
				return false
			}
			if !isTenantManagedCM(oldCM) && !isTenantManagedCM(newCM) {
				return false
			}
			return oldCM.DeletionTimestamp.IsZero() != newCM.DeletionTimestamp.IsZero() ||
				!maps.Equal(oldCM.Labels, newCM.Labels) ||
				!maps.Equal(oldCM.Data, newCM.Data) ||
				!byteMapEqual(oldCM.BinaryData, newCM.BinaryData)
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

func queueWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(e event.DeleteEvent) bool { return isManagedByWorkspace(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldQ, ok1 := e.ObjectOld.(*unstructured.Unstructured)
			newQ, ok2 := e.ObjectNew.(*unstructured.Unstructured)
			if !ok1 || !ok2 {
				return false
			}
			if !isManagedByWorkspace(oldQ) && !isManagedByWorkspace(newQ) {
				return false
			}
			return queueSpecOrMetaChanged(oldQ, newQ) || queueUsageFieldsChanged(oldQ, newQ)
		},
	}
}

func registryConditionChangedPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldWS, ok1 := e.ObjectOld.(*v1.Workspace)
			newWS, ok2 := e.ObjectNew.(*v1.Workspace)
			if !ok1 || !ok2 {
				return false
			}
			oldCond := meta.FindStatusCondition(oldWS.Status.Conditions, v1.ConditionRegistry)
			newCond := meta.FindStatusCondition(newWS.Status.Conditions, v1.ConditionRegistry)
			if (oldCond == nil) != (newCond == nil) {
				return true
			}
			if oldCond == nil {
				return false
			}
			return oldCond.Status != newCond.Status || oldCond.Reason != newCond.Reason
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
			r.markStagesDirty(w, stageQueue)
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
			ws.Status.AppliedTemplate != nil ||
			!ShardFor(ws.Name, r.ShardID, r.ShardCount) {
			continue
		}
		r.markStagesDirty(ws.Name, stageAll)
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
		r.markStagesDirty(ws.Name, stageQuota)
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

	byWorkspaceChildStage := func(stageMask uint8) handler.EventHandler {
		return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
			w := workspaceNameForObject(ctx, mgr.GetClient(), o)
			if w != "" && ShardFor(w, r.ShardID, r.ShardCount) {
				r.markStagesDirty(w, stageMask)
				return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: w}}}
			}
			return nil
		})
	}
	managed := builder.WithPredicates(namespaceRelevantPredicate, predicate.NewPredicateFuncs(func(o client.Object) bool {
		return o.GetLabels()[naming.LabelWorkspace] != ""
	}))
	allWorkspacesStage := func(stageMask uint8) handler.EventHandler {
		return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
			if stageMask != 0 {
				r.markAllStagesDirty(stageMask)
			}
			return r.listShardedWorkspaceRequests(ctx, mgr.GetClient())
		})
	}
	platformOrSharedCMChanged := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		if o != nil && o.GetNamespace() == platformNS && o.GetName() == platform.ConfigMapName {
			if r.Config != nil {
				r.Config.Invalidate()
				if updatedCfg, err := r.Config.Get(ctx); err == nil {
					r.updateSharedSourceWatchSets(updatedCfg)
				}
			}
			r.sharedNegCache.invalidateAll()
			r.configGen.Add(1)
			// Do NOT dirty all stages on platform ConfigMap update: per-stage digests
			// compare precomputed NetworkHash/DefaultQuotaHash/ComputeHash/SharedResourcesHash
			// so only stages whose config section actually changed re-run (PERF-01).
			return r.listShardedWorkspaceRequests(ctx, mgr.GetClient())
		}
		r.sharedNegCache.invalidateAll()
		r.markAllStagesDirty(stageShared)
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

	wsPreds := predicate.Or(specOrDeletionPredicate, registryConditionChangedPredicate())
	b := ctrl.NewControllerManagedBy(mgr).
		For(&v1.Workspace{}, builder.WithPredicates(
			workspaceShardPredicate(r.ShardID, r.ShardCount),
			wsPreds,
		)).
		Watches(&corev1.Namespace{}, byWorkspaceChildStage(stageNamespace), managed).
		Watches(&corev1.ConfigMap{}, platformOrSharedCMChanged, builder.WithPredicates(r.platformOrSharedConfigMapPredicate(platformNS)))
	if !r.CoreWorkspaceDisabled {
		b = b.Watches(&v1.WorkspaceTemplate{}, templateCreated, builder.WithPredicates(templateCreateOnly)).
			Watches(&corev1.ServiceAccount{}, allWorkspacesStage(stageIdentity), builder.WithPredicates(platformSAPredicate(r.managersNamespace()))).
			Watches(&corev1.ConfigMap{}, byWorkspaceChildStage(stageShared), builder.WithPredicates(managedTenantConfigMapWatchPredicate(platformNS))).
			Watches(&rbacv1.RoleBinding{}, byWorkspaceChildStage(stageIdentity), builder.WithPredicates(roleBindingWatchPredicate()))
	}
	if !r.NetworkDisabled {
		b = b.Watches(&networkingv1.NetworkPolicy{}, byWorkspaceChildStage(stageNetwork), builder.WithPredicates(networkPolicyWatchPredicate()))
		unstrPred := unstructuredManagedChildWatchPredicate()
		if r.optionalKindAvailable("cilium", cilium.NetworkPolicyGVK, cilium.Installed) {
			b = b.Watches(unstructuredCacheKey(cilium.NetworkPolicyGVK), byWorkspaceChildStage(stageNetwork), builder.WithPredicates(unstrPred))
		}
		if r.optionalKindAvailable("multus", multus.MultiNetworkPolicyGVK, multus.Installed) {
			b = b.Watches(unstructuredCacheKey(multus.MultiNetworkPolicyGVK), byWorkspaceChildStage(stageNetwork), builder.WithPredicates(unstrPred))
		}
		if r.optionalKindAvailable("gatewayapi", gateway.ReferenceGrantGVK, gateway.Installed) {
			b = b.Watches(unstructuredCacheKey(gateway.ReferenceGrantGVK), byWorkspaceChildStage(stageNetwork), builder.WithPredicates(unstrPred))
		}
	}
	if !r.QuotaDisabled {
		b = b.Watches(&corev1.ResourceQuota{}, byWorkspaceChildStage(stageQuota), builder.WithPredicates(resourceQuotaWatchPredicate())).
			Watches(&corev1.LimitRange{}, byWorkspaceChildStage(stageQuota), builder.WithPredicates(limitRangeWatchPredicate())).
			Watches(storageClassPartialMetadata(), storageClassChanged, builder.WithPredicates(createOrDeleteOnly), builder.OnlyMetadata)
	}
	if r.Kueue && !r.QueueDisabled {
		qHandler := r.queueWatchHandler(mgr.GetClient())
		qPred := queueWatchPredicate()
		b = b.Watches(unstructuredCacheKey(kueue.ClusterQueueGVK), qHandler, builder.WithPredicates(qPred)).
			Watches(unstructuredCacheKey(kueue.LocalQueueGVK), qHandler, builder.WithPredicates(qPred))
	}
	if r.Catalog != nil && !r.QueueDisabled {
		b = b.WatchesRawSource(source.Channel(r.Catalog.Subscribe(), allWorkspacesStage(stageQueue)))
	}
	if !r.SharedSecretSyncDisabled && !r.CoreWorkspaceDisabled {
		b = b.Watches(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
			r.sharedNegCache.invalidateAll()
			r.markAllStagesDirty(stageShared)
			return r.listShardedWorkspaceRequests(ctx, mgr.GetClient())
		}), builder.WithPredicates(r.sharedSourceSecretPredicate(platformNS)))
	}

	return b.
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("workspace").
		Complete(r)
}

func statusPatch(orig client.Object) client.Patch {
	return client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})
}
