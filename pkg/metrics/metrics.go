// Package metrics registers Prometheus gauges and counters for ResourcePool
// capacity, Cohort invariants, Workspace/NamespaceQueue showback, registry
// robot health, webhook admissions, and modular CR readiness.
package metrics

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
)

const (
	labelPool       = "pool"
	labelWorkspace  = "workspace"
	labelFamily     = "family"
	labelPhase      = "phase"
	labelFlavor     = "flavor"
	labelNamespace  = "namespace"
	labelQueueClass = "queue_class"
	labelSecret     = "secret"
	labelWebhook    = "webhook"
	labelResult     = "result"
	labelReason     = "reason"
	labelKind       = "kind"
	labelName       = "name"
	labelStage      = "stage"
	labelAction     = "action"
	labelCostCenter = "cost_center"
)

var (
	poolLabels         = []string{labelPool}
	quotaLabels        = []string{labelWorkspace, labelFamily}
	workspaceLabels    = []string{labelWorkspace}
	phaseLabels        = []string{labelPhase}
	flavorLabels       = []string{labelFlavor}
	namespaceLabels    = []string{labelNamespace}
	queueAllocLabels   = []string{labelNamespace, labelFamily, labelQueueClass}
	robotLabels        = []string{labelNamespace, labelSecret}
	webhookLabels      = []string{labelWebhook, labelResult, labelReason}
	modularReadyLabels = []string{labelKind, labelName}
	expiredLabels      = []string{labelWorkspace, labelStage}
	idleReaperLabels   = []string{labelNamespace, labelAction}
	gpuSecondsLabels   = []string{labelWorkspace, labelFamily, labelQueueClass, labelCostCenter}

	cohortPhases = []string{"Ready", "Degraded", "Oversubscribed"}
)

// Stages reported by workspace_expired for the two-phase expiry lifecycle.
const (
	// ExpiredStageSuspended marks a Workspace whose expiresAt passed and whose queues
	// were suspended (the resource still exists).
	ExpiredStageSuspended = "suspended"
	// ExpiredStageRetentionExpired marks a Workspace past its post-expiry grace period.
	ExpiredStageRetentionExpired = "retention_expired"
)

var expiredStages = []string{ExpiredStageSuspended, ExpiredStageRetentionExpired}

// Stages reported by workspace_budget_utilization_ratio consumers.
const (
	// BudgetStateWithinBudget means consumption is below the warning threshold.
	BudgetStateWithinBudget = "WithinBudget"
	// BudgetStateWarning means consumption crossed warningThresholdPercent.
	BudgetStateWarning = "Warning"
	// BudgetStateExceeded means consumption reached or exceeded the budget limit.
	BudgetStateExceeded = "Exceeded"
)

// Idle reaper action label values for workspace_idle_reaper_actions_total.
const (
	IdleActionWarn  = "Warn"
	IdleActionEvict = "Evict"
	// IdleActionSkip counts samples the reaper refused to act on because the
	// metrics backend failed or returned no series for the namespace. Skips are
	// recorded separately so a monitoring outage never looks like idleness.
	IdleActionSkip = "Skip"
)

// CohortFlavorMetric carries one hardware flavor's cohort capacity breakdown for Prometheus export.
type CohortFlavorMetric struct {
	Flavor                string
	SchedulableGPUs       int32
	ReservedGPUs          int32
	HotSpareGPUs          int32
	SellableGuaranteeGPUs int32
	ShortfallGPUs         int32
}

// QueueAllocKey identifies a (hardware family, queue class) allocation bucket for one namespace.
type QueueAllocKey struct {
	Family     string
	QueueClass string
}

var (
	poolGPUTotal = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_resourcepool_gpu_total",
		Help: "Total allocatable GPUs in a ResourcePool.",
	}, poolLabels)

	poolGPUAllocated = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_resourcepool_gpu_allocated",
		Help: "Allocated GPUs in a ResourcePool.",
	}, poolLabels)

	poolGPUFree = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_resourcepool_gpu_free",
		Help: "Free schedulable GPUs in a ResourcePool.",
	}, poolLabels)

	poolGPUReclaimable = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_resourcepool_gpu_reclaimable_spot",
		Help: "Reclaimable Spot/Tidal GPUs in a ResourcePool.",
	}, poolLabels)

	poolGPUHotSpare = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_resourcepool_gpu_hot_spare",
		Help: "N+1 hot-spare GPU reserve withheld in a ResourcePool.",
	}, poolLabels)

	poolUnhealthyNodes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_resourcepool_unhealthy_nodes",
		Help: "Nodes flagged hardware-unhealthy by the ResourcePool health check.",
	}, poolLabels)

	computeGPUSecondsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "workspace_compute_gpu_seconds_total",
		Help: "Cumulative GPU-seconds consumed by a Workspace, by hardware family and queue class.",
	}, gpuSecondsLabels)

	budgetUtilizationRatio = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_budget_utilization_ratio",
		Help: "Consumed budget as a ratio of limitGPUHours for a Workspace.",
	}, workspaceLabels)

	workspaceExpired = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_expired",
		Help: "Whether a Workspace reached the given expiry stage (1) or not (0).",
	}, expiredLabels)

	idleReaperActionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "workspace_idle_reaper_actions_total",
		Help: "Total idle GPU reaper warnings and evictions by namespace and action.",
	}, idleReaperLabels)

	workspaceGuaranteedGPUs = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_compute_guaranteed_gpus",
		Help: "Configured guaranteed GPUs for a Workspace by hardware family.",
	}, quotaLabels)

	workspaceReady = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_ready",
		Help: "Whether a Workspace is Ready (1) or not (0).",
	}, workspaceLabels)

	cohortInvariantHeld = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "workspace_cohort_invariant_held",
		Help: "Whether the shared compute cohort capacity invariant holds (1) or is violated (0).",
	})

	cohortPhase = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_cohort_phase",
		Help: "Active cohort capacity phase indicator (1 for active phase, 0 for others).",
	}, phaseLabels)

	cohortFlavorSchedulableGPUs = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_cohort_flavor_schedulable_gpus",
		Help: "Schedulable GPUs in the shared cohort by hardware flavor.",
	}, flavorLabels)

	cohortFlavorReservedGPUs = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_cohort_flavor_reserved_gpus",
		Help: "Sum of guaranteed tenant GPU reservations in the shared cohort by hardware flavor.",
	}, flavorLabels)

	cohortFlavorHotSpareGPUs = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_cohort_flavor_hot_spare_gpus",
		Help: "N+1 hot-spare GPU reserve withheld in the shared cohort by hardware flavor.",
	}, flavorLabels)

	cohortFlavorSellableGuaranteeGPUs = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_cohort_flavor_sellable_guarantee_gpus",
		Help: "Remaining sellable guaranteed GPU capacity in the shared cohort by hardware flavor.",
	}, flavorLabels)

	cohortFlavorShortfallGPUs = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_cohort_flavor_shortfall_gpus",
		Help: "GPU guarantee shortfall in the shared cohort by hardware flavor.",
	}, flavorLabels)

	queueAllocatedGPUs = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_queue_allocated_gpus",
		Help: "Active GPU allocations by namespace, hardware family, and queue class.",
	}, queueAllocLabels)

	queueReady = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_queue_ready",
		Help: "Whether a NamespaceQueue is Ready (1) or not (0).",
	}, namespaceLabels)

	queueSuspended = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_queue_suspended",
		Help: "Whether a NamespaceQueue is suspended (1) or active (0).",
	}, namespaceLabels)

	registryRobotExpirySeconds = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_registry_robot_expiry_seconds",
		Help: "Seconds remaining until the active registry robot credential expires.",
	}, robotLabels)

	registryRobotExpiryTimestampSeconds = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_registry_robot_expiry_timestamp_seconds",
		Help: "Unix timestamp in seconds when the active registry robot credential expires.",
	}, robotLabels)

	registryRotationFailuresTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "workspace_registry_rotation_failures_total",
		Help: "Total number of registry robot credential rotation failures.",
	}, robotLabels)

	webhookAdmissionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "workspace_webhook_admissions_total",
		Help: "Total admission webhook decisions by webhook, result, and reason.",
	}, webhookLabels)

	modularReady = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_modular_ready",
		Help: "Whether a modular Namespace* CR is Ready (1) or not (0).",
	}, modularReadyLabels)

	compactCardinality atomic.Bool

	cohortMu          sync.Mutex
	lastCohortFlavors = map[string]struct{}{}

	workspaceMu       sync.Mutex
	workspaceFamilies = map[string]map[string]struct{}{}

	queueMu        sync.Mutex
	queueAllocKeys = map[string]map[QueueAllocKey]struct{}{}
)

func init() {
	ctrlmetrics.Registry.MustRegister(
		poolGPUTotal,
		poolGPUAllocated,
		poolGPUFree,
		poolGPUReclaimable,
		poolGPUHotSpare,
		poolUnhealthyNodes,
		computeGPUSecondsTotal,
		budgetUtilizationRatio,
		workspaceExpired,
		idleReaperActionsTotal,
		workspaceGuaranteedGPUs,
		workspaceReady,
		cohortInvariantHeld,
		cohortPhase,
		cohortFlavorSchedulableGPUs,
		cohortFlavorReservedGPUs,
		cohortFlavorHotSpareGPUs,
		cohortFlavorSellableGuaranteeGPUs,
		cohortFlavorShortfallGPUs,
		queueAllocatedGPUs,
		queueReady,
		queueSuspended,
		registryRobotExpirySeconds,
		registryRobotExpiryTimestampSeconds,
		registryRotationFailuresTotal,
		webhookAdmissionsTotal,
		modularReady,
	)
}

// SetCardinalityMode configures whether high-cardinality per-family gauges
// (workspace_compute_guaranteed_gpus and workspace_queue_allocated_gpus) are
// skipped while preserving summary gauges. Enabling compact mode also clears
// any previously published high-cardinality series in O(1) per tracked key.
func SetCardinalityMode(compact bool) {
	compactCardinality.Store(compact)
	if !compact {
		return
	}
	workspaceMu.Lock()
	for ws, fams := range workspaceFamilies {
		for fam := range fams {
			workspaceGuaranteedGPUs.DeleteLabelValues(ws, fam)
		}
	}
	clear(workspaceFamilies)
	workspaceMu.Unlock()

	queueMu.Lock()
	for ns, keys := range queueAllocKeys {
		for k := range keys {
			queueAllocatedGPUs.DeleteLabelValues(ns, k.Family, k.QueueClass)
		}
	}
	clear(queueAllocKeys)
	queueMu.Unlock()
}

// IsCompactCardinality reports whether compact metrics cardinality mode is enabled.
func IsCompactCardinality() bool {
	return compactCardinality.Load()
}

func boolGauge(b bool) float64 {
	if b {
		return 1.0
	}
	return 0.0
}

// ObservePool refreshes Prometheus gauges for one ResourcePool.
func ObservePool(name string, st v1.ResourcePoolStatus) {
	poolGPUTotal.WithLabelValues(name).Set(float64(st.TotalGPU))
	poolGPUAllocated.WithLabelValues(name).Set(float64(st.AllocatedGPU))
	poolGPUFree.WithLabelValues(name).Set(float64(st.FreeGPU))
	poolGPUReclaimable.WithLabelValues(name).Set(float64(st.ReclaimableSpotGPU))
	poolGPUHotSpare.WithLabelValues(name).Set(float64(st.HotSpareGPU))
	poolUnhealthyNodes.WithLabelValues(name).Set(float64(st.UnhealthyNodes))
}

// DeletePool removes metrics for a deleted ResourcePool in O(1).
func DeletePool(name string) {
	poolGPUTotal.DeleteLabelValues(name)
	poolGPUAllocated.DeleteLabelValues(name)
	poolGPUFree.DeleteLabelValues(name)
	poolGPUReclaimable.DeleteLabelValues(name)
	poolGPUHotSpare.DeleteLabelValues(name)
	poolUnhealthyNodes.DeleteLabelValues(name)
}

// GPUUsageKey identifies one (hardware family, queue class, cost center)
// allocation bucket for GPU-second showback accounting. CostCenter is the
// Workspace.spec.billing.costCenter value; an empty value is emitted as an
// empty label so pre-billing callers keep working unchanged.
type GPUUsageKey struct {
	Family     string
	QueueClass string
	CostCenter string
}

// AddComputeGPUSeconds accumulates seconds of GPU occupancy for workspace. In compact
// cardinality mode the family, queue-class, and cost-center labels collapse to empty
// strings so the series count stays bounded by the number of Workspaces.
func AddComputeGPUSeconds(workspace string, usage map[GPUUsageKey]int32, seconds float64) {
	if workspace == "" || seconds <= 0 {
		return
	}
	compact := compactCardinality.Load()
	for key, gpus := range usage {
		if gpus <= 0 {
			continue
		}
		family, queueClass, costCenter := key.Family, key.QueueClass, key.CostCenter
		if compact {
			family, queueClass, costCenter = "", "", ""
		}
		computeGPUSecondsTotal.WithLabelValues(workspace, family, queueClass, costCenter).
			Add(float64(gpus) * seconds)
	}
}

// DeleteComputeGPUSeconds drops every GPU-second series for a deleted Workspace.
func DeleteComputeGPUSeconds(workspace string) {
	computeGPUSecondsTotal.DeletePartialMatch(prometheus.Labels{labelWorkspace: workspace})
}

// ObserveBudgetUtilization records consumed/limit budget ratio for a Workspace.
// Ratios outside [0,1] are clamped so a misconfigured budget never breaks queries.
func ObserveBudgetUtilization(workspace string, ratio float64) {
	if workspace == "" {
		return
	}
	ratio = max(0, min(ratio, 1))
	budgetUtilizationRatio.WithLabelValues(workspace).Set(ratio)
}

// DeleteBudgetUtilization removes the budget ratio series for a deleted Workspace.
func DeleteBudgetUtilization(workspace string) {
	budgetUtilizationRatio.DeleteLabelValues(workspace)
}

// ObserveExpired sets the workspace_expired gauge for one expiry stage.
func ObserveExpired(workspace, stage string, expired bool) {
	if workspace == "" || stage == "" {
		return
	}
	workspaceExpired.WithLabelValues(workspace, stage).Set(boolGauge(expired))
}

// ObserveExpiredState publishes every known expiry stage for a Workspace so a stage
// that no longer applies returns to 0 instead of leaving a stale series.
func ObserveExpiredState(workspace string, stages map[string]bool) {
	for _, stage := range expiredStages {
		ObserveExpired(workspace, stage, stages[stage])
	}
}

// DeleteExpired removes all expiry-stage series for a deleted Workspace.
func DeleteExpired(workspace string) {
	workspaceExpired.DeletePartialMatch(prometheus.Labels{labelWorkspace: workspace})
}

// IncIdleReaperAction counts one idle reaper decision for a namespace.
func IncIdleReaperAction(namespace, action string) {
	if namespace == "" || action == "" {
		return
	}
	idleReaperActionsTotal.WithLabelValues(namespace, action).Inc()
}

// DeleteIdleReaperActions removes idle reaper counters for a deleted NamespaceQueue.
func DeleteIdleReaperActions(namespace string) {
	idleReaperActionsTotal.DeletePartialMatch(prometheus.Labels{labelNamespace: namespace})
}

// ObserveWorkspace records readiness and guaranteed GPU quotas for one Workspace,
// updating active families in place without scrape flicker and removing only
// disappeared families in O(1).
func ObserveWorkspace(workspace string, ready bool, guaranteedByFamily map[string]int32) {
	workspaceReady.WithLabelValues(workspace).Set(boolGauge(ready))
	if compactCardinality.Load() {
		return
	}

	workspaceMu.Lock()
	prev := workspaceFamilies[workspace]
	if len(guaranteedByFamily) == 0 {
		for fam := range prev {
			workspaceGuaranteedGPUs.DeleteLabelValues(workspace, fam)
		}
		delete(workspaceFamilies, workspace)
		workspaceMu.Unlock()
		return
	}

	for fam, count := range guaranteedByFamily {
		workspaceGuaranteedGPUs.WithLabelValues(workspace, fam).Set(float64(count))
	}
	if prev == nil {
		next := make(map[string]struct{}, len(guaranteedByFamily))
		for fam := range guaranteedByFamily {
			next[fam] = struct{}{}
		}
		workspaceFamilies[workspace] = next
	} else {
		for fam := range prev {
			if _, ok := guaranteedByFamily[fam]; !ok {
				workspaceGuaranteedGPUs.DeleteLabelValues(workspace, fam)
				delete(prev, fam)
			}
		}
		for fam := range guaranteedByFamily {
			prev[fam] = struct{}{}
		}
	}
	workspaceMu.Unlock()
}

// DeleteWorkspace removes metrics for a deleted Workspace in O(1) per tracked family.
func DeleteWorkspace(workspace string) {
	workspaceReady.DeleteLabelValues(workspace)
	workspaceMu.Lock()
	prev := workspaceFamilies[workspace]
	for fam := range prev {
		workspaceGuaranteedGPUs.DeleteLabelValues(workspace, fam)
	}
	delete(workspaceFamilies, workspace)
	workspaceMu.Unlock()
}

// ObserveCohort records the shared compute cohort capacity invariant, phase, and
// per-flavor breakdown, removing stale flavor series when flavors disappear.
func ObserveCohort(phase string, invariantHeld bool, flavors []CohortFlavorMetric) {
	cohortMu.Lock()
	defer cohortMu.Unlock()

	cohortInvariantHeld.Set(boolGauge(invariantHeld))
	for _, p := range cohortPhases {
		cohortPhase.WithLabelValues(p).Set(boolGauge(p == phase))
	}

	seen := make(map[string]struct{}, len(flavors))
	for _, f := range flavors {
		seen[f.Flavor] = struct{}{}
		cohortFlavorSchedulableGPUs.WithLabelValues(f.Flavor).Set(float64(f.SchedulableGPUs))
		cohortFlavorReservedGPUs.WithLabelValues(f.Flavor).Set(float64(f.ReservedGPUs))
		cohortFlavorHotSpareGPUs.WithLabelValues(f.Flavor).Set(float64(f.HotSpareGPUs))
		cohortFlavorSellableGuaranteeGPUs.WithLabelValues(f.Flavor).Set(float64(f.SellableGuaranteeGPUs))
		cohortFlavorShortfallGPUs.WithLabelValues(f.Flavor).Set(float64(f.ShortfallGPUs))
	}

	for prev := range lastCohortFlavors {
		if _, ok := seen[prev]; !ok {
			cohortFlavorSchedulableGPUs.DeleteLabelValues(prev)
			cohortFlavorReservedGPUs.DeleteLabelValues(prev)
			cohortFlavorHotSpareGPUs.DeleteLabelValues(prev)
			cohortFlavorSellableGuaranteeGPUs.DeleteLabelValues(prev)
			cohortFlavorShortfallGPUs.DeleteLabelValues(prev)
		}
	}
	lastCohortFlavors = seen
}

// ObserveNamespaceQueue records readiness, suspension state, and GPU allocation
// showback gauges for one NamespaceQueue, updating active keys in place without
// scrape flicker and removing only disappeared keys in O(1).
func ObserveNamespaceQueue(
	namespace string, ready, suspended bool, allocByFamilyQueue map[QueueAllocKey]int32,
) {
	queueReady.WithLabelValues(namespace).Set(boolGauge(ready))
	queueSuspended.WithLabelValues(namespace).Set(boolGauge(suspended))
	if compactCardinality.Load() {
		return
	}

	queueMu.Lock()
	prev := queueAllocKeys[namespace]
	if len(allocByFamilyQueue) == 0 {
		for key := range prev {
			queueAllocatedGPUs.DeleteLabelValues(namespace, key.Family, key.QueueClass)
		}
		delete(queueAllocKeys, namespace)
		queueMu.Unlock()
		return
	}

	for key, count := range allocByFamilyQueue {
		queueAllocatedGPUs.WithLabelValues(namespace, key.Family, key.QueueClass).Set(float64(count))
	}
	if prev == nil {
		next := make(map[QueueAllocKey]struct{}, len(allocByFamilyQueue))
		for key := range allocByFamilyQueue {
			next[key] = struct{}{}
		}
		queueAllocKeys[namespace] = next
	} else {
		for key := range prev {
			if _, ok := allocByFamilyQueue[key]; !ok {
				queueAllocatedGPUs.DeleteLabelValues(namespace, key.Family, key.QueueClass)
				delete(prev, key)
			}
		}
		for key := range allocByFamilyQueue {
			prev[key] = struct{}{}
		}
	}
	queueMu.Unlock()
}

// DeleteNamespaceQueue removes metrics for a deleted NamespaceQueue in O(1) per tracked key.
func DeleteNamespaceQueue(namespace string) {
	queueReady.DeleteLabelValues(namespace)
	queueSuspended.DeleteLabelValues(namespace)
	queueMu.Lock()
	prev := queueAllocKeys[namespace]
	for key := range prev {
		queueAllocatedGPUs.DeleteLabelValues(namespace, key.Family, key.QueueClass)
	}
	delete(queueAllocKeys, namespace)
	queueMu.Unlock()
}

// ObserveRegistryRobotExpiry records remaining seconds until a managed registry robot
// expires and derives the corresponding Unix expiry timestamp gauge from time.Now().
// Prefer ObserveRegistryRobotExpiryAt when the exact expiration time.Time is available.
func ObserveRegistryRobotExpiry(namespace, secret string, secondsRemaining float64) {
	registryRobotExpirySeconds.WithLabelValues(namespace, secret).Set(secondsRemaining)
	registryRobotExpiryTimestampSeconds.WithLabelValues(namespace, secret).Set(
		float64(time.Now().Unix()) + secondsRemaining,
	)
}

// ObserveRegistryRobotExpiryAt records both the exact Unix expiration timestamp
// (workspace_registry_robot_expiry_timestamp_seconds) and remaining seconds
// (workspace_registry_robot_expiry_seconds) for a managed registry robot credential.
func ObserveRegistryRobotExpiryAt(namespace, secret string, expiry time.Time) {
	registryRobotExpiryTimestampSeconds.WithLabelValues(namespace, secret).Set(float64(expiry.Unix()))
	registryRobotExpirySeconds.WithLabelValues(namespace, secret).Set(time.Until(expiry).Seconds())
}

// DeleteRegistryRobotMetrics removes robot expiry and rotation failure series for a Secret in O(1).
func DeleteRegistryRobotMetrics(namespace, secret string) {
	registryRobotExpirySeconds.DeleteLabelValues(namespace, secret)
	registryRobotExpiryTimestampSeconds.DeleteLabelValues(namespace, secret)
	registryRotationFailuresTotal.DeleteLabelValues(namespace, secret)
}

// IncRegistryRotationFailure increments the rotation failure counter for a managed registry Secret.
func IncRegistryRotationFailure(namespace, secret string) {
	registryRotationFailuresTotal.WithLabelValues(namespace, secret).Inc()
}

// ObserveWebhookAdmission increments the webhook admission decision counter.
func ObserveWebhookAdmission(webhook, result, reason string) {
	webhookAdmissionsTotal.WithLabelValues(webhook, result, reason).Inc()
}

// ObserveModularReady records the Ready status (1 or 0) for a modular Namespace* CR.
func ObserveModularReady(kind, name string, ready bool) {
	modularReady.WithLabelValues(kind, name).Set(boolGauge(ready))
}

// DeleteModularReady removes readiness metrics for a deleted modular Namespace* CR.
func DeleteModularReady(kind, name string) {
	modularReady.DeleteLabelValues(kind, name)
}
