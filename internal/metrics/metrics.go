// Package metrics registers Prometheus gauges and counters for ResourcePool
// capacity, Cohort invariants, Workspace queue showback, webhook admissions,
// and platform configuration health.
package metrics

import (
	"sync"
	"sync/atomic"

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
	labelWebhook    = "webhook"
	labelResult     = "result"
	labelReason     = "reason"
	labelStage      = "stage"
)

var (
	poolLabels       = []string{labelPool}
	quotaLabels      = []string{labelWorkspace, labelFamily}
	workspaceLabels  = []string{labelWorkspace}
	phaseLabels      = []string{labelPhase}
	flavorLabels     = []string{labelFlavor}
	namespaceLabels  = []string{labelNamespace}
	queueAllocLabels = []string{labelNamespace, labelFamily, labelQueueClass}
	webhookLabels    = []string{labelWebhook, labelResult, labelReason}
	expiredLabels    = []string{labelWorkspace, labelStage}
	gpuSecondsLabels = []string{labelWorkspace, labelFamily, labelQueueClass}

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

	workspaceExpired = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_expired",
		Help: "Whether a Workspace reached the given expiry stage (1) or not (0).",
	}, expiredLabels)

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
		Help: "Whether a Workspace queue is Ready (1) or not (0).",
	}, namespaceLabels)

	queueSuspended = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_queue_suspended",
		Help: "Whether a Workspace queue is suspended (1) or active (0).",
	}, namespaceLabels)

	webhookAdmissionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "workspace_webhook_admissions_total",
		Help: "Total admission webhook decisions by webhook, result, and reason.",
	}, webhookLabels)

	platformConfigValid = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "workspace_platform_config_valid",
		Help: "Whether the workspace-platform ConfigMap parsed cleanly (1) or fell back to last-known-good config (0).",
	})

	registryReady = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_registry_ready",
		Help: "Whether a Workspace Harbor registry integration is Ready (1) or not ready (0).",
	}, workspaceLabels)

	compactCardinality atomic.Bool
	summaryCardinality atomic.Bool

	cohortMu               sync.Mutex
	cohortInvariantRegOnce sync.Once
	lastCohortFlavors      = map[string]struct{}{}

	workspaceMu         sync.Mutex
	workspaceFamilies   = map[string]map[string]struct{}{}
	workspaceReadyState = map[string]bool{}

	expiredMu    sync.Mutex
	expiredState = map[string]map[string]bool{}

	registryMu         sync.Mutex
	registryReadyState = map[string]bool{}

	queueMu        sync.Mutex
	queueAllocKeys = map[string]map[QueueAllocKey]struct{}{}
	queueState     = map[string]struct{ ready, suspended bool }{}

	gpuSecMu   sync.Mutex
	gpuSecKeys = map[string]map[GPUUsageKey]struct{}{}
)

func init() {
	platformConfigValid.Set(1)
	// BUG-07: Do NOT register cohortInvariantHeld in init() with initial value 0;
	// standby HA replicas, dedicated webhooks, shards, and non-Kueue deployments
	// never run CohortProjectionReconciler and would falsely fire
	// WorkspaceCohortOversubscribed (workspace_cohort_invariant_held == 0).
	// Register it lazily on first ObserveCohort() call.
	ctrlmetrics.Registry.MustRegister(
		poolGPUTotal,
		poolGPUAllocated,
		poolGPUFree,
		poolGPUReclaimable,
		poolGPUHotSpare,
		poolUnhealthyNodes,
		computeGPUSecondsTotal,
		workspaceExpired,
		workspaceGuaranteedGPUs,
		workspaceReady,
		cohortPhase,
		cohortFlavorSchedulableGPUs,
		cohortFlavorReservedGPUs,
		cohortFlavorHotSpareGPUs,
		cohortFlavorSellableGuaranteeGPUs,
		cohortFlavorShortfallGPUs,
		queueAllocatedGPUs,
		queueReady,
		queueSuspended,
		webhookAdmissionsTotal,
		platformConfigValid,
		registryReady,
	)
}

// SetSummaryCardinalityMode enables ultra-low-cardinality summary mode for 50k-100k+
// Workspaces: per-workspace healthy series are omitted while unhealthy/expired/suspended
// Workspaces remain explicitly reported, and GPU-seconds collapse to a single cluster bucket.
func SetSummaryCardinalityMode(summary bool) {
	if summary {
		SetCardinalityMode(true)
	}
	summaryCardinality.Store(summary)
	if !summary {
		return
	}
	// BUG-19: Purge previously emitted healthy per-workspace gauges on transition to summary mode.
	workspaceMu.Lock()
	for ws, ready := range workspaceReadyState {
		if ready {
			workspaceReady.DeleteLabelValues(ws)
			delete(workspaceReadyState, ws)
		}
	}
	workspaceMu.Unlock()

	expiredMu.Lock()
	for ws, stages := range expiredState {
		for st, exp := range stages {
			if !exp {
				workspaceExpired.DeleteLabelValues(ws, st)
				delete(stages, st)
			}
		}
		if len(stages) == 0 {
			delete(expiredState, ws)
		}
	}
	expiredMu.Unlock()

	registryMu.Lock()
	for ws, ready := range registryReadyState {
		if ready {
			registryReady.DeleteLabelValues(ws)
			delete(registryReadyState, ws)
		}
	}
	registryMu.Unlock()

	queueMu.Lock()
	for ns, st := range queueState {
		if st.ready {
			queueReady.DeleteLabelValues(ns)
		}
		if !st.suspended {
			queueSuspended.DeleteLabelValues(ns)
		}
		if st.ready && !st.suspended {
			delete(queueState, ns)
		}
	}
	queueMu.Unlock()

	gpuSecMu.Lock()
	for ws, keys := range gpuSecKeys {
		if ws == "_cluster" {
			continue
		}
		for k := range keys {
			computeGPUSecondsTotal.DeleteLabelValues(ws, k.Family, k.QueueClass)
		}
		delete(gpuSecKeys, ws)
	}
	gpuSecMu.Unlock()
}

// SetPlatformConfigValid records whether the latest workspace-platform ConfigMap parsed cleanly.
func SetPlatformConfigValid(valid bool) {
	platformConfigValid.Set(boolGauge(valid))
}

// SetCardinalityMode configures whether high-cardinality per-family gauges and labels
// are collapsed while preserving summary gauges. Enabling compact mode clears any
// previously published high-cardinality series atomically under each tracker lock.
func SetCardinalityMode(compact bool) {
	workspaceMu.Lock()
	queueMu.Lock()
	gpuSecMu.Lock()
	compactCardinality.Store(compact)
	if compact {
		for ws, fams := range workspaceFamilies {
			for fam := range fams {
				workspaceGuaranteedGPUs.DeleteLabelValues(ws, fam)
			}
		}
		clear(workspaceFamilies)

		for ns, keys := range queueAllocKeys {
			for k := range keys {
				queueAllocatedGPUs.DeleteLabelValues(ns, k.Family, k.QueueClass)
			}
		}
		clear(queueAllocKeys)

		for ws, keys := range gpuSecKeys {
			for k := range keys {
				if k.Family != "" || k.QueueClass != "" {
					computeGPUSecondsTotal.DeleteLabelValues(ws, k.Family, k.QueueClass)
					delete(keys, k)
				}
			}
			if len(keys) == 0 {
				delete(gpuSecKeys, ws)
			}
		}
	}
	gpuSecMu.Unlock()
	queueMu.Unlock()
	workspaceMu.Unlock()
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

// GPUUsageKey identifies one (hardware family, queue class)
// allocation bucket for GPU-second showback accounting.
type GPUUsageKey struct {
	Family     string
	QueueClass string
}

// AddComputeGPUSeconds accumulates seconds of GPU occupancy for workspace. In compact
// cardinality mode the family and queue-class labels collapse to empty strings; in
// summary mode the workspace label collapses to "_cluster" to keep series O(1).
func AddComputeGPUSeconds(workspace string, usage map[GPUUsageKey]int32, seconds float64) {
	if workspace == "" || seconds <= 0 {
		return
	}
	gpuSecMu.Lock()
	defer gpuSecMu.Unlock()
	summary := summaryCardinality.Load()
	compact := compactCardinality.Load() || summary
	wsLabel := workspace
	if summary {
		wsLabel = "_cluster"
	}
	tracked := gpuSecKeys[wsLabel]
	for key, gpus := range usage {
		if gpus <= 0 {
			continue
		}
		family, queueClass := key.Family, key.QueueClass
		if compact {
			family, queueClass = "", ""
		}
		computeGPUSecondsTotal.WithLabelValues(wsLabel, family, queueClass).
			Add(float64(gpus) * seconds)
		if tracked == nil {
			tracked = map[GPUUsageKey]struct{}{}
			gpuSecKeys[wsLabel] = tracked
		}
		tracked[GPUUsageKey{Family: family, QueueClass: queueClass}] = struct{}{}
	}
}

// DeleteComputeGPUSeconds drops every GPU-second series for a deleted Workspace in O(1)
// per tracked key while holding gpuSecMu to prevent races with concurrent Add calls (BUG-19, RES-03).
func DeleteComputeGPUSeconds(workspace string) {
	gpuSecMu.Lock()
	defer gpuSecMu.Unlock()
	if tracked, ok := gpuSecKeys[workspace]; ok {
		for k := range tracked {
			computeGPUSecondsTotal.DeleteLabelValues(workspace, k.Family, k.QueueClass)
		}
		delete(gpuSecKeys, workspace)
	}
	// Also clear the collapsed compact series if emitted prior to restart.
	computeGPUSecondsTotal.DeleteLabelValues(workspace, "", "")
}

// ObserveExpired sets the workspace_expired gauge for one expiry stage.
func ObserveExpired(workspace, stage string, expired bool) {
	if workspace == "" || stage == "" {
		return
	}
	expiredMu.Lock()
	defer expiredMu.Unlock()
	if summaryCardinality.Load() && !expired {
		workspaceExpired.DeleteLabelValues(workspace, stage)
		if st := expiredState[workspace]; st != nil {
			delete(st, stage)
			if len(st) == 0 {
				delete(expiredState, workspace)
			}
		}
		return
	}
	workspaceExpired.WithLabelValues(workspace, stage).Set(boolGauge(expired))
	st := expiredState[workspace]
	if st == nil {
		st = map[string]bool{}
		expiredState[workspace] = st
	}
	st[stage] = expired
}

// ObserveExpiredState publishes every known expiry stage for a Workspace so a stage
// that no longer applies returns to 0 instead of leaving a stale series.
func ObserveExpiredState(workspace string, stages map[string]bool) {
	for _, stage := range expiredStages {
		ObserveExpired(workspace, stage, stages[stage])
	}
}

// DeleteExpired removes all expiry-stage series for a deleted Workspace in O(1) (RES-03).
func DeleteExpired(workspace string) {
	expiredMu.Lock()
	defer expiredMu.Unlock()
	for _, stage := range expiredStages {
		workspaceExpired.DeleteLabelValues(workspace, stage)
	}
	delete(expiredState, workspace)
}

// ObserveRegistry records readiness of a Workspace's Harbor registry integration.
func ObserveRegistry(workspace string, ready bool) {
	if workspace == "" {
		return
	}
	registryMu.Lock()
	defer registryMu.Unlock()
	if summaryCardinality.Load() && ready {
		registryReady.DeleteLabelValues(workspace)
		delete(registryReadyState, workspace)
		return
	}
	registryReady.WithLabelValues(workspace).Set(boolGauge(ready))
	registryReadyState[workspace] = ready
}

// DeleteRegistry removes registry readiness metrics for a Workspace in O(1).
func DeleteRegistry(workspace string) {
	registryMu.Lock()
	defer registryMu.Unlock()
	registryReady.DeleteLabelValues(workspace)
	delete(registryReadyState, workspace)
}

// ObserveWorkspace records readiness and guaranteed GPU quotas for one Workspace,
// updating active families in place without scrape flicker and removing only
// disappeared families in O(1).
func ObserveWorkspace(workspace string, ready bool, guaranteedByFamily map[string]int32) {
	workspaceMu.Lock()
	defer workspaceMu.Unlock()
	if summaryCardinality.Load() && ready {
		workspaceReady.DeleteLabelValues(workspace)
		delete(workspaceReadyState, workspace)
	} else {
		workspaceReady.WithLabelValues(workspace).Set(boolGauge(ready))
		workspaceReadyState[workspace] = ready
	}
	if compactCardinality.Load() || summaryCardinality.Load() {
		return
	}
	prev := workspaceFamilies[workspace]
	if len(guaranteedByFamily) == 0 {
		for fam := range prev {
			workspaceGuaranteedGPUs.DeleteLabelValues(workspace, fam)
		}
		delete(workspaceFamilies, workspace)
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
}

// DeleteWorkspace removes metrics for a deleted Workspace in O(1) per tracked family.
func DeleteWorkspace(workspace string) {
	workspaceMu.Lock()
	defer workspaceMu.Unlock()
	workspaceReady.DeleteLabelValues(workspace)
	delete(workspaceReadyState, workspace)
	prev := workspaceFamilies[workspace]
	for fam := range prev {
		workspaceGuaranteedGPUs.DeleteLabelValues(workspace, fam)
	}
	delete(workspaceFamilies, workspace)
}

// ObserveCohort records the shared compute cohort capacity invariant, phase, and
// per-flavor breakdown, removing stale flavor series when flavors disappear.
func ObserveCohort(phase string, invariantHeld bool, flavors []CohortFlavorMetric) {
	cohortMu.Lock()
	defer cohortMu.Unlock()

	cohortInvariantHeld.Set(boolGauge(invariantHeld))
	cohortInvariantRegOnce.Do(func() {
		_ = ctrlmetrics.Registry.Register(cohortInvariantHeld)
	})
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
// showback gauges for one Workspace namespace, updating active keys in place without
// scrape flicker and removing only disappeared keys in O(1).
func ObserveNamespaceQueue(
	namespace string, ready, suspended bool, allocByFamilyQueue map[QueueAllocKey]int32,
) {
	queueMu.Lock()
	defer queueMu.Unlock()
	if summaryCardinality.Load() {
		if ready {
			queueReady.DeleteLabelValues(namespace)
		} else {
			queueReady.WithLabelValues(namespace).Set(0)
		}
		if !suspended {
			queueSuspended.DeleteLabelValues(namespace)
		} else {
			queueSuspended.WithLabelValues(namespace).Set(1)
		}
		if ready && !suspended {
			delete(queueState, namespace)
		} else {
			queueState[namespace] = struct{ ready, suspended bool }{ready: ready, suspended: suspended}
		}
	} else {
		queueReady.WithLabelValues(namespace).Set(boolGauge(ready))
		queueSuspended.WithLabelValues(namespace).Set(boolGauge(suspended))
		queueState[namespace] = struct{ ready, suspended bool }{ready: ready, suspended: suspended}
	}
	if compactCardinality.Load() || summaryCardinality.Load() {
		return
	}
	prev := queueAllocKeys[namespace]
	if len(allocByFamilyQueue) == 0 {
		for key := range prev {
			queueAllocatedGPUs.DeleteLabelValues(namespace, key.Family, key.QueueClass)
		}
		delete(queueAllocKeys, namespace)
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
}

// DeleteNamespaceQueue removes queue metrics for a deleted Workspace namespace in O(1) per tracked key.
func DeleteNamespaceQueue(namespace string) {
	queueMu.Lock()
	defer queueMu.Unlock()
	queueReady.DeleteLabelValues(namespace)
	queueSuspended.DeleteLabelValues(namespace)
	delete(queueState, namespace)
	prev := queueAllocKeys[namespace]
	for key := range prev {
		queueAllocatedGPUs.DeleteLabelValues(namespace, key.Family, key.QueueClass)
	}
	delete(queueAllocKeys, namespace)
}

// ObserveWebhookAdmission increments the webhook admission decision counter.
func ObserveWebhookAdmission(webhook, result, reason string) {
	webhookAdmissionsTotal.WithLabelValues(webhook, result, reason).Inc()
}
