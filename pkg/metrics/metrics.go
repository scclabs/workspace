// Package metrics registers Prometheus gauges and counters for ResourcePool
// capacity, Cohort invariants, Workspace/NamespaceQueue showback, registry
// robot health, webhook admissions, and modular CR readiness.
package metrics

import (
	"sync"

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

	cohortPhases = []string{"Ready", "Degraded", "Oversubscribed"}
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

	cohortMu          sync.Mutex
	lastCohortFlavors = map[string]struct{}{}
)

func init() {
	ctrlmetrics.Registry.MustRegister(
		poolGPUTotal,
		poolGPUAllocated,
		poolGPUFree,
		poolGPUReclaimable,
		poolGPUHotSpare,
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
		registryRotationFailuresTotal,
		webhookAdmissionsTotal,
		modularReady,
	)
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
}

// DeletePool removes metrics for a deleted ResourcePool.
func DeletePool(name string) {
	poolGPUTotal.DeletePartialMatch(prometheus.Labels{labelPool: name})
	poolGPUAllocated.DeletePartialMatch(prometheus.Labels{labelPool: name})
	poolGPUFree.DeletePartialMatch(prometheus.Labels{labelPool: name})
	poolGPUReclaimable.DeletePartialMatch(prometheus.Labels{labelPool: name})
	poolGPUHotSpare.DeletePartialMatch(prometheus.Labels{labelPool: name})
}

// ObserveWorkspace records readiness and guaranteed GPU quotas for one Workspace.
func ObserveWorkspace(workspace string, ready bool, guaranteedByFamily map[string]int32) {
	workspaceReady.WithLabelValues(workspace).Set(boolGauge(ready))
	workspaceGuaranteedGPUs.DeletePartialMatch(prometheus.Labels{labelWorkspace: workspace})
	for fam, count := range guaranteedByFamily {
		workspaceGuaranteedGPUs.WithLabelValues(workspace, fam).Set(float64(count))
	}
}

// DeleteWorkspace removes metrics for a deleted Workspace.
func DeleteWorkspace(workspace string) {
	workspaceReady.DeleteLabelValues(workspace)
	workspaceGuaranteedGPUs.DeletePartialMatch(prometheus.Labels{labelWorkspace: workspace})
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
// showback gauges for one NamespaceQueue.
func ObserveNamespaceQueue(
	namespace string, ready, suspended bool, allocByFamilyQueue map[QueueAllocKey]int32,
) {
	queueReady.WithLabelValues(namespace).Set(boolGauge(ready))
	queueSuspended.WithLabelValues(namespace).Set(boolGauge(suspended))
	queueAllocatedGPUs.DeletePartialMatch(prometheus.Labels{labelNamespace: namespace})
	for key, count := range allocByFamilyQueue {
		queueAllocatedGPUs.WithLabelValues(namespace, key.Family, key.QueueClass).Set(float64(count))
	}
}

// DeleteNamespaceQueue removes metrics for a deleted NamespaceQueue.
func DeleteNamespaceQueue(namespace string) {
	queueReady.DeleteLabelValues(namespace)
	queueSuspended.DeleteLabelValues(namespace)
	queueAllocatedGPUs.DeletePartialMatch(prometheus.Labels{labelNamespace: namespace})
}

// ObserveRegistryRobotExpiry records remaining seconds until a managed registry robot expires.
func ObserveRegistryRobotExpiry(namespace, secret string, secondsRemaining float64) {
	registryRobotExpirySeconds.WithLabelValues(namespace, secret).Set(secondsRemaining)
}

// DeleteRegistryRobotMetrics removes robot expiry and rotation failure series for a Secret.
func DeleteRegistryRobotMetrics(namespace, secret string) {
	registryRobotExpirySeconds.DeleteLabelValues(namespace, secret)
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
