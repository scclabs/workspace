// Package metrics registers Prometheus gauges for ResourcePool physical capacity
// and Workspace guaranteed GPU quotas.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
)

const (
	labelPool         = "pool"
	labelProvisioning = "provisioning"
	labelWorkspace    = "workspace"
	labelFamily       = "family"
)

var (
	poolLabels      = []string{labelPool, labelProvisioning}
	quotaLabels     = []string{labelWorkspace, labelFamily}
	workspaceLabels = []string{labelWorkspace}
)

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
	)
}

// ObservePool refreshes Prometheus gauges for one ResourcePool.
func ObservePool(name, provisioning string, st v1.ResourcePoolStatus) {
	poolGPUTotal.WithLabelValues(name, provisioning).Set(float64(st.TotalGPU))
	poolGPUAllocated.WithLabelValues(name, provisioning).Set(float64(st.AllocatedGPU))
	poolGPUFree.WithLabelValues(name, provisioning).Set(float64(st.FreeGPU))
	poolGPUReclaimable.WithLabelValues(name, provisioning).Set(float64(st.ReclaimableSpotGPU))
	poolGPUHotSpare.WithLabelValues(name, provisioning).Set(float64(st.HotSpareGPU))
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
	v := 0.0
	if ready {
		v = 1.0
	}
	workspaceReady.WithLabelValues(workspace).Set(v)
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
