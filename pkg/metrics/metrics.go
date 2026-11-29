// Package metrics registers Prometheus gauges for ResourcePool capacity,
// launchable availability and Workspace quotas.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
)

// Label names shared by the pool gauges.
const (
	labelPool      = "pool"
	labelGPUClass  = "gpu_class"
	labelMode      = "mode"
	labelWorkspace = "workspace"
)

var (
	poolLabels       = []string{labelPool, labelGPUClass, labelMode}
	launchableLabels = []string{labelPool, "instance_type"}
	quotaLabels      = []string{labelWorkspace, labelPool, labelGPUClass}
	workspaceLabels  = []string{labelWorkspace}
)

var (
	poolGPUTotal = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_resourcepool_gpu_total",
		Help: "Total schedulable GPUs in a ResourcePool by GPU class and mode.",
	}, poolLabels)

	poolGPUAllocated = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_resourcepool_gpu_allocated",
		Help: "Allocated GPUs in a ResourcePool by GPU class and mode.",
	}, poolLabels)

	poolGPUFree = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_resourcepool_gpu_free",
		Help: "Free schedulable GPUs in a ResourcePool by GPU class and mode.",
	}, poolLabels)

	poolLaunchable = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_resourcepool_launchable_instances",
		Help: "Fragmentation-aware launchable instance count in a ResourcePool.",
	}, launchableLabels)

	workspaceGPUQuota = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workspace_gpu_quota",
		Help: "Configured GPU quota for a Workspace by ResourcePool and GPU class.",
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
		poolLaunchable,
		workspaceGPUQuota,
		workspaceReady,
	)
}

// ObservePools refreshes all ResourcePool capacity and launchable gauges.
func ObservePools(pools map[string]v1.ResourcePoolStatus, modes map[string]v1.ResourcePoolMode) {
	poolGPUTotal.Reset()
	poolGPUAllocated.Reset()
	poolGPUFree.Reset()
	poolLaunchable.Reset()
	for name, st := range pools {
		mode := string(modes[name])
		for _, g := range st.GPUs {
			poolGPUTotal.WithLabelValues(name, g.Class, mode).Set(float64(g.Total))
			poolGPUAllocated.WithLabelValues(name, g.Class, mode).Set(float64(g.Allocated))
			poolGPUFree.WithLabelValues(name, g.Class, mode).Set(float64(g.Free))
		}
		for _, l := range st.Launchable {
			poolLaunchable.WithLabelValues(name, l.InstanceType).Set(float64(l.Count))
		}
	}
}

// ObserveWorkspace records readiness and per-pool GPU quotas for one Workspace.
func ObserveWorkspace(workspace string, ready bool, quotas map[string]map[string]int64) {
	v := 0.0
	if ready {
		v = 1.0
	}
	workspaceReady.WithLabelValues(workspace).Set(v)
	workspaceGPUQuota.DeletePartialMatch(prometheus.Labels{labelWorkspace: workspace})
	for pool, byClass := range quotas {
		for cls, count := range byClass {
			workspaceGPUQuota.WithLabelValues(workspace, pool, cls).Set(float64(count))
		}
	}
}

// DeleteWorkspace removes metrics for a deleted Workspace.
func DeleteWorkspace(workspace string) {
	workspaceReady.DeleteLabelValues(workspace)
	workspaceGPUQuota.DeletePartialMatch(prometheus.Labels{labelWorkspace: workspace})
}
