package metrics

import (
	"fmt"
	"math"
	"testing"
	"time"

	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
)

func gatherMetricValue(t *testing.T, name string, wantLabels map[string]string) (float64, bool) {
	t.Helper()
	families, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		t.Fatalf("Gather metrics: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			if len(m.GetLabel()) != len(wantLabels) {
				continue
			}
			matched := true
			for _, lp := range m.GetLabel() {
				if wantLabels[lp.GetName()] != lp.GetValue() {
					matched = false
					break
				}
			}
			if !matched {
				continue
			}
			if g := m.GetGauge(); g != nil {
				return g.GetValue(), true
			}
			if c := m.GetCounter(); c != nil {
				return c.GetValue(), true
			}
		}
	}
	return 0, false
}

func gatherSeriesCount(t *testing.T, name string) int {
	t.Helper()
	families, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		t.Fatalf("Gather metrics: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() == name {
			return len(mf.GetMetric())
		}
	}
	return 0
}

func assertMetric(t *testing.T, name string, labels map[string]string, want float64) {
	t.Helper()
	got, ok := gatherMetricValue(t, name, labels)
	if !ok {
		t.Fatalf("metric %s%v not found", name, labels)
	}
	if got != want {
		t.Fatalf("metric %s%v = %v, want %v", name, labels, got, want)
	}
}

func TestObserveAndDeletePoolAndWorkspace(t *testing.T) {
	ObservePool("pool-test-a", v1.ResourcePoolStatus{
		TotalGPU:           16,
		AllocatedGPU:       8,
		FreeGPU:            6,
		ReclaimableSpotGPU: 2,
		HotSpareGPU:        8,
	})
	assertMetric(t, "workspace_resourcepool_gpu_total", map[string]string{"pool": "pool-test-a"}, 16)
	assertMetric(t, "workspace_resourcepool_gpu_allocated", map[string]string{"pool": "pool-test-a"}, 8)
	assertMetric(t, "workspace_resourcepool_gpu_free", map[string]string{"pool": "pool-test-a"}, 6)
	assertMetric(t, "workspace_resourcepool_gpu_reclaimable_spot", map[string]string{"pool": "pool-test-a"}, 2)
	assertMetric(t, "workspace_resourcepool_gpu_hot_spare", map[string]string{"pool": "pool-test-a"}, 8)
	DeletePool("pool-test-a")
	if _, ok := gatherMetricValue(t, "workspace_resourcepool_gpu_total", map[string]string{"pool": "pool-test-a"}); ok {
		t.Fatalf("expected pool-test-a metrics to be deleted")
	}

	ObserveWorkspace("ws-test-a", true, map[string]int32{"h800-rdma": 8, "5090": 4})
	assertMetric(t, "workspace_ready", map[string]string{"workspace": "ws-test-a"}, 1)
	assertMetric(t, "workspace_compute_guaranteed_gpus", map[string]string{"workspace": "ws-test-a", "family": "h800-rdma"}, 8)
	assertMetric(t, "workspace_compute_guaranteed_gpus", map[string]string{"workspace": "ws-test-a", "family": "5090"}, 4)

	// Updating guarantees drops removed family labels.
	ObserveWorkspace("ws-test-a", false, map[string]int32{"h800-rdma": 4})
	assertMetric(t, "workspace_ready", map[string]string{"workspace": "ws-test-a"}, 0)
	assertMetric(t, "workspace_compute_guaranteed_gpus", map[string]string{"workspace": "ws-test-a", "family": "h800-rdma"}, 4)
	if _, ok := gatherMetricValue(t, "workspace_compute_guaranteed_gpus", map[string]string{"workspace": "ws-test-a", "family": "5090"}); ok {
		t.Fatalf("expected removed family 5090 to be cleared")
	}
	DeleteWorkspace("ws-test-a")
	if _, ok := gatherMetricValue(t, "workspace_ready", map[string]string{"workspace": "ws-test-a"}); ok {
		t.Fatalf("expected ws-test-a ready metric to be deleted")
	}
}

func TestObserveCohortAndStaleFlavorCleanup(t *testing.T) {
	ObserveCohort("Ready", true, []CohortFlavorMetric{
		{
			Flavor:                "h800-rdma",
			SchedulableGPUs:       64,
			ReservedGPUs:          32,
			HotSpareGPUs:          8,
			SellableGuaranteeGPUs: 24,
			ShortfallGPUs:         0,
		},
		{
			Flavor:                "5090",
			SchedulableGPUs:       16,
			ReservedGPUs:          8,
			HotSpareGPUs:          0,
			SellableGuaranteeGPUs: 8,
			ShortfallGPUs:         0,
		},
	})

	assertMetric(t, "workspace_cohort_invariant_held", map[string]string{}, 1)
	assertMetric(t, "workspace_cohort_phase", map[string]string{"phase": "Ready"}, 1)
	assertMetric(t, "workspace_cohort_phase", map[string]string{"phase": "Degraded"}, 0)
	assertMetric(t, "workspace_cohort_phase", map[string]string{"phase": "Oversubscribed"}, 0)
	assertMetric(t, "workspace_cohort_flavor_schedulable_gpus", map[string]string{"flavor": "h800-rdma"}, 64)
	assertMetric(t, "workspace_cohort_flavor_reserved_gpus", map[string]string{"flavor": "h800-rdma"}, 32)
	assertMetric(t, "workspace_cohort_flavor_hot_spare_gpus", map[string]string{"flavor": "h800-rdma"}, 8)
	assertMetric(t, "workspace_cohort_flavor_sellable_guarantee_gpus", map[string]string{"flavor": "h800-rdma"}, 24)
	assertMetric(t, "workspace_cohort_flavor_shortfall_gpus", map[string]string{"flavor": "h800-rdma"}, 0)
	if got := gatherSeriesCount(t, "workspace_cohort_flavor_schedulable_gpus"); got != 2 {
		t.Fatalf("flavor count = %d, want 2", got)
	}

	// Flavor "5090" disappears and phase shifts to Oversubscribed with shortfall.
	ObserveCohort("Oversubscribed", false, []CohortFlavorMetric{
		{
			Flavor:                "h800-rdma",
			SchedulableGPUs:       24,
			ReservedGPUs:          32,
			HotSpareGPUs:          8,
			SellableGuaranteeGPUs: 0,
			ShortfallGPUs:         16,
		},
	})
	assertMetric(t, "workspace_cohort_invariant_held", map[string]string{}, 0)
	assertMetric(t, "workspace_cohort_phase", map[string]string{"phase": "Ready"}, 0)
	assertMetric(t, "workspace_cohort_phase", map[string]string{"phase": "Oversubscribed"}, 1)
	assertMetric(t, "workspace_cohort_flavor_shortfall_gpus", map[string]string{"flavor": "h800-rdma"}, 16)
	if got := gatherSeriesCount(t, "workspace_cohort_flavor_schedulable_gpus"); got != 1 {
		t.Fatalf("stale flavor not cleaned up: count = %d, want 1", got)
	}
	if _, ok := gatherMetricValue(t, "workspace_cohort_flavor_reserved_gpus", map[string]string{"flavor": "5090"}); ok {
		t.Fatalf("stale flavor 5090 should have been deleted")
	}

	// Clearing all flavors leaves 0 flavor series.
	ObserveCohort("Degraded", true, nil)
	assertMetric(t, "workspace_cohort_phase", map[string]string{"phase": "Degraded"}, 1)
	if got := gatherSeriesCount(t, "workspace_cohort_flavor_schedulable_gpus"); got != 0 {
		t.Fatalf("expected 0 flavor series after empty ObserveCohort, got %d", got)
	}
}

func TestObserveAndDeleteNamespaceQueue(t *testing.T) {
	ObserveNamespaceQueue("team-a", true, false, map[QueueAllocKey]int32{
		{Family: "h800-rdma", QueueClass: "OnDemand"}: 8,
		{Family: "5090", QueueClass: "Spot"}:          4,
	})
	assertMetric(t, "workspace_queue_ready", map[string]string{"namespace": "team-a"}, 1)
	assertMetric(t, "workspace_queue_suspended", map[string]string{"namespace": "team-a"}, 0)
	assertMetric(t, "workspace_queue_allocated_gpus", map[string]string{
		"namespace": "team-a", "family": "h800-rdma", "queue_class": "OnDemand",
	}, 8)
	assertMetric(t, "workspace_queue_allocated_gpus", map[string]string{
		"namespace": "team-a", "family": "5090", "queue_class": "Spot",
	}, 4)

	// Update drops removed allocation bucket and marks suspended.
	ObserveNamespaceQueue("team-a", true, true, map[QueueAllocKey]int32{
		{Family: "h800-rdma", QueueClass: "OnDemand"}: 2,
	})
	assertMetric(t, "workspace_queue_suspended", map[string]string{"namespace": "team-a"}, 1)
	assertMetric(t, "workspace_queue_allocated_gpus", map[string]string{
		"namespace": "team-a", "family": "h800-rdma", "queue_class": "OnDemand",
	}, 2)
	if _, ok := gatherMetricValue(t, "workspace_queue_allocated_gpus", map[string]string{
		"namespace": "team-a", "family": "5090", "queue_class": "Spot",
	}); ok {
		t.Fatalf("stale Spot allocation series should have been deleted")
	}

	DeleteNamespaceQueue("team-a")
	if got := gatherSeriesCount(t, "workspace_queue_allocated_gpus"); got != 0 {
		t.Fatalf("workspace_queue_allocated_gpus not deleted: count = %d", got)
	}
	if got := gatherSeriesCount(t, "workspace_queue_ready"); got != 0 {
		t.Fatalf("workspace_queue_ready not deleted: count = %d", got)
	}
	if got := gatherSeriesCount(t, "workspace_queue_suspended"); got != 0 {
		t.Fatalf("workspace_queue_suspended not deleted: count = %d", got)
	}
}

func TestRegistryWebhookAndModularMetrics(t *testing.T) {
	ObserveRegistryRobotExpiry("team-b", "workspace-registry-pull", 86400)
	assertMetric(t, "workspace_registry_robot_expiry_seconds", map[string]string{
		"namespace": "team-b", "secret": "workspace-registry-pull",
	}, 86400)
	ts, ok := gatherMetricValue(t, "workspace_registry_robot_expiry_timestamp_seconds", map[string]string{
		"namespace": "team-b", "secret": "workspace-registry-pull",
	})
	if !ok || math.Abs(ts-(float64(time.Now().Unix())+86400)) > 5 {
		t.Fatalf("workspace_registry_robot_expiry_timestamp_seconds = (%v, %v), want ~now+86400", ts, ok)
	}

	exactExpiry := time.Date(2030, time.January, 15, 12, 0, 0, 0, time.UTC)
	ObserveRegistryRobotExpiryAt("team-b", "workspace-registry-pull", exactExpiry)
	assertMetric(t, "workspace_registry_robot_expiry_timestamp_seconds", map[string]string{
		"namespace": "team-b", "secret": "workspace-registry-pull",
	}, float64(exactExpiry.Unix()))

	IncRegistryRotationFailure("team-b", "workspace-registry-pull")
	IncRegistryRotationFailure("team-b", "workspace-registry-pull")
	assertMetric(t, "workspace_registry_rotation_failures_total", map[string]string{
		"namespace": "team-b", "secret": "workspace-registry-pull",
	}, 2)

	DeleteRegistryRobotMetrics("team-b", "workspace-registry-pull")
	if got := gatherSeriesCount(t, "workspace_registry_robot_expiry_seconds"); got != 0 {
		t.Fatalf("workspace_registry_robot_expiry_seconds not deleted: count = %d", got)
	}
	if got := gatherSeriesCount(t, "workspace_registry_robot_expiry_timestamp_seconds"); got != 0 {
		t.Fatalf("workspace_registry_robot_expiry_timestamp_seconds not deleted: count = %d", got)
	}
	if got := gatherSeriesCount(t, "workspace_registry_rotation_failures_total"); got != 0 {
		t.Fatalf("workspace_registry_rotation_failures_total not deleted: count = %d", got)
	}

	ObserveWebhookAdmission("pod-mutator", "allowed", "instance-type-injected")
	ObserveWebhookAdmission("pod-mutator", "denied", "missing-instance-type")
	assertMetric(t, "workspace_webhook_admissions_total", map[string]string{
		"webhook": "pod-mutator", "result": "allowed", "reason": "instance-type-injected",
	}, 1)
	assertMetric(t, "workspace_webhook_admissions_total", map[string]string{
		"webhook": "pod-mutator", "result": "denied", "reason": "missing-instance-type",
	}, 1)

	ObserveModularReady("NamespaceNetwork", "team-c", true)
	assertMetric(t, "workspace_modular_ready", map[string]string{"kind": "NamespaceNetwork", "name": "team-c"}, 1)
	ObserveModularReady("NamespaceNetwork", "team-c", false)
	assertMetric(t, "workspace_modular_ready", map[string]string{"kind": "NamespaceNetwork", "name": "team-c"}, 0)
	DeleteModularReady("NamespaceNetwork", "team-c")
	if got := gatherSeriesCount(t, "workspace_modular_ready"); got != 0 {
		t.Fatalf("workspace_modular_ready not deleted: count = %d", got)
	}
}

func TestCompactCardinalityMode(t *testing.T) {
	t.Cleanup(func() {
		SetCardinalityMode(false)
		DeleteWorkspace("ws-compact")
		DeleteNamespaceQueue("ns-compact")
	})

	// Seed series in full mode, then switch to compact mode -> per-family series cleared.
	SetCardinalityMode(false)
	ObserveWorkspace("ws-compact", true, map[string]int32{"h800-rdma": 8})
	ObserveNamespaceQueue("ns-compact", true, false, map[QueueAllocKey]int32{
		{Family: "h800-rdma", QueueClass: "OnDemand"}: 8,
	})
	if got := gatherSeriesCount(t, "workspace_compute_guaranteed_gpus"); got != 1 {
		t.Fatalf("full mode workspace_compute_guaranteed_gpus count = %d, want 1", got)
	}
	if got := gatherSeriesCount(t, "workspace_queue_allocated_gpus"); got != 1 {
		t.Fatalf("full mode workspace_queue_allocated_gpus count = %d, want 1", got)
	}

	SetCardinalityMode(true)
	if !IsCompactCardinality() {
		t.Fatal("expected IsCompactCardinality() == true")
	}
	if got := gatherSeriesCount(t, "workspace_compute_guaranteed_gpus"); got != 0 {
		t.Fatalf("compact mode should clear workspace_compute_guaranteed_gpus, got %d", got)
	}
	if got := gatherSeriesCount(t, "workspace_queue_allocated_gpus"); got != 0 {
		t.Fatalf("compact mode should clear workspace_queue_allocated_gpus, got %d", got)
	}

	// Observing under compact mode preserves summary gauges and skips per-family gauges.
	ObserveWorkspace("ws-compact", true, map[string]int32{"h800-rdma": 16})
	ObserveNamespaceQueue("ns-compact", true, true, map[QueueAllocKey]int32{
		{Family: "h800-rdma", QueueClass: "OnDemand"}: 16,
	})
	assertMetric(t, "workspace_ready", map[string]string{"workspace": "ws-compact"}, 1)
	assertMetric(t, "workspace_queue_ready", map[string]string{"namespace": "ns-compact"}, 1)
	assertMetric(t, "workspace_queue_suspended", map[string]string{"namespace": "ns-compact"}, 1)
	if got := gatherSeriesCount(t, "workspace_compute_guaranteed_gpus"); got != 0 {
		t.Fatalf("compact mode should skip workspace_compute_guaranteed_gpus, got %d", got)
	}
	if got := gatherSeriesCount(t, "workspace_queue_allocated_gpus"); got != 0 {
		t.Fatalf("compact mode should skip workspace_queue_allocated_gpus, got %d", got)
	}
}

func BenchmarkObserveNamespaceQueue_10000(b *testing.B) {
	const count = 10000
	names := make([]string, count)
	alloc := map[QueueAllocKey]int32{
		{Family: "h800-rdma", QueueClass: "OnDemand"}: 8,
		{Family: "5090", QueueClass: "Spot"}:          4,
	}
	for i := range count {
		names[i] = fmt.Sprintf("bench-ns-%05d", i)
		ObserveNamespaceQueue(names[i], true, false, alloc)
	}
	defer func() {
		for _, ns := range names {
			DeleteNamespaceQueue(ns)
		}
	}()

	b.ReportAllocs()
	b.ResetTimer()
	i := 0
	for b.Loop() {
		ObserveNamespaceQueue(names[i%count], true, false, alloc)
		i++
	}
}

func BenchmarkObserveWorkspace_10000(b *testing.B) {
	const count = 10000
	names := make([]string, count)
	guarantees := map[string]int32{
		"h800-rdma": 8,
		"5090":      4,
	}
	for i := range count {
		names[i] = fmt.Sprintf("bench-ws-%05d", i)
		ObserveWorkspace(names[i], true, guarantees)
	}
	defer func() {
		for _, ws := range names {
			DeleteWorkspace(ws)
		}
	}()

	b.ReportAllocs()
	b.ResetTimer()
	i := 0
	for b.Loop() {
		ObserveWorkspace(names[i%count], true, guarantees)
		i++
	}
}

func TestComputeGPUSecondsAccrualAndCardinality(t *testing.T) {
	const ws = "ws-gpu-seconds"
	usage := map[GPUUsageKey]int32{{Family: "h800", QueueClass: "OnDemand", CostCenter: "research"}: 2}
	AddComputeGPUSeconds(ws, usage, 60)
	assertMetric(t, "workspace_compute_gpu_seconds_total",
		map[string]string{"workspace": ws, "family": "h800", "queue_class": "OnDemand", "cost_center": "research"}, 120)
	AddComputeGPUSeconds(ws, usage, 30)
	assertMetric(t, "workspace_compute_gpu_seconds_total",
		map[string]string{"workspace": ws, "family": "h800", "queue_class": "OnDemand", "cost_center": "research"}, 180)
	DeleteComputeGPUSeconds(ws)
	if _, ok := gatherMetricValue(t, "workspace_compute_gpu_seconds_total", map[string]string{"workspace": ws}); ok {
		t.Fatalf("expected GPU-second series removed")
	}

	SetCardinalityMode(true)
	t.Cleanup(func() { SetCardinalityMode(false) })
	AddComputeGPUSeconds(ws, usage, 10)
	assertMetric(t, "workspace_compute_gpu_seconds_total",
		map[string]string{"workspace": ws, "family": "", "queue_class": "", "cost_center": ""}, 20)
	if n := gatherSeriesCount(t, "workspace_compute_gpu_seconds_total"); n != 1 {
		t.Fatalf("compact mode series = %d, want 1", n)
	}
	DeleteComputeGPUSeconds(ws)
}

func TestBudgetUtilizationClampsAndDeletes(t *testing.T) {
	const ws = "ws-budget"
	ObserveBudgetUtilization(ws, 1.5)
	assertMetric(t, "workspace_budget_utilization_ratio", map[string]string{"workspace": ws}, 1)
	ObserveBudgetUtilization(ws, -0.2)
	assertMetric(t, "workspace_budget_utilization_ratio", map[string]string{"workspace": ws}, 0)
	ObserveBudgetUtilization(ws, 0.65)
	assertMetric(t, "workspace_budget_utilization_ratio", map[string]string{"workspace": ws}, 0.65)
	DeleteBudgetUtilization(ws)
	if _, ok := gatherMetricValue(t, "workspace_budget_utilization_ratio", map[string]string{"workspace": ws}); ok {
		t.Fatalf("expected budget ratio series removed")
	}
}

func TestExpiredStagesAndIdleReaperCounters(t *testing.T) {
	const ws = "ws-expired"
	ObserveExpiredState(ws, map[string]bool{ExpiredStageSuspended: true})
	assertMetric(t, "workspace_expired",
		map[string]string{"workspace": ws, "stage": ExpiredStageSuspended}, 1)
	assertMetric(t, "workspace_expired",
		map[string]string{"workspace": ws, "stage": ExpiredStageRetentionExpired}, 0)
	DeleteExpired(ws)
	if _, ok := gatherMetricValue(t, "workspace_expired",
		map[string]string{"workspace": ws, "stage": ExpiredStageSuspended}); ok {
		t.Fatalf("expected expired stage series removed")
	}

	const ns = "ns-idle-counters"
	IncIdleReaperAction(ns, IdleActionWarn)
	IncIdleReaperAction(ns, IdleActionWarn)
	IncIdleReaperAction(ns, IdleActionEvict)
	assertMetric(t, "workspace_idle_reaper_actions_total",
		map[string]string{"namespace": ns, "action": IdleActionWarn}, 2)
	assertMetric(t, "workspace_idle_reaper_actions_total",
		map[string]string{"namespace": ns, "action": IdleActionEvict}, 1)
	DeleteIdleReaperActions(ns)
	if n := gatherSeriesCount(t, "workspace_idle_reaper_actions_total"); n != 0 {
		t.Fatalf("expected idle reaper series removed, got %d", n)
	}
}

func TestObservePoolUnhealthyNodes(t *testing.T) {
	const pool = "pool-unhealthy-metric"
	ObservePool(pool, v1.ResourcePoolStatus{TotalGPU: 8, UnhealthyNodes: 3})
	assertMetric(t, "workspace_resourcepool_unhealthy_nodes", map[string]string{"pool": pool}, 3)
	DeletePool(pool)
	if _, ok := gatherMetricValue(t, "workspace_resourcepool_unhealthy_nodes", map[string]string{"pool": pool}); ok {
		t.Fatalf("expected unhealthy node gauge removed with pool")
	}
}
