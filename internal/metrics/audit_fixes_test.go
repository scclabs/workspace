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

package metrics

import (
	"testing"
)

func TestAuditFixes_SummaryCardinalitySuppressesPerWorkspaceAndQueueSeries(t *testing.T) {
	SetCardinalityMode(false)
	SetSummaryCardinalityMode(true)
	t.Cleanup(func() {
		DeleteWorkspace("ws-summary-only")
		DeleteNamespaceQueue("ns-summary-only")
		SetSummaryCardinalityMode(false)
		SetCardinalityMode(false)
	})

	ObserveWorkspace("ws-summary-only", true, map[string]int32{"h800": 8})
	ObserveNamespaceQueue("ns-summary-only", true, false, map[QueueAllocKey]int32{{QueueClass: "ondemand", Family: "h800"}: 2})

	if _, ok := gatherMetricValue(t, "workspace_ready", map[string]string{"workspace": "ws-summary-only"}); ok {
		t.Fatal("summary cardinality mode must suppress per-workspace workspace_ready series")
	}
	if _, ok := gatherMetricValue(t, "workspace_guaranteed_gpus", map[string]string{"workspace": "ws-summary-only", "family": "h800"}); ok {
		t.Fatal("summary cardinality mode must suppress per-workspace guaranteed GPU series")
	}
	if _, ok := gatherMetricValue(t, "workspace_namespace_queue_allocated_gpus", map[string]string{"namespace": "ns-summary-only", "queue": "ondemand", "family": "h800"}); ok {
		t.Fatal("summary cardinality mode must suppress per-namespace queue series")
	}
}

func TestAuditFixes_ObserveCohortUpdatesInvariantBeforeRegister(t *testing.T) {
	ObserveCohort("Degraded", false, nil)
	assertMetric(t, "workspace_cohort_invariant_held", nil, 0)
	ObserveCohort("Healthy", true, nil)
	assertMetric(t, "workspace_cohort_invariant_held", nil, 1)
}
