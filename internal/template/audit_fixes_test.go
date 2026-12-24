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

package template

import (
	"testing"
	"time"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
)

func TestAuditFixes_MergePreservesGuardrailsWhenOverridingDisabledDefaultQueue(t *testing.T) {
	// HIGH-09: Template sets ondemand.enabled=false alongside BorrowLimitByFamily and MaxExecutionTime.
	// Child Workspace overrides DefaultQueue="ondemand" without setting spec.compute.ondemand.
	// Merge must drop only Enabled=false (allowing defaultQueue to enable ondemand) while keeping
	// BorrowLimitByFamily and MaxExecutionTime intact.
	defaults := &v1.WorkspaceTemplateDefaults{
		Compute: &v1.WorkspaceComputeSpec{
			DefaultQueue: "reserved",
			Reserved: &v1.WorkspaceReservedQueueSpec{
				Enabled:          new(false),
				MaxExecutionTime: ptrDuration(12 * time.Hour),
			},
			OnDemand: &v1.WorkspaceElasticQueueSpec{
				Enabled:             new(false),
				MaxExecutionTime:    ptrDuration(24 * time.Hour),
				BorrowLimitByFamily: map[string]int32{"h800": 8},
			},
		},
	}

	ws := &v1.WorkspaceSpec{
		Compute: &v1.WorkspaceComputeSpec{
			DefaultQueue: "ondemand",
		},
	}
	merged := Merge(*ws, defaults)
	if merged.Compute == nil || merged.Compute.OnDemand == nil {
		t.Fatalf("expected merged Compute.OnDemand to preserve template guardrails, got %+v", merged.Compute)
	}
	if merged.Compute.OnDemand.Enabled != nil {
		t.Fatalf("expected OnDemand.Enabled cleared (nil) so DefaultQueue=ondemand takes effect, got %v", *merged.Compute.OnDemand.Enabled)
	}
	if merged.Compute.OnDemand.MaxExecutionTime == nil || merged.Compute.OnDemand.MaxExecutionTime.Duration != 24*time.Hour {
		t.Fatalf("expected OnDemand.MaxExecutionTime=24h preserved, got %+v", merged.Compute.OnDemand.MaxExecutionTime)
	}
	if merged.Compute.OnDemand.BorrowLimitByFamily["h800"] != 8 {
		t.Fatalf("expected OnDemand.BorrowLimitByFamily[h800]=8 preserved, got %+v", merged.Compute.OnDemand.BorrowLimitByFamily)
	}
}
