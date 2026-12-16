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

	"k8s.io/apimachinery/pkg/api/resource"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
)

func TestReviewR2_MergePreservesCELCrossFieldInvariants(t *testing.T) {
	// 1. Do not inherit EgressModeDenyAll when workspace explicitly sets allow rules.
	gotNet := Merge(
		v1.WorkspaceSpec{
			Network: &v1.WorkspaceNetworkSpec{
				EgressAllowCIDRs: []string{"1.2.3.4/32"},
			},
		},
		&v1.WorkspaceTemplateDefaults{
			Network: &v1.WorkspaceNetworkSpec{
				EgressMode: v1.EgressModeDenyAll,
			},
		},
	)
	if gotNet.Network.EgressMode == v1.EgressModeDenyAll {
		t.Fatalf("must not inherit EgressModeDenyAll when workspace sets EgressAllowCIDRs")
	}

	// 2. Do not inherit def.MaxCPU when smaller than workspace's explicit DefaultCPU.
	cpu4 := resource.MustParse("4")
	cpu2 := resource.MustParse("2")
	gotLR := Merge(
		v1.WorkspaceSpec{
			Quota: &v1.WorkspaceQuota{
				LimitRange: &v1.ContainerLimitRange{DefaultCPU: &cpu4},
			},
		},
		&v1.WorkspaceTemplateDefaults{
			Quota: &v1.WorkspaceQuota{
				LimitRange: &v1.ContainerLimitRange{MaxCPU: &cpu2},
			},
		},
	)
	if gotLR.Quota.LimitRange.MaxCPU != nil {
		t.Fatalf("must not inherit def.MaxCPU (2) < dst.DefaultCPU (4), got %v", gotLR.Quota.LimitRange.MaxCPU)
	}

	// 3. Do not inherit reserved.enabled=false when workspace sets reserved.quotas,
	//    and do not inherit spot.enabled=false when workspace sets defaultQueue=spot.
	gotComp := Merge(
		v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue: "spot",
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{{GPUModel: "h800", GPUs: 8}},
				},
			},
		},
		&v1.WorkspaceTemplateDefaults{
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{Enabled: new(false)},
				Spot:     &v1.WorkspaceElasticQueueSpec{Enabled: new(false)},
			},
		},
	)
	if gotComp.Compute.Reserved.Enabled != nil && !*gotComp.Compute.Reserved.Enabled {
		t.Fatal("must not inherit reserved.enabled=false when workspace specifies reserved.quotas")
	}
	if gotComp.Compute.Spot != nil && gotComp.Compute.Spot.Enabled != nil && !*gotComp.Compute.Spot.Enabled {
		t.Fatal("must not inherit spot.enabled=false when workspace specifies defaultQueue=spot")
	}
}
