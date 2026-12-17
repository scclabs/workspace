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
	"testing"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/platform"
)

// The namespace label built from effectiveInstanceTypePolicy is what the tenant
// ValidatingAdmissionPolicy reads, so an unset platform default must project
// Strict: an omitted instanceTypes.defaultPolicy used to project Optional, which
// admitted native Pods with hand-written GPU resources.
func TestEffectiveInstanceTypePolicyDefaultsToStrict(t *testing.T) {
	emptyCfg, err := platform.Parse(nil)
	if err != nil {
		t.Fatalf("Parse(nil) failed: %v", err)
	}
	optionalCfg, err := platform.Parse([]byte("instanceTypes:\n  defaultPolicy: Optional\n"))
	if err != nil {
		t.Fatalf("Parse(Optional) failed: %v", err)
	}

	wsWith := func(policy v1.InstanceTypePolicy) *v1.Workspace {
		ws := &v1.Workspace{}
		if policy != "" {
			ws.Spec.Compute = &v1.WorkspaceComputeSpec{InstanceTypePolicy: policy}
		}
		return ws
	}

	cases := []struct {
		name string
		ws   *v1.Workspace
		cfg  *platform.Config
		want v1.InstanceTypePolicy
	}{
		{
			name: "nil platform config fails closed to Strict",
			ws:   wsWith(""),
			cfg:  nil,
			want: v1.InstanceTypePolicyStrict,
		},
		{
			name: "empty platform config projects Strict",
			ws:   wsWith(""),
			cfg:  emptyCfg,
			want: v1.InstanceTypePolicyStrict,
		},
		{
			name: "workspace level Optional opt-out still wins",
			ws:   wsWith(v1.InstanceTypePolicyOptional),
			cfg:  emptyCfg,
			want: v1.InstanceTypePolicyOptional,
		},
		{
			name: "platform level Optional opt-out still wins",
			ws:   wsWith(""),
			cfg:  optionalCfg,
			want: v1.InstanceTypePolicyOptional,
		},
		{
			name: "workspace level Strict beats a platform Optional opt-out",
			ws:   wsWith(v1.InstanceTypePolicyStrict),
			cfg:  optionalCfg,
			want: v1.InstanceTypePolicyStrict,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := effectiveInstanceTypePolicy(tc.ws, tc.cfg)
			if got != tc.want {
				t.Fatalf("effectiveInstanceTypePolicy() = %q, want %q", got, tc.want)
			}
		})
	}
}
