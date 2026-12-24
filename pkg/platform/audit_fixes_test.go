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

package platform

import (
	"strings"
	"testing"
)

func TestAuditFixes_ValidateInstanceTypeRDMAResourceKeys(t *testing.T) {
	cases := []struct {
		name    string
		yaml    string
		wantErr bool
	}{
		{
			name: "rejects bare resource name without domain slash",
			yaml: `
instanceTypes:
  rdma:
    resources:
      hca: "1"
`,
			wantErr: true,
		},
		{
			name: "rejects invalid qualified resource name",
			yaml: `
instanceTypes:
  rdma:
    resources:
      "bad domain/res!": "1"
`,
			wantErr: true,
		},
		{
			name: "accepts valid extended resource key",
			yaml: `
instanceTypes:
  rdma:
    resources:
      "rdma/hca_shared_devices_a": "1"
`,
			wantErr: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseStrict([]byte(tc.yaml))
			if tc.wantErr && err == nil {
				t.Fatalf("expected ParseStrict error for %s", tc.name)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected ParseStrict error: %v", err)
			}
			if tc.wantErr && !strings.Contains(err.Error(), "instanceTypes.rdma.resources") {
				t.Fatalf("expected error mentioning instanceTypes.rdma.resources, got: %v", err)
			}
		})
	}
}
