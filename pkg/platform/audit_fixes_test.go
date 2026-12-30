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
	"slices"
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

func TestH09EffectiveVendorRulesMergesDefaultsAndClones(t *testing.T) {
	// Partial override of built-in nvidia.com/gpu must retain MIGResourcePrefix,
	// VoidIsolationEnvs, and ForbiddenEnvKeys from DefaultAcceleratorVendorRules.
	gpuCfg := GPUConfig{
		VendorRules: []AcceleratorVendorRule{
			{
				ResourcePrefix:   "nvidia.com/gpu",
				RuntimeClassName: "nvidia-cdi",
			},
			{
				// Explicit non-nil empty VoidIsolationEnvs must clear built-in envs,
				// while unset ForbiddenEnvKeys inherits built-in AMD forbidden keys.
				ResourcePrefix:    "amd.com/gpu",
				VoidIsolationEnvs: map[string]string{},
			},
			{
				ResourcePrefix:    "habana.ai/gaudi",
				VoidIsolationEnvs: map[string]string{"HABANA_VISIBLE_DEVICES": ""},
				ForbiddenEnvKeys:  []string{"HABANA_VISIBLE_DEVICES"},
			},
		},
	}

	rules := gpuCfg.EffectiveVendorRules()
	byPrefix := make(map[string]AcceleratorVendorRule, len(rules))
	for _, r := range rules {
		byPrefix[r.ResourcePrefix] = r
	}

	nv, ok := byPrefix["nvidia.com/gpu"]
	if !ok {
		t.Fatalf("missing nvidia.com/gpu rule in %+v", rules)
	}
	if nv.RuntimeClassName != "nvidia-cdi" {
		t.Fatalf("RuntimeClassName = %q, want nvidia-cdi", nv.RuntimeClassName)
	}
	if nv.MIGResourcePrefix != migResourcePrefix {
		t.Fatalf("MIGResourcePrefix = %q, want %q", nv.MIGResourcePrefix, migResourcePrefix)
	}
	if nv.VoidIsolationEnvs["NVIDIA_VISIBLE_DEVICES"] != "void" {
		t.Fatalf("expected built-in NVIDIA_VISIBLE_DEVICES=void preserved, got %v", nv.VoidIsolationEnvs)
	}
	if !slices.Equal(nv.ForbiddenEnvKeys, []string{"NVIDIA_VISIBLE_DEVICES", "NVIDIA_MOUNT_DEVICES"}) {
		t.Fatalf("expected built-in NVIDIA ForbiddenEnvKeys preserved, got %v", nv.ForbiddenEnvKeys)
	}

	amd, ok := byPrefix["amd.com/gpu"]
	if !ok {
		t.Fatalf("missing amd.com/gpu rule in %+v", rules)
	}
	if amd.VoidIsolationEnvs == nil || len(amd.VoidIsolationEnvs) != 0 {
		t.Fatalf("expected explicit non-nil empty VoidIsolationEnvs preserved, got %#v", amd.VoidIsolationEnvs)
	}
	if !slices.Contains(amd.ForbiddenEnvKeys, "ROCR_VISIBLE_DEVICES") {
		t.Fatalf("expected built-in AMD ForbiddenEnvKeys preserved, got %v", amd.ForbiddenEnvKeys)
	}

	habana, ok := byPrefix["habana.ai/gaudi"]
	if !ok {
		t.Fatalf("missing custom habana.ai/gaudi rule in %+v", rules)
	}
	// Mutating returned maps/slices must not mutate input GPUConfig or subsequent calls.
	habana.VoidIsolationEnvs["MUTATED"] = "1"
	habana.ForbiddenEnvKeys[0] = "MUTATED"
	nv.VoidIsolationEnvs["NVIDIA_VISIBLE_DEVICES"] = "all"

	again := gpuCfg.EffectiveVendorRules()
	for _, r := range again {
		switch r.ResourcePrefix {
		case "habana.ai/gaudi":
			if _, leaked := r.VoidIsolationEnvs["MUTATED"]; leaked || r.ForbiddenEnvKeys[0] != "HABANA_VISIBLE_DEVICES" {
				t.Fatalf("EffectiveVendorRules leaked caller mutation into GPUConfig: %+v", r)
			}
		case "nvidia.com/gpu":
			if r.VoidIsolationEnvs["NVIDIA_VISIBLE_DEVICES"] != "void" {
				t.Fatalf("EffectiveVendorRules failed to clone built-in rule map: %+v", r)
			}
		}
	}
}

func TestDeepAudit_H13b_L02_M10_PlatformDefaultsAndValidation(t *testing.T) {
	// H-13b: integrations.inference & agentViewHelperNamespaces auto-add controller namespaces.
	cfg, err := Parse([]byte(`
integrations:
  inference: true
security:
  agentViewHelperNamespaces:
    - serving-system
`))
	if err != nil {
		t.Fatalf("Parse integrations: %v", err)
	}
	for _, want := range []string{"kube-system", "kueue-system", "inference-system", "serving-system"} {
		if !slices.Contains(cfg.Security.TrustedControllerNamespaces, want) {
			t.Fatalf("H-13b: expected %q in default trustedControllerNamespaces, got %v", want, cfg.Security.TrustedControllerNamespaces)
		}
	}

	// L-02: EffectiveDefaultQueue returns "" when all three queues are disabled.
	disabled := ComputeConfig{
		ReservedEnabled: new(false),
		OnDemandEnabled: new(false),
		SpotEnabled:     new(false),
	}
	if got := disabled.EffectiveDefaultQueue(); got != "" {
		t.Fatalf("L-02: EffectiveDefaultQueue with all queues disabled = %q, want empty", got)
	}

	// M-10: Reject invalid mountSubPath ("."), maskFileName ("."), MIG/k8s.io in gpu.resourceNames,
	// and fractional or kubernetes.io/* in instanceTypes.rdma.resources.
	badCases := []struct {
		name string
		yaml string
	}{
		{
			name: "dot-mountSubPath",
			yaml: "storage:\n  csiConfigMasks:\n    - provisioner: csi.juicefs.com\n      configMapName: ws-mask\n      mountSubPath: '.'\n      maskFileName: .config\n",
		},
		{
			name: "dot-maskFileName",
			yaml: "storage:\n  csiConfigMasks:\n    - provisioner: csi.juicefs.com\n      configMapName: ws-mask\n      mountSubPath: .config\n      maskFileName: '.'\n",
		},
		{
			name: "mig-in-gpu-resourceNames",
			yaml: "gpu:\n  resourceNames:\n    - nvidia.com/mig-1g.5gb\n",
		},
		{
			name: "k8s-io-in-gpu-resourceNames",
			yaml: "gpu:\n  resourceNames:\n    - k8s.io/custom\n",
		},
		{
			name: "fractional-rdma-resource",
			yaml: "instanceTypes:\n  rdma:\n    mode: IB\n    resources:\n      rdma/hca: 500m\n",
		},
		{
			name: "kubernetes-io-rdma-resource",
			yaml: "instanceTypes:\n  rdma:\n    mode: IB\n    resources:\n      kubernetes.io/hca: '1'\n",
		},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, parseErr := ParseStrict([]byte(tc.yaml)); parseErr == nil {
				t.Fatalf("M-10: expected ParseStrict to reject %s", tc.name)
			}
		})
	}
}
