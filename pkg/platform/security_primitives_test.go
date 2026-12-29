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

func TestSecurityPrimitivesDefaultsAndParsing(t *testing.T) {
	t.Run("defaults-when-omitted", func(t *testing.T) {
		cfg, err := ParseStrict(nil)
		if err != nil {
			t.Fatalf("ParseStrict(nil): %v", err)
		}
		if got := cfg.Security.EffectiveProtectedPVCSuffixes(false); !slices.Equal(got, []string{"-rootdisk", "-docker"}) {
			t.Errorf("default EffectiveProtectedPVCSuffixes = %v, want [-rootdisk -docker]", got)
		}
		if got := cfg.Security.EffectiveControllerOwnedMetadataPrefixes(false); len(got) != 0 {
			t.Errorf("default EffectiveControllerOwnedMetadataPrefixes(false) = %v, want empty", got)
		}
		if got := cfg.Security.EffectiveControllerOwnedMetadataPrefixes(true); !slices.Equal(got, []string{"inference.scclabs.dev/"}) {
			t.Errorf("EffectiveControllerOwnedMetadataPrefixes(true) = %v, want [inference.scclabs.dev/]", got)
		}
	})

	t.Run("explicit-empty-pvc-suffixes-and-devbox-override", func(t *testing.T) {
		cfg, err := ParseStrict([]byte(`
security:
  protectedPVCSuffixes: []
`))
		if err != nil {
			t.Fatalf("ParseStrict: %v", err)
		}
		if got := cfg.Security.EffectiveProtectedPVCSuffixes(false); len(got) != 0 {
			t.Errorf("expected empty slice when explicitly disabled, got %v", got)
		}
		if got := cfg.Security.EffectiveProtectedPVCSuffixes(true); !slices.Equal(got, []string{"-rootdisk", "-docker"}) {
			t.Errorf("expected devbox=true to retain [-rootdisk -docker], got %v", got)
		}
	})

	t.Run("custom-primitives-merge-controller-namespaces", func(t *testing.T) {
		cfg, err := ParseStrict([]byte(`
security:
  protectedPVCSuffixes:
    - "-rootdisk"
    - "-snapshot"
  protectedPodAnnotationPrefixes:
    - "custom-nri.example.io/"
  controllerOwnedMetadataPrefixes:
    - prefix: "serving.example.io/"
      controllerNamespaces:
        - serving-system
        - serving-extra
`))
		if err != nil {
			t.Fatalf("ParseStrict: %v", err)
		}
		for _, wantNS := range []string{"kube-system", "kueue-system", "serving-system", "serving-extra"} {
			if !slices.Contains(cfg.Security.TrustedControllerNamespaces, wantNS) {
				t.Errorf("expected %q in default TrustedControllerNamespaces, got %v", wantNS, cfg.Security.TrustedControllerNamespaces)
			}
		}
		if got := cfg.Security.EffectiveProtectedPVCSuffixes(true); !slices.Equal(got, []string{"-rootdisk", "-snapshot", "-docker"}) {
			t.Errorf("EffectiveProtectedPVCSuffixes(true) = %v", got)
		}
		if got := cfg.Security.EffectiveControllerOwnedMetadataPrefixes(true); !slices.Equal(got, []string{"inference.scclabs.dev/", "serving.example.io/"}) {
			t.Errorf("EffectiveControllerOwnedMetadataPrefixes(true) = %v", got)
		}
	})
}

func TestSecurityPrimitivesValidationErrors(t *testing.T) {
	cases := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name:    "pvc-suffix-too-short",
			yaml:    "security:\n  protectedPVCSuffixes: [\"-\"]\n",
			wantErr: "at least 2 characters",
		},
		{
			name:    "pvc-suffix-uppercase",
			yaml:    "security:\n  protectedPVCSuffixes: [\"-RootDisk\"]\n",
			wantErr: "matching",
		},
		{
			name:    "pod-ann-prefix-missing-slash",
			yaml:    "security:\n  protectedPodAnnotationPrefixes: [\"custom.example.io\"]\n",
			wantErr: "ending in '/'",
		},
		{
			name:    "pod-ann-prefix-kubernetes-core",
			yaml:    "security:\n  protectedPodAnnotationPrefixes: [\"pod.kubernetes.io/\"]\n",
			wantErr: "reserved Kubernetes core",
		},
		{
			name: "ctrl-meta-reserved-platform-prefix",
			yaml: `
security:
  controllerOwnedMetadataPrefixes:
    - prefix: "workspace.scclabs.dev/"
      controllerNamespaces: ["foo-system"]
`,
			wantErr: "reserved platform",
		},
		{
			name: "ctrl-meta-duplicate-prefix",
			yaml: `
security:
  controllerOwnedMetadataPrefixes:
    - prefix: "serving.example.io/"
      controllerNamespaces: ["serving-system"]
    - prefix: "serving.example.io/"
      controllerNamespaces: ["serving-other"]
`,
			wantErr: "duplicate prefix",
		},
		{
			name: "ctrl-meta-empty-namespaces",
			yaml: `
security:
  controllerOwnedMetadataPrefixes:
    - prefix: "serving.example.io/"
      controllerNamespaces: []
`,
			wantErr: "must not be empty",
		},
		{
			name: "ctrl-meta-identity-namespace",
			yaml: `
security:
  controllerOwnedMetadataPrefixes:
    - prefix: "serving.example.io/"
      controllerNamespaces: ["workspace-accounts"]
`,
			wantErr: "identity namespace",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseStrict([]byte(tc.yaml))
			if err == nil {
				t.Fatalf("expected ParseStrict to fail with %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("expected error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}
