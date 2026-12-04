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

package chart_test

import (
	"bytes"
	"errors"
	"io"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"
)

func renderChart(t *testing.T, releaseNS string, extraArgs ...string) ([]*unstructured.Unstructured, string) {
	t.Helper()
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm binary not found in PATH")
	}
	chartDir := filepath.Join("..", "..", "charts", "workspace")
	args := make([]string, 0, 5+len(extraArgs))
	args = append(args, "template", "testrel", chartDir, "--namespace", releaseNS)
	args = append(args, extraArgs...)
	cmd := exec.Command("helm", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("helm %v failed: %v\n%s", args, err, string(out))
	}
	return decodeManifests(t, out), string(out)
}

func decodeManifests(t *testing.T, raw []byte) []*unstructured.Unstructured {
	t.Helper()
	dec := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(raw), 4096)
	var objs []*unstructured.Unstructured
	for {
		var m map[string]any
		err := dec.Decode(&m)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode rendered YAML: %v", err)
		}
		if len(m) == 0 {
			continue
		}
		u := &unstructured.Unstructured{Object: m}
		if u.GetKind() == "" {
			continue
		}
		objs = append(objs, u)
	}
	return objs
}

func assertUniqueResources(t *testing.T, objs []*unstructured.Unstructured) {
	t.Helper()
	seen := make(map[string]int, len(objs))
	for _, u := range objs {
		key := strings.Join([]string{u.GetAPIVersion(), u.GetKind(), u.GetNamespace(), u.GetName()}, "/")
		seen[key]++
		if seen[key] > 1 {
			t.Errorf("duplicate rendered Kubernetes object: %s", key)
		}
	}
}

func findObject(objs []*unstructured.Unstructured, kind, namespace, name string) *unstructured.Unstructured {
	for _, u := range objs {
		if u.GetKind() == kind && u.GetNamespace() == namespace && u.GetName() == name {
			return u
		}
	}
	return nil
}

func TestChartRenderMatrixAndUniqueness(t *testing.T) {
	cases := []struct {
		name      string
		releaseNS string
		args      []string
		wantAccNS string
		wantMgrNS string
		wantNSObj bool
	}{
		{
			name:      "default",
			releaseNS: "workspace-system",
			wantAccNS: "workspace-accounts",
			wantMgrNS: "workspace-managers",
			wantNSObj: true,
		},
		{
			name:      "platform-client-enabled",
			releaseNS: "kubeport-system",
			args:      []string{"--set", "rbac.platformClient.enabled=true"},
			wantAccNS: "workspace-accounts",
			wantMgrNS: "workspace-managers",
			wantNSObj: true,
		},
		{
			name:      "create-namespaces-disabled",
			releaseNS: "workspace-system",
			args:      []string{"--set", "identity.createNamespaces=false"},
			wantAccNS: "workspace-accounts",
			wantMgrNS: "workspace-managers",
			wantNSObj: false,
		},
		{
			name:      "custom-identity-namespaces",
			releaseNS: "workspace-system",
			args: []string{
				"--set", "identity.accountsNamespace=custom-accounts",
				"--set", "identity.managersNamespace=custom-managers",
			},
			wantAccNS: "custom-accounts",
			wantMgrNS: "custom-managers",
			wantNSObj: true,
		},
		{
			name:      "deprecated-platformClient-accountsNamespace-fallback",
			releaseNS: "workspace-system",
			args: []string{
				"--set", "rbac.platformClient.enabled=true",
				"--set", "rbac.platformClient.accountsNamespace=legacy-accounts",
			},
			wantAccNS: "legacy-accounts",
			wantMgrNS: "workspace-managers",
			wantNSObj: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			objs, raw := renderChart(t, tc.releaseNS, tc.args...)
			assertUniqueResources(t, objs)

			accNSObj := findObject(objs, "Namespace", "", tc.wantAccNS)
			mgrNSObj := findObject(objs, "Namespace", "", tc.wantMgrNS)
			if tc.wantNSObj {
				if accNSObj == nil || mgrNSObj == nil {
					t.Fatalf("expected identity Namespaces %q and %q to be rendered", tc.wantAccNS, tc.wantMgrNS)
				}
				if got := accNSObj.GetLabels()["workspace.scclabs.dev/identity"]; got != "accounts" {
					t.Errorf("accounts NS missing identity=accounts label, got %q", got)
				}
				if got := mgrNSObj.GetLabels()["workspace.scclabs.dev/identity"]; got != "managers" {
					t.Errorf("managers NS missing identity=managers label, got %q", got)
				}
				for _, nsObj := range []*unstructured.Unstructured{accNSObj, mgrNSObj} {
					if nsObj.GetLabels()["workspace.scclabs.dev/name"] != "" {
						t.Errorf("identity NS %q must not carry workspace.scclabs.dev/name", nsObj.GetName())
					}
					if nsObj.GetLabels()["pod-security.kubernetes.io/enforce"] != "restricted" {
						t.Errorf("identity NS %q must enforce restricted PSA", nsObj.GetName())
					}
				}
			} else if accNSObj != nil || mgrNSObj != nil {
				t.Fatalf("identity.createNamespaces=false must not render Namespace objects")
			}

			// Verify Role/workspace-accounts-issuer exists in the configured accounts namespace.
			if findObject(objs, "Role", tc.wantAccNS, "workspace-accounts-issuer") == nil {
				t.Errorf("expected Role %s/workspace-accounts-issuer", tc.wantAccNS)
			}

			// Verify VAP and Binding structure.
			vap := findObject(objs, "ValidatingAdmissionPolicy", "", "workspace-platform-rb-scope-policy")
			if vap == nil {
				t.Fatalf("expected ValidatingAdmissionPolicy/workspace-platform-rb-scope-policy")
			}
			validations, found, err := unstructured.NestedSlice(vap.Object, "spec", "validations")
			if err != nil || !found || len(validations) != 3 {
				t.Fatalf("expected 3 validations on workspace-platform-rb-scope-policy, got len=%d err=%v", len(validations), err)
			}
			binding := findObject(objs, "ValidatingAdmissionPolicyBinding", "", "workspace-platform-rb-scope-policy-binding")
			if binding == nil {
				t.Fatalf("expected ValidatingAdmissionPolicyBinding/workspace-platform-rb-scope-policy-binding")
			}
			if _, hasMatchRes, _ := unstructured.NestedMap(binding.Object, "spec", "matchResources"); hasMatchRes {
				t.Errorf("VAP binding must not set spec.matchResources.namespaceSelector so all validations run inside Workspace namespaces")
			}

			// Verify both identity namespaces appear in tenant-policy isSystemController exclusion and catalog binding.
			wantAccPrefix := "system:serviceaccount:" + tc.wantAccNS + ":"
			wantMgrPrefix := "system:serviceaccount:" + tc.wantMgrNS + ":"
			if !strings.Contains(raw, wantAccPrefix) || !strings.Contains(raw, wantMgrPrefix) {
				t.Errorf("rendered manifests must reference both %q and %q", wantAccPrefix, wantMgrPrefix)
			}
			wantCatalogGroup := "system:serviceaccounts:" + tc.wantAccNS
			if !strings.Contains(raw, wantCatalogGroup) {
				t.Errorf("expected workspace-external-catalog subject %q", wantCatalogGroup)
			}
		})
	}
}

func TestChartRejectsInvalidIdentityNamespaces(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm binary not found in PATH")
	}
	chartDir := filepath.Join("..", "..", "charts", "workspace")
	cases := []struct {
		name      string
		releaseNS string
		args      []string
	}{
		{
			name:      "same-accounts-and-managers",
			releaseNS: "workspace-system",
			args: []string{
				"--set", "identity.accountsNamespace=shared-id",
				"--set", "identity.managersNamespace=shared-id",
			},
		},
		{
			name:      "equals-release-namespace",
			releaseNS: "workspace-system",
			args:      []string{"--set", "identity.managersNamespace=workspace-system"},
		},
		{
			name:      "reserved-kube-prefix",
			releaseNS: "workspace-system",
			args:      []string{"--set", "identity.accountsNamespace=kube-custom"},
		},
		{
			name:      "reserved-default",
			releaseNS: "workspace-system",
			args:      []string{"--set", "identity.managersNamespace=default"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"template", "testrel", chartDir, "--namespace", tc.releaseNS}, tc.args...)
			out, err := exec.Command("helm", args...).CombinedOutput()
			if err == nil {
				t.Fatalf("expected helm template to fail for %s, but it succeeded", tc.name)
			}
			if len(out) == 0 {
				t.Errorf("expected error message for %s", tc.name)
			}
		})
	}
}
