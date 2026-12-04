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
	"slices"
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

func managerContainerArgs(t *testing.T, objs []*unstructured.Unstructured) []string {
	t.Helper()
	for _, u := range objs {
		if u.GetKind() != "Deployment" {
			continue
		}
		containers, found, err := unstructured.NestedSlice(u.Object, "spec", "template", "spec", "containers")
		if err != nil || !found || len(containers) == 0 {
			t.Fatalf("manager Deployment missing containers: found=%v err=%v", found, err)
		}
		c0, ok := containers[0].(map[string]any)
		if !ok {
			t.Fatalf("unexpected container type %T", containers[0])
		}
		rawArgs, _, _ := unstructured.NestedStringSlice(c0, "args")
		return rawArgs
	}
	t.Fatal("manager Deployment not found in rendered manifests")
	return nil
}

func containsArg(args []string, want string) bool {
	return slices.Contains(args, want)
}

func TestChartDualProfileRendering(t *testing.T) {
	t.Run("basic-profile-defaults", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system", "--set", "profile=basic")
		assertUniqueResources(t, objs)

		args := managerContainerArgs(t, objs)
		for _, want := range []string{
			"--enable-kueue=false",
			"--enable-resourcepool-controller=false",
			"--accounts-namespace=workspace-accounts",
			"--managers-namespace=workspace-managers",
		} {
			if !containsArg(args, want) {
				t.Errorf("basic profile missing manager arg %q; got %v", want, args)
			}
		}

		if findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-devbox-policy") != nil {
			t.Error("basic profile must not render devbox-policy")
		}
		if findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-workload-queue-policy") != nil {
			t.Error("basic profile must not render workload-queue-policy when kueue is disabled")
		}

		cm := findObject(objs, "ConfigMap", "workspace-system", "workspace-platform")
		if cm == nil {
			t.Fatal("basic profile must render ConfigMap/workspace-platform")
		}
		cfgYAML, _, _ := unstructured.NestedString(cm.Object, "data", "config.yaml")
		if !strings.Contains(cfgYAML, "defaultPolicy: Optional") {
			t.Errorf("basic profile platform ConfigMap missing defaultPolicy: Optional:\n%s", cfgYAML)
		}
		if !strings.Contains(cfgYAML, `sandboxNamespace: ""`) {
			t.Errorf("basic profile platform ConfigMap missing empty sandboxNamespace:\n%s", cfgYAML)
		}

		tenantVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-tenant-policy")
		if tenantVAP == nil {
			t.Fatal("basic profile must still render tenant-policy")
		}
		tenantRaw, _ := tenantVAP.MarshalJSON()
		tenantStr := string(tenantRaw)
		for _, forbidden := range []string{"kueue.x-k8s.io/queue-name", "devbox-system", "kubeport-system", "not-helper-pod"} {
			if strings.Contains(tenantStr, forbidden) {
				t.Errorf("basic profile tenant-policy must not contain %q", forbidden)
			}
		}
		for _, required := range []string{
			"system:serviceaccount:workspace-accounts:",
			"system:serviceaccount:workspace-managers:",
			"!has(request.subResource) || request.subResource != 'resize'",
		} {
			if !strings.Contains(tenantStr, required) {
				t.Errorf("basic profile tenant-policy missing %q", required)
			}
		}

		for _, roleName := range []string{
			"workspace-external-runner",
			"project-member-edit",
			"project-member-view",
			"workspace-platform-client",
		} {
			cr := findObject(objs, "ClusterRole", "", roleName)
			if cr == nil {
				t.Fatalf("expected ClusterRole/%s in basic profile", roleName)
			}
			crRaw, _ := cr.MarshalJSON()
			for _, forbidden := range []string{"devbox.scclabs.dev", "agents.x-k8s.io", "kueue.x-k8s.io"} {
				if strings.Contains(string(crRaw), forbidden) {
					t.Errorf("basic profile ClusterRole/%s must not include %q", roleName, forbidden)
				}
			}
		}
	})

	t.Run("basic-profile-with-webhook-explicit-empty-trusted-prefixes", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "profile=basic",
			"--set", "webhook.enabled=true",
			"--set", "webhook.caBundle=dGVzdA==",
		)
		assertUniqueResources(t, objs)
		args := managerContainerArgs(t, objs)
		if !containsArg(args, "--trusted-sa-prefixes=") {
			t.Errorf("basic profile with webhook must pass explicit empty --trusted-sa-prefixes=; got %v", args)
		}
	})

	t.Run("basic-profile-kueue-enabled-custom-identity-namespaces", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "profile=basic",
			"--set", "kueue.enabled=true",
			"--set", "identity.accountsNamespace=tenant-ids",
			"--set", "identity.managersNamespace=platform-ids",
		)
		assertUniqueResources(t, objs)
		qVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-workload-queue-policy")
		if qVAP == nil {
			t.Fatal("expected workload-queue-policy when kueue.enabled=true")
		}
		qRaw, _ := qVAP.MarshalJSON()
		for _, want := range []string{
			"system:serviceaccount:tenant-ids:",
			"system:serviceaccount:platform-ids:",
		} {
			if !strings.Contains(string(qRaw), want) {
				t.Errorf("workload-queue-policy missing identity namespace exclusion %q", want)
			}
		}
	})

	t.Run("ai-profile-defaults", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system")
		assertUniqueResources(t, objs)
		args := managerContainerArgs(t, objs)
		if containsArg(args, "--enable-kueue=false") || containsArg(args, "--enable-resourcepool-controller=false") {
			t.Errorf("ai profile must keep kueue and resourcePool enabled; got %v", args)
		}
		if findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-devbox-policy") == nil {
			t.Error("ai profile must render devbox-policy")
		}
		qVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-workload-queue-policy")
		if qVAP == nil {
			t.Fatal("ai profile must render workload-queue-policy")
		}
		qRaw, _ := qVAP.MarshalJSON()
		for _, want := range []string{
			"system:serviceaccount:workspace-accounts:",
			"system:serviceaccount:workspace-managers:",
			"cronjobs",
			"o.kind in ['JobSet', 'TrainJob'",
		} {
			if !strings.Contains(string(qRaw), want) {
				t.Errorf("ai profile workload-queue-policy missing %q", want)
			}
		}
	})

	t.Run("invalid-profile-rejected", func(t *testing.T) {
		if _, err := exec.LookPath("helm"); err != nil {
			t.Skip("helm binary not found in PATH")
		}
		chartDir := filepath.Join("..", "..", "charts", "workspace")
		cmd := exec.Command("helm", "template", "testrel", chartDir, "--namespace", "workspace-system", "--set", "profile=invalid")
		if out, err := cmd.CombinedOutput(); err == nil {
			t.Fatalf("expected invalid profile to fail helm template, got success:\n%s", string(out))
		}
	})
}
