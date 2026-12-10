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
	"strconv"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"

	"github.com/scclabs/workspace/pkg/platform"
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

func renderChartExpectFail(t *testing.T, releaseNS string, extraArgs ...string) string {
	t.Helper()
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm binary not found in PATH")
	}
	chartDir := filepath.Join("..", "..", "charts", "workspace")
	args := make([]string, 0, 5+len(extraArgs))
	args = append(args, "template", "testrel", chartDir, "--namespace", releaseNS)
	args = append(args, extraArgs...)
	out, err := exec.Command("helm", args...).CombinedOutput()
	if err == nil {
		t.Fatalf("expected helm %v to fail, but it succeeded:\n%s", args, string(out))
	}
	return string(out)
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

func managerContainer(t *testing.T, objs []*unstructured.Unstructured) map[string]any {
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
		return c0
	}
	t.Fatal("manager Deployment not found in rendered manifests")
	return nil
}

func managerContainerArgs(t *testing.T, objs []*unstructured.Unstructured) []string {
	t.Helper()
	c0 := managerContainer(t, objs)
	rawArgs, _, _ := unstructured.NestedStringSlice(c0, "args")
	return rawArgs
}

func containsArg(args []string, want string) bool {
	return slices.Contains(args, want)
}

func roleVerbsForResource(t *testing.T, role *unstructured.Unstructured, apiGroup, resource string) []string {
	t.Helper()
	rules, found, err := unstructured.NestedSlice(role.Object, "rules")
	if err != nil || !found {
		t.Fatalf("role %s missing rules: found=%v err=%v", role.GetName(), found, err)
	}
	var verbs []string
	for _, rawRule := range rules {
		rule, ok := rawRule.(map[string]any)
		if !ok {
			continue
		}
		groups, _, _ := unstructured.NestedStringSlice(rule, "apiGroups")
		resources, _, _ := unstructured.NestedStringSlice(rule, "resources")
		if !slices.Contains(groups, apiGroup) || !slices.Contains(resources, resource) {
			continue
		}
		ruleVerbs, _, _ := unstructured.NestedStringSlice(rule, "verbs")
		for _, v := range ruleVerbs {
			if !slices.Contains(verbs, v) {
				verbs = append(verbs, v)
			}
		}
	}
	slices.Sort(verbs)
	return verbs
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
			releaseNS: "platform-system",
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

			// Verify platform scope VAPs use workspace.resourceName and have hardened validations.
			vap := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-platform-rb-scope-policy")
			if vap == nil {
				t.Fatalf("expected ValidatingAdmissionPolicy/testrel-workspace-platform-rb-scope-policy")
			}
			validations, found, err := unstructured.NestedSlice(vap.Object, "spec", "validations")
			if err != nil || !found || len(validations) != 4 {
				t.Fatalf("expected 4 validations on platform-rb-scope-policy, got len=%d err=%v", len(validations), err)
			}
			binding := findObject(objs, "ValidatingAdmissionPolicyBinding", "", "testrel-workspace-platform-rb-scope-policy-binding")
			if binding == nil {
				t.Fatalf("expected ValidatingAdmissionPolicyBinding/testrel-workspace-platform-rb-scope-policy-binding")
			}
			if _, hasMatchRes, _ := unstructured.NestedMap(binding.Object, "spec", "matchResources"); hasMatchRes {
				t.Errorf("VAP binding must not set spec.matchResources.namespaceSelector so all validations run inside Workspace namespaces")
			}

			// Verify both identity namespaces appear in tenant-policy exclusions and catalog binding.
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
			out := renderChartExpectFail(t, tc.releaseNS, tc.args...)
			if len(out) == 0 {
				t.Errorf("expected error message for %s", tc.name)
			}
		})
	}
}

func TestChartCELStringListSanitizer(t *testing.T) {
	cases := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name:    "trustedSAPrefixes-empty-string",
			args:    []string{"--set-json", `admissionPolicy.trustedServiceAccountPrefixes=[""]`},
			wantErr: "non-empty string",
		},
		{
			name:    "trustedSAPrefixes-single-quote-injection",
			args:    []string{"--set-json", `admissionPolicy.trustedServiceAccountPrefixes=["system:serviceaccount:bad'ns:"]`},
			wantErr: "single quotes",
		},
		{
			name:    "trustedSAPrefixes-backslash",
			args:    []string{"--set-json", `admissionPolicy.trustedServiceAccountPrefixes=["system:serviceaccount:bad\\ns:"]`},
			wantErr: "backslashes",
		},
		{
			name:    "trustedSAPrefixes-whitespace",
			args:    []string{"--set-json", `admissionPolicy.trustedServiceAccountPrefixes=["system:serviceaccount:bad ns:"]`},
			wantErr: "whitespace",
		},
		{
			name:    "trustedSAPrefixes-non-string",
			args:    []string{"--set-json", `admissionPolicy.trustedServiceAccountPrefixes=[123]`},
			wantErr: "non-empty string",
		},
		{
			name:    "trustedSAPrefixes-missing-sa-prefix",
			args:    []string{"--set-json", `admissionPolicy.trustedServiceAccountPrefixes=["my-ns"]`},
			wantErr: "system:serviceaccount:",
		},
		{
			name:    "trustedSAPrefixes-missing-trailing-colon",
			args:    []string{"--set-json", `admissionPolicy.trustedServiceAccountPrefixes=["system:serviceaccount:my-ns"]`},
			wantErr: "end with",
		},
		{
			name:    "trustedSAPrefixes-wildcard-empty-namespace",
			args:    []string{"--set-json", `admissionPolicy.trustedServiceAccountPrefixes=["system:serviceaccount:"]`},
			wantErr: "single namespace",
		},
		{
			name:    "trustedSAPrefixes-extra-colon",
			args:    []string{"--set-json", `admissionPolicy.trustedServiceAccountPrefixes=["system:serviceaccount:ns:sa:"]`},
			wantErr: "single namespace",
		},
		{
			name:    "clusterAdminGroups-single-quote",
			args:    []string{"--set-json", `admissionPolicy.clusterAdminGroups=["bad'group"]`},
			wantErr: "single quotes",
		},
		{
			name:    "clusterAdminGroups-empty",
			args:    []string{"--set-json", `admissionPolicy.clusterAdminGroups=[""]`},
			wantErr: "non-empty string",
		},
		{
			name:    "clusterAdminUsers-single-quote",
			args:    []string{"--set-json", `admissionPolicy.clusterAdminUsers=["alice' || true"]`},
			wantErr: "single quotes",
		},
		{
			name:    "clusterAdminUsers-whitespace",
			args:    []string{"--set-json", `admissionPolicy.clusterAdminUsers=["alice bob"]`},
			wantErr: "whitespace",
		},
		{
			name:    "cniStatusServiceAccounts-backslash",
			args:    []string{"--set-json", `admissionPolicy.cniStatusServiceAccounts=["system:serviceaccount:ns:bad\\sa"]`},
			wantErr: "backslashes",
		},
		{
			name:    "trustedControllerNamespaces-empty",
			args:    []string{"--set-json", `admissionPolicy.trustedControllerNamespaces=[""]`},
			wantErr: "non-empty string",
		},
		{
			name:    "trustedControllerNamespaces-single-quote",
			args:    []string{"--set-json", `admissionPolicy.trustedControllerNamespaces=["kube-system' || true"]`},
			wantErr: "single quotes",
		},
		{
			name:    "trustedControllerNamespaces-non-string",
			args:    []string{"--set-json", `admissionPolicy.trustedControllerNamespaces=[42]`},
			wantErr: "non-empty string",
		},
		{
			name: "imagePolicy-allowedRegistries-single-quote",
			args: []string{
				"--set", "admissionPolicy.imagePolicy.enabled=true",
				"--set-json", `admissionPolicy.imagePolicy.allowedRegistries=["bad'reg/"]`,
			},
			wantErr: "single quotes",
		},
		{
			name: "imagePolicy-allowedRegistries-backslash",
			args: []string{
				"--set", "admissionPolicy.imagePolicy.enabled=true",
				"--set-json", `admissionPolicy.imagePolicy.allowedRegistries=["bad\\reg/"]`,
			},
			wantErr: "backslashes",
		},
		{
			name: "imagePolicy-allowedRegistries-empty",
			args: []string{
				"--set", "admissionPolicy.imagePolicy.enabled=true",
				"--set-json", `admissionPolicy.imagePolicy.allowedRegistries=[""]`,
			},
			wantErr: "non-empty string",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out := renderChartExpectFail(t, "workspace-system", tc.args...)
			if !strings.Contains(out, tc.wantErr) {
				t.Errorf("error output missing %q, got:\n%s", tc.wantErr, out)
			}
		})
	}
}

func TestChartDecouplingAndIntegrations(t *testing.T) {
	forbiddenThirdParty := []string{
		"devbox.scclabs.dev",
		"devbox-system",
		"kubeport-system",
		"overlay.nri.scclabs.dev",
		"workspace-jfs-mask",
		"obs.scclabs.dev",
		"metricstenants",
		"kubeflow.org",
		"trainer.kubeflow.org",
		"ray.io",
		"jobset.x-k8s.io",
		"leaderworkerset.x-k8s.io",
		"agents.x-k8s.io",
		"extensions.agents.x-k8s.io",
	}

	t.Run("default-ai-profile-has-zero-third-party-leakage", func(t *testing.T) {
		objs, raw := renderChart(t, "workspace-system",
			"--set", "crd.enabled=false",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
			"--set", "admissionPolicy.imagePolicy.enabled=true",
			"--set", "admissionPolicy.imagePolicy.forbidLatestTag=true",
		)
		assertUniqueResources(t, objs)

		for _, forbidden := range forbiddenThirdParty {
			if strings.Contains(raw, forbidden) {
				t.Errorf("default ai profile with all integrations=false leaked %q", forbidden)
			}
		}

		// DevBox VAPs must not render when integrations.devbox.enabled=false.
		for _, omitted := range []string{
			"testrel-workspace-devbox-policy",
			"testrel-workspace-devbox-hardening-policy",
			"testrel-workspace-devbox-image-policy",
		} {
			if findObject(objs, "ValidatingAdmissionPolicy", "", omitted) != nil {
				t.Errorf("default ai profile must not render %s", omitted)
			}
		}

		// Core hardening VAPs render unconditionally with gateway.scclabs.dev/ protection.
		for _, name := range []string{
			"testrel-workspace-pod-hardening-policy",
			"testrel-workspace-workload-hardening-policy",
		} {
			vap := findObject(objs, "ValidatingAdmissionPolicy", "", name)
			if vap == nil {
				t.Fatalf("expected unconditional %s", name)
			}
			b, _ := vap.MarshalJSON()
			if !strings.Contains(string(b), "gateway.scclabs.dev/") {
				t.Errorf("%s must protect gateway.scclabs.dev/ unconditionally", name)
			}
		}

		// Trusted SA prefixes default to release namespace only (webhook gets empty --trusted-sa-prefixes=).
		args := managerContainerArgs(t, objs)
		if !containsArg(args, "--trusted-sa-prefixes=") {
			t.Errorf("default ai profile must pass empty --trusted-sa-prefixes=; got %v", args)
		}

		// workspace-platform ConfigMap mirrors integrations=false and default trustedControllerNamespaces.
		cm := findObject(objs, "ConfigMap", "workspace-system", "workspace-platform")
		if cm == nil {
			t.Fatal("expected ConfigMap/workspace-platform")
		}
		cfgYAML, _, _ := unstructured.NestedString(cm.Object, "data", "config.yaml")
		for _, want := range []string{
			"devbox: false",
			"overlayNRI: false",
			"metricsTenant: false",
			"- kube-system",
			"- kueue-system",
			"- testrel-workspace-webhook-server-cert",
		} {
			if !strings.Contains(cfgYAML, want) {
				t.Errorf("workspace-platform ConfigMap missing %q:\n%s", want, cfgYAML)
			}
		}
	})

	t.Run("basic-profile-forces-all-integrations-off", func(t *testing.T) {
		objs, raw := renderChart(t, "workspace-system",
			"--set", "crd.enabled=false",
			"--set", "profile=basic",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
			"--set", "admissionPolicy.imagePolicy.enabled=true",
			"--set", "admissionPolicy.imagePolicy.forbidLatestTag=true",
			"--set", "integrations.devbox.enabled=true",
			"--set", "integrations.overlayNRI.enabled=true",
			"--set", "integrations.juicefsMask.enabled=true",
			"--set", "integrations.metricsTenant.enabled=true",
			"--set", "integrations.kubeflow.enabled=true",
			"--set", "integrations.ray.enabled=true",
			"--set", "integrations.jobset.enabled=true",
			"--set", "integrations.lws.enabled=true",
			"--set", "integrations.agents.enabled=true",
		)
		assertUniqueResources(t, objs)

		for _, forbidden := range forbiddenThirdParty {
			if strings.Contains(raw, forbidden) {
				t.Errorf("profile=basic must force all integrations off, leaked %q", forbidden)
			}
		}
		for _, u := range objs {
			if u.GetKind() == "ClusterRole" && strings.HasPrefix(u.GetName(), "workspace-integration-") {
				t.Errorf("profile=basic must not render integration ClusterRole %s", u.GetName())
			}
		}
	})

	t.Run("opt-in-all-integrations-render-cleanly", func(t *testing.T) {
		objs, raw := renderChart(t, "workspace-system",
			"--set", "crd.enabled=false",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
			"--set", "harbor.url=https://harbor.example.com",
			"--set", "harbor.existingSecret=my-harbor-secret",
			"--set", "harbor.allowInsecureHTTP=true",
			"--set", "admissionPolicy.imagePolicy.enabled=true",
			"--set", "admissionPolicy.imagePolicy.allowedRegistries={harbor.example.com/}",
			"--set", "admissionPolicy.imagePolicy.forbidLatestTag=true",
			"--set", "integrations.devbox.enabled=true",
			"--set", "integrations.overlayNRI.enabled=true",
			"--set", "integrations.juicefsMask.enabled=true",
			"--set", "integrations.metricsTenant.enabled=true",
			"--set", "integrations.kubeflow.enabled=true",
			"--set", "integrations.ray.enabled=true",
			"--set", "integrations.jobset.enabled=true",
			"--set", "integrations.lws.enabled=true",
			"--set", "integrations.agents.enabled=true",
		)
		assertUniqueResources(t, objs)

		// All integration ClusterRoles rendered with expected aggregation labels.
		expectedAggRoles := map[string]string{
			"workspace-integration-devbox-edit":              "workspace.scclabs.dev/aggregate-to-edit",
			"workspace-integration-devbox-view":              "workspace.scclabs.dev/aggregate-to-view",
			"workspace-integration-devbox-external-runner":   "workspace.scclabs.dev/aggregate-to-external-runner",
			"workspace-integration-kubeflow-admin":           "workspace.scclabs.dev/aggregate-to-admin",
			"workspace-integration-kubeflow-edit":            "workspace.scclabs.dev/aggregate-to-edit",
			"workspace-integration-kubeflow-view":            "workspace.scclabs.dev/aggregate-to-view",
			"workspace-integration-kubeflow-external-runner": "workspace.scclabs.dev/aggregate-to-external-runner",
			"workspace-integration-kubeflow-catalog-viewer":  "workspace.scclabs.dev/aggregate-to-catalog-viewer",
			"workspace-integration-ray-admin":                "workspace.scclabs.dev/aggregate-to-admin",
			"workspace-integration-ray-view":                 "workspace.scclabs.dev/aggregate-to-view",
			"workspace-integration-ray-external-runner":      "workspace.scclabs.dev/aggregate-to-external-runner",
			"workspace-integration-jobset-admin":             "workspace.scclabs.dev/aggregate-to-admin",
			"workspace-integration-jobset-edit":              "workspace.scclabs.dev/aggregate-to-edit",
			"workspace-integration-jobset-view":              "workspace.scclabs.dev/aggregate-to-view",
			"workspace-integration-jobset-external-runner":   "workspace.scclabs.dev/aggregate-to-external-runner",
			"workspace-integration-lws-admin":                "workspace.scclabs.dev/aggregate-to-admin",
			"workspace-integration-lws-view":                 "workspace.scclabs.dev/aggregate-to-view",
			"workspace-integration-lws-external-runner":      "workspace.scclabs.dev/aggregate-to-external-runner",
			"workspace-integration-agents-edit":              "workspace.scclabs.dev/aggregate-to-edit",
			"workspace-integration-agents-view":              "workspace.scclabs.dev/aggregate-to-view",
			"workspace-integration-agents-external-runner":   "workspace.scclabs.dev/aggregate-to-external-runner",
		}
		for roleName, wantLabel := range expectedAggRoles {
			cr := findObject(objs, "ClusterRole", "", roleName)
			if cr == nil {
				t.Fatalf("expected aggregated ClusterRole/%s", roleName)
			}
			if got := cr.GetLabels()[wantLabel]; got != "true" {
				t.Errorf("ClusterRole/%s missing label %s=true, got %q", roleName, wantLabel, got)
			}
		}

		// DevBox VAPs & overlayNRI & juicefsMask rules are active.
		for _, vapName := range []string{
			"testrel-workspace-devbox-policy",
			"testrel-workspace-devbox-hardening-policy",
			"testrel-workspace-devbox-image-policy",
		} {
			if findObject(objs, "ValidatingAdmissionPolicy", "", vapName) == nil {
				t.Errorf("expected %s when integrations.devbox.enabled=true", vapName)
			}
		}
		if devboxImg := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-devbox-image-policy"); devboxImg != nil {
			b, _ := devboxImg.MarshalJSON()
			s := string(b)
			if !strings.Contains(s, "variables.image != ''") {
				t.Errorf("devbox-image-policy must reject empty spec.image: %s", s)
			}
			if !strings.Contains(s, `^.+@sha256:[0-9a-f]{64}$`) {
				t.Errorf("devbox-image-policy must enforce strict sha256 digest regex: %s", s)
			}
		}
		if secVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-secret-policy"); secVAP != nil {
			b, _ := secVAP.MarshalJSON()
			s := string(b)
			for _, want := range []string{"'workspace', 'devbox'", "'workspace-jfs-mask'"} {
				if !strings.Contains(s, want) {
					t.Errorf("secret-policy with devbox+juicefsMask missing %q", want)
				}
			}
		}
		for _, want := range []string{
			"overlay.nri.scclabs.dev/",
			"system:serviceaccount:devbox-system:",
			"metricstenants",
			"persistentvolumeclaims",
			"kubeflow.org",
			"trainer.kubeflow.org",
			"ray.io",
			"jobset.x-k8s.io",
			"leaderworkerset.x-k8s.io",
			"agents.x-k8s.io",
		} {
			if !strings.Contains(raw, want) {
				t.Errorf("all-integrations render missing %q", want)
			}
		}

		// Manager args include --trusted-sa-prefixes=system:serviceaccount:devbox-system: and --harbor-insecure.
		args := managerContainerArgs(t, objs)
		for _, want := range []string{
			"--trusted-sa-prefixes=system:serviceaccount:devbox-system:",
			"--harbor-insecure",
		} {
			if !containsArg(args, want) {
				t.Errorf("manager args missing %q; got %v", want, args)
			}
		}

		// ConfigMap includes integrations=true, csiConfigMasks, trustedControllerNamespaces, and blockedSharedSecretNames.
		cm := findObject(objs, "ConfigMap", "workspace-system", "workspace-platform")
		if cm == nil {
			t.Fatal("expected workspace-platform ConfigMap")
		}
		cfgYAML, _, _ := unstructured.NestedString(cm.Object, "data", "config.yaml")
		parsedCfg, parseErr := platform.Parse([]byte(cfgYAML))
		if parseErr != nil {
			t.Fatalf("rendered workspace-platform ConfigMap failed platform.Parse: %v\n%s", parseErr, cfgYAML)
		}
		if !parsedCfg.Integrations.DevBox || !parsedCfg.Integrations.OverlayNRI || !parsedCfg.Integrations.MetricsTenant {
			t.Errorf("expected all 3 platform integrations true, got %+v", parsedCfg.Integrations)
		}
		if len(parsedCfg.Storage.CSIConfigMasks) != 1 || parsedCfg.Storage.CSIConfigMasks[0].MountSubPath != ".config" || parsedCfg.Storage.CSIConfigMasks[0].MaskFileName != "empty" {
			t.Errorf("unexpected juicefsMask CSIConfigMasks: %+v", parsedCfg.Storage.CSIConfigMasks)
		}
		for _, want := range []string{
			"devbox: true",
			"overlayNRI: true",
			"metricsTenant: true",
			"provisioner: csi.juicefs.com",
			"storageClassPrefix: shared-juice",
			"mountSubPath: .config",
			"maskFileName: empty",
			"configMapName: workspace-jfs-mask",
			"- my-harbor-secret",
			"- testrel-workspace-webhook-server-cert",
			"- devbox-system",
			"- kubeflow-system",
			"- kuberay-system",
			"- jobset-system",
			"- lws-system",
			"- agent-sandbox-system",
		} {
			if !strings.Contains(cfgYAML, want) {
				t.Errorf("workspace-platform ConfigMap missing %q:\n%s", want, cfgYAML)
			}
		}
	})

	t.Run("metricsTenant-rbac-scoped-to-workspace-read-and-observability-write", func(t *testing.T) {
		// Neither workspace nor observability controller -> no metricstenants RBAC.
		noneObjs, _ := renderChart(t, "workspace-system",
			"--set", "integrations.metricsTenant.enabled=true",
			"--set", "controllers.workspace=false",
			"--set", "controllers.observability=false",
			"--set", "controllers.network=true",
		)
		crNone := findObject(noneObjs, "ClusterRole", "", "testrel-workspace-manager-role")
		if crNone == nil {
			t.Fatal("expected manager-role")
		}
		if got := roleVerbsForResource(t, crNone, "obs.scclabs.dev", "metricstenants"); len(got) != 0 {
			t.Errorf("metricstenants RBAC must be omitted when both workspace and observability are disabled, got %v", got)
		}

		// Workspace enabled, observability disabled -> read-only get/list/watch for WorkspaceReconciler watch.
		wsOnlyObjs, _ := renderChart(t, "workspace-system",
			"--set", "integrations.metricsTenant.enabled=true",
			"--set", "controllers.workspace=true",
			"--set", "controllers.observability=false",
		)
		crWS := findObject(wsOnlyObjs, "ClusterRole", "", "testrel-workspace-manager-role")
		if got := roleVerbsForResource(t, crWS, "obs.scclabs.dev", "metricstenants"); !slices.Equal(got, []string{"get", "list", "watch"}) {
			t.Errorf("expected read-only metricstenants verbs for workspace=true,observability=false, got %v", got)
		}

		// Observability enabled -> full read + write verbs.
		withObsObjs, _ := renderChart(t, "workspace-system",
			"--set", "integrations.metricsTenant.enabled=true",
			"--set", "controllers.observability=true",
		)
		cr2 := findObject(withObsObjs, "ClusterRole", "", "testrel-workspace-manager-role")
		if got := roleVerbsForResource(t, cr2, "obs.scclabs.dev", "metricstenants"); !slices.Equal(got, []string{"create", "get", "list", "patch", "update", "watch"}) {
			t.Errorf("expected full metricstenants verbs when observability=true, got %v", got)
		}
	})

	t.Run("custom-csiConfigMasks-enables-pvc-storageclass-rbac-and-secret-policy", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "controllers.workspace=false",
			"--set", "controllers.quota=false",
			"--set", "controllers.storage=false",
			"--set", "controllers.queue=true",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
			"--set", "platform.config.storage.csiConfigMasks[0].provisioner=csi.custom.io",
			"--set", "platform.config.storage.csiConfigMasks[0].configMapName=custom-csi-mask",
			"--set", "platform.config.storage.csiConfigMasks[0].mountSubPath=.config",
			"--set", "platform.config.storage.csiConfigMasks[0].maskFileName=empty",
		)
		assertUniqueResources(t, objs)
		if cm := findObject(objs, "ConfigMap", "workspace-system", "workspace-platform"); cm != nil {
			cfgYAML, _, _ := unstructured.NestedString(cm.Object, "data", "config.yaml")
			if _, err := platform.Parse([]byte(cfgYAML)); err != nil {
				t.Fatalf("custom csiConfigMasks workspace-platform ConfigMap failed platform.Parse: %v\n%s", err, cfgYAML)
			}
		}

		cr := findObject(objs, "ClusterRole", "", "testrel-workspace-manager-role")
		if cr == nil {
			t.Fatal("expected manager-role")
		}
		if got := roleVerbsForResource(t, cr, "apps", "daemonsets"); !slices.Equal(got, []string{"get"}) {
			t.Errorf("expected webhook apps/daemonsets get verb, got %v", got)
		}
		if got := roleVerbsForResource(t, cr, "", "persistentvolumeclaims"); !slices.Equal(got, []string{"get", "list", "watch"}) {
			t.Errorf("expected persistentvolumeclaims read RBAC for custom csiConfigMasks, got %v", got)
		}
		if got := roleVerbsForResource(t, cr, "storage.k8s.io", "storageclasses"); !slices.Equal(got, []string{"get", "list", "watch"}) {
			t.Errorf("expected storageclasses read RBAC for custom csiConfigMasks, got %v", got)
		}
		secVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-secret-policy")
		if secVAP == nil {
			t.Fatal("expected secret-policy")
		}
		if b, _ := secVAP.MarshalJSON(); !strings.Contains(string(b), "'custom-csi-mask'") {
			t.Errorf("secret-policy must protect custom csiConfigMasks configMapName, got %s", string(b))
		}
	})
}

func TestChartSecurityInvariants(t *testing.T) {
	objs, _ := renderChart(t, "workspace-system",
		"--set", "webhook.enabled=true",
		"--set", "certManager.enabled=true",
		"--set", "admissionPolicy.imagePolicy.enabled=true",
		"--set", "admissionPolicy.imagePolicy.forbidLatestTag=true",
	)
	assertUniqueResources(t, objs)

	// 1. Tier 1 workspace-platform-client has read-only access to instancetypes & resourcepools.
	pc := findObject(objs, "ClusterRole", "", "workspace-platform-client")
	if pc == nil {
		t.Fatal("expected ClusterRole/workspace-platform-client")
	}
	for _, res := range []string{"instancetypes", "resourcepools"} {
		if got := roleVerbsForResource(t, pc, "workspace.scclabs.dev", res); !slices.Equal(got, []string{"get", "list", "watch"}) {
			t.Errorf("workspace-platform-client %s verbs = %v, want read-only [get list watch]", res, got)
		}
	}

	// 2. platform-rb-scope-policy excludes *-build and build-for namespaces, and restricts DELETE/UPDATE to Tier-1-managed bindings.
	rbScope := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-platform-rb-scope-policy")
	if rbScope == nil {
		t.Fatal("expected testrel-workspace-platform-rb-scope-policy")
	}
	rbRaw, _ := rbScope.MarshalJSON()
	rbStr := string(rbRaw)
	for _, want := range []string{
		"!namespaceObject.metadata.name.endsWith('-build')",
		"!('workspace.scclabs.dev/build-for' in namespaceObject.metadata.labels)",
		"oldObject.metadata.name != 'workspace-platform-managers'",
		"workspace.scclabs.dev/managed-by",
		"workspace.scclabs.dev/owner-kind",
	} {
		if !strings.Contains(rbStr, want) {
			t.Errorf("platform-rb-scope-policy missing %q", want)
		}
	}

	// 3. adopt-scope-policy blocks spec.registry.allowAdopt, spec.registry.project, and system:*/kubeadm:* access subjects.
	adoptScope := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-adopt-scope-policy")
	if adoptScope == nil {
		t.Fatal("expected testrel-workspace-adopt-scope-policy")
	}
	adoptRaw, _ := adoptScope.MarshalJSON()
	adoptStr := string(adoptRaw)
	for _, want := range []string{
		"object.spec.registry.allowAdopt",
		"object.spec.registry.project",
		"s.name.startsWith('system:')",
		"s.name.startsWith('kubeadm:')",
		// S3: Tier 1 may not tamper with budget guardrails, deletion protection, or template presets.
		"object.spec.billing.budget.limitGPUHours",
		"object.spec.billing.costCenter",
		"object.spec.billing.budget.warningThresholdPercent",
		"object.spec.billing.budget.exceededAction",
		"oldObject.spec.deletionProtection == true",
		"object.spec.deletionProtection == true",
		"object.spec.templateRef.name == oldObject.spec.templateRef.name",
		"object.spec.templateRef.syncPolicy == oldObject.spec.templateRef.syncPolicy",
	} {
		if !strings.Contains(adoptStr, want) {
			t.Errorf("adopt-scope-policy missing %q", want)
		}
	}
	if !strings.Contains(adoptStr, "Workspace spec.billing") ||
		!strings.Contains(adoptStr, "Workspace spec.deletionProtection") ||
		!strings.Contains(adoptStr, "Workspace spec.templateRef") {
		t.Errorf("adopt-scope-policy missing billing/deletionProtection/templateRef denial messages: %s", adoptStr)
	}

	// 4. modular-scope-policy blocks system:*/kubeadm:* subjects on NamespaceAccess.
	modScope := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-modular-scope-policy")
	if modScope == nil {
		t.Fatal("expected testrel-workspace-modular-scope-policy")
	}
	modRaw, _ := modScope.MarshalJSON()
	modStr := string(modRaw)
	for _, want := range []string{
		"object.kind != 'NamespaceAccess'",
		"string(s.name).startsWith('system:')",
		"string(s.name).startsWith('kubeadm:')",
	} {
		if !strings.Contains(modStr, want) {
			t.Errorf("modular-scope-policy missing %q", want)
		}
	}

	// 5. tenant-policy & job-helper-policy protect gateway.scclabs.dev/, lock trusted-workload UPDATEs, and use explicit trustedControllerNamespaces allowlist.
	tenantVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-tenant-policy")
	if tenantVAP == nil {
		t.Fatal("expected tenant-policy")
	}
	tenantRaw, _ := tenantVAP.MarshalJSON()
	tenantStr := string(tenantRaw)
	for _, want := range []string{
		"gateway.scclabs.dev/",
		"isProtectedPod",
		"['kube-system', 'kueue-system'].exists(ns",
		"!request.namespace.endsWith('-build')",
	} {
		if !strings.Contains(tenantStr, want) {
			t.Errorf("tenant-policy missing %q", want)
		}
	}
	tenantBinding := findObject(objs, "ValidatingAdmissionPolicyBinding", "", "testrel-workspace-tenant-policy-binding")
	if tenantBinding == nil {
		t.Fatal("expected tenant-policy-binding")
	}
	if tbRaw, _ := tenantBinding.MarshalJSON(); !strings.Contains(string(tbRaw), "workspace.scclabs.dev/build-for") {
		t.Error("tenant-policy-binding namespaceSelector must exclude workspace.scclabs.dev/build-for")
	}

	helperVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-job-helper-policy")
	if helperVAP == nil {
		t.Fatal("expected job-helper-policy")
	}
	helperRaw, _ := helperVAP.MarshalJSON()
	helperStr := string(helperRaw)
	for _, want := range []string{
		"gateway.scclabs.dev/",
		"isProtectedWorkload",
		"object.spec.template == oldObject.spec.template",
		"object.spec == oldObject.spec",
		"['kube-system', 'kueue-system'].exists(ns",
	} {
		if !strings.Contains(helperStr, want) {
			t.Errorf("job-helper-policy missing %q", want)
		}
	}

	// 6. config-env-policy blocks NVIDIA_VISIBLE_DEVICES and NVIDIA_MOUNT_DEVICES in ConfigMaps and Secrets.
	envVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-config-env-policy")
	if envVAP == nil {
		t.Fatal("expected config-env-policy VAP")
	}
	envRaw, _ := envVAP.MarshalJSON()
	envStr := string(envRaw)
	for _, want := range []string{
		`"configmaps"`,
		`"secrets"`,
		"NVIDIA_VISIBLE_DEVICES",
		"NVIDIA_MOUNT_DEVICES",
	} {
		if !strings.Contains(envStr, want) {
			t.Errorf("config-env-policy missing %q", want)
		}
	}

	// 7. secret-policy protects reserved registry Secret names even when unmanaged.
	secVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-secret-policy")
	if secVAP == nil {
		t.Fatal("expected secret-policy")
	}
	secRaw, _ := secVAP.MarshalJSON()
	secStr := string(secRaw)
	for _, want := range []string{
		"'workspace-registry-pull'",
		"'workspace-registry-push'",
		"'workspace-registry'",
		"'namespace-registry-pull'",
		"'namespace-registry-push'",
	} {
		if !strings.Contains(secStr, want) {
			t.Errorf("secret-policy missing reserved registry secret %s", want)
		}
	}

	// 8. image-policy enforces strict sha256 digest regex and guards tag check against '@'.
	imgVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-image-policy")
	if imgVAP == nil {
		t.Fatal("expected image-policy")
	}
	imgRaw, _ := imgVAP.MarshalJSON()
	imgStr := string(imgRaw)
	for _, want := range []string{
		`^.+@sha256:[0-9a-f]{64}$`,
		`!img.contains('@')`,
	} {
		if !strings.Contains(imgStr, want) {
			t.Errorf("image-policy missing %q", want)
		}
	}

	// 9. MutatingWebhookConfiguration includes CEL matchConditions and pods/ephemeralcontainers UPDATE.
	mwc := findObject(objs, "MutatingWebhookConfiguration", "", "00-testrel-workspace-mutating-webhook-configuration")
	if mwc == nil {
		t.Fatal("expected MutatingWebhookConfiguration")
	}
	mwcRaw, _ := mwc.MarshalJSON()
	mwcStr := string(mwcRaw)
	for _, want := range []string{
		`"not-deleting"`,
		`"skip-noop-update"`,
		`!has(object.metadata.deletionTimestamp)`,
		`"pods/ephemeralcontainers"`,
	} {
		if !strings.Contains(mwcStr, want) {
			t.Errorf("MutatingWebhookConfiguration missing %q", want)
		}
	}

	// 10. workspace-view (project-member-view) omits workspace-platform rule and adds apps/services/configmaps read.
	viewCR := findObject(objs, "ClusterRole", "", "project-member-view")
	if viewCR == nil {
		t.Fatal("expected project-member-view")
	}
	viewRaw, _ := viewCR.MarshalJSON()
	if strings.Contains(string(viewRaw), "workspace-platform") {
		t.Error("project-member-view must not contain workspace-platform resourceNames rule")
	}
	for _, check := range []struct {
		group string
		res   string
	}{
		{"apps", "deployments"},
		{"apps", "statefulsets"},
		{"apps", "replicasets"},
		{"", "services"},
		{"", "configmaps"},
	} {
		if got := roleVerbsForResource(t, viewCR, check.group, check.res); !slices.Equal(got, []string{"get", "list", "watch"}) {
			t.Errorf("project-member-view %s/%s verbs = %v, want [get list watch]", check.group, check.res, got)
		}
	}

	// 11. Aggregated ClusterRoles have aggregationRule properly configured.
	for _, check := range []struct {
		name      string
		wantLabel string
	}{
		{"workspace-admin", "workspace.scclabs.dev/aggregate-to-admin"},
		{"workspace-edit", "workspace.scclabs.dev/aggregate-to-edit"},
		{"workspace-view", "workspace.scclabs.dev/aggregate-to-view"},
		{"workspace-external-runner", "workspace.scclabs.dev/aggregate-to-external-runner"},
		{"workspace-catalog-viewer", "workspace.scclabs.dev/aggregate-to-catalog-viewer"},
	} {
		cr := findObject(objs, "ClusterRole", "", check.name)
		if cr == nil {
			t.Fatalf("expected aggregating ClusterRole/%s", check.name)
		}
		raw, _ := cr.MarshalJSON()
		if !strings.Contains(string(raw), `"aggregationRule"`) || !strings.Contains(string(raw), check.wantLabel) {
			t.Errorf("ClusterRole/%s missing aggregationRule for %s: %s", check.name, check.wantLabel, string(raw))
		}
	}
}

func TestChartManagerRuntimeTuningAndReuseValuesNullSafety(t *testing.T) {
	t.Run("default-runtime-flags-and-resources", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system")
		assertUniqueResources(t, objs)

		args := managerContainerArgs(t, objs)
		for _, want := range []string{
			"--kube-api-qps=100",
			"--kube-api-burst=200",
			"--max-concurrent-reconciles=8",
			"--metrics-cardinality=full",
			"--enable-http2=true",
			"--zap-devel=false",
		} {
			if !containsArg(args, want) {
				t.Errorf("default manager args missing %q; got %v", want, args)
			}
		}

		c0 := managerContainer(t, objs)
		c0Raw, _ := (&unstructured.Unstructured{Object: c0}).MarshalJSON()
		c0Str := string(c0Raw)
		for _, want := range []string{
			`"GOMEMLIMIT"`,
			`"440MiB"`,
			`"memory":"512Mi"`,
			`"memory":"128Mi"`,
			`"cpu":"1000m"`,
			`"cpu":"100m"`,
		} {
			if !strings.Contains(c0Str, want) {
				t.Errorf("default manager container missing %s; got %s", want, c0Str)
			}
		}
	})

	t.Run("custom-runtime-tuning", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "manager.kubeAPIQPS=250",
			"--set", "manager.kubeAPIBurst=500",
			"--set", "manager.maxConcurrentReconciles=16",
			"--set", "manager.metricsCardinality=compact",
			"--set", "manager.enableHTTP2=false",
			"--set", "manager.zapDevelopment=true",
			"--set", "manager.gomemlimit=",
		)
		args := managerContainerArgs(t, objs)
		for _, want := range []string{
			"--kube-api-qps=250",
			"--kube-api-burst=500",
			"--max-concurrent-reconciles=16",
			"--metrics-cardinality=compact",
			"--enable-http2=false",
			"--zap-devel=true",
		} {
			if !containsArg(args, want) {
				t.Errorf("custom manager args missing %q; got %v", want, args)
			}
		}
		c0 := managerContainer(t, objs)
		c0Raw, _ := (&unstructured.Unstructured{Object: c0}).MarshalJSON()
		if strings.Contains(string(c0Raw), `"GOMEMLIMIT"`) {
			t.Errorf("empty manager.gomemlimit must omit GOMEMLIMIT env var: %s", string(c0Raw))
		}
	})

	t.Run("reuse-values-null-safety", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "integrations=null",
			"--set", "manager.kubeAPIQPS=null",
			"--set", "manager.kubeAPIBurst=null",
			"--set", "manager.maxConcurrentReconciles=null",
			"--set", "manager.metricsCardinality=null",
			"--set", "manager.enableHTTP2=null",
			"--set", "manager.zapDevelopment=null",
			"--set", "manager.gomemlimit=null",
			"--set", "admissionPolicy.hardeningPolicyActions=null",
			"--set", "admissionPolicy.devboxHardeningActions=null",
			"--set", "admissionPolicy.trustedControllerNamespaces=null",
			"--set", "admissionPolicy.imagePolicy=null",
			"--set", "prometheus.rules=null",
			"--set", "webhook=null",
			"--set", "certManager=null",
			"--set", "harbor=null",
			"--set", "platform=null",
		)
		assertUniqueResources(t, objs)
		args := managerContainerArgs(t, objs)
		for _, want := range []string{
			"--kube-api-qps=100",
			"--kube-api-burst=200",
			"--max-concurrent-reconciles=8",
			"--metrics-cardinality=full",
			"--enable-http2=true",
			"--zap-devel=false",
		} {
			if !containsArg(args, want) {
				t.Errorf("null-safe fallback args missing %q; got %v", want, args)
			}
		}
	})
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
		if findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-devbox-hardening-policy") != nil {
			t.Error("basic profile must not render devbox-hardening-policy")
		}
		if findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-workload-queue-policy") != nil {
			t.Error("basic profile must not render workload-queue-policy when kueue is disabled")
		}
		if podHardening := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-pod-hardening-policy"); podHardening == nil {
			t.Error("basic profile must render pod-hardening-policy")
		} else {
			raw, _ := podHardening.MarshalJSON()
			s := string(raw)
			if !strings.Contains(s, "gateway.scclabs.dev/") {
				t.Error("basic profile pod-hardening-policy missing gateway.scclabs.dev/ guard")
			}
			if strings.Contains(s, "overlay.nri.scclabs.dev/") || strings.Contains(s, "devbox.scclabs.dev") {
				t.Error("basic profile pod-hardening-policy must not reference overlay.nri.scclabs.dev or devbox.scclabs.dev")
			}
		}
		if secVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-secret-policy"); secVAP == nil {
			t.Error("basic profile must render secret-policy")
		} else {
			raw, _ := secVAP.MarshalJSON()
			s := string(raw)
			if !strings.Contains(s, "'workspace'") || strings.Contains(s, "'devbox'") {
				t.Errorf("basic profile secret-policy should guard only 'workspace' managed-by, got %s", s)
			}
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
			"workspace-external-runner-core",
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
		if findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-tenant-policy") != nil {
			tenantRaw, _ := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-tenant-policy").MarshalJSON()
			for _, want := range []string{
				"system:serviceaccount:tenant-ids:",
				"system:serviceaccount:platform-ids:",
			} {
				if !strings.Contains(string(tenantRaw), want) {
					t.Errorf("tenant-policy missing identity namespace exclusion %q", want)
				}
			}
		}
	})

	t.Run("ai-profile-defaults-and-hardening-actions", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system")
		assertUniqueResources(t, objs)
		args := managerContainerArgs(t, objs)
		if containsArg(args, "--enable-kueue=false") || containsArg(args, "--enable-resourcepool-controller=false") {
			t.Errorf("ai profile must keep kueue and resourcePool enabled; got %v", args)
		}
		if tenantVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-tenant-policy"); tenantVAP != nil {
			raw, _ := tenantVAP.MarshalJSON()
			s := string(raw)
			if strings.Contains(s, "cap == 'IPC_LOCK'") {
				t.Error("tenant-policy must not exempt IPC_LOCK under PSA baseline")
			}
			for _, want := range []string{
				"size(c.securityContext.capabilities.add)",
				"size(ic.securityContext.capabilities.add)",
				"size(ec.securityContext.capabilities.add)",
			} {
				if !strings.Contains(s, want) {
					t.Errorf("tenant-policy must forbid all capabilities.add (missing %q)", want)
				}
			}
		}
		if secVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-secret-policy"); secVAP == nil {
			t.Error("ai profile must render secret-policy")
		} else {
			raw, _ := secVAP.MarshalJSON()
			s := string(raw)
			for _, want := range []string{
				"'workspace'",
				"oldObject.metadata.labels",
				"generic-garbage-collector",
				"namespace-controller",
			} {
				if !strings.Contains(s, want) {
					t.Errorf("ai profile secret-policy missing %q", want)
				}
			}
		}
		if runnerCoreCR := findObject(objs, "ClusterRole", "", "workspace-external-runner-core"); runnerCoreCR == nil {
			t.Fatal("expected ClusterRole/workspace-external-runner-core")
		} else {
			raw, _ := runnerCoreCR.MarshalJSON()
			if strings.Contains(string(raw), `"secrets"`) {
				t.Error("workspace-external-runner-core must omit secrets by default (allowSecrets=false)")
			}
		}
		if editCR := findObject(objs, "ClusterRole", "", "project-member-edit"); editCR == nil {
			t.Fatal("expected ClusterRole/project-member-edit")
		} else {
			raw, _ := editCR.MarshalJSON()
			s := string(raw)
			for _, want := range []string{"pods/exec", "pods/attach", "pods/portforward"} {
				if !strings.Contains(s, want) {
					t.Errorf("default project-member-edit missing %q", want)
				}
			}
		}
		qVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-workload-queue-policy")
		if qVAP == nil {
			t.Fatal("ai profile must render workload-queue-policy")
		}
		qRaw, _ := qVAP.MarshalJSON()
		if !strings.Contains(string(qRaw), "cronjobs") {
			t.Error("ai profile workload-queue-policy missing cronjobs")
		}
	})

	t.Run("hardening-canary-actions-and-backward-compat-fallback", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			flag string
		}{
			{name: "new-hardeningPolicyActions", flag: "admissionPolicy.hardeningPolicyActions={Warn,Audit}"},
			{name: "legacy-devboxHardeningActions", flag: "admissionPolicy.devboxHardeningActions={Warn,Audit}"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				objs, _ := renderChart(t, "workspace-system",
					"--set", tc.flag,
					"--set", "integrations.devbox.enabled=true",
					"--set", "rbac.externalAccessRoles.allowSecrets=true",
					"--set", "rbac.allowMemberPodExec=false",
				)
				assertUniqueResources(t, objs)

				for _, bindingName := range []string{
					"testrel-workspace-pod-hardening-policy-binding",
					"testrel-workspace-workload-hardening-policy-binding",
					"testrel-workspace-devbox-hardening-policy-binding",
					"testrel-workspace-secret-policy-binding",
				} {
					b := findObject(objs, "ValidatingAdmissionPolicyBinding", "", bindingName)
					if b == nil {
						t.Fatalf("expected binding %s", bindingName)
					}
					actions, _, _ := unstructured.NestedStringSlice(b.Object, "spec", "validationActions")
					if !slices.Equal(actions, []string{"Warn", "Audit"}) {
						t.Errorf("binding %s validationActions = %v, want [Warn Audit]", bindingName, actions)
					}
				}
				for _, existingBinding := range []string{
					"testrel-workspace-tenant-policy-binding",
					"testrel-workspace-job-helper-policy-binding",
					"testrel-workspace-config-env-policy-binding",
					"testrel-workspace-devbox-policy-binding",
					"testrel-workspace-service-policy-binding",
				} {
					b := findObject(objs, "ValidatingAdmissionPolicyBinding", "", existingBinding)
					if b == nil {
						t.Fatalf("expected existing binding %s", existingBinding)
					}
					actions, _, _ := unstructured.NestedStringSlice(b.Object, "spec", "validationActions")
					if !slices.Equal(actions, []string{"Deny"}) {
						t.Errorf("existing binding %s validationActions = %v, want [Deny]", existingBinding, actions)
					}
				}

				runnerCoreCR := findObject(objs, "ClusterRole", "", "workspace-external-runner-core")
				if runnerCoreCR == nil {
					t.Fatal("expected workspace-external-runner-core")
				}
				if raw, _ := runnerCoreCR.MarshalJSON(); !strings.Contains(string(raw), `"secrets"`) {
					t.Error("allowSecrets=true must include secrets in workspace-external-runner-core")
				}

				editCR := findObject(objs, "ClusterRole", "", "project-member-edit")
				if editCR == nil {
					t.Fatal("expected project-member-edit")
				}
				editRaw, _ := editCR.MarshalJSON()
				editStr := string(editRaw)
				if strings.Contains(editStr, "pods/exec") || strings.Contains(editStr, "pods/attach") {
					t.Error("allowMemberPodExec=false must omit pods/exec and pods/attach from project-member-edit")
				}
				if !strings.Contains(editStr, "pods/portforward") {
					t.Error("allowMemberPodExec=false must keep pods/portforward in project-member-edit")
				}
			})
		}
	})

	t.Run("modular-network-only-minimal-rbac", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "controllers.workspace=false",
			"--set", "controllers.resourcePool=false",
			"--set", "controllers.quota=false",
			"--set", "controllers.queue=false",
			"--set", "controllers.access=false",
			"--set", "controllers.registry=false",
			"--set", "controllers.storage=false",
			"--set", "controllers.observability=false",
			"--set", "controllers.network=true",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
		)
		assertUniqueResources(t, objs)

		for _, u := range objs {
			if u.GetKind() == "MutatingWebhookConfiguration" {
				t.Fatalf("unexpected MutatingWebhookConfiguration rendered when controllers.workspace=false and controllers.queue=false: %s", u.GetName())
			}
			if u.GetKind() == "Role" && strings.Contains(u.GetName(), "accounts-cleaner") {
				t.Fatalf("unexpected accounts-cleaner Role rendered when workspace and access controllers are disabled: %s", u.GetName())
			}
		}

		dep := findObject(objs, "Deployment", "workspace-system", "testrel-workspace-controller-manager")
		if dep == nil {
			t.Fatal("expected controller-manager Deployment")
		}
		depRaw, _ := dep.MarshalJSON()
		if !strings.Contains(string(depRaw), `"--controllers=network"`) {
			t.Errorf("expected --controllers=network in Deployment args: %s", string(depRaw))
		}

		cr := findObject(objs, "ClusterRole", "", "testrel-workspace-manager-role")
		if cr == nil {
			t.Fatal("expected manager-role ClusterRole")
		}
		crRaw, _ := cr.MarshalJSON()
		crStr := string(crRaw)
		for _, want := range []string{`"namespacenetworks"`, `"networkpolicies"`, `"ciliumnetworkpolicies"`} {
			if !strings.Contains(crStr, want) {
				t.Errorf("expected %s in minimal network manager-role", want)
			}
		}
		for _, forbid := range []string{`"secrets"`, `"serviceaccounts"`, `"serviceaccounts/token"`, `"resourcequotas"`, `"kueue.x-k8s.io"`, `"nodes"`, `"workspaces"`, `"namespacequeues"`, `"volumeattachments"`} {
			if strings.Contains(crStr, forbid) {
				t.Errorf("minimal network manager-role must not contain %s: %s", forbid, crStr)
			}
		}
	})

	t.Run("modular-resourcepool-kueue-reads-namespacequeues", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "controllers.workspace=false",
			"--set", "controllers.queue=false",
			"--set", "controllers.resourcePool=true",
			"--set", "kueue.enabled=true",
		)
		assertUniqueResources(t, objs)
		cr := findObject(objs, "ClusterRole", "", "testrel-workspace-manager-role")
		if cr == nil {
			t.Fatal("expected manager-role ClusterRole")
		}
		crRaw, _ := cr.MarshalJSON()
		crStr := string(crRaw)
		if !strings.Contains(crStr, `"namespacequeues"`) {
			t.Errorf("resourcepool+kueue without workspace controller must keep namespacequeues read access: %s", crStr)
		}
		if strings.Contains(crStr, `"workspaces"`) {
			t.Errorf("resourcepool+kueue without workspace controller must not require workspaces access: %s", crStr)
		}
		if strings.Contains(crStr, `"volumeattachments"`) {
			t.Errorf("resourcepool manager-role must not request volumeattachments: %s", crStr)
		}
	})

	t.Run("modular-resourcepool-and-queue-without-workspace-enables-webhook", func(t *testing.T) {
		objs, raw := renderChart(t, "workspace-system",
			"--set", "controllers.workspace=false",
			"--set", "controllers.resourcePool=true",
			"--set", "controllers.queue=true",
			"--set", "controllers.network=false",
			"--set", "controllers.quota=false",
			"--set", "controllers.access=false",
			"--set", "controllers.registry=false",
			"--set", "controllers.storage=false",
			"--set", "controllers.observability=false",
			"--set", "kueue.enabled=true",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
			"--set", "networkPolicy.enabled=true",
		)
		assertUniqueResources(t, objs)

		var hasWebhookCfg, hasWebhookNP bool
		for _, u := range objs {
			if u.GetKind() == "MutatingWebhookConfiguration" {
				hasWebhookCfg = true
			}
			if u.GetKind() == "NetworkPolicy" && strings.Contains(u.GetName(), "webhook") {
				hasWebhookNP = true
			}
		}
		if !hasWebhookCfg {
			t.Error("expected MutatingWebhookConfiguration when controllers.queue=true and controllers.workspace=false")
		}
		if !hasWebhookNP {
			t.Error("expected webhook NetworkPolicy when controllers.queue=true and controllers.workspace=false")
		}
		if !strings.Contains(raw, "variables.hasCNIGranted") {
			t.Error("tenant policy must expect webhook CNI grants when controllers.queue=true")
		}
		dep := findObject(objs, "Deployment", "workspace-system", "testrel-workspace-controller-manager")
		if dep == nil {
			t.Fatal("expected controller-manager Deployment")
		}
		depRaw, _ := dep.MarshalJSON()
		if !strings.Contains(string(depRaw), `"--controllers=resourcepool,queue"`) {
			t.Errorf("expected --controllers=resourcepool,queue in Deployment args: %s", string(depRaw))
		}
		cr := findObject(objs, "ClusterRole", "", "testrel-workspace-manager-role")
		if cr == nil {
			t.Fatal("expected manager-role ClusterRole")
		}
		crRaw, _ := cr.MarshalJSON()
		crStr := string(crRaw)
		if !strings.Contains(crStr, `"namespacequeues"`) || !strings.Contains(crStr, `"clusterqueues"`) {
			t.Errorf("expected namespacequeues and clusterqueues in queue+resourcepool manager-role: %s", crStr)
		}
		if strings.Contains(crStr, `"workspaces"`) {
			t.Errorf("queue+resourcepool without workspace controller must not require workspaces RBAC: %s", crStr)
		}
		if got := roleVerbsForResource(t, cr, "", "secrets"); !slices.Equal(got, []string{"get"}) {
			t.Errorf("queue+webhook without workspace/registry must grant read-only get on secrets, got %v", got)
		}
		if got := roleVerbsForResource(t, cr, "", "resourcequotas"); !slices.Equal(got, []string{"get"}) {
			t.Errorf("queue+webhook without workspace/quota must grant read-only get on resourcequotas, got %v", got)
		}
		// Without juicefsMask or csiConfigMasks, queue+webhook omits PVC and StorageClass RBAC.
		if got := roleVerbsForResource(t, cr, "", "persistentvolumeclaims"); len(got) != 0 {
			t.Errorf("queue+webhook without CSI masks must omit persistentvolumeclaims RBAC, got %v", got)
		}
		if got := roleVerbsForResource(t, cr, "storage.k8s.io", "storageclasses"); len(got) != 0 {
			t.Errorf("queue+webhook without workspace/quota/CSI masks must omit storageclasses RBAC, got %v", got)
		}
	})

	t.Run("modular-access-only-without-identity", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "controllers.workspace=false",
			"--set", "controllers.access=true",
			"--set", "identity.enabled=false",
			"--set", "rbac.externalAccessRoles.enabled=false",
			"--set", "rbac.platformClient.enabled=false",
		)
		assertUniqueResources(t, objs)
		role := findObject(objs, "Role", "workspace-accounts", "testrel-workspace-accounts-cleaner")
		if role == nil {
			t.Fatal("expected accounts-cleaner Role in workspace-accounts when controllers.access=true")
		}
		roleRaw, _ := role.MarshalJSON()
		if !strings.Contains(string(roleRaw), `"serviceaccounts/token"`) {
			t.Errorf("accounts Role must grant serviceaccounts/token for NamespaceAccess: %s", string(roleRaw))
		}
		if findObject(objs, "Namespace", "", "workspace-accounts") == nil {
			t.Error("expected workspace-accounts Namespace when controllers.access=true")
		}
	})

	t.Run("webhook-traffic-policy-follows-workspace-and-queue-controllers", func(t *testing.T) {
		objs, raw := renderChart(t, "workspace-system",
			"--set", "controllers.workspace=false",
			"--set", "controllers.queue=false",
			"--set", "networkPolicy.enabled=true",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
		)
		assertUniqueResources(t, objs)
		for _, u := range objs {
			if u.GetKind() == "NetworkPolicy" && strings.Contains(u.GetName(), "webhook") {
				t.Errorf("unexpected webhook NetworkPolicy when workspace and queue controllers are disabled: %s", u.GetName())
			}
		}
		if strings.Contains(raw, "variables.hasCNIGranted") {
			t.Error("tenant policy must not assume webhook CNI grants when workspace and queue controllers are disabled")
		}
	})

	t.Run("label-guard-admin-users-and-identity-label", func(t *testing.T) {
		_, raw := renderChart(t, "workspace-system",
			"--set", "admissionPolicy.clusterAdminUsers={system:serviceaccount:argocd:argocd-application-controller}",
		)
		if !strings.Contains(raw, "'system:serviceaccount:argocd:argocd-application-controller'") {
			t.Error("expected clusterAdminUsers to be exempted by namespace-label-guard")
		}
		if !strings.Contains(raw, "k != 'workspace.scclabs.dev/identity'") {
			t.Error("expected namespace-label-guard to exempt the informational identity label")
		}
	})

	t.Run("selfservice-aggregated-roles-and-legacy-binding-toggle", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "admissionPolicy.legacyWorkspaceLabelBinding=false",
		)
		assertUniqueResources(t, objs)

		if findObject(objs, "ClusterRole", "", "workspace-namespace-selfservice-admin") == nil {
			t.Error("expected workspace-namespace-selfservice-admin ClusterRole")
		}
		if findObject(objs, "ClusterRole", "", "workspace-namespace-selfservice-view") == nil {
			t.Error("expected workspace-namespace-selfservice-view ClusterRole")
		}
		if findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-namespace-label-guard") == nil {
			t.Error("expected namespace-label-guard ValidatingAdmissionPolicy")
		}

		pc := findObject(objs, "ClusterRole", "", "workspace-platform-client")
		if pc == nil {
			t.Fatal("expected workspace-platform-client ClusterRole")
		}
		pcRaw, _ := pc.MarshalJSON()
		pcStr := string(pcRaw)
		for _, want := range []string{`"namespacenetworks"`, `"namespacequotas"`, `"namespaceaccesses"`} {
			if !strings.Contains(pcStr, want) {
				t.Errorf("expected %s in workspace-platform-client", want)
			}
		}
		for _, forbid := range []string{`"namespaceregistries"`, `"namespaceobservabilities"`} {
			if strings.Contains(pcStr, forbid) {
				t.Errorf("workspace-platform-client must not grant tenant self-service CRD %s", forbid)
			}
		}

		for _, u := range objs {
			if u.GetKind() == "ValidatingAdmissionPolicyBinding" && strings.Contains(u.GetName(), "legacy") {
				t.Errorf("unexpected legacy VAP binding when legacyWorkspaceLabelBinding=false: %s", u.GetName())
			}
		}
	})

	t.Run("invalid-profile-rejected", func(t *testing.T) {
		renderChartExpectFail(t, "workspace-system", "--set", "profile=invalid")
	})

	t.Run("roce-multinetworkpolicy-rbac-and-cni-status-sa-allowlist", func(t *testing.T) {
		objs, raw := renderChart(t, "workspace-system",
			"--set", "admissionPolicy.cniStatusServiceAccounts={system:serviceaccount:spiderpool:custom-multus}",
		)
		assertUniqueResources(t, objs)

		mgrRole := findObject(objs, "ClusterRole", "", "testrel-workspace-manager-role")
		if mgrRole == nil {
			t.Fatal("expected manager ClusterRole")
		}
		mgrRaw, _ := mgrRole.MarshalJSON()
		if !strings.Contains(string(mgrRaw), `"multi-networkpolicies"`) {
			t.Errorf("expected multi-networkpolicies RBAC when network/workspace controller is enabled: %s", string(mgrRaw))
		}
		if !strings.Contains(raw, "isMultusController") || !strings.Contains(raw, "'system:serviceaccount:spiderpool:custom-multus'") {
			t.Error("expected custom cniStatusServiceAccounts rendered in tenant-policy isMultusController")
		}

		noNetObjs, _ := renderChart(t, "workspace-system",
			"--set", "controllers.workspace=false",
			"--set", "controllers.network=false",
		)
		noNetRole := findObject(noNetObjs, "ClusterRole", "", "testrel-workspace-manager-role")
		if noNetRole == nil {
			t.Fatal("expected manager ClusterRole when network disabled")
		}
		noNetRaw, _ := noNetRole.MarshalJSON()
		if strings.Contains(string(noNetRaw), `"multi-networkpolicies"`) {
			t.Errorf("multi-networkpolicies RBAC should be omitted when workspace and network controllers are disabled: %s", string(noNetRaw))
		}
	})

	t.Run("webhook-rbac-and-platform-secret-vap", func(t *testing.T) {
		noWHObjs, _ := renderChart(t, "workspace-system",
			"--set", "webhook.enabled=false",
			"--set", "integrations.kubeflow.enabled=true",
		)
		noWHRole := findObject(noWHObjs, "ClusterRole", "", "testrel-workspace-manager-role")
		if noWHRole == nil {
			t.Fatal("expected manager ClusterRole")
		}
		noWHRaw, _ := noWHRole.MarshalJSON()
		if strings.Contains(string(noWHRaw), `"pytorchjobs"`) || strings.Contains(string(noWHRaw), `"trainjobs"`) {
			t.Errorf("workload CRD get permissions must not be granted when webhook.enabled=false: %s", string(noWHRaw))
		}

		whObjs, raw := renderChart(t, "workspace-system",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
			"--set", "integrations.kubeflow.enabled=true",
		)
		whRole := findObject(whObjs, "ClusterRole", "", "testrel-workspace-manager-role")
		if whRole == nil {
			t.Fatal("expected manager ClusterRole with webhook enabled")
		}
		whRaw, _ := whRole.MarshalJSON()
		if !strings.Contains(string(whRaw), `"pytorchjobs"`) || !strings.Contains(string(whRaw), `"trainjobs"`) {
			t.Errorf("expected kubeflow workload CRD get permissions when webhook and integrations.kubeflow are enabled: %s", string(whRaw))
		}
		if !strings.Contains(raw, "workspace.scclabs.dev/platform-secret") {
			t.Error("expected secret-policy VAP to protect workspace.scclabs.dev/platform-secret label")
		}

		// Queue + webhook + juicefsMask gets storageclasses + pvc + read-only secrets/resourcequotas.
		qWHObjs, _ := renderChart(t, "workspace-system",
			"--set", "controllers.workspace=false",
			"--set", "controllers.quota=false",
			"--set", "controllers.registry=false",
			"--set", "controllers.storage=false",
			"--set", "controllers.queue=true",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
			"--set", "integrations.juicefsMask.enabled=true",
		)
		qWHRole := findObject(qWHObjs, "ClusterRole", "", "testrel-workspace-manager-role")
		if qWHRole == nil {
			t.Fatal("expected manager ClusterRole for queue+webhook+juicefsMask")
		}
		if got := roleVerbsForResource(t, qWHRole, "storage.k8s.io", "storageclasses"); !slices.Equal(got, []string{"get", "list", "watch"}) {
			t.Errorf("expected read-only storageclasses get/list/watch for queue+webhook+juicefsMask, got %v", got)
		}
		if got := roleVerbsForResource(t, qWHRole, "", "persistentvolumeclaims"); !slices.Equal(got, []string{"get", "list", "watch"}) {
			t.Errorf("expected read-only persistentvolumeclaims get/list/watch for queue+webhook+juicefsMask, got %v", got)
		}
		if got := roleVerbsForResource(t, qWHRole, "", "secrets"); !slices.Equal(got, []string{"get"}) {
			t.Errorf("expected read-only secrets get for queue+webhook without workspace/registry, got %v", got)
		}
		if got := roleVerbsForResource(t, qWHRole, "", "resourcequotas"); !slices.Equal(got, []string{"get"}) {
			t.Errorf("expected read-only resourcequotas get for queue+webhook without workspace/quota, got %v", got)
		}
	})

	t.Run("image-policy-defaults-enabled-and-misconfig", func(t *testing.T) {
		defObjs, _ := renderChart(t, "workspace-system")
		for _, name := range []string{
			"testrel-workspace-image-policy",
			"testrel-workspace-workload-image-policy",
			"testrel-workspace-devbox-image-policy",
		} {
			if findObject(defObjs, "ValidatingAdmissionPolicy", "", name) != nil {
				t.Errorf("%s must not render when admissionPolicy.imagePolicy.enabled=false", name)
			}
		}

		// Enabled with integrations.devbox.enabled=true: all 3 image policies render.
		objs, _ := renderChart(t, "workspace-system",
			"--set", "integrations.devbox.enabled=true",
			"--set", "admissionPolicy.imagePolicy.enabled=true",
			"--set", "admissionPolicy.imagePolicy.allowedRegistries={harbor.example.com/,nvcr.io/}",
			"--set", "admissionPolicy.imagePolicy.forbidLatestTag=true",
			"--set", "admissionPolicy.imagePolicy.actions={Warn,Audit}",
			// Legacy transition bindings are opt-in since 0.25.0; this subtest covers both sets.
			"--set", "admissionPolicy.legacyWorkspaceLabelBinding=true",
		)
		assertUniqueResources(t, objs)

		for _, vapName := range []string{
			"testrel-workspace-image-policy",
			"testrel-workspace-workload-image-policy",
			"testrel-workspace-devbox-image-policy",
		} {
			vap := findObject(objs, "ValidatingAdmissionPolicy", "", vapName)
			if vap == nil {
				t.Fatalf("expected ValidatingAdmissionPolicy/%s", vapName)
			}
			raw, _ := vap.MarshalJSON()
			s := string(raw)
			for _, want := range []string{
				"'harbor.example.com/', 'nvcr.io/'",
				":latest",
				`^.+@sha256:[0-9a-f]{64}$`,
			} {
				if !strings.Contains(s, want) {
					t.Errorf("%s missing expected expression fragment %q", vapName, want)
				}
			}
		}

		for _, bindingName := range []string{
			"testrel-workspace-image-policy-binding",
			"testrel-workspace-image-policy-legacy-binding",
			"testrel-workspace-workload-image-policy-binding",
			"testrel-workspace-workload-image-policy-legacy-binding",
			"testrel-workspace-devbox-image-policy-binding",
			"testrel-workspace-devbox-image-policy-legacy-binding",
		} {
			b := findObject(objs, "ValidatingAdmissionPolicyBinding", "", bindingName)
			if b == nil {
				t.Fatalf("expected ValidatingAdmissionPolicyBinding/%s", bindingName)
			}
			actions, _, _ := unstructured.NestedStringSlice(b.Object, "spec", "validationActions")
			if !slices.Equal(actions, []string{"Warn", "Audit"}) {
				t.Errorf("binding %s validationActions = %v, want [Warn Audit]", bindingName, actions)
			}
		}

		// Misconfiguration: enabled=true with empty allowedRegistries and forbidLatestTag=false must fail.
		renderChartExpectFail(t, "workspace-system", "--set", "admissionPolicy.imagePolicy.enabled=true")
	})

	t.Run("prometheus-rules-expiry-timestamp-alert", func(t *testing.T) {
		defObjs, _ := renderChart(t, "workspace-system")
		if findObject(defObjs, "PrometheusRule", "workspace-system", "testrel-workspace-alerts") != nil {
			t.Error("PrometheusRule must not render when prometheus.rules.enabled=false")
		}

		objs, raw := renderChart(t, "workspace-system",
			"--set", "prometheus.rules.enabled=true",
			"--set", "prometheus.rules.labels.release=kube-prometheus",
			"--set", "prometheus.rules.annotations.team=platform",
			"--set", "prometheus.rules.robotExpiryWarningSeconds=86400",
		)
		assertUniqueResources(t, objs)

		pr := findObject(objs, "PrometheusRule", "workspace-system", "testrel-workspace-alerts")
		if pr == nil {
			t.Fatal("expected PrometheusRule/testrel-workspace-alerts when prometheus.rules.enabled=true")
		}
		if pr.GetAPIVersion() != "monitoring.coreos.com/v1" {
			t.Errorf("PrometheusRule apiVersion = %q, want monitoring.coreos.com/v1", pr.GetAPIVersion())
		}
		if got := pr.GetLabels()["release"]; got != "kube-prometheus" {
			t.Errorf("PrometheusRule custom label release = %q, want kube-prometheus", got)
		}
		if got := pr.GetAnnotations()["team"]; got != "platform" {
			t.Errorf("PrometheusRule custom annotation team = %q, want platform", got)
		}
		for _, want := range []string{
			"WorkspaceCohortOversubscribed",
			"workspace_cohort_invariant_held == 0",
			"WorkspaceCohortDegraded",
			`workspace_cohort_phase{phase="Degraded"} == 1`,
			"WorkspaceNotReady",
			"workspace_ready == 0",
			"WorkspaceModularResourceNotReady",
			"workspace_modular_ready == 0",
			"WorkspaceHarborRobotExpiringSoon",
			"(workspace_registry_robot_expiry_timestamp_seconds - time()) < 86400",
			"{{ $labels.namespace }}/{{ $labels.secret }}",
			"WorkspaceHarborRotationFailures",
			"increase(workspace_registry_rotation_failures_total[15m]) > 0",
			"WorkspaceWebhookDenialSpike",
			`rate(workspace_webhook_admissions_total{result="denied"}[5m]) > 1`,
			"{{ $labels.workspace }}",
		} {
			if !strings.Contains(raw, want) {
				t.Errorf("PrometheusRule missing %q", want)
			}
		}
	})

	t.Run("tenant-policy-mig-gate-and-v024-rbac", func(t *testing.T) {
		defObjs, _ := renderChart(t, "workspace-system")
		assertUniqueResources(t, defObjs)

		dep := findObject(defObjs, "Deployment", "workspace-system", "testrel-workspace-controller-manager")
		if dep == nil {
			t.Fatal("expected controller-manager Deployment")
		}
		if got := dep.GetLabels()["workspace.scclabs.dev/dependency-version"]; got != "0.25.0" {
			t.Errorf("Deployment dependency-version = %q, want 0.25.0", got)
		}

		noWHTenant := findObject(defObjs, "ValidatingAdmissionPolicy", "", "testrel-workspace-tenant-policy")
		if noWHTenant == nil {
			t.Fatal("expected tenant-policy")
		}
		noWHRaw, _ := noWHTenant.MarshalJSON()
		if strings.Contains(string(noWHRaw), "variables.hasMIGGranted") {
			t.Error("tenant-policy must not accept variables.hasMIGGranted when webhook.enabled=false")
		}

		// webhook.enabled=true: tenant-policy gates MIG/CNI grants on nsWebhookMutated and locks max-exec-time-seconds on Pod UPDATE.
		whObjs, _ := renderChart(t, "workspace-system", "--set", "webhook.enabled=true", "--set", "certManager.enabled=true")
		whTenant := findObject(whObjs, "ValidatingAdmissionPolicy", "", "testrel-workspace-tenant-policy")
		if whTenant == nil {
			t.Fatal("expected tenant-policy with webhook enabled")
		}
		whRaw, _ := whTenant.MarshalJSON()
		whStr := string(whRaw)
		for _, want := range []string{
			"variables.hasMIGGranted",
			"variables.nsWebhookMutated",
			"workspace.scclabs.dev/webhook-mutate",
			"kueue.x-k8s.io/max-exec-time-seconds",
		} {
			if !strings.Contains(whStr, want) {
				t.Errorf("tenant-policy with webhook enabled missing %q", want)
			}
		}

		defCR := findObject(defObjs, "ClusterRole", "", "testrel-workspace-manager-role")
		if defCR == nil {
			t.Fatal("expected default manager-role")
		}
		defCRRaw, _ := defCR.MarshalJSON()
		defCRStr := string(defCRRaw)
		for _, want := range []string{`"events.k8s.io"`, `"events"`, `"limitranges"`, `"topologies"`, `"namespaceaccesses"`} {
			if !strings.Contains(defCRStr, want) {
				t.Errorf("default manager-role missing %s: %s", want, defCRStr)
			}
		}

		rpNoKueueObjs, _ := renderChart(t, "workspace-system",
			"--set", "controllers.workspace=false",
			"--set", "controllers.resourcePool=true",
			"--set", "kueue.enabled=false",
		)
		rpNoKueueCR := findObject(rpNoKueueObjs, "ClusterRole", "", "testrel-workspace-manager-role")
		if rpNoKueueCR == nil {
			t.Fatal("expected resourcePool-without-kueue manager-role")
		}
		if raw, _ := rpNoKueueCR.MarshalJSON(); strings.Contains(string(raw), `"topologies"`) {
			t.Errorf("manager-role must omit topologies when kueue.enabled=false: %s", string(raw))
		}
	})
}

// vapBindingNames returns the metadata.name of every rendered
// ValidatingAdmissionPolicyBinding.
func vapBindingNames(objs []*unstructured.Unstructured) []string {
	var names []string
	for _, u := range objs {
		if u.GetKind() == "ValidatingAdmissionPolicyBinding" {
			names = append(names, u.GetName())
		}
	}
	return names
}

func TestChartLegacyWorkspaceLabelBindingDefault(t *testing.T) {
	t.Run("default-renders-only-new-label-bindings", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system")
		assertUniqueResources(t, objs)

		names := vapBindingNames(objs)
		if len(names) == 0 {
			t.Fatal("expected tenant ValidatingAdmissionPolicyBindings")
		}
		for _, name := range names {
			if strings.Contains(name, "legacy") {
				t.Errorf("default install must not render the legacy transition binding %q", name)
			}
		}
		if !slices.Contains(names, "testrel-workspace-tenant-policy-binding") {
			t.Errorf("expected the new-label tenant-policy binding, got %v", names)
		}

		// Every binding selects the split security-policy label rather than the legacy
		// workspace.scclabs.dev/name label.
		for _, u := range objs {
			if u.GetKind() != "ValidatingAdmissionPolicyBinding" || !strings.HasSuffix(u.GetName(), "-policy-binding") {
				continue
			}
			exprs, _, _ := unstructured.NestedSlice(u.Object, "spec", "matchResources", "namespaceSelector", "matchExpressions")
			if len(exprs) == 0 {
				continue
			}
			first, _ := exprs[0].(map[string]any)
			if key, _, _ := unstructured.NestedString(first, "key"); key == "workspace.scclabs.dev/name" {
				t.Errorf("binding %q still selects the legacy workspace.scclabs.dev/name label", u.GetName())
			}
		}
	})

	t.Run("explicit-true-renders-legacy-transition-bindings", func(t *testing.T) {
		defObjs, _ := renderChart(t, "workspace-system")
		objs, _ := renderChart(t, "workspace-system",
			"--set", "admissionPolicy.legacyWorkspaceLabelBinding=true",
		)
		assertUniqueResources(t, objs)

		defNames := vapBindingNames(defObjs)
		names := vapBindingNames(objs)

		legacy := 0
		var legacyObjs []*unstructured.Unstructured
		for _, u := range objs {
			if u.GetKind() == "ValidatingAdmissionPolicyBinding" && strings.Contains(u.GetName(), "legacy") {
				legacy++
				legacyObjs = append(legacyObjs, u)
			}
		}
		if legacy == 0 {
			t.Fatalf("expected legacy transition bindings when legacyWorkspaceLabelBinding=true, got %v", names)
		}
		if len(names) != len(defNames)+legacy {
			t.Errorf("legacy bindings should add %d bindings on top of the %d default bindings, got %d", legacy, len(defNames), len(names))
		}
		for _, u := range legacyObjs {
			exprs, _, _ := unstructured.NestedSlice(u.Object, "spec", "matchResources", "namespaceSelector", "matchExpressions")
			raw, _ := u.MarshalJSON()
			if !strings.Contains(string(raw), "workspace.scclabs.dev/name") {
				t.Errorf("legacy binding %q must match the legacy workspace.scclabs.dev/name label: %s", u.GetName(), string(raw))
			}
			if len(exprs) == 0 {
				t.Errorf("legacy binding %q is missing matchExpressions", u.GetName())
			}
		}
	})
}

func TestChartHTTPRoutePolicyCELSanitization(t *testing.T) {
	// All three interpolated values are supplied through --set-json so no later --set
	// assignment can mask the value under test (helm applies --set last).
	routeArgs := func(domain, gwName, gwNS string) []string {
		return []string{
			"--set-json", `integrations.gatewayAPI.enabled=true`,
			"--set-json", "platform.config.gateway.name=" + strconv.Quote(gwName),
			"--set-json", "platform.config.gateway.namespace=" + strconv.Quote(gwNS),
			"--set-json", "platform.config.ingress.domain=" + strconv.Quote(domain),
		}
	}

	t.Run("valid-values-render-sanitized-literals", func(t *testing.T) {
		objs, raw := renderChart(t, "workspace-system", routeArgs("apps.example.com", "platform-gw", "gateway-system")...)
		assertUniqueResources(t, objs)
		if findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-httproute-policy") == nil {
			t.Fatal("expected testrel-workspace-httproute-policy")
		}
		for _, want := range []string{
			"'.' + request.namespace + '.' + 'apps.example.com'",
			"h == '*.' + request.namespace + '.' + 'apps.example.com'",
			"p.name == 'platform-gw'",
			"p.namespace == 'gateway-system'",
		} {
			if !strings.Contains(raw, want) {
				t.Errorf("httproute-policy missing sanitized expression %q", want)
			}
		}
	})

	cases := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name:    "domain-single-quote",
			args:    routeArgs("apps'.example.com", "platform-gw", "gateway-system"),
			wantErr: "single quotes",
		},
		{
			name:    "domain-double-quote",
			args:    routeArgs(`apps".example.com`, "platform-gw", "gateway-system"),
			wantErr: "double quotes",
		},
		{
			name:    "domain-backslash",
			args:    routeArgs(`apps\example.com`, "platform-gw", "gateway-system"),
			wantErr: "backslashes",
		},
		{
			name:    "domain-whitespace",
			args:    routeArgs("apps example.com", "platform-gw", "gateway-system"),
			wantErr: "whitespace",
		},
		{
			name:    "gateway-name-single-quote",
			args:    routeArgs("apps.example.com", "gw' || true", "gateway-system"),
			wantErr: "single quotes",
		},
		{
			name:    "gateway-namespace-backslash",
			args:    routeArgs("apps.example.com", "platform-gw", `gateway\ns`),
			wantErr: "backslashes",
		},
		{
			name:    "gateway-namespace-whitespace",
			args:    routeArgs("apps.example.com", "platform-gw", "gateway system"),
			wantErr: "whitespace",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out := renderChartExpectFail(t, "workspace-system", tc.args...)
			if !strings.Contains(out, tc.wantErr) {
				t.Errorf("error output missing %q, got:\n%s", tc.wantErr, out)
			}
		})
	}
}

func TestChartManagerSharding(t *testing.T) {
	t.Run("disabled-by-default", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system")
		args := managerContainerArgs(t, objs)
		for _, a := range args {
			if strings.HasPrefix(a, "--shard-id") || strings.HasPrefix(a, "--shard-count") {
				t.Errorf("sharding flags must not be rendered by default, got %q", a)
			}
		}
	})

	t.Run("enabled-passes-shard-flags", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "manager.sharding.enabled=true",
			"--set", "manager.sharding.shardID=1",
			"--set", "manager.sharding.shardCount=3",
		)
		assertUniqueResources(t, objs)
		args := managerContainerArgs(t, objs)
		if !containsArg(args, "--shard-id=1") {
			t.Errorf("expected --shard-id=1 in manager args: %v", args)
		}
		if !containsArg(args, "--shard-count=3") {
			t.Errorf("expected --shard-count=3 in manager args: %v", args)
		}
	})

	t.Run("invalid-shard-range-rejected", func(t *testing.T) {
		out := renderChartExpectFail(t, "workspace-system",
			"--set", "manager.sharding.enabled=true",
			"--set", "manager.sharding.shardID=3",
			"--set", "manager.sharding.shardCount=3",
		)
		if !strings.Contains(out, "manager.sharding") {
			t.Errorf("expected sharding validation error, got:\n%s", out)
		}
	})
}
