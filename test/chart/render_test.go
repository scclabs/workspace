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
			if err != nil || !found || len(validations) != 5 {
				t.Fatalf("expected 5 validations on platform-rb-scope-policy, got len=%d err=%v", len(validations), err)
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
		"training.scclabs.dev",
		"training-system",
		"inference.scclabs.dev",
		"inference-system",
		"inferencedeployments",
		"infer.scclabs.dev",
		"infersvc-system",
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

		// Hardening VAPs are gated on overlayNRI/devbox now that gateway.scclabs.dev/
		// protection is enforced once in tenant-policy and job-helper-policy.
		for _, name := range []string{
			"testrel-workspace-pod-hardening-policy",
			"testrel-workspace-workload-hardening-policy",
		} {
			if vap := findObject(objs, "ValidatingAdmissionPolicy", "", name); vap != nil {
				t.Fatalf("unexpected %s when overlayNRI and devbox integrations are disabled", name)
			}
		}
		for _, name := range []string{
			"testrel-workspace-tenant-policy",
			"testrel-workspace-job-helper-policy",
		} {
			vap := findObject(objs, "ValidatingAdmissionPolicy", "", name)
			if vap == nil {
				t.Fatalf("expected unconditional %s", name)
			}
			b, _ := vap.MarshalJSON()
			if strings.Contains(string(b), "gateway.scclabs.dev/") {
				t.Errorf("%s must not hardcode gateway.scclabs.dev/ when integrations.gatewayAPI.enabled=false", name)
			}
		}

		// Trusted SA prefixes default to release namespace only (webhook gets empty --trusted-sa-prefixes=).
		args := managerContainerArgs(t, objs)
		if !containsArg(args, "--trusted-sa-prefixes=") {
			t.Errorf("default ai profile must pass empty --trusted-sa-prefixes=; got %v", args)
		}

		// workspace-platform ConfigMap omits disabled integrations (zero-coupling default) and mirrors trustedControllerNamespaces & blocked certs.
		cm := findObject(objs, "ConfigMap", "workspace-system", "workspace-platform")
		if cm == nil {
			t.Fatal("expected ConfigMap/workspace-platform")
		}
		cfgYAML, _, _ := unstructured.NestedString(cm.Object, "data", "config.yaml")
		for _, want := range []string{
			"- kube-system",
			"- kueue-system",
			"- testrel-workspace-webhook-server-cert",
			"- testrel-workspace-metrics-server-cert",
		} {
			if !strings.Contains(cfgYAML, want) {
				t.Errorf("workspace-platform ConfigMap missing %q:\n%s", want, cfgYAML)
			}
		}
	})

	t.Run("opt-in-all-integrations-render-cleanly", func(t *testing.T) {
		objs, raw := renderChart(t, "workspace-system",
			"--set", "crd.enabled=false",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
			"--set", "admissionPolicy.imagePolicy.enabled=true",
			"--set", "admissionPolicy.imagePolicy.allowedRegistries={harbor.example.com/}",
			"--set", "admissionPolicy.imagePolicy.forbidLatestTag=true",
			"--set", "integrations.devbox.enabled=true",
			"--set", "integrations.training.enabled=true",
			"--set", "integrations.inference.enabled=true",
			"--set", "integrations.overlayNRI.enabled=true",
			"--set", "integrations.juicefsMask.enabled=true",
			"--set", "integrations.kubeflow.enabled=true",
			"--set", "integrations.ray.enabled=true",
			"--set", "integrations.jobset.enabled=true",
			"--set", "integrations.lws.enabled=true",
			"--set", "integrations.agents.enabled=true",
		)
		assertUniqueResources(t, objs)

		// All integration ClusterRoles rendered with release-prefixed workspace.resourceName and consistent edit/view/runner aggregation.
		expectedAggRoles := map[string]string{
			"testrel-workspace-integration-devbox-edit":          "workspace.scclabs.dev/aggregate-to-edit",
			"testrel-workspace-integration-devbox-view":          "workspace.scclabs.dev/aggregate-to-view",
			"testrel-workspace-integration-devbox-runner":        "workspace.scclabs.dev/aggregate-to-external-runner",
			"testrel-workspace-integration-training-edit":        "workspace.scclabs.dev/aggregate-to-edit",
			"testrel-workspace-integration-training-view":        "workspace.scclabs.dev/aggregate-to-view",
			"testrel-workspace-integration-training-runner":      "workspace.scclabs.dev/aggregate-to-external-runner",
			"testrel-workspace-integration-inference-edit":       "workspace.scclabs.dev/aggregate-to-edit",
			"testrel-workspace-integration-inference-view":       "workspace.scclabs.dev/aggregate-to-view",
			"testrel-workspace-integration-inference-agent-view": "workspace.scclabs.dev/aggregate-to-agent-runner",
			"testrel-workspace-integration-inference-runner":     "workspace.scclabs.dev/aggregate-to-external-runner",
			"testrel-workspace-integration-kubeflow-edit":        "workspace.scclabs.dev/aggregate-to-edit",
			"testrel-workspace-integration-kubeflow-view":        "workspace.scclabs.dev/aggregate-to-view",
			"testrel-workspace-integration-kubeflow-runner":      "workspace.scclabs.dev/aggregate-to-external-runner",
			"testrel-workspace-integration-kubeflow-catalog":     "workspace.scclabs.dev/aggregate-to-catalog-viewer",
			"testrel-workspace-integration-ray-edit":             "workspace.scclabs.dev/aggregate-to-edit",
			"testrel-workspace-integration-ray-view":             "workspace.scclabs.dev/aggregate-to-view",
			"testrel-workspace-integration-ray-runner":           "workspace.scclabs.dev/aggregate-to-external-runner",
			"testrel-workspace-integration-jobset-edit":          "workspace.scclabs.dev/aggregate-to-edit",
			"testrel-workspace-integration-jobset-view":          "workspace.scclabs.dev/aggregate-to-view",
			"testrel-workspace-integration-jobset-runner":        "workspace.scclabs.dev/aggregate-to-external-runner",
			"testrel-workspace-integration-lws-edit":             "workspace.scclabs.dev/aggregate-to-edit",
			"testrel-workspace-integration-lws-view":             "workspace.scclabs.dev/aggregate-to-view",
			"testrel-workspace-integration-lws-runner":           "workspace.scclabs.dev/aggregate-to-external-runner",
			"testrel-workspace-integration-agents-edit":          "workspace.scclabs.dev/aggregate-to-edit",
			"testrel-workspace-integration-agents-view":          "workspace.scclabs.dev/aggregate-to-view",
			"testrel-workspace-integration-agents-runner":        "workspace.scclabs.dev/aggregate-to-external-runner",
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

		// DevBox & third-party CRD VAPs are retired; Pod-level tenant-policy/image-policy/pod-hardening-policy
		// and universal kueue-workload-policy govern all workloads without CRD schema coupling.
		for _, retired := range []string{
			"testrel-workspace-devbox-policy",
			"testrel-workspace-devbox-hardening-policy",
			"testrel-workspace-devbox-image-policy",
			"testrel-workspace-crd-workload-policy",
		} {
			if findObject(objs, "ValidatingAdmissionPolicy", "", retired) != nil {
				t.Errorf("retired CRD VAP %s must not be rendered", retired)
			}
		}
		if kwVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-kueue-workload-policy"); kwVAP == nil {
			t.Error("expected universal testrel-workspace-kueue-workload-policy when kueue.enabled=true")
		} else {
			b, _ := kwVAP.MarshalJSON()
			s := string(b)
			for _, want := range []string{"kueue.x-k8s.io", "WorkloadPriorityClass", "workspace.scclabs.dev/"} {
				if !strings.Contains(s, want) {
					t.Errorf("kueue-workload-policy missing %q", want)
				}
			}
		}
		if imgVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-image-policy"); imgVAP != nil {
			b, _ := imgVAP.MarshalJSON()
			s := string(b)
			if !strings.Contains(s, "isDevBoxPod") || !strings.Contains(s, "devbox-init") {
				t.Errorf("image-policy with devbox enabled must handle DevBox Pods and devbox-init exemption: %s", s)
			}
		}
		if secVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-secret-policy"); secVAP != nil {
			b, _ := secVAP.MarshalJSON()
			s := string(b)
			for _, want := range []string{"'workspace', 'devbox'", "'workspace-jfs-mask'", "isDevBoxController"} {
				if !strings.Contains(s, want) {
					t.Errorf("secret-policy with devbox+juicefsMask missing %q", want)
				}
			}
		}
		for _, want := range []string{
			"overlay.nri.scclabs.dev/",
			"system:serviceaccount:devbox-system:",
			"training.scclabs.dev",
			"inference.scclabs.dev",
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

		// Manager args must NOT globally trust devbox-system, training-system, or inference-system (confused-deputy guard).
		args := managerContainerArgs(t, objs)
		for _, a := range args {
			if strings.HasPrefix(a, "--trusted-sa-prefixes=") {
				for _, untrusted := range []string{"devbox-system", "training-system", "inference-system"} {
					if strings.Contains(a, untrusted) {
						t.Errorf("%s must NOT be in --trusted-sa-prefixes (confused-deputy guard): %q", untrusted, a)
					}
				}
			}
			if strings.HasPrefix(a, "--enabled-integrations=") && !strings.Contains(a, "training") {
				t.Errorf("manager --enabled-integrations missing training: %q", a)
			}
			if strings.HasPrefix(a, "--enabled-integrations=") && !strings.Contains(a, "inference") {
				t.Errorf("manager --enabled-integrations missing inference: %q", a)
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
		if !parsedCfg.Integrations.DevBox || !parsedCfg.Integrations.Training || !parsedCfg.Integrations.Inference || !parsedCfg.Integrations.OverlayNRI {
			t.Errorf("expected platform integrations true, got %+v", parsedCfg.Integrations)
		}
		if len(parsedCfg.Storage.CSIConfigMasks) != 1 || parsedCfg.Storage.CSIConfigMasks[0].MountSubPath != ".config" || parsedCfg.Storage.CSIConfigMasks[0].MaskFileName != "empty" {
			t.Errorf("unexpected juicefsMask CSIConfigMasks: %+v", parsedCfg.Storage.CSIConfigMasks)
		}
		for _, want := range []string{
			"devbox: true",
			"training: true",
			"inference: true",
			"overlayNRI: true",
			"provisioner: csi.juicefs.com",
			"storageClassPrefix: shared-juice",
			"mountSubPath: .config",
			"maskFileName: empty",
			"configMapName: workspace-jfs-mask",
			"- testrel-workspace-webhook-server-cert",
			"- devbox-system",
			"- training-system",
			"- inference-system",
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

	t.Run("inference-integration-standalone-toggle", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "crd.enabled=false",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
			"--set", "integrations.inference.enabled=true",
		)
		assertUniqueResources(t, objs)

		inferResources := []string{"inferencedeployments"}
		rwVerbs := []string{"create", "delete", "get", "list", "patch", "update", "watch"}
		roVerbs := []string{"get", "list", "watch"}
		statusVerbs := []string{"get"}

		roleChecks := []struct {
			name     string
			aggLabel string
			verbs    []string
		}{
			{"testrel-workspace-integration-inference-edit", "workspace.scclabs.dev/aggregate-to-edit", rwVerbs},
			{"testrel-workspace-integration-inference-view", "workspace.scclabs.dev/aggregate-to-view", roVerbs},
			{"testrel-workspace-integration-inference-agent-view", "workspace.scclabs.dev/aggregate-to-agent-runner", roVerbs},
			{"testrel-workspace-integration-inference-runner", "workspace.scclabs.dev/aggregate-to-external-runner", rwVerbs},
		}
		for _, rc := range roleChecks {
			cr := findObject(objs, "ClusterRole", "", rc.name)
			if cr == nil {
				t.Fatalf("expected ClusterRole/%s", rc.name)
			}
			if got := cr.GetLabels()[rc.aggLabel]; got != "true" {
				t.Errorf("ClusterRole/%s missing %s=true, got %q", rc.name, rc.aggLabel, got)
			}
			for _, res := range inferResources {
				if got := roleVerbsForResource(t, cr, "inference.scclabs.dev", res); !slices.Equal(got, rc.verbs) {
					t.Errorf("ClusterRole/%s inference.scclabs.dev/%s verbs = %v, want %v", rc.name, res, got, rc.verbs)
				}
				if got := roleVerbsForResource(t, cr, "inference.scclabs.dev", res+"/status"); !slices.Equal(got, statusVerbs) {
					t.Errorf("ClusterRole/%s inference.scclabs.dev/%s/status verbs = %v, want %v", rc.name, res, got, statusVerbs)
				}
			}
		}

		// Confused-deputy guard: inference-system must NEVER enter --trusted-sa-prefixes,
		// while --enabled-integrations includes inference.
		args := managerContainerArgs(t, objs)
		if !containsArg(args, "--trusted-sa-prefixes=") {
			t.Errorf("inference-only render must keep --trusted-sa-prefixes= empty; got %v", args)
		}
		if !containsArg(args, "--enabled-integrations=inference") {
			t.Errorf("inference-only render must pass --enabled-integrations=inference; got %v", args)
		}

		// workspace-platform ConfigMap enables integrations.inference and adds inference-system to trustedControllerNamespaces.
		cm := findObject(objs, "ConfigMap", "workspace-system", "workspace-platform")
		if cm == nil {
			t.Fatal("expected workspace-platform ConfigMap")
		}
		cfgYAML, _, _ := unstructured.NestedString(cm.Object, "data", "config.yaml")
		parsedCfg, err := platform.ParseStrict([]byte(cfgYAML))
		if err != nil {
			t.Fatalf("rendered workspace-platform ConfigMap failed ParseStrict: %v\n%s", err, cfgYAML)
		}
		if !parsedCfg.Integrations.Inference {
			t.Errorf("expected parsedCfg.Integrations.Inference=true, got %+v", parsedCfg.Integrations)
		}
		if !slices.Contains(parsedCfg.Security.TrustedControllerNamespaces, "inference-system") {
			t.Errorf("expected inference-system in trustedControllerNamespaces, got %v", parsedCfg.Security.TrustedControllerNamespaces)
		}

		// tenant-policy includes inference-system in trustedControllerNamespaces (isSystemController),
		// locks inference.scclabs.dev/* metadata, allows CPU-only EPP Pods in Strict mode,
		// and does NOT exempt inference-system from not-trusted-controller.
		tenantVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-tenant-policy")
		if tenantVAP == nil {
			t.Fatal("expected tenant-policy")
		}
		ts := vapExpressionsText(tenantVAP)
		for _, want := range []string{"'inference-system'", "isInferenceEPPPod", "inference.scclabs.dev/"} {
			if !strings.Contains(ts, want) {
				t.Errorf("tenant-policy missing %q", want)
			}
		}
		if strings.Contains(ts, "system:serviceaccount:inference-system:") {
			t.Errorf("tenant-policy must NOT exempt system:serviceaccount:inference-system: as a trusted SA prefix")
		}

		// platform-rb-scope-policy allows InferenceDeployment-owned namespace-local EPP RoleBindings.
		rbScope := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-platform-rb-scope-policy")
		if rbScope == nil {
			t.Fatal("expected platform-rb-scope-policy")
		}
		rbs := vapExpressionsText(rbScope)
		for _, want := range []string{"not-inference-epp-rolebinding", "InferenceDeployment", "inference.scclabs.dev/"} {
			if !strings.Contains(rbs, want) {
				t.Errorf("platform-rb-scope-policy missing %q", want)
			}
		}
	})

	t.Run("custom-csiConfigMasks-enables-pvc-storageclass-rbac-and-secret-policy", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "controllers.workspace=false",
			"--set", "controllers.quota=false",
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
		if got := roleVerbsForResource(t, cr, "apps", "daemonsets"); !slices.Equal(got, []string{"get", "list", "watch"}) {
			t.Errorf("expected webhook apps/daemonsets read verbs [get list watch], got %v", got)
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

	// 2. platform-rb-scope-policy enforces granted-by-tier=platform, symmetric accountsNS subjects, and protects platform/Tier 0 bindings.
	rbScope := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-platform-rb-scope-policy")
	if rbScope == nil {
		t.Fatal("expected testrel-workspace-platform-rb-scope-policy")
	}
	rbRaw, _ := rbScope.MarshalJSON()
	rbStr := string(rbRaw)
	for _, want := range []string{
		"workspace.scclabs.dev/access-enabled",
		"workspace.scclabs.dev/access-frozen",
		"workspace.scclabs.dev/frozen-role-ref",
		"s.kind in ['User', 'Group']",
		"!s.name.startsWith('system:')",
		"!s.name.startsWith('kubeadm:')",
		"!(object.metadata.name in ['workspace-platform-managers', 'ws-agent-view', 'ws-agent-runner'])",
		"!(oldObject.metadata.name in ['workspace-platform-managers', 'ws-agent-view', 'ws-agent-runner'])",
		"object.metadata.labels[?'app.kubernetes.io/managed-by'].orValue('') == 'workspace'",
		"workspace.scclabs.dev/granted-by-tier",
	} {
		if !strings.Contains(rbStr, want) {
			t.Errorf("platform-rb-scope-policy missing %q", want)
		}
	}

	// 3. adopt-scope-policy blocks spec.adoptExistingNamespace, billing, deletionProtection, and templateRef.
	adoptScope := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-adopt-scope-policy")
	if adoptScope == nil {
		t.Fatal("expected testrel-workspace-adopt-scope-policy")
	}
	adoptRaw, _ := adoptScope.MarshalJSON()
	adoptStr := string(adoptRaw)
	for _, want := range []string{
		"object.spec.adoptExistingNamespace",
		// S3: Tier 1 may not tamper with deletion protection or template presets.
		"oldObject.spec.deletionProtection == true",
		"object.spec.deletionProtection == true",
		"object.spec.templateRef.name == oldObject.spec.templateRef.name",
		"object.spec.templateRef.?syncPolicy.orValue('Once') == oldObject.spec.templateRef.?syncPolicy.orValue('Once')",
	} {
		if !strings.Contains(adoptStr, want) {
			t.Errorf("adopt-scope-policy missing %q", want)
		}
	}
	if !strings.Contains(adoptStr, "Workspace spec.deletionProtection") ||
		!strings.Contains(adoptStr, "Workspace spec.templateRef") {
		t.Errorf("adopt-scope-policy missing deletionProtection/templateRef denial messages: %s", adoptStr)
	}

	// 4. modular-scope-policy was removed along with standalone Namespace* CRDs.
	if modScope := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-modular-scope-policy"); modScope != nil {
		t.Fatal("unexpected testrel-workspace-modular-scope-policy after CRD consolidation")
	}

	// 5. tenant-policy & job-helper-policy protect gateway.scclabs.dev/, lock trusted-workload UPDATEs, and use explicit trustedControllerNamespaces allowlist.
	tenantVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-tenant-policy")
	if tenantVAP == nil {
		t.Fatal("expected tenant-policy")
	}
	tenantRaw, _ := tenantVAP.MarshalJSON()
	tenantStr := string(tenantRaw)
	for _, want := range []string{
		"isProtectedPod",
		"['kube-system', 'kueue-system'].exists(ns",
		"workspace.scclabs.dev/queue-managed",
		"hasBlockedSecretRef",
		"ROCR_VISIBLE_DEVICES",
		"ASCEND_RT_VISIBLE_DEVICES",
	} {
		if !strings.Contains(tenantStr, want) {
			t.Errorf("tenant-policy missing %q", want)
		}
	}
	tenantBinding := findObject(objs, "ValidatingAdmissionPolicyBinding", "", "testrel-workspace-tenant-policy-binding")
	if tenantBinding == nil {
		t.Fatal("expected tenant-policy-binding")
	}
	if tbRaw, _ := tenantBinding.MarshalJSON(); strings.Contains(string(tbRaw), "workspace.scclabs.dev/build-for") {
		t.Error("default tenant-policy-binding must not hardcode workspace.scclabs.dev/build-for")
	}

	helperVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-job-helper-policy")
	if helperVAP == nil {
		t.Fatal("expected job-helper-policy")
	}
	helperRaw, _ := helperVAP.MarshalJSON()
	helperStr := string(helperRaw)
	for _, want := range []string{
		"isProtectedWorkload",
		"variables.podTemplate == variables.oldPodTemplate",
		"object.spec == oldObject.spec",
		`"cronjobs"`,
		"jobTemplateMeta",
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

	// 7. secret-policy defaults to zero-coupling ("workspace" only, no hardcoded sibling project secrets).
	secVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-secret-policy")
	if secVAP == nil {
		t.Fatal("expected secret-policy")
	}
	secRaw, _ := secVAP.MarshalJSON()
	secStr := string(secRaw)
	if !strings.Contains(secStr, "in ['workspace']") {
		t.Errorf("default secret-policy should guard ['workspace'] managed-by, got %s", secStr)
	}
	for _, forbid := range []string{"imgbuild", "observability"} {
		if strings.Contains(secStr, forbid) {
			t.Errorf("default secret-policy must not hardcode sibling project %q", forbid)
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
			"--metrics-cardinality=compact",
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
			"--metrics-cardinality=compact",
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
	t.Run("kueue-and-resourcepool-disabled-defaults", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "kueue.enabled=false",
			"--set", "resourcePool.enabled=false",
		)
		assertUniqueResources(t, objs)

		args := managerContainerArgs(t, objs)
		for _, want := range []string{
			"--enable-kueue=false",
			"--enable-resourcepool-controller=false",
			"--accounts-namespace=workspace-accounts",
			"--managers-namespace=workspace-managers",
		} {
			if !containsArg(args, want) {
				t.Errorf("kueue/resourcePool disabled missing manager arg %q; got %v", want, args)
			}
		}

		if findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-devbox-policy") != nil {
			t.Error("default install must not render devbox-policy")
		}
		if findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-devbox-hardening-policy") != nil {
			t.Error("default install must not render devbox-hardening-policy")
		}
		if findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-workload-queue-policy") != nil {
			t.Error("kueue.enabled=false must not render workload-queue-policy")
		}
		if podHardening := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-pod-hardening-policy"); podHardening != nil {
			t.Error("default install with overlayNRI=false and devbox=false must not render pod-hardening-policy")
		}
		if secVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-secret-policy"); secVAP == nil {
			t.Error("must render secret-policy")
		} else {
			raw, _ := secVAP.MarshalJSON()
			s := string(raw)
			if !strings.Contains(s, "'workspace'") || strings.Contains(s, "'devbox'") {
				t.Errorf("secret-policy should guard only 'workspace' managed-by, got %s", s)
			}
		}

		cm := findObject(objs, "ConfigMap", "workspace-system", "workspace-platform")
		if cm == nil {
			t.Fatal("must render ConfigMap/workspace-platform")
		}

		tenantVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-tenant-policy")
		if tenantVAP == nil {
			t.Fatal("must render tenant-policy")
		}
		tenantRaw, _ := tenantVAP.MarshalJSON()
		tenantStr := string(tenantRaw)
		for _, forbidden := range []string{"kueue.x-k8s.io/queue-name", "devbox-system", "kubeport-system", "devbox.scclabs.dev/workload-role"} {
			if strings.Contains(tenantStr, forbidden) {
				t.Errorf("kueue.enabled=false tenant-policy must not contain %q", forbidden)
			}
		}
		for _, required := range []string{
			"system:serviceaccount:workspace-accounts:",
			"system:serviceaccount:workspace-managers:",
			"workspace.scclabs.dev/workload-role",
			"!has(request.subResource) || request.subResource != 'resize'",
		} {
			if !strings.Contains(tenantStr, required) {
				t.Errorf("tenant-policy missing %q", required)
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
				t.Fatalf("expected ClusterRole/%s", roleName)
			}
			crRaw, _ := cr.MarshalJSON()
			for _, forbidden := range []string{"devbox.scclabs.dev", "agents.x-k8s.io", "kueue.x-k8s.io"} {
				if strings.Contains(string(crRaw), forbidden) {
					t.Errorf("ClusterRole/%s must not include %q", roleName, forbidden)
				}
			}
		}
	})

	t.Run("webhook-explicit-empty-trusted-prefixes", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "kueue.enabled=false",
			"--set", "resourcePool.enabled=false",
			"--set", "webhook.enabled=true",
			"--set", "webhook.caBundle=dGVzdA==",
		)
		assertUniqueResources(t, objs)
		args := managerContainerArgs(t, objs)
		if !containsArg(args, "--trusted-sa-prefixes=") {
			t.Errorf("webhook must pass explicit empty --trusted-sa-prefixes=; got %v", args)
		}
	})

	t.Run("kueue-enabled-custom-identity-namespaces", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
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
			if s := string(raw); strings.Contains(s, "pods/exec") || strings.Contains(s, "pods/attach") || strings.Contains(s, "pods/portforward") {
				t.Errorf("default project-member-edit must not grant pods/exec, pods/attach, or pods/portforward (SEC-15), got %s", s)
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

	t.Run("hardening-canary-actions", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			flag string
		}{
			{name: "hardeningPolicyActions", flag: "admissionPolicy.hardeningPolicyActions={Warn,Audit}"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				objs, _ := renderChart(t, "workspace-system",
					"--set", tc.flag,
					"--set", "integrations.devbox.enabled=true",
					"--set", "integrations.overlayNRI.enabled=true",
					"--set", "rbac.externalAccessRoles.allowSecrets=true",
					"--set", "rbac.allowMemberPodExec=false",
				)
				assertUniqueResources(t, objs)

				for _, bindingName := range []string{
					"testrel-workspace-pod-hardening-policy-binding",
					"testrel-workspace-workload-hardening-policy-binding",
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
					"testrel-workspace-kueue-workload-policy-binding",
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
				if strings.Contains(editStr, "pods/exec") || strings.Contains(editStr, "pods/attach") || strings.Contains(editStr, "pods/portforward") {
					t.Error("allowMemberPodExec=false must omit pods/exec, pods/attach, and pods/portforward from project-member-edit (SEC-15)")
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
				t.Fatalf("unexpected accounts-cleaner Role rendered when workspace controller is disabled: %s", u.GetName())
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
		if !strings.Contains(crStr, `"networkpolicies"`) {
			t.Errorf("expected networkpolicies in minimal network manager-role")
		}
		if !strings.Contains(crStr, `"workspaces"`) || !strings.Contains(crStr, `"workspaces/status"`) {
			t.Errorf("expected workspaces + workspaces/status in modular network manager-role (WorkspaceReconciler runs network stage): %s", crStr)
		}
		for _, forbid := range []string{`"ciliumnetworkpolicies"`, `"multi-networkpolicies"`, `"secrets"`, `"serviceaccounts"`, `"serviceaccounts/token"`, `"resourcequotas"`, `"kueue.x-k8s.io"`, `"nodes"`, `"namespacequeues"`, `"namespacenetworks"`, `"volumeattachments"`} {
			if strings.Contains(crStr, forbid) {
				t.Errorf("minimal network manager-role must not contain %s: %s", forbid, crStr)
			}
		}
	})

	t.Run("modular-resourcepool-kueue-reads-workspaces", func(t *testing.T) {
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
		if !strings.Contains(crStr, `"workspaces"`) {
			t.Errorf("resourcepool+kueue without workspace controller must keep workspaces read access: %s", crStr)
		}
		if strings.Contains(crStr, `"namespacequeues"`) {
			t.Errorf("resourcepool+kueue must not reference removed namespacequeues: %s", crStr)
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
		if !strings.Contains(crStr, `"workspaces"`) || !strings.Contains(crStr, `"clusterqueues"`) {
			t.Errorf("expected workspaces (read-only) and clusterqueues in queue+resourcepool manager-role: %s", crStr)
		}
		if got := roleVerbsForResource(t, cr, "", "secrets"); !slices.Equal(got, []string{"get"}) {
			t.Errorf("queue+webhook without workspace must grant single-object [get] on secrets (SEC-15), got %v", got)
		}
		if got := roleVerbsForResource(t, cr, "", "resourcequotas"); !slices.Equal(got, []string{"get", "list", "watch"}) {
			t.Errorf("queue+webhook without workspace/quota must grant read-only [get list watch] on resourcequotas, got %v", got)
		}
		// Without juicefsMask or csiConfigMasks, queue+webhook omits PVC RBAC, while StorageClasses remain readable for webhooks.
		if got := roleVerbsForResource(t, cr, "", "persistentvolumeclaims"); len(got) != 0 {
			t.Errorf("queue+webhook without CSI masks must omit persistentvolumeclaims RBAC, got %v", got)
		}
		if got := roleVerbsForResource(t, cr, "storage.k8s.io", "storageclasses"); !slices.Equal(got, []string{"get", "list", "watch"}) {
			t.Errorf("queue+webhook must grant read-only storageclasses RBAC, got %v", got)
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

	t.Run("platform-client-roles-and-legacy-binding-toggle", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "admissionPolicy.legacyWorkspaceLabelBinding=false",
		)
		assertUniqueResources(t, objs)

		if findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-namespace-label-guard") == nil {
			t.Error("expected namespace-label-guard ValidatingAdmissionPolicy")
		}

		pc := findObject(objs, "ClusterRole", "", "workspace-platform-client")
		if pc == nil {
			t.Fatal("expected workspace-platform-client ClusterRole")
		}
		pcRaw, _ := pc.MarshalJSON()
		pcStr := string(pcRaw)
		for _, want := range []string{`"workspaces"`, `"resourcepools"`, `"instancetypes"`, `"workspacetemplates"`} {
			if !strings.Contains(pcStr, want) {
				t.Errorf("expected %s in workspace-platform-client", want)
			}
		}
		for _, forbid := range []string{`"namespacenetworks"`, `"namespacequotas"`, `"namespacequeues"`, `"namespaceaccesses"`, `"namespacestorages"`} {
			if strings.Contains(pcStr, forbid) {
				t.Errorf("workspace-platform-client must not reference removed CRD %s", forbid)
			}
		}

		for _, u := range objs {
			if u.GetKind() == "ValidatingAdmissionPolicyBinding" && strings.Contains(u.GetName(), "legacy") {
				t.Errorf("unexpected legacy VAP binding when legacyWorkspaceLabelBinding=false: %s", u.GetName())
			}
		}
	})

	t.Run("roce-multinetworkpolicy-rbac-and-cni-status-sa-allowlist", func(t *testing.T) {
		objs, raw := renderChart(t, "workspace-system",
			"--set", "integrations.multus.enabled=true",
			"--set", "admissionPolicy.cniStatusServiceAccounts={system:serviceaccount:spiderpool:custom-multus}",
		)
		assertUniqueResources(t, objs)

		mgrRole := findObject(objs, "ClusterRole", "", "testrel-workspace-manager-role")
		if mgrRole == nil {
			t.Fatal("expected manager ClusterRole")
		}
		mgrRaw, _ := mgrRole.MarshalJSON()
		if !strings.Contains(string(mgrRaw), `"multi-networkpolicies"`) {
			t.Errorf("expected multi-networkpolicies RBAC when integrations.multus.enabled=true: %s", string(mgrRaw))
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
			t.Errorf("expected single-object secrets [get] for queue+webhook without workspace (SEC-15), got %v", got)
		}
		if got := roleVerbsForResource(t, qWHRole, "", "resourcequotas"); !slices.Equal(got, []string{"get", "list", "watch"}) {
			t.Errorf("expected read-only resourcequotas [get list watch] for queue+webhook without workspace/quota, got %v", got)
		}
	})

	t.Run("image-policy-defaults-enabled-and-misconfig", func(t *testing.T) {
		// Tag hygiene is the one image-policy control that needs no site-specific
		// configuration, so it is enforced by a default install; the registry
		// allowlist stays empty because it can only be filled per site.
		assertTagHygiene := func(t *testing.T, objs []*unstructured.Unstructured, name string) {
			t.Helper()
			vap := findObject(objs, "ValidatingAdmissionPolicy", "", name)
			if vap == nil {
				t.Fatalf("expected ValidatingAdmissionPolicy/%s", name)
			}
			raw, _ := vap.MarshalJSON()
			body := string(raw)
			for _, want := range []string{":latest", `^.+@sha256:[0-9a-f]{64}$`} {
				if !strings.Contains(body, want) {
					t.Errorf("%s missing tag-hygiene fragment %q", name, want)
				}
			}
			// The registry rule is rendered only when the allowlist is non-empty; an
			// empty list would turn its prefix match into a deny-every-image rule, so
			// assert both the message and the rendered expression. `p.endsWith('/')`
			// is the boundary rule that all three image policies share (the Pod and
			// workload policies match `img`, the DevBox policy `variables.image`), and
			// it is the expression, not the message, that decides whether the rule
			// denies — cheap substring probes on `].exists(p,` or `startsWith(p)` both
			// match unrelated text (a trusted-service-account variable).
			if strings.Contains(body, "allowed registry prefix") {
				t.Errorf("%s must not restrict registries by default: allowedRegistries is site-specific", name)
			}
			if strings.Contains(body, "p.endsWith('/')") {
				t.Errorf("%s must not render the registry allowlist validation: allowedRegistries is empty by default", name)
			}
		}

		defObjs, _ := renderChart(t, "workspace-system")
		assertTagHygiene(t, defObjs, "testrel-workspace-image-policy")
		assertTagHygiene(t, defObjs, "testrel-workspace-workload-image-policy")
		if findObject(defObjs, "ValidatingAdmissionPolicy", "", "testrel-workspace-devbox-image-policy") != nil {
			t.Error("retired testrel-workspace-devbox-image-policy must not render")
		}

		// With integrations.devbox.enabled=true, Pod-level image-policy enforces tag hygiene on DevBox Pods directly.
		devboxObjs, _ := renderChart(t, "workspace-system", "--set", "integrations.devbox.enabled=true")
		assertTagHygiene(t, devboxObjs, "testrel-workspace-image-policy")
		if findObject(devboxObjs, "ValidatingAdmissionPolicy", "", "testrel-workspace-devbox-image-policy") != nil {
			t.Error("retired testrel-workspace-devbox-image-policy must not render even with devbox enabled")
		}

		// Escape hatch: an explicit false restores the pre-flip behavior.
		offObjs, _ := renderChart(t, "workspace-system", "--set", "admissionPolicy.imagePolicy.enabled=false")
		for _, name := range []string{
			"testrel-workspace-image-policy",
			"testrel-workspace-workload-image-policy",
		} {
			if findObject(offObjs, "ValidatingAdmissionPolicy", "", name) != nil {
				t.Errorf("%s must not render when admissionPolicy.imagePolicy.enabled=false", name)
			}
		}

		// Enabled with integrations.devbox.enabled=true: Pod image-policy + core workload-image-policy render.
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

		// Misconfiguration: enabled=true with an empty allowedRegistries and
		// forbidLatestTag turned off would enforce nothing, so the render must fail.
		renderChartExpectFail(t, "workspace-system",
			"--set", "admissionPolicy.imagePolicy.enabled=true",
			"--set", "admissionPolicy.imagePolicy.forbidLatestTag=false")

		// Null-safety: an explicitly null tag-hygiene switch reads as off, and with an
		// empty allowlist too that is the same "enforces nothing" configuration.
		renderChartExpectFail(t, "workspace-system",
			"--set", "admissionPolicy.imagePolicy.forbidLatestTag=null")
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
			"WorkspaceWebhookDenialSpike",
			`sum by (webhook, reason) (rate(workspace_webhook_admissions_total{result="denied"}[5m])) > 1`,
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
		if got := dep.GetLabels()["workspace.scclabs.dev/dependency-version"]; got != "0.29.0" {
			t.Errorf("Deployment dependency-version = %q, want 0.29.0", got)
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
		for _, want := range []string{`"events.k8s.io"`, `"events"`, `"limitranges"`, `"topologies"`, `"workspaces"`} {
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

	t.Run("enabled-renders-parallel-statefulset-with-pod-index", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "manager.sharding.enabled=true",
			"--set", "manager.sharding.shardCount=3",
		)
		assertUniqueResources(t, objs)
		sts := findObject(objs, "StatefulSet", "workspace-system", "testrel-workspace-controller-manager")
		if sts == nil {
			t.Fatal("expected StatefulSet when manager.sharding.enabled=true and shardCount > 1")
		}
		if findObject(objs, "Deployment", "workspace-system", "testrel-workspace-controller-manager") != nil {
			t.Error("must not render Deployment alongside sharded StatefulSet")
		}
		if findObject(objs, "Service", "workspace-system", "testrel-workspace-controller-manager-headless") == nil {
			t.Error("expected headless Service for sharded StatefulSet")
		}
		replicasVal, found, _ := unstructured.NestedFieldNoCopy(sts.Object, "spec", "replicas")
		if !found || (replicasVal != int64(3) && replicasVal != float64(3)) {
			t.Errorf("StatefulSet replicas = %v (%T), want 3", replicasVal, replicasVal)
		}
		podMgmt, _, _ := unstructured.NestedString(sts.Object, "spec", "podManagementPolicy")
		if podMgmt != "Parallel" {
			t.Errorf("StatefulSet podManagementPolicy = %q, want Parallel", podMgmt)
		}
		stsRaw, _ := sts.MarshalJSON()
		stsStr := string(stsRaw)
		for _, want := range []string{
			`"POD_INDEX"`,
			`metadata.labels['apps.kubernetes.io/pod-index']`,
			`"--shard-id=$(POD_INDEX)"`,
			`"--shard-count=3"`,
		} {
			if !strings.Contains(stsStr, want) {
				t.Errorf("sharded StatefulSet missing %s", want)
			}
		}
	})

	t.Run("invalid-shard-range-rejected", func(t *testing.T) {
		for _, tc := range [][]string{
			{"--set", "manager.sharding.enabled=true", "--set", "manager.sharding.shardID=3", "--set", "manager.sharding.shardCount=3"},
			{"--set", "manager.sharding.enabled=true", "--set", "manager.sharding.shardCount=65"},
		} {
			out := renderChartExpectFail(t, "workspace-system", tc...)
			if !strings.Contains(out, "manager.sharding") {
				t.Errorf("expected sharding validation error for %v, got:\n%s", tc, out)
			}
		}
	})
}

// vapExpressionsText concatenates unescaped CEL expressions from matchConditions,
// variables, and validations of a ValidatingAdmissionPolicy for substring assertions.
func vapExpressionsText(vap *unstructured.Unstructured) string {
	var b strings.Builder
	for _, field := range []string{"matchConditions", "variables", "validations"} {
		items, _, _ := unstructured.NestedSlice(vap.Object, "spec", field)
		for _, item := range items {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if name, ok := m["name"].(string); ok {
				b.WriteString(name)
				b.WriteByte('\n')
			}
			if expr, ok := m["expression"].(string); ok {
				b.WriteString(expr)
				b.WriteByte('\n')
			}
		}
	}
	return b.String()
}

func TestChartZeroCouplingAndEcosystemPreset(t *testing.T) {
	t.Run("default-render-zero-sibling-or-third-party-coupling", func(t *testing.T) {
		objs, raw := renderChart(t, "workspace-system", "--set", "crd.enabled=false")
		assertUniqueResources(t, objs)
		lower := strings.ToLower(raw)
		for _, forbid := range []string{
			"imgbuild",
			"observability",
			"obs.scclabs.dev",
			"devbox",
			"infersvc",
			"infer.scclabs.dev",
			"inference.scclabs.dev",
			"inference-system",
			"inferencedeployments",
			"spiderpool",
			"ipam.spidernet.io",
			"kubeflow",
			"ray.io",
			"jobset",
			"leaderworkerset",
			"ciliumnetworkpolicies",
			"multi-networkpolicies",
			"workspace.scclabs.dev/build-for",
			"gateway.scclabs.dev/",
		} {
			if strings.Contains(lower, forbid) {
				t.Errorf("default render leaked sibling/third-party string %q", forbid)
			}
		}
	})

	t.Run("scclabs-ecosystem-preset-renders-cleanly", func(t *testing.T) {
		presetPath := filepath.Join("..", "..", "charts", "workspace", "presets", "scclabs-ecosystem-values.yaml")
		objs, raw := renderChart(t, "workspace-system",
			"-f", presetPath,
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
		)
		assertUniqueResources(t, objs)
		for _, want := range []string{
			"'imgbuild'",
			"'observability'",
			"'imgbuild-registry-pull'",
			"'observability-credentials'",
			"'observability-grafana-login'",
			"system:serviceaccount:spiderpool:spiderpool-agent",
			"ipam.spidernet.io/ip",
			"'-build'",
			"inference.scclabs.dev",
			"inferencedeployments",
			"inference-system",
			"training-system",
			"training.scclabs.dev",
			"imgbuild.scclabs.dev",
			"obs.scclabs.dev",
			"voltrash.scclabs.dev",
			"datadock.scclabs.dev",
			"modeldock.scclabs.dev",
		} {
			if !strings.Contains(raw, want) {
				t.Errorf("ecosystem preset render missing %q", want)
			}
		}
		// Verify thin-operator sibling aggregated ClusterRoles are rendered via rbac.extraAggregatedRoles
		// and deprecated integrations.training-generated roles are NOT duplicated.
		for _, wantRole := range []string{
			"testrel-workspace-extra-training-edit",
			"testrel-workspace-extra-training-view",
			"testrel-workspace-extra-training-runner",
			"testrel-workspace-extra-training-agent-view",
			"testrel-workspace-extra-imgbuild-edit",
			"testrel-workspace-extra-imgbuild-view",
			"testrel-workspace-extra-observability-edit",
			"testrel-workspace-extra-observability-view",
			"testrel-workspace-extra-voltrash-edit",
			"testrel-workspace-extra-voltrash-view",
			"testrel-workspace-extra-datadock-edit",
			"testrel-workspace-extra-datadock-view",
			"testrel-workspace-extra-datadock-catalog",
			"testrel-workspace-extra-modeldock-view",
			"testrel-workspace-extra-modeldock-catalog",
		} {
			if findObject(objs, "ClusterRole", "", wantRole) == nil {
				t.Errorf("ecosystem preset missing expected extra aggregated ClusterRole %q", wantRole)
			}
		}
		if findObject(objs, "ClusterRole", "", "testrel-workspace-integration-training-edit") != nil {
			t.Error("ecosystem preset should use rbac.extraAggregatedRoles for training rather than deprecated integrations.training")
		}
		if strings.Contains(raw, "metricsviews") {
			t.Error("ecosystem preset must never grant observability metricsviews to tenant roles")
		}
		for _, a := range managerContainerArgs(t, objs) {
			if strings.HasPrefix(a, "--trusted-sa-prefixes=") {
				for _, forbidNS := range []string{"inference-system", "training-system", "devbox-system"} {
					if strings.Contains(a, forbidNS) {
						t.Errorf("ecosystem preset must NOT add %s to --trusted-sa-prefixes: %q", forbidNS, a)
					}
				}
			}
		}

		// Verify NOTES.txt emits zero deprecation warnings for the updated ecosystem preset
		// and emits a deprecation warning when legacy integrations.training.enabled=true is set.
		chartDir := filepath.Join("..", "..", "charts", "workspace")
		renderNotes := func(extraArgs ...string) string {
			t.Helper()
			args := append([]string{"install", "testrel", chartDir, "--namespace", "workspace-system", "--dry-run=client"}, extraArgs...)
			cmd := exec.Command("helm", args...)
			cmd.Env = append(cmd.Environ(), "KUBECONFIG=/dev/null")
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("helm %v failed: %v\n%s", args, err, string(out))
			}
			_, notes, found := strings.Cut(string(out), "\nNOTES:\n")
			if !found {
				t.Fatalf("helm %v output missing NOTES section:\n%s", args, string(out))
			}
			return notes
		}

		notesPreset := renderNotes(
			"-f", presetPath,
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
		)
		if strings.Contains(notesPreset, "DEPRECATION WARNINGS") {
			t.Errorf("ecosystem preset NOTES.txt should not emit deprecation warnings:\n%s", notesPreset)
		}

		notesDeprecated := renderNotes("--set", "integrations.training.enabled=true")
		if !strings.Contains(notesDeprecated, "integrations.training.enabled is deprecated") {
			t.Errorf("expected integrations.training.enabled deprecation warning in NOTES.txt:\n%s", notesDeprecated)
		}
	})
}

func TestChartHardenedVAPAndAdmissionSecurity(t *testing.T) {
	t.Run("s2-s3-s5-s7-s11-s12-b1-invariants", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
			"--set", "integrations.kubeflow.enabled=true",
			"--set", "integrations.lws.enabled=true",
			"--set", "integrations.devbox.enabled=true",
			"--set", "integrations.training.enabled=true",
			"--set", "integrations.inference.enabled=true",
			"--set", "integrations.overlayNRI.enabled=true",
			"--set", "admissionPolicy.imagePolicy.enabled=true",
			"--set", "admissionPolicy.imagePolicy.allowedRegistries={harbor.corp}",
			"--set", "admissionPolicy.imagePolicy.forbidLatestTag=true",
			"--set", "admissionPolicy.reservedSecretNames={custom-secret}",
			"--set", "platform.config.instanceTypes.rdma.resources.custom\\.rdma/dev=1",
		)
		assertUniqueResources(t, objs)

		// S2 & S3 & S12 on tenant-policy (inspect unescaped validation expressions and variables).
		tenantVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-tenant-policy")
		if tenantVAP == nil {
			t.Fatal("expected tenant-policy")
		}
		ts := vapExpressionsText(tenantVAP)
		for _, want := range []string{
			"workspace.scclabs.dev/queue-managed",
			"hasBlockedSecretRef",
			"'custom-secret'",
			"'workspace-platform'",
			"-webhook-server-cert",
			"-metrics-server-cert",
			"ec.ports.exists(p, has(p.hostPort) && p.hostPort != 0)",
			"custom.rdma/dev",
			"e.value == 'void'",
		} {
			if !strings.Contains(ts, want) {
				t.Errorf("tenant-policy missing %q", want)
			}
		}

		// S5: workspace-deletion-guard removes generic-garbage-collector exemption; adopt-scope-policy guards ownerReferences.
		delGuard := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-workspace-deletion-guard")
		if delGuard == nil {
			t.Fatal("expected workspace-deletion-guard")
		}
		if db, _ := delGuard.MarshalJSON(); strings.Contains(string(db), "generic-garbage-collector") {
			t.Error("workspace-deletion-guard must not exempt generic-garbage-collector (S5)")
		}
		adoptVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-adopt-scope-policy")
		if adoptVAP == nil {
			t.Fatal("expected adopt-scope-policy")
		}
		if ab, _ := adoptVAP.MarshalJSON(); !strings.Contains(string(ab), "ownerReferences") {
			t.Error("adopt-scope-policy must forbid non-cluster-admin ownerReferences mutation (S5)")
		}

		// S11: platform-rb-scope-policy symmetric accountsNS scope and granted-by-tier=platform.
		rbScope := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-platform-rb-scope-policy")
		if rbScope == nil {
			t.Fatal("expected platform-rb-scope-policy")
		}
		rbb, _ := rbScope.MarshalJSON()
		rbs := string(rbb)
		if strings.Contains(rbs, "workspace.scclabs.dev/managed-by") {
			t.Error("platform-rb-scope-policy must not reference dead label workspace.scclabs.dev/managed-by")
		}
		if strings.Contains(rbs, "s.namespace == 'workspace-managers'") {
			t.Error("platform-rb-scope-policy must not allow binding workspace-managers SAs on CREATE (S11)")
		}
		if !strings.Contains(rbs, "workspace.scclabs.dev/granted-by-tier") {
			t.Error("platform-rb-scope-policy must require workspace.scclabs.dev/granted-by-tier=platform")
		}

		// Universal kueue-workload-policy covers all Kueue frameworks (including Kubeflow) without per-CRD schema lists.
		kwp := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-kueue-workload-policy")
		if kwp == nil {
			t.Fatal("expected kueue-workload-policy")
		}
		kwpb, _ := kwp.MarshalJSON()
		kwps := string(kwpb)
		for _, want := range []string{
			"ws-spot",
			"WorkloadPriorityClass",
			"workspace.scclabs.dev/",
		} {
			if !strings.Contains(kwps, want) {
				t.Errorf("kueue-workload-policy missing universal check %q", want)
			}
		}

		// S12: workload-hardening-policy includes cronjobs.
		whp := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-workload-hardening-policy")
		if whp == nil {
			t.Fatal("expected workload-hardening-policy")
		}
		if whpb, _ := whp.MarshalJSON(); !strings.Contains(string(whpb), `"cronjobs"`) {
			t.Error("workload-hardening-policy must include cronjobs")
		}

		// S12: image-policy enforces '/' boundary for bare registry hosts and rejects ':v1'.
		imgVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-image-policy")
		if imgVAP == nil {
			t.Fatal("expected image-policy")
		}
		imgs := vapExpressionsText(imgVAP)
		for _, want := range []string{
			"p.contains('/') && (img.startsWith(p + ':') || img.startsWith(p + '@'))",
			"img.lastIndexOf(':') > 0 && img.lastIndexOf(':') > img.lastIndexOf('/') + 1",
		} {
			if !strings.Contains(imgs, want) {
				t.Errorf("image-policy missing hardened check %q", want)
			}
		}

		// S12: Pod-level tenant-policy enforces hostPath/reserved Secret/PVC protections for all Pods including DevBox Pods.
		if findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-devbox-hardening-policy") != nil {
			t.Fatal("legacy devbox-hardening-policy must not be rendered")
		}

		// S7 & B1: MutatingWebhookConfiguration includes */scale subresources and workspace-mutator.
		mwc := findObject(objs, "MutatingWebhookConfiguration", "", "00-testrel-workspace-mutating-webhook-configuration")
		if mwc == nil {
			t.Fatal("expected MutatingWebhookConfiguration")
		}
		mwcb, _ := mwc.MarshalJSON()
		mwcs := string(mwcb)
		for _, want := range []string{
			`"deployments/scale"`,
			`"replicasets/scale"`,
			`"statefulsets/scale"`,
			`"leaderworkersets/scale"`,
			`"/mutate-workspace-scclabs-dev-v1alpha1-workspace"`,
			`"00-mworkspace.workspace.scclabs.dev"`,
		} {
			if !strings.Contains(mwcs, want) {
				t.Errorf("MutatingWebhookConfiguration missing %s", want)
			}
		}
	})

	t.Run("s9-rejects-scalar-cel-injection", func(t *testing.T) {
		for _, tc := range [][]string{
			{"--set", "serviceAccount.enabled=false", "--set", "serviceAccount.name=bad'sa"},
			{"--set", "rbac.platformClient.enabled=true", "--set", "rbac.platformClient.name=bad' || true"},
		} {
			out := renderChartExpectFail(t, "workspace-system", tc...)
			if !strings.Contains(out, "DNS-1123") {
				t.Errorf("expected DNS-1123 validation error for %v, got:\n%s", tc, out)
			}
		}
	})

	t.Run("s10-gatewayapi-fails-without-required-config-and-enforces-single-label", func(t *testing.T) {
		out := renderChartExpectFail(t, "workspace-system",
			"--set", "integrations.gatewayAPI.enabled=true",
		)
		if !strings.Contains(out, "platform.config.gateway.name") {
			t.Errorf("expected gatewayAPI fail-fast error, got:\n%s", out)
		}

		objs, _ := renderChart(t, "workspace-system",
			"--set", "integrations.gatewayAPI.enabled=true",
			"--set", "platform.config.gateway.name=gw",
			"--set", "platform.config.gateway.namespace=gw-ns",
			"--set", "platform.config.ingress.domain=apps.example.com",
		)
		httpVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-httproute-policy")
		if httpVAP == nil {
			t.Fatal("expected httproute-policy")
		}
		hb, _ := httpVAP.MarshalJSON()
		hs := string(hb)
		if !strings.Contains(hs, ".contains('.')") || !strings.Contains(hs, "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$") {
			t.Errorf("httproute-policy must enforce single valid DNS label before tenantSuffix: %s", hs)
		}
	})
}

func TestChartRBACCertsNetPolAndPriorityClasses(t *testing.T) {
	t.Run("b8-priorityclasses-rendered-statically", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system", "--set", "resourcePool.enabled=false")
		assertUniqueResources(t, objs)
		wantValues := map[string]int64{
			"ws-serving":     10000,
			"ws-interactive": 5000,
			"ws-batch":       1000,
			"ws-spot":        0,
		}
		for name, wantVal := range wantValues {
			pc := findObject(objs, "PriorityClass", "", name)
			if pc == nil {
				t.Errorf("expected static PriorityClass/%s even when resourcePool.enabled=false", name)
				continue
			}
			var gotVal int64
			var found bool
			switch v := pc.Object["value"].(type) {
			case int64:
				gotVal, found = v, true
			case float64:
				gotVal, found = int64(v), true
			case int:
				gotVal, found = int64(v), true
			}
			if !found || gotVal != wantVal {
				t.Errorf("PriorityClass/%s value = %d (found=%v, raw=%T:%v), want %d", name, gotVal, found, pc.Object["value"], pc.Object["value"], wantVal)
			}
			if gotVal < 0 {
				t.Errorf("PriorityClass/%s value=%d must be non-negative for JobSet jobset.sigs.k8s.io/priority label compatibility", name, gotVal)
			}
		}
	})

	t.Run("b6-platform-client-sa-labels", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system", "--set", "rbac.platformClient.enabled=true")
		sa := findObject(objs, "ServiceAccount", "workspace-managers", "workspace-platform-client")
		if sa == nil {
			t.Fatal("expected platform client ServiceAccount in workspace-managers")
		}
		if got := sa.GetLabels()["workspace.scclabs.dev/identity-tier"]; got != "platform" {
			t.Errorf("identity-tier label = %q, want platform", got)
		}
		if got := sa.GetLabels()["app.kubernetes.io/managed-by"]; got != "workspace" {
			t.Errorf("managed-by label = %q, want workspace", got)
		}
	})

	t.Run("s16-leader-election-and-sync-secrets-rbac", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system")
		leRole := findObject(objs, "Role", "workspace-system", "testrel-workspace-leader-election-role")
		if leRole == nil {
			t.Fatal("expected leader-election-role")
		}
		if got := roleVerbsForResource(t, leRole, "", "configmaps"); len(got) != 0 {
			t.Errorf("leader-election-role must not grant configmaps verbs, got %v", got)
		}

		// Default: sync.secrets.enabled is null & no sharedResources.secrets -> zero cluster-wide secrets verbs.
		mgrCR := findObject(objs, "ClusterRole", "", "testrel-workspace-manager-role")
		if mgrCR == nil {
			t.Fatal("expected manager-role")
		}
		if got := roleVerbsForResource(t, mgrCR, "", "secrets"); len(got) != 0 {
			t.Errorf("default manager-role must have zero cluster-wide secrets permissions, got %v", got)
		}
		if findObject(objs, "Role", "workspace-system", "testrel-workspace-source-secrets-reader") == nil {
			t.Error("expected namespace-scoped source-secrets-reader Role when sync.secrets.enabled=false")
		}

		// Explicit sync.secrets.enabled=true -> grants cluster-wide secrets CRUD.
		syncObjs, _ := renderChart(t, "workspace-system", "--set", "sync.secrets.enabled=true")
		syncCR := findObject(syncObjs, "ClusterRole", "", "testrel-workspace-manager-role")
		if got := roleVerbsForResource(t, syncCR, "", "secrets"); !slices.Contains(got, "create") {
			t.Errorf("sync.secrets.enabled=true must grant cluster-wide secrets CRUD, got %v", got)
		}
	})

	t.Run("s17-runner-pod-exec-gating", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system", "--set", "rbac.allowRunnerPodExec=false")
		runnerCore := findObject(objs, "ClusterRole", "", "workspace-external-runner-core")
		if runnerCore == nil {
			t.Fatal("expected workspace-external-runner-core")
		}
		for _, res := range []string{"pods/exec", "pods/attach", "pods/portforward"} {
			if got := roleVerbsForResource(t, runnerCore, "", res); len(got) != 0 {
				t.Errorf("allowRunnerPodExec=false must omit %s, got %v", res, got)
			}
		}
	})

	t.Run("s18-servicemonitor-metrics-cert-netpol-and-manager-disabled", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "prometheus.enabled=true",
			"--set", "certManager.enabled=true",
			"--set", "webhook.enabled=true",
			"--set", "networkPolicy.enabled=true",
			"--set", "webhook.allowedClientCIDRs={10.0.0.0/8}",
		)
		assertUniqueResources(t, objs)

		sm := findObject(objs, "ServiceMonitor", "workspace-system", "testrel-workspace-controller-manager-metrics-monitor")
		if sm == nil {
			t.Fatal("expected ServiceMonitor")
		}
		smb, _ := sm.MarshalJSON()
		sms := string(smb)
		if strings.Contains(sms, "keySecret") || strings.Contains(sms, "tls.key") {
			t.Errorf("ServiceMonitor must never expose server private key: %s", sms)
		}
		if !strings.Contains(sms, "testrel-workspace-metrics-server-cert") {
			t.Errorf("ServiceMonitor must reference release-prefixed metrics-server-cert: %s", sms)
		}

		npMetrics := findObject(objs, "NetworkPolicy", "workspace-system", "testrel-workspace-allow-metrics-traffic")
		if npMetrics == nil {
			t.Fatal("expected allow-metrics-traffic NetworkPolicy")
		}
		if npb, _ := npMetrics.MarshalJSON(); !strings.Contains(string(npb), "8081") {
			t.Error("allow-metrics-traffic must allow health probe port 8081")
		}

		npWH := findObject(objs, "NetworkPolicy", "workspace-system", "testrel-workspace-allow-webhook-traffic")
		if npWH == nil {
			t.Fatal("expected allow-webhook-traffic NetworkPolicy")
		}
		if npwb, _ := npWH.MarshalJSON(); !strings.Contains(string(npwb), "10.0.0.0/8") {
			t.Error("allow-webhook-traffic must apply webhook.allowedClientCIDRs")
		}

		// manager.enabled=false must omit dangling Services, ServiceMonitor, NetworkPolicy, PDB, Certs, WebhookConfig.
		noMgrObjs, _ := renderChart(t, "workspace-system",
			"--set", "manager.enabled=false",
			"--set", "manager.pdb.enabled=true",
			"--set", "prometheus.enabled=true",
			"--set", "certManager.enabled=true",
			"--set", "webhook.enabled=true",
			"--set", "networkPolicy.enabled=true",
		)
		for _, u := range noMgrObjs {
			switch u.GetKind() {
			case "Deployment", "StatefulSet", "Service", "ServiceMonitor", "NetworkPolicy", "PodDisruptionBudget", "Certificate", "Issuer", "MutatingWebhookConfiguration":
				if u.GetNamespace() == "workspace-system" || u.GetKind() == "MutatingWebhookConfiguration" {
					t.Errorf("manager.enabled=false must not render dangling %s/%s", u.GetKind(), u.GetName())
				}
			}
		}
	})

	// SEC-15 follow-up: interactive access must be denied unless the operator opts
	// in. An unwritten (or explicitly null) value must not read as "allow", because
	// that is exactly how a permissive default survives a hardened install.
	t.Run("s19-interactive-pod-exec-defaults-to-deny", func(t *testing.T) {
		interactive := []string{"pods/exec", "pods/attach", "pods/portforward"}

		assertNoInteractive := func(t *testing.T, objs []*unstructured.Unstructured, role string) {
			t.Helper()
			cr := findObject(objs, "ClusterRole", "", role)
			if cr == nil {
				t.Fatalf("expected ClusterRole/%s", role)
			}
			for _, res := range interactive {
				if got := roleVerbsForResource(t, cr, "", res); len(got) != 0 {
					t.Errorf("%s must not grant %s by default, got verbs %v", role, res, got)
				}
			}
		}

		// Default install: fail closed for members and for the Tier 2 runner role.
		defaultObjs, _ := renderChart(t, "workspace-system")
		assertNoInteractive(t, defaultObjs, "project-member-edit")
		assertNoInteractive(t, defaultObjs, "workspace-external-runner-core")

		// Reuse-values / null-safety: an unwritten value must stay closed.
		nullObjs, _ := renderChart(t, "workspace-system", "--set", "rbac.allowMemberPodExec=null")
		assertNoInteractive(t, nullObjs, "project-member-edit")
		assertNoInteractive(t, nullObjs, "workspace-external-runner-core")

		// Explicit opt-in still grants interactive access, and the runner role
		// inherits it until its own toggle closes it again.
		optInObjs, _ := renderChart(t, "workspace-system", "--set", "rbac.allowMemberPodExec=true")
		for _, role := range []string{"project-member-edit", "workspace-external-runner-core"} {
			cr := findObject(optInObjs, "ClusterRole", "", role)
			if cr == nil {
				t.Fatalf("expected ClusterRole/%s", role)
			}
			for _, res := range interactive {
				// roleVerbsForResource returns verbs sorted.
				if got := roleVerbsForResource(t, cr, "", res); !slices.Equal(got, []string{"create", "get"}) {
					t.Errorf("allowMemberPodExec=true must grant get/create on %s in %s, got %v", res, role, got)
				}
			}
		}

		runnerClosedObjs, _ := renderChart(t, "workspace-system",
			"--set", "rbac.allowMemberPodExec=true",
			"--set", "rbac.allowRunnerPodExec=false",
		)
		assertNoInteractive(t, runnerClosedObjs, "workspace-external-runner-core")
	})

}

func TestChartModesAndDedicatedWebhookDeployment(t *testing.T) {
	t.Run("b4-rejects-plural-controllers-mode", func(t *testing.T) {
		out := renderChartExpectFail(t, "workspace-system", "--set", "manager.mode=controllers")
		if !strings.Contains(out, "manager.mode") {
			t.Errorf("expected invalid manager.mode error, got:\n%s", out)
		}
	})

	t.Run("b4-mode-controller-disables-webhook-and-mode-webhook-enables-it", func(t *testing.T) {
		ctrlObjs, _ := renderChart(t, "workspace-system",
			"--set", "manager.mode=controller",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
		)
		for _, u := range ctrlObjs {
			if u.GetKind() == "MutatingWebhookConfiguration" {
				t.Error("manager.mode=controller must not render MutatingWebhookConfiguration")
			}
		}

		whObjs, _ := renderChart(t, "workspace-system",
			"--set", "manager.mode=webhook",
			"--set", "controllers.workspace=false",
			"--set", "controllers.queue=false",
			"--set", "certManager.enabled=true",
		)
		if findObject(whObjs, "MutatingWebhookConfiguration", "", "00-testrel-workspace-mutating-webhook-configuration") == nil {
			t.Error("manager.mode=webhook must render MutatingWebhookConfiguration even when workspace/queue controllers are disabled")
		}
	})

	t.Run("x2-dedicated-webhook-deployment-and-hpa", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
			"--set", "webhook.deployment.dedicated=true",
			"--set", "webhook.hpa.enabled=true",
			"--set", "webhook.deployment.pdb.enabled=true",
		)
		assertUniqueResources(t, objs)

		ctrlDep := findObject(objs, "Deployment", "workspace-system", "testrel-workspace-controller-manager")
		if ctrlDep == nil {
			t.Fatal("expected controller-manager Deployment")
		}
		if cb, _ := ctrlDep.MarshalJSON(); !strings.Contains(string(cb), `"--mode=controller"`) || strings.Contains(string(cb), `"--enable-webhook"`) {
			t.Errorf("controller Deployment in dedicated webhook mode must run --mode=controller without --enable-webhook")
		}

		whDep := findObject(objs, "Deployment", "workspace-system", "testrel-workspace-webhook")
		if whDep == nil {
			t.Fatal("expected dedicated webhook Deployment")
		}
		if wb, _ := whDep.MarshalJSON(); !strings.Contains(string(wb), `"--mode=webhook"`) {
			t.Errorf("dedicated webhook Deployment must run --mode=webhook")
		}

		if findObject(objs, "HorizontalPodAutoscaler", "workspace-system", "testrel-workspace-webhook") == nil {
			t.Error("expected webhook HorizontalPodAutoscaler")
		}
		if findObject(objs, "PodDisruptionBudget", "workspace-system", "testrel-workspace-webhook") == nil {
			t.Error("expected webhook PodDisruptionBudget")
		}

		whSvc := findObject(objs, "Service", "workspace-system", "testrel-workspace-webhook-service")
		if whSvc == nil {
			t.Fatal("expected webhook Service")
		}
		if sb, _ := whSvc.MarshalJSON(); !strings.Contains(string(sb), `"control-plane":"webhook-server"`) {
			t.Errorf("webhook Service must target control-plane=webhook-server in dedicated mode: %s", string(sb))
		}
	})
}

func TestChartStageEHardeningAndSplitControlPlane(t *testing.T) {
	t.Run("sec01-not-deleting-forbids-spec-and-subresource-mutations", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
			"--set", "integrations.devbox.enabled=true",
			"--set", "integrations.training.enabled=true",
			"--set", "integrations.inference.enabled=true",
			"--set", "integrations.overlayNRI.enabled=true",
			"--set", "integrations.gatewayAPI.enabled=true",
			"--set", "platform.config.gateway.name=gw",
			"--set", "platform.config.gateway.namespace=gw-ns",
			"--set", "platform.config.ingress.domain=apps.example.com",
			"--set", "admissionPolicy.imagePolicy.enabled=true",
			"--set", "admissionPolicy.imagePolicy.forbidLatestTag=true",
		)
		for _, u := range objs {
			if u.GetKind() != "ValidatingAdmissionPolicy" {
				continue
			}
			mcs, _, _ := unstructured.NestedSlice(u.Object, "spec", "matchConditions")
			for _, rawMC := range mcs {
				mc, _ := rawMC.(map[string]any)
				if mc["name"] == "not-deleting" {
					expr, _ := mc["expression"].(string)
					if strings.TrimSpace(expr) == "!has(object.metadata.deletionTimestamp)" {
						t.Errorf("VAP %s still uses unsafe blanket not-deleting matchCondition", u.GetName())
					}
				}
			}
		}
	})

	t.Run("sec03-06-08-11-adopt-and-rb-scope-inverted-match-conditions", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system")
		adopt := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-adopt-scope-policy")
		if adopt == nil {
			t.Fatal("expected adopt-scope-policy")
		}
		ab, _ := adopt.MarshalJSON()
		as := string(ab)
		for _, want := range []string{
			"not-cluster-admin-group",
			"enforceSecurityPolicy",
			"allowAdopt",
			"deletionPolicy",
			"template-applied",
		} {
			if !strings.Contains(as, want) {
				t.Errorf("adopt-scope-policy missing %q", want)
			}
		}
	})

	t.Run("isolation-ratchet-expression-exact", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system")
		adopt := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-adopt-scope-policy")
		if adopt == nil {
			t.Fatal("expected adopt-scope-policy")
		}
		validations, _, err := unstructured.NestedSlice(adopt.Object, "spec", "validations")
		if err != nil {
			t.Fatalf("read spec.validations: %v", err)
		}
		var expr, reason, message string
		for _, raw := range validations {
			v, _ := raw.(map[string]any)
			msg, _ := v["message"].(string)
			if !strings.Contains(msg, "spec.network.isolateCrossWorkspace") {
				continue
			}
			expr, _ = v["expression"].(string)
			reason, _ = v["reason"].(string)
			message = msg
		}
		if expr == "" {
			t.Fatal("adopt-scope-policy has no validation guarding spec.network.isolateCrossWorkspace")
		}
		// Pin the whole expression: presence-only substring checks survive the removal of the
		// CREATE short-circuit or of either has() guard, which are exactly the regressions that
		// would turn the ratchet back into a downgrade path.
		const wantExpr = `request.operation == 'CREATE' || ` +
			`!(has(object.spec.network) && has(object.spec.network.isolateCrossWorkspace) && object.spec.network.isolateCrossWorkspace == false) || ` +
			`(has(oldObject.spec.network) && has(oldObject.spec.network.isolateCrossWorkspace) && oldObject.spec.network.isolateCrossWorkspace == false)`
		if got := strings.Join(strings.Fields(expr), " "); got != wantExpr {
			t.Errorf("isolation ratchet expression = %q, want %q", got, wantExpr)
		}
		if reason != "Forbidden" {
			t.Errorf("isolation ratchet reason = %q, want Forbidden", reason)
		}
		if !strings.Contains(message, "cluster administrator") {
			t.Errorf("isolation ratchet message should name the cluster-administrator escape, got %q", message)
		}
	})

	t.Run("instancetype-policy-default-is-strict", func(t *testing.T) {
		// The Optional branch is the only admission path that lets a caller write free-form
		// container resources, so an unwritten platform default must render Strict; Optional
		// has to be written out in platform.config.instanceTypes.defaultPolicy.
		const wantStrict = `has(namespaceObject.metadata.labels) && ` +
			`namespaceObject.metadata.labels[?'workspace.scclabs.dev/instance-type-policy'].orValue('Strict') == 'Optional'`
		const wantOptional = `has(namespaceObject.metadata.labels) && ` +
			`namespaceObject.metadata.labels[?'workspace.scclabs.dev/instance-type-policy'].orValue('Optional') == 'Optional'`

		for _, tc := range []struct {
			name   string
			args   []string
			want   string
			policy string
		}{
			{
				name:   "chart default renders Strict",
				args:   nil,
				want:   wantStrict,
				policy: "testrel-workspace-tenant-policy",
			},
			{
				name:   "devbox enabled still renders Strict on tenant-policy",
				args:   []string{"--set", "integrations.devbox.enabled=true"},
				want:   wantStrict,
				policy: "testrel-workspace-tenant-policy",
			},
			{
				name:   "explicit platform opt-out still renders Optional",
				args:   []string{"--set", "platform.config.instanceTypes.defaultPolicy=Optional"},
				want:   wantOptional,
				policy: "testrel-workspace-tenant-policy",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				objs, _ := renderChart(t, "workspace-system", tc.args...)
				vap := findObject(objs, "ValidatingAdmissionPolicy", "", tc.policy)
				if vap == nil {
					t.Fatalf("expected %s", tc.policy)
				}
				vars, _, err := unstructured.NestedSlice(vap.Object, "spec", "variables")
				if err != nil {
					t.Fatalf("read spec.variables: %v", err)
				}
				expr := ""
				for _, raw := range vars {
					v, _ := raw.(map[string]any)
					if v["name"] != "instanceTypeOptional" {
						continue
					}
					expr, _ = v["expression"].(string)
				}
				if expr == "" {
					t.Fatalf("%s has no variables.instanceTypeOptional", tc.policy)
				}
				// Pin the whole expression: the fallback value is the platform default that
				// decides whether every rule guarded by variables.instanceTypeOptional applies.
				if got := strings.Join(strings.Fields(expr), " "); got != tc.want {
					t.Errorf("instanceTypeOptional expression = %q, want %q", got, tc.want)
				}
			})
		}
	})

	t.Run("sec04-07-registry-and-exempt-suffixes-platform-config", func(t *testing.T) {
		objs, raw := renderChart(t, "workspace-system",
			"--set", "registry.enabled=true",
			"--set", "registry.harbor.url=https://harbor.example.com",
			"--set", "registry.harbor.existingSecret=harbor-admin-creds",
			"--set", "admissionPolicy.exemptNamespaceSuffixes={-build}",
		)
		assertUniqueResources(t, objs)
		cm := findObject(objs, "ConfigMap", "workspace-system", "workspace-platform")
		if cm == nil {
			t.Fatal("expected ConfigMap/workspace-platform")
		}
		cfgYAML, _, _ := unstructured.NestedString(cm.Object, "data", "config.yaml")
		for _, want := range []string{
			"workspace-registry-pull",
			"harbor-admin-creds",
			"exemptNamespaceSuffixes",
			"-build",
		} {
			if !strings.Contains(cfgYAML, want) {
				t.Errorf("workspace-platform config missing %q:\n%s", want, cfgYAML)
			}
		}
		if strings.Contains(strings.ToLower(raw), "imgbuild") {
			t.Error("registry.enabled=true with adoptLegacySecret=false must not leak imgbuild")
		}
	})

	t.Run("bug03-sharding-with-inprocess-webhook-fails-render", func(t *testing.T) {
		out := renderChartExpectFail(t, "workspace-system",
			"--set", "manager.sharding.enabled=true",
			"--set", "manager.sharding.shardCount=4",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
		)
		if !strings.Contains(out, "webhook.deployment.dedicated=true") {
			t.Errorf("expected dedicated webhook requirement error, got:\n%s", out)
		}
	})

	t.Run("sec07-bug04-bug18-res02-split-control-plane-and-dedicated-webhook", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "topology.splitControlPlane.enabled=true",
			"--set", "topology.splitControlPlane.shards.count=4",
			"--set", "webhook.enabled=true",
			"--set", "webhook.deployment.dedicated=true",
			"--set", "certManager.enabled=true",
			"--set", "prometheus.enabled=true",
			"--set", "networkPolicy.enabled=true",
		)
		assertUniqueResources(t, objs)

		// Dedicated webhook SA + read-only ClusterRole (zero write verbs).
		whSA := findObject(objs, "ServiceAccount", "workspace-system", "testrel-workspace-webhook")
		if whSA == nil {
			t.Fatal("expected dedicated webhook ServiceAccount")
		}
		whRole := findObject(objs, "ClusterRole", "", "testrel-workspace-webhook-role")
		if whRole == nil {
			t.Fatal("expected dedicated webhook ClusterRole")
		}
		whRoleRaw, _ := whRole.MarshalJSON()
		for _, forbid := range []string{`"create"`, `"update"`, `"patch"`, `"delete"`, `"bind"`} {
			if strings.Contains(string(whRoleRaw), forbid) {
				t.Errorf("dedicated webhook ClusterRole must be read-only, found %s", forbid)
			}
		}
		whDep := findObject(objs, "Deployment", "workspace-system", "testrel-workspace-webhook")
		if whDep == nil {
			t.Fatal("expected dedicated webhook Deployment")
		}
		whDepRaw, _ := whDep.MarshalJSON()
		for _, want := range []string{
			`"serviceAccountName":"testrel-workspace-webhook"`,
			`"--shard-count=4"`,
			`"--webhook-kube-api-qps=1000"`,
			`"--metrics-cardinality=compact"`,
		} {
			if !strings.Contains(string(whDepRaw), want) {
				t.Errorf("dedicated webhook Deployment missing %s", want)
			}
		}

		// Global HA Deployment + workspace-shard StatefulSet (no --leader-elect on shards).
		globalDep := findObject(objs, "Deployment", "workspace-system", "testrel-workspace-global-controller")
		if globalDep == nil {
			t.Fatal("expected global-controller Deployment")
		}
		globalRaw, _ := globalDep.MarshalJSON()
		for _, want := range []string{`"--mode=global"`, `"--leader-elect"`, `"--shard-count=4"`, `"--enabled-integrations="`} {
			if !strings.Contains(string(globalRaw), want) {
				t.Errorf("global-controller Deployment missing %s", want)
			}
		}
		shardSTS := findObject(objs, "StatefulSet", "workspace-system", "testrel-workspace-controller-manager")
		if shardSTS == nil {
			t.Fatal("expected sharded workspace-shard StatefulSet")
		}
		shardRaw, _ := shardSTS.MarshalJSON()
		if !strings.Contains(string(shardRaw), `"--mode=workspace-shard"`) {
			t.Error("sharded StatefulSet must run --mode=workspace-shard")
		}
		if strings.Contains(string(shardRaw), `"--leader-elect"`) {
			t.Error("splitControlPlane workspace-shard StatefulSet must omit --leader-elect")
		}

		// Dedicated metrics Services, ServiceMonitors, and NetworkPolicies.
		for _, check := range []struct{ kind, name string }{
			{"Service", "testrel-workspace-webhook-metrics-service"},
			{"Service", "testrel-workspace-global-metrics-service"},
			{"ServiceMonitor", "testrel-workspace-webhook-metrics-monitor"},
			{"ServiceMonitor", "testrel-workspace-global-metrics-monitor"},
			{"NetworkPolicy", "testrel-workspace-allow-global-metrics-traffic"},
		} {
			if findObject(objs, check.kind, "workspace-system", check.name) == nil {
				t.Errorf("expected %s/%s in split+dedicated topology", check.kind, check.name)
			}
		}

		// BUG-18: manager.mode=webhook renders strictly read-only manager-role.
		whModeObjs, _ := renderChart(t, "workspace-system",
			"--set", "manager.mode=webhook",
			"--set", "certManager.enabled=true",
		)
		mgrRole := findObject(whModeObjs, "ClusterRole", "", "testrel-workspace-manager-role")
		if mgrRole == nil {
			t.Fatal("expected manager-role in mode=webhook")
		}
		if got := roleVerbsForResource(t, mgrRole, "", "namespaces"); !slices.Equal(got, []string{"get", "list", "watch"}) {
			t.Errorf("mode=webhook namespaces verbs = %v, want read-only [get list watch]", got)
		}
		if got := roleVerbsForResource(t, mgrRole, "", "secrets"); !slices.Equal(got, []string{"get"}) {
			t.Errorf("mode=webhook secrets verbs = %v, want single-object [get] (SEC-15)", got)
		}
		if got := roleVerbsForResource(t, mgrRole, "", "pods"); !slices.Equal(got, []string{"get"}) {
			t.Errorf("mode=webhook pods verbs = %v, want single-object [get] (BUG-17)", got)
		}
		if got := roleVerbsForResource(t, mgrRole, "", "events"); len(got) != 0 {
			t.Errorf("mode=webhook must not grant events write verbs (SEC-15), got %v", got)
		}
		if findObject(whModeObjs, "Role", "workspace-system", "testrel-workspace-leader-election-role") != nil {
			t.Error("mode=webhook must not render leader-election-role (SEC-15)")
		}
		if findObject(whModeObjs, "Role", "workspace-accounts", "testrel-workspace-accounts-cleaner") != nil {
			t.Error("mode=webhook must not render accounts-cleaner Role (SEC-15)")
		}
	})

	t.Run("devbox-integration-rbac-covers-commits-ops-templates-and-webhook-read", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "crd.enabled=false",
			"--set", "integrations.devbox.enabled=true",
			"--set", "rbac.externalAccessRoles.enabled=true",
			"--set", "webhook.enabled=true",
			"--set", "webhook.deployment.dedicated=true",
			"--set", "certManager.enabled=true",
		)
		assertUniqueResources(t, objs)

		editRole := findObject(objs, "ClusterRole", "", "testrel-workspace-integration-devbox-edit")
		if editRole == nil {
			t.Fatal("expected ClusterRole/testrel-workspace-integration-devbox-edit")
		}
		for _, res := range []string{"devboxes", "devboxcommits", "devboxoperations"} {
			if verbs := roleVerbsForResource(t, editRole, "devbox.scclabs.dev", res); !slices.Contains(verbs, "create") || !slices.Contains(verbs, "delete") {
				t.Errorf("devbox edit role missing rw verbs on %s: %v", res, verbs)
			}
			if verbs := roleVerbsForResource(t, editRole, "devbox.scclabs.dev", res+"/status"); !slices.Contains(verbs, "get") {
				t.Errorf("devbox edit role missing get verb on %s/status: %v", res, verbs)
			}
		}

		viewRole := findObject(objs, "ClusterRole", "", "testrel-workspace-integration-devbox-view")
		if viewRole == nil {
			t.Fatal("expected ClusterRole/testrel-workspace-integration-devbox-view")
		}
		for _, res := range []string{"devboxes", "devboxcommits", "devboxoperations"} {
			if verbs := roleVerbsForResource(t, viewRole, "devbox.scclabs.dev", res); !slices.Equal(verbs, []string{"get", "list", "watch"}) {
				t.Errorf("devbox view role verbs on %s = %v, want [get list watch]", res, verbs)
			}
		}

		catRole := findObject(objs, "ClusterRole", "", "testrel-workspace-integration-devbox-catalog")
		if catRole == nil {
			t.Fatal("expected ClusterRole/testrel-workspace-integration-devbox-catalog")
		}
		if catRole.GetLabels()["workspace.scclabs.dev/aggregate-to-catalog-viewer"] != "true" {
			t.Errorf("devbox catalog role missing aggregate-to-catalog-viewer label: %v", catRole.GetLabels())
		}
		if verbs := roleVerbsForResource(t, catRole, "devbox.scclabs.dev", "devboxtemplates"); !slices.Equal(verbs, []string{"get", "list", "watch"}) {
			t.Errorf("devbox catalog role verbs on devboxtemplates = %v, want [get list watch]", verbs)
		}

		whRole := findObject(objs, "ClusterRole", "", "testrel-workspace-webhook-role")
		if whRole == nil {
			t.Fatal("expected ClusterRole/testrel-workspace-webhook-role")
		}
		if verbs := roleVerbsForResource(t, whRole, "devbox.scclabs.dev", "devboxes"); !slices.Equal(verbs, []string{"get", "list", "watch"}) {
			t.Errorf("webhook-role verbs on devboxes = %v, want [get list watch]", verbs)
		}
	})

	t.Run("httproute-policy-exempts-trusted-controllers-and-devbox-nri-guards", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "crd.enabled=false",
			"--set", "integrations.devbox.enabled=true",
			"--set", "integrations.gatewayAPI.enabled=true",
			"--set", "platform.config.gateway.name=shared",
			"--set", "platform.config.gateway.namespace=gateway-system",
			"--set", "platform.config.ingress.domain=dev.example.com",
		)
		assertUniqueResources(t, objs)

		httpVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-httproute-policy")
		if httpVAP == nil {
			t.Fatal("expected testrel-workspace-httproute-policy")
		}
		hb, _ := httpVAP.MarshalJSON()
		hs := string(hb)
		for _, want := range []string{"not-trusted-controller", "isDevBoxController", "system:serviceaccount:devbox-system:", "auth.scclabs.dev/secret"} {
			if !strings.Contains(hs, want) {
				t.Errorf("httproute-policy missing %q when integrations.devbox.enabled=true: %s", want, hs)
			}
		}

		for _, name := range []string{
			"testrel-workspace-pod-hardening-policy",
			"testrel-workspace-workload-hardening-policy",
		} {
			vap := findObject(objs, "ValidatingAdmissionPolicy", "", name)
			if vap == nil {
				t.Fatalf("expected %s when integrations.devbox.enabled=true", name)
			}
			vb, _ := vap.MarshalJSON()
			vs := string(vb)
			if !strings.Contains(vs, "docker.nri.scclabs.dev/") || !strings.Contains(vs, "resview.nri.scclabs.dev/") {
				t.Errorf("%s must guard docker.nri.scclabs.dev/ and resview.nri.scclabs.dev/: %s", name, vs)
			}
		}

		// When integrations.devbox.enabled=false, httproute-policy must NOT include devbox-system.
		objsNoDevBox, _ := renderChart(t, "workspace-system",
			"--set", "crd.enabled=false",
			"--set", "integrations.gatewayAPI.enabled=true",
			"--set", "platform.config.gateway.name=shared",
			"--set", "platform.config.gateway.namespace=gateway-system",
			"--set", "platform.config.ingress.domain=dev.example.com",
		)
		httpNoDevBox := findObject(objsNoDevBox, "ValidatingAdmissionPolicy", "", "testrel-workspace-httproute-policy")
		if httpNoDevBox == nil {
			t.Fatal("expected testrel-workspace-httproute-policy without devbox")
		}
		hnb, _ := httpNoDevBox.MarshalJSON()
		if strings.Contains(string(hnb), "devbox-system") {
			t.Errorf("httproute-policy must not reference devbox-system when integrations.devbox.enabled=false: %s", string(hnb))
		}
	})

	t.Run("AutoEnabledCiliumMultusAndStandaloneGlobalModeAndScaleSubresources", func(t *testing.T) {
		// 1. Auto-enabled cilium (network.engine=cilium) and multus (rocePolicyFor non-empty)
		// must appear in --enabled-integrations, while rocePolicyFor=[] must NOT leak multus RBAC.
		objsCilium, _ := renderChart(t, "workspace-system",
			"--set", "crd.enabled=false",
			"--set", "platform.config.network.engine=cilium",
			"--set-json", `platform.config.network.rocePolicyFor=[]`,
		)
		argsCilium := managerContainerArgs(t, objsCilium)
		if !containsArg(argsCilium, "--enabled-integrations=cilium") {
			t.Errorf("expected --enabled-integrations=cilium for network.engine=cilium + rocePolicyFor=[]; got %v", argsCilium)
		}
		mrCilium := findObject(objsCilium, "ClusterRole", "", "testrel-workspace-manager-role")
		if mrCilium == nil {
			t.Fatal("expected manager-role")
		}
		mrBytes, _ := mrCilium.MarshalJSON()
		if strings.Contains(string(mrBytes), "multi-networkpolicies") {
			t.Errorf("empty rocePolicyFor=[] must not grant multi-networkpolicies RBAC: %s", string(mrBytes))
		}

		objsMultus, _ := renderChart(t, "workspace-system",
			"--set", "crd.enabled=false",
			"--set-json", `platform.config.network.rocePolicyFor=["kube-system/roce-net"]`,
		)
		argsMultus := managerContainerArgs(t, objsMultus)
		if !containsArg(argsMultus, "--enabled-integrations=multus") {
			t.Errorf("expected --enabled-integrations=multus for non-empty rocePolicyFor; got %v", argsMultus)
		}

		// 2. Standalone manager.mode=global with sharding renders a Deployment (not a StatefulSet)
		// passing --shard-count without --shard-id=$(POD_INDEX).
		objsGlobal, _ := renderChart(t, "workspace-system",
			"--set", "crd.enabled=false",
			"--set", "manager.mode=global",
			"--set", "manager.replicas=2",
			"--set", "manager.sharding.enabled=true",
			"--set", "manager.sharding.shardCount=4",
		)
		if sts := findObject(objsGlobal, "StatefulSet", "workspace-system", "testrel-workspace-controller-manager"); sts != nil {
			t.Fatal("standalone manager.mode=global must render a Deployment, not a StatefulSet")
		}
		depGlobal := findObject(objsGlobal, "Deployment", "workspace-system", "testrel-workspace-controller-manager")
		if depGlobal == nil {
			t.Fatal("expected Deployment for standalone manager.mode=global")
		}
		argsGlobal := managerContainerArgs(t, objsGlobal)
		if !containsArg(argsGlobal, "--shard-count=4") || containsArg(argsGlobal, "--shard-id=$(POD_INDEX)") {
			t.Errorf("unexpected standalone global args: %v", argsGlobal)
		}

		// 3. Tenant ClusterRoles include */scale subresource permissions.
		adminCR := findObject(objsCilium, "ClusterRole", "", "project-member-admin")
		if adminCR == nil {
			t.Fatal("expected project-member-admin ClusterRole")
		}
		adminBytes, _ := adminCR.MarshalJSON()
		if !strings.Contains(string(adminBytes), "deployments/scale") || !strings.Contains(string(adminBytes), "statefulsets/scale") {
			t.Errorf("project-member-admin missing */scale permissions: %s", string(adminBytes))
		}
	})
}
