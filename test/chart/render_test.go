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
			if !strings.Contains(s, "overlay.nri.scclabs.dev/") {
				t.Error("basic profile pod-hardening-policy missing overlay.nri.scclabs.dev/ guard")
			}
			if strings.Contains(s, "devbox.scclabs.dev") {
				t.Error("basic profile pod-hardening-policy must not reference devbox.scclabs.dev")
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
		if devboxVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-devbox-policy"); devboxVAP != nil {
			raw, _ := devboxVAP.MarshalJSON()
			if !strings.Contains(string(raw), "spec.resources") {
				t.Error("ai profile devbox-policy must default forbidDevBoxExplicitResources=true")
			}
		}
		if devboxHardening := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-devbox-hardening-policy"); devboxHardening == nil {
			t.Error("ai profile must render devbox-hardening-policy")
		} else {
			raw, _ := devboxHardening.MarshalJSON()
			s := string(raw)
			for _, want := range []string{
				"kueue.x-k8s.io/priority-class",
				"workspace.scclabs.dev/",
				"nvidia.com/mig-",
				"overlay.nri.scclabs.dev/",
			} {
				if !strings.Contains(s, want) {
					t.Errorf("ai profile devbox-hardening-policy missing %q", want)
				}
			}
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
		if podHardening := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-pod-hardening-policy"); podHardening == nil {
			t.Error("ai profile must render pod-hardening-policy")
		} else {
			raw, _ := podHardening.MarshalJSON()
			s := string(raw)
			for _, want := range []string{"overlay.nri.scclabs.dev/", "devbox.scclabs.dev/"} {
				if !strings.Contains(s, want) {
					t.Errorf("ai profile pod-hardening-policy missing %q", want)
				}
			}
		}
		if wlHardening := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-workload-hardening-policy"); wlHardening == nil {
			t.Error("ai profile must render workload-hardening-policy")
		} else {
			raw, _ := wlHardening.MarshalJSON()
			if !strings.Contains(string(raw), "overlay.nri.scclabs.dev/") {
				t.Error("ai profile workload-hardening-policy missing overlay.nri.scclabs.dev/")
			}
		}
		if secVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-secret-policy"); secVAP == nil {
			t.Error("ai profile must render secret-policy")
		} else {
			raw, _ := secVAP.MarshalJSON()
			s := string(raw)
			for _, want := range []string{
				"'workspace', 'devbox'",
				"oldObject.metadata.labels",
				"generic-garbage-collector",
				"namespace-controller",
			} {
				if !strings.Contains(s, want) {
					t.Errorf("ai profile secret-policy missing %q", want)
				}
			}
		}
		if runnerCR := findObject(objs, "ClusterRole", "", "workspace-external-runner"); runnerCR == nil {
			t.Fatal("expected ClusterRole/workspace-external-runner")
		} else {
			raw, _ := runnerCR.MarshalJSON()
			s := string(raw)
			for _, want := range []string{"devboxcommits", "devboxoperations", "devboxes/status", "devboxcommits/status", "devboxoperations/status"} {
				if !strings.Contains(s, want) {
					t.Errorf("ai profile workspace-external-runner missing %q", want)
				}
			}
			if strings.Contains(s, `"secrets"`) {
				t.Error("workspace-external-runner must omit secrets by default (allowSecrets=false)")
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

	t.Run("hardening-canary-actions-and-rbac-toggles", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "admissionPolicy.devboxHardeningActions={Warn,Audit}",
			"--set", "rbac.externalAccessRoles.allowSecrets=true",
			"--set", "rbac.allowMemberPodExec=false",
		)
		assertUniqueResources(t, objs)

		// Hardening bindings switch to [Warn, Audit] while existing bindings stay [Deny].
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
			"testrel-workspace-devbox-policy-binding",
			"testrel-workspace-service-policy-binding",
		} {
			b := findObject(objs, "ValidatingAdmissionPolicyBinding", "", existingBinding)
			if b == nil {
				t.Fatalf("expected existing binding %s", existingBinding)
			}
			actions, _, _ := unstructured.NestedStringSlice(b.Object, "spec", "validationActions")
			if !slices.Equal(actions, []string{"Deny"}) {
				t.Errorf("existing binding %s validationActions = %v, want [Deny] unaffected by devboxHardeningActions", existingBinding, actions)
			}
		}

		// allowSecrets=true adds secrets back to workspace-external-runner.
		runnerCR := findObject(objs, "ClusterRole", "", "workspace-external-runner")
		if runnerCR == nil {
			t.Fatal("expected workspace-external-runner")
		}
		if raw, _ := runnerCR.MarshalJSON(); !strings.Contains(string(raw), `"secrets"`) {
			t.Error("allowSecrets=true must include secrets in workspace-external-runner")
		}

		// allowMemberPodExec=false drops pods/exec and pods/attach while keeping pods/portforward.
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

	t.Run("modular-network-only-minimal-rbac", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "controllers.workspace=false",
			"--set", "controllers.resourcePool=false",
			"--set", "controllers.quota=false",
			"--set", "controllers.queue=false",
			"--set", "controllers.access=false",
			"--set", "controllers.registry=false",
			"--set", "controllers.observability=false",
			"--set", "controllers.network=true",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
		)
		assertUniqueResources(t, objs)

		// No MutatingWebhookConfiguration or accounts-cleaner Role when workspace/queue/access disabled.
		for _, u := range objs {
			if u.GetKind() == "MutatingWebhookConfiguration" {
				t.Fatalf("unexpected MutatingWebhookConfiguration rendered when controllers.workspace=false and controllers.queue=false: %s", u.GetName())
			}
			if u.GetKind() == "Role" && strings.Contains(u.GetName(), "accounts-cleaner") {
				t.Fatalf("unexpected accounts-cleaner Role rendered when workspace and access controllers are disabled: %s", u.GetName())
			}
		}

		// Manager args carry --controllers=network.
		dep := findObject(objs, "Deployment", "workspace-system", "testrel-workspace-controller-manager")
		if dep == nil {
			t.Fatal("expected controller-manager Deployment")
		}
		depRaw, _ := dep.MarshalJSON()
		if !strings.Contains(string(depRaw), `"--controllers=network"`) {
			t.Errorf("expected --controllers=network in Deployment args: %s", string(depRaw))
		}

		// Manager ClusterRole has network rules only and omits secrets, nodes, kueue, resourcequotas, namespacequeues, serviceaccounts/token.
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
		// Cohort projection watches NamespaceQueues (single source of truth), not Workspaces, and never needs volumeattachments.
		if !strings.Contains(crStr, `"namespacequeues"`) {
			t.Errorf("resourcepool+kueue without workspace controller must keep namespacequeues read access: %s", crStr)
		}
		if strings.Contains(crStr, `"workspaces"`) {
			t.Errorf("resourcepool+kueue without workspace controller must not require workspaces access: %s", crStr)
		}
		if strings.Contains(crStr, `"volumeattachments"`) {
			t.Errorf("resourcepool manager-role must not request volumeattachments after tidal removal: %s", crStr)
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
		// Modular queue + webhook (without workspace/quota/registry) must include minimal read-only get on secrets and resourcequotas.
		if got := roleVerbsForResource(t, cr, "", "secrets"); !slices.Equal(got, []string{"get"}) {
			t.Errorf("queue+webhook without workspace/registry must grant read-only get on secrets, got %v", got)
		}
		if got := roleVerbsForResource(t, cr, "", "resourcequotas"); !slices.Equal(got, []string{"get"}) {
			t.Errorf("queue+webhook without workspace/quota must grant read-only get on resourcequotas, got %v", got)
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

		// Aggregated admin/view ClusterRoles exist for pre-existing namespaces.
		if findObject(objs, "ClusterRole", "", "workspace-namespace-selfservice-admin") == nil {
			t.Error("expected workspace-namespace-selfservice-admin ClusterRole")
		}
		if findObject(objs, "ClusterRole", "", "workspace-namespace-selfservice-view") == nil {
			t.Error("expected workspace-namespace-selfservice-view ClusterRole")
		}
		if findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-namespace-label-guard") == nil {
			t.Error("expected namespace-label-guard ValidatingAdmissionPolicy")
		}

		// Platform client includes platform-constraint CRDs and omits tenant self-service CRDs.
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

		// legacyWorkspaceLabelBinding=false omits all -legacy-binding objects.
		for _, u := range objs {
			if u.GetKind() == "ValidatingAdmissionPolicyBinding" && strings.Contains(u.GetName(), "legacy") {
				t.Errorf("unexpected legacy VAP binding when legacyWorkspaceLabelBinding=false: %s", u.GetName())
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

		// Disabling both workspace and network controllers trims multi-networkpolicies RBAC.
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
		noWHObjs, _ := renderChart(t, "workspace-system", "--set", "webhook.enabled=false")
		noWHRole := findObject(noWHObjs, "ClusterRole", "", "testrel-workspace-manager-role")
		if noWHRole == nil {
			t.Fatal("expected manager ClusterRole")
		}
		noWHRaw, _ := noWHRole.MarshalJSON()
		if strings.Contains(string(noWHRaw), `"pytorchjobs"`) || strings.Contains(string(noWHRaw), `"trainjobs"`) {
			t.Errorf("workload CRD get permissions must not be granted when webhook.enabled=false: %s", string(noWHRaw))
		}

		whObjs, raw := renderChart(t, "workspace-system", "--set", "webhook.enabled=true", "--set", "certManager.enabled=true")
		whRole := findObject(whObjs, "ClusterRole", "", "testrel-workspace-manager-role")
		if whRole == nil {
			t.Fatal("expected manager ClusterRole with webhook enabled")
		}
		whRaw, _ := whRole.MarshalJSON()
		if !strings.Contains(string(whRaw), `"pytorchjobs"`) || !strings.Contains(string(whRaw), `"trainjobs"`) {
			t.Errorf("expected workload CRD get permissions when webhook.enabled=true: %s", string(whRaw))
		}
		if !strings.Contains(raw, "workspace.scclabs.dev/platform-secret") {
			t.Error("expected secret-policy VAP to protect workspace.scclabs.dev/platform-secret label")
		}

		// Standalone queue + webhook=true (without workspace/quota/registry) must include storageclasses get/list/watch
		// and read-only get on secrets and resourcequotas; disabling webhook must omit all three.
		qWHObjs, _ := renderChart(t, "workspace-system",
			"--set", "controllers.workspace=false",
			"--set", "controllers.quota=false",
			"--set", "controllers.registry=false",
			"--set", "controllers.queue=true",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
		)
		qWHRole := findObject(qWHObjs, "ClusterRole", "", "testrel-workspace-manager-role")
		if qWHRole == nil {
			t.Fatal("expected manager ClusterRole for queue+webhook")
		}
		if got := roleVerbsForResource(t, qWHRole, "storage.k8s.io", "storageclasses"); !slices.Equal(got, []string{"get", "list", "watch"}) {
			t.Errorf("expected read-only storageclasses get/list/watch for queue+webhook, got %v", got)
		}
		if got := roleVerbsForResource(t, qWHRole, "", "secrets"); !slices.Equal(got, []string{"get"}) {
			t.Errorf("expected read-only secrets get for queue+webhook without workspace/registry, got %v", got)
		}
		if got := roleVerbsForResource(t, qWHRole, "", "resourcequotas"); !slices.Equal(got, []string{"get"}) {
			t.Errorf("expected read-only resourcequotas get for queue+webhook without workspace/quota, got %v", got)
		}

		qNoWHObjs, _ := renderChart(t, "workspace-system",
			"--set", "controllers.workspace=false",
			"--set", "controllers.quota=false",
			"--set", "controllers.registry=false",
			"--set", "controllers.queue=true",
			"--set", "webhook.enabled=false",
		)
		qNoWHRole := findObject(qNoWHObjs, "ClusterRole", "", "testrel-workspace-manager-role")
		if qNoWHRole == nil {
			t.Fatal("expected manager ClusterRole for queue without webhook")
		}
		qNoWHRaw, _ := qNoWHRole.MarshalJSON()
		for _, forbid := range []string{`"storageclasses"`, `"secrets"`, `"resourcequotas"`} {
			if strings.Contains(string(qNoWHRaw), forbid) {
				t.Errorf("expected %s RBAC omitted when workspace/quota/registry and webhook are disabled: %s", forbid, string(qNoWHRaw))
			}
		}

		// Legacy --reuse-values safety: webhook=null must still render cleanly.
		legacyObjs, _ := renderChart(t, "workspace-system", "--set", "webhook=null")
		if findObject(legacyObjs, "ClusterRole", "", "testrel-workspace-manager-role") == nil {
			t.Fatal("expected manager ClusterRole to render cleanly when webhook map is null (--reuse-values safety)")
		}
	})

	t.Run("image-policy-defaults-enabled-and-misconfig", func(t *testing.T) {
		// Disabled by default in both ai and basic profiles.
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

		// Enabled in ai profile with allowedRegistries, forbidLatestTag, and canary actions.
		objs, _ := renderChart(t, "workspace-system",
			"--set", "admissionPolicy.imagePolicy.enabled=true",
			"--set", "admissionPolicy.imagePolicy.allowedRegistries={harbor.example.com/,nvcr.io/}",
			"--set", "admissionPolicy.imagePolicy.forbidLatestTag=true",
			"--set", "admissionPolicy.imagePolicy.actions={Warn,Audit}",
		)
		assertUniqueResources(t, objs)

		for _, vapName := range []string{
			"testrel-workspace-image-policy",
			"testrel-workspace-workload-image-policy",
			"testrel-workspace-devbox-image-policy",
		} {
			vap := findObject(objs, "ValidatingAdmissionPolicy", "", vapName)
			if vap == nil {
				t.Fatalf("expected ValidatingAdmissionPolicy/%s when imagePolicy.enabled=true in ai profile", vapName)
			}
			raw, _ := vap.MarshalJSON()
			s := string(raw)
			for _, want := range []string{
				"'harbor.example.com/', 'nvcr.io/'",
				":latest",
				"@sha256:",
			} {
				if !strings.Contains(s, want) {
					t.Errorf("%s missing expected expression fragment %q", vapName, want)
				}
			}
			if vapName == "testrel-workspace-devbox-image-policy" {
				for _, want := range []string{"devbox.scclabs.dev", "devboxes", "object.spec.image"} {
					if !strings.Contains(s, want) {
						t.Errorf("%s missing expected DevBox fragment %q", vapName, want)
					}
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

		// Enabled in basic profile: image-policy & workload-image-policy render, devbox-image-policy is omitted.
		basicImgObjs, _ := renderChart(t, "workspace-system",
			"--set", "profile=basic",
			"--set", "admissionPolicy.imagePolicy.enabled=true",
			"--set", "admissionPolicy.imagePolicy.allowedRegistries={harbor.example.com/}",
			"--set", "admissionPolicy.imagePolicy.forbidLatestTag=true",
		)
		assertUniqueResources(t, basicImgObjs)
		for _, want := range []string{
			"testrel-workspace-image-policy",
			"testrel-workspace-workload-image-policy",
		} {
			if findObject(basicImgObjs, "ValidatingAdmissionPolicy", "", want) == nil {
				t.Errorf("basic profile with imagePolicy.enabled=true must render %s", want)
			}
		}
		if findObject(basicImgObjs, "ValidatingAdmissionPolicy", "", "testrel-workspace-devbox-image-policy") != nil {
			t.Error("basic profile must omit devbox-image-policy")
		}
		for _, omittedBinding := range []string{
			"testrel-workspace-devbox-image-policy-binding",
			"testrel-workspace-devbox-image-policy-legacy-binding",
		} {
			if findObject(basicImgObjs, "ValidatingAdmissionPolicyBinding", "", omittedBinding) != nil {
				t.Errorf("basic profile must omit %s", omittedBinding)
			}
		}

		// legacyWorkspaceLabelBinding=false omits legacy image-policy bindings (including devbox-image-policy).
		noLegacyObjs, _ := renderChart(t, "workspace-system",
			"--set", "admissionPolicy.imagePolicy.enabled=true",
			"--set", "admissionPolicy.imagePolicy.forbidLatestTag=true",
			"--set", "admissionPolicy.legacyWorkspaceLabelBinding=false",
		)
		assertUniqueResources(t, noLegacyObjs)
		for _, legacyBinding := range []string{
			"testrel-workspace-image-policy-legacy-binding",
			"testrel-workspace-workload-image-policy-legacy-binding",
			"testrel-workspace-devbox-image-policy-legacy-binding",
		} {
			if findObject(noLegacyObjs, "ValidatingAdmissionPolicyBinding", "", legacyBinding) != nil {
				t.Errorf("expected %s omitted when legacyWorkspaceLabelBinding=false", legacyBinding)
			}
		}
		if imgVAP := findObject(noLegacyObjs, "ValidatingAdmissionPolicy", "", "testrel-workspace-image-policy"); imgVAP == nil {
			t.Fatal("expected image-policy when forbidLatestTag=true alone")
		} else {
			validations, _, _ := unstructured.NestedSlice(imgVAP.Object, "spec", "validations")
			if len(validations) != 1 {
				t.Errorf("expected 1 validation when only forbidLatestTag=true, got %d", len(validations))
			}
		}

		// Misconfiguration: enabled=true with empty allowedRegistries and forbidLatestTag=false must fail.
		if _, err := exec.LookPath("helm"); err == nil {
			chartDir := filepath.Join("..", "..", "charts", "workspace")
			out, err := exec.Command("helm", "template", "testrel", chartDir,
				"--namespace", "workspace-system",
				"--set", "admissionPolicy.imagePolicy.enabled=true",
			).CombinedOutput()
			if err == nil {
				t.Fatalf("expected misconfigured imagePolicy (no registries and forbidLatestTag=false) to fail helm template, got:\n%s", string(out))
			}

			// Invalid registry prefix containing single quote must fail.
			outQuote, errQuote := exec.Command("helm", "template", "testrel", chartDir,
				"--namespace", "workspace-system",
				"--set", "admissionPolicy.imagePolicy.enabled=true",
				"--set", "admissionPolicy.imagePolicy.allowedRegistries={bad'reg/}",
			).CombinedOutput()
			if errQuote == nil {
				t.Fatalf("expected invalid registry prefix with single quote to fail helm template, got:\n%s", string(outQuote))
			}

			// Invalid registry prefix containing backslash must fail.
			outBackslash, errBackslash := exec.Command("helm", "template", "testrel", chartDir,
				"--namespace", "workspace-system",
				"--set", "admissionPolicy.imagePolicy.enabled=true",
				"--set-json", `admissionPolicy.imagePolicy.allowedRegistries=["bad\\reg/"]`,
			).CombinedOutput()
			if errBackslash == nil {
				t.Fatalf("expected invalid registry prefix with backslash to fail helm template, got:\n%s", string(outBackslash))
			}
			if !strings.Contains(string(outBackslash), "backslashes") {
				t.Errorf("expected backslash rejection error message, got:\n%s", string(outBackslash))
			}
		}

		// --reuse-values safety: admissionPolicy.imagePolicy=null renders cleanly.
		nullObjs, _ := renderChart(t, "workspace-system", "--set", "admissionPolicy.imagePolicy=null")
		assertUniqueResources(t, nullObjs)
	})

	t.Run("prometheus-rules-disabled-default-and-enabled-alerts", func(t *testing.T) {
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
			"workspace_registry_robot_expiry_seconds < 86400",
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

		// --reuse-values safety: prometheus.rules=null (upgrade from 0.23.0) renders cleanly.
		nullObjs, _ := renderChart(t, "workspace-system", "--set", "prometheus.rules=null")
		assertUniqueResources(t, nullObjs)
	})

	t.Run("tenant-policy-mig-gate-devbox-max-exec-time-and-v024-rbac", func(t *testing.T) {
		// Default (webhook.enabled=false): tenant-policy does not reference variables.hasMIGGranted,
		// and devbox-hardening-policy allows kueue.x-k8s.io/max-exec-time-seconds.
		defObjs, _ := renderChart(t, "workspace-system")
		assertUniqueResources(t, defObjs)

		dep := findObject(defObjs, "Deployment", "workspace-system", "testrel-workspace-controller-manager")
		if dep == nil {
			t.Fatal("expected controller-manager Deployment")
		}
		if got := dep.GetLabels()["workspace.scclabs.dev/dependency-version"]; got != "0.24.0" {
			t.Errorf("Deployment dependency-version = %q, want 0.24.0", got)
		}

		noWHTenant := findObject(defObjs, "ValidatingAdmissionPolicy", "", "testrel-workspace-tenant-policy")
		if noWHTenant == nil {
			t.Fatal("expected tenant-policy")
		}
		noWHRaw, _ := noWHTenant.MarshalJSON()
		if strings.Contains(string(noWHRaw), "variables.hasMIGGranted") {
			t.Error("tenant-policy must not accept variables.hasMIGGranted when webhook.enabled=false")
		}

		devboxHardening := findObject(defObjs, "ValidatingAdmissionPolicy", "", "testrel-workspace-devbox-hardening-policy")
		if devboxHardening == nil {
			t.Fatal("expected devbox-hardening-policy")
		}
		if dbRaw, _ := devboxHardening.MarshalJSON(); !strings.Contains(string(dbRaw), "kueue.x-k8s.io/max-exec-time-seconds") {
			t.Error("devbox-hardening-policy must allow kueue.x-k8s.io/max-exec-time-seconds")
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
		vars, _, _ := unstructured.NestedSlice(whTenant.Object, "spec", "variables")
		var checkedCNI, checkedMIG bool
		for _, rawVar := range vars {
			v, ok := rawVar.(map[string]any)
			if !ok {
				continue
			}
			name, _, _ := unstructured.NestedString(v, "name")
			expr, _, _ := unstructured.NestedString(v, "expression")
			switch name {
			case "hasCNIGranted":
				checkedCNI = true
				if !strings.Contains(expr, "variables.nsWebhookMutated") {
					t.Errorf("hasCNIGranted must require variables.nsWebhookMutated, got: %s", expr)
				}
			case "hasMIGGranted":
				checkedMIG = true
				if !strings.Contains(expr, "variables.nsWebhookMutated") {
					t.Errorf("hasMIGGranted must require variables.nsWebhookMutated, got: %s", expr)
				}
			}
		}
		if !checkedCNI || !checkedMIG {
			t.Errorf("expected both hasCNIGranted (%v) and hasMIGGranted (%v) variables in tenant-policy", checkedCNI, checkedMIG)
		}

		// Default manager-role includes events.k8s.io, limitranges, topologies, and namespaceaccesses.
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

		// Minimal network-only manager-role keeps events.k8s.io but prunes limitranges, topologies, and namespaceaccesses.
		netObjs, _ := renderChart(t, "workspace-system",
			"--set", "controllers.workspace=false",
			"--set", "controllers.resourcePool=false",
			"--set", "controllers.quota=false",
			"--set", "controllers.queue=false",
			"--set", "controllers.access=false",
			"--set", "controllers.registry=false",
			"--set", "controllers.observability=false",
			"--set", "controllers.network=true",
		)
		netCR := findObject(netObjs, "ClusterRole", "", "testrel-workspace-manager-role")
		if netCR == nil {
			t.Fatal("expected network-only manager-role")
		}
		netCRRaw, _ := netCR.MarshalJSON()
		netCRStr := string(netCRRaw)
		if !strings.Contains(netCRStr, `"events.k8s.io"`) {
			t.Errorf("minimal network manager-role must retain events.k8s.io events permission: %s", netCRStr)
		}
		for _, forbid := range []string{`"limitranges"`, `"topologies"`, `"namespaceaccesses"`} {
			if strings.Contains(netCRStr, forbid) {
				t.Errorf("minimal network manager-role must omit %s: %s", forbid, netCRStr)
			}
		}

		// Standalone quota-only gets limitranges without topologies or namespaceaccesses.
		quotaObjs, _ := renderChart(t, "workspace-system",
			"--set", "controllers.workspace=false",
			"--set", "controllers.resourcePool=false",
			"--set", "controllers.network=false",
			"--set", "controllers.queue=false",
			"--set", "controllers.access=false",
			"--set", "controllers.registry=false",
			"--set", "controllers.observability=false",
			"--set", "controllers.quota=true",
		)
		quotaCR := findObject(quotaObjs, "ClusterRole", "", "testrel-workspace-manager-role")
		if quotaCR == nil {
			t.Fatal("expected quota-only manager-role")
		}
		quotaCRRaw, _ := quotaCR.MarshalJSON()
		quotaCRStr := string(quotaCRRaw)
		if !strings.Contains(quotaCRStr, `"limitranges"`) {
			t.Errorf("quota-only manager-role must include limitranges: %s", quotaCRStr)
		}
		for _, forbid := range []string{`"topologies"`, `"namespaceaccesses"`} {
			if strings.Contains(quotaCRStr, forbid) {
				t.Errorf("quota-only manager-role must omit %s: %s", forbid, quotaCRStr)
			}
		}

		// ResourcePool without Kueue omits topologies.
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
