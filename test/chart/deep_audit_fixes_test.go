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
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"
)

func mustYAML(t *testing.T, obj *unstructured.Unstructured) string {
	t.Helper()
	b, err := yaml.Marshal(obj.Object)
	if err != nil {
		t.Fatalf("yaml.Marshal(%s/%s): %v", obj.GetKind(), obj.GetName(), err)
	}
	return string(b)
}

func hasClusterRoleRule(obj *unstructured.Unstructured, apiGroup, resource, verb string) bool {
	rules, _, _ := unstructured.NestedSlice(obj.Object, "rules")
	for _, raw := range rules {
		rm, _ := raw.(map[string]any)
		groups, _, _ := unstructured.NestedStringSlice(rm, "apiGroups")
		resources, _, _ := unstructured.NestedStringSlice(rm, "resources")
		verbs, _, _ := unstructured.NestedStringSlice(rm, "verbs")
		if slices.Contains(groups, apiGroup) && slices.Contains(resources, resource) && slices.Contains(verbs, verb) {
			return true
		}
	}
	return false
}

func TestDeepAudit_C01_ManagerRoleKueueReadRBACForWebhookModes(t *testing.T) {
	// C-01a: manager.mode=webhook with kueue.enabled=true must grant kueue.x-k8s.io/{workloads,resourceflavors} get/list/watch.
	objsWH, _ := renderChart(t, "workspace-system",
		"--set", "manager.mode=webhook",
		"--set", "webhook.enabled=true",
		"--set", "webhook.caBundle=dGVzdA==",
		"--set", "kueue.enabled=true",
	)
	roleWH := findObject(objsWH, "ClusterRole", "", "testrel-workspace-manager-role")
	if roleWH == nil {
		t.Fatal("expected manager-role in mode=webhook")
	}
	for _, res := range []string{"workloads", "resourceflavors"} {
		if !hasClusterRoleRule(roleWH, "kueue.x-k8s.io", res, "get") ||
			!hasClusterRoleRule(roleWH, "kueue.x-k8s.io", res, "list") {
			t.Fatalf("C-01: manager-role in mode=webhook missing kueue.x-k8s.io/%s read RBAC", res)
		}
	}

	// C-01b: in-process webhook with resourcePool.enabled=false must still grant kueue.x-k8s.io/workloads read RBAC.
	objsNoRP, _ := renderChart(t, "workspace-system",
		"--set", "resourcePool.enabled=false",
		"--set", "webhook.enabled=true",
		"--set", "webhook.caBundle=dGVzdA==",
		"--set", "kueue.enabled=true",
	)
	roleNoRP := findObject(objsNoRP, "ClusterRole", "", "testrel-workspace-manager-role")
	if roleNoRP == nil {
		t.Fatal("expected manager-role when resourcePool.enabled=false")
	}
	if !hasClusterRoleRule(roleNoRP, "kueue.x-k8s.io", "workloads", "list") {
		t.Fatal("C-01: manager-role with in-process webhook & resourcePool.enabled=false missing kueue.x-k8s.io/workloads list RBAC")
	}
}

func TestDeepAudit_H02_DedicatedWebhookPreservesGlobalAndShardMode(t *testing.T) {
	for _, mode := range []string{"global", "workspace-shard"} {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "manager.mode="+mode,
			"--set", "webhook.enabled=true",
			"--set", "webhook.caBundle=dGVzdA==",
			"--set", "webhook.deployment.dedicated=true",
		)
		dep := findObject(objs, "Deployment", "workspace-system", "testrel-workspace-controller-manager")
		if dep == nil {
			t.Fatalf("H-02: expected controller-manager Deployment for mode=%s", mode)
		}
		containers, _, _ := unstructured.NestedSlice(dep.Object, "spec", "template", "spec", "containers")
		if len(containers) == 0 {
			t.Fatalf("H-02: expected container in Deployment for mode=%s", mode)
		}
		args, _, _ := unstructured.NestedStringSlice(containers[0].(map[string]any), "args")
		wantArg := "--mode=" + mode
		if !slices.Contains(args, wantArg) {
			t.Fatalf("H-02: mode=%s with dedicatedWebhook=true overwrote --mode: args=%v (want %s)", mode, args, wantArg)
		}
	}
}

func TestDeepAudit_H07_H08_H09_M04_VAPAndRBACHardening(t *testing.T) {
	objs, _ := renderChart(t, "workspace-system",
		"--set", "webhook.enabled=true",
		"--set", "webhook.caBundle=dGVzdA==",
		"--set", "webhook.failurePolicy=Ignore",
		"--set", "integrations.devbox.enabled=true",
		"--set", "integrations.overlayNRI.enabled=true",
		"--set", "integrations.gatewayAPI.enabled=true",
		"--set", "platform.config.ingress.domain=apps.example.com",
		"--set", "platform.config.gateway.name=platform-gw",
		"--set", "platform.config.gateway.namespace=gateway-system",
		"--set", "admissionPolicy.exemptNamespaceLabelKeys[0]=custom.org/exempt",
	)

	// H-07: agent-guard-policy must fail closed when variables.callerPod == ''.
	agentVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-agent-guard-policy")
	if agentVAP == nil {
		t.Fatal("expected agent-guard-policy")
	}
	agentYAML := mustYAML(t, agentVAP)
	if strings.Contains(agentYAML, "variables.callerPod == '' ||") {
		t.Fatal("H-07: agent-guard-policy must not short-circuit allow when callerPod is empty")
	}
	if !strings.Contains(agentYAML, "variables.callerPod != ''") {
		t.Fatal("H-07: agent-guard-policy must require non-empty callerPod")
	}

	// H-08: workload-queue-policy & kueue-workload-policy must allowlist ws-* PriorityClasses.
	for _, suffix := range []string{"workload-queue-policy", "kueue-workload-policy"} {
		vap := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-"+suffix)
		if vap == nil {
			t.Fatalf("expected %s", suffix)
		}
		y := mustYAML(t, vap)
		if !strings.Contains(y, "['ws-serving', 'ws-interactive', 'ws-batch', 'ws-spot']") {
			t.Fatalf("H-08: %s must allowlist ws-* PriorityClasses", suffix)
		}
	}

	// H-09: webhook.failurePolicy=Ignore must NOT trust webhook stamps in tenant-policy.
	tenantIgnoreVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-tenant-policy")
	if tenantIgnoreVAP == nil {
		t.Fatal("expected tenant-policy")
	}
	tenantIgnoreYAML := mustYAML(t, tenantIgnoreVAP)
	if strings.Contains(tenantIgnoreYAML, "name: nsWebhookMutated\n") ||
		strings.Contains(tenantIgnoreYAML, "name: hasKueueAdmitted\n") ||
		strings.Contains(tenantIgnoreYAML, "name: hasCNIGranted\n") ||
		strings.Contains(tenantIgnoreYAML, "name: hasMIGGranted\n") {
		t.Fatal("H-09: tenant-policy must not trust webhook stamps when webhook.failurePolicy=Ignore")
	}
	// M-04: ephemeralContainers seccompProfile check present in tenant-policy.
	if !strings.Contains(tenantIgnoreYAML, "ec.securityContext.seccompProfile") {
		t.Fatal("M-04: tenant-policy must validate seccompProfile on ephemeralContainers")
	}

	// M-04: workload-hardening-policy must check oldObject on UPDATE so NRI annotations cannot be stripped.
	whp := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-workload-hardening-policy")
	if whp == nil {
		t.Fatal("expected workload-hardening-policy")
	}
	whpYAML := mustYAML(t, whp)
	if !strings.Contains(whpYAML, "!variables.isUpdate || !has(oldObject.metadata.annotations)") {
		t.Fatal("M-04: workload-hardening-policy must guard against stripping NRI annotations on UPDATE")
	}

	// M-04: secret-policy has not-deleting matchCondition and excludes -registry from devbox-system allowance.
	sp := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-secret-policy")
	if sp == nil {
		t.Fatal("expected secret-policy")
	}
	spYAML := mustYAML(t, sp)
	if !strings.Contains(spYAML, "name: not-deleting") || !strings.Contains(spYAML, "endsWith('-registry')") {
		t.Fatal("M-04: secret-policy must include not-deleting matchCondition and exclude -registry for devbox-system")
	}

	// M-04: httproute-policy trims authSecret.
	hrp := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-httproute-policy")
	if hrp == nil {
		t.Fatal("expected httproute-policy")
	}
	if !strings.Contains(mustYAML(t, hrp), ".trim()") {
		t.Fatal("M-04: httproute-policy must trim auth.scclabs.dev/secret")
	}

	// M-04: namespace-label-guard protects pod-security.kubernetes.io/* and custom exemptNamespaceLabelKeys.
	nlg := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-namespace-label-guard")
	if nlg == nil {
		t.Fatal("expected namespace-label-guard")
	}
	nlgYAML := mustYAML(t, nlg)
	if !strings.Contains(nlgYAML, "pod-security.kubernetes.io/") || !strings.Contains(nlgYAML, "'custom.org/exempt'") {
		t.Fatal("M-04: namespace-label-guard must protect pod-security.kubernetes.io/* and configured exemptNamespaceLabelKeys")
	}

	// M-04: workspace-admin aggregates aggregate-to-view: "true".
	wsAdmin := findObject(objs, "ClusterRole", "", "workspace-admin")
	if wsAdmin == nil {
		t.Fatal("expected ClusterRole/workspace-admin")
	}
	if !strings.Contains(mustYAML(t, wsAdmin), "workspace.scclabs.dev/aggregate-to-view: \"true\"") {
		t.Fatal("M-04: ClusterRole/workspace-admin must aggregate workspace.scclabs.dev/aggregate-to-view=true")
	}
}
