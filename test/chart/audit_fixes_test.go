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
)

func TestAuditFixes_AgentRunnerRBACAndVAPAndDevBoxDecoupling(t *testing.T) {
	objs, _ := renderChart(t, "workspace-system",
		"--set", "integrations.devbox.enabled=true",
		"--set", "admissionPolicy.requireDevBoxInstanceTypeAndQueue=false",
	)

	// CRIT-02: workspace-agent-runner-core must restrict */scale to read-only ["get"].
	var foundScaleRule bool
	for _, obj := range objs {
		if obj.GetKind() != "ClusterRole" || obj.GetName() != "workspace-agent-runner-core" {
			continue
		}
		rules, _, _ := unstructured.NestedSlice(obj.Object, "rules")
		for _, r := range rules {
			rm, _ := r.(map[string]any)
			resList, _, _ := unstructured.NestedStringSlice(rm, "resources")
			verbs, _, _ := unstructured.NestedStringSlice(rm, "verbs")
			if slices.Contains(resList, "deployments/scale") {
				foundScaleRule = true
				for _, bad := range []string{"update", "patch", "delete", "create"} {
					if slices.Contains(verbs, bad) {
						t.Fatalf("workspace-agent-runner-core must not grant %q on */scale, got verbs=%v", bad, verbs)
					}
				}
			}
		}
	}
	if !foundScaleRule {
		t.Fatal("expected deployments/scale rule in workspace-agent-runner-core")
	}

	// Pod-centric decoupling: devbox-hardening-policy is retired because devbox-system
	// is no longer globally trusted; Pod-level tenant-policy and pod-hardening-policy
	// enforce -rootdisk/-docker PVC ownership, runtimeClassName, and NRI guards directly.
	var foundPodHardening, foundAgentGuard, foundTenant, foundKueueWorkload bool
	for _, obj := range objs {
		if obj.GetKind() != "ValidatingAdmissionPolicy" {
			continue
		}
		name := obj.GetName()
		vals, _, _ := unstructured.NestedSlice(obj.Object, "spec", "validations")
		var allExpr strings.Builder
		for _, v := range vals {
			vm, _ := v.(map[string]any)
			expr, _ := vm["expression"].(string)
			allExpr.WriteString(expr)
			allExpr.WriteByte('\n')
		}
		joined := allExpr.String()

		switch {
		case strings.HasSuffix(name, "-devbox-hardening-policy"):
			t.Fatalf("legacy %s must not be rendered (replaced by Pod-level tenant-policy + pod-hardening-policy)", name)
		case strings.HasSuffix(name, "-pod-hardening-policy"):
			foundPodHardening = true
			for _, needle := range []string{"devbox.scclabs.dev/", "docker.nri.scclabs.dev/", "resview.nri.scclabs.dev/"} {
				if !strings.Contains(joined, needle) {
					t.Fatalf("pod-hardening-policy missing %q guard", needle)
				}
			}
		case strings.HasSuffix(name, "-agent-guard-policy"):
			foundAgentGuard = true
			for _, needle := range []string{"automountServiceAccountToken", "ephemeral", "secretKeyRef", "parallelism", "completions"} {
				if !strings.Contains(joined, needle) {
					t.Fatalf("agent-guard-policy missing %q guard", needle)
				}
			}
		case strings.HasSuffix(name, "-tenant-policy"):
			foundTenant = true
			for _, needle := range []string{
				"workspace.scclabs.dev/instance-type",
				"kueue.x-k8s.io/queue-name",
				"kueue.x-k8s.io/local-queue-name",
				"-rootdisk",
				"-docker",
				"runtimeClassName",
			} {
				if !strings.Contains(joined, needle) {
					t.Fatalf("tenant-policy missing %q guard", needle)
				}
			}
		case strings.HasSuffix(name, "-kueue-workload-policy"):
			foundKueueWorkload = true
		}
	}
	if !foundPodHardening || !foundAgentGuard || !foundTenant || !foundKueueWorkload {
		t.Fatalf("missing expected VAPs: podHardening=%v agentGuard=%v tenant=%v kueueWorkload=%v",
			foundPodHardening, foundAgentGuard, foundTenant, foundKueueWorkload)
	}
}

func TestAuditFixes_NullAdmissionPolicyAndShardRBACAndZeroAPF(t *testing.T) {
	// MED-07: --set admissionPolicy=null must NOT fail-open tenant security or image policy.
	objsNull, _ := renderChart(t, "workspace-system", "--set", "admissionPolicy=null")
	var hasTenant, hasImage bool
	for _, obj := range objsNull {
		if obj.GetKind() != "ValidatingAdmissionPolicy" {
			continue
		}
		if strings.HasSuffix(obj.GetName(), "-tenant-policy") {
			hasTenant = true
		}
		if strings.HasSuffix(obj.GetName(), "-image-policy") {
			hasImage = true
		}
	}
	if !hasTenant || !hasImage {
		t.Fatalf("admissionPolicy=null must still render tenant-policy (%v) and image-policy (%v)", hasTenant, hasImage)
	}

	// MED-07: Explicit 0 on agentAPF numeric fields (e.g. lendablePercent=0) must not fall back to default.
	objsAPF, _ := renderChart(t, "workspace-system",
		"--set", "admissionPolicy.agentAPF.enabled=true",
		"--set", "admissionPolicy.agentAPF.namespaces[0]=team-a",
		"--set", "admissionPolicy.agentAPF.lendablePercent=0",
	)
	var checkedAPF bool
	for _, obj := range objsAPF {
		if obj.GetKind() == "PriorityLevelConfiguration" {
			v, found, err := unstructured.NestedFieldNoCopy(obj.Object, "spec", "limited", "lendablePercent")
			if err != nil || !found {
				t.Fatalf("expected lendablePercent field present, got found=%v err=%v obj=%+v", found, err, obj.Object)
			}
			switch n := v.(type) {
			case int64:
				if n != 0 {
					t.Fatalf("expected lendablePercent=0 preserved, got %d", n)
				}
			case float64:
				if n != 0 {
					t.Fatalf("expected lendablePercent=0 preserved, got %v", n)
				}
			default:
				t.Fatalf("unexpected numeric type for lendablePercent: %T (%v)", v, v)
			}
			checkedAPF = true
		}
	}
	if !checkedAPF {
		t.Fatal("expected PriorityLevelConfiguration rendered when agentAPF.enabled=true")
	}

	// MED-07: manager.mode=workspace-shard must NOT grant write verbs on nodes, resourcepools, or instancetypes.
	objsShard, _ := renderChart(t, "workspace-system", "--set", "manager.mode=workspace-shard")
	for _, obj := range objsShard {
		if obj.GetKind() != "ClusterRole" || !strings.HasSuffix(obj.GetName(), "-manager-role") {
			continue
		}
		rules, _, _ := unstructured.NestedSlice(obj.Object, "rules")
		for _, r := range rules {
			rm, _ := r.(map[string]any)
			resList, _, _ := unstructured.NestedStringSlice(rm, "resources")
			verbs, _, _ := unstructured.NestedStringSlice(rm, "verbs")
			for _, restricted := range []string{"nodes", "resourcepools", "instancetypes"} {
				if slices.Contains(resList, restricted) {
					for _, writeVerb := range []string{"create", "update", "patch", "delete"} {
						if slices.Contains(verbs, writeVerb) {
							t.Fatalf("workspace-shard manager-role must not grant %q on %q (verbs=%v)", writeVerb, restricted, verbs)
						}
					}
				}
			}
		}
	}
}
