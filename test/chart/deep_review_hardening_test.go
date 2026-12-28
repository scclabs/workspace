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
	"strings"
	"testing"
)

func TestDeepReviewHardening_VAPsRBACNetworkPolicyAndConfigMap(t *testing.T) {
	// Render with full ecosystem integrations to verify all VAP, RBAC, NetworkPolicy, and ConfigMap hardening.
	objs, _ := renderChart(t, "workspace-system",
		"--set", "webhook.enabled=true",
		"--set", "certManager.enabled=true",
		"--set", "integrations.devbox.enabled=true",
		"--set", "integrations.inference.enabled=true",
		"--set", "integrations.lws.enabled=true",
		"--set", "integrations.agents.enabled=true",
		"--set", "integrations.kubeflow.enabled=true",
		"--set", "integrations.multus.enabled=true",
		"--set", "admissionPolicy.forbiddenCNIAnnotations[0]=custom.cni.io/static-ip",
		"--set", "networkPolicy.enabled=true",
		"--set", "networkPolicy.metricsNamespaceSelector.monitoring=prometheus",
	)

	// C-01 / H-01 / H-02 / M-03 on tenant-policy.
	tenantVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-tenant-policy")
	if tenantVAP == nil {
		t.Fatal("expected tenant-policy")
	}
	tenantRaw, _ := tenantVAP.MarshalJSON()
	tenantStr := string(tenantRaw)
	for _, want := range []string{
		"security.workspace.scclabs.dev/agent-kubeapi",
		"devbox.scclabs.dev/",
		"inference.scclabs.dev/",
		"kueue.x-k8s.io/workload",
		"workspace.scclabs.dev/queue-class",
		"custom.cni.io/static-ip",
		"cni.projectcalico.org/",
		"whereabouts.cni.cncf.io/",
		"k8s.ovn.org/",
		"ipam.spidernet.io/",
		"volumeClaimTemplate.spec.dataSource",
	} {
		if !strings.Contains(tenantStr, want) {
			t.Errorf("tenant-policy missing %q", want)
		}
	}

	// C-01 / C-02 / H-02 / M-02 / M-03 on job-helper-policy & crd-workload-policy.
	helperVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-job-helper-policy")
	if helperVAP == nil {
		t.Fatal("expected job-helper-policy")
	}
	helperRaw, _ := helperVAP.MarshalJSON()
	helperStr := string(helperRaw)
	if strings.Contains(helperStr, "object.kind != 'LeaderWorkerSet'") {
		t.Error("job-helper-policy must not contain dead LeaderWorkerSet branch")
	}
	for _, want := range []string{
		"volumeClaimTemplates",
		"trainer.kubeflow.org/",
		"workspace.scclabs.dev/queue-class",
	} {
		if !strings.Contains(helperStr, want) {
			t.Errorf("job-helper-policy missing %q", want)
		}
	}

	// Schema-agnostic Kueue IR enforcement: crd-workload-policy is retired and replaced
	// by kueue-workload-policy on kueue.x-k8s.io/Workload alongside core job-helper-policy.
	if findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-crd-workload-policy") != nil {
		t.Fatal("legacy crd-workload-policy must not be rendered")
	}
	kwVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-kueue-workload-policy")
	if kwVAP == nil {
		t.Fatal("expected kueue-workload-policy")
	}
	kwRaw, _ := kwVAP.MarshalJSON()
	kwStr := string(kwRaw)
	for _, want := range []string{
		"kueue.x-k8s.io",
		"WorkloadPriorityClass",
		"workspace.scclabs.dev/",
		"security.workspace.scclabs.dev/",
		"workspace.scclabs.dev/queue-class",
		"kueue.x-k8s.io/podset",
	} {
		if !strings.Contains(kwStr, want) {
			t.Errorf("kueue-workload-policy missing %q", want)
		}
	}

	// Core batch/v1 workload-queue-policy enforces Job/CronJob priorityClassName alignment.
	wqVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-workload-queue-policy")
	if wqVAP == nil {
		t.Fatal("expected workload-queue-policy")
	}
	wqRaw, _ := wqVAP.MarshalJSON()
	if !strings.Contains(string(wqRaw), "dyn(object).spec.template.spec.priorityClassName") {
		t.Error("workload-queue-policy missing Job spec.template priorityClassName extraction")
	}

	// H-02 / H-03 on agent-guard-policy.
	agentVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-agent-guard-policy")
	if agentVAP == nil {
		t.Fatal("expected agent-guard-policy")
	}
	agentRaw, _ := agentVAP.MarshalJSON()
	agentStr := string(agentRaw)
	for _, want := range []string{
		"variables.podTemplateLabels[?'workspace.scclabs.dev/agent-owner-pod']",
		"volumeClaimTemplates",
		"dataSourceRef",
	} {
		if !strings.Contains(agentStr, want) {
			t.Errorf("agent-guard-policy missing %q", want)
		}
	}
	if strings.Contains(agentStr, "variables.oldOwner == ''") {
		t.Error("agent-guard-policy must not allow ws-agent-runner to modify/delete non-agent Services or ConfigMaps")
	}

	// H-02 on secret-policy (PVC dataSource/dataSourceRef cloning guard).
	secVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-secret-policy")
	if secVAP == nil {
		t.Fatal("expected secret-policy")
	}
	secRaw, _ := secVAP.MarshalJSON()
	secStr := string(secRaw)
	for _, want := range []string{"persistentvolumeclaims", "dataSource", "-rootdisk", "-docker"} {
		if !strings.Contains(secStr, want) {
			t.Errorf("secret-policy missing %q", want)
		}
	}

	// DevBox hardening is enforced directly on Pods in tenant-policy + pod-hardening-policy
	// (legacy devbox-hardening-policy is retired).
	if findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-devbox-hardening-policy") != nil {
		t.Fatal("legacy devbox-hardening-policy must not be rendered")
	}
	for _, want := range []string{
		"isDevBoxPod",
		"devBoxOwnerName",
		"net.ipv4.ping_group_range",
		"NET_BIND_SERVICE",
		"kueue-admitted",
	} {
		if !strings.Contains(tenantStr, want) {
			t.Errorf("tenant-policy missing DevBox/Kueue Pod-layer guard %q", want)
		}
	}

	// H-01 on workspace-platform ConfigMap (CNI prefixes & forbidden keys synced).
	cfgCM := findObject(objs, "ConfigMap", "workspace-system", "workspace-platform")
	if cfgCM == nil {
		t.Fatal("expected workspace-platform ConfigMap")
	}
	cfgRaw, _ := cfgCM.MarshalJSON()
	for _, want := range []string{"cni.projectcalico.org/", "ipam.spidernet.io/", "custom.cni.io/static-ip"} {
		if !strings.Contains(string(cfgRaw), want) {
			t.Errorf("workspace-platform ConfigMap missing %q", want)
		}
	}

	// M-04 on workspace-edit ClusterRole (aggregates view rules too).
	editCR := findObject(objs, "ClusterRole", "", "workspace-edit")
	if editCR == nil {
		t.Fatal("expected workspace-edit ClusterRole")
	}
	editRaw, _ := editCR.MarshalJSON()
	if !strings.Contains(string(editRaw), "aggregate-to-view") {
		t.Error("workspace-edit ClusterRole must aggregate aggregate-to-view")
	}

	// M-13 on NetworkPolicy metricsNamespaceSelector.
	np := findObject(objs, "NetworkPolicy", "workspace-system", "testrel-workspace-allow-metrics-traffic")
	if np == nil {
		t.Fatal("expected allow-metrics-traffic NetworkPolicy")
	}
	npRaw, _ := np.MarshalJSON()
	if !strings.Contains(string(npRaw), `"monitoring":"prometheus"`) {
		t.Errorf("allow-metrics-traffic NetworkPolicy missing custom metricsNamespaceSelector, got: %s", string(npRaw))
	}

	// H-05 on standalone manager.mode=global with sharding enabled.
	globalObjs, _ := renderChart(t, "workspace-system",
		"--set", "manager.mode=global",
		"--set", "manager.sharding.enabled=true",
		"--set", "manager.sharding.shardCount=4",
		"--set", "integrations.cilium.enabled=true",
		"--set", "integrations.gatewayAPI.enabled=true",
		"--set", "platform.config.gateway.name=gw",
		"--set", "platform.config.gateway.namespace=gw-ns",
		"--set", "platform.config.ingress.domain=dev.example.com",
	)
	mgrRole := findObject(globalObjs, "ClusterRole", "", "testrel-workspace-manager-role")
	if mgrRole == nil {
		t.Fatal("expected manager-role in standalone mode=global with sharding")
	}
	roleRaw, _ := mgrRole.MarshalJSON()
	for _, want := range []string{"resourcequotas", "ciliumnetworkpolicies", "localqueues", "rolebindings", "referencegrants"} {
		if !strings.Contains(string(roleRaw), want) {
			t.Errorf("standalone mode=global sharded manager-role missing ShardRebalancer resource %q", want)
		}
	}
}
