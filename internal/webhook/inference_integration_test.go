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

package webhook

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

func TestInferenceIntegration_ControllerOwnerEPPAndConfusedDeputyGuard(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "infra-llm",
			Labels: map[string]string{
				naming.LabelWorkspace:          "infra-llm",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "infra-llm"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue: naming.OndemandQueueName,
			},
		},
	}
	itGPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-5090-1x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("15"),
			Memory:   resource.MustParse("123Gi"),
			GPU:      1,
			GPUModel: "RTX-5090",
		},
	}
	itGPU2 := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-h20-4x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("48"),
			Memory:   resource.MustParse("384Gi"),
			GPU:      4,
			GPUModel: "NVIDIA-H20",
		},
	}
	eppRS := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "qwen3-32b-epp-7f8d9",
			Namespace: "infra-llm",
			UID:       types.UID("epp-rs-uid-1"),
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, itGPU, itGPU2, eppRS).Build()

	cfgEnabled := newPlatformLoaderForTest(t, s, `
integrations:
  inference: true
security:
  trustedControllerNamespaces:
    - kube-system
    - kueue-system
    - inference-system
    - lws-system
  reservedSecretNames:
    - workspace-registry-pull
`)
	cfgDisabled := newPlatformLoaderForTest(t, s, `
security:
  trustedControllerNamespaces:
    - kube-system
    - kueue-system
`)

	trustedPrefixes := BuildTrustedSAPrefixes("workspace-system", "workspace-controller-manager", nil)

	wmEnabled := &WorkloadMutator{
		Client:              c,
		Config:              cfgEnabled,
		KueueEnabled:        true,
		EnabledIntegrations: map[string]bool{"inference": true, "lws": true},
		TrustedSAPrefixes:   trustedPrefixes,
	}
	wmDisabled := &WorkloadMutator{
		Client:            c,
		Config:            cfgDisabled,
		KueueEnabled:      true,
		TrustedSAPrefixes: trustedPrefixes,
	}
	pmEnabled := &PodMutator{
		Client:              c,
		Decoder:             admission.NewDecoder(s),
		Config:              cfgEnabled,
		KueueEnabled:        true,
		EnabledIntegrations: map[string]bool{"inference": true, "lws": true},
		TrustedSAPrefixes:   trustedPrefixes,
	}

	inferenceSA := "system:serviceaccount:inference-system:inference-controller-manager"
	inferOwner := []any{
		map[string]any{
			"apiVersion": "inference.scclabs.dev/v1alpha1",
			"kind":       "InferenceDeployment",
			"name":       "qwen3-32b",
			"uid":        "ideploy-uid-1",
			"controller": true,
		},
	}

	makeDeployment := func(name string, podSpec map[string]any, topLabels, tmplLabels map[string]any, owners []any) map[string]any {
		meta := map[string]any{
			"name":      name,
			"namespace": "infra-llm",
		}
		if topLabels != nil {
			meta["labels"] = topLabels
		}
		if owners != nil {
			meta["ownerReferences"] = owners
		}
		tmplMeta := map[string]any{}
		if tmplLabels != nil {
			tmplMeta["labels"] = tmplLabels
		}
		return map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"metadata":   meta,
			"spec": map[string]any{
				"replicas": 1,
				"template": map[string]any{
					"metadata": tmplMeta,
					"spec":     podSpec,
				},
			},
		}
	}

	cleanPodSpec := map[string]any{
		"containers": []any{
			map[string]any{
				"name":  "engine",
				"image": "harbor.example.com/infra-llm/vllm:v0.9",
			},
		},
	}

	admit := func(wm *WorkloadMutator, op admissionv1.Operation, user string, obj, oldObj map[string]any) admission.Response {
		raw, err := json.Marshal(obj)
		if err != nil {
			t.Fatalf("marshal obj: %v", err)
		}
		req := admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: op,
				Namespace: "infra-llm",
				UserInfo:  authnv1.UserInfo{Username: user},
				Object:    runtime.RawExtension{Raw: raw},
			},
		}
		if oldObj != nil {
			oldRaw, err := json.Marshal(oldObj)
			if err != nil {
				t.Fatalf("marshal oldObj: %v", err)
			}
			req.OldObject = runtime.RawExtension{Raw: oldRaw}
		}
		return wm.Handle(context.Background(), req)
	}

	// inference compiles role workload labels onto top-level metadata and merges roles[].podLabels
	// (where workspace.scclabs.dev/instance-type lives) onto spec.template.metadata.labels.
	roleTopLabels := map[string]any{
		"app.kubernetes.io/managed-by":     "inference",
		"inference.scclabs.dev/deployment": "qwen3-32b",
		"inference.scclabs.dev/role":       "serving",
		"inference.scclabs.dev/revision":   "rev11111",
	}
	roleTmplLabels := map[string]any{
		"app.kubernetes.io/managed-by":     "inference",
		"inference.scclabs.dev/deployment": "qwen3-32b",
		"inference.scclabs.dev/role":       "serving",
		"inference.scclabs.dev/serving":    "true",
		"inference.scclabs.dev/revision":   "rev11111",
		naming.LabelInstanceType:           "gpu-5090-1x",
	}

	validDep := makeDeployment("qwen3-32b", cleanPodSpec, roleTopLabels, roleTmplLabels, inferOwner)

	// 1. Disabled integration: inference-system setting InferenceDeployment controller ownerRef MUST be denied.
	respDisabled := admit(wmDisabled, admissionv1.Create, inferenceSA, validDep, nil)
	if respDisabled.Allowed {
		t.Fatal("expected InferenceDeployment-owned Deployment to be denied when inference integration is disabled")
	}
	if respDisabled.Result == nil || !strings.Contains(respDisabled.Result.Message, "controller ownerReference InferenceDeployment/qwen3-32b") {
		t.Fatalf("unexpected deny message when disabled: %+v", respDisabled.Result)
	}

	// 2. Enabled integration: inference-system creating Deployment owned by InferenceDeployment
	//    (with workspace.scclabs.dev/instance-type in spec.roles[].podLabels -> template.metadata.labels)
	//    MUST be allowed and receive authoritative InstanceType resources, runtimeClassName, and Kueue queue/WPC.
	rawValidDep, _ := json.Marshal(validDep)
	respEnabled := admit(wmEnabled, admissionv1.Create, inferenceSA, validDep, nil)
	if !respEnabled.Allowed {
		t.Fatalf("expected InferenceDeployment-owned Deployment from inference-system to be allowed, got: %+v", respEnabled.Result)
	}
	patchedDepBytes := applyAdmissionPatches(t, rawValidDep, respEnabled)
	var patchedDep map[string]any
	if err := json.Unmarshal(patchedDepBytes, &patchedDep); err != nil {
		t.Fatalf("unmarshal patched Deployment: %v", err)
	}
	depLabels, _, _ := unstructured.NestedStringMap(patchedDep, "metadata", "labels")
	if depLabels[labelKueueQueueName] != naming.OndemandQueueName || depLabels[naming.LabelKueuePriorityClass] != naming.WorkloadPriorityOnDemand {
		t.Fatalf("expected default ondemand queue & ws-ondemand WPC on Deployment, got %+v", depLabels)
	}
	rc, _, _ := unstructured.NestedString(patchedDep, "spec", "template", "spec", "runtimeClassName")
	if rc != runtimeClassNVIDIA {
		t.Fatalf("expected runtimeClassName=%q on GPU Deployment, got %q", runtimeClassNVIDIA, rc)
	}
	containers, _, _ := unstructured.NestedSlice(patchedDep, "spec", "template", "spec", "containers")
	reqGPU, _, _ := unstructured.NestedString(containers[0].(map[string]any), "resources", "requests", "nvidia.com/gpu")
	if reqGPU != "1" {
		t.Fatalf("expected injected nvidia.com/gpu=1 on InferenceDeployment Deployment, got %q", reqGPU)
	}

	// 2b. Enabled integration: inference-system creating multi-node LeaderWorkerSet (groupSize >= 2)
	//     with BOTH leaderTemplate and workerTemplate MUST mutate both templates.
	validLWS := map[string]any{
		"apiVersion": "leaderworkerset.x-k8s.io/v1",
		"kind":       "LeaderWorkerSet",
		"metadata": map[string]any{
			"name":            "qwen3-32b-lws",
			"namespace":       "infra-llm",
			"ownerReferences": inferOwner,
			"labels": map[string]any{
				"app.kubernetes.io/managed-by":     "inference",
				"inference.scclabs.dev/deployment": "qwen3-32b",
				"inference.scclabs.dev/role":       "decode",
				"inference.scclabs.dev/revision":   "rev11111",
			},
		},
		"spec": map[string]any{
			"replicas": 1,
			"leaderWorkerTemplate": map[string]any{
				"size": 2,
				"leaderTemplate": map[string]any{
					"metadata": map[string]any{
						"labels": map[string]any{
							"inference.scclabs.dev/lws-node": "leader",
							"inference.scclabs.dev/serving":  "true",
							naming.LabelInstanceType:         "gpu-h20-4x",
						},
					},
					"spec": cleanPodSpec,
				},
				"workerTemplate": map[string]any{
					"metadata": map[string]any{
						"labels": map[string]any{
							"inference.scclabs.dev/lws-node": "worker",
							naming.LabelInstanceType:         "gpu-h20-4x",
						},
					},
					"spec": cleanPodSpec,
				},
			},
		},
	}
	rawLWS, _ := json.Marshal(validLWS)
	respLWS := admit(wmEnabled, admissionv1.Create, inferenceSA, validLWS, nil)
	if !respLWS.Allowed {
		t.Fatalf("expected InferenceDeployment-owned LeaderWorkerSet from inference-system to be allowed, got: %+v", respLWS.Result)
	}
	patchedLWSBytes := applyAdmissionPatches(t, rawLWS, respLWS)
	var patchedLWS map[string]any
	if err := json.Unmarshal(patchedLWSBytes, &patchedLWS); err != nil {
		t.Fatalf("unmarshal patched LWS: %v", err)
	}
	for _, tmplKey := range []string{"leaderTemplate", "workerTemplate"} {
		cs, _, _ := unstructured.NestedSlice(patchedLWS, "spec", "leaderWorkerTemplate", tmplKey, "spec", "containers")
		gotGPU, _, _ := unstructured.NestedString(cs[0].(map[string]any), "resources", "requests", "nvidia.com/gpu")
		if gotGPU != "4" {
			t.Fatalf("expected nvidia.com/gpu=4 injected onto LWS %s, got %q", tmplKey, gotGPU)
		}
	}

	// 2c. Enabled integration: inference-system rolling UPDATE (bumping inference.scclabs.dev/revision) MUST be allowed.
	updatedTopLabels := depLabelsMapAny(depLabels)
	updatedTopLabels["inference.scclabs.dev/revision"] = "rev22222"
	updatedTmplLabels := map[string]any{
		"app.kubernetes.io/managed-by":     "inference",
		"inference.scclabs.dev/deployment": "qwen3-32b",
		"inference.scclabs.dev/role":       "serving",
		"inference.scclabs.dev/serving":    "true",
		"inference.scclabs.dev/revision":   "rev22222",
		naming.LabelInstanceType:           "gpu-5090-1x",
	}
	updatedDep := makeDeployment("qwen3-32b", cleanPodSpec, updatedTopLabels, updatedTmplLabels, inferOwner)
	updatedDep["spec"].(map[string]any)["replicas"] = 2
	if resp := admit(wmEnabled, admissionv1.Update, inferenceSA, updatedDep, patchedDep); !resp.Allowed {
		t.Fatalf("expected InferenceDeployment-owned Deployment rolling UPDATE from inference-system to be allowed, got: %+v", resp.Result)
	}

	// 2d. Multi-node LWS chain: InferenceDeployment -> LeaderWorkerSet -> Leader StatefulSet (owned by LWS)
	//     and Worker StatefulSet (owned by Leader Pod) created by lws-controller-manager MUST be allowed.
	lwsSA := "system:serviceaccount:lws-system:lws-controller-manager"
	makeStatefulSet := func(name string, ownerRef map[string]any) map[string]any {
		return map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "StatefulSet",
			"metadata": map[string]any{
				"name":            name,
				"namespace":       "infra-llm",
				"labels":          roleTopLabels,
				"ownerReferences": []any{ownerRef},
			},
			"spec": map[string]any{
				"serviceName": name,
				"replicas":    int64(1),
				"selector":    map[string]any{"matchLabels": map[string]any{"app": name}},
				"template": map[string]any{
					"metadata": map[string]any{"labels": roleTmplLabels},
					"spec":     cleanPodSpec,
				},
			},
		}
	}
	lwsOwner := map[string]any{
		"apiVersion": "leaderworkerset.x-k8s.io/v1",
		"kind":       "LeaderWorkerSet",
		"name":       "qwen3-32b-lws",
		"uid":        "lws-uid-1",
		"controller": true,
	}
	leaderPodOwner := map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"name":       "qwen3-32b-lws-0",
		"uid":        "leader-pod-uid-1",
		"controller": true,
	}
	if resp := admit(wmEnabled, admissionv1.Create, lwsSA, makeStatefulSet("qwen3-32b-lws", lwsOwner), nil); !resp.Allowed {
		t.Fatalf("expected Leader StatefulSet owned by LeaderWorkerSet from lws-system to be allowed, got: %+v", resp.Result)
	}
	if resp := admit(wmEnabled, admissionv1.Create, lwsSA, makeStatefulSet("qwen3-32b-lws-0", leaderPodOwner), nil); !resp.Allowed {
		t.Fatalf("expected Worker StatefulSet owned by Leader Pod from lws-system to be allowed, got: %+v", resp.Result)
	}

	// 3. Dedicated EPP (CPU-only, no workspace.scclabs.dev/instance-type) MUST be allowed in Strict mode
	//    AND must NOT inherit a GPU defaultInstanceType when the Workspace configures one.
	wsWithGPUDefault := ws.DeepCopy()
	wsWithGPUDefault.Spec.Compute.DefaultInstanceType = "gpu-5090-1x"
	cWithDefaultIT := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, wsWithGPUDefault, itGPU, eppRS).Build()
	wmWithDefaultIT := &WorkloadMutator{
		Client:              cWithDefaultIT,
		Config:              cfgEnabled,
		KueueEnabled:        true,
		EnabledIntegrations: map[string]bool{"inference": true},
		TrustedSAPrefixes:   trustedPrefixes,
	}
	pmWithDefaultIT := &PodMutator{
		Client:              cWithDefaultIT,
		Decoder:             admission.NewDecoder(s),
		Config:              cfgEnabled,
		KueueEnabled:        true,
		EnabledIntegrations: map[string]bool{"inference": true},
		TrustedSAPrefixes:   trustedPrefixes,
	}

	eppLabels := map[string]any{
		"app.kubernetes.io/managed-by":     "inference",
		"app.kubernetes.io/component":      "epp",
		"inference.scclabs.dev/deployment": "qwen3-32b",
		"inference.scclabs.dev/role":       "epp",
	}
	eppPodSpec := map[string]any{
		"serviceAccountName": "qwen3-32b-epp",
		"containers": []any{
			map[string]any{
				"name":  "epp",
				"image": "registry.k8s.io/gateway-api-inference-extension/epp:v1.5.0",
				"resources": map[string]any{
					"requests": map[string]any{"cpu": "100m", "memory": "128Mi"},
					"limits":   map[string]any{"cpu": "1", "memory": "1Gi"},
				},
			},
		},
	}
	eppDep := makeDeployment("qwen3-32b-epp", eppPodSpec, eppLabels, eppLabels, inferOwner)
	rawEPPDep, _ := json.Marshal(eppDep)
	respEPP := admit(wmWithDefaultIT, admissionv1.Create, inferenceSA, eppDep, nil)
	if !respEPP.Allowed {
		t.Fatalf("expected CPU-only Dedicated EPP Deployment to be allowed in Strict mode, got: %+v", respEPP.Result)
	}
	patchedEPPBytes := applyAdmissionPatches(t, rawEPPDep, respEPP)
	var patchedEPP map[string]any
	if err := json.Unmarshal(patchedEPPBytes, &patchedEPP); err != nil {
		t.Fatalf("unmarshal patched EPP Deployment: %v", err)
	}
	eppTmplLabels, _, _ := unstructured.NestedStringMap(patchedEPP, "spec", "template", "metadata", "labels")
	if gotIT := eppTmplLabels[naming.LabelInstanceType]; gotIT != "" {
		t.Fatalf("expected EPP Deployment NOT to inherit GPU defaultInstanceType, got %q", gotIT)
	}
	eppContainers, _, _ := unstructured.NestedSlice(patchedEPP, "spec", "template", "spec", "containers")
	if _, hasGPU, _ := unstructured.NestedString(eppContainers[0].(map[string]any), "resources", "requests", "nvidia.com/gpu"); hasGPU {
		t.Fatalf("expected EPP Deployment container to stay CPU-only, got %+v", eppContainers[0])
	}

	// 3b. Dedicated EPP Pod created by replicaset-controller MUST also be allowed in Strict mode without inheriting GPU defaultInstanceType.
	isCtrl := true
	eppPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "qwen3-32b-epp-7f8d9-abcde",
			Namespace: "infra-llm",
			Labels: map[string]string{
				"app.kubernetes.io/managed-by":     "inference",
				"inference.scclabs.dev/deployment": "qwen3-32b",
				"inference.scclabs.dev/role":       "epp",
				labelKueueQueueName:                naming.OndemandQueueName,
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "ReplicaSet",
				Name:       eppRS.Name,
				UID:        eppRS.UID,
				Controller: &isCtrl,
			}},
		},
		Spec: corev1.PodSpec{
			ServiceAccountName: "qwen3-32b-epp",
			Containers: []corev1.Container{{
				Name:  "epp",
				Image: "registry.k8s.io/gateway-api-inference-extension/epp:v1.5.0",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("100m"),
						corev1.ResourceMemory: resource.MustParse("128Mi"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("1"),
						corev1.ResourceMemory: resource.MustParse("1Gi"),
					},
				},
			}},
		},
	}
	rawEPPPod, _ := json.Marshal(eppPod)
	respEPPPod := pmWithDefaultIT.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "infra-llm",
			UserInfo:  authnv1.UserInfo{Username: saRSController},
			Object:    runtime.RawExtension{Raw: rawEPPPod},
		},
	})
	if !respEPPPod.Allowed {
		t.Fatalf("expected CPU-only EPP Pod from replicaset-controller to be allowed in Strict mode, got: %+v", respEPPPod.Result)
	}
	patchedEPPPodBytes := applyAdmissionPatches(t, rawEPPPod, respEPPPod)
	var patchedEPPPod corev1.Pod
	if err := json.Unmarshal(patchedEPPPodBytes, &patchedEPPPod); err != nil {
		t.Fatalf("unmarshal patched EPP Pod: %v", err)
	}
	if gotIT := patchedEPPPod.Labels[naming.LabelInstanceType]; gotIT != "" {
		t.Fatalf("expected EPP Pod NOT to inherit GPU defaultInstanceType, got %q", gotIT)
	}
	if gotKubeAPI := patchedEPPPod.Labels[naming.LabelAgentKubeAPIAccess]; gotKubeAPI != valueTrue {
		t.Fatalf("expected EPP Pod to receive %s=true for scoped kube-apiserver egress, got %q", naming.LabelAgentKubeAPIAccess, gotKubeAPI)
	}

	// Simulate MutatingWebhookConfiguration reinvocationPolicy=IfNeeded after Kueue mutates the EPP Pod:
	// Pass 2 MUST remain idempotent and NOT reject its own security.workspace.scclabs.dev/agent-kubeapi stamp.
	patchedEPPPod.Labels[labelKueueManaged] = valueTrue
	patchedEPPPod.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/admission"}}
	reinvokedRaw, _ := json.Marshal(&patchedEPPPod)
	respReinvoked := pmWithDefaultIT.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "infra-llm",
			UserInfo:  authnv1.UserInfo{Username: saRSController},
			Object:    runtime.RawExtension{Raw: reinvokedRaw},
		},
	})
	if !respReinvoked.Allowed {
		t.Fatalf("expected EPP Pod reinvocation after Kueue mutation to succeed, got: %+v", respReinvoked.Result)
	}

	// 3c. Smuggling GPU onto an EPP Deployment MUST be rejected.
	gpuEPPPodSpec := map[string]any{
		"containers": []any{
			map[string]any{
				"name":  "epp",
				"image": "registry.k8s.io/gateway-api-inference-extension/epp:v1.5.0",
				"resources": map[string]any{
					"requests": map[string]any{"cpu": "1", "memory": "1Gi", "nvidia.com/gpu": "1"},
					"limits":   map[string]any{"cpu": "1", "memory": "1Gi", "nvidia.com/gpu": "1"},
				},
			},
		},
	}
	if resp := admit(wmEnabled, admissionv1.Create, inferenceSA, makeDeployment("qwen3-32b-epp", gpuEPPPodSpec, eppLabels, eppLabels, inferOwner), nil); resp.Allowed {
		t.Fatal("expected EPP Deployment requesting GPU resources to be denied")
	}

	// 4. Confused-deputy guard: inference-system is NOT in TrustedSAPrefixes, so unsafe PodSpecs
	//    or missing InstanceType on role workloads in Strict mode MUST STILL be denied.
	badSpecs := []struct {
		name    string
		podSpec map[string]any
	}{
		{
			name: "hostNetwork",
			podSpec: map[string]any{
				"hostNetwork": true,
				"containers":  []any{map[string]any{"name": "engine", "image": "harbor.example.com/infra-llm/vllm:v0.9"}},
			},
		},
		{
			name: "privileged-container",
			podSpec: map[string]any{
				"containers": []any{
					map[string]any{
						"name":            "engine",
						"image":           "harbor.example.com/infra-llm/vllm:v0.9",
						"securityContext": map[string]any{"privileged": true},
					},
				},
			},
		},
		{
			name: "reserved-secret-envFrom",
			podSpec: map[string]any{
				"containers": []any{
					map[string]any{
						"name":    "engine",
						"image":   "harbor.example.com/infra-llm/vllm:v0.9",
						"envFrom": []any{map[string]any{"secretRef": map[string]any{"name": "workspace-registry-pull"}}},
					},
				},
			},
		},
		{
			name: "workspace-pool-toleration",
			podSpec: map[string]any{
				"tolerations": []any{
					map[string]any{"key": "workspace.scclabs.dev/pool", "operator": "Equal", "value": "vip", "effect": "NoSchedule"},
				},
				"containers": []any{map[string]any{"name": "engine", "image": "harbor.example.com/infra-llm/vllm:v0.9"}},
			},
		},
	}
	for _, tc := range badSpecs {
		t.Run("confused-deputy/"+tc.name, func(t *testing.T) {
			badDep := makeDeployment("qwen3-32b", tc.podSpec, roleTopLabels, roleTmplLabels, inferOwner)
			if resp := admit(wmEnabled, admissionv1.Create, inferenceSA, badDep, nil); resp.Allowed {
				t.Fatalf("expected malicious InferenceDeployment workload (%s) from inference-system to be denied", tc.name)
			}
		})
	}

	missingITRoleLabels := map[string]any{
		"app.kubernetes.io/managed-by":     "inference",
		"inference.scclabs.dev/deployment": "qwen3-32b",
		"inference.scclabs.dev/role":       "serving",
	}
	missingITDep := makeDeployment("qwen3-32b", cleanPodSpec, missingITRoleLabels, missingITRoleLabels, inferOwner)
	if resp := admit(wmEnabled, admissionv1.Create, inferenceSA, missingITDep, nil); resp.Allowed {
		t.Fatal("expected non-EPP InferenceDeployment role Deployment missing workspace.scclabs.dev/instance-type to be denied in Strict mode")
	}

	// 5. Direct tenant callers MUST NOT forge InferenceDeployment controller ownerReference OR
	//    spoof inference.scclabs.dev/* metadata (e.g. role=epp or serving=true traffic hijack).
	for _, tenantUser := range []string{"alice", "system:serviceaccount:infra-llm:default"} {
		if resp := admit(wmEnabled, admissionv1.Create, tenantUser, validDep, nil); resp.Allowed {
			t.Fatalf("expected tenant caller %q forging InferenceDeployment ownerReference on CREATE to be denied", tenantUser)
		}
		unownedDep := makeDeployment(
			"qwen3-32b",
			cleanPodSpec,
			map[string]any{naming.LabelInstanceType: "gpu-5090-1x"},
			map[string]any{naming.LabelInstanceType: "gpu-5090-1x"},
			nil,
		)
		if resp := admit(wmEnabled, admissionv1.Update, tenantUser, validDep, unownedDep); resp.Allowed {
			t.Fatalf("expected tenant caller %q adding InferenceDeployment ownerReference on UPDATE to be denied", tenantUser)
		}

		// Spoofing inference.scclabs.dev/role=epp without ownerReference to bypass Strict InstanceType MUST be denied.
		spoofEPPDep := makeDeployment("rogue-epp", eppPodSpec, eppLabels, eppLabels, nil)
		if resp := admit(wmEnabled, admissionv1.Create, tenantUser, spoofEPPDep, nil); resp.Allowed {
			t.Fatalf("expected tenant caller %q spoofing inference.scclabs.dev/role=epp on Deployment to be denied", tenantUser)
		}

		// Spoofing kueue.x-k8s.io/pod-suspending-parent on a Deployment/StatefulSet to bypass Kueue schedulingGates MUST be denied.
		spoofSuspendingDep := makeDeployment(
			"rogue-lws-bypass",
			cleanPodSpec,
			map[string]any{naming.LabelInstanceType: "gpu-5090-1x"},
			map[string]any{naming.LabelInstanceType: "gpu-5090-1x"},
			nil,
		)
		spoofSuspendingDep["spec"].(map[string]any)["template"].(map[string]any)["metadata"].(map[string]any)["annotations"] = map[string]any{
			annotationKueuePodSuspendingParent: "leaderworkerset.x-k8s.io/leaderworkerset",
		}
		if resp := admit(wmEnabled, admissionv1.Create, tenantUser, spoofSuspendingDep, nil); resp.Allowed {
			t.Fatalf("expected tenant caller %q forging %s to be denied", tenantUser, annotationKueuePodSuspendingParent)
		}

		// Spoofing inference.scclabs.dev/serving=true on a direct Pod to hijack Service/InferencePool traffic MUST be denied.
		spoofPodRaw, _ := json.Marshal(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "rogue-hijack-pod",
				Namespace: "infra-llm",
				Labels: map[string]string{
					naming.LabelInstanceType:           "gpu-5090-1x",
					"inference.scclabs.dev/deployment": "qwen3-32b",
					"inference.scclabs.dev/serving":    "true",
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:  "rogue",
					Image: "harbor.example.com/infra-llm/vllm:v0.9",
				}},
			},
		})
		if resp := pmEnabled.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "infra-llm",
				UserInfo:  authnv1.UserInfo{Username: tenantUser},
				Object:    runtime.RawExtension{Raw: spoofPodRaw},
			},
		}); resp.Allowed {
			t.Fatalf("expected tenant caller %q spoofing inference.scclabs.dev/serving=true on Pod to be denied", tenantUser)
		}
	}
}

func depLabelsMapAny(in map[string]string) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func TestAgentViewHelperNamespacesDecoupledEPP(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-infer",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-infer",
				naming.LabelInstanceTypePolicy: "Strict",
				naming.LabelWebhookMutate:      "true",
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-infer"},
		Spec: v1.WorkspaceSpec{
			Namespace: "team-infer",
			Compute:   &v1.WorkspaceComputeSpec{InstanceTypePolicy: v1.InstanceTypePolicyStrict},
		},
	}
	eppRS := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "qwen-epp-rs",
			Namespace: "team-infer",
			UID:       types.UID("rs-uid-1"),
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, eppRS).Build()

	cfgLoader := newPlatformLoaderForTest(t, s, `
security:
  controllerOwnedMetadataPrefixes:
    - prefix: "inference.scclabs.dev/"
      controllerNamespaces: ["inference-system"]
  agentViewHelperNamespaces:
    - inference-system
`)
	wm := &WorkloadMutator{Client: c, Config: cfgLoader}
	pm := &PodMutator{Client: c, Config: cfgLoader, Decoder: admission.NewDecoder(s)}

	inferSA := "system:serviceaccount:inference-system:inference"
	rsSA := "system:serviceaccount:kube-system:replicaset-controller"

	makeEPPDeploy := func(saName string, gpu bool) []byte {
		res := map[string]any{"cpu": "200m", "memory": "256Mi"}
		if gpu {
			res["nvidia.com/gpu"] = "1"
		}
		raw, _ := json.Marshal(map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"metadata": map[string]any{
				"name":      "qwen-epp",
				"namespace": "team-infer",
				"labels": map[string]any{
					"inference.scclabs.dev/deployment": "qwen",
					"inference.scclabs.dev/role":       "epp",
				},
			},
			"spec": map[string]any{
				"replicas": 1,
				"template": map[string]any{
					"metadata": map[string]any{
						"labels": map[string]any{
							"inference.scclabs.dev/deployment": "qwen",
							"inference.scclabs.dev/role":       "epp",
						},
					},
					"spec": map[string]any{
						"serviceAccountName": saName,
						"containers": []any{map[string]any{
							"name":      "epp",
							"image":     "harbor.example.com/gaie/epp:v1.5.0",
							"resources": map[string]any{"requests": res, "limits": res},
						}},
					},
				},
			},
		})
		return raw
	}

	// 1. CPU-only Deployment from inference-system using ws-agent-view is ALLOWED in Strict mode without integrations.inference.
	resp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-infer",
			UserInfo:  authnv1.UserInfo{Username: inferSA},
			Object:    runtime.RawExtension{Raw: makeEPPDeploy(naming.ServiceAccountAgentView, false)},
		},
	})
	if !resp.Allowed {
		t.Fatalf("expected CPU-only ws-agent-view Deployment from agentViewHelperNamespaces to be allowed, got: %+v", resp.Result)
	}

	// 2. GPU request on ws-agent-view helper Deployment is DENIED.
	if respGPU := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-infer",
			UserInfo:  authnv1.UserInfo{Username: inferSA},
			Object:    runtime.RawExtension{Raw: makeEPPDeploy(naming.ServiceAccountAgentView, true)},
		},
	}); respGPU.Allowed {
		t.Fatal("expected GPU request on ws-agent-view helper Deployment to be denied")
	}

	// 3. ws-agent-runner is NEVER allowed via agentViewHelperNamespaces.
	if respRunner := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-infer",
			UserInfo:  authnv1.UserInfo{Username: inferSA},
			Object:    runtime.RawExtension{Raw: makeEPPDeploy(naming.ServiceAccountAgentRunner, false)},
		},
	}); respRunner.Allowed {
		t.Fatal("expected ws-agent-runner Deployment from agentViewHelperNamespaces to be denied")
	}

	// 4. Tenant user cannot mount ws-agent-view on a Deployment.
	if respTenant := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-infer",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: makeEPPDeploy(naming.ServiceAccountAgentView, false)},
		},
	}); respTenant.Allowed {
		t.Fatal("expected tenant Deployment requesting ws-agent-view to be denied")
	}

	// 5. Child Pod from replicaset-controller using ws-agent-view is ALLOWED and stamped with agent-kubeapi=true.
	eppPodRaw, _ := json.Marshal(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "qwen-epp-abc",
			Namespace: "team-infer",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "ReplicaSet",
				Name:       "qwen-epp-rs",
				UID:        "rs-uid-1",
				Controller: new(true),
			}},
		},
		Spec: corev1.PodSpec{
			ServiceAccountName: naming.ServiceAccountAgentView,
			Containers: []corev1.Container{{
				Name:  "epp",
				Image: "harbor.example.com/gaie/epp:v1.5.0",
			}},
		},
	})
	podResp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-infer",
			UserInfo:  authnv1.UserInfo{Username: rsSA},
			Object:    runtime.RawExtension{Raw: eppPodRaw},
		},
	})
	if !podResp.Allowed {
		t.Fatalf("expected CPU-only ws-agent-view Pod from replicaset-controller to be allowed, got: %+v", podResp.Result)
	}
	patchedPodBytes := applyAdmissionPatches(t, eppPodRaw, podResp)
	var patchedPod corev1.Pod
	if err := json.Unmarshal(patchedPodBytes, &patchedPod); err != nil {
		t.Fatalf("unmarshal patched EPP pod: %v", err)
	}
	if patchedPod.Labels[naming.LabelAgentKubeAPIAccess] != valueTrue {
		t.Fatalf("expected PodMutator to stamp %s=true on agent-view helper Pod, got labels=%+v",
			naming.LabelAgentKubeAPIAccess, patchedPod.Labels)
	}

	// 6. GPU request on ws-agent-view Pod from replicaset-controller is DENIED.
	gpuPodRaw, _ := json.Marshal(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "qwen-epp-gpu",
			Namespace: "team-infer",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "ReplicaSet",
				Name:       "qwen-epp-rs",
				UID:        "rs-uid-1",
				Controller: new(true),
			}},
		},
		Spec: corev1.PodSpec{
			ServiceAccountName: naming.ServiceAccountAgentView,
			Containers: []corev1.Container{{
				Name:  "epp",
				Image: "harbor.example.com/gaie/epp:v1.5.0",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
				},
			}},
		},
	})
	if gpuPodResp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-infer",
			UserInfo:  authnv1.UserInfo{Username: rsSA},
			Object:    runtime.RawExtension{Raw: gpuPodRaw},
		},
	}); gpuPodResp.Allowed {
		t.Fatal("expected GPU ws-agent-view Pod from replicaset-controller to be denied")
	}
}
