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
	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

func TestInferSvcIntegration_ControllerOwnerAndConfusedDeputyGuard(t *testing.T) {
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
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, itGPU).Build()

	cfgEnabled := newPlatformLoaderForTest(t, s, `
integrations:
  infersvc: true
security:
  trustedControllerNamespaces:
    - kube-system
    - kueue-system
    - infersvc-system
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
		EnabledIntegrations: map[string]bool{"infersvc": true, "lws": true},
		TrustedSAPrefixes:   trustedPrefixes,
	}
	wmDisabled := &WorkloadMutator{
		Client:            c,
		Config:            cfgDisabled,
		KueueEnabled:      true,
		TrustedSAPrefixes: trustedPrefixes,
	}

	inferSvcSA := "system:serviceaccount:infersvc-system:infersvc-controller-manager"
	inferOwner := []any{
		map[string]any{
			"apiVersion": "infer.scclabs.dev/v1alpha1",
			"kind":       "InferenceService",
			"name":       "qwen4-35b-a3b-eval",
			"uid":        "isvc-uid-1",
			"controller": true,
		},
	}

	makeDeployment := func(podSpec map[string]any, topLabels, tmplLabels map[string]any, owners []any) map[string]any {
		meta := map[string]any{
			"name":      "qwen4-35b-a3b-eval",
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
				"name":  "vllm",
				"image": "harbor.example.com/infra-llm/vllm:v0.8",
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

	validDep := makeDeployment(
		cleanPodSpec,
		map[string]any{naming.LabelInstanceType: "gpu-5090-1x"},
		map[string]any{naming.LabelInstanceType: "gpu-5090-1x"},
		inferOwner,
	)

	// 1. Disabled integration: infersvc-system setting InferenceService controller ownerRef MUST be denied.
	respDisabled := admit(wmDisabled, admissionv1.Create, inferSvcSA, validDep, nil)
	if respDisabled.Allowed {
		t.Fatal("expected InferenceService-owned Deployment to be denied when infersvc integration is disabled")
	}
	if respDisabled.Result == nil || !strings.Contains(respDisabled.Result.Message, "controller ownerReference InferenceService/qwen4-35b-a3b-eval") {
		t.Fatalf("unexpected deny message when disabled: %+v", respDisabled.Result)
	}

	// 2. Enabled integration: infersvc-system creating Deployment owned by InferenceService MUST be allowed
	//    and still receive authoritative InstanceType resources, runtimeClassName, and Kueue queue/WPC.
	rawValidDep, _ := json.Marshal(validDep)
	respEnabled := admit(wmEnabled, admissionv1.Create, inferSvcSA, validDep, nil)
	if !respEnabled.Allowed {
		t.Fatalf("expected InferenceService-owned Deployment from infersvc-system to be allowed, got: %+v", respEnabled.Result)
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
		t.Fatalf("expected injected nvidia.com/gpu=1 on InferenceService Deployment, got %q", reqGPU)
	}

	// 2b. Enabled integration: infersvc-system creating LeaderWorkerSet owned by InferenceService MUST be allowed.
	validLWS := map[string]any{
		"apiVersion": "leaderworkerset.x-k8s.io/v1",
		"kind":       "LeaderWorkerSet",
		"metadata": map[string]any{
			"name":            "qwen4-35b-a3b-lws",
			"namespace":       "infra-llm",
			"ownerReferences": inferOwner,
			"labels": map[string]any{
				naming.LabelInstanceType: "gpu-5090-1x",
			},
		},
		"spec": map[string]any{
			"replicas": 1,
			"leaderWorkerTemplate": map[string]any{
				"size": 2,
				"workerTemplate": map[string]any{
					"spec": cleanPodSpec,
				},
			},
		},
	}
	if resp := admit(wmEnabled, admissionv1.Create, inferSvcSA, validLWS, nil); !resp.Allowed {
		t.Fatalf("expected InferenceService-owned LeaderWorkerSet from infersvc-system to be allowed, got: %+v", resp.Result)
	}

	// 2c. Enabled integration: infersvc-system updating its InferenceService-owned Deployment MUST be allowed.
	updatedDep := makeDeployment(
		cleanPodSpec,
		depLabelsMapAny(depLabels),
		map[string]any{naming.LabelInstanceType: "gpu-5090-1x"},
		inferOwner,
	)
	updatedDep["spec"].(map[string]any)["replicas"] = 2
	if resp := admit(wmEnabled, admissionv1.Update, inferSvcSA, updatedDep, patchedDep); !resp.Allowed {
		t.Fatalf("expected InferenceService-owned Deployment UPDATE from infersvc-system to be allowed, got: %+v", resp.Result)
	}

	// 3. Confused-deputy guard: infersvc-system is NOT in TrustedSAPrefixes, so unsafe PodSpecs
	//    or missing InstanceType in Strict mode MUST STILL be denied.
	badSpecs := []struct {
		name    string
		podSpec map[string]any
	}{
		{
			name: "hostNetwork",
			podSpec: map[string]any{
				"hostNetwork": true,
				"containers":  []any{map[string]any{"name": "vllm", "image": "harbor.example.com/infra-llm/vllm:v0.8"}},
			},
		},
		{
			name: "privileged-container",
			podSpec: map[string]any{
				"containers": []any{
					map[string]any{
						"name":            "vllm",
						"image":           "harbor.example.com/infra-llm/vllm:v0.8",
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
						"name":    "vllm",
						"image":   "harbor.example.com/infra-llm/vllm:v0.8",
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
				"containers": []any{map[string]any{"name": "vllm", "image": "harbor.example.com/infra-llm/vllm:v0.8"}},
			},
		},
	}
	for _, tc := range badSpecs {
		t.Run("confused-deputy/"+tc.name, func(t *testing.T) {
			badDep := makeDeployment(
				tc.podSpec,
				map[string]any{naming.LabelInstanceType: "gpu-5090-1x"},
				map[string]any{naming.LabelInstanceType: "gpu-5090-1x"},
				inferOwner,
			)
			if resp := admit(wmEnabled, admissionv1.Create, inferSvcSA, badDep, nil); resp.Allowed {
				t.Fatalf("expected malicious InferenceService Deployment (%s) from infersvc-system to be denied", tc.name)
			}
		})
	}

	missingITDep := makeDeployment(cleanPodSpec, nil, nil, inferOwner)
	if resp := admit(wmEnabled, admissionv1.Create, inferSvcSA, missingITDep, nil); resp.Allowed {
		t.Fatal("expected InferenceService Deployment missing workspace.scclabs.dev/instance-type to be denied in Strict mode")
	}

	// 4. Direct tenant callers MUST NOT forge InferenceService controller ownerReference on CREATE or UPDATE.
	for _, tenantUser := range []string{"alice", "system:serviceaccount:infra-llm:default"} {
		if resp := admit(wmEnabled, admissionv1.Create, tenantUser, validDep, nil); resp.Allowed {
			t.Fatalf("expected tenant caller %q forging InferenceService ownerReference on CREATE to be denied", tenantUser)
		}
		unownedDep := makeDeployment(
			cleanPodSpec,
			map[string]any{naming.LabelInstanceType: "gpu-5090-1x"},
			map[string]any{naming.LabelInstanceType: "gpu-5090-1x"},
			nil,
		)
		if resp := admit(wmEnabled, admissionv1.Update, tenantUser, validDep, unownedDep); resp.Allowed {
			t.Fatalf("expected tenant caller %q adding InferenceService ownerReference on UPDATE to be denied", tenantUser)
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
