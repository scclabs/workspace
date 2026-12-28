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
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestDeepReviewHardening_C01_ProtectedPodEphemeralAndInferenceDeploymentUpdate(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-a",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-a",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: `
integrations:
  devbox: true
  inference: true
security:
  trustedControllerNamespaces:
    - inference-system
    - kube-system
`,
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, cfgCM).Build()
	loader := &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace}
	pm := &PodMutator{
		Client:  cl,
		Config:  loader,
		Decoder: admission.NewDecoder(s),
		EnabledIntegrations: map[string]bool{
			integrationKeyDevBox:    true,
			integrationKeyInference: true,
		},
	}
	wm := &WorkloadMutator{
		Client: cl,
		Config: loader,
		EnabledIntegrations: map[string]bool{
			integrationKeyDevBox:    true,
			integrationKeyInference: true,
		},
	}

	makeECReq := func(pod *corev1.Pod, username string) admission.Request {
		oldPod := pod.DeepCopy()
		newPod := pod.DeepCopy()
		newPod.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
			EphemeralContainerCommon: corev1.EphemeralContainerCommon{
				Name:  "dbg",
				Image: "busybox:1.36",
			},
		}}
		oldRaw, _ := json.Marshal(oldPod)
		newRaw, _ := json.Marshal(newPod)
		return admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Namespace:   "team-a",
				Name:        pod.Name,
				Operation:   admissionv1.Update,
				SubResource: "ephemeralcontainers",
				UserInfo:    authnv1.UserInfo{Username: username},
				OldObject:   runtime.RawExtension{Raw: oldRaw},
				Object:      runtime.RawExtension{Raw: newRaw},
			},
		}
	}

	// DevBox Pod, Inference EPP Pod, and agent-kubeapi Pod must all reject tenant ephemeral container injection.
	for _, tc := range []struct {
		name string
		pod  *corev1.Pod
	}{
		{
			name: "devbox-pod",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "devbox-1",
					Namespace: "team-a",
					Labels:    map[string]string{"devbox.scclabs.dev/name": "db1"},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "ubuntu:24.04"}}},
			},
		},
		{
			name: "inference-epp-pod",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "qwen-epp-abc",
					Namespace: "team-a",
					Labels: map[string]string{
						labelInferenceRole:             inferenceRoleEPP,
						naming.LabelAgentKubeAPIAccess: valueTrue,
					},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "epp", Image: "epp:v1.5.0"}}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp := pm.Handle(context.Background(), makeECReq(tc.pod, "system:serviceaccount:workspace-accounts:wsa-team-a-alice"))
			if resp.Allowed {
				t.Fatalf("expected ephemeralcontainers UPDATE on %s by tenant to be denied", tc.name)
			}
		})
	}

	// Tenant UPDATE on InferenceDeployment-owned EPP Deployment must be denied, while inference-system controller is allowed.
	oldDep := &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "qwen-epp",
			Namespace: "team-a",
			Labels:    map[string]string{labelInferenceRole: inferenceRoleEPP},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "inference.scclabs.dev/v1alpha1",
				Kind:       kindInferenceDeployment,
				Name:       "qwen",
				Controller: new(true),
			}},
		},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelInferenceRole: inferenceRoleEPP}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "epp", Image: "epp:v1.5.0"}}},
			},
		},
	}
	newDep := oldDep.DeepCopy()
	newDep.Spec.Template.Spec.Containers[0].Image = "evil:v1"
	oldRaw, _ := json.Marshal(oldDep)
	newRaw, _ := json.Marshal(newDep)

	tenantResp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Name:      "qwen-epp",
			Operation: admissionv1.Update,
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:workspace-accounts:wsa-team-a-alice"},
			OldObject: runtime.RawExtension{Raw: oldRaw},
			Object:    runtime.RawExtension{Raw: newRaw},
		},
	})
	if tenantResp.Allowed {
		t.Fatal("expected tenant UPDATE on InferenceDeployment-owned EPP Deployment to be denied")
	}

	ctrlResp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Name:      "qwen-epp",
			Operation: admissionv1.Update,
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:inference-system:inference-controller"},
			OldObject: runtime.RawExtension{Raw: oldRaw},
			Object:    runtime.RawExtension{Raw: newRaw},
		},
	})
	if !ctrlResp.Allowed {
		t.Fatalf("expected inference-system controller UPDATE on EPP Deployment to be allowed, got: %+v", ctrlResp.Result)
	}
}

func TestDeepReviewHardening_C02_LWSKueueReinvocationAndWorkerStatefulSet(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-a",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-a",
				naming.LabelQueueManaged:       valueTrue,
				naming.LabelKueueManaged:       valueTrue,
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue: naming.OndemandQueueName,
				Spot:         &v1.WorkspaceElasticQueueSpec{Enabled: new(true)},
			},
		},
	}
	workerSTS := &appsv1.StatefulSet{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "StatefulSet"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-lws-0",
			Namespace: "team-a",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1",
				Kind:       kindPod,
				Name:       "my-lws-0",
				Controller: new(true),
			}},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: new(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{naming.LabelNetworkRDMA: valueTrue},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "w", Image: "vllm:v1"}}},
			},
		},
	}
	lwsRF := newTestResourceFlavor("h800-pool", corev1.Toleration{
		Key:      "workspace.scclabs.dev/pool",
		Value:    "h800",
		Operator: corev1.TolerationOpEqual,
		Effect:   corev1.TaintEffectNoSchedule,
	})
	workerSTS.UID = types.UID("uid-lws-sts-0")
	lwsWL := newTestKueueWorkload("team-a", "lws-my-lws-0", naming.SpotQueueName, workerSTS.UID, true, "h800-pool")
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, workerSTS, lwsRF, lwsWL).Build()
	wm := &WorkloadMutator{
		Client:       cl,
		KueueEnabled: true,
		EnabledIntegrations: map[string]bool{
			integrationKeyLWS: true,
		},
	}
	pm := &PodMutator{
		Client:       cl,
		Decoder:      admission.NewDecoder(s),
		KueueEnabled: true,
		EnabledIntegrations: map[string]bool{
			integrationKeyLWS: true,
		},
	}

	// 1. Tenant CREATE of LeaderWorkerSet reinvoked AFTER Kueue mlws.kb.io stamped pod-suspending-parent.
	lwsObj := map[string]any{
		"apiVersion": "leaderworkerset.x-k8s.io/v1",
		"kind":       kindLeaderWorkerSet,
		"metadata": map[string]any{
			"name":      "my-lws",
			"namespace": "team-a",
			"labels":    map[string]any{labelKueueQueueName: naming.SpotQueueName},
		},
		"spec": map[string]any{
			"replicas": 1,
			"leaderWorkerTemplate": map[string]any{
				"size": 2,
				"workerTemplate": map[string]any{
					"metadata": map[string]any{
						"annotations": map[string]any{
							annotationKueuePodSuspendingParent: lwsSuspendingParentValue,
						},
					},
					"spec": map[string]any{
						"containers": []any{map[string]any{"name": "w", "image": "vllm:v1"}},
					},
				},
			},
		},
	}
	lwsRaw, _ := json.Marshal(lwsObj)
	resp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Name:      "my-lws",
			Operation: admissionv1.Create,
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:workspace-accounts:wsa-team-a-alice"},
			Object:    runtime.RawExtension{Raw: lwsRaw},
		},
	})
	if !resp.Allowed {
		t.Fatalf("expected LWS CREATE with Kueue pod-suspending-parent reinvocation to be allowed, got: %+v", resp.Result)
	}

	// 2. Worker StatefulSet owned by Leader Pod must be treated as child workload (hasParentWorkloadOwner == true).
	if !hasParentWorkloadOwner(workerSTS.OwnerReferences) {
		t.Fatal("expected Pod controller ownerReference to be recognized as parent workload owner")
	}

	// 3. StatefulSet child Pod with LWS pod-suspending-parent created by statefulset-controller is recognized as Kueue-suspended.
	lwsChildPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-lws-0-1",
			Namespace: "team-a",
			Annotations: map[string]string{
				annotationKueuePodSuspendingParent: lwsSuspendingParentValue,
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       kindStatefulSet,
				Name:       "my-lws-0",
				UID:        workerSTS.UID,
				Controller: new(true),
			}},
		},
		Spec: corev1.PodSpec{
			Tolerations: []corev1.Toleration{{
				Key:      "workspace.scclabs.dev/pool",
				Value:    "h800",
				Operator: corev1.TolerationOpEqual,
				Effect:   corev1.TaintEffectNoSchedule,
			}},
			Containers: []corev1.Container{{Name: "w", Image: "vllm:v1"}},
		},
	}
	podRaw, _ := json.Marshal(lwsChildPod)
	podResp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Name:      "my-lws-0-1",
			Operation: admissionv1.Create,
			UserInfo:  authnv1.UserInfo{Username: saSSController},
			Object:    runtime.RawExtension{Raw: podRaw},
		},
	})
	if !podResp.Allowed {
		t.Fatalf("expected LWS StatefulSet child Pod with Kueue pool toleration to be allowed, got: %+v", podResp.Result)
	}
}

func TestDeepReviewHardening_H02_M03_M05_VolumeClaimTemplatesQueueClassAndVendorRuntimeClass(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-a",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-a",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: `
gpu:
  vendorRules:
    - name: custom-npu
      resourcePrefix: "example.com/npu"
      runtimeClassName: "custom-npu-rt"
      voidIsolationEnvs:
        CUSTOM_NPU_DEVICES: "none"
`,
		},
	}
	itNPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "npu-1x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("8"),
			Memory:   resource.MustParse("32Gi"),
			GPU:      1,
			GPUModel: "example.com/npu",
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, cfgCM, itNPU).Build()
	loader := &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace}
	pm := &PodMutator{Client: cl, Decoder: admission.NewDecoder(s), Config: loader}
	wm := &WorkloadMutator{Client: cl, Config: loader}

	// H-02: StatefulSet cloning *-rootdisk via volumeClaimTemplates is denied.
	pvcKind := "PersistentVolumeClaim"
	stsClone := &appsv1.StatefulSet{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "StatefulSet"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "steal-disk",
			Namespace: "team-a",
		},
		Spec: appsv1.StatefulSetSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{naming.LabelInstanceType: "npu-1x"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "ubuntu:24.04"}}},
			},
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{
				ObjectMeta: metav1.ObjectMeta{Name: "data"},
				Spec: corev1.PersistentVolumeClaimSpec{
					DataSource: &corev1.TypedLocalObjectReference{Kind: pvcKind, Name: "dev1-rootdisk"},
				},
			}},
		},
	}
	stsRaw, _ := json.Marshal(stsClone)
	stsResp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Name:      "steal-disk",
			Operation: admissionv1.Create,
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:workspace-accounts:wsa-team-a-alice"},
			Object:    runtime.RawExtension{Raw: stsRaw},
		},
	})
	if stsResp.Allowed || !strings.Contains(stsResp.Result.Message, "cloning reserved managed PVC") {
		t.Fatalf("expected StatefulSet volumeClaimTemplates cloning -rootdisk to be denied, got: %+v", stsResp)
	}

	// H-02: ws-agent-runner StatefulSet with any volumeClaimTemplates is denied.
	stsAgent := &appsv1.StatefulSet{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "StatefulSet"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "agent-sts",
			Namespace: "team-a",
		},
		Spec: appsv1.StatefulSetSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{naming.LabelInstanceType: "npu-1x"}},
				Spec: corev1.PodSpec{
					AutomountServiceAccountToken: new(false),
					Containers:                   []corev1.Container{{Name: "c", Image: "ubuntu:24.04"}},
				},
			},
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{
				ObjectMeta: metav1.ObjectMeta{Name: "scratch"},
			}},
		},
	}
	stsAgentRaw, _ := json.Marshal(stsAgent)
	stsAgentResp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Name:      "agent-sts",
			Operation: admissionv1.Create,
			UserInfo: authnv1.UserInfo{
				Username: "system:serviceaccount:team-a:ws-agent-runner",
				Extra:    map[string]authnv1.ExtraValue{"authentication.kubernetes.io/pod-name": {"dev-1"}},
			},
			Object: runtime.RawExtension{Raw: stsAgentRaw},
		},
	})
	if stsAgentResp.Allowed || !strings.Contains(stsAgentResp.Result.Message, "volumeClaimTemplates") {
		t.Fatalf("expected ws-agent-runner StatefulSet with volumeClaimTemplates to be denied, got: %+v", stsAgentResp)
	}

	// M-03: Tenant spoofing workspace.scclabs.dev/queue-class=Spot on Pod CREATE is denied.
	spoofPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "spoof-spot",
			Namespace: "team-a",
			Labels: map[string]string{
				naming.LabelInstanceType: "npu-1x",
				naming.LabelQueueClass:   "Spot",
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "ubuntu:24.04"}}},
	}
	spoofRaw, _ := json.Marshal(spoofPod)
	spoofResp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Name:      "spoof-spot",
			Operation: admissionv1.Create,
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:workspace-accounts:wsa-team-a-alice"},
			Object:    runtime.RawExtension{Raw: spoofRaw},
		},
	})
	if spoofResp.Allowed || !strings.Contains(spoofResp.Result.Message, naming.LabelQueueClass) {
		t.Fatalf("expected Pod spoofing queue-class to be denied, got: %+v", spoofResp)
	}

	// M-05: Custom vendorRule runtimeClassName is injected & voidIsolationEnvs key is forbidden for non-void values.
	npuPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "npu-ok",
			Namespace: "team-a",
			Labels:    map[string]string{naming.LabelInstanceType: "npu-1x"},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "ubuntu:24.04"}}},
	}
	npuRaw, _ := json.Marshal(npuPod)
	npuResp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Name:      "npu-ok",
			Operation: admissionv1.Create,
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:workspace-accounts:wsa-team-a-alice"},
			Object:    runtime.RawExtension{Raw: npuRaw},
		},
	})
	if !npuResp.Allowed {
		t.Fatalf("expected custom NPU pod allowed, got: %+v", npuResp.Result)
	}
	patchBytes, _ := json.Marshal(npuResp.Patches)
	if !strings.Contains(string(patchBytes), `"custom-npu-rt"`) {
		t.Fatalf("expected custom vendor runtimeClassName patch, got: %s", string(patchBytes))
	}

	badEnvPod := npuPod.DeepCopy()
	badEnvPod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "CUSTOM_NPU_DEVICES", Value: "all"}}
	badEnvRaw, _ := json.Marshal(badEnvPod)
	badEnvResp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Name:      "npu-bad-env",
			Operation: admissionv1.Create,
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:workspace-accounts:wsa-team-a-alice"},
			Object:    runtime.RawExtension{Raw: badEnvRaw},
		},
	})
	if badEnvResp.Allowed {
		t.Fatal("expected custom vendorRule voidIsolationEnvs override with non-void value to be denied")
	}
}
