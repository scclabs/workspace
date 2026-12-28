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
	"strconv"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func envVarValue(envs []corev1.EnvVar, name string) (string, bool) {
	for i := range envs {
		if envs[i].Name == name {
			return envs[i].Value, true
		}
	}
	return "", false
}

// ---- S1 [CRITICAL] Host GPU Escape: Unified Accelerator Device Isolation ----

func TestS1_EnforceAcceleratorDeviceIsolation_StrictOptionalEphemeralAndMultiVendor(t *testing.T) {
	s := testScheme(t)
	nsStrict := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-s1-strict",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-s1-strict",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	nsOpt := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-s1-opt",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-s1-opt",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	itGPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-h800-1x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("8"),
			Memory:   resource.MustParse("64Gi"),
			GPU:      1,
			GPUModel: "h800",
		},
	}
	itAMD := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-mi300x-1x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("8"),
			Memory:   resource.MustParse("64Gi"),
			GPU:      1,
			GPUModel: "amd.com/gpu",
		},
	}
	cfg := newPlatformLoaderForTest(t, s, `
gpu:
  resourceNames:
    - amd.com/gpu
    - huawei.com/Ascend910
`)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(nsStrict, nsOpt, itGPU, itAMD).Build()
	pm := &PodMutator{Client: c, CatalogReader: c, Decoder: admission.NewDecoder(s), Config: cfg}
	wm := &WorkloadMutator{Client: c, CatalogReader: c, Config: cfg}

	// 1. Strict 1-GPU NVIDIA Pod: primary gets GPU (no void), sidecar + init + ephemeral ALL get NVIDIA_VISIBLE_DEVICES=void.
	gpuPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "gpu-multi-ctr",
			Namespace: "team-s1-strict",
			Labels:    map[string]string{naming.LabelInstanceType: "gpu-h800-1x"},
		},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{{Name: "init-prep", Image: "nvidia/cuda:12.4"}},
			Containers: []corev1.Container{
				{Name: "trainer", Image: "pytorch/pytorch:2.5"},
				{Name: "sidecar", Image: "nvidia/cuda:12.4"},
			},
			EphemeralContainers: []corev1.EphemeralContainer{{
				EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "dbg", Image: "nvidia/cuda:12.4"},
			}},
		},
	}
	rawGPUPod, _ := json.Marshal(gpuPod)
	resp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-s1-strict",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: rawGPUPod},
		},
	})
	if !resp.Allowed {
		t.Fatalf("expected GPU pod allowed, got %+v", resp.Result)
	}
	var patchedGPUPod corev1.Pod
	if err := json.Unmarshal(applyAdmissionPatches(t, rawGPUPod, resp), &patchedGPUPod); err != nil {
		t.Fatalf("unmarshal patched GPU pod: %v", err)
	}
	if _, hasNV := envVarValue(patchedGPUPod.Spec.Containers[0].Env, "NVIDIA_VISIBLE_DEVICES"); hasNV {
		t.Fatalf("primary GPU container must NOT get NVIDIA_VISIBLE_DEVICES=void, got %+v", patchedGPUPod.Spec.Containers[0].Env)
	}
	for _, tc := range []struct {
		name string
		envs []corev1.EnvVar
	}{
		{"sidecar", patchedGPUPod.Spec.Containers[1].Env},
		{"init", patchedGPUPod.Spec.InitContainers[0].Env},
		{"ephemeral", patchedGPUPod.Spec.EphemeralContainers[0].Env},
	} {
		if v, ok := envVarValue(tc.envs, "NVIDIA_VISIBLE_DEVICES"); !ok || v != "void" {
			t.Fatalf("%s container missing NVIDIA_VISIBLE_DEVICES=void: %+v", tc.name, tc.envs)
		}
		if v, ok := envVarValue(tc.envs, "ROCR_VISIBLE_DEVICES"); !ok || v != "" {
			t.Fatalf("%s container missing ROCR_VISIBLE_DEVICES=\"\": %+v", tc.name, tc.envs)
		}
		if v, ok := envVarValue(tc.envs, "ASCEND_RT_VISIBLE_DEVICES"); !ok || v != "" {
			t.Fatalf("%s container missing ASCEND_RT_VISIBLE_DEVICES=\"\": %+v", tc.name, tc.envs)
		}
	}

	// 2. Optional 0-GPU Pod: all containers + initContainers get NVIDIA_VISIBLE_DEVICES=void.
	optPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "opt-0gpu", Namespace: "team-s1-opt"},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{{Name: "init", Image: "nvidia/cuda:12.4"}},
			Containers:     []corev1.Container{{Name: "app", Image: "pytorch/pytorch:2.5"}},
		},
	}
	rawOptPod, _ := json.Marshal(optPod)
	optResp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-s1-opt",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: rawOptPod},
		},
	})
	if !optResp.Allowed {
		t.Fatalf("expected optional 0-GPU pod allowed, got %+v", optResp.Result)
	}
	var patchedOptPod corev1.Pod
	if err := json.Unmarshal(applyAdmissionPatches(t, rawOptPod, optResp), &patchedOptPod); err != nil {
		t.Fatalf("unmarshal patched optional pod: %v", err)
	}
	if v, ok := envVarValue(patchedOptPod.Spec.Containers[0].Env, "NVIDIA_VISIBLE_DEVICES"); !ok || v != "void" {
		t.Fatalf("optional 0-GPU app missing NVIDIA_VISIBLE_DEVICES=void: %+v", patchedOptPod.Spec.Containers[0].Env)
	}
	if v, ok := envVarValue(patchedOptPod.Spec.InitContainers[0].Env, "NVIDIA_VISIBLE_DEVICES"); !ok || v != "void" {
		t.Fatalf("optional 0-GPU init missing NVIDIA_VISIBLE_DEVICES=void: %+v", patchedOptPod.Spec.InitContainers[0].Env)
	}

	// 3. pods/ephemeralcontainers UPDATE on a GPU Pod injects NVIDIA_VISIBLE_DEVICES=void onto new debug container.
	oldRunning := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "running-gpu", Namespace: "team-s1-strict"},
		Spec: corev1.PodSpec{
			RuntimeClassName: new(runtimeClassNVIDIA),
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "pytorch/pytorch:2.5",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{instancetype.ResourceGPU: resource.MustParse("1")},
					Limits:   corev1.ResourceList{instancetype.ResourceGPU: resource.MustParse("1")},
				},
			}},
		},
	}
	newWithEC := oldRunning.DeepCopy()
	newWithEC.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
		EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "debug-gpu", Image: "nvidia/cuda:12.4"},
	}}
	rawOldEC, _ := json.Marshal(oldRunning)
	rawNewEC, _ := json.Marshal(newWithEC)
	ecResp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation:   admissionv1.Update,
			SubResource: "ephemeralcontainers",
			Namespace:   "team-s1-strict",
			UserInfo:    authnv1.UserInfo{Username: "alice"},
			OldObject:   runtime.RawExtension{Raw: rawOldEC},
			Object:      runtime.RawExtension{Raw: rawNewEC},
		},
	})
	if !ecResp.Allowed {
		t.Fatalf("expected ephemeralcontainers UPDATE allowed, got %+v", ecResp.Result)
	}
	var patchedECPod corev1.Pod
	if err := json.Unmarshal(applyAdmissionPatches(t, rawNewEC, ecResp), &patchedECPod); err != nil {
		t.Fatalf("unmarshal patched ephemeral pod: %v", err)
	}
	if v, ok := envVarValue(patchedECPod.Spec.EphemeralContainers[0].Env, "NVIDIA_VISIBLE_DEVICES"); !ok || v != "void" {
		t.Fatalf("ephemeral container UPDATE missing NVIDIA_VISIBLE_DEVICES=void: %+v", patchedECPod.Spec.EphemeralContainers[0].Env)
	}

	// 4. WorkloadMutator injects VoidIsolationEnvs on 0-GPU sidecar AND subsequent tenant UPDATE succeeds without deadlock.
	dep := &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "gpu-serve",
			Namespace: "team-s1-strict",
			Labels:    map[string]string{naming.LabelInstanceType: "gpu-h800-1x"},
		},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Name: "model", Image: "vllm:latest"},
						{Name: "metrics-proxy", Image: "nvidia/cuda:12.4"},
					},
				},
			},
		},
	}
	rawDep, _ := json.Marshal(dep)
	depResp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-s1-strict",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: rawDep},
		},
	})
	if !depResp.Allowed {
		t.Fatalf("expected Deployment CREATE allowed, got %+v", depResp.Result)
	}
	patchedDepBytes := applyAdmissionPatches(t, rawDep, depResp)
	var patchedDep appsv1.Deployment
	if err := json.Unmarshal(patchedDepBytes, &patchedDep); err != nil {
		t.Fatalf("unmarshal patched Deployment: %v", err)
	}
	if v, ok := envVarValue(patchedDep.Spec.Template.Spec.Containers[1].Env, "NVIDIA_VISIBLE_DEVICES"); !ok || v != "void" {
		t.Fatalf("Deployment sidecar missing NVIDIA_VISIBLE_DEVICES=void: %+v", patchedDep.Spec.Template.Spec.Containers[1].Env)
	}
	// Subsequent tenant UPDATE on the mutated Deployment must NOT be rejected.
	updResp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Update,
			Namespace: "team-s1-strict",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			OldObject: runtime.RawExtension{Raw: patchedDepBytes},
			Object:    runtime.RawExtension{Raw: patchedDepBytes},
		},
	})
	if !updResp.Allowed {
		t.Fatalf("expected tenant UPDATE on Deployment carrying injected NVIDIA_VISIBLE_DEVICES=void to succeed, got %+v", updResp.Result)
	}

	// 5. ForbiddenEnvKeys for AMD/Ascend/NVIDIA are rejected in tenant containers.
	for _, tc := range []struct {
		envName  string
		envValue string
	}{
		{"NVIDIA_VISIBLE_DEVICES", "all"},
		{"NVIDIA_MOUNT_DEVICES", "0"},
		{"ROCR_VISIBLE_DEVICES", "0,1"},
		{"HIP_VISIBLE_DEVICES", "0"},
		{"GPU_DEVICE_ORDINAL", "0"},
		{"ASCEND_RT_VISIBLE_DEVICES", "0"},
		{"ASCEND_VISIBLE_DEVICES", "all"},
	} {
		badPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "bad-env", Namespace: "team-s1-opt"},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:  "app",
					Image: "busybox",
					Env:   []corev1.EnvVar{{Name: tc.envName, Value: tc.envValue}},
				}},
			},
		}
		rawBad, _ := json.Marshal(badPod)
		if r := pm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-s1-opt",
				UserInfo:  authnv1.UserInfo{Username: "alice"},
				Object:    runtime.RawExtension{Raw: rawBad},
			},
		}); r.Allowed {
			t.Fatalf("expected forbidden vendor env %s=%s to be denied", tc.envName, tc.envValue)
		}
	}
}

// ---- S4 [CRITICAL] CSI .config Mask Overmount Bypass ----

func TestS4_CSIConfigMaskOvermountBypassBlocked(t *testing.T) {
	s := testScheme(t)
	rules := testJuiceFSMaskRules()
	jfsSC := "shared-juice"
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data-jfs", Namespace: "team-s4", UID: "pvc-uid-1"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: &jfsSC},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(pvc).Build()

	// 1. User places non-platform emptyDir mount at /mnt/jfs/.config BEFORE CSI PVC mount -> DENIED.
	overmountPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "overmount", Namespace: "team-s4"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{Name: "empty", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
				{Name: "jfs", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data-jfs"}}},
			},
			Containers: []corev1.Container{{
				Name: "main",
				VolumeMounts: []corev1.VolumeMount{
					{Name: "empty", MountPath: "/mnt/jfs/.config"},
					{Name: "jfs", MountPath: "/mnt/jfs"},
				},
			}},
		},
	}
	if _, err := maskCSIConfigMounts(context.Background(), c, c, "team-s4", overmountPod, rules, nil); err == nil {
		t.Fatal("expected non-platform mount at /mnt/jfs/.config to be denied (S4)")
	}

	// 2. User places valid-looking mask mount BEFORE CSI PVC mount -> DENIED (runc mounts CSI over it!).
	misorderedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "misordered", Namespace: "team-s4"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{Name: "jfs", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data-jfs"}}},
			},
			Containers: []corev1.Container{{
				Name: "main",
				VolumeMounts: []corev1.VolumeMount{
					{Name: testJuiceFSMaskConfigMapName, MountPath: "/mnt/jfs/.config", SubPath: "empty", ReadOnly: true},
					{Name: "jfs", MountPath: "/mnt/jfs"},
				},
			}},
		},
	}
	if _, err := maskCSIConfigMounts(context.Background(), c, c, "team-s4", misorderedPod, rules, nil); err == nil {
		t.Fatal("expected mask mount preceding CSI PVC mount to be denied (S4)")
	}

	// 3. User places mask mount AFTER CSI PVC mount, but spoofs the mask volume with emptyDir -> DENIED.
	spoofVolPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "spoof-vol", Namespace: "team-s4"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{Name: "jfs", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data-jfs"}}},
				{Name: testJuiceFSMaskConfigMapName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
			},
			Containers: []corev1.Container{{
				Name: "main",
				VolumeMounts: []corev1.VolumeMount{
					{Name: "jfs", MountPath: "/mnt/jfs"},
					{Name: testJuiceFSMaskConfigMapName, MountPath: "/mnt/jfs/.config", SubPath: "empty", ReadOnly: true},
				},
			}},
		},
	}
	if _, err := maskCSIConfigMounts(context.Background(), c, c, "team-s4", spoofVolPod, rules, nil); err == nil {
		t.Fatal("expected spoofed emptyDir mask volume to be denied even when mount is already present (S4)")
	}

	// 4. Clean pod gets read-only mask mount appended strictly AFTER CSI PVC mount.
	cleanPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "clean", Namespace: "team-s4"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{Name: "jfs", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data-jfs"}}},
			},
			Containers: []corev1.Container{{
				Name:         "main",
				VolumeMounts: []corev1.VolumeMount{{Name: "jfs", MountPath: "/mnt/jfs"}},
			}},
		},
	}
	changed, err := maskCSIConfigMounts(context.Background(), c, c, "team-s4", cleanPod, rules, nil)
	if err != nil || !changed {
		t.Fatalf("expected clean pod masked, got changed=%v err=%v", changed, err)
	}
	mounts := cleanPod.Spec.Containers[0].VolumeMounts
	if len(mounts) != 2 || mounts[0].Name != "jfs" || mounts[1].Name != testJuiceFSMaskConfigMapName || !mounts[1].ReadOnly {
		t.Fatalf("expected mask mount strictly after CSI mount, got %+v", mounts)
	}
}

// ---- S6 [HIGH] trusted-workload UPDATE Confused Deputy ----

func TestS6_TrustedWorkloadNotStampedOnUpdateOfTenantWorkload(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-s6",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-s6",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-2c4g"},
		Spec:       v1.InstanceTypeSpec{CPU: resource.MustParse("2"), Memory: resource.MustParse("4Gi")},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, it).Build()
	wm := &WorkloadMutator{
		Client:            c,
		TrustedSAPrefixes: []string{"system:serviceaccount:workspace-system:ops-controller"},
	}

	makeDep := func(tmplAnns map[string]string, labelVal string) []byte {
		dep := &appsv1.Deployment{
			TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
			ObjectMeta: metav1.ObjectMeta{
				Name:      "tenant-app",
				Namespace: "team-s6",
				Labels:    map[string]string{naming.LabelInstanceType: "cpu-2c4g", "patched": labelVal},
			},
			Spec: appsv1.DeploymentSpec{
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Annotations: tmplAnns},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "nginx"}}},
				},
			},
		}
		raw, _ := json.Marshal(dep)
		return raw
	}

	// 1. Trusted controller CREATE -> DOES stamp trusted-workload="true".
	rawCreate := makeDep(nil, "v1")
	createResp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-s6",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:workspace-system:ops-controller"},
			Object:    runtime.RawExtension{Raw: rawCreate},
		},
	})
	if !createResp.Allowed {
		t.Fatalf("expected trusted CREATE allowed, got %+v", createResp.Result)
	}
	var createdDep appsv1.Deployment
	if err := json.Unmarshal(applyAdmissionPatches(t, rawCreate, createResp), &createdDep); err != nil {
		t.Fatalf("unmarshal created dep: %v", err)
	}
	if createdDep.Spec.Template.Annotations[naming.AnnotationTrustedWorkload] != "true" {
		t.Fatalf("expected trusted CREATE to stamp trusted-workload=true, got %+v", createdDep.Spec.Template.Annotations)
	}

	// 2. Trusted controller UPDATE on a tenant-created Deployment (oldObject lacks trusted-workload) -> MUST NOT stamp!
	oldTenantRaw := makeDep(nil, "v1")
	newTenantRaw := makeDep(nil, "v2")
	updResp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Update,
			Namespace: "team-s6",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:workspace-system:ops-controller"},
			OldObject: runtime.RawExtension{Raw: oldTenantRaw},
			Object:    runtime.RawExtension{Raw: newTenantRaw},
		},
	})
	if !updResp.Allowed {
		t.Fatalf("expected trusted UPDATE allowed, got %+v", updResp.Result)
	}
	var updatedDep appsv1.Deployment
	if err := json.Unmarshal(applyAdmissionPatches(t, newTenantRaw, updResp), &updatedDep); err != nil {
		t.Fatalf("unmarshal updated dep: %v", err)
	}
	if updatedDep.Spec.Template.Annotations[naming.AnnotationTrustedWorkload] == "true" {
		t.Fatalf("S6 violation: trusted UPDATE must NOT stamp trusted-workload=true onto tenant Deployment: %+v", updatedDep.Spec.Template.Annotations)
	}

	// 3. Trusted controller UPDATE on an already-trusted Deployment -> preserves trusted-workload="true".
	oldTrustedRaw := makeDep(map[string]string{naming.AnnotationTrustedWorkload: "true"}, "v1")
	newTrustedRaw := makeDep(map[string]string{naming.AnnotationTrustedWorkload: "true"}, "v2")
	updTrustedResp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Update,
			Namespace: "team-s6",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:workspace-system:ops-controller"},
			OldObject: runtime.RawExtension{Raw: oldTrustedRaw},
			Object:    runtime.RawExtension{Raw: newTrustedRaw},
		},
	})
	if !updTrustedResp.Allowed {
		t.Fatalf("expected trusted UPDATE on already-trusted Deployment allowed, got %+v", updTrustedResp.Result)
	}
	var preservedDep appsv1.Deployment
	if err := json.Unmarshal(applyAdmissionPatches(t, newTrustedRaw, updTrustedResp), &preservedDep); err != nil {
		t.Fatalf("unmarshal preserved dep: %v", err)
	}
	if preservedDep.Spec.Template.Annotations[naming.AnnotationTrustedWorkload] != "true" {
		t.Fatalf("expected already-trusted Deployment to preserve trusted-workload=true, got %+v", preservedDep.Spec.Template.Annotations)
	}
}

// ---- S7 [HIGH] Owner Chain UID Verification, LeaderWorkerSet UID & */scale ----

func TestS7_OwnerChainUIDVerificationAndScaleSubresource(t *testing.T) {
	s := testScheme(t)
	isCtrl := true
	two := int32(2)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-s7",
			Labels: map[string]string{naming.LabelWorkspace: "team-s7", naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional)},
		},
	}
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "rdma-dep",
			Namespace: "team-s7",
			UID:       "real-dep-uid",
			Labels:    map[string]string{naming.LabelNetworkRDMA: "true"},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &two,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}}},
			},
		},
	}
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "rdma-rs",
			Namespace: "team-s7",
			UID:       "real-rs-uid",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "Deployment", Name: "rdma-dep", UID: "wrong-dep-uid", Controller: &isCtrl,
			}},
		},
	}
	lws := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "leaderworkerset.x-k8s.io/v1",
			"kind":       "LeaderWorkerSet",
			"metadata": map[string]any{
				"name":      "my-lws",
				"namespace": "team-s7",
				"uid":       "real-lws-uid",
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, dep, rs, lws).Build()
	pm := &PodMutator{Client: c, MetadataReader: c, CatalogReader: c, Decoder: admission.NewDecoder(s)}

	// 1. Multi-node RDMA owner chain with UID mismatch on hop 2 (RS -> Deployment) MUST be denied.
	badRefs := []metav1.OwnerReference{{
		APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "rdma-rs", UID: "real-rs-uid", Controller: &isCtrl,
	}}
	if err := pm.verifyPodMultiNodeOwner(context.Background(), "team-s7", badRefs); err == nil {
		t.Fatal("expected UID mismatch on hop 2 of multi-node RDMA owner chain to be denied (S7)")
	}

	// Fix hop 2 UID -> allowed.
	rs.OwnerReferences[0].UID = "real-dep-uid"
	cGood := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, dep, rs, lws).Build()
	pmGood := &PodMutator{Client: cGood, MetadataReader: cGood, CatalogReader: cGood, Decoder: admission.NewDecoder(s)}
	if err := pmGood.verifyPodMultiNodeOwner(context.Background(), "team-s7", badRefs); err != nil {
		t.Fatalf("expected valid UID chain to pass, got %v", err)
	}

	// 2. LeaderWorkerSet UID check in verifyPodControllerOwner.
	lwsBadRef := []metav1.OwnerReference{{
		APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: kindLeaderWorkerSet, Name: "my-lws", UID: "spoofed-lws-uid", Controller: &isCtrl,
	}}
	if err := pmGood.verifyPodControllerOwner(context.Background(), "team-s7", "system:serviceaccount:kube-system:lws-controller", lwsBadRef, nil); err == nil {
		t.Fatal("expected LeaderWorkerSet UID mismatch to be denied (S7)")
	}
	lwsGoodRef := []metav1.OwnerReference{{
		APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: kindLeaderWorkerSet, Name: "my-lws", UID: "real-lws-uid", Controller: &isCtrl,
	}}
	if err := pmGood.verifyPodControllerOwner(context.Background(), "team-s7", "system:serviceaccount:kube-system:lws-controller", lwsGoodRef, nil); err != nil {
		t.Fatalf("expected matching LeaderWorkerSet UID to pass, got %v", err)
	}

	// 3. */scale subresource: scaling 2-replica RDMA Deployment to 1 MUST be denied; scaling to 0 or 3 is allowed.
	wm := &WorkloadMutator{Client: cGood, CatalogReader: cGood}
	admitScale := func(replicas int32) admission.Response {
		raw, _ := json.Marshal(map[string]any{
			"apiVersion": "autoscaling/v1",
			"kind":       "Scale",
			"metadata":   map[string]any{"name": "rdma-dep", "namespace": "team-s7"},
			"spec":       map[string]any{"replicas": replicas},
		})
		return wm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation:   admissionv1.Update,
				Namespace:   "team-s7",
				Name:        "rdma-dep",
				SubResource: "scale",
				Resource:    metav1.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"},
				UserInfo:    authnv1.UserInfo{Username: "alice"},
				Object:      runtime.RawExtension{Raw: raw},
			},
		})
	}
	if r := admitScale(1); r.Allowed {
		t.Fatal("expected scaling RDMA Deployment to replicas=1 via deployments/scale to be denied (S7)")
	}
	if r := admitScale(0); !r.Allowed {
		t.Fatalf("expected scaling RDMA Deployment to replicas=0 allowed, got %+v", r.Result)
	}
	if r := admitScale(3); !r.Allowed {
		t.Fatalf("expected scaling RDMA Deployment to replicas=3 allowed, got %+v", r.Result)
	}
}

// ---- S12 [HIGH] DevBox Validation & Trust Sync ----

func TestS12_DevBoxExtraVolumesPriorityHostPortStrictITAndTrustGate(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-s12",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-s12",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-2c4g"},
		Spec:       v1.InstanceTypeSpec{CPU: resource.MustParse("2"), Memory: resource.MustParse("4Gi")},
	}
	platSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "plat-internal",
			Namespace: "team-s12",
			Labels:    map[string]string{naming.LabelPlatformSecret: "true"},
		},
	}
	cfg := newPlatformLoaderForTest(t, s, "integrations:\n  devbox: true\n")
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, it, platSec).Build()

	wmEnabled := &WorkloadMutator{
		Client:              c,
		CatalogReader:       c,
		Config:              cfg,
		KueueEnabled:        true,
		EnabledIntegrations: map[string]bool{"devbox": true},
	}
	admit := func(wm *WorkloadMutator, user string, labels map[string]string, spec map[string]any) admission.Response {
		raw, _ := json.Marshal(map[string]any{
			"apiVersion": "devbox.scclabs.dev/v1alpha1",
			"kind":       "DevBox",
			"metadata":   map[string]any{"name": "db-1", "namespace": "team-s12", "labels": labels},
			"spec":       spec,
		})
		return wm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-s12",
				UserInfo:  authnv1.UserInfo{Username: user},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	// 1. Missing instanceType in Strict mode -> DENIED.
	if r := admit(wmEnabled, "alice", nil, map[string]any{}); r.Allowed {
		t.Fatal("expected DevBox without instanceType in Strict mode to be denied (S12)")
	}
	// 2. volumes referencing platform Secret -> DENIED at DevBox CR layer (and also at Pod layer).
	if r := admit(wmEnabled, "alice", map[string]string{naming.LabelInstanceType: "cpu-2c4g"}, map[string]any{
		"volumes": []any{map[string]any{"name": "steal", "secret": map[string]any{"secretName": "plat-internal"}}},
	}); r.Allowed {
		t.Fatal("expected DevBox volumes referencing platform Secret to be denied (S12)")
	}
	// 3. Pod-layer enforcement catches system-cluster-critical & hostPort even from devbox-system.
	pmEnabled := &PodMutator{
		Client:              c,
		CatalogReader:       c,
		Decoder:             admission.NewDecoder(s),
		Config:              cfg,
		EnabledIntegrations: map[string]bool{"devbox": true},
	}
	admitDevBoxPod := func(pod *corev1.Pod) admission.Response {
		raw, _ := json.Marshal(pod)
		return pmEnabled.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-s12",
				UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:devbox-system:controller"},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}
	dbBasePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "db-1",
			Namespace: "team-s12",
			Labels:    map[string]string{naming.LabelInstanceType: "cpu-2c4g"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "devbox.scclabs.dev/v1alpha1",
				Kind:       kindDevBox,
				Name:       "db-1",
				UID:        types.UID("uid-db-1"),
				Controller: new(true),
			}},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "devbox", Image: "ubuntu:24.04"}}},
	}
	badPrioPod := dbBasePod.DeepCopy()
	badPrioPod.Spec.PriorityClassName = "system-cluster-critical"
	if r := admitDevBoxPod(badPrioPod); r.Allowed {
		t.Fatal("expected DevBox Pod with system-cluster-critical priorityClassName to be denied (S12)")
	}
	badHostPortPod := dbBasePod.DeepCopy()
	badHostPortPod.Spec.Containers[0].Ports = []corev1.ContainerPort{{ContainerPort: 8080, HostPort: 8080}}
	if r := admitDevBoxPod(badHostPortPod); r.Allowed {
		t.Fatal("expected DevBox Pod with hostPort to be denied (S12)")
	}

	// 5. Trust sync: when EnabledIntegrations does NOT enable "devbox", devbox-system SA is NOT trusted
	//    even if ConfigMap sets integrations.devbox=true!
	pmDisabled := &PodMutator{
		Client:              c,
		CatalogReader:       c,
		Decoder:             admission.NewDecoder(s),
		Config:              cfg,
		EnabledIntegrations: map[string]bool{}, // devbox NOT enabled via startup flag
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "db-pod", Namespace: "team-s12", Labels: map[string]string{naming.LabelInstanceType: "cpu-2c4g"}},
		Spec: corev1.PodSpec{
			Volumes:    []corev1.Volume{{Name: "steal", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "plat-internal"}}}},
			Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}},
		},
	}
	rawPod, _ := json.Marshal(pod)
	if r := pmDisabled.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-s12",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:devbox-system:controller"},
			Object:    runtime.RawExtension{Raw: rawPod},
		},
	}); r.Allowed {
		t.Fatal("expected devbox-system NOT trusted when EnabledIntegrations omits devbox (S12)")
	}
}

// ---- S13 [MED-HIGH] Creation-Order Secret TOCTOU + MetadataReader Zero-RTT + Pending PVC UID Cache ----

func TestS13_ReservedSecretTOCTOU_MetadataReaderZeroRTT_AndPendingPVCUIDCache(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-s13",
			Labels: map[string]string{naming.LabelWorkspace: "team-s13", naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional)},
		},
	}
	cfg := newPlatformLoaderForTest(t, s, `
security:
  reservedSecretNames:
    - custom-operator-secret
storage:
  csiConfigMasks:
    - provisioner: csi.juicefs.com
      configMapName: workspace-jfs-mask
      mountSubPath: .config
      maskFileName: empty
`)
	scName := "jfs-wffc"
	sc := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: scName},
		Provisioner: "csi.juicefs.com",
	}
	pvcPending := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pending-jfs", Namespace: "team-s13", UID: types.UID("uid-pending-1")},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: &scName, VolumeName: ""},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
	}
	platSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "meta-protected-sec",
			Namespace: "team-s13",
			Labels:    map[string]string{naming.LabelPlatformSecret: "true"},
		},
	}
	tenantSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "tenant-ok-sec",
			Namespace: "team-s13",
		},
	}
	base := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, sc, pvcPending, platSecret, tenantSecret).Build()
	apiCounter := &countingReader{Reader: base}
	catCounter := &countingReader{Reader: base}
	pm := &PodMutator{
		Client:         apiCounter,
		CatalogReader:  catCounter,
		MetadataReader: base,
		Decoder:        admission.NewDecoder(s),
		Config:         cfg,
	}

	admitPod := func(pod *corev1.Pod) admission.Response {
		raw, _ := json.Marshal(pod)
		return pm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-s13",
				UserInfo:  authnv1.UserInfo{Username: "alice"},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	// 1. S13: Built-in & configured reserved Secret names rejected immediately even when NotFound!
	for _, name := range []string{
		"workspace-platform",
		"webhook-server-cert",
		"metrics-server-cert",
		"ws-webhook-server-cert",
		"ws-metrics-server-cert",
		"custom-operator-secret",
	} {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "toctou", Namespace: "team-s13"},
			Spec: corev1.PodSpec{
				Volumes:    []corev1.Volume{{Name: "s", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: name}}}},
				Containers: []corev1.Container{{Name: "app", Image: "busybox"}},
			},
		}
		if r := admitPod(pod); r.Allowed {
			t.Fatalf("expected NotFound reserved Secret %q to be denied immediately (S13)", name)
		}
	}

	// 2. MetadataReader resolves both protected and benign Secrets with ZERO apiReader Secret GETs!
	apiCounter.secGets.Store(0)
	if r := admitPod(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "meta-deny", Namespace: "team-s13"},
		Spec: corev1.PodSpec{
			Volumes:    []corev1.Volume{{Name: "s", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "meta-protected-sec"}}}},
			Containers: []corev1.Container{{Name: "app", Image: "busybox"}},
		},
	}); r.Allowed {
		t.Fatal("expected MetadataReader-protected Secret to be denied")
	}
	if r := admitPod(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "meta-allow", Namespace: "team-s13"},
		Spec: corev1.PodSpec{
			Volumes:    []corev1.Volume{{Name: "s", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "tenant-ok-sec"}}}},
			Containers: []corev1.Container{{Name: "app", Image: "busybox"}},
		},
	}); !r.Allowed {
		t.Fatalf("expected tenant Secret allowed via MetadataReader, got %+v", r.Result)
	}
	if got := apiCounter.secGets.Load(); got != 0 {
		t.Fatalf("expected 0 uncached APIReader Secret GETs when MetadataReader hits, got %d", got)
	}

	// 3. Pending WaitForFirstConsumer PVC caches StorageClass resolution by (ns, name, pvc.UID).
	catCounter.scGets.Store(0)
	pvcPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "wffc-pod", Namespace: "team-s13"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name:         "jfs",
				VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pending-jfs"}},
			}},
			Containers: []corev1.Container{{
				Name:         "app",
				Image:        "busybox",
				VolumeMounts: []corev1.VolumeMount{{Name: "jfs", MountPath: "/mnt/jfs"}},
			}},
		},
	}
	if r := admitPod(pvcPod); !r.Allowed {
		t.Fatalf("expected first WFFC pod allowed, got %+v", r.Result)
	}
	if r := admitPod(pvcPod); !r.Allowed {
		t.Fatalf("expected second WFFC pod allowed, got %+v", r.Result)
	}
	if got := catCounter.scGets.Load(); got != 1 {
		t.Fatalf("expected WaitForFirstConsumer Pending PVC UID cache to coalesce StorageClass lookups to 1, got %d", got)
	}
}

// ---- B1 + X1/R2 WorkspaceMutator & Template Fallback Safety Net ----

func TestB1_WorkspaceMutatorMaterializationDeletionProtectionAndSharding(t *testing.T) {
	s := testScheme(t)
	tpl := &v1.WorkspaceTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-standard", Generation: 3},
		Spec: v1.WorkspaceTemplateSpec{
			Defaults: v1.WorkspaceTemplateDefaults{
				Compute: &v1.WorkspaceComputeSpec{
					InstanceTypePolicy:                v1.InstanceTypePolicyStrict,
					DefaultQueue:                      naming.ReservedQueueName,
					DefaultInstanceType:               "gpu-h800-1x",
					DefaultJobTTLSecondsAfterFinished: new(int32(7200)),
				},
				StoragePools: []string{"nvme-fast"},
			},
		},
	}
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: "lifecycle:\n  defaultDeletionProtection: true\n"},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(tpl, cfgCM).Build()
	wm := &WorkspaceMutator{
		Client:     c,
		Config:     &platformloader.Loader{Reader: c, Namespace: platform.DefaultNamespace},
		ShardCount: 8,
	}

	admitWS := func(op admissionv1.Operation, ws *v1.Workspace) admission.Response {
		raw, _ := json.Marshal(ws)
		return wm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: op,
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	// 1. CREATE with existing WorkspaceTemplate: merges defaults, preserves explicit Workspace fields,
	//    sets template-applied="gpu-standard@3", sets deletionProtection=true, stamps shard label!
	wsIn := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-alpha"},
		Spec: v1.WorkspaceSpec{
			TemplateRef: &v1.WorkspaceTemplateRef{Name: "gpu-standard"},
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue: naming.OndemandQueueName, // explicit override must win over template's "reserved"
			},
		},
	}
	rawWS, _ := json.Marshal(wsIn)
	resp := admitWS(admissionv1.Create, wsIn)
	if !resp.Allowed || len(resp.Patches) == 0 {
		t.Fatalf("expected Workspace CREATE allowed + mutated, got allowed=%v patches=%+v result=%+v", resp.Allowed, resp.Patches, resp.Result)
	}
	var outWS v1.Workspace
	if err := json.Unmarshal(applyAdmissionPatches(t, rawWS, resp), &outWS); err != nil {
		t.Fatalf("unmarshal patched Workspace: %v", err)
	}
	// BUG-02: WorkspaceMutator merges defaults without stamping template-applied so
	// adopt-scope-policy never rejects Tier 1 CREATE; WorkspaceReconciler persists
	// Status.AppliedTemplate on first reconcile.
	if outWS.Annotations[naming.AnnotationTemplateApplied] != "" {
		t.Fatalf("template-applied = %q, want empty at admission time (BUG-02)", outWS.Annotations[naming.AnnotationTemplateApplied])
	}
	if outWS.Spec.Compute == nil ||
		outWS.Spec.Compute.DefaultQueue != naming.OndemandQueueName ||
		outWS.Spec.Compute.DefaultInstanceType != "gpu-h800-1x" ||
		outWS.Spec.Compute.InstanceTypePolicy != v1.InstanceTypePolicyStrict ||
		outWS.Spec.Compute.DefaultJobTTLSecondsAfterFinished == nil ||
		*outWS.Spec.Compute.DefaultJobTTLSecondsAfterFinished != 7200 {
		t.Fatalf("merged spec.compute mismatch: %+v", outWS.Spec.Compute)
	}
	if len(outWS.Spec.StoragePools) != 1 || outWS.Spec.StoragePools[0] != "nvme-fast" {
		t.Fatalf("merged storagePools = %v, want [nvme-fast]", outWS.Spec.StoragePools)
	}
	if outWS.Spec.DeletionProtection == nil || !*outWS.Spec.DeletionProtection {
		t.Fatalf("expected defaultDeletionProtection=true materialized, got %v", outWS.Spec.DeletionProtection)
	}
	wantShard := strconv.Itoa(int(workspaceShardFNV32a("team-alpha") % 8))
	if outWS.Labels[naming.LabelShard] != wantShard {
		t.Fatalf("shard label = %q, want %q", outWS.Labels[naming.LabelShard], wantShard)
	}

	// 2. CREATE with missing WorkspaceTemplate (GitOps out-of-order apply): ALLOWED without template-applied!
	wsMissingTpl := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-gitops"},
		Spec: v1.WorkspaceSpec{
			TemplateRef:        &v1.WorkspaceTemplateRef{Name: "not-yet-applied"},
			DeletionProtection: new(false), // explicit false must NOT be overwritten
		},
	}
	rawGitOps, _ := json.Marshal(wsMissingTpl)
	respGitOps := admitWS(admissionv1.Create, wsMissingTpl)
	if !respGitOps.Allowed {
		t.Fatalf("expected out-of-order GitOps Workspace allowed, got %+v", respGitOps.Result)
	}
	var outGitOps v1.Workspace
	if err := json.Unmarshal(applyAdmissionPatches(t, rawGitOps, respGitOps), &outGitOps); err != nil {
		t.Fatalf("unmarshal patched gitops Workspace: %v", err)
	}
	if outGitOps.Annotations[naming.AnnotationTemplateApplied] != "" {
		t.Fatalf("expected empty template-applied when template is NotFound, got %q", outGitOps.Annotations[naming.AnnotationTemplateApplied])
	}
	if outGitOps.Spec.DeletionProtection == nil || *outGitOps.Spec.DeletionProtection {
		t.Fatalf("explicit deletionProtection=false must be preserved, got %v", outGitOps.Spec.DeletionProtection)
	}

	// 3. lookupNamespaceAdmission safety net merges unmaterialized WorkspaceTemplate on the fly from cache.
	nsFallback := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-unmat", Labels: map[string]string{naming.LabelWorkspace: "team-unmat"}},
	}
	wsUnmat := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-unmat"},
		Spec:       v1.WorkspaceSpec{TemplateRef: &v1.WorkspaceTemplateRef{Name: "gpu-standard"}},
	}
	cFallback := fake.NewClientBuilder().WithScheme(s).WithObjects(nsFallback, wsUnmat, tpl).Build()
	nsInfo, skip, err := lookupNamespaceAdmission(context.Background(), cFallback, "team-unmat", nil)
	if err != nil || skip {
		t.Fatalf("lookupNamespaceAdmission = (skip=%v, err=%v)", skip, err)
	}
	if nsInfo.defaultInstanceType != "gpu-h800-1x" || nsInfo.defaultQueue != naming.ReservedQueueName || nsInfo.defaultJobTTL != 7200 || nsInfo.instanceTypePolicy != string(v1.InstanceTypePolicyStrict) {
		t.Fatalf("safety-net template merge mismatch: %+v", nsInfo)
	}
}

func TestWorkspaceMutatorDefersAdminRegistryDefaultsAndValidatesMergedQueues(t *testing.T) {
	s := testScheme(t)
	tpl := &v1.WorkspaceTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: "admin-reg-tpl"},
		Spec: v1.WorkspaceTemplateSpec{
			Defaults: v1.WorkspaceTemplateDefaults{
				Registry: &v1.WorkspaceRegistrySpec{
					Enabled:        new(true),
					AllowAdopt:     new(true),
					DeletionPolicy: "Delete",
				},
				Compute: &v1.WorkspaceComputeSpec{
					OnDemand: &v1.WorkspaceElasticQueueSpec{Enabled: new(true)},
				},
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(tpl).Build()
	m := &WorkspaceMutator{Client: c}

	// 1. Tier 1 caller referencing template with admin-only registry defaults:
	// allowAdopt=true and deletionPolicy=Delete are deferred to controller so VAP passes.
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-reg"},
		Spec: v1.WorkspaceSpec{
			TemplateRef: &v1.WorkspaceTemplateRef{Name: "admin-reg-tpl"},
		},
	}
	raw, _ := json.Marshal(ws)
	resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: raw},
		},
	})
	if !resp.Allowed {
		t.Fatalf("expected Workspace allowed, got %+v", resp.Result)
	}
	var out v1.Workspace
	if err := json.Unmarshal(applyAdmissionPatches(t, raw, resp), &out); err != nil {
		t.Fatalf("unmarshal patched Workspace: %v", err)
	}
	if out.Spec.Registry == nil || !out.Spec.Registry.IsEnabled() {
		t.Fatalf("expected registry enabled from template, got %+v", out.Spec.Registry)
	}
	if out.Spec.Registry.AllowAdopt != nil && *out.Spec.Registry.AllowAdopt {
		t.Fatalf("expected allowAdopt=true deferred at admission time, got %+v", out.Spec.Registry)
	}
	if out.Spec.Registry.DeletionPolicy == "Delete" {
		t.Fatalf("expected deletionPolicy=Delete deferred at admission time, got %+v", out.Spec.Registry)
	}

	// 2. Invalid merged compute (defaultQueue=reserved without reserved queue in template or spec) is denied.
	badWS := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-bad-q"},
		Spec: v1.WorkspaceSpec{
			TemplateRef: &v1.WorkspaceTemplateRef{Name: "admin-reg-tpl"},
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue: naming.ReservedQueueName,
			},
		},
	}
	badRaw, _ := json.Marshal(badWS)
	badResp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: badRaw},
		},
	})
	if badResp.Allowed {
		t.Fatal("expected invalid post-merge defaultQueue=reserved without reserved queue to be denied")
	}
}

func TestOptionalModeRDMAValidatesDisallowedAnnotations(t *testing.T) {
	s := testScheme(t)
	nsOpt := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-opt-rdma",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-opt-rdma",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	badIT := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-rdma-bad-ip"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("8"),
			Memory:   resource.MustParse("64Gi"),
			GPU:      1,
			GPUModel: "h800",
			RDMA: &v1.InstanceTypeRDMASpec{
				Mode:      v1.RDMAModeMultus,
				Resources: corev1.ResourceList{"rdma/hca": resource.MustParse("1")},
				Annotations: map[string]string{
					"ipam.spidernet.io/ip": "10.0.0.99",
				},
			},
		},
	}
	cfg := newPlatformLoaderForTest(t, s, `
instanceTypes:
  rdma:
    forbiddenAnnotationKeys:
      - ipam.spidernet.io/ip
`)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(nsOpt, badIT).Build()
	pm := &PodMutator{Client: c, CatalogReader: c, Decoder: admission.NewDecoder(s), Config: cfg}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "opt-rdma-pod",
			Namespace: "team-opt-rdma",
			Labels:    map[string]string{naming.LabelNetworkRDMA: "true"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "nvcr.io/nvidia/pytorch:25.01",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("4"),
						corev1.ResourceMemory: resource.MustParse("16Gi"),
						"nvidia.com/gpu":      resource.MustParse("1"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("4"),
						corev1.ResourceMemory: resource.MustParse("16Gi"),
						"nvidia.com/gpu":      resource.MustParse("1"),
					},
				},
			}},
		},
	}
	raw, _ := json.Marshal(pod)
	resp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-opt-rdma",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: raw},
		},
	})
	if resp.Allowed {
		t.Fatal("expected Optional-mode RDMA Pod matching InstanceType with forbidden static-IP annotation to be denied")
	}
}
