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
	"fmt"
	"strings"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	authnv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestPodMutator(t *testing.T) {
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
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Status:     v1.WorkspaceStatus{LocalQueue: naming.OndemandQueueName},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-h800-8x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("32"),
			Memory:   resource.MustParse("256Gi"),
			GPU:      8,
			GPUModel: "NVIDIA-H800",
			RDMA: &v1.InstanceTypeRDMASpec{
				Mode:      v1.RDMAModeMultus,
				Resources: corev1.ResourceList{instancetype.ResourceRDMA: resource.MustParse("1")},
				Annotations: map[string]string{
					"k8s.v1.cni.cncf.io/networks": "spiderpool/hca",
				},
			},
			NodeSelector: map[string]string{naming.LabelGPUModel: "h800"},
			Tolerations: []corev1.Toleration{{
				Key:      naming.TaintDedicatedPool,
				Operator: corev1.TolerationOpEqual,
				Value:    "team-a",
				Effect:   corev1.TaintEffectNoSchedule,
			}},
		},
	}
	itSub := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-h800-4x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("16"),
			Memory:   resource.MustParse("128Gi"),
			GPU:      4,
			GPUModel: "NVIDIA-H800",
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, it, itSub).Build()
	m := &PodMutator{Client: c, Decoder: admission.NewDecoder(s), KueueEnabled: true}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "train-0", Namespace: "team-a",
			Labels: map[string]string{naming.LabelInstanceType: "gpu-h800-8x"},
		},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{
				{Name: "install", Image: "busybox"},
				{Name: "sized", Image: "busybox", Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")},
				}},
				{Name: "sidecar", Image: "busybox", RestartPolicy: new(corev1.ContainerRestartPolicyAlways)},
			},
			Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}},
		},
	}
	raw, _ := json.Marshal(pod)
	resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Object:    runtime.RawExtension{Raw: raw},
		},
	})
	if !resp.Allowed || len(resp.Patches) == 0 {
		t.Fatalf("expected allowed + patches, got allowed=%v patches=%v result=%+v", resp.Allowed, resp.Patches, resp.Result)
	}

	// Without explicit workspace.scclabs.dev/rdma=true, full-node flavor does not enable RDMA.
	mutated := pod.DeepCopy()
	applyInstanceTypeToPodSpec(&mutated.Spec, &mutated.Annotations, it, false, true)
	main := mutated.Spec.Containers[0].Resources
	if q := main.Limits[instancetype.ResourceGPU]; q.Value() != 8 {
		t.Fatalf("main container GPU limit = %v, want 8", q.String())
	}
	if _, hasRDMA := main.Limits[instancetype.ResourceRDMA]; hasRDMA {
		t.Fatalf("unexpected RDMA resource without explicit rdma=true label: %+v", main.Limits)
	}
	if mutated.Spec.HostNetwork || mutated.Spec.NodeSelector[naming.LabelNetworkRDMA] != "" {
		t.Fatalf("unexpected hostNetwork or rdma nodeSelector without rdma=true: hostNet=%v ns=%+v",
			mutated.Spec.HostNetwork, mutated.Spec.NodeSelector)
	}
	// H-4: Native sidecar initContainer gets bounded default 100m CPU / 128Mi memory / 1Gi ephemeral-storage
	// deducted from primary container so no container is left unbounded in Strict mode.
	wantMainMem := resource.MustParse("256Gi")
	wantMainMem.Sub(defaultStrictSecondaryMem)
	if q := main.Limits[corev1.ResourceMemory]; q.Cmp(wantMainMem) != 0 {
		t.Fatalf("main container memory limit = %v, want %v", q.String(), wantMainMem.String())
	}
	wantMainCPU := resource.MustParse("32")
	wantMainCPU.Sub(defaultStrictSecondaryCPU)
	install := mutated.Spec.InitContainers[0].Resources
	for _, list := range []corev1.ResourceList{install.Requests, install.Limits} {
		if len(list) != 3 || list.Cpu().Cmp(wantMainCPU) != 0 ||
			list.Memory().Cmp(wantMainMem) != 0 ||
			list.StorageEphemeral().Cmp(defaultStrictSecondaryEph) != 0 {
			t.Fatalf("init container resources = %+v, want cpu=%s memory=%s ephemeral-storage=%s",
				install, wantMainCPU.String(), wantMainMem.String(), defaultStrictSecondaryEph.String())
		}
	}
	// Partially-specified initContainer keeps explicit 1Gi memory mirrored to requests==limits
	// and fills missing CPU and ephemeral-storage limits.
	sized := mutated.Spec.InitContainers[1].Resources
	for _, list := range []corev1.ResourceList{sized.Requests, sized.Limits} {
		if list.Memory().Cmp(resource.MustParse("1Gi")) != 0 ||
			list.Cpu().Cmp(wantMainCPU) != 0 ||
			list.StorageEphemeral().Cmp(defaultStrictSecondaryEph) != 0 {
			t.Fatalf("partially-specified init container resources = %+v, want explicit requests==limits", sized)
		}
	}
	// Native sidecar gets bounded defaults with requests==limits (never the full flavor shape).
	sidecar := mutated.Spec.InitContainers[2].Resources
	for _, list := range []corev1.ResourceList{sidecar.Requests, sidecar.Limits} {
		if list.Cpu().Cmp(defaultStrictSecondaryCPU) != 0 ||
			list.Memory().Cmp(defaultStrictSecondaryMem) != 0 ||
			list.StorageEphemeral().Cmp(defaultStrictSecondaryEph) != 0 {
			t.Fatalf("native sidecar resources = %+v, want bounded defaults", sidecar)
		}
	}
	if rc := mutated.Spec.RuntimeClassName; rc == nil || *rc != runtimeClassNVIDIA {
		t.Fatalf("runtimeClassName = %v, want %s", rc, runtimeClassNVIDIA)
	}
	for _, v := range mutated.Spec.Volumes {
		if v.EmptyDir != nil && v.EmptyDir.Medium == corev1.StorageMediumMemory {
			t.Fatalf("webhook must not add a /dev/shm volume, got %+v", v)
		}
	}

	explicit := pod.DeepCopy()
	explicit.Spec.RuntimeClassName = new("custom")
	applyInstanceTypeToPodSpec(&explicit.Spec, &explicit.Annotations, it, false, true)
	if *explicit.Spec.RuntimeClassName != "custom" {
		t.Fatalf("explicit runtimeClassName overwritten: %s", *explicit.Spec.RuntimeClassName)
	}

	cpuOnly := pod.DeepCopy()
	applyInstanceTypeToPodSpec(&cpuOnly.Spec, &cpuOnly.Annotations, &v1.InstanceType{Spec: v1.InstanceTypeSpec{
		CPU: resource.MustParse("4"), Memory: resource.MustParse("16Gi"),
	}}, false, true)
	if cpuOnly.Spec.RuntimeClassName != nil {
		t.Fatalf("CPU flavor set runtimeClassName %q", *cpuOnly.Spec.RuntimeClassName)
	}

	// Unknown InstanceType is denied.
	podMissing := pod.DeepCopy()
	podMissing.Labels[naming.LabelInstanceType] = "missing-flavor"
	rawMissing, _ := json.Marshal(podMissing)
	respMissing := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Object:    runtime.RawExtension{Raw: rawMissing},
		},
	})
	if respMissing.Allowed {
		t.Fatal("expected unknown instanceType to be denied")
	}

	// Explicit rdma=true on a standalone Pod (no parent distributed workload owner) is denied.
	standaloneRDMA := pod.DeepCopy()
	standaloneRDMA.Labels[naming.LabelNetworkRDMA] = "true"
	rawStandaloneRDMA, _ := json.Marshal(standaloneRDMA)
	if resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Object:    runtime.RawExtension{Raw: rawStandaloneRDMA},
		},
	}); resp.Allowed {
		t.Fatal("expected standalone Pod with rdma=true to be denied")
	}

	// Explicit rdma=true on a sub-slice InstanceType (without spec.rdma) is denied even when owned by Job.
	isJobCtrl := true
	podSubRDMA := pod.DeepCopy()
	podSubRDMA.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "batch/v1",
		Kind:       "Job",
		Name:       "dist-job",
		Controller: &isJobCtrl,
	}}
	podSubRDMA.Labels[naming.LabelInstanceType] = "gpu-h800-4x"
	podSubRDMA.Labels[naming.LabelNetworkRDMA] = "true"
	rawSub, _ := json.Marshal(podSubRDMA)
	respSub := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: saJobController},
			Object:    runtime.RawExtension{Raw: rawSub},
		},
	})
	if respSub.Allowed {
		t.Fatal("expected rdma=true on non-RDMA sub-slice InstanceType to be denied")
	}

	// Invalid rdma label value is denied.
	podBadRDMA := pod.DeepCopy()
	podBadRDMA.Labels[naming.LabelNetworkRDMA] = "yes"
	rawBad, _ := json.Marshal(podBadRDMA)
	respBad := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Object:    runtime.RawExtension{Raw: rawBad},
		},
	})
	if respBad.Allowed {
		t.Fatal("expected invalid rdma label value to be denied")
	}
}

func TestPodMutatorRDMAModes(t *testing.T) {
	basePod := func() *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "dist-0",
				Namespace: "team-a",
				Labels: map[string]string{
					naming.LabelInstanceType: "gpu-h800-8x",
					naming.LabelNetworkRDMA:  "true",
				},
			},
			Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{{Name: "init", Image: "busybox"}},
				Containers:     []corev1.Container{{Name: "main", Image: "ubuntu"}},
			},
		}
	}

	// Multus mode (RoCE Spiderpool CNI): resources + authoritative annotations + cni-granted, without hostNetwork.
	multusIT := &v1.InstanceType{
		Spec: v1.InstanceTypeSpec{
			CPU: resource.MustParse("64"), Memory: resource.MustParse("512Gi"),
			GPU: 8, GPUModel: "NVIDIA-H800",
			RDMA: &v1.InstanceTypeRDMASpec{
				Mode:        v1.RDMAModeMultus,
				Resources:   corev1.ResourceList{"rdma/rdma_shared_device_a": resource.MustParse("1")},
				Annotations: map[string]string{"k8s.v1.cni.cncf.io/networks": "spiderpool/hca"},
			},
		},
	}
	multusPod := basePod()
	multusPod.Annotations = map[string]string{
		"custom/keep":                 "1",
		"k8s.v1.cni.cncf.io/networks": "evil/other-net",
	}
	applyInstanceTypeToPodSpec(&multusPod.Spec, &multusPod.Annotations, multusIT, true, true)
	if multusPod.Spec.HostNetwork {
		t.Fatal("Multus mode must not enable hostNetwork")
	}
	if multusPod.Annotations["k8s.v1.cni.cncf.io/networks"] != "spiderpool/hca" ||
		multusPod.Annotations[naming.AnnotationCNIGranted] != "true" ||
		multusPod.Annotations["custom/keep"] != "1" {
		t.Fatalf("Multus mode annotations = %+v", multusPod.Annotations)
	}
	if q := multusPod.Spec.Containers[0].Resources.Requests["rdma/rdma_shared_device_a"]; q.Value() != 1 {
		t.Fatalf("Multus mode rdma resource = %v, want 1", q.String())
	}
	if _, leaked := multusPod.Spec.InitContainers[0].Resources.Limits["rdma/rdma_shared_device_a"]; leaked {
		t.Fatal("init container must not receive RDMA extended resources")
	}
	if multusPod.Spec.NodeSelector[naming.LabelNetworkRDMA] != "true" {
		t.Fatalf("Multus mode nodeSelector = %+v, want rdma=true", multusPod.Spec.NodeSelector)
	}

	// IB mode: resources + nodeSelector + cni-granted marker only (no hostNetwork, no Multus CNI annotations).
	ibIT := &v1.InstanceType{
		Spec: v1.InstanceTypeSpec{
			CPU: resource.MustParse("64"), Memory: resource.MustParse("512Gi"),
			GPU: 8, GPUModel: "NVIDIA-H800",
			RDMA: &v1.InstanceTypeRDMASpec{
				Mode:      v1.RDMAModeIB,
				Resources: corev1.ResourceList{instancetype.ResourceRDMA: resource.MustParse("1")},
			},
		},
	}
	ibPod := basePod()
	applyInstanceTypeToPodSpec(&ibPod.Spec, &ibPod.Annotations, ibIT, true, true)
	if ibPod.Spec.HostNetwork || len(ibPod.Annotations) != 1 || ibPod.Annotations[naming.AnnotationCNIGranted] != "true" {
		t.Fatalf("IB mode expected no hostNetwork and only cni-granted=true: hostNet=%v ann=%+v", ibPod.Spec.HostNetwork, ibPod.Annotations)
	}
	if q := ibPod.Spec.Containers[0].Resources.Limits[instancetype.ResourceRDMA]; q.Value() != 1 {
		t.Fatalf("IB mode rdma resource = %v, want 1", q.String())
	}
}

func TestPodMutatorSkipsCompanionBuildNamespace(t *testing.T) {
	sch := runtime.NewScheme()
	_ = corev1.AddToScheme(sch)
	_ = v1.AddToScheme(sch)

	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Status: v1.WorkspaceStatus{
			Namespace:  "team-a",
			LocalQueue: "ondemand",
		},
	}
	buildNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-a-build",
			Labels: map[string]string{naming.LabelWorkspace: "team-a"},
		},
	}
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: "security:\n  exemptNamespaceSuffixes:\n    - \"-build\"\n"},
	}
	fc := fake.NewClientBuilder().WithScheme(sch).WithObjects(ws, buildNS, cfgCM).Build()
	m := &PodMutator{
		Client:  fc,
		Decoder: admission.NewDecoder(sch),
		Config:  &platformloader.Loader{Reader: fc, Namespace: platform.DefaultNamespace},
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "buildkit-job", Namespace: "team-a-build"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "buildkit", Image: "buildkit:v0.34"}}},
	}
	raw, _ := json.Marshal(pod)
	resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a-build",
			Object:    runtime.RawExtension{Raw: raw},
		},
	})
	if !resp.Allowed {
		t.Fatalf("expected build pod to be allowed, got %+v", resp)
	}
	if len(resp.Patches) != 0 {
		t.Fatalf("expected no patches for companion build namespace, got %+v", resp.Patches)
	}
}

func TestPodMutatorEnforcesInstanceTypeAndAuthoritativeOverwrite(t *testing.T) {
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
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Status:     v1.WorkspaceStatus{Namespace: "team-a", LocalQueue: naming.SpotQueueName},
	}
	itCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-4c16g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("4"),
			Memory: resource.MustParse("16Gi"),
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, itCPU).Build()
	devBoxCfg := newPlatformLoaderForTest(t, s, "integrations:\n  devBox: true\n")
	m := &PodMutator{Client: c, Decoder: admission.NewDecoder(s), Config: devBoxCfg}

	// Missing instance-type without workspace defaultInstanceType is denied.
	podNoIT := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "raw-0", Namespace: "team-a"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}}},
	}
	rawNoIT, _ := json.Marshal(podNoIT)
	respNoIT := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Object:    runtime.RawExtension{Raw: rawNoIT},
		},
	})
	if respNoIT.Allowed {
		t.Fatal("expected pod without instance-type to be denied")
	}

	// InstanceType in annotations only is ignored and denied in Strict mode.
	podAnnOnly := podNoIT.DeepCopy()
	podAnnOnly.Annotations = map[string]string{naming.LabelInstanceType: "cpu-4c16g"}
	rawAnnOnly, _ := json.Marshal(podAnnOnly)
	if respAnnOnly := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Object:    runtime.RawExtension{Raw: rawAnnOnly},
		},
	}); respAnnOnly.Allowed {
		t.Fatal("expected pod with instance-type only in annotations to be denied in Strict mode")
	}

	// Helper pod from trusted devbox controller is exempt from instance-type requirement,
	// whereas an untrusted tenant spoofing workload-role=helper on a standalone pod is denied.
	podHelper := podNoIT.DeepCopy()
	podHelper.Labels = map[string]string{labelWorkloadRole: workloadRoleHelper}
	rawHelper, _ := json.Marshal(podHelper)
	if respSpoof := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:workspace-accounts:tenant-a"},
			Object:    runtime.RawExtension{Raw: rawHelper},
		},
	}); respSpoof.Allowed {
		t.Fatal("expected untrusted standalone helper spoof to be denied")
	}
	// Untrusted tenant attaching fake Job ownerReference + helper label is also denied.
	isJobCtrl := true
	podFakeOwnerHelper := podHelper.DeepCopy()
	podFakeOwnerHelper.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "batch/v1",
		Kind:       "Job",
		Name:       "fake-job",
		Controller: &isJobCtrl,
	}}
	rawFakeOwnerHelper, _ := json.Marshal(podFakeOwnerHelper)
	if respFake := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:workspace-accounts:tenant-a"},
			Object:    runtime.RawExtension{Raw: rawFakeOwnerHelper},
		},
	}); respFake.Allowed {
		t.Fatal("expected untrusted fake-Job-owned helper spoof to be denied")
	}
	// Genuine kube-system:job-controller creating a DevBox helper pod is allowed
	// without InstanceType injection while still receiving baseline security hardening.
	if respJobHelper := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: saJobController},
			Object:    runtime.RawExtension{Raw: rawFakeOwnerHelper},
		},
	}); !respJobHelper.Allowed {
		t.Fatalf("expected job-controller helper pod allowed, got allowed=%v result=%+v",
			respJobHelper.Allowed, respJobHelper.Result)
	} else if _, hasIT := patchValueByPath(respJobHelper, "/metadata/labels/workspace.scclabs.dev~1instance-type"); hasIT {
		t.Fatalf("expected job-controller helper pod not to receive instance-type patch, got %+v", respJobHelper.Patches)
	}
	// Trusted platform controller (workspace-system) creating a helper pod is allowed with no patches;
	// devbox-system is no longer globally trusted on standalone pods.
	respHelper := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:workspace-system:controller"},
			Object:    runtime.RawExtension{Raw: rawHelper},
		},
	})
	if !respHelper.Allowed || len(respHelper.Patches) != 0 {
		t.Fatalf("expected trusted helper pod allowed with no patches, got allowed=%v patches=%v", respHelper.Allowed, respHelper.Patches)
	}

	// Authoritative overwrite replaces misaligned CPU/Memory and strips stray GPU on CPU flavor.
	misaligned := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "misaligned-0",
			Namespace: "team-a",
			Labels:    map[string]string{naming.LabelInstanceType: "cpu-4c16g"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "main",
				Image: "ubuntu",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:       resource.MustParse("60"),
						corev1.ResourceMemory:    resource.MustParse("400Gi"),
						instancetype.ResourceGPU: resource.MustParse("2"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:       resource.MustParse("60"),
						corev1.ResourceMemory:    resource.MustParse("400Gi"),
						instancetype.ResourceGPU: resource.MustParse("2"),
					},
				},
			}},
		},
	}
	applyInstanceTypeToPodSpec(&misaligned.Spec, &misaligned.Annotations, itCPU, false, true)
	gotRes := misaligned.Spec.Containers[0].Resources
	if gotRes.Requests.Cpu().Cmp(resource.MustParse("4")) != 0 ||
		gotRes.Limits.Memory().Cmp(resource.MustParse("16Gi")) != 0 {
		t.Fatalf("expected authoritative overwrite to 4C/16Gi, got %+v", gotRes)
	}
	if _, hasGPU := gotRes.Limits[instancetype.ResourceGPU]; hasGPU {
		t.Fatalf("expected stray GPU limit stripped on CPU flavor, got %+v", gotRes.Limits)
	}

	// Workspace defaultInstanceType fallback allows pods without explicit instance-type label.
	nsFallback := ns.DeepCopy()
	wsFallback := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				InstanceTypePolicy:  v1.InstanceTypePolicyStrict,
				DefaultInstanceType: "cpu-4c16g",
			},
		},
	}
	cFallback := fake.NewClientBuilder().WithScheme(s).WithObjects(nsFallback, wsFallback, itCPU).Build()
	mFallback := &PodMutator{Client: cFallback, Decoder: admission.NewDecoder(s)}
	respFallback := mFallback.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Object:    runtime.RawExtension{Raw: rawNoIT},
		},
	})
	if !respFallback.Allowed || len(respFallback.Patches) == 0 {
		t.Fatalf("expected fallback defaultInstanceType to allow and patch, got allowed=%v patches=%v result=%+v",
			respFallback.Allowed, respFallback.Patches, respFallback.Result)
	}

	// Job-owned Pod does not receive a conflicting Pod-level queue-name label.
	isCtrl := true
	jobPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "job-child-0",
			Namespace: "team-a",
			Labels:    map[string]string{naming.LabelInstanceType: "cpu-4c16g"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1",
				Kind:       "Job",
				Name:       "parent-job",
				Controller: &isCtrl,
			}},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}}},
	}
	rawJobPod, _ := json.Marshal(jobPod)
	respJobPod := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: saJobController},
			Object:    runtime.RawExtension{Raw: rawJobPod},
		},
	})
	if !respJobPod.Allowed {
		t.Fatalf("expected Job-owned pod allowed, got %+v", respJobPod.Result)
	}
	for _, p := range respJobPod.Patches {
		if p.Path == "/metadata/labels/kueue.x-k8s.io~1queue-name" {
			t.Fatalf("Job-owned pod must not be stamped with default queue label, got %+v", p)
		}
	}

	// Tenant forging Job ownerReference on a standalone Pod is denied.
	if respForgedJob := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: "alice@example.com"},
			Object:    runtime.RawExtension{Raw: rawJobPod},
		},
	}); respForgedJob.Allowed {
		t.Fatal("expected tenant forging Job ownerReference on Pod to be denied")
	}

	// Tenant ReplicaSet-owned Pod without instance-type is denied in Strict mode.
	rsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "tenant-web-abc",
			Namespace: "team-a",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "ReplicaSet",
				Name:       "tenant-web-rs",
				Controller: &isCtrl,
			}},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "nginx:1.27"}}},
	}
	rawRSPod, _ := json.Marshal(rsPod)
	if respTenantRS := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: saRSController},
			Object:    runtime.RawExtension{Raw: rawRSPod},
		},
	}); respTenantRS.Allowed {
		t.Fatal("expected tenant ReplicaSet pod without instance-type to be denied in Strict mode")
	}

	// Verified platform ReplicaSet-owned Pod carrying trusted-workload=true is allowed untouched.
	platformRSPod := rsPod.DeepCopy()
	platformRSPod.Annotations = map[string]string{naming.AnnotationTrustedWorkload: "true"}
	rawPlatformRSPod, _ := json.Marshal(platformRSPod)
	respRSPod := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: saRSController},
			Object:    runtime.RawExtension{Raw: rawPlatformRSPod},
		},
	})
	if !respRSPod.Allowed || len(respRSPod.Patches) != 0 {
		t.Fatalf("expected ReplicaSet platform pod allowed with no patches, got allowed=%v patches=%+v",
			respRSPod.Allowed, respRSPod.Patches)
	}
}

func TestPodMutatorOptionalInstanceType(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ext-ai",
			Labels: map[string]string{
				naming.LabelWorkspace:          "ext-ai",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "ext-ai"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				InstanceTypePolicy: v1.InstanceTypePolicyOptional,
			},
		},
	}
	itFullRDMA := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-5090-8x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("125"),
			Memory:   resource.MustParse("990Gi"),
			GPU:      8,
			GPUModel: "5090",
			RDMA: &v1.InstanceTypeRDMASpec{
				Mode:      v1.RDMAModeMultus,
				Resources: corev1.ResourceList{instancetype.ResourceRDMA: resource.MustParse("1")},
				Annotations: map[string]string{
					"k8s.v1.cni.cncf.io/networks": "spiderpool/hca",
				},
			},
		},
	}
	par2 := int32(2)
	comp2 := int32(2)
	distJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: "dist-job", Namespace: "ext-ai",
			UID:    types.UID("uid-dist-job"),
			Labels: map[string]string{naming.LabelNetworkRDMA: "true"},
		},
		Spec: batchv1.JobSpec{Parallelism: &par2, Completions: &comp2},
	}
	distJobWL := newTestKueueWorkload("ext-ai", "job-dist-job-1", naming.OndemandQueueName, distJob.UID, true)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, itFullRDMA, distJob, distJobWL).Build()
	m := &PodMutator{Client: c, Decoder: admission.NewDecoder(s), KueueEnabled: true}

	// Native GPU pod without instance-type: allowed, gets runtimeClassName=nvidia, GPU toleration, default queue.
	gpuPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "train-0", Namespace: "ext-ai"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "pytorch:latest",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:       resource.MustParse("16"),
						corev1.ResourceMemory:    resource.MustParse("120Gi"),
						instancetype.ResourceGPU: resource.MustParse("2"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:       resource.MustParse("16"),
						corev1.ResourceMemory:    resource.MustParse("120Gi"),
						instancetype.ResourceGPU: resource.MustParse("2"),
					},
				},
			}},
		},
	}
	rawGPU, _ := json.Marshal(gpuPod)
	respGPU := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "ext-ai",
			Object:    runtime.RawExtension{Raw: rawGPU},
		},
	})
	if !respGPU.Allowed || len(respGPU.Patches) == 0 {
		t.Fatalf("expected optional GPU pod allowed and patched, got allowed=%v patches=%+v result=%+v",
			respGPU.Allowed, respGPU.Patches, respGPU.Result)
	}
	var gotRC, gotTol, gotQueue bool
	for _, p := range respGPU.Patches {
		switch p.Path {
		case "/spec/runtimeClassName":
			if p.Value == runtimeClassNVIDIA {
				gotRC = true
			}
		case "/spec/tolerations":
			gotTol = true
		case "/metadata/labels":
			gotQueue = true
		}
	}
	if !gotRC || !gotTol || !gotQueue {
		t.Fatalf("expected runtimeClassName, GPU toleration, and queue patches, got %+v", respGPU.Patches)
	}

	// GPU pod exceeding maxCPUPerGPU (1 GPU + 64C > 24C) is denied.
	excessGPU := gpuPod.DeepCopy()
	excessGPU.Spec.Containers[0].Resources.Requests[instancetype.ResourceGPU] = resource.MustParse("1")
	excessGPU.Spec.Containers[0].Resources.Limits[instancetype.ResourceGPU] = resource.MustParse("1")
	excessGPU.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("64")
	excessGPU.Spec.Containers[0].Resources.Limits[corev1.ResourceCPU] = resource.MustParse("64")
	rawExcessGPU, _ := json.Marshal(excessGPU)
	if resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "ext-ai",
			Object:    runtime.RawExtension{Raw: rawExcessGPU},
		},
	}); resp.Allowed {
		t.Fatal("expected 1 GPU + 64C pod to be denied by optional-mode CPU-per-GPU guardrail")
	}

	// CPU-only pod exceeding maxCPUOnlyPodCPU (64C > 32C) is denied.
	excessCPU := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "big-cpu", Namespace: "ext-ai"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "worker",
				Image: "python:3.12",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("64"),
						corev1.ResourceMemory: resource.MustParse("32Gi"),
					},
				},
			}},
		},
	}
	rawExcessCPU, _ := json.Marshal(excessCPU)
	if resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "ext-ai",
			Object:    runtime.RawExtension{Raw: rawExcessCPU},
		},
	}); resp.Allowed {
		t.Fatal("expected 64C CPU-only pod to be denied by optional-mode guardrail")
	}

	// Burstable limits > requests (requests=1C, limits=64C on 1 GPU) is denied by upper-bound check.
	burstableGPU := gpuPod.DeepCopy()
	burstableGPU.Spec.Containers[0].Resources.Requests[instancetype.ResourceGPU] = resource.MustParse("1")
	burstableGPU.Spec.Containers[0].Resources.Limits[instancetype.ResourceGPU] = resource.MustParse("1")
	burstableGPU.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("1")
	burstableGPU.Spec.Containers[0].Resources.Limits[corev1.ResourceCPU] = resource.MustParse("64")
	rawBurstable, _ := json.Marshal(burstableGPU)
	if resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "ext-ai",
			Object:    runtime.RawExtension{Raw: rawBurstable},
		},
	}); resp.Allowed {
		t.Fatal("expected burstable limits=64C with requests=1C on 1 GPU to be denied")
	}

	// Sub-node GPU pod (2 GPUs) owned by Job with rdma=true without instance-type is denied.
	isCtrl := true
	subRDMA := gpuPod.DeepCopy()
	subRDMA.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "batch/v1",
		Kind:       "Job",
		Name:       "dist-job",
		Controller: &isCtrl,
	}}
	subRDMA.Labels = map[string]string{naming.LabelNetworkRDMA: "true"}
	rawSubRDMA, _ := json.Marshal(subRDMA)
	if resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "ext-ai",
			UserInfo:  authnv1.UserInfo{Username: saJobController},
			Object:    runtime.RawExtension{Raw: rawSubRDMA},
		},
	}); resp.Allowed {
		t.Fatal("expected 2-GPU pod with rdma=true to be denied (not full-node)")
	}

	// Direct rdma/hca or nvidia.com/mig-* device request in Optional mode without rdma=true is denied.
	smuggleDevice := gpuPod.DeepCopy()
	smuggleDevice.Spec.Containers[0].Resources.Limits[instancetype.ResourceRDMA] = resource.MustParse("1")
	rawSmuggleDevice, _ := json.Marshal(smuggleDevice)
	if resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "ext-ai",
			Object:    runtime.RawExtension{Raw: rawSmuggleDevice},
		},
	}); resp.Allowed {
		t.Fatal("expected direct rdma/hca request in Optional mode to be denied")
	}

	// Standalone 8-GPU pod with rdma=true (no parent owner) is denied.
	standaloneFullRDMA := gpuPod.DeepCopy()
	standaloneFullRDMA.Labels = map[string]string{naming.LabelNetworkRDMA: "true"}
	standaloneFullRDMA.Spec.Containers[0].Resources.Requests[instancetype.ResourceGPU] = resource.MustParse("8")
	standaloneFullRDMA.Spec.Containers[0].Resources.Limits[instancetype.ResourceGPU] = resource.MustParse("8")
	rawStandaloneFullRDMA, _ := json.Marshal(standaloneFullRDMA)
	if resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "ext-ai",
			Object:    runtime.RawExtension{Raw: rawStandaloneFullRDMA},
		},
	}); resp.Allowed {
		t.Fatal("expected standalone 8-GPU pod with rdma=true to be denied")
	}

	// Job-owned full-node GPU pod (8 GPUs) with rdma=true without instance-type is allowed
	// and gets Spiderpool Multus annotations + cni-granted + rdma/hca without hostNetwork.
	fullRDMA := standaloneFullRDMA.DeepCopy()
	fullRDMA.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "batch/v1",
		Kind:       "Job",
		Name:       "dist-job",
		UID:        distJob.UID,
		Controller: &isCtrl,
	}}
	fullRDMA.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("120")
	fullRDMA.Spec.Containers[0].Resources.Limits[corev1.ResourceCPU] = resource.MustParse("120")
	fullRDMA.Spec.Containers[0].Resources.Requests[corev1.ResourceMemory] = resource.MustParse("900Gi")
	fullRDMA.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("900Gi")
	rawFullRDMA, _ := json.Marshal(fullRDMA)
	respFullRDMA := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "ext-ai",
			UserInfo:  authnv1.UserInfo{Username: saJobController},
			Object:    runtime.RawExtension{Raw: rawFullRDMA},
		},
	})
	if !respFullRDMA.Allowed {
		t.Fatalf("expected full-node 8-GPU pod with rdma=true allowed, got %+v", respFullRDMA.Result)
	}
	var gotHostNet, gotRDMARes, gotAnnotations bool
	for _, p := range respFullRDMA.Patches {
		if p.Path == "/spec/hostNetwork" && p.Value == true {
			gotHostNet = true
		}
		if p.Path == "/spec/containers/0/resources/limits/rdma~1hca" {
			gotRDMARes = true
		}
		if p.Path == "/metadata/annotations" {
			gotAnnotations = true
		}
	}
	if gotHostNet || !gotRDMARes || !gotAnnotations {
		t.Fatalf("expected Multus annotations + rdma/hca without hostNetwork, got hostNet=%v rdma=%v ann=%v patches=%+v",
			gotHostNet, gotRDMARes, gotAnnotations, respFullRDMA.Patches)
	}

	// Optional-mode pod smuggling rdma/hca without rdma=true is denied.
	smuggledOpt := gpuPod.DeepCopy()
	smuggledOpt.Spec.Containers[0].Resources.Requests[instancetype.ResourceRDMA] = resource.MustParse("1")
	smuggledOpt.Spec.Containers[0].Resources.Limits[instancetype.ResourceRDMA] = resource.MustParse("1")
	rawSmuggledOpt, _ := json.Marshal(smuggledOpt)
	if resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "ext-ai",
			Object:    runtime.RawExtension{Raw: rawSmuggledOpt},
		},
	}); resp.Allowed {
		t.Fatal("expected Optional-mode pod smuggling rdma/hca without rdma=true to be denied")
	}
}

func TestPodMutatorSecurityHardening(t *testing.T) {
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
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Status:     v1.WorkspaceStatus{Namespace: "team-a", LocalQueue: naming.OndemandQueueName},
	}
	itRDMA := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-5090-8x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("125"),
			Memory:   resource.MustParse("990Gi"),
			GPU:      8,
			GPUModel: "NVIDIA-GeForce-RTX-5090",
			RDMA: &v1.InstanceTypeRDMASpec{
				Mode:      v1.RDMAModeMultus,
				Resources: corev1.ResourceList{instancetype.ResourceRDMA: resource.MustParse("1")},
				Annotations: map[string]string{
					"k8s.v1.cni.cncf.io/networks": "spiderpool/hca",
				},
			},
		},
	}
	par2, comp2 := int32(2), int32(2)
	multiJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: "dist-job", Namespace: "team-a",
			Labels: map[string]string{naming.LabelNetworkRDMA: "true"},
		},
		Spec: batchv1.JobSpec{Parallelism: &par2, Completions: &comp2},
	}
	par1, comp1 := int32(1), int32(1)
	singleJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: "single-job", Namespace: "team-a",
			Labels: map[string]string{naming.LabelNetworkRDMA: "true"},
		},
		Spec: batchv1.JobSpec{Parallelism: &par1, Completions: &comp1},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, itRDMA, multiJob, singleJob).Build()
	m := &PodMutator{Client: c, Decoder: admission.NewDecoder(s)}

	admitAs := func(user string, p *corev1.Pod) admission.Response {
		raw, _ := json.Marshal(p)
		return m.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Namespace: "team-a",
				UserInfo:  authnv1.UserInfo{Username: user},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}
	admit := func(p *corev1.Pod) admission.Response {
		return admitAs("alice@example.com", p)
	}

	// Forging kueue.x-k8s.io/managed=true without schedulingGates is denied.
	if resp := admit(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "forged-kueue", Namespace: "team-a",
			Labels: map[string]string{
				naming.LabelInstanceType: "gpu-5090-8x",
				labelKueueManaged:        "true",
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}}},
	}); resp.Allowed {
		t.Fatal("expected forged kueue.x-k8s.io/managed without schedulingGates to be denied")
	}

	// Direct hostNetwork and nodeName are denied.
	if resp := admit(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "hostnet-0", Namespace: "team-a",
			Labels: map[string]string{naming.LabelInstanceType: "gpu-5090-8x", naming.LabelNetworkRDMA: "true"},
		},
		Spec: corev1.PodSpec{HostNetwork: true, Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}}},
	}); resp.Allowed {
		t.Fatal("expected spec.hostNetwork=true to be denied")
	}
	if resp := admit(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pinned-0", Namespace: "team-a",
			Labels: map[string]string{naming.LabelInstanceType: "gpu-5090-8x"},
		},
		Spec: corev1.PodSpec{NodeName: "mn-10-243-144-51", Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}}},
	}); resp.Allowed {
		t.Fatal("expected spec.nodeName to be denied")
	}

	// Bare Pod and single-replica Job Pod with rdma=true are denied.
	bareRDMA := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "bare-rdma", Namespace: "team-a",
			Labels: map[string]string{naming.LabelInstanceType: "gpu-5090-8x", naming.LabelNetworkRDMA: "true"},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}}},
	}
	if resp := admit(bareRDMA); resp.Allowed {
		t.Fatal("expected standalone bare Pod with rdma=true to be denied")
	}
	isCtrl := true
	singleJobPod := bareRDMA.DeepCopy()
	singleJobPod.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "batch/v1", Kind: "Job", Name: "single-job", Controller: &isCtrl,
	}}
	if resp := admitAs(saJobController, singleJobPod); resp.Allowed {
		t.Fatal("expected single-replica Job Pod with rdma=true to be denied")
	}

	// Multi-node Job Pod strips forged static IP, overwrites Spiderpool NAD, stamps cni-granted, seccomp, drop NET_RAW.
	multiJobPod := bareRDMA.DeepCopy()
	multiJobPod.Annotations = map[string]string{
		"ipam.spidernet.io/ip":        "10.243.144.1",
		"k8s.v1.cni.cncf.io/networks": "evil/net",
	}
	multiJobPod.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "batch/v1", Kind: "Job", Name: "dist-job", Controller: &isCtrl,
	}}
	resp := admitAs(saJobController, multiJobPod)
	if !resp.Allowed || len(resp.Patches) == 0 {
		t.Fatalf("expected multi-node RDMA Job Pod allowed with patches, got allowed=%v result=%+v", resp.Allowed, resp.Result)
	}
	var sawNAD, sawGranted, sawRemoveStaticIP, sawSeccomp, sawDropNetRaw bool
	for _, p := range resp.Patches {
		if p.Path == "/metadata/annotations/k8s.v1.cni.cncf.io~1networks" && p.Value == "spiderpool/hca" {
			sawNAD = true
		}
		if p.Path == "/metadata/annotations/security.workspace.scclabs.dev~1cni-granted" && p.Value == "true" {
			sawGranted = true
		}
		if p.Operation == "remove" && p.Path == "/metadata/annotations/ipam.spidernet.io~1ip" {
			sawRemoveStaticIP = true
		}
		if p.Path == "/spec/securityContext" {
			sawSeccomp = true
		}
		if p.Path == "/spec/containers/0/securityContext" {
			sawDropNetRaw = true
		}
	}
	if !sawNAD || !sawGranted || !sawRemoveStaticIP || !sawSeccomp || !sawDropNetRaw {
		t.Fatalf("missing security patches: nad=%v granted=%v removeStaticIP=%v seccomp=%v dropNetRaw=%v patches=%+v",
			sawNAD, sawGranted, sawRemoveStaticIP, sawSeccomp, sawDropNetRaw, resp.Patches)
	}

	// Secondary container or sidecar initContainer stealing GPU/RDMA is denied.
	always := corev1.ContainerRestartPolicyAlways
	if resp := admit(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "steal-c2", Namespace: "team-a",
			Labels: map[string]string{naming.LabelInstanceType: "gpu-5090-8x"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{Name: "main", Image: "ubuntu"},
				{
					Name: "steal", Image: "ubuntu",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{instancetype.ResourceGPU: resource.MustParse("1")},
					},
				},
			},
		},
	}); resp.Allowed {
		t.Fatal("expected secondary container requesting nvidia.com/gpu to be denied")
	}
	if resp := admit(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "steal-sidecar", Namespace: "team-a",
			Labels: map[string]string{naming.LabelInstanceType: "gpu-5090-8x"},
		},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{{
				Name: "sidecar", Image: "ubuntu", RestartPolicy: &always,
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{instancetype.ResourceRDMA: resource.MustParse("1")},
				},
			}},
			Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}},
		},
	}); resp.Allowed {
		t.Fatal("expected sidecar initContainer requesting rdma/hca to be denied")
	}

	// Secondary container exceeding InstanceType CPU is denied; valid sidecar CPU/Mem is deducted from containers[0].
	if resp := admit(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "overflow-c2", Namespace: "team-a",
			Labels: map[string]string{naming.LabelInstanceType: "gpu-5090-8x"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{Name: "main", Image: "ubuntu"},
				{
					Name: "heavy-sidecar", Image: "ubuntu",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("125")},
					},
				},
			},
		},
	}); resp.Allowed {
		t.Fatal("expected secondary container consuming >= 100% of InstanceType CPU to be denied")
	}

	sidecarPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "valid-sidecar", Namespace: "team-a",
			Labels: map[string]string{naming.LabelInstanceType: "gpu-5090-8x"},
		},
		Spec: corev1.PodSpec{
			Resources: &corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("999")},
			},
			InitContainers: []corev1.Container{
				{Name: "prep", Image: "busybox"},
			},
			Containers: []corev1.Container{
				{Name: "main", Image: "ubuntu"},
				{
					Name: "logger", Image: "ubuntu",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("5")},
						Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("5")},
					},
				},
			},
		},
	}
	applyInstanceTypeToPodSpec(&sidecarPod.Spec, &sidecarPod.Annotations, itRDMA, false, true)
	if sidecarPod.Spec.Resources != nil {
		t.Fatalf("expected Pod-level spec.resources cleared in Strict mode, got %+v", sidecarPod.Spec.Resources)
	}
	if got := sidecarPod.Spec.Containers[0].Resources.Requests.Cpu().MilliValue(); got != 120000 {
		t.Fatalf("expected primary container CPU deducted to 120000m (125C - 5C), got %dm", got)
	}
	if gotInit := sidecarPod.Spec.InitContainers[0].Resources.Requests.Cpu().MilliValue(); gotInit != 120000 {
		t.Fatalf("expected un-sized initContainer CPU deducted to 120000m, got %dm", gotInit)
	}

	// Native sidecar initContainer (120C) + regular initContainer (10C) > 125C slice is denied.
	if resp := admit(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sidecar-init-2x", Namespace: "team-a",
			Labels: map[string]string{naming.LabelInstanceType: "gpu-5090-8x"},
		},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{
				{
					Name: "mesh", Image: "envoy", RestartPolicy: &always,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("120")},
					},
				},
				{
					Name: "heavy-init", Image: "ubuntu",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10")},
					},
				},
			},
			Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}},
		},
	}); resp.Allowed {
		t.Fatal("expected sidecar (120C) + regular initContainer (10C) > 125C slice to be denied")
	}

	// Forging kueue.x-k8s.io/managed=true with non-Kueue schedulingGates is denied.
	if resp := admit(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "fake-gate", Namespace: "team-a",
			Labels: map[string]string{naming.LabelInstanceType: "gpu-5090-8x", labelKueueManaged: "true"},
		},
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{{Name: "user.io/gate"}},
			Containers:      []corev1.Container{{Name: "main", Image: "ubuntu"}},
		},
	}); resp.Allowed {
		t.Fatal("expected forged kueue.x-k8s.io/managed with non-Kueue schedulingGate to be denied")
	}

	// Single-Pod DevBox with rdma=true is denied even when created by trusted devbox-system SA.
	devboxPod := bareRDMA.DeepCopy()
	devboxPod.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "devbox.scclabs.dev/v1alpha1", Kind: "DevBox", Name: "my-devbox", Controller: &isCtrl,
	}}
	if resp := admitAs("system:serviceaccount:devbox-system:controller", devboxPod); resp.Allowed {
		t.Fatal("expected single-Pod DevBox with rdma=true to be denied even for trusted devbox-system SA")
	}
}

func TestPodMutatorBasicProfileAndSecurityHardening(t *testing.T) {
	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	_ = v1.AddToScheme(s)

	// Namespace carries workspace.scclabs.dev/instance-type-policy=Optional while Workspace omits spec.compute.
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "oss-ns",
			Labels: map[string]string{
				naming.LabelWorkspace:          "oss-ns",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "oss-ns"},
		Status:     v1.WorkspaceStatus{Namespace: "oss-ns"},
	}
	badCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-env-cm", Namespace: "oss-ns"},
		Data:       map[string]string{"NVIDIA_VISIBLE_DEVICES": "all"},
	}
	badSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-env-sec", Namespace: "oss-ns"},
		Data:       map[string][]byte{"VISIBLE_DEVICES": []byte("all")},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, badCM, badSecret).Build()
	m := &PodMutator{
		Client:            c,
		Decoder:           admission.NewDecoder(s),
		KueueEnabled:      false,
		TrustedSAPrefixes: BuildTrustedSAPrefixes("workspace-system", "", nil),
	}

	// Verify explicit empty trusted SA prefixes excludes devbox-system and kubeport-system.
	if len(m.TrustedSAPrefixes) != 1 || m.TrustedSAPrefixes[0] != "system:serviceaccount:workspace-system:" {
		t.Fatalf("unexpected explicit empty trusted prefixes: %v", m.TrustedSAPrefixes)
	}

	admit := func(pod *corev1.Pod) admission.Response {
		raw, _ := json.Marshal(pod)
		return m.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Namespace: "oss-ns",
				UserInfo:  authnv1.UserInfo{Username: "alice@example.com"},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	// Basic profile (KueueEnabled=false + Namespace Optional label): native Pod allowed without queue-name patch.
	nativePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "vllm-cpu", Namespace: "oss-ns"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "app", Image: "vllm:latest"}},
		},
	}
	resp := admit(nativePod)
	if !resp.Allowed {
		t.Fatalf("expected native Pod allowed via Namespace Optional label, got %+v", resp.Result)
	}
	for _, p := range resp.Patches {
		if strings.Contains(p.Path, "queue-name") || strings.Contains(fmt.Sprint(p.Value), labelKueueQueueName) {
			t.Fatalf("KueueEnabled=false must not inject queue-name patch: %+v", p)
		}
	}

	// 0-GPU Pod requesting runtimeClassName=nvidia is denied.
	nvidiaRC := runtimeClassNVIDIA
	zeroGPUNvidia := nativePod.DeepCopy()
	zeroGPUNvidia.Spec.RuntimeClassName = &nvidiaRC
	if r := admit(zeroGPUNvidia); r.Allowed {
		t.Fatal("expected 0-GPU Pod with runtimeClassName=nvidia to be denied")
	}

	// Pod with explicit NVIDIA_VISIBLE_DEVICES env is denied.
	envPod := nativePod.DeepCopy()
	envPod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NVIDIA_VISIBLE_DEVICES", Value: "all"}}
	if r := admit(envPod); r.Allowed {
		t.Fatal("expected Pod with NVIDIA_VISIBLE_DEVICES env to be denied")
	}

	// Pod referencing ConfigMap containing NVIDIA_VISIBLE_DEVICES via envFrom is denied.
	envFromCM := nativePod.DeepCopy()
	envFromCM.Spec.Containers[0].EnvFrom = []corev1.EnvFromSource{{
		ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "gpu-env-cm"}},
	}}
	if r := admit(envFromCM); r.Allowed {
		t.Fatal("expected Pod with envFrom ConfigMap defining NVIDIA_VISIBLE_DEVICES to be denied")
	}

	// Pod referencing Secret via envFrom prefix forming NVIDIA_VISIBLE_DEVICES is denied.
	envFromSec := nativePod.DeepCopy()
	envFromSec.Spec.Containers[0].EnvFrom = []corev1.EnvFromSource{{
		Prefix:    "NVIDIA_",
		SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "gpu-env-sec"}},
	}}
	if r := admit(envFromSec); r.Allowed {
		t.Fatal("expected Pod with envFrom Secret prefix NVIDIA_ + VISIBLE_DEVICES to be denied")
	}

	// emptyDir with medium=Memory without sizeLimit is denied; with positive sizeLimit is allowed.
	memVolNoLimit := nativePod.DeepCopy()
	memVolNoLimit.Spec.Volumes = []corev1.Volume{{
		Name:         "shm",
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}},
	}}
	if r := admit(memVolNoLimit); r.Allowed {
		t.Fatal("expected emptyDir medium=Memory without sizeLimit to be denied")
	}
	shmLimit := resource.MustParse("1Gi")
	memVolWithLimit := memVolNoLimit.DeepCopy()
	memVolWithLimit.Spec.Volumes[0].EmptyDir.SizeLimit = &shmLimit
	if r := admit(memVolWithLimit); !r.Allowed {
		t.Fatalf("expected emptyDir medium=Memory with sizeLimit allowed, got %+v", r.Result)
	}

	// Forged workspace.scclabs.dev/* pool toleration is denied.
	poolTolPod := nativePod.DeepCopy()
	poolTolPod.Spec.Tolerations = []corev1.Toleration{{
		Key:      naming.TaintDedicatedPool,
		Operator: corev1.TolerationOpExists,
		Effect:   corev1.TaintEffectNoSchedule,
	}}
	if r := admit(poolTolPod); r.Allowed {
		t.Fatal("expected forged workspace.scclabs.dev/dedicated toleration to be denied")
	}
}

func TestPodMutatorOverlayNRIStripShmBackfillAndCapabilities(t *testing.T) {
	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	_ = v1.AddToScheme(s)

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-a",
			Labels: map[string]string{naming.LabelWorkspace: "team-a"},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Status:     v1.WorkspaceStatus{Namespace: "team-a", LocalQueue: "ondemand"},
	}
	itGPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-4x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("56"),
			Memory:   resource.MustParse("480Gi"),
			GPU:      4,
			GPUModel: "h800",
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, itGPU).Build()
	overlayCfg := newPlatformLoaderForTest(t, s, "integrations:\n  overlayNRI: true\n")
	m := &PodMutator{
		Client:       c,
		Decoder:      admission.NewDecoder(s),
		Config:       overlayCfg,
		KueueEnabled: true,
	}

	admitAs := func(user string, pod *corev1.Pod) admission.Response {
		raw, _ := json.Marshal(pod)
		return m.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-a",
				UserInfo:  authnv1.UserInfo{Username: user},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	// Non-trusted Pod carrying overlay.nri.scclabs.dev/* annotations has them stripped on CREATE.
	nriSpoof := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "nri-spoof", Namespace: "team-a",
			Labels: map[string]string{naming.LabelInstanceType: "gpu-4x"},
			Annotations: map[string]string{
				"overlay.nri.scclabs.dev/mount.app":            "/mnt/pvc",
				"overlay.nri.scclabs.dev/reset.app":            "true",
				"overlay.nri.scclabs.dev/shm-size-percent.app": "100",
				"user.example.com/keep":                        "yes",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "app", Image: "ubuntu"}},
		},
	}
	resp := admitAs("alice@example.com", nriSpoof)
	if !resp.Allowed {
		t.Fatalf("expected non-trusted Pod with stripped overlay.nri annotations allowed, got %+v", resp.Result)
	}
	removed := map[string]bool{}
	for _, p := range resp.Patches {
		if p.Operation == "remove" && strings.HasPrefix(p.Path, "/metadata/annotations/") {
			removed[p.Path] = true
		}
	}
	for _, want := range []string{
		"/metadata/annotations/overlay.nri.scclabs.dev~1mount.app",
		"/metadata/annotations/overlay.nri.scclabs.dev~1reset.app",
		"/metadata/annotations/overlay.nri.scclabs.dev~1shm-size-percent.app",
	} {
		if !removed[want] {
			t.Errorf("expected patch removing %s, got patches=%+v", want, resp.Patches)
		}
	}

	// Non-trusted Pod requesting capabilities.add: [IPC_LOCK] is denied under PSA baseline.
	ipcLockPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ipc-lock-pod", Namespace: "team-a",
			Labels: map[string]string{naming.LabelInstanceType: "gpu-4x"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "app",
				Image: "ubuntu",
				SecurityContext: &corev1.SecurityContext{
					Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"IPC_LOCK"}},
				},
			}},
		},
	}
	if r := admitAs("alice@example.com", ipcLockPod); r.Allowed {
		t.Fatal("expected Pod with capabilities.add=[IPC_LOCK] to be denied under PSA baseline")
	}

	// Trusted devbox-system Pod with InstanceType + overlay.nri.scclabs.dev/shm-size-percent.devbox=50:
	// annotations preserved and /dev/shm emptyDir.sizeLimit backfilled to 50% of container memory limit.
	devboxPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "my-devbox", Namespace: "team-a",
			Labels: map[string]string{naming.LabelInstanceType: "gpu-4x"},
			Annotations: map[string]string{
				"overlay.nri.scclabs.dev/mount.devbox":            "/mnt/.devbox-rootdisk",
				"overlay.nri.scclabs.dev/shm-size-percent.devbox": "50",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "devbox",
				Image: "ubuntu",
				VolumeMounts: []corev1.VolumeMount{
					{Name: "shm", MountPath: "/dev/shm"},
				},
			}},
			Volumes: []corev1.Volume{{
				Name: "shm",
				VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory},
				},
			}},
		},
	}
	applyInstanceTypeToPodSpec(&devboxPod.Spec, &devboxPod.Annotations, itGPU, false, true)
	backfillOverlayShmSizeLimits(devboxPod)
	if devboxPod.Spec.Volumes[0].EmptyDir.SizeLimit == nil {
		t.Fatal("expected /dev/shm emptyDir.sizeLimit to be backfilled")
	}
	wantShm := resource.MustParse("240Gi")
	if devboxPod.Spec.Volumes[0].EmptyDir.SizeLimit.Value() != wantShm.Value() {
		t.Fatalf("backfilled /dev/shm sizeLimit = %s, want %s",
			devboxPod.Spec.Volumes[0].EmptyDir.SizeLimit.String(), wantShm.String())
	}
	if devboxPod.Annotations["overlay.nri.scclabs.dev/mount.devbox"] != "/mnt/.devbox-rootdisk" {
		t.Fatal("expected trusted devbox-system overlay.nri annotations to be preserved")
	}

	// Sidecar memory deduction is accounted for, and container is matched by name (not hardcoded index 0).
	sidecarDevbox := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "my-devbox-sidecar", Namespace: "team-a",
			Annotations: map[string]string{
				"overlay.nri.scclabs.dev/shm-size-percent.devbox": "50",
				"overlay.nri.scclabs.dev/shm-size-percent.helper": "25",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:  "devbox",
					Image: "ubuntu",
					VolumeMounts: []corev1.VolumeMount{
						{Name: "devbox-shm", MountPath: "/dev/shm"},
					},
				},
				{
					Name:  "helper",
					Image: "ubuntu",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("80Gi")},
						Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("80Gi")},
					},
					VolumeMounts: []corev1.VolumeMount{
						{Name: "helper-shm", MountPath: "/dev/shm"},
					},
				},
			},
			Volumes: []corev1.Volume{
				{
					Name: "devbox-shm",
					VolumeSource: corev1.VolumeSource{
						EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory},
					},
				},
				{
					Name: "helper-shm",
					VolumeSource: corev1.VolumeSource{
						EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory},
					},
				},
			},
		},
	}
	applyInstanceTypeToPodSpec(&sidecarDevbox.Spec, &sidecarDevbox.Annotations, itGPU, false, true)
	backfillOverlayShmSizeLimits(sidecarDevbox)
	// devbox gets 480Gi - 80Gi = 400Gi -> 50% = 200Gi; helper has 80Gi -> 25% = 20Gi.
	wantDevboxShm := resource.MustParse("200Gi")
	wantHelperShm := resource.MustParse("20Gi")
	if got := sidecarDevbox.Spec.Volumes[0].EmptyDir.SizeLimit; got == nil || got.Value() != wantDevboxShm.Value() {
		t.Fatalf("devbox-shm sizeLimit = %v, want %s", got, wantDevboxShm.String())
	}
	if got := sidecarDevbox.Spec.Volumes[1].EmptyDir.SizeLimit; got == nil || got.Value() != wantHelperShm.Value() {
		t.Fatalf("helper-shm sizeLimit = %v, want %s", got, wantHelperShm.String())
	}

	// Existing explicit /dev/shm sizeLimit must never be overwritten.
	existingLimit := resource.MustParse("64Gi")
	presetShmPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "preset-shm", Namespace: "team-a",
			Annotations: map[string]string{"overlay.nri.scclabs.dev/shm-size-percent.devbox": "50"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:         "devbox",
				Image:        "ubuntu",
				VolumeMounts: []corev1.VolumeMount{{Name: "shm", MountPath: "/dev/shm"}},
			}},
			Volumes: []corev1.Volume{{
				Name: "shm",
				VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{
						Medium:    corev1.StorageMediumMemory,
						SizeLimit: &existingLimit,
					},
				},
			}},
		},
	}
	applyInstanceTypeToPodSpec(&presetShmPod.Spec, &presetShmPod.Annotations, itGPU, false, true)
	backfillOverlayShmSizeLimits(presetShmPod)
	if got := presetShmPod.Spec.Volumes[0].EmptyDir.SizeLimit; got == nil || got.Value() != existingLimit.Value() {
		t.Fatalf("existing /dev/shm sizeLimit was overwritten: got %v, want %s", got, existingLimit.String())
	}
}

func TestPodMutatorSpotQueueAlignmentAndStandaloneNamespace(t *testing.T) {
	s := testScheme(t)
	itCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-4c16g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("4"),
			Memory: resource.MustParse("16Gi"),
		},
	}
	nsSpot := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "tidal-ns",
			Labels: map[string]string{
				naming.LabelWorkspace:     "tidal-ns",
				naming.LabelWebhookMutate: "true",
				naming.LabelKueueManaged:  "true",
			},
		},
	}
	wsSpot := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "tidal-ns"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue:        naming.SpotQueueName,
				DefaultInstanceType: "cpu-4c16g",
			},
		},
	}
	nsOnDemand := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "prod-ns",
			Labels: map[string]string{
				naming.LabelWorkspace: "prod-ns",
			},
		},
	}
	wsOnDemand := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "prod-ns"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue:        naming.OndemandQueueName,
				DefaultInstanceType: "cpu-4c16g",
				OnDemand:            &v1.WorkspaceElasticQueueSpec{Enabled: new(true)},
			},
		},
	}
	// Workspace without defaultQueue falls back to platform compute.defaultQueue=spot.
	nsPlatformDefault := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "fallback-ns",
			Labels: map[string]string{
				naming.LabelWorkspace:     "fallback-ns",
				naming.LabelWebhookMutate: "true",
			},
		},
	}
	wsPlatformDefault := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "fallback-ns"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultInstanceType: "cpu-4c16g",
			},
		},
	}
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: "workspace-system"},
		Data: map[string]string{
			"config.yaml": "compute:\n  ondemandEnabled: false\n  defaultQueue: spot\n",
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(nsSpot, wsSpot, nsOnDemand, wsOnDemand, nsPlatformDefault, wsPlatformDefault, itCPU, cfgCM).Build()
	m := &PodMutator{
		Client:       c,
		Decoder:      admission.NewDecoder(s),
		KueueEnabled: true,
		Config:       &platformloader.Loader{Reader: c, Namespace: "workspace-system"},
	}

	admit := func(nsName string, pod *corev1.Pod) admission.Response {
		raw, err := json.Marshal(pod)
		if err != nil {
			t.Fatalf("marshal pod: %v", err)
		}
		return m.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: nsName,
				UserInfo:  authnv1.UserInfo{Username: "alice@example.com"},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	// 1. Standalone spot namespace: injects queue-name=spot, queue-class=Spot, priorityClassName=kp-spot-opportunistic.
	spotPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p-spot", Namespace: "tidal-ns"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}}},
	}
	resp := admit("tidal-ns", spotPod)
	if !resp.Allowed {
		t.Fatalf("expected standalone spot pod allowed, got %+v", resp.Result)
	}
	var sawQueueSpot, sawSpotWPC, sawSpotPrio bool
	for _, p := range resp.Patches {
		if (p.Path == "/metadata/labels/kueue.x-k8s.io~1queue-name" && p.Value == naming.SpotQueueName) ||
			(p.Path == "/metadata/labels" && fmt.Sprint(p.Value) != "" && strings.Contains(fmt.Sprint(p.Value), "kueue.x-k8s.io/queue-name:spot")) {
			sawQueueSpot = true
		}
		if (p.Path == "/metadata/labels/kueue.x-k8s.io~1priority-class" && p.Value == naming.WorkloadPrioritySpot) ||
			(p.Path == "/metadata/labels" && strings.Contains(fmt.Sprint(p.Value), "kueue.x-k8s.io/priority-class:"+naming.WorkloadPrioritySpot)) {
			sawSpotWPC = true
		}
		if p.Path == "/spec/priorityClassName" && p.Value == naming.PrioritySpot {
			sawSpotPrio = true
		}
	}
	if !sawQueueSpot || !sawSpotWPC || !sawSpotPrio {
		t.Fatalf("expected spot queue/workload-priority/priorityClassName patches, got %+v", resp.Patches)
	}

	// 2. Submitting high-priority class to spot queue is denied.
	highPrioSpotPod := spotPod.DeepCopy()
	highPrioSpotPod.Spec.PriorityClassName = naming.PriorityBatch
	if r := admit("tidal-ns", highPrioSpotPod); r.Allowed {
		t.Fatal("expected kp-train in spot queue to be denied")
	}

	// 3. OnDemand namespace defaults empty priorityClassName to kp-train.
	odPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p-od", Namespace: "prod-ns"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}}},
	}
	respOD := admit("prod-ns", odPod)
	if !respOD.Allowed {
		t.Fatalf("expected ondemand pod allowed, got %+v", respOD.Result)
	}
	var sawTrainPrio bool
	for _, p := range respOD.Patches {
		if p.Path == "/spec/priorityClassName" && p.Value == naming.PriorityBatch {
			sawTrainPrio = true
		}
	}
	if !sawTrainPrio {
		t.Fatalf("expected ondemand pod default priorityClassName=kp-train, got %+v", respOD.Patches)
	}

	// 4. Platform compute.defaultQueue=spot fallback when namespace lacks default-queue label.
	fbPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p-fb", Namespace: "fallback-ns"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}}},
	}
	respFB := admit("fallback-ns", fbPod)
	if !respFB.Allowed {
		t.Fatalf("expected platform-default spot pod allowed, got %+v", respFB.Result)
	}
	var sawFBSpotPrio bool
	for _, p := range respFB.Patches {
		if p.Path == "/spec/priorityClassName" && p.Value == naming.PrioritySpot {
			sawFBSpotPrio = true
		}
	}
	if !sawFBSpotPrio {
		t.Fatalf("expected platform defaultQueue=spot to inject kp-spot-opportunistic, got %+v", respFB.Patches)
	}

	// 5. Child Pod (owned by Job, e.g. from TrainJob) carrying kueue.x-k8s.io/local-queue-name=spot
	//    gets queue-class=Spot and kp-spot-opportunistic WITHOUT injecting kueue.x-k8s.io/queue-name,
	//    and rejects high-priority classes smuggled via parent runtime templates.
	isCtrl := true
	parentJob := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "train-node-0", Namespace: "tidal-ns", UID: types.UID("uid-train-node-0")}}
	parentJobWL := newTestKueueWorkload("tidal-ns", "job-train-node-0-1", naming.SpotQueueName, parentJob.UID, true)
	cWithJob := fake.NewClientBuilder().WithScheme(s).WithObjects(nsSpot, wsSpot, itCPU, cfgCM, parentJob, parentJobWL).Build()
	mWithJob := &PodMutator{
		Client:       cWithJob,
		Decoder:      admission.NewDecoder(s),
		KueueEnabled: true,
		Config:       &platformloader.Loader{Reader: cWithJob, Namespace: "workspace-system"},
	}
	childSpotPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-node-0-0",
			Namespace: "tidal-ns",
			Labels:    map[string]string{labelKueueLocalQueueName: naming.SpotQueueName},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "train-node-0", UID: parentJob.UID, Controller: &isCtrl,
			}},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}}},
	}
	rawChild, _ := json.Marshal(childSpotPod)
	respChild := mWithJob.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "tidal-ns",
			UserInfo:  authnv1.UserInfo{Username: saJobController},
			Object:    runtime.RawExtension{Raw: rawChild},
		},
	})
	if !respChild.Allowed {
		t.Fatalf("expected child spot pod allowed, got %+v", respChild.Result)
	}
	var childSpotPrio, childInjectedQueueName bool
	for _, p := range respChild.Patches {
		if strings.Contains(p.Path, "queue-name") && !strings.Contains(p.Path, "local-queue-name") {
			childInjectedQueueName = true
		}
		if p.Path == "/spec/priorityClassName" && p.Value == naming.PrioritySpot {
			childSpotPrio = true
		}
	}
	if childInjectedQueueName || !childSpotPrio {
		t.Fatalf("unexpected child spot pod patches (injectedQueue=%v prio=%v): %+v",
			childInjectedQueueName, childSpotPrio, respChild.Patches)
	}

	childHighPrio := childSpotPod.DeepCopy()
	childHighPrio.Spec.PriorityClassName = naming.PriorityServing
	rawChildHigh, _ := json.Marshal(childHighPrio)
	if r := mWithJob.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "tidal-ns",
			UserInfo:  authnv1.UserInfo{Username: saJobController},
			Object:    runtime.RawExtension{Raw: rawChildHigh},
		},
	}); r.Allowed {
		t.Fatal("expected child spot pod with kp-infer-high to be denied")
	}
}

func TestPodMutatorStripsSpoofedNetworkStatusOnCreate(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-roce",
			Labels: map[string]string{
				naming.LabelWebhookMutate:      "true",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	m := &PodMutator{
		Client:       fake.NewClientBuilder().WithScheme(s).WithObjects(ns).Build(),
		Decoder:      admission.NewDecoder(s),
		KueueEnabled: false,
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "spoof-status",
			Namespace: "team-roce",
			Annotations: map[string]string{
				"k8s.v1.cni.cncf.io/network-status":  `[{"name":"spiderpool/hca","ips":["10.243.144.99"]}]`,
				"k8s.v1.cni.cncf.io/networks-status": `[{"name":"spiderpool/hca","ips":["10.243.144.99"]}]`,
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}},
		},
	}
	raw, _ := json.Marshal(pod)
	resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-roce",
			UserInfo:  authnv1.UserInfo{Username: "alice@example.com"},
			Object:    runtime.RawExtension{Raw: raw},
		},
	})
	if !resp.Allowed {
		t.Fatalf("expected pod allowed after stripping network-status, got %+v", resp.Result)
	}
	var removedStatus, removedStatuses bool
	for _, p := range resp.Patches {
		if p.Operation == "remove" && p.Path == "/metadata/annotations" {
			removedStatus = true
			removedStatuses = true
		}
		if p.Operation == "remove" && strings.Contains(p.Path, "network-status") {
			removedStatus = true
		}
		if p.Operation == "remove" && strings.Contains(p.Path, "networks-status") {
			removedStatuses = true
		}
	}
	if !removedStatus || !removedStatuses {
		t.Fatalf("expected spoofed network-status and networks-status annotations stripped, got patches: %+v", resp.Patches)
	}
}

func TestPodMutator_SecurityRegressions(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-sec",
			Labels: map[string]string{
				naming.LabelWorkspace:     "team-sec",
				naming.LabelWebhookMutate: "true",
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-sec"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue:        "ondemand",
				DefaultInstanceType: "cpu-4c",
			},
		},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-4c"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("4"),
			Memory: resource.MustParse("8Gi"),
		},
	}
	m := &PodMutator{
		Client:       fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, it).Build(),
		Decoder:      admission.NewDecoder(s),
		KueueEnabled: true,
	}

	admitPod := func(reqNS string, pod *corev1.Pod) admission.Response {
		raw, _ := json.Marshal(pod)
		return m.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: reqNS,
				UserInfo:  authnv1.UserInfo{Username: "alice@example.com"},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	// 1. Missing namespace must fail closed instead of silently skipping checks.
	if resp := admitPod("", &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "no-ns"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}}},
	}); resp.Allowed {
		t.Fatal("expected Pod with empty namespace to be denied")
	}

	// 2. Conflicting rdma label=false vs annotation=true must be denied.
	if resp := admitPod("team-sec", &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "rdma-conflict",
			Namespace:   "team-sec",
			Labels:      map[string]string{naming.LabelNetworkRDMA: "false"},
			Annotations: map[string]string{naming.LabelNetworkRDMA: "true"},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}}},
	}); resp.Allowed {
		t.Fatal("expected Pod with conflicting rdma label and annotation to be denied")
	}

	// 3. Secondary container consuming > (InstanceType.CPU - 100m floor) must be denied so
	// total Pod requests cannot overflow the InstanceType slice.
	if resp := admitPod("team-sec", &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "sec-overflow", Namespace: "team-sec"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{Name: "main", Image: "ubuntu"},
				{
					Name:  "sidecar",
					Image: "ubuntu",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("3950m"),
							corev1.ResourceMemory: resource.MustParse("1Gi"),
						},
					},
				},
			},
		},
	}); resp.Allowed {
		t.Fatal("expected secondary container exceeding InstanceType minus primary floor to be denied")
	}

	// 4. Hugepages smuggling on secondary container / pod.spec.resources must be denied.
	if resp := admitPod("team-sec", &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "sec-hugepages", Namespace: "team-sec"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{Name: "main", Image: "ubuntu"},
				{
					Name:  "sidecar",
					Image: "ubuntu",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceName("hugepages-2Mi"): resource.MustParse("1Gi"),
						},
					},
				},
			},
		},
	}); resp.Allowed {
		t.Fatal("expected secondary container hugepages-* request in Strict mode to be denied")
	}
}

func TestHandleEphemeralContainersUpdate_DropNetRawProxyEnvAndHostPort(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-eph",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-eph",
				naming.LabelWebhookMutate:      "true",
				naming.LabelEgressProxyProfile: "corp",
			},
		},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: `
network:
  egressProfiles:
    corp:
      httpProxy: "http://proxy.internal:3128"
      noProxy: ".svc,.cluster.local"
`,
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, cm).Build()
	m := &PodMutator{
		Client:  c,
		Decoder: admission.NewDecoder(s),
		Config:  &platformloader.Loader{Reader: c, Namespace: platform.DefaultNamespace},
	}

	oldPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "team-eph"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}},
		},
	}
	newPod := oldPod.DeepCopy()
	newPod.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
		EphemeralContainerCommon: corev1.EphemeralContainerCommon{
			Name:  "dbg",
			Image: "busybox",
		},
	}}
	oldRaw, _ := json.Marshal(oldPod)
	newRaw, _ := json.Marshal(newPod)

	resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation:   admissionv1.Update,
			SubResource: "ephemeralcontainers",
			Namespace:   "team-eph",
			UserInfo:    authnv1.UserInfo{Username: "alice"},
			OldObject:   runtime.RawExtension{Raw: oldRaw},
			Object:      runtime.RawExtension{Raw: newRaw},
		},
	})
	if !resp.Allowed {
		t.Fatalf("expected valid ephemeral container update to be allowed, got %+v", resp.Result)
	}
	var gotDropNetRaw, gotHTTPProxy bool
	for _, op := range resp.Patches {
		b, _ := json.Marshal(op)
		if strings.Contains(op.Path, "/spec/ephemeralContainers/0/securityContext") && strings.Contains(string(b), "NET_RAW") {
			gotDropNetRaw = true
		}
		if strings.Contains(op.Path, "/spec/ephemeralContainers/0/env") && strings.Contains(string(b), "http://proxy.internal:3128") {
			gotHTTPProxy = true
		}
	}
	if !gotDropNetRaw {
		t.Fatalf("expected NET_RAW drop patch on new ephemeral container, patches=%+v", resp.Patches)
	}
	if !gotHTTPProxy {
		t.Fatalf("expected egress proxy env patch on new ephemeral container, patches=%+v", resp.Patches)
	}

	// Ephemeral container with hostPort must be rejected (S9).
	badPod := oldPod.DeepCopy()
	badPod.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
		EphemeralContainerCommon: corev1.EphemeralContainerCommon{
			Name:  "dbg-hostport",
			Image: "busybox",
			Ports: []corev1.ContainerPort{{ContainerPort: 8080, HostPort: 8080}},
		},
	}}
	badRaw, _ := json.Marshal(badPod)
	badResp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation:   admissionv1.Update,
			SubResource: "ephemeralcontainers",
			Namespace:   "team-eph",
			UserInfo:    authnv1.UserInfo{Username: "alice"},
			OldObject:   runtime.RawExtension{Raw: oldRaw},
			Object:      runtime.RawExtension{Raw: badRaw},
		},
	})
	if badResp.Allowed {
		t.Fatal("expected ephemeral container with hostPort to be denied")
	}
}

func TestBuildPodPatches_PreservesPodResourceClaims(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "dra-pod", Namespace: "team-a"},
		Spec: corev1.PodSpec{
			Resources: &corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
				Claims:   []corev1.ResourceClaim{{Name: "gpu-claim"}},
			},
			Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}},
		},
	}
	snap := snapshotPod(pod)
	pod.Spec.Resources.Requests[corev1.ResourceCPU] = resource.MustParse("2")
	ops := buildPodPatches(&snap, pod)
	for _, op := range ops {
		if op.Path == "/spec/resources" {
			t.Fatalf("must not replace whole /spec/resources when claims are present (would drop claims): %+v", ops)
		}
	}
}

func TestVerifyPodControllerOwner_CacheCoalescing(t *testing.T) {
	s := testScheme(t)
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "web-rs",
			Namespace: "team-a",
			UID:       "rs-uid-1",
		},
	}
	base := fake.NewClientBuilder().WithScheme(s).WithObjects(rs).Build()
	var gets int
	counting := &countingGetReader{Reader: base, onGet: func() { gets++ }}
	m := &PodMutator{Client: counting}
	refs := []metav1.OwnerReference{{
		APIVersion: "apps/v1",
		Kind:       "ReplicaSet",
		Name:       "web-rs",
		UID:        "rs-uid-1",
		Controller: new(true),
	}}
	for range 10 {
		if err := m.verifyPodControllerOwner(context.Background(), "team-a", saRSController, refs, nil); err != nil {
			t.Fatalf("verifyPodControllerOwner: %v", err)
		}
	}
	if gets != 1 {
		t.Fatalf("expected ownerVerifyCache to coalesce 10 calls into 1 GET, got %d", gets)
	}
}

type countingGetReader struct {
	client.Reader
	onGet func()
}

func (r *countingGetReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if r.onGet != nil {
		r.onGet()
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestPodMutatorInstanceTypePolicyDefaultIsStrictAndAnnotationStaysIgnored(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-default-opt",
			Labels: map[string]string{naming.LabelWorkspace: "team-default-opt"},
		},
	}
	itCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-8c32g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("8"),
			Memory: resource.MustParse("32Gi"),
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, itCPU).Build()

	// Pod without an instance-type label that only carries the annotation. The
	// annotation must never stand in for the label: with no policy written out
	// anywhere the namespace is Strict, so the Pod is denied rather than being
	// allowed to keep raw nvidia.com/gpu-style native resources.
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "native-ann-pod",
			Namespace:   "team-default-opt",
			Annotations: map[string]string{naming.LabelInstanceType: "cpu-8c32g"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "app",
				Image: "ubuntu:24.04",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("1"),
						corev1.ResourceMemory: resource.MustParse("2Gi"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("1"),
						corev1.ResourceMemory: resource.MustParse("2Gi"),
					},
				},
			}},
		},
	}
	raw, _ := json.Marshal(pod)

	// No platform config and no namespace label: Strict by default.
	defaultMutator := &PodMutator{Client: c, Decoder: admission.NewDecoder(s)}
	resp := defaultMutator.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-default-opt",
			Object:    runtime.RawExtension{Raw: raw},
		},
	})
	if resp.Allowed {
		t.Fatalf("expected pod without instance-type label in an unwritten policy namespace to be denied, got allowed with patches %+v", resp.Patches)
	}
	if msg := resp.Result.Message; !strings.Contains(msg, "must specify "+naming.LabelInstanceType) {
		t.Fatalf("expected instance-type-required denial, got %q", msg)
	}

	// Writing the platform-level opt-out out explicitly restores the permissive
	// path: the annotation is still ignored, but native resources are kept.
	optMutator := &PodMutator{
		Client:  c,
		Decoder: admission.NewDecoder(s),
		Config:  newPlatformLoaderForTest(t, s, "instanceTypes:\n  defaultPolicy: Optional\n"),
	}
	resp = optMutator.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-default-opt",
			Object:    runtime.RawExtension{Raw: raw},
		},
	})
	if !resp.Allowed {
		t.Fatalf("expected pod in explicitly Optional namespace to be allowed, got denied: %v", resp.Result)
	}
	for _, p := range resp.Patches {
		if strings.HasPrefix(p.Path, "/spec/containers/0/resources") {
			t.Fatalf("expected annotation instance-type to be ignored and native resources untouched, got patch %+v", p)
		}
	}
}

func TestPodMutatorDevBoxQueueInheritanceAndNonComputeBypass(t *testing.T) {
	s := testScheme(t)
	nsCompute := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-devbox",
			Labels: map[string]string{
				naming.LabelWorkspace:    "team-devbox",
				naming.LabelQueueManaged: "true",
			},
		},
	}
	wsCompute := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-devbox"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue: naming.OndemandQueueName,
				Reserved:     &v1.WorkspaceReservedQueueSpec{Enabled: new(true)},
				Spot: &v1.WorkspaceElasticQueueSpec{
					Enabled:          new(true),
					MaxExecutionTime: &metav1.Duration{Duration: 3600_000_000_000},
				},
			},
		},
		Status: v1.WorkspaceStatus{Namespace: "team-devbox", LocalQueue: naming.OndemandQueueName},
	}
	nsNoCompute := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-nocompute",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-nocompute",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	wsNoCompute := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-nocompute"},
		Spec:       v1.WorkspaceSpec{},
		Status:     v1.WorkspaceStatus{Namespace: "team-nocompute"},
	}
	itCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-2c4g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("2"),
			Memory: resource.MustParse("4Gi"),
		},
	}
	pcInteractive := &schedulingv1.PriorityClass{
		ObjectMeta: metav1.ObjectMeta{Name: naming.PriorityInteractive},
		Value:      1000,
	}
	pcSpot := &schedulingv1.PriorityClass{
		ObjectMeta: metav1.ObjectMeta{Name: naming.PrioritySpot},
		Value:      -1000,
	}
	devboxReserved := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "devbox.scclabs.dev/v1alpha1",
			"kind":       "DevBox",
			"metadata": map[string]any{
				"name":      "box-reserved",
				"namespace": "team-devbox",
				"uid":       "uid-box-reserved",
				"labels": map[string]any{
					labelKueueQueueName:                 naming.ReservedQueueName,
					naming.LabelKueuePriorityClass:      naming.WorkloadPriorityReserved,
					naming.LabelKueueMaxExecTimeSeconds: "7200",
					naming.LabelInstanceType:            "cpu-2c4g",
				},
			},
		},
	}
	devboxReserved.SetGroupVersionKind(schema.GroupVersionKind{Group: "devbox.scclabs.dev", Version: "v1alpha1", Kind: "DevBox"})

	devboxSpot := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "devbox.scclabs.dev/v1alpha1",
			"kind":       "DevBox",
			"metadata": map[string]any{
				"name":      "box-spot",
				"namespace": "team-devbox",
				"uid":       "uid-box-spot",
				"labels": map[string]any{
					labelKueueQueueName:      naming.SpotQueueName,
					naming.LabelInstanceType: "cpu-2c4g",
				},
			},
		},
	}
	devboxSpot.SetGroupVersionKind(schema.GroupVersionKind{Group: "devbox.scclabs.dev", Version: "v1alpha1", Kind: "DevBox"})

	cfg := newPlatformLoaderForTest(t, s, "integrations:\n  devbox: true\n")
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(
		nsCompute, wsCompute, nsNoCompute, wsNoCompute, itCPU, pcInteractive, pcSpot, devboxReserved, devboxSpot,
	).Build()
	m := &PodMutator{
		Client:              c,
		CatalogReader:       c,
		Decoder:             admission.NewDecoder(s),
		Config:              cfg,
		KueueEnabled:        true,
		EnabledIntegrations: map[string]bool{"devbox": true},
	}

	admitPod := func(ns, user string, pod *corev1.Pod) admission.Response {
		raw, _ := json.Marshal(pod)
		return m.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: ns,
				UserInfo:  authnv1.UserInfo{Username: user},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}
	hasPatch := func(resp admission.Response, path, wantVal string) bool {
		for _, p := range resp.Patches {
			if p.Path == path && fmt.Sprint(p.Value) == wantVal {
				return true
			}
			if p.Path == "/metadata/labels" && strings.Contains(fmt.Sprint(p.Value), strings.TrimPrefix(strings.ReplaceAll(path, "~1", "/"), "/metadata/labels/")+":"+wantVal) {
				return true
			}
		}
		return false
	}

	// 1. DevBox Pod owned by box-reserved inherits queue=reserved, priority-class=ws-reserved,
	//    max-exec-time-seconds=7200, instance-type=cpu-2c4g, and gets priorityClassName=ws-interactive + priority=1000.
	zeroPrio := int32(0)
	resPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "box-reserved",
			Namespace: "team-devbox",
			Labels:    map[string]string{naming.LabelManagedBy: "devbox"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "devbox.scclabs.dev/v1alpha1",
				Kind:       "DevBox",
				Name:       "box-reserved",
				UID:        types.UID("uid-box-reserved"),
				Controller: new(true),
			}},
		},
		Spec: corev1.PodSpec{
			Priority:   &zeroPrio,
			Containers: []corev1.Container{{Name: "devbox", Image: "ubuntu:24.04"}},
		},
	}
	respRes := admitPod("team-devbox", "system:serviceaccount:devbox-system:devbox-controller-manager", resPod)
	if !respRes.Allowed {
		t.Fatalf("expected reserved DevBox Pod allowed, got %+v", respRes.Result)
	}
	for _, want := range [][2]string{
		{"/metadata/labels/kueue.x-k8s.io~1queue-name", naming.ReservedQueueName},
		{"/metadata/labels/kueue.x-k8s.io~1priority-class", naming.WorkloadPriorityReserved},
		{"/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds", "7200"},
		{"/metadata/labels/workspace.scclabs.dev~1instance-type", "cpu-2c4g"},
		{"/spec/priorityClassName", naming.PriorityInteractive},
		{"/spec/priority", "1000"},
	} {
		if !hasPatch(respRes, want[0], want[1]) {
			t.Fatalf("reserved DevBox Pod missing patch %s=%s; patches=%+v", want[0], want[1], respRes.Patches)
		}
	}

	// 2. DevBox Pod owned by box-spot inherits queue=spot, defaults priority-class=ws-spot,
	//    priorityClassName=ws-spot, priority=-1000, and Workspace spot max-exec-time-seconds=3600.
	spotPod := resPod.DeepCopy()
	spotPod.Name = "box-spot"
	spotPod.OwnerReferences[0].Name = "box-spot"
	spotPod.OwnerReferences[0].UID = types.UID("uid-box-spot")
	respSpot := admitPod("team-devbox", "system:serviceaccount:devbox-system:devbox-controller-manager", spotPod)
	if !respSpot.Allowed {
		t.Fatalf("expected spot DevBox Pod allowed, got %+v", respSpot.Result)
	}
	for _, want := range [][2]string{
		{"/metadata/labels/kueue.x-k8s.io~1queue-name", naming.SpotQueueName},
		{"/metadata/labels/kueue.x-k8s.io~1priority-class", naming.WorkloadPrioritySpot},
		{"/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds", "3600"},
		{"/spec/priorityClassName", naming.PrioritySpot},
		{"/spec/priority", "-1000"},
	} {
		if !hasPatch(respSpot, want[0], want[1]) {
			t.Fatalf("spot DevBox Pod missing patch %s=%s; patches=%+v", want[0], want[1], respSpot.Patches)
		}
	}

	// 3. Non-compute Workspace (spec.compute == nil): neither standalone Pods nor DevBox Pods receive Kueue queue injection.
	noCompPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "plain-pod", Namespace: "team-nocompute"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}}},
	}
	respNoComp := admitPod("team-nocompute", "alice@example.com", noCompPod)
	if !respNoComp.Allowed {
		t.Fatalf("expected pod in non-compute Workspace allowed, got %+v", respNoComp.Result)
	}
	for _, p := range respNoComp.Patches {
		if strings.Contains(p.Path, "queue-name") || strings.Contains(fmt.Sprint(p.Value), labelKueueQueueName) {
			t.Fatalf("non-compute Workspace must not inject kueue queue-name, got patch %+v", p)
		}
	}

	// Also verify WorkloadMutator skips queue injection on DevBox CRs in non-compute Workspaces.
	wm := &WorkloadMutator{
		Client:              c,
		CatalogReader:       c,
		Config:              cfg,
		KueueEnabled:        true,
		EnabledIntegrations: map[string]bool{"devbox": true},
	}
	devboxCR := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata":   map[string]any{"name": "nc-box", "namespace": "team-nocompute"},
		"spec":       map[string]any{"image": "ubuntu:24.04"},
	}
	rawDB, _ := json.Marshal(devboxCR)
	respWM := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-nocompute",
			UserInfo:  authnv1.UserInfo{Username: "alice@example.com"},
			Object:    runtime.RawExtension{Raw: rawDB},
		},
	})
	if !respWM.Allowed {
		t.Fatalf("expected DevBox CR in non-compute Workspace allowed, got %+v", respWM.Result)
	}
	for _, p := range respWM.Patches {
		if strings.Contains(p.Path, "queue-name") || strings.Contains(fmt.Sprint(p.Value), labelKueueQueueName) {
			t.Fatalf("non-compute Workspace DevBox CR must not receive queue-name, got patch %+v", p)
		}
	}
}

func TestPodMutatorEphemeralContainerBlocksReservedSecretVolumeMount(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-eph-vol",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-eph-vol",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	hostkeySec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "devbox-gpu-hostkey",
			Namespace: "team-eph-vol",
			Labels:    map[string]string{naming.LabelManagedBy: "devbox"},
		},
		Data: map[string][]byte{"id_ed25519": []byte("secret")},
	}
	cfg := newPlatformLoaderForTest(t, s, "security:\n  protectedManagedBy:\n    - workspace\n    - devbox\n")
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, hostkeySec).Build()
	m := &PodMutator{
		Client:  c,
		Decoder: admission.NewDecoder(s),
		Config:  cfg,
	}

	basePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "devbox-gpu", Namespace: "team-eph-vol"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name:         "ssh-hostkey",
				VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "devbox-gpu-hostkey"}},
			}},
			Containers: []corev1.Container{{Name: "devbox", Image: "ubuntu:24.04"}},
		},
	}
	oldRaw, _ := json.Marshal(basePod)

	// 1. Clean ephemeralContainer (no mount of ssh-hostkey) is allowed.
	okPod := basePod.DeepCopy()
	okPod.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
		EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "dbg-ok", Image: "busybox:1.36"},
	}}
	okRaw, _ := json.Marshal(okPod)
	respOK := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation:   admissionv1.Update,
			SubResource: "ephemeralcontainers",
			Namespace:   "team-eph-vol",
			UserInfo:    authnv1.UserInfo{Username: "alice@example.com"},
			Object:      runtime.RawExtension{Raw: okRaw},
			OldObject:   runtime.RawExtension{Raw: oldRaw},
		},
	})
	if !respOK.Allowed {
		t.Fatalf("expected clean ephemeralContainer allowed on DevBox Pod, got %+v", respOK.Result)
	}

	// 2. EphemeralContainer attempting to mount protected volume ssh-hostkey is denied.
	badPod := basePod.DeepCopy()
	badPod.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
		EphemeralContainerCommon: corev1.EphemeralContainerCommon{
			Name:         "dbg-leak",
			Image:        "busybox:1.36",
			VolumeMounts: []corev1.VolumeMount{{Name: "ssh-hostkey", MountPath: "/tmp/leak"}},
		},
	}}
	badRaw, _ := json.Marshal(badPod)
	respBad := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation:   admissionv1.Update,
			SubResource: "ephemeralcontainers",
			Namespace:   "team-eph-vol",
			UserInfo:    authnv1.UserInfo{Username: "alice@example.com"},
			Object:      runtime.RawExtension{Raw: badRaw},
			OldObject:   runtime.RawExtension{Raw: oldRaw},
		},
	})
	if respBad.Allowed {
		t.Fatal("expected ephemeralContainer mounting managed-by=devbox Secret volume to be denied")
	}
}

func TestPodMutatorStripsDevBoxNRIAnnotations(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-nri",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-nri",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	devboxCfg := newPlatformLoaderForTest(t, s, "integrations:\n  devbox: true\n")
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns).Build()
	m := &PodMutator{
		Client:              c,
		Decoder:             admission.NewDecoder(s),
		Config:              devboxCfg,
		EnabledIntegrations: map[string]bool{"devbox": true},
	}

	makePod := func(name string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "team-nri",
				Annotations: map[string]string{
					"docker.nri.scclabs.dev/enabled":  "true",
					"resview.nri.scclabs.dev/enabled": "true",
					"app.example.com/keep":            "yes",
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
			},
		}
	}

	// Non-trusted Pod has docker.nri and resview.nri annotations stripped.
	tenantRaw, _ := json.Marshal(makePod("tenant-nri"))
	respTenant := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-nri",
			UserInfo:  authnv1.UserInfo{Username: "alice@example.com"},
			Object:    runtime.RawExtension{Raw: tenantRaw},
		},
	})
	if !respTenant.Allowed {
		t.Fatalf("expected non-trusted Pod with stripped DevBox NRI annotations allowed, got %+v", respTenant.Result)
	}
	removed := map[string]bool{}
	for _, p := range respTenant.Patches {
		if p.Operation == "remove" {
			removed[p.Path] = true
		}
	}
	for _, want := range []string{
		"/metadata/annotations/docker.nri.scclabs.dev~1enabled",
		"/metadata/annotations/resview.nri.scclabs.dev~1enabled",
	} {
		if !removed[want] {
			t.Errorf("expected patch removing %s, got patches %+v", want, respTenant.Patches)
		}
	}

	// DevBox-owned Pod from devbox-system preserves docker.nri and resview.nri annotations,
	// whereas a standalone (non-DevBox-owned) Pod from devbox-system has them stripped.
	devboxPod := makePod("devbox-nri")
	devboxPod.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "devbox.scclabs.dev/v1alpha1",
		Kind:       kindDevBox,
		Name:       "devbox-nri",
		UID:        types.UID("uid-devbox-nri"),
		Controller: new(true),
	}}
	devboxRaw, _ := json.Marshal(devboxPod)
	respDevBox := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-nri",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:devbox-system:devbox-controller-manager"},
			Object:    runtime.RawExtension{Raw: devboxRaw},
		},
	})
	if !respDevBox.Allowed {
		t.Fatalf("expected DevBox-owned devbox-system Pod allowed, got %+v", respDevBox.Result)
	}
	for _, p := range respDevBox.Patches {
		if strings.Contains(p.Path, "docker.nri") || strings.Contains(p.Path, "resview.nri") {
			t.Errorf("DevBox-owned devbox-system NRI annotations must not be stripped, got patch %+v", p)
		}
	}
}

func FuzzBuildPodJSONPatch(f *testing.F) {
	f.Add([]byte(`{"metadata":{"name":"p1","labels":{"a":"1"}},"spec":{"containers":[{"name":"c","image":"busybox"}]}}`),
		[]byte(`{"metadata":{"name":"p1","labels":{"a":"2","b":"3"}},"spec":{"containers":[{"name":"c","image":"busybox","env":[{"name":"K","value":"V"}]}]}}`))
	f.Add([]byte(`{"spec":{"containers":[{"name":"c"}]}}`),
		[]byte(`{"spec":{"runtimeClassName":"nvidia","containers":[{"name":"c","securityContext":{"capabilities":{"drop":["NET_RAW"]}}}]}}`))
	f.Fuzz(func(t *testing.T, origJSON, mutJSON []byte) {
		var origPod, mutPod corev1.Pod
		if err := json.Unmarshal(origJSON, &origPod); err != nil {
			return
		}
		if err := json.Unmarshal(mutJSON, &mutPod); err != nil {
			return
		}
		snap := snapshotPod(&origPod)
		ops := buildPodPatches(&snap, &mutPod)
		for _, op := range ops {
			if op.Path == "" || op.Operation == "" {
				t.Fatalf("invalid JSON patch op emitted: %+v", op)
			}
		}
	})
}
