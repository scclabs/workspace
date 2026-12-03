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
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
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
		ObjectMeta: metav1.ObjectMeta{Name: "team-a", Labels: map[string]string{naming.LabelWorkspace: "team-a"}},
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
				Mode:      v1.RDMAModeHostNetwork,
				Resources: corev1.ResourceList{instancetype.ResourceRDMA: resource.MustParse("1")},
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
	m := &PodMutator{Client: c, Decoder: admission.NewDecoder(s)}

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
	applyInstanceTypeToPod(mutated, it, false)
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
	if q := main.Limits[corev1.ResourceMemory]; q.Cmp(resource.MustParse("256Gi")) != 0 {
		t.Fatalf("main container memory limit = %v, want 256Gi", q.String())
	}
	install := mutated.Spec.InitContainers[0].Resources
	for _, list := range []corev1.ResourceList{install.Requests, install.Limits} {
		if len(list) != 2 || list.Cpu().Cmp(resource.MustParse("32")) != 0 ||
			list.Memory().Cmp(resource.MustParse("256Gi")) != 0 {
			t.Fatalf("init container resources = %+v, want cpu=32 memory=256Gi only", install)
		}
	}
	if sized := mutated.Spec.InitContainers[1].Resources; len(sized.Requests) != 0 || len(sized.Limits) != 1 {
		t.Fatalf("init container with its own resources was changed: %+v", sized)
	}
	if sidecar := mutated.Spec.InitContainers[2].Resources; len(sidecar.Requests) != 0 || len(sidecar.Limits) != 0 {
		t.Fatalf("native sidecar must not get the flavor shape: %+v", sidecar)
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
	applyInstanceTypeToPod(explicit, it, false)
	if *explicit.Spec.RuntimeClassName != "custom" {
		t.Fatalf("explicit runtimeClassName overwritten: %s", *explicit.Spec.RuntimeClassName)
	}

	cpuOnly := pod.DeepCopy()
	applyInstanceTypeToPod(cpuOnly, &v1.InstanceType{Spec: v1.InstanceTypeSpec{
		CPU: resource.MustParse("4"), Memory: resource.MustParse("16Gi"),
	}}, false)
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

	// HostNetwork mode (default RoCE): resources + hostNetwork + ClusterFirstWithHostNet + nodeSelector.
	hostIT := &v1.InstanceType{
		Spec: v1.InstanceTypeSpec{
			CPU: resource.MustParse("64"), Memory: resource.MustParse("512Gi"),
			GPU: 8, GPUModel: "NVIDIA-H800",
			RDMA: &v1.InstanceTypeRDMASpec{
				Resources: corev1.ResourceList{"rdma/roce_hca": resource.MustParse("8")},
			},
		},
	}
	hostPod := basePod()
	applyInstanceTypeToPod(hostPod, hostIT, true)
	if !hostPod.Spec.HostNetwork || hostPod.Spec.DNSPolicy != corev1.DNSClusterFirstWithHostNet {
		t.Fatalf("HostNetwork mode: hostNetwork=%v dnsPolicy=%q", hostPod.Spec.HostNetwork, hostPod.Spec.DNSPolicy)
	}
	if q := hostPod.Spec.Containers[0].Resources.Limits["rdma/roce_hca"]; q.Value() != 8 {
		t.Fatalf("HostNetwork mode rdma resource = %v, want 8", q.String())
	}
	if _, leaked := hostPod.Spec.InitContainers[0].Resources.Limits["rdma/roce_hca"]; leaked {
		t.Fatal("init container must not receive RDMA extended resources")
	}
	if hostPod.Spec.NodeSelector[naming.LabelNetworkRDMA] != "true" {
		t.Fatalf("HostNetwork mode nodeSelector = %+v, want rdma=true", hostPod.Spec.NodeSelector)
	}

	// Multus mode (RoCE CNI): resources + annotations + nodeSelector, without hostNetwork.
	multusIT := &v1.InstanceType{
		Spec: v1.InstanceTypeSpec{
			CPU: resource.MustParse("64"), Memory: resource.MustParse("512Gi"),
			GPU: 8, GPUModel: "NVIDIA-H800",
			RDMA: &v1.InstanceTypeRDMASpec{
				Mode:        v1.RDMAModeMultus,
				Resources:   corev1.ResourceList{"rdma/rdma_shared_device_a": resource.MustParse("1")},
				Annotations: map[string]string{"k8s.v1.cni.cncf.io/networks": "kube-system/roce-net"},
			},
		},
	}
	multusPod := basePod()
	multusPod.Annotations = map[string]string{"custom/keep": "1"}
	applyInstanceTypeToPod(multusPod, multusIT, true)
	if multusPod.Spec.HostNetwork {
		t.Fatal("Multus mode must not enable hostNetwork")
	}
	if multusPod.Annotations["k8s.v1.cni.cncf.io/networks"] != "kube-system/roce-net" ||
		multusPod.Annotations["custom/keep"] != "1" {
		t.Fatalf("Multus mode annotations = %+v", multusPod.Annotations)
	}
	if q := multusPod.Spec.Containers[0].Resources.Requests["rdma/rdma_shared_device_a"]; q.Value() != 1 {
		t.Fatalf("Multus mode rdma resource = %v, want 1", q.String())
	}

	// IB mode: resources + nodeSelector only (no hostNetwork, no annotations).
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
	applyInstanceTypeToPod(ibPod, ibIT, true)
	if ibPod.Spec.HostNetwork || len(ibPod.Annotations) != 0 {
		t.Fatalf("IB mode must not set hostNetwork or annotations: hostNet=%v ann=%+v", ibPod.Spec.HostNetwork, ibPod.Annotations)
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
	fc := fake.NewClientBuilder().WithScheme(sch).WithObjects(ws, buildNS).Build()
	m := &PodMutator{Client: fc, Decoder: admission.NewDecoder(sch)}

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
		ObjectMeta: metav1.ObjectMeta{Name: "team-a", Labels: map[string]string{naming.LabelWorkspace: "team-a"}},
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
	m := &PodMutator{Client: c, Decoder: admission.NewDecoder(s)}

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
	// Genuine kube-system:job-controller creating a Job-owned helper pod is allowed.
	if respJobHelper := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: saJobController},
			Object:    runtime.RawExtension{Raw: rawFakeOwnerHelper},
		},
	}); !respJobHelper.Allowed || len(respJobHelper.Patches) != 0 {
		t.Fatalf("expected job-controller helper pod allowed with no patches, got allowed=%v patches=%v",
			respJobHelper.Allowed, respJobHelper.Patches)
	}
	respHelper := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:devbox-system:controller"},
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
	applyInstanceTypeToPod(misaligned, itCPU, false)
	gotRes := misaligned.Spec.Containers[0].Resources
	if gotRes.Requests.Cpu().Cmp(resource.MustParse("4")) != 0 ||
		gotRes.Limits.Memory().Cmp(resource.MustParse("16Gi")) != 0 {
		t.Fatalf("expected authoritative overwrite to 4C/16Gi, got %+v", gotRes)
	}
	if _, hasGPU := gotRes.Limits[instancetype.ResourceGPU]; hasGPU {
		t.Fatalf("expected stray GPU limit stripped on CPU flavor, got %+v", gotRes.Limits)
	}

	// Workspace defaultInstanceType fallback allows pods without explicit instance-type label.
	wsFallback := ws.DeepCopy()
	wsFallback.Spec.Compute = &v1.WorkspaceComputeSpec{DefaultInstanceType: "cpu-4c16g"}
	cFallback := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, wsFallback, itCPU).Build()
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

	// ReplicaSet-owned platform Pod without instance-type is allowed untouched.
	rsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "fileserver-abc",
			Namespace: "team-a",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "ReplicaSet",
				Name:       "fileserver-rs",
				Controller: &isCtrl,
			}},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "dufs", Image: "dufs:v0.46"}}},
	}
	rawRSPod, _ := json.Marshal(rsPod)
	respRSPod := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Object:    runtime.RawExtension{Raw: rawRSPod},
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
				Mode:      v1.RDMAModeHostNetwork,
				Resources: corev1.ResourceList{instancetype.ResourceRDMA: resource.MustParse("1")},
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, itFullRDMA).Build()
	m := &PodMutator{Client: c, Decoder: admission.NewDecoder(s)}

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
			Object:    runtime.RawExtension{Raw: rawSubRDMA},
		},
	}); resp.Allowed {
		t.Fatal("expected 2-GPU pod with rdma=true to be denied (not full-node)")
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

	// Job-owned full-node GPU pod (8 GPUs) with rdma=true without instance-type is allowed and gets hostNetwork + rdma/hca.
	fullRDMA := standaloneFullRDMA.DeepCopy()
	fullRDMA.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "batch/v1",
		Kind:       "Job",
		Name:       "dist-job",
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
			Object:    runtime.RawExtension{Raw: rawFullRDMA},
		},
	})
	if !respFullRDMA.Allowed {
		t.Fatalf("expected full-node 8-GPU pod with rdma=true allowed, got %+v", respFullRDMA.Result)
	}
	var gotHostNet, gotRDMARes bool
	for _, p := range respFullRDMA.Patches {
		if p.Path == "/spec/hostNetwork" && p.Value == true {
			gotHostNet = true
		}
		if p.Path == "/spec/containers/0/resources/limits/rdma~1hca" {
			gotRDMARes = true
		}
	}
	if !gotHostNet || !gotRDMARes {
		t.Fatalf("expected hostNetwork and rdma/hca patches, got %+v", respFullRDMA.Patches)
	}
}
