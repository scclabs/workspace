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
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-h800-rdma-4x"},
		Spec: v1.InstanceTypeSpec{
			CPU:          resource.MustParse("32"),
			Memory:       resource.MustParse("256Gi"),
			GPU:          4,
			GPUModel:     "NVIDIA-H800",
			RDMA:         true,
			NodeSelector: map[string]string{naming.LabelGPUModel: "h800"},
			Tolerations: []corev1.Toleration{{
				Key:      naming.TaintDedicatedPool,
				Operator: corev1.TolerationOpEqual,
				Value:    "team-a",
				Effect:   corev1.TaintEffectNoSchedule,
			}},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, it).Build()
	m := &PodMutator{Client: c, Decoder: admission.NewDecoder(s)}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "train-0", Namespace: "team-a",
			Labels: map[string]string{naming.LabelInstanceType: "gpu-h800-rdma-4x"},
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

	mutated := pod.DeepCopy()
	applyInstanceTypeToPod(mutated, it)
	main := mutated.Spec.Containers[0].Resources
	if q := main.Limits[instancetype.ResourceGPU]; q.Value() != 4 {
		t.Fatalf("main container GPU limit = %v, want 4", q.String())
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
	applyInstanceTypeToPod(explicit, it)
	if *explicit.Spec.RuntimeClassName != "custom" {
		t.Fatalf("explicit runtimeClassName overwritten: %s", *explicit.Spec.RuntimeClassName)
	}

	cpuOnly := pod.DeepCopy()
	applyInstanceTypeToPod(cpuOnly, &v1.InstanceType{Spec: v1.InstanceTypeSpec{
		CPU: resource.MustParse("4"), Memory: resource.MustParse("16Gi"),
	}})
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
	_ = instancetype.ResourceGPU
}
