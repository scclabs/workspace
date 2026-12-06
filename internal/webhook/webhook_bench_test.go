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
	batchv1 "k8s.io/api/batch/v1"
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

func benchScheme(b *testing.B) *runtime.Scheme {
	b.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		b.Fatal(err)
	}
	if err := v1.AddToScheme(s); err != nil {
		b.Fatal(err)
	}
	return s
}

func BenchmarkPodMutator_Handle_Create(b *testing.B) {
	s := benchScheme(b)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-bench",
			Labels: map[string]string{
				naming.LabelWorkspace:           "team-bench",
				naming.LabelWebhookMutate:       "true",
				naming.LabelDefaultQueue:        "ondemand",
				naming.LabelDefaultInstanceType: "h800-1x",
			},
		},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "h800-1x"},
		Spec: v1.InstanceTypeSpec{
			GPUModel: "h800",
			GPU:      1,
			CPU:      resource.MustParse("8"),
			Memory:   resource.MustParse("64Gi"),
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, it).Build()
	mutator := &PodMutator{
		Client:       cl,
		Decoder:      admission.NewDecoder(s),
		KueueEnabled: true,
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-pod",
			Namespace: "team-bench",
			Labels:    map[string]string{naming.LabelInstanceType: "h800-1x"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "main",
				Image: "nvcr.io/nvidia/pytorch:24.07",
			}},
		},
	}
	raw, err := json.Marshal(pod)
	if err != nil {
		b.Fatal(err)
	}
	req := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-bench",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:workspace-accounts:tenant-bench"},
			Object:    runtime.RawExtension{Raw: raw},
		},
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		resp := mutator.Handle(ctx, req)
		if !resp.Allowed {
			b.Fatalf("expected allowed, got %s", resp.Result.Message)
		}
	}
}

func BenchmarkWorkloadMutator_Handle_Update(b *testing.B) {
	s := benchScheme(b)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-bench",
			Labels: map[string]string{
				naming.LabelWorkspace:           "team-bench",
				naming.LabelWebhookMutate:       "true",
				naming.LabelDefaultQueue:        "ondemand",
				naming.LabelDefaultInstanceType: "h800-1x",
			},
		},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "h800-1x"},
		Spec: v1.InstanceTypeSpec{
			GPUModel: "h800",
			GPU:      1,
			CPU:      resource.MustParse("8"),
			Memory:   resource.MustParse("64Gi"),
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, it).Build()
	mutator := &WorkloadMutator{
		Client:       cl,
		KueueEnabled: true,
	}

	one := int32(1)
	job := &batchv1.Job{
		TypeMeta: metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "bench-job",
			Namespace: "team-bench",
			Labels: map[string]string{
				naming.LabelInstanceType: "h800-1x",
				labelKueueQueueName:      "ondemand",
			},
		},
		Spec: batchv1.JobSpec{
			Parallelism: &one,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						"security.workspace.scclabs.dev/verified": "true",
					},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Tolerations: []corev1.Toleration{{
						Key:      naming.TaintDedicatedPool,
						Operator: corev1.TolerationOpEqual,
						Value:    "pool-a",
						Effect:   corev1.TaintEffectNoSchedule,
					}},
					Containers: []corev1.Container{{
						Name:  "trainer",
						Image: "nvcr.io/nvidia/pytorch:24.07",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:       resource.MustParse("8"),
								corev1.ResourceMemory:    resource.MustParse("64Gi"),
								instancetype.ResourceGPU: resource.MustParse("1"),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:       resource.MustParse("8"),
								corev1.ResourceMemory:    resource.MustParse("64Gi"),
								instancetype.ResourceGPU: resource.MustParse("1"),
							},
						},
					}},
				},
			},
		},
	}
	raw, err := json.Marshal(job)
	if err != nil {
		b.Fatal(err)
	}
	req := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Update,
			Namespace: "team-bench",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:kueue-system:kueue-controller-manager"},
			Object:    runtime.RawExtension{Raw: raw},
			OldObject: runtime.RawExtension{Raw: raw},
		},
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		resp := mutator.Handle(ctx, req)
		if !resp.Allowed {
			b.Fatalf("expected allowed, got %s", resp.Result.Message)
		}
	}
}

func BenchmarkPodUpperBoundResources(b *testing.B) {
	restartAlways := corev1.ContainerRestartPolicyAlways
	spec := &corev1.PodSpec{
		InitContainers: []corev1.Container{
			{
				Name: "init-heavy",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("2"),
						corev1.ResourceMemory: resource.MustParse("4Gi"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("4"),
						corev1.ResourceMemory: resource.MustParse("8Gi"),
					},
				},
			},
			{
				Name:          "sidecar",
				RestartPolicy: &restartAlways,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("500m"),
						corev1.ResourceMemory: resource.MustParse("1Gi"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("1"),
						corev1.ResourceMemory: resource.MustParse("2Gi"),
					},
				},
			},
		},
		Containers: []corev1.Container{
			{
				Name: "main",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:       resource.MustParse("16"),
						corev1.ResourceMemory:    resource.MustParse("128Gi"),
						instancetype.ResourceGPU: resource.MustParse("2"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:       resource.MustParse("32"),
						corev1.ResourceMemory:    resource.MustParse("256Gi"),
						instancetype.ResourceGPU: resource.MustParse("2"),
					},
				},
			},
			{
				Name: "helper",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("1"),
						corev1.ResourceMemory: resource.MustParse("2Gi"),
					},
				},
			},
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		gpu, nvGPU, cpu, mem, err := podUpperBoundResources(spec)
		if err != nil || gpu != 2 || nvGPU != 2 || cpu <= 0 || mem <= 0 {
			b.Fatalf("unexpected result gpu=%d nvGPU=%d cpu=%d mem=%d err=%v", gpu, nvGPU, cpu, mem, err)
		}
	}
}
