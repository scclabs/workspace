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
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
)

func TestWorkloadMutatorJobAndRDMA(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a", Labels: map[string]string{naming.LabelWorkspace: "team-a"}},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Status:     v1.WorkspaceStatus{Namespace: "team-a", LocalQueue: naming.SpotQueueName},
	}
	itRDMA := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-h800-8x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("64"),
			Memory:   resource.MustParse("512Gi"),
			GPU:      8,
			GPUModel: "NVIDIA-H800",
			RDMA: &v1.InstanceTypeRDMASpec{
				Mode:      v1.RDMAModeHostNetwork,
				Resources: corev1.ResourceList{instancetype.ResourceRDMA: resource.MustParse("1")},
			},
		},
	}
	itSub := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-h800-4x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("32"),
			Memory:   resource.MustParse("256Gi"),
			GPU:      4,
			GPUModel: "NVIDIA-H800",
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, itRDMA, itSub).Build()
	m := &WorkloadMutator{Client: c}

	// Job with top-level instance-type & rdma=true, empty resources, and no queue-name.
	jobObj := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      "dist-train",
			"namespace": "team-a",
			"labels": map[string]any{
				naming.LabelInstanceType: "gpu-h800-8x",
				naming.LabelNetworkRDMA:  "true",
			},
		},
		"spec": map[string]any{
			"parallelism": 2,
			"completions": 2,
			"template": map[string]any{
				"metadata": map[string]any{},
				"spec": map[string]any{
					"restartPolicy": "Never",
					"containers": []any{
						map[string]any{
							"name":  "trainer",
							"image": "pytorch:latest",
							"resources": map[string]any{
								"requests": map[string]any{"cpu": "1"},
							},
						},
					},
				},
			},
		},
	}
	raw, _ := json.Marshal(jobObj)
	resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Object:    runtime.RawExtension{Raw: raw},
		},
	})
	if !resp.Allowed || len(resp.Patches) == 0 {
		t.Fatalf("expected allowed + patches, got allowed=%v patches=%v result=%+v", resp.Allowed, resp.Patches, resp.Result)
	}

	// Verify queue label, resources, and that hostNetwork is NOT set on the workload template.
	var sawQueue, sawCPU, sawHostNet bool
	for _, p := range resp.Patches {
		if p.Path == "/metadata/labels/kueue.x-k8s.io~1queue-name" && p.Value == naming.SpotQueueName {
			sawQueue = true
		}
		if p.Path == "/spec/template/spec/containers/0/resources/requests/cpu" && p.Value == "64" {
			sawCPU = true
		}
		if p.Path == "/spec/template/spec/hostNetwork" && p.Value == true {
			sawHostNet = true
		}
	}
	if !sawQueue {
		t.Fatalf("expected default queue %q patch, got %+v", naming.SpotQueueName, resp.Patches)
	}
	if !sawCPU {
		t.Fatalf("expected authoritative CPU=64 patch, got %+v", resp.Patches)
	}
	if sawHostNet {
		t.Fatalf("workload mutator must defer hostNetwork to PodMutator, got patches=%+v", resp.Patches)
	}

	// Sub-slice InstanceType with rdma=true is denied at workload admission.
	jobObj["metadata"].(map[string]any)["labels"].(map[string]any)[naming.LabelInstanceType] = "gpu-h800-4x"
	rawSub, _ := json.Marshal(jobObj)
	respSub := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Object:    runtime.RawExtension{Raw: rawSub},
		},
	})
	if respSub.Allowed {
		t.Fatal("expected rdma=true on sub-slice InstanceType to be denied")
	}
}

func TestWorkloadMutatorJobSetAndDefaultInstanceType(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a", Labels: map[string]string{naming.LabelWorkspace: "team-a"}},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue:        "eval",
				DefaultInstanceType: "cpu-4c16g",
			},
		},
		Status: v1.WorkspaceStatus{Namespace: "team-a", LocalQueue: "eval"},
	}
	itCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-4c16g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("4"),
			Memory: resource.MustParse("16Gi"),
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, itCPU).Build()
	m := &WorkloadMutator{Client: c}

	jobSet := map[string]any{
		"apiVersion": "jobset.x-k8s.io/v1alpha2",
		"kind":       "JobSet",
		"metadata":   map[string]any{"name": "eval-js", "namespace": "team-a"},
		"spec": map[string]any{
			"replicatedJobs": []any{
				map[string]any{
					"name":     "workers",
					"replicas": 2,
					"template": map[string]any{
						"spec": map[string]any{
							"template": map[string]any{
								"metadata": map[string]any{},
								"spec": map[string]any{
									"containers": []any{
										map[string]any{"name": "worker", "image": "eval:latest"},
									},
								},
							},
						},
					},
				},
			},
		},
	}
	raw, _ := json.Marshal(jobSet)
	resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Object:    runtime.RawExtension{Raw: raw},
		},
	})
	if !resp.Allowed || len(resp.Patches) == 0 {
		t.Fatalf("expected JobSet allowed + patches, got allowed=%v patches=%v result=%+v",
			resp.Allowed, resp.Patches, resp.Result)
	}

	// Child Job owned by JobSet must NOT receive a duplicate queue-name label.
	childJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      "eval-js-workers-0",
			"namespace": "team-a",
			"ownerReferences": []any{
				map[string]any{
					"apiVersion": "jobset.x-k8s.io/v1alpha2",
					"kind":       "JobSet",
					"name":       "eval-js",
					"controller": true,
				},
			},
		},
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{
					"labels": map[string]any{naming.LabelInstanceType: "cpu-4c16g"},
				},
				"spec": map[string]any{
					"containers": []any{map[string]any{"name": "worker", "image": "eval:latest"}},
				},
			},
		},
	}
	rawChild, _ := json.Marshal(childJob)
	respChild := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Object:    runtime.RawExtension{Raw: rawChild},
		},
	})
	if !respChild.Allowed {
		t.Fatalf("expected child Job allowed, got %+v", respChild.Result)
	}
	for _, p := range respChild.Patches {
		if p.Path == "/metadata/labels" || p.Path == "/metadata/labels/kueue.x-k8s.io~1queue-name" {
			t.Fatalf("child Job of JobSet must not receive top-level queue-name patch: %+v", p)
		}
	}

	// TrainJob populates spec.trainer.resourcesPerNode from InstanceType.
	itGPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-5090-8x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("125"),
			Memory:   resource.MustParse("990Gi"),
			GPU:      8,
			GPUModel: "NVIDIA-GeForce-RTX-5090",
			RDMA: &v1.InstanceTypeRDMASpec{
				Mode:      v1.RDMAModeHostNetwork,
				Resources: corev1.ResourceList{instancetype.ResourceRDMA: resource.MustParse("1")},
			},
		},
	}
	cTrain := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, itCPU, itGPU).Build()
	mTrain := &WorkloadMutator{Client: cTrain}
	trainJob := map[string]any{
		"apiVersion": "trainer.kubeflow.org/v1alpha1",
		"kind":       "TrainJob",
		"metadata": map[string]any{
			"name":      "llm-sft",
			"namespace": "team-a",
			"labels": map[string]any{
				naming.LabelInstanceType: "gpu-5090-8x",
				naming.LabelNetworkRDMA:  "true",
			},
		},
		"spec": map[string]any{
			"runtimeRef": map[string]any{"name": "torch-distributed"},
			"trainer":    map[string]any{"numNodes": 2},
		},
	}
	rawTJ, _ := json.Marshal(trainJob)
	respTJ := mTrain.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Object:    runtime.RawExtension{Raw: rawTJ},
		},
	})
	if !respTJ.Allowed || len(respTJ.Patches) == 0 {
		t.Fatalf("expected TrainJob allowed + patches, got allowed=%v patches=%v result=%+v",
			respTJ.Allowed, respTJ.Patches, respTJ.Result)
	}

	// Single-node TrainJob (numNodes=1) with rdma=true is denied.
	trainJob["spec"].(map[string]any)["trainer"] = map[string]any{"numNodes": 1}
	rawSingleTJ, _ := json.Marshal(trainJob)
	if respSingle := mTrain.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Object:    runtime.RawExtension{Raw: rawSingleTJ},
		},
	}); respSingle.Allowed {
		t.Fatal("expected single-node TrainJob with rdma=true to be denied")
	}

	// Privileged container or direct hostNetwork in workload template is denied.
	for _, tc := range []struct {
		name string
		spec map[string]any
	}{
		{
			name: "direct hostNetwork",
			spec: map[string]any{
				"hostNetwork": true,
				"containers":  []any{map[string]any{"name": "c", "image": "busybox"}},
			},
		},
		{
			name: "privileged container",
			spec: map[string]any{
				"containers": []any{map[string]any{
					"name": "c", "image": "busybox",
					"securityContext": map[string]any{"privileged": true},
				}},
			},
		},
		{
			name: "hostPath volume",
			spec: map[string]any{
				"volumes":    []any{map[string]any{"name": "hp", "hostPath": map[string]any{"path": "/"}}},
				"containers": []any{map[string]any{"name": "c", "image": "busybox"}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			badJob := map[string]any{
				"apiVersion": "batch/v1",
				"kind":       "Job",
				"metadata":   map[string]any{"name": "bad", "namespace": "team-a"},
				"spec": map[string]any{
					"template": map[string]any{
						"metadata": map[string]any{"labels": map[string]any{naming.LabelInstanceType: "cpu-4c16g"}},
						"spec":     tc.spec,
					},
				},
			}
			rawBad, _ := json.Marshal(badJob)
			respBad := mTrain.Handle(context.Background(), admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					Namespace: "team-a",
					Object:    runtime.RawExtension{Raw: rawBad},
				},
			})
			if respBad.Allowed {
				t.Fatalf("expected %s to be denied", tc.name)
			}
		})
	}
}
