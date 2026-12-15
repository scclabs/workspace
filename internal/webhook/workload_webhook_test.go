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
	"maps"
	"strings"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestWorkloadMutatorJobAndRDMA(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-a",
			Labels: map[string]string{
				naming.LabelWorkspace: "team-a",
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue: naming.SpotQueueName,
			},
		},
	}
	itRDMA := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-h800-8x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("64"),
			Memory:   resource.MustParse("512Gi"),
			GPU:      8,
			GPUModel: "NVIDIA-H800",
			RDMA: &v1.InstanceTypeRDMASpec{
				Mode:      v1.RDMAModeMultus,
				Resources: corev1.ResourceList{instancetype.ResourceRDMA: resource.MustParse("1")},
				Annotations: map[string]string{
					"k8s.v1.cni.cncf.io/networks": "spiderpool/hca",
				},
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
	m := &WorkloadMutator{Client: c, KueueEnabled: true}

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
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-a",
			Labels: map[string]string{
				naming.LabelWorkspace: "team-a",
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue:        naming.SpotQueueName,
				DefaultInstanceType: "cpu-4c16g",
			},
		},
	}
	itCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-4c16g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("4"),
			Memory: resource.MustParse("16Gi"),
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, itCPU).Build()
	ctrlCfg := newPlatformLoaderForTest(t, s, `
security:
  trustedControllerNamespaces:
    - kube-system
    - kueue-system
    - kubeflow-system
`)
	m := &WorkloadMutator{Client: c, Config: ctrlCfg}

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
			Operation: admissionv1.Create,
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:kubeflow-system:jobset-controller-manager"},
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

	// Tenant forging JobSet controller ownerReference on Job CREATE is denied.
	if respForged := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: "alice@example.com"},
			Object:    runtime.RawExtension{Raw: rawChild},
		},
	}); respForged.Allowed {
		t.Fatal("expected tenant forging JobSet ownerReference on Job CREATE to be denied")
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
				Mode:      v1.RDMAModeMultus,
				Resources: corev1.ResourceList{instancetype.ResourceRDMA: resource.MustParse("1")},
				Annotations: map[string]string{
					"k8s.v1.cni.cncf.io/networks": "spiderpool/hca",
				},
			},
		},
	}
	cTrain := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, itCPU, itGPU).Build()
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

func TestWorkloadMutatorOptionalInstanceType(t *testing.T) {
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
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, itFullRDMA).Build()
	devBoxCfg := newPlatformLoaderForTest(t, s, "integrations:\n  devBox: true\n")
	m := &WorkloadMutator{Client: c, Config: devBoxCfg, KueueEnabled: true}

	// Open-source PyTorchJob without queue-name or instance-type: allowed, gets default queue,
	// default CPU/memory where omitted, nvidia runtimeClassName, and GPU toleration.
	ptJob := map[string]any{
		"apiVersion": "kubeflow.org/v1",
		"kind":       "PyTorchJob",
		"metadata": map[string]any{
			"name":      "dist-train",
			"namespace": "ext-ai",
		},
		"spec": map[string]any{
			"pytorchReplicaSpecs": map[string]any{
				"Master": map[string]any{
					"replicas": 1,
					"template": map[string]any{
						"spec": map[string]any{
							"containers": []any{map[string]any{
								"name":  "pytorch",
								"image": "pytorch:latest",
								"resources": map[string]any{
									"limits": map[string]any{"nvidia.com/gpu": "2"},
								},
							}},
						},
					},
				},
				"Worker": map[string]any{
					"replicas": 1,
					"template": map[string]any{
						"spec": map[string]any{
							"containers": []any{map[string]any{
								"name":  "pytorch",
								"image": "pytorch:latest",
								"resources": map[string]any{
									"limits": map[string]any{"nvidia.com/gpu": "2"},
								},
							}},
						},
					},
				},
			},
		},
	}
	rawPT, _ := json.Marshal(ptJob)
	respPT := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "ext-ai",
			Object:    runtime.RawExtension{Raw: rawPT},
		},
	})
	if !respPT.Allowed || len(respPT.Patches) == 0 {
		t.Fatalf("expected optional PyTorchJob allowed and patched, got allowed=%v patches=%+v result=%+v",
			respPT.Allowed, respPT.Patches, respPT.Result)
	}
	var gotQueue, gotRC bool
	for _, p := range respPT.Patches {
		if p.Path == "/metadata/labels" {
			gotQueue = true
		}
		if p.Path == "/spec/pytorchReplicaSpecs/Master/template/spec/runtimeClassName" && p.Value == runtimeClassNVIDIA {
			gotRC = true
		}
	}
	if !gotQueue || !gotRC {
		t.Fatalf("expected default queue and nvidia runtimeClassName patches, got %+v", respPT.Patches)
	}

	// Open-source PyTorchJob in Optional mode requesting excessive CPU (1 GPU + 64C) is denied.
	badPT := map[string]any{
		"apiVersion": "kubeflow.org/v1",
		"kind":       "PyTorchJob",
		"metadata":   map[string]any{"name": "bad-ratio", "namespace": "ext-ai"},
		"spec": map[string]any{
			"pytorchReplicaSpecs": map[string]any{
				"Worker": map[string]any{
					"replicas": 1,
					"template": map[string]any{
						"spec": map[string]any{
							"containers": []any{map[string]any{
								"name":  "pytorch",
								"image": "pytorch:latest",
								"resources": map[string]any{
									"requests": map[string]any{"cpu": "64", "memory": "64Gi", "nvidia.com/gpu": "1"},
									"limits":   map[string]any{"cpu": "64", "memory": "64Gi", "nvidia.com/gpu": "1"},
								},
							}},
						},
					},
				},
			},
		},
	}
	rawBadPT, _ := json.Marshal(badPT)
	if resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "ext-ai",
			Object:    runtime.RawExtension{Raw: rawBadPT},
		},
	}); resp.Allowed {
		t.Fatal("expected optional PyTorchJob with 1 GPU + 64C to be denied")
	}

	// Privileged container is still denied even in Optional mode.
	privJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   map[string]any{"name": "priv", "namespace": "ext-ai"},
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"containers": []any{map[string]any{
						"name":            "c",
						"image":           "busybox",
						"securityContext": map[string]any{"privileged": true},
					}},
				},
			},
		},
	}
	rawPriv, _ := json.Marshal(privJob)
	if resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "ext-ai",
			Object:    runtime.RawExtension{Raw: rawPriv},
		},
	}); resp.Allowed {
		t.Fatal("expected privileged container in Optional workspace to be denied")
	}

	// Untrusted workload spoofing workload-role=helper is denied.
	spoofJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      "spoof",
			"namespace": "ext-ai",
			"labels":    map[string]any{labelWorkloadRole: workloadRoleHelper},
		},
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"containers": []any{map[string]any{"name": "c", "image": "busybox"}},
				},
			},
		},
	}
	rawSpoof, _ := json.Marshal(spoofJob)
	if resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "ext-ai",
			Object:    runtime.RawExtension{Raw: rawSpoof},
		},
	}); resp.Allowed {
		t.Fatal("expected untrusted helper label spoof on Job to be denied")
	}

	// RayCluster with explicit worker replicas=0 and rdma=true (1 RDMA pod total) is denied.
	rayZero := map[string]any{
		"apiVersion": "ray.io/v1",
		"kind":       "RayCluster",
		"metadata": map[string]any{
			"name":      "ray-single",
			"namespace": "ext-ai",
			"labels":    map[string]any{naming.LabelNetworkRDMA: "true"},
		},
		"spec": map[string]any{
			"headGroupSpec": map[string]any{
				"template": map[string]any{
					"spec": map[string]any{
						"containers": []any{map[string]any{
							"name":  "head",
							"image": "ray:latest",
							"resources": map[string]any{
								"limits": map[string]any{"cpu": "64", "memory": "512Gi", "nvidia.com/gpu": "8"},
							},
						}},
					},
				},
			},
			"workerGroupSpecs": []any{map[string]any{
				"replicas": 0,
				"template": map[string]any{
					"spec": map[string]any{
						"containers": []any{map[string]any{
							"name":  "worker",
							"image": "ray:latest",
							"resources": map[string]any{
								"limits": map[string]any{"cpu": "64", "memory": "512Gi", "nvidia.com/gpu": "8"},
							},
						}},
					},
				},
			}},
		},
	}
	rawRayZero, _ := json.Marshal(rayZero)
	if resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "ext-ai",
			Object:    runtime.RawExtension{Raw: rawRayZero},
		},
	}); resp.Allowed {
		t.Fatal("expected RayCluster with worker replicas=0 and rdma=true to be denied")
	}

	// Single-node TrainJob smuggling rdma=true via spec.podTemplateOverrides is denied.
	smuggleTJ := map[string]any{
		"apiVersion": "trainer.kubeflow.org/v1alpha1",
		"kind":       "TrainJob",
		"metadata":   map[string]any{"name": "smuggle-tj", "namespace": "ext-ai"},
		"spec": map[string]any{
			"trainer": map[string]any{"numNodes": 1},
			"podTemplateOverrides": []any{map[string]any{
				"metadata": map[string]any{"labels": map[string]any{naming.LabelNetworkRDMA: "true"}},
			}},
		},
	}
	rawSmuggleTJ, _ := json.Marshal(smuggleTJ)
	if resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "ext-ai",
			Object:    runtime.RawExtension{Raw: rawSmuggleTJ},
		},
	}); resp.Allowed {
		t.Fatal("expected TrainJob with rdma=true in podTemplateOverrides to be denied")
	}

	// Child 1-node JobSet owned by TrainJob smuggling rdma=true (e.g. via TrainingRuntime) is denied.
	smuggleJS := map[string]any{
		"apiVersion": "jobset.x-k8s.io/v1alpha2",
		"kind":       "JobSet",
		"metadata": map[string]any{
			"name":      "smuggle-js",
			"namespace": "ext-ai",
			"ownerReferences": []any{map[string]any{
				"apiVersion": "trainer.kubeflow.org/v1alpha1",
				"kind":       "TrainJob",
				"name":       "parent-tj",
				"controller": true,
			}},
		},
		"spec": map[string]any{
			"replicatedJobs": []any{map[string]any{
				"name":     "node",
				"replicas": 1,
				"template": map[string]any{
					"spec": map[string]any{
						"parallelism": 1,
						"template": map[string]any{
							"metadata": map[string]any{"labels": map[string]any{naming.LabelNetworkRDMA: "true"}},
							"spec": map[string]any{
								"containers": []any{map[string]any{
									"name":  "trainer",
									"image": "pytorch:latest",
									"resources": map[string]any{
										"limits": map[string]any{"cpu": "64", "memory": "512Gi", "nvidia.com/gpu": "8"},
									},
								}},
							},
						},
					},
				},
			}},
		},
	}
	rawSmuggleJS, _ := json.Marshal(smuggleJS)
	if resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "ext-ai",
			Object:    runtime.RawExtension{Raw: rawSmuggleJS},
		},
	}); resp.Allowed {
		t.Fatal("expected TrainJob-owned single-node JobSet with rdma=true to be denied")
	}
}

func TestWorkloadMutatorSecurityHardening(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a", Labels: map[string]string{naming.LabelWorkspace: "team-a"}},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Status:     v1.WorkspaceStatus{Namespace: "team-a", LocalQueue: naming.OndemandQueueName},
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
	m := &WorkloadMutator{
		Client:            c,
		Config:            devBoxCfg,
		TrustedSAPrefixes: BuildTrustedSAPrefixes("workspace-system", "", []string{"system:serviceaccount:kubeport-system:"}),
	}

	submitJob := func(metaLabels, tmplLabels, tmplAnns map[string]any, podSpec map[string]any) admission.Response {
		job := map[string]any{
			"apiVersion": "batch/v1",
			"kind":       "Job",
			"metadata": map[string]any{
				"name":      "sec-test",
				"namespace": "team-a",
				"labels":    metaLabels,
			},
			"spec": map[string]any{
				"template": map[string]any{
					"metadata": map[string]any{
						"labels":      tmplLabels,
						"annotations": tmplAnns,
					},
					"spec": podSpec,
				},
			},
		}
		raw, _ := json.Marshal(job)
		return m.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Namespace: "team-a",
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	baseSpec := map[string]any{"containers": []any{map[string]any{"name": "app", "image": "ubuntu"}}}
	baseLabels := map[string]any{naming.LabelInstanceType: "cpu-4c16g"}

	for _, tc := range []struct {
		name       string
		metaLabels map[string]any
		tmplLabels map[string]any
		tmplAnns   map[string]any
		podSpec    map[string]any
	}{
		{
			name:       "forged top-level helper label",
			metaLabels: map[string]any{labelWorkloadRole: workloadRoleHelper},
			tmplLabels: baseLabels,
			podSpec:    baseSpec,
		},
		{
			name:       "forged template helper label",
			metaLabels: baseLabels,
			tmplLabels: map[string]any{labelWorkloadRole: workloadRoleHelper},
			podSpec:    baseSpec,
		},
		{
			name:       "user-supplied Multus annotation",
			metaLabels: baseLabels,
			tmplAnns:   map[string]any{"k8s.v1.cni.cncf.io/networks": "spiderpool/hca"},
			podSpec:    baseSpec,
		},
		{
			name:       "user-supplied Spiderpool static IP annotation",
			metaLabels: baseLabels,
			tmplAnns:   map[string]any{"ipam.spidernet.io/ip": "10.243.144.2"},
			podSpec:    baseSpec,
		},
		{
			name:       "user-supplied cni-granted annotation",
			metaLabels: baseLabels,
			tmplAnns:   map[string]any{naming.AnnotationCNIGranted: "true"},
			podSpec:    baseSpec,
		},
		{
			name:       "direct spec.nodeName",
			metaLabels: baseLabels,
			podSpec: map[string]any{
				"nodeName":   "mn-10-243-144-51",
				"containers": []any{map[string]any{"name": "app", "image": "ubuntu"}},
			},
		},
		{
			name:       "Unconfined seccompProfile",
			metaLabels: baseLabels,
			podSpec: map[string]any{
				"securityContext": map[string]any{"seccompProfile": map[string]any{"type": "Unconfined"}},
				"containers":      []any{map[string]any{"name": "app", "image": "ubuntu"}},
			},
		},
		{
			name:       "inline NFS volume",
			metaLabels: baseLabels,
			podSpec: map[string]any{
				"volumes":    []any{map[string]any{"name": "v", "nfs": map[string]any{"server": "10.0.0.1", "path": "/"}}},
				"containers": []any{map[string]any{"name": "app", "image": "ubuntu"}},
			},
		},
		{
			name:       "system-node-critical priorityClassName",
			metaLabels: baseLabels,
			podSpec: map[string]any{
				"priorityClassName": "system-node-critical",
				"containers":        []any{map[string]any{"name": "app", "image": "ubuntu"}},
			},
		},
		{
			name:       "wildcard Exists toleration",
			metaLabels: baseLabels,
			podSpec: map[string]any{
				"tolerations": []any{map[string]any{"operator": "Exists"}},
				"containers":  []any{map[string]any{"name": "app", "image": "ubuntu"}},
			},
		},
		{
			name:       "forged kueue.x-k8s.io/managed on template",
			metaLabels: baseLabels,
			tmplLabels: map[string]any{labelKueueManaged: "true"},
			podSpec:    baseSpec,
		},
		{
			name:       "forged kueue.x-k8s.io/workload on top-level metadata",
			metaLabels: map[string]any{naming.LabelInstanceType: "cpu-4c16g", labelKueueWorkload: "fake-wl"},
			podSpec:    baseSpec,
		},
	} {
		if resp := submitJob(tc.metaLabels, tc.tmplLabels, tc.tmplAnns, tc.podSpec); resp.Allowed {
			t.Errorf("case %q: expected denied, got allowed", tc.name)
		}
	}

	// Trusted platform Deployment stamps security.workspace.scclabs.dev/trusted-workload=true
	// without queueing, and deployment-controller creating its child ReplicaSet is allowed.
	platformDep := &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{
			Name: "platform-gateway", Namespace: "team-a", UID: "dep-uid-1",
		},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "gw", Image: "envoy:v1.31"}}},
			},
		},
	}
	rawPlatformDep, _ := json.Marshal(platformDep)
	respDep := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:kubeport-system:controller"},
			Object:    runtime.RawExtension{Raw: rawPlatformDep},
		},
	})
	if !respDep.Allowed {
		t.Fatalf("expected trusted platform Deployment allowed, got %+v", respDep.Result)
	}
	var sawTrustedAnn, sawDepQueue bool
	for _, p := range respDep.Patches {
		if p.Path == "/spec/template/metadata" || p.Path == "/spec/template/metadata/annotations" ||
			p.Path == "/spec/template/metadata/annotations/security.workspace.scclabs.dev~1trusted-workload" {
			sawTrustedAnn = true
		}
		if p.Path == "/metadata/labels/kueue.x-k8s.io~1queue-name" || p.Path == "/metadata/labels" {
			sawDepQueue = true
		}
	}
	if !sawTrustedAnn || sawDepQueue {
		t.Fatalf("expected trusted-workload annotation without queue patch, sawTrustedAnn=%v sawDepQueue=%v patches=%+v",
			sawTrustedAnn, sawDepQueue, respDep.Patches)
	}

	platformDep.Spec.Template.Annotations = map[string]string{naming.AnnotationTrustedWorkload: "true"}
	cWithDep := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, itCPU, platformDep).Build()
	mWithDep := &WorkloadMutator{Client: cWithDep}
	isCtrl := true
	childRS := &appsv1.ReplicaSet{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "ReplicaSet"},
		ObjectMeta: metav1.ObjectMeta{
			Name: "platform-gateway-abc", Namespace: "team-a",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "Deployment", Name: "platform-gateway", UID: "dep-uid-1", Controller: &isCtrl,
			}},
		},
		Spec: appsv1.ReplicaSetSpec{
			Template: platformDep.Spec.Template,
		},
	}
	rawChildRS, _ := json.Marshal(childRS)
	if respRS := mWithDep.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: saDeploymentController},
			Object:    runtime.RawExtension{Raw: rawChildRS},
		},
	}); !respRS.Allowed {
		t.Fatalf("expected deployment-controller child ReplicaSet of trusted Deployment allowed, got %+v", respRS.Result)
	}

	// CronJob propagates top-level kueue.x-k8s.io/queue-name into spec.jobTemplate.metadata.labels
	// and supports multi-node RDMA when parallelism >= 2.
	itRDMA := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-5090-8x"},
		Spec: v1.InstanceTypeSpec{
			CPU: resource.MustParse("125"), Memory: resource.MustParse("990Gi"), GPU: 8, GPUModel: "5090",
			RDMA: &v1.InstanceTypeRDMASpec{
				Mode:        v1.RDMAModeMultus,
				Resources:   corev1.ResourceList{instancetype.ResourceRDMA: resource.MustParse("1")},
				Annotations: map[string]string{"k8s.v1.cni.cncf.io/networks": "spiderpool/hca"},
			},
		},
	}
	wsCron := ws.DeepCopy()
	wsCron.Spec.Compute = &v1.WorkspaceComputeSpec{
		Spot: &v1.WorkspaceElasticQueueSpec{Enabled: new(true)},
	}
	cCron := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, wsCron, itRDMA).Build()
	mCron := &WorkloadMutator{Client: cCron, KueueEnabled: true}
	cronJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "CronJob",
		"metadata": map[string]any{
			"name":      "nightly-ddp",
			"namespace": "team-a",
			"labels": map[string]any{
				labelKueueQueueName:      naming.SpotQueueName,
				naming.LabelInstanceType: "gpu-5090-8x",
				naming.LabelNetworkRDMA:  "true",
			},
		},
		"spec": map[string]any{
			"schedule": "0 2 * * *",
			"jobTemplate": map[string]any{
				"spec": map[string]any{
					"parallelism": 2,
					"completions": 2,
					"template": map[string]any{
						"spec": map[string]any{
							"restartPolicy": "OnFailure",
							"containers":    []any{map[string]any{"name": "train", "image": "pytorch:latest"}},
						},
					},
				},
			},
		},
	}
	rawCron, _ := json.Marshal(cronJob)
	respCron := mCron.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: "alice@example.com"},
			Object:    runtime.RawExtension{Raw: rawCron},
		},
	})
	if !respCron.Allowed {
		t.Fatalf("expected multi-node RDMA CronJob allowed, got %+v", respCron.Result)
	}
	var sawJobTmplQueue bool
	for _, p := range respCron.Patches {
		if p.Path == "/spec/jobTemplate/metadata" || p.Path == "/spec/jobTemplate/metadata/labels" ||
			p.Path == "/spec/jobTemplate/metadata/labels/kueue.x-k8s.io~1queue-name" {
			sawJobTmplQueue = true
		}
	}
	if !sawJobTmplQueue {
		t.Fatalf("expected CronJob queue propagated to spec.jobTemplate.metadata.labels, got patches=%+v", respCron.Patches)
	}
}

func TestWorkloadMutatorBasicProfileAndSecurityHardening(t *testing.T) {
	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	_ = v1.AddToScheme(s)

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "oss-ai",
			Labels: map[string]string{
				naming.LabelWorkspace:          "oss-ai",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "oss-ai"},
		Status:     v1.WorkspaceStatus{Namespace: "oss-ai"},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws).Build()
	m := &WorkloadMutator{
		Client:            c,
		KueueEnabled:      false,
		TrustedSAPrefixes: BuildTrustedSAPrefixes("workspace-system", "", nil),
	}

	admitAs := func(user string, obj map[string]any) admission.Response {
		raw, _ := json.Marshal(obj)
		return m.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "oss-ai",
				UserInfo:  authnv1.UserInfo{Username: user},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	// Open-source PyTorchJob in basic profile (KueueEnabled=false, Optional via Namespace label):
	// allowed, gets nvidia RuntimeClass, NO kueue.x-k8s.io/queue-name injected.
	ptJob := map[string]any{
		"apiVersion": "kubeflow.org/v1",
		"kind":       "PyTorchJob",
		"metadata":   map[string]any{"name": "ddp-oss", "namespace": "oss-ai"},
		"spec": map[string]any{
			"pytorchReplicaSpecs": map[string]any{
				"Master": map[string]any{
					"replicas": 1,
					"template": map[string]any{
						"spec": map[string]any{
							"containers": []any{map[string]any{
								"name":  "pytorch",
								"image": "nvcr.io/nvidia/pytorch:24.07-py3",
								"resources": map[string]any{
									"limits": map[string]any{"nvidia.com/gpu": "1"},
								},
							}},
						},
					},
				},
			},
		},
	}
	resp := admitAs("alice@example.com", ptJob)
	if !resp.Allowed {
		t.Fatalf("expected open-source PyTorchJob allowed in basic mode, got %+v", resp.Result)
	}
	for _, p := range resp.Patches {
		if strings.Contains(p.Path, "queue-name") || strings.Contains(fmt.Sprint(p.Value), labelKueueQueueName) {
			t.Fatalf("basic mode (KueueEnabled=false) must not inject queue-name: %+v", p)
		}
	}

	// 0-GPU Deployment specifying runtimeClassName=nvidia is denied.
	badDeploy := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"name": "cpu-sneak", "namespace": "oss-ai"},
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"runtimeClassName": runtimeClassNVIDIA,
					"containers":       []any{map[string]any{"name": "app", "image": "ubuntu"}},
				},
			},
		},
	}
	if r := admitAs("alice@example.com", badDeploy); r.Allowed {
		t.Fatal("expected 0-GPU Deployment with runtimeClassName=nvidia to be denied")
	}

	// Deployment with NVIDIA_VISIBLE_DEVICES env is denied.
	badEnvDeploy := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"name": "env-sneak", "namespace": "oss-ai"},
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"containers": []any{map[string]any{
						"name":  "app",
						"image": "ubuntu",
						"env":   []any{map[string]any{"name": "NVIDIA_VISIBLE_DEVICES", "value": "all"}},
					}},
				},
			},
		},
	}
	if r := admitAs("alice@example.com", badEnvDeploy); r.Allowed {
		t.Fatal("expected Deployment with NVIDIA_VISIBLE_DEVICES env to be denied")
	}

	// Tenant Job with forged workspace.scclabs.dev/dedicated toleration is denied;
	// Kueue controller patching it when KueueEnabled=true is allowed.
	poolJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   map[string]any{"name": "pool-sneak", "namespace": "oss-ai"},
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"restartPolicy": "Never",
					"tolerations": []any{map[string]any{
						"key":      naming.TaintDedicatedPool,
						"operator": "Exists",
						"effect":   "NoSchedule",
					}},
					"containers": []any{map[string]any{"name": "app", "image": "ubuntu"}},
				},
			},
		},
	}
	if r := admitAs("alice@example.com", poolJob); r.Allowed {
		t.Fatal("expected tenant Job with workspace.scclabs.dev/dedicated toleration to be denied")
	}
	m.KueueEnabled = true
	if r := admitAs("system:serviceaccount:kueue-system:kueue-controller-manager", poolJob); !r.Allowed {
		t.Fatalf("expected kueue-system controller to be allowed to patch dedicated pool toleration, got %+v", r.Result)
	}

	// Subsequent UPDATE by tenant or job-controller keeping existing Kueue-injected toleration is allowed,
	// while adding a new pool toleration on UPDATE is denied.
	rawOld, _ := json.Marshal(poolJob)
	updatedJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      "pool-sneak",
			"namespace": "oss-ai",
			"labels":    map[string]any{"user-tag": "v1"},
		},
		"spec": poolJob["spec"],
	}
	rawUpdated, _ := json.Marshal(updatedJob)
	if r := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Update,
			Namespace: "oss-ai",
			UserInfo:  authnv1.UserInfo{Username: "alice@example.com"},
			OldObject: runtime.RawExtension{Raw: rawOld},
			Object:    runtime.RawExtension{Raw: rawUpdated},
		},
	}); !r.Allowed {
		t.Fatalf("expected UPDATE keeping existing Kueue dedicated toleration to be allowed, got %+v", r.Result)
	}

	addedTolJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   map[string]any{"name": "pool-sneak", "namespace": "oss-ai"},
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"restartPolicy": "Never",
					"tolerations": []any{
						map[string]any{"key": naming.TaintDedicatedPool, "operator": "Exists", "effect": "NoSchedule"},
						map[string]any{"key": "workspace.scclabs.dev/custom-pool", "operator": "Exists", "effect": "NoSchedule"},
					},
					"containers": []any{map[string]any{"name": "app", "image": "ubuntu"}},
				},
			},
		},
	}
	rawAddedTol, _ := json.Marshal(addedTolJob)
	if r := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Update,
			Namespace: "oss-ai",
			UserInfo:  authnv1.UserInfo{Username: "alice@example.com"},
			OldObject: runtime.RawExtension{Raw: rawOld},
			Object:    runtime.RawExtension{Raw: rawAddedTol},
		},
	}); r.Allowed {
		t.Fatal("expected UPDATE adding new workspace.scclabs.dev/custom-pool toleration as tenant to be denied")
	}

	// node-warming is unconditionally forbidden even for kueue-system.
	drainingJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   map[string]any{"name": "drain-sneak", "namespace": "oss-ai"},
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"restartPolicy": "Never",
					"tolerations": []any{map[string]any{
						"key":      naming.TaintNodeWarming,
						"operator": "Exists",
						"effect":   "NoSchedule",
					}},
					"containers": []any{map[string]any{"name": "app", "image": "ubuntu"}},
				},
			},
		},
	}
	if r := admitAs("system:serviceaccount:kueue-system:kueue-controller-manager", drainingJob); r.Allowed {
		t.Fatal("expected workspace.scclabs.dev/node-warming toleration to be unconditionally forbidden")
	}

	// PriorityClass: basic (KueueEnabled=false) allows non-system custom classes; ai (KueueEnabled=true) requires kp-*.
	customPrioJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   map[string]any{"name": "custom-prio", "namespace": "oss-ai"},
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"restartPolicy":     "Never",
					"priorityClassName": "user-batch-standard",
					"containers":        []any{map[string]any{"name": "app", "image": "ubuntu"}},
				},
			},
		},
	}
	if r := admitAs("alice@example.com", customPrioJob); r.Allowed {
		t.Fatal("expected non-kp PriorityClass to be denied when KueueEnabled=true")
	}
	m.KueueEnabled = false
	if r := admitAs("alice@example.com", customPrioJob); !r.Allowed {
		t.Fatalf("expected non-system PriorityClass to be allowed when KueueEnabled=false, got %+v", r.Result)
	}
	sysPrioJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   map[string]any{"name": "sys-prio", "namespace": "oss-ai"},
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"restartPolicy":     "Never",
					"priorityClassName": "system-cluster-critical",
					"containers":        []any{map[string]any{"name": "app", "image": "ubuntu"}},
				},
			},
		},
	}
	if r := admitAs("alice@example.com", sysPrioJob); r.Allowed {
		t.Fatal("expected system-* PriorityClass to be denied even when KueueEnabled=false")
	}
}

func TestWorkloadMutatorDevBoxHardeningOverlayNRIAndCapabilities(t *testing.T) {
	s := testScheme(t)
	nsStrict := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-a",
			Labels: map[string]string{naming.LabelWorkspace: "team-a"},
		},
	}
	wsStrict := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{DefaultInstanceType: "cpu-4c16g"},
		},
		Status: v1.WorkspaceStatus{Namespace: "team-a", LocalQueue: "ondemand"},
	}
	nsOpt := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-opt",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-opt",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	wsOpt := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-opt"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{InstanceTypePolicy: v1.InstanceTypePolicyOptional},
		},
		Status: v1.WorkspaceStatus{Namespace: "team-opt", LocalQueue: "ondemand"},
	}
	itCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-4c16g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("4"),
			Memory: resource.MustParse("16Gi"),
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(nsStrict, wsStrict, nsOpt, wsOpt, itCPU).Build()
	integCfg := newPlatformLoaderForTest(t, s, "integrations:\n  devBox: true\n  overlayNRI: true\n")
	m := &WorkloadMutator{Client: c, Config: integCfg, KueueEnabled: true}

	admit := func(op admissionv1.Operation, ns, user string, obj, oldObj map[string]any) admission.Response {
		raw, _ := json.Marshal(obj)
		req := admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: op,
				Namespace: ns,
				UserInfo:  authnv1.UserInfo{Username: user},
				Object:    runtime.RawExtension{Raw: raw},
			},
		}
		if oldObj != nil {
			rawOld, _ := json.Marshal(oldObj)
			req.OldObject = runtime.RawExtension{Raw: rawOld}
		}
		return m.Handle(context.Background(), req)
	}

	// Tenant Job/Deployment carrying overlay.nri.scclabs.dev/* annotation is denied.
	nriJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":        "nri-job",
			"namespace":   "team-a",
			"annotations": map[string]any{"overlay.nri.scclabs.dev/mount.app": "/mnt/pvc"},
		},
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"restartPolicy": "Never",
					"containers":    []any{map[string]any{"name": "app", "image": "ubuntu"}},
				},
			},
		},
	}
	if r := admit(admissionv1.Create, "team-a", "alice@example.com", nriJob, nil); r.Allowed {
		t.Fatal("expected Job with overlay.nri.scclabs.dev/* annotation to be denied")
	}

	// Tenant Job requesting capabilities.add: [IPC_LOCK] is denied under PSA baseline.
	ipcLockJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   map[string]any{"name": "ipc-job", "namespace": "team-opt"},
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"restartPolicy": "Never",
					"containers": []any{map[string]any{
						"name":  "app",
						"image": "ubuntu",
						"securityContext": map[string]any{
							"capabilities": map[string]any{"add": []any{"IPC_LOCK"}},
						},
					}},
				},
			},
		},
	}
	if r := admit(admissionv1.Create, "team-opt", "alice@example.com", ipcLockJob, nil); r.Allowed {
		t.Fatal("expected Job with capabilities.add=[IPC_LOCK] to be denied under PSA baseline")
	} else if !strings.Contains(r.Result.Message, "RLIMIT_MEMLOCK") {
		t.Fatalf("expected IPC_LOCK denial message to mention RLIMIT_MEMLOCK, got %q", r.Result.Message)
	}

	// Valid DevBox with queue-name, priority-class, and devbox.scclabs.dev/last-active is allowed.
	validDevBox := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata": map[string]any{
			"name":      "my-box",
			"namespace": "team-a",
			"labels": map[string]any{
				"kueue.x-k8s.io/queue-name":     "ondemand",
				"kueue.x-k8s.io/priority-class": "ws-ondemand",
			},
			"annotations": map[string]any{
				"devbox.scclabs.dev/last-active": "2026-12-05T00:00:00Z",
			},
		},
		"spec": map[string]any{"image": "ubuntu:24.04"},
	}
	if r := admit(admissionv1.Create, "team-a", "alice@example.com", validDevBox, nil); !r.Allowed {
		t.Fatalf("expected valid DevBox allowed, got %+v", r.Result)
	}

	// DevBox with non-allowlisted kueue.x-k8s.io/* label or annotation is denied for tenant, allowed for kueue-system.
	kueueSpoofDevBox := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata": map[string]any{
			"name":      "kueue-spoof",
			"namespace": "team-a",
			"labels": map[string]any{
				"kueue.x-k8s.io/queue-name":             "ondemand",
				"kueue.x-k8s.io/prebuilt-workload-name": "bypass",
			},
		},
		"spec": map[string]any{"image": "ubuntu:24.04"},
	}
	if r := admit(admissionv1.Create, "team-a", "alice@example.com", kueueSpoofDevBox, nil); r.Allowed {
		t.Fatal("expected DevBox with non-allowlisted kueue.x-k8s.io/* label to be denied")
	}
	if r := admit(admissionv1.Create, "team-a", "system:serviceaccount:kueue-system:controller", kueueSpoofDevBox, nil); !r.Allowed {
		t.Fatalf("expected kueue-system to set kueue.x-k8s.io/* on DevBox, got %+v", r.Result)
	}
	// Tenant UPDATE keeping existing Kueue-managed label is allowed; deleting or mutating it is denied.
	if r := admit(admissionv1.Update, "team-a", "alice@example.com", kueueSpoofDevBox, kueueSpoofDevBox); !r.Allowed {
		t.Fatalf("expected tenant UPDATE preserving Kueue label allowed, got %+v", r.Result)
	}
	strippedKueueDevBox := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata": map[string]any{
			"name":      "kueue-spoof",
			"namespace": "team-a",
			"labels":    map[string]any{"kueue.x-k8s.io/queue-name": "ondemand"},
		},
		"spec": map[string]any{"image": "ubuntu:24.04"},
	}
	if r := admit(admissionv1.Update, "team-a", "alice@example.com", strippedKueueDevBox, kueueSpoofDevBox); r.Allowed {
		t.Fatal("expected tenant UPDATE deleting Kueue-managed label on DevBox to be denied")
	}

	// DevBox with overlay.nri.scclabs.dev/* annotation is denied.
	nriDevBox := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata": map[string]any{
			"name":        "nri-box",
			"namespace":   "team-a",
			"annotations": map[string]any{"overlay.nri.scclabs.dev/reset.devbox": "true"},
		},
		"spec": map[string]any{"image": "ubuntu:24.04"},
	}
	if r := admit(admissionv1.Create, "team-a", "alice@example.com", nriDevBox, nil); r.Allowed {
		t.Fatal("expected DevBox with overlay.nri.scclabs.dev/* annotation to be denied")
	}

	// DevBox with docker.nri.scclabs.dev/* or resview.nri.scclabs.dev/* annotation is denied on CREATE,
	// allowed when unchanged on UPDATE, and denied if altered on UPDATE.
	for _, annKey := range []string{"docker.nri.scclabs.dev/enabled", "resview.nri.scclabs.dev/enabled"} {
		devboxNRI := map[string]any{
			"apiVersion": "devbox.scclabs.dev/v1alpha1",
			"kind":       "DevBox",
			"metadata": map[string]any{
				"name":        "devbox-nri-guard",
				"namespace":   "team-a",
				"annotations": map[string]any{annKey: "true"},
			},
			"spec": map[string]any{"image": "ubuntu:24.04"},
		}
		if r := admit(admissionv1.Create, "team-a", "alice@example.com", devboxNRI, nil); r.Allowed {
			t.Fatalf("expected DevBox with %s annotation to be denied on CREATE", annKey)
		}
		if r := admit(admissionv1.Update, "team-a", "alice@example.com", devboxNRI, devboxNRI); !r.Allowed {
			t.Fatalf("expected DevBox preserving existing %s annotation on UPDATE allowed, got %+v", annKey, r.Result)
		}
		devboxNRITampered := map[string]any{
			"apiVersion": "devbox.scclabs.dev/v1alpha1",
			"kind":       "DevBox",
			"metadata": map[string]any{
				"name":        "devbox-nri-guard",
				"namespace":   "team-a",
				"annotations": map[string]any{annKey: "false"},
			},
			"spec": map[string]any{"image": "ubuntu:24.04"},
		}
		if r := admit(admissionv1.Update, "team-a", "alice@example.com", devboxNRITampered, devboxNRI); r.Allowed {
			t.Fatalf("expected DevBox mutating %s annotation on UPDATE to be denied", annKey)
		}
	}

	// DevBox with forbidden pool/system tolerations is denied for tenant, allowed on preserved UPDATE.
	poolTolDevBox := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata":   map[string]any{"name": "tol-box", "namespace": "team-a"},
		"spec": map[string]any{
			"image": "ubuntu:24.04",
			"tolerations": []any{map[string]any{
				"key":      naming.TaintDedicatedPool,
				"operator": "Exists",
				"effect":   "NoSchedule",
			}},
		},
	}
	if r := admit(admissionv1.Create, "team-a", "alice@example.com", poolTolDevBox, nil); r.Allowed {
		t.Fatal("expected DevBox with workspace.scclabs.dev/dedicated toleration to be denied")
	}
	if r := admit(admissionv1.Update, "team-a", "alice@example.com", poolTolDevBox, poolTolDevBox); !r.Allowed {
		t.Fatalf("expected tenant UPDATE preserving existing pool toleration on DevBox allowed, got %+v", r.Result)
	}

	// DevBox with unauthorized RDMA or MIG device resources is denied.
	rdmaDevBox := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata":   map[string]any{"name": "rdma-box", "namespace": "team-opt"},
		"spec": map[string]any{
			"image": "ubuntu:24.04",
			"resources": map[string]any{
				"limits": map[string]any{"rdma/hca": "1", "cpu": "4", "memory": "16Gi"},
			},
		},
	}
	if r := admit(admissionv1.Create, "team-opt", "alice@example.com", rdmaDevBox, nil); r.Allowed {
		t.Fatal("expected DevBox requesting rdma/hca in spec.resources to be denied")
	}
	// Pre-existing DevBox keeps spec.resources unchanged on tenant UPDATE: allowed.
	if r := admit(admissionv1.Update, "team-opt", "alice@example.com", rdmaDevBox, rdmaDevBox); !r.Allowed {
		t.Fatalf("expected tenant UPDATE with unchanged DevBox spec.resources allowed, got %+v", r.Result)
	}
	// Tenant UPDATE introducing rdma/hca into existing DevBox resources: denied.
	cpuOnlyDevBox := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata":   map[string]any{"name": "rdma-box", "namespace": "team-opt"},
		"spec": map[string]any{
			"image":     "ubuntu:24.04",
			"resources": map[string]any{"limits": map[string]any{"cpu": "4", "memory": "16Gi"}},
		},
	}
	if r := admit(admissionv1.Update, "team-opt", "alice@example.com", rdmaDevBox, cpuOnlyDevBox); r.Allowed {
		t.Fatal("expected tenant UPDATE adding rdma/hca to DevBox spec.resources to be denied")
	}

	// DevBox in Optional workspace exceeding CPU guardrail without InstanceType is denied; within guardrail is allowed.
	oversizedDevBox := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata":   map[string]any{"name": "big-cpu-box", "namespace": "team-opt"},
		"spec": map[string]any{
			"image": "ubuntu:24.04",
			"resources": map[string]any{
				"limits": map[string]any{"cpu": "64", "memory": "64Gi"},
			},
		},
	}
	if r := admit(admissionv1.Create, "team-opt", "alice@example.com", oversizedDevBox, nil); r.Allowed {
		t.Fatal("expected Optional DevBox exceeding CPU-only guardrail (64C > 32C) to be denied")
	}
	validOptDevBox := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata":   map[string]any{"name": "ok-cpu-box", "namespace": "team-opt"},
		"spec": map[string]any{
			"image": "ubuntu:24.04",
			"resources": map[string]any{
				"limits": map[string]any{"cpu": "8", "memory": "32Gi"},
			},
		},
	}
	if r := admit(admissionv1.Create, "team-opt", "alice@example.com", validOptDevBox, nil); !r.Allowed {
		t.Fatalf("expected Optional DevBox within guardrails allowed, got %+v", r.Result)
	}
}

func TestWorkloadMutatorKueueUpdatePreservesPlatformMetadata(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-opt",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-opt",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-opt"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{InstanceTypePolicy: v1.InstanceTypePolicyOptional},
		},
		Status: v1.WorkspaceStatus{Namespace: "team-opt", LocalQueue: "ondemand"},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws).Build()
	devBoxCfg := newPlatformLoaderForTest(t, s, "integrations:\n  devBox: true\n")
	m := &WorkloadMutator{Client: c, Config: devBoxCfg, KueueEnabled: true}

	newJob := func(suspend bool, extra map[string]any) map[string]any {
		labels := map[string]any{
			"kueue.x-k8s.io/queue-name": "ondemand",
			"devbox.scclabs.dev/commit": "c1",
			"devbox.scclabs.dev/devbox": "box",
		}
		maps.Copy(labels, extra)
		return map[string]any{
			"apiVersion": "batch/v1",
			"kind":       "Job",
			"metadata":   map[string]any{"name": "c1-build", "namespace": "team-opt", "labels": labels},
			"spec": map[string]any{
				"suspend": suspend,
				"template": map[string]any{
					"metadata": map[string]any{"labels": map[string]any{
						"devbox.scclabs.dev/commit":        "c1",
						"devbox.scclabs.dev/workload-role": "helper",
					}},
					"spec": map[string]any{
						"restartPolicy": "Never",
						"containers": []any{map[string]any{
							"name": "build", "image": "busybox",
							"resources": map[string]any{"limits": map[string]any{"cpu": "1", "memory": "1Gi"}},
						}},
					},
				},
			},
		}
	}
	admit := func(obj, oldObj map[string]any) admission.Response {
		raw, _ := json.Marshal(obj)
		rawOld, _ := json.Marshal(oldObj)
		return m.Handle(context.Background(), admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Update,
			Namespace: "team-opt",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:kueue-system:kueue-controller-manager"},
			Object:    runtime.RawExtension{Raw: raw},
			OldObject: runtime.RawExtension{Raw: rawOld},
		}})
	}

	// Kueue unsuspending a devbox-system Job keeps devbox.scclabs.dev/* metadata: allowed.
	if r := admit(newJob(false, nil), newJob(true, nil)); !r.Allowed {
		t.Fatalf("expected Kueue unsuspend of platform-created Job allowed, got %+v", r.Result)
	}
	// Kueue unsuspending and injecting ResourceFlavor nodeSelector/tolerations on helper Job: allowed.
	kueueScheduled := newJob(false, nil)
	kueuePodSpec := kueueScheduled["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	kueuePodSpec["nodeSelector"] = map[string]any{"workspace.scclabs.dev/pool": "cpu-ondemand"}
	kueuePodSpec["tolerations"] = []any{map[string]any{
		"key":      "workspace.scclabs.dev/pool",
		"operator": "Equal",
		"value":    "cpu-ondemand",
		"effect":   "NoSchedule",
	}}
	if r := admit(kueueScheduled, newJob(true, nil)); !r.Allowed {
		t.Fatalf("expected Kueue unsuspend + scheduling placement on helper Job allowed, got %+v", r.Result)
	}
	// Kueue mutating container image on helper Job: denied.
	kueueTamper := newJob(false, nil)
	kueueTamper["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)["image"] = "evil:latest"
	if r := admit(kueueTamper, newJob(true, nil)); r.Allowed {
		t.Fatal("expected Kueue UPDATE mutating helper Job container image to be denied")
	}
	// Changing a protected value or adding a new protected key on UPDATE: denied.
	if r := admit(newJob(false, map[string]any{"devbox.scclabs.dev/devbox": "other"}), newJob(true, nil)); r.Allowed {
		t.Fatal("expected UPDATE changing devbox.scclabs.dev/devbox to be denied")
	}
	if r := admit(newJob(false, map[string]any{"devbox.scclabs.dev/extra": "x"}), newJob(true, nil)); r.Allowed {
		t.Fatal("expected UPDATE adding a new devbox.scclabs.dev/* label to be denied")
	}
}

func TestWorkloadMutatorSpotQueueGuardrailsAndOnDemandDefault(t *testing.T) {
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
			Name: "tidal-team",
			Labels: map[string]string{
				naming.LabelWorkspace:     "tidal-team",
				naming.LabelWebhookMutate: "true",
				naming.LabelKueueManaged:  "true",
			},
		},
	}
	wsSpot := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "tidal-team"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue:        naming.SpotQueueName,
				DefaultInstanceType: "cpu-4c16g",
			},
		},
	}
	nsOD := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "prod-team",
			Labels: map[string]string{
				naming.LabelWorkspace: "prod-team",
			},
		},
	}
	wsOD := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "prod-team"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue:        naming.OndemandQueueName,
				DefaultInstanceType: "cpu-4c16g",
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(nsSpot, wsSpot, nsOD, wsOD, itCPU).Build()
	m := &WorkloadMutator{Client: c, KueueEnabled: true}

	admitCreate := func(nsName string, obj map[string]any) admission.Response {
		raw, err := json.Marshal(obj)
		if err != nil {
			t.Fatalf("marshal obj: %v", err)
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

	makeJob := func(nsName, prio string) map[string]any {
		podSpec := map[string]any{
			"restartPolicy": "Never",
			"containers":    []any{map[string]any{"name": "app", "image": "ubuntu"}},
		}
		if prio != "" {
			podSpec["priorityClassName"] = prio
		}
		return map[string]any{
			"apiVersion": "batch/v1",
			"kind":       "Job",
			"metadata":   map[string]any{"name": "train-1", "namespace": nsName},
			"spec": map[string]any{
				"template": map[string]any{
					"metadata": map[string]any{},
					"spec":     podSpec,
				},
			},
		}
	}

	// 1. Spot Job gets queue-name=spot, workload priority kwp-spot, and priorityClassName=kp-spot-opportunistic.
	respSpot := admitCreate("tidal-team", makeJob("tidal-team", ""))
	if !respSpot.Allowed {
		t.Fatalf("expected spot job allowed, got %+v", respSpot.Result)
	}
	var sawSpotQueue, sawSpotWPC, sawSpotPrio bool
	for _, p := range respSpot.Patches {
		v := fmt.Sprint(p.Value)
		if p.Path == "/metadata/labels" && strings.Contains(v, "kueue.x-k8s.io/queue-name:spot") {
			sawSpotQueue = true
		}
		if p.Path == "/metadata/labels" && strings.Contains(v, "kueue.x-k8s.io/priority-class:"+naming.WorkloadPrioritySpot) {
			sawSpotWPC = true
		}
		if p.Path == "/spec/template/spec/priorityClassName" && p.Value == naming.PrioritySpot {
			sawSpotPrio = true
		}
	}
	if !sawSpotQueue || !sawSpotWPC || !sawSpotPrio {
		t.Fatalf("expected spot queue/workload-priority/priorityClassName patches, got %+v", respSpot.Patches)
	}

	// 2. Spot Job with explicit kp-train is denied.
	if r := admitCreate("tidal-team", makeJob("tidal-team", naming.PriorityBatch)); r.Allowed {
		t.Fatal("expected spot Job with kp-train priorityClassName to be denied")
	}

	// 3. Spot DevBox gets queue-name=spot and kueue.x-k8s.io/priority-class=kwp-spot.
	devbox := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata":   map[string]any{"name": "db-spot", "namespace": "tidal-team"},
		"spec":       map[string]any{"image": "ubuntu"},
	}
	respDB := admitCreate("tidal-team", devbox)
	if !respDB.Allowed {
		t.Fatalf("expected spot DevBox allowed, got %+v", respDB.Result)
	}
	var sawDBQueue, sawDBWPC bool
	for _, p := range respDB.Patches {
		v := fmt.Sprint(p.Value)
		if p.Path == "/metadata/labels" && strings.Contains(v, "kueue.x-k8s.io/queue-name:spot") {
			sawDBQueue = true
		}
		if p.Path == "/metadata/labels" && strings.Contains(v, "kueue.x-k8s.io/priority-class:"+naming.WorkloadPrioritySpot) {
			sawDBWPC = true
		}
	}
	if !sawDBQueue || !sawDBWPC {
		t.Fatalf("expected DevBox spot queue + workload-priority patches, got %+v", respDB.Patches)
	}

	// 4. OnDemand Job gets default priorityClassName=kp-train on CREATE, keeps kp-infer-high if set,
	//    and does NOT mutate immutable template priorityClassName on UPDATE.
	respOD := admitCreate("prod-team", makeJob("prod-team", ""))
	if !respOD.Allowed {
		t.Fatalf("expected ondemand Job allowed, got %+v", respOD.Result)
	}
	var sawTrainPrio bool
	for _, p := range respOD.Patches {
		if p.Path == "/spec/template/spec/priorityClassName" && p.Value == naming.PriorityBatch {
			sawTrainPrio = true
		}
	}
	if !sawTrainPrio {
		t.Fatalf("expected ondemand Job default kp-train, got %+v", respOD.Patches)
	}

	respInfer := admitCreate("prod-team", makeJob("prod-team", naming.PriorityServing))
	if !respInfer.Allowed {
		t.Fatalf("expected ondemand Job with kp-infer-high allowed, got %+v", respInfer.Result)
	}
	for _, p := range respInfer.Patches {
		if p.Path == "/spec/template/spec/priorityClassName" {
			t.Fatalf("expected explicit kp-infer-high not overwritten, got patch %+v", p)
		}
	}

	existingJob := makeJob("prod-team", "")
	existingJob["metadata"].(map[string]any)["labels"] = map[string]any{
		labelKueueQueueName:      naming.OndemandQueueName,
		naming.LabelInstanceType: "cpu-4c16g",
	}
	rawExisting, _ := json.Marshal(existingJob)
	respUpd := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Update,
			Namespace: "prod-team",
			UserInfo:  authnv1.UserInfo{Username: "alice@example.com"},
			Object:    runtime.RawExtension{Raw: rawExisting},
			OldObject: runtime.RawExtension{Raw: rawExisting},
		},
	})
	if !respUpd.Allowed {
		t.Fatalf("expected UPDATE of legacy Job without priorityClassName allowed, got %+v", respUpd.Result)
	}
	for _, p := range respUpd.Patches {
		if p.Path == "/spec/template/spec/priorityClassName" {
			t.Fatalf("UPDATE must not mutate immutable Job template priorityClassName, got patch %+v", p)
		}
	}

	// 5. TrainJob in spot queue rejects high-priority priorityClassName in both podTemplateOverrides and runtimePatches.
	spotTrainOverride := map[string]any{
		"apiVersion": "trainer.kubeflow.org/v1alpha1",
		"kind":       "TrainJob",
		"metadata":   map[string]any{"name": "tj-bad-ov", "namespace": "tidal-team"},
		"spec": map[string]any{
			"runtimeRef": map[string]any{"name": "torch-distributed"},
			"podTemplateOverrides": []any{map[string]any{
				"spec": map[string]any{"priorityClassName": naming.PriorityServing},
			}},
		},
	}
	if r := admitCreate("tidal-team", spotTrainOverride); r.Allowed {
		t.Fatal("expected spot TrainJob with kp-infer-high in podTemplateOverrides to be denied")
	}

	spotTrainPatch := map[string]any{
		"apiVersion": "trainer.kubeflow.org/v1alpha1",
		"kind":       "TrainJob",
		"metadata":   map[string]any{"name": "tj-bad-patch", "namespace": "tidal-team"},
		"spec": map[string]any{
			"runtimeRef": map[string]any{"name": "torch-distributed"},
			"runtimePatches": []any{map[string]any{
				"manager": "user",
				"trainingRuntimeSpec": map[string]any{
					"template": map[string]any{
						"spec": map[string]any{"priorityClassName": naming.PriorityBatch},
					},
				},
			}},
		},
	}
	if r := admitCreate("tidal-team", spotTrainPatch); r.Allowed {
		t.Fatal("expected spot TrainJob with kp-train in runtimePatches to be denied")
	}

	// 6. Spoofed Multus network-status annotation on Workload PodTemplate is denied.
	spoofJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   map[string]any{"name": "spoof-net-status", "namespace": "tidal-team"},
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{
					"annotations": map[string]any{
						"k8s.v1.cni.cncf.io/network-status": `[{"name":"spiderpool/hca","ips":["10.243.144.99"]}]`,
					},
				},
				"spec": map[string]any{
					"restartPolicy": "Never",
					"containers":    []any{map[string]any{"name": "main", "image": "ubuntu"}},
				},
			},
		},
	}
	if r := admitCreate("tidal-team", spoofJob); r.Allowed {
		t.Fatal("expected Job with spoofed k8s.v1.cni.cncf.io/network-status annotation to be denied")
	}
}

func TestWorkloadMutator_SecurityRegressions(t *testing.T) {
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
	m := &WorkloadMutator{
		Client:       fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, it).Build(),
		KueueEnabled: true,
	}

	admitUpdate := func(oldObj, newObj map[string]any, rawOld []byte) admission.Response {
		if rawOld == nil && oldObj != nil {
			rawOld, _ = json.Marshal(oldObj)
		}
		rawNew, _ := json.Marshal(newObj)
		return m.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Update,
				Namespace: "team-sec",
				UserInfo:  authnv1.UserInfo{Username: "alice@example.com"},
				OldObject: runtime.RawExtension{Raw: rawOld},
				Object:    runtime.RawExtension{Raw: rawNew},
			},
		})
	}

	baseJob := func(topAnns, tmplAnns map[string]any) map[string]any {
		meta := map[string]any{"name": "sec-job", "namespace": "team-sec"}
		if topAnns != nil {
			meta["annotations"] = topAnns
		}
		tmplMeta := map[string]any{}
		if tmplAnns != nil {
			tmplMeta["annotations"] = tmplAnns
		}
		return map[string]any{
			"apiVersion": "batch/v1",
			"kind":       "Job",
			"metadata":   meta,
			"spec": map[string]any{
				"template": map[string]any{
					"metadata": tmplMeta,
					"spec": map[string]any{
						"restartPolicy": "Never",
						"containers":    []any{map[string]any{"name": "main", "image": "ubuntu"}},
					},
				},
			},
		}
	}

	// 1. Cross-scope protected metadata smuggling on UPDATE: existing annotation in
	// spec.template cannot be copied/moved to top-level metadata by tenant caller.
	oldJob := baseJob(nil, map[string]any{naming.AnnotationTrustedWorkload: "true"})
	smuggledJob := baseJob(
		map[string]any{naming.AnnotationTrustedWorkload: "true"},
		map[string]any{naming.AnnotationTrustedWorkload: "true"},
	)
	if r := admitUpdate(oldJob, smuggledJob, nil); r.Allowed {
		t.Fatal("expected cross-scope protected annotation smuggling on UPDATE to be denied")
	}

	// 2. Malformed oldObject on UPDATE must error (fail closed).
	if r := admitUpdate(nil, baseJob(nil, nil), []byte("{invalid-json")); r.Allowed || r.Result == nil || r.Result.Code != 400 {
		t.Fatalf("expected 400 error on malformed oldObject, got allowed=%v result=%+v", r.Allowed, r.Result)
	}

	// 3. CronJob smuggling protected metadata in spec.jobTemplate.metadata is denied.
	cronRaw, _ := json.Marshal(map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "CronJob",
		"metadata":   map[string]any{"name": "sec-cron", "namespace": "team-sec"},
		"spec": map[string]any{
			"schedule": "*/5 * * * *",
			"jobTemplate": map[string]any{
				"metadata": map[string]any{
					"annotations": map[string]any{
						"k8s.v1.cni.cncf.io/networks": "default/bad",
					},
				},
				"spec": map[string]any{
					"template": map[string]any{
						"spec": map[string]any{
							"restartPolicy": "Never",
							"containers":    []any{map[string]any{"name": "main", "image": "ubuntu"}},
						},
					},
				},
			},
		},
	})
	resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-sec",
			UserInfo:  authnv1.UserInfo{Username: "alice@example.com"},
			Object:    runtime.RawExtension{Raw: cronRaw},
		},
	})
	if resp.Allowed {
		t.Fatal("expected CronJob with protected annotation in spec.jobTemplate.metadata to be denied")
	}

	// 4. S8: Non-trusted caller adding or modifying controller ownerReference on UPDATE is denied.
	oldCleanJob := baseJob(nil, nil)
	addedOwnerJob := baseJob(nil, nil)
	addedOwnerJob["metadata"].(map[string]any)["ownerReferences"] = []any{
		map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"name":       "spoofed-dep",
			"uid":        "uid-1",
			"controller": true,
		},
	}
	if r := admitUpdate(oldCleanJob, addedOwnerJob, nil); r.Allowed {
		t.Fatal("expected non-trusted UPDATE adding controller ownerReference to be denied (S8)")
	}
	modifiedOwnerJob := baseJob(nil, nil)
	modifiedOwnerJob["metadata"].(map[string]any)["ownerReferences"] = []any{
		map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"name":       "spoofed-dep-2",
			"uid":        "uid-2",
			"controller": true,
		},
	}
	if r := admitUpdate(addedOwnerJob, modifiedOwnerJob, nil); r.Allowed {
		t.Fatal("expected non-trusted UPDATE modifying controller ownerReference to be denied (S8)")
	}
}

func TestTrainJob_OverrideAndRuntimePatchResourceGuardrails(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-tj",
			Labels: map[string]string{
				naming.LabelWorkspace:     "team-tj",
				naming.LabelWebhookMutate: "true",
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-tj"},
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
	m := &WorkloadMutator{
		Client:       fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, it).Build(),
		KueueEnabled: true,
	}

	admitCreate := func(obj map[string]any) admission.Response {
		raw, _ := json.Marshal(obj)
		return m.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-tj",
				UserInfo:  authnv1.UserInfo{Username: "alice"},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	// B14a: podTemplateOverrides requesting unauthorized MIG resource is rejected.
	overrideMIG := map[string]any{
		"apiVersion": "trainer.kubeflow.org/v1alpha1",
		"kind":       "TrainJob",
		"metadata":   map[string]any{"name": "tj-mig", "namespace": "team-tj"},
		"spec": map[string]any{
			"podTemplateOverrides": []any{
				map[string]any{
					"spec": map[string]any{
						"containers": []any{
							map[string]any{
								"name":  "node",
								"image": "ubuntu",
								"resources": map[string]any{
									"limits": map[string]any{"nvidia.com/mig-1g.10gb": "1"},
								},
							},
						},
					},
				},
			},
		},
	}
	if r := admitCreate(overrideMIG); r.Allowed {
		t.Fatal("expected TrainJob podTemplateOverrides with unauthorized MIG resource to be denied (B14)")
	}

	// B14b: runtimePatches requesting unauthorized RDMA resource is rejected.
	runtimePatchRDMA := map[string]any{
		"apiVersion": "trainer.kubeflow.org/v1alpha1",
		"kind":       "TrainJob",
		"metadata":   map[string]any{"name": "tj-rdma", "namespace": "team-tj"},
		"spec": map[string]any{
			"runtimePatches": []any{
				map[string]any{
					"trainingRuntimeSpec": map[string]any{
						"template": map[string]any{
							"spec": map[string]any{
								"containers": []any{
									map[string]any{
										"name": "node",
										"resources": map[string]any{
											"limits": map[string]any{"rdma/hca": "1"},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}
	if r := admitCreate(runtimePatchRDMA); r.Allowed {
		t.Fatal("expected TrainJob runtimePatches with unauthorized RDMA resource to be denied (B14)")
	}
}

func TestDevBox_RejectsNonexistentInstanceType(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-db",
			Labels: map[string]string{
				naming.LabelWorkspace:     "team-db",
				naming.LabelWebhookMutate: "true",
			},
		},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: "integrations:\n  devbox: true\n"},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, cm).Build()
	m := &WorkloadMutator{
		Client: c,
		Config: &platformloader.Loader{Reader: c, Namespace: platform.DefaultNamespace},
	}
	raw, _ := json.Marshal(map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata": map[string]any{
			"name":      "db-missing-it",
			"namespace": "team-db",
			"labels":    map[string]any{naming.LabelInstanceType: "does-not-exist"},
		},
		"spec": map[string]any{},
	})
	resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-db",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: raw},
		},
	})
	if resp.Allowed {
		t.Fatal("expected DevBox requesting nonexistent InstanceType to be denied (B15)")
	}
}

func TestIsVerifiedTrustedReplicaSet_CacheCoalescing(t *testing.T) {
	s := testScheme(t)
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "trusted-dep",
			Namespace: "team-a",
			UID:       "dep-uid-1",
		},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{naming.AnnotationTrustedWorkload: "true"},
				},
			},
		},
	}
	base := fake.NewClientBuilder().WithScheme(s).WithObjects(dep).Build()
	var gets int
	counting := &countingGetReader{Reader: base, onGet: func() { gets++ }}
	m := &WorkloadMutator{Client: counting}
	env := &workloadEnvelope{
		Kind: kindReplicaSet,
		Metadata: lightweightObjectMeta{
			Name: "trusted-dep-rs",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       kindDeployment,
				Name:       "trusted-dep",
				UID:        "dep-uid-1",
				Controller: new(true),
			}},
		},
	}
	for range 10 {
		if !m.isVerifiedTrustedReplicaSet(context.Background(), "team-a", saDeploymentController, env) {
			t.Fatal("expected trusted ReplicaSet to be verified")
		}
	}
	if gets != 1 {
		t.Fatalf("expected rsCache to coalesce 10 calls into 1 GET, got %d", gets)
	}
}

func TestWorkloadMutator_ServingQueuePropagationAndMaxExecTime(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-aux",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-aux",
				naming.LabelInstanceTypePolicy: "Optional",
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-aux"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				InstanceTypePolicy: v1.InstanceTypePolicyOptional,
				DefaultQueue:       naming.OndemandQueueName,
				Reserved:           &v1.WorkspaceReservedQueueSpec{Enabled: new(true)},
				OnDemand: &v1.WorkspaceElasticQueueSpec{
					MaxExecutionTime: &metav1.Duration{Duration: 86400 * time.Second},
				},
				Spot: &v1.WorkspaceElasticQueueSpec{
					MaxExecutionTime: &metav1.Duration{Duration: 14400 * time.Second},
				},
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws).Build()
	m := &WorkloadMutator{Client: c, KueueEnabled: true}

	makeDep := func(topLabels, tmplLabels map[string]string) admission.Response {
		obj := map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"metadata": map[string]any{
				"name":      "fileserver",
				"namespace": "team-aux",
				"labels":    topLabels,
			},
			"spec": map[string]any{
				"replicas": 1,
				"template": map[string]any{
					"metadata": map[string]any{
						"labels": tmplLabels,
					},
					"spec": map[string]any{
						"containers": []map[string]any{{
							"name":  "app",
							"image": "nginx:1.27",
						}},
					},
				},
			},
		}
		raw, err := json.Marshal(obj)
		if err != nil {
			t.Fatal(err)
		}
		return m.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-aux",
				Object:    runtime.RawExtension{Raw: raw},
				UserInfo:  authnv1.UserInfo{Username: "tenant-user"},
			},
		})
	}

	// 1. Top-level ondemand queue propagates to spec.template.metadata.labels, sets ws-batch,
	//    and skips default max-exec-time-seconds for long-running serving workloads.
	resp := makeDep(map[string]string{labelKueueQueueName: naming.OndemandQueueName}, nil)
	if !resp.Allowed {
		t.Fatalf("expected ondemand Deployment allowed, got %+v", resp.Result)
	}
	var sawTmplQueue, sawBatchPrio, sawMaxExec bool
	for _, p := range resp.Patches {
		v := fmt.Sprint(p.Value)
		if (p.Path == "/spec/template/metadata/labels/kueue.x-k8s.io~1queue-name" && v == naming.OndemandQueueName) ||
			(p.Path == "/spec/template/metadata/labels" && strings.Contains(v, "kueue.x-k8s.io/queue-name:ondemand")) {
			sawTmplQueue = true
		}
		if p.Path == "/spec/template/spec/priorityClassName" && v == naming.PriorityBatch {
			sawBatchPrio = true
		}
		if strings.Contains(p.Path, "max-exec-time-seconds") || strings.Contains(v, "max-exec-time-seconds") {
			sawMaxExec = true
		}
	}
	if !sawTmplQueue || !sawBatchPrio || sawMaxExec {
		t.Fatalf("ondemand Deployment mismatch: sawTmplQueue=%v sawBatchPrio=%v sawMaxExec=%v patches=%+v",
			sawTmplQueue, sawBatchPrio, sawMaxExec, resp.Patches)
	}

	// 2. Template-level reserved queue propagates to top-level metadata.labels without conflict.
	respTmpl := makeDep(nil, map[string]string{labelKueueQueueName: naming.ReservedQueueName})
	if !respTmpl.Allowed {
		t.Fatalf("expected template-level reserved Deployment allowed, got %+v", respTmpl.Result)
	}
	var sawTopReserved bool
	for _, p := range respTmpl.Patches {
		v := fmt.Sprint(p.Value)
		if (p.Path == "/metadata/labels/kueue.x-k8s.io~1queue-name" && v == naming.ReservedQueueName) ||
			(p.Path == "/metadata/labels" && strings.Contains(v, "kueue.x-k8s.io/queue-name:reserved")) {
			sawTopReserved = true
		}
	}
	if !sawTopReserved {
		t.Fatalf("expected top-level queue-name=reserved patch, got %+v", respTmpl.Patches)
	}

	// 3. Conflicting top-level and template queue-name labels are denied.
	respConflict := makeDep(
		map[string]string{labelKueueQueueName: naming.OndemandQueueName},
		map[string]string{labelKueueQueueName: naming.ReservedQueueName},
	)
	if respConflict.Allowed {
		t.Fatal("expected conflicting top-level and template queue-name labels to be denied")
	}

	// 4. Spot Deployment DOES receive spot max-exec-time-seconds and ws-spot priorityClassName.
	respSpot := makeDep(map[string]string{labelKueueQueueName: naming.SpotQueueName}, nil)
	if !respSpot.Allowed {
		t.Fatalf("expected spot Deployment allowed, got %+v", respSpot.Result)
	}
	if v, ok := patchValueByPath(respSpot, "/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds"); !ok || v != "14400" {
		t.Fatalf("expected spot Deployment max-exec-time-seconds=14400, got %+v", respSpot.Patches)
	}
	if v, ok := patchValueByPath(respSpot, "/spec/template/spec/priorityClassName"); !ok || v != naming.PrioritySpot {
		t.Fatalf("expected spot Deployment priorityClassName=ws-spot, got %+v", respSpot.Patches)
	}
}

func TestMutators_GenericWorkspaceHelperRoleWithoutDevBox(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-helper",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-helper",
				naming.LabelInstanceTypePolicy: "Strict",
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-helper"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				InstanceTypePolicy: v1.InstanceTypePolicyStrict,
				DefaultQueue:       naming.OndemandQueueName,
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws).Build()
	trustedPrefix := []string{"system:serviceaccount:platform-helper:"}
	wm := &WorkloadMutator{Client: c, KueueEnabled: true, TrustedSAPrefixes: trustedPrefix}
	pm := &PodMutator{Client: c, Decoder: admission.NewDecoder(s), KueueEnabled: true, TrustedSAPrefixes: trustedPrefix}

	helperJobRaw, err := json.Marshal(map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      "fs-init",
			"namespace": "team-helper",
			"labels":    map[string]string{naming.LabelWorkloadRole: naming.WorkloadRoleHelper},
		},
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{
					"labels": map[string]string{naming.LabelWorkloadRole: naming.WorkloadRoleHelper},
				},
				"spec": map[string]any{
					"restartPolicy": "Never",
					"containers": []map[string]any{{
						"name":  "init",
						"image": "busybox:1.36",
					}},
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Trusted controller creating generic helper Job succeeds without queue or InstanceType.
	respTrusted := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-helper",
			Object:    runtime.RawExtension{Raw: helperJobRaw},
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:platform-helper:fileserver-ctrl"},
		},
	})
	if !respTrusted.Allowed {
		t.Fatalf("expected trusted generic helper Job allowed, got %+v", respTrusted.Result)
	}
	if len(respTrusted.Patches) != 0 {
		t.Fatalf("expected trusted generic helper Job to bypass queue/IT mutation, got patches=%+v", respTrusted.Patches)
	}

	// 2. Untrusted tenant spoofing workspace.scclabs.dev/workload-role=helper Job is denied.
	respTenant := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-helper",
			Object:    runtime.RawExtension{Raw: helperJobRaw},
			UserInfo:  authnv1.UserInfo{Username: "tenant-user"},
		},
	})
	if respTenant.Allowed {
		t.Fatal("expected untrusted tenant spoofing workspace.scclabs.dev/workload-role=helper Job to be denied")
	}

	// 3. PodMutator exempts trusted helper Pod and denies tenant spoofing.
	helperPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "fs-init-pod",
			Namespace: "team-helper",
			Labels:    map[string]string{naming.LabelWorkloadRole: naming.WorkloadRoleHelper},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "init", Image: "busybox:1.36"}},
		},
	}
	podRaw, err := json.Marshal(helperPod)
	if err != nil {
		t.Fatal(err)
	}
	respPodTrusted := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-helper",
			Object:    runtime.RawExtension{Raw: podRaw},
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:platform-helper:fileserver-ctrl"},
		},
	})
	if !respPodTrusted.Allowed || len(respPodTrusted.Patches) != 0 {
		t.Fatalf("expected trusted helper Pod allowed with no patches, got allowed=%v patches=%+v result=%+v",
			respPodTrusted.Allowed, respPodTrusted.Patches, respPodTrusted.Result)
	}
	respPodTenant := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-helper",
			Object:    runtime.RawExtension{Raw: podRaw},
			UserInfo:  authnv1.UserInfo{Username: "tenant-user"},
		},
	})
	if respPodTenant.Allowed {
		t.Fatal("expected untrusted tenant spoofing helper Pod to be denied")
	}
}
