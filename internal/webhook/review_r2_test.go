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
	"slices"
	"strings"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestReviewR2_JobSetReplicatedJobTemplateMetadataEnforcement(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-r2",
			Labels: map[string]string{naming.LabelWorkspace: "team-r2"},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-r2"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{DefaultQueue: naming.OndemandQueueName},
		},
	}
	it8x := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-h800-8x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("64"),
			Memory:   resource.MustParse("512Gi"),
			GPU:      8,
			GPUModel: "NVIDIA-H800",
			RDMA: &v1.InstanceTypeRDMASpec{
				Mode:      v1.RDMAModeMultus,
				Resources: corev1.ResourceList{instancetype.ResourceRDMA: resource.MustParse("1")},
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, it8x).Build()
	m := &WorkloadMutator{Client: c, KueueEnabled: true}

	t.Run("injects GPU resources from replicatedJobs template metadata", func(t *testing.T) {
		raw := []byte(`{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind": "JobSet",
			"metadata": {"name": "js-bypass", "namespace": "team-r2"},
			"spec": {
				"replicatedJobs": [{
					"name": "worker",
					"replicas": 2,
					"template": {
						"metadata": {
							"labels": {"workspace.scclabs.dev/instance-type": "gpu-h800-8x"}
						},
						"spec": {
							"template": {
								"spec": {"containers": [{"name": "train", "image": "pytorch:latest"}]}
							}
						}
					}
				}]
			}
		}`)
		resp := m.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-r2",
				UserInfo:  authnv1.UserInfo{Username: "tenant-alice"},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
		if !resp.Allowed {
			t.Fatalf("expected allowed JobSet mutation, got denied: %v", resp.Result)
		}
		foundGPU := false
		for _, p := range resp.Patches {
			if strings.Contains(p.Path, "/spec/replicatedJobs/0/template/spec/template/spec/containers/0/resources") {
				b, _ := json.Marshal(p.Value)
				if strings.Contains(string(b), `"nvidia.com/gpu":"8"`) {
					foundGPU = true
				}
			}
		}
		if !foundGPU {
			t.Fatalf("expected 8 GPUs injected into JobSet pod template from replicatedJobs[0].template.metadata, patches=%+v", resp.Patches)
		}
	})

	t.Run("enforces multi-node RDMA when rdma label set on replicatedJobs template metadata", func(t *testing.T) {
		raw := []byte(`{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind": "JobSet",
			"metadata": {"name": "js-rdma-single", "namespace": "team-r2"},
			"spec": {
				"replicatedJobs": [{
					"name": "worker",
					"replicas": 1,
					"template": {
						"metadata": {
							"labels": {
								"workspace.scclabs.dev/instance-type": "gpu-h800-8x",
								"workspace.scclabs.dev/rdma": "true"
							}
						},
						"spec": {
							"parallelism": 1,
							"template": {
								"spec": {"containers": [{"name": "train", "image": "pytorch:latest"}]}
							}
						}
					}
				}]
			}
		}`)
		resp := m.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-r2",
				UserInfo:  authnv1.UserInfo{Username: "tenant-alice"},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
		if resp.Allowed {
			t.Fatal("expected single-pod RDMA JobSet via replicatedJobs[].template.metadata to be denied")
		}
	})

	t.Run("rejects forged trusted-workload annotation on replicatedJobs template metadata", func(t *testing.T) {
		raw := []byte(`{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind": "JobSet",
			"metadata": {"name": "js-forged", "namespace": "team-r2"},
			"spec": {
				"replicatedJobs": [{
					"name": "worker",
					"template": {
						"metadata": {
							"annotations": {"security.workspace.scclabs.dev/trusted-workload": "true"}
						},
						"spec": {
							"template": {
								"spec": {"containers": [{"name": "train", "image": "pytorch:latest"}]}
							}
						}
					}
				}]
			}
		}`)
		resp := m.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-r2",
				UserInfo:  authnv1.UserInfo{Username: "tenant-alice"},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
		if resp.Allowed {
			t.Fatal("expected forged trusted-workload annotation on replicatedJobs[].template.metadata to be denied")
		}
	})
}

func TestReviewR2_TrainJobForbidsInstanceTypeInOverridesAndRuntimePatches(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-tj",
			Labels: map[string]string{naming.LabelWorkspace: "team-tj"},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-tj"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{DefaultQueue: naming.OndemandQueueName},
		},
	}
	itSmall := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-h800-1x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("8"),
			Memory:   resource.MustParse("64Gi"),
			GPU:      1,
			GPUModel: "NVIDIA-H800",
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, itSmall).Build()
	m := &WorkloadMutator{Client: c, KueueEnabled: true}

	for _, tc := range []struct {
		name string
		raw  string
	}{
		{
			name: "podTemplateOverrides instance-type",
			raw: `{
				"apiVersion": "trainer.kubeflow.org/v1alpha1",
				"kind": "TrainJob",
				"metadata": {
					"name": "tj-override-it",
					"namespace": "team-tj",
					"labels": {"workspace.scclabs.dev/instance-type": "gpu-h800-1x"}
				},
				"spec": {
					"runtimeRef": {"name": "torch-distributed"},
					"podTemplateOverrides": [{
						"targetJobs": [{"name": "node"}],
						"metadata": {"labels": {"workspace.scclabs.dev/instance-type": "gpu-h800-8x"}}
					}]
				}
			}`,
		},
		{
			name: "runtimePatches instance-type",
			raw: `{
				"apiVersion": "trainer.kubeflow.org/v1alpha1",
				"kind": "TrainJob",
				"metadata": {
					"name": "tj-patch-it",
					"namespace": "team-tj",
					"labels": {"workspace.scclabs.dev/instance-type": "gpu-h800-1x"}
				},
				"spec": {
					"runtimeRef": {"name": "torch-distributed"},
					"runtimePatches": [{
						"manager": "tenant",
						"trainingRuntimeSpec": {
							"template": {
								"spec": {
									"replicatedJobs": [{
										"name": "node",
										"template": {
											"metadata": {"labels": {"workspace.scclabs.dev/instance-type": "gpu-h800-8x"}}
										}
									}]
								}
							}
						}
					}]
				}
			}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp := m.Handle(context.Background(), admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					Operation: admissionv1.Create,
					Namespace: "team-tj",
					UserInfo:  authnv1.UserInfo{Username: "tenant-alice"},
					Object:    runtime.RawExtension{Raw: []byte(tc.raw)},
				},
			})
			if resp.Allowed {
				t.Fatalf("%s: expected TrainJob instance-type override to be denied", tc.name)
			}
		})
	}
}

func TestReviewR2_ScaleSubresourceProtectsTrustedLWS(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-lws",
			Labels: map[string]string{naming.LabelWorkspace: "team-lws"},
		},
	}
	lws := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "leaderworkerset.x-k8s.io/v1",
			"kind":       "LeaderWorkerSet",
			"metadata": map[string]any{
				"name":      "platform-lws",
				"namespace": "team-lws",
			},
			"spec": map[string]any{
				"replicas": int64(2),
				"leaderWorkerTemplate": map[string]any{
					"workerTemplate": map[string]any{
						"metadata": map[string]any{
							"annotations": map[string]any{
								naming.AnnotationTrustedWorkload: valueTrue,
							},
						},
					},
				},
			},
		},
	}
	lws.SetGroupVersionKind(schema.GroupVersionKind{
		Group: "leaderworkerset.x-k8s.io", Version: "v1", Kind: "LeaderWorkerSet",
	})
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, lws).Build()
	m := &WorkloadMutator{Client: c}

	resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation:   admissionv1.Update,
			Namespace:   "team-lws",
			Name:        "platform-lws",
			SubResource: "scale",
			Resource: metav1.GroupVersionResource{
				Group: "leaderworkerset.x-k8s.io", Version: "v1", Resource: "leaderworkersets",
			},
			UserInfo: authnv1.UserInfo{Username: "tenant-alice"},
			Object:   runtime.RawExtension{Raw: []byte(`{"spec":{"replicas":0}}`)},
		},
	})
	if resp.Allowed {
		t.Fatal("expected non-trusted /scale on LeaderWorkerSet with trusted workerTemplate to be denied")
	}
}

func TestReviewR2_EphemeralVolumeCSIMaskFailsClosedWithoutVerifiableSC(t *testing.T) {
	s := testScheme(t)
	c := fake.NewClientBuilder().WithScheme(s).Build()
	rules := []platform.CSIConfigMaskRule{{
		Provisioner:   "csi.juicefs.com",
		ConfigMapName: "workspace-jfs-mask",
		MaskFileName:  "empty",
		MountSubPath:  ".config",
	}}

	for _, tc := range []struct {
		name   string
		scName *string
	}{
		{name: "nil SC with no default SC", scName: nil},
		{name: "missing non-existent SC", scName: new("missing-sc")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vols := []corev1.Volume{{
				Name: "ephem",
				VolumeSource: corev1.VolumeSource{
					Ephemeral: &corev1.EphemeralVolumeSource{
						VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{
							Spec: corev1.PersistentVolumeClaimSpec{
								StorageClassName: tc.scName,
							},
						},
					},
				},
			}}
			if _, err := findCSIMaskedVolumes(context.Background(), c, c, "team-a", vols, rules, "k", nil); err == nil {
				t.Fatalf("%s: expected fail-closed error on unverifiable ephemeral volume", tc.name)
			}
		})
	}
}

func TestReviewR2_WorkspaceMutatorStripsForgedShardOnUnshardedOrGenerateName(t *testing.T) {
	s := testScheme(t)
	c := fake.NewClientBuilder().WithScheme(s).Build()

	for _, tc := range []struct {
		name       string
		shardCount int
		wsJSON     string
	}{
		{
			name:       "unsharded strips forged shard",
			shardCount: 1,
			wsJSON:     `{"apiVersion":"workspace.scclabs.dev/v1alpha1","kind":"Workspace","metadata":{"name":"ws-a","labels":{"team":"alpha","workspace.scclabs.dev/shard":"3"}},"spec":{}}`,
		},
		{
			name:       "generateName with empty name strips forged shard",
			shardCount: 4,
			wsJSON:     `{"apiVersion":"workspace.scclabs.dev/v1alpha1","kind":"Workspace","metadata":{"generateName":"ws-","labels":{"team":"alpha","workspace.scclabs.dev/shard":"2"}},"spec":{}}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &WorkspaceMutator{Client: c, ShardCount: tc.shardCount}
			resp := m.Handle(context.Background(), admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					Operation: admissionv1.Create,
					Object:    runtime.RawExtension{Raw: []byte(tc.wsJSON)},
				},
			})
			if !resp.Allowed || len(resp.Patches) == 0 {
				t.Fatalf("%s: expected patch stripping forged shard label, allowed=%v patches=%+v", tc.name, resp.Allowed, resp.Patches)
			}
			removed := false
			for _, p := range resp.Patches {
				if p.Operation == "remove" && strings.Contains(p.Path, "shard") {
					removed = true
				}
			}
			if !removed {
				t.Fatalf("%s: expected remove patch for shard label, got %+v", tc.name, resp.Patches)
			}
		})
	}
}

func TestReviewR2_ApplyInstanceTypeMarksChangedBeforeStrippingVoidEnv(t *testing.T) {
	spec := &corev1.PodSpec{
		RuntimeClassName: new(runtimeClassNVIDIA),
		Containers: []corev1.Container{{
			Name:  "main",
			Image: "ubuntu",
			Env:   []corev1.EnvVar{{Name: envNVIDIAVisibleDevices, Value: "void"}},
		}},
	}
	it := &v1.InstanceType{
		Spec: v1.InstanceTypeSpec{GPU: 1, GPUModel: "NVIDIA-H800"},
	}
	var snapEnv []corev1.EnvVar
	applyInstanceTypeGPUAndEnv(spec, nil, it, false, func() {
		if snapEnv == nil {
			snapEnv = slices.Clone(spec.Containers[0].Env)
		}
	})
	if len(snapEnv) != 1 || snapEnv[0].Name != envNVIDIAVisibleDevices {
		t.Fatalf("expected markChanged snapshot to capture original Env before stripping, got %+v", snapEnv)
	}
	if len(spec.Containers[0].Env) != 0 {
		t.Fatalf("expected void NVIDIA_VISIBLE_DEVICES stripped, got %+v", spec.Containers[0].Env)
	}
}

func TestReviewR2_LookupNamespaceAdmissionNeverInjectsDisabledQueue(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-q",
			Labels: map[string]string{naming.LabelWorkspace: "team-q"},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-q"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				OnDemand: &v1.WorkspaceElasticQueueSpec{Enabled: new(false)},
				Spot:     &v1.WorkspaceElasticQueueSpec{Enabled: new(true)},
			},
		},
		Status: v1.WorkspaceStatus{
			LocalQueue: naming.OndemandQueueName, // stale disabled queue in status
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws).Build()
	info, skip, err := lookupNamespaceAdmission(context.Background(), c, "team-q", &platform.Config{})
	if err != nil || skip {
		t.Fatalf("lookupNamespaceAdmission: skip=%v err=%v", skip, err)
	}
	if info.defaultQueue != naming.SpotQueueName {
		t.Fatalf("expected fallback to enabled queue %q, got %q (enabled=%v)",
			naming.SpotQueueName, info.defaultQueue, info.enabledQueues)
	}
}
