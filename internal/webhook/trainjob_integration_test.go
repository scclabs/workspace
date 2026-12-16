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
	"maps"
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
)

func TestTrainJob_KueueRuntimePatchesAdmissionAndUpdateGuard(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-tj",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-tj",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-tj"},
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
	wm := &WorkloadMutator{Client: c, KueueEnabled: true}

	makeRuntimePatch := func(clusterQueue, localQueue string, extraLabel map[string]any, extraTolerations []any) map[string]any {
		labels := map[string]any{
			"kueue.x-k8s.io/cluster-queue-name": clusterQueue,
			"kueue.x-k8s.io/local-queue-name":   localQueue,
			"kueue.x-k8s.io/workload":           "trainjob-kf-tj-abc12",
		}
		maps.Copy(labels, extraLabel)
		tols := make([]any, 0, 1+len(extraTolerations))
		tols = append(tols, map[string]any{
			"key":      "workspace.scclabs.dev/pool",
			"operator": "Equal",
			"value":    "elastic-5090",
			"effect":   "NoSchedule",
		})
		tols = append(tols, extraTolerations...)
		return map[string]any{
			"manager": "kueue.x-k8s.io/manager",
			"trainingRuntimeSpec": map[string]any{
				"template": map[string]any{
					"spec": map[string]any{
						"replicatedJobs": []any{
							map[string]any{
								"name": "node",
								"template": map[string]any{
									"spec": map[string]any{
										"template": map[string]any{
											"metadata": map[string]any{
												"labels": labels,
											},
											"spec": map[string]any{
												"tolerations": tols,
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
	}

	makeTrainJob := func(suspend bool, runtimePatches []any) map[string]any {
		spec := map[string]any{
			"suspend": suspend,
			"trainer": map[string]any{
				"numNodes": 1,
				"resourcesPerNode": map[string]any{
					"requests": map[string]any{"cpu": "15", "memory": "123Gi", "nvidia.com/gpu": "1"},
					"limits":   map[string]any{"cpu": "15", "memory": "123Gi", "nvidia.com/gpu": "1"},
				},
			},
		}
		if runtimePatches != nil {
			spec["runtimePatches"] = runtimePatches
		}
		return map[string]any{
			"apiVersion": "trainer.kubeflow.org/v1alpha1",
			"kind":       "TrainJob",
			"metadata": map[string]any{
				"name":      "kf-tj",
				"namespace": "team-tj",
				"labels": map[string]any{
					naming.LabelInstanceType:       "gpu-5090-1x",
					labelKueueQueueName:            naming.ReservedQueueName,
					naming.LabelKueuePriorityClass: naming.WorkloadPriorityReserved,
				},
			},
			"spec": spec,
		}
	}

	admit := func(op admissionv1.Operation, user string, obj, oldObj map[string]any) admission.Response {
		raw, _ := json.Marshal(obj)
		req := admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: op,
				Namespace: "team-tj",
				UserInfo:  authnv1.UserInfo{Username: user},
				Object:    runtime.RawExtension{Raw: raw},
			},
		}
		if oldObj != nil {
			oldRaw, _ := json.Marshal(oldObj)
			req.OldObject = runtime.RawExtension{Raw: oldRaw}
		}
		return wm.Handle(context.Background(), req)
	}

	kueueSA := "system:serviceaccount:kueue-system:kueue-controller-manager"
	baseSuspended := makeTrainJob(true, nil)
	kueueAdmitted := makeTrainJob(false, []any{makeRuntimePatch("team-tj-reserved", "reserved", nil, nil)})

	// 1. Kueue admitting TrainJob via spec.runtimePatches (kueue.x-k8s.io/* labels + pool toleration) MUST be allowed.
	if resp := admit(admissionv1.Update, kueueSA, kueueAdmitted, baseSuspended); !resp.Allowed {
		t.Fatalf("expected Kueue admission runtimePatches UPDATE to be allowed, got: %+v", resp.Result)
	}

	// 2. Tenant forging kueue.x-k8s.io/* labels in spec.runtimePatches on CREATE MUST be denied.
	if resp := admit(admissionv1.Create, "alice", kueueAdmitted, nil); resp.Allowed {
		t.Fatal("expected tenant CREATE with kueue.x-k8s.io/* in spec.runtimePatches to be denied")
	}

	// 3. Tenant toggling spec.suspend on an admitted TrainJob with UNCHANGED Kueue runtimePatches MUST be allowed.
	tenantReSuspend := makeTrainJob(true, []any{makeRuntimePatch("team-tj-reserved", "reserved", nil, nil)})
	if resp := admit(admissionv1.Update, "alice", tenantReSuspend, kueueAdmitted); !resp.Allowed {
		t.Fatalf("expected tenant spec.suspend UPDATE preserving Kueue runtimePatches to be allowed, got: %+v", resp.Result)
	}

	// 4. Tenant modifying a Kueue label value in spec.runtimePatches on UPDATE MUST be denied.
	tamperedVal := makeTrainJob(false, []any{makeRuntimePatch("other-cq", "reserved", nil, nil)})
	if resp := admit(admissionv1.Update, "alice", tamperedVal, kueueAdmitted); resp.Allowed {
		t.Fatal("expected tenant modifying kueue.x-k8s.io/cluster-queue-name in runtimePatches to be denied")
	}

	// 5. Tenant adding a new kueue.x-k8s.io/* label in spec.runtimePatches on UPDATE MUST be denied.
	addedLabel := makeTrainJob(false, []any{makeRuntimePatch("team-tj-reserved", "reserved", map[string]any{"kueue.x-k8s.io/managed": "false"}, nil)})
	if resp := admit(admissionv1.Update, "alice", addedLabel, kueueAdmitted); resp.Allowed {
		t.Fatal("expected tenant adding kueue.x-k8s.io/managed in runtimePatches to be denied")
	}

	// 6. Tenant stripping spec.runtimePatches containing Kueue labels on UPDATE MUST be denied.
	stripped := makeTrainJob(false, nil)
	if resp := admit(admissionv1.Update, "alice", stripped, kueueAdmitted); resp.Allowed {
		t.Fatal("expected tenant removing Kueue runtimePatches on UPDATE to be denied")
	}

	// 7. Tenant adding an unauthorized workspace.scclabs.dev/* pool toleration in runtimePatches on UPDATE MUST be denied.
	addedTol := makeTrainJob(false, []any{makeRuntimePatch("team-tj-reserved", "reserved", nil, []any{
		map[string]any{"key": "workspace.scclabs.dev/pool", "operator": "Equal", "value": "vip-pool", "effect": "NoSchedule"},
	})})
	if resp := admit(admissionv1.Update, "alice", addedTol, kueueAdmitted); resp.Allowed {
		t.Fatal("expected tenant adding workspace.scclabs.dev/* toleration in runtimePatches to be denied")
	}
}

func TestTrainJob_ChildJobSetAndJobInheritanceAndKueuePropagation(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-kf",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-kf",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-kf"},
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
	itRDMA := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-5090-8x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("120"),
			Memory:   resource.MustParse("960Gi"),
			GPU:      8,
			GPUModel: "RTX-5090",
			RDMA: &v1.InstanceTypeRDMASpec{
				Mode:      v1.RDMAModeIB,
				Resources: corev1.ResourceList{instancetype.ResourceRDMA: resource.MustParse("8")},
			},
		},
	}
	parentTJ := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "trainer.kubeflow.org/v1alpha1",
			"kind":       "TrainJob",
			"metadata": map[string]any{
				"name":      "kf-gpu-tj",
				"namespace": "team-kf",
				"uid":       "tj-uid-1",
				"labels": map[string]any{
					naming.LabelInstanceType: "gpu-5090-1x",
				},
			},
		},
	}
	parentRDMATJ := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "trainer.kubeflow.org/v1alpha1",
			"kind":       "TrainJob",
			"metadata": map[string]any{
				"name":      "kf-rdma-tj",
				"namespace": "team-kf",
				"uid":       "tj-uid-rdma",
				"labels": map[string]any{
					naming.LabelInstanceType: "gpu-5090-8x",
					naming.LabelNetworkRDMA:  "true",
				},
			},
		},
	}
	// Provide PartialObjectMetadata objects for MetadataReader so both paths work deterministically.
	parentTJMeta := &metav1.PartialObjectMetadata{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "kf-gpu-tj",
			Namespace: "team-kf",
			UID:       "tj-uid-1",
			Labels:    map[string]string{naming.LabelInstanceType: "gpu-5090-1x"},
		},
	}
	parentTJMeta.SetGroupVersionKind(schema.GroupVersionKind{Group: "trainer.kubeflow.org", Version: "v1alpha1", Kind: "TrainJob"})
	parentRDMAMeta := &metav1.PartialObjectMetadata{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "kf-rdma-tj",
			Namespace: "team-kf",
			UID:       "tj-uid-rdma",
			Labels: map[string]string{
				naming.LabelInstanceType: "gpu-5090-8x",
				naming.LabelNetworkRDMA:  "true",
			},
		},
	}
	parentRDMAMeta.SetGroupVersionKind(schema.GroupVersionKind{Group: "trainer.kubeflow.org", Version: "v1alpha1", Kind: "TrainJob"})

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, itGPU, itRDMA, parentTJ, parentRDMATJ).Build()
	metaClient := fake.NewClientBuilder().WithScheme(s).WithObjects(parentTJMeta, parentRDMAMeta).Build()
	cfg := newPlatformLoaderForTest(t, s, `
security:
  trustedControllerNamespaces:
    - kube-system
    - kueue-system
    - kubeflow-system
    - jobset-system
`)
	wm := &WorkloadMutator{
		Client:         c,
		MetadataReader: metaClient,
		Config:         cfg,
		KueueEnabled:   true,
	}

	trainerSA := "system:serviceaccount:kubeflow-system:kubeflow-trainer-controller-manager"
	jobsetSA := "system:serviceaccount:jobset-system:jobset-controller-manager"

	// 1. kubeflow-trainer creates child JobSet owned by TrainJob WITHOUT workspace.scclabs.dev/instance-type,
	//    carrying Kueue-injected labels & pool tolerations -> MUST inherit instance-type and succeed.
	childJobSet := map[string]any{
		"apiVersion": "jobset.x-k8s.io/v1alpha2",
		"kind":       "JobSet",
		"metadata": map[string]any{
			"name":      "kf-gpu-tj",
			"namespace": "team-kf",
			"ownerReferences": []any{
				map[string]any{
					"apiVersion": "trainer.kubeflow.org/v1alpha1",
					"kind":       "TrainJob",
					"name":       "kf-gpu-tj",
					"uid":        "tj-uid-1",
					"controller": true,
				},
			},
		},
		"spec": map[string]any{
			"replicatedJobs": []any{
				map[string]any{
					"name":     "node",
					"replicas": 1,
					"template": map[string]any{
						"spec": map[string]any{
							"parallelism": 1,
							"completions": 1,
							"template": map[string]any{
								"metadata": map[string]any{
									"labels": map[string]any{
										"kueue.x-k8s.io/cluster-queue-name": "team-kf-reserved",
										"kueue.x-k8s.io/local-queue-name":   "reserved",
										"kueue.x-k8s.io/workload":           "trainjob-kf-gpu-tj-12345",
									},
								},
								"spec": map[string]any{
									"restartPolicy": "OnFailure",
									"tolerations": []any{
										map[string]any{
											"key":      "workspace.scclabs.dev/pool",
											"operator": "Equal",
											"value":    "elastic-5090",
											"effect":   "NoSchedule",
										},
									},
									"containers": []any{
										map[string]any{
											"name":  "node",
											"image": "harbor.example.com/team-kf/pytorch:v1",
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
	rawJS, _ := json.Marshal(childJobSet)
	respJS := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-kf",
			UserInfo:  authnv1.UserInfo{Username: trainerSA},
			Object:    runtime.RawExtension{Raw: rawJS},
		},
	})
	if !respJS.Allowed {
		t.Fatalf("expected child JobSet from kubeflow-trainer to be allowed, got: %+v", respJS.Result)
	}
	patchedJSBytes := applyAdmissionPatches(t, rawJS, respJS)
	var patchedJS map[string]any
	if err := json.Unmarshal(patchedJSBytes, &patchedJS); err != nil {
		t.Fatalf("unmarshal patched JobSet: %v", err)
	}
	topLabels, _, _ := unstructured.NestedStringMap(patchedJS, "metadata", "labels")
	if topLabels[naming.LabelInstanceType] != "gpu-5090-1x" {
		t.Fatalf("expected inherited top-level instance-type=gpu-5090-1x on JobSet, got %+v", topLabels)
	}
	replicatedJobs, _, _ := unstructured.NestedSlice(patchedJS, "spec", "replicatedJobs")
	rj0 := replicatedJobs[0].(map[string]any)
	tmplLabels, _, _ := unstructured.NestedStringMap(rj0, "template", "spec", "template", "metadata", "labels")
	if tmplLabels[naming.LabelInstanceType] != "gpu-5090-1x" {
		t.Fatalf("expected instance-type=gpu-5090-1x stamped on JobSet PodTemplate, got %+v", tmplLabels)
	}
	runtimeClass, _, _ := unstructured.NestedString(rj0, "template", "spec", "template", "spec", "runtimeClassName")
	if runtimeClass != runtimeClassNVIDIA {
		t.Fatalf("expected runtimeClassName=%q on GPU JobSet PodTemplate, got %q", runtimeClassNVIDIA, runtimeClass)
	}

	// 2. jobset-controller creates child batch/v1 Job owned by JobSet carrying Kueue labels & pool toleration -> Allowed.
	childJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      "kf-gpu-tj-node-0",
			"namespace": "team-kf",
			"ownerReferences": []any{
				map[string]any{
					"apiVersion": "jobset.x-k8s.io/v1alpha2",
					"kind":       "JobSet",
					"name":       "kf-gpu-tj",
					"uid":        "js-uid-1",
					"controller": true,
				},
			},
		},
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{
					"labels": map[string]any{
						naming.LabelInstanceType:            "gpu-5090-1x",
						"kueue.x-k8s.io/cluster-queue-name": "team-kf-reserved",
						"kueue.x-k8s.io/local-queue-name":   "reserved",
						"kueue.x-k8s.io/workload":           "trainjob-kf-gpu-tj-12345",
					},
				},
				"spec": map[string]any{
					"restartPolicy": "OnFailure",
					"tolerations": []any{
						map[string]any{
							"key":      "workspace.scclabs.dev/pool",
							"operator": "Equal",
							"value":    "elastic-5090",
							"effect":   "NoSchedule",
						},
					},
					"containers": []any{
						map[string]any{"name": "node", "image": "harbor.example.com/team-kf/pytorch:v1"},
					},
				},
			},
		},
	}
	rawJob, _ := json.Marshal(childJob)
	respJob := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-kf",
			UserInfo:  authnv1.UserInfo{Username: jobsetSA},
			Object:    runtime.RawExtension{Raw: rawJob},
		},
	})
	if !respJob.Allowed {
		t.Fatalf("expected child Job from jobset-controller to be allowed, got: %+v", respJob.Result)
	}

	// 3. Tenant caller submitting the same Job with pool toleration & Kueue labels (without ownerRef) MUST be denied.
	tenantJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      "spoof-job",
			"namespace": "team-kf",
			"labels":    map[string]any{naming.LabelInstanceType: "gpu-5090-1x"},
		},
		"spec": childJob["spec"],
	}
	rawTenantJob, _ := json.Marshal(tenantJob)
	respTenant := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-kf",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: rawTenantJob},
		},
	})
	if respTenant.Allowed {
		t.Fatal("expected tenant Job with Kueue workload labels and pool toleration to be denied")
	}

	// 4. Child multi-node JobSet owned by RDMA TrainJob inherits both instance-type and rdma=true.
	rdmaJobSet := map[string]any{
		"apiVersion": "jobset.x-k8s.io/v1alpha2",
		"kind":       "JobSet",
		"metadata": map[string]any{
			"name":      "kf-rdma-tj",
			"namespace": "team-kf",
			"ownerReferences": []any{
				map[string]any{
					"apiVersion": "trainer.kubeflow.org/v1alpha1",
					"kind":       "TrainJob",
					"name":       "kf-rdma-tj",
					"uid":        "tj-uid-rdma",
					"controller": true,
				},
			},
		},
		"spec": map[string]any{
			"replicatedJobs": []any{
				map[string]any{
					"name":     "node",
					"replicas": 1,
					"template": map[string]any{
						"spec": map[string]any{
							"parallelism": 2,
							"completions": 2,
							"template": map[string]any{
								"spec": map[string]any{
									"restartPolicy": "OnFailure",
									"containers": []any{
										map[string]any{"name": "node", "image": "harbor.example.com/team-kf/pytorch:v1"},
									},
								},
							},
						},
					},
				},
			},
		},
	}
	rawRDMAJS, _ := json.Marshal(rdmaJobSet)
	respRDMA := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-kf",
			UserInfo:  authnv1.UserInfo{Username: trainerSA},
			Object:    runtime.RawExtension{Raw: rawRDMAJS},
		},
	})
	if !respRDMA.Allowed {
		t.Fatalf("expected multi-node RDMA child JobSet to be allowed, got: %+v", respRDMA.Result)
	}
	patchedRDMABytes := applyAdmissionPatches(t, rawRDMAJS, respRDMA)
	var patchedRDMA map[string]any
	if err := json.Unmarshal(patchedRDMABytes, &patchedRDMA); err != nil {
		t.Fatalf("unmarshal patched RDMA JobSet: %v", err)
	}
	rdmaLabels, _, _ := unstructured.NestedStringMap(patchedRDMA, "metadata", "labels")
	if rdmaLabels[naming.LabelInstanceType] != "gpu-5090-8x" || rdmaLabels[naming.LabelNetworkRDMA] != "true" {
		t.Fatalf("expected inherited instance-type=gpu-5090-8x and rdma=true, got %+v", rdmaLabels)
	}
}

func TestTrainTaskIntegration_NormalizationAndControllerTrustBoundary(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-tt",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-tt",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-tt"},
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
  training: true
security:
  trustedControllerNamespaces:
    - kube-system
    - kueue-system
    - kubeflow-system
    - training-system
  reservedSecretNames:
    - imgbuild-registry-pull
`)
	cfgDisabled := newPlatformLoaderForTest(t, s, `
security:
  trustedControllerNamespaces:
    - kube-system
    - kueue-system
    - kubeflow-system
`)

	wmEnabled := &WorkloadMutator{
		Client:              c,
		Config:              cfgEnabled,
		KueueEnabled:        true,
		EnabledIntegrations: map[string]bool{integrationKeyTraining: true},
	}
	wmDisabled := &WorkloadMutator{
		Client:       c,
		Config:       cfgDisabled,
		KueueEnabled: true,
	}

	trainingSA := "system:serviceaccount:training-system:training-manager"
	trainTaskOwner := []any{
		map[string]any{
			"apiVersion": "training.scclabs.dev/v1alpha1",
			"kind":       "TrainTask",
			"name":       "tt-gpu",
			"uid":        "tt-uid-1",
			"controller": true,
		},
	}

	// 1. training-manager creates TrainingRuntime owned by TrainTask:
	//    denied when integration is disabled, allowed when enabled.
	tr := map[string]any{
		"apiVersion": "trainer.kubeflow.org/v1alpha1",
		"kind":       "TrainingRuntime",
		"metadata": map[string]any{
			"name":            "tt-gpu-rt",
			"namespace":       "team-tt",
			"ownerReferences": trainTaskOwner,
		},
		"spec": map[string]any{},
	}
	rawTR, _ := json.Marshal(tr)
	trReq := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-tt",
			UserInfo:  authnv1.UserInfo{Username: trainingSA},
			Object:    runtime.RawExtension{Raw: rawTR},
		},
	}
	if resp := wmDisabled.Handle(context.Background(), trReq); resp.Allowed {
		t.Fatal("expected TrainingRuntime owned by TrainTask to be denied when training integration is disabled")
	}
	if resp := wmEnabled.Handle(context.Background(), trReq); !resp.Allowed {
		t.Fatalf("expected TrainingRuntime owned by TrainTask to be allowed when training integration is enabled, got: %+v", resp.Result)
	}

	// 1b. TrainingRuntime security validation: training-manager smuggling forbidden pool toleration,
	//     reserved secret, hostNetwork, or NVIDIA_VISIBLE_DEVICES=all inside TrainingRuntime MUST be denied!
	badTrainingRuntimes := []struct {
		name    string
		podSpec map[string]any
	}{
		{
			name: "workspace-pool-toleration",
			podSpec: map[string]any{
				"tolerations": []any{
					map[string]any{"key": "workspace.scclabs.dev/pool", "operator": "Equal", "value": "vip", "effect": "NoSchedule"},
				},
				"containers": []any{map[string]any{"name": "node", "image": "docker.io/library/ubuntu:24.04"}},
			},
		},
		{
			name: "reserved-secret-envFrom",
			podSpec: map[string]any{
				"containers": []any{
					map[string]any{
						"name":    "node",
						"image":   "docker.io/library/ubuntu:24.04",
						"envFrom": []any{map[string]any{"secretRef": map[string]any{"name": "imgbuild-registry-pull"}}},
					},
				},
			},
		},
		{
			name: "nvidia-visible-devices-all",
			podSpec: map[string]any{
				"containers": []any{
					map[string]any{
						"name":  "node",
						"image": "docker.io/library/ubuntu:24.04",
						"env":   []any{map[string]any{"name": "NVIDIA_VISIBLE_DEVICES", "value": "all"}},
					},
				},
			},
		},
		{
			name: "hostNetwork",
			podSpec: map[string]any{
				"hostNetwork": true,
				"containers":  []any{map[string]any{"name": "node", "image": "docker.io/library/ubuntu:24.04"}},
			},
		},
	}
	for _, tc := range badTrainingRuntimes {
		t.Run("trainingRuntime-security/"+tc.name, func(t *testing.T) {
			badTR := map[string]any{
				"apiVersion": "trainer.kubeflow.org/v1alpha1",
				"kind":       "TrainingRuntime",
				"metadata": map[string]any{
					"name":            "tt-bad-rt",
					"namespace":       "team-tt",
					"ownerReferences": trainTaskOwner,
				},
				"spec": map[string]any{
					"template": map[string]any{
						"spec": map[string]any{
							"replicatedJobs": []any{
								map[string]any{
									"name": "node",
									"template": map[string]any{
										"spec": map[string]any{
											"template": map[string]any{
												"spec": tc.podSpec,
											},
										},
									},
								},
							},
						},
					},
				},
			}
			rawBadTR, _ := json.Marshal(badTR)
			resp := wmEnabled.Handle(context.Background(), admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					Operation: admissionv1.Create,
					Namespace: "team-tt",
					UserInfo:  authnv1.UserInfo{Username: trainingSA},
					Object:    runtime.RawExtension{Raw: rawBadTR},
				},
			})
			if resp.Allowed {
				t.Fatalf("expected malicious TrainingRuntime (%s) to be denied", tc.name)
			}
		})
	}

	// 2. training-manager creates TrainJob with ONLY training.scclabs.dev/instance-type:
	//    normalized to workspace.scclabs.dev/instance-type, gets queue + WPC + resourcesPerNode.
	tjFromTask := map[string]any{
		"apiVersion": "trainer.kubeflow.org/v1alpha1",
		"kind":       "TrainJob",
		"metadata": map[string]any{
			"name":            "tt-gpu",
			"namespace":       "team-tt",
			"ownerReferences": trainTaskOwner,
			"labels": map[string]any{
				labelTrainingInstanceType: "gpu-5090-1x",
			},
		},
		"spec": map[string]any{
			"trainer": map[string]any{"numNodes": 1},
		},
	}
	rawTJ, _ := json.Marshal(tjFromTask)
	respTJ := wmEnabled.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-tt",
			UserInfo:  authnv1.UserInfo{Username: trainingSA},
			Object:    runtime.RawExtension{Raw: rawTJ},
		},
	})
	if !respTJ.Allowed {
		t.Fatalf("expected TrainTask-owned TrainJob with training.scclabs.dev/instance-type to be allowed, got: %+v", respTJ.Result)
	}
	patchedBytes := applyAdmissionPatches(t, rawTJ, respTJ)
	var patchedTJ map[string]any
	if err := json.Unmarshal(patchedBytes, &patchedTJ); err != nil {
		t.Fatalf("unmarshal patched TrainJob: %v", err)
	}
	labels, _, _ := unstructured.NestedStringMap(patchedTJ, "metadata", "labels")
	if labels[naming.LabelInstanceType] != "gpu-5090-1x" {
		t.Fatalf("expected normalized workspace.scclabs.dev/instance-type=gpu-5090-1x, got %+v", labels)
	}
	if labels[labelKueueQueueName] != naming.OndemandQueueName || labels[naming.LabelKueuePriorityClass] != naming.WorkloadPriorityOnDemand {
		t.Fatalf("expected default ondemand queue & ws-ondemand WPC injected, got %+v", labels)
	}
	reqGPU, _, _ := unstructured.NestedString(patchedTJ, "spec", "trainer", "resourcesPerNode", "requests", "nvidia.com/gpu")
	if reqGPU != "1" {
		t.Fatalf("expected spec.trainer.resourcesPerNode nvidia.com/gpu=1, got %q", reqGPU)
	}

	// 2b. training-manager creates native JobSet owned by TrainTask (--execution-backend=jobset)
	//     with ONLY training.scclabs.dev/instance-type: normalized to workspace.scclabs.dev/instance-type.
	jsFromTask := map[string]any{
		"apiVersion": "jobset.x-k8s.io/v1alpha2",
		"kind":       "JobSet",
		"metadata": map[string]any{
			"name":            "tt-gpu-js",
			"namespace":       "team-tt",
			"ownerReferences": trainTaskOwner,
			"labels": map[string]any{
				labelTrainingInstanceType: "gpu-5090-1x",
			},
		},
		"spec": map[string]any{
			"replicatedJobs": []any{
				map[string]any{
					"name": "node",
					"template": map[string]any{
						"spec": map[string]any{
							"template": map[string]any{
								"spec": map[string]any{
									"containers": []any{map[string]any{"name": "node", "image": "docker.io/library/ubuntu:24.04"}},
								},
							},
						},
					},
				},
			},
		},
	}
	rawJS, _ := json.Marshal(jsFromTask)
	respJS := wmEnabled.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-tt",
			UserInfo:  authnv1.UserInfo{Username: trainingSA},
			Object:    runtime.RawExtension{Raw: rawJS},
		},
	})
	if !respJS.Allowed {
		t.Fatalf("expected TrainTask-owned JobSet with training.scclabs.dev/instance-type to be allowed, got: %+v", respJS.Result)
	}
	patchedJSBytes := applyAdmissionPatches(t, rawJS, respJS)
	var patchedJS map[string]any
	if err := json.Unmarshal(patchedJSBytes, &patchedJS); err != nil {
		t.Fatalf("unmarshal patched JobSet: %v", err)
	}
	jsLabels, _, _ := unstructured.NestedStringMap(patchedJS, "metadata", "labels")
	if jsLabels[naming.LabelInstanceType] != "gpu-5090-1x" {
		t.Fatalf("expected normalized workspace.scclabs.dev/instance-type=gpu-5090-1x on JobSet, got %+v", jsLabels)
	}

	// 3. Confused-deputy protection: training-manager is NOT in trustedSAPrefixes,
	//    so malicious overrides (hostNetwork / reserved secret) MUST STILL be denied!
	maliciousTJ := map[string]any{
		"apiVersion": "trainer.kubeflow.org/v1alpha1",
		"kind":       "TrainJob",
		"metadata": map[string]any{
			"name":            "tt-bad",
			"namespace":       "team-tt",
			"ownerReferences": trainTaskOwner,
			"labels": map[string]any{
				labelTrainingInstanceType: "gpu-5090-1x",
			},
		},
		"spec": map[string]any{
			"podTemplateOverrides": []any{
				map[string]any{
					"spec": map[string]any{
						"hostNetwork": true,
					},
				},
			},
		},
	}
	rawBad, _ := json.Marshal(maliciousTJ)
	if resp := wmEnabled.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-tt",
			UserInfo:  authnv1.UserInfo{Username: trainingSA},
			Object:    runtime.RawExtension{Raw: rawBad},
		},
	}); resp.Allowed {
		t.Fatal("expected malicious TrainJob from training-manager (hostNetwork=true) to be denied")
	}

	// 4. Direct tenant caller cannot use training.scclabs.dev/instance-type as a substitute in Strict mode.
	tenantTJ := map[string]any{
		"apiVersion": "trainer.kubeflow.org/v1alpha1",
		"kind":       "TrainJob",
		"metadata": map[string]any{
			"name":      "direct-tj",
			"namespace": "team-tt",
			"labels": map[string]any{
				labelTrainingInstanceType: "gpu-5090-1x",
			},
		},
		"spec": map[string]any{},
	}
	rawDirect, _ := json.Marshal(tenantTJ)
	if resp := wmEnabled.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-tt",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: rawDirect},
		},
	}); resp.Allowed {
		t.Fatal("expected direct tenant TrainJob with only training.scclabs.dev/instance-type to be denied in Strict mode")
	}
}
