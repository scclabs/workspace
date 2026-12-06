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
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

func TestRejectKueueManagedTamperBlocksDeleteAndEmptyAdd(t *testing.T) {
	req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{Operation: admissionv1.Update}}

	// Deleting kueue.x-k8s.io/managed on UPDATE must be rejected.
	oldObj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":   "j1",
			"labels": map[string]any{labelKueueManaged: "true"},
		},
	}}
	newObjDeleted := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   map[string]any{"name": "j1"},
	}}
	if err := rejectKueueManagedTamper(req, newObjDeleted, oldObj, "alice"); err == nil {
		t.Fatal("expected deleting kueue.x-k8s.io/managed on UPDATE to be rejected")
	}

	// Adding kueue.x-k8s.io/managed="" on UPDATE when absent in oldObj must be rejected.
	newObjEmpty := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":   "j1",
			"labels": map[string]any{labelKueueManaged: ""},
		},
	}}
	if err := rejectKueueManagedTamper(req, newObjEmpty, newObjDeleted, "alice"); err == nil {
		t.Fatal("expected adding empty kueue.x-k8s.io/managed on UPDATE to be rejected")
	}
}

func TestCollectKueueProtectedLabelsDeterministicAcrossMultiTemplateWorkloads(t *testing.T) {
	makeObj := func() *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "kubeflow.org/v1",
			"kind":       "PyTorchJob",
			"metadata":   map[string]any{"name": "pt"},
			"spec": map[string]any{
				"pytorchReplicaSpecs": map[string]any{
					"Master": map[string]any{
						"template": map[string]any{
							"metadata": map[string]any{"labels": map[string]any{labelKueueWorkload: "wl-1"}},
							"spec":     map[string]any{"containers": []any{map[string]any{"name": "c"}}},
						},
					},
					"Worker": map[string]any{
						"template": map[string]any{
							"metadata": map[string]any{"labels": map[string]any{labelKueueManaged: "true"}},
							"spec":     map[string]any{"containers": []any{map[string]any{"name": "c"}}},
						},
					},
				},
			},
		}}
	}

	req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{Operation: admissionv1.Update}}
	for range 50 {
		if err := rejectKueueManagedTamper(req, makeObj(), makeObj(), "alice"); err != nil {
			t.Fatalf("deterministic identical multi-template update rejected: %v", err)
		}
	}
}

func TestJobSetRDMAPodsCapsParallelismByCompletions(t *testing.T) {
	root := map[string]any{
		"spec": map[string]any{
			"replicatedJobs": []any{
				map[string]any{
					"replicas": int64(2),
					"template": map[string]any{
						"spec": map[string]any{
							"parallelism": int64(8),
							"completions": int64(2),
							"template": map[string]any{
								"metadata": map[string]any{"labels": map[string]any{"workspace.scclabs.dev/rdma": "true"}},
								"spec":     map[string]any{"containers": []any{map[string]any{"name": "c"}}},
							},
						},
					},
				},
			},
		},
	}
	if got := jobSetRDMAPods(root, nil, nil); got != 4 {
		t.Fatalf("jobSetRDMAPods = %d, want 4 (2 replicas * min(parallelism=8, completions=2))", got)
	}
}
