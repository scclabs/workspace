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
	shm32 := resource.MustParse("32Gi")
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
			SharedMemory: &shm32,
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
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}}},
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

func TestQuotaGuardValidator(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a", Labels: map[string]string{naming.LabelWorkspace: "team-a"}},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Spec: v1.WorkspaceSpec{
			Suspend:       false,
			ResourcePools: []string{"pool-a"},
			StoragePools:  []string{"fast-nvme"},
		},
	}
	rp := &v1.ResourcePool{ObjectMeta: metav1.ObjectMeta{Name: "pool-a"}}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, rp).Build()
	v := &QuotaGuardValidator{Client: c, Decoder: admission.NewDecoder(s)}

	// Disallowed StorageClass rejected.
	badSC := "slow-hdd"
	pvcRaw, _ := json.Marshal(&corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "team-a"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: &badSC},
	})
	respPVC := v.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Kind:      metav1.GroupVersionKind{Kind: "PersistentVolumeClaim"},
			Object:    runtime.RawExtension{Raw: pvcRaw},
		},
	})
	if respPVC.Allowed {
		t.Fatal("expected disallowed StorageClass to be rejected")
	}

	// Disallowed pool rejected.
	podRaw, _ := json.Marshal(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "team-a", Labels: map[string]string{naming.LabelPool: "pool-b"}},
	})
	respPod := v.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Kind:      metav1.GroupVersionKind{Kind: "Pod"},
			Object:    runtime.RawExtension{Raw: podRaw},
		},
	})
	if respPod.Allowed {
		t.Fatal("expected disallowed ResourcePool to be rejected")
	}

	// Suspended Workspace rejects any Pod.
	ws.Spec.Suspend = true
	if err := c.Update(context.Background(), ws); err != nil {
		t.Fatal(err)
	}
	okPodRaw, _ := json.Marshal(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p2", Namespace: "team-a"}})
	respSusp := v.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Kind:      metav1.GroupVersionKind{Kind: "Pod"},
			Object:    runtime.RawExtension{Raw: okPodRaw},
		},
	})
	if respSusp.Allowed {
		t.Fatal("expected suspended workspace to reject Pod")
	}
}
