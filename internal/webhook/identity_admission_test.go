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
	appsv1 "k8s.io/api/apps/v1"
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
	"github.com/scclabs/workspace/pkg/naming"
)

func TestIdentityNamespacesCannotSpoofControllerOwnerReferences(t *testing.T) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-a",
			Labels: map[string]string{naming.LabelWorkspace: "team-a"},
		},
	}
	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}}
	itCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-2c4g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("2"),
			Memory: resource.MustParse("4Gi"),
		},
	}
	genuineRS := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Name: "real-rs", Namespace: "team-a"},
	}
	fc := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, itCPU, genuineRS).Build()

	podMutator := &PodMutator{
		Client:             fc,
		Decoder:            admission.NewDecoder(s),
		IdentityNamespaces: []string{"custom-accounts", "custom-managers"},
	}
	workloadMutator := &WorkloadMutator{
		Client:             fc,
		IdentityNamespaces: []string{"custom-accounts", "custom-managers"},
	}

	isCtrl := true
	spoofPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "spoof-pod",
			Namespace: "team-a",
			Labels: map[string]string{
				naming.LabelInstanceType: "cpu-2c4g",
				labelKueueQueueName:      "ondemand",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "ReplicaSet",
				Name:       "fake-rs",
				Controller: &isCtrl,
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "app", Image: "busybox"}},
		},
	}
	rawPod, _ := json.Marshal(spoofPod)

	spoofJob := &batchv1.Job{
		TypeMeta: metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "spoof-job",
			Namespace: "team-a",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "jobset.x-k8s.io/v1alpha2",
				Kind:       "JobSet",
				Name:       "fake-js",
				Controller: &isCtrl,
			}},
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{naming.LabelInstanceType: "cpu-2c4g"},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers:    []corev1.Container{{Name: "app", Image: "busybox"}},
				},
			},
		},
	}
	rawJob, _ := json.Marshal(spoofJob)

	for _, caller := range []string{
		"system:serviceaccount:custom-accounts:wsa-team-a-alice",
		"system:serviceaccount:custom-managers:wsm-kubeport",
	} {
		respPod := podMutator.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-a",
				UserInfo:  authnv1.UserInfo{Username: caller},
				Object:    runtime.RawExtension{Raw: rawPod},
			},
		})
		if respPod.Allowed {
			t.Errorf("PodMutator must deny controller ownerRef spoofing by %q", caller)
		}

		respJob := workloadMutator.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-a",
				UserInfo:  authnv1.UserInfo{Username: caller},
				Object:    runtime.RawExtension{Raw: rawJob},
			},
		})
		if respJob.Allowed {
			t.Errorf("WorkloadMutator must deny controller ownerRef spoofing by %q", caller)
		}
	}

	// Default configuration (empty IdentityNamespaces) must also reject default workspace-managers.
	defaultPodMutator := &PodMutator{Client: fc, Decoder: admission.NewDecoder(s)}
	if resp := defaultPodMutator.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:workspace-managers:wsm-ops"},
			Object:    runtime.RawExtension{Raw: rawPod},
		},
	}); resp.Allowed {
		t.Fatal("default PodMutator must deny controller ownerRef spoofing from workspace-managers")
	}

	// H-2: Non-existent ReplicaSet ownerRef must be denied even for kube-system replicaset-controller.
	if resp := podMutator.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: saRSController},
			Object:    runtime.RawExtension{Raw: rawPod},
		},
	}); resp.Allowed {
		t.Fatal("expected non-existent ReplicaSet ownerRef to be denied even for replicaset-controller")
	}

	// Genuine kube-system controller with existing ReplicaSet owner remains allowed.
	genuinePod := spoofPod.DeepCopy()
	genuinePod.OwnerReferences[0].Name = "real-rs"
	rawGenuinePod, _ := json.Marshal(genuinePod)
	if resp := podMutator.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-a",
			UserInfo:  authnv1.UserInfo{Username: saRSController},
			Object:    runtime.RawExtension{Raw: rawGenuinePod},
		},
	}); !resp.Allowed {
		t.Fatalf("expected kube-system replicaset-controller with existing ReplicaSet to remain allowed, got %+v", resp.Result)
	}
}
