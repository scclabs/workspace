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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestValuesPrimitives_ProtectedPVCSuffixes(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-pvc",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-pvc",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}

	makeMutators := func(cfgYAML string) (*PodMutator, *WorkloadMutator) {
		cfgCM := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
			Data:       map[string]string{platform.ConfigKey: cfgYAML},
		}
		cl := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, cfgCM).Build()
		loader := &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace}
		pm := &PodMutator{
			Client:  cl,
			Decoder: admission.NewDecoder(s),
			Config:  loader,
		}
		wm := &WorkloadMutator{
			Client: cl,
			Config: loader,
		}
		return pm, wm
	}

	// 1. Custom suffix "-snapshot" blocks Pod mount and StatefulSet volumeClaimTemplates clone.
	pm, wm := makeMutators(`
security:
  protectedPVCSuffixes:
    - "-rootdisk"
    - "-snapshot"
`)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "team-pvc"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "app", Image: "busybox:1.36"}},
			Volumes: []corev1.Volume{{
				Name: "snap",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "vol-snapshot"},
				},
			}},
		},
	}
	podRaw, _ := json.Marshal(pod)
	resp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-pvc",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: podRaw},
		},
	})
	if resp.Allowed {
		t.Fatalf("expected Pod mounting custom protected PVC suffix -snapshot to be denied")
	}

	sts := &appsv1.StatefulSet{
		TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "StatefulSet"},
		ObjectMeta: metav1.ObjectMeta{Name: "sts-snap", Namespace: "team-pvc"},
		Spec: appsv1.StatefulSetSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "busybox:1.36"}}},
			},
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{
				ObjectMeta: metav1.ObjectMeta{Name: "data"},
				Spec: corev1.PersistentVolumeClaimSpec{
					DataSource: &corev1.TypedLocalObjectReference{
						Kind: "PersistentVolumeClaim",
						Name: "src-snapshot",
					},
				},
			}},
		},
	}
	stsRaw, _ := json.Marshal(sts)
	stsResp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-pvc",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: stsRaw},
		},
	})
	if stsResp.Allowed {
		t.Fatalf("expected StatefulSet cloning custom protected PVC suffix -snapshot to be denied")
	}

	// 2. Explicit empty protectedPVCSuffixes: [] (with devbox=false) allows -rootdisk PVC mount.
	pmEmpty, _ := makeMutators(`
security:
  protectedPVCSuffixes: []
`)
	rootdiskPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p2", Namespace: "team-pvc"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "app", Image: "busybox:1.36"}},
			Volumes: []corev1.Volume{{
				Name: "rd",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "box-rootdisk"},
				},
			}},
		},
	}
	rdRaw, _ := json.Marshal(rootdiskPod)
	rdResp := pmEmpty.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-pvc",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: rdRaw},
		},
	})
	if !rdResp.Allowed {
		t.Fatalf("expected -rootdisk to be allowed when protectedPVCSuffixes: [] and devbox=false, got: %+v", rdResp)
	}
}

func TestValuesPrimitives_ProtectedPodAnnotationPrefixes(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-ann",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-ann",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: `
security:
  protectedPodAnnotationPrefixes:
    - "custom-nri.example.io/"
`,
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, cfgCM).Build()
	loader := &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace}
	pm := &PodMutator{Client: cl, Decoder: admission.NewDecoder(s), Config: loader}
	wm := &WorkloadMutator{Client: cl, Config: loader}

	// 1. Tenant Pod CREATE with protected annotation prefix -> DENIED.
	badPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "bad-ann-pod",
			Namespace:   "team-ann",
			Annotations: map[string]string{"custom-nri.example.io/inject": "true"},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "busybox:1.36"}}},
	}
	podRaw, _ := json.Marshal(badPod)
	podResp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-ann",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: podRaw},
		},
	})
	if podResp.Allowed {
		t.Fatalf("expected Pod CREATE with protectedPodAnnotationPrefixes to be denied")
	}

	// 2. Tenant Deployment CREATE with protected annotation in podTemplate -> DENIED.
	dep := &appsv1.Deployment{
		TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{Name: "dep-ann", Namespace: "team-ann"},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{"custom-nri.example.io/inject": "true"},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "busybox:1.36"}}},
			},
		},
	}
	depRaw, _ := json.Marshal(dep)
	depResp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-ann",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: depRaw},
		},
	})
	if depResp.Allowed {
		t.Fatalf("expected Deployment CREATE with protectedPodAnnotationPrefixes to be denied")
	}

	// 3. Deployment UPDATE preserving unchanged existing protected annotation -> ALLOWED; mutating value -> DENIED.
	depUnchangedResp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Update,
			Namespace: "team-ann",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			OldObject: runtime.RawExtension{Raw: depRaw},
			Object:    runtime.RawExtension{Raw: depRaw},
		},
	})
	if !depUnchangedResp.Allowed {
		t.Fatalf("expected Deployment UPDATE preserving unchanged protected annotation to be allowed, got: %+v", depUnchangedResp)
	}

	depMutated := dep.DeepCopy()
	depMutated.Spec.Template.Annotations["custom-nri.example.io/inject"] = "tampered"
	depMutatedRaw, _ := json.Marshal(depMutated)
	depMutatedResp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Update,
			Namespace: "team-ann",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			OldObject: runtime.RawExtension{Raw: depRaw},
			Object:    runtime.RawExtension{Raw: depMutatedRaw},
		},
	})
	if depMutatedResp.Allowed {
		t.Fatalf("expected Deployment UPDATE mutating protected annotation to be denied")
	}
}

func TestValuesPrimitives_ControllerOwnedMetadataPrefixes(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-ctrl",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-ctrl",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: `
security:
  controllerOwnedMetadataPrefixes:
    - prefix: "serving.example.io/"
      controllerNamespaces:
        - serving-system
`,
		},
	}
	existingDep := &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "serving-dep",
			Namespace: "team-ctrl",
			Labels:    map[string]string{"serving.example.io/model": "llama"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "serving.example.io/v1alpha1",
				Kind:       "ModelServing",
				Name:       "llama",
				UID:        types.UID("11111111-1111-1111-1111-111111111111"),
				Controller: new(true),
			}},
		},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"serving.example.io/model": "llama"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "srv", Image: "busybox:1.36"}}},
			},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, cfgCM, existingDep).Build()
	loader := &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace}
	pm := &PodMutator{Client: cl, Decoder: admission.NewDecoder(s), Config: loader}
	wm := &WorkloadMutator{Client: cl, Config: loader}

	// 1. Tenant Pod CREATE with serving.example.io/* label -> DENIED.
	spoofPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "spoof-pod",
			Namespace: "team-ctrl",
			Labels:    map[string]string{"serving.example.io/model": "llama"},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "busybox:1.36"}}},
	}
	spoofPodRaw, _ := json.Marshal(spoofPod)
	spoofPodResp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-ctrl",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: spoofPodRaw},
		},
	})
	if spoofPodResp.Allowed {
		t.Fatalf("expected tenant Pod CREATE spoofing controllerOwnedMetadataPrefixes to be denied")
	}

	// 2. Controller SA in serving-system (auto-trusted from controllerNamespaces) creating Pod -> ALLOWED.
	ctrlPodResp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-ctrl",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:serving-system:controller"},
			Object:    runtime.RawExtension{Raw: spoofPodRaw},
		},
	})
	if !ctrlPodResp.Allowed {
		t.Fatalf("expected serving-system controller Pod CREATE to be allowed, got: %+v", ctrlPodResp)
	}

	// 3. Tenant attaching ephemeral container to existing Pod carrying serving.example.io/* -> DENIED.
	ecOld := spoofPod.DeepCopy()
	ecNew := spoofPod.DeepCopy()
	ecNew.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
		EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "dbg", Image: "busybox:1.36"},
	}}
	ecOldRaw, _ := json.Marshal(ecOld)
	ecNewRaw, _ := json.Marshal(ecNew)
	ecResp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation:   admissionv1.Update,
			SubResource: "ephemeralcontainers",
			Namespace:   "team-ctrl",
			UserInfo:    authnv1.UserInfo{Username: "alice"},
			OldObject:   runtime.RawExtension{Raw: ecOldRaw},
			Object:      runtime.RawExtension{Raw: ecNewRaw},
		},
	})
	if ecResp.Allowed {
		t.Fatalf("expected tenant ephemeral container attach on controller-owned Pod to be denied")
	}

	// 4. Tenant scaling Deployment carrying serving.example.io/* -> DENIED.
	scaleRaw := []byte(`{"metadata":{"name":"serving-dep","namespace":"team-ctrl"},"spec":{"replicas":5}}`)
	scaleResp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation:   admissionv1.Update,
			SubResource: "scale",
			Namespace:   "team-ctrl",
			Name:        "serving-dep",
			Resource:    metav1.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"},
			UserInfo:    authnv1.UserInfo{Username: "alice"},
			Object:      runtime.RawExtension{Raw: scaleRaw},
		},
	})
	if scaleResp.Allowed {
		t.Fatalf("expected tenant /scale on serving.example.io/* Deployment to be denied")
	}

	// 5. Controller SA in serving-system scaling its Deployment -> ALLOWED.
	ctrlScaleResp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation:   admissionv1.Update,
			SubResource: "scale",
			Namespace:   "team-ctrl",
			Name:        "serving-dep",
			Resource:    metav1.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"},
			UserInfo:    authnv1.UserInfo{Username: "system:serviceaccount:serving-system:controller"},
			Object:      runtime.RawExtension{Raw: scaleRaw},
		},
	})
	if !ctrlScaleResp.Allowed {
		t.Fatalf("expected serving-system controller /scale to be allowed, got: %+v", ctrlScaleResp)
	}
}
