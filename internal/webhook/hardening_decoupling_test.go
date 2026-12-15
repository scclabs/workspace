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
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	jsonpatchv5 "github.com/evanphx/json-patch/v5"
	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	authnv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

type countingReader struct {
	client.Reader
	getCalls  atomic.Int64
	listCalls atomic.Int64
	pvcGets   atomic.Int64
	scGets    atomic.Int64
	secGets   atomic.Int64
	cmGets    atomic.Int64
	rqGets    atomic.Int64
	rsGets    atomic.Int64
	depGets   atomic.Int64
}

func (r *countingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	r.getCalls.Add(1)
	switch obj.(type) {
	case *corev1.PersistentVolumeClaim:
		r.pvcGets.Add(1)
	case *storagev1.StorageClass:
		r.scGets.Add(1)
	case *corev1.Secret:
		r.secGets.Add(1)
	case *corev1.ConfigMap:
		r.cmGets.Add(1)
	case *corev1.ResourceQuota:
		r.rqGets.Add(1)
	case *appsv1.ReplicaSet:
		r.rsGets.Add(1)
	case *appsv1.Deployment:
		r.depGets.Add(1)
	default:
		if u, ok := obj.(interface{ GetKind() string }); ok {
			switch u.GetKind() {
			case kindReplicaSet:
				r.rsGets.Add(1)
			case kindDeployment:
				r.depGets.Add(1)
			}
		}
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func (r *countingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	r.listCalls.Add(1)
	return r.Reader.List(ctx, list, opts...)
}

func applyAdmissionPatches(t *testing.T, origRaw []byte, resp admission.Response) []byte {
	t.Helper()
	if len(resp.Patches) == 0 {
		return origRaw
	}
	patchBytes, err := json.Marshal(resp.Patches)
	if err != nil {
		t.Fatalf("marshal patches: %v", err)
	}
	patch, err := jsonpatchv5.DecodePatch(patchBytes)
	if err != nil {
		t.Fatalf("decode RFC 6902 patch: %v (patch=%s)", err, string(patchBytes))
	}
	out, err := patch.Apply(origRaw)
	if err != nil {
		t.Fatalf("apply RFC 6902 patch: %v (patch=%s)", err, string(patchBytes))
	}
	return out
}

// ---- C-2: Gateway protected metadata prefix ----

func TestGatewayMetadataProtection_C2(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-gw",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-gw",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-2c4g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("2"),
			Memory: resource.MustParse("4Gi"),
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, it).Build()
	cfg := newPlatformLoaderForTest(t, s, `
gateway:
  dedicatedWorkspaceLabel: custom.gw.io/workspace
  dedicatedNamespaceLabel: custom.gw.io/namespace
security:
  protectedMetadataPrefixes:
    - gateway.scclabs.dev/
`)
	pm := &PodMutator{Client: c, Decoder: admission.NewDecoder(s), Config: cfg, TrustedSAPrefixes: []string{"system:serviceaccount:platform-sys:"}}
	wm := &WorkloadMutator{Client: c, Config: cfg, TrustedSAPrefixes: []string{"system:serviceaccount:platform-sys:"}}

	// Pod: gateway.scclabs.dev/* and custom gateway labels denied for non-trusted caller.
	for _, tc := range []struct {
		name string
		lbls map[string]string
		anns map[string]string
	}{
		{"default-prefix-label", map[string]string{naming.LabelInstanceType: "cpu-2c4g", platform.DefaultGatewayPrefix + "route": "true"}, nil},
		{"default-prefix-ann", map[string]string{naming.LabelInstanceType: "cpu-2c4g"}, map[string]string{platform.DefaultGatewayPrefix + "backend": "internal"}},
		{"custom-ws-label", map[string]string{naming.LabelInstanceType: "cpu-2c4g", "custom.gw.io/workspace": "other"}, nil},
		{"custom-ns-ann", map[string]string{naming.LabelInstanceType: "cpu-2c4g"}, map[string]string{"custom.gw.io/namespace": "other"}},
	} {
		t.Run("pod/"+tc.name, func(t *testing.T) {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "team-gw", Labels: tc.lbls, Annotations: tc.anns},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "busybox"}}},
			}
			raw, _ := json.Marshal(pod)
			resp := pm.Handle(context.Background(), admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					Operation: admissionv1.Create,
					Namespace: "team-gw",
					UserInfo:  authnv1.UserInfo{Username: "alice"},
					Object:    runtime.RawExtension{Raw: raw},
				},
			})
			if resp.Allowed {
				t.Fatalf("expected pod with %s to be denied", tc.name)
			}
		})
	}

	// Pod: trusted caller allowed.
	trustedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "gw-pod",
			Namespace: "team-gw",
			Labels: map[string]string{
				naming.LabelInstanceType:                "cpu-2c4g",
				platform.DefaultGatewayPrefix + "route": "true",
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "busybox"}}},
	}
	rawTrusted, _ := json.Marshal(trustedPod)
	if resp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-gw",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:platform-sys:gateway"},
			Object:    runtime.RawExtension{Raw: rawTrusted},
		},
	}); !resp.Allowed {
		t.Fatalf("expected trusted caller setting gateway label to be allowed, got %+v", resp.Result)
	}

	// Workload: gateway.scclabs.dev/* rejected on top-level and template metadata.
	depTop := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name":      "d",
			"namespace": "team-gw",
			"labels":    map[string]string{naming.LabelInstanceType: "cpu-2c4g", platform.DefaultGatewayPrefix + "dedicated-workspace": "other"},
		},
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{},
				"spec":     map[string]any{"containers": []any{map[string]any{"name": "main", "image": "busybox"}}},
			},
		},
	}
	rawDepTop, _ := json.Marshal(depTop)
	if resp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-gw",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: rawDepTop},
		},
	}); resp.Allowed {
		t.Fatal("expected Deployment with gateway.scclabs.dev/* label to be denied")
	}

	depTmpl := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"name": "d", "namespace": "team-gw", "labels": map[string]string{naming.LabelInstanceType: "cpu-2c4g"}},
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{
					"annotations": map[string]string{platform.DefaultGatewayPrefix + "egress": "bypass"},
				},
				"spec": map[string]any{"containers": []any{map[string]any{"name": "main", "image": "busybox"}}},
			},
		},
	}
	rawDepTmpl, _ := json.Marshal(depTmpl)
	if resp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-gw",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: rawDepTmpl},
		},
	}); resp.Allowed {
		t.Fatal("expected Deployment template with gateway.scclabs.dev/* annotation to be denied")
	}
}

// ---- C-3: Confused-deputy UPDATE on trusted-workload / helper ----

func TestConfusedDeputyProtectedWorkloadUpdate_C3(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-c3",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-c3",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns).Build()
	cfgDevBox := newPlatformLoaderForTest(t, s, `
integrations:
  devBox: true
security:
  protectedMetadataPrefixes:
    - gateway.scclabs.dev/
  reservedSecretNames:
    - imgbuild-registry-pull
    - observability-grafana-login
`)
	wm := &WorkloadMutator{Client: c, Config: cfgDevBox, KueueEnabled: true}

	admitUpdate := func(user string, oldObj, newObj map[string]any) admission.Response {
		rawOld, _ := json.Marshal(oldObj)
		rawNew, _ := json.Marshal(newObj)
		return wm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Update,
				Namespace: "team-c3",
				UserInfo:  authnv1.UserInfo{Username: user},
				OldObject: runtime.RawExtension{Raw: rawOld},
				Object:    runtime.RawExtension{Raw: rawNew},
			},
		})
	}

	// 1. Existing Deployment carrying trusted-workload=true on spec.template.metadata.annotations.
	oldTrustedDep := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"name": "platform-svc", "namespace": "team-c3"},
		"spec": map[string]any{
			"replicas": 1,
			"template": map[string]any{
				"metadata": map[string]any{
					"annotations": map[string]string{naming.AnnotationTrustedWorkload: "true"},
				},
				"spec": map[string]any{
					"containers": []any{map[string]any{"name": "app", "image": "platform/app:v1"}},
				},
			},
		},
	}

	// Non-trusted caller mutating container image MUST be DENIED.
	mutatedImgDep := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"name": "platform-svc", "namespace": "team-c3"},
		"spec": map[string]any{
			"replicas": 1,
			"template": map[string]any{
				"metadata": map[string]any{
					"annotations": map[string]string{naming.AnnotationTrustedWorkload: "true"},
				},
				"spec": map[string]any{
					"containers": []any{map[string]any{
						"name":            "app",
						"image":           "attacker/pwn:latest",
						"securityContext": map[string]any{"privileged": true},
					}},
				},
			},
		},
	}
	if resp := admitUpdate("alice", oldTrustedDep, mutatedImgDep); resp.Allowed {
		t.Fatal("expected non-trusted UPDATE mutating spec.template on trusted-workload Deployment to be denied")
	}

	// Non-trusted caller adding a forged gateway annotation while keeping spec unchanged MUST be DENIED (no early return!).
	forgedMetaDep := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name":        "platform-svc",
			"namespace":   "team-c3",
			"annotations": map[string]string{platform.DefaultDedicatedWorkspaceLabel: "other"},
		},
		"spec": oldTrustedDep["spec"],
	}
	if resp := admitUpdate("alice", oldTrustedDep, forgedMetaDep); resp.Allowed {
		t.Fatal("expected non-trusted UPDATE adding protected metadata on trusted-workload Deployment to be denied")
	}

	// SEC-17: Non-trusted tenant scaling spec.replicas on trusted-workload Deployment MUST be DENIED,
	// while benign metadata-only UPDATE without spec changes remains ALLOWED.
	scaledDep := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name":      "platform-svc",
			"namespace": "team-c3",
			"labels":    map[string]string{"app": "benign"},
		},
		"spec": map[string]any{
			"replicas": 3,
			"template": oldTrustedDep["spec"].(map[string]any)["template"],
		},
	}
	if resp := admitUpdate("alice", oldTrustedDep, scaledDep); resp.Allowed {
		t.Fatal("expected non-trusted replicas scaling on trusted-workload Deployment to be denied (SEC-17)")
	}
	benignMetaDep := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name":      "platform-svc",
			"namespace": "team-c3",
			"labels":    map[string]string{"app": "benign"},
		},
		"spec": oldTrustedDep["spec"],
	}
	if resp := admitUpdate("alice", oldTrustedDep, benignMetaDep); !resp.Allowed {
		t.Fatalf("expected benign metadata update on trusted-workload Deployment to be allowed, got %+v", resp.Result)
	}

	// 2. Existing Job carrying trusted-workload=true: parallelism/completions mutation MUST be DENIED; suspend toggle ALLOWED.
	oldTrustedJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":        "platform-job",
			"namespace":   "team-c3",
			"annotations": map[string]string{naming.AnnotationTrustedWorkload: "true"},
		},
		"spec": map[string]any{
			"suspend":     true,
			"parallelism": 1,
			"completions": 1,
			"template": map[string]any{
				"metadata": map[string]any{},
				"spec":     map[string]any{"containers": []any{map[string]any{"name": "main", "image": "platform/job:v1"}}},
			},
		},
	}
	mutatedJobParallelism := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   oldTrustedJob["metadata"],
		"spec": map[string]any{
			"suspend":     true,
			"parallelism": 100,
			"completions": 100,
			"template":    oldTrustedJob["spec"].(map[string]any)["template"],
		},
	}
	if resp := admitUpdate("alice", oldTrustedJob, mutatedJobParallelism); resp.Allowed {
		t.Fatal("expected non-trusted UPDATE changing Job parallelism/completions on trusted-workload Job to be denied")
	}

	unsuspendedJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   oldTrustedJob["metadata"],
		"spec": map[string]any{
			"suspend":     false,
			"parallelism": 1,
			"completions": 1,
			"template":    oldTrustedJob["spec"].(map[string]any)["template"],
		},
	}
	if resp := admitUpdate("system:serviceaccount:kueue-system:controller", oldTrustedJob, unsuspendedJob); !resp.Allowed {
		t.Fatalf("expected Kueue suspend toggle on trusted-workload Job to be allowed, got %+v", resp.Result)
	}

	// 3. Existing Deployment carrying devbox.scclabs.dev/workload-role=helper (with DevBox enabled):
	// spec.template mutation DENIED; forged metadata DENIED; spec.replicas ALLOWED.
	oldHelperDep := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name":      "devbox-helper",
			"namespace": "team-c3",
			"labels":    map[string]string{labelWorkloadRole: workloadRoleHelper},
		},
		"spec": map[string]any{
			"replicas": 1,
			"template": map[string]any{
				"metadata": map[string]any{},
				"spec":     map[string]any{"containers": []any{map[string]any{"name": "helper", "image": "devbox/helper:v1"}}},
			},
		},
	}
	mutatedHelperDep := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   oldHelperDep["metadata"],
		"spec": map[string]any{
			"replicas": 1,
			"template": map[string]any{
				"metadata": map[string]any{},
				"spec":     map[string]any{"containers": []any{map[string]any{"name": "helper", "image": "attacker/evil:v1"}}},
			},
		},
	}
	if resp := admitUpdate("alice", oldHelperDep, mutatedHelperDep); resp.Allowed {
		t.Fatal("expected non-trusted UPDATE mutating spec.template on devbox helper Deployment to be denied")
	}

	forgedHelperMeta := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name":        "devbox-helper",
			"namespace":   "team-c3",
			"labels":      map[string]string{labelWorkloadRole: workloadRoleHelper},
			"annotations": map[string]string{naming.AnnotationCNIGranted: "true"},
		},
		"spec": oldHelperDep["spec"],
	}
	if resp := admitUpdate("alice", oldHelperDep, forgedHelperMeta); resp.Allowed {
		t.Fatal("expected non-trusted UPDATE forging protected annotation on devbox helper Deployment to be denied")
	}

	scaledHelperDep := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   oldHelperDep["metadata"],
		"spec": map[string]any{
			"replicas": 2,
			"template": oldHelperDep["spec"].(map[string]any)["template"],
		},
	}
	if resp := admitUpdate("alice", oldHelperDep, scaledHelperDep); resp.Allowed {
		t.Fatal("expected non-trusted replicas update on devbox helper Deployment to be denied (SEC-17)")
	}
}

// ---- H-1: Reserved secrets on NotFound + pods/ephemeralcontainers + CSI default SC / NotFound ----

func TestReservedSecretNotFoundAndEphemeralContainers_H1(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-h1",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-h1",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-2c4g"},
		Spec:       v1.InstanceTypeSpec{CPU: resource.MustParse("2"), Memory: resource.MustParse("4Gi")},
	}
	scDefault := &storagev1.StorageClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "shared-csi-default",
			Annotations: map[string]string{"storageclass.kubernetes.io/is-default-class": "true"},
		},
		Provisioner: "csi.shared.example.com",
	}
	pvcDefaultSC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data-pvc", Namespace: "team-h1"},
		Spec:       corev1.PersistentVolumeClaimSpec{}, // nil StorageClassName -> resolves cluster default SC
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	platformSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "operator-secret",
			Namespace: "team-h1",
			Labels:    map[string]string{naming.LabelManagedBy: naming.ManagedBy},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, it, scDefault, pvcDefaultSC, platformSecret).Build()
	cfgCSI := newPlatformLoaderForTest(t, s, `
storage:
  csiConfigMasks:
    - provisioner: csi.shared.example.com
      configMapName: shared-csi-mask
      mountSubPath: .csi-config.json
      maskFileName: .csi-config.json
security:
  reservedSecretNames:
    - imgbuild-registry-pull
    - observability-credentials
    - observability-grafana-login
`)
	pm := &PodMutator{Client: c, Decoder: admission.NewDecoder(s), Config: cfgCSI}

	// (a) Reserved platform secret names rejected even when NotFound!
	for _, secretName := range []string{
		"imgbuild-registry-pull",
		"observability-credentials",
		"observability-grafana-login",
		"devbox-hostkey",
		"harbor-credentials",
	} {
		t.Run("notfound-reserved/"+secretName, func(t *testing.T) {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "team-h1", Labels: map[string]string{naming.LabelInstanceType: "cpu-2c4g"}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "main",
						Image: "busybox",
						EnvFrom: []corev1.EnvFromSource{{
							SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: secretName}},
						}},
					}},
				},
			}
			raw, _ := json.Marshal(pod)
			resp := pm.Handle(context.Background(), admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					Operation: admissionv1.Create,
					Namespace: "team-h1",
					UserInfo:  authnv1.UserInfo{Username: "alice"},
					Object:    runtime.RawExtension{Raw: raw},
				},
			})
			if resp.Allowed {
				t.Fatalf("expected non-existent reserved secret %q to be denied", secretName)
			}
		})
	}

	// (b) pods/ephemeralcontainers UPDATE enforcement.
	maskMode := csiMaskDefaultMode
	basePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "running-pod", Namespace: "team-h1", Labels: map[string]string{naming.LabelInstanceType: "cpu-2c4g"}},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data-pvc"}}},
				{
					Name: "shared-csi-mask",
					VolumeSource: corev1.VolumeSource{
						Projected: &corev1.ProjectedVolumeSource{
							DefaultMode: &maskMode,
							Sources: []corev1.VolumeProjection{{
								ConfigMap: &corev1.ConfigMapProjection{
									LocalObjectReference: corev1.LocalObjectReference{Name: "shared-csi-mask"},
									Items:                []corev1.KeyToPath{{Key: ".csi-config.json", Path: ".csi-config.json"}},
								},
							}},
						},
					},
				},
			},
			Containers: []corev1.Container{{Name: "main", Image: "busybox"}},
		},
	}
	admitEC := func(oldPod, newPod *corev1.Pod) admission.Response {
		rawOld, _ := json.Marshal(oldPod)
		rawNew, _ := json.Marshal(newPod)
		return pm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation:   admissionv1.Update,
				SubResource: "ephemeralcontainers",
				Namespace:   "team-h1",
				UserInfo:    authnv1.UserInfo{Username: "alice"},
				OldObject:   runtime.RawExtension{Raw: rawOld},
				Object:      runtime.RawExtension{Raw: rawNew},
			},
		})
	}

	// Ephemeral container referencing reserved NotFound secret -> DENIED.
	ecReserved := basePod.DeepCopy()
	ecReserved.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
		EphemeralContainerCommon: corev1.EphemeralContainerCommon{
			Name:  "debug",
			Image: "busybox",
			EnvFrom: []corev1.EnvFromSource{{
				SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "imgbuild-registry-pull"}},
			}},
		},
	}}
	if resp := admitEC(basePod, ecReserved); resp.Allowed {
		t.Fatal("expected ephemeral container reading reserved secret to be denied")
	}

	// Ephemeral container referencing platform-managed secret -> DENIED.
	ecPlatformSec := basePod.DeepCopy()
	ecPlatformSec.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
		EphemeralContainerCommon: corev1.EphemeralContainerCommon{
			Name:  "debug",
			Image: "busybox",
			Env: []corev1.EnvVar{{
				Name: "TOK",
				ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "operator-secret"}, Key: "token"},
				},
			}},
		},
	}}
	if resp := admitEC(basePod, ecPlatformSec); resp.Allowed {
		t.Fatal("expected ephemeral container reading platform-managed secret to be denied")
	}

	// Ephemeral container setting NVIDIA_VISIBLE_DEVICES -> DENIED.
	ecNVIDIA := basePod.DeepCopy()
	ecNVIDIA.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
		EphemeralContainerCommon: corev1.EphemeralContainerCommon{
			Name:  "debug",
			Image: "busybox",
			Env:   []corev1.EnvVar{{Name: "NVIDIA_VISIBLE_DEVICES", Value: "all"}},
		},
	}}
	if resp := admitEC(basePod, ecNVIDIA); resp.Allowed {
		t.Fatal("expected ephemeral container with NVIDIA_VISIBLE_DEVICES to be denied")
	}

	// Ephemeral container mounting default-SC CSI PVC on Pod WITH mask volume -> ALLOWED and patched with mask mount!
	ecMountCSI := basePod.DeepCopy()
	ecMountCSI.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
		EphemeralContainerCommon: corev1.EphemeralContainerCommon{
			Name:         "debug",
			Image:        "busybox",
			VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/mnt/data"}},
		},
	}}
	resp := admitEC(basePod, ecMountCSI)
	if !resp.Allowed {
		t.Fatalf("expected ephemeral container mounting CSI PVC with mask volume present to be allowed, got %+v", resp.Result)
	}
	if len(resp.Patches) == 0 {
		t.Fatal("expected CSI mask volumeMount patch on ephemeral container")
	}
	rawNewEC, _ := json.Marshal(ecMountCSI)
	patchedBytes := applyAdmissionPatches(t, rawNewEC, resp)
	var patchedPod corev1.Pod
	if err := json.Unmarshal(patchedBytes, &patchedPod); err != nil {
		t.Fatalf("unmarshal patched pod: %v", err)
	}
	foundMaskMount := false
	for _, vm := range patchedPod.Spec.EphemeralContainers[0].VolumeMounts {
		if vm.Name == "shared-csi-mask" && vm.MountPath == "/mnt/data/.csi-config.json" && vm.SubPath == ".csi-config.json" && vm.ReadOnly {
			foundMaskMount = true
		}
	}
	if !foundMaskMount {
		t.Fatalf("expected patched ephemeral container to carry mask mount, got %+v", patchedPod.Spec.EphemeralContainers[0].VolumeMounts)
	}

	// Ephemeral container mounting CSI PVC on Pod WITHOUT mask volume -> FAIL CLOSED (DENIED)!
	podWithoutMaskVol := basePod.DeepCopy()
	podWithoutMaskVol.Spec.Volumes = podWithoutMaskVol.Spec.Volumes[:1]
	ecWithoutMaskVol := podWithoutMaskVol.DeepCopy()
	ecWithoutMaskVol.Spec.EphemeralContainers = ecMountCSI.Spec.EphemeralContainers
	if resp := admitEC(podWithoutMaskVol, ecWithoutMaskVol); resp.Allowed {
		t.Fatal("expected ephemeral container mounting CSI PVC without mask volume on Pod to fail closed")
	}

	// (c) Ephemeral volumeClaimTemplate with nil StorageClassName resolves default SC and masks; PVC NotFound fails closed.
	ephPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "eph-csi", Namespace: "team-h1", Labels: map[string]string{naming.LabelInstanceType: "cpu-2c4g"}},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "scratch",
				VolumeSource: corev1.VolumeSource{
					Ephemeral: &corev1.EphemeralVolumeSource{
						VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{
							Spec: corev1.PersistentVolumeClaimSpec{}, // nil StorageClassName -> default SC
						},
					},
				},
			}},
			Containers: []corev1.Container{{
				Name:         "main",
				Image:        "busybox",
				VolumeMounts: []corev1.VolumeMount{{Name: "scratch", MountPath: "/scratch"}},
			}},
		},
	}
	rawEph, _ := json.Marshal(ephPod)
	ephResp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-h1",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: rawEph},
		},
	})
	if !ephResp.Allowed {
		t.Fatalf("expected ephemeral PVC pod allowed, got %+v", ephResp.Result)
	}
	var patchedEph corev1.Pod
	if err := json.Unmarshal(applyAdmissionPatches(t, rawEph, ephResp), &patchedEph); err != nil {
		t.Fatalf("unmarshal patched ephemeral pod: %v", err)
	}
	masked := false
	for _, vm := range patchedEph.Spec.Containers[0].VolumeMounts {
		if vm.MountPath == "/scratch/.csi-config.json" && vm.ReadOnly {
			masked = true
		}
	}
	if !masked {
		t.Fatalf("expected ephemeral volumeClaimTemplate with nil storageClassName to be masked via default StorageClass, got mounts=%+v", patchedEph.Spec.Containers[0].VolumeMounts)
	}

	// Missing PVC fails closed when CSI mask rules are configured.
	missingPVCPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "missing-pvc", Namespace: "team-h1", Labels: map[string]string{naming.LabelInstanceType: "cpu-2c4g"}},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name:         "missing",
				VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "does-not-exist"}},
			}},
			Containers: []corev1.Container{{
				Name:         "main",
				Image:        "busybox",
				VolumeMounts: []corev1.VolumeMount{{Name: "missing", MountPath: "/data"}},
			}},
		},
	}
	rawMissing, _ := json.Marshal(missingPVCPod)
	if resp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-h1",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: rawMissing},
		},
	}); resp.Allowed {
		t.Fatal("expected pod referencing non-existent PVC to fail closed when CSI config masking is enabled")
	}
}

// ---- H-2: Controller caller allowlist + RS/STS/DS owner existence/UID verification ----

func TestTrustedControllerAllowlistAndOwnerVerification_H2(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-h2",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-h2",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-2c4g"},
		Spec:       v1.InstanceTypeSpec{CPU: resource.MustParse("2"), Memory: resource.MustParse("4Gi")},
	}
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "web-rs", Namespace: "team-h2", UID: types.UID("uid-rs-1")}}
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "db-sts", Namespace: "team-h2", UID: types.UID("uid-sts-1")}}
	ds := &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: "agent-ds", Namespace: "team-h2", UID: types.UID("uid-ds-1")}}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, it, rs, sts, ds).Build()

	// Explicit empty allowlist fails closed even for kube-system.
	cfgEmptyLoader := newPlatformLoaderForTest(t, s, "security:\n  trustedControllerNamespaces: []\n")
	cfgDefaultLoader := newPlatformLoaderForTest(t, s, "")
	cfgCustomLoader := newPlatformLoaderForTest(t, s, "security:\n  trustedControllerNamespaces:\n    - kube-system\n    - kueue-system\n    - kubeflow-system\n")

	cfgEmpty, err := loadPlatformConfig(context.Background(), cfgEmptyLoader)
	if err != nil {
		t.Fatal(err)
	}
	cfgDefault, err := loadPlatformConfig(context.Background(), cfgDefaultLoader)
	if err != nil {
		t.Fatal(err)
	}
	cfgCustom, err := loadPlatformConfig(context.Background(), cfgCustomLoader)
	if err != nil {
		t.Fatal(err)
	}

	if isAllowedControllerCaller("system:serviceaccount:kube-system:replicaset-controller", "team-h2", nil, cfgEmpty) {
		t.Fatal("expected empty trustedControllerNamespaces allowlist to reject kube-system")
	}
	if !isAllowedControllerCaller("system:serviceaccount:kube-system:replicaset-controller", "team-h2", nil, cfgDefault) {
		t.Fatal("expected default allowlist to permit kube-system")
	}
	if isAllowedControllerCaller("system:serviceaccount:team-other:spoof", "team-h2", nil, cfgDefault) {
		t.Fatal("expected default allowlist to reject arbitrary tenant namespace team-other")
	}
	if isAllowedControllerCaller("system:serviceaccount:kubeflow-system:training-operator", "team-h2", nil, cfgDefault) {
		t.Fatal("expected default allowlist to reject unconfigured kubeflow-system")
	}
	if !isAllowedControllerCaller("system:serviceaccount:kubeflow-system:training-operator", "team-h2", nil, cfgCustom) {
		t.Fatal("expected custom allowlist to permit kubeflow-system")
	}

	pm := &PodMutator{Client: c, Decoder: admission.NewDecoder(s), Config: cfgDefaultLoader}
	admitOwned := func(sa string, apiVersion, kind, name string, uid types.UID) admission.Response {
		isCtrl := true
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "owned-pod",
				Namespace: "team-h2",
				Labels:    map[string]string{naming.LabelInstanceType: "cpu-2c4g"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: apiVersion,
					Kind:       kind,
					Name:       name,
					UID:        uid,
					Controller: &isCtrl,
				}},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "busybox"}}},
		}
		raw, _ := json.Marshal(pod)
		return pm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-h2",
				UserInfo:  authnv1.UserInfo{Username: sa},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	for _, tc := range []struct {
		name      string
		sa        string
		kind      string
		ownerName string
		uid       types.UID
		wantOK    bool
	}{
		{"rs-valid", saRSController, kindReplicaSet, "web-rs", "uid-rs-1", true},
		{"rs-missing", saRSController, kindReplicaSet, "ghost-rs", "uid-rs-1", false},
		{"rs-uid-mismatch", saRSController, kindReplicaSet, "web-rs", "uid-wrong", false},
		{"sts-valid", saSSController, kindStatefulSet, "db-sts", "uid-sts-1", true},
		{"sts-missing", saSSController, kindStatefulSet, "ghost-sts", "uid-sts-1", false},
		{"sts-uid-mismatch", saSSController, kindStatefulSet, "db-sts", "uid-wrong", false},
		{"ds-valid", saDSController, kindDaemonSet, "agent-ds", "uid-ds-1", true},
		{"ds-missing", saDSController, kindDaemonSet, "ghost-ds", "uid-ds-1", false},
		{"ds-uid-mismatch", saDSController, kindDaemonSet, "agent-ds", "uid-wrong", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp := admitOwned(tc.sa, "apps/v1", tc.kind, tc.ownerName, tc.uid)
			if resp.Allowed != tc.wantOK {
				t.Fatalf("got allowed=%v want=%v (result=%+v)", resp.Allowed, tc.wantOK, resp.Result)
			}
		})
	}
}

// ---- H-4: int64 overflow + Strict secondary/initContainer/sidecar requests==limits ----

func TestOverflowAndStrictSecondaryResources_H4(t *testing.T) {
	// 1. CPU > maxSafeCPUMilli (1M cores) rejected cleanly without int64 wrap.
	hugeCPU := resource.MustParse("10000000") // 10M cores = 1e10 milli > maxSafeCPUMilli (1e9)
	if err := validateQuantityBounds("container", "c", corev1.ResourceCPU, hugeCPU, nil); err == nil {
		t.Fatal("expected huge CPU > maxSafeCPUMilli to be rejected")
	}
	hugeMem := resource.MustParse("2000Ti") // > 1PiB
	if err := validateQuantityBounds("container", "c", corev1.ResourceMemory, hugeMem, nil); err == nil {
		t.Fatal("expected huge memory > 1PiB to be rejected")
	}

	// 2. Multi-container overflow in validateStrictSecondaryContainers.
	itSpec := &v1.InstanceTypeSpec{
		CPU:              resource.MustParse("8"),
		Memory:           resource.MustParse("32Gi"),
		EphemeralStorage: new(resource.MustParse("20Gi")),
	}
	overflowSpec := &corev1.PodSpec{
		Containers: []corev1.Container{
			{Name: "main", Image: "busybox"},
			{Name: "s1", Image: "busybox", Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("9000000000000")},
			}},
		},
	}
	if err := validateStrictSecondaryContainers(overflowSpec, itSpec); err == nil {
		t.Fatal("expected int64-overflowing secondary container CPU to be rejected")
	}

	// 3. Strict mode defaults & aligns CPU, memory, ephemeral-storage requests==limits
	// on secondary containers, native sidecars, and partially-specified initContainers.
	restartAlways := corev1.ContainerRestartPolicyAlways
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "strict-multi", Namespace: "team-h4"},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{
				{
					Name:  "init-partial",
					Image: "busybox",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
					},
				},
				{
					Name:          "native-sidecar",
					Image:         "busybox",
					RestartPolicy: &restartAlways,
				},
			},
			Containers: []corev1.Container{
				{Name: "main", Image: "busybox"},
				{Name: "helper", Image: "busybox"},
			},
		},
	}
	it := &v1.InstanceType{ObjectMeta: metav1.ObjectMeta{Name: "cpu-8c32g"}, Spec: *itSpec}
	if err := validateStrictSecondaryContainers(&pod.Spec, &it.Spec); err != nil {
		t.Fatalf("expected valid multi-container pod to pass validation, got %v", err)
	}
	if !applyInstanceTypeToPodSpec(&pod.Spec, &pod.Annotations, it, false, false) {
		t.Fatal("expected applyInstanceTypeToPodSpec to report changed=true")
	}

	for _, c := range []corev1.Container{pod.Spec.Containers[1], pod.Spec.InitContainers[1]} {
		for _, resName := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory, corev1.ResourceEphemeralStorage} {
			req, hasReq := c.Resources.Requests[resName]
			lim, hasLim := c.Resources.Limits[resName]
			if !hasReq || !hasLim || req.Sign() <= 0 || req.Cmp(lim) != 0 {
				t.Fatalf("container %q resource %s not normalized to requests==limits: req=%v lim=%v", c.Name, resName, req, lim)
			}
		}
	}
	// Partially-specified initContainer gets limits.cpu == 500m AND memory/ephemeral-storage requests==limits.
	ic0 := pod.Spec.InitContainers[0]
	if ic0.Resources.Limits.Cpu().MilliValue() != 500 || ic0.Resources.Requests.Cpu().MilliValue() != 500 {
		t.Fatalf("expected init-partial CPU requests==limits==500m, got req=%s lim=%s", ic0.Resources.Requests.Cpu(), ic0.Resources.Limits.Cpu())
	}
	if ic0.Resources.Requests.Memory().Cmp(*ic0.Resources.Limits.Memory()) != 0 || ic0.Resources.Requests.Memory().Sign() <= 0 {
		t.Fatalf("expected init-partial memory requests==limits > 0, got %+v", ic0.Resources)
	}
	if ic0.Resources.Requests.StorageEphemeral().Cmp(*ic0.Resources.Limits.StorageEphemeral()) != 0 || ic0.Resources.Requests.StorageEphemeral().Sign() <= 0 {
		t.Fatalf("expected init-partial ephemeral-storage requests==limits > 0, got %+v", ic0.Resources)
	}

	// Primary container ephemeral-storage must deduct the 2x 1Gi secondary/sidecar defaults (20Gi - 2Gi = 18Gi).
	wantPrimaryEph := resource.MustParse("18Gi")
	if got := pod.Spec.Containers[0].Resources.Limits.StorageEphemeral(); got.Cmp(wantPrimaryEph) != 0 {
		t.Fatalf("expected primary ephemeral-storage=%s after deducting secondary+sidecar, got %s", wantPrimaryEph.String(), got.String())
	}

	// Secondary ephemeral-storage exceeding slice headroom -> DENIED.
	overEph := &corev1.PodSpec{
		Containers: []corev1.Container{
			{Name: "main", Image: "busybox"},
			{Name: "heavy-disk", Image: "busybox", Resources: corev1.ResourceRequirements{
				Limits: corev1.ResourceList{corev1.ResourceEphemeralStorage: resource.MustParse("20Gi")},
			}},
		},
	}
	if err := validateStrictSecondaryContainers(overEph, itSpec); err == nil {
		t.Fatal("expected secondary ephemeral-storage leaving no primary headroom to be denied")
	}

	// Second call to applyInstanceTypeToPodSpec on already-normalized pod MUST report changed=false!
	if applyInstanceTypeToPodSpec(&pod.Spec, &pod.Annotations, it, false, false) {
		t.Fatal("expected second applyInstanceTypeToPodSpec on already-normalized pod to report changed=false")
	}
}

// ---- H-6: Unconditional NodeSelector overwrite ----

func TestNodeSelectorUnconditionalOverwrite_H6(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-h6",
			Labels: map[string]string{naming.LabelWorkspace: "team-h6", naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict)},
		},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-h800"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("8"),
			Memory:   resource.MustParse("64Gi"),
			GPU:      1,
			GPUModel: "h800",
			NodeSelector: map[string]string{
				"node-pool":                 "gpu-h800",
				"nvidia.com/gpu.product":    "NVIDIA-H800",
				"topology.kubernetes.io/az": "az-1",
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, it).Build()
	pm := &PodMutator{Client: c, Decoder: admission.NewDecoder(s)}
	wm := &WorkloadMutator{Client: c}

	// PodMutator overwrites ALL conflicting keys and preserves benign non-conflicting tenant keys.
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "team-h6", Labels: map[string]string{naming.LabelInstanceType: "gpu-h800"}},
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{
				"node-pool":                 "rogue-pool",
				"nvidia.com/gpu.product":    "FAKE-GPU",
				"topology.kubernetes.io/az": "az-evil",
				"custom-tenant-hint":        "keep-me",
			},
			Containers: []corev1.Container{{Name: "main", Image: "nvidia/cuda:12.4"}},
		},
	}
	rawPod, _ := json.Marshal(pod)
	resp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-h6",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: rawPod},
		},
	})
	if !resp.Allowed {
		t.Fatalf("expected pod allowed, got %+v", resp.Result)
	}
	var patchedPod corev1.Pod
	if err := json.Unmarshal(applyAdmissionPatches(t, rawPod, resp), &patchedPod); err != nil {
		t.Fatalf("unmarshal patched pod: %v", err)
	}
	for k, want := range it.Spec.NodeSelector {
		if got := patchedPod.Spec.NodeSelector[k]; got != want {
			t.Fatalf("Pod nodeSelector[%q]=%q, want %q", k, got, want)
		}
	}
	if patchedPod.Spec.NodeSelector["custom-tenant-hint"] != "keep-me" {
		t.Fatalf("expected non-conflicting tenant nodeSelector preserved, got %+v", patchedPod.Spec.NodeSelector)
	}

	// WorkloadMutator also overwrites conflicting nodeSelector keys on Job template.
	job := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   map[string]any{"name": "j", "namespace": "team-h6", "labels": map[string]string{naming.LabelInstanceType: "gpu-h800"}},
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{},
				"spec": map[string]any{
					"nodeSelector": map[string]string{"node-pool": "rogue-pool"},
					"containers":   []any{map[string]any{"name": "main", "image": "nvidia/cuda:12.4"}},
				},
			},
		},
	}
	rawJob, _ := json.Marshal(job)
	wResp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-h6",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: rawJob},
		},
	})
	if !wResp.Allowed {
		t.Fatalf("expected job allowed, got %+v", wResp.Result)
	}
	var patchedJob batchv1.Job
	if err := json.Unmarshal(applyAdmissionPatches(t, rawJob, wResp), &patchedJob); err != nil {
		t.Fatalf("unmarshal patched job: %v", err)
	}
	if got := patchedJob.Spec.Template.Spec.NodeSelector["node-pool"]; got != "gpu-h800" {
		t.Fatalf("Job template nodeSelector[node-pool]=%q, want gpu-h800", got)
	}
}

// ---- M-3: Hardened TrainJob runtimePatches & DevBox validation ----

func TestTrainJobRuntimePatchesAndDevBoxHardening_M3(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-m3",
			Labels: map[string]string{naming.LabelWorkspace: "team-m3", naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict)},
		},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-2c4g"},
		Spec:       v1.InstanceTypeSpec{CPU: resource.MustParse("2"), Memory: resource.MustParse("4Gi")},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, it).Build()
	cfgDevBox := newPlatformLoaderForTest(t, s, `
integrations:
  devBox: true
security:
  protectedMetadataPrefixes:
    - gateway.scclabs.dev/
  reservedSecretNames:
    - imgbuild-registry-pull
    - observability-grafana-login
`)
	wm := &WorkloadMutator{Client: c, Config: cfgDevBox, KueueEnabled: true}

	admitCreate := func(obj map[string]any) admission.Response {
		raw, _ := json.Marshal(obj)
		return wm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-m3",
				UserInfo:  authnv1.UserInfo{Username: "alice"},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	// TrainJob runtimePatches malicious payloads MUST all be denied.
	badPatches := []struct {
		name  string
		patch map[string]any
	}{
		{"hostNetwork", map[string]any{"training": map[string]any{"spec": map[string]any{"hostNetwork": true}}}},
		{"hostPID", map[string]any{"training": map[string]any{"spec": map[string]any{"hostPID": true}}}},
		{"hostIPC", map[string]any{"training": map[string]any{"spec": map[string]any{"hostIPC": true}}}},
		{"privileged", map[string]any{"training": map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "t", "securityContext": map[string]any{"privileged": true}}}}}}},
		{"hostPath-volume", map[string]any{"training": map[string]any{"spec": map[string]any{"volumes": []any{map[string]any{"name": "h", "hostPath": map[string]any{"path": "/"}}}}}}},
		{"unbounded-mem-emptydir", map[string]any{"training": map[string]any{"spec": map[string]any{"volumes": []any{map[string]any{"name": "shm", "emptyDir": map[string]any{"medium": "Memory"}}}}}}},
		{"reserved-secret-volume", map[string]any{"training": map[string]any{"spec": map[string]any{"volumes": []any{map[string]any{"name": "sec", "secret": map[string]any{"secretName": "imgbuild-registry-pull"}}}}}}},
		{"wildcard-toleration", map[string]any{"training": map[string]any{"spec": map[string]any{"tolerations": []any{map[string]any{"operator": "Exists"}}}}}},
		{"securityContext-unconfined", map[string]any{"training": map[string]any{"spec": map[string]any{"securityContext": map[string]any{"seccompProfile": map[string]any{"type": "Unconfined"}}}}}},
		{"runtimeClassName", map[string]any{"training": map[string]any{"spec": map[string]any{"runtimeClassName": "nvidia"}}}},
		{"nodeName", map[string]any{"training": map[string]any{"spec": map[string]any{"nodeName": "gpu-node-01"}}}},
		{"gateway-annotation", map[string]any{"training": map[string]any{"metadata": map[string]any{"annotations": map[string]any{platform.DefaultGatewayPrefix + "bypass": "true"}}}}},
		{"kueue-label", map[string]any{"training": map[string]any{"metadata": map[string]any{"labels": map[string]any{"kueue.x-k8s.io/managed": "false"}}}}},
	}
	for _, tc := range badPatches {
		t.Run("trainjob-runtimePatch/"+tc.name, func(t *testing.T) {
			tj := map[string]any{
				"apiVersion": "trainer.kubeflow.org/v1alpha1",
				"kind":       "TrainJob",
				"metadata":   map[string]any{"name": "tj", "namespace": "team-m3", "labels": map[string]string{naming.LabelInstanceType: "cpu-2c4g"}},
				"spec": map[string]any{
					"runtimePatches": []any{tc.patch},
				},
			}
			if resp := admitCreate(tj); resp.Allowed {
				t.Fatalf("expected TrainJob runtimePatch %q to be denied", tc.name)
			}
		})
	}

	// DevBox malicious payloads MUST all be denied (when Integrations.DevBox=true).
	badDevBoxes := []struct {
		name string
		spec map[string]any
	}{
		{"nvidia-visible-devices", map[string]any{"env": []any{map[string]any{"name": "NVIDIA_VISIBLE_DEVICES", "value": "all"}}}},
		{"nvidia-mount-devices", map[string]any{"env": []any{map[string]any{"name": "NVIDIA_MOUNT_DEVICES", "value": "all"}}}},
		{"envFrom-reserved-secret", map[string]any{"envFrom": []any{map[string]any{"secretRef": map[string]any{"name": "observability-grafana-login"}}}}},
		{"hostPath-volume", map[string]any{"volumes": []any{map[string]any{"name": "v", "hostPath": map[string]any{"path": "/etc"}}}}},
		{"nested-extraVolumes-hostPath", map[string]any{"extraVolumes": []any{map[string]any{"name": "v", "hostPath": map[string]any{"path": "/"}}}}},
		{"privileged", map[string]any{"privileged": true}},
		{"securityContext-caps", map[string]any{"securityContext": map[string]any{"capabilities": map[string]any{"add": []any{"SYS_ADMIN"}}}}},
		{"podSecurityContext-unconfined", map[string]any{"podSecurityContext": map[string]any{"seccompProfile": map[string]any{"type": "Unconfined"}}}},
		{"runtimeClassName", map[string]any{"runtimeClassName": "nvidia"}},
		{"nodeName", map[string]any{"nodeName": "gpu-node-01"}},
	}
	for _, tc := range badDevBoxes {
		t.Run("devbox/"+tc.name, func(t *testing.T) {
			db := map[string]any{
				"apiVersion": "devbox.scclabs.dev/v1alpha1",
				"kind":       "DevBox",
				"metadata":   map[string]any{"name": "db", "namespace": "team-m3", "labels": map[string]string{naming.LabelInstanceType: "cpu-2c4g"}},
				"spec":       tc.spec,
			}
			if resp := admitCreate(db); resp.Allowed {
				t.Fatalf("expected DevBox %q to be denied", tc.name)
			}
		})
	}
}

// ---- Decoupling toggles: default off => zero CSI API calls, no DevBox/Overlay-NRI/sibling SA coupling ----

func TestDecouplingDefaultsOff(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-decouple",
			Labels: map[string]string{naming.LabelWorkspace: "team-decouple", naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict)},
		},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-2c4g"},
		Spec:       v1.InstanceTypeSpec{CPU: resource.MustParse("2"), Memory: resource.MustParse("4Gi")},
	}
	baseClient := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, it).Build()
	cr := &countingReader{Reader: baseClient}

	// Default config: CSIConfigMasks empty, Integrations.DevBox=false, Integrations.OverlayNRI=false.
	pm := &PodMutator{Client: cr, CatalogReader: cr, Decoder: admission.NewDecoder(s)}

	// 1. Default trusted SA prefixes do NOT include devbox-system or kubeport-system.
	defaults := BuildTrustedSAPrefixes("workspace-system", "", nil)
	for _, p := range defaults {
		if strings.Contains(p, "devbox-system") || strings.Contains(p, "kubeport-system") {
			t.Fatalf("default trusted SA prefixes must not hardcode sibling projects, got %v", defaults)
		}
	}
	defCfg, err := loadPlatformConfig(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if isTrustedCallerForConfig("system:serviceaccount:devbox-system:controller", nil, defCfg, nil) {
		t.Fatal("devbox-system SA must not be trusted when Integrations.DevBox=false")
	}
	if isTrustedCallerForConfig("system:serviceaccount:kubeport-system:controller", nil, defCfg, nil) {
		t.Fatal("kubeport-system SA must not be trusted by default")
	}

	// 2. Non-trusted Pod with PVC mount and overlay-nri annotation:
	//    - ZERO PVC/StorageClass GETs because CSIConfigMasks is empty
	//    - overlay-nri annotation is NOT stripped because OverlayNRI=false
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "decoupled-pod",
			Namespace:   "team-decouple",
			Labels:      map[string]string{naming.LabelInstanceType: "cpu-2c4g"},
			Annotations: map[string]string{"overlay.nri.scclabs.dev/shm-size-percent.main": "50"},
		},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "nonexistent-pvc"}}},
			},
			Containers: []corev1.Container{{
				Name:         "main",
				Image:        "busybox",
				VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data"}},
			}},
		},
	}
	raw, _ := json.Marshal(pod)
	resp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-decouple",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: raw},
		},
	})
	if !resp.Allowed {
		t.Fatalf("expected pod allowed when CSI masks & OverlayNRI are disabled, got %+v", resp.Result)
	}
	if cr.pvcGets.Load() != 0 || cr.scGets.Load() != 0 {
		t.Fatalf("expected 0 PVC/SC GETs when CSIConfigMasks is empty, got pvc=%d sc=%d", cr.pvcGets.Load(), cr.scGets.Load())
	}
	var patched corev1.Pod
	if err := json.Unmarshal(applyAdmissionPatches(t, raw, resp), &patched); err != nil {
		t.Fatalf("unmarshal patched pod: %v", err)
	}
	if patched.Annotations["overlay.nri.scclabs.dev/shm-size-percent.main"] != "50" {
		t.Fatalf("expected overlay-nri annotation untouched when OverlayNRI=false, got %+v", patched.Annotations)
	}

	// 3. Trusted Pod with unbounded /dev/shm + overlay-nri shm-size-percent annotation:
	//    /dev/shm sizeLimit is NOT backfilled when OverlayNRI=false.
	pmTrusted := &PodMutator{
		Client:            cr,
		CatalogReader:     cr,
		Decoder:           admission.NewDecoder(s),
		TrustedSAPrefixes: []string{"system:serviceaccount:platform-sys:"},
	}
	shmPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "trusted-shm-pod",
			Namespace:   "team-decouple",
			Labels:      map[string]string{naming.LabelInstanceType: "cpu-2c4g"},
			Annotations: map[string]string{"overlay.nri.scclabs.dev/shm-size-percent.main": "50"},
		},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{Name: "dshm", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}},
			},
			Containers: []corev1.Container{{
				Name:         "main",
				Image:        "busybox",
				VolumeMounts: []corev1.VolumeMount{{Name: "dshm", MountPath: "/dev/shm"}},
			}},
		},
	}
	rawShm, _ := json.Marshal(shmPod)
	shmResp := pmTrusted.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-decouple",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:platform-sys:ctrl"},
			Object:    runtime.RawExtension{Raw: rawShm},
		},
	})
	if !shmResp.Allowed {
		t.Fatalf("expected trusted shm pod allowed, got %+v", shmResp.Result)
	}
	var patchedShm corev1.Pod
	if err := json.Unmarshal(applyAdmissionPatches(t, rawShm, shmResp), &patchedShm); err != nil {
		t.Fatalf("unmarshal patched shm pod: %v", err)
	}
	if patchedShm.Spec.Volumes[0].EmptyDir.SizeLimit != nil {
		t.Fatalf("expected /dev/shm sizeLimit NOT backfilled when OverlayNRI=false, got %v", patchedShm.Spec.Volumes[0].EmptyDir.SizeLimit)
	}
}

// ---- Caching, Secret/CM deduplication, CatalogReader routing, No-op UPDATE ----

func TestCachesDeduplicationAndNoOpUpdate(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-perf",
			Labels: map[string]string{naming.LabelWorkspace: "team-perf", naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict)},
		},
	}
	nsOpt := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-perf-opt",
			Labels: map[string]string{naming.LabelWorkspace: "team-perf-opt", naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional)},
		},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-4c8g"},
		Spec:       v1.InstanceTypeSpec{CPU: resource.MustParse("4"), Memory: resource.MustParse("8Gi")},
	}
	itRDMA := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "h800-8x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("64"),
			Memory:   resource.MustParse("512Gi"),
			GPU:      8,
			GPUModel: "h800",
			RDMA: &v1.InstanceTypeRDMASpec{
				Mode:      v1.RDMAModeIB,
				Resources: corev1.ResourceList{"rdma/rdma_shared_device_a": resource.MustParse("1")},
			},
		},
	}
	userSecret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "app-secret", Namespace: "team-perf"}}
	userCM := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "app-cfg", Namespace: "team-perf"}}
	sc := &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "csi-sc"}, Provisioner: "csi.shared.example.com"}
	scName := "csi-sc"
	boundPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "shared-data", Namespace: "team-perf"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: &scName},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	rq := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: naming.NamespaceResourceQuotaName, Namespace: "team-perf"},
		Spec:       corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{corev1.ResourceRequestsCPU: resource.MustParse("10")}},
	}
	one := int32(1)
	two := int32(2)
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "rdma-dep",
			Namespace: "team-perf",
			UID:       "dep-uid",
			Labels:    map[string]string{naming.LabelNetworkRDMA: "true"},
		},
		Spec: appsv1.DeploymentSpec{Replicas: &two},
	}
	isCtrl := true
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "rdma-rs",
			Namespace: "team-perf",
			UID:       "rs-uid",
			Labels:    map[string]string{naming.LabelNetworkRDMA: "true"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "Deployment", Name: "rdma-dep", UID: "dep-uid", Controller: &isCtrl,
			}},
		},
		Spec: appsv1.ReplicaSetSpec{Replicas: &one},
	}

	baseClient := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, nsOpt, it, itRDMA, userSecret, userCM, sc, boundPVC, rq, dep, rs).Build()
	apiCounter := &countingReader{Reader: baseClient}
	catCounter := &countingReader{Reader: baseClient}

	cfg := newPlatformLoaderForTest(t, s, `
storage:
  csiConfigMasks:
    - provisioner: csi.shared.example.com
      configMapName: shared-csi-mask
      mountSubPath: .csi.json
      maskFileName: .csi.json
`)
	pm := &PodMutator{
		Client:             apiCounter,
		CatalogReader:      catCounter,
		Decoder:            admission.NewDecoder(s),
		Config:             cfg,
		QuotaCacheEnabled:  true,
		SecretCacheEnabled: true,
	}

	// 1. Secret & ConfigMap deduplication across 3 containers + volumes:
	// managed Secret hits CatalogReader first (0 apiCounter GETs); tenant ConfigMap reads deduplicated once via apiReader (0 catCounter GETs).
	podDup := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "dup-refs", Namespace: "team-perf", Labels: map[string]string{naming.LabelInstanceType: "cpu-4c8g"}},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{Name: "s", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "app-secret"}}},
				{Name: "p", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "shared-data"}}},
			},
			InitContainers: []corev1.Container{{
				Name:    "init",
				Image:   "busybox",
				EnvFrom: []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "app-secret"}}}, {ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "app-cfg"}}}},
			}},
			Containers: []corev1.Container{
				{
					Name:         "c1",
					Image:        "busybox",
					EnvFrom:      []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "app-secret"}}}, {ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "app-cfg"}}}},
					VolumeMounts: []corev1.VolumeMount{{Name: "p", MountPath: "/data"}},
				},
				{
					Name:    "c2",
					Image:   "busybox",
					EnvFrom: []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "app-secret"}}}, {ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "app-cfg"}}}},
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("128Mi")},
						Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("128Mi")},
					},
				},
			},
		},
	}
	rawDup, _ := json.Marshal(podDup)
	reqDup := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-perf",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: rawDup},
		},
	}
	if resp := pm.Handle(context.Background(), reqDup); !resp.Allowed {
		t.Fatalf("expected pod allowed, got %+v", resp.Result)
	}
	if catCounter.secGets.Load() != 1 || catCounter.cmGets.Load() != 0 {
		t.Fatalf("expected deduplicated 1 Secret GET + 0 tenant ConfigMap GET on CatalogReader, got sec=%d cm=%d", catCounter.secGets.Load(), catCounter.cmGets.Load())
	}
	if apiCounter.secGets.Load() != 0 || apiCounter.cmGets.Load() != 1 {
		t.Fatalf("expected 0 uncached Secret GETs + deduplicated 1 tenant ConfigMap GET on APIReader, got sec=%d cm=%d", apiCounter.secGets.Load(), apiCounter.cmGets.Load())
	}
	if apiCounter.pvcGets.Load() != 1 || catCounter.scGets.Load() != 1 {
		t.Fatalf("expected 1 PVC GET + 1 SC GET on cold cache, got pvc=%d sc=%d", apiCounter.pvcGets.Load(), catCounter.scGets.Load())
	}

	// 2. Second Pod mounting the same Bound PVC hits pvcMaskCache: ZERO additional PVC or SC GETs!
	if resp := pm.Handle(context.Background(), reqDup); !resp.Allowed {
		t.Fatalf("expected second pod allowed, got %+v", resp.Result)
	}
	if apiCounter.pvcGets.Load() != 1 || catCounter.scGets.Load() != 1 {
		t.Fatalf("expected bound-PVC cache hit (still 1 PVC + 1 SC GET), got pvc=%d sc=%d", apiCounter.pvcGets.Load(), catCounter.scGets.Load())
	}

	// 3. namespaceHasComputeResourceQuota reads from CatalogReader, NOT uncached Client.
	servingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "trusted-serving-pod",
			Namespace:   "team-perf",
			Annotations: map[string]string{naming.AnnotationTrustedWorkload: "true"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "rdma-rs", UID: "rs-uid", Controller: &isCtrl,
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "main", Image: "busybox"}},
		},
	}
	rawServing, _ := json.Marshal(servingPod)
	if resp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-perf",
			UserInfo:  authnv1.UserInfo{Username: saRSController},
			Object:    runtime.RawExtension{Raw: rawServing},
		},
	}); !resp.Allowed {
		t.Fatalf("expected trusted serving pod allowed, got %+v", resp.Result)
	}
	if catCounter.rqGets.Load() != 1 || apiCounter.rqGets.Load() != 0 {
		t.Fatalf("expected ResourceQuota GET on CatalogReader only, got cat=%d api=%d", catCounter.rqGets.Load(), apiCounter.rqGets.Load())
	}

	// 4. rdmaOwnerCache: repeated owner chain checks within 2s TTL hit cache; expires after 2s!
	apiCounter.rsGets.Store(0)
	apiCounter.depGets.Store(0)
	now := time.Unix(1000, 0)
	pm.rdmaCache.now = func() time.Time { return now }
	rdmaRefs := []metav1.OwnerReference{{
		APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "rdma-rs", UID: "rs-uid", Controller: &isCtrl,
	}}
	for range 5 {
		if err := pm.verifyPodMultiNodeOwner(context.Background(), "team-perf", rdmaRefs); err != nil {
			t.Fatalf("expected valid multi-node RDMA pod, got %v", err)
		}
	}
	if apiCounter.rsGets.Load() != 1 || apiCounter.depGets.Load() != 1 {
		t.Fatalf("expected rdmaOwnerCache to coalesce 5 calls into 1 RS + 1 Deployment GET, got rs=%d dep=%d", apiCounter.rsGets.Load(), apiCounter.depGets.Load())
	}
	// Advance past TTL -> must re-verify!
	now = now.Add(defaultRDMAOwnerCacheTTL + time.Second)
	if err := pm.verifyPodMultiNodeOwner(context.Background(), "team-perf", rdmaRefs); err != nil {
		t.Fatalf("expected valid multi-node RDMA pod after TTL refresh, got %v", err)
	}
	if apiCounter.rsGets.Load() != 2 || apiCounter.depGets.Load() != 2 {
		t.Fatalf("expected cache refresh after TTL expiry, got rs=%d dep=%d", apiCounter.rsGets.Load(), apiCounter.depGets.Load())
	}

	// 5. Bounded cache cap (4096 max entries).
	var pc pvcMaskCache
	for i := range defaultWebhookCacheMaxEntries + 50 {
		pc.set(pvcMaskCacheKey{namespace: "ns", claimName: fmt.Sprintf("pvc-%d", i)}, pvcMaskCacheEntry{matched: true})
	}
	if got := pc.entryCount(); got > defaultWebhookCacheMaxEntries {
		t.Fatalf("pvcMaskCache exceeded bound %d: got %d", defaultWebhookCacheMaxEntries, got)
	}
	var rc rdmaOwnerCache
	for i := range defaultWebhookCacheMaxEntries + 50 {
		rc.markVerified(rdmaOwnerCacheKey{namespace: "ns", kind: "Job", name: fmt.Sprintf("j-%d", i)})
	}
	if got := rc.entryCount(); got > defaultWebhookCacheMaxEntries {
		t.Fatalf("rdmaOwnerCache exceeded bound %d: got %d", defaultWebhookCacheMaxEntries, got)
	}

	// 6. No-op Strict UPDATE skips patching completely (len(resp.Patches) == 0).
	wm := &WorkloadMutator{Client: baseClient, CatalogReader: baseClient, KueueEnabled: true}
	alreadyMutatedJob := &batchv1.Job{
		TypeMeta: metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "noop-job",
			Namespace: "team-perf",
			Labels: map[string]string{
				naming.LabelInstanceType: "cpu-4c8g",
				labelKueueQueueName:      "ondemand",
			},
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{naming.LabelInstanceType: "cpu-4c8g"},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "main",
						Image: "busybox",
						Env:   []corev1.EnvVar{{Name: "NVIDIA_VISIBLE_DEVICES", Value: "void"}},
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")},
							Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")},
						},
					}},
				},
			},
		},
	}
	rawNoOp, _ := json.Marshal(alreadyMutatedJob)
	noOpResp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Update,
			Namespace: "team-perf",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:kueue-system:controller"},
			OldObject: runtime.RawExtension{Raw: rawNoOp},
			Object:    runtime.RawExtension{Raw: rawNoOp},
		},
	})
	if !noOpResp.Allowed {
		t.Fatalf("expected no-op Strict UPDATE allowed, got %+v", noOpResp.Result)
	}
	if len(noOpResp.Patches) != 0 {
		t.Fatalf("expected 0 patches on no-op Strict UPDATE, got %+v", noOpResp.Patches)
	}
}

// ---- RFC 6902 Patch Equivalence across known + unknown workload kinds ----

func TestWorkloadAdapterPatchEquivalence(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-patch",
			Labels: map[string]string{naming.LabelWorkspace: "team-patch", naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict)},
		},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "h800-1x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("8"),
			Memory:   resource.MustParse("64Gi"),
			GPU:      1,
			GPUModel: "h800",
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, it).Build()
	wm := &WorkloadMutator{Client: c, KueueEnabled: true}

	cases := []struct {
		name      string
		obj       map[string]any
		checkPath func(t *testing.T, patched map[string]any)
	}{
		{
			name: "JobSet",
			obj: map[string]any{
				"apiVersion": "jobset.x-k8s.io/v1alpha2",
				"kind":       "JobSet",
				"metadata":   map[string]any{"name": "js", "namespace": "team-patch", "labels": map[string]string{naming.LabelInstanceType: "h800-1x"}},
				"spec": map[string]any{
					"replicatedJobs": []any{
						map[string]any{
							"name": "workers",
							"template": map[string]any{
								"spec": map[string]any{
									"template": map[string]any{
										"spec": map[string]any{
											"containers": []any{map[string]any{"name": "train", "image": "pytorch:24"}},
										},
									},
								},
							},
						},
					},
				},
			},
			checkPath: func(t *testing.T, patched map[string]any) {
				rjs := patched["spec"].(map[string]any)["replicatedJobs"].([]any)
				tmpl := rjs[0].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["template"].(map[string]any)
				if tmpl["metadata"].(map[string]any)["labels"].(map[string]any)[naming.LabelInstanceType] != "h800-1x" {
					t.Fatalf("expected instance-type label stamped on JobSet template, got %+v", tmpl["metadata"])
				}
				c0 := tmpl["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
				if c0["resources"].(map[string]any)["limits"].(map[string]any)[string(instancetype.ResourceGPU)] != "1" {
					t.Fatalf("expected GPU=1 on JobSet container, got %+v", c0["resources"])
				}
			},
		},
		{
			name: "CustomUnknownCRD_Fallback",
			obj: map[string]any{
				"apiVersion": "custom.example.io/v1",
				"kind":       "CustomBatch",
				"metadata":   map[string]any{"name": "cb", "namespace": "team-patch", "labels": map[string]string{naming.LabelInstanceType: "h800-1x"}},
				"spec": map[string]any{
					"workerTemplate": map[string]any{
						"spec": map[string]any{
							"containers": []any{map[string]any{"name": "w", "image": "busybox"}},
						},
					},
				},
			},
			checkPath: func(t *testing.T, patched map[string]any) {
				wt := patched["spec"].(map[string]any)["workerTemplate"].(map[string]any)
				c0 := wt["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
				if c0["resources"].(map[string]any)["limits"].(map[string]any)["cpu"] != "8" {
					t.Fatalf("expected cpu=8 on unknown CRD fallback, got %+v", c0["resources"])
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, _ := json.Marshal(tc.obj)
			resp := wm.Handle(context.Background(), admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					Operation: admissionv1.Create,
					Namespace: "team-patch",
					UserInfo:  authnv1.UserInfo{Username: "alice"},
					Object:    runtime.RawExtension{Raw: raw},
				},
			})
			if !resp.Allowed {
				t.Fatalf("expected %s allowed, got %+v", tc.name, resp.Result)
			}
			patchedBytes := applyAdmissionPatches(t, raw, resp)
			var patched map[string]any
			if err := json.Unmarshal(patchedBytes, &patched); err != nil {
				t.Fatalf("unmarshal patched %s: %v", tc.name, err)
			}
			tc.checkPath(t, patched)
		})
	}
}

type failingTenantCMAndSecretCatalogReader struct {
	client.Reader
}

func (r failingTenantCMAndSecretCatalogReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	switch obj.(type) {
	case *corev1.ConfigMap:
		if key.Namespace != "workspace-system" {
			return errors.New("unknown namespace for the cache")
		}
	case *corev1.Secret, *corev1.ResourceQuota:
		return errors.New("forbidden: cannot list/watch in standalone webhook mode")
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestPodMutator_EnvFromConfigMapAndStandaloneSecretQuotaReaderBypass(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-cm",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-cm",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "app-env", Namespace: "team-cm"},
		Data:       map[string]string{"FOO": "bar"},
	}
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "app-sec", Namespace: "team-cm"},
		Data:       map[string][]byte{"TOKEN": []byte("ok")},
	}
	baseCli := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, cm, sec).Build()
	pm := &PodMutator{
		Client:             baseCli,
		CatalogReader:      failingTenantCMAndSecretCatalogReader{Reader: baseCli},
		Decoder:            admission.NewDecoder(s),
		QuotaCacheEnabled:  false,
		SecretCacheEnabled: false,
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "team-cm"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "app",
				Image: "busybox",
				EnvFrom: []corev1.EnvFromSource{
					{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "app-env"}}},
					{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "app-sec"}}},
				},
			}},
		},
	}
	raw, _ := json.Marshal(pod)
	resp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-cm",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: raw},
		},
	})
	if !resp.Allowed {
		t.Fatalf("expected Pod with tenant ConfigMap/Secret envFrom allowed via APIReader, got %+v", resp.Result)
	}
}

func TestPodMutator_WSDevBox1_NVIDIAVisibleDevicesAndShmBackfill(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-devbox",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-devbox",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	itGPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-a100-1x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("8"),
			Memory:   resource.MustParse("64Gi"),
			GPU:      1,
			GPUModel: "a100",
		},
	}
	itAMD := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-amd-1x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("8"),
			Memory:   resource.MustParse("64Gi"),
			GPU:      1,
			GPUModel: "amd.com/gpu",
		},
	}
	itCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-4c16g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("4"),
			Memory: resource.MustParse("16Gi"),
		},
	}
	// SEC-16: Verify DevBox=true && OverlayNRI=false strips NVIDIA_VISIBLE_DEVICES=void
	// without executing OverlayNRI /dev/shm backfill, while OverlayNRI=true enables backfill.
	loader := newPlatformLoaderForTest(t, s, "integrations:\n  devbox: true\n  overlayNRI: false\n")
	overlayLoader := newPlatformLoaderForTest(t, s, "integrations:\n  devbox: true\n  overlayNRI: true\n")
	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, itGPU, itAMD, itCPU).Build()
	pm := &PodMutator{
		Client:            cli,
		CatalogReader:     cli,
		Decoder:           admission.NewDecoder(s),
		Config:            loader,
		TrustedSAPrefixes: BuildTrustedSAPrefixes("workspace-system", "", []string{"system:serviceaccount:devbox-system:"}),
	}
	pmOverlay := &PodMutator{
		Client:            cli,
		CatalogReader:     cli,
		Decoder:           admission.NewDecoder(s),
		Config:            overlayLoader,
		TrustedSAPrefixes: BuildTrustedSAPrefixes("workspace-system", "", []string{"system:serviceaccount:devbox-system:"}),
	}

	admitAsDevBox := func(pod *corev1.Pod) admission.Response {
		raw, err := json.Marshal(pod)
		if err != nil {
			t.Fatal(err)
		}
		return pm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: pod.Namespace,
				UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:devbox-system:devbox-controller-manager"},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	// 1. NVIDIA GPU InstanceType strips NVIDIA_VISIBLE_DEVICES=void/none/"" and keeps other env vars.
	for _, val := range []string{"void", "none", "", "VOID"} {
		t.Run("strip-nvidia-visible-devices/"+val, func(t *testing.T) {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "devbox-gpu",
					Namespace: "team-devbox",
					Labels:    map[string]string{naming.LabelInstanceType: "gpu-a100-1x"},
					Annotations: map[string]string{
						"overlay.nri.scclabs.dev/shm-size-percent.devbox": "50",
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "devbox",
						Image: "ubuntu:24.04",
						Env: []corev1.EnvVar{
							{Name: "FOO", Value: "bar"},
							{Name: "NVIDIA_VISIBLE_DEVICES", Value: val},
						},
						VolumeMounts: []corev1.VolumeMount{{Name: "shm", MountPath: "/dev/shm"}},
					}},
					Volumes: []corev1.Volume{{
						Name: "shm",
						VolumeSource: corev1.VolumeSource{
							EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory},
						},
					}},
				},
			}
			resp := admitAsDevBox(pod)
			if !resp.Allowed {
				t.Fatalf("expected GPU DevBox pod allowed, got %+v", resp.Result)
			}
			var foundEnvPatch, foundShmPatch bool
			for _, op := range resp.Patches {
				if op.Path == "/spec/containers/0/env" {
					foundEnvPatch = true
					if op.Operation != patchOpReplace {
						t.Fatalf("expected replace on /spec/containers/0/env, got %+v", op)
					}
					envs, ok := op.Value.([]corev1.EnvVar)
					if !ok || len(envs) != 1 || envs[0].Name != "FOO" || envs[0].Value != "bar" {
						t.Fatalf("expected only FOO=bar remaining in env patch, got %#v", op.Value)
					}
				}
				if op.Path == "/spec/volumes/0/emptyDir/sizeLimit" {
					foundShmPatch = true
					if op.Value != "32Gi" {
						t.Fatalf("expected /dev/shm sizeLimit=32Gi (50%% of 64Gi), got %v", op.Value)
					}
				}
			}
			if !foundEnvPatch {
				t.Fatalf("expected JSON patch removing NVIDIA_VISIBLE_DEVICES=%q, patches=%+v", val, resp.Patches)
			}
			if foundShmPatch {
				t.Fatalf("SEC-16: expected NO /dev/shm sizeLimit backfill when OverlayNRI=false (even with DevBox=true), patches=%+v", resp.Patches)
			}
			rawOverlay, err := json.Marshal(pod)
			if err != nil {
				t.Fatal(err)
			}
			respOverlay := pmOverlay.Handle(context.Background(), admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					Operation: admissionv1.Create,
					Namespace: pod.Namespace,
					UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:devbox-system:devbox-controller-manager"},
					Object:    runtime.RawExtension{Raw: rawOverlay},
				},
			})
			if !respOverlay.Allowed {
				t.Fatalf("expected GPU DevBox pod allowed with OverlayNRI=true, got %+v", respOverlay.Result)
			}
			var foundOverlayShm bool
			for _, op := range respOverlay.Patches {
				if op.Path == "/spec/volumes/0/emptyDir/sizeLimit" && op.Value == "32Gi" {
					foundOverlayShm = true
				}
			}
			if !foundOverlayShm {
				t.Fatalf("expected /dev/shm sizeLimit=32Gi backfill when OverlayNRI=true, patches=%+v", respOverlay.Patches)
			}
		})
	}

	// 2. When NVIDIA_VISIBLE_DEVICES=void is the only env var, patch removes /spec/containers/0/env.
	t.Run("strip-only-env-removes-field", func(t *testing.T) {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "devbox-gpu-only-void",
				Namespace: "team-devbox",
				Labels:    map[string]string{naming.LabelInstanceType: "gpu-a100-1x"},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:  "devbox",
					Image: "ubuntu:24.04",
					Env:   []corev1.EnvVar{{Name: "NVIDIA_VISIBLE_DEVICES", Value: "void"}},
				}},
			},
		}
		resp := admitAsDevBox(pod)
		if !resp.Allowed {
			t.Fatalf("expected GPU DevBox pod allowed, got %+v", resp.Result)
		}
		var foundRemove bool
		for _, op := range resp.Patches {
			if op.Path == "/spec/containers/0/env" && op.Operation == patchOpRemove {
				foundRemove = true
			}
		}
		if !foundRemove {
			t.Fatalf("expected remove patch on /spec/containers/0/env, patches=%+v", resp.Patches)
		}
	})

	// 3. Non-NVIDIA GPU InstanceType does NOT strip NVIDIA_VISIBLE_DEVICES=void.
	t.Run("non-nvidia-gpu-preserves-void", func(t *testing.T) {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "devbox-amd",
				Namespace: "team-devbox",
				Labels:    map[string]string{naming.LabelInstanceType: "gpu-amd-1x"},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:  "devbox",
					Image: "ubuntu:24.04",
					Env:   []corev1.EnvVar{{Name: "NVIDIA_VISIBLE_DEVICES", Value: "void"}},
				}},
			},
		}
		resp := admitAsDevBox(pod)
		if !resp.Allowed {
			t.Fatalf("expected AMD GPU DevBox pod allowed, got %+v", resp.Result)
		}
		for _, op := range resp.Patches {
			if op.Path == "/spec/containers/0/env" {
				t.Fatalf("expected AMD GPU InstanceType not to strip NVIDIA_VISIBLE_DEVICES=void, got patch %+v", op)
			}
		}
	})

	// 4. CPU-only InstanceType (GPU==0) on Pod creation injects NVIDIA_VISIBLE_DEVICES=void when absent.
	t.Run("cpu-pod-injects-void", func(t *testing.T) {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "cpu-pod",
				Namespace: "team-devbox",
				Labels:    map[string]string{naming.LabelInstanceType: "cpu-4c16g"},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
			},
		}
		resp := admitAsDevBox(pod)
		if !resp.Allowed {
			t.Fatalf("expected CPU pod allowed, got %+v", resp.Result)
		}
		var foundAdd bool
		for _, op := range resp.Patches {
			if op.Path == "/spec/containers/0/env" && op.Operation == patchOpAdd {
				envs, ok := op.Value.([]corev1.EnvVar)
				if ok && len(envs) == 1 && envs[0].Name == "NVIDIA_VISIBLE_DEVICES" && envs[0].Value == "void" {
					foundAdd = true
				}
			}
		}
		if !foundAdd {
			t.Fatalf("expected CPU pod to get NVIDIA_VISIBLE_DEVICES=void, patches=%+v", resp.Patches)
		}
	})

	// 5. Workload template mutation (stampTrustGrants=false) does NOT inject NVIDIA_VISIBLE_DEVICES=void.
	t.Run("workload-template-cpu-no-void", func(t *testing.T) {
		ps := &corev1.PodSpec{
			Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
		}
		applyInstanceTypeToPodSpec(ps, nil, itCPU, false, false)
		for _, e := range ps.Containers[0].Env {
			if e.Name == "NVIDIA_VISIBLE_DEVICES" {
				t.Fatalf("workload template must not inject NVIDIA_VISIBLE_DEVICES (would block tenant UPDATEs), got %+v", ps.Containers[0].Env)
			}
		}
	})
}

func TestDevBoxPortAuthSecretRefValidation_WSDevBox2(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-dbauth",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-dbauth",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	itCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-2c4g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("2"),
			Memory: resource.MustParse("4Gi"),
		},
	}
	loader := newPlatformLoaderForTest(t, s, `
integrations:
  devbox: true
security:
  reservedSecretNames:
    - imgbuild-registry-pull
    - observability-grafana-login
`)
	platformSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "custom-platform-cred",
			Namespace: "team-dbauth",
			Labels:    map[string]string{naming.LabelPlatformSecret: "true"},
		},
		Data: map[string][]byte{"token": []byte("secret")},
	}
	tenantSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-port-auth",
			Namespace: "team-dbauth",
		},
		Data: map[string][]byte{"token": []byte("ok")},
	}
	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, itCPU, platformSec, tenantSec).Build()
	wm := &WorkloadMutator{
		Client:        cli,
		CatalogReader: cli,
		Config:        loader,
	}

	admitDevBox := func(secretName string) admission.Response {
		db := map[string]any{
			"apiVersion": "devbox.scclabs.dev/v1alpha1",
			"kind":       "DevBox",
			"metadata": map[string]any{
				"name":      "my-devbox",
				"namespace": "team-dbauth",
				"labels":    map[string]string{naming.LabelInstanceType: "cpu-2c4g"},
			},
			"spec": map[string]any{
				"access": map[string]any{
					"ports": []any{
						map[string]any{
							"name": "web",
							"port": 8080,
							"auth": map[string]any{
								"mode":      "Bearer",
								"secretRef": map[string]any{"name": secretName},
							},
						},
					},
				},
			},
		}
		raw, err := json.Marshal(db)
		if err != nil {
			t.Fatal(err)
		}
		return wm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-dbauth",
				UserInfo:  authnv1.UserInfo{Username: "alice"},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	for _, forbidden := range []string{
		"imgbuild-registry-pull",
		"observability-grafana-login",
		"custom-platform-cred",
	} {
		if resp := admitDevBox(forbidden); resp.Allowed {
			t.Fatalf("expected DevBox port auth secretRef %q to be denied", forbidden)
		}
	}
	if resp := admitDevBox("my-port-auth"); !resp.Allowed {
		t.Fatalf("expected DevBox port auth secretRef to tenant Secret to be allowed, got %+v", resp.Result)
	}
}
