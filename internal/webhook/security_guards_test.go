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
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

func TestValidateForbiddenPlatformSecrets(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "modelbest",
			Labels: map[string]string{
				naming.LabelWorkspace:          "modelbest",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "modelbest"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{InstanceTypePolicy: v1.InstanceTypePolicyOptional},
		},
	}
	hostkeySec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "jupyter-dev-hostkey",
			Namespace: "modelbest",
			Labels:    map[string]string{naming.LabelManagedBy: managedByDevBox},
		},
	}
	registrySec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.RegistryPullSecretName,
			Namespace: "modelbest",
			Labels:    map[string]string{naming.LabelManagedBy: naming.ManagedBy},
		},
	}
	platformFlagSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "custom-platform-secret",
			Namespace: "modelbest",
			Labels:    map[string]string{naming.LabelPlatformSecret: valueTrue},
		},
	}
	tenantSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-app-secret",
			Namespace: "modelbest",
		},
	}
	sharedSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "shared-corp-ca",
			Namespace: "modelbest",
			Labels: map[string]string{
				naming.LabelManagedBy:      naming.ManagedBy,
				naming.LabelWorkspace:      "modelbest",
				naming.LabelSharedResource: valueTrue,
			},
		},
	}
	sharedPlatformSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "shared-platform-locked",
			Namespace: "modelbest",
			Labels: map[string]string{
				naming.LabelManagedBy:      naming.ManagedBy,
				naming.LabelSharedResource: valueTrue,
				naming.LabelPlatformSecret: valueTrue,
			},
		},
	}
	devboxLabeledSharedSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "devbox-fake-shared",
			Namespace: "modelbest",
			Labels: map[string]string{
				naming.LabelManagedBy:      managedByDevBox,
				naming.LabelSharedResource: valueTrue,
			},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(
		ns, ws, hostkeySec, registrySec, platformFlagSec, tenantSec,
		sharedSec, sharedPlatformSec, devboxLabeledSharedSec,
	).Build()
	m := &PodMutator{Client: c, Decoder: admission.NewDecoder(s)}

	runPod := func(pod *corev1.Pod, user string) admission.Response {
		raw, _ := json.Marshal(pod)
		return m.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Namespace: "modelbest",
				UserInfo:  authnv1.UserInfo{Username: user},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	basePod := func() *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: "modelbest"},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:  "main",
					Image: "alpine:3.20",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
						Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
					},
				}},
			},
		}
	}

	// 1. Direct volume mount of DevBox hostkey Secret by tenant -> DENIED.
	pVol := basePod()
	pVol.Spec.Volumes = []corev1.Volume{{
		Name:         "hk",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "jupyter-dev-hostkey"}},
	}}
	if resp := runPod(pVol, "system:serviceaccount:workspace-accounts:wsa-modelbest-modelbest"); resp.Allowed {
		t.Fatal("expected tenant mounting jupyter-dev-hostkey via volumes[].secret to be denied")
	}

	// 2. Trusted DevBox controller mounting jupyter-dev-hostkey -> ALLOWED.
	if resp := runPod(pVol, "system:serviceaccount:kubeport-system:kp-devbox-controller-manager"); !resp.Allowed {
		t.Fatalf("expected trusted devbox controller mounting hostkey to be allowed, got: %+v", resp.Result)
	}

	// 3. Projected volume referencing workspace-registry-pull -> DENIED.
	pProj := basePod()
	pProj.Spec.Volumes = []corev1.Volume{{
		Name: "proj",
		VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{{
					Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: naming.RegistryPullSecretName}},
				}},
			},
		},
	}}
	if resp := runPod(pProj, "alice@example.com"); resp.Allowed {
		t.Fatal("expected tenant mounting workspace-registry-pull via projected volume to be denied")
	}

	// 4. Env secretKeyRef referencing platform-secret label -> DENIED.
	pEnv := basePod()
	pEnv.Spec.Containers[0].Env = []corev1.EnvVar{{
		Name: "LEAK",
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "custom-platform-secret"},
				Key:                  "token",
			},
		},
	}}
	if resp := runPod(pEnv, "alice@example.com"); resp.Allowed {
		t.Fatal("expected tenant reading platform-secret via env secretKeyRef to be denied")
	}

	// 5. EnvFrom secretRef referencing jupyter-dev-hostkey in initContainer -> DENIED.
	pEnvFrom := basePod()
	pEnvFrom.Spec.InitContainers = []corev1.Container{{
		Name:  "init",
		Image: "alpine:3.20",
		EnvFrom: []corev1.EnvFromSource{{
			SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "jupyter-dev-hostkey"}},
		}},
	}}
	if resp := runPod(pEnvFrom, "alice@example.com"); resp.Allowed {
		t.Fatal("expected tenant reading jupyter-dev-hostkey via initContainer envFrom to be denied")
	}

	// 6. Tenant mounting its own Secret + using workspace-registry-pull in imagePullSecrets -> ALLOWED.
	pTenant := basePod()
	pTenant.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: naming.RegistryPullSecretName}}
	pTenant.Spec.Volumes = []corev1.Volume{{
		Name:         "app",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "my-app-secret"}},
	}}
	if resp := runPod(pTenant, "alice@example.com"); !resp.Allowed {
		t.Fatalf("expected tenant mounting own secret + imagePullSecrets to be allowed, got: %+v", resp.Result)
	}

	// 7. Mirrored SharedResources Secret (managed-by=workspace + shared-resource=true) -> ALLOWED via volume & env.
	pShared := basePod()
	pShared.Spec.Volumes = []corev1.Volume{{
		Name:         "shared",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "shared-corp-ca"}},
	}}
	pShared.Spec.Containers[0].Env = []corev1.EnvVar{{
		Name: "CA_TOKEN",
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "shared-corp-ca"},
				Key:                  "ca.crt",
			},
		},
	}}
	if resp := runPod(pShared, "alice@example.com"); !resp.Allowed {
		t.Fatalf("expected tenant mounting mirrored shared Secret to be allowed, got: %+v", resp.Result)
	}

	// 8. Secret carrying BOTH shared-resource=true AND platform-secret=true -> STILL DENIED.
	pSharedPlatform := basePod()
	pSharedPlatform.Spec.Volumes = []corev1.Volume{{
		Name:         "locked",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "shared-platform-locked"}},
	}}
	if resp := runPod(pSharedPlatform, "alice@example.com"); resp.Allowed {
		t.Fatal("expected platform-secret=true Secret to remain denied even with shared-resource=true")
	}

	// 9. DevBox-managed Secret carrying shared-resource=true -> STILL DENIED.
	pDevBoxFakeShared := basePod()
	pDevBoxFakeShared.Spec.Volumes = []corev1.Volume{{
		Name:         "devbox",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "devbox-fake-shared"}},
	}}
	if resp := runPod(pDevBoxFakeShared, "alice@example.com"); resp.Allowed {
		t.Fatal("expected managed-by=devbox Secret to remain denied even with shared-resource=true")
	}
}

func TestMaskJuiceFSConfigMounts(t *testing.T) {
	s := testScheme(t)
	jfsSCName := "shared-juice"
	customJFSSCName := "custom-jfs"
	nvmeSCName := "block-nvme"

	scCustom := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: customJFSSCName},
		Provisioner: juiceFSProvisioner,
	}
	scNVMe := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: nvmeSCName},
		Provisioner: "rbd.csi.ceph.com",
	}
	pvcJFS := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data-jfs", Namespace: "modelbest"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: &jfsSCName},
	}
	pvcCustomJFS := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "custom-jfs-pvc", Namespace: "modelbest"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: &customJFSSCName},
	}
	pvcNVMe := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data-nvme", Namespace: "modelbest"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: &nvmeSCName},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(scCustom, scNVMe, pvcJFS, pvcCustomJFS, pvcNVMe).Build()

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "trainer", Namespace: "modelbest"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{Name: "jfs", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data-jfs"}}},
				{Name: "jfs2", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "custom-jfs-pvc"}}},
				{Name: "nvme", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data-nvme"}}},
			},
			InitContainers: []corev1.Container{{
				Name: "prep",
				VolumeMounts: []corev1.VolumeMount{
					{Name: "jfs", MountPath: "/init-juice"},
				},
			}},
			Containers: []corev1.Container{{
				Name: "main",
				VolumeMounts: []corev1.VolumeMount{
					{Name: "jfs", MountPath: "/mnt/juice"},
					{Name: "jfs", MountPath: "/mnt/juice-copy"},
					{Name: "jfs2", MountPath: "/mnt/custom"},
					{Name: "jfs", MountPath: "/mnt/sub", SubPath: "datasets"},
					{Name: "nvme", MountPath: "/mnt/nvme"},
				},
			}},
			EphemeralContainers: []corev1.EphemeralContainer{{
				EphemeralContainerCommon: corev1.EphemeralContainerCommon{
					Name: "debug",
					VolumeMounts: []corev1.VolumeMount{
						{Name: "jfs", MountPath: "/dbg"},
					},
				},
			}},
		},
	}

	changed, err := maskJuiceFSConfigMountsWithCatalog(context.Background(), c, c, "modelbest", pod)
	if err != nil {
		t.Fatalf("maskJuiceFSConfigMounts returned unexpected error: %v", err)
	}
	if !changed {
		t.Fatal("expected maskJuiceFSConfigMounts to mutate Pod")
	}

	// Verify projected mask volume was injected with mode 0444.
	var foundVol bool
	for _, v := range pod.Spec.Volumes {
		if v.Name == naming.JuiceFSMaskConfigMapName {
			if !isValidJuiceFSMaskVolume(&v) || v.Projected.DefaultMode == nil || *v.Projected.DefaultMode != 0444 {
				t.Fatalf("invalid mask volume: %+v", v)
			}
			foundVol = true
		}
	}
	if !foundVol {
		t.Fatal("expected workspace-jfs-mask projected volume to be injected")
	}

	assertHasMask := func(scope string, mounts []corev1.VolumeMount, wantPaths ...string) {
		got := map[string]bool{}
		for _, vm := range mounts {
			if vm.Name == naming.JuiceFSMaskConfigMapName && vm.SubPath == "empty" && vm.ReadOnly {
				got[vm.MountPath] = true
			}
		}
		if len(got) != len(wantPaths) {
			t.Fatalf("%s mask mounts = %v, want %v", scope, got, wantPaths)
		}
		for _, wp := range wantPaths {
			if !got[wp] {
				t.Fatalf("%s missing mask mount %q in %v", scope, wp, got)
			}
		}
	}
	assertHasMask("initContainer prep", pod.Spec.InitContainers[0].VolumeMounts, "/init-juice/.config")
	assertHasMask("container main", pod.Spec.Containers[0].VolumeMounts, "/mnt/juice/.config", "/mnt/juice-copy/.config", "/mnt/custom/.config")
	assertHasMask("ephemeralContainer debug", pod.Spec.EphemeralContainers[0].VolumeMounts, "/dbg/.config")

	// Idempotent on second call.
	changedAgain, err := maskJuiceFSConfigMountsWithCatalog(context.Background(), c, c, "modelbest", pod)
	if err != nil || changedAgain {
		t.Fatalf("second maskJuiceFSConfigMounts call = (%v, %v), want (false, nil)", changedAgain, err)
	}

	// Direct subPath: ".config" bypass attempt is rejected.
	bypassPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "bypass", Namespace: "modelbest"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name:         "jfs",
				VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data-jfs"}},
			}},
			Containers: []corev1.Container{{
				Name: "main",
				VolumeMounts: []corev1.VolumeMount{{
					Name:      "jfs",
					MountPath: "/tmp/leaked",
					SubPath:   ".config",
				}},
			}},
		},
	}
	if _, err := maskJuiceFSConfigMountsWithCatalog(context.Background(), c, c, "modelbest", bypassPod); err == nil {
		t.Fatal("expected subPath=.config bypass attempt to be denied")
	}

	// subPathExpr is kubelet-expanded from env at container start, so it cannot
	// be validated statically: any subPathExpr on a JuiceFS volume is rejected.
	exprPod := bypassPod.DeepCopy()
	exprPod.Spec.Containers = []corev1.Container{{
		Name: "main",
		Env:  []corev1.EnvVar{{Name: "SUBDIR", Value: ".config"}},
		VolumeMounts: []corev1.VolumeMount{{
			Name:        "jfs",
			MountPath:   "/tmp/leaked",
			SubPathExpr: "$(SUBDIR)",
			ReadOnly:    true,
		}},
	}}
	if _, err := maskJuiceFSConfigMountsWithCatalog(context.Background(), c, c, "modelbest", exprPod); err == nil {
		t.Fatal("expected subPathExpr on a JuiceFS volume to be denied")
	}
}

func TestIsTrustedCallerWithPrefixes_EmptySliceFailsClosed(t *testing.T) {
	// nil falls back to platform defaults; explicit empty []string{} must fail closed.
	if !isTrustedCallerWithPrefixes("system:serviceaccount:workspace-system:controller", nil) {
		t.Fatal("expected nil prefixes to use defaultTrustedSAPrefixes")
	}
	if isTrustedCallerWithPrefixes("system:serviceaccount:workspace-system:controller", []string{}) {
		t.Fatal("expected explicit empty customPrefixes []string{} to fail closed")
	}
	if isTrustedCallerWithPrefixes("system:serviceaccount:devbox-system:controller", []string{}) {
		t.Fatal("expected devbox-system to fail closed when customPrefixes is []string{}")
	}
	if !isTrustedCallerWithPrefixes("system:node:worker-1", []string{}) {
		t.Fatal("expected kubelet node identity to remain trusted")
	}
}

func TestMaskJuiceFSConfigMounts_EphemeralVolumeProtected(t *testing.T) {
	s := testScheme(t)
	jfsClass := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "fast-jfs"},
		Provisioner: juiceFSProvisioner,
	}
	scName := "fast-jfs"
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(jfsClass).Build()

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "eph-jfs", Namespace: "modelbest"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "jfs-eph",
				VolumeSource: corev1.VolumeSource{
					Ephemeral: &corev1.EphemeralVolumeSource{
						VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{
							Spec: corev1.PersistentVolumeClaimSpec{
								StorageClassName: &scName,
							},
						},
					},
				},
			}},
			Containers: []corev1.Container{{
				Name:         "main",
				VolumeMounts: []corev1.VolumeMount{{Name: "jfs-eph", MountPath: "/data"}},
			}},
		},
	}
	changed, err := maskJuiceFSConfigMountsWithCatalog(context.Background(), c, c, "modelbest", pod)
	if err != nil || !changed {
		t.Fatalf("expected JuiceFS generic ephemeral volume to be masked, got changed=%v err=%v", changed, err)
	}
	var masked bool
	for _, vm := range pod.Spec.Containers[0].VolumeMounts {
		if vm.Name == naming.JuiceFSMaskConfigMapName && vm.MountPath == "/data/.config" && vm.ReadOnly {
			masked = true
		}
	}
	if !masked {
		t.Fatalf("expected /data/.config mask mount on ephemeral JuiceFS volume, got %+v", pod.Spec.Containers[0].VolumeMounts)
	}

	bypass := pod.DeepCopy()
	bypass.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{
		Name:      "jfs-eph",
		MountPath: "/tmp/leaked",
		SubPath:   ".config",
	}}
	if _, err := maskJuiceFSConfigMountsWithCatalog(context.Background(), c, c, "modelbest", bypass); err == nil {
		t.Fatal("expected subPath=.config on ephemeral JuiceFS volume to be denied")
	}
}
