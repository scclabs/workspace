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
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const testJuiceFSMaskConfigMapName = "workspace-jfs-mask"

func testJuiceFSMaskRules() []platform.CSIConfigMaskRule {
	return []platform.CSIConfigMaskRule{{
		Provisioner:        "csi.juicefs.com",
		StorageClassPrefix: "shared-juice",
		ConfigMapName:      testJuiceFSMaskConfigMapName,
		MountSubPath:       ".config",
		MaskFileName:       "empty",
	}}
}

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
			Labels:    map[string]string{naming.LabelManagedBy: "devbox"},
		},
	}
	registrySec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "imgbuild-registry-pull",
			Namespace: "modelbest",
			Labels:    map[string]string{naming.LabelManagedBy: "imgbuild"},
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
				naming.LabelManagedBy:      "devbox",
				naming.LabelSharedResource: valueTrue,
			},
		},
	}
	platformCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: `security:
  protectedManagedBy:
    - devbox
    - imgbuild
    - observability
  reservedSecretNames:
    - imgbuild-registry-pull
    - observability-credentials
    - observability-grafana-login
`,
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(
		ns, ws, platformCM, hostkeySec, registrySec, platformFlagSec, tenantSec,
		sharedSec, sharedPlatformSec, devboxLabeledSharedSec,
	).Build()
	loader := &platformloader.Loader{Reader: c, Namespace: platform.DefaultNamespace}
	m := &PodMutator{Client: c, Decoder: admission.NewDecoder(s), Config: loader}

	runPodWith := func(mut *PodMutator, pod *corev1.Pod, user string) admission.Response {
		raw, _ := json.Marshal(pod)
		return mut.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Namespace: "modelbest",
				UserInfo:  authnv1.UserInfo{Username: user},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}
	runPod := func(pod *corev1.Pod, user string) admission.Response {
		return runPodWith(m, pod, user)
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

	// 2a. Unconfigured kubeport-system is NOT trusted by default -> DENIED.
	if resp := runPod(pVol, "system:serviceaccount:kubeport-system:kp-devbox-controller-manager"); resp.Allowed {
		t.Fatal("expected kubeport-system NOT to be trusted by default without explicit TrustedSAPrefixes")
	}

	// 2b. Explicitly trusted controller mounting jupyter-dev-hostkey -> ALLOWED.
	mTrusted := &PodMutator{
		Client:            c,
		Decoder:           admission.NewDecoder(s),
		Config:            loader,
		TrustedSAPrefixes: BuildTrustedSAPrefixes("workspace-system", "", []string{"system:serviceaccount:kubeport-system:"}),
	}
	if resp := runPodWith(mTrusted, pVol, "system:serviceaccount:kubeport-system:kp-devbox-controller-manager"); !resp.Allowed {
		t.Fatalf("expected explicitly trusted controller mounting hostkey to be allowed, got: %+v", resp.Result)
	}

	// 3. Projected volume referencing imgbuild-registry-pull -> DENIED.
	pProj := basePod()
	pProj.Spec.Volumes = []corev1.Volume{{
		Name: "proj",
		VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{{
					Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "imgbuild-registry-pull"}},
				}},
			},
		},
	}}
	if resp := runPod(pProj, "alice@example.com"); resp.Allowed {
		t.Fatal("expected tenant mounting imgbuild-registry-pull via projected volume to be denied")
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

	// 6. Tenant mounting its own Secret + using imgbuild-registry-pull in imagePullSecrets -> ALLOWED.
	pTenant := basePod()
	pTenant.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "imgbuild-registry-pull"}}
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

	// 10. H-1 TOCTOU: Reserved platform Secret names/patterns must be DENIED even when NotFound!
	for _, reservedName := range []string{
		"imgbuild-registry-pull",
		"observability-credentials",
		"observability-grafana-login",
		"future-box-hostkey",
		"metrics-credentials",
	} {
		pPre := basePod()
		pPre.Spec.Volumes = []corev1.Volume{{
			Name:         "pre",
			VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: reservedName}},
		}}
		if resp := runPod(pPre, "alice@example.com"); resp.Allowed {
			t.Fatalf("expected NotFound reserved platform Secret %q to be denied (H-1 TOCTOU)", reservedName)
		}
	}
}

//nolint:unparam // test helper mirrors maskCSIConfigMountsWithKey signature
func maskCSIConfigMounts(
	ctx context.Context,
	pvcReader, scReader client.Reader,
	namespace string,
	pod *corev1.Pod,
	rules []platform.CSIConfigMaskRule,
	cache *pvcMaskCache,
) (bool, error) {
	return maskCSIConfigMountsWithKey(ctx, pvcReader, scReader, namespace, pod, rules, "", cache)
}

func TestMaskCSIConfigMounts(t *testing.T) {
	s := testScheme(t)
	rules := testJuiceFSMaskRules()
	jfsSCName := "shared-juice"
	customJFSSCName := "custom-jfs"
	nvmeSCName := "block-nvme"

	scCustom := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: customJFSSCName},
		Provisioner: "csi.juicefs.com",
	}
	scNVMe := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: nvmeSCName},
		Provisioner: "rbd.csi.ceph.com",
	}
	pvcJFS := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data-jfs", Namespace: "modelbest"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: &jfsSCName},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	pvcCustomJFS := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "custom-jfs-pvc", Namespace: "modelbest"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: &customJFSSCName},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	pvcNVMe := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data-nvme", Namespace: "modelbest"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: &nvmeSCName},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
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

	// When rules is empty, maskCSIConfigMounts must be an O(1) no-op doing zero API calls.
	emptyPod := pod.DeepCopy()
	if ch, err := maskCSIConfigMounts(context.Background(), nil, nil, "modelbest", emptyPod, nil, nil); err != nil || ch {
		t.Fatalf("empty rules must be a no-op with zero API calls, got (%v, %v)", ch, err)
	}

	var cache pvcMaskCache
	changed, err := maskCSIConfigMounts(context.Background(), c, c, "modelbest", pod, rules, &cache)
	if err != nil {
		t.Fatalf("maskCSIConfigMounts returned unexpected error: %v", err)
	}
	if !changed {
		t.Fatal("expected maskCSIConfigMounts to mutate Pod")
	}

	// Verify projected mask volume was injected with mode 0444.
	var foundVol bool
	for _, v := range pod.Spec.Volumes {
		if v.Name == testJuiceFSMaskConfigMapName {
			if !isValidCSIMaskVolume(&v, rules[0]) || v.Projected.DefaultMode == nil || *v.Projected.DefaultMode != 0444 {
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
			if vm.Name == testJuiceFSMaskConfigMapName && vm.SubPath == "empty" && vm.ReadOnly {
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

	// Idempotent on second call (and hits bound PVC cache!).
	changedAgain, err := maskCSIConfigMounts(context.Background(), c, c, "modelbest", pod, rules, &cache)
	if err != nil || changedAgain {
		t.Fatalf("second maskCSIConfigMounts call = (%v, %v), want (false, nil)", changedAgain, err)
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
	if _, err := maskCSIConfigMounts(context.Background(), c, c, "modelbest", bypassPod, rules, &cache); err == nil {
		t.Fatal("expected subPath=.config bypass attempt to be denied")
	}

	// subPathExpr is kubelet-expanded from env at container start, so any subPathExpr on a CSI-masked volume is rejected.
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
	if _, err := maskCSIConfigMounts(context.Background(), c, c, "modelbest", exprPod, rules, &cache); err == nil {
		t.Fatal("expected subPathExpr on a CSI-masked volume to be denied")
	}

	// H-1: NotFound PVC must fail closed when CSI config masks are configured.
	missingPVCPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "missing-pvc", Namespace: "modelbest"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name:         "future-jfs",
				VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "does-not-exist-yet"}},
			}},
			Containers: []corev1.Container{{
				Name:         "main",
				VolumeMounts: []corev1.VolumeMount{{Name: "future-jfs", MountPath: "/data"}},
			}},
		},
	}
	if _, err := maskCSIConfigMounts(context.Background(), c, c, "modelbest", missingPVCPod, rules, &cache); err == nil {
		t.Fatal("expected NotFound PVC to fail closed when CSIConfigMasks is enabled")
	}
}

func TestIsTrustedCallerWithPrefixes_EmptySliceFailsClosed(t *testing.T) {
	// nil falls back to release-namespace default only (no hardcoded devbox-system / kubeport-system).
	if !isTrustedCallerWithPrefixes("system:serviceaccount:workspace-system:controller", nil) {
		t.Fatal("expected nil prefixes to trust workspace-system")
	}
	if isTrustedCallerWithPrefixes("system:serviceaccount:devbox-system:controller", nil) {
		t.Fatal("expected nil prefixes NOT to hardcode devbox-system")
	}
	if isTrustedCallerWithPrefixes("system:serviceaccount:kubeport-system:controller", nil) {
		t.Fatal("expected nil prefixes NOT to hardcode kubeport-system")
	}
	if isTrustedCallerWithPrefixes("system:serviceaccount:workspace-system:controller", []string{}) {
		t.Fatal("expected explicit empty customPrefixes []string{} to fail closed")
	}
	if isTrustedCallerWithPrefixes("system:serviceaccount:devbox-system:controller", []string{}) {
		t.Fatal("expected devbox-system to fail closed when customPrefixes is []string{}")
	}
	if isTrustedCallerWithPrefixes("system:node:worker-1", []string{}) {
		t.Fatal("expected system:node:* NOT to be unconditionally trusted")
	}
	if isTrustedCallerWithPrefixes("system:node:worker-1", nil) {
		t.Fatal("expected system:node:* NOT to be trusted with default prefixes")
	}
	// Exact SA entry (no trailing ':') matches only that exact username, not prefixes.
	exactOnly := []string{"system:serviceaccount:ops:controller"}
	if !isTrustedCallerWithPrefixes("system:serviceaccount:ops:controller", exactOnly) {
		t.Fatal("expected exact SA entry to match identical username")
	}
	if isTrustedCallerWithPrefixes("system:serviceaccount:ops:controller-evil", exactOnly) {
		t.Fatal("expected exact SA entry NOT to prefix-match longer username")
	}
	// Prefix entry (trailing ':') matches any SA in that namespace.
	prefixOnly := []string{"system:serviceaccount:ops:"}
	if !isTrustedCallerWithPrefixes("system:serviceaccount:ops:any-sa", prefixOnly) {
		t.Fatal("expected trailing-colon prefix entry to match SA in namespace")
	}
	// Even with Integrations.DevBox enabled, devbox-system is NOT globally trusted
	// (preventing confused-deputy Pod/Secret/HTTPRoute bypasses); it only gets surgical
	// per-DevBox allowances when explicitly verified as an allowed controller.
	devBoxCfg := &platform.Config{Integrations: platform.IntegrationsConfig{DevBox: true}}
	if isTrustedCallerForConfig("system:serviceaccount:devbox-system:controller", nil, devBoxCfg, nil) {
		t.Fatal("devbox-system must NOT be globally trusted even when Integrations.DevBox=true")
	}
	if isTrustedCallerForConfig("system:serviceaccount:devbox-system:controller", []string{}, devBoxCfg, nil) {
		t.Fatal("expected explicit empty customPrefixes []string{} to fail closed")
	}
	if isTrustedCallerForConfig("system:serviceaccount:devbox-system:controller", nil, devBoxCfg, map[string]bool{"devbox": true}) {
		t.Fatal("devbox-system must NOT be globally trusted even when EnabledIntegrations[devbox]=true")
	}
	if !isAllowedControllerCaller("system:serviceaccount:devbox-system:controller", "team-a", nil, devBoxCfg) {
		t.Fatal("expected devbox-system to be an allowed controller namespace when Integrations.DevBox=true")
	}
}

func TestMaskCSIConfigMounts_EphemeralAndDefaultStorageClass(t *testing.T) {
	s := testScheme(t)
	rules := testJuiceFSMaskRules()
	defaultJFSClass := &storagev1.StorageClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "cluster-default-jfs",
			Annotations: map[string]string{annDefaultSC: "true"},
		},
		Provisioner: "csi.juicefs.com",
	}
	pvcNoSC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-default-sc", Namespace: "modelbest"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: nil},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(defaultJFSClass, pvcNoSC).Build()

	// Ephemeral volume with StorageClassName == nil resolves cluster default StorageClass.
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "eph-jfs", Namespace: "modelbest"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{
					Name: "jfs-eph",
					VolumeSource: corev1.VolumeSource{
						Ephemeral: &corev1.EphemeralVolumeSource{
							VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{
								Spec: corev1.PersistentVolumeClaimSpec{StorageClassName: nil},
							},
						},
					},
				},
				{
					Name:         "jfs-def",
					VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc-default-sc"}},
				},
			},
			Containers: []corev1.Container{{
				Name: "main",
				VolumeMounts: []corev1.VolumeMount{
					{Name: "jfs-eph", MountPath: "/data"},
					{Name: "jfs-def", MountPath: "/pvc"},
				},
			}},
		},
	}
	changed, err := maskCSIConfigMounts(context.Background(), c, c, "modelbest", pod, rules, nil)
	if err != nil || !changed {
		t.Fatalf("expected default-SC ephemeral & PVC volumes to be masked, got changed=%v err=%v", changed, err)
	}
	gotPaths := map[string]bool{}
	for _, vm := range pod.Spec.Containers[0].VolumeMounts {
		if vm.Name == testJuiceFSMaskConfigMapName && vm.ReadOnly {
			gotPaths[vm.MountPath] = true
		}
	}
	if !gotPaths["/data/.config"] || !gotPaths["/pvc/.config"] {
		t.Fatalf("expected /data/.config and /pvc/.config mask mounts, got %+v", pod.Spec.Containers[0].VolumeMounts)
	}

	bypass := pod.DeepCopy()
	bypass.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{
		Name:      "jfs-eph",
		MountPath: "/tmp/leaked",
		SubPath:   ".config",
	}}
	if _, err := maskCSIConfigMounts(context.Background(), c, c, "modelbest", bypass, rules, nil); err == nil {
		t.Fatal("expected subPath=.config on ephemeral default-SC CSI volume to be denied")
	}
}

func TestPVCMaskCacheTTLAndLRU(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	cache := pvcMaskCache{
		maxEntries: cacheShardCount * 2, // 2 per shard
		now:        func() time.Time { return now },
	}
	negKey := pvcMaskCacheKey{namespace: "ns", claimName: "neg-pvc", rulesKey: "r1"}
	posKey := pvcMaskCacheKey{namespace: "ns", claimName: "pos-pvc", rulesKey: "r1"}
	cache.set(negKey, pvcMaskCacheEntry{matched: false})
	cache.set(posKey, pvcMaskCacheEntry{matched: true})

	if _, ok := cache.get(negKey); !ok {
		t.Fatal("expected negative entry to hit immediately")
	}
	if _, ok := cache.get(posKey); !ok {
		t.Fatal("expected positive entry to hit immediately")
	}

	// After 6s (> 5s negative TTL, < 60s positive TTL), negative entry expires (S3), positive remains.
	now = now.Add(6 * time.Second)
	if _, ok := cache.get(negKey); ok {
		t.Fatal("expected negative entry to expire after short TTL (5s)")
	}
	if _, ok := cache.get(posKey); !ok {
		t.Fatal("expected positive entry to remain cached at 6s")
	}

	// After 61s, positive entry also expires.
	now = now.Add(56 * time.Second)
	if _, ok := cache.get(posKey); ok {
		t.Fatal("expected positive entry to expire after 60s TTL")
	}
}

func TestForbiddenNVIDIAEnvFromPrefixSplitBypass(t *testing.T) {
	for _, prefix := range []string{"N", "NV", "NVI", "NVIDIA_", "NVIDIA_VISIBLE_", "NVIDIA_MOUNT_", "NVIDIA_CUSTOM"} {
		if !isForbiddenAcceleratorEnvPrefix(prefix, nil) {
			t.Errorf("expected envFrom prefix %q to be forbidden", prefix)
		}
	}
	for _, okPrefix := range []string{"", "APP_", "MY_NVIDIA_"} {
		if isForbiddenAcceleratorEnvPrefix(okPrefix, nil) {
			t.Errorf("expected envFrom prefix %q to be allowed", okPrefix)
		}
	}

	s := testScheme(t)
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "sneaky-cm", Namespace: "team-a"},
		Data:       map[string]string{"VIDIA_VISIBLE_DEVICES": "all"},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(cm).Build()
	ps := &corev1.PodSpec{
		Containers: []corev1.Container{{
			Name: "app",
			EnvFrom: []corev1.EnvFromSource{{
				Prefix: "N",
				ConfigMapRef: &corev1.ConfigMapEnvSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: "sneaky-cm"},
				},
			}},
		}},
	}
	if err := validatePodSecretAndEnvRefs(context.Background(), nil, c, c, "team-a", ps, nil); err == nil {
		t.Fatal("expected envFrom prefix \"N\" + ConfigMap key VIDIA_VISIBLE_DEVICES to be blocked")
	}
}
