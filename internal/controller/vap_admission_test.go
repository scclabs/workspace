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

package controller

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func clientAsUser(username string) client.Client {
	return clientAsUserWithGroups(username, []string{"system:masters"})
}

func clientAsUserWithGroups(username string, groups []string) client.Client {
	impersonatedCfg := rest.CopyConfig(cfg)
	impersonatedCfg.Impersonate = rest.ImpersonationConfig{
		UserName: username,
		Groups:   groups,
	}
	c, err := client.New(impersonatedCfg, client.Options{Scheme: scheme.Scheme})
	Expect(err).NotTo(HaveOccurred())
	return c
}

func renderChartVAPs(extraArgs ...string) []*unstructured.Unstructured {
	return renderChartVAPsForRelease("vaptest", extraArgs...)
}

func renderChartVAPsForRelease(releaseName string, extraArgs ...string) []*unstructured.Unstructured {
	if _, err := exec.LookPath("helm"); err != nil {
		Skip("helm binary not found in PATH")
	}
	chartDir := filepath.Join("..", "..", "charts", "workspace")
	args := append([]string{"template", releaseName, chartDir, "--namespace", "workspace-system"}, extraArgs...)
	out, err := exec.Command("helm", args...).CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "helm template failed: %s", string(out))

	dec := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(out), 4096)
	var vaps []*unstructured.Unstructured
	for {
		var m map[string]any
		err := dec.Decode(&m)
		if errors.Is(err, io.EOF) {
			break
		}
		Expect(err).NotTo(HaveOccurred())
		if len(m) == 0 {
			continue
		}
		u := &unstructured.Unstructured{Object: m}
		switch u.GetKind() {
		case "ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding":
			vaps = append(vaps, u)
		}
	}
	return vaps
}

// tenantHardened Pods carry the tenant baseline explicitly: drop NET_RAW (or ALL) plus a
// RuntimeDefault seccompProfile on every container and initContainer, mirroring what the
// mutating webhook applies in a real cluster. The chart rendered by this suite runs without
// the webhook, so Pods that tenant-policy must admit cannot rely on mutation. Fixtures that
// are expected to be rejected keep their raw, unhardened shape.
func tenantHardenedPod(pod *corev1.Pod) *corev1.Pod {
	hardened := pod.DeepCopy()
	apply := func(sc *corev1.SecurityContext) *corev1.SecurityContext {
		if sc == nil {
			sc = &corev1.SecurityContext{}
		}
		if sc.Capabilities == nil {
			sc.Capabilities = &corev1.Capabilities{}
		}
		if !slices.Contains(sc.Capabilities.Drop, corev1.Capability("NET_RAW")) &&
			!slices.Contains(sc.Capabilities.Drop, corev1.Capability("ALL")) {
			sc.Capabilities.Drop = append(sc.Capabilities.Drop, corev1.Capability("NET_RAW"))
		}
		if sc.SeccompProfile == nil &&
			(hardened.Spec.SecurityContext == nil || hardened.Spec.SecurityContext.SeccompProfile == nil) {
			sc.SeccompProfile = &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}
		}
		return sc
	}
	for i := range hardened.Spec.Containers {
		hardened.Spec.Containers[i].SecurityContext = apply(hardened.Spec.Containers[i].SecurityContext)
	}
	for i := range hardened.Spec.InitContainers {
		hardened.Spec.InitContainers[i].SecurityContext = apply(hardened.Spec.InitContainers[i].SecurityContext)
	}
	return hardened
}

func minimalKueueWorkloadCRD() *unstructured.Unstructured {
	return &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "apiextensions.k8s.io/v1",
			"kind":       "CustomResourceDefinition",
			"metadata": map[string]any{
				"name": "workloads.kueue.x-k8s.io",
			},
			"spec": map[string]any{
				"group": "kueue.x-k8s.io",
				"names": map[string]any{
					"kind":     "Workload",
					"listKind": "WorkloadList",
					"plural":   "workloads",
					"singular": "workload",
				},
				"scope": "Namespaced",
				"versions": []any{
					map[string]any{
						"name":    "v1beta2",
						"served":  true,
						"storage": true,
						"schema": map[string]any{
							"openAPIV3Schema": map[string]any{
								"type":                                 "object",
								"x-kubernetes-preserve-unknown-fields": true,
							},
						},
					},
				},
			},
		},
	}
}

func minimalHTTPRouteCRD() *unstructured.Unstructured {
	return &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "apiextensions.k8s.io/v1",
			"kind":       "CustomResourceDefinition",
			"metadata": map[string]any{
				"name": "httproutes.gateway.networking.k8s.io",
				"annotations": map[string]any{
					"api-approved.kubernetes.io": "https://github.com/kubernetes-sigs/gateway-api/pull/3328",
				},
			},
			"spec": map[string]any{
				"group": "gateway.networking.k8s.io",
				"names": map[string]any{
					"kind":     "HTTPRoute",
					"listKind": "HTTPRouteList",
					"plural":   "httproutes",
					"singular": "httproute",
				},
				"scope": "Namespaced",
				"versions": []any{
					map[string]any{
						"name":    "v1",
						"served":  true,
						"storage": true,
						"schema": map[string]any{
							"openAPIV3Schema": map[string]any{
								"type":                                 "object",
								"x-kubernetes-preserve-unknown-fields": true,
							},
						},
					},
				},
			},
		},
	}
}

var _ = Describe("Chart ValidatingAdmissionPolicies & PSA Baseline", Ordered, func() {
	const testWS = "vap-sec-ws"

	var (
		createdObjs  []*unstructured.Unstructured
		workloadCRD  *unstructured.Unstructured
		httpRouteCRD *unstructured.Unstructured
		tenantCli    client.Client
		platformCli  client.Client
		devboxCli    client.Client
		kueueCli     client.Client
		gcCli        client.Client
	)

	BeforeAll(func() {
		vaps := renderChartVAPs(
			"--set", "integrations.devbox.enabled=true",
			"--set", "integrations.overlayNRI.enabled=true",
			"--set", "integrations.gatewayAPI.enabled=true",
			"--set", "platform.config.gateway.name=shared",
			"--set", "platform.config.gateway.namespace=gateway-system",
			"--set", "platform.config.ingress.domain=apps.example.com",
			"--set", "admissionPolicy.legacyWorkspaceLabelBinding=true",
			"--set", "platform.config.security.protectedMetadataPrefixes={gateway.scclabs.dev/}",
		)
		Expect(vaps).NotTo(BeEmpty())

		// Install minimal Kueue Workload and HTTPRoute CRDs so kueue-workload-policy
		// and httproute-policy execute live.
		workloadCRD = minimalKueueWorkloadCRD()
		httpRouteCRD = minimalHTTPRouteCRD()
		for _, crd := range []*unstructured.Unstructured{workloadCRD, httpRouteCRD} {
			Eventually(func() error {
				err := k8sClient.Create(ctx, crd.DeepCopy())
				if apierrors.IsAlreadyExists(err) {
					cur := &unstructured.Unstructured{}
					cur.SetGroupVersionKind(crd.GroupVersionKind())
					if getErr := k8sClient.Get(ctx, types.NamespacedName{Name: crd.GetName()}, cur); getErr == nil && cur.GetDeletionTimestamp().IsZero() {
						return nil
					}
				}
				return err
			}, 15*time.Second, 200*time.Millisecond).Should(Succeed())
		}
		DeferCleanup(func() {
			for _, crd := range []*unstructured.Unstructured{httpRouteCRD, workloadCRD} {
				if crd != nil {
					_ = client.IgnoreNotFound(k8sClient.Delete(ctx, crd))
				}
			}
			Eventually(func() bool {
				served, err := OptionalAPIDiscovery(cfg)
				if err != nil {
					return false
				}
				return !served(schema.GroupVersionKind{Group: "kueue.x-k8s.io", Version: "v1beta2", Kind: "Workload"}) &&
					!served(schema.GroupVersionKind{Group: "gateway.networking.k8s.io", Version: "v1", Kind: "HTTPRoute"})
			}, 15*time.Second, 100*time.Millisecond).Should(BeTrue())
		})

		// Wait until API server serves kueue.x-k8s.io/v1beta2 and gateway.networking.k8s.io/v1.
		Eventually(func() error {
			list := &unstructured.UnstructuredList{}
			list.SetGroupVersionKind(schema.GroupVersionKind{Group: "kueue.x-k8s.io", Version: "v1beta2", Kind: "WorkloadList"})
			if err := k8sClient.List(ctx, list); err != nil {
				return err
			}
			rtList := &unstructured.UnstructuredList{}
			rtList.SetGroupVersionKind(schema.GroupVersionKind{Group: "gateway.networking.k8s.io", Version: "v1", Kind: "HTTPRouteList"})
			return k8sClient.List(ctx, rtList)
		}, 10*time.Second, 200*time.Millisecond).Should(Succeed())

		// Apply Policies first, then Bindings.
		for _, kind := range []string{"ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"} {
			for _, u := range vaps {
				if u.GetKind() != kind {
					continue
				}
				obj := u.DeepCopy()
				Expect(k8sClient.Create(ctx, obj)).To(Succeed(), "create %s/%s", obj.GetKind(), obj.GetName())
				createdObjs = append(createdObjs, obj)
			}
		}
		DeferCleanup(func() {
			for _, obj := range slices.Backward(createdObjs) {
				_ = client.IgnoreNotFound(k8sClient.Delete(ctx, obj))
			}
		})

		// Reconcile a real Strict Workspace and verify its namespace gets PSA baseline labels.
		ws := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: testWS},
			Spec: v1.WorkspaceSpec{
				Compute: &v1.WorkspaceComputeSpec{
					InstanceTypePolicy: v1.InstanceTypePolicyStrict,
				},
			},
		}
		Expect(k8sClient.Create(ctx, ws)).To(Succeed())
		DeferCleanup(func() {
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, ws))
		})
		Eventually(func(g Gomega) {
			ns := &corev1.Namespace{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: testWS}, ns)).To(Succeed())
			g.Expect(ns.Labels["pod-security.kubernetes.io/enforce"]).To(Equal(platform.PodSecurityBaseline))
			g.Expect(ns.Labels["pod-security.kubernetes.io/audit"]).To(Equal(platform.PodSecurityBaseline))
			g.Expect(ns.Labels["pod-security.kubernetes.io/warn"]).To(Equal(platform.PodSecurityBaseline))
		}, 15*time.Second, 200*time.Millisecond).Should(Succeed())

		tenantCli = clientAsUser("system:serviceaccount:workspace-accounts:wsa-vap-alice")
		platformCli = clientAsUser("system:serviceaccount:workspace-system:vaptest-workspace-controller-manager")
		devboxCli = clientAsUser("system:serviceaccount:devbox-system:controller")
		kueueCli = clientAsUser("system:serviceaccount:kueue-system:controller")
		gcCli = clientAsUser("system:serviceaccount:kube-system:generic-garbage-collector")

		// Wait until the API server's VAP informer activates this release's policies (not stale ones).
		Eventually(func() bool {
			probe := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name: "vap-warmup-probe", Namespace: testWS,
					Labels: map[string]string{naming.LabelManagedBy: "devbox"},
				},
			}
			err := tenantCli.Create(ctx, probe, client.DryRunAll)
			if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), "vaptest-workspace-secret-policy") {
				return false
			}
			wlProbe := &unstructured.Unstructured{
				Object: map[string]any{
					"apiVersion": "kueue.x-k8s.io/v1beta2",
					"kind":       "Workload",
					"metadata":   map[string]any{"name": "vap-wl-warmup-probe", "namespace": testWS},
					"spec":       map[string]any{"podSets": []any{}},
				},
			}
			wlErr := kueueCli.Create(ctx, wlProbe, client.DryRunAll)
			return apierrors.IsInvalid(wlErr) && strings.Contains(wlErr.Error(), "vaptest-workspace-kueue-workload-policy")
		}, 15*time.Second, 200*time.Millisecond).Should(BeTrue())

		// CEL type checking must not warn: a field the checker cannot resolve
		// means the rule may not evaluate the way it reads.
		Eventually(func(g Gomega) {
			for _, obj := range createdObjs {
				if obj.GetKind() != "ValidatingAdmissionPolicy" {
					continue
				}
				policy := &unstructured.Unstructured{}
				policy.SetGroupVersionKind(obj.GroupVersionKind())
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), policy)).To(Succeed())
				warns, _, _ := unstructured.NestedSlice(policy.Object, "status", "typeChecking", "expressionWarnings")
				g.Expect(warns).To(BeEmpty(), "policy %s has CEL type warnings", obj.GetName())
			}
		}, 15*time.Second, 200*time.Millisecond).Should(Succeed())
	})

	It("enforces PSA baseline and rejects IPC_LOCK while allowing latest unprivileged DevBox Pods", func() {
		// Latest overlay-nri DevBox Pod (RuntimeDefault, safe ping_group_range sysctl, 9 baseline caps,
		// own demo-rootdisk/demo-docker/demo-hostkey volumes) passes PSA baseline and Pod-level VAPs
		// WITHOUT devbox-system being in trustedServiceAccountPrefixes.
		devboxPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "devbox-baseline-ok", Namespace: testWS,
				Labels: map[string]string{
					naming.LabelManagedBy:       "devbox",
					"devbox.scclabs.dev/devbox": "demo",
					"kueue.x-k8s.io/queue-name": "ondemand",
					"kueue.x-k8s.io/managed":    "true",
					naming.LabelInstanceType:    "cpu-4c16g",
				},
				Annotations: map[string]string{
					"overlay.nri.scclabs.dev/mount.devbox":            "/mnt/.devbox-rootdisk",
					"overlay.nri.scclabs.dev/shm-size-percent.devbox": "50",
					"devbox.scclabs.dev/spec-hash":                    "abc123",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "devbox.scclabs.dev/v1alpha1",
					Kind:       "DevBox",
					Name:       "demo",
					UID:        types.UID("uid-devbox-demo"),
					Controller: new(true),
				}},
			},
			Spec: corev1.PodSpec{
				SchedulingGates: []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/admission"}},
				SecurityContext: &corev1.PodSecurityContext{
					SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
					Sysctls:        []corev1.Sysctl{{Name: "net.ipv4.ping_group_range", Value: "0 2147483647"}},
				},
				Containers: []corev1.Container{{
					Name:  "devbox",
					Image: "ubuntu:24.04",
					SecurityContext: &corev1.SecurityContext{
						RunAsUser:                new(int64(0)),
						AllowPrivilegeEscalation: new(false),
						Capabilities: &corev1.Capabilities{
							Drop: []corev1.Capability{"ALL"},
							Add: []corev1.Capability{
								"CHOWN", "DAC_OVERRIDE", "FOWNER", "FSETID", "KILL",
								"NET_BIND_SERVICE", "SETGID", "SETUID", "SYS_CHROOT",
							},
						},
					},
				}},
				Volumes: []corev1.Volume{
					{Name: "rootdisk", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "demo-rootdisk"}}},
					{Name: "docker", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "demo-docker"}}},
					{Name: "ssh-hostkey", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "demo-hostkey"}}},
				},
			},
		}
		Expect(devboxCli.Create(ctx, devboxPod)).To(Succeed())

		// Tenant UPDATE tampering with overlay.nri.* or devbox.scclabs.dev/* on the DevBox Pod is rejected.
		tamperNRI := devboxPod.DeepCopy()
		tamperNRI.Annotations["overlay.nri.scclabs.dev/reset.devbox"] = "true"
		Expect(tenantCli.Update(ctx, tamperNRI)).To(Satisfy(apierrors.IsForbidden))

		tamperDevBox := devboxPod.DeepCopy()
		tamperDevBox.Annotations["devbox.scclabs.dev/spec-hash"] = "forged"
		Expect(tenantCli.Update(ctx, tamperDevBox)).To(Satisfy(apierrors.IsForbidden))

		tamperDevBoxLabel := devboxPod.DeepCopy()
		tamperDevBoxLabel.Labels["devbox.scclabs.dev/devbox"] = "other"
		Expect(tenantCli.Update(ctx, tamperDevBoxLabel)).To(Satisfy(apierrors.IsForbidden))

		// Even devbox-system CANNOT mount a webhook cert Secret or another DevBox's -hostkey/-rootdisk.
		badDevBoxCertPod := devboxPod.DeepCopy()
		badDevBoxCertPod.Name = "devbox-forged-cert"
		badDevBoxCertPod.ResourceVersion = ""
		badDevBoxCertPod.UID = ""
		badDevBoxCertPod.Spec.Volumes = []corev1.Volume{{
			Name: "steal",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{SecretName: "devbox-webhook-server-cert"},
			},
		}}
		Expect(devboxCli.Create(ctx, badDevBoxCertPod)).To(Satisfy(apierrors.IsForbidden))

		// C-01: Protected DevBox Pods reject ALL tenant ephemeral container attachments
		// (even clean ones dropping NET_RAW) and in-place container image mutations.
		devboxSecPod := devboxPod.DeepCopy()
		devboxSecPod.Name = "devbox-eph-secret-ok"
		devboxSecPod.ResourceVersion = ""
		devboxSecPod.UID = ""
		Expect(devboxCli.Create(ctx, devboxSecPod)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, devboxSecPod)) })

		ephBad := devboxSecPod.DeepCopy()
		ephBad.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
			EphemeralContainerCommon: corev1.EphemeralContainerCommon{
				Name:         "dbg-leak",
				Image:        "ubuntu:24.04",
				VolumeMounts: []corev1.VolumeMount{{Name: "ssh-hostkey", MountPath: "/tmp/leak"}},
			},
		}}
		Expect(tenantCli.SubResource("ephemeralcontainers").Update(ctx, ephBad)).To(Satisfy(apierrors.IsForbidden))

		ephDevBoxDenied := devboxSecPod.DeepCopy()
		ephDevBoxDenied.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
			EphemeralContainerCommon: corev1.EphemeralContainerCommon{
				Name:  "dbg-clean",
				Image: "ubuntu:24.04",
				SecurityContext: &corev1.SecurityContext{
					Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"NET_RAW"}},
				},
			},
		}}
		Expect(tenantCli.SubResource("ephemeralcontainers").Update(ctx, ephDevBoxDenied)).To(Satisfy(apierrors.IsForbidden))

		hijackDevBoxImg := devboxSecPod.DeepCopy()
		hijackDevBoxImg.Spec.Containers[0].Image = "ubuntu:22.04"
		Expect(tenantCli.Update(ctx, hijackDevBoxImg)).To(Satisfy(apierrors.IsForbidden))

		// Contrast: an ordinary non-protected tenant Pod may still attach a clean ephemeral container.
		normalPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "tenant-eph-ok", Namespace: testWS,
				Labels: map[string]string{
					"kueue.x-k8s.io/queue-name": "ondemand",
					"kueue.x-k8s.io/managed":    "true",
					naming.LabelInstanceType:    "cpu-4c16g",
				},
			},
			Spec: corev1.PodSpec{
				SchedulingGates: []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/topology"}},
				SecurityContext: &corev1.PodSecurityContext{
					SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
				},
				Containers: []corev1.Container{{
					Name:  "app",
					Image: "ubuntu:24.04",
					SecurityContext: &corev1.SecurityContext{
						AllowPrivilegeEscalation: new(false),
						Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"NET_RAW"}},
					},
				}},
			},
		}
		Expect(tenantCli.Create(ctx, normalPod)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, normalPod)) })
		ephOK := normalPod.DeepCopy()
		ephOK.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
			EphemeralContainerCommon: corev1.EphemeralContainerCommon{
				Name:  "dbg-clean",
				Image: "ubuntu:24.04",
				SecurityContext: &corev1.SecurityContext{
					Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"NET_RAW"}},
				},
			},
		}}
		Expect(tenantCli.SubResource("ephemeralcontainers").Update(ctx, ephOK)).To(Succeed())

		// Tenant creating a Pod with overlay.nri.scclabs.dev/* is rejected.
		spoofNRIPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "spoof-nri", Namespace: testWS,
				Labels: map[string]string{
					"kueue.x-k8s.io/queue-name": "ondemand",
					"kueue.x-k8s.io/managed":    "true",
					naming.LabelInstanceType:    "cpu-4c16g",
				},
				Annotations: map[string]string{
					"overlay.nri.scclabs.dev/mount.app": "/mnt/pvc",
				},
			},
			Spec: corev1.PodSpec{
				SchedulingGates: []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/topology"}},
				Containers:      []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
			},
		}
		Expect(tenantCli.Create(ctx, spoofNRIPod)).To(Satisfy(apierrors.IsForbidden))

		// Tenant creating a Pod with docker.nri.scclabs.dev/* or resview.nri.scclabs.dev/* is rejected.
		for idx, annKey := range []string{"docker.nri.scclabs.dev/enabled", "resview.nri.scclabs.dev/enabled"} {
			badPod := spoofNRIPod.DeepCopy()
			badPod.Name = fmt.Sprintf("spoof-devbox-nri-%d", idx)
			badPod.Annotations = map[string]string{annKey: "true"}
			Expect(tenantCli.Create(ctx, badPod)).To(Satisfy(apierrors.IsForbidden))
		}

		// httproute-policy exempts trusted devbox-system controller routes (without system:masters)
		// while constraining non-admin tenant routes to <label>.<namespace>.<domain>.
		routeRole := &rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: "vap-test-route-editor", Namespace: testWS},
			Rules: []rbacv1.PolicyRule{{
				APIGroups: []string{"gateway.networking.k8s.io"},
				Resources: []string{"httproutes"},
				Verbs:     []string{"get", "list", "create", "update", "patch", "delete"},
			}},
		}
		routeBinding := &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "vap-test-route-editor", Namespace: testWS},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: routeRole.Name},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: "vap-test-route-editors"}},
		}
		Expect(k8sClient.Create(ctx, routeRole)).To(Succeed())
		Expect(k8sClient.Create(ctx, routeBinding)).To(Succeed())
		DeferCleanup(func() {
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, routeBinding))
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, routeRole))
		})
		routeTenantCli := clientAsUserWithGroups("system:serviceaccount:workspace-accounts:wsa-vap-alice", []string{"vap-test-route-editors"})
		routeDevBoxCli := clientAsUserWithGroups("system:serviceaccount:devbox-system:controller", []string{"vap-test-route-editors"})

		devboxRoute := &unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": "gateway.networking.k8s.io/v1",
				"kind":       "HTTPRoute",
				"metadata": map[string]any{
					"name":      "devbox-gpu-jupyter",
					"namespace": testWS,
				},
				"spec": map[string]any{
					"hostnames": []any{"jupyter-devbox-gpu-" + testWS + "-608a9879.apps.example.com"},
					"parentRefs": []any{map[string]any{
						"name":        "shared",
						"namespace":   "gateway-system",
						"sectionName": "https",
					}},
				},
			},
		}
		Expect(routeTenantCli.Create(ctx, devboxRoute.DeepCopy())).To(Satisfy(apierrors.IsForbidden))
		Expect(routeDevBoxCli.Create(ctx, devboxRoute.DeepCopy())).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, devboxRoute)) })

		// Even devbox-system cannot reference reserved Secrets in auth.scclabs.dev/secret or hijack another namespace's hostname.
		badAuthRoute := devboxRoute.DeepCopy()
		badAuthRoute.SetName("devbox-bad-auth-secret")
		badAuthRoute.SetAnnotations(map[string]string{"auth.scclabs.dev/secret": "observability-credentials"})
		Expect(routeDevBoxCli.Create(ctx, badAuthRoute)).To(Satisfy(apierrors.IsForbidden))

		badHostkeyAuthRoute := devboxRoute.DeepCopy()
		badHostkeyAuthRoute.SetName("devbox-bad-hostkey-auth")
		badHostkeyAuthRoute.SetAnnotations(map[string]string{"auth.scclabs.dev/secret": "demo-hostkey"})
		Expect(routeDevBoxCli.Create(ctx, badHostkeyAuthRoute)).To(Satisfy(apierrors.IsForbidden))

		badCrossNSRoute := devboxRoute.DeepCopy()
		badCrossNSRoute.SetName("devbox-cross-ns-host")
		_ = unstructured.SetNestedSlice(badCrossNSRoute.Object, []any{"jupyter-box-other-ns-deadbeef.apps.example.com"}, "spec", "hostnames")
		Expect(routeDevBoxCli.Create(ctx, badCrossNSRoute)).To(Satisfy(apierrors.IsForbidden))

		okAuthRoute := devboxRoute.DeepCopy()
		okAuthRoute.SetName("devbox-ok-auth-secret")
		okAuthRoute.SetAnnotations(map[string]string{"auth.scclabs.dev/secret": "devbox-gpu-port-8080-auth"})
		Expect(routeDevBoxCli.Create(ctx, okAuthRoute)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, okAuthRoute)) })

		tenantValidRoute := devboxRoute.DeepCopy()
		tenantValidRoute.SetName("tenant-valid-route")
		_ = unstructured.SetNestedSlice(tenantValidRoute.Object, []any{"app." + testWS + ".apps.example.com"}, "spec", "hostnames")
		Expect(routeTenantCli.Create(ctx, tenantValidRoute)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, tenantValidRoute)) })

		// Tenant creating a Pod with IPC_LOCK is rejected.
		ipcPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "ipc-lock-pod", Namespace: testWS,
				Labels: map[string]string{
					"kueue.x-k8s.io/queue-name": "ondemand",
					"kueue.x-k8s.io/managed":    "true",
					naming.LabelInstanceType:    "cpu-4c16g",
				},
			},
			Spec: corev1.PodSpec{
				SchedulingGates: []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/topology"}},
				Containers: []corev1.Container{{
					Name:  "app",
					Image: "ubuntu:24.04",
					SecurityContext: &corev1.SecurityContext{
						Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"IPC_LOCK"}},
					},
				}},
			},
		}
		Expect(tenantCli.Create(ctx, ipcPod)).To(Satisfy(apierrors.IsForbidden))

		// Tenant creating a Deployment with overlay.nri.scclabs.dev/* in PodTemplate is rejected.
		nriDeploy := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "nri-deploy", Namespace: testWS},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "nri"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels:      map[string]string{"app": "nri"},
						Annotations: map[string]string{"overlay.nri.scclabs.dev/mount.app": "/mnt/pvc"},
					},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
					},
				},
			},
		}
		Expect(tenantCli.Create(ctx, nriDeploy)).To(Satisfy(apierrors.IsForbidden))

		// A platform-created Deployment carrying overlay.nri.scclabs.dev/* stays updatable by
		// non-trusted controllers as long as the keys are unchanged; changing them is rejected.
		Expect(platformCli.Create(ctx, nriDeploy)).To(Succeed())
		scaled := &appsv1.Deployment{}
		Expect(kueueCli.Get(ctx, client.ObjectKeyFromObject(nriDeploy), scaled)).To(Succeed())
		scaled.Spec.Replicas = ptr.To[int32](0)
		Expect(kueueCli.Update(ctx, scaled)).To(Succeed())
		tampered := &appsv1.Deployment{}
		Expect(tenantCli.Get(ctx, client.ObjectKeyFromObject(nriDeploy), tampered)).To(Succeed())
		tampered.Spec.Template.Annotations["overlay.nri.scclabs.dev/mount.app"] = "/etc"
		Expect(tenantCli.Update(ctx, tampered)).To(Satisfy(apierrors.IsForbidden))

		// Platform-created helper Job (e.g. DevBoxCommit build) can be unsuspended by Kueue,
		// while tenants still cannot create helper-labelled Jobs.
		helperJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name: "commit-build", Namespace: testWS,
				Labels: map[string]string{
					"devbox.scclabs.dev/workload-role": "helper",
					"kueue.x-k8s.io/queue-name":        "ondemand",
				},
			},
			Spec: batchv1.JobSpec{
				Suspend: new(true),
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"devbox.scclabs.dev/workload-role": "helper"}},
					Spec: corev1.PodSpec{
						RestartPolicy: corev1.RestartPolicyNever,
						Containers:    []corev1.Container{{Name: "build", Image: "ubuntu:24.04"}},
					},
				},
			},
		}
		Expect(tenantCli.Create(ctx, helperJob.DeepCopy())).To(Satisfy(apierrors.IsForbidden))
		Expect(devboxCli.Create(ctx, helperJob)).To(Succeed())

		// Tenants cannot mutate helper Job scheduling or spec at all (tested while suspended so
		// ValidateJobUpdate passes and job-helper-policy enforces Forbidden).
		tenantTamper := &batchv1.Job{}
		Expect(tenantCli.Get(ctx, client.ObjectKeyFromObject(helperJob), tenantTamper)).To(Succeed())
		tenantTamper.Spec.Template.Spec.NodeSelector = map[string]string{"workspace.scclabs.dev/pool": "other"}
		Expect(tenantCli.Update(ctx, tenantTamper)).To(Satisfy(apierrors.IsForbidden))

		unsuspend := &batchv1.Job{}
		Expect(kueueCli.Get(ctx, client.ObjectKeyFromObject(helperJob), unsuspend)).To(Succeed())
		unsuspend.Spec.Suspend = new(false)
		unsuspend.Spec.Template.Spec.NodeSelector = map[string]string{"workspace.scclabs.dev/pool": "cpu-ondemand"}
		unsuspend.Spec.Template.Spec.Tolerations = []corev1.Toleration{{
			Key:      "workspace.scclabs.dev/pool",
			Operator: corev1.TolerationOpEqual,
			Value:    "cpu-ondemand",
			Effect:   corev1.TaintEffectNoSchedule,
		}}
		Expect(kueueCli.Update(ctx, unsuspend)).To(Succeed())

		// Even Kueue cannot mutate containers/volumes on a protected helper workload
		// (tested via a protected helper Deployment whose containers are mutable in ValidateDeploymentUpdate).
		helperDeploy := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "commit-helper-deploy",
				Namespace: testWS,
				Labels:    map[string]string{"devbox.scclabs.dev/workload-role": "helper"},
			},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "commit-helper"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
						"app":                              "commit-helper",
						"devbox.scclabs.dev/workload-role": "helper",
					}},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "build", Image: "ubuntu:24.04"}},
					},
				},
			},
		}
		Expect(platformCli.Create(ctx, helperDeploy)).To(Succeed())
		kueueTamper := &appsv1.Deployment{}
		Expect(kueueCli.Get(ctx, client.ObjectKeyFromObject(helperDeploy), kueueTamper)).To(Succeed())
		kueueTamper.Spec.Template.Spec.Containers[0].Image = "evil:latest"
		Expect(kueueCli.Update(ctx, kueueTamper)).To(Satisfy(apierrors.IsForbidden))

		// Helper Pod spawned by job-controller mounting reserved commit/pull Secrets
		// can be ungated by Kueue TAS while tenants cannot create or tamper with it.
		jobCtrlCli := clientAsUser("system:serviceaccount:kube-system:job-controller")
		helperPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "commit-build-pod",
				Namespace: testWS,
				Labels: map[string]string{
					"devbox.scclabs.dev/workload-role": "helper",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       helperJob.Name,
					UID:        helperJob.UID,
					Controller: new(true),
				}},
			},
			Spec: corev1.PodSpec{
				RestartPolicy:   corev1.RestartPolicyNever,
				SchedulingGates: []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/topology"}},
				Containers:      []corev1.Container{{Name: "commit", Image: "ubuntu:24.04"}},
				Volumes: []corev1.Volume{
					{Name: "registry", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "devbox-commit-deadbeef-auth"}}},
					{Name: "pull-registry", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "imgbuild-registry-pull"}}},
				},
			},
		}
		Expect(tenantCli.Create(ctx, helperPod.DeepCopy())).To(Satisfy(apierrors.IsForbidden))
		Expect(jobCtrlCli.Create(ctx, helperPod)).To(Succeed())

		ungatePod := &corev1.Pod{}
		Expect(kueueCli.Get(ctx, client.ObjectKeyFromObject(helperPod), ungatePod)).To(Succeed())
		ungatePod.Spec.SchedulingGates = nil
		Expect(kueueCli.Update(ctx, ungatePod)).To(Succeed())
	})

	It("requires explicit NET_RAW drop and seccomp RuntimeDefault for tenant Pods when the mutating webhook is absent", func() {
		newPod := func(name string, podSC *corev1.PodSecurityContext, containerSC *corev1.SecurityContext) *corev1.Pod {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: name, Namespace: testWS,
					Labels: map[string]string{
						"kueue.x-k8s.io/queue-name": "ondemand",
						"kueue.x-k8s.io/managed":    "true",
						naming.LabelInstanceType:    "cpu-4c16g",
					},
				},
				Spec: corev1.PodSpec{
					SecurityContext: podSC,
					SchedulingGates: []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/topology"}},
					Containers: []corev1.Container{{
						Name: "main", Image: "ubuntu:24.04", SecurityContext: containerSC,
					}},
				},
			}
		}
		runtimeDefault := &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}
		dropNetRaw := &corev1.Capabilities{Drop: []corev1.Capability{"NET_RAW"}}
		dropAll := &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}

		// The rendered release carries no mutating webhook, so an unhardened Pod must not be admitted silently.
		Expect(tenantCli.Create(ctx, newPod("vap-baseline-none", nil, nil))).To(Satisfy(apierrors.IsForbidden))
		// Explicit NET_RAW drop without seccomp, and seccomp without the drop, are both incomplete.
		Expect(tenantCli.Create(ctx, newPod("vap-baseline-no-seccomp", nil,
			&corev1.SecurityContext{Capabilities: dropNetRaw}))).To(Satisfy(apierrors.IsForbidden))
		Expect(tenantCli.Create(ctx, newPod("vap-baseline-no-netraw",
			&corev1.PodSecurityContext{SeccompProfile: runtimeDefault}, &corev1.SecurityContext{}))).To(Satisfy(apierrors.IsForbidden))

		// Container-level RuntimeDefault + drop ALL, and pod-level RuntimeDefault + explicit NET_RAW drop, are accepted.
		hardened := newPod("vap-baseline-hardened", nil,
			&corev1.SecurityContext{Capabilities: dropAll, SeccompProfile: runtimeDefault})
		Expect(tenantCli.Create(ctx, hardened)).To(Succeed())
		Expect(tenantCli.Create(ctx, newPod("vap-baseline-pod-level",
			&corev1.PodSecurityContext{SeccompProfile: runtimeDefault},
			&corev1.SecurityContext{Capabilities: dropNetRaw}))).To(Succeed())

		// Ephemeral containers follow the same contract: NET_RAW must be dropped and seccompProfile set explicitly.
		ephBad := hardened.DeepCopy()
		ephBad.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
			EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "dbg-raw", Image: "ubuntu:24.04"},
		}}
		Expect(tenantCli.SubResource("ephemeralcontainers").Update(ctx, ephBad)).To(Satisfy(apierrors.IsForbidden))

		ephNoSeccomp := hardened.DeepCopy()
		ephNoSeccomp.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
			EphemeralContainerCommon: corev1.EphemeralContainerCommon{
				Name: "dbg-no-seccomp", Image: "ubuntu:24.04",
				SecurityContext: &corev1.SecurityContext{Capabilities: dropNetRaw},
			},
		}}
		Expect(tenantCli.SubResource("ephemeralcontainers").Update(ctx, ephNoSeccomp)).To(Satisfy(apierrors.IsForbidden))

		ephOK := hardened.DeepCopy()
		ephOK.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
			EphemeralContainerCommon: corev1.EphemeralContainerCommon{
				Name: "dbg-hardened", Image: "ubuntu:24.04",
				SecurityContext: &corev1.SecurityContext{Capabilities: dropNetRaw, SeccompProfile: runtimeDefault},
			},
		}}
		Expect(tenantCli.SubResource("ephemeralcontainers").Update(ctx, ephOK)).To(Succeed())
	})

	It("enforces Pod-level DevBox security and universal kueue-workload-policy for arbitrary future CRDs", func() {
		// 1. Pod-level DevBox hardening: devbox-system is NOT globally trusted, so malicious
		//    Pod specs emitted by devbox-system are rejected directly by tenant-policy / pod-hardening-policy.
		newDevBoxPod := func(name string) *corev1.Pod {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: testWS,
					Labels: map[string]string{
						naming.LabelManagedBy:           "devbox",
						"devbox.scclabs.dev/devbox":     "box1",
						"kueue.x-k8s.io/queue-name":     "ondemand",
						"kueue.x-k8s.io/priority-class": "ws-ondemand",
						"kueue.x-k8s.io/managed":        "true",
						naming.LabelInstanceType:        "cpu-4c16g",
					},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "devbox.scclabs.dev/v1alpha1",
						Kind:       "DevBox",
						Name:       "box1",
						UID:        types.UID("uid-box1"),
						Controller: new(true),
					}},
				},
				Spec: corev1.PodSpec{
					SchedulingGates: []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/admission"}},
					SecurityContext: &corev1.PodSecurityContext{
						SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
						Sysctls:        []corev1.Sysctl{{Name: "net.ipv4.ping_group_range", Value: "0 2147483647"}},
					},
					Containers: []corev1.Container{{
						Name:  "devbox",
						Image: "ubuntu:24.04",
						SecurityContext: &corev1.SecurityContext{
							AllowPrivilegeEscalation: new(false),
							Capabilities: &corev1.Capabilities{
								Drop: []corev1.Capability{"ALL"},
								Add:  []corev1.Capability{"CHOWN", "NET_BIND_SERVICE", "SETUID", "SETGID"},
							},
						},
					}},
					Volumes: []corev1.Volume{
						{Name: "rootdisk", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "box1-rootdisk"}}},
						{Name: "hostkey", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "box1-hostkey"}}},
					},
				},
			}
		}

		// Malicious DevBox Pods from devbox-system are denied at Pod admission:
		badCapPod := newDevBoxPod("db-bad-cap")
		badCapPod.Spec.Containers[0].SecurityContext.Capabilities.Add = []corev1.Capability{"NET_RAW"}
		Expect(devboxCli.Create(ctx, badCapPod)).To(Satisfy(apierrors.IsForbidden))

		badCrossPVCPod := newDevBoxPod("db-cross-pvc")
		badCrossPVCPod.Spec.Volumes[0].PersistentVolumeClaim.ClaimName = "otherbox-rootdisk"
		Expect(devboxCli.Create(ctx, badCrossPVCPod)).To(Satisfy(apierrors.IsForbidden))

		badCrossSecretPod := newDevBoxPod("db-cross-secret")
		badCrossSecretPod.Spec.Volumes[1].Secret.SecretName = "otherbox-hostkey"
		Expect(devboxCli.Create(ctx, badCrossSecretPod)).To(Satisfy(apierrors.IsForbidden))

		badPoolTolPod := newDevBoxPod("db-vip-tol")
		badPoolTolPod.Spec.Tolerations = []corev1.Toleration{{
			Key: naming.TaintDedicatedPool, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule,
		}}
		Expect(devboxCli.Create(ctx, badPoolTolPod)).To(Satisfy(apierrors.IsForbidden))

		badWPCPod := newDevBoxPod("db-wpc-spoof")
		badWPCPod.Labels["kueue.x-k8s.io/priority-class"] = "ws-reserved"
		Expect(devboxCli.Create(ctx, badWPCPod)).To(Satisfy(apierrors.IsForbidden))

		badSpotPrioPod := newDevBoxPod("db-spot-serving")
		badSpotPrioPod.Labels["kueue.x-k8s.io/queue-name"] = "spot"
		badSpotPrioPod.Labels["kueue.x-k8s.io/priority-class"] = "ws-spot"
		badSpotPrioPod.Spec.PriorityClassName = "ws-serving"
		Expect(devboxCli.Create(ctx, badSpotPrioPod)).To(Satisfy(apierrors.IsForbidden))

		// 2. Universal kueue-workload-policy governs ANY future third-party CRD via kueue.x-k8s.io/Workload
		//    without hardcoding the CRD kind or schema anywhere in workspace.
		newFutureWorkload := func(name, queueName, wpcName, podPrio string, tols []any, tmplMeta map[string]any) *unstructured.Unstructured {
			podSpec := map[string]any{
				"containers": []any{map[string]any{"name": "worker", "image": "ubuntu:24.04"}},
			}
			if podPrio != "" {
				podSpec["priorityClassName"] = podPrio
			}
			if len(tols) > 0 {
				podSpec["tolerations"] = tols
			}
			tmpl := map[string]any{"spec": podSpec}
			if tmplMeta != nil {
				tmpl["metadata"] = tmplMeta
			}
			spec := map[string]any{
				"podSets": []any{map[string]any{"name": "worker", "count": 1, "template": tmpl}},
			}
			if queueName != "" {
				spec["queueName"] = queueName
			}
			if wpcName != "" {
				spec["priorityClassRef"] = map[string]any{
					"group": "kueue.x-k8s.io",
					"kind":  "WorkloadPriorityClass",
					"name":  wpcName,
				}
			}
			return &unstructured.Unstructured{
				Object: map[string]any{
					"apiVersion": "kueue.x-k8s.io/v1beta2",
					"kind":       "Workload",
					"metadata": map[string]any{
						"name":      name,
						"namespace": testWS,
						"ownerReferences": []any{map[string]any{
							"apiVersion": "future.ai.example.io/v1alpha1",
							"kind":       "FutureAIJob",
							"name":       "run-1",
							"uid":        "uid-future-ai-1",
							"controller": true,
						}},
					},
					"spec": spec,
				},
			}
		}

		// Valid FutureAIJob Workloads (even submitted by kueue-system) are admitted.
		okODWL := newFutureWorkload("wl-future-od-ok", "ondemand", "ws-ondemand", "ws-batch", nil, nil)
		Expect(kueueCli.Create(ctx, okODWL)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, okODWL)) })

		okSpotWL := newFutureWorkload("wl-future-spot-ok", "spot", "ws-spot", "", nil, nil)
		Expect(kueueCli.Create(ctx, okSpotWL)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, okSpotWL)) })

		// Empty queueName -> Invalid.
		Expect(kueueCli.Create(ctx, newFutureWorkload("wl-no-queue", "", "", "", nil, nil))).To(Satisfy(apierrors.IsInvalid))
		// Cross-queue WorkloadPriorityClass spoofing -> Forbidden.
		Expect(kueueCli.Create(ctx, newFutureWorkload("wl-spoof-wpc-1", "ondemand", "ws-reserved", "", nil, nil))).To(Satisfy(apierrors.IsForbidden))
		Expect(kueueCli.Create(ctx, newFutureWorkload("wl-spoof-wpc-2", "spot", "ws-ondemand", "", nil, nil))).To(Satisfy(apierrors.IsForbidden))
		// Queue-mismatched or system-* Pod priorityClassName -> Invalid.
		Expect(kueueCli.Create(ctx, newFutureWorkload("wl-spot-serving", "spot", "ws-spot", "ws-serving", nil, nil))).To(Satisfy(apierrors.IsInvalid))
		Expect(kueueCli.Create(ctx, newFutureWorkload("wl-od-spot", "ondemand", "ws-ondemand", "ws-spot", nil, nil))).To(Satisfy(apierrors.IsInvalid))
		Expect(kueueCli.Create(ctx, newFutureWorkload("wl-sys-prio", "ondemand", "ws-ondemand", "system-cluster-critical", nil, nil))).To(Satisfy(apierrors.IsInvalid))
		// VIP pool toleration & wildcard Exists toleration -> Forbidden.
		Expect(kueueCli.Create(ctx, newFutureWorkload("wl-vip-tol", "ondemand", "ws-ondemand", "", []any{
			map[string]any{"key": "workspace.scclabs.dev/pool", "operator": "Equal", "value": "vip", "effect": "NoSchedule"},
		}, nil))).To(Satisfy(apierrors.IsForbidden))
		Expect(kueueCli.Create(ctx, newFutureWorkload("wl-wild-tol", "ondemand", "ws-ondemand", "", []any{
			map[string]any{"operator": "Exists"},
		}, nil))).To(Satisfy(apierrors.IsForbidden))
		// Protected metadata smuggling inside FutureAIJob podSet template -> Forbidden.
		Expect(kueueCli.Create(ctx, newFutureWorkload("wl-forged-trust", "ondemand", "ws-ondemand", "", nil, map[string]any{
			"annotations": map[string]any{"security.workspace.scclabs.dev/trusted-workload": "true"},
		}))).To(Satisfy(apierrors.IsForbidden))
		Expect(kueueCli.Create(ctx, newFutureWorkload("wl-forged-cni", "ondemand", "ws-ondemand", "", nil, map[string]any{
			"annotations": map[string]any{"k8s.v1.cni.cncf.io/networks": "spiderpool/hca"},
		}))).To(Satisfy(apierrors.IsForbidden))
		Expect(kueueCli.Create(ctx, newFutureWorkload("wl-forged-podset", "ondemand", "ws-ondemand", "", nil, map[string]any{
			"labels": map[string]any{"kueue.x-k8s.io/podset": "main"},
		}))).To(Satisfy(apierrors.IsForbidden))
	})

	It("protects platform-managed Secrets on CREATE, UPDATE, and DELETE while permitting GC deletion", func() {
		// Tenant cannot spoof app.kubernetes.io/managed-by=devbox or workspace on CREATE.
		for _, mgr := range []string{"devbox", "workspace"} {
			spoof := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name: "spoof-" + mgr, Namespace: testWS,
					Labels: map[string]string{naming.LabelManagedBy: mgr},
				},
			}
			Expect(tenantCli.Create(ctx, spoof)).To(Satisfy(apierrors.IsForbidden))
		}

		// Trusted devbox-system creates a platform-managed Secret.
		hostkey := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name: "demo-hostkey", Namespace: testWS,
				Labels: map[string]string{naming.LabelManagedBy: "devbox"},
			},
			Data: map[string][]byte{"key": []byte("secret-v1")},
		}
		Expect(devboxCli.Create(ctx, hostkey)).To(Succeed())

		// Tenant cannot modify data or strip managed-by label on UPDATE.
		modData := hostkey.DeepCopy()
		modData.Data["key"] = []byte("tampered")
		Expect(tenantCli.Update(ctx, modData)).To(Satisfy(apierrors.IsForbidden))

		stripLabel := hostkey.DeepCopy()
		delete(stripLabel.Labels, naming.LabelManagedBy)
		Expect(tenantCli.Update(ctx, stripLabel)).To(Satisfy(apierrors.IsForbidden))

		// Tenant cannot directly DELETE the platform-managed Secret.
		Expect(tenantCli.Delete(ctx, hostkey)).To(Satisfy(apierrors.IsForbidden))

		// Kubernetes generic-garbage-collector can DELETE the platform-managed Secret.
		Expect(gcCli.Delete(ctx, hostkey)).To(Succeed())

		// Regular unmanaged tenant Secret supports full CREATE / UPDATE / DELETE,
		// except relabeling it to app.kubernetes.io/managed-by=devbox.
		userSec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "my-hf-token", Namespace: testWS},
			Data:       map[string][]byte{"token": []byte("v1")},
		}
		Expect(tenantCli.Create(ctx, userSec)).To(Succeed())

		userSec.Data["token"] = []byte("v2")
		Expect(tenantCli.Update(ctx, userSec)).To(Succeed())

		relabel := userSec.DeepCopy()
		relabel.Labels = map[string]string{naming.LabelManagedBy: "devbox"}
		Expect(tenantCli.Update(ctx, relabel)).To(Satisfy(apierrors.IsForbidden))

		Expect(tenantCli.Delete(ctx, userSec)).To(Succeed())

		// Tenant cannot spoof workspace.scclabs.dev/platform-secret=true on CREATE,
		// mutate/strip it on UPDATE, or DELETE a Secret protected by that label.
		spoofPlatformSec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name: "spoof-platform-secret", Namespace: testWS,
				Labels: map[string]string{naming.LabelPlatformSecret: "true"},
			},
		}
		Expect(tenantCli.Create(ctx, spoofPlatformSec)).To(Satisfy(apierrors.IsForbidden))

		// Tenant cannot pre-create built-in platform-reserved Secret names even without managed-by labels.
		for _, reservedSec := range []string{
			"workspace-platform",
			"workspace-webhook-server-cert",
			"workspace-metrics-server-cert",
		} {
			forged := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name: reservedSec, Namespace: testWS,
				},
			}
			Expect(tenantCli.Create(ctx, forged)).To(Satisfy(apierrors.IsForbidden))
		}

		// Tenant cannot spoof gateway.scclabs.dev/* labels on Pods or create non-ClusterIP Services.
		gwPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "spoof-gateway-pod", Namespace: testWS,
				Labels: map[string]string{
					"kueue.x-k8s.io/queue-name":     "ondemand",
					"kueue.x-k8s.io/managed":        "true",
					naming.LabelInstanceType:        "cpu-4c16g",
					"gateway.scclabs.dev/workspace": "other-ws",
				},
			},
			Spec: corev1.PodSpec{
				SchedulingGates: []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/topology"}},
				Containers:      []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
			},
		}
		Expect(tenantCli.Create(ctx, gwPod)).To(Satisfy(apierrors.IsForbidden))

		nodePortSvc := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "bad-nodeport", Namespace: testWS},
			Spec: corev1.ServiceSpec{
				Type:  corev1.ServiceTypeNodePort,
				Ports: []corev1.ServicePort{{Port: 80}},
			},
		}
		Expect(tenantCli.Create(ctx, nodePortSvc)).To(Satisfy(apierrors.IsForbidden))

		realPlatformSec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name: "platform-creds", Namespace: testWS,
				Labels: map[string]string{naming.LabelPlatformSecret: "true"},
			},
			Data: map[string][]byte{"key": []byte("secret-v1")},
		}
		// devbox-system cannot create workspace-platform / platform-secret=true Secrets, only its own managed-by=devbox Secrets.
		Expect(devboxCli.Create(ctx, realPlatformSec.DeepCopy())).To(Satisfy(apierrors.IsForbidden))
		Expect(platformCli.Create(ctx, realPlatformSec)).To(Succeed())
		Expect(tenantCli.Delete(ctx, realPlatformSec)).To(Satisfy(apierrors.IsForbidden))
		Expect(gcCli.Delete(ctx, realPlatformSec)).To(Succeed())
	})

	It("enforces security guardrails on standalone Optional NS, legacy WS NS, and protects workspace.scclabs.dev/* labels (AC-7/8/9)", func() {
		// AC-9: Standalone Namespace with security-policy=enforce + instance-type-policy=Optional
		// (without workspace.scclabs.dev/name or kueue-managed) allows ordinary Pods without
		// InstanceType or Kueue queue, while rejecting privileged / IPC_LOCK / overlay.nri Pods.
		const standaloneNS = "vap-standalone-opt"
		Expect(k8sClient.Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: standaloneNS,
				Labels: map[string]string{
					naming.LabelSecurityPolicy:     naming.SecurityPolicyEnforce,
					naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
				},
			},
		})).To(Succeed())

		plainPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "plain-ok", Namespace: standaloneNS},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}}},
		}
		Expect(tenantCli.Create(ctx, tenantHardenedPod(plainPod))).To(Succeed())

		badPrivPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "bad-priv", Namespace: standaloneNS},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:            "app",
					Image:           "ubuntu:24.04",
					SecurityContext: &corev1.SecurityContext{Privileged: new(true)},
				}},
			},
		}
		Expect(tenantCli.Create(ctx, badPrivPod)).To(Satisfy(apierrors.IsForbidden))

		// AC-7: Legacy Namespace carrying ONLY workspace.scclabs.dev/name (no security-policy label)
		// is still enforced by the legacy transition VAP bindings.
		const legacyNS = "vap-legacy-only"
		Expect(k8sClient.Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   legacyNS,
				Labels: map[string]string{naming.LabelWorkspace: "legacy-ws"},
			},
		})).To(Succeed())
		legacyPrivPod := badPrivPod.DeepCopy()
		legacyPrivPod.Namespace = legacyNS
		legacyErr := tenantCli.Create(ctx, legacyPrivPod)
		Expect(legacyErr).To(HaveOccurred())
		Expect(legacyErr.Error()).To(ContainSubstring("tenant-policy-legacy-binding"))

		// AC-8: namespace-label-guard rejects non-admin / non-manager mutations of workspace.scclabs.dev/* labels
		// on Namespaces even when the caller holds RBAC to update Namespaces, allows non-governance labels,
		// and allows controller-manager SA & kubeadm:cluster-admins.
		nsEditorRole := &rbacv1.ClusterRole{
			ObjectMeta: metav1.ObjectMeta{Name: "vap-test-ns-editor"},
			Rules: []rbacv1.PolicyRule{{
				APIGroups: []string{""},
				Resources: []string{"namespaces"},
				Verbs:     []string{"get", "list", "update", "patch"},
			}},
		}
		nsEditorBinding := &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "vap-test-ns-editor"},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: nsEditorRole.Name},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: "vap-test-ns-editors"}},
		}
		Expect(k8sClient.Create(ctx, nsEditorRole)).To(Succeed())
		Expect(k8sClient.Create(ctx, nsEditorBinding)).To(Succeed())
		DeferCleanup(func() {
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, nsEditorBinding))
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, nsEditorRole))
		})

		nonAdminCli := clientAsUserWithGroups("system:serviceaccount:workspace-managers:wsm-platform", []string{"vap-test-ns-editors", "system:authenticated"})
		managerSACli := clientAsUserWithGroups("system:serviceaccount:workspace-system:vaptest-workspace-controller-manager", []string{"vap-test-ns-editors", "system:authenticated"})
		kubeadmAdminCli := clientAsUserWithGroups("kubernetes-admin", []string{"kubeadm:cluster-admins", "vap-test-ns-editors", "system:authenticated"})

		ns := &corev1.Namespace{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: standaloneNS}, ns)).To(Succeed())

		// Non-admin with namespace-update RBAC cannot strip security-policy or add access-enabled (blocked by VAP).
		stripSec := ns.DeepCopy()
		delete(stripSec.Labels, naming.LabelSecurityPolicy)
		stripErr := nonAdminCli.Update(ctx, stripSec)
		Expect(stripErr).To(Satisfy(apierrors.IsForbidden))
		Expect(stripErr.Error()).To(ContainSubstring("namespace-label-guard"))

		addAccess := ns.DeepCopy()
		addAccess.Labels[naming.LabelAccessEnabled] = valueTrue
		addErr := nonAdminCli.Update(ctx, addAccess)
		Expect(addErr).To(Satisfy(apierrors.IsForbidden))
		Expect(addErr.Error()).To(ContainSubstring("namespace-label-guard"))

		// Non-admin CAN update unrelated labels on the Namespace.
		otherLabel := ns.DeepCopy()
		otherLabel.Labels["team"] = "ml"
		Expect(nonAdminCli.Update(ctx, otherLabel)).To(Succeed())

		// kubeadm:cluster-admins CAN set access-enabled=true.
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: standaloneNS}, ns)).To(Succeed())
		ns.Labels[naming.LabelAccessEnabled] = valueTrue
		Expect(kubeadmAdminCli.Update(ctx, ns)).To(Succeed())

		// Manager SA CAN set network-isolated=true.
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: standaloneNS}, ns)).To(Succeed())
		ns.Labels[naming.LabelNetworkIsolated] = valueTrue
		Expect(managerSACli.Update(ctx, ns)).To(Succeed())
	})

	It("forbids Tier 1 platform managers from adopting existing Namespaces via Workspace", func() {
		wsWriterRole := &rbacv1.ClusterRole{
			ObjectMeta: metav1.ObjectMeta{Name: "vap-test-ws-writer"},
			Rules: []rbacv1.PolicyRule{{
				APIGroups: []string{v1.GroupVersion.Group},
				Resources: []string{"workspaces", "namespacenetworks", "namespacequotas", "namespacequeues"},
				Verbs:     []string{"get", "create", "update", "patch", "delete"},
			}},
		}
		wsWriterBinding := &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "vap-test-ws-writer"},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: wsWriterRole.Name},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: "vap-test-ws-writers"}},
		}
		Expect(k8sClient.Create(ctx, wsWriterRole)).To(Succeed())
		Expect(k8sClient.Create(ctx, wsWriterBinding)).To(Succeed())
		DeferCleanup(func() {
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, wsWriterBinding))
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, wsWriterRole))
		})

		tier1Cli := clientAsUserWithGroups("system:serviceaccount:workspace-managers:wsm-platform",
			[]string{"vap-test-ws-writers", "system:authenticated"})

		// Wait until kube-apiserver's async VAP informer has activated vaptest-workspace-adopt-scope-policy.
		Eventually(func() bool {
			probe := &v1.Workspace{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "vap-tier1-adopt-probe",
					Annotations: map[string]string{naming.AnnotationTemplateApplied: "forged"},
				},
			}
			err := tier1Cli.Create(ctx, probe, client.DryRunAll)
			return apierrors.IsForbidden(err) && strings.Contains(err.Error(), "vaptest-workspace-adopt-scope-policy")
		}, 15*time.Second, 200*time.Millisecond).Should(BeTrue())

		adopt := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: "vap-tier1-adopt"},
			Spec:       v1.WorkspaceSpec{Namespace: "vap-tier1-adopt-target", AdoptExistingNamespace: true},
		}
		adoptErr := tier1Cli.Create(ctx, adopt)
		Expect(adoptErr).To(Satisfy(apierrors.IsForbidden))
		Expect(adoptErr.Error()).To(ContainSubstring("workspace-adopt-scope-policy"))

		// Tier 1 may still create ordinary Workspaces.
		plain := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: "vap-tier1-plain"},
			Spec:       v1.WorkspaceSpec{Namespace: "vap-tier1-plain-target"},
		}
		Expect(tier1Cli.Create(ctx, plain)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, plain)) })

		// Without webhook, tenant-policy and workload-queue-policy still block high-priority classes in spot queue.
		badSpotPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "vap-spot-high-pod",
				Namespace: testWS,
				Labels: map[string]string{
					"kueue.x-k8s.io/queue-name": "spot",
					"kueue.x-k8s.io/managed":    "true",
					naming.LabelInstanceType:    "cpu-4c16g",
				},
			},
			Spec: corev1.PodSpec{
				PriorityClassName: naming.PriorityServing,
				SchedulingGates:   []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/topology"}},
				Containers:        []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
			},
		}
		Expect(tenantCli.Create(ctx, badSpotPod)).To(Satisfy(apierrors.IsForbidden))

		badSpotJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "vap-spot-high-job",
				Namespace: testWS,
				Labels: map[string]string{
					"kueue.x-k8s.io/queue-name": "spot",
					naming.LabelInstanceType:    "cpu-4c16g",
				},
			},
			Spec: batchv1.JobSpec{
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						RestartPolicy:     corev1.RestartPolicyNever,
						PriorityClassName: naming.PriorityBatch,
						Containers:        []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
					},
				},
			},
		}
		Expect(tenantCli.Create(ctx, badSpotJob)).To(Satisfy(apierrors.IsInvalid))
	})

	It("restricts k8s.v1.cni.cncf.io/network-status mutations strictly to allowlisted Multus SAs", func() {
		multusCli := clientAsUser("system:serviceaccount:kube-system:multus")
		otherSysCli := clientAsUser("system:serviceaccount:other-system:rogue")

		// 1. Non-trusted tenant CREATE with pre-populated network-status is denied.
		spoofCreatePod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "vap-spoof-netstatus-create",
				Namespace: testWS,
				Labels: map[string]string{
					"kueue.x-k8s.io/queue-name": "ondemand",
					"kueue.x-k8s.io/managed":    "true",
					naming.LabelInstanceType:    "cpu-4c16g",
				},
				Annotations: map[string]string{
					"k8s.v1.cni.cncf.io/network-status": `[{"name":"spiderpool/hca","ips":["10.243.144.99"]}]`,
				},
			},
			Spec: corev1.PodSpec{
				SchedulingGates: []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/topology"}},
				Containers:      []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
			},
		}
		Expect(tenantCli.Create(ctx, spoofCreatePod)).To(Satisfy(apierrors.IsForbidden))

		// 2. Clean Pod created normally, then Multus SA writes network-status on UPDATE.
		cleanPod := spoofCreatePod.DeepCopy()
		cleanPod.Name = "vap-netstatus-update"
		cleanPod.Annotations = nil
		Expect(tenantCli.Create(ctx, tenantHardenedPod(cleanPod))).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, cleanPod)) })

		// Tenant cannot inject network-status via UPDATE.
		cur := &corev1.Pod{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testWS, Name: cleanPod.Name}, cur)).To(Succeed())
		cur.Annotations = map[string]string{"k8s.v1.cni.cncf.io/network-status": `[{"name":"spiderpool/hca","ips":["10.243.144.99"]}]`}
		Expect(tenantCli.Update(ctx, cur)).To(Satisfy(apierrors.IsForbidden))

		// Non-Multus system SA outside allowlist cannot inject network-status via UPDATE.
		Expect(otherSysCli.Update(ctx, cur)).To(Satisfy(apierrors.IsForbidden))

		// Allowlisted Multus SA (spiderpool-agent) CAN write network-status via UPDATE.
		Expect(multusCli.Update(ctx, cur)).To(Succeed())

		// Tenant UPDATE touching unrelated annotation while preserving network-status succeeds.
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testWS, Name: cleanPod.Name}, cur)).To(Succeed())
		cur.Annotations["user.example.com/note"] = "ok"
		Expect(tenantCli.Update(ctx, cur)).To(Succeed())

		// Tenant UPDATE tampering with or deleting existing network-status is denied.
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testWS, Name: cleanPod.Name}, cur)).To(Succeed())
		cur.Annotations["k8s.v1.cni.cncf.io/network-status"] = `[{"name":"spiderpool/hca","ips":["10.243.144.88"]}]`
		Expect(tenantCli.Update(ctx, cur)).To(Satisfy(apierrors.IsForbidden))

		delete(cur.Annotations, "k8s.v1.cni.cncf.io/network-status")
		Expect(tenantCli.Update(ctx, cur)).To(Satisfy(apierrors.IsForbidden))
	})

	It("enforces SEC-01/03/06/08/09/11/12/14 hardening guardrails live", func() {
		// SEC-01: Terminating ConfigMap and Service reject malicious data/spec UPDATE
		// while permitting pure finalizer removal.
		termCM := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "sec01-term-cm",
				Namespace:  testWS,
				Finalizers: []string{"test.example.com/hold"},
			},
			Data: map[string]string{"APP_ENV": "prod"},
		}
		Expect(tenantCli.Create(ctx, termCM)).To(Succeed())
		Expect(tenantCli.Delete(ctx, termCM)).To(Succeed())
		curCM := &corev1.ConfigMap{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(termCM), curCM)).To(Succeed())
		Expect(curCM.DeletionTimestamp.IsZero()).To(BeFalse())
		curCM.Data["NVIDIA_VISIBLE_DEVICES"] = "all"
		Expect(tenantCli.Update(ctx, curCM)).To(Satisfy(apierrors.IsForbidden))
		// Pure finalizer removal succeeds.
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(termCM), curCM)).To(Succeed())
		curCM.Finalizers = nil
		Expect(tenantCli.Update(ctx, curCM)).To(Succeed())

		termSvc := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "sec01-term-svc",
				Namespace:  testWS,
				Finalizers: []string{"test.example.com/hold"},
			},
			Spec: corev1.ServiceSpec{
				Type:  corev1.ServiceTypeClusterIP,
				Ports: []corev1.ServicePort{{Port: 80}},
			},
		}
		Expect(tenantCli.Create(ctx, termSvc)).To(Succeed())
		Expect(tenantCli.Delete(ctx, termSvc)).To(Succeed())
		curSvc := &corev1.Service{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(termSvc), curSvc)).To(Succeed())
		curSvc.Spec.ExternalIPs = []string{"1.2.3.4"}
		Expect(tenantCli.Update(ctx, curSvc)).To(Satisfy(apierrors.IsForbidden))
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(termSvc), curSvc)).To(Succeed())
		curSvc.Finalizers = nil
		Expect(tenantCli.Update(ctx, curSvc)).To(Succeed())

		// SEC-09: AMD/Ascend visibility env keys are blocked in ConfigMaps.
		for _, envKey := range []string{"ROCR_VISIBLE_DEVICES", "HIP_VISIBLE_DEVICES", "ASCEND_VISIBLE_DEVICES"} {
			badCM := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "sec09-" + strings.ToLower(strings.ReplaceAll(envKey, "_", "-")), Namespace: testWS},
				Data:       map[string]string{envKey: "0"},
			}
			Expect(tenantCli.Create(ctx, badCM)).To(Satisfy(apierrors.IsForbidden))
		}

		// SEC-09: 0-GPU sidecar container in a runtimeClassName=nvidia GPU Pod without
		// NVIDIA_VISIBLE_DEVICES=void is denied, while setting NVIDIA_VISIBLE_DEVICES=void is permitted.
		rc := &nodev1.RuntimeClass{
			ObjectMeta: metav1.ObjectMeta{Name: "nvidia"},
			Handler:    "nvidia",
		}
		if err := k8sClient.Create(ctx, rc); err != nil && !apierrors.IsAlreadyExists(err) {
			Expect(err).NotTo(HaveOccurred())
		} else if err == nil {
			DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, rc)) })
		}
		nvidiaRC := "nvidia"
		gpuEscapePod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sec09-nvidia-0gpu-escape",
				Namespace: testWS,
				Labels: map[string]string{
					"kueue.x-k8s.io/queue-name": "ondemand",
					"kueue.x-k8s.io/managed":    "true",
					naming.LabelInstanceType:    "gpu-1x",
				},
			},
			Spec: corev1.PodSpec{
				RuntimeClassName: &nvidiaRC,
				SchedulingGates:  []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/topology"}},
				Containers: []corev1.Container{
					{
						Name:  "trainer",
						Image: "ubuntu:24.04",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
						},
					},
					{
						Name:  "sidecar",
						Image: "ubuntu:24.04",
					},
				},
			},
		}
		gpuEscapeErr := tenantCli.Create(ctx, gpuEscapePod)
		Expect(gpuEscapeErr).To(Satisfy(apierrors.IsForbidden))
		Expect(gpuEscapeErr.Error()).To(ContainSubstring("NVIDIA_VISIBLE_DEVICES=void"))

		safeNvidiaPod := gpuEscapePod.DeepCopy()
		safeNvidiaPod.Name = "sec09-nvidia-0gpu-void-ok"
		safeNvidiaPod.Spec.Containers[1].Env = []corev1.EnvVar{{Name: "NVIDIA_VISIBLE_DEVICES", Value: "void"}}
		Expect(tenantCli.Create(ctx, tenantHardenedPod(safeNvidiaPod))).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, safeNvidiaPod)) })

		// SEC-14: Release-agnostic reserved Secret suffixes block tenant Secret creation.
		suffixSec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "custom-release-webhook-server-cert", Namespace: testWS},
		}
		Expect(tenantCli.Create(ctx, suffixSec)).To(Satisfy(apierrors.IsForbidden))

		// Grant test group RBAC on Workspaces & RoleBindings (NOT system:masters) so VAPs execute live.
		secTestRole := &rbacv1.ClusterRole{
			ObjectMeta: metav1.ObjectMeta{Name: "vap-sec-hardening-writers"},
			Rules: []rbacv1.PolicyRule{
				{APIGroups: []string{"workspace.scclabs.dev"}, Resources: []string{"workspaces"}, Verbs: []string{"get", "create", "update"}},
				{APIGroups: []string{"rbac.authorization.k8s.io"}, Resources: []string{"rolebindings"}, Verbs: []string{"get", "create", "update"}},
				{APIGroups: []string{"rbac.authorization.k8s.io"}, Resources: []string{"clusterroles"}, ResourceNames: []string{"workspace-view"}, Verbs: []string{"bind"}},
			},
		}
		secTestCRB := &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "vap-sec-hardening-writers"},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: secTestRole.Name},
			Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "Group", Name: "vap-sec-hardening-writers"}},
		}
		Expect(k8sClient.Create(ctx, secTestRole)).To(Succeed())
		Expect(k8sClient.Create(ctx, secTestCRB)).To(Succeed())
		DeferCleanup(func() {
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, secTestCRB))
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, secTestRole))
		})

		// SEC-03 / SEC-06 / SEC-08 / SEC-12: Tier 1 manager SA cannot bypass security policy,
		// set registry allowAdopt / DeletionDelete, forge template-applied, or mutate frozen annotation.
		pmCli := clientAsUserWithGroups("system:serviceaccount:workspace-managers:pm-alice",
			[]string{"vap-sec-hardening-writers", "system:authenticated"})
		sec03WS := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: "sec03-bypass"},
			Spec:       v1.WorkspaceSpec{EnforceSecurityPolicy: new(false)},
		}
		Expect(pmCli.Create(ctx, sec03WS)).To(Satisfy(apierrors.IsForbidden))

		sec06AdoptWS := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: "sec06-adopt"},
			Spec: v1.WorkspaceSpec{
				Registry: &v1.WorkspaceRegistrySpec{Enabled: new(true), AllowAdopt: new(true)},
			},
		}
		Expect(pmCli.Create(ctx, sec06AdoptWS)).To(Satisfy(apierrors.IsForbidden))

		sec06DelWS := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: "sec06-del"},
			Spec: v1.WorkspaceSpec{
				Registry: &v1.WorkspaceRegistrySpec{Enabled: new(true), DeletionPolicy: string(v1.DeletionDelete)},
			},
		}
		Expect(pmCli.Create(ctx, sec06DelWS)).To(Satisfy(apierrors.IsForbidden))

		sec08WS := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "sec08-forged-tpl",
				Annotations: map[string]string{naming.AnnotationTemplateApplied: "fake@1"},
			},
		}
		Expect(pmCli.Create(ctx, sec08WS)).To(Satisfy(apierrors.IsForbidden))

		// SEC-01 / SEC-12: Tier 1 manager SA cannot tamper with frozen-role-ref / access-frozen
		// annotations even on an otherwise fully valid Tier-1 RoleBinding (must hit rule #5).
		sec12RB := &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sec12-frozen-rb",
				Namespace: testWS,
				Labels: map[string]string{
					naming.LabelManagedBy:     naming.ManagedBy,
					naming.LabelGrantedByTier: naming.IdentityTierPlatform,
				},
				Annotations: map[string]string{naming.AnnotationFrozenRoleRef: `{"subjects":[{"kind":"Group","name":"system:authenticated"}]}`},
			},
			RoleRef: rbacv1.RoleRef{
				APIGroup: rbacv1.GroupName,
				Kind:     "ClusterRole",
				Name:     "workspace-view",
			},
			Subjects: []rbacv1.Subject{{
				Kind:      rbacv1.ServiceAccountKind,
				Name:      "wsa-alice",
				Namespace: naming.AccountsNamespace,
			}},
		}
		sec12Err := pmCli.Create(ctx, sec12RB)
		Expect(sec12Err).To(Satisfy(apierrors.IsForbidden))
		Expect(sec12Err.Error()).To(ContainSubstring("frozen-role-ref"))

		// SEC-11: Rogue OIDC user (not a serviceaccount, not system:masters) is blocked by
		// inverted matchConditions on adopt-scope-policy and platform-rb-scope-policy.
		oidcCli := clientAsUserWithGroups("oidc:rogue-user",
			[]string{"vap-sec-hardening-writers", "system:authenticated"})
		rogueWS := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: "sec11-oidc-bypass"},
			Spec:       v1.WorkspaceSpec{EnforceSecurityPolicy: new(false)},
		}
		Expect(oidcCli.Create(ctx, rogueWS)).To(Satisfy(apierrors.IsForbidden))
		Expect(oidcCli.Create(ctx, sec12RB.DeepCopy())).To(Satisfy(apierrors.IsForbidden))
	})

	It("forbids MIG unconditionally when webhook is disabled while allowing non-NVIDIA GPUs without nvidia RuntimeClass", func() {
		rc := &nodev1.RuntimeClass{ObjectMeta: metav1.ObjectMeta{Name: "nvidia"}, Handler: "nvidia"}
		if err := k8sClient.Create(ctx, rc); err == nil {
			DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, rc)) })
		} else {
			Expect(apierrors.IsAlreadyExists(err)).To(BeTrue(), "unexpected RuntimeClass create error: %v", err)
		}

		// Even with a spoofed mig-granted annotation, webhook.enabled=false must reject MIG Pods.
		spoofMIG := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "vap-no-wh-mig",
				Namespace: testWS,
				Labels: map[string]string{
					"kueue.x-k8s.io/queue-name": "ondemand",
					"kueue.x-k8s.io/managed":    "true",
					naming.LabelInstanceType:    "gpu-a100-mig-1g",
				},
				Annotations: map[string]string{
					naming.AnnotationMIGGranted: valueTrue,
				},
			},
			Spec: corev1.PodSpec{
				RuntimeClassName: new("nvidia"),
				SchedulingGates:  []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/topology"}},
				Containers: []corev1.Container{{
					Name:  "app",
					Image: "ubuntu:24.04",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{
							corev1.ResourceName("nvidia.com/mig-1g.5gb"): resource.MustParse("1"),
						},
					},
				}},
			},
		}
		spoofErr := tenantCli.Create(ctx, spoofMIG)
		Expect(spoofErr).To(Satisfy(apierrors.IsForbidden))
		Expect(spoofErr.Error()).To(ContainSubstring("tenant-policy"))

		// Non-NVIDIA GPU Pod (amd.com/gpu) is allowed with empty/default runtimeClassName...
		amdPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "vap-amd-gpu-ok",
				Namespace: testWS,
				Labels: map[string]string{
					"kueue.x-k8s.io/queue-name": "ondemand",
					"kueue.x-k8s.io/managed":    "true",
					naming.LabelInstanceType:    "gpu-mi300x-1x",
				},
			},
			Spec: corev1.PodSpec{
				SchedulingGates: []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/topology"}},
				Containers: []corev1.Container{{
					Name:  "app",
					Image: "ubuntu:24.04",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{
							corev1.ResourceName("amd.com/gpu"): resource.MustParse("1"),
						},
					},
				}},
			},
		}
		Expect(tenantCli.Create(ctx, tenantHardenedPod(amdPod))).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, amdPod)) })

		// ...but requesting runtimeClassName: nvidia for a non-NVIDIA GPU Pod is forbidden by tenant-policy.
		amdNvidiaRuntime := amdPod.DeepCopy()
		amdNvidiaRuntime.Name = "vap-amd-nvidia-rc-bad"
		amdNvidiaRuntime.ResourceVersion = ""
		amdNvidiaRuntime.UID = ""
		amdNvidiaRuntime.Spec.RuntimeClassName = new("nvidia")
		amdErr := tenantCli.Create(ctx, amdNvidiaRuntime)
		Expect(amdErr).To(Satisfy(apierrors.IsForbidden))
		Expect(amdErr.Error()).To(ContainSubstring("tenant-policy"))
	})

	It("locks kueue.x-k8s.io/max-exec-time-seconds immutable on Pod UPDATE for non-trusted callers while allowing Kueue updates", func() {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "vap-max-exec-lock",
				Namespace: testWS,
				Labels: map[string]string{
					"kueue.x-k8s.io/queue-name":         "ondemand",
					"kueue.x-k8s.io/managed":            "true",
					naming.LabelKueueMaxExecTimeSeconds: "3600",
					naming.LabelInstanceType:            "cpu-4c16g",
				},
			},
			Spec: corev1.PodSpec{
				SchedulingGates: []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/topology"}},
				Containers:      []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
			},
		}
		Expect(tenantCli.Create(ctx, tenantHardenedPod(pod))).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, pod)) })

		// Preserving kueue.x-k8s.io/max-exec-time-seconds while updating unrelated metadata succeeds.
		cur := &corev1.Pod{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), cur)).To(Succeed())
		cur.Annotations = map[string]string{"user.example.com/note": "keep"}
		Expect(tenantCli.Update(ctx, cur)).To(Succeed())

		// Tenant UPDATE raising kueue.x-k8s.io/max-exec-time-seconds is denied.
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), cur)).To(Succeed())
		raise := cur.DeepCopy()
		raise.Labels[naming.LabelKueueMaxExecTimeSeconds] = "999999"
		raiseErr := tenantCli.Update(ctx, raise)
		Expect(raiseErr).To(Satisfy(apierrors.IsForbidden))
		Expect(raiseErr.Error()).To(ContainSubstring("tenant-policy"))

		// Tenant UPDATE deleting kueue.x-k8s.io/max-exec-time-seconds is denied.
		strip := cur.DeepCopy()
		delete(strip.Labels, naming.LabelKueueMaxExecTimeSeconds)
		stripErr := tenantCli.Update(ctx, strip)
		Expect(stripErr).To(Satisfy(apierrors.IsForbidden))
		Expect(stripErr.Error()).To(ContainSubstring("tenant-policy"))

		// Kueue controller CAN update the Pod (including clearing schedulingGates or adjusting max-exec-time-seconds).
		kueueUpd := cur.DeepCopy()
		kueueUpd.Spec.SchedulingGates = nil
		kueueUpd.Labels[naming.LabelKueueMaxExecTimeSeconds] = "7200"
		Expect(kueueCli.Update(ctx, kueueUpd)).To(Succeed())

		// Tenant UPDATE adding kueue.x-k8s.io/max-exec-time-seconds onto a Pod that had none is also denied.
		unlabeledPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "vap-max-exec-add",
				Namespace: testWS,
				Labels: map[string]string{
					"kueue.x-k8s.io/queue-name": "ondemand",
					"kueue.x-k8s.io/managed":    "true",
					naming.LabelInstanceType:    "cpu-4c16g",
				},
			},
			Spec: corev1.PodSpec{
				SchedulingGates: []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/topology"}},
				Containers:      []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
			},
		}
		Expect(tenantCli.Create(ctx, tenantHardenedPod(unlabeledPod))).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, unlabeledPod)) })

		addLbl := &corev1.Pod{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(unlabeledPod), addLbl)).To(Succeed())
		addLbl.Labels[naming.LabelKueueMaxExecTimeSeconds] = "999999"
		addErr := tenantCli.Update(ctx, addLbl)
		Expect(addErr).To(Satisfy(apierrors.IsForbidden))
		Expect(addErr.Error()).To(ContainSubstring("tenant-policy"))
	})

	It("enforces kueue.x-k8s.io/priority-class queue binding and immutability on Pods and root Jobs via VAP", func() {
		// 1. Pod CREATE spoofing ws-reserved on ondemand -> Forbidden by tenant-policy.
		spoofPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "vap-wpc-spoof-pod",
				Namespace: testWS,
				Labels: map[string]string{
					"kueue.x-k8s.io/queue-name":    "ondemand",
					"kueue.x-k8s.io/managed":       "true",
					naming.LabelKueuePriorityClass: naming.WorkloadPriorityReserved,
					naming.LabelInstanceType:       "cpu-4c16g",
				},
			},
			Spec: corev1.PodSpec{
				SchedulingGates: []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/topology"}},
				Containers:      []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
			},
		}
		spoofErr := tenantCli.Create(ctx, spoofPod)
		Expect(spoofErr).To(Satisfy(apierrors.IsForbidden))
		Expect(spoofErr.Error()).To(ContainSubstring("tenant-policy"))

		// 2. Matching Pod CREATE succeeds; tenant UPDATE mutating/deleting priority-class is denied; kueue-system UPDATE succeeds.
		okPod := spoofPod.DeepCopy()
		okPod.Name = "vap-wpc-ok-pod"
		okPod.Labels[naming.LabelKueuePriorityClass] = naming.WorkloadPriorityOnDemand
		Expect(tenantCli.Create(ctx, tenantHardenedPod(okPod))).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, okPod)) })

		curPod := &corev1.Pod{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(okPod), curPod)).To(Succeed())
		raiseWPC := curPod.DeepCopy()
		raiseWPC.Labels[naming.LabelKueuePriorityClass] = naming.WorkloadPriorityReserved
		Expect(tenantCli.Update(ctx, raiseWPC)).To(Satisfy(apierrors.IsForbidden))

		stripWPC := curPod.DeepCopy()
		delete(stripWPC.Labels, naming.LabelKueuePriorityClass)
		Expect(tenantCli.Update(ctx, stripWPC)).To(Satisfy(apierrors.IsForbidden))

		kueueUpdPod := curPod.DeepCopy()
		kueueUpdPod.Spec.SchedulingGates = nil
		Expect(kueueCli.Update(ctx, kueueUpdPod)).To(Succeed())

		// 3. Root Job spoofing ws-reserved on ondemand -> Forbidden by workload-queue-policy.
		spoofJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "vap-wpc-spoof-job",
				Namespace: testWS,
				Labels: map[string]string{
					"kueue.x-k8s.io/queue-name":    "ondemand",
					naming.LabelKueuePriorityClass: naming.WorkloadPriorityReserved,
				},
			},
			Spec: batchv1.JobSpec{
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						RestartPolicy: corev1.RestartPolicyNever,
						Containers:    []corev1.Container{{Name: "c", Image: "ubuntu:24.04"}},
					},
				},
			},
		}
		jobErr := tenantCli.Create(ctx, spoofJob)
		Expect(jobErr).To(Satisfy(apierrors.IsForbidden))
		Expect(jobErr.Error()).To(ContainSubstring("workload-queue-policy"))

		// 4. Valid Job CREATE succeeds; tenant UPDATE stripping kueue.x-k8s.io/priority-class is denied.
		okJob := spoofJob.DeepCopy()
		okJob.Name = "vap-wpc-ok-job"
		okJob.Labels[naming.LabelKueuePriorityClass] = naming.WorkloadPriorityOnDemand
		Expect(tenantCli.Create(ctx, okJob)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, okJob)) })

		curJob := &batchv1.Job{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(okJob), curJob)).To(Succeed())
		stripJob := curJob.DeepCopy()
		delete(stripJob.Labels, naming.LabelKueuePriorityClass)
		stripJobErr := tenantCli.Update(ctx, stripJob)
		Expect(stripJobErr).To(Satisfy(apierrors.IsForbidden))
		Expect(stripJobErr.Error()).To(ContainSubstring("workload-queue-policy"))
	})
})

var _ = Describe("Chart Image Policy ValidatingAdmissionPolicy (F7)", Ordered, func() {
	const imgNS = "vap-img-ws"

	var (
		createdObjs []*unstructured.Unstructured
		tenantCli   client.Client
		platformCli client.Client
		devboxCli   client.Client
		kueueCli    client.Client
	)

	BeforeAll(func() {
		vaps := renderChartVAPsForRelease("vapimg",
			"--set", "integrations.devbox.enabled=true",
			"--set", "admissionPolicy.imagePolicy.enabled=true",
			"--set", "admissionPolicy.imagePolicy.allowedRegistries={harbor.example.com/,harbor.example.com:5000/,nvcr.io/}",
			"--set", "admissionPolicy.imagePolicy.forbidLatestTag=true",
		)
		var imgVAPs []*unstructured.Unstructured
		for _, u := range vaps {
			if strings.Contains(u.GetName(), "image-policy") {
				imgVAPs = append(imgVAPs, u)
			}
		}
		Expect(imgVAPs).NotTo(BeEmpty())

		for _, kind := range []string{"ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"} {
			for _, u := range imgVAPs {
				if u.GetKind() != kind {
					continue
				}
				obj := u.DeepCopy()
				Expect(k8sClient.Create(ctx, obj)).To(Succeed(), "create %s/%s", obj.GetKind(), obj.GetName())
				createdObjs = append(createdObjs, obj)
			}
		}
		DeferCleanup(func() {
			for _, obj := range slices.Backward(createdObjs) {
				_ = client.IgnoreNotFound(k8sClient.Delete(ctx, obj))
			}
		})

		ns := &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: imgNS,
				Labels: map[string]string{
					naming.LabelSecurityPolicy:     naming.SecurityPolicyEnforce,
					naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
				},
			},
		}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, ns)) })

		tenantCli = clientAsUser("system:serviceaccount:workspace-accounts:wsa-img-alice")
		platformCli = clientAsUser("system:serviceaccount:workspace-system:vapimg-workspace-controller-manager")
		devboxCli = clientAsUser("system:serviceaccount:devbox-system:controller")
		kueueCli = clientAsUser("system:serviceaccount:kueue-system:controller")

		// Wait until image-policy and workload-image-policy activate and pass CEL type checking with zero warnings.
		Eventually(func() bool {
			probe := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "img-warmup-probe", Namespace: imgNS},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "docker.io/library/ubuntu:24.04"}}},
			}
			err := tenantCli.Create(ctx, probe, client.DryRunAll)
			if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), "vapimg-workspace-image-policy") {
				return false
			}
			jobProbe := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{Name: "img-job-warmup-probe", Namespace: imgNS},
				Spec: batchv1.JobSpec{
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							RestartPolicy: corev1.RestartPolicyNever,
							Containers:    []corev1.Container{{Name: "run", Image: "docker.io/library/ubuntu:24.04"}},
						},
					},
				},
			}
			jobErr := tenantCli.Create(ctx, jobProbe, client.DryRunAll)
			return apierrors.IsForbidden(jobErr) && strings.Contains(jobErr.Error(), "vapimg-workspace-workload-image-policy")
		}, 15*time.Second, 200*time.Millisecond).Should(BeTrue())

		Eventually(func(g Gomega) {
			for _, obj := range createdObjs {
				if obj.GetKind() != "ValidatingAdmissionPolicy" {
					continue
				}
				policy := &unstructured.Unstructured{}
				policy.SetGroupVersionKind(obj.GroupVersionKind())
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), policy)).To(Succeed())
				warns, _, _ := unstructured.NestedSlice(policy.Object, "status", "typeChecking", "expressionWarnings")
				g.Expect(warns).To(BeEmpty(), "policy %s has CEL type warnings: %v", obj.GetName(), warns)
			}
		}, 15*time.Second, 200*time.Millisecond).Should(Succeed())
	})

	It("enforces allowedRegistries and forbidLatestTag on Pods, ephemeralContainers, and workloads while exempting trusted SAs", func() {
		// 1. Whitelisted registry (with or without explicit port) + explicit tag allowed.
		okTagPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "ok-tag-pod", Namespace: imgNS},
			Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{{Name: "init", Image: "harbor.example.com:5000/team/init:v1.0"}},
				Containers:     []corev1.Container{{Name: "app", Image: "harbor.example.com/team/app:v2.3.4"}},
			},
		}
		Expect(tenantCli.Create(ctx, okTagPod)).To(Succeed())

		// 2. Whitelisted registry + immutable digest allowed.
		okDigestPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "ok-digest-pod", Namespace: imgNS},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:  "app",
					Image: "nvcr.io/nvidia/pytorch@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
				}},
			},
		}
		Expect(tenantCli.Create(ctx, okDigestPod)).To(Succeed())

		// 3. Untrusted registry, prefix spoof, :latest, untagged (including port-only colon), and empty tag/digest denied on Pod CREATE.
		for _, tc := range []struct {
			name  string
			image string
		}{
			{"untrusted-reg", "docker.io/library/ubuntu:24.04"},
			{"prefix-spoof", "harbor.example.com.evil.io/team/app:v1.0"},
			{"latest-tag", "harbor.example.com/team/app:latest"},
			{"untagged", "harbor.example.com/team/app"},
			{"port-untagged", "harbor.example.com:5000/team/app"},
			{"empty-tag", "harbor.example.com/team/app:"},
			{"empty-digest", "harbor.example.com/team/app@sha256:"},
		} {
			badPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-" + tc.name, Namespace: imgNS},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: tc.image}}},
			}
			Expect(tenantCli.Create(ctx, badPod)).To(Satisfy(apierrors.IsForbidden), "expected deny for %s (%s)", tc.name, tc.image)
		}

		// 4. Untrusted initContainer image denied.
		badInitPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "bad-init-pod", Namespace: imgNS},
			Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{{Name: "init", Image: "docker.io/busybox:1.36"}},
				Containers:     []corev1.Container{{Name: "app", Image: "harbor.example.com/team/app:v1.0"}},
			},
		}
		Expect(tenantCli.Create(ctx, badInitPod)).To(Satisfy(apierrors.IsForbidden))

		// 5. Ephemeral container with untrusted or :latest image denied on pods/ephemeralcontainers UPDATE; whitelisted tagged allowed.
		ephBad := okTagPod.DeepCopy()
		ephBad.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
			EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "dbg-bad", Image: "docker.io/nicolaka/netshoot:v0.12"},
		}}
		Expect(tenantCli.SubResource("ephemeralcontainers").Update(ctx, ephBad)).To(Satisfy(apierrors.IsForbidden))

		ephLatest := okTagPod.DeepCopy()
		ephLatest.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
			EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "dbg-latest", Image: "harbor.example.com/tools/debug:latest"},
		}}
		Expect(tenantCli.SubResource("ephemeralcontainers").Update(ctx, ephLatest)).To(Satisfy(apierrors.IsForbidden))

		ephOK := okTagPod.DeepCopy()
		ephOK.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
			EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "dbg-ok", Image: "harbor.example.com/tools/debug:v1.0"},
		}}
		Expect(tenantCli.SubResource("ephemeralcontainers").Update(ctx, ephOK)).To(Succeed())

		// 6. Top-level Deployment, Job, and CronJob give immediate feedback at submit time.
		badDeploy := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "bad-deploy", Namespace: imgNS},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "bad"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "bad"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "harbor.example.com/team/app:latest"}}},
				},
			},
		}
		Expect(tenantCli.Create(ctx, badDeploy)).To(Satisfy(apierrors.IsForbidden))

		okDeploy := badDeploy.DeepCopy()
		okDeploy.Name = "ok-deploy"
		okDeploy.Spec.Template.Spec.Containers[0].Image = "harbor.example.com/team/app:v1.0"
		Expect(tenantCli.Create(ctx, okDeploy)).To(Succeed())

		badJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "bad-job", Namespace: imgNS},
			Spec: batchv1.JobSpec{
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						RestartPolicy: corev1.RestartPolicyNever,
						Containers:    []corev1.Container{{Name: "run", Image: "docker.io/library/python:3.12"}},
					},
				},
			},
		}
		Expect(tenantCli.Create(ctx, badJob)).To(Satisfy(apierrors.IsForbidden))

		badCronJob := &batchv1.CronJob{
			ObjectMeta: metav1.ObjectMeta{Name: "bad-cron", Namespace: imgNS},
			Spec: batchv1.CronJobSpec{
				Schedule: "*/5 * * * *",
				JobTemplate: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								RestartPolicy: corev1.RestartPolicyNever,
								Containers:    []corev1.Container{{Name: "cron", Image: "harbor.example.com/team/cron"}},
							},
						},
					},
				},
			},
		}
		Expect(tenantCli.Create(ctx, badCronJob)).To(Satisfy(apierrors.IsForbidden))

		okCronJob := badCronJob.DeepCopy()
		okCronJob.Name = "ok-cron"
		okCronJob.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Image = "harbor.example.com/team/cron:v1.0"
		Expect(tenantCli.Create(ctx, okCronJob)).To(Succeed())

		// 7. Trusted controller SA (workspace-system) is exempt on CREATE, and subsequent non-image UPDATE (e.g. Kueue gate clear) still succeeds.
		trustedPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "trusted-sa-pod", Namespace: imgNS},
			Spec: corev1.PodSpec{
				SchedulingGates: []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/topology"}},
				Containers:      []corev1.Container{{Name: "platform", Image: "ubuntu:latest"}},
			},
		}
		Expect(platformCli.Create(ctx, trustedPod)).To(Succeed())

		cur := &corev1.Pod{}
		Expect(kueueCli.Get(ctx, client.ObjectKeyFromObject(trustedPod), cur)).To(Succeed())
		cur.Spec.SchedulingGates = nil
		Expect(kueueCli.Update(ctx, cur)).To(Succeed())
	})

	It("enforces Pod-level image-policy on DevBox Pods while exempting devbox-init from tenant registry allowlist", func() {
		newDevBoxImgPod := func(name, initImg, mainImg string) *corev1.Pod {
			p := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: imgNS,
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "devbox.scclabs.dev/v1alpha1",
						Kind:       "DevBox",
						Name:       "box1",
						UID:        types.UID("uid-img-box1"),
						Controller: new(true),
					}},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "devbox", Image: mainImg}},
				},
			}
			if initImg != "" {
				p.Spec.InitContainers = []corev1.Container{{Name: "devbox-init", Image: initImg}}
			}
			return p
		}

		// 1. Compliant DevBox Pod: platform devbox-init (outside tenant allowedRegistries, pinned tag) + allowed main image succeeds.
		Expect(devboxCli.Create(ctx, newDevBoxImgPod(
			"db-img-ok-tag",
			"ghcr.io/scclabs/devbox-init:0.16.0",
			"harbor.example.com/team/devbox:v1.0",
		))).To(Succeed())

		Expect(devboxCli.Create(ctx, newDevBoxImgPod(
			"db-img-ok-digest",
			"ghcr.io/scclabs/devbox-init:0.16.0",
			"nvcr.io/nvidia/pytorch@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		))).To(Succeed())

		// 2. Disallowed main container registry or :latest/untagged image is DENIED even when created by devbox-system.
		for _, tc := range []struct {
			name    string
			initImg string
			mainImg string
		}{
			{"untrusted-main", "ghcr.io/scclabs/devbox-init:0.16.0", "docker.io/library/ubuntu:24.04"},
			{"latest-main", "ghcr.io/scclabs/devbox-init:0.16.0", "harbor.example.com/team/devbox:latest"},
			{"untagged-main", "ghcr.io/scclabs/devbox-init:0.16.0", "harbor.example.com/team/devbox"},
			{"latest-devbox-init", "ghcr.io/scclabs/devbox-init:latest", "harbor.example.com/team/devbox:v1.0"},
		} {
			err := devboxCli.Create(ctx, newDevBoxImgPod("db-bad-"+tc.name, tc.initImg, tc.mainImg))
			Expect(err).To(Satisfy(apierrors.IsForbidden), "expected deny for %s", tc.name)
			Expect(err.Error()).To(ContainSubstring("vapimg-workspace-image-policy"))
		}

		// 3. Non-devbox-init initContainer from untrusted registry on a DevBox Pod is still denied.
		badSideInit := newDevBoxImgPod("db-bad-extra-init", "", "harbor.example.com/team/devbox:v1.0")
		badSideInit.Spec.InitContainers = []corev1.Container{{Name: "other-init", Image: "docker.io/library/busybox:1.36"}}
		Expect(devboxCli.Create(ctx, badSideInit)).To(Satisfy(apierrors.IsForbidden))
	})
})

var _ = Describe("Chart Tenant Policy Controlled MIG & Multi-Vendor GPU (F11)", Ordered, func() {
	const (
		migNS                = "vap-mig-ws"
		standaloneNoMutateNS = "vap-mig-nomutate"
	)

	var (
		createdObjs []*unstructured.Unstructured
		tenantCli   client.Client
		jobCtrlCli  client.Client
	)

	BeforeAll(func() {
		vaps := renderChartVAPsForRelease("vapmig",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
		)
		var tenantVAPs []*unstructured.Unstructured
		for _, u := range vaps {
			if strings.Contains(u.GetName(), "tenant-policy") {
				tenantVAPs = append(tenantVAPs, u)
			}
		}
		Expect(tenantVAPs).NotTo(BeEmpty())

		for _, kind := range []string{"ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"} {
			for _, u := range tenantVAPs {
				if u.GetKind() != kind {
					continue
				}
				obj := u.DeepCopy()
				Expect(k8sClient.Create(ctx, obj)).To(Succeed(), "create %s/%s", obj.GetKind(), obj.GetName())
				createdObjs = append(createdObjs, obj)
			}
		}
		DeferCleanup(func() {
			for _, obj := range slices.Backward(createdObjs) {
				_ = client.IgnoreNotFound(k8sClient.Delete(ctx, obj))
			}
		})

		ns := &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: migNS,
				Labels: map[string]string{
					naming.LabelSecurityPolicy:     naming.SecurityPolicyEnforce,
					naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
					naming.LabelWebhookMutate:      valueTrue,
				},
			},
		}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, ns)) })

		noMutateNS := &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: standaloneNoMutateNS,
				Labels: map[string]string{
					naming.LabelSecurityPolicy:     naming.SecurityPolicyEnforce,
					naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
				},
			},
		}
		Expect(k8sClient.Create(ctx, noMutateNS)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, noMutateNS)) })

		rc := &nodev1.RuntimeClass{ObjectMeta: metav1.ObjectMeta{Name: "nvidia"}, Handler: "nvidia"}
		if err := k8sClient.Create(ctx, rc); err == nil {
			DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, rc)) })
		} else {
			Expect(apierrors.IsAlreadyExists(err)).To(BeTrue(), "unexpected RuntimeClass create error: %v", err)
		}

		tenantCli = clientAsUser("system:serviceaccount:workspace-accounts:wsa-mig-alice")
		jobCtrlCli = clientAsUser("system:serviceaccount:kube-system:job-controller")

		Eventually(func() bool {
			probe := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "mig-warmup-probe", Namespace: migNS},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "app",
						Image: "ubuntu:24.04",
						// DryRun objects are never mutated by the webhook, so the probe must
						// carry the tenant baseline explicitly: only the MIG rule may deny it.
						SecurityContext: &corev1.SecurityContext{
							Capabilities:   &corev1.Capabilities{Drop: []corev1.Capability{"NET_RAW"}},
							SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
						},
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{
								corev1.ResourceName("nvidia.com/mig-1g.5gb"): resource.MustParse("1"),
							},
						},
					}},
				},
			}
			err := tenantCli.Create(ctx, probe, client.DryRunAll)
			if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), "vapmig-workspace-tenant-policy") {
				return false
			}
			// Also confirm any previously deleted tenant-policy has been evicted from the apiserver VAP informer.
			grantedProbe := probe.DeepCopy()
			grantedProbe.Name = "mig-granted-warmup-probe"
			grantedProbe.Annotations = map[string]string{naming.AnnotationMIGGranted: valueTrue}
			grantedProbe.Spec.RuntimeClassName = new("nvidia")
			return tenantCli.Create(ctx, grantedProbe, client.DryRunAll) == nil
		}, 15*time.Second, 200*time.Millisecond).Should(BeTrue())

		Eventually(func(g Gomega) {
			for _, obj := range createdObjs {
				if obj.GetKind() != "ValidatingAdmissionPolicy" {
					continue
				}
				policy := &unstructured.Unstructured{}
				policy.SetGroupVersionKind(obj.GroupVersionKind())
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), policy)).To(Succeed())
				warns, _, _ := unstructured.NestedSlice(policy.Object, "status", "typeChecking", "expressionWarnings")
				g.Expect(warns).To(BeEmpty(), "policy %s has CEL type warnings: %v", obj.GetName(), warns)
			}
		}, 15*time.Second, 200*time.Millisecond).Should(Succeed())
	})

	It("gates MIG behind mig-granted + nvidia RuntimeClass and permits non-NVIDIA GPUs without nvidia RuntimeClass", func() {
		// 1. Raw MIG Pod without mig-granted is denied.
		rawMIG := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "raw-mig-denied", Namespace: migNS},
			Spec: corev1.PodSpec{
				RuntimeClassName: new("nvidia"),
				Containers: []corev1.Container{{
					Name:  "app",
					Image: "ubuntu:24.04",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{
							corev1.ResourceName("nvidia.com/mig-1g.5gb"): resource.MustParse("1"),
						},
					},
				}},
			},
		}
		rawMIGErr := tenantCli.Create(ctx, rawMIG)
		Expect(rawMIGErr).To(Satisfy(apierrors.IsForbidden))
		Expect(rawMIGErr.Error()).To(ContainSubstring("tenant-policy"))

		// 2. Webhook-stamped MIG Pod (mig-granted=true + nvidia.com/mig-* > 0 + runtimeClassName=nvidia) is allowed.
		grantedMIG := rawMIG.DeepCopy()
		grantedMIG.Name = "granted-mig-ok"
		grantedMIG.Annotations = map[string]string{naming.AnnotationMIGGranted: valueTrue}
		Expect(tenantCli.Create(ctx, tenantHardenedPod(grantedMIG))).To(Succeed())

		// 3. mig-granted=true with zero GPU/MIG must still be denied when requesting runtimeClassName=nvidia.
		zeroMIG := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "zero-mig-nvidia-rc-denied",
				Namespace:   migNS,
				Annotations: map[string]string{naming.AnnotationMIGGranted: valueTrue},
			},
			Spec: corev1.PodSpec{
				RuntimeClassName: new("nvidia"),
				Containers:       []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
			},
		}
		zeroMIGErr := tenantCli.Create(ctx, zeroMIG)
		Expect(zeroMIGErr).To(Satisfy(apierrors.IsForbidden))
		Expect(zeroMIGErr.Error()).To(ContainSubstring("tenant-policy"))

		// 4. Non-NVIDIA GPUs (amd.com/gpu, huawei.com/Ascend910) run cleanly with empty/default runtimeClassName.
		for _, tc := range []struct {
			name string
			res  corev1.ResourceName
		}{
			{"amd-ok", corev1.ResourceName("amd.com/gpu")},
			{"ascend-ok", corev1.ResourceName("huawei.com/Ascend910")},
		} {
			gpuPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: tc.name, Namespace: migNS},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "app",
						Image: "ubuntu:24.04",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{tc.res: resource.MustParse("1")},
						},
					}},
				},
			}
			Expect(tenantCli.Create(ctx, tenantHardenedPod(gpuPod))).To(Succeed())
		}

		// 5. Non-NVIDIA GPU Pod requesting runtimeClassName: nvidia is denied by tenant-policy.
		amdBadRC := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "amd-nvidia-rc-denied", Namespace: migNS},
			Spec: corev1.PodSpec{
				RuntimeClassName: new("nvidia"),
				Containers: []corev1.Container{{
					Name:  "app",
					Image: "ubuntu:24.04",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{corev1.ResourceName("amd.com/gpu"): resource.MustParse("1")},
					},
				}},
			},
		}
		amdBadErr := tenantCli.Create(ctx, amdBadRC)
		Expect(amdBadErr).To(Satisfy(apierrors.IsForbidden))
		Expect(amdBadErr.Error()).To(ContainSubstring("tenant-policy"))
	})

	It("denies forged mig-granted and cni-granted annotations on standalone namespaces without webhook-mutate=true", func() {
		// 1. Forged mig-granted=true on standalone namespace WITHOUT webhook-mutate=true is denied.
		forgedMIG := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "forged-mig-nomutate",
				Namespace:   standaloneNoMutateNS,
				Annotations: map[string]string{naming.AnnotationMIGGranted: valueTrue},
			},
			Spec: corev1.PodSpec{
				RuntimeClassName: new("nvidia"),
				Containers: []corev1.Container{{
					Name:  "app",
					Image: "ubuntu:24.04",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{
							corev1.ResourceName("nvidia.com/mig-1g.5gb"): resource.MustParse("1"),
						},
					},
				}},
			},
		}
		forgedMIGErr := tenantCli.Create(ctx, forgedMIG)
		Expect(forgedMIGErr).To(Satisfy(apierrors.IsForbidden))
		Expect(forgedMIGErr.Error()).To(ContainSubstring("tenant-policy"))

		// Even without runtimeClassName: nvidia, forged mig-granted=true with MIG resource is denied.
		forgedMIGNoRC := forgedMIG.DeepCopy()
		forgedMIGNoRC.Name = "forged-mig-nomutate-norc"
		forgedMIGNoRC.Spec.RuntimeClassName = nil
		forgedMIGNoRCErr := tenantCli.Create(ctx, forgedMIGNoRC)
		Expect(forgedMIGNoRCErr).To(Satisfy(apierrors.IsForbidden))
		Expect(forgedMIGNoRCErr.Error()).To(ContainSubstring("tenant-policy"))

		// 2. Forged cni-granted=true on standalone namespace WITHOUT webhook-mutate=true is denied
		// even when submitted by job-controller with a controller Job ownerReference and rdma=true.
		newRDMAPod := func(name, ns string) *corev1.Pod {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: ns,
					Labels: map[string]string{
						naming.LabelNetworkRDMA: valueTrue,
					},
					Annotations: map[string]string{
						"k8s.v1.cni.cncf.io/networks":  "spiderpool/hca",
						naming.AnnotationCNIGranted:    valueTrue,
						naming.AnnotationKueueAdmitted: valueTrue,
					},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "batch/v1",
						Kind:       "Job",
						Name:       "rdma-job",
						UID:        types.UID("11111111-2222-3333-4444-555555555555"),
						Controller: new(true),
					}},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "trainer",
						Image: "ubuntu:24.04",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{
								corev1.ResourceName("rdma/hca"): resource.MustParse("1"),
							},
						},
					}},
				},
			}
		}

		forgedCNIErr := jobCtrlCli.Create(ctx, newRDMAPod("forged-cni-nomutate", standaloneNoMutateNS))
		Expect(forgedCNIErr).To(Satisfy(apierrors.IsForbidden))
		Expect(forgedCNIErr.Error()).To(ContainSubstring("tenant-policy"))

		// Contrast: the identical Pod in migNS (carrying webhook-mutate=true) is allowed.
		Expect(jobCtrlCli.Create(ctx, tenantHardenedPod(newRDMAPod("granted-cni-ok", migNS)))).To(Succeed())
	})
})

var _ = Describe("Declarative Values-Driven Admission Primitives", Ordered, func() {
	const valNS = "vap-values-primitives-ns"

	var (
		createdObjs []*unstructured.Unstructured
		tenantCli   client.Client
		servingCli  client.Client
		rsCtrlCli   client.Client
		platformCli client.Client
	)

	BeforeAll(func() {
		vaps := renderChartVAPsForRelease("vapdecl",
			"--set", "kueue.enabled=false",
			"--set", "admissionPolicy.extraTrustedControllerNamespaces[0]=spark-operator",
			"--set", "admissionPolicy.protectedPVCSuffixes[0]=-rootdisk",
			"--set", "admissionPolicy.protectedPVCSuffixes[1]=-docker",
			"--set", "admissionPolicy.protectedPVCSuffixes[2]=-snapshot",
			"--set", "admissionPolicy.protectedPodAnnotationPrefixes[0]=custom-nri.example.io/",
			"--set", "admissionPolicy.controllerOwnedMetadataPrefixes[0].prefix=serving.example.io/",
			"--set", "admissionPolicy.controllerOwnedMetadataPrefixes[0].controllerNamespaces[0]=serving-system",
		)
		var selected []*unstructured.Unstructured
		for _, u := range vaps {
			name := u.GetName()
			if strings.Contains(name, "tenant-policy") ||
				strings.Contains(name, "secret-policy") ||
				strings.Contains(name, "pod-hardening-policy") ||
				strings.Contains(name, "workload-hardening-policy") ||
				strings.Contains(name, "job-helper-policy") {
				selected = append(selected, u)
			}
		}
		Expect(selected).NotTo(BeEmpty())

		for _, kind := range []string{"ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"} {
			for _, u := range selected {
				if u.GetKind() != kind {
					continue
				}
				obj := u.DeepCopy()
				Expect(k8sClient.Create(ctx, obj)).To(Succeed(), "create %s/%s", obj.GetKind(), obj.GetName())
				createdObjs = append(createdObjs, obj)
			}
		}
		DeferCleanup(func() {
			for _, obj := range slices.Backward(createdObjs) {
				_ = client.IgnoreNotFound(k8sClient.Delete(ctx, obj))
			}
		})

		ns := &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: valNS,
				Labels: map[string]string{
					naming.LabelSecurityPolicy:     naming.SecurityPolicyEnforce,
					naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
				},
			},
		}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, ns)) })

		tenantCli = clientAsUser("system:serviceaccount:workspace-accounts:wsa-decl-alice")
		servingCli = clientAsUser("system:serviceaccount:serving-system:controller")
		rsCtrlCli = clientAsUser("system:serviceaccount:kube-system:replicaset-controller")
		platformCli = clientAsUser("system:serviceaccount:workspace-system:vapdecl-workspace-controller-manager")

		// Warm up all VAP informers and confirm zero CEL type warnings.
		Eventually(func() bool {
			probe := tenantHardenedPod(&corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "decl-warmup-probe",
					Namespace:   valNS,
					Annotations: map[string]string{"custom-nri.example.io/opt": "on"},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
				},
			})
			err := tenantCli.Create(ctx, probe, client.DryRunAll)
			return apierrors.IsForbidden(err) && strings.Contains(err.Error(), "vapdecl-workspace-pod-hardening-policy")
		}, 15*time.Second, 200*time.Millisecond).Should(BeTrue())

		Eventually(func(g Gomega) {
			for _, obj := range createdObjs {
				if obj.GetKind() != "ValidatingAdmissionPolicy" {
					continue
				}
				policy := &unstructured.Unstructured{}
				policy.SetGroupVersionKind(obj.GroupVersionKind())
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), policy)).To(Succeed())
				warns, _, _ := unstructured.NestedSlice(policy.Object, "status", "typeChecking", "expressionWarnings")
				g.Expect(warns).To(BeEmpty(), "policy %s has CEL type warnings: %v", obj.GetName(), warns)
			}
		}, 15*time.Second, 200*time.Millisecond).Should(Succeed())
	})

	It("enforces custom protectedPVCSuffixes across Pod mount and PVC cloning", func() {
		pod := tenantHardenedPod(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "snap-mount-denied", Namespace: valNS},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
				Volumes: []corev1.Volume{{
					Name: "snap",
					VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "db-snapshot"},
					},
				}},
			},
		})
		podErr := tenantCli.Create(ctx, pod)
		Expect(podErr).To(Satisfy(apierrors.IsForbidden))
		Expect(podErr.Error()).To(ContainSubstring("tenant-policy"))

		pvcClone := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "clone-snap-denied", Namespace: valNS},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
				},
				DataSource: &corev1.TypedLocalObjectReference{
					Kind: "PersistentVolumeClaim",
					Name: "db-snapshot",
				},
			},
		}
		pvcErr := tenantCli.Create(ctx, pvcClone)
		Expect(pvcErr).To(Satisfy(apierrors.IsForbidden))
		Expect(pvcErr.Error()).To(ContainSubstring("secret-policy"))
	})

	It("enforces standalone protectedPodAnnotationPrefixes on Pod and Deployment CREATE/UPDATE", func() {
		// Tenant CREATE with protected annotation prefix is denied by pod-hardening-policy & workload-hardening-policy.
		badPod := tenantHardenedPod(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "nri-ann-denied",
				Namespace:   valNS,
				Annotations: map[string]string{"custom-nri.example.io/feature": "true"},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}}},
		})
		podErr := tenantCli.Create(ctx, badPod)
		Expect(podErr).To(Satisfy(apierrors.IsForbidden))
		Expect(podErr.Error()).To(ContainSubstring("pod-hardening-policy"))

		dep := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "nri-dep", Namespace: valNS},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "nri"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels:      map[string]string{"app": "nri"},
						Annotations: map[string]string{"custom-nri.example.io/feature": "true"},
					},
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}}},
				},
			},
		}
		depErr := tenantCli.Create(ctx, dep.DeepCopy())
		Expect(depErr).To(Satisfy(apierrors.IsForbidden))
		Expect(depErr.Error()).To(ContainSubstring("workload-hardening-policy"))

		// Trusted platform controller may create it; tenant UPDATE preserving annotation succeeds, stripping fails.
		Expect(platformCli.Create(ctx, dep)).To(Succeed())

		fetched := &appsv1.Deployment{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(dep), fetched)).To(Succeed())
		fetched.Spec.Replicas = new(int32(2))
		Expect(tenantCli.Update(ctx, fetched)).To(Succeed())

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(dep), fetched)).To(Succeed())
		delete(fetched.Spec.Template.Annotations, "custom-nri.example.io/feature")
		stripErr := tenantCli.Update(ctx, fetched)
		Expect(stripErr).To(Satisfy(apierrors.IsForbidden))
		Expect(stripErr.Error()).To(ContainSubstring("workload-hardening-policy"))
	})

	It("enforces controllerOwnedMetadataPrefixes across tenant denial, controller allow, and kube-system propagation", func() {
		// 1. Tenant spoofing serving.example.io/* on Deployment or Pod -> DENIED.
		spoofDep := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "serving-spoof",
				Namespace: valNS,
				Labels:    map[string]string{"serving.example.io/model": "qwen"},
			},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "srv"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "srv"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}}},
				},
			},
		}
		spoofDepErr := tenantCli.Create(ctx, spoofDep.DeepCopy())
		Expect(spoofDepErr).To(Satisfy(apierrors.IsForbidden))
		Expect(spoofDepErr.Error()).To(ContainSubstring("job-helper-policy"))

		spoofPod := tenantHardenedPod(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "serving-pod-spoof",
				Namespace: valNS,
				Labels:    map[string]string{"serving.example.io/model": "qwen"},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}}},
		})
		spoofPodErr := tenantCli.Create(ctx, spoofPod.DeepCopy())
		Expect(spoofPodErr).To(Satisfy(apierrors.IsForbidden))
		Expect(spoofPodErr.Error()).To(ContainSubstring("tenant-policy"))

		// 2. Controller SA in serving-system (auto-added to trustedControllerNamespaces) may create the Deployment.
		validDep := spoofDep.DeepCopy()
		validDep.Name = "serving-legit"
		validDep.Spec.Template.Labels["serving.example.io/model"] = "qwen"
		Expect(servingCli.Create(ctx, validDep)).To(Succeed())

		// 3. Tenant cannot mutate the controller-owned Deployment spec.
		fetchedDep := &appsv1.Deployment{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(validDep), fetchedDep)).To(Succeed())
		fetchedDep.Spec.Replicas = new(int32(3))
		mutateErr := tenantCli.Update(ctx, fetchedDep)
		Expect(mutateErr).To(Satisfy(apierrors.IsForbidden))
		Expect(mutateErr.Error()).To(ContainSubstring("job-helper-policy"))

		// 4. Downstream kube-system replicaset-controller propagating serving.example.io/* onto child Pod -> ALLOWED.
		childPod := spoofPod.DeepCopy()
		childPod.Name = "serving-child-pod"
		Expect(rsCtrlCli.Create(ctx, childPod)).To(Succeed())
	})
})
