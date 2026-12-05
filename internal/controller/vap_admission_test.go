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
	"io"
	"os/exec"
	"path/filepath"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
	impersonatedCfg := rest.CopyConfig(cfg)
	impersonatedCfg.Impersonate = rest.ImpersonationConfig{
		UserName: username,
		Groups:   []string{"system:masters"},
	}
	c, err := client.New(impersonatedCfg, client.Options{Scheme: scheme.Scheme})
	Expect(err).NotTo(HaveOccurred())
	return c
}

func renderChartVAPs(extraArgs ...string) []*unstructured.Unstructured {
	if _, err := exec.LookPath("helm"); err != nil {
		Skip("helm binary not found in PATH")
	}
	chartDir := filepath.Join("..", "..", "charts", "workspace")
	args := append([]string{"template", "vaptest", chartDir, "--namespace", "workspace-system"}, extraArgs...)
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

func minimalDevBoxCRD() *unstructured.Unstructured {
	return &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "apiextensions.k8s.io/v1",
			"kind":       "CustomResourceDefinition",
			"metadata": map[string]any{
				"name": "devboxes.devbox.scclabs.dev",
			},
			"spec": map[string]any{
				"group": "devbox.scclabs.dev",
				"names": map[string]any{
					"kind":     "DevBox",
					"listKind": "DevBoxList",
					"plural":   "devboxes",
					"singular": "devbox",
				},
				"scope": "Namespaced",
				"versions": []any{
					map[string]any{
						"name":    "v1alpha1",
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
		createdObjs []*unstructured.Unstructured
		devboxCRD   *unstructured.Unstructured
		tenantCli   client.Client
		devboxCli   client.Client
		kueueCli    client.Client
		gcCli       client.Client
	)

	BeforeAll(func() {
		vaps := renderChartVAPs()
		Expect(vaps).NotTo(BeEmpty())

		// Install minimal DevBox CRD so devbox-policy and devbox-hardening-policy execute live.
		devboxCRD = minimalDevBoxCRD()
		Expect(k8sClient.Create(ctx, devboxCRD)).To(Succeed())
		DeferCleanup(func() {
			if devboxCRD != nil {
				_ = client.IgnoreNotFound(k8sClient.Delete(ctx, devboxCRD))
			}
		})

		// Wait until API server serves devbox.scclabs.dev/v1alpha1.
		Eventually(func() error {
			list := &unstructured.UnstructuredList{}
			list.SetGroupVersionKind(schema.GroupVersionKind{Group: "devbox.scclabs.dev", Version: "v1alpha1", Kind: "DevBoxList"})
			return k8sClient.List(ctx, list)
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

		// Reconcile a real Workspace and verify its namespace gets PSA baseline labels.
		ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: testWS}}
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
		devboxCli = clientAsUser("system:serviceaccount:devbox-system:controller")
		kueueCli = clientAsUser("system:serviceaccount:kueue-system:controller")
		gcCli = clientAsUser("system:serviceaccount:kube-system:generic-garbage-collector")

		// Wait until the API server's VAP informer activates the new policies.
		Eventually(func() bool {
			probe := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name: "vap-warmup-probe", Namespace: testWS,
					Labels: map[string]string{naming.LabelManagedBy: "devbox"},
				},
			}
			err := tenantCli.Create(ctx, probe)
			if err == nil {
				_ = devboxCli.Delete(ctx, probe)
				return false
			}
			return apierrors.IsForbidden(err)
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
		// Latest overlay-nri DevBox Pod (RuntimeDefault, safe ping_group_range sysctl, 9 baseline caps) passes PSA baseline.
		devboxPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "devbox-baseline-ok", Namespace: testWS,
				Labels: map[string]string{
					naming.LabelManagedBy:       "devbox",
					"devbox.scclabs.dev/devbox": "demo",
					"kueue.x-k8s.io/queue-name": "ondemand",
					naming.LabelInstanceType:    "cpu-4c16g",
				},
				Annotations: map[string]string{
					"overlay.nri.scclabs.dev/mount.devbox":            "/mnt/.devbox-rootdisk",
					"overlay.nri.scclabs.dev/shm-size-percent.devbox": "50",
					"devbox.scclabs.dev/spec-hash":                    "abc123",
				},
			},
			Spec: corev1.PodSpec{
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
				Containers:      []corev1.Container{{Name: "app", Image: "ubuntu"}},
			},
		}
		Expect(tenantCli.Create(ctx, spoofNRIPod)).To(Satisfy(apierrors.IsForbidden))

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
					Image: "ubuntu",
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
						Containers: []corev1.Container{{Name: "app", Image: "ubuntu"}},
					},
				},
			},
		}
		Expect(tenantCli.Create(ctx, nriDeploy)).To(Satisfy(apierrors.IsForbidden))

		// A platform-created Deployment carrying overlay.nri.scclabs.dev/* stays updatable by
		// non-trusted controllers as long as the keys are unchanged; changing them is rejected.
		Expect(devboxCli.Create(ctx, nriDeploy)).To(Succeed())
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
						Containers:    []corev1.Container{{Name: "build", Image: "ubuntu"}},
					},
				},
			},
		}
		Expect(tenantCli.Create(ctx, helperJob.DeepCopy())).To(Satisfy(apierrors.IsForbidden))
		Expect(devboxCli.Create(ctx, helperJob)).To(Succeed())
		unsuspend := &batchv1.Job{}
		Expect(kueueCli.Get(ctx, client.ObjectKeyFromObject(helperJob), unsuspend)).To(Succeed())
		unsuspend.Spec.Suspend = new(false)
		Expect(kueueCli.Update(ctx, unsuspend)).To(Succeed())
	})

	It("hardens DevBox CR admission via devbox-hardening-policy", func() {
		newDevBox := func(name string, labels, annotations map[string]string, spec map[string]any) *unstructured.Unstructured {
			obj := map[string]any{
				"apiVersion": "devbox.scclabs.dev/v1alpha1",
				"kind":       "DevBox",
				"metadata": map[string]any{
					"name":      name,
					"namespace": testWS,
					"labels":    labels,
				},
				"spec": spec,
			}
			if len(annotations) > 0 {
				obj["metadata"].(map[string]any)["annotations"] = annotations
			}
			return &unstructured.Unstructured{Object: obj}
		}

		baseLabels := map[string]string{
			"kueue.x-k8s.io/queue-name":     "ondemand",
			"kueue.x-k8s.io/priority-class": "kp-devbox",
			naming.LabelInstanceType:        "cpu-4c16g",
		}

		// Valid DevBox passes.
		okBox := newDevBox("ok-box", baseLabels, nil, map[string]any{"image": "ubuntu:24.04"})
		Expect(tenantCli.Create(ctx, okBox)).To(Succeed())

		// Explicit spec.resources in Strict workspace rejected (forbidDevBoxExplicitResources defaults true).
		resBox := newDevBox("explicit-res-box", baseLabels, nil, map[string]any{
			"image":     "ubuntu:24.04",
			"resources": map[string]any{"limits": map[string]any{"cpu": "4"}},
		})
		Expect(tenantCli.Create(ctx, resBox)).To(Satisfy(apierrors.IsInvalid))

		// Disallowed kueue.x-k8s.io/* label rejected for tenant, allowed for kueue-system.
		kueueLabels := map[string]string{
			"kueue.x-k8s.io/queue-name":             "ondemand",
			"kueue.x-k8s.io/prebuilt-workload-name": "forged",
			naming.LabelInstanceType:                "cpu-4c16g",
		}
		badKueueBox := newDevBox("bad-kueue-box", kueueLabels, nil, map[string]any{"image": "ubuntu:24.04"})
		Expect(tenantCli.Create(ctx, badKueueBox)).To(Satisfy(apierrors.IsForbidden))
		Expect(kueueCli.Create(ctx, badKueueBox)).To(Succeed())

		// Tenant UPDATE preserving Kueue-managed label passes; deleting it is rejected.
		keepKueue := badKueueBox.DeepCopy()
		keepKueue.SetAnnotations(map[string]string{"devbox.scclabs.dev/last-active": "2026-12-05T00:00:00Z"})
		Expect(tenantCli.Update(ctx, keepKueue)).To(Succeed())

		dropKueue := keepKueue.DeepCopy()
		lbls := dropKueue.GetLabels()
		delete(lbls, "kueue.x-k8s.io/prebuilt-workload-name")
		dropKueue.SetLabels(lbls)
		Expect(tenantCli.Update(ctx, dropKueue)).To(Satisfy(apierrors.IsForbidden))

		// Pool toleration rejected for tenant.
		poolTolBox := newDevBox("pool-tol-box", baseLabels, nil, map[string]any{
			"image": "ubuntu:24.04",
			"tolerations": []any{map[string]any{
				"key":      naming.TaintDedicatedPool,
				"operator": "Exists",
				"effect":   "NoSchedule",
			}},
		})
		Expect(tenantCli.Create(ctx, poolTolBox)).To(Satisfy(apierrors.IsForbidden))

		// MIG/RDMA device resources in spec.resources rejected with Forbidden by devbox-hardening-policy.
		optNS := &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: "vap-opt-ws",
				Labels: map[string]string{
					naming.LabelWorkspace:          "vap-opt-ws",
					naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
				},
			},
		}
		Expect(k8sClient.Create(ctx, optNS)).To(Succeed())
		DeferCleanup(func() {
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, optNS))
		})
		migBox := newDevBox("mig-box", baseLabels, nil, map[string]any{
			"image":     "ubuntu:24.04",
			"resources": map[string]any{"limits": map[string]any{"nvidia.com/mig-1g.5gb": "1"}},
		})
		migBox.SetNamespace("vap-opt-ws")
		Expect(tenantCli.Create(ctx, migBox)).To(Satisfy(apierrors.IsForbidden))

		rdmaBox := newDevBox("rdma-box", baseLabels, nil, map[string]any{
			"image":     "ubuntu:24.04",
			"resources": map[string]any{"requests": map[string]any{"rdma/hca": "1"}},
		})
		rdmaBox.SetNamespace("vap-opt-ws")
		Expect(tenantCli.Create(ctx, rdmaBox)).To(Satisfy(apierrors.IsForbidden))

		// Pre-existing DevBox (created by the trusted controller) stays editable by tenants
		// while spec.resources is unchanged; introducing new device resources is still rejected.
		Expect(devboxCli.Create(ctx, rdmaBox)).To(Succeed())
		Expect(tenantCli.Get(ctx, client.ObjectKeyFromObject(rdmaBox), rdmaBox)).To(Succeed())
		touchRDMA := rdmaBox.DeepCopy()
		touchRDMA.SetAnnotations(map[string]string{"example.com/note": "keep"})
		Expect(tenantCli.Update(ctx, touchRDMA)).To(Succeed())
		addMIG := touchRDMA.DeepCopy()
		Expect(tenantCli.Get(ctx, client.ObjectKeyFromObject(addMIG), addMIG)).To(Succeed())
		Expect(unstructured.SetNestedField(addMIG.Object, "1", "spec", "resources", "requests", "nvidia.com/mig-1g.5gb")).To(Succeed())
		Expect(tenantCli.Update(ctx, addMIG)).To(Satisfy(apierrors.IsForbidden))

		// overlay.nri.scclabs.dev/* annotation rejected on DevBox.
		nriBox := newDevBox("nri-box", baseLabels, map[string]string{"overlay.nri.scclabs.dev/reset.devbox": "true"}, map[string]any{"image": "ubuntu:24.04"})
		Expect(tenantCli.Create(ctx, nriBox)).To(Satisfy(apierrors.IsForbidden))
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
	})
})
