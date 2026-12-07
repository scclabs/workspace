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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

var instanceTypeGVK = schema.GroupVersionKind{
	Group:   "workspace.scclabs.dev",
	Version: "v1alpha1",
	Kind:    "InstanceType",
}

func instanceTypeObject(name string, spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "workspace.scclabs.dev/v1alpha1",
		"kind":       "InstanceType",
		"metadata":   map[string]any{"name": name},
		"spec":       spec,
	}}
}

var _ = Describe("InstanceType CRD validation", func() {
	newName := func(name string) string { return "cel-" + name }

	AfterEach(func() {
		it := &unstructured.Unstructured{}
		it.SetGroupVersionKind(instanceTypeGVK)
		err := k8sClient.Get(ctx, types.NamespacedName{Name: newName("integer-quantity")}, it)
		if err == nil {
			_ = k8sClient.Delete(ctx, it)
		}
	})

	It("accepts integer-form cpu and memory quantities", func() {
		it := instanceTypeObject(newName("integer-quantity"), map[string]any{
			"cpu":    int64(15),
			"memory": int64(123),
		})
		Expect(k8sClient.Create(ctx, it)).To(Succeed())
	})

	It("accepts string-form quantities larger than zero", func() {
		it := instanceTypeObject(newName("string-quantity"), map[string]any{
			"cpu":    "500m",
			"memory": "1Gi",
		})
		Expect(k8sClient.Create(ctx, it)).To(Succeed())
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, it)
		})
	})

	It("rejects zero-valued cpu", func() {
		it := instanceTypeObject(newName("zero-cpu"), map[string]any{
			"cpu":    int64(0),
			"memory": int64(123),
		})
		err := k8sClient.Create(ctx, it)
		Expect(err).To(HaveOccurred())
		Expect(apierrors.IsInvalid(err)).To(BeTrue())
	})

	It("rejects gpu without gpuModel", func() {
		it := instanceTypeObject(newName("gpu-no-model"), map[string]any{
			"cpu":    int64(15),
			"memory": int64(123),
			"gpu":    int64(1),
		})
		err := k8sClient.Create(ctx, it)
		Expect(err).To(HaveOccurred())
	})

	It("rejects gpuModel without gpu", func() {
		it := instanceTypeObject(newName("model-no-gpu"), map[string]any{
			"cpu":      int64(15),
			"memory":   int64(123),
			"gpuModel": "5090",
		})
		err := k8sClient.Create(ctx, it)
		Expect(err).To(HaveOccurred())
	})

	It("accepts RDMA Multus and IB specs", func() {
		multus := instanceTypeObject(newName("rdma-multus"), map[string]any{
			"cpu":      int64(64),
			"memory":   "512Gi",
			"gpu":      int64(8),
			"gpuModel": "h800",
			"rdma": map[string]any{
				"mode":        "Multus",
				"resources":   map[string]any{"rdma/rdma_shared_device_a": "1"},
				"annotations": map[string]any{"k8s.v1.cni.cncf.io/networks": "spiderpool/hca"},
			},
		})
		Expect(k8sClient.Create(ctx, multus)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, multus) })

		ib := instanceTypeObject(newName("rdma-ib"), map[string]any{
			"cpu":      int64(64),
			"memory":   "512Gi",
			"gpu":      int64(8),
			"gpuModel": "h800",
			"rdma": map[string]any{
				"mode":      "IB",
				"resources": map[string]any{"rdma/hca": "8"},
			},
		})
		Expect(k8sClient.Create(ctx, ib)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, ib) })
	})

	It("rejects invalid RDMA mode and annotations combinations", func() {
		multusNoAnn := instanceTypeObject(newName("rdma-multus-no-ann"), map[string]any{
			"cpu":      int64(64),
			"memory":   "512Gi",
			"gpu":      int64(8),
			"gpuModel": "h800",
			"rdma": map[string]any{
				"mode":      "Multus",
				"resources": map[string]any{"rdma/hca": "1"},
			},
		})
		Expect(k8sClient.Create(ctx, multusNoAnn)).To(HaveOccurred())

		hostForbidden := instanceTypeObject(newName("rdma-host-forbidden"), map[string]any{
			"cpu":      int64(64),
			"memory":   "512Gi",
			"gpu":      int64(8),
			"gpuModel": "h800",
			"rdma": map[string]any{
				"mode":      "HostNetwork",
				"resources": map[string]any{"rdma/hca": "1"},
			},
		})
		Expect(k8sClient.Create(ctx, hostForbidden)).To(HaveOccurred())

		ibWithAnn := instanceTypeObject(newName("rdma-ib-with-ann"), map[string]any{
			"cpu":      int64(64),
			"memory":   "512Gi",
			"gpu":      int64(8),
			"gpuModel": "h800",
			"rdma": map[string]any{
				"mode":        "IB",
				"resources":   map[string]any{"rdma/hca": "1"},
				"annotations": map[string]any{"k8s.v1.cni.cncf.io/networks": "spiderpool/hca"},
			},
		})
		Expect(k8sClient.Create(ctx, ibWithAnn)).To(HaveOccurred())

		baseRes := instanceTypeObject(newName("rdma-base-res"), map[string]any{
			"cpu":      int64(64),
			"memory":   "512Gi",
			"gpu":      int64(8),
			"gpuModel": "h800",
			"rdma": map[string]any{
				"resources": map[string]any{"nvidia.com/gpu": "1"},
			},
		})
		Expect(k8sClient.Create(ctx, baseRes)).To(HaveOccurred())
	})
})

var _ = Describe("ResourcePool CRD validation", func() {
	It("rejects invalid hotSpareNodes and taint effects", func() {
		negSpare := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "ResourcePool",
			"metadata":   map[string]any{"name": "cel-rp-neg-spare"},
			"spec": map[string]any{
				"gpuModel":      "h800",
				"hotSpareNodes": int64(-1),
			},
		}}
		err := k8sClient.Create(ctx, negSpare)
		Expect(err).To(HaveOccurred())
		Expect(apierrors.IsInvalid(err)).To(BeTrue())

		badEffect := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "ResourcePool",
			"metadata":   map[string]any{"name": "cel-rp-bad-taint"},
			"spec": map[string]any{
				"gpuModel": "h800",
				"taints": []any{map[string]any{
					"key":    "workspace.scclabs.dev/dedicated",
					"value":  "alpha",
					"effect": "InvalidEffect",
				}},
			},
		}}
		err = k8sClient.Create(ctx, badEffect)
		Expect(err).To(HaveOccurred())
		Expect(apierrors.IsInvalid(err)).To(BeTrue())
	})
})

var _ = Describe("Workspace registry CRD validation", func() {
	workspaceObject := func(name string, registry map[string]any) *unstructured.Unstructured {
		spec := map[string]any{}
		if registry != nil {
			spec["registry"] = registry
		}
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "Workspace",
			"metadata":   map[string]any{"name": name},
			"spec":       spec,
		}}
	}

	It("rejects the reserved project name library", func() {
		err := k8sClient.Create(ctx, workspaceObject("cel-reg-library", map[string]any{"project": "library"}))
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "got %v", err)
	})

	It("keeps spec.registry.project immutable, including set-after-create and removal", func() {
		updateUnstructured := func(name string, mutate func(u *unstructured.Unstructured)) error {
			var err error
			for range 10 {
				cur := &unstructured.Unstructured{}
				cur.SetAPIVersion("workspace.scclabs.dev/v1alpha1")
				cur.SetKind("Workspace")
				if gErr := k8sClient.Get(ctx, types.NamespacedName{Name: name}, cur); gErr != nil {
					return gErr
				}
				mutate(cur)
				err = k8sClient.Update(ctx, cur)
				if !apierrors.IsConflict(err) {
					return err
				}
			}
			return err
		}

		ws := workspaceObject("cel-reg-immutable", nil)
		Expect(k8sClient.Create(ctx, ws)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, ws) })

		err := updateUnstructured("cel-reg-immutable", func(u *unstructured.Unstructured) {
			Expect(unstructured.SetNestedField(u.Object, "late-project", "spec", "registry", "project")).To(Succeed())
		})
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "setting project after create: %v", err)

		pinned := workspaceObject("cel-reg-pinned", map[string]any{"project": "pinned-project"})
		Expect(k8sClient.Create(ctx, pinned)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, pinned) })

		err = updateUnstructured("cel-reg-pinned", func(u *unstructured.Unstructured) {
			Expect(unstructured.SetNestedField(u.Object, "other-project", "spec", "registry", "project")).To(Succeed())
		})
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "mutating project: %v", err)

		err = updateUnstructured("cel-reg-pinned", func(u *unstructured.Unstructured) {
			unstructured.RemoveNestedField(u.Object, "spec", "registry")
		})
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "removing registry: %v", err)

		err = updateUnstructured("cel-reg-pinned", func(u *unstructured.Unstructured) {
			Expect(unstructured.SetNestedField(u.Object, true, "spec", "registry", "allowAdopt")).To(Succeed())
		})
		Expect(err).NotTo(HaveOccurred())
	})
})

var _ = Describe("Modular Namespace CRD CEL validation", func() {
	It("validates NamespaceNetwork gatewayAccessMode and DenyAll rules", func() {
		ded := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "NamespaceNetwork",
			"metadata":   map[string]any{"name": "cel-net-ded"},
			"spec":       map[string]any{"gatewayAccessMode": "Dedicated"},
		}}
		Expect(k8sClient.Create(ctx, ded)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, ded) })

		denyWithAllow := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "NamespaceNetwork",
			"metadata":   map[string]any{"name": "cel-net-deny"},
			"spec": map[string]any{
				"egressMode":       "DenyAll",
				"egressAllowCIDRs": []any{"10.0.0.0/8"},
			},
		}}
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, denyWithAllow))).To(BeTrue())
	})

	It("validates NamespaceQueue defaultQueue and dual-queue enable rules", func() {
		badDefault := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "NamespaceQueue",
			"metadata":   map[string]any{"name": "cel-nq-bad-default"},
			"spec": map[string]any{
				"ondemandEnabled": false,
				"defaultQueue":    "ondemand",
			},
		}}
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, badDefault))).To(BeTrue())

		bothOff := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "NamespaceQueue",
			"metadata":   map[string]any{"name": "cel-nq-both-off"},
			"spec": map[string]any{
				"ondemandEnabled": false,
				"spot":            map[string]any{"enabled": false},
			},
		}}
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, bothOff))).To(BeTrue())

		badEnum := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "NamespaceQueue",
			"metadata":   map[string]any{"name": "cel-nq-bad-enum"},
			"spec": map[string]any{
				"defaultQueue": "custom",
			},
		}}
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, badEnum))).To(BeTrue())
	})

	It("enforces monotonic revokeNonce on NamespaceAccess", func() {
		na := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "NamespaceAccess",
			"metadata":   map[string]any{"name": "cel-acc-mono"},
			"spec": map[string]any{
				"subjects": []any{map[string]any{"name": "alice", "role": "runner", "revokeNonce": int64(2)}},
			},
		}}
		Expect(k8sClient.Create(ctx, na)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, na) })

		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "cel-acc-mono"}, na)).To(Succeed())
			down := na.DeepCopy()
			g.Expect(unstructured.SetNestedSlice(down.Object, []any{
				map[string]any{"name": "alice", "role": "runner", "revokeNonce": int64(1)},
			}, "spec", "subjects")).To(Succeed())
			err := k8sClient.Update(ctx, down)
			g.Expect(apierrors.IsConflict(err)).To(BeFalse())
			g.Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected CEL Invalid error, got %v", err)
		}).Should(Succeed())
	})

	It("enforces singleton name 'default' on NamespaceRegistry and NamespaceObservability", func() {
		badReg := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "NamespaceRegistry",
			"metadata":   map[string]any{"name": "not-default", "namespace": configNamespace},
		}}
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, badReg))).To(BeTrue())

		badObs := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "NamespaceObservability",
			"metadata":   map[string]any{"name": "not-default", "namespace": configNamespace},
		}}
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, badObs))).To(BeTrue())
	})

	It("keeps Workspace spec.adoptExistingNamespace immutable", func() {
		ws := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "Workspace",
			"metadata":   map[string]any{"name": "cel-adopt-imm"},
			"spec":       map[string]any{},
		}}
		Expect(k8sClient.Create(ctx, ws)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, ws) })

		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "cel-adopt-imm"}, ws)).To(Succeed())
			changed := ws.DeepCopy()
			g.Expect(unstructured.SetNestedField(changed.Object, true, "spec", "adoptExistingNamespace")).To(Succeed())
			err := k8sClient.Update(ctx, changed)
			g.Expect(apierrors.IsConflict(err)).To(BeFalse())
			g.Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected CEL Invalid error, got %v", err)
		}).Should(Succeed())
	})
})

var _ = Describe("v0.24.0 CRD CEL validation", func() {
	It("forbids guarantees when ondemandEnabled is false on both Workspace and NamespaceQueue (B1)", func() {
		badWS := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "Workspace",
			"metadata":   map[string]any{"name": "cel-b1-ws-bad"},
			"spec": map[string]any{
				"compute": map[string]any{
					"ondemandEnabled": false,
					"guarantees": []any{
						map[string]any{"gpuModel": "h800", "guaranteedGPUs": int64(8)},
					},
				},
			},
		}}
		err := k8sClient.Create(ctx, badWS)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got %v", err)

		badNQ := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "NamespaceQueue",
			"metadata":   map[string]any{"name": "cel-b1-nq-bad"},
			"spec": map[string]any{
				"ondemandEnabled": false,
				"guarantees": []any{
					map[string]any{"gpuModel": "h800", "guaranteedGPUs": int64(4)},
				},
			},
		}}
		err = k8sClient.Create(ctx, badNQ)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got %v", err)

		// Spot-only without guarantees is allowed.
		okNQ := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "NamespaceQueue",
			"metadata":   map[string]any{"name": "cel-b1-nq-ok"},
			"spec": map[string]any{
				"ondemandEnabled": false,
				"defaultQueue":    "spot",
			},
		}}
		Expect(k8sClient.Create(ctx, okNQ)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, okNQ) })
	})

	It("validates Kueue advanced compute fields on Workspace and NamespaceQueue", func() {
		validWS := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "Workspace",
			"metadata":   map[string]any{"name": "cel-kueue-ws-ok"},
			"spec": map[string]any{
				"suspendPolicy": "HoldAndDrain",
				"expiresAt":     "2099-01-01T00:00:00Z",
				"compute": map[string]any{
					"fairSharingWeight": int64(100),
					"cohort":            "dept-nlp",
					"maxExecutionTime":  "24h",
					"spot": map[string]any{
						"maxExecutionTime": "4h",
					},
				},
			},
		}}
		Expect(k8sClient.Create(ctx, validWS)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, validWS) })

		validNQ := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "NamespaceQueue",
			"metadata":   map[string]any{"name": "cel-kueue-nq-ok"},
			"spec": map[string]any{
				"suspendPolicy":     "HoldAndDrain",
				"fairSharingWeight": int64(10000),
				"cohort":            "dept-vision",
				"maxExecutionTime":  "12h",
				"spot": map[string]any{
					"maxExecutionTime": "2h",
				},
			},
		}}
		Expect(k8sClient.Create(ctx, validNQ)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, validNQ) })

		for name, spec := range map[string]map[string]any{
			"cel-kueue-bad-sp":       {"suspendPolicy": "EvictNow"},
			"cel-kueue-weight-zero":  {"compute": map[string]any{"fairSharingWeight": int64(0)}},
			"cel-kueue-weight-high":  {"compute": map[string]any{"fairSharingWeight": int64(10001)}},
			"cel-kueue-root-cohort":  {"compute": map[string]any{"cohort": "root-gpu-pool"}},
			"cel-kueue-bad-cohort":   {"compute": map[string]any{"cohort": "Bad_Cohort"}},
			"cel-kueue-exec-zero":    {"compute": map[string]any{"maxExecutionTime": "0s"}},
			"cel-kueue-exec-neg":     {"compute": map[string]any{"maxExecutionTime": "-5m"}},
			"cel-kueue-exec-subsec":  {"compute": map[string]any{"maxExecutionTime": "500ms"}},
			"cel-kueue-spot-exec-0s": {"compute": map[string]any{"spot": map[string]any{"maxExecutionTime": "0s"}}},
		} {
			u := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "workspace.scclabs.dev/v1alpha1",
				"kind":       "Workspace",
				"metadata":   map[string]any{"name": name},
				"spec":       spec,
			}}
			err := k8sClient.Create(ctx, u)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "case %s: got %v", name, err)
		}

		badNQCohort := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "NamespaceQueue",
			"metadata":   map[string]any{"name": "cel-nq-root-cohort"},
			"spec":       map[string]any{"cohort": "root-gpu-pool"},
		}}
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, badNQCohort))).To(BeTrue())
	})

	It("validates ResourcePool topologyName and topologyLevels", func() {
		validRP := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "ResourcePool",
			"metadata":   map[string]any{"name": "cel-rp-topo-ok"},
			"spec": map[string]any{
				"gpuModel":       "h800",
				"topologyName":   "superpod-topo",
				"topologyLevels": []any{"nvidia.com/superpod-su", "kubernetes.io/hostname"},
			},
		}}
		Expect(k8sClient.Create(ctx, validRP)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, validRP) })

		for name, spec := range map[string]map[string]any{
			"cel-rp-topo-bad-name": {"topologyName": "Bad_Name"},
			"cel-rp-topo-dup":      {"topologyLevels": []any{"kubernetes.io/hostname", "kubernetes.io/hostname"}},
			"cel-rp-topo-space":    {"topologyLevels": []any{"bad label"}},
			"cel-rp-topo-empty":    {"topologyLevels": []any{""}},
			"cel-rp-topo-too-many": {"topologyLevels": []any{"a", "b", "c", "d", "e", "f", "g", "h", "i"}},
		} {
			u := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "workspace.scclabs.dev/v1alpha1",
				"kind":       "ResourcePool",
				"metadata":   map[string]any{"name": name},
				"spec":       spec,
			}}
			err := k8sClient.Create(ctx, u)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "case %s: got %v", name, err)
		}
	})

	It("validates OIDC User/Group subjects, expiresAt, and Workspace.spec.access", func() {
		na := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "NamespaceAccess",
			"metadata":   map[string]any{"name": "cel-acc-oidc-ok"},
			"spec": map[string]any{
				"subjects": []any{
					map[string]any{"name": "ci-bot", "role": "runner", "expiresAt": "2099-01-01T00:00:00Z"},
					map[string]any{"kind": "User", "name": "alice@example.com", "role": "admin"},
					map[string]any{"kind": "Group", "name": "oidc:team/ml-admins", "role": "view"},
				},
			},
		}}
		Expect(k8sClient.Create(ctx, na)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, na) })

		for name, subj := range map[string]map[string]any{
			"cel-acc-sa-email":     {"name": "alice@example.com", "role": "runner"},
			"cel-acc-sa-upper":     {"kind": "ServiceAccount", "name": "Alice", "role": "runner"},
			"cel-acc-user-space":   {"kind": "User", "name": "alice smith", "role": "runner"},
			"cel-acc-user-system":  {"kind": "User", "name": "system:admin", "role": "admin"},
			"cel-acc-group-system": {"kind": "Group", "name": "system:masters", "role": "admin"},
			"cel-acc-group-auth":   {"kind": "Group", "name": "system:authenticated", "role": "view"},
			"cel-acc-user-nonce":   {"kind": "User", "name": "alice@example.com", "revokeNonce": int64(1)},
			"cel-acc-group-nonce":  {"kind": "Group", "name": "oidc:ml-team", "revokeNonce": int64(2)},
			"cel-acc-invalid-kind": {"kind": "Bot", "name": "bot-1"},
		} {
			u := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "workspace.scclabs.dev/v1alpha1",
				"kind":       "NamespaceAccess",
				"metadata":   map[string]any{"name": name},
				"spec":       map[string]any{"subjects": []any{subj}},
			}}
			err := k8sClient.Create(ctx, u)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "case %s: got %v", name, err)
		}

		// Workspace.spec.access embeds NamespaceAccessSpec cleanly and enforces monotonic revokeNonce.
		ws := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "Workspace",
			"metadata":   map[string]any{"name": "cel-ws-access-ok"},
			"spec": map[string]any{
				"access": map[string]any{
					"subjects": []any{
						map[string]any{"name": "alice", "role": "admin", "revokeNonce": int64(2)},
						map[string]any{"kind": "User", "name": "bob@example.com", "role": "runner"},
					},
				},
			},
		}}
		Expect(k8sClient.Create(ctx, ws)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, ws) })

		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "cel-ws-access-ok"}, ws)).To(Succeed())
			down := ws.DeepCopy()
			g.Expect(unstructured.SetNestedSlice(down.Object, []any{
				map[string]any{"name": "alice", "role": "admin", "revokeNonce": int64(1)},
			}, "spec", "access", "subjects")).To(Succeed())
			err := k8sClient.Update(ctx, down)
			g.Expect(apierrors.IsConflict(err)).To(BeFalse())
			g.Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected CEL Invalid error, got %v", err)
		}).Should(Succeed())
	})

	It("validates namespaceMetadata reserved keys, network allowNamespaces, and quota limitRange", func() {
		validWS := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "Workspace",
			"metadata":   map[string]any{"name": "cel-meta-net-lr-ok"},
			"spec": map[string]any{
				"namespaceMetadata": map[string]any{
					"labels":      map[string]any{"team": "nlp", "cost-center/id": "42"},
					"annotations": map[string]any{"owner": "ml-platform"},
				},
				"network": map[string]any{
					"ingressAllowNamespaces": []any{"monitoring"},
					"egressAllowNamespaces":  []any{"shared-db"},
				},
				"quota": map[string]any{
					"limitRange": map[string]any{
						"defaultRequestCPU":    "500m",
						"defaultCPU":           "2",
						"maxCPU":               "16",
						"defaultRequestMemory": "1Gi",
						"defaultMemory":        "4Gi",
						"maxMemory":            "64Gi",
					},
				},
			},
		}}
		Expect(k8sClient.Create(ctx, validWS)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, validWS) })

		validNN := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "workspace.scclabs.dev/v1alpha1",
			"kind":       "NamespaceNetwork",
			"metadata":   map[string]any{"name": "cel-nn-allow-ns"},
			"spec": map[string]any{
				"ingressAllowNamespaces": []any{"monitoring"},
				"egressAllowNamespaces":  []any{"shared-db"},
			},
		}}
		Expect(k8sClient.Create(ctx, validNN)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, validNN) })

		for name, metaSpec := range map[string]map[string]any{
			"cel-meta-ws-lbl":     {"labels": map[string]any{"workspace.scclabs.dev/name": "spoof"}},
			"cel-meta-sec-lbl":    {"labels": map[string]any{"security.workspace.scclabs.dev/mig-granted": "true"}},
			"cel-meta-psa-lbl":    {"labels": map[string]any{"pod-security.kubernetes.io/enforce": "privileged"}},
			"cel-meta-k8s-lbl":    {"labels": map[string]any{"kubernetes.io/metadata.name": "other"}},
			"cel-meta-k8sio-lbl":  {"labels": map[string]any{"k8s.io/custom": "x"}},
			"cel-meta-kueue-lbl":  {"labels": map[string]any{"kueue.x-k8s.io/queue-name": "spot"}},
			"cel-meta-obs-lbl":    {"labels": map[string]any{"obs.scclabs.dev/enabled": "true"}},
			"cel-meta-ws-ann":     {"annotations": map[string]any{"workspace.scclabs.dev/adopted": "true"}},
			"cel-meta-psa-ann":    {"annotations": map[string]any{"pod-security.kubernetes.io/audit": "privileged"}},
			"cel-meta-kueue-ann":  {"annotations": map[string]any{"kueue.x-k8s.io/max-exec-time-seconds": "999999"}},
			"cel-meta-appk8s-ann": {"annotations": map[string]any{"app.kubernetes.io/managed-by": "other"}},
			"cel-meta-obs-ann":    {"annotations": map[string]any{"obs.scclabs.dev/tenant": "spoof"}},
		} {
			u := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "workspace.scclabs.dev/v1alpha1",
				"kind":       "Workspace",
				"metadata":   map[string]any{"name": name},
				"spec":       map[string]any{"namespaceMetadata": metaSpec},
			}}
			err := k8sClient.Create(ctx, u)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "case %s: got %v", name, err)
		}

		for name, lr := range map[string]map[string]any{
			"cel-lr-zero-cpu":       {"defaultCPU": "0"},
			"cel-lr-neg-mem":        {"defaultMemory": "-1Gi"},
			"cel-lr-zero-req-cpu":   {"defaultRequestCPU": "0"},
			"cel-lr-zero-req-mem":   {"defaultRequestMemory": "0"},
			"cel-lr-zero-max-cpu":   {"maxCPU": "0"},
			"cel-lr-zero-max-mem":   {"maxMemory": "0"},
			"cel-lr-req-gt-def-cpu": {"defaultRequestCPU": "4", "defaultCPU": "2"},
			"cel-lr-def-gt-max-cpu": {"defaultCPU": "16", "maxCPU": "8"},
			"cel-lr-req-gt-max-mem": {"defaultRequestMemory": "128Gi", "maxMemory": "64Gi"},
		} {
			u := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "workspace.scclabs.dev/v1alpha1",
				"kind":       "NamespaceQuota",
				"metadata":   map[string]any{"name": name},
				"spec":       map[string]any{"quota": map[string]any{"limitRange": lr}},
			}}
			err := k8sClient.Create(ctx, u)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "case %s: got %v", name, err)
		}
	})
})
