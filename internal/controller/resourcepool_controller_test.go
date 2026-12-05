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
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
)

var _ = Describe("ResourcePool Controller", Ordered, func() { // The auto-synthesized pool is derived from node hardware, so give this
	// container its own A100 nodes: products are unique to this container, which
	// keeps the node and GPU counts stable whatever order the containers run in.
	const (
		a100Product = "NVIDIA-A100"
		// The taint and Tidal specs get their own product so their 64-core nodes
		// never seed the 5090 InstanceTypes asserted by the probe specs.
		l40sProduct = "NVIDIA-L40S"
	)

	BeforeAll(func() {
		createGPUNode("rp-a100-1", a100Product)
		createGPUNode("rp-a100-2", a100Product)
		DeferCleanup(func() {
			for _, name := range []string{"rp-a100-1", "rp-a100-2"} {
				_ = k8sClient.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})
			}
			_ = k8sClient.Delete(ctx, &v1.ResourcePool{ObjectMeta: metav1.ObjectMeta{Name: "elastic-a100"}})
		})
	})

	It("auto-synthesizes elastic ResourcePool and tracks nodeSlots + hotSpareGPU", func() {
		rp := &v1.ResourcePool{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "elastic-a100"}, rp)).To(Succeed())
			g.Expect(rp.Status.Phase).To(Equal(phaseRunning))
			g.Expect(rp.Status.TotalNodes).To(Equal(int32(2)))
			g.Expect(rp.Status.TotalGPU).To(Equal(int32(16)))
			g.Expect(rp.Status.FreeGPU).To(Equal(int32(16)))
			g.Expect(rp.Status.HotSpareGPU).To(Equal(int32(0)))
			g.Expect(rp.Status.NodeSlots).To(HaveLen(2))
		}, timeout, interval).Should(Succeed())

		spare := int32(1)
		rp.Spec.HotSpareNodes = &spare
		Expect(k8sClient.Update(ctx, rp)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "elastic-a100"}, rp)).To(Succeed())
			g.Expect(rp.Status.HotSpareGPU).To(Equal(int32(8)))
		}, timeout, interval).Should(Succeed())
	})

	It("syncs pool taints and cleans up only pool-owned taints on deletion", func() {
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name: "dedicated-node-1",
				Labels: map[string]string{
					"dedicated-team":       "alpha",
					naming.LabelGPUProduct: l40sProduct,
				},
			},
			Spec: corev1.NodeSpec{
				Taints: []corev1.Taint{{Key: "admin-keep", Value: "yes", Effect: corev1.TaintEffectNoSchedule}},
			},
		}
		Expect(k8sClient.Create(ctx, node)).To(Succeed())
		// The hardware probe patches the node as soon as it appears, so write the
		// status against a freshly read copy and retry on conflict.
		Eventually(func() error {
			cur := &corev1.Node{}
			if err := k8sClient.Get(ctx, client.ObjectKey{Name: "dedicated-node-1"}, cur); err != nil {
				return err
			}
			cur.Status = corev1.NodeStatus{
				Capacity: corev1.ResourceList{
					corev1.ResourceCPU:       resource.MustParse("64"),
					corev1.ResourceMemory:    resource.MustParse("512Gi"),
					instancetype.ResourceGPU: resource.MustParse("8"),
				},
				Allocatable: corev1.ResourceList{
					corev1.ResourceCPU:       resource.MustParse("64"),
					corev1.ResourceMemory:    resource.MustParse("512Gi"),
					instancetype.ResourceGPU: resource.MustParse("8"),
				},
				Conditions: []corev1.NodeCondition{{
					Type: corev1.NodeReady, Status: corev1.ConditionTrue,
					LastHeartbeatTime: metav1.Now(), LastTransitionTime: metav1.Now(),
				}},
			}
			return k8sClient.Status().Update(ctx, cur)
		}, timeout, interval).Should(Succeed())
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, node)
		})

		rp := &v1.ResourcePool{
			ObjectMeta: metav1.ObjectMeta{Name: "team-alpha-pool"},
			Spec: v1.ResourcePoolSpec{
				DisplayName:  "Alpha Exclusive Pool",
				NodeSelector: map[string]string{"dedicated-team": "alpha"},
				GPUModel:     "5090",
				Taints: []v1.ResourcePoolTaint{{
					Key:    naming.TaintDedicatedPool,
					Value:  "alpha",
					Effect: "NoSchedule",
				}},
			},
		}
		Expect(k8sClient.Create(ctx, rp)).To(Succeed())

		Eventually(func(g Gomega) {
			curNode := &corev1.Node{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "dedicated-node-1"}, curNode)).To(Succeed())
			g.Expect(curNode.Spec.Taints).To(ContainElement(corev1.Taint{
				Key: naming.TaintDedicatedPool, Value: "alpha", Effect: corev1.TaintEffectNoSchedule,
			}))
			g.Expect(curNode.Spec.Taints).To(ContainElement(corev1.Taint{
				Key: "admin-keep", Value: "yes", Effect: corev1.TaintEffectNoSchedule,
			}))
		}, timeout, interval).Should(Succeed())

		Expect(k8sClient.Delete(ctx, rp)).To(Succeed())
		Eventually(func(g Gomega) {
			curNode := &corev1.Node{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "dedicated-node-1"}, curNode)).To(Succeed())
			g.Expect(curNode.Spec.Taints).NotTo(ContainElement(corev1.Taint{
				Key: naming.TaintDedicatedPool, Value: "alpha", Effect: corev1.TaintEffectNoSchedule,
			}))
			g.Expect(curNode.Spec.Taints).To(ContainElement(corev1.Taint{
				Key: "admin-keep", Value: "yes", Effect: corev1.TaintEffectNoSchedule,
			}))
		}, timeout, interval).Should(Succeed())
	})

	It("projects single-tier flavor, prunes legacy flavors, and respects external cordon", func() {
		// Seed a legacy managed flavor to verify CohortProjectionReconciler prunes it.
		legacyFlavor := &unstructured.Unstructured{Object: map[string]any{
			"metadata": map[string]any{
				"name":   "a100-ondemand",
				"labels": map[string]any{naming.LabelManagedBy: naming.ManagedBy},
			},
			"spec": map[string]any{},
		}}
		legacyFlavor.SetGroupVersionKind(kf.ResourceFlavorGVK)
		Expect(k8sClient.Create(ctx, legacyFlavor)).To(Succeed())

		// Single-tier "a100" flavor is projected and legacy "a100-ondemand" is pruned.
		Eventually(func(g Gomega) {
			rf := &unstructured.Unstructured{}
			rf.SetGroupVersionKind(kf.ResourceFlavorGVK)
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "a100"}, rf)).To(Succeed())
			leg := &unstructured.Unstructured{}
			leg.SetGroupVersionKind(kf.ResourceFlavorGVK)
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKey{Name: "a100-ondemand"}, leg))).To(BeTrue())
		}, timeout, interval).Should(Succeed())

		// External system cordons rp-a100-1: controller drops capacity by 8 GPUs without overwriting Unschedulable.
		Eventually(func() error {
			cur := &corev1.Node{}
			if err := k8sClient.Get(ctx, client.ObjectKey{Name: "rp-a100-1"}, cur); err != nil {
				return err
			}
			cur.Spec.Unschedulable = true
			return k8sClient.Update(ctx, cur)
		}, timeout, interval).Should(Succeed())
		DeferCleanup(func() {
			cur := &corev1.Node{}
			if err := k8sClient.Get(ctx, client.ObjectKey{Name: "rp-a100-1"}, cur); err == nil {
				cur.Spec.Unschedulable = false
				_ = k8sClient.Update(ctx, cur)
			}
		})

		Eventually(func(g Gomega) {
			rp := &v1.ResourcePool{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "elastic-a100"}, rp)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(rp.Status.Conditions, v1.ConditionPoolCapacity)).To(BeTrue())
			g.Expect(rp.Status.TotalGPU).To(Equal(int32(16)))
			g.Expect(rp.Status.SchedulableNodes).To(Equal(int32(1)))
			g.Expect(rp.Status.SchedulableGPU).To(Equal(int32(8)))
			g.Expect(rp.Status.FreeGPU).To(Equal(int32(8)))
			curNode := &corev1.Node{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "rp-a100-1"}, curNode)).To(Succeed())
			g.Expect(curNode.Spec.Unschedulable).To(BeTrue())
		}, timeout, interval).Should(Succeed())
	})
})

func createGPUNode(name, product string) {
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{
		naming.LabelGPUProduct: product,
		naming.LabelGPUMemory:  "32768",
	}}}
	Expect(k8sClient.Create(ctx, n)).To(Succeed())
	// The hardware probe patches the node as soon as it appears, so write the
	// status against a freshly read copy and retry on conflict.
	Eventually(func() error {
		cur := &corev1.Node{}
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(n), cur); err != nil {
			return err
		}
		cur.Status = corev1.NodeStatus{
			Capacity: corev1.ResourceList{
				"cpu":                    resource.MustParse("128"),
				"memory":                 resource.MustParse("1Ti"),
				instancetype.ResourceGPU: resource.MustParse("8"),
				"pods":                   resource.MustParse("110"),
			},
			Allocatable: corev1.ResourceList{
				"cpu":                    resource.MustParse("128"),
				"memory":                 resource.MustParse("1Ti"),
				instancetype.ResourceGPU: resource.MustParse("8"),
				"pods":                   resource.MustParse("110"),
			},
			Conditions: []corev1.NodeCondition{{
				Type:               corev1.NodeReady,
				Status:             corev1.ConditionTrue,
				LastHeartbeatTime:  metav1.Now(),
				LastTransitionTime: metav1.Now(),
				Reason:             "KubeletReady",
			}},
		}
		return k8sClient.Status().Update(ctx, cur)
	}, timeout, interval).Should(Succeed())
	// The API server taints new nodes not-ready; without a node lifecycle
	// controller in envtest the taint stays, so drop it.
	Eventually(func() error {
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(n), n); err != nil {
			return err
		}
		n.Spec.Taints = nil
		return k8sClient.Update(ctx, n)
	}, timeout, interval).Should(Succeed())
}
