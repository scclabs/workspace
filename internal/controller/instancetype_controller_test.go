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
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
)

// createGPUNode adds a Ready node with eight GPUs of the given product.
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
				"cpu":            resource.MustParse("128"),
				"memory":         resource.MustParse("1Ti"),
				"nvidia.com/gpu": resource.MustParse("8"),
				"pods":           resource.MustParse("110"),
			},
			Allocatable: corev1.ResourceList{
				"cpu":            resource.MustParse("128"),
				"memory":         resource.MustParse("1Ti"),
				"nvidia.com/gpu": resource.MustParse("8"),
				"pods":           resource.MustParse("110"),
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

var _ = Describe("Hardware Probe and InstanceType controllers", Ordered, func() {
	BeforeAll(func() {
		createGPUNode("gn-1", gpuProduct)
		createGPUNode("gn-2", gpuProduct)
	})

	It("stamps normalized node labels, PriorityClasses, InstanceTypes, and ResourceFlavors", func() {
		for _, pcName := range []string{
			naming.PriorityInferHigh,
			naming.PriorityDevBox,
			naming.PriorityTrain,
			naming.PriorityTidalBatch,
			naming.PrioritySpotOpportunistic,
		} {
			Eventually(get(&schedulingv1.PriorityClass{}, "", pcName), timeout, interval).Should(Succeed())
		}

		node := &corev1.Node{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "gn-1"}, node)).To(Succeed())
			g.Expect(node.Labels).To(HaveKeyWithValue(naming.LabelGPUModel, "5090"))
			g.Expect(node.Labels).To(HaveKeyWithValue(naming.LabelNetworkRDMA, "false"))
			g.Expect(node.Labels).To(HaveKeyWithValue(naming.LabelCapacityProvisioning, naming.ProvisioningOnDemand))
		}, timeout, interval).Should(Succeed())

		it := &v1.InstanceType{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "gpu-5090-4x"}, it)).To(Succeed())
			g.Expect(it.Status.Phase).To(Equal(phaseReady))
			g.Expect(meta.IsStatusConditionTrue(it.Status.Conditions, v1.ConditionValid)).To(BeTrue())
		}, timeout, interval).Should(Succeed())
		// (128 - 8) / 8 * 4 = 60 cores, (1024 - 64) / 8 * 4 = 480Gi.
		Expect(it.Spec.CPU).To(Equal(int32(60)))
		Expect(it.Spec.Memory).To(Equal("480Gi"))
		Expect(*it.Spec.GPU).To(Equal(int32(4)))

		rf := &unstructured.Unstructured{}
		rf.SetGroupVersionKind(kf.ResourceFlavorGVK)
		Eventually(get(rf, "", naming.FlavorName("5090", false, naming.ProvisioningOnDemand)), timeout, interval).Should(Succeed())
	})

	It("preserves admin edits on InstanceType and flags invalid custom InstanceTypes", func() {
		it := &v1.InstanceType{}
		Eventually(get(it, "", "gpu-5090-1x"), timeout, interval).Should(Succeed())
		it.Spec.DisplayName = "Admin Custom Label"
		Expect(k8sClient.Update(ctx, it)).To(Succeed())

		// Trigger node re-probe by toggling a benign label.
		node := &corev1.Node{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "gn-1"}, node)).To(Succeed())
		node.Labels["probe-recheck"] = "1"
		Expect(k8sClient.Update(ctx, node)).To(Succeed())

		Consistently(func() string {
			cur := &v1.InstanceType{}
			_ = k8sClient.Get(ctx, client.ObjectKey{Name: "gpu-5090-1x"}, cur)
			return cur.Spec.DisplayName
		}, "2s", interval).Should(Equal("Admin Custom Label"))

		gpu2 := int32(2)
		broken := &v1.InstanceType{
			ObjectMeta: metav1.ObjectMeta{Name: "broken-custom"},
			Spec: v1.InstanceTypeSpec{
				CPU:    4,
				Memory: "not-a-quantity",
				GPU:    &gpu2,
			},
		}
		Expect(k8sClient.Create(ctx, broken)).To(Succeed())
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, broken)
		})
		Eventually(func(g Gomega) {
			cur := &v1.InstanceType{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "broken-custom"}, cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(phaseInvalid))
			g.Expect(meta.IsStatusConditionFalse(cur.Status.Conditions, v1.ConditionValid)).To(BeTrue())
		}, timeout, interval).Should(Succeed())
	})
})
