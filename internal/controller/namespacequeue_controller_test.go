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
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
)

var _ = Describe("NamespaceQueue and Composite Workspace v0.22", Ordered, func() {
	const h200Product = "NVIDIA-H200"

	BeforeAll(func() {
		createGPUNode("nq-h200-1", h200Product)
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "nq-h200-1"}})
			_ = k8sClient.Delete(ctx, &v1.ResourcePool{ObjectMeta: metav1.ObjectMeta{Name: "elastic-h200"}})
		})
	})

	It("enforces borrowingLimit=0 on unguaranteed GPU families and supports spot-only + standalone lifecycle (AC-2, AC-3, AC-5)", func() {
		const nsName = "standalone-nq-ns"
		Expect(k8sClient.Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   nsName,
				Labels: map[string]string{"pod-security.kubernetes.io/enforce": "privileged"},
			},
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1.ServiceAccount{
			ObjectMeta:                   metav1.ObjectMeta{Name: "default", Namespace: nsName},
			AutomountServiceAccountToken: new(true),
		})).To(Succeed())

		// 1. Standalone NamespaceQueue with default ondemand + spot and NO guarantees:
		//    ondemand ClusterQueue must clamp h200 GPU borrowingLimit to "0" (AC-2).
		nq := &v1.NamespaceQueue{
			ObjectMeta: metav1.ObjectMeta{Name: nsName},
			Spec: v1.NamespaceQueueSpec{
				DefaultInstanceType: "gpu-h200-1x",
			},
		}
		Expect(k8sClient.Create(ctx, nq)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, nq)) })

		Eventually(func(g Gomega) {
			cur := &v1.NamespaceQueue{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(cur.Status.Conditions, v1.ConditionReady)).To(BeTrue())
			g.Expect(cur.Status.LocalQueue).To(Equal(naming.OndemandQueueName))
			g.Expect(cur.Status.Queues).To(HaveLen(2))

			// Verify Namespace labels projected without touching PSA or default SA, and instance-type-policy defaults to Optional (AC-5).
			ns := &corev1.Namespace{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, ns)).To(Succeed())
			g.Expect(ns.Labels).To(HaveKeyWithValue(naming.LabelKueueManaged, valueTrue))
			g.Expect(ns.Labels).To(HaveKeyWithValue(naming.LabelWebhookMutate, valueTrue))
			g.Expect(ns.Labels).To(HaveKeyWithValue(naming.LabelDefaultQueue, naming.OndemandQueueName))
			g.Expect(ns.Labels).To(HaveKeyWithValue(naming.LabelDefaultInstanceType, "gpu-h200-1x"))
			g.Expect(ns.Labels).To(HaveKeyWithValue(naming.LabelInstanceTypePolicy, string(v1.InstanceTypePolicyOptional)))
			g.Expect(ns.Labels).To(HaveKeyWithValue("pod-security.kubernetes.io/enforce", "privileged"))

			sa := &corev1.ServiceAccount{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: "default"}, sa)).To(Succeed())
			g.Expect(sa.AutomountServiceAccountToken).To(Equal(new(true)))

			// Verify ondemand ClusterQueue matches kubernetes.io/metadata.name and sets h200 borrowingLimit=0.
			odCQ := &unstructured.Unstructured{}
			odCQ.SetGroupVersionKind(kf.ClusterQueueGVK)
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: naming.QueueClusterQueue(nsName, naming.OndemandQueueName)}, odCQ)).To(Succeed())
			nsMatch, _, _ := unstructured.NestedString(odCQ.Object, "spec", "namespaceSelector", "matchLabels", "kubernetes.io/metadata.name")
			g.Expect(nsMatch).To(Equal(nsName))
			rgs, _, _ := unstructured.NestedSlice(odCQ.Object, "spec", "resourceGroups")
			var foundH200BorrowZero bool
			for _, rawRG := range rgs {
				rg, _ := rawRG.(map[string]any)
				flavors, _, _ := unstructured.NestedSlice(rg, "flavors")
				for _, rawFl := range flavors {
					fl, _ := rawFl.(map[string]any)
					if fl["name"] != "h200" {
						continue
					}
					resources, _, _ := unstructured.NestedSlice(fl, "resources")
					for _, rawRes := range resources {
						res, _ := rawRes.(map[string]any)
						if res["name"] == "nvidia.com/gpu" && fmt.Sprint(res["borrowingLimit"]) == "0" {
							foundH200BorrowZero = true
						}
					}
				}
			}
			g.Expect(foundH200BorrowZero).To(BeTrue(), "expected h200 nvidia.com/gpu borrowingLimit=0 on unguaranteed ondemand CQ")
		}, timeout, interval).Should(Succeed())

		// 2. Switch to spot-only mode (ondemandEnabled=false, defaultQueue=spot) (AC-3):
		//    ondemand queue is pruned, only spot remains, and default-queue label flips to spot.
		Eventually(func() error {
			cur := &v1.NamespaceQueue{}
			if err := k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur); err != nil {
				return err
			}
			odOff := false
			cur.Spec.OnDemandEnabled = &odOff
			cur.Spec.DefaultQueue = naming.SpotQueueName
			return k8sClient.Update(ctx, cur)
		}, timeout, interval).Should(Succeed())

		Eventually(func(g Gomega) {
			cur := &v1.NamespaceQueue{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			g.Expect(cur.Status.LocalQueue).To(Equal(naming.SpotQueueName))
			g.Expect(cur.Status.Queues).To(HaveLen(1))
			g.Expect(cur.Status.Queues[0].Name).To(Equal(naming.SpotQueueName))

			odCQ := &unstructured.Unstructured{}
			odCQ.SetGroupVersionKind(kf.ClusterQueueGVK)
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: naming.QueueClusterQueue(nsName, naming.OndemandQueueName)}, odCQ))).To(BeTrue())

			spotCQ := &unstructured.Unstructured{}
			spotCQ.SetGroupVersionKind(kf.ClusterQueueGVK)
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: naming.QueueClusterQueue(nsName, naming.SpotQueueName)}, spotCQ)).To(Succeed())

			ns := &corev1.Namespace{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, ns)).To(Succeed())
			g.Expect(ns.Labels).To(HaveKeyWithValue(naming.LabelDefaultQueue, naming.SpotQueueName))
		}, timeout, interval).Should(Succeed())

		// 3. Delete standalone NamespaceQueue: Finalizer removes spot ClusterQueue/LocalQueue and cleans Namespace labels (AC-5).
		Expect(k8sClient.Delete(ctx, nq)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, &v1.NamespaceQueue{}))).To(BeTrue())
			spotCQ := &unstructured.Unstructured{}
			spotCQ.SetGroupVersionKind(kf.ClusterQueueGVK)
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: naming.QueueClusterQueue(nsName, naming.SpotQueueName)}, spotCQ))).To(BeTrue())
			spotLQ := &unstructured.Unstructured{}
			spotLQ.SetGroupVersionKind(kf.LocalQueueGVK)
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: naming.SpotQueueName}, spotLQ))).To(BeTrue())
			ns := &corev1.Namespace{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, ns)).To(Succeed())
			g.Expect(ns.Labels).NotTo(HaveKey(naming.LabelKueueManaged))
			g.Expect(ns.Labels).NotTo(HaveKey(naming.LabelWebhookMutate))
			g.Expect(ns.Labels).NotTo(HaveKey(naming.LabelDefaultQueue))
			g.Expect(ns.Labels).NotTo(HaveKey(naming.LabelDefaultInstanceType))
			g.Expect(ns.Labels).NotTo(HaveKey(naming.LabelInstanceTypePolicy))
		}, timeout, interval).Should(Succeed())

		// 4. Rejects reserved/system/build namespaces (e.g. ingress-nginx from platform config, *-build, kueue-system).
		for _, reservedNS := range []string{"ingress-nginx", "kueue-system", "demo-build"} {
			badNQ := &v1.NamespaceQueue{ObjectMeta: metav1.ObjectMeta{Name: reservedNS}}
			Expect(k8sClient.Create(ctx, badNQ)).To(Succeed())
			DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, badNQ)) })
			Eventually(func(g Gomega) {
				cur := &v1.NamespaceQueue{}
				g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: reservedNS}, cur)).To(Succeed())
				cond := meta.FindStatusCondition(cur.Status.Conditions, v1.ConditionReady)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Reason).To(Equal(reasonReservedNamespace))
			}, timeout, interval).Should(Succeed())
		}

		// 5. Workspace without adoptExistingNamespace refuses to hijack a pre-existing standalone child CR (ChildConflict).
		conflictNS := "child-conflict-ws"
		preNQ := &v1.NamespaceQueue{ObjectMeta: metav1.ObjectMeta{Name: conflictNS}}
		Expect(k8sClient.Create(ctx, preNQ)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, preNQ)) })

		conflictWS := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: conflictNS}}
		Expect(k8sClient.Create(ctx, conflictWS)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, conflictWS)) })
		Eventually(func(g Gomega) {
			cur := &v1.Workspace{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: conflictNS}, cur)).To(Succeed())
			cond := meta.FindStatusCondition(cur.Status.Conditions, v1.ConditionReady)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Reason).To(Equal(reasonChildConflict))
		}, timeout, interval).Should(Succeed())
	})

	It("performs zero-window legacy policy and quota cutover on Composite Workspace upgrade (AC-7, AC-8)", func() {
		const nsName = "cutover-ws"
		Expect(k8sClient.Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   nsName,
				Labels: map[string]string{naming.LabelWorkspace: nsName},
			},
		})).To(Succeed())
		// Pre-seed v0.21.0 legacy workspace-isolation NetworkPolicy and workspace-quota ResourceQuota.
		Expect(k8sClient.Create(ctx, &networkingv1.NetworkPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: naming.NetworkPolicyName, Namespace: nsName},
			Spec:       networkingv1.NetworkPolicySpec{PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress}},
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1.ResourceQuota{
			ObjectMeta: metav1.ObjectMeta{Name: naming.ResourceQuotaName, Namespace: nsName},
			Spec:       corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{corev1.ResourcePods: resource.MustParse("20")}},
		})).To(Succeed())

		ws := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: nsName},
			Spec: v1.WorkspaceSpec{
				Quota: v1.WorkspaceQuota{MaxPods: 20},
			},
		}
		Expect(k8sClient.Create(ctx, ws)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, ws)) })

		// Once Composite Workspace reconciles, new namespace-network & namespace-quota exist and legacy objects are pruned.
		Eventually(func(g Gomega) {
			cur := &v1.Workspace{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(cur.Status.Conditions, v1.ConditionReady)).To(BeTrue())

			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: naming.NamespaceNetworkPolicyName}, &networkingv1.NetworkPolicy{})).To(Succeed())
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: naming.NamespaceResourceQuotaName}, &corev1.ResourceQuota{})).To(Succeed())
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: naming.NetworkPolicyName}, &networkingv1.NetworkPolicy{}))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: naming.ResourceQuotaName}, &corev1.ResourceQuota{}))).To(BeTrue())
		}, timeout, interval).Should(Succeed())

		// Deleting Workspace cleans up all 3 owned child CRs cleanly.
		Expect(k8sClient.Delete(ctx, ws)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, &v1.Workspace{}))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, &v1.NamespaceNetwork{}))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, &v1.NamespaceQuota{}))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, &v1.NamespaceQueue{}))).To(BeTrue())
		}, timeout, interval).Should(Succeed())
	})
})
