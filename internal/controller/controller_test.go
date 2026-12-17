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
	"time"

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
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	timeout    = 20 * time.Second
	interval   = 200 * time.Millisecond
	gpuProduct = "NVIDIA-GeForce-RTX-5090"
)

func get(obj client.Object, ns, name string) func() error {
	return func() error { return k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, obj) }
}

var _ = Describe("workspace operator", Ordered, func() {
	const workspaceName = "demo"
	ns := workspaceName

	It("sets up a 1:1 workspace namespace with isolation, Kueue queues, root Cohort, and no LimitRange/compute ResourceQuota", func() {
		ws := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: workspaceName},
			Spec: v1.WorkspaceSpec{
				DisplayName: "Demo Workspace",
				Compute: &v1.WorkspaceComputeSpec{
					Reserved: &v1.WorkspaceReservedQueueSpec{
						Quotas: []v1.WorkspaceReservedQuota{{
							GPUModel: "5090",
							GPUs:     4,
						}},
					},
				},
				Network: &v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeDenyAll},
			},
		}
		Expect(k8sClient.Create(ctx, ws)).To(Succeed())
		Eventually(func() bool {
			_ = k8sClient.Get(ctx, client.ObjectKeyFromObject(ws), ws)
			return meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionReady) &&
				ws.Status.Phase == phaseRunning
		}, timeout, interval).Should(BeTrue(), func() string { return fmt.Sprintf("%+v", ws.Status) })
		Expect(ws.Status.Namespace).To(Equal(ns))
		Expect(ws.Status.LocalQueue).To(Equal(naming.ReservedQueueName))
		Expect(ws.Status.ClusterQueue).To(Equal(naming.QueueClusterQueue(ns, naming.ReservedQueueName)))

		nsObj := &corev1.Namespace{}
		Expect(get(nsObj, "", ns)()).To(Succeed())
		Expect(nsObj.Labels).To(HaveKeyWithValue(naming.LabelWorkspace, workspaceName))

		// No ResourceQuota or LimitRange or copied platform ConfigMap when no caps configured.
		Expect(apierrors.IsNotFound(get(&corev1.ResourceQuota{}, ns, naming.NamespaceResourceQuotaName)())).To(BeTrue())
		Expect(apierrors.IsNotFound(get(&corev1.ConfigMap{}, ns, platform.ConfigMapName)())).To(BeTrue())
		lrList := &corev1.LimitRangeList{}
		Expect(k8sClient.List(ctx, lrList, client.InNamespace(ns))).To(Succeed())
		Expect(lrList.Items).To(BeEmpty())

		np := &networkingv1.NetworkPolicy{}
		Expect(get(np, ns, naming.NamespaceNetworkPolicyName)()).To(Succeed())
		Expect(np.Spec.PolicyTypes).To(ConsistOf(networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress))

		// Root Cohort ("root-gpu-pool") projected by CohortProjectionReconciler.
		cohort := &unstructured.Unstructured{}
		cohort.SetGroupVersionKind(kueue.CohortGVK)
		Eventually(get(cohort, "", naming.RootCohort), timeout, interval).Should(Succeed())

		resLQ := &unstructured.Unstructured{}
		resLQ.SetGroupVersionKind(kueue.LocalQueueGVK)
		Expect(get(resLQ, ns, naming.ReservedQueueName)()).To(Succeed())

		odCQ := &unstructured.Unstructured{}
		odCQ.SetGroupVersionKind(kueue.ClusterQueueGVK)
		Eventually(get(odCQ, "", naming.SharedClusterQueue(naming.RootCohort, naming.OndemandQueueName)), timeout, interval).Should(Succeed())
		cohortName, _, _ := unstructured.NestedString(odCQ.Object, "spec", "cohortName")
		Expect(cohortName).To(Equal(naming.RootCohort))
		thresh, found, _ := unstructured.NestedInt64(odCQ.Object, "spec", "preemption", "borrowWithinCohort", "maxPriorityThreshold")
		Expect(found).To(BeTrue())
		Expect(thresh).To(Equal(int64(-100)))

		odLQ := &unstructured.Unstructured{}
		odLQ.SetGroupVersionKind(kueue.LocalQueueGVK)
		Expect(get(odLQ, ns, naming.OndemandQueueName)()).To(Succeed())
		spotLQ := &unstructured.Unstructured{}
		spotLQ.SetGroupVersionKind(kueue.LocalQueueGVK)
		Expect(get(spotLQ, ns, naming.SpotQueueName)()).NotTo(Succeed())
	})

	It("projects three-tier reserved/ondemand/spot queues and Suspend freeze", func() {
		allowTrue := true
		maxStorage := resource.MustParse("500Gi")
		computeWS := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: "compute-ws"},
			Spec: v1.WorkspaceSpec{
				Namespace: "custom-compute",
				Suspend:   true,
				Quota: &v1.WorkspaceQuota{
					MaxPods:    12,
					MaxStorage: &maxStorage,
				},
				Compute: &v1.WorkspaceComputeSpec{
					Reserved: &v1.WorkspaceReservedQueueSpec{
						Quotas: []v1.WorkspaceReservedQuota{{
							GPUModel: "5090",
							GPUs:     2,
						}},
					},
					OnDemand: &v1.WorkspaceElasticQueueSpec{
						Enabled:             &allowTrue,
						BorrowLimitByFamily: map[string]int32{"5090": 4},
					},
					Spot: &v1.WorkspaceElasticQueueSpec{
						Enabled: &allowTrue,
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, computeWS)).To(Succeed())
		DeferCleanup(func() {
			cur := &v1.Workspace{}
			if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(computeWS), cur); err == nil {
				cur.Spec.DeletionPolicy = v1.DeletionDelete
				_ = k8sClient.Update(ctx, cur)
				_ = k8sClient.Delete(ctx, cur)
			}
		})

		Eventually(func(g Gomega) {
			g.Expect(get(computeWS, "", "compute-ws")()).To(Succeed())
			g.Expect(computeWS.Status.Namespace).To(Equal("custom-compute"))
			g.Expect(computeWS.Status.Phase).To(Equal(phaseSuspended))
			g.Expect(computeWS.Status.LocalQueue).To(Equal(naming.ReservedQueueName))
			g.Expect(computeWS.Status.Queues).To(HaveLen(3))
		}, timeout, interval).Should(Succeed())

		rq := &corev1.ResourceQuota{}
		Expect(get(rq, "custom-compute", naming.NamespaceResourceQuotaName)()).To(Succeed())
		Expect(rq.Spec.Hard).To(HaveKey(corev1.ResourcePods))
		Expect(rq.Spec.Hard).To(HaveKey(corev1.ResourceRequestsStorage))
		Expect(rq.Spec.Hard).NotTo(HaveKey(corev1.ResourceRequestsCPU))
		Expect(rq.Spec.Hard).NotTo(HaveKey(corev1.ResourceRequestsMemory))
		podsQty := rq.Spec.Hard[corev1.ResourcePods]
		Expect(podsQty.Value()).To(Equal(int64(0)))

		odCQ := &unstructured.Unstructured{}
		odCQ.SetGroupVersionKind(kueue.ClusterQueueGVK)
		Expect(get(odCQ, "", "custom-compute-ondemand")()).To(Succeed())
		sp, _, _ := unstructured.NestedString(odCQ.Object, "spec", "stopPolicy")
		Expect(sp).To(Equal("Hold"))

		spotLQ := &unstructured.Unstructured{}
		spotLQ.SetGroupVersionKind(kueue.LocalQueueGVK)
		Expect(get(spotLQ, "custom-compute", naming.SpotQueueName)()).To(Succeed())

		Expect(get(computeWS, "", "compute-ws")()).To(Succeed())
		computeWS.Spec.Suspend = false
		Expect(k8sClient.Update(ctx, computeWS)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(get(computeWS, "", "compute-ws")()).To(Succeed())
			g.Expect(computeWS.Status.Phase).To(Equal(phaseRunning))
			curRQ := &corev1.ResourceQuota{}
			g.Expect(get(curRQ, "custom-compute", naming.NamespaceResourceQuotaName)()).To(Succeed())
			qty := curRQ.Spec.Hard[corev1.ResourcePods]
			g.Expect(qty.Value()).To(Equal(int64(12)))
		}, timeout, interval).Should(Succeed())
	})

	It("updates NetworkPolicy egress allowlist and removes policy when isolation and egress are unrestricted", func() {
		ws := &v1.Workspace{}
		Expect(get(ws, "", workspaceName)()).To(Succeed())
		ws.Spec.Network.EgressMode = v1.EgressModeAllowlist
		ws.Spec.Network.EgressAllowCIDRs = []string{"198.51.100.0/24", "10.20.0.0/16"}
		Expect(k8sClient.Update(ctx, ws)).To(Succeed())

		Eventually(func() string {
			np := &networkingv1.NetworkPolicy{}
			if get(np, ns, naming.NamespaceNetworkPolicyName)() != nil {
				return ""
			}
			return fmt.Sprint(np.Spec.Egress)
		}, timeout, interval).Should(And(
			ContainSubstring("198.51.100.0/24"),
			Not(ContainSubstring("10.20.0.0/16")),
		))

		Expect(get(ws, "", workspaceName)()).To(Succeed())
		isoFalse := false
		ws.Spec.Network.IsolateCrossWorkspace = &isoFalse
		ws.Spec.Network.EgressMode = v1.EgressModeAllowAll
		ws.Spec.Network.EgressAllowCIDRs = nil
		Expect(k8sClient.Update(ctx, ws)).To(Succeed())
		// Default platform IMDS egress deny keeps the NetworkPolicy active even when unrestricted.
		Eventually(func() string {
			np := &networkingv1.NetworkPolicy{}
			if get(np, ns, naming.NamespaceNetworkPolicyName)() != nil {
				return ""
			}
			return fmt.Sprint(np.Spec.Egress)
		}, timeout, interval).Should(ContainSubstring("169.254.169.254/32"))

		// Clearing platform defaultEgressDenyCIDRs and intranetCIDRs removes the NetworkPolicy when fully unrestricted.
		cm := &corev1.ConfigMap{}
		Expect(get(cm, configNamespace, platform.ConfigMapName)()).To(Succeed())
		origConfig := cm.Data[platform.ConfigKey]
		cm.Data[platform.ConfigKey] = origConfig + "  defaultEgressDenyCIDRs: []\n  intranetCIDRs: []\n"
		Expect(k8sClient.Update(ctx, cm)).To(Succeed())
		DeferCleanup(func() {
			curCM := &corev1.ConfigMap{}
			if get(curCM, configNamespace, platform.ConfigMapName)() == nil {
				curCM.Data[platform.ConfigKey] = origConfig
				_ = k8sClient.Update(ctx, curCM)
			}
		})
		Eventually(func() bool {
			return apierrors.IsNotFound(get(&networkingv1.NetworkPolicy{}, ns, naming.NamespaceNetworkPolicyName)())
		}, timeout, interval).Should(BeTrue())
	})

	It("refuses to adopt a foreign namespace", func() {
		Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "taken"}})).To(Succeed())
		ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "taken"}}
		Expect(k8sClient.Create(ctx, ws)).To(Succeed())
		Eventually(func() string {
			_ = k8sClient.Get(ctx, client.ObjectKeyFromObject(ws), ws)
			if c := meta.FindStatusCondition(ws.Status.Conditions, v1.ConditionReady); c != nil {
				return c.Reason
			}
			return ""
		}, timeout, interval).Should(Equal("NamespaceConflict"))
	})

	It("deletes the namespace and queues with deletionPolicy Delete", func() {
		ws := &v1.Workspace{}
		Expect(get(ws, "", workspaceName)()).To(Succeed())
		ws.Spec.DeletionPolicy = v1.DeletionDelete
		Expect(k8sClient.Update(ctx, ws)).To(Succeed())
		Expect(k8sClient.Delete(ctx, ws)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(get(&v1.Workspace{}, "", workspaceName)())
		}, timeout, interval).Should(BeTrue())
		nsObj := &corev1.Namespace{}
		Expect(get(nsObj, "", ns)()).To(Succeed())
		Expect(nsObj.DeletionTimestamp.IsZero()).To(BeFalse())
	})

	// F2: omitting spec.network must not silently leave the workspace namespace without any
	// NetworkPolicy. An omitted field now behaves like `network: {}`: east-west isolation on,
	// platform egress deny defaults (IMDS, intranet) applied.
	It("projects platform default isolation when spec.network is omitted", func() {
		ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "omitnet"}}
		Expect(k8sClient.Create(ctx, ws)).To(Succeed())
		DeferCleanup(func() {
			cur := &v1.Workspace{}
			if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(ws), cur); err == nil {
				cur.Spec.DeletionPolicy = v1.DeletionDelete
				_ = k8sClient.Update(ctx, cur)
				_ = k8sClient.Delete(ctx, cur)
			}
		})

		Eventually(func(g Gomega) {
			np := &networkingv1.NetworkPolicy{}
			g.Expect(get(np, "omitnet", naming.NamespaceNetworkPolicyName)()).To(Succeed())
			g.Expect(np.Spec.PolicyTypes).To(ConsistOf(networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress))
			// Platform default egress deny (cloud metadata) must be enforced, i.e. carried as an
			// Except entry on a deny-everything peer and never as a reachable allow peer.
			inExcept, allowPeer := imdsDenyShape(np)
			g.Expect(inExcept).To(BeTrue(), "IMDS not denied via IPBlock.Except; egress=%+v", np.Spec.Egress)
			g.Expect(allowPeer).To(BeFalse(), "IMDS projected as an allow peer; egress=%+v", np.Spec.Egress)
			// East-west isolation: no allow-all ingress rule may be projected.
			g.Expect(np.Spec.Ingress).NotTo(BeEmpty())
			for _, rule := range np.Spec.Ingress {
				g.Expect(rule.From).NotTo(BeEmpty())
			}
			// The namespace must advertise the isolation the operator now enforces.
			nsObj := &corev1.Namespace{}
			g.Expect(get(nsObj, "", "omitnet")()).To(Succeed())
			g.Expect(nsObj.Labels[naming.LabelNetworkIsolated]).To(Equal(valueTrue))
		}, timeout, interval).Should(Succeed())
	})
})
