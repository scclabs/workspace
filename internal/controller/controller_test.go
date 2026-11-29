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
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	timeout    = 20 * time.Second
	interval   = 200 * time.Millisecond
	gpuProduct = "NVIDIA-GeForce-RTX-5090"
)

func createInstanceType(name, class, product string, gpus int64, cpu, memory string) {
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": instancetype.GVK.GroupVersion().String(),
		"kind":       instancetype.GVK.Kind,
		"metadata":   map[string]any{"name": name},
		"spec": map[string]any{
			"cpu": cpu, "memory": memory,
			"gpu":          map[string]any{"class": class, "product": product, "count": gpus},
			"nodeSelector": map[string]any{naming.LabelGPUProduct: product},
		},
	}}
	Expect(client.IgnoreAlreadyExists(k8sClient.Create(ctx, u))).To(Succeed())
}

func get(obj client.Object, ns, name string) func() error {
	return func() error { return k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, obj) }
}

var _ = Describe("workspace operator", Ordered, func() {
	const workspaceName = "demo"
	ns := workspaceName

	BeforeAll(func() {
		createInstanceType("rtx-5090.x2", "rtx-5090", gpuProduct, 2, "30", "240Gi")
	})

	It("sets up a 1:1 workspace namespace with quota, limitRange, isolation, and queue", func() {
		ws := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: workspaceName},
			Spec: v1.WorkspaceSpec{
				Quota:   v1.WorkspaceQuota{GPUs: []v1.GPUQuota{{Class: "rtx-5090", Count: 2}}},
				Network: v1.WorkspaceNetworkSpec{Isolation: v1.NetworkIsolated, DenyInternet: true},
			},
		}
		Expect(k8sClient.Create(ctx, ws)).To(Succeed())
		Eventually(func() bool {
			_ = k8sClient.Get(ctx, client.ObjectKeyFromObject(ws), ws)
			return meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionReady) &&
				ws.Status.Phase == "Running"
		}, timeout, interval).Should(BeTrue(), func() string { return fmt.Sprintf("%+v", ws.Status) })
		Expect(ws.Status.Namespace).To(Equal(ns))

		nsObj := &corev1.Namespace{}
		Expect(get(nsObj, "", ns)()).To(Succeed())
		Expect(nsObj.Labels).To(HaveKeyWithValue(naming.LabelWorkspace, workspaceName))

		rq := &corev1.ResourceQuota{}
		Expect(get(rq, ns, naming.ResourceQuotaName)()).To(Succeed())
		gpus := rq.Spec.Hard["requests.nvidia.com/gpu"]
		cpu := rq.Spec.Hard[corev1.ResourceRequestsCPU]
		Expect(gpus.Value()).To(Equal(int64(2)))
		Expect(cpu.String()).To(Equal("34"))

		lr := &corev1.LimitRange{}
		Expect(get(lr, ns, naming.LimitRangeName)()).To(Succeed())
		Expect(lr.Spec.Limits).To(HaveLen(1))
		Expect(lr.Spec.Limits[0].DefaultRequest).To(HaveKeyWithValue(corev1.ResourceCPU, resource.MustParse("100m")))
		Expect(lr.Spec.Limits[0].Default).To(BeEmpty())

		pc := &corev1.ConfigMap{}
		Expect(get(pc, ns, platform.ConfigMapName)()).To(Succeed())
		Expect(pc.Data).To(HaveKeyWithValue(platform.ConfigKey, testPlatformConfig))

		np := &networkingv1.NetworkPolicy{}
		Expect(get(np, ns, naming.NetworkPolicyName)()).To(Succeed())
		Expect(np.Spec.PolicyTypes).To(ConsistOf(networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress))

		cq := &unstructured.Unstructured{}
		cq.SetGroupVersionKind(kf.ClusterQueueGVK)
		Expect(get(cq, "", ns)()).To(Succeed())
		flavors, _, _ := unstructured.NestedSlice(cq.Object, "spec", "resourceGroups")
		Expect(fmt.Sprint(flavors)).To(ContainSubstring(naming.ResourceFlavor("rtx-5090")))
		Expect(fmt.Sprint(flavors)).To(ContainSubstring(naming.ResourceFlavor("cpu")))

		lq := &unstructured.Unstructured{}
		lq.SetGroupVersionKind(kf.LocalQueueGVK)
		Expect(get(lq, ns, naming.LocalQueueName)()).To(Succeed())
	})

	It("projects ComputeQuotas, SpotQuota, SubQueues, and Suspend freeze", func() {
		borrow := int32(4)
		computeWS := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: "compute-ws"},
			Spec: v1.WorkspaceSpec{
				Namespace: "custom-compute",
				Suspend:   true,
				ComputeQuotas: []v1.WorkspaceComputeQuota{{
					GPUModel:        "rtx-5090",
					GuaranteedGPUs:  2,
					BorrowLimitGPUs: &borrow,
				}},
				SpotQuota: &v1.WorkspaceSpotQuota{},
				SubQueues: []v1.WorkspaceSubQueue{{Name: "eval", QueueClass: "OnDemand"}},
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
			g.Expect(computeWS.Status.Phase).To(Equal("Suspended"))
			g.Expect(computeWS.Status.LocalQueue).To(Equal(naming.OndemandQueueName))
			g.Expect(computeWS.Status.Queues).To(HaveLen(3))
		}, timeout, interval).Should(Succeed())

		rq := &corev1.ResourceQuota{}
		Expect(get(rq, "custom-compute", naming.ResourceQuotaName)()).To(Succeed())
		podsQty := rq.Spec.Hard[corev1.ResourcePods]
		Expect(podsQty.Value()).To(Equal(int64(0)))

		odCQ := &unstructured.Unstructured{}
		odCQ.SetGroupVersionKind(kf.ClusterQueueGVK)
		Expect(get(odCQ, "", "custom-compute-ondemand")()).To(Succeed())
		sp, _, _ := unstructured.NestedString(odCQ.Object, "spec", "stopPolicy")
		Expect(sp).To(Equal("Hold"))

		evalLQ := &unstructured.Unstructured{}
		evalLQ.SetGroupVersionKind(kf.LocalQueueGVK)
		Expect(get(evalLQ, "custom-compute", "eval")()).To(Succeed())

		Expect(get(computeWS, "", "compute-ws")()).To(Succeed())
		computeWS.Spec.Suspend = false
		Expect(k8sClient.Update(ctx, computeWS)).To(Succeed())
		Eventually(func() string {
			_ = get(computeWS, "", "compute-ws")()
			return computeWS.Status.Phase
		}, timeout, interval).Should(Equal("Running"))
	})

	It("updates NetworkPolicy egress allowlist and removes policy when set to None", func() {
		ws := &v1.Workspace{}
		Expect(get(ws, "", workspaceName)()).To(Succeed())
		ws.Spec.Network.EgressMode = v1.EgressModeAllowlist
		ws.Spec.Network.EgressAllowCIDRs = []string{"10.20.0.0/16"}
		Expect(k8sClient.Update(ctx, ws)).To(Succeed())

		Eventually(func() string {
			np := &networkingv1.NetworkPolicy{}
			if get(np, ns, naming.NetworkPolicyName)() != nil {
				return ""
			}
			return fmt.Sprint(np.Spec.Egress)
		}, timeout, interval).Should(ContainSubstring("10.20.0.0/16"))

		Expect(get(ws, "", workspaceName)()).To(Succeed())
		ws.Spec.Network.Isolation = v1.NetworkNone
		Expect(k8sClient.Update(ctx, ws)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(get(&networkingv1.NetworkPolicy{}, ns, naming.NetworkPolicyName)())
		}, timeout, interval).Should(BeTrue())
	})

	It("copies platform config changes into workspace namespaces", func() {
		src := &corev1.ConfigMap{}
		Expect(get(src, configNamespace, platform.ConfigMapName)()).To(Succeed())
		changed := testPlatformConfig + "# edited\n"
		src.Data[platform.ConfigKey] = changed
		Expect(k8sClient.Update(ctx, src)).To(Succeed())
		DeferCleanup(func() {
			Expect(get(src, configNamespace, platform.ConfigMapName)()).To(Succeed())
			src.Data[platform.ConfigKey] = testPlatformConfig
			Expect(k8sClient.Update(ctx, src)).To(Succeed())
		})
		Eventually(func() string {
			pc := &corev1.ConfigMap{}
			_ = get(pc, ns, platform.ConfigMapName)()
			return pc.Data[platform.ConfigKey]
		}, timeout, interval).Should(Equal(changed))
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
})
