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
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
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
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/capacity"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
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
				WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
					DefaultInstanceType: "gpu-h200-1x",
				},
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

		// Deleting a Retain-policy Workspace deletes NamespaceQueue while detaching
		// NamespaceNetwork and NamespaceQuota so running Pods keep isolation and quotas.
		Expect(k8sClient.Delete(ctx, ws)).To(Succeed())
		DeferCleanup(func() {
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, &v1.NamespaceNetwork{ObjectMeta: metav1.ObjectMeta{Name: nsName}}))
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, &v1.NamespaceQuota{ObjectMeta: metav1.ObjectMeta{Name: nsName}}))
		})
		Eventually(func(g Gomega) {
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, &v1.Workspace{}))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, &v1.NamespaceQueue{}))).To(BeTrue())

			nn := &v1.NamespaceNetwork{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, nn)).To(Succeed())
			g.Expect(nn.OwnerReferences).To(BeEmpty())

			nq := &v1.NamespaceQuota{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, nq)).To(Succeed())
			g.Expect(nq.OwnerReferences).To(BeEmpty())
		}, timeout, interval).Should(Succeed())
	})
})

func TestNamespaceQueueFairSharingHoldAndDrainCohortMaxExecMetricsEvents(t *testing.T) {
	s := newControllerTestScheme(t)
	nsName := "team-v024-unit"
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}}
	weight := int32(4)
	odMax := metav1.Duration{Duration: 24 * time.Hour}
	spotMax := metav1.Duration{Duration: 2 * time.Hour}

	nq := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{
			Name:       nsName,
			UID:        types.UID("nq-uid-1"),
			Generation: 1,
		},
		Spec: v1.NamespaceQueueSpec{
			WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
				Cohort:            "dept-ai",
				FairSharingWeight: &weight,
				MaxExecutionTime:  &odMax,
				Spot: &v1.WorkspaceSpotQuota{
					MaxExecutionTime: &spotMax,
				},
				Guarantees: []v1.WorkspaceComputeQuota{{
					GPUModel:       "h800",
					RDMA:           true,
					GuaranteedGPUs: 4,
				}},
			},
		},
	}

	// Pre-seed live ClusterQueues with status.flavorsUsage so metrics capture BOTH OnDemand & Spot!
	odCQ := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": naming.QueueClusterQueue(nsName, naming.OndemandQueueName)},
		"status": map[string]any{
			"flavorsUsage": []any{
				map[string]any{
					"name": "h800-rdma",
					"resources": []any{
						map[string]any{"name": "nvidia.com/gpu", "total": "4"},
					},
				},
			},
		},
	}}
	odCQ.SetGroupVersionKind(kf.ClusterQueueGVK)
	spotCQ := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": naming.QueueClusterQueue(nsName, naming.SpotQueueName)},
		"status": map[string]any{
			"flavorsUsage": []any{
				map[string]any{
					"name": "mi300x",
					"resources": []any{
						map[string]any{"name": "amd.com/gpu", "total": "6"},
					},
				},
			},
		},
	}}
	spotCQ.SetGroupVersionKind(kf.ClusterQueueGVK)

	amdNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "amd-unit-1",
			Labels: map[string]string{"amd.com/gpu.product-name": "AMD-Instinct-MI300X"},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("64"),
				corev1.ResourceMemory: resource.MustParse("512Gi"),
				"amd.com/gpu":         resource.MustParse("8"),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithRESTMapper(newKueueTestRESTMapper(false)).
		WithStatusSubresource(&v1.NamespaceQueue{}).
		WithObjects(ns, nq, readyTestH800Node("h800-unit-1"), amdNode, odCQ, spotCQ).
		Build()

	rec := events.NewFakeRecorder(16)
	r := &NamespaceQueueReconciler{
		Client:              c,
		APIReader:           c,
		Config:              &platform.Loader{Reader: c, Namespace: platform.DefaultNamespace},
		Recorder:            rec,
		Kueue:               true,
		ResourcePoolEnabled: true,
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: nsName}}

	// 1. Initial reconcile: projects FairSharing, Cohort, MaxExecutionTime labels, metrics, and QueuesProjected event.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile 1: %v", err)
	}

	gotNS := &corev1.Namespace{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: nsName}, gotNS); err != nil {
		t.Fatal(err)
	}
	if gotNS.Labels[naming.LabelDefaultMaxExecTimeOnDemand] != "86400" ||
		gotNS.Labels[naming.LabelDefaultMaxExecTimeSpot] != "7200" {
		t.Fatalf("unexpected max-exec-time labels: %v", gotNS.Labels)
	}

	gotOD := &unstructured.Unstructured{}
	gotOD.SetGroupVersionKind(kf.ClusterQueueGVK)
	if err := c.Get(context.Background(), types.NamespacedName{Name: naming.QueueClusterQueue(nsName, naming.OndemandQueueName)}, gotOD); err != nil {
		t.Fatal(err)
	}
	if cn, _, _ := unstructured.NestedString(gotOD.Object, "spec", "cohortName"); cn != "dept-ai" {
		t.Fatalf("CQ cohortName = %q, want dept-ai", cn)
	}
	if fw, _, _ := unstructured.NestedString(gotOD.Object, "spec", "fairSharing", "weight"); fw != "4" {
		t.Fatalf("CQ fairSharing.weight = %q, want 4", fw)
	}

	// Verify Prometheus metrics for BOTH OnDemand & Spot + ModularReady!
	if v, ok := gatherControllerMetric(t, "workspace_queue_ready", map[string]string{"namespace": nsName}); !ok || v != 1 {
		t.Fatalf("workspace_queue_ready = %v (ok=%v), want 1", v, ok)
	}
	if v, ok := gatherControllerMetric(t, "workspace_queue_suspended", map[string]string{"namespace": nsName}); !ok || v != 0 {
		t.Fatalf("workspace_queue_suspended = %v (ok=%v), want 0", v, ok)
	}
	if v, ok := gatherControllerMetric(t, "workspace_modular_ready", map[string]string{"kind": "NamespaceQueue", "name": nsName}); !ok || v != 1 {
		t.Fatalf("workspace_modular_ready = %v (ok=%v), want 1", v, ok)
	}
	if v, ok := gatherControllerMetric(t, "workspace_queue_allocated_gpus", map[string]string{
		"namespace": nsName, "family": "h800-rdma", "queue_class": "OnDemand",
	}); !ok || v != 4 {
		t.Fatalf("OnDemand allocated GPUs metric = %v (ok=%v), want 4", v, ok)
	}
	if v, ok := gatherControllerMetric(t, "workspace_queue_allocated_gpus", map[string]string{
		"namespace": nsName, "family": "mi300x", "queue_class": "Spot",
	}); !ok || v != 6 {
		t.Fatalf("Spot allocated GPUs metric = %v (ok=%v), want 6", v, ok)
	}

	evs := drainRecorderEvents(rec)
	if len(evs) != 1 || !strings.Contains(evs[0], v1.ConditionQueues) {
		t.Fatalf("expected 1 QueuesProjected event, got %v", evs)
	}

	// Repeat steady-state reconcile => no duplicate events.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if evs := drainRecorderEvents(rec); len(evs) != 0 {
		t.Fatalf("expected no duplicate events on steady reconcile, got %v", evs)
	}

	// 2. Suspend with HoldAndDrain + clear spot.maxExecutionTime (falls back to spec.maxExecutionTime).
	curNQ := &v1.NamespaceQueue{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: nsName}, curNQ); err != nil {
		t.Fatal(err)
	}
	curNQ.Spec.Suspend = true
	curNQ.Spec.SuspendPolicy = v1.SuspendPolicyHoldAndDrain
	curNQ.Spec.Spot.MaxExecutionTime = nil
	curNQ.Generation = 2
	if err := c.Update(context.Background(), curNQ); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile Suspend: %v", err)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: naming.QueueClusterQueue(nsName, naming.OndemandQueueName)}, gotOD); err != nil {
		t.Fatal(err)
	}
	if sp, _, _ := unstructured.NestedString(gotOD.Object, "spec", "stopPolicy"); sp != "HoldAndDrain" {
		t.Fatalf("suspended CQ stopPolicy = %q, want HoldAndDrain", sp)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: nsName}, gotNS); err != nil {
		t.Fatal(err)
	}
	if gotNS.Labels[naming.LabelDefaultMaxExecTimeSpot] != "86400" {
		t.Fatalf("expected spot max-exec-time fallback to 86400, got %v", gotNS.Labels)
	}
	if v, _ := gatherControllerMetric(t, "workspace_queue_suspended", map[string]string{"namespace": nsName}); v != 1 {
		t.Fatalf("workspace_queue_suspended = %v, want 1", v)
	}
	evs = drainRecorderEvents(rec)
	if len(evs) != 1 || !strings.Contains(evs[0], reasonQueueSuspended) || !strings.Contains(evs[0], "HoldAndDrain") {
		t.Fatalf("expected Suspended HoldAndDrain event, got %v", evs)
	}

	// 3. Resume + test PoolNotFound Warning event and recovery.
	if err := c.Get(context.Background(), types.NamespacedName{Name: nsName}, curNQ); err != nil {
		t.Fatal(err)
	}
	curNQ.Spec.Suspend = false
	curNQ.Spec.MaxExecutionTime = nil
	curNQ.Generation = 3
	if err := c.Update(context.Background(), curNQ); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	evs = drainRecorderEvents(rec)
	if len(evs) != 1 || !strings.Contains(evs[0], reasonQueueResumed) {
		t.Fatalf("expected Resumed event, got %v", evs)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: nsName}, gotNS); err != nil {
		t.Fatal(err)
	}
	if _, ok := gotNS.Labels[naming.LabelDefaultMaxExecTimeOnDemand]; ok {
		t.Fatalf("expected ondemand max-exec-time label removed when unset, got %v", gotNS.Labels)
	}
	if _, ok := gotNS.Labels[naming.LabelDefaultMaxExecTimeSpot]; ok {
		t.Fatalf("expected spot max-exec-time label removed when unset, got %v", gotNS.Labels)
	}

	// Missing ResourcePool => PoolNotFound Warning event.
	if err := c.Get(context.Background(), types.NamespacedName{Name: nsName}, curNQ); err != nil {
		t.Fatal(err)
	}
	curNQ.Spec.ResourcePools = []string{"missing-pool"}
	curNQ.Generation = 4
	if err := c.Update(context.Background(), curNQ); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	evs = drainRecorderEvents(rec)
	if len(evs) != 1 || !strings.Contains(evs[0], corev1.EventTypeWarning) || !strings.Contains(evs[0], reasonPoolNotFound) {
		t.Fatalf("expected Warning PoolNotFound event, got %v", evs)
	}
	if v, _ := gatherControllerMetric(t, "workspace_queue_ready", map[string]string{"namespace": nsName}); v != 0 {
		t.Fatalf("workspace_queue_ready on PoolNotFound = %v, want 0", v)
	}

	// 4. Delete NamespaceQueue: cleans labels and deletes Prometheus metrics!
	if err := c.Get(context.Background(), types.NamespacedName{Name: nsName}, curNQ); err != nil {
		t.Fatal(err)
	}
	curNQ.Spec.ResourcePools = nil
	curNQ.Spec.MaxExecutionTime = &odMax
	if err := c.Update(context.Background(), curNQ); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(context.Background(), curNQ); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile Delete: %v", err)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: nsName}, gotNS); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{
		naming.LabelDefaultQueue,
		naming.LabelDefaultMaxExecTimeOnDemand,
		naming.LabelDefaultMaxExecTimeSpot,
		naming.LabelKueueManaged,
	} {
		if _, exists := gotNS.Labels[k]; exists {
			t.Fatalf("expected label %s cleaned on delete, got %v", k, gotNS.Labels)
		}
	}
	if _, ok := gatherControllerMetric(t, "workspace_queue_ready", map[string]string{"namespace": nsName}); ok {
		t.Fatalf("expected workspace_queue_ready metric deleted on cleanup")
	}
	if _, ok := gatherControllerMetric(t, "workspace_modular_ready", map[string]string{"kind": "NamespaceQueue", "name": nsName}); ok {
		t.Fatalf("expected workspace_modular_ready metric deleted on cleanup")
	}
}

func TestNamespaceQueueCatalogFastPathAndUsageOnlyStatusPath(t *testing.T) {
	s := newControllerTestScheme(t)
	const nsName = "team-fastpath"
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}}
	nq := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{Name: nsName, UID: "nq-fast-uid", Generation: 1},
		Spec: v1.NamespaceQueueSpec{
			ResourcePools: []string{"elastic-h800-rdma"},
			WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
				Guarantees: []v1.WorkspaceComputeQuota{{
					GPUModel:       "h800",
					RDMA:           true,
					GuaranteedGPUs: 4,
				}},
			},
		},
	}

	cat := NewClusterHardwareCatalog()
	cat.Update(
		capacity.ClusterCapacityResult{
			Phase:         phaseReady,
			InvariantHeld: true,
			Flavors: []capacity.FlavorStatus{{
				Flavor:          "h800-rdma",
				GPUModel:        "h800",
				GPUResource:     "nvidia.com/gpu",
				RDMA:            true,
				HealthyNodes:    8,
				SchedulableGPUs: 64,
			}},
		},
		[]v1.ResourcePool{{
			ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"},
			Spec:       v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true},
		}},
		[]string{"nvidia.com/gpu"},
		[]string{"rdma/hca"},
	)

	fc := fake.NewClientBuilder().
		WithScheme(s).
		WithRESTMapper(newKueueTestRESTMapper(false)).
		WithStatusSubresource(&v1.NamespaceQueue{}).
		WithObjects(ns, nq).
		Build()
	cc := &countingClient{Client: fc}
	r := &NamespaceQueueReconciler{
		Client:              cc,
		Catalog:             cat,
		Kueue:               true,
		ResourcePoolEnabled: true,
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: nsName}}

	// 1. Initial reconcile with Catalog populated does 0 Node lists & 0 ResourcePool lists!
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile 1: %v", err)
	}
	if cc.nodeLists.Load() != 0 || cc.poolLists.Load() != 0 {
		t.Fatalf("expected 0 Node/Pool lists with Catalog wired, got nodeLists=%d poolLists=%d",
			cc.nodeLists.Load(), cc.poolLists.Load())
	}

	// 2. Steady-state 2nd reconcile does 0 Apply calls via applyIfChanged!
	cc.resetCounts()
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile 2: %v", err)
	}
	if cc.applies.Load() != 0 || cc.nodeLists.Load() != 0 || cc.poolLists.Load() != 0 {
		t.Fatalf("expected 0 applies/nodeLists/poolLists on steady state, got applies=%d nodeLists=%d poolLists=%d",
			cc.applies.Load(), cc.nodeLists.Load(), cc.poolLists.Load())
	}

	// 3. ClusterQueue.Status.flavorsUsage update takes the fast status-only path (0 Applies, 0 LocalQueue lists)!
	cqName := naming.QueueClusterQueue(nsName, naming.OndemandQueueName)
	oldCQ := &unstructured.Unstructured{}
	oldCQ.SetGroupVersionKind(kf.ClusterQueueGVK)
	if err := fc.Get(context.Background(), client.ObjectKey{Name: cqName}, oldCQ); err != nil {
		t.Fatal(err)
	}
	newCQ := oldCQ.DeepCopy()
	_ = unstructured.SetNestedSlice(newCQ.Object, []any{
		map[string]any{
			"name": "h800-rdma",
			"resources": []any{
				map[string]any{"name": "nvidia.com/gpu", "total": "4"},
			},
		},
	}, "status", "flavorsUsage")
	if err := fc.Update(context.Background(), newCQ); err != nil {
		t.Fatal(err)
	}

	wq := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	defer wq.ShutDown()
	r.clusterQueueWatchHandler().Update(context.Background(), event.UpdateEvent{ObjectOld: oldCQ, ObjectNew: newCQ}, wq)
	if wq.Len() != 1 {
		t.Fatalf("expected 1 enqueued request from ClusterQueue usage change, got %d", wq.Len())
	}

	cc.resetCounts()
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile usage-only: %v", err)
	}
	if cc.applies.Load() != 0 || cc.nodeLists.Load() != 0 || cc.poolLists.Load() != 0 || cc.lqLists.Load() != 0 {
		t.Fatalf("usage-only fast path should skip applies & lists, got applies=%d nodeLists=%d poolLists=%d lqLists=%d",
			cc.applies.Load(), cc.nodeLists.Load(), cc.poolLists.Load(), cc.lqLists.Load())
	}
	var gotNQ v1.NamespaceQueue
	if err := fc.Get(context.Background(), req.NamespacedName, &gotNQ); err != nil {
		t.Fatal(err)
	}
	if gotNQ.Status.AllocatedGPUs["h800-rdma"] != 4 {
		t.Fatalf("AllocatedGPUs = %v, want h800-rdma=4", gotNQ.Status.AllocatedGPUs)
	}
}

func TestNamespaceQueueBugD4NonKueueLabelCleanup(t *testing.T) {
	s := newControllerTestScheme(t)
	isCtrl := true
	maxDur := metav1.Duration{Duration: time.Hour}

	// Case 1: !Kueue && !ResourcePoolEnabled on Workspace-owned NamespaceQueue clears stale Kueue labels.
	wsNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ws-nokueue",
			Labels: map[string]string{
				naming.LabelWorkspace:                  "ws-nokueue",
				naming.LabelDefaultQueue:               naming.OndemandQueueName,
				naming.LabelDefaultMaxExecTimeOnDemand: "3600",
				naming.LabelDefaultMaxExecTimeSpot:     "3600",
				naming.LabelKueueManaged:               valueTrue,
			},
		},
	}
	wsNQ := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ws-nokueue",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: v1.GroupVersion.String(),
				Kind:       naming.OwnerKindWorkspace,
				Name:       "ws-nokueue",
				UID:        "ws-uid-1",
				Controller: &isCtrl,
			}},
		},
		Spec: v1.NamespaceQueueSpec{
			WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
				DefaultInstanceType: "cpu-4c8g",
				MaxExecutionTime:    &maxDur,
			},
		},
	}
	fc1 := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&v1.NamespaceQueue{}).WithObjects(wsNS, wsNQ).Build()
	r1 := &NamespaceQueueReconciler{Client: fc1, Kueue: false, ResourcePoolEnabled: false}
	if _, err := r1.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "ws-nokueue"}}); err != nil {
		t.Fatalf("Case 1 Reconcile: %v", err)
	}
	var gotWSNS corev1.Namespace
	if err := fc1.Get(context.Background(), types.NamespacedName{Name: "ws-nokueue"}, &gotWSNS); err != nil {
		t.Fatal(err)
	}
	if gotWSNS.Labels[naming.LabelDefaultInstanceType] != "cpu-4c8g" {
		t.Fatalf("expected default-instance-type preserved, got %v", gotWSNS.Labels)
	}
	for _, stale := range []string{
		naming.LabelDefaultQueue,
		naming.LabelDefaultMaxExecTimeOnDemand,
		naming.LabelDefaultMaxExecTimeSpot,
		naming.LabelKueueManaged,
	} {
		if _, exists := gotWSNS.Labels[stale]; exists {
			t.Fatalf("Case 1: expected stale Kueue label %s cleared on Workspace-owned NS, got %v", stale, gotWSNS.Labels)
		}
	}

	// Case 2: !Kueue && ResourcePoolEnabled must NOT write default-queue or max-exec-time-* labels.
	rpNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "rp-nokueue",
			Labels: map[string]string{
				naming.LabelDefaultQueue:               naming.OndemandQueueName,
				naming.LabelDefaultMaxExecTimeOnDemand: "3600",
				naming.LabelDefaultMaxExecTimeSpot:     "3600",
				naming.LabelKueueManaged:               valueTrue,
			},
		},
	}
	rpNQ := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "rp-nokueue"},
		Spec: v1.NamespaceQueueSpec{
			WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
				DefaultInstanceType: "gpu-h800-1x",
				MaxExecutionTime:    &maxDur,
			},
		},
	}
	fc2 := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&v1.NamespaceQueue{}).WithObjects(rpNS, rpNQ).Build()
	r2 := &NamespaceQueueReconciler{Client: fc2, Kueue: false, ResourcePoolEnabled: true}
	if _, err := r2.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "rp-nokueue"}}); err != nil {
		t.Fatalf("Case 2 Reconcile: %v", err)
	}
	var gotRPNS corev1.Namespace
	if err := fc2.Get(context.Background(), types.NamespacedName{Name: "rp-nokueue"}, &gotRPNS); err != nil {
		t.Fatal(err)
	}
	if gotRPNS.Labels[naming.LabelDefaultInstanceType] != "gpu-h800-1x" {
		t.Fatalf("Case 2: expected default-instance-type set, got %v", gotRPNS.Labels)
	}
	for _, forbidden := range []string{
		naming.LabelDefaultQueue,
		naming.LabelDefaultMaxExecTimeOnDemand,
		naming.LabelDefaultMaxExecTimeSpot,
		naming.LabelKueueManaged,
	} {
		if _, exists := gotRPNS.Labels[forbidden]; exists {
			t.Fatalf("Case 2: label %s must not be written when Kueue=false, got %v", forbidden, gotRPNS.Labels)
		}
	}
}

func TestNamespaceQueueProjectsJobTTLAdmissionChecksAndActiveSchedule(t *testing.T) {
	s := newControllerTestScheme(t)
	nsName := "team-track-c-unit"
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}}
	ttl := int32(3600)

	nq := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{Name: nsName, UID: types.UID("nq-track-c"), Generation: 1},
		Spec: v1.NamespaceQueueSpec{
			WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
				DefaultQueue:        naming.OndemandQueueName,
				DefaultInstanceType: "nvidia-gpu",
				Guarantees: []v1.WorkspaceComputeQuota{{
					GPUModel:       "h800",
					RDMA:           true,
					GuaranteedGPUs: 4,
				}},
				DefaultJobTTLSecondsAfterFinished: &ttl,
				AdmissionChecks:                   []string{"provisioning-request"},
				Schedules: []v1.QuotaScheduleWindow{{
					Name:     "business-hours",
					Cron:     "0 9 * * *",
					Duration: metav1.Duration{Duration: 8 * time.Hour},
					Timezone: "UTC",
					Guarantees: []v1.WorkspaceComputeQuota{{
						GPUModel:       "h800",
						RDMA:           true,
						GuaranteedGPUs: 16,
					}},
				}},
			},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithRESTMapper(newKueueTestRESTMapper(false)).
		WithStatusSubresource(&v1.NamespaceQueue{}).
		WithObjects(ns, nq, readyTestH800Node("h800-track-c-1")).
		Build()

	activeAt := time.Date(2026, 3, 2, 10, 0, 0, 0, time.UTC)
	r := &NamespaceQueueReconciler{
		Client:              c,
		APIReader:           c,
		Config:              &platform.Loader{Reader: c, Namespace: platform.DefaultNamespace},
		Recorder:            events.NewFakeRecorder(16),
		Kueue:               true,
		ResourcePoolEnabled: true,
		Now:                 func() time.Time { return activeAt },
	}
	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: nsName}})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	gotNS := &corev1.Namespace{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: nsName}, gotNS); err != nil {
		t.Fatal(err)
	}
	if got := gotNS.Labels[naming.LabelDefaultJobTTL]; got != "3600" {
		t.Fatalf("default-job-ttl label = %q, want 3600", got)
	}

	gotNQ := &v1.NamespaceQueue{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: nsName}, gotNQ); err != nil {
		t.Fatal(err)
	}
	if gotNQ.Status.ActiveSchedule != "business-hours" {
		t.Fatalf("status.activeSchedule = %q, want business-hours", gotNQ.Status.ActiveSchedule)
	}

	odCQ := &unstructured.Unstructured{}
	odCQ.SetGroupVersionKind(kf.ClusterQueueGVK)
	if err := c.Get(context.Background(), types.NamespacedName{
		Name: naming.QueueClusterQueue(nsName, naming.OndemandQueueName),
	}, odCQ); err != nil {
		t.Fatal(err)
	}
	checks, _, _ := unstructured.NestedSlice(odCQ.Object, "spec", "admissionChecks")
	if len(checks) != 1 {
		t.Fatalf("admissionChecks = %v, want one entry", checks)
	}
	if name, _, _ := unstructured.NestedString(checks[0].(map[string]any), "name"); name != "provisioning-request" {
		t.Fatalf("admissionChecks[0].name = %q", name)
	}
	if quota := h800NominalQuota(t, odCQ); quota != "16" {
		t.Fatalf("h800-rdma nominalQuota = %q, want active window value 16", quota)
	}

	if res.RequeueAfter <= 0 {
		t.Fatalf("RequeueAfter = %v, want next schedule transition", res.RequeueAfter)
	}

	// Outside the window the baseline guarantees and the cleared TTL label must return.
	r.Now = func() time.Time { return activeAt.Add(12 * time.Hour) }
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: nsName}}); err != nil {
		t.Fatalf("Reconcile outside window: %v", err)
	}
	if err := c.Get(context.Background(), types.NamespacedName{
		Name: naming.QueueClusterQueue(nsName, naming.OndemandQueueName),
	}, odCQ); err != nil {
		t.Fatal(err)
	}
	if quota := h800NominalQuota(t, odCQ); quota != "4" {
		t.Fatalf("baseline nominalQuota = %q, want 4", quota)
	}
}

func h800NominalQuota(t *testing.T, cq *unstructured.Unstructured) string {
	t.Helper()
	groups, _, _ := unstructured.NestedSlice(cq.Object, "spec", "resourceGroups")
	for _, g := range groups {
		flavors, _ := g.(map[string]any)["flavors"].([]any)
		for _, f := range flavors {
			flavor, _ := f.(map[string]any)
			if flavor["name"] != "h800-rdma" {
				continue
			}
			resources, _ := flavor["resources"].([]any)
			for _, r := range resources {
				res, _ := r.(map[string]any)
				if res["name"] == "nvidia.com/gpu" {
					switch quota := res["nominalQuota"].(type) {
					case string:
						return quota
					case int64:
						return strconv.FormatInt(quota, 10)
					case float64:
						return strconv.FormatFloat(quota, 'f', -1, 64)
					}
					return ""
				}
			}
		}
	}
	return ""
}
