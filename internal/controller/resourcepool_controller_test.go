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
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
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

func TestResourcePoolBugB1MultiVendorGPUWarmingAndEvents(t *testing.T) {
	s := newControllerTestScheme(t)
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: `defaultHotSpareNodes: 1
compute:
  reservedEnabled: false
  ondemandEnabled: false
gpu:
  resourceNames:
    - enflame.com/gcu
`,
		},
	}

	gcuNode1 := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gcu-node-1",
			Labels: map[string]string{
				"pool-group":            "gcu",
				naming.LabelGPUProduct:  "Enflame-GCU",
				naming.LabelGPUModel:    "gcu",
				naming.LabelNetworkRDMA: valueFalse,
			},
		},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{Key: naming.TaintNodeWarming, Effect: corev1.TaintEffectNoSchedule}},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("64"),
				corev1.ResourceMemory: resource.MustParse("256Gi"),
				"enflame.com/gcu":     resource.MustParse("8"),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	gcuNode2 := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gcu-node-2",
			Labels: map[string]string{
				"pool-group":            "gcu",
				naming.LabelGPUProduct:  "Enflame-GCU",
				naming.LabelGPUModel:    "gcu",
				naming.LabelNetworkRDMA: valueFalse,
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("64"),
				corev1.ResourceMemory: resource.MustParse("256Gi"),
				"enflame.com/gcu":     resource.MustParse("8"),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "gcu-pod", Namespace: "default"},
		Spec: corev1.PodSpec{
			NodeName: "gcu-node-2",
			Containers: []corev1.Container{{
				Name: "c",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{"enflame.com/gcu": resource.MustParse("3")},
				},
			}},
		},
	}
	pool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-gcu"},
		Spec: v1.ResourcePoolSpec{
			GPUModel:     "gcu",
			NodeSelector: map[string]string{"pool-group": "gcu"},
		},
	}
	resFalse := false
	wsDisabled := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "aaa-disabled"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Enabled: &resFalse,
					Quotas:  []v1.WorkspaceReservedQuota{{GPUModel: "gcu", GPUs: 4}},
				},
			},
		},
	}
	wsInheritedOff := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "bbb-inherited-off"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{{GPUModel: "gcu", GPUs: 4}},
				},
			},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.ResourcePool{}).
		WithIndex(&v1.Workspace{}, IndexQueueGuaranteeFamily, ExtractWorkspaceReservedFamilies).
		WithObjects(cfgCM, gcuNode1, gcuNode2, pod, pool, wsDisabled, wsInheritedOff).
		Build()

	rec := events.NewFakeRecorder(16)
	r := &ResourcePoolReconciler{
		Client:   c,
		Config:   &platform.Loader{Reader: c, Namespace: platform.DefaultNamespace},
		Recorder: rec,
	}
	req := ctrl.Request{NamespacedName: client.ObjectKey{Name: "pool-gcu"}}

	// 1. Reconcile clears node-warming on custom-GPU node, counts custom GPUs, skips disabled ondemand queues for hot-spare.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile 1: %v", err)
	}
	gotNode := &corev1.Node{}
	if err := c.Get(context.Background(), client.ObjectKey{Name: "gcu-node-1"}, gotNode); err != nil {
		t.Fatal(err)
	}
	if instancetype.NodeHasTaintKey(gotNode, naming.TaintNodeWarming) {
		t.Fatalf("expected node-warming taint cleared for ready custom-GPU node")
	}
	gotPool := &v1.ResourcePool{}
	if err := c.Get(context.Background(), client.ObjectKey{Name: "pool-gcu"}, gotPool); err != nil {
		t.Fatal(err)
	}
	if gotPool.Status.TotalGPU != 16 || gotPool.Status.AllocatedGPU != 3 || gotPool.Status.FreeGPU != 13 {
		t.Fatalf("unexpected custom GPU counts: %+v", gotPool.Status)
	}
	if gotPool.Status.HotSpareGPU != 0 {
		t.Fatalf("expected HotSpareGPU=0 when all guaranteed queues have ondemandEnabled=false, got %d", gotPool.Status.HotSpareGPU)
	}
	evs := drainRecorderEvents(rec)
	if len(evs) != 1 || !strings.Contains(evs[0], "NodeWarmingCleared") {
		t.Fatalf("expected NodeWarmingCleared event, got %v", evs)
	}

	// 2. Adding an explicitly enabled reserved queue alongside disabled queues (indexed!) MUST trigger hot-spare deduction.
	resTrue := true
	wsActive := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "zzz-active"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Enabled: &resTrue,
					Quotas:  []v1.WorkspaceReservedQuota{{GPUModel: "gcu", GPUs: 4}},
				},
			},
		},
	}
	if err := c.Create(context.Background(), wsActive); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKey{Name: "pool-gcu"}, gotPool); err != nil {
		t.Fatal(err)
	}
	if gotPool.Status.HotSpareGPU != 8 {
		t.Fatalf("expected HotSpareGPU=8 when active ondemand queue exists, got %d", gotPool.Status.HotSpareGPU)
	}

	// 3. Node goes NotReady -> PoolDegraded Warning event (once), then recovers -> PoolRecovered Normal event (once).
	if err := c.Get(context.Background(), client.ObjectKey{Name: "gcu-node-2"}, gotNode); err != nil {
		t.Fatal(err)
	}
	gotNode.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}
	if err := c.Status().Update(context.Background(), gotNode); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	evs = drainRecorderEvents(rec)
	if len(evs) != 1 || !strings.Contains(evs[0], corev1.EventTypeWarning) || !strings.Contains(evs[0], "PoolDegraded") {
		t.Fatalf("expected Warning PoolDegraded event, got %v", evs)
	}
	// Repeat reconcile while still Degraded -> no duplicate event.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if evs := drainRecorderEvents(rec); len(evs) != 0 {
		t.Fatalf("expected no duplicate PoolDegraded event, got %v", evs)
	}

	// Recover node to Ready -> Normal PoolRecovered event.
	gotNode.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	if err := c.Status().Update(context.Background(), gotNode); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	evs = drainRecorderEvents(rec)
	if len(evs) != 1 || !strings.Contains(evs[0], corev1.EventTypeNormal) || !strings.Contains(evs[0], "PoolRecovered") {
		t.Fatalf("expected Normal PoolRecovered event, got %v", evs)
	}
}

func TestResourcePoolBucketsTruncationDebounceMetricsAndSafePatches(t *testing.T) {
	s := newControllerTestScheme(t)
	accounting := NewNodeAccountingStore()

	// 5 schedulable nodes with 8 GPUs each; allocated GPUs: 8, 6, 6, 0, 0 -> freeGPUs: 0, 2, 2, 8, 8.
	allocPerNode := []int64{8, 6, 6, 0, 0}
	objs := make([]client.Object, 0, 2+len(allocPerNode)+1)
	objs = append(objs,
		&v1.ResourcePool{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "elastic-h800-scale",
				Generation:  1,
				Annotations: map[string]string{naming.AnnotationAutoManaged: valueTrue},
			},
			Spec: v1.ResourcePoolSpec{
				GPUModel:     "h800",
				NodeSelector: map[string]string{naming.LabelAutoPool: "elastic-h800-scale"},
			},
		},
		&v1.ResourcePool{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "elastic-other",
				Annotations: map[string]string{naming.AnnotationAutoManaged: valueTrue},
			},
			Spec:   v1.ResourcePoolSpec{GPUModel: "a100", NodeSelector: map[string]string{naming.LabelAutoPool: "elastic-other"}},
			Status: v1.ResourcePoolStatus{TotalNodes: 4},
		},
	)
	for i, alloc := range allocPerNode {
		name := fmt.Sprintf("h800-node-%d", i)
		objs = append(objs, &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name: name,
				Labels: map[string]string{
					naming.LabelAutoPool:   "elastic-h800-scale",
					naming.LabelGPUProduct: "NVIDIA-H800",
				},
			},
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{
					corev1.ResourceCPU:       resource.MustParse("64"),
					corev1.ResourceMemory:    resource.MustParse("512Gi"),
					instancetype.ResourceGPU: resource.MustParse("8"),
				},
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			},
		})
		if alloc > 0 {
			accounting.OnAdd(&corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("p-%d", i), Namespace: "team-a", UID: types.UID(fmt.Sprintf("uid-%d", i))},
				Spec: corev1.PodSpec{
					NodeName: name,
					Containers: []corev1.Container{{
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{instancetype.ResourceGPU: *resource.NewQuantity(alloc, resource.DecimalSI)},
						},
					}},
				},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			}, false)
		}
	}
	// Add a warming NotReady node to verify Reconcile does NOT return unconditional 10s RequeueAfter.
	objs = append(objs, &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "h800-warming",
			Labels: map[string]string{naming.LabelAutoPool: "elastic-h800-scale"},
		},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{Key: naming.TaintNodeWarming, Effect: corev1.TaintEffectNoSchedule}},
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}},
		},
	})

	fc := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&v1.ResourcePool{}).WithObjects(objs...).Build()
	cc := &countingClient{Client: fc}
	now := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	r := &ResourcePoolReconciler{
		Client:                    cc,
		Accounting:                accounting,
		MaxNodeSlotsInStatus:      3,
		PodStatusDebounceInterval: 2 * time.Second,
		Now:                       func() time.Time { return now },
	}
	req := ctrl.Request{NamespacedName: client.ObjectKey{Name: "elastic-h800-scale"}}

	// 1. Reconcile computes FreeGPUBuckets, truncates NodeSlots (>3), and emits no 10s warming poll!
	res, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("Reconcile 1: %v", err)
	}
	if res.RequeueAfter != 0 {
		t.Fatalf("expected no unconditional warming RequeueAfter, got %v", res.RequeueAfter)
	}
	var got v1.ResourcePool
	if err := fc.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	wantBuckets := map[string]int32{"0": 1, "2": 2, "8": 2}
	if !maps.Equal(got.Status.FreeGPUBuckets, wantBuckets) {
		t.Fatalf("FreeGPUBuckets = %v, want %v", got.Status.FreeGPUBuckets, wantBuckets)
	}
	if !got.Status.NodeSlotsTruncated || len(got.Status.NodeSlots) != 0 {
		t.Fatalf("expected truncated NodeSlots (nil), got truncated=%v len=%d", got.Status.NodeSlotsTruncated, len(got.Status.NodeSlots))
	}

	// 2. Pod-driven reconcile within 2s debounce window coalesces with RequeueAfter.
	r.markPoolPodDriven(req.Name)
	now = now.Add(500 * time.Millisecond)
	cc.resetCounts()
	res, err = r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter != 1500*time.Millisecond || cc.nodeLists.Load() != 0 {
		t.Fatalf("expected debounced RequeueAfter=1.5s and 0 node lists, got requeue=%v lists=%d", res.RequeueAfter, cc.nodeLists.Load())
	}

	// Urgent Node/Spec update bypasses debounce immediately.
	r.markPoolUrgent(req.Name)
	res, err = r.Reconcile(context.Background(), req)
	if err != nil || res.RequeueAfter != 0 || cc.nodeLists.Load() == 0 {
		t.Fatalf("expected urgent reconcile to run immediately: requeue=%v lists=%d err=%v", res.RequeueAfter, cc.nodeLists.Load(), err)
	}

	// 3. Auto-shrink watch mapper wakes ONLY affected pool, never unrelated auto-managed pools!
	var node0 corev1.Node
	if err := fc.Get(context.Background(), client.ObjectKey{Name: "h800-node-0"}, &node0); err != nil {
		t.Fatal(err)
	}
	reqs := r.poolsForNode(context.Background(), &node0)
	if len(reqs) != 1 || reqs[0].Name != "elastic-h800-scale" {
		t.Fatalf("poolsForNode should map only to elastic-h800-scale, got %v", reqs)
	}

	// 4. Deleting pool without finalizer cleans up Prometheus gauge (#8 P0-1).
	if _, ok := gatherControllerMetric(t, "workspace_resourcepool_gpu_total", map[string]string{"pool": req.Name}); !ok {
		t.Fatal("expected pool metric present before deletion")
	}
	if err := fc.Delete(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if _, ok := gatherControllerMetric(t, "workspace_resourcepool_gpu_total", map[string]string{"pool": req.Name}); ok {
		t.Fatal("expected pool metric deleted when pool removed without finalizer")
	}
}

func TestResourcePoolSyncTaintsSkipsNoOpAndPreservesServerAnnotations(t *testing.T) {
	s := newControllerTestScheme(t)
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "taint-node-1",
			Labels: map[string]string{"team": "alpha"},
			Annotations: map[string]string{
				"csi.volume.kubernetes.io/nodeid": `{"csi":"keep-me"}`,
			},
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	pool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "alpha-pool"},
		Spec: v1.ResourcePoolSpec{
			NodeSelector: map[string]string{"team": "alpha"},
			Taints: []v1.ResourcePoolTaint{
				{Key: naming.TaintDedicatedPool, Value: "alpha", Effect: "NoSchedule"},
				{Key: "extra-taint", Value: "1", Effect: "NoSchedule"},
			},
		},
	}
	fc := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&v1.ResourcePool{}).WithObjects(node, pool).Build()
	cc := &countingClient{Client: fc}
	r := &ResourcePoolReconciler{Client: cc, Accounting: NewNodeAccountingStore()}
	req := ctrl.Request{NamespacedName: client.ObjectKey{Name: "alpha-pool"}}

	// 1. Initial reconcile applies taints.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if cc.nodePatches.Load() != 1 {
		t.Fatalf("expected 1 node patch on initial taint sync, got %d", cc.nodePatches.Load())
	}

	// 2. Steady-state reconcile skips DeepCopy and issues 0 Node patches!
	cc.resetCounts()
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if cc.nodePatches.Load() != 0 {
		t.Fatalf("expected 0 node patches on steady-state reconcile, got %d", cc.nodePatches.Load())
	}

	// 3. Removing one taint from pool.Spec.Taints removes it from the Node.
	if err := fc.Get(context.Background(), req.NamespacedName, pool); err != nil {
		t.Fatal(err)
	}
	pool.Spec.Taints = []v1.ResourcePoolTaint{{Key: naming.TaintDedicatedPool, Value: "alpha", Effect: "NoSchedule"}}
	if err := fc.Update(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	var gotNode corev1.Node
	if err := fc.Get(context.Background(), client.ObjectKey{Name: "taint-node-1"}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if instancetype.NodeHasTaintKey(&gotNode, "extra-taint") {
		t.Fatalf("expected removed pool taint extra-taint to be stripped, got %+v", gotNode.Spec.Taints)
	}

	// 4. Clearing AnnotationManagedPoolTaints from a stripped cached copy preserves unrelated server annotations!
	stripped := gotNode.DeepCopy()
	if _, err := StripNodeCacheTransform()(stripped); err != nil {
		t.Fatal(err)
	}
	mod := stripped.DeepCopy()
	mod.Spec.Taints = nil
	delete(mod.Annotations, naming.AnnotationManagedPoolTaints)
	if err := patchNodePoolMetadata(context.Background(), fc, stripped, mod); err != nil {
		t.Fatalf("patchNodePoolMetadata: %v", err)
	}
	if err := fc.Get(context.Background(), client.ObjectKey{Name: "taint-node-1"}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if gotNode.Annotations["csi.volume.kubernetes.io/nodeid"] != `{"csi":"keep-me"}` {
		t.Fatalf("unrelated server annotation was wiped: %v", gotNode.Annotations)
	}
	if _, exists := gotNode.Annotations[naming.AnnotationManagedPoolTaints]; exists {
		t.Fatalf("expected AnnotationManagedPoolTaints deleted: %v", gotNode.Annotations)
	}
}

type failingPodListClient struct {
	client.Client
	err       error
	listCalls int
}

func (f *failingPodListClient) List(_ context.Context, _ client.ObjectList, _ ...client.ListOption) error {
	f.listCalls++
	return f.err
}

func TestResourcePoolPodsOnNodeDoesNotFallbackOnArbitraryErrors(t *testing.T) {
	fc := &failingPodListClient{err: errors.New("apiserver timeout")}
	r := &ResourcePoolReconciler{Client: fc}
	if _, err := r.podsOnNode(context.Background(), "node-1"); err == nil {
		t.Fatal("expected error from podsOnNode")
	}
	if fc.listCalls != 1 {
		t.Fatalf("expected 1 list call without full-cluster fallback on non-index error, got %d", fc.listCalls)
	}
}

func TestResourcePoolHealthCheckExcludesAndAutoTaintsUnhealthyNodes(t *testing.T) {
	s := newControllerTestScheme(t)
	unhealthy := newResourcePoolHealthTestNode("health-node-xid", corev1.ConditionTrue)
	healthy := newResourcePoolHealthTestNode("health-node-ok", corev1.ConditionFalse)
	// An administrator taint must survive the managed taint lifecycle.
	healthy.Spec.Taints = []corev1.Taint{{Key: "admin-custom", Value: "keep", Effect: corev1.TaintEffectNoSchedule}}
	healthy.Status.Allocatable[instancetype.ResourceGPU] = resource.MustParse("8")

	pool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "health-pool"},
		Spec: v1.ResourcePoolSpec{
			NodeSelector: map[string]string{"pool": "health"},
			HealthCheck: &v1.ResourcePoolHealthCheck{
				UnhealthyNodeConditions: []v1.ResourcePoolNodeCondition{{Type: "XidError"}},
				AutoTaintUnhealthy:      new(true),
			},
		},
	}
	fc := fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&v1.ResourcePool{}).
		WithObjects(unhealthy, healthy, pool).Build()
	r := &ResourcePoolReconciler{
		Client:     fc,
		Accounting: NewNodeAccountingStore(),
		Recorder:   events.NewFakeRecorder(32),
	}
	req := ctrl.Request{NamespacedName: client.ObjectKey{Name: "health-pool"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	gotNode := &corev1.Node{}
	if err := fc.Get(context.Background(), client.ObjectKey{Name: "health-node-xid"}, gotNode); err != nil {
		t.Fatal(err)
	}
	if !instancetype.NodeHasTaintKey(gotNode, naming.TaintHardwareUnhealthy) {
		t.Fatalf("expected hardware-unhealthy taint on degraded node, got %+v", gotNode.Spec.Taints)
	}
	if err := fc.Get(context.Background(), client.ObjectKey{Name: "health-node-ok"}, gotNode); err != nil {
		t.Fatal(err)
	}
	if instancetype.NodeHasTaintKey(gotNode, naming.TaintHardwareUnhealthy) {
		t.Fatalf("healthy node must not be tainted")
	}
	if !instancetype.NodeHasTaintKey(gotNode, "admin-custom") {
		t.Fatalf("administrator taint was removed: %+v", gotNode.Spec.Taints)
	}

	gotPool := &v1.ResourcePool{}
	if err := fc.Get(context.Background(), req.NamespacedName, gotPool); err != nil {
		t.Fatal(err)
	}
	if gotPool.Status.UnhealthyNodes != 1 {
		t.Fatalf("status.unhealthyNodes = %d, want 1", gotPool.Status.UnhealthyNodes)
	}
	if len(gotPool.Status.UnhealthyNodeNames) != 1 || gotPool.Status.UnhealthyNodeNames[0] != "health-node-xid" {
		t.Fatalf("status.unhealthyNodeNames = %v", gotPool.Status.UnhealthyNodeNames)
	}
	if gotPool.Status.SchedulableNodes != 1 {
		t.Fatalf("status.schedulableNodes = %d, want 1 healthy node", gotPool.Status.SchedulableNodes)
	}
	if gotPool.Status.Phase != phaseDegraded {
		t.Fatalf("status.phase = %q, want Degraded", gotPool.Status.Phase)
	}

	// Recovery clears the managed taint again while leaving the admin taint intact.
	if err := fc.Get(context.Background(), client.ObjectKey{Name: "health-node-xid"}, gotNode); err != nil {
		t.Fatal(err)
	}
	for i := range gotNode.Status.Conditions {
		if gotNode.Status.Conditions[i].Type == "XidError" {
			gotNode.Status.Conditions[i].Status = corev1.ConditionFalse
		}
	}
	if err := fc.Status().Update(context.Background(), gotNode); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile after recovery: %v", err)
	}
	if err := fc.Get(context.Background(), client.ObjectKey{Name: "health-node-xid"}, gotNode); err != nil {
		t.Fatal(err)
	}
	if instancetype.NodeHasTaintKey(gotNode, naming.TaintHardwareUnhealthy) {
		t.Fatalf("expected hardware-unhealthy taint removed after recovery, got %+v", gotNode.Spec.Taints)
	}
	if err := fc.Get(context.Background(), req.NamespacedName, gotPool); err != nil {
		t.Fatal(err)
	}
	if gotPool.Status.UnhealthyNodes != 0 || len(gotPool.Status.UnhealthyNodeNames) != 0 {
		t.Fatalf("unhealthy status not cleared: %+v", gotPool.Status)
	}
}

func newResourcePoolHealthTestNode(name string, xid corev1.ConditionStatus) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			Labels: map[string]string{"pool": "health", naming.LabelGPUProduct: "NVIDIA-H800"},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:       resource.MustParse("64"),
				corev1.ResourceMemory:    resource.MustParse("512Gi"),
				instancetype.ResourceGPU: resource.MustParse("8"),
			},
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
				{Type: "XidError", Status: xid},
			},
		},
	}
}
