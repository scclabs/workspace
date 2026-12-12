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
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/pkg/capacity"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
	"github.com/scclabs/workspace/pkg/resourcepool"
)

func TestCacheTransformsPreserveAccountingAndShrinkPayload(t *testing.T) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}

	prio := int32(-1000)
	envs := make([]corev1.EnvVar, 0, 64)
	for range 64 {
		envs = append(envs, corev1.EnvVar{Name: "HUGE_ENV", Value: strings.Repeat("x", 512)})
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-0",
			Namespace: "team-a",
			Labels: map[string]string{
				naming.LabelQueueClass:   "Spot",
				"unrelated.example/hash": "abc",
			},
			Annotations: map[string]string{
				annotationLastAppliedConfig: strings.Repeat("y", 4096),
			},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kube-scheduler"}},
		},
		Spec: corev1.PodSpec{
			NodeName:          "gpu-node-1",
			PriorityClassName: naming.PrioritySpot,
			Priority:          &prio,
			Containers: []corev1.Container{{
				Name:    "trainer",
				Image:   "nvcr.io/nvidia/pytorch:24.07",
				Command: []string{"python", "-c", strings.Repeat("z", 1024)},
				Env:     envs,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:                    resource.MustParse("8"),
						corev1.ResourceMemory:                 resource.MustParse("64Gi"),
						corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
					},
				},
			}},
		},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, Message: strings.Repeat("m", 512)}},
		},
	}

	rawBefore, _ := json.Marshal(pod)
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "gpu-node-1",
			Labels: map[string]string{naming.LabelGPUProduct: "NVIDIA-H800"},
			Annotations: map[string]string{
				annotationLastAppliedConfig:        strings.Repeat("a", 4096),
				naming.AnnotationManagedPoolTaints: `{"pool-a":[]}`,
			},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubelet"}},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:                    resource.MustParse("64"),
				corev1.ResourceMemory:                 resource.MustParse("512Gi"),
				corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
			},
			Images:     []corev1.ContainerImage{{Names: []string{strings.Repeat("img", 50)}, SizeBytes: 12345}},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	rawNodeBefore, _ := json.Marshal(node)

	transformedPod, err := StripPodCacheTransform()(pod)
	if err != nil {
		t.Fatal(err)
	}
	strippedPod := transformedPod.(*corev1.Pod)
	rawAfter, _ := json.Marshal(strippedPod)
	if len(rawAfter)*5 > len(rawBefore) {
		t.Fatalf("expected >5x Pod cache size shrink, before=%d after=%d", len(rawBefore), len(rawAfter))
	}

	transformedNode, err := StripNodeCacheTransform()(node)
	if err != nil {
		t.Fatal(err)
	}
	strippedNode := transformedNode.(*corev1.Node)
	rawNodeAfter, _ := json.Marshal(strippedNode)
	if len(rawNodeAfter)*2 > len(rawNodeBefore) {
		t.Fatalf("expected significant Node cache size shrink, before=%d after=%d", len(rawNodeBefore), len(rawNodeAfter))
	}

	// Accounting on stripped Pod + Node must still preserve 100% accuracy.
	stats, slot := resourcepool.SummarizeNodeAllocationWithGPU(strippedNode, []corev1.Pod{*strippedPod})
	if stats.AllocGPU != 1 || stats.ReclaimGPU != 1 || slot.FreeGPU != 7 {
		t.Fatalf("unexpected accounting after transform: stats=%+v slot=%+v", stats, slot)
	}
}

func TestNamespaceRelevantPredicate(t *testing.T) {
	oldNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "team-a",
			Labels:      map[string]string{naming.LabelWorkspace: "team-a"},
			Annotations: map[string]string{"unrelated.io/ts": "1"},
		},
	}
	newNS := oldNS.DeepCopy()
	newNS.Annotations["unrelated.io/ts"] = "2"
	if namespaceRelevantPredicate.Update(event.UpdateEvent{ObjectOld: oldNS, ObjectNew: newNS}) {
		t.Fatal("expected unrelated Namespace annotation churn to be filtered out")
	}

	lblNS := oldNS.DeepCopy()
	lblNS.Labels[naming.LabelQueueManaged] = "true"
	if !namespaceRelevantPredicate.Update(event.UpdateEvent{ObjectOld: oldNS, ObjectNew: lblNS}) {
		t.Fatal("expected Namespace label change to trigger reconcile")
	}
}

type recordingFieldIndexer struct {
	registered map[string][]string
}

func (r *recordingFieldIndexer) IndexField(_ context.Context, obj client.Object, field string, _ client.IndexerFunc) error {
	if r.registered == nil {
		r.registered = map[string][]string{}
	}
	var kind string
	switch o := obj.(type) {
	case *corev1.ServiceAccount:
		kind = "ServiceAccount"
	case *rbacv1.RoleBinding:
		kind = "RoleBinding"
	case *v1.Workspace:
		kind = "Workspace"
	case *unstructured.Unstructured:
		kind = o.GetKind()
	default:
		kind = "unknown"
	}
	r.registered[kind] = append(r.registered[kind], field)
	return nil
}

func TestRegisterFieldIndexes_ModularControllers(t *testing.T) {
	cases := []struct {
		name        string
		controllers map[string]bool
		kueue       bool
		wantKinds   []string
		forbidKinds []string
	}{
		{
			name:        "network-only registers no indexes",
			controllers: map[string]bool{NameNetwork: true},
			kueue:       true,
			forbidKinds: []string{"ServiceAccount", "RoleBinding", "Workspace", "LocalQueue", "ClusterQueue"},
		},
		{
			name:        "quota-only registers no indexes",
			controllers: map[string]bool{NameQuota: true},
			kueue:       true,
			forbidKinds: []string{"ServiceAccount", "RoleBinding", "Workspace", "LocalQueue", "ClusterQueue"},
		},
		{
			name:        "workspace-only registers ServiceAccount, Workspace, and ClusterQueue",
			controllers: map[string]bool{NameWorkspace: true},
			kueue:       true,
			wantKinds:   []string{"ServiceAccount", "Workspace", "ClusterQueue"},
			forbidKinds: []string{"RoleBinding", "LocalQueue"},
		},
		{
			name:        "resourcepool-only registers only Workspace index",
			controllers: map[string]bool{NameResourcePool: true},
			kueue:       true,
			wantKinds:   []string{"Workspace"},
			forbidKinds: []string{"ServiceAccount", "RoleBinding", "LocalQueue", "ClusterQueue"},
		},
		{
			name:        "queue-only with kueue=true registers Workspace and ClusterQueue",
			controllers: map[string]bool{NameQueue: true},
			kueue:       true,
			wantKinds:   []string{"Workspace", "ClusterQueue"},
			forbidKinds: []string{"ServiceAccount", "RoleBinding", "LocalQueue"},
		},
		{
			name:        "queue-only with kueue=false omits LocalQueue and ClusterQueue",
			controllers: map[string]bool{NameQueue: true},
			kueue:       false,
			wantKinds:   []string{"Workspace"},
			forbidKinds: []string{"ServiceAccount", "RoleBinding", "LocalQueue", "ClusterQueue"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &recordingFieldIndexer{}
			if err := RegisterFieldIndexes(context.Background(), rec, tc.controllers, tc.kueue); err != nil {
				t.Fatalf("RegisterFieldIndexes error: %v", err)
			}
			for _, k := range tc.wantKinds {
				if len(rec.registered[k]) == 0 {
					t.Errorf("expected field index registered for %s, got %v", k, rec.registered)
				}
			}
			for _, k := range tc.forbidKinds {
				if len(rec.registered[k]) > 0 {
					t.Errorf("forbidden informer/index registered for %s under modular controllers: %v", k, rec.registered[k])
				}
			}
		})
	}
}

func TestChildSpecOrOwnershipPredicate(t *testing.T) {
	isCtrl := true
	ref := metav1.OwnerReference{
		APIVersion: v1.GroupVersion.String(),
		Kind:       naming.OwnerKindWorkspace,
		Name:       "ws-adopt",
		UID:        "uid-123",
		Controller: &isCtrl,
	}

	objects := []struct {
		name string
		mk   func() client.Object
	}{
		{name: "Workspace", mk: func() client.Object {
			return &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "ns-a", Generation: 1, ResourceVersion: "10"}}
		}},
	}

	for _, tc := range objects {
		t.Run(tc.name, func(t *testing.T) {
			oldObj := tc.mk()
			adoptedObj := tc.mk()
			adoptedObj.SetResourceVersion("11")
			adoptedObj.SetOwnerReferences([]metav1.OwnerReference{ref})

			// Workspace adoption adds OwnerReference without bumping Generation.
			if !childSpecOrOwnershipPredicate.Update(event.UpdateEvent{ObjectOld: oldObj, ObjectNew: adoptedObj}) {
				t.Fatalf("%s: expected OwnerReferences addition without generation bump to pass predicate", tc.name)
			}

			// Detaching OwnerReference (without Spec change) must also pass predicate.
			releasedObj := tc.mk()
			releasedObj.SetResourceVersion("12")
			if !childSpecOrOwnershipPredicate.Update(event.UpdateEvent{ObjectOld: adoptedObj, ObjectNew: releasedObj}) {
				t.Fatalf("%s: expected OwnerReferences removal without generation bump to pass predicate", tc.name)
			}

			// Status/ResourceVersion-only updates without Generation or OwnerReferences change must be filtered.
			statusOnlyObj := tc.mk()
			statusOnlyObj.SetResourceVersion("13")
			if childSpecOrOwnershipPredicate.Update(event.UpdateEvent{ObjectOld: oldObj, ObjectNew: statusOnlyObj}) {
				t.Fatalf("%s: expected ResourceVersion/Status-only update to be filtered out", tc.name)
			}
		})
	}
}

func TestNodeHardwareChangedPredicate(t *testing.T) {
	pred := nodeHardwareChangedPredicate()
	base := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "gpu-node-1",
			Labels: map[string]string{naming.LabelGPUProduct: "NVIDIA-H800"},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:                    resource.MustParse("64"),
				corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}

	// Unrelated CPU allocatable update should NOT re-enqueue Cohort / NamespaceQueue.
	cpuOnly := base.DeepCopy()
	cpuOnly.Status.Allocatable[corev1.ResourceCPU] = resource.MustParse("60")
	if pred.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: cpuOnly}) {
		t.Fatal("expected unrelated Node CPU allocatable update to be filtered")
	}

	// TaintDedicatedPool transition MUST pass predicate.
	tainted := base.DeepCopy()
	tainted.Spec.Taints = []corev1.Taint{{Key: naming.TaintDedicatedPool, Value: "team-a", Effect: corev1.TaintEffectNoSchedule}}
	if !pred.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: tainted}) {
		t.Fatal("expected TaintDedicatedPool addition to pass nodeHardwareChangedPredicate")
	}

	// Adding an rdma/* extended resource MUST pass predicate (so ClusterRDMAResourceNames updates).
	rdmaAdded := base.DeepCopy()
	rdmaAdded.Status.Allocatable[corev1.ResourceName("rdma/roce_hca")] = resource.MustParse("1")
	if !pred.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: rdmaAdded}) {
		t.Fatal("expected rdma/* extended resource addition to pass nodeHardwareChangedPredicate")
	}

	// #9 C-10: all instancetype.NodeGPUModel / NodeHasRDMA label keys MUST pass predicate.
	for _, kv := range [][2]string{
		{"gpu.nvidia.com/model", "H200"},
		{"accelerator", "nvidia-h200"},
		{"workspace.scclabs.dev/gpu-type", "h200"},
		{"gpu.nvidia.com/class", "hopper"},
		{"feature.node.kubernetes.io/network-rdma.available", "true"},
	} {
		changed := base.DeepCopy()
		delete(changed.Labels, naming.LabelGPUProduct)
		before := changed.DeepCopy()
		changed.Labels[kv[0]] = kv[1]
		if !pred.Update(event.UpdateEvent{ObjectOld: before, ObjectNew: changed}) {
			t.Fatalf("expected label %s=%s change to pass nodeHardwareChangedPredicate", kv[0], kv[1])
		}
	}
}

type countingClient struct {
	client.Client
	applies     atomic.Int64
	patches     atomic.Int64
	nodePatches atomic.Int64
	deletes     atomic.Int64
	nodeLists   atomic.Int64
	poolLists   atomic.Int64
	lqLists     atomic.Int64
}

func (c *countingClient) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	c.applies.Add(1)
	return c.Client.Apply(ctx, obj, opts...)
}

func (c *countingClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	c.patches.Add(1)
	if _, ok := obj.(*corev1.Node); ok {
		c.nodePatches.Add(1)
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func (c *countingClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	c.deletes.Add(1)
	return c.Client.Delete(ctx, obj, opts...)
}

func (c *countingClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	switch l := list.(type) {
	case *corev1.NodeList:
		c.nodeLists.Add(1)
	case *v1.ResourcePoolList:
		c.poolLists.Add(1)
	case *unstructured.UnstructuredList:
		if l.GetKind() == "LocalQueueList" {
			c.lqLists.Add(1)
		}
	}
	return c.Client.List(ctx, list, opts...)
}

func (c *countingClient) resetCounts() {
	c.applies.Store(0)
	c.patches.Store(0)
	c.nodePatches.Store(0)
	c.deletes.Store(0)
	c.nodeLists.Store(0)
	c.poolLists.Store(0)
	c.lqLists.Store(0)
}

func TestTightenedCacheTransforms(t *testing.T) {
	always := corev1.ContainerRestartPolicyAlways
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "job-0",
			Namespace:       "team-a",
			UID:             "pod-uid-1",
			ResourceVersion: "42",
			Labels:          map[string]string{naming.LabelQueueClass: "Spot", "app": "train"},
			Annotations:     map[string]string{"heavy": strings.Repeat("x", 1024)},
		},
		Spec: corev1.PodSpec{
			NodeName:          "node-1",
			PriorityClassName: naming.PrioritySpot,
			Overhead:          corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m")},
			Resources: &corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
				Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")},
			},
			InitContainers: []corev1.Container{
				{
					Name:          "sidecar",
					RestartPolicy: &always,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
						Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
					},
				},
				{Name: "empty-init"},
			},
			Containers: []corev1.Container{
				{
					Name: "main",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:                    resource.MustParse("4"),
							corev1.ResourceMemory:                 resource.MustParse("16Gi"),
							corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("2"),
						},
						Limits: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("16"),
							corev1.ResourceMemory: resource.MustParse("64Gi"),
						},
					},
				},
				{Name: "empty-helper"},
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	gotPodAny, err := StripPodCacheTransform()(pod)
	if err != nil {
		t.Fatal(err)
	}
	gotPod := gotPodAny.(*corev1.Pod)
	if len(gotPod.Spec.Containers) != 1 || len(gotPod.Spec.Containers[0].Resources.Limits) != 0 {
		t.Fatalf("expected Limits stripped and empty container dropped: %+v", gotPod.Spec.Containers)
	}
	if len(gotPod.Spec.InitContainers) != 1 || gotPod.Spec.InitContainers[0].RestartPolicy == nil ||
		len(gotPod.Spec.InitContainers[0].Resources.Limits) != 0 {
		t.Fatalf("expected sidecar initContainer Requests+RestartPolicy preserved and Limits stripped: %+v", gotPod.Spec.InitContainers)
	}
	if gotPod.Spec.Resources == nil || len(gotPod.Spec.Resources.Limits) != 0 {
		t.Fatalf("expected Pod-level Resources.Limits stripped: %+v", gotPod.Spec.Resources)
	}

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "node-1",
			UID:             "node-uid-1",
			ResourceVersion: "99",
			Labels:          map[string]string{naming.LabelGPUProduct: "NVIDIA-H800"},
			Annotations: map[string]string{
				naming.AnnotationManagedPoolTaints: `{"pool-a":[]}`,
				"csi.volume.kubernetes.io/nodeid":  `{"driver":"abc"}`,
				annotationLastAppliedConfig:        strings.Repeat("a", 1024),
			},
		},
		Spec: corev1.NodeSpec{
			PodCIDR:       "10.244.1.0/24",
			Unschedulable: true,
			Taints:        []corev1.Taint{{Key: "k", Effect: corev1.TaintEffectNoSchedule}},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("64")},
			Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("64")},
			NodeInfo:    corev1.NodeSystemInfo{OSImage: "Ubuntu 24.04", KubeletVersion: "v1.33.0"},
			DaemonEndpoints: corev1.NodeDaemonEndpoints{
				KubeletEndpoint: corev1.DaemonEndpoint{Port: 10250},
			},
			Images: []corev1.ContainerImage{{Names: []string{"huge:latest"}, SizeBytes: 12345}},
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeMemoryPressure, Status: corev1.ConditionFalse, Message: "ok"},
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue, Message: "kubelet is posting ready status", Reason: "KubeletReady"},
			},
		},
	}
	gotNodeAny, err := StripNodeCacheTransform()(node)
	if err != nil {
		t.Fatal(err)
	}
	gotNode := gotNodeAny.(*corev1.Node)
	if len(gotNode.Annotations) != 1 || gotNode.Annotations[naming.AnnotationManagedPoolTaints] == "" {
		t.Fatalf("expected only AnnotationManagedPoolTaints kept, got %v", gotNode.Annotations)
	}
	if len(gotNode.Status.Conditions) != 1 || gotNode.Status.Conditions[0].Type != corev1.NodeReady ||
		gotNode.Status.Conditions[0].Status != corev1.ConditionTrue ||
		gotNode.Status.Conditions[0].Message != "" || gotNode.Status.Conditions[0].Reason != "" {
		t.Fatalf("expected only compact NodeReady condition, got %+v", gotNode.Status.Conditions)
	}
	if gotNode.Status.NodeInfo.OSImage != "" || gotNode.Spec.PodCIDR != "" || len(gotNode.Status.Images) != 0 {
		t.Fatalf("expected NodeInfo, PodCIDR, Images stripped: %+v", gotNode)
	}

	// Unstructured status-stripping transform.
	cnp := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "p1", "annotations": map[string]any{annotationLastAppliedConfig: "big"}},
		"spec":     map[string]any{"endpointSelector": map[string]any{}},
		"status":   map[string]any{"nodes": map[string]any{"node-1": "enforced"}},
	}}
	gotCNPAny, err := StripUnstructuredStatusTransform()(cnp)
	if err != nil {
		t.Fatal(err)
	}
	gotCNP := gotCNPAny.(*unstructured.Unstructured)
	if _, hasStatus := gotCNP.Object["status"]; hasStatus {
		t.Fatalf("expected status stripped from unstructured object, got %v", gotCNP.Object)
	}

	// Queue status transform preserves flavorsUsage, flavorsReservation, admittedWorkloads, pendingWorkloads (B2).
	cq := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "team-a-ondemand"},
		"spec":     map[string]any{"cohortName": naming.RootCohort},
		"status": map[string]any{
			"flavorsUsage":       []any{map[string]any{"name": "h800"}},
			"flavorsReservation": []any{map[string]any{"name": "h800"}},
			"conditions":         []any{map[string]any{"type": "Active"}},
			"admittedWorkloads":  int64(42),
			"pendingWorkloads":   int64(3),
		},
	}}
	gotCQAny, err := StripQueueCacheTransform()(cq)
	if err != nil {
		t.Fatal(err)
	}
	gotCQ := gotCQAny.(*unstructured.Unstructured)
	st := gotCQ.Object["status"].(map[string]any)
	if len(st) != 4 || st["flavorsUsage"] == nil || st["flavorsReservation"] == nil ||
		st["admittedWorkloads"] == nil || st["pendingWorkloads"] == nil || st["conditions"] != nil {
		t.Fatalf("unexpected compact queue status: %v", st)
	}
}

func TestQueueAndResourceQuotaWatchPredicates(t *testing.T) {
	rqPred := resourceQuotaWatchPredicate()
	rqOld := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "namespace-quota",
			Namespace: "team-a",
			Labels:    map[string]string{naming.LabelManagedBy: naming.ManagedBy},
		},
		Spec: corev1.ResourceQuotaSpec{
			Hard: corev1.ResourceList{corev1.ResourcePods: resource.MustParse("50")},
		},
		Status: corev1.ResourceQuotaStatus{
			Used: corev1.ResourceList{corev1.ResourcePods: resource.MustParse("1")},
		},
	}
	rqStatusChurn := rqOld.DeepCopy()
	rqStatusChurn.Status.Used[corev1.ResourcePods] = resource.MustParse("20")
	if rqPred.Update(event.UpdateEvent{ObjectOld: rqOld, ObjectNew: rqStatusChurn}) {
		t.Fatal("expected ResourceQuota status-only update to be filtered by resourceQuotaWatchPredicate")
	}
	rqSpecDrift := rqOld.DeepCopy()
	rqSpecDrift.Spec.Hard[corev1.ResourcePods] = resource.MustParse("999")
	if !rqPred.Update(event.UpdateEvent{ObjectOld: rqOld, ObjectNew: rqSpecDrift}) {
		t.Fatal("expected ResourceQuota spec drift to pass resourceQuotaWatchPredicate")
	}

	// ClusterQueue and LocalQueue watch predicates filter admittedWorkloads-only churn,
	// and pass flavorsUsage deltas (B2).
	cqPred := clusterQueueWatchPredicate()
	lqPred := localQueueWatchPredicate()
	cqOld := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{
			"name":       "team-a-ondemand",
			"generation": int64(3),
			"labels":     map[string]any{naming.LabelManagedBy: naming.ManagedBy},
		},
		"spec": map[string]any{"cohortName": naming.RootCohort},
		"status": map[string]any{
			"admittedWorkloads": int64(1),
			"flavorsUsage":      []any{map[string]any{"name": "h800", "resources": []any{map[string]any{"name": "nvidia.com/gpu", "total": "4"}}}},
		},
	}}
	cqStatusOnly := cqOld.DeepCopy()
	_ = unstructured.SetNestedField(cqStatusOnly.Object, int64(2), "status", "admittedWorkloads")
	if cqPred.Update(event.UpdateEvent{ObjectOld: cqOld, ObjectNew: cqStatusOnly}) {
		t.Fatal("expected admittedWorkloads-only update to be filtered by clusterQueueWatchPredicate")
	}
	if lqPred.Update(event.UpdateEvent{ObjectOld: cqOld, ObjectNew: cqStatusOnly}) {
		t.Fatal("expected admittedWorkloads-only update to be filtered by localQueueWatchPredicate")
	}
	cqUsageChanged := cqOld.DeepCopy()
	_ = unstructured.SetNestedSlice(cqUsageChanged.Object, []any{
		map[string]any{"name": "h800", "resources": []any{map[string]any{"name": "nvidia.com/gpu", "total": "8"}}},
	}, "status", "flavorsUsage")
	if !cqPred.Update(event.UpdateEvent{ObjectOld: cqOld, ObjectNew: cqUsageChanged}) {
		t.Fatal("expected flavorsUsage delta to pass clusterQueueWatchPredicate")
	}
	if !lqPred.Update(event.UpdateEvent{ObjectOld: cqOld, ObjectNew: cqUsageChanged}) {
		t.Fatal("expected flavorsUsage delta to pass localQueueWatchPredicate")
	}
}

func TestApplyIfChangedAndDeleteIfPresentInCache(t *testing.T) {
	s := newControllerTestScheme(t)
	fc := fake.NewClientBuilder().WithScheme(s).WithRESTMapper(newKueueTestRESTMapper(true)).Build()
	cc := &countingClient{Client: fc}
	ctx := context.Background()

	borrowZero := int32(0)
	cq := kueue.ClusterQueue(kueue.ClusterQueueOptions{
		Namespace:  "team-a",
		QueueName:  naming.OndemandQueueName,
		Cohort:     naming.RootCohort,
		QueueClass: "OnDemand",
		Flavors: []kueue.FlavorQuota{{
			Name:           "h800-rdma",
			NominalGPU:     4,
			BorrowLimitPtr: &borrowZero,
		}},
	})

	// 1. First applyIfChanged creates the ClusterQueue.
	applied, err := applyIfChanged(ctx, cc, cq.DeepCopy())
	if err != nil || !applied || cc.applies.Load() != 1 {
		t.Fatalf("first applyIfChanged: applied=%v count=%d err=%v", applied, cc.applies.Load(), err)
	}

	// Simulate Kueue CRD defaults & stringified quantities + foreign label on the cached object.
	liveCQ := &unstructured.Unstructured{}
	liveCQ.SetGroupVersionKind(kueue.ClusterQueueGVK)
	if err := fc.Get(ctx, client.ObjectKey{Name: cq.GetName()}, liveCQ); err != nil {
		t.Fatal(err)
	}
	lbls := liveCQ.GetLabels()
	lbls["argocd.argoproj.io/instance"] = "prod"
	liveCQ.SetLabels(lbls)
	_ = unstructured.SetNestedField(liveCQ.Object, "None", "spec", "stopPolicy")
	_ = unstructured.SetNestedMap(liveCQ.Object, map[string]any{"whenCanBorrow": "Borrow"}, "spec", "flavorFungibility")
	rgs, _, _ := unstructured.NestedSlice(liveCQ.Object, "spec", "resourceGroups")
	rg0 := rgs[0].(map[string]any)
	fl0 := rg0["flavors"].([]any)[0].(map[string]any)
	res0 := fl0["resources"].([]any)[0].(map[string]any)
	res0["nominalQuota"] = "4"
	res0["borrowingLimit"] = "0"
	if err := fc.Update(ctx, liveCQ); err != nil {
		t.Fatal(err)
	}

	// 2. Steady-state applyIfChanged performs ZERO API writes!
	cc.resetCounts()
	applied, err = applyIfChanged(ctx, cc, cq.DeepCopy())
	if err != nil || applied || cc.applies.Load() != 0 {
		t.Fatalf("steady-state applyIfChanged should skip: applied=%v count=%d err=%v", applied, cc.applies.Load(), err)
	}

	// 3. Suspending (stopPolicy=Hold) triggers apply, then resuming (omitted vs live Hold) triggers apply!
	suspendedCQ := kueue.ClusterQueue(kueue.ClusterQueueOptions{
		Namespace:  "team-a",
		QueueName:  naming.OndemandQueueName,
		Cohort:     naming.RootCohort,
		QueueClass: "OnDemand",
		Suspend:    true,
		StopPolicy: string(v1.SuspendPolicyHold),
		Flavors: []kueue.FlavorQuota{{
			Name:           "h800-rdma",
			NominalGPU:     4,
			BorrowLimitPtr: &borrowZero,
		}},
	})
	applied, err = applyIfChanged(ctx, cc, suspendedCQ)
	if err != nil || !applied || cc.applies.Load() != 1 {
		t.Fatalf("suspend applyIfChanged: applied=%v count=%d err=%v", applied, cc.applies.Load(), err)
	}
	cc.resetCounts()
	applied, err = applyIfChanged(ctx, cc, cq.DeepCopy())
	if err != nil || !applied || cc.applies.Load() != 1 {
		t.Fatalf("resume applyIfChanged must detect Hold -> omitted: applied=%v count=%d err=%v", applied, cc.applies.Load(), err)
	}

	// 4. Typed ResourceQuota & NetworkPolicy: 2nd applyIfChanged skips writes.
	rq := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "namespace-quota",
			Namespace: "team-a",
			Labels:    map[string]string{naming.LabelManagedBy: naming.ManagedBy},
		},
		Spec: corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{corev1.ResourcePods: resource.MustParse("32")}},
	}
	if applied, err := applyIfChanged(ctx, cc, rq.DeepCopy()); err != nil || !applied {
		t.Fatalf("first typed RQ apply: applied=%v err=%v", applied, err)
	}
	cc.resetCounts()
	if applied, err := applyIfChanged(ctx, cc, rq.DeepCopy()); err != nil || applied || cc.applies.Load() != 0 {
		t.Fatalf("steady typed RQ apply should skip: applied=%v count=%d err=%v", applied, cc.applies.Load(), err)
	}

	// 5. deleteIfPresentInCache skips missing objects (0 deletes) and deletes existing objects once.
	cc.resetCounts()
	absent := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: "missing", Namespace: "team-a"}}
	if deleted, err := deleteIfPresentInCache(ctx, cc, absent); err != nil || deleted || cc.deletes.Load() != 0 {
		t.Fatalf("absent deleteIfPresentInCache: deleted=%v count=%d err=%v", deleted, cc.deletes.Load(), err)
	}
	if deleted, err := deleteIfPresentInCache(ctx, cc, rq); err != nil || !deleted || cc.deletes.Load() != 1 {
		t.Fatalf("present deleteIfPresentInCache: deleted=%v count=%d err=%v", deleted, cc.deletes.Load(), err)
	}
	cc.resetCounts()
	if deleted, err := deleteIfPresentInCache(ctx, cc, rq); err != nil || deleted || cc.deletes.Load() != 0 {
		t.Fatalf("second deleteIfPresentInCache should skip: deleted=%v count=%d err=%v", deleted, cc.deletes.Load(), err)
	}
}

func TestIsReservedOrSystemNamespaceIncludesConfiguredReserved(t *testing.T) {
	cfg, err := platform.Parse([]byte(`
gateway:
  namespace: envoy-gateway-system
security:
  exemptNamespaceSuffixes: ["-build"]
network:
  dnsNamespace: coredns-system
  sandboxNamespace: sandbox-ctrl
  reservedNamespaces: [billing-internal, sec-ops]
  systemNamespaces: [monitoring]
  allowedEgressNamespaces: [harbor]
`))
	if err != nil {
		t.Fatal(err)
	}
	base := namespaceReconcilerBase{
		PlatformNamespace: "workspace-system",
		AccountsNamespace: "workspace-accounts",
		ManagersNamespace: "workspace-managers",
	}
	for _, reserved := range []string{
		"kube-system", "workspace-system", "workspace-accounts", "workspace-managers",
		"billing-internal", "sec-ops", "coredns-system", "sandbox-ctrl",
		"envoy-gateway-system", "monitoring", "harbor", "team-a-build",
	} {
		if !base.isReservedOrSystemNamespace(reserved, cfg) {
			t.Errorf("expected %q to be treated as reserved/system namespace", reserved)
		}
	}
	if base.isReservedOrSystemNamespace("team-alpha", cfg) {
		t.Error("expected normal tenant namespace team-alpha to be allowed")
	}

	// Verify apiReader() and now() helpers on namespaceReconcilerBase.
	fixed := time.Date(2026, 5, 1, 12, 0, 0, 0, time.FixedZone("UTC+8", 8*3600))
	s := newControllerTestScheme(t)
	fc := fake.NewClientBuilder().WithScheme(s).Build()
	base.Client = fc
	base.Now = func() time.Time { return fixed }
	if base.apiReader() != fc {
		t.Fatal("expected apiReader() to fall back to Client when APIReader is nil")
	}
	if !base.now().Equal(fixed.UTC()) || base.now().Location() != time.UTC {
		t.Fatalf("expected now() in UTC matching fixed time, got %v", base.now())
	}
}

func TestNodeAccountingStoreLifecycleAndConcurrency(t *testing.T) {
	store := NewNodeAccountingStore("enflame.com/gcu")
	always := corev1.ContainerRestartPolicyAlways

	podOD := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "od-1", Namespace: "team-a", UID: "uid-od"},
		Spec: corev1.PodSpec{
			NodeName: "node-1",
			Overhead: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
			InitContainers: []corev1.Container{{
				Name:          "sidecar",
				RestartPolicy: &always,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
				},
			}},
			Containers: []corev1.Container{{
				Name: "trainer",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("4"),
						corev1.ResourceMemory: resource.MustParse("16Gi"),
						"enflame.com/gcu":     resource.MustParse("2"),
					},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	podSpot := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "spot-1",
			Namespace: "team-b",
			UID:       "uid-spot",
			Labels:    map[string]string{naming.LabelQueueClass: "Spot"},
		},
		Spec: corev1.PodSpec{
			NodeName:          "node-1",
			PriorityClassName: naming.PrioritySpot,
			Containers: []corev1.Container{{
				Name: "batch",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("2"),
						corev1.ResourceMemory: resource.MustParse("8Gi"),
						"enflame.com/gcu":     resource.MustParse("3"),
					},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	store.OnAdd(podOD, false)
	store.OnAdd(podSpot, false)

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("64"),
				corev1.ResourceMemory: resource.MustParse("256Gi"),
				"enflame.com/gcu":     resource.MustParse("8"),
			},
		},
	}
	gotStats, gotSlot := store.SummarizeNode(node, "enflame.com/gcu")
	wantStats, wantSlot := resourcepool.SummarizeNodeAllocationWithGPU(node, []corev1.Pod{*podOD, *podSpot}, "enflame.com/gcu")
	if gotStats != wantStats || gotSlot != wantSlot {
		t.Fatalf("NodeAccountingStore mismatch: got=(%+v, %+v) want=(%+v, %+v)", gotStats, gotSlot, wantStats, wantSlot)
	}

	// Transition spot pod to PodSucceeded -> reclaimed from store immediately.
	doneSpot := podSpot.DeepCopy()
	doneSpot.Status.Phase = corev1.PodSucceeded
	store.OnUpdate(podSpot, doneSpot)
	_, _, usedGPUs, reclaimGPUs, podCount := store.NodeTotals("node-1")
	if usedGPUs != 2 || reclaimGPUs != 0 || podCount != 1 {
		t.Fatalf("after PodSucceeded: usedGPUs=%d reclaimGPUs=%d podCount=%d", usedGPUs, reclaimGPUs, podCount)
	}

	// Delete via DeletedFinalStateUnknown tombstone -> node removed cleanly.
	store.OnDelete(toolscache.DeletedFinalStateUnknown{Key: "team-a/od-1", Obj: podOD})
	if store.PodCount() != 0 {
		t.Fatalf("expected 0 tracked pods after tombstone delete, got %d", store.PodCount())
	}

	// Concurrent reads and writes under -race.
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 200 {
				p := podOD.DeepCopy()
				p.UID = types.UID(fmt.Sprintf("w%d-p%d", worker, i%20))
				p.Spec.NodeName = fmt.Sprintf("node-%d", i%5)
				store.OnAdd(p, false)
				_, _, _, _, _ = store.NodeTotals(p.Spec.NodeName)
				_ = store.SnapshotNode(p.Spec.NodeName)
				if i%3 == 0 {
					store.OnDelete(p)
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestClusterHardwareCatalogHashAndNotifications(t *testing.T) {
	cat := NewClusterHardwareCatalog()
	ch := cat.Subscribe()

	pools := []v1.ResourcePool{{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true},
	}}
	res1 := capacity.ClusterCapacityResult{
		Phase:         phaseReady,
		InvariantHeld: true,
		Flavors: []capacity.FlavorStatus{{
			Flavor:          "h800-rdma",
			GPUModel:        "h800",
			GPUResource:     "nvidia.com/gpu",
			RDMA:            true,
			HealthyNodes:    10,
			SchedulableGPUs: 80,
		}},
	}
	if !cat.Update(res1, pools, []string{"nvidia.com/gpu"}, []string{"rdma/hca"}) {
		t.Fatal("expected initial Catalog.Update to report changed=true")
	}
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("expected initial Catalog subscriber notification")
	}

	// Node cordon / Ready flap changes counts & phase ONLY -> CatalogHash unchanged, 0 notifications!
	res2 := res1
	res2.Phase = phaseDegraded
	res2.Flavors = []capacity.FlavorStatus{{
		Flavor:          "h800-rdma",
		GPUModel:        "h800",
		GPUResource:     "nvidia.com/gpu",
		RDMA:            true,
		HealthyNodes:    9,
		SchedulableGPUs: 72,
	}}
	if cat.Update(res2, pools, []string{"nvidia.com/gpu"}, []string{"rdma/hca"}) {
		t.Fatal("expected node count/cordon change NOT to alter CatalogHash")
	}
	select {
	case ev := <-ch:
		t.Fatalf("expected no subscriber notification on node count change, got %v", ev)
	default:
	}

	// New hardware family or pool changes CatalogHash and notifies subscribers!
	res3 := res2
	res3.Flavors = append(res3.Flavors, capacity.FlavorStatus{
		Flavor:      "b200-rdma",
		GPUModel:    "b200",
		GPUResource: "nvidia.com/gpu",
		RDMA:        true,
	})
	if !cat.Update(res3, pools, []string{"nvidia.com/gpu"}, []string{"rdma/hca"}) {
		t.Fatal("expected new flavor to change CatalogHash")
	}
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("expected subscriber notification when new flavor added")
	}
}

func TestPodCacheTransformRetainsSchedulingFieldsAndStripsHeavyPayload(t *testing.T) {
	prio := int32(-1000)
	mounts := []corev1.VolumeMount{{Name: "data", MountPath: "/data"}}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "train-0",
			Namespace:         "team-a",
			UID:               "pod-uid",
			ResourceVersion:   "42",
			DeletionTimestamp: &metav1.Time{Time: time.Unix(100, 0)},
			Labels:            map[string]string{naming.LabelQueueClass: "Spot", "app": "train"},
			Annotations: map[string]string{
				annotationLastAppliedConfig:        strings.Repeat("a", 2048),
				"security.workspace.scclabs.dev/x": "keep",
			},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kube-scheduler"}},
		},
		Spec: corev1.PodSpec{
			NodeName:          "node-1",
			PriorityClassName: naming.PrioritySpot,
			Priority:          &prio,
			Volumes:           []corev1.Volume{{Name: "data"}},
			Containers: []corev1.Container{{
				Name:         "main",
				Image:        "nvcr.io/nvidia/pytorch:24.07",
				Command:      []string{"python", strings.Repeat("x", 1024)},
				Env:          []corev1.EnvVar{{Name: "HUGE", Value: strings.Repeat("y", 2048)}},
				EnvFrom:      []corev1.EnvFromSource{{Prefix: "P_"}},
				VolumeMounts: mounts,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:                    resource.MustParse("8"),
						corev1.ResourceMemory:                 resource.MustParse("64Gi"),
						corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
					},
				},
			}},
		},
		Status: corev1.PodStatus{
			Phase:                 corev1.PodRunning,
			Conditions:            []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, Message: strings.Repeat("c", 512)}},
			ContainerStatuses:     []corev1.ContainerStatus{{Name: "main", Image: strings.Repeat("i", 256)}},
			InitContainerStatuses: []corev1.ContainerStatus{{Name: "init"}},
		},
	}
	rawBefore, err := json.Marshal(pod)
	if err != nil {
		t.Fatal(err)
	}

	strippedAny, err := StripPodCacheTransform()(pod)
	if err != nil {
		t.Fatal(err)
	}
	got := strippedAny.(*corev1.Pod)
	rawAfter, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}

	// Scheduling / quota / GPU accounting fields must survive.
	if got.Spec.NodeName != "node-1" || got.Spec.PriorityClassName != naming.PrioritySpot ||
		got.Status.Phase != corev1.PodRunning || got.DeletionTimestamp == nil {
		t.Fatalf("expected scheduling fields retained, got %+v", got)
	}
	if len(got.Spec.Containers) != 1 || got.Spec.Containers[0].Resources.Requests.Cpu().String() != "8" ||
		got.Spec.Containers[0].Resources.Requests.Name(corev1.ResourceName("nvidia.com/gpu"), resource.DecimalSI).String() != "1" {
		t.Fatalf("expected container requests retained, got %+v", got.Spec.Containers)
	}
	if got.Labels[naming.LabelQueueClass] != "Spot" || got.Labels["app"] != "train" {
		t.Fatalf("expected labels retained, got %v", got.Labels)
	}
	if got.Annotations["security.workspace.scclabs.dev/x"] != "keep" {
		t.Fatalf("expected non-kubectl annotations retained, got %v", got.Annotations)
	}
	if _, exists := got.Annotations[annotationLastAppliedConfig]; exists {
		t.Fatalf("expected last-applied-configuration stripped, got %v", got.Annotations)
	}

	// Heavy payload must be gone.
	if len(got.Spec.Containers[0].Env) != 0 || len(got.Spec.Containers[0].EnvFrom) != 0 ||
		len(got.Spec.Containers[0].VolumeMounts) != 0 || len(got.Spec.Volumes) != 0 ||
		len(got.Spec.Containers[0].Resources.Limits) != 0 {
		t.Fatalf("expected env/envFrom/volumes/mounts/limits stripped, got %+v", got.Spec)
	}
	if got.Status.Conditions != nil || got.Status.ContainerStatuses != nil || got.Status.InitContainerStatuses != nil ||
		len(got.ManagedFields) != 0 {
		t.Fatalf("expected status conditions/statuses and managedFields stripped, got %+v", got)
	}
	if len(rawAfter)*4 > len(rawBefore) {
		t.Fatalf("expected >4x Pod shrink, before=%d after=%d", len(rawBefore), len(rawAfter))
	}
}

func TestNodeCacheTransformStripsVolatileStatusAndMetadata(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "node-1",
			UID:             "node-uid",
			ResourceVersion: "7",
			Labels: map[string]string{
				naming.LabelGPUProduct:  "NVIDIA-H800",
				naming.LabelNetworkRDMA: "true",
				naming.LabelPool:        "pool-a",
			},
			Annotations: map[string]string{
				annotationLastAppliedConfig:        strings.Repeat("a", 2048),
				naming.AnnotationManagedPoolTaints: `{"pool-a":[]}`,
			},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubelet"}},
		},
		Spec: corev1.NodeSpec{
			Unschedulable: true,
			PodCIDR:       "10.244.1.0/24",
			Taints:        []corev1.Taint{{Key: naming.TaintDedicatedPool, Effect: corev1.TaintEffectNoSchedule}},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:                    resource.MustParse("64"),
				corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
			},
			Capacity:        corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("64")},
			Images:          []corev1.ContainerImage{{Names: []string{strings.Repeat("img", 100)}, SizeBytes: 12345}},
			VolumesInUse:    []corev1.UniqueVolumeName{"kubernetes.io/csi/pv-1"},
			VolumesAttached: []corev1.AttachedVolume{{Name: "kubernetes.io/csi/pv-1"}},
			NodeInfo:        corev1.NodeSystemInfo{OSImage: strings.Repeat("os", 64)},
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeDiskPressure, Status: corev1.ConditionFalse, Message: strings.Repeat("m", 256)},
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
			},
		},
	}
	rawBefore, err := json.Marshal(node)
	if err != nil {
		t.Fatal(err)
	}

	strippedAny, err := StripNodeCacheTransform()(node)
	if err != nil {
		t.Fatal(err)
	}
	got := strippedAny.(*corev1.Node)
	rawAfter, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}

	if len(got.Status.Images) != 0 || len(got.Status.VolumesInUse) != 0 || len(got.Status.VolumesAttached) != 0 ||
		len(got.ManagedFields) != 0 || got.Status.NodeInfo.OSImage != "" || got.Spec.PodCIDR != "" {
		t.Fatalf("expected heavy Node fields stripped: %+v", got)
	}
	if _, exists := got.Annotations[annotationLastAppliedConfig]; exists {
		t.Fatalf("expected last-applied stripped, got %v", got.Annotations)
	}
	if got.Annotations[naming.AnnotationManagedPoolTaints] == "" {
		t.Fatalf("expected managed pool taint annotation retained, got %v", got.Annotations)
	}
	if got.Labels[naming.LabelGPUProduct] != "NVIDIA-H800" || !got.Spec.Unschedulable ||
		len(got.Spec.Taints) != 1 || len(got.Status.Conditions) != 1 ||
		got.Status.Conditions[0].Type != corev1.NodeReady ||
		got.Status.Allocatable.Name(corev1.ResourceName("nvidia.com/gpu"), resource.DecimalSI).String() != "8" {
		t.Fatalf("expected node scheduling/capacity fields retained: %+v", got)
	}
	if len(rawAfter)*2 > len(rawBefore) {
		t.Fatalf("expected significant Node shrink, before=%d after=%d", len(rawBefore), len(rawAfter))
	}
}

func TestValidateShardConfig(t *testing.T) {
	cases := []struct {
		name       string
		shardID    int
		shardCount int
		wantErr    bool
	}{
		{name: "default single shard", shardID: 0, shardCount: 0},
		{name: "valid shard", shardID: 3, shardCount: 4},
		{name: "last shard", shardID: 7, shardCount: 8},
		{name: "negative count", shardID: 0, shardCount: -1, wantErr: true},
		{name: "negative id", shardID: -1, shardCount: 4, wantErr: true},
		{name: "id out of range", shardID: 4, shardCount: 4, wantErr: true},
		{name: "count too large", shardID: 0, shardCount: MaxShardCount + 1, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateShardConfig(tc.shardID, tc.shardCount)
			if tc.wantErr && err == nil {
				t.Fatalf("expected error for shardID=%d shardCount=%d", tc.shardID, tc.shardCount)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestShardPredicateDistributionAndBoundaries(t *testing.T) {
	const total = 10000
	const shards = 8
	counts := make([]int, shards)
	for i := range total {
		name := fmt.Sprintf("team-%05d", i)
		matched := 0
		for shard := range shards {
			if ShardFor(name, shard, shards) {
				matched++
				counts[shard]++
			}
		}
		if matched != 1 {
			t.Fatalf("name %s matched %d shards, want exactly 1", name, matched)
		}
	}
	mean := float64(total) / float64(shards)
	for shard, count := range counts {
		if float64(count) < mean*0.85 || float64(count) > mean*1.15 {
			t.Fatalf("shard %d skewed: count=%d mean=%.0f", shard, count, mean)
		}
	}

	// shardCount <= 1 always matches everything.
	for i := range 100 {
		if !ShardFor(fmt.Sprintf("team-%d", i), 0, 1) || !ShardFor(fmt.Sprintf("team-%d", i), 0, 0) {
			t.Fatalf("expected unsharded deployment to match every object")
		}
	}

	// Predicate wiring matches ShardFor for every event type.
	pred := ShardPredicate(1, 4)
	for i := range 200 {
		name := fmt.Sprintf("team-%03d", i)
		obj := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
		other := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name + "-old"}}
		want := ShardFor(name, 1, 4)
		if pred.Create(event.CreateEvent{Object: obj}) != want {
			t.Fatalf("create predicate mismatch for %s", name)
		}
		if pred.Update(event.UpdateEvent{ObjectOld: other, ObjectNew: obj}) != want {
			t.Fatalf("update predicate mismatch for %s", name)
		}
		if pred.Delete(event.DeleteEvent{Object: obj}) != want {
			t.Fatalf("delete predicate mismatch for %s", name)
		}
		if pred.Generic(event.GenericEvent{Object: obj}) != want {
			t.Fatalf("generic predicate mismatch for %s", name)
		}
	}

	// Invalid shard config fails open rather than silently dropping tenants.
	failOpen := ShardPredicate(9, 4)
	obj := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "any"}}
	if !failOpen.Create(event.CreateEvent{Object: obj}) || !failOpen.Delete(event.DeleteEvent{Object: obj}) {
		t.Fatalf("expected invalid shard config to fail open")
	}
}

func TestStripNodeCacheTransformPreservesUnhealthyConditions(t *testing.T) {
	longMsg := strings.Repeat("x", 256)
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-unhealthy"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue, Message: "kubelet ready"},
				{Type: corev1.NodeMemoryPressure, Status: corev1.ConditionFalse, Message: "ok"},
				{Type: "GpuXidError", Status: corev1.ConditionTrue, Reason: "Xid79", Message: longMsg},
				{Type: "RdmaLinkDown", Status: corev1.ConditionTrue, Reason: "LinkDown", Message: "mlx5_0 down"},
			},
		},
	}

	gotAny, err := StripNodeCacheTransform()(node)
	if err != nil {
		t.Fatalf("StripNodeCacheTransform: %v", err)
	}
	got := gotAny.(*corev1.Node)

	if len(got.Status.Conditions) != 3 {
		t.Fatalf("expected NodeReady + 2 non-False conditions, got %+v", got.Status.Conditions)
	}
	condByType := make(map[corev1.NodeConditionType]corev1.NodeCondition, len(got.Status.Conditions))
	for _, c := range got.Status.Conditions {
		condByType[c.Type] = c
	}
	if _, ok := condByType[corev1.NodeMemoryPressure]; ok {
		t.Fatalf("expected False MemoryPressure condition to be stripped")
	}
	xid, ok := condByType["GpuXidError"]
	if !ok || xid.Status != corev1.ConditionTrue || xid.Reason != "Xid79" || len(xid.Message) != maxNodeConditionMessageBytes {
		t.Fatalf("expected GpuXidError preserved with truncated message, got %+v", xid)
	}
	rdma, ok := condByType["RdmaLinkDown"]
	if !ok || rdma.Status != corev1.ConditionTrue || rdma.Reason != "LinkDown" || rdma.Message != "mlx5_0 down" {
		t.Fatalf("expected RdmaLinkDown preserved, got %+v", rdma)
	}

	hcXid := &v1.ResourcePoolHealthCheck{
		UnhealthyNodeConditions: []v1.ResourcePoolNodeCondition{{Type: "GpuXidError"}},
	}
	if !NodeHardwareUnhealthy(got, hcXid) {
		t.Fatalf("expected ResourcePool health check to detect GpuXidError=True on stripped Node")
	}
	hcRdma := &v1.ResourcePoolHealthCheck{
		UnhealthyNodeConditions: []v1.ResourcePoolNodeCondition{{Type: "RdmaLinkDown", Status: "True"}},
	}
	if !NodeHardwareUnhealthy(got, hcRdma) {
		t.Fatalf("expected ResourcePool health check to detect RdmaLinkDown=True on stripped Node")
	}
}
