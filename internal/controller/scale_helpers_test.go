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
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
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
			PriorityClassName: naming.PrioritySpotOpportunistic,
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
	stats, slot := resourcepool.SummarizeNodeAllocation(strippedNode, []corev1.Pod{*strippedPod})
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
	lblNS.Labels[naming.LabelDefaultQueue] = "spot"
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
	case *v1.NamespaceQueue:
		kind = "NamespaceQueue"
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
			forbidKinds: []string{"ServiceAccount", "RoleBinding", "NamespaceQueue", "LocalQueue", "ClusterQueue"},
		},
		{
			name:        "quota-only registers no indexes",
			controllers: map[string]bool{NameQuota: true},
			kueue:       true,
			forbidKinds: []string{"ServiceAccount", "RoleBinding", "NamespaceQueue", "LocalQueue", "ClusterQueue"},
		},
		{
			name:        "access-only registers only ServiceAccount and RoleBinding indexes",
			controllers: map[string]bool{NameAccess: true},
			kueue:       true,
			wantKinds:   []string{"ServiceAccount", "RoleBinding"},
			forbidKinds: []string{"NamespaceQueue", "LocalQueue", "ClusterQueue"},
		},
		{
			name:        "resourcepool-only registers only NamespaceQueue index",
			controllers: map[string]bool{NameResourcePool: true},
			kueue:       true,
			wantKinds:   []string{"NamespaceQueue"},
			forbidKinds: []string{"ServiceAccount", "RoleBinding", "LocalQueue", "ClusterQueue"},
		},
		{
			name:        "queue-only with kueue=true registers NamespaceQueue, LocalQueue, and ClusterQueue",
			controllers: map[string]bool{NameQueue: true},
			kueue:       true,
			wantKinds:   []string{"NamespaceQueue", "LocalQueue", "ClusterQueue"},
			forbidKinds: []string{"ServiceAccount", "RoleBinding"},
		},
		{
			name:        "queue-only with kueue=false omits LocalQueue and ClusterQueue",
			controllers: map[string]bool{NameQueue: true},
			kueue:       false,
			wantKinds:   []string{"NamespaceQueue"},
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
		{name: "NamespaceNetwork", mk: func() client.Object {
			return &v1.NamespaceNetwork{ObjectMeta: metav1.ObjectMeta{Name: "ns-a", Generation: 1, ResourceVersion: "10"}}
		}},
		{name: "NamespaceQuota", mk: func() client.Object {
			return &v1.NamespaceQuota{ObjectMeta: metav1.ObjectMeta{Name: "ns-a", Generation: 1, ResourceVersion: "10"}}
		}},
		{name: "NamespaceQueue", mk: func() client.Object {
			return &v1.NamespaceQueue{ObjectMeta: metav1.ObjectMeta{Name: "ns-a", Generation: 1, ResourceVersion: "10"}}
		}},
		{name: "NamespaceAccess", mk: func() client.Object {
			return &v1.NamespaceAccess{ObjectMeta: metav1.ObjectMeta{Name: "ns-a", Generation: 1, ResourceVersion: "10"}}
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
}
