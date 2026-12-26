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

package capacity

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestReviewR2_SingleTaintedPoolIsolatedWithRealNodeSelectorAndReservedQuota(t *testing.T) {
	vipNode := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "vip-node-1",
			Labels: map[string]string{
				naming.LabelGPUProduct:  "NVIDIA-H800",
				naming.LabelNetworkRDMA: "true",
				"dedicated":             "vip-team",
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	vipPool := v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "vip-h800"},
		Spec: v1.ResourcePoolSpec{
			NodeSelector: map[string]string{"dedicated": "vip-team"},
			Taints: []v1.ResourcePoolTaint{{
				Key: "workspace.scclabs.dev/dedicated-pool", Value: "vip-team", Effect: "NoSchedule",
			}},
		},
	}
	vipWS := v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-vip"},
		Spec: v1.WorkspaceSpec{
			ResourcePools: []string{"vip-h800"},
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{{GPUModel: "h800", RDMA: true, GPUs: 8}},
				},
			},
		},
	}
	otherWS := v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-other"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{},
		},
	}

	res := ComputeClusterCapacity(ClusterCapacityOptions{}, []corev1.Node{vipNode}, []v1.ResourcePool{vipPool}, []v1.Workspace{vipWS, otherWS})
	if len(res.Projections) != 1 {
		t.Fatalf("expected 1 isolated flavor projection, got %+v", res.Projections)
	}
	proj := res.Projections[0]
	wantFlavor := "h800-rdma-vip-h800"
	if proj.Name != wantFlavor {
		t.Fatalf("expected sole tainted pool isolated under %q, got %q", wantFlavor, proj.Name)
	}
	if proj.NodeLabels["dedicated"] != "vip-team" {
		t.Fatalf("expected pool NodeSelector copied into flavor NodeLabels, got %v", proj.NodeLabels)
	}
	if _, fabricated := proj.NodeLabels[naming.LabelPool]; fabricated {
		t.Fatalf("must not fabricate %s when pool uses custom nodeSelector: %v", naming.LabelPool, proj.NodeLabels)
	}
	if res.PoolFamilies["vip-h800"] != "h800-rdma" {
		t.Fatalf("expected exported PoolFamilies[vip-h800]=h800-rdma, got %v", res.PoolFamilies)
	}

	// Non-opted-in workspace must NOT receive the tainted flavor.
	otherLanes, err := BuildWorkspaceQueues(&otherWS, &res, []v1.ResourcePool{vipPool}, platform.ComputeConfig{})
	if err != nil {
		t.Fatalf("BuildWorkspaceQueues otherWS: %v", err)
	}
	for _, lane := range otherLanes {
		for _, fl := range lane.Flavors {
			if fl.Name == wantFlavor {
				t.Fatalf("non-opted-in workspace leaked isolated tainted flavor %q in lane %s", wantFlavor, lane.Name)
			}
		}
	}

	// Opted-in VIP workspace must place its reserved quota strictly on the isolated flavor, not shared base flavor.
	vipLanes, err := BuildWorkspaceQueues(&vipWS, &res, []v1.ResourcePool{vipPool}, platform.ComputeConfig{})
	if err != nil {
		t.Fatalf("BuildWorkspaceQueues vipWS: %v", err)
	}
	var foundReserved bool
	for _, lane := range vipLanes {
		if lane.Name != naming.ReservedQueueName {
			continue
		}
		if len(lane.Flavors) != 1 || lane.Flavors[0].Name != wantFlavor {
			t.Fatalf("expected VIP reserved lane to bind only %q, got %+v", wantFlavor, lane.Flavors)
		}
		foundReserved = true
	}
	if !foundReserved {
		t.Fatalf("expected reserved queue lane for vipWS, got %+v", vipLanes)
	}
}

func TestCapacityGPUResourceDeterministicAcrossCordonAndEmptyNodes(t *testing.T) {
	amdNode := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "amd-mi300x-1",
			Labels: map[string]string{
				naming.LabelGPUModel:    "mi300x",
				naming.LabelNetworkRDMA: "true",
			},
		},
		Status: corev1.NodeStatus{
			Capacity: corev1.ResourceList{
				corev1.ResourceName("amd.com/gpu"): resource.MustParse("8"),
			},
			Allocatable: corev1.ResourceList{
				corev1.ResourceName("amd.com/gpu"): resource.MustParse("8"),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	amdPool := v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-mi300x-rdma"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "amd.com/gpu", RDMA: true},
	}
	ascendPool := v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-910b"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "910b"},
	}
	cpuPool := v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-cpu"},
		Spec:       v1.ResourcePoolSpec{GPUModel: naming.GPUModelCPU},
	}
	opts := ClusterCapacityOptions{
		GPUResources: []string{"amd.com/gpu", "huawei.com/Ascend910B"},
	}

	// 1. Healthy AMD node + zero-node Ascend910B pool + CPU pool.
	resHealthy := ComputeClusterCapacity(opts, []corev1.Node{amdNode}, []v1.ResourcePool{amdPool, ascendPool, cpuPool}, nil)
	byFlavor := map[string]FlavorStatus{}
	for _, fl := range resHealthy.Flavors {
		byFlavor[fl.Flavor] = fl
	}
	if got := byFlavor["mi300x-rdma"].GPUResource; got != "amd.com/gpu" {
		t.Fatalf("healthy mi300x-rdma GPUResource = %q, want amd.com/gpu (flavors=%+v)", got, resHealthy.Flavors)
	}
	if got := byFlavor["amd-com-gpu-rdma"].GPUResource; got != "amd.com/gpu" {
		t.Fatalf("zero-node amd-com-gpu-rdma GPUResource = %q, want amd.com/gpu (flavors=%+v)", got, resHealthy.Flavors)
	}
	if got := byFlavor["910b"].GPUResource; got != "huawei.com/Ascend910B" {
		t.Fatalf("zero-node 910b GPUResource = %q, want huawei.com/Ascend910B", got)
	}
	if got := byFlavor["cpu"].GPUResource; got != "" {
		t.Fatalf("cpu GPUResource = %q, want empty", got)
	}

	// 2. Cordoning & marking NotReady on the sole AMD node must NOT flip GPUResource to empty or nvidia.com/gpu.
	cordoned := amdNode.DeepCopy()
	cordoned.Spec.Unschedulable = true
	cordoned.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}
	// Use canonical mi300x pool to verify node capacity scanning on cordoned/NotReady compute nodes.
	mi300Pool := v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-mi300x"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "mi300x", RDMA: true},
	}
	resCordoned := ComputeClusterCapacity(opts, []corev1.Node{*cordoned}, []v1.ResourcePool{mi300Pool, ascendPool, cpuPool}, nil)
	byFlavorCordoned := map[string]FlavorStatus{}
	for _, fl := range resCordoned.Flavors {
		byFlavorCordoned[fl.Flavor] = fl
	}
	if got := byFlavorCordoned["mi300x-rdma"].GPUResource; got != "amd.com/gpu" {
		t.Fatalf("cordoned mi300x-rdma GPUResource = %q, want amd.com/gpu", got)
	}

	// 3. BuildWorkspaceQueues preserves vendor GPUResource and defaults non-CPU NVIDIA pools deterministically.
	nvidiaPool := v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "h800"},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-multivendor"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{
						{GPUModel: "mi300x", RDMA: true, GPUs: 4},
						{GPUModel: "h800", GPUs: 8},
					},
				},
			},
		},
	}
	lanes, err := BuildWorkspaceQueues(ws, &resCordoned, []v1.ResourcePool{mi300Pool, ascendPool, nvidiaPool, cpuPool}, platform.ComputeConfig{})
	if err != nil {
		t.Fatalf("BuildWorkspaceQueues: %v", err)
	}
	resByFlavorName := map[string]string{}
	for _, fq := range lanes[0].Flavors {
		resByFlavorName[fq.Name] = fq.GPUResource
	}
	if resByFlavorName["mi300x-rdma"] != "amd.com/gpu" {
		t.Fatalf("reserved lane mi300x-rdma GPUResource = %q, want amd.com/gpu", resByFlavorName["mi300x-rdma"])
	}
	if resByFlavorName["910b"] != "huawei.com/Ascend910B" {
		t.Fatalf("reserved lane 910b GPUResource = %q, want huawei.com/Ascend910B", resByFlavorName["910b"])
	}
	if resByFlavorName["h800"] != "nvidia.com/gpu" {
		t.Fatalf("reserved lane h800 GPUResource = %q, want nvidia.com/gpu", resByFlavorName["h800"])
	}
}
