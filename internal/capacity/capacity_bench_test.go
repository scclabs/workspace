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
	"fmt"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func makeBenchDataset(numNodes, numPools, numWorkspaces int) ([]corev1.Node, []v1.ResourcePool, []v1.Workspace) {
	gpuModels := []string{"NVIDIA-H800", "NVIDIA-H100", "NVIDIA-A100", "NVIDIA-L40S"}
	nodes := make([]corev1.Node, 0, numNodes)
	for i := range numNodes {
		model := gpuModels[i%len(gpuModels)]
		rdma := "false"
		if i%2 == 0 {
			rdma = "true"
		}
		poolName := fmt.Sprintf("pool-%d", i%max(numPools, 1))
		nodes = append(nodes, corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name: fmt.Sprintf("node-%05d", i),
				Labels: map[string]string{
					naming.LabelGPUProduct:  model,
					naming.LabelNetworkRDMA: rdma,
					naming.LabelPool:        poolName,
				},
			},
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{
					corev1.ResourceCPU:       resource.MustParse("64"),
					corev1.ResourceMemory:    resource.MustParse("512Gi"),
					instancetype.ResourceGPU: *resource.NewQuantity(8, resource.DecimalSI),
				},
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			},
		})
	}

	pools := make([]v1.ResourcePool, 0, numPools)
	shortModels := []string{"h800", "h100", "a100", "l40s"}
	for i := range numPools {
		pName := fmt.Sprintf("pool-%d", i)
		pools = append(pools, v1.ResourcePool{
			ObjectMeta: metav1.ObjectMeta{Name: pName},
			Spec: v1.ResourcePoolSpec{
				GPUModel:     shortModels[i%len(shortModels)],
				RDMA:         i%2 == 0,
				NodeSelector: map[string]string{naming.LabelPool: pName},
			},
		})
	}

	workspaces := make([]v1.Workspace, 0, numWorkspaces)
	for i := range numWorkspaces {
		workspaces = append(workspaces, v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("team-%05d", i)},
			Spec: v1.WorkspaceSpec{
				Compute: &v1.WorkspaceComputeSpec{
					Reserved: &v1.WorkspaceReservedQueueSpec{
						Quotas: []v1.WorkspaceReservedQuota{{
							GPUModel: shortModels[i%len(shortModels)],
							RDMA:     i%2 == 0,
							GPUs:     8,
						}},
					},
				},
			},
		})
	}
	return nodes, pools, workspaces
}

func benchmarkComputeClusterCapacity(b *testing.B, numNodes, numPools, numQueues int) {
	nodes, pools, queues := makeBenchDataset(numNodes, numPools, numQueues)
	opts := ClusterCapacityOptions{DefaultHotSpareNodes: 1}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		res := ComputeClusterCapacity(opts, nodes, pools, queues)
		if len(res.Flavors) == 0 {
			b.Fatal("expected non-empty flavors")
		}
	}
}

func BenchmarkComputeClusterCapacity_100Nodes_20Pools_100Queues(b *testing.B) {
	benchmarkComputeClusterCapacity(b, 100, 20, 100)
}

func BenchmarkComputeClusterCapacity_1000Nodes_50Pools_10000Queues(b *testing.B) {
	benchmarkComputeClusterCapacity(b, 1000, 50, 10000)
}

func BenchmarkBuildNamespaceQueues_100(b *testing.B) {
	nodes, pools, queues := makeBenchDataset(100, 20, 100)
	capRes := ComputeClusterCapacity(ClusterCapacityOptions{DefaultHotSpareNodes: 1}, nodes, pools, queues)
	cfg := platform.ComputeConfig{}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for i := range queues {
			lanes, err := BuildWorkspaceQueues(&queues[i], &capRes, pools, cfg)
			if err != nil || len(lanes) == 0 {
				b.Fatalf("unexpected error/lanes: %v", err)
			}
		}
	}
}

func BenchmarkBuildNamespaceQueues_10000(b *testing.B) {
	nodes, pools, queues := makeBenchDataset(500, 50, 10000)
	capRes := ComputeClusterCapacity(ClusterCapacityOptions{DefaultHotSpareNodes: 1}, nodes, pools, queues)
	cfg := platform.ComputeConfig{}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for i := range queues {
			lanes, err := BuildWorkspaceQueues(&queues[i], &capRes, pools, cfg)
			if err != nil || len(lanes) == 0 {
				b.Fatalf("unexpected error/lanes: %v", err)
			}
		}
	}
}
