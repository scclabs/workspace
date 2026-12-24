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

func TestAuditFixes_CPURDMACanonicalization(t *testing.T) {
	// HIGH-06: CPU node with LabelNetworkRDMA=true and CPU ResourcePool with RDMA=true
	// must canonicalize to a single "cpu" flavor with no workspace.scclabs.dev/rdma label.
	cpuNode := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "cpu-rdma-node",
			Labels: map[string]string{
				naming.LabelNetworkRDMA: "true",
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("32"),
				corev1.ResourceMemory: resource.MustParse("128Gi"),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	cpuPool := v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-pool"},
		Spec: v1.ResourcePoolSpec{
			GPUModel: "cpu",
			RDMA:     true,
		},
	}
	ws := v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-cpu"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{{GPUModel: "cpu", RDMA: true, GPUs: 0}},
				},
			},
		},
	}
	res := ComputeClusterCapacity(ClusterCapacityOptions{}, []corev1.Node{cpuNode}, []v1.ResourcePool{cpuPool}, []v1.Workspace{ws})
	if len(res.Projections) != 1 {
		t.Fatalf("expected 1 canonical cpu projection, got %+v", res.Projections)
	}
	proj := res.Projections[0]
	if proj.Name != "cpu" || proj.RDMA {
		t.Fatalf("expected canonical cpu projection with RDMA=false, got name=%q rdma=%v", proj.Name, proj.RDMA)
	}
	if _, hasRDMA := proj.NodeLabels[naming.LabelNetworkRDMA]; hasRDMA {
		t.Fatalf("cpu projection must not carry %s label: %v", naming.LabelNetworkRDMA, proj.NodeLabels)
	}
}

func TestAuditFixes_EffectiveHealthCheckAndPoolMatchingPrecedence(t *testing.T) {
	// HIGH-08: Pool AutoTaintUnhealthy=true inherits platform health check rules when pool omits them.
	platCfg := platform.ResourcePoolConfig{
		AutoTaintUnhealthy:      false,
		UnhealthyNodeConditions: []platform.NodeConditionMatcher{{Type: "GPUXidError", Status: "True"}},
		UnhealthyNodeLabels:     map[string]string{"gpu-health": "bad"},
	}
	pool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-h800"},
		Spec: v1.ResourcePoolSpec{
			HealthCheck: &v1.ResourcePoolHealthCheck{
				AutoTaintUnhealthy: new(true),
			},
		},
	}
	hc := EffectiveHealthCheck(pool.Spec.HealthCheck, platCfg)
	if hc == nil || hc.AutoTaintUnhealthy == nil || !*hc.AutoTaintUnhealthy {
		t.Fatal("expected AutoTaintUnhealthy=true")
	}
	if len(hc.UnhealthyNodeConditions) != 1 || hc.UnhealthyNodeConditions[0].Type != "GPUXidError" {
		t.Fatalf("expected inherited platform UnhealthyNodeConditions, got %v", hc.UnhealthyNodeConditions)
	}
	if hc.UnhealthyNodeLabels["gpu-health"] != "bad" {
		t.Fatalf("expected inherited platform labels, got labels=%v", hc.UnhealthyNodeLabels)
	}

	// HIGH-08: Custom pool nodeSelector beats stale auto-pool label, and pools with custom nodeSelector
	// do not match via labelPool alone when nodeSelector fails.
	node := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gpu-migrated",
			Labels: map[string]string{
				naming.LabelGPUProduct: "NVIDIA-H800",
				naming.LabelAutoPool:   "auto-h800",
				"dedicated":            "ml",
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8")},
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	autoPool := v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "auto-h800",
			Labels: map[string]string{naming.LabelManagedBy: naming.ManagedBy},
		},
		Spec: v1.ResourcePoolSpec{
			GPUModel:     "h800",
			NodeSelector: map[string]string{naming.LabelAutoPool: "auto-h800"},
		},
	}
	customPool := v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "custom-ml"},
		Spec: v1.ResourcePoolSpec{
			GPUModel:     "h800",
			NodeSelector: map[string]string{"dedicated": "ml"},
			Taints:       []v1.ResourcePoolTaint{{Key: "dedicated", Value: "ml", Effect: "NoSchedule"}},
		},
	}
	res := ComputeClusterCapacity(ClusterCapacityOptions{}, []corev1.Node{node}, []v1.ResourcePool{autoPool, customPool}, nil)
	var customGPUs, autoGPUs int32
	for _, p := range res.Projections {
		if p.OwningPool != nil && p.OwningPool.Name == "custom-ml" {
			customGPUs = p.EffectiveCohortGPUs
		}
		if p.OwningPool != nil && p.OwningPool.Name == "auto-h800" {
			autoGPUs = p.EffectiveCohortGPUs
		}
	}
	if customGPUs != 8 || autoGPUs != 0 {
		t.Fatalf("expected customPool to win node (customGPUs=8, autoGPUs=0), got customGPUs=%d autoGPUs=%d projections=%+v",
			customGPUs, autoGPUs, res.Projections)
	}
}

func TestAuditFixes_ElasticQueueRespectsAccessAllowsAndFlavorFamilyKey(t *testing.T) {
	// HIGH-09: Reserved-only (or 0-GPU) family outside workspace ResourcePools must not leak into elastic queues.
	h800Node := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "h800-1",
			Labels: map[string]string{naming.LabelGPUProduct: "NVIDIA-H800", "pool": "vip"},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8")},
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	a100Node := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "a100-1",
			Labels: map[string]string{naming.LabelGPUProduct: "NVIDIA-A100", "pool": "shared"},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8")},
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	vipPool := v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "vip-pool"},
		Spec: v1.ResourcePoolSpec{
			NodeSelector: map[string]string{"pool": "vip"},
			Taints:       []v1.ResourcePoolTaint{{Key: "vip", Value: "true", Effect: "NoSchedule"}},
		},
	}
	sharedPool := v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "shared-pool"},
		Spec:       v1.ResourcePoolSpec{NodeSelector: map[string]string{"pool": "shared"}},
	}
	ws := v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Spec: v1.WorkspaceSpec{
			ResourcePools: []string{"shared-pool"},
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Enabled: new(true),
					// Even if a user lists GPUs=0 for a family they don't have pool access to,
					// it must not open access to vip-pool in elastic queues.
					Quotas: []v1.WorkspaceReservedQuota{{GPUModel: "h800", GPUs: 0}},
				},
				OnDemand: &v1.WorkspaceElasticQueueSpec{Enabled: new(true)},
			},
		},
	}
	res := ComputeClusterCapacity(ClusterCapacityOptions{}, []corev1.Node{h800Node, a100Node}, []v1.ResourcePool{vipPool, sharedPool}, []v1.Workspace{ws})
	lanes, err := BuildWorkspaceQueues(&ws, &res, []v1.ResourcePool{vipPool, sharedPool}, platform.ComputeConfig{})
	if err != nil {
		t.Fatalf("BuildWorkspaceQueues: %v", err)
	}
	for _, lane := range lanes {
		for _, fl := range lane.Flavors {
			if fl.Name == "h800-vip-pool" || fl.Name == "h800" {
				t.Fatalf("unauthorized h800 flavor %q leaked into lane %q", fl.Name, lane.Name)
			}
		}
	}

	// MED-01: FlavorFamilyKey extracts family accurately for pool-suffixed and CPU flavors.
	if got, ok := FlavorFamilyKey("5090-team-h800"); !ok || got != "5090" {
		t.Fatalf("FlavorFamilyKey(5090-team-h800) = (%q, %v), want (5090, true)", got, ok)
	}
	if got, ok := FlavorFamilyKey("h800-rdma-vip-pool"); !ok || got != "h800-rdma" {
		t.Fatalf("FlavorFamilyKey(h800-rdma-vip-pool) = (%q, %v), want (h800-rdma, true)", got, ok)
	}
	if got, ok := FlavorFamilyKey("cpu-pool-a"); !ok || got != "cpu" {
		t.Fatalf("FlavorFamilyKey(cpu-pool-a) = (%q, %v), want (cpu, true)", got, ok)
	}
}
