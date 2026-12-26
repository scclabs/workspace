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

package instancetype

import (
	"math"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestAuditFixes_GPUSliceCountsOverflowAndWarmingReady(t *testing.T) {
	// MED-10: GPUSliceCounts(math.MaxInt32) must terminate without int32 overflow.
	counts := GPUSliceCounts(math.MaxInt32)
	if len(counts) == 0 || counts[len(counts)-1] != math.MaxInt32 {
		t.Fatalf("unexpected GPUSliceCounts(MaxInt32): %v", counts)
	}
	if !slices.IsSorted(counts) {
		t.Fatalf("GPUSliceCounts(MaxInt32) must be sorted ascending: %v", counts)
	}

	// MED-01: NodeWarmingReadyWithGPU recognizes LabelGPUModel and pool.Spec.GPUModel.
	readyCond := []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	nodeWithModel := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "gpu-node-1",
			Labels: map[string]string{naming.LabelGPUModel: "h800"},
		},
		Status: corev1.NodeStatus{
			Conditions: readyCond,
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("64"),
				corev1.ResourceMemory: resource.MustParse("256Gi"),
			},
		},
	}
	if NodeWarmingReadyWithGPU(nodeWithModel, nil) {
		t.Fatal("GPU node with LabelGPUModel and 0 allocatable GPUs must not be warming-ready")
	}

	nodeNoLabel := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-2"},
		Status: corev1.NodeStatus{
			Conditions: readyCond,
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("64"),
				corev1.ResourceMemory: resource.MustParse("256Gi"),
			},
		},
	}
	gpuPool := &v1.ResourcePool{Spec: v1.ResourcePoolSpec{GPUModel: "h800"}}
	if NodeWarmingReadyWithGPU(nodeNoLabel, gpuPool) {
		t.Fatal("node in GPU ResourcePool (Spec.GPUModel=h800) with 0 allocatable GPUs must not be warming-ready")
	}
	cpuPool := &v1.ResourcePool{Spec: v1.ResourcePoolSpec{GPUModel: "cpu"}}
	if !NodeWarmingReadyWithGPU(nodeNoLabel, cpuPool) {
		t.Fatal("CPU node in CPU ResourcePool should be warming-ready")
	}

	// MED-01: SynthesizeInstanceTypesFromNodesWithGPU produces deterministic output across input node orderings.
	n1 := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "node-a",
			Labels: map[string]string{
				naming.LabelGPUProduct:  "NVIDIA-H800",
				naming.LabelNetworkRDMA: "true",
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:                    resource.MustParse("64"),
				corev1.ResourceMemory:                 resource.MustParse("512Gi"),
				corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
			},
		},
	}
	n2 := *n1.DeepCopy()
	n2.Name = "node-b"
	n2.Labels[naming.LabelNetworkRDMA] = "false"

	cfg, err := platform.Parse(nil)
	if err != nil {
		t.Fatalf("platform.Parse(nil): %v", err)
	}
	a := SynthesizeInstanceTypesFromNodesWithGPU([]*corev1.Node{&n1, &n2}, cfg.InstanceTypes, cfg.GPU)
	b := SynthesizeInstanceTypesFromNodesWithGPU([]*corev1.Node{&n2, &n1}, cfg.InstanceTypes, cfg.GPU)
	if len(a) != len(b) || len(a) == 0 {
		t.Fatalf("unexpected synthesized InstanceTypes lengths: %d vs %d", len(a), len(b))
	}
	for i := range a {
		if a[i].Name != b[i].Name || !equality.Semantic.DeepEqual(a[i].Spec.RDMA, b[i].Spec.RDMA) {
			t.Fatalf("non-deterministic synthesis at index %d: %+v vs %+v", i, a[i], b[i])
		}
	}
}

func TestL03UsableMemoryAndInstanceTypeSlicingNoInt32Overflow(t *testing.T) {
	cfg, err := platform.Parse(nil)
	if err != nil {
		t.Fatalf("platform.Parse(nil): %v", err)
	}
	// Extreme memory: 3000000000 GiB (> math.MaxInt32 GiB) would overflow signed int32 without clampInt32.
	extremeMemBytes := int64(3_000_000_000) * gib
	gpuNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "extreme-gpu-node",
			Labels: map[string]string{naming.LabelGPUProduct: "NVIDIA-H800"},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:                    *resource.NewQuantity(128, resource.DecimalSI),
				corev1.ResourceMemory:                 *resource.NewQuantity(extremeMemBytes, resource.BinarySI),
				corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
			},
		},
	}
	cpuCores, memGiB := usableCPUAndMemoryGiB(gpuNode, cfg.InstanceTypes)
	if cpuCores <= 0 || memGiB != math.MaxInt32 {
		t.Fatalf("expected memGiB clamped to MaxInt32, got cpu=%d memGiB=%d", cpuCores, memGiB)
	}

	gpuFlavors := SynthesizeInstanceTypesFromNodesWithGPU([]*corev1.Node{gpuNode}, cfg.InstanceTypes, cfg.GPU)
	if len(gpuFlavors) == 0 {
		t.Fatal("expected GPU flavors synthesized for extreme node")
	}
	for _, fl := range gpuFlavors {
		// Previously sig.memGiB * count overflowed int32 for count >= 2 and collapsed to 1Gi.
		if fl.Spec.Memory.Value() <= gib {
			t.Fatalf("GPU flavor %s overflowed memory slicing to %s", fl.Name, fl.Spec.Memory.String())
		}
	}

	cpuNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "extreme-cpu-node"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    *resource.NewQuantity(128, resource.DecimalSI),
				corev1.ResourceMemory: *resource.NewQuantity(extremeMemBytes, resource.BinarySI),
			},
		},
	}
	cpuFlavors := SynthesizeInstanceTypesFromNodesWithGPU([]*corev1.Node{cpuNode}, cfg.InstanceTypes, cfg.GPU)
	if len(cpuFlavors) == 0 {
		t.Fatal("expected CPU flavors synthesized for extreme CPU node")
	}
	for _, fl := range cpuFlavors {
		if fl.Spec.Memory.Value() <= gib {
			t.Fatalf("CPU flavor %s overflowed memory slicing to %s", fl.Name, fl.Spec.Memory.String())
		}
	}
}
