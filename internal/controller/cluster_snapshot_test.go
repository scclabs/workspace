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
	"maps"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

var snapshotBenchSink uint64

func snapshotTestNode(name, gpuModel string, gpus int32, rdma bool, extraLabels map[string]string) *corev1.Node {
	labels := map[string]string{}
	if gpuModel != "" {
		labels[naming.LabelGPUProduct] = gpuModel
	}
	maps.Copy(labels, extraLabels)
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Status: corev1.NodeStatus{
			Capacity:    corev1.ResourceList{},
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("64")},
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	if gpus > 0 {
		node.Status.Allocatable[corev1.ResourceName("nvidia.com/gpu")] = *resource.NewQuantity(int64(gpus), resource.DecimalSI)
	}
	if rdma {
		labels[naming.LabelNetworkRDMA] = "true"
	}
	return node
}

func snapshotTestPool(name string, selector map[string]string, rdma bool) *v1.ResourcePool {
	return &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1.ResourcePoolSpec{
			NodeSelector: selector,
			GPUModel:     "h800",
			RDMA:         rdma,
		},
	}
}

func TestClusterStateIndexNodeFamilyAndDeletion(t *testing.T) {
	idx := NewClusterStateIndex()

	idx.UpsertNode(snapshotTestNode("n1", "NVIDIA-H800", 8, true, nil), 3, 1)
	idx.UpsertNode(snapshotTestNode("n2", "NVIDIA-H800", 8, true, nil), 0, 0)
	idx.UpsertNode(snapshotTestNode("n3", "NVIDIA-L40S", 4, false, nil), 4, 0)

	fam, ok := idx.FamilyCapacity("h800-rdma")
	if !ok {
		t.Fatalf("expected h800-rdma family capacity, got %+v", fam)
	}
	if fam.Nodes != 2 || fam.TotalGPU != 16 || fam.AllocatedGPU != 3 || fam.FreeGPU != 13 || fam.SpotGPU != 1 {
		t.Fatalf("unexpected h800-rdma capacity: %+v", fam)
	}
	if fam.SchedulableNodes != 2 || fam.UnhealthyNodes != 0 {
		t.Fatalf("unexpected h800-rdma scheduling counts: %+v", fam)
	}

	l40s, ok := idx.FamilyCapacity("l40s")
	if !ok || l40s.Nodes != 1 || l40s.TotalGPU != 4 || l40s.FreeGPU != 0 {
		t.Fatalf("unexpected l40s capacity: %+v ok=%v", l40s, ok)
	}

	sum, ok := idx.Snapshot().Node("n1")
	if !ok || !sum.Ready || !sum.RDMA || sum.TotalGPU != 8 || sum.FreeGPU != 5 || sum.SpotGPU != 1 {
		t.Fatalf("unexpected n1 summary: %+v ok=%v", sum, ok)
	}
	if sum.Schedulable() != true {
		t.Fatalf("expected n1 schedulable: %+v", sum)
	}

	prevVersion := idx.Snapshot().Version()
	idx.DeleteNode("n1")
	if idx.Snapshot().Version() <= prevVersion {
		t.Fatalf("expected snapshot version to advance after delete")
	}
	fam, _ = idx.FamilyCapacity("h800-rdma")
	if fam.Nodes != 1 || fam.TotalGPU != 8 || fam.FreeGPU != 8 || fam.SpotGPU != 0 {
		t.Fatalf("unexpected family capacity after delete: %+v", fam)
	}
	if _, ok := idx.Snapshot().Node("n1"); ok {
		t.Fatalf("expected n1 removed from snapshot")
	}

	// Unknown nodes and empty names are ignored rather than panicking.
	idx.DeleteNode("missing")
	idx.DeleteNode("")
	if idx.Snapshot().NodeCount() != 2 {
		t.Fatalf("expected 2 nodes, got %d", idx.Snapshot().NodeCount())
	}
}

func TestClusterStateIndexUnschedulableAndUnhealthy(t *testing.T) {
	idx := NewClusterStateIndex()
	node := snapshotTestNode("n1", "NVIDIA-H800", 8, true, nil)
	node.Spec.Unschedulable = true
	idx.UpsertNode(node, 0, 0)

	notReady := snapshotTestNode("n2", "NVIDIA-H800", 8, true, nil)
	notReady.Status.Conditions[0].Status = corev1.ConditionFalse
	idx.UpsertNode(notReady, 0, 0)

	fam, _ := idx.FamilyCapacity("h800-rdma")
	if fam.Nodes != 2 || fam.SchedulableNodes != 0 || fam.UnhealthyNodes != 1 {
		t.Fatalf("unexpected scheduling aggregation: %+v", fam)
	}
	sum, _ := idx.Snapshot().Node("n1")
	if sum.Schedulable() {
		t.Fatalf("expected cordoned node unschedulable: %+v", sum)
	}
}

func TestClusterStateIndexPoolMembership(t *testing.T) {
	idx := NewClusterStateIndex()
	idx.UpsertPool(snapshotTestPool("pool-a", map[string]string{naming.LabelPool: "pool-a"}, true))
	idx.UpsertPool(snapshotTestPool("pool-b", map[string]string{naming.LabelPool: "pool-b"}, true))

	nodeA := snapshotTestNode("n1", "NVIDIA-H800", 8, true, map[string]string{naming.LabelPool: "pool-a"})
	nodeB := snapshotTestNode("n2", "NVIDIA-H800", 8, true, map[string]string{naming.LabelPool: "pool-b"})
	idx.UpsertNode(nodeA, 2, 0)
	idx.UpsertNode(nodeB, 8, 0)

	a, ok := idx.PoolSummary("pool-a")
	if !ok || a.Nodes != 1 || a.TotalGPU != 8 || a.AllocatedGPU != 2 || a.FreeGPU != 6 || a.SchedulableNodes != 1 {
		t.Fatalf("unexpected pool-a summary: %+v ok=%v", a, ok)
	}
	b, _ := idx.PoolSummary("pool-b")
	if b.Nodes != 1 || b.AllocatedGPU != 8 || b.FreeGPU != 0 {
		t.Fatalf("unexpected pool-b summary: %+v", b)
	}

	// Move n1 to pool-b: pool-a must drop it and pool-b must gain it.
	idx.UpsertNode(snapshotTestNode("n1", "NVIDIA-H800", 8, true, map[string]string{naming.LabelPool: "pool-b"}), 0, 0)
	a, _ = idx.PoolSummary("pool-a")
	if a.Nodes != 0 || a.TotalGPU != 0 {
		t.Fatalf("expected pool-a emptied after relabel, got %+v", a)
	}
	b, _ = idx.PoolSummary("pool-b")
	if b.Nodes != 2 || b.TotalGPU != 16 || b.AllocatedGPU != 8 {
		t.Fatalf("expected pool-b to adopt n1, got %+v", b)
	}

	// Deleting a member node subtracts it from whichever pools tracked it.
	idx.DeleteNode("n2")
	b, _ = idx.PoolSummary("pool-b")
	if b.Nodes != 1 || b.TotalGPU != 8 {
		t.Fatalf("expected pool-b to drop n2, got %+v", b)
	}

	idx.DeletePool("pool-b")
	if _, ok := idx.PoolSummary("pool-b"); ok {
		t.Fatalf("expected pool-b summary removed")
	}
}

func TestClusterStateIndexQueueGuarantees(t *testing.T) {
	idx := NewClusterStateIndex()
	now := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	idx.Now = func() time.Time { return now }

	nq := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a", Namespace: "workspace-a"},
		Spec: v1.NamespaceQueueSpec{WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
			Guarantees: []v1.WorkspaceComputeQuota{
				{GPUModel: "h800", RDMA: true, GuaranteedGPUs: 8},
				{GPUModel: "l40s", GuaranteedGPUs: 4},
			},
		}},
	}
	idx.UpsertQueue(nq)

	fam, ok := idx.FamilyCapacity("h800-rdma")
	if !ok || fam.GuaranteedGPU != 8 || fam.Queues != 1 || fam.Nodes != 0 {
		t.Fatalf("unexpected queue-only family capacity: %+v ok=%v", fam, ok)
	}
	if l40s, _ := idx.FamilyCapacity("l40s"); l40s.GuaranteedGPU != 4 {
		t.Fatalf("unexpected l40s guarantees: %+v", l40s)
	}
	if idx.Snapshot().QueueCount() != 1 {
		t.Fatalf("expected 1 tracked queue, got %d", idx.Snapshot().QueueCount())
	}

	// Updating replaces instead of accumulating.
	nq.Spec.Guarantees = []v1.WorkspaceComputeQuota{{GPUModel: "h800", RDMA: true, GuaranteedGPUs: 16}}
	idx.UpsertQueue(nq)
	if fam, _ := idx.FamilyCapacity("h800-rdma"); fam.GuaranteedGPU != 16 || fam.Queues != 1 {
		t.Fatalf("expected replaced guarantees, got %+v", fam)
	}
	if l40s, ok := idx.FamilyCapacity("l40s"); ok {
		t.Fatalf("expected l40s family dropped with no nodes/queues, got %+v", l40s)
	}

	idx.DeleteQueue("workspace-a", "team-a")
	if _, ok := idx.FamilyCapacity("h800-rdma"); ok {
		t.Fatalf("expected h800-rdma family dropped after queue deletion")
	}

	// A queue already marked for deletion is treated as removed.
	nq.DeletionTimestamp = &metav1.Time{Time: now}
	idx.UpsertQueue(nq)
	if idx.Snapshot().QueueCount() != 0 {
		t.Fatalf("expected deleting queue ignored, got %d", idx.Snapshot().QueueCount())
	}
}

func TestClusterStateIndexSnapshotImmutability(t *testing.T) {
	idx := NewClusterStateIndex()
	idx.UpsertPool(snapshotTestPool("pool-a", map[string]string{naming.LabelPool: "pool-a"}, false))
	idx.UpsertNode(snapshotTestNode("n1", "NVIDIA-H800", 8, false, map[string]string{naming.LabelPool: "pool-a"}), 0, 0)

	before := idx.Snapshot()
	beforeFamily, _ := before.FamilyCapacity("h800")

	idx.UpsertNode(snapshotTestNode("n2", "NVIDIA-H800", 8, false, map[string]string{naming.LabelPool: "pool-a"}), 0, 0)
	idx.DeletePool("pool-a")

	afterFamily, _ := before.FamilyCapacity("h800")
	if afterFamily != beforeFamily {
		t.Fatalf("earlier snapshot mutated: before=%+v after=%+v", beforeFamily, afterFamily)
	}
	if _, ok := before.PoolSummary("pool-a"); !ok {
		t.Fatalf("earlier snapshot lost pool-a after DeletePool")
	}
	if before.NodeCount() != 1 {
		t.Fatalf("earlier snapshot node count changed: %d", before.NodeCount())
	}
	if afterFamily.Nodes != 1 {
		t.Fatalf("earlier snapshot family node count changed: %+v", afterFamily)
	}
}

func TestClusterStateIndexConcurrentAccess(t *testing.T) {
	idx := NewClusterStateIndex()
	idx.UpsertPool(snapshotTestPool("pool-a", map[string]string{naming.LabelPool: "pool-a"}, true))

	const (
		writers = 4
		nodes   = 200
		rounds  = 50
	)
	var wg sync.WaitGroup
	start := make(chan struct{})

	for w := range writers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-start
			for r := range rounds {
				name := fmt.Sprintf("n-%d-%d", w, r%nodes)
				idx.UpsertNode(
					snapshotTestNode(name, "NVIDIA-H800", 8, true, map[string]string{naming.LabelPool: "pool-a"}),
					int32(r%8), int32(r%3),
				)
				if r%5 == 0 {
					idx.DeleteNode(name)
				}
				if r%7 == 0 {
					idx.UpsertQueue(&v1.NamespaceQueue{
						ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("q-%d", w), Namespace: "workspace-a"},
						Spec: v1.NamespaceQueueSpec{WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
							Guarantees: []v1.WorkspaceComputeQuota{{GPUModel: "h800", RDMA: true, GuaranteedGPUs: int32(r % 8)}},
						}},
					})
				}
				if r%11 == 0 {
					idx.DeleteQueue("workspace-a", fmt.Sprintf("q-%d", w))
				}
			}
		}(w)
	}
	for range 4 {
		wg.Go(func() {
			<-start
			for range rounds * 4 {
				snap := idx.Snapshot()
				_, _ = snap.FamilyCapacity("h800-rdma")
				_, _ = snap.PoolSummary("pool-a")
				_, _ = snap.Node("n-0-0")
				_ = snap.NodeCount()
				_ = snap.Version()
			}
		})
	}

	close(start)
	wg.Wait()

	snap := idx.Snapshot()
	if snap.NodeCount() < 0 {
		t.Fatalf("negative node count: %d", snap.NodeCount())
	}
	fam, _ := snap.FamilyCapacity("h800-rdma")
	if fam.Nodes != int32(snap.NodeCount()) {
		t.Fatalf("family nodes %d != snapshot nodes %d", fam.Nodes, snap.NodeCount())
	}
}

func TestClusterSnapshotReadsAreAllocationFree(t *testing.T) {
	idx := NewClusterStateIndex()
	idx.UpsertPool(snapshotTestPool("pool-a", map[string]string{naming.LabelPool: "pool-a"}, true))
	for i := range 256 {
		idx.UpsertNode(
			snapshotTestNode(fmt.Sprintf("n-%04d", i), "NVIDIA-H800", 8, true, map[string]string{naming.LabelPool: "pool-a"}),
			0, 0,
		)
	}

	allocs := testing.AllocsPerRun(100, func() {
		snap := idx.Snapshot()
		fc, _ := snap.FamilyCapacity("h800-rdma")
		ps, _ := snap.PoolSummary("pool-a")
		sum, _ := snap.Node("n-0000")
		snapshotBenchSink += uint64(fc.Nodes + ps.Nodes + int32(snap.NodeCount()))
		if sum.TotalGPU != 8 {
			t.Fatalf("unexpected node summary: %+v", sum)
		}
	})
	if allocs != 0 {
		t.Fatalf("expected zero allocations on snapshot reads, got %v", allocs)
	}
}

// BenchmarkClusterSnapshot_10kNodes_1kQueues measures the O(1) read path for a
// 10k Node / 1k NamespaceQueue cluster. Red line: <50 µs/op and 0 B/op.
func BenchmarkClusterSnapshot_10kNodes_1kQueues(b *testing.B) {
	idx := NewClusterStateIndex()
	models := []string{"NVIDIA-H800", "NVIDIA-B200", "NVIDIA-L40S", "NVIDIA-A100"}

	for p := range 8 {
		idx.UpsertPool(snapshotTestPool(
			fmt.Sprintf("pool-%d", p),
			map[string]string{naming.LabelPool: fmt.Sprintf("pool-%d", p)},
			p%2 == 0,
		))
	}
	for i := range 10000 {
		model := models[i%len(models)]
		idx.UpsertNode(
			snapshotTestNode(
				fmt.Sprintf("node-%05d", i), model, 8, i%2 == 0,
				map[string]string{naming.LabelPool: fmt.Sprintf("pool-%d", i%8)},
			),
			int32(i%8), int32(i%3),
		)
	}
	for i := range 1000 {
		idx.UpsertQueue(&v1.NamespaceQueue{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("queue-%04d", i), Namespace: "workspace-a"},
			Spec: v1.NamespaceQueueSpec{WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
				Guarantees: []v1.WorkspaceComputeQuota{
					{GPUModel: "h800", RDMA: true, GuaranteedGPUs: 8},
					{GPUModel: "b200", RDMA: true, GuaranteedGPUs: 16},
				},
			}},
		})
	}

	if got := idx.Snapshot().NodeCount(); got != 10000 {
		b.Fatalf("expected 10000 nodes, got %d", got)
	}
	if got := idx.Snapshot().QueueCount(); got != 1000 {
		b.Fatalf("expected 1000 queues, got %d", got)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		snap := idx.Snapshot()
		fc, _ := idx.FamilyCapacity("h800-rdma")
		ps, _ := idx.PoolSummary("pool-0")
		sum, _ := snap.Node("node-00042")
		snapshotBenchSink += uint64(fc.Nodes) + uint64(ps.Nodes) + uint64(sum.TotalGPU) + uint64(snap.NodeCount())
	}
	b.ReportMetric(4, "reads/op")
}

// BenchmarkClusterStateIndex_NodeUpsert measures the copy-on-write write path at
// 10k-node scale (one bucket copy per event, not a full cluster copy).
func BenchmarkClusterStateIndex_NodeUpsert(b *testing.B) {
	idx := NewClusterStateIndex()
	for i := range 10000 {
		idx.UpsertNode(snapshotTestNode(fmt.Sprintf("node-%05d", i), "NVIDIA-H800", 8, true, nil), 0, 0)
	}
	node := snapshotTestNode("node-churn", "NVIDIA-H800", 8, true, nil)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		idx.UpsertNode(node, int32(i%8), int32(i%3))
	}
}
