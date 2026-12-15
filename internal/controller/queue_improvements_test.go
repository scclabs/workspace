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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/capacity"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestQueueImprovementsSharedCQDefaultSpotOffAndStrategies(t *testing.T) {
	computeCfg := platform.ComputeConfig{
		EnableFairSharing:        new(true),
		ReservedQueueingStrategy: naming.QueueingStrategyStrictFIFO,
	}

	// 1. Default workspace: spot disabled by default, ondemand uses shared ClusterQueue.
	wsDefault := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-basic"},
		Spec:       v1.WorkspaceSpec{Compute: &v1.WorkspaceComputeSpec{}},
	}
	lanes, err := capacity.BuildWorkspaceQueues(wsDefault, nil, nil, computeCfg)
	if err != nil {
		t.Fatalf("BuildWorkspaceQueues(default): %v", err)
	}
	if len(lanes) != 1 || lanes[0].Name != naming.OndemandQueueName {
		t.Fatalf("expected only ondemand queue by default, got %+v", lanes)
	}
	if !lanes[0].SharedClusterQueue {
		t.Fatalf("expected default ondemand lane to use shared ClusterQueue")
	}
	if lanes[0].FairSharingWeight == nil || *lanes[0].FairSharingWeight != 10 {
		t.Fatalf("expected ondemand FairSharingWeight=10, got %v", lanes[0].FairSharingWeight)
	}

	// 2. Explicit spot + reserved + CPU/Memory quota: dedicated CQs, StrictFIFO on reserved,
	// lower FairSharingWeight on spot, real CPU/Memory nominalQuota on cpu flavor.
	cpuQty := resource.MustParse("32")
	memQty := resource.MustParse("128Gi")
	wsCustom := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-custom"},
		Spec: v1.WorkspaceSpec{
			Quota: &v1.WorkspaceQuota{
				MaxCPU:    &cpuQty,
				MaxMemory: &memQty,
			},
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{{GPUModel: "h800", RDMA: true, GPUs: 8}},
				},
				Spot: &v1.WorkspaceElasticQueueSpec{
					Enabled: new(true),
				},
			},
		},
	}
	customLanes, err := capacity.BuildWorkspaceQueues(wsCustom, nil, nil, computeCfg)
	if err != nil {
		t.Fatalf("BuildWorkspaceQueues(custom): %v", err)
	}
	if len(customLanes) != 3 {
		t.Fatalf("expected 3 lanes, got %d", len(customLanes))
	}
	byName := map[string]capacity.WorkspaceQueueLane{}
	for _, l := range customLanes {
		byName[l.Name] = l
	}
	if byName[naming.ReservedQueueName].QueueingStrategy != naming.QueueingStrategyStrictFIFO {
		t.Fatalf("expected reserved QueueingStrategy=StrictFIFO, got %q", byName[naming.ReservedQueueName].QueueingStrategy)
	}
	if byName[naming.OndemandQueueName].SharedClusterQueue {
		t.Fatalf("expected workspace with CPU/Memory quota to use dedicated ClusterQueue")
	}
	if byName[naming.SpotQueueName].FairSharingWeight == nil || *byName[naming.SpotQueueName].FairSharingWeight != 1 {
		t.Fatalf("expected spot FairSharingWeight=1 (< ondemand 10), got %v", byName[naming.SpotQueueName].FairSharingWeight)
	}

	// Verify kueue.ClusterQueue projects StrictFIFO and real CPU/Memory quota on cpu flavor.
	resCQ := kueue.ClusterQueue(kueue.ClusterQueueOptions{
		Namespace:        "team-custom",
		QueueName:        naming.ReservedQueueName,
		Cohort:           naming.RootCohort,
		QueueingStrategy: byName[naming.ReservedQueueName].QueueingStrategy,
		Flavors: []kueue.FlavorQuota{{
			Name:          naming.GPUModelCPU,
			NominalCPU:    "32",
			NominalMemory: "128Gi",
		}},
	})
	if strategy, _, _ := unstructured.NestedString(resCQ.Object, "spec", "queueingStrategy"); strategy != naming.QueueingStrategyStrictFIFO {
		t.Fatalf("ClusterQueue queueingStrategy = %q, want StrictFIFO", strategy)
	}
}

func TestApplyLocalQueueRecreatesOnClusterQueueSwitch(t *testing.T) {
	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	_ = v1.AddToScheme(s)
	c := fake.NewClientBuilder().WithScheme(s).Build()
	ctx := context.Background()

	lqShared := kueue.LocalQueueWithOptions(kueue.LocalQueueOptions{
		Namespace:    "team-a",
		Name:         naming.OndemandQueueName,
		ClusterQueue: naming.SharedClusterQueue(naming.RootCohort, naming.OndemandQueueName),
	})
	if requeue, err := applyLocalQueue(ctx, c, lqShared); err != nil || requeue {
		t.Fatalf("initial applyLocalQueue: requeue=%v err=%v", requeue, err)
	}

	lqDedicated := kueue.LocalQueueWithOptions(kueue.LocalQueueOptions{
		Namespace:    "team-a",
		Name:         naming.OndemandQueueName,
		ClusterQueue: naming.QueueClusterQueue("team-a", naming.OndemandQueueName),
	})
	if requeue, err := applyLocalQueue(ctx, c, lqDedicated); err != nil || requeue {
		t.Fatalf("switch applyLocalQueue: requeue=%v err=%v", requeue, err)
	}

	got := &unstructured.Unstructured{}
	got.SetGroupVersionKind(kueue.LocalQueueGVK)
	if err := c.Get(ctx, client.ObjectKey{Namespace: "team-a", Name: naming.OndemandQueueName}, got); err != nil {
		t.Fatalf("get LocalQueue after switch: %v", err)
	}
	cqRef, _, _ := unstructured.NestedString(got.Object, "spec", "clusterQueue")
	if cqRef != naming.QueueClusterQueue("team-a", naming.OndemandQueueName) {
		t.Fatalf("LocalQueue clusterQueue = %q, want %q", cqRef, naming.QueueClusterQueue("team-a", naming.OndemandQueueName))
	}
}

func TestWorkloadAccountingReconcilerLifecycle(t *testing.T) {
	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	_ = v1.AddToScheme(s)

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-acct",
			Labels: map[string]string{naming.LabelWorkspace: "team-acct"},
		},
	}
	admittedAt := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	finishedAt := admittedAt.Add(120 * time.Second)

	wl := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Workload",
		"metadata": map[string]any{
			"name":      "job-1",
			"namespace": "team-acct",
			"uid":       "uid-job-1",
		},
		"spec": map[string]any{
			"queueName": naming.OndemandQueueName,
		},
		"status": map[string]any{
			"conditions": []any{
				map[string]any{
					"type":               "Admitted",
					"status":             "True",
					"lastTransitionTime": admittedAt.Format(time.RFC3339),
				},
			},
			"admission": map[string]any{
				"podSetAssignments": []any{
					map[string]any{
						"flavors":       map[string]any{"nvidia.com/gpu": "h800-rdma"},
						"resourceUsage": map[string]any{"nvidia.com/gpu": "8"},
					},
				},
			},
		},
	}}
	wl.SetGroupVersionKind(kueue.WorkloadGVK)

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, wl).Build()
	r := &WorkloadAccountingReconciler{
		Client: c,
		Now:    func() time.Time { return finishedAt },
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "team-acct", Name: "job-1"}}

	// 1. Admitted: tracked in active sessions.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("reconcile admitted: %v", err)
	}
	if len(r.active) != 1 {
		t.Fatalf("expected 1 active workload session, got %d", len(r.active))
	}

	// 2. Mark Finished: session closed and recorded exactly once.
	if err := unstructured.SetNestedSlice(wl.Object, []any{
		map[string]any{
			"type":               "Admitted",
			"status":             "True",
			"lastTransitionTime": admittedAt.Format(time.RFC3339),
		},
		map[string]any{
			"type":               "Finished",
			"status":             "True",
			"lastTransitionTime": finishedAt.Format(time.RFC3339),
		},
	}, "status", "conditions"); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(context.Background(), wl); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("reconcile finished: %v", err)
	}
	if len(r.active) != 0 {
		t.Fatalf("expected 0 active sessions after finish, got %d", len(r.active))
	}
	if r.recorded.count() != 1 {
		t.Fatalf("expected 1 recorded completion entry, got %d", r.recorded.count())
	}

	// 3. Reconciling the same finished Workload again is deduplicated.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("reconcile finished duplicate: %v", err)
	}
	if r.recorded.count() != 1 {
		t.Fatalf("expected deduplicated recorded ring size 1, got %d", r.recorded.count())
	}
}

func TestSharedClusterQueueSuspendUsesLocalQueueStopPolicyInPlace(t *testing.T) {
	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	_ = v1.AddToScheme(s)
	c := fake.NewClientBuilder().WithScheme(s).Build()
	ctx := context.Background()

	r := &WorkspaceReconciler{Client: c, Kueue: true}
	cfg, err := platform.Parse(nil)
	if err != nil {
		t.Fatalf("platform.Parse: %v", err)
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-shared", UID: "uid-shared"},
		Spec: v1.WorkspaceSpec{
			SuspendPolicy: v1.SuspendPolicyHoldAndDrain,
			Compute:       &v1.WorkspaceComputeSpec{},
		},
	}
	lanes, err := capacity.BuildWorkspaceQueues(ws, nil, nil, cfg.Compute)
	if err != nil {
		t.Fatalf("BuildWorkspaceQueues: %v", err)
	}
	if len(lanes) != 1 || !lanes[0].SharedClusterQueue {
		t.Fatalf("expected single shared elastic lane, got %+v", lanes)
	}
	sharedCQ := naming.SharedClusterQueue(naming.RootCohort, naming.OndemandQueueName)

	// 1. Active: LocalQueue binds to shared ClusterQueue with stopPolicy=None, zero dedicated CQs created.
	if prog, err := r.projectKueueQueues(ctx, ws, cfg, "team-shared", lanes, false, nil, nil); err != nil || prog {
		t.Fatalf("active projectKueueQueues: prog=%v err=%v", prog, err)
	}
	lq := &unstructured.Unstructured{}
	lq.SetGroupVersionKind(kueue.LocalQueueGVK)
	if err := c.Get(ctx, client.ObjectKey{Namespace: "team-shared", Name: naming.OndemandQueueName}, lq); err != nil {
		t.Fatalf("get active LocalQueue: %v", err)
	}
	if gotCQ, _, _ := unstructured.NestedString(lq.Object, "spec", "clusterQueue"); gotCQ != sharedCQ {
		t.Fatalf("active LocalQueue clusterQueue = %q, want %q", gotCQ, sharedCQ)
	}
	if gotSP, _, _ := unstructured.NestedString(lq.Object, "spec", "stopPolicy"); gotSP != "None" {
		t.Fatalf("active LocalQueue stopPolicy = %q, want None", gotSP)
	}

	// 2. Suspended with HoldAndDrain: BuildWorkspaceQueues keeps SharedClusterQueue=true,
	//    LocalQueue keeps shared ClusterQueue in-place with stopPolicy=HoldAndDrain,
	//    and zero throwaway dedicated ClusterQueues are created.
	ws.Spec.Suspend = true
	suspendedLanes, err := capacity.BuildWorkspaceQueues(ws, nil, nil, cfg.Compute)
	if err != nil {
		t.Fatalf("BuildWorkspaceQueues(suspended): %v", err)
	}
	if len(suspendedLanes) != 1 || !suspendedLanes[0].SharedClusterQueue {
		t.Fatalf("expected suspended shared elastic lane to remain SharedClusterQueue=true, got %+v", suspendedLanes)
	}
	if prog, err := r.projectKueueQueues(ctx, ws, cfg, "team-shared", suspendedLanes, true, nil, nil); err != nil || prog {
		t.Fatalf("suspended projectKueueQueues: prog=%v err=%v", prog, err)
	}
	if err := c.Get(ctx, client.ObjectKey{Namespace: "team-shared", Name: naming.OndemandQueueName}, lq); err != nil {
		t.Fatalf("get suspended LocalQueue: %v", err)
	}
	if gotCQ, _, _ := unstructured.NestedString(lq.Object, "spec", "clusterQueue"); gotCQ != sharedCQ {
		t.Fatalf("suspended LocalQueue clusterQueue changed to %q, want %q", gotCQ, sharedCQ)
	}
	if gotSP, _, _ := unstructured.NestedString(lq.Object, "spec", "stopPolicy"); gotSP != "HoldAndDrain" {
		t.Fatalf("suspended LocalQueue stopPolicy = %q, want HoldAndDrain", gotSP)
	}
	if len(ws.Status.Queues) != 1 || ws.Status.Queues[0].State != queueStateSuspended {
		t.Fatalf("expected Suspended queue status, got %+v", ws.Status.Queues)
	}
	cqList := &unstructured.UnstructuredList{}
	cqList.SetGroupVersionKind(kueue.GroupVersion.WithKind("ClusterQueueList"))
	if err := c.List(ctx, cqList); err != nil {
		t.Fatalf("list ClusterQueues: %v", err)
	}
	if len(cqList.Items) != 0 {
		t.Fatalf("expected zero throwaway dedicated ClusterQueues on shared CQ suspend, got %d", len(cqList.Items))
	}

	// 3. Resumed: stopPolicy reverts in-place to None and status returns to Open.
	if prog, err := r.projectKueueQueues(ctx, ws, cfg, "team-shared", lanes, false, nil, nil); err != nil || prog {
		t.Fatalf("resumed projectKueueQueues: prog=%v err=%v", prog, err)
	}
	if err := c.Get(ctx, client.ObjectKey{Namespace: "team-shared", Name: naming.OndemandQueueName}, lq); err != nil {
		t.Fatalf("get resumed LocalQueue: %v", err)
	}
	if gotSP, _, _ := unstructured.NestedString(lq.Object, "spec", "stopPolicy"); gotSP != "None" {
		t.Fatalf("resumed LocalQueue stopPolicy = %q, want None", gotSP)
	}
	if len(ws.Status.Queues) != 1 || ws.Status.Queues[0].State != queueStateOpen {
		t.Fatalf("expected Open queue status after resume, got %+v", ws.Status.Queues)
	}
}
