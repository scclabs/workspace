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
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/capacity"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/metrics"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	reasonQueueControllerDisabled = "QueueControllerDisabled"
	reasonKueueNotInstalled       = "KueueNotInstalled"
	reasonPoolNotFound            = "ResourcePoolNotFound"
	reasonResourcePoolOff         = "ResourcePoolDisabled"
	reasonNoQueuesEnabled         = "NoQueuesEnabled"
	reasonQueueProgressing        = "Progressing"

	queueStateOpen      = "Open"
	queueStateSuspended = "Suspended"
	keyStopPolicy       = "stopPolicy"

	localQueueRecreationRequeue = 500 * time.Millisecond
	catalogNotReadyRequeue      = 2 * time.Second
)

var errHardwareCatalogNotReady = errors.New("hardware catalog ConfigMap is not ready yet")

// reconcileQueueStage projects (or cleans up when spec.compute is nil) the three-tier
// Kueue queues (reserved, ondemand, spot) directly for a Workspace.
// Returns (ready, requeueAfter, err).
func (r *WorkspaceReconciler) reconcileQueueStage(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string, effectiveSuspend bool,
) (bool, time.Duration, error) {
	if ws.Spec.Compute == nil {
		if !r.QueueDisabled && r.Kueue {
			if err := r.cleanupQueueStage(ctx, ns); err != nil {
				return false, 0, err
			}
		}
		ws.Status.ClusterQueue = ""
		ws.Status.LocalQueue = ""
		ws.Status.Queues = nil
		ws.Status.AllocatedGPUs = nil
		metrics.DeleteNamespaceQueue(ns)
		meta.RemoveStatusCondition(&ws.Status.Conditions, v1.ConditionQueues)
		return true, 0, nil
	}
	if r.QueueDisabled {
		setCondition(ws, v1.ConditionQueues, metav1.ConditionFalse, reasonQueueControllerDisabled,
			"queue module is disabled on this operator")
		return false, 0, nil
	}

	if !r.Kueue && !r.ResourcePoolEnabled {
		if len(ws.Spec.ResourcePools) > 0 {
			setCondition(ws, v1.ConditionQueues, metav1.ConditionFalse, reasonResourcePoolOff,
				"spec.resourcePools requires the resource pool controller to be enabled")
			return false, 0, nil
		}
		ws.Status.ClusterQueue = ""
		ws.Status.LocalQueue = ""
		ws.Status.Queues = nil
		ws.Status.AllocatedGPUs = nil
		setCondition(ws, v1.ConditionQueues, metav1.ConditionTrue, reasonDisabled,
			"kueue and resource pool controllers are disabled")
		return true, 0, nil
	}

	capRes, pools, hasPoolFn, gpuResources, extraResources, err := r.loadQueueHardwareContext(ctx, cfg)
	if err != nil {
		if errors.Is(err, errHardwareCatalogNotReady) {
			setCondition(ws, v1.ConditionQueues, metav1.ConditionFalse, reasonQueueProgressing,
				"waiting for global hardware catalog ConfigMap to sync")
			return false, catalogNotReadyRequeue, nil
		}
		return false, 0, err
	}

	var missing string
	if hasPoolFn != nil {
		for _, poolName := range ws.Spec.ResourcePools {
			if !hasPoolFn(poolName) {
				missing = poolName
				break
			}
		}
	} else {
		missing = firstMissingPool(ws.Spec.ResourcePools, pools)
	}
	if missing != "" {
		setCondition(ws, v1.ConditionQueues, metav1.ConditionFalse, reasonPoolNotFound,
			fmt.Sprintf("resource pool %s does not exist", missing))
		return false, 0, nil
	}

	desired, err := capacity.BuildWorkspaceQueues(ws, &capRes, pools, cfg.Compute)
	if err != nil {
		if errors.Is(err, capacity.ErrNoQueuesEnabled) {
			setCondition(ws, v1.ConditionQueues, metav1.ConditionFalse, reasonNoQueuesEnabled, err.Error())
			return false, 0, nil
		}
		return false, 0, err
	}

	defLQ := capacity.EffectiveDefaultQueue(ws, desired, cfg.Compute)
	defCQ := naming.QueueClusterQueue(ns, defLQ)
	for i := range desired {
		if desired[i].Name == defLQ {
			defCQ = laneClusterQueueName(ns, &desired[i])
			break
		}
	}
	ws.Status.LocalQueue = defLQ
	ws.Status.ClusterQueue = defCQ

	if !r.Kueue {
		recordLogicalQueues(ws, ns, desired, effectiveSuspend)
		setCondition(ws, v1.ConditionQueues, metav1.ConditionTrue, reasonKueueNotInstalled,
			"kueue API not installed; logical queues recorded in status only")
		return true, 0, nil
	}

	progressing, err := r.projectKueueQueues(ctx, ws, cfg, ns, desired, effectiveSuspend, gpuResources, extraResources)
	if err != nil {
		return false, 0, err
	}
	if progressing {
		setCondition(ws, v1.ConditionQueues, metav1.ConditionFalse, reasonQueueProgressing,
			"waiting for LocalQueue recreation after clusterQueue transition")
		return false, localQueueRecreationRequeue, nil
	}
	setCondition(ws, v1.ConditionQueues, metav1.ConditionTrue, reasonApplied,
		fmt.Sprintf("projected %d Kueue queue(s)", len(ws.Status.Queues)))
	return true, 0, nil
}

func laneClusterQueueName(ns string, dq *capacity.WorkspaceQueueLane) string {
	if dq.SharedClusterQueue {
		return naming.SharedClusterQueue(dq.Cohort, dq.Name)
	}
	return naming.QueueClusterQueue(ns, dq.Name)
}

func recordLogicalQueues(ws *v1.Workspace, ns string, desired []capacity.WorkspaceQueueLane, effectiveSuspend bool) {
	statuses := make([]v1.QueueStatus, 0, len(desired))
	state := queueStateOpen
	if effectiveSuspend {
		state = queueStateSuspended
	}
	for i := range desired {
		dq := &desired[i]
		statuses = append(statuses, v1.QueueStatus{
			Name:         dq.Name,
			QueueClass:   dq.QueueClass,
			ClusterQueue: laneClusterQueueName(ns, dq),
			State:        state,
		})
	}
	slices.SortFunc(statuses, func(a, b v1.QueueStatus) int { return cmp.Compare(a.Name, b.Name) })
	ws.Status.Queues = statuses
	ws.Status.AllocatedGPUs = nil
}

func (r *WorkspaceReconciler) projectKueueQueues(
	ctx context.Context,
	ws *v1.Workspace,
	cfg *platform.Config,
	ns string,
	desired []capacity.WorkspaceQueueLane,
	effectiveSuspend bool,
	gpuResources, extraResources []string,
) (bool, error) {
	var ownerRefs []any
	if ws.UID != "" {
		ownerRefs = []any{workspaceOwnerRefMap(ws)}
	}
	shardLabel := ShardLabelValue(ws.Name, r.ShardCount)
	wantCQs := make(map[string]bool, len(desired))
	wantLQs := make(map[string]bool, len(desired))
	liveQueues := make([]v1.QueueStatus, 0, len(desired))
	nonSpotUsage := map[string]int32{}
	allocByFamilyQueue := map[metrics.QueueAllocKey]int32{}
	progressing := false

	for i := range desired {
		dq := &desired[i]
		useShared := dq.SharedClusterQueue
		cqName := laneClusterQueueName(ns, dq)
		if !useShared {
			// Global cohort-shared ClusterQueues (shared-<cohort>-*) are exclusively
			// reconciled by Shard 0 CohortProjectionReconciler (B3) to prevent cross-shard
			// SSA overwrite storms. WorkspaceReconciler only manages per-workspace CQs.
			cq := kueue.ClusterQueue(kueue.ClusterQueueOptions{
				Namespace:                  ns,
				QueueName:                  dq.Name,
				Cohort:                     dq.Cohort,
				QueueClass:                 dq.QueueClass,
				ShardLabel:                 shardLabel,
				QueueingStrategy:           dq.QueueingStrategy,
				Flavors:                    dq.Flavors,
				Suspend:                    effectiveSuspend,
				StopPolicy:                 dq.StopPolicy,
				FairSharingWeight:          dq.FairSharingWeight,
				WithinClusterQueue:         dq.WithinClusterQueue,
				ReclaimWithinCohort:        dq.ReclaimWithinCohort,
				BorrowWithinCohortPolicy:   dq.BorrowWithinCohortPolicy,
				BorrowMaxPriorityThreshold: dq.BorrowMaxPriorityThreshold,
				ExtraResources:             extraResources,
				GPUResources:               gpuResources,
				OwnerReferences:            ownerRefs,
			})
			if _, err := applyIfChanged(ctx, r.Client, cq); err != nil {
				return false, fmt.Errorf("apply ClusterQueue %s: %w", cqName, err)
			}
			wantCQs[cqName] = true
		}

		lq := kueue.LocalQueueWithOptions(kueue.LocalQueueOptions{
			Namespace:       ns,
			Name:            dq.Name,
			ClusterQueue:    cqName,
			ShardLabel:      shardLabel,
			Suspend:         effectiveSuspend,
			StopPolicy:      dq.StopPolicy,
			OwnerReferences: ownerRefs,
		})
		lqRequeue, err := applyLocalQueue(ctx, r.Client, lq)
		if err != nil {
			return false, fmt.Errorf("apply LocalQueue %s/%s: %w", ns, dq.Name, err)
		}
		if lqRequeue {
			progressing = true
		}
		wantLQs[dq.Name] = true
		stopPolicy, _, _ := unstructured.NestedString(lq.Object, naming.KeySpec, keyStopPolicy)

		r.accumulateQueueLaneUsage(ctx, cfg, ns, dq.Name, dq.QueueClass, cqName, useShared, allocByFamilyQueue, nonSpotUsage)

		state := queueStateOpen
		if stopPolicy != "" && stopPolicy != stopPolicyNone {
			state = queueStateSuspended
		}
		liveQueues = append(liveQueues, v1.QueueStatus{
			Name:         dq.Name,
			QueueClass:   dq.QueueClass,
			ClusterQueue: cqName,
			State:        state,
		})
	}

	if err := r.pruneStaleWorkspaceQueues(ctx, ns, wantCQs, wantLQs); err != nil {
		return false, err
	}

	slices.SortFunc(liveQueues, func(a, b v1.QueueStatus) int { return cmp.Compare(a.Name, b.Name) })
	ws.Status.Queues = liveQueues
	if len(nonSpotUsage) > 0 {
		ws.Status.AllocatedGPUs = nonSpotUsage
	} else {
		ws.Status.AllocatedGPUs = nil
	}

	metrics.ObserveNamespaceQueue(ns, !progressing, effectiveSuspend, allocByFamilyQueue)
	return progressing, nil
}

func (r *WorkspaceReconciler) accumulateQueueLaneUsage(
	ctx context.Context,
	cfg *platform.Config,
	ns, queueName, queueClass, cqName string,
	useShared bool,
	allocByFamilyQueue map[metrics.QueueAllocKey]int32,
	nonSpotUsage map[string]int32,
) {
	var extraGPUs []string
	if cfg != nil {
		extraGPUs = cfg.GPU.ResourceNames
	}
	var usage map[string]int32
	if !useShared {
		var liveCQ unstructured.Unstructured
		liveCQ.SetGroupVersionKind(kueue.ClusterQueueGVK)
		if err := r.Get(ctx, client.ObjectKey{Name: cqName}, &liveCQ); err == nil {
			usage = kueue.ExtractClusterQueueFlavorUsageWithGPU(&liveCQ, extraGPUs...)
		}
	} else {
		// For shared ClusterQueues, read per-namespace usage from LocalQueue.status.flavorsUsage/flavorsReservation.
		var liveLQ unstructured.Unstructured
		liveLQ.SetGroupVersionKind(kueue.LocalQueueGVK)
		if err := r.Get(ctx, client.ObjectKey{Namespace: ns, Name: queueName}, &liveLQ); err == nil {
			usage = kueue.ExtractClusterQueueFlavorUsageWithGPU(&liveLQ, extraGPUs...)
		}
	}
	for fam, count := range allocatedGPUsFromUsage(usage) {
		allocByFamilyQueue[metrics.QueueAllocKey{
			Family:     fam,
			QueueClass: queueClass,
		}] += count
		if queueClass != naming.QueueClassSpot {
			nonSpotUsage[fam] += count
		}
	}
}

// refreshWorkspaceQueueUsage executes the P2 fast path: reads only live
// LocalQueue/ClusterQueue status usage for the already-projected queues without
// rebuilding specs or touching any other workspace stages.
func (r *WorkspaceReconciler) refreshWorkspaceQueueUsage(
	ctx context.Context,
	ws *v1.Workspace,
	cfg *platform.Config,
	ns string,
	effectiveSuspend bool,
) {
	if len(ws.Status.Queues) == 0 {
		return
	}
	nonSpotUsage := map[string]int32{}
	allocByFamilyQueue := map[metrics.QueueAllocKey]int32{}
	for i := range ws.Status.Queues {
		q := &ws.Status.Queues[i]
		useShared := q.ClusterQueue != naming.QueueClusterQueue(ns, q.Name)
		r.accumulateQueueLaneUsage(ctx, cfg, ns, q.Name, q.QueueClass, q.ClusterQueue, useShared, allocByFamilyQueue, nonSpotUsage)
	}
	if len(nonSpotUsage) > 0 {
		ws.Status.AllocatedGPUs = nonSpotUsage
	} else {
		ws.Status.AllocatedGPUs = nil
	}
	metrics.ObserveNamespaceQueue(ns, true, effectiveSuspend, allocByFamilyQueue)
}

// applyLocalQueue creates or updates a LocalQueue, recreating it when spec.clusterQueue
// changes because Kueue v1beta2 marks LocalQueue.spec.clusterQueue immutable.
// When asynchronous deletion is still waiting on Kueue's resource-in-use finalizer,
// returns (requeue=true, err=nil) so the caller reports Progressing instead of Failed (B8).
func applyLocalQueue(ctx context.Context, c client.Client, desired *unstructured.Unstructured) (bool, error) {
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(kueue.LocalQueueGVK)
	err := c.Get(ctx, client.ObjectKey{Namespace: desired.GetNamespace(), Name: desired.GetName()}, existing)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return false, err
		}
		if createErr := c.Create(ctx, desired); createErr != nil {
			if apierrors.IsAlreadyExists(createErr) {
				return true, nil
			}
			return false, createErr
		}
		return false, nil
	}
	oldCQ, _, _ := unstructured.NestedString(existing.Object, naming.KeySpec, "clusterQueue")
	newCQ, _, _ := unstructured.NestedString(desired.Object, naming.KeySpec, "clusterQueue")
	if oldCQ != newCQ {
		if !existing.GetDeletionTimestamp().IsZero() {
			return true, nil
		}
		if err := c.Delete(ctx, existing); err != nil && !apierrors.IsNotFound(err) {
			return false, err
		}
		if createErr := c.Create(ctx, desired); createErr != nil {
			if apierrors.IsAlreadyExists(createErr) {
				return true, nil
			}
			return false, createErr
		}
		return false, nil
	}
	_, err = applyIfChanged(ctx, c, desired)
	return false, err
}

func (r *WorkspaceReconciler) loadQueueHardwareContext(
	ctx context.Context, cfg *platform.Config,
) (capacity.ClusterCapacityResult, []v1.ResourcePool, func(string) bool, []string, []string, error) {
	if snap := r.Catalog.Load(); snap != nil {
		return snap.CapacityResult, snap.Pools, snap.HasPool, snap.GPUResources, snap.RDMAResources, nil
	}
	// BUG-11: On sharded/split workers (ShardCount > 1 or Catalog explicitly wired),
	// never fall back to r.List(&nodes) on the cached client — that would lazily start
	// an unstripped cluster-wide Node informer on every shard (RES-01).
	if r.ShardCount > 1 || r.Catalog != nil {
		return capacity.ClusterCapacityResult{}, nil, nil, nil, nil, errHardwareCatalogNotReady
	}
	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes); err != nil {
		return capacity.ClusterCapacityResult{}, nil, nil, nil, nil, fmt.Errorf("list nodes: %w", err)
	}
	var pools v1.ResourcePoolList
	if err := r.List(ctx, &pools); err != nil {
		return capacity.ClusterCapacityResult{}, nil, nil, nil, nil, fmt.Errorf("list resourcepools: %w", err)
	}
	opts := capacity.ClusterCapacityOptions{
		DefaultHotSpareNodes: cfg.Compute.DefaultHotSpareNodes,
		ComputeConfig:        cfg.Compute,
		ResourcePoolConfig:   cfg.ResourcePool,
		GPUResources:         cfg.GPU.ResourceNames,
	}
	capRes := capacity.ComputeClusterCapacity(opts, nodes.Items, pools.Items, nil)
	gpuRes := instancetype.ClusterGPUResourceNames(nodes.Items, cfg.GPU.ResourceNames)
	extraRes := instancetype.ClusterRDMAResourceNames(nodes.Items, cfg.InstanceTypes.RDMA)
	return capRes, pools.Items, nil, gpuRes, extraRes, nil
}

func (r *WorkspaceReconciler) pruneStaleWorkspaceQueues(
	ctx context.Context, ns string, wantCQs, wantLQs map[string]bool,
) error {
	lqList := &unstructured.UnstructuredList{}
	lqList.SetGroupVersionKind(kueue.GroupVersion.WithKind("LocalQueueList"))
	if err := r.List(ctx, lqList, client.InNamespace(ns), client.MatchingLabels{
		naming.LabelManagedBy: naming.ManagedBy,
	}); err != nil && !meta.IsNoMatchError(err) && !apierrors.IsNotFound(err) {
		return fmt.Errorf("list LocalQueues in %s: %w", ns, err)
	}
	for i := range lqList.Items {
		lq := &lqList.Items[i]
		if wantLQs[lq.GetName()] || !lq.GetDeletionTimestamp().IsZero() {
			continue
		}
		if err := r.Delete(ctx, lq); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete stale LocalQueue %s/%s: %w", ns, lq.GetName(), err)
		}
	}

	cqList := &unstructured.UnstructuredList{}
	cqList.SetGroupVersionKind(kueue.GroupVersion.WithKind("ClusterQueueList"))
	if err := r.List(ctx, cqList, client.MatchingFields{IndexQueueNamespace: ns}); err != nil {
		if isMissingIndexError(err) {
			if lErr := r.List(ctx, cqList, client.MatchingLabels{
				naming.LabelManagedBy:      naming.ManagedBy,
				naming.LabelQueueNamespace: ns,
			}); lErr != nil && !meta.IsNoMatchError(lErr) {
				return fmt.Errorf("list ClusterQueues for %s: %w", ns, lErr)
			}
		} else if !meta.IsNoMatchError(err) {
			return fmt.Errorf("list ClusterQueues for %s: %w", ns, err)
		}
	}
	for i := range cqList.Items {
		cq := &cqList.Items[i]
		if cq.GetLabels()[naming.LabelManagedBy] != naming.ManagedBy {
			continue
		}
		if wantCQs[cq.GetName()] || !cq.GetDeletionTimestamp().IsZero() {
			continue
		}
		if err := r.Delete(ctx, cq); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete stale ClusterQueue %s: %w", cq.GetName(), err)
		}
	}
	return nil
}

func (r *WorkspaceReconciler) cleanupQueueStage(ctx context.Context, ns string) error {
	if err := r.pruneStaleWorkspaceQueues(ctx, ns, nil, nil); err != nil {
		return err
	}
	metrics.DeleteNamespaceQueue(ns)
	return nil
}

func firstMissingPool(requested []string, pools []v1.ResourcePool) string {
	for _, want := range requested {
		found := false
		for i := range pools {
			if pools[i].Name == want && pools[i].DeletionTimestamp.IsZero() {
				found = true
				break
			}
		}
		if !found {
			return want
		}
	}
	return ""
}

func allocatedGPUsFromUsage(usage map[string]int32) map[string]int32 {
	if len(usage) == 0 {
		return nil
	}
	out := make(map[string]int32, len(usage))
	for flavor, count := range usage {
		if count <= 0 {
			continue
		}
		fam, ok := capacity.FlavorFamilyKey(flavor)
		if !ok || fam == naming.GPUModelCPU {
			continue
		}
		out[fam] += count
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func workspaceOwnerRefMap(ws *v1.Workspace) map[string]any {
	return map[string]any{
		"apiVersion":         v1.GroupVersion.String(),
		"kind":               naming.OwnerKindWorkspace,
		"name":               ws.Name,
		"uid":                string(ws.UID),
		"controller":         true,
		"blockOwnerDeletion": true,
	}
}
