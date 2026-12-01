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
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/capacity"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
	"github.com/scclabs/workspace/pkg/resourcepool"
)

const (
	queueStateOpen      = "Open"
	queueStateSuspended = "Suspended"
	keyStopPolicy       = "stopPolicy"
)

type poolAccessError struct {
	reason string
	msg    string
}

func (e *poolAccessError) Error() string { return e.msg }

type queueReconcileResult struct {
	defaultCQ          string
	defaultLQ          string
	queues             []v1.QueueStatus
	allocatedGPUs      map[string]int32
	guaranteedByFamily map[string]int32
	kueueApplied       bool
	kueueMsg           string
}

func validateWorkspacePools(ws *v1.Workspace, pools []v1.ResourcePool) error {
	if len(ws.Spec.ResourcePools) == 0 {
		return nil
	}
	byName := make(map[string]bool, len(pools))
	for i := range pools {
		byName[pools[i].Name] = true
	}
	for _, poolName := range ws.Spec.ResourcePools {
		if !byName[poolName] {
			return &poolAccessError{
				reason: "PoolNotFound",
				msg:    fmt.Sprintf("resource pool %s does not exist", poolName),
			}
		}
	}
	return nil
}

func (r *WorkspaceReconciler) reconcileQueues(
	ctx context.Context,
	ws *v1.Workspace,
	cfg *platform.Config,
	ns string,
) (queueReconcileResult, error) {
	res := queueReconcileResult{
		defaultCQ:          naming.QueueClusterQueue(ns, naming.OndemandQueueName),
		defaultLQ:          naming.OndemandQueueName,
		guaranteedByFamily: map[string]int32{},
	}
	if ws.Spec.Compute != nil {
		for _, cq := range ws.Spec.Compute.Guarantees {
			fam := naming.HardwareFamilyKey(cq.GPUModel, cq.RDMA)
			res.guaranteedByFamily[fam] += cq.GuaranteedGPUs
		}
	}

	var (
		nodes      corev1.NodeList
		pools      v1.ResourcePoolList
		workspaces v1.WorkspaceList
	)
	if err := r.List(ctx, &nodes); err != nil {
		return res, fmt.Errorf("list nodes: %w", err)
	}
	if err := r.List(ctx, &pools); err != nil && !meta.IsNoMatchError(err) && !runtime.IsNotRegisteredError(err) {
		return res, fmt.Errorf("list resourcepools: %w", err)
	}
	if err := r.List(ctx, &workspaces); err != nil && !meta.IsNoMatchError(err) && !runtime.IsNotRegisteredError(err) {
		return res, fmt.Errorf("list workspaces: %w", err)
	}

	if err := validateWorkspacePools(ws, pools.Items); err != nil {
		return res, err
	}

	capRes := capacity.ComputeClusterCapacity(
		capacity.ClusterCapacityOptions{DefaultHotSpareNodes: cfg.DefaultHotSpareNodes},
		nodes.Items,
		pools.Items,
		workspaces.Items,
	)
	desired := capacity.BuildWorkspaceQueues(ws, &capRes, pools.Items)

	kv, ok := r.resolveKueue()
	if !ok {
		statuses := make([]v1.QueueStatus, 0, len(desired))
		state := queueStateOpen
		if ws.Spec.Suspend {
			state = queueStateSuspended
		}
		for i := range desired {
			dq := &desired[i]
			statuses = append(statuses, v1.QueueStatus{
				Name:         dq.Name,
				QueueClass:   dq.QueueClass,
				ClusterQueue: naming.QueueClusterQueue(ns, dq.Name),
				State:        state,
			})
		}
		slices.SortFunc(statuses, func(a, b v1.QueueStatus) int { return cmp.Compare(a.Name, b.Name) })
		res.queues = statuses
		res.kueueApplied = false
		res.kueueMsg = "kueue API not installed; logical queues recorded in status only"
		return res, nil
	}

	var ownerRefs []any
	if ws.UID != "" {
		ownerRefs = []any{ownerRef(ws)}
	}
	wantCQs := make(map[string]bool, len(desired))
	wantLQs := make(map[string]bool, len(desired))
	liveQueues := make([]v1.QueueStatus, 0, len(desired))

	for i := range desired {
		dq := &desired[i]
		cqName := naming.QueueClusterQueue(ns, dq.Name)
		cq := kf.ClusterQueue(kv.ClusterQueue, kf.ClusterQueueOptions{
			Workspace:                  ws.Name,
			Namespace:                  ns,
			QueueName:                  dq.Name,
			Cohort:                     dq.Cohort,
			QueueClass:                 dq.QueueClass,
			Flavors:                    dq.Flavors,
			Suspend:                    ws.Spec.Suspend,
			WithinClusterQueue:         dq.WithinClusterQueue,
			ReclaimWithinCohort:        dq.ReclaimWithinCohort,
			BorrowWithinCohortPolicy:   dq.BorrowWithinCohortPolicy,
			BorrowMaxPriorityThreshold: dq.BorrowMaxPriorityThreshold,
			FlavorFungibility:          dq.FlavorFungibility,
			AdmissionChecks:            dq.AdmissionChecks,
			OwnerReferences:            ownerRefs,
		})
		if err := apply(ctx, r.Client, cq); err != nil {
			return res, fmt.Errorf("apply ClusterQueue %s: %w", cqName, err)
		}
		wantCQs[cqName] = true

		lq := kf.LocalQueue(kv.LocalQueue, ws.Name, ns, dq.Name, ownerRefs)
		if err := apply(ctx, r.Client, lq); err != nil {
			return res, fmt.Errorf("apply LocalQueue %s/%s: %w", ns, dq.Name, err)
		}
		wantLQs[dq.Name] = true

		var liveCQ unstructured.Unstructured
		liveCQ.SetGroupVersionKind(kv.ClusterQueue)
		var runningJobs, pendingJobs, admittedGPU int32
		var byFlavor map[string]int32
		stopPolicy, _, _ := unstructured.NestedString(cq.Object, naming.KeySpec, keyStopPolicy)
		if err := r.Get(ctx, client.ObjectKey{Name: cqName}, &liveCQ); err == nil {
			runningJobs, pendingJobs, admittedGPU = kf.ExtractClusterQueueStatus(&liveCQ)
			byFlavor = kf.ExtractClusterQueueFlavorUsage(&liveCQ)
			if sp, found, _ := unstructured.NestedString(liveCQ.Object, naming.KeySpec, keyStopPolicy); found {
				stopPolicy = sp
			}
		}

		liveQueues = append(liveQueues, v1.QueueStatus{
			Name:             dq.Name,
			QueueClass:       dq.QueueClass,
			ClusterQueue:     cqName,
			State:            kf.QueueStateWithStopPolicy(stopPolicy, admittedGPU, pendingJobs),
			RunningJobs:      runningJobs,
			PendingJobs:      pendingJobs,
			AdmittedGPU:      admittedGPU,
			AdmittedByFlavor: byFlavor,
		})
	}

	if err := r.pruneStaleQueues(ctx, kv, ws, ns, wantLQs, wantCQs); err != nil {
		return res, err
	}

	slices.SortFunc(liveQueues, func(a, b v1.QueueStatus) int { return cmp.Compare(a.Name, b.Name) })
	allocatedGPUs, err := r.computeWorkspaceAllocatedGPUs(ctx, ws, ns, liveQueues, pools.Items)
	if err != nil {
		return res, err
	}

	res.queues = liveQueues
	res.allocatedGPUs = allocatedGPUs
	res.kueueApplied = true
	res.kueueMsg = fmt.Sprintf("projected %d Kueue queue(s)", len(liveQueues))
	return res, nil
}

func (r *WorkspaceReconciler) computeWorkspaceAllocatedGPUs(
	ctx context.Context,
	ws *v1.Workspace,
	ns string,
	queues []v1.QueueStatus,
	pools []v1.ResourcePool,
) (map[string]int32, error) {
	byFam := map[string]int32{}
	for _, q := range queues {
		if q.Name != naming.OndemandQueueName {
			continue
		}
		for flavorName, count := range q.AdmittedByFlavor {
			if count <= 0 {
				continue
			}
			if fam, ok := capacity.FlavorFamilyKey(flavorName); ok {
				byFam[fam] += count
			}
		}
	}

	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(ns)); err != nil {
		return nil, fmt.Errorf("list pods in %s: %w", ns, err)
	}
	podByFam := map[string]int32{}
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		if resourcepool.IsReclaimableSpotPod(p) {
			continue
		}
		gpuReq, _, _ := instancetype.PodEffectiveRequests(p)
		if gpuReq <= 0 {
			continue
		}
		fam := podHardwareFamily(ws, p, pools)
		podByFam[fam] += gpuReq
	}
	for fam, count := range podByFam {
		if count > byFam[fam] {
			byFam[fam] = count
		}
	}
	if len(byFam) == 0 {
		return nil, nil
	}
	return byFam, nil
}

func podHardwareFamily(ws *v1.Workspace, p *corev1.Pod, pools []v1.ResourcePool) string {
	if model := strings.TrimSpace(p.Spec.NodeSelector[naming.LabelGPUModel]); model != "" {
		rdma := p.Spec.NodeSelector[naming.LabelNetworkRDMA] == valueTrue
		return naming.HardwareFamilyKey(model, rdma)
	}
	if poolName := strings.TrimSpace(p.Labels[naming.LabelPool]); poolName != "" {
		for i := range pools {
			if pools[i].Name == poolName && strings.TrimSpace(pools[i].Spec.GPUModel) != "" {
				return naming.HardwareFamilyKey(pools[i].Spec.GPUModel, pools[i].Spec.RDMA)
			}
		}
	}
	if ws != nil && ws.Spec.Compute != nil && len(ws.Spec.Compute.Guarantees) == 1 {
		q := ws.Spec.Compute.Guarantees[0]
		if !slices.Contains([]string{"", naming.GPUModelCPU}, strings.ToLower(strings.TrimSpace(q.GPUModel))) {
			return naming.HardwareFamilyKey(q.GPUModel, q.RDMA)
		}
	}
	return "generic"
}

func (r *WorkspaceReconciler) pruneStaleQueues(
	ctx context.Context,
	kv kf.KueueVersions,
	ws *v1.Workspace,
	ns string,
	wantLQs, wantCQs map[string]bool,
) error {
	sel := client.MatchingLabels{naming.LabelWorkspace: ws.Name}
	lqs := &unstructured.UnstructuredList{}
	lqs.SetGroupVersionKind(kv.LocalQueue.GroupVersion().WithKind("LocalQueueList"))
	if err := r.List(ctx, lqs, client.InNamespace(ns), sel); err != nil && !meta.IsNoMatchError(err) {
		return err
	}
	for i := range lqs.Items {
		if !wantLQs[lqs.Items[i].GetName()] {
			if err := r.Delete(ctx, &lqs.Items[i]); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}

	cqs := &unstructured.UnstructuredList{}
	cqs.SetGroupVersionKind(kv.ClusterQueue.GroupVersion().WithKind("ClusterQueueList"))
	if err := r.List(ctx, cqs, sel); err != nil && !meta.IsNoMatchError(err) {
		return err
	}
	for i := range cqs.Items {
		if !wantCQs[cqs.Items[i].GetName()] {
			if err := r.Delete(ctx, &cqs.Items[i]); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}
	return nil
}

func (r *WorkspaceReconciler) deleteAllWorkspaceClusterQueues(
	ctx context.Context,
	ws *v1.Workspace,
) error {
	kv, ok := r.resolveKueue()
	if !ok {
		kv = kf.KueueVersions{ClusterQueue: kf.ClusterQueueGVK}
	}
	cqs := &unstructured.UnstructuredList{}
	cqs.SetGroupVersionKind(kv.ClusterQueue.GroupVersion().WithKind("ClusterQueueList"))
	if err := r.List(ctx, cqs, client.MatchingLabels{naming.LabelWorkspace: ws.Name}); err != nil {
		if meta.IsNoMatchError(err) {
			return nil
		}
		return err
	}
	for i := range cqs.Items {
		if err := r.Delete(ctx, &cqs.Items[i]); err != nil && !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
			return err
		}
	}
	return nil
}

func toAny(m map[string]string) map[string]any {
	return maps.Clone(toAnyMap(m))
}

func toAnyMap(m map[string]string) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
