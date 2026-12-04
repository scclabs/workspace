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
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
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
	kueueReason        string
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

func effectiveDefaultQueue(ws *v1.Workspace, desired []capacity.WorkspaceQueueSpec) string {
	if ws != nil && ws.Spec.Compute != nil && ws.Spec.Compute.DefaultQueue != "" {
		want := ws.Spec.Compute.DefaultQueue
		for i := range desired {
			if desired[i].Name == want {
				return want
			}
		}
	}
	return naming.OndemandQueueName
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

	if !r.Kueue && !r.ResourcePoolEnabled {
		if len(ws.Spec.ResourcePools) > 0 {
			return res, &poolAccessError{
				reason: "ResourcePoolDisabled",
				msg:    "spec.resourcePools requires the resource pool controller to be enabled",
			}
		}
		res.defaultCQ = ""
		res.defaultLQ = ""
		res.kueueApplied = false
		res.kueueReason = "Disabled"
		res.kueueMsg = "kueue and resource pool controllers are disabled"
		return res, nil
	}

	var (
		nodes corev1.NodeList
		pools v1.ResourcePoolList
	)
	if err := r.List(ctx, &nodes); err != nil {
		return res, fmt.Errorf("list nodes: %w", err)
	}
	if err := r.List(ctx, &pools); err != nil && (r.ResourcePoolEnabled || !meta.IsNoMatchError(err)) {
		return res, fmt.Errorf("list resourcepools: %w", err)
	}

	if err := validateWorkspacePools(ws, pools.Items); err != nil {
		return res, err
	}

	// Queue derivation only needs to know which flavors exist, which depends on
	// nodes and pools. Other workspaces' guarantees only change cohort headroom,
	// which CohortProjection owns, so they are not listed here.
	capRes := capacity.ComputeClusterCapacity(
		capacity.ClusterCapacityOptions{DefaultHotSpareNodes: cfg.DefaultHotSpareNodes}, nodes.Items, pools.Items, nil,
	)
	desired := capacity.BuildWorkspaceQueues(ws, &capRes, pools.Items)
	res.defaultLQ = effectiveDefaultQueue(ws, desired)
	res.defaultCQ = naming.QueueClusterQueue(ns, res.defaultLQ)

	if !r.Kueue {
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
		res.kueueReason = "KueueNotInstalled"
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
	var onDemandUsage map[string]int32

	extraResources := instancetype.ClusterRDMAResourceNames(nodes.Items, cfg.InstanceTypes.RDMA)

	for i := range desired {
		dq := &desired[i]
		cqName := naming.QueueClusterQueue(ns, dq.Name)
		cq := kf.ClusterQueue(kf.ClusterQueueOptions{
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
			ExtraResources:             extraResources,
			OwnerReferences:            ownerRefs,
		})
		if err := apply(ctx, r.Client, cq); err != nil {
			return res, fmt.Errorf("apply ClusterQueue %s: %w", cqName, err)
		}
		wantCQs[cqName] = true

		lq := kf.LocalQueue(ws.Name, ns, dq.Name, ownerRefs)
		if err := apply(ctx, r.Client, lq); err != nil {
			return res, fmt.Errorf("apply LocalQueue %s/%s: %w", ns, dq.Name, err)
		}
		wantLQs[dq.Name] = true

		var liveCQ unstructured.Unstructured
		liveCQ.SetGroupVersionKind(kf.ClusterQueueGVK)
		stopPolicy, _, _ := unstructured.NestedString(cq.Object, naming.KeySpec, keyStopPolicy)
		if err := r.Get(ctx, client.ObjectKey{Name: cqName}, &liveCQ); err == nil {
			if sp, found, _ := unstructured.NestedString(liveCQ.Object, naming.KeySpec, keyStopPolicy); found {
				stopPolicy = sp
			}
			if dq.Name == naming.OndemandQueueName {
				onDemandUsage = kf.ExtractClusterQueueFlavorUsage(&liveCQ)
			}
		}

		liveQueues = append(liveQueues, v1.QueueStatus{
			Name:         dq.Name,
			QueueClass:   dq.QueueClass,
			ClusterQueue: cqName,
			State:        kf.QueueState(stopPolicy),
		})
	}

	if err := r.pruneStaleQueues(ctx, ws, ns, wantLQs, wantCQs); err != nil {
		return res, err
	}

	slices.SortFunc(liveQueues, func(a, b v1.QueueStatus) int { return cmp.Compare(a.Name, b.Name) })
	allocatedGPUs, err := r.computeWorkspaceAllocatedGPUs(ctx, ws, ns, onDemandUsage, pools.Items)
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
	onDemandUsage map[string]int32,
	pools []v1.ResourcePool,
) (map[string]int32, error) {
	byFam := map[string]int32{}
	for flavorName, count := range onDemandUsage {
		if count <= 0 {
			continue
		}
		if fam, ok := capacity.FlavorFamilyKey(flavorName); ok {
			byFam[fam] += count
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
	ws *v1.Workspace,
	ns string,
	wantLQs, wantCQs map[string]bool,
) error {
	sel := client.MatchingLabels{naming.LabelWorkspace: ws.Name}
	lqs := &unstructured.UnstructuredList{}
	lqs.SetGroupVersionKind(kf.KueueGroupVersion.WithKind("LocalQueueList"))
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
	cqs.SetGroupVersionKind(kf.KueueGroupVersion.WithKind("ClusterQueueList"))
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
	if !r.Kueue {
		return nil
	}
	cqs := &unstructured.UnstructuredList{}
	cqs.SetGroupVersionKind(kf.KueueGroupVersion.WithKind("ClusterQueueList"))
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
