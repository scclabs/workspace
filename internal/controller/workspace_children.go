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
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func (r *WorkspaceReconciler) prepareNamespacedChildAnnotations(
	ctx context.Context,
	ws *v1.Workspace,
	ns, name string,
	adopted bool,
	kind string,
	probe client.Object,
) (map[string]string, error) {
	err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, probe)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	ctrlRef := metav1.GetControllerOf(probe)
	if ctrlRef != nil && (ctrlRef.Kind != naming.OwnerKindWorkspace || ctrlRef.Name != ws.Name) {
		return nil, &childConflictError{
			msg: fmt.Sprintf("%s %s/%s is already controlled by %s/%s", kind, ns, name, ctrlRef.Kind, ctrlRef.Name),
		}
	}
	if ctrlRef == nil {
		if !adopted {
			return nil, &childConflictError{
				msg: fmt.Sprintf("standalone %s %s/%s already exists; set adoptExistingNamespace=true or delete it first", kind, ns, name),
			}
		}
		return map[string]string{naming.AnnotationPreExistingChild: valueTrue}, nil
	}
	if probe.GetAnnotations()[naming.AnnotationPreExistingChild] == valueTrue {
		return map[string]string{naming.AnnotationPreExistingChild: valueTrue}, nil
	}
	return nil, nil
}

func workspaceNamespacedChildObjectMeta(ws *v1.Workspace, ns, name string, anns map[string]string) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:            name,
		Namespace:       ns,
		Labels:          workspaceLabels(ws),
		Annotations:     anns,
		OwnerReferences: []metav1.OwnerReference{workspaceOwnerRef(ws)},
	}
}

func isWorkspaceBudgetSuspended(ws *v1.Workspace) bool {
	if ws == nil || ws.Spec.Billing == nil || ws.Spec.Billing.Budget == nil || ws.Status.Billing == nil {
		return false
	}
	if ws.Status.Billing.BudgetState != budgetStateExceeded {
		return false
	}
	action := ws.Spec.Billing.Budget.ExceededAction
	return action == v1.BudgetExceededSuspendHold || action == v1.BudgetExceededSuspendHoldAndDrain
}

func (r *WorkspaceReconciler) prepareChildAnnotations(
	ctx context.Context,
	ws *v1.Workspace,
	ns string,
	adopted bool,
	kind string,
	probe client.Object,
) (map[string]string, error) {
	err := r.Get(ctx, types.NamespacedName{Name: ns}, probe)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	ctrlRef := metav1.GetControllerOf(probe)
	if ctrlRef != nil && (ctrlRef.Kind != naming.OwnerKindWorkspace || ctrlRef.Name != ws.Name) {
		return nil, &childConflictError{
			msg: fmt.Sprintf("%s %s is already controlled by %s/%s", kind, ns, ctrlRef.Kind, ctrlRef.Name),
		}
	}
	if ctrlRef == nil {
		if !adopted {
			return nil, &childConflictError{
				msg: fmt.Sprintf("standalone %s %s already exists; set adoptExistingNamespace=true or delete it first", kind, ns),
			}
		}
		return map[string]string{naming.AnnotationPreExistingChild: valueTrue}, nil
	}
	if probe.GetAnnotations()[naming.AnnotationPreExistingChild] == valueTrue {
		return map[string]string{naming.AnnotationPreExistingChild: valueTrue}, nil
	}
	return nil, nil
}

func workspaceGuaranteedByFamily(ws *v1.Workspace) map[string]int32 {
	guaranteedByFamily := map[string]int32{}
	if ws != nil && ws.Spec.Compute != nil {
		for _, cq := range ws.Spec.Compute.Guarantees {
			fam := naming.HardwareFamilyKey(cq.GPUModel, cq.RDMA)
			guaranteedByFamily[fam] += cq.GuaranteedGPUs
		}
	}
	return guaranteedByFamily
}

// workspaceChildObjectMeta builds the shared ObjectMeta for every child CR a
// Workspace projects into its namespace, keeping labels, adoption annotations and
// the ownership reference identical across child kinds.
func workspaceChildObjectMeta(ws *v1.Workspace, ns string, anns map[string]string) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:            ns,
		Labels:          workspaceLabels(ws),
		Annotations:     anns,
		OwnerReferences: []metav1.OwnerReference{workspaceOwnerRef(ws)},
	}
}

// projectChildReady projects a modular child's Ready condition onto the
// Workspace condition condType. It reports false while the child has not
// observed the latest generation or publishes no Ready condition.
func projectChildReady(
	ws *v1.Workspace, condType, kind string, generation, observedGeneration int64, conds []metav1.Condition,
) bool {
	cond := meta.FindStatusCondition(conds, v1.ConditionReady)
	if observedGeneration != generation || cond == nil {
		setCondition(ws, condType, metav1.ConditionFalse, "Reconciling", "waiting for "+kind+" to reconcile")
		return false
	}
	setCondition(ws, condType, cond.Status, cond.Reason, cond.Message)
	return cond.Status == metav1.ConditionTrue
}

func (r *WorkspaceReconciler) metricsTenantReader() client.Reader {
	if r.metricsTenantWatched {
		return r.Client
	}
	return r.apiReader()
}

// reconcileChildStatusOnly aggregates child CR conditions, queue status, and
// observability projection directly from the local cache without re-applying
// Namespace/SA/ConfigMap/RB/child CRs or making Harbor HTTP calls.
// Returns (allReady, handled, err); handled==false requests a fallback to full reconcile.
func (r *WorkspaceReconciler) reconcileChildStatusOnly(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string,
) (bool, bool, error) {
	liveQuota := &v1.NamespaceQuota{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, liveQuota); err != nil {
		if apierrors.IsNotFound(err) {
			return false, false, nil
		}
		return false, true, err
	}
	quotaReady, err := r.aggregateQuotaStatus(ctx, ws, ns, liveQuota)
	if err != nil {
		return false, true, err
	}

	liveNet := &v1.NamespaceNetwork{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, liveNet); err != nil {
		if apierrors.IsNotFound(err) {
			return false, false, nil
		}
		return false, true, err
	}
	netReady, err := r.aggregateNetworkStatus(ctx, ws, ns, liveNet)
	if err != nil {
		return false, true, err
	}

	liveQueue := &v1.NamespaceQueue{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, liveQueue); err != nil {
		if apierrors.IsNotFound(err) {
			return false, false, nil
		}
		return false, true, err
	}
	guaranteedByFamily := workspaceGuaranteedByFamily(ws)
	queueReady, err := r.aggregateQueueStatus(ws, liveQueue)
	if err != nil {
		return false, true, err
	}

	optReady, handled, err := r.reconcileOptionalChildStatusOnly(ctx, ws, cfg, ns)
	if err != nil || !handled {
		return false, handled, err
	}

	allReady := quotaReady && netReady && queueReady && optReady
	metrics.ObserveWorkspace(ws.Name, allReady, guaranteedByFamily)
	return allReady, true, nil
}

func (r *WorkspaceReconciler) reconcileOptionalChildStatusOnly(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string,
) (bool, bool, error) {
	accessReady := true
	if ws.Spec.Access == nil {
		meta.RemoveStatusCondition(&ws.Status.Conditions, v1.ConditionAccess)
	} else if r.AccessDisabled {
		setCondition(ws, v1.ConditionAccess, metav1.ConditionFalse, reasonAccessControllerDisabled,
			"NamespaceAccess controller is disabled on this operator")
		accessReady = false
	} else {
		liveAccess := &v1.NamespaceAccess{}
		if err := r.Get(ctx, types.NamespacedName{Name: ns}, liveAccess); err != nil {
			if apierrors.IsNotFound(err) {
				return false, false, nil
			}
			return false, true, err
		}
		accessReady = r.aggregateAccessStatus(ws, liveAccess)
	}

	storageReady := true
	if ws.Spec.Storage == nil {
		meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionStorage)
	} else if r.StorageDisabled {
		setCondition(ws, naming.ConditionStorage, metav1.ConditionFalse, reasonStorageDisabled,
			"NamespaceStorage controller is disabled on this operator")
		storageReady = false
	} else {
		liveStorage := &v1.NamespaceStorage{}
		if err := r.Get(ctx, types.NamespacedName{Name: ns}, liveStorage); err != nil {
			if apierrors.IsNotFound(err) {
				return false, false, nil
			}
			return false, true, err
		}
		storageReady = r.aggregateStorageStatus(ws, liveStorage)
	}

	if !r.ObservabilityDisabled && shouldProjectChildObservability(ws, cfg) {
		liveObs := &v1.NamespaceObservability{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: singletonCRName}, liveObs); err != nil {
			if apierrors.IsNotFound(err) {
				return false, false, nil
			}
			return false, true, err
		}
		r.aggregateObservabilityStatus(ws, cfg, ns, liveObs)
	} else {
		obsSt, _, err := projectObservabilityStatus(ctx, r.metricsTenantReader(), r.restMapper(), cfg, ns)
		if err != nil {
			return false, true, err
		}
		ws.Status.Observability = obsSt
	}

	if !isNilRegistryProvider(r.Harbor) && !r.RegistryDisabled {
		liveReg := &v1.NamespaceRegistry{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: singletonCRName}, liveReg); err != nil {
			if apierrors.IsNotFound(err) {
				return false, false, nil
			}
			return false, true, err
		}
		r.aggregateRegistryStatus(ws, liveReg)
	}
	return accessReady && storageReady, true, nil
}

func (r *WorkspaceReconciler) reconcileWorkspace(
	ctx context.Context, ws, orig *v1.Workspace, cfg *platform.Config, ns string,
	effectiveSuspend, accessFrozen bool, ttlRequeue time.Duration,
) (bool, bool, time.Duration, error) {
	adopted, hadShared, err := r.ensureNamespaceWithAdopted(ctx, ws, orig, cfg, ns)
	if err != nil {
		setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "CreateFailed", err.Error())
		return false, effectiveSuspend, 0, err
	}
	if !adopted {
		if err := r.ensureDefaultServiceAccount(ctx, ns); err != nil {
			setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "ServiceAccountFailed", err.Error())
			return false, effectiveSuspend, 0, err
		}
	}
	if err := r.ensurePlatformClientRoleBinding(ctx, ws, ns); err != nil {
		setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "RoleBindingFailed", err.Error())
		return false, effectiveSuspend, 0, err
	}
	var sharedRequeue time.Duration
	if r.SyncDisabled {
		if err := r.ensureCSIMaskConfigMaps(ctx, ws, cfg, ns); err != nil {
			setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "MaskConfigMapFailed", err.Error())
			return false, effectiveSuspend, 0, err
		}
		sharedRequeue, err = r.reconcileSharedResources(ctx, ws, cfg, ns, hadShared)
		if err != nil {
			setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "SharedResourcesFailed", err.Error())
			return false, effectiveSuspend, 0, err
		}
	}
	setCondition(ws, v1.ConditionNamespace, metav1.ConditionTrue, "Provisioned", "namespace "+ns+" is ready")

	quotaReady, err := r.reconcileChildQuota(ctx, ws, ns, adopted, effectiveSuspend)
	if err != nil {
		reason := reasonQueuesApplyFailed
		if _, ok := errors.AsType[*childConflictError](err); ok {
			reason = reasonChildConflict
		}
		setCondition(ws, v1.ConditionQuota, metav1.ConditionFalse, reason, err.Error())
		return false, effectiveSuspend, 0, err
	}

	netReady, err := r.reconcileChildNetwork(ctx, ws, ns, adopted)
	if err != nil {
		reason := reasonQueuesApplyFailed
		if _, ok := errors.AsType[*childConflictError](err); ok {
			reason = reasonChildConflict
		}
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionFalse, reason, err.Error())
		return false, effectiveSuspend, 0, err
	}

	queueReady, guaranteedByFamily, err := r.reconcileChildQueue(ctx, ws, ns, adopted, effectiveSuspend)
	if err != nil {
		reason := "QueueFailed"
		if _, ok := errors.AsType[*childConflictError](err); ok {
			reason = reasonChildConflict
		}
		setCondition(ws, v1.ConditionQueues, metav1.ConditionFalse, reason, err.Error())
		return false, effectiveSuspend, 0, err
	}

	accessReady, err := r.reconcileChildAccess(ctx, ws, ns, adopted, accessFrozen)
	if err != nil {
		reason := "AccessFailed"
		if _, ok := errors.AsType[*childConflictError](err); ok {
			reason = reasonChildConflict
		}
		setCondition(ws, v1.ConditionAccess, metav1.ConditionFalse, reason, err.Error())
		return false, effectiveSuspend, 0, err
	}

	storageReady, err := r.reconcileChildStorage(ctx, ws, ns, adopted)
	if err != nil {
		reason := reasonStorageApplyFailed
		if _, ok := errors.AsType[*childConflictError](err); ok {
			reason = reasonChildConflict
		}
		setCondition(ws, naming.ConditionStorage, metav1.ConditionFalse, reason, err.Error())
		return false, effectiveSuspend, 0, err
	}

	if err := r.reconcileChildObservability(ctx, ws, cfg, ns, adopted); err != nil {
		return false, effectiveSuspend, 0, err
	}

	// Registry runs last so a Harbor outage never blocks queue projection.
	regRequeue, err := r.reconcileChildRegistry(ctx, ws, orig, cfg, ns, adopted)
	if err != nil {
		return false, effectiveSuspend, 0, err
	}
	requeueAfter := minPositiveDuration(ttlRequeue, sharedRequeue, regRequeue)

	allReady := quotaReady && netReady && queueReady && accessReady && storageReady
	metrics.ObserveWorkspace(ws.Name, allReady, guaranteedByFamily)
	return allReady, effectiveSuspend, requeueAfter, nil
}

func (r *WorkspaceReconciler) aggregateQuotaStatus(
	ctx context.Context, ws *v1.Workspace, ns string, live *v1.NamespaceQuota,
) (bool, error) {
	if !projectChildReady(ws, v1.ConditionQuota, naming.OwnerKindNamespaceQuota,
		live.Generation, live.Status.ObservedGeneration, live.Status.Conditions) {
		return false, nil
	}
	// Zero-window cutover from pre-0.22.0 Workspace-owned ResourceQuota.
	if _, err := deleteIfPresentInCache(ctx, r.Client, &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: naming.ResourceQuotaName, Namespace: ns},
	}); err != nil {
		return false, fmt.Errorf("delete legacy ResourceQuota %s/%s: %w", ns, naming.ResourceQuotaName, err)
	}
	return true, nil
}

func (r *WorkspaceReconciler) reconcileChildQuota(
	ctx context.Context, ws *v1.Workspace, ns string, adopted, effectiveSuspend bool,
) (bool, error) {
	anns, err := r.prepareChildAnnotations(ctx, ws, ns, adopted, naming.OwnerKindNamespaceQuota, &v1.NamespaceQuota{})
	if err != nil {
		return false, err
	}
	desired := &v1.NamespaceQuota{
		TypeMeta:   metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: naming.OwnerKindNamespaceQuota},
		ObjectMeta: workspaceChildObjectMeta(ws, ns, anns),
		Spec: v1.NamespaceQuotaSpec{
			Suspend:               effectiveSuspend,
			StoragePools:          ws.Spec.StoragePools,
			ApplyPlatformDefaults: !adopted,
			Quota:                 ws.Spec.Quota,
		},
	}
	if _, err := applyIfChanged(ctx, r.Client, desired); err != nil {
		return false, fmt.Errorf("apply NamespaceQuota %s: %w", ns, err)
	}

	live := &v1.NamespaceQuota{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, live); err != nil {
		if apierrors.IsNotFound(err) {
			setCondition(ws, v1.ConditionQuota, metav1.ConditionFalse, "Reconciling", "waiting for NamespaceQuota to reconcile")
			return false, nil
		}
		return false, err
	}
	return r.aggregateQuotaStatus(ctx, ws, ns, live)
}

func (r *WorkspaceReconciler) aggregateNetworkStatus(
	ctx context.Context, ws *v1.Workspace, ns string, live *v1.NamespaceNetwork,
) (bool, error) {
	if !projectChildReady(ws, v1.ConditionNetwork, naming.OwnerKindNamespaceNetwork,
		live.Generation, live.Status.ObservedGeneration, live.Status.Conditions) {
		return false, nil
	}
	// Zero-window cutover from pre-0.22.0 Workspace-owned NetworkPolicy / CiliumNetworkPolicy.
	if err := r.deleteLegacyNetworkPolicies(ctx, ns); err != nil {
		return false, err
	}
	return true, nil
}

func (r *WorkspaceReconciler) reconcileChildNetwork(
	ctx context.Context, ws *v1.Workspace, ns string, adopted bool,
) (bool, error) {
	anns, err := r.prepareChildAnnotations(ctx, ws, ns, adopted, naming.OwnerKindNamespaceNetwork, &v1.NamespaceNetwork{})
	if err != nil {
		return false, err
	}
	desired := &v1.NamespaceNetwork{
		TypeMeta:   metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: naming.OwnerKindNamespaceNetwork},
		ObjectMeta: workspaceChildObjectMeta(ws, ns, anns),
		Spec: v1.NamespaceNetworkSpec{
			WorkspaceNetworkSpec: ws.Spec.Network,
		},
	}
	if _, err := applyIfChanged(ctx, r.Client, desired); err != nil {
		return false, fmt.Errorf("apply NamespaceNetwork %s: %w", ns, err)
	}

	live := &v1.NamespaceNetwork{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, live); err != nil {
		if apierrors.IsNotFound(err) {
			setCondition(ws, v1.ConditionNetwork, metav1.ConditionFalse, "Reconciling", "waiting for NamespaceNetwork to reconcile")
			return false, nil
		}
		return false, err
	}
	return r.aggregateNetworkStatus(ctx, ws, ns, live)
}

func (r *WorkspaceReconciler) aggregateQueueStatus(ws *v1.Workspace, live *v1.NamespaceQueue) (bool, error) {
	ws.Status.ClusterQueue = live.Status.ClusterQueue
	ws.Status.LocalQueue = live.Status.LocalQueue
	ws.Status.Queues = live.Status.Queues
	if len(live.Status.AllocatedGPUs) > 0 {
		ws.Status.AllocatedGPUs = live.Status.AllocatedGPUs
	} else {
		ws.Status.AllocatedGPUs = nil
	}
	if live.Status.Billing != nil {
		ws.Status.Billing = live.Status.Billing.DeepCopy()
	} else {
		ws.Status.Billing = nil
	}
	if budgetCond := meta.FindStatusCondition(live.Status.Conditions, naming.ConditionBudgetWarning); budgetCond != nil {
		setCondition(ws, naming.ConditionBudgetWarning, budgetCond.Status, budgetCond.Reason, budgetCond.Message)
	} else {
		meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionBudgetWarning)
	}

	readyCond := meta.FindStatusCondition(live.Status.Conditions, v1.ConditionReady)
	queueCond := meta.FindStatusCondition(live.Status.Conditions, v1.ConditionQueues)
	if live.Status.ObservedGeneration != live.Generation || readyCond == nil {
		setCondition(ws, v1.ConditionQueues, metav1.ConditionFalse, "Reconciling", "waiting for NamespaceQueue to reconcile")
		return false, nil
	}
	if queueCond != nil {
		setCondition(ws, v1.ConditionQueues, queueCond.Status, queueCond.Reason, queueCond.Message)
	} else {
		setCondition(ws, v1.ConditionQueues, readyCond.Status, readyCond.Reason, readyCond.Message)
	}
	if readyCond.Status != metav1.ConditionTrue {
		switch readyCond.Reason {
		case reasonPoolNotFound, reasonResourcePoolOff, reasonNoQueuesEnabled:
			return false, &poolAccessError{reason: readyCond.Reason, msg: readyCond.Message}
		}
		return false, nil
	}
	return true, nil
}

func (r *WorkspaceReconciler) reconcileChildQueue(
	ctx context.Context, ws *v1.Workspace, ns string, adopted, effectiveSuspend bool,
) (bool, map[string]int32, error) {
	spec := v1.NamespaceQueueSpec{
		Suspend:       effectiveSuspend,
		SuspendPolicy: ws.Spec.SuspendPolicy,
		ResourcePools: ws.Spec.ResourcePools,
	}
	if ws.Spec.Billing != nil {
		spec.Billing = ws.Spec.Billing.DeepCopy()
	}
	guaranteedByFamily := workspaceGuaranteedByFamily(ws)
	if ws.Spec.Compute != nil {
		spec.WorkspaceComputeSpec = *ws.Spec.Compute.DeepCopy()
	}
	anns, err := r.prepareChildAnnotations(ctx, ws, ns, adopted, naming.OwnerKindNamespaceQueue, &v1.NamespaceQueue{})
	if err != nil {
		return false, guaranteedByFamily, err
	}
	desired := &v1.NamespaceQueue{
		TypeMeta:   metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: naming.OwnerKindNamespaceQueue},
		ObjectMeta: workspaceChildObjectMeta(ws, ns, anns),
		Spec:       spec,
	}
	if _, err := applyIfChanged(ctx, r.Client, desired); err != nil {
		return false, guaranteedByFamily, fmt.Errorf("apply NamespaceQueue %s: %w", ns, err)
	}

	live := &v1.NamespaceQueue{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, live); err != nil {
		if apierrors.IsNotFound(err) {
			setCondition(ws, v1.ConditionQueues, metav1.ConditionFalse, "Reconciling", "waiting for NamespaceQueue to reconcile")
			return false, guaranteedByFamily, nil
		}
		return false, guaranteedByFamily, err
	}
	ready, err := r.aggregateQueueStatus(ws, live)
	return ready, guaranteedByFamily, err
}

func (r *WorkspaceReconciler) aggregateAccessStatus(ws *v1.Workspace, live *v1.NamespaceAccess) bool {
	return projectChildReady(ws, v1.ConditionAccess, naming.OwnerKindNamespaceAccess,
		live.Generation, live.Status.ObservedGeneration, live.Status.Conditions)
}

func (r *WorkspaceReconciler) reconcileChildAccess(
	ctx context.Context, ws *v1.Workspace, ns string, adopted, frozen bool,
) (bool, error) {
	if ws.Spec.Access == nil {
		meta.RemoveStatusCondition(&ws.Status.Conditions, v1.ConditionAccess)
		if !r.AccessDisabled {
			if _, err := r.deleteOwnedChild(ctx, ws.Name, &v1.NamespaceAccess{
				ObjectMeta: metav1.ObjectMeta{Name: ns},
			}, true); err != nil {
				return false, fmt.Errorf("cleanup NamespaceAccess %s: %w", ns, err)
			}
		}
		return true, nil
	}
	if r.AccessDisabled {
		setCondition(ws, v1.ConditionAccess, metav1.ConditionFalse, reasonAccessControllerDisabled,
			"NamespaceAccess controller is disabled on this operator")
		return false, nil
	}
	anns, err := r.prepareChildAnnotations(ctx, ws, ns, adopted, naming.OwnerKindNamespaceAccess, &v1.NamespaceAccess{})
	if err != nil {
		return false, err
	}
	desired := &v1.NamespaceAccess{
		TypeMeta:   metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: naming.OwnerKindNamespaceAccess},
		ObjectMeta: workspaceChildObjectMeta(ws, ns, anns),
		Spec:       freezeAccessSpec(*ws.Spec.Access.DeepCopy(), frozen),
	}
	if _, err := applyIfChanged(ctx, r.Client, desired); err != nil {
		return false, fmt.Errorf("apply NamespaceAccess %s: %w", ns, err)
	}

	live := &v1.NamespaceAccess{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, live); err != nil {
		if apierrors.IsNotFound(err) {
			setCondition(ws, v1.ConditionAccess, metav1.ConditionFalse, "Reconciling", "waiting for NamespaceAccess to reconcile")
			return false, nil
		}
		return false, err
	}
	return r.aggregateAccessStatus(ws, live), nil
}

// freezeAccessSpec projects an expired workspace's access policy with every
// tenant RoleBinding revoked; the frozen spec is applied to the NamespaceAccess
// child and never written back into Workspace.spec.
func freezeAccessSpec(spec v1.NamespaceAccessSpec, frozen bool) v1.NamespaceAccessSpec {
	if !frozen || len(spec.Subjects) == 0 {
		return spec
	}
	subjects := make([]v1.NamespaceAccessSubject, len(spec.Subjects))
	for i, subject := range spec.Subjects {
		subject.Suspended = true
		subjects[i] = subject
	}
	spec.Subjects = subjects
	return spec
}

// namespaceStorageSpec projects Workspace.spec.storage as a NamespaceStorage spec,
// inheriting the Workspace StorageClass allowlist when storage.storagePools is unset.
func namespaceStorageSpec(ws *v1.Workspace) v1.NamespaceStorageSpec {
	out := v1.NamespaceStorageSpec{
		Volumes:        make([]v1.StorageVolumeSpec, len(ws.Spec.Storage.Volumes)),
		SharedDatasets: make([]v1.SharedDatasetSpec, len(ws.Spec.Storage.SharedDatasets)),
	}
	for i := range ws.Spec.Storage.Volumes {
		out.Volumes[i] = *ws.Spec.Storage.Volumes[i].DeepCopy()
	}
	for i := range ws.Spec.Storage.SharedDatasets {
		out.SharedDatasets[i] = *ws.Spec.Storage.SharedDatasets[i].DeepCopy()
	}
	if pools := ws.Spec.Storage.StoragePools; len(pools) > 0 {
		out.StoragePools = slices.Clone(pools)
	} else {
		out.StoragePools = slices.Clone(ws.Spec.StoragePools)
	}
	return out
}

// reconcileChildStorage projects spec.storage into the Workspace-owned
// NamespaceStorage child and aggregates its readiness.
func (r *WorkspaceReconciler) reconcileChildStorage(
	ctx context.Context, ws *v1.Workspace, ns string, adopted bool,
) (bool, error) {
	if ws.Spec.Storage == nil {
		meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionStorage)
		if !r.StorageDisabled {
			if _, err := r.deleteOwnedChild(ctx, ws.Name, &v1.NamespaceStorage{
				ObjectMeta: metav1.ObjectMeta{Name: ns},
			}, true); err != nil {
				return false, fmt.Errorf("cleanup NamespaceStorage %s: %w", ns, err)
			}
		}
		return true, nil
	}
	if r.StorageDisabled {
		setCondition(ws, naming.ConditionStorage, metav1.ConditionFalse, reasonStorageDisabled,
			"NamespaceStorage controller is disabled on this operator")
		return false, nil
	}
	anns, err := r.prepareChildAnnotations(ctx, ws, ns, adopted, naming.OwnerKindNamespaceStorage, &v1.NamespaceStorage{})
	if err != nil {
		return false, err
	}
	desired := &v1.NamespaceStorage{
		TypeMeta:   metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: naming.OwnerKindNamespaceStorage},
		ObjectMeta: workspaceChildObjectMeta(ws, ns, anns),
		Spec:       namespaceStorageSpec(ws),
	}
	if _, err := applyIfChanged(ctx, r.Client, desired); err != nil {
		return false, fmt.Errorf("apply NamespaceStorage %s: %w", ns, err)
	}

	live := &v1.NamespaceStorage{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, live); err != nil {
		if apierrors.IsNotFound(err) {
			setCondition(ws, naming.ConditionStorage, metav1.ConditionFalse, "Reconciling",
				"waiting for NamespaceStorage to reconcile")
			return false, nil
		}
		return false, err
	}
	return r.aggregateStorageStatus(ws, live), nil
}

func (r *WorkspaceReconciler) aggregateStorageStatus(ws *v1.Workspace, live *v1.NamespaceStorage) bool {
	return projectChildReady(ws, naming.ConditionStorage, naming.OwnerKindNamespaceStorage,
		live.Generation, live.Status.ObservedGeneration, live.Status.Conditions)
}

// observabilityStatus derives the workspace monitoring endpoints from the
// platform config; nil when the platform publishes none.
func observabilityStatus(cfg *platform.Config, ns string) *v1.WorkspaceObservabilityStatus {
	if cfg == nil {
		return nil
	}
	o := cfg.Observability
	if o.MetricsGatewayURL == "" && o.LogsGatewayURL == "" && o.GrafanaURL == "" {
		return nil
	}
	st := &v1.WorkspaceObservabilityStatus{GrafanaURL: o.GrafanaURL}
	if o.MetricsGatewayURL != "" {
		st.MetricsURL = o.MetricsGatewayURL + "/ns/" + url.PathEscape(ns) + "/prometheus"
	}
	if o.LogsGatewayURL != "" {
		st.LogsURL = o.LogsGatewayURL + "/ns/" + url.PathEscape(ns) + "/logs"
	}
	return st
}

func shouldProjectChildObservability(ws *v1.Workspace, cfg *platform.Config) bool {
	if ws != nil && ws.Spec.Observability != nil {
		return true
	}
	if cfg == nil {
		return false
	}
	if cfg.Integrations.MetricsTenant {
		return true
	}
	o := cfg.Observability
	return o.MetricsGatewayURL != "" || o.LogsGatewayURL != "" || o.GrafanaURL != ""
}

func (r *WorkspaceReconciler) aggregateObservabilityStatus(
	ws *v1.Workspace, cfg *platform.Config, ns string, live *v1.NamespaceObservability,
) {
	if live == nil {
		ws.Status.Observability = observabilityStatus(cfg, ns)
		return
	}
	if live.Status.ObservedGeneration == live.Generation && live.Status.Phase != "" {
		st := live.Status.WorkspaceObservabilityStatus
		if st != (v1.WorkspaceObservabilityStatus{}) {
			ws.Status.Observability = &st
		} else {
			ws.Status.Observability = nil
		}
		if cond := meta.FindStatusCondition(live.Status.Conditions, v1.ConditionReady); cond != nil {
			setCondition(ws, v1.ConditionObservability, cond.Status, cond.Reason, cond.Message)
		}
		return
	}
	ws.Status.Observability = observabilityStatus(cfg, ns)
	setCondition(ws, v1.ConditionObservability, metav1.ConditionFalse, "Reconciling",
		"waiting for NamespaceObservability to reconcile")
}

func (r *WorkspaceReconciler) reconcileChildObservability(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string, adopted bool,
) error {
	if r.ObservabilityDisabled || !shouldProjectChildObservability(ws, cfg) {
		meta.RemoveStatusCondition(&ws.Status.Conditions, v1.ConditionObservability)
		obsSt, _, err := projectObservabilityStatus(ctx, r.metricsTenantReader(), r.restMapper(), cfg, ns)
		if err != nil {
			return err
		}
		ws.Status.Observability = obsSt
		return nil
	}
	anns, err := r.prepareNamespacedChildAnnotations(
		ctx, ws, ns, singletonCRName, adopted, naming.OwnerKindNamespaceObservability, &v1.NamespaceObservability{},
	)
	if err != nil {
		return err
	}
	var spec v1.NamespaceObservabilitySpec
	if ws.Spec.Observability != nil {
		spec = *ws.Spec.Observability.DeepCopy()
	}
	desired := &v1.NamespaceObservability{
		TypeMeta:   metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: naming.OwnerKindNamespaceObservability},
		ObjectMeta: workspaceNamespacedChildObjectMeta(ws, ns, singletonCRName, anns),
		Spec:       spec,
	}
	if _, err := applyIfChanged(ctx, r.Client, desired); err != nil {
		return fmt.Errorf("apply NamespaceObservability %s/%s: %w", ns, singletonCRName, err)
	}
	live := &v1.NamespaceObservability{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: singletonCRName}, live); err != nil {
		if apierrors.IsNotFound(err) {
			r.aggregateObservabilityStatus(ws, cfg, ns, nil)
			return nil
		}
		return err
	}
	r.aggregateObservabilityStatus(ws, cfg, ns, live)
	return nil
}

func (r *WorkspaceReconciler) aggregateRegistryStatus(ws *v1.Workspace, live *v1.NamespaceRegistry) {
	if live == nil {
		setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "Reconciling",
			"waiting for NamespaceRegistry to reconcile")
		return
	}
	if live.Status.ObservedGeneration == live.Generation && live.Status.Phase != "" {
		st := live.Status.WorkspaceRegistryStatus
		ws.Status.Registry = &st
		if cond := meta.FindStatusCondition(live.Status.Conditions, v1.ConditionReady); cond != nil {
			setCondition(ws, v1.ConditionRegistry, cond.Status, cond.Reason, cond.Message)
		}
		return
	}
	setCondition(ws, v1.ConditionRegistry, metav1.ConditionFalse, "Reconciling",
		"waiting for NamespaceRegistry to reconcile")
}

func (r *WorkspaceReconciler) reconcileChildRegistry(
	ctx context.Context, ws, orig *v1.Workspace, cfg *platform.Config, ns string, adopted bool,
) (time.Duration, error) {
	if isNilRegistryProvider(r.Harbor) {
		return 0, nil
	}
	if r.RegistryDisabled {
		return r.reconcileRegistryWithConfig(ctx, ws, orig, cfg, ns)
	}
	anns, err := r.prepareNamespacedChildAnnotations(
		ctx, ws, ns, singletonCRName, adopted, naming.OwnerKindNamespaceRegistry, &v1.NamespaceRegistry{},
	)
	if err != nil {
		return 0, err
	}
	t := true
	spec := v1.NamespaceRegistrySpec{
		AttachToDefaultSA: &t,
		PushSecret:        v1.PushSecretCompanionBuildNamespace,
		DeletionPolicy:    v1.DeletionRetain,
	}
	if ws.Spec.Registry != nil {
		spec.Enabled = ws.Spec.Registry.Enabled
		spec.Project = ws.Spec.Registry.Project
		if ws.Spec.Registry.StorageQuota != nil {
			q := ws.Spec.Registry.StorageQuota.DeepCopy()
			spec.StorageQuota = &q
		}
		spec.AllowAdopt = ws.Spec.Registry.AllowAdopt
		spec.OIDCAdminGroup = ws.Spec.Registry.OIDCAdminGroup
		if ws.Spec.Registry.DeletionPolicy != "" {
			spec.DeletionPolicy = ws.Spec.Registry.DeletionPolicy
		}
	}
	desired := &v1.NamespaceRegistry{
		TypeMeta:   metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: naming.OwnerKindNamespaceRegistry},
		ObjectMeta: workspaceNamespacedChildObjectMeta(ws, ns, singletonCRName, anns),
		Spec:       spec,
	}
	if _, err := applyIfChanged(ctx, r.Client, desired); err != nil {
		return 0, fmt.Errorf("apply NamespaceRegistry %s/%s: %w", ns, singletonCRName, err)
	}
	live := &v1.NamespaceRegistry{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: singletonCRName}, live); err != nil {
		if apierrors.IsNotFound(err) {
			r.aggregateRegistryStatus(ws, nil)
			return 0, nil
		}
		return 0, err
	}
	r.aggregateRegistryStatus(ws, live)
	return 0, nil
}

func (r *WorkspaceReconciler) detachOwnedChild(ctx context.Context, wsName string, obj client.Object) error {
	err := r.Get(ctx, client.ObjectKeyFromObject(obj), obj)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !ownedByWorkspace(obj, wsName) {
		return nil
	}
	return r.patchDetachChild(ctx, wsName, obj)
}

func (r *WorkspaceReconciler) patchDetachChild(ctx context.Context, wsName string, obj client.Object) error {
	orig := obj.DeepCopyObject().(client.Object)
	var kept []metav1.OwnerReference
	for _, ref := range obj.GetOwnerReferences() {
		if ref.Kind == naming.OwnerKindWorkspace && ref.Name == wsName {
			continue
		}
		kept = append(kept, ref)
	}
	obj.SetOwnerReferences(kept)
	if lbls := obj.GetLabels(); lbls != nil {
		delete(lbls, naming.LabelWorkspace)
		obj.SetLabels(lbls)
	}
	if anns := obj.GetAnnotations(); anns != nil {
		delete(anns, naming.AnnotationPreExistingChild)
		obj.SetAnnotations(anns)
	}
	return client.IgnoreNotFound(r.Patch(ctx, obj, client.MergeFrom(orig)))
}

func (r *WorkspaceReconciler) ownedChildExists(ctx context.Context, wsName string, obj client.Object) bool {
	if err := r.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
		return false
	}
	return ownedByWorkspace(obj, wsName)
}

func (r *WorkspaceReconciler) deleteOwnedChild(ctx context.Context, wsName string, obj client.Object, detachPreExisting bool) (bool, error) {
	err := r.Get(ctx, client.ObjectKeyFromObject(obj), obj)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if !ownedByWorkspace(obj, wsName) {
		return true, nil
	}
	if obj.GetAnnotations()[naming.AnnotationPreExistingChild] == valueTrue {
		if !detachPreExisting {
			return true, nil
		}
		if err := r.patchDetachChild(ctx, wsName, obj); err != nil {
			return false, err
		}
		return true, nil
	}
	if obj.GetDeletionTimestamp().IsZero() {
		if delErr := r.Delete(ctx, obj); delErr != nil && !apierrors.IsNotFound(delErr) {
			return false, delErr
		}
	}
	return false, nil
}

type conditionTuple struct {
	present bool
	status  metav1.ConditionStatus
	reason  string
	message string
	gen     int64
}

func findConditionTuple(conds []metav1.Condition, condType string) conditionTuple {
	c := meta.FindStatusCondition(conds, condType)
	if c == nil {
		return conditionTuple{}
	}
	return conditionTuple{
		present: true,
		status:  c.Status,
		reason:  c.Reason,
		message: c.Message,
		gen:     c.ObservedGeneration,
	}
}

func ownedByAnyWorkspace(obj client.Object) bool {
	if obj == nil {
		return false
	}
	ref := metav1.GetControllerOf(obj)
	return ref != nil && ref.Kind == naming.OwnerKindWorkspace && ref.Name != ""
}

func childDriftChanged(oldObj, newObj client.Object) bool {
	if oldObj == nil || newObj == nil {
		return true
	}
	return oldObj.GetGeneration() != newObj.GetGeneration() ||
		oldObj.GetDeletionTimestamp().IsZero() != newObj.GetDeletionTimestamp().IsZero() ||
		!maps.Equal(oldObj.GetLabels(), newObj.GetLabels()) ||
		!maps.Equal(oldObj.GetAnnotations(), newObj.GetAnnotations()) ||
		!equality.Semantic.DeepEqual(oldObj.GetOwnerReferences(), newObj.GetOwnerReferences())
}

func childStatusChanged(oldObj, newObj client.Object) bool {
	switch o := oldObj.(type) {
	case *v1.NamespaceNetwork:
		n, ok := newObj.(*v1.NamespaceNetwork)
		return !ok || o.Status.ObservedGeneration != n.Status.ObservedGeneration ||
			findConditionTuple(o.Status.Conditions, v1.ConditionReady) != findConditionTuple(n.Status.Conditions, v1.ConditionReady)
	case *v1.NamespaceQuota:
		n, ok := newObj.(*v1.NamespaceQuota)
		return !ok || o.Status.ObservedGeneration != n.Status.ObservedGeneration ||
			findConditionTuple(o.Status.Conditions, v1.ConditionReady) != findConditionTuple(n.Status.Conditions, v1.ConditionReady)
	case *v1.NamespaceAccess:
		n, ok := newObj.(*v1.NamespaceAccess)
		return !ok || o.Status.ObservedGeneration != n.Status.ObservedGeneration ||
			findConditionTuple(o.Status.Conditions, v1.ConditionReady) != findConditionTuple(n.Status.Conditions, v1.ConditionReady)
	case *v1.NamespaceQueue:
		n, ok := newObj.(*v1.NamespaceQueue)
		return !ok || o.Status.ObservedGeneration != n.Status.ObservedGeneration ||
			o.Status.ClusterQueue != n.Status.ClusterQueue ||
			o.Status.LocalQueue != n.Status.LocalQueue ||
			findConditionTuple(o.Status.Conditions, v1.ConditionReady) != findConditionTuple(n.Status.Conditions, v1.ConditionReady) ||
			findConditionTuple(o.Status.Conditions, v1.ConditionQueues) != findConditionTuple(n.Status.Conditions, v1.ConditionQueues) ||
			findConditionTuple(o.Status.Conditions, naming.ConditionBudgetWarning) != findConditionTuple(n.Status.Conditions, naming.ConditionBudgetWarning) ||
			!equality.Semantic.DeepEqual(o.Status.Queues, n.Status.Queues) ||
			!equality.Semantic.DeepEqual(o.Status.AllocatedGPUs, n.Status.AllocatedGPUs) ||
			!equality.Semantic.DeepEqual(o.Status.Billing, n.Status.Billing)
	case *v1.NamespaceRegistry:
		n, ok := newObj.(*v1.NamespaceRegistry)
		return !ok || o.Status.ObservedGeneration != n.Status.ObservedGeneration ||
			findConditionTuple(o.Status.Conditions, v1.ConditionReady) != findConditionTuple(n.Status.Conditions, v1.ConditionReady) ||
			!equality.Semantic.DeepEqual(o.Status.WorkspaceRegistryStatus, n.Status.WorkspaceRegistryStatus)
	case *v1.NamespaceObservability:
		n, ok := newObj.(*v1.NamespaceObservability)
		return !ok || o.Status.ObservedGeneration != n.Status.ObservedGeneration ||
			o.Status.Phase != n.Status.Phase ||
			findConditionTuple(o.Status.Conditions, v1.ConditionReady) != findConditionTuple(n.Status.Conditions, v1.ConditionReady) ||
			!equality.Semantic.DeepEqual(o.Status.WorkspaceObservabilityStatus, n.Status.WorkspaceObservabilityStatus)
	default:
		return true
	}
}

func workspaceChildWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return ownedByAnyWorkspace(e.Object) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return ownedByAnyWorkspace(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !ownedByAnyWorkspace(e.ObjectOld) && !ownedByAnyWorkspace(e.ObjectNew) {
				return false
			}
			return childDriftChanged(e.ObjectOld, e.ObjectNew) || childStatusChanged(e.ObjectOld, e.ObjectNew)
		},
	}
}

func (r *WorkspaceReconciler) childWatchHandler() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if ref := metav1.GetControllerOf(e.Object); ref != nil && ref.Kind == naming.OwnerKindWorkspace {
				r.markStatusOnly(ref.Name)
				q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
			}
		},
		UpdateFunc: func(_ context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			ref := metav1.GetControllerOf(e.ObjectNew)
			if ref == nil || ref.Kind != naming.OwnerKindWorkspace {
				ref = metav1.GetControllerOf(e.ObjectOld)
			}
			if ref == nil || ref.Kind != naming.OwnerKindWorkspace {
				return
			}
			if childDriftChanged(e.ObjectOld, e.ObjectNew) {
				r.markNeedsFull(ref.Name)
			} else {
				r.markStatusOnly(ref.Name)
			}
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
		},
		DeleteFunc: func(_ context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if ref := metav1.GetControllerOf(e.Object); ref != nil && ref.Kind == naming.OwnerKindWorkspace {
				r.markNeedsFull(ref.Name)
				q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
			}
		},
	}
}
