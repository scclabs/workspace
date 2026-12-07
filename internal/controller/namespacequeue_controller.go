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
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/capacity"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	queueStateOpen          = "Open"
	queueStateSuspended     = "Suspended"
	keyStopPolicy           = "stopPolicy"
	reasonPoolNotFound      = "PoolNotFound"
	reasonResourcePoolOff   = "ResourcePoolDisabled"
	reasonNoQueuesEnabled   = "NoQueuesEnabled"
	reasonKueueNotInstalled = "KueueNotInstalled"
	reasonQueuesApplyFailed = "ApplyFailed"
	reasonQueueSuspended    = "Suspended"
	reasonQueueResumed      = "Resumed"
)

// NamespaceQueueReconciler is the single controller projecting Kueue ClusterQueues,
// LocalQueues, ResourcePool allowlists, and Namespace admission default-queue/instance-type
// labels for both standalone Namespaces and Workspace-owned NamespaceQueues.
type NamespaceQueueReconciler struct {
	client.Client
	APIReader               client.Reader
	Config                  *platform.Loader
	Recorder                events.EventRecorder
	Kueue                   bool
	ResourcePoolEnabled     bool
	PlatformNamespace       string
	AccountsNamespace       string
	ManagersNamespace       string
	MaxConcurrentReconciles int
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespacequeues,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespacequeues/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespacequeues/finalizers,verbs=update
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=clusterqueues;localqueues,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=resourcepools,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=nodes;configmaps,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *NamespaceQueueReconciler) apiReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *NamespaceQueueReconciler) platformNamespace() string {
	if ns := strings.TrimSpace(r.PlatformNamespace); ns != "" {
		return ns
	}
	if r.Config != nil && strings.TrimSpace(r.Config.Namespace) != "" {
		return strings.TrimSpace(r.Config.Namespace)
	}
	return platform.Namespace()
}

func (r *NamespaceQueueReconciler) accountsNamespace() string {
	if ns := strings.TrimSpace(r.AccountsNamespace); ns != "" {
		return ns
	}
	return naming.AccountsNamespace
}

func (r *NamespaceQueueReconciler) managersNamespace() string {
	if ns := strings.TrimSpace(r.ManagersNamespace); ns != "" {
		return ns
	}
	return naming.ManagersNamespace
}

func (r *NamespaceQueueReconciler) platformConfig(ctx context.Context) (*platform.Config, error) {
	if r.Config != nil {
		return r.Config.Get(ctx)
	}
	return platform.Parse(nil)
}

func (r *NamespaceQueueReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	nq := &v1.NamespaceQueue{}
	if err := r.Get(ctx, req.NamespacedName, nq); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ns := nq.Name

	if !nq.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(nq, naming.FinalizerNamespaceQueue) {
			metrics.DeleteNamespaceQueue(ns)
			metrics.DeleteModularReady(naming.OwnerKindNamespaceQueue, ns)
			return ctrl.Result{}, nil
		}
		if err := r.cleanup(ctx, nq, ns, true); err != nil {
			return ctrl.Result{}, err
		}
		metrics.DeleteNamespaceQueue(ns)
		metrics.DeleteModularReady(naming.OwnerKindNamespaceQueue, ns)
		controllerutil.RemoveFinalizer(nq, naming.FinalizerNamespaceQueue)
		return ctrl.Result{}, r.Update(ctx, nq)
	}
	if controllerutil.AddFinalizer(nq, naming.FinalizerNamespaceQueue) {
		if err := r.Update(ctx, nq); err != nil {
			return ctrl.Result{}, err
		}
	}

	orig := nq.DeepCopy()
	nq.Status.ObservedGeneration = nq.Generation

	cfg, err := r.platformConfig(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}

	if isReservedOrSystemNamespace(ns, r.platformNamespace(), r.accountsNamespace(), r.managersNamespace(), cfg) {
		setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
			reasonReservedNamespace, fmt.Sprintf("namespace %s is reserved by the platform", ns))
		observeNamespaceQueueMetrics(ns, nq, nil)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, nq, orig, &nq.Status, &orig.Status)
	}

	curNS, active, err := getActiveNamespace(ctx, r.apiReader(), ns)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !active {
		setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
			reasonNamespaceNotFound, fmt.Sprintf("namespace %s does not exist or is terminating", ns))
		observeNamespaceQueueMetrics(ns, nq, nil)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, nq, orig, &nq.Status, &orig.Status)
	}

	wsName := curNS.Labels[naming.LabelWorkspace]
	if wsName != "" && !ownedByWorkspace(nq, wsName) {
		if err := r.cleanup(ctx, nq, ns, false); err != nil {
			return ctrl.Result{}, err
		}
		setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
			reasonManagedByWorkspace, fmt.Sprintf("namespace %s is managed by Workspace %s", ns, wsName))
		observeNamespaceQueueMetrics(ns, nq, nil)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, nq, orig, &nq.Status, &orig.Status)
	}

	allocByFamilyQueue, err := r.reconcileQueuesWithMetrics(ctx, nq, curNS, cfg, wsName)
	if err != nil {
		setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
			reasonQueuesApplyFailed, err.Error())
		setQueueCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
			reasonQueuesApplyFailed, err.Error())
		observeNamespaceQueueMetrics(ns, nq, nil)
		r.emitQueueTransitionEvents(orig, nq, err)
		_ = patchStatusIfChanged(ctx, r, nq, orig, &nq.Status, &orig.Status)
		return ctrl.Result{}, err
	}

	observeNamespaceQueueMetrics(ns, nq, allocByFamilyQueue)
	r.emitQueueTransitionEvents(orig, nq, nil)

	if !meta.IsStatusConditionTrue(orig.Status.Conditions, v1.ConditionReady) &&
		meta.IsStatusConditionTrue(nq.Status.Conditions, v1.ConditionReady) {
		log.Info("Reconciled NamespaceQueue", "namespace", ns, "defaultQueue", nq.Status.LocalQueue)
	}
	return ctrl.Result{}, patchStatusIfChanged(ctx, r, nq, orig, &nq.Status, &orig.Status)
}

func (r *NamespaceQueueReconciler) reconcileQueues(
	ctx context.Context,
	nq *v1.NamespaceQueue,
	curNS *corev1.Namespace,
	cfg *platform.Config,
	wsName string,
) error {
	_, err := r.reconcileQueuesWithMetrics(ctx, nq, curNS, cfg, wsName)
	return err
}

func (r *NamespaceQueueReconciler) reconcileQueuesWithMetrics(
	ctx context.Context,
	nq *v1.NamespaceQueue,
	curNS *corev1.Namespace,
	cfg *platform.Config,
	wsName string,
) (map[metrics.QueueAllocKey]int32, error) {
	ns := curNS.Name
	standalone := wsName == ""

	if !r.Kueue && !r.ResourcePoolEnabled {
		if len(nq.Spec.ResourcePools) > 0 {
			setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
				reasonResourcePoolOff, "spec.resourcePools requires the resource pool controller to be enabled")
			setQueueCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
				reasonResourcePoolOff, "spec.resourcePools requires the resource pool controller to be enabled")
			return nil, nil
		}
		updates := map[string]string{
			naming.LabelDefaultInstanceType: nq.Spec.DefaultInstanceType,
		}
		var annUpdates map[string]string
		if standalone {
			updates[naming.LabelDefaultQueue] = ""
			updates[naming.LabelDefaultMaxExecTimeOnDemand] = ""
			updates[naming.LabelDefaultMaxExecTimeSpot] = ""
			updates[naming.LabelKueueManaged] = ""
			updates[naming.LabelWebhookMutate] = valueTrue
			applyStandaloneITPolicyUpdates(nq, curNS, updates, &annUpdates)
		}
		if err := patchNamespaceLabelsAndAnnotations(ctx, r.Client, curNS, updates, annUpdates); err != nil {
			return nil, fmt.Errorf("patch namespace %s queue labels: %w", ns, err)
		}
		nq.Status.ClusterQueue = ""
		nq.Status.LocalQueue = ""
		nq.Status.Queues = nil
		nq.Status.AllocatedGPUs = nil
		setQueueCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
			reasonDisabled, "kueue and resource pool controllers are disabled")
		setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionTrue,
			reasonDisabled, "kueue and resource pool controllers are disabled")
		return nil, nil
	}

	var (
		nodes corev1.NodeList
		pools v1.ResourcePoolList
	)
	if err := r.List(ctx, &nodes); err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}
	if err := r.List(ctx, &pools); err != nil && (r.ResourcePoolEnabled || !meta.IsNoMatchError(err)) {
		return nil, fmt.Errorf("list resourcepools: %w", err)
	}

	if missing := firstMissingPool(nq.Spec.ResourcePools, pools.Items); missing != "" {
		msg := fmt.Sprintf("resource pool %s does not exist", missing)
		setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse, reasonPoolNotFound, msg)
		setQueueCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse, reasonPoolNotFound, msg)
		return nil, nil
	}

	capRes := capacity.ComputeClusterCapacity(
		capacity.ClusterCapacityOptions{
			DefaultHotSpareNodes: cfg.DefaultHotSpareNodes,
			ComputeConfig:        cfg.Compute,
			GPUResources:         cfg.GPU.ResourceNames,
		},
		nodes.Items, pools.Items, nil,
	)
	desired, err := capacity.BuildNamespaceQueues(nq, &capRes, pools.Items, cfg.Compute)
	if err != nil {
		if errors.Is(err, capacity.ErrNoQueuesEnabled) {
			setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse, reasonNoQueuesEnabled, err.Error())
			setQueueCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse, reasonNoQueuesEnabled, err.Error())
			return nil, nil
		}
		return nil, err
	}

	defLQ := capacity.EffectiveDefaultQueue(nq, desired, cfg.Compute)
	defCQ := naming.QueueClusterQueue(ns, defLQ)
	nq.Status.LocalQueue = defLQ
	nq.Status.ClusterQueue = defCQ

	odMaxExec, spotMaxExec := maxExecTimeLabels(nq)
	nsLabelUpdates := map[string]string{
		naming.LabelDefaultQueue:               defLQ,
		naming.LabelDefaultInstanceType:        nq.Spec.DefaultInstanceType,
		naming.LabelDefaultMaxExecTimeOnDemand: odMaxExec,
		naming.LabelDefaultMaxExecTimeSpot:     spotMaxExec,
	}
	var nsAnnUpdates map[string]string
	if r.Kueue {
		nsLabelUpdates[naming.LabelKueueManaged] = valueTrue
	}
	if standalone {
		nsLabelUpdates[naming.LabelWebhookMutate] = valueTrue
		applyStandaloneITPolicyUpdates(nq, curNS, nsLabelUpdates, &nsAnnUpdates)
	}
	if err := patchNamespaceLabelsAndAnnotations(ctx, r.Client, curNS, nsLabelUpdates, nsAnnUpdates); err != nil {
		return nil, fmt.Errorf("patch namespace %s queue labels: %w", ns, err)
	}

	if !r.Kueue {
		statuses := make([]v1.QueueStatus, 0, len(desired))
		state := queueStateOpen
		if nq.Spec.Suspend {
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
		nq.Status.Queues = statuses
		nq.Status.AllocatedGPUs = nil
		setQueueCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
			reasonKueueNotInstalled, "kueue API not installed; logical queues recorded in status only")
		setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionTrue,
			reasonKueueNotInstalled, "kueue API not installed; logical queues recorded in status only")
		return nil, nil
	}

	var ownerRefs []any
	if nq.UID != "" {
		ownerRefs = []any{namespaceQueueOwnerRef(nq)}
	}
	wantCQs := make(map[string]bool, len(desired))
	wantLQs := make(map[string]bool, len(desired))
	liveQueues := make([]v1.QueueStatus, 0, len(desired))
	var onDemandUsage map[string]int32
	allocByFamilyQueue := map[metrics.QueueAllocKey]int32{}

	gpuResources := instancetype.ClusterGPUResourceNames(nodes.Items, cfg.GPU.ResourceNames)
	extraResources := instancetype.ClusterRDMAResourceNames(nodes.Items, cfg.InstanceTypes.RDMA)

	for i := range desired {
		dq := &desired[i]
		cqName := naming.QueueClusterQueue(ns, dq.Name)
		cq := kf.ClusterQueue(kf.ClusterQueueOptions{
			Namespace:                  ns,
			QueueName:                  dq.Name,
			Cohort:                     dq.Cohort,
			QueueClass:                 dq.QueueClass,
			Flavors:                    dq.Flavors,
			Suspend:                    nq.Spec.Suspend,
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
		if err := apply(ctx, r.Client, cq); err != nil {
			return nil, fmt.Errorf("apply ClusterQueue %s: %w", cqName, err)
		}
		wantCQs[cqName] = true

		lq := kf.LocalQueue(ns, dq.Name, ownerRefs)
		if err := apply(ctx, r.Client, lq); err != nil {
			return nil, fmt.Errorf("apply LocalQueue %s/%s: %w", ns, dq.Name, err)
		}
		wantLQs[dq.Name] = true

		var liveCQ unstructured.Unstructured
		liveCQ.SetGroupVersionKind(kf.ClusterQueueGVK)
		stopPolicy, _, _ := unstructured.NestedString(cq.Object, naming.KeySpec, keyStopPolicy)
		if err := r.Get(ctx, client.ObjectKey{Name: cqName}, &liveCQ); err == nil {
			if sp, found, _ := unstructured.NestedString(liveCQ.Object, naming.KeySpec, keyStopPolicy); found {
				stopPolicy = sp
			}
			usage := kf.ExtractClusterQueueFlavorUsageWithGPU(&liveCQ, cfg.GPU.ResourceNames...)
			if dq.Name == naming.OndemandQueueName {
				onDemandUsage = usage
			}
			for fam, count := range allocatedGPUsFromUsage(usage) {
				allocByFamilyQueue[metrics.QueueAllocKey{
					Family:     fam,
					QueueClass: dq.QueueClass,
				}] += count
			}
		}

		liveQueues = append(liveQueues, v1.QueueStatus{
			Name:         dq.Name,
			QueueClass:   dq.QueueClass,
			ClusterQueue: cqName,
			State:        kf.QueueState(stopPolicy),
		})
	}

	if err := r.pruneStaleQueues(ctx, ns, wsName, wantLQs, wantCQs); err != nil {
		return nil, err
	}

	slices.SortFunc(liveQueues, func(a, b v1.QueueStatus) int { return cmp.Compare(a.Name, b.Name) })
	nq.Status.Queues = liveQueues
	nq.Status.AllocatedGPUs = allocatedGPUsFromUsage(onDemandUsage)

	msg := fmt.Sprintf("projected %d Kueue queue(s)", len(liveQueues))
	setQueueCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionTrue, reasonApplied, msg)
	setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionTrue, reasonApplied, msg)
	return allocByFamilyQueue, nil
}

func firstMissingPool(requested []string, pools []v1.ResourcePool) string {
	if len(requested) == 0 {
		return ""
	}
	byName := make(map[string]bool, len(pools))
	for i := range pools {
		byName[pools[i].Name] = true
	}
	for _, poolName := range requested {
		if !byName[poolName] {
			return poolName
		}
	}
	return ""
}

func allocatedGPUsFromUsage(onDemandUsage map[string]int32) map[string]int32 {
	if len(onDemandUsage) == 0 {
		return nil
	}
	byFam := map[string]int32{}
	for flavorName, count := range onDemandUsage {
		if count <= 0 {
			continue
		}
		if fam, ok := capacity.FlavorFamilyKey(flavorName); ok {
			byFam[fam] += count
		}
	}
	if len(byFam) == 0 {
		return nil
	}
	return byFam
}

func (r *NamespaceQueueReconciler) pruneStaleQueues(
	ctx context.Context,
	ns, wsName string,
	wantLQs, wantCQs map[string]bool,
) error {
	queries := []struct {
		indexKey   string
		labelKey   string
		labelValue string
	}{
		{indexKey: IndexQueueNamespace, labelKey: naming.LabelQueueNamespace, labelValue: ns},
	}
	if wsName != "" {
		queries = append(queries, struct {
			indexKey   string
			labelKey   string
			labelValue string
		}{indexKey: IndexWorkspaceName, labelKey: naming.LabelWorkspace, labelValue: wsName})
	}
	deletedLQs := map[string]bool{}
	deletedCQs := map[string]bool{}
	for _, q := range queries {
		lqs := &unstructured.UnstructuredList{}
		lqs.SetGroupVersionKind(kf.KueueGroupVersion.WithKind("LocalQueueList"))
		lqErr := r.List(ctx, lqs, client.InNamespace(ns), client.MatchingFields{q.indexKey: q.labelValue})
		if isMissingIndexError(lqErr) {
			lqErr = r.List(ctx, lqs, client.InNamespace(ns), client.MatchingLabels{q.labelKey: q.labelValue})
		}
		if lqErr != nil && !meta.IsNoMatchError(lqErr) {
			return lqErr
		}
		for i := range lqs.Items {
			name := lqs.Items[i].GetName()
			if deletedLQs[name] || wantLQs[name] || lqs.Items[i].GetLabels()[q.labelKey] != q.labelValue {
				continue
			}
			deletedLQs[name] = true
			if err := r.Delete(ctx, &lqs.Items[i]); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}

		cqs := &unstructured.UnstructuredList{}
		cqs.SetGroupVersionKind(kf.KueueGroupVersion.WithKind("ClusterQueueList"))
		cqErr := r.List(ctx, cqs, client.MatchingFields{q.indexKey: q.labelValue})
		if isMissingIndexError(cqErr) {
			cqErr = r.List(ctx, cqs, client.MatchingLabels{q.labelKey: q.labelValue})
		}
		if cqErr != nil && !meta.IsNoMatchError(cqErr) {
			return cqErr
		}
		for i := range cqs.Items {
			name := cqs.Items[i].GetName()
			if deletedCQs[name] || wantCQs[name] || cqs.Items[i].GetLabels()[q.labelKey] != q.labelValue {
				continue
			}
			deletedCQs[name] = true
			if err := r.Delete(ctx, &cqs.Items[i]); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}
	return nil
}

func (r *NamespaceQueueReconciler) cleanup(
	ctx context.Context,
	nq *v1.NamespaceQueue,
	ns string,
	stripLabels bool,
) error {
	var wsName string
	curNS, active, err := getActiveNamespace(ctx, r.apiReader(), ns)
	if err != nil {
		return err
	}
	if curNS != nil {
		wsName = curNS.Labels[naming.LabelWorkspace]
	}

	if r.Kueue {
		// Delete only queues owned by NamespaceQueue (or legacy Workspace queues when this
		// NamespaceQueue is the Workspace's composite child).
		delWS := ""
		if wsName != "" && ownedByWorkspace(nq, wsName) {
			delWS = wsName
		}
		if err := r.pruneStaleQueues(ctx, ns, delWS, nil, nil); err != nil {
			return err
		}
	}

	if !stripLabels || !active {
		return nil
	}
	if wsName != "" && !ownedByWorkspace(nq, wsName) {
		return nil
	}
	updates := map[string]string{
		naming.LabelDefaultQueue:               "",
		naming.LabelDefaultInstanceType:        "",
		naming.LabelDefaultMaxExecTimeOnDemand: "",
		naming.LabelDefaultMaxExecTimeSpot:     "",
		naming.LabelKueueManaged:               "",
	}
	var annUpdates map[string]string
	if wsName == "" {
		updates[naming.LabelWebhookMutate] = ""
		if curNS.Annotations[naming.AnnotationQueueManagedITPolicy] == valueTrue {
			updates[naming.LabelInstanceTypePolicy] = ""
			annUpdates = map[string]string{naming.AnnotationQueueManagedITPolicy: ""}
		}
	}
	return patchNamespaceLabelsAndAnnotations(ctx, r.Client, curNS, updates, annUpdates)
}

func observeNamespaceQueueMetrics(ns string, nq *v1.NamespaceQueue, alloc map[metrics.QueueAllocKey]int32) {
	ready := meta.IsStatusConditionTrue(nq.Status.Conditions, v1.ConditionReady)
	metrics.ObserveNamespaceQueue(ns, ready, nq.Spec.Suspend, alloc)
	metrics.ObserveModularReady(naming.OwnerKindNamespaceQueue, ns, ready)
}

func maxExecTimeSecondsLabel(d *metav1.Duration) string {
	if d == nil || d.Duration < time.Second {
		return ""
	}
	return strconv.FormatInt(int64(d.Duration/time.Second), 10)
}

func maxExecTimeLabels(nq *v1.NamespaceQueue) (onDemand, spot string) {
	if nq == nil {
		return "", ""
	}
	onDemand = maxExecTimeSecondsLabel(nq.Spec.MaxExecutionTime)
	spotDur := nq.Spec.MaxExecutionTime
	if nq.Spec.Spot != nil && nq.Spec.Spot.MaxExecutionTime != nil {
		spotDur = nq.Spec.Spot.MaxExecutionTime
	}
	spot = maxExecTimeSecondsLabel(spotDur)
	return onDemand, spot
}

func queuesAllSuspended(queues []v1.QueueStatus) bool {
	if len(queues) == 0 {
		return false
	}
	for i := range queues {
		if queues[i].State != queueStateSuspended {
			return false
		}
	}
	return true
}

func (r *NamespaceQueueReconciler) emitQueueTransitionEvents(
	orig, cur *v1.NamespaceQueue,
	reconcileErr error,
) {
	if r.Recorder == nil || orig == nil || cur == nil {
		return
	}
	origCond := meta.FindStatusCondition(orig.Status.Conditions, v1.ConditionQueues)
	curCond := meta.FindStatusCondition(cur.Status.Conditions, v1.ConditionQueues)

	if reconcileErr != nil {
		if origCond == nil || origCond.Status != metav1.ConditionFalse ||
			origCond.Reason != reasonQueuesApplyFailed || origCond.Message != reconcileErr.Error() {
			r.Recorder.Eventf(cur, nil, corev1.EventTypeWarning, reasonQueuesApplyFailed, "Reconcile",
				"Failed to project Kueue queues: %s", reconcileErr.Error())
		}
		return
	}

	if curCond != nil {
		switch {
		case curCond.Reason == reasonPoolNotFound:
			if origCond == nil || origCond.Reason != reasonPoolNotFound || origCond.Message != curCond.Message {
				r.Recorder.Eventf(cur, nil, corev1.EventTypeWarning, reasonPoolNotFound, "Reconcile",
					"%s", curCond.Message)
			}
		case curCond.Reason == reasonNoQueuesEnabled:
			if origCond == nil || origCond.Reason != reasonNoQueuesEnabled {
				r.Recorder.Eventf(cur, nil, corev1.EventTypeWarning, reasonNoQueuesEnabled, "Reconcile",
					"%s", curCond.Message)
			}
		case curCond.Status == metav1.ConditionTrue:
			if origCond == nil || origCond.Status != metav1.ConditionTrue {
				r.Recorder.Eventf(cur, nil, corev1.EventTypeNormal, v1.ConditionQueues, "Reconcile",
					"%s", curCond.Message)
			}
		}
	}

	origSuspended := queuesAllSuspended(orig.Status.Queues)
	curSuspended := queuesAllSuspended(cur.Status.Queues)
	if !origSuspended && curSuspended {
		stopPolicy := string(v1.SuspendPolicyHold)
		if cur.Spec.SuspendPolicy == v1.SuspendPolicyHoldAndDrain {
			stopPolicy = string(v1.SuspendPolicyHoldAndDrain)
		}
		r.Recorder.Eventf(cur, nil, corev1.EventTypeNormal, reasonQueueSuspended, "Suspend",
			"Suspended compute queues with stopPolicy %s", stopPolicy)
	} else if origSuspended && !curSuspended && len(cur.Status.Queues) > 0 {
		r.Recorder.Eventf(cur, nil, corev1.EventTypeNormal, reasonQueueResumed, "Resume",
			"Resumed compute queues")
	}
}

func applyStandaloneITPolicyUpdates(
	nq *v1.NamespaceQueue,
	curNS *corev1.Namespace,
	labelUpdates map[string]string,
	annUpdates *map[string]string,
) {
	markManaged := func() {
		if *annUpdates == nil {
			*annUpdates = map[string]string{}
		}
		(*annUpdates)[naming.AnnotationQueueManagedITPolicy] = valueTrue
	}
	curPolicy := curNS.Labels[naming.LabelInstanceTypePolicy]
	queueOwned := curNS.Annotations[naming.AnnotationQueueManagedITPolicy] == valueTrue
	if nq.Spec.InstanceTypePolicy != "" {
		labelUpdates[naming.LabelInstanceTypePolicy] = string(nq.Spec.InstanceTypePolicy)
		if curPolicy == "" || queueOwned {
			markManaged()
		}
		return
	}
	if curPolicy == "" || queueOwned {
		labelUpdates[naming.LabelInstanceTypePolicy] = string(v1.InstanceTypePolicyOptional)
		markManaged()
	}
}

func namespaceQueueOwnerRef(nq *v1.NamespaceQueue) map[string]any {
	return map[string]any{
		naming.KeyAPIVersion: v1.GroupVersion.String(),
		naming.KeyKind:       naming.OwnerKindNamespaceQueue,
		naming.KeyName:       nq.Name,
		"uid":                string(nq.UID),
		"controller":         true,
		"blockOwnerDeletion": true,
	}
}

func setQueueCondition(conds *[]metav1.Condition, gen int64, status metav1.ConditionStatus, reason, msg string) {
	meta.SetStatusCondition(conds, metav1.Condition{
		Type:               v1.ConditionQueues,
		Status:             status,
		Reason:             reason,
		Message:            msg,
		ObservedGeneration: gen,
	})
}

func (r *NamespaceQueueReconciler) SetupWithManager(mgr ctrl.Manager) error {
	allQueues := func(ctx context.Context) []reconcile.Request {
		list := &v1.NamespaceQueueList{}
		if err := mgr.GetClient().List(ctx, list); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: list.Items[i].Name}})
		}
		return out
	}
	enqueueAll := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		return allQueues(ctx)
	})
	configChanged := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		if r.Config != nil {
			r.Config.Invalidate()
		}
		return allQueues(ctx)
	})
	byQueueNamespace := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		if ns := o.GetLabels()[naming.LabelQueueNamespace]; ns != "" {
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: ns}}}
		}
		return nil
	})
	ownedByQueue := builder.WithPredicates(ownerKindPredicate(naming.OwnerKindNamespaceQueue))

	b := ctrl.NewControllerManagedBy(mgr).
		For(&v1.NamespaceQueue{}, builder.WithPredicates(childSpecOrOwnershipPredicate)).
		Watches(&corev1.Namespace{}, byNamespaceName(), builder.WithPredicates(namespaceRelevantPredicate)).
		Watches(&corev1.ConfigMap{}, configChanged, builder.WithPredicates(predicate.NewPredicateFuncs(func(o client.Object) bool {
			return o.GetNamespace() == r.platformNamespace() && o.GetName() == platform.ConfigMapName
		}))).
		WithOptions(controllerOptions(r.MaxConcurrentReconciles))
	if r.Kueue {
		lq := &unstructured.Unstructured{}
		lq.SetGroupVersionKind(kf.LocalQueueGVK)
		cq := &unstructured.Unstructured{}
		cq.SetGroupVersionKind(kf.ClusterQueueGVK)
		b = b.Watches(lq, byQueueNamespace, ownedByQueue).
			Watches(cq, byQueueNamespace, ownedByQueue)
	}
	if r.ResourcePoolEnabled {
		b = b.Watches(&v1.ResourcePool{}, enqueueAll, builder.WithPredicates(predicate.GenerationChangedPredicate{}))
	}
	if r.ResourcePoolEnabled || r.Kueue {
		b = b.Watches(&corev1.Node{}, enqueueAll, builder.WithPredicates(nodeHardwareChangedPredicate()))
	}
	return b.Named("namespacequeue").Complete(r)
}

func nodeHardwareChangedPredicate() predicate.Predicate {
	nodeExtendedResourceQuantitiesEqual := func(a, b *corev1.Node) bool {
		collect := func(n *corev1.Node) map[corev1.ResourceName]int64 {
			var out map[corev1.ResourceName]int64
			add := func(list corev1.ResourceList, onlyMissing bool) {
				for k, q := range list {
					if q.Sign() <= 0 || !strings.Contains(string(k), "/") {
						continue
					}
					if onlyMissing && out != nil {
						if _, ok := out[k]; ok {
							continue
						}
					}
					if out == nil {
						out = map[corev1.ResourceName]int64{}
					}
					out[k] = q.Value()
				}
			}
			add(n.Status.Allocatable, false)
			add(n.Status.Capacity, true)
			return out
		}
		return maps.Equal(collect(a), collect(b))
	}
	relevantChanged := func(oldNode, newNode *corev1.Node) bool {
		if instancetype.IsComputeNode(oldNode) != instancetype.IsComputeNode(newNode) ||
			instancetype.NodeReady(oldNode) != instancetype.NodeReady(newNode) ||
			oldNode.Spec.Unschedulable != newNode.Spec.Unschedulable ||
			instancetype.NodeHasTaintKey(oldNode, naming.TaintNodeWarming) != instancetype.NodeHasTaintKey(newNode, naming.TaintNodeWarming) ||
			instancetype.NodeHasTaintKey(oldNode, naming.TaintDedicatedPool) != instancetype.NodeHasTaintKey(newNode, naming.TaintDedicatedPool) ||
			instancetype.NodeGPUCount(oldNode) != instancetype.NodeGPUCount(newNode) ||
			!nodeExtendedResourceQuantitiesEqual(oldNode, newNode) {
			return true
		}
		for _, k := range []string{
			naming.LabelGPUModel,
			naming.LabelGPUProduct,
			"amd.com/gpu.product-name",
			"huawei.com/ascend-type",
			naming.LabelNetworkRDMA,
			naming.LabelPool,
			naming.LabelAutoPool,
		} {
			if oldNode.Labels[k] != newNode.Labels[k] {
				return true
			}
		}
		return false
	}
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return true },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNode, ok1 := e.ObjectOld.(*corev1.Node)
			newNode, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 {
				return true
			}
			return relevantChanged(oldNode, newNode)
		},
	}
}
