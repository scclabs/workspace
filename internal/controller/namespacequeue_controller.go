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
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/capacity"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
	"github.com/scclabs/workspace/pkg/schedule"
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

	// DefaultComputeAccountingInterval is the GPU-second accrual cadence used when a
	// namespace currently holds GPU allocations.
	DefaultComputeAccountingInterval = time.Minute
)

type queueSyncState struct {
	synced          bool
	needsFull       bool
	usageOnly       bool
	catalogHash     string
	configGen       uint64
	controllerUID   types.UID
	scheduleName    string
	accountedAt     time.Time
	accountedAlloc  map[metrics.GPUUsageKey]int32
	billingSampleAt time.Time
}

// NamespaceQueueReconciler is the single controller projecting Kueue ClusterQueues,
// LocalQueues, ResourcePool allowlists, and Namespace admission default-queue/instance-type
// labels for both standalone Namespaces and Workspace-owned NamespaceQueues.
type NamespaceQueueReconciler struct {
	client.Client
	APIReader               client.Reader
	Config                  *platform.Loader
	Recorder                events.EventRecorder
	Catalog                 *ClusterHardwareCatalog
	Kueue                   bool
	ResourcePoolEnabled     bool
	PlatformNamespace       string
	AccountsNamespace       string
	ManagersNamespace       string
	MaxConcurrentReconciles int
	// BillingSampleInterval optionally overrides the steady-state requeue cadence
	// used to accrue spec.billing usage. Defaults to DefaultComputeAccountingInterval.
	BillingSampleInterval time.Duration
	// Now optionally overrides time.Now for QuotaSchedule and accounting evaluation.
	Now func() time.Time

	configGen atomic.Uint64
	stateMu   sync.Mutex
	syncState map[string]queueSyncState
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

func (r *NamespaceQueueReconciler) base() namespaceReconcilerBase {
	return namespaceReconcilerBase{
		Client:            r.Client,
		APIReader:         r.APIReader,
		Config:            r.Config,
		PlatformNamespace: r.PlatformNamespace,
		AccountsNamespace: r.AccountsNamespace,
		ManagersNamespace: r.ManagersNamespace,
	}
}

func (r *NamespaceQueueReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *NamespaceQueueReconciler) platformNamespace() string {
	b := r.base()
	return b.platformNamespace()
}

func (r *NamespaceQueueReconciler) platformConfig(ctx context.Context) (*platform.Config, error) {
	b := r.base()
	return b.platformConfig(ctx)
}

func controllerRefUID(obj client.Object) types.UID {
	if ref := metav1.GetControllerOf(obj); ref != nil {
		return ref.UID
	}
	return ""
}

func (r *NamespaceQueueReconciler) markNeedsFull(ns string) {
	if ns == "" {
		return
	}
	r.stateMu.Lock()
	if r.syncState == nil {
		r.syncState = map[string]queueSyncState{}
	}
	st := r.syncState[ns]
	st.needsFull = true
	st.usageOnly = false
	r.syncState[ns] = st
	r.stateMu.Unlock()
}

func (r *NamespaceQueueReconciler) markAllNeedsFull() {
	r.stateMu.Lock()
	for ns, st := range r.syncState {
		st.needsFull = true
		st.usageOnly = false
		r.syncState[ns] = st
	}
	r.stateMu.Unlock()
}

func (r *NamespaceQueueReconciler) markUsageOnly(ns string) {
	if ns == "" {
		return
	}
	r.stateMu.Lock()
	if st, ok := r.syncState[ns]; ok && st.synced && !st.needsFull {
		st.usageOnly = true
		r.syncState[ns] = st
	}
	r.stateMu.Unlock()
}

func (r *NamespaceQueueReconciler) clearSyncState(ns string) {
	r.stateMu.Lock()
	delete(r.syncState, ns)
	r.stateMu.Unlock()
}

func (r *NamespaceQueueReconciler) consumeUsageOnly(nq *v1.NamespaceQueue, scheduleName string) bool {
	if !r.Kueue || nq == nil || !nq.DeletionTimestamp.IsZero() ||
		nq.Status.ObservedGeneration != nq.Generation ||
		len(nq.Status.Queues) == 0 ||
		!meta.IsStatusConditionTrue(nq.Status.Conditions, v1.ConditionQueues) {
		return false
	}
	curCatalogHash := ""
	if r.Catalog != nil {
		curCatalogHash = r.Catalog.Hash()
	}
	curConfigGen := r.configGen.Load()
	curCtrlUID := controllerRefUID(nq)

	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	st, ok := r.syncState[nq.Name]
	if !ok || !st.synced || !st.usageOnly || st.needsFull {
		return false
	}
	if st.catalogHash != curCatalogHash || st.configGen != curConfigGen || st.controllerUID != curCtrlUID ||
		st.scheduleName != scheduleName {
		return false
	}
	st.usageOnly = false
	r.syncState[nq.Name] = st
	return true
}

func (r *NamespaceQueueReconciler) recordFullSync(
	nq *v1.NamespaceQueue, catalogHash string, cfgGen uint64, scheduleName string,
) {
	if nq == nil {
		return
	}
	r.stateMu.Lock()
	if r.syncState == nil {
		r.syncState = map[string]queueSyncState{}
	}
	st := r.syncState[nq.Name]
	st.synced = true
	st.needsFull = false
	st.usageOnly = false
	st.catalogHash = catalogHash
	st.configGen = cfgGen
	st.controllerUID = controllerRefUID(nq)
	st.scheduleName = scheduleName
	r.syncState[nq.Name] = st
	r.stateMu.Unlock()
}

func (r *NamespaceQueueReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	nq := &v1.NamespaceQueue{}
	if err := r.Get(ctx, req.NamespacedName, nq); err != nil {
		if apierrors.IsNotFound(err) {
			r.clearSyncState(req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	ns := nq.Name

	if !nq.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(nq, naming.FinalizerNamespaceQueue) {
			metrics.DeleteNamespaceQueue(ns)
			metrics.DeleteModularReady(naming.OwnerKindNamespaceQueue, ns)
			metrics.DeleteBudgetUtilization(queueMetricOwner(nq, ""))
			r.clearSyncState(ns)
			return ctrl.Result{}, nil
		}
		if err := r.cleanup(ctx, nq, ns, true); err != nil {
			return ctrl.Result{}, err
		}
		metrics.DeleteNamespaceQueue(ns)
		metrics.DeleteModularReady(naming.OwnerKindNamespaceQueue, ns)
		metrics.DeleteBudgetUtilization(queueMetricOwner(nq, ""))
		r.clearSyncState(ns)
		controllerutil.RemoveFinalizer(nq, naming.FinalizerNamespaceQueue)
		return ctrl.Result{}, r.Update(ctx, nq)
	}
	if controllerutil.AddFinalizer(nq, naming.FinalizerNamespaceQueue) {
		if err := r.Update(ctx, nq); err != nil {
			return ctrl.Result{}, err
		}
	}

	orig := nq.DeepCopy()
	now := r.now()
	activeSchedule := schedule.ActiveScheduleName(nq.Spec.Schedules, now)
	cfgGen := r.configGen.Load()
	cfg, err := r.platformConfig(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}

	if nq.Spec.Billing == nil && r.consumeUsageOnly(nq, activeSchedule) {
		if ok, uErr := r.reconcileUsageStatusOnly(ctx, nq, orig, cfg); uErr != nil {
			return ctrl.Result{}, uErr
		} else if ok {
			return ctrl.Result{RequeueAfter: r.nextRequeue(nq, now, false)}, nil
		}
	}

	nq.Status.ObservedGeneration = nq.Generation
	b := r.base()

	if b.isReservedOrSystemNamespace(ns, cfg) {
		setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
			reasonReservedNamespace, fmt.Sprintf("namespace %s is reserved by the platform", ns))
		observeNamespaceQueueMetrics(ns, nq, nil)
		r.clearSyncState(ns)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, nq, orig, &nq.Status, &orig.Status)
	}

	curNS, active, err := b.getActiveNamespace(ctx, ns)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !active {
		setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
			reasonNamespaceNotFound, fmt.Sprintf("namespace %s does not exist or is terminating", ns))
		observeNamespaceQueueMetrics(ns, nq, nil)
		r.clearSyncState(ns)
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
		r.clearSyncState(ns)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, nq, orig, &nq.Status, &orig.Status)
	}

	budgetSuspend, budgetPolicy := r.evaluateQueueBilling(nq, orig, wsName, now)
	effInput := nq
	if budgetSuspend {
		effCopy := nq.DeepCopy()
		effCopy.Spec.Suspend = true
		if budgetPolicy != "" {
			effCopy.Spec.SuspendPolicy = budgetPolicy
		}
		effInput = effCopy
	}

	nq.Status.ActiveSchedule = activeSchedule
	allocByFamilyQueue, catalogHash, err := r.reconcileQueuesWithMetrics(ctx, effInput, curNS, cfg, wsName, now)
	if effInput != nq {
		// Copy projected queue status fields back onto nq while preserving evaluated billing status/conditions.
		nq.Status.ClusterQueue = effInput.Status.ClusterQueue
		nq.Status.LocalQueue = effInput.Status.LocalQueue
		nq.Status.Queues = effInput.Status.Queues
		nq.Status.AllocatedGPUs = effInput.Status.AllocatedGPUs
		for _, c := range effInput.Status.Conditions {
			if c.Type != naming.ConditionBudgetWarning {
				meta.SetStatusCondition(&nq.Status.Conditions, c)
			}
		}
	}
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
	r.accountComputeGPU(ns, allocByFamilyQueue, now)
	r.emitQueueTransitionEvents(orig, nq, nil)

	if !meta.IsStatusConditionTrue(orig.Status.Conditions, v1.ConditionReady) &&
		meta.IsStatusConditionTrue(nq.Status.Conditions, v1.ConditionReady) {
		log.Info("Reconciled NamespaceQueue", "namespace", ns, "defaultQueue", nq.Status.LocalQueue)
	}
	if err := patchStatusIfChanged(ctx, r, nq, orig, &nq.Status, &orig.Status); err != nil {
		return ctrl.Result{}, err
	}
	if meta.IsStatusConditionTrue(nq.Status.Conditions, v1.ConditionQueues) {
		r.recordFullSync(nq, catalogHash, cfgGen, activeSchedule)
	}
	return ctrl.Result{RequeueAfter: r.nextRequeue(nq, now, budgetSuspend)}, nil
}

// nextRequeue returns the exact delay until the next QuotaSchedule transition,
// shortened to the GPU-second accrual / billing cadence while allocations or billing are active.
func (r *NamespaceQueueReconciler) nextRequeue(nq *v1.NamespaceQueue, now time.Time, budgetSuspended bool) time.Duration {
	var delay time.Duration
	if next, ok := schedule.NextTransition(nq.Spec.Schedules, now); ok {
		delay = next.Sub(now)
	}
	if len(nq.Status.AllocatedGPUs) > 0 &&
		(delay <= 0 || delay > DefaultComputeAccountingInterval) {
		delay = DefaultComputeAccountingInterval
	}
	if nq.Spec.Billing != nil && !nq.Spec.Suspend && !budgetSuspended {
		interval := r.billingSampleInterval()
		if delay <= 0 || delay > interval {
			delay = interval
		}
	}
	if delay > 0 && delay < time.Second {
		return time.Second
	}
	return delay
}

func (r *NamespaceQueueReconciler) billingSampleInterval() time.Duration {
	if r.BillingSampleInterval > 0 {
		return r.BillingSampleInterval
	}
	return DefaultComputeAccountingInterval
}

func queueMetricOwner(nq *v1.NamespaceQueue, wsName string) string {
	if wsName != "" {
		return wsName
	}
	if ref := metav1.GetControllerOf(nq); ref != nil && ref.Kind == naming.OwnerKindWorkspace && ref.Name != "" {
		return ref.Name
	}
	return nq.Name
}

func (r *NamespaceQueueReconciler) sampleQueueBillingUsage(
	nq *v1.NamespaceQueue, st *v1.WorkspaceBillingStatus, owner string, now time.Time,
) {
	r.stateMu.Lock()
	if r.syncState == nil {
		r.syncState = map[string]queueSyncState{}
	}
	qs := r.syncState[nq.Name]
	prev := qs.billingSampleAt
	qs.billingSampleAt = now
	r.syncState[nq.Name] = qs
	r.stateMu.Unlock()

	if prev.IsZero() || !now.After(prev) || len(nq.Status.AllocatedGPUs) == 0 {
		return
	}
	elapsedSec := now.Sub(prev).Seconds()
	usage := make(map[metrics.GPUUsageKey]int32, len(nq.Status.AllocatedGPUs))
	var totalGPUs int64
	for family, count := range nq.Status.AllocatedGPUs {
		if count <= 0 {
			continue
		}
		totalGPUs += int64(count)
		usage[metrics.GPUUsageKey{
			Family:     family,
			QueueClass: "OnDemand",
			CostCenter: nq.Spec.Billing.CostCenter,
		}] = count
	}
	if totalGPUs <= 0 {
		return
	}
	metrics.AddComputeGPUSeconds(owner, usage, elapsedSec)
	addedMilliHours := int64((float64(totalGPUs) * elapsedSec / 3600.0) * 1000.0)
	if addedMilliHours <= 0 {
		return
	}
	cur := int64(0)
	if st.ConsumedGPUHours != nil {
		cur = st.ConsumedGPUHours.MilliValue()
	}
	st.ConsumedGPUHours = resource.NewMilliQuantity(cur+addedMilliHours, resource.DecimalSI)
}

func (r *NamespaceQueueReconciler) evaluateQueueBilling(
	nq, orig *v1.NamespaceQueue, wsName string, now time.Time,
) (bool, v1.SuspendPolicy) {
	owner := queueMetricOwner(nq, wsName)
	if nq.Spec.Billing == nil {
		nq.Status.Billing = nil
		meta.RemoveStatusCondition(&nq.Status.Conditions, naming.ConditionBudgetWarning)
		metrics.DeleteBudgetUtilization(owner)
		r.stateMu.Lock()
		if qs, ok := r.syncState[nq.Name]; ok {
			qs.billingSampleAt = time.Time{}
			r.syncState[nq.Name] = qs
		}
		r.stateMu.Unlock()
		return false, ""
	}
	nowUTC := now.UTC()
	st := &v1.WorkspaceBillingStatus{}
	if nq.Status.Billing != nil {
		st = nq.Status.Billing.DeepCopy()
	}
	period := v1.BillingPeriodMonthly
	if nq.Spec.Billing.Budget != nil && nq.Spec.Billing.Budget.Period != "" {
		period = nq.Spec.Billing.Budget.Period
	}
	monthStart := time.Date(nowUTC.Year(), nowUTC.Month(), 1, 0, 0, 0, 0, time.UTC)
	if st.PeriodStart == nil || (period == v1.BillingPeriodMonthly && st.PeriodStart.UTC().Before(monthStart)) {
		ps := metav1.NewTime(monthStart)
		if period == v1.BillingPeriodTotal {
			ps = metav1.NewTime(nowUTC)
		}
		st.PeriodStart = &ps
		zero := resource.MustParse("0")
		st.ConsumedGPUHours = &zero
	}

	r.sampleQueueBillingUsage(nq, st, owner, nowUTC)

	budget := nq.Spec.Billing.Budget
	if budget == nil || budget.LimitGPUHours <= 0 {
		st.BudgetState = budgetStateWithin
		nq.Status.Billing = st
		meta.RemoveStatusCondition(&nq.Status.Conditions, naming.ConditionBudgetWarning)
		metrics.DeleteBudgetUtilization(owner)
		return false, ""
	}

	consumedHours := float64(0)
	if st.ConsumedGPUHours != nil {
		consumedHours = float64(st.ConsumedGPUHours.MilliValue()) / 1000.0
	}
	ratio := consumedHours / float64(budget.LimitGPUHours)
	metrics.ObserveBudgetUtilization(owner, ratio)

	warnPct := int32(80)
	if budget.WarningThresholdPercent != nil && *budget.WarningThresholdPercent > 0 {
		warnPct = *budget.WarningThresholdPercent
	}
	switch {
	case ratio >= 1.0:
		st.BudgetState = budgetStateExceeded
		meta.SetStatusCondition(&nq.Status.Conditions, metav1.Condition{
			Type: naming.ConditionBudgetWarning, Status: metav1.ConditionTrue,
			Reason:             budgetStateExceeded,
			Message:            fmt.Sprintf("consumed %.2f / %d GPU-hours (%.0f%%)", consumedHours, budget.LimitGPUHours, ratio*100),
			ObservedGeneration: nq.Generation,
		})
		if orig.Status.Billing == nil || orig.Status.Billing.BudgetState != budgetStateExceeded {
			recordEventf(r.Recorder, nq, corev1.EventTypeWarning, budgetStateExceeded, "Budget",
				"NamespaceQueue %s exceeded GPU-hour budget (%.2f / %d)", nq.Name, consumedHours, budget.LimitGPUHours)
		}
		nq.Status.Billing = st
		if budget.ExceededAction == v1.BudgetExceededSuspendHold {
			return true, v1.SuspendPolicyHold
		}
		if budget.ExceededAction == v1.BudgetExceededSuspendHoldAndDrain {
			return true, v1.SuspendPolicyHoldAndDrain
		}
		return false, ""
	case ratio*100 >= float64(warnPct):
		st.BudgetState = budgetStateWarning
		meta.SetStatusCondition(&nq.Status.Conditions, metav1.Condition{
			Type: naming.ConditionBudgetWarning, Status: metav1.ConditionTrue,
			Reason:             "BudgetWarning",
			Message:            fmt.Sprintf("consumed %.2f / %d GPU-hours (%.0f%%)", consumedHours, budget.LimitGPUHours, ratio*100),
			ObservedGeneration: nq.Generation,
		})
		if orig.Status.Billing == nil || orig.Status.Billing.BudgetState != budgetStateWarning {
			recordEventf(r.Recorder, nq, corev1.EventTypeWarning, "BudgetWarning", "Budget",
				"NamespaceQueue %s reached %.0f%% of GPU-hour budget", nq.Name, ratio*100)
		}
		nq.Status.Billing = st
		return false, ""
	default:
		st.BudgetState = budgetStateWithin
		meta.SetStatusCondition(&nq.Status.Conditions, metav1.Condition{
			Type: naming.ConditionBudgetWarning, Status: metav1.ConditionFalse,
			Reason:             budgetStateWithin,
			Message:            fmt.Sprintf("consumed %.2f / %d GPU-hours", consumedHours, budget.LimitGPUHours),
			ObservedGeneration: nq.Generation,
		})
		nq.Status.Billing = st
		return false, ""
	}
}

// accountComputeGPU accrues workspace_compute_gpu_seconds_total between reconciles
// using the allocation snapshot observed at the previous pass.
func (r *NamespaceQueueReconciler) accountComputeGPU(
	ns string, alloc map[metrics.QueueAllocKey]int32, now time.Time,
) {
	if ns == "" {
		return
	}
	r.stateMu.Lock()
	if r.syncState == nil {
		r.syncState = map[string]queueSyncState{}
	}
	st := r.syncState[ns]
	prevAt, prevAlloc := st.accountedAt, st.accountedAlloc
	st.accountedAt = now
	st.accountedAlloc = toGPUUsage(alloc)
	r.syncState[ns] = st
	r.stateMu.Unlock()

	if prevAt.IsZero() || !now.After(prevAt) || len(prevAlloc) == 0 {
		return
	}
	elapsed := now.Sub(prevAt)
	if elapsed > 24*time.Hour {
		// Cap manager downtime gaps so a long outage cannot fabricate billing data.
		elapsed = DefaultComputeAccountingInterval
	}
	metrics.AddComputeGPUSeconds(ns, prevAlloc, elapsed.Seconds())
}

func toGPUUsage(alloc map[metrics.QueueAllocKey]int32) map[metrics.GPUUsageKey]int32 {
	if len(alloc) == 0 {
		return nil
	}
	out := make(map[metrics.GPUUsageKey]int32, len(alloc))
	for key, count := range alloc {
		// NamespaceQueue showback carries no billing cost center; the label stays
		// empty so the series remains compatible with the per-Workspace series.
		out[metrics.GPUUsageKey{Family: key.Family, QueueClass: key.QueueClass}] = count
	}
	return out
}

// reconcileUsageStatusOnly refreshes AllocatedGPUs and Prometheus showback
// gauges directly from cached ClusterQueues without listing Nodes/Pools,
// recomputing capacity, or calling SSA Apply. Returns (false, nil) to fall
// back to a full reconcile if any projected ClusterQueue is missing.
func (r *NamespaceQueueReconciler) reconcileUsageStatusOnly(
	ctx context.Context,
	nq, orig *v1.NamespaceQueue,
	cfg *platform.Config,
) (bool, error) {
	var onDemandUsage map[string]int32
	allocByFamilyQueue := map[metrics.QueueAllocKey]int32{}
	updatedQueues := make([]v1.QueueStatus, len(nq.Status.Queues))
	copy(updatedQueues, nq.Status.Queues)

	for i := range updatedQueues {
		qs := &updatedQueues[i]
		cqName := qs.ClusterQueue
		if cqName == "" {
			cqName = naming.QueueClusterQueue(nq.Name, qs.Name)
		}
		var liveCQ unstructured.Unstructured
		liveCQ.SetGroupVersionKind(kf.ClusterQueueGVK)
		if err := r.Get(ctx, client.ObjectKey{Name: cqName}, &liveCQ); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		if sp, found, _ := unstructured.NestedString(liveCQ.Object, naming.KeySpec, keyStopPolicy); found {
			qs.State = kf.QueueState(sp)
		}
		usage := kf.ExtractClusterQueueFlavorUsageWithGPU(&liveCQ, cfg.GPU.ResourceNames...)
		if qs.Name == naming.OndemandQueueName {
			onDemandUsage = usage
		}
		for fam, count := range allocatedGPUsFromUsage(usage) {
			allocByFamilyQueue[metrics.QueueAllocKey{
				Family:     fam,
				QueueClass: qs.QueueClass,
			}] += count
		}
	}

	nq.Status.Queues = updatedQueues
	nq.Status.AllocatedGPUs = allocatedGPUsFromUsage(onDemandUsage)
	observeNamespaceQueueMetrics(nq.Name, nq, allocByFamilyQueue)
	r.accountComputeGPU(nq.Name, allocByFamilyQueue, r.now())
	if err := patchStatusIfChanged(ctx, r, nq, orig, &nq.Status, &orig.Status); err != nil {
		return false, err
	}
	return true, nil
}

func (r *NamespaceQueueReconciler) reconcileQueues(
	ctx context.Context,
	nq *v1.NamespaceQueue,
	curNS *corev1.Namespace,
	cfg *platform.Config,
	wsName string,
) error {
	_, _, err := r.reconcileQueuesWithMetrics(ctx, nq, curNS, cfg, wsName, r.now())
	return err
}

func (r *NamespaceQueueReconciler) loadHardwareContext(
	ctx context.Context,
	cfg *platform.Config,
) (
	capRes capacity.ClusterCapacityResult,
	pools []v1.ResourcePool,
	poolLookup func(string) bool,
	gpuResources []string,
	extraResources []string,
	catalogHash string,
	err error,
) {
	if snap := r.Catalog.Load(); snap != nil {
		return snap.CapacityResult, snap.Pools, snap.HasPool, snap.GPUResources, snap.RDMAResources, snap.CatalogHash, nil
	}

	var (
		nodeList corev1.NodeList
		poolList v1.ResourcePoolList
	)
	if err = r.List(ctx, &nodeList); err != nil {
		return capRes, nil, nil, nil, nil, "", fmt.Errorf("list nodes: %w", err)
	}
	if err = r.List(ctx, &poolList); err != nil && (r.ResourcePoolEnabled || !meta.IsNoMatchError(err)) {
		return capRes, nil, nil, nil, nil, "", fmt.Errorf("list resourcepools: %w", err)
	}
	pools = poolList.Items
	capRes = capacity.ComputeClusterCapacity(
		capacity.ClusterCapacityOptions{
			DefaultHotSpareNodes: cfg.DefaultHotSpareNodes,
			ComputeConfig:        cfg.Compute,
			GPUResources:         cfg.GPU.ResourceNames,
		},
		nodeList.Items, pools, nil,
	)
	gpuResources = instancetype.ClusterGPUResourceNames(nodeList.Items, cfg.GPU.ResourceNames)
	extraResources = instancetype.ClusterRDMAResourceNames(nodeList.Items, cfg.InstanceTypes.RDMA)
	return capRes, pools, nil, gpuResources, extraResources, "", nil
}

func (r *NamespaceQueueReconciler) reconcileQueuesWithMetrics(
	ctx context.Context,
	nq *v1.NamespaceQueue,
	curNS *corev1.Namespace,
	cfg *platform.Config,
	wsName string,
	now time.Time,
) (map[metrics.QueueAllocKey]int32, string, error) {
	ns := curNS.Name
	standalone := wsName == ""

	if !r.Kueue && !r.ResourcePoolEnabled {
		if len(nq.Spec.ResourcePools) > 0 {
			setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
				reasonResourcePoolOff, "spec.resourcePools requires the resource pool controller to be enabled")
			setQueueCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
				reasonResourcePoolOff, "spec.resourcePools requires the resource pool controller to be enabled")
			return nil, "", nil
		}
		// Clear stale Kueue labels on BOTH standalone and Workspace-owned NamespaceQueues.
		updates := map[string]string{
			naming.LabelDefaultInstanceType:        nq.Spec.DefaultInstanceType,
			naming.LabelDefaultQueue:               "",
			naming.LabelDefaultMaxExecTimeOnDemand: "",
			naming.LabelDefaultMaxExecTimeSpot:     "",
			naming.LabelKueueManaged:               "",
			naming.LabelDefaultJobTTL:              defaultJobTTLLabel(nq),
		}
		var annUpdates map[string]string
		if standalone {
			updates[naming.LabelWebhookMutate] = valueTrue
			applyStandaloneITPolicyUpdates(nq, curNS, updates, &annUpdates)
		}
		if err := patchNamespaceLabelsAndAnnotations(ctx, r.Client, curNS, updates, annUpdates); err != nil {
			return nil, "", fmt.Errorf("patch namespace %s queue labels: %w", ns, err)
		}
		nq.Status.ClusterQueue = ""
		nq.Status.LocalQueue = ""
		nq.Status.Queues = nil
		nq.Status.AllocatedGPUs = nil
		setQueueCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
			reasonDisabled, "kueue and resource pool controllers are disabled")
		setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionTrue,
			reasonDisabled, "kueue and resource pool controllers are disabled")
		return nil, "", nil
	}

	capRes, pools, hasPoolFn, gpuResources, extraResources, catalogHash, err := r.loadHardwareContext(ctx, cfg)
	if err != nil {
		return nil, "", err
	}

	var missing string
	if hasPoolFn != nil {
		for _, poolName := range nq.Spec.ResourcePools {
			if !hasPoolFn(poolName) {
				missing = poolName
				break
			}
		}
	} else {
		missing = firstMissingPool(nq.Spec.ResourcePools, pools)
	}
	if missing != "" {
		msg := fmt.Sprintf("resource pool %s does not exist", missing)
		setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse, reasonPoolNotFound, msg)
		setQueueCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse, reasonPoolNotFound, msg)
		return nil, catalogHash, nil
	}

	effNQ := effectiveQueueAt(nq, now)
	desired, err := capacity.BuildNamespaceQueues(effNQ, &capRes, pools, cfg.Compute)
	if err != nil {
		if errors.Is(err, capacity.ErrNoQueuesEnabled) {
			setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse, reasonNoQueuesEnabled, err.Error())
			setQueueCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse, reasonNoQueuesEnabled, err.Error())
			return nil, catalogHash, nil
		}
		return nil, catalogHash, err
	}

	defLQ := capacity.EffectiveDefaultQueue(effNQ, desired, cfg.Compute)
	defCQ := naming.QueueClusterQueue(ns, defLQ)
	nq.Status.LocalQueue = defLQ
	nq.Status.ClusterQueue = defCQ

	nsLabelUpdates := map[string]string{
		naming.LabelDefaultInstanceType: nq.Spec.DefaultInstanceType,
		naming.LabelDefaultJobTTL:       defaultJobTTLLabel(nq),
	}
	var nsAnnUpdates map[string]string
	if r.Kueue {
		odMaxExec, spotMaxExec := maxExecTimeLabels(nq)
		nsLabelUpdates[naming.LabelDefaultQueue] = defLQ
		nsLabelUpdates[naming.LabelDefaultMaxExecTimeOnDemand] = odMaxExec
		nsLabelUpdates[naming.LabelDefaultMaxExecTimeSpot] = spotMaxExec
		nsLabelUpdates[naming.LabelKueueManaged] = valueTrue
	} else {
		// When Kueue is disabled, never project Kueue-specific queue or max-exec-time labels.
		nsLabelUpdates[naming.LabelDefaultQueue] = ""
		nsLabelUpdates[naming.LabelDefaultMaxExecTimeOnDemand] = ""
		nsLabelUpdates[naming.LabelDefaultMaxExecTimeSpot] = ""
		nsLabelUpdates[naming.LabelKueueManaged] = ""
	}
	if standalone {
		nsLabelUpdates[naming.LabelWebhookMutate] = valueTrue
		applyStandaloneITPolicyUpdates(nq, curNS, nsLabelUpdates, &nsAnnUpdates)
	}
	if err := patchNamespaceLabelsAndAnnotations(ctx, r.Client, curNS, nsLabelUpdates, nsAnnUpdates); err != nil {
		return nil, catalogHash, fmt.Errorf("patch namespace %s queue labels: %w", ns, err)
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
		return nil, catalogHash, nil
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
			AdmissionChecks:            nq.Spec.AdmissionChecks,
			ExtraResources:             extraResources,
			GPUResources:               gpuResources,
			OwnerReferences:            ownerRefs,
		})
		if _, err := applyIfChanged(ctx, r.Client, cq); err != nil {
			return nil, catalogHash, fmt.Errorf("apply ClusterQueue %s: %w", cqName, err)
		}
		wantCQs[cqName] = true

		lq := kf.LocalQueue(ns, dq.Name, ownerRefs)
		if _, err := applyIfChanged(ctx, r.Client, lq); err != nil {
			return nil, catalogHash, fmt.Errorf("apply LocalQueue %s/%s: %w", ns, dq.Name, err)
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
		return nil, catalogHash, err
	}

	slices.SortFunc(liveQueues, func(a, b v1.QueueStatus) int { return cmp.Compare(a.Name, b.Name) })
	nq.Status.Queues = liveQueues
	nq.Status.AllocatedGPUs = allocatedGPUsFromUsage(onDemandUsage)

	msg := fmt.Sprintf("projected %d Kueue queue(s)", len(liveQueues))
	setQueueCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionTrue, reasonApplied, msg)
	setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionTrue, reasonApplied, msg)
	return allocByFamilyQueue, catalogHash, nil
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
	b := r.base()
	curNS, active, err := b.getActiveNamespace(ctx, ns)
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
		naming.LabelDefaultJobTTL:              "",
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

// defaultJobTTLLabel renders spec.defaultJobTTLSecondsAfterFinished as the
// zero-CRD Namespace label consumed by the Job mutating webhook.
func defaultJobTTLLabel(nq *v1.NamespaceQueue) string {
	if nq == nil || nq.Spec.DefaultJobTTLSecondsAfterFinished == nil {
		return ""
	}
	return strconv.FormatInt(int64(*nq.Spec.DefaultJobTTLSecondsAfterFinished), 10)
}

// effectiveQueueAt returns nq with its guarantees overlaid by the QuotaSchedule
// window active at now. It returns the original object untouched when no window
// applies, avoiding a per-reconcile deep copy on schedule-free namespaces.
func effectiveQueueAt(nq *v1.NamespaceQueue, now time.Time) *v1.NamespaceQueue {
	if nq == nil || len(nq.Spec.Schedules) == 0 {
		return nq
	}
	guarantees := capacity.EffectiveGuarantees(nq, now)
	if slices.Equal(guarantees, nq.Spec.Guarantees) {
		return nq
	}
	eff := nq.DeepCopy()
	eff.Spec.Guarantees = guarantees
	return eff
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

func (r *NamespaceQueueReconciler) clusterQueueWatchHandler() handler.EventHandler {
	driftPred := ownerKindPredicate(naming.OwnerKindNamespaceQueue)
	usagePred := clusterQueueUsagePredicate()
	enqueue := func(o client.Object, q workqueue.TypedRateLimitingInterface[reconcile.Request], usageOnly bool) {
		if o == nil {
			return
		}
		ns := o.GetLabels()[naming.LabelQueueNamespace]
		if ns == "" {
			return
		}
		if usageOnly {
			r.markUsageOnly(ns)
		} else {
			r.markNeedsFull(ns)
		}
		q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: ns}})
	}
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if driftPred.Create(e) {
				enqueue(e.Object, q, false)
			}
		},
		DeleteFunc: func(_ context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if driftPred.Delete(e) {
				enqueue(e.Object, q, false)
			}
		},
		UpdateFunc: func(_ context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if driftPred.Update(e) {
				enqueue(e.ObjectNew, q, false)
				return
			}
			if usagePred.Update(e) {
				enqueue(e.ObjectNew, q, true)
			}
		},
	}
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
	enqueueAllFull := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		r.markAllNeedsFull()
		return allQueues(ctx)
	})
	configChanged := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		if r.Config != nil {
			r.Config.Invalidate()
		}
		r.configGen.Add(1)
		r.markAllNeedsFull()
		return allQueues(ctx)
	})
	byNamespaceFull := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		if o.GetName() == "" {
			return nil
		}
		r.markNeedsFull(o.GetName())
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: o.GetName()}}}
	})
	byQueueNamespaceFull := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		if ns := o.GetLabels()[naming.LabelQueueNamespace]; ns != "" {
			r.markNeedsFull(ns)
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: ns}}}
		}
		return nil
	})
	ownedByQueue := builder.WithPredicates(ownerKindPredicate(naming.OwnerKindNamespaceQueue))

	b := ctrl.NewControllerManagedBy(mgr).
		For(&v1.NamespaceQueue{}, builder.WithPredicates(childSpecOrOwnershipPredicate)).
		Watches(&corev1.Namespace{}, byNamespaceFull, builder.WithPredicates(namespaceRelevantPredicate)).
		Watches(&corev1.ConfigMap{}, configChanged, builder.WithPredicates(predicate.NewPredicateFuncs(func(o client.Object) bool {
			return o.GetNamespace() == r.platformNamespace() && o.GetName() == platform.ConfigMapName
		}))).
		WithOptions(controllerOptions(r.MaxConcurrentReconciles))
	if r.Kueue {
		lq := &unstructured.Unstructured{}
		lq.SetGroupVersionKind(kf.LocalQueueGVK)
		cq := &unstructured.Unstructured{}
		cq.SetGroupVersionKind(kf.ClusterQueueGVK)
		b = b.Watches(lq, byQueueNamespaceFull, ownedByQueue).
			Watches(cq, r.clusterQueueWatchHandler())
	}
	if r.Catalog != nil {
		b = b.WatchesRawSource(source.Channel(r.Catalog.Subscribe(), enqueueAllFull))
	} else {
		if r.ResourcePoolEnabled {
			b = b.Watches(&v1.ResourcePool{}, enqueueAllFull, builder.WithPredicates(predicate.GenerationChangedPredicate{}))
		}
		if r.ResourcePoolEnabled || r.Kueue {
			b = b.Watches(&corev1.Node{}, enqueueAllFull, builder.WithPredicates(nodeHardwareChangedPredicate()))
		}
	}
	return b.Named("namespacequeue").Complete(r)
}
