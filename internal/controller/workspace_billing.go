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
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
)

func (r *WorkspaceReconciler) clearBillingSample(name string) {
	r.stateMu.Lock()
	delete(r.billingSampleAt, name)
	r.stateMu.Unlock()
}

const (
	budgetStateWithin   = "WithinBudget"
	budgetStateWarning  = "Warning"
	budgetStateExceeded = "Exceeded"
)

func (r *WorkspaceReconciler) sampleBillingUsage(ws *v1.Workspace, st *v1.WorkspaceBillingStatus, now time.Time) {
	r.stateMu.Lock()
	if r.billingSampleAt == nil {
		r.billingSampleAt = make(map[string]time.Time)
	}
	prev, hasPrev := r.billingSampleAt[ws.Name]
	r.billingSampleAt[ws.Name] = now
	r.stateMu.Unlock()

	if !hasPrev || !now.After(prev) || len(ws.Status.AllocatedGPUs) == 0 {
		return
	}
	elapsedSec := now.Sub(prev).Seconds()
	usage := make(map[metrics.GPUUsageKey]int32, len(ws.Status.AllocatedGPUs))
	var totalGPUs int64
	for family, count := range ws.Status.AllocatedGPUs {
		if count <= 0 {
			continue
		}
		totalGPUs += int64(count)
		usage[metrics.GPUUsageKey{
			Family:     family,
			QueueClass: "OnDemand",
			CostCenter: ws.Spec.Billing.CostCenter,
		}] = count
	}
	if totalGPUs <= 0 {
		return
	}
	metrics.AddComputeGPUSeconds(ws.Name, usage, elapsedSec)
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

func (r *WorkspaceReconciler) evaluateWorkspaceBilling(ws, orig *v1.Workspace) (bool, v1.SuspendPolicy) {
	if ws.Spec.Billing == nil {
		ws.Status.Billing = nil
		meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionBudgetWarning)
		metrics.DeleteBudgetUtilization(ws.Name)
		r.clearBillingSample(ws.Name)
		return false, ""
	}
	now := r.now().UTC()
	st := &v1.WorkspaceBillingStatus{}
	if ws.Status.Billing != nil {
		st = ws.Status.Billing.DeepCopy()
	}
	period := v1.BillingPeriodMonthly
	if ws.Spec.Billing.Budget != nil && ws.Spec.Billing.Budget.Period != "" {
		period = ws.Spec.Billing.Budget.Period
	}
	monthStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	if st.PeriodStart == nil || (period == v1.BillingPeriodMonthly && st.PeriodStart.UTC().Before(monthStart)) {
		ps := metav1.NewTime(monthStart)
		if period == v1.BillingPeriodTotal {
			ps = metav1.NewTime(now)
		}
		st.PeriodStart = &ps
		zero := resource.MustParse("0")
		st.ConsumedGPUHours = &zero
	}

	r.sampleBillingUsage(ws, st, now)

	budget := ws.Spec.Billing.Budget
	if budget == nil || budget.LimitGPUHours <= 0 {
		st.BudgetState = budgetStateWithin
		ws.Status.Billing = st
		meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionBudgetWarning)
		metrics.DeleteBudgetUtilization(ws.Name)
		return false, ""
	}
	return r.applyBudgetThresholds(ws, orig, st, budget)
}

func (r *WorkspaceReconciler) applyBudgetThresholds(
	ws, orig *v1.Workspace, st *v1.WorkspaceBillingStatus, budget *v1.WorkspaceBudgetSpec,
) (bool, v1.SuspendPolicy) {
	consumedHours := float64(0)
	if st.ConsumedGPUHours != nil {
		consumedHours = float64(st.ConsumedGPUHours.MilliValue()) / 1000.0
	}
	ratio := consumedHours / float64(budget.LimitGPUHours)
	metrics.ObserveBudgetUtilization(ws.Name, ratio)

	warnPct := int32(80)
	if budget.WarningThresholdPercent != nil && *budget.WarningThresholdPercent > 0 {
		warnPct = *budget.WarningThresholdPercent
	}
	switch {
	case ratio >= 1.0:
		st.BudgetState = budgetStateExceeded
		setCondition(ws, naming.ConditionBudgetWarning, metav1.ConditionTrue, budgetStateExceeded,
			fmt.Sprintf("consumed %.2f / %d GPU-hours (%.0f%%)", consumedHours, budget.LimitGPUHours, ratio*100))
		if orig.Status.Billing == nil || orig.Status.Billing.BudgetState != budgetStateExceeded {
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, budgetStateExceeded, "Budget",
				"Workspace %s exceeded GPU-hour budget (%.2f / %d)", ws.Name, consumedHours, budget.LimitGPUHours)
		}
		ws.Status.Billing = st
		if budget.ExceededAction == v1.BudgetExceededSuspendHold {
			return true, v1.SuspendPolicyHold
		}
		if budget.ExceededAction == v1.BudgetExceededSuspendHoldAndDrain {
			return true, v1.SuspendPolicyHoldAndDrain
		}
		return false, ""
	case ratio*100 >= float64(warnPct):
		st.BudgetState = budgetStateWarning
		setCondition(ws, naming.ConditionBudgetWarning, metav1.ConditionTrue, "BudgetWarning",
			fmt.Sprintf("consumed %.2f / %d GPU-hours (%.0f%%)", consumedHours, budget.LimitGPUHours, ratio*100))
		if orig.Status.Billing == nil || orig.Status.Billing.BudgetState != budgetStateWarning {
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, "BudgetWarning", "Budget",
				"Workspace %s reached %.0f%% of GPU-hour budget", ws.Name, ratio*100)
		}
		ws.Status.Billing = st
		return false, ""
	default:
		st.BudgetState = budgetStateWithin
		setCondition(ws, naming.ConditionBudgetWarning, metav1.ConditionFalse, budgetStateWithin,
			fmt.Sprintf("consumed %.2f / %d GPU-hours", consumedHours, budget.LimitGPUHours))
		ws.Status.Billing = st
		return false, ""
	}
}

// defaultBillingSampleInterval is the steady-state cadence at which a Running
// Workspace with spec.billing is requeued so AllocatedGPUs are resampled.
const defaultBillingSampleInterval = time.Minute

// billingSampleInterval returns the configured billing resampling cadence.
func (r *WorkspaceReconciler) billingSampleInterval() time.Duration {
	if r.BillingSampleInterval > 0 {
		return r.BillingSampleInterval
	}
	return defaultBillingSampleInterval
}

// billingRequeueAfter bounds the next reconcile for a Running Workspace with
// spec.billing. Without it, ConsumedGPUHours only accrues when an unrelated
// watch event arrives, so steady-state usage is under-counted and budget
// circuit breakers trip late.
func (r *WorkspaceReconciler) billingRequeueAfter(ws *v1.Workspace, suspended bool) time.Duration {
	if ws == nil || ws.Spec.Billing == nil || suspended || ws.Status.Phase != phaseRunning {
		return 0
	}
	return r.billingSampleInterval()
}
