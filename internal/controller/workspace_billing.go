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
	"time"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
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
// spec.billing. Retained for backward compatibility with existing unit tests;
// steady-state billing accrual now runs inside NamespaceQueueReconciler.
func (r *WorkspaceReconciler) billingRequeueAfter(ws *v1.Workspace, suspended bool) time.Duration {
	if ws == nil || ws.Spec.Billing == nil || suspended || ws.Status.Phase != phaseRunning {
		return 0
	}
	return r.billingSampleInterval()
}
