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
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
)

const (
	phaseReady   = "Ready"
	phaseInvalid = "Invalid"
)

// InstanceTypeReconciler validates InstanceType flavor specifications and
// publishes Ready/Invalid verdicts on status without churn from Pod scheduling.
type InstanceTypeReconciler struct {
	client.Client
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=instancetypes,verbs=get;list;watch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=instancetypes/status,verbs=get;update;patch

// SetupWithManager registers the InstanceType validation controller.
func (r *InstanceTypeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	needsValidation := predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return true },
		DeleteFunc: func(event.DeleteEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			o, n := e.ObjectOld.(*v1.InstanceType), e.ObjectNew.(*v1.InstanceType)
			return o.Generation != n.Generation || n.Status.Phase == ""
		},
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.InstanceType{}, builder.WithPredicates(needsValidation)).
		Named("instancetype").
		Complete(r)
}

// Reconcile validates the flavor and publishes the verdict on its status.
func (r *InstanceTypeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var it v1.InstanceType
	if err := r.Get(ctx, req.NamespacedName, &it); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	base := it.DeepCopy()

	problems := instancetype.Validate(&it)
	status := metav1.ConditionTrue
	reason := "Valid"
	message := "flavor converts to a pod spec"
	phase := phaseReady
	if len(problems) > 0 {
		status = metav1.ConditionFalse
		reason = "InvalidSpec"
		message = strings.Join(problems, "; ")
		phase = phaseInvalid
	}

	changed := it.Status.Phase != phase || it.Status.ObservedGeneration != it.Generation
	if setStatusCondition(&it.Status.Conditions, metav1.Condition{
		Type:               v1.ConditionValid,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: it.Generation,
	}) {
		changed = true
	}
	it.Status.Phase = phase
	it.Status.ObservedGeneration = it.Generation

	if !changed {
		return ctrl.Result{}, nil
	}
	if err := r.Status().Patch(ctx, &it, client.MergeFrom(base)); err != nil {
		return ctrl.Result{}, fmt.Errorf("patch instancetype status: %w", err)
	}
	return ctrl.Result{}, nil
}
