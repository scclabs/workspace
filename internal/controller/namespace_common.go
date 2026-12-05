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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

const (
	rbacAPIVersion           = "rbac.authorization.k8s.io/v1"
	reasonReservedNamespace  = "ReservedNamespace"
	reasonNamespaceNotFound  = "NamespaceNotFound"
	reasonManagedByWorkspace = "ManagedByWorkspace"
	reasonAccessNotEnabled   = "AccessNotEnabled"
	reasonApplied            = "Applied"
	reasonDisabled           = "Disabled"
	singletonCRName          = "default"
)

func setReadyCondition(conds *[]metav1.Condition, gen int64, status metav1.ConditionStatus, reason, msg string) {
	meta.SetStatusCondition(conds, metav1.Condition{
		Type:               v1alpha1.ConditionReady,
		Status:             status,
		Reason:             reason,
		Message:            msg,
		ObservedGeneration: gen,
	})
}

func getActiveNamespace(ctx context.Context, r client.Reader, name string) (*corev1.Namespace, bool, error) {
	ns := &corev1.Namespace{}
	if err := r.Get(ctx, types.NamespacedName{Name: name}, ns); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if !ns.DeletionTimestamp.IsZero() {
		return ns, false, nil
	}
	return ns, true, nil
}

func patchNamespaceLabel(ctx context.Context, c client.Client, cur *corev1.Namespace, key, val string) error {
	if val == "" {
		if _, exists := cur.Labels[key]; !exists {
			return nil
		}
		orig := cur.DeepCopy()
		delete(cur.Labels, key)
		return client.IgnoreNotFound(c.Patch(ctx, cur, client.MergeFrom(orig)))
	}
	if cur.Labels[key] == val {
		return nil
	}
	orig := cur.DeepCopy()
	if cur.Labels == nil {
		cur.Labels = map[string]string{}
	}
	cur.Labels[key] = val
	return c.Patch(ctx, cur, client.MergeFrom(orig))
}

func byNamespaceName() handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		if o.GetName() == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: o.GetName()}}}
	})
}

func byOwnerKindNamespace(kind string) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		if o.GetLabels()[naming.LabelOwnerKind] == kind && o.GetNamespace() != "" {
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: o.GetNamespace()}}}
		}
		return nil
	})
}

func ownerKindPredicate(kind string) predicate.Predicate {
	return predicate.NewPredicateFuncs(func(o client.Object) bool {
		return o.GetLabels()[naming.LabelOwnerKind] == kind
	})
}
