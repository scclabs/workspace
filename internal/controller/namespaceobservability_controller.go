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
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/platform"
)

// NamespaceObservabilityReconciler projects namespace-scoped Prometheus and
// Grafana URLs from the platform ConfigMap into NamespaceObservability status.
type NamespaceObservabilityReconciler struct {
	client.Client
	Config *platform.Loader
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespaceobservabilities,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespaceobservabilities/status,verbs=get;update;patch

func (r *NamespaceObservabilityReconciler) platformNamespace() string {
	if r.Config != nil && strings.TrimSpace(r.Config.Namespace) != "" {
		return strings.TrimSpace(r.Config.Namespace)
	}
	return platform.Namespace()
}

func (r *NamespaceObservabilityReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	no := &v1.NamespaceObservability{}
	if err := r.Get(ctx, req.NamespacedName, no); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	cfg, err := r.Config.Get(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}

	orig := no.DeepCopy()
	no.Status.ObservedGeneration = no.Generation

	obs := observabilityStatus(cfg, no.Namespace)
	if obs == nil {
		no.Status.Phase = registryPhaseDisabled
		no.Status.WorkspaceObservabilityStatus = v1.WorkspaceObservabilityStatus{}
		setReadyCondition(&no.Status.Conditions, no.Generation, metav1.ConditionTrue,
			reasonDisabled, "platform observability endpoints are not configured")
	} else {
		no.Status.Phase = registryPhaseReady
		no.Status.WorkspaceObservabilityStatus = *obs
		setReadyCondition(&no.Status.Conditions, no.Generation, metav1.ConditionTrue,
			registryPhaseReady, "observability endpoints published")
	}
	return ctrl.Result{}, r.Status().Patch(ctx, no, statusPatch(orig))
}

func (r *NamespaceObservabilityReconciler) SetupWithManager(mgr ctrl.Manager) error {
	allObs := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		r.Config.Invalidate()
		list := &v1.NamespaceObservabilityList{}
		if err := mgr.GetClient().List(ctx, list); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: list.Items[i].Namespace,
				Name:      list.Items[i].Name,
			}})
		}
		return out
	})
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.NamespaceObservability{}).
		Watches(&corev1.ConfigMap{}, allObs, builder.WithPredicates(predicate.NewPredicateFuncs(func(o client.Object) bool {
			return o.GetNamespace() == r.platformNamespace() && o.GetName() == platform.ConfigMapName
		}))).
		Named("namespaceobservability").
		Complete(r)
}
