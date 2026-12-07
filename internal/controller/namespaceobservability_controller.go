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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// NamespaceObservabilityReconciler projects namespace-scoped Prometheus and
// Grafana URLs from the platform ConfigMap and optional MetricsTenant status
// into NamespaceObservability status.
type NamespaceObservabilityReconciler struct {
	client.Client
	APIReader               client.Reader
	RESTMapper              meta.RESTMapper
	Config                  *platform.Loader
	Recorder                events.EventRecorder
	PlatformNamespace       string
	AccountsNamespace       string
	ManagersNamespace       string
	MaxConcurrentReconciles int

	metricsTenantWatched bool
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespaceobservabilities,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespaceobservabilities/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=obs.scclabs.dev,resources=metricstenants,verbs=get;list;watch;create;update;patch

func (r *NamespaceObservabilityReconciler) base() namespaceReconcilerBase {
	return namespaceReconcilerBase{
		Client:            r.Client,
		APIReader:         r.APIReader,
		Config:            r.Config,
		PlatformNamespace: r.PlatformNamespace,
		AccountsNamespace: r.AccountsNamespace,
		ManagersNamespace: r.ManagersNamespace,
	}
}

func (r *NamespaceObservabilityReconciler) restMapper() meta.RESTMapper {
	if r.RESTMapper != nil {
		return r.RESTMapper
	}
	if r.Client != nil {
		return r.Client.RESTMapper()
	}
	return nil
}

func (r *NamespaceObservabilityReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	b := r.base()
	no := &v1.NamespaceObservability{}
	if err := r.Get(ctx, req.NamespacedName, no); err != nil {
		if apierrors.IsNotFound(err) {
			metrics.DeleteModularReady(naming.OwnerKindNamespaceObservability, req.Namespace)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	ns := no.Namespace
	orig := no.DeepCopy()
	no.Status.ObservedGeneration = no.Generation

	cfg, err := b.platformConfig(ctx)
	if err != nil {
		metrics.ObserveModularReady(naming.OwnerKindNamespaceObservability, ns, false)
		return ctrl.Result{}, err
	}

	if b.isReservedOrSystemNamespace(ns, cfg) {
		no.Status.Phase = registryPhaseConflict
		no.Status.WorkspaceObservabilityStatus = v1.WorkspaceObservabilityStatus{}
		setReadyCondition(&no.Status.Conditions, no.Generation, metav1.ConditionFalse,
			reasonReservedNamespace, fmt.Sprintf("namespace %s is reserved by the platform", ns))
		if conditionReason(orig.Status.Conditions, v1.ConditionReady) != reasonReservedNamespace {
			recordEventf(r.Recorder, no, corev1.EventTypeWarning, reasonReservedNamespace, "Validate",
				"Namespace %s is reserved by the platform", ns)
		}
		metrics.ObserveModularReady(naming.OwnerKindNamespaceObservability, ns, false)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, no, orig, &no.Status, &orig.Status)
	}

	curNS, active, err := b.getActiveNamespace(ctx, ns)
	if err != nil {
		metrics.ObserveModularReady(naming.OwnerKindNamespaceObservability, ns, false)
		return ctrl.Result{}, err
	}
	if !active {
		no.Status.Phase = registryPhaseDisabled
		no.Status.WorkspaceObservabilityStatus = v1.WorkspaceObservabilityStatus{}
		setReadyCondition(&no.Status.Conditions, no.Generation, metav1.ConditionFalse,
			reasonNamespaceNotFound, fmt.Sprintf("namespace %s does not exist or is terminating", ns))
		metrics.ObserveModularReady(naming.OwnerKindNamespaceObservability, ns, false)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, no, orig, &no.Status, &orig.Status)
	}

	if cfg.Integrations.MetricsTenant {
		if patchErr := patchNamespaceLabel(ctx, r.Client, curNS, naming.LabelObservabilityEnabled, valueTrue); patchErr != nil && !apierrors.IsForbidden(patchErr) {
			metrics.ObserveModularReady(naming.OwnerKindNamespaceObservability, ns, false)
			return ctrl.Result{}, patchErr
		}
	}

	mtReader := b.apiReader()
	if r.metricsTenantWatched {
		mtReader = r.Client
	}
	mapper := r.restMapper()
	if err := ensureMetricsTenantForObservability(ctx, r.Client, mtReader, mapper, cfg, no); err != nil {
		metrics.ObserveModularReady(naming.OwnerKindNamespaceObservability, ns, false)
		return ctrl.Result{}, err
	}

	obs, _, err := projectObservabilityStatus(ctx, mtReader, mapper, cfg, ns)
	if err != nil {
		metrics.ObserveModularReady(naming.OwnerKindNamespaceObservability, ns, false)
		return ctrl.Result{}, err
	}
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
	ready := meta.IsStatusConditionTrue(no.Status.Conditions, v1.ConditionReady)
	metrics.ObserveModularReady(naming.OwnerKindNamespaceObservability, ns, ready)
	if !meta.IsStatusConditionTrue(orig.Status.Conditions, v1.ConditionReady) && ready {
		log.Info("Reconciled NamespaceObservability", "namespace", ns, "phase", no.Status.Phase)
	}
	return ctrl.Result{}, patchStatusIfChanged(ctx, r, no, orig, &no.Status, &orig.Status)
}

func (r *NamespaceObservabilityReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.RESTMapper == nil {
		r.RESTMapper = mgr.GetRESTMapper()
	}
	b := r.base()
	platformNS := b.platformNamespace()
	allObs := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		if r.Config != nil {
			r.Config.Invalidate()
		}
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
	byNamespace := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		if o.GetName() == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: o.GetName(), Name: singletonCRName}}}
	})
	cb := ctrl.NewControllerManagedBy(mgr).
		For(&v1.NamespaceObservability{}, builder.WithPredicates(specOrDeletionPredicate)).
		Watches(&corev1.Namespace{}, byNamespace, builder.WithPredicates(namespaceRelevantPredicate)).
		Watches(&corev1.ConfigMap{}, allObs, builder.WithPredicates(predicate.NewPredicateFuncs(func(o client.Object) bool {
			return o.GetNamespace() == platformNS && o.GetName() == platform.ConfigMapName
		})))

	if initCfg, err := platform.Load(context.Background(), mgr.GetAPIReader(), platformNS); err == nil &&
		initCfg != nil && initCfg.Integrations.MetricsTenant && metricsTenantInstalled(r.restMapper()) {
		byMetricsTenant := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
			if o.GetNamespace() == "" {
				return nil
			}
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: o.GetNamespace(), Name: singletonCRName}}}
		})
		cb = cb.Watches(metricsTenantObject(), byMetricsTenant, builder.WithPredicates(metricsTenantPredicate(true)))
		r.metricsTenantWatched = true
	}

	return cb.
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("namespaceobservability").
		Complete(r)
}
