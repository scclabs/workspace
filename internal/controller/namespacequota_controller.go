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

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// NamespaceQuotaReconciler attaches a ResourceQuota and StorageClass allowlist
// to a Kubernetes Namespace matching metadata.name (both standalone and Workspace-owned).
type NamespaceQuotaReconciler struct {
	client.Client
	APIReader               client.Reader
	Config                  *platform.Loader
	PlatformNamespace       string
	AccountsNamespace       string
	ManagersNamespace       string
	MaxConcurrentReconciles int
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespacequotas,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespacequotas/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespacequotas/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=resourcequotas,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch
// +kubebuilder:rbac:groups=storage.k8s.io,resources=storageclasses,verbs=get;list;watch

func (r *NamespaceQuotaReconciler) apiReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *NamespaceQuotaReconciler) platformNamespace() string {
	if ns := strings.TrimSpace(r.PlatformNamespace); ns != "" {
		return ns
	}
	return platform.Namespace()
}

func (r *NamespaceQuotaReconciler) accountsNamespace() string {
	if ns := strings.TrimSpace(r.AccountsNamespace); ns != "" {
		return ns
	}
	return naming.AccountsNamespace
}

func (r *NamespaceQuotaReconciler) managersNamespace() string {
	if ns := strings.TrimSpace(r.ManagersNamespace); ns != "" {
		return ns
	}
	return naming.ManagersNamespace
}

func (r *NamespaceQuotaReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	nq := &v1.NamespaceQuota{}
	if err := r.Get(ctx, req.NamespacedName, nq); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ns := nq.Name

	if !nq.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(nq, naming.FinalizerNamespaceQuota) {
			return ctrl.Result{}, nil
		}
		if err := r.deleteQuota(ctx, ns); err != nil {
			return ctrl.Result{}, err
		}
		controllerutil.RemoveFinalizer(nq, naming.FinalizerNamespaceQuota)
		return ctrl.Result{}, r.Update(ctx, nq)
	}
	if controllerutil.AddFinalizer(nq, naming.FinalizerNamespaceQuota) {
		if err := r.Update(ctx, nq); err != nil {
			return ctrl.Result{}, err
		}
	}

	orig := nq.DeepCopy()
	nq.Status.ObservedGeneration = nq.Generation

	var cfg *platform.Config
	if r.Config != nil {
		var cfgErr error
		cfg, cfgErr = r.Config.Get(ctx)
		if cfgErr != nil {
			return ctrl.Result{}, cfgErr
		}
	}

	if isReservedOrSystemNamespace(ns, r.platformNamespace(), r.accountsNamespace(), r.managersNamespace(), cfg) {
		setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
			reasonReservedNamespace, fmt.Sprintf("namespace %s is reserved by the platform", ns))
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, nq, orig, &nq.Status, &orig.Status)
	}

	curNS, active, err := getActiveNamespace(ctx, r.apiReader(), ns)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !active {
		setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
			reasonNamespaceNotFound, fmt.Sprintf("namespace %s does not exist or is terminating", ns))
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, nq, orig, &nq.Status, &orig.Status)
	}

	wsName := curNS.Labels[naming.LabelWorkspace]
	if wsName != "" && !ownedByWorkspace(nq, wsName) {
		if err := r.deleteQuota(ctx, ns); err != nil {
			return ctrl.Result{}, err
		}
		setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
			reasonManagedByWorkspace, fmt.Sprintf("namespace %s is managed by Workspace %s", ns, wsName))
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, nq, orig, &nq.Status, &orig.Status)
	}

	var defaults *platform.DefaultQuota
	if nq.Spec.ApplyPlatformDefaults && cfg != nil {
		defaults = &cfg.DefaultQuota
	}

	var storageClasses []string
	if len(nq.Spec.StoragePools) > 0 {
		storageClasses, err = listStorageClassNames(ctx, r.Client)
		if err != nil {
			setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
				"ApplyFailed", err.Error())
			_ = patchStatusIfChanged(ctx, r, nq, orig, &nq.Status, &orig.Status)
			return ctrl.Result{}, err
		}
	}

	rq := buildResourceQuota(
		nq.Spec.Quota, nq.Spec.Suspend, nq.Spec.StoragePools, ns,
		naming.NamespaceResourceQuotaName, ownerLabels(naming.OwnerKindNamespaceQuota), storageClasses, defaults,
	)
	if rq == nil {
		if err := r.deleteQuota(ctx, ns); err != nil {
			return ctrl.Result{}, err
		}
		setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionTrue,
			"NoCapsConfigured", "no pod or storage caps configured")
	} else {
		if err := apply(ctx, r.Client, rq); err != nil {
			setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionFalse,
				"ApplyFailed", err.Error())
			_ = patchStatusIfChanged(ctx, r, nq, orig, &nq.Status, &orig.Status)
			return ctrl.Result{}, fmt.Errorf("apply ResourceQuota: %w", err)
		}
		setReadyCondition(&nq.Status.Conditions, nq.Generation, metav1.ConditionTrue,
			reasonApplied, "resource quota is current")
	}

	if !meta.IsStatusConditionTrue(orig.Status.Conditions, v1.ConditionReady) {
		log.Info("Reconciled NamespaceQuota", "namespace", ns)
	}
	return ctrl.Result{}, patchStatusIfChanged(ctx, r, nq, orig, &nq.Status, &orig.Status)
}

func (r *NamespaceQuotaReconciler) deleteQuota(ctx context.Context, ns string) error {
	return client.IgnoreNotFound(r.Delete(ctx, &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: naming.NamespaceResourceQuotaName, Namespace: ns},
	}))
}

func (r *NamespaceQuotaReconciler) SetupWithManager(mgr ctrl.Manager) error {
	allQuotas := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		list := &v1.NamespaceQuotaList{}
		if err := mgr.GetClient().List(ctx, list); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: list.Items[i].Name}})
		}
		return out
	})
	configChanged := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		if r.Config != nil {
			r.Config.Invalidate()
		}
		list := &v1.NamespaceQuotaList{}
		if err := mgr.GetClient().List(ctx, list); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: list.Items[i].Name}})
		}
		return out
	})
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.NamespaceQuota{}, builder.WithPredicates(childSpecOrOwnershipPredicate)).
		Watches(&corev1.Namespace{}, byNamespaceName(), builder.WithPredicates(namespaceRelevantPredicate)).
		Watches(&corev1.ResourceQuota{},
			byOwnerKindNamespace(naming.OwnerKindNamespaceQuota),
			builder.WithPredicates(ownerKindPredicate(naming.OwnerKindNamespaceQuota))).
		Watches(&storagev1.StorageClass{}, allQuotas, builder.WithPredicates(storageClassAddedOrRemoved)).
		Watches(&corev1.ConfigMap{}, configChanged, builder.WithPredicates(predicate.NewPredicateFuncs(func(o client.Object) bool {
			return o.GetNamespace() == r.platformNamespace() && o.GetName() == platform.ConfigMapName
		}))).
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("namespacequota").
		Complete(r)
}
