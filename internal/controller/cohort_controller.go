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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/capacity"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// CohortProjectionReconciler computes cluster-wide N+1 hot-spare capacity across
// Nodes, ResourcePools, and NamespaceQueues (the single source of truth for
// guaranteed quotas), and projects single-tier hardware-family Kueue ResourceFlavors
// plus the single cluster root Cohort ("root-gpu-pool").
type CohortProjectionReconciler struct {
	client.Client
	Config *platform.Loader
}

// +kubebuilder:rbac:groups="",resources=nodes;configmaps,verbs=get;list;watch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=resourcepools;namespacequeues,verbs=get;list;watch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=resourceflavors;cohorts,verbs=get;list;watch;create;update;patch;delete

func (r *CohortProjectionReconciler) platformNamespace() string {
	if r.Config != nil && r.Config.Namespace != "" {
		return r.Config.Namespace
	}
	return platform.DefaultNamespace
}

// SetupWithManager registers the cohort projection reconciler.
func (r *CohortProjectionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	mapToRoot := handler.EnqueueRequestsFromMapFunc(func(context.Context, client.Object) []reconcile.Request {
		return []reconcile.Request{{NamespacedName: client.ObjectKey{Name: naming.RootCohort}}}
	})
	configChanged := handler.EnqueueRequestsFromMapFunc(func(context.Context, client.Object) []reconcile.Request {
		if r.Config != nil {
			r.Config.Invalidate()
		}
		return []reconcile.Request{{NamespacedName: client.ObjectKey{Name: naming.RootCohort}}}
	})
	isPlatformConfig := predicate.NewPredicateFuncs(func(o client.Object) bool {
		return o.GetNamespace() == r.platformNamespace() && o.GetName() == platform.ConfigMapName
	})
	return ctrl.NewControllerManagedBy(mgr).
		Watches(&corev1.Node{}, mapToRoot, builder.WithPredicates(nodeHardwareChangedPredicate())).
		Watches(&v1.ResourcePool{}, mapToRoot, builder.WithPredicates(specOrDeletionPredicate)).
		Watches(&v1.NamespaceQueue{}, mapToRoot, builder.WithPredicates(specOrDeletionPredicate)).
		Watches(&corev1.ConfigMap{}, configChanged, builder.WithPredicates(isPlatformConfig)).
		Named("cohort-projection").
		Complete(r)
}

// Reconcile recomputes cluster capacity and projects Kueue ResourceFlavors and
// the root Cohort ("root-gpu-pool"). It is only registered when Kueue v1beta2 is
// installed and enabled.
func (r *CohortProjectionReconciler) Reconcile(ctx context.Context, _ ctrl.Request) (ctrl.Result, error) {
	var (
		defaultHotSpare int32
		rdmaCfg         platform.InstanceTypeRDMA
	)
	if r.Config != nil {
		cfg, err := r.Config.Get(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
		defaultHotSpare = cfg.DefaultHotSpareNodes
		rdmaCfg = cfg.InstanceTypes.RDMA
	}

	var (
		nodes  corev1.NodeList
		pools  v1.ResourcePoolList
		queues v1.NamespaceQueueList
	)
	if err := r.List(ctx, &nodes); err != nil {
		return ctrl.Result{}, fmt.Errorf("list nodes: %w", err)
	}
	if err := r.List(ctx, &pools); err != nil {
		return ctrl.Result{}, fmt.Errorf("list resourcepools: %w", err)
	}
	if err := r.List(ctx, &queues); err != nil && !meta.IsNoMatchError(err) {
		return ctrl.Result{}, fmt.Errorf("list namespacequeues: %w", err)
	}

	opts := capacity.ClusterCapacityOptions{DefaultHotSpareNodes: defaultHotSpare}
	res := capacity.ComputeClusterCapacity(opts, nodes.Items, pools.Items, queues.Items)

	cohortFlavors := make([]kf.FlavorQuota, 0, len(res.Projections))
	desiredFlavors := make(map[string]bool, len(res.Projections))
	for _, proj := range res.Projections {
		poolName := ""
		if proj.OwningPool != nil {
			poolName = proj.OwningPool.Name
		}
		rf := kf.ResourceFlavorWithTaints(proj.Name, poolName, proj.NodeLabels, proj.Taints)
		if err := apply(ctx, r.Client, rf); err != nil {
			return ctrl.Result{}, fmt.Errorf("apply ResourceFlavor %s: %w", proj.Name, err)
		}
		desiredFlavors[proj.Name] = true
		cohortFlavors = append(cohortFlavors, kf.FlavorQuota{
			Name:       proj.Name,
			NominalGPU: proj.EffectiveCohortGPUs,
		})
	}

	extraResources := instancetype.ClusterRDMAResourceNames(nodes.Items, rdmaCfg)
	if err := apply(ctx, r.Client, kf.RootCohort(naming.RootCohort, cohortFlavors, extraResources...)); err != nil {
		return ctrl.Result{}, fmt.Errorf("apply Cohort %s: %w", naming.RootCohort, err)
	}

	if err := r.pruneLegacyFlavors(ctx, desiredFlavors); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// pruneLegacyFlavors removes pre-0.22.0 operator-managed ResourceFlavors suffixed
// with -ondemand, -tidal, or -iaas-spot once superseded by single-tier hardware
// family flavors. If Kueue holds a resource-in-use finalizer while old workloads
// drain, Delete marks the flavor Terminating without interrupting running Pods.
func (r *CohortProjectionReconciler) pruneLegacyFlavors(ctx context.Context, desired map[string]bool) error {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(kf.KueueGroupVersion.WithKind("ResourceFlavorList"))
	if err := r.List(ctx, list, client.MatchingLabels{naming.LabelManagedBy: naming.ManagedBy}); err != nil {
		if meta.IsNoMatchError(err) {
			return nil
		}
		return fmt.Errorf("list managed ResourceFlavors: %w", err)
	}
	for i := range list.Items {
		rf := &list.Items[i]
		name := rf.GetName()
		if desired[name] || !rf.GetDeletionTimestamp().IsZero() {
			continue
		}
		if !hasLegacyFlavorSuffix(name) {
			continue
		}
		if err := r.Delete(ctx, rf); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete legacy ResourceFlavor %s: %w", name, err)
		}
	}
	return nil
}

func hasLegacyFlavorSuffix(name string) bool {
	for _, suf := range naming.LegacyFlavorSuffixes {
		if strings.HasSuffix(name, suf) {
			return true
		}
	}
	return false
}
