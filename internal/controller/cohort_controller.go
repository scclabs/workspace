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
	"k8s.io/apimachinery/pkg/api/meta"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/capacity"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// CohortProjectionReconciler computes cluster-wide N+1 hot-spare capacity across
// Nodes, ResourcePools, and Workspaces, and projects Kueue ResourceFlavors plus
// the single cluster root Cohort ("root-gpu-pool").
type CohortProjectionReconciler struct {
	client.Client
	RESTMapper meta.RESTMapper
	Config     *platform.Loader
	Kueue      bool
}

// +kubebuilder:rbac:groups="",resources=nodes;configmaps,verbs=get;list;watch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=resourcepools;workspaces,verbs=get;list;watch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=resourceflavors;cohorts,verbs=get;list;watch;create;update;patch;delete

// SetupWithManager registers the cohort projection reconciler.
func (r *CohortProjectionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.RESTMapper == nil {
		r.RESTMapper = mgr.GetRESTMapper()
	}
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
		return o.GetName() == platform.ConfigMapName
	})
	return ctrl.NewControllerManagedBy(mgr).
		Watches(&corev1.Node{}, mapToRoot).
		Watches(&v1.ResourcePool{}, mapToRoot).
		Watches(&v1.Workspace{}, mapToRoot).
		Watches(&corev1.ConfigMap{}, configChanged, builder.WithPredicates(isPlatformConfig)).
		Named("cohort-projection").
		Complete(r)
}

// Reconcile recomputes cluster capacity and projects Kueue ResourceFlavors and
// the root Cohort ("root-gpu-pool") when Kueue is installed and enabled.
func (r *CohortProjectionReconciler) Reconcile(ctx context.Context, _ ctrl.Request) (ctrl.Result, error) {
	if !r.Kueue {
		return ctrl.Result{}, nil
	}
	mapper := r.RESTMapper
	if mapper == nil && r.Client != nil {
		mapper = r.Client.RESTMapper()
	}
	kv, ok := kf.ResolveKueueVersions(mapper)
	if !ok {
		return ctrl.Result{}, nil
	}

	var defaultHotSpare int32
	if r.Config != nil {
		cfg, err := r.Config.Get(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
		defaultHotSpare = cfg.DefaultHotSpareNodes
	}

	var (
		nodes      corev1.NodeList
		pools      v1.ResourcePoolList
		workspaces v1.WorkspaceList
	)
	if err := r.List(ctx, &nodes); err != nil {
		return ctrl.Result{}, fmt.Errorf("list nodes: %w", err)
	}
	if err := r.List(ctx, &pools); err != nil {
		return ctrl.Result{}, fmt.Errorf("list resourcepools: %w", err)
	}
	if err := r.List(ctx, &workspaces); err != nil {
		return ctrl.Result{}, fmt.Errorf("list workspaces: %w", err)
	}

	opts := capacity.ClusterCapacityOptions{DefaultHotSpareNodes: defaultHotSpare}
	res := capacity.ComputeClusterCapacity(opts, nodes.Items, pools.Items, workspaces.Items)

	cohortFlavors := make([]kf.FlavorQuota, 0, len(res.Projections))
	for _, proj := range res.Projections {
		poolName := ""
		if proj.OwningPool != nil {
			poolName = proj.OwningPool.Name
		}
		rf := kf.ResourceFlavorWithTaints(kv.ResourceFlavor, proj.Name, poolName, proj.NodeLabels, proj.Taints)
		if err := apply(ctx, r.Client, rf); err != nil {
			return ctrl.Result{}, fmt.Errorf("apply ResourceFlavor %s: %w", proj.Name, err)
		}
		cohortFlavors = append(cohortFlavors, kf.FlavorQuota{
			Name:       proj.Name,
			NominalGPU: proj.EffectiveCohortGPUs,
		})
	}

	if kv.HasCohort {
		cohortObj := kf.RootCohort(kv.Cohort, naming.RootCohort, cohortFlavors)
		if err := apply(ctx, r.Client, cohortObj); err != nil {
			return ctrl.Result{}, fmt.Errorf("apply Cohort %s: %w", naming.RootCohort, err)
		}
	}
	return ctrl.Result{}, nil
}
