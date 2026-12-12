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
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// NamespaceSyncReconciler mirrors platform sharedResources (ConfigMaps and
// shareable Secrets) and CSI config mask ConfigMaps into every non-reserved
// Namespace opted in via label workspace.scclabs.dev/sync-shared=true.
type NamespaceSyncReconciler struct {
	client.Client
	APIReader               client.Reader
	Config                  *platform.Loader
	Recorder                events.EventRecorder
	SharedSecretCache       cache.Cache
	PlatformNamespace       string
	AccountsNamespace       string
	ManagersNamespace       string
	MaxConcurrentReconciles int
	ShardID                 int
	ShardCount              int

	sharedWatchSets sharedSourceWatchSets
}

// +kubebuilder:rbac:groups="",resources=namespaces;configmaps;secrets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

func (r *NamespaceSyncReconciler) base() namespaceReconcilerBase {
	return namespaceReconcilerBase{
		Client:            r.Client,
		APIReader:         r.APIReader,
		Config:            r.Config,
		PlatformNamespace: r.PlatformNamespace,
		AccountsNamespace: r.AccountsNamespace,
		ManagersNamespace: r.ManagersNamespace,
	}
}

func (r *NamespaceSyncReconciler) sharedSyncer(b *namespaceReconcilerBase) sharedResourceSyncer {
	return sharedResourceSyncer{
		client:            r.Client,
		apiReader:         r.APIReader,
		sharedSecretCache: r.SharedSecretCache,
		recorder:          r.Recorder,
		platformNamespace: b.platformNamespace(),
	}
}

func (r *NamespaceSyncReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	b := r.base()
	ns := &corev1.Namespace{}
	if err := r.Get(ctx, req.NamespacedName, ns); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !ns.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	cfg, err := b.platformConfig(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	r.sharedWatchSets.update(cfg, b.platformNamespace())

	if b.isReservedOrSystemNamespace(ns.Name, cfg) {
		return ctrl.Result{}, nil
	}

	syncEnabled := ns.Labels[naming.LabelSyncShared] == valueTrue
	hadShared := ns.Annotations[naming.AnnotationHasSharedResources] == valueTrue
	wsName := ns.Labels[naming.LabelWorkspace]
	syncer := r.sharedSyncer(&b)

	if !syncEnabled {
		if hadShared {
			if err := syncer.cleanup(ctx, ns.Name, wsName); err != nil {
				return ctrl.Result{}, err
			}
			if err := patchNamespaceLabelsAndAnnotations(ctx, r.Client, ns, nil, map[string]string{
				naming.AnnotationHasSharedResources: "",
			}); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{}, nil
	}

	if err := ensureCSIMaskConfigMapsForNS(ctx, r.Client, b.apiReader(), cfg, ns.Name, wsName); err != nil {
		return ctrl.Result{}, err
	}

	hasConfiguredCM := len(cfg.SharedResources.ConfigMaps) > 0
	hasConfiguredSec := len(cfg.SharedResources.Secrets) > 0
	if !hasConfiguredCM && !hasConfiguredSec && !hadShared {
		return ctrl.Result{}, nil
	}

	if (hasConfiguredCM || hasConfiguredSec) && !hadShared {
		if err := patchNamespaceLabelsAndAnnotations(ctx, r.Client, ns, nil, map[string]string{
			naming.AnnotationHasSharedResources: valueTrue,
		}); err != nil {
			return ctrl.Result{}, err
		}
	}

	if hasConfiguredCM || hadShared {
		desiredCMs, err := syncer.syncConfigMaps(ctx, ns, ns.Name, wsName, cfg.SharedResources.ConfigMaps)
		if err != nil {
			return ctrl.Result{}, err
		}
		if err := syncer.pruneConfigMaps(ctx, ns.Name, wsName, desiredCMs); err != nil {
			return ctrl.Result{}, err
		}
	}

	var requeue time.Duration
	if hasConfiguredSec || hadShared {
		desiredSecrets, secRequeue, err := syncer.syncSecrets(ctx, ns, ns.Name, wsName, cfg, cfg.SharedResources.Secrets)
		if err != nil {
			return ctrl.Result{}, err
		}
		requeue = secRequeue
		if err := syncer.pruneSecrets(ctx, ns.Name, wsName, desiredSecrets); err != nil {
			return ctrl.Result{}, err
		}
	}

	if !hasConfiguredCM && !hasConfiguredSec && hadShared {
		if err := patchNamespaceLabelsAndAnnotations(ctx, r.Client, ns, nil, map[string]string{
			naming.AnnotationHasSharedResources: "",
		}); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: requeue}, nil
}

func ensureCSIMaskConfigMapsForNS(
	ctx context.Context, c client.Client, reader client.Reader, cfg *platform.Config, ns, wsName string,
) error {
	if cfg == nil || len(cfg.Storage.CSIConfigMasks) == 0 {
		return nil
	}
	byName := make(map[string]map[string]string, len(cfg.Storage.CSIConfigMasks))
	order := make([]string, 0, len(cfg.Storage.CSIConfigMasks))
	for _, rule := range cfg.Storage.CSIConfigMasks {
		cmName := strings.TrimSpace(rule.ConfigMapName)
		if cmName == "" {
			continue
		}
		maskFile := strings.TrimSpace(rule.MaskFileName)
		if maskFile == "" {
			maskFile = "empty"
		}
		if _, ok := byName[cmName]; !ok {
			byName[cmName] = map[string]string{}
			order = append(order, cmName)
		}
		byName[cmName][maskFile] = ""
	}
	immutable := true
	lbls := map[string]string{naming.LabelManagedBy: naming.ManagedBy}
	if wsName != "" {
		lbls[naming.LabelWorkspace] = wsName
	}
	for _, cmName := range order {
		cm := &corev1.ConfigMap{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
			ObjectMeta: metav1.ObjectMeta{
				Name:      cmName,
				Namespace: ns,
				Labels:    lbls,
			},
			Immutable: &immutable,
			Data:      byName[cmName],
		}
		if err := applyIfChangedWithReader(ctx, c, reader, cm); err != nil {
			return fmt.Errorf("apply CSI mask ConfigMap %s/%s: %w", ns, cmName, err)
		}
	}
	return nil
}

func (r *NamespaceSyncReconciler) SetupWithManager(mgr ctrl.Manager) error {
	base := r.base()
	platformNS := base.platformNamespace()
	if initCfg, err := platform.Load(context.Background(), mgr.GetAPIReader(), platformNS); err == nil && initCfg != nil {
		r.sharedWatchSets.update(initCfg, platformNS)
	}

	nsPredicate := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return e.Object.GetLabels()[naming.LabelSyncShared] == valueTrue
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldL := e.ObjectOld.GetLabels()
			newL := e.ObjectNew.GetLabels()
			oldA := e.ObjectOld.GetAnnotations()
			newA := e.ObjectNew.GetAnnotations()
			return oldL[naming.LabelSyncShared] != newL[naming.LabelSyncShared] ||
				oldL[naming.LabelWorkspace] != newL[naming.LabelWorkspace] ||
				oldA[naming.AnnotationHasSharedResources] != newA[naming.AnnotationHasSharedResources]
		},
	}

	enqueueAllSyncedNamespaces := func(ctx context.Context) []reconcile.Request {
		list := &corev1.NamespaceList{}
		if err := r.List(ctx, list, client.MatchingLabels{naming.LabelSyncShared: valueTrue}); err != nil {
			return nil
		}
		reqs := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			name := list.Items[i].Name
			if !ShardFor(name, r.ShardID, r.ShardCount) {
				continue
			}
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
		}
		return reqs
	}

	platformOrSharedCMChanged := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		if o != nil && o.GetNamespace() == platformNS && o.GetName() == platform.ConfigMapName {
			if r.Config != nil {
				r.Config.Invalidate()
				if updatedCfg, err := r.Config.Get(ctx); err == nil {
					r.sharedWatchSets.update(updatedCfg, platformNS)
				}
			}
		}
		return enqueueAllSyncedNamespaces(ctx)
	})

	b := ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Namespace{}, builder.WithPredicates(ShardPredicate(r.ShardID, r.ShardCount), nsPredicate)).
		Watches(&corev1.ConfigMap{}, platformOrSharedCMChanged, builder.WithPredicates(r.sharedWatchSets.platformOrSharedConfigMapPredicate(platformNS))).
		WithOptions(controllerOptions(r.MaxConcurrentReconciles))

	if r.SharedSecretCache != nil {
		b = b.WatchesRawSource(source.Kind(
			r.SharedSecretCache,
			&corev1.Secret{},
			handler.TypedEnqueueRequestsFromMapFunc(func(ctx context.Context, _ *corev1.Secret) []reconcile.Request {
				return enqueueAllSyncedNamespaces(ctx)
			}),
			r.sharedWatchSets.sharedSourceSecretTypedPredicate(platformNS),
		))
	}
	return b.Named("namespacesync").Complete(r)
}
