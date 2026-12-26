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
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// NamespaceSyncReconciler mirrors platform sharedResources (ConfigMaps and
// shareable Secrets) and CSI config mask ConfigMaps into standalone (non-Workspace)
// Namespaces opted in via label workspace.scclabs.dev/sync-shared=true, and
// sweeps expired RoleBindings + Tier 2 ServiceAccounts in standalone
// workspace.scclabs.dev/access-enabled=true Namespaces (SEC-12, LEG-03).
// Workspace-backed Namespaces are managed solely by WorkspaceReconciler.
type NamespaceSyncReconciler struct {
	client.Client
	APIReader                client.Reader
	Config                   *platformloader.Loader
	Recorder                 events.EventRecorder
	PlatformNamespace        string
	AccountsNamespace        string
	ManagersNamespace        string
	SharedSecretSyncDisabled bool
	MaxConcurrentReconciles  int
	ShardID                  int
	ShardCount               int
	Now                      func() time.Time

	sharedWatchSets sharedSourceWatchSets
	sharedNegCache  sharedSourceNegativeCache
}

// +kubebuilder:rbac:groups="",resources=namespaces;configmaps;secrets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=rolebindings,verbs=get;list;watch;delete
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
		Now:               r.Now,
	}
}

func (r *NamespaceSyncReconciler) sharedSyncer(b *namespaceReconcilerBase) sharedResourceSyncer {
	return sharedResourceSyncer{
		client:             r.Client,
		apiReader:          r.APIReader,
		negCache:           &r.sharedNegCache,
		recorder:           r.Recorder,
		platformNamespace:  b.platformNamespace(),
		secretSyncDisabled: r.SharedSecretSyncDisabled,
	}
}

func (r *NamespaceSyncReconciler) sweepStandaloneExpiredAccess(
	ctx context.Context, b *namespaceReconcilerBase, ns *corev1.Namespace,
) (time.Duration, error) {
	if ns == nil || ns.Labels[naming.LabelWorkspace] != "" || ns.Labels[naming.LabelAccessEnabled] != valueTrue {
		return 0, nil
	}
	rbList := &rbacv1.RoleBindingList{}
	if err := r.List(ctx, rbList,
		client.InNamespace(ns.Name),
		client.MatchingLabels{naming.LabelManagedBy: naming.ManagedBy},
	); err != nil {
		if apierrors.IsNotFound(err) {
			return 0, nil
		}
		return 0, err
	}
	now := b.now()
	var nextRequeue time.Duration
	accountsNS := b.accountsNamespace()
	for i := range rbList.Items {
		rb := &rbList.Items[i]
		if rb.Name == naming.PlatformManagersRoleBindingName || !rb.DeletionTimestamp.IsZero() {
			continue
		}
		expRaw := strings.TrimSpace(rb.Annotations[naming.AnnotationExpiresAt])
		if expRaw == "" {
			continue
		}
		expTime, err := time.Parse(time.RFC3339, expRaw)
		if err != nil {
			continue
		}
		if !now.Before(expTime) {
			if err := r.Delete(ctx, rb); err != nil && !apierrors.IsNotFound(err) {
				return 0, err
			}
			revokeExpiredTier2ServiceAccounts(ctx, r.Client, b.apiReader(), accountsNS, ns.Name, "", rb.Subjects)
			recordEventf(r.Recorder, ns, corev1.EventTypeNormal, "AccessExpired", "Expire",
				"Removed expired tenant RoleBinding %s/%s (expired at %s)", ns.Name, rb.Name, expRaw)
			continue
		}
		rem := expTime.Sub(now)
		if nextRequeue == 0 || rem < nextRequeue {
			nextRequeue = rem
		}
	}
	return nextRequeue, nil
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
	// LEG-03: Workspace-backed Namespaces are owned exclusively by WorkspaceReconciler
	// so two controllers never race on AnnotationHasSharedResources or shared objects.
	if ns.Labels[naming.LabelWorkspace] != "" {
		return ctrl.Result{}, nil
	}

	accessRequeue, err := r.sweepStandaloneExpiredAccess(ctx, &b, ns)
	if err != nil {
		return ctrl.Result{}, err
	}

	syncRequeue, err := r.reconcileSharedResources(ctx, &b, cfg, ns)
	if err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: minPositiveDuration(syncRequeue, accessRequeue)}, nil
}

func (r *NamespaceSyncReconciler) reconcileSharedResources(
	ctx context.Context, b *namespaceReconcilerBase, cfg *platform.Config, ns *corev1.Namespace,
) (time.Duration, error) {
	syncEnabled := ns.Labels[naming.LabelSyncShared] == valueTrue
	hadShared := ns.Annotations[naming.AnnotationHasSharedResources] == valueTrue
	wsName := ns.Labels[naming.LabelWorkspace]
	syncer := r.sharedSyncer(b)

	if !syncEnabled {
		if err := cleanupCSIMaskConfigMapsForNS(ctx, r.Client, ns.Name, wsName); err != nil {
			return 0, err
		}
		if hadShared {
			if err := syncer.cleanup(ctx, ns.Name, wsName); err != nil {
				return 0, err
			}
			if err := patchNamespaceLabelsAndAnnotations(ctx, r.Client, ns, nil, map[string]string{
				naming.AnnotationHasSharedResources: "",
			}); err != nil {
				return 0, err
			}
		}
		return 0, nil
	}

	shardLabel := ShardLabelValue(NamespaceShardKey(ns), r.ShardCount)
	if err := ensureCSIMaskConfigMapsForNS(ctx, r.Client, cfg, ns.Name, wsName, shardLabel); err != nil {
		return 0, err
	}

	hasConfiguredCM := len(cfg.SharedResources.ConfigMaps) > 0
	hasConfiguredSec := len(cfg.SharedResources.Secrets) > 0
	if !hasConfiguredCM && !hasConfiguredSec && !hadShared {
		return 0, nil
	}

	if (hasConfiguredCM || hasConfiguredSec) && !hadShared {
		if err := patchNamespaceLabelsAndAnnotations(ctx, r.Client, ns, nil, map[string]string{
			naming.AnnotationHasSharedResources: valueTrue,
		}); err != nil {
			return 0, err
		}
	}

	if hasConfiguredCM || hadShared {
		desiredCMs, err := syncer.syncConfigMaps(ctx, ns, ns.Name, wsName, shardLabel, cfg.SharedResources.ConfigMaps)
		if err != nil {
			return 0, err
		}
		if err := syncer.pruneConfigMaps(ctx, ns.Name, wsName, desiredCMs); err != nil {
			return 0, err
		}
	}

	var requeue time.Duration
	if hasConfiguredSec || hadShared {
		desiredSecrets, secRequeue, err := syncer.syncSecrets(
			ctx, ns, ns.Name, wsName, shardLabel, cfg, cfg.SharedResources.Secrets,
		)
		if err != nil {
			return 0, err
		}
		requeue = secRequeue
		if err := syncer.pruneSecrets(ctx, ns.Name, wsName, desiredSecrets); err != nil {
			return 0, err
		}
	}

	if !hasConfiguredCM && !hasConfiguredSec && hadShared {
		if err := patchNamespaceLabelsAndAnnotations(ctx, r.Client, ns, nil, map[string]string{
			naming.AnnotationHasSharedResources: "",
		}); err != nil {
			return 0, err
		}
	}
	if hasCrossNamespaceSharedRefs(cfg, b.platformNamespace(), !r.SharedSecretSyncDisabled) {
		requeue = minPositiveDuration(requeue, crossNSSharedResyncInterval)
	}
	return requeue, nil
}

func (r *NamespaceSyncReconciler) SetupWithManager(mgr ctrl.Manager) error {
	base := r.base()
	platformNS := base.platformNamespace()
	if initCfg, err := platformloader.Load(context.Background(), mgr.GetAPIReader(), platformNS); err == nil && initCfg != nil {
		r.sharedWatchSets.update(initCfg, platformNS)
	}

	nsPredicate := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			l := e.Object.GetLabels()
			a := e.Object.GetAnnotations()
			return l[naming.LabelSyncShared] == valueTrue ||
				(l[naming.LabelAccessEnabled] == valueTrue && l[naming.LabelWorkspace] == "") ||
				(a[naming.AnnotationHasSharedResources] == valueTrue && l[naming.LabelWorkspace] == "")
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldL := e.ObjectOld.GetLabels()
			newL := e.ObjectNew.GetLabels()
			oldA := e.ObjectOld.GetAnnotations()
			newA := e.ObjectNew.GetAnnotations()
			return oldL[naming.LabelSyncShared] != newL[naming.LabelSyncShared] ||
				oldL[naming.LabelAccessEnabled] != newL[naming.LabelAccessEnabled] ||
				oldL[naming.LabelWorkspace] != newL[naming.LabelWorkspace] ||
				oldA[naming.AnnotationHasSharedResources] != newA[naming.AnnotationHasSharedResources]
		},
	}

	enqueueAllSyncedNamespaces := func(ctx context.Context) []reconcile.Request {
		r.sharedNegCache.invalidateAll()
		list := &corev1.NamespaceList{}
		if err := r.List(ctx, list, client.MatchingLabels{naming.LabelSyncShared: valueTrue}); err != nil {
			return nil
		}
		reqs := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			nsObj := &list.Items[i]
			if !ShardFor(NamespaceShardKey(nsObj), r.ShardID, r.ShardCount) {
				continue
			}
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: nsObj.Name}})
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

	standaloneRBExpiryChanged := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return isManagedByWorkspace(e.Object) && e.Object.GetAnnotations()[naming.AnnotationExpiresAt] != ""
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return isManagedByWorkspace(e.ObjectNew) &&
				e.ObjectOld.GetAnnotations()[naming.AnnotationExpiresAt] != e.ObjectNew.GetAnnotations()[naming.AnnotationExpiresAt]
		},
	}
	rbToNS := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		if o == nil || o.GetNamespace() == "" || !ShardFor(o.GetNamespace(), r.ShardID, r.ShardCount) {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: o.GetNamespace()}}}
	})

	b := ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Namespace{}, builder.WithPredicates(NamespaceShardPredicate(r.ShardID, r.ShardCount), nsPredicate)).
		Watches(&corev1.ConfigMap{}, platformOrSharedCMChanged, builder.WithPredicates(r.sharedWatchSets.platformOrSharedConfigMapPredicate(platformNS))).
		Watches(&rbacv1.RoleBinding{}, rbToNS, builder.WithPredicates(standaloneRBExpiryChanged)).
		WithOptions(controllerOptions(r.MaxConcurrentReconciles))

	if !r.SharedSecretSyncDisabled {
		b = b.Watches(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
			return enqueueAllSyncedNamespaces(ctx)
		}), builder.WithPredicates(r.sharedWatchSets.sharedSourceSecretPredicate(platformNS)))
	}
	return b.Named("namespacesync").Complete(r)
}

// revokeExpiredTier2ServiceAccounts deletes managed Tier 2 ServiceAccounts in
// accountsNS referenced by an expired RoleBinding so their bound JWTs can no
// longer enumerate cluster catalogs (SEC-12). Forbidden deletes are logged cleanly.
func revokeExpiredTier2ServiceAccounts(
	ctx context.Context, c client.Client, reader client.Reader, accountsNS, targetNS, wsName string, subjects []rbacv1.Subject,
) {
	if c == nil || accountsNS == "" || len(subjects) == 0 {
		return
	}
	if reader == nil {
		reader = c
	}
	for _, sub := range subjects {
		if sub.Kind != rbacv1.ServiceAccountKind || sub.Namespace != accountsNS || sub.Name == "" {
			continue
		}
		sa := &corev1.ServiceAccount{}
		if err := reader.Get(ctx, types.NamespacedName{Namespace: accountsNS, Name: sub.Name}, sa); err != nil {
			continue
		}
		if sa.Labels[naming.LabelManagedBy] != naming.ManagedBy ||
			sa.Labels[naming.LabelIdentityTier] != naming.IdentityTierTenant {
			continue
		}
		if !tier2ServiceAccountMatchesScope(sa, targetNS, wsName) {
			continue
		}
		if err := c.Delete(ctx, sa); err != nil && !apierrors.IsNotFound(err) {
			if apierrors.IsForbidden(err) {
				logf.FromContext(ctx).Info("Skipping expired tenant ServiceAccount revocation without delete permission",
					"serviceAccount", accountsNS+"/"+sub.Name)
			}
		}
	}
}

// tier2ServiceAccountMatchesScope prevents a RoleBinding in one namespace from
// revoking or freezing a Tier 2 ServiceAccount owned by a different tenant.
// Legacy Workspace SAs that predate LabelAccessNamespace still match when their
// LabelWorkspace equals wsName.
func tier2ServiceAccountMatchesScope(sa *corev1.ServiceAccount, targetNS, wsName string) bool {
	saNS := sa.Labels[naming.LabelAccessNamespace]
	saWS := sa.Labels[naming.LabelWorkspace]
	if saNS != "" && targetNS != "" && saNS != targetNS {
		return false
	}
	if wsName != "" && saWS != "" && saWS != wsName {
		return false
	}
	if saNS != "" && targetNS != "" {
		return true
	}
	return wsName != "" && saWS == wsName
}
