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
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

// ensureDefaultServiceAccount disables automountServiceAccountToken on the
// workspace namespace's default ServiceAccount so tenant workloads do not
// receive an unnecessary Kubernetes API token by default.
func (r *WorkspaceReconciler) ensureDefaultServiceAccount(ctx context.Context, ns string) error {
	automount := false
	return applyIfChangedWithReader(ctx, r.Client, r.apiReader(), &corev1.ServiceAccount{
		TypeMeta:                     metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceAccount"},
		ObjectMeta:                   metav1.ObjectMeta{Name: defaultServiceAccount, Namespace: ns},
		AutomountServiceAccountToken: &automount,
	})
}

func (r *WorkspaceReconciler) ensurePlatformClientRoleBinding(ctx context.Context, ws *v1.Workspace, ns string) error {
	// Pre-0.18 releases bound the static platform client via "<sa>-admin"; that
	// binding is now merged into workspace-platform-managers, so drop the legacy
	// copy on upgrade or it would keep granting workspace-admin after suspend.
	if legacy := strings.TrimSpace(r.PlatformClientSA); legacy != "" {
		legacyRB := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: legacy + "-admin", Namespace: ns}}
		if _, err := deleteIfPresentInCache(ctx, r.Client, legacyRB); err != nil {
			return err
		}
	}
	subjects, err := r.activePlatformSubjects(ctx)
	if err != nil {
		return err
	}
	if len(subjects) == 0 {
		rb := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{
			Name:      naming.PlatformManagersRoleBindingName,
			Namespace: ns,
		}}
		_, err := deleteIfPresentInCache(ctx, r.Client, rb)
		return err
	}
	_, err = applyIfChanged(ctx, r.Client, &rbacv1.RoleBinding{
		TypeMeta: metav1.TypeMeta{APIVersion: rbacAPIVersion, Kind: kindRoleBinding},
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.PlatformManagersRoleBindingName,
			Namespace: ns,
			Labels:    workspaceLabels(ws),
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: "rbac.authorization.k8s.io",
			Kind:     "ClusterRole",
			Name:     naming.ClusterRoleWorkspaceAdmin,
		},
		Subjects: subjects,
	})
	return err
}

func (r *WorkspaceReconciler) activePlatformSubjects(ctx context.Context) ([]rbacv1.Subject, error) {
	managersNS := r.managersNamespace()
	saList := &corev1.ServiceAccountList{}
	if err := r.List(ctx, saList,
		client.InNamespace(managersNS),
		client.MatchingFields{IndexIdentityTier: naming.IdentityTierPlatform},
	); err != nil {
		if !isMissingIndexError(err) {
			if !apierrors.IsNotFound(err) {
				return nil, err
			}
		} else if lErr := r.apiReader().List(ctx, saList,
			client.InNamespace(managersNS),
			client.MatchingLabels{
				naming.LabelManagedBy:    naming.ManagedBy,
				naming.LabelIdentityTier: naming.IdentityTierPlatform,
			},
		); lErr != nil && !apierrors.IsNotFound(lErr) {
			return nil, lErr
		}
	}

	subjects := make([]rbacv1.Subject, 0, len(saList.Items)+1)
	for i := range saList.Items {
		sa := &saList.Items[i]
		if sa.Labels[naming.LabelManagedBy] != naming.ManagedBy ||
			sa.Labels[naming.LabelIdentityTier] != naming.IdentityTierPlatform ||
			!sa.DeletionTimestamp.IsZero() ||
			sa.Annotations[naming.AnnotationSuspended] == valueTrue {
			continue
		}
		subjects = append(subjects, rbacv1.Subject{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      sa.Name,
			Namespace: managersNS,
		})
	}

	if legacyName := strings.TrimSpace(r.PlatformClientSA); legacyName != "" {
		legacyNS := strings.TrimSpace(r.PlatformClientNamespace)
		if legacyNS == "" {
			legacyNS = r.platformNamespace()
		}
		legacySA := &corev1.ServiceAccount{}
		err := r.apiReader().Get(ctx, types.NamespacedName{Namespace: legacyNS, Name: legacyName}, legacySA)
		if err == nil && legacySA.DeletionTimestamp.IsZero() &&
			legacySA.Annotations[naming.AnnotationSuspended] != valueTrue {
			subjects = append(subjects, rbacv1.Subject{
				Kind:      rbacv1.ServiceAccountKind,
				Name:      legacyName,
				Namespace: legacyNS,
			})
		} else if err != nil && !apierrors.IsNotFound(err) {
			return nil, err
		}
	}

	slices.SortFunc(subjects, func(a, b rbacv1.Subject) int {
		if c := strings.Compare(a.Namespace, b.Namespace); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	subjects = slices.CompactFunc(subjects, func(a, b rbacv1.Subject) bool {
		return a.Kind == b.Kind && a.Namespace == b.Namespace && a.Name == b.Name
	})
	return subjects, nil
}

// reconcileRoleBindingLifecycle enforces per-RoleBinding workspace.scclabs.dev/expires-at TTLs
// and freezes tenant RoleBindings when an expired Workspace sets lifecycle.freezeAccessOnExpiry=true.
func (r *WorkspaceReconciler) reconcileRoleBindingLifecycle(
	ctx context.Context, ws *v1.Workspace, ns string, accessFrozen bool,
) (time.Duration, error) {
	rbList := &rbacv1.RoleBindingList{}
	if err := r.List(ctx, rbList,
		client.InNamespace(ns),
		client.MatchingLabels{naming.LabelManagedBy: naming.ManagedBy},
	); err != nil {
		if apierrors.IsNotFound(err) {
			return 0, nil
		}
		return 0, err
	}
	now := r.now()
	var nextRequeue time.Duration
	for i := range rbList.Items {
		rb := &rbList.Items[i]
		if rb.Name == naming.PlatformManagersRoleBindingName || !rb.DeletionTimestamp.IsZero() {
			continue
		}
		if accessFrozen {
			if err := r.Delete(ctx, rb); err != nil && !apierrors.IsNotFound(err) {
				return 0, err
			}
			recordEventf(r.Recorder, ws, corev1.EventTypeNormal, "AccessFrozen", "Freeze",
				"Removed tenant RoleBinding %s/%s due to Workspace expiry", ns, rb.Name)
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
			recordEventf(r.Recorder, ws, corev1.EventTypeNormal, "AccessExpired", "Expire",
				"Removed expired tenant RoleBinding %s/%s (expired at %s)", ns, rb.Name, expRaw)
			continue
		}
		rem := expTime.Sub(now)
		if nextRequeue == 0 || rem < nextRequeue {
			nextRequeue = rem
		}
	}
	return nextRequeue, nil
}

// finalizeIdentity deletes all tenant ServiceAccounts scoped to ws in accountsNamespace
// and removes Workspace-owned RoleBindings from ns (when ns is genuinely owned by ws)
// so both Delete and Retain deletion policies immediately revoke external access.
func (r *WorkspaceReconciler) finalizeIdentity(ctx context.Context, ws *v1.Workspace, ns string) error {
	reader := r.apiReader()
	accountsNS := r.accountsNamespace()

	saList := &corev1.ServiceAccountList{}
	if err := reader.List(ctx, saList,
		client.InNamespace(accountsNS),
		client.MatchingLabels{naming.LabelWorkspace: ws.Name},
	); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	// The accounts-cleaner Role ships only with the Helm chart; when it is absent the
	// RoleBinding cleanup below still cuts access, so a Forbidden SA delete must
	// not wedge Workspace deletion behind the finalizer.
	deleteSA := func(sa *corev1.ServiceAccount) error {
		err := r.Delete(ctx, sa)
		switch {
		case err == nil, apierrors.IsNotFound(err):
			return nil
		case apierrors.IsForbidden(err):
			logf.FromContext(ctx).Info("Skipping tenant ServiceAccount cleanup without delete permission",
				"serviceAccount", client.ObjectKeyFromObject(sa).String(), "workspace", ws.Name)
			return nil
		default:
			return err
		}
	}
	for i := range saList.Items {
		if err := deleteSA(&saList.Items[i]); err != nil {
			return err
		}
	}
	// Clean up legacy unlabelled tenant-<ws> ServiceAccount if it belongs to this workspace.
	legacySAName := naming.LegacyTenantServiceAccountName(ws.Name)
	legacySA := &corev1.ServiceAccount{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: accountsNS, Name: legacySAName}, legacySA); err == nil {
		if owner := legacySA.Labels[naming.LabelWorkspace]; owner == "" || owner == ws.Name {
			if delErr := deleteSA(legacySA); delErr != nil {
				return delErr
			}
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}

	// Never touch RoleBindings inside reserved namespaces or namespaces not owned by ws.
	if naming.IsReservedNamespace(ns, r.platformNamespace(), accountsNS, r.managersNamespace()) {
		return nil
	}
	curNS := &corev1.Namespace{}
	if err := reader.Get(ctx, types.NamespacedName{Name: ns}, curNS); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if curNS.Labels[naming.LabelWorkspace] != ws.Name {
		return nil
	}

	knownRBs := []string{
		naming.PlatformManagersRoleBindingName,
		naming.LegacyTenantRoleBindingName(ws.Name),
	}
	if legacySA := strings.TrimSpace(r.PlatformClientSA); legacySA != "" {
		knownRBs = append(knownRBs, legacySA+"-admin")
	}
	for _, rbName := range knownRBs {
		rb := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: rbName, Namespace: ns}}
		if err := r.Delete(ctx, rb); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}

	rbList := &rbacv1.RoleBindingList{}
	if err := reader.List(ctx, rbList,
		client.InNamespace(ns),
		client.MatchingLabels{naming.LabelWorkspace: ws.Name},
	); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	for i := range rbList.Items {
		if err := r.Delete(ctx, &rbList.Items[i]); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func isPlatformManagerSA(obj client.Object, managersNS string) bool {
	if obj == nil || obj.GetNamespace() != managersNS {
		return false
	}
	lbls := obj.GetLabels()
	return lbls[naming.LabelManagedBy] == naming.ManagedBy &&
		lbls[naming.LabelIdentityTier] == naming.IdentityTierPlatform
}

func platformSAPredicate(managersNS string) predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return isPlatformManagerSA(e.Object, managersNS)
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			return isPlatformManagerSA(e.Object, managersNS)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldMatch := isPlatformManagerSA(e.ObjectOld, managersNS)
			newMatch := isPlatformManagerSA(e.ObjectNew, managersNS)
			if !oldMatch && !newMatch {
				return false
			}
			if oldMatch != newMatch {
				return true
			}
			oldSuspended := e.ObjectOld.GetAnnotations()[naming.AnnotationSuspended] == valueTrue
			newSuspended := e.ObjectNew.GetAnnotations()[naming.AnnotationSuspended] == valueTrue
			oldDeleting := !e.ObjectOld.GetDeletionTimestamp().IsZero()
			newDeleting := !e.ObjectNew.GetDeletionTimestamp().IsZero()
			return oldSuspended != newSuspended || oldDeleting != newDeleting
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}
