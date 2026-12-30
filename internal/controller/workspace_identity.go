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
	"encoding/json"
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
	"github.com/scclabs/workspace/pkg/platform"
)

type frozenRoleBindingSnapshot struct {
	RoleRef  rbacv1.RoleRef   `json:"roleRef"`
	Subjects []rbacv1.Subject `json:"subjects,omitempty"`
}

// ensureDefaultServiceAccount disables automountServiceAccountToken on the
// workspace namespace's default ServiceAccount so tenant workloads do not
// receive an unnecessary Kubernetes API token by default.
func (r *WorkspaceReconciler) ensureDefaultServiceAccount(ctx context.Context, ns string) error {
	automount := false
	_, err := applyIfChanged(ctx, r.Client, &corev1.ServiceAccount{
		TypeMeta:                     metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceAccount"},
		ObjectMeta:                   metav1.ObjectMeta{Name: defaultServiceAccount, Namespace: ns},
		AutomountServiceAccountToken: &automount,
	})
	return err
}

// reconcileAgentAccess provisions or revokes managed in-namespace agent ServiceAccounts
// (ws-agent-view / ws-agent-runner) and their scoped RoleBindings according to
// ws.Spec.AgentAccess, platform security.agentViewHelperNamespaces, and Workspace
// expiry access freeze state.
func (r *WorkspaceReconciler) reconcileAgentAccess(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string, accessFrozen bool,
) error {
	mode := ws.EffectiveAgentAccessMode()
	wantViewByPolicy := mode == v1.AgentAccessModeReadOnly || mode == v1.AgentAccessModeRunner
	wantViewHelper := cfg != nil && len(cfg.Security.AgentViewHelperNamespaces) > 0
	wantView := wantViewByPolicy || wantViewHelper
	wantRunner := mode == v1.AgentAccessModeRunner

	if err := r.reconcileOneAgentIdentity(
		ctx, ws, ns,
		naming.ServiceAccountAgentView,
		naming.RoleBindingAgentView,
		naming.ClusterRoleWorkspaceView,
		wantView, wantViewByPolicy, accessFrozen,
	); err != nil {
		return err
	}
	return r.reconcileOneAgentIdentity(
		ctx, ws, ns,
		naming.ServiceAccountAgentRunner,
		naming.RoleBindingAgentRunner,
		naming.ClusterRoleAgentRunner,
		wantRunner, wantRunner, accessFrozen,
	)
}

func (r *WorkspaceReconciler) reconcileOneAgentIdentity(
	ctx context.Context,
	ws *v1.Workspace,
	ns, saName, rbName, clusterRoleName string,
	enabled, podMountable, accessFrozen bool,
) error {
	if !enabled {
		if _, err := deleteIfPresentInCache(ctx, r.Client, &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: rbName, Namespace: ns},
		}); err != nil {
			return err
		}
		return r.clearAgentSAMountableLabel(ctx, ns, saName)
	}

	automount := false
	saLabels := r.workspaceLabels(ws)
	if podMountable && !accessFrozen {
		saLabels[naming.LabelPodMountableSA] = valueTrue
	}
	wantSA := &corev1.ServiceAccount{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceAccount"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      saName,
			Namespace: ns,
			Labels:    saLabels,
		},
		AutomountServiceAccountToken: &automount,
	}
	existingSA := &corev1.ServiceAccount{}
	saErr := r.apiReader().Get(ctx, types.NamespacedName{Namespace: ns, Name: saName}, existingSA)
	if apierrors.IsNotFound(saErr) || (saErr == nil && !managedObjectMatches(wantSA, existingSA)) {
		if err := apply(ctx, r.Client, wantSA); err != nil {
			return err
		}
	} else if saErr != nil {
		return saErr
	}

	if accessFrozen {
		_, err := deleteIfPresentInCache(ctx, r.Client, &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: rbName, Namespace: ns},
		})
		return err
	}

	rbLabels := r.workspaceLabels(ws)
	rbLabels[naming.LabelAccessNamespace] = ns
	_, err := applyIfChanged(ctx, r.Client, &rbacv1.RoleBinding{
		TypeMeta: metav1.TypeMeta{APIVersion: rbacAPIVersion, Kind: kindRoleBinding},
		ObjectMeta: metav1.ObjectMeta{
			Name:      rbName,
			Namespace: ns,
			Labels:    rbLabels,
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: "rbac.authorization.k8s.io",
			Kind:     "ClusterRole",
			Name:     clusterRoleName,
		},
		Subjects: []rbacv1.Subject{
			{
				Kind:      rbacv1.ServiceAccountKind,
				Name:      saName,
				Namespace: ns,
			},
		},
	})
	return err
}

func (r *WorkspaceReconciler) clearAgentSAMountableLabel(ctx context.Context, ns, saName string) error {
	sa := &corev1.ServiceAccount{}
	key := types.NamespacedName{Namespace: ns, Name: saName}
	if err := r.apiReader().Get(ctx, key, sa); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if sa.Labels[naming.LabelManagedBy] != naming.ManagedBy {
		return nil
	}
	if _, has := sa.Labels[naming.LabelPodMountableSA]; !has {
		return nil
	}
	orig := sa.DeepCopy()
	delete(sa.Labels, naming.LabelPodMountableSA)
	if err := r.Patch(ctx, sa, client.MergeFrom(orig)); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

func (r *WorkspaceReconciler) ensurePlatformClientRoleBinding(ctx context.Context, ws *v1.Workspace, ns string) error {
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
			Labels:    r.workspaceLabels(ws),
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
		} else if lErr := r.List(ctx, saList,
			client.InNamespace(managersNS),
			client.MatchingLabels{
				naming.LabelManagedBy:    naming.ManagedBy,
				naming.LabelIdentityTier: naming.IdentityTierPlatform,
			},
		); lErr != nil && !apierrors.IsNotFound(lErr) {
			return nil, lErr
		}
	}

	subjects := make([]rbacv1.Subject, 0, len(saList.Items))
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

// setTier2ServiceAccountsFrozen marks or clears AnnotationAccessFrozen on managed
// Tier 2 ServiceAccounts in accountsNamespace referenced by subjects (best-effort).
func (r *WorkspaceReconciler) setTier2ServiceAccountsFrozen(
	ctx context.Context, targetNS, wsName string, subjects []rbacv1.Subject, frozen bool,
) {
	accountsNS := r.accountsNamespace()
	for _, sub := range subjects {
		if sub.Kind != rbacv1.ServiceAccountKind || sub.Namespace != accountsNS || sub.Name == "" {
			continue
		}
		sa := &corev1.ServiceAccount{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: accountsNS, Name: sub.Name}, sa); err != nil {
			continue
		}
		if sa.Labels[naming.LabelManagedBy] != naming.ManagedBy ||
			sa.Labels[naming.LabelIdentityTier] != naming.IdentityTierTenant {
			continue
		}
		if !tier2ServiceAccountMatchesScope(sa, targetNS, wsName) {
			continue
		}
		currentlyFrozen := sa.Annotations[naming.AnnotationAccessFrozen] == valueTrue
		if currentlyFrozen == frozen {
			continue
		}
		orig := sa.DeepCopy()
		if frozen {
			if sa.Annotations == nil {
				sa.Annotations = map[string]string{}
			}
			sa.Annotations[naming.AnnotationAccessFrozen] = valueTrue
		} else {
			delete(sa.Annotations, naming.AnnotationAccessFrozen)
		}
		_ = r.Patch(ctx, sa, client.MergeFrom(orig))
	}
}

// reconcileRoleBindingLifecycle enforces per-RoleBinding workspace.scclabs.dev/expires-at TTLs
// and reversibly freezes/restores tenant RoleBindings when an expired Workspace sets
// lifecycle.freezeAccessOnExpiry=true (B11).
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
	accountsNS := r.accountsNamespace()
	var nextRequeue time.Duration
	for i := range rbList.Items {
		rb := &rbList.Items[i]
		if rb.Name == naming.PlatformManagersRoleBindingName ||
			naming.IsManagedAgentRoleBindingName(rb.Name) ||
			!rb.DeletionTimestamp.IsZero() {
			continue
		}
		// SEC-19: Enforce RoleBinding TTL expiry BEFORE freeze handling so expired
		// credentials and Tier 2 SAs are revoked even while the Workspace is frozen
		// and are never transiently restored on unfreeze.
		expired, rem, err := r.handleRoleBindingExpiry(ctx, ws, ns, accountsNS, rb, now)
		if err != nil {
			return 0, err
		}
		if expired {
			continue
		}
		if rem > 0 && (nextRequeue == 0 || rem < nextRequeue) {
			nextRequeue = rem
		}

		if accessFrozen {
			if err := r.freezeRoleBinding(ctx, ws, ns, rb); err != nil {
				return 0, err
			}
			continue
		}
		if err := r.unfreezeRoleBinding(ctx, ws, ns, accountsNS, rb); err != nil {
			return 0, err
		}
	}
	return nextRequeue, nil
}

func (r *WorkspaceReconciler) handleRoleBindingExpiry(
	ctx context.Context, ws *v1.Workspace, ns, accountsNS string, rb *rbacv1.RoleBinding, now time.Time,
) (bool, time.Duration, error) {
	expRaw := strings.TrimSpace(rb.Annotations[naming.AnnotationExpiresAt])
	if expRaw == "" {
		return false, 0, nil
	}
	expTime, err := time.Parse(time.RFC3339, expRaw)
	if err != nil {
		return false, 0, nil
	}
	if now.Before(expTime) {
		return false, expTime.Sub(now), nil
	}
	subjectsToRevoke := rb.Subjects
	if len(subjectsToRevoke) == 0 && rb.Annotations[naming.AnnotationAccessFrozen] == valueTrue {
		if raw := rb.Annotations[naming.AnnotationFrozenRoleRef]; raw != "" {
			var snap frozenRoleBindingSnapshot
			if json.Unmarshal([]byte(raw), &snap) == nil {
				subjectsToRevoke = filterAllowedRestoredSubjects(snap.Subjects, accountsNS)
			}
		}
	}
	if err := r.Delete(ctx, rb); err != nil && !apierrors.IsNotFound(err) {
		return false, 0, err
	}
	// SEC-12: immediately revoke expired Tier 2 ServiceAccounts so their JWTs
	// lose catalog-viewer cluster access too.
	revokeExpiredTier2ServiceAccounts(ctx, r.Client, r.Client, accountsNS, ns, ws.Name, subjectsToRevoke)
	recordEventf(r.Recorder, ws, corev1.EventTypeNormal, "AccessExpired", "Expire",
		"Removed expired tenant RoleBinding %s/%s (expired at %s)", ns, rb.Name, expRaw)
	return true, 0, nil
}

func (r *WorkspaceReconciler) freezeRoleBinding(
	ctx context.Context, ws *v1.Workspace, ns string, rb *rbacv1.RoleBinding,
) error {
	if rb.Annotations[naming.AnnotationAccessFrozen] == valueTrue && len(rb.Subjects) == 0 {
		return nil
	}
	orig := rb.DeepCopy()
	if rb.Annotations == nil {
		rb.Annotations = map[string]string{}
	}
	origSubjects := rb.Subjects
	// SEC-01: Only reuse an existing frozen snapshot when the RoleBinding is
	// already in the frozen state; never trust a pre-seeded annotation on an
	// unfrozen RoleBinding.
	if rb.Annotations[naming.AnnotationAccessFrozen] != valueTrue ||
		rb.Annotations[naming.AnnotationFrozenRoleRef] == "" {
		snap := frozenRoleBindingSnapshot{
			RoleRef:  rb.RoleRef,
			Subjects: rb.Subjects,
		}
		raw, err := json.Marshal(snap)
		if err != nil {
			return err
		}
		rb.Annotations[naming.AnnotationFrozenRoleRef] = string(raw)
	}
	rb.Annotations[naming.AnnotationAccessFrozen] = valueTrue
	rb.Subjects = nil
	if err := r.Patch(ctx, rb, client.MergeFrom(orig)); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	r.setTier2ServiceAccountsFrozen(ctx, ns, ws.Name, origSubjects, true)
	recordEventf(r.Recorder, ws, corev1.EventTypeNormal, "AccessFrozen", "Freeze",
		"Froze tenant RoleBinding %s/%s due to Workspace expiry", ns, rb.Name)
	return nil
}

func (r *WorkspaceReconciler) unfreezeRoleBinding(
	ctx context.Context, ws *v1.Workspace, ns, accountsNS string, rb *rbacv1.RoleBinding,
) error {
	if rb.Annotations[naming.AnnotationAccessFrozen] != valueTrue {
		return nil
	}
	orig := rb.DeepCopy()
	var restoredSubjects []rbacv1.Subject
	droppedDisallowed := false
	if raw := rb.Annotations[naming.AnnotationFrozenRoleRef]; raw != "" {
		var snap frozenRoleBindingSnapshot
		if err := json.Unmarshal([]byte(raw), &snap); err == nil {
			filtered := filterAllowedRestoredSubjects(snap.Subjects, accountsNS)
			droppedDisallowed = len(filtered) != len(snap.Subjects)
			restoredSubjects = filtered
			rb.Subjects = filtered
		}
	}
	delete(rb.Annotations, naming.AnnotationAccessFrozen)
	delete(rb.Annotations, naming.AnnotationFrozenRoleRef)
	if err := r.Patch(ctx, rb, client.MergeFrom(orig)); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if droppedDisallowed {
		recordEventf(r.Recorder, ws, corev1.EventTypeWarning, "DisallowedFrozenSubjectDropped", "Unfreeze",
			"Dropped disallowed subjects from frozen snapshot while restoring RoleBinding %s/%s", ns, rb.Name)
	}
	r.setTier2ServiceAccountsFrozen(ctx, ns, ws.Name, restoredSubjects, false)
	recordEventf(r.Recorder, ws, corev1.EventTypeNormal, "AccessRestored", "Unfreeze",
		"Restored tenant RoleBinding %s/%s after Workspace expiry cleared", ns, rb.Name)
	return nil
}

// filterAllowedRestoredSubjects enforces the same subject boundary as
// platform-rb-scope-policy so a tampered frozen snapshot can never be used
// to escalate RBAC subjects via controller-manager on unfreeze (SEC-01).
func filterAllowedRestoredSubjects(subjects []rbacv1.Subject, accountsNS string) []rbacv1.Subject {
	if len(subjects) == 0 {
		return nil
	}
	out := make([]rbacv1.Subject, 0, len(subjects))
	for _, s := range subjects {
		switch s.Kind {
		case rbacv1.ServiceAccountKind:
			if s.Namespace == accountsNS && s.Name != "" {
				out = append(out, s)
			}
		case rbacv1.UserKind, rbacv1.GroupKind:
			if s.Name != "" && !strings.HasPrefix(s.Name, "system:") && !strings.HasPrefix(s.Name, "kubeadm:") {
				out = append(out, s)
			}
		}
	}
	return out
}

// finalizeIdentity deletes all tenant ServiceAccounts scoped to ws in accountsNamespace
// and removes Workspace-owned RoleBindings from ns (when ns is genuinely owned by ws)
// so both Delete and Retain deletion policies immediately revoke external access.
func (r *WorkspaceReconciler) finalizeIdentity(ctx context.Context, ws *v1.Workspace, ns string) error {
	accountsNS := r.accountsNamespace()

	saList := &corev1.ServiceAccountList{}
	if err := r.List(ctx, saList,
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
	seenSA := map[string]struct{}{}
	for i := range saList.Items {
		sa := &saList.Items[i]
		seenSA[sa.Name] = struct{}{}
		if err := deleteSA(sa); err != nil {
			return err
		}
	}
	isReservedNS := naming.IsReservedNamespace(ns, r.platformNamespace(), accountsNS, r.managersNamespace())
	nsOwned, nsNotFound, err := r.inspectFinalizeNamespaceOwnership(ctx, ws.Name, ns, isReservedNS)
	if err != nil {
		return err
	}

	// SEC-12: Also revoke managed Tier 2 ServiceAccounts scoped to ns via
	// LabelAccessNamespace ONLY when ns belongs to ws (or was already deleted),
	// never when deleting a conflicting Workspace targeting another tenant's or standalone ns.
	if ns != "" && !isReservedNS && (nsOwned || nsNotFound) {
		if err := r.deleteNamespaceScopedTenantSAs(ctx, accountsNS, ns, seenSA, deleteSA); err != nil {
			return err
		}
	}

	// Never touch RoleBindings inside reserved namespaces or namespaces not owned by ws.
	if isReservedNS || !nsOwned {
		return nil
	}

	pmRB := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: naming.PlatformManagersRoleBindingName, Namespace: ns}}
	if err := r.Delete(ctx, pmRB); err != nil && !apierrors.IsNotFound(err) {
		return err
	}

	rbList := &rbacv1.RoleBindingList{}
	if err := r.List(ctx, rbList,
		client.InNamespace(ns),
		client.MatchingLabels{naming.LabelManagedBy: naming.ManagedBy},
	); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	for i := range rbList.Items {
		rb := &rbList.Items[i]
		if rb.Labels[naming.LabelWorkspace] != "" && rb.Labels[naming.LabelWorkspace] != ws.Name &&
			rb.Labels[naming.LabelAccessNamespace] != ns {
			continue
		}
		if err := r.Delete(ctx, rb); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	for _, saName := range []string{naming.ServiceAccountAgentView, naming.ServiceAccountAgentRunner} {
		if err := r.clearAgentSAMountableLabel(ctx, ns, saName); err != nil {
			return err
		}
	}
	return nil
}

func (r *WorkspaceReconciler) inspectFinalizeNamespaceOwnership(
	ctx context.Context, wsName, ns string, isReservedNS bool,
) (owned, notFound bool, err error) {
	if ns == "" || isReservedNS {
		return false, false, nil
	}
	curNS := &corev1.Namespace{}
	getErr := r.Get(ctx, types.NamespacedName{Name: ns}, curNS)
	if apierrors.IsNotFound(getErr) && r.APIReader != nil {
		getErr = r.APIReader.Get(ctx, types.NamespacedName{Name: ns}, curNS)
	}
	if getErr != nil {
		if apierrors.IsNotFound(getErr) {
			return false, true, nil
		}
		return false, false, getErr
	}
	return curNS.Labels[naming.LabelWorkspace] == wsName, false, nil
}

func (r *WorkspaceReconciler) deleteNamespaceScopedTenantSAs(
	ctx context.Context,
	accountsNS, ns string,
	seenSA map[string]struct{},
	deleteSA func(*corev1.ServiceAccount) error,
) error {
	nsSAList := &corev1.ServiceAccountList{}
	if err := r.List(ctx, nsSAList,
		client.InNamespace(accountsNS),
		client.MatchingLabels{
			naming.LabelManagedBy:       naming.ManagedBy,
			naming.LabelAccessNamespace: ns,
		},
	); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	for i := range nsSAList.Items {
		sa := &nsSAList.Items[i]
		if _, ok := seenSA[sa.Name]; ok {
			continue
		}
		if err := deleteSA(sa); err != nil {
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
