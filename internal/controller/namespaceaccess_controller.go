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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/identity"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	accessStateActive    = "Active"
	accessStateSuspended = "Suspended"
	accessStateExpired   = "Expired"
)

// NamespaceAccessReconciler declaratively manages Tier 2 tenant ServiceAccounts
// in accountsNamespace and scoped RoleBindings (ServiceAccount, OIDC User, and
// Group) inside an opted-in Namespace.
type NamespaceAccessReconciler struct {
	client.Client
	APIReader               client.Reader
	Config                  *platform.Loader
	Recorder                events.EventRecorder
	PlatformNamespace       string
	AccountsNamespace       string
	ManagersNamespace       string
	MaxConcurrentReconciles int
	// Now overrides time.Now in tests.
	Now func() time.Time
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespaceaccesses,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespaceaccesses/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespaceaccesses/finalizers,verbs=update
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=clusterroles,resourceNames=workspace-admin;workspace-view;workspace-external-runner,verbs=bind
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

func (r *NamespaceAccessReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now().UTC()
	}
	return time.Now().UTC()
}

func (r *NamespaceAccessReconciler) apiReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *NamespaceAccessReconciler) platformNamespace() string {
	if ns := strings.TrimSpace(r.PlatformNamespace); ns != "" {
		return ns
	}
	return platform.Namespace()
}

func (r *NamespaceAccessReconciler) accountsNamespace() string {
	if ns := strings.TrimSpace(r.AccountsNamespace); ns != "" {
		return ns
	}
	return naming.AccountsNamespace
}

func (r *NamespaceAccessReconciler) managersNamespace() string {
	if ns := strings.TrimSpace(r.ManagersNamespace); ns != "" {
		return ns
	}
	return naming.ManagersNamespace
}

func (r *NamespaceAccessReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	na := &v1.NamespaceAccess{}
	if err := r.Get(ctx, req.NamespacedName, na); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ns := na.Name

	if !na.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(na, naming.FinalizerNamespaceAccess) {
			metrics.DeleteModularReady(naming.OwnerKindNamespaceAccess, ns)
			return ctrl.Result{}, nil
		}
		if err := r.finalize(ctx, ns); err != nil {
			return ctrl.Result{}, err
		}
		metrics.DeleteModularReady(naming.OwnerKindNamespaceAccess, ns)
		controllerutil.RemoveFinalizer(na, naming.FinalizerNamespaceAccess)
		return ctrl.Result{}, r.Update(ctx, na)
	}
	if controllerutil.AddFinalizer(na, naming.FinalizerNamespaceAccess) {
		if err := r.Update(ctx, na); err != nil {
			return ctrl.Result{}, err
		}
	}

	orig := na.DeepCopy()
	na.Status.ObservedGeneration = na.Generation

	if naming.IsReservedNamespace(ns, r.platformNamespace(), r.accountsNamespace(), r.managersNamespace()) {
		setReadyCondition(&na.Status.Conditions, na.Generation, metav1.ConditionFalse,
			reasonReservedNamespace, fmt.Sprintf("namespace %s is reserved by the platform", ns))
		if conditionReason(orig.Status.Conditions, v1.ConditionReady) != reasonReservedNamespace {
			recordEventf(r.Recorder, na, corev1.EventTypeWarning, reasonReservedNamespace, "Validate",
				"Namespace %s is reserved by the platform", ns)
		}
		metrics.ObserveModularReady(naming.OwnerKindNamespaceAccess, ns, false)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, na, orig, &na.Status, &orig.Status)
	}

	curNS, active, err := getActiveNamespace(ctx, r.apiReader(), ns)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !active {
		// The target Namespace is gone (or terminating): its RoleBindings disappeared with it,
		// so revoke the managed ServiceAccounts rather than leaving valid identities behind.
		if err := r.revokeAll(ctx, ns); err != nil {
			return ctrl.Result{}, err
		}
		na.Status.Accounts = nil
		setReadyCondition(&na.Status.Conditions, na.Generation, metav1.ConditionFalse,
			reasonNamespaceNotFound, fmt.Sprintf("namespace %s does not exist or is terminating", ns))
		metrics.ObserveModularReady(naming.OwnerKindNamespaceAccess, ns, false)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, na, orig, &na.Status, &orig.Status)
	}

	// Security boundary (§4.3.2): only Workspace-managed namespaces or standalone namespaces
	// explicitly labeled access-enabled=true by a cluster admin may be granted Tier 2 accounts.
	// Losing the opt-in must revoke previously granted access, not merely stop reconciling it.
	if curNS.Labels[naming.LabelWorkspace] == "" && curNS.Labels[naming.LabelAccessEnabled] != valueTrue {
		if err := r.revokeAll(ctx, ns); err != nil {
			return ctrl.Result{}, err
		}
		na.Status.Accounts = nil
		setReadyCondition(&na.Status.Conditions, na.Generation, metav1.ConditionFalse,
			reasonAccessNotEnabled,
			fmt.Sprintf("namespace %s requires label %s=true or Workspace management", ns, naming.LabelAccessEnabled))
		if conditionReason(orig.Status.Conditions, v1.ConditionReady) != reasonAccessNotEnabled {
			recordEventf(r.Recorder, na, corev1.EventTypeWarning, reasonAccessNotEnabled, "Validate",
				"Namespace %s requires label %s=true or Workspace management", ns, naming.LabelAccessEnabled)
		}
		metrics.ObserveModularReady(naming.OwnerKindNamespaceAccess, ns, false)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, na, orig, &na.Status, &orig.Status)
	}

	accounts, requeueAfter, err := r.reconcileSubjects(ctx, na, orig, ns)
	if err != nil {
		reason := "ReconcileFailed"
		if strings.Contains(err.Error(), "collision") || strings.Contains(err.Error(), "not owned") {
			reason = reasonAccountConflict
		}
		setReadyCondition(&na.Status.Conditions, na.Generation, metav1.ConditionFalse,
			reason, err.Error())
		if reason == reasonAccountConflict && conditionReason(orig.Status.Conditions, v1.ConditionReady) != reasonAccountConflict {
			recordEventf(r.Recorder, na, corev1.EventTypeWarning, reasonAccountConflict, "Reconcile", "%s", err.Error())
		}
		metrics.ObserveModularReady(naming.OwnerKindNamespaceAccess, ns, false)
		_ = patchStatusIfChanged(ctx, r, na, orig, &na.Status, &orig.Status)
		return ctrl.Result{}, err
	}

	na.Status.Accounts = accounts
	setReadyCondition(&na.Status.Conditions, na.Generation, metav1.ConditionTrue,
		reasonApplied, fmt.Sprintf("reconciled %d namespace access accounts", len(accounts)))
	metrics.ObserveModularReady(naming.OwnerKindNamespaceAccess, ns, true)
	if !meta.IsStatusConditionTrue(orig.Status.Conditions, v1.ConditionReady) {
		log.Info("Reconciled NamespaceAccess", "namespace", ns, "accounts", len(accounts))
	}
	return ctrl.Result{RequeueAfter: requeueAfter}, patchStatusIfChanged(ctx, r, na, orig, &na.Status, &orig.Status)
}

func effectiveAccessSubjectKind(raw string) (string, bool) {
	switch raw {
	case "", v1.AccessSubjectKindServiceAccount:
		return v1.AccessSubjectKindServiceAccount, true
	case v1.AccessSubjectKindUser:
		return v1.AccessSubjectKindUser, true
	case v1.AccessSubjectKindGroup:
		return v1.AccessSubjectKindGroup, true
	default:
		return "", false
	}
}

func externalSubjectRoleBindingName(ns, kind, name string) string {
	var prefix string
	switch kind {
	case v1.AccessSubjectKindUser:
		prefix = "wsu-"
	case v1.AccessSubjectKindGroup:
		prefix = "wsg-"
	default:
		prefix = "wsx-"
	}
	sum := sha256.Sum256([]byte(kind + "\x00" + ns + "\x00" + name))
	hashSuffix := hex.EncodeToString(sum[:4])
	n := naming.SanitizeName(ns)
	s := naming.SanitizeName(name)
	base := prefix + n
	if s != "" {
		base += "-" + s
	}
	const maxLen = 63
	tail := "-" + hashSuffix + "-binding"
	maxPrefix := maxLen - len(tail)
	if len(base) > maxPrefix {
		base = strings.TrimRight(base[:maxPrefix], "-")
	}
	return base + tail
}

type resolvedAccessSubject struct {
	sub         v1.NamespaceAccessSubject
	kind        string
	role        string
	clusterRole string
	saName      string
	rbName      string
	rbacSubject rbacv1.Subject
}

func resolveAccessSubjects(ns, accountsNS string, subjects []v1.NamespaceAccessSubject) ([]resolvedAccessSubject, error) {
	seenSA := make(map[string]string, len(subjects))
	seenRB := make(map[string]string, len(subjects))
	resolved := make([]resolvedAccessSubject, 0, len(subjects))

	for _, sub := range subjects {
		kind, ok := effectiveAccessSubjectKind(sub.Kind)
		if !ok {
			return nil, fmt.Errorf("unsupported subject kind %q for subject %q", sub.Kind, sub.Name)
		}
		role := sub.Role
		if role == "" {
			role = naming.AccessRoleRunner
		}
		clusterRole, ok := naming.AccessRoleClusterRole(role)
		if !ok {
			return nil, fmt.Errorf("unsupported access role %q for subject %q", role, sub.Name)
		}
		if strings.TrimSpace(sub.Name) == "" {
			return nil, fmt.Errorf("invalid subject name %q", sub.Name)
		}
		if kind != v1.AccessSubjectKindServiceAccount && strings.HasPrefix(sub.Name, "system:") {
			return nil, fmt.Errorf("reserved %s subject %q starting with %q is forbidden", kind, sub.Name, "system:")
		}

		item := resolvedAccessSubject{
			sub:         sub,
			kind:        kind,
			role:        role,
			clusterRole: clusterRole,
		}
		switch kind {
		case v1.AccessSubjectKindServiceAccount:
			saName := naming.NamespaceAccountName(ns, sub.Name)
			if saName == "" {
				return nil, fmt.Errorf("invalid subject name %q", sub.Name)
			}
			if prev, dup := seenSA[saName]; dup {
				return nil, fmt.Errorf("subject name collision: %q and %q map to ServiceAccount %s", prev, sub.Name, saName)
			}
			seenSA[saName] = sub.Name
			item.saName = saName
			item.rbName = naming.TenantRoleBindingName(saName)
			item.rbacSubject = rbacv1.Subject{
				Kind:      rbacv1.ServiceAccountKind,
				Name:      saName,
				Namespace: accountsNS,
			}
		case v1.AccessSubjectKindUser:
			item.rbName = externalSubjectRoleBindingName(ns, kind, sub.Name)
			item.rbacSubject = rbacv1.Subject{
				Kind:     rbacv1.UserKind,
				APIGroup: rbacv1.GroupName,
				Name:     sub.Name,
			}
		case v1.AccessSubjectKindGroup:
			item.rbName = externalSubjectRoleBindingName(ns, kind, sub.Name)
			item.rbacSubject = rbacv1.Subject{
				Kind:     rbacv1.GroupKind,
				APIGroup: rbacv1.GroupName,
				Name:     sub.Name,
			}
		}
		if prev, dup := seenRB[item.rbName]; dup {
			return nil, fmt.Errorf("subject name collision: %q and %q map to RoleBinding %s", prev, sub.Name, item.rbName)
		}
		seenRB[item.rbName] = sub.Name
		resolved = append(resolved, item)
	}
	return resolved, nil
}

type accessSubjectKey struct {
	kind string
	name string
}

func makeAccessSubjectKey(kind, name string) accessSubjectKey {
	effKind, ok := effectiveAccessSubjectKind(kind)
	if !ok {
		effKind = kind
	}
	return accessSubjectKey{kind: effKind, name: name}
}

func (r *NamespaceAccessReconciler) reconcileSubjects(
	ctx context.Context, na, orig *v1.NamespaceAccess, ns string,
) ([]v1.NamespaceAccessAccountStatus, time.Duration, error) {
	accountsNS := r.accountsNamespace()
	now := r.now()

	prevObserved := make(map[accessSubjectKey]int64, len(orig.Status.Accounts))
	prevState := make(map[accessSubjectKey]string, len(orig.Status.Accounts))
	for _, acc := range orig.Status.Accounts {
		key := makeAccessSubjectKey(acc.Kind, acc.Name)
		prevObserved[key] = acc.ObservedRevokeNonce
		prevState[key] = acc.State
	}

	resolved, err := resolveAccessSubjects(ns, accountsNS, na.Spec.Subjects)
	if err != nil {
		return nil, 0, err
	}

	desiredSAs := make(map[string]struct{}, len(resolved))
	desiredRBs := make(map[string]struct{}, len(resolved))
	managedSANames := make([]string, 0, len(resolved))
	adminSubjects := make([]rbacv1.Subject, 0)
	statuses := make([]v1.NamespaceAccessAccountStatus, 0, len(resolved))
	var requeueAfter time.Duration

	for _, item := range resolved {
		sub := item.sub
		key := makeAccessSubjectKey(item.kind, sub.Name)
		labels := namespaceAccessLabels(ns, item.role)

		expired := sub.ExpiresAt != nil && !now.Before(sub.ExpiresAt.Time)
		if sub.ExpiresAt != nil && now.Before(sub.ExpiresAt.Time) {
			requeueAfter = minPositiveDuration(requeueAfter, sub.ExpiresAt.Sub(now))
		}

		var obsNonce int64
		var state string
		if expired {
			state = accessStateExpired
			if err := r.deleteOwnedRoleBinding(ctx, ns, item.rbName); err != nil {
				return nil, 0, fmt.Errorf("delete expired RoleBinding %s/%s: %w", ns, item.rbName, err)
			}
			if item.kind == v1.AccessSubjectKindServiceAccount {
				if err := r.deleteOwnedServiceAccount(ctx, accountsNS, ns, item.saName); err != nil {
					return nil, 0, fmt.Errorf("delete expired ServiceAccount %s/%s: %w", accountsNS, item.saName, err)
				}
				obsNonce = max(prevObserved[key], sub.RevokeNonce)
			}
			if prevState[key] != accessStateExpired {
				recordEventf(r.Recorder, na, corev1.EventTypeWarning, reasonSubjectExpired, "Expire",
					"Access for %s %q expired at %s", item.kind, sub.Name, sub.ExpiresAt.UTC().Format(time.RFC3339))
			}
		} else {
			if item.kind == v1.AccessSubjectKindServiceAccount {
				desiredSAs[item.saName] = struct{}{}
				var rotated bool
				obsNonce, rotated, err = r.ensureSubjectSA(ctx, accountsNS, ns, item.saName, sub, labels, prevObserved[key])
				if err != nil {
					return nil, 0, err
				}
				if rotated {
					recordEventf(r.Recorder, na, corev1.EventTypeNormal, reasonTokenRevoked, "RotateUID",
						"Rotated ServiceAccount %s/%s UID for subject %q (revokeNonce=%d)", accountsNS, item.saName, sub.Name, obsNonce)
				}
			}
			if sub.Suspended {
				state = accessStateSuspended
				if err := r.deleteOwnedRoleBinding(ctx, ns, item.rbName); err != nil {
					return nil, 0, fmt.Errorf("delete suspended RoleBinding %s/%s: %w", ns, item.rbName, err)
				}
			} else {
				state = accessStateActive
				desiredRBs[item.rbName] = struct{}{}
				if err := r.ensureSubjectRoleBinding(ctx, ns, item.rbName, item.rbacSubject, item.clusterRole, labels); err != nil {
					return nil, 0, err
				}
				if item.kind == v1.AccessSubjectKindServiceAccount {
					managedSANames = append(managedSANames, item.saName)
				}
				if item.role == naming.AccessRoleAdmin {
					adminSubjects = append(adminSubjects, item.rbacSubject)
				}
			}
		}

		statuses = append(statuses, v1.NamespaceAccessAccountStatus{
			Name:                sub.Name,
			Kind:                item.kind,
			ServiceAccount:      item.saName,
			Role:                item.role,
			State:               state,
			ObservedRevokeNonce: obsNonce,
			ExpiresAt:           sub.ExpiresAt.DeepCopy(),
		})
	}

	if err := r.pruneRemovedAccountsWithIndex(ctx, r.Client, true, accountsNS, ns, desiredSAs, desiredRBs); err != nil {
		return nil, 0, err
	}
	if err := r.reconcileDelegateIssuance(ctx, na.Spec.DelegateIssuance, accountsNS, ns, managedSANames, adminSubjects); err != nil {
		return nil, 0, err
	}
	return statuses, requeueAfter, nil
}

func (r *NamespaceAccessReconciler) ensureSubjectSA(
	ctx context.Context,
	accountsNS, ns, saName string,
	sub v1.NamespaceAccessSubject,
	labels map[string]string,
	prevObserved int64,
) (int64, bool, error) {
	reader := r.apiReader()
	cur := &corev1.ServiceAccount{}
	err := reader.Get(ctx, types.NamespacedName{Namespace: accountsNS, Name: saName}, cur)
	if apierrors.IsNotFound(err) {
		automount := false
		anns := map[string]string{
			naming.AnnotationSubject:              sub.Name,
			naming.AnnotationRevocationGeneration: strconv.FormatInt(sub.RevokeNonce, 10),
		}
		if sub.Suspended {
			anns[naming.AnnotationSuspended] = valueTrue
		}
		desired := &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:        saName,
				Namespace:   accountsNS,
				Labels:      labels,
				Annotations: anns,
			},
			AutomountServiceAccountToken: &automount,
		}
		if err := r.Create(ctx, desired); err != nil {
			return 0, false, fmt.Errorf("create ServiceAccount %s/%s: %w", accountsNS, saName, err)
		}
		return sub.RevokeNonce, false, nil
	}
	if err != nil {
		return 0, false, err
	}

	if cur.Labels[naming.LabelOwnerKind] != naming.OwnerKindNamespaceAccess ||
		cur.Labels[naming.LabelAccessNamespace] != ns {
		return 0, false, fmt.Errorf("ServiceAccount %s/%s is not owned by NamespaceAccess %s", accountsNS, saName, ns)
	}

	obs := max(prevObserved, identity.ParseGeneration(cur.Annotations[naming.AnnotationRevocationGeneration]))
	rotated := false
	if sub.RevokeNonce > obs {
		rotSA, _, rotErr := identity.RotateServiceAccountUID(
			ctx, identity.NewClientSAStore(r.Client, reader), accountsNS, saName, identity.RotateOptions{},
		)
		if rotErr != nil {
			return obs, false, rotErr
		}
		cur = rotSA
		obs = sub.RevokeNonce
		rotated = true
	}

	// Sync metadata (role label, suspended annotation, revocation generation) without replacing UID.
	updated := cur.DeepCopy()
	if updated.Labels == nil {
		updated.Labels = map[string]string{}
	}
	maps.Copy(updated.Labels, labels)
	if updated.Annotations == nil {
		updated.Annotations = map[string]string{}
	}
	updated.Annotations[naming.AnnotationSubject] = sub.Name
	updated.Annotations[naming.AnnotationRevocationGeneration] = strconv.FormatInt(obs, 10)
	if sub.Suspended {
		updated.Annotations[naming.AnnotationSuspended] = valueTrue
	} else {
		delete(updated.Annotations, naming.AnnotationSuspended)
	}
	if !maps.Equal(cur.Labels, updated.Labels) || !maps.Equal(cur.Annotations, updated.Annotations) {
		if err := r.Patch(ctx, updated, client.MergeFrom(cur)); err != nil {
			return obs, rotated, fmt.Errorf("update ServiceAccount %s/%s metadata: %w", accountsNS, saName, err)
		}
	}
	return obs, rotated, nil
}

func (r *NamespaceAccessReconciler) deleteOwnedServiceAccount(ctx context.Context, accountsNS, ns, saName string) error {
	cur := &corev1.ServiceAccount{}
	err := r.apiReader().Get(ctx, types.NamespacedName{Namespace: accountsNS, Name: saName}, cur)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !namespaceAccessOwned(cur.Labels, ns) {
		return nil
	}
	return client.IgnoreNotFound(r.Delete(ctx, cur))
}

func (r *NamespaceAccessReconciler) ensureSubjectRoleBinding(
	ctx context.Context,
	ns, rbName string,
	subject rbacv1.Subject,
	clusterRole string,
	labels map[string]string,
) error {
	desired := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      rbName,
			Namespace: ns,
			Labels:    labels,
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     clusterRole,
		},
		Subjects: []rbacv1.Subject{subject},
	}
	cur := &rbacv1.RoleBinding{}
	err := r.apiReader().Get(ctx, types.NamespacedName{Namespace: ns, Name: rbName}, cur)
	if apierrors.IsNotFound(err) {
		return r.Create(ctx, desired)
	}
	if err != nil {
		return err
	}
	if !namespaceAccessOwned(cur.Labels, ns) {
		return fmt.Errorf("RoleBinding %s/%s is not owned by NamespaceAccess %s", ns, rbName, ns)
	}
	if cur.RoleRef != desired.RoleRef {
		// RoleRef is immutable in Kubernetes; delete and recreate when role changes.
		if err := r.Delete(ctx, cur); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		return r.Create(ctx, desired)
	}
	updated := cur.DeepCopy()
	updated.Labels = labels
	updated.Subjects = desired.Subjects
	if !maps.Equal(cur.Labels, updated.Labels) || !slices.Equal(cur.Subjects, updated.Subjects) {
		return r.Patch(ctx, updated, client.MergeFrom(cur))
	}
	return nil
}

// deleteOwnedRoleBinding removes a RoleBinding only when NamespaceAccess wrote it, so a
// tenant-owned binding that happens to share the name is never deleted by accident.
func (r *NamespaceAccessReconciler) deleteOwnedRoleBinding(ctx context.Context, ns, name string) error {
	cur := &rbacv1.RoleBinding{}
	err := r.apiReader().Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, cur)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !namespaceAccessOwned(cur.Labels, ns) {
		return nil
	}
	return client.IgnoreNotFound(r.Delete(ctx, cur))
}

func namespaceAccessOwned(labels map[string]string, ns string) bool {
	return labels[naming.LabelOwnerKind] == naming.OwnerKindNamespaceAccess &&
		labels[naming.LabelAccessNamespace] == ns
}

func (r *NamespaceAccessReconciler) pruneRemovedAccounts(
	ctx context.Context,
	reader client.Reader,
	accountsNS, ns string,
	desiredSAs, desiredRBs map[string]struct{},
) error {
	useIndex := false
	if reader != nil && r.Client != nil {
		rt, ct := reflect.TypeOf(reader), reflect.TypeOf(r.Client)
		if rt.Comparable() && ct.Comparable() {
			useIndex = reader == r.Client
		}
	}
	return r.pruneRemovedAccountsWithIndex(ctx, reader, useIndex, accountsNS, ns, desiredSAs, desiredRBs)
}

func (r *NamespaceAccessReconciler) pruneRemovedAccountsWithIndex(
	ctx context.Context,
	reader client.Reader,
	useIndex bool,
	accountsNS, ns string,
	desiredSAs, desiredRBs map[string]struct{},
) error {
	match := client.MatchingLabels{
		naming.LabelOwnerKind:       naming.OwnerKindNamespaceAccess,
		naming.LabelAccessNamespace: ns,
	}
	saList := &corev1.ServiceAccountList{}
	var saErr error
	if useIndex {
		saErr = reader.List(ctx, saList, client.InNamespace(accountsNS), client.MatchingFields{IndexAccessNamespace: ns})
	}
	if !useIndex || isMissingIndexError(saErr) {
		saErr = reader.List(ctx, saList, client.InNamespace(accountsNS), match)
	}
	if saErr != nil && !apierrors.IsNotFound(saErr) {
		return saErr
	}
	for i := range saList.Items {
		sa := &saList.Items[i]
		if !namespaceAccessOwned(sa.Labels, ns) {
			continue
		}
		if _, keep := desiredSAs[sa.Name]; keep {
			continue
		}
		if err := client.IgnoreNotFound(r.Delete(ctx, sa)); err != nil {
			return err
		}
	}

	rbList := &rbacv1.RoleBindingList{}
	var rbErr error
	if useIndex {
		rbErr = reader.List(ctx, rbList, client.InNamespace(ns), client.MatchingFields{IndexAccessNamespace: ns})
	}
	if !useIndex || isMissingIndexError(rbErr) {
		rbErr = reader.List(ctx, rbList, client.InNamespace(ns), match)
	}
	if rbErr != nil && !apierrors.IsNotFound(rbErr) {
		return rbErr
	}
	for i := range rbList.Items {
		rb := &rbList.Items[i]
		if !namespaceAccessOwned(rb.Labels, ns) {
			continue
		}
		if _, keep := desiredRBs[rb.Name]; keep {
			continue
		}
		if err := client.IgnoreNotFound(r.Delete(ctx, rb)); err != nil {
			return err
		}
	}
	return nil
}

func (r *NamespaceAccessReconciler) reconcileDelegateIssuance(
	ctx context.Context,
	enabled bool,
	accountsNS, ns string,
	managedSAs []string,
	adminSubjects []rbacv1.Subject,
) error {
	issuerName := naming.NamespaceIssuerRoleName(ns)
	if !enabled || len(managedSAs) == 0 || len(adminSubjects) == 0 {
		if err := client.IgnoreNotFound(r.Delete(ctx, &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: issuerName, Namespace: accountsNS},
		})); err != nil {
			return err
		}
		return client.IgnoreNotFound(r.Delete(ctx, &rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: issuerName, Namespace: accountsNS},
		}))
	}

	sortedSAs := slices.Clone(managedSAs)
	slices.Sort(sortedSAs)
	subjects := slices.Clone(adminSubjects)
	slices.SortFunc(subjects, func(a, b rbacv1.Subject) int {
		if c := strings.Compare(a.Kind, b.Kind); c != 0 {
			return c
		}
		if c := strings.Compare(a.Namespace, b.Namespace); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	subjects = slices.Compact(subjects)

	labels := map[string]string{
		naming.LabelManagedBy:       naming.ManagedBy,
		naming.LabelOwnerKind:       naming.OwnerKindNamespaceAccess,
		naming.LabelAccessNamespace: ns,
	}
	role := &rbacv1.Role{
		TypeMeta: metav1.TypeMeta{APIVersion: rbacAPIVersion, Kind: "Role"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      issuerName,
			Namespace: accountsNS,
			Labels:    labels,
		},
		Rules: []rbacv1.PolicyRule{{
			APIGroups:     []string{""},
			Resources:     []string{"serviceaccounts/token"},
			ResourceNames: sortedSAs,
			Verbs:         []string{"create"},
		}},
	}
	if err := apply(ctx, r.Client, role); err != nil {
		return fmt.Errorf("apply delegated issuer Role %s/%s: %w", accountsNS, issuerName, err)
	}

	rb := &rbacv1.RoleBinding{
		TypeMeta: metav1.TypeMeta{APIVersion: rbacAPIVersion, Kind: "RoleBinding"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      issuerName,
			Namespace: accountsNS,
			Labels:    labels,
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "Role",
			Name:     issuerName,
		},
		Subjects: subjects,
	}
	if err := apply(ctx, r.Client, rb); err != nil {
		return fmt.Errorf("apply delegated issuer RoleBinding %s/%s: %w", accountsNS, issuerName, err)
	}
	return nil
}

func (r *NamespaceAccessReconciler) finalize(ctx context.Context, ns string) error {
	return r.revokeAll(ctx, ns)
}

// revokeAll tears down every NamespaceAccess-managed identity for ns: the delegated
// issuer Role/RoleBinding, the tenant RoleBindings, and the wsn-* ServiceAccounts.
// Dropping the ServiceAccount invalidates all previously issued tokens.
func (r *NamespaceAccessReconciler) revokeAll(ctx context.Context, ns string) error {
	if err := r.reconcileDelegateIssuance(ctx, false, r.accountsNamespace(), ns, nil, nil); err != nil {
		return err
	}
	return r.pruneRemovedAccountsWithIndex(ctx, r.apiReader(), false, r.accountsNamespace(), ns, nil, nil)
}

func namespaceAccessLabels(ns, role string) map[string]string {
	return map[string]string{
		naming.LabelManagedBy:       naming.ManagedBy,
		naming.LabelIdentityTier:    naming.IdentityTierTenant,
		naming.LabelAccessRole:      role,
		naming.LabelAccessNamespace: ns,
		naming.LabelOwnerKind:       naming.OwnerKindNamespaceAccess,
	}
}

func (r *NamespaceAccessReconciler) SetupWithManager(mgr ctrl.Manager) error {
	byAccessNamespace := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		if target := o.GetLabels()[naming.LabelAccessNamespace]; target != "" {
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: target}}}
		}
		return nil
	})
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.NamespaceAccess{}, builder.WithPredicates(childSpecOrOwnershipPredicate)).
		Watches(&corev1.Namespace{}, byNamespaceName(), builder.WithPredicates(namespaceRelevantPredicate)).
		Watches(&corev1.ServiceAccount{},
			byAccessNamespace,
			builder.WithPredicates(ownerKindPredicate(naming.OwnerKindNamespaceAccess))).
		Watches(&rbacv1.RoleBinding{},
			byOwnerKindNamespace(naming.OwnerKindNamespaceAccess),
			builder.WithPredicates(ownerKindPredicate(naming.OwnerKindNamespaceAccess))).
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("namespaceaccess").
		Complete(r)
}
