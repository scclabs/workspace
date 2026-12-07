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
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/identity"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func identityTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("add clientgo scheme: %v", err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatalf("add workspace scheme: %v", err)
	}
	return s
}

func TestEnsureNamespaceRejectsReservedNamespaces(t *testing.T) {
	s := identityTestScheme(t)
	ctx := context.Background()
	cfg := &platform.Config{}

	reserved := []string{
		"kube-system",
		"kube-public",
		"kube-custom",
		"default",
		"workspace-system",
		"workspace-accounts",
		"workspace-managers",
		"custom-accounts",
		"custom-managers",
	}
	for _, nsName := range reserved {
		t.Run(nsName, func(t *testing.T) {
			existing := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}}
			fc := fake.NewClientBuilder().WithScheme(s).WithObjects(existing).Build()
			r := &WorkspaceReconciler{
				Client:            fc,
				APIReader:         fc,
				Config:            &platform.Loader{Namespace: "workspace-system"},
				AccountsNamespace: "custom-accounts",
				ManagersNamespace: "custom-managers",
			}
			ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "evil"}, Spec: v1.WorkspaceSpec{Namespace: nsName}}
			_, _, err := r.ensureNamespaceWithAdopted(ctx, ws, ws, cfg, nsName)
			if err == nil {
				t.Fatalf("expected reserved namespace %q to be rejected", nsName)
			}
			gotNS := &corev1.Namespace{}
			if getErr := fc.Get(ctx, types.NamespacedName{Name: nsName}, gotNS); getErr != nil {
				t.Fatalf("get namespace: %v", getErr)
			}
			if gotNS.Labels[naming.LabelWorkspace] != "" {
				t.Fatalf("reserved namespace %q must never be labelled with %s", nsName, naming.LabelWorkspace)
			}
		})
	}
}

func TestEnsurePlatformClientRoleBindingAggregation(t *testing.T) {
	s := identityTestScheme(t)
	ctx := context.Background()
	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-llm"}}

	saB := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wsm-beta",
			Namespace: "workspace-managers",
			Labels: map[string]string{
				naming.LabelManagedBy:    naming.ManagedBy,
				naming.LabelIdentityTier: naming.IdentityTierPlatform,
			},
		},
	}
	saA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wsm-alpha",
			Namespace: "workspace-managers",
			Labels: map[string]string{
				naming.LabelManagedBy:    naming.ManagedBy,
				naming.LabelIdentityTier: naming.IdentityTierPlatform,
			},
		},
	}
	saSuspended := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wsm-paused",
			Namespace: "workspace-managers",
			Labels: map[string]string{
				naming.LabelManagedBy:    naming.ManagedBy,
				naming.LabelIdentityTier: naming.IdentityTierPlatform,
			},
			Annotations: map[string]string{naming.AnnotationSuspended: "true"},
		},
	}
	legacySA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "workspace-platform-client",
			Namespace: "kubeport-system",
		},
	}
	fc := fake.NewClientBuilder().WithScheme(s).WithObjects(saB, saA, saSuspended, legacySA).Build()
	r := &WorkspaceReconciler{
		Client:                  fc,
		APIReader:               fc,
		PlatformClientSA:        "workspace-platform-client",
		PlatformClientNamespace: "kubeport-system",
		AccountsNamespace:       "workspace-accounts",
		ManagersNamespace:       "workspace-managers",
	}

	if err := r.ensurePlatformClientRoleBinding(ctx, ws, "team-llm"); err != nil {
		t.Fatalf("ensurePlatformClientRoleBinding: %v", err)
	}
	rb := &rbacv1.RoleBinding{}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: "team-llm", Name: naming.PlatformManagersRoleBindingName}, rb); err != nil {
		t.Fatalf("get aggregated RoleBinding: %v", err)
	}
	if rb.Labels[naming.LabelManagedBy] != naming.ManagedBy || rb.Labels[naming.LabelWorkspace] != "team-llm" {
		t.Fatalf("unexpected labels on aggregated RoleBinding: %+v", rb.Labels)
	}
	if rb.RoleRef.Kind != "ClusterRole" || rb.RoleRef.Name != naming.ClusterRoleWorkspaceAdmin {
		t.Fatalf("unexpected roleRef: %+v", rb.RoleRef)
	}
	if len(rb.Subjects) != 3 {
		t.Fatalf("expected 3 active sorted subjects (skipping suspended), got %+v", rb.Subjects)
	}
	if rb.Subjects[0].Namespace != "kubeport-system" || rb.Subjects[0].Name != "workspace-platform-client" ||
		rb.Subjects[1].Namespace != "workspace-managers" || rb.Subjects[1].Name != "wsm-alpha" ||
		rb.Subjects[2].Namespace != "workspace-managers" || rb.Subjects[2].Name != "wsm-beta" {
		t.Fatalf("subjects not sorted/filtered properly: %+v", rb.Subjects)
	}

	// Suspending all active SAs removes workspace-platform-managers cleanly.
	saA.Annotations = map[string]string{naming.AnnotationSuspended: "true"}
	saB.Annotations = map[string]string{naming.AnnotationSuspended: "true"}
	if err := fc.Update(ctx, saA); err != nil {
		t.Fatal(err)
	}
	if err := fc.Update(ctx, saB); err != nil {
		t.Fatal(err)
	}
	if err := fc.Delete(ctx, legacySA); err != nil {
		t.Fatal(err)
	}
	if err := r.ensurePlatformClientRoleBinding(ctx, ws, "team-llm"); err != nil {
		t.Fatalf("ensurePlatformClientRoleBinding after suspend: %v", err)
	}
	err := fc.Get(ctx, types.NamespacedName{Namespace: "team-llm", Name: naming.PlatformManagersRoleBindingName}, &rbacv1.RoleBinding{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected workspace-platform-managers to be deleted when no active platform SAs remain, got err=%v", err)
	}
}

func TestFinalizeIdentityRetainAndNamespaceConflictSafety(t *testing.T) {
	s := identityTestScheme(t)
	ctx := context.Background()

	// 1) Normal Workspace with Retain deletionPolicy cleans SAs and all workspace RoleBindings while retaining NS.
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-retain"},
		Spec:       v1.WorkspaceSpec{DeletionPolicy: v1.DeletionRetain},
	}
	wsNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-retain",
			Labels: map[string]string{naming.LabelWorkspace: "team-retain"},
		},
	}
	tenantSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wsa-team-retain-alice",
			Namespace: "workspace-accounts",
			Labels:    map[string]string{naming.LabelWorkspace: "team-retain", naming.LabelManagedBy: naming.ManagedBy},
		},
	}
	legacySA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "tenant-team-retain",
			Namespace: "workspace-accounts",
		},
	}
	otherTenantSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wsa-team-other-bob",
			Namespace: "workspace-accounts",
			Labels:    map[string]string{naming.LabelWorkspace: "team-other"},
		},
	}
	aggRB := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: naming.PlatformManagersRoleBindingName, Namespace: "team-retain"}}
	legacyAdminRB := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "workspace-platform-client-admin", Namespace: "team-retain"}}
	legacyRunnerRB := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "tenant-team-retain-runner", Namespace: "team-retain"}}
	tenantRB := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wsa-team-retain-alice-binding",
			Namespace: "team-retain",
			Labels:    map[string]string{naming.LabelWorkspace: "team-retain", naming.LabelManagedBy: naming.ManagedBy},
		},
	}
	unrelatedRB := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "custom-user-rb", Namespace: "team-retain"}}

	fc := fake.NewClientBuilder().WithScheme(s).WithObjects(
		wsNS, tenantSA, legacySA, otherTenantSA, aggRB, legacyAdminRB, legacyRunnerRB, tenantRB, unrelatedRB,
	).Build()
	r := &WorkspaceReconciler{
		Client:            fc,
		APIReader:         fc,
		PlatformClientSA:  "workspace-platform-client",
		AccountsNamespace: "workspace-accounts",
		ManagersNamespace: "workspace-managers",
	}

	if err := r.finalizeIdentity(ctx, ws, "team-retain"); err != nil {
		t.Fatalf("finalizeIdentity: %v", err)
	}
	for _, saName := range []string{"wsa-team-retain-alice", "tenant-team-retain"} {
		if err := fc.Get(ctx, types.NamespacedName{Namespace: "workspace-accounts", Name: saName}, &corev1.ServiceAccount{}); !apierrors.IsNotFound(err) {
			t.Errorf("expected SA %s to be deleted, got err=%v", saName, err)
		}
	}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: "workspace-accounts", Name: "wsa-team-other-bob"}, &corev1.ServiceAccount{}); err != nil {
		t.Errorf("other workspace SA must not be deleted: %v", err)
	}
	for _, rbName := range []string{
		naming.PlatformManagersRoleBindingName,
		"workspace-platform-client-admin",
		"tenant-team-retain-runner",
		"wsa-team-retain-alice-binding",
	} {
		if err := fc.Get(ctx, types.NamespacedName{Namespace: "team-retain", Name: rbName}, &rbacv1.RoleBinding{}); !apierrors.IsNotFound(err) {
			t.Errorf("expected RoleBinding %s to be deleted on Retain finalize, got err=%v", rbName, err)
		}
	}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: "team-retain", Name: "custom-user-rb"}, &rbacv1.RoleBinding{}); err != nil {
		t.Errorf("unrelated custom RoleBinding must remain intact: %v", err)
	}

	// 2) NamespaceConflict workspace pointing to kube-system must NEVER touch kube-system RoleBindings.
	kubeSystemNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-system"}}
	kubeSystemRB := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.PlatformManagersRoleBindingName,
			Namespace: "kube-system",
			Labels:    map[string]string{naming.LabelWorkspace: "evil-ws"},
		},
	}
	evilSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wsa-evil-ws-attacker",
			Namespace: "workspace-accounts",
			Labels:    map[string]string{naming.LabelWorkspace: "evil-ws"},
		},
	}
	fc2 := fake.NewClientBuilder().WithScheme(s).WithObjects(kubeSystemNS, kubeSystemRB, evilSA).Build()
	r2 := &WorkspaceReconciler{
		Client:            fc2,
		APIReader:         fc2,
		AccountsNamespace: "workspace-accounts",
		ManagersNamespace: "workspace-managers",
	}
	evilWS := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "evil-ws"}, Spec: v1.WorkspaceSpec{Namespace: "kube-system"}}
	if err := r2.finalizeIdentity(ctx, evilWS, "kube-system"); err != nil {
		t.Fatalf("finalizeIdentity conflict case: %v", err)
	}
	if err := fc2.Get(ctx, types.NamespacedName{Namespace: "kube-system", Name: naming.PlatformManagersRoleBindingName}, &rbacv1.RoleBinding{}); err != nil {
		t.Fatalf("kube-system RoleBinding must NEVER be touched by NamespaceConflict finalize: %v", err)
	}
	if err := fc2.Get(ctx, types.NamespacedName{Namespace: "workspace-accounts", Name: "wsa-evil-ws-attacker"}, &corev1.ServiceAccount{}); !apierrors.IsNotFound(err) {
		t.Fatalf("evil workspace SA in workspace-accounts should still be cleaned up, got err=%v", err)
	}
}

func TestPlatformSAPredicate(t *testing.T) {
	pred := platformSAPredicate("workspace-managers")
	platSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wsm-kp",
			Namespace: "workspace-managers",
			Labels: map[string]string{
				naming.LabelManagedBy:    naming.ManagedBy,
				naming.LabelIdentityTier: naming.IdentityTierPlatform,
			},
		},
	}
	otherNSSA := platSA.DeepCopy()
	otherNSSA.Namespace = "workspace-accounts"

	if !pred.Create(event.CreateEvent{Object: platSA}) {
		t.Fatal("expected platform SA create to match predicate")
	}
	if pred.Create(event.CreateEvent{Object: otherNSSA}) {
		t.Fatal("expected non-managers NS SA create to be ignored")
	}
	suspendedSA := platSA.DeepCopy()
	suspendedSA.Annotations = map[string]string{naming.AnnotationSuspended: "true"}
	if !pred.Update(event.UpdateEvent{ObjectOld: platSA, ObjectNew: suspendedSA}) {
		t.Fatal("expected suspended annotation toggle to trigger reconcile")
	}
	auditOnlySA := platSA.DeepCopy()
	auditOnlySA.Annotations = map[string]string{naming.AnnotationLastIssuedAt: "2026-12-04T00:00:00Z"}
	if pred.Update(event.UpdateEvent{ObjectOld: platSA, ObjectNew: auditOnlySA}) {
		t.Fatal("expected audit-only annotation update not to trigger workspace reconcile")
	}
	if !pred.Delete(event.DeleteEvent{Object: platSA}) {
		t.Fatal("expected platform SA delete to match predicate")
	}
	if pred.Generic(event.GenericEvent{Object: client.Object(platSA)}) {
		t.Fatal("expected generic event to be ignored")
	}
}

func TestEnsurePlatformClientRoleBindingRemovesLegacyAdminBinding(t *testing.T) {
	s := identityTestScheme(t)
	ctx := context.Background()
	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-llm"}}
	legacySA := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{
		Name:      "workspace-platform-client",
		Namespace: "workspace-system",
	}}
	legacyRB := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{
		Name: "workspace-platform-client-admin", Namespace: "team-llm",
	}}
	fc := fake.NewClientBuilder().WithScheme(s).WithObjects(legacySA, legacyRB).Build()
	r := &WorkspaceReconciler{
		Client:                  fc,
		APIReader:               fc,
		PlatformClientSA:        "workspace-platform-client",
		PlatformClientNamespace: "workspace-system",
	}

	if err := r.ensurePlatformClientRoleBinding(ctx, ws, "team-llm"); err != nil {
		t.Fatalf("ensurePlatformClientRoleBinding: %v", err)
	}
	err := fc.Get(ctx, types.NamespacedName{Namespace: "team-llm", Name: "workspace-platform-client-admin"}, &rbacv1.RoleBinding{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected legacy <sa>-admin RoleBinding to be removed on reconcile, got err=%v", err)
	}
	agg := &rbacv1.RoleBinding{}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: "team-llm", Name: naming.PlatformManagersRoleBindingName}, agg); err != nil {
		t.Fatalf("get aggregated RoleBinding: %v", err)
	}
	if len(agg.Subjects) != 1 || agg.Subjects[0].Name != "workspace-platform-client" {
		t.Fatalf("expected legacy SA merged into aggregated RoleBinding, got %+v", agg.Subjects)
	}
}

func TestFinalizeIdentityToleratesForbiddenServiceAccountDelete(t *testing.T) {
	s := identityTestScheme(t)
	ctx := context.Background()
	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-forbidden"}, Spec: v1.WorkspaceSpec{DeletionPolicy: v1.DeletionRetain}}
	wsNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:   "team-forbidden",
		Labels: map[string]string{naming.LabelWorkspace: "team-forbidden"},
	}}
	tenantSA := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{
		Name:      "wsa-team-forbidden-alice",
		Namespace: "workspace-accounts",
		Labels:    map[string]string{naming.LabelWorkspace: "team-forbidden"},
	}}
	tenantRB := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{
		Name:      "wsa-team-forbidden-alice-binding",
		Namespace: "team-forbidden",
		Labels:    map[string]string{naming.LabelWorkspace: "team-forbidden"},
	}}
	fc := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(wsNS, tenantSA, tenantRB).
		WithInterceptorFuncs(interceptor.Funcs{
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if _, ok := obj.(*corev1.ServiceAccount); ok {
					return apierrors.NewForbidden(corev1.Resource("serviceaccounts"), obj.GetName(), errors.New("denied"))
				}
				return c.Delete(ctx, obj, opts...)
			},
		}).
		Build()
	r := &WorkspaceReconciler{Client: fc, APIReader: fc}

	if err := r.finalizeIdentity(ctx, ws, "team-forbidden"); err != nil {
		t.Fatalf("finalizeIdentity must not fail on Forbidden ServiceAccount delete: %v", err)
	}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: "team-forbidden", Name: "wsa-team-forbidden-alice-binding"}, &rbacv1.RoleBinding{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected tenant RoleBinding to be removed even when SA delete is forbidden, got err=%v", err)
	}
}

func TestNamespaceAccessOIDCUsersGroupsTTLAndEvents(t *testing.T) {
	s := identityTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)

	const nsName = "oidc-team"
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   nsName,
			Labels: map[string]string{naming.LabelAccessEnabled: valueTrue},
		},
	}
	longEmail := "very.long.department.ml.researcher.alice.example@sub.corp.example.com"
	punctEmailA := "alice.smith@example.com"
	punctEmailB := "alice-smith@example.com"
	expSoon := metav1.NewTime(now.Add(30 * time.Minute))
	expLater := metav1.NewTime(now.Add(2 * time.Hour))

	na := &v1.NamespaceAccess{
		ObjectMeta: metav1.ObjectMeta{Name: nsName, Generation: 1},
		Spec: v1.NamespaceAccessSpec{
			DelegateIssuance: true,
			Subjects: []v1.NamespaceAccessSubject{
				{Name: "ci-bot", Role: naming.AccessRoleRunner, ExpiresAt: &expSoon},
				{Kind: v1.AccessSubjectKindUser, Name: longEmail, Role: naming.AccessRoleAdmin, ExpiresAt: &expLater},
				{Kind: v1.AccessSubjectKindUser, Name: punctEmailA, Role: naming.AccessRoleView},
				{Kind: v1.AccessSubjectKindUser, Name: punctEmailB, Role: naming.AccessRoleView},
				{Kind: v1.AccessSubjectKindGroup, Name: "oidc:ml-platform-devs", Role: naming.AccessRoleRunner},
			},
		},
	}

	var nextUID int
	fc := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(na).
		WithObjects(ns, na).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if sa, ok := obj.(*corev1.ServiceAccount); ok && sa.UID == "" {
					nextUID++
					sa.UID = types.UID(strings.Repeat("u", nextUID))
				}
				return c.Create(ctx, obj, opts...)
			},
		}).
		Build()

	rec := events.NewFakeRecorder(32)
	r := &NamespaceAccessReconciler{
		Client:    fc,
		APIReader: fc,
		Recorder:  rec,
		Now:       func() time.Time { return now },
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: nsName}}

	// 1. Initial reconcile provisions 1 SA + 5 RoleBindings + delegated issuer RoleBinding with OIDC User admin!
	res, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("Reconcile initial: %v", err)
	}
	if res.RequeueAfter != 30*time.Minute {
		t.Fatalf("RequeueAfter = %v, want 30m (earliest ExpiresAt)", res.RequeueAfter)
	}

	saList := &corev1.ServiceAccountList{}
	if err := fc.List(ctx, saList, client.InNamespace(naming.AccountsNamespace)); err != nil {
		t.Fatal(err)
	}
	if len(saList.Items) != 1 || saList.Items[0].Name != naming.NamespaceAccountName(nsName, "ci-bot") {
		t.Fatalf("expected exactly 1 SA (for ci-bot only, none for User/Group), got %+v", saList.Items)
	}

	rbList := &rbacv1.RoleBindingList{}
	if err := fc.List(ctx, rbList, client.InNamespace(nsName)); err != nil {
		t.Fatal(err)
	}
	if len(rbList.Items) != 5 {
		t.Fatalf("expected 5 RoleBindings, got %d", len(rbList.Items))
	}
	var foundLongUser, foundGroup bool
	for _, rb := range rbList.Items {
		if len(rb.Name) > 63 {
			t.Fatalf("RoleBinding name %q exceeds 63 chars", rb.Name)
		}
		if len(rb.Subjects) == 1 && rb.Subjects[0].Kind == rbacv1.UserKind && rb.Subjects[0].Name == longEmail {
			foundLongUser = true
			if rb.Subjects[0].APIGroup != rbacv1.GroupName || rb.RoleRef.Name != naming.ClusterRoleWorkspaceAdmin {
				t.Fatalf("unexpected User RoleBinding: %+v", rb)
			}
		}
		if len(rb.Subjects) == 1 && rb.Subjects[0].Kind == rbacv1.GroupKind && rb.Subjects[0].Name == "oidc:ml-platform-devs" {
			foundGroup = true
			if rb.Subjects[0].APIGroup != rbacv1.GroupName || rb.RoleRef.Name != naming.ClusterRoleExternalRunner {
				t.Fatalf("unexpected Group RoleBinding: %+v", rb)
			}
		}
	}
	if !foundLongUser || !foundGroup {
		t.Fatalf("expected User and Group RoleBindings: longUser=%v group=%v", foundLongUser, foundGroup)
	}

	// Verify OIDC User admin is bound in delegated issuer RoleBinding.
	issuerRB := &rbacv1.RoleBinding{}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: naming.NamespaceIssuerRoleName(nsName)}, issuerRB); err != nil {
		t.Fatalf("expected delegated issuer RoleBinding for OIDC User admin: %v", err)
	}
	if len(issuerRB.Subjects) != 1 || issuerRB.Subjects[0].Kind != rbacv1.UserKind || issuerRB.Subjects[0].Name != longEmail {
		t.Fatalf("unexpected issuer RoleBinding subjects: %+v", issuerRB.Subjects)
	}

	// Verify modular_ready metric is 1.
	if val, ok := gatherControllerMetric(t, "workspace_modular_ready", map[string]string{
		"kind": naming.OwnerKindNamespaceAccess, "name": nsName,
	}); !ok || val != 1 {
		t.Fatalf("expected workspace_modular_ready=1 for NamespaceAccess, got val=%v ok=%v", val, ok)
	}

	// 2. Increment RevokeNonce on ci-bot -> rotates SA UID and emits TokenRevoked Normal event.
	gotNA := &v1.NamespaceAccess{}
	_ = fc.Get(ctx, req.NamespacedName, gotNA)
	gotNA.Spec.Subjects[0].RevokeNonce = 1
	if err := fc.Update(ctx, gotNA); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile rotate: %v", err)
	}
	evs := drainEvents(rec)
	if !strings.Contains(strings.Join(evs, "\n"), reasonTokenRevoked) {
		t.Fatalf("expected TokenRevoked event on UID rotation, got %v", evs)
	}

	// 3. Advance clock to 45m (past ci-bot 30m TTL, before longEmail 2h TTL):
	// ci-bot RoleBinding AND SA are deleted, State=Expired, SubjectExpired Warning event emitted, RequeueAfter=1h15m!
	now = now.Add(45 * time.Minute)
	res, err = r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("Reconcile after ci-bot expiry: %v", err)
	}
	if res.RequeueAfter != 75*time.Minute {
		t.Fatalf("RequeueAfter = %v, want 1h15m for remaining expiring User", res.RequeueAfter)
	}
	_ = fc.Get(ctx, req.NamespacedName, gotNA)
	if gotNA.Status.Accounts[0].State != accessStateExpired || gotNA.Status.Accounts[0].Kind != v1.AccessSubjectKindServiceAccount {
		t.Fatalf("expected ci-bot Expired, got %+v", gotNA.Status.Accounts[0])
	}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: naming.NamespaceAccountName(nsName, "ci-bot")}, &corev1.ServiceAccount{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected expired SA deleted to invalidate old JWTs, got err=%v", err)
	}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: nsName, Name: naming.TenantRoleBindingName(naming.NamespaceAccountName(nsName, "ci-bot"))}, &rbacv1.RoleBinding{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected expired SA RoleBinding deleted, got err=%v", err)
	}
	evs = drainEvents(rec)
	if len(evs) != 1 || !strings.Contains(evs[0], reasonSubjectExpired) {
		t.Fatalf("expected 1 SubjectExpired Warning event, got %v", evs)
	}
	// Re-reconciling must NOT emit duplicate SubjectExpired event.
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if dup := drainEvents(rec); len(dup) != 0 {
		t.Fatalf("expected no duplicate SubjectExpired event, got %v", dup)
	}

	// 4. Advance clock past longEmail 2h TTL -> User RoleBinding deleted, State=Expired, SubjectExpired emitted.
	now = expLater.Add(time.Minute)
	res, err = r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("Reconcile after User expiry: %v", err)
	}
	if res.RequeueAfter != 0 {
		t.Fatalf("expected no RequeueAfter once all TTLs expired, got %v", res.RequeueAfter)
	}
	userRBName := externalSubjectRoleBindingName(nsName, v1.AccessSubjectKindUser, longEmail)
	if err := fc.Get(ctx, types.NamespacedName{Namespace: nsName, Name: userRBName}, &rbacv1.RoleBinding{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected expired User RoleBinding deleted, got err=%v", err)
	}
	evs = drainEvents(rec)
	if len(evs) != 1 || !strings.Contains(evs[0], reasonSubjectExpired) {
		t.Fatalf("expected SubjectExpired event for expired OIDC User, got %v", evs)
	}

	// 5. Removing access-enabled label emits AccessNotEnabled Warning event and revokes remaining RoleBindings.
	curNS := &corev1.Namespace{}
	_ = fc.Get(ctx, types.NamespacedName{Name: nsName}, curNS)
	delete(curNS.Labels, naming.LabelAccessEnabled)
	if err := fc.Update(ctx, curNS); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile access disabled: %v", err)
	}
	if evs := drainEvents(rec); !strings.Contains(strings.Join(evs, "\n"), reasonAccessNotEnabled) {
		t.Fatalf("expected AccessNotEnabled Warning event, got %v", evs)
	}

	// 6. Deleting NamespaceAccess cleans up modular_ready metric.
	_ = fc.Get(ctx, req.NamespacedName, gotNA)
	if err := fc.Delete(ctx, gotNA); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("finalize NamespaceAccess: %v", err)
	}
	if _, ok := gatherControllerMetric(t, "workspace_modular_ready", map[string]string{
		"kind": naming.OwnerKindNamespaceAccess, "name": nsName,
	}); ok {
		t.Fatalf("expected workspace_modular_ready deleted on NamespaceAccess finalize")
	}
}

// Bug #2 & non-blocking rotation: CLI bumping revocation-generation must NEVER
// suppress a subsequent spec.subjects[].revokeNonce rotation, and a terminating
// ServiceAccount must requeue non-blockingly without sleeping.
func TestNamespaceAccessRevokeNonceAfterCLIRotationAndNonBlockingPending(t *testing.T) {
	s := identityTestScheme(t)
	ctx := context.Background()
	const nsName = "team-bug2"

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   nsName,
			Labels: map[string]string{naming.LabelAccessEnabled: valueTrue},
		},
	}
	na := &v1.NamespaceAccess{
		ObjectMeta: metav1.ObjectMeta{Name: nsName, Generation: 1},
		Spec: v1.NamespaceAccessSpec{
			Subjects: []v1.NamespaceAccessSubject{
				{Name: "ci-bot", Role: naming.AccessRoleRunner, RevokeNonce: 0},
			},
		},
	}
	fc := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(na).WithObjects(ns, na).Build()
	rec := events.NewFakeRecorder(16)
	r := &NamespaceAccessReconciler{
		Client:    fc,
		APIReader: fc,
		Recorder:  rec,
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: nsName}}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("initial Reconcile: %v", err)
	}

	// Simulate CLI manual rotation bumping revocation-generation to "5" while observed-revoke-nonce stays "0".
	saName := naming.NamespaceAccountName(nsName, "ci-bot")
	saKey := types.NamespacedName{Namespace: naming.AccountsNamespace, Name: saName}
	sa := &corev1.ServiceAccount{}
	if err := fc.Get(ctx, saKey, sa); err != nil {
		t.Fatalf("get SA: %v", err)
	}
	sa.UID = types.UID("uid-after-cli")
	sa.Annotations[naming.AnnotationRevocationGeneration] = "5"
	if err := fc.Update(ctx, sa); err != nil {
		t.Fatalf("update SA after CLI rotation: %v", err)
	}

	// Now bump declarative revokeNonce from 0 -> 1 (< 5!). Rotation MUST still happen and increment revGen to "6".
	gotNA := &v1.NamespaceAccess{}
	if err := fc.Get(ctx, req.NamespacedName, gotNA); err != nil {
		t.Fatal(err)
	}
	gotNA.Generation = 2
	gotNA.Spec.Subjects[0].RevokeNonce = 1
	if err := fc.Update(ctx, gotNA); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile after revokeNonce=1: %v", err)
	}

	rotatedSA := &corev1.ServiceAccount{}
	if err := fc.Get(ctx, saKey, rotatedSA); err != nil {
		t.Fatalf("get rotated SA: %v", err)
	}
	if rotatedSA.UID == types.UID("uid-after-cli") {
		t.Fatal("expected SA UID to be rotated when revokeNonce incremented after CLI rotation")
	}
	if got := rotatedSA.Annotations[naming.AnnotationRevocationGeneration]; got != "6" {
		t.Fatalf("expected monotonic revocation-generation=6, got %q", got)
	}
	if got := rotatedSA.Annotations[identity.AnnotationObservedRevokeNonce]; got != "1" {
		t.Fatalf("expected observed-revoke-nonce=1, got %q", got)
	}
	if err := fc.Get(ctx, req.NamespacedName, gotNA); err != nil {
		t.Fatal(err)
	}
	if len(gotNA.Status.Accounts) != 1 || gotNA.Status.Accounts[0].ObservedRevokeNonce != 1 {
		t.Fatalf("unexpected status accounts: %+v", gotNA.Status.Accounts)
	}
	if evs := strings.Join(drainEvents(rec), "\n"); !strings.Contains(evs, reasonTokenRevoked) {
		t.Fatalf("expected TokenRevoked event, got %q", evs)
	}

	// Non-blocking pending rotation: a SA with a finalizer stays Terminating on Delete -> immediate requeue, no sleep.
	rotatedSA.Finalizers = []string{"test.scclabs.dev/hold"}
	if err := fc.Update(ctx, rotatedSA); err != nil {
		t.Fatal(err)
	}
	gotNA.Generation = 3
	gotNA.Spec.Subjects[0].RevokeNonce = 2
	if err := fc.Update(ctx, gotNA); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	res, err := r.Reconcile(ctx, req)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("non-blocking pending rotation must not return error, got %v", err)
	}
	if elapsed > time.Second {
		t.Fatalf("non-blocking rotation slept too long (%v)", elapsed)
	}
	if res.RequeueAfter != rotationRetryDelay {
		t.Fatalf("expected RequeueAfter=%v, got %v", rotationRetryDelay, res.RequeueAfter)
	}
	if err := fc.Get(ctx, req.NamespacedName, gotNA); err != nil {
		t.Fatal(err)
	}
	if cond := meta.FindStatusCondition(gotNA.Status.Conditions, v1.ConditionReady); cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != reasonRotationPending {
		t.Fatalf("expected Ready=False (RotationPending), got %+v", cond)
	}
	if gotNA.Status.Accounts[0].ObservedRevokeNonce != 1 {
		t.Fatalf("observedRevokeNonce must not advance while rotation is pending, got %d", gotNA.Status.Accounts[0].ObservedRevokeNonce)
	}

	// Once the finalizer clears and the SA disappears, the next reconcile creates the new SA with monotonic revGen=7.
	if err := fc.Get(ctx, saKey, rotatedSA); err != nil {
		t.Fatal(err)
	}
	rotatedSA.Finalizers = nil
	if err := fc.Update(ctx, rotatedSA); err != nil {
		t.Fatal(err)
	}
	res2, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("Reconcile after pending SA gone: %v", err)
	}
	if res2.RequeueAfter != 0 {
		t.Fatalf("expected no requeue after rotation finishes, got %v", res2.RequeueAfter)
	}
	recreated := &corev1.ServiceAccount{}
	if err := fc.Get(ctx, saKey, recreated); err != nil {
		t.Fatalf("recreated SA missing: %v", err)
	}
	if got := recreated.Annotations[naming.AnnotationRevocationGeneration]; got != "7" {
		t.Fatalf("expected monotonic revocation-generation=7 across async rotation, got %q", got)
	}
	if got := recreated.Annotations[identity.AnnotationObservedRevokeNonce]; got != "2" {
		t.Fatalf("expected observed-revoke-nonce=2, got %q", got)
	}
}

// Bug #8 & steady-state 0 API writes in NamespaceAccessReconciler.
func TestNamespaceAccessReservedSystemNamespaceAndSteadyStateZeroWrites(t *testing.T) {
	s := identityTestScheme(t)
	ctx := context.Background()

	// 1. Platform-configured system namespace is rejected with ReservedNamespace.
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: "workspace-system"},
		Data:       map[string]string{platform.ConfigKey: "gateway:\n  namespace: envoy-gateway-system\n"},
	}
	gwNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "envoy-gateway-system", Labels: map[string]string{naming.LabelAccessEnabled: valueTrue}},
	}
	gwNA := &v1.NamespaceAccess{
		ObjectMeta: metav1.ObjectMeta{Name: "envoy-gateway-system", Generation: 1},
		Spec:       v1.NamespaceAccessSpec{Subjects: []v1.NamespaceAccessSubject{{Name: "bot", Role: naming.AccessRoleView}}},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(gwNA).WithObjects(cm, gwNS, gwNA).Build()
	r := &NamespaceAccessReconciler{
		Client:    c,
		APIReader: c,
		Config:    &platform.Loader{Reader: c, Namespace: "workspace-system"},
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "envoy-gateway-system"}}); err != nil {
		t.Fatalf("Reconcile reserved system NS: %v", err)
	}
	gotGW := &v1.NamespaceAccess{}
	_ = c.Get(ctx, types.NamespacedName{Name: "envoy-gateway-system"}, gotGW)
	if cond := meta.FindStatusCondition(gotGW.Status.Conditions, v1.ConditionReady); cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != reasonReservedNamespace {
		t.Fatalf("expected Ready=False (ReservedNamespace) for gateway namespace, got %+v", cond)
	}

	// 2. Steady-state NamespaceAccess reconcile issues 0 API writes (Create/Update/Patch/Delete/Apply).
	var writes int
	okNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-steady-acc", Labels: map[string]string{naming.LabelAccessEnabled: valueTrue}},
	}
	okNA := &v1.NamespaceAccess{
		ObjectMeta: metav1.ObjectMeta{Name: "team-steady-acc", Generation: 1},
		Spec: v1.NamespaceAccessSpec{
			DelegateIssuance: true,
			Subjects: []v1.NamespaceAccessSubject{
				{Name: "admin-bot", Role: naming.AccessRoleAdmin},
				{Kind: v1.AccessSubjectKindUser, Name: "alice@example.com", Role: naming.AccessRoleView},
			},
		},
	}
	c2 := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(okNA).WithObjects(cm, okNS, okNA).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				writes++
				return cl.Create(ctx, obj, opts...)
			},
			Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				writes++
				return cl.Update(ctx, obj, opts...)
			},
			Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				writes++
				return cl.Patch(ctx, obj, patch, opts...)
			},
			Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				writes++
				return cl.Delete(ctx, obj, opts...)
			},
			Apply: func(ctx context.Context, cl client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
				writes++
				return cl.Apply(ctx, obj, opts...)
			},
		}).Build()
	r2 := &NamespaceAccessReconciler{
		Client:    c2,
		APIReader: c2,
		Config:    &platform.Loader{Reader: c2, Namespace: "workspace-system"},
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-steady-acc"}}
	if _, err := r2.Reconcile(ctx, req); err != nil {
		t.Fatalf("initial Reconcile: %v", err)
	}
	writes = 0
	if _, err := r2.Reconcile(ctx, req); err != nil {
		t.Fatalf("steady-state Reconcile: %v", err)
	}
	if writes != 0 {
		t.Fatalf("expected 0 API writes on steady-state NamespaceAccess reconcile, got %d", writes)
	}
}

// Bug #4: WorkspaceReconciler.finalize MUST clean owned NamespaceAccess CRs and
// LabelAccessNamespace identities even when AccessDisabled == true (without deadlocking
// on FinalizerNamespaceAccess), while never touching foreign namespaces.
func TestWorkspaceFinalizeAccessDisabledCleansIdentitiesWithoutDeadlock(t *testing.T) {
	s := identityTestScheme(t)
	ctx := context.Background()
	const wsName = "team-acc-off"
	const nsName = "team-acc-off"

	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: wsName, UID: "uid-acc-off"},
		Spec:       v1.WorkspaceSpec{DeletionPolicy: v1.DeletionRetain},
	}
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   nsName,
			Labels: map[string]string{naming.LabelWorkspace: wsName},
		},
	}
	na := &v1.NamespaceAccess{
		ObjectMeta: metav1.ObjectMeta{
			Name:            nsName,
			Labels:          workspaceLabels(ws),
			OwnerReferences: []metav1.OwnerReference{workspaceOwnerRef(ws)},
			Finalizers:      []string{naming.FinalizerNamespaceAccess},
		},
	}
	accLabels := namespaceAccessLabels(nsName, naming.AccessRoleAdmin)
	saName := naming.NamespaceAccountName(nsName, "ci-bot")
	accSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{Name: saName, Namespace: naming.AccountsNamespace, Labels: accLabels},
	}
	accRB := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: naming.TenantRoleBindingName(saName), Namespace: nsName, Labels: accLabels},
	}
	issuerName := naming.NamespaceIssuerRoleName(nsName)
	issuerLabels := map[string]string{
		naming.LabelManagedBy:       naming.ManagedBy,
		naming.LabelOwnerKind:       naming.OwnerKindNamespaceAccess,
		naming.LabelAccessNamespace: nsName,
	}
	issuerRole := &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: issuerName, Namespace: naming.AccountsNamespace, Labels: issuerLabels},
	}
	issuerRB := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: issuerName, Namespace: naming.AccountsNamespace, Labels: issuerLabels},
	}

	// Foreign NamespaceAccess identity in another namespace must remain untouched.
	otherLabels := namespaceAccessLabels("other-ns", naming.AccessRoleView)
	otherSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{Name: naming.NamespaceAccountName("other-ns", "bob"), Namespace: naming.AccountsNamespace, Labels: otherLabels},
	}

	fc := fake.NewClientBuilder().WithScheme(s).WithObjects(
		ws, ns, na, accSA, accRB, issuerRole, issuerRB, otherSA,
	).Build()
	r := &WorkspaceReconciler{
		Client:         fc,
		APIReader:      fc,
		AccessDisabled: true,
	}

	done, err := r.finalize(ctx, ws, &platform.Config{}, nsName)
	if err != nil || !done {
		t.Fatalf("finalize with AccessDisabled=true failed: done=%v err=%v", done, err)
	}
	if err := fc.Get(ctx, types.NamespacedName{Name: nsName}, &v1.NamespaceAccess{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected owned NamespaceAccess deleted even when AccessDisabled=true, got err=%v", err)
	}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: saName}, &corev1.ServiceAccount{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected NamespaceAccess SA deleted, got err=%v", err)
	}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: nsName, Name: accRB.Name}, &rbacv1.RoleBinding{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected NamespaceAccess RoleBinding deleted, got err=%v", err)
	}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: issuerName}, &rbacv1.Role{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected delegated issuer Role deleted, got err=%v", err)
	}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: issuerName}, &rbacv1.RoleBinding{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected delegated issuer RoleBinding deleted, got err=%v", err)
	}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: otherSA.Name}, &corev1.ServiceAccount{}); err != nil {
		t.Fatalf("foreign NamespaceAccess SA must not be touched: %v", err)
	}
}
