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
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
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
			_, err := r.ensureNamespaceWithAdopted(ctx, ws, cfg, nsName)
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
