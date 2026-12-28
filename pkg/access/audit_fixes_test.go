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

package access

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/scclabs/workspace/pkg/naming"
)

func TestAuditFixes_PreAdoptionSAAndOIDCResolutionAndListing(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	// Adopted workspace namespace carrying both LabelWorkspace and LabelAccessEnabled.
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-adopted",
			Labels: map[string]string{
				naming.LabelWorkspace:     "ws-adopted",
				naming.LabelAccessEnabled: "true",
			},
		},
	}
	// Pre-adoption standalone Tier 2 SA: has LabelAccessNamespace="team-adopted" but NO LabelWorkspace.
	preAdoptSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.TenantServiceAccountName("team-adopted", "legacy-bob"),
			Namespace: naming.AccountsNamespace,
			UID:       "uid-pre-1",
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelAccessNamespace: "team-adopted",
			},
			Annotations: map[string]string{
				naming.AnnotationSubject: "legacy-bob",
			},
		},
	}
	// Pre-adoption OIDC RoleBinding: has LabelAccessNamespace="team-adopted" but NO LabelWorkspace.
	preAdoptRB := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.ExternalSubjectRoleBindingName(KindUser, "oidc-bob@example.com"),
			Namespace: "team-adopted",
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelAccessNamespace: "team-adopted",
				naming.LabelSubjectKind:     KindUser,
			},
			Annotations: map[string]string{
				naming.AnnotationSubject: "oidc-bob@example.com",
			},
		},
		Subjects: []rbacv1.Subject{{Kind: KindUser, Name: "oidc-bob@example.com", APIGroup: rbacv1.GroupName}},
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "workspace-edit"},
	}

	kube := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: naming.AccountsNamespace, Labels: map[string]string{naming.LabelIdentity: naming.IdentityAccounts}}},
		ns, preAdoptSA, preAdoptRB,
	)
	c := NewClient(kube)
	c.Now = func() time.Time { return now }

	// HIGH-07: ResolveServiceAccount must locate pre-adoption SA when workspace AND targetNS are both supplied.
	gotSA, err := c.ResolveServiceAccount(ctx, "ws-adopted", "team-adopted", "legacy-bob", "")
	if err != nil {
		t.Fatalf("ResolveServiceAccount failed on pre-adoption SA: %v", err)
	}
	if gotSA.Name != preAdoptSA.Name {
		t.Fatalf("resolved SA = %q, want %q", gotSA.Name, preAdoptSA.Name)
	}

	// HIGH-07: List with workspace AND targetNS must retain both pre-adoption SA and OIDC RoleBinding.
	recs, err := c.List(ctx, "ws-adopted", "team-adopted")
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	var foundSA, foundOIDC bool
	for _, r := range recs {
		if r.Kind == KindServiceAccount && r.Name == preAdoptSA.Name {
			foundSA = true
		}
		if r.Kind == KindUser && r.Subject == "oidc-bob@example.com" {
			foundOIDC = true
		}
	}
	if !foundSA || !foundOIDC {
		t.Fatalf("expected both pre-adoption SA and OIDC user in List, got %+v", recs)
	}

	// HIGH-07: DeleteExternalSubject trims surrounding whitespace on targetNS and subject.
	if err := c.DeleteExternalSubject(ctx, " team-adopted ", KindUser, " oidc-bob@example.com "); err != nil {
		t.Fatalf("DeleteExternalSubject with whitespace failed: %v", err)
	}
	if _, err := kube.RbacV1().RoleBindings("team-adopted").Get(ctx, preAdoptRB.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected pre-adoption OIDC RoleBinding deleted, got err=%v", err)
	}
}

func TestAuditFixes_GrantGuardsAndRotationConflictAndHelmMetadata(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	kube := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: naming.AccountsNamespace, Labels: map[string]string{naming.LabelIdentity: naming.IdentityAccounts}}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a", Labels: map[string]string{naming.LabelWorkspace: "team-a"}}},
	)
	c := NewClient(kube)
	c.Now = func() time.Time { return now }

	// HIGH-07: Reject reserved managed agent SA names on Grant.
	for _, reserved := range []string{naming.ServiceAccountAgentRunner, naming.ServiceAccountAgentView} {
		if _, err := c.Grant(ctx, GrantOptions{
			Kind:       KindServiceAccount,
			Subject:    "agent",
			ExplicitSA: reserved,
			Namespace:  "team-a",
			Workspace:  "team-a",
			Role:       naming.AccessRoleEdit,
		}); err == nil {
			t.Fatalf("expected Grant to reject reserved SA name %q", reserved)
		}
	}

	// HIGH-07: Reject past ExpiresAt on Grant.
	past := now.Add(-time.Minute)
	if _, err := c.Grant(ctx, GrantOptions{
		Kind:      KindServiceAccount,
		Subject:   "expired-user",
		Namespace: "team-a",
		Workspace: "team-a",
		Role:      naming.AccessRoleEdit,
		ExpiresAt: &past,
	}); err == nil {
		t.Fatal("expected Grant to reject already-expired ExpiresAt")
	}

	// HIGH-07: RotateServiceAccountUID preserves meta.helm.sh/* annotations and detects concurrent rotation on 409.
	helmSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wsa-team-a-helm",
			Namespace: naming.AccountsNamespace,
			UID:       types.UID("uid-orig"),
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelWorkspace:       "team-a",
				naming.LabelAccessNamespace: "team-a",
			},
			Annotations: map[string]string{
				naming.AnnotationSubject:         "helm",
				"meta.helm.sh/release-name":      "workspace",
				"meta.helm.sh/release-namespace": "workspace-system",
			},
		},
	}
	if _, err := kube.CoreV1().ServiceAccounts(naming.AccountsNamespace).Create(ctx, helmSA, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	rotated, oldUID, err := RotateServiceAccountUID(ctx, NewKubeSAStore(kube), naming.AccountsNamespace, helmSA.Name, RotateOptions{})
	if err != nil {
		t.Fatalf("RotateServiceAccountUID: %v", err)
	}
	if oldUID != "uid-orig" {
		t.Fatalf("oldUID = %q, want uid-orig", oldUID)
	}
	if rotated.Annotations["meta.helm.sh/release-name"] != "workspace" ||
		rotated.Annotations["meta.helm.sh/release-namespace"] != "workspace-system" {
		t.Fatalf("expected Helm annotations preserved across rotation, got %v", rotated.Annotations)
	}

	// Simulate concurrent rotation: Delete returns 409 Conflict and subsequent Get sees a new UID.
	conflictKube := fake.NewSimpleClientset(&corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wsa-team-a-race",
			Namespace: naming.AccountsNamespace,
			UID:       types.UID("uid-before"),
			Labels: map[string]string{
				naming.LabelManagedBy: naming.ManagedBy,
			},
		},
	})
	var deletedOnce bool
	conflictKube.PrependReactor("delete", "serviceaccounts", func(action ktesting.Action) (bool, runtime.Object, error) {
		deletedOnce = true
		return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "serviceaccounts"}, "wsa-team-a-race", errors.New("uid mismatch"))
	})
	conflictKube.PrependReactor("get", "serviceaccounts", func(action ktesting.Action) (bool, runtime.Object, error) {
		if !deletedOnce {
			return false, nil, nil
		}
		return true, &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "wsa-team-a-race",
				Namespace: naming.AccountsNamespace,
				UID:       types.UID("uid-rotated-by-peer"),
			},
		}, nil
	})
	_, _, err = RotateServiceAccountUID(ctx, NewKubeSAStore(conflictKube), naming.AccountsNamespace, "wsa-team-a-race", RotateOptions{})
	if !errors.Is(err, ErrRotationConflict) {
		t.Fatalf("expected ErrRotationConflict when UID changed after Delete 409, got %v", err)
	}
}

func TestH06GrantRollsBackNewServiceAccountOnRoleBindingFailure(t *testing.T) {
	ctx := context.Background()
	kube := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: naming.AccountsNamespace, Labels: map[string]string{naming.LabelIdentity: naming.IdentityAccounts}}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-rb-fail", Labels: map[string]string{naming.LabelWorkspace: "team-rb-fail"}}},
	)
	var sawPrecondUID types.UID
	kube.PrependReactor("create", "serviceaccounts", func(action ktesting.Action) (bool, runtime.Object, error) {
		sa := action.(ktesting.CreateAction).GetObject().(*corev1.ServiceAccount)
		if sa.UID == "" {
			sa.UID = "uid-new-sa"
		}
		return false, nil, nil
	})
	kube.PrependReactor("create", "rolebindings", func(action ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: rbacv1.GroupName, Resource: "rolebindings"}, "denied", errors.New("vap blocked"))
	})
	kube.PrependReactor("delete", "serviceaccounts", func(action ktesting.Action) (bool, runtime.Object, error) {
		da := action.(ktesting.DeleteActionImpl)
		if da.GetDeleteOptions().Preconditions != nil && da.GetDeleteOptions().Preconditions.UID != nil {
			sawPrecondUID = *da.GetDeleteOptions().Preconditions.UID
		}
		return false, nil, nil
	})

	c := NewClient(kube)
	_, err := c.Grant(ctx, GrantOptions{
		Namespace: "team-rb-fail",
		Workspace: "team-rb-fail",
		Kind:      KindServiceAccount,
		Subject:   "alice",
		Role:      naming.AccessRoleEdit,
	})
	if err == nil {
		t.Fatal("expected Grant to fail when RoleBinding creation fails")
	}
	saName := naming.TenantServiceAccountName("team-rb-fail", "alice")
	if _, getErr := kube.CoreV1().ServiceAccounts(naming.AccountsNamespace).Get(ctx, saName, metav1.GetOptions{}); !apierrors.IsNotFound(getErr) {
		t.Fatalf("expected newly created SA %s rolled back on RoleBinding failure, got err=%v", saName, getErr)
	}
	if sawPrecondUID != "uid-new-sa" {
		t.Fatalf("expected rollback delete to pass UID precondition uid-new-sa, got %q", sawPrecondUID)
	}
}

func TestH08DeleteExternalSubjectWorksOnDelabeledAndTerminatingNamespace(t *testing.T) {
	ctx := context.Background()
	now := metav1.Now()
	delabeledNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "standalone-delabeled"},
	}
	terminatingNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "team-terminating",
			DeletionTimestamp: &now,
		},
	}
	makeRB := func(ns, subj string) *rbacv1.RoleBinding {
		return &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{
				Name:      naming.ExternalSubjectRoleBindingName(KindUser, subj),
				Namespace: ns,
				Labels:    map[string]string{naming.LabelManagedBy: naming.ManagedBy, naming.LabelSubjectKind: KindUser},
			},
		}
	}
	kube := fake.NewSimpleClientset(
		delabeledNS, terminatingNS,
		makeRB("standalone-delabeled", "u1@example.com"),
		makeRB("team-terminating", "u2@example.com"),
	)
	c := NewClient(kube)

	if err := c.DeleteExternalSubject(ctx, "standalone-delabeled", KindUser, "u1@example.com"); err != nil {
		t.Fatalf("DeleteExternalSubject on de-labeled namespace failed: %v", err)
	}
	if err := c.DeleteExternalSubject(ctx, "team-terminating", KindUser, "u2@example.com"); err != nil {
		t.Fatalf("DeleteExternalSubject on terminating namespace failed: %v", err)
	}
	if err := c.DeleteExternalSubject(ctx, "kube-system", KindUser, "u1@example.com"); err == nil {
		t.Fatal("expected DeleteExternalSubject to reject reserved namespace kube-system")
	}
}

func TestH09AndM11ListCrossWorkspaceFilterResolveAndRotateCreateRetry(t *testing.T) {
	ctx := context.Background()
	accNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: naming.AccountsNamespace, Labels: map[string]string{naming.LabelIdentity: naming.IdentityAccounts}},
	}
	// Collision: SA named "alice" belongs to ws-other, while target ws-target has custom-named SA for subject "alice".
	otherSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "alice",
			Namespace: naming.AccountsNamespace,
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelWorkspace:       "ws-other",
				naming.LabelAccessNamespace: "shared-ns",
				naming.LabelAccessRole:      naming.AccessRoleEdit,
			},
			Annotations: map[string]string{naming.AnnotationSubject: "alice"},
		},
	}
	targetCustomSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "custom-target-alice",
			Namespace: naming.AccountsNamespace,
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelWorkspace:       "ws-target",
				naming.LabelAccessNamespace: "shared-ns",
				naming.LabelAccessRole:      naming.AccessRoleAdmin,
			},
			Annotations: map[string]string{naming.AnnotationSubject: "alice"},
		},
	}
	kube := fake.NewSimpleClientset(accNS, otherSA, targetCustomSA)
	c := NewClient(kube)

	// H-09: List(ctx, "ws-target", "shared-ns") must skip otherSA (LabelWorkspace="ws-other").
	recs, err := c.List(ctx, "ws-target", "shared-ns")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(recs) != 1 || recs[0].Name != "custom-target-alice" {
		t.Fatalf("expected only custom-target-alice for ws-target, got %+v", recs)
	}

	// M-11: ResolveServiceAccount continues past scope-mismatched candidate "alice" and resolves custom-target-alice by subject.
	resolved, err := c.ResolveServiceAccount(ctx, "ws-target", "shared-ns", "alice", "")
	if err != nil {
		t.Fatalf("ResolveServiceAccount failed: %v", err)
	}
	if resolved.Name != "custom-target-alice" {
		t.Fatalf("resolved = %q, want custom-target-alice", resolved.Name)
	}

	// M-11: Ambiguous custom SAs for same subject in same scope must fail closed.
	dupSA := targetCustomSA.DeepCopy()
	dupSA.Name = "custom-target-alice-2"
	if _, err := kube.CoreV1().ServiceAccounts(naming.AccountsNamespace).Create(ctx, dupSA, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ResolveServiceAccount(ctx, "ws-target", "shared-ns", "alice", ""); err == nil || !strings.Contains(err.Error(), "multiple") {
		t.Fatalf("expected ambiguity error for duplicate subject SAs, got %v", err)
	}

	// M-11: RotateServiceAccountUID retries transient Create failure after Delete + waitServiceAccountGone.
	flakyStore := &transientCreateFailSAStore{
		sa: &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "wsa-ws-target-flaky",
				Namespace:   naming.AccountsNamespace,
				UID:         "uid-1",
				Labels:      map[string]string{naming.LabelManagedBy: naming.ManagedBy},
				Annotations: map[string]string{naming.AnnotationSubject: "flaky"},
			},
		},
		failCreates: 2,
	}
	rotated, oldUID, err := RotateServiceAccountUID(ctx, flakyStore, naming.AccountsNamespace, "wsa-ws-target-flaky", RotateOptions{
		PollInterval: time.Millisecond,
		Timeout:      100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("expected RotateServiceAccountUID to recover from transient Create failures, got %v", err)
	}
	if oldUID != "uid-1" || rotated.UID != "uid-2" || flakyStore.createCalls != 3 {
		t.Fatalf("unexpected rotation state: old=%s new=%s createCalls=%d", oldUID, rotated.UID, flakyStore.createCalls)
	}
}

type transientCreateFailSAStore struct {
	sa          *corev1.ServiceAccount
	failCreates int
	createCalls int
}

func (s *transientCreateFailSAStore) Get(_ context.Context, _, name string) (*corev1.ServiceAccount, error) {
	if s.sa == nil {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "serviceaccounts"}, name)
	}
	return s.sa.DeepCopy(), nil
}

func (s *transientCreateFailSAStore) Delete(_ context.Context, _, _ string, _ types.UID, _ string) error {
	s.sa = nil
	return nil
}

func (s *transientCreateFailSAStore) Create(_ context.Context, desired *corev1.ServiceAccount) (*corev1.ServiceAccount, error) {
	s.createCalls++
	if s.createCalls <= s.failCreates {
		return nil, apierrors.NewInternalError(errors.New("transient apiserver blip"))
	}
	created := desired.DeepCopy()
	created.UID = "uid-2"
	s.sa = created
	return created.DeepCopy(), nil
}
