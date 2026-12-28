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
	"maps"
	"strconv"
	"testing"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/scclabs/workspace/pkg/naming"
)

func TestGrantListAndDeleteSubjects(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	exp := now.Add(24 * time.Hour)
	kube := fake.NewSimpleClientset(
		&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   naming.AccountsNamespace,
				Labels: map[string]string{naming.LabelIdentity: naming.IdentityAccounts},
			},
		},
		&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "team-llm",
				Labels: map[string]string{naming.LabelWorkspace: "team-llm"},
			},
		},
	)
	kube.PrependReactor("create", "serviceaccounts", func(action ktesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "token" {
			return false, nil, nil
		}
		return true, &authv1.TokenRequest{
			Status: authv1.TokenRequestStatus{
				Token:               "fake-jwt-token",
				ExpirationTimestamp: metav1.NewTime(now.Add(time.Hour)),
			},
		}, nil
	})
	c := NewClient(kube)
	c.Now = func() time.Time { return now }

	if err := c.ValidateAccountsNamespace(t.Context()); err != nil {
		t.Fatalf("ValidateAccountsNamespace: %v", err)
	}
	wsName, err := c.ValidateTargetNamespace(t.Context(), "team-llm")
	if err != nil || wsName != "team-llm" {
		t.Fatalf("ValidateTargetNamespace = (%q, %v), want (team-llm, nil)", wsName, err)
	}

	// 1. ServiceAccount grant
	saRec, err := c.Grant(t.Context(), GrantOptions{
		Namespace: "team-llm",
		Workspace: "team-llm",
		Kind:      KindServiceAccount,
		Subject:   "alice",
		Role:      naming.AccessRoleRunner,
		ExpiresAt: &exp,
	})
	if err != nil {
		t.Fatalf("Grant ServiceAccount: %v", err)
	}
	if saRec.ServiceAccount != "wsa-team-llm-alice" || saRec.Role != naming.AccessRoleRunner {
		t.Fatalf("unexpected SA record: %+v", saRec)
	}

	// 2. OIDC User grant with TTL
	userRec, err := c.Grant(t.Context(), GrantOptions{
		Namespace: "team-llm",
		Workspace: "team-llm",
		Kind:      KindUser,
		Subject:   "bob@example.com",
		Role:      naming.AccessRoleAdmin,
		ExpiresAt: &exp,
	})
	if err != nil {
		t.Fatalf("Grant User: %v", err)
	}
	if userRec.Kind != KindUser || userRec.RoleBinding == "" {
		t.Fatalf("unexpected User record: %+v", userRec)
	}

	// 3. OIDC Group grant
	grpRec, err := c.Grant(t.Context(), GrantOptions{
		Namespace: "team-llm",
		Workspace: "team-llm",
		Kind:      KindGroup,
		Subject:   "oidc:ml-devs",
		Role:      naming.AccessRoleEdit,
	})
	if err != nil {
		t.Fatalf("Grant Group: %v", err)
	}
	if grpRec.Kind != KindGroup || grpRec.Role != naming.AccessRoleEdit {
		t.Fatalf("unexpected Group record: %+v", grpRec)
	}

	// 4. Reject reserved system:/kubeadm: principals
	for _, bad := range []string{"system:masters", "kubeadm:cluster-admins"} {
		if _, err := c.Grant(t.Context(), GrantOptions{
			Namespace: "team-llm",
			Kind:      KindGroup,
			Subject:   bad,
			Role:      naming.AccessRoleView,
		}); err == nil {
			t.Fatalf("expected reserved group %q to be rejected", bad)
		}
	}

	// 5. List returns all 3 records
	list, err := c.List(t.Context(), "team-llm", "team-llm")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list) != 3 {
		t.Fatalf("List len = %d, want 3: %+v", len(list), list)
	}

	// 6. Advance time past exp -> SA and User show Expired
	c.Now = func() time.Time { return exp.Add(time.Minute) }
	listAfter, err := c.List(t.Context(), "team-llm", "team-llm")
	if err != nil {
		t.Fatalf("List after expiry: %v", err)
	}
	expiredCount := 0
	for _, r := range listAfter {
		if r.Status == StatusExpired {
			expiredCount++
		}
	}
	if expiredCount != 2 {
		t.Fatalf("expected 2 expired subjects, got %d: %+v", expiredCount, listAfter)
	}

	// 7. Delete external User
	if err := c.DeleteExternalSubject(t.Context(), "team-llm", KindUser, "bob@example.com"); err != nil {
		t.Fatalf("DeleteExternalSubject: %v", err)
	}
	listFinal, err := c.List(t.Context(), "team-llm", "team-llm")
	if err != nil {
		t.Fatalf("List final: %v", err)
	}
	if len(listFinal) != 2 {
		t.Fatalf("List final len = %d, want 2", len(listFinal))
	}
}

type stubSAStore struct {
	sa                 *corev1.ServiceAccount
	deleteDelaysRemain int
	nextUID            int
}

func (s *stubSAStore) Get(_ context.Context, _, name string) (*corev1.ServiceAccount, error) {
	if s.sa == nil {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "serviceaccounts"}, name)
	}
	return s.sa.DeepCopy(), nil
}

func (s *stubSAStore) Create(_ context.Context, sa *corev1.ServiceAccount) (*corev1.ServiceAccount, error) {
	if s.sa != nil {
		return nil, apierrors.NewAlreadyExists(schema.GroupResource{Resource: "serviceaccounts"}, sa.Name)
	}
	s.nextUID++
	cp := sa.DeepCopy()
	cp.UID = types.UID("uid-" + strconv.Itoa(s.nextUID))
	s.sa = cp
	return cp.DeepCopy(), nil
}

func (s *stubSAStore) Delete(_ context.Context, _, name string, uid types.UID, rv string) error {
	if s.sa == nil {
		return apierrors.NewNotFound(schema.GroupResource{Resource: "serviceaccounts"}, name)
	}
	if uid != "" && s.sa.UID != uid {
		return apierrors.NewConflict(schema.GroupResource{Resource: "serviceaccounts"}, name, errors.New("uid mismatch"))
	}
	if rv != "" && s.sa.ResourceVersion != "" && s.sa.ResourceVersion != rv {
		return apierrors.NewConflict(schema.GroupResource{Resource: "serviceaccounts"}, name, errors.New("resourceVersion mismatch"))
	}
	if s.deleteDelaysRemain > 0 {
		s.deleteDelaysRemain--
		now := metav1.Now()
		s.sa.DeletionTimestamp = &now
		return nil
	}
	s.sa = nil
	return nil
}

func TestRotateServiceAccountUID(t *testing.T) {
	store := &stubSAStore{
		sa: &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "wsa-team-alice",
				Namespace: naming.AccountsNamespace,
				UID:       "uid-orig",
				Labels:    map[string]string{naming.LabelManagedBy: naming.ManagedBy},
				Annotations: map[string]string{
					naming.AnnotationSubject:              "alice",
					naming.AnnotationRevocationGeneration: "2",
				},
			},
		},
	}
	created, origUID, err := RotateServiceAccountUID(t.Context(), store, naming.AccountsNamespace, "wsa-team-alice", RotateOptions{})
	if err != nil {
		t.Fatalf("RotateServiceAccountUID: %v", err)
	}
	if origUID != "uid-orig" || created.UID == origUID {
		t.Fatalf("UID did not rotate: orig=%q new=%q", origUID, created.UID)
	}
	if created.Annotations[naming.AnnotationRevocationGeneration] != "3" {
		t.Fatalf("rev-gen = %q, want 3", created.Annotations[naming.AnnotationRevocationGeneration])
	}
}

// TestRotateServiceAccountUIDPreservesAuditMetadata: rotation replaces the ServiceAccount
// object, so anything the whitelist omits is silently lost. The last-issued annotations are
// what an operator reads to bound a credential leak ("this token was minted at X by Y and ran
// until Z"), and suspension now rotates too — losing them would erase the evidence at exactly
// the moment it is needed.
func TestRotateServiceAccountUIDPreservesAuditMetadata(t *testing.T) {
	want := map[string]string{
		naming.AnnotationSubject:              "alice",
		naming.AnnotationSuspended:            "true",
		naming.AnnotationAccessFrozen:         "true",
		naming.AnnotationExpiresAt:            "2026-06-02T00:00:00Z",
		naming.AnnotationLastIssuedAt:         "2026-06-01T12:00:00Z",
		naming.AnnotationLastIssuedBy:         "ops@example.com",
		naming.AnnotationLastExpiresAt:        "2026-06-01T20:00:00Z",
		naming.AnnotationRevocationGeneration: "2",
	}
	store := &stubSAStore{
		sa: &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "wsa-team-alice",
				Namespace:   naming.AccountsNamespace,
				UID:         "uid-orig",
				Labels:      map[string]string{naming.LabelManagedBy: naming.ManagedBy, naming.LabelWorkspace: "team"},
				Annotations: maps.Clone(want),
			},
		},
	}
	created, origUID, err := RotateServiceAccountUID(t.Context(), store, naming.AccountsNamespace, "wsa-team-alice", RotateOptions{})
	if err != nil {
		t.Fatalf("RotateServiceAccountUID: %v", err)
	}
	if origUID != "uid-orig" || created.UID == origUID {
		t.Fatalf("UID did not rotate: orig=%q new=%q", origUID, created.UID)
	}
	for _, k := range []string{
		naming.AnnotationSubject,
		naming.AnnotationSuspended,
		naming.AnnotationAccessFrozen,
		naming.AnnotationExpiresAt,
		naming.AnnotationLastIssuedAt,
		naming.AnnotationLastIssuedBy,
		naming.AnnotationLastExpiresAt,
	} {
		if got := created.Annotations[k]; got != want[k] {
			t.Fatalf("rotation dropped annotation %s: got %q, want %q", k, got, want[k])
		}
	}
	if got := created.Annotations[naming.AnnotationRevocationGeneration]; got != "3" {
		t.Fatalf("rev-gen = %q, want 3", got)
	}
	for k, v := range store.sa.Labels {
		if created.Labels[k] != v {
			t.Fatalf("rotation dropped label %s: got %q, want %q", k, created.Labels[k], v)
		}
	}
}

func TestAccessSecurityGuardrails(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	past := now.Add(-time.Hour)
	future := now.Add(2 * time.Hour)

	// ParseExpiration rejects past timestamps.
	if _, err := ParseExpiration(past.Format(time.RFC3339), 0, now); err == nil {
		t.Fatal("expected ParseExpiration to reject past timestamp")
	}
	if got, err := ParseExpiration(future.Format(time.RFC3339), 0, now); err != nil || got == nil || !got.Equal(future) {
		t.Fatalf("ParseExpiration future = (%v, %v), want %v", got, err, future)
	}

	kube := fake.NewSimpleClientset(
		&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   naming.AccountsNamespace,
				Labels: map[string]string{naming.LabelIdentity: naming.IdentityAccounts},
			},
		},
		&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "ns-a",
				Labels: map[string]string{naming.LabelAccessEnabled: "true"},
			},
		},
		&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "ns-b",
				Labels: map[string]string{naming.LabelAccessEnabled: "true"},
			},
		},
		&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: "unlabeled-ns",
			},
		},
		&corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sa-suspended",
				Namespace: naming.AccountsNamespace,
				Labels: map[string]string{
					naming.LabelManagedBy:    naming.ManagedBy,
					naming.LabelIdentityTier: naming.IdentityTierTenant,
				},
				Annotations: map[string]string{
					naming.AnnotationSuspended: "true",
				},
			},
		},
		&corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sa-frozen",
				Namespace: naming.AccountsNamespace,
				Labels: map[string]string{
					naming.LabelManagedBy:    naming.ManagedBy,
					naming.LabelIdentityTier: naming.IdentityTierTenant,
				},
				Annotations: map[string]string{
					naming.AnnotationAccessFrozen: "true",
				},
			},
		},
		&corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sa-expired",
				Namespace: naming.AccountsNamespace,
				Labels: map[string]string{
					naming.LabelManagedBy:    naming.ManagedBy,
					naming.LabelIdentityTier: naming.IdentityTierTenant,
				},
				Annotations: map[string]string{
					naming.AnnotationExpiresAt: past.Format(time.RFC3339),
				},
			},
		},
		&corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sa-active",
				Namespace: naming.AccountsNamespace,
				Labels: map[string]string{
					naming.LabelManagedBy:    naming.ManagedBy,
					naming.LabelIdentityTier: naming.IdentityTierTenant,
				},
				Annotations: map[string]string{
					naming.AnnotationExpiresAt: future.Format(time.RFC3339),
				},
			},
		},
		&corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "unmanaged-sa",
				Namespace: naming.AccountsNamespace,
			},
		},
	)
	var lastExpSecs int64
	kube.PrependReactor("create", "serviceaccounts", func(action ktesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "token" {
			return false, nil, nil
		}
		if createAct, ok := action.(ktesting.CreateAction); ok {
			if tr, ok := createAct.GetObject().(*authv1.TokenRequest); ok && tr.Spec.ExpirationSeconds != nil {
				lastExpSecs = *tr.Spec.ExpirationSeconds
			}
		}
		return true, &authv1.TokenRequest{
			Status: authv1.TokenRequestStatus{
				Token:               "fake-jwt-token",
				ExpirationTimestamp: metav1.NewTime(now.Add(time.Duration(lastExpSecs) * time.Second)),
			},
		}, nil
	})
	c := NewClient(kube)
	c.Now = func() time.Time { return now }

	// Grant rejects unlabeled namespace.
	if _, err := c.Grant(t.Context(), GrantOptions{
		Namespace: "unlabeled-ns",
		Kind:      KindServiceAccount,
		Subject:   "alice",
		Role:      naming.AccessRoleRunner,
	}); err == nil {
		t.Fatal("expected Grant on unlabeled namespace to fail")
	}

	// Cross-namespace SA hijacking via ExplicitSA is rejected.
	if _, err := c.Grant(t.Context(), GrantOptions{
		Namespace:  "ns-a",
		Kind:       KindServiceAccount,
		Subject:    "alice",
		ExplicitSA: "shared-sa",
		Role:       naming.AccessRoleRunner,
	}); err != nil {
		t.Fatalf("Grant ns-a: %v", err)
	}
	if _, err := c.Grant(t.Context(), GrantOptions{
		Namespace:  "ns-b",
		Kind:       KindServiceAccount,
		Subject:    "alice",
		ExplicitSA: "shared-sa",
		Role:       naming.AccessRoleRunner,
	}); err == nil {
		t.Fatal("expected cross-namespace SA hijack to be rejected")
	}

	// CreateToken rejects TTL > DefaultMaxTokenTTL, suspended, frozen, expired, and unmanaged SAs.
	if _, _, err := c.CreateToken(t.Context(), "sa-active", DefaultMaxTokenTTL+time.Hour); err == nil {
		t.Fatal("expected CreateToken to reject duration exceeding max TTL")
	}
	if _, _, err := c.CreateToken(t.Context(), "sa-suspended", time.Hour); err == nil {
		t.Fatal("expected CreateToken to reject suspended ServiceAccount")
	}
	if _, _, err := c.CreateToken(t.Context(), "sa-frozen", time.Hour); err == nil {
		t.Fatal("expected CreateToken to reject frozen ServiceAccount")
	}
	if _, _, err := c.CreateToken(t.Context(), "sa-expired", time.Hour); err == nil {
		t.Fatal("expected CreateToken to reject expired ServiceAccount")
	}
	if _, _, err := c.CreateToken(t.Context(), "unmanaged-sa", time.Hour); err == nil {
		t.Fatal("expected CreateToken to reject unmanaged ServiceAccount")
	}
	// Grant rejects hijacking an unmanaged ServiceAccount or 'default'.
	if _, err := c.Grant(t.Context(), GrantOptions{
		Namespace:  "ns-a",
		Kind:       KindServiceAccount,
		Subject:    "alice",
		ExplicitSA: "unmanaged-sa",
		Role:       naming.AccessRoleRunner,
	}); err == nil {
		t.Fatal("expected Grant to reject hijacking unmanaged ServiceAccount")
	}
	if _, err := c.Grant(t.Context(), GrantOptions{
		Namespace:  "ns-a",
		Kind:       KindServiceAccount,
		Subject:    "alice",
		ExplicitSA: "default",
		Role:       naming.AccessRoleRunner,
	}); err == nil {
		t.Fatal("expected Grant to reject default ServiceAccount")
	}
	// CreateToken clamps token duration to SA expiresAt (2h) when caller asks for 24h.
	if _, _, err := c.CreateToken(t.Context(), "sa-active", 24*time.Hour); err != nil {
		t.Fatalf("expected CreateToken on active SA to succeed, got %v", err)
	}
	if lastExpSecs != 7200 {
		t.Fatalf("expected token expiration to clamp to 7200s (remaining SA TTL), got %d", lastExpSecs)
	}
}

type concurrentRotateStore struct {
	sa        *corev1.ServiceAccount
	deleted   int
	recreated bool
}

func (s *concurrentRotateStore) Get(_ context.Context, _, name string) (*corev1.ServiceAccount, error) {
	if s.sa == nil {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "serviceaccounts"}, name)
	}
	return s.sa.DeepCopy(), nil
}

func (s *concurrentRotateStore) Create(_ context.Context, sa *corev1.ServiceAccount) (*corev1.ServiceAccount, error) {
	return nil, apierrors.NewAlreadyExists(schema.GroupResource{Resource: "serviceaccounts"}, sa.Name)
}

func (s *concurrentRotateStore) Delete(_ context.Context, _, _ string, _ types.UID, _ string) error {
	s.deleted++
	if !s.recreated {
		// Simulate another caller concurrently recreating the SA with a brand-new UID.
		s.recreated = true
		s.sa.UID = "uid-concurrent-new"
	}
	return nil
}

func TestRotateServiceAccountUIDConcurrentConflict(t *testing.T) {
	store := &concurrentRotateStore{
		sa: &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "wsa-team-bob",
				Namespace: naming.AccountsNamespace,
				UID:       "uid-orig",
				Labels: map[string]string{
					naming.LabelManagedBy:    naming.ManagedBy,
					naming.LabelIdentityTier: naming.IdentityTierTenant,
				},
			},
		},
	}
	_, _, err := RotateServiceAccountUID(t.Context(), store, naming.AccountsNamespace, "wsa-team-bob", RotateOptions{
		PollInterval: time.Millisecond,
		Timeout:      100 * time.Millisecond,
	})
	if !errors.Is(err, ErrRotationConflict) {
		t.Fatalf("expected ErrRotationConflict, got %v", err)
	}
	if store.deleted != 1 {
		t.Fatalf("expected exactly 1 delete (must not delete concurrently recreated SA), got %d", store.deleted)
	}
	if store.sa.UID != "uid-concurrent-new" {
		t.Fatalf("concurrently rotated SA UID was unexpectedly modified: %q", store.sa.UID)
	}
}

func TestGrantPropagatesNamespaceShardLabel(t *testing.T) {
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-sharded",
			Labels: map[string]string{
				naming.LabelWorkspace: "team-sharded",
				naming.LabelShard:     "3",
			},
		},
	}
	accNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   naming.AccountsNamespace,
			Labels: map[string]string{naming.LabelIdentity: naming.IdentityAccounts},
		},
	}
	kube := fake.NewClientset(ns, accNS)
	cli := NewClient(kube)

	rec, err := cli.Grant(t.Context(), GrantOptions{
		Namespace: "team-sharded",
		Kind:      KindServiceAccount,
		Subject:   "alice",
		Role:      naming.AccessRoleRunner,
	})
	if err != nil {
		t.Fatalf("Grant SA: %v", err)
	}
	rb, err := kube.RbacV1().RoleBindings("team-sharded").Get(t.Context(), rec.RoleBinding, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get SA RoleBinding: %v", err)
	}
	if rb.Labels[naming.LabelShard] != "3" {
		t.Fatalf("SA RoleBinding shard label = %q, want 3", rb.Labels[naming.LabelShard])
	}

	extRec, err := cli.Grant(t.Context(), GrantOptions{
		Namespace: "team-sharded",
		Kind:      KindUser,
		Subject:   "bob@example.com",
		Role:      naming.AccessRoleView,
	})
	if err != nil {
		t.Fatalf("Grant User: %v", err)
	}
	extRB, err := kube.RbacV1().RoleBindings("team-sharded").Get(t.Context(), extRec.RoleBinding, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get User RoleBinding: %v", err)
	}
	if extRB.Labels[naming.LabelShard] != "3" {
		t.Fatalf("User RoleBinding shard label = %q, want 3", extRB.Labels[naming.LabelShard])
	}
}

func TestStandaloneNamespaceGrantOmitsWorkspaceLabelOnServiceAccount(t *testing.T) {
	standaloneNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "standalone-team",
			Labels: map[string]string{naming.LabelAccessEnabled: "true"},
		},
	}
	accNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   naming.AccountsNamespace,
			Labels: map[string]string{naming.LabelIdentity: naming.IdentityAccounts},
		},
	}
	kube := fake.NewClientset(standaloneNS, accNS)
	cli := NewClient(kube)

	rec, err := cli.Grant(t.Context(), GrantOptions{
		Namespace: "standalone-team",
		Kind:      KindServiceAccount,
		Subject:   "alice",
		Role:      naming.AccessRoleEdit,
	})
	if err != nil {
		t.Fatalf("Grant standalone SA: %v", err)
	}
	sa, err := kube.CoreV1().ServiceAccounts(naming.AccountsNamespace).Get(t.Context(), rec.ServiceAccount, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get standalone SA: %v", err)
	}
	if wsLbl, hasWS := sa.Labels[naming.LabelWorkspace]; hasWS {
		t.Fatalf("standalone SA must not carry %s label (got %q)", naming.LabelWorkspace, wsLbl)
	}
	if gotNS := sa.Labels[naming.LabelAccessNamespace]; gotNS != "standalone-team" {
		t.Fatalf("standalone SA access-namespace = %q, want standalone-team", gotNS)
	}
}
