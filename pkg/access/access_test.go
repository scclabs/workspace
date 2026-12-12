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
	"strconv"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"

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

func (s *stubSAStore) Delete(_ context.Context, _, name string, uid types.UID) error {
	if s.sa == nil {
		return apierrors.NewNotFound(schema.GroupResource{Resource: "serviceaccounts"}, name)
	}
	if uid != "" && s.sa.UID != uid {
		return apierrors.NewConflict(schema.GroupResource{Resource: "serviceaccounts"}, name, errors.New("uid mismatch"))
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
