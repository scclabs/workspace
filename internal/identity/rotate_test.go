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

package identity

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

	"github.com/scclabs/workspace/pkg/naming"
)

type stubSAStore struct {
	sa                 *corev1.ServiceAccount
	deleteDelaysRemain int
	nextUID            int
	deleteCalls        int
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
	s.deleteCalls++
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

func TestRotateServiceAccountUIDNonBlockingReturnsPendingWithoutSleeping(t *testing.T) {
	store := &stubSAStore{
		sa: &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "wsn-team-alice",
				Namespace: naming.AccountsNamespace,
				UID:       "uid-orig",
				Labels:    map[string]string{naming.LabelManagedBy: naming.ManagedBy},
				Annotations: map[string]string{
					naming.AnnotationSubject:              "alice",
					naming.AnnotationRevocationGeneration: "3",
					AnnotationObservedRevokeNonce:         "1",
				},
			},
		},
		deleteDelaysRemain: 1,
	}

	start := time.Now()
	_, origUID, err := RotateServiceAccountUID(t.Context(), store, naming.AccountsNamespace, "wsn-team-alice", RotateOptions{
		NonBlocking:  true,
		PollInterval: 5 * time.Second,
		Timeout:      10 * time.Second,
	})
	elapsed := time.Since(start)
	if !errors.Is(err, ErrRotationPending) {
		t.Fatalf("expected ErrRotationPending, got err=%v", err)
	}
	if origUID != "uid-orig" {
		t.Fatalf("origUID = %q, want uid-orig", origUID)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("NonBlocking rotation slept %v; must return immediately without blocking worker", elapsed)
	}
	if store.deleteCalls != 1 {
		t.Fatalf("deleteCalls = %d, want 1", store.deleteCalls)
	}

	// Second call while still terminating must NOT issue another Delete and must return ErrRotationPending immediately.
	_, _, err = RotateServiceAccountUID(t.Context(), store, naming.AccountsNamespace, "wsn-team-alice", RotateOptions{
		NonBlocking: true,
	})
	if !errors.Is(err, ErrRotationPending) {
		t.Fatalf("expected ErrRotationPending while terminating, got %v", err)
	}
	if store.deleteCalls != 1 {
		t.Fatalf("terminating SA must not be deleted again; deleteCalls = %d", store.deleteCalls)
	}
}

func TestRotateServiceAccountUIDImmediateAndPreservesAnnotations(t *testing.T) {
	store := &stubSAStore{
		sa: &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "wsn-team-bob",
				Namespace: naming.AccountsNamespace,
				UID:       "uid-initial",
				Labels:    map[string]string{naming.LabelManagedBy: naming.ManagedBy},
				Annotations: map[string]string{
					naming.AnnotationSubject:              "bob",
					naming.AnnotationRevocationGeneration: "4",
					AnnotationObservedRevokeNonce:         "2",
					naming.AnnotationLastIssuedAt:         "2026-12-01T00:00:00Z",
				},
			},
		},
	}

	rotated, origUID, err := RotateServiceAccountUID(t.Context(), store, naming.AccountsNamespace, "wsn-team-bob", RotateOptions{
		NonBlocking: true,
	})
	if err != nil {
		t.Fatalf("RotateServiceAccountUID failed: %v", err)
	}
	if origUID != "uid-initial" || rotated.UID == origUID || rotated.UID == "" {
		t.Fatalf("expected new UID, orig=%q new=%q", origUID, rotated.UID)
	}
	if got := rotated.Annotations[naming.AnnotationRevocationGeneration]; got != "5" {
		t.Fatalf("revocation-generation = %q, want 5", got)
	}
	if got := rotated.Annotations[AnnotationObservedRevokeNonce]; got != "2" {
		t.Fatalf("observed-revoke-nonce = %q, want 2", got)
	}
	if got := rotated.Annotations[naming.AnnotationSubject]; got != "bob" {
		t.Fatalf("subject = %q, want bob", got)
	}
	if _, exists := rotated.Annotations[naming.AnnotationLastIssuedAt]; exists {
		t.Fatalf("transient audit annotation should be cleared on rotation")
	}
}
