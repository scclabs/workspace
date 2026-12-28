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
	"strings"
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

type rvConflictOnceStore struct {
	sa       *corev1.ServiceAccount
	attempts int
	nextUID  int
}

func (s *rvConflictOnceStore) Get(_ context.Context, _, name string) (*corev1.ServiceAccount, error) {
	if s.sa == nil {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "serviceaccounts"}, name)
	}
	return s.sa.DeepCopy(), nil
}

func (s *rvConflictOnceStore) Create(_ context.Context, sa *corev1.ServiceAccount) (*corev1.ServiceAccount, error) {
	cp := sa.DeepCopy()
	s.nextUID++
	cp.UID = types.UID("uid-new")
	cp.ResourceVersion = "rv-new"
	s.sa = cp
	return cp.DeepCopy(), nil
}

func (s *rvConflictOnceStore) Delete(_ context.Context, _, name string, uid types.UID, rv string) error {
	s.attempts++
	if s.attempts == 1 {
		// Simulate concurrent suspend updating annotations & bumping ResourceVersion
		// before revoke's Delete reaches etcd: preconditions MUST fail with Conflict!
		if rv == "" {
			panic("H-10a: expected non-empty ResourceVersion precondition on Delete")
		}
		s.sa.ResourceVersion = "rv-2"
		if s.sa.Annotations == nil {
			s.sa.Annotations = map[string]string{}
		}
		s.sa.Annotations[naming.AnnotationSuspended] = "true"
		return (&stubSAStore{sa: s.sa}).Delete(context.Background(), "", name, uid, rv)
	}
	if rv != s.sa.ResourceVersion {
		return (&stubSAStore{sa: s.sa}).Delete(context.Background(), "", name, uid, rv)
	}
	s.sa = nil
	return nil
}

func TestDeepAudit_H10a_RotatePreservesConcurrentSuspendViaRVPrecondition(t *testing.T) {
	store := &rvConflictOnceStore{
		sa: &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "wsa-team-a-alice",
				Namespace:       naming.AccountsNamespace,
				UID:             "uid-1",
				ResourceVersion: "rv-1",
				Labels:          map[string]string{naming.LabelManagedBy: naming.ManagedBy},
			},
		},
	}
	rotated, oldUID, err := RotateServiceAccountUID(context.Background(), store, naming.AccountsNamespace, "wsa-team-a-alice", RotateOptions{
		MaxRetries:   3,
		PollInterval: time.Millisecond,
		Timeout:      time.Second,
	})
	if err != nil {
		t.Fatalf("H-10a: expected rotation retry to succeed after RV conflict, got %v", err)
	}
	if oldUID != "uid-1" || rotated.UID == "uid-1" {
		t.Fatalf("H-10a: expected UID rotation, old=%s new=%s", oldUID, rotated.UID)
	}
	if rotated.Annotations[naming.AnnotationSuspended] != "true" {
		t.Fatalf("H-10a: expected concurrent suspended=true annotation preserved across rotation retry, got %v", rotated.Annotations)
	}
}

func TestDeepAudit_H10c_GrantRejectsFrozenNamespace(t *testing.T) {
	kube := fake.NewClientset(
		&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   naming.AccountsNamespace,
				Labels: map[string]string{naming.LabelIdentity: naming.IdentityAccounts},
			},
		},
		&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "team-frozen",
				Labels:      map[string]string{naming.LabelWorkspace: "team-frozen"},
				Annotations: map[string]string{naming.AnnotationAccessFrozen: "true"},
			},
		},
	)
	c := NewClient(kube)

	// ValidateTargetNamespace (used by list/revoke/suspend) must still succeed on a frozen Namespace.
	wsName, err := c.ValidateTargetNamespace(context.Background(), "team-frozen")
	if err != nil || wsName != "team-frozen" {
		t.Fatalf("H-10c: ValidateTargetNamespace on frozen NS = (%q, %v), want (team-frozen, nil)", wsName, err)
	}

	// Grant MUST reject creating new access against a frozen Namespace.
	_, err = c.Grant(context.Background(), GrantOptions{
		Namespace: "team-frozen",
		Workspace: "team-frozen",
		Kind:      KindServiceAccount,
		Subject:   "alice",
		Role:      naming.AccessRoleRunner,
	})
	if err == nil || !strings.Contains(err.Error(), "frozen") {
		t.Fatalf("H-10c: expected Grant on frozen Namespace to be rejected, got %v", err)
	}
}
