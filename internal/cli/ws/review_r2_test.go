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

package ws

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stesting "k8s.io/client-go/testing"

	"github.com/scclabs/workspace/pkg/access"
	"github.com/scclabs/workspace/pkg/naming"
)

func TestReviewR2_SuspendedAccountsRejectRecreateAndMalformedExpiryFailsClosed(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	svc, kube, _, _, _ := newTestService(t)
	svc.Now = func() time.Time { return now }

	// 1. Suspended Tier 1 platform SA must reject CreatePlatform re-grant.
	if err := svc.CreatePlatform(ctx, PlatformCreateOptions{Subject: "bot-r2"}); err != nil {
		t.Fatalf("CreatePlatform: %v", err)
	}
	if err := svc.SuspendPlatform(ctx, "bot-r2", ""); err != nil {
		t.Fatalf("SuspendPlatform: %v", err)
	}
	if err := svc.CreatePlatform(ctx, PlatformCreateOptions{Subject: "bot-r2"}); err == nil {
		t.Fatal("expected CreatePlatform on suspended platform account to fail")
	}

	// 2. Suspended Tier 2 tenant SA must reject Grant without AllowSuspendedResume, and ResumeAccess must succeed.
	if err := svc.CreateAccess(ctx, AccessCreateOptions{
		Workspace: "team-llm",
		Subject:   "alice-r2",
		Role:      naming.AccessRoleEdit,
	}); err != nil {
		t.Fatalf("CreateAccess: %v", err)
	}
	if err := svc.SuspendAccess(ctx, "team-llm", "", access.KindServiceAccount, "alice-r2", ""); err != nil {
		t.Fatalf("SuspendAccess: %v", err)
	}
	if err := svc.CreateAccess(ctx, AccessCreateOptions{
		Workspace: "team-llm",
		Subject:   "alice-r2",
		Role:      naming.AccessRoleEdit,
	}); err == nil {
		t.Fatal("expected CreateAccess on suspended tenant SA to fail")
	}
	if err := svc.ResumeAccess(ctx, "team-llm", "", access.KindServiceAccount, "alice-r2", ""); err != nil {
		t.Fatalf("ResumeAccess: %v", err)
	}

	// 3. Malformed expires-at annotation must fail closed instead of stripping expiry.
	saName := naming.TenantServiceAccountName("team-llm", "alice-r2")
	sa, err := kube.CoreV1().ServiceAccounts(svc.AccountsNS).Get(ctx, saName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	sa.Annotations[naming.AnnotationExpiresAt] = "not-a-timestamp"
	if _, err := kube.CoreV1().ServiceAccounts(svc.AccountsNS).Update(ctx, sa, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := svc.SetAccessRole(ctx, "team-llm", "", access.KindServiceAccount, "alice-r2", "", naming.AccessRoleView); err == nil {
		t.Fatal("expected malformed expires-at annotation to fail closed on SetAccessRole")
	}
}

func TestReviewR2_DryRunNilGuardAndCapacityForbiddenFallback(t *testing.T) {
	if changes := diffObjects(nil, nil); len(changes) != 0 {
		t.Fatalf("expected empty changes for nil diffObjects, got %+v", changes)
	}

	svc, kube, _, _, _ := newTestService(t)
	kube.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "workspace-platform", nil)
	})
	rep, err := svc.ComputeCapacityReport(context.Background())
	if err != nil || rep == nil {
		t.Fatalf("expected ComputeCapacityReport to degrade cleanly on 403 ConfigMap read, err=%v", err)
	}
	if _, err := svc.ComputeSimulation(context.Background(), SimulateOptions{
		Workspace: "team-llm",
		GPUModel:  "h800",
	}); err != nil && strings.Contains(err.Error(), "load platform config") {
		t.Fatalf("expected ComputeSimulation to degrade cleanly on 403 ConfigMap read, got %v", err)
	}
}

func TestReviewR2_AuditCapturesPreAdoptionNamespaceSA(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	preAdoptSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wsn-team-llm-legacy",
			Namespace: "workspace-accounts",
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelAccessNamespace: "team-llm",
				naming.LabelAccessRole:      naming.AccessRoleEdit,
			},
			Annotations: map[string]string{
				naming.AnnotationSubject: "legacy-user",
			},
		},
	}
	svc, _, _, _, _ := newTestService(t, preAdoptSA)
	svc.Now = func() time.Time { return now }
	snap, err := svc.collectAuditSnapshot(ctx, now)
	if err != nil {
		t.Fatalf("collectAuditSnapshot: %v", err)
	}
	found := false
	for _, rec := range snap.saByWorkspace["team-llm"] {
		if rec.Name == preAdoptSA.Name {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected pre-adoption SA %s attributed to team-llm in audit snapshot, got %+v", preAdoptSA.Name, snap.saByWorkspace)
	}
}
