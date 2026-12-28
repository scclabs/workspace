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
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestDeepAudit_H10b_M10_AccessFreezeOrderAndTTLAndOutputDir(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	wsNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-frz",
			Labels: map[string]string{naming.LabelWorkspace: "team-frz"},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-frz"},
		Status: v1.WorkspaceStatus{
			Namespace: "team-frz",
			Conditions: []metav1.Condition{
				{Type: v1.ConditionNamespace, Status: metav1.ConditionTrue},
			},
		},
	}
	saName := naming.TenantServiceAccountName("team-frz", "alice")
	sa := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      saName,
			Namespace: naming.AccountsNamespace,
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelWorkspace:       "team-frz",
				naming.LabelAccessNamespace: "team-frz",
				naming.LabelAccessRole:      naming.AccessRoleRunner,
			},
			Annotations: map[string]string{
				naming.AnnotationSubject:      "alice",
				naming.AnnotationAccessFrozen: valueTrue,
				naming.AnnotationSuspended:    valueTrue,
			},
		},
	}
	frozenRB := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:        naming.TenantRoleBindingName(saName),
			Namespace:   "team-frz",
			Labels:      map[string]string{naming.LabelManagedBy: naming.ManagedBy},
			Annotations: map[string]string{naming.AnnotationAccessFrozen: valueTrue},
		},
	}

	svc, kube, _, _, _, _ := newFullTestService(t, []runtime.Object{wsNS, sa, frozenRB}, []runtime.Object{ws})
	svc.Now = func() time.Time { return now }

	// H-10b: SetAccessRole & ResumeAccess must NOT strip access-frozen from SA when RoleBinding is still frozen.
	if err := svc.SetAccessRole(ctx, "team-frz", "", "ServiceAccount", "alice", "", naming.AccessRoleView); err == nil || !strings.Contains(err.Error(), "frozen") {
		t.Fatalf("H-10b: expected SetAccessRole to fail while RoleBinding is frozen, got %v", err)
	}
	gotSA, err := kube.CoreV1().ServiceAccounts(naming.AccountsNamespace).Get(ctx, saName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if gotSA.Annotations[naming.AnnotationAccessFrozen] != valueTrue {
		t.Fatalf("H-10b: SetAccessRole stripped access-frozen from SA despite frozen RoleBinding: %v", gotSA.Annotations)
	}

	if err := svc.ResumeAccess(ctx, "team-frz", "", "ServiceAccount", "alice", ""); err == nil || !strings.Contains(err.Error(), "frozen") {
		t.Fatalf("H-10b: expected ResumeAccess to fail while RoleBinding is frozen, got %v", err)
	}
	gotSA, err = kube.CoreV1().ServiceAccounts(naming.AccountsNamespace).Get(ctx, saName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if gotSA.Annotations[naming.AnnotationAccessFrozen] != valueTrue {
		t.Fatalf("H-10b: ResumeAccess stripped access-frozen from SA despite frozen RoleBinding: %v", gotSA.Annotations)
	}

	// M-10: CreateAccess --issue to a nonexistent workspace must NOT create output directories on disk.
	raw := clientcmdapi.Config{
		CurrentContext: "prod",
		Contexts:       map[string]*clientcmdapi.Context{"prod": {Cluster: "prod-cluster"}},
		Clusters: map[string]*clientcmdapi.Cluster{
			"prod-cluster": {
				Server:                   "https://api.example.com:6443",
				CertificateAuthorityData: []byte("-----BEGIN CERTIFICATE-----\nFAKE\n-----END CERTIFICATE-----\n"),
			},
		},
	}
	ep, err := ExtractClusterEndpoint(&raw, "prod")
	if err != nil {
		t.Fatal(err)
	}
	svc.Clients.Endpoint = ep
	tmpDir := t.TempDir()
	strayDir := filepath.Join(tmpDir, "must-not-be-created")
	err = svc.CreateAccess(ctx, AccessCreateOptions{
		Workspace: "does-not-exist",
		Subject:   "bob",
		TTL:       10 * time.Minute,
		Issue:     true,
		Output:    filepath.Join(strayDir, "bob.kubeconfig"),
	})
	if err == nil {
		t.Fatal("M-10: expected CreateAccess against missing workspace to fail")
	}
	if _, statErr := os.Stat(strayDir); !os.IsNotExist(statErr) {
		t.Fatalf("M-10: expected no output directory created on failed CreateAccess, statErr=%v", statErr)
	}
}

func TestDeepAudit_M11_DoctorVAPsAndRegistryPendingAndStatusAuditExpiry(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	// M-11a: checkValidatingAdmissionPolicies warns on retired pre-#103 VAPs and missing kueue-workload-policy.
	wqPolicy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "workspace-workload-queue-policy",
			Labels: map[string]string{"app.kubernetes.io/name": "workspace"},
		},
	}
	retiredPolicy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "workspace-devbox-hardening-policy",
			Labels: map[string]string{"app.kubernetes.io/name": "workspace"},
		},
	}
	wqBinding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "workspace-workload-queue-policy-binding",
			Labels: map[string]string{"app.kubernetes.io/name": "workspace"},
		},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{PolicyName: wqPolicy.Name},
	}
	retiredBinding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "workspace-devbox-hardening-policy-binding",
			Labels: map[string]string{"app.kubernetes.io/name": "workspace"},
		},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{PolicyName: retiredPolicy.Name},
	}
	emptyCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      platform.ConfigMapName,
			Namespace: "workspace-system",
		},
		Data: map[string]string{},
	}

	// M-11b: Expired Workspace whose controller hasn't written ConditionExpired yet must show Suspended=true in both status list and audit.
	pastExp := metav1.NewTime(now.Add(-5 * time.Minute))
	wsExp := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-exp"},
		Spec: v1.WorkspaceSpec{
			ExpiresAt: &pastExp,
			Registry:  &v1.WorkspaceRegistrySpec{Enabled: new(true)},
		},
		Status: v1.WorkspaceStatus{
			Namespace: "team-exp",
			Phase:     "Active",
			Conditions: []metav1.Condition{
				{Type: v1.ConditionReady, Status: metav1.ConditionTrue},
				{Type: v1.ConditionRegistry, Status: metav1.ConditionFalse, Reason: "Pending", Message: "syncing harbor"},
			},
		},
	}
	nsExp := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-exp",
			Labels: map[string]string{naming.LabelWorkspace: "team-exp", naming.LabelSecurityPolicy: naming.SecurityPolicyEnforce},
		},
	}

	svc, _, _, _, _, _ := newFullTestService(
		t,
		[]runtime.Object{wqPolicy, retiredPolicy, wqBinding, retiredBinding, emptyCM, nsExp},
		[]runtime.Object{wsExp},
	)
	svc.Now = func() time.Time { return now }

	// Check VAP doctor warnings + missing config.yaml key warning.
	rep := &DoctorReport{Scope: "cluster"}
	svc.checkValidatingAdmissionPolicies(ctx, rep)
	svc.checkPlatformConfig(ctx, rep)
	var sawRetired, sawMissingKueueWL, sawMissingCfgKey bool
	for _, c := range rep.Checks {
		if c.Name == "validating-admission-policies:retired" && c.Status == SeverityWarn {
			sawRetired = true
		}
		if c.Name == "validating-admission-policies:kueue-workload-policy" && c.Status == SeverityWarn {
			sawMissingKueueWL = true
		}
		if c.Name == "platform-config" && c.Status == SeverityWarn && strings.Contains(c.Message, "missing") {
			sawMissingCfgKey = true
		}
	}
	if !sawRetired || !sawMissingKueueWL || !sawMissingCfgKey {
		t.Fatalf("M-11: expected retired(%v), missingKueueWL(%v), missingCfgKey(%v) warnings, got %+v",
			sawRetired, sawMissingKueueWL, sawMissingCfgKey, rep.Checks)
	}

	// Check RegistryReady=False (Pending) does NOT produce a contradictory FAIL from inspectCRConditions.
	targetRep := svc.runTargetDoctor(ctx, "team-exp", "")
	for _, c := range targetRep.Checks {
		if strings.Contains(c.Name, "registry") && c.Status == SeverityFail {
			t.Fatalf("M-11: RegistryReady=False (Pending) should warn, not fail: %+v", c)
		}
	}

	// Check status list & audit both treat expired spec.expiresAt as Suspended=true.
	var out bytes.Buffer
	svc.Out = &out
	if err := svc.Status(ctx, StatusOptions{}); err != nil {
		t.Fatalf("Status list: %v", err)
	}
	if !strings.Contains(out.String(), "true") {
		t.Fatalf("M-11: expected status list to show Suspended=true for live-expired workspace:\n%s", out.String())
	}
	auditRep, err := svc.ComputeAudit(ctx)
	if err != nil {
		t.Fatalf("ComputeAudit: %v", err)
	}
	if len(auditRep.Rows) != 1 || !auditRep.Rows[0].Suspended {
		t.Fatalf("M-11: expected audit Suspended=true for live-expired workspace, got %+v", auditRep.Rows)
	}
}
