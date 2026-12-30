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
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	fakediscovery "k8s.io/client-go/discovery/fake"
	k8stesting "k8s.io/client-go/testing"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/access"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestAuditFixes_TLSBoundaryAndCSVFormulaSanitization(t *testing.T) {
	// HIGH-14: Never emit both CAData and InsecureSkipTLSVerify, and never downgrade a verifying CA source.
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
		t.Fatalf("ExtractClusterEndpoint: %v", err)
	}
	if ep.InsecureSkipTLSVerify || len(ep.CAData) == 0 {
		t.Fatalf("expected verified CA endpoint, got %+v", ep)
	}
	svc := &Service{Clients: &Clients{Endpoint: ep}}
	if err := svc.preflightKubeconfigIssuance("", true, false); err != nil {
		t.Fatalf("expected verified HTTPS endpoint to pass preflight, got %v", err)
	}
	// Passing --insecure-skip-tls-verify against a verified CA source must NOT emit both CA and insecure.
	kcData, err := svc.renderTokenKubeconfig("wsa-team-a-bob", "team-a", "jwt-token", true)
	if err != nil {
		t.Fatalf("buildKubeconfigBytes: %v", err)
	}
	if strings.Contains(string(kcData), "insecure-skip-tls-verify: true") {
		t.Fatalf("must not downgrade a verified CA endpoint to insecure-skip-tls-verify:\n%s", string(kcData))
	}

	// Plaintext http:// must be refused without --insecure-skip-tls-verify.
	httpSvc := &Service{Clients: &Clients{Endpoint: ClusterEndpoint{Server: "http://127.0.0.1:8080"}}}
	if err := httpSvc.preflightKubeconfigIssuance("", true, false); err == nil {
		t.Fatal("expected plaintext http:// endpoint to fail preflight without --insecure-skip-tls-verify")
	}

	// HIGH-14: CSV formula neutralization prefixes leading =, +, -, @ with single quote.
	for _, in := range []string{"=CMD|'/C calc'!A0", "+1+1", "-2+3", "@SUM(A1:A2)", " \t=HYPERLINK(\"x\")"} {
		got := sanitizeCSVCell(in)
		if !strings.HasPrefix(got, "'") {
			t.Fatalf("sanitizeCSVCell(%q) = %q, expected leading single quote", in, got)
		}
	}
	if got := sanitizeCSVCell("normal-team-1"); got != "normal-team-1" {
		t.Fatalf("sanitizeCSVCell mutated safe value: %q", got)
	}
}

func TestAuditFixes_SuspendHoldResetAndExpiredAccessRejectedAndAuditSpotGuard(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	// MED-08: Suspend without --drain resets HoldAndDrain back to Hold.
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-drain"},
		Spec: v1.WorkspaceSpec{
			Suspend:       false,
			SuspendPolicy: v1.SuspendPolicyHoldAndDrain,
		},
	}
	// MED-09: Non-adopted namespace missing security-policy label and runner agentAccess on workspace without compute.
	wsNoCompute := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-nocomp"},
		Spec: v1.WorkspaceSpec{
			AgentAccess: &v1.WorkspaceAgentAccessSpec{Mode: v1.AgentAccessModeRunner},
		},
		Status: v1.WorkspaceStatus{Namespace: "team-nocomp"},
	}
	nsNoSec := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-nocomp",
			Labels: map[string]string{naming.LabelWorkspace: "team-nocomp"},
		},
	}

	svc, kube, core, _, _, _ := newFullTestService(t, []runtime.Object{nsNoSec}, []runtime.Object{ws, wsNoCompute})
	svc.Now = func() time.Time { return now }

	if err := svc.Suspend(ctx, SuspendOptions{Workspace: "team-drain", Drain: false}); err != nil {
		t.Fatalf("Suspend without --drain: %v", err)
	}
	gotWS, err := core.Workspaces().Get(ctx, "team-drain")
	if err != nil {
		t.Fatal(err)
	}
	if !gotWS.Spec.Suspend || gotWS.Spec.SuspendPolicy != v1.SuspendPolicyHold {
		t.Fatalf("expected Suspend=true and SuspendPolicy=Hold when --drain=false, got suspend=%v policy=%q",
			gotWS.Spec.Suspend, gotWS.Spec.SuspendPolicy)
	}

	// MED-09: Audit must NOT report Spot enabled when spec.compute == nil, and must flag missing security-policy + Runner agentAccess.
	report, err := svc.ComputeAudit(ctx)
	if err != nil {
		t.Fatalf("ComputeAudit: %v", err)
	}
	idx := -1
	for i := range report.Rows {
		if report.Rows[i].Name == "team-nocomp" {
			idx = i
			break
		}
	}
	if idx < 0 {
		t.Fatalf("expected team-nocomp in audit report, got %+v", report.Rows)
	}
	entry := &report.Rows[idx]
	if entry.SpotBorrow != "" {
		t.Fatalf("expected SpotBorrow empty when spec.compute == nil, got %q", entry.SpotBorrow)
	}
	if entry.AgentAccess != string(v1.AgentAccessModeRunner) {
		t.Fatalf("expected AgentAccess=Runner, got %q", entry.AgentAccess)
	}
	joined := strings.Join(entry.Conditions, ",")
	if !strings.Contains(joined, "MissingSecurityPolicy") {
		t.Fatalf("expected MissingSecurityPolicy condition, got %v", entry.Conditions)
	}
	if !strings.Contains(joined, "AgentRunnerWithoutSecurityPolicy") {
		t.Fatalf("expected AgentRunnerWithoutSecurityPolicy condition, got %v", entry.Conditions)
	}

	// MED-09: Expired Tier 2 SA must be rejected by both SetAccessRole and ResumeAccess.
	expSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.TenantServiceAccountName("team-nocomp", "old-user"),
			Namespace: svc.AccountsNS,
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelWorkspace:       "team-nocomp",
				naming.LabelAccessNamespace: "team-nocomp",
			},
			Annotations: map[string]string{
				naming.AnnotationSubject:   "old-user",
				naming.AnnotationExpiresAt: now.Add(-time.Hour).UTC().Format(time.RFC3339),
			},
		},
	}
	if _, err := kube.CoreV1().ServiceAccounts(svc.AccountsNS).Create(ctx, expSA, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := svc.SetAccessRole(ctx, "team-nocomp", "", access.KindServiceAccount, "old-user", "", naming.AccessRoleView); err == nil {
		t.Fatal("expected SetAccessRole on expired SA to fail")
	}
	if err := svc.ResumeAccess(ctx, "team-nocomp", "", access.KindServiceAccount, "old-user", ""); err == nil {
		t.Fatal("expected ResumeAccess on expired SA to fail")
	}

	// HIGH-14: -n resolution fails closed when Workspace lookup fails with non-NotFound error.
	svc.Clients.Core = &errWorkspacesCoreClient{CoreClient: core, getErr: errors.New("api unavailable")}
	if _, _, _, _, _, err := svc.resolveAccessTargetWithState(ctx, "", "team-nocomp"); err == nil {
		t.Fatal("expected resolveAccessTargetWithState(-n) to fail closed when getWorkspace errors")
	}
}

type errWorkspacesCoreClient struct {
	CoreClient
	getErr error
}

func (e *errWorkspacesCoreClient) Workspaces() ResourceClient[v1.Workspace, v1.WorkspaceList] {
	return &errWSResourceClient{ResourceClient: e.CoreClient.Workspaces(), getErr: e.getErr}
}

type errWSResourceClient struct {
	ResourceClient[v1.Workspace, v1.WorkspaceList]
	getErr error
}

func (e *errWSResourceClient) Get(ctx context.Context, name string) (*v1.Workspace, error) {
	if e.getErr != nil {
		return nil, e.getErr
	}
	return e.ResourceClient.Get(ctx, name)
}

func TestH06CreatePlatformInitialSuspendedAndRollbackOnBindingFailure(t *testing.T) {
	ctx := context.Background()
	svc, kube, _, _, _ := newTestService(t)

	var createdInitialSuspended bool
	kube.PrependReactor("create", "serviceaccounts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "" {
			return false, nil, nil
		}
		sa := action.(k8stesting.CreateAction).GetObject().(*corev1.ServiceAccount)
		if sa.Namespace == svc.ManagersNS {
			createdInitialSuspended = sa.Annotations[naming.AnnotationSuspended] == valueTrue
		}
		return false, nil, nil
	})
	var failIssuerRB bool
	kube.PrependReactor("create", "rolebindings", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if failIssuerRB && action.GetNamespace() == svc.AccountsNS {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: rbacv1.GroupName, Resource: "rolebindings"}, "denied", errors.New("rb blocked"))
		}
		return false, nil, nil
	})
	var rollbackUID types.UID
	kube.PrependReactor("delete", "serviceaccounts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		da := action.(k8stesting.DeleteActionImpl)
		if da.GetNamespace() == svc.ManagersNS && da.GetDeleteOptions().Preconditions != nil && da.GetDeleteOptions().Preconditions.UID != nil {
			rollbackUID = *da.GetDeleteOptions().Preconditions.UID
		}
		return false, nil, nil
	})

	// 1. Failing RoleBinding after ClusterRoleBinding creation rolls back both CRB and SA.
	failIssuerRB = true
	saName := naming.PlatformServiceAccountName("ops-rollback")
	crbName := naming.PlatformClusterRoleBindingName(saName)
	if err := svc.CreatePlatform(ctx, PlatformCreateOptions{Subject: "ops-rollback"}); err == nil {
		t.Fatal("expected CreatePlatform to fail when RoleBinding creation fails")
	}
	if !createdInitialSuspended {
		t.Fatal("expected newly created Tier 1 SA to carry suspended=true until bindings succeed")
	}
	if rollbackUID == "" {
		t.Fatal("expected Tier 1 SA rollback delete to carry UID precondition")
	}
	if _, err := kube.CoreV1().ServiceAccounts(svc.ManagersNS).Get(ctx, saName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected failed Tier 1 SA rolled back, got err=%v", err)
	}
	if _, err := kube.RbacV1().ClusterRoleBindings().Get(ctx, crbName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected partial ClusterRoleBinding rolled back, got err=%v", err)
	}

	// 2. Successful CreatePlatform clears initial suspended=true after bindings succeed.
	failIssuerRB = false
	createdInitialSuspended = false
	if err := svc.CreatePlatform(ctx, PlatformCreateOptions{Subject: "ops-ok"}); err != nil {
		t.Fatalf("CreatePlatform: %v", err)
	}
	if !createdInitialSuspended {
		t.Fatal("expected CreatePlatform to create SA initially suspended")
	}
	gotSA, err := kube.CoreV1().ServiceAccounts(svc.ManagersNS).Get(ctx, naming.PlatformServiceAccountName("ops-ok"), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get ops-ok SA: %v", err)
	}
	if gotSA.Annotations[naming.AnnotationSuspended] == valueTrue {
		t.Fatalf("expected initial suspended annotation cleared after bindings succeed, got %v", gotSA.Annotations)
	}
}

func TestH08FrozenSuspendedDeadlockAndTerminatingDelabeledRevocation(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

	activeWS := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-llm"},
		Status: v1.WorkspaceStatus{
			Namespace: "team-llm",
			Conditions: []metav1.Condition{{
				Type:   v1.ConditionNamespace,
				Status: metav1.ConditionTrue,
				Reason: "Active",
			}},
		},
	}
	saName := naming.TenantServiceAccountName("team-llm", "deadlock-user")
	staleFrozenSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      saName,
			Namespace: naming.AccountsNamespace,
			UID:       "uid-stale-1",
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelWorkspace:       "team-llm",
				naming.LabelAccessNamespace: "team-llm",
				naming.LabelAccessRole:      naming.AccessRoleRunner,
			},
			Annotations: map[string]string{
				naming.AnnotationSubject:      "deadlock-user",
				naming.AnnotationAccessFrozen: valueTrue,
				naming.AnnotationSuspended:    valueTrue,
			},
		},
	}
	svc, kube, coreCl, _, _ := newTestService(t, staleFrozenSA)
	svc.Now = func() time.Time { return now }
	coreCl.workspaces.put("team-llm", activeWS)

	// 1. SetAccessRole and ResumeAccess on an active Workspace clear stale access-frozen and succeed.
	if err := svc.SetAccessRole(ctx, "team-llm", "", access.KindServiceAccount, "deadlock-user", "", naming.AccessRoleEdit); err != nil {
		t.Fatalf("SetAccessRole should clear stale access-frozen on active Workspace: %v", err)
	}
	afterRoleSA, err := kube.CoreV1().ServiceAccounts(svc.AccountsNS).Get(ctx, saName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if afterRoleSA.Annotations[naming.AnnotationAccessFrozen] != "" {
		t.Fatalf("expected stale access-frozen cleared by SetAccessRole, got %v", afterRoleSA.Annotations)
	}

	// Re-stamp access-frozen to also test ResumeAccess clearing stale access-frozen directly.
	afterRoleSA.Annotations[naming.AnnotationAccessFrozen] = valueTrue
	if _, err := kube.CoreV1().ServiceAccounts(svc.AccountsNS).Update(ctx, afterRoleSA, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := svc.ResumeAccess(ctx, "team-llm", "", access.KindServiceAccount, "deadlock-user", ""); err != nil {
		t.Fatalf("ResumeAccess should clear stale access-frozen on active Workspace: %v", err)
	}
	resumedSA, err := kube.CoreV1().ServiceAccounts(svc.AccountsNS).Get(ctx, saName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if resumedSA.Annotations[naming.AnnotationAccessFrozen] != "" || resumedSA.Annotations[naming.AnnotationSuspended] != "" {
		t.Fatalf("expected both access-frozen and suspended cleared on ResumeAccess, got %v", resumedSA.Annotations)
	}

	// 2. SuspendAccess clears access-frozen so rotation does not carry frozen+suspended deadlock.
	resumedSA.Annotations[naming.AnnotationAccessFrozen] = valueTrue
	if _, err := kube.CoreV1().ServiceAccounts(svc.AccountsNS).Update(ctx, resumedSA, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := svc.SuspendAccess(ctx, "team-llm", "", access.KindServiceAccount, "deadlock-user", ""); err != nil {
		t.Fatalf("SuspendAccess: %v", err)
	}
	suspSA, err := kube.CoreV1().ServiceAccounts(svc.AccountsNS).Get(ctx, saName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if suspSA.Annotations[naming.AnnotationAccessFrozen] != "" || suspSA.Annotations[naming.AnnotationSuspended] != valueTrue {
		t.Fatalf("expected SuspendAccess to clear access-frozen while keeping suspended=true, got %v", suspSA.Annotations)
	}

	// 3. RevokeAccess falls back to direct SA resolution when Workspace is terminating or standalone NS is de-labeled.
	delTS := metav1.NewTime(now)
	termWS := activeWS.DeepCopy()
	termWS.DeletionTimestamp = &delTS
	coreCl.workspaces.put("team-llm", termWS)
	uidBeforeRevoke := suspSA.UID
	if err := svc.RevokeAccess(ctx, "team-llm", "", "deadlock-user", ""); err != nil {
		t.Fatalf("RevokeAccess on terminating Workspace failed: %v", err)
	}
	revokedSA, err := kube.CoreV1().ServiceAccounts(svc.AccountsNS).Get(ctx, saName, metav1.GetOptions{})
	if err != nil || revokedSA.UID == uidBeforeRevoke {
		t.Fatalf("expected UID rotated on terminating Workspace, old=%s new=%v err=%v", uidBeforeRevoke, revokedSA, err)
	}

	// 4. DeleteAccess on de-labeled standalone namespace deletes SA even when RoleBinding DELETE is blocked (e.g. by VAP),
	// and DeleteAccess for external OIDC User succeeds on de-labeled standalone namespace.
	delabeledNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "standalone-gone"}}
	standaloneSAName := naming.TenantServiceAccountName("standalone-gone", "leaked-bot")
	standaloneSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      standaloneSAName,
			Namespace: svc.AccountsNS,
			UID:       "uid-standalone-1",
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelAccessNamespace: "standalone-gone",
				naming.LabelAccessRole:      naming.AccessRoleRunner,
			},
			Annotations: map[string]string{naming.AnnotationSubject: "leaked-bot"},
		},
	}
	standaloneRB := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.TenantRoleBindingName(standaloneSAName),
			Namespace: "standalone-gone",
			Labels:    map[string]string{naming.LabelManagedBy: naming.ManagedBy},
		},
	}
	oidcRB := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.ExternalSubjectRoleBindingName(access.KindUser, "sso@example.com"),
			Namespace: "standalone-gone",
			Labels:    map[string]string{naming.LabelManagedBy: naming.ManagedBy, naming.LabelSubjectKind: access.KindUser},
		},
	}
	if _, err := kube.CoreV1().Namespaces().Create(ctx, delabeledNS, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := kube.CoreV1().ServiceAccounts(svc.AccountsNS).Create(ctx, standaloneSA, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := kube.RbacV1().RoleBindings("standalone-gone").Create(ctx, standaloneRB, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := kube.RbacV1().RoleBindings("standalone-gone").Create(ctx, oidcRB, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	if err := svc.RevokeAccess(ctx, "", "standalone-gone", "leaked-bot", ""); err != nil {
		t.Fatalf("RevokeAccess on de-labeled standalone namespace failed: %v", err)
	}
	if err := svc.DeleteAccess(ctx, "", "standalone-gone", access.KindUser, "sso@example.com", ""); err != nil {
		t.Fatalf("DeleteAccess(User) on de-labeled standalone namespace failed: %v", err)
	}

	kube.PrependReactor("delete", "rolebindings", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetNamespace() == "standalone-gone" {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: rbacv1.GroupName, Resource: "rolebindings"}, standaloneRB.Name, errors.New("vap blocked delabeled ns"))
		}
		return false, nil, nil
	})
	if err := svc.DeleteAccess(ctx, "", "standalone-gone", access.KindServiceAccount, "leaked-bot", ""); err == nil {
		t.Fatal("expected DeleteAccess to surface RoleBinding delete error after deleting SA")
	}
	if _, err := kube.CoreV1().ServiceAccounts(svc.AccountsNS).Get(ctx, standaloneSAName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected SA %s deleted BEFORE RoleBinding error so JWTs are invalidated, got err=%v", standaloneSAName, err)
	}
}

func TestH09AuditAndStatusDoNotLeakConflictingNamespaceState(t *testing.T) {
	ctx := context.Background()
	ownerNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "shared-target",
			Labels: map[string]string{
				naming.LabelWorkspace:                "ws-owner",
				naming.LabelNetworkIsolated:          valueTrue,
				naming.LabelSecurityPolicy:           naming.SecurityPolicyEnforce,
				"pod-security.kubernetes.io/enforce": "restricted",
			},
		},
	}
	ownerWS := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "ws-owner"},
		Status: v1.WorkspaceStatus{
			Namespace: "shared-target",
			Phase:     phaseRunning,
			Conditions: []metav1.Condition{
				{Type: v1.ConditionReady, Status: metav1.ConditionTrue, Reason: phaseReady},
				{Type: v1.ConditionNamespace, Status: metav1.ConditionTrue, Reason: "Active"},
			},
		},
	}
	off := false
	conflictWS := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "ws-conflict"},
		Spec: v1.WorkspaceSpec{
			Namespace: "shared-target",
			Network:   &v1.WorkspaceNetworkSpec{IsolateCrossWorkspace: &off},
		},
		Status: v1.WorkspaceStatus{
			Namespace: "shared-target",
			Phase:     "Failed",
			Conditions: []metav1.Condition{
				{Type: v1.ConditionReady, Status: metav1.ConditionFalse, Reason: "NamespaceConflict"},
				{Type: v1.ConditionNamespace, Status: metav1.ConditionFalse, Reason: "NamespaceConflict"},
			},
		},
	}
	ownerRQ := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: naming.NamespaceResourceQuotaName, Namespace: "shared-target"},
		Status: corev1.ResourceQuotaStatus{
			Hard: corev1.ResourceList{corev1.ResourcePods: resource.MustParse("50")},
			Used: corev1.ResourceList{corev1.ResourcePods: resource.MustParse("7")},
		},
	}
	preAdoptSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.TenantServiceAccountName("shared-target", "legacy-user"),
			Namespace: naming.AccountsNamespace,
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelAccessNamespace: "shared-target",
			},
			Annotations: map[string]string{naming.AnnotationSubject: "legacy-user"},
		},
	}
	ownerRB := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.ExternalSubjectRoleBindingName(access.KindUser, "owner-oidc@example.com"),
			Namespace: "shared-target",
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelAccessNamespace: "shared-target",
				naming.LabelSubjectKind:     access.KindUser,
			},
			Annotations: map[string]string{naming.AnnotationSubject: "owner-oidc@example.com"},
		},
	}

	svc, _, _, _, outBuf, _ := newFullTestService(
		t,
		[]runtime.Object{ownerNS, ownerRQ, preAdoptSA, ownerRB},
		[]runtime.Object{ownerWS, conflictWS},
	)

	report, err := svc.ComputeAudit(ctx)
	if err != nil {
		t.Fatalf("ComputeAudit: %v", err)
	}
	byWS := make(map[string]AuditRow, len(report.Rows))
	for _, r := range report.Rows {
		byWS[r.Name] = r
	}
	if byWS["ws-owner"].AccessSubjects != 2 || byWS["ws-owner"].PodSecurity != "restricted" {
		t.Fatalf("expected ws-owner to own 2 subjects and restricted PSA, got %+v", byWS["ws-owner"])
	}
	if byWS["ws-conflict"].AccessSubjects != 0 || byWS["ws-conflict"].PodSecurity != "" || byWS["ws-conflict"].Isolation != "Shared" {
		t.Fatalf("ws-conflict leaked ownerNS posture or access subjects: %+v", byWS["ws-conflict"])
	}

	outBuf.Reset()
	if err := svc.Status(ctx, StatusOptions{Workspace: "ws-conflict"}); err != nil {
		t.Fatalf("Status(ws-conflict): %v", err)
	}
	statusOut := outBuf.String()
	for _, forbidden := range []string{"legacy-user", "owner-oidc@example.com", naming.NamespaceResourceQuotaName} {
		if strings.Contains(statusOut, forbidden) {
			t.Fatalf("Status(ws-conflict) leaked %q from ws-owner's namespace:\n%s", forbidden, statusOut)
		}
	}
}

func TestM11SchemelessServerURLRejectedAndL03ExecGracefulCancel(t *testing.T) {
	// M-11: Schemeless, hostless, and empty API server URLs must be rejected without --insecure-skip-tls-verify.
	for _, badServer := range []string{"127.0.0.1:6443", "api.example.com:6443", "//127.0.0.1:6443", "https://", ""} {
		if _, err := resolveArtifactTLSVerification(ClusterEndpoint{Server: badServer}, false); err == nil {
			t.Fatalf("expected resolveArtifactTLSVerification(%q, allowInsecure=false) to fail", badServer)
		}
	}
	// Empty server must still fail even with allowInsecure=true.
	if _, err := resolveArtifactTLSVerification(ClusterEndpoint{Server: "  "}, true); err == nil {
		t.Fatal("expected empty server URL to fail even with allowInsecure=true")
	}
	// Schemeless URL is permitted only with explicit allowInsecure=true.
	if insecure, err := resolveArtifactTLSVerification(ClusterEndpoint{Server: "127.0.0.1:6443"}, true); err != nil || !insecure {
		t.Fatalf("expected schemeless server URL with allowInsecure=true to return (true, nil), got (%v, %v)", insecure, err)
	}

	// L-03: ExecAccess sends graceful SIGTERM via cmd.Cancel when parent context is canceled.
	activeWS := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-llm"},
		Status: v1.WorkspaceStatus{
			Namespace:  "team-llm",
			Conditions: []metav1.Condition{{Type: v1.ConditionNamespace, Status: metav1.ConditionTrue, Reason: "Active"}},
		},
	}
	saName := naming.TenantServiceAccountName("team-llm", "exec-sigterm")
	execSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      saName,
			Namespace: naming.AccountsNamespace,
			UID:       "uid-exec-1",
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelWorkspace:       "team-llm",
				naming.LabelAccessNamespace: "team-llm",
				naming.LabelAccessRole:      naming.AccessRoleRunner,
			},
			Annotations: map[string]string{naming.AnnotationSubject: "exec-sigterm"},
		},
	}
	svc, _, coreCl, _, _ := newTestService(t, execSA)
	coreCl.workspaces.put("team-llm", activeWS)

	markerFile := filepath.Join(t.TempDir(), "sigterm.txt")
	readyFile := filepath.Join(t.TempDir(), "ready.txt")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(readyFile); err == nil {
				cancel()
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
	}()

	script := `trap 'printf TERM > "$1"; exit 0' TERM; printf READY > "$2"; while :; do sleep 0.05; done`
	_, _ = svc.ExecAccess(ctx, AccessExecOptions{
		Workspace:     "team-llm",
		SubjectOrName: "exec-sigterm",
		Duration:      15 * time.Minute,
		Command:       []string{"sh", "-c", script, "sh", markerFile, readyFile},
	})
	gotMarker, err := os.ReadFile(markerFile)
	if err != nil || string(gotMarker) != "TERM" {
		t.Fatalf("expected ExecAccess context cancellation to deliver graceful SIGTERM, marker=%q err=%v", string(gotMarker), err)
	}
}

func TestM12DoctorSplitControlPlaneSharedElasticCQRegistrySimulateAndCapacity(t *testing.T) {
	ctx := context.Background()

	// 1. splitControlPlane: controller-manager runs queue with --enable-kueue=true, while global-controller
	// runs resourcepool,hardwareprobe without queue -> kueueFlag must stay true (not overwritten to false).
	readyMgrPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "workspace-controller-manager-0",
			Namespace: platform.DefaultNamespace,
			Labels:    map[string]string{"app.kubernetes.io/name": "workspace"},
		},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
	shardDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "workspace-controller-manager",
			Namespace: platform.DefaultNamespace,
			Labels:    map[string]string{"app.kubernetes.io/name": "workspace", "control-plane": "controller-manager"},
		},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name: "manager",
						Args: []string{"--controllers=workspace,namespacesync,queue,accounting", "--enable-kueue=true"},
					}},
				},
			},
		},
	}
	globalDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "workspace-global-controller",
			Namespace: platform.DefaultNamespace,
			Labels:    map[string]string{"app.kubernetes.io/name": "workspace"},
		},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name: "manager",
						Args: []string{"--controllers=resourcepool,hardwareprobe"},
					}},
				},
			},
		},
	}
	regDisabledWS := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-reg-disabled"},
		Spec: v1.WorkspaceSpec{
			Registry: &v1.WorkspaceRegistrySpec{Enabled: new(true)},
		},
		Status: v1.WorkspaceStatus{
			Namespace: "team-reg-disabled",
			Registry:  &v1.WorkspaceRegistryStatus{Phase: statusDisabled},
			Conditions: []metav1.Condition{
				{Type: v1.ConditionReady, Status: metav1.ConditionTrue, Reason: phaseReady},
				{Type: v1.ConditionRegistry, Status: metav1.ConditionTrue, Reason: statusDisabled, Message: "Harbor not configured"},
			},
		},
	}
	regDisabledNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-reg-disabled",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-reg-disabled",
				naming.LabelSecurityPolicy:     naming.SecurityPolicyEnforce,
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
				naming.LabelWebhookMutate:      valueTrue,
				naming.LabelNetworkIsolated:    valueTrue,
			},
		},
	}

	svcDoc, kubeDoc, _, _, outDoc, _ := newFullTestService(
		t,
		[]runtime.Object{readyMgrPod, shardDeploy, globalDeploy, regDisabledNS},
		[]runtime.Object{regDisabledWS},
	)
	kubeDoc.Discovery().(*fakediscovery.FakeDiscovery).Resources = fullDiscoveryResources()[:1]
	caps := svcDoc.detectManagerCapabilities(ctx, []corev1.Pod{*readyMgrPod})
	if caps.kueueFlag == nil || !*caps.kueueFlag {
		t.Fatalf("expected splitControlPlane kueueFlag=true, got %v", caps.kueueFlag)
	}
	if err := svcDoc.Doctor(ctx, DoctorOptions{}); err != nil {
		t.Fatalf("cluster Doctor: %v\n%s", err, outDoc.String())
	}
	// Kueue must NOT be skipped; and L-04 registry disabled on operator must emit [WARN] registry, not [PASS].
	for _, want := range []string{"[WARN] kueue-v1beta2", "[WARN] registry"} {
		if !strings.Contains(outDoc.String(), want) {
			t.Fatalf("expected %q in cluster doctor output:\n%s", want, outDoc.String())
		}
	}

	// Target doctor on regDisabledWS must also emit [WARN] registry rather than [PASS].
	outDoc.Reset()
	if err := svcDoc.Doctor(ctx, DoctorOptions{Workspace: "team-reg-disabled"}); err != nil {
		t.Fatalf("target Doctor: %v\n%s", err, outDoc.String())
	}
	if !strings.Contains(outDoc.String(), "[WARN] registry") {
		t.Fatalf("expected [WARN] registry in target doctor output:\n%s", outDoc.String())
	}

	// Also verify parseManagerArgs infers false when --controllers omits queue/cohort across all workloads.
	var noQueueCaps clusterCapabilities
	parseManagerArgs(&noQueueCaps, []string{"--controllers=workspace,namespacesync"})
	parseManagerArgs(&noQueueCaps, []string{"--controllers=resourcepool,hardwareprobe"})
	if noQueueCaps.kueueFlag == nil || *noQueueCaps.kueueFlag {
		t.Fatalf("expected kueueFlag=false when no controller runs queue/cohort, got %v", noQueueCaps.kueueFlag)
	}

	// 2. doctorWorkspaceUsesSharedElasticCQ respects FairSharingWeight and platform QueueingStrategy.
	strictCfg := platform.ComputeConfig{OnDemandQueueingStrategy: naming.QueueingStrategyStrictFIFO}
	weight := int32(5)
	wsWeighted := &v1.Workspace{
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{FairSharingWeight: &weight},
		},
	}
	if doctorWorkspaceUsesSharedElasticCQ(wsWeighted, naming.OndemandQueueName, strictCfg) {
		t.Fatal("Workspace with spec.compute.fairSharingWeight must not expect shared elastic ClusterQueue")
	}
	wsMatchingStrategy := &v1.Workspace{
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				OnDemand: &v1.WorkspaceElasticQueueSpec{QueueingStrategy: naming.QueueingStrategyStrictFIFO},
			},
		},
	}
	if !doctorWorkspaceUsesSharedElasticCQ(wsMatchingStrategy, naming.OndemandQueueName, strictCfg) {
		t.Fatal("Workspace whose elastic queueingStrategy matches platform compute config must use shared elastic CQ")
	}
	wsDifferentStrategy := &v1.Workspace{
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				OnDemand: &v1.WorkspaceElasticQueueSpec{QueueingStrategy: naming.QueueingStrategyBestEffortFIFO},
			},
		},
	}
	if doctorWorkspaceUsesSharedElasticCQ(wsDifferentStrategy, naming.OndemandQueueName, strictCfg) {
		t.Fatal("Workspace whose elastic queueingStrategy differs from platform compute config must use dedicated CQ")
	}

	// 3. Simulate & Capacity on manual GPU ResourcePool omitting spec.gpuModel + ws.Spec.ResourcePools prioritization.
	topoCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: "compute:\n  defaultHotSpareNodes: 0\n  defaultTopologyLevels: [nvidia.com/superpod-su, kubernetes.io/hostname]\n",
		},
	}
	nodeA := makeComputeNode("node-a100", "a100", false, 8, true)
	nodeA.Labels["pool"] = "pool-a"
	nodeH := makeComputeNode("node-h800", "h800", true, 8, true)
	nodeH.Labels["pool"] = "pool-z-manual"

	poolA := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "a100", NodeSelector: map[string]string{"pool": "pool-a"}},
		Status:     v1.ResourcePoolStatus{TotalGPU: 8},
	}
	// Manual GPU pool omitting Spec.GPUModel and with Status.TotalGPU == 0!
	manualPoolZ := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-z-manual"},
		Spec:       v1.ResourcePoolSpec{NodeSelector: map[string]string{"pool": "pool-z-manual"}},
		Status:     v1.ResourcePoolStatus{TotalGPU: 0},
	}
	pinnedWS := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-pinned"},
		Spec:       v1.WorkspaceSpec{ResourcePools: []string{"pool-z-manual"}},
	}

	svcCap, _, _, _, _, _ := newFullTestService(
		t,
		[]runtime.Object{topoCM, nodeA, nodeH},
		[]runtime.Object{poolA, manualPoolZ, pinnedWS},
	)
	simRep, err := svcCap.ComputeSimulation(ctx, SimulateOptions{
		Workspace: "team-pinned", Guaranteed: 8, GuaranteedSet: true,
	})
	if err != nil {
		t.Fatalf("ComputeSimulation(team-pinned): %v", err)
	}
	if simRep.GPUModel != "h800" || !simRep.RDMA {
		t.Fatalf("expected simulate to prioritize pinned manual pool-z-manual (h800, rdma=true), got (%q, rdma=%v)",
			simRep.GPUModel, simRep.RDMA)
	}

	capRep, err := svcCap.ComputeCapacityReport(ctx)
	if err != nil {
		t.Fatalf("ComputeCapacityReport: %v", err)
	}
	var manualTopo string
	for _, p := range capRep.ResourcePools {
		if p.Pool == "pool-z-manual" {
			manualTopo = p.Topology
		}
	}
	if manualTopo != naming.DefaultClusterTopologyName {
		t.Fatalf("expected manual GPU pool omitting spec.gpuModel to get %q, got %q",
			naming.DefaultClusterTopologyName, manualTopo)
	}

	// L-05: Root command Long help lists yaml for audit.
	var cmdOut, cmdErr bytes.Buffer
	rootCmd := NewRootCmd(&cmdOut, &cmdErr, func(*KubeFlags) (*Clients, error) { return &Clients{}, nil })
	if !strings.Contains(rootCmd.Long, "(table/json/yaml/csv)") {
		t.Fatalf("expected root help to advertise (table/json/yaml/csv) for audit, got:\n%s", rootCmd.Long)
	}
}
