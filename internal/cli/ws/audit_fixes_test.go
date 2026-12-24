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
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/access"
	"github.com/scclabs/workspace/pkg/naming"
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
