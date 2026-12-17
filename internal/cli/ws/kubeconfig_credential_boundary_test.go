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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/scclabs/workspace/pkg/naming"
)

// tokenRequestCreations counts the TokenRequest subresource creates the client issued, so a
// test can assert that a refused command never minted a credential in the first place.
func tokenRequestCreations(kube *fake.Clientset) int {
	n := 0
	for _, action := range kube.Actions() {
		if action.GetVerb() == "create" && action.GetResource().Resource == "serviceaccounts" && action.GetSubresource() == "token" {
			n++
		}
	}
	return n
}

// credentialBoundaryProbeSA returns a managed Tier 1 account and a managed Tier 2
// account whose ServiceAccount names are distinguishable in error messages.
func credentialBoundaryProbeSA(t *testing.T) []*corev1.ServiceAccount {
	t.Helper()
	platformSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wsm-boundary-probe",
			Namespace: "workspace-managers",
			Labels: map[string]string{
				naming.LabelManagedBy:    naming.ManagedBy,
				naming.LabelIdentityTier: naming.IdentityTierPlatform,
			},
			Annotations: map[string]string{naming.AnnotationSubject: "boundary-probe"},
		},
	}
	tenantSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.TenantServiceAccountName("team-llm", "boundary-probe"),
			Namespace: "workspace-accounts",
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelWorkspace:       "team-llm",
				naming.LabelAccessNamespace: "team-llm",
				naming.LabelAccessRole:      naming.AccessRoleRunner,
			},
			Annotations: map[string]string{naming.AnnotationSubject: "boundary-probe"},
		},
	}
	return []*corev1.ServiceAccount{platformSA, tenantSA}
}

// TestKubeconfigIssuanceRequiresExplicitDestination pins the rule that a token-bearing
// kubeconfig is never written to stdout as the fallback for a missing --output: the
// caller must either name a 0600 file or explicitly accept stdout.
func TestKubeconfigIssuanceRequiresExplicitDestination(t *testing.T) {
	ctx := context.Background()

	t.Run("platform kubeconfig without -o or --stdout is refused before writing anything", func(t *testing.T) {
		svc, _, _, outBuf, _ := newTestService(t, credentialBoundaryProbeSA(t)[0])

		err := svc.IssuePlatformKubeconfig(ctx, KubeconfigOptions{
			SubjectOrName: "boundary-probe",
			Duration:      time.Hour,
		})
		if err == nil {
			t.Fatal("expected IssuePlatformKubeconfig without -o and without --stdout to fail")
		}
		for _, want := range []string{"--output", "--stdout"} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("error must point at %s, got %v", want, err)
			}
		}
		if outBuf.Len() != 0 {
			t.Fatalf("refused issuance must write no kubeconfig to stdout, got:\n%s", outBuf.String())
		}
	})

	t.Run("access kubeconfig without -o or --stdout is refused before writing anything", func(t *testing.T) {
		svc, _, _, outBuf, _ := newTestService(t, credentialBoundaryProbeSA(t)[1])

		err := svc.IssueAccessKubeconfig(ctx, KubeconfigOptions{
			SubjectOrName: "boundary-probe",
			Workspace:     "team-llm",
			Duration:      time.Hour,
		})
		if err == nil {
			t.Fatal("expected IssueAccessKubeconfig without -o and without --stdout to fail")
		}
		for _, want := range []string{"--output", "--stdout"} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("error must point at %s, got %v", want, err)
			}
		}
		if outBuf.Len() != 0 {
			t.Fatalf("refused issuance must write no kubeconfig to stdout, got:\n%s", outBuf.String())
		}
	})

	t.Run("platform create --issue without -o or --stdout is refused", func(t *testing.T) {
		svc, _, _, outBuf, _ := newTestService(t, credentialBoundaryProbeSA(t)[0])

		err := svc.CreatePlatform(ctx, PlatformCreateOptions{
			Subject:  "create-boundary-probe",
			Duration: time.Hour,
			Issue:    true,
		})
		if err == nil {
			t.Fatal("expected CreatePlatform(--issue) without -o and without --stdout to fail")
		}
		if outBuf.Len() != 0 {
			t.Fatalf("refused issuance must write no kubeconfig to stdout, got:\n%s", outBuf.String())
		}
	})

	t.Run("access create --issue without -o or --stdout is refused", func(t *testing.T) {
		svc, _, _, outBuf, _ := newTestService(t)

		err := svc.CreateAccess(ctx, AccessCreateOptions{
			Subject:   "create-boundary-probe",
			Workspace: "team-llm",
			Role:      naming.AccessRoleRunner,
			Duration:  time.Hour,
			Issue:     true,
		})
		if err == nil {
			t.Fatal("expected CreateAccess(--issue) without -o and without --stdout to fail")
		}
		if outBuf.Len() != 0 {
			t.Fatalf("refused issuance must write no kubeconfig to stdout, got:\n%s", outBuf.String())
		}
	})

	t.Run("explicit --stdout prints the kubeconfig and warns about exposure", func(t *testing.T) {
		svc, _, _, outBuf, errBuf := newTestService(t, credentialBoundaryProbeSA(t)[0])

		if err := svc.IssuePlatformKubeconfig(ctx, KubeconfigOptions{
			SubjectOrName: "boundary-probe",
			Duration:      time.Hour,
			Stdout:        true,
		}); err != nil {
			t.Fatalf("IssuePlatformKubeconfig(--stdout): %v", err)
		}
		if !strings.Contains(outBuf.String(), "token:") {
			t.Fatalf("expected kubeconfig on stdout, got:\n%s", outBuf.String())
		}
		warn := strings.ToLower(errBuf.String())
		if !strings.Contains(warn, "warning") || !strings.Contains(warn, "stdout") {
			t.Fatalf("expected a stdout exposure warning on stderr, got:\n%s", errBuf.String())
		}
	})

	t.Run("explicit -o writes a 0600 file and emits no exposure warning", func(t *testing.T) {
		svc, _, _, outBuf, errBuf := newTestService(t, credentialBoundaryProbeSA(t)[1])

		outPath := filepath.Join(t.TempDir(), "boundary.kubeconfig")
		if err := svc.IssueAccessKubeconfig(ctx, KubeconfigOptions{
			SubjectOrName: "boundary-probe",
			Workspace:     "team-llm",
			Duration:      time.Hour,
			Output:        outPath,
		}); err != nil {
			t.Fatalf("IssueAccessKubeconfig(-o): %v", err)
		}
		if outBuf.Len() != 0 {
			t.Fatalf("expected nothing on stdout when -o is given, got:\n%s", outBuf.String())
		}
		info, statErr := os.Stat(outPath)
		if statErr != nil {
			t.Fatalf("stat issued kubeconfig: %v", statErr)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("expected 0600 kubeconfig, got %04o", perm)
		}
		if strings.Contains(strings.ToLower(errBuf.String()), "warning") {
			t.Fatalf("expected no exposure warning for the file path, got:\n%s", errBuf.String())
		}
	})
}

// TestTenantKubeconfigNeverInheritsInsecureTLSByDefault pins the rule that a source
// kubeconfig which disables API server certificate verification does not silently make
// every issued tenant kubeconfig skip verification: that posture requires the explicit
// --insecure-skip-tls-verify opt-in, which is announced loudly.
func TestTenantKubeconfigNeverInheritsInsecureTLSByDefault(t *testing.T) {
	ctx := context.Background()

	t.Run("source kubeconfig declaring insecure-skip-tls-verify is refused", func(t *testing.T) {
		svc, _, _, outBuf, _ := newTestService(t, credentialBoundaryProbeSA(t)[0])
		svc.Clients.Endpoint.InsecureSkipTLSVerify = true

		err := svc.IssuePlatformKubeconfig(ctx, KubeconfigOptions{
			SubjectOrName: "boundary-probe",
			Duration:      time.Hour,
			Stdout:        true,
		})
		if err == nil {
			t.Fatal("expected issuance from an insecure source kubeconfig to fail")
		}
		for _, want := range []string{"insecure-skip-tls-verify", "certificate"} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("error must explain %s, got %v", want, err)
			}
		}
		if strings.Contains(outBuf.String(), "insecure-skip-tls-verify") {
			t.Fatalf("refused issuance must not render an insecure kubeconfig, got:\n%s", outBuf.String())
		}
	})

	t.Run("explicit opt-in renders insecure into the artifact and warns", func(t *testing.T) {
		svc, _, _, outBuf, errBuf := newTestService(t, credentialBoundaryProbeSA(t)[0])
		svc.Clients.Endpoint.InsecureSkipTLSVerify = true

		if err := svc.IssuePlatformKubeconfig(ctx, KubeconfigOptions{
			SubjectOrName:         "boundary-probe",
			Duration:              time.Hour,
			Stdout:                true,
			InsecureSkipTLSVerify: true,
		}); err != nil {
			t.Fatalf("IssuePlatformKubeconfig(--insecure-skip-tls-verify): %v", err)
		}
		if !strings.Contains(outBuf.String(), "insecure-skip-tls-verify: true") {
			t.Fatalf("opt-in must render insecure into the artifact, got:\n%s", outBuf.String())
		}
		warn := strings.ToLower(errBuf.String())
		if !strings.Contains(warn, "warning") || !strings.Contains(warn, "certificate") {
			t.Fatalf("expected a TLS exposure warning on stderr, got:\n%s", errBuf.String())
		}
	})

	t.Run("ad-hoc access exec is subject to the same rule", func(t *testing.T) {
		svc, _, _, _, _ := newTestService(t, credentialBoundaryProbeSA(t)[1])
		svc.Clients.Endpoint.InsecureSkipTLSVerify = true

		code, err := svc.ExecAccess(ctx, AccessExecOptions{
			SubjectOrName: "boundary-probe",
			Workspace:     "team-llm",
			Duration:      15 * time.Minute,
			Command:       []string{"sh", "-c", "echo ran"},
		})
		if err == nil {
			t.Fatal("expected ExecAccess from an insecure source kubeconfig to fail")
		}
		if code == 0 {
			t.Fatalf("expected a non-zero exit code, got %d", code)
		}
	})

	t.Run("the opt-in lets ad-hoc access exec past the guard and warns", func(t *testing.T) {
		svc, kube, _, _, errBuf := newTestService(t, credentialBoundaryProbeSA(t)[1])
		svc.Clients.Endpoint.InsecureSkipTLSVerify = true

		// The exec itself cannot succeed against a fake API server; what matters here is that the
		// opt-in carries the run past the TLS guard to the point where the token is minted.
		_, _ = svc.ExecAccess(ctx, AccessExecOptions{
			SubjectOrName:         "boundary-probe",
			Workspace:             "team-llm",
			Duration:              15 * time.Minute,
			Command:               []string{"sh", "-c", "echo ran"},
			InsecureSkipTLSVerify: true,
		})
		if n := tokenRequestCreations(kube); n != 1 {
			t.Fatalf("the opt-in must let exec mint its token, got %d TokenRequests", n)
		}
		if warn := strings.ToLower(errBuf.String()); !strings.Contains(warn, "certificate") {
			t.Fatalf("opt-in must warn that the artifact does not verify the certificate, got:\n%s", errBuf.String())
		}
	})

	t.Run("an unnamed cluster is still identified in the refusal", func(t *testing.T) {
		svc, _, _, _, _ := newTestService(t, credentialBoundaryProbeSA(t)[0])
		svc.Clients.Endpoint.InsecureSkipTLSVerify = true
		svc.Clients.Endpoint.ClusterName = ""
		server := svc.Clients.Endpoint.Server

		err := svc.IssuePlatformKubeconfig(ctx, KubeconfigOptions{
			SubjectOrName: "boundary-probe",
			Duration:      time.Hour,
			Stdout:        true,
		})
		if err == nil {
			t.Fatal("expected issuance from an insecure source kubeconfig to fail")
		}
		if strings.Contains(err.Error(), `cluster ""`) {
			t.Fatalf("refusal must not render an unnamed cluster as %s, got %v", `cluster ""`, err)
		}
		if !strings.Contains(err.Error(), server) {
			t.Fatalf("refusal must identify the target by its API server %s, got %v", server, err)
		}
	})

	t.Run("a verified source renders CA data and never insecure", func(t *testing.T) {
		svc, _, _, outBuf, _ := newTestService(t, credentialBoundaryProbeSA(t)[0])

		if err := svc.IssuePlatformKubeconfig(ctx, KubeconfigOptions{
			SubjectOrName: "boundary-probe",
			Duration:      time.Hour,
			Stdout:        true,
		}); err != nil {
			t.Fatalf("IssuePlatformKubeconfig: %v", err)
		}
		rendered := outBuf.String()
		if !strings.Contains(rendered, "certificate-authority-data:") {
			t.Fatalf("expected the source CA to be carried into the artifact, got:\n%s", rendered)
		}
		if strings.Contains(rendered, "insecure-skip-tls-verify") {
			t.Fatalf("verified source must never yield an insecure artifact, got:\n%s", rendered)
		}
	})

	t.Run("a public-CA cluster without CA data stays issuable and verified", func(t *testing.T) {
		svc, _, _, outBuf, _ := newTestService(t, credentialBoundaryProbeSA(t)[0])
		svc.Clients.Endpoint.CAData = nil

		if err := svc.IssuePlatformKubeconfig(ctx, KubeconfigOptions{
			SubjectOrName: "boundary-probe",
			Duration:      time.Hour,
			Stdout:        true,
		}); err != nil {
			t.Fatalf("expected a CA-less but verifying source kubeconfig to remain issuable: %v", err)
		}
		if rendered := outBuf.String(); strings.Contains(rendered, "insecure-skip-tls-verify") {
			t.Fatalf("CA-less source must not fall back to skipping verification, got:\n%s", rendered)
		}
	})
}

// TestRefusedIssuanceLeavesNoCredentialBehind pins the fail-fast half of the boundary: a command
// that cannot deliver its kubeconfig must not have created the account or minted the token behind
// it. Otherwise a missing --output would leave a ServiceAccount, a grant, and a live TokenRequest
// that the operator never received and cannot see — the worst of both worlds.
func TestRefusedIssuanceLeavesNoCredentialBehind(t *testing.T) {
	ctx := context.Background()

	t.Run("platform create --issue without a destination creates no account and mints no token", func(t *testing.T) {
		svc, kube, _, _, _ := newTestService(t, credentialBoundaryProbeSA(t)[0])
		saName := naming.PlatformServiceAccountName("create-boundary-probe")

		err := svc.CreatePlatform(ctx, PlatformCreateOptions{
			Subject:  "create-boundary-probe",
			Duration: time.Hour,
			Issue:    true,
		})
		if err == nil {
			t.Fatal("expected CreatePlatform(--issue) without -o and without --stdout to fail")
		}
		if _, getErr := kube.CoreV1().ServiceAccounts(svc.ManagersNS).Get(ctx, saName, metav1.GetOptions{}); !apierrors.IsNotFound(getErr) {
			t.Fatalf("refused issuance must not create %s/%s (get error: %v)", svc.ManagersNS, saName, getErr)
		}
		if n := tokenRequestCreations(kube); n != 0 {
			t.Fatalf("refused issuance must mint no TokenRequest, got %d", n)
		}
	})

	t.Run("access create --issue without a destination creates no account and mints no token", func(t *testing.T) {
		svc, kube, _, _, _ := newTestService(t)
		saName := naming.TenantServiceAccountName("team-llm", "create-boundary-probe")

		err := svc.CreateAccess(ctx, AccessCreateOptions{
			Subject:   "create-boundary-probe",
			Workspace: "team-llm",
			Role:      naming.AccessRoleRunner,
			Duration:  time.Hour,
			Issue:     true,
		})
		if err == nil {
			t.Fatal("expected CreateAccess(--issue) without -o and without --stdout to fail")
		}
		if _, getErr := kube.CoreV1().ServiceAccounts(svc.AccountsNS).Get(ctx, saName, metav1.GetOptions{}); !apierrors.IsNotFound(getErr) {
			t.Fatalf("refused issuance must not create %s/%s (get error: %v)", svc.AccountsNS, saName, getErr)
		}
		if n := tokenRequestCreations(kube); n != 0 {
			t.Fatalf("refused issuance must mint no TokenRequest, got %d", n)
		}
	})

	t.Run("an insecure source is refused before the token is minted or the file written", func(t *testing.T) {
		svc, kube, _, _, _ := newTestService(t, credentialBoundaryProbeSA(t)[0])
		svc.Clients.Endpoint.InsecureSkipTLSVerify = true

		outPath := filepath.Join(t.TempDir(), "refused.kubeconfig")
		err := svc.IssuePlatformKubeconfig(ctx, KubeconfigOptions{
			SubjectOrName: "boundary-probe",
			Duration:      time.Hour,
			Output:        outPath,
		})
		if err == nil {
			t.Fatal("expected issuance from an insecure source kubeconfig to fail")
		}
		if !strings.Contains(err.Error(), "insecure-skip-tls-verify") {
			t.Fatalf("error must name the refused field, got %v", err)
		}
		if n := tokenRequestCreations(kube); n != 0 {
			t.Fatalf("refused issuance must mint no TokenRequest, got %d", n)
		}
		if _, statErr := os.Stat(outPath); !os.IsNotExist(statErr) {
			t.Fatalf("refused issuance must not create %s (stat error: %v)", outPath, statErr)
		}
	})

	t.Run("access exec from an insecure source mints no token", func(t *testing.T) {
		svc, kube, _, _, _ := newTestService(t, credentialBoundaryProbeSA(t)[1])
		svc.Clients.Endpoint.InsecureSkipTLSVerify = true

		code, err := svc.ExecAccess(ctx, AccessExecOptions{
			SubjectOrName: "boundary-probe",
			Workspace:     "team-llm",
			Duration:      15 * time.Minute,
			Command:       []string{"sh", "-c", "echo ran"},
		})
		if err == nil {
			t.Fatal("expected ExecAccess from an insecure source kubeconfig to fail")
		}
		if code == 0 {
			t.Fatalf("expected a non-zero exit code, got %d", code)
		}
		if n := tokenRequestCreations(kube); n != 0 {
			t.Fatalf("refused exec must mint no TokenRequest, got %d", n)
		}
	})

	t.Run("both --stdout and -o are refused before the token is minted", func(t *testing.T) {
		svc, kube, _, outBuf, _ := newTestService(t, credentialBoundaryProbeSA(t)[1])
		outPath := filepath.Join(t.TempDir(), "both.kubeconfig")

		err := svc.IssueAccessKubeconfig(ctx, KubeconfigOptions{
			SubjectOrName: "boundary-probe",
			Workspace:     "team-llm",
			Duration:      time.Hour,
			Stdout:        true,
			Output:        outPath,
		})
		if err == nil {
			t.Fatal("expected --stdout together with -o to be refused")
		}
		if !strings.Contains(err.Error(), "mutually exclusive") {
			t.Fatalf("error must explain the conflict, got %v", err)
		}
		if n := tokenRequestCreations(kube); n != 0 {
			t.Fatalf("refused issuance must mint no TokenRequest, got %d", n)
		}
		if outBuf.Len() != 0 {
			t.Fatalf("refused issuance must print nothing, got:\n%s", outBuf.String())
		}
		if _, statErr := os.Stat(outPath); !os.IsNotExist(statErr) {
			t.Fatalf("refused issuance must not create %s (stat error: %v)", outPath, statErr)
		}
	})

	t.Run("platform create --issue with both --stdout and -o creates no account", func(t *testing.T) {
		svc, kube, _, _, _ := newTestService(t, credentialBoundaryProbeSA(t)[0])
		saName := naming.PlatformServiceAccountName("create-boundary-probe")

		err := svc.CreatePlatform(ctx, PlatformCreateOptions{
			Subject:  "create-boundary-probe",
			Duration: time.Hour,
			Issue:    true,
			Stdout:   true,
			Output:   filepath.Join(t.TempDir(), "both.kubeconfig"),
		})
		if err == nil {
			t.Fatal("expected --stdout together with -o to be refused")
		}
		if _, getErr := kube.CoreV1().ServiceAccounts(svc.ManagersNS).Get(ctx, saName, metav1.GetOptions{}); !apierrors.IsNotFound(getErr) {
			t.Fatalf("refused issuance must not create %s/%s (get error: %v)", svc.ManagersNS, saName, getErr)
		}
		if n := tokenRequestCreations(kube); n != 0 {
			t.Fatalf("refused issuance must mint no TokenRequest, got %d", n)
		}
	})

	t.Run("an unwritable -o destination is refused before the token is minted", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("permission-based refusal is not observable as root")
		}
		svc, kube, _, _, _ := newTestService(t, credentialBoundaryProbeSA(t)[0])

		dir := t.TempDir()
		if err := os.Chmod(dir, 0o500); err != nil {
			t.Fatalf("chmod %s read-only: %v", dir, err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
		outPath := filepath.Join(dir, "unwritable.kubeconfig")

		err := svc.IssuePlatformKubeconfig(ctx, KubeconfigOptions{
			SubjectOrName: "boundary-probe",
			Duration:      time.Hour,
			Output:        outPath,
		})
		if err == nil {
			t.Fatal("expected an unwritable -o destination to be refused")
		}
		if !strings.Contains(err.Error(), "--output/-o") {
			t.Fatalf("error must name the destination flag, got %v", err)
		}
		if n := tokenRequestCreations(kube); n != 0 {
			t.Fatalf("refused issuance must mint no TokenRequest, got %d", n)
		}
	})

	t.Run("a -o destination that is a directory is refused before the token is minted", func(t *testing.T) {
		svc, kube, _, _, _ := newTestService(t, credentialBoundaryProbeSA(t)[0])

		err := svc.IssuePlatformKubeconfig(ctx, KubeconfigOptions{
			SubjectOrName: "boundary-probe",
			Duration:      time.Hour,
			Output:        t.TempDir(),
		})
		if err == nil {
			t.Fatal("expected a directory given as -o to be refused")
		}
		if n := tokenRequestCreations(kube); n != 0 {
			t.Fatalf("refused issuance must mint no TokenRequest, got %d", n)
		}
	})
}
