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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	authnv1 "k8s.io/api/authentication/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"

	"github.com/scclabs/workspace/pkg/access"
	"github.com/scclabs/workspace/pkg/naming"
)

// printedCommand returns the command the CLI told the operator to run, i.e. the single
// backticked `kubectl ws ...` invocation embedded in a hint line. Tests assert on it by running
// it rather than by matching its text, because a hint that names a flag-typo or omits a required
// argument reads perfectly well and still fails the operator at the one moment they need it.
func printedCommand(t *testing.T, hint string) string {
	t.Helper()
	const marker = "`kubectl ws "
	_, rest, ok := strings.Cut(hint, marker)
	if !ok {
		t.Fatalf("hint prints no runnable command: %q", hint)
	}
	rest, _, ok = strings.Cut(rest, "`")
	if !ok {
		t.Fatalf("hint opens a command it never closes: %q", hint)
	}
	return "kubectl ws " + rest
}

// runPrintedCommand executes a hint's command through the real cobra tree — the same root
// command, flag parsing and required-argument checks an operator gets — against the fake
// cluster the test already populated.
func runPrintedCommand(t *testing.T, svc *Service, hint string) string {
	t.Helper()
	cmdline := printedCommand(t, hint)
	fields := strings.Fields(cmdline)
	if len(fields) < 3 {
		t.Fatalf("printed command %q names no subcommand", cmdline)
	}
	clients := svc.Clients
	var out, errOut bytes.Buffer
	root := NewRootCmd(&out, &errOut, func(*KubeFlags) (*Clients, error) { return clients, nil })
	root.SetArgs(fields[2:])
	if err := root.Execute(); err != nil {
		t.Fatalf("the command the CLI printed is not runnable: `%s` failed: %v (stderr: %s)", cmdline, err, errOut.String())
	}
	return cmdline
}

// TestResumeHintCommandsAreRunnable pins the recovery path a suspension leaves behind: after
// `resume` restores the RBAC binding it tells the operator how to get a fresh credential, and
// that command has to run as printed. The destination flag is the part that breaks silently —
// issuance has required an explicit `-o`/`--stdout` since the credential-boundary change, so a
// hint that omits it points at a command that refuses to run.
func TestResumeHintCommandsAreRunnable(t *testing.T) {
	ctx := context.Background()
	t.Run("tenant", func(t *testing.T) {
		svc, _, _, _, errBuf := newTestService(t)
		if err := svc.CreateAccess(ctx, AccessCreateOptions{
			Workspace: "team-llm", Subject: "hint-probe", Role: naming.AccessRoleEdit,
		}); err != nil {
			t.Fatalf("CreateAccess: %v", err)
		}
		if err := svc.SuspendAccess(ctx, "team-llm", "", access.KindServiceAccount, "hint-probe", ""); err != nil {
			t.Fatalf("SuspendAccess: %v", err)
		}
		errBuf.Reset()
		if err := svc.ResumeAccess(ctx, "team-llm", "", access.KindServiceAccount, "hint-probe", ""); err != nil {
			t.Fatalf("ResumeAccess: %v", err)
		}

		dir := t.TempDir()
		t.Chdir(dir)
		cmdline := runPrintedCommand(t, svc, errBuf.String())
		want := naming.TenantServiceAccountName("team-llm", "hint-probe") + ".kubeconfig"
		info, err := os.Stat(want)
		if err != nil {
			t.Fatalf("`%s` reported success but wrote no %s: %v", cmdline, want, err)
		}
		if info.Size() == 0 {
			t.Fatalf("`%s` wrote an empty %s", cmdline, want)
		}
	})

	t.Run("platform", func(t *testing.T) {
		svc, _, _, _, errBuf := newTestService(t)
		if err := svc.CreatePlatform(ctx, PlatformCreateOptions{Subject: "hint-probe-bot"}); err != nil {
			t.Fatalf("CreatePlatform: %v", err)
		}
		if err := svc.SuspendPlatform(ctx, "hint-probe-bot", ""); err != nil {
			t.Fatalf("SuspendPlatform: %v", err)
		}
		errBuf.Reset()
		if err := svc.ResumePlatform(ctx, "hint-probe-bot", ""); err != nil {
			t.Fatalf("ResumePlatform: %v", err)
		}

		dir := t.TempDir()
		t.Chdir(dir)
		cmdline := runPrintedCommand(t, svc, errBuf.String())
		want := naming.PlatformServiceAccountName("hint-probe-bot") + ".kubeconfig"
		info, err := os.Stat(want)
		if err != nil {
			t.Fatalf("`%s` reported success but wrote no %s: %v", cmdline, want, err)
		}
		if info.Size() == 0 {
			t.Fatalf("`%s` wrote an empty %s", cmdline, want)
		}
	})
}

// TestPlatformSuspendRetryHintRevokes pins the other half of the same contract, on the path
// where it matters most: when the rotation that revokes the tokens fails, the error text is the
// only recovery route the operator is given, so the command it prints must run — and must target
// the account it was printed for.
func TestPlatformSuspendRetryHintRevokes(t *testing.T) {
	ctx := context.Background()
	svc, kube, _, _, _ := newTestService(t)

	var failDeletes atomic.Bool
	failDeletes.Store(true)
	kube.PrependReactor("delete", "serviceaccounts", func(k8stesting.Action) (bool, runtime.Object, error) {
		if failDeletes.Load() {
			return true, nil, errors.New("injected ServiceAccount delete failure")
		}
		return false, nil, nil
	})

	if err := svc.CreatePlatform(ctx, PlatformCreateOptions{Subject: "retry-probe-bot"}); err != nil {
		t.Fatalf("CreatePlatform: %v", err)
	}
	saName := naming.PlatformServiceAccountName("retry-probe-bot")

	err := svc.SuspendPlatform(ctx, "retry-probe-bot", "")
	if err == nil {
		t.Fatal("SuspendPlatform reported success although the revocation rotation failed")
	}
	before, getErr := kube.CoreV1().ServiceAccounts(svc.ManagersNS).Get(ctx, saName, metav1.GetOptions{})
	if getErr != nil {
		t.Fatalf("get platform SA: %v", getErr)
	}

	failDeletes.Store(false)
	cmdline := runPrintedCommand(t, svc, err.Error())

	after, getErr := kube.CoreV1().ServiceAccounts(svc.ManagersNS).Get(ctx, saName, metav1.GetOptions{})
	if getErr != nil {
		t.Fatalf("get revoked platform SA: %v", getErr)
	}
	if after.UID == before.UID {
		t.Fatalf("`%s` exited 0 but left UID %s in place, so the tokens it claims to have revoked are still usable",
			cmdline, after.UID)
	}
	if got := access.ParseGeneration(after.Annotations[naming.AnnotationRevocationGeneration]); got != 1 {
		t.Fatalf("rev-gen after the retry = %d, want 1", got)
	}
}

// TestSuspendAccessRevokesPriorTokens pins the F8 contract: suspending a tenant account must
// do more than drop its RoleBinding. The API server validates a TokenRequest-issued JWT
// against the ServiceAccount UID that was current when the token was minted, so replacing the
// UID is what turns "cannot reach the cluster any more" into "the credential no longer
// authenticates at all".
func TestSuspendAccessRevokesPriorTokens(t *testing.T) {
	ctx := context.Background()
	svc, kube, _, _, errBuf := newTestService(t)

	if err := svc.CreateAccess(ctx, AccessCreateOptions{
		Workspace: "team-llm",
		Subject:   "revoke-probe",
		Role:      naming.AccessRoleEdit,
	}); err != nil {
		t.Fatalf("CreateAccess: %v", err)
	}
	saName := naming.TenantServiceAccountName("team-llm", "revoke-probe")
	before, err := kube.CoreV1().ServiceAccounts(svc.AccountsNS).Get(ctx, saName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get tenant SA: %v", err)
	}
	if before.UID == "" {
		t.Fatal("test harness assigned no ServiceAccount UID, so UID rotation cannot be observed")
	}
	if got := access.ParseGeneration(before.Annotations[naming.AnnotationRevocationGeneration]); got != 0 {
		t.Fatalf("fresh tenant SA already reports rev-gen %d, want 0", got)
	}

	errBuf.Reset()
	if err := svc.SuspendAccess(ctx, "team-llm", "", access.KindServiceAccount, "revoke-probe", ""); err != nil {
		t.Fatalf("SuspendAccess: %v", err)
	}
	after, err := kube.CoreV1().ServiceAccounts(svc.AccountsNS).Get(ctx, saName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get suspended tenant SA: %v", err)
	}

	if after.UID == before.UID {
		t.Fatalf(
			"suspend left UID %s in place, so JWTs issued before the suspend still authenticate and stay usable until they expire",
			after.UID,
		)
	}
	if got := access.ParseGeneration(after.Annotations[naming.AnnotationRevocationGeneration]); got != 1 {
		t.Fatalf("rev-gen after suspend = %d, want 1", got)
	}
	// Rotation must not undo the suspend it is part of: the recreated SA carries the
	// suspended marker (pkg/access preserves that annotation across rotation).
	if after.Annotations[naming.AnnotationSuspended] != valueTrue {
		t.Fatalf("suspend must survive its own rotation, got suspended=%q", after.Annotations[naming.AnnotationSuspended])
	}
	if after.Annotations[naming.AnnotationSubject] != before.Annotations[naming.AnnotationSubject] {
		t.Fatalf("rotation lost the subject annotation: %q -> %q",
			before.Annotations[naming.AnnotationSubject], after.Annotations[naming.AnnotationSubject])
	}
	if after.Labels[naming.LabelManagedBy] != naming.ManagedBy {
		t.Fatalf("rotation lost the managed-by label: %v", after.Labels)
	}

	// Suspension keeps its original RBAC effect.
	if _, err := kube.RbacV1().RoleBindings("team-llm").Get(ctx, naming.TenantRoleBindingName(saName), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected tenant RoleBinding removed on suspend, got err=%v", err)
	}

	msg := errBuf.String()
	if !strings.Contains(msg, "UID rotated") {
		t.Fatalf("suspend output does not report the revocation: %q", msg)
	}
	if strings.Contains(msg, "remain valid") {
		t.Fatalf("suspend output still tells the operator prior JWTs stay valid: %q", msg)
	}

	// Suspend stays recoverable for access: resume restores the binding, and says plainly that
	// the credentials it revoked do not come back with it. Whether the re-issuance command it
	// prints actually runs is pinned separately, by TestResumeHintCommandsAreRunnable.
	errBuf.Reset()
	if err := svc.ResumeAccess(ctx, "team-llm", "", access.KindServiceAccount, "revoke-probe", ""); err != nil {
		t.Fatalf("ResumeAccess: %v", err)
	}
	if resumed := errBuf.String(); !strings.Contains(resumed, "stay invalid") {
		t.Fatalf("resume output does not warn that revoked tokens stay revoked: %q", resumed)
	}
	if _, err := kube.RbacV1().RoleBindings("team-llm").Get(ctx, naming.TenantRoleBindingName(saName), metav1.GetOptions{}); err != nil {
		t.Fatalf("resume did not restore the tenant RoleBinding: %v", err)
	}
}

// TestSuspendPlatformRevokesPriorTokens is the Tier 1 counterpart of the tenant contract:
// a suspended platform manager must not keep usable credentials for the window it holds.
func TestSuspendPlatformRevokesPriorTokens(t *testing.T) {
	ctx := context.Background()
	svc, kube, _, _, errBuf := newTestService(t)

	if err := svc.CreatePlatform(ctx, PlatformCreateOptions{Subject: "revoke-probe-bot"}); err != nil {
		t.Fatalf("CreatePlatform: %v", err)
	}
	saName := naming.PlatformServiceAccountName("revoke-probe-bot")
	before, err := kube.CoreV1().ServiceAccounts(svc.ManagersNS).Get(ctx, saName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get platform SA: %v", err)
	}
	if before.UID == "" {
		t.Fatal("test harness assigned no ServiceAccount UID, so UID rotation cannot be observed")
	}

	errBuf.Reset()
	if err := svc.SuspendPlatform(ctx, "revoke-probe-bot", ""); err != nil {
		t.Fatalf("SuspendPlatform: %v", err)
	}
	after, err := kube.CoreV1().ServiceAccounts(svc.ManagersNS).Get(ctx, saName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get suspended platform SA: %v", err)
	}

	if after.UID == before.UID {
		t.Fatalf(
			"suspend left UID %s in place, so JWTs issued before the suspend still authenticate and stay usable until they expire",
			after.UID,
		)
	}
	if got := access.ParseGeneration(after.Annotations[naming.AnnotationRevocationGeneration]); got != 1 {
		t.Fatalf("rev-gen after suspend = %d, want 1", got)
	}
	if after.Annotations[naming.AnnotationSuspended] != valueTrue {
		t.Fatalf("suspend must survive its own rotation, got suspended=%q", after.Annotations[naming.AnnotationSuspended])
	}

	// Suspension keeps its original RBAC effect.
	if _, err := kube.RbacV1().ClusterRoleBindings().Get(ctx, naming.PlatformClusterRoleBindingName(saName), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected platform ClusterRoleBinding removed on suspend, got err=%v", err)
	}

	msg := errBuf.String()
	if !strings.Contains(msg, "UID rotated") {
		t.Fatalf("suspend output does not report the revocation: %q", msg)
	}
	if strings.Contains(msg, "remain valid") {
		t.Fatalf("suspend output still tells the operator prior JWTs stay valid: %q", msg)
	}
}

// TestIssuedTokenLifetimeDefaultsToEightHours pins the second half of the F8 decision: with
// rotation only reachable through suspend/revoke/freeze, every other credential's blast radius
// is bounded by its own TTL, so the default has to be short enough that forgetting to revoke is
// survivable. `revoke` stays available for the explicit case, and the 30d ceiling is unchanged.
func TestIssuedTokenLifetimeDefaultsToEightHours(t *testing.T) {
	ctx := context.Background()
	svc, kube, _, _, _ := newTestService(t)

	var requested []int64
	kube.PrependReactor("create", "serviceaccounts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "token" {
			return false, nil, nil
		}
		ca, ok := action.(k8stesting.CreateAction)
		if !ok {
			return false, nil, nil
		}
		tr, ok := ca.GetObject().(*authnv1.TokenRequest)
		if !ok || tr.Spec.ExpirationSeconds == nil {
			return false, nil, nil
		}
		requested = append(requested, *tr.Spec.ExpirationSeconds)
		return false, nil, nil
	})

	// No --duration: both issuance paths must fall back to the default.
	if err := svc.CreatePlatform(ctx, PlatformCreateOptions{Subject: "ttl-probe", Issue: true, Stdout: true}); err != nil {
		t.Fatalf("CreatePlatform: %v", err)
	}
	if err := svc.CreateAccess(ctx, AccessCreateOptions{
		Workspace: "team-llm", Subject: "ttl-probe", Role: naming.AccessRoleView, Issue: true, Stdout: true,
	}); err != nil {
		t.Fatalf("CreateAccess: %v", err)
	}

	if DefaultTokenDuration != 8*time.Hour {
		t.Fatalf("DefaultTokenDuration = %s, want 8h", DefaultTokenDuration)
	}
	// A default above the client ceiling would not be clamped: CreateToken rejects it outright,
	// so issuance would fail rather than silently shorten the credential.
	if DefaultTokenDuration > access.DefaultMaxTokenTTL {
		t.Fatalf("DefaultTokenDuration %s exceeds the client ceiling %s, so default issuance would fail outright",
			DefaultTokenDuration, access.DefaultMaxTokenTTL)
	}

	want := int64((8 * time.Hour).Seconds())
	if len(requested) != 2 {
		t.Fatalf("expected 2 TokenRequests (platform + tenant), saw %d: %v", len(requested), requested)
	}
	for i, got := range requested {
		if got != want {
			t.Fatalf("TokenRequest #%d asked for %ds, want %ds (8h)", i+1, got, want)
		}
	}
}
