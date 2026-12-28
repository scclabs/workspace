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
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/scclabs/workspace/pkg/access"
	"github.com/scclabs/workspace/pkg/naming"
)

// AccessCreateOptions configures creation of a Tier 2 tenant access grant.
type AccessCreateOptions struct {
	Subject               string
	Name                  string
	Workspace             string
	Namespace             string
	Kind                  string
	Role                  string
	Description           string
	ExpiresAt             string
	TTL                   time.Duration
	Issue                 bool
	Duration              time.Duration
	Output                string
	Stdout                bool
	InsecureSkipTLSVerify bool
}

// AccessExecOptions configures ephemeral kubeconfig execution for a Tier 2 account.
type AccessExecOptions struct {
	SubjectOrName         string
	Name                  string
	Workspace             string
	Namespace             string
	Duration              time.Duration
	Command               []string
	InsecureSkipTLSVerify bool
}

func (s *Service) resolveAccessTarget(ctx context.Context, workspace, namespace string) (targetNS, wsName string, wsSuspended bool, err error) {
	targetNS, wsName, wsSuspended, _, _, err = s.resolveAccessTargetWithState(ctx, workspace, namespace)
	return targetNS, wsName, wsSuspended, err
}

func (s *Service) resolveAccessTargetWithState(
	ctx context.Context, workspace, namespace string,
) (targetNS, wsName string, wsSuspended, wsExpired, wsFrozen bool, err error) {
	ws := strings.TrimSpace(workspace)
	ns := strings.TrimSpace(namespace)
	if ws != "" && ns != "" {
		return "", "", false, false, false, errors.New("specify either --workspace or --namespace, not both")
	}
	if ws == "" && ns == "" {
		return "", "", false, false, false, errors.New("either --workspace or --namespace is required")
	}
	if ws != "" {
		resolvedNS, suspended, expired, frozen, resolveErr := s.ResolveWorkspaceState(ctx, ws)
		if resolveErr != nil {
			return "", "", false, false, false, resolveErr
		}
		return resolvedNS, ws, suspended, expired, frozen, nil
	}
	ownerWS, validateErr := s.accessClient().ValidateTargetNamespace(ctx, ns)
	if validateErr != nil {
		return "", "", false, false, false, validateErr
	}
	if ownerWS != "" && s.Clients != nil && s.Clients.Core != nil {
		wsObj, getErr := s.getWorkspace(ctx, ownerWS)
		if getErr != nil {
			return "", "", false, false, false, fmt.Errorf("get Workspace %q: %w", ownerWS, getErr)
		}
		if !wsObj.DeletionTimestamp.IsZero() {
			return "", "", false, false, false, fmt.Errorf("workspace %q is terminating", ownerWS)
		}
		now := s.now()
		wsExpired = isWorkspaceExpired(wsObj, now)
		wsSuspended = isWorkspaceEffectivelySuspended(wsObj, now)
		wsFrozen = isWorkspaceAccessFrozen(wsObj, now)
	}
	return ns, ownerWS, wsSuspended, wsExpired, wsFrozen, nil
}

func (s *Service) resolveAccessTargetAndSA(
	ctx context.Context, workspace, namespace, subjectOrName, explicitName string,
) (string, string, bool, bool, bool, *corev1.ServiceAccount, error) {
	targetNS, wsName, wsSuspended, wsExpired, wsFrozen, err := s.resolveAccessTargetWithState(ctx, workspace, namespace)
	if err != nil {
		return "", "", false, false, false, nil, err
	}
	sa, err := s.accessClient().ResolveServiceAccount(ctx, wsName, targetNS, subjectOrName, explicitName)
	if err != nil {
		return "", "", false, false, false, nil, err
	}
	return targetNS, wsName, wsSuspended, wsExpired, wsFrozen, sa, nil
}

func parseOptionalRFC3339(raw string) (*time.Time, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339, trimmed)
	if err != nil {
		return nil, fmt.Errorf("invalid %s annotation %q: %w", naming.AnnotationExpiresAt, trimmed, err)
	}
	utc := t.UTC()
	return &utc, nil
}

func (s *Service) grantOptionsFromSA(targetNS, wsName string, sa *corev1.ServiceAccount, role string) (access.GrantOptions, error) {
	subject := strings.TrimSpace(sa.Annotations[naming.AnnotationSubject])
	if subject == "" {
		subject = sa.Name
	}
	expiresAt, err := parseOptionalRFC3339(sa.Annotations[naming.AnnotationExpiresAt])
	if err != nil {
		return access.GrantOptions{}, err
	}
	return access.GrantOptions{
		Namespace:   targetNS,
		Workspace:   wsName,
		Kind:        access.KindServiceAccount,
		Subject:     subject,
		ExplicitSA:  sa.Name,
		Role:        role,
		Description: sa.Annotations[naming.AnnotationDescription],
		ExpiresAt:   expiresAt,
	}, nil
}

func (s *Service) deleteManagedTenantRoleBinding(ctx context.Context, targetNS, rbName string) error {
	rbClient := s.Clients.Kube.RbacV1().RoleBindings(targetNS)
	existing, err := rbClient.Get(ctx, rbName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get RoleBinding %s/%s: %w", targetNS, rbName, err)
	}
	if existing.Labels[naming.LabelManagedBy] != naming.ManagedBy {
		return fmt.Errorf("RoleBinding %s/%s is not managed by %s", targetNS, rbName, naming.ManagedBy)
	}
	if delErr := rbClient.Delete(ctx, rbName, metav1.DeleteOptions{}); delErr != nil && !apierrors.IsNotFound(delErr) {
		return fmt.Errorf("delete RoleBinding %s/%s: %w", targetNS, rbName, delErr)
	}
	return nil
}

// CreateAccess creates or reconciles a native Tier 2 access grant (ServiceAccount + RoleBinding
// or OIDC User/Group RoleBinding) inside the target Workspace or opted-in Namespace.
func (s *Service) CreateAccess(ctx context.Context, opts AccessCreateOptions) error {
	kind, err := access.NormalizeKind(opts.Kind)
	if err != nil {
		return err
	}
	if kind != access.KindServiceAccount && opts.Issue {
		return fmt.Errorf("--issue is only supported for ServiceAccount subjects (got --kind=%s)", kind)
	}
	if kind != access.KindServiceAccount && strings.TrimSpace(opts.Name) != "" {
		return fmt.Errorf("--name is only supported for ServiceAccount subjects (got --kind=%s)", kind)
	}
	now := s.now()
	expiresAt, err := access.ParseExpiration(opts.ExpiresAt, opts.TTL, now)
	if err != nil {
		return err
	}
	if opts.Issue {
		dur := opts.Duration
		if dur == 0 {
			dur = DefaultTokenDuration
		}
		if err := validateTokenDurationBounds(dur, access.DefaultMaxTokenTTL); err != nil {
			return err
		}
		if expiresAt != nil && expiresAt.Sub(now) < minTokenRequestDuration {
			return fmt.Errorf("remaining account TTL (%s) is below minimum TokenRequest lifetime (%s)",
				expiresAt.Sub(now).Round(time.Second), minTokenRequestDuration)
		}
	}
	if kind == access.KindServiceAccount {
		if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
			return err
		}
	}
	targetNS, wsName, wsSuspended, wsExpired, wsFrozen, err := s.resolveAccessTargetWithState(ctx, opts.Workspace, opts.Namespace)
	if err != nil {
		return err
	}
	if wsFrozen {
		return fmt.Errorf("workspace %q access is frozen by suspension/expiry; resume or extend spec.expiresAt before granting access", wsName)
	}
	if wsExpired {
		return fmt.Errorf("workspace %q is expired; extend or clear spec.expiresAt before granting new access", wsName)
	}
	if opts.Issue {
		// Refuse an undeliverable issuance before the grant (ServiceAccount + RoleBinding) exists,
		// but only after all target/workspace checks pass so rejected calls leave no stray directories.
		if err := s.preflightKubeconfigIssuance(opts.Output, opts.Stdout, opts.InsecureSkipTLSVerify); err != nil {
			return err
		}
	}
	if wsSuspended {
		_, _ = fmt.Fprintf(s.errOut(), "Warning: Workspace %q is currently suspended; workloads are held by ResourceQuota/Kueue\n", wsName)
	}

	rec, err := s.accessClient().Grant(ctx, access.GrantOptions{
		Namespace:   targetNS,
		Workspace:   wsName,
		Kind:        kind,
		Subject:     opts.Subject,
		ExplicitSA:  opts.Name,
		Role:        opts.Role,
		Description: opts.Description,
		ExpiresAt:   expiresAt,
	})
	if err != nil {
		return err
	}

	if kind == access.KindServiceAccount {
		_, _ = fmt.Fprintf(s.errOut(), "Tenant access %s/%s ready (namespace=%s, role=%s)\n",
			s.AccountsNS, rec.ServiceAccount, targetNS, rec.Role)
		if opts.Issue {
			return s.IssueAccessKubeconfig(ctx, KubeconfigOptions{
				SubjectOrName:         opts.Subject,
				Name:                  rec.ServiceAccount,
				Workspace:             opts.Workspace,
				Namespace:             opts.Namespace,
				Duration:              opts.Duration,
				Output:                opts.Output,
				Stdout:                opts.Stdout,
				InsecureSkipTLSVerify: opts.InsecureSkipTLSVerify,
			})
		}
		return nil
	}
	_, _ = fmt.Fprintf(s.errOut(), "Granted %s %q RoleBinding %s/%s (role=%s)\n",
		rec.Kind, rec.Subject, targetNS, rec.RoleBinding, rec.Role)
	return nil
}

// ListAccessFiltered prints managed Tier 2 tenant subjects filtered by Workspace or Namespace.
func (s *Service) ListAccessFiltered(ctx context.Context, workspace, namespace string) error {
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	ws := strings.TrimSpace(workspace)
	ns := strings.TrimSpace(namespace)
	if ws != "" && ns != "" {
		return errors.New("specify either --workspace or --namespace, not both")
	}
	targetNS := ns
	if ws != "" {
		resolvedNS, _, err := s.ResolveWorkspaceNamespace(ctx, ws)
		if err != nil {
			return err
		}
		targetNS = resolvedNS
	}
	records, err := s.accessClient().List(ctx, ws, targetNS)
	if err != nil {
		return err
	}

	tw := tabwriter.NewWriter(s.out(), 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAME\tKIND\tWORKSPACE\tSUBJECT\tROLE\tSTATUS\tREV-GEN\tLAST-ISSUED\tEXPIRES\tAGE")
	now := s.now()
	for _, rec := range records {
		scope := rec.Workspace
		if scope == "" && rec.Namespace != "" {
			scope = "ns:" + rec.Namespace
		}
		exp := rec.ExpiresAt
		if exp == "" {
			exp = rec.LastExpiresAt
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%d\t%s\t%s\t%s\n",
			rec.Name,
			rec.Kind,
			valueOrDash(scope),
			valueOrDash(rec.Subject),
			valueOrDash(rec.Role),
			valueOrDash(rec.Status),
			rec.RevocationGeneration,
			valueOrDash(rec.LastIssuedAt),
			valueOrDash(exp),
			formatAge(rec.CreatedAt, now),
		)
	}
	return tw.Flush()
}

// IssueAccessKubeconfig mints a scoped kubeconfig locked to the target Namespace via pkg/access.Client.CreateToken.
func (s *Service) IssueAccessKubeconfig(ctx context.Context, opts KubeconfigOptions) error {
	// Refuse an undeliverable issuance before the TokenRequest is minted, so a refusal cannot
	// leave a live token that the caller never receives.
	if err := s.preflightKubeconfigIssuance(opts.Output, opts.Stdout, opts.InsecureSkipTLSVerify); err != nil {
		return err
	}
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	targetNS, wsName, wsSuspended, wsExpired, wsFrozen, sa, err := s.resolveAccessTargetAndSA(ctx, opts.Workspace, opts.Namespace, opts.SubjectOrName, opts.Name)
	if err != nil {
		return err
	}
	if wsFrozen {
		return fmt.Errorf("workspace %q access is frozen by suspension/expiry; resume or extend spec.expiresAt before issuing credentials", wsName)
	}
	if wsExpired {
		return fmt.Errorf("workspace %q is expired; extend or clear spec.expiresAt before issuing credentials", wsName)
	}
	if wsSuspended {
		_, _ = fmt.Fprintf(s.errOut(), "Warning: Workspace %q is currently suspended; workloads are held by ResourceQuota/Kueue\n", wsName)
	}
	duration := opts.Duration
	if duration == 0 {
		duration = DefaultTokenDuration
	}
	if _, err := ValidateDuration(duration); err != nil {
		return err
	}
	token, expiresAt, err := s.accessClient().CreateToken(ctx, sa.Name, duration)
	if err != nil {
		return err
	}
	data, err := s.renderTokenKubeconfig(sa.Name, targetNS, token, opts.InsecureSkipTLSVerify)
	if err != nil {
		return err
	}
	s.recordAuditBestEffort(ctx, s.AccountsNS, sa.Name, expiresAt)
	return s.emitKubeconfig(data, opts.Output, opts.Stdout, fmt.Sprintf("%s/%s", s.AccountsNS, sa.Name), targetNS, expiresAt)
}

// SetAccessRole switches a tenant subject's role by updating its SA/RoleBinding.
func (s *Service) SetAccessRole(ctx context.Context, workspace, namespace, kindRaw, subjectOrName, explicitName, role string) error {
	kind, err := access.NormalizeKind(kindRaw)
	if err != nil {
		return err
	}
	clusterRole, ok := naming.AccessRoleClusterRole(role)
	if !ok {
		return fmt.Errorf("invalid role %q: must be one of runner, edit, admin, view", role)
	}
	targetNS, wsName, _, wsExpired, wsFrozen, err := s.resolveAccessTargetWithState(ctx, workspace, namespace)
	if err != nil {
		return err
	}
	if wsFrozen {
		return fmt.Errorf("workspace %q access is frozen by suspension/expiry; resume or extend the Workspace before changing role", wsName)
	}
	if wsExpired {
		return fmt.Errorf("workspace %q is expired; extend or clear spec.expiresAt before changing role", wsName)
	}

	if kind != access.KindServiceAccount {
		rbName := naming.ExternalSubjectRoleBindingName(kind, subjectOrName)
		existing, getErr := s.Clients.Kube.RbacV1().RoleBindings(targetNS).Get(ctx, rbName, metav1.GetOptions{})
		if getErr != nil {
			return fmt.Errorf("get RoleBinding %s/%s: %w", targetNS, rbName, getErr)
		}
		if existing.Annotations[naming.AnnotationAccessFrozen] == valueTrue {
			return fmt.Errorf("RoleBinding %s/%s is frozen by Workspace suspension/expiry; resume the Workspace before changing role", targetNS, rbName)
		}
		expiresAt, parseErr := parseOptionalRFC3339(existing.Annotations[naming.AnnotationExpiresAt])
		if parseErr != nil {
			return parseErr
		}
		if expiresAt != nil && !s.now().Before(*expiresAt) {
			return fmt.Errorf("RoleBinding %s/%s expired at %s; recreate access instead of changing role",
				targetNS, rbName, expiresAt.UTC().Format(time.RFC3339))
		}
		if _, grantErr := s.accessClient().Grant(ctx, access.GrantOptions{
			Namespace:       targetNS,
			Workspace:       wsName,
			Kind:            kind,
			Subject:         subjectOrName,
			Role:            role,
			AllowRoleChange: true,
			ExpiresAt:       expiresAt,
		}); grantErr != nil {
			return grantErr
		}
		_, _ = fmt.Fprintf(s.errOut(), "Updated %s %q role to %s (ClusterRole/%s in namespace %s)\n",
			kind, subjectOrName, role, clusterRole, targetNS)
		return nil
	}

	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	sa, err := s.accessClient().ResolveServiceAccount(ctx, wsName, targetNS, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	if saExp, parseErr := parseOptionalRFC3339(sa.Annotations[naming.AnnotationExpiresAt]); parseErr != nil {
		return parseErr
	} else if saExp != nil && !s.now().Before(*saExp) {
		return fmt.Errorf("account %s/%s expired at %s; recreate access instead of changing role",
			s.AccountsNS, sa.Name, saExp.UTC().Format(time.RFC3339))
	}
	sa, err = s.clearStaleFrozenIfSafe(
		ctx, wsName, targetNS, sa, role, sa.Annotations[naming.AnnotationSuspended] != valueTrue, "changing role",
	)
	if err != nil {
		return err
	}
	if sa.Annotations[naming.AnnotationSuspended] == valueTrue {
		updated := sa.DeepCopy()
		if updated.Labels == nil {
			updated.Labels = map[string]string{}
		}
		updated.Labels[naming.LabelAccessRole] = role
		if sa, err = s.Clients.Kube.CoreV1().ServiceAccounts(s.AccountsNS).Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
			return fmt.Errorf("update access-role label on %s/%s: %w", s.AccountsNS, updated.Name, err)
		}
		_, _ = fmt.Fprintf(s.errOut(), "Updated role of suspended account %s/%s to %s (RoleBinding will apply on resume)\n",
			s.AccountsNS, sa.Name, role)
		return nil
	}
	// SEC-19 & CON-06: Validate RoleBinding update via Grant(AllowRoleChange=true) before
	// leaving the SA label mutated so failures never tear SA and RoleBinding apart.
	grantOpts, err := s.grantOptionsFromSA(targetNS, wsName, sa, role)
	if err != nil {
		return err
	}
	grantOpts.AllowRoleChange = true
	if _, err := s.accessClient().Grant(ctx, grantOpts); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(s.errOut(), "Updated %s/%s role to %s (ClusterRole/%s in namespace %s)\n",
		s.AccountsNS, sa.Name, role, clusterRole, targetNS)
	return nil
}

// ExecAccess runs a subprocess using an ephemeral 0700/0600 kubeconfig that is deleted
// on process exit or signal without mutating SA audit annotations.
func (s *Service) ExecAccess(ctx context.Context, opts AccessExecOptions) (int, error) {
	if len(opts.Command) == 0 {
		return 1, errors.New("command after -- is required")
	}
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return 1, err
	}
	targetNS, wsName, wsSuspended, wsExpired, wsFrozen, sa, err := s.resolveAccessTargetAndSA(ctx, opts.Workspace, opts.Namespace, opts.SubjectOrName, opts.Name)
	if err != nil {
		return 1, err
	}
	if wsFrozen {
		return 1, fmt.Errorf("workspace %q access is frozen by suspension/expiry; resume or extend spec.expiresAt before executing commands", wsName)
	}
	if wsExpired {
		return 1, fmt.Errorf("workspace %q is expired; extend or clear spec.expiresAt before executing commands", wsName)
	}
	if wsSuspended {
		_, _ = fmt.Fprintf(s.errOut(), "Warning: Workspace %q is currently suspended; workloads are held by ResourceQuota/Kueue\n", wsName)
	}
	duration := opts.Duration
	if duration == 0 {
		duration = DefaultExecDuration
	}
	if _, err := ValidateDuration(duration); err != nil {
		return 1, err
	}
	if duration > MaxExecDuration {
		return 1, fmt.Errorf("ephemeral exec duration %s exceeds maximum allowed %s", duration, MaxExecDuration)
	}
	// Delegate token issuance to pkg/access.Client.CreateToken so expired/suspended/frozen
	// and TTL-clamping guardrails are enforced identically to kubeconfig issuance.
	// Check the source kubeconfig's TLS posture first: exec has no --output/--stdout, so this
	// refusal is the only pre-mint gate that keeps a refused exec from leaving a live token.
	if err := s.preflightIssuanceTLS(opts.InsecureSkipTLSVerify); err != nil {
		return 1, err
	}
	token, expiresAt, err := s.accessClient().CreateToken(ctx, sa.Name, duration)
	if err != nil {
		return 1, err
	}
	data, err := s.renderTokenKubeconfig(sa.Name, targetNS, token, opts.InsecureSkipTLSVerify)
	if err != nil {
		return 1, err
	}

	// Emit audit before creating the temp kubeconfig and register signal handling
	// before writing to disk so SIGINT/SIGTERM never leaves live credentials in /tmp.
	s.emitExecAudit(ctx, targetNS, sa, expiresAt)

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	tmpDir, err := os.MkdirTemp("", "kubectl-ws-exec-*")
	if err != nil {
		return 1, fmt.Errorf("create temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()
	if err := os.Chmod(tmpDir, 0o700); err != nil {
		return 1, fmt.Errorf("chmod temp dir: %w", err)
	}
	kubeconfigPath := filepath.Join(tmpDir, "kubeconfig")
	if err := access.WriteKubeconfigFile(kubeconfigPath, data); err != nil {
		return 1, err
	}

	cmd := exec.CommandContext(ctx, opts.Command[0], opts.Command[1:]...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = s.out()
	cmd.Stderr = s.errOut()
	cmd.Env = replaceEnv(os.Environ(), "KUBECONFIG", kubeconfigPath)
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return cmd.Process.Signal(syscall.SIGTERM)
	}
	cmd.WaitDelay = 5 * time.Second

	if err := cmd.Start(); err != nil {
		return 1, fmt.Errorf("start command %q: %w", opts.Command[0], err)
	}
	done := make(chan struct{})
	go func() {
		for {
			select {
			case sig := <-sigCh:
				if cmd.Process != nil {
					_ = cmd.Process.Signal(sig)
				}
			case <-done:
				return
			}
		}
	}()
	waitErr := cmd.Wait()
	close(done)

	if waitErr != nil {
		if exitErr, ok := errors.AsType[*exec.ExitError](waitErr); ok {
			code := exitErr.ExitCode()
			if code < 0 {
				if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
					return 128 + int(ws.Signal()), nil
				}
				return 1, nil
			}
			return code, nil
		}
		return 1, waitErr
	}
	return 0, nil
}

func (s *Service) emitExecAudit(ctx context.Context, targetNS string, sa *corev1.ServiceAccount, expiresAt time.Time) {
	caller := s.resolveCallerIdentity(ctx)
	expStr := ""
	if !expiresAt.IsZero() {
		expStr = expiresAt.UTC().Format(time.RFC3339)
	}
	_, _ = fmt.Fprintf(s.errOut(), "Exec session started account=%s/%s namespace=%s caller=%s expiresAt=%s\n",
		sa.Namespace, sa.Name, targetNS, valueOrDash(caller), valueOrDash(expStr))
	now := metav1.NewTime(s.now().UTC())
	ev := &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: "workspace-access-exec-",
			Namespace:    targetNS,
		},
		InvolvedObject: corev1.ObjectReference{
			Kind:       "ServiceAccount",
			Namespace:  sa.Namespace,
			Name:       sa.Name,
			UID:        sa.UID,
			APIVersion: "v1",
		},
		Reason:         "AccessExecIssued",
		Message:        fmt.Sprintf("Ephemeral exec token issued for %s/%s by %s (expires %s)", sa.Namespace, sa.Name, valueOrDash(caller), valueOrDash(expStr)),
		Type:           corev1.EventTypeNormal,
		FirstTimestamp: now,
		LastTimestamp:  now,
		Count:          1,
		Source:         corev1.EventSource{Component: "kubectl-ws"},
	}
	_, _ = s.Clients.Kube.CoreV1().Events(targetNS).Create(ctx, ev, metav1.CreateOptions{})
}

func replaceEnv(env []string, key, val string) []string {
	prefix := key + "="
	out := make([]string, 0, len(env)+1)
	replaced := false
	for _, entry := range env {
		if strings.HasPrefix(entry, prefix) {
			out = append(out, prefix+val)
			replaced = true
			continue
		}
		out = append(out, entry)
	}
	if !replaced {
		out = append(out, prefix+val)
	}
	return out
}

func (s *Service) clearStaleAccessFrozen(ctx context.Context, sa *corev1.ServiceAccount) (*corev1.ServiceAccount, error) {
	if sa.Annotations[naming.AnnotationAccessFrozen] != valueTrue {
		return sa, nil
	}
	updated := sa.DeepCopy()
	delete(updated.Annotations, naming.AnnotationAccessFrozen)
	out, err := s.Clients.Kube.CoreV1().ServiceAccounts(s.AccountsNS).Update(ctx, updated, metav1.UpdateOptions{})
	if err != nil {
		return nil, fmt.Errorf("clear stale %s annotation on %s/%s: %w", naming.AnnotationAccessFrozen, s.AccountsNS, sa.Name, err)
	}
	return out, nil
}

func (s *Service) markTenantSASuspended(ctx context.Context, saName string) (*corev1.ServiceAccount, error) {
	cur, err := s.Clients.Kube.CoreV1().ServiceAccounts(s.AccountsNS).Get(ctx, saName, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	updated := cur.DeepCopy()
	if updated.Annotations == nil {
		updated.Annotations = map[string]string{}
	}
	updated.Annotations[naming.AnnotationSuspended] = valueTrue
	delete(updated.Annotations, naming.AnnotationAccessFrozen)
	return s.Clients.Kube.CoreV1().ServiceAccounts(s.AccountsNS).Update(ctx, updated, metav1.UpdateOptions{})
}

// RevokeAccess rotates the tenant ServiceAccount UID via pkg/access.Client.Revoke to immediately invalidate all prior JWTs.
func (s *Service) RevokeAccess(ctx context.Context, workspace, namespace, subjectOrName, explicitName string) error {
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	ws := strings.TrimSpace(workspace)
	ns := strings.TrimSpace(namespace)
	if ws != "" && ns != "" {
		return errors.New("specify either --workspace or --namespace, not both")
	}
	if ws == "" && ns == "" {
		return errors.New("either --workspace or --namespace is required")
	}
	targetNS, wsName, _, _, _, err := s.resolveAccessTargetWithState(ctx, ws, ns)
	if err != nil {
		wsName = ws
		targetNS = ns
	}
	sa, err := s.accessClient().ResolveServiceAccount(ctx, wsName, targetNS, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	created, oldUID, err := s.accessClient().Revoke(ctx, sa.Name)
	if err != nil {
		return err
	}
	msg := fmt.Sprintf("Revoked all prior tokens for %s/%s (UID rotated %s -> %s, rev-gen=%s)",
		s.AccountsNS, sa.Name, oldUID, created.UID, created.Annotations[naming.AnnotationRevocationGeneration])
	if created.Annotations[naming.AnnotationSuspended] == valueTrue {
		msg += "; account remains suspended"
	}
	_, _ = fmt.Fprintln(s.errOut(), msg)
	return nil
}

// SuspendAccess marks suspended=true on a ServiceAccount, removes its RoleBinding, and rotates
// the ServiceAccount UID so tokens issued before the suspend stop authenticating.
func (s *Service) SuspendAccess(ctx context.Context, workspace, namespace, kindRaw, subjectOrName, explicitName string) error {
	kind, err := access.NormalizeKind(kindRaw)
	if err != nil {
		return err
	}
	if kind != access.KindServiceAccount {
		return fmt.Errorf("suspend is only supported for ServiceAccount subjects (for %s, run `kubectl ws access delete --kind %s`)", kind, kind)
	}
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	targetNS, _, _, _, _, sa, err := s.resolveAccessTargetAndSA(ctx, workspace, namespace, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	if _, err := s.markTenantSASuspended(ctx, sa.Name); err != nil {
		return fmt.Errorf("mark %s/%s suspended: %w", s.AccountsNS, sa.Name, err)
	}
	rbName := naming.TenantRoleBindingName(sa.Name)
	if err := s.deleteManagedTenantRoleBinding(ctx, targetNS, rbName); err != nil {
		return err
	}
	// Rotating last keeps the existing order intact — the suspended annotation must be in place
	// before anything else changes, so the controller cannot re-grant while we work, and
	// pkg/access carries that annotation across the rotation.
	created, oldUID, err := s.rotateServiceAccountUID(ctx, s.AccountsNS, sa.Name)
	if err != nil {
		return fmt.Errorf(
			"suspended %s/%s and removed RoleBinding %s/%s, but rotating the ServiceAccount UID failed, so tokens issued before this command may still authenticate; retry the revocation with `kubectl ws access revoke %s -n %s`: %w",
			s.AccountsNS, sa.Name, targetNS, rbName, sa.Name, targetNS, err)
	}
	_, _ = fmt.Fprintf(s.errOut(),
		"Suspended %s/%s (RoleBinding %s/%s removed; UID rotated %s -> %s, rev-gen=%s, so every token issued before this command is now rejected)\n",
		s.AccountsNS, sa.Name, targetNS, rbName, oldUID, created.UID, created.Annotations[naming.AnnotationRevocationGeneration])
	return nil
}

// ResumeAccess removes suspended=true and recreates the RoleBinding for the account's role via pkg/access.Client.Grant.
func (s *Service) ResumeAccess(ctx context.Context, workspace, namespace, kindRaw, subjectOrName, explicitName string) error {
	kind, err := access.NormalizeKind(kindRaw)
	if err != nil {
		return err
	}
	if kind != access.KindServiceAccount {
		return fmt.Errorf("resume is only supported for ServiceAccount subjects (for %s, run `kubectl ws access create --kind %s`)", kind, kind)
	}
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	targetNS, wsName, _, wsExpired, wsFrozen, err := s.resolveAccessTargetWithState(ctx, workspace, namespace)
	if err != nil {
		return err
	}
	if wsFrozen {
		return fmt.Errorf("workspace %q access is frozen by suspension/expiry; resume or extend the Workspace before resuming accounts", wsName)
	}
	if wsExpired {
		return fmt.Errorf("workspace %q is expired; extend or clear spec.expiresAt before resuming accounts", wsName)
	}
	sa, err := s.accessClient().ResolveServiceAccount(ctx, wsName, targetNS, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	role := sa.Labels[naming.LabelAccessRole]
	if role == "" {
		role = naming.AccessRoleRunner
	}
	if _, ok := naming.AccessRoleClusterRole(role); !ok {
		return fmt.Errorf("account %s/%s has unsupported role label %q", s.AccountsNS, sa.Name, role)
	}
	grantOpts, err := s.grantOptionsFromSA(targetNS, wsName, sa, role)
	if err != nil {
		return err
	}
	if grantOpts.ExpiresAt != nil && !s.now().Before(*grantOpts.ExpiresAt) {
		return fmt.Errorf("account %s/%s expired at %s and cannot be resumed; recreate access instead",
			s.AccountsNS, sa.Name, grantOpts.ExpiresAt.UTC().Format(time.RFC3339))
	}
	if sa.Annotations[naming.AnnotationAccessFrozen] == valueTrue {
		if wsName != "" && (s.Clients == nil || s.Clients.Core == nil) {
			return fmt.Errorf("account %s/%s is frozen by Workspace suspension/expiry; resume the Workspace first", s.AccountsNS, sa.Name)
		}
		if err := s.ensureRoleBindingNotFrozen(ctx, targetNS, sa.Name); err != nil {
			return err
		}
		sa, err = s.clearStaleAccessFrozen(ctx, sa)
		if err != nil {
			return err
		}
	}
	// SEC-19: Restore RoleBinding via Grant first (which validates target NS and frozen state),
	// then clear the suspended annotation on the ServiceAccount only once Grant succeeds.
	grantOpts.AllowSuspendedResume = true
	if _, err := s.accessClient().Grant(ctx, grantOpts); err != nil {
		return err
	}
	if sa, err = s.setSuspendedAnnotation(ctx, s.AccountsNS, sa.Name, false); err != nil {
		return fmt.Errorf("clear suspended annotation on %s/%s: %w", s.AccountsNS, sa.Name, err)
	}
	_, _ = fmt.Fprintf(s.errOut(),
		"Resumed %s/%s (role=%s in namespace %s; tokens revoked when it was suspended stay invalid — issue fresh credentials with `kubectl ws access kubeconfig %s -n %s -o %s.kubeconfig`)\n",
		s.AccountsNS, sa.Name, role, targetNS, sa.Name, targetNS, sa.Name)
	return nil
}

func (s *Service) clearStaleFrozenIfSafe(
	ctx context.Context,
	wsName, targetNS string,
	sa *corev1.ServiceAccount,
	role string,
	validateGrant bool,
	action string,
) (*corev1.ServiceAccount, error) {
	if sa.Annotations[naming.AnnotationAccessFrozen] != valueTrue {
		return sa, nil
	}
	if wsName != "" && (s.Clients == nil || s.Clients.Core == nil) {
		return nil, fmt.Errorf(
			"account %s/%s is frozen by Workspace suspension/expiry; resume the Workspace before %s",
			s.AccountsNS, sa.Name, action,
		)
	}
	if err := s.ensureRoleBindingNotFrozen(ctx, targetNS, sa.Name); err != nil {
		return nil, err
	}
	if validateGrant {
		if _, err := s.grantOptionsFromSA(targetNS, wsName, sa, role); err != nil {
			return nil, err
		}
	}
	return s.clearStaleAccessFrozen(ctx, sa)
}

func (s *Service) ensureRoleBindingNotFrozen(ctx context.Context, targetNS, saName string) error {
	rbName := naming.TenantRoleBindingName(saName)
	rb, err := s.Clients.Kube.RbacV1().RoleBindings(targetNS).Get(ctx, rbName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get RoleBinding %s/%s: %w", targetNS, rbName, err)
	}
	if rb.Annotations[naming.AnnotationAccessFrozen] == valueTrue {
		return fmt.Errorf("RoleBinding %s/%s is still frozen by Workspace suspension/expiry; wait for controller unfreeze before modifying access", targetNS, rbName)
	}
	return nil
}

// DeleteAccess removes the RoleBinding (and the tenant ServiceAccount when kind==ServiceAccount).
func (s *Service) DeleteAccess(ctx context.Context, workspace, namespace, kindRaw, subjectOrName, explicitName string) error {
	kind, err := access.NormalizeKind(kindRaw)
	if err != nil {
		return err
	}
	ws := strings.TrimSpace(workspace)
	ns := strings.TrimSpace(namespace)
	if ws != "" && ns != "" {
		return errors.New("specify either --workspace or --namespace, not both")
	}
	if ws == "" && ns == "" {
		return errors.New("either --workspace or --namespace is required")
	}
	targetNS, wsName, _, targetErr := s.resolveAccessTarget(ctx, ws, ns)
	if kind != access.KindServiceAccount {
		if targetErr != nil {
			if ns != "" {
				targetNS = ns
			} else if wsObj, getErr := s.getWorkspace(ctx, ws); getErr == nil && strings.TrimSpace(wsObj.Status.Namespace) != "" {
				candNS := strings.TrimSpace(wsObj.Status.Namespace)
				if nsObj, nsErr := s.Clients.Kube.CoreV1().Namespaces().Get(ctx, candNS, metav1.GetOptions{}); nsErr == nil &&
					nsObj.Labels[naming.LabelWorkspace] == wsObj.Name {
					targetNS = candNS
				} else {
					return targetErr
				}
			} else {
				return targetErr
			}
		}
		if err := s.accessClient().DeleteExternalSubject(ctx, targetNS, kind, subjectOrName); err != nil {
			return fmt.Errorf("delete %s RoleBinding in %s: %w", kind, targetNS, err)
		}
		_, _ = fmt.Fprintf(s.errOut(), "Deleted %s access %q from namespace %s\n", kind, subjectOrName, targetNS)
		return nil
	}

	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	if wsName == "" {
		wsName = ws
	}
	if targetNS == "" {
		targetNS = ns
	}
	sa, err := s.accessClient().ResolveServiceAccount(ctx, wsName, targetNS, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	rbNS := targetNS
	if targetErr != nil || rbNS == "" {
		if cand := strings.TrimSpace(sa.Labels[naming.LabelAccessNamespace]); cand != "" &&
			!naming.IsReservedNamespace(cand, s.platformNS(), s.AccountsNS, s.ManagersNS) {
			rbNS = cand
		}
	}
	delOpts := metav1.DeleteOptions{}
	if sa.UID != "" {
		uid := sa.UID
		delOpts.Preconditions = &metav1.Preconditions{UID: &uid}
	}
	if err := s.Clients.Kube.CoreV1().ServiceAccounts(s.AccountsNS).Delete(ctx, sa.Name, delOpts); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete ServiceAccount %s/%s: %w", s.AccountsNS, sa.Name, err)
	}
	if rbNS != "" {
		rbName := naming.TenantRoleBindingName(sa.Name)
		if delErr := s.deleteManagedTenantRoleBinding(ctx, rbNS, rbName); delErr != nil {
			return delErr
		}
	}
	_, _ = fmt.Fprintf(s.errOut(), "Deleted tenant access %s/%s\n", s.AccountsNS, sa.Name)
	return nil
}
