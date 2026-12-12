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
	"maps"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/scclabs/workspace/pkg/access"
	"github.com/scclabs/workspace/pkg/naming"
)

// AccessCreateOptions configures creation of a Tier 2 tenant access grant.
type AccessCreateOptions struct {
	Subject     string
	Name        string
	Workspace   string
	Namespace   string
	Kind        string
	Role        string
	Description string
	ExpiresAt   string
	TTL         time.Duration
	Issue       bool
	Duration    time.Duration
	Output      string
	Stdout      bool
}

// AccessExecOptions configures ephemeral kubeconfig execution for a Tier 2 account.
type AccessExecOptions struct {
	SubjectOrName string
	Name          string
	Workspace     string
	Namespace     string
	Duration      time.Duration
	Command       []string
}

func tenantLabels(workspace, role string) map[string]string {
	return map[string]string{
		naming.LabelManagedBy:    naming.ManagedBy,
		naming.LabelIdentityTier: naming.IdentityTierTenant,
		naming.LabelWorkspace:    workspace,
		naming.LabelAccessRole:   role,
	}
}

func (s *Service) resolveAccessTarget(ctx context.Context, workspace, namespace string) (targetNS, wsName string, wsSuspended bool, err error) {
	ws := strings.TrimSpace(workspace)
	ns := strings.TrimSpace(namespace)
	if ws != "" && ns != "" {
		return "", "", false, errors.New("specify either --workspace or --namespace, not both")
	}
	if ws == "" && ns == "" {
		return "", "", false, errors.New("either --workspace or --namespace is required")
	}
	if ws != "" {
		resolvedNS, suspended, resolveErr := s.ResolveWorkspaceNamespace(ctx, ws)
		if resolveErr != nil {
			return "", "", false, resolveErr
		}
		return resolvedNS, ws, suspended, nil
	}
	ownerWS, validateErr := s.accessClient().ValidateTargetNamespace(ctx, ns)
	if validateErr != nil {
		return "", "", false, validateErr
	}
	return ns, ownerWS, false, nil
}

func (s *Service) resolveAccessTargetAndSA(
	ctx context.Context, workspace, namespace, subjectOrName, explicitName string,
) (string, string, bool, *corev1.ServiceAccount, error) {
	targetNS, wsName, wsSuspended, err := s.resolveAccessTarget(ctx, workspace, namespace)
	if err != nil {
		return "", "", false, nil, err
	}
	sa, err := s.accessClient().ResolveServiceAccount(ctx, wsName, targetNS, subjectOrName, explicitName)
	if err != nil {
		return "", "", false, nil, err
	}
	return targetNS, wsName, wsSuspended, sa, nil
}

func tenantRoleBindingNameForSA(sa *corev1.ServiceAccount, scope string) string {
	if scope != "" && sa.Name == naming.LegacyTenantServiceAccountName(scope) {
		return naming.LegacyTenantRoleBindingName(scope)
	}
	return naming.TenantRoleBindingName(sa.Name)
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
	expiresAt, err := access.ParseExpiration(opts.ExpiresAt, opts.TTL, s.now())
	if err != nil {
		return err
	}
	if kind == access.KindServiceAccount {
		if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
			return err
		}
	}
	targetNS, wsName, wsSuspended, err := s.resolveAccessTarget(ctx, opts.Workspace, opts.Namespace)
	if err != nil {
		return err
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
				SubjectOrName: opts.Subject,
				Name:          rec.ServiceAccount,
				Workspace:     opts.Workspace,
				Namespace:     opts.Namespace,
				Duration:      opts.Duration,
				Output:        opts.Output,
				Stdout:        opts.Stdout,
			})
		}
		return nil
	}
	_, _ = fmt.Fprintf(s.errOut(), "Granted %s %q RoleBinding %s/%s (role=%s)\n",
		rec.Kind, rec.Subject, targetNS, rec.RoleBinding, rec.Role)
	return nil
}

// ListAccess prints all managed Tier 2 tenant accounts (optionally filtered by Workspace).
func (s *Service) ListAccess(ctx context.Context, workspace string) error {
	return s.ListAccessFiltered(ctx, workspace, "")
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
		if resolvedNS, _, err := s.ResolveWorkspaceNamespace(ctx, ws); err == nil {
			targetNS = resolvedNS
		}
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

// IssueAccessKubeconfig mints a scoped kubeconfig locked to the target Namespace.
func (s *Service) IssueAccessKubeconfig(ctx context.Context, opts KubeconfigOptions) error {
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	targetNS, wsName, wsSuspended, sa, err := s.resolveAccessTargetAndSA(ctx, opts.Workspace, opts.Namespace, opts.SubjectOrName, opts.Name)
	if err != nil {
		return err
	}
	if wsSuspended {
		_, _ = fmt.Fprintf(s.errOut(), "Warning: Workspace %q is currently suspended; workloads are held by ResourceQuota/Kueue\n", wsName)
	}
	duration := opts.Duration
	if duration == 0 {
		duration = DefaultTokenDuration
	}
	data, expiresAt, err := s.mintTokenAndRender(ctx, s.AccountsNS, sa.Name, targetNS, duration, true)
	if err != nil {
		return err
	}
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
	targetNS, wsName, _, err := s.resolveAccessTarget(ctx, workspace, namespace)
	if err != nil {
		return err
	}

	if kind != access.KindServiceAccount {
		rbName := naming.ExternalSubjectRoleBindingName(kind, subjectOrName)
		existing, getErr := s.Clients.Kube.RbacV1().RoleBindings(targetNS).Get(ctx, rbName, metav1.GetOptions{})
		if getErr != nil {
			return fmt.Errorf("get RoleBinding %s/%s: %w", targetNS, rbName, getErr)
		}
		var expiresAt *time.Time
		if rawExp := existing.Annotations[naming.AnnotationExpiresAt]; rawExp != "" {
			if t, parseErr := time.Parse(time.RFC3339, rawExp); parseErr == nil {
				expiresAt = &t
			}
		}
		if _, grantErr := s.accessClient().Grant(ctx, access.GrantOptions{
			Namespace: targetNS,
			Workspace: wsName,
			Kind:      kind,
			Subject:   subjectOrName,
			Role:      role,
			ExpiresAt: expiresAt,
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

	updated := sa.DeepCopy()
	if updated.Labels == nil {
		updated.Labels = map[string]string{}
	}
	updated.Labels[naming.LabelAccessRole] = role
	if sa, err = s.Clients.Kube.CoreV1().ServiceAccounts(s.AccountsNS).Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("update access-role label on %s/%s: %w", s.AccountsNS, updated.Name, err)
	}
	if sa.Annotations[naming.AnnotationSuspended] == valueTrue {
		_, _ = fmt.Fprintf(s.errOut(), "Updated role of suspended account %s/%s to %s (RoleBinding will apply on resume)\n",
			s.AccountsNS, sa.Name, role)
		return nil
	}
	scope := wsName
	if scope == "" {
		scope = targetNS
	}
	if err := s.ensureTenantRoleBinding(ctx, targetNS, wsName, scope, sa, role, clusterRole); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(s.errOut(), "Updated %s/%s role to %s (ClusterRole/%s in namespace %s)\n",
		s.AccountsNS, sa.Name, role, clusterRole, targetNS)
	return nil
}

func (s *Service) ensureTenantRoleBinding(
	ctx context.Context,
	targetNS, workspace, scope string,
	sa *corev1.ServiceAccount,
	role, clusterRole string,
) error {
	lbls := map[string]string{
		naming.LabelManagedBy:       naming.ManagedBy,
		naming.LabelIdentityTier:    naming.IdentityTierTenant,
		naming.LabelAccessNamespace: targetNS,
		naming.LabelSubjectKind:     access.KindServiceAccount,
		naming.LabelAccessRole:      role,
	}
	if workspace != "" {
		lbls[naming.LabelWorkspace] = workspace
	}
	anns := map[string]string{}
	if sub := sa.Annotations[naming.AnnotationSubject]; sub != "" {
		anns[naming.AnnotationSubject] = sub
	}
	if exp := sa.Annotations[naming.AnnotationExpiresAt]; exp != "" {
		anns[naming.AnnotationExpiresAt] = exp
	}
	rb := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:        tenantRoleBindingNameForSA(sa, scope),
			Namespace:   targetNS,
			Labels:      lbls,
			Annotations: anns,
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     kindClusterRole,
			Name:     clusterRole,
		},
		Subjects: []rbacv1.Subject{{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      sa.Name,
			Namespace: s.AccountsNS,
		}},
	}
	if err := s.ensureRoleBinding(ctx, rb); err != nil {
		return fmt.Errorf("ensure RoleBinding %s/%s: %w", targetNS, rb.Name, err)
	}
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
	targetNS, _, _, sa, err := s.resolveAccessTargetAndSA(ctx, opts.Workspace, opts.Namespace, opts.SubjectOrName, opts.Name)
	if err != nil {
		return 1, err
	}
	duration := opts.Duration
	if duration == 0 {
		duration = DefaultExecDuration
	}
	// recordAudit=false: avoid etcd SA write amplification on ephemeral exec sessions.
	data, expiresAt, err := s.mintTokenAndRender(ctx, s.AccountsNS, sa.Name, targetNS, duration, false)
	if err != nil {
		return 1, err
	}

	tmpDir, err := os.MkdirTemp("", "kubectl-ws-exec-*")
	if err != nil {
		return 1, fmt.Errorf("create temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()
	if err := os.Chmod(tmpDir, 0o700); err != nil {
		return 1, fmt.Errorf("chmod temp dir: %w", err)
	}
	kubeconfigPath := filepath.Join(tmpDir, "kubeconfig")
	if err := WriteKubeconfigFile(kubeconfigPath, data); err != nil {
		return 1, err
	}

	s.emitExecAudit(ctx, targetNS, sa, expiresAt)

	cmd := exec.CommandContext(ctx, opts.Command[0], opts.Command[1:]...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = s.out()
	cmd.Stderr = s.errOut()
	cmd.Env = replaceEnv(os.Environ(), "KUBECONFIG", kubeconfigPath)

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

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
			return exitErr.ExitCode(), nil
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

// RevokeAccess rotates the tenant ServiceAccount UID to immediately invalidate all prior JWTs.
func (s *Service) RevokeAccess(ctx context.Context, workspace, namespace, subjectOrName, explicitName string) error {
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	_, _, _, sa, err := s.resolveAccessTargetAndSA(ctx, workspace, namespace, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	created, oldUID, err := s.rotateServiceAccountUID(ctx, s.AccountsNS, sa.Name)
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

// SuspendAccess marks suspended=true on a ServiceAccount and removes its RoleBinding.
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
	targetNS, wsName, _, sa, err := s.resolveAccessTargetAndSA(ctx, workspace, namespace, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	if _, err := s.setSuspendedAnnotation(ctx, s.AccountsNS, sa.Name, true); err != nil {
		return fmt.Errorf("mark %s/%s suspended: %w", s.AccountsNS, sa.Name, err)
	}
	scope := wsName
	if scope == "" {
		scope = targetNS
	}
	rbName := tenantRoleBindingNameForSA(sa, scope)
	if err := s.Clients.Kube.RbacV1().RoleBindings(targetNS).Delete(ctx, rbName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete RoleBinding %s/%s: %w", targetNS, rbName, err)
	}
	_, _ = fmt.Fprintf(s.errOut(),
		"Suspended %s/%s (RoleBinding %s/%s removed; existing JWTs remain valid for authentication — run `kubectl ws access revoke` if tokens leaked)\n",
		s.AccountsNS, sa.Name, targetNS, rbName)
	return nil
}

// ResumeAccess removes suspended=true and recreates the RoleBinding for the account's role.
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
	targetNS, wsName, _, sa, err := s.resolveAccessTargetAndSA(ctx, workspace, namespace, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	role := sa.Labels[naming.LabelAccessRole]
	if role == "" {
		role = naming.AccessRoleRunner
	}
	clusterRole, ok := naming.AccessRoleClusterRole(role)
	if !ok {
		return fmt.Errorf("account %s/%s has unsupported role label %q", s.AccountsNS, sa.Name, role)
	}
	if sa, err = s.setSuspendedAnnotation(ctx, s.AccountsNS, sa.Name, false); err != nil {
		return fmt.Errorf("clear suspended annotation on %s/%s: %w", s.AccountsNS, sa.Name, err)
	}
	scope := wsName
	if scope == "" {
		scope = targetNS
	}
	if err := s.ensureTenantRoleBinding(ctx, targetNS, wsName, scope, sa, role, clusterRole); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(s.errOut(), "Resumed %s/%s (role=%s in namespace %s)\n", s.AccountsNS, sa.Name, role, targetNS)
	return nil
}

// DeleteAccess removes the RoleBinding (and the tenant ServiceAccount when kind==ServiceAccount).
func (s *Service) DeleteAccess(ctx context.Context, workspace, namespace, kindRaw, subjectOrName, explicitName string) error {
	kind, err := access.NormalizeKind(kindRaw)
	if err != nil {
		return err
	}
	targetNS, wsName, _, targetErr := s.resolveAccessTarget(ctx, workspace, namespace)
	if kind != access.KindServiceAccount {
		if targetErr != nil {
			return targetErr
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
		wsName = strings.TrimSpace(workspace)
	}
	if targetNS == "" {
		targetNS = strings.TrimSpace(namespace)
	}
	sa, err := s.accessClient().ResolveServiceAccount(ctx, wsName, targetNS, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	if targetErr == nil && targetNS != "" {
		scope := wsName
		if scope == "" {
			scope = targetNS
		}
		rbName := tenantRoleBindingNameForSA(sa, scope)
		if delErr := s.Clients.Kube.RbacV1().RoleBindings(targetNS).Delete(ctx, rbName, metav1.DeleteOptions{}); delErr != nil && !apierrors.IsNotFound(delErr) {
			return fmt.Errorf("delete RoleBinding %s/%s: %w", targetNS, rbName, delErr)
		}
	}
	if err := s.Clients.Kube.CoreV1().ServiceAccounts(s.AccountsNS).Delete(ctx, sa.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete ServiceAccount %s/%s: %w", s.AccountsNS, sa.Name, err)
	}
	_, _ = fmt.Fprintf(s.errOut(), "Deleted tenant access %s/%s\n", s.AccountsNS, sa.Name)
	return nil
}

// AdoptLegacyAccess labels pre-existing tenant-<ws> ServiceAccounts and RoleBindings
// created by hack/issue-kubeconfig.sh without rotating their UID (zero disruption).
func (s *Service) AdoptLegacyAccess(ctx context.Context, workspace string, dryRun bool) error {
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	list, err := s.Clients.Kube.CoreV1().ServiceAccounts(s.AccountsNS).List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}

	adopted := 0
	for i := range list.Items {
		sa := &list.Items[i]
		if !strings.HasPrefix(sa.Name, "tenant-") {
			continue
		}
		if sa.Labels[naming.LabelManagedBy] == naming.ManagedBy &&
			sa.Labels[naming.LabelIdentityTier] == naming.IdentityTierTenant {
			continue
		}
		wsName := strings.TrimPrefix(sa.Name, "tenant-")
		if workspace != "" && wsName != workspace {
			continue
		}
		targetNS, _, nsErr := s.ResolveWorkspaceNamespace(ctx, wsName)
		if nsErr != nil {
			_, _ = fmt.Fprintf(s.errOut(), "Skipping %s/%s: %v\n", s.AccountsNS, sa.Name, nsErr)
			continue
		}
		if dryRun {
			_, _ = fmt.Fprintf(s.out(), "[dry-run] adopt %s/%s -> workspace=%s namespace=%s role=runner\n",
				s.AccountsNS, sa.Name, wsName, targetNS)
			adopted++
			continue
		}

		updSA := sa.DeepCopy()
		if updSA.Labels == nil {
			updSA.Labels = map[string]string{}
		}
		maps.Copy(updSA.Labels, tenantLabels(wsName, naming.AccessRoleRunner))
		updSA.Labels[naming.LabelAccessNamespace] = targetNS
		if updSA.Annotations == nil {
			updSA.Annotations = map[string]string{}
		}
		if updSA.Annotations[naming.AnnotationSubject] == "" {
			updSA.Annotations[naming.AnnotationSubject] = sa.Name
		}
		if updSA.Annotations[naming.AnnotationRevocationGeneration] == "" {
			updSA.Annotations[naming.AnnotationRevocationGeneration] = "0"
		}
		if _, err := s.Clients.Kube.CoreV1().ServiceAccounts(s.AccountsNS).Update(ctx, updSA, metav1.UpdateOptions{}); err != nil {
			return fmt.Errorf("adopt ServiceAccount %s/%s: %w", s.AccountsNS, sa.Name, err)
		}
		if err := s.ensureTenantRoleBinding(ctx, targetNS, wsName, wsName, updSA, naming.AccessRoleRunner, naming.ClusterRoleExternalRunner); err != nil {
			return err
		}
		_, _ = fmt.Fprintf(s.out(), "Adopted %s/%s (workspace=%s, namespace=%s, role=runner)\n",
			s.AccountsNS, sa.Name, wsName, targetNS)
		adopted++
	}
	if adopted == 0 {
		_, _ = fmt.Fprintln(s.errOut(), "No legacy tenant-* ServiceAccounts found to adopt.")
	}
	return nil
}
