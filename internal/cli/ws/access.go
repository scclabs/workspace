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
	"slices"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

// AccessCreateOptions configures creation of a Tier 2 per-Workspace or NamespaceAccess tenant account.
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

func (s *Service) resolveTenantSA(ctx context.Context, workspace, subjectOrName, explicitName string) (*corev1.ServiceAccount, error) {
	saClient := s.Clients.Kube.CoreV1().ServiceAccounts(s.AccountsNS)
	if explicitName != "" {
		if err := validateDNSLabel(explicitName); err != nil {
			return nil, err
		}
		sa, err := saClient.Get(ctx, explicitName, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		if err := verifyTenantSAWorkspace(sa, workspace); err != nil {
			return nil, err
		}
		return sa, nil
	}

	canonical := naming.TenantServiceAccountName(workspace, subjectOrName)
	if canonical != "" {
		if sa, err := saClient.Get(ctx, canonical, metav1.GetOptions{}); err == nil {
			if err := verifyTenantSAWorkspace(sa, workspace); err != nil {
				return nil, err
			}
			return sa, nil
		}
	}
	if dnsLabelRe.MatchString(subjectOrName) && len(subjectOrName) <= 63 {
		if sa, err := saClient.Get(ctx, subjectOrName, metav1.GetOptions{}); err == nil {
			if err := verifyTenantSAWorkspace(sa, workspace); err != nil {
				return nil, err
			}
			return sa, nil
		}
	}
	if canonical == "" {
		return nil, fmt.Errorf("invalid tenant account name %q", subjectOrName)
	}
	return nil, fmt.Errorf("tenant ServiceAccount %s/%s (or %q) not found for Workspace %q", s.AccountsNS, canonical, subjectOrName, workspace)
}

func verifyTenantSAWorkspace(sa *corev1.ServiceAccount, workspace string) error {
	if sa.Labels[naming.LabelWorkspace] != workspace {
		return fmt.Errorf("ServiceAccount %s/%s belongs to Workspace %q, not %q",
			sa.Namespace, sa.Name, sa.Labels[naming.LabelWorkspace], workspace)
	}
	return nil
}

func (s *Service) resolveNamespaceAccessTarget(ctx context.Context, ns string) (string, error) {
	ns = strings.TrimSpace(ns)
	if ns == "" {
		return "", errors.New("namespace is required")
	}
	if naming.IsReservedNamespace(ns, s.PlatformNS, s.AccountsNS, s.ManagersNS) {
		return "", fmt.Errorf("namespace %q is reserved by the platform", ns)
	}
	nsObj, err := s.Clients.Kube.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("verify namespace %q: %w", ns, err)
	}
	if !nsObj.DeletionTimestamp.IsZero() {
		return "", fmt.Errorf("namespace %q is terminating", ns)
	}
	return ns, nil
}

func (s *Service) resolveNamespaceAccessSA(ctx context.Context, ns, subjectOrName, explicitName string) (*corev1.ServiceAccount, error) {
	saClient := s.Clients.Kube.CoreV1().ServiceAccounts(s.AccountsNS)
	checkOwner := func(sa *corev1.ServiceAccount) error {
		if sa.Labels[naming.LabelOwnerKind] != naming.OwnerKindNamespaceAccess ||
			sa.Labels[naming.LabelAccessNamespace] != ns {
			return fmt.Errorf("ServiceAccount %s/%s does not belong to NamespaceAccess %q", sa.Namespace, sa.Name, ns)
		}
		return nil
	}
	if explicitName != "" {
		if err := validateDNSLabel(explicitName); err != nil {
			return nil, err
		}
		sa, err := saClient.Get(ctx, explicitName, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		if err := checkOwner(sa); err != nil {
			return nil, err
		}
		return sa, nil
	}
	canonical := naming.NamespaceAccountName(ns, subjectOrName)
	if canonical != "" {
		if sa, err := saClient.Get(ctx, canonical, metav1.GetOptions{}); err == nil {
			if err := checkOwner(sa); err != nil {
				return nil, err
			}
			return sa, nil
		}
	}
	if dnsLabelRe.MatchString(subjectOrName) && len(subjectOrName) <= 63 {
		if sa, err := saClient.Get(ctx, subjectOrName, metav1.GetOptions{}); err == nil {
			if err := checkOwner(sa); err != nil {
				return nil, err
			}
			return sa, nil
		}
	}
	return nil, fmt.Errorf("NamespaceAccess ServiceAccount %s/%s (or %q) not found for namespace %q", s.AccountsNS, canonical, subjectOrName, ns)
}

func (s *Service) resolveAccessTargetAndSA(
	ctx context.Context, workspace, namespace, subjectOrName, explicitName string,
) (string, bool, *corev1.ServiceAccount, error) {
	ws := strings.TrimSpace(workspace)
	ns := strings.TrimSpace(namespace)
	if ws != "" && ns != "" {
		return "", false, nil, errors.New("specify either --workspace or --namespace, not both")
	}
	if ws == "" && ns == "" {
		return "", false, nil, errors.New("either --workspace or --namespace is required")
	}
	if ns != "" {
		targetNS, err := s.resolveNamespaceAccessTarget(ctx, ns)
		if err != nil {
			return "", false, nil, err
		}
		sa, err := s.resolveNamespaceAccessSA(ctx, targetNS, subjectOrName, explicitName)
		if err != nil {
			return "", false, nil, err
		}
		return targetNS, false, sa, nil
	}
	targetNS, wsSuspended, err := s.ResolveWorkspaceNamespace(ctx, ws)
	if err != nil {
		return "", false, nil, err
	}
	sa, err := s.resolveTenantSA(ctx, ws, subjectOrName, explicitName)
	if err != nil {
		return "", false, nil, err
	}
	return targetNS, wsSuspended, sa, nil
}

func tenantRoleBindingNameForSA(sa *corev1.ServiceAccount, workspace string) string {
	if sa.Name == naming.LegacyTenantServiceAccountName(workspace) {
		return naming.LegacyTenantRoleBindingName(workspace)
	}
	return naming.TenantRoleBindingName(sa.Name)
}

// CreateAccess creates or reconciles a Tier 2 ServiceAccount in AccountsNS and its
// scoped RoleBinding inside the Workspace's managed Namespace, or upserts a declarative
// subject into NamespaceAccess/<namespace> when opts.Namespace is set.
func (s *Service) CreateAccess(ctx context.Context, opts AccessCreateOptions) error {
	ws := strings.TrimSpace(opts.Workspace)
	ns := strings.TrimSpace(opts.Namespace)
	if ws != "" && ns != "" {
		return errors.New("specify either --workspace or --namespace, not both")
	}
	if ws == "" && ns == "" {
		return errors.New("either --workspace or --namespace is required")
	}
	if ns != "" {
		opts.Namespace = ns
		return s.createNamespaceAccess(ctx, opts)
	}
	opts.Workspace = ws
	if k := strings.TrimSpace(opts.Kind); k != "" && k != v1.AccessSubjectKindServiceAccount {
		return fmt.Errorf("--kind %q is only supported with --namespace (declarative NamespaceAccess)", k)
	}
	if strings.TrimSpace(opts.ExpiresAt) != "" || opts.TTL != 0 {
		return errors.New("--expires-at and --ttl are only supported with --namespace (declarative NamespaceAccess)")
	}
	return s.createWorkspaceAccess(ctx, opts)
}

func (s *Service) createWorkspaceAccess(ctx context.Context, opts AccessCreateOptions) error {
	if strings.TrimSpace(opts.Subject) == "" {
		return errors.New("tenant account subject is required")
	}
	role := strings.TrimSpace(opts.Role)
	if role == "" {
		role = naming.AccessRoleRunner
	}
	clusterRole, ok := naming.AccessRoleClusterRole(role)
	if !ok {
		return fmt.Errorf("invalid role %q: must be one of runner, admin, view", role)
	}
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	targetNS, wsSuspended, err := s.ResolveWorkspaceNamespace(ctx, opts.Workspace)
	if err != nil {
		return err
	}
	if wsSuspended {
		_, _ = fmt.Fprintf(s.errOut(), "Warning: Workspace %q is currently suspended; workloads are held by ResourceQuota/Kueue\n", opts.Workspace)
	}

	saName := opts.Name
	if saName == "" {
		saName = naming.TenantServiceAccountName(opts.Workspace, opts.Subject)
	}
	if err := validateDNSLabel(saName); err != nil {
		return err
	}

	saClient := s.Clients.Kube.CoreV1().ServiceAccounts(s.AccountsNS)
	existing, err := saClient.Get(ctx, saName, metav1.GetOptions{})
	var sa *corev1.ServiceAccount
	switch {
	case err == nil:
		if colErr := checkNameCollision(existing, opts.Subject); colErr != nil {
			return colErr
		}
		if wsErr := verifyTenantSAWorkspace(existing, opts.Workspace); wsErr != nil {
			return wsErr
		}
		if existingRole := existing.Labels[naming.LabelAccessRole]; existingRole != "" && existingRole != role {
			return fmt.Errorf("account %s/%s already exists with role %q (requested %q); use `kubectl ws access set-role` to change role",
				s.AccountsNS, saName, existingRole, role)
		}
		sa = existing
		if opts.Description != "" && existing.Annotations[naming.AnnotationDescription] != opts.Description {
			updated := existing.DeepCopy()
			if updated.Annotations == nil {
				updated.Annotations = map[string]string{}
			}
			updated.Annotations[naming.AnnotationDescription] = opts.Description
			if sa, err = saClient.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
				return err
			}
		}
	case apierrors.IsNotFound(err):
		automount := false
		anns := map[string]string{
			naming.AnnotationSubject:              opts.Subject,
			naming.AnnotationRevocationGeneration: "0",
		}
		if opts.Description != "" {
			anns[naming.AnnotationDescription] = opts.Description
		}
		desired := &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:        saName,
				Namespace:   s.AccountsNS,
				Labels:      tenantLabels(opts.Workspace, role),
				Annotations: anns,
			},
			AutomountServiceAccountToken: &automount,
		}
		if sa, err = saClient.Create(ctx, desired, metav1.CreateOptions{}); err != nil {
			return fmt.Errorf("create tenant ServiceAccount %s/%s: %w", s.AccountsNS, saName, err)
		}
	default:
		return err
	}

	if err := s.ensureTenantRoleBinding(ctx, targetNS, opts.Workspace, sa, role, clusterRole); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(s.errOut(), "Tenant access %s/%s ready (workspace=%s, namespace=%s, role=%s)\n",
		s.AccountsNS, saName, opts.Workspace, targetNS, role)

	if opts.Issue {
		return s.IssueAccessKubeconfig(ctx, KubeconfigOptions{
			SubjectOrName: opts.Subject,
			Name:          saName,
			Workspace:     opts.Workspace,
			Duration:      opts.Duration,
			Output:        opts.Output,
			Stdout:        opts.Stdout,
		})
	}
	return nil
}

func (s *Service) ensureTenantRoleBinding(
	ctx context.Context,
	targetNS, workspace string,
	sa *corev1.ServiceAccount,
	role, clusterRole string,
) error {
	// Every tenant RoleBinding MUST carry app.kubernetes.io/managed-by=workspace and
	// workspace.scclabs.dev/name=<ws> so controller cache filters and finalizers observe it.
	rb := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      tenantRoleBindingNameForSA(sa, workspace),
			Namespace: targetNS,
			Labels:    tenantLabels(workspace, role),
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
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

// ListAccess prints all managed Tier 2 tenant accounts (optionally filtered by Workspace).
func (s *Service) ListAccess(ctx context.Context, workspace string) error {
	return s.ListAccessFiltered(ctx, workspace, "")
}

// ListAccessFiltered prints managed Tier 2 tenant accounts filtered by Workspace or NamespaceAccess namespace.
func (s *Service) ListAccessFiltered(ctx context.Context, workspace, namespace string) error {
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	ws := strings.TrimSpace(workspace)
	ns := strings.TrimSpace(namespace)
	if ws != "" && ns != "" {
		return errors.New("specify either --workspace or --namespace, not both")
	}
	sel := fmt.Sprintf("%s=%s,%s=%s",
		naming.LabelManagedBy, naming.ManagedBy,
		naming.LabelIdentityTier, naming.IdentityTierTenant)
	if ws != "" {
		sel += fmt.Sprintf(",%s=%s", naming.LabelWorkspace, ws)
	}
	if ns != "" {
		sel += fmt.Sprintf(",%s=%s", naming.LabelAccessNamespace, ns)
	}
	list, err := s.Clients.Kube.CoreV1().ServiceAccounts(s.AccountsNS).List(ctx, metav1.ListOptions{
		LabelSelector: sel,
	})
	if err != nil {
		return err
	}
	scopeOf := func(sa *corev1.ServiceAccount) string {
		if w := sa.Labels[naming.LabelWorkspace]; w != "" {
			return w
		}
		if n := sa.Labels[naming.LabelAccessNamespace]; n != "" {
			return "ns:" + n
		}
		return ""
	}
	slices.SortFunc(list.Items, func(a, b corev1.ServiceAccount) int {
		if c := strings.Compare(scopeOf(&a), scopeOf(&b)); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	tw := tabwriter.NewWriter(s.out(), 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAME\tWORKSPACE\tSUBJECT\tROLE\tSTATUS\tREV-GEN\tLAST-ISSUED\tEXPIRES\tAGE")
	now := s.now()
	for i := range list.Items {
		sa := &list.Items[i]
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%d\t%s\t%s\t%s\n",
			sa.Name,
			valueOrDash(scopeOf(sa)),
			valueOrDash(sa.Annotations[naming.AnnotationSubject]),
			valueOrDash(sa.Labels[naming.LabelAccessRole]),
			accountStatus(sa),
			parseGeneration(sa.Annotations[naming.AnnotationRevocationGeneration]),
			valueOrDash(sa.Annotations[naming.AnnotationLastIssuedAt]),
			valueOrDash(sa.Annotations[naming.AnnotationLastExpiresAt]),
			formatAge(sa.CreationTimestamp.Time, now),
		)
	}
	if ns != "" {
		s.appendNamespaceAccessExternalSubjects(ctx, tw, ns, now)
	}
	return tw.Flush()
}

// IssueAccessKubeconfig mints a scoped kubeconfig locked to the Workspace or NamespaceAccess target Namespace.
func (s *Service) IssueAccessKubeconfig(ctx context.Context, opts KubeconfigOptions) error {
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	targetNS, wsSuspended, sa, err := s.resolveAccessTargetAndSA(ctx, opts.Workspace, opts.Namespace, opts.SubjectOrName, opts.Name)
	if err != nil {
		return err
	}
	if wsSuspended {
		_, _ = fmt.Fprintf(s.errOut(), "Warning: Workspace %q is currently suspended; workloads are held by ResourceQuota/Kueue\n", opts.Workspace)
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

// SetAccessRole switches a tenant account's role by deleting and recreating its RoleBinding
// (since Kubernetes RoleBinding.roleRef is immutable).
func (s *Service) SetAccessRole(ctx context.Context, workspace, subjectOrName, explicitName, role string) error {
	clusterRole, ok := naming.AccessRoleClusterRole(role)
	if !ok {
		return fmt.Errorf("invalid role %q: must be one of runner, admin, view", role)
	}
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	targetNS, _, err := s.ResolveWorkspaceNamespace(ctx, workspace)
	if err != nil {
		return err
	}
	sa, err := s.resolveTenantSA(ctx, workspace, subjectOrName, explicitName)
	if err != nil {
		return err
	}

	updated := sa.DeepCopy()
	if updated.Labels == nil {
		updated.Labels = map[string]string{}
	}
	updated.Labels[naming.LabelAccessRole] = role
	if sa, err = s.Clients.Kube.CoreV1().ServiceAccounts(s.AccountsNS).Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("update access-role label on %s/%s: %w", s.AccountsNS, sa.Name, err)
	}
	if sa.Annotations[naming.AnnotationSuspended] == valueTrue {
		_, _ = fmt.Fprintf(s.errOut(), "Updated role of suspended account %s/%s to %s (RoleBinding will apply on resume)\n",
			s.AccountsNS, sa.Name, role)
		return nil
	}
	if err := s.ensureTenantRoleBinding(ctx, targetNS, workspace, sa, role, clusterRole); err != nil {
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
	targetNS, _, sa, err := s.resolveAccessTargetAndSA(ctx, opts.Workspace, opts.Namespace, opts.SubjectOrName, opts.Name)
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
func (s *Service) RevokeAccess(ctx context.Context, workspace, subjectOrName, explicitName string) error {
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	sa, err := s.resolveTenantSA(ctx, workspace, subjectOrName, explicitName)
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

// SuspendAccess marks suspended=true first, then removes the Workspace RoleBinding.
func (s *Service) SuspendAccess(ctx context.Context, workspace, subjectOrName, explicitName string) error {
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	targetNS, _, err := s.ResolveWorkspaceNamespace(ctx, workspace)
	if err != nil {
		return err
	}
	sa, err := s.resolveTenantSA(ctx, workspace, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	if _, err := s.setSuspendedAnnotation(ctx, s.AccountsNS, sa.Name, true); err != nil {
		return fmt.Errorf("mark %s/%s suspended: %w", s.AccountsNS, sa.Name, err)
	}
	rbName := tenantRoleBindingNameForSA(sa, workspace)
	if err := s.Clients.Kube.RbacV1().RoleBindings(targetNS).Delete(ctx, rbName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete RoleBinding %s/%s: %w", targetNS, rbName, err)
	}
	_, _ = fmt.Fprintf(s.errOut(),
		"Suspended %s/%s (RoleBinding %s/%s removed; existing JWTs remain valid for authentication — run `kubectl ws access revoke` if tokens leaked)\n",
		s.AccountsNS, sa.Name, targetNS, rbName)
	return nil
}

// ResumeAccess removes suspended=true and recreates the Workspace RoleBinding for the account's role.
func (s *Service) ResumeAccess(ctx context.Context, workspace, subjectOrName, explicitName string) error {
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	targetNS, _, err := s.ResolveWorkspaceNamespace(ctx, workspace)
	if err != nil {
		return err
	}
	sa, err := s.resolveTenantSA(ctx, workspace, subjectOrName, explicitName)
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
	if err := s.ensureTenantRoleBinding(ctx, targetNS, workspace, sa, role, clusterRole); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(s.errOut(), "Resumed %s/%s (role=%s in namespace %s)\n", s.AccountsNS, sa.Name, role, targetNS)
	return nil
}

// DeleteAccess removes the Workspace RoleBinding and the tenant ServiceAccount.
func (s *Service) DeleteAccess(ctx context.Context, workspace, subjectOrName, explicitName string) error {
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	sa, err := s.resolveTenantSA(ctx, workspace, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	if targetNS, _, nsErr := s.ResolveWorkspaceNamespace(ctx, workspace); nsErr == nil {
		rbName := tenantRoleBindingNameForSA(sa, workspace)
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
		if err := s.ensureTenantRoleBinding(ctx, targetNS, wsName, updSA, naming.AccessRoleRunner, naming.ClusterRoleExternalRunner); err != nil {
			return err
		}
		_, _ = fmt.Fprintf(s.out(), "Adopted %s/%s (workspace=%s, namespace=%s, role=runner)\n",
			s.AccountsNS, sa.Name, wsName, targetNS)
		adopted++
	}
	if adopted == 0 {
		_, _ = fmt.Fprintln(s.out(), "No legacy tenant-* ServiceAccounts found to adopt.")
	}
	return nil
}
