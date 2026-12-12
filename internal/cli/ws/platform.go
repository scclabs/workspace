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
	"fmt"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

// PlatformCreateOptions configures creation of a Tier 1 platform/global workspace manager account.
type PlatformCreateOptions struct {
	Subject     string
	Name        string
	Description string
	Issue       bool
	Duration    time.Duration
	Output      string
	Stdout      bool
}

// KubeconfigOptions configures kubeconfig token issuance for an existing account.
type KubeconfigOptions struct {
	SubjectOrName string
	Name          string
	Workspace     string
	Namespace     string
	Duration      time.Duration
	Output        string
	Stdout        bool
}

func platformLabels() map[string]string {
	return map[string]string{
		naming.LabelManagedBy:    naming.ManagedBy,
		naming.LabelIdentityTier: naming.IdentityTierPlatform,
	}
}

func (s *Service) resolvePlatformSAName(ctx context.Context, subjectOrName, explicitName string) (string, error) {
	if explicitName != "" {
		if err := validateDNSLabel(explicitName); err != nil {
			return "", err
		}
		return explicitName, nil
	}
	canonical := naming.PlatformServiceAccountName(subjectOrName)
	if canonical != "" {
		if _, err := s.Clients.Kube.CoreV1().ServiceAccounts(s.ManagersNS).Get(ctx, canonical, metav1.GetOptions{}); err == nil {
			return canonical, nil
		}
	}
	if dnsLabelRe.MatchString(subjectOrName) && len(subjectOrName) <= 63 {
		if sa, err := s.Clients.Kube.CoreV1().ServiceAccounts(s.ManagersNS).Get(ctx, subjectOrName, metav1.GetOptions{}); err == nil {
			if sa.Labels[naming.LabelIdentityTier] == naming.IdentityTierPlatform {
				return subjectOrName, nil
			}
		}
	}
	if canonical == "" {
		return "", fmt.Errorf("invalid platform account name %q", subjectOrName)
	}
	return canonical, nil
}

// CreatePlatform creates or reconciles a Tier 1 ServiceAccount in ManagersNS and binds
// workspace-platform-client and workspace-accounts-issuer.
func (s *Service) CreatePlatform(ctx context.Context, opts PlatformCreateOptions) error {
	if strings.TrimSpace(opts.Subject) == "" {
		return fmt.Errorf("platform account name is required")
	}
	if err := s.validateIdentityNamespace(ctx, s.ManagersNS, naming.IdentityManagers); err != nil {
		return err
	}
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	if _, err := s.Clients.Kube.RbacV1().ClusterRoles().Get(ctx, naming.ClusterRolePlatformClient, metav1.GetOptions{}); err != nil {
		return fmt.Errorf("required ClusterRole %q not found: %w", naming.ClusterRolePlatformClient, err)
	}
	if _, err := s.Clients.Kube.RbacV1().Roles(s.AccountsNS).Get(ctx, naming.RoleAccountsIssuer, metav1.GetOptions{}); err != nil {
		return fmt.Errorf("required Role %s/%s not found: %w", s.AccountsNS, naming.RoleAccountsIssuer, err)
	}

	saName := opts.Name
	if saName == "" {
		saName = naming.PlatformServiceAccountName(opts.Subject)
	}
	if err := validateDNSLabel(saName); err != nil {
		return err
	}

	saClient := s.Clients.Kube.CoreV1().ServiceAccounts(s.ManagersNS)
	existing, err := saClient.Get(ctx, saName, metav1.GetOptions{})
	switch {
	case err == nil:
		if colErr := checkNameCollision(existing, opts.Subject); colErr != nil {
			return colErr
		}
		if opts.Description != "" && existing.Annotations[naming.AnnotationDescription] != opts.Description {
			updated := existing.DeepCopy()
			if updated.Annotations == nil {
				updated.Annotations = map[string]string{}
			}
			updated.Annotations[naming.AnnotationDescription] = opts.Description
			if _, updErr := saClient.Update(ctx, updated, metav1.UpdateOptions{}); updErr != nil {
				return updErr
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
		sa := &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:        saName,
				Namespace:   s.ManagersNS,
				Labels:      platformLabels(),
				Annotations: anns,
			},
			AutomountServiceAccountToken: &automount,
		}
		if _, createErr := saClient.Create(ctx, sa, metav1.CreateOptions{}); createErr != nil {
			return fmt.Errorf("create platform ServiceAccount %s/%s: %w", s.ManagersNS, saName, createErr)
		}
	default:
		return err
	}

	if err := s.ensurePlatformBindings(ctx, saName); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(s.errOut(), "Platform manager %s/%s ready (subject=%s)\n", s.ManagersNS, saName, opts.Subject)

	if opts.Issue {
		return s.IssuePlatformKubeconfig(ctx, KubeconfigOptions{
			SubjectOrName: opts.Subject,
			Name:          saName,
			Duration:      opts.Duration,
			Output:        opts.Output,
			Stdout:        opts.Stdout,
		})
	}
	return nil
}

func (s *Service) ensurePlatformBindings(ctx context.Context, saName string) error {
	subject := []rbacv1.Subject{{
		Kind:      rbacv1.ServiceAccountKind,
		Name:      saName,
		Namespace: s.ManagersNS,
	}}
	crb := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:   naming.PlatformClusterRoleBindingName(saName),
			Labels: platformLabels(),
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     kindClusterRole,
			Name:     naming.ClusterRolePlatformClient,
		},
		Subjects: subject,
	}
	if err := s.ensureClusterRoleBinding(ctx, crb); err != nil {
		return fmt.Errorf("ensure ClusterRoleBinding %s: %w", crb.Name, err)
	}
	rb := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.PlatformIssuerRoleBindingName(saName),
			Namespace: s.AccountsNS,
			Labels:    platformLabels(),
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "Role",
			Name:     naming.RoleAccountsIssuer,
		},
		Subjects: subject,
	}
	if err := s.ensureRoleBinding(ctx, rb); err != nil {
		return fmt.Errorf("ensure RoleBinding %s/%s: %w", rb.Namespace, rb.Name, err)
	}
	return nil
}

// ListPlatforms prints all Tier 1 platform/global manager accounts in ManagersNS.
func (s *Service) ListPlatforms(ctx context.Context) error {
	if err := s.validateIdentityNamespace(ctx, s.ManagersNS, naming.IdentityManagers); err != nil {
		return err
	}
	list, err := s.Clients.Kube.CoreV1().ServiceAccounts(s.ManagersNS).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("%s=%s,%s=%s",
			naming.LabelManagedBy, naming.ManagedBy,
			naming.LabelIdentityTier, naming.IdentityTierPlatform),
	})
	if err != nil {
		return err
	}
	slices.SortFunc(list.Items, func(a, b corev1.ServiceAccount) int {
		return strings.Compare(a.Name, b.Name)
	})
	tw := tabwriter.NewWriter(s.out(), 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAME\tSUBJECT\tSTATUS\tREV-GEN\tLAST-ISSUED\tEXPIRES\tAGE")
	now := s.now()
	for i := range list.Items {
		sa := &list.Items[i]
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\t%s\t%s\n",
			sa.Name,
			valueOrDash(sa.Annotations[naming.AnnotationSubject]),
			accountStatus(sa),
			parseGeneration(sa.Annotations[naming.AnnotationRevocationGeneration]),
			valueOrDash(sa.Annotations[naming.AnnotationLastIssuedAt]),
			valueOrDash(sa.Annotations[naming.AnnotationLastExpiresAt]),
			formatAge(sa.CreationTimestamp.Time, now),
		)
	}
	return tw.Flush()
}

// IssuePlatformKubeconfig mints a TokenRequest for a Tier 1 platform account.
func (s *Service) IssuePlatformKubeconfig(ctx context.Context, opts KubeconfigOptions) error {
	if err := s.validateIdentityNamespace(ctx, s.ManagersNS, naming.IdentityManagers); err != nil {
		return err
	}
	saName, err := s.resolvePlatformSAName(ctx, opts.SubjectOrName, opts.Name)
	if err != nil {
		return err
	}
	duration := opts.Duration
	if duration == 0 {
		duration = DefaultTokenDuration
	}
	data, expiresAt, err := s.mintTokenAndRender(ctx, s.ManagersNS, saName, s.PlatformNS, duration, true)
	if err != nil {
		return err
	}
	return s.emitKubeconfig(data, opts.Output, opts.Stdout, fmt.Sprintf("%s/%s", s.ManagersNS, saName), s.PlatformNS, expiresAt)
}

// RevokePlatform deletes and recreates the Tier 1 ServiceAccount to rotate its UID.
func (s *Service) RevokePlatform(ctx context.Context, subjectOrName, explicitName string) error {
	if err := s.validateIdentityNamespace(ctx, s.ManagersNS, naming.IdentityManagers); err != nil {
		return err
	}
	saName, err := s.resolvePlatformSAName(ctx, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	created, oldUID, err := s.rotateServiceAccountUID(ctx, s.ManagersNS, saName)
	if err != nil {
		return err
	}
	msg := fmt.Sprintf("Revoked all prior tokens for %s/%s (UID rotated %s -> %s, rev-gen=%s)",
		s.ManagersNS, saName, oldUID, created.UID, created.Annotations[naming.AnnotationRevocationGeneration])
	if created.Annotations[naming.AnnotationSuspended] == valueTrue {
		msg += "; account remains suspended"
	}
	_, _ = fmt.Fprintln(s.errOut(), msg)
	return nil
}

// SuspendPlatform annotates suspended=true first, then removes RBAC bindings and waits for
// controller convergence on workspace-platform-managers RoleBindings.
func (s *Service) SuspendPlatform(ctx context.Context, subjectOrName, explicitName string) error {
	if err := s.validateIdentityNamespace(ctx, s.ManagersNS, naming.IdentityManagers); err != nil {
		return err
	}
	saName, err := s.resolvePlatformSAName(ctx, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	// Step 1: mark suspended=true BEFORE deleting bindings so controller cannot re-add it.
	if _, err := s.setSuspendedAnnotation(ctx, s.ManagersNS, saName, true); err != nil {
		return fmt.Errorf("mark %s/%s suspended: %w", s.ManagersNS, saName, err)
	}
	// Step 2: remove control-plane ClusterRoleBinding and accounts-issuer RoleBinding.
	if err := s.deletePlatformBindings(ctx, saName); err != nil {
		return err
	}
	// Step 3: wait best-effort for WorkspaceReconciler to remove SA from workspace-platform-managers.
	if err := s.waitPlatformConvergence(ctx, saName, false); err != nil {
		_, _ = fmt.Fprintf(s.errOut(), "Warning: %v\n", err)
	}
	_, _ = fmt.Fprintf(s.errOut(),
		"Suspended %s/%s (RBAC bindings removed; existing JWTs remain valid for authentication — run `kubectl ws platform revoke` if tokens leaked)\n",
		s.ManagersNS, saName)
	return nil
}

// ResumePlatform clears suspended=true and restores platform RBAC bindings.
func (s *Service) ResumePlatform(ctx context.Context, subjectOrName, explicitName string) error {
	if err := s.validateIdentityNamespace(ctx, s.ManagersNS, naming.IdentityManagers); err != nil {
		return err
	}
	if err := s.validateIdentityNamespace(ctx, s.AccountsNS, naming.IdentityAccounts); err != nil {
		return err
	}
	saName, err := s.resolvePlatformSAName(ctx, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	if _, err := s.setSuspendedAnnotation(ctx, s.ManagersNS, saName, false); err != nil {
		return fmt.Errorf("clear suspended annotation on %s/%s: %w", s.ManagersNS, saName, err)
	}
	if err := s.ensurePlatformBindings(ctx, saName); err != nil {
		return err
	}
	if err := s.waitPlatformConvergence(ctx, saName, true); err != nil {
		_, _ = fmt.Fprintf(s.errOut(), "Warning: %v\n", err)
	}
	_, _ = fmt.Fprintf(s.errOut(), "Resumed %s/%s\n", s.ManagersNS, saName)
	return nil
}

// DeletePlatform removes all RBAC bindings and the Tier 1 ServiceAccount.
func (s *Service) DeletePlatform(ctx context.Context, subjectOrName, explicitName string) error {
	if err := s.validateIdentityNamespace(ctx, s.ManagersNS, naming.IdentityManagers); err != nil {
		return err
	}
	saName, err := s.resolvePlatformSAName(ctx, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	if err := s.deletePlatformBindings(ctx, saName); err != nil {
		return err
	}
	if err := s.Clients.Kube.CoreV1().ServiceAccounts(s.ManagersNS).Delete(ctx, saName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete ServiceAccount %s/%s: %w", s.ManagersNS, saName, err)
	}
	_, _ = fmt.Fprintf(s.errOut(), "Deleted platform manager %s/%s and its RBAC bindings\n", s.ManagersNS, saName)
	return nil
}

func (s *Service) deletePlatformBindings(ctx context.Context, saName string) error {
	crbName := naming.PlatformClusterRoleBindingName(saName)
	if err := s.Clients.Kube.RbacV1().ClusterRoleBindings().Delete(ctx, crbName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete ClusterRoleBinding %s: %w", crbName, err)
	}
	rbName := naming.PlatformIssuerRoleBindingName(saName)
	if err := s.Clients.Kube.RbacV1().RoleBindings(s.AccountsNS).Delete(ctx, rbName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete RoleBinding %s/%s: %w", s.AccountsNS, rbName, err)
	}
	return nil
}

func (s *Service) waitPlatformConvergence(ctx context.Context, saName string, expectPresent bool) error {
	if s.Clients.WS == nil {
		return nil
	}
	wsList, err := s.Clients.WS.ListWorkspaces(ctx)
	if err != nil || len(wsList.Items) == 0 {
		return nil
	}
	namespaces := make([]string, 0, len(wsList.Items))
	for i := range wsList.Items {
		ws := &wsList.Items[i]
		if ws.DeletionTimestamp.IsZero() &&
			ws.Status.Namespace != "" &&
			meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionNamespace) {
			namespaces = append(namespaces, ws.Status.Namespace)
		}
	}
	if len(namespaces) == 0 {
		return nil
	}

	deadline := time.Now().Add(s.convergeTimeout())
	for {
		converged := true
		for _, ns := range namespaces {
			rb, rbErr := s.Clients.Kube.RbacV1().RoleBindings(ns).Get(ctx, naming.PlatformManagersRoleBindingName, metav1.GetOptions{})
			found := false
			if rbErr == nil {
				for _, sub := range rb.Subjects {
					if sub.Kind == rbacv1.ServiceAccountKind && sub.Namespace == s.ManagersNS && sub.Name == saName {
						found = true
						break
					}
				}
			} else if !apierrors.IsNotFound(rbErr) {
				converged = false
				break
			}
			if found != expectPresent {
				converged = false
				break
			}
		}
		if converged {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for controller to sync %s across Workspace namespaces", naming.PlatformManagersRoleBindingName)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(s.pollInterval()):
		}
	}
}

func (s *Service) emitKubeconfig(data []byte, output string, stdout bool, subject, namespace string, expiresAt time.Time) error {
	expStr := "unknown"
	if !expiresAt.IsZero() {
		expStr = expiresAt.UTC().Format(time.RFC3339)
	}
	if stdout || strings.TrimSpace(output) == "" {
		_, err := s.out().Write(data)
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintf(s.errOut(), "Issued kubeconfig for %s (namespace=%s, expiresAt=%s)\n", subject, namespace, expStr)
		return nil
	}
	if err := WriteKubeconfigFile(output, data); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(s.errOut(), "Wrote kubeconfig (0600) for %s (namespace=%s, expiresAt=%s) to %s\n", subject, namespace, expStr, output)
	return nil
}
