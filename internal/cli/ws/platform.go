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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/access"
	"github.com/scclabs/workspace/pkg/naming"
)

// PlatformCreateOptions configures creation of a Tier 1 platform/global workspace manager account.
type PlatformCreateOptions struct {
	Subject               string
	Name                  string
	Description           string
	Issue                 bool
	Duration              time.Duration
	Output                string
	Stdout                bool
	InsecureSkipTLSVerify bool
}

// KubeconfigOptions configures kubeconfig token issuance for an existing account.
type KubeconfigOptions struct {
	SubjectOrName         string
	Name                  string
	Workspace             string
	Namespace             string
	Duration              time.Duration
	Output                string
	Stdout                bool
	InsecureSkipTLSVerify bool
}

const defaultSAName = "default"

func platformLabels() map[string]string {
	return map[string]string{
		naming.LabelManagedBy:    naming.ManagedBy,
		naming.LabelIdentityTier: naming.IdentityTierPlatform,
	}
}

func isManagedPlatformSA(sa *corev1.ServiceAccount) bool {
	return sa != nil &&
		sa.Name != defaultSAName &&
		sa.Labels[naming.LabelManagedBy] == naming.ManagedBy &&
		sa.Labels[naming.LabelIdentityTier] == naming.IdentityTierPlatform
}

func isHelmManagedPlatformSA(sa *corev1.ServiceAccount) bool {
	if sa == nil {
		return false
	}
	return sa.Labels["helm.sh/chart"] != "" || sa.Annotations["meta.helm.sh/release-name"] != ""
}

func validateManagedPlatformSA(sa *corev1.ServiceAccount, ns, name string) error {
	if !isManagedPlatformSA(sa) {
		return fmt.Errorf(
			"ServiceAccount %s/%s is not a managed %s platform account (%s=%s, %s=%s required)",
			ns, name, naming.ManagedBy,
			naming.LabelManagedBy, naming.ManagedBy,
			naming.LabelIdentityTier, naming.IdentityTierPlatform,
		)
	}
	return nil
}

func (s *Service) resolvePlatformSA(ctx context.Context, subjectOrName, explicitName string) (*corev1.ServiceAccount, error) {
	saClient := s.Clients.Kube.CoreV1().ServiceAccounts(s.ManagersNS)
	if explicitName != "" {
		if err := validateDNSLabel(explicitName); err != nil {
			return nil, err
		}
		if explicitName == defaultSAName {
			return nil, fmt.Errorf("ServiceAccount %s/default is reserved and cannot be managed as a platform account", s.ManagersNS)
		}
		sa, err := saClient.Get(ctx, explicitName, metav1.GetOptions{})
		if err != nil {
			return nil, fmt.Errorf("get platform ServiceAccount %s/%s: %w", s.ManagersNS, explicitName, err)
		}
		if err := validateManagedPlatformSA(sa, s.ManagersNS, explicitName); err != nil {
			return nil, err
		}
		return sa, nil
	}

	canonical := naming.PlatformServiceAccountName(subjectOrName)
	if canonical != "" {
		sa, err := saClient.Get(ctx, canonical, metav1.GetOptions{})
		if err == nil {
			if valErr := validateManagedPlatformSA(sa, s.ManagersNS, canonical); valErr != nil {
				return nil, valErr
			}
			return sa, nil
		}
		if !apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("get ServiceAccount %s/%s: %w", s.ManagersNS, canonical, err)
		}
	}
	if subjectOrName == defaultSAName {
		return nil, fmt.Errorf("ServiceAccount %s/default is reserved and cannot be managed as a platform account", s.ManagersNS)
	}
	if dnsLabelRe.MatchString(subjectOrName) && len(subjectOrName) <= 63 {
		sa, err := saClient.Get(ctx, subjectOrName, metav1.GetOptions{})
		if err == nil {
			if valErr := validateManagedPlatformSA(sa, s.ManagersNS, subjectOrName); valErr != nil {
				return nil, valErr
			}
			return sa, nil
		}
		if !apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("get ServiceAccount %s/%s: %w", s.ManagersNS, subjectOrName, err)
		}
	}
	if canonical == "" {
		return nil, fmt.Errorf("invalid platform account name %q", subjectOrName)
	}
	return nil, fmt.Errorf("platform ServiceAccount %s/%s not found", s.ManagersNS, canonical)
}

// CreatePlatform creates or reconciles a Tier 1 ServiceAccount in ManagersNS and binds
// workspace-platform-client and workspace-accounts-issuer.
func (s *Service) CreatePlatform(ctx context.Context, opts PlatformCreateOptions) error {
	if err := s.preflightCreatePlatform(ctx, opts); err != nil {
		return err
	}

	saName := opts.Name
	if saName == "" {
		saName = naming.PlatformServiceAccountName(opts.Subject)
	}
	if err := validateDNSLabel(saName); err != nil {
		return err
	}
	if saName == defaultSAName || naming.IsManagedAgentSAName(saName) {
		return fmt.Errorf("ServiceAccount name %q is reserved and cannot be managed as a platform account", saName)
	}

	var createdSA *corev1.ServiceAccount
	saClient := s.Clients.Kube.CoreV1().ServiceAccounts(s.ManagersNS)
	existing, err := saClient.Get(ctx, saName, metav1.GetOptions{})
	switch {
	case err == nil:
		if valErr := validateManagedPlatformSA(existing, s.ManagersNS, saName); valErr != nil {
			return valErr
		}
		if colErr := checkNameCollision(existing, opts.Subject); colErr != nil {
			return colErr
		}
		if existing.Annotations[naming.AnnotationSuspended] == valueTrue {
			return fmt.Errorf("platform account %s/%s is suspended; run 'kubectl ws platform resume' to restore access", s.ManagersNS, saName)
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
			naming.AnnotationSuspended:            valueTrue,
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
		created, createErr := saClient.Create(ctx, sa, metav1.CreateOptions{})
		if createErr != nil {
			return fmt.Errorf("create platform ServiceAccount %s/%s: %w", s.ManagersNS, saName, createErr)
		}
		createdSA = created
	default:
		return err
	}

	rollbackCreatedSA := func() {
		if createdSA == nil {
			return
		}
		_ = s.deletePlatformBindings(ctx, saName)
		delOpts := metav1.DeleteOptions{}
		if createdSA.UID != "" {
			uid := createdSA.UID
			delOpts.Preconditions = &metav1.Preconditions{UID: &uid}
		}
		_ = saClient.Delete(ctx, saName, delOpts)
	}

	if err := s.ensurePlatformBindings(ctx, saName); err != nil {
		rollbackCreatedSA()
		return err
	}
	if createdSA != nil {
		if _, clrErr := s.setSuspendedAnnotation(ctx, s.ManagersNS, saName, false); clrErr != nil {
			rollbackCreatedSA()
			return fmt.Errorf("activate platform ServiceAccount %s/%s: %w", s.ManagersNS, saName, clrErr)
		}
	}
	_, _ = fmt.Fprintf(s.errOut(), "Platform manager %s/%s ready (subject=%s)\n", s.ManagersNS, saName, opts.Subject)

	if opts.Issue {
		return s.IssuePlatformKubeconfig(ctx, KubeconfigOptions{
			SubjectOrName:         opts.Subject,
			Name:                  saName,
			Duration:              opts.Duration,
			Output:                opts.Output,
			Stdout:                opts.Stdout,
			InsecureSkipTLSVerify: opts.InsecureSkipTLSVerify,
		})
	}
	return nil
}

func (s *Service) preflightCreatePlatform(ctx context.Context, opts PlatformCreateOptions) error {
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
	if opts.Issue {
		// Refuse an undeliverable issuance before the ServiceAccount and its bindings exist.
		if err := s.preflightKubeconfigIssuance(opts.Output, opts.Stdout, opts.InsecureSkipTLSVerify); err != nil {
			return err
		}
		dur := opts.Duration
		if dur == 0 {
			dur = DefaultTokenDuration
		}
		if err := validateTokenDurationBounds(dur, access.DefaultMaxTokenTTL); err != nil {
			return err
		}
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
	if err := s.ensurePlatformClusterRoleBinding(ctx, crb); err != nil {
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
	if err := s.ensurePlatformIssuerRoleBinding(ctx, rb); err != nil {
		return fmt.Errorf("ensure RoleBinding %s/%s: %w", rb.Namespace, rb.Name, err)
	}
	if platformNS := s.platformNS(); platformNS != "" {
		cfgRB := &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{
				Name:      naming.BoundedName(saName + "-config-reader"),
				Namespace: platformNS,
				Labels:    platformLabels(),
			},
			RoleRef: rbacv1.RoleRef{
				APIGroup: rbacv1.GroupName,
				Kind:     "Role",
				Name:     "workspace-platform-config-reader",
			},
			Subjects: subject,
		}
		if err := s.ensurePlatformIssuerRoleBinding(ctx, cfgRB); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("ensure RoleBinding %s/%s: %w", cfgRB.Namespace, cfgRB.Name, err)
		}
	}
	return nil
}

func (s *Service) ensurePlatformClusterRoleBinding(ctx context.Context, crb *rbacv1.ClusterRoleBinding) error {
	crbClient := s.Clients.Kube.RbacV1().ClusterRoleBindings()
	existing, err := crbClient.Get(ctx, crb.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, createErr := crbClient.Create(ctx, crb, metav1.CreateOptions{})
		return createErr
	}
	if err != nil {
		return err
	}
	if existing.Labels[naming.LabelManagedBy] != naming.ManagedBy {
		return fmt.Errorf("ClusterRoleBinding %s is not managed by %s", crb.Name, naming.ManagedBy)
	}
	if existing.RoleRef != crb.RoleRef {
		if delErr := crbClient.Delete(ctx, crb.Name, metav1.DeleteOptions{}); delErr != nil && !apierrors.IsNotFound(delErr) {
			return delErr
		}
		_, createErr := crbClient.Create(ctx, crb, metav1.CreateOptions{})
		return createErr
	}
	updated := existing.DeepCopy()
	updated.Labels = crb.Labels
	updated.Subjects = crb.Subjects
	_, err = crbClient.Update(ctx, updated, metav1.UpdateOptions{})
	return err
}

func (s *Service) ensurePlatformIssuerRoleBinding(ctx context.Context, rb *rbacv1.RoleBinding) error {
	rbClient := s.Clients.Kube.RbacV1().RoleBindings(rb.Namespace)
	existing, err := rbClient.Get(ctx, rb.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, createErr := rbClient.Create(ctx, rb, metav1.CreateOptions{})
		return createErr
	}
	if err != nil {
		return err
	}
	if existing.Labels[naming.LabelManagedBy] != naming.ManagedBy {
		return fmt.Errorf("RoleBinding %s/%s is not managed by %s", rb.Namespace, rb.Name, naming.ManagedBy)
	}
	if existing.RoleRef != rb.RoleRef {
		if delErr := rbClient.Delete(ctx, rb.Name, metav1.DeleteOptions{}); delErr != nil && !apierrors.IsNotFound(delErr) {
			return delErr
		}
		_, createErr := rbClient.Create(ctx, rb, metav1.CreateOptions{})
		return createErr
	}
	updated := existing.DeepCopy()
	updated.Labels = rb.Labels
	updated.Subjects = rb.Subjects
	_, err = rbClient.Update(ctx, updated, metav1.UpdateOptions{})
	return err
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
		exp := sa.Annotations[naming.AnnotationExpiresAt]
		if exp == "" {
			exp = sa.Annotations[naming.AnnotationLastExpiresAt]
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\t%s\t%s\n",
			sa.Name,
			valueOrDash(sa.Annotations[naming.AnnotationSubject]),
			accountStatusAt(sa, now),
			parseGeneration(sa.Annotations[naming.AnnotationRevocationGeneration]),
			valueOrDash(sa.Annotations[naming.AnnotationLastIssuedAt]),
			valueOrDash(exp),
			formatAge(sa.CreationTimestamp.Time, now),
		)
	}
	return tw.Flush()
}

// IssuePlatformKubeconfig mints a TokenRequest for a managed Tier 1 platform account.
func (s *Service) IssuePlatformKubeconfig(ctx context.Context, opts KubeconfigOptions) error {
	// Refuse an undeliverable issuance before the TokenRequest is minted, so a refusal cannot
	// leave a live token that the caller never receives.
	if err := s.preflightKubeconfigIssuance(opts.Output, opts.Stdout, opts.InsecureSkipTLSVerify); err != nil {
		return err
	}
	if err := s.validateIdentityNamespace(ctx, s.ManagersNS, naming.IdentityManagers); err != nil {
		return err
	}
	sa, err := s.resolvePlatformSA(ctx, opts.SubjectOrName, opts.Name)
	if err != nil {
		return err
	}
	duration := opts.Duration
	if duration == 0 {
		duration = DefaultTokenDuration
	}
	if _, err := ValidateDuration(duration); err != nil {
		return err
	}
	if duration > access.DefaultMaxTokenTTL {
		return fmt.Errorf("token duration %s exceeds maximum allowed %s", duration, access.DefaultMaxTokenTTL)
	}
	if sa.Annotations[naming.AnnotationSuspended] == valueTrue {
		return fmt.Errorf("account %s/%s is suspended; resume it before issuing a kubeconfig", s.ManagersNS, sa.Name)
	}
	if sa.Annotations[naming.AnnotationAccessFrozen] == valueTrue {
		return fmt.Errorf("account %s/%s is frozen", s.ManagersNS, sa.Name)
	}
	effectiveDuration := duration
	if expRaw := strings.TrimSpace(sa.Annotations[naming.AnnotationExpiresAt]); expRaw != "" {
		exp, parseErr := time.Parse(time.RFC3339, expRaw)
		if parseErr != nil {
			return fmt.Errorf("ServiceAccount %s/%s has invalid %s annotation %q: %w",
				s.ManagersNS, sa.Name, naming.AnnotationExpiresAt, expRaw, parseErr)
		}
		remaining := exp.UTC().Sub(s.now().UTC())
		if remaining <= 0 {
			return fmt.Errorf("ServiceAccount %s/%s expired at %s", s.ManagersNS, sa.Name, expRaw)
		}
		if remaining < MinTokenDuration {
			return fmt.Errorf("ServiceAccount %s/%s expires in %s (less than minimum %s TokenRequest lifetime)",
				s.ManagersNS, sa.Name, remaining.Truncate(time.Second), MinTokenDuration)
		}
		if remaining < effectiveDuration {
			effectiveDuration = remaining
		}
	}

	expSec := max(int64(effectiveDuration.Seconds()), int64(MinTokenDuration.Seconds()))
	tr, err := s.Clients.Kube.CoreV1().ServiceAccounts(s.ManagersNS).CreateToken(
		ctx,
		sa.Name,
		&authnv1.TokenRequest{
			Spec: authnv1.TokenRequestSpec{
				ExpirationSeconds: &expSec,
			},
		},
		metav1.CreateOptions{},
	)
	if err != nil {
		return fmt.Errorf("create TokenRequest for %s/%s: %w", s.ManagersNS, sa.Name, err)
	}
	platNS := s.platformNS()
	data, err := s.renderTokenKubeconfig(sa.Name, platNS, tr.Status.Token, opts.InsecureSkipTLSVerify)
	if err != nil {
		return err
	}
	expiresAt := tr.Status.ExpirationTimestamp.Time
	s.recordAuditBestEffort(ctx, s.ManagersNS, sa.Name, expiresAt)
	return s.emitKubeconfig(data, opts.Output, opts.Stdout, fmt.Sprintf("%s/%s", s.ManagersNS, sa.Name), platNS, expiresAt)
}

// RevokePlatform deletes and recreates the Tier 1 ServiceAccount to rotate its UID.
func (s *Service) RevokePlatform(ctx context.Context, subjectOrName, explicitName string) error {
	if err := s.validateIdentityNamespace(ctx, s.ManagersNS, naming.IdentityManagers); err != nil {
		return err
	}
	sa, err := s.resolvePlatformSA(ctx, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	created, oldUID, err := s.rotateServiceAccountUID(ctx, s.ManagersNS, sa.Name)
	if err != nil {
		return err
	}
	msg := fmt.Sprintf("Revoked all prior tokens for %s/%s (UID rotated %s -> %s, rev-gen=%s)",
		s.ManagersNS, sa.Name, oldUID, created.UID, created.Annotations[naming.AnnotationRevocationGeneration])
	if created.Annotations[naming.AnnotationSuspended] == valueTrue {
		msg += "; account remains suspended"
	}
	_, _ = fmt.Fprintln(s.errOut(), msg)
	return nil
}

// SuspendPlatform annotates suspended=true first, then removes RBAC bindings, waits for
// controller convergence on workspace-platform-managers RoleBindings, and finally rotates the
// ServiceAccount UID so tokens issued before the suspend stop authenticating.
func (s *Service) SuspendPlatform(ctx context.Context, subjectOrName, explicitName string) error {
	if err := s.validateIdentityNamespace(ctx, s.ManagersNS, naming.IdentityManagers); err != nil {
		return err
	}
	sa, err := s.resolvePlatformSA(ctx, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	if isHelmManagedPlatformSA(sa) {
		return fmt.Errorf("platform account %s/%s is managed by Helm (rbac.platformClient.enabled=true); manage its lifecycle via Helm values rather than kubectl ws platform", s.ManagersNS, sa.Name)
	}
	// Step 1: mark suspended=true BEFORE deleting bindings so controller cannot re-add it.
	if _, err := s.setSuspendedAnnotation(ctx, s.ManagersNS, sa.Name, true); err != nil {
		return fmt.Errorf("mark %s/%s suspended: %w", s.ManagersNS, sa.Name, err)
	}
	// Step 2: remove control-plane ClusterRoleBinding and accounts-issuer RoleBinding.
	if err := s.deletePlatformBindings(ctx, sa.Name); err != nil {
		return err
	}
	// Step 3: wait best-effort for WorkspaceReconciler to remove SA from workspace-platform-managers.
	if err := s.waitPlatformConvergence(ctx, sa.Name, false); err != nil {
		_, _ = fmt.Fprintf(s.errOut(), "Warning: %v\n", err)
	}
	// Step 4: rotate last — the suspended annotation is already in place and survives rotation,
	// so the recreated ServiceAccount is still refused issuance while its new UID is the only
	// one the API server will accept.
	created, oldUID, err := s.rotateServiceAccountUID(ctx, s.ManagersNS, sa.Name)
	if err != nil {
		return fmt.Errorf(
			"suspended %s/%s and removed its RBAC bindings, but rotating the ServiceAccount UID failed, so tokens issued before this command may still authenticate; retry the revocation with `kubectl ws platform revoke %s`: %w",
			s.ManagersNS, sa.Name, sa.Name, err)
	}
	_, _ = fmt.Fprintf(s.errOut(),
		"Suspended %s/%s (RBAC bindings removed; UID rotated %s -> %s, rev-gen=%s, so every token issued before this command is now rejected)\n",
		s.ManagersNS, sa.Name, oldUID, created.UID, created.Annotations[naming.AnnotationRevocationGeneration])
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
	sa, err := s.resolvePlatformSA(ctx, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	if isHelmManagedPlatformSA(sa) {
		return fmt.Errorf("platform account %s/%s is managed by Helm (rbac.platformClient.enabled=true); manage its lifecycle via Helm values rather than kubectl ws platform", s.ManagersNS, sa.Name)
	}
	if sa.Annotations[naming.AnnotationAccessFrozen] == valueTrue {
		return fmt.Errorf("platform account %s/%s is frozen and cannot be resumed", s.ManagersNS, sa.Name)
	}
	if expRaw := strings.TrimSpace(sa.Annotations[naming.AnnotationExpiresAt]); expRaw != "" {
		expTime, parseErr := time.Parse(time.RFC3339, expRaw)
		if parseErr != nil {
			return fmt.Errorf("platform account %s/%s has invalid %s annotation %q: %w",
				s.ManagersNS, sa.Name, naming.AnnotationExpiresAt, expRaw, parseErr)
		}
		if !s.now().Before(expTime) {
			return fmt.Errorf("platform account %s/%s expired at %s and cannot be resumed",
				s.ManagersNS, sa.Name, expTime.UTC().Format(time.RFC3339))
		}
	}
	// Restore control-plane RBAC bindings BEFORE clearing suspended=true so a partial
	// failure never causes WorkspaceReconciler to re-grant workspace-admin across all Workspaces.
	if err := s.ensurePlatformBindings(ctx, sa.Name); err != nil {
		return err
	}
	if _, err := s.setSuspendedAnnotation(ctx, s.ManagersNS, sa.Name, false); err != nil {
		return fmt.Errorf("clear suspended annotation on %s/%s: %w", s.ManagersNS, sa.Name, err)
	}
	if err := s.waitPlatformConvergence(ctx, sa.Name, true); err != nil {
		_, _ = fmt.Fprintf(s.errOut(), "Warning: %v\n", err)
	}
	_, _ = fmt.Fprintf(s.errOut(),
		"Resumed %s/%s (RBAC bindings restored; tokens revoked when it was suspended stay invalid — issue fresh credentials with `kubectl ws platform kubeconfig %s -o %s.kubeconfig`)\n",
		s.ManagersNS, sa.Name, sa.Name, sa.Name)
	return nil
}

// DeletePlatform removes all RBAC bindings and the Tier 1 ServiceAccount.
func (s *Service) DeletePlatform(ctx context.Context, subjectOrName, explicitName string) error {
	if err := s.validateIdentityNamespace(ctx, s.ManagersNS, naming.IdentityManagers); err != nil {
		return err
	}
	sa, err := s.resolvePlatformSA(ctx, subjectOrName, explicitName)
	if err != nil {
		return err
	}
	if isHelmManagedPlatformSA(sa) {
		return fmt.Errorf("platform account %s/%s is managed by Helm (rbac.platformClient.enabled=true); disable rbac.platformClient.enabled in Helm values instead of deleting via kubectl ws platform", s.ManagersNS, sa.Name)
	}
	if err := s.deletePlatformBindings(ctx, sa.Name); err != nil {
		return err
	}
	if err := s.Clients.Kube.CoreV1().ServiceAccounts(s.ManagersNS).Delete(ctx, sa.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete ServiceAccount %s/%s: %w", s.ManagersNS, sa.Name, err)
	}
	_, _ = fmt.Fprintf(s.errOut(), "Deleted platform manager %s/%s and its RBAC bindings\n", s.ManagersNS, sa.Name)
	return nil
}

func (s *Service) deletePlatformBindings(ctx context.Context, saName string) error {
	crbName := naming.PlatformClusterRoleBindingName(saName)
	if existing, err := s.Clients.Kube.RbacV1().ClusterRoleBindings().Get(ctx, crbName, metav1.GetOptions{}); err == nil {
		if existing.Labels[naming.LabelManagedBy] != naming.ManagedBy {
			return fmt.Errorf("ClusterRoleBinding %s is not managed by %s", crbName, naming.ManagedBy)
		}
		if delErr := s.Clients.Kube.RbacV1().ClusterRoleBindings().Delete(ctx, crbName, metav1.DeleteOptions{}); delErr != nil && !apierrors.IsNotFound(delErr) {
			return fmt.Errorf("delete ClusterRoleBinding %s: %w", crbName, delErr)
		}
	} else if !apierrors.IsNotFound(err) {
		return fmt.Errorf("get ClusterRoleBinding %s: %w", crbName, err)
	}

	rbName := naming.PlatformIssuerRoleBindingName(saName)
	if existing, err := s.Clients.Kube.RbacV1().RoleBindings(s.AccountsNS).Get(ctx, rbName, metav1.GetOptions{}); err == nil {
		if existing.Labels[naming.LabelManagedBy] != naming.ManagedBy {
			return fmt.Errorf("RoleBinding %s/%s is not managed by %s", s.AccountsNS, rbName, naming.ManagedBy)
		}
		if delErr := s.Clients.Kube.RbacV1().RoleBindings(s.AccountsNS).Delete(ctx, rbName, metav1.DeleteOptions{}); delErr != nil && !apierrors.IsNotFound(delErr) {
			return fmt.Errorf("delete RoleBinding %s/%s: %w", s.AccountsNS, rbName, delErr)
		}
	} else if !apierrors.IsNotFound(err) {
		return fmt.Errorf("get RoleBinding %s/%s: %w", s.AccountsNS, rbName, err)
	}
	if platformNS := s.platformNS(); platformNS != "" {
		cfgRBName := naming.BoundedName(saName + "-config-reader")
		if existing, err := s.Clients.Kube.RbacV1().RoleBindings(platformNS).Get(ctx, cfgRBName, metav1.GetOptions{}); err == nil {
			if existing.Labels[naming.LabelManagedBy] == naming.ManagedBy {
				if delErr := s.Clients.Kube.RbacV1().RoleBindings(platformNS).Delete(ctx, cfgRBName, metav1.DeleteOptions{}); delErr != nil && !apierrors.IsNotFound(delErr) {
					return fmt.Errorf("delete RoleBinding %s/%s: %w", platformNS, cfgRBName, delErr)
				}
			}
		} else if !apierrors.IsNotFound(err) && !apierrors.IsForbidden(err) {
			return fmt.Errorf("get RoleBinding %s/%s: %w", platformNS, cfgRBName, err)
		}
	}
	return nil
}

func (s *Service) waitPlatformConvergence(ctx context.Context, saName string, expectPresent bool) error {
	if s.Clients == nil || s.Clients.Core == nil {
		return nil
	}
	wsList, err := s.Clients.Core.Workspaces().List(ctx)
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
	fieldSel := fields.OneTermEqualSelector("metadata.name", naming.PlatformManagersRoleBindingName).String()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rbList, listErr := s.Clients.Kube.RbacV1().RoleBindings(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
			FieldSelector: fieldSel,
		})
		converged := listErr == nil
		if converged {
			rbByNS := make(map[string]*rbacv1.RoleBinding, len(rbList.Items))
			for i := range rbList.Items {
				rb := &rbList.Items[i]
				if rb.Name == naming.PlatformManagersRoleBindingName {
					rbByNS[rb.Namespace] = rb
				}
			}
			for _, ns := range namespaces {
				found := false
				if rb := rbByNS[ns]; rb != nil {
					for _, sub := range rb.Subjects {
						if sub.Kind == rbacv1.ServiceAccountKind && sub.Namespace == s.ManagersNS && sub.Name == saName {
							found = true
							break
						}
					}
				}
				if found != expectPresent {
					converged = false
					break
				}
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

// validateKubeconfigDestination rejects an issuance that names no destination, or two. Both
// --output/-o (a 0600 file) and --stdout are explicit choices on purpose: the removed fallback
// printed a bearer token to stdout for any caller who forgot the flag, which put it into
// terminal scrollback, shell history, pipes and CI logs. This check is pure; whether the named
// file can actually be written is settled separately by probeKubeconfigDestinationWritable.
func validateKubeconfigDestination(output string, stdout bool) error {
	if stdout && strings.TrimSpace(output) != "" {
		return fmt.Errorf("--stdout and --output/-o are mutually exclusive: " +
			"pass --output/-o <path> to write the kubeconfig to a file with 0600 permissions, " +
			"or --stdout alone to print it (the token then reaches terminal scrollback, shell " +
			"history and CI logs)")
	}
	if stdout || strings.TrimSpace(output) != "" {
		return nil
	}
	return fmt.Errorf("refusing to write a kubeconfig containing a bearer token to stdout: " +
		"pass --output/-o <path> to write it to a file with 0600 permissions, or --stdout to " +
		"print it explicitly (the token then reaches terminal scrollback, shell history and CI logs)")
}

// probeKubeconfigDestinationWritable proves the destination can actually receive the artifact.
// Without it, an unwritable path or a directory target would surface only from the write that
// runs after the token is minted, leaving a live credential that the caller has no way to fetch.
func probeKubeconfigDestinationWritable(path string) error {
	if info, err := os.Stat(path); err == nil && info.IsDir() {
		return fmt.Errorf("--output/-o %q is an existing directory; name the file to write instead", path)
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("--output/-o %q cannot be created: %w", path, err)
	}
	probe, err := os.CreateTemp(dir, ".kubeconfig-preflight-*")
	if err != nil {
		return fmt.Errorf("--output/-o %q is not writable: %w", path, err)
	}
	probePath := probe.Name()
	_ = probe.Close()
	_ = os.Remove(probePath)
	return nil
}

const minTokenRequestDuration = 10 * time.Minute

func validateTokenDurationBounds(duration, maxTTL time.Duration) error {
	if duration <= 0 {
		return fmt.Errorf("token duration must be positive, got %s", duration)
	}
	if duration < minTokenRequestDuration {
		return fmt.Errorf("token duration %s is below minimum Kubernetes TokenRequest lifetime of %s", duration, minTokenRequestDuration)
	}
	if maxTTL > 0 && duration > maxTTL {
		return fmt.Errorf("token duration %s exceeds maximum allowed %s", duration, maxTTL)
	}
	return nil
}

// preflightKubeconfigIssuance rejects an issuance that could not possibly be delivered before
// anything exists: no destination or two of them, a source kubeconfig whose TLS posture forbids
// the artifact, or a destination that cannot be written. Running TLS validation before creating
// parent directories ensures a refused command leaves neither credentials nor directories behind.
func (s *Service) preflightKubeconfigIssuance(output string, stdout, allowInsecure bool) error {
	if err := validateKubeconfigDestination(output, stdout); err != nil {
		return err
	}
	if err := s.preflightIssuanceTLS(allowInsecure); err != nil {
		return err
	}
	if !stdout {
		if err := probeKubeconfigDestinationWritable(output); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) emitKubeconfig(data []byte, output string, stdout bool, subject, namespace string, expiresAt time.Time) error {
	expStr := "unknown"
	if !expiresAt.IsZero() {
		expStr = expiresAt.UTC().Format(time.RFC3339)
	}
	if err := validateKubeconfigDestination(output, stdout); err != nil {
		return err
	}
	if stdout {
		_, _ = fmt.Fprintf(s.errOut(), "Warning: writing a kubeconfig containing a bearer token to stdout; terminal scrollback, shell history, screen sharing and CI logs can retain it — prefer --output/-o <path>\n")
		_, err := s.out().Write(data)
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintf(s.errOut(), "Issued kubeconfig for %s (namespace=%s, expiresAt=%s)\n", subject, namespace, expStr)
		return nil
	}
	if err := access.WriteKubeconfigFile(output, data); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(s.errOut(), "Wrote kubeconfig (0600) for %s (namespace=%s, expiresAt=%s) to %s\n", subject, namespace, expStr, output)
	return nil
}
