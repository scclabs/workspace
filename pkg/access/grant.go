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

package access

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/scclabs/workspace/pkg/naming"
)

// GrantOptions configures creating or updating a Tier 2 tenant access grant.
type GrantOptions struct {
	Namespace   string
	Workspace   string
	Kind        string
	Subject     string
	ExplicitSA  string
	Role        string
	Description string
	ExpiresAt   *time.Time
}

// SubjectRecord describes one reconciled native Tier 2 access subject.
type SubjectRecord struct {
	Name                 string
	Kind                 string
	Subject              string
	Namespace            string
	Workspace            string
	Role                 string
	Status               string
	ServiceAccount       string
	RoleBinding          string
	RevocationGeneration int64
	LastIssuedAt         string
	LastExpiresAt        string
	ExpiresAt            string
	CreatedAt            time.Time
}

func (c *Client) tenantSALabels(scope, workspace, targetNS, role string) map[string]string {
	lbls := map[string]string{
		naming.LabelManagedBy:       naming.ManagedBy,
		naming.LabelIdentityTier:    naming.IdentityTierTenant,
		naming.LabelAccessNamespace: targetNS,
		naming.LabelAccessRole:      role,
	}
	if workspace != "" {
		lbls[naming.LabelWorkspace] = workspace
	} else if scope != "" {
		lbls[naming.LabelWorkspace] = scope
	}
	return lbls
}

func (c *Client) tenantRBLabels(workspace, targetNS, kind, role string) map[string]string {
	lbls := map[string]string{
		naming.LabelManagedBy:       naming.ManagedBy,
		naming.LabelIdentityTier:    naming.IdentityTierTenant,
		naming.LabelAccessNamespace: targetNS,
		naming.LabelSubjectKind:     kind,
		naming.LabelAccessRole:      role,
	}
	if workspace != "" {
		lbls[naming.LabelWorkspace] = workspace
	}
	return lbls
}

// Grant provisions a Tier 2 ServiceAccount (when Kind==ServiceAccount) and its scoped
// RoleBinding inside opts.Namespace. For OIDC User/Group subjects, only the RoleBinding is created.
func (c *Client) Grant(ctx context.Context, opts GrantOptions) (*SubjectRecord, error) {
	kind, err := NormalizeKind(opts.Kind)
	if err != nil {
		return nil, err
	}
	subject := strings.TrimSpace(opts.Subject)
	if err := ValidateSubject(kind, subject); err != nil {
		return nil, err
	}
	role := strings.TrimSpace(opts.Role)
	if role == "" {
		role = naming.AccessRoleRunner
	}
	clusterRole, ok := naming.AccessRoleClusterRole(role)
	if !ok {
		return nil, fmt.Errorf("invalid role %q: must be one of runner, edit, admin, view", role)
	}
	targetNS := strings.TrimSpace(opts.Namespace)
	validatedWS, err := c.ValidateTargetNamespace(ctx, targetNS)
	if err != nil {
		return nil, err
	}

	wsName := strings.TrimSpace(opts.Workspace)
	if wsName == "" {
		wsName = validatedWS
	}
	if kind != KindServiceAccount {
		return c.grantExternalSubject(ctx, targetNS, wsName, kind, subject, role, clusterRole, opts.ExpiresAt)
	}
	return c.grantServiceAccount(
		ctx, targetNS, wsName, subject, strings.TrimSpace(opts.ExplicitSA),
		role, clusterRole, opts.Description, opts.ExpiresAt,
	)
}

func (c *Client) grantExternalSubject(
	ctx context.Context,
	targetNS, wsName, kind, subject, role, clusterRole string,
	expiresAt *time.Time,
) (*SubjectRecord, error) {
	rbName := naming.ExternalSubjectRoleBindingName(kind, subject)
	anns := map[string]string{
		naming.AnnotationSubject: subject,
	}
	expStr := ""
	if expiresAt != nil {
		expStr = expiresAt.UTC().Format(time.RFC3339)
		anns[naming.AnnotationExpiresAt] = expStr
	}
	rb := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:        rbName,
			Namespace:   targetNS,
			Labels:      c.tenantRBLabels(wsName, targetNS, kind, role),
			Annotations: anns,
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     clusterRole,
		},
		Subjects: []rbacv1.Subject{{
			APIGroup: rbacv1.GroupName,
			Kind:     kind,
			Name:     subject,
		}},
	}
	if err := c.ensureRoleBinding(ctx, rb); err != nil {
		return nil, fmt.Errorf("ensure RoleBinding %s/%s: %w", targetNS, rbName, err)
	}
	return &SubjectRecord{
		Name:        rbName,
		Kind:        kind,
		Subject:     subject,
		Namespace:   targetNS,
		Workspace:   wsName,
		Role:        role,
		Status:      StatusActive,
		RoleBinding: rbName,
		ExpiresAt:   expStr,
	}, nil
}

func (c *Client) grantServiceAccount(
	ctx context.Context,
	targetNS, wsName, subject, explicitSA, role, clusterRole, description string,
	expiresAt *time.Time,
) (*SubjectRecord, error) {
	scope := wsName
	if scope == "" {
		scope = targetNS
	}
	saName := explicitSA
	if saName == "" {
		saName = naming.TenantServiceAccountName(scope, subject)
	}
	if err := ValidateDNSLabel(saName); err != nil {
		return nil, err
	}

	accNS := c.accountsNS()
	saClient := c.Kube.CoreV1().ServiceAccounts(accNS)
	existing, err := saClient.Get(ctx, saName, metav1.GetOptions{})
	var sa *corev1.ServiceAccount
	expStr := ""
	if expiresAt != nil {
		expStr = expiresAt.UTC().Format(time.RFC3339)
	}
	switch {
	case err == nil:
		if existingSub := existing.Annotations[naming.AnnotationSubject]; existingSub != "" && existingSub != subject {
			return nil, fmt.Errorf(
				"ServiceAccount %s/%s already belongs to subject %q (requested %q)",
				accNS, saName, existingSub, subject,
			)
		}
		if wsName != "" && existing.Labels[naming.LabelWorkspace] != "" && existing.Labels[naming.LabelWorkspace] != wsName {
			return nil, fmt.Errorf("ServiceAccount %s/%s belongs to Workspace %q, not %q",
				accNS, saName, existing.Labels[naming.LabelWorkspace], wsName)
		}
		if existingNS := existing.Labels[naming.LabelAccessNamespace]; existingNS != "" && existingNS != targetNS {
			return nil, fmt.Errorf("ServiceAccount %s/%s belongs to namespace %q, not %q",
				accNS, saName, existingNS, targetNS)
		}
		if existingRole := existing.Labels[naming.LabelAccessRole]; existingRole != "" && existingRole != role {
			return nil, fmt.Errorf("account %s/%s already exists with role %q (requested %q); use set-role to change role",
				accNS, saName, existingRole, role)
		}
		sa = existing
		needsUpdate := false
		updated := existing.DeepCopy()
		if updated.Labels == nil {
			updated.Labels = map[string]string{}
		}
		if updated.Labels[naming.LabelAccessNamespace] != targetNS {
			updated.Labels[naming.LabelAccessNamespace] = targetNS
			needsUpdate = true
		}
		if updated.Annotations == nil {
			updated.Annotations = map[string]string{}
		}
		if description != "" && updated.Annotations[naming.AnnotationDescription] != description {
			updated.Annotations[naming.AnnotationDescription] = description
			needsUpdate = true
		}
		if expStr != "" && updated.Annotations[naming.AnnotationExpiresAt] != expStr {
			updated.Annotations[naming.AnnotationExpiresAt] = expStr
			needsUpdate = true
		}
		if needsUpdate {
			if sa, err = saClient.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
				return nil, err
			}
		}
	case apierrors.IsNotFound(err):
		automount := false
		anns := map[string]string{
			naming.AnnotationSubject:              subject,
			naming.AnnotationRevocationGeneration: "0",
		}
		if description != "" {
			anns[naming.AnnotationDescription] = description
		}
		if expStr != "" {
			anns[naming.AnnotationExpiresAt] = expStr
		}
		desired := &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:        saName,
				Namespace:   accNS,
				Labels:      c.tenantSALabels(scope, wsName, targetNS, role),
				Annotations: anns,
			},
			AutomountServiceAccountToken: &automount,
		}
		if sa, err = saClient.Create(ctx, desired, metav1.CreateOptions{}); err != nil {
			return nil, fmt.Errorf("create tenant ServiceAccount %s/%s: %w", accNS, saName, err)
		}
	default:
		return nil, err
	}

	rbName := roleBindingNameForSA(sa, scope)
	rbAnns := map[string]string{
		naming.AnnotationSubject: subject,
	}
	if expStr != "" {
		rbAnns[naming.AnnotationExpiresAt] = expStr
	}
	rb := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:        rbName,
			Namespace:   targetNS,
			Labels:      c.tenantRBLabels(wsName, targetNS, KindServiceAccount, role),
			Annotations: rbAnns,
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     clusterRole,
		},
		Subjects: []rbacv1.Subject{{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      sa.Name,
			Namespace: accNS,
		}},
	}
	if err := c.ensureRoleBinding(ctx, rb); err != nil {
		return nil, fmt.Errorf("ensure RoleBinding %s/%s: %w", targetNS, rbName, err)
	}
	return &SubjectRecord{
		Name:                 sa.Name,
		Kind:                 KindServiceAccount,
		Subject:              subject,
		Namespace:            targetNS,
		Workspace:            wsName,
		Role:                 role,
		Status:               StatusActive,
		ServiceAccount:       sa.Name,
		RoleBinding:          rbName,
		RevocationGeneration: ParseGeneration(sa.Annotations[naming.AnnotationRevocationGeneration]),
		ExpiresAt:            expStr,
		CreatedAt:            sa.CreationTimestamp.Time,
	}, nil
}

func roleBindingNameForSA(sa *corev1.ServiceAccount, scope string) string {
	if scope != "" && sa.Name == naming.LegacyTenantServiceAccountName(scope) {
		return naming.LegacyTenantRoleBindingName(scope)
	}
	return naming.TenantRoleBindingName(sa.Name)
}

func (c *Client) ensureRoleBinding(ctx context.Context, desired *rbacv1.RoleBinding) error {
	rbClient := c.Kube.RbacV1().RoleBindings(desired.Namespace)
	existing, err := rbClient.Get(ctx, desired.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = rbClient.Create(ctx, desired, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	// RoleBinding.RoleRef is immutable in Kubernetes; recreate when it changes.
	if existing.RoleRef != desired.RoleRef {
		if err := rbClient.Delete(ctx, desired.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		_, err = rbClient.Create(ctx, desired, metav1.CreateOptions{})
		return err
	}
	updated := existing.DeepCopy()
	if updated.Labels == nil {
		updated.Labels = map[string]string{}
	}
	maps.Copy(updated.Labels, desired.Labels)
	if updated.Annotations == nil {
		updated.Annotations = map[string]string{}
	}
	maps.Copy(updated.Annotations, desired.Annotations)
	updated.Subjects = desired.Subjects
	_, err = rbClient.Update(ctx, updated, metav1.UpdateOptions{})
	return err
}

// ResolveServiceAccount finds a managed Tier 2 ServiceAccount scoped to targetNS or workspace.
func (c *Client) ResolveServiceAccount(
	ctx context.Context, workspace, targetNS, subjectOrName, explicitName string,
) (*corev1.ServiceAccount, error) {
	accNS := c.accountsNS()
	saClient := c.Kube.CoreV1().ServiceAccounts(accNS)
	matchesScope := func(sa *corev1.ServiceAccount) error {
		if workspace != "" && sa.Labels[naming.LabelWorkspace] == workspace {
			return nil
		}
		if targetNS != "" && sa.Labels[naming.LabelAccessNamespace] == targetNS {
			return nil
		}
		if workspace != "" {
			return fmt.Errorf("ServiceAccount %s/%s belongs to Workspace %q, not %q",
				sa.Namespace, sa.Name, sa.Labels[naming.LabelWorkspace], workspace)
		}
		return fmt.Errorf("ServiceAccount %s/%s belongs to namespace %q, not %q",
			sa.Namespace, sa.Name, sa.Labels[naming.LabelAccessNamespace], targetNS)
	}

	if explicitName != "" {
		if err := ValidateDNSLabel(explicitName); err != nil {
			return nil, err
		}
		sa, err := saClient.Get(ctx, explicitName, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		if err := matchesScope(sa); err != nil {
			return nil, err
		}
		return sa, nil
	}

	candidates := make([]string, 0, 4)
	if workspace != "" {
		if n := naming.TenantServiceAccountName(workspace, subjectOrName); n != "" {
			candidates = append(candidates, n)
		}
	}
	if targetNS != "" {
		if n := naming.TenantServiceAccountName(targetNS, subjectOrName); n != "" && !slices.Contains(candidates, n) {
			candidates = append(candidates, n)
		}
		if n := naming.NamespaceAccountName(targetNS, subjectOrName); n != "" && !slices.Contains(candidates, n) {
			candidates = append(candidates, n)
		}
	}
	if dnsLabelRe.MatchString(subjectOrName) && len(subjectOrName) <= 63 && !slices.Contains(candidates, subjectOrName) {
		candidates = append(candidates, subjectOrName)
	}
	for _, name := range candidates {
		sa, err := saClient.Get(ctx, name, metav1.GetOptions{})
		if err == nil {
			if scopeErr := matchesScope(sa); scopeErr != nil {
				return nil, scopeErr
			}
			return sa, nil
		}
	}
	return nil, fmt.Errorf("tenant ServiceAccount for subject %q not found in %s", subjectOrName, accNS)
}

// Revoke rotates the ServiceAccount UID to immediately invalidate all prior JWTs.
func (c *Client) Revoke(ctx context.Context, saName string) (*corev1.ServiceAccount, types.UID, error) {
	return RotateServiceAccountUID(ctx, NewKubeSAStore(c.Kube), c.accountsNS(), saName, RotateOptions{})
}

// DeleteExternalSubject removes an OIDC User or Group RoleBinding from targetNS.
func (c *Client) DeleteExternalSubject(ctx context.Context, targetNS, kind, subject string) error {
	k, err := NormalizeKind(kind)
	if err != nil {
		return err
	}
	rbName := naming.ExternalSubjectRoleBindingName(k, subject)
	err = c.Kube.RbacV1().RoleBindings(targetNS).Delete(ctx, rbName, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// List returns all managed Tier 2 subjects (both ServiceAccounts in accountsNS and OIDC
// User/Group RoleBindings in targetNS when targetNS is specified).
func (c *Client) List(ctx context.Context, workspace, targetNS string) ([]SubjectRecord, error) {
	sel := fmt.Sprintf("%s=%s,%s=%s",
		naming.LabelManagedBy, naming.ManagedBy,
		naming.LabelIdentityTier, naming.IdentityTierTenant)
	if workspace != "" {
		sel += fmt.Sprintf(",%s=%s", naming.LabelWorkspace, workspace)
	} else if targetNS != "" {
		sel += fmt.Sprintf(",%s=%s", naming.LabelAccessNamespace, targetNS)
	}

	saList, err := c.Kube.CoreV1().ServiceAccounts(c.accountsNS()).List(ctx, metav1.ListOptions{
		LabelSelector: sel,
	})
	if err != nil {
		return nil, err
	}

	now := c.now()
	records := make([]SubjectRecord, 0, len(saList.Items))
	for i := range saList.Items {
		sa := &saList.Items[i]
		status := StatusActive
		if sa.Annotations[naming.AnnotationSuspended] == valueTrue {
			status = StatusSuspended
		} else if exp := sa.Annotations[naming.AnnotationExpiresAt]; exp != "" {
			if t, parseErr := time.Parse(time.RFC3339, exp); parseErr == nil && !now.Before(t) {
				status = StatusExpired
			}
		}
		records = append(records, SubjectRecord{
			Name:                 sa.Name,
			Kind:                 KindServiceAccount,
			Subject:              sa.Annotations[naming.AnnotationSubject],
			Namespace:            sa.Labels[naming.LabelAccessNamespace],
			Workspace:            sa.Labels[naming.LabelWorkspace],
			Role:                 sa.Labels[naming.LabelAccessRole],
			Status:               status,
			ServiceAccount:       sa.Name,
			RevocationGeneration: ParseGeneration(sa.Annotations[naming.AnnotationRevocationGeneration]),
			LastIssuedAt:         sa.Annotations[naming.AnnotationLastIssuedAt],
			LastExpiresAt:        sa.Annotations[naming.AnnotationLastExpiresAt],
			ExpiresAt:            sa.Annotations[naming.AnnotationExpiresAt],
			CreatedAt:            sa.CreationTimestamp.Time,
		})
	}

	if targetNS != "" {
		rbList, rbErr := c.Kube.RbacV1().RoleBindings(targetNS).List(ctx, metav1.ListOptions{
			LabelSelector: fmt.Sprintf("%s=%s", naming.LabelManagedBy, naming.ManagedBy),
		})
		if rbErr != nil {
			return nil, rbErr
		}
		for i := range rbList.Items {
			rb := &rbList.Items[i]
			kind := rb.Labels[naming.LabelSubjectKind]
			if kind != KindUser && kind != KindGroup {
				continue
			}
			subj := rb.Annotations[naming.AnnotationSubject]
			if subj == "" && len(rb.Subjects) > 0 {
				subj = rb.Subjects[0].Name
			}
			status := StatusActive
			exp := rb.Annotations[naming.AnnotationExpiresAt]
			if exp != "" {
				if t, parseErr := time.Parse(time.RFC3339, exp); parseErr == nil && !now.Before(t) {
					status = StatusExpired
				}
			}
			records = append(records, SubjectRecord{
				Name:        rb.Name,
				Kind:        kind,
				Subject:     subj,
				Namespace:   targetNS,
				Workspace:   rb.Labels[naming.LabelWorkspace],
				Role:        rb.Labels[naming.LabelAccessRole],
				Status:      status,
				RoleBinding: rb.Name,
				ExpiresAt:   exp,
				CreatedAt:   rb.CreationTimestamp.Time,
			})
		}
	}

	slices.SortFunc(records, func(a, b SubjectRecord) int {
		if c := strings.Compare(a.Workspace, b.Workspace); c != 0 {
			return c
		}
		if c := strings.Compare(a.Namespace, b.Namespace); c != 0 {
			return c
		}
		if c := strings.Compare(a.Kind, b.Kind); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	return records, nil
}
