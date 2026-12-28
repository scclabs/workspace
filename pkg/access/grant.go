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
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	"github.com/scclabs/workspace/pkg/naming"
)

// GrantOptions configures creating or updating a Tier 2 tenant access grant.
type GrantOptions struct {
	Namespace            string
	Workspace            string
	Kind                 string
	Subject              string
	ExplicitSA           string
	Role                 string
	Description          string
	ExpiresAt            *time.Time
	AllowRoleChange      bool
	AllowSuspendedResume bool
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

func (c *Client) tenantSALabels(_, workspace, targetNS, role string) map[string]string {
	lbls := map[string]string{
		naming.LabelManagedBy:       naming.ManagedBy,
		naming.LabelIdentityTier:    naming.IdentityTierTenant,
		naming.LabelAccessNamespace: targetNS,
		naming.LabelAccessRole:      role,
	}
	if workspace != "" {
		lbls[naming.LabelWorkspace] = workspace
	}
	return lbls
}

func (c *Client) tenantRBLabels(workspace, targetNS, kind, role, shard string) map[string]string {
	lbls := map[string]string{
		naming.LabelManagedBy:       naming.ManagedBy,
		naming.LabelIdentityTier:    naming.IdentityTierTenant,
		naming.LabelGrantedByTier:   naming.IdentityTierPlatform,
		naming.LabelAccessNamespace: targetNS,
		naming.LabelSubjectKind:     kind,
		naming.LabelAccessRole:      role,
	}
	if workspace != "" {
		lbls[naming.LabelWorkspace] = workspace
	}
	if shard != "" {
		lbls[naming.LabelShard] = shard
	}
	return lbls
}

func isManagedTenantSA(sa *corev1.ServiceAccount) bool {
	return sa != nil &&
		sa.Name != defaultSAName &&
		sa.Labels[naming.LabelManagedBy] == naming.ManagedBy &&
		sa.Labels[naming.LabelIdentityTier] == naming.IdentityTierTenant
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
	validatedWS, shard, frozen, err := c.validateTargetNamespaceMeta(ctx, targetNS)
	if err != nil {
		return nil, err
	}
	if frozen {
		return nil, fmt.Errorf(
			"namespace %q access is frozen by Workspace suspension/expiry; "+
				"resume or extend the Workspace before granting access",
			targetNS,
		)
	}

	wsName := strings.TrimSpace(opts.Workspace)
	// SEC-12: Prevent callers from forging workspace.scclabs.dev/name on RoleBindings
	// or ServiceAccounts (which would detach them from Workspace deletion cleanup).
	if wsName != "" {
		if validatedWS == "" {
			return nil, fmt.Errorf(
				"namespace %q is a standalone namespace and cannot be labeled with workspace %q",
				targetNS, wsName,
			)
		}
		if wsName != validatedWS {
			return nil, fmt.Errorf("requested workspace %q does not match namespace %q owner %q", wsName, targetNS, validatedWS)
		}
	} else {
		wsName = validatedWS
	}
	if opts.ExpiresAt != nil && !c.now().Before(*opts.ExpiresAt) {
		return nil, fmt.Errorf("expiresAt %s must be in the future", opts.ExpiresAt.UTC().Format(time.RFC3339))
	}
	if kind != KindServiceAccount {
		return c.grantExternalSubject(
			ctx, targetNS, wsName, shard, kind, subject, role, clusterRole, opts.ExpiresAt, opts.AllowRoleChange,
		)
	}
	if err := c.ValidateAccountsNamespace(ctx); err != nil {
		return nil, err
	}
	return c.grantServiceAccount(
		ctx, targetNS, wsName, shard, subject, strings.TrimSpace(opts.ExplicitSA),
		role, clusterRole, opts.Description, opts.ExpiresAt, opts.AllowRoleChange, opts.AllowSuspendedResume,
	)
}

func (c *Client) grantExternalSubject(
	ctx context.Context,
	targetNS, wsName, shard, kind, subject, role, clusterRole string,
	expiresAt *time.Time,
	allowRoleChange bool,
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
			Labels:      c.tenantRBLabels(wsName, targetNS, kind, role, shard),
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
	if err := c.ensureRoleBinding(ctx, rb, allowRoleChange); err != nil {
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
	targetNS, wsName, shard, subject, explicitSA, role, clusterRole, description string,
	expiresAt *time.Time,
	allowRoleChange, allowSuspendedResume bool,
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
	if saName == defaultSAName || naming.IsManagedAgentSAName(saName) {
		return nil, fmt.Errorf("ServiceAccount name %q is reserved and cannot be managed as a tenant account", saName)
	}

	accNS := c.accountsNS()
	expStr := ""
	if expiresAt != nil {
		expStr = expiresAt.UTC().Format(time.RFC3339)
	}
	sa, existingSA, err := c.prepareTenantServiceAccount(
		ctx, accNS, saName, scope, targetNS, wsName, subject, role, description, expStr,
		allowRoleChange, allowSuspendedResume,
	)
	if err != nil {
		return nil, err
	}

	rbName := naming.TenantRoleBindingName(sa.Name)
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
			Labels:      c.tenantRBLabels(wsName, targetNS, KindServiceAccount, role, shard),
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
	if err := c.ensureRoleBinding(ctx, rb, allowRoleChange); err != nil {
		if existingSA == nil && sa != nil {
			delOpts := metav1.DeleteOptions{}
			if sa.UID != "" {
				uid := sa.UID
				delOpts.Preconditions = &metav1.Preconditions{UID: &uid}
			}
			_ = c.Kube.CoreV1().ServiceAccounts(accNS).Delete(ctx, sa.Name, delOpts)
		}
		return nil, fmt.Errorf("ensure RoleBinding %s/%s: %w", targetNS, rbName, err)
	}
	// Sync existing SA labels/annotations ONLY AFTER ensureRoleBinding succeeds so a
	// failed RoleBinding update never leaves ServiceAccount access-role diverged.
	if existingSA != nil {
		sa, err = c.syncExistingTenantSA(ctx, existingSA, accNS, wsName, targetNS, role, description, expStr)
		if err != nil {
			return nil, err
		}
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

func (c *Client) prepareTenantServiceAccount(
	ctx context.Context,
	accNS, saName, scope, targetNS, wsName, subject, role, description, expStr string,
	allowRoleChange, allowSuspendedResume bool,
) (*corev1.ServiceAccount, *corev1.ServiceAccount, error) {
	saClient := c.Kube.CoreV1().ServiceAccounts(accNS)
	existing, err := saClient.Get(ctx, saName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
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
		sa, createErr := saClient.Create(ctx, desired, metav1.CreateOptions{})
		if createErr != nil {
			return nil, nil, fmt.Errorf("create tenant ServiceAccount %s/%s: %w", accNS, saName, createErr)
		}
		return sa, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	err = validateExistingTenantSA(
		existing, accNS, saName, targetNS, wsName, subject, role, allowRoleChange, allowSuspendedResume,
	)
	if err != nil {
		return nil, nil, err
	}
	return existing, existing, nil
}

func validateExistingTenantSA(
	existing *corev1.ServiceAccount,
	accNS, saName, targetNS, wsName, subject, role string,
	allowRoleChange, allowSuspendedResume bool,
) error {
	if !isManagedTenantSA(existing) {
		return fmt.Errorf(
			"ServiceAccount %s/%s is not managed by %s (%s=%s, %s=%s required)",
			accNS, saName, naming.ManagedBy,
			naming.LabelManagedBy, naming.ManagedBy,
			naming.LabelIdentityTier, naming.IdentityTierTenant,
		)
	}
	if existingSub := existing.Annotations[naming.AnnotationSubject]; existingSub != "" && existingSub != subject {
		return fmt.Errorf(
			"ServiceAccount %s/%s already belongs to subject %q (requested %q)",
			accNS, saName, existingSub, subject,
		)
	}
	if wsName != "" && existing.Labels[naming.LabelWorkspace] != "" && existing.Labels[naming.LabelWorkspace] != wsName {
		return fmt.Errorf("ServiceAccount %s/%s belongs to Workspace %q, not %q",
			accNS, saName, existing.Labels[naming.LabelWorkspace], wsName)
	}
	if existingNS := existing.Labels[naming.LabelAccessNamespace]; existingNS != "" && existingNS != targetNS {
		return fmt.Errorf("ServiceAccount %s/%s belongs to namespace %q, not %q",
			accNS, saName, existingNS, targetNS)
	}
	if !allowSuspendedResume && existing.Annotations[naming.AnnotationSuspended] == valueTrue {
		return fmt.Errorf(
			"ServiceAccount %s/%s is suspended; run 'kubectl ws access resume' to restore access",
			accNS, saName,
		)
	}
	if existing.Annotations[naming.AnnotationAccessFrozen] == valueTrue {
		return fmt.Errorf(
			"ServiceAccount %s/%s is frozen due to Workspace expiry; extend Workspace.spec.expiresAt to restore access",
			accNS, saName,
		)
	}
	existingRole := existing.Labels[naming.LabelAccessRole]
	if !allowRoleChange && existingRole != "" && existingRole != role {
		return fmt.Errorf("account %s/%s already exists with role %q (requested %q); use set-role to change role",
			accNS, saName, existingRole, role)
	}
	return nil
}

func (c *Client) syncExistingTenantSA(
	ctx context.Context, existing *corev1.ServiceAccount, accNS, wsName, targetNS, role, description, expStr string,
) (*corev1.ServiceAccount, error) {
	needsUpdate := false
	updated := existing.DeepCopy()
	if updated.Labels == nil {
		updated.Labels = map[string]string{}
	}
	if updated.Labels[naming.LabelAccessNamespace] != targetNS {
		updated.Labels[naming.LabelAccessNamespace] = targetNS
		needsUpdate = true
	}
	if wsName != "" && updated.Labels[naming.LabelWorkspace] == "" {
		updated.Labels[naming.LabelWorkspace] = wsName
		needsUpdate = true
	}
	if role != "" && updated.Labels[naming.LabelAccessRole] != role {
		updated.Labels[naming.LabelAccessRole] = role
		needsUpdate = true
	}
	if updated.Annotations == nil {
		updated.Annotations = map[string]string{}
	}
	if description != "" && updated.Annotations[naming.AnnotationDescription] != description {
		updated.Annotations[naming.AnnotationDescription] = description
		needsUpdate = true
	}
	if expStr != "" {
		if updated.Annotations[naming.AnnotationExpiresAt] != expStr {
			updated.Annotations[naming.AnnotationExpiresAt] = expStr
			needsUpdate = true
		}
	} else if _, had := updated.Annotations[naming.AnnotationExpiresAt]; had {
		delete(updated.Annotations, naming.AnnotationExpiresAt)
		needsUpdate = true
	}
	if !needsUpdate {
		return existing, nil
	}
	return c.Kube.CoreV1().ServiceAccounts(accNS).Update(ctx, updated, metav1.UpdateOptions{})
}

func (c *Client) ensureRoleBinding(ctx context.Context, desired *rbacv1.RoleBinding, allowRoleChange bool) error {
	rbClient := c.Kube.RbacV1().RoleBindings(desired.Namespace)
	existing, err := rbClient.Get(ctx, desired.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = rbClient.Create(ctx, desired, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	if existing.Labels[naming.LabelManagedBy] != naming.ManagedBy {
		return fmt.Errorf(
			"RoleBinding %s/%s is not managed by %s (%s=%s required)",
			desired.Namespace, desired.Name, naming.ManagedBy, naming.LabelManagedBy, naming.ManagedBy,
		)
	}
	if existing.Annotations[naming.AnnotationAccessFrozen] == valueTrue {
		return fmt.Errorf(
			"RoleBinding %s/%s is frozen due to Workspace expiry; extend Workspace.spec.expiresAt to restore access",
			desired.Namespace, desired.Name,
		)
	}
	// CON-06: Match SA role-change protection symmetrically for external subjects
	// unless caller explicitly authorized role updates (e.g. set-role).
	if existing.RoleRef != desired.RoleRef {
		if !allowRoleChange {
			existingRole := existing.Labels[naming.LabelAccessRole]
			if existingRole == "" {
				existingRole = existing.RoleRef.Name
			}
			desiredRole := desired.Labels[naming.LabelAccessRole]
			if desiredRole == "" {
				desiredRole = desired.RoleRef.Name
			}
			return fmt.Errorf("RoleBinding %s/%s already exists with role %q (requested %q); use set-role to change role",
				desired.Namespace, desired.Name, existingRole, desiredRole)
		}
		delOpts := metav1.DeleteOptions{}
		if existing.UID != "" {
			uid := existing.UID
			delOpts.Preconditions = &metav1.Preconditions{UID: &uid}
		}
		if err := rbClient.Delete(ctx, desired.Name, delOpts); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		if _, err = rbClient.Create(ctx, desired, metav1.CreateOptions{}); err != nil {
			// Best-effort rollback of the previous binding if recreating failed.
			restore := existing.DeepCopy()
			restore.ResourceVersion = ""
			restore.UID = ""
			_, _ = rbClient.Create(ctx, restore, metav1.CreateOptions{})
			return err
		}
		return nil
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
	if _, wantExp := desired.Annotations[naming.AnnotationExpiresAt]; !wantExp {
		delete(updated.Annotations, naming.AnnotationExpiresAt)
	}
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

	if explicitName != "" {
		if err := ValidateDNSLabel(explicitName); err != nil {
			return nil, err
		}
		sa, err := saClient.Get(ctx, explicitName, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		if err := validateTenantSAScope(sa, workspace, targetNS); err != nil {
			return nil, err
		}
		return sa, nil
	}

	var firstScopeErr error
	candidates := tenantSACandidates(workspace, targetNS, subjectOrName)
	for _, name := range candidates {
		sa, err := saClient.Get(ctx, name, metav1.GetOptions{})
		if err == nil {
			if scopeErr := validateTenantSAScope(sa, workspace, targetNS); scopeErr != nil {
				if firstScopeErr == nil {
					firstScopeErr = scopeErr
				}
				continue
			}
			return sa, nil
		}
		if !apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("get ServiceAccount %s/%s: %w", accNS, name, err)
		}
	}

	subject := strings.TrimSpace(subjectOrName)
	if subject != "" {
		sel, selErr := labels.ValidatedSelectorFromSet(labels.Set{
			naming.LabelManagedBy:    naming.ManagedBy,
			naming.LabelIdentityTier: naming.IdentityTierTenant,
		})
		if selErr == nil {
			saList, listErr := saClient.List(ctx, metav1.ListOptions{LabelSelector: sel.String()})
			if listErr != nil && !apierrors.IsForbidden(listErr) {
				return nil, fmt.Errorf("list ServiceAccounts in %s: %w", accNS, listErr)
			}
			if listErr == nil {
				var matches []*corev1.ServiceAccount
				for i := range saList.Items {
					cand := &saList.Items[i]
					if validateTenantSAScope(cand, workspace, targetNS) != nil {
						continue
					}
					if strings.TrimSpace(cand.Annotations[naming.AnnotationSubject]) == subject {
						matches = append(matches, cand)
					}
				}
				if len(matches) == 1 {
					return matches[0], nil
				}
				if len(matches) > 1 {
					names := make([]string, 0, len(matches))
					for _, m := range matches {
						names = append(names, m.Name)
					}
					slices.Sort(names)
					return nil, fmt.Errorf(
						"multiple tenant ServiceAccounts match subject %q in %s (%s); pass --name explicitly",
						subjectOrName, accNS, strings.Join(names, ", "),
					)
				}
			}
		}
	}

	if firstScopeErr != nil {
		return nil, firstScopeErr
	}
	return nil, fmt.Errorf("tenant ServiceAccount for subject %q not found in %s", subjectOrName, accNS)
}

func validateTenantSAScope(sa *corev1.ServiceAccount, workspace, targetNS string) error {
	if !isManagedTenantSA(sa) {
		return fmt.Errorf(
			"ServiceAccount %s/%s is not managed by %s tenant identity",
			sa.Namespace, sa.Name, naming.ManagedBy,
		)
	}
	saWS := sa.Labels[naming.LabelWorkspace]
	saNS := sa.Labels[naming.LabelAccessNamespace]
	if workspace != "" && saWS != "" && saWS != workspace {
		return fmt.Errorf("ServiceAccount %s/%s belongs to Workspace %q, not %q",
			sa.Namespace, sa.Name, saWS, workspace)
	}
	if targetNS != "" && saNS != "" && saNS != targetNS {
		return fmt.Errorf("ServiceAccount %s/%s belongs to namespace %q, not %q",
			sa.Namespace, sa.Name, saNS, targetNS)
	}
	if (targetNS != "" && saNS == targetNS) || (workspace != "" && saWS == workspace) {
		return nil
	}
	if workspace != "" && saWS == "" && targetNS == "" {
		return fmt.Errorf("ServiceAccount %s/%s belongs to Workspace %q, not %q",
			sa.Namespace, sa.Name, saWS, workspace)
	}
	if targetNS != "" && saNS == "" && workspace == "" {
		return fmt.Errorf("ServiceAccount %s/%s belongs to namespace %q, not %q",
			sa.Namespace, sa.Name, saNS, targetNS)
	}
	return fmt.Errorf("ServiceAccount %s/%s has no matching workspace or namespace scope", sa.Namespace, sa.Name)
}

func tenantSACandidates(workspace, targetNS, subjectOrName string) []string {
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
	}
	if dnsLabelRe.MatchString(subjectOrName) && len(subjectOrName) <= 63 && !slices.Contains(candidates, subjectOrName) {
		candidates = append(candidates, subjectOrName)
	}
	return candidates
}

// Revoke rotates the ServiceAccount UID to immediately invalidate all prior JWTs.
func (c *Client) Revoke(ctx context.Context, saName string) (*corev1.ServiceAccount, types.UID, error) {
	sa, err := c.Kube.CoreV1().ServiceAccounts(c.accountsNS()).Get(ctx, saName, metav1.GetOptions{})
	if err != nil {
		return nil, "", fmt.Errorf("get ServiceAccount %s/%s: %w", c.accountsNS(), saName, err)
	}
	if !isManagedTenantSA(sa) {
		return nil, "", fmt.Errorf(
			"ServiceAccount %s/%s is not managed by %s tenant identity",
			c.accountsNS(), saName, naming.ManagedBy,
		)
	}
	return RotateServiceAccountUID(ctx, NewKubeSAStore(c.Kube), c.accountsNS(), saName, RotateOptions{})
}

// DeleteExternalSubject removes a managed OIDC User or Group RoleBinding from targetNS.
func (c *Client) DeleteExternalSubject(ctx context.Context, targetNS, kind, subject string) error {
	if strings.TrimSpace(kind) == "" {
		return fmt.Errorf("subject kind is required (User or Group)")
	}
	k, err := NormalizeKind(kind)
	if err != nil {
		return err
	}
	if k == KindServiceAccount {
		return fmt.Errorf("DeleteExternalSubject only supports User or Group subjects, got %q", k)
	}
	subject = strings.TrimSpace(subject)
	targetNS = strings.TrimSpace(targetNS)
	if targetNS == "" {
		return fmt.Errorf("target namespace is required")
	}
	if err := ValidateSubject(k, subject); err != nil {
		return err
	}
	if naming.IsReservedNamespace(targetNS, c.platformNS(), c.accountsNS(), c.managersNS()) {
		return fmt.Errorf("namespace %q is reserved by the platform", targetNS)
	}
	rbName := naming.ExternalSubjectRoleBindingName(k, subject)
	rbClient := c.Kube.RbacV1().RoleBindings(targetNS)
	existing, err := rbClient.Get(ctx, rbName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if existing.Labels[naming.LabelManagedBy] != naming.ManagedBy {
		return fmt.Errorf("RoleBinding %s/%s is not managed by %s", targetNS, rbName, naming.ManagedBy)
	}
	err = rbClient.Delete(ctx, rbName, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

func subjectRecordFromSA(sa *corev1.ServiceAccount, now time.Time) SubjectRecord {
	status := StatusActive
	if sa.Annotations[naming.AnnotationSuspended] == valueTrue {
		status = StatusSuspended
	} else if sa.Annotations[naming.AnnotationAccessFrozen] == valueTrue {
		status = StatusFrozen
	} else if exp := sa.Annotations[naming.AnnotationExpiresAt]; exp != "" {
		if t, parseErr := time.Parse(time.RFC3339, exp); parseErr == nil && !now.Before(t) {
			status = StatusExpired
		}
	}
	return SubjectRecord{
		Name:                 sa.Name,
		Kind:                 KindServiceAccount,
		Subject:              sa.Annotations[naming.AnnotationSubject],
		Namespace:            sa.Labels[naming.LabelAccessNamespace],
		Workspace:            sa.Labels[naming.LabelWorkspace],
		Role:                 sa.Labels[naming.LabelAccessRole],
		Status:               status,
		ServiceAccount:       sa.Name,
		RoleBinding:          naming.TenantRoleBindingName(sa.Name),
		RevocationGeneration: ParseGeneration(sa.Annotations[naming.AnnotationRevocationGeneration]),
		LastIssuedAt:         sa.Annotations[naming.AnnotationLastIssuedAt],
		LastExpiresAt:        sa.Annotations[naming.AnnotationLastExpiresAt],
		ExpiresAt:            sa.Annotations[naming.AnnotationExpiresAt],
		CreatedAt:            sa.CreationTimestamp.Time,
	}
}

// List returns all managed Tier 2 subjects (both ServiceAccounts in accountsNS and OIDC
// User/Group RoleBindings in targetNS, or across all namespaces when targetNS is empty).
func (c *Client) List(ctx context.Context, workspace, targetNS string) ([]SubjectRecord, error) {
	selSet := labels.Set{
		naming.LabelManagedBy:    naming.ManagedBy,
		naming.LabelIdentityTier: naming.IdentityTierTenant,
	}
	if targetNS != "" {
		// Match by access-namespace when known so pre-adoption standalone SAs (without
		// workspace.scclabs.dev/name) in an adopted Workspace's namespace remain visible.
		selSet[naming.LabelAccessNamespace] = targetNS
	} else if workspace != "" {
		selSet[naming.LabelWorkspace] = workspace
	}
	sel, err := labels.ValidatedSelectorFromSet(selSet)
	if err != nil {
		return nil, fmt.Errorf("build label selector: %w", err)
	}

	saList, err := c.Kube.CoreV1().ServiceAccounts(c.accountsNS()).List(ctx, metav1.ListOptions{
		LabelSelector: sel.String(),
	})
	if err != nil {
		return nil, err
	}

	now := c.now()
	records := make([]SubjectRecord, 0, len(saList.Items))
	for i := range saList.Items {
		sa := &saList.Items[i]
		if workspace != "" && sa.Labels[naming.LabelWorkspace] != "" && sa.Labels[naming.LabelWorkspace] != workspace {
			continue
		}
		records = append(records, subjectRecordFromSA(sa, now))
	}

	rbSelSet := labels.Set{
		naming.LabelManagedBy: naming.ManagedBy,
	}
	if targetNS == "" && workspace != "" {
		rbSelSet[naming.LabelWorkspace] = workspace
	}
	rbSel, err := labels.ValidatedSelectorFromSet(rbSelSet)
	if err != nil {
		return nil, fmt.Errorf("build rolebinding selector: %w", err)
	}
	rbList, rbErr := c.Kube.RbacV1().RoleBindings(targetNS).List(ctx, metav1.ListOptions{
		LabelSelector: rbSel.String(),
	})
	if rbErr != nil {
		return nil, rbErr
	}
	for i := range rbList.Items {
		rb := &rbList.Items[i]
		if workspace != "" && rb.Labels[naming.LabelWorkspace] != "" && rb.Labels[naming.LabelWorkspace] != workspace {
			continue
		}
		kind := rb.Labels[naming.LabelSubjectKind]
		if kind != KindUser && kind != KindGroup {
			continue
		}
		subj := rb.Annotations[naming.AnnotationSubject]
		if subj == "" && len(rb.Subjects) > 0 {
			subj = rb.Subjects[0].Name
		}
		status := StatusActive
		if rb.Annotations[naming.AnnotationAccessFrozen] == valueTrue {
			status = StatusFrozen
		} else if exp := rb.Annotations[naming.AnnotationExpiresAt]; exp != "" {
			if t, parseErr := time.Parse(time.RFC3339, exp); parseErr == nil && !now.Before(t) {
				status = StatusExpired
			}
		}
		records = append(records, SubjectRecord{
			Name:        rb.Name,
			Kind:        kind,
			Subject:     subj,
			Namespace:   rb.Namespace,
			Workspace:   rb.Labels[naming.LabelWorkspace],
			Role:        rb.Labels[naming.LabelAccessRole],
			Status:      status,
			RoleBinding: rb.Name,
			ExpiresAt:   rb.Annotations[naming.AnnotationExpiresAt],
			CreatedAt:   rb.CreationTimestamp.Time,
		})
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
