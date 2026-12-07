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
	"io"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

var saSubjectNameRe = regexp.MustCompile(`^[a-z0-9]([-a-z0-9._]*[a-z0-9])?$`)

func normalizeSubjectKind(raw string) (string, error) {
	k := strings.TrimSpace(raw)
	if k == "" {
		return v1.AccessSubjectKindServiceAccount, nil
	}
	switch k {
	case v1.AccessSubjectKindServiceAccount, v1.AccessSubjectKindUser, v1.AccessSubjectKindGroup:
		return k, nil
	default:
		return "", fmt.Errorf("invalid subject kind %q: must be one of %s, %s, %s",
			raw, v1.AccessSubjectKindServiceAccount, v1.AccessSubjectKindUser, v1.AccessSubjectKindGroup)
	}
}

func validateNamespaceAccessSubject(kind, name string) error {
	if name == "" {
		return errors.New("tenant account subject is required")
	}
	if kind == v1.AccessSubjectKindServiceAccount {
		if len(name) > 63 || !saSubjectNameRe.MatchString(name) {
			return fmt.Errorf("invalid ServiceAccount subject %q: must be <= 63 chars matching ^[a-z0-9]([-a-z0-9._]*[a-z0-9])?$", name)
		}
		return nil
	}
	if len(name) > 253 {
		return fmt.Errorf("invalid %s subject %q: must be at most 253 characters", kind, name)
	}
	if strings.HasPrefix(name, "system:") {
		return fmt.Errorf("invalid %s subject %q: names starting with reserved 'system:' prefix are forbidden", kind, name)
	}
	for _, r := range name {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("invalid %s subject %q: must not contain whitespace or control characters", kind, name)
		}
	}
	return nil
}

func parseAccessExpiration(expiresAtRaw string, ttl time.Duration, now time.Time) (*metav1.Time, error) {
	raw := strings.TrimSpace(expiresAtRaw)
	if raw != "" && ttl != 0 {
		return nil, errors.New("specify either --expires-at or --ttl, not both")
	}
	if ttl < 0 {
		return nil, fmt.Errorf("--ttl must be positive, got %s", ttl)
	}
	if ttl > 0 {
		t := metav1.NewTime(now.UTC().Add(ttl))
		return &t, nil
	}
	if raw == "" {
		return nil, nil
	}
	parsed, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return nil, fmt.Errorf("invalid --expires-at timestamp %q: must be RFC3339 (e.g. 2026-12-31T23:59:59Z): %w", raw, err)
	}
	t := metav1.NewTime(parsed.UTC())
	return &t, nil
}

func effectiveSubjectKind(kind string) string {
	if kind == "" {
		return v1.AccessSubjectKindServiceAccount
	}
	return kind
}

func findSubjectIndex(subjects []v1.NamespaceAccessSubject, kind, name string) (int, error) {
	wantKind := strings.TrimSpace(kind)
	if wantKind != "" {
		normKind, err := normalizeSubjectKind(wantKind)
		if err != nil {
			return -1, err
		}
		for i := range subjects {
			if effectiveSubjectKind(subjects[i].Kind) == normKind && subjects[i].Name == name {
				return i, nil
			}
		}
		return -1, nil
	}
	match := -1
	for i := range subjects {
		if subjects[i].Name != name {
			continue
		}
		if match >= 0 {
			return -1, fmt.Errorf("subject %q matches multiple kinds; specify --kind (%s, %s, or %s)",
				name, v1.AccessSubjectKindServiceAccount, v1.AccessSubjectKindUser, v1.AccessSubjectKindGroup)
		}
		match = i
	}
	return match, nil
}

func observedRevokeNonce(na *v1.NamespaceAccess, kind, subject string) int64 {
	wantKind := effectiveSubjectKind(kind)
	for i := range na.Status.Accounts {
		if effectiveSubjectKind(na.Status.Accounts[i].Kind) == wantKind && na.Status.Accounts[i].Name == subject {
			return na.Status.Accounts[i].ObservedRevokeNonce
		}
	}
	return 0
}

func effectiveSubjectState(sub v1.NamespaceAccessSubject, now time.Time) string {
	if sub.ExpiresAt != nil && !sub.ExpiresAt.IsZero() && !now.Before(sub.ExpiresAt.Time) {
		return statusExpired
	}
	if sub.Suspended {
		return statusSuspended
	}
	return statusActive
}

func (s *Service) warnIfAccessNotOptedIn(ctx context.Context, ns string) {
	nsObj, err := s.Clients.Kube.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
	if err != nil {
		return
	}
	if nsObj.Labels[naming.LabelWorkspace] == "" && nsObj.Labels[naming.LabelAccessEnabled] != valueTrue {
		_, _ = fmt.Fprintf(s.errOut(),
			"Warning: namespace %q lacks label %s=true; label it so NamespaceAccessReconciler provisions access\n",
			ns, naming.LabelAccessEnabled)
	}
}

func (s *Service) loadEditableNamespaceAccess(ctx context.Context, namespace string) (*v1.NamespaceAccess, error) {
	targetNS, err := s.resolveNamespaceAccessTarget(ctx, namespace)
	if err != nil {
		return nil, err
	}
	ctrlClient, err := s.requireCtrlClient()
	if err != nil {
		return nil, err
	}
	na := &v1.NamespaceAccess{}
	if err := ctrlClient.Get(ctx, types.NamespacedName{Name: targetNS}, na); err != nil {
		return nil, fmt.Errorf("get NamespaceAccess %q: %w", targetNS, err)
	}
	if owner := ownerWorkspaceName(na); owner != "" {
		return nil, fmt.Errorf("NamespaceAccess %q is owned by Workspace %q; edit Workspace.spec.access instead", targetNS, owner)
	}
	return na, nil
}

func (s *Service) createNamespaceAccess(ctx context.Context, opts AccessCreateOptions) error {
	if strings.TrimSpace(opts.Name) != "" {
		return errors.New("--name is not supported with --namespace (NamespaceAccess derives ServiceAccount names canonically)")
	}
	kind, err := normalizeSubjectKind(opts.Kind)
	if err != nil {
		return err
	}
	subject := strings.TrimSpace(opts.Subject)
	if err := validateNamespaceAccessSubject(kind, subject); err != nil {
		return err
	}
	role := strings.TrimSpace(opts.Role)
	if role == "" {
		role = naming.AccessRoleRunner
	}
	if _, ok := naming.AccessRoleClusterRole(role); !ok {
		return fmt.Errorf("invalid role %q: must be one of runner, admin, view", role)
	}
	expiresAt, err := parseAccessExpiration(opts.ExpiresAt, opts.TTL, s.now())
	if err != nil {
		return err
	}
	if opts.Issue && kind != v1.AccessSubjectKindServiceAccount {
		return fmt.Errorf("--issue is only supported for %s subjects, not %s", v1.AccessSubjectKindServiceAccount, kind)
	}

	targetNS, err := s.resolveNamespaceAccessTarget(ctx, opts.Namespace)
	if err != nil {
		return err
	}
	ctrlClient, err := s.requireCtrlClient()
	if err != nil {
		return err
	}
	s.warnIfAccessNotOptedIn(ctx, targetNS)

	na := &v1.NamespaceAccess{}
	err = ctrlClient.Get(ctx, types.NamespacedName{Name: targetNS}, na)
	createdCR := false
	switch {
	case apierrors.IsNotFound(err):
		na = &v1.NamespaceAccess{
			ObjectMeta: metav1.ObjectMeta{Name: targetNS},
			Spec: v1.NamespaceAccessSpec{
				Subjects: []v1.NamespaceAccessSubject{{
					Kind:      kind,
					Name:      subject,
					Role:      role,
					ExpiresAt: expiresAt,
				}},
			},
		}
		if createErr := ctrlClient.Create(ctx, na); createErr != nil {
			return fmt.Errorf("create NamespaceAccess %q: %w", targetNS, createErr)
		}
		createdCR = true
	case err != nil:
		return fmt.Errorf("get NamespaceAccess %q: %w", targetNS, err)
	default:
		if owner := ownerWorkspaceName(na); owner != "" {
			return fmt.Errorf("NamespaceAccess %q is owned by Workspace %q; edit Workspace.spec.access instead", targetNS, owner)
		}
		if err := upsertNamespaceAccessSubject(na, targetNS, kind, subject, role, expiresAt); err != nil {
			return err
		}
		if updErr := ctrlClient.Update(ctx, na); updErr != nil {
			return fmt.Errorf("update NamespaceAccess %q: %w", targetNS, updErr)
		}
	}

	expNote := ""
	if expiresAt != nil {
		expNote = fmt.Sprintf(", expiresAt=%s", expiresAt.UTC().Format(time.RFC3339))
	}
	action := "Upserted"
	if createdCR {
		action = "Created"
	}
	_, _ = fmt.Fprintf(s.errOut(), "%s NamespaceAccess/%s subject %q (kind=%s, role=%s%s)\n",
		action, targetNS, subject, kind, role, expNote)

	if opts.Issue {
		if err := s.waitNamespaceAccessSA(ctx, targetNS, subject); err != nil {
			return err
		}
		return s.IssueAccessKubeconfig(ctx, KubeconfigOptions{
			SubjectOrName: subject,
			Namespace:     targetNS,
			Duration:      opts.Duration,
			Output:        opts.Output,
			Stdout:        opts.Stdout,
		})
	}
	return nil
}

func upsertNamespaceAccessSubject(
	na *v1.NamespaceAccess,
	targetNS, kind, subject, role string,
	expiresAt *metav1.Time,
) error {
	idx, err := findSubjectIndex(na.Spec.Subjects, kind, subject)
	if err != nil {
		return err
	}
	if idx < 0 {
		// Spec.Subjects is keyed by name (listMapKey=name); update an existing
		// same-name entry in place if its kind is changing.
		sameIdx, sameErr := findSubjectIndex(na.Spec.Subjects, "", subject)
		if sameErr != nil {
			return sameErr
		}
		idx = sameIdx
	}
	if idx >= 0 {
		cur := &na.Spec.Subjects[idx]
		if kind != v1.AccessSubjectKindServiceAccount && cur.RevokeNonce > 0 {
			return fmt.Errorf("cannot change subject %q kind to %s while revokeNonce=%d > 0", subject, kind, cur.RevokeNonce)
		}
		cur.Kind = kind
		cur.Role = role
		if expiresAt != nil {
			cur.ExpiresAt = expiresAt
		}
		return nil
	}
	if kind == v1.AccessSubjectKindServiceAccount {
		wantSA := naming.NamespaceAccountName(targetNS, subject)
		for _, existing := range na.Spec.Subjects {
			if effectiveSubjectKind(existing.Kind) != v1.AccessSubjectKindServiceAccount {
				continue
			}
			if naming.NamespaceAccountName(targetNS, existing.Name) == wantSA {
				return fmt.Errorf("subject %q collides with existing subject %q (both map to ServiceAccount %s)",
					subject, existing.Name, wantSA)
			}
		}
	}
	na.Spec.Subjects = append(na.Spec.Subjects, v1.NamespaceAccessSubject{
		Kind:      kind,
		Name:      subject,
		Role:      role,
		ExpiresAt: expiresAt,
	})
	return nil
}

func (s *Service) waitNamespaceAccessSA(ctx context.Context, targetNS, subject string) error {
	saName := naming.NamespaceAccountName(targetNS, subject)
	deadline := time.Now().Add(s.convergeTimeout())
	for {
		sa, err := s.Clients.Kube.CoreV1().ServiceAccounts(s.AccountsNS).Get(ctx, saName, metav1.GetOptions{})
		if err == nil &&
			sa.Labels[naming.LabelOwnerKind] == naming.OwnerKindNamespaceAccess &&
			sa.Labels[naming.LabelAccessNamespace] == targetNS {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf(
				"timed out waiting for controller to provision %s/%s; run `kubectl ws access kubeconfig %s -n %s` once reconciled",
				s.AccountsNS, saName, subject, targetNS,
			)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(s.pollInterval()):
		}
	}
}

// SetNamespaceAccessRole updates a subject's role declaratively in NamespaceAccess/<namespace>.
func (s *Service) SetNamespaceAccessRole(ctx context.Context, namespace, kind, subject, role string) error {
	role = strings.TrimSpace(role)
	if _, ok := naming.AccessRoleClusterRole(role); !ok {
		return fmt.Errorf("invalid role %q: must be one of runner, admin, view", role)
	}
	na, err := s.loadEditableNamespaceAccess(ctx, namespace)
	if err != nil {
		return err
	}
	idx, err := findSubjectIndex(na.Spec.Subjects, kind, subject)
	if err != nil {
		return err
	}
	if idx < 0 {
		return fmt.Errorf("subject %q not found in NamespaceAccess %q", subject, na.Name)
	}
	na.Spec.Subjects[idx].Role = role
	ctrlClient, err := s.requireCtrlClient()
	if err != nil {
		return err
	}
	if err := ctrlClient.Update(ctx, na); err != nil {
		return fmt.Errorf("update NamespaceAccess %q: %w", na.Name, err)
	}
	_, _ = fmt.Fprintf(s.errOut(), "Updated NamespaceAccess/%s subject %q role to %s\n", na.Name, subject, role)
	return nil
}

// RevokeNamespaceAccess increments revokeNonce on a ServiceAccount subject in NamespaceAccess/<namespace>
// so the controller rotates its ServiceAccount UID and invalidates all prior tokens.
func (s *Service) RevokeNamespaceAccess(ctx context.Context, namespace, subject string) error {
	na, err := s.loadEditableNamespaceAccess(ctx, namespace)
	if err != nil {
		return err
	}
	idx, err := findSubjectIndex(na.Spec.Subjects, v1.AccessSubjectKindServiceAccount, subject)
	if err != nil {
		return err
	}
	if idx < 0 {
		otherIdx, otherErr := findSubjectIndex(na.Spec.Subjects, "", subject)
		if otherErr != nil {
			return otherErr
		}
		if otherIdx >= 0 {
			otherKind := effectiveSubjectKind(na.Spec.Subjects[otherIdx].Kind)
			return fmt.Errorf("revoke is only supported for %s subjects (subject %q has kind %s)",
				v1.AccessSubjectKindServiceAccount, subject, otherKind)
		}
		return fmt.Errorf("subject %q not found in NamespaceAccess %q", subject, na.Name)
	}
	sub := &na.Spec.Subjects[idx]
	oldNonce := sub.RevokeNonce
	nextNonce := max(oldNonce, observedRevokeNonce(na, v1.AccessSubjectKindServiceAccount, subject)) + 1
	sub.RevokeNonce = nextNonce
	ctrlClient, err := s.requireCtrlClient()
	if err != nil {
		return err
	}
	if err := ctrlClient.Update(ctx, na); err != nil {
		return fmt.Errorf("update NamespaceAccess %q: %w", na.Name, err)
	}
	_, _ = fmt.Fprintf(s.errOut(), "Requested token revocation for NamespaceAccess/%s subject %q (revokeNonce %d -> %d)\n",
		na.Name, subject, oldNonce, nextNonce)
	return nil
}

// SuspendNamespaceAccess sets suspended=true on a subject in NamespaceAccess/<namespace>.
func (s *Service) SuspendNamespaceAccess(ctx context.Context, namespace, kind, subject string) error {
	na, err := s.loadEditableNamespaceAccess(ctx, namespace)
	if err != nil {
		return err
	}
	idx, err := findSubjectIndex(na.Spec.Subjects, kind, subject)
	if err != nil {
		return err
	}
	if idx < 0 {
		return fmt.Errorf("subject %q not found in NamespaceAccess %q", subject, na.Name)
	}
	na.Spec.Subjects[idx].Suspended = true
	ctrlClient, err := s.requireCtrlClient()
	if err != nil {
		return err
	}
	if err := ctrlClient.Update(ctx, na); err != nil {
		return fmt.Errorf("update NamespaceAccess %q: %w", na.Name, err)
	}
	_, _ = fmt.Fprintf(s.errOut(), "Suspended NamespaceAccess/%s subject %q (suspended=true)\n", na.Name, subject)
	return nil
}

// ResumeNamespaceAccess sets suspended=false on a subject in NamespaceAccess/<namespace>.
func (s *Service) ResumeNamespaceAccess(ctx context.Context, namespace, kind, subject string) error {
	na, err := s.loadEditableNamespaceAccess(ctx, namespace)
	if err != nil {
		return err
	}
	idx, err := findSubjectIndex(na.Spec.Subjects, kind, subject)
	if err != nil {
		return err
	}
	if idx < 0 {
		return fmt.Errorf("subject %q not found in NamespaceAccess %q", subject, na.Name)
	}
	na.Spec.Subjects[idx].Suspended = false
	ctrlClient, err := s.requireCtrlClient()
	if err != nil {
		return err
	}
	if err := ctrlClient.Update(ctx, na); err != nil {
		return fmt.Errorf("update NamespaceAccess %q: %w", na.Name, err)
	}
	_, _ = fmt.Fprintf(s.errOut(), "Resumed NamespaceAccess/%s subject %q (suspended=false)\n", na.Name, subject)
	return nil
}

// DeleteNamespaceAccess removes a subject from NamespaceAccess/<namespace>.
func (s *Service) DeleteNamespaceAccess(ctx context.Context, namespace, kind, subject string) error {
	na, err := s.loadEditableNamespaceAccess(ctx, namespace)
	if err != nil {
		return err
	}
	idx, err := findSubjectIndex(na.Spec.Subjects, kind, subject)
	if err != nil {
		return err
	}
	if idx < 0 {
		return fmt.Errorf("subject %q not found in NamespaceAccess %q", subject, na.Name)
	}
	na.Spec.Subjects = slices.Delete(na.Spec.Subjects, idx, idx+1)
	ctrlClient, err := s.requireCtrlClient()
	if err != nil {
		return err
	}
	if err := ctrlClient.Update(ctx, na); err != nil {
		return fmt.Errorf("update NamespaceAccess %q: %w", na.Name, err)
	}
	_, _ = fmt.Fprintf(s.errOut(), "Removed subject %q from NamespaceAccess/%s\n", subject, na.Name)
	return nil
}

func (s *Service) appendNamespaceAccessExternalSubjects(ctx context.Context, w io.Writer, ns string, now time.Time) {
	if s.Clients == nil || s.Clients.Ctrl == nil {
		return
	}
	na := &v1.NamespaceAccess{}
	if err := s.Clients.Ctrl.Get(ctx, types.NamespacedName{Name: ns}, na); err != nil {
		return
	}
	subjects := slices.Clone(na.Spec.Subjects)
	slices.SortFunc(subjects, func(a, b v1.NamespaceAccessSubject) int {
		if c := strings.Compare(a.Name, b.Name); c != 0 {
			return c
		}
		return strings.Compare(effectiveSubjectKind(a.Kind), effectiveSubjectKind(b.Kind))
	})
	for _, sub := range subjects {
		kind := effectiveSubjectKind(sub.Kind)
		if kind == v1.AccessSubjectKindServiceAccount {
			continue
		}
		role := sub.Role
		if role == "" {
			role = naming.AccessRoleRunner
		}
		state := effectiveSubjectState(sub, now)
		expStr := "-"
		if sub.ExpiresAt != nil && !sub.ExpiresAt.IsZero() {
			expStr = sub.ExpiresAt.UTC().Format(time.RFC3339)
		}
		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			strings.ToLower(kind)+":"+sub.Name,
			"ns:"+ns,
			sub.Name,
			role,
			state,
			"-",
			"-",
			expStr,
			formatAge(na.CreationTimestamp.Time, now),
		)
	}
}
