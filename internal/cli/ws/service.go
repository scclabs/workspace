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
	"maps"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

const (
	// MinTokenDuration is the minimum TokenRequest expiration allowed by kube-apiserver (600s).
	MinTokenDuration = 10 * time.Minute
	// DefaultTokenDuration is the default requested lifetime for issued kubeconfigs.
	DefaultTokenDuration = 24 * time.Hour
	// DefaultExecDuration is the default short-lived token lifetime for access exec.
	DefaultExecDuration = 15 * time.Minute

	valueTrue        = "true"
	statusActive     = "Active"
	statusSuspended  = "Suspended"
	revokeMaxRetries = 3
)

var dnsLabelRe = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

// Service executes Tier 1 (platform) and Tier 2 (access) identity operations.
type Service struct {
	Clients    *Clients
	AccountsNS string
	ManagersNS string
	PlatformNS string
	Out        io.Writer
	Err        io.Writer
	Now        func() time.Time
	// PollInterval overrides polling sleep in tests.
	PollInterval time.Duration
	// ConvergeTimeout overrides best-effort controller convergence waits in tests.
	ConvergeTimeout time.Duration
}

func (s *Service) out() io.Writer {
	if s.Out != nil {
		return s.Out
	}
	return os.Stdout
}

func (s *Service) errOut() io.Writer {
	if s.Err != nil {
		return s.Err
	}
	return os.Stderr
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *Service) pollInterval() time.Duration {
	if s.PollInterval > 0 {
		return s.PollInterval
	}
	return 150 * time.Millisecond
}

func (s *Service) convergeTimeout() time.Duration {
	if s.ConvergeTimeout > 0 {
		return s.ConvergeTimeout
	}
	return 5 * time.Second
}

// ValidateDuration enforces Kubernetes TokenRequest expiration floor (>= 600s).
func ValidateDuration(d time.Duration) (int64, error) {
	if d <= 0 {
		return 0, fmt.Errorf("duration must be positive, got %s", d)
	}
	if d < MinTokenDuration {
		return 0, fmt.Errorf("duration %s is below the Kubernetes TokenRequest minimum of %s (600s)", d, MinTokenDuration)
	}
	return int64(d.Seconds()), nil
}

func validateDNSLabel(name string) error {
	if len(name) == 0 || len(name) > 63 || !dnsLabelRe.MatchString(name) {
		return fmt.Errorf("invalid Kubernetes name %q: must be a DNS-1123 label of at most 63 characters", name)
	}
	return nil
}

func (s *Service) validateIdentityNamespace(ctx context.Context, ns, expectedIdentity string) error {
	nsObj, err := s.Clients.Kube.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("verify identity namespace %q: %w", ns, err)
	}
	if got := nsObj.Labels[naming.LabelIdentity]; got != expectedIdentity {
		return fmt.Errorf(
			"namespace %q is missing required label %s=%s (got %q); pass --accounts-namespace/--managers-namespace or upgrade the workspace Helm chart",
			ns, naming.LabelIdentity, expectedIdentity, got,
		)
	}
	if nsObj.Labels[naming.LabelWorkspace] != "" {
		return fmt.Errorf("identity namespace %q must not carry %s label", ns, naming.LabelWorkspace)
	}
	return nil
}

// ResolveWorkspaceNamespace enforces the strict Workspace -> Namespace resolution invariant.
func (s *Service) ResolveWorkspaceNamespace(ctx context.Context, wsName string) (string, bool, error) {
	if strings.TrimSpace(wsName) == "" {
		return "", false, errors.New("workspace name is required")
	}
	ws, err := s.Clients.WS.GetWorkspace(ctx, wsName)
	if err != nil {
		return "", false, fmt.Errorf("get Workspace %q: %w", wsName, err)
	}
	if !ws.DeletionTimestamp.IsZero() {
		return "", false, fmt.Errorf("workspace %q is terminating", wsName)
	}
	if !meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionNamespace) || strings.TrimSpace(ws.Status.Namespace) == "" {
		return "", false, fmt.Errorf("workspace %q namespace is not ready (status.namespace=%q)", wsName, ws.Status.Namespace)
	}
	targetNS := ws.Status.Namespace
	if naming.IsReservedNamespace(targetNS, s.PlatformNS, s.AccountsNS, s.ManagersNS) {
		return "", false, fmt.Errorf("workspace %q points to reserved namespace %q", wsName, targetNS)
	}
	nsObj, err := s.Clients.Kube.CoreV1().Namespaces().Get(ctx, targetNS, metav1.GetOptions{})
	if err != nil {
		return "", false, fmt.Errorf("verify Workspace namespace %q: %w", targetNS, err)
	}
	if got := nsObj.Labels[naming.LabelWorkspace]; got != ws.Name {
		return "", false, fmt.Errorf("namespace %q label %s=%q does not match Workspace %q", targetNS, naming.LabelWorkspace, got, ws.Name)
	}
	return targetNS, ws.Spec.Suspend, nil
}

func checkNameCollision(existing *corev1.ServiceAccount, requestedSubject string) error {
	existingSubject := existing.Annotations[naming.AnnotationSubject]
	if existingSubject == requestedSubject && existingSubject != "" {
		return nil
	}
	return fmt.Errorf(
		"ServiceAccount %s/%s already exists for subject %q (requested %q); pass --name to choose a distinct ServiceAccount name",
		existing.Namespace, existing.Name, existingSubject, requestedSubject,
	)
}

func (s *Service) setSuspendedAnnotation(ctx context.Context, ns, saName string, suspended bool) (*corev1.ServiceAccount, error) {
	sa, err := s.Clients.Kube.CoreV1().ServiceAccounts(ns).Get(ctx, saName, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	updated := sa.DeepCopy()
	if updated.Annotations == nil {
		updated.Annotations = map[string]string{}
	}
	if suspended {
		updated.Annotations[naming.AnnotationSuspended] = valueTrue
	} else {
		delete(updated.Annotations, naming.AnnotationSuspended)
	}
	return s.Clients.Kube.CoreV1().ServiceAccounts(ns).Update(ctx, updated, metav1.UpdateOptions{})
}

// rotateServiceAccountUID deletes and recreates a ServiceAccount so Kubernetes assigns
// a brand-new UID, immediately invalidating every JWT previously minted for the old UID.
func (s *Service) rotateServiceAccountUID(ctx context.Context, ns, saName string) (*corev1.ServiceAccount, types.UID, error) {
	saClient := s.Clients.Kube.CoreV1().ServiceAccounts(ns)
	var lastErr error
	for attempt := range revokeMaxRetries {
		orig, err := saClient.Get(ctx, saName, metav1.GetOptions{})
		if err != nil {
			return nil, "", fmt.Errorf("get ServiceAccount %s/%s: %w", ns, saName, err)
		}
		origUID := orig.UID

		gen := parseGeneration(orig.Annotations[naming.AnnotationRevocationGeneration]) + 1
		newLabels := maps.Clone(orig.Labels)
		newAnns := map[string]string{}
		for _, k := range []string{
			naming.AnnotationSubject,
			naming.AnnotationDescription,
			naming.AnnotationSuspended,
		} {
			if v, ok := orig.Annotations[k]; ok {
				newAnns[k] = v
			}
		}
		newAnns[naming.AnnotationRevocationGeneration] = strconv.FormatInt(gen, 10)

		delOpts := metav1.DeleteOptions{}
		if origUID != "" {
			delOpts.Preconditions = &metav1.Preconditions{UID: &origUID}
		}
		if err := saClient.Delete(ctx, saName, delOpts); err != nil {
			if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
				lastErr = err
				if attempt < revokeMaxRetries-1 {
					continue
				}
			}
			return nil, origUID, fmt.Errorf("delete ServiceAccount %s/%s: %w", ns, saName, err)
		}

		if err := s.waitServiceAccountGone(ctx, ns, saName, origUID); err != nil {
			return nil, origUID, err
		}

		automount := false
		desired := &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:        saName,
				Namespace:   ns,
				Labels:      newLabels,
				Annotations: newAnns,
			},
			AutomountServiceAccountToken: &automount,
		}
		created, err := saClient.Create(ctx, desired, metav1.CreateOptions{})
		if err != nil {
			if apierrors.IsAlreadyExists(err) {
				lastErr = err
				if attempt < revokeMaxRetries-1 {
					continue
				}
			}
			return nil, origUID, fmt.Errorf("recreate ServiceAccount %s/%s: %w", ns, saName, err)
		}
		if origUID != "" && created.UID == origUID {
			return nil, origUID, fmt.Errorf("recreated ServiceAccount %s/%s retained old UID %s; old tokens may still be valid", ns, saName, origUID)
		}
		return created, origUID, nil
	}
	return nil, "", fmt.Errorf("rotate ServiceAccount %s/%s failed after %d attempts: %w", ns, saName, revokeMaxRetries, lastErr)
}

func (s *Service) waitServiceAccountGone(ctx context.Context, ns, saName string, origUID types.UID) error {
	deadline := time.Now().Add(s.convergeTimeout())
	for {
		cur, err := s.Clients.Kube.CoreV1().ServiceAccounts(ns).Get(ctx, saName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("poll deleted ServiceAccount %s/%s: %w", ns, saName, err)
		}
		if origUID != "" && cur.UID != origUID {
			// Recreated concurrently with a new UID.
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for ServiceAccount %s/%s deletion", ns, saName)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(s.pollInterval()):
		}
	}
}

func (s *Service) mintTokenAndRender(
	ctx context.Context,
	saNS, saName, contextNS string,
	duration time.Duration,
	recordAudit bool,
) ([]byte, time.Time, error) {
	expSec, err := ValidateDuration(duration)
	if err != nil {
		return nil, time.Time{}, err
	}
	sa, err := s.Clients.Kube.CoreV1().ServiceAccounts(saNS).Get(ctx, saName, metav1.GetOptions{})
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("get ServiceAccount %s/%s: %w", saNS, saName, err)
	}
	if sa.Annotations[naming.AnnotationSuspended] == valueTrue {
		return nil, time.Time{}, fmt.Errorf("account %s/%s is suspended; resume it before issuing a kubeconfig", saNS, saName)
	}

	tr, err := s.Clients.Kube.CoreV1().ServiceAccounts(saNS).CreateToken(
		ctx,
		saName,
		&authnv1.TokenRequest{
			Spec: authnv1.TokenRequestSpec{
				ExpirationSeconds: &expSec,
			},
		},
		metav1.CreateOptions{},
	)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("create TokenRequest for %s/%s: %w", saNS, saName, err)
	}
	if strings.TrimSpace(tr.Status.Token) == "" {
		return nil, time.Time{}, fmt.Errorf("apiserver returned empty token for %s/%s", saNS, saName)
	}

	userName := saName
	if s.Clients.Endpoint.ClusterName != "" {
		userName = fmt.Sprintf("%s@%s", saName, s.Clients.Endpoint.ClusterName)
	}
	data, err := RenderKubeconfig(s.Clients.Endpoint, userName, contextNS, tr.Status.Token)
	if err != nil {
		return nil, time.Time{}, err
	}

	expiresAt := tr.Status.ExpirationTimestamp.Time
	if recordAudit {
		s.recordAuditBestEffort(ctx, saNS, saName, expiresAt)
	}
	return data, expiresAt, nil
}

func (s *Service) recordAuditBestEffort(ctx context.Context, saNS, saName string, expiresAt time.Time) {
	issuer := s.resolveCallerIdentity(ctx)
	sa, err := s.Clients.Kube.CoreV1().ServiceAccounts(saNS).Get(ctx, saName, metav1.GetOptions{})
	if err != nil {
		_, _ = fmt.Fprintf(s.errOut(), "Warning: failed to read %s/%s to record audit annotations: %v\n", saNS, saName, err)
		return
	}
	updated := sa.DeepCopy()
	if updated.Annotations == nil {
		updated.Annotations = map[string]string{}
	}
	updated.Annotations[naming.AnnotationLastIssuedAt] = s.now().UTC().Format(time.RFC3339)
	if issuer != "" {
		updated.Annotations[naming.AnnotationLastIssuedBy] = issuer
	}
	if !expiresAt.IsZero() {
		updated.Annotations[naming.AnnotationLastExpiresAt] = expiresAt.UTC().Format(time.RFC3339)
	}
	if _, err := s.Clients.Kube.CoreV1().ServiceAccounts(saNS).Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		_, _ = fmt.Fprintf(s.errOut(), "Warning: failed to update audit annotations on %s/%s: %v\n", saNS, saName, err)
	}
}

func (s *Service) resolveCallerIdentity(ctx context.Context) string {
	ssr, err := s.Clients.Kube.AuthenticationV1().SelfSubjectReviews().Create(
		ctx,
		&authnv1.SelfSubjectReview{},
		metav1.CreateOptions{},
	)
	if err != nil {
		_, _ = fmt.Fprintf(s.errOut(), "Warning: SelfSubjectReview failed (%v); last-issued-by will be omitted\n", err)
		return ""
	}
	return strings.TrimSpace(ssr.Status.UserInfo.Username)
}

func (s *Service) ensureRoleBinding(ctx context.Context, rb *rbacv1.RoleBinding) error {
	rbClient := s.Clients.Kube.RbacV1().RoleBindings(rb.Namespace)
	existing, err := rbClient.Get(ctx, rb.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, createErr := rbClient.Create(ctx, rb, metav1.CreateOptions{})
		return createErr
	}
	if err != nil {
		return err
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

func (s *Service) ensureClusterRoleBinding(ctx context.Context, crb *rbacv1.ClusterRoleBinding) error {
	crbClient := s.Clients.Kube.RbacV1().ClusterRoleBindings()
	existing, err := crbClient.Get(ctx, crb.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, createErr := crbClient.Create(ctx, crb, metav1.CreateOptions{})
		return createErr
	}
	if err != nil {
		return err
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

func parseGeneration(raw string) int64 {
	n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

func accountStatus(sa *corev1.ServiceAccount) string {
	if sa.Annotations[naming.AnnotationSuspended] == valueTrue {
		return statusSuspended
	}
	return statusActive
}

func formatAge(created, now time.Time) string {
	if created.IsZero() {
		return "-"
	}
	d := max(now.Sub(created), 0)
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < 48*time.Hour:
		return fmt.Sprintf("%dh", int(d.Hours()))
	default:
		return fmt.Sprintf("%dd", int(d.Hours()/24))
	}
}

func valueOrDash(v string) string {
	if strings.TrimSpace(v) == "" {
		return "-"
	}
	return v
}
