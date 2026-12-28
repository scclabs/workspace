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
	"os"
	"regexp"
	"strings"
	"time"

	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/access"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	// MinTokenDuration is the minimum TokenRequest expiration allowed by kube-apiserver (600s).
	MinTokenDuration = 10 * time.Minute
	// DefaultTokenDuration is the default requested lifetime for issued kubeconfigs. A JWT
	// that has left the cluster can only be invalidated by rotating the ServiceAccount UID
	// (see SuspendAccess/SuspendPlatform/RevokeAccess), so the TTL is the bound on how long a
	// leaked credential stays usable when nobody notices the leak. 8h covers a working day,
	// which is the longest span an operator can plausibly keep a session without re-issuing.
	DefaultTokenDuration = 8 * time.Hour
	// DefaultExecDuration is the default short-lived token lifetime for access exec.
	DefaultExecDuration = 15 * time.Minute
	// MaxExecDuration caps ephemeral access exec token lifetimes (SEC-17).
	MaxExecDuration = 4 * time.Hour

	valueTrue        = "true"
	statusActive     = "Active"
	statusSuspended  = "Suspended"
	statusExpired    = "Expired"
	statusDisabled   = "Disabled"
	statusUnknown    = "Unknown"
	phaseReady       = "Ready"
	phaseRunning     = "Running"
	phaseDegraded    = "Degraded"
	phaseOversub     = "Oversubscribed"
	revokeMaxRetries = 3
)

var dnsLabelRe = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

// Service executes Tier 1 (platform), Tier 2 (access), and cluster operations.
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

func (s *Service) platformNS() string {
	if ns := strings.TrimSpace(s.PlatformNS); ns != "" {
		return ns
	}
	return platform.DefaultNamespace
}

func (s *Service) requireCoreClient() (CoreClient, error) {
	if s.Clients == nil || s.Clients.Core == nil {
		return nil, errors.New("workspace CRD client is not configured")
	}
	return s.Clients.Core, nil
}

func (s *Service) requireDynamicClient() (dynamic.Interface, error) {
	if s.Clients == nil || s.Clients.Dynamic == nil {
		return nil, errors.New("kubernetes dynamic client is not configured")
	}
	return s.Clients.Dynamic, nil
}

func (s *Service) getWorkspace(ctx context.Context, name string) (*v1.Workspace, error) {
	core, err := s.requireCoreClient()
	if err != nil {
		return nil, err
	}
	return core.Workspaces().Get(ctx, name)
}

func (s *Service) listWorkspaces(ctx context.Context) (*v1.WorkspaceList, error) {
	core, err := s.requireCoreClient()
	if err != nil {
		return nil, err
	}
	return core.Workspaces().List(ctx)
}

func (s *Service) listResourcePools(ctx context.Context) (*v1.ResourcePoolList, error) {
	core, err := s.requireCoreClient()
	if err != nil {
		return nil, err
	}
	return core.ResourcePools().List(ctx)
}

func isResourceMissingErr(err error) bool {
	if err == nil {
		return false
	}
	return meta.IsNoMatchError(err) || apierrors.IsNotFound(err)
}

func (s *Service) loadPlatformConfig(ctx context.Context) (*platform.Config, error) {
	if s.Clients == nil || s.Clients.Kube == nil {
		return platform.Parse(nil)
	}
	return platform.LoadFromKube(ctx, s.Clients.Kube, s.platformNS())
}

// loadPlatformConfigOrDefault degrades gracefully to default platform config when
// a Tier 1 platform client lacks ConfigMap read permission in the platform namespace.
func (s *Service) loadPlatformConfigOrDefault(ctx context.Context) (*platform.Config, error) {
	cfg, err := s.loadPlatformConfig(ctx)
	if err == nil {
		return cfg, nil
	}
	if apierrors.IsForbidden(err) {
		_, _ = fmt.Fprintf(s.errOut(), "Warning: unable to read %s/%s ConfigMap (%v); falling back to default platform config\n",
			s.platformNS(), platform.ConfigMapName, err)
		return platform.Parse(nil)
	}
	return nil, err
}

// ResolveWorkspaceNamespace enforces the strict Workspace -> Namespace resolution invariant.
func (s *Service) ResolveWorkspaceNamespace(ctx context.Context, wsName string) (string, bool, error) {
	targetNS, suspended, _, _, err := s.ResolveWorkspaceState(ctx, wsName)
	return targetNS, suspended, err
}

// ResolveWorkspaceState resolves a Workspace's verified Namespace together with
// its effective suspension, expiry, and access-freeze state (SEC-19).
func (s *Service) ResolveWorkspaceState(ctx context.Context, wsName string) (targetNS string, suspended, expired, accessFrozen bool, err error) {
	if strings.TrimSpace(wsName) == "" {
		return "", false, false, false, errors.New("workspace name is required")
	}
	ws, err := s.getWorkspace(ctx, wsName)
	if err != nil {
		return "", false, false, false, fmt.Errorf("get Workspace %q: %w", wsName, err)
	}
	if !ws.DeletionTimestamp.IsZero() {
		return "", false, false, false, fmt.Errorf("workspace %q is terminating", wsName)
	}
	if !meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionNamespace) || strings.TrimSpace(ws.Status.Namespace) == "" {
		return "", false, false, false, fmt.Errorf("workspace %q namespace is not ready (status.namespace=%q)", wsName, ws.Status.Namespace)
	}
	targetNS = ws.Status.Namespace
	if naming.IsReservedNamespace(targetNS, s.platformNS(), s.AccountsNS, s.ManagersNS) {
		return "", false, false, false, fmt.Errorf("workspace %q points to reserved namespace %q", wsName, targetNS)
	}
	nsObj, err := s.Clients.Kube.CoreV1().Namespaces().Get(ctx, targetNS, metav1.GetOptions{})
	if err != nil {
		return "", false, false, false, fmt.Errorf("verify Workspace namespace %q: %w", targetNS, err)
	}
	if got := nsObj.Labels[naming.LabelWorkspace]; got != ws.Name {
		return "", false, false, false, fmt.Errorf("namespace %q label %s=%q does not match Workspace %q", targetNS, naming.LabelWorkspace, got, ws.Name)
	}
	now := s.now()
	expired = isWorkspaceExpired(ws, now)
	suspended = isWorkspaceEffectivelySuspended(ws, now)
	accessFrozen = isWorkspaceAccessFrozen(ws, now)
	return targetNS, suspended, expired, accessFrozen, nil
}

func isWorkspaceExpired(ws *v1.Workspace, now time.Time) bool {
	if ws == nil {
		return false
	}
	if meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionExpired) {
		return true
	}
	return ws.Spec.ExpiresAt != nil && !ws.Spec.ExpiresAt.Time.IsZero() && !now.Before(ws.Spec.ExpiresAt.Time)
}

func isWorkspaceAccessFrozen(ws *v1.Workspace, now time.Time) bool {
	if ws == nil {
		return false
	}
	return isWorkspaceExpired(ws, now) && ws.Spec.Lifecycle != nil &&
		ws.Spec.Lifecycle.FreezeAccessOnExpiry != nil && *ws.Spec.Lifecycle.FreezeAccessOnExpiry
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

func (s *Service) accessClient() *access.Client {
	return &access.Client{
		Kube:       s.Clients.Kube,
		AccountsNS: s.AccountsNS,
		ManagersNS: s.ManagersNS,
		PlatformNS: s.platformNS(),
		Now:        s.now,
	}
}

// rotateServiceAccountUID deletes and recreates a ServiceAccount so Kubernetes assigns
// a brand-new UID, immediately invalidating every JWT previously minted for the old UID.
func (s *Service) rotateServiceAccountUID(ctx context.Context, ns, saName string) (*corev1.ServiceAccount, types.UID, error) {
	return access.RotateServiceAccountUID(ctx, access.NewKubeSAStore(s.Clients.Kube), ns, saName, access.RotateOptions{
		MaxRetries:   revokeMaxRetries,
		PollInterval: s.pollInterval(),
		Timeout:      s.convergeTimeout(),
	})
}

// preflightIssuanceTLS verifies that the source kubeconfig's TLS posture permits issuing an
// artifact at all. Callers run it before minting a token so that a refused issuance never
// leaves a live TokenRequest behind.
func (s *Service) preflightIssuanceTLS(allowInsecure bool) error {
	if s.Clients.EndpointErr != nil {
		return s.Clients.EndpointErr
	}
	_, err := resolveArtifactTLSVerification(s.Clients.Endpoint, allowInsecure)
	return err
}

// renderTokenKubeconfig is the single funnel for every issued kubeconfig, so the TLS
// posture of the source kubeconfig is enforced identically for platform and tenant
// issuance as well as for ephemeral exec.
func (s *Service) renderTokenKubeconfig(saName, contextNS, token string, allowInsecure bool) ([]byte, error) {
	if s.Clients.EndpointErr != nil {
		return nil, s.Clients.EndpointErr
	}
	if strings.TrimSpace(token) == "" {
		return nil, fmt.Errorf("apiserver returned empty token for %s", saName)
	}
	insecure, err := resolveArtifactTLSVerification(s.Clients.Endpoint, allowInsecure)
	if err != nil {
		return nil, err
	}
	if insecure {
		_, _ = fmt.Fprintf(s.errOut(), "Warning: --insecure-skip-tls-verify was given, so this kubeconfig does not verify the API server certificate of %s; a bearer token sent over it can be intercepted by anyone on the network path\n",
			endpointLabel(s.Clients.Endpoint))
	}
	userName := saName
	if s.Clients.Endpoint.ClusterName != "" {
		userName = fmt.Sprintf("%s@%s", saName, s.Clients.Endpoint.ClusterName)
	}
	return RenderKubeconfig(s.Clients.Endpoint, userName, contextNS, token, insecure)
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

var parseGeneration = access.ParseGeneration

func accountStatusAt(sa *corev1.ServiceAccount, now time.Time) string {
	if sa.Annotations[naming.AnnotationSuspended] == valueTrue {
		return statusSuspended
	}
	if sa.Annotations[naming.AnnotationAccessFrozen] == valueTrue {
		return access.StatusFrozen
	}
	if exp := strings.TrimSpace(sa.Annotations[naming.AnnotationExpiresAt]); exp != "" {
		if t, err := time.Parse(time.RFC3339, exp); err == nil && !now.Before(t) {
			return statusExpired
		}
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
