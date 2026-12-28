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
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"
	"unicode"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/scclabs/workspace/pkg/naming"
)

// Supported RBAC subject kinds for Tier 2 tenant access grants.
const (
	KindServiceAccount = "ServiceAccount"
	KindUser           = "User"
	KindGroup          = "Group"

	// StatusActive, StatusSuspended, StatusFrozen, and StatusExpired report logical subject states.
	StatusActive    = "Active"
	StatusSuspended = "Suspended"
	StatusFrozen    = "Frozen"
	StatusExpired   = "Expired"

	valueTrue = "true"

	defaultSAName = "default"

	// DefaultMaxTokenTTL caps the maximum lifetime of a minted TokenRequest JWT.
	DefaultMaxTokenTTL = 30 * 24 * time.Hour
)

var dnsLabelRe = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
var saSubjectRe = regexp.MustCompile(`^[a-z0-9]([-a-z0-9._]*[a-z0-9])?$`)

// Client manages Tier 2 tenant ServiceAccounts, RoleBindings, and TokenRequests
// directly against standard Kubernetes APIs without any intermediate CRD.
type Client struct {
	Kube        kubernetes.Interface
	AccountsNS  string
	ManagersNS  string
	PlatformNS  string
	MaxTokenTTL time.Duration
	Now         func() time.Time
}

func defaultPlatformNamespace() string {
	if ns := strings.TrimSpace(os.Getenv("WORKSPACE_NAMESPACE")); ns != "" {
		return ns
	}
	return "workspace-system"
}

// NewClient constructs an access Client with default platform identity namespaces.
func NewClient(kube kubernetes.Interface) *Client {
	return &Client{
		Kube:       kube,
		AccountsNS: naming.AccountsNamespace,
		ManagersNS: naming.ManagersNamespace,
		PlatformNS: defaultPlatformNamespace(),
	}
}

func (c *Client) accountsNS() string {
	if strings.TrimSpace(c.AccountsNS) != "" {
		return c.AccountsNS
	}
	return naming.AccountsNamespace
}

func (c *Client) managersNS() string {
	if strings.TrimSpace(c.ManagersNS) != "" {
		return c.ManagersNS
	}
	return naming.ManagersNamespace
}

func (c *Client) platformNS() string {
	if strings.TrimSpace(c.PlatformNS) != "" {
		return c.PlatformNS
	}
	return defaultPlatformNamespace()
}

func (c *Client) maxTokenTTL() time.Duration {
	if c.MaxTokenTTL > 0 {
		return c.MaxTokenTTL
	}
	return DefaultMaxTokenTTL
}

func (c *Client) now() time.Time {
	if c.Now != nil {
		return c.Now().UTC()
	}
	return time.Now().UTC()
}

// NormalizeKind validates and canonicalizes a subject kind (defaulting to ServiceAccount).
func NormalizeKind(raw string) (string, error) {
	k := strings.TrimSpace(raw)
	if k == "" {
		return KindServiceAccount, nil
	}
	switch k {
	case KindServiceAccount, KindUser, KindGroup:
		return k, nil
	default:
		return "", fmt.Errorf("invalid subject kind %q: must be one of %s, %s, %s",
			raw, KindServiceAccount, KindUser, KindGroup)
	}
}

// ValidateSubject checks subject name constraints and rejects reserved system:/kubeadm: principals.
func ValidateSubject(kind, name string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return errors.New("tenant account subject is required")
	}
	if kind == KindServiceAccount {
		if len(name) > 63 || !saSubjectRe.MatchString(name) {
			return fmt.Errorf(
				"invalid ServiceAccount subject %q: must be <= 63 chars matching ^[a-z0-9]([-a-z0-9._]*[a-z0-9])?$",
				name,
			)
		}
		return nil
	}
	if len(name) > 253 {
		return fmt.Errorf("invalid %s subject %q: must be at most 253 characters", kind, name)
	}
	if strings.HasPrefix(name, "system:") || strings.HasPrefix(name, "kubeadm:") {
		return fmt.Errorf(
			"invalid %s subject %q: names starting with reserved 'system:' or 'kubeadm:' prefix are forbidden",
			kind, name,
		)
	}
	for _, r := range name {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("invalid %s subject %q: must not contain whitespace or control characters", kind, name)
		}
	}
	return nil
}

// ValidateDNSLabel verifies that s is a valid RFC-1123 DNS label.
func ValidateDNSLabel(s string) error {
	if len(s) == 0 || len(s) > 63 || !dnsLabelRe.MatchString(s) {
		return fmt.Errorf("invalid Kubernetes resource name %q: must be a DNS-1123 label", s)
	}
	return nil
}

// ParseExpiration resolves either an RFC3339 timestamp or a positive TTL relative to now.
func ParseExpiration(expiresAtRaw string, ttl time.Duration, now time.Time) (*time.Time, error) {
	raw := strings.TrimSpace(expiresAtRaw)
	if raw != "" && ttl != 0 {
		return nil, errors.New("specify either expiresAt or ttl, not both")
	}
	if ttl < 0 {
		return nil, fmt.Errorf("ttl must be positive, got %s", ttl)
	}
	refNow := now.UTC()
	if refNow.IsZero() {
		refNow = time.Now().UTC()
	}
	if ttl > 0 {
		t := refNow.Add(ttl)
		return &t, nil
	}
	if raw == "" {
		return nil, nil
	}
	parsed, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return nil, fmt.Errorf("invalid expiresAt %q (must be RFC3339, e.g. 2027-01-01T00:00:00Z): %w", raw, err)
	}
	t := parsed.UTC()
	if t.Before(refNow) {
		return nil, fmt.Errorf("expiresAt %q must not be in the past", raw)
	}
	return &t, nil
}

// ValidateTargetNamespace verifies that ns exists, is not terminating, is not reserved,
// and is opted in via either Workspace ownership or workspace.scclabs.dev/access-enabled=true.
func (c *Client) ValidateTargetNamespace(ctx context.Context, ns string) (workspaceName string, err error) {
	wsName, _, _, err := c.validateTargetNamespaceMeta(ctx, ns)
	return wsName, err
}

func (c *Client) validateTargetNamespaceMeta(
	ctx context.Context, ns string,
) (workspaceName, shard string, frozen bool, err error) {
	ns = strings.TrimSpace(ns)
	if ns == "" {
		return "", "", false, errors.New("target namespace is required")
	}
	if naming.IsReservedNamespace(ns, c.platformNS(), c.accountsNS(), c.managersNS()) {
		return "", "", false, fmt.Errorf("namespace %q is reserved by the platform", ns)
	}
	nsObj, err := c.Kube.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
	if err != nil {
		return "", "", false, fmt.Errorf("verify target namespace %q: %w", ns, err)
	}
	if !nsObj.DeletionTimestamp.IsZero() {
		return "", "", false, fmt.Errorf("namespace %q is terminating", ns)
	}
	wsName := nsObj.Labels[naming.LabelWorkspace]
	if wsName == "" && nsObj.Labels[naming.LabelAccessEnabled] != valueTrue {
		return "", "", false, fmt.Errorf(
			"namespace %q is neither Workspace-managed nor labeled %s=true",
			ns, naming.LabelAccessEnabled,
		)
	}
	accessFrozen := nsObj.Annotations[naming.AnnotationAccessFrozen] == valueTrue
	return wsName, strings.TrimSpace(nsObj.Labels[naming.LabelShard]), accessFrozen, nil
}

// ValidateAccountsNamespace ensures the configured accounts namespace exists and carries identity=accounts.
func (c *Client) ValidateAccountsNamespace(ctx context.Context) error {
	nsName := c.accountsNS()
	nsObj, err := c.Kube.CoreV1().Namespaces().Get(ctx, nsName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("verify accounts namespace %q: %w", nsName, err)
	}
	if nsObj.Labels[naming.LabelIdentity] != naming.IdentityAccounts {
		return fmt.Errorf("namespace %q is missing label %s=%s", nsName, naming.LabelIdentity, naming.IdentityAccounts)
	}
	return nil
}
