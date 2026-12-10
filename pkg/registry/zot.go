package registry

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// ZotOptions configures the lightweight OCI registry adapter used for
// Zot and upstream Distribution (registry:2) deployments.
type ZotOptions struct {
	// PullUsername and PullSecret are the htpasswd / OIDC token credentials
	// distributed to tenants. Zot exposes no robot-account API, so the
	// operator rotates by re-reading this platform-managed credential.
	PullUsername string
	PullSecret   string
	// PullCredentialSecret is the platform Secret reference (namespace/name)
	// the credential originates from, recorded for auditability only.
	PullCredentialSecret string
	// HealthPath overrides the unauthenticated health endpoint (default /v2/).
	HealthPath string
	// CredentialTTL bounds the distributed credential lifetime so the
	// controller schedules rotation like it does for Harbor robots.
	// Zero falls back to Config.RobotTTL, then DefaultGenericCredentialTTL.
	CredentialTTL time.Duration
}

// String renders ZotOptions for logs with the pull secret redacted.
func (o ZotOptions) String() string {
	return fmt.Sprintf("registry.ZotOptions{PullUsername:%q PullSecret:%q "+
		"PullCredentialSecret:%q HealthPath:%q CredentialTTL:%s}",
		o.PullUsername, redacted(o.PullSecret), o.PullCredentialSecret, o.HealthPath, o.CredentialTTL)
}

// GoString renders ZotOptions for %#v with the pull secret redacted.
func (o ZotOptions) GoString() string {
	return fmt.Sprintf("registry.ZotOptions{PullUsername:%q, PullSecret:%q, "+
		"PullCredentialSecret:%q, HealthPath:%q, CredentialTTL:%d}",
		o.PullUsername, redacted(o.PullSecret), o.PullCredentialSecret, o.HealthPath,
		int64(o.CredentialTTL))
}

// DefaultGenericCredentialTTL is used when neither ZotOptions.CredentialTTL nor
// Config.RobotTTL is set.
const DefaultGenericCredentialTTL = 30 * 24 * time.Hour

// ZotProvider implements Provider for Zot/Distribution registries: projects are
// plain repository path prefixes, credentials are statically configured, and
// reachability is verified through the /v2/ API.
type ZotProvider struct {
	cfg        Config
	opts       ZotOptions
	baseURL    string
	host       string
	healthPath string
	ttl        time.Duration
	httpClient *http.Client
}

// NewZotProvider validates cfg and builds a Zot / Distribution provider.
func NewZotProvider(cfg Config, opts ZotOptions) (*ZotProvider, error) {
	base, host, client, err := normalizeProviderEndpoint(cfg)
	if err != nil {
		return nil, err
	}
	opts.PullUsername = strings.TrimSpace(opts.PullUsername)
	opts.PullCredentialSecret = strings.TrimSpace(opts.PullCredentialSecret)
	healthPath := strings.TrimSpace(opts.HealthPath)
	if healthPath == "" {
		healthPath = "/v2/"
	}
	if !strings.HasPrefix(healthPath, "/") {
		healthPath = "/" + healthPath
	}
	ttl := opts.CredentialTTL
	if ttl <= 0 {
		ttl = cfg.RobotTTL
	}
	if ttl <= 0 {
		ttl = DefaultGenericCredentialTTL
	}
	cfg.PublicProject = strings.TrimSpace(cfg.PublicProject)
	cfg.ProjectPrefix = strings.TrimSpace(cfg.ProjectPrefix)
	return &ZotProvider{
		cfg:        cfg,
		opts:       opts,
		baseURL:    base,
		host:       host,
		healthPath: healthPath,
		ttl:        ttl,
		httpClient: client,
	}, nil
}

// Config returns the normalized provider configuration.
func (p *ZotProvider) Config() Config { return p.cfg }

// RegistryHost returns the registry host (host:port) used in image references.
func (p *ZotProvider) RegistryHost() string { return p.host }

// ProjectName maps a Kubernetes namespace to its repository path prefix.
func (p *ZotProvider) ProjectName(namespace string) string {
	return p.cfg.ProjectPrefix + namespace
}

// OCIPrefix returns the pull/push prefix for one repository path.
func (p *ZotProvider) OCIPrefix(project string) string {
	project = strings.Trim(project, "/")
	if project == "" {
		return p.host
	}
	return p.host + "/" + project
}

// PublicOCIPrefix returns the prefix holding platform public images.
func (p *ZotProvider) PublicOCIPrefix() string {
	if p.cfg.PublicProject == "" {
		return p.host
	}
	return p.host + "/" + p.cfg.PublicProject
}

// ConsoleURL returns an empty string: Zot ships no project console.
func (p *ZotProvider) ConsoleURL(int64) string { return "" }

// ProjectAPIURL returns an empty string: Zot has no project management API.
func (p *ZotProvider) ProjectAPIURL(string) string { return "" }

// EnsureProject reports the repository path without provisioning anything:
// Zot creates repository paths implicitly on first push.
func (p *ZotProvider) EnsureProject(_ context.Context, req EnsureProjectRequest) (*Project, error) {
	name := strings.TrimSpace(req.Name)
	if name == "" {
		return nil, errors.New("registry project name is required")
	}
	return &Project{Name: name, Owner: req.Owner}, nil
}

// ProjectOwner cannot be determined: repository paths carry no ownership marker.
func (p *ZotProvider) ProjectOwner(_ context.Context, _ string) (string, bool, error) {
	return "", false, nil
}

// EnsureOIDCGroupMember is a no-op: Zot authorizes through configured users or
// an external OIDC provider, not through per-project group bindings.
func (p *ZotProvider) EnsureOIDCGroupMember(_ context.Context, _, _ string) error { return nil }

// DeleteProject is a no-op: Zot removes repository paths only when garbage
// collection runs, so the operator never deletes remotely.
func (p *ZotProvider) DeleteProject(_ context.Context, _ string) error { return nil }

// CreateRobot derives a distributable credential for one namespace. Zot has no
// robot API, so the credential is the platform-managed htpasswd/OIDC entry with
// a bounded lifetime that lets the controller schedule rotation.
func (p *ZotProvider) CreateRobot(_ context.Context, req CreateRobotRequest) (*RobotAccount, error) {
	if p.opts.PullUsername == "" || p.opts.PullSecret == "" {
		return nil, fmt.Errorf("%w: set registry pull credentials (zot provider) for %q", ErrNoStaticCredentials, req.Name)
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		name = p.opts.PullUsername
	}
	return &RobotAccount{
		ID:        credentialID(name),
		Name:      name,
		Secret:    p.opts.PullSecret,
		ExpiresAt: time.Now().Add(p.ttl).UTC(),
	}, nil
}

// DeleteRobot is a no-op: the platform owns the underlying Zot user entry.
func (p *ZotProvider) DeleteRobot(_ context.Context, _ int64) error { return nil }

// Probe verifies Zot answers its API health endpoint. A 401 still proves
// reachability because it is the standard OCI auth challenge.
func (p *ZotProvider) Probe(ctx context.Context) error {
	return probeRegistry(ctx, p.httpClient, p.baseURL+p.healthPath)
}

// credentialID derives a stable, positive identifier from a credential name so
// rotation bookkeeping keeps working without a backend-issued robot ID.
func credentialID(name string) int64 {
	const offset64 = 1469598103934665603
	var h uint64 = offset64
	for i := 0; i < len(name); i++ {
		h ^= uint64(name[i])
		h *= 1099511628211
	}
	return int64(h&0x7fffffffffffffff) + 1
}

// Ensure ZotProvider is returned only through the Provider interface.
var _ Provider = (*ZotProvider)(nil)
