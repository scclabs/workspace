package registry

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/scclabs/workspace/pkg/httpclient"
)

// defaultProbeTimeout bounds registry health probes.
const defaultProbeTimeout = 10 * time.Second

// ErrNoStaticCredentials is returned when a static-credential provider
// (generic, zot) is asked for a robot credential but no pull credential is
// configured. The controller surfaces it as a Registry condition so operators
// see the missing Secret instead of a silently anonymous pull Secret.
var ErrNoStaticCredentials = errors.New("registry provider has no static pull credentials configured")

// GenericOptions configures static or externally-managed credential
// distribution for registry backends that cannot create projects or robot
// accounts over an API (managed ACR / ECR / GAR, or any OCI registry whose
// projects are provisioned out of band).
type GenericOptions struct {
	// PullUsername and PullSecret are distributed verbatim in the namespaced
	// dockerconfigjson pull Secret. They usually mirror a platform-managed
	// Secret or a cloud workload-identity token refreshed by an external job.
	PullUsername string
	PullSecret   string
	// PullCredentialSecret is the platform Secret reference (namespace/name)
	// the credentials originate from, recorded for auditability only.
	PullCredentialSecret string
	// ExpiresAt optionally bounds the credential lifetime. Zero means the
	// credential does not expire, so no rotation is scheduled.
	ExpiresAt time.Time
}

// String renders GenericOptions for logs with the pull secret redacted.
func (o GenericOptions) String() string {
	return fmt.Sprintf("registry.GenericOptions{PullUsername:%q PullSecret:%q PullCredentialSecret:%q ExpiresAt:%s}",
		o.PullUsername, redacted(o.PullSecret), o.PullCredentialSecret,
		o.ExpiresAt.UTC().Format(time.RFC3339))
}

// GoString renders GenericOptions for %#v with the pull secret redacted.
func (o GenericOptions) GoString() string {
	return fmt.Sprintf("registry.GenericOptions{PullUsername:%q, PullSecret:%q, PullCredentialSecret:%q, ExpiresAt:%d}",
		o.PullUsername, redacted(o.PullSecret), o.PullCredentialSecret, o.ExpiresAt.Unix())
}

// GenericProvider implements Provider for backends that require no dynamic
// project or robot provisioning: EnsureProject and DeleteProject are local
// no-ops and credentials come from GenericOptions.
type GenericProvider struct {
	cfg        Config
	opts       GenericOptions
	baseURL    string
	host       string
	httpClient *http.Client
}

// NewGenericProvider validates cfg and builds a static-credential provider.
func NewGenericProvider(cfg Config, opts GenericOptions) (*GenericProvider, error) {
	base, host, client, err := normalizeProviderEndpoint(cfg)
	if err != nil {
		return nil, err
	}
	opts.PullUsername = strings.TrimSpace(opts.PullUsername)
	if opts.PullUsername != "" && !opts.ExpiresAt.IsZero() && opts.ExpiresAt.Before(time.Now()) {
		return nil, fmt.Errorf("registry provider static credential already expired at %s",
			opts.ExpiresAt.UTC().Format(time.RFC3339))
	}
	cfg.PublicProject = strings.TrimSpace(cfg.PublicProject)
	cfg.ProjectPrefix = strings.TrimSpace(cfg.ProjectPrefix)
	return &GenericProvider{cfg: cfg, opts: opts, baseURL: base, host: host, httpClient: client}, nil
}

// Config returns the normalized provider configuration.
func (p *GenericProvider) Config() Config { return p.cfg }

// RegistryHost returns the registry host (host:port) used in image references.
func (p *GenericProvider) RegistryHost() string { return p.host }

// ProjectName maps a Kubernetes namespace to its repository namespace.
func (p *GenericProvider) ProjectName(namespace string) string {
	return p.cfg.ProjectPrefix + namespace
}

// OCIPrefix returns the pull/push prefix for one repository namespace.
func (p *GenericProvider) OCIPrefix(project string) string {
	project = strings.Trim(project, "/")
	if project == "" {
		return p.host
	}
	return p.host + "/" + project
}

// PublicOCIPrefix returns the prefix holding platform public images.
func (p *GenericProvider) PublicOCIPrefix() string {
	if p.cfg.PublicProject == "" {
		return p.host
	}
	return p.host + "/" + p.cfg.PublicProject
}

// ConsoleURL returns an empty string: generic backends expose no management UI
// this operator can derive from configuration.
func (p *GenericProvider) ConsoleURL(int64) string { return "" }

// ProjectAPIURL returns an empty string: generic backends have no project API.
func (p *GenericProvider) ProjectAPIURL(string) string { return "" }

// EnsureProject reports the repository namespace without calling the backend.
// Projects are provisioned out of band, so nothing is created and nothing is
// verified against a remote ownership marker.
func (p *GenericProvider) EnsureProject(_ context.Context, req EnsureProjectRequest) (*Project, error) {
	name := strings.TrimSpace(req.Name)
	if name == "" {
		return nil, errors.New("registry project name is required")
	}
	return &Project{Name: name, Owner: req.Owner}, nil
}

// ProjectOwner cannot be determined for generic backends, so the caller is told
// the backend holds no ownership marker.
func (p *GenericProvider) ProjectOwner(_ context.Context, _ string) (string, bool, error) {
	return "", false, nil
}

// EnsureOIDCGroupMember is a no-op: generic backends authorize through the
// static credentials supplied by the platform, not through OIDC group binding.
func (p *GenericProvider) EnsureOIDCGroupMember(_ context.Context, _, _ string) error { return nil }

// DeleteProject is a no-op: the operator never deletes out-of-band projects.
func (p *GenericProvider) DeleteProject(_ context.Context, _ string) error { return nil }

// CreateRobot returns the static pull credential for the repository namespace.
// The backend holds no robot accounts, so nothing is created remotely.
func (p *GenericProvider) CreateRobot(_ context.Context, req CreateRobotRequest) (*RobotAccount, error) {
	if p.opts.PullUsername == "" || p.opts.PullSecret == "" {
		return nil, fmt.Errorf("%w: set registry pull credentials (generic provider) for %q",
			ErrNoStaticCredentials, req.Name)
	}
	name := p.opts.PullUsername
	if p.cfg.ClusterName != "" {
		name = strings.TrimSpace(req.Name)
		if name == "" {
			name = p.opts.PullUsername
		}
	}
	return &RobotAccount{
		Name:      name,
		Secret:    p.opts.PullSecret,
		ExpiresAt: p.opts.ExpiresAt,
	}, nil
}

// DeleteRobot is a no-op: static credentials are revoked by the platform, not
// by this operator.
func (p *GenericProvider) DeleteRobot(_ context.Context, _ int64) error { return nil }

// Probe verifies the registry answers an API ping. A 401 response still proves
// reachability because it is the standard OCI auth challenge.
func (p *GenericProvider) Probe(ctx context.Context) error {
	return probeRegistry(ctx, p.httpClient, p.baseURL+"/v2/")
}

// normalizeProviderEndpoint validates cfg.URL and returns the trimmed base URL,
// the registry host, and an HTTP client honoring TLS/redirect policy.
func normalizeProviderEndpoint(cfg Config) (string, string, *http.Client, error) {
	base := strings.TrimRight(strings.TrimSpace(cfg.URL), "/")
	if base == "" {
		return "", "", nil, errors.New("registry URL is required")
	}
	u, err := url.Parse(base)
	if err != nil || u.Host == "" {
		return "", "", nil, fmt.Errorf("invalid registry URL %q", base)
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
	case "http":
		if !cfg.AllowInsecureHTTP {
			return "", "", nil, fmt.Errorf("registry URL %q uses insecure http:// scheme (requires https://)", base)
		}
	default:
		return "", "", nil, fmt.Errorf("registry URL %q must use https:// scheme", base)
	}

	var client *http.Client
	if cfg.HTTPClient != nil {
		cp := *cfg.HTTPClient
		// Refuse redirects even for caller-supplied clients: a 3xx must never
		// replay the probe (and any bearer credentials) against another origin.
		cp.CheckRedirect = httpclient.RefuseRedirect
		client = &cp
	} else {
		client = httpclient.NewSafeClient(httpclient.Options{
			Timeout:               defaultProbeTimeout,
			MaxResponseBytes:      httpclient.DefaultMaxResponseBytes,
			InsecureSkipTLSVerify: cfg.Insecure,
		})
	}
	return base, u.Host, client, nil
}

// probeRegistry issues a GET against path and reports reachability.
func probeRegistry(ctx context.Context, client *http.Client, path string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, path, nil)
	if err != nil {
		return fmt.Errorf("build registry probe request: %w", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("probe registry %s: %w", path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	switch {
	case resp.StatusCode == http.StatusOK, resp.StatusCode == http.StatusUnauthorized:
		return nil
	case resp.StatusCode >= 500:
		return fmt.Errorf("registry %s is unhealthy: status %d", path, resp.StatusCode)
	default:
		return fmt.Errorf("registry %s rejected the probe: status %d", path, resp.StatusCode)
	}
}

// Ensure GenericProvider is returned only through the Provider interface.
var _ Provider = (*GenericProvider)(nil)
