// Package harbor provides a minimal Harbor v2 REST client for provisioning
// workspace projects and dual-slot pull/push robot accounts.
package harbor

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	// DefaultProjectPrefix prefixes Harbor projects created for workspaces.
	DefaultProjectPrefix = "ws-"
	// DefaultPublicProject is the Harbor project holding platform public images.
	DefaultPublicProject = "public"
	// DefaultRobotTTL is the default lifetime of provisioned robot accounts (30d).
	DefaultRobotTTL = 30 * 24 * time.Hour
	// DefaultRotationGracePeriod is how long an old robot slot stays active after Secret switch.
	DefaultRotationGracePeriod = 10 * time.Minute
	// DefaultRotationThreshold triggers rotation when remaining TTL falls below 20%.
	DefaultRotationThreshold = 0.2
)

// Config configures Harbor project and robot orchestration.
type Config struct {
	URL                 string
	Username            string
	Password            string
	Insecure            bool
	ProjectPrefix       string
	PublicProject       string
	StorageQuotaBytes   int64
	RobotTTL            time.Duration
	RotationGracePeriod time.Duration
	RotationThreshold   float64
	HTTPClient          *http.Client
}

// Client talks to Harbor's /api/v2.0 endpoints.
type Client struct {
	cfg        Config
	baseURL    string
	httpClient *http.Client
}

// Robot represents a Harbor robot account.
type Robot struct {
	ID        int64     `json:"id"`
	Name      string    `json:"name"`
	Secret    string    `json:"secret,omitempty"`
	ExpiresAt time.Time `json:"-"`
}

// Access describes one Harbor permission action on a resource.
type Access struct {
	Resource string `json:"resource"`
	Action   string `json:"action"`
}

// Permission scopes a set of Access rules to one Harbor project namespace.
type Permission struct {
	Kind      string   `json:"kind"`
	Namespace string   `json:"namespace"`
	Access    []Access `json:"access"`
}

// CreateRobotRequest describes a system-level robot scoped to specific projects.
type CreateRobotRequest struct {
	Name        string       `json:"name"`
	Description string       `json:"description,omitempty"`
	Level       string       `json:"level"`
	Duration    int64        `json:"duration"`
	Permissions []Permission `json:"permissions"`
}

// NewClient creates a Harbor v2 client with defaults applied.
func NewClient(cfg Config) (*Client, error) {
	base := strings.TrimRight(strings.TrimSpace(cfg.URL), "/")
	if base == "" {
		return nil, errors.New("harbor URL is required")
	}
	if cfg.ProjectPrefix == "" {
		cfg.ProjectPrefix = DefaultProjectPrefix
	}
	if cfg.PublicProject == "" {
		cfg.PublicProject = DefaultPublicProject
	}
	if cfg.RobotTTL <= 0 {
		cfg.RobotTTL = DefaultRobotTTL
	}
	if cfg.RotationGracePeriod <= 0 {
		cfg.RotationGracePeriod = DefaultRotationGracePeriod
	}
	if cfg.RotationThreshold <= 0 || cfg.RotationThreshold >= 1 {
		cfg.RotationThreshold = DefaultRotationThreshold
	}
	hc := cfg.HTTPClient
	if hc == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		if cfg.Insecure {
			//nolint:gosec // explicitly configured via --harbor-insecure
			tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
		}
		hc = &http.Client{Transport: tr, Timeout: 30 * time.Second}
	}
	return &Client{cfg: cfg, baseURL: base, httpClient: hc}, nil
}

// Config returns the normalized Harbor configuration.
func (c *Client) Config() Config { return c.cfg }

// RegistryHost returns the registry host[:port] used as the auth key in dockerconfigjson.
func (c *Client) RegistryHost() string {
	u, err := url.Parse(c.baseURL)
	if err == nil && u.Host != "" {
		return u.Host
	}
	s := strings.TrimPrefix(strings.TrimPrefix(c.baseURL, "https://"), "http://")
	return strings.TrimRight(s, "/")
}

// ProjectName returns the Harbor project name for a workspace.
func (c *Client) ProjectName(workspace string) string {
	return strings.ToLower(c.cfg.ProjectPrefix + workspace)
}

type harborProject struct {
	ProjectID int64  `json:"project_id"`
	Name      string `json:"name"`
}

type createProjectRequest struct {
	ProjectName  string `json:"project_name"`
	Public       bool   `json:"public"`
	StorageLimit *int64 `json:"storage_limit,omitempty"`
}

// EnsureProject creates a private Harbor project if it does not already exist
// and returns its numeric project ID.
func (c *Client) EnsureProject(ctx context.Context, name string, storageQuotaBytes int64) (int64, error) {
	if p, found, err := c.getProject(ctx, name); err != nil {
		return 0, err
	} else if found {
		return p.ProjectID, nil
	}

	reqBody := createProjectRequest{
		ProjectName: name,
		Public:      false,
	}
	if storageQuotaBytes != 0 {
		reqBody.StorageLimit = &storageQuotaBytes
	}
	status, body, err := c.doJSON(ctx, http.MethodPost, "/api/v2.0/projects", reqBody)
	if err != nil {
		return 0, err
	}
	if status != http.StatusCreated && status != http.StatusConflict {
		return 0, fmt.Errorf("create harbor project %q: status %d: %s", name, status, strings.TrimSpace(string(body)))
	}
	p, found, err := c.getProject(ctx, name)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, fmt.Errorf("harbor project %q not found after creation", name)
	}
	return p.ProjectID, nil
}

func (c *Client) getProject(ctx context.Context, name string) (*harborProject, bool, error) {
	status, body, err := c.doJSON(ctx, http.MethodGet, "/api/v2.0/projects/"+url.PathEscape(name), nil)
	if err != nil {
		return nil, false, err
	}
	if status == http.StatusNotFound {
		return nil, false, nil
	}
	if status != http.StatusOK {
		return nil, false, fmt.Errorf("get harbor project %q: status %d: %s", name, status, strings.TrimSpace(string(body)))
	}
	var p harborProject
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, false, fmt.Errorf("decode harbor project %q: %w", name, err)
	}
	return &p, true, nil
}

type rawRobot struct {
	ID        int64  `json:"id"`
	Name      string `json:"name"`
	Secret    string `json:"secret,omitempty"`
	ExpiresAt int64  `json:"expires_at"`
}

// CreateRobot creates a Harbor system-level robot account. If a robot with the
// same short name already exists (409 Conflict), it deletes the stale robot and
// recreates it so the caller always receives a valid secret.
func (c *Client) CreateRobot(ctx context.Context, req CreateRobotRequest) (*Robot, error) {
	if req.Level == "" {
		req.Level = "system"
	}
	if req.Duration == 0 {
		days := max(int64(c.cfg.RobotTTL.Hours()/24), 1)
		req.Duration = days
	}

	status, body, err := c.doJSON(ctx, http.MethodPost, "/api/v2.0/robots", req)
	if err != nil {
		return nil, err
	}
	if status == http.StatusConflict {
		if err := c.deleteRobotByName(ctx, req.Name); err != nil {
			return nil, err
		}
		status, body, err = c.doJSON(ctx, http.MethodPost, "/api/v2.0/robots", req)
		if err != nil {
			return nil, err
		}
	}
	if status != http.StatusCreated && status != http.StatusOK {
		return nil, fmt.Errorf("create harbor robot %q: status %d: %s", req.Name, status, strings.TrimSpace(string(body)))
	}
	var rr rawRobot
	if err := json.Unmarshal(body, &rr); err != nil {
		return nil, fmt.Errorf("decode harbor robot %q: %w", req.Name, err)
	}
	exp := time.Now().UTC().Add(time.Duration(req.Duration) * 24 * time.Hour)
	if rr.ExpiresAt > 0 {
		exp = time.Unix(rr.ExpiresAt, 0).UTC()
	}
	return &Robot{
		ID:        rr.ID,
		Name:      rr.Name,
		Secret:    rr.Secret,
		ExpiresAt: exp,
	}, nil
}

func (c *Client) deleteRobotByName(ctx context.Context, shortName string) error {
	q := url.QueryEscape("name=~" + shortName)
	status, body, err := c.doJSON(ctx, http.MethodGet, "/api/v2.0/robots?page_size=50&q="+q, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("list harbor robots for %q: status %d: %s", shortName, status, strings.TrimSpace(string(body)))
	}
	var list []rawRobot
	if err := json.Unmarshal(body, &list); err != nil {
		return fmt.Errorf("decode harbor robot list: %w", err)
	}
	for _, r := range list {
		if r.Name == shortName || strings.HasSuffix(r.Name, "$"+shortName) || strings.HasSuffix(r.Name, "+"+shortName) {
			if err := c.DeleteRobot(ctx, r.ID); err != nil {
				return err
			}
		}
	}
	return nil
}

// DeleteRobot deletes a Harbor robot by ID. Missing robots (404) are ignored.
func (c *Client) DeleteRobot(ctx context.Context, id int64) error {
	if id <= 0 {
		return nil
	}
	status, body, err := c.doJSON(ctx, http.MethodDelete, fmt.Sprintf("/api/v2.0/robots/%d", id), nil)
	if err != nil {
		return err
	}
	if status == http.StatusNotFound || status == http.StatusOK || status == http.StatusNoContent {
		return nil
	}
	return fmt.Errorf("delete harbor robot %d: status %d: %s", id, status, strings.TrimSpace(string(body)))
}

func (c *Client) doJSON(ctx context.Context, method, path string, payload any) (int, []byte, error) {
	var bodyReader io.Reader
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return 0, nil, err
		}
		bodyReader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return 0, nil, err
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	if c.cfg.Username != "" {
		req.SetBasicAuth(c.cfg.Username, c.cfg.Password)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, data, nil
}

// DockerConfigJSON builds a kubernetes.io/dockerconfigjson payload for a single registry host.
func DockerConfigJSON(host, username, secret string) ([]byte, error) {
	auth := base64.StdEncoding.EncodeToString([]byte(username + ":" + secret))
	doc := map[string]any{
		"auths": map[string]any{
			host: map[string]string{
				"username": username,
				"password": secret,
				"auth":     auth,
			},
		},
	}
	return json.Marshal(doc)
}
