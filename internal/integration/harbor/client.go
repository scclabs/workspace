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

package harbor

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"golang.org/x/time/rate"
)

// Compile-time check that *Client implements Provider.
var _ Provider = (*Client)(nil)

const (
	// DefaultProjectPrefix prefixes Harbor projects created for namespaces.
	// Empty means 1:1 with the Kubernetes namespace name.
	DefaultProjectPrefix = ""
	// DefaultPublicProject is the Harbor project holding platform public images.
	DefaultPublicProject = "public"
	// DefaultStorageQuotaBytes is the default Harbor project storage limit (-1 = unlimited).
	DefaultStorageQuotaBytes int64 = -1
	// DefaultRobotTTL is the default lifetime of provisioned pull robot accounts (30d).
	DefaultRobotTTL = 30 * 24 * time.Hour
	// DefaultRotationGracePeriod is how long an old robot slot stays active after Secret switch.
	DefaultRotationGracePeriod = 10 * time.Minute
	// DefaultRotationThreshold triggers rotation when remaining TTL falls below 20%.
	DefaultRotationThreshold = 0.2
	// OwnerLabelName is the Harbor project-scoped label recording ownership.
	OwnerLabelName = "scclabs.dev/owner"
	// DefaultMaxResponseBytes caps buffered Harbor API response bodies at 1 MiB.
	DefaultMaxResponseBytes int64 = 1 << 20
	// DefaultRateLimitQPS is the default client-side Harbor API QPS limit.
	DefaultRateLimitQPS float64 = 20
	// DefaultRateLimitBurst is the default client-side Harbor API burst capacity.
	DefaultRateLimitBurst = 40

	maxErrorBodyBytes     = 512
	robotListPageSize     = 100
	maxRobotListPages     = 100
	defaultIdleConns      = 100
	defaultHostConns      = 64
	defaultHTTPTimeout    = 30 * time.Second
	defaultDialTimeout    = 5 * time.Second
	defaultKeepAlive      = 30 * time.Second
	defaultTLSTimeout     = 5 * time.Second
	defaultHeaderTimeout  = 10 * time.Second
	defaultIdleTimeout    = 90 * time.Second
	projectsAPIPathPrefix = "/api/v2.0/projects/"

	circuitFailureThreshold = 5
	circuitOpenDuration     = 30 * time.Second
)

type circuitBreaker struct {
	mu                  sync.Mutex
	consecutiveFailures int
	openUntil           time.Time
	halfOpenInFlight    bool
}

func (cb *circuitBreaker) allow(now time.Time) (allowed, halfOpen bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.openUntil.IsZero() {
		return true, false
	}
	if now.Before(cb.openUntil) {
		return false, false
	}
	if cb.halfOpenInFlight {
		return false, false
	}
	cb.halfOpenInFlight = true
	return true, true
}

func (cb *circuitBreaker) releaseHalfOpen() {
	cb.mu.Lock()
	cb.halfOpenInFlight = false
	cb.mu.Unlock()
}

func (cb *circuitBreaker) recordSuccess() {
	cb.mu.Lock()
	cb.consecutiveFailures = 0
	cb.openUntil = time.Time{}
	cb.halfOpenInFlight = false
	cb.mu.Unlock()
}

func (cb *circuitBreaker) recordFailure(now time.Time) {
	cb.mu.Lock()
	cb.halfOpenInFlight = false
	cb.consecutiveFailures++
	if cb.consecutiveFailures >= circuitFailureThreshold {
		cb.openUntil = now.Add(circuitOpenDuration)
	}
	cb.mu.Unlock()
}

// Client talks to Harbor's /api/v2.0 endpoints.
type Client struct {
	cfg          Config
	baseURL      string
	registryHost string
	httpClient   *http.Client
	limiter      *rate.Limiter
	cb           *circuitBreaker
}

func refuseRedirect(*http.Request, []*http.Request) error {
	return ErrRedirectDisallowed
}

// LoadRootCAs loads PEM certificates from caFile and appends them to a copy of the
// system certificate pool. If caFile is empty, nil is returned.
func LoadRootCAs(caFile string) (*x509.CertPool, error) {
	caFile = strings.TrimSpace(caFile)
	if caFile == "" {
		return nil, nil
	}
	pemBytes, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read custom CA bundle %q: %w", caFile, err)
	}
	pool, err := x509.SystemCertPool()
	if err != nil || pool == nil {
		pool = x509.NewCertPool()
	}
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, fmt.Errorf("custom CA bundle %q contains no valid PEM certificates", caFile)
	}
	return pool, nil
}

func newHardenedHTTPClient(insecure bool, rootCAs *x509.CertPool) *http.Client {
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   defaultDialTimeout,
			KeepAlive: defaultKeepAlive,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          defaultIdleConns,
		MaxIdleConnsPerHost:   defaultHostConns,
		MaxConnsPerHost:       defaultHostConns,
		IdleConnTimeout:       defaultIdleTimeout,
		TLSHandshakeTimeout:   defaultTLSTimeout,
		ResponseHeaderTimeout: defaultHeaderTimeout,
		ExpectContinueTimeout: time.Second,
	}
	if insecure || rootCAs != nil {
		transport.TLSClientConfig = &tls.Config{
			InsecureSkipVerify: insecure, //nolint:gosec // explicit opt-in --harbor-insecure flag
			RootCAs:            rootCAs,
		}
	}
	return &http.Client{
		Transport:     transport,
		Timeout:       defaultHTTPTimeout,
		CheckRedirect: refuseRedirect,
	}
}

func readLimited(r io.Reader, limit int64) ([]byte, error) {
	if r == nil {
		return nil, errors.New("nil response body")
	}
	if limit <= 0 {
		limit = DefaultMaxResponseBytes
	}
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return data[:limit], ErrResponseTooLarge
	}
	return data, nil
}

// NewClient creates a Harbor v2 client with defaults applied.
// Plain http:// URLs are rejected unless cfg.AllowInsecureHTTP is true.
func NewClient(cfg Config) (*Client, error) {
	base := strings.TrimRight(strings.TrimSpace(cfg.URL), "/")
	if base == "" {
		return nil, errors.New("harbor URL is required")
	}
	u, err := url.Parse(base)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("invalid harbor URL %q", base)
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("harbor URL must not contain embedded userinfo, query parameters, or fragments")
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
	case "http":
		if !cfg.AllowInsecureHTTP {
			return nil, fmt.Errorf("harbor URL %q uses insecure http:// scheme (requires https://)", base)
		}
	default:
		return nil, fmt.Errorf("harbor URL %q must use https:// scheme", base)
	}
	cfg.PublicProject = strings.TrimSpace(cfg.PublicProject)
	if cfg.RobotTTL <= 0 {
		cfg.RobotTTL = DefaultRobotTTL
	}
	if cfg.RotationGracePeriod <= 0 {
		cfg.RotationGracePeriod = DefaultRotationGracePeriod
	}
	if cfg.RotationThreshold <= 0 || cfg.RotationThreshold >= 1 {
		cfg.RotationThreshold = DefaultRotationThreshold
	}
	var hc *http.Client
	if cfg.HTTPClient != nil {
		cp := *cfg.HTTPClient
		cp.CheckRedirect = refuseRedirect
		hc = &cp
	} else {
		rootCAs, cerr := LoadRootCAs(cfg.CAFile)
		if cerr != nil {
			return nil, fmt.Errorf("load harbor CA file: %w", cerr)
		}
		hc = newHardenedHTTPClient(cfg.Insecure, rootCAs)
	}
	var limiter *rate.Limiter
	if cfg.RateLimitQPS > 0 {
		burst := cfg.RateLimitBurst
		if burst <= 0 {
			burst = max(int(cfg.RateLimitQPS*2), 1)
		}
		limiter = rate.NewLimiter(rate.Limit(cfg.RateLimitQPS), burst)
	}
	return &Client{
		cfg:          cfg,
		baseURL:      base,
		registryHost: u.Host,
		httpClient:   hc,
		limiter:      limiter,
		cb:           &circuitBreaker{},
	}, nil
}

// Config returns the normalized Harbor configuration.
func (c *Client) Config() Config { return c.cfg }

// BaseURL returns the normalized Harbor base URL without a trailing slash.
func (c *Client) BaseURL() string { return c.baseURL }

// RegistryHost returns the registry host[:port] used as the auth key in dockerconfigjson.
func (c *Client) RegistryHost() string { return c.registryHost }

// ProjectName returns the Harbor project name for a Kubernetes namespace.
func (c *Client) ProjectName(namespace string) string {
	return strings.ToLower(c.cfg.ProjectPrefix + namespace)
}

// OCIPrefix returns the OCI image prefix for a project (host/project).
func (c *Client) OCIPrefix(project string) string {
	return c.registryHost + "/" + project
}

// PublicOCIPrefix returns the OCI image prefix for the configured public project.
func (c *Client) PublicOCIPrefix() string {
	if c.cfg.PublicProject == "" {
		return ""
	}
	return c.registryHost + "/" + c.cfg.PublicProject
}

// ConsoleURL returns the Harbor Web UI URL for a numeric project ID.
func (c *Client) ConsoleURL(projectID int64) string {
	if projectID <= 0 {
		return c.baseURL + "/harbor/projects"
	}
	return fmt.Sprintf("%s/harbor/projects/%d/repositories", c.baseURL, projectID)
}

type harborProject struct {
	ProjectID int64             `json:"project_id"`
	Name      string            `json:"name"`
	Metadata  map[string]string `json:"metadata,omitempty"`
}

func projectFromHarbor(p *harborProject, owner string, created bool, used *int64) *Project {
	out := &Project{
		ProjectID:        p.ProjectID,
		Name:             p.Name,
		Owner:            owner,
		Created:          created,
		StorageUsedBytes: used,
	}
	if p.Metadata != nil {
		out.HasMetadata = true
		if raw, ok := p.Metadata["auto_scan"]; ok {
			b := strings.EqualFold(strings.TrimSpace(raw), "true")
			out.AutoScan = &b
		}
		if raw := strings.TrimSpace(p.Metadata["retention_id"]); raw != "" {
			if id, err := strconv.ParseInt(raw, 10, 64); err == nil && id > 0 {
				out.RetentionID = id
			}
		}
	}
	return out
}

type createProjectRequest struct {
	ProjectName  string `json:"project_name"`
	Public       bool   `json:"public"`
	StorageLimit *int64 `json:"storage_limit,omitempty"`
}

type harborLabel struct {
	ID          int64  `json:"id,omitempty"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Scope       string `json:"scope"`
	ProjectID   int64  `json:"project_id"`
}

type harborQuota struct {
	ID   int64            `json:"id"`
	Hard map[string]int64 `json:"hard"`
	Used map[string]int64 `json:"used,omitempty"`
}

// EnsureProject creates a private Harbor project if it does not already exist,
// enforces ownership via Harbor project-scoped labels, and syncs storage quota.
func (c *Client) EnsureProject(ctx context.Context, req EnsureProjectRequest) (*Project, error) {
	p, found, err := c.getProject(ctx, req.Name)
	if err != nil {
		return nil, err
	}
	if !found {
		created, err := c.createProject(ctx, req)
		if err != nil {
			return nil, err
		}
		if created {
			return c.finishCreatedProject(ctx, req)
		}
		// Another caller created it between our lookup and POST: fall through to
		// the ownership check instead of stamping our label on their project.
		p, found, err = c.getProject(ctx, req.Name)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, fmt.Errorf("harbor project %q reported as existing but not found", req.Name)
		}
	}

	owner, labelExists, err := c.getProjectOwnerLabel(ctx, p.ProjectID)
	if err != nil {
		return nil, err
	}
	if req.Owner != "" && (!labelExists || owner != req.Owner) {
		// Only projects with NO owner label at all may be claimed (by KnownProjectID or explicit AllowAdopt).
		// Projects carrying an owner label (even with an empty description) or owned by another
		// tenant/cluster must NEVER be adopted via tenant spec (SEC-06).
		claim := !labelExists && (req.ClaimUnlabeled ||
			(req.KnownProjectID > 0 && req.KnownProjectID == p.ProjectID) ||
			req.AllowAdopt)
		if !claim {
			holder := owner
			if holder == "" {
				if labelExists {
					holder = "labeled-empty"
				} else {
					holder = "unmanaged"
				}
			}
			return nil, fmt.Errorf(
				"%w: harbor project %q is owned by %s (expected %s)",
				ErrProjectConflict, req.Name, holder, req.Owner,
			)
		}
		if err := c.setProjectOwnerLabel(ctx, p.ProjectID, req.Owner); err != nil {
			return nil, err
		}
		owner = req.Owner
	}
	var usedBytes *int64
	if req.StorageQuotaBytes != 0 && (req.Owner == "" || owner == req.Owner) {
		usedBytes, err = c.syncProjectQuota(ctx, p.ProjectID, req.StorageQuotaBytes)
		if err != nil {
			return nil, err
		}
	}
	return projectFromHarbor(p, owner, false, usedBytes), nil
}

func (c *Client) finishCreatedProject(ctx context.Context, req EnsureProjectRequest) (*Project, error) {
	p, found, err := c.getProject(ctx, req.Name)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("harbor project %q not found after creation", req.Name)
	}
	if req.Owner != "" {
		var labelErr error
		for attempt := range 3 {
			if labelErr = c.setProjectOwnerLabel(ctx, p.ProjectID, req.Owner); labelErr == nil {
				break
			}
			if errors.Is(labelErr, ErrProjectConflict) {
				return nil, labelErr
			}
			select {
			case <-ctx.Done():
				// Return partial Project with ProjectID so caller persists KnownProjectID (BUG-01).
				return projectFromHarbor(p, "", true, nil), ctx.Err()
			case <-time.After(time.Duration(attempt+1) * 100 * time.Millisecond):
			}
		}
		if labelErr != nil {
			// Return partial Project with ProjectID so caller persists KnownProjectID and
			// avoids permanent ErrProjectConflict deadlock on retry (BUG-01).
			return projectFromHarbor(p, "", true, nil), labelErr
		}
	}
	var usedBytes *int64
	if req.StorageQuotaBytes != 0 {
		usedBytes, _ = c.syncProjectQuota(ctx, p.ProjectID, req.StorageQuotaBytes)
	}
	return projectFromHarbor(p, req.Owner, true, usedBytes), nil
}

// createProject POSTs a private project; it reports false when the project
// already exists (409).
func (c *Client) createProject(ctx context.Context, req EnsureProjectRequest) (bool, error) {
	reqBody := createProjectRequest{ProjectName: req.Name, Public: false}
	if req.StorageQuotaBytes != 0 {
		reqBody.StorageLimit = &req.StorageQuotaBytes
	}
	status, body, err := c.doJSON(ctx, http.MethodPost, "/api/v2.0/projects", reqBody)
	if err != nil {
		return false, err
	}
	switch status {
	case http.StatusCreated:
		return true, nil
	case http.StatusConflict:
		return false, nil
	default:
		return false, fmt.Errorf(
			"create harbor project %q: status %d: %s",
			req.Name, status, sanitizeErrorBody(body),
		)
	}
}

// ProjectOwner returns the ownership marker of an existing project ("" when
// unlabeled) and whether the project exists.
func (c *Client) ProjectOwner(ctx context.Context, name string) (string, bool, error) {
	p, found, err := c.getProject(ctx, name)
	if err != nil || !found {
		return "", found, err
	}
	owner, _, err := c.getProjectOwnerLabel(ctx, p.ProjectID)
	return owner, true, err
}

func (c *Client) getProjectOwnerLabel(ctx context.Context, projectID int64) (string, bool, error) {
	path := fmt.Sprintf(
		"/api/v2.0/labels?scope=p&project_id=%d&page_size=100&name=%s",
		projectID, url.QueryEscape(OwnerLabelName),
	)
	status, body, err := c.doJSON(ctx, http.MethodGet, path, nil)
	if err != nil {
		return "", false, err
	}
	if status == http.StatusNotFound {
		return "", false, nil
	}
	if status != http.StatusOK {
		return "", false, fmt.Errorf(
			"list harbor project %d labels: status %d: %s",
			projectID, status, sanitizeErrorBody(body),
		)
	}
	var labels []harborLabel
	if err := json.Unmarshal(body, &labels); err != nil {
		return "", false, fmt.Errorf("decode harbor project %d labels: %w", projectID, err)
	}
	for _, l := range labels {
		if l.Name == OwnerLabelName {
			return strings.TrimSpace(l.Description), true, nil
		}
	}
	return "", false, nil
}

func (c *Client) setProjectOwnerLabel(ctx context.Context, projectID int64, owner string) error {
	payload := harborLabel{
		Name:        OwnerLabelName,
		Description: owner,
		Scope:       "p",
		ProjectID:   projectID,
	}
	status, body, err := c.doJSON(ctx, http.MethodPost, "/api/v2.0/labels", payload)
	if err != nil {
		return err
	}
	if status == http.StatusCreated || status == http.StatusOK {
		return nil
	}
	if status == http.StatusConflict {
		// Re-read the label to verify whether we actually own it or lost a race (SEC-06).
		actualOwner, exists, rerr := c.getProjectOwnerLabel(ctx, projectID)
		if rerr != nil {
			return fmt.Errorf("verify harbor owner label on project %d after conflict: %w", projectID, rerr)
		}
		if exists && actualOwner == owner {
			return nil
		}
		holder := actualOwner
		if holder == "" {
			holder = "labeled-empty"
		}
		return fmt.Errorf(
			"%w: harbor project %d owner label conflict (actual %s, expected %s)",
			ErrProjectConflict, projectID, holder, owner,
		)
	}
	return fmt.Errorf(
		"create harbor owner label on project %d: status %d: %s",
		projectID, status, sanitizeErrorBody(body),
	)
}

func (c *Client) syncProjectQuota(ctx context.Context, projectID, storageBytes int64) (*int64, error) {
	path := fmt.Sprintf("/api/v2.0/quotas?reference=project&reference_id=%d", projectID)
	status, body, err := c.doJSON(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if status == http.StatusNotFound {
		return nil, nil
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf(
			"list harbor project %d quotas: status %d: %s",
			projectID, status, sanitizeErrorBody(body),
		)
	}
	var quotas []harborQuota
	if err := json.Unmarshal(body, &quotas); err != nil {
		return nil, fmt.Errorf("decode harbor project %d quotas: %w", projectID, err)
	}
	if len(quotas) == 0 {
		return nil, nil
	}
	q := quotas[0]
	var used *int64
	if v, ok := q.Used["storage"]; ok {
		vCopy := v
		used = &vCopy
	}
	if cur, ok := q.Hard["storage"]; ok && cur == storageBytes {
		return used, nil
	}
	update := map[string]any{"hard": map[string]int64{"storage": storageBytes}}
	uStatus, uBody, err := c.doJSON(ctx, http.MethodPut, fmt.Sprintf("/api/v2.0/quotas/%d", q.ID), update)
	if err != nil {
		return used, err
	}
	if uStatus != http.StatusOK && uStatus != http.StatusNoContent {
		return used, fmt.Errorf("update harbor quota %d: status %d: %s", q.ID, uStatus, sanitizeErrorBody(uBody))
	}
	return used, nil
}

// DeleteProject deletes an empty Harbor project by name. Missing projects (404) are ignored.
func (c *Client) DeleteProject(ctx context.Context, name string) error {
	if strings.TrimSpace(name) == "" {
		return nil
	}
	status, body, err := c.doJSON(ctx, http.MethodDelete, projectsAPIPathPrefix+url.PathEscape(name), nil)
	if err != nil {
		return err
	}
	switch status {
	case http.StatusOK, http.StatusNoContent, http.StatusNotFound:
		return nil
	case http.StatusPreconditionFailed:
		return fmt.Errorf("%w: %q: %s", ErrProjectNotEmpty, name, sanitizeErrorBody(body))
	}
	return fmt.Errorf("delete harbor project %q: status %d: %s", name, status, sanitizeErrorBody(body))
}

func (c *Client) getProject(ctx context.Context, name string) (*harborProject, bool, error) {
	status, body, err := c.doJSON(ctx, http.MethodGet, projectsAPIPathPrefix+url.PathEscape(name), nil)
	if err != nil {
		return nil, false, err
	}
	if status == http.StatusNotFound {
		return nil, false, nil
	}
	if status == http.StatusForbidden {
		// Harbor answers 403 instead of 404 to non-admin principals (system
		// robots) reading a missing project. HEAD /projects?project_name= tells
		// the two apart without project-scoped permissions.
		exists, headErr := c.projectExists(ctx, name)
		if headErr == nil && !exists {
			return nil, false, nil
		}
	}
	if status != http.StatusOK {
		return nil, false, fmt.Errorf("get harbor project %q: status %d: %s", name, status, sanitizeErrorBody(body))
	}
	var p harborProject
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, false, fmt.Errorf("decode harbor project %q: %w", name, err)
	}
	return &p, true, nil
}

// projectExists checks a project name via HEAD /projects?project_name=, which
// returns 200 or 404 for any authenticated principal.
func (c *Client) projectExists(ctx context.Context, name string) (bool, error) {
	path := "/api/v2.0/projects?project_name=" + url.QueryEscape(name)
	status, body, err := c.doJSON(ctx, http.MethodHead, path, nil)
	if err != nil {
		return false, err
	}
	switch status {
	case http.StatusOK:
		return true, nil
	case http.StatusNotFound:
		return false, nil
	}
	return false, fmt.Errorf("check harbor project %q: status %d: %s", name, status, sanitizeErrorBody(body))
}

type rawRobot struct {
	ID           int64             `json:"id"`
	Name         string            `json:"name"`
	Level        string            `json:"level,omitempty"`
	Secret       string            `json:"secret,omitempty"`
	Duration     int64             `json:"duration,omitempty"`
	CreationTime string            `json:"creation_time,omitempty"`
	ExpiresAt    int64             `json:"expires_at"`
	Permissions  []RobotPermission `json:"permissions,omitempty"`
}

func parseHarborTimestamp(raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	if ts, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return ts.UTC()
	}
	if ts, err := time.Parse(time.RFC3339, raw); err == nil {
		return ts.UTC()
	}
	return time.Time{}
}

// GetRobot fetches a Harbor robot by ID so callers can verify robot ownership
// and scope before deletion (SEC-02). Missing robots return (nil, false, nil).
func (c *Client) GetRobot(ctx context.Context, id int64) (*RobotAccount, bool, error) {
	if id <= 0 {
		return nil, false, nil
	}
	status, body, err := c.doJSON(ctx, http.MethodGet, fmt.Sprintf("/api/v2.0/robots/%d", id), nil)
	if err != nil {
		return nil, false, err
	}
	if status == http.StatusNotFound {
		return nil, false, nil
	}
	if status != http.StatusOK {
		return nil, false, fmt.Errorf("get harbor robot %d: status %d: %s", id, status, sanitizeErrorBody(body))
	}
	var rr rawRobot
	if err := json.Unmarshal(body, &rr); err != nil {
		return nil, false, fmt.Errorf("decode harbor robot %d: %w", id, err)
	}
	var exp time.Time
	if rr.ExpiresAt > 0 {
		exp = time.Unix(rr.ExpiresAt, 0).UTC()
	}
	return &RobotAccount{
		ID:           rr.ID,
		Name:         rr.Name,
		Level:        rr.Level,
		Duration:     rr.Duration,
		CreationTime: parseHarborTimestamp(rr.CreationTime),
		ExpiresAt:    exp,
		Permissions:  rr.Permissions,
	}, true, nil
}

// CreateRobot creates a Harbor system-level robot account. If a robot with the
// same short name already exists (409 Conflict), it deletes the stale robot and
// recreates it so the caller always receives a valid secret.
func (c *Client) CreateRobot(ctx context.Context, req CreateRobotRequest) (*RobotAccount, error) {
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
		if err := c.deleteRobotByName(ctx, req.Name, req.Level, req.Permissions); err != nil {
			return nil, err
		}
		status, body, err = c.doJSON(ctx, http.MethodPost, "/api/v2.0/robots", req)
		if err != nil {
			return nil, err
		}
	}
	if status != http.StatusCreated && status != http.StatusOK {
		return nil, fmt.Errorf("create harbor robot %q: status %d: %s", req.Name, status, sanitizeErrorBody(body))
	}
	var rr rawRobot
	if err := json.Unmarshal(body, &rr); err != nil {
		return nil, fmt.Errorf("decode harbor robot %q: %w", req.Name, err)
	}
	exp := time.Now().UTC().Add(time.Duration(req.Duration) * 24 * time.Hour)
	if rr.ExpiresAt > 0 {
		exp = time.Unix(rr.ExpiresAt, 0).UTC()
	}
	return &RobotAccount{
		ID:        rr.ID,
		Name:      rr.Name,
		Secret:    rr.Secret,
		ExpiresAt: exp,
	}, nil
}

// MatchesExactRobotName reports whether a Harbor full robot name (e.g. "robot$foo")
// matches the given short name.
func MatchesExactRobotName(fullName, shortName string) bool {
	return matchesExactRobotName(fullName, shortName)
}

func matchesExactRobotName(fullName, shortName string) bool {
	if shortName == "" {
		return false
	}
	if fullName == shortName {
		return true
	}
	if idx := strings.LastIndexAny(fullName, "$+"); idx >= 0 {
		return fullName[idx+1:] == shortName
	}
	return false
}

func (c *Client) deleteRobotByName(ctx context.Context, shortName, level string, expectedPerms []RobotPermission) error {
	// Fast path: try exact name query first to avoid Harbor ILIKE full-table scans (PERF-03).
	if found, err := c.deleteRobotByQuery(ctx, "name="+shortName, shortName, level, expectedPerms, 1); err != nil || found {
		return err
	}
	_, err := c.deleteRobotByQuery(ctx, "name=~"+shortName, shortName, level, expectedPerms, maxRobotListPages)
	return err
}

// robotPermissionsMatchScope verifies that an existing Harbor robot's permission
// namespaces are a subset of the caller's expected project scope so a 409 name
// collision can never delete another Workspace's or platform CI robot (SEC-05).
func robotPermissionsMatchScope(existing, expected []RobotPermission) bool {
	if len(expected) == 0 {
		return true
	}
	if len(existing) == 0 || len(existing) > max(len(expected), 2) {
		return false
	}
	primaryNS := ""
	allowedNS := make(map[string]bool, len(expected))
	for _, p := range expected {
		if p.Kind == harborScopeProject && p.Namespace != "" {
			if primaryNS == "" {
				primaryNS = p.Namespace
			}
			allowedNS[p.Namespace] = true
		}
	}
	hasPrimary := primaryNS == ""
	extraPullProjects := 0
	for _, p := range existing {
		if p.Kind != harborScopeProject || p.Namespace == "" || p.Namespace == "*" || len(p.Access) == 0 {
			return false
		}
		for _, a := range p.Access {
			if a.Action != "pull" {
				return false
			}
		}
		if p.Namespace == primaryNS {
			hasPrimary = true
		}
		if !allowedNS[p.Namespace] {
			extraPullProjects++
			if extraPullProjects > 1 {
				return false
			}
		}
	}
	return hasPrimary
}

func (c *Client) deleteRobotByQuery(
	ctx context.Context, rawQuery, shortName, level string, expectedPerms []RobotPermission, maxPages int,
) (bool, error) {
	q := url.QueryEscape(rawQuery)
	for page := 1; page <= maxPages; page++ {
		path := fmt.Sprintf("/api/v2.0/robots?page=%d&page_size=%d&q=%s", page, robotListPageSize, q)
		status, body, err := c.doJSON(ctx, http.MethodGet, path, nil)
		if err != nil {
			return false, err
		}
		if status != http.StatusOK {
			return false, fmt.Errorf(
				"list harbor robots for %q: status %d: %s",
				shortName, status, sanitizeErrorBody(body),
			)
		}
		var list []rawRobot
		if err := json.Unmarshal(body, &list); err != nil {
			return false, fmt.Errorf("decode harbor robot list: %w", err)
		}
		if len(list) == 0 {
			return false, nil
		}
		for _, r := range list {
			if level != "" && r.Level != "" && r.Level != level {
				continue
			}
			if matchesExactRobotName(r.Name, shortName) {
				if !robotPermissionsMatchScope(r.Permissions, expectedPerms) {
					return true, fmt.Errorf(
						"harbor robot %q (id=%d) belongs to a different project/permission scope; refusing to delete on 409 conflict: %w",
						r.Name, r.ID, ErrProjectConflict,
					)
				}
				return true, c.DeleteRobot(ctx, r.ID)
			}
		}
		if len(list) < robotListPageSize {
			return false, nil
		}
	}
	if maxPages == 1 {
		return false, nil
	}
	return false, fmt.Errorf("harbor robot %q not found within %d pages", shortName, maxPages)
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
	return fmt.Errorf("delete harbor robot %d: status %d: %s", id, status, sanitizeErrorBody(body))
}

func (c *Client) doJSON(ctx context.Context, method, path string, payload any) (int, []byte, error) {
	var isHalfOpen bool
	if c.cb != nil {
		var ok bool
		ok, isHalfOpen = c.cb.allow(time.Now())
		if !ok {
			return 0, nil, ErrCircuitOpen
		}
	}
	settled := false
	defer func() {
		if isHalfOpen && !settled && c.cb != nil {
			c.cb.releaseHalfOpen()
		}
	}()
	if c.limiter != nil {
		if err := c.limiter.Wait(ctx); err != nil {
			return 0, nil, err
		}
	}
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
		if c.cb != nil && !errors.Is(err, context.Canceled) {
			c.cb.recordFailure(time.Now())
			settled = true
		}
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := readLimited(resp.Body, DefaultMaxResponseBytes)
	if err != nil {
		if c.cb != nil && !errors.Is(err, context.Canceled) {
			c.cb.recordFailure(time.Now())
			settled = true
		}
		// Reject oversized bodies instead of buffering partial JSON payloads.
		return resp.StatusCode, nil, fmt.Errorf("read harbor response: %w", err)
	}
	if c.cb != nil {
		if resp.StatusCode >= http.StatusInternalServerError || resp.StatusCode == http.StatusTooManyRequests {
			c.cb.recordFailure(time.Now())
		} else {
			c.cb.recordSuccess()
		}
		settled = true
	}
	return resp.StatusCode, data, nil
}

// sanitizeErrorBody strips control characters, collapses newlines/tabs into single
// spaces, and truncates upstream HTTP error payloads to at most 512 bytes.
func sanitizeErrorBody(body []byte) string {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return ""
	}
	var b strings.Builder
	b.Grow(min(len(trimmed), maxErrorBodyBytes))
	truncated := false
	prevSpace := false
	for _, r := range string(trimmed) {
		var add string
		var single byte
		switch {
		case r == '\r' || r == '\n' || r == '\t':
			if prevSpace {
				continue
			}
			single = ' '
			prevSpace = true
		case r < 0x20 || r == 0x7f:
			continue
		case r < 0x80:
			single = byte(r)
			prevSpace = r == ' '
		default:
			if unicode.IsControl(r) {
				continue
			}
			add = string(r)
			prevSpace = false
		}
		need := 1
		if add != "" {
			need = len(add)
		}
		if b.Len()+need > maxErrorBodyBytes {
			truncated = true
			break
		}
		if add != "" {
			b.WriteString(add)
		} else {
			b.WriteByte(single)
		}
	}
	res := strings.TrimSpace(b.String())
	if truncated {
		const suffix = "..."
		if len(res) > maxErrorBodyBytes-len(suffix) {
			cut := maxErrorBodyBytes - len(suffix)
			for cut > 0 && !utf8.RuneStart(res[cut]) {
				cut--
			}
			res = res[:cut]
		}
		res += suffix
	}
	return res
}
