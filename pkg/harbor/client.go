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
	// Empty means 1:1 with the workspace's Kubernetes namespace name.
	DefaultProjectPrefix = ""
	// DefaultPublicProject is the Harbor project holding platform public images.
	DefaultPublicProject = "public"
	// DefaultRobotTTL is the default lifetime of provisioned robot accounts (30d).
	DefaultRobotTTL = 30 * 24 * time.Hour
	// DefaultRotationGracePeriod is how long an old robot slot stays active after Secret switch.
	DefaultRotationGracePeriod = 10 * time.Minute
	// DefaultRotationThreshold triggers rotation when remaining TTL falls below 20%.
	DefaultRotationThreshold = 0.2
	// OwnerLabelName is the Harbor project-scoped label recording workspace ownership.
	OwnerLabelName = "scclabs.dev/owner"
)

// ErrProjectConflict is returned when an existing Harbor project is not owned
// by the requesting workspace and adoption is not explicitly allowed.
var ErrProjectConflict = errors.New("harbor project ownership conflict")

// ErrProjectNotEmpty is returned when Harbor refuses to delete a project that
// still holds repositories or Helm charts.
var ErrProjectNotEmpty = errors.New("harbor project is not empty")

// Config configures Harbor project and robot orchestration.
type Config struct {
	URL                 string
	Username            string
	Password            string
	Insecure            bool
	ClusterName         string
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

// BaseURL returns the normalized Harbor base URL without a trailing slash.
func (c *Client) BaseURL() string { return c.baseURL }

// RegistryHost returns the registry host[:port] used as the auth key in dockerconfigjson.
func (c *Client) RegistryHost() string {
	u, err := url.Parse(c.baseURL)
	if err == nil && u.Host != "" {
		return u.Host
	}
	s := strings.TrimPrefix(strings.TrimPrefix(c.baseURL, "https://"), "http://")
	return strings.TrimRight(s, "/")
}

// ProjectName returns the Harbor project name for a workspace namespace.
func (c *Client) ProjectName(namespace string) string {
	return strings.ToLower(c.cfg.ProjectPrefix + namespace)
}

// OCIPrefix returns the OCI image prefix for a project (host/project).
func (c *Client) OCIPrefix(project string) string {
	return c.RegistryHost() + "/" + project
}

// PublicOCIPrefix returns the OCI image prefix for the configured public project.
func (c *Client) PublicOCIPrefix() string {
	if c.cfg.PublicProject == "" {
		return ""
	}
	return c.RegistryHost() + "/" + c.cfg.PublicProject
}

// ConsoleURL returns the Harbor Web UI URL for a numeric project ID.
func (c *Client) ConsoleURL(projectID int64) string {
	if projectID <= 0 {
		return c.baseURL + "/harbor/projects"
	}
	return fmt.Sprintf("%s/harbor/projects/%d/repositories", c.baseURL, projectID)
}

// ProjectAPIURL returns the Harbor v2 REST API URL for a project.
func (c *Client) ProjectAPIURL(project string) string {
	return c.baseURL + "/api/v2.0/projects/" + url.PathEscape(project)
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
}

// EnsureProjectRequest configures Harbor project creation, ownership checks, and quota sync.
type EnsureProjectRequest struct {
	Name              string
	StorageQuotaBytes int64
	// Owner is the ownership marker stamped on projects this caller creates.
	Owner string
	// AllowAdopt binds to an existing project regardless of its owner marker.
	AllowAdopt bool
	// KnownProjectID is the project ID this caller previously reconciled. An
	// unlabelled project with this ID is re-labelled instead of reported as a
	// conflict (the label was lost or never written after creation).
	KnownProjectID int64
	// ClaimUnlabeled lets the caller claim an unlabelled project it already
	// provably uses (e.g. robots provisioned by an earlier operator release).
	ClaimUnlabeled bool
}

// ProjectInfo describes a reconciled Harbor project.
type ProjectInfo struct {
	ProjectID int64
	Name      string
	Owner     string
	Created   bool
}

// EnsureProject creates a private Harbor project if it does not already exist,
// enforces ownership via Harbor project-scoped labels, and syncs storage quota.
func (c *Client) EnsureProject(ctx context.Context, req EnsureProjectRequest) (*ProjectInfo, error) {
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
			p, found, err = c.getProject(ctx, req.Name)
			if err != nil {
				return nil, err
			}
			if !found {
				return nil, fmt.Errorf("harbor project %q not found after creation", req.Name)
			}
			if req.Owner != "" {
				if err := c.setProjectOwnerLabel(ctx, p.ProjectID, req.Owner); err != nil {
					return nil, err
				}
			}
			return &ProjectInfo{ProjectID: p.ProjectID, Name: p.Name, Owner: req.Owner, Created: true}, nil
		}
		// Someone else created it between our lookup and POST: fall through to
		// the ownership check instead of stamping our label on their project.
		p, found, err = c.getProject(ctx, req.Name)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, fmt.Errorf("harbor project %q reported as existing but not found", req.Name)
		}
	}

	owner, err := c.getProjectOwnerLabel(ctx, p.ProjectID)
	if err != nil {
		return nil, err
	}
	if req.Owner != "" && owner != req.Owner {
		claim := owner == "" && (req.ClaimUnlabeled || (req.KnownProjectID > 0 && req.KnownProjectID == p.ProjectID))
		switch {
		case claim || (owner == "" && req.AllowAdopt):
			if err := c.setProjectOwnerLabel(ctx, p.ProjectID, req.Owner); err != nil {
				return nil, err
			}
			owner = req.Owner
		case req.AllowAdopt:
			// Explicitly shared with another owner: bind without relabelling.
		default:
			holder := owner
			if holder == "" {
				holder = "unmanaged"
			}
			return nil, fmt.Errorf(
				"%w: harbor project %q is owned by %s (expected %s)",
				ErrProjectConflict, req.Name, holder, req.Owner,
			)
		}
	}
	if req.StorageQuotaBytes != 0 && (req.Owner == "" || owner == req.Owner) {
		// Only the owner sets the quota so sharing clusters do not fight over it.
		if err := c.syncProjectQuota(ctx, p.ProjectID, req.StorageQuotaBytes); err != nil {
			return nil, err
		}
	}
	return &ProjectInfo{ProjectID: p.ProjectID, Name: p.Name, Owner: owner}, nil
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
		return false, fmt.Errorf("create harbor project %q: status %d: %s", req.Name, status, strings.TrimSpace(string(body)))
	}
}

// ProjectOwner returns the ownership marker of an existing project ("" when
// unlabelled) and whether the project exists.
func (c *Client) ProjectOwner(ctx context.Context, name string) (string, bool, error) {
	p, found, err := c.getProject(ctx, name)
	if err != nil || !found {
		return "", found, err
	}
	owner, err := c.getProjectOwnerLabel(ctx, p.ProjectID)
	return owner, true, err
}

func (c *Client) getProjectOwnerLabel(ctx context.Context, projectID int64) (string, error) {
	path := fmt.Sprintf("/api/v2.0/labels?scope=p&project_id=%d&name=%s", projectID, url.QueryEscape(OwnerLabelName))
	status, body, err := c.doJSON(ctx, http.MethodGet, path, nil)
	if err != nil {
		return "", err
	}
	if status == http.StatusNotFound {
		return "", nil
	}
	if status != http.StatusOK {
		return "", fmt.Errorf(
			"list harbor project %d labels: status %d: %s",
			projectID, status, strings.TrimSpace(string(body)),
		)
	}
	var labels []harborLabel
	if err := json.Unmarshal(body, &labels); err != nil {
		return "", fmt.Errorf("decode harbor project %d labels: %w", projectID, err)
	}
	for _, l := range labels {
		if l.Name == OwnerLabelName {
			return strings.TrimSpace(l.Description), nil
		}
	}
	return "", nil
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
	if status == http.StatusCreated || status == http.StatusOK || status == http.StatusConflict {
		return nil
	}
	return fmt.Errorf(
		"create harbor owner label on project %d: status %d: %s",
		projectID, status, strings.TrimSpace(string(body)),
	)
}

func (c *Client) syncProjectQuota(ctx context.Context, projectID, storageBytes int64) error {
	path := fmt.Sprintf("/api/v2.0/quotas?reference=project&reference_id=%d", projectID)
	status, body, err := c.doJSON(ctx, http.MethodGet, path, nil)
	if err != nil {
		return err
	}
	if status == http.StatusNotFound {
		return nil
	}
	if status != http.StatusOK {
		return fmt.Errorf("list harbor project %d quotas: status %d: %s", projectID, status, strings.TrimSpace(string(body)))
	}
	var quotas []harborQuota
	if err := json.Unmarshal(body, &quotas); err != nil {
		return fmt.Errorf("decode harbor project %d quotas: %w", projectID, err)
	}
	if len(quotas) == 0 {
		return nil
	}
	q := quotas[0]
	if cur, ok := q.Hard["storage"]; ok && cur == storageBytes {
		return nil
	}
	update := map[string]any{"hard": map[string]int64{"storage": storageBytes}}
	uStatus, uBody, err := c.doJSON(ctx, http.MethodPut, fmt.Sprintf("/api/v2.0/quotas/%d", q.ID), update)
	if err != nil {
		return err
	}
	if uStatus != http.StatusOK && uStatus != http.StatusNoContent {
		return fmt.Errorf("update harbor quota %d: status %d: %s", q.ID, uStatus, strings.TrimSpace(string(uBody)))
	}
	return nil
}

// EnsureOIDCGroupMember binds an OIDC user group as ProjectAdmin (role_id=1) on a project.
func (c *Client) EnsureOIDCGroupMember(ctx context.Context, projectName, groupName string) error {
	groupName = strings.TrimSpace(groupName)
	if groupName == "" {
		return nil
	}
	payload := map[string]any{
		"role_id": 1,
		"member_group": map[string]any{
			"group_name": groupName,
			"group_type": 3, // OIDC group in Harbor v2
		},
	}
	membersPath := "/api/v2.0/projects/" + url.PathEscape(projectName) + "/members"
	status, body, err := c.doJSON(ctx, http.MethodPost, membersPath, payload)
	if err != nil {
		return err
	}
	if status == http.StatusCreated || status == http.StatusOK || status == http.StatusConflict {
		return nil
	}
	return fmt.Errorf(
		"bind harbor oidc group %q on project %q: status %d: %s",
		groupName, projectName, status, strings.TrimSpace(string(body)),
	)
}

// DeleteProject deletes an empty Harbor project by name. Missing projects (404) are ignored.
func (c *Client) DeleteProject(ctx context.Context, name string) error {
	if strings.TrimSpace(name) == "" {
		return nil
	}
	status, body, err := c.doJSON(ctx, http.MethodDelete, "/api/v2.0/projects/"+url.PathEscape(name), nil)
	if err != nil {
		return err
	}
	switch status {
	case http.StatusOK, http.StatusNoContent, http.StatusNotFound:
		return nil
	case http.StatusPreconditionFailed:
		return fmt.Errorf("%w: %q: %s", ErrProjectNotEmpty, name, strings.TrimSpace(string(body)))
	}
	return fmt.Errorf("delete harbor project %q: status %d: %s", name, status, strings.TrimSpace(string(body)))
}

func (c *Client) getProject(ctx context.Context, name string) (*harborProject, bool, error) {
	status, body, err := c.doJSON(ctx, http.MethodGet, "/api/v2.0/projects/"+url.PathEscape(name), nil)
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
		return nil, false, fmt.Errorf("get harbor project %q: status %d: %s", name, status, strings.TrimSpace(string(body)))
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
	status, body, err := c.doJSON(ctx, http.MethodHead, "/api/v2.0/projects?project_name="+url.QueryEscape(name), nil)
	if err != nil {
		return false, err
	}
	switch status {
	case http.StatusOK:
		return true, nil
	case http.StatusNotFound:
		return false, nil
	}
	return false, fmt.Errorf("check harbor project %q: status %d: %s", name, status, strings.TrimSpace(string(body)))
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
