package harbor

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestHarborClientEnsureProjectOwnershipAndRobots(t *testing.T) {
	var mu sync.Mutex
	projects := map[string]int64{}
	labels := map[int64][]harborLabel{}
	quotas := map[int64]int64{}
	robots := map[int64]rawRobot{}
	nextProjID := int64(10)
	nextRobotID := int64(100)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if !ok || user != "admin" || pass != "secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		mu.Lock()
		defer mu.Unlock()

		switch {
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v2.0/projects/"):
			name := strings.TrimPrefix(r.URL.Path, "/api/v2.0/projects/")
			id, exists := projects[name]
			if !exists {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(harborProject{ProjectID: id, Name: name})

		case r.Method == http.MethodPost && r.URL.Path == "/api/v2.0/projects":
			var req createProjectRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if _, exists := projects[req.ProjectName]; exists {
				w.WriteHeader(http.StatusConflict)
				return
			}
			nextProjID++
			projects[req.ProjectName] = nextProjID
			if req.StorageLimit != nil {
				quotas[nextProjID] = *req.StorageLimit
			}
			w.WriteHeader(http.StatusCreated)

		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/v2.0/projects/"):
			name := strings.TrimPrefix(r.URL.Path, "/api/v2.0/projects/")
			delete(projects, name)
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodGet && r.URL.Path == "/api/v2.0/labels":
			pid, _ := strconv.ParseInt(r.URL.Query().Get("project_id"), 10, 64)
			name := r.URL.Query().Get("name")
			var out []harborLabel
			for _, l := range labels[pid] {
				if name == "" || l.Name == name {
					out = append(out, l)
				}
			}
			_ = json.NewEncoder(w).Encode(out)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v2.0/labels":
			var l harborLabel
			_ = json.NewDecoder(r.Body).Decode(&l)
			labels[l.ProjectID] = append(labels[l.ProjectID], l)
			w.WriteHeader(http.StatusCreated)

		case r.Method == http.MethodGet && r.URL.Path == "/api/v2.0/quotas":
			pid, _ := strconv.ParseInt(r.URL.Query().Get("reference_id"), 10, 64)
			q, ok := quotas[pid]
			if !ok {
				_ = json.NewEncoder(w).Encode([]harborQuota{})
				return
			}
			_ = json.NewEncoder(w).Encode([]harborQuota{{ID: pid, Hard: map[string]int64{"storage": q}}})

		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/api/v2.0/quotas/"):
			qid, _ := strconv.ParseInt(strings.TrimPrefix(r.URL.Path, "/api/v2.0/quotas/"), 10, 64)
			var body struct {
				Hard map[string]int64 `json:"hard"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			quotas[qid] = body.Hard["storage"]
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v2.0/robots":
			var req CreateRobotRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			fullName := "robot$" + req.Name
			for _, existing := range robots {
				if existing.Name == fullName {
					w.WriteHeader(http.StatusConflict)
					return
				}
			}
			nextRobotID++
			rb := rawRobot{
				ID:        nextRobotID,
				Name:      fullName,
				Secret:    "sec-" + req.Name,
				ExpiresAt: time.Now().Add(30 * 24 * time.Hour).Unix(),
			}
			robots[rb.ID] = rb
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(rb)

		case r.Method == http.MethodGet && r.URL.Path == "/api/v2.0/robots":
			list := make([]rawRobot, 0, len(robots))
			for _, rb := range robots {
				list = append(list, rb)
			}
			_ = json.NewEncoder(w).Encode(list)

		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/v2.0/robots/"):
			id, _ := strconv.ParseInt(strings.TrimPrefix(r.URL.Path, "/api/v2.0/robots/"), 10, 64)
			delete(robots, id)
			w.WriteHeader(http.StatusOK)

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c, err := NewClient(Config{
		URL:           srv.URL,
		Username:      "admin",
		Password:      "secret",
		PublicProject: "library",
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if got := c.ProjectName("team-a"); got != "team-a" {
		t.Fatalf("ProjectName default = %q, want team-a", got)
	}

	ctx := context.Background()
	p1, err := c.EnsureProject(ctx, EnsureProjectRequest{
		Name:              "team-a",
		StorageQuotaBytes: 1024,
		Owner:             "bz1-dev1/uid-1",
	})
	if err != nil || p1.ProjectID <= 0 || !p1.Created {
		t.Fatalf("EnsureProject create: p=%+v err=%v", p1, err)
	}

	// Idempotent reconcile with same owner and updated quota.
	p2, err := c.EnsureProject(ctx, EnsureProjectRequest{
		Name:              "team-a",
		StorageQuotaBytes: 2048,
		Owner:             "bz1-dev1/uid-1",
	})
	if err != nil || p2.ProjectID != p1.ProjectID || p2.Created {
		t.Fatalf("EnsureProject idempotent: p=%+v err=%v", p2, err)
	}
	mu.Lock()
	gotQuota := quotas[p1.ProjectID]
	mu.Unlock()
	if gotQuota != 2048 {
		t.Fatalf("quota not synced: got %d want 2048", gotQuota)
	}

	// Different cluster/workspace owner without AllowAdopt must conflict.
	if _, err := c.EnsureProject(ctx, EnsureProjectRequest{
		Name:  "team-a",
		Owner: "other-cluster/uid-2",
	}); !errors.Is(err, ErrProjectConflict) {
		t.Fatalf("expected ErrProjectConflict, got %v", err)
	}

	// Explicit AllowAdopt permits binding without overwriting original owner label.
	if _, err := c.EnsureProject(ctx, EnsureProjectRequest{
		Name:       "team-a",
		Owner:      "other-cluster/uid-2",
		AllowAdopt: true,
	}); err != nil {
		t.Fatalf("AllowAdopt should succeed, got %v", err)
	}

	rb1, err := c.CreateRobot(ctx, CreateRobotRequest{Name: "team-a-pull-a"})
	if err != nil || rb1.Secret == "" {
		t.Fatalf("CreateRobot: rb=%+v err=%v", rb1, err)
	}
	rb2, err := c.CreateRobot(ctx, CreateRobotRequest{Name: "team-a-pull-a"})
	if err != nil || rb2.ID == rb1.ID {
		t.Fatalf("CreateRobot conflict recreate: rb1=%+v rb2=%+v err=%v", rb1, rb2, err)
	}

	cfgBytes, err := DockerConfigJSON("cr.example.com:7443", rb2.Name, rb2.Secret)
	if err != nil {
		t.Fatalf("DockerConfigJSON: %v", err)
	}
	var parsed struct {
		Auths map[string]map[string]string `json:"auths"`
	}
	if err := json.Unmarshal(cfgBytes, &parsed); err != nil {
		t.Fatalf("unmarshal dockerconfigjson: %v", err)
	}
	wantAuth := base64.StdEncoding.EncodeToString([]byte(rb2.Name + ":" + rb2.Secret))
	if parsed.Auths["cr.example.com:7443"]["auth"] != wantAuth {
		t.Fatalf("unexpected auth %q", parsed.Auths["cr.example.com:7443"]["auth"])
	}
}

// Harbor answers 403 (not 404) when a system robot reads a missing project;
// the client must still create the project instead of failing.
func TestEnsureProjectTreatsRobotForbiddenAsMissing(t *testing.T) {
	var mu sync.Mutex
	projects := map[string]int64{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodHead && r.URL.Path == "/api/v2.0/projects":
			if _, ok := projects[r.URL.Query().Get("project_name")]; ok {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v2.0/projects/"):
			name := strings.TrimPrefix(r.URL.Path, "/api/v2.0/projects/")
			id, ok := projects[name]
			if !ok {
				http.Error(w, `{"errors":[{"code":"FORBIDDEN"}]}`, http.StatusForbidden)
				return
			}
			_ = json.NewEncoder(w).Encode(harborProject{ProjectID: id, Name: name})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v2.0/projects":
			var req createProjectRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			projects[req.ProjectName] = 7
			w.WriteHeader(http.StatusCreated)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v2.0/labels":
			_, _ = w.Write([]byte("[]"))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v2.0/labels":
			w.WriteHeader(http.StatusCreated)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c, err := NewClient(Config{URL: srv.URL, Username: "robot$ws", Password: "pw", ClusterName: "c1"})
	if err != nil {
		t.Fatal(err)
	}
	p, err := c.EnsureProject(context.Background(), EnsureProjectRequest{Name: "team-a", Owner: "c1/uid"})
	if err != nil {
		t.Fatalf("EnsureProject: %v", err)
	}
	if !p.Created || p.ProjectID != 7 {
		t.Fatalf("project not created: %+v", p)
	}
}
