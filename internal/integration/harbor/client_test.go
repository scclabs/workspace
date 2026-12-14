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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeHarborServer struct {
	mu               sync.Mutex
	nextProjectID    int64
	nextRobotID      int64
	nextQuotaID      int64
	projects         map[string]*fakeProject
	robots           map[int64]*rawRobot
	nonEmptyProjects map[string]bool
	forbidMissingGet bool
	createdProjects  int
	deletedProjects  []string
	deletedRobots    []int64
}

type fakeProject struct {
	id        int64
	name      string
	owner     string
	quotaID   int64
	hardBytes int64
	usedBytes int64
	hasQuota  bool
	autoScan  string
	retention *retentionPolicy
}

func newFakeHarborServer() *fakeHarborServer {
	return &fakeHarborServer{
		nextProjectID:    10,
		nextRobotID:      100,
		nextQuotaID:      1000,
		projects:         map[string]*fakeProject{},
		robots:           map[int64]*rawRobot{},
		nonEmptyProjects: map[string]bool{},
	}
}

func (f *fakeHarborServer) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		path := r.URL.Path
		switch {
		case path == "/api/v2.0/projects" && r.Method == http.MethodHead:
			name := r.URL.Query().Get("project_name")
			if _, ok := f.projects[name]; ok {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
			return

		case path == "/api/v2.0/projects" && r.Method == http.MethodPost:
			var req createProjectRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if _, exists := f.projects[req.ProjectName]; exists {
				w.WriteHeader(http.StatusConflict)
				return
			}
			f.nextProjectID++
			f.nextQuotaID++
			f.createdProjects++
			hard := int64(-1)
			if req.StorageLimit != nil {
				hard = *req.StorageLimit
			}
			f.projects[req.ProjectName] = &fakeProject{
				id:        f.nextProjectID,
				name:      req.ProjectName,
				quotaID:   f.nextQuotaID,
				hardBytes: hard,
				usedBytes: 4096,
				hasQuota:  true,
			}
			w.WriteHeader(http.StatusCreated)
			return

		case strings.HasPrefix(path, "/api/v2.0/projects/") && !strings.Contains(strings.TrimPrefix(path, "/api/v2.0/projects/"), "/"):
			name := strings.TrimPrefix(path, "/api/v2.0/projects/")
			p, ok := f.projects[name]
			switch r.Method {
			case http.MethodGet:
				if !ok {
					if f.forbidMissingGet {
						w.WriteHeader(http.StatusForbidden)
						_, _ = w.Write([]byte(`{"errors":[{"code":"FORBIDDEN","message":"no permission"}]}`))
						return
					}
					w.WriteHeader(http.StatusNotFound)
					return
				}
				meta := map[string]string{}
				if p.autoScan != "" {
					meta["auto_scan"] = p.autoScan
				}
				if p.retention != nil && p.retention.ID > 0 {
					meta["retention_id"] = strconv.FormatInt(p.retention.ID, 10)
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"project_id": p.id,
					"name":       p.name,
					"metadata":   meta,
				})
				return
			case http.MethodDelete:
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				if f.nonEmptyProjects[name] {
					w.WriteHeader(http.StatusPreconditionFailed)
					_, _ = w.Write([]byte(`{"errors":[{"code":"PRECONDITION","message":"project has repositories"}]}`))
					return
				}
				delete(f.projects, name)
				f.deletedProjects = append(f.deletedProjects, name)
				w.WriteHeader(http.StatusOK)
				return
			}

		case path == "/api/v2.0/labels" && r.Method == http.MethodGet:
			pid, _ := strconv.ParseInt(r.URL.Query().Get("project_id"), 10, 64)
			var out []harborLabel
			for _, p := range f.projects {
				if p.id == pid && p.owner != "" {
					out = append(out, harborLabel{
						ID:          1,
						Name:        OwnerLabelName,
						Description: p.owner,
						Scope:       "p",
						ProjectID:   pid,
					})
				}
			}
			_ = json.NewEncoder(w).Encode(out)
			return

		case path == "/api/v2.0/labels" && r.Method == http.MethodPost:
			var l harborLabel
			if err := json.NewDecoder(r.Body).Decode(&l); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			for _, p := range f.projects {
				if p.id == l.ProjectID {
					p.owner = l.Description
					w.WriteHeader(http.StatusCreated)
					return
				}
			}
			w.WriteHeader(http.StatusNotFound)
			return

		case path == "/api/v2.0/quotas" && r.Method == http.MethodGet:
			pid, _ := strconv.ParseInt(r.URL.Query().Get("reference_id"), 10, 64)
			var out []harborQuota
			for _, p := range f.projects {
				if p.id == pid && p.hasQuota {
					out = append(out, harborQuota{
						ID:   p.quotaID,
						Hard: map[string]int64{"storage": p.hardBytes},
						Used: map[string]int64{"storage": p.usedBytes},
					})
				}
			}
			_ = json.NewEncoder(w).Encode(out)
			return

		case strings.HasPrefix(path, "/api/v2.0/quotas/") && r.Method == http.MethodPut:
			qid, _ := strconv.ParseInt(strings.TrimPrefix(path, "/api/v2.0/quotas/"), 10, 64)
			var upd struct {
				Hard map[string]int64 `json:"hard"`
			}
			if err := json.NewDecoder(r.Body).Decode(&upd); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			for _, p := range f.projects {
				if p.quotaID == qid {
					p.hardBytes = upd.Hard["storage"]
					w.WriteHeader(http.StatusOK)
					return
				}
			}
			w.WriteHeader(http.StatusNotFound)
			return

		case path == "/api/v2.0/robots" && r.Method == http.MethodPost:
			var req CreateRobotRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			fullName := "robot$" + req.Name
			for _, existing := range f.robots {
				if existing.Name == fullName {
					w.WriteHeader(http.StatusConflict)
					return
				}
			}
			f.nextRobotID++
			rr := &rawRobot{
				ID:        f.nextRobotID,
				Name:      fullName,
				Level:     req.Level,
				Secret:    fmt.Sprintf("sec-%d", f.nextRobotID),
				ExpiresAt: time.Now().UTC().Add(time.Duration(req.Duration) * 24 * time.Hour).Unix(),
			}
			f.robots[rr.ID] = rr
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(rr)
			return

		case path == "/api/v2.0/robots" && r.Method == http.MethodGet:
			q := r.URL.Query().Get("q")
			needle := strings.TrimPrefix(q, "name=~")
			var out []rawRobot
			for _, rr := range f.robots {
				if needle == "" || strings.Contains(rr.Name, needle) {
					out = append(out, *rr)
				}
			}
			_ = json.NewEncoder(w).Encode(out)
			return

		case strings.HasPrefix(path, "/api/v2.0/robots/") && r.Method == http.MethodDelete:
			id, _ := strconv.ParseInt(strings.TrimPrefix(path, "/api/v2.0/robots/"), 10, 64)
			if _, ok := f.robots[id]; !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			delete(f.robots, id)
			f.deletedRobots = append(f.deletedRobots, id)
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
}

func TestHarborClientEnsureProjectOwnershipAndRobots(t *testing.T) {
	srv := newFakeHarborServer()
	ts := httptest.NewServer(srv.handler())
	defer ts.Close()

	hc, err := NewClient(Config{
		URL:               ts.URL,
		Username:          "ws-manager",
		Password:          "top-secret",
		AllowInsecureHTTP: true,
		ClusterName:       "prod-1",
		PublicProject:     "public",
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	ctx := context.Background()
	owner := "prod-1/ns-uid-1"

	// 1. Create new project and stamp owner label.
	proj, err := hc.EnsureProject(ctx, EnsureProjectRequest{
		Name:              "team-a",
		StorageQuotaBytes: 10 << 30,
		Owner:             owner,
	})
	if err != nil {
		t.Fatalf("EnsureProject create: %v", err)
	}
	if !proj.Created || proj.Owner != owner || proj.ProjectID == 0 {
		t.Fatalf("unexpected created project: %+v", proj)
	}
	gotOwner, found, err := hc.ProjectOwner(ctx, "team-a")
	if err != nil || !found || gotOwner != owner {
		t.Fatalf("ProjectOwner = (%q, %v, %v), want (%q, true, nil)", gotOwner, found, err, owner)
	}

	// 2. Re-ensure owned project updates quota and returns usage.
	proj2, err := hc.EnsureProject(ctx, EnsureProjectRequest{
		Name:              "team-a",
		StorageQuotaBytes: 20 << 30,
		Owner:             owner,
	})
	if err != nil {
		t.Fatalf("EnsureProject update quota: %v", err)
	}
	if proj2.Created || proj2.StorageUsedBytes == nil || *proj2.StorageUsedBytes != 4096 {
		t.Fatalf("unexpected updated project: %+v", proj2)
	}
	if srv.projects["team-a"].hardBytes != 20<<30 {
		t.Fatalf("quota hard bytes = %d, want %d", srv.projects["team-a"].hardBytes, int64(20<<30))
	}

	// 3. Another tenant/cluster cannot adopt an already-owned project even with AllowAdopt=true.
	_, err = hc.EnsureProject(ctx, EnsureProjectRequest{
		Name:       "team-a",
		Owner:      "prod-2/ns-uid-2",
		AllowAdopt: true,
	})
	if !errors.Is(err, ErrProjectConflict) {
		t.Fatalf("expected ErrProjectConflict for foreign-owned project, got %v", err)
	}

	// 4. Unlabeled project fails without AllowAdopt, succeeds with AllowAdopt=true.
	srv.projects["legacy-proj"] = &fakeProject{id: 99, name: "legacy-proj", quotaID: 1099, hardBytes: -1, hasQuota: true}
	if _, err := hc.EnsureProject(ctx, EnsureProjectRequest{Name: "legacy-proj", Owner: owner}); !errors.Is(err, ErrProjectConflict) {
		t.Fatalf("expected ErrProjectConflict for unlabeled project without AllowAdopt, got %v", err)
	}
	adopted, err := hc.EnsureProject(ctx, EnsureProjectRequest{Name: "legacy-proj", Owner: owner, AllowAdopt: true})
	if err != nil || adopted.Owner != owner {
		t.Fatalf("expected unlabeled project adopted, got (%+v, %v)", adopted, err)
	}

	// 5. Robot creation, 409 conflict recreate, and deletion.
	r1, err := hc.CreateRobot(ctx, CreateRobotRequest{
		Name: "team-a-pull-a",
		Permissions: []RobotPermission{{
			Kind:      "project",
			Namespace: "team-a",
			Access:    []RobotAccess{{Resource: "repository", Action: "pull"}},
		}},
	})
	if err != nil || r1.Secret == "" {
		t.Fatalf("CreateRobot 1: (%+v, %v)", r1, err)
	}
	r2, err := hc.CreateRobot(ctx, CreateRobotRequest{Name: "team-a-pull-a"})
	if err != nil || r2.ID == r1.ID || r2.Secret == "" {
		t.Fatalf("CreateRobot 409 recreate: (%+v, %v)", r2, err)
	}
	if err := hc.DeleteRobot(ctx, r2.ID); err != nil {
		t.Fatalf("DeleteRobot: %v", err)
	}
	if err := hc.DeleteRobot(ctx, r2.ID); err != nil {
		t.Fatalf("DeleteRobot missing should ignore 404: %v", err)
	}

	// 6. DeleteProject rejects non-empty (412) and deletes empty.
	srv.nonEmptyProjects["team-a"] = true
	if err := hc.DeleteProject(ctx, "team-a"); !errors.Is(err, ErrProjectNotEmpty) {
		t.Fatalf("expected ErrProjectNotEmpty, got %v", err)
	}
	srv.nonEmptyProjects["team-a"] = false
	if err := hc.DeleteProject(ctx, "team-a"); err != nil {
		t.Fatalf("DeleteProject empty: %v", err)
	}
	if err := hc.DeleteProject(ctx, "team-a"); err != nil {
		t.Fatalf("DeleteProject missing should ignore 404: %v", err)
	}
}

func TestEnsureProjectTreatsRobotForbiddenAsMissing(t *testing.T) {
	srv := newFakeHarborServer()
	srv.forbidMissingGet = true
	ts := httptest.NewServer(srv.handler())
	defer ts.Close()

	hc, err := NewClient(Config{
		URL:               ts.URL,
		AllowInsecureHTTP: true,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	// Harbor returns 403 on GET /projects/<missing> for non-admin system robots;
	// client must distinguish via HEAD /projects?project_name= -> 404 and create it.
	proj, err := hc.EnsureProject(context.Background(), EnsureProjectRequest{
		Name:  "robot-created",
		Owner: "cluster-a/uid-1",
	})
	if err != nil {
		t.Fatalf("EnsureProject with 403-on-missing: %v", err)
	}
	if !proj.Created || proj.Name != "robot-created" {
		t.Fatalf("unexpected project: %+v", proj)
	}
}

func TestHarborClientSecurityHardening(t *testing.T) {
	// 1. Plain http:// rejected unless AllowInsecureHTTP=true.
	if _, err := NewClient(Config{URL: "http://harbor.example.com"}); err == nil {
		t.Fatal("expected plain http:// Harbor URL to be rejected by default")
	}

	// 2. HTTP redirects refused (prevents BasicAuth leakage / downgrade).
	redirectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://attacker.example.com/steal", http.StatusFound)
	}))
	defer redirectSrv.Close()

	hc, err := NewClient(Config{URL: redirectSrv.URL, Username: "u", Password: "p", AllowInsecureHTTP: true})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	_, _, err = hc.ProjectOwner(context.Background(), "team-a")
	if !errors.Is(err, ErrRedirectDisallowed) {
		t.Fatalf("expected ErrRedirectDisallowed, got %v", err)
	}

	// 3. Oversized response body rejected.
	bigSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(strings.Repeat("a", int(DefaultMaxResponseBytes)+1024)))
	}))
	defer bigSrv.Close()

	hcBig, err := NewClient(Config{URL: bigSrv.URL, AllowInsecureHTTP: true})
	if err != nil {
		t.Fatalf("NewClient big: %v", err)
	}
	_, _, err = hcBig.ProjectOwner(context.Background(), "team-a")
	if !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("expected ErrResponseTooLarge, got %v", err)
	}

	// 4. Empty PublicProject is preserved (disables public prefix).
	hcNoPub, err := NewClient(Config{URL: "https://harbor.example.com", PublicProject: ""})
	if err != nil {
		t.Fatalf("NewClient no public: %v", err)
	}
	if hcNoPub.PublicOCIPrefix() != "" {
		t.Fatalf("expected empty PublicOCIPrefix, got %q", hcNoPub.PublicOCIPrefix())
	}
	if got := hcNoPub.ConsoleURL(42); got != "https://harbor.example.com/harbor/projects/42/repositories" {
		t.Fatalf("unexpected ConsoleURL: %q", got)
	}
}

func TestMatchesExactRobotNameAndPagination(t *testing.T) {
	if !matchesExactRobotName("robot$team-a-pull-a", "team-a-pull-a") {
		t.Fatal("expected $ prefix exact match")
	}
	if !matchesExactRobotName("robot$proj+team-a-pull-a", "team-a-pull-a") {
		t.Fatal("expected + prefix exact match")
	}
	if matchesExactRobotName("robot$team-a-pull-a-extra", "team-a-pull-a") {
		t.Fatal("prefix collision must not match")
	}
	if matchesExactRobotName("robot$team-a-pull-a", "") {
		t.Fatal("empty shortName must not match")
	}
}
