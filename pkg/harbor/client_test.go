package harbor

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestHarborClientEnsureProjectAndRobots(t *testing.T) {
	var mu sync.Mutex
	projects := map[string]int64{}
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
			w.WriteHeader(http.StatusCreated)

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
			var id int64
			for k := range robots {
				if strings.HasSuffix(r.URL.Path, "/"+strings.TrimPrefix(r.URL.Path, "/api/v2.0/robots/")) {
					id = k
				}
			}
			// Parse exact ID from URL path.
			idStr := strings.TrimPrefix(r.URL.Path, "/api/v2.0/robots/")
			for k := range robots {
				if idStr == json.Number(string(rune(0))).String() {
					_ = k
				}
			}
			for k := range robots {
				if strings.HasSuffix(r.URL.Path, "/"+itoa(k)) {
					id = k
					break
				}
			}
			delete(robots, id)
			w.WriteHeader(http.StatusOK)

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c, err := NewClient(Config{
		URL:      srv.URL,
		Username: "admin",
		Password: "secret",
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	ctx := context.Background()
	id1, err := c.EnsureProject(ctx, "ws-team-a", 1024)
	if err != nil || id1 <= 0 {
		t.Fatalf("EnsureProject create: id=%d err=%v", id1, err)
	}
	id2, err := c.EnsureProject(ctx, "ws-team-a", 1024)
	if err != nil || id2 != id1 {
		t.Fatalf("EnsureProject idempotent: got %d want %d err=%v", id2, id1, err)
	}

	rb1, err := c.CreateRobot(ctx, CreateRobotRequest{Name: "ws-team-a-pull-a"})
	if err != nil || rb1.Secret == "" {
		t.Fatalf("CreateRobot: rb=%+v err=%v", rb1, err)
	}
	// Recreating same short name should resolve 409 by deleting and recreating.
	rb2, err := c.CreateRobot(ctx, CreateRobotRequest{Name: "ws-team-a-pull-a"})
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

func itoa(n int64) string {
	b, _ := json.Marshal(n)
	return string(b)
}
