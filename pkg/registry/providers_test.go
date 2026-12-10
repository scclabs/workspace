package registry_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/scclabs/workspace/pkg/harbor"
	"github.com/scclabs/workspace/pkg/registry"
)

// probeServer serves one canned status for the registry health endpoint.
func probeServer(t *testing.T, status int) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/" && r.URL.Path != "/healthz" {
			t.Errorf("unexpected probe path %q", r.URL.Path)
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestNewProviderDefaultsToHarbor(t *testing.T) {
	t.Parallel()
	p, err := registry.NewProvider(registry.ProviderConfig{
		Config: registry.Config{URL: "https://harbor.example.com", Username: "admin", Password: "pw"},
	})
	if err != nil {
		t.Fatalf("NewProvider default: %v", err)
	}
	if _, ok := p.(*harbor.Client); !ok {
		t.Fatalf("default provider = %T, want *harbor.Client", p)
	}
	if got := p.RegistryHost(); got != "harbor.example.com" {
		t.Fatalf("RegistryHost = %q", got)
	}
}

func TestNewProviderRejectsUnknownKind(t *testing.T) {
	t.Parallel()
	if _, err := registry.NewProvider(registry.ProviderConfig{Kind: "quay"}); err == nil {
		t.Fatal("expected error for unsupported provider kind")
	}
}

func TestNewProviderExplicitHarborKind(t *testing.T) {
	t.Parallel()
	p, err := registry.NewProvider(registry.ProviderConfig{
		Kind:   " Harbor ",
		Config: registry.Config{URL: "https://harbor.example.com"},
	})
	if err != nil {
		t.Fatalf("NewProvider harbor: %v", err)
	}
	if _, ok := p.(*harbor.Client); !ok {
		t.Fatalf("provider = %T, want *harbor.Client", p)
	}
}

func TestRegisteredProvidersIncludesLinkedBackends(t *testing.T) {
	t.Parallel()
	got := registry.RegisteredProviders()
	want := []registry.ProviderKind{registry.ProviderGeneric, registry.ProviderHarbor, registry.ProviderZot}
	if len(got) != len(want) {
		t.Fatalf("RegisteredProviders = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("RegisteredProviders = %v, want %v", got, want)
		}
	}
}

func TestGenericProviderStaticCredentialLifecycle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	exp := time.Now().Add(24 * time.Hour).UTC().Truncate(time.Second)
	p, err := registry.NewGenericProvider(
		registry.Config{URL: "https://123456789.dkr.ecr.us-west-2.amazonaws.com/", ClusterName: "c1", PublicProject: "public"},
		registry.GenericOptions{PullUsername: "robot$team-a", PullSecret: "s3cr3t", ExpiresAt: exp},
	)
	if err != nil {
		t.Fatalf("NewGenericProvider: %v", err)
	}
	if got := p.RegistryHost(); got != "123456789.dkr.ecr.us-west-2.amazonaws.com" {
		t.Fatalf("RegistryHost = %q", got)
	}
	if got := p.ProjectName("team-a"); got != "team-a" {
		t.Fatalf("ProjectName = %q", got)
	}
	if got := p.OCIPrefix("team-a"); got != "123456789.dkr.ecr.us-west-2.amazonaws.com/team-a" {
		t.Fatalf("OCIPrefix = %q", got)
	}
	if got := p.PublicOCIPrefix(); got != "123456789.dkr.ecr.us-west-2.amazonaws.com/public" {
		t.Fatalf("PublicOCIPrefix = %q", got)
	}
	if p.ConsoleURL(3) != "" || p.ProjectAPIURL("team-a") != "" {
		t.Fatal("generic provider must not advertise console or project API URLs")
	}

	project, err := p.EnsureProject(ctx, registry.EnsureProjectRequest{Name: "team-a", Owner: "workspace/team-a"})
	if err != nil {
		t.Fatalf("EnsureProject: %v", err)
	}
	if project.Created || project.Name != "team-a" || project.Owner != "workspace/team-a" {
		t.Fatalf("unexpected project: %+v", project)
	}
	if _, err := p.EnsureProject(ctx, registry.EnsureProjectRequest{Name: "  "}); err == nil {
		t.Fatal("expected error for empty project name")
	}
	if owner, found, err := p.ProjectOwner(ctx, "team-a"); err != nil || found || owner != "" {
		t.Fatalf("ProjectOwner = (%q,%v,%v), want empty/unknown", owner, found, err)
	}
	if err := p.EnsureOIDCGroupMember(ctx, "team-a", "g1"); err != nil {
		t.Fatalf("EnsureOIDCGroupMember: %v", err)
	}
	if err := p.DeleteProject(ctx, "team-a"); err != nil {
		t.Fatalf("DeleteProject: %v", err)
	}

	robot, err := p.CreateRobot(ctx, registry.CreateRobotRequest{Name: "workspace-team-a-a"})
	if err != nil {
		t.Fatalf("CreateRobot: %v", err)
	}
	if robot.Name != "workspace-team-a-a" || robot.Secret != "s3cr3t" || !robot.ExpiresAt.Equal(exp) {
		t.Fatalf("unexpected robot: %+v", robot)
	}
	if err := p.DeleteRobot(ctx, robot.ID); err != nil {
		t.Fatalf("DeleteRobot: %v", err)
	}
}

func TestGenericProviderWithoutCredentialsFailsClearly(t *testing.T) {
	t.Parallel()
	p, err := registry.NewGenericProvider(registry.Config{URL: "https://acr.example.com"}, registry.GenericOptions{})
	if err != nil {
		t.Fatalf("NewGenericProvider: %v", err)
	}
	_, err = p.CreateRobot(context.Background(), registry.CreateRobotRequest{Name: "team-a"})
	if !errors.Is(err, registry.ErrNoStaticCredentials) {
		t.Fatalf("CreateRobot error = %v, want ErrNoStaticCredentials", err)
	}
}

func TestProviderURLValidation(t *testing.T) {
	t.Parallel()
	if _, err := registry.NewGenericProvider(registry.Config{}, registry.GenericOptions{}); err == nil {
		t.Fatal("expected error for empty registry URL")
	}
	if _, err := registry.NewGenericProvider(registry.Config{URL: "ftp://acr.example.com"}, registry.GenericOptions{}); err == nil {
		t.Fatal("expected error for unsupported scheme")
	}
	if _, err := registry.NewGenericProvider(registry.Config{URL: "http://acr.example.com"}, registry.GenericOptions{}); err == nil {
		t.Fatal("expected error for insecure http:// without AllowInsecureHTTP")
	}
	if _, err := registry.NewGenericProvider(
		registry.Config{URL: "http://acr.example.com", AllowInsecureHTTP: true}, registry.GenericOptions{},
	); err != nil {
		t.Fatalf("AllowInsecureHTTP should permit http://: %v", err)
	}
	if _, err := registry.NewZotProvider(registry.Config{URL: "https://zot.example.com"}, registry.ZotOptions{}); err != nil {
		t.Fatalf("NewZotProvider: %v", err)
	}
	if _, err := registry.NewGenericProvider(registry.Config{URL: "https://acr.example.com"},
		registry.GenericOptions{PullUsername: "u", PullSecret: "s", ExpiresAt: time.Now().Add(-time.Hour)},
	); err == nil {
		t.Fatal("expected error for already expired static credential")
	}
}

func TestGenericProviderProbe(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		status  int
		wantErr bool
	}{
		{name: "ok", status: http.StatusOK},
		{name: "auth challenge still reachable", status: http.StatusUnauthorized},
		{name: "server error", status: http.StatusInternalServerError, wantErr: true},
		{name: "not found", status: http.StatusNotFound, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := probeServer(t, tc.status)
			p, err := registry.NewGenericProvider(
				registry.Config{URL: srv.URL, AllowInsecureHTTP: true}, registry.GenericOptions{},
			)
			if err != nil {
				t.Fatalf("NewGenericProvider: %v", err)
			}
			err = p.Probe(context.Background())
			if tc.wantErr != (err != nil) {
				t.Fatalf("Probe error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestZotProviderProjectAndCredentialRotation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	p, err := registry.NewZotProvider(
		registry.Config{URL: "https://zot.example.com:5000", ProjectPrefix: "ws-", PublicProject: "public"},
		registry.ZotOptions{PullUsername: "tenant", PullSecret: "zot-passwd", CredentialTTL: time.Hour},
	)
	if err != nil {
		t.Fatalf("NewZotProvider: %v", err)
	}
	if got := p.RegistryHost(); got != "zot.example.com:5000" {
		t.Fatalf("RegistryHost = %q", got)
	}
	if got := p.ProjectName("team-a"); got != "ws-team-a" {
		t.Fatalf("ProjectName = %q", got)
	}
	if got := p.OCIPrefix("ws-team-a"); got != "zot.example.com:5000/ws-team-a" {
		t.Fatalf("OCIPrefix = %q", got)
	}
	if got := p.PublicOCIPrefix(); got != "zot.example.com:5000/public" {
		t.Fatalf("PublicOCIPrefix = %q", got)
	}
	project, err := p.EnsureProject(ctx, registry.EnsureProjectRequest{Name: "ws-team-a"})
	if err != nil {
		t.Fatalf("EnsureProject: %v", err)
	}
	if project.Name != "ws-team-a" {
		t.Fatalf("unexpected project: %+v", project)
	}
	if _, err := p.EnsureProject(ctx, registry.EnsureProjectRequest{}); err == nil {
		t.Fatal("expected error for empty project name")
	}

	before := time.Now()
	robot, err := p.CreateRobot(ctx, registry.CreateRobotRequest{Name: "ws-team-a-a"})
	if err != nil {
		t.Fatalf("CreateRobot: %v", err)
	}
	if robot.Name != "ws-team-a-a" || robot.Secret != "zot-passwd" || robot.ID <= 0 {
		t.Fatalf("unexpected robot: %+v", robot)
	}
	if robot.ExpiresAt.Before(before.Add(59*time.Minute)) || robot.ExpiresAt.After(before.Add(61*time.Minute)) {
		t.Fatalf("robot expiry = %s, want ~1h from now", robot.ExpiresAt)
	}
	again, err := p.CreateRobot(ctx, registry.CreateRobotRequest{Name: "ws-team-a-a"})
	if err != nil {
		t.Fatalf("CreateRobot again: %v", err)
	}
	if again.ID != robot.ID {
		t.Fatalf("credential ID must be stable: %d != %d", again.ID, robot.ID)
	}
	if err := p.DeleteRobot(ctx, robot.ID); err != nil {
		t.Fatalf("DeleteRobot: %v", err)
	}
	if owner, found, err := p.ProjectOwner(ctx, "ws-team-a"); err != nil || found || owner != "" {
		t.Fatalf("ProjectOwner = (%q,%v,%v), want empty/unknown", owner, found, err)
	}
}

func TestZotProviderCredentialTTLFallsBackToRobotTTL(t *testing.T) {
	t.Parallel()
	p, err := registry.NewZotProvider(
		registry.Config{URL: "https://zot.example.com", RobotTTL: 2 * time.Hour},
		registry.ZotOptions{PullUsername: "u", PullSecret: "s"},
	)
	if err != nil {
		t.Fatalf("NewZotProvider: %v", err)
	}
	robot, err := p.CreateRobot(context.Background(), registry.CreateRobotRequest{Name: "n"})
	if err != nil {
		t.Fatalf("CreateRobot: %v", err)
	}
	if d := time.Until(robot.ExpiresAt); d < 119*time.Minute || d > 121*time.Minute {
		t.Fatalf("robot TTL = %s, want ~2h", d)
	}
}

func TestZotProviderProbeHonorsHealthPath(t *testing.T) {
	t.Parallel()
	srv := probeServer(t, http.StatusOK)
	p, err := registry.NewZotProvider(
		registry.Config{URL: srv.URL, AllowInsecureHTTP: true},
		registry.ZotOptions{PullUsername: "u", PullSecret: "s", HealthPath: "healthz"},
	)
	if err != nil {
		t.Fatalf("NewZotProvider: %v", err)
	}
	if err := p.Probe(context.Background()); err != nil {
		t.Fatalf("Probe: %v", err)
	}
}

func TestZotProviderWithoutCredentialsFailsClearly(t *testing.T) {
	t.Parallel()
	p, err := registry.NewZotProvider(registry.Config{URL: "https://zot.example.com"}, registry.ZotOptions{})
	if err != nil {
		t.Fatalf("NewZotProvider: %v", err)
	}
	if _, err := p.CreateRobot(context.Background(), registry.CreateRobotRequest{Name: "n"}); !errors.Is(err, registry.ErrNoStaticCredentials) {
		t.Fatalf("CreateRobot error = %v, want ErrNoStaticCredentials", err)
	}
}
