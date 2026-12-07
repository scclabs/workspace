package controller

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/managedfields"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/harbor"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/registry"
)

func TestReconcileRegistryProvisionAndDualSlotRotation(t *testing.T) {
	var mu sync.Mutex
	projects := map[string]int64{}
	labels := map[int64][]map[string]any{}
	robots := map[int64]struct {
		id     int64
		name   string
		secret string
		exp    int64
	}{}
	deletedRobots := map[int64]bool{}
	nextProjID := int64(1)
	nextRobotID := int64(10)

	clock := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v2.0/projects/"):
			name := strings.TrimPrefix(r.URL.Path, "/api/v2.0/projects/")
			id, ok := projects[name]
			if !ok {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"project_id": id, "name": name})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v2.0/projects":
			var req struct {
				ProjectName string `json:"project_name"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			nextProjID++
			projects[req.ProjectName] = nextProjID
			w.WriteHeader(http.StatusCreated)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v2.0/labels":
			pid, _ := strconv.ParseInt(r.URL.Query().Get("project_id"), 10, 64)
			_ = json.NewEncoder(w).Encode(labels[pid])
		case r.Method == http.MethodPost && r.URL.Path == "/api/v2.0/labels":
			var l map[string]any
			_ = json.NewDecoder(r.Body).Decode(&l)
			pid := int64(l["project_id"].(float64))
			labels[pid] = append(labels[pid], l)
			w.WriteHeader(http.StatusCreated)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v2.0/quotas":
			_ = json.NewEncoder(w).Encode([]any{})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v2.0/robots":
			var req harbor.CreateRobotRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			nextRobotID++
			rb := struct {
				id     int64
				name   string
				secret string
				exp    int64
			}{
				id:     nextRobotID,
				name:   "robot$" + req.Name,
				secret: "secret-" + strconv.FormatInt(nextRobotID, 10),
				exp:    clock.Add(30 * 24 * time.Hour).Unix(),
			}
			robots[rb.id] = rb
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":         rb.id,
				"name":       rb.name,
				"secret":     rb.secret,
				"expires_at": rb.exp,
			})
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/v2.0/robots/"):
			idStr := strings.TrimPrefix(r.URL.Path, "/api/v2.0/robots/")
			id, _ := strconv.ParseInt(idStr, 10, 64)
			delete(robots, id)
			deletedRobots[id] = true
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	hc, err := harbor.NewClientWithOptions(harbor.Config{
		URL:                 srv.URL,
		Username:            "admin",
		Password:            "pw",
		ClusterName:         "bz1-dev1",
		PublicProject:       "library",
		RobotTTL:            30 * 24 * time.Hour,
		RotationGracePeriod: 10 * time.Minute,
	}, harbor.Options{AllowInsecureHTTP: true})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	sch := runtime.NewScheme()
	_ = corev1.AddToScheme(sch)
	_ = networkingv1.AddToScheme(sch)
	_ = v1.AddToScheme(sch)

	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-a", UID: "ws-uid-1"}}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}}
	sa := &corev1.ServiceAccount{
		ObjectMeta:       metav1.ObjectMeta{Name: "default", Namespace: "team-a"},
		ImagePullSecrets: []corev1.LocalObjectReference{{Name: "existing-secret"}},
	}

	fc := fake.NewClientBuilder().WithScheme(sch).WithTypeConverters(managedfields.NewDeducedTypeConverter()).WithObjects(ws, ns, sa).Build()
	r := &WorkspaceReconciler{
		Client:    fc,
		APIReader: fc,
		Scheme:    sch,
		Harbor:    hc,
		Now:       func() time.Time { return clock },
	}

	ctx := context.Background()
	if _, err := r.reconcileRegistry(ctx, ws, "team-a"); err != nil {
		t.Fatalf("reconcileRegistry initial: %v", err)
	}

	// Project name must default 1:1 to namespace name ("team-a", no "ws-" prefix).
	if ws.Status.Registry == nil || ws.Status.Registry.Phase != registryPhaseReady {
		t.Fatalf("unexpected status.registry: %+v", ws.Status.Registry)
	}
	if ws.Status.Registry.Project != "team-a" {
		t.Fatalf("status.registry.project = %q, want team-a", ws.Status.Registry.Project)
	}
	if !strings.HasSuffix(ws.Status.Registry.OCIPrefix, "/team-a") {
		t.Fatalf("status.registry.ociPrefix = %q", ws.Status.Registry.OCIPrefix)
	}
	if !strings.Contains(ws.Status.Registry.ConsoleURL, "/harbor/projects/") {
		t.Fatalf("status.registry.consoleURL = %q", ws.Status.Registry.ConsoleURL)
	}
	if !strings.HasSuffix(ws.Status.Registry.APIURL, "/api/v2.0/projects/team-a") {
		t.Fatalf("status.registry.apiURL = %q", ws.Status.Registry.APIURL)
	}

	// Verify pull secret in team-a and push secret in team-a-build.
	pullSec := &corev1.Secret{}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: "team-a", Name: naming.RegistryPullSecretName}, pullSec); err != nil {
		t.Fatalf("pull secret missing: %v", err)
	}
	if pullSec.Annotations[naming.AnnotationRobotSlot] != robotSlotA {
		t.Fatalf("pull slot = %q, want a", pullSec.Annotations[naming.AnnotationRobotSlot])
	}
	if !strings.Contains(pullSec.Annotations[naming.AnnotationRobotName], "team-a-bz1-dev1-pull-a") {
		t.Fatalf("pull robot name = %q, want cluster-scoped name", pullSec.Annotations[naming.AnnotationRobotName])
	}
	firstPullID, _ := strconv.ParseInt(pullSec.Annotations[naming.AnnotationRobotID], 10, 64)

	pushSec := &corev1.Secret{}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: "team-a-build", Name: naming.RegistryPushSecretName}, pushSec); err != nil {
		t.Fatalf("push secret missing: %v", err)
	}
	buildNS := &corev1.Namespace{}
	if err := fc.Get(ctx, types.NamespacedName{Name: "team-a-build"}, buildNS); err != nil {
		t.Fatalf("build namespace missing: %v", err)
	}
	if got := buildNS.Labels[naming.LabelBuildFor]; got != "team-a" {
		t.Fatalf("build namespace %s = %q, want team-a", naming.LabelBuildFor, got)
	}
	if got := buildNS.Labels[naming.LabelWorkspace]; got != "" {
		t.Fatalf("build namespace must not carry %s, got %q", naming.LabelWorkspace, got)
	}
	buildSA := &corev1.ServiceAccount{}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: "team-a-build", Name: defaultServiceAccount}, buildSA); err != nil {
		t.Fatalf("build namespace default SA missing: %v", err)
	}
	if buildSA.AutomountServiceAccountToken == nil || *buildSA.AutomountServiceAccountToken {
		t.Fatalf("build namespace default SA automountServiceAccountToken = %v, want false", buildSA.AutomountServiceAccountToken)
	}
	buildNP := &networkingv1.NetworkPolicy{}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: "team-a-build", Name: buildNetworkPolicyName}, buildNP); err != nil {
		t.Fatalf("build namespace isolation NetworkPolicy missing: %v", err)
	}

	// Verify default SA has both existing-secret and workspace-registry-pull.
	gotSA := &corev1.ServiceAccount{}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: "team-a", Name: "default"}, gotSA); err != nil {
		t.Fatalf("get default SA: %v", err)
	}
	foundExisting, foundPull := false, false
	for _, ref := range gotSA.ImagePullSecrets {
		if ref.Name == "existing-secret" {
			foundExisting = true
		}
		if ref.Name == naming.RegistryPullSecretName {
			foundPull = true
		}
	}
	if !foundExisting || !foundPull {
		t.Fatalf("default SA imagePullSecrets = %+v, want existing-secret and %s", gotSA.ImagePullSecrets, naming.RegistryPullSecretName)
	}

	// Advance clock into rotation window (25 days of 30d TTL -> <20% remaining).
	clock = clock.Add(25 * 24 * time.Hour)
	requeue, err := r.reconcileRegistry(ctx, ws, "team-a")
	if err != nil {
		t.Fatalf("reconcileRegistry rotation: %v", err)
	}
	if requeue <= 0 {
		t.Fatalf("expected positive requeue for grace period, got %v", requeue)
	}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: "team-a", Name: naming.RegistryPullSecretName}, pullSec); err != nil {
		t.Fatalf("get rotated pull secret: %v", err)
	}
	if pullSec.Annotations[naming.AnnotationRobotSlot] != robotSlotB {
		t.Fatalf("rotated pull slot = %q, want b", pullSec.Annotations[naming.AnnotationRobotSlot])
	}

	// Advance past grace period and verify old robot is retired.
	clock = clock.Add(15 * time.Minute)
	if _, err := r.reconcileRegistry(ctx, ws, "team-a"); err != nil {
		t.Fatalf("reconcileRegistry retire: %v", err)
	}
	mu.Lock()
	retired := deletedRobots[firstPullID]
	mu.Unlock()
	if !retired {
		t.Fatalf("expected previous robot %d to be retired", firstPullID)
	}

	// Conflict test: another workspace targeting the same project without AllowAdopt.
	wsOther := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "other-ws", UID: "ws-uid-2"},
		Spec:       v1.WorkspaceSpec{Registry: &v1.WorkspaceRegistrySpec{Project: "team-a"}},
	}
	if _, err := r.reconcileRegistry(ctx, wsOther, "other-ws"); err != nil {
		t.Fatalf("conflict should report via status without error loop, got %v", err)
	}
	if wsOther.Status.Registry == nil || wsOther.Status.Registry.Phase != registryPhaseConflict {
		t.Fatalf("expected Conflict status, got %+v", wsOther.Status.Registry)
	}

	// Reserved project name test.
	wsReserved := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "library-ws", UID: "ws-uid-3"}}
	if _, err := r.reconcileRegistry(ctx, wsReserved, "library"); err != nil {
		t.Fatalf("reserved project should report via status, got %v", err)
	}
	if wsReserved.Status.Registry == nil || wsReserved.Status.Registry.Phase != registryPhaseConflict {
		t.Fatalf("expected Conflict for reserved project, got %+v", wsReserved.Status.Registry)
	}
}

type stubRegistryProvider struct {
	cfg            registry.Config
	clock          func() time.Time
	createRobotErr error
	ensureProjErr  error
	nextRobotID    int64
	deletedRobots  []int64
}

func (s *stubRegistryProvider) Config() registry.Config      { return s.cfg }
func (s *stubRegistryProvider) RegistryHost() string         { return "reg.example.com" }
func (s *stubRegistryProvider) ProjectName(ns string) string { return s.cfg.ProjectPrefix + ns }
func (s *stubRegistryProvider) OCIPrefix(p string) string    { return "reg.example.com/" + p }
func (s *stubRegistryProvider) PublicOCIPrefix() string {
	return "reg.example.com/" + s.cfg.PublicProject
}
func (s *stubRegistryProvider) ConsoleURL(id int64) string {
	return "https://reg.example.com/projects/" + strconv.FormatInt(id, 10)
}
func (s *stubRegistryProvider) ProjectAPIURL(p string) string {
	return "https://reg.example.com/api/" + p
}
func (s *stubRegistryProvider) EnsureProject(_ context.Context, req registry.EnsureProjectRequest) (*registry.ProjectInfo, error) {
	if s.ensureProjErr != nil {
		return nil, s.ensureProjErr
	}
	return &registry.ProjectInfo{ProjectID: 42, Name: req.Name}, nil
}
func (s *stubRegistryProvider) ProjectOwner(_ context.Context, _ string) (string, bool, error) {
	return "", false, nil
}
func (s *stubRegistryProvider) EnsureOIDCGroupMember(_ context.Context, _, _ string) error {
	return nil
}
func (s *stubRegistryProvider) DeleteProject(_ context.Context, _ string) error { return nil }
func (s *stubRegistryProvider) CreateRobot(_ context.Context, req registry.CreateRobotRequest) (*registry.Robot, error) {
	if s.createRobotErr != nil {
		return nil, s.createRobotErr
	}
	s.nextRobotID++
	return &registry.Robot{
		ID:        s.nextRobotID,
		Name:      "robot$" + req.Name,
		Secret:    "tok-" + strconv.FormatInt(s.nextRobotID, 10),
		ExpiresAt: s.clock().Add(s.cfg.RobotTTL),
	}, nil
}
func (s *stubRegistryProvider) DeleteRobot(_ context.Context, id int64) error {
	s.deletedRobots = append(s.deletedRobots, id)
	return nil
}

func TestRegistryProviderInterfaceMetricsAndConflictEvents(t *testing.T) {
	clock := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	stub := &stubRegistryProvider{
		cfg: registry.Config{
			ClusterName:         "c1",
			PublicProject:       "library",
			RobotTTL:            24 * time.Hour,
			RotationThreshold:   0.2,
			RotationGracePeriod: 5 * time.Minute,
			StorageQuotaBytes:   -1,
		},
		clock: func() time.Time { return clock },
	}

	sch := runtime.NewScheme()
	_ = corev1.AddToScheme(sch)
	_ = networkingv1.AddToScheme(sch)
	_ = v1.AddToScheme(sch)

	const nsName = "reg-metric-ns"
	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: nsName, UID: "uid-reg-m"}}
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: nsName}}
	fc := fake.NewClientBuilder().WithScheme(sch).WithTypeConverters(managedfields.NewDeducedTypeConverter()).WithObjects(ws, sa).Build()
	rec := events.NewFakeRecorder(16)
	r := &WorkspaceReconciler{
		Client:    fc,
		APIReader: fc,
		Scheme:    sch,
		Harbor:    stub,
		Recorder:  rec,
		Now:       func() time.Time { return clock },
	}

	ctx := context.Background()
	// 1. Typed-nil *harbor.Client is treated as disabled safely.
	var typedNil *harbor.Client
	rNil := &WorkspaceReconciler{Client: fc, Harbor: typedNil}
	if _, err := rNil.reconcileRegistry(ctx, ws, nsName); err != nil {
		t.Fatalf("typed-nil Harbor provider should be ignored safely, got %v", err)
	}

	// 2. Provision via custom registry.Provider records robot expiry timestamp metric and proactive rotation requeue.
	requeue, err := r.reconcileRegistry(ctx, ws, nsName)
	if err != nil {
		t.Fatalf("reconcileRegistry via custom Provider: %v", err)
	}
	if requeue <= 0 {
		t.Fatalf("expected positive proactive robot rotation requeue, got %v", requeue)
	}
	wantExp := float64(clock.Add(24 * time.Hour).Unix())
	if val, ok := gatherControllerMetric(t, "workspace_registry_robot_expiry_timestamp_seconds", map[string]string{
		"namespace": nsName, "secret": naming.RegistryPullSecretName,
	}); !ok || val != wantExp {
		t.Fatalf("expected robot expiry timestamp metric = %v, got val=%v ok=%v", wantExp, val, ok)
	}
	if _, ok := gatherControllerMetric(t, "workspace_registry_robot_expiry_seconds", map[string]string{
		"namespace": nsName, "secret": naming.RegistryPullSecretName,
	}); !ok {
		t.Fatalf("expected robot expiry seconds metric to be recorded")
	}

	// 3. Advance clock 21h into rotation window and inject CreateRobot error -> failure counter increments!
	clock = clock.Add(21 * time.Hour)
	stub.createRobotErr = errors.New("harbor unavailable")
	if _, err := r.reconcileRegistry(ctx, ws, nsName); err == nil {
		t.Fatal("expected error when CreateRobot fails during rotation")
	}
	if val, ok := gatherControllerMetric(t, "workspace_registry_rotation_failures_total", map[string]string{
		"namespace": nsName, "secret": naming.RegistryPullSecretName,
	}); !ok || val < 1 {
		t.Fatalf("expected rotation failure counter >= 1, got val=%v ok=%v", val, ok)
	}

	// 4. Revoking credentials cleans up both expiry and failure metrics.
	stub.createRobotErr = nil
	ws.Spec.Registry = &v1.WorkspaceRegistrySpec{Enabled: new(false)}
	if _, err := r.reconcileRegistry(ctx, ws, nsName); err != nil {
		t.Fatalf("disable registry: %v", err)
	}
	if _, ok := gatherControllerMetric(t, "workspace_registry_robot_expiry_seconds", map[string]string{
		"namespace": nsName, "secret": naming.RegistryPullSecretName,
	}); ok {
		t.Fatalf("expected robot expiry metric deleted after revocation")
	}
	if _, ok := gatherControllerMetric(t, "workspace_registry_rotation_failures_total", map[string]string{
		"namespace": nsName, "secret": naming.RegistryPullSecretName,
	}); ok {
		t.Fatalf("expected rotation failure metric deleted after revocation")
	}

	// 5. Project conflict emits RegistryConflict Warning Event once on transition.
	ws.Spec.Registry = nil
	ws.Status.Registry = nil
	stub.ensureProjErr = registry.ErrProjectConflict
	if _, err := r.reconcileRegistry(ctx, ws, nsName); err != nil {
		t.Fatalf("conflict reconcile: %v", err)
	}
	evs := drainEvents(rec)
	if len(evs) != 1 || !strings.Contains(evs[0], reasonRegistryConflict) {
		t.Fatalf("expected 1 RegistryConflict Warning event, got %v", evs)
	}
	if _, err := r.reconcileRegistry(ctx, ws, nsName); err != nil {
		t.Fatalf("conflict reconcile 2nd: %v", err)
	}
	if dup := drainEvents(rec); len(dup) != 0 {
		t.Fatalf("expected no duplicate RegistryConflict event, got %v", dup)
	}
}
