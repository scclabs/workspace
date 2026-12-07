package controller

import (
	"context"
	"encoding/json"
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
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/harbor"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// fakeHarbor is a minimal in-memory Harbor v2 API covering projects, owner
// labels, quotas, and robots.
type fakeHarbor struct {
	mu       sync.Mutex
	requests int
	projects map[string]int64
	owners   map[int64]string
	nonEmpty map[string]bool
	robots   map[int64]string
	nextID   int64
	// beforeCreate runs just before POST /projects is handled (race injection).
	beforeCreate func(name string)
}

func newFakeHarbor(t *testing.T) (*fakeHarbor, *httptest.Server) {
	t.Helper()
	f := &fakeHarbor{
		projects: map[string]int64{},
		owners:   map[int64]string{},
		nonEmpty: map[string]bool{},
		robots:   map[int64]string{},
		nextID:   100,
	}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)
	return f, srv
}

func (f *fakeHarbor) addProject(name, owner string) int64 {
	f.nextID++
	f.projects[name] = f.nextID
	if owner != "" {
		f.owners[f.nextID] = owner
	}
	return f.nextID
}

func (f *fakeHarbor) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.requests++
	f.mu.Unlock()
	if r.Method == http.MethodPost && r.URL.Path == "/api/v2.0/projects" {
		var req struct {
			ProjectName string `json:"project_name"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if f.beforeCreate != nil {
			f.beforeCreate(req.ProjectName)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if _, ok := f.projects[req.ProjectName]; ok {
			w.WriteHeader(http.StatusConflict)
			return
		}
		f.addProject(req.ProjectName, "")
		w.WriteHeader(http.StatusCreated)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	path := r.URL.Path
	switch {
	case r.Method == http.MethodGet && strings.HasPrefix(path, "/api/v2.0/projects/"):
		name := strings.TrimPrefix(path, "/api/v2.0/projects/")
		id, ok := f.projects[name]
		if !ok {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"project_id": id, "name": name})
	case r.Method == http.MethodDelete && strings.HasPrefix(path, "/api/v2.0/projects/"):
		name := strings.TrimPrefix(path, "/api/v2.0/projects/")
		if f.nonEmpty[name] {
			http.Error(w, "project contains repositories", http.StatusPreconditionFailed)
			return
		}
		delete(f.projects, name)
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodGet && path == "/api/v2.0/labels":
		pid, _ := strconv.ParseInt(r.URL.Query().Get("project_id"), 10, 64)
		out := []map[string]any{}
		if o, ok := f.owners[pid]; ok {
			out = append(out, map[string]any{"name": harbor.OwnerLabelName, "description": o, "scope": "p", "project_id": pid})
		}
		_ = json.NewEncoder(w).Encode(out)
	case r.Method == http.MethodPost && path == "/api/v2.0/labels":
		var l struct {
			Description string `json:"description"`
			ProjectID   int64  `json:"project_id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&l)
		if _, ok := f.owners[l.ProjectID]; ok {
			w.WriteHeader(http.StatusConflict)
			return
		}
		f.owners[l.ProjectID] = l.Description
		w.WriteHeader(http.StatusCreated)
	case r.Method == http.MethodGet && path == "/api/v2.0/quotas":
		_ = json.NewEncoder(w).Encode([]any{})
	case r.Method == http.MethodPost && path == "/api/v2.0/robots":
		var req harbor.CreateRobotRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		f.nextID++
		f.robots[f.nextID] = "robot$" + req.Name
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": f.nextID, "name": "robot$" + req.Name, "secret": "s",
			"expires_at": time.Now().Add(30 * 24 * time.Hour).Unix(),
		})
	case r.Method == http.MethodDelete && strings.HasPrefix(path, "/api/v2.0/robots/"):
		id, _ := strconv.ParseInt(strings.TrimPrefix(path, "/api/v2.0/robots/"), 10, 64)
		delete(f.robots, id)
		w.WriteHeader(http.StatusOK)
	default:
		http.NotFound(w, r)
	}
}

func newRegistryTestReconciler(t *testing.T, srvURL, prefix string, objs ...client.Object) (*WorkspaceReconciler, client.Client) {
	t.Helper()
	hc, err := harbor.NewClientWithOptions(harbor.Config{
		URL: srvURL, Username: "admin", Password: "pw",
		ClusterName: "c1", ProjectPrefix: prefix, PublicProject: "public",
	}, harbor.Options{AllowInsecureHTTP: true})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	sch := runtime.NewScheme()
	_ = corev1.AddToScheme(sch)
	_ = networkingv1.AddToScheme(sch)
	_ = v1.AddToScheme(sch)
	fc := fake.NewClientBuilder().WithScheme(sch).WithTypeConverters(managedfields.NewDeducedTypeConverter()).WithObjects(objs...).Build()
	return &WorkspaceReconciler{Client: fc, APIReader: fc, Scheme: sch, Harbor: hc}, fc
}

func defaultSA(ns string) *corev1.ServiceAccount {
	return &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: ns}}
}

// An operator upgrade must keep serving projects created before ownership
// labels existed when the workspace already holds a robot for that project.
func TestRegistryClaimsLegacyUnlabelledProject(t *testing.T) {
	fh, srv := newFakeHarbor(t)
	pid := fh.addProject("ws-team-a", "")
	fh.addProject("ws-team-b", "")

	legacy := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name: naming.RegistryPullSecretName, Namespace: "team-a",
		Labels: map[string]string{
			naming.LabelManagedBy: naming.ManagedBy,
			naming.LabelWorkspace: "team-a",
		},
		Annotations: map[string]string{
			naming.AnnotationRobotName: "robot$ws-team-a-pull-a",
			naming.AnnotationRobotSlot: robotSlotA,
		},
	}}
	r, _ := newRegistryTestReconciler(t, srv.URL, "ws-", legacy, defaultSA("team-a"), defaultSA("team-b"))
	ctx := context.Background()

	wsA := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-a", UID: "uid-a"}}
	if _, err := r.reconcileRegistry(ctx, wsA, "team-a"); err != nil {
		t.Fatalf("reconcile team-a: %v", err)
	}
	if wsA.Status.Registry.Phase != registryPhaseReady || wsA.Status.Registry.ProjectID != pid {
		t.Fatalf("legacy project not claimed: %+v", wsA.Status.Registry)
	}
	if got := fh.owners[pid]; got != "c1/uid-a" {
		t.Fatalf("owner label = %q, want c1/uid-a", got)
	}

	// No managed robot for ws-team-b: an unlabelled project stays a conflict.
	wsB := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-b", UID: "uid-b"}}
	requeue, err := r.reconcileRegistry(ctx, wsB, "team-b")
	if err != nil {
		t.Fatalf("reconcile team-b: %v", err)
	}
	if wsB.Status.Registry.Phase != registryPhaseConflict {
		t.Fatalf("unlabelled project without proof must conflict: %+v", wsB.Status.Registry)
	}
	if requeue != registryConflictRetry {
		t.Fatalf("conflict requeue = %v, want %v", requeue, registryConflictRetry)
	}
}

// A project created by someone else between our lookup and POST must not be
// stamped with our owner label.
func TestRegistryCreateRaceDoesNotClaimForeignProject(t *testing.T) {
	fh, srv := newFakeHarbor(t)
	fh.beforeCreate = func(name string) {
		fh.mu.Lock()
		defer fh.mu.Unlock()
		if _, ok := fh.projects[name]; !ok {
			fh.addProject(name, "c2/other-uid")
		}
	}
	r, _ := newRegistryTestReconciler(t, srv.URL, "", defaultSA("team-a"))
	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-a", UID: "uid-a"}}
	if _, err := r.reconcileRegistry(context.Background(), ws, "team-a"); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if ws.Status.Registry.Phase != registryPhaseConflict {
		t.Fatalf("raced project must conflict, got %+v", ws.Status.Registry)
	}
	if got := fh.owners[fh.projects["team-a"]]; got != "c2/other-uid" {
		t.Fatalf("foreign owner label overwritten: %q", got)
	}
}

// A lost owner label on the project this workspace already reconciled is repaired.
func TestRegistryRepairsLabelForKnownProject(t *testing.T) {
	fh, srv := newFakeHarbor(t)
	pid := fh.addProject("team-a", "")
	r, _ := newRegistryTestReconciler(t, srv.URL, "", defaultSA("team-a"))
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a", UID: "uid-a"},
		Status:     v1.WorkspaceStatus{Registry: &v1.WorkspaceRegistryStatus{Project: "team-a", ProjectID: pid}},
	}
	if _, err := r.reconcileRegistry(context.Background(), ws, "team-a"); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if ws.Status.Registry.Phase != registryPhaseReady || fh.owners[pid] != "c1/uid-a" {
		t.Fatalf("label not repaired: status=%+v owner=%q", ws.Status.Registry, fh.owners[pid])
	}
}

func TestRegistryDisableRevokesCredentials(t *testing.T) {
	fh, srv := newFakeHarbor(t)
	r, fc := newRegistryTestReconciler(t, srv.URL, "", defaultSA("team-a"))
	ctx := context.Background()
	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-a", UID: "uid-a"}}
	if _, err := r.reconcileRegistry(ctx, ws, "team-a"); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(fh.robots) != 2 {
		t.Fatalf("want 2 robots, got %v", fh.robots)
	}

	ws.Spec.Registry = &v1.WorkspaceRegistrySpec{Enabled: new(bool)}
	if _, err := r.reconcileRegistry(ctx, ws, "team-a"); err != nil {
		t.Fatalf("reconcile disabled: %v", err)
	}
	if len(fh.robots) != 0 {
		t.Fatalf("robots not revoked: %v", fh.robots)
	}
	for _, key := range []types.NamespacedName{
		{Namespace: "team-a", Name: naming.RegistryPullSecretName},
		{Namespace: "team-a-build", Name: naming.RegistryPushSecretName},
	} {
		if err := fc.Get(ctx, key, &corev1.Secret{}); err == nil {
			t.Fatalf("secret %s not deleted", key)
		}
	}
	sa := &corev1.ServiceAccount{}
	_ = fc.Get(ctx, types.NamespacedName{Namespace: "team-a", Name: "default"}, sa)
	if len(sa.ImagePullSecrets) != 0 {
		t.Fatalf("default SA still references pull secret: %+v", sa.ImagePullSecrets)
	}
}

func TestFinalizeRegistryOnlyDeletesOwnedEmptyProject(t *testing.T) {
	fh, srv := newFakeHarbor(t)
	fh.addProject("owned-empty", "c1/uid-1")
	fh.addProject("owned-full", "c1/uid-2")
	fh.nonEmpty["owned-full"] = true
	fh.addProject("foreign", "c2/uid-x")
	r, _ := newRegistryTestReconciler(t, srv.URL, "")
	ctx := context.Background()

	for uid, project := range map[string]string{"uid-1": "owned-empty", "uid-2": "owned-full", "uid-3": "foreign"} {
		ws := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: project, UID: types.UID(uid)},
			Spec:       v1.WorkspaceSpec{Registry: &v1.WorkspaceRegistrySpec{DeletionPolicy: v1.DeletionDelete}},
			Status:     v1.WorkspaceStatus{Registry: &v1.WorkspaceRegistryStatus{Phase: registryPhaseReady, Project: project}},
		}
		if err := r.finalizeRegistryWithOptions(ctx, ws, project, false); err != nil {
			t.Fatalf("finalize %s must not block deletion: %v", project, err)
		}
	}
	if _, ok := fh.projects["owned-empty"]; ok {
		t.Fatal("owned empty project should be deleted")
	}
	if _, ok := fh.projects["owned-full"]; !ok {
		t.Fatal("non-empty project must be retained")
	}
	if _, ok := fh.projects["foreign"]; !ok {
		t.Fatal("foreign project must be retained")
	}
}

// Security C-4: Unmanaged Secrets with forged robot annotations must NEVER claim
// unlabeled projects, trigger DeleteRobot, or be adopted/deleted by the operator.
func TestRegistryRefusesUnmanagedSecretAndRobotDeletionC4(t *testing.T) {
	fh, srv := newFakeHarbor(t)
	fh.addProject("team-victim", "")
	fh.mu.Lock()
	fh.robots[777] = "robot$victim-real-robot"
	fh.robots[888] = "robot$victim-prev-robot"
	fh.mu.Unlock()

	forgedSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.RegistryPullSecretName,
			Namespace: "team-victim",
			// Deliberately missing app.kubernetes.io/managed-by=workspace and workspace owner label.
			Annotations: map[string]string{
				naming.AnnotationRobotName:         "robot$team-victim-pull-a",
				naming.AnnotationRobotSlot:         robotSlotA,
				naming.AnnotationRobotID:           "777",
				naming.AnnotationRobotPrevID:       "888",
				naming.AnnotationRobotPrevRetireAt: time.Now().Add(-time.Hour).UTC().Format(time.RFC3339),
			},
		},
		Data: map[string][]byte{corev1.DockerConfigJsonKey: []byte(`{"auths":{}}`)},
	}
	r, fc := newRegistryTestReconciler(t, srv.URL, "", forgedSecret, defaultSA("team-victim"))
	ctx := context.Background()
	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-victim", UID: "uid-attacker"}}

	// 1. Forged unmanaged Secret cannot claim an unlabeled Harbor project.
	if _, err := r.reconcileRegistry(ctx, ws, "team-victim"); err != nil {
		t.Fatalf("unexpected error on unlabeled project conflict: %v", err)
	}
	if ws.Status.Registry == nil || ws.Status.Registry.Phase != registryPhaseConflict {
		t.Fatalf("unmanaged forged secret must not claim project, got %+v", ws.Status.Registry)
	}

	// 2. Even on an owned project, reconcile refuses to adopt/overwrite or retire forged prev-id.
	fh.mu.Lock()
	fh.owners[fh.projects["team-victim"]] = "c1/uid-attacker"
	fh.mu.Unlock()
	if _, err := r.reconcileRegistry(ctx, ws, "team-victim"); err == nil {
		t.Fatal("expected error refusing to adopt unmanaged registry Secret")
	}
	fh.mu.Lock()
	_, robot777Alive := fh.robots[777]
	_, robot888Alive := fh.robots[888]
	fh.mu.Unlock()
	if !robot777Alive || !robot888Alive {
		t.Fatalf("unmanaged secret robot IDs must NEVER be deleted: 777=%v 888=%v", robot777Alive, robot888Alive)
	}

	// 3. Revoking credentials must NEVER delete robot IDs or the unmanaged Secret.
	if err := r.revokeRegistryCredentials(ctx, ws, "team-victim", true); err != nil {
		t.Fatalf("revokeRegistryCredentials: %v", err)
	}
	fh.mu.Lock()
	_, robot777Alive = fh.robots[777]
	_, robot888Alive = fh.robots[888]
	fh.mu.Unlock()
	if !robot777Alive || !robot888Alive {
		t.Fatalf("revoke must NEVER delete robot IDs from unmanaged Secret: 777=%v 888=%v", robot777Alive, robot888Alive)
	}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: "team-victim", Name: naming.RegistryPullSecretName}, &corev1.Secret{}); err != nil {
		t.Fatalf("unmanaged Secret must not be deleted on revoke: %v", err)
	}
}

// Steady-state reconciles must make 0 Harbor HTTP calls while still scheduling
// proactive rotation requeue (>= 1m) and honoring platform reservedProjects.
func TestWorkspaceRegistrySteadyStateZeroHarborCallsAndReservedProjects(t *testing.T) {
	fh, srv := newFakeHarbor(t)
	r, _ := newRegistryTestReconciler(t, srv.URL, "", defaultSA("team-steady"))
	ctx := context.Background()

	// Platform-configured reservedProjects rejects matching project names (and kubeport-system is no longer hardcoded).
	platformCfg := &platform.Config{Registry: platform.RegistryConfig{ReservedProjects: []string{"corp-infra"}}}
	if reason, _ := validateHarborProjectName("kubeport-system", "library"); reason != "" {
		t.Fatalf("kubeport-system must not be hardcoded reserved anymore, got reason=%q", reason)
	}
	if reason, _ := validateHarborProjectName("corp-infra", "library", platformCfg.Registry.ReservedProjects...); reason != "ReservedProjectName" {
		t.Fatalf("expected ReservedProjectName for platform reservedProjects entry, got %q", reason)
	}

	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-steady", UID: "uid-steady", Generation: 1}}
	requeue1, err := r.reconcileRegistryWithConfig(ctx, ws, ws.DeepCopy(), platformCfg, "team-steady")
	if err != nil {
		t.Fatalf("initial reconcileRegistryWithConfig: %v", err)
	}
	if requeue1 < minRobotRotateRequeue {
		t.Fatalf("expected proactive rotation requeue >= %v, got %v", minRobotRotateRequeue, requeue1)
	}
	ws.Status.ObservedGeneration = ws.Generation

	fh.mu.Lock()
	fh.requests = 0
	fh.mu.Unlock()

	requeue2, err := r.reconcileRegistryWithConfig(ctx, ws, ws.DeepCopy(), platformCfg, "team-steady")
	if err != nil {
		t.Fatalf("steady-state reconcileRegistryWithConfig: %v", err)
	}
	if requeue2 < minRobotRotateRequeue {
		t.Fatalf("expected steady-state proactive rotation requeue >= %v, got %v", minRobotRotateRequeue, requeue2)
	}
	fh.mu.Lock()
	steadyCalls := fh.requests
	fh.mu.Unlock()
	if steadyCalls != 0 {
		t.Fatalf("expected 0 Harbor HTTP calls on steady-state reconcile, got %d", steadyCalls)
	}
}
