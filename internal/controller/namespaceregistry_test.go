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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/harbor"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
	"github.com/scclabs/workspace/pkg/registry"
)

func TestNamespaceRegistryProvisionConflictAndDelete(t *testing.T) {
	var mu sync.Mutex
	projects := map[string]int64{}
	labels := map[int64][]map[string]any{}
	repoCounts := map[string]int64{}
	deletedRobots := map[int64]bool{}
	nextProjID := int64(10)
	nextRobotID := int64(100)
	clock := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)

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
			_ = json.NewEncoder(w).Encode(map[string]any{"project_id": id, "name": name, "repo_count": repoCounts[name]})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v2.0/projects":
			var req struct {
				ProjectName string `json:"project_name"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			nextProjID++
			projects[req.ProjectName] = nextProjID
			w.WriteHeader(http.StatusCreated)
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/v2.0/projects/"):
			name := strings.TrimPrefix(r.URL.Path, "/api/v2.0/projects/")
			if repoCounts[name] > 0 {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			delete(projects, name)
			w.WriteHeader(http.StatusOK)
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
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":         nextRobotID,
				"name":       "robot$" + req.Name,
				"secret":     "sec-" + strconv.FormatInt(nextRobotID, 10),
				"expires_at": clock.Add(30 * 24 * time.Hour).Unix(),
			})
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/v2.0/robots/"):
			id, _ := strconv.ParseInt(strings.TrimPrefix(r.URL.Path, "/api/v2.0/robots/"), 10, 64)
			deletedRobots[id] = true
			w.WriteHeader(http.StatusOK)
		default:
			t.Errorf("unexpected Harbor request: %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	hc, err := harbor.NewClientWithOptions(harbor.Config{
		URL:               srv.URL,
		Username:          "admin",
		Password:          "pass",
		ClusterName:       "bz1-dev1",
		PublicProject:     "library",
		StorageQuotaBytes: 100 << 30,
	}, harbor.Options{AllowInsecureHTTP: true})
	if err != nil {
		t.Fatalf("harbor.NewClient: %v", err)
	}

	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	_ = v1.AddToScheme(s)

	const nsName = "team-alpha"
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName, UID: types.UID("ns-uid-1")}}
	defaultSA := &corev1.ServiceAccount{
		ObjectMeta:       metav1.ObjectMeta{Name: "default", Namespace: nsName},
		ImagePullSecrets: []corev1.LocalObjectReference{{Name: "existing-custom-pull"}},
	}
	nr := &v1.NamespaceRegistry{
		ObjectMeta: metav1.ObjectMeta{Name: singletonCRName, Namespace: nsName},
		Spec: v1.NamespaceRegistrySpec{
			PushSecret:     v1.PushSecretNone,
			DeletionPolicy: v1.DeletionDelete,
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(nr).WithObjects(ns, defaultSA, nr).Build()
	rec := &NamespaceRegistryReconciler{
		Client:    c,
		APIReader: c,
		Harbor:    hc,
		Now:       func() time.Time { return clock },
	}
	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: nsName, Name: singletonCRName}}

	// Reconcile provisions Harbor project, pull Secret, preserves existing SA imagePullSecrets,
	// and never creates <ns>-build.
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	gotNR := &v1.NamespaceRegistry{}
	if err := c.Get(ctx, req.NamespacedName, gotNR); err != nil {
		t.Fatalf("get NamespaceRegistry: %v", err)
	}
	if gotNR.Status.Phase != registryPhaseReady || gotNR.Status.Project != nsName {
		t.Fatalf("expected Ready project %s, got %+v", nsName, gotNR.Status)
	}
	if gotNR.Status.PullSecret != naming.NamespaceRegistryPullSecretName || gotNR.Status.PushSecret != "" {
		t.Fatalf("unexpected secret status: pull=%q push=%q", gotNR.Status.PullSecret, gotNR.Status.PushSecret)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: naming.BuildNamespace(nsName)}, &corev1.Namespace{}); !apierrors.IsNotFound(err) {
		t.Fatalf("NamespaceRegistry must never create companion build namespace, got err=%v", err)
	}

	gotSA := &corev1.ServiceAccount{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: nsName, Name: "default"}, gotSA); err != nil {
		t.Fatalf("get default SA: %v", err)
	}
	if len(gotSA.ImagePullSecrets) != 2 || gotSA.ImagePullSecrets[0].Name != "existing-custom-pull" || gotSA.ImagePullSecrets[1].Name != naming.NamespaceRegistryPullSecretName {
		t.Fatalf("expected existing pull secret preserved alongside managed pull secret: %+v", gotSA.ImagePullSecrets)
	}

	// Enabling pushSecret=SameNamespace writes push Secret inside the same Namespace.
	gotNR.Spec.PushSecret = v1.PushSecretSameNamespace
	if err := c.Update(ctx, gotNR); err != nil {
		t.Fatalf("enable SameNamespace push: %v", err)
	}
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile push: %v", err)
	}
	pushSec := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: nsName, Name: naming.NamespaceRegistryPushSecretName}, pushSec); err != nil {
		t.Fatalf("expected push secret in same namespace: %v", err)
	}

	// Conflicting project owned by another namespace/UID reports Conflict without touching Secrets.
	conflictNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "other-ns", UID: types.UID("uid-other")}}
	conflictNR := &v1.NamespaceRegistry{ObjectMeta: metav1.ObjectMeta{Name: singletonCRName, Namespace: "other-ns"}}
	mu.Lock()
	projects["other-ns"] = 999
	labels[999] = []map[string]any{{"name": "scclabs.dev/owner=bz1-dev1/foreign-uid"}}
	mu.Unlock()
	c2 := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(conflictNR).WithObjects(conflictNS, conflictNR).Build()
	rec2 := &NamespaceRegistryReconciler{Client: c2, APIReader: c2, Harbor: hc, Now: func() time.Time { return clock }}
	if _, err := rec2.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "other-ns", Name: singletonCRName}}); err != nil {
		t.Fatalf("Reconcile conflict: %v", err)
	}
	gotConflict := &v1.NamespaceRegistry{}
	_ = c2.Get(ctx, types.NamespacedName{Namespace: "other-ns", Name: singletonCRName}, gotConflict)
	if gotConflict.Status.Phase != registryPhaseConflict || meta.IsStatusConditionTrue(gotConflict.Status.Conditions, v1.ConditionReady) {
		t.Fatalf("expected Conflict status, got %+v", gotConflict.Status)
	}

	// Deleting NamespaceRegistry revokes robots, cleans Secrets, removes default SA entry, and deletes empty project.
	if err := c.Delete(ctx, gotNR); err != nil {
		t.Fatalf("delete NamespaceRegistry: %v", err)
	}
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("finalize Reconcile: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: nsName, Name: naming.NamespaceRegistryPullSecretName}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected pull secret deleted, got %v", err)
	}
	_ = c.Get(ctx, types.NamespacedName{Namespace: nsName, Name: "default"}, gotSA)
	if len(gotSA.ImagePullSecrets) != 1 || gotSA.ImagePullSecrets[0].Name != "existing-custom-pull" {
		t.Fatalf("expected only pre-existing pull secret to remain on default SA: %+v", gotSA.ImagePullSecrets)
	}
	mu.Lock()
	_, projectStillExists := projects[nsName]
	revokedCount := len(deletedRobots)
	mu.Unlock()
	if projectStillExists {
		t.Fatalf("expected empty owned Harbor project %s to be deleted", nsName)
	}
	if revokedCount < 2 {
		t.Fatalf("expected both pull and push robots revoked, got %d", revokedCount)
	}
}

func TestNamespaceRegistryEventsAndModularMetrics(t *testing.T) {
	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	_ = v1.AddToScheme(s)

	clock := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	stub := &stubRegistryProvider{
		cfg: registry.Config{
			ClusterName:         "c1",
			PublicProject:       "library",
			RobotTTL:            48 * time.Hour,
			RotationThreshold:   0.2,
			RotationGracePeriod: 5 * time.Minute,
			StorageQuotaBytes:   -1,
		},
		clock:         func() time.Time { return clock },
		ensureProjErr: registry.ErrProjectConflict,
	}

	const nsName = "nsreg-ev-ns"
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName, UID: "uid-nsreg-ev"}}
	nr := &v1.NamespaceRegistry{ObjectMeta: metav1.ObjectMeta{Name: singletonCRName, Namespace: nsName, Generation: 1}}
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(nr).WithObjects(ns, nr).Build()
	rec := events.NewFakeRecorder(16)
	r := &NamespaceRegistryReconciler{
		Client:    c,
		APIReader: c,
		Harbor:    stub,
		Recorder:  rec,
		Now:       func() time.Time { return clock },
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: nsName, Name: singletonCRName}}

	// Conflict emits Warning event and sets workspace_modular_ready=0.
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile conflict: %v", err)
	}
	if evs := drainEvents(rec); len(evs) != 1 || !strings.Contains(evs[0], reasonRegistryConflict) {
		t.Fatalf("expected 1 RegistryConflict event, got %v", evs)
	}
	if val, ok := gatherControllerMetric(t, "workspace_modular_ready", map[string]string{
		"kind": naming.OwnerKindNamespaceRegistry, "name": nsName,
	}); !ok || val != 0 {
		t.Fatalf("expected workspace_modular_ready=0 on conflict, got val=%v ok=%v", val, ok)
	}

	// Clearing conflict transitions to Ready=True -> workspace_modular_ready=1 and robot expiry observed.
	stub.ensureProjErr = nil
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile ready: %v", err)
	}
	if val, ok := gatherControllerMetric(t, "workspace_modular_ready", map[string]string{
		"kind": naming.OwnerKindNamespaceRegistry, "name": nsName,
	}); !ok || val != 1 {
		t.Fatalf("expected workspace_modular_ready=1, got val=%v ok=%v", val, ok)
	}

	// Deleting NamespaceRegistry cleans up modular ready and robot metrics.
	cur := &v1.NamespaceRegistry{}
	_ = c.Get(t.Context(), req.NamespacedName, cur)
	if err := c.Delete(t.Context(), cur); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("finalize NamespaceRegistry: %v", err)
	}
	if _, ok := gatherControllerMetric(t, "workspace_modular_ready", map[string]string{
		"kind": naming.OwnerKindNamespaceRegistry, "name": nsName,
	}); ok {
		t.Fatalf("expected workspace_modular_ready deleted after NamespaceRegistry finalize")
	}
}

func TestNamespaceRegistryReservedSystemNamespaceSteadyStateAndPredicate(t *testing.T) {
	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	_ = v1.AddToScheme(s)

	// 1. Bug #8: Platform-configured system namespace (e.g. ingress-nginx in allowedEgressNamespaces) is rejected.
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: "workspace-system"},
		Data:       map[string]string{platform.ConfigKey: "network:\n  allowedEgressNamespaces: [ingress-nginx]\n"},
	}
	sysNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ingress-nginx", UID: "uid-ing"}}
	sysNR := &v1.NamespaceRegistry{ObjectMeta: metav1.ObjectMeta{Name: singletonCRName, Namespace: "ingress-nginx", Generation: 1}}
	clock := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	stub := &stubRegistryProvider{
		cfg:   registry.Config{ClusterName: "c1", PublicProject: "library", RobotTTL: 24 * time.Hour, RotationThreshold: 0.2, StorageQuotaBytes: -1},
		clock: func() time.Time { return clock },
	}
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(sysNR).WithObjects(cm, sysNS, sysNR).Build()
	r := &NamespaceRegistryReconciler{
		Client:    c,
		APIReader: c,
		Config:    &platform.Loader{Reader: c, Namespace: "workspace-system"},
		Harbor:    stub,
		Now:       func() time.Time { return clock },
	}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ingress-nginx", Name: singletonCRName}}); err != nil {
		t.Fatalf("Reconcile reserved system NS: %v", err)
	}
	gotSys := &v1.NamespaceRegistry{}
	_ = c.Get(t.Context(), types.NamespacedName{Namespace: "ingress-nginx", Name: singletonCRName}, gotSys)
	if cond := meta.FindStatusCondition(gotSys.Status.Conditions, v1.ConditionReady); cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != reasonReservedNamespace {
		t.Fatalf("expected Ready=False (ReservedNamespace) for system namespace, got %+v", cond)
	}

	// 2. Steady-state 0 Harbor HTTP calls on converged NamespaceRegistry.
	fh, srv := newFakeHarbor(t)
	hc, err := harbor.NewClientWithOptions(harbor.Config{
		URL: srv.URL, Username: "admin", Password: "pw",
		ClusterName: "c1", PublicProject: "library", StorageQuotaBytes: 10 << 30,
	}, harbor.Options{AllowInsecureHTTP: true})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	okNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "nsreg-steady", UID: "uid-steady"}}
	okSA := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "nsreg-steady"}}
	okNR := &v1.NamespaceRegistry{ObjectMeta: metav1.ObjectMeta{Name: singletonCRName, Namespace: "nsreg-steady", Generation: 1}}
	c2 := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(okNR).WithObjects(okNS, okSA, okNR).Build()
	r2 := &NamespaceRegistryReconciler{
		Client:    c2,
		APIReader: c2,
		Harbor:    hc,
		Now:       func() time.Time { return time.Now().UTC() },
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "nsreg-steady", Name: singletonCRName}}
	if _, err := r2.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("initial NamespaceRegistry Reconcile: %v", err)
	}
	fh.mu.Lock()
	fh.requests = 0
	fh.mu.Unlock()
	res, err := r2.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("steady-state NamespaceRegistry Reconcile: %v", err)
	}
	if res.RequeueAfter < minRobotRotateRequeue {
		t.Fatalf("expected proactive rotation requeue >= %v, got %v", minRobotRotateRequeue, res.RequeueAfter)
	}
	fh.mu.Lock()
	calls := fh.requests
	fh.mu.Unlock()
	if calls != 0 {
		t.Fatalf("expected 0 Harbor HTTP calls on steady-state NamespaceRegistry reconcile, got %d", calls)
	}

	// 3. workspaceRegistryWatchPredicate ignores unrelated status churn and fires on Namespace/Enabled/Deletion changes.
	pred := workspaceRegistryWatchPredicate()
	wsOld := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "w1"}, Status: v1.WorkspaceStatus{Namespace: "w1", Phase: phasePending}}
	wsSame := wsOld.DeepCopy()
	wsSame.Status.Phase = phaseRunning
	if pred.Update(event.UpdateEvent{ObjectOld: wsOld, ObjectNew: wsSame}) {
		t.Fatal("predicate must ignore unrelated Workspace phase update")
	}
	wsDisabled := wsOld.DeepCopy()
	wsDisabled.Spec.Registry = &v1.WorkspaceRegistrySpec{Enabled: new(false)}
	if !pred.Update(event.UpdateEvent{ObjectOld: wsOld, ObjectNew: wsDisabled}) {
		t.Fatal("predicate must pass when spec.registry.enabled toggles")
	}
	wsDeleting := wsOld.DeepCopy()
	nowMeta := metav1.Now()
	wsDeleting.DeletionTimestamp = &nowMeta
	if !pred.Update(event.UpdateEvent{ObjectOld: wsOld, ObjectNew: wsDeleting}) {
		t.Fatal("predicate must pass when Workspace DeletionTimestamp is set")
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

type fakeHarbor struct {
	mu       sync.Mutex
	requests int
	projects map[string]int64
	owners   map[int64]string
	nonEmpty map[string]bool
	robots   map[int64]string
	nextID   int64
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
	defer f.mu.Unlock()
	path := r.URL.Path
	switch {
	case r.Method == http.MethodPost && path == "/api/v2.0/projects":
		var req struct {
			ProjectName string `json:"project_name"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if _, ok := f.projects[req.ProjectName]; ok {
			w.WriteHeader(http.StatusConflict)
			return
		}
		f.addProject(req.ProjectName, "")
		w.WriteHeader(http.StatusCreated)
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
