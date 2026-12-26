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
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/harbor"
	"github.com/scclabs/workspace/pkg/naming"
)

type fakeHarborProvider struct {
	mu               sync.Mutex
	cfg              harbor.Config
	projects         map[string]*harbor.Project
	deletedProjects  []string
	robots           map[int64]*harbor.RobotAccount
	robotPerms       map[int64][]harbor.RobotPermission
	deletedRobots    []int64
	syncedPolicies   map[string]harbor.ProjectPolicies
	nextProjectID    int64
	nextRobotID      int64
	ensureCalls      int
	failNextLabelErr error
	now              func() time.Time
}

func newFakeHarborProvider(nowFn func() time.Time) *fakeHarborProvider {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &fakeHarborProvider{
		cfg: harbor.Config{
			URL:                 "https://harbor.example.com",
			ClusterName:         "bz1-dev1",
			PublicProject:       "public",
			StorageQuotaBytes:   50 << 30,
			RobotTTL:            30 * 24 * time.Hour,
			RotationGracePeriod: 10 * time.Minute,
			RotationThreshold:   0.2,
		},
		projects:       map[string]*harbor.Project{},
		robots:         map[int64]*harbor.RobotAccount{},
		robotPerms:     map[int64][]harbor.RobotPermission{},
		syncedPolicies: map[string]harbor.ProjectPolicies{},
		nextProjectID:  100,
		nextRobotID:    1000,
		now:            nowFn,
	}
}

func (f *fakeHarborProvider) Config() harbor.Config { return f.cfg }
func (f *fakeHarborProvider) RegistryHost() string  { return "harbor.example.com" }
func (f *fakeHarborProvider) ProjectName(ns string) string {
	return f.cfg.ProjectPrefix + ns
}
func (f *fakeHarborProvider) OCIPrefix(project string) string {
	return "harbor.example.com/" + project
}
func (f *fakeHarborProvider) PublicOCIPrefix() string {
	if f.cfg.PublicProject == "" {
		return ""
	}
	return "harbor.example.com/" + f.cfg.PublicProject
}
func (f *fakeHarborProvider) ConsoleURL(projectID int64) string {
	return fmt.Sprintf("https://harbor.example.com/harbor/projects/%d/repositories", projectID)
}

func (f *fakeHarborProvider) EnsureProject(_ context.Context, req harbor.EnsureProjectRequest) (*harbor.Project, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureCalls++
	if existing, ok := f.projects[req.Name]; ok {
		if existing.Owner == "" && !req.AllowAdopt && (req.KnownProjectID == 0 || req.KnownProjectID != existing.ProjectID) {
			return nil, fmt.Errorf("%w: unlabeled project %s", harbor.ErrProjectConflict, req.Name)
		}
		if existing.Owner != "" && req.Owner != "" && existing.Owner != req.Owner {
			return nil, fmt.Errorf("%w: owned by %s", harbor.ErrProjectConflict, existing.Owner)
		}
		if existing.Owner == "" {
			existing.Owner = req.Owner
		}
		return existing, nil
	}
	f.nextProjectID++
	used := int64(1024)
	p := &harbor.Project{
		ProjectID:        f.nextProjectID,
		Name:             req.Name,
		Owner:            req.Owner,
		Created:          true,
		StorageUsedBytes: &used,
	}
	if f.failNextLabelErr != nil {
		err := f.failNextLabelErr
		f.failNextLabelErr = nil
		p.Owner = ""
		f.projects[req.Name] = p
		return &harbor.Project{ProjectID: p.ProjectID, Name: p.Name, Created: true}, err
	}
	f.projects[req.Name] = p
	return p, nil
}

func (f *fakeHarborProvider) ProjectOwner(_ context.Context, name string) (string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p, ok := f.projects[name]
	if !ok {
		return "", false, nil
	}
	return p.Owner, true, nil
}

func (f *fakeHarborProvider) SyncProjectPolicies(_ context.Context, _ int64, projectName string, policies harbor.ProjectPolicies) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.syncedPolicies[projectName] = policies
	return nil
}

func (f *fakeHarborProvider) DeleteProject(_ context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.projects, name)
	f.deletedProjects = append(f.deletedProjects, name)
	return nil
}

func (f *fakeHarborProvider) GetRobot(_ context.Context, id int64) (*harbor.RobotAccount, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rob, ok := f.robots[id]
	if !ok {
		return nil, false, nil
	}
	cp := *rob
	cp.Permissions = append([]harbor.RobotPermission(nil), f.robotPerms[id]...)
	return &cp, true, nil
}

func (f *fakeHarborProvider) CreateRobot(_ context.Context, req harbor.CreateRobotRequest) (*harbor.RobotAccount, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextRobotID++
	id := f.nextRobotID
	rob := &harbor.RobotAccount{
		ID:          id,
		Name:        "robot$" + req.Name,
		Secret:      fmt.Sprintf("secret-%d", id),
		ExpiresAt:   f.now().UTC().Add(f.cfg.RobotTTL),
		Permissions: req.Permissions,
	}
	f.robots[id] = rob
	f.robotPerms[id] = req.Permissions
	return rob, nil
}

func (f *fakeHarborProvider) DeleteRobot(_ context.Context, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.robots, id)
	f.deletedRobots = append(f.deletedRobots, id)
	return nil
}

func newRegistryTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestWorkspaceRegistryLifecycleAndDecoupling(t *testing.T) {
	ctx := context.Background()
	scheme := newRegistryTestScheme(t)
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-alpha",
			UID:    types.UID("ns-uid-alpha"),
			Labels: map[string]string{naming.LabelWorkspace: "team-alpha"},
		},
	}
	sa := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "team-alpha"},
	}
	autoScan := true
	quota := resource.MustParse("100Gi")
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-alpha"},
		Spec: v1.WorkspaceSpec{
			Registry: &v1.WorkspaceRegistrySpec{
				Enabled:              new(true),
				StorageQuota:         &quota,
				AutoScan:             &autoScan,
				ImmutableTagPatterns: []string{"release-*"},
				DeletionPolicy:       string(v1.DeletionRetain),
			},
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1.Workspace{}).WithObjects(ns, sa, ws).Build()
	hc := newFakeHarborProvider(func() time.Time { return now })
	rec := &WorkspaceRegistryReconciler{
		Client:    c,
		APIReader: c,
		Harbor:    hc,
		Now:       func() time.Time { return now },
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-alpha"}}
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("initial Reconcile failed: %v", err)
	}
	gotWS := &v1.Workspace{}
	if err := c.Get(ctx, req.NamespacedName, gotWS); err != nil {
		t.Fatal(err)
	}
	if gotWS.Status.Registry == nil || gotWS.Status.Registry.Phase != registryPhaseReady {
		t.Fatalf("unexpected status.registry: %+v", gotWS.Status.Registry)
	}
	if gotWS.Status.Registry.Project != "team-alpha" ||
		gotWS.Status.Registry.ProvisionedProject != "team-alpha" ||
		gotWS.Status.Registry.PullSecret != naming.DefaultRegistryPullSecretName ||
		gotWS.Status.Registry.ActiveRobotID <= 0 {
		t.Fatalf("unexpected project/pullSecret/robot tracking: %+v", gotWS.Status.Registry)
	}

	// PERF-03: steady-state reconcile makes ZERO Harbor HTTP calls.
	callsBefore := hc.ensureCalls
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("steady-state Reconcile failed: %v", err)
	}
	if hc.ensureCalls != callsBefore {
		t.Fatalf("expected 0 Harbor EnsureProject calls in steady state, got %d", hc.ensureCalls-callsBefore)
	}

	// Verify read-only pull robot ONLY and platform-secret label stamped (SEC-07).
	if len(hc.robots) != 1 {
		t.Fatalf("expected 1 pull robot, got %d", len(hc.robots))
	}
	for id, perms := range hc.robotPerms {
		for _, p := range perms {
			for _, a := range p.Access {
				if a.Action != "pull" {
					t.Fatalf("robot %d has non-pull action: %+v", id, a)
				}
			}
		}
	}
	if err := c.Get(ctx, types.NamespacedName{Name: "team-alpha-build"}, &corev1.Namespace{}); !apierrors.IsNotFound(err) {
		t.Fatalf("workspace must never create <ns>-build namespace, err=%v", err)
	}
	sec := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "team-alpha", Name: naming.DefaultRegistryPullSecretName}, sec); err != nil {
		t.Fatal(err)
	}
	if sec.Labels[naming.LabelPlatformSecret] != valueTrue {
		t.Fatalf("expected %s=true on pull Secret, got %+v", naming.LabelPlatformSecret, sec.Labels)
	}

	// SEC-02: Forging robot-prev-id on tenant Secret MUST NEVER delete a foreign Harbor robot!
	hc.robots[99999] = &harbor.RobotAccount{
		ID:          99999,
		Name:        "robot$platform-ci-admin",
		Permissions: []harbor.RobotPermission{{Kind: "project", Namespace: "other-tenant"}},
	}
	hc.robotPerms[99999] = hc.robots[99999].Permissions
	sec.Annotations[naming.AnnotationRobotPrevID] = "99999"
	sec.Annotations[naming.AnnotationRobotPrevRetireAt] = now.Add(-time.Hour).Format(time.RFC3339)
	if err := c.Update(ctx, sec); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile after forged Secret annotation failed: %v", err)
	}
	if _, stillAlive := hc.robots[99999]; !stillAlive {
		t.Fatal("SEC-02 regression: forged Secret annotation deleted foreign Harbor robot 99999")
	}

	// Trigger manual dual-slot rotation via annotation.
	if err := c.Get(ctx, req.NamespacedName, gotWS); err != nil {
		t.Fatal(err)
	}
	gotWS.Annotations = map[string]string{naming.AnnotationRotateRegistryAt: "rot-1"}
	if err := c.Update(ctx, gotWS); err != nil {
		t.Fatal(err)
	}
	res, err := rec.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("rotate reconcile failed: %v", err)
	}
	if err := c.Get(ctx, req.NamespacedName, gotWS); err != nil {
		t.Fatal(err)
	}
	if gotWS.Status.Registry.LastRotatedNonce != "rot-1" || res.RequeueAfter <= 0 || gotWS.Status.Registry.PrevRobotID <= 0 {
		t.Fatalf("expected rotation recorded with prevRobotID & positive requeue, got status=%+v delay=%v", gotWS.Status.Registry, res.RequeueAfter)
	}
	if len(hc.robots) != 3 { // 2 active slots + foreign robot 99999
		t.Fatalf("expected 2 workspace robot slots + 1 foreign robot during grace period, got %d", len(hc.robots))
	}

	// Advance clock past grace period -> old slot retired, foreign robot untouched.
	now = now.Add(15 * time.Minute)
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("post-grace reconcile failed: %v", err)
	}
	if len(hc.robots) != 2 || len(hc.deletedRobots) != 1 {
		t.Fatalf("expected old slot retired, active=%d deleted=%d", len(hc.robots), len(hc.deletedRobots))
	}

	// SEC-06: Two-step project change rejected via controller-only ProvisionedProject immutability.
	if err := c.Get(ctx, req.NamespacedName, gotWS); err != nil {
		t.Fatal(err)
	}
	gotWS.Spec.Registry.Project = "victim-project"
	if err := c.Update(ctx, gotWS); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("immutable project reconcile returned err: %v", err)
	}
	if err := c.Get(ctx, req.NamespacedName, gotWS); err != nil {
		t.Fatal(err)
	}
	if gotWS.Status.Registry.Phase != registryPhaseConflict || !strings.Contains(gotWS.Status.Registry.Message, "immutable") {
		t.Fatalf("SEC-06: expected immutable project conflict, got %+v", gotWS.Status.Registry)
	}
	gotWS.Spec.Registry.Project = ""
	if err := c.Update(ctx, gotWS); err != nil {
		t.Fatal(err)
	}

	// Finalize with DeletionPolicy=Retain keeps Harbor project but revokes pull robot even if NS is gone (SEC-13).
	if err := rec.finalizeRegistry(ctx, gotWS, "team-alpha", nil, false); err != nil {
		t.Fatalf("finalizeRegistry Retain without NS: %v", err)
	}
	if len(hc.deletedProjects) != 0 || len(hc.robots) != 1 { // only foreign 99999 remains
		t.Fatalf("SEC-13 Retain finalize should keep project & revoke robots even without NS: deletedProjects=%v robots=%d", hc.deletedProjects, len(hc.robots))
	}

	// Finalize with DeletionPolicy=Delete deletes owned Harbor project.
	gotWS.Spec.Registry.DeletionPolicy = string(v1.DeletionDelete)
	if err := rec.finalizeRegistry(ctx, gotWS, "team-alpha", ns, true); err != nil {
		t.Fatalf("finalizeRegistry Delete: %v", err)
	}
	if len(hc.deletedProjects) != 1 || hc.deletedProjects[0] != "team-alpha" {
		t.Fatalf("Delete finalize did not delete project: %v", hc.deletedProjects)
	}
}

func TestWorkspaceRegistryBug01AndBug11AndSec13(t *testing.T) {
	// SEC-13: collision-free, length-bounded robot naming.
	a := harborRobotBaseName("app", "prod-1")
	b := harborRobotBaseName("app-prod", "1")
	if a == b {
		t.Fatalf("SEC-13 collision: harborRobotBaseName(app, prod-1) == harborRobotBaseName(app-prod, 1) == %q", a)
	}
	longName := harborRobotBaseName(strings.Repeat("very-long-project-", 10), strings.Repeat("cluster-", 10))
	if len(longName+"-pull-a") > 63 {
		t.Fatalf("SEC-13 length overflow: %q (%d chars)", longName+"-pull-a", len(longName+"-pull-a"))
	}

	ctx := context.Background()
	scheme := newRegistryTestScheme(t)
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-gamma",
			UID:    types.UID("uid-gamma"),
			Labels: map[string]string{naming.LabelWorkspace: "team-gamma"},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-gamma"},
		Spec: v1.WorkspaceSpec{
			Registry: &v1.WorkspaceRegistrySpec{Enabled: new(true)},
		},
	}
	// Notice: no ServiceAccount/default created yet (tests BUG-11 Pending state).
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1.Workspace{}).WithObjects(ns, ws).Build()
	hc := newFakeHarborProvider(func() time.Time { return now })
	hc.failNextLabelErr = errors.New("transient harbor 503 during owner labeling")
	rec := &WorkspaceRegistryReconciler{
		Client:    c,
		APIReader: c,
		Harbor:    hc,
		Now:       func() time.Time { return now },
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-gamma"}}

	// BUG-01: first reconcile fails during labeling AFTER create -> must persist ProjectID!
	if _, err := rec.Reconcile(ctx, req); err == nil {
		t.Fatal("expected transient error on first reconcile")
	}
	gotWS := &v1.Workspace{}
	if err := c.Get(ctx, req.NamespacedName, gotWS); err != nil {
		t.Fatal(err)
	}
	if gotWS.Status.Registry == nil || gotWS.Status.Registry.ProjectID <= 0 || gotWS.Status.Registry.Phase != registryPhaseError {
		t.Fatalf("BUG-01: expected ProjectID persisted on transient label failure, got %+v", gotWS.Status.Registry)
	}

	// Retry recovers via KnownProjectID (no Conflict!) and reports Phase=Pending while SA/default is absent (BUG-11).
	res, err := rec.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("BUG-01 retry failed instead of claiming KnownProjectID: %v", err)
	}
	if err := c.Get(ctx, req.NamespacedName, gotWS); err != nil {
		t.Fatal(err)
	}
	if gotWS.Status.Registry.Phase != registryPhasePending || res.RequeueAfter <= 0 {
		t.Fatalf("BUG-11: expected Phase=Pending waiting for SA/default, got %+v requeue=%v", gotWS.Status.Registry, res.RequeueAfter)
	}
}

func TestWorkspaceRegistryReservedProjectRejected(t *testing.T) {
	ctx := context.Background()
	scheme := newRegistryTestScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-beta",
			UID:    "uid-b",
			Labels: map[string]string{naming.LabelWorkspace: "team-beta"},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-beta"},
		Spec: v1.WorkspaceSpec{
			Registry: &v1.WorkspaceRegistrySpec{
				Enabled: new(true),
				Project: "library",
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1.Workspace{}).WithObjects(ns, ws).Build()
	rec := &WorkspaceRegistryReconciler{Client: c, APIReader: c, Harbor: newFakeHarborProvider(nil)}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-beta"}}
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("expected reserved project rejection without error, got err=%v", err)
	}
	gotWS := &v1.Workspace{}
	if err := c.Get(ctx, req.NamespacedName, gotWS); err != nil {
		t.Fatal(err)
	}
	if gotWS.Status.Registry == nil || gotWS.Status.Registry.Phase != registryPhaseConflict || !strings.Contains(gotWS.Status.Registry.Message, "reserved") {
		t.Fatalf("unexpected status: %+v", gotWS.Status.Registry)
	}
}

func TestUsageFastPathDoesNotSkipRegistryReadyTransition(t *testing.T) {
	rec := &WorkspaceReconciler{
		RegistryAsyncEnabled: true,
		Kueue:                true,
	}
	prev := workspaceSyncState{
		synced:      true,
		dirtyStages: 0,
		statusOnly:  true,
		generation:  1,
		namespace:   "team-race",
		cfgHash:     42,
		catalogHash: "cat-1",
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-race", Generation: 1},
		Spec: v1.WorkspaceSpec{
			Compute:  &v1.WorkspaceComputeSpec{},
			Registry: &v1.WorkspaceRegistrySpec{Enabled: new(true)},
		},
		Status: v1.WorkspaceStatus{
			Conditions: []metav1.Condition{
				{Type: v1.ConditionReady, Status: metav1.ConditionFalse, Reason: "StageNotReady"},
				{Type: v1.ConditionRegistry, Status: metav1.ConditionTrue, Reason: reasonApplied},
			},
		},
	}
	if rec.canRunUsageFastPath(ws, prev, true, "team-race", 42, "cat-1", false, false) {
		t.Fatal("canRunUsageFastPath must return false when Ready=False even if statusOnly=true")
	}
	// Once Ready=True, Registry.Phase=Ready, and RegistryReady=True (non-Disabled), usage fast path is permitted.
	ws.Status.Conditions[0].Status = metav1.ConditionTrue
	if rec.canRunUsageFastPath(ws, prev, true, "team-race", 42, "cat-1", false, false) {
		t.Fatal("canRunUsageFastPath must return false when Status.Registry is nil")
	}
	ws.Status.Registry = &v1.WorkspaceRegistryStatus{Phase: registryPhaseDisabled}
	ws.Status.Conditions[1].Reason = reasonDisabled
	if rec.canRunUsageFastPath(ws, prev, true, "team-race", 42, "cat-1", false, false) {
		t.Fatal("canRunUsageFastPath must return false while Registry is still Disabled")
	}
	ws.Status.Registry.Phase = registryPhaseReady
	ws.Status.Conditions[1].Reason = reasonApplied
	if !rec.canRunUsageFastPath(ws, prev, true, "team-race", 42, "cat-1", false, false) {
		t.Fatal("canRunUsageFastPath should return true once Ready=True and RegistryReady=True")
	}
	// If RegistryReady flips back to False (e.g. Harbor outage/conflict), usage fast path must disengage.
	ws.Status.Conditions[1].Status = metav1.ConditionFalse
	if rec.canRunUsageFastPath(ws, prev, true, "team-race", 42, "cat-1", false, false) {
		t.Fatal("canRunUsageFastPath must return false when RegistryReady flips to False")
	}
}
