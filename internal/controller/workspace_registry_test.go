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
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/harbor"
	"github.com/scclabs/workspace/pkg/naming"
)

type fakeHarborProvider struct {
	mu              sync.Mutex
	cfg             harbor.Config
	projects        map[string]*harbor.Project
	deletedProjects []string
	robots          map[int64]*harbor.RobotAccount
	robotPerms      map[int64][]harbor.RobotPermission
	deletedRobots   []int64
	syncedPolicies  map[string]harbor.ProjectPolicies
	nextProjectID   int64
	nextRobotID     int64
}

func newFakeHarborProvider() *fakeHarborProvider {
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
	if existing, ok := f.projects[req.Name]; ok {
		if existing.Owner != "" && req.Owner != "" && existing.Owner != req.Owner {
			return nil, fmt.Errorf("%w: owned by %s", harbor.ErrProjectConflict, existing.Owner)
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

func (f *fakeHarborProvider) CreateRobot(_ context.Context, req harbor.CreateRobotRequest) (*harbor.RobotAccount, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextRobotID++
	id := f.nextRobotID
	rob := &harbor.RobotAccount{
		ID:        id,
		Name:      "robot$" + req.Name,
		Secret:    fmt.Sprintf("secret-%d", id),
		ExpiresAt: time.Now().UTC().Add(f.cfg.RobotTTL),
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
			Name: "team-alpha",
			UID:  types.UID("ns-uid-alpha"),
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
				Enabled:              true,
				StorageQuota:         &quota,
				AutoScan:             &autoScan,
				ImmutableTagPatterns: []string{"release-*"},
				DeletionPolicy:       string(v1.DeletionRetain),
			},
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ns, sa, ws).Build()
	hc := newFakeHarborProvider()
	rec := &WorkspaceReconciler{
		Client:    c,
		APIReader: c,
		Harbor:    hc,
		Now:       func() time.Time { return now },
	}

	ok, _, err := rec.reconcileRegistryStage(ctx, ws, ws.DeepCopy(), ns, "team-alpha")
	if err != nil || !ok {
		t.Fatalf("reconcileRegistryStage = (%v, %v), want (true, nil)", ok, err)
	}
	if ws.Status.Registry == nil || ws.Status.Registry.Phase != registryPhaseReady {
		t.Fatalf("unexpected status.registry: %+v", ws.Status.Registry)
	}
	if ws.Status.Registry.Project != "team-alpha" || ws.Status.Registry.PullSecret != naming.DefaultRegistryPullSecretName {
		t.Fatalf("unexpected project/pullSecret: %+v", ws.Status.Registry)
	}

	// Verify read-only pull robot ONLY (never push!).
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

	// Verify NO <ns>-build namespace was created and NO push Secret exists.
	if err := c.Get(ctx, types.NamespacedName{Name: "team-alpha-build"}, &corev1.Namespace{}); !apierrors.IsNotFound(err) {
		t.Fatalf("workspace must never create <ns>-build namespace, err=%v", err)
	}
	secrets := &corev1.SecretList{}
	if err := c.List(ctx, secrets); err != nil {
		t.Fatal(err)
	}
	if len(secrets.Items) != 1 || secrets.Items[0].Name != naming.DefaultRegistryPullSecretName {
		t.Fatalf("expected only imgbuild-registry-pull Secret, got %d items", len(secrets.Items))
	}

	// Verify SA/default has imgbuild-registry-pull attached.
	gotSA := &corev1.ServiceAccount{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "team-alpha", Name: "default"}, gotSA); err != nil {
		t.Fatal(err)
	}
	foundPull := false
	for _, ref := range gotSA.ImagePullSecrets {
		if ref.Name == naming.DefaultRegistryPullSecretName {
			foundPull = true
		}
	}
	if !foundPull {
		t.Fatalf("default ServiceAccount missing imagePullSecret %s: %+v", naming.DefaultRegistryPullSecretName, gotSA.ImagePullSecrets)
	}

	// Trigger manual dual-slot rotation via annotation.
	ws.Annotations = map[string]string{naming.AnnotationRotateRegistryAt: "rot-1"}
	orig := ws.DeepCopy()
	ok, delay, err := rec.reconcileRegistryStage(ctx, ws, orig, ns, "team-alpha")
	if err != nil || !ok {
		t.Fatalf("rotate reconcile failed: ok=%v err=%v", ok, err)
	}
	if ws.Status.Registry.LastRotatedNonce != "rot-1" || delay <= 0 {
		t.Fatalf("expected rotation recorded with positive retirement delay, got nonce=%q delay=%v", ws.Status.Registry.LastRotatedNonce, delay)
	}
	if len(hc.robots) != 2 {
		t.Fatalf("expected 2 active robot slots during grace period, got %d", len(hc.robots))
	}

	// Advance clock past grace period -> old slot retired.
	now = now.Add(15 * time.Minute)
	if ok, _, err := rec.reconcileRegistryStage(ctx, ws, ws.DeepCopy(), ns, "team-alpha"); err != nil || !ok {
		t.Fatalf("post-grace reconcile failed: %v", err)
	}
	if len(hc.robots) != 1 || len(hc.deletedRobots) != 1 {
		t.Fatalf("expected old slot retired, active=%d deleted=%d", len(hc.robots), len(hc.deletedRobots))
	}

	// Finalize with DeletionPolicy=Retain keeps Harbor project but revokes pull robot.
	if err := rec.finalizeRegistry(ctx, ws, "team-alpha", ns, true); err != nil {
		t.Fatalf("finalizeRegistry Retain: %v", err)
	}
	if len(hc.deletedProjects) != 0 || len(hc.robots) != 0 {
		t.Fatalf("Retain finalize should keep project & revoke robots: deletedProjects=%v robots=%d", hc.deletedProjects, len(hc.robots))
	}

	// Finalize with DeletionPolicy=Delete deletes owned Harbor project.
	ws.Spec.Registry.DeletionPolicy = string(v1.DeletionDelete)
	if err := rec.finalizeRegistry(ctx, ws, "team-alpha", ns, true); err != nil {
		t.Fatalf("finalizeRegistry Delete: %v", err)
	}
	if len(hc.deletedProjects) != 1 || hc.deletedProjects[0] != "team-alpha" {
		t.Fatalf("Delete finalize did not delete project: %v", hc.deletedProjects)
	}
}

func TestWorkspaceRegistryReservedProjectRejected(t *testing.T) {
	ctx := context.Background()
	scheme := newRegistryTestScheme(t)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-beta", UID: "uid-b"}}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-beta"},
		Spec: v1.WorkspaceSpec{
			Registry: &v1.WorkspaceRegistrySpec{
				Enabled: true,
				Project: "library",
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ns, ws).Build()
	rec := &WorkspaceReconciler{Client: c, APIReader: c, Harbor: newFakeHarborProvider()}
	ok, _, err := rec.reconcileRegistryStage(ctx, ws, ws.DeepCopy(), ns, "team-beta")
	if err != nil || ok {
		t.Fatalf("expected reserved project rejection without error, got ok=%v err=%v", ok, err)
	}
	if ws.Status.Registry == nil || ws.Status.Registry.Phase != registryPhaseConflict || !strings.Contains(ws.Status.Registry.Message, "reserved") {
		t.Fatalf("unexpected status: %+v", ws.Status.Registry)
	}
}
