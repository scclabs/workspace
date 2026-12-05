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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/harbor"
	"github.com/scclabs/workspace/pkg/naming"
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

	hc, err := harbor.NewClient(harbor.Config{
		URL:                 srv.URL,
		Username:            "admin",
		Password:            "pw",
		ClusterName:         "bz1-dev1",
		PublicProject:       "library",
		RobotTTL:            30 * 24 * time.Hour,
		RotationGracePeriod: 10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	sch := runtime.NewScheme()
	_ = corev1.AddToScheme(sch)
	_ = v1.AddToScheme(sch)

	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-a", UID: "ws-uid-1"}}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}}
	sa := &corev1.ServiceAccount{
		ObjectMeta:       metav1.ObjectMeta{Name: "default", Namespace: "team-a"},
		ImagePullSecrets: []corev1.LocalObjectReference{{Name: "existing-secret"}},
	}

	fc := fake.NewClientBuilder().WithScheme(sch).WithObjects(ws, ns, sa).Build()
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
	for _, k := range []string{
		"pod-security.kubernetes.io/enforce",
		"pod-security.kubernetes.io/audit",
		"pod-security.kubernetes.io/warn",
	} {
		if got := buildNS.Labels[k]; got != "baseline" {
			t.Fatalf("build namespace label %s = %q, want baseline", k, got)
		}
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
