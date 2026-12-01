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
		RobotTTL:            30 * 24 * time.Hour,
		RotationGracePeriod: 10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	sch := runtime.NewScheme()
	_ = corev1.AddToScheme(sch)
	_ = v1.AddToScheme(sch)

	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}}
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
	requeue, err := r.reconcileRegistry(ctx, ws, "team-a")
	if err != nil {
		t.Fatalf("initial reconcileRegistry: %v", err)
	}
	if requeue != 0 {
		t.Fatalf("expected 0 requeue on initial provision, got %v", requeue)
	}

	// Verify pull secret is in business namespace and attached to default SA.
	pullSec := &corev1.Secret{}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: "team-a", Name: naming.RegistryPullSecretName}, pullSec); err != nil {
		t.Fatalf("pull secret missing in team-a: %v", err)
	}
	if pullSec.Annotations[naming.AnnotationRobotSlot] != robotSlotA {
		t.Fatalf("expected pull slot a, got %q", pullSec.Annotations[naming.AnnotationRobotSlot])
	}
	origPullID, _ := strconv.ParseInt(pullSec.Annotations[naming.AnnotationRobotID], 10, 64)

	updatedSA := &corev1.ServiceAccount{}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: "team-a", Name: "default"}, updatedSA); err != nil {
		t.Fatalf("get default sa: %v", err)
	}
	if len(updatedSA.ImagePullSecrets) != 2 || updatedSA.ImagePullSecrets[1].Name != naming.RegistryPullSecretName {
		t.Fatalf("expected existing + pull secret on default SA, got %+v", updatedSA.ImagePullSecrets)
	}

	// Verify push secret is ONLY in team-a-build and NOT in team-a.
	pushSec := &corev1.Secret{}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: "team-a-build", Name: naming.RegistryPushSecretName}, pushSec); err != nil {
		t.Fatalf("push secret missing in team-a-build: %v", err)
	}
	if pushSec.Annotations[naming.AnnotationRobotSlot] != robotSlotA {
		t.Fatalf("expected push slot a, got %q", pushSec.Annotations[naming.AnnotationRobotSlot])
	}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: "team-a", Name: naming.RegistryPushSecretName}, &corev1.Secret{}); err == nil {
		t.Fatal("push secret must NEVER exist in business namespace team-a")
	}

	// Advance clock to 25 days (remaining 5d < 20% of 30d = 6d) -> triggers rotation to slot b!
	clock = clock.Add(25 * 24 * time.Hour)
	requeue, err = r.reconcileRegistry(ctx, ws, "team-a")
	if err != nil {
		t.Fatalf("rotation reconcileRegistry: %v", err)
	}
	if requeue != 10*time.Minute {
		t.Fatalf("expected 10m grace requeue, got %v", requeue)
	}

	if err := fc.Get(ctx, types.NamespacedName{Namespace: "team-a", Name: naming.RegistryPullSecretName}, pullSec); err != nil {
		t.Fatalf("get rotated pull secret: %v", err)
	}
	if pullSec.Annotations[naming.AnnotationRobotSlot] != robotSlotB {
		t.Fatalf("expected pull slot b after rotation, got %q", pullSec.Annotations[naming.AnnotationRobotSlot])
	}
	if deletedRobots[origPullID] {
		t.Fatal("old robot must NOT be deleted before grace period expires")
	}

	// Advance clock past 10m grace period -> old robot is retired!
	clock = clock.Add(11 * time.Minute)
	if _, err := r.reconcileRegistry(ctx, ws, "team-a"); err != nil {
		t.Fatalf("retire reconcileRegistry: %v", err)
	}
	if !deletedRobots[origPullID] {
		t.Fatalf("expected old pull robot %d to be deleted after grace period", origPullID)
	}
}
