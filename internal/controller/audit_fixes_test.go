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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/harbor"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestAuditFixes_ConcurrentStageDirtySeqNotLostByRecordFullSync(t *testing.T) {
	// CRIT-01: If a watch handler calls markStagesDirty while Reconcile is in-flight,
	// recordFullSync must retain that stage's dirty bit because stageSeq advanced since snapshot.
	r := &WorkspaceReconciler{}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-race", Generation: 1},
		Status:     v1.WorkspaceStatus{Namespace: "team-race"},
	}

	// Seed initial synced state and take snapshot as Reconcile does at start.
	r.recordFullSync(ws, 1, 10, "cat", false, false, workspaceStageDigests{}, reconcileStageResult{sharedReady: true}, time.Time{}, [numWorkspaceStages]uint64{}, 0)
	snap, ok := r.loadSyncState(ws.Name)
	if !ok {
		t.Fatal("expected sync state present")
	}

	// Simulate watch event arriving concurrently while Reconcile is running.
	r.markStagesDirty(ws.Name, stageNetwork)

	// Reconcile finishes and commits using the pre-watch snapshot counters.
	r.recordFullSync(ws, 1, 10, "cat", false, false, workspaceStageDigests{}, reconcileStageResult{sharedReady: true}, time.Time{}, snap.stageSeq, snap.statusOnlySeq)

	after, _ := r.loadSyncState(ws.Name)
	if (after.dirtyStages & stageNetwork) == 0 {
		t.Fatalf("expected stageNetwork dirty bit preserved after concurrent watch event, got dirtyStages=%d", after.dirtyStages)
	}
	if (after.dirtyStages & stageQuota) != 0 {
		t.Fatalf("expected stageQuota clean, got dirtyStages=%d", after.dirtyStages)
	}

	// Reset to clean state, then verify a statusOnly bump arriving mid-fast-path is not cleared by recordUsagePatched.
	r.recordFullSync(ws, 1, 10, "cat", false, false, workspaceStageDigests{}, reconcileStageResult{sharedReady: true}, time.Time{}, after.stageSeq, after.statusOnlySeq)
	r.markStatusOnly(ws.Name)
	snap2, _ := r.loadSyncState(ws.Name)
	r.markStatusOnly(ws.Name) // concurrent status-only event
	r.recordUsagePatched(ws.Name, time.Now(), snap2.statusOnlySeq)
	after2, _ := r.loadSyncState(ws.Name)
	if !after2.statusOnly {
		t.Fatal("expected statusOnly preserved when statusOnlySeq advanced during usage fast path")
	}
}

func TestAuditFixes_UsageFastPathHonorsPendingSharedAndRBExpiry(t *testing.T) {
	// HIGH-01: canRunUsageFastPath must disengage when sharedRequeueActive=true or RB expiry is due.
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	r := &WorkspaceReconciler{
		Kueue: true,
		Now:   func() time.Time { return now },
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a", Generation: 1},
		Spec:       v1.WorkspaceSpec{Compute: &v1.WorkspaceComputeSpec{}},
		Status: v1.WorkspaceStatus{
			Conditions: []metav1.Condition{
				{Type: v1.ConditionReady, Status: metav1.ConditionTrue},
			},
		},
	}
	basePrev := workspaceSyncState{
		synced:      true,
		statusOnly:  true,
		generation:  1,
		namespace:   "team-a",
		cfgHash:     7,
		catalogHash: "c1",
	}

	// Pending shared requeue must block fast path.
	pShared := basePrev
	pShared.sharedRequeueActive = true
	if r.canRunUsageFastPath(ws, pShared, true, "team-a", 7, "c1", false, false) {
		t.Fatal("canRunUsageFastPath must return false while sharedRequeueActive is true")
	}

	// Due RB expiry must block fast path so full reconcile cleans expired RoleBindings.
	pDue := basePrev
	pDue.nextRBExpiryAt = now
	if r.canRunUsageFastPath(ws, pDue, true, "team-a", 7, "c1", false, false) {
		t.Fatal("canRunUsageFastPath must return false when nextRBExpiryAt <= now")
	}

	// Future RB expiry allows fast path.
	pFuture := basePrev
	pFuture.nextRBExpiryAt = now.Add(5 * time.Minute)
	if !r.canRunUsageFastPath(ws, pFuture, true, "team-a", 7, "c1", false, false) {
		t.Fatal("canRunUsageFastPath should allow fast path when nextRBExpiryAt is still in the future")
	}
}

func TestAuditFixes_UnstructuredSpecMatchesDetectsCiliumSpecsDrift(t *testing.T) {
	// HIGH-02: CiliumNetworkPolicy using top-level "specs" (e.g. namespace-agent-kubeapi)
	// must detect drift instead of treating nil "spec" == nil "spec" as equal.
	cur := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "cilium.io/v2",
			"kind":       "CiliumNetworkPolicy",
			"metadata":   map[string]any{"name": naming.NamespaceAgentKubeAPINPName},
			"specs": []any{
				map[string]any{"endpointSelector": map[string]any{"matchLabels": map[string]any{"tampered": "true"}}},
			},
		},
	}
	want := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "cilium.io/v2",
			"kind":       "CiliumNetworkPolicy",
			"metadata":   map[string]any{"name": naming.NamespaceAgentKubeAPINPName},
			"specs": []any{
				map[string]any{"endpointSelector": map[string]any{"matchLabels": map[string]any{naming.LabelAgentKubeAPIAccess: "true"}}},
			},
		},
	}
	if unstructuredSpecMatches(cur, want) {
		t.Fatal("expected unstructuredSpecMatches to detect drift in top-level CiliumNetworkPolicy specs")
	}
	curMatch := want.DeepCopy()
	if !unstructuredSpecMatches(curMatch, want) {
		t.Fatal("expected identical top-level specs to match")
	}
}

func TestAuditFixes_RegistryWaitsForTerminatingNamespace(t *testing.T) {
	// HIGH-03: WorkspaceRegistryReconciler must not call Harbor EnsureProject while
	// the target Namespace is Terminating (DeletionTimestamp != nil).
	s := newControllerTestScheme(t)
	ctx := context.Background()
	now := metav1.Now()
	termNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "team-term",
			UID:               types.UID("ns-uid-term"),
			DeletionTimestamp: &now,
			Finalizers:        []string{"kubernetes"},
			Labels:            map[string]string{naming.LabelWorkspace: "team-term"},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "team-term",
			Finalizers: []string{naming.FinalizerWorkspace, naming.FinalizerWorkspaceRegistry},
		},
		Spec: v1.WorkspaceSpec{
			Registry: &v1.WorkspaceRegistrySpec{Enabled: new(true)},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&v1.Workspace{}).WithObjects(termNS, ws).Build()
	fp := newFakeHarborProvider(nil)
	rec := &WorkspaceRegistryReconciler{
		Client:    cl,
		APIReader: cl,
		Harbor:    fp,
	}
	res, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: ws.Name}})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if res.RequeueAfter == 0 {
		t.Fatal("expected requeue while Namespace is terminating")
	}
	if fp.ensureCalls != 0 {
		t.Fatalf("expected 0 Harbor EnsureProject calls while Namespace is terminating, got %d", fp.ensureCalls)
	}
}

func TestAuditFixes_AgentAccessSetsWebhookMutateAndDigests(t *testing.T) {
	// HIGH-04: agentAccess != Disabled requires webhook-mutate=true even when enforceSecurityPolicy=false.
	cfg, err := platform.Parse(nil)
	if err != nil {
		t.Fatalf("platform.Parse(nil): %v", err)
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-agent-nosec"},
		Spec: v1.WorkspaceSpec{
			EnforceSecurityPolicy: new(false),
			AgentAccess:           &v1.WorkspaceAgentAccessSpec{Mode: v1.AgentAccessModeRunner},
		},
	}
	r := &WorkspaceReconciler{}
	labels, _ := r.buildWorkspaceNamespaceMeta(ws, cfg, false, false, false, nil)
	if labels[naming.LabelWebhookMutate] != valueTrue {
		t.Fatalf("expected %s=true when agentAccess=Runner even with enforceSecurityPolicy=false, got %v",
			naming.LabelWebhookMutate, labels)
	}

	// MED-03: Changing AgentAccess mode must change namespace digest, and network {} vs nil must change network digest.
	dRunner := computeWorkspaceStageDigests(ws, cfg, "cat", false, false)
	wsView := ws.DeepCopy()
	wsView.Spec.AgentAccess.Mode = v1.AgentAccessModeReadOnly
	dView := computeWorkspaceStageDigests(wsView, cfg, "cat", false, false)
	if dRunner.namespace == dView.namespace {
		t.Fatal("expected namespace stage digest to change when AgentAccess mode changes")
	}

	wsNetNil := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-net"}}
	wsNetEmpty := wsNetNil.DeepCopy()
	wsNetEmpty.Spec.Network = &v1.WorkspaceNetworkSpec{}
	if computeWorkspaceStageDigests(wsNetNil, cfg, "cat", false, false).network == computeWorkspaceStageDigests(wsNetEmpty, cfg, "cat", false, false).network {
		t.Fatal("expected network stage digest to distinguish spec.network=nil from spec.network={}")
	}

	// MED-04: robotPermissionsScopedTo permits old public project pull-only permission, rejects write/extra.
	oldPublicPerms := []harbor.RobotPermission{
		{Kind: harborKindProj, Namespace: "team-a", Access: []harbor.RobotAccess{{Resource: "repository", Action: "pull"}}},
		{Kind: harborKindProj, Namespace: "old-public", Access: []harbor.RobotAccess{{Resource: "repository", Action: "pull"}}},
	}
	if !robotPermissionsScopedTo(oldPublicPerms, "team-a", "new-public") {
		t.Fatal("expected robot with primary project + 1 prior public project pull-only perm to stay scoped")
	}
	writePerms := []harbor.RobotPermission{
		{Kind: harborKindProj, Namespace: "team-a", Access: []harbor.RobotAccess{{Resource: "repository", Action: "pull"}}},
		{Kind: harborKindProj, Namespace: "old-public", Access: []harbor.RobotAccess{{Resource: "repository", Action: "push"}}},
	}
	if robotPermissionsScopedTo(writePerms, "team-a", "new-public") {
		t.Fatal("expected robot with push permission on extra project to fail scope check")
	}
}
