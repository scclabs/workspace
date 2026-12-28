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

package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/scclabs/workspace/internal/controller"
)

func TestCacheSyncTrackerDoesNotWaitForLeaderElection(t *testing.T) {
	var r manager.LeaderElectionRunnable = cacheSyncTracker{}
	if r.NeedLeaderElection() {
		t.Fatal("cacheSyncTracker must return NeedLeaderElection() == false to avoid RollingUpdate /readyz deadlock")
	}
}

func TestBuildShutdownContextDrainsBeforeCancel(t *testing.T) {
	sigCtx, sigCancel := context.WithCancel(context.Background())
	var shuttingDown atomic.Bool
	delay := 120 * time.Millisecond

	runCtx, cancelRun := buildShutdownContext(sigCtx, delay, &shuttingDown)
	defer cancelRun()

	if shuttingDown.Load() {
		t.Fatal("shuttingDown should be false before signal")
	}

	start := time.Now()
	sigCancel()

	// shuttingDown must flip to true well before runCtx cancels.
	deadline := time.Now().Add(50 * time.Millisecond)
	for !shuttingDown.Load() && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if !shuttingDown.Load() {
		t.Fatal("shuttingDown must become true immediately after signal")
	}
	select {
	case <-runCtx.Done():
		t.Fatal("runCtx cancelled prematurely before drainDelay elapsed")
	default:
	}

	select {
	case <-runCtx.Done():
		if elapsed := time.Since(start); elapsed < delay-20*time.Millisecond {
			t.Fatalf("runCtx cancelled too early: elapsed=%s want>=%s", elapsed, delay)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for runCtx cancellation after drainDelay")
	}
}

func TestBuildLeaderElectionID(t *testing.T) {
	allControllers, err := controller.ParseControllers(controller.DefaultControllersCSV(), false, true)
	if err != nil {
		t.Fatalf("ParseControllers default: %v", err)
	}

	// 1. Default --mode=all and --mode=controller preserve "workspace.scclabs.dev" unchanged.
	if got := buildLeaderElectionID(controller.ModeAll, 0, 1, false, allControllers); got != "workspace.scclabs.dev" {
		t.Fatalf("default mode=all leaderElectionID = %q, want workspace.scclabs.dev", got)
	}
	if got := buildLeaderElectionID(controller.ModeController, 0, 1, false, allControllers); got != "workspace.scclabs.dev" {
		t.Fatalf("default mode=controller leaderElectionID = %q, want workspace.scclabs.dev", got)
	}
	// Explicit --controllers matching the full default controller set also preserves "workspace.scclabs.dev".
	if got := buildLeaderElectionID(controller.ModeAll, 0, 1, true, allControllers); got != "workspace.scclabs.dev" {
		t.Fatalf("explicit full set leaderElectionID = %q, want workspace.scclabs.dev", got)
	}

	// 2. Modular --controllers subsets produce distinct, deterministic Lease IDs regardless of CSV order.
	wsSyncA := map[string]bool{controller.NameWorkspace: true, controller.NameSync: true}
	wsSyncB := map[string]bool{controller.NameSync: true, controller.NameWorkspace: true}
	idA := buildLeaderElectionID(controller.ModeController, 0, 1, true, wsSyncA)
	idB := buildLeaderElectionID(controller.ModeController, 0, 1, true, wsSyncB)
	if idA != "workspace.scclabs.dev-sync-workspace" || idA != idB {
		t.Fatalf("expected deterministic subset ID workspace.scclabs.dev-sync-workspace, got idA=%q idB=%q", idA, idB)
	}

	netQuotaQueue := map[string]bool{
		controller.NameNetwork: true,
		controller.NameQuota:   true,
		controller.NameQueue:   true,
	}
	idStages := buildLeaderElectionID(controller.ModeController, 0, 1, true, netQuotaQueue)
	if idStages != "workspace.scclabs.dev-network-queue-quota" || idStages == idA {
		t.Fatalf("expected distinct stage subset ID workspace.scclabs.dev-network-queue-quota, got %q", idStages)
	}

	// 3. Sharded subset and mode=global keep expected suffixes.
	if got := buildLeaderElectionID(controller.ModeController, 2, 4, true, wsSyncA); got != "workspace.scclabs.dev-sync-workspace-shard-2" {
		t.Fatalf("sharded subset leaderElectionID = %q, want workspace.scclabs.dev-sync-workspace-shard-2", got)
	}
	if got := buildLeaderElectionID(controller.ModeGlobal, 0, 4, true, wsSyncA); got != "workspace.scclabs.dev-global" {
		t.Fatalf("mode=global leaderElectionID = %q, want workspace.scclabs.dev-global", got)
	}
}

func TestShouldEnableClusterSecretCache(t *testing.T) {
	// H-11: --controllers=sync --enable-shared-secret-sync=true must keep cluster Secret cache enabled.
	if !shouldEnableClusterSecretCache(true, "", true, true) {
		t.Fatal("H-11: expected cluster Secret cache enabled for --controllers=sync --enable-shared-secret-sync=true")
	}
	if shouldEnableClusterSecretCache(false, "", true, true) {
		t.Fatal("expected cluster Secret cache disabled when shared secret sync and Harbor are both off")
	}
	if shouldEnableClusterSecretCache(false, "https://harbor.example.com", true, true) {
		t.Fatal("expected Harbor-only secret cache disabled when workspace controller is disabled")
	}
	if !shouldEnableClusterSecretCache(false, "https://harbor.example.com", false, false) {
		t.Fatal("expected Harbor secret cache enabled when workspace controller is enabled")
	}
}
