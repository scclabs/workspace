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
