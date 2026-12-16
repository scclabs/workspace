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

package harbor

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestReviewR2_CircuitBreakerHalfOpenDoesNotWedgeOnCanceledProbe(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	c, err := NewClient(Config{URL: srv.URL, Insecure: true, RateLimitQPS: 100, RateLimitBurst: 100})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	// Trip circuit open, then wind openUntil into the past so the next call enters half-open.
	for range circuitFailureThreshold {
		c.cb.recordFailure(time.Now().Add(-time.Minute))
	}
	c.cb.mu.Lock()
	c.cb.openUntil = time.Now().Add(-time.Second)
	c.cb.mu.Unlock()

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := c.doJSON(canceledCtx, http.MethodGet, "/api/v2.0/health", nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on half-open probe, got %v", err)
	}
	// Subsequent healthy probe MUST succeed instead of returning ErrCircuitOpen forever.
	status, _, err := c.doJSON(context.Background(), http.MethodGet, "/api/v2.0/health", nil)
	if err != nil || status != http.StatusOK {
		t.Fatalf("expected circuit breaker to recover after canceled half-open probe, status=%d err=%v", status, err)
	}
}
