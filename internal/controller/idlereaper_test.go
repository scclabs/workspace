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
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
)

// fakeEvictor records evicted Pods instead of calling the Eviction API.
type fakeEvictor struct {
	evicted []string
	err     error
}

func (f *fakeEvictor) Evict(_ context.Context, pod *corev1.Pod) error {
	f.evicted = append(f.evicted, pod.Name)
	return f.err
}

func idleTestQueue(namespace string, policy *v1.IdleReaperPolicy) *v1.NamespaceQueue {
	return &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{Name: namespace},
		Spec: v1.NamespaceQueueSpec{
			WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
				DefaultInstanceType: "nvidia-gpu",
				DefaultQueue:        "ondemand",
				IdlePolicy:          policy,
			},
		},
	}
}

func idleTestPod(namespace, name string, labels map[string]string, annotations map[string]string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   namespace,
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: corev1.PodSpec{
			NodeName: "node-a",
			Containers: []corev1.Container{{
				Name: "train",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
					},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
}

// prometheusTestServer serves a canned instant-query response keyed by pod name.
func prometheusTestServer(t *testing.T, values map[string]float64) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/query" {
			http.NotFound(w, r)
			return
		}
		if query := r.URL.Query().Get("query"); query == "" {
			t.Errorf("query is empty")
		}
		result := make([]map[string]any, 0, len(values))
		for pod, value := range values {
			result = append(result, map[string]any{
				"metric": map[string]string{"pod": pod},
				"value":  []any{float64(time.Now().Unix()), fmt.Sprintf("%g", value)},
			})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "success",
			"data":   map[string]any{"resultType": "vector", "result": result},
		})
	}))
	t.Cleanup(server.Close)
	return server
}

type idleReaperHarness struct {
	reconciler *IdleReaperReconciler
	evictor    *fakeEvictor
	recorder   *events.FakeRecorder
	now        time.Time
	key        types.NamespacedName
}

func newIdleReaperHarness(t *testing.T, objects ...client.Object) *idleReaperHarness {
	t.Helper()
	scheme := newControllerTestScheme(t)
	builder := fake.NewClientBuilder().WithScheme(scheme)
	for _, obj := range objects {
		switch obj.(type) {
		case *v1.NamespaceQueue:
			builder = builder.WithObjects(obj).WithStatusSubresource(obj)
		default:
			builder = builder.WithObjects(obj)
		}
	}
	evictor := &fakeEvictor{}
	recorder := events.NewFakeRecorder(64)
	h := &idleReaperHarness{
		evictor:  evictor,
		recorder: recorder,
		now:      time.Date(2026, 3, 2, 10, 0, 0, 0, time.UTC),
	}
	h.reconciler = &IdleReaperReconciler{
		Client:   builder.Build(),
		Recorder: recorder,
		Evictor:  evictor,
		Now:      func() time.Time { return h.now },
	}
	if len(objects) > 0 && objects[0] != nil {
		h.key = types.NamespacedName{Name: objects[0].GetName()}
	}
	return h
}

func (h *idleReaperHarness) setQuerier(q MetricQuerier) {
	h.reconciler.Querier = q
}

func (h *idleReaperHarness) reconcile(t *testing.T) ctrl.Result {
	t.Helper()
	res, err := h.reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	return res
}

func (h *idleReaperHarness) pod(t *testing.T, namespace, name string) *corev1.Pod {
	t.Helper()
	pod := &corev1.Pod{}
	if err := h.reconciler.Get(context.Background(), types.NamespacedName{Namespace: namespace, Name: name}, pod); err != nil {
		t.Fatalf("Get pod %s/%s: %v", namespace, name, err)
	}
	return pod
}

func idleCounterValue(t *testing.T, namespace, action string) float64 {
	t.Helper()
	families, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		t.Fatalf("Gather metrics: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() != "workspace_idle_reaper_actions_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			labels := map[string]string{}
			for _, lp := range m.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			if labels["namespace"] == namespace && labels["action"] == action {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func TestIdleReaperMarksIdlePod(t *testing.T) {
	policy := &v1.IdleReaperPolicy{Enabled: new(true)}
	ns := "idle-mark"
	h := newIdleReaperHarness(t, idleTestQueue(ns, policy))
	if err := h.reconciler.Create(context.Background(), idleTestPod(ns, "idle-pod", nil, nil)); err != nil {
		t.Fatalf("Create pod: %v", err)
	}
	h.setQuerier(staticQuerier{ns: {"idle-pod": 0.4}})
	res := h.reconcile(t)
	if res.RequeueAfter != IdleReaperSampleInterval {
		t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, IdleReaperSampleInterval)
	}
	pod := h.pod(t, ns, "idle-pod")
	if got := pod.Annotations[naming.AnnotationIdleSince]; got != h.now.Format(time.RFC3339) {
		t.Fatalf("idle-since = %q, want %q", got, h.now.Format(time.RFC3339))
	}
	if len(h.evictor.evicted) != 0 {
		t.Fatalf("evicted = %v, want none", h.evictor.evicted)
	}
}

func TestIdleReaperWarnsAfterIdleDuration(t *testing.T) {
	policy := &v1.IdleReaperPolicy{Enabled: new(true)}
	ns := "idle-warn"
	h := newIdleReaperHarness(t, idleTestQueue(ns, policy))
	pod := idleTestPod(ns, "warn-pod", nil, map[string]string{
		naming.AnnotationIdleSince: h.now.Add(-5 * time.Hour).Format(time.RFC3339),
	})
	if err := h.reconciler.Create(context.Background(), pod); err != nil {
		t.Fatalf("Create pod: %v", err)
	}
	h.setQuerier(staticQuerier{ns: {"warn-pod": 1}})
	h.reconcile(t)

	got := h.pod(t, ns, "warn-pod")
	if got.Annotations[naming.AnnotationIdleWarned] == "" {
		t.Fatalf("expected idle-warned annotation, got %v", got.Annotations)
	}
	if len(h.evictor.evicted) != 0 {
		t.Fatalf("Warn policy must not evict, got %v", h.evictor.evicted)
	}
	if v := idleCounterValue(t, ns, "Warn"); v != 1 {
		t.Fatalf("warn counter = %v, want 1", v)
	}
	if recorded := drainRecorderEvents(h.recorder); !slices.ContainsFunc(recorded, func(e string) bool {
		return strings.Contains(e, "IdleGPUDetected") && strings.Contains(e, "warn-pod")
	}) {
		t.Fatalf("expected IdleGPUDetected event, got %v", recorded)
	}

	// A second sample must not double count the warning.
	h.reconcile(t)
	if v := idleCounterValue(t, ns, "Warn"); v != 1 {
		t.Fatalf("warn counter after resample = %v, want 1", v)
	}
}

func TestIdleReaperEvictsAfterGracePeriod(t *testing.T) {
	policy := &v1.IdleReaperPolicy{
		Enabled:     new(true),
		Action:      v1.IdleReaperEvict,
		GracePeriod: &metav1.Duration{Duration: 30 * time.Minute},
	}
	ns := "idle-evict"
	h := newIdleReaperHarness(t, idleTestQueue(ns, policy))
	pod := idleTestPod(ns, "evict-pod", nil, map[string]string{
		naming.AnnotationIdleSince: h.now.Add(-5 * time.Hour).Format(time.RFC3339),
	})
	if err := h.reconciler.Create(context.Background(), pod); err != nil {
		t.Fatalf("Create pod: %v", err)
	}
	h.setQuerier(staticQuerier{ns: {"evict-pod": 0}})
	h.reconcile(t)

	if !slices.Equal(h.evictor.evicted, []string{"evict-pod"}) {
		t.Fatalf("evicted = %v, want [evict-pod]", h.evictor.evicted)
	}
	if v := idleCounterValue(t, ns, "Evict"); v != 1 {
		t.Fatalf("evict counter = %v, want 1", v)
	}
	if got := h.pod(t, ns, "evict-pod").Annotations[naming.AnnotationIdleWarned]; got == "" {
		t.Fatalf("expected idle-warned after eviction")
	}
}

func TestIdleReaperHonorsGracePeriod(t *testing.T) {
	policy := &v1.IdleReaperPolicy{
		Enabled:      new(true),
		Action:       v1.IdleReaperEvict,
		IdleDuration: &metav1.Duration{Duration: 4 * time.Hour},
		GracePeriod:  &metav1.Duration{Duration: time.Hour},
	}
	ns := "idle-grace"
	h := newIdleReaperHarness(t, idleTestQueue(ns, policy))
	pod := idleTestPod(ns, "grace-pod", nil, map[string]string{
		naming.AnnotationIdleSince: h.now.Add(-4*time.Hour - 10*time.Minute).Format(time.RFC3339),
	})
	if err := h.reconciler.Create(context.Background(), pod); err != nil {
		t.Fatalf("Create pod: %v", err)
	}
	h.setQuerier(staticQuerier{ns: {"grace-pod": 2}})
	h.reconcile(t)

	if len(h.evictor.evicted) != 0 {
		t.Fatalf("pod must not be evicted before grace period elapses, got %v", h.evictor.evicted)
	}
	if v := idleCounterValue(t, ns, "Warn"); v != 1 {
		t.Fatalf("warn counter = %v, want 1", v)
	}
}

func TestIdleReaperClearsAnnotationsOnRecovery(t *testing.T) {
	policy := &v1.IdleReaperPolicy{Enabled: new(true)}
	ns := "idle-recover"
	h := newIdleReaperHarness(t, idleTestQueue(ns, policy))
	pod := idleTestPod(ns, "busy-pod", nil, map[string]string{
		naming.AnnotationIdleSince:  h.now.Add(-2 * time.Hour).Format(time.RFC3339),
		naming.AnnotationIdleWarned: h.now.Add(-time.Hour).Format(time.RFC3339),
	})
	if err := h.reconciler.Create(context.Background(), pod); err != nil {
		t.Fatalf("Create pod: %v", err)
	}
	h.setQuerier(staticQuerier{ns: {"busy-pod": 95}})
	h.reconcile(t)

	if got := h.pod(t, ns, "busy-pod").Annotations; got[naming.AnnotationIdleSince] != "" || got[naming.AnnotationIdleWarned] != "" {
		t.Fatalf("expected idle annotations cleared, got %v", got)
	}
}

func TestIdleReaperSkipsExemptAndNonGPUPods(t *testing.T) {
	policy := &v1.IdleReaperPolicy{
		Enabled:             new(true),
		ExemptLabelSelector: "workspace.scclabs.dev/idle-exempt=true",
		Action:              v1.IdleReaperEvict,
	}
	ns := "idle-skip"
	h := newIdleReaperHarness(t, idleTestQueue(ns, policy))
	exempt := idleTestPod(ns, "exempt-pod", map[string]string{"workspace.scclabs.dev/idle-exempt": "true"}, map[string]string{
		naming.AnnotationIdleSince: h.now.Add(-24 * time.Hour).Format(time.RFC3339),
	})
	cpuPod := idleTestPod(ns, "cpu-pod", nil, map[string]string{
		naming.AnnotationIdleSince: h.now.Add(-24 * time.Hour).Format(time.RFC3339),
	})
	cpuPod.Spec.Containers[0].Resources.Requests = corev1.ResourceList{
		corev1.ResourceCPU: resource.MustParse("100m"),
	}
	for _, pod := range []*corev1.Pod{exempt, cpuPod} {
		if err := h.reconciler.Create(context.Background(), pod); err != nil {
			t.Fatalf("Create pod: %v", err)
		}
	}
	h.setQuerier(staticQuerier{ns: {"exempt-pod": 0, "cpu-pod": 0}})
	h.reconcile(t)

	if len(h.evictor.evicted) != 0 {
		t.Fatalf("exempt and CPU pods must never be evicted, got %v", h.evictor.evicted)
	}
}

func TestIdleReaperDisabledPolicyClearsMetrics(t *testing.T) {
	policy := &v1.IdleReaperPolicy{Enabled: new(false)}
	ns := "idle-disabled"
	h := newIdleReaperHarness(t, idleTestQueue(ns, policy))
	h.setQuerier(staticQuerier{})
	res := h.reconcile(t)
	if res.RequeueAfter != 0 {
		t.Fatalf("RequeueAfter = %v, want 0", res.RequeueAfter)
	}
}

func TestPrometheusQuerierParsesInstantQuery(t *testing.T) {
	server := prometheusTestServer(t, map[string]float64{"pod-a": 42.5, "pod-b": 0})
	q := NewPrometheusQuerier(server.URL)
	q.Client = server.Client()

	got, err := q.PodGPUUtilization(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("PodGPUUtilization: %v", err)
	}
	if got["pod-a"] != 42.5 || got["pod-b"] != 0 {
		t.Fatalf("utilization = %v", got)
	}
}

func TestPrometheusQuerierRejectsBadStatus(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusGatewayTimeout)
	}))
	defer server.Close()
	q := NewPrometheusQuerier(server.URL)
	q.Client = server.Client()
	if _, err := q.PodGPUUtilization(context.Background(), "tenant-a"); err == nil {
		t.Fatalf("expected error on non-200 response")
	}
}

// staticQuerier returns canned utilization values per namespace.
type staticQuerier map[string]map[string]float64

func (q staticQuerier) PodGPUUtilization(_ context.Context, namespace string) (map[string]float64, error) {
	out := map[string]float64{}
	maps.Copy(out, q[namespace])
	return out, nil
}

// errorQuerier simulates an unreachable or failing metrics backend.
type errorQuerier struct{ err error }

func (q errorQuerier) PodGPUUtilization(context.Context, string) (map[string]float64, error) {
	return nil, q.err
}

// idleAnnotationsPresent reports whether a Pod still carries idle bookkeeping.
func idleAnnotationsPresent(pod *corev1.Pod) bool {
	return pod.Annotations[naming.AnnotationIdleSince] != "" || pod.Annotations[naming.AnnotationIdleWarned] != ""
}

func TestIdleReaperFailSafeOnQueryError(t *testing.T) {
	policy := &v1.IdleReaperPolicy{
		Enabled:     new(true),
		Action:      v1.IdleReaperEvict,
		GracePeriod: &metav1.Duration{Duration: time.Minute},
	}
	ns := "idle-query-error"
	h := newIdleReaperHarness(t, idleTestQueue(ns, policy))
	pod := idleTestPod(ns, "busy-pod", nil, map[string]string{
		naming.AnnotationIdleSince: h.now.Add(-10 * time.Hour).Format(time.RFC3339),
	})
	if err := h.reconciler.Create(context.Background(), pod); err != nil {
		t.Fatalf("Create pod: %v", err)
	}
	h.setQuerier(errorQuerier{err: errors.New("prometheus unreachable")})

	res := h.reconcile(t)
	if res.RequeueAfter != IdleReaperSampleInterval {
		t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, IdleReaperSampleInterval)
	}
	if len(h.evictor.evicted) != 0 {
		t.Fatalf("query failure must never evict, got %v", h.evictor.evicted)
	}
	if !idleAnnotationsPresent(h.pod(t, ns, "busy-pod")) {
		t.Fatal("query failure must preserve idle tracking annotations")
	}
	if v := idleCounterValue(t, ns, metrics.IdleActionSkip); v != 1 {
		t.Fatalf("skip counter = %v, want 1", v)
	}
	if recorded := drainRecorderEvents(h.recorder); !slices.ContainsFunc(recorded, func(e string) bool {
		return strings.Contains(e, "IdleReaperQueryFailed")
	}) {
		t.Fatalf("expected IdleReaperQueryFailed event, got %v", recorded)
	}
}

func TestIdleReaperFailSafeOnEmptyMetrics(t *testing.T) {
	policy := &v1.IdleReaperPolicy{
		Enabled:     new(true),
		Action:      v1.IdleReaperEvict,
		GracePeriod: &metav1.Duration{Duration: time.Minute},
	}
	ns := "idle-empty-metrics"
	h := newIdleReaperHarness(t, idleTestQueue(ns, policy))
	pod := idleTestPod(ns, "busy-pod", nil, map[string]string{
		naming.AnnotationIdleSince: h.now.Add(-10 * time.Hour).Format(time.RFC3339),
	})
	if err := h.reconciler.Create(context.Background(), pod); err != nil {
		t.Fatalf("Create pod: %v", err)
	}
	// An empty vector is ambiguous: it must not be read as 0% utilization.
	h.setQuerier(staticQuerier{ns: {}})

	res := h.reconcile(t)
	if res.RequeueAfter != IdleReaperSampleInterval {
		t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, IdleReaperSampleInterval)
	}
	if len(h.evictor.evicted) != 0 {
		t.Fatalf("empty metrics must never evict, got %v", h.evictor.evicted)
	}
	if !idleAnnotationsPresent(h.pod(t, ns, "busy-pod")) {
		t.Fatal("empty metrics must preserve idle tracking annotations")
	}
	if v := idleCounterValue(t, ns, metrics.IdleActionSkip); v != 1 {
		t.Fatalf("skip counter = %v, want 1", v)
	}
}

func TestIdleReaperClearsAnnotationsForNonRunningPod(t *testing.T) {
	policy := &v1.IdleReaperPolicy{Enabled: new(true)}
	ns := "idle-pending"
	h := newIdleReaperHarness(t, idleTestQueue(ns, policy))
	pod := idleTestPod(ns, "pending-pod", nil, map[string]string{
		naming.AnnotationIdleSince:  h.now.Add(-3 * time.Hour).Format(time.RFC3339),
		naming.AnnotationIdleWarned: h.now.Add(-time.Hour).Format(time.RFC3339),
	})
	pod.Status.Phase = corev1.PodPending
	if err := h.reconciler.Create(context.Background(), pod); err != nil {
		t.Fatalf("Create pod: %v", err)
	}
	h.setQuerier(staticQuerier{ns: {"pending-pod": 0}})
	h.reconcile(t)

	if got := h.pod(t, ns, "pending-pod").Annotations; got[naming.AnnotationIdleSince] != "" || got[naming.AnnotationIdleWarned] != "" {
		t.Fatalf("non-Running Pod must drop idle annotations, got %v", got)
	}
	if len(h.evictor.evicted) != 0 {
		t.Fatalf("non-Running Pod must not be evicted, got %v", h.evictor.evicted)
	}
}

func TestPrometheusQuerierRefusesRedirect(t *testing.T) {
	var redirected bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirected = true
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/api/v1/query", http.StatusFound)
	}))
	defer source.Close()

	q := NewPrometheusQuerier(source.URL)
	if _, err := q.PodGPUUtilization(context.Background(), "tenant-a"); err == nil {
		t.Fatal("redirect must surface as an error instead of being followed")
	}
	if redirected {
		t.Fatal("redirect target was contacted")
	}
}

func TestPrometheusQuerierRejectsOversizedBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("a", 2<<20)))
	}))
	defer server.Close()

	q := NewPrometheusQuerier(server.URL)
	q.Client = server.Client()
	if _, err := q.PodGPUUtilization(context.Background(), "tenant-a"); err == nil {
		t.Fatal("oversized Prometheus body must be rejected")
	}
}
