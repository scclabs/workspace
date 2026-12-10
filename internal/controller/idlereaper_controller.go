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
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/httpclient"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	// IdleReaperSampleInterval is the default delay between two idle GPU samples.
	IdleReaperSampleInterval = 5 * time.Minute
	// IdleReaperQueryTimeout bounds one Prometheus query issued by the built-in querier.
	IdleReaperQueryTimeout = 10 * time.Second
	// DCGMGPUUtilizationMetric is the standard DCGM exporter per-device utilization metric.
	DCGMGPUUtilizationMetric = "DCGM_FI_DEV_GPU_UTIL"

	defaultIdleGPUThresholdPercent = int32(5)
	defaultIdleDuration            = 4 * time.Hour
	defaultIdleGracePeriod         = 30 * time.Minute
)

// MetricQuerier returns the maximum GPU utilization percentage per Pod for one
// Namespace. Pods without any GPU metric series must be omitted from the map so
// the reaper never mistakes missing telemetry for idleness.
type MetricQuerier interface {
	PodGPUUtilization(ctx context.Context, namespace string) (map[string]float64, error)
}

// PodEvictor evicts one idle Pod. The default implementation uses the Kubernetes
// Eviction API so PodDisruptionBudgets stay honored.
type PodEvictor interface {
	Evict(ctx context.Context, pod *corev1.Pod) error
}

// EvictionAPI evicts Pods through the policy/v1 Eviction subresource.
type EvictionAPI struct {
	Client client.Client
}

// Evict implements PodEvictor.
func (e EvictionAPI) Evict(ctx context.Context, pod *corev1.Pod) error {
	if e.Client == nil {
		return fmt.Errorf("eviction client is not configured")
	}
	eviction := &policyv1.Eviction{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pod.Name,
			Namespace: pod.Namespace,
		},
	}
	return e.Client.SubResource("eviction").Create(ctx, pod, eviction)
}

// PrometheusQuerier queries a Prometheus-compatible endpoint for per-Pod maximum
// GPU utilization (DCGM_FI_DEV_GPU_UTIL) using the instant query API.
type PrometheusQuerier struct {
	Endpoint string
	Client   *http.Client
}

// NewPrometheusQuerier builds the default Prometheus-backed MetricQuerier. The
// client refuses redirects so a spoofed endpoint cannot bounce the query to an
// unintended target, and every network phase is bounded by IdleReaperQueryTimeout.
func NewPrometheusQuerier(endpoint string) *PrometheusQuerier {
	return &PrometheusQuerier{
		Endpoint: endpoint,
		Client:   newIdleReaperHTTPClient(),
	}
}

func newIdleReaperHTTPClient() *http.Client {
	return httpclient.NewSafeClient(httpclient.Options{
		Timeout:               IdleReaperQueryTimeout,
		MaxResponseBytes:      httpclient.DefaultMaxResponseBytes,
		InsecureSkipTLSVerify: false,
	})
}

// PodGPUUtilization implements MetricQuerier.
func (q *PrometheusQuerier) PodGPUUtilization(ctx context.Context, namespace string) (map[string]float64, error) {
	if q == nil || strings.TrimSpace(q.Endpoint) == "" {
		return nil, fmt.Errorf("prometheus endpoint is not configured")
	}
	query := url.Values{}
	query.Set("query", fmt.Sprintf("max by (pod) (%s{namespace=%q})", DCGMGPUUtilizationMetric, namespace))
	endpoint := strings.TrimRight(q.Endpoint, "/") + "/api/v1/query?" + query.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("build prometheus query request: %w", err)
	}
	httpClient := q.Client
	if httpClient == nil {
		httpClient = newIdleReaperHTTPClient()
	} else {
		// Honor an injected client's transport (tests, custom TLS) but never let
		// it follow a redirect away from the configured Prometheus endpoint.
		cp := *httpClient
		cp.CheckRedirect = httpclient.RefuseRedirect
		httpClient = &cp
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("query prometheus: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("prometheus query returned status %d", resp.StatusCode)
	}

	body, err := httpclient.ReadLimited(resp.Body, httpclient.DefaultMaxResponseBytes)
	if err != nil {
		return nil, fmt.Errorf("read prometheus response: %w", err)
	}

	var payload struct {
		Status string `json:"status"`
		Data   struct {
			Result []struct {
				Metric struct {
					Pod string `json:"pod"`
				} `json:"metric"`
				Value []json.RawMessage `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, fmt.Errorf("decode prometheus response: %w", err)
	}
	if payload.Status != "success" {
		return nil, fmt.Errorf("prometheus query status %q", payload.Status)
	}

	out := make(map[string]float64, len(payload.Data.Result))
	for _, series := range payload.Data.Result {
		if series.Metric.Pod == "" || len(series.Value) < 2 {
			continue
		}
		var raw string
		if err := json.Unmarshal(series.Value[1], &raw); err != nil {
			continue
		}
		value, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			continue
		}
		out[series.Metric.Pod] = value
	}
	return out, nil
}

// IdleReaperReconciler warns about, and optionally evicts, GPU Pods that stay
// below spec.idlePolicy.gpuUtilizationThreshold for idleDuration plus gracePeriod.
type IdleReaperReconciler struct {
	client.Client
	APIReader               client.Reader
	Config                  *platform.Loader
	Recorder                events.EventRecorder
	Querier                 MetricQuerier
	Evictor                 PodEvictor
	SampleInterval          time.Duration
	Now                     func() time.Time
	MaxConcurrentReconciles int
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespacequeues,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups="",resources=pods/eviction,verbs=create
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile samples GPU utilization for the Namespace matching the NamespaceQueue
// name and advances the per-Pod idle state machine.
func (r *IdleReaperReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	nq := &v1.NamespaceQueue{}
	if err := r.Get(ctx, req.NamespacedName, nq); err != nil {
		if apierrors.IsNotFound(err) {
			metrics.DeleteIdleReaperActions(req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	policy := nq.Spec.IdlePolicy
	if policy == nil || !boolValueOr(policy.Enabled, true) {
		metrics.DeleteIdleReaperActions(nq.Name)
		return ctrl.Result{}, nil
	}
	if r.Querier == nil {
		return ctrl.Result{}, fmt.Errorf("idle reaper metric querier is not configured")
	}

	now := r.now()
	utilization, err := r.Querier.PodGPUUtilization(ctx, nq.Name)
	if err != nil {
		// Fail-safe: a failed, timed-out, or non-200 query is never evidence of
		// idleness. Keep every Pod's tracked state untouched and retry next tick.
		r.recordQueryFailure(nq, fmt.Sprintf("Failed to query GPU utilization for namespace %s: %v", nq.Name, err))
		return ctrl.Result{RequeueAfter: r.sampleInterval()}, nil
	}
	if len(utilization) == 0 {
		// Fail-safe: an empty result is ambiguous (no GPU series exported, a
		// scrape gap, or an empty selector). Treating it as 0% utilization would
		// evict fully loaded training jobs, so skip this sample entirely.
		r.recordQueryFailure(nq, fmt.Sprintf("Prometheus returned no GPU utilization series for namespace %s; skipping sample", nq.Name))
		return ctrl.Result{RequeueAfter: r.sampleInterval()}, nil
	}

	exempt, err := idleExemptSelector(policy)
	if err != nil {
		return ctrl.Result{}, err
	}

	var podList corev1.PodList
	if err := r.List(ctx, &podList, client.InNamespace(nq.Name)); err != nil {
		return ctrl.Result{}, fmt.Errorf("list pods in namespace %s: %w", nq.Name, err)
	}

	threshold := float64(defaultIdleGPUThresholdPercent)
	if policy.GPUUtilizationThreshold != nil {
		threshold = float64(*policy.GPUUtilizationThreshold)
	}
	idleDuration := durationOr(policy.IdleDuration, defaultIdleDuration)
	gracePeriod := durationOr(policy.GracePeriod, defaultIdleGracePeriod)
	action := policy.Action
	if action == "" {
		action = v1.IdleReaperWarn
	}

	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.DeletionTimestamp != nil {
			continue
		}
		if pod.Status.Phase != corev1.PodRunning {
			// A pending, succeeded, or failed Pod must not carry idle
			// bookkeeping into its next incarnation: drop the tracking
			// annotations so a restart starts a fresh idle window.
			if err := r.clearIdleAnnotations(ctx, pod); err != nil {
				return ctrl.Result{}, err
			}
			continue
		}
		if skipIdleReaperCandidate(pod, exempt) {
			continue
		}
		if !r.podUsesGPU(ctx, pod) {
			continue
		}
		util, observed := utilization[pod.Name]
		if !observed {
			// Missing per-Pod series is not 0%: leave the Pod's state untouched.
			continue
		}
		if err := r.reconcileIdlePod(ctx, nq, pod, util, threshold, idleDuration, gracePeriod, action, now); err != nil {
			return ctrl.Result{}, err
		}
	}

	log.V(1).Info("Sampled idle GPU utilization",
		"namespaceQueue", nq.Name, "pods", len(podList.Items), "threshold", threshold)
	return ctrl.Result{RequeueAfter: r.sampleInterval()}, nil
}

// recordQueryFailure surfaces an unusable metric sample as a Warning Event and
// a bounded counter. No Pod state is advanced, so unreadable telemetry can
// never be mistaken for idleness.
func (r *IdleReaperReconciler) recordQueryFailure(nq *v1.NamespaceQueue, message string) {
	if r.Recorder != nil {
		r.Recorder.Eventf(nq, nil, corev1.EventTypeWarning, "IdleReaperQueryFailed", "Sample", "%s", message)
	}
	metrics.IncIdleReaperAction(nq.Name, metrics.IdleActionSkip)
}

// reconcileIdlePod advances one Pod through active → idle-since → warned → evicted.
func (r *IdleReaperReconciler) reconcileIdlePod(
	ctx context.Context,
	nq *v1.NamespaceQueue,
	pod *corev1.Pod,
	utilization, threshold float64,
	idleDuration, gracePeriod time.Duration,
	action v1.IdleReaperAction,
	now time.Time,
) error {
	if utilization > threshold {
		return r.clearIdleAnnotations(ctx, pod)
	}

	idleSince, tracked := parseIdleTimestamp(pod.Annotations[naming.AnnotationIdleSince])
	if !tracked {
		return r.setPodAnnotation(ctx, pod, naming.AnnotationIdleSince, now.UTC().Format(time.RFC3339))
	}

	idleFor := now.Sub(idleSince)
	if idleFor < idleDuration {
		return nil
	}

	warned := pod.Annotations[naming.AnnotationIdleWarned] != ""
	if action != v1.IdleReaperEvict || idleFor < idleDuration+gracePeriod {
		if warned {
			return nil
		}
		r.Recorder.Eventf(pod, nil, corev1.EventTypeWarning, "IdleGPUDetected", "Reap",
			"Pod %s/%s GPU utilization %.1f%% stayed at or below %.1f%% for %s (queue %s)",
			pod.Namespace, pod.Name, utilization, threshold, idleFor.Round(time.Minute), nq.Name)
		metrics.IncIdleReaperAction(pod.Namespace, metrics.IdleActionWarn)
		return r.setPodAnnotation(ctx, pod, naming.AnnotationIdleWarned, now.UTC().Format(time.RFC3339))
	}

	if warned {
		return nil
	}
	evictor := r.Evictor
	if evictor == nil {
		evictor = EvictionAPI{Client: r.Client}
	}
	if err := evictor.Evict(ctx, pod); err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
			// The Pod disappeared or is already terminating; resample next interval.
			return nil
		}
		return fmt.Errorf("evict idle pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}
	r.Recorder.Eventf(pod, nil, corev1.EventTypeWarning, "IdleGPUEvicted", "Reap",
		"Evicted Pod %s/%s after %s below %.1f%% GPU utilization (queue %s)",
		pod.Namespace, pod.Name, idleFor.Round(time.Minute), threshold, nq.Name)
	metrics.IncIdleReaperAction(pod.Namespace, metrics.IdleActionEvict)
	return r.setPodAnnotation(ctx, pod, naming.AnnotationIdleWarned, now.UTC().Format(time.RFC3339))
}

// clearIdleAnnotations removes idle bookkeeping once a Pod becomes active again.
func (r *IdleReaperReconciler) clearIdleAnnotations(ctx context.Context, pod *corev1.Pod) error {
	if pod.Annotations[naming.AnnotationIdleSince] == "" && pod.Annotations[naming.AnnotationIdleWarned] == "" {
		return nil
	}
	orig := pod.DeepCopy()
	delete(pod.Annotations, naming.AnnotationIdleSince)
	delete(pod.Annotations, naming.AnnotationIdleWarned)
	return r.Patch(ctx, pod, client.MergeFrom(orig))
}

// setPodAnnotation writes one idle annotation through a merge patch.
func (r *IdleReaperReconciler) setPodAnnotation(ctx context.Context, pod *corev1.Pod, key, value string) error {
	if pod.Annotations[key] == value {
		return nil
	}
	orig := pod.DeepCopy()
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[key] = value
	return r.Patch(ctx, pod, client.MergeFrom(orig))
}

// podUsesGPU reports whether the Pod requests at least one GPU.
func (r *IdleReaperReconciler) podUsesGPU(ctx context.Context, pod *corev1.Pod) bool {
	if gpus := idlePodGPUCount(pod, r.gpuResources(ctx)); gpus > 0 {
		return true
	}
	return false
}

func (r *IdleReaperReconciler) gpuResources(ctx context.Context) []string {
	if r.Config == nil {
		return nil
	}
	cfg, err := r.Config.Get(ctx)
	if err != nil || cfg == nil {
		return nil
	}
	return cfg.GPU.ResourceNames
}

func (r *IdleReaperReconciler) sampleInterval() time.Duration {
	if r.SampleInterval > 0 {
		return r.SampleInterval
	}
	return IdleReaperSampleInterval
}

func (r *IdleReaperReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// idlePodGPUCount returns the Pod's total GPU request across configured GPU resource names.
func idlePodGPUCount(pod *corev1.Pod, extraGPUResources []string) int64 {
	if pod == nil {
		return 0
	}
	_, _, gpus, _ := instancetype.PodEffectiveRequestsScalar(pod, extraGPUResources...)
	return gpus
}

// skipIdleReaperCandidate reports Pods the reaper must never touch.
func skipIdleReaperCandidate(pod *corev1.Pod, exempt labels.Selector) bool {
	if pod == nil || pod.DeletionTimestamp != nil {
		return true
	}
	switch pod.Status.Phase {
	case corev1.PodSucceeded, corev1.PodFailed:
		return true
	}
	if pod.Spec.NodeName == "" {
		return true
	}
	if exempt != nil && exempt.Matches(labels.Set(pod.Labels)) {
		return true
	}
	return false
}

func idleExemptSelector(policy *v1.IdleReaperPolicy) (labels.Selector, error) {
	if policy == nil || strings.TrimSpace(policy.ExemptLabelSelector) == "" {
		return nil, nil
	}
	sel, err := labels.Parse(policy.ExemptLabelSelector)
	if err != nil {
		return nil, fmt.Errorf("parse idlePolicy.exemptLabelSelector: %w", err)
	}
	return sel, nil
}

func parseIdleTimestamp(raw string) (time.Time, bool) {
	if strings.TrimSpace(raw) == "" {
		return time.Time{}, false
	}
	ts, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, false
	}
	return ts, true
}

func boolValueOr(v *bool, def bool) bool {
	if v == nil {
		return def
	}
	return *v
}

func durationOr(v *metav1.Duration, def time.Duration) time.Duration {
	if v == nil || v.Duration <= 0 {
		return def
	}
	return v.Duration
}

// SetupWithManager registers the idle reaper controller.
func (r *IdleReaperReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Querier == nil {
		return fmt.Errorf("idle reaper requires a MetricQuerier")
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.NamespaceQueue{}, builder.WithPredicates(specOrDeletionPredicate)).
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("idle-reaper").
		Complete(r)
}
