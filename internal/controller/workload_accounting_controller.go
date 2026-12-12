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
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/capacity"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
)

const (
	dedupRingBuckets         = 24
	maxDedupEntriesPerBucket = 8192
)

// dedupRing is an O(1) 24-bucket hourly ring buffer for Workload completion
// deduplication, replacing O(N^2) map scans under lock (P3).
type dedupRing struct {
	headHour int64
	headIdx  int
	buckets  [dedupRingBuckets]map[string]struct{}
}

func (d *dedupRing) advance(now time.Time) {
	h := now.Unix() / 3600
	if d.headHour == 0 {
		d.headHour = h
		d.headIdx = 0
		return
	}
	delta := h - d.headHour
	if delta <= 0 {
		return
	}
	if delta >= dedupRingBuckets {
		d.buckets = [dedupRingBuckets]map[string]struct{}{}
		d.headHour = h
		d.headIdx = 0
		return
	}
	for range delta {
		d.headIdx = (d.headIdx + 1) % dedupRingBuckets
		d.buckets[d.headIdx] = nil
		d.headHour++
	}
}

func (d *dedupRing) contains(key string, now time.Time) bool {
	d.advance(now)
	for i := range dedupRingBuckets {
		if b := d.buckets[i]; b != nil {
			if _, ok := b[key]; ok {
				return true
			}
		}
	}
	return false
}

func (d *dedupRing) add(key string, now time.Time) {
	d.advance(now)
	b := d.buckets[d.headIdx]
	if b == nil || len(b) >= maxDedupEntriesPerBucket {
		b = make(map[string]struct{}, 64)
		d.buckets[d.headIdx] = b
	}
	b[key] = struct{}{}
}

func (d *dedupRing) count() int {
	total := 0
	for i := range dedupRingBuckets {
		total += len(d.buckets[i])
	}
	return total
}

type activeWorkloadSession struct {
	uid        string
	workspace  string
	admittedAt time.Time
	usage      map[metrics.GPUUsageKey]int32
}

// WorkloadAccountingReconciler watches Kueue v1beta2 Workload lifecycle transitions
// (Admitted -> Finished / Evicted / Deleted) to compute exact GPU-seconds per
// workspace, hardware family, and queue class instead of reconcile-interval sampling.
type WorkloadAccountingReconciler struct {
	client.Client
	Config *platformloader.Loader
	Now    func() time.Time

	mu       sync.Mutex
	active   map[string]activeWorkloadSession
	recorded dedupRing
}

// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=workloads,verbs=get;list;watch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=workloadpriorityclasses,verbs=get;list;watch;create;update;patch;delete

func (r *WorkloadAccountingReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// Reconcile tracks a Kueue Workload's admitted GPU allocation and records exact
// GPU-seconds when the workload finishes, is evicted, or is deleted.
func (r *WorkloadAccountingReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	key := req.String()
	wl := &unstructured.Unstructured{}
	wl.SetGroupVersionKind(kueue.WorkloadGVK)
	if err := r.Get(ctx, req.NamespacedName, wl); err != nil {
		if apierrors.IsNotFound(err) {
			r.finishSession(key, r.now())
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	admitted, admittedAt := workloadConditionTime(wl, "Admitted")
	finished, finishedAt := workloadConditionTime(wl, "Finished")
	evicted, evictedAt := workloadConditionTime(wl, "Evicted")

	if admitted && !finished && !evicted && wl.GetDeletionTimestamp().IsZero() {
		usage := extractWorkloadGPUUsage(wl, r.extraGPUResources(ctx))
		if len(usage) == 0 {
			return ctrl.Result{}, nil
		}
		wsName := r.resolveWorkspaceName(ctx, wl.GetNamespace())
		if wsName == "" {
			return ctrl.Result{}, nil
		}
		r.mu.Lock()
		if r.active == nil {
			r.active = map[string]activeWorkloadSession{}
		}
		if admittedAt.IsZero() {
			if prev, exists := r.active[key]; exists && !prev.admittedAt.IsZero() {
				admittedAt = prev.admittedAt
			} else {
				admittedAt = r.now()
			}
		}
		r.active[key] = activeWorkloadSession{
			uid:        string(wl.GetUID()),
			workspace:  wsName,
			admittedAt: admittedAt,
			usage:      usage,
		}
		r.mu.Unlock()
		return ctrl.Result{}, nil
	}

	// Workload has finished, been evicted, or is terminating.
	endAt := r.now()
	switch {
	case finished && !finishedAt.IsZero():
		endAt = finishedAt
	case evicted && !evictedAt.IsZero():
		endAt = evictedAt
	}
	r.recordWorkloadCompletion(ctx, key, wl, admittedAt, endAt)
	return ctrl.Result{}, nil
}

func (r *WorkloadAccountingReconciler) finishSession(key string, endAt time.Time) {
	now := r.now()
	r.mu.Lock()
	sess, ok := r.active[key]
	if ok {
		delete(r.active, key)
	}
	var dedupKey string
	if ok && sess.uid != "" && !sess.admittedAt.IsZero() {
		dedupKey = sess.uid + "|" + sess.admittedAt.UTC().Format(time.RFC3339Nano)
		if r.recorded.contains(dedupKey, now) {
			r.mu.Unlock()
			return
		}
	}
	r.mu.Unlock()
	if !ok || len(sess.usage) == 0 {
		return
	}
	if elapsed := endAt.Sub(sess.admittedAt); elapsed > 0 {
		metrics.AddComputeGPUSeconds(sess.workspace, sess.usage, elapsed.Seconds())
		if dedupKey != "" {
			r.mu.Lock()
			r.recorded.add(dedupKey, now)
			r.mu.Unlock()
		}
	}
}

func (r *WorkloadAccountingReconciler) recordWorkloadCompletion(
	ctx context.Context,
	key string,
	wl *unstructured.Unstructured,
	admittedAt, endAt time.Time,
) {
	uid := string(wl.GetUID())
	now := r.now()

	// B12: consume active session first so evicted/preempted workloads (where Kueue
	// clears Admitted=True and workloadConditionTime returns zero) retain their real
	// session admittedAt timestamp for exact GPU-second accounting and per-session dedup.
	r.mu.Lock()
	sess, hadActive := r.active[key]
	if hadActive {
		delete(r.active, key)
	}
	effectiveAdmittedAt := admittedAt
	if hadActive && !sess.admittedAt.IsZero() {
		effectiveAdmittedAt = sess.admittedAt
	}
	var dedupKey string
	if uid != "" && !effectiveAdmittedAt.IsZero() {
		dedupKey = uid + "|" + effectiveAdmittedAt.UTC().Format(time.RFC3339Nano)
		if r.recorded.contains(dedupKey, now) {
			r.mu.Unlock()
			return
		}
	}
	r.mu.Unlock()

	if !hadActive {
		if effectiveAdmittedAt.IsZero() {
			return
		}
		usage := extractWorkloadGPUUsage(wl, r.extraGPUResources(ctx))
		if len(usage) == 0 {
			return
		}
		wsName := r.resolveWorkspaceName(ctx, wl.GetNamespace())
		if wsName == "" {
			return
		}
		sess = activeWorkloadSession{
			uid:        uid,
			workspace:  wsName,
			admittedAt: effectiveAdmittedAt,
			usage:      usage,
		}
	}

	if elapsed := endAt.Sub(sess.admittedAt); elapsed > 0 {
		metrics.AddComputeGPUSeconds(sess.workspace, sess.usage, elapsed.Seconds())
		if dedupKey != "" {
			r.mu.Lock()
			r.recorded.add(dedupKey, now)
			r.mu.Unlock()
		}
	}
}

func (r *WorkloadAccountingReconciler) extraGPUResources(ctx context.Context) []string {
	if r.Config == nil {
		return nil
	}
	cfg, err := r.Config.Get(ctx)
	if err != nil || cfg == nil {
		return nil
	}
	return cfg.GPU.ResourceNames
}

func (r *WorkloadAccountingReconciler) resolveWorkspaceName(ctx context.Context, namespace string) string {
	if namespace == "" {
		return ""
	}
	var ns corev1.Namespace
	if err := r.Get(ctx, client.ObjectKey{Name: namespace}, &ns); err != nil {
		return ""
	}
	return strings.TrimSpace(ns.Labels[naming.LabelWorkspace])
}

func workloadConditionTime(wl *unstructured.Unstructured, condType string) (bool, time.Time) {
	conds, found, err := unstructured.NestedSlice(wl.Object, "status", "conditions")
	if err != nil || !found {
		return false, time.Time{}
	}
	for _, raw := range conds {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if t, _ := m["type"].(string); t != condType {
			continue
		}
		status, _ := m["status"].(string)
		if status != "True" {
			return false, time.Time{}
		}
		tsRaw, _ := m["lastTransitionTime"].(string)
		ts, _ := time.Parse(time.RFC3339, tsRaw)
		return true, ts
	}
	return false, time.Time{}
}

func extractWorkloadGPUUsage(wl *unstructured.Unstructured, extraGPUResources []string) map[metrics.GPUUsageKey]int32 {
	assignments, found, err := unstructured.NestedSlice(wl.Object, "status", "admission", "podSetAssignments")
	if err != nil || !found || len(assignments) == 0 {
		return nil
	}
	queueName, _, _ := unstructured.NestedString(wl.Object, "spec", "queueName")
	queueClass := queueClassForLocalQueue(queueName)

	extraSet := make(map[string]bool, len(extraGPUResources))
	for _, r := range extraGPUResources {
		if trimmed := strings.TrimSpace(r); trimmed != "" {
			extraSet[trimmed] = true
		}
	}

	out := map[metrics.GPUUsageKey]int32{}
	for _, raw := range assignments {
		a, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		resMap, _ := a["resourceUsage"].(map[string]any)
		flavMap, _ := a["flavors"].(map[string]any)
		for resName, qtyRaw := range resMap {
			if !extraSet[resName] && !instancetype.IsGPUResourceName(corev1.ResourceName(resName)) {
				continue
			}
			qty, err := resource.ParseQuantity(asString(qtyRaw))
			if err != nil || qty.Value() <= 0 {
				continue
			}
			flavorName, _ := flavMap[resName].(string)
			fam, _ := capacity.FlavorFamilyKey(flavorName)
			if fam == "" {
				fam = "unknown"
			}
			out[metrics.GPUUsageKey{Family: fam, QueueClass: queueClass}] += int32(qty.Value())
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func queueClassForLocalQueue(queueName string) string {
	switch strings.TrimSpace(queueName) {
	case naming.ReservedQueueName:
		return naming.QueueClassReserved
	case naming.SpotQueueName:
		return naming.QueueClassSpot
	default:
		return naming.QueueClassOnDemand
	}
}

func asString(v any) string {
	switch s := v.(type) {
	case string:
		return s
	default:
		return ""
	}
}

// SetupWithManager registers the Kueue Workload lifecycle accounting watch.
func (r *WorkloadAccountingReconciler) SetupWithManager(mgr ctrl.Manager) error {
	wl := &unstructured.Unstructured{}
	wl.SetGroupVersionKind(kueue.WorkloadGVK)
	return ctrl.NewControllerManagedBy(mgr).
		Named("kueue-workload-accounting").
		For(wl).
		WithEventFilter(predicate.Funcs{
			CreateFunc: func(e event.CreateEvent) bool { return true },
			UpdateFunc: func(e event.UpdateEvent) bool {
				oldObj, okOld := e.ObjectOld.(*unstructured.Unstructured)
				newObj, okNew := e.ObjectNew.(*unstructured.Unstructured)
				if !okOld || !okNew {
					return true
				}
				oldAdm, _ := workloadConditionTime(oldObj, "Admitted")
				newAdm, _ := workloadConditionTime(newObj, "Admitted")
				oldFin, _ := workloadConditionTime(oldObj, "Finished")
				newFin, _ := workloadConditionTime(newObj, "Finished")
				oldEv, _ := workloadConditionTime(oldObj, "Evicted")
				newEv, _ := workloadConditionTime(newObj, "Evicted")
				return oldAdm != newAdm || oldFin != newFin || oldEv != newEv ||
					oldObj.GetDeletionTimestamp().IsZero() != newObj.GetDeletionTimestamp().IsZero()
			},
			DeleteFunc: func(e event.DeleteEvent) bool { return true },
		}).
		Complete(r)
}
