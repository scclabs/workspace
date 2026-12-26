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
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/capacity"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/metrics"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
)

const (
	dedupRetentionWindow = 24 * time.Hour
	maxDedupTotalEntries = 131072
)

type dedupQueueEntry struct {
	key       string
	expiresAt int64
}

// dedupRing is an O(1) TTL + bounded FIFO deduplication cache for Workload
// completion accounting (BUG-06). Unlike fixed hour-bucket wipeouts, bursts above
// capacity evict only the oldest single entry instead of discarding recent records.
type dedupRing struct {
	seen  map[string]int64
	queue []dedupQueueEntry
	head  int
}

func (d *dedupRing) prune(now time.Time) {
	if len(d.seen) == 0 {
		return
	}
	nowUnix := now.Unix()
	for d.head < len(d.queue) {
		e := d.queue[d.head]
		if e.expiresAt > nowUnix {
			break
		}
		if curExp, ok := d.seen[e.key]; ok && curExp == e.expiresAt {
			delete(d.seen, e.key)
		}
		d.queue[d.head] = dedupQueueEntry{}
		d.head++
	}
	d.compactQueue()
}

func (d *dedupRing) compactQueue() {
	if d.head == 0 {
		return
	}
	if d.head >= len(d.queue) {
		d.queue = d.queue[:0]
		d.head = 0
		return
	}
	if d.head >= 1024 && d.head*2 >= len(d.queue) {
		n := copy(d.queue, d.queue[d.head:])
		clear(d.queue[n:])
		d.queue = d.queue[:n]
		d.head = 0
	}
}

func (d *dedupRing) contains(key string, now time.Time) bool {
	d.prune(now)
	exp, ok := d.seen[key]
	return ok && exp > now.Unix()
}

func (d *dedupRing) add(key string, now time.Time) {
	d.prune(now)
	if d.seen == nil {
		d.seen = make(map[string]int64, 64)
	}
	exp := now.Add(dedupRetentionWindow).Unix()
	if curExp, exists := d.seen[key]; exists && curExp >= exp {
		return
	}
	for len(d.seen) >= maxDedupTotalEntries && d.head < len(d.queue) {
		oldest := d.queue[d.head]
		d.queue[d.head] = dedupQueueEntry{}
		d.head++
		if curExp, ok := d.seen[oldest.key]; ok && curExp == oldest.expiresAt {
			delete(d.seen, oldest.key)
		}
	}
	d.seen[key] = exp
	d.queue = append(d.queue, dedupQueueEntry{key: key, expiresAt: exp})
	d.compactQueue()
}

func (d *dedupRing) count() int {
	return len(d.seen)
}

type activeWorkloadSession struct {
	uid        string
	workspace  string
	namespace  string
	admittedAt time.Time
	usage      map[metrics.GPUUsageKey]int32
}

// WorkloadAccountingReconciler watches Kueue v1beta2 Workload lifecycle transitions
// (Admitted -> Finished / Evicted / Deleted) to compute exact GPU-seconds per
// workspace, hardware family, and queue class instead of reconcile-interval sampling.
type WorkloadAccountingReconciler struct {
	client.Client
	Config                  *platformloader.Loader
	MaxConcurrentReconciles int
	Now                     func() time.Time

	mu                sync.Mutex
	leaderAware       bool
	startedAt         time.Time
	active            map[string]activeWorkloadSession
	recorded          dedupRing
	deletedWorkspaces map[string]time.Time
}

// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=workloads,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=namespaces;configmaps,verbs=get;list;watch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces,verbs=get;list;watch

const deletedWorkspaceTombstoneTTL = 10 * time.Minute

func (r *WorkloadAccountingReconciler) markWorkspaceDeleted(wsName string) {
	if wsName == "" {
		return
	}
	now := r.now()
	r.mu.Lock()
	if r.deletedWorkspaces == nil {
		r.deletedWorkspaces = map[string]time.Time{}
	}
	r.deletedWorkspaces[wsName] = now
	for k, sess := range r.active {
		if sess.workspace == wsName {
			delete(r.active, k)
		}
	}
	for name, ts := range r.deletedWorkspaces {
		if now.Sub(ts) > deletedWorkspaceTombstoneTTL {
			delete(r.deletedWorkspaces, name)
		}
	}
	r.mu.Unlock()
	metrics.DeleteComputeGPUSeconds(wsName)
}

func (r *WorkloadAccountingReconciler) clearWorkspaceDeleted(wsName string) {
	if wsName == "" {
		return
	}
	r.mu.Lock()
	delete(r.deletedWorkspaces, wsName)
	r.mu.Unlock()
}

func (r *WorkloadAccountingReconciler) isWorkspaceDeletedLocked(wsName string, now time.Time) bool {
	ts, ok := r.deletedWorkspaces[wsName]
	if !ok {
		return false
	}
	if now.Sub(ts) > deletedWorkspaceTombstoneTTL {
		delete(r.deletedWorkspaces, wsName)
		return false
	}
	return true
}

func (r *WorkloadAccountingReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// Reconcile tracks a Kueue Workload's admitted GPU allocation and records exact
// GPU-seconds when the workload finishes, is evicted, or is deleted.
func (r *WorkloadAccountingReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	r.ensureLeaderStartedAt()
	key := req.String()
	wl := &unstructured.Unstructured{}
	wl.SetGroupVersionKind(kueue.WorkloadGVK)
	if err := r.Get(ctx, req.NamespacedName, wl); err != nil {
		if apierrors.IsNotFound(err) {
			r.finishSession(ctx, key, r.now())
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
		if r.isWorkspaceDeletedLocked(wsName, r.now()) {
			r.mu.Unlock()
			return ctrl.Result{}, nil
		}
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
			namespace:  wl.GetNamespace(),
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

func (r *WorkloadAccountingReconciler) finishSession(ctx context.Context, key string, endAt time.Time) {
	now := r.now()
	r.mu.Lock()
	sess, ok := r.active[key]
	if ok {
		delete(r.active, key)
	}
	if ok && r.isWorkspaceDeletedLocked(sess.workspace, now) {
		r.mu.Unlock()
		return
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
	if sess.namespace != "" && r.resolveWorkspaceName(ctx, sess.namespace) != sess.workspace {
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
		r.mu.Lock()
		startedAt := r.startedAt
		r.mu.Unlock()
		if !startedAt.IsZero() && !endAt.IsZero() && endAt.Before(startedAt) {
			// Skip already-completed historical Workloads replayed from informer list on
			// startup or HA leader failover so monotonic GPU-second counters never spike.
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
			namespace:  wl.GetNamespace(),
			admittedAt: effectiveAdmittedAt,
			usage:      usage,
		}
	}

	r.mu.Lock()
	deleted := r.isWorkspaceDeletedLocked(sess.workspace, now)
	r.mu.Unlock()
	if deleted {
		return
	}
	if sess.namespace != "" && r.resolveWorkspaceName(ctx, sess.namespace) != sess.workspace {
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
			if !extraSet[resName] &&
				!instancetype.IsGPUResourceName(corev1.ResourceName(resName)) &&
				!instancetype.IsMIGResourceName(corev1.ResourceName(resName)) {
				continue
			}
			qty, ok := parseUnstructuredGPUQty(qtyRaw)
			if !ok || qty.Value() <= 0 {
				continue
			}
			flavorName, _ := flavMap[resName].(string)
			fam, _ := capacity.FlavorFamilyKey(flavorName)
			if fam == "" {
				fam = "unknown"
			}
			val := min(qty.Value(), math.MaxInt32)
			key := metrics.GPUUsageKey{Family: fam, QueueClass: queueClass}
			sum := min(int64(out[key])+val, math.MaxInt32)
			out[key] = int32(sum)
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

func parseUnstructuredGPUQty(v any) (resource.Quantity, bool) {
	switch val := v.(type) {
	case string:
		s := strings.TrimSpace(val)
		if s == "" {
			return resource.Quantity{}, false
		}
		q, err := resource.ParseQuantity(s)
		return q, err == nil
	case int64:
		return *resource.NewQuantity(val, resource.DecimalSI), true
	case int:
		return *resource.NewQuantity(int64(val), resource.DecimalSI), true
	case int32:
		return *resource.NewQuantity(int64(val), resource.DecimalSI), true
	case float64:
		q, err := resource.ParseQuantity(strconv.FormatFloat(val, 'f', -1, 64))
		return q, err == nil
	case json.Number:
		if i, err := val.Int64(); err == nil {
			return *resource.NewQuantity(i, resource.DecimalSI), true
		}
		q, err := resource.ParseQuantity(val.String())
		return q, err == nil
	default:
		return resource.Quantity{}, false
	}
}

func workloadConditionTrue(wl *unstructured.Unstructured, condType string) bool {
	conds, found, err := unstructured.NestedSlice(wl.Object, "status", "conditions")
	if err != nil || !found {
		return false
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
		return status == "True"
	}
	return false
}

func (r *WorkloadAccountingReconciler) ensureLeaderStartedAt() {
	r.mu.Lock()
	if r.startedAt.IsZero() && r.leaderAware {
		r.startedAt = r.now()
	}
	r.mu.Unlock()
}

// SetupWithManager registers the Kueue Workload lifecycle accounting watch and
// Workspace deletion cleanup so per-workspace GPU-second series never leak (BUG-06).
func (r *WorkloadAccountingReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.mu.Lock()
	r.leaderAware = true
	r.mu.Unlock()
	// Record startedAt upon leader election (not SetupWithManager) so standby HA
	// replicas promoted hours later skip historical already-finished Workloads.
	if err := mgr.Add(manager.RunnableFunc(func(context.Context) error {
		r.ensureLeaderStartedAt()
		return nil
	})); err != nil {
		return err
	}
	wl := &unstructured.Unstructured{}
	wl.SetGroupVersionKind(kueue.WorkloadGVK)
	wsLifecycle := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		if o != nil && o.GetName() != "" {
			if !o.GetDeletionTimestamp().IsZero() {
				r.markWorkspaceDeleted(o.GetName())
			} else {
				var cur v1.Workspace
				if err := r.Get(context.Background(), client.ObjectKey{Name: o.GetName()}, &cur); apierrors.IsNotFound(err) {
					r.markWorkspaceDeleted(o.GetName())
				} else if err == nil {
					r.clearWorkspaceDeleted(o.GetName())
				}
			}
		}
		return nil
	})
	wsDeleteOrCreate := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			if e.Object != nil && e.Object.GetName() != "" {
				r.clearWorkspaceDeleted(e.Object.GetName())
			}
			return false
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectNew != nil && !e.ObjectNew.GetDeletionTimestamp().IsZero() {
				r.markWorkspaceDeleted(e.ObjectNew.GetName())
			}
			return false
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
		DeleteFunc: func(e event.DeleteEvent) bool {
			if e.Object != nil && e.Object.GetName() != "" {
				r.markWorkspaceDeleted(e.Object.GetName())
			}
			return false
		},
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("kueue-workload-accounting").
		For(wl, builder.WithPredicates(predicate.Funcs{
			CreateFunc: func(e event.CreateEvent) bool { return true },
			UpdateFunc: func(e event.UpdateEvent) bool {
				oldObj, okOld := e.ObjectOld.(*unstructured.Unstructured)
				newObj, okNew := e.ObjectNew.(*unstructured.Unstructured)
				if !okOld || !okNew {
					return true
				}
				oldDone := workloadConditionTrue(oldObj, "Finished") || workloadConditionTrue(oldObj, "Evicted")
				delChanged := !oldDone && (oldObj.GetDeletionTimestamp().IsZero() != newObj.GetDeletionTimestamp().IsZero())
				return workloadConditionTrue(oldObj, "Admitted") != workloadConditionTrue(newObj, "Admitted") ||
					workloadConditionTrue(oldObj, "Finished") != workloadConditionTrue(newObj, "Finished") ||
					workloadConditionTrue(oldObj, "Evicted") != workloadConditionTrue(newObj, "Evicted") ||
					delChanged
			},
			DeleteFunc: func(e event.DeleteEvent) bool { return true },
		})).
		Watches(&v1.Workspace{}, wsLifecycle, builder.WithPredicates(wsDeleteOrCreate)).
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Complete(r)
}
