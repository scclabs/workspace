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

	"github.com/scclabs/workspace/pkg/capacity"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

type activeWorkloadSession struct {
	workspace  string
	admittedAt time.Time
	usage      map[metrics.GPUUsageKey]int32
}

// WorkloadAccountingReconciler watches Kueue v1beta2 Workload lifecycle transitions
// (Admitted -> Finished / Evicted / Deleted) to compute exact GPU-seconds per
// workspace, hardware family, and queue class instead of reconcile-interval sampling.
type WorkloadAccountingReconciler struct {
	client.Client
	Config *platform.Loader
	Now    func() time.Time

	mu       sync.Mutex
	active   map[string]activeWorkloadSession
	recorded map[string]time.Time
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
	wl.SetGroupVersionKind(kf.WorkloadGVK)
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
		if admittedAt.IsZero() {
			admittedAt = r.now()
		}
		r.mu.Lock()
		if r.active == nil {
			r.active = map[string]activeWorkloadSession{}
		}
		r.active[key] = activeWorkloadSession{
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
	r.mu.Lock()
	sess, ok := r.active[key]
	if ok {
		delete(r.active, key)
	}
	r.mu.Unlock()
	if !ok || len(sess.usage) == 0 {
		return
	}
	if elapsed := endAt.Sub(sess.admittedAt); elapsed > 0 {
		metrics.AddComputeGPUSeconds(sess.workspace, sess.usage, elapsed.Seconds())
	}
}

func (r *WorkloadAccountingReconciler) recordWorkloadCompletion(
	ctx context.Context,
	key string,
	wl *unstructured.Unstructured,
	admittedAt, endAt time.Time,
) {
	uid := string(wl.GetUID())
	dedupKey := uid + "|" + admittedAt.UTC().Format(time.RFC3339Nano)

	r.mu.Lock()
	sess, hadActive := r.active[key]
	if hadActive {
		delete(r.active, key)
	}
	if r.recorded == nil {
		r.recorded = map[string]time.Time{}
	}
	if uid != "" {
		if _, dup := r.recorded[dedupKey]; dup {
			r.mu.Unlock()
			return
		}
	}
	r.mu.Unlock()

	if !hadActive {
		if admittedAt.IsZero() {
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
			workspace:  wsName,
			admittedAt: admittedAt,
			usage:      usage,
		}
	}

	if elapsed := endAt.Sub(sess.admittedAt); elapsed > 0 {
		metrics.AddComputeGPUSeconds(sess.workspace, sess.usage, elapsed.Seconds())
		if uid != "" {
			r.mu.Lock()
			// Bound dedup map memory to avoid unbounded growth on long-lived clusters.
			if len(r.recorded) > 10000 {
				cutoff := r.now().Add(-24 * time.Hour)
				for k, ts := range r.recorded {
					if ts.Before(cutoff) {
						delete(r.recorded, k)
					}
				}
			}
			r.recorded[dedupKey] = endAt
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
	wl.SetGroupVersionKind(kf.WorkloadGVK)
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
