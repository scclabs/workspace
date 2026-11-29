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
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
	"github.com/scclabs/workspace/pkg/resourcepool"
)

const (
	queueClassOnDemand     = "OnDemand"
	queueClassSpot         = "Spot"
	queueStateOpen         = "Open"
	queueStateClosed       = "Closed"
	queueStateSuspend      = "Suspended"
	policyNever            = "Never"
	policyLowerPrio        = "LowerPriority"
	policyAny              = "Any"
	keyStopPolicy          = "stopPolicy"
	stopPolicyHold         = "Hold"
	keyCohort              = "cohort"
	keyNodeLabels          = "nodeLabels"
	reasonPoolAccessDenied = "PoolAccessDenied"
	keyPreemption          = "preemption"
	keyReclaimWithinCohort = "reclaimWithinCohort"
	keyWithinClusterQueue  = "withinClusterQueue"
)

type poolAccessError struct {
	reason string
	msg    string
}

func (e *poolAccessError) Error() string { return e.msg }

// queueReconcileResult captures provisioned queues and GPU allocations.
type queueReconcileResult struct {
	defaultCQ       string
	defaultLQ       string
	queues          []v1.QueueStatus
	allocatedGPUs   map[string]int32
	gpuQuotasByPool map[string]map[string]int64
}

func (r *WorkspaceReconciler) listPools(ctx context.Context) (map[string]*v1.ResourcePool, []string, error) {
	list := &v1.ResourcePoolList{}
	if err := r.List(ctx, list); err != nil {
		if meta.IsNoMatchError(err) {
			return map[string]*v1.ResourcePool{}, nil, nil
		}
		return nil, nil, err
	}
	byName := make(map[string]*v1.ResourcePool, len(list.Items))
	names := make([]string, 0, len(list.Items))
	for i := range list.Items {
		rp := list.Items[i].DeepCopy()
		byName[rp.Name] = rp
		names = append(names, rp.Name)
	}
	slices.Sort(names)
	return byName, names, nil
}

// validateWorkspacePools verifies allowed/requested pools exist and permit this Workspace.
func validateWorkspacePools(ws *v1.Workspace, pools map[string]*v1.ResourcePool) error {
	for _, poolName := range ws.Spec.ResourcePools {
		rp, ok := pools[poolName]
		if !ok {
			return &poolAccessError{
				reason: "PoolNotFound",
				msg:    fmt.Sprintf("resource pool %s does not exist", poolName),
			}
		}
		if !resourcepool.WorkspaceAllowed(rp, ws.Name) {
			return &poolAccessError{
				reason: reasonPoolAccessDenied,
				msg:    fmt.Sprintf("workspace %s is not allowed to use restricted resource pool %s", ws.Name, poolName),
			}
		}
	}
	for _, pq := range ws.Spec.PoolQuotas {
		rp, ok := pools[pq.Pool]
		if !ok {
			return &poolAccessError{
				reason: "PoolNotFound",
				msg:    fmt.Sprintf("resource pool %s does not exist", pq.Pool),
			}
		}
		if !resourcepool.WorkspaceAllowed(rp, ws.Name) {
			return &poolAccessError{
				reason: reasonPoolAccessDenied,
				msg:    fmt.Sprintf("workspace %s is not allowed to use restricted resource pool %s", ws.Name, pq.Pool),
			}
		}
		if len(ws.Spec.ResourcePools) > 0 && !slices.Contains(ws.Spec.ResourcePools, pq.Pool) {
			return &poolAccessError{
				reason: reasonPoolAccessDenied,
				msg:    fmt.Sprintf("resource pool %s is not listed in spec.resourcePools", pq.Pool),
			}
		}
	}
	return nil
}

func classMap(classes []instancetype.Class) map[string]instancetype.Class {
	m := make(map[string]instancetype.Class, len(classes))
	for _, c := range classes {
		m[c.Name] = c
	}
	return m
}

func workloadNames(ws []v1.WorkloadKind) string {
	parts := make([]string, 0, len(ws))
	for _, w := range ws {
		parts = append(parts, string(w))
	}
	return strings.Join(parts, ",")
}

func setCohortField(spec map[string]any, gvk schema.GroupVersionKind, cohort string) {
	if cohort == "" {
		return
	}
	if gvk.Version == "v1beta1" {
		spec[keyCohort] = cohort
		return
	}
	spec[keyCohortName] = cohort
}

func poolFlavorEntry(name string, milliCPU, memory, gpus int64, borrow, lend *int32) map[string]any {
	gpuRes := map[string]any{
		naming.KeyName:  string(instancetype.ResourceGPU),
		keyNominalQuota: fmt.Sprint(gpus),
	}
	if borrow != nil {
		gpuRes[keyBorrowingLimit] = fmt.Sprint(*borrow)
	}
	if lend != nil {
		gpuRes[keyLendingLimit] = fmt.Sprint(*lend)
	}
	return map[string]any{
		naming.KeyName: name,
		keyResources: []any{
			map[string]any{naming.KeyName: keyCPU, keyNominalQuota: resource.NewMilliQuantity(milliCPU, resource.DecimalSI).String()},
			map[string]any{naming.KeyName: keyMemory, keyNominalQuota: resource.NewQuantity(memory, resource.BinarySI).String()},
			gpuRes,
		},
	}
}

func spotFlavorEntry(name string, milliCPU, memory, borrowGPUs int64) map[string]any {
	return map[string]any{
		naming.KeyName: name,
		keyResources: []any{
			map[string]any{
				naming.KeyName:    keyCPU,
				keyNominalQuota:   "0",
				keyBorrowingLimit: resource.NewMilliQuantity(milliCPU, resource.DecimalSI).String(),
			},
			map[string]any{
				naming.KeyName:    keyMemory,
				keyNominalQuota:   "0",
				keyBorrowingLimit: resource.NewQuantity(memory, resource.BinarySI).String(),
			},
			map[string]any{
				naming.KeyName:    string(instancetype.ResourceGPU),
				keyNominalQuota:   "0",
				keyBorrowingLimit: fmt.Sprint(borrowGPUs),
			},
		},
	}
}

func buildLocalQueue(
	gvk schema.GroupVersionKind, ws *v1.Workspace, ns, name, cqName, pool string,
	mode v1.ResourcePoolMode, annotations map[string]string,
) *unstructured.Unstructured {
	labels := toAny(workspaceLabels(ws))
	if pool != "" {
		labels[naming.LabelPool] = pool
	}
	if mode != "" {
		labels[naming.LabelPoolMode] = resourcepool.ModeLabelValue(mode)
	}
	metaObj := map[string]any{
		naming.KeyName:      name,
		naming.KeyNamespace: ns,
		naming.KeyLabels:    labels,
	}
	if len(annotations) > 0 {
		metaObj["annotations"] = toAny(annotations)
	}
	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: metaObj,
		naming.KeySpec:     map[string]any{"clusterQueue": cqName},
	}}
	u.SetGroupVersionKind(gvk)
	return u
}

func applyStopPolicy(spec map[string]any, suspend bool) {
	if suspend {
		spec[keyStopPolicy] = stopPolicyHold
	}
}

func buildExclusivePoolClusterQueue(
	gvk schema.GroupVersionKind, ws *v1.Workspace, cfg *platform.Config, ns string,
	pq v1.PoolQuota, rp *v1.ResourcePool, classes []instancetype.Class, includeCPUHeadroom bool,
) (*unstructured.Unstructured, map[string]int64) {
	cqName := naming.PoolClusterQueue(ns, pq.Pool)
	byClass := classMap(classes)
	gpuCounts := map[string]int64{}
	var flavors []any

	type entry struct {
		class string
		count int64
	}
	var entries []entry
	if len(pq.GPUs) > 0 {
		for _, g := range pq.GPUs {
			entries = append(entries, entry{class: g.Class, count: int64(g.Count)})
		}
	} else if rp != nil {
		for _, g := range rp.Status.GPUs {
			entries = append(entries, entry{class: g.Class, count: int64(cfg.DefaultQuota.GPUCount(g.Class))})
		}
	}
	for _, e := range entries {
		gpuCounts[e.class] = e.count
		c := byClass[e.class]
		flavors = append(flavors, poolFlavorEntry(
			naming.PoolResourceFlavor(pq.Pool, e.class),
			e.count*c.MilliCPU, e.count*c.Memory, e.count,
			pq.BorrowingLimit, pq.LendingLimit,
		))
	}
	if includeCPUHeadroom || len(flavors) == 0 {
		headroom := cfg.DefaultQuota.Headroom
		flavors = append(flavors, flavor(naming.ResourceFlavor(cpuFlavor), headroom.CPU.MilliValue(), headroom.Memory.Value(), 0))
	}

	cohort := naming.PoolCohort(pq.Pool)
	if rp != nil && rp.Spec.SpotPolicy != nil && rp.Spec.SpotPolicy.LendIdleToSpot {
		cohort = naming.SpotCohort
	}

	labels := toAny(workspaceLabels(ws))
	labels[naming.LabelPool] = pq.Pool
	labels[naming.LabelPoolMode] = naming.PoolModeExclusive

	spec := map[string]any{
		keyNamespaceSelector: map[string]any{keyMatchLabels: map[string]any{corev1.LabelMetadataName: ns}},
		keyQueueingStrategy:  queueingBestEffort,
		keyPreemption: map[string]any{
			keyReclaimWithinCohort: policyAny,
			keyWithinClusterQueue:  policyLowerPrio,
		},
		keyResourceGroups: []any{map[string]any{
			keyCoveredResources: []any{keyCPU, keyMemory, string(instancetype.ResourceGPU)},
			keyFlavors:          flavors,
		}},
	}
	setCohortField(spec, gvk, cohort)
	applyStopPolicy(spec, ws.Spec.Suspend)

	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: map[string]any{
			naming.KeyName:     cqName,
			naming.KeyLabels:   labels,
			keyOwnerReferences: []any{ownerRef(ws)},
		},
		naming.KeySpec: spec,
	}}
	u.SetGroupVersionKind(gvk)
	return u, gpuCounts
}

func buildSharedPoolClusterQueue(
	gvk schema.GroupVersionKind, ws *v1.Workspace, ns string, pq v1.PoolQuota,
) *unstructured.Unstructured {
	cqName := naming.PoolClusterQueue(ns, pq.Pool)
	maxSandboxes := int32(4)
	if pq.MaxSandboxes != nil {
		maxSandboxes = *pq.MaxSandboxes
	}
	labels := toAny(workspaceLabels(ws))
	labels[naming.LabelPool] = pq.Pool
	labels[naming.LabelPoolMode] = naming.PoolModeShared

	spec := map[string]any{
		keyNamespaceSelector: map[string]any{keyMatchLabels: map[string]any{corev1.LabelMetadataName: ns}},
		keyQueueingStrategy:  queueingBestEffort,
		keyResourceGroups: []any{map[string]any{
			keyCoveredResources: []any{naming.ResourceSharedSlot},
			keyFlavors: []any{map[string]any{
				naming.KeyName: naming.PoolSharedFlavor(pq.Pool),
				keyResources: []any{map[string]any{
					naming.KeyName:  naming.ResourceSharedSlot,
					keyNominalQuota: strconv.Itoa(int(maxSandboxes)),
				}},
			}},
		}},
	}
	setCohortField(spec, gvk, naming.PoolCohort(pq.Pool))
	applyStopPolicy(spec, ws.Spec.Suspend)

	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: map[string]any{
			naming.KeyName:     cqName,
			naming.KeyLabels:   labels,
			keyOwnerReferences: []any{ownerRef(ws)},
		},
		naming.KeySpec: spec,
	}}
	u.SetGroupVersionKind(gvk)
	return u
}

func buildSpotClusterQueue(
	gvk schema.GroupVersionKind, ws *v1.Workspace, cfg *platform.Config, ns string,
	lendingPools []*v1.ResourcePool, classes []instancetype.Class,
) (*unstructured.Unstructured, map[string]int64) {
	byClass := classMap(classes)
	spotLimits := map[string]int64{}
	if ws.Spec.Spot != nil {
		for _, g := range ws.Spec.Spot.GPUs {
			spotLimits[g.Class] = int64(g.Count)
		}
	}

	var flavors []any
	recorded := map[string]int64{}
	for _, rp := range lendingPools {
		poolClasses := make([]string, 0, len(rp.Status.GPUs))
		for _, g := range rp.Status.GPUs {
			poolClasses = append(poolClasses, g.Class)
		}
		if len(poolClasses) == 0 {
			for cls := range spotLimits {
				poolClasses = append(poolClasses, cls)
			}
			slices.Sort(poolClasses)
		}
		for _, cls := range poolClasses {
			limit, ok := spotLimits[cls]
			if !ok {
				if len(spotLimits) > 0 {
					continue
				}
				limit = int64(cfg.DefaultQuota.GPUCount(cls))
			}
			if limit <= 0 {
				continue
			}
			c := byClass[cls]
			flavors = append(flavors, spotFlavorEntry(
				naming.PoolResourceFlavor(rp.Name, cls),
				limit*c.MilliCPU, limit*c.Memory, limit,
			))
			recorded[cls] = max(recorded[cls], limit)
		}
	}
	if len(flavors) == 0 {
		for _, c := range classes {
			limit := spotLimits[c.Name]
			if limit <= 0 && len(spotLimits) == 0 {
				limit = int64(cfg.DefaultQuota.GPUCount(c.Name))
			}
			if limit <= 0 {
				continue
			}
			flavors = append(flavors, spotFlavorEntry(
				naming.ResourceFlavor(c.Name),
				limit*c.MilliCPU, limit*c.Memory, limit,
			))
			recorded[c.Name] = limit
		}
	}
	if len(flavors) == 0 {
		headroom := cfg.DefaultQuota.Headroom
		flavors = append(flavors, spotFlavorEntry(
			naming.ResourceFlavor(cpuFlavor), headroom.CPU.MilliValue(), headroom.Memory.Value(), 0,
		))
	}

	labels := toAny(workspaceLabels(ws))
	labels[naming.LabelPoolMode] = "spot"

	spec := map[string]any{
		keyNamespaceSelector: map[string]any{keyMatchLabels: map[string]any{corev1.LabelMetadataName: ns}},
		keyQueueingStrategy:  queueingBestEffort,
		keyPreemption: map[string]any{
			keyReclaimWithinCohort: policyNever,
			keyWithinClusterQueue:  policyNever,
		},
		keyResourceGroups: []any{map[string]any{
			keyCoveredResources: []any{keyCPU, keyMemory, string(instancetype.ResourceGPU)},
			keyFlavors:          flavors,
		}},
	}
	setCohortField(spec, gvk, naming.SpotCohort)
	applyStopPolicy(spec, ws.Spec.Suspend)

	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: map[string]any{
			naming.KeyName:     naming.SpotClusterQueue(ns),
			naming.KeyLabels:   labels,
			keyOwnerReferences: []any{ownerRef(ws)},
		},
		naming.KeySpec: spec,
	}}
	u.SetGroupVersionKind(gvk)
	return u, recorded
}

func poolAnnotations(rp *v1.ResourcePool) map[string]string {
	ann := map[string]string{
		naming.AnnotationAllowedWorkloads: workloadNames(resourcepool.EffectiveAllowedWorkloads(rp)),
	}
	if rp != nil && rp.Spec.Rules != nil && rp.Spec.Rules.IdleShutdown != nil && rp.Spec.Rules.IdleShutdown.Enabled {
		ann[naming.AnnotationIdleShutdownEnabled] = valueTrue
	}
	return ann
}

func spotQueueAnnotations(ws *v1.Workspace, cfg *platform.Config) map[string]string {
	maxWait := cfg.Spot.DefaultMaxQueueDuration
	if ws.Spec.Spot != nil && ws.Spec.Spot.MaxQueueDuration != nil {
		maxWait = ws.Spec.Spot.MaxQueueDuration.Duration.String()
	}
	maxRequeue := cfg.Spot.MaxRequeueCount()
	if ws.Spec.Spot != nil && ws.Spec.Spot.MaxRequeueCount != nil {
		maxRequeue = *ws.Spec.Spot.MaxRequeueCount
	}
	return map[string]string{
		naming.AnnotationSpotMaxQueueDuration: maxWait,
		naming.AnnotationSpotMaxRequeueCount:  strconv.Itoa(int(maxRequeue)),
		naming.AnnotationAllowedWorkloads:     workloadNames([]v1.WorkloadKind{v1.WorkloadSandbox, v1.WorkloadTrainJob, v1.WorkloadInference}),
	}
}

func (r *WorkspaceReconciler) readLiveQueueCounters(
	ctx context.Context, cqGVK schema.GroupVersionKind, cqName string, suspend bool,
) (state string, running, pending, admittedGPU int32, byFlavor map[string]int32) {
	state = queueStateOpen
	if suspend {
		state = queueStateSuspend
	}
	var liveCQ unstructured.Unstructured
	liveCQ.SetGroupVersionKind(cqGVK)
	if err := r.Get(ctx, client.ObjectKey{Name: cqName}, &liveCQ); err != nil {
		return state, 0, 0, 0, nil
	}
	if sp, ok, _ := unstructured.NestedString(liveCQ.Object, naming.KeySpec, keyStopPolicy); ok &&
		(sp == stopPolicyHold || sp == "HoldAndDrain") {
		state = queueStateSuspend
	}
	if v, ok, _ := unstructured.NestedInt64(liveCQ.Object, naming.KeyStatus, "admittedWorkloads"); ok && v > 0 {
		running = int32(v)
	}
	if v, ok, _ := unstructured.NestedInt64(liveCQ.Object, naming.KeyStatus, "pendingWorkloads"); ok && v > 0 {
		pending = int32(v)
	}
	if pending > 0 && state == queueStateOpen {
		state = queueStateClosed
	}
	byFlavor = extractFlavorGPUUsage(&liveCQ)
	for _, count := range byFlavor {
		admittedGPU += count
	}
	return state, running, pending, admittedGPU, byFlavor
}

func extractFlavorGPUUsage(cq *unstructured.Unstructured) map[string]int32 {
	for _, field := range []string{"flavorsUsage", "flavorsReservation"} {
		flavors, found, _ := unstructured.NestedSlice(cq.Object, naming.KeyStatus, field)
		if !found || len(flavors) == 0 {
			continue
		}
		out := map[string]int32{}
		for _, rawF := range flavors {
			fm, ok := rawF.(map[string]any)
			if !ok {
				continue
			}
			fName, _ := fm[naming.KeyName].(string)
			resList, _, _ := unstructured.NestedSlice(fm, keyResources)
			var fSum int32
			for _, rawR := range resList {
				rm, ok := rawR.(map[string]any)
				if !ok || rm[naming.KeyName] != string(instancetype.ResourceGPU) {
					continue
				}
				q, err := resource.ParseQuantity(fmt.Sprint(rm["total"]))
				if err == nil {
					fSum += int32(q.Value())
				}
			}
			if fSum > 0 && fName != "" {
				out[fName] += fSum
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return nil
}

func useComputeQueues(ws *v1.Workspace) bool {
	return len(ws.Spec.ComputeQuotas) > 0 || ws.Spec.SpotQuota != nil || len(ws.Spec.SubQueues) > 0
}

func (r *WorkspaceReconciler) reconcileQueues(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string,
	classes []instancetype.Class, pools map[string]*v1.ResourcePool, poolNames []string,
) (queueReconcileResult, error) {
	res := queueReconcileResult{
		gpuQuotasByPool: map[string]map[string]int64{},
		allocatedGPUs:   map[string]int32{},
	}
	if err := validateWorkspacePools(ws, pools); err != nil {
		return res, err
	}

	if useComputeQueues(ws) {
		byFam := map[string]int64{}
		for _, cq := range ws.Spec.ComputeQuotas {
			fam := naming.HardwareFamilyKey(cq.GPUModel, cq.RDMA)
			byFam[fam] = int64(cq.GuaranteedGPUs)
		}
		res.gpuQuotasByPool[naming.OndemandQueueName] = byFam
	} else if len(ws.Spec.PoolQuotas) == 0 {
		byClass := map[string]int64{}
		for _, c := range classes {
			byClass[c.Name] = gpuQuota(ws, cfg, c.Name)
		}
		res.gpuQuotasByPool[naming.DefaultPoolName] = byClass
	} else {
		for _, pq := range ws.Spec.PoolQuotas {
			byClass := map[string]int64{}
			for _, g := range pq.GPUs {
				byClass[g.Class] = int64(g.Count)
			}
			res.gpuQuotasByPool[pq.Pool] = byClass
		}
	}

	kv, ok := r.resolveKueue()
	if !ok {
		return res, nil
	}
	if err := apply(ctx, r.Client, cpuResourceFlavor(kv.ResourceFlavor)); err != nil {
		return res, fmt.Errorf("apply CPU ResourceFlavor: %w", err)
	}

	wantLQs := map[string]bool{}
	wantCQs := map[string]bool{}

	if useComputeQueues(ws) {
		if err := r.applyComputeQueues(ctx, kv, ws, cfg, ns, pools, poolNames, &res, wantLQs, wantCQs); err != nil {
			return res, err
		}
	} else {
		if err := r.applyLegacyOrPoolQueues(ctx, kv, ws, cfg, ns, classes, pools, poolNames, &res, wantLQs, wantCQs); err != nil {
			return res, err
		}
	}

	if err := r.pruneStaleQueues(ctx, kv, ws, ns, wantLQs, wantCQs); err != nil {
		return res, err
	}
	slices.SortFunc(res.queues, func(a, b v1.QueueStatus) int { return cmp.Compare(a.Name, b.Name) })
	return res, nil
}

func (r *WorkspaceReconciler) applyLegacyOrPoolQueues(
	ctx context.Context, kv kf.KueueVersions, ws *v1.Workspace, cfg *platform.Config, ns string,
	classes []instancetype.Class, pools map[string]*v1.ResourcePool, poolNames []string,
	res *queueReconcileResult, wantLQs, wantCQs map[string]bool,
) error {
	if len(ws.Spec.PoolQuotas) == 0 {
		cqName := naming.ClusterQueue(ns)
		defPool := pools[naming.DefaultPoolName]
		if err := apply(ctx, r.Client, clusterQueue(kv.ClusterQueue, ws, cfg, ns, classes)); err != nil {
			return fmt.Errorf("apply ClusterQueue: %w", err)
		}
		lq := buildLocalQueue(
			kv.LocalQueue, ws, ns, naming.LocalQueueName, cqName,
			naming.DefaultPoolName, v1.PoolModeExclusive, poolAnnotations(defPool),
		)
		if err := apply(ctx, r.Client, lq); err != nil {
			return fmt.Errorf("apply LocalQueue: %w", err)
		}
		wantCQs[cqName] = true
		wantLQs[naming.LocalQueueName] = true
		res.defaultCQ = cqName
		res.defaultLQ = naming.LocalQueueName
		state, running, pending, admittedGPU, byFlavor := r.readLiveQueueCounters(
			ctx, kv.ClusterQueue, cqName, ws.Spec.Suspend,
		)
		recordAllocated(res.allocatedGPUs, byFlavor)
		res.queues = append(res.queues, v1.QueueStatus{
			Name:             naming.LocalQueueName,
			Pool:             naming.DefaultPoolName,
			Mode:             v1.PoolModeExclusive,
			QueueClass:       queueClassOnDemand,
			ClusterQueue:     cqName,
			State:            state,
			RunningJobs:      running,
			PendingJobs:      pending,
			AdmittedGPU:      admittedGPU,
			AllowedWorkloads: resourcepool.EffectiveAllowedWorkloads(defPool),
		})
	} else if err := r.applyPoolQueues(ctx, kv, ws, cfg, ns, classes, pools, res, wantLQs, wantCQs); err != nil {
		return err
	}

	if ws.Spec.Spot != nil && ws.Spec.Spot.Enabled {
		var lending []*v1.ResourcePool
		for _, name := range poolNames {
			rp := pools[name]
			if resourcepool.EffectiveMode(rp) == v1.PoolModeExclusive &&
				rp.Spec.SpotPolicy != nil && rp.Spec.SpotPolicy.LendIdleToSpot &&
				resourcepool.WorkspaceAllowed(rp, ws.Name) {
				lending = append(lending, rp)
			}
		}
		spotCQ, spotCounts := buildSpotClusterQueue(kv.ClusterQueue, ws, cfg, ns, lending, classes)
		spotCQName := naming.SpotClusterQueue(ns)
		if err := apply(ctx, r.Client, spotCQ); err != nil {
			return fmt.Errorf("apply spot ClusterQueue: %w", err)
		}
		spotLQ := buildLocalQueue(
			kv.LocalQueue, ws, ns, naming.SpotQueueName, spotCQName,
			"", v1.PoolModeExclusive, spotQueueAnnotations(ws, cfg),
		)
		if err := apply(ctx, r.Client, spotLQ); err != nil {
			return fmt.Errorf("apply spot LocalQueue: %w", err)
		}
		wantCQs[spotCQName] = true
		wantLQs[naming.SpotQueueName] = true
		res.gpuQuotasByPool[naming.SpotQueueName] = spotCounts
		state, running, pending, admittedGPU, _ := r.readLiveQueueCounters(
			ctx, kv.ClusterQueue, spotCQName, ws.Spec.Suspend,
		)
		res.queues = append(res.queues, v1.QueueStatus{
			Name:             naming.SpotQueueName,
			QueueClass:       queueClassSpot,
			ClusterQueue:     spotCQName,
			State:            state,
			RunningJobs:      running,
			PendingJobs:      pending,
			AdmittedGPU:      admittedGPU,
			Spot:             true,
			AllowedWorkloads: []v1.WorkloadKind{v1.WorkloadSandbox, v1.WorkloadTrainJob, v1.WorkloadInference},
		})
	}
	return nil
}

func (r *WorkspaceReconciler) applyPoolQueues(
	ctx context.Context, kv kf.KueueVersions, ws *v1.Workspace, cfg *platform.Config, ns string,
	classes []instancetype.Class, pools map[string]*v1.ResourcePool,
	res *queueReconcileResult, wantLQs, wantCQs map[string]bool,
) error {
	hasDefaultPool := false
	for _, pq := range ws.Spec.PoolQuotas {
		if pq.Pool == naming.DefaultPoolName {
			hasDefaultPool = true
			break
		}
	}
	for i, pq := range ws.Spec.PoolQuotas {
		rp := pools[pq.Pool]
		mode := resourcepool.EffectiveMode(rp)
		cqName := naming.PoolClusterQueue(ns, pq.Pool)
		lqName := pq.Pool

		if mode == v1.PoolModeShared {
			cq := buildSharedPoolClusterQueue(kv.ClusterQueue, ws, ns, pq)
			if err := apply(ctx, r.Client, cq); err != nil {
				return fmt.Errorf("apply shared ClusterQueue %s: %w", cqName, err)
			}
		} else {
			includeCPU := pq.Pool == naming.DefaultPoolName || (!hasDefaultPool && i == 0)
			cq, counts := buildExclusivePoolClusterQueue(kv.ClusterQueue, ws, cfg, ns, pq, rp, classes, includeCPU)
			if err := apply(ctx, r.Client, cq); err != nil {
				return fmt.Errorf("apply ClusterQueue %s: %w", cqName, err)
			}
			res.gpuQuotasByPool[pq.Pool] = counts
		}

		lq := buildLocalQueue(kv.LocalQueue, ws, ns, lqName, cqName, pq.Pool, mode, poolAnnotations(rp))
		if err := apply(ctx, r.Client, lq); err != nil {
			return fmt.Errorf("apply LocalQueue %s: %w", lqName, err)
		}
		wantCQs[cqName] = true
		wantLQs[lqName] = true
		state, running, pending, admittedGPU, byFlavor := r.readLiveQueueCounters(
			ctx, kv.ClusterQueue, cqName, ws.Spec.Suspend,
		)
		recordAllocated(res.allocatedGPUs, byFlavor)
		res.queues = append(res.queues, v1.QueueStatus{
			Name:             lqName,
			Pool:             pq.Pool,
			Mode:             mode,
			QueueClass:       queueClassOnDemand,
			ClusterQueue:     cqName,
			State:            state,
			RunningJobs:      running,
			PendingJobs:      pending,
			AdmittedGPU:      admittedGPU,
			AllowedWorkloads: resourcepool.EffectiveAllowedWorkloads(rp),
		})
		if res.defaultCQ == "" || pq.Pool == naming.DefaultPoolName {
			res.defaultCQ = cqName
			res.defaultLQ = lqName
		}
	}
	return nil
}

type computeFamily struct {
	slug     string
	rdma     bool
	odFlavor string
}

func collectComputeFamilies(ws *v1.Workspace, pools map[string]*v1.ResourcePool, poolNames []string) []computeFamily {
	seen := map[string]computeFamily{}
	add := func(model string, rdma bool) {
		slug := naming.HardwareFamilyKey(model, false)
		famKey := naming.HardwareFamilyKey(model, rdma)
		seen[famKey] = computeFamily{
			slug:     slug,
			rdma:     rdma,
			odFlavor: naming.FlavorName(model, rdma, naming.ProvisioningOnDemand),
		}
	}
	for _, cq := range ws.Spec.ComputeQuotas {
		add(cq.GPUModel, cq.RDMA)
	}
	for _, pName := range poolNames {
		rp := pools[pName]
		if rp != nil && rp.Spec.GPUModel != "" {
			add(rp.Spec.GPUModel, rp.Spec.RDMAEnabled)
		}
	}
	if len(seen) == 0 {
		add("cpu", false)
	}
	out := make([]computeFamily, 0, len(seen))
	for _, cf := range seen {
		out = append(out, cf)
	}
	slices.SortFunc(out, func(a, b computeFamily) int { return cmp.Compare(a.odFlavor, b.odFlavor) })
	return out
}

func computeFlavorObj(flavorName string, nominal int64, borrow, lend *int32, headroomCPU, headroomMem resource.Quantity) map[string]any {
	gpuRes := map[string]any{
		naming.KeyName:  string(instancetype.ResourceGPU),
		keyNominalQuota: fmt.Sprint(nominal),
	}
	if borrow != nil {
		gpuRes[keyBorrowingLimit] = fmt.Sprint(*borrow)
	}
	if lend != nil {
		gpuRes[keyLendingLimit] = fmt.Sprint(*lend)
	}
	return map[string]any{
		naming.KeyName: flavorName,
		keyResources: []any{
			gpuRes,
			map[string]any{naming.KeyName: keyCPU, keyNominalQuota: headroomCPU.String()},
			map[string]any{naming.KeyName: keyMemory, keyNominalQuota: headroomMem.String()},
		},
	}
}

func (r *WorkspaceReconciler) applyComputeQueues(
	ctx context.Context, kv kf.KueueVersions, ws *v1.Workspace, cfg *platform.Config, ns string,
	pools map[string]*v1.ResourcePool, poolNames []string,
	res *queueReconcileResult, wantLQs, wantCQs map[string]bool,
) error {
	fams := collectComputeFamilies(ws, pools, poolNames)
	quotaByFlavor := map[string]v1.WorkspaceComputeQuota{}
	for _, cq := range ws.Spec.ComputeQuotas {
		fName := naming.FlavorName(cq.GPUModel, cq.RDMA, naming.ProvisioningOnDemand)
		quotaByFlavor[fName] = cq
	}
	for _, fam := range fams {
		if err := apply(ctx, r.Client, computeResourceFlavor(kv.ResourceFlavor, fam.odFlavor, fam.slug, fam.rdma, naming.ProvisioningOnDemand)); err != nil {
			return fmt.Errorf("apply ResourceFlavor %s: %w", fam.odFlavor, err)
		}
	}
	if kv.HasCohort {
		cohortObj := buildComputeCohort(kv.Cohort, fams, cfg)
		if err := apply(ctx, r.Client, cohortObj); err != nil {
			return fmt.Errorf("apply Cohort %s: %w", naming.ComputeCohort, err)
		}
	}

	// Build OnDemand queue.
	odFlavors := make([]any, 0, len(fams))
	for _, fam := range fams {
		var nom int64
		var borrow, lend *int32
		if cq, ok := quotaByFlavor[fam.odFlavor]; ok {
			nom = int64(cq.GuaranteedGPUs)
			borrow = cq.BorrowLimitGPUs
			lend = cq.LendingLimitGPUs
		}
		odFlavors = append(odFlavors, computeFlavorObj(fam.odFlavor, nom, borrow, lend, cfg.DefaultQuota.Headroom.CPU, cfg.DefaultQuota.Headroom.Memory))
	}
	if err := r.applyComputeQueuePair(
		ctx, kv, ws, ns, naming.OndemandQueueName, queueClassOnDemand,
		odFlavors, res, wantLQs, wantCQs, true, nil,
	); err != nil {
		return err
	}

	// Build Spot queue unless explicitly disabled.
	spotEnabled := ws.Spec.SpotQuota == nil || ws.Spec.SpotQuota.Enabled == nil || *ws.Spec.SpotQuota.Enabled
	if spotEnabled {
		var borrowMap map[string]int32
		if ws.Spec.SpotQuota != nil {
			borrowMap = ws.Spec.SpotQuota.BorrowLimitByFlavor
		}
		spotFlavors := buildSpotComputeFlavors(fams, borrowMap, cfg)
		if err := r.applyComputeQueuePair(
			ctx, kv, ws, ns, naming.SpotQueueName, queueClassSpot,
			spotFlavors, res, wantLQs, wantCQs, false, spotQueueAnnotations(ws, cfg),
		); err != nil {
			return err
		}
	}

	for _, sq := range ws.Spec.SubQueues {
		if sq.Name == "" || wantLQs[sq.Name] {
			continue
		}
		qClass := sq.QueueClass
		if qClass == "" {
			qClass = queueClassOnDemand
		}
		var subFlavors []any
		if strings.EqualFold(qClass, queueClassSpot) {
			subFlavors = buildSpotComputeFlavors(fams, sq.BorrowLimitByFlavor, cfg)
		} else {
			subFlavors = buildSpotComputeFlavors(fams, sq.BorrowLimitByFlavor, cfg)
		}
		if err := r.applyComputeQueuePair(
			ctx, kv, ws, ns, sq.Name, qClass, subFlavors, res, wantLQs, wantCQs, false, nil,
		); err != nil {
			return err
		}
	}
	return nil
}

func buildSpotComputeFlavors(fams []computeFamily, borrowByFlavor map[string]int32, cfg *platform.Config) []any {
	out := make([]any, 0, len(fams))
	for _, fam := range fams {
		var borrow *int32
		famKey := naming.HardwareFamilyKey(fam.slug, fam.rdma)
		if lim, ok := borrowByFlavor[famKey]; ok {
			borrow = &lim
		} else if lim, ok := borrowByFlavor[fam.slug]; ok {
			borrow = &lim
		}
		out = append(out, computeFlavorObj(fam.odFlavor, 0, borrow, nil, cfg.DefaultQuota.Headroom.CPU, cfg.DefaultQuota.Headroom.Memory))
	}
	return out
}

func (r *WorkspaceReconciler) applyComputeQueuePair(
	ctx context.Context, kv kf.KueueVersions, ws *v1.Workspace, ns, qName, qClass string,
	flavors []any, res *queueReconcileResult, wantLQs, wantCQs map[string]bool,
	isDefault bool, extraAnn map[string]string,
) error {
	cqName := naming.QueueClusterQueue(ns, qName)
	within, reclaim := policyLowerPrio, policyAny
	if strings.EqualFold(qClass, queueClassSpot) {
		within, reclaim = policyNever, policyNever
	}
	labels := toAny(workspaceLabels(ws))
	labels[naming.LabelQueueClass] = qClass
	spec := map[string]any{
		keyNamespaceSelector: map[string]any{keyMatchLabels: map[string]any{corev1.LabelMetadataName: ns}},
		keyQueueingStrategy:  queueingBestEffort,
		keyPreemption: map[string]any{
			keyReclaimWithinCohort: reclaim,
			keyWithinClusterQueue:  within,
		},
		keyResourceGroups: []any{map[string]any{
			keyCoveredResources: []any{string(instancetype.ResourceGPU), keyCPU, keyMemory},
			keyFlavors:          flavors,
		}},
	}
	setCohortField(spec, kv.ClusterQueue, naming.ComputeCohort)
	applyStopPolicy(spec, ws.Spec.Suspend)

	cq := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: map[string]any{
			naming.KeyName:     cqName,
			naming.KeyLabels:   labels,
			keyOwnerReferences: []any{ownerRef(ws)},
		},
		naming.KeySpec: spec,
	}}
	cq.SetGroupVersionKind(kv.ClusterQueue)
	if err := apply(ctx, r.Client, cq); err != nil {
		return fmt.Errorf("apply ClusterQueue %s: %w", cqName, err)
	}
	lq := buildLocalQueue(kv.LocalQueue, ws, ns, qName, cqName, "", "", extraAnn)
	if err := apply(ctx, r.Client, lq); err != nil {
		return fmt.Errorf("apply LocalQueue %s: %w", qName, err)
	}
	wantCQs[cqName] = true
	wantLQs[qName] = true
	if isDefault {
		res.defaultCQ = cqName
		res.defaultLQ = qName
	}
	state, running, pending, admittedGPU, byFlavor := r.readLiveQueueCounters(
		ctx, kv.ClusterQueue, cqName, ws.Spec.Suspend,
	)
	if !strings.EqualFold(qClass, queueClassSpot) {
		recordAllocated(res.allocatedGPUs, byFlavor)
	}
	res.queues = append(res.queues, v1.QueueStatus{
		Name:         qName,
		QueueClass:   qClass,
		ClusterQueue: cqName,
		State:        state,
		RunningJobs:  running,
		PendingJobs:  pending,
		AdmittedGPU:  admittedGPU,
		Spot:         strings.EqualFold(qClass, queueClassSpot),
	})
	return nil
}

func recordAllocated(dst map[string]int32, byFlavor map[string]int32) {
	if len(byFlavor) == 0 {
		return
	}
	maps.Copy(dst, byFlavor)
}

func computeResourceFlavor(
	gvk schema.GroupVersionKind, flavorName, gpuSlug string, rdma bool, prov string,
) *unstructured.Unstructured {
	rdmaVal := "false"
	if rdma {
		rdmaVal = valueTrue
	}
	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: map[string]any{
			naming.KeyName:   flavorName,
			naming.KeyLabels: map[string]any{naming.LabelManagedBy: naming.ManagedBy},
		},
		naming.KeySpec: map[string]any{
			keyNodeLabels: map[string]any{
				naming.LabelGPUModel:             gpuSlug,
				naming.LabelNetworkRDMA:          rdmaVal,
				naming.LabelCapacityProvisioning: prov,
			},
		},
	}}
	u.SetGroupVersionKind(gvk)
	return u
}

func buildComputeCohort(gvk schema.GroupVersionKind, fams []computeFamily, cfg *platform.Config) *unstructured.Unstructured {
	flavors := make([]any, 0, len(fams))
	for _, fam := range fams {
		flavors = append(flavors, computeFlavorObj(fam.odFlavor, 0, nil, nil, cfg.DefaultQuota.Headroom.CPU, cfg.DefaultQuota.Headroom.Memory))
	}
	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: map[string]any{
			naming.KeyName:   naming.ComputeCohort,
			naming.KeyLabels: map[string]any{naming.LabelManagedBy: naming.ManagedBy},
		},
		naming.KeySpec: map[string]any{
			keyResourceGroups: []any{map[string]any{
				keyCoveredResources: []any{string(instancetype.ResourceGPU), keyCPU, keyMemory},
				keyFlavors:          flavors,
			}},
		},
	}}
	u.SetGroupVersionKind(gvk)
	return u
}

func (r *WorkspaceReconciler) pruneStaleQueues(
	ctx context.Context, kv kf.KueueVersions, ws *v1.Workspace, ns string, wantLQs, wantCQs map[string]bool,
) error {
	sel := client.MatchingLabels{naming.LabelWorkspace: ws.Name}
	lqs := &unstructured.UnstructuredList{}
	lqs.SetGroupVersionKind(kv.LocalQueue.GroupVersion().WithKind("LocalQueueList"))
	if err := r.List(ctx, lqs, client.InNamespace(ns), sel); err != nil && !meta.IsNoMatchError(err) {
		return err
	}
	for i := range lqs.Items {
		if !wantLQs[lqs.Items[i].GetName()] {
			if err := r.Delete(ctx, &lqs.Items[i]); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}

	cqs := &unstructured.UnstructuredList{}
	cqs.SetGroupVersionKind(kv.ClusterQueue.GroupVersion().WithKind("ClusterQueueList"))
	if err := r.List(ctx, cqs, sel); err != nil && !meta.IsNoMatchError(err) {
		return err
	}
	for i := range cqs.Items {
		if !wantCQs[cqs.Items[i].GetName()] {
			if err := r.Delete(ctx, &cqs.Items[i]); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}
	return nil
}

func (r *WorkspaceReconciler) deleteAllWorkspaceClusterQueues(
	ctx context.Context, ws *v1.Workspace, ns string,
) error {
	kv, ok := r.resolveKueue()
	if !ok {
		kv = kf.KueueVersions{ClusterQueue: kf.ClusterQueueGVK}
	}
	cqs := &unstructured.UnstructuredList{}
	cqs.SetGroupVersionKind(kv.ClusterQueue.GroupVersion().WithKind("ClusterQueueList"))
	if err := r.List(ctx, cqs, client.MatchingLabels{naming.LabelWorkspace: ws.Name}); err != nil {
		if meta.IsNoMatchError(err) {
			return nil
		}
		return err
	}
	for i := range cqs.Items {
		if err := r.Delete(ctx, &cqs.Items[i]); err != nil && !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
			return err
		}
	}
	cq := &unstructured.Unstructured{}
	cq.SetGroupVersionKind(kv.ClusterQueue)
	cq.SetName(naming.ClusterQueue(ns))
	if err := r.Delete(ctx, cq); err != nil && !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
		return err
	}
	return nil
}
