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
	"fmt"
	"hash/fnv"
	"maps"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/capacity"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
)

const (
	// Field index keys registered on the controller-runtime Manager cache for O(1) lookups.
	IndexQueueNamespace       = "metadata.labels.queueNamespace"
	IndexIdentityTier         = "metadata.labels.identityTier"
	IndexQueueGuaranteeFamily = "spec.guarantees.family"

	annotationLastAppliedConfig    = "kubectl.kubernetes.io/last-applied-configuration"
	defaultMaxConcurrentReconciles = 8
	maxNodeConditionMessageBytes   = 128
)

// RegisterFieldIndexes installs field indexes used across enabled Workspace controllers to
// replace full-list label scans with O(1) indexed cache queries without starting informers
// for object kinds whose RBAC is cropped out by --controllers. When enabledControllers is nil,
// all controller indexes are registered.
func RegisterFieldIndexes(
	ctx context.Context,
	indexer client.FieldIndexer,
	enabledControllers map[string]bool,
	kueueEnabled bool,
) error {
	allow := func(names ...string) bool {
		if enabledControllers == nil {
			return true
		}
		for _, n := range names {
			if enabledControllers[n] {
				return true
			}
		}
		return false
	}
	labelExtractor := func(key string) client.IndexerFunc {
		return func(obj client.Object) []string {
			if val := obj.GetLabels()[key]; val != "" {
				return []string{val}
			}
			return nil
		}
	}

	if allow(NameWorkspace) {
		if err := indexer.IndexField(ctx, &corev1.ServiceAccount{}, IndexIdentityTier, labelExtractor(naming.LabelIdentityTier)); err != nil {
			return fmt.Errorf("index ServiceAccount %s: %w", IndexIdentityTier, err)
		}
	}
	if allow(NameResourcePool, NameQueue, NameWorkspace) {
		if err := indexer.IndexField(ctx, &v1.Workspace{}, IndexQueueGuaranteeFamily, ExtractWorkspaceReservedFamilies); err != nil {
			return fmt.Errorf("index Workspace %s: %w", IndexQueueGuaranteeFamily, err)
		}
	}

	if kueueEnabled && allow(NameQueue, NameWorkspace) {
		cq := &unstructured.Unstructured{}
		cq.SetGroupVersionKind(kueue.ClusterQueueGVK)
		if err := indexer.IndexField(ctx, cq, IndexQueueNamespace, labelExtractor(naming.LabelQueueNamespace)); err != nil {
			return fmt.Errorf("index ClusterQueue %s: %w", IndexQueueNamespace, err)
		}
	}
	return nil
}

// ExtractWorkspaceReservedFamilies indexes a Workspace by every positive-GPU
// hardware family declared in spec.compute.reserved.quotas.
func ExtractWorkspaceReservedFamilies(obj client.Object) []string {
	ws, ok := obj.(*v1.Workspace)
	if !ok || !ws.DeletionTimestamp.IsZero() || ws.Spec.Compute == nil || ws.Spec.Compute.Reserved == nil {
		return nil
	}
	if ws.Spec.Compute.Reserved.Enabled != nil && !*ws.Spec.Compute.Reserved.Enabled {
		return nil
	}
	quotas := ws.Spec.Compute.Reserved.Quotas
	if len(quotas) == 0 {
		return nil
	}
	out := make([]string, 0, len(quotas))
	for _, rq := range quotas {
		if rq.GPUs <= 0 {
			continue
		}
		fam := naming.HardwareFamilyKey(rq.GPUModel, rq.RDMA)
		if !slices.Contains(out, fam) {
			out = append(out, fam)
		}
	}
	return out
}

// StripManagerObjectTransform strips server-side ManagedFields and the heavyweight
// kubectl last-applied-configuration annotation from every cached object.
func StripManagerObjectTransform() toolscache.TransformFunc {
	stripManaged := cache.TransformStripManagedFields()
	return func(obj any) (any, error) {
		stripped, err := stripManaged(obj)
		if err != nil {
			return nil, err
		}
		if mo, ok := stripped.(metav1.Object); ok {
			if anns := mo.GetAnnotations(); anns != nil {
				if _, exists := anns[annotationLastAppliedConfig]; exists {
					delete(anns, annotationLastAppliedConfig)
					if len(anns) == 0 {
						mo.SetAnnotations(nil)
					} else {
						mo.SetAnnotations(anns)
					}
				}
			}
		}
		return stripped, nil
	}
}

// podAccountingLabelKeys is the exact 4-key label allowlist retained by
// StripPodCacheTransform for NodeAccountingStore spot/queue accounting.
var podAccountingLabelKeys = [...]string{
	"kueue.x-k8s.io/queue-name",
	"kueue.x-k8s.io/local-queue-name",
	"kueue.x-k8s.io/priority-class",
	naming.LabelQueueClass,
}

// StripPodCacheTransform discards heavy unused Pod fields (envs, envFrom, args,
// mounts, volumes, probes, statuses, managedFields, all Annotations, and
// non-accounting Labels) while retaining the exact subset required by
// NodeAccountingStore: the 4 accounting labels, deletion timestamp, spec.nodeName,
// spec.priorityClassName, spec.priority, overhead, and per-container resource requests.
func StripPodCacheTransform() toolscache.TransformFunc {
	return func(obj any) (any, error) {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			return obj, nil
		}
		var keptLabels map[string]string
		if len(pod.Labels) > 0 {
			for _, k := range podAccountingLabelKeys {
				if v, exists := pod.Labels[k]; exists {
					if keptLabels == nil {
						keptLabels = make(map[string]string, len(podAccountingLabelKeys))
					}
					keptLabels[k] = v
				}
			}
		}
		keepContainers := func(src []corev1.Container, keepRestartPolicy bool) []corev1.Container {
			if len(src) == 0 {
				return nil
			}
			var dst []corev1.Container
			for i := range src {
				if len(src[i].Resources.Requests) == 0 {
					continue
				}
				c := corev1.Container{
					Resources: corev1.ResourceRequirements{
						Requests: src[i].Resources.Requests,
					},
				}
				if keepRestartPolicy && src[i].RestartPolicy != nil &&
					*src[i].RestartPolicy == corev1.ContainerRestartPolicyAlways {
					c.RestartPolicy = src[i].RestartPolicy
				}
				dst = append(dst, c)
			}
			return dst
		}
		var podResources *corev1.ResourceRequirements
		if pod.Spec.Resources != nil && len(pod.Spec.Resources.Requests) > 0 {
			podResources = &corev1.ResourceRequirements{
				Requests: pod.Spec.Resources.Requests,
			}
		}
		*pod = corev1.Pod{
			TypeMeta: pod.TypeMeta,
			ObjectMeta: metav1.ObjectMeta{
				Name:              pod.Name,
				Namespace:         pod.Namespace,
				UID:               pod.UID,
				ResourceVersion:   pod.ResourceVersion,
				DeletionTimestamp: pod.DeletionTimestamp,
				Labels:            keptLabels,
				Annotations:       nil,
			},
			Spec: corev1.PodSpec{
				NodeName:          pod.Spec.NodeName,
				PriorityClassName: pod.Spec.PriorityClassName,
				Priority:          pod.Spec.Priority,
				Overhead:          pod.Spec.Overhead,
				Resources:         podResources,
				Containers:        keepContainers(pod.Spec.Containers, false),
				InitContainers:    keepContainers(pod.Spec.InitContainers, true),
			},
			Status: corev1.PodStatus{
				Phase: pod.Status.Phase,
			},
		}
		return pod, nil
	}
}

// StripNamespaceCacheTransform strips ManagedFields and non-workspace annotations
// from cached Namespaces, keeping Name, UID, ResourceVersion, DeletionTimestamp,
// Labels, Finalizers, Status.Phase, and workspace.scclabs.dev/* annotations.
func StripNamespaceCacheTransform() toolscache.TransformFunc {
	return func(obj any) (any, error) {
		ns, ok := obj.(*corev1.Namespace)
		if !ok {
			return obj, nil
		}
		var keptAnns map[string]string
		for k, v := range ns.Annotations {
			if strings.HasPrefix(k, "workspace.scclabs.dev/") {
				if keptAnns == nil {
					keptAnns = make(map[string]string, 4)
				}
				keptAnns[k] = v
			}
		}
		*ns = corev1.Namespace{
			TypeMeta: ns.TypeMeta,
			ObjectMeta: metav1.ObjectMeta{
				Name:              ns.Name,
				UID:               ns.UID,
				ResourceVersion:   ns.ResourceVersion,
				DeletionTimestamp: ns.DeletionTimestamp,
				Labels:            ns.Labels,
				Annotations:       keptAnns,
				Finalizers:        ns.Finalizers,
			},
			Spec:   ns.Spec,
			Status: corev1.NamespaceStatus{Phase: ns.Status.Phase},
		}
		return ns, nil
	}
}

// StripPVCCacheTransform retains only the minimal PersistentVolumeClaim fields
// needed by webhook CSI config-mask matching (UID, storageClassName, volumeName,
// phase, and storage-provisioner annotations).
func StripPVCCacheTransform() toolscache.TransformFunc {
	return func(obj any) (any, error) {
		pvc, ok := obj.(*corev1.PersistentVolumeClaim)
		if !ok {
			return obj, nil
		}
		var keptAnns map[string]string
		for _, k := range []string{
			"volume.beta.kubernetes.io/storage-provisioner",
			"volume.kubernetes.io/storage-provisioner",
		} {
			if v, exists := pvc.Annotations[k]; exists {
				if keptAnns == nil {
					keptAnns = make(map[string]string, 2)
				}
				keptAnns[k] = v
			}
		}
		*pvc = corev1.PersistentVolumeClaim{
			TypeMeta: pvc.TypeMeta,
			ObjectMeta: metav1.ObjectMeta{
				Name:            pvc.Name,
				Namespace:       pvc.Namespace,
				UID:             pvc.UID,
				ResourceVersion: pvc.ResourceVersion,
				Annotations:     keptAnns,
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName: pvc.Spec.StorageClassName,
				VolumeName:       pvc.Spec.VolumeName,
			},
			Status: corev1.PersistentVolumeClaimStatus{
				Phase: pvc.Status.Phase,
			},
		}
		return pvc, nil
	}
}

// isStandardHealthyFalseCondition reports whether t is a standard Kubernetes
// pressure/network condition whose ConditionFalse status represents the normal
// healthy state and can safely be dropped from the Node informer cache.
func isStandardHealthyFalseCondition(t corev1.NodeConditionType) bool {
	switch t {
	case corev1.NodeMemoryPressure,
		corev1.NodeDiskPressure,
		corev1.NodePIDPressure,
		corev1.NodeNetworkUnavailable:
		return true
	default:
		return false
	}
}

// StripNodeCacheTransform retains only the minimal Node metadata, scheduling,
// capacity/allocatable, NodeReady, and non-False condition fields required by
// hardware probing, ResourcePool health/accounting, and Cohort capacity projection.
func StripNodeCacheTransform() toolscache.TransformFunc {
	return func(obj any) (any, error) {
		node, ok := obj.(*corev1.Node)
		if !ok {
			return obj, nil
		}
		var keptAnns map[string]string
		if raw, exists := node.Annotations[naming.AnnotationManagedPoolTaints]; exists {
			keptAnns = map[string]string{naming.AnnotationManagedPoolTaints: raw}
		}
		var keptConds []corev1.NodeCondition
		for i := range node.Status.Conditions {
			c := node.Status.Conditions[i]
			if c.Type == corev1.NodeReady {
				keptConds = append(keptConds, corev1.NodeCondition{
					Type:   corev1.NodeReady,
					Status: c.Status,
				})
				continue
			}
			// BUG-11: Strip only standard Kubernetes pressure/network conditions when
			// Status==False (their healthy state) while preserving ALL custom conditions
			// regardless of Status (True/False/Unknown) so unhealthyNodeConditions matchers
			// targeting Status=="False" (e.g. GpuHealthy=False) work accurately.
			if c.Status == corev1.ConditionFalse && isStandardHealthyFalseCondition(c.Type) {
				continue
			}
			msg := c.Message
			if len(msg) > maxNodeConditionMessageBytes {
				msg = msg[:maxNodeConditionMessageBytes]
			}
			keptConds = append(keptConds, corev1.NodeCondition{
				Type:    c.Type,
				Status:  c.Status,
				Reason:  c.Reason,
				Message: msg,
			})
		}
		*node = corev1.Node{
			TypeMeta: node.TypeMeta,
			ObjectMeta: metav1.ObjectMeta{
				Name:              node.Name,
				UID:               node.UID,
				ResourceVersion:   node.ResourceVersion,
				DeletionTimestamp: node.DeletionTimestamp,
				Labels:            node.Labels,
				Annotations:       keptAnns,
			},
			Spec: corev1.NodeSpec{
				Taints:        node.Spec.Taints,
				Unschedulable: node.Spec.Unschedulable,
			},
			Status: corev1.NodeStatus{
				Capacity:    node.Status.Capacity,
				Allocatable: node.Status.Allocatable,
				Conditions:  keptConds,
			},
		}
		return node, nil
	}
}

// StripUnstructuredStatusTransform strips ManagedFields, last-applied-configuration,
// and the entire status section from cached unstructured objects (e.g.
// CiliumNetworkPolicy, MultiNetworkPolicy, Cohort, ResourceFlavor, Topology, ReferenceGrant).
func StripUnstructuredStatusTransform() toolscache.TransformFunc {
	base := StripManagerObjectTransform()
	return func(obj any) (any, error) {
		res, err := base(obj)
		if err != nil {
			return nil, err
		}
		if u, ok := res.(*unstructured.Unstructured); ok && u.Object != nil {
			delete(u.Object, naming.KeyStatus)
		}
		return res, nil
	}
}

// StripQueueCacheTransform strips ManagedFields, last-applied-configuration,
// and heavy unused ClusterQueue/LocalQueue status fields while retaining spec plus
// status.flavorsUsage, status.flavorsReservation, status.admittedWorkloads, and
// status.pendingWorkloads for GPU usage tracking.
func StripQueueCacheTransform() toolscache.TransformFunc {
	base := StripManagerObjectTransform()
	return func(obj any) (any, error) {
		res, err := base(obj)
		if err != nil {
			return nil, err
		}
		u, ok := res.(*unstructured.Unstructured)
		if !ok || u.Object == nil {
			return res, nil
		}
		statusObj, _ := u.Object[naming.KeyStatus].(map[string]any)
		if len(statusObj) == 0 {
			delete(u.Object, naming.KeyStatus)
			return u, nil
		}
		compact := make(map[string]any, 4)
		for _, k := range []string{"flavorsUsage", "flavorsReservation", "admittedWorkloads", "pendingWorkloads"} {
			if v, exists := statusObj[k]; exists {
				compact[k] = v
			}
		}
		if len(compact) == 0 {
			delete(u.Object, naming.KeyStatus)
		} else {
			u.Object[naming.KeyStatus] = compact
		}
		return u, nil
	}
}

// StripKueueWorkloadTransform strips heavy spec.podSets templates, ManagedFields,
// and non-accounting metadata/status fields from cached Kueue Workloads while
// retaining metadata.{uid,name,namespace,resourceVersion,deletionTimestamp,labels},
// spec.queueName, status.admission (clusterQueue + podSetAssignments[].{flavors,resourceUsage}),
// and status.conditions (Admitted, Finished, Evicted).
func compactKueueWorkloadAdmission(adm map[string]any) map[string]any {
	compactAdm := make(map[string]any, 2)
	if cq, exists := adm["clusterQueue"]; exists {
		compactAdm["clusterQueue"] = cq
	}
	psas, ok := adm["podSetAssignments"].([]any)
	if !ok || len(psas) == 0 {
		return compactAdm
	}
	compactPSAs := make([]any, 0, len(psas))
	for _, raw := range psas {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		entry := make(map[string]any, 2)
		if f, exists := m["flavors"]; exists {
			entry["flavors"] = f
		}
		if ru, exists := m["resourceUsage"]; exists {
			entry["resourceUsage"] = ru
		}
		if len(entry) > 0 {
			compactPSAs = append(compactPSAs, entry)
		}
	}
	if len(compactPSAs) > 0 {
		compactAdm["podSetAssignments"] = compactPSAs
	}
	return compactAdm
}

func compactKueueWorkloadConditions(conds []any) []any {
	compactConds := make([]any, 0, 3)
	for _, raw := range conds {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		condType, _ := m["type"].(string)
		if condType != "Admitted" && condType != "Finished" && condType != "Evicted" {
			continue
		}
		entry := map[string]any{
			"type":   condType,
			"status": m["status"],
		}
		if ts, exists := m["lastTransitionTime"]; exists {
			entry["lastTransitionTime"] = ts
		}
		compactConds = append(compactConds, entry)
	}
	return compactConds
}

func StripKueueWorkloadTransform() toolscache.TransformFunc {
	return func(obj any) (any, error) {
		u, ok := obj.(*unstructured.Unstructured)
		if !ok || u == nil || u.Object == nil {
			return obj, nil
		}
		out := map[string]any{}
		if av, ok := u.Object["apiVersion"]; ok {
			out["apiVersion"] = av
		}
		if kind, ok := u.Object["kind"]; ok {
			out["kind"] = kind
		}

		if metaObj, ok := u.Object[naming.KeyMetadata].(map[string]any); ok {
			compactMeta := make(map[string]any, 6)
			for _, k := range []string{"name", "namespace", "uid", "resourceVersion", "deletionTimestamp", "labels"} {
				if v, exists := metaObj[k]; exists {
					compactMeta[k] = v
				}
			}
			out[naming.KeyMetadata] = compactMeta
		}

		if specObj, ok := u.Object[naming.KeySpec].(map[string]any); ok {
			if qName, exists := specObj["queueName"]; exists {
				out[naming.KeySpec] = map[string]any{"queueName": qName}
			}
		}

		if statusObj, ok := u.Object[naming.KeyStatus].(map[string]any); ok && len(statusObj) > 0 {
			compactStatus := make(map[string]any, 2)
			if adm, ok := statusObj["admission"].(map[string]any); ok {
				if compactAdm := compactKueueWorkloadAdmission(adm); len(compactAdm) > 0 {
					compactStatus["admission"] = compactAdm
				}
			}
			if conds, ok := statusObj["conditions"].([]any); ok && len(conds) > 0 {
				if compactConds := compactKueueWorkloadConditions(conds); len(compactConds) > 0 {
					compactStatus["conditions"] = compactConds
				}
			}
			if len(compactStatus) > 0 {
				out[naming.KeyStatus] = compactStatus
			}
		}

		u.Object = out
		return u, nil
	}
}

// MaxShardCount bounds --shard-count so fnv32a hashing stays evenly distributed and
// shard ids remain representable in a single byte for CLI flags.
const MaxShardCount = 1024

// fnv32a computes the FNV-1a 32-bit hash via standard library hash/fnv for stable
// sharding and bucket placement.
func fnv32a(s string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(s))
	return h.Sum32()
}

// ValidateShardConfig rejects out-of-range shard flags. shardCount defaults to 1
// (no sharding) so a zero value keeps single-replica behavior.
func ValidateShardConfig(shardID, shardCount int) error {
	if shardCount == 0 {
		shardCount = 1
	}
	if shardCount < 0 {
		return fmt.Errorf("shard-count must be >= 1, got %d", shardCount)
	}
	if shardCount > MaxShardCount {
		return fmt.Errorf("shard-count must be <= %d, got %d", MaxShardCount, shardCount)
	}
	if shardID < 0 || shardID >= shardCount {
		return fmt.Errorf("shard-id must be in [0,%d), got %d", shardCount, shardID)
	}
	return nil
}

// ShardOrdinal returns the deterministic shard index in [0, shardCount) for name.
// When shardCount <= 1 it returns 0.
func ShardOrdinal(name string, shardCount int) int {
	if shardCount <= 1 {
		return 0
	}
	return int(fnv32a(name) % uint32(shardCount))
}

// ShardLabelValue returns the shard label string ("0".."N-1") for name when
// shardCount > 1, or empty string when sharding is disabled.
func ShardLabelValue(name string, shardCount int) string {
	if shardCount <= 1 {
		return ""
	}
	return strconv.Itoa(ShardOrdinal(name, shardCount))
}

// ShardFor reports whether name belongs to shardID for the given shardCount.
// shardCount <= 1 always matches so unsharded deployments observe every object.
func ShardFor(name string, shardID, shardCount int) bool {
	if shardCount <= 1 {
		return true
	}
	return ShardOrdinal(name, shardCount) == shardID
}

// NamespaceShardKey returns the unified sharding key for a Namespace: the owning
// Workspace name when labeled with workspace.scclabs.dev/name, otherwise the
// Namespace name itself. This guarantees WorkspaceReconciler and
// NamespaceSyncReconciler map every Workspace to the same shard regardless of
// namespacePrefix or custom spec.namespace.
func NamespaceShardKey(obj client.Object) string {
	if obj == nil {
		return ""
	}
	if wsName := obj.GetLabels()[naming.LabelWorkspace]; wsName != "" {
		return wsName
	}
	return obj.GetName()
}

// NamespaceShardPredicate filters Namespace events using NamespaceShardKey so
// Workspace-backed Namespaces land on the same shard as their Workspace CR.
func NamespaceShardPredicate(shardID, shardCount int) predicate.Predicate {
	if ValidateShardConfig(shardID, shardCount) != nil {
		return predicate.Funcs{
			CreateFunc:  func(event.CreateEvent) bool { return true },
			UpdateFunc:  func(event.UpdateEvent) bool { return true },
			DeleteFunc:  func(event.DeleteEvent) bool { return true },
			GenericFunc: func(event.GenericEvent) bool { return true },
		}
	}
	matches := func(obj client.Object) bool {
		return obj == nil || ShardFor(NamespaceShardKey(obj), shardID, shardCount)
	}
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return matches(e.Object) },
		UpdateFunc:  func(e event.UpdateEvent) bool { return matches(e.ObjectNew) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return matches(e.Object) },
		GenericFunc: func(e event.GenericEvent) bool { return matches(e.Object) },
	}
}

// ShardPredicate filters tenant-scoped controller events by a stable hash of the
// object name so N replicas each own a disjoint slice of tenants. An invalid shard
// configuration fails open (all objects pass) to avoid silently wedging a deployment;
// ValidateShardConfig is expected to reject bad flags at startup.
func ShardPredicate(shardID, shardCount int) predicate.Predicate {
	if ValidateShardConfig(shardID, shardCount) != nil {
		return predicate.Funcs{
			CreateFunc:  func(event.CreateEvent) bool { return true },
			UpdateFunc:  func(event.UpdateEvent) bool { return true },
			DeleteFunc:  func(event.DeleteEvent) bool { return true },
			GenericFunc: func(event.GenericEvent) bool { return true },
		}
	}
	matches := func(obj client.Object) bool {
		return obj == nil || ShardFor(obj.GetName(), shardID, shardCount)
	}
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return matches(e.Object) },
		UpdateFunc:  func(e event.UpdateEvent) bool { return matches(e.ObjectNew) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return matches(e.Object) },
		GenericFunc: func(e event.GenericEvent) bool { return matches(e.Object) },
	}
}

func controllerOptions(concurrency int) controller.Options {
	if concurrency <= 0 {
		concurrency = defaultMaxConcurrentReconciles
	}
	return controller.Options{MaxConcurrentReconciles: concurrency}
}

func deletionTransitionPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld != nil && e.ObjectNew != nil &&
				e.ObjectOld.GetDeletionTimestamp().IsZero() &&
				!e.ObjectNew.GetDeletionTimestamp().IsZero()
		},
	}
}

func ownerRefsChangedPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld != nil && e.ObjectNew != nil &&
				!equality.Semantic.DeepEqual(e.ObjectOld.GetOwnerReferences(), e.ObjectNew.GetOwnerReferences())
		},
	}
}

var specOrDeletionPredicate = predicate.Or(
	predicate.GenerationChangedPredicate{},
	deletionTransitionPredicate(),
)

// nodeChangedPredicate triggers when a Node's scheduling state, labels, taints,
// allocatable/capacity resources, Ready status, or deletion state changes.
func nodeChangedPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return true },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			o, ok1 := e.ObjectOld.(*corev1.Node)
			n, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 {
				return true
			}
			return o.DeletionTimestamp.IsZero() != n.DeletionTimestamp.IsZero() ||
				!maps.Equal(o.Labels, n.Labels) ||
				o.Spec.Unschedulable != n.Spec.Unschedulable ||
				!equality.Semantic.DeepEqual(o.Spec.Taints, n.Spec.Taints) ||
				!equality.Semantic.DeepEqual(o.Status.Allocatable, n.Status.Allocatable) ||
				!equality.Semantic.DeepEqual(o.Status.Capacity, n.Status.Capacity) ||
				instancetype.NodeReady(o) != instancetype.NodeReady(n) ||
				nodeConditionsChanged(o, n)
		},
	}
}

// nodeHardwareChangedPredicate triggers when a Node's hardware identity, GPU/RDMA
// extended resources, pool membership labels, or schedulability changes.
func nodeHardwareChangedPredicate() predicate.Predicate {
	nodeExtendedResourceQuantitiesEqual := func(a, b *corev1.Node) bool {
		collect := func(n *corev1.Node) map[corev1.ResourceName]int64 {
			var out map[corev1.ResourceName]int64
			add := func(list corev1.ResourceList, onlyMissing bool) {
				for k, q := range list {
					if q.Sign() <= 0 || !strings.Contains(string(k), "/") {
						continue
					}
					if onlyMissing && out != nil {
						if _, ok := out[k]; ok {
							continue
						}
					}
					if out == nil {
						out = map[corev1.ResourceName]int64{}
					}
					out[k] = q.Value()
				}
			}
			add(n.Status.Allocatable, false)
			add(n.Status.Capacity, true)
			return out
		}
		return maps.Equal(collect(a), collect(b))
	}
	relevantChanged := func(oldNode, newNode *corev1.Node) bool {
		oldRes, oldCnt := instancetype.NodeGPUInfo(oldNode)
		newRes, newCnt := instancetype.NodeGPUInfo(newNode)
		if instancetype.IsComputeNode(oldNode) != instancetype.IsComputeNode(newNode) ||
			instancetype.NodeReady(oldNode) != instancetype.NodeReady(newNode) ||
			oldNode.Spec.Unschedulable != newNode.Spec.Unschedulable ||
			instancetype.NodeHasTaintKey(oldNode, naming.TaintNodeWarming) != instancetype.NodeHasTaintKey(newNode, naming.TaintNodeWarming) ||
			instancetype.NodeHasTaintKey(oldNode, naming.TaintDedicatedPool) != instancetype.NodeHasTaintKey(newNode, naming.TaintDedicatedPool) ||
			instancetype.NodeHasTaintKey(oldNode, naming.TaintHardwareUnhealthy) != instancetype.NodeHasTaintKey(newNode, naming.TaintHardwareUnhealthy) ||
			nodeConditionsChanged(oldNode, newNode) ||
			oldRes != newRes || oldCnt != newCnt ||
			instancetype.NodeGPUModel(oldNode) != instancetype.NodeGPUModel(newNode) ||
			instancetype.NodeHasRDMA(oldNode) != instancetype.NodeHasRDMA(newNode) ||
			!nodeExtendedResourceQuantitiesEqual(oldNode, newNode) {
			return true
		}
		for _, k := range []string{
			naming.LabelGPUModel,
			"gpu.nvidia.com/class",
			naming.LabelNetworkRDMA,
			naming.LabelPool,
			naming.LabelAutoPool,
		} {
			if oldNode.Labels[k] != newNode.Labels[k] {
				return true
			}
		}
		return false
	}
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return true },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNode, ok1 := e.ObjectOld.(*corev1.Node)
			newNode, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 {
				return true
			}
			return relevantChanged(oldNode, newNode)
		},
	}
}

// nodeConditionsChanged reports whether any Node condition changed type or status,
// ignoring heartbeat time churn so NPD/Xid condition flips always wake controllers
// without reacting to every kubelet resync.
func nodeConditionsChanged(a, b *corev1.Node) bool {
	if len(a.Status.Conditions) != len(b.Status.Conditions) {
		return true
	}
	byType := make(map[corev1.NodeConditionType]corev1.ConditionStatus, len(a.Status.Conditions))
	for _, c := range a.Status.Conditions {
		byType[c.Type] = c.Status
	}
	for _, c := range b.Status.Conditions {
		if byType[c.Type] != c.Status {
			return true
		}
	}
	return false
}

func workspaceReservationPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return true },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldWS, okOld := e.ObjectOld.(*v1.Workspace)
			newWS, okNew := e.ObjectNew.(*v1.Workspace)
			if !okOld || !okNew {
				return true
			}
			return oldWS.DeletionTimestamp.IsZero() != newWS.DeletionTimestamp.IsZero() ||
				oldWS.Spec.Suspend != newWS.Spec.Suspend ||
				oldWS.Spec.SuspendPolicy != newWS.Spec.SuspendPolicy ||
				!slices.Equal(oldWS.Spec.ResourcePools, newWS.Spec.ResourcePools) ||
				!equality.Semantic.DeepEqual(oldWS.Spec.Compute, newWS.Spec.Compute) ||
				!equality.Semantic.DeepEqual(oldWS.Spec.Quota, newWS.Spec.Quota) ||
				!equality.Semantic.DeepEqual(oldWS.Spec.TemplateRef, newWS.Spec.TemplateRef) ||
				capacity.IsInactiveWorkspaceForReservations(oldWS) != capacity.IsInactiveWorkspaceForReservations(newWS)
		},
	}
}

var childSpecOrOwnershipPredicate = predicate.Or(
	predicate.GenerationChangedPredicate{},
	deletionTransitionPredicate(),
	ownerRefsChangedPredicate(),
)

var namespaceRelevantPredicate = predicate.Funcs{
	CreateFunc:  func(event.CreateEvent) bool { return true },
	DeleteFunc:  func(event.DeleteEvent) bool { return true },
	GenericFunc: func(event.GenericEvent) bool { return false },
	UpdateFunc: func(e event.UpdateEvent) bool {
		if e.ObjectOld == nil || e.ObjectNew == nil {
			return true
		}
		if e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero() {
			return true
		}
		if !maps.Equal(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels()) {
			return true
		}
		return workspaceAnnotationsChanged(e.ObjectOld.GetAnnotations(), e.ObjectNew.GetAnnotations())
	},
}

func workspaceAnnotationsChanged(oldAnns, newAnns map[string]string) bool {
	for k, v := range oldAnns {
		if k == naming.AnnotationHasSharedResources {
			continue
		}
		if strings.HasPrefix(k, "workspace.scclabs.dev/") && newAnns[k] != v {
			return true
		}
	}
	for k, v := range newAnns {
		if k == naming.AnnotationHasSharedResources {
			continue
		}
		if strings.HasPrefix(k, "workspace.scclabs.dev/") && oldAnns[k] != v {
			return true
		}
	}
	return false
}

// isMissingIndexError detects controller-runtime fake/uncached errors when an optional
// FieldIndexer has not been registered in standalone unit tests.
func isMissingIndexError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "no index")
}

// SetupManagerFieldIndexes is a test/entrypoint helper to register controller field
// indexes on mgr using context.Background().
func SetupManagerFieldIndexes(mgr ctrl.Manager, enabledControllers map[string]bool, kueueEnabled bool) error {
	return RegisterFieldIndexes(context.Background(), mgr.GetFieldIndexer(), enabledControllers, kueueEnabled)
}
