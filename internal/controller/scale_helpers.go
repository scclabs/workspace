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
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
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
	"github.com/scclabs/workspace/pkg/capacity"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
)

const (
	// Field index keys registered on the controller-runtime Manager cache for O(1) lookups.
	IndexAccessNamespace      = "metadata.labels.accessNamespace"
	IndexQueueNamespace       = "metadata.labels.queueNamespace"
	IndexWorkspaceName        = "metadata.labels.workspace"
	IndexIdentityTier         = "metadata.labels.identityTier"
	IndexQueueGuaranteeFamily = "spec.guarantees.family"
	// IndexTemplateRefName indexes a Workspace by spec.templateRef.name so a
	// WorkspaceTemplate change enqueues only Continuous-sync workspaces using it.
	IndexTemplateRefName = "spec.templateRef.name"

	annotationLastAppliedConfig    = "kubectl.kubernetes.io/last-applied-configuration"
	defaultMaxConcurrentReconciles = 8
)

// RegisterFieldIndexes installs field indexes used across enabled Workspace controllers to
// replace full-list label scans with O(1) indexed cache queries without starting informers
// for object kinds whose RBAC is cropped out by --controllers. When enabledControllers is nil,
// all controller indexes are registered.
func RegisterFieldIndexes(
	ctx context.Context,
	indexer client.FieldIndexer,
	enabledControllers map[string]bool,
	kueue bool,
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

	if allow(NameWorkspace, NameAccess) {
		if err := indexer.IndexField(ctx, &corev1.ServiceAccount{}, IndexAccessNamespace, labelExtractor(naming.LabelAccessNamespace)); err != nil {
			return fmt.Errorf("index ServiceAccount %s: %w", IndexAccessNamespace, err)
		}
		if err := indexer.IndexField(ctx, &corev1.ServiceAccount{}, IndexWorkspaceName, labelExtractor(naming.LabelWorkspace)); err != nil {
			return fmt.Errorf("index ServiceAccount %s: %w", IndexWorkspaceName, err)
		}
		if err := indexer.IndexField(ctx, &corev1.ServiceAccount{}, IndexIdentityTier, labelExtractor(naming.LabelIdentityTier)); err != nil {
			return fmt.Errorf("index ServiceAccount %s: %w", IndexIdentityTier, err)
		}
		if err := indexer.IndexField(ctx, &rbacv1.RoleBinding{}, IndexAccessNamespace, labelExtractor(naming.LabelAccessNamespace)); err != nil {
			return fmt.Errorf("index RoleBinding %s: %w", IndexAccessNamespace, err)
		}
		if err := indexer.IndexField(ctx, &rbacv1.RoleBinding{}, IndexWorkspaceName, labelExtractor(naming.LabelWorkspace)); err != nil {
			return fmt.Errorf("index RoleBinding %s: %w", IndexWorkspaceName, err)
		}
	}
	if allow(NameWorkspace) {
		if err := indexer.IndexField(ctx, &v1.Workspace{}, IndexTemplateRefName, func(obj client.Object) []string {
			ws, ok := obj.(*v1.Workspace)
			if !ok || ws.Spec.TemplateRef == nil || ws.Spec.TemplateRef.Name == "" {
				return nil
			}
			return []string{ws.Spec.TemplateRef.Name}
		}); err != nil {
			return fmt.Errorf("index Workspace %s: %w", IndexTemplateRefName, err)
		}
	}
	if allow(NameResourcePool, NameQueue) {
		if err := indexer.IndexField(ctx, &v1.NamespaceQueue{}, IndexQueueGuaranteeFamily, ExtractQueueGuaranteeFamilies); err != nil {
			return fmt.Errorf("index NamespaceQueue %s: %w", IndexQueueGuaranteeFamily, err)
		}
	}

	if kueue && allow(NameQueue) {
		for _, gvk := range []struct {
			kind string
			u    *unstructured.Unstructured
		}{
			{kind: "LocalQueue", u: func() *unstructured.Unstructured {
				u := &unstructured.Unstructured{}
				u.SetGroupVersionKind(kf.LocalQueueGVK)
				return u
			}()},
			{kind: "ClusterQueue", u: func() *unstructured.Unstructured {
				u := &unstructured.Unstructured{}
				u.SetGroupVersionKind(kf.ClusterQueueGVK)
				return u
			}()},
		} {
			if err := indexer.IndexField(ctx, gvk.u, IndexQueueNamespace, labelExtractor(naming.LabelQueueNamespace)); err != nil {
				return fmt.Errorf("index %s %s: %w", gvk.kind, IndexQueueNamespace, err)
			}
			if err := indexer.IndexField(ctx, gvk.u, IndexWorkspaceName, labelExtractor(naming.LabelWorkspace)); err != nil {
				return fmt.Errorf("index %s %s: %w", gvk.kind, IndexWorkspaceName, err)
			}
		}
	}
	return nil
}

// ExtractQueueGuaranteeFamilies indexes a NamespaceQueue by every positive-GPU
// hardware family declared in spec.guarantees or inside any QuotaSchedule window,
// so N+1 hot-spare accounting reacts to tidal guarantees too.
func ExtractQueueGuaranteeFamilies(obj client.Object) []string {
	nq, ok := obj.(*v1.NamespaceQueue)
	if !ok || !nq.DeletionTimestamp.IsZero() {
		return nil
	}
	total := len(nq.Spec.Guarantees)
	for i := range nq.Spec.Schedules {
		total += len(nq.Spec.Schedules[i].Guarantees)
	}
	if total == 0 {
		return nil
	}
	out := make([]string, 0, total)
	add := func(guarantees []v1.WorkspaceComputeQuota) {
		for _, g := range guarantees {
			if g.GuaranteedGPUs <= 0 {
				continue
			}
			fam := naming.HardwareFamilyKey(g.GPUModel, g.RDMA)
			if !slices.Contains(out, fam) {
				out = append(out, fam)
			}
		}
	}
	add(nq.Spec.Guarantees)
	for i := range nq.Spec.Schedules {
		add(nq.Spec.Schedules[i].Guarantees)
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

// StripPodCacheTransform discards heavy unused Pod fields (envs, envFrom, args,
// mounts, volumes, probes, statuses, managedFields, last-applied-configuration)
// while retaining the exact subset required by NodeAccountingStore, queue/quota
// accounting, and Pod effective request accounting: ObjectMeta labels/annotations,
// deletion timestamp, spec.nodeName, spec.priorityClassName, and per-container
// resource requests.
func StripPodCacheTransform() toolscache.TransformFunc {
	return func(obj any) (any, error) {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			return obj, nil
		}
		keptLabels := maps.Clone(pod.Labels)
		keptAnns := maps.Clone(pod.Annotations)
		if _, exists := keptAnns[annotationLastAppliedConfig]; exists {
			delete(keptAnns, annotationLastAppliedConfig)
			if len(keptAnns) == 0 {
				keptAnns = nil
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
				Annotations:       keptAnns,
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

// StripNodeCacheTransform retains only the minimal Node metadata, scheduling,
// capacity/allocatable, and NodeReady condition fields required by hardware
// probing, ResourcePool accounting, and Cohort capacity projection.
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
		var readyCond []corev1.NodeCondition
		for i := range node.Status.Conditions {
			if node.Status.Conditions[i].Type == corev1.NodeReady {
				readyCond = []corev1.NodeCondition{{
					Type:   corev1.NodeReady,
					Status: node.Status.Conditions[i].Status,
				}}
				break
			}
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
				Conditions:  readyCond,
			},
		}
		return node, nil
	}
}

// StripUnstructuredStatusTransform strips ManagedFields, last-applied-configuration,
// and the entire status section from cached unstructured objects (e.g.
// CiliumNetworkPolicy, MultiNetworkPolicy, LocalQueue).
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

// StripClusterQueueCacheTransform strips ManagedFields, last-applied-configuration,
// and heavy unused ClusterQueue status fields while retaining spec plus
// status.flavorsUsage and status.flavorsReservation for GPU usage tracking.
func StripClusterQueueCacheTransform() toolscache.TransformFunc {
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
		compact := make(map[string]any, 2)
		if v, exists := statusObj["flavorsUsage"]; exists {
			compact["flavorsUsage"] = v
		}
		if v, exists := statusObj["flavorsReservation"]; exists {
			compact["flavorsReservation"] = v
		}
		if len(compact) == 0 {
			delete(u.Object, naming.KeyStatus)
		} else {
			u.Object[naming.KeyStatus] = compact
		}
		return u, nil
	}
}

// MaxShardCount bounds --shard-count so fnv32a hashing stays evenly distributed and
// shard ids remain representable in a single byte for CLI flags.
const MaxShardCount = 1024

// fnv32a computes the FNV-1a 32-bit hash used for stable, dependency-free sharding
// and snapshot bucket placement. Distribution is uniform for Kubernetes object names.
func fnv32a(s string) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	h := uint32(offset32)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= prime32
	}
	return h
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

// ShardFor reports whether name belongs to shardID for the given shardCount.
// shardCount <= 1 always matches so unsharded deployments observe every object.
func ShardFor(name string, shardID, shardCount int) bool {
	if shardCount <= 1 {
		return true
	}
	return int(fnv32a(name)%uint32(shardCount)) == shardID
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

func patchStatusIfChanged[T client.Object, S any](
	ctx context.Context,
	sc client.StatusClient,
	obj, orig T,
	curStatus, origStatus *S,
) error {
	if equality.Semantic.DeepEqual(curStatus, origStatus) {
		return nil
	}
	return sc.Status().Patch(ctx, obj, statusPatch(orig))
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

func namespaceQueueReservationPredicate() predicate.Predicate {
	inactiveChanged := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNQ, okOld := e.ObjectOld.(*v1.NamespaceQueue)
			newNQ, okNew := e.ObjectNew.(*v1.NamespaceQueue)
			if !okOld || !okNew {
				return true
			}
			return capacity.IsInactiveQueueForReservations(oldNQ) != capacity.IsInactiveQueueForReservations(newNQ)
		},
	}
	return predicate.Or(specOrDeletionPredicate, inactiveChanged)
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
func SetupManagerFieldIndexes(mgr ctrl.Manager, enabledControllers map[string]bool, kueue bool) error {
	return RegisterFieldIndexes(context.Background(), mgr.GetFieldIndexer(), enabledControllers, kueue)
}
