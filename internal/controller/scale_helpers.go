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

	annotationLastAppliedConfig = "kubectl.kubernetes.io/last-applied-configuration"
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
// hardware family declared in spec.guarantees.
func ExtractQueueGuaranteeFamilies(obj client.Object) []string {
	nq, ok := obj.(*v1.NamespaceQueue)
	if !ok || !nq.DeletionTimestamp.IsZero() || len(nq.Spec.Guarantees) == 0 {
		return nil
	}
	out := make([]string, 0, len(nq.Spec.Guarantees))
	for _, g := range nq.Spec.Guarantees {
		if g.GuaranteedGPUs <= 0 {
			continue
		}
		fam := naming.HardwareFamilyKey(g.GPUModel, g.RDMA)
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

// StripPodCacheTransform discards heavy unused Pod fields (envs, args, mounts,
// volumes, probes, annotations, statuses) while retaining the exact subset used
// by ResourcePool node slot & reclaimable-spot accounting.
func StripPodCacheTransform() toolscache.TransformFunc {
	return func(obj any) (any, error) {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			return obj, nil
		}
		var keptLabels map[string]string
		if qc, exists := pod.Labels[naming.LabelQueueClass]; exists {
			keptLabels = map[string]string{naming.LabelQueueClass: qc}
		}
		keepContainers := func(src []corev1.Container) []corev1.Container {
			if len(src) == 0 {
				return nil
			}
			dst := make([]corev1.Container, len(src))
			for i := range src {
				dst[i] = corev1.Container{
					Name:          src[i].Name,
					RestartPolicy: src[i].RestartPolicy,
					Resources:     src[i].Resources,
				}
			}
			return dst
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
			},
			Spec: corev1.PodSpec{
				NodeName:          pod.Spec.NodeName,
				PriorityClassName: pod.Spec.PriorityClassName,
				Priority:          pod.Spec.Priority,
				Overhead:          pod.Spec.Overhead,
				Resources:         pod.Spec.Resources,
				Containers:        keepContainers(pod.Spec.Containers),
				InitContainers:    keepContainers(pod.Spec.InitContainers),
			},
			Status: corev1.PodStatus{
				Phase: pod.Status.Phase,
			},
		}
		return pod, nil
	}
}

// StripNodeCacheTransform clears heavy Node status lists (Images, VolumesAttached,
// VolumesInUse, Addresses) plus ManagedFields and last-applied-configuration.
func StripNodeCacheTransform() toolscache.TransformFunc {
	base := StripManagerObjectTransform()
	return func(obj any) (any, error) {
		res, err := base(obj)
		if err != nil {
			return nil, err
		}
		node, ok := res.(*corev1.Node)
		if !ok {
			return res, nil
		}
		node.Status.Images = nil
		node.Status.VolumesAttached = nil
		node.Status.VolumesInUse = nil
		node.Status.Addresses = nil
		return node, nil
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
		concurrency = 4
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
