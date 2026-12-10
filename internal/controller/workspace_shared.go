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
	"bytes"
	"context"
	"fmt"
	"maps"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func (r *WorkspaceReconciler) updateSharedSourceWatchSets(cfg *platform.Config) {
	if cfg == nil {
		return
	}
	platformNS := r.platformNamespace()
	cmKeys := make(map[types.NamespacedName]struct{}, len(cfg.SharedResources.ConfigMaps))
	for _, ref := range cfg.SharedResources.ConfigMaps {
		if ref.Name != "" {
			cmKeys[types.NamespacedName{Namespace: ref.EffectiveNamespace(platformNS), Name: ref.Name}] = struct{}{}
		}
	}
	secKeys := make(map[types.NamespacedName]struct{}, len(cfg.SharedResources.Secrets))
	for _, ref := range cfg.SharedResources.Secrets {
		if ref.Name != "" {
			secKeys[types.NamespacedName{Namespace: ref.EffectiveNamespace(platformNS), Name: ref.Name}] = struct{}{}
		}
	}
	r.stateMu.Lock()
	r.sharedCMKeys = cmKeys
	r.sharedSecretKeys = secKeys
	r.stateMu.Unlock()
}

func (r *WorkspaceReconciler) isSharedSourceConfigMap(ns, name string) bool {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	_, ok := r.sharedCMKeys[types.NamespacedName{Namespace: ns, Name: name}]
	return ok
}

func (r *WorkspaceReconciler) isSharedSourceSecret(ns, name string) bool {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	_, ok := r.sharedSecretKeys[types.NamespacedName{Namespace: ns, Name: name}]
	return ok
}

func sharedResourceLabels(ws *v1.Workspace) map[string]string {
	lbls := workspaceLabels(ws)
	lbls[naming.LabelSharedResource] = valueTrue
	return lbls
}

func isManagedSharedResource(labels map[string]string, wsName string) bool {
	return labels[naming.LabelManagedBy] == naming.ManagedBy &&
		labels[naming.LabelWorkspace] == wsName &&
		labels[naming.LabelSharedResource] == valueTrue
}

func cloneByteMap(src map[string][]byte) map[string][]byte {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string][]byte, len(src))
	for k, v := range src {
		dst[k] = bytes.Clone(v)
	}
	return dst
}

func byteMapsEqual(a, b map[string][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		vb, ok := b[k]
		if !ok || !bytes.Equal(va, vb) {
			return false
		}
	}
	return true
}

func secretPayloadData(src *corev1.Secret) map[string][]byte {
	if len(src.Data) == 0 && len(src.StringData) == 0 {
		return nil
	}
	dst := cloneByteMap(src.Data)
	if len(src.StringData) > 0 {
		if dst == nil {
			dst = make(map[string][]byte, len(src.StringData))
		}
		for k, v := range src.StringData {
			dst[k] = []byte(v)
		}
	}
	return dst
}

func effectiveSecretType(t corev1.SecretType) corev1.SecretType {
	if t == "" {
		return corev1.SecretTypeOpaque
	}
	return t
}

func (r *WorkspaceReconciler) reconcileSharedResources(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string, hadShared bool,
) (time.Duration, error) {
	hasConfiguredCM := len(cfg.SharedResources.ConfigMaps) > 0
	hasConfiguredSec := len(cfg.SharedResources.Secrets) > 0
	if !hasConfiguredCM && !hasConfiguredSec && !hadShared {
		return 0, nil
	}
	if hasConfiguredCM || hadShared {
		desiredCMs, err := r.syncSharedConfigMaps(ctx, ws, cfg.SharedResources.ConfigMaps, ns)
		if err != nil {
			return 0, err
		}
		if err := r.pruneSharedConfigMaps(ctx, ws.Name, ns, desiredCMs); err != nil {
			return 0, err
		}
	}
	var requeue time.Duration
	if hasConfiguredSec || hadShared {
		var desiredSecrets map[string]struct{}
		var err error
		desiredSecrets, requeue, err = r.syncSharedSecrets(ctx, ws, cfg, cfg.SharedResources.Secrets, ns)
		if err != nil {
			return 0, err
		}
		if err := r.pruneSharedSecrets(ctx, ws.Name, ns, desiredSecrets); err != nil {
			return 0, err
		}
	}
	if !hasConfiguredCM && !hasConfiguredSec && hadShared {
		curNS := &corev1.Namespace{}
		if err := r.Get(ctx, types.NamespacedName{Name: ns}, curNS); err == nil {
			if patchErr := patchNamespaceLabelsAndAnnotations(ctx, r.Client, curNS, nil, map[string]string{
				naming.AnnotationHasSharedResources: "",
			}); patchErr != nil {
				return requeue, fmt.Errorf("clear shared resources annotation on Namespace %s: %w", ns, patchErr)
			}
		} else if !apierrors.IsNotFound(err) {
			return requeue, err
		}
	}
	return requeue, nil
}

func (r *WorkspaceReconciler) syncSharedConfigMaps(
	ctx context.Context, ws *v1.Workspace, refs []platform.SharedObjectRef, ns string,
) (map[string]struct{}, error) {
	log := logf.FromContext(ctx)
	reader := r.apiReader()
	platformNS := r.platformNamespace()
	desired := make(map[string]struct{}, len(refs))

	for _, ref := range refs {
		targetName := ref.EffectiveTargetName()
		if targetName == "" {
			continue
		}
		desired[targetName] = struct{}{}
		srcNS := ref.EffectiveNamespace(platformNS)
		src := &corev1.ConfigMap{}
		if err := reader.Get(ctx, types.NamespacedName{Namespace: srcNS, Name: ref.Name}, src); err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
				log.Info("Skipping unavailable shared ConfigMap", "workspace", ws.Name, "source", srcNS+"/"+ref.Name)
				recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonSharedResourceMissing, "SyncSharedResource",
					"Source ConfigMap %s/%s is unavailable", srcNS, ref.Name)
				continue
			}
			return desired, fmt.Errorf("get shared ConfigMap %s/%s: %w", srcNS, ref.Name, err)
		}

		labels := sharedResourceLabels(ws)
		data := maps.Clone(src.Data)
		binData := cloneByteMap(src.BinaryData)

		existing := &corev1.ConfigMap{}
		err := reader.Get(ctx, types.NamespacedName{Namespace: ns, Name: targetName}, existing)
		if apierrors.IsNotFound(err) {
			if createErr := r.Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: targetName, Namespace: ns, Labels: labels},
				Data:       data,
				BinaryData: binData,
			}); createErr != nil {
				return desired, fmt.Errorf("create shared ConfigMap %s/%s: %w", ns, targetName, createErr)
			}
			continue
		}
		if err != nil {
			return desired, err
		}
		if !isManagedSharedResource(existing.Labels, ws.Name) {
			log.Info("Skipping shared ConfigMap conflict with unmanaged object",
				"workspace", ws.Name, "namespace", ns, "configMap", targetName)
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonSharedResourceConflict, "SyncSharedResource",
				"ConfigMap %s/%s already exists and is not managed as a shared resource", ns, targetName)
			continue
		}
		if !maps.Equal(existing.Labels, labels) || !maps.Equal(existing.Data, data) || !byteMapsEqual(existing.BinaryData, binData) {
			existing.Labels = labels
			existing.Data = data
			existing.BinaryData = binData
			if updErr := r.Update(ctx, existing); updErr != nil {
				return desired, fmt.Errorf("update shared ConfigMap %s/%s: %w", ns, targetName, updErr)
			}
		}
	}
	return desired, nil
}

func (r *WorkspaceReconciler) syncSharedSecrets(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, refs []platform.SharedObjectRef, ns string,
) (map[string]struct{}, time.Duration, error) {
	log := logf.FromContext(ctx)
	reader := r.apiReader()
	platformNS := r.platformNamespace()
	desired := make(map[string]struct{}, len(refs))
	var blockedNames []string
	if cfg != nil {
		blockedNames = cfg.Security.BlockedSharedSecretNames
	}
	var requeue time.Duration

	for _, ref := range refs {
		targetName := ref.EffectiveTargetName()
		if targetName == "" {
			continue
		}
		desired[targetName] = struct{}{}
		srcNS := ref.EffectiveNamespace(platformNS)
		src := &corev1.Secret{}
		if err := reader.Get(ctx, types.NamespacedName{Namespace: srcNS, Name: ref.Name}, src); err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
				log.Info("Skipping unavailable shared Secret", "workspace", ws.Name, "source", srcNS+"/"+ref.Name)
				recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonSharedResourceMissing, "SyncSharedResource",
					"Source Secret %s/%s is unavailable", srcNS, ref.Name)
				continue
			}
			return desired, requeue, fmt.Errorf("get shared Secret %s/%s: %w", srcNS, ref.Name, err)
		}
		if blockErr := platform.ValidateSharedSecretSource(src, platformNS, blockedNames...); blockErr != nil {
			delete(desired, targetName)
			log.Info("Blocked unsafe shared Secret",
				"workspace", ws.Name, "source", srcNS+"/"+ref.Name, "reason", blockErr.Error())
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonSharedResourceBlocked, "SyncSharedResource",
				"Blocked mirroring Secret %s/%s: %s", srcNS, ref.Name, blockErr.Error())
			continue
		}

		labels := sharedResourceLabels(ws)
		var anns map[string]string
		if ref.AttachImagePullSecret {
			anns = map[string]string{annotationSharedAttachPullSecret: valueTrue}
		}
		data := secretPayloadData(src)
		secType := effectiveSecretType(src.Type)

		existing := &corev1.Secret{}
		err := reader.Get(ctx, types.NamespacedName{Namespace: ns, Name: targetName}, existing)
		wasAttached := false
		switch {
		case apierrors.IsNotFound(err):
			if createErr := r.Create(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: targetName, Namespace: ns, Labels: labels, Annotations: anns},
				Type:       secType,
				Data:       data,
			}); createErr != nil {
				return desired, requeue, fmt.Errorf("create shared Secret %s/%s: %w", ns, targetName, createErr)
			}
		case err != nil:
			return desired, requeue, err
		case !isManagedSharedResource(existing.Labels, ws.Name):
			log.Info("Skipping shared Secret conflict with unmanaged object",
				"workspace", ws.Name, "namespace", ns, "secret", targetName)
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonSharedResourceConflict, "SyncSharedResource",
				"Secret %s/%s already exists and is not managed as a shared resource", ns, targetName)
			continue
		default:
			wasAttached = existing.Annotations[annotationSharedAttachPullSecret] == valueTrue
			if effectiveSecretType(existing.Type) != secType {
				if delErr := client.IgnoreNotFound(r.Delete(ctx, existing)); delErr != nil {
					return desired, requeue, delErr
				}
				if createErr := r.Create(ctx, &corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: targetName, Namespace: ns, Labels: labels, Annotations: anns},
					Type:       secType,
					Data:       data,
				}); createErr != nil {
					return desired, requeue, fmt.Errorf("recreate shared Secret %s/%s: %w", ns, targetName, createErr)
				}
			} else if !maps.Equal(existing.Labels, labels) || !maps.Equal(existing.Annotations, anns) || !byteMapsEqual(existing.Data, data) {
				existing.Labels = labels
				existing.Annotations = anns
				existing.Data = data
				if updErr := r.Update(ctx, existing); updErr != nil {
					return desired, requeue, fmt.Errorf("update shared Secret %s/%s: %w", ns, targetName, updErr)
				}
			}
		}

		if ref.AttachImagePullSecret {
			saReq, saErr := ensureDefaultSAPullSecret(ctx, r.Client, reader, ns, targetName)
			if saErr != nil {
				return desired, requeue, fmt.Errorf("attach shared imagePullSecret %s/%s: %w", ns, targetName, saErr)
			}
			requeue = minPositiveDuration(requeue, saReq)
		} else if wasAttached {
			if rmErr := removeDefaultSAPullSecret(ctx, r.Client, reader, ns, targetName); rmErr != nil {
				return desired, requeue, fmt.Errorf("detach shared imagePullSecret %s/%s: %w", ns, targetName, rmErr)
			}
		}
	}
	return desired, requeue, nil
}

func (r *WorkspaceReconciler) pruneSharedConfigMaps(
	ctx context.Context, wsName, ns string, desired map[string]struct{},
) error {
	cmList := &corev1.ConfigMapList{}
	if err := r.apiReader().List(ctx, cmList,
		client.InNamespace(ns),
		client.MatchingLabels{
			naming.LabelManagedBy:      naming.ManagedBy,
			naming.LabelWorkspace:      wsName,
			naming.LabelSharedResource: valueTrue,
		},
	); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	for i := range cmList.Items {
		cm := &cmList.Items[i]
		if !isManagedSharedResource(cm.Labels, wsName) {
			continue
		}
		if _, keep := desired[cm.Name]; keep {
			continue
		}
		if err := client.IgnoreNotFound(r.Delete(ctx, cm)); err != nil {
			return err
		}
	}
	return nil
}

func (r *WorkspaceReconciler) pruneSharedSecrets(
	ctx context.Context, wsName, ns string, desired map[string]struct{},
) error {
	reader := r.apiReader()
	secList := &corev1.SecretList{}
	if err := reader.List(ctx, secList,
		client.InNamespace(ns),
		client.MatchingLabels{
			naming.LabelManagedBy:      naming.ManagedBy,
			naming.LabelWorkspace:      wsName,
			naming.LabelSharedResource: valueTrue,
		},
	); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	for i := range secList.Items {
		sec := &secList.Items[i]
		if !isManagedSharedResource(sec.Labels, wsName) {
			continue
		}
		if _, keep := desired[sec.Name]; keep {
			continue
		}
		if sec.Annotations[annotationSharedAttachPullSecret] == valueTrue {
			if err := removeDefaultSAPullSecret(ctx, r.Client, reader, ns, sec.Name); err != nil {
				return err
			}
		}
		if err := client.IgnoreNotFound(r.Delete(ctx, sec)); err != nil {
			return err
		}
	}
	return nil
}

func (r *WorkspaceReconciler) cleanupSharedResources(ctx context.Context, wsName, ns string) error {
	if err := r.pruneSharedConfigMaps(ctx, wsName, ns, nil); err != nil {
		return err
	}
	return r.pruneSharedSecrets(ctx, wsName, ns, nil)
}

func (r *WorkspaceReconciler) platformOrSharedConfigMapPredicate(platformNS string) predicate.Predicate {
	matches := func(o client.Object) bool {
		if o == nil || o.GetNamespace() != platformNS {
			return false
		}
		return o.GetName() == platform.ConfigMapName || r.isSharedSourceConfigMap(o.GetNamespace(), o.GetName())
	}
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return matches(e.Object) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return matches(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !matches(e.ObjectNew) && !matches(e.ObjectOld) {
				return false
			}
			oldCM, okOld := e.ObjectOld.(*corev1.ConfigMap)
			newCM, okNew := e.ObjectNew.(*corev1.ConfigMap)
			if !okOld || !okNew {
				return true
			}
			return !maps.Equal(oldCM.Data, newCM.Data) || !byteMapsEqual(oldCM.BinaryData, newCM.BinaryData)
		},
	}
}

func (r *WorkspaceReconciler) sharedSourceSecretPredicate(platformNS string) predicate.Predicate {
	matches := func(o client.Object) bool {
		return o != nil && o.GetNamespace() == platformNS && r.isSharedSourceSecret(o.GetNamespace(), o.GetName())
	}
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return matches(e.Object) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return matches(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !matches(e.ObjectNew) && !matches(e.ObjectOld) {
				return false
			}
			oldSec, okOld := e.ObjectOld.(*corev1.Secret)
			newSec, okNew := e.ObjectNew.(*corev1.Secret)
			if !okOld || !okNew {
				return true
			}
			return oldSec.Type != newSec.Type ||
				oldSec.Labels[naming.LabelShareable] != newSec.Labels[naming.LabelShareable] ||
				!byteMapsEqual(oldSec.Data, newSec.Data)
		},
	}
}

func (r *WorkspaceReconciler) sharedSourceSecretTypedPredicate(platformNS string) predicate.TypedPredicate[*corev1.Secret] {
	matches := func(s *corev1.Secret) bool {
		return s != nil && s.Namespace == platformNS && r.isSharedSourceSecret(s.Namespace, s.Name)
	}
	return predicate.TypedFuncs[*corev1.Secret]{
		CreateFunc:  func(e event.TypedCreateEvent[*corev1.Secret]) bool { return matches(e.Object) },
		DeleteFunc:  func(e event.TypedDeleteEvent[*corev1.Secret]) bool { return matches(e.Object) },
		GenericFunc: func(event.TypedGenericEvent[*corev1.Secret]) bool { return false },
		UpdateFunc: func(e event.TypedUpdateEvent[*corev1.Secret]) bool {
			if !matches(e.ObjectNew) && !matches(e.ObjectOld) {
				return false
			}
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return true
			}
			return e.ObjectOld.Type != e.ObjectNew.Type ||
				e.ObjectOld.Labels[naming.LabelShareable] != e.ObjectNew.Labels[naming.LabelShareable] ||
				!byteMapsEqual(e.ObjectOld.Data, e.ObjectNew.Data)
		},
	}
}
