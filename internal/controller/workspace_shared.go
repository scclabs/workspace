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
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

type sharedSourceWatchSets struct {
	mu         sync.Mutex
	cmKeys     map[types.NamespacedName]struct{}
	secretKeys map[types.NamespacedName]struct{}
}

func (w *sharedSourceWatchSets) update(cfg *platform.Config, platformNS string) {
	if cfg == nil {
		return
	}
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
	w.mu.Lock()
	w.cmKeys = cmKeys
	w.secretKeys = secKeys
	w.mu.Unlock()
}

func (w *sharedSourceWatchSets) hasConfigMap(ns, name string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, ok := w.cmKeys[types.NamespacedName{Namespace: ns, Name: name}]
	return ok
}

func (w *sharedSourceWatchSets) hasSecret(ns, name string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, ok := w.secretKeys[types.NamespacedName{Namespace: ns, Name: name}]
	return ok
}

func (w *sharedSourceWatchSets) platformOrSharedConfigMapPredicate(platformNS string) predicate.Predicate {
	matches := func(o client.Object) bool {
		if o == nil || o.GetNamespace() != platformNS {
			return false
		}
		return o.GetName() == platform.ConfigMapName || w.hasConfigMap(o.GetNamespace(), o.GetName())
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
			return !maps.Equal(oldCM.Data, newCM.Data) || !byteMapEqual(oldCM.BinaryData, newCM.BinaryData)
		},
	}
}

func (w *sharedSourceWatchSets) sharedSourceSecretPredicate(platformNS string) predicate.Predicate {
	matches := func(o client.Object) bool {
		return o != nil && o.GetNamespace() == platformNS && w.hasSecret(o.GetNamespace(), o.GetName())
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
				!byteMapEqual(oldSec.Data, newSec.Data)
		},
	}
}

func (w *sharedSourceWatchSets) sharedSourceSecretTypedPredicate(platformNS string) predicate.TypedPredicate[*corev1.Secret] {
	matches := func(s *corev1.Secret) bool {
		return s != nil && s.Namespace == platformNS && w.hasSecret(s.Namespace, s.Name)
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
				!byteMapEqual(e.ObjectOld.Data, e.ObjectNew.Data)
		},
	}
}

func syncSharedLabels(wsName, shardLabel string) map[string]string {
	lbls := map[string]string{
		naming.LabelManagedBy:      naming.ManagedBy,
		naming.LabelSharedResource: valueTrue,
	}
	if wsName != "" {
		lbls[naming.LabelWorkspace] = wsName
	}
	if shardLabel != "" {
		lbls[naming.LabelShard] = shardLabel
	}
	return lbls
}

func isSyncManagedSharedResource(labels map[string]string, wsName string) bool {
	if labels[naming.LabelManagedBy] != naming.ManagedBy || labels[naming.LabelSharedResource] != valueTrue {
		return false
	}
	if wsName != "" {
		return labels[naming.LabelWorkspace] == wsName
	}
	return labels[naming.LabelWorkspace] == ""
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

// ensureCSIMaskConfigMapsForNS provisions immutable empty-file ConfigMaps declared in
// cfg.Storage.CSIConfigMasks (used by PodMutator to mask sensitive CSI driver
// config files inside tenant containers). Uses cached ConfigMap reads via c.
func ensureCSIMaskConfigMapsForNS(
	ctx context.Context, c client.Client, cfg *platform.Config, ns, wsName, shardLabel string,
) error {
	if cfg == nil || len(cfg.Storage.CSIConfigMasks) == 0 {
		return nil
	}
	byName := make(map[string]map[string]string, len(cfg.Storage.CSIConfigMasks))
	order := make([]string, 0, len(cfg.Storage.CSIConfigMasks))
	for _, rule := range cfg.Storage.CSIConfigMasks {
		cmName := strings.TrimSpace(rule.ConfigMapName)
		if cmName == "" {
			continue
		}
		maskFile := strings.TrimSpace(rule.MaskFileName)
		if maskFile == "" {
			maskFile = "empty"
		}
		if _, ok := byName[cmName]; !ok {
			byName[cmName] = map[string]string{}
			order = append(order, cmName)
		}
		byName[cmName][maskFile] = ""
	}
	immutable := true
	lbls := map[string]string{naming.LabelManagedBy: naming.ManagedBy}
	if wsName != "" {
		lbls[naming.LabelWorkspace] = wsName
	}
	if shardLabel != "" {
		lbls[naming.LabelShard] = shardLabel
	}
	for _, cmName := range order {
		cm := &corev1.ConfigMap{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
			ObjectMeta: metav1.ObjectMeta{
				Name:      cmName,
				Namespace: ns,
				Labels:    lbls,
			},
			Immutable: &immutable,
			Data:      byName[cmName],
		}
		if _, err := applyIfChanged(ctx, c, cm); err != nil {
			return fmt.Errorf("apply CSI mask ConfigMap %s/%s: %w", ns, cmName, err)
		}
	}
	return nil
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

// sharedResourceSyncer mirrors platform ConfigMaps and shareable Secrets into a
// target namespace, using cached reads for objects already present in the manager
// or shared-secret caches (platform ConfigMaps, shareable Secrets, and managed
// destination Secrets) to avoid uncached API server reads on every reconcile.
type sharedResourceSyncer struct {
	client            client.Client
	apiReader         client.Reader
	sharedSecretCache cache.Cache
	recorder          events.EventRecorder
	platformNamespace string
}

func (s *sharedResourceSyncer) uncachedReader() client.Reader {
	if s.apiReader != nil {
		return s.apiReader
	}
	return s.client
}

func (s *sharedResourceSyncer) sourceConfigMapReader(srcNS string) client.Reader {
	if srcNS == s.platformNamespace {
		return s.client
	}
	return s.uncachedReader()
}

func (s *sharedResourceSyncer) getSourceSecret(
	ctx context.Context, srcNS, name string, dst *corev1.Secret,
) error {
	key := types.NamespacedName{Namespace: srcNS, Name: name}
	if srcNS == s.platformNamespace && s.sharedSecretCache != nil {
		err := s.sharedSecretCache.Get(ctx, key, dst)
		if err == nil || !apierrors.IsNotFound(err) {
			return err
		}
		// Fall through on NotFound so non-shareable secrets still surface a
		// clear blocked-secret diagnostic instead of looking missing.
	}
	return s.uncachedReader().Get(ctx, key, dst)
}

func (s *sharedResourceSyncer) syncConfigMaps(
	ctx context.Context, eventObj client.Object, nsName, wsName, shardLabel string, refs []platform.SharedObjectRef,
) (map[string]struct{}, error) {
	log := logf.FromContext(ctx)
	desired := make(map[string]struct{}, len(refs))

	for _, ref := range refs {
		targetName := ref.EffectiveTargetName()
		if targetName == "" {
			continue
		}
		desired[targetName] = struct{}{}
		srcNS := ref.EffectiveNamespace(s.platformNamespace)
		src := &corev1.ConfigMap{}
		if err := s.sourceConfigMapReader(srcNS).Get(ctx, types.NamespacedName{Namespace: srcNS, Name: ref.Name}, src); err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
				log.Info("Skipping unavailable shared ConfigMap", "namespace", nsName, "source", srcNS+"/"+ref.Name)
				recordEventf(s.recorder, eventObj, corev1.EventTypeWarning, reasonSharedResourceMissing, "SyncSharedResource",
					"Source ConfigMap %s/%s is unavailable", srcNS, ref.Name)
				continue
			}
			return desired, fmt.Errorf("get shared ConfigMap %s/%s: %w", srcNS, ref.Name, err)
		}

		lbls := syncSharedLabels(wsName, shardLabel)
		data := maps.Clone(src.Data)
		binData := cloneByteMap(src.BinaryData)

		// Managed ConfigMaps are cached by LabelManagedBy=workspace (P1), avoiding uncached API reads.
		existing := &corev1.ConfigMap{}
		err := s.client.Get(ctx, types.NamespacedName{Namespace: nsName, Name: targetName}, existing)
		if apierrors.IsNotFound(err) {
			createErr := s.client.Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: targetName, Namespace: nsName, Labels: lbls},
				Data:       data,
				BinaryData: binData,
			})
			if apierrors.IsAlreadyExists(createErr) {
				log.Info("Skipping shared ConfigMap conflict with unmanaged object",
					"namespace", nsName, "configMap", targetName)
				recordEventf(s.recorder, eventObj, corev1.EventTypeWarning, reasonSharedResourceConflict, "SyncSharedResource",
					"ConfigMap %s/%s already exists and is not managed as a shared resource", nsName, targetName)
				continue
			}
			if createErr != nil {
				return desired, fmt.Errorf("create shared ConfigMap %s/%s: %w", nsName, targetName, createErr)
			}
			continue
		}
		if err != nil {
			return desired, err
		}
		if !isSyncManagedSharedResource(existing.Labels, wsName) {
			log.Info("Skipping shared ConfigMap conflict with unmanaged object",
				"namespace", nsName, "configMap", targetName)
			recordEventf(s.recorder, eventObj, corev1.EventTypeWarning, reasonSharedResourceConflict, "SyncSharedResource",
				"ConfigMap %s/%s already exists and is not managed as a shared resource", nsName, targetName)
			continue
		}
		if !maps.Equal(existing.Labels, lbls) || !maps.Equal(existing.Data, data) || !byteMapEqual(existing.BinaryData, binData) {
			existing.Labels = lbls
			existing.Data = data
			existing.BinaryData = binData
			if updErr := s.client.Update(ctx, existing); updErr != nil {
				return desired, fmt.Errorf("update shared ConfigMap %s/%s: %w", nsName, targetName, updErr)
			}
		}
	}
	return desired, nil
}

func (s *sharedResourceSyncer) syncSecrets(
	ctx context.Context, eventObj client.Object, nsName, wsName, shardLabel string, cfg *platform.Config, refs []platform.SharedObjectRef,
) (map[string]struct{}, time.Duration, error) {
	log := logf.FromContext(ctx)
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
		srcNS := ref.EffectiveNamespace(s.platformNamespace)
		src := &corev1.Secret{}
		if err := s.getSourceSecret(ctx, srcNS, ref.Name, src); err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
				log.Info("Skipping unavailable shared Secret", "namespace", nsName, "source", srcNS+"/"+ref.Name)
				recordEventf(s.recorder, eventObj, corev1.EventTypeWarning, reasonSharedResourceMissing, "SyncSharedResource",
					"Source Secret %s/%s is unavailable", srcNS, ref.Name)
				continue
			}
			return desired, requeue, fmt.Errorf("get shared Secret %s/%s: %w", srcNS, ref.Name, err)
		}
		if blockErr := platform.ValidateSharedSecretSource(src, s.platformNamespace, blockedNames...); blockErr != nil {
			delete(desired, targetName)
			log.Info("Blocked unsafe shared Secret",
				"namespace", nsName, "source", srcNS+"/"+ref.Name, "reason", blockErr.Error())
			recordEventf(s.recorder, eventObj, corev1.EventTypeWarning, reasonSharedResourceBlocked, "SyncSharedResource",
				"Blocked mirroring Secret %s/%s: %s", srcNS, ref.Name, blockErr.Error())
			continue
		}

		lbls := syncSharedLabels(wsName, shardLabel)
		var anns map[string]string
		if ref.AttachImagePullSecret {
			anns = map[string]string{annotationSharedAttachPullSecret: valueTrue}
		}
		data := secretPayloadData(src)
		secType := effectiveSecretType(src.Type)

		// Managed Secrets are in the manager cache, so check cache first.
		existing := &corev1.Secret{}
		err := s.client.Get(ctx, types.NamespacedName{Namespace: nsName, Name: targetName}, existing)
		wasAttached := false
		switch {
		case apierrors.IsNotFound(err):
			createErr := s.client.Create(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: targetName, Namespace: nsName, Labels: lbls, Annotations: anns},
				Type:       secType,
				Data:       data,
			})
			if apierrors.IsAlreadyExists(createErr) {
				// An unmanaged Secret with the same name exists outside the managed-by cache.
				log.Info("Skipping shared Secret conflict with unmanaged object",
					"namespace", nsName, "secret", targetName)
				recordEventf(s.recorder, eventObj, corev1.EventTypeWarning, reasonSharedResourceConflict, "SyncSharedResource",
					"Secret %s/%s already exists and is not managed as a shared resource", nsName, targetName)
				continue
			}
			if createErr != nil {
				return desired, requeue, fmt.Errorf("create shared Secret %s/%s: %w", nsName, targetName, createErr)
			}
		case err != nil:
			return desired, requeue, err
		case !isSyncManagedSharedResource(existing.Labels, wsName):
			log.Info("Skipping shared Secret conflict with unmanaged object",
				"namespace", nsName, "secret", targetName)
			recordEventf(s.recorder, eventObj, corev1.EventTypeWarning, reasonSharedResourceConflict, "SyncSharedResource",
				"Secret %s/%s already exists and is not managed as a shared resource", nsName, targetName)
			continue
		default:
			wasAttached = existing.Annotations[annotationSharedAttachPullSecret] == valueTrue
			if effectiveSecretType(existing.Type) != secType {
				if delErr := client.IgnoreNotFound(s.client.Delete(ctx, existing)); delErr != nil {
					return desired, requeue, delErr
				}
				if createErr := s.client.Create(ctx, &corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: targetName, Namespace: nsName, Labels: lbls, Annotations: anns},
					Type:       secType,
					Data:       data,
				}); createErr != nil {
					return desired, requeue, fmt.Errorf("recreate shared Secret %s/%s: %w", nsName, targetName, createErr)
				}
			} else if !maps.Equal(existing.Labels, lbls) || !maps.Equal(existing.Annotations, anns) || !byteMapEqual(existing.Data, data) {
				existing.Labels = lbls
				existing.Annotations = anns
				existing.Data = data
				if updErr := s.client.Update(ctx, existing); updErr != nil {
					return desired, requeue, fmt.Errorf("update shared Secret %s/%s: %w", nsName, targetName, updErr)
				}
			}
		}

		if ref.AttachImagePullSecret {
			saReq, saErr := ensureDefaultSAPullSecret(ctx, s.client, s.client, nsName, targetName)
			if saErr != nil {
				return desired, requeue, fmt.Errorf("attach shared imagePullSecret %s/%s: %w", nsName, targetName, saErr)
			}
			requeue = minPositiveDuration(requeue, saReq)
		} else if wasAttached {
			if rmErr := removeDefaultSAPullSecret(ctx, s.client, s.client, nsName, targetName); rmErr != nil {
				return desired, requeue, fmt.Errorf("detach shared imagePullSecret %s/%s: %w", nsName, targetName, rmErr)
			}
		}
	}
	return desired, requeue, nil
}

func (s *sharedResourceSyncer) pruneConfigMaps(
	ctx context.Context, nsName, wsName string, desired map[string]struct{},
) error {
	match := client.MatchingLabels{
		naming.LabelManagedBy:      naming.ManagedBy,
		naming.LabelSharedResource: valueTrue,
	}
	if wsName != "" {
		match[naming.LabelWorkspace] = wsName
	}
	cmList := &corev1.ConfigMapList{}
	// Managed ConfigMaps are cached by LabelManagedBy=workspace (P1).
	if err := s.client.List(ctx, cmList, client.InNamespace(nsName), match); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	for i := range cmList.Items {
		cm := &cmList.Items[i]
		if !isSyncManagedSharedResource(cm.Labels, wsName) {
			continue
		}
		if _, keep := desired[cm.Name]; keep {
			continue
		}
		if err := client.IgnoreNotFound(s.client.Delete(ctx, cm)); err != nil {
			return err
		}
	}
	return nil
}

func (s *sharedResourceSyncer) pruneSecrets(
	ctx context.Context, nsName, wsName string, desired map[string]struct{},
) error {
	match := client.MatchingLabels{
		naming.LabelManagedBy:      naming.ManagedBy,
		naming.LabelSharedResource: valueTrue,
	}
	if wsName != "" {
		match[naming.LabelWorkspace] = wsName
	}
	secList := &corev1.SecretList{}
	// Managed Secrets are cached by LabelManagedBy=workspace.
	if err := s.client.List(ctx, secList, client.InNamespace(nsName), match); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	for i := range secList.Items {
		sec := &secList.Items[i]
		if !isSyncManagedSharedResource(sec.Labels, wsName) {
			continue
		}
		if _, keep := desired[sec.Name]; keep {
			continue
		}
		if sec.Annotations[annotationSharedAttachPullSecret] == valueTrue {
			if err := removeDefaultSAPullSecret(ctx, s.client, s.client, nsName, sec.Name); err != nil {
				return err
			}
		}
		if err := client.IgnoreNotFound(s.client.Delete(ctx, sec)); err != nil {
			return err
		}
	}
	return nil
}

func (s *sharedResourceSyncer) cleanup(ctx context.Context, nsName, wsName string) error {
	if err := s.pruneConfigMaps(ctx, nsName, wsName, nil); err != nil {
		return err
	}
	return s.pruneSecrets(ctx, nsName, wsName, nil)
}

func (r *WorkspaceReconciler) sharedSyncer() sharedResourceSyncer {
	return sharedResourceSyncer{
		client:            r.Client,
		apiReader:         r.APIReader,
		sharedSecretCache: r.SharedSecretCache,
		recorder:          r.Recorder,
		platformNamespace: r.platformNamespace(),
	}
}

func (r *WorkspaceReconciler) updateSharedSourceWatchSets(cfg *platform.Config) {
	r.sharedWatchSets.update(cfg, r.platformNamespace())
}

func (r *WorkspaceReconciler) reconcileSharedResources(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string, hadShared bool,
) (time.Duration, error) {
	hasConfiguredCM := len(cfg.SharedResources.ConfigMaps) > 0
	hasConfiguredSec := len(cfg.SharedResources.Secrets) > 0
	if !hasConfiguredCM && !hasConfiguredSec && !hadShared {
		return 0, nil
	}
	syncer := r.sharedSyncer()
	shardLabel := ShardLabelValue(ws.Name, r.ShardCount)
	if hasConfiguredCM || hadShared {
		desiredCMs, err := syncer.syncConfigMaps(ctx, ws, ns, ws.Name, shardLabel, cfg.SharedResources.ConfigMaps)
		if err != nil {
			return 0, err
		}
		if err := syncer.pruneConfigMaps(ctx, ns, ws.Name, desiredCMs); err != nil {
			return 0, err
		}
	}
	var requeue time.Duration
	if hasConfiguredSec || hadShared {
		var desiredSecrets map[string]struct{}
		var err error
		desiredSecrets, requeue, err = syncer.syncSecrets(ctx, ws, ns, ws.Name, shardLabel, cfg, cfg.SharedResources.Secrets)
		if err != nil {
			return 0, err
		}
		if err := syncer.pruneSecrets(ctx, ns, ws.Name, desiredSecrets); err != nil {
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

func (r *WorkspaceReconciler) cleanupSharedResources(ctx context.Context, wsName, ns string) error {
	syncer := r.sharedSyncer()
	return syncer.cleanup(ctx, ns, wsName)
}

func (r *WorkspaceReconciler) platformOrSharedConfigMapPredicate(platformNS string) predicate.Predicate {
	return r.sharedWatchSets.platformOrSharedConfigMapPredicate(platformNS)
}

func (r *WorkspaceReconciler) sharedSourceSecretPredicate(platformNS string) predicate.Predicate {
	return r.sharedWatchSets.sharedSourceSecretPredicate(platformNS)
}

func (r *WorkspaceReconciler) sharedSourceSecretTypedPredicate(platformNS string) predicate.TypedPredicate[*corev1.Secret] {
	return r.sharedWatchSets.sharedSourceSecretTypedPredicate(platformNS)
}
