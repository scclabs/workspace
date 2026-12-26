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
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

type sharedSourceWatchSets struct {
	lastCfgHash atomic.Uint64
	mu          sync.RWMutex
	cmKeys      map[types.NamespacedName]struct{}
	secretKeys  map[types.NamespacedName]struct{}
}

func (w *sharedSourceWatchSets) update(cfg *platform.Config, platformNS string) {
	if cfg == nil {
		return
	}
	h := cfg.ConfigHash()
	if h != 0 && w.lastCfgHash.Load() == h {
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
	w.lastCfgHash.Store(h)
	w.mu.Unlock()
}

func (w *sharedSourceWatchSets) hasConfigMap(ns, name string) bool {
	w.mu.RLock()
	_, ok := w.cmKeys[types.NamespacedName{Namespace: ns, Name: name}]
	w.mu.RUnlock()
	return ok
}

func (w *sharedSourceWatchSets) hasSecret(ns, name string) bool {
	w.mu.RLock()
	_, ok := w.secretKeys[types.NamespacedName{Namespace: ns, Name: name}]
	w.mu.RUnlock()
	return ok
}

const crossNSSharedResyncInterval = 2 * time.Minute

func hasCrossNamespaceSharedRefs(cfg *platform.Config, platformNS string, secretSyncEnabled bool) bool {
	if cfg == nil {
		return false
	}
	for _, ref := range cfg.SharedResources.ConfigMaps {
		if ref.Name != "" && ref.EffectiveNamespace(platformNS) != platformNS {
			return true
		}
	}
	if secretSyncEnabled {
		for _, ref := range cfg.SharedResources.Secrets {
			if ref.Name != "" && ref.EffectiveNamespace(platformNS) != platformNS {
				return true
			}
		}
	}
	return false
}

func (w *sharedSourceWatchSets) platformOrSharedConfigMapPredicate(platformNS string) predicate.Predicate {
	matches := func(o client.Object) bool {
		if o == nil {
			return false
		}
		if o.GetNamespace() == platformNS && o.GetName() == platform.ConfigMapName {
			return true
		}
		return w.hasConfigMap(o.GetNamespace(), o.GetName())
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

func (w *sharedSourceWatchSets) sharedSourceSecretPredicate(_ string) predicate.Predicate {
	matches := func(o client.Object) bool {
		return o != nil && w.hasSecret(o.GetNamespace(), o.GetName())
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
		// Allow adopting/pruning pre-existing standalone shared resources (LabelWorkspace=="")
		// inside a Workspace-owned namespace without conflicting.
		return labels[naming.LabelWorkspace] == wsName || labels[naming.LabelWorkspace] == ""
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
// config files inside tenant containers) and prunes stale CSI mask ConfigMaps no
// longer referenced by cfg. Uses cached ConfigMap reads via c.
func ensureCSIMaskConfigMapsForNS(
	ctx context.Context, c client.Client, cfg *platform.Config, ns, wsName, shardLabel string,
) error {
	var masks []platform.CSIConfigMaskRule
	if cfg != nil {
		masks = cfg.Storage.CSIConfigMasks
	}
	byName := make(map[string]map[string]string, len(masks))
	order := make([]string, 0, len(masks))
	for _, rule := range masks {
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
	lbls := map[string]string{
		naming.LabelManagedBy:     naming.ManagedBy,
		naming.LabelCSIConfigMask: valueTrue,
	}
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
		// BUG-20: Updating Data on an existing Immutable ConfigMap via SSA fails with
		// 422 Forbidden ("field is immutable"). Delete and recreate cleanly when data drifts.
		existing := &corev1.ConfigMap{}
		if getErr := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: cmName}, existing); getErr == nil {
			if existing.Immutable != nil && *existing.Immutable && !maps.Equal(existing.Data, cm.Data) {
				if delErr := client.IgnoreNotFound(c.Delete(ctx, existing)); delErr != nil {
					return fmt.Errorf("delete stale immutable CSI mask ConfigMap %s/%s: %w", ns, cmName, delErr)
				}
				if createErr := c.Create(ctx, cm); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
					return fmt.Errorf("recreate CSI mask ConfigMap %s/%s: %w", ns, cmName, createErr)
				}
				continue
			}
		}
		if _, err := applyIfChanged(ctx, c, cm); err != nil {
			return fmt.Errorf("apply CSI mask ConfigMap %s/%s: %w", ns, cmName, err)
		}
	}
	return pruneCSIMaskConfigMapsForNS(ctx, c, ns, wsName, byName)
}

func pruneCSIMaskConfigMapsForNS(
	ctx context.Context, c client.Client, ns, wsName string, desired map[string]map[string]string,
) error {
	cmList := &corev1.ConfigMapList{}
	if err := c.List(ctx, cmList, client.InNamespace(ns), client.MatchingLabels{
		naming.LabelManagedBy:     naming.ManagedBy,
		naming.LabelCSIConfigMask: valueTrue,
	}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	for i := range cmList.Items {
		cm := &cmList.Items[i]
		if wsName != "" {
			if cm.Labels[naming.LabelWorkspace] != wsName && cm.Labels[naming.LabelWorkspace] != "" {
				continue
			}
		} else if cm.Labels[naming.LabelWorkspace] != "" {
			continue
		}
		if _, keep := desired[cm.Name]; keep {
			continue
		}
		if err := client.IgnoreNotFound(c.Delete(ctx, cm)); err != nil {
			return err
		}
	}
	return nil
}

func cleanupCSIMaskConfigMapsForNS(ctx context.Context, c client.Client, ns, wsName string) error {
	return pruneCSIMaskConfigMapsForNS(ctx, c, ns, wsName, nil)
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

const sharedSourceNegCacheTTL = 30 * time.Second

type sharedSourceNegEntry struct {
	err       error
	expiresAt time.Time
}

type sharedSourceNegativeCache struct {
	mu      sync.RWMutex
	entries map[string]sharedSourceNegEntry
	sf      singleflight.Group
}

func (c *sharedSourceNegativeCache) lookup(key string, now time.Time) (error, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.RLock()
	e, ok := c.entries[key]
	c.mu.RUnlock()
	if !ok || !now.Before(e.expiresAt) {
		return nil, false
	}
	return e.err, true
}

func (c *sharedSourceNegativeCache) store(key string, err error, now time.Time) {
	if c == nil || err == nil {
		return
	}
	c.mu.Lock()
	if c.entries == nil {
		c.entries = make(map[string]sharedSourceNegEntry, 16)
	}
	if len(c.entries) >= 1024 {
		clear(c.entries)
	}
	c.entries[key] = sharedSourceNegEntry{err: err, expiresAt: now.Add(sharedSourceNegCacheTTL)}
	c.mu.Unlock()
}

func (c *sharedSourceNegativeCache) invalidateAll() {
	if c == nil {
		return
	}
	c.mu.Lock()
	clear(c.entries)
	c.mu.Unlock()
}

// sharedResourceSyncer mirrors platform ConfigMaps and shareable Secrets into a
// target namespace, using cached reads for objects already present in the manager
// cache (platform ConfigMaps, shareable Secrets, and managed destination objects)
// plus singleflight + 30s negative caching for missing external sources (PERF-02).
type sharedResourceSyncer struct {
	client             client.Client
	apiReader          client.Reader
	negCache           *sharedSourceNegativeCache
	recorder           events.EventRecorder
	platformNamespace  string
	secretSyncDisabled bool
}

func (s *sharedResourceSyncer) uncachedReader() client.Reader {
	if s.apiReader != nil {
		return s.apiReader
	}
	return s.client
}

func (s *sharedResourceSyncer) getSourceConfigMap(
	ctx context.Context, srcNS, name string, dst *corev1.ConfigMap,
) error {
	key := types.NamespacedName{Namespace: srcNS, Name: name}
	if srcNS == s.platformNamespace {
		return s.client.Get(ctx, key, dst)
	}
	negKey := "cm:" + srcNS + "/" + name
	if err, hit := s.negCache.lookup(negKey, time.Now()); hit {
		return err
	}
	err := s.uncachedReader().Get(ctx, key, dst)
	if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
		s.negCache.store(negKey, err, time.Now())
	}
	return err
}

func (s *sharedResourceSyncer) getSourceSecret(
	ctx context.Context, srcNS, name string, dst *corev1.Secret,
) error {
	key := types.NamespacedName{Namespace: srcNS, Name: name}
	if srcNS == s.platformNamespace {
		cachedErr := s.client.Get(ctx, key, dst)
		if cachedErr == nil || !apierrors.IsNotFound(cachedErr) {
			return cachedErr
		}
		// Fall through on NotFound (with 30s singleflight negative cache) so
		// unshared/blocked secrets still emit a clear diagnostic without storming apiserver.
	}
	negKey := "sec:" + srcNS + "/" + name
	now := time.Now()
	if err, hit := s.negCache.lookup(negKey, now); hit {
		return err
	}
	fetch := func() (*corev1.Secret, error) {
		fetched := &corev1.Secret{}
		if err := s.uncachedReader().Get(ctx, key, fetched); err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
				s.negCache.store(negKey, err, time.Now())
			}
			return nil, err
		}
		return fetched, nil
	}
	var fetched *corev1.Secret
	var err error
	if s.negCache != nil {
		v, sfErr, _ := s.negCache.sf.Do(negKey, func() (any, error) {
			return fetch()
		})
		if sfErr != nil {
			return sfErr
		}
		fetched = v.(*corev1.Secret)
	} else {
		fetched, err = fetch()
		if err != nil {
			return err
		}
	}
	fetched.DeepCopyInto(dst)
	return nil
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
		if err := s.getSourceConfigMap(ctx, srcNS, ref.Name, src); err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
				// SEC-18: Remove from desired so deleted/revoked source ConfigMaps
				// are pruned from tenant namespaces rather than retained indefinitely.
				delete(desired, targetName)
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
			if createErr == nil {
				continue
			}
			if !apierrors.IsAlreadyExists(createErr) {
				return desired, fmt.Errorf("create shared ConfigMap %s/%s: %w", nsName, targetName, createErr)
			}
			// Re-read via uncached APIReader on AlreadyExists to repair stale LabelShard/LabelWorkspace
			// on objects hidden from a shard-filtered cache instead of flagging false conflicts.
			existing = &corev1.ConfigMap{}
			if getErr := s.uncachedReader().Get(ctx, types.NamespacedName{Namespace: nsName, Name: targetName}, existing); getErr != nil {
				if apierrors.IsNotFound(getErr) {
					continue
				}
				return desired, getErr
			}
		} else if err != nil {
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
	if s.secretSyncDisabled {
		if len(refs) > 0 {
			log.Info("Skipping shared Secret mirroring because --enable-shared-secret-sync is disabled",
				"namespace", nsName, "configuredSecrets", len(refs))
			recordEventf(s.recorder, eventObj, corev1.EventTypeWarning, reasonSharedResourceBlocked, "SyncSharedResource",
				"Shared Secret sync is disabled (--enable-shared-secret-sync=false); enable sync.secrets.enabled=true to mirror %d Secret(s)", len(refs))
		}
		return desired, 0, nil
	}
	var blockedNames, reservedPrefixes []string
	if cfg != nil {
		blockedNames = cfg.Security.BlockedSharedSecretNames
		reservedPrefixes = cfg.Security.ReservedSecretPrefixes
	}
	var addPullSecrets, removePullSecrets []string

	for _, ref := range refs {
		targetName := ref.EffectiveTargetName()
		if targetName == "" {
			continue
		}
		desired[targetName] = struct{}{}
		keep, attach, err := s.syncSingleSecret(
			ctx, eventObj, nsName, wsName, shardLabel, ref, targetName, blockedNames, reservedPrefixes,
		)
		if err != nil {
			return desired, 0, err
		}
		if !keep {
			delete(desired, targetName)
			continue
		}
		if attach {
			addPullSecrets = append(addPullSecrets, targetName)
		}
	}
	requeue, saErr := syncDefaultSAPullSecrets(ctx, s.client, s.uncachedReader(), nsName, addPullSecrets, removePullSecrets)
	if saErr != nil {
		return desired, 0, fmt.Errorf("sync shared imagePullSecrets on default ServiceAccount in %s: %w", nsName, saErr)
	}
	return desired, requeue, nil
}

func (s *sharedResourceSyncer) syncSingleSecret(
	ctx context.Context,
	eventObj client.Object,
	nsName, wsName, shardLabel string,
	ref platform.SharedObjectRef,
	targetName string,
	blockedNames, reservedPrefixes []string,
) (keep bool, attachPullSecret bool, err error) {
	log := logf.FromContext(ctx)
	srcNS := ref.EffectiveNamespace(s.platformNamespace)
	src := &corev1.Secret{}
	if err := s.getSourceSecret(ctx, srcNS, ref.Name, src); err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
			// SEC-18: Remove from desired so deleted or revoked source Secrets are
			// pruned from tenant namespaces instead of lingering indefinitely.
			log.Info("Skipping unavailable shared Secret", "namespace", nsName, "source", srcNS+"/"+ref.Name)
			recordEventf(s.recorder, eventObj, corev1.EventTypeWarning, reasonSharedResourceMissing, "SyncSharedResource",
				"Source Secret %s/%s is unavailable", srcNS, ref.Name)
			return false, false, nil
		}
		return false, false, fmt.Errorf("get shared Secret %s/%s: %w", srcNS, ref.Name, err)
	}
	if blockErr := platform.ValidateSharedSecretSourceWithPrefixes(src, s.platformNamespace, blockedNames, reservedPrefixes); blockErr != nil {
		log.Info("Blocked unsafe shared Secret",
			"namespace", nsName, "source", srcNS+"/"+ref.Name, "reason", blockErr.Error())
		recordEventf(s.recorder, eventObj, corev1.EventTypeWarning, reasonSharedResourceBlocked, "SyncSharedResource",
			"Blocked mirroring Secret %s/%s: %s", srcNS, ref.Name, blockErr.Error())
		return false, false, nil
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
	getErr := s.client.Get(ctx, types.NamespacedName{Namespace: nsName, Name: targetName}, existing)
	if apierrors.IsNotFound(getErr) {
		createErr := s.client.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: targetName, Namespace: nsName, Labels: lbls, Annotations: anns},
			Type:       secType,
			Data:       data,
		})
		if createErr == nil {
			return true, ref.AttachImagePullSecret, nil
		}
		if !apierrors.IsAlreadyExists(createErr) {
			return true, false, fmt.Errorf("create shared Secret %s/%s: %w", nsName, targetName, createErr)
		}
		// Re-read via uncached APIReader on AlreadyExists to repair stale LabelShard/LabelWorkspace
		// on objects hidden from a shard-filtered cache instead of flagging false conflicts.
		existing = &corev1.Secret{}
		if readErr := s.uncachedReader().Get(ctx, types.NamespacedName{Namespace: nsName, Name: targetName}, existing); readErr != nil {
			if apierrors.IsNotFound(readErr) {
				return true, false, nil
			}
			return true, false, readErr
		}
	} else if getErr != nil {
		return true, false, getErr
	}
	if !isSyncManagedSharedResource(existing.Labels, wsName) {
		log.Info("Skipping shared Secret conflict with unmanaged object",
			"namespace", nsName, "secret", targetName)
		recordEventf(s.recorder, eventObj, corev1.EventTypeWarning, reasonSharedResourceConflict, "SyncSharedResource",
			"Secret %s/%s already exists and is not managed as a shared resource", nsName, targetName)
		return true, false, nil
	}
	wasAttached := existing.Annotations[annotationSharedAttachPullSecret] == valueTrue
	// Detach from ServiceAccount/default BEFORE clearing annotationSharedAttachPullSecret
	// so a transient SA patch error never permanently orphans the pullSecret reference.
	if wasAttached && !ref.AttachImagePullSecret {
		if _, saErr := syncDefaultSAPullSecrets(ctx, s.client, s.uncachedReader(), nsName, nil, []string{targetName}); saErr != nil {
			return true, false, fmt.Errorf("detach shared imagePullSecret %s from default ServiceAccount in %s: %w", targetName, nsName, saErr)
		}
	}
	if effectiveSecretType(existing.Type) != secType {
		if delErr := client.IgnoreNotFound(s.client.Delete(ctx, existing)); delErr != nil {
			return true, false, delErr
		}
		if createErr := s.client.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: targetName, Namespace: nsName, Labels: lbls, Annotations: anns},
			Type:       secType,
			Data:       data,
		}); createErr != nil {
			return true, false, fmt.Errorf("recreate shared Secret %s/%s: %w", nsName, targetName, createErr)
		}
	} else if !maps.Equal(existing.Labels, lbls) || !maps.Equal(existing.Annotations, anns) || !byteMapEqual(existing.Data, data) {
		existing.Labels = lbls
		existing.Annotations = anns
		existing.Data = data
		if updErr := s.client.Update(ctx, existing); updErr != nil {
			return true, false, fmt.Errorf("update shared Secret %s/%s: %w", nsName, targetName, updErr)
		}
	}
	return true, ref.AttachImagePullSecret, nil
}

func (s *sharedResourceSyncer) pruneConfigMaps(
	ctx context.Context, nsName, wsName string, desired map[string]struct{},
) error {
	match := client.MatchingLabels{
		naming.LabelManagedBy:      naming.ManagedBy,
		naming.LabelSharedResource: valueTrue,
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
	if s.secretSyncDisabled {
		return nil
	}
	match := client.MatchingLabels{
		naming.LabelManagedBy:      naming.ManagedBy,
		naming.LabelSharedResource: valueTrue,
	}
	secList := &corev1.SecretList{}
	// Managed Secrets are cached by LabelManagedBy=workspace.
	if err := s.client.List(ctx, secList, client.InNamespace(nsName), match); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	var toDetach []string
	var toDelete []*corev1.Secret
	for i := range secList.Items {
		sec := &secList.Items[i]
		if !isSyncManagedSharedResource(sec.Labels, wsName) {
			continue
		}
		if _, keep := desired[sec.Name]; keep {
			continue
		}
		if sec.Annotations[annotationSharedAttachPullSecret] == valueTrue {
			toDetach = append(toDetach, sec.Name)
		}
		toDelete = append(toDelete, sec)
	}
	if len(toDetach) > 0 {
		if _, err := syncDefaultSAPullSecrets(ctx, s.client, s.uncachedReader(), nsName, nil, toDetach); err != nil {
			return err
		}
	}
	for _, sec := range toDelete {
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
		client:             r.Client,
		apiReader:          r.APIReader,
		negCache:           &r.sharedNegCache,
		recorder:           r.Recorder,
		platformNamespace:  r.platformNamespace(),
		secretSyncDisabled: r.SharedSecretSyncDisabled,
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
