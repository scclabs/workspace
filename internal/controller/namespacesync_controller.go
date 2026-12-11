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
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// NamespaceSyncReconciler mirrors platform sharedResources (ConfigMaps and
// shareable Secrets) and CSI config mask ConfigMaps into every non-reserved
// Namespace opted in via label workspace.scclabs.dev/sync-shared=true.
type NamespaceSyncReconciler struct {
	client.Client
	APIReader               client.Reader
	Config                  *platform.Loader
	Recorder                events.EventRecorder
	SharedSecretCache       cache.Cache
	PlatformNamespace       string
	AccountsNamespace       string
	ManagersNamespace       string
	MaxConcurrentReconciles int

	stateMu          sync.Mutex
	sharedCMKeys     map[types.NamespacedName]struct{}
	sharedSecretKeys map[types.NamespacedName]struct{}
}

// +kubebuilder:rbac:groups="",resources=namespaces;configmaps;secrets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

func (r *NamespaceSyncReconciler) base() namespaceReconcilerBase {
	return namespaceReconcilerBase{
		Client:            r.Client,
		APIReader:         r.APIReader,
		Config:            r.Config,
		PlatformNamespace: r.PlatformNamespace,
		AccountsNamespace: r.AccountsNamespace,
		ManagersNamespace: r.ManagersNamespace,
	}
}

func (r *NamespaceSyncReconciler) updateSharedSourceWatchSets(cfg *platform.Config) {
	if cfg == nil {
		return
	}
	b := r.base()
	platformNS := b.platformNamespace()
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

func (r *NamespaceSyncReconciler) isSharedSourceConfigMap(ns, name string) bool {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	_, ok := r.sharedCMKeys[types.NamespacedName{Namespace: ns, Name: name}]
	return ok
}

func (r *NamespaceSyncReconciler) isSharedSourceSecret(ns, name string) bool {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	_, ok := r.sharedSecretKeys[types.NamespacedName{Namespace: ns, Name: name}]
	return ok
}

func (r *NamespaceSyncReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	b := r.base()
	ns := &corev1.Namespace{}
	if err := r.Get(ctx, req.NamespacedName, ns); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !ns.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	cfg, err := b.platformConfig(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	r.updateSharedSourceWatchSets(cfg)

	if b.isReservedOrSystemNamespace(ns.Name, cfg) {
		return ctrl.Result{}, nil
	}

	syncEnabled := ns.Labels[naming.LabelSyncShared] == valueTrue
	hadShared := ns.Annotations[naming.AnnotationHasSharedResources] == valueTrue
	wsName := ns.Labels[naming.LabelWorkspace]

	if !syncEnabled {
		if hadShared {
			if err := r.cleanupSharedForNamespace(ctx, &b, ns, wsName); err != nil {
				return ctrl.Result{}, err
			}
			if err := patchNamespaceLabelsAndAnnotations(ctx, r.Client, ns, nil, map[string]string{
				naming.AnnotationHasSharedResources: "",
			}); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{}, nil
	}

	if err := ensureCSIMaskConfigMapsForNS(ctx, r.Client, b.apiReader(), cfg, ns.Name, wsName); err != nil {
		return ctrl.Result{}, err
	}

	hasConfiguredCM := len(cfg.SharedResources.ConfigMaps) > 0
	hasConfiguredSec := len(cfg.SharedResources.Secrets) > 0
	if !hasConfiguredCM && !hasConfiguredSec && !hadShared {
		return ctrl.Result{}, nil
	}

	if (hasConfiguredCM || hasConfiguredSec) && !hadShared {
		if err := patchNamespaceLabelsAndAnnotations(ctx, r.Client, ns, nil, map[string]string{
			naming.AnnotationHasSharedResources: valueTrue,
		}); err != nil {
			return ctrl.Result{}, err
		}
	}

	if hasConfiguredCM || hadShared {
		desiredCMs, err := r.syncConfigMaps(ctx, &b, ns, wsName, cfg.SharedResources.ConfigMaps)
		if err != nil {
			return ctrl.Result{}, err
		}
		if err := r.pruneConfigMaps(ctx, &b, ns.Name, wsName, desiredCMs); err != nil {
			return ctrl.Result{}, err
		}
	}

	var requeue time.Duration
	if hasConfiguredSec || hadShared {
		desiredSecrets, secRequeue, err := r.syncSecrets(ctx, &b, ns, wsName, cfg, cfg.SharedResources.Secrets)
		if err != nil {
			return ctrl.Result{}, err
		}
		requeue = secRequeue
		if err := r.pruneSecrets(ctx, &b, ns.Name, wsName, desiredSecrets); err != nil {
			return ctrl.Result{}, err
		}
	}

	if !hasConfiguredCM && !hasConfiguredSec && hadShared {
		if err := patchNamespaceLabelsAndAnnotations(ctx, r.Client, ns, nil, map[string]string{
			naming.AnnotationHasSharedResources: "",
		}); err != nil {
			return ctrl.Result{RequeueAfter: requeue}, err
		}
	}
	return ctrl.Result{RequeueAfter: requeue}, nil
}

func syncSharedLabels(wsName string) map[string]string {
	lbls := map[string]string{
		naming.LabelManagedBy:      naming.ManagedBy,
		naming.LabelSharedResource: valueTrue,
	}
	if wsName != "" {
		lbls[naming.LabelWorkspace] = wsName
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

func (r *NamespaceSyncReconciler) syncConfigMaps(
	ctx context.Context, b *namespaceReconcilerBase, ns *corev1.Namespace, wsName string, refs []platform.SharedObjectRef,
) (map[string]struct{}, error) {
	log := logf.FromContext(ctx)
	reader := b.apiReader()
	platformNS := b.platformNamespace()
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
				log.Info("Skipping unavailable shared ConfigMap", "namespace", ns.Name, "source", srcNS+"/"+ref.Name)
				recordEventf(r.Recorder, ns, corev1.EventTypeWarning, reasonSharedResourceMissing, "SyncSharedResource",
					"Source ConfigMap %s/%s is unavailable", srcNS, ref.Name)
				continue
			}
			return desired, fmt.Errorf("get shared ConfigMap %s/%s: %w", srcNS, ref.Name, err)
		}

		labels := syncSharedLabels(wsName)
		data := maps.Clone(src.Data)
		binData := cloneByteMap(src.BinaryData)

		existing := &corev1.ConfigMap{}
		err := reader.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: targetName}, existing)
		if apierrors.IsNotFound(err) {
			if createErr := r.Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: targetName, Namespace: ns.Name, Labels: labels},
				Data:       data,
				BinaryData: binData,
			}); createErr != nil {
				return desired, fmt.Errorf("create shared ConfigMap %s/%s: %w", ns.Name, targetName, createErr)
			}
			continue
		}
		if err != nil {
			return desired, err
		}
		if !isSyncManagedSharedResource(existing.Labels, wsName) {
			log.Info("Skipping shared ConfigMap conflict with unmanaged object",
				"namespace", ns.Name, "configMap", targetName)
			recordEventf(r.Recorder, ns, corev1.EventTypeWarning, reasonSharedResourceConflict, "SyncSharedResource",
				"ConfigMap %s/%s already exists and is not managed as a shared resource", ns.Name, targetName)
			continue
		}
		if !maps.Equal(existing.Labels, labels) || !maps.Equal(existing.Data, data) || !byteMapsEqual(existing.BinaryData, binData) {
			existing.Labels = labels
			existing.Data = data
			existing.BinaryData = binData
			if updErr := r.Update(ctx, existing); updErr != nil {
				return desired, fmt.Errorf("update shared ConfigMap %s/%s: %w", ns.Name, targetName, updErr)
			}
		}
	}
	return desired, nil
}

func (r *NamespaceSyncReconciler) syncSecrets(
	ctx context.Context, b *namespaceReconcilerBase, ns *corev1.Namespace, wsName string, cfg *platform.Config, refs []platform.SharedObjectRef,
) (map[string]struct{}, time.Duration, error) {
	log := logf.FromContext(ctx)
	reader := b.apiReader()
	platformNS := b.platformNamespace()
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
				log.Info("Skipping unavailable shared Secret", "namespace", ns.Name, "source", srcNS+"/"+ref.Name)
				recordEventf(r.Recorder, ns, corev1.EventTypeWarning, reasonSharedResourceMissing, "SyncSharedResource",
					"Source Secret %s/%s is unavailable", srcNS, ref.Name)
				continue
			}
			return desired, requeue, fmt.Errorf("get shared Secret %s/%s: %w", srcNS, ref.Name, err)
		}
		if blockErr := platform.ValidateSharedSecretSource(src, platformNS, blockedNames...); blockErr != nil {
			delete(desired, targetName)
			log.Info("Blocked unsafe shared Secret",
				"namespace", ns.Name, "source", srcNS+"/"+ref.Name, "reason", blockErr.Error())
			recordEventf(r.Recorder, ns, corev1.EventTypeWarning, reasonSharedResourceBlocked, "SyncSharedResource",
				"Blocked mirroring Secret %s/%s: %s", srcNS, ref.Name, blockErr.Error())
			continue
		}

		labels := syncSharedLabels(wsName)
		var anns map[string]string
		if ref.AttachImagePullSecret {
			anns = map[string]string{annotationSharedAttachPullSecret: valueTrue}
		}
		data := secretPayloadData(src)
		secType := effectiveSecretType(src.Type)

		existing := &corev1.Secret{}
		err := reader.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: targetName}, existing)
		wasAttached := false
		switch {
		case apierrors.IsNotFound(err):
			if createErr := r.Create(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: targetName, Namespace: ns.Name, Labels: labels, Annotations: anns},
				Type:       secType,
				Data:       data,
			}); createErr != nil {
				return desired, requeue, fmt.Errorf("create shared Secret %s/%s: %w", ns.Name, targetName, createErr)
			}
		case err != nil:
			return desired, requeue, err
		case !isSyncManagedSharedResource(existing.Labels, wsName):
			log.Info("Skipping shared Secret conflict with unmanaged object",
				"namespace", ns.Name, "secret", targetName)
			recordEventf(r.Recorder, ns, corev1.EventTypeWarning, reasonSharedResourceConflict, "SyncSharedResource",
				"Secret %s/%s already exists and is not managed as a shared resource", ns.Name, targetName)
			continue
		default:
			wasAttached = existing.Annotations[annotationSharedAttachPullSecret] == valueTrue
			if effectiveSecretType(existing.Type) != secType {
				if delErr := client.IgnoreNotFound(r.Delete(ctx, existing)); delErr != nil {
					return desired, requeue, delErr
				}
				if createErr := r.Create(ctx, &corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: targetName, Namespace: ns.Name, Labels: labels, Annotations: anns},
					Type:       secType,
					Data:       data,
				}); createErr != nil {
					return desired, requeue, fmt.Errorf("recreate shared Secret %s/%s: %w", ns.Name, targetName, createErr)
				}
			} else if !maps.Equal(existing.Labels, labels) || !maps.Equal(existing.Annotations, anns) || !byteMapsEqual(existing.Data, data) {
				existing.Labels = labels
				existing.Annotations = anns
				existing.Data = data
				if updErr := r.Update(ctx, existing); updErr != nil {
					return desired, requeue, fmt.Errorf("update shared Secret %s/%s: %w", ns.Name, targetName, updErr)
				}
			}
		}

		if ref.AttachImagePullSecret {
			saReq, saErr := ensureDefaultSAPullSecret(ctx, r.Client, reader, ns.Name, targetName)
			if saErr != nil {
				return desired, requeue, fmt.Errorf("attach shared imagePullSecret %s/%s: %w", ns.Name, targetName, saErr)
			}
			requeue = minPositiveDuration(requeue, saReq)
		} else if wasAttached {
			if rmErr := removeDefaultSAPullSecret(ctx, r.Client, reader, ns.Name, targetName); rmErr != nil {
				return desired, requeue, fmt.Errorf("detach shared imagePullSecret %s/%s: %w", ns.Name, targetName, rmErr)
			}
		}
	}
	return desired, requeue, nil
}

func (r *NamespaceSyncReconciler) pruneConfigMaps(
	ctx context.Context, b *namespaceReconcilerBase, ns, wsName string, desired map[string]struct{},
) error {
	match := client.MatchingLabels{
		naming.LabelManagedBy:      naming.ManagedBy,
		naming.LabelSharedResource: valueTrue,
	}
	if wsName != "" {
		match[naming.LabelWorkspace] = wsName
	}
	cmList := &corev1.ConfigMapList{}
	if err := b.apiReader().List(ctx, cmList, client.InNamespace(ns), match); err != nil && !apierrors.IsNotFound(err) {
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
		if err := client.IgnoreNotFound(r.Delete(ctx, cm)); err != nil {
			return err
		}
	}
	return nil
}

func (r *NamespaceSyncReconciler) pruneSecrets(
	ctx context.Context, b *namespaceReconcilerBase, ns, wsName string, desired map[string]struct{},
) error {
	match := client.MatchingLabels{
		naming.LabelManagedBy:      naming.ManagedBy,
		naming.LabelSharedResource: valueTrue,
	}
	if wsName != "" {
		match[naming.LabelWorkspace] = wsName
	}
	reader := b.apiReader()
	secList := &corev1.SecretList{}
	if err := reader.List(ctx, secList, client.InNamespace(ns), match); err != nil && !apierrors.IsNotFound(err) {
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

func (r *NamespaceSyncReconciler) cleanupSharedForNamespace(
	ctx context.Context, b *namespaceReconcilerBase, ns *corev1.Namespace, wsName string,
) error {
	if err := r.pruneConfigMaps(ctx, b, ns.Name, wsName, nil); err != nil {
		return err
	}
	return r.pruneSecrets(ctx, b, ns.Name, wsName, nil)
}

func ensureCSIMaskConfigMapsForNS(
	ctx context.Context, c client.Client, reader client.Reader, cfg *platform.Config, ns, wsName string,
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
		if err := applyIfChangedWithReader(ctx, c, reader, cm); err != nil {
			return fmt.Errorf("apply CSI mask ConfigMap %s/%s: %w", ns, cmName, err)
		}
	}
	return nil
}

func (r *NamespaceSyncReconciler) platformOrSharedConfigMapPredicate(platformNS string) predicate.Predicate {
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

func (r *NamespaceSyncReconciler) sharedSourceSecretTypedPredicate(platformNS string) predicate.TypedPredicate[*corev1.Secret] {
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

func (r *NamespaceSyncReconciler) SetupWithManager(mgr ctrl.Manager) error {
	base := r.base()
	platformNS := base.platformNamespace()
	nsPredicate := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return e.Object.GetLabels()[naming.LabelSyncShared] == valueTrue
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldL := e.ObjectOld.GetLabels()
			newL := e.ObjectNew.GetLabels()
			oldA := e.ObjectOld.GetAnnotations()
			newA := e.ObjectNew.GetAnnotations()
			return oldL[naming.LabelSyncShared] != newL[naming.LabelSyncShared] ||
				oldL[naming.LabelWorkspace] != newL[naming.LabelWorkspace] ||
				oldA[naming.AnnotationHasSharedResources] != newA[naming.AnnotationHasSharedResources]
		},
	}

	enqueueAllSyncedNamespaces := func(ctx context.Context) []reconcile.Request {
		list := &corev1.NamespaceList{}
		if err := r.List(ctx, list, client.MatchingLabels{naming.LabelSyncShared: valueTrue}); err != nil {
			return nil
		}
		reqs := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: list.Items[i].Name}})
		}
		return reqs
	}

	b := ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Namespace{}, builder.WithPredicates(nsPredicate)).
		Watches(&corev1.ConfigMap{}, handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
			return enqueueAllSyncedNamespaces(ctx)
		}), builder.WithPredicates(r.platformOrSharedConfigMapPredicate(platformNS))).
		WithOptions(controllerOptions(r.MaxConcurrentReconciles))

	if r.SharedSecretCache != nil {
		b = b.WatchesRawSource(source.Kind(
			r.SharedSecretCache,
			&corev1.Secret{},
			handler.TypedEnqueueRequestsFromMapFunc(func(ctx context.Context, _ *corev1.Secret) []reconcile.Request {
				return enqueueAllSyncedNamespaces(ctx)
			}),
			r.sharedSourceSecretTypedPredicate(platformNS),
		))
	}
	return b.Named("namespacesync").Complete(r)
}
