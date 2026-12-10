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

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	// reasonStorageClassNotAllowed reports a volume whose StorageClass is not admitted.
	reasonStorageClassNotAllowed = "StorageClassNotAllowed"
	// reasonDatasetUnavailable reports a shared dataset that cannot be projected.
	reasonDatasetUnavailable = "DatasetUnavailable"
	// reasonStorageApplyFailed reports a PVC projection failure.
	reasonStorageApplyFailed = "StorageApplyFailed"
	// reasonInvalidStorageSpec reports a volume or dataset size that is not positive.
	reasonInvalidStorageSpec = "InvalidStorageSpec"

	storagePhaseBound   = "Bound"
	storagePhasePending = "Pending"
	storagePhaseMissing = "Missing"
	storagePhaseInvalid = "Invalid"
)

// NamespaceStorageReconciler projects NamespaceStorage volumes and read-only shared
// datasets into a Kubernetes Namespace matching metadata.name (standalone and
// Workspace-owned), enforcing the storagePools StorageClass allowlist and the
// ReadOnlyMany managed-dataset contract.
type NamespaceStorageReconciler struct {
	client.Client
	APIReader               client.Reader
	Config                  *platform.Loader
	Recorder                events.EventRecorder
	PlatformNamespace       string
	AccountsNamespace       string
	ManagersNamespace       string
	MaxConcurrentReconciles int
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespacestorages,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespacestorages/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespacestorages/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=get;list;watch
// +kubebuilder:rbac:groups=storage.k8s.io,resources=storageclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

func (r *NamespaceStorageReconciler) base() namespaceReconcilerBase {
	return namespaceReconcilerBase{
		Client:            r.Client,
		APIReader:         r.APIReader,
		Config:            r.Config,
		PlatformNamespace: r.PlatformNamespace,
		AccountsNamespace: r.AccountsNamespace,
		ManagersNamespace: r.ManagersNamespace,
	}
}

func (r *NamespaceStorageReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	b := r.base()
	st := &v1.NamespaceStorage{}
	if err := r.Get(ctx, req.NamespacedName, st); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ns := st.Name

	if !st.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(st, naming.FinalizerNamespaceStorage) {
			metrics.DeleteModularReady(naming.OwnerKindNamespaceStorage, ns)
			return ctrl.Result{}, nil
		}
		if err := r.cleanup(ctx, ns); err != nil {
			return ctrl.Result{}, err
		}
		metrics.DeleteModularReady(naming.OwnerKindNamespaceStorage, ns)
		controllerutil.RemoveFinalizer(st, naming.FinalizerNamespaceStorage)
		return ctrl.Result{}, r.Update(ctx, st)
	}
	if controllerutil.AddFinalizer(st, naming.FinalizerNamespaceStorage) {
		if err := r.Update(ctx, st); err != nil {
			return ctrl.Result{}, err
		}
	}

	orig := st.DeepCopy()
	st.Status.ObservedGeneration = st.Generation

	cfg, err := b.platformConfig(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}

	if b.isReservedOrSystemNamespace(ns, cfg) {
		setReadyCondition(&st.Status.Conditions, st.Generation, metav1.ConditionFalse,
			reasonReservedNamespace, fmt.Sprintf("namespace %s is reserved by the platform", ns))
		if conditionReason(orig.Status.Conditions, v1.ConditionReady) != reasonReservedNamespace {
			recordEventf(r.Recorder, st, corev1.EventTypeWarning, reasonReservedNamespace, "Validate",
				"Namespace %s is reserved by the platform", ns)
		}
		metrics.ObserveModularReady(naming.OwnerKindNamespaceStorage, ns, false)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, st, orig, &st.Status, &orig.Status)
	}

	curNS, active, err := b.getActiveNamespace(ctx, ns)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !active {
		setReadyCondition(&st.Status.Conditions, st.Generation, metav1.ConditionFalse,
			reasonNamespaceNotFound, fmt.Sprintf("namespace %s does not exist or is terminating", ns))
		metrics.ObserveModularReady(naming.OwnerKindNamespaceStorage, ns, false)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, st, orig, &st.Status, &orig.Status)
	}

	wsName := curNS.Labels[naming.LabelWorkspace]
	if wsName != "" && !ownedByWorkspace(st, wsName) {
		if err := r.cleanup(ctx, ns); err != nil {
			return ctrl.Result{}, err
		}
		setReadyCondition(&st.Status.Conditions, st.Generation, metav1.ConditionFalse,
			reasonManagedByWorkspace, fmt.Sprintf("namespace %s is managed by Workspace %s", ns, wsName))
		metrics.ObserveModularReady(naming.OwnerKindNamespaceStorage, ns, false)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, st, orig, &st.Status, &orig.Status)
	}

	if err := r.reconcileStorage(ctx, st, cfg, ns, wsName); err != nil {
		setReadyCondition(&st.Status.Conditions, st.Generation, metav1.ConditionFalse,
			reasonStorageApplyFailed, err.Error())
		if conditionReason(orig.Status.Conditions, v1.ConditionReady) != reasonStorageApplyFailed {
			recordEventf(r.Recorder, st, corev1.EventTypeWarning, reasonStorageApplyFailed, "Reconcile", "%s", err.Error())
		}
		metrics.ObserveModularReady(naming.OwnerKindNamespaceStorage, ns, false)
		_ = patchStatusIfChanged(ctx, r, st, orig, &st.Status, &orig.Status)
		return ctrl.Result{}, err
	}

	metrics.ObserveModularReady(naming.OwnerKindNamespaceStorage, ns,
		meta.IsStatusConditionTrue(st.Status.Conditions, v1.ConditionReady))
	if !meta.IsStatusConditionTrue(orig.Status.Conditions, v1.ConditionReady) {
		log.Info("Reconciled NamespaceStorage", "namespace", ns)
	}
	return ctrl.Result{}, patchStatusIfChanged(ctx, r, st, orig, &st.Status, &orig.Status)
}

// reconcileStorage projects every declared volume and shared dataset, prunes
// undeclared managed PVCs, and aggregates the workload status.
func (r *NamespaceStorageReconciler) reconcileStorage(
	ctx context.Context, st *v1.NamespaceStorage, cfg *platform.Config, ns, wsName string,
) error {
	labels := ownerLabels(naming.OwnerKindNamespaceStorage)
	if wsName != "" && ownedByWorkspace(st, wsName) {
		labels[naming.LabelWorkspace] = wsName
	}

	allowed, err := r.allowedStorageClasses(ctx, st.Spec.StoragePools)
	if err != nil {
		return err
	}

	statuses := make([]v1.NamespaceStorageVolumeStatus, 0, len(st.Spec.Volumes)+len(st.Spec.SharedDatasets))
	desired := make(map[string]struct{}, len(st.Spec.Volumes)+len(st.Spec.SharedDatasets))
	var blockedReason, blockedMessage string

	for i := range st.Spec.Volumes {
		vol := &st.Spec.Volumes[i]
		desired[vol.Name] = struct{}{}
		status := v1.NamespaceStorageVolumeStatus{
			Name:       vol.Name,
			Kind:       naming.StorageVolumeKindVolume,
			PVCName:    vol.Name,
			AccessMode: string(volumeAccessMode(vol)),
		}
		if vol.Size.Sign() <= 0 {
			status.Phase = storagePhaseInvalid
			statuses = append(statuses, status)
			if blockedReason == "" {
				blockedReason = reasonInvalidStorageSpec
				blockedMessage = fmt.Sprintf("volume %s must request a positive size", vol.Name)
			}
			continue
		}
		if !allowed[vol.StorageClassName] {
			status.Phase = storagePhaseInvalid
			statuses = append(statuses, status)
			if blockedReason == "" {
				blockedReason = reasonStorageClassNotAllowed
				blockedMessage = fmt.Sprintf("volume %s uses StorageClass %s which is not allowed", vol.Name, vol.StorageClassName)
			}
			continue
		}
		desiredPVC := buildStorageVolumePVC(vol, ns, labels)
		if _, err := applyIfChanged(ctx, r.Client, desiredPVC); err != nil {
			return fmt.Errorf("apply PersistentVolumeClaim %s/%s: %w", ns, vol.Name, err)
		}
		status.Phase = r.pvcPhase(ctx, ns, vol.Name)
		statuses = append(statuses, status)
	}

	for i := range st.Spec.SharedDatasets {
		ds := resolveSharedDatasetSpec(&st.Spec.SharedDatasets[i], cfg)
		pvcName := sharedDatasetPVCName(ds)
		desired[pvcName] = struct{}{}
		status := v1.NamespaceStorageVolumeStatus{
			Name:       ds.Name,
			Kind:       naming.StorageVolumeKindSharedDataset,
			PVCName:    pvcName,
			AccessMode: string(v1.AccessModeReadOnlyMany),
		}
		size, err := r.sharedDatasetCapacity(ctx, ds)
		if err != nil {
			return err
		}
		switch {
		case size == nil:
			status.Phase = storagePhaseMissing
			statuses = append(statuses, status)
			if blockedReason == "" {
				blockedReason = reasonDatasetUnavailable
				blockedMessage = fmt.Sprintf(
					"shared dataset %s has no size and does not reference an existing PersistentVolume", ds.Name)
			}
			continue
		case ds.Size != nil && ds.Size.Sign() <= 0:
			status.Phase = storagePhaseInvalid
			statuses = append(statuses, status)
			if blockedReason == "" {
				blockedReason = reasonInvalidStorageSpec
				blockedMessage = fmt.Sprintf("shared dataset %s must request a positive size", ds.Name)
			}
			continue
		case ds.StorageClassName != "" && !allowed[ds.StorageClassName]:
			status.Phase = storagePhaseInvalid
			statuses = append(statuses, status)
			if blockedReason == "" {
				blockedReason = reasonStorageClassNotAllowed
				blockedMessage = fmt.Sprintf(
					"shared dataset %s uses StorageClass %s which is not allowed", ds.Name, ds.StorageClassName)
			}
			continue
		}
		desiredPVC := buildSharedDatasetPVC(ds, pvcName, *size, ns, labels)
		if _, err := applyIfChanged(ctx, r.Client, desiredPVC); err != nil {
			return fmt.Errorf("apply PersistentVolumeClaim %s/%s: %w", ns, pvcName, err)
		}
		status.Phase = r.pvcPhase(ctx, ns, pvcName)
		statuses = append(statuses, status)
	}

	if err := r.pruneUndeclared(ctx, ns, desired); err != nil {
		return err
	}

	st.Status.Volumes = statuses
	if blockedReason != "" {
		setReadyCondition(&st.Status.Conditions, st.Generation, metav1.ConditionFalse, blockedReason, blockedMessage)
		if conditionReason(st.Status.Conditions, v1.ConditionReady) != blockedReason {
			recordEventf(r.Recorder, st, corev1.EventTypeWarning, blockedReason, "Reconcile", "%s", blockedMessage)
		}
		return nil
	}
	setReadyCondition(&st.Status.Conditions, st.Generation, metav1.ConditionTrue,
		reasonApplied, "storage volumes and shared datasets are projected")
	return nil
}

// allowedStorageClasses returns the StorageClasses a volume may use: the
// storagePools allowlist intersected with the classes that exist in the cluster,
// or every existing class when storagePools is empty.
func (r *NamespaceStorageReconciler) allowedStorageClasses(
	ctx context.Context, storagePools []string,
) (map[string]bool, error) {
	existing, err := listStorageClassNames(ctx, r.Client)
	if err != nil {
		return nil, err
	}
	allowed := make(map[string]bool, len(existing))
	for _, name := range existing {
		if len(storagePools) == 0 || slices.Contains(storagePools, name) {
			allowed[name] = true
		}
	}
	return allowed, nil
}

// sharedDatasetCapacity resolves the requested capacity of a shared dataset:
// an explicit size, or the capacity of the static PersistentVolume it binds.
func (r *NamespaceStorageReconciler) sharedDatasetCapacity(
	ctx context.Context, ds *v1.SharedDatasetSpec,
) (*resource.Quantity, error) {
	if ds.Size != nil {
		size := ds.Size.DeepCopy()
		return &size, nil
	}
	if ds.VolumeName == "" {
		return nil, nil
	}
	pv := &corev1.PersistentVolume{}
	reader := r.apiReader()
	if err := reader.Get(ctx, types.NamespacedName{Name: ds.VolumeName}, pv); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("get PersistentVolume %s: %w", ds.VolumeName, err)
	}
	size := pv.Spec.Capacity[corev1.ResourceStorage]
	return &size, nil
}

func (r *NamespaceStorageReconciler) apiReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *NamespaceStorageReconciler) pvcPhase(ctx context.Context, ns, name string) string {
	pvc := &corev1.PersistentVolumeClaim{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, pvc); err != nil {
		return storagePhasePending
	}
	if pvc.Status.Phase == corev1.ClaimBound {
		return storagePhaseBound
	}
	return storagePhasePending
}

func volumeAccessMode(vol *v1.StorageVolumeSpec) v1.PersistentVolumeAccessMode {
	if vol.AccessMode != "" {
		return vol.AccessMode
	}
	return v1.AccessModeReadWriteMany
}

func sharedDatasetPVCName(ds *v1.SharedDatasetSpec) string {
	if ds.PVCName != "" {
		return ds.PVCName
	}
	return naming.DatasetPVCName(ds.Name)
}

// resolveSharedDatasetSpec enriches a tenant SharedDatasetSpec with matching
// platform-level defaults from workspace-platform storage.sharedDatasets when
// storageClassName or size are omitted.
func resolveSharedDatasetSpec(ds *v1.SharedDatasetSpec, cfg *platform.Config) *v1.SharedDatasetSpec {
	if ds == nil || cfg == nil || len(cfg.Storage.SharedDatasets) == 0 {
		return ds
	}
	for i := range cfg.Storage.SharedDatasets {
		pds := &cfg.Storage.SharedDatasets[i]
		if pds.Name != ds.Name {
			continue
		}
		out := ds.DeepCopy()
		if out.StorageClassName == "" {
			out.StorageClassName = pds.StorageClassName
		}
		if out.Size == nil && pds.Size != "" {
			if q, err := resource.ParseQuantity(pds.Size); err == nil {
				out.Size = &q
			}
		}
		return out
	}
	return ds
}

func buildStorageVolumePVC(
	vol *v1.StorageVolumeSpec, ns string, labels map[string]string,
) *corev1.PersistentVolumeClaim {
	reclaim := vol.ReclaimPolicy
	if reclaim == "" {
		reclaim = v1.DeletionRetain
	}
	pvcLabels := map[string]string{naming.LabelStorageVolumeKind: naming.StorageVolumeKindVolume}
	mergedLabels := mergeStringMaps(labels, pvcLabels)
	storageClass := vol.StorageClassName
	return &corev1.PersistentVolumeClaim{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"},
		ObjectMeta: metav1.ObjectMeta{
			Name:        vol.Name,
			Namespace:   ns,
			Labels:      mergedLabels,
			Annotations: map[string]string{naming.AnnotationReclaimPolicy: string(reclaim)},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.PersistentVolumeAccessMode(volumeAccessMode(vol))},
			StorageClassName: &storageClass,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: vol.Size.DeepCopy()},
			},
		},
	}
}

// buildSharedDatasetPVC projects one platform dataset as a read-only claim. The
// managed-dataset label is the protection marker enforced by the storage-policy VAP.
func buildSharedDatasetPVC(
	ds *v1.SharedDatasetSpec,
	pvcName string,
	size resource.Quantity,
	ns string,
	labels map[string]string,
) *corev1.PersistentVolumeClaim {
	pvcLabels := map[string]string{
		naming.LabelManagedDataset:    valueTrue,
		naming.LabelDatasetName:       ds.Name,
		naming.LabelStorageVolumeKind: naming.StorageVolumeKindSharedDataset,
	}
	mergedLabels := mergeStringMaps(labels, pvcLabels)
	spec := corev1.PersistentVolumeClaimSpec{
		AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany},
		Resources: corev1.VolumeResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceStorage: size},
		},
	}
	if ds.VolumeName != "" {
		spec.VolumeName = ds.VolumeName
	}
	if ds.StorageClassName != "" {
		storageClass := ds.StorageClassName
		spec.StorageClassName = &storageClass
	}
	return &corev1.PersistentVolumeClaim{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: ns,
			Labels:    mergedLabels,
			// Dataset claims are never deleted by the operator on teardown.
			Annotations: map[string]string{naming.AnnotationReclaimPolicy: string(v1.DeletionRetain)},
		},
		Spec: spec,
	}
}

func mergeStringMaps(base, extra map[string]string) map[string]string {
	out := make(map[string]string, len(base)+len(extra))
	maps.Copy(out, base)
	maps.Copy(out, extra)
	return out
}

// pruneUndeclared applies the per-PVC reclaim policy to managed claims whose
// spec entry was removed: Retain detaches the claim, Delete removes it.
func (r *NamespaceStorageReconciler) pruneUndeclared(
	ctx context.Context, ns string, desired map[string]struct{},
) error {
	list := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, list, client.InNamespace(ns), client.MatchingLabels{
		naming.LabelOwnerKind: naming.OwnerKindNamespaceStorage,
	}); err != nil {
		return fmt.Errorf("list NamespaceStorage claims in %s: %w", ns, err)
	}
	for i := range list.Items {
		pvc := &list.Items[i]
		if _, ok := desired[pvc.Name]; ok {
			continue
		}
		if err := r.releasePVC(ctx, pvc); err != nil {
			return err
		}
	}
	return nil
}

// cleanup releases every managed claim of the namespace when the NamespaceStorage
// is deleted; Retain claims and datasets are detached instead of deleted.
func (r *NamespaceStorageReconciler) cleanup(ctx context.Context, ns string) error {
	list := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, list, client.InNamespace(ns), client.MatchingLabels{
		naming.LabelOwnerKind: naming.OwnerKindNamespaceStorage,
	}); err != nil {
		return fmt.Errorf("list NamespaceStorage claims in %s: %w", ns, err)
	}
	for i := range list.Items {
		if err := r.releasePVC(ctx, &list.Items[i]); err != nil {
			return err
		}
	}
	return nil
}

func (r *NamespaceStorageReconciler) releasePVC(ctx context.Context, pvc *corev1.PersistentVolumeClaim) error {
	kind := pvc.Labels[naming.LabelStorageVolumeKind]
	reclaim := v1.DeletionPolicy(pvc.Annotations[naming.AnnotationReclaimPolicy])
	if kind == naming.StorageVolumeKindSharedDataset || reclaim != v1.DeletionDelete {
		return r.detachPVC(ctx, pvc)
	}
	if !pvc.DeletionTimestamp.IsZero() {
		return nil
	}
	if err := r.Delete(ctx, pvc); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete PersistentVolumeClaim %s/%s: %w", pvc.Namespace, pvc.Name, err)
	}
	return nil
}

// detachPVC drops operator ownership metadata while keeping the claim (and its
// data) in place, so retained volumes survive NamespaceStorage removal.
func (r *NamespaceStorageReconciler) detachPVC(ctx context.Context, pvc *corev1.PersistentVolumeClaim) error {
	orig := pvc.DeepCopy()
	for _, key := range []string{
		naming.LabelManagedBy,
		naming.LabelOwnerKind,
		naming.LabelWorkspace,
		naming.LabelStorageVolumeKind,
	} {
		delete(pvc.Labels, key)
	}
	for _, key := range []string{
		naming.AnnotationReclaimPolicy,
		naming.AnnotationTemplateName,
		naming.AnnotationTemplateGeneration,
	} {
		delete(pvc.Annotations, key)
	}
	if managedMetadataEqual(orig, pvc) {
		return nil
	}
	if err := r.Patch(ctx, pvc, client.MergeFrom(orig)); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("detach PersistentVolumeClaim %s/%s: %w", pvc.Namespace, pvc.Name, err)
	}
	return nil
}

func managedMetadataEqual(oldPVC, newPVC *corev1.PersistentVolumeClaim) bool {
	if len(oldPVC.Labels) != len(newPVC.Labels) || len(oldPVC.Annotations) != len(newPVC.Annotations) {
		return false
	}
	for k, v := range oldPVC.Labels {
		if newPVC.Labels[k] != v {
			return false
		}
	}
	for k, v := range oldPVC.Annotations {
		if newPVC.Annotations[k] != v {
			return false
		}
	}
	return true
}

func namespaceStorageStorageClassRequests(ctx context.Context, reader client.Reader) []reconcile.Request {
	list := &v1.NamespaceStorageList{}
	if err := reader.List(ctx, list); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: list.Items[i].Name}})
	}
	return out
}

func (r *NamespaceStorageReconciler) SetupWithManager(mgr ctrl.Manager) error {
	b := r.base()
	platformNS := b.platformNamespace()
	storageClassRequests := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		return namespaceStorageStorageClassRequests(ctx, mgr.GetClient())
	})
	configChanged := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		if r.Config != nil {
			r.Config.Invalidate()
		}
		return namespaceStorageStorageClassRequests(ctx, mgr.GetClient())
	})
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.NamespaceStorage{}, builder.WithPredicates(childSpecOrOwnershipPredicate)).
		Watches(&corev1.Namespace{}, byNamespaceName(), builder.WithPredicates(namespaceRelevantPredicate)).
		Watches(&corev1.PersistentVolumeClaim{},
			byOwnerKindNamespace(naming.OwnerKindNamespaceStorage),
			builder.WithPredicates(ownerKindPredicate(naming.OwnerKindNamespaceStorage))).
		Watches(&storagev1.StorageClass{}, storageClassRequests, builder.WithPredicates(storageClassAddedOrRemoved)).
		Watches(&corev1.ConfigMap{}, configChanged, builder.WithPredicates(predicate.NewPredicateFuncs(func(o client.Object) bool {
			return o.GetNamespace() == platformNS && o.GetName() == platform.ConfigMapName
		}))).
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("namespacestorage").
		Complete(r)
}
