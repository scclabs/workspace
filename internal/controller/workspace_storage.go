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
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	reasonStorageClassNotAllowed = "StorageClassNotAllowed"
	reasonDatasetUnavailable     = "DatasetUnavailable"
	reasonStorageApplyFailed     = "StorageApplyFailed"
	reasonInvalidStorageSpec     = "InvalidStorageSpec"

	storagePhaseBound   = "Bound"
	storagePhasePending = "Pending"
	storagePhaseMissing = "Missing"
	storagePhaseInvalid = "Invalid"
)

// reconcileStorageStage projects (or cleans up when spec.storage is nil) persistent volumes
// and read-only shared datasets directly into a Workspace namespace.
func (r *WorkspaceReconciler) reconcileStorageStage(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string,
) (bool, error) {
	if ws.Spec.Storage == nil {
		if !r.StorageDisabled {
			if err := r.cleanupStorageStage(ctx, ns); err != nil {
				return false, err
			}
		}
		ws.Status.Volumes = nil
		meta.RemoveStatusCondition(&ws.Status.Conditions, v1.ConditionStorage)
		return true, nil
	}
	if r.StorageDisabled {
		setCondition(ws, v1.ConditionStorage, metav1.ConditionFalse, reasonStorageDisabled,
			"storage module is disabled on this operator")
		return false, nil
	}

	st := ws.Spec.Storage
	storagePools := st.StoragePools
	if len(storagePools) == 0 {
		storagePools = ws.Spec.StoragePools
	}
	allowedSC, err := r.allowedStorageClasses(ctx, storagePools)
	if err != nil {
		return false, err
	}

	statuses := make([]v1.StorageVolumeStatus, 0, len(st.Volumes)+len(st.SharedDatasets))
	desiredPVCs := make(map[string]struct{}, len(st.Volumes)+len(st.SharedDatasets))
	var firstReason, firstMsg string
	recordFailure := func(reason, msg string) {
		if firstReason == "" {
			firstReason = reason
			firstMsg = msg
		}
	}

	for i := range st.Volumes {
		vol := &st.Volumes[i]
		mode := volumeAccessMode(vol)
		entry := v1.StorageVolumeStatus{
			Name:       vol.Name,
			Kind:       naming.StorageVolumeKindVolume,
			PVCName:    vol.Name,
			AccessMode: string(mode),
		}
		if vol.Size.Sign() <= 0 {
			entry.Phase = storagePhaseInvalid
			statuses = append(statuses, entry)
			recordFailure(reasonInvalidStorageSpec, fmt.Sprintf("volume %s size must be greater than zero", vol.Name))
			continue
		}
		if !allowedSC[vol.StorageClassName] {
			entry.Phase = storagePhaseInvalid
			statuses = append(statuses, entry)
			recordFailure(reasonStorageClassNotAllowed, fmt.Sprintf("volume %s storageClass %q is not allowed", vol.Name, vol.StorageClassName))
			continue
		}
		desiredPVCs[vol.Name] = struct{}{}
		pvc := buildWorkspaceVolumePVC(ns, ws.Name, vol, mode)
		if _, err := applyIfChanged(ctx, r.Client, pvc); err != nil {
			entry.Phase = storagePhaseInvalid
			statuses = append(statuses, entry)
			recordFailure(reasonStorageApplyFailed, fmt.Sprintf("apply PVC %s/%s: %v", ns, vol.Name, err))
			continue
		}
		entry.Phase = r.pvcPhase(ctx, ns, vol.Name)
		statuses = append(statuses, entry)
	}

	for i := range st.SharedDatasets {
		ds := resolveSharedDatasetSpec(&st.SharedDatasets[i], cfg)
		pvcName := sharedDatasetPVCName(ds)
		entry := v1.StorageVolumeStatus{
			Name:       ds.Name,
			Kind:       naming.StorageVolumeKindSharedDataset,
			PVCName:    pvcName,
			AccessMode: string(v1.AccessModeReadOnlyMany),
		}
		if ds.Size != nil && ds.Size.Sign() <= 0 {
			entry.Phase = storagePhaseInvalid
			statuses = append(statuses, entry)
			recordFailure(reasonInvalidStorageSpec, fmt.Sprintf("sharedDataset %s size must be greater than zero", ds.Name))
			continue
		}
		capQty, capErr := r.sharedDatasetCapacity(ctx, ds)
		if capErr != nil {
			entry.Phase = storagePhaseMissing
			statuses = append(statuses, entry)
			recordFailure(reasonDatasetUnavailable, fmt.Sprintf("sharedDataset %s: %v", ds.Name, capErr))
			continue
		}
		if ds.VolumeName == "" && ds.StorageClassName != "" && !allowedSC[ds.StorageClassName] {
			entry.Phase = storagePhaseInvalid
			statuses = append(statuses, entry)
			recordFailure(reasonStorageClassNotAllowed, fmt.Sprintf("sharedDataset %s storageClass %q is not allowed", ds.Name, ds.StorageClassName))
			continue
		}
		desiredPVCs[pvcName] = struct{}{}
		pvc := buildWorkspaceSharedDatasetPVC(ns, ws.Name, ds, pvcName, capQty)
		if _, err := applyIfChanged(ctx, r.Client, pvc); err != nil {
			entry.Phase = storagePhaseInvalid
			statuses = append(statuses, entry)
			recordFailure(reasonStorageApplyFailed, fmt.Sprintf("apply shared dataset PVC %s/%s: %v", ns, pvcName, err))
			continue
		}
		entry.Phase = r.pvcPhase(ctx, ns, pvcName)
		statuses = append(statuses, entry)
	}

	if err := r.pruneUndeclaredStoragePVCs(ctx, ns, desiredPVCs); err != nil {
		return false, err
	}

	ws.Status.Volumes = statuses
	if firstReason != "" {
		setCondition(ws, v1.ConditionStorage, metav1.ConditionFalse, firstReason, firstMsg)
		return false, nil
	}
	setCondition(ws, v1.ConditionStorage, metav1.ConditionTrue, reasonApplied,
		fmt.Sprintf("projected %d storage volume(s)/dataset(s)", len(statuses)))
	return true, nil
}

func (r *WorkspaceReconciler) allowedStorageClasses(ctx context.Context, pools []string) (map[string]bool, error) {
	var list storagev1.StorageClassList
	if err := r.apiReader().List(ctx, &list); err != nil {
		return nil, fmt.Errorf("list storageclasses: %w", err)
	}
	allowed := make(map[string]bool, len(list.Items))
	for i := range list.Items {
		name := list.Items[i].Name
		if len(pools) == 0 || slices.Contains(pools, name) {
			allowed[name] = true
		}
	}
	return allowed, nil
}

func (r *WorkspaceReconciler) sharedDatasetCapacity(ctx context.Context, ds *v1.SharedDatasetSpec) (resource.Quantity, error) {
	if ds.Size != nil && ds.Size.Sign() > 0 {
		return ds.Size.DeepCopy(), nil
	}
	if ds.VolumeName != "" {
		pv := &corev1.PersistentVolume{}
		if err := r.apiReader().Get(ctx, types.NamespacedName{Name: ds.VolumeName}, pv); err != nil {
			return resource.Quantity{}, fmt.Errorf("get PV %s: %w", ds.VolumeName, err)
		}
		if qty, ok := pv.Spec.Capacity[corev1.ResourceStorage]; ok && qty.Sign() > 0 {
			return qty.DeepCopy(), nil
		}
	}
	return resource.Quantity{}, fmt.Errorf("missing positive size and bound PV capacity")
}

func (r *WorkspaceReconciler) pvcPhase(ctx context.Context, ns, name string) string {
	pvc := &corev1.PersistentVolumeClaim{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, pvc); err != nil {
		return storagePhaseMissing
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

func resolveSharedDatasetSpec(ds *v1.SharedDatasetSpec, cfg *platform.Config) *v1.SharedDatasetSpec {
	out := ds.DeepCopy()
	if cfg == nil || len(cfg.Storage.SharedDatasets) == 0 {
		return out
	}
	for _, cat := range cfg.Storage.SharedDatasets {
		if cat.Name != out.Name {
			continue
		}
		if out.VolumeName == "" && cat.VolumeHandle != "" {
			out.VolumeName = cat.VolumeHandle
		}
		if out.StorageClassName == "" {
			out.StorageClassName = cat.StorageClassName
		}
		if out.Size == nil && cat.Size != "" {
			if q, err := resource.ParseQuantity(cat.Size); err == nil && q.Sign() > 0 {
				out.Size = &q
			}
		}
		break
	}
	return out
}

func buildWorkspaceVolumePVC(ns, wsName string, vol *v1.StorageVolumeSpec, mode v1.PersistentVolumeAccessMode) *corev1.PersistentVolumeClaim {
	sc := vol.StorageClassName
	reclaim := vol.ReclaimPolicy
	if reclaim == "" {
		reclaim = v1.DeletionRetain
	}
	return &corev1.PersistentVolumeClaim{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      vol.Name,
			Namespace: ns,
			Labels: map[string]string{
				naming.LabelManagedBy:         naming.ManagedBy,
				naming.LabelWorkspace:         wsName,
				naming.LabelStorageVolumeKind: naming.StorageVolumeKindVolume,
			},
			Annotations: map[string]string{
				naming.AnnotationReclaimPolicy: string(reclaim),
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.PersistentVolumeAccessMode(mode)},
			StorageClassName: &sc,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: vol.Size.DeepCopy(),
				},
			},
		},
	}
}

func buildWorkspaceSharedDatasetPVC(
	ns, wsName string, ds *v1.SharedDatasetSpec, pvcName string, capQty resource.Quantity,
) *corev1.PersistentVolumeClaim {
	spec := corev1.PersistentVolumeClaimSpec{
		AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany},
		VolumeName:  ds.VolumeName,
		Resources: corev1.VolumeResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceStorage: capQty,
			},
		},
	}
	if ds.StorageClassName != "" {
		sc := ds.StorageClassName
		spec.StorageClassName = &sc
	} else if ds.VolumeName != "" {
		empty := ""
		spec.StorageClassName = &empty
	}
	return &corev1.PersistentVolumeClaim{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: ns,
			Labels: map[string]string{
				naming.LabelManagedBy:         naming.ManagedBy,
				naming.LabelWorkspace:         wsName,
				naming.LabelManagedDataset:    valueTrue,
				naming.LabelDatasetName:       ds.Name,
				naming.LabelStorageVolumeKind: naming.StorageVolumeKindSharedDataset,
			},
			Annotations: map[string]string{
				naming.AnnotationReclaimPolicy: string(v1.DeletionDelete),
			},
		},
		Spec: spec,
	}
}

func (r *WorkspaceReconciler) pruneUndeclaredStoragePVCs(ctx context.Context, ns string, desired map[string]struct{}) error {
	var list corev1.PersistentVolumeClaimList
	if err := r.List(ctx, &list, client.InNamespace(ns), client.MatchingLabels{
		naming.LabelManagedBy: naming.ManagedBy,
	}); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("list managed PVCs in %s: %w", ns, err)
	}
	for i := range list.Items {
		pvc := &list.Items[i]
		if _, keep := desired[pvc.Name]; keep || !pvc.DeletionTimestamp.IsZero() {
			continue
		}
		if pvc.Labels[naming.LabelStorageVolumeKind] == "" {
			continue
		}
		if err := r.releaseStoragePVC(ctx, pvc); err != nil {
			return err
		}
	}
	return nil
}

func (r *WorkspaceReconciler) cleanupStorageStage(ctx context.Context, ns string) error {
	return r.pruneUndeclaredStoragePVCs(ctx, ns, nil)
}

func (r *WorkspaceReconciler) releaseStoragePVC(ctx context.Context, pvc *corev1.PersistentVolumeClaim) error {
	if pvc.Annotations[naming.AnnotationReclaimPolicy] == string(v1.DeletionDelete) {
		if err := r.Delete(ctx, pvc); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete PVC %s/%s: %w", pvc.Namespace, pvc.Name, err)
		}
		return nil
	}
	orig := pvc.DeepCopy()
	updated := pvc.DeepCopy()
	delete(updated.Labels, naming.LabelManagedBy)
	delete(updated.Labels, naming.LabelWorkspace)
	delete(updated.Labels, naming.LabelStorageVolumeKind)
	delete(updated.Labels, naming.LabelManagedDataset)
	delete(updated.Labels, naming.LabelDatasetName)
	delete(updated.Annotations, naming.AnnotationReclaimPolicy)
	if maps.Equal(orig.Labels, updated.Labels) && maps.Equal(orig.Annotations, updated.Annotations) {
		return nil
	}
	return client.IgnoreNotFound(r.Patch(ctx, updated, client.MergeFrom(orig)))
}
