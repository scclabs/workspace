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

package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// PersistentVolumeAccessMode is a PVC access mode supported by NamespaceStorage.
// +kubebuilder:validation:Enum=ReadWriteOnce;ReadWriteMany;ReadOnlyMany;ReadWriteOncePod
type PersistentVolumeAccessMode string

const (
	// AccessModeReadWriteOnce allows a single node to mount the volume read-write.
	AccessModeReadWriteOnce PersistentVolumeAccessMode = "ReadWriteOnce"
	// AccessModeReadWriteMany allows many nodes to mount the volume read-write.
	AccessModeReadWriteMany PersistentVolumeAccessMode = "ReadWriteMany"
	// AccessModeReadOnlyMany allows many nodes to mount the volume read-only.
	AccessModeReadOnlyMany PersistentVolumeAccessMode = "ReadOnlyMany"
	// AccessModeReadWriteOncePod allows a single pod to mount the volume read-write.
	AccessModeReadWriteOncePod PersistentVolumeAccessMode = "ReadWriteOncePod"
)

// StorageVolumeSpec declares one persistent data volume provisioned into the
// target namespace as a PersistentVolumeClaim.
// +kubebuilder:validation:XValidation:rule="!has(self.storageClassName) || (size(self.storageClassName) > 0 && self.storageClassName.matches('^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$'))",message="volumes[].storageClassName must be a non-empty StorageClass name"
// +kubebuilder:validation:XValidation:rule="!has(self.accessMode) || size(self.accessMode) == 0 || self.accessMode != 'ReadOnlyMany'",message="volumes[].accessMode must be writable; read-only data belongs in sharedDatasets"
type StorageVolumeSpec struct {
	// name is the PVC name created inside the target namespace (DNS-1123 label).
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	Name string `json:"name"`
	// storageClassName is the StorageClass backing this volume and must match the
	// allowed storagePools of the namespace (or an existing StorageClass when unset).
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	StorageClassName string `json:"storageClassName"`
	// size is the requested capacity (e.g. "500Gi"); values <= 0 are rejected by the
	// NamespaceStorage controller (the quantity cost rules do not fit the CRD CEL budget).
	// +required
	Size resource.Quantity `json:"size"`
	// accessMode is the PVC access mode (defaults to ReadWriteMany for shared team volumes).
	// +kubebuilder:default=ReadWriteMany
	// +optional
	AccessMode PersistentVolumeAccessMode `json:"accessMode,omitempty"`
	// reclaimPolicy decides what happens to this volume when the volume entry or the
	// NamespaceStorage is removed: Retain (default) detaches and keeps the PVC,
	// Delete removes the PVC.
	// +kubebuilder:validation:Enum=Retain;Delete
	// +kubebuilder:default=Retain
	// +optional
	ReclaimPolicy DeletionPolicy `json:"reclaimPolicy,omitempty"`
}

// SharedDatasetSpec projects one platform-curated read-only dataset into the target
// namespace as a ReadOnlyMany PersistentVolumeClaim.
// +kubebuilder:validation:XValidation:rule="!has(self.storageClassName) || (size(self.storageClassName) > 0 && self.storageClassName.matches('^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$'))",message="sharedDatasets[].storageClassName must be a non-empty StorageClass name"
// +kubebuilder:validation:XValidation:rule="has(self.volumeName) || has(self.storageClassName)",message="sharedDatasets[] must set volumeName (static PV binding) or storageClassName (dynamic provisioning)"
type SharedDatasetSpec struct {
	// name is the platform dataset catalog name (DNS-1123 label).
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	Name string `json:"name"`
	// pvcName overrides the projected PVC name; it defaults to "dataset-<name>".
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	// +optional
	PVCName string `json:"pvcName,omitempty"`
	// volumeName binds the projected PVC to a specific pre-provisioned ReadOnlyMany PV.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$"
	// +optional
	VolumeName string `json:"volumeName,omitempty"`
	// storageClassName optionally selects the StorageClass for dynamic projection.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	StorageClassName string `json:"storageClassName,omitempty"`
	// size is the requested capacity; when empty and volumeName is set the bound PV
	// capacity is used, and non-positive values are rejected by the controller.
	// +optional
	Size *resource.Quantity `json:"size,omitempty"`
}

// NamespaceStorageSpec declares persistent volumes and read-only shared datasets
// projected into one Kubernetes Namespace (1:1 mapped by metadata.name).
// +kubebuilder:validation:XValidation:rule="!(has(self.volumes) && has(self.sharedDatasets)) || !self.volumes.exists(v, self.sharedDatasets.exists(s, (has(s.pvcName) && size(s.pvcName) > 0 ? s.pvcName : 'dataset-' + s.name) == v.name))",message="volumes[].name must not collide with a projected shared dataset PVC name"
type NamespaceStorageSpec struct {
	// storagePools lists StorageClass names allowed for this namespace's volumes.
	// Empty allows any StorageClass that exists in the cluster. Entries are enforced by
	// the controller against the StorageClasses present in the cluster.
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MaxLength=253
	// +optional
	StoragePools []string `json:"storagePools,omitempty"`
	// volumes declares read-write persistent data volumes for the namespace.
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	// +optional
	Volumes []StorageVolumeSpec `json:"volumes,omitempty"`
	// sharedDatasets projects platform-curated read-only datasets (models, weights,
	// tokenizers) as ReadOnlyMany PVCs labeled workspace.scclabs.dev/managed-dataset=true.
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	// +optional
	SharedDatasets []SharedDatasetSpec `json:"sharedDatasets,omitempty"`
}

// NamespaceStorageVolumeStatus reports the reconciled state of one projected volume or dataset.
type NamespaceStorageVolumeStatus struct {
	// name is the spec entry name (volume name or dataset name).
	Name string `json:"name"`
	// kind is "volume" or "sharedDataset".
	// +optional
	Kind string `json:"kind,omitempty"`
	// pvcName is the projected PersistentVolumeClaim name inside the namespace.
	// +optional
	PVCName string `json:"pvcName,omitempty"`
	// accessMode is the effective PVC access mode.
	// +optional
	AccessMode string `json:"accessMode,omitempty"`
	// phase is Bound, Pending, Missing, or Invalid.
	// +optional
	Phase string `json:"phase,omitempty"`
}

// NamespaceStorageStatus defines the observed state of NamespaceStorage.
type NamespaceStorageStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// volumes reports each projected volume and dataset.
	// +listType=map
	// +listMapKey=name
	// +optional
	Volumes []NamespaceStorageVolumeStatus `json:"volumes,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=nsstorage,categories=workspace
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].reason`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="NamespaceStorage name must be a DNS-1123 label matching the target Namespace"

// NamespaceStorage declares persistent volumes and read-only shared datasets for a
// Kubernetes Namespace matching metadata.name (standalone and Workspace-owned).
type NamespaceStorage struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec NamespaceStorageSpec `json:"spec"`

	// +optional
	Status NamespaceStorageStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// NamespaceStorageList contains a list of NamespaceStorage.
type NamespaceStorageList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []NamespaceStorage `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &NamespaceStorage{}, &NamespaceStorageList{})
		return nil
	})
}
