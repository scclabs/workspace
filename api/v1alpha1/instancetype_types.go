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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// InstanceTypeToleration mirrors a corev1.Toleration required by this flavor.
type InstanceTypeToleration struct {
	Key string `json:"key,omitempty"`
	// +kubebuilder:validation:Enum=Equal;Exists
	// +optional
	Operator string `json:"operator,omitempty"`
	Value    string `json:"value,omitempty"`
	// +kubebuilder:validation:Enum=NoSchedule;PreferNoSchedule;NoExecute
	// +optional
	Effect string `json:"effect,omitempty"`
}

// InstanceTypeSpec defines the compute shape of one selectable hardware flavor.
type InstanceTypeSpec struct {
	// displayName is the human-readable console label, e.g. "8×H800 (112C / 960Gi)".
	// +optional
	DisplayName string `json:"displayName,omitempty"`
	// cpu is the requested CPU cores.
	// +kubebuilder:validation:Minimum=1
	CPU int32 `json:"cpu"`
	// memory is the requested memory, either a plain byte count or a Kubernetes quantity such as "64Gi".
	// +kubebuilder:validation:MinLength=1
	Memory string `json:"memory"`
	// gpu is the number of GPUs in this flavor.
	// +kubebuilder:validation:Minimum=0
	// +optional
	GPU *int32 `json:"gpu,omitempty"`
	// gpuType is the accelerator model, e.g. H800 | A100 | RTX-5090.
	// +optional
	GPUType string `json:"gpuType,omitempty"`
	// gpuMemoryGiB is the per-card memory in GiB.
	// +kubebuilder:validation:Minimum=0
	// +optional
	GPUMemoryGiB int32 `json:"gpuMemoryGiB,omitempty"`
	// ephemeralStorage is the local scratch disk size, e.g. "2Ti".
	// +optional
	EphemeralStorage string `json:"ephemeralStorage,omitempty"`
	// systemDiskGiB is the persistent system disk size for interactive sandboxes/devboxes.
	// +kubebuilder:validation:Minimum=0
	// +optional
	SystemDiskGiB int32 `json:"systemDiskGiB,omitempty"`
	// sharedMemory is the recommended /dev/shm size for workloads using this instance type.
	// +optional
	SharedMemory string `json:"sharedMemory,omitempty"`
	// rdma requests one RDMA device via the rdma/hca extended resource.
	// +optional
	RDMA bool `json:"rdma,omitempty"`
	// nodeSelector pins the flavor to matching nodes.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// toleration carries the pool/bare-metal toleration this flavor requires.
	// +optional
	Toleration *InstanceTypeToleration `json:"toleration,omitempty"`
}

// InstanceTypeStatus reports validation state for an InstanceType flavor.
type InstanceTypeStatus struct {
	// phase is Ready | Invalid.
	// +optional
	Phase string `json:"phase,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// observedGeneration is the last validated generation.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// ConditionValid reports whether an InstanceType specification is valid.
const ConditionValid = "Valid"

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=it,categories=workspace
// +kubebuilder:printcolumn:name="Display",type=string,JSONPath=`.spec.displayName`
// +kubebuilder:printcolumn:name="CPU",type=integer,JSONPath=`.spec.cpu`
// +kubebuilder:printcolumn:name="Memory",type=string,JSONPath=`.spec.memory`
// +kubebuilder:printcolumn:name="GPU",type=integer,JSONPath=`.spec.gpu`
// +kubebuilder:printcolumn:name="GPUType",type=string,JSONPath=`.spec.gpuType`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`

// InstanceType is a compute flavor specification synthesized from cluster nodes or declared by admins.
type InstanceType struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of InstanceType.
	// +required
	Spec InstanceTypeSpec `json:"spec"`

	// status defines the observed state of InstanceType.
	// +optional
	Status InstanceTypeStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// InstanceTypeList contains a list of InstanceType.
type InstanceTypeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []InstanceType `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &InstanceType{}, &InstanceTypeList{})
		return nil
	})
}
