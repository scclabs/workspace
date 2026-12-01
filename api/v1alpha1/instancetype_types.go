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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// InstanceTypeSpec defines the compute shape of one selectable hardware flavor.
// It is a statically declared catalog entry: validation happens at admission
// time through CEL, so no controller or status is required.
// +kubebuilder:validation:XValidation:rule="quantity(string(self.cpu)).isGreaterThan(quantity('0'))",message="spec.cpu must be greater than zero"
// +kubebuilder:validation:XValidation:rule="quantity(string(self.memory)).isGreaterThan(quantity('0'))",message="spec.memory must be greater than zero"
// +kubebuilder:validation:XValidation:rule="!has(self.gpuModel) || size(self.gpuModel) == 0 || (has(self.gpu) && self.gpu > 0)",message="spec.gpuModel requires spec.gpu to be greater than zero"
// +kubebuilder:validation:XValidation:rule="!has(self.gpu) || self.gpu == 0 || (has(self.gpuModel) && size(self.gpuModel) != 0)",message="spec.gpuModel is required when spec.gpu is greater than zero"
type InstanceTypeSpec struct {
	// displayName is the human-readable console label, e.g. "8×H800 (112C / 960Gi)".
	// +optional
	DisplayName string `json:"displayName,omitempty"`
	// cpu is the requested CPU amount; fractional values such as "500m" are supported.
	CPU resource.Quantity `json:"cpu"`
	// memory is the requested memory, such as "64Gi".
	Memory resource.Quantity `json:"memory"`
	// gpu is the number of GPUs in this flavor (0 means a pure CPU flavor).
	// +kubebuilder:validation:Minimum=0
	// +optional
	GPU int32 `json:"gpu,omitempty"`
	// gpuModel is the accelerator model slug, e.g. h800 | a100 | rtx-5090.
	// +optional
	GPUModel string `json:"gpuModel,omitempty"`
	// ephemeralStorage is the local scratch disk size, e.g. "2Ti".
	// +optional
	EphemeralStorage *resource.Quantity `json:"ephemeralStorage,omitempty"`
	// sharedMemory is the recommended /dev/shm size for workloads using this instance type.
	// +optional
	SharedMemory *resource.Quantity `json:"sharedMemory,omitempty"`
	// rdma requests one RDMA device via the rdma/hca extended resource.
	// +optional
	RDMA bool `json:"rdma,omitempty"`
	// nodeSelector pins the flavor to matching nodes.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// tolerations carry the pool/bare-metal tolerations this flavor requires.
	// +optional
	// +listType=atomic
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=it,categories=workspace
// +kubebuilder:printcolumn:name="Display",type=string,JSONPath=`.spec.displayName`
// +kubebuilder:printcolumn:name="CPU",type=string,JSONPath=`.spec.cpu`
// +kubebuilder:printcolumn:name="Memory",type=string,JSONPath=`.spec.memory`
// +kubebuilder:printcolumn:name="GPU",type=integer,JSONPath=`.spec.gpu`
// +kubebuilder:printcolumn:name="GPUModel",type=string,JSONPath=`.spec.gpuModel`

// InstanceType is a compute flavor specification synthesized from cluster nodes or declared by admins.
type InstanceType struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of InstanceType.
	// +required
	Spec InstanceTypeSpec `json:"spec"`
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
