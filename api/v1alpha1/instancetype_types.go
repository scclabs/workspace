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

// RDMAMode defines how RDMA devices and network namespaces are wired into a Pod.
// HostNetwork is intentionally excluded so tenant Pods never share the host network namespace.
// +kubebuilder:validation:Enum=Multus;IB
type RDMAMode string

const (
	// RDMAModeMultus is the RoCE secondary-CNI mode:
	// injects RDMA extended resources and Pod CNI/IPAM annotations.
	RDMAModeMultus RDMAMode = "Multus"
	// RDMAModeIB is the InfiniBand mode: injects RDMA extended resources only.
	RDMAModeIB RDMAMode = "IB"
)

// InstanceTypeRDMASpec configures Pod-level RDMA injection for full-node GPU InstanceTypes
// when a multi-node workload explicitly opts in via workspace.scclabs.dev/rdma=true.
// +kubebuilder:validation:XValidation:rule="size(self.resources) > 0 && self.resources.all(k, k.contains('/') && !k.startsWith('/') && !k.endsWith('/') && !k.startsWith('kubernetes.io/') && !k.startsWith('k8s.io/') && !k.contains('.kubernetes.io/') && !k.contains('.k8s.io/') && !(k in ['cpu', 'memory', 'ephemeral-storage', 'nvidia.com/gpu', 'amd.com/gpu']) && !k.startsWith('hugepages-') && !k.endsWith('/gpu') && !k.startsWith('huawei.com/Ascend') && !k.startsWith('nvidia.com/mig-'))",message="rdma.resources must declare at least one valid non-reserved RDMA extended resource name"
// +kubebuilder:validation:XValidation:rule="self.resources.all(k, quantity(string(self.resources[k])).isGreaterThan(quantity('0')))",message="rdma.resources quantities must be greater than zero"
// +kubebuilder:validation:XValidation:rule="self.resources.all(k, quantity(string(self.resources[k])).isInteger())",message="rdma.resources quantities must be whole integers"
// +kubebuilder:validation:XValidation:rule="!has(self.mode) || self.mode != 'IB' || !has(self.annotations) || size(self.annotations) == 0",message="rdma.annotations is only allowed when mode is Multus"
// +kubebuilder:validation:XValidation:rule="!has(self.mode) || self.mode != 'Multus' || (has(self.annotations) && size(self.annotations) > 0)",message="rdma.annotations is required when mode is Multus"
// +kubebuilder:validation:XValidation:rule="!has(self.annotations) || self.annotations.all(k, k == 'k8s.v1.cni.cncf.io/networks' || (!k.startsWith('workspace.scclabs.dev/') && !k.contains('.workspace.scclabs.dev/') && !k.contains('kubernetes.io/') && !k.contains('k8s.io/')))",message="rdma.annotations must only use k8s.v1.cni.cncf.io/networks or non-reserved CNI/IPAM annotations"
type InstanceTypeRDMASpec struct {
	// mode selects Multus (secondary CNI annotations + extended resources) or IB (extended resources only).
	// When omitted, defaults to Multus if annotations are set, otherwise IB.
	// +optional
	Mode RDMAMode `json:"mode,omitempty"`
	// resources declares extended RDMA device resources (e.g. rdma/hca: 1) injected
	// into the main container's requests and limits in all modes.
	// +required
	// +kubebuilder:validation:MinProperties=1
	// +kubebuilder:validation:MaxProperties=8
	Resources map[corev1.ResourceName]resource.Quantity `json:"resources"`
	// annotations declares Pod CNI annotations (e.g. k8s.v1.cni.cncf.io/networks)
	// injected when mode is Multus.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	Annotations map[string]string `json:"annotations,omitempty"`
}

// InstanceTypeSpec defines the compute shape of one selectable hardware flavor.
// It is a statically declared catalog entry: validation happens at admission
// time through CEL, so no controller or status is required.
// +kubebuilder:validation:XValidation:rule="quantity(string(self.cpu)).isGreaterThan(quantity('0'))",message="spec.cpu must be greater than zero"
// +kubebuilder:validation:XValidation:rule="quantity(string(self.memory)).isGreaterThan(quantity('0'))",message="spec.memory must be greater than zero"
// +kubebuilder:validation:XValidation:rule="!has(self.ephemeralStorage) || quantity(string(self.ephemeralStorage)).isGreaterThan(quantity('0'))",message="spec.ephemeralStorage must be greater than zero"
// +kubebuilder:validation:XValidation:rule="!has(self.gpuModel) || size(self.gpuModel) == 0 || (has(self.gpu) && self.gpu > 0)",message="spec.gpuModel requires spec.gpu to be greater than zero"
// +kubebuilder:validation:XValidation:rule="!has(self.gpu) || self.gpu == 0 || (has(self.gpuModel) && size(self.gpuModel) != 0)",message="spec.gpuModel is required when spec.gpu is greater than zero"
// +kubebuilder:validation:XValidation:rule="!has(self.rdma) || (has(self.gpu) && self.gpu > 0)",message="spec.rdma requires spec.gpu to be greater than zero"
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
	// rdma defines RDMA injection settings for full-node GPU flavors, activated
	// when a Pod explicitly sets workspace.scclabs.dev/rdma=true.
	// +optional
	RDMA *InstanceTypeRDMASpec `json:"rdma,omitempty"`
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
// +kubebuilder:printcolumn:name="RDMA",type=string,JSONPath=`.spec.rdma.mode`
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 63",message="InstanceType metadata.name must not exceed 63 characters (used as a Kubernetes label value)"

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
