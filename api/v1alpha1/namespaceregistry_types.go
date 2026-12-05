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

// PushSecretMode controls whether NamespaceRegistry provisions a Harbor push Secret.
// +kubebuilder:validation:Enum=None;SameNamespace
type PushSecretMode string

const (
	// PushSecretNone provisions only a pull Secret (default).
	PushSecretNone PushSecretMode = "None"
	// PushSecretSameNamespace also provisions a push Secret in the same Namespace.
	PushSecretSameNamespace PushSecretMode = "SameNamespace"
)

// NamespaceRegistrySpec configures self-service Harbor project provisioning
// for the Namespace containing this singleton resource (metadata.name == "default").
type NamespaceRegistrySpec struct {
	// attachToDefaultSA appends the managed pull Secret to the Namespace's default
	// ServiceAccount imagePullSecrets (defaults to true when omitted).
	// +optional
	AttachToDefaultSA *bool `json:"attachToDefaultSA,omitempty"`
	// pushSecret controls whether a push robot Secret is written into the same Namespace.
	// Defaults to None.
	// +kubebuilder:default=None
	// +optional
	PushSecret PushSecretMode `json:"pushSecret,omitempty"`
	// deletionPolicy controls whether deleting this resource deletes the Harbor project
	// when empty and owned by this Namespace. Defaults to Retain.
	// +kubebuilder:default=Retain
	// +optional
	DeletionPolicy DeletionPolicy `json:"deletionPolicy,omitempty"`
}

// NamespaceRegistryStatus defines the observed state of NamespaceRegistry.
type NamespaceRegistryStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	WorkspaceRegistryStatus `json:",inline"`

	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=nsreg,categories=workspace
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Project",type=string,JSONPath=`.status.project`
// +kubebuilder:printcolumn:name="OCI",type=string,JSONPath=`.status.ociPrefix`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name == 'default'",message="NamespaceRegistry is a per-namespace singleton whose metadata.name must be 'default'"

// NamespaceRegistry enables self-service Harbor project provisioning and exposes
// non-sensitive OCI/console connection details inside a tenant Namespace.
type NamespaceRegistry struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec NamespaceRegistrySpec `json:"spec"`

	// +optional
	Status NamespaceRegistryStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// NamespaceRegistryList contains a list of NamespaceRegistry.
type NamespaceRegistryList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []NamespaceRegistry `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &NamespaceRegistry{}, &NamespaceRegistryList{})
		return nil
	})
}
