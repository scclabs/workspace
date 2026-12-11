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

// PushSecretMode controls whether NamespaceRegistry provisions a Harbor push Secret.
// +kubebuilder:validation:Enum=None;SameNamespace;CompanionBuildNamespace
type PushSecretMode string

const (
	// PushSecretNone provisions only a pull Secret (default).
	PushSecretNone PushSecretMode = "None"
	// PushSecretSameNamespace also provisions a push Secret in the same Namespace.
	PushSecretSameNamespace PushSecretMode = "SameNamespace"
	// PushSecretCompanionBuildNamespace provisions a push Secret in the isolated
	// companion build Namespace (<ns>-build) and uses workspace-registry-pull / workspace-registry names.
	// Reserved for Workspace-managed or cluster-admin provisioned NamespaceRegistries.
	PushSecretCompanionBuildNamespace PushSecretMode = "CompanionBuildNamespace"
)

// NamespaceRegistrySpec configures self-service Harbor project provisioning
// for the Namespace containing this singleton resource (metadata.name == "default").
// +kubebuilder:validation:XValidation:rule="has(oldSelf.project) == has(self.project) && (!has(self.project) || oldSelf.project == self.project)",message="spec.project is immutable"
type NamespaceRegistrySpec struct {
	// enabled toggles Harbor project and credential provisioning for this namespace.
	// Defaults to true when omitted.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// project optionally overrides the Harbor project name.
	// Empty defaults to the operator projectPrefix + metadata.namespace.
	// Immutable once set or left empty. Restricted to cluster admins and Workspace controller.
	// +optional
	// +kubebuilder:validation:MinLength=2
	// +kubebuilder:validation:MaxLength=255
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9._]*[a-z0-9])?$"
	// +kubebuilder:validation:XValidation:rule="self != 'library'",message="spec.project must not use the reserved name library"
	Project string `json:"project,omitempty"`
	// storageQuota optionally caps Harbor project storage usage (e.g. "200Gi").
	// Empty uses the operator default (--harbor-storage-quota-bytes).
	// Restricted to cluster admins and Workspace controller.
	// +optional
	StorageQuota *resource.Quantity `json:"storageQuota,omitempty"`
	// allowAdopt permits binding to an existing Harbor project that does not carry
	// this namespace's ownership label. Restricted to cluster admins and Workspace controller.
	// +optional
	AllowAdopt bool `json:"allowAdopt,omitempty"`
	// oidcAdminGroup optionally names a Harbor OIDC user group to grant ProjectAdmin
	// access on this Harbor project. Restricted to cluster admins and Workspace controller.
	// +optional
	// +kubebuilder:validation:MaxLength=255
	OIDCAdminGroup string `json:"oidcAdminGroup,omitempty"`
	// attachToDefaultSA appends the managed pull Secret to the Namespace's default
	// ServiceAccount imagePullSecrets (defaults to true when omitted).
	// +optional
	AttachToDefaultSA *bool `json:"attachToDefaultSA,omitempty"`
	// pushSecret controls whether a push robot Secret is provisioned and where it is placed.
	// Defaults to None. CompanionBuildNamespace is restricted to cluster admins and Workspace controller.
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
