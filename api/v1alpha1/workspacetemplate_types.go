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

// TemplateSyncPolicy controls whether a Workspace re-applies WorkspaceTemplate
// defaults when the referenced template changes.
// +kubebuilder:validation:Enum=Once;Continuous
type TemplateSyncPolicy string

const (
	// TemplateSyncOnce applies template defaults at creation and then stops tracking
	// the template, protecting existing production tenants from template edits (default).
	TemplateSyncOnce TemplateSyncPolicy = "Once"
	// TemplateSyncContinuous re-merges template defaults whenever the template changes.
	TemplateSyncContinuous TemplateSyncPolicy = "Continuous"
)

// WorkspaceTemplateRef references a cluster-scoped WorkspaceTemplate whose defaults
// are merged into this Workspace.
// +kubebuilder:validation:XValidation:rule="!has(self.syncPolicy) || size(self.syncPolicy) == 0 || self.syncPolicy in ['Once', 'Continuous']",message="templateRef.syncPolicy must be Once or Continuous"
type WorkspaceTemplateRef struct {
	// name is the WorkspaceTemplate name (DNS-1123 subdomain).
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$"
	Name string `json:"name"`
	// syncPolicy selects whether template defaults are applied once (default) or
	// re-merged continuously whenever the template changes.
	// +kubebuilder:default=Once
	// +optional
	SyncPolicy TemplateSyncPolicy `json:"syncPolicy,omitempty"`
}

// WorkspaceTemplateDefaults holds the Workspace field defaults a template presets.
// Every field is optional: only explicitly set defaults are merged into a Workspace,
// and explicitly configured Workspace fields always win.
type WorkspaceTemplateDefaults struct {
	// network presets isolation, egress, and gateway defaults.
	// +optional
	Network *WorkspaceNetworkSpec `json:"network,omitempty"`
	// quota presets ResourceQuota, StorageClass, and LimitRange defaults.
	// +optional
	Quota *WorkspaceQuota `json:"quota,omitempty"`
	// compute presets Kueue queue, InstanceType policy, and Spot defaults.
	// +optional
	Compute *WorkspaceComputeSpec `json:"compute,omitempty"`
	// storagePools presets the StorageClass allowlist for the workspace namespace.
	// +kubebuilder:validation:MaxItems=64
	// +optional
	StoragePools []string `json:"storagePools,omitempty"`
	// resourcePools presets the ResourcePool allowlist for the workspace namespace.
	// +kubebuilder:validation:MaxItems=64
	// +optional
	ResourcePools []string `json:"resourcePools,omitempty"`
	// deletionProtection presets spec.deletionProtection on the Workspace.
	// +optional
	DeletionProtection *bool `json:"deletionProtection,omitempty"`
	// lifecycle presets expiry freeze and grace-period defaults.
	// +optional
	Lifecycle *WorkspaceLifecycleSpec `json:"lifecycle,omitempty"`
}

// WorkspaceTemplateSpec defines the desired state of WorkspaceTemplate.
type WorkspaceTemplateSpec struct {
	// displayName is a human-readable tier name shown in the UI and kubectl output.
	// +kubebuilder:validation:MaxLength=256
	// +optional
	DisplayName string `json:"displayName,omitempty"`
	// description documents the tier's intent and the defaults it applies.
	// +kubebuilder:validation:MaxLength=4096
	// +optional
	Description string `json:"description,omitempty"`
	// defaults are merged into a Workspace that references this template.
	// +required
	Defaults WorkspaceTemplateDefaults `json:"defaults"`
}

// WorkspaceTemplateStatus defines the observed state of WorkspaceTemplate.
type WorkspaceTemplateStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=wst,categories=workspace
// +kubebuilder:printcolumn:name="Display",type=string,JSONPath=`.spec.displayName`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$') && size(self.metadata.name) <= 253 && !self.metadata.name.contains('..')",message="WorkspaceTemplate name must be a DNS-1123 subdomain"

// WorkspaceTemplate declares one reusable Workspace tier (network, quota, compute,
// deletion-protection, and lifecycle defaults) that Workspaces may reference.
type WorkspaceTemplate struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of WorkspaceTemplate
	// +required
	Spec WorkspaceTemplateSpec `json:"spec"`

	// status defines the observed state of WorkspaceTemplate
	// +optional
	Status WorkspaceTemplateStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// WorkspaceTemplateList contains a list of WorkspaceTemplate.
type WorkspaceTemplateList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []WorkspaceTemplate `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &WorkspaceTemplate{}, &WorkspaceTemplateList{})
		return nil
	})
}
