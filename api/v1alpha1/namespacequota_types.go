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

// NamespaceQuotaSpec configures a standalone ResourceQuota and StorageClass
// allowlist for an existing Kubernetes Namespace (1:1 mapped by metadata.name).
type NamespaceQuotaSpec struct {
	// suspend freezes new Pod creation by setting pods: "0" in ResourceQuota
	// without evicting running Pods or deleting persistent storage.
	// +optional
	Suspend bool `json:"suspend,omitempty"`
	// storagePools lists StorageClass names allowed in this namespace.
	// Empty allows all StorageClasses; non-empty zeroes PVC quota for all other StorageClasses.
	// +optional
	StoragePools []string `json:"storagePools,omitempty"`
	// applyPlatformDefaults merges platform defaultQuota object counts (e.g. count/secrets,
	// count/services, NodePorts, LoadBalancers) into the managed ResourceQuota.
	// Set automatically for non-adopted Workspaces; defaults to false for standalone namespaces.
	// +optional
	ApplyPlatformDefaults bool `json:"applyPlatformDefaults,omitempty"`
	// quota caps namespace resources (pods, CPU, memory, GPUs, storage, per-StorageClass limits).
	// +optional
	Quota WorkspaceQuota `json:"quota,omitempty"`
}

// NamespaceQuotaStatus defines the observed state of NamespaceQuota.
type NamespaceQuotaStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=nsquota,categories=workspace
// +kubebuilder:printcolumn:name="Suspended",type=boolean,JSONPath=`.spec.suspend`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].reason`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="NamespaceQuota name must be a DNS-1123 label matching the target Namespace"

// NamespaceQuota attaches standalone ResourceQuota and StorageClass allowlist
// enforcement to an existing Kubernetes Namespace whose name matches metadata.name.
type NamespaceQuota struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec NamespaceQuotaSpec `json:"spec"`

	// +optional
	Status NamespaceQuotaStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// NamespaceQuotaList contains a list of NamespaceQuota.
type NamespaceQuotaList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []NamespaceQuota `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &NamespaceQuota{}, &NamespaceQuotaList{})
		return nil
	})
}
