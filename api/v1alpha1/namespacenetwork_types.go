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

// NamespaceNetworkSpec configures standalone or Workspace-owned network isolation
// and egress policy for a Kubernetes Namespace (1:1 mapped by metadata.name).
type NamespaceNetworkSpec struct {
	WorkspaceNetworkSpec `json:",inline"`
	// egressProfiles references platform-defined egress allowlist groups
	// (workspace-platform network.egressProfiles). Only Tier 0 may define the
	// profiles themselves; tenants may only reference them by name.
	// Duplicate entries are rejected by listType=set.
	// +optional
	// +kubebuilder:validation:MaxItems=16
	// +listType=set
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=63
	// +kubebuilder:validation:items:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	// +kubebuilder:validation:XValidation:rule="self.all(p, p.size() > 0)",message="egressProfiles entries must be non-empty DNS-1123 labels"
	EgressProfiles []string `json:"egressProfiles,omitempty"`
	// injectProxy injects HTTP_PROXY/HTTPS_PROXY/NO_PROXY into Pods when one of
	// the referenced egressProfiles defines a platform httpProxy (defaults to false).
	// +optional
	InjectProxy *bool `json:"injectProxy,omitempty"`
}

// NamespaceNetworkStatus defines the observed state of NamespaceNetwork.
type NamespaceNetworkStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=nsnet,categories=workspace
// +kubebuilder:printcolumn:name="Egress",type=string,JSONPath=`.spec.egressMode`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].reason`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="NamespaceNetwork name must be a DNS-1123 label matching the target Namespace"

// NamespaceNetwork attaches standalone network isolation and egress policies to
// an existing Kubernetes Namespace whose name matches metadata.name.
type NamespaceNetwork struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec NamespaceNetworkSpec `json:"spec"`

	// +optional
	Status NamespaceNetworkStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// NamespaceNetworkList contains a list of NamespaceNetwork.
type NamespaceNetworkList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []NamespaceNetwork `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &NamespaceNetwork{}, &NamespaceNetworkList{})
		return nil
	})
}
