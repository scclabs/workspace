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

// NamespaceNetworkSpec configures standalone network isolation and egress policy
// for an existing Kubernetes Namespace (1:1 mapped by metadata.name).
// +kubebuilder:validation:XValidation:rule="!has(self.gatewayAccessMode) || size(self.gatewayAccessMode) == 0 || self.gatewayAccessMode == 'Shared'",message="NamespaceNetwork only supports gatewayAccessMode Shared"
// +kubebuilder:validation:XValidation:rule="(!has(self.egressMode) || self.egressMode != 'DenyAll') || ((!has(self.egressAllowCIDRs) || size(self.egressAllowCIDRs) == 0) && (!has(self.egressAllowDomains) || size(self.egressAllowDomains) == 0))",message="egressAllowCIDRs and egressAllowDomains must be empty when egressMode is DenyAll"
type NamespaceNetworkSpec struct {
	WorkspaceNetworkSpec `json:",inline"`

	// ingressAllowNamespaces lists additional Kubernetes Namespace names allowed to
	// initiate ingress connections into this namespace when isolateCrossWorkspace is true.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	IngressAllowNamespaces []string `json:"ingressAllowNamespaces,omitempty"`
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
