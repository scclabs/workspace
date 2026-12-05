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

// NamespaceObservabilitySpec configures monitoring endpoint discovery and optional
// MetricsTenant provisioning for the Namespace containing this singleton resource (metadata.name == "default").
type NamespaceObservabilitySpec struct {
	// grafanaRole sets the default Managed Grafana Organization role ("Viewer" or "Editor")
	// forwarded to MetricsTenant when the observability operator is installed.
	// +kubebuilder:validation:Enum=Viewer;Editor
	// +optional
	GrafanaRole string `json:"grafanaRole,omitempty"`
	// rotateID triggers a credential rotation on the underlying MetricsTenant when changed.
	// +kubebuilder:validation:MaxLength=128
	// +optional
	RotateID string `json:"rotateID,omitempty"`
}

// NamespaceObservabilityStatus defines the observed state of NamespaceObservability.
type NamespaceObservabilityStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// phase is Ready or Disabled.
	// +optional
	Phase string `json:"phase,omitempty"`

	WorkspaceObservabilityStatus `json:",inline"`

	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=nsobs,categories=workspace
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="MetricsURL",type=string,JSONPath=`.status.metricsURL`
// +kubebuilder:printcolumn:name="GrafanaURL",type=string,JSONPath=`.status.grafanaURL`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name == 'default'",message="NamespaceObservability is a per-namespace singleton whose metadata.name must be 'default'"

// NamespaceObservability exposes namespace-scoped Prometheus and Grafana
// connection endpoints inside a tenant Namespace.
type NamespaceObservability struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec NamespaceObservabilitySpec `json:"spec"`

	// +optional
	Status NamespaceObservabilityStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// NamespaceObservabilityList contains a list of NamespaceObservability.
type NamespaceObservabilityList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []NamespaceObservability `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &NamespaceObservability{}, &NamespaceObservabilityList{})
		return nil
	})
}
