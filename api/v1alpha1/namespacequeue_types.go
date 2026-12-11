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

// NamespaceQueueSpec configures Kueue queues, hardware pool access, and default
// admission queue/instance-type metadata for a Kubernetes Namespace (1:1 mapped by metadata.name).
type NamespaceQueueSpec struct {
	// suspend freezes compute queues by setting stopPolicy on every managed ClusterQueue.
	// +optional
	Suspend bool `json:"suspend,omitempty"`
	// suspendPolicy selects the Kueue ClusterQueue stopPolicy when suspend is true:
	// Hold (default, blocks new admissions) or HoldAndDrain (also evicts running workloads).
	// +kubebuilder:default=Hold
	// +optional
	SuspendPolicy SuspendPolicy `json:"suspendPolicy,omitempty"`
	// resourcePools lists physical ResourcePool names this namespace may target
	// (empty allows all pools).
	// +optional
	ResourcePools []string `json:"resourcePools,omitempty"`
	// WorkspaceComputeSpec embeds queue enablement, default queue/instance-type,
	// instanceTypePolicy, fair-sharing weight, cohort, execution time limit,
	// guarantees, opportunistic spot caps, and default job TTL.
	WorkspaceComputeSpec `json:",inline"`
}

// NamespaceQueueStatus defines the observed Kueue queue state of a NamespaceQueue.
type NamespaceQueueStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// clusterQueue is the default Kueue ClusterQueue (e.g. "<ns>-ondemand" or "<ns>-spot").
	// +optional
	ClusterQueue string `json:"clusterQueue,omitempty"`
	// localQueue is the effective default LocalQueue ("ondemand" or "spot").
	// +optional
	LocalQueue string `json:"localQueue,omitempty"`
	// queues lists all Kueue LocalQueues provisioned for this namespace.
	// +optional
	// +listType=map
	// +listMapKey=name
	Queues []QueueStatus `json:"queues,omitempty"`
	// allocatedGPUs tracks active OnDemand GPU allocations per hardware family key.
	// +optional
	AllocatedGPUs map[string]int32 `json:"allocatedGPUs,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=nsqueue,categories=workspace
// +kubebuilder:printcolumn:name="DefaultQueue",type=string,JSONPath=`.status.localQueue`
// +kubebuilder:printcolumn:name="Suspended",type=boolean,JSONPath=`.spec.suspend`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].reason`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="NamespaceQueue name must be a DNS-1123 label matching the target Namespace"

// NamespaceQueue attaches Kueue ClusterQueues/LocalQueues, ResourcePool allowlists,
// and default queue/instance-type labels to a Kubernetes Namespace matching metadata.name.
type NamespaceQueue struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec NamespaceQueueSpec `json:"spec"`

	// +optional
	Status NamespaceQueueStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// NamespaceQueueList contains a list of NamespaceQueue.
type NamespaceQueueList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []NamespaceQueue `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &NamespaceQueue{}, &NamespaceQueueList{})
		return nil
	})
}
