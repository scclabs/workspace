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
// +kubebuilder:validation:XValidation:rule="!(has(self.ondemandEnabled) && !self.ondemandEnabled && has(self.spot) && has(self.spot.enabled) && !self.spot.enabled)",message="at least one of ondemand or spot queue must be enabled"
// +kubebuilder:validation:XValidation:rule="!has(self.defaultQueue) || size(self.defaultQueue) == 0 || (self.defaultQueue == 'ondemand' && (!has(self.ondemandEnabled) || self.ondemandEnabled)) || (self.defaultQueue == 'spot' && (!has(self.spot) || !has(self.spot.enabled) || self.spot.enabled))",message="spec.defaultQueue must select an enabled ondemand or spot queue"
// +kubebuilder:validation:XValidation:rule="!(has(self.ondemandEnabled) && !self.ondemandEnabled && has(self.guarantees) && size(self.guarantees) > 0)",message="guarantees cannot be configured when ondemandEnabled is false"
// +kubebuilder:validation:XValidation:rule="!has(self.maxExecutionTime) || duration(self.maxExecutionTime) >= duration('1s')",message="maxExecutionTime must be a positive duration of at least 1s"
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
	// defaultQueue selects the LocalQueue automatically injected onto workloads
	// that omit kueue.x-k8s.io/queue-name ("ondemand" or "spot").
	// Empty inherits platform compute.defaultQueue (or falls back to the enabled queue).
	// +kubebuilder:validation:Enum=ondemand;spot
	// +optional
	DefaultQueue string `json:"defaultQueue,omitempty"`
	// defaultInstanceType optionally names a fallback InstanceType projected onto the
	// Namespace for webhook injection when a workload omits workspace.scclabs.dev/instance-type.
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$"
	// +kubebuilder:validation:MaxLength=63
	// +optional
	DefaultInstanceType string `json:"defaultInstanceType,omitempty"`
	// instanceTypePolicy controls whether standalone NamespaceQueue projects Strict or Optional
	// workspace.scclabs.dev/instance-type-policy onto the Namespace. When omitted on a standalone
	// NamespaceQueue, defaults to Optional (unless the Namespace already carries an explicit policy label)
	// so pre-existing native workloads continue admitting safely.
	// +kubebuilder:validation:Enum=Strict;Optional
	// +optional
	InstanceTypePolicy InstanceTypePolicy `json:"instanceTypePolicy,omitempty"`
	// ondemandEnabled controls whether this namespace receives a managed "ondemand" queue.
	// When nil, inherits platform compute.ondemandEnabled (defaults to true; false on tidal/spot-only clusters).
	// +optional
	OnDemandEnabled *bool `json:"ondemandEnabled,omitempty"`
	// fairSharingWeight optionally sets the Kueue FairSharing weight for this namespace's
	// ClusterQueues within its cohort (higher weight receives proportionally more borrowed quota).
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10000
	// +optional
	FairSharingWeight *int32 `json:"fairSharingWeight,omitempty"`
	// cohort optionally assigns this namespace's ClusterQueues to an intermediate department
	// Kueue Cohort (parented under root-gpu-pool) instead of directly under root-gpu-pool.
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:XValidation:rule="self != 'root-gpu-pool'",message="cohort must not be the reserved root cohort 'root-gpu-pool'"
	// +optional
	Cohort string `json:"cohort,omitempty"`
	// maxExecutionTime optionally sets the default maximum workload execution time for the
	// ondemand queue (and fallback for spot when spot.maxExecutionTime is unset).
	// +optional
	MaxExecutionTime *metav1.Duration `json:"maxExecutionTime,omitempty"`
	// guarantees declares per-accelerator logical guaranteed GPUs, borrowing limits,
	// and lending limits in the shared compute cohort. Entries are keyed by
	// (gpuModel, rdma); GPU families omitted here default to borrowingLimit=0 on ondemand.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	Guarantees []WorkspaceComputeQuota `json:"guarantees,omitempty"`
	// spot configures opportunistic Spot queue caps per hardware family.
	// +optional
	Spot *WorkspaceSpotQuota `json:"spot,omitempty"`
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
