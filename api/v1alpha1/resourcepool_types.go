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

// ResourcePoolTaint declares a node taint enforced on nodes in a ResourcePool.
type ResourcePoolTaint struct {
	// key is the taint key.
	// +kubebuilder:validation:MinLength=1
	Key string `json:"key"`
	// value is the optional taint value.
	// +optional
	Value string `json:"value,omitempty"`
	// effect is NoSchedule, PreferNoSchedule or NoExecute.
	// +kubebuilder:validation:Enum=NoSchedule;PreferNoSchedule;NoExecute
	// +kubebuilder:default=NoSchedule
	// +optional
	Effect string `json:"effect,omitempty"`
}

// ResourcePoolAvailabilityKind classifies the physical node lifecycle SLA of a ResourcePool.
// +kubebuilder:validation:Enum=AlwaysOn;Tidal
type ResourcePoolAvailabilityKind string

const (
	// ResourcePoolAvailabilityAlwaysOn marks a 24x7 resident physical pool.
	ResourcePoolAvailabilityAlwaysOn ResourcePoolAvailabilityKind = "AlwaysOn"
	// ResourcePoolAvailabilityTidal marks a pool whose nodes leave on a recurring schedule or external command.
	ResourcePoolAvailabilityTidal ResourcePoolAvailabilityKind = "Tidal"
)

// ResourcePoolDesiredState allows external cross-cluster orchestrators to override cron windows.
// +kubebuilder:validation:Enum=Auto;Online;Drain;Offline
type ResourcePoolDesiredState string

const (
	ResourcePoolDesiredAuto    ResourcePoolDesiredState = "Auto"
	ResourcePoolDesiredOnline  ResourcePoolDesiredState = "Online"
	ResourcePoolDesiredDrain   ResourcePoolDesiredState = "Drain"
	ResourcePoolDesiredOffline ResourcePoolDesiredState = "Offline"
)

// ResourcePoolAvailabilityState reports the reconciled operational window of a ResourcePool.
// +kubebuilder:validation:Enum=Online;PreDrain;Draining;Drained;Offline
type ResourcePoolAvailabilityState string

const (
	ResourcePoolAvailabilityStateOnline   ResourcePoolAvailabilityState = "Online"
	ResourcePoolAvailabilityStatePreDrain ResourcePoolAvailabilityState = "PreDrain"
	ResourcePoolAvailabilityStateDraining ResourcePoolAvailabilityState = "Draining"
	ResourcePoolAvailabilityStateDrained  ResourcePoolAvailabilityState = "Drained"
	ResourcePoolAvailabilityStateOffline  ResourcePoolAvailabilityState = "Offline"
)

// ResourcePoolAvailabilitySpec declares tidal schedules, pre-drain windows, and admission policy.
type ResourcePoolAvailabilitySpec struct {
	// kind selects AlwaysOn (default) or Tidal.
	// +kubebuilder:validation:Enum=AlwaysOn;Tidal
	// +kubebuilder:default=AlwaysOn
	// +optional
	Kind ResourcePoolAvailabilityKind `json:"kind,omitempty"`
	// desiredState selects Auto (cron-driven) or an explicit Online | Drain | Offline override.
	// +kubebuilder:validation:Enum=Auto;Online;Drain;Offline
	// +kubebuilder:default=Auto
	// +optional
	DesiredState ResourcePoolDesiredState `json:"desiredState,omitempty"`
	// timezone is an IANA timezone name applied to Cron windows (defaults to Asia/Shanghai).
	// +kubebuilder:default=Asia/Shanghai
	// +optional
	Timezone string `json:"timezone,omitempty"`
	// onlineCron opens the tidal pool window (e.g. "0 21 * * *").
	// +optional
	OnlineCron string `json:"onlineCron,omitempty"`
	// drainStartCron starts the pre-drain / drain sequence (e.g. "30 7 * * *").
	// +optional
	DrainStartCron string `json:"drainStartCron,omitempty"`
	// offlineCron marks the target node handoff deadline (e.g. "0 8 * * *").
	// +optional
	OfflineCron string `json:"offlineCron,omitempty"`
	// preDrainSeconds holds new workloads without evicting running ones after drainStartCron.
	// +kubebuilder:validation:Minimum=0
	// +optional
	PreDrainSeconds *int32 `json:"preDrainSeconds,omitempty"`
	// gracePeriodSeconds sets the default SIGTERM checkpoint window injected into tidal workloads.
	// +kubebuilder:validation:Minimum=0
	// +optional
	GracePeriodSeconds *int32 `json:"gracePeriodSeconds,omitempty"`
	// allowedWorkloads restricts workload kinds admitted on this pool.
	// +optional
	AllowedWorkloads []string `json:"allowedWorkloads,omitempty"`
}

// ResourcePoolSpec declares physical node membership, provisioning tier, and hardware profile.
type ResourcePoolSpec struct {
	// displayName is shown in the UI.
	// +optional
	DisplayName string `json:"displayName,omitempty"`
	// nodeSelector selects the nodes belonging to this pool.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// taints are enforced on member nodes and projected to Kueue ResourceFlavors.
	// +optional
	Taints []ResourcePoolTaint `json:"taints,omitempty"`
	// instanceTypes lists the InstanceType names offered by this pool.
	// +optional
	InstanceTypes []string `json:"instanceTypes,omitempty"`
	// rdmaEnabled marks the pool as having high-speed RDMA fabric.
	// +optional
	RDMAEnabled bool `json:"rdmaEnabled,omitempty"`
	// availability declares node lifecycle and day-night tidal scheduling windows.
	// +optional
	Availability *ResourcePoolAvailabilitySpec `json:"availability,omitempty"`
	// gpuModel records the normalized accelerator family slug (e.g. "h800", "5090", "cpu").
	// +optional
	GPUModel string `json:"gpuModel,omitempty"`
	// provisioning declares the mutually exclusive physical provisioning tier
	// ("ondemand" | "tidal" | "iaas-spot" | "shared-devbox").
	// +kubebuilder:validation:Enum=ondemand;tidal;iaas-spot;shared-devbox
	// +optional
	Provisioning string `json:"provisioning,omitempty"`
	// hotSpareNodes overrides the N+1 hot-spare node reserve deducted from sellable
	// elastic capacity for this pool.
	// +kubebuilder:validation:Minimum=0
	// +optional
	HotSpareNodes *int32 `json:"hotSpareNodes,omitempty"`
	// admissionCheck names a Kueue AdmissionCheck attached to queues consuming this pool's flavor.
	// +optional
	AdmissionCheck string `json:"admissionCheck,omitempty"`
	// iaasCapGPUs caps cloud autoscaler spot capacity advertised when provisioning is "iaas-spot".
	// +kubebuilder:validation:Minimum=0
	// +optional
	IaaSCapGPUs int32 `json:"iaasCapGPUs,omitempty"`
}

// ResourcePoolNodeSlot summarizes remaining schedulable and reclaimable capacity
// on one Ready, uncordoned node so multi-GPU availability avoids fragmentation overcounts.
type ResourcePoolNodeSlot struct {
	// node is the Kubernetes Node name.
	Node string `json:"node"`
	// totalCPU is whole allocatable CPU cores reported for this node.
	// +optional
	TotalCPU int32 `json:"totalCPU,omitempty"`
	// freeCPU is unrequested allocatable CPU cores on this node.
	// +optional
	FreeCPU int32 `json:"freeCPU,omitempty"`
	// reclaimableSpotCPU is CPU requested by reclaimable Spot/Tidal pods on this node.
	// +optional
	ReclaimableSpotCPU int32 `json:"reclaimableSpotCPU,omitempty"`
	// totalMemoryGiB is allocatable memory in GiB on this node.
	// +optional
	TotalMemoryGiB int32 `json:"totalMemoryGiB,omitempty"`
	// freeMemoryGiB is unrequested allocatable memory in GiB on this node.
	// +optional
	FreeMemoryGiB int32 `json:"freeMemoryGiB,omitempty"`
	// reclaimableSpotMemoryGiB is memory requested by reclaimable Spot/Tidal pods in GiB.
	// +optional
	ReclaimableSpotMemoryGiB int32 `json:"reclaimableSpotMemoryGiB,omitempty"`
	// freeGPU is unrequested allocatable GPUs on this node.
	// +optional
	FreeGPU int32 `json:"freeGPU,omitempty"`
	// reclaimableSpotGPU is GPUs requested by reclaimable low-priority Spot/Tidal pods.
	// +optional
	ReclaimableSpotGPU int32 `json:"reclaimableSpotGPU,omitempty"`
}

// Condition types of a ResourcePool.
const (
	ConditionPoolCapacity = "CapacityObserved"
	ConditionTidalWindow  = "TidalWindowOpen"
	ConditionPoolDrained  = "PoolDrained"
)

// ResourcePoolStatus defines the observed physical capacity and availability state of a ResourcePool.
type ResourcePoolStatus struct {
	// phase is Pending | Running | Degraded | Draining | Offline | Invalid.
	// +optional
	Phase string `json:"phase,omitempty"`
	// totalGPU is the total allocatable GPUs across matched nodes.
	// +optional
	TotalGPU int32 `json:"totalGPU,omitempty"`
	// allocatedGPU is the currently requested GPUs across matched nodes.
	// +optional
	AllocatedGPU int32 `json:"allocatedGPU,omitempty"`
	// freeGPU is the unrequested GPUs on schedulable nodes.
	// +optional
	FreeGPU int32 `json:"freeGPU,omitempty"`
	// reclaimableSpotGPU counts GPUs held by reclaimable Spot/Tidal pods on this pool's nodes.
	// +optional
	ReclaimableSpotGPU int32 `json:"reclaimableSpotGPU,omitempty"`
	// healthyNodes counts Ready matched nodes.
	// +optional
	HealthyNodes int32 `json:"healthyNodes,omitempty"`
	// totalNodes counts all matched nodes.
	// +optional
	TotalNodes int32 `json:"totalNodes,omitempty"`
	// hotSpareGPU reports the N+1 hot-spare GPU reserve withheld for fault self-healing on this pool.
	// +optional
	HotSpareGPU int32 `json:"hotSpareGPU,omitempty"`
	// nodeSlots records per-node remaining and reclaimable capacity for discrete startable slot calculation.
	// +optional
	NodeSlots []ResourcePoolNodeSlot `json:"nodeSlots,omitempty"`
	// availabilityState reports Online | PreDrain | Draining | Drained | Offline.
	// +optional
	AvailabilityState ResourcePoolAvailabilityState `json:"availabilityState,omitempty"`
	// schedulableNodes counts Ready, uncordoned nodes without warming or draining taints.
	// +optional
	SchedulableNodes int32 `json:"schedulableNodes,omitempty"`
	// schedulableGPU counts allocatable GPUs on currently schedulable nodes.
	// +optional
	SchedulableGPU int32 `json:"schedulableGPU,omitempty"`
	// drainingWorkloads counts active workload pods or VolumeAttachments blocking handoff.
	// +optional
	DrainingWorkloads int32 `json:"drainingWorkloads,omitempty"`
	// nextTransitionAt reports the next cron-scheduled availability transition timestamp.
	// +optional
	NextTransitionAt *metav1.Time `json:"nextTransitionAt,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// observedGeneration is the last reconciled generation.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=rp,categories=workspace
// +kubebuilder:printcolumn:name="Provisioning",type=string,JSONPath=`.spec.provisioning`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Nodes",type=integer,JSONPath=`.status.totalNodes`
// +kubebuilder:printcolumn:name="Healthy",type=integer,JSONPath=`.status.healthyNodes`
// +kubebuilder:printcolumn:name="GPU",type=integer,JSONPath=`.status.totalGPU`
// +kubebuilder:printcolumn:name="Free",type=integer,JSONPath=`.status.freeGPU`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 40",message="resource pool name must be a DNS label of at most 40 characters"

// ResourcePool is a pure physical supply group of compute nodes with provisioning tier,
// N+1 hot-spare accounting, per-node slot capacity, and optional Tidal availability windows.
type ResourcePool struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of ResourcePool.
	// +required
	Spec ResourcePoolSpec `json:"spec"`

	// status defines the observed state of ResourcePool.
	// +optional
	Status ResourcePoolStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ResourcePoolList contains a list of ResourcePool.
type ResourcePoolList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ResourcePool `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ResourcePool{}, &ResourcePoolList{})
		return nil
	})
}
