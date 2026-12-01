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

// ResourcePoolProvisioning is the mutually exclusive physical provisioning tier of a pool.
// +kubebuilder:validation:Enum=ondemand;tidal;iaas-spot
type ResourcePoolProvisioning string

const (
	// ResourcePoolProvisioningOnDemand marks 24x7 resident physical capacity.
	ResourcePoolProvisioningOnDemand ResourcePoolProvisioning = "ondemand"
	// ResourcePoolProvisioningTidal marks capacity that follows a recurring online/drain window.
	ResourcePoolProvisioningTidal ResourcePoolProvisioning = "tidal"
	// ResourcePoolProvisioningIaaSSpot marks cloud provider spot capacity.
	ResourcePoolProvisioningIaaSSpot ResourcePoolProvisioning = "iaas-spot"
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

// ResourcePoolTidalSpec declares the day-night schedule of a Tidal pool.
type ResourcePoolTidalSpec struct {
	// desiredState selects Auto (cron-driven) or an explicit Online | Drain | Offline override.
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
}

// ResourcePoolIaaSSpotSpec declares cloud spot capacity and its provisioning admission check.
type ResourcePoolIaaSSpotSpec struct {
	// capGPUs caps the cloud autoscaler spot GPU capacity advertised for this pool.
	// +kubebuilder:validation:Minimum=0
	// +optional
	CapGPUs int32 `json:"capGPUs,omitempty"`
	// admissionCheck names a Kueue AdmissionCheck attached to queues consuming this pool's flavor.
	// +optional
	AdmissionCheck string `json:"admissionCheck,omitempty"`
}

// ResourcePoolSpec declares physical node membership, provisioning tier, and hardware profile.
// spec.provisioning is the single discriminated-union key: each provisioning tier owns its
// dedicated sub-block and no other tier-specific field may be set.
// +kubebuilder:validation:XValidation:rule="!has(self.hotSpareNodes) || self.provisioning == 'ondemand'",message="spec.hotSpareNodes is only allowed when provisioning is ondemand"
// +kubebuilder:validation:XValidation:rule="!has(self.tidal) || self.provisioning == 'tidal'",message="spec.tidal is only allowed when provisioning is tidal"
// +kubebuilder:validation:XValidation:rule="self.provisioning != 'tidal' || has(self.tidal)",message="spec.tidal is required when provisioning is tidal"
// +kubebuilder:validation:XValidation:rule="self.provisioning != 'tidal' || size(self.nodeSelector) > 0",message="spec.nodeSelector is required when provisioning is tidal"
// +kubebuilder:validation:XValidation:rule="!has(self.iaasSpot) || self.provisioning == 'iaas-spot'",message="spec.iaasSpot is only allowed when provisioning is iaas-spot"
// +kubebuilder:validation:XValidation:rule="self.provisioning != 'iaas-spot' || has(self.iaasSpot)",message="spec.iaasSpot is required when provisioning is iaas-spot"
type ResourcePoolSpec struct {
	// displayName is shown in the UI.
	// +optional
	DisplayName string `json:"displayName,omitempty"`
	// provisioning declares the physical provisioning tier of this pool.
	// +kubebuilder:default=ondemand
	// +optional
	Provisioning ResourcePoolProvisioning `json:"provisioning,omitempty"`
	// gpuModel records the normalized accelerator family slug (e.g. "h800", "5090", "cpu").
	// +optional
	GPUModel string `json:"gpuModel,omitempty"`
	// rdma marks the pool as having high-speed RDMA fabric.
	// +optional
	RDMA bool `json:"rdma,omitempty"`
	// nodeSelector selects the nodes belonging to this pool.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// taints are enforced on member nodes and projected to Kueue ResourceFlavors.
	// +optional
	// +listType=map
	// +listMapKey=key
	// +listMapKey=effect
	Taints []ResourcePoolTaint `json:"taints,omitempty"`
	// hotSpareNodes overrides the N+1 hot-spare node reserve deducted from sellable
	// elastic capacity for this ondemand pool.
	// +kubebuilder:validation:Minimum=0
	// +optional
	HotSpareNodes *int32 `json:"hotSpareNodes,omitempty"`
	// tidal declares node lifecycle and day-night tidal scheduling windows.
	// +optional
	Tidal *ResourcePoolTidalSpec `json:"tidal,omitempty"`
	// iaasSpot declares cloud spot capacity and admission policy.
	// +optional
	IaaSSpot *ResourcePoolIaaSSpotSpec `json:"iaasSpot,omitempty"`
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
	// +listType=map
	// +listMapKey=node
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
