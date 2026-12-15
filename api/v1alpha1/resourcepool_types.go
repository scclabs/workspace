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

// ResourcePoolNodeCondition selects Node status conditions that flag a member node
// as hardware-unhealthy (e.g. NVIDIA Xid errors or NVLink/RDMA link-down written by
// Node Problem Detector or an external inspection agent).
type ResourcePoolNodeCondition struct {
	// type is the Node condition type (e.g. "GpuXidError", "RdmaLinkDown").
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Type string `json:"type"`
	// status is the condition status that flags the node unhealthy.
	// +kubebuilder:validation:Enum=True;False;Unknown
	// +kubebuilder:default=True
	// +optional
	Status string `json:"status,omitempty"`
	// reason optionally restricts matching to a specific Node condition Reason string.
	// Empty matches any reason for the given type and status.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Reason string `json:"reason,omitempty"`
}

// ResourcePoolHealthCheck declares how the operator recognizes hardware-degraded
// member nodes so they are excluded from sellable capacity. Detection is purely
// observational; only autoTaintUnhealthy mutates nodes, and only via the same
// managed-pool-taints ownership bookkeeping used for spec.taints.
// +kubebuilder:validation:XValidation:rule="(has(self.unhealthyNodeConditions) && size(self.unhealthyNodeConditions) > 0) || (has(self.unhealthyNodeLabels) && size(self.unhealthyNodeLabels) > 0) || (has(self.autoTaintUnhealthy) && self.autoTaintUnhealthy)",message="healthCheck must declare unhealthyNodeConditions, unhealthyNodeLabels, or enable autoTaintUnhealthy"
type ResourcePoolHealthCheck struct {
	// unhealthyNodeConditions lists Node status conditions that flag a node unhealthy.
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MaxItems=8
	UnhealthyNodeConditions []ResourcePoolNodeCondition `json:"unhealthyNodeConditions,omitempty"`
	// unhealthyNodeLabels lists node label key/value pairs that flag a node unhealthy.
	// +optional
	// +kubebuilder:validation:MaxProperties=8
	UnhealthyNodeLabels map[string]string `json:"unhealthyNodeLabels,omitempty"`
	// autoTaintUnhealthy adds workspace.scclabs.dev/hardware-unhealthy:NoSchedule to
	// unhealthy member nodes and removes it once the node recovers. Defaults to false so
	// the operator only excludes capacity without interrupting running workloads.
	// +optional
	AutoTaintUnhealthy *bool `json:"autoTaintUnhealthy,omitempty"`
}

// ResourcePoolSpec declares physical node membership, optional node taints,
// hardware profile, and optional N+1 hot-spare node reserve.
type ResourcePoolSpec struct {
	// displayName is shown in the UI.
	// +optional
	DisplayName string `json:"displayName,omitempty"`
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
	// elastic capacity for this pool. When omitted, cluster defaultHotSpareNodes applies
	// only if at least one tenant holds guaranteed GPUs in this hardware family.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=10000
	// +optional
	HotSpareNodes *int32 `json:"hotSpareNodes,omitempty"`
	// topologyName optionally references an existing Kueue Topology, or overrides the
	// name of the Kueue Topology projected from topologyLevels. When topologyLevels is
	// set and topologyName is empty, the controller projects a Topology named
	// naming.PoolTopologyName(pool.Name). When only topologyName is set, the projected
	// ResourceFlavor references that existing external Kueue Topology.
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	// +kubebuilder:validation:MaxLength=63
	// +optional
	TopologyName string `json:"topologyName,omitempty"`
	// topologyLevels optionally lists node label keys ordered from broadest to narrowest
	// (e.g. ["nvidia.com/superpod-su", "kubernetes.io/hostname"]) from which
	// CohortProjectionReconciler projects a Kueue Topology for Topology-Aware Scheduling.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=8
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=317
	// +kubebuilder:validation:XValidation:rule="self.all(l, l.matches('^([a-z0-9]([-a-z0-9]*[a-z0-9])?(\\\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*/)?[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$')) && self.all(l, self.filter(x, x == l).size() == 1)",message="topologyLevels entries must be unique valid Kubernetes node label keys"
	TopologyLevels []string `json:"topologyLevels,omitempty"`
	// healthCheck optionally excludes hardware-degraded member nodes (Xid/ECC errors,
	// NVLink/RDMA link-down) from sellable capacity and optionally auto-taints them.
	// +optional
	HealthCheck *ResourcePoolHealthCheck `json:"healthCheck,omitempty"`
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
	// reclaimableSpotCPU is CPU requested by reclaimable Spot pods on this node.
	// +optional
	ReclaimableSpotCPU int32 `json:"reclaimableSpotCPU,omitempty"`
	// totalMemoryGiB is allocatable memory in GiB on this node.
	// +optional
	TotalMemoryGiB int32 `json:"totalMemoryGiB,omitempty"`
	// freeMemoryGiB is unrequested allocatable memory in GiB on this node.
	// +optional
	FreeMemoryGiB int32 `json:"freeMemoryGiB,omitempty"`
	// reclaimableSpotMemoryGiB is memory requested by reclaimable Spot pods in GiB.
	// +optional
	ReclaimableSpotMemoryGiB int32 `json:"reclaimableSpotMemoryGiB,omitempty"`
	// freeGPU is unrequested allocatable GPUs on this node.
	// +optional
	FreeGPU int32 `json:"freeGPU,omitempty"`
	// reclaimableSpotGPU is GPUs requested by reclaimable low-priority Spot pods.
	// +optional
	ReclaimableSpotGPU int32 `json:"reclaimableSpotGPU,omitempty"`
}

// Condition types of a ResourcePool.
const (
	ConditionPoolCapacity = "CapacityObserved"
)

// ResourcePoolStatus defines the observed physical capacity of a ResourcePool.
type ResourcePoolStatus struct {
	// phase is Pending | Running | Degraded.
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
	// reclaimableSpotGPU counts GPUs held by reclaimable Spot pods on this pool's nodes.
	// +optional
	ReclaimableSpotGPU int32 `json:"reclaimableSpotGPU,omitempty"`
	// healthyNodes counts Ready matched nodes.
	// +optional
	HealthyNodes int32 `json:"healthyNodes,omitempty"`
	// unhealthyNodes counts matched nodes flagged by spec.healthCheck or carrying the
	// workspace.scclabs.dev/hardware-unhealthy taint.
	// +optional
	UnhealthyNodes int32 `json:"unhealthyNodes,omitempty"`
	// unhealthyNodeNames lists up to 20 hardware-unhealthy node names for fast triage;
	// the full set is exported through workspace_resourcepool_unhealthy_nodes.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=20
	UnhealthyNodeNames []string `json:"unhealthyNodeNames,omitempty"`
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
	// freeGPUBuckets aggregates the number of schedulable nodes by discrete free GPU
	// count bucket (e.g. "0", "1", "2", "4", "8") so large pools remain compact under etcd limits.
	// +optional
	FreeGPUBuckets map[string]int32 `json:"freeGPUBuckets,omitempty"`
	// nodeSlotsTruncated reports that nodeSlots was capped to keep the ResourcePool status
	// safely below etcd's object size limit; consult freeGPUBuckets for cluster-wide counts.
	// +optional
	NodeSlotsTruncated bool `json:"nodeSlotsTruncated,omitempty"`
	// schedulableNodes counts Ready, uncordoned nodes without warming taints.
	// +optional
	SchedulableNodes int32 `json:"schedulableNodes,omitempty"`
	// schedulableGPU counts allocatable GPUs on currently schedulable nodes.
	// +optional
	SchedulableGPU int32 `json:"schedulableGPU,omitempty"`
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
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Nodes",type=integer,JSONPath=`.status.totalNodes`
// +kubebuilder:printcolumn:name="Healthy",type=integer,JSONPath=`.status.healthyNodes`
// +kubebuilder:printcolumn:name="GPU",type=integer,JSONPath=`.status.totalGPU`
// +kubebuilder:printcolumn:name="Free",type=integer,JSONPath=`.status.freeGPU`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 40",message="resource pool name must be a DNS label of at most 40 characters"

// ResourcePool is a pure physical supply group of compute nodes with optional
// taint enforcement, N+1 hot-spare accounting, and per-node slot capacity.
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
