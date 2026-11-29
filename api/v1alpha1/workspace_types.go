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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// GPUQuota is the number of GPUs of one class a Workspace may run at once.
type GPUQuota struct {
	// class is the InstanceType GPU class, e.g. rtx-5090.
	// +required
	// +kubebuilder:validation:MinLength=1
	Class string `json:"class"`
	// +required
	// +kubebuilder:validation:Minimum=0
	Count int32 `json:"count"`
}

// StorageClassQuota limits storage capacity and PVC count for one StorageClass.
type StorageClassQuota struct {
	// storageClassName is the Kubernetes StorageClass name.
	// +required
	// +kubebuilder:validation:MinLength=1
	StorageClassName string `json:"storageClassName"`
	// storage is the total requested capacity for PVCs using this StorageClass.
	// +optional
	Storage *resource.Quantity `json:"storage,omitempty"`
	// volumes is the maximum number of PVCs using this StorageClass.
	// +optional
	// +kubebuilder:validation:Minimum=0
	Volumes *int32 `json:"volumes,omitempty"`
}

// WorkspaceQuota limits what a Workspace may run and store. Unset fields take
// platform defaults where applicable.
type WorkspaceQuota struct {
	// gpus is the GPU quota per GPU class in the default ResourcePool when
	// poolQuotas and computeQuotas are unset.
	// +optional
	// +listType=map
	// +listMapKey=class
	GPUs []GPUQuota `json:"gpus,omitempty"`
	// cpu sets an explicit CPU request ceiling across the namespace.
	// +optional
	CPU *resource.Quantity `json:"cpu,omitempty"`
	// memory sets an explicit memory request ceiling across the namespace.
	// +optional
	Memory *resource.Quantity `json:"memory,omitempty"`
	// storage is the total requested size of all volumes.
	// +optional
	Storage *resource.Quantity `json:"storage,omitempty"`
	// maxStorageGiB caps persistent and shared storage in GiB when storage is unset (0 means default/unlimited).
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxStorageGiB int32 `json:"maxStorageGiB,omitempty"`
	// volumes is the maximum number of volumes (PVCs).
	// +optional
	Volumes *int32 `json:"volumes,omitempty"`
	// pods is the maximum number of pods.
	// +optional
	Pods *int32 `json:"pods,omitempty"`
	// maxPods caps simultaneously running pods in the workspace namespace when pods is unset.
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxPods int32 `json:"maxPods,omitempty"`
	// storageClasses limits capacity and PVC count per StorageClass.
	// +optional
	// +listType=map
	// +listMapKey=storageClassName
	StorageClasses []StorageClassQuota `json:"storageClasses,omitempty"`
	// extendedResources sets explicit quotas on extra hardware resources (e.g. rdma/roce_gids).
	// +optional
	ExtendedResources corev1.ResourceList `json:"extendedResources,omitempty"`
}

// PoolQuota binds a Workspace to a specific ResourcePool with pool-scoped limits.
type PoolQuota struct {
	// pool is the ResourcePool name (e.g. default, llm-exclusive, dev-shared).
	// +required
	// +kubebuilder:validation:MinLength=1
	Pool string `json:"pool"`
	// gpus is the GPU quota per GPU class for an Exclusive pool.
	// +optional
	// +listType=map
	// +listMapKey=class
	GPUs []GPUQuota `json:"gpus,omitempty"`
	// maxSandboxes is the maximum concurrent shared sandboxes in a Shared pool.
	// +optional
	// +kubebuilder:validation:Minimum=0
	MaxSandboxes *int32 `json:"maxSandboxes,omitempty"`
	// borrowingLimit limits how many extra GPUs this Workspace may borrow from the pool's Cohort.
	// +optional
	// +kubebuilder:validation:Minimum=0
	BorrowingLimit *int32 `json:"borrowingLimit,omitempty"`
	// lendingLimit limits how many unused nominal GPUs this Workspace may lend within the pool's Cohort.
	// +optional
	// +kubebuilder:validation:Minimum=0
	LendingLimit *int32 `json:"lendingLimit,omitempty"`
}

// WorkspaceComputeQuota declares logical guaranteed and elastic limits for one
// accelerator family inside the shared compute cohort.
type WorkspaceComputeQuota struct {
	// gpuModel is the normalized accelerator family slug (e.g. "h800", "rtx-5090", "cpu").
	// +kubebuilder:validation:MinLength=1
	GPUModel string `json:"gpuModel"`
	// rdma distinguishes RDMA-capable fabric nodes from non-RDMA nodes.
	// +optional
	RDMA bool `json:"rdma,omitempty"`
	// guaranteedGPUs is the logical nominalQuota protected from eviction (0 = pure elastic).
	// +kubebuilder:validation:Minimum=0
	// +optional
	GuaranteedGPUs int32 `json:"guaranteedGPUs,omitempty"`
	// borrowLimitGPUs caps additional GPUs borrowed from the shared cohort (nil = unlimited, 0 = forbid borrowing).
	// +kubebuilder:validation:Minimum=0
	// +optional
	BorrowLimitGPUs *int32 `json:"borrowLimitGPUs,omitempty"`
	// lendingLimitGPUs caps how many idle guaranteed GPUs may be lent out (nil = full lending, 0 = exclusive).
	// +kubebuilder:validation:Minimum=0
	// +optional
	LendingLimitGPUs *int32 `json:"lendingLimitGPUs,omitempty"`
}

// WorkspaceSpotQuota bounds opportunistic Spot queue consumption for one Workspace.
type WorkspaceSpotQuota struct {
	// enabled controls whether the workspace receives a managed "spot" queue (defaults to true).
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// allowTidal includes *-tidal ResourceFlavors in the Spot waterfall (defaults to true).
	// +optional
	AllowTidal *bool `json:"allowTidal,omitempty"`
	// allowIaaSSpot includes *-iaas-spot cloud spot ResourceFlavors at the tail of the waterfall.
	// +optional
	AllowIaaSSpot *bool `json:"allowIaaSSpot,omitempty"`
	// borrowLimitByFlavor caps simultaneous Spot GPUs per hardware family key (e.g. "h800-rdma": 32).
	// +optional
	BorrowLimitByFlavor map[string]int32 `json:"borrowLimitByFlavor,omitempty"`
}

// WorkspaceSubQueue declares an optional extra LocalQueue/ClusterQueue lane
// inside a Workspace beyond the built-in queues.
type WorkspaceSubQueue struct {
	// name is the Kueue LocalQueue name inside the workspace namespace (must not be "ondemand" or "spot").
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// displayName is an optional human-readable label.
	// +optional
	DisplayName string `json:"displayName,omitempty"`
	// queueClass selects "OnDemand" (default) or "Spot".
	// +kubebuilder:validation:Enum=OnDemand;Spot
	// +kubebuilder:default=OnDemand
	// +optional
	QueueClass string `json:"queueClass,omitempty"`
	// borrowLimitByFlavor caps borrowed GPUs per hardware family key (e.g. "h800-rdma": 4).
	// +optional
	BorrowLimitByFlavor map[string]int32 `json:"borrowLimitByFlavor,omitempty"`
}

// SpotConfig enables preemptible Spot workloads that borrow idle capacity from
// Exclusive ResourcePools with spotPolicy.lendIdleToSpot enabled.
// +kubebuilder:validation:XValidation:rule="!has(self.maxQueueDuration) || (duration(self.maxQueueDuration) >= duration('1h') && duration(self.maxQueueDuration) <= duration('12h'))",message="spot.maxQueueDuration must be between 1h and 12h"
type SpotConfig struct {
	// enabled allows workloads to submit to the workspace's spot LocalQueue.
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// gpus sets the maximum concurrent Spot GPUs per GPU class.
	// +optional
	// +listType=map
	// +listMapKey=class
	GPUs []GPUQuota `json:"gpus,omitempty"`
	// maxQueueDuration is the maximum waiting duration for a single Spot queueing attempt (1h to 12h).
	// +optional
	MaxQueueDuration *metav1.Duration `json:"maxQueueDuration,omitempty"`
	// maxRequeueCount limits how many times a preempted or starved Spot workload may re-enter the queue (0 to 3).
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3
	MaxRequeueCount *int32 `json:"maxRequeueCount,omitempty"`
}

// SharedVolumeSpec configures the workspace-scoped RWX shared PersistentVolumeClaim.
type SharedVolumeSpec struct {
	// enabled overrides the platform default for provisioning the workspace-shared PVC.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// size overrides the platform default shared volume size.
	// +optional
	Size *resource.Quantity `json:"size,omitempty"`
	// storageClassName overrides the platform default RWX StorageClass.
	// +optional
	StorageClassName string `json:"storageClassName,omitempty"`
}

// PublicDatasetRef projects a platform-defined read-only dataset or base model
// volume descriptor into the workspace namespace.
type PublicDatasetRef struct {
	// name is the platform dataset name defined in workspace-platform config.
	// +required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// mountPath is an optional preferred mount path hint for workloads.
	// +optional
	MountPath string `json:"mountPath,omitempty"`
}

// NetworkIsolation selects the network policy of a workspace namespace.
// +kubebuilder:validation:Enum=Isolated;None
type NetworkIsolation string

const (
	// NetworkIsolated only admits traffic from the same workspace and platform namespaces.
	NetworkIsolated NetworkIsolation = "Isolated"
	// NetworkNone applies no policy.
	NetworkNone NetworkIsolation = "None"
)

// EgressMode controls outbound traffic from workspace pods.
// +kubebuilder:validation:Enum=AllowAll;Allowlist;Blocklist;DenyAll
type EgressMode string

const (
	EgressModeAllowAll  EgressMode = "AllowAll"
	EgressModeAllowlist EgressMode = "Allowlist"
	EgressModeBlocklist EgressMode = "Blocklist"
	EgressModeDenyAll   EgressMode = "DenyAll"
)

// WorkspaceNetworkSpec configures network isolation and egress rules.
type WorkspaceNetworkSpec struct {
	// isolation defaults to Isolated.
	// +optional
	// +kubebuilder:default=Isolated
	Isolation NetworkIsolation `json:"isolation,omitempty"`
	// isolateCrossWorkspace blocks east-west traffic between distinct Workspaces (defaults to true when nil).
	// +optional
	IsolateCrossWorkspace *bool `json:"isolateCrossWorkspace,omitempty"`
	// egressMode controls outbound traffic: AllowAll (default), Allowlist, Blocklist, or DenyAll.
	// +kubebuilder:default=AllowAll
	// +optional
	EgressMode EgressMode `json:"egressMode,omitempty"`
	// denyInternet blocks egress outside the workspace (DNS and platform internal allowlists stay allowed).
	// Equivalent to EgressMode=DenyAll when egressMode is AllowAll/empty.
	// +optional
	DenyInternet bool `json:"denyInternet,omitempty"`
	// egressAllowCIDRs lists outbound IP/CIDR allowlist entries (applied when egressMode is Allowlist).
	// +optional
	EgressAllowCIDRs []string `json:"egressAllowCIDRs,omitempty"`
	// egressAllowDomains lists outbound DNS/wildcard patterns (enforced via CiliumNetworkPolicy toFQDNs).
	// +optional
	EgressAllowDomains []string `json:"egressAllowDomains,omitempty"`
	// egressDenyCIDRs lists outbound IP/CIDR blocklist entries (deny always overrides allow).
	// +optional
	EgressDenyCIDRs []string `json:"egressDenyCIDRs,omitempty"`
}

// DeletionPolicy decides what happens to workspace data when the Workspace is deleted.
// +kubebuilder:validation:Enum=Retain;Delete
type DeletionPolicy string

const (
	// DeletionRetain revokes management finalizers but keeps the namespace.
	DeletionRetain DeletionPolicy = "Retain"
	// DeletionDelete removes the namespace (with all volumes) upon deletion.
	DeletionDelete DeletionPolicy = "Delete"
)

// WorkspaceSpec defines the desired state of Workspace.
type WorkspaceSpec struct {
	// displayName is shown in the UI.
	// +optional
	DisplayName string `json:"displayName,omitempty"`
	// namespace explicitly selects the target Kubernetes Namespace name.
	// Empty defaults to platform namespacePrefix + workspace name (1:1 by default).
	// +optional
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	// +kubebuilder:validation:MaxLength=63
	Namespace string `json:"namespace,omitempty"`
	// suspend freezes workloads in the workspace (pods=0 in ResourceQuota and Hold
	// stopPolicy on Kueue ClusterQueues) without deleting persistent storage.
	// +optional
	Suspend bool `json:"suspend,omitempty"`
	// resourcePools lists physical ResourcePool names this workspace may target
	// (empty allows all Public pools and explicitly allowed Restricted pools).
	// +optional
	ResourcePools []string `json:"resourcePools,omitempty"`
	// storagePools lists Kubernetes StorageClassNames this workspace is allowed to use
	// (empty allows all StorageClasses).
	// +optional
	StoragePools []string `json:"storagePools,omitempty"`
	// +optional
	Quota WorkspaceQuota `json:"quota,omitempty"`
	// poolQuotas binds this workspace to one or more ResourcePools with pool-scoped quotas.
	// +optional
	// +listType=map
	// +listMapKey=pool
	PoolQuotas []PoolQuota `json:"poolQuotas,omitempty"`
	// computeQuotas declares per-accelerator logical guaranteed GPUs, borrowing limits,
	// and lending limits in the shared compute cohort.
	// +optional
	ComputeQuotas []WorkspaceComputeQuota `json:"computeQuotas,omitempty"`
	// spot enables preemptible Spot workloads borrowing idle capacity from lending Exclusive pools.
	// +optional
	Spot *SpotConfig `json:"spot,omitempty"`
	// spotQuota configures opportunistic Spot queue caps and overflow tiers (ondemand/tidal/iaas-spot).
	// +optional
	SpotQuota *WorkspaceSpotQuota `json:"spotQuota,omitempty"`
	// subQueues declares optional extra LocalQueue/ClusterQueue lanes inside the workspace.
	// +optional
	// +listType=map
	// +listMapKey=name
	SubQueues []WorkspaceSubQueue `json:"subQueues,omitempty"`
	// sharedVolume configures the default RWX shared PersistentVolumeClaim in the workspace namespace.
	// +optional
	SharedVolume *SharedVolumeSpec `json:"sharedVolume,omitempty"`
	// publicDatasets lists platform-defined read-only datasets projected into the workspace namespace.
	// +optional
	// +listType=map
	// +listMapKey=name
	PublicDatasets []PublicDatasetRef `json:"publicDatasets,omitempty"`
	// +optional
	Network WorkspaceNetworkSpec `json:"network,omitempty"`
	// trashRetention is how long deleted volumes are kept before they are
	// purged, unless a volume sets its own expiry. Defaults to the platform setting.
	// +optional
	TrashRetention *metav1.Duration `json:"trashRetention,omitempty"`
	// deletionPolicy defaults to Retain.
	// +optional
	// +kubebuilder:default=Retain
	DeletionPolicy DeletionPolicy `json:"deletionPolicy,omitempty"`
}

// QueueStatus reports one Kueue LocalQueue available inside the workspace namespace.
type QueueStatus struct {
	// name is the LocalQueue name inside the workspace namespace.
	Name string `json:"name"`
	// pool is the backing ResourcePool name (empty for cohort/spot queues).
	// +optional
	Pool string `json:"pool,omitempty"`
	// mode is Exclusive or Shared.
	// +optional
	Mode ResourcePoolMode `json:"mode,omitempty"`
	// queueClass distinguishes "OnDemand" from "Spot".
	// +optional
	QueueClass string `json:"queueClass,omitempty"`
	// clusterQueue is the backing Kueue ClusterQueue name.
	ClusterQueue string `json:"clusterQueue"`
	// state is Open | Closed | Suspended as projected from Kueue.
	// +optional
	State string `json:"state,omitempty"`
	// runningJobs counts currently admitted workloads on this queue.
	// +optional
	RunningJobs int32 `json:"runningJobs,omitempty"`
	// pendingJobs counts waiting workloads on this queue.
	// +optional
	PendingJobs int32 `json:"pendingJobs,omitempty"`
	// admittedGPU is the total GPU count reserved by admitted workloads.
	// +optional
	AdmittedGPU int32 `json:"admittedGPU,omitempty"`
	// spot marks a preemptible Spot queue.
	// +optional
	Spot bool `json:"spot,omitempty"`
	// allowedWorkloads lists permitted workload kinds on this queue.
	// +optional
	AllowedWorkloads []WorkloadKind `json:"allowedWorkloads,omitempty"`
}

// WorkspaceStatus defines the observed state of Workspace.
type WorkspaceStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// phase is Pending | Running | Suspended | Failed.
	// +optional
	Phase string `json:"phase,omitempty"`
	// namespace backing the workspace.
	// +optional
	Namespace string `json:"namespace,omitempty"`
	// clusterQueue is the default Kueue ClusterQueue enforcing the GPU quota.
	// +optional
	ClusterQueue string `json:"clusterQueue,omitempty"`
	// localQueue is the default queue jobs in the namespace submit to.
	// +optional
	LocalQueue string `json:"localQueue,omitempty"`
	// queues lists all Kueue LocalQueues provisioned for this workspace.
	// +optional
	Queues []QueueStatus `json:"queues,omitempty"`
	// allocatedGPUs tracks active non-Spot GPU allocations per hardware family key.
	// +optional
	AllocatedGPUs map[string]int32 `json:"allocatedGPUs,omitempty"`
	// sharedVolume is the name of the provisioned RWX shared PVC, if enabled.
	// +optional
	SharedVolume string `json:"sharedVolume,omitempty"`
	// datasets lists the public dataset descriptors projected into this workspace.
	// +optional
	Datasets []string `json:"datasets,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Condition types of a Workspace.
const (
	ConditionReady   = "Ready"
	ConditionQuota   = "QuotaReady"
	ConditionNetwork = "NetworkIsolationReady"
	ConditionQueues  = "QueuesProjected"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=ws,categories=workspace
// +kubebuilder:printcolumn:name="Namespace",type=string,JSONPath=`.status.namespace`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Isolation",type=string,JSONPath=`.spec.network.isolation`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 40",message="workspace name must be a DNS label of at most 40 characters"

// Workspace is a tenant boundary: a labelled namespace with ResourceQuota,
// LimitRange, network isolation, Kueue queues, shared storage and datasets.
type Workspace struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of Workspace
	// +required
	Spec WorkspaceSpec `json:"spec"`

	// status defines the observed state of Workspace
	// +optional
	Status WorkspaceStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// WorkspaceList contains a list of Workspace.
type WorkspaceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Workspace `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &Workspace{}, &WorkspaceList{})
		return nil
	})
}
