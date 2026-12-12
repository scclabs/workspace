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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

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

// ContainerLimitRange defines per-container CPU and memory defaults and upper bounds
// projected into a Kubernetes LimitRange inside the namespace.
// +kubebuilder:validation:XValidation:rule="!has(self.defaultCPU) || quantity(string(self.defaultCPU)).isGreaterThan(quantity('0'))",message="limitRange.defaultCPU must be greater than zero"
// +kubebuilder:validation:XValidation:rule="!has(self.defaultMemory) || quantity(string(self.defaultMemory)).isGreaterThan(quantity('0'))",message="limitRange.defaultMemory must be greater than zero"
// +kubebuilder:validation:XValidation:rule="!has(self.defaultRequestCPU) || quantity(string(self.defaultRequestCPU)).isGreaterThan(quantity('0'))",message="limitRange.defaultRequestCPU must be greater than zero"
// +kubebuilder:validation:XValidation:rule="!has(self.defaultRequestMemory) || quantity(string(self.defaultRequestMemory)).isGreaterThan(quantity('0'))",message="limitRange.defaultRequestMemory must be greater than zero"
// +kubebuilder:validation:XValidation:rule="!has(self.maxCPU) || quantity(string(self.maxCPU)).isGreaterThan(quantity('0'))",message="limitRange.maxCPU must be greater than zero"
// +kubebuilder:validation:XValidation:rule="!has(self.maxMemory) || quantity(string(self.maxMemory)).isGreaterThan(quantity('0'))",message="limitRange.maxMemory must be greater than zero"
// +kubebuilder:validation:XValidation:rule="!has(self.defaultRequestCPU) || !has(self.defaultCPU) || !quantity(string(self.defaultRequestCPU)).isGreaterThan(quantity(string(self.defaultCPU)))",message="limitRange.defaultRequestCPU must not exceed limitRange.defaultCPU"
// +kubebuilder:validation:XValidation:rule="!has(self.defaultRequestMemory) || !has(self.defaultMemory) || !quantity(string(self.defaultRequestMemory)).isGreaterThan(quantity(string(self.defaultMemory)))",message="limitRange.defaultRequestMemory must not exceed limitRange.defaultMemory"
// +kubebuilder:validation:XValidation:rule="!has(self.defaultCPU) || !has(self.maxCPU) || !quantity(string(self.defaultCPU)).isGreaterThan(quantity(string(self.maxCPU)))",message="limitRange.defaultCPU must not exceed limitRange.maxCPU"
// +kubebuilder:validation:XValidation:rule="!has(self.defaultMemory) || !has(self.maxMemory) || !quantity(string(self.defaultMemory)).isGreaterThan(quantity(string(self.maxMemory)))",message="limitRange.defaultMemory must not exceed limitRange.maxMemory"
// +kubebuilder:validation:XValidation:rule="!has(self.defaultRequestCPU) || !has(self.maxCPU) || !quantity(string(self.defaultRequestCPU)).isGreaterThan(quantity(string(self.maxCPU)))",message="limitRange.defaultRequestCPU must not exceed limitRange.maxCPU"
// +kubebuilder:validation:XValidation:rule="!has(self.defaultRequestMemory) || !has(self.maxMemory) || !quantity(string(self.defaultRequestMemory)).isGreaterThan(quantity(string(self.maxMemory)))",message="limitRange.defaultRequestMemory must not exceed limitRange.maxMemory"
type ContainerLimitRange struct {
	// defaultCPU sets the default container CPU limit (LimitRange default.cpu).
	// +optional
	DefaultCPU *resource.Quantity `json:"defaultCPU,omitempty"`
	// defaultMemory sets the default container memory limit (LimitRange default.memory).
	// +optional
	DefaultMemory *resource.Quantity `json:"defaultMemory,omitempty"`
	// defaultRequestCPU sets the default container CPU request (LimitRange defaultRequest.cpu).
	// +optional
	DefaultRequestCPU *resource.Quantity `json:"defaultRequestCPU,omitempty"`
	// defaultRequestMemory sets the default container memory request (LimitRange defaultRequest.memory).
	// +optional
	DefaultRequestMemory *resource.Quantity `json:"defaultRequestMemory,omitempty"`
	// maxCPU caps per-container CPU requests and limits (LimitRange max.cpu).
	// +optional
	MaxCPU *resource.Quantity `json:"maxCPU,omitempty"`
	// maxMemory caps per-container memory requests and limits (LimitRange max.memory).
	// +optional
	MaxMemory *resource.Quantity `json:"maxMemory,omitempty"`
}

// WorkspaceQuota caps namespace ResourceQuota limits (pods, storage, PVC count,
// and optional native CPU/memory caps for Optional-InstanceType or non-Kueue tenants).
// +kubebuilder:validation:XValidation:rule="!has(self.maxCPU) || quantity(string(self.maxCPU)).isGreaterThan(quantity('0'))",message="quota.maxCPU must be greater than zero"
// +kubebuilder:validation:XValidation:rule="!has(self.maxMemory) || quantity(string(self.maxMemory)).isGreaterThan(quantity('0'))",message="quota.maxMemory must be greater than zero"
type WorkspaceQuota struct {
	// maxPods caps simultaneously running pods in the workspace namespace (0 means unlimited).
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxPods int32 `json:"maxPods,omitempty"`
	// maxCPU optionally caps total CPU requests across the workspace namespace.
	// Recommended when spec.compute.instanceTypePolicy is Optional or Kueue is disabled.
	// +optional
	MaxCPU *resource.Quantity `json:"maxCPU,omitempty"`
	// maxMemory optionally caps total memory requests across the workspace namespace.
	// Recommended when spec.compute.instanceTypePolicy is Optional or Kueue is disabled.
	// +optional
	MaxMemory *resource.Quantity `json:"maxMemory,omitempty"`
	// maxGPUs optionally caps total GPU requests (requests.nvidia.com/gpu) across
	// the workspace namespace via native ResourceQuota. Leave nil when Kueue manages
	// GPU quotas; set 0 to forbid GPU requests or a positive integer to cap them.
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxGPUs *int32 `json:"maxGPUs,omitempty"`
	// maxStorage caps persistent and shared storage combined (nil means unlimited).
	// +optional
	MaxStorage *resource.Quantity `json:"maxStorage,omitempty"`
	// storageClasses limits capacity and PVC count per StorageClass.
	// +optional
	// +listType=map
	// +listMapKey=storageClassName
	StorageClasses []StorageClassQuota `json:"storageClasses,omitempty"`
	// limitRange optionally projects a Kubernetes LimitRange with per-container
	// CPU/memory defaults and upper bounds into the namespace.
	// +optional
	LimitRange *ContainerLimitRange `json:"limitRange,omitempty"`
}

// SuspendPolicy controls the Kueue ClusterQueue stopPolicy applied when a Workspace
// or NamespaceQueue is suspended.
// +kubebuilder:validation:Enum=Hold;HoldAndDrain
type SuspendPolicy string

const (
	// SuspendPolicyHold blocks admission of new workloads while allowing running workloads to finish.
	SuspendPolicyHold SuspendPolicy = "Hold"
	// SuspendPolicyHoldAndDrain blocks admission of new workloads and evicts running workloads.
	SuspendPolicyHoldAndDrain SuspendPolicy = "HoldAndDrain"
)

// InstanceTypePolicy controls whether workloads in a Workspace namespace must
// resolve a catalog InstanceType or may declare native Kubernetes container resources.
// +kubebuilder:validation:Enum=Strict;Optional
type InstanceTypePolicy string

const (
	// InstanceTypePolicyStrict requires every workload Pod to specify an InstanceType
	// (explicitly or via defaultInstanceType) and overwrites container compute resources.
	InstanceTypePolicyStrict InstanceTypePolicy = "Strict"
	// InstanceTypePolicyOptional allows native container resources when no InstanceType
	// is specified, while enforcing per-Pod resource guardrails and GPU runtime defaults.
	InstanceTypePolicyOptional InstanceTypePolicy = "Optional"
)

// WorkspaceReservedQuota declares pre-paid guaranteed GPU capacity for one
// accelerator family inside the shared compute cohort. Reserved queues always
// project borrowingLimit=0 so pre-paid workloads never spill into post-paid capacity.
type WorkspaceReservedQuota struct {
	// gpuModel is the normalized accelerator family slug (e.g. "h800", "5090", "cpu").
	// +kubebuilder:validation:MinLength=1
	GPUModel string `json:"gpuModel"`
	// rdma distinguishes RDMA-capable fabric nodes from non-RDMA nodes.
	// +optional
	RDMA bool `json:"rdma,omitempty"`
	// gpus is the pre-paid nominalQuota protected from eviction.
	// +kubebuilder:validation:Minimum=0
	GPUs int32 `json:"gpus"`
	// lendingLimitGPUs caps how many idle reserved GPUs may be lent out (nil = full lending, 0 = exclusive).
	// +kubebuilder:validation:Minimum=0
	// +optional
	LendingLimitGPUs *int32 `json:"lendingLimitGPUs,omitempty"`
}

// WorkspaceReservedQueueSpec configures the pre-paid guaranteed queue ("reserved").
// +kubebuilder:validation:XValidation:rule="!has(self.maxExecutionTime) || duration(self.maxExecutionTime) >= duration('1s')",message="reserved.maxExecutionTime must be a positive duration of at least 1s"
// +kubebuilder:validation:XValidation:rule="!(has(self.enabled) && !self.enabled && has(self.quotas) && size(self.quotas) > 0)",message="reserved.quotas cannot be configured when reserved.enabled is false"
type WorkspaceReservedQueueSpec struct {
	// enabled controls whether this workspace receives a managed "reserved" queue.
	// When nil, defaults to true whenever quotas is non-empty, and false otherwise.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// maxExecutionTime optionally sets the default and upper-bound maximum workload
	// execution time for the reserved queue.
	// +optional
	MaxExecutionTime *metav1.Duration `json:"maxExecutionTime,omitempty"`
	// quotas declares per-accelerator pre-paid guaranteed GPUs and optional lending limits.
	// Entries are keyed by (gpuModel, rdma); keep them unique.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	Quotas []WorkspaceReservedQuota `json:"quotas,omitempty"`
}

// WorkspaceElasticQueueSpec bounds post-paid elastic queue consumption ("ondemand" or "spot")
// for one workspace namespace. Elastic queues always project nominalQuota=0 and borrow from the cohort.
// +kubebuilder:validation:XValidation:rule="!has(self.maxExecutionTime) || duration(self.maxExecutionTime) >= duration('1s')",message="elastic queue maxExecutionTime must be a positive duration of at least 1s"
type WorkspaceElasticQueueSpec struct {
	// enabled controls whether the namespace receives this managed elastic queue.
	// When nil, inherits platform compute defaults (default true).
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// borrowLimitByFamily caps simultaneous borrowed GPUs per hardware family key (e.g. "h800-rdma": 16).
	// Omitted families default to unlimited borrowing up to cohort capacity; 0 forbids borrowing.
	// +optional
	BorrowLimitByFamily map[string]int32 `json:"borrowLimitByFamily,omitempty"`
	// maxExecutionTime optionally sets the default and upper-bound maximum workload
	// execution time for this elastic queue.
	// +optional
	MaxExecutionTime *metav1.Duration `json:"maxExecutionTime,omitempty"`
}

// WorkspaceComputeSpec groups all three orthogonal Kueue compute-queue tiers of a Workspace:
// reserved (pre-paid guaranteed), ondemand (post-paid full-price elastic), and spot (post-paid preemptible).
// +kubebuilder:validation:XValidation:rule="!(has(self.reserved) && has(self.reserved.enabled) && !self.reserved.enabled && has(self.ondemand) && has(self.ondemand.enabled) && !self.ondemand.enabled && has(self.spot) && has(self.spot.enabled) && !self.spot.enabled)",message="at least one of reserved, ondemand, or spot queue must be enabled"
// +kubebuilder:validation:XValidation:rule="!has(self.defaultQueue) || size(self.defaultQueue) == 0 || (self.defaultQueue == 'reserved' && has(self.reserved) && (!has(self.reserved.enabled) ? (has(self.reserved.quotas) && size(self.reserved.quotas) > 0) : self.reserved.enabled)) || (self.defaultQueue == 'ondemand' && (!has(self.ondemand) || !has(self.ondemand.enabled) || self.ondemand.enabled)) || (self.defaultQueue == 'spot' && (!has(self.spot) || !has(self.spot.enabled) || self.spot.enabled))",message="defaultQueue must select an enabled reserved, ondemand, or spot queue"
// +kubebuilder:validation:XValidation:rule="!has(self.maxExecutionTime) || duration(self.maxExecutionTime) >= duration('1s')",message="maxExecutionTime must be a positive duration of at least 1s"
type WorkspaceComputeSpec struct {
	// defaultQueue selects the LocalQueue automatically injected onto workloads
	// that omit kueue.x-k8s.io/queue-name ("reserved", "ondemand", or "spot").
	// Empty inherits platform compute.defaultQueue (if enabled) or falls back to
	// reserved -> ondemand -> spot.
	// +kubebuilder:validation:Enum=reserved;ondemand;spot
	// +optional
	DefaultQueue string `json:"defaultQueue,omitempty"`
	// defaultInstanceType optionally names a fallback InstanceType injected when a
	// workload omits workspace.scclabs.dev/instance-type. Empty (default) requires
	// every workload to declare an InstanceType explicitly when instanceTypePolicy is Strict.
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$"
	// +kubebuilder:validation:MaxLength=63
	// +optional
	DefaultInstanceType string `json:"defaultInstanceType,omitempty"`
	// instanceTypePolicy controls whether workloads in this workspace must resolve an
	// InstanceType ("Strict") or may declare native Kubernetes resources ("Optional").
	// Empty inherits platform config instanceTypes.defaultPolicy (which defaults to "Strict",
	// or "Optional" when adoptExistingNamespace is true).
	// +optional
	InstanceTypePolicy InstanceTypePolicy `json:"instanceTypePolicy,omitempty"`
	// fairSharingWeight optionally sets the Kueue FairSharing weight for this workspace's
	// ClusterQueues within its cohort (higher weight receives proportionally more borrowed quota).
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10000
	// +optional
	FairSharingWeight *int32 `json:"fairSharingWeight,omitempty"`
	// cohort optionally assigns this workspace's ClusterQueues to an intermediate department
	// Kueue Cohort (parented under root-gpu-pool) instead of directly under root-gpu-pool.
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:XValidation:rule="self != 'root-gpu-pool'",message="cohort must not be the reserved root cohort 'root-gpu-pool'"
	// +optional
	Cohort string `json:"cohort,omitempty"`
	// maxExecutionTime optionally sets the fallback default and upper-bound maximum workload
	// execution time for queues that do not declare their own maxExecutionTime.
	// +optional
	MaxExecutionTime *metav1.Duration `json:"maxExecutionTime,omitempty"`
	// reserved configures the pre-paid guaranteed queue ("reserved").
	// +optional
	Reserved *WorkspaceReservedQueueSpec `json:"reserved,omitempty"`
	// ondemand configures the post-paid full-price elastic queue ("ondemand").
	// +optional
	OnDemand *WorkspaceElasticQueueSpec `json:"ondemand,omitempty"`
	// spot configures the post-paid preemptible opportunistic queue ("spot").
	// +optional
	Spot *WorkspaceElasticQueueSpec `json:"spot,omitempty"`
	// defaultJobTTLSecondsAfterFinished is projected to the Namespace label
	// workspace.scclabs.dev/default-job-ttl so the mutating webhook can default
	// batch/v1 Job spec.ttlSecondsAfterFinished without CRD lookups (minimum 60).
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=2592000
	// +optional
	DefaultJobTTLSecondsAfterFinished *int32 `json:"defaultJobTTLSecondsAfterFinished,omitempty"`
}

// EgressMode controls outbound traffic from workspace pods.
// +kubebuilder:validation:Enum=AllowAll;Allowlist;DenyAll
type EgressMode string

const (
	EgressModeAllowAll  EgressMode = "AllowAll"
	EgressModeAllowlist EgressMode = "Allowlist"
	EgressModeDenyAll   EgressMode = "DenyAll"
)

// WorkspaceNetworkSpec configures network isolation, outbound egress, and gateway access mode.
// +kubebuilder:validation:XValidation:rule="(!has(self.egressMode) || self.egressMode != 'DenyAll') || ((!has(self.egressAllowCIDRs) || size(self.egressAllowCIDRs) == 0) && (!has(self.egressAllowDomains) || size(self.egressAllowDomains) == 0))",message="egressAllowCIDRs and egressAllowDomains must be empty when egressMode is DenyAll"
type WorkspaceNetworkSpec struct {
	// isolateCrossWorkspace blocks east-west traffic between distinct Workspaces (defaults to true when nil).
	// +optional
	IsolateCrossWorkspace *bool `json:"isolateCrossWorkspace,omitempty"`
	// ingressAllowNamespaces lists additional Kubernetes Namespace names allowed to
	// initiate ingress connections into this namespace when isolateCrossWorkspace is true.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	IngressAllowNamespaces []string `json:"ingressAllowNamespaces,omitempty"`
	// egressAllowNamespaces lists additional Kubernetes Namespace names this namespace
	// may initiate egress connections to.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	EgressAllowNamespaces []string `json:"egressAllowNamespaces,omitempty"`
	// egressMode controls outbound traffic: AllowAll (default when unset), Allowlist, or DenyAll.
	// It intentionally carries no OpenAPI default: an API-server default would be
	// applied before template merging and would silently override
	// WorkspaceTemplate.spec.defaults.network.egressMode. The reconcilers treat an
	// empty value as AllowAll after merging.
	// +optional
	EgressMode EgressMode `json:"egressMode,omitempty"`
	// egressAllowCIDRs lists outbound IP/CIDR allowlist entries (applied when egressMode is Allowlist).
	// +optional
	EgressAllowCIDRs []string `json:"egressAllowCIDRs,omitempty"`
	// egressAllowDomains lists outbound DNS/wildcard patterns (enforced via CiliumNetworkPolicy toFQDNs).
	// +optional
	EgressAllowDomains []string `json:"egressAllowDomains,omitempty"`
	// egressDenyCIDRs lists outbound IP/CIDR blocklist entries (deny always overrides allow).
	// +optional
	EgressDenyCIDRs []string `json:"egressDenyCIDRs,omitempty"`
	// egressProfiles references platform-owned named egress allowlist groups defined
	// in workspace-platform network.egressProfiles.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=63
	// +kubebuilder:validation:items:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	EgressProfiles []string `json:"egressProfiles,omitempty"`
	// injectProxy enables zero-CRD HTTP_PROXY/HTTPS_PROXY/NO_PROXY injection into Pods
	// when a referenced egressProfile defines an httpProxy endpoint.
	// +optional
	InjectProxy *bool `json:"injectProxy,omitempty"`
	// gatewayAccessMode controls whether this workspace accepts Shared gateways (default) or Dedicated gateways.
	// +kubebuilder:validation:Enum=Shared;Dedicated
	// +kubebuilder:default=Shared
	// +optional
	GatewayAccessMode string `json:"gatewayAccessMode,omitempty"`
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

// NamespaceMetadataSpec declares custom labels and annotations propagated to the
// Workspace's managed Kubernetes Namespace.
// +kubebuilder:validation:XValidation:rule="!has(self.labels) || self.labels.all(k, !k.startsWith('workspace.scclabs.dev/') && !k.contains('.workspace.scclabs.dev/') && !k.contains('kubernetes.io/') && !k.contains('k8s.io/') && !k.startsWith('obs.scclabs.dev/') && !k.startsWith('imgbuild.scclabs.dev/') && !k.startsWith('gateway.scclabs.dev/'))",message="namespaceMetadata.labels must not use reserved workspace, pod-security, kubernetes.io, k8s.io, kueue.x-k8s.io, obs.scclabs.dev, imgbuild.scclabs.dev, or gateway.scclabs.dev keys"
// +kubebuilder:validation:XValidation:rule="!has(self.annotations) || self.annotations.all(k, !k.startsWith('workspace.scclabs.dev/') && !k.contains('.workspace.scclabs.dev/') && !k.contains('kubernetes.io/') && !k.contains('k8s.io/') && !k.startsWith('obs.scclabs.dev/') && !k.startsWith('imgbuild.scclabs.dev/') && !k.startsWith('gateway.scclabs.dev/'))",message="namespaceMetadata.annotations must not use reserved workspace, pod-security, kubernetes.io, k8s.io, kueue.x-k8s.io, obs.scclabs.dev, imgbuild.scclabs.dev, or gateway.scclabs.dev keys"
type NamespaceMetadataSpec struct {
	// labels are custom labels merged onto the Workspace's managed Namespace.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	Labels map[string]string `json:"labels,omitempty"`
	// annotations are custom annotations merged onto the Workspace's managed Namespace.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	Annotations map[string]string `json:"annotations,omitempty"`
}

// WorkspaceLifecycleSpec configures the two-stage expiry lifecycle of a Workspace:
// expiry-time access freeze and a post-expiry retention grace period.
// +kubebuilder:validation:XValidation:rule="!has(self.gracePeriodAfterExpiry) || duration(self.gracePeriodAfterExpiry) >= duration('1h')",message="lifecycle.gracePeriodAfterExpiry must be a duration of at least 1h"
type WorkspaceLifecycleSpec struct {
	// freezeAccessOnExpiry suspends every Tier 2 subject of the managed NamespaceAccess
	// (revoking RoleBindings and therefore external kubeconfig access) once spec.expiresAt
	// passes, in addition to suspending the queues. Defaults to false.
	// +optional
	FreezeAccessOnExpiry *bool `json:"freezeAccessOnExpiry,omitempty"`
	// gracePeriodAfterExpiry keeps the workspace data untouched after spec.expiresAt while
	// reporting RetentionExpired only once the grace period elapses. The namespace is never
	// deleted automatically.
	// +optional
	GracePeriodAfterExpiry *metav1.Duration `json:"gracePeriodAfterExpiry,omitempty"`
}

// PersistentVolumeAccessMode is a PVC access mode supported by Workspace storage.
// +kubebuilder:validation:Enum=ReadWriteOnce;ReadWriteMany;ReadOnlyMany;ReadWriteOncePod
type PersistentVolumeAccessMode string

const (
	// AccessModeReadWriteOnce allows a single node to mount the volume read-write.
	AccessModeReadWriteOnce PersistentVolumeAccessMode = "ReadWriteOnce"
	// AccessModeReadWriteMany allows many nodes to mount the volume read-write.
	AccessModeReadWriteMany PersistentVolumeAccessMode = "ReadWriteMany"
	// AccessModeReadOnlyMany allows many nodes to mount the volume read-only.
	AccessModeReadOnlyMany PersistentVolumeAccessMode = "ReadOnlyMany"
	// AccessModeReadWriteOncePod allows a single pod to mount the volume read-write.
	AccessModeReadWriteOncePod PersistentVolumeAccessMode = "ReadWriteOncePod"
)

// StorageVolumeSpec declares one persistent data volume provisioned into the
// workspace namespace as a PersistentVolumeClaim.
// +kubebuilder:validation:XValidation:rule="!has(self.storageClassName) || (size(self.storageClassName) > 0 && self.storageClassName.matches('^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$'))",message="volumes[].storageClassName must be a non-empty StorageClass name"
// +kubebuilder:validation:XValidation:rule="!has(self.accessMode) || size(self.accessMode) == 0 || self.accessMode != 'ReadOnlyMany'",message="volumes[].accessMode must be writable; read-only data belongs in sharedDatasets"
type StorageVolumeSpec struct {
	// name is the PVC name created inside the target namespace (DNS-1123 label).
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	Name string `json:"name"`
	// storageClassName is the StorageClass backing this volume and must match the
	// allowed storagePools of the workspace (or an existing StorageClass when unset).
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	StorageClassName string `json:"storageClassName"`
	// size is the requested capacity (e.g. "500Gi"); values <= 0 are rejected by the controller.
	// +required
	Size resource.Quantity `json:"size"`
	// accessMode is the PVC access mode (defaults to ReadWriteMany for shared team volumes).
	// +kubebuilder:default=ReadWriteMany
	// +optional
	AccessMode PersistentVolumeAccessMode `json:"accessMode,omitempty"`
	// reclaimPolicy decides what happens to this volume when removed: Retain (default)
	// detaches and keeps the PVC, Delete removes the PVC.
	// +kubebuilder:validation:Enum=Retain;Delete
	// +kubebuilder:default=Retain
	// +optional
	ReclaimPolicy DeletionPolicy `json:"reclaimPolicy,omitempty"`
}

// SharedDatasetSpec projects one platform-curated read-only dataset into the workspace
// namespace as a ReadOnlyMany PersistentVolumeClaim.
// +kubebuilder:validation:XValidation:rule="!has(self.storageClassName) || (size(self.storageClassName) > 0 && self.storageClassName.matches('^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$'))",message="sharedDatasets[].storageClassName must be a non-empty StorageClass name"
// +kubebuilder:validation:XValidation:rule="has(self.volumeName) || has(self.storageClassName)",message="sharedDatasets[] must set volumeName (static PV binding) or storageClassName (dynamic provisioning)"
type SharedDatasetSpec struct {
	// name is the platform dataset catalog name (DNS-1123 label).
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	Name string `json:"name"`
	// pvcName overrides the projected PVC name; it defaults to "dataset-<name>".
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	// +optional
	PVCName string `json:"pvcName,omitempty"`
	// volumeName binds the projected PVC to a specific pre-provisioned ReadOnlyMany PV.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$"
	// +optional
	VolumeName string `json:"volumeName,omitempty"`
	// storageClassName optionally selects the StorageClass for dynamic projection.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	StorageClassName string `json:"storageClassName,omitempty"`
	// size is the requested capacity; when empty and volumeName is set the bound PV
	// capacity is used, and non-positive values are rejected by the controller.
	// +optional
	Size *resource.Quantity `json:"size,omitempty"`
}

// WorkspaceStorageSpec declares optional persistent volumes and read-only shared datasets
// projected directly into a Workspace namespace.
// +kubebuilder:validation:XValidation:rule="!(has(self.volumes) && has(self.sharedDatasets)) || !self.volumes.exists(v, self.sharedDatasets.exists(s, (has(s.pvcName) && size(s.pvcName) > 0 ? s.pvcName : 'dataset-' + s.name) == v.name))",message="volumes[].name must not collide with a projected shared dataset PVC name"
type WorkspaceStorageSpec struct {
	// storagePools lists StorageClass names allowed for this workspace's volumes.
	// Empty inherits spec.storagePools (Workspace StorageClass allowlist).
	// +kubebuilder:validation:MaxItems=64
	// +optional
	StoragePools []string `json:"storagePools,omitempty"`
	// volumes declares read-write persistent data volumes for the namespace.
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	// +optional
	Volumes []StorageVolumeSpec `json:"volumes,omitempty"`
	// sharedDatasets projects platform-curated read-only datasets as ReadOnlyMany PVCs.
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	// +optional
	SharedDatasets []SharedDatasetSpec `json:"sharedDatasets,omitempty"`
}

// StorageVolumeStatus reports the reconciled state of one projected volume or dataset.
type StorageVolumeStatus struct {
	// name is the spec entry name (volume name or dataset name).
	Name string `json:"name"`
	// kind is "volume" or "sharedDataset".
	// +optional
	Kind string `json:"kind,omitempty"`
	// pvcName is the projected PersistentVolumeClaim name inside the namespace.
	// +optional
	PVCName string `json:"pvcName,omitempty"`
	// accessMode is the effective PVC access mode.
	// +optional
	AccessMode string `json:"accessMode,omitempty"`
	// phase is Bound, Pending, Missing, or Invalid.
	// +optional
	Phase string `json:"phase,omitempty"`
}

// WorkspaceAppliedTemplateStatus records the WorkspaceTemplate merged into a Workspace.
type WorkspaceAppliedTemplateStatus struct {
	// name is the applied WorkspaceTemplate name.
	Name string `json:"name"`
	// generation is the WorkspaceTemplate generation that was merged.
	// +optional
	Generation int64 `json:"generation,omitempty"`
	// syncPolicy is the effective template sync policy (Once).
	// +optional
	SyncPolicy string `json:"syncPolicy,omitempty"`
	// appliedAt is when the template defaults were merged.
	// +optional
	AppliedAt *metav1.Time `json:"appliedAt,omitempty"`
}

// WorkspaceSpec defines the desired state of Workspace.
// +kubebuilder:validation:XValidation:rule="has(oldSelf.__namespace__) == has(self.__namespace__) && (!has(self.__namespace__) || oldSelf.__namespace__ == self.__namespace__)",message="spec.namespace is immutable"
// +kubebuilder:validation:XValidation:rule="(!has(oldSelf.adoptExistingNamespace) ? false : oldSelf.adoptExistingNamespace) == (!has(self.adoptExistingNamespace) ? false : self.adoptExistingNamespace)",message="spec.adoptExistingNamespace is immutable"
type WorkspaceSpec struct {
	// displayName is shown in the UI.
	// +optional
	DisplayName string `json:"displayName,omitempty"`
	// namespace explicitly selects the target Kubernetes Namespace name.
	// Empty defaults to platform namespacePrefix + workspace name (1:1 by default).
	// It is immutable: changing it would orphan the previous namespace and its resources.
	// +optional
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:XValidation:rule="!self.endsWith('-build')",message="spec.namespace must not end with reserved '-build' suffix"
	Namespace string `json:"namespace,omitempty"`
	// adoptExistingNamespace explicitly permits adopting a pre-existing Namespace
	// that does not carry workspace.scclabs.dev/name. Adopted namespaces preserve
	// their existing default ServiceAccount and PodSecurity labels, and are always
	// retained when the Workspace is deleted (regardless of deletionPolicy).
	// Immutable once set.
	// +optional
	AdoptExistingNamespace bool `json:"adoptExistingNamespace,omitempty"`
	// suspend freezes workloads in the workspace (pods=0 in ResourceQuota and stopPolicy
	// on Kueue ClusterQueues) without deleting persistent storage.
	// +optional
	Suspend bool `json:"suspend,omitempty"`
	// suspendPolicy selects the Kueue ClusterQueue stopPolicy when suspend is true:
	// Hold (default, blocks new admissions) or HoldAndDrain (also evicts running workloads).
	// +kubebuilder:default=Hold
	// +optional
	SuspendPolicy SuspendPolicy `json:"suspendPolicy,omitempty"`
	// expiresAt optionally sets an expiration timestamp after which the Workspace
	// is automatically suspended and reports ConditionExpired=True.
	// +optional
	ExpiresAt *metav1.Time `json:"expiresAt,omitempty"`
	// namespaceMetadata optionally propagates custom labels and annotations to the
	// Workspace's managed Kubernetes Namespace.
	// +optional
	NamespaceMetadata *NamespaceMetadataSpec `json:"namespaceMetadata,omitempty"`
	// resourcePools lists physical ResourcePool names this workspace may explicitly target
	// (empty allows all pools).
	// +optional
	ResourcePools []string `json:"resourcePools,omitempty"`
	// storagePools lists Kubernetes StorageClassNames this workspace is allowed to use
	// (empty allows all StorageClasses).
	// +optional
	StoragePools []string `json:"storagePools,omitempty"`
	// quota optionally caps non-Kueue namespace resources (pods, storage, PVC count, LimitRange).
	// Nil disables quota projection (unless suspend or storagePools requires a ResourceQuota).
	// +optional
	Quota *WorkspaceQuota `json:"quota,omitempty"`
	// compute optionally configures Kueue three-tier queues: reserved, ondemand, and spot.
	// Nil disables Kueue queue projection for this workspace.
	// +optional
	Compute *WorkspaceComputeSpec `json:"compute,omitempty"`
	// network optionally configures isolation, egress, and gateway access.
	// Nil disables network policy projection for this workspace.
	// +optional
	Network *WorkspaceNetworkSpec `json:"network,omitempty"`
	// syncSharedResources controls whether platform sharedResources are mirrored into
	// this namespace. Nil defaults to true for managed workspaces and false for adopted namespaces.
	// +optional
	SyncSharedResources *bool `json:"syncSharedResources,omitempty"`
	// enforceSecurityPolicy controls whether workspace.scclabs.dev/security-policy=enforce
	// is applied to this namespace. Nil defaults to true for managed workspaces and false for adopted namespaces.
	// +optional
	EnforceSecurityPolicy *bool `json:"enforceSecurityPolicy,omitempty"`
	// trashRetention is how long deleted volumes are kept before they are
	// purged, unless a volume sets its own expiry. Defaults to the platform setting.
	// +optional
	TrashRetention *metav1.Duration `json:"trashRetention,omitempty"`
	// deletionPolicy defaults to Retain.
	// +optional
	// +kubebuilder:default=Retain
	DeletionPolicy DeletionPolicy `json:"deletionPolicy,omitempty"`
	// templateRef optionally references a WorkspaceTemplate whose defaults are merged
	// into this Workspace. Explicit Workspace fields always take precedence.
	// +optional
	TemplateRef *WorkspaceTemplateRef `json:"templateRef,omitempty"`
	// deletionProtection refuses DELETE of this Workspace while true
	// (enforced by the workspace-deletion-guard admission policy). Defaults to false.
	// +optional
	DeletionProtection *bool `json:"deletionProtection,omitempty"`
	// lifecycle configures expiry-time access freeze and post-expiry retention grace period.
	// +optional
	Lifecycle *WorkspaceLifecycleSpec `json:"lifecycle,omitempty"`
	// storage optionally projects persistent volumes and read-only shared datasets
	// through a Workspace-owned NamespaceStorage.
	// +optional
	Storage *WorkspaceStorageSpec `json:"storage,omitempty"`
}

// QueueStatus reports one Kueue LocalQueue available inside the workspace namespace.
type QueueStatus struct {
	// name is the LocalQueue name inside the workspace namespace.
	Name string `json:"name"`
	// queueClass distinguishes "Reserved", "OnDemand", and "Spot".
	// +optional
	QueueClass string `json:"queueClass,omitempty"`
	// clusterQueue is the backing Kueue ClusterQueue name.
	ClusterQueue string `json:"clusterQueue"`
	// state is Open or Suspended as projected from Kueue stopPolicy.
	// +optional
	State string `json:"state,omitempty"`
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
	// clusterQueue is the default Kueue ClusterQueue ("<ns>-ondemand").
	// +optional
	ClusterQueue string `json:"clusterQueue,omitempty"`
	// localQueue is the default queue ("ondemand") jobs in the namespace submit to.
	// +optional
	LocalQueue string `json:"localQueue,omitempty"`
	// queues lists all Kueue LocalQueues provisioned for this workspace.
	// +optional
	// +listType=map
	// +listMapKey=name
	Queues []QueueStatus `json:"queues,omitempty"`
	// allocatedGPUs tracks active GPU allocations per hardware family key.
	// +optional
	AllocatedGPUs map[string]int32 `json:"allocatedGPUs,omitempty"`
	// volumes reports each projected persistent volume and shared dataset.
	// +listType=map
	// +listMapKey=name
	// +optional
	Volumes []StorageVolumeStatus `json:"volumes,omitempty"`
	// appliedTemplate records the WorkspaceTemplate merged into this Workspace.
	// +optional
	AppliedTemplate *WorkspaceAppliedTemplateStatus `json:"appliedTemplate,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Condition types of a Workspace.
const (
	ConditionReady     = "Ready"
	ConditionNamespace = "NamespaceReady"
	ConditionQuota     = "QuotaReady"
	ConditionNetwork   = "NetworkIsolationReady"
	ConditionQueues    = "QueuesProjected"
	ConditionStorage   = "StorageReady"
	ConditionExpired   = "Expired"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=ws,categories=workspace
// +kubebuilder:printcolumn:name="Display",type=string,JSONPath=`.spec.displayName`
// +kubebuilder:printcolumn:name="Namespace",type=string,JSONPath=`.status.namespace`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 40 && !self.metadata.name.endsWith('-build')",message="workspace name must be a DNS label of at most 40 characters and must not end with '-build'"

// Workspace is a tenant boundary: a labelled namespace with on-demand storage/freeze ResourceQuota,
// network isolation, and Kueue queues.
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
