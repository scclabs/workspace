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
// +kubebuilder:validation:XValidation:rule="!has(self.storage) || (type(self.storage) == int ? self.storage >= 0 : (!self.storage.startsWith('-') && isQuantity(self.storage)))",message="storageClasses[].storage must be a valid non-negative Kubernetes quantity"
type StorageClassQuota struct {
	// storageClassName is the Kubernetes StorageClass name.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$"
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
// +kubebuilder:validation:XValidation:rule="!has(self.maxStorage) || quantity(string(self.maxStorage)).isGreaterThan(quantity('0'))",message="quota.maxStorage must be greater than zero"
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
	// maxGPUs optionally caps total GPU requests across all configured accelerator
	// resources (platform config gpu.resourceNames, defaulting to nvidia.com/gpu)
	// via native ResourceQuota. Leave nil when Kueue manages GPU quotas; set 0 to
	// forbid GPU requests or a positive integer to cap them.
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxGPUs *int32 `json:"maxGPUs,omitempty"`
	// maxStorage caps persistent and shared storage combined (nil means unlimited).
	// +optional
	MaxStorage *resource.Quantity `json:"maxStorage,omitempty"`
	// storageClasses limits capacity and PVC count per StorageClass.
	// +optional
	// +kubebuilder:validation:MaxItems=30
	// +listType=map
	// +listMapKey=storageClassName
	StorageClasses []StorageClassQuota `json:"storageClasses,omitempty"`
	// limitRange optionally projects a Kubernetes LimitRange with per-container
	// CPU/memory defaults and upper bounds into the namespace.
	// +optional
	LimitRange *ContainerLimitRange `json:"limitRange,omitempty"`
}

// SuspendPolicy controls the Kueue ClusterQueue stopPolicy applied when a Workspace
// is suspended.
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
// +kubebuilder:validation:XValidation:rule="!has(self.lendingLimitGPUs) || self.lendingLimitGPUs <= self.gpus",message="lendingLimitGPUs must not exceed gpus"
type WorkspaceReservedQuota struct {
	// gpuModel is the normalized accelerator family slug (e.g. "h800", "5090", "cpu").
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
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
// +kubebuilder:validation:XValidation:rule="!has(self.quotas) || self.quotas.all(q, self.quotas.exists_one(x, x.gpuModel.lowerAscii() == q.gpuModel.lowerAscii() && (has(x.rdma) ? x.rdma : false) == (has(q.rdma) ? q.rdma : false)))",message="reserved.quotas must not contain duplicate (gpuModel, rdma) entries"
type WorkspaceReservedQueueSpec struct {
	// enabled controls whether this workspace receives a managed "reserved" queue.
	// When nil, defaults to true whenever quotas is non-empty, and false otherwise.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// maxExecutionTime optionally sets the default and upper-bound maximum workload
	// execution time for the reserved queue.
	// +optional
	MaxExecutionTime *metav1.Duration `json:"maxExecutionTime,omitempty"`
	// queueingStrategy selects the Kueue ClusterQueue queueing strategy for the reserved queue
	// ("BestEffortFIFO" or "StrictFIFO"). Empty inherits platform compute.reservedQueueingStrategy
	// (default "BestEffortFIFO"). Set "StrictFIFO" to prevent multi-node gang jobs from starvation.
	// +kubebuilder:validation:Enum=BestEffortFIFO;StrictFIFO
	// +optional
	QueueingStrategy string `json:"queueingStrategy,omitempty"`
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
	// When nil, inherits platform compute defaults (ondemand defaults to true; spot defaults to false
	// unless ondemand is disabled on a tidal cluster or compute.spotEnabled is true).
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// borrowLimitByFamily caps simultaneous borrowed GPUs per hardware family key (e.g. "h800-rdma": 16).
	// Omitted families default to unlimited borrowing up to cohort capacity; 0 forbids borrowing.
	// +kubebuilder:validation:XValidation:rule="self.all(k, self[k] >= 0)",message="borrowLimitByFamily values must be non-negative"
	// +optional
	BorrowLimitByFamily map[string]int32 `json:"borrowLimitByFamily,omitempty"`
	// maxExecutionTime optionally sets the default and upper-bound maximum workload
	// execution time for this elastic queue.
	// +optional
	MaxExecutionTime *metav1.Duration `json:"maxExecutionTime,omitempty"`
	// queueingStrategy selects the Kueue ClusterQueue queueing strategy for this elastic queue
	// ("BestEffortFIFO" or "StrictFIFO"). Empty inherits platform defaults ("BestEffortFIFO").
	// +kubebuilder:validation:Enum=BestEffortFIFO;StrictFIFO
	// +optional
	QueueingStrategy string `json:"queueingStrategy,omitempty"`
	// fairSharingWeight optionally overrides the Kueue FairSharing weight for this elastic queue
	// independently from spec.compute.fairSharingWeight.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10000
	// +optional
	FairSharingWeight *int32 `json:"fairSharingWeight,omitempty"`
}

// WorkspaceComputeSpec groups all three orthogonal Kueue compute-queue tiers of a Workspace:
// reserved (pre-paid guaranteed), ondemand (post-paid full-price elastic), and spot (post-paid preemptible).
// +kubebuilder:validation:XValidation:rule="!(has(self.reserved) && has(self.reserved.enabled) && !self.reserved.enabled && has(self.ondemand) && has(self.ondemand.enabled) && !self.ondemand.enabled && has(self.spot) && has(self.spot.enabled) && !self.spot.enabled)",message="at least one of reserved, ondemand, or spot queue must be enabled"
// +kubebuilder:validation:XValidation:rule="!has(self.defaultQueue) || size(self.defaultQueue) == 0 || (self.defaultQueue == 'reserved' && (!has(self.reserved) || !has(self.reserved.enabled) || self.reserved.enabled)) || (self.defaultQueue == 'ondemand' && (!has(self.ondemand) || !has(self.ondemand.enabled) || self.ondemand.enabled)) || (self.defaultQueue == 'spot' && (!has(self.spot) || !has(self.spot.enabled) || self.spot.enabled))",message="defaultQueue must not select an explicitly disabled queue"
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
	// Empty inherits platform config instanceTypes.defaultPolicy (which defaults to "Strict").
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
	// defaultJobTTLSecondsAfterFinished sets the default batch/v1 Job
	// spec.ttlSecondsAfterFinished injected by the mutating webhook from the cached
	// Workspace object (minimum 60, maximum 2592000).
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=2592000
	// +optional
	DefaultJobTTLSecondsAfterFinished *int32 `json:"defaultJobTTLSecondsAfterFinished,omitempty"`
	// allowedPriorityClasses optionally restricts which Kubernetes Pod PriorityClasses
	// workloads in this workspace may select (subset of ws-serving, ws-interactive,
	// ws-batch, ws-spot). Empty (default) allows all four platform PriorityClasses
	// subject to queue rules (spot always requires ws-spot).
	// +listType=set
	// +kubebuilder:validation:MaxItems=4
	// +kubebuilder:validation:items:Enum=ws-serving;ws-interactive;ws-batch;ws-spot
	// +optional
	AllowedPriorityClasses []string `json:"allowedPriorityClasses,omitempty"`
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
// +kubebuilder:validation:XValidation:rule="(!has(self.egressMode) || self.egressMode != 'DenyAll') || ((!has(self.egressAllowCIDRs) || size(self.egressAllowCIDRs) == 0) && (!has(self.egressAllowDomains) || size(self.egressAllowDomains) == 0) && (!has(self.egressProfiles) || size(self.egressProfiles) == 0))",message="egressAllowCIDRs, egressAllowDomains, and egressProfiles must be empty when egressMode is DenyAll"
// +kubebuilder:validation:XValidation:rule="(!has(self.egressMode) || self.egressMode != 'DenyAll') || !has(self.allowKubeAPIServer) || !self.allowKubeAPIServer",message="allowKubeAPIServer must not be true when egressMode is DenyAll"
// +kubebuilder:validation:XValidation:rule="!has(self.egressAllowNamespaces) || self.egressAllowNamespaces.all(ns, !(ns in ['default', 'kube-system', 'kube-public', 'kube-node-lease', 'workspace-system', 'workspace-accounts', 'workspace-managers', 'kueue-system', 'cert-manager', 'cilium-secrets']) && !ns.startsWith('kube-'))",message="egressAllowNamespaces must not include reserved system namespaces"
// +kubebuilder:validation:XValidation:rule="!has(self.ingressAllowNamespaces) || self.ingressAllowNamespaces.all(ns, !(ns in ['default', 'kube-system', 'kube-public', 'kube-node-lease', 'workspace-system', 'workspace-accounts', 'workspace-managers', 'kueue-system', 'cert-manager', 'cilium-secrets']) && !ns.startsWith('kube-'))",message="ingressAllowNamespaces must not include reserved system namespaces"
type WorkspaceNetworkSpec struct {
	// isolateCrossWorkspace blocks east-west traffic between distinct Workspaces (defaults to true when nil).
	// +optional
	IsolateCrossWorkspace *bool `json:"isolateCrossWorkspace,omitempty"`
	// ingressAllowNamespaces lists additional Kubernetes Namespace names allowed to
	// initiate ingress connections into this namespace when isolateCrossWorkspace is true.
	// +optional
	// +kubebuilder:validation:MaxItems=256
	// +kubebuilder:validation:items:MaxLength=63
	// +kubebuilder:validation:items:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	IngressAllowNamespaces []string `json:"ingressAllowNamespaces,omitempty"`
	// egressAllowNamespaces lists additional Kubernetes Namespace names this namespace
	// may initiate egress connections to.
	// +optional
	// +kubebuilder:validation:MaxItems=256
	// +kubebuilder:validation:items:MaxLength=63
	// +kubebuilder:validation:items:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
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
	// +kubebuilder:validation:MaxItems=256
	// +kubebuilder:validation:items:MaxLength=43
	// +kubebuilder:validation:items:XValidation:rule="isCIDR(self)",message="must be a valid CIDR in IP/prefixlen notation"
	EgressAllowCIDRs []string `json:"egressAllowCIDRs,omitempty"`
	// egressAllowDomains lists outbound DNS/wildcard patterns (enforced via CiliumNetworkPolicy toFQDNs).
	// +optional
	// +kubebuilder:validation:MaxItems=256
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=253
	// +kubebuilder:validation:items:Pattern="^[a-zA-Z0-9*]([a-zA-Z0-9*-]{0,61}[a-zA-Z0-9*])?(\\.[a-zA-Z0-9*]([a-zA-Z0-9*-]{0,61}[a-zA-Z0-9*])?)*$"
	EgressAllowDomains []string `json:"egressAllowDomains,omitempty"`
	// egressDenyCIDRs lists outbound IP/CIDR blocklist entries (deny always overrides allow).
	// +optional
	// +kubebuilder:validation:MaxItems=256
	// +kubebuilder:validation:items:MaxLength=43
	// +kubebuilder:validation:items:XValidation:rule="isCIDR(self)",message="must be a valid CIDR in IP/prefixlen notation"
	EgressDenyCIDRs []string `json:"egressDenyCIDRs,omitempty"`
	// allowKubeAPIServer permits workspace pods to reach the cluster Kubernetes API
	// server (kube-apiserver entity on TCP 443 and 6443) when egressMode is not DenyAll.
	// Defaults to platform network.defaultAllowKubeAPIServer (false) when omitted.
	// +optional
	AllowKubeAPIServer *bool `json:"allowKubeAPIServer,omitempty"`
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
	// gatewayAccessMode controls whether this workspace accepts Shared gateways (default when unset)
	// or Dedicated gateways. It intentionally carries no OpenAPI default so WorkspaceTemplate
	// defaults are not overwritten before template merging.
	// +kubebuilder:validation:Enum=Shared;Dedicated
	// +optional
	GatewayAccessMode string `json:"gatewayAccessMode,omitempty"`
}

// EffectiveEgressMode returns the egress mode the reconcilers enforce: the declared mode, or
// EgressModeAllowAll when omitted (see WorkspaceNetworkSpec.EgressMode).
func (n WorkspaceNetworkSpec) EffectiveEgressMode() EgressMode {
	if n.EgressMode != "" {
		return n.EgressMode
	}
	return EgressModeAllowAll
}

// IsolatesCrossWorkspace reports whether east-west isolation is enabled, treating an omitted
// isolateCrossWorkspace as true.
func (n WorkspaceNetworkSpec) IsolatesCrossWorkspace() bool {
	return n.IsolateCrossWorkspace == nil || *n.IsolateCrossWorkspace
}

// AgentAccessMode controls in-cluster Kubernetes API access provisioned for
// interactive development / AI-agent Pods inside a Workspace namespace.
// +kubebuilder:validation:Enum=Disabled;ReadOnly;Runner
type AgentAccessMode string

const (
	// AgentAccessModeDisabled disables in-namespace managed agent ServiceAccounts (default).
	AgentAccessModeDisabled AgentAccessMode = "Disabled"
	// AgentAccessModeReadOnly provisions ws-agent-view bound to workspace-view.
	AgentAccessModeReadOnly AgentAccessMode = "ReadOnly"
	// AgentAccessModeRunner provisions both ws-agent-view (workspace-view) and
	// ws-agent-runner (workspace-agent-runner with anti-blast-radius guardrails).
	AgentAccessModeRunner AgentAccessMode = "Runner"
)

// WorkspaceAgentAccessSpec configures optional in-namespace Kubernetes API access
// for interactive agent workloads inside a Workspace.
type WorkspaceAgentAccessSpec struct {
	// mode selects the highest in-namespace agent access tier provisioned in this
	// Workspace: Disabled (default), ReadOnly, or Runner.
	// +optional
	Mode AgentAccessMode `json:"mode,omitempty"`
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
// +kubebuilder:validation:XValidation:rule="!has(self.labels) || self.labels.all(k, !k.startsWith('workspace.scclabs.dev/') && !k.contains('.workspace.scclabs.dev/') && !k.contains('kubernetes.io/') && !k.contains('k8s.io/'))",message="namespaceMetadata.labels must not use reserved workspace, pod-security, kubernetes.io, or k8s.io keys"
// +kubebuilder:validation:XValidation:rule="!has(self.annotations) || self.annotations.all(k, !k.startsWith('workspace.scclabs.dev/') && !k.contains('.workspace.scclabs.dev/') && !k.contains('kubernetes.io/') && !k.contains('k8s.io/'))",message="namespaceMetadata.annotations must not use reserved workspace, pod-security, kubernetes.io, or k8s.io keys"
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
	// freezeAccessOnExpiry suspends every managed Tier 2 RoleBinding
	// (revoking external kubeconfig access) once spec.expiresAt
	// passes, in addition to suspending the queues. Defaults to false.
	// +optional
	FreezeAccessOnExpiry *bool `json:"freezeAccessOnExpiry,omitempty"`
	// gracePeriodAfterExpiry keeps the workspace data untouched after spec.expiresAt while
	// reporting RetentionExpired only once the grace period elapses. The namespace is never
	// deleted automatically.
	// +optional
	GracePeriodAfterExpiry *metav1.Duration `json:"gracePeriodAfterExpiry,omitempty"`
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

// WorkspaceTagRetentionPolicy declares Harbor project tag retention cleanup rules.
// +kubebuilder:validation:XValidation:rule="has(self.keepLastCount) || has(self.keepDays)",message="tagRetention must specify at least one of keepLastCount or keepDays"
// +kubebuilder:validation:XValidation:rule="!has(self.schedule) || size(self.schedule) == 0 || self.schedule.matches('^[0-9A-Za-z*/?,-]+([ ][0-9A-Za-z*/?,-]+){5}$')",message="tagRetention.schedule must be a 6-field Harbor cron expression (e.g. '0 0 2 * * *')"
type WorkspaceTagRetentionPolicy struct {
	// keepLastCount retains the most recently pushed N tags per repository.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1000
	KeepLastCount *int32 `json:"keepLastCount,omitempty"`
	// keepDays retains tags pushed within the last N days.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=3650
	KeepDays *int32 `json:"keepDays,omitempty"`
	// excludeTagPattern protects matching tags (e.g. "v*") from retention deletion.
	// +optional
	// +kubebuilder:validation:MaxLength=128
	ExcludeTagPattern string `json:"excludeTagPattern,omitempty"`
	// schedule is the Harbor retention cron schedule (defaults to "0 0 2 * * *").
	// +optional
	// +kubebuilder:validation:MaxLength=64
	Schedule string `json:"schedule,omitempty"`
}

// WorkspaceRegistrySpec configures optional Harbor project lifecycle and
// namespace read-only pull credential provisioning for a Workspace.
// workspace strictly manages only the Harbor project, the tenant namespace
// read-only pull Secret, and optional attachment to ServiceAccount/default;
// it never creates build namespaces or push Secrets.
// +kubebuilder:validation:XValidation:rule="!has(self.storageQuota) || quantity(string(self.storageQuota)).isGreaterThan(quantity('0'))",message="spec.registry.storageQuota must be greater than zero"
type WorkspaceRegistrySpec struct {
	// enabled toggles Harbor project and pull Secret provisioning for this workspace.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// project optionally overrides the Harbor project name (defaults to projectPrefix + namespace).
	// Immutable once provisioned.
	// +optional
	// +kubebuilder:validation:MinLength=2
	// +kubebuilder:validation:MaxLength=255
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9._]*[a-z0-9])?$"
	// +kubebuilder:validation:XValidation:rule="!(self in ['library', 'default', 'kube-system', 'kube-public', 'kube-node-lease'])",message="spec.registry.project must not use a reserved Harbor project name"
	Project string `json:"project,omitempty"`
	// storageQuota optionally caps Harbor project storage usage (e.g. "200Gi").
	// Empty uses the operator default (--harbor-storage-quota-bytes).
	// +optional
	StorageQuota *resource.Quantity `json:"storageQuota,omitempty"`
	// allowAdopt permits binding to an existing unlabeled Harbor project.
	// Projects owned by another tenant or cluster are never adopted.
	// +optional
	AllowAdopt *bool `json:"allowAdopt,omitempty"`
	// attachToDefaultSA attaches the managed pull Secret to ServiceAccount/default (defaults to true).
	// +optional
	AttachToDefaultSA *bool `json:"attachToDefaultSA,omitempty"`
	// deletionPolicy controls Harbor project behavior on Workspace deletion: Retain (default) | Delete.
	// Delete only removes an empty project owned by this Workspace namespace.
	// Intentionally carries no OpenAPI default so WorkspaceTemplate defaults are not
	// overwritten before template merging; unset values default to Retain in the controller.
	// +optional
	// +kubebuilder:validation:Enum=Retain;Delete
	DeletionPolicy string `json:"deletionPolicy,omitempty"`
	// tagRetention optionally configures Harbor project tag retention cleanup rules.
	// +optional
	TagRetention *WorkspaceTagRetentionPolicy `json:"tagRetention,omitempty"`
	// immutableTagPatterns optionally configures Harbor immutable tag patterns (e.g. "v*").
	// +optional
	// +kubebuilder:validation:MaxItems=16
	ImmutableTagPatterns []string `json:"immutableTagPatterns,omitempty"`
	// autoScan optionally toggles automatic Harbor vulnerability scanning on image push.
	// +optional
	AutoScan *bool `json:"autoScan,omitempty"`
}

// IsEnabled reports whether registry provisioning is enabled on this spec.
func (r *WorkspaceRegistrySpec) IsEnabled() bool {
	return r != nil && r.Enabled != nil && *r.Enabled
}

// IsAllowAdopt reports whether adopting an unlabeled Harbor project is enabled.
func (r *WorkspaceRegistrySpec) IsAllowAdopt() bool {
	return r != nil && r.AllowAdopt != nil && *r.AllowAdopt
}

// WorkspaceRegistryStatus reports observed non-sensitive Harbor project connection
// info and provisioning state for a Workspace. Credentials are never exposed here.
type WorkspaceRegistryStatus struct {
	// phase is Pending | Ready | Conflict | Error | Disabled.
	// +optional
	// +kubebuilder:validation:Enum=Pending;Ready;Conflict;Error;Disabled
	Phase string `json:"phase,omitempty"`
	// project is the Harbor project name backing this workspace.
	// +optional
	Project string `json:"project,omitempty"`
	// provisionedProject records the immutable Harbor project name once provisioned,
	// preventing two-step rebinding if spec.registry is temporarily cleared or disabled.
	// +optional
	ProvisionedProject string `json:"provisionedProject,omitempty"`
	// projectID is Harbor's numeric project identifier.
	// +optional
	ProjectID int64 `json:"projectID,omitempty"`
	// ociPrefix is the full OCI image prefix for this workspace (e.g. "harbor.example.com/team-a").
	// +optional
	OCIPrefix string `json:"ociPrefix,omitempty"`
	// publicOciPrefix is the OCI image prefix for shared platform public images (e.g. "harbor.example.com/public").
	// +optional
	PublicOCIPrefix string `json:"publicOciPrefix,omitempty"`
	// consoleURL is the direct Harbor Web UI URL for this project.
	// +optional
	ConsoleURL string `json:"consoleURL,omitempty"`
	// pullSecret is the read-only pull Secret name provisioned in the workspace namespace.
	// +optional
	PullSecret string `json:"pullSecret,omitempty"`
	// storageQuotaBytes is the effective Harbor storage quota in bytes (-1 means unlimited).
	// +optional
	StorageQuotaBytes *int64 `json:"storageQuotaBytes,omitempty"`
	// storageUsedBytes is the observed Harbor project storage usage in bytes, when reported by Harbor.
	// +optional
	StorageUsedBytes *int64 `json:"storageUsedBytes,omitempty"`
	// message explains conflict, disabled, pending, or error states.
	// +optional
	Message string `json:"message,omitempty"`
	// lastRotatedNonce records the most recently honored workspace.scclabs.dev/rotate-registry-at annotation value.
	// +optional
	LastRotatedNonce string `json:"lastRotatedNonce,omitempty"`
	// activeRobotID is the authoritative Harbor ID of the currently active pull robot (controller-only).
	// +optional
	ActiveRobotID int64 `json:"activeRobotID,omitempty"`
	// activeRobotName is the Harbor name of the currently active pull robot (controller-only).
	// +optional
	ActiveRobotName string `json:"activeRobotName,omitempty"`
	// activeRobotSlot is the active rotation slot ("a" or "b").
	// +optional
	ActiveRobotSlot string `json:"activeRobotSlot,omitempty"`
	// activeRobotExpiresAt is the expiration timestamp of the active pull robot.
	// +optional
	ActiveRobotExpiresAt *metav1.Time `json:"activeRobotExpiresAt,omitempty"`
	// prevRobotID is the Harbor ID of the previous pull robot awaiting retirement after grace period.
	// +optional
	PrevRobotID int64 `json:"prevRobotID,omitempty"`
	// prevRobotName is the Harbor name of the previous pull robot awaiting retirement.
	// +optional
	PrevRobotName string `json:"prevRobotName,omitempty"`
	// prevRobotRetireAt is when the previous pull robot becomes eligible for deletion.
	// +optional
	PrevRobotRetireAt *metav1.Time `json:"prevRobotRetireAt,omitempty"`
	// policySpecHash fingerprints the last successfully reconciled Harbor project policy spec.
	// +optional
	PolicySpecHash string `json:"policySpecHash,omitempty"`
}

// WorkspaceSpec defines the desired state of Workspace.
// +kubebuilder:validation:XValidation:rule="has(oldSelf.__namespace__) == has(self.__namespace__) && (!has(self.__namespace__) || oldSelf.__namespace__ == self.__namespace__)",message="spec.namespace is immutable"
// +kubebuilder:validation:XValidation:rule="(!has(oldSelf.adoptExistingNamespace) ? false : oldSelf.adoptExistingNamespace) == (!has(self.adoptExistingNamespace) ? false : self.adoptExistingNamespace)",message="spec.adoptExistingNamespace is immutable"
// +kubebuilder:validation:XValidation:rule="(!has(oldSelf.registry) || !has(oldSelf.registry.project) || (has(self.registry) && has(self.registry.project) && oldSelf.registry.project == self.registry.project)) && (!(has(oldSelf.registry) && has(oldSelf.registry.enabled) && oldSelf.registry.enabled) || (has(self.registry) && has(oldSelf.registry.project) == has(self.registry.project)))",message="spec.registry cannot be removed and spec.registry.project is immutable once set or enabled (set enabled=false to disable)"
// +kubebuilder:validation:XValidation:rule="!has(self.trashRetention) || duration(self.trashRetention) >= duration('1s')",message="spec.trashRetention must be a valid Go duration >= 1s (e.g. 168h)"
// +kubebuilder:validation:XValidation:rule="has(self.templateRef) || !has(self.compute) || !has(self.compute.defaultQueue) || self.compute.defaultQueue != 'reserved' || (has(self.compute.reserved) && (!has(self.compute.reserved.enabled) ? (has(self.compute.reserved.quotas) && size(self.compute.reserved.quotas) > 0) : self.compute.reserved.enabled))",message="defaultQueue 'reserved' requires an enabled reserved queue (or a templateRef providing one)"
// +kubebuilder:validation:XValidation:rule="has(self.templateRef) || !has(self.compute) || !((!has(self.compute.reserved) || (has(self.compute.reserved.enabled) ? !self.compute.reserved.enabled : (!has(self.compute.reserved.quotas) || size(self.compute.reserved.quotas) == 0))) && has(self.compute.ondemand) && has(self.compute.ondemand.enabled) && !self.compute.ondemand.enabled && has(self.compute.spot) && has(self.compute.spot.enabled) && !self.compute.spot.enabled)",message="at least one of reserved, ondemand, or spot queue must be enabled"
// +kubebuilder:validation:XValidation:rule="(has(oldSelf.compute) && has(self.compute) && oldSelf.compute == self.compute) || !has(self.compute) || !has(self.compute.defaultQueue) || self.compute.defaultQueue != 'reserved' || (has(self.compute.reserved) && (!has(self.compute.reserved.enabled) ? (has(self.compute.reserved.quotas) && size(self.compute.reserved.quotas) > 0) : self.compute.reserved.enabled))",message="defaultQueue 'reserved' requires an enabled reserved queue"
// +kubebuilder:validation:XValidation:rule="(has(oldSelf.compute) && has(self.compute) && oldSelf.compute == self.compute) || !has(self.compute) || !((!has(self.compute.reserved) || (has(self.compute.reserved.enabled) ? !self.compute.reserved.enabled : (!has(self.compute.reserved.quotas) || size(self.compute.reserved.quotas) == 0))) && has(self.compute.ondemand) && has(self.compute.ondemand.enabled) && !self.compute.ondemand.enabled && has(self.compute.spot) && has(self.compute.spot.enabled) && !self.compute.spot.enabled)",message="at least one of reserved, ondemand, or spot queue must be enabled"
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
	Namespace string `json:"namespace,omitempty"`
	// adoptExistingNamespace explicitly permits adopting a pre-existing Namespace
	// that does not carry workspace.scclabs.dev/name. Adopted namespaces preserve
	// their existing default ServiceAccount and any PodSecurity level they already
	// declare, and are always retained when the Workspace is deleted (regardless of
	// deletionPolicy). Adoption is not a security exemption: unless
	// spec.enforceSecurityPolicy=false is set, an adopted Namespace gets the
	// workspace.scclabs.dev/security-policy=enforce label that binds the tenant
	// admission policies, and every PodSecurity level it does not declare itself —
	// so it cannot end up without an enforce level. Immutable once set.
	// +optional
	AdoptExistingNamespace bool `json:"adoptExistingNamespace,omitempty"`
	// suspend freezes workloads in the workspace (pods=0 in ResourceQuota and stopPolicy
	// on dedicated ClusterQueues or shared-queue LocalQueues) without deleting persistent storage.
	// +optional
	Suspend bool `json:"suspend,omitempty"`
	// suspendPolicy selects the Kueue ClusterQueue/LocalQueue stopPolicy when suspend is true:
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
	// resourcePools lists physical ResourcePool names this workspace may explicitly target.
	// When empty, the workspace may access all untainted shared pools (tainted isolated pools
	// always require explicit listing here).
	// +optional
	// +kubebuilder:validation:MaxItems=64
	ResourcePools []string `json:"resourcePools,omitempty"`
	// storagePools lists Kubernetes StorageClassNames this workspace is allowed to use
	// (empty allows all StorageClasses).
	// +optional
	// +kubebuilder:validation:MaxItems=64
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
	// Omitted projects the platform-default isolation (east-west isolation plus the platform
	// egress deny CIDRs). Omission only projects no NetworkPolicy at all when platform config
	// sets network.omitSpecPolicy=disabled (legacy behaviour).
	// +optional
	Network *WorkspaceNetworkSpec `json:"network,omitempty"`
	// registry optionally configures Harbor project lifecycle, policies, and
	// tenant namespace read-only pull credential provisioning.
	// +optional
	Registry *WorkspaceRegistrySpec `json:"registry,omitempty"`
	// syncSharedResources controls whether platform sharedResources are mirrored into
	// this namespace. Nil defaults to true for managed workspaces and false for adopted namespaces.
	// +optional
	SyncSharedResources *bool `json:"syncSharedResources,omitempty"`
	// enforceSecurityPolicy controls whether workspace.scclabs.dev/security-policy=enforce
	// is applied to this namespace, which binds the tenant admission policies; it also
	// gates projection of the platform PodSecurity levels onto an adopted namespace
	// that does not declare them itself. Nil defaults to true, for managed
	// and adopted namespaces alike; setting it to false is the explicit, cluster-admin
	// only opt-out for a brownfield namespace that cannot yet meet the tenant admission
	// policies.
	// +optional
	EnforceSecurityPolicy *bool `json:"enforceSecurityPolicy,omitempty"`
	// trashRetention is how long deleted volumes are kept before they are
	// purged, unless a volume sets its own expiry. Defaults to the platform setting.
	// Deprecated: prefer spec.namespaceMetadata.annotations for external volume-retention policies;
	// retained in v1alpha1 for backward compatibility.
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
	// agentAccess optionally provisions scoped in-namespace ServiceAccounts
	// (ws-agent-view / ws-agent-runner), RoleBindings, and per-Pod kube-apiserver
	// network access for interactive agent workloads inside this Workspace.
	// Defaults to Disabled when omitted.
	// +optional
	AgentAccess *WorkspaceAgentAccessSpec `json:"agentAccess,omitempty"`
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
	// clusterQueue is the backing Kueue ClusterQueue for the workspace's default queue
	// (e.g. "shared-<cohort>-ondemand" in shared elastic mode, or "<ns>-reserved"/"<ns>-ondemand").
	// +optional
	ClusterQueue string `json:"clusterQueue,omitempty"`
	// localQueue is the workspace's default LocalQueue name ("reserved", "ondemand", or "spot").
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
	// appliedTemplate records the WorkspaceTemplate merged into this Workspace.
	// +optional
	AppliedTemplate *WorkspaceAppliedTemplateStatus `json:"appliedTemplate,omitempty"`
	// registry reports non-sensitive Harbor project connection details and state.
	// +optional
	Registry *WorkspaceRegistryStatus `json:"registry,omitempty"`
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
	ConditionRegistry  = "RegistryReady"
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
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 40",message="workspace name must be a DNS label of at most 40 characters"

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

// EffectiveNetwork returns the network spec this Workspace is reconciled with: an omitted
// spec.network is normalized to the empty spec, meaning platform-default isolation (east-west
// isolation on plus the platform egress deny CIDRs) rather than "no network policy at all".
// Whether an omitted spec.network really projects nothing is a platform decision
// (platform config network.omitSpecPolicy=disabled).
func (w *Workspace) EffectiveNetwork() WorkspaceNetworkSpec {
	if w == nil || w.Spec.Network == nil {
		return WorkspaceNetworkSpec{}
	}
	return *w.Spec.Network
}

// EffectiveAgentAccessMode returns the normalized in-namespace agent access mode,
// defaulting to AgentAccessModeDisabled when omitted.
func (w *Workspace) EffectiveAgentAccessMode() AgentAccessMode {
	if w == nil || w.Spec.AgentAccess == nil || w.Spec.AgentAccess.Mode == "" {
		return AgentAccessModeDisabled
	}
	return w.Spec.AgentAccess.Mode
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
