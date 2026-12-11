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

// WorkspaceComputeQuota declares logical guaranteed and elastic limits for one
// accelerator family inside the shared compute cohort.
type WorkspaceComputeQuota struct {
	// gpuModel is the normalized accelerator family slug (e.g. "h800", "5090", "cpu").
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

// WorkspaceSpotQuota bounds opportunistic Spot queue consumption for one namespace.
// +kubebuilder:validation:XValidation:rule="!has(self.maxExecutionTime) || duration(self.maxExecutionTime) >= duration('1s')",message="spot.maxExecutionTime must be a positive duration of at least 1s"
type WorkspaceSpotQuota struct {
	// enabled controls whether the namespace receives a managed "spot" queue (defaults to true).
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// borrowLimitByFamily caps simultaneous Spot GPUs per hardware family key (e.g. "h800-rdma": 32).
	// +optional
	BorrowLimitByFamily map[string]int32 `json:"borrowLimitByFamily,omitempty"`
	// maxExecutionTime optionally sets the default maximum workload execution time for the spot queue
	// (projected to workloads via kueue.x-k8s.io/max-exec-time-seconds when omitted).
	// +optional
	MaxExecutionTime *metav1.Duration `json:"maxExecutionTime,omitempty"`
}

// WorkspaceComputeSpec groups all Kueue compute-queue configuration of a Workspace:
// ondemand enablement, guaranteed per-family quotas, and the opportunistic Spot tier.
// +kubebuilder:validation:XValidation:rule="!(has(self.ondemandEnabled) && !self.ondemandEnabled && has(self.spot) && has(self.spot.enabled) && !self.spot.enabled)",message="at least one of ondemand or spot queue must be enabled"
// +kubebuilder:validation:XValidation:rule="!has(self.defaultQueue) || size(self.defaultQueue) == 0 || (self.defaultQueue == 'ondemand' && (!has(self.ondemandEnabled) || self.ondemandEnabled)) || (self.defaultQueue == 'spot' && (!has(self.spot) || !has(self.spot.enabled) || self.spot.enabled))",message="defaultQueue must select an enabled ondemand or spot queue"
// +kubebuilder:validation:XValidation:rule="!(has(self.ondemandEnabled) && !self.ondemandEnabled && has(self.guarantees) && size(self.guarantees) > 0)",message="guarantees cannot be configured when ondemandEnabled is false"
// +kubebuilder:validation:XValidation:rule="!has(self.maxExecutionTime) || duration(self.maxExecutionTime) >= duration('1s')",message="maxExecutionTime must be a positive duration of at least 1s"
// +kubebuilder:validation:XValidation:rule="!has(self.schedules) || self.schedules.all(s, self.schedules.filter(x, x.name == s.name).size() == 1)",message="schedule names must be unique"
type WorkspaceComputeSpec struct {
	// defaultQueue selects the LocalQueue automatically injected onto workloads
	// that omit kueue.x-k8s.io/queue-name ("ondemand" or "spot").
	// Empty inherits platform compute.defaultQueue (or falls back to the enabled queue).
	// +kubebuilder:validation:Enum=ondemand;spot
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
	// ondemandEnabled controls whether this workspace receives a managed "ondemand" queue.
	// When nil, inherits platform compute.ondemandEnabled (defaults to true; false on tidal/spot-only clusters).
	// +optional
	OnDemandEnabled *bool `json:"ondemandEnabled,omitempty"`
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
	// maxExecutionTime optionally sets the default maximum workload execution time for the
	// ondemand queue (and fallback for spot when spot.maxExecutionTime is unset).
	// +optional
	MaxExecutionTime *metav1.Duration `json:"maxExecutionTime,omitempty"`
	// guarantees declares per-accelerator logical guaranteed GPUs, borrowing limits,
	// and lending limits in the shared compute cohort. Entries are keyed by
	// (gpuModel, rdma); keep them unique. GPU families omitted here default to
	// borrowingLimit=0 on the ondemand queue (opportunistic usage must use spot).
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	Guarantees []WorkspaceComputeQuota `json:"guarantees,omitempty"`
	// spot configures opportunistic Spot queue caps per hardware family.
	// +optional
	Spot *WorkspaceSpotQuota `json:"spot,omitempty"`
	// defaultJobTTLSecondsAfterFinished is projected to the Namespace label
	// workspace.scclabs.dev/default-job-ttl so the mutating webhook can default
	// batch/v1 Job spec.ttlSecondsAfterFinished without CRD lookups (minimum 60).
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=2592000
	// +optional
	DefaultJobTTLSecondsAfterFinished *int32 `json:"defaultJobTTLSecondsAfterFinished,omitempty"`
	// idlePolicy configures optional idle GPU detection and reaping for this namespace.
	// +optional
	IdlePolicy *IdleReaperPolicy `json:"idlePolicy,omitempty"`
	// schedules declares cron-based tidal quota windows. The active window's guarantees
	// replace the baseline guarantees in the projected ClusterQueue and cohort accounting.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=16
	Schedules []QuotaScheduleWindow `json:"schedules,omitempty"`
	// admissionChecks is projected verbatim to ClusterQueue.spec.admissionChecks
	// (for example Kueue ProvisioningRequest checks from Cluster Autoscaler).
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	// +kubebuilder:validation:items:MaxLength=253
	// +kubebuilder:validation:items:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$"
	AdmissionChecks []string `json:"admissionChecks,omitempty"`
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

// WorkspaceRegistrySpec configures Harbor project provisioning for a Workspace.
// Immutability of project is enforced on WorkspaceSpec so adding or removing
// the whole registry block is covered too.
type WorkspaceRegistrySpec struct {
	// enabled toggles Harbor project and credential provisioning for this workspace.
	// Defaults to true when the operator is configured with --harbor-url.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// project explicitly overrides the Harbor project name.
	// Empty defaults to the operator projectPrefix + status.namespace (1:1 namespace name by default).
	// Immutable once set or left empty.
	// +optional
	// +kubebuilder:validation:MinLength=2
	// +kubebuilder:validation:MaxLength=255
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9._]*[a-z0-9])?$"
	// +kubebuilder:validation:XValidation:rule="self != 'library'",message="spec.registry.project must not use the reserved name library"
	Project string `json:"project,omitempty"`
	// storageQuota caps Harbor project storage usage (e.g. "200Gi").
	// Empty uses the operator default (--harbor-storage-quota-bytes).
	// +optional
	StorageQuota *resource.Quantity `json:"storageQuota,omitempty"`
	// deletionPolicy controls whether deleting the Workspace also deletes the
	// Harbor project. Delete only removes an empty project owned by this
	// workspace; a non-empty or shared project is always retained. Defaults to Retain.
	// +optional
	// +kubebuilder:default=Retain
	DeletionPolicy DeletionPolicy `json:"deletionPolicy,omitempty"`
	// allowAdopt permits binding to an existing Harbor project that does not carry
	// this workspace's ownership label. An unlabelled project is claimed; a project
	// owned by another workspace/cluster is shared without relabelling (its owner
	// keeps control of quota and deletion).
	// +optional
	AllowAdopt bool `json:"allowAdopt,omitempty"`
	// oidcAdminGroup optionally names a Harbor OIDC user group to grant ProjectAdmin
	// access on this workspace's Harbor project.
	// +optional
	// +kubebuilder:validation:MaxLength=255
	OIDCAdminGroup string `json:"oidcAdminGroup,omitempty"`
}

// WorkspaceRegistryStatus reports non-sensitive Harbor project connection details
// and provisioning state for a Workspace. Credentials are never exposed here.
type WorkspaceRegistryStatus struct {
	// phase is Ready | Conflict | Error | Disabled.
	// +optional
	Phase string `json:"phase,omitempty"`
	// project is the Harbor project name backing this workspace.
	// +optional
	Project string `json:"project,omitempty"`
	// projectID is Harbor's numeric project identifier.
	// +optional
	ProjectID int64 `json:"projectID,omitempty"`
	// ociPrefix is the full OCI image prefix for this workspace (e.g. "registry.example.com/team-a").
	// +optional
	OCIPrefix string `json:"ociPrefix,omitempty"`
	// publicOciPrefix is the OCI image prefix for shared platform public images (e.g. "registry.example.com/library").
	// +optional
	PublicOCIPrefix string `json:"publicOciPrefix,omitempty"`
	// consoleURL is the direct Harbor Web UI URL for this project.
	// +optional
	ConsoleURL string `json:"consoleURL,omitempty"`
	// apiURL is the Harbor v2 REST API base URL for this project.
	// +optional
	APIURL string `json:"apiURL,omitempty"`
	// pullSecret is the Secret name injected into the workspace namespace and default ServiceAccount.
	// +optional
	PullSecret string `json:"pullSecret,omitempty"`
	// pushSecret is the Secret name provisioned in the companion build namespace (<ns>-build).
	// +optional
	PushSecret string `json:"pushSecret,omitempty"`
	// storageQuotaBytes is the effective Harbor storage quota in bytes (-1 means unlimited).
	// +optional
	StorageQuotaBytes *int64 `json:"storageQuotaBytes,omitempty"`
	// message explains conflict or error states.
	// +optional
	Message string `json:"message,omitempty"`
}

// WorkspaceObservabilityStatus reports where a workspace reads its monitoring
// data and the non-sensitive Secret names issued by the observability operator.
type WorkspaceObservabilityStatus struct {
	// metricsURL is the Prometheus-compatible query endpoint scoped to this
	// workspace namespace; add it to Grafana as a Prometheus data source.
	// +optional
	MetricsURL string `json:"metricsURL,omitempty"`
	// logsURL is the namespace-scoped log query endpoint published when
	// platform observability.logsGatewayURL is configured.
	// +optional
	LogsURL string `json:"logsURL,omitempty"`
	// credentialsSecret is the Secret name in the workspace namespace holding
	// Basic Auth and Bearer credentials issued by the observability operator.
	// +optional
	CredentialsSecret string `json:"credentialsSecret,omitempty"`
	// grafanaURL is the shared Grafana console (with ?orgId= when provisioned).
	// +optional
	GrafanaURL string `json:"grafanaURL,omitempty"`
	// grafanaOrgID is the dedicated Grafana Organization ID for this namespace.
	// +optional
	GrafanaOrgID int64 `json:"grafanaOrgID,omitempty"`
	// grafanaLoginSecret is the Secret name holding local Grafana login credentials
	// when local-user provisioning is enabled on the observability operator.
	// +optional
	GrafanaLoginSecret string `json:"grafanaLoginSecret,omitempty"`
}

// NamespaceMetadataSpec declares custom labels and annotations propagated to the
// Workspace's managed Kubernetes Namespace.
// +kubebuilder:validation:XValidation:rule="!has(self.labels) || self.labels.all(k, !k.startsWith('workspace.scclabs.dev/') && !k.contains('.workspace.scclabs.dev/') && !k.contains('kubernetes.io/') && !k.contains('k8s.io/') && !k.startsWith('obs.scclabs.dev/') && !k.startsWith('gateway.scclabs.dev/'))",message="namespaceMetadata.labels must not use reserved workspace, pod-security, kubernetes.io, k8s.io, kueue.x-k8s.io, obs.scclabs.dev, or gateway.scclabs.dev keys"
// +kubebuilder:validation:XValidation:rule="!has(self.annotations) || self.annotations.all(k, !k.startsWith('workspace.scclabs.dev/') && !k.contains('.workspace.scclabs.dev/') && !k.contains('kubernetes.io/') && !k.contains('k8s.io/') && !k.startsWith('obs.scclabs.dev/') && !k.startsWith('gateway.scclabs.dev/'))",message="namespaceMetadata.annotations must not use reserved workspace, pod-security, kubernetes.io, k8s.io, kueue.x-k8s.io, obs.scclabs.dev, or gateway.scclabs.dev keys"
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

// WorkspaceStorageSpec reuses the NamespaceStorage volume and shared dataset
// definitions to project optional persistent storage for a Workspace namespace.
type WorkspaceStorageSpec struct {
	// storagePools lists StorageClass names allowed for this namespace's volumes.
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

// BillingPeriod selects the accounting window of a Workspace budget.
// +kubebuilder:validation:Enum=Monthly;Total
type BillingPeriod string

const (
	// BillingPeriodMonthly resets consumed GPU-hours at the start of each calendar month.
	BillingPeriodMonthly BillingPeriod = "Monthly"
	// BillingPeriodTotal accumulates GPU-hours for the lifetime of the Workspace.
	BillingPeriodTotal BillingPeriod = "Total"
)

// BudgetExceededAction selects the queue action applied once a budget is exhausted.
// +kubebuilder:validation:Enum=Warn;SuspendHold;SuspendHoldAndDrain
type BudgetExceededAction string

const (
	// BudgetExceededWarn only reports ConditionBudgetWarning and events (default).
	BudgetExceededWarn BudgetExceededAction = "Warn"
	// BudgetExceededSuspendHold blocks new admissions without evicting running workloads.
	BudgetExceededSuspendHold BudgetExceededAction = "SuspendHold"
	// BudgetExceededSuspendHoldAndDrain blocks new admissions and evicts running workloads.
	BudgetExceededSuspendHoldAndDrain BudgetExceededAction = "SuspendHoldAndDrain"
)

// WorkspaceBudgetSpec declares the GPU-hour budget guardrails of a Workspace.
// +kubebuilder:validation:XValidation:rule="!has(self.warningThresholdPercent) || (self.warningThresholdPercent >= 1 && self.warningThresholdPercent <= 100)",message="billing.budget.warningThresholdPercent must be between 1 and 100"
type WorkspaceBudgetSpec struct {
	// period selects the accounting window (defaults to Monthly).
	// +kubebuilder:validation:Enum=Monthly;Total
	// +kubebuilder:default=Monthly
	// +optional
	Period BillingPeriod `json:"period,omitempty"`
	// limitGPUHours is the period budget in GPU-hours (must be greater than zero).
	// +required
	// +kubebuilder:validation:Minimum=1
	LimitGPUHours int64 `json:"limitGPUHours"`
	// warningThresholdPercent is the usage percentage that raises ConditionBudgetWarning (defaults to 80).
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	// +kubebuilder:default=80
	// +optional
	WarningThresholdPercent *int32 `json:"warningThresholdPercent,omitempty"`
	// exceededAction selects the queue action once 100% of the budget is consumed (defaults to Warn).
	// +kubebuilder:validation:Enum=Warn;SuspendHold;SuspendHoldAndDrain
	// +kubebuilder:default=Warn
	// +optional
	ExceededAction BudgetExceededAction `json:"exceededAction,omitempty"`
}

// WorkspaceBillingSpec declares chargeback metadata and optional GPU-hour budget guardrails.
type WorkspaceBillingSpec struct {
	// costCenter is the chargeback cost center label (e.g. "dept-nlp-2026").
	// +kubebuilder:validation:MaxLength=128
	// +optional
	CostCenter string `json:"costCenter,omitempty"`
	// owner is the human accountable for this workspace's spend (e.g. "alice@example.com").
	// +kubebuilder:validation:MaxLength=256
	// +optional
	Owner string `json:"owner,omitempty"`
	// budget optionally enforces a GPU-hour budget for this workspace.
	// +optional
	Budget *WorkspaceBudgetSpec `json:"budget,omitempty"`
}

// WorkspaceAppliedTemplateStatus records the WorkspaceTemplate merged into a Workspace.
type WorkspaceAppliedTemplateStatus struct {
	// name is the applied WorkspaceTemplate name.
	Name string `json:"name"`
	// generation is the WorkspaceTemplate generation that was merged.
	// +optional
	Generation int64 `json:"generation,omitempty"`
	// syncPolicy is the effective template sync policy (Once | Continuous).
	// +optional
	SyncPolicy string `json:"syncPolicy,omitempty"`
	// appliedAt is when the template defaults were last merged.
	// +optional
	AppliedAt *metav1.Time `json:"appliedAt,omitempty"`
}

// WorkspaceBillingStatus reports the current accounting period of a Workspace.
type WorkspaceBillingStatus struct {
	// consumedGPUHours is the GPU-hours consumed in the current period.
	// +optional
	ConsumedGPUHours *resource.Quantity `json:"consumedGPUHours,omitempty"`
	// periodStart is the start of the current accounting period.
	// +optional
	PeriodStart *metav1.Time `json:"periodStart,omitempty"`
	// budgetState is WithinBudget | Warning | Exceeded.
	// +optional
	BudgetState string `json:"budgetState,omitempty"`
}

// WorkspaceSpec defines the desired state of Workspace.
// +kubebuilder:validation:XValidation:rule="has(oldSelf.__namespace__) == has(self.__namespace__) && (!has(self.__namespace__) || oldSelf.__namespace__ == self.__namespace__)",message="spec.namespace is immutable"
// +kubebuilder:validation:XValidation:rule="(!has(oldSelf.registry) || !has(oldSelf.registry.project)) == (!has(self.registry) || !has(self.registry.project)) && (!has(self.registry) || !has(self.registry.project) || oldSelf.registry.project == self.registry.project)",message="spec.registry.project is immutable"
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
	// quota caps non-Kueue namespace resources (pods, storage, PVC count).
	// +optional
	Quota WorkspaceQuota `json:"quota,omitempty"`
	// compute groups Kueue queue configuration: guarantees and spot.
	// +optional
	Compute *WorkspaceComputeSpec `json:"compute,omitempty"`
	// network configures isolation, egress, and gateway access.
	// +optional
	Network WorkspaceNetworkSpec `json:"network,omitempty"`
	// access optionally declares Tier 2 tenant subjects (ServiceAccounts, OIDC Users,
	// and Groups) and delegated token issuance projected to a Workspace-owned NamespaceAccess.
	// +optional
	Access *NamespaceAccessSpec `json:"access,omitempty"`
	// registry configures Harbor project provisioning, storage quota, and ownership policy.
	// +optional
	Registry *WorkspaceRegistrySpec `json:"registry,omitempty"`
	// observability optionally configures NamespaceObservability defaults (grafanaRole, rotateID)
	// projected to the Workspace-owned NamespaceObservability/default singleton.
	// +optional
	Observability *NamespaceObservabilitySpec `json:"observability,omitempty"`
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
	// billing optionally declares chargeback metadata and GPU-hour budget guardrails.
	// +optional
	Billing *WorkspaceBillingSpec `json:"billing,omitempty"`
}

// QueueStatus reports one Kueue LocalQueue available inside the workspace namespace.
type QueueStatus struct {
	// name is the LocalQueue name inside the workspace namespace.
	Name string `json:"name"`
	// queueClass distinguishes "OnDemand" from "Spot".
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
	// allocatedGPUs tracks active non-Spot GPU allocations per hardware family key.
	// +optional
	AllocatedGPUs map[string]int32 `json:"allocatedGPUs,omitempty"`
	// registry reports non-sensitive Harbor project connection details and state.
	// +optional
	Registry *WorkspaceRegistryStatus `json:"registry,omitempty"`
	// observability reports the workspace's monitoring endpoints when the
	// platform config publishes them.
	// +optional
	Observability *WorkspaceObservabilityStatus `json:"observability,omitempty"`
	// appliedTemplate records the WorkspaceTemplate merged into this Workspace.
	// +optional
	AppliedTemplate *WorkspaceAppliedTemplateStatus `json:"appliedTemplate,omitempty"`
	// billing reports the current GPU-hour accounting period when spec.billing is set.
	// +optional
	Billing *WorkspaceBillingStatus `json:"billing,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Condition types of a Workspace.
const (
	ConditionReady         = "Ready"
	ConditionNamespace     = "NamespaceReady"
	ConditionQuota         = "QuotaReady"
	ConditionNetwork       = "NetworkIsolationReady"
	ConditionQueues        = "QueuesProjected"
	ConditionRegistry      = "RegistryReady"
	ConditionObservability = "ObservabilityReady"
	ConditionAccess        = "AccessReady"
	ConditionExpired       = "Expired"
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
