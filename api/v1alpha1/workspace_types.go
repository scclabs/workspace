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
}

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
	// borrowLimitByFamily caps simultaneous Spot GPUs per hardware family key (e.g. "h800-rdma": 32).
	// +optional
	BorrowLimitByFamily map[string]int32 `json:"borrowLimitByFamily,omitempty"`
}

// WorkspaceSubQueue declares an optional extra LocalQueue/ClusterQueue lane
// inside a Workspace beyond the built-in "ondemand" and "spot" queues.
type WorkspaceSubQueue struct {
	// name is the Kueue LocalQueue name inside the workspace namespace (must not be "ondemand" or "spot").
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	// +kubebuilder:validation:MaxLength=40
	Name string `json:"name"`
	// queueClass selects "OnDemand" (default) or "Spot".
	// +kubebuilder:validation:Enum=OnDemand;Spot
	// +kubebuilder:default=OnDemand
	// +optional
	QueueClass string `json:"queueClass,omitempty"`
	// borrowLimitByFamily caps borrowed GPUs per hardware family key (e.g. "h800-rdma": 4).
	// +optional
	BorrowLimitByFamily map[string]int32 `json:"borrowLimitByFamily,omitempty"`
}

// WorkspaceComputeSpec groups all Kueue compute-queue configuration of a Workspace:
// guaranteed per-family quotas, the opportunistic Spot tier, and custom sub-queues.
// +kubebuilder:validation:XValidation:rule="!has(self.subQueues) || self.subQueues.all(q, q.name != 'ondemand' && q.name != 'spot')",message="spec.compute.subQueues must not use the reserved queue names ondemand or spot"
// +kubebuilder:validation:XValidation:rule="!has(self.defaultQueue) || size(self.defaultQueue) == 0 || self.defaultQueue == 'ondemand' || (self.defaultQueue == 'spot' && (!has(self.spot) || !has(self.spot.enabled) || self.spot.enabled)) || (has(self.subQueues) && self.subQueues.exists(q, q.name == self.defaultQueue))",message="spec.compute.defaultQueue must be ondemand, an enabled spot queue, or one of spec.compute.subQueues"
type WorkspaceComputeSpec struct {
	// defaultQueue selects the LocalQueue automatically injected onto workloads
	// that omit kueue.x-k8s.io/queue-name. Defaults to "ondemand".
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	// +kubebuilder:validation:MaxLength=40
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
	// guarantees declares per-accelerator logical guaranteed GPUs, borrowing limits,
	// and lending limits in the shared compute cohort. Entries are keyed by
	// (gpuModel, rdma); keep them unique.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	Guarantees []WorkspaceComputeQuota `json:"guarantees,omitempty"`
	// spot configures opportunistic Spot queue caps and overflow tiers (ondemand/tidal/iaas-spot).
	// +optional
	Spot *WorkspaceSpotQuota `json:"spot,omitempty"`
	// subQueues declares optional extra LocalQueue/ClusterQueue lanes inside the workspace.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=32
	SubQueues []WorkspaceSubQueue `json:"subQueues,omitempty"`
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
// +kubebuilder:validation:XValidation:rule="self.egressMode != 'DenyAll' || (!has(self.egressAllowCIDRs) || size(self.egressAllowCIDRs) == 0) && (!has(self.egressAllowDomains) || size(self.egressAllowDomains) == 0)",message="egressAllowCIDRs and egressAllowDomains must be empty when egressMode is DenyAll"
type WorkspaceNetworkSpec struct {
	// isolateCrossWorkspace blocks east-west traffic between distinct Workspaces (defaults to true when nil).
	// +optional
	IsolateCrossWorkspace *bool `json:"isolateCrossWorkspace,omitempty"`
	// egressMode controls outbound traffic: AllowAll (default), Allowlist, or DenyAll.
	// +kubebuilder:default=AllowAll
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

// WorkspaceSpec defines the desired state of Workspace.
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
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec.namespace is immutable"
	// +kubebuilder:validation:XValidation:rule="!self.endsWith('-build')",message="spec.namespace must not end with reserved '-build' suffix"
	Namespace string `json:"namespace,omitempty"`
	// adoptExistingNamespace explicitly permits adopting a pre-existing Namespace
	// that does not carry workspace.scclabs.dev/name. Adopted namespaces preserve
	// their existing default ServiceAccount and PodSecurity labels, and are always
	// retained when the Workspace is deleted (regardless of deletionPolicy).
	// Immutable once set.
	// +optional
	AdoptExistingNamespace bool `json:"adoptExistingNamespace,omitempty"`
	// suspend freezes workloads in the workspace (pods=0 in ResourceQuota and Hold
	// stopPolicy on Kueue ClusterQueues) without deleting persistent storage.
	// +optional
	Suspend bool `json:"suspend,omitempty"`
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
	// compute groups Kueue queue configuration: guarantees, spot, and subQueues.
	// +optional
	Compute *WorkspaceComputeSpec `json:"compute,omitempty"`
	// network configures isolation, egress, and gateway access.
	// +optional
	Network WorkspaceNetworkSpec `json:"network,omitempty"`
	// registry configures Harbor project provisioning, storage quota, and ownership policy.
	// +optional
	Registry *WorkspaceRegistrySpec `json:"registry,omitempty"`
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
