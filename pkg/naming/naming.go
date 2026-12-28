// Package naming holds object names, label keys, taints, annotations, and
// canonical naming helpers shared across the workspace operator and downstream platforms.
package naming

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// Labels set or read by the operator.
const (
	LabelManagedBy = "app.kubernetes.io/managed-by"
	// ManagedBy is the LabelManagedBy value of every object the operator creates.
	ManagedBy = "workspace"
	// LabelWorkspace is set on workspace namespaces and every object the operator
	// creates for a Workspace (value = Workspace name).
	LabelWorkspace = "workspace.scclabs.dev/name"
	// LabelShard records the deterministic shard ordinal ("0".."N-1") on managed
	// Workspaces and their child resources for server-side sharded informer filtering.
	LabelShard = "workspace.scclabs.dev/shard"
	// LabelInstanceType selects or records an InstanceType on a Pod.
	LabelInstanceType = "workspace.scclabs.dev/instance-type"
	// LabelInstanceTypePolicy records the Workspace's instanceTypePolicy ("Strict" | "Optional")
	// on its managed Namespace so admission policies can enforce it without extra lookups.
	LabelInstanceTypePolicy = "workspace.scclabs.dev/instance-type-policy"
	// LabelPool pins a physical Node or workload to a ResourcePool.
	LabelPool = "workspace.scclabs.dev/pool"
	// LabelAutoPool marks a physical Node grouped into an auto-managed homogeneous elastic ResourcePool.
	LabelAutoPool = "workspace.scclabs.dev/auto-pool"
	// LabelGPUModel is the canonical normalized GPU accelerator family on a Node or ResourceFlavor (or "cpu").
	LabelGPUModel = "workspace.scclabs.dev/gpu-model"
	// LabelCPUModel optionally records the normalized CPU model on a Node for heterogeneous CPU clusters.
	LabelCPUModel = "workspace.scclabs.dev/cpu-model"
	// GPUModelCPU marks CPU-only nodes and flavors on LabelGPUModel.
	GPUModelCPU = "cpu"
	// LabelNetworkRDMA marks RDMA fabric on Nodes/ResourceFlavors ("true" | "false")
	// and explicitly enables RDMA injection on Pods ("true" | "false").
	LabelNetworkRDMA = "workspace.scclabs.dev/rdma"
	// LabelRDMAMode optionally overrides the synthesized RDMA mode ("Multus" | "IB") per Node.
	LabelRDMAMode = "workspace.scclabs.dev/rdma-mode"
	// LabelWorkloadRole marks platform-managed auxiliary helper workloads ("helper")
	// created by trusted controllers so they bypass tenant Kueue queueing and
	// InstanceType gating without requiring any third-party integration toggle.
	LabelWorkloadRole  = "workspace.scclabs.dev/workload-role"
	WorkloadRoleHelper = "helper"
	// LabelQueueClass distinguishes logical workspace queues ("Reserved" | "OnDemand" | "Spot").
	LabelQueueClass = "workspace.scclabs.dev/queue-class"
	// QueueClassReserved marks pre-paid guaranteed queue workloads.
	QueueClassReserved = "Reserved"
	// QueueClassOnDemand marks post-paid high-priority elastic queue workloads.
	QueueClassOnDemand = "OnDemand"
	// QueueClassSpot marks post-paid preemptible opportunistic queue workloads.
	QueueClassSpot = "Spot"
	// LabelKueueMaxExecTimeSeconds is Kueue's workload label setting spec.maximumExecutionTimeSeconds.
	LabelKueueMaxExecTimeSeconds = "kueue.x-k8s.io/max-exec-time-seconds"
	// LabelSharedResource marks a ConfigMap or Secret mirrored into Workspace namespaces
	// from platform sharedResources.
	LabelSharedResource = "workspace.scclabs.dev/shared-resource"
	// LabelCSIConfigMask marks an immutable ConfigMap projected into tenant namespaces
	// to mask sensitive CSI driver configuration files.
	LabelCSIConfigMask = "workspace.scclabs.dev/csi-config-mask"
	// LabelShareable opts a source TLS or cross-namespace Secret into platform sharedResources mirroring ("true").
	LabelShareable = "workspace.scclabs.dev/shareable"
	// LabelCohortManaged marks intermediate department Kueue Cohorts managed by the operator.
	LabelCohortManaged = "workspace.scclabs.dev/cohort-managed"
	// LabelQueueNamespace records the target Namespace of a Workspace-managed ClusterQueue/LocalQueue.
	LabelQueueNamespace = "workspace.scclabs.dev/queue-namespace"
	// LabelGPUProduct comes from NVIDIA GPU feature discovery.
	LabelGPUProduct = "nvidia.com/gpu.product"
	// LabelIdentity marks dedicated identity namespaces ("accounts" | "managers").
	LabelIdentity = "workspace.scclabs.dev/identity"
	// IdentityAccounts is the LabelIdentity value on the tenant accounts namespace.
	IdentityAccounts = "accounts"
	// IdentityManagers is the LabelIdentity value on the platform managers namespace.
	IdentityManagers = "managers"
	// LabelIdentityTier classifies managed ServiceAccounts ("platform" | "tenant").
	LabelIdentityTier = "workspace.scclabs.dev/identity-tier"
	// IdentityTierPlatform marks Tier 1 global platform/workspace manager ServiceAccounts.
	IdentityTierPlatform = "platform"
	// IdentityTierTenant marks Tier 2 per-Workspace tenant ServiceAccounts.
	IdentityTierTenant = "tenant"
	// LabelAccessRole records the logical tenant access role ("runner" | "edit" | "admin" | "view").
	LabelAccessRole = "workspace.scclabs.dev/access-role"
	// LabelSubjectKind records the RBAC subject kind ("ServiceAccount" | "User" | "Group") on managed RoleBindings.
	LabelSubjectKind = "workspace.scclabs.dev/subject-kind"
	// AccessRoleRunner maps to ClusterRole/workspace-external-runner.
	AccessRoleRunner = "runner"
	// AccessRoleEdit maps to ClusterRole/workspace-edit.
	AccessRoleEdit = "edit"
	// AccessRoleAdmin maps to ClusterRole/workspace-admin.
	AccessRoleAdmin = "admin"
	// AccessRoleView maps to ClusterRole/workspace-view.
	AccessRoleView = "view"
	// LabelPlatformSecret marks a Secret as platform-owned ("true") so admission
	// webhooks forbid tenant Pods from mounting or reading it directly.
	LabelPlatformSecret = "workspace.scclabs.dev/platform-secret"
	// LabelNetworkIsolated marks a Namespace participating in east-west network isolation ("true").
	LabelNetworkIsolated = "workspace.scclabs.dev/network-isolated"
	// LabelEgressProxyProfile names the platform egress profile whose httpProxy
	// is injected into Pods of the Namespace (read by the Pod webhook).
	LabelEgressProxyProfile = "workspace.scclabs.dev/egress-proxy-profile"
	// LabelWebhookMutate enables admission MutatingWebhooks on a Namespace ("true").
	LabelWebhookMutate = "workspace.scclabs.dev/webhook-mutate"
	// LabelSecurityPolicy enables tenant security ValidatingAdmissionPolicies on a Namespace ("enforce").
	LabelSecurityPolicy = "workspace.scclabs.dev/security-policy"
	// SecurityPolicyEnforce is the LabelSecurityPolicy value enabling security VAPs.
	SecurityPolicyEnforce = "enforce"
	// LabelKueueManaged enables Kueue queue enforcement on a Namespace ("true").
	LabelKueueManaged = "workspace.scclabs.dev/kueue-managed"
	// LabelQueueManaged marks a Workspace Namespace with active spec.compute queues ("true")
	// so admission policies decouple Kueue queue enforcement from general workspace security.
	LabelQueueManaged = "workspace.scclabs.dev/queue-managed"
	// LabelAccessEnabled marks a standalone Namespace opted in for native Tier 2 access management ("true").
	LabelAccessEnabled = "workspace.scclabs.dev/access-enabled"
	// LabelGrantedByTier identifies which identity tier ("platform") created a tenant RoleBinding
	// so admission policies enforce symmetric Tier 1 update/delete boundaries without risking Tier 0 bindings.
	LabelGrantedByTier = "workspace.scclabs.dev/granted-by-tier"
	// LabelSyncShared opts a Namespace into platform sharedResources and CSI config mask mirroring ("true").
	LabelSyncShared = "workspace.scclabs.dev/sync-shared"
	// LabelOwnerKind identifies the owning CRD kind of a child resource.
	LabelOwnerKind = "workspace.scclabs.dev/owner-kind"
	// LabelAccessNamespace records the target Namespace of a managed Tier 2 SA/RoleBinding.
	LabelAccessNamespace = "workspace.scclabs.dev/access-namespace"
	// LabelPodMountableSA marks a workspace-managed in-namespace ServiceAccount
	// as safe and explicitly opted-in for workload controllers to mount via a
	// Pod-bound projected token ("true").
	LabelPodMountableSA = "workspace.scclabs.dev/pod-mountable-sa"
	// LabelAgentOwnerPod records the originating Pod name (from Bound ServiceAccount
	// Token extra claims) that created a workload or resource via ws-agent-runner,
	// enforcing per-Pod ownership boundaries on UPDATE and DELETE.
	LabelAgentOwnerPod = "workspace.scclabs.dev/agent-owner-pod"

	OwnerKindWorkspace = "Workspace"
)

// Kueue cohort and priority threshold constants.
const (
	// DefaultBorrowMaxPriorityThreshold isolates full-price elastic workloads
	// above -100 from cross-tenant borrowing preemption.
	DefaultBorrowMaxPriorityThreshold int32 = -100

	// LabelSharedQueue marks a ClusterQueue shared by multiple workspaces in a cohort.
	LabelSharedQueue = "workspace.scclabs.dev/shared-queue"
	// LabelKueuePriorityClass is the Kueue WorkloadPriorityClass label on workloads.
	LabelKueuePriorityClass = "kueue.x-k8s.io/priority-class"

	// QueueingStrategyBestEffortFIFO and QueueingStrategyStrictFIFO are Kueue ClusterQueue queueing strategies.
	QueueingStrategyBestEffortFIFO = "BestEffortFIFO"
	QueueingStrategyStrictFIFO     = "StrictFIFO"
)

// Platform Kubernetes PriorityClass names installed by the Helm chart.
const (
	PriorityServing     = "ws-serving"
	PriorityInteractive = "ws-interactive"
	PriorityBatch       = "ws-batch"
	PrioritySpot        = "ws-spot"
)

// Platform Kueue WorkloadPriorityClass names decoupling Kueue queueing/preemption
// priority from Kubernetes Pod scheduling PriorityClasses.
const (
	WorkloadPriorityReserved = "ws-reserved"
	WorkloadPriorityOnDemand = "ws-ondemand"
	WorkloadPrioritySpot     = "ws-spot"

	WorkloadPriorityReservedValue int32 = 10000
	WorkloadPriorityOnDemandValue int32 = 1000
	WorkloadPrioritySpotValue     int32 = -1000
)

// Taints, annotations, and finalizers managed by the operator.
const (
	// TaintDedicatedPool isolates workspace-dedicated ResourcePool nodes.
	TaintDedicatedPool = "workspace.scclabs.dev/dedicated"
	// TaintNodeWarming holds newly joined/returned nodes until readiness and hardware probes pass.
	TaintNodeWarming = "workspace.scclabs.dev/node-warming"
	// TaintHardwareUnhealthy excludes nodes flagged by a ResourcePool hardware health
	// check when autoTaintUnhealthy is enabled; never applied to external taints.
	TaintHardwareUnhealthy = "workspace.scclabs.dev/hardware-unhealthy"

	// AnnotationAutoManaged marks auto-synthesized ResourcePools and InstanceTypes.
	AnnotationAutoManaged = "workspace.scclabs.dev/auto-managed"
	// AnnotationManagedPoolTaints tracks taints applied per ResourcePool on a Node.
	AnnotationManagedPoolTaints = "workspace.scclabs.dev/managed-pool-taints"
	// AnnotationTrashRetention propagates Workspace.Spec.TrashRetention to namespaces and PVCs.
	AnnotationTrashRetention = "workspace.scclabs.dev/trash-retention"
	// AnnotationQueue records the logical Workspace queue name on a ClusterQueue.
	AnnotationQueue = "workspace.scclabs.dev/queue"
	// AnnotationCNIGranted is stamped by PodMutator on verified multi-node RDMA Pods
	// after authoritatively injecting Multus/Spiderpool annotations, and checked by tenant-policy.
	AnnotationCNIGranted = "security.workspace.scclabs.dev/cni-granted"
	// AnnotationMIGGranted is stamped by PodMutator on Pods whose nvidia.com/mig-* resource
	// was authoritatively injected from an admin-curated MIG InstanceType.
	AnnotationMIGGranted = "security.workspace.scclabs.dev/mig-granted"
	// AnnotationKueueAdmitted is stamped by PodMutator on controller-owned child Pods
	// after verifying that a matching Kueue Workload is Admitted in the namespace and
	// that any workspace.scclabs.dev/* pool tolerations match its assigned ResourceFlavors.
	AnnotationKueueAdmitted = "security.workspace.scclabs.dev/kueue-admitted"
	// AnnotationTrustedWorkload is stamped by WorkloadMutator onto PodTemplates submitted
	// by trusted platform controllers so kube-system ReplicaSet/StatefulSet/DaemonSet
	// controllers can instantiate them without tenant InstanceType/Kueue gating.
	AnnotationTrustedWorkload = "security.workspace.scclabs.dev/trusted-workload"
	// LabelAgentKubeAPIAccess is stamped by PodMutator onto trusted-controller Pods
	// mounting a workspace-managed agent ServiceAccount so per-Pod network policy
	// opens kube-apiserver egress exclusively to those Pods.
	LabelAgentKubeAPIAccess = "security.workspace.scclabs.dev/agent-kubeapi"
	// Identity lifecycle and audit metadata annotations on managed ServiceAccounts.
	AnnotationSubject              = "workspace.scclabs.dev/subject"
	AnnotationDescription          = "workspace.scclabs.dev/description"
	AnnotationSuspended            = "workspace.scclabs.dev/suspended"
	AnnotationRevocationGeneration = "workspace.scclabs.dev/revocation-generation"
	AnnotationLastIssuedAt         = "workspace.scclabs.dev/last-issued-at"
	AnnotationLastIssuedBy         = "workspace.scclabs.dev/last-issued-by"
	AnnotationLastExpiresAt        = "workspace.scclabs.dev/last-expires-at"
	// AnnotationExpiresAt records an optional RFC3339 expiration timestamp on a managed RoleBinding.
	AnnotationExpiresAt = "workspace.scclabs.dev/expires-at"
	// AnnotationFrozenRoleRef stores the original RoleRef/subjects snapshot JSON when a
	// managed RoleBinding is frozen by Workspace expiry so extending expiresAt restores access losslessly.
	AnnotationFrozenRoleRef = "workspace.scclabs.dev/frozen-role-ref"
	// AnnotationTemplateApplied records "<templateName>@<generation>" once a WorkspaceTemplate
	// has been materialized into Workspace.spec.
	AnnotationTemplateApplied = "workspace.scclabs.dev/template-applied"
	// AnnotationAdopted marks an existing Namespace explicitly adopted by a Workspace.
	AnnotationAdopted = "workspace.scclabs.dev/adopted"
	// AnnotationHasSharedResources records on a Workspace Namespace that shared platform
	// ConfigMaps or Secrets have been synced so stale copies are pruned when removed.
	AnnotationHasSharedResources = "workspace.scclabs.dev/has-shared-resources"
	// AnnotationRotateRegistryAt on a Workspace triggers an immediate dual-slot rotation
	// of the managed Harbor pull robot credential whenever its value changes.
	AnnotationRotateRegistryAt = "workspace.scclabs.dev/rotate-registry-at"

	// Harbor robot dual-slot rotation metadata annotations on the managed pull Secret.
	AnnotationRobotSlot         = "workspace.scclabs.dev/robot-slot"
	AnnotationRobotName         = "workspace.scclabs.dev/robot-name"
	AnnotationRobotID           = "workspace.scclabs.dev/robot-id"
	AnnotationRobotExpiresAt    = "workspace.scclabs.dev/robot-expires-at"
	AnnotationRobotPrevID       = "workspace.scclabs.dev/robot-prev-id"
	AnnotationRobotPrevRetireAt = "workspace.scclabs.dev/robot-prev-retire-at"

	// Legacy imgbuild robot annotations read during zero-downtime pull Secret takeover.
	LegacyManagedByImgbuild           = "imgbuild"
	LegacyAnnotationRobotSlot         = "imgbuild.scclabs.dev/robot-slot"
	LegacyAnnotationRobotName         = "imgbuild.scclabs.dev/robot-name"
	LegacyAnnotationRobotID           = "imgbuild.scclabs.dev/robot-id"
	LegacyAnnotationRobotExpiresAt    = "imgbuild.scclabs.dev/robot-expires-at"
	LegacyAnnotationRobotPrevID       = "imgbuild.scclabs.dev/robot-prev-id"
	LegacyAnnotationRobotPrevRetireAt = "imgbuild.scclabs.dev/robot-prev-retire-at"

	// FinalizerWorkspace protects Workspace teardown until owned ClusterQueues and namespaces are deleted.
	FinalizerWorkspace = "workspace.scclabs.dev/workspace"
	// FinalizerWorkspaceRegistry protects async Harbor registry teardown (robots, pull secret, optional project deletion).
	FinalizerWorkspaceRegistry = "workspace.scclabs.dev/registry"
	// FinalizerResourcePool protects ResourcePool teardown until managed node taints/cordons are cleaned up.
	FinalizerResourcePool = "workspace.scclabs.dev/resourcepool"
)

// Fixed names inside a workspace namespace or cluster.
const (
	RootCohort                       = "root-gpu-pool"
	DefaultClusterTopologyName       = "ws-topo-default"
	DefaultCPUTopologyName           = "ws-topo-cpu"
	ReservedQueueName                = "reserved"
	OndemandQueueName                = "ondemand"
	SpotQueueName                    = "spot"
	LimitRangeName                   = "namespace-limits"
	NamespaceNetworkPolicyName       = "namespace-network"
	NamespaceCiliumNetworkPolicyName = "namespace-network-egress"
	NamespaceAgentKubeAPICNPName     = "namespace-agent-kubeapi"
	NamespaceAgentKubeAPINPName      = "namespace-agent-kubeapi"
	NamespaceRoCENetworkPolicyName   = "namespace-roce-isolation"
	NamespaceResourceQuotaName       = "namespace-quota"
	HardwareCatalogConfigMapName     = "workspace-hardware-catalog"
	AccountsNamespace                = "workspace-accounts"
	ManagersNamespace                = "workspace-managers"
	PlatformManagersRoleBindingName  = "workspace-platform-managers"
	ServiceAccountAgentView          = "ws-agent-view"
	ServiceAccountAgentRunner        = "ws-agent-runner"
	RoleBindingAgentView             = "ws-agent-view"
	RoleBindingAgentRunner           = "ws-agent-runner"
	ClusterRoleAgentRunner           = "workspace-agent-runner"
	ClusterRoleExternalRunner        = "workspace-external-runner"
	ClusterRoleWorkspaceAdmin        = "workspace-admin"
	ClusterRoleWorkspaceEdit         = "workspace-edit"
	ClusterRoleWorkspaceView         = "workspace-view"
	ClusterRolePlatformClient        = "workspace-platform-client"
	RoleAccountsIssuer               = "workspace-accounts-issuer"
	DefaultRegistryPullSecretName    = "workspace-registry-pull"
	LegacyImgbuildPullSecretName     = "imgbuild-registry-pull"
)

// Namespace is the target namespace of a Workspace.
func Namespace(prefix, workspace string) string { return prefix + workspace }

// QueueClusterQueue is the ClusterQueue backing a named LocalQueue inside namespace.
func QueueClusterQueue(namespace, queue string) string {
	return namespace + "-" + queue
}

// SharedClusterQueue is the cohort-shared ClusterQueue backing standard elastic
// LocalQueues (ondemand/spot) when a Workspace has no per-tenant queue overrides.
func SharedClusterQueue(cohort, queue string) string {
	c := SanitizeName(cohort)
	if c == "" {
		c = RootCohort
	}
	q := SanitizeName(queue)
	return BoundedName("shared-" + c + "-" + q)
}

var gpuSlugTable = []struct{ match, slug string }{
	{"B300", "b300"},
	{"B200", "b200"},
	{"H200", "h200"},
	{"H100", "h100"},
	{"H800", "h800"},
	{"H20", "h20"},
	{"A100", "a100"},
	{"A800", "a800"},
	{"L40S", "l40s"},
	{"L40", "l40"},
	{"L20", "l20"},
	{"L4", "l4"},
	{"A40", "a40"},
	{"V100", "v100"},
	{"A10", "a10"},
	{"T4", "t4"},
	{"5090", "5090"},
	{"5080", "5080"},
	{"4090", "4090"},
	{"3090", "3090"},
	{"910B", "910b"},
	{"MI300X", "mi300x"},
}

func isCanonicalSanitized(s string) bool {
	if s == "" || s[0] == '-' || s[len(s)-1] == '-' {
		return false
	}
	prevDash := false
	for i := range len(s) {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			prevDash = false
			continue
		}
		if c == '-' && !prevDash {
			prevDash = true
			continue
		}
		return false
	}
	return true
}

// SanitizeName lowercases s into a DNS-1123 label fragment, collapsing runs of
// disallowed characters to a single dash.
func SanitizeName(s string) string {
	if isCanonicalSanitized(s) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	lastDash := false
	for _, r := range strings.ToLower(s) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
			lastDash = false
		default:
			if !lastDash {
				b.WriteByte('-')
				lastDash = true
			}
		}
	}
	return strings.Trim(b.String(), "-")
}

func isASCIIAlphaNum(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
}

func isASCIIDigit(b byte) bool {
	return b >= '0' && b <= '9'
}

// containsGPUSlugToken checks whether token appears in uppercased model string up
// on valid token boundaries so workstation models (e.g. RTX-A4000, RTX-A1000,
// L4000, T400) never match shorter datacenter prefixes (A40, A100, L40, T4),
// while vendor-prefixed numeric models (e.g. Ascend910B, RTX5090) still match.
func containsGPUSlugToken(up, token string) bool {
	if token == "" {
		return false
	}
	startsWithDigit := isASCIIDigit(token[0])
	offset := 0
	for offset <= len(up)-len(token) {
		rel := strings.Index(up[offset:], token)
		if rel < 0 {
			return false
		}
		idx := offset + rel
		beforeOK := true
		if idx > 0 {
			prev := up[idx-1]
			if startsWithDigit {
				beforeOK = !isASCIIDigit(prev)
			} else {
				beforeOK = !isASCIIAlphaNum(prev)
			}
		}
		afterIdx := idx + len(token)
		afterOK := afterIdx == len(up) || !isASCIIAlphaNum(up[afterIdx])
		if beforeOK && afterOK {
			return true
		}
		offset = idx + 1
	}
	return false
}

// GPUSlug normalizes a GPU model string into a canonical DNS-safe lowercase slug.
func GPUSlug(raw string) string {
	trimmed := strings.TrimSpace(raw)
	for _, entry := range gpuSlugTable {
		if trimmed == entry.slug {
			return entry.slug
		}
	}
	up := strings.ToUpper(trimmed)
	for _, entry := range gpuSlugTable {
		if containsGPUSlugToken(up, entry.match) {
			return entry.slug
		}
	}
	if s := SanitizeName(raw); s != "" {
		return s
	}
	return "generic"
}

// GPUSlugPrefix matches a known canonical GPU slug at the start of a sanitized
// flavor name (exact match or followed by "-"), preferring the longest matching
// slug so "l40s-pool" resolves to "l40s" rather than "l40"/"l4" and "5090-team-h800"
// resolves to "5090" rather than "h800".
func GPUSlugPrefix(sanitized string) (string, bool) {
	best := ""
	for _, entry := range gpuSlugTable {
		slug := entry.slug
		if sanitized == slug || strings.HasPrefix(sanitized, slug+"-") {
			if len(slug) > len(best) {
				best = slug
			}
		}
	}
	if best != "" {
		return best, true
	}
	return "", false
}

// GPUSlugFromResourceName derives a canonical GPU slug from a Kubernetes extended
// resource name (e.g. "amd.com/gpu" -> "amd", "huawei.com/Ascend910" -> "ascend910",
// "huawei.com/Ascend910B" -> "910b").
func GPUSlugFromResourceName(resName string) string {
	vendor, device, ok := strings.Cut(resName, "/")
	if !ok {
		return GPUSlug(resName)
	}
	if device != "" && !strings.EqualFold(device, "gpu") {
		return GPUSlug(device)
	}
	if prefix, _, hasDot := strings.Cut(vendor, "."); hasDot && prefix != "" {
		if s := SanitizeName(prefix); s != "" {
			return s
		}
	}
	return GPUSlug(vendor)
}

// HardwareFamilyKey returns the normalized hardware family key, e.g. "h800-rdma", "5090", or "cpu".
// Raw node GPU product strings (such as "NVIDIA-H800-80GB-HBM3") are normalized via GPUSlug
// so pool, flavor, and guarantee keys always match 1:1.
func HardwareFamilyKey(gpuModel string, hasRDMA bool) string {
	trimmed := strings.TrimSpace(gpuModel)
	if trimmed == "" || strings.EqualFold(trimmed, GPUModelCPU) {
		return GPUModelCPU
	}
	slug := GPUSlug(trimmed)
	if slug == "" || slug == GPUModelCPU {
		return GPUModelCPU
	}
	if hasRDMA && !strings.HasSuffix(slug, "-rdma") {
		return slug + "-rdma"
	}
	return slug
}

// FlavorName returns the canonical ResourceFlavor name for (gpuSlug, rdma),
// matching HardwareFamilyKey 1:1 (e.g. "h800-rdma", "5090", "cpu").
func FlavorName(gpuSlug string, rdma bool) string {
	return HardwareFamilyKey(gpuSlug, rdma)
}

// PoolTopologyName returns the canonical Kueue Topology name projected for a ResourcePool.
func PoolTopologyName(poolName string) string {
	p := SanitizeName(poolName)
	if p == "" {
		return DefaultClusterTopologyName
	}
	return BoundedName("ws-topo-" + p)
}

// DepartmentCohortName returns the sanitized, DNS-1123-bounded intermediate Kueue Cohort name.
// Returns empty when name is blank or matches RootCohort so callers fall back to RootCohort.
func DepartmentCohortName(name string) string {
	s := SanitizeName(name)
	if s == "" || s == RootCohort {
		return ""
	}
	return BoundedName(s)
}

const maxDNSLabelLen = 63

// BoundedName ensures raw fits within maxDNSLabelLen (63 chars) while preserving
// determinism via an 8-hex-char SHA-256 suffix when truncated.
func BoundedName(raw string) string {
	if len(raw) <= maxDNSLabelLen {
		return raw
	}
	sum := sha256.Sum256([]byte(raw))
	suffix := hex.EncodeToString(sum[:4])
	prefix := strings.TrimRight(raw[:maxDNSLabelLen-1-len(suffix)], "-")
	if prefix == "" {
		return suffix
	}
	return prefix + "-" + suffix
}

// PlatformServiceAccountName returns the canonical Tier 1 ServiceAccount name for subject.
func PlatformServiceAccountName(subject string) string {
	s := SanitizeName(subject)
	if s == "" {
		return ""
	}
	return BoundedName("wsm-" + s)
}

// TenantServiceAccountName returns the canonical Tier 2 ServiceAccount name for (workspace, subject).
func TenantServiceAccountName(workspace, subject string) string {
	w := SanitizeName(workspace)
	s := SanitizeName(subject)
	if w == "" || s == "" {
		return ""
	}
	return BoundedName("wsa-" + w + "-" + s)
}

// NamespaceAccountName returns the canonical Tier 2 ServiceAccount name for a
// standalone access-enabled Namespace (wsn-<ns>-<subject>).
func NamespaceAccountName(namespace, subject string) string {
	n := SanitizeName(namespace)
	s := SanitizeName(subject)
	if n == "" || s == "" {
		return ""
	}
	return BoundedName("wsn-" + n + "-" + s)
}

// PlatformClusterRoleBindingName returns the ClusterRoleBinding name for a Tier 1 SA.
func PlatformClusterRoleBindingName(saName string) string {
	return BoundedName(saName + "-platform")
}

// PlatformIssuerRoleBindingName returns the RoleBinding name in accountsNamespace for a Tier 1 SA.
func PlatformIssuerRoleBindingName(saName string) string {
	return BoundedName(saName + "-issuer")
}

// TenantRoleBindingName returns the RoleBinding name in a Workspace namespace for a Tier 2 SA.
func TenantRoleBindingName(saName string) string {
	return BoundedName(saName + "-binding")
}

// ExternalSubjectRoleBindingName returns a deterministic DNS-1123 RoleBinding name
// for an OIDC User or Group subject inside a tenant namespace.
func ExternalSubjectRoleBindingName(kind, subject string) string {
	k := strings.ToLower(strings.TrimSpace(kind))
	if k != "user" && k != "group" {
		k = "subject"
	}
	sum := sha256.Sum256([]byte(k + ":" + subject))
	hash := hex.EncodeToString(sum[:4])
	san := SanitizeName(subject)
	if san == "" {
		return BoundedName("ws-rb-" + k + "-" + hash)
	}
	if len(san) > 36 {
		san = strings.TrimRight(san[:36], "-")
	}
	return BoundedName("ws-rb-" + k + "-" + san + "-" + hash)
}

// AccessRoleClusterRole maps a logical tenant access role to its fixed ClusterRole name.
func AccessRoleClusterRole(role string) (string, bool) {
	switch role {
	case AccessRoleRunner:
		return ClusterRoleExternalRunner, true
	case AccessRoleEdit:
		return ClusterRoleWorkspaceEdit, true
	case AccessRoleAdmin:
		return ClusterRoleWorkspaceAdmin, true
	case AccessRoleView:
		return ClusterRoleWorkspaceView, true
	default:
		return "", false
	}
}

// IsReservedNamespace reports whether ns is a system, platform, identity, or
// extra platform-configured reserved namespace that a Workspace must never claim or label.
func IsReservedNamespace(ns, platformNS, accountsNS, managersNS string, extra ...string) bool {
	return IsReservedNamespaceWithSuffixes(ns, platformNS, accountsNS, managersNS, nil, extra)
}

// IsReservedNamespaceWithSuffixes extends IsReservedNamespace with optional
// platform-configured reserved namespace suffixes (e.g. "-build" for external build operators).
func IsReservedNamespaceWithSuffixes(ns, platformNS, accountsNS, managersNS string, suffixes, extra []string) bool {
	if ns == "" {
		return true
	}
	if ns == "default" || strings.HasPrefix(ns, "kube-") {
		return true
	}
	for _, suf := range suffixes {
		if s := strings.TrimSpace(suf); s != "" && strings.HasSuffix(ns, s) {
			return true
		}
	}
	for _, reserved := range []string{
		platformNS,
		accountsNS,
		managersNS,
		AccountsNamespace,
		ManagersNamespace,
		"kueue-system",
		"cert-manager",
		"cilium-secrets",
	} {
		if reserved != "" && ns == reserved {
			return true
		}
	}
	for _, raw := range extra {
		if reserved := strings.TrimSpace(raw); reserved != "" && ns == reserved {
			return true
		}
	}
	return false
}

// Keys of unstructured object maps.
const (
	KeyMetadata  = "metadata"
	KeyName      = "name"
	KeyNamespace = "namespace"
	KeyLabels    = "labels"
	KeySpec      = "spec"
	KeyStatus    = "status"
)

// WorkspaceTemplate and lifecycle metadata constants.
const (
	// AnnotationAccessFrozen marks a Workspace Namespace or Tier 2 ServiceAccount/RoleBinding
	// projected into the expired-access freeze state.
	AnnotationAccessFrozen = "workspace.scclabs.dev/access-frozen"

	// ConditionTemplateResolved reports WorkspaceTemplate resolution state on a Workspace.
	ConditionTemplateResolved = "TemplateResolved"
	// ConditionRetentionExpired reports that an expired Workspace exceeded its post-expiry grace period.
	ConditionRetentionExpired = "RetentionExpired"
)

// IsManagedAgentSAName reports whether name is one of the operator-managed
// in-namespace agent ServiceAccounts (ws-agent-view or ws-agent-runner).
func IsManagedAgentSAName(name string) bool {
	return name == ServiceAccountAgentView || name == ServiceAccountAgentRunner
}

// IsManagedAgentRoleBindingName reports whether name is one of the operator-managed
// in-namespace agent RoleBindings (ws-agent-view or ws-agent-runner).
func IsManagedAgentRoleBindingName(name string) bool {
	return name == RoleBindingAgentView || name == RoleBindingAgentRunner
}

// AgentSAFromUsername extracts (namespace, saName, true) when username represents
// one of the managed in-namespace agent ServiceAccounts (ws-agent-view or ws-agent-runner).
func AgentSAFromUsername(username string) (namespace, saName string, ok bool) {
	const prefix = "system:serviceaccount:"
	if !strings.HasPrefix(username, prefix) {
		return "", "", false
	}
	rest := username[len(prefix):]
	ns, sa, found := strings.Cut(rest, ":")
	if !found || ns == "" || !IsManagedAgentSAName(sa) {
		return "", "", false
	}
	return ns, sa, true
}
