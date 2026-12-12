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
	// PrefixGateway is the protected metadata key prefix reserved for gateway integration.
	PrefixGateway = "gateway.scclabs.dev/"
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
	// LabelQueueClass distinguishes logical workspace queues ("Reserved" | "OnDemand" | "Spot").
	LabelQueueClass = "workspace.scclabs.dev/queue-class"
	// QueueClassReserved marks pre-paid guaranteed queue workloads.
	QueueClassReserved = "Reserved"
	// QueueClassOnDemand marks post-paid high-priority elastic queue workloads.
	QueueClassOnDemand = "OnDemand"
	// QueueClassSpot marks post-paid preemptible opportunistic queue workloads.
	QueueClassSpot = "Spot"
	// LabelDefaultQueue records the effective default LocalQueue ("reserved" | "ondemand" | "spot")
	// on a managed Namespace so admission webhooks can read it without CRD lookups.
	LabelDefaultQueue = "workspace.scclabs.dev/default-queue"
	// LabelDefaultInstanceType optionally records the effective fallback InstanceType
	// on a managed Namespace so admission webhooks can read it without CRD lookups.
	LabelDefaultInstanceType = "workspace.scclabs.dev/default-instance-type"
	// LabelDefaultMaxExecTimeReserved records the default max execution time in whole seconds
	// for reserved workloads on a managed Namespace for zero-CRD webhook injection.
	LabelDefaultMaxExecTimeReserved = "workspace.scclabs.dev/max-exec-time-reserved"
	// LabelDefaultMaxExecTimeOnDemand records the default max execution time in whole seconds
	// for ondemand workloads on a managed Namespace for zero-CRD webhook injection.
	LabelDefaultMaxExecTimeOnDemand = "workspace.scclabs.dev/max-exec-time-ondemand"
	// LabelDefaultMaxExecTimeSpot records the default max execution time in whole seconds
	// for spot workloads on a managed Namespace for zero-CRD webhook injection.
	LabelDefaultMaxExecTimeSpot = "workspace.scclabs.dev/max-exec-time-spot"
	// LabelDefaultJobTTL records the default spec.ttlSecondsAfterFinished in whole seconds
	// for batch/v1 Jobs admitted into a managed Namespace (zero-CRD webhook injection).
	LabelDefaultJobTTL = "workspace.scclabs.dev/default-job-ttl"
	// LabelKueueMaxExecTimeSeconds is Kueue's workload label setting spec.maximumExecutionTimeSeconds.
	LabelKueueMaxExecTimeSeconds = "kueue.x-k8s.io/max-exec-time-seconds"
	// LabelSharedResource marks a ConfigMap or Secret mirrored into Workspace namespaces
	// from platform sharedResources.
	LabelSharedResource = "workspace.scclabs.dev/shared-resource"
	// LabelShareable opts a source TLS or cross-namespace Secret into platform sharedResources mirroring ("true").
	LabelShareable = "workspace.scclabs.dev/shareable"
	// LabelCohortManaged marks intermediate department Kueue Cohorts managed by the operator.
	LabelCohortManaged = "workspace.scclabs.dev/cohort-managed"
	// LabelQueueNamespace records the target Namespace of a NamespaceQueue-managed ClusterQueue/LocalQueue.
	LabelQueueNamespace = "workspace.scclabs.dev/queue-namespace"
	// LabelTopologyZone is the standard Kubernetes availability zone label.
	LabelTopologyZone = "topology.kubernetes.io/zone"
	// LabelGPUProduct and LabelGPUMemory come from NVIDIA GPU feature discovery.
	LabelGPUProduct = "nvidia.com/gpu.product"
	LabelGPUMemory  = "nvidia.com/gpu.memory"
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
	// LabelAccessEnabled marks a standalone Namespace opted in for NamespaceAccess management ("true").
	LabelAccessEnabled = "workspace.scclabs.dev/access-enabled"
	// LabelSyncShared opts a Namespace into platform sharedResources and CSI config mask mirroring ("true").
	LabelSyncShared = "workspace.scclabs.dev/sync-shared"
	// LabelOwnerKind identifies the atomic Namespace* CRD kind owning a child resource.
	LabelOwnerKind = "workspace.scclabs.dev/owner-kind"
	// LabelAccessNamespace records the target Namespace of a NamespaceAccess-managed SA/RoleBinding.
	LabelAccessNamespace = "workspace.scclabs.dev/access-namespace"

	OwnerKindWorkspace        = "Workspace"
	OwnerKindNamespaceNetwork = "NamespaceNetwork"
	OwnerKindNamespaceQuota   = "NamespaceQuota"
	OwnerKindNamespaceQueue   = "NamespaceQueue"
	OwnerKindNamespaceAccess  = "NamespaceAccess"
)

// Kueue cohort and priority threshold constants.
const (
	// DefaultBorrowMaxPriorityThreshold isolates full-price elastic workloads
	// above -100 from cross-tenant borrowing preemption.
	DefaultBorrowMaxPriorityThreshold int32 = -100

	// LegacyLabelProvisioning is the deprecated node label removed in v0.22.0.
	LegacyLabelProvisioning = "workspace.scclabs.dev/provisioning"
)

// Platform Kubernetes PriorityClass names managed by NodeHardwareProbeReconciler.
const (
	PriorityInferHigh         = "kp-infer-high"
	PriorityDevBox            = "kp-devbox"
	PriorityTrain             = "kp-train"
	PriorityTidalBatch        = "kp-tidal-batch"
	PrioritySpotOpportunistic = "kp-spot-opportunistic"
)

// Taints, annotations, and finalizers managed by the operator.
const (
	// TaintDedicatedPool isolates workspace-dedicated ResourcePool nodes.
	TaintDedicatedPool = "workspace.scclabs.dev/dedicated"
	// TaintNodeWarming holds newly joined/returned nodes until readiness and hardware probes pass.
	TaintNodeWarming = "workspace.scclabs.dev/node-warming"
	// TaintTidalDraining is kept in tenant admission deny-lists for backward compatibility.
	TaintTidalDraining = "workspace.scclabs.dev/tidal-draining"
	// TaintHardwareUnhealthy excludes nodes flagged by a ResourcePool hardware health
	// check when autoTaintUnhealthy is enabled; never applied to external taints.
	TaintHardwareUnhealthy = "workspace.scclabs.dev/hardware-unhealthy"

	// AnnotationIdleSince records when the idle reaper first observed a low-utilization
	// GPU Pod (RFC3339 timestamp) so the idle window survives controller restarts.
	AnnotationIdleSince = "workspace.scclabs.dev/idle-since"
	// AnnotationIdleWarned records that the idle reaper already emitted a warning for the
	// current idle interval, so grace-period notices are emitted exactly once.
	AnnotationIdleWarned = "workspace.scclabs.dev/idle-warned"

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
	// AnnotationTrustedWorkload is stamped by WorkloadMutator onto PodTemplates submitted
	// by trusted platform controllers so kube-system ReplicaSet/StatefulSet/DaemonSet
	// controllers can instantiate them without tenant InstanceType/Kueue gating.
	AnnotationTrustedWorkload = "security.workspace.scclabs.dev/trusted-workload"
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
	// AnnotationFrozenRole records the original role when a RoleBinding is frozen by Workspace expiry.
	AnnotationFrozenRole = "workspace.scclabs.dev/frozen-role"
	// AnnotationAdopted marks an existing Namespace explicitly adopted by a Workspace.
	AnnotationAdopted = "workspace.scclabs.dev/adopted"
	// AnnotationPreExistingChild marks a standalone Namespace* CR that existed prior to Workspace adoption
	// so Workspace teardown detaches ownership instead of deleting the user's pre-existing CR.
	AnnotationPreExistingChild = "workspace.scclabs.dev/pre-existing"
	// AnnotationQueueManagedITPolicy marks a Namespace whose instance-type-policy label
	// was defaulted by standalone NamespaceQueue.
	AnnotationQueueManagedITPolicy = "workspace.scclabs.dev/queue-managed-it-policy"
	// AnnotationHasSharedResources records on a Workspace Namespace that shared platform
	// ConfigMaps or Secrets have been synced so stale copies are pruned when removed.
	AnnotationHasSharedResources = "workspace.scclabs.dev/has-shared-resources"

	// FinalizerWorkspace protects Workspace teardown until owned ClusterQueues and namespaces are deleted.
	FinalizerWorkspace = "workspace.scclabs.dev/workspace"
	// FinalizerResourcePool protects ResourcePool teardown until managed node taints/cordons are cleaned up.
	FinalizerResourcePool = "workspace.scclabs.dev/resourcepool"
	// FinalizerNamespaceNetwork protects NamespaceNetwork teardown until network policies and label are cleaned up.
	FinalizerNamespaceNetwork = "workspace.scclabs.dev/namespacenetwork"
	// FinalizerNamespaceQuota protects NamespaceQuota teardown until the managed ResourceQuota is deleted.
	FinalizerNamespaceQuota = "workspace.scclabs.dev/namespacequota"
	// FinalizerNamespaceQueue protects NamespaceQueue teardown until managed queues and labels are deleted.
	FinalizerNamespaceQueue = "workspace.scclabs.dev/namespacequeue"
	// FinalizerNamespaceAccess protects NamespaceAccess teardown until managed accounts and bindings are deleted.
	FinalizerNamespaceAccess = "workspace.scclabs.dev/namespaceaccess"
)

// Fixed names inside a workspace namespace or cluster.
const (
	RootCohort                       = "root-gpu-pool"
	DefaultClusterTopologyName       = "ws-topo-default"
	ReservedQueueName                = "reserved"
	OndemandQueueName                = "ondemand"
	SpotQueueName                    = "spot"
	NetworkPolicyName                = "workspace-isolation"
	CiliumNetworkPolicyName          = "workspace-cilium-isolation"
	ResourceQuotaName                = "workspace-quota"
	LimitRangeName                   = "namespace-limits"
	NamespaceNetworkPolicyName       = "namespace-network"
	NamespaceCiliumNetworkPolicyName = "namespace-network-egress"
	NamespaceRoCENetworkPolicyName   = "namespace-roce-isolation"
	NamespaceResourceQuotaName       = "namespace-quota"
	JuiceFSMaskConfigMapName         = "workspace-jfs-mask"
	BuildNamespaceSuffix             = "-build"
	AccountsNamespace                = "workspace-accounts"
	ManagersNamespace                = "workspace-managers"
	PlatformManagersRoleBindingName  = "workspace-platform-managers"
	ClusterRoleExternalRunner        = "workspace-external-runner"
	ClusterRoleWorkspaceAdmin        = "workspace-admin"
	ClusterRoleWorkspaceEdit         = "workspace-edit"
	ClusterRoleWorkspaceView         = "workspace-view"
	ClusterRolePlatformClient        = "workspace-platform-client"
	ClusterRoleCatalogViewer         = "workspace-catalog-viewer"
	RoleAccountsIssuer               = "workspace-accounts-issuer"
)

// Namespace is the target namespace of a Workspace.
func Namespace(prefix, workspace string) string { return prefix + workspace }

// BuildNamespace is the isolated build namespace paired with a workspace namespace.
func BuildNamespace(namespace string) string { return namespace + BuildNamespaceSuffix }

// QueueClusterQueue is the ClusterQueue backing a named LocalQueue inside namespace.
func QueueClusterQueue(namespace, queue string) string {
	return namespace + "-" + queue
}

// SanitizeName lowercases s into a DNS-1123 label fragment, collapsing runs of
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
		if strings.Contains(up, entry.match) {
			return entry.slug
		}
	}
	if s := SanitizeName(raw); s != "" {
		return s
	}
	return "generic"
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

// LegacyFlavorSuffixes lists the pre-0.22.0 provisioning suffixes pruned during upgrade.
var LegacyFlavorSuffixes = []string{"-ondemand", "-tidal", "-iaas-spot"}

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

// NamespaceAccountName returns the canonical Tier 2 ServiceAccount name for NamespaceAccess (wsn-<ns>-<subject>).
func NamespaceAccountName(namespace, subject string) string {
	n := SanitizeName(namespace)
	s := SanitizeName(subject)
	if n == "" || s == "" {
		return ""
	}
	return BoundedName("wsn-" + n + "-" + s)
}

// NamespaceIssuerRoleName returns the Role/RoleBinding name in accountsNamespace for delegateIssuance.
func NamespaceIssuerRoleName(namespace string) string {
	n := SanitizeName(namespace)
	if n == "" {
		return ""
	}
	return BoundedName("wsn-" + n + "-issuer")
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

// LegacyTenantServiceAccountName returns the legacy hack/issue-kubeconfig.sh SA name.
func LegacyTenantServiceAccountName(workspace string) string {
	return BoundedName("tenant-" + SanitizeName(workspace))
}

// LegacyTenantRoleBindingName returns the legacy hack/issue-kubeconfig.sh RoleBinding name.
func LegacyTenantRoleBindingName(workspace string) string {
	return BoundedName("tenant-" + SanitizeName(workspace) + "-runner")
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

// IsReservedNamespace reports whether ns is a system, platform, companion-build,
// identity, or extra platform-configured reserved namespace that a Workspace or
// Namespace* CR must never claim or label.
func IsReservedNamespace(ns, platformNS, accountsNS, managersNS string, extra ...string) bool {
	if ns == "" {
		return true
	}
	if ns == "default" || strings.HasPrefix(ns, "kube-") || strings.HasSuffix(ns, BuildNamespaceSuffix) {
		return true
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
	KeyAPIVersion = "apiVersion"
	KeyKind       = "kind"
	KeyMetadata   = "metadata"
	KeyName       = "name"
	KeyNamespace  = "namespace"
	KeyLabels     = "labels"
	KeySpec       = "spec"
	KeyStatus     = "status"
)

// WorkspaceTemplate, soft-deletion, storage, and billing metadata constants.
const (
	// LabelManagedDataset marks a read-only shared dataset PVC projected by NamespaceStorage.
	LabelManagedDataset = "workspace.scclabs.dev/managed-dataset"
	// LabelDatasetName records the platform shared dataset name on a projected PVC.
	LabelDatasetName = "workspace.scclabs.dev/dataset"
	// LabelStorageVolumeKind distinguishes NamespaceStorage-managed PVC kinds ("volume" | "sharedDataset").
	LabelStorageVolumeKind = "workspace.scclabs.dev/storage-volume-kind"
	// LabelDeletionProtected mirrors Workspace.spec.deletionProtection=true onto the managed Namespace
	// so deletion-guard admission policies can deny Namespace DELETE without a CRD lookup.
	LabelDeletionProtected = "workspace.scclabs.dev/deletion-protected"

	// AnnotationReclaimPolicy records the effective reclaim policy on NamespaceStorage-managed PVCs.
	AnnotationReclaimPolicy = "workspace.scclabs.dev/reclaim-policy"
	// AnnotationAccessFrozen marks a NamespaceAccess projected into the expired-access freeze state.
	AnnotationAccessFrozen = "workspace.scclabs.dev/access-frozen"
	// AnnotationTemplateName records the WorkspaceTemplate merged into a Workspace child CR.
	AnnotationTemplateName = "workspace.scclabs.dev/template-name"
	// AnnotationTemplateGeneration records the WorkspaceTemplate generation merged into a child CR.
	AnnotationTemplateGeneration = "workspace.scclabs.dev/template-generation"

	// OwnerKindNamespaceStorage is the NamespaceStorage CRD kind owning PVCs.
	OwnerKindNamespaceStorage = "NamespaceStorage"
	// FinalizerNamespaceStorage protects NamespaceStorage teardown until PVCs are deleted or detached.
	FinalizerNamespaceStorage = "workspace.scclabs.dev/namespacestorage"

	// ConditionStorage reports NamespaceStorage projection readiness on a Workspace.
	ConditionStorage = "StorageReady"
	// ConditionTemplateResolved reports WorkspaceTemplate resolution state on a Workspace.
	ConditionTemplateResolved = "TemplateResolved"
	// ConditionRetentionExpired reports that an expired Workspace exceeded its post-expiry grace period.
	ConditionRetentionExpired = "RetentionExpired"
	// ConditionBudgetWarning reports that a Workspace approached or exceeded its GPU-hour budget.
	ConditionBudgetWarning = "BudgetWarning"
)

// Storage volume kinds recorded on LabelStorageVolumeKind.
const (
	StorageVolumeKindVolume        = "volume"
	StorageVolumeKindSharedDataset = "sharedDataset"
)

// DatasetPVCName returns the default projected PVC name for a platform shared dataset.
func DatasetPVCName(name string) string { return BoundedName("dataset-" + SanitizeName(name)) }
