// Package naming holds object names, label keys, taints, annotations, and
// canonical naming helpers shared across the workspace operator and downstream platforms.
package naming

import "strings"

// Labels set or read by the operator.
const (
	LabelManagedBy = "app.kubernetes.io/managed-by"
	// ManagedBy is the LabelManagedBy value of every object the operator creates.
	ManagedBy = "workspace"
	// LabelWorkspace is set on workspace namespaces and every object the operator
	// creates for a Workspace (value = Workspace name).
	LabelWorkspace = "workspace.scclabs.dev/name"
	// LabelInstanceType selects or records an InstanceType on a Pod.
	LabelInstanceType = "workspace.scclabs.dev/instance-type"
	// LabelInstanceTypePolicy records the Workspace's instanceTypePolicy ("Strict" | "Optional")
	// on its managed Namespace so admission policies can enforce it without extra lookups.
	LabelInstanceTypePolicy = "workspace.scclabs.dev/instance-type-policy"
	// LabelPool pins a physical Node or workload to a ResourcePool.
	LabelPool = "workspace.scclabs.dev/pool"
	// LabelAutoPool marks a physical Node grouped into an auto-managed homogeneous elastic ResourcePool.
	LabelAutoPool = "workspace.scclabs.dev/auto-pool"
	// LabelNodeLifecycle classifies physical node availability (e.g. "tidal").
	LabelNodeLifecycle = "workspace.scclabs.dev/node-lifecycle"
	// NodeLifecycleTidal marks nodes managed by a day-night tidal ResourcePool.
	NodeLifecycleTidal = "tidal"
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
	// LabelCapacityProvisioning records the mutually exclusive physical provisioning tier on Nodes and ResourceFlavors.
	LabelCapacityProvisioning = "workspace.scclabs.dev/provisioning"
	// LabelQueueClass distinguishes logical workspace queues ("OnDemand" | "Spot").
	LabelQueueClass = "workspace.scclabs.dev/queue-class"
	// LabelTopologyZone is the standard Kubernetes availability zone label.
	LabelTopologyZone = "topology.kubernetes.io/zone"
	// Node labels from NVIDIA GPU feature discovery.
	LabelGPUProduct = "nvidia.com/gpu.product"
	LabelGPUMemory  = "nvidia.com/gpu.memory"
)

// Provisioning tiers and Kueue cohort constants.
const (
	ProvisioningOnDemand     = "ondemand"
	ProvisioningTidal        = "tidal"
	ProvisioningIaaSSpot     = "iaas-spot"
	ProvisioningSharedDevBox = "shared-devbox"

	// DefaultBorrowMaxPriorityThreshold isolates full-price elastic workloads
	// above -100 from cross-tenant borrowing preemption.
	DefaultBorrowMaxPriorityThreshold int32 = -100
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
	// TaintTidalPool isolates tidal ResourcePool nodes from non-tidal workloads.
	TaintTidalPool = "workspace.scclabs.dev/tidal"
	// TaintTidalDraining marks tidal nodes entering PreDrain/Draining to block new scheduling.
	TaintTidalDraining = "workspace.scclabs.dev/tidal-draining"
	// TaintIaaSSpotPool isolates cloud provider spot VM nodes.
	TaintIaaSSpotPool = "workspace.scclabs.dev/iaas-spot"
	// TaintSharedDevBox isolates shared interactive sandbox nodes.
	TaintSharedDevBox = "workspace.scclabs.dev/shared-devbox"
	// TaintNodeWarming holds newly returned tidal nodes until readiness and hardware probes pass.
	TaintNodeWarming = "workspace.scclabs.dev/node-warming"

	// AnnotationAutoManaged marks auto-synthesized ResourcePools and InstanceTypes.
	AnnotationAutoManaged = "workspace.scclabs.dev/auto-managed"
	// AnnotationManagedPoolTaints tracks taints applied per ResourcePool on a Node.
	AnnotationManagedPoolTaints = "workspace.scclabs.dev/managed-pool-taints"
	// AnnotationTidalCordoned records which Tidal ResourcePool cordoned a Node.
	AnnotationTidalCordoned = "workspace.scclabs.dev/tidal-cordoned"
	// AnnotationTrashRetention propagates Workspace.Spec.TrashRetention to namespaces and PVCs.
	AnnotationTrashRetention = "workspace.scclabs.dev/trash-retention"
	// AnnotationQueue records the logical Workspace queue name on a ClusterQueue.
	AnnotationQueue = "workspace.scclabs.dev/queue"
	// AnnotationCNIGranted is stamped by PodMutator on verified multi-node RDMA Pods
	// after authoritatively injecting Multus/Spiderpool annotations, and checked by tenant-policy.
	AnnotationCNIGranted = "security.workspace.scclabs.dev/cni-granted"
	// AnnotationTrustedWorkload is stamped by WorkloadMutator onto PodTemplates submitted
	// by trusted platform controllers so kube-system ReplicaSet/StatefulSet/DaemonSet
	// controllers can instantiate them without tenant InstanceType/Kueue gating.
	AnnotationTrustedWorkload = "security.workspace.scclabs.dev/trusted-workload"
	// Harbor robot dual-slot rotation metadata annotations on managed registry Secrets.
	AnnotationRobotSlot         = "workspace.scclabs.dev/robot-slot"
	AnnotationRobotName         = "workspace.scclabs.dev/robot-name"
	AnnotationRobotID           = "workspace.scclabs.dev/robot-id"
	AnnotationRobotExpiresAt    = "workspace.scclabs.dev/robot-expires-at"
	AnnotationRobotPrevID       = "workspace.scclabs.dev/robot-prev-id"
	AnnotationRobotPrevRetireAt = "workspace.scclabs.dev/robot-prev-retire-at"

	// FinalizerWorkspace protects Workspace teardown until owned ClusterQueues and namespaces are deleted.
	FinalizerWorkspace = "workspace.scclabs.dev/workspace"
	// FinalizerResourcePool protects ResourcePool teardown until managed node taints/cordons are cleaned up.
	FinalizerResourcePool = "workspace.scclabs.dev/resourcepool"
)

// Fixed names inside a workspace namespace or cluster.
const (
	RootCohort              = "root-gpu-pool"
	OndemandQueueName       = "ondemand"
	SpotQueueName           = "spot"
	NetworkPolicyName       = "workspace-isolation"
	CiliumNetworkPolicyName = "workspace-cilium-isolation"
	ResourceQuotaName       = "workspace-quota"
	BuildNamespaceSuffix    = "-build"
	RegistryPullSecretName  = "workspace-registry-pull"
	RegistryPushSecretName  = "workspace-registry"
	AccountsNamespace       = "workspace-accounts"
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
// disallowed characters to a single dash.
func SanitizeName(s string) string {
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
	up := strings.ToUpper(strings.TrimSpace(raw))
	slugs := []struct{ match, slug string }{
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
	for _, entry := range slugs {
		if strings.Contains(up, entry.match) {
			return entry.slug
		}
	}
	if s := SanitizeName(raw); s != "" {
		return s
	}
	return "generic"
}

// HardwareFamilyKey returns the normalized hardware family key, e.g. "h800-rdma", "rtx-5090", or "cpu".
func HardwareFamilyKey(gpuSlug string, rdma bool) string {
	slug := SanitizeName(gpuSlug)
	if slug == "" || slug == GPUModelCPU {
		return GPUModelCPU
	}
	if rdma && !strings.HasSuffix(slug, "-rdma") {
		return slug + "-rdma"
	}
	return slug
}

// FlavorName returns the canonical ResourceFlavor name for (gpuSlug, rdma, provisioning).
func FlavorName(gpuSlug string, rdma bool, provisioning string) string {
	fam := HardwareFamilyKey(gpuSlug, rdma)
	prov := SanitizeName(provisioning)
	if prov == "" {
		prov = ProvisioningOnDemand
	}
	return fam + "-" + prov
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
