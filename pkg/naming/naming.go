// Package naming holds object names, label keys and annotations set by the
// operator. Other platforms that read them import this package.
package naming

import (
	"regexp"
	"strings"
)

// Labels set by the operator.
const (
	LabelManagedBy = "app.kubernetes.io/managed-by"
	// ManagedBy is the LabelManagedBy value of every object the operator creates.
	ManagedBy = "workspace"
	// LabelWorkspace is set on workspace namespaces and every object the operator
	// creates for a Workspace (value = Workspace name).
	LabelWorkspace = "workspace.scclabs.dev/name"
	// FinalizerWorkspace protects Workspace teardown until owned ClusterQueues and namespaces are deleted.
	FinalizerWorkspace = "workspace.scclabs.dev/workspace"
	// LabelGPUClass is set on generated InstanceTypes and ResourceFlavors.
	LabelGPUClass = "workspace.scclabs.dev/gpu-class"
	// LabelGPUModel is the canonical normalized GPU accelerator family (or "cpu").
	LabelGPUModel = "workspace.scclabs.dev/gpu-model"
	// LabelNetworkRDMA records whether a pool or node has RDMA fabric ("true" | "false").
	LabelNetworkRDMA = "workspace.scclabs.dev/rdma"
	// LabelCapacityProvisioning records the provisioning tier on ResourceFlavors.
	LabelCapacityProvisioning = "workspace.scclabs.dev/provisioning"
	// LabelPool is set on Nodes, ResourceFlavors, LocalQueues and ClusterQueues
	// to anchor physical compute pool membership.
	LabelPool = "workspace.scclabs.dev/pool"
	// LabelPoolMode is set on Nodes and queues (exclusive or shared).
	LabelPoolMode = "workspace.scclabs.dev/pool-mode"
	// PoolModeExclusive and PoolModeShared are the values of LabelPoolMode.
	PoolModeExclusive = "exclusive"
	PoolModeShared    = "shared"
	// LabelQueueClass distinguishes logical workspace queues ("OnDemand" | "Spot").
	LabelQueueClass = "workspace.scclabs.dev/queue-class"
	// LabelInstanceType selects or records an InstanceType on a Pod.
	LabelInstanceType = "workspace.scclabs.dev/instance-type"
	// LabelDefaultPool marks the built-in default ResourcePool.
	LabelDefaultPool = "workspace.scclabs.dev/default-pool"
	// LabelSharedVolume marks the auto-provisioned RWX shared PVC in a workspace namespace.
	LabelSharedVolume = "workspace.scclabs.dev/shared-volume"
	// LabelPublicDataset marks projected public dataset descriptors in a workspace namespace.
	LabelPublicDataset = "workspace.scclabs.dev/public-dataset"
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

// Taints, extended resources and annotations managed by the operator.
const (
	// TaintSharedPool prevents Exclusive workloads from landing on Shared pool nodes.
	TaintSharedPool = "workspace.scclabs.dev/shared-pool"
	// TaintTidalPool isolates tidal ResourcePool nodes.
	TaintTidalPool = "workspace.scclabs.dev/tidal"
	// TaintIaaSSpotPool isolates cloud spot VM nodes.
	TaintIaaSSpotPool = "workspace.scclabs.dev/iaas-spot"
	// ResourceSharedSlot is the logical slot resource used to limit shared sandboxes per node/queue.
	ResourceSharedSlot = "workspace.scclabs.dev/shared-slot"

	// AnnotationTrashRetention propagates Workspace.Spec.TrashRetention to namespaces and PVCs.
	AnnotationTrashRetention = "workspace.scclabs.dev/trash-retention"
	// AnnotationSpotMaxQueueDuration records Spot single-attempt queue timeout on the spot LocalQueue.
	AnnotationSpotMaxQueueDuration = "workspace.scclabs.dev/spot-max-queue-duration"
	// AnnotationSpotMaxRequeueCount records Spot max requeue attempts on the spot LocalQueue.
	AnnotationSpotMaxRequeueCount = "workspace.scclabs.dev/spot-max-requeue-count"
	// AnnotationAllowedWorkloads records comma-separated allowed workload kinds on a LocalQueue.
	AnnotationAllowedWorkloads = "workspace.scclabs.dev/allowed-workloads"
	// AnnotationIdleShutdownEnabled mirrors pool idle-shutdown policy to queues/namespaces.
	AnnotationIdleShutdownEnabled = "workspace.scclabs.dev/idle-shutdown-enabled"
)

// Fixed names inside a workspace namespace or cluster.
const (
	DefaultPoolName         = "default"
	LocalQueueName          = "default"
	OndemandQueueName       = "ondemand"
	SpotQueueName           = "spot"
	NetworkPolicyName       = "workspace-isolation"
	CiliumNetworkPolicyName = "workspace-cilium-isolation"
	ResourceQuotaName       = "workspace-quota"
	LimitRangeName          = "workspace-defaults"
	SharedVolumeName        = "workspace-shared"
)

// Namespace is the target namespace of a Workspace.
func Namespace(prefix, workspace string) string { return prefix + workspace }

// ClusterQueue is the default Kueue ClusterQueue of a Workspace.
func ClusterQueue(namespace string) string { return namespace }

// QueueClusterQueue is the ClusterQueue backing a named LocalQueue inside namespace.
func QueueClusterQueue(namespace, queue string) string {
	return namespace + "-" + queue
}

// PoolClusterQueue is the Kueue ClusterQueue of a Workspace for one ResourcePool.
func PoolClusterQueue(namespace, pool string) string {
	if pool == "" || pool == DefaultPoolName {
		return namespace
	}
	return namespace + "-" + pool
}

// SpotClusterQueue is the preemptible Spot ClusterQueue of a Workspace.
func SpotClusterQueue(namespace string) string { return namespace + "-" + SpotQueueName }

// PoolCohort is the Kueue Cohort shared by ClusterQueues using one ResourcePool.
func PoolCohort(pool string) string { return "cohort-pool-" + pool }

// ComputeCohort is the cluster-wide shared compute cohort for guaranteed/elastic quotas.
const ComputeCohort = "cohort-workspace-compute"

// SpotCohort is the Kueue Cohort through which Spot queues borrow idle GPUs
// from lending Exclusive ResourcePools.
const SpotCohort = "cohort-workspace-spot"

// PublicDatasetConfigMap is the ConfigMap name projecting a platform read-only dataset.
func PublicDatasetConfigMap(dataset string) string { return "dataset-" + dataset }

var nonAlnum = regexp.MustCompile(`[^a-z0-9]+`)

// GPUClass normalises a nvidia.com/gpu.product value (NVIDIA-GeForce-RTX-5090)
// to a short DNS label (rtx-5090).
func GPUClass(product string) string {
	s := strings.Trim(nonAlnum.ReplaceAllString(strings.ToLower(product), "-"), "-")
	for _, p := range []string{"nvidia-", "geforce-", "tesla-"} {
		s = strings.TrimPrefix(s, p)
	}
	if len(s) > 40 {
		s = strings.TrimRight(s[:40], "-")
	}
	return s
}

// HardwareFamilyKey returns the normalized hardware family key, e.g. "h800-rdma", "rtx-5090", or "cpu".
func HardwareFamilyKey(gpuSlug string, rdma bool) string {
	slug := strings.Trim(nonAlnum.ReplaceAllString(strings.ToLower(gpuSlug), "-"), "-")
	if slug == "" || slug == "cpu" {
		return "cpu"
	}
	if rdma && !strings.HasSuffix(slug, "-rdma") {
		return slug + "-rdma"
	}
	return slug
}

// FlavorName returns the canonical ResourceFlavor name for (gpuSlug, rdma, provisioning).
func FlavorName(gpuSlug string, rdma bool, provisioning string) string {
	fam := HardwareFamilyKey(gpuSlug, rdma)
	prov := strings.Trim(nonAlnum.ReplaceAllString(strings.ToLower(provisioning), "-"), "-")
	if prov == "" {
		prov = ProvisioningOnDemand
	}
	return fam + "-" + prov
}

// InstanceTypeName is the InstanceType of count GPUs of a class, e.g. rtx-5090.x2.
func InstanceTypeName(class string, count int32) string {
	return class + ".x" + itoa(count)
}

// SharedInstanceTypeName is the InstanceType derived for a GPU class in a Shared pool.
func SharedInstanceTypeName(class string) string {
	return class + ".shared"
}

// CPUInstanceTypeName is a CPU-only InstanceType name, e.g. cpu.x4.
func CPUInstanceTypeName(cores int32) string {
	return "cpu.x" + itoa(cores)
}

// ResourceFlavor is the legacy/default Kueue ResourceFlavor of a GPU class.
func ResourceFlavor(class string) string { return "workspace-" + class }

// PoolResourceFlavor is the pool-scoped Kueue ResourceFlavor for a GPU class.
func PoolResourceFlavor(pool, class string) string { return "pool-" + pool + "-" + class }

// PoolSharedFlavor is the Kueue ResourceFlavor for a Shared ResourcePool.
func PoolSharedFlavor(pool string) string { return "pool-" + pool + "-shared" }

func itoa(n int32) string {
	if n == 0 {
		return "0"
	}
	var b [11]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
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
