// Package template implements deterministic structured merging of
// WorkspaceTemplate defaults into a Workspace spec. Workspace fields that are
// explicitly set (non-zero scalars, non-nil pointers, non-empty lists) always win.
package template

import (
	"k8s.io/apimachinery/pkg/api/resource"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
)

// Merge returns a deep copy of spec with every unset field filled from defaults.
// Neither spec nor defaults are mutated, and the result never aliases them.
func Merge(spec v1.WorkspaceSpec, defaults *v1.WorkspaceTemplateDefaults) v1.WorkspaceSpec {
	out := *spec.DeepCopy()
	if defaults == nil {
		return out
	}
	def := defaults.DeepCopy()

	out.Network = mergeNetwork(out.Network, def.Network)
	out.Quota = mergeQuota(out.Quota, def.Quota)
	out.Compute = mergeCompute(out.Compute, def.Compute)
	if len(out.StoragePools) == 0 && len(def.StoragePools) > 0 {
		out.StoragePools = def.StoragePools
	}
	if len(out.ResourcePools) == 0 && len(def.ResourcePools) > 0 {
		out.ResourcePools = def.ResourcePools
	}
	out.DeletionProtection = ptrOr(out.DeletionProtection, def.DeletionProtection)
	out.Lifecycle = mergeLifecycle(out.Lifecycle, def.Lifecycle)
	out.Registry = mergeRegistry(out.Registry, def.Registry)
	out.AgentAccess = mergeAgentAccess(out.AgentAccess, def.AgentAccess)
	return out
}

// mergeNetwork merges already deep-copied dst and def in place.
func mergeNetwork(dst, def *v1.WorkspaceNetworkSpec) *v1.WorkspaceNetworkSpec {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def
	}
	dst.IsolateCrossWorkspace = ptrOr(dst.IsolateCrossWorkspace, def.IsolateCrossWorkspace)
	if len(dst.IngressAllowNamespaces) == 0 && len(def.IngressAllowNamespaces) > 0 {
		dst.IngressAllowNamespaces = def.IngressAllowNamespaces
	}
	if len(dst.EgressAllowNamespaces) == 0 && len(def.EgressAllowNamespaces) > 0 {
		dst.EgressAllowNamespaces = def.EgressAllowNamespaces
	}
	dstHasAllowRules := len(dst.EgressAllowCIDRs) > 0 ||
		len(dst.EgressAllowDomains) > 0 ||
		len(dst.EgressProfiles) > 0 ||
		(dst.AllowKubeAPIServer != nil && *dst.AllowKubeAPIServer)
	if dst.EgressMode == "" && (def.EgressMode != v1.EgressModeDenyAll || !dstHasAllowRules) {
		dst.EgressMode = def.EgressMode
	}
	// BUG-09: Never inherit allowlist/egressProfiles/allowKubeAPIServer into a DenyAll
	// workspace, which would violate WorkspaceNetworkSpec CRD CEL rules.
	if dst.EgressMode != v1.EgressModeDenyAll {
		if len(dst.EgressAllowCIDRs) == 0 && len(def.EgressAllowCIDRs) > 0 {
			dst.EgressAllowCIDRs = def.EgressAllowCIDRs
		}
		if len(dst.EgressAllowDomains) == 0 && len(def.EgressAllowDomains) > 0 {
			dst.EgressAllowDomains = def.EgressAllowDomains
		}
		dst.AllowKubeAPIServer = ptrOr(dst.AllowKubeAPIServer, def.AllowKubeAPIServer)
		if len(dst.EgressProfiles) == 0 && len(def.EgressProfiles) > 0 {
			dst.EgressProfiles = def.EgressProfiles
		}
	}
	if len(dst.EgressDenyCIDRs) == 0 && len(def.EgressDenyCIDRs) > 0 {
		dst.EgressDenyCIDRs = def.EgressDenyCIDRs
	}
	dst.InjectProxy = ptrOr(dst.InjectProxy, def.InjectProxy)
	if dst.GatewayAccessMode == "" {
		dst.GatewayAccessMode = def.GatewayAccessMode
	}
	return dst
}

func mergeQuota(dst, def *v1.WorkspaceQuota) *v1.WorkspaceQuota {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def
	}
	if dst.MaxPods == 0 {
		dst.MaxPods = def.MaxPods
	}
	dst.MaxCPU = ptrOr(dst.MaxCPU, def.MaxCPU)
	dst.MaxMemory = ptrOr(dst.MaxMemory, def.MaxMemory)
	dst.MaxGPUs = ptrOr(dst.MaxGPUs, def.MaxGPUs)
	dst.MaxStorage = ptrOr(dst.MaxStorage, def.MaxStorage)
	if len(dst.StorageClasses) == 0 && len(def.StorageClasses) > 0 {
		dst.StorageClasses = def.StorageClasses
	}
	dst.LimitRange = mergeLimitRange(dst.LimitRange, def.LimitRange)
	return dst
}

func mergeLimitRange(dst, def *v1.ContainerLimitRange) *v1.ContainerLimitRange {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def
	}
	mergeLimitRangeBounds(&dst.MaxCPU, &dst.DefaultCPU, &dst.DefaultRequestCPU, def.MaxCPU, def.DefaultCPU, def.DefaultRequestCPU)
	mergeLimitRangeBounds(&dst.MaxMemory, &dst.DefaultMemory, &dst.DefaultRequestMemory, def.MaxMemory, def.DefaultMemory, def.DefaultRequestMemory)
	return dst
}

// mergeLimitRangeBounds merges one resource dimension (CPU or memory) while preserving
// ContainerLimitRange CEL ordering (defaultRequest <= default <= max).
func mergeLimitRangeBounds(
	dstMax, dstDef, dstReq **resource.Quantity,
	defMax, defDef, defReq *resource.Quantity,
) {
	if *dstMax == nil && defMax != nil {
		fits := (*dstDef == nil || defMax.Cmp(**dstDef) >= 0) &&
			(*dstReq == nil || defMax.Cmp(**dstReq) >= 0)
		if fits {
			q := defMax.DeepCopy()
			*dstMax = &q
		}
	}
	if *dstDef == nil && defDef != nil {
		q := defDef.DeepCopy()
		if *dstMax != nil && q.Cmp(**dstMax) > 0 {
			q = (*dstMax).DeepCopy()
		}
		if *dstReq == nil || q.Cmp(**dstReq) >= 0 {
			*dstDef = &q
		}
	}
	if *dstReq == nil && defReq != nil {
		q := defReq.DeepCopy()
		if *dstDef != nil && q.Cmp(**dstDef) > 0 {
			q = (*dstDef).DeepCopy()
		}
		if *dstMax != nil && q.Cmp(**dstMax) > 0 {
			q = (*dstMax).DeepCopy()
		}
		*dstReq = &q
	}
}

func isMergedQueueEnabledForDefault(c *v1.WorkspaceComputeSpec, queue string) bool {
	switch queue {
	case "reserved":
		if c.Reserved == nil {
			return false
		}
		if c.Reserved.Enabled != nil {
			return *c.Reserved.Enabled
		}
		return len(c.Reserved.Quotas) > 0
	case "ondemand":
		return c.OnDemand == nil || c.OnDemand.Enabled == nil || *c.OnDemand.Enabled
	case "spot":
		return c.Spot == nil || c.Spot.Enabled == nil || *c.Spot.Enabled
	default:
		return false
	}
}

func mergeCompute(dst, def *v1.WorkspaceComputeSpec) *v1.WorkspaceComputeSpec {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def
	}
	dst.Reserved = mergeReserved(dst.Reserved, def.Reserved, dst.DefaultQueue == "reserved")
	dst.OnDemand = mergeElastic(dst.OnDemand, def.OnDemand, dst.DefaultQueue == "ondemand")
	dst.Spot = mergeElastic(dst.Spot, def.Spot, dst.DefaultQueue == "spot")
	// BUG-09: Only inherit template defaultQueue when that queue is not explicitly
	// disabled in the merged Workspace compute spec.
	if dst.DefaultQueue == "" && def.DefaultQueue != "" && isMergedQueueEnabledForDefault(dst, def.DefaultQueue) {
		dst.DefaultQueue = def.DefaultQueue
	}
	if dst.DefaultInstanceType == "" {
		dst.DefaultInstanceType = def.DefaultInstanceType
	}
	if dst.InstanceTypePolicy == "" {
		dst.InstanceTypePolicy = def.InstanceTypePolicy
	}
	dst.FairSharingWeight = ptrOr(dst.FairSharingWeight, def.FairSharingWeight)
	if dst.Cohort == "" {
		dst.Cohort = def.Cohort
	}
	dst.MaxExecutionTime = ptrOr(dst.MaxExecutionTime, def.MaxExecutionTime)
	dst.DefaultJobTTLSecondsAfterFinished = ptrOr(
		dst.DefaultJobTTLSecondsAfterFinished, def.DefaultJobTTLSecondsAfterFinished)
	if len(dst.AllowedPriorityClasses) == 0 && len(def.AllowedPriorityClasses) > 0 {
		dst.AllowedPriorityClasses = def.AllowedPriorityClasses
	}
	return dst
}

func mergeReserved(dst, def *v1.WorkspaceReservedQueueSpec, skipInheritDisabled bool) *v1.WorkspaceReservedQueueSpec {
	if def == nil {
		return dst
	}
	if dst == nil {
		if skipInheritDisabled && def.Enabled != nil && !*def.Enabled {
			def.Enabled = nil
		}
		return def
	}
	if dst.Enabled == nil && def.Enabled != nil {
		if *def.Enabled || (!skipInheritDisabled && len(dst.Quotas) == 0) {
			dst.Enabled = def.Enabled
		}
	}
	dst.MaxExecutionTime = ptrOr(dst.MaxExecutionTime, def.MaxExecutionTime)
	if dst.QueueingStrategy == "" {
		dst.QueueingStrategy = def.QueueingStrategy
	}
	// BUG-09: Do not inherit template quotas when Workspace explicitly disabled reserved.
	if (dst.Enabled == nil || *dst.Enabled) && len(dst.Quotas) == 0 && len(def.Quotas) > 0 {
		dst.Quotas = def.Quotas
	}
	return dst
}

func mergeElastic(dst, def *v1.WorkspaceElasticQueueSpec, skipInheritDisabled bool) *v1.WorkspaceElasticQueueSpec {
	if def == nil {
		return dst
	}
	if dst == nil {
		if skipInheritDisabled && def.Enabled != nil && !*def.Enabled {
			def.Enabled = nil
		}
		return def
	}
	if dst.Enabled == nil && def.Enabled != nil {
		if *def.Enabled || !skipInheritDisabled {
			dst.Enabled = def.Enabled
		}
	}
	if len(dst.BorrowLimitByFamily) == 0 && len(def.BorrowLimitByFamily) > 0 {
		dst.BorrowLimitByFamily = def.BorrowLimitByFamily
	}
	dst.MaxExecutionTime = ptrOr(dst.MaxExecutionTime, def.MaxExecutionTime)
	if dst.QueueingStrategy == "" {
		dst.QueueingStrategy = def.QueueingStrategy
	}
	dst.FairSharingWeight = ptrOr(dst.FairSharingWeight, def.FairSharingWeight)
	return dst
}

func mergeLifecycle(dst, def *v1.WorkspaceLifecycleSpec) *v1.WorkspaceLifecycleSpec {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def
	}
	dst.FreezeAccessOnExpiry = ptrOr(dst.FreezeAccessOnExpiry, def.FreezeAccessOnExpiry)
	dst.GracePeriodAfterExpiry = ptrOr(dst.GracePeriodAfterExpiry, def.GracePeriodAfterExpiry)
	return dst
}

func mergeAgentAccess(dst, def *v1.WorkspaceAgentAccessSpec) *v1.WorkspaceAgentAccessSpec {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def
	}
	if dst.Mode == "" {
		dst.Mode = def.Mode
	}
	return dst
}

func mergeRegistry(dst, def *v1.WorkspaceRegistrySpec) *v1.WorkspaceRegistrySpec {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def
	}
	dst.Enabled = ptrOr(dst.Enabled, def.Enabled)
	if dst.Project == "" {
		dst.Project = def.Project
	}
	dst.StorageQuota = ptrOr(dst.StorageQuota, def.StorageQuota)
	dst.AllowAdopt = ptrOr(dst.AllowAdopt, def.AllowAdopt)
	dst.AttachToDefaultSA = ptrOr(dst.AttachToDefaultSA, def.AttachToDefaultSA)
	if dst.DeletionPolicy == "" {
		dst.DeletionPolicy = def.DeletionPolicy
	}
	dst.TagRetention = mergeTagRetention(dst.TagRetention, def.TagRetention)
	if len(dst.ImmutableTagPatterns) == 0 && len(def.ImmutableTagPatterns) > 0 {
		dst.ImmutableTagPatterns = def.ImmutableTagPatterns
	}
	dst.AutoScan = ptrOr(dst.AutoScan, def.AutoScan)
	return dst
}

func mergeTagRetention(dst, def *v1.WorkspaceTagRetentionPolicy) *v1.WorkspaceTagRetentionPolicy {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def
	}
	dst.KeepLastCount = ptrOr(dst.KeepLastCount, def.KeepLastCount)
	dst.KeepDays = ptrOr(dst.KeepDays, def.KeepDays)
	if dst.ExcludeTagPattern == "" {
		dst.ExcludeTagPattern = def.ExcludeTagPattern
	}
	if dst.Schedule == "" {
		dst.Schedule = def.Schedule
	}
	return dst
}

func ptrOr[T any](explicit, def *T) *T {
	if explicit != nil {
		return explicit
	}
	return def
}
