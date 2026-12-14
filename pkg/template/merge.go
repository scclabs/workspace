// Package template implements deterministic structured merging of
// WorkspaceTemplate defaults into a Workspace spec. Workspace fields that are
// explicitly set (non-zero scalars, non-nil pointers, non-empty lists) always win.
package template

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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
	out.DeletionProtection = boolOr(out.DeletionProtection, def.DeletionProtection)
	out.Lifecycle = mergeLifecycle(out.Lifecycle, def.Lifecycle)
	out.Registry = mergeRegistry(out.Registry, def.Registry)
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
	dst.IsolateCrossWorkspace = boolOr(dst.IsolateCrossWorkspace, def.IsolateCrossWorkspace)
	if len(dst.IngressAllowNamespaces) == 0 && len(def.IngressAllowNamespaces) > 0 {
		dst.IngressAllowNamespaces = def.IngressAllowNamespaces
	}
	if len(dst.EgressAllowNamespaces) == 0 && len(def.EgressAllowNamespaces) > 0 {
		dst.EgressAllowNamespaces = def.EgressAllowNamespaces
	}
	if dst.EgressMode == "" {
		dst.EgressMode = def.EgressMode
	}
	if len(dst.EgressAllowCIDRs) == 0 && len(def.EgressAllowCIDRs) > 0 {
		dst.EgressAllowCIDRs = def.EgressAllowCIDRs
	}
	if len(dst.EgressAllowDomains) == 0 && len(def.EgressAllowDomains) > 0 {
		dst.EgressAllowDomains = def.EgressAllowDomains
	}
	if len(dst.EgressDenyCIDRs) == 0 && len(def.EgressDenyCIDRs) > 0 {
		dst.EgressDenyCIDRs = def.EgressDenyCIDRs
	}
	if len(dst.EgressProfiles) == 0 && len(def.EgressProfiles) > 0 {
		dst.EgressProfiles = def.EgressProfiles
	}
	dst.InjectProxy = boolOr(dst.InjectProxy, def.InjectProxy)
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
	dst.MaxCPU = quantityOr(dst.MaxCPU, def.MaxCPU)
	dst.MaxMemory = quantityOr(dst.MaxMemory, def.MaxMemory)
	dst.MaxGPUs = int32Or(dst.MaxGPUs, def.MaxGPUs)
	dst.MaxStorage = quantityOr(dst.MaxStorage, def.MaxStorage)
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
	dst.DefaultCPU = quantityOr(dst.DefaultCPU, def.DefaultCPU)
	dst.DefaultMemory = quantityOr(dst.DefaultMemory, def.DefaultMemory)
	dst.DefaultRequestCPU = quantityOr(dst.DefaultRequestCPU, def.DefaultRequestCPU)
	dst.DefaultRequestMemory = quantityOr(dst.DefaultRequestMemory, def.DefaultRequestMemory)
	dst.MaxCPU = quantityOr(dst.MaxCPU, def.MaxCPU)
	dst.MaxMemory = quantityOr(dst.MaxMemory, def.MaxMemory)
	return dst
}

func mergeCompute(dst, def *v1.WorkspaceComputeSpec) *v1.WorkspaceComputeSpec {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def
	}
	if dst.DefaultQueue == "" {
		dst.DefaultQueue = def.DefaultQueue
	}
	if dst.DefaultInstanceType == "" {
		dst.DefaultInstanceType = def.DefaultInstanceType
	}
	if dst.InstanceTypePolicy == "" {
		dst.InstanceTypePolicy = def.InstanceTypePolicy
	}
	dst.FairSharingWeight = int32Or(dst.FairSharingWeight, def.FairSharingWeight)
	if dst.Cohort == "" {
		dst.Cohort = def.Cohort
	}
	dst.MaxExecutionTime = durationOr(dst.MaxExecutionTime, def.MaxExecutionTime)
	dst.Reserved = mergeReserved(dst.Reserved, def.Reserved)
	dst.OnDemand = mergeElastic(dst.OnDemand, def.OnDemand)
	dst.Spot = mergeElastic(dst.Spot, def.Spot)
	dst.DefaultJobTTLSecondsAfterFinished = int32Or(
		dst.DefaultJobTTLSecondsAfterFinished, def.DefaultJobTTLSecondsAfterFinished)
	return dst
}

func mergeReserved(dst, def *v1.WorkspaceReservedQueueSpec) *v1.WorkspaceReservedQueueSpec {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def
	}
	dst.Enabled = boolOr(dst.Enabled, def.Enabled)
	dst.MaxExecutionTime = durationOr(dst.MaxExecutionTime, def.MaxExecutionTime)
	if dst.QueueingStrategy == "" {
		dst.QueueingStrategy = def.QueueingStrategy
	}
	if len(dst.Quotas) == 0 && len(def.Quotas) > 0 {
		dst.Quotas = def.Quotas
	}
	return dst
}

func mergeElastic(dst, def *v1.WorkspaceElasticQueueSpec) *v1.WorkspaceElasticQueueSpec {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def
	}
	dst.Enabled = boolOr(dst.Enabled, def.Enabled)
	if len(dst.BorrowLimitByFamily) == 0 && len(def.BorrowLimitByFamily) > 0 {
		dst.BorrowLimitByFamily = def.BorrowLimitByFamily
	}
	dst.MaxExecutionTime = durationOr(dst.MaxExecutionTime, def.MaxExecutionTime)
	if dst.QueueingStrategy == "" {
		dst.QueueingStrategy = def.QueueingStrategy
	}
	dst.FairSharingWeight = int32Or(dst.FairSharingWeight, def.FairSharingWeight)
	return dst
}

func mergeLifecycle(dst, def *v1.WorkspaceLifecycleSpec) *v1.WorkspaceLifecycleSpec {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def
	}
	dst.FreezeAccessOnExpiry = boolOr(dst.FreezeAccessOnExpiry, def.FreezeAccessOnExpiry)
	dst.GracePeriodAfterExpiry = durationOr(dst.GracePeriodAfterExpiry, def.GracePeriodAfterExpiry)
	return dst
}

func mergeRegistry(dst, def *v1.WorkspaceRegistrySpec) *v1.WorkspaceRegistrySpec {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def
	}
	if dst.Project == "" {
		dst.Project = def.Project
	}
	dst.StorageQuota = quantityOr(dst.StorageQuota, def.StorageQuota)
	if !dst.AllowAdopt {
		dst.AllowAdopt = def.AllowAdopt
	}
	dst.AttachToDefaultSA = boolOr(dst.AttachToDefaultSA, def.AttachToDefaultSA)
	if dst.DeletionPolicy == "" {
		dst.DeletionPolicy = def.DeletionPolicy
	}
	dst.TagRetention = mergeTagRetention(dst.TagRetention, def.TagRetention)
	if len(dst.ImmutableTagPatterns) == 0 && len(def.ImmutableTagPatterns) > 0 {
		dst.ImmutableTagPatterns = def.ImmutableTagPatterns
	}
	dst.AutoScan = boolOr(dst.AutoScan, def.AutoScan)
	return dst
}

func mergeTagRetention(dst, def *v1.WorkspaceTagRetentionPolicy) *v1.WorkspaceTagRetentionPolicy {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def
	}
	dst.KeepLastCount = int32Or(dst.KeepLastCount, def.KeepLastCount)
	dst.KeepDays = int32Or(dst.KeepDays, def.KeepDays)
	if dst.ExcludeTagPattern == "" {
		dst.ExcludeTagPattern = def.ExcludeTagPattern
	}
	if dst.Schedule == "" {
		dst.Schedule = def.Schedule
	}
	return dst
}

func boolOr(explicit, def *bool) *bool {
	if explicit != nil {
		return explicit
	}
	return def
}

func int32Or(explicit, def *int32) *int32 {
	if explicit != nil {
		return explicit
	}
	return def
}

func quantityOr(explicit, def *resource.Quantity) *resource.Quantity {
	if explicit != nil {
		return explicit
	}
	return def
}

func durationOr(explicit, def *metav1.Duration) *metav1.Duration {
	if explicit != nil {
		return explicit
	}
	return def
}
