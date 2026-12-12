// Package template implements deterministic structured merging of
// WorkspaceTemplate defaults into a Workspace spec. Workspace fields that are
// explicitly set (non-zero scalars, non-nil pointers, non-empty lists) always win;
// the merge result is only used to project child CRs and is never written back
// into Workspace.spec.
package template

import (
	"maps"
	"slices"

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
	out.Storage = mergeStorage(out.Storage, def.Storage)
	if len(out.StoragePools) == 0 && len(def.StoragePools) > 0 {
		out.StoragePools = slices.Clone(def.StoragePools)
	}
	if len(out.ResourcePools) == 0 && len(def.ResourcePools) > 0 {
		out.ResourcePools = slices.Clone(def.ResourcePools)
	}
	out.DeletionProtection = boolOr(out.DeletionProtection, def.DeletionProtection)
	out.Lifecycle = mergeLifecycle(out.Lifecycle, def.Lifecycle)
	return out
}

func mergeNetwork(dst, def *v1.WorkspaceNetworkSpec) *v1.WorkspaceNetworkSpec {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def.DeepCopy()
	}
	out := dst.DeepCopy()
	out.IsolateCrossWorkspace = boolOr(out.IsolateCrossWorkspace, def.IsolateCrossWorkspace)
	if len(out.IngressAllowNamespaces) == 0 && len(def.IngressAllowNamespaces) > 0 {
		out.IngressAllowNamespaces = slices.Clone(def.IngressAllowNamespaces)
	}
	if len(out.EgressAllowNamespaces) == 0 && len(def.EgressAllowNamespaces) > 0 {
		out.EgressAllowNamespaces = slices.Clone(def.EgressAllowNamespaces)
	}
	if out.EgressMode == "" {
		out.EgressMode = def.EgressMode
	}
	if len(out.EgressAllowCIDRs) == 0 && len(def.EgressAllowCIDRs) > 0 {
		out.EgressAllowCIDRs = slices.Clone(def.EgressAllowCIDRs)
	}
	if len(out.EgressAllowDomains) == 0 && len(def.EgressAllowDomains) > 0 {
		out.EgressAllowDomains = slices.Clone(def.EgressAllowDomains)
	}
	if len(out.EgressDenyCIDRs) == 0 && len(def.EgressDenyCIDRs) > 0 {
		out.EgressDenyCIDRs = slices.Clone(def.EgressDenyCIDRs)
	}
	if len(out.EgressProfiles) == 0 && len(def.EgressProfiles) > 0 {
		out.EgressProfiles = slices.Clone(def.EgressProfiles)
	}
	out.InjectProxy = boolOr(out.InjectProxy, def.InjectProxy)
	if out.GatewayAccessMode == "" {
		out.GatewayAccessMode = def.GatewayAccessMode
	}
	return out
}

func mergeQuota(dst, def *v1.WorkspaceQuota) *v1.WorkspaceQuota {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def.DeepCopy()
	}
	out := dst.DeepCopy()
	if out.MaxPods == 0 {
		out.MaxPods = def.MaxPods
	}
	out.MaxCPU = quantityOr(out.MaxCPU, def.MaxCPU)
	out.MaxMemory = quantityOr(out.MaxMemory, def.MaxMemory)
	out.MaxGPUs = int32Or(out.MaxGPUs, def.MaxGPUs)
	out.MaxStorage = quantityOr(out.MaxStorage, def.MaxStorage)
	if len(out.StorageClasses) == 0 && len(def.StorageClasses) > 0 {
		out.StorageClasses = slices.Clone(def.StorageClasses)
	}
	out.LimitRange = mergeLimitRange(out.LimitRange, def.LimitRange)
	return out
}

func mergeStorage(dst, def *v1.WorkspaceStorageSpec) *v1.WorkspaceStorageSpec {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def.DeepCopy()
	}
	out := dst.DeepCopy()
	if len(out.StoragePools) == 0 && len(def.StoragePools) > 0 {
		out.StoragePools = slices.Clone(def.StoragePools)
	}
	if len(out.Volumes) == 0 && len(def.Volumes) > 0 {
		out.Volumes = slices.Clone(def.Volumes)
	}
	if len(out.SharedDatasets) == 0 && len(def.SharedDatasets) > 0 {
		out.SharedDatasets = slices.Clone(def.SharedDatasets)
	}
	return out
}

func mergeLimitRange(dst, def *v1.ContainerLimitRange) *v1.ContainerLimitRange {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def.DeepCopy()
	}
	out := dst.DeepCopy()
	out.DefaultCPU = quantityOr(out.DefaultCPU, def.DefaultCPU)
	out.DefaultMemory = quantityOr(out.DefaultMemory, def.DefaultMemory)
	out.DefaultRequestCPU = quantityOr(out.DefaultRequestCPU, def.DefaultRequestCPU)
	out.DefaultRequestMemory = quantityOr(out.DefaultRequestMemory, def.DefaultRequestMemory)
	out.MaxCPU = quantityOr(out.MaxCPU, def.MaxCPU)
	out.MaxMemory = quantityOr(out.MaxMemory, def.MaxMemory)
	return out
}

func mergeCompute(dst, def *v1.WorkspaceComputeSpec) *v1.WorkspaceComputeSpec {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def.DeepCopy()
	}
	out := dst.DeepCopy()
	if out.DefaultQueue == "" {
		out.DefaultQueue = def.DefaultQueue
	}
	if out.DefaultInstanceType == "" {
		out.DefaultInstanceType = def.DefaultInstanceType
	}
	if out.InstanceTypePolicy == "" {
		out.InstanceTypePolicy = def.InstanceTypePolicy
	}
	out.FairSharingWeight = int32Or(out.FairSharingWeight, def.FairSharingWeight)
	if out.Cohort == "" {
		out.Cohort = def.Cohort
	}
	out.MaxExecutionTime = durationOr(out.MaxExecutionTime, def.MaxExecutionTime)
	out.Reserved = mergeReserved(out.Reserved, def.Reserved)
	out.OnDemand = mergeElastic(out.OnDemand, def.OnDemand)
	out.Spot = mergeElastic(out.Spot, def.Spot)
	out.DefaultJobTTLSecondsAfterFinished = int32Or(
		out.DefaultJobTTLSecondsAfterFinished, def.DefaultJobTTLSecondsAfterFinished)
	return out
}

func mergeReserved(dst, def *v1.WorkspaceReservedQueueSpec) *v1.WorkspaceReservedQueueSpec {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def.DeepCopy()
	}
	out := dst.DeepCopy()
	out.Enabled = boolOr(out.Enabled, def.Enabled)
	out.MaxExecutionTime = durationOr(out.MaxExecutionTime, def.MaxExecutionTime)
	if len(out.Quotas) == 0 && len(def.Quotas) > 0 {
		out.Quotas = slices.Clone(def.Quotas)
	}
	return out
}

func mergeElastic(dst, def *v1.WorkspaceElasticQueueSpec) *v1.WorkspaceElasticQueueSpec {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def.DeepCopy()
	}
	out := dst.DeepCopy()
	out.Enabled = boolOr(out.Enabled, def.Enabled)
	if len(out.BorrowLimitByFamily) == 0 && len(def.BorrowLimitByFamily) > 0 {
		out.BorrowLimitByFamily = make(map[string]int32, len(def.BorrowLimitByFamily))
		maps.Copy(out.BorrowLimitByFamily, def.BorrowLimitByFamily)
	}
	out.MaxExecutionTime = durationOr(out.MaxExecutionTime, def.MaxExecutionTime)
	return out
}

func mergeLifecycle(dst, def *v1.WorkspaceLifecycleSpec) *v1.WorkspaceLifecycleSpec {
	if def == nil {
		return dst
	}
	if dst == nil {
		return def.DeepCopy()
	}
	out := dst.DeepCopy()
	out.FreezeAccessOnExpiry = boolOr(out.FreezeAccessOnExpiry, def.FreezeAccessOnExpiry)
	out.GracePeriodAfterExpiry = durationOr(out.GracePeriodAfterExpiry, def.GracePeriodAfterExpiry)
	return out
}

func boolOr(explicit, def *bool) *bool {
	if explicit != nil {
		v := *explicit
		return &v
	}
	if def != nil {
		v := *def
		return &v
	}
	return nil
}

func int32Or(explicit, def *int32) *int32 {
	if explicit != nil {
		v := *explicit
		return &v
	}
	if def != nil {
		v := *def
		return &v
	}
	return nil
}

func quantityOr(explicit, def *resource.Quantity) *resource.Quantity {
	if explicit != nil {
		return copyQuantity(explicit)
	}
	if def != nil {
		return copyQuantity(def)
	}
	return nil
}

func durationOr(explicit, def *metav1.Duration) *metav1.Duration {
	if explicit != nil {
		v := explicit.DeepCopy()
		return v
	}
	if def != nil {
		return def.DeepCopy()
	}
	return nil
}

func copyQuantity(q *resource.Quantity) *resource.Quantity {
	v := q.DeepCopy()
	return &v
}
