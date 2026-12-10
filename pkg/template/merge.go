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

func mergeNetwork(dst v1.WorkspaceNetworkSpec, def *v1.WorkspaceNetworkSpec) v1.WorkspaceNetworkSpec {
	if def == nil {
		return dst
	}
	dst.IsolateCrossWorkspace = boolOr(dst.IsolateCrossWorkspace, def.IsolateCrossWorkspace)
	if len(dst.IngressAllowNamespaces) == 0 && len(def.IngressAllowNamespaces) > 0 {
		dst.IngressAllowNamespaces = slices.Clone(def.IngressAllowNamespaces)
	}
	if len(dst.EgressAllowNamespaces) == 0 && len(def.EgressAllowNamespaces) > 0 {
		dst.EgressAllowNamespaces = slices.Clone(def.EgressAllowNamespaces)
	}
	if dst.EgressMode == "" {
		dst.EgressMode = def.EgressMode
	}
	if len(dst.EgressAllowCIDRs) == 0 && len(def.EgressAllowCIDRs) > 0 {
		dst.EgressAllowCIDRs = slices.Clone(def.EgressAllowCIDRs)
	}
	if len(dst.EgressAllowDomains) == 0 && len(def.EgressAllowDomains) > 0 {
		dst.EgressAllowDomains = slices.Clone(def.EgressAllowDomains)
	}
	if len(dst.EgressDenyCIDRs) == 0 && len(def.EgressDenyCIDRs) > 0 {
		dst.EgressDenyCIDRs = slices.Clone(def.EgressDenyCIDRs)
	}
	if len(dst.EgressProfiles) == 0 && len(def.EgressProfiles) > 0 {
		dst.EgressProfiles = slices.Clone(def.EgressProfiles)
	}
	dst.InjectProxy = boolOr(dst.InjectProxy, def.InjectProxy)
	if dst.GatewayAccessMode == "" {
		dst.GatewayAccessMode = def.GatewayAccessMode
	}
	return dst
}

func mergeQuota(dst v1.WorkspaceQuota, def *v1.WorkspaceQuota) v1.WorkspaceQuota {
	if def == nil {
		return dst
	}
	if dst.MaxPods == 0 {
		dst.MaxPods = def.MaxPods
	}
	dst.MaxCPU = quantityOr(dst.MaxCPU, def.MaxCPU)
	dst.MaxMemory = quantityOr(dst.MaxMemory, def.MaxMemory)
	dst.MaxGPUs = int32Or(dst.MaxGPUs, def.MaxGPUs)
	dst.MaxStorage = quantityOr(dst.MaxStorage, def.MaxStorage)
	if len(dst.StorageClasses) == 0 && len(def.StorageClasses) > 0 {
		dst.StorageClasses = slices.Clone(def.StorageClasses)
	}
	dst.LimitRange = mergeLimitRange(dst.LimitRange, def.LimitRange)
	return dst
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
	out.OnDemandEnabled = boolOr(out.OnDemandEnabled, def.OnDemandEnabled)
	out.FairSharingWeight = int32Or(out.FairSharingWeight, def.FairSharingWeight)
	if out.Cohort == "" {
		out.Cohort = def.Cohort
	}
	out.MaxExecutionTime = durationOr(out.MaxExecutionTime, def.MaxExecutionTime)
	if len(out.Guarantees) == 0 && len(def.Guarantees) > 0 {
		out.Guarantees = slices.Clone(def.Guarantees)
	}
	out.Spot = mergeSpot(out.Spot, def.Spot)
	out.DefaultJobTTLSecondsAfterFinished = int32Or(
		out.DefaultJobTTLSecondsAfterFinished, def.DefaultJobTTLSecondsAfterFinished)
	if out.IdlePolicy == nil && def.IdlePolicy != nil {
		out.IdlePolicy = def.IdlePolicy.DeepCopy()
	}
	if len(out.Schedules) == 0 && len(def.Schedules) > 0 {
		out.Schedules = make([]v1.QuotaScheduleWindow, len(def.Schedules))
		for i := range def.Schedules {
			out.Schedules[i] = *def.Schedules[i].DeepCopy()
		}
	}
	if len(out.AdmissionChecks) == 0 && len(def.AdmissionChecks) > 0 {
		out.AdmissionChecks = slices.Clone(def.AdmissionChecks)
	}
	return out
}

func mergeSpot(dst, def *v1.WorkspaceSpotQuota) *v1.WorkspaceSpotQuota {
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
