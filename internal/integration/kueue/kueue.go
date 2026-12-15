package kueue

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
)

const (
	policyNever            = "Never"
	policyLowerPriority    = "LowerPriority"
	queueStateOpen         = "Open"
	queueStateSuspended    = "Suspended"
	valueTrue              = "true"
	keyClusterQueue        = "clusterQueue"
	keyCoveredResources    = "coveredResources"
	keyFlavors             = "flavors"
	keyResources           = "resources"
	keyNominalQuota        = "nominalQuota"
	keyBorrowingLimit      = "borrowingLimit"
	keyLendingLimit        = "lendingLimit"
	keyNamespaceSelector   = "namespaceSelector"
	keyMatchLabels         = "matchLabels"
	keyQueueingStrategy    = "queueingStrategy"
	keyPreemption          = "preemption"
	keyWithinClusterQueue  = "withinClusterQueue"
	keyReclaimWithinCohort = "reclaimWithinCohort"
	keyBorrowWithinCohort  = "borrowWithinCohort"
	keyResourceGroups      = "resourceGroups"
	keyFairSharing         = "fairSharing"
	keyWeight              = "weight"
	keyParentName          = "parentName"
	keyTopologyName        = "topologyName"
	keyLevels              = "levels"
	keyNodeLabel           = "nodeLabel"
	keyStopPolicy          = "stopPolicy"
	keyCohortName          = "cohortName"
)

// FlavorQuota declares one ordered ResourceFlavor quota entry inside a projected ClusterQueue or Cohort.
type FlavorQuota struct {
	Name           string
	GPUResource    string
	NominalGPU     int32
	BorrowLimitPtr *int32
	LendingLimit   *int32
	// Optional real CPU/memory quota overrides (when empty, defaults to uncapped sentinel).
	NominalCPU     string
	NominalMemory  string
	BorrowCPULimit *string
	BorrowMemLimit *string
}

func (fq FlavorQuota) effectiveGPUResource() string {
	if r := strings.TrimSpace(fq.GPUResource); r != "" {
		return r
	}
	return string(instancetype.ResourceGPU)
}

// ClusterQueueOptions configures Kueue ClusterQueue projection for one Workspace queue lane
// or a cohort-shared elastic ClusterQueue.
type ClusterQueueOptions struct {
	Name                       string
	Namespace                  string
	QueueName                  string
	Cohort                     string
	QueueClass                 string
	ShardLabel                 string
	Shared                     bool
	QueueingStrategy           string
	Flavors                    []FlavorQuota
	Suspend                    bool
	StopPolicy                 string
	FairSharingWeight          *int32
	WithinClusterQueue         string
	ReclaimWithinCohort        string
	BorrowWithinCohortPolicy   string
	BorrowMaxPriorityThreshold *int32
	ExtraResources             []string
	GPUResources               []string
	OwnerReferences            []any
}

type uncappedResource struct {
	name  string
	quota string
}

var baseUncappedResources = []uncappedResource{
	{string(instancetype.ResourceRDMA), "1000000"},
	{"cpu", "1000000"},
	{"memory", "1Ei"},
	{"ephemeral-storage", "1Ei"},
}

type resourceLayout struct {
	managedGPUs []string
	uncapped    []uncappedResource
}

func resolveResourceLayout(flavors []FlavorQuota, gpuResources, extra []string) resourceLayout {
	defaultGPU := string(instancetype.ResourceGPU)
	seen := make(map[string]bool, 1+len(baseUncappedResources)+len(gpuResources)+len(extra))
	seen[defaultGPU] = true
	var otherGPUs []string
	addManagedGPU := func(raw string) {
		res := strings.TrimSpace(raw)
		if res == "" || seen[res] {
			return
		}
		seen[res] = true
		otherGPUs = append(otherGPUs, res)
	}
	for _, fq := range flavors {
		if r := strings.TrimSpace(fq.GPUResource); r != "" {
			addManagedGPU(r)
		}
	}
	for _, raw := range gpuResources {
		res := strings.TrimSpace(raw)
		if res == "" || seen[res] || instancetype.IsMIGResourceName(corev1.ResourceName(res)) {
			continue
		}
		addManagedGPU(res)
	}
	for _, raw := range extra {
		res := strings.TrimSpace(raw)
		if res == "" || seen[res] {
			continue
		}
		rn := corev1.ResourceName(res)
		if instancetype.IsGPUResourceName(rn) && !instancetype.IsMIGResourceName(rn) {
			addManagedGPU(res)
		}
	}
	slices.Sort(otherGPUs)
	managedGPUs := make([]string, 0, 1+len(otherGPUs))
	managedGPUs = append(managedGPUs, defaultGPU)
	managedGPUs = append(managedGPUs, otherGPUs...)

	uncapped := make([]uncappedResource, 0, len(baseUncappedResources)+len(gpuResources)+len(extra))
	for _, u := range baseUncappedResources {
		if seen[u.name] {
			continue
		}
		seen[u.name] = true
		uncapped = append(uncapped, u)
	}
	var added []string
	addExtra := func(raw string) {
		name := strings.TrimSpace(raw)
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		added = append(added, name)
	}
	for _, raw := range gpuResources {
		addExtra(raw)
	}
	for _, raw := range extra {
		addExtra(raw)
	}
	slices.Sort(added)
	for _, name := range added {
		uncapped = append(uncapped, uncappedResource{name: name, quota: "1000000"})
	}

	return resourceLayout{
		managedGPUs: managedGPUs,
		uncapped:    uncapped,
	}
}

func coveredResourcesList(layout resourceLayout) []any {
	covered := make([]any, 0, len(layout.managedGPUs)+len(layout.uncapped))
	for _, g := range layout.managedGPUs {
		covered = append(covered, g)
	}
	for _, u := range layout.uncapped {
		covered = append(covered, u.name)
	}
	return covered
}

func buildFlavorObjects(flavors []FlavorQuota, layout resourceLayout, includeLimits bool) []any {
	out := make([]any, 0, len(flavors))
	for _, fq := range flavors {
		primaryGPU := fq.effectiveGPUResource()
		nom := max(fq.NominalGPU, 0)
		resources := make([]any, 0, len(layout.managedGPUs)+len(layout.uncapped))
		for _, gpuRes := range layout.managedGPUs {
			if gpuRes == primaryGPU {
				gpuQuota := map[string]any{
					naming.KeyName:  gpuRes,
					keyNominalQuota: int64(nom),
				}
				if includeLimits {
					if fq.BorrowLimitPtr != nil && *fq.BorrowLimitPtr >= 0 {
						gpuQuota[keyBorrowingLimit] = int64(*fq.BorrowLimitPtr)
					}
					if fq.LendingLimit != nil && *fq.LendingLimit >= 0 {
						gpuQuota[keyLendingLimit] = int64(*fq.LendingLimit)
					}
				}
				resources = append(resources, gpuQuota)
				continue
			}
			otherQuota := map[string]any{
				naming.KeyName:  gpuRes,
				keyNominalQuota: int64(0),
			}
			if includeLimits {
				otherQuota[keyBorrowingLimit] = int64(0)
			}
			resources = append(resources, otherQuota)
		}
		for _, u := range layout.uncapped {
			resObj := map[string]any{
				naming.KeyName:  u.name,
				keyNominalQuota: u.quota,
			}
			switch u.name {
			case "cpu":
				if fq.NominalCPU != "" {
					resObj[keyNominalQuota] = fq.NominalCPU
				}
				if includeLimits && fq.BorrowCPULimit != nil {
					resObj[keyBorrowingLimit] = *fq.BorrowCPULimit
				}
			case "memory":
				if fq.NominalMemory != "" {
					resObj[keyNominalQuota] = fq.NominalMemory
				}
				if includeLimits && fq.BorrowMemLimit != nil {
					resObj[keyBorrowingLimit] = *fq.BorrowMemLimit
				}
			}
			resources = append(resources, resObj)
		}
		out = append(out, map[string]any{
			naming.KeyName: fq.Name,
			keyResources:   resources,
		})
	}
	return out
}

// ResourceFlavorWithTaints builds a Kueue ResourceFlavor with nodeLabels and matching nodeTaints/tolerations.
func ResourceFlavorWithTaints(
	flavorName, poolName string,
	nodeLabels map[string]string,
	taints []v1.ResourcePoolTaint,
) *unstructured.Unstructured {
	return ResourceFlavorWithTopology(flavorName, poolName, nodeLabels, taints, "")
}

// ResourceFlavorWithTopology builds a Kueue ResourceFlavor with nodeLabels, matching
// nodeTaints/tolerations, and an optional Topology-Aware Scheduling topologyName.
func ResourceFlavorWithTopology(
	flavorName, poolName string,
	nodeLabels map[string]string,
	taints []v1.ResourcePoolTaint,
	topologyName string,
) *unstructured.Unstructured {
	labels := map[string]any{
		naming.LabelManagedBy: naming.ManagedBy,
	}
	if poolName != "" {
		labels[naming.LabelPool] = poolName
	}
	spec := map[string]any{}
	if len(nodeLabels) > 0 {
		nl := make(map[string]any, len(nodeLabels))
		for k, v := range nodeLabels {
			nl[k] = v
		}
		spec["nodeLabels"] = nl
	}
	if len(taints) > 0 {
		nt := make([]any, 0, len(taints))
		tols := make([]any, 0, len(taints))
		for _, t := range taints {
			eff := t.Effect
			if eff == "" {
				eff = "NoSchedule"
			}
			entry := map[string]any{
				"key":    t.Key,
				"effect": eff,
			}
			tol := map[string]any{
				"key":    t.Key,
				"effect": eff,
			}
			if t.Value != "" {
				entry["value"] = t.Value
				tol["operator"] = "Equal"
				tol["value"] = t.Value
			} else {
				tol["operator"] = "Exists"
			}
			nt = append(nt, entry)
			tols = append(tols, tol)
		}
		spec["nodeTaints"] = nt
		spec["tolerations"] = tols
	}
	if topo := strings.TrimSpace(topologyName); topo != "" {
		spec[keyTopologyName] = topo
	}
	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: map[string]any{
			naming.KeyName:   flavorName,
			naming.KeyLabels: labels,
		},
		naming.KeySpec: spec,
	}}
	u.SetGroupVersionKind(ResourceFlavorGVK)
	return u
}

// Topology builds a Kueue v1beta2 Topology CR for Topology-Aware Scheduling.
func Topology(name string, levels []string) *unstructured.Unstructured {
	levelObjs := make([]any, 0, len(levels))
	for _, lvl := range levels {
		lvl = strings.TrimSpace(lvl)
		if lvl == "" {
			continue
		}
		levelObjs = append(levelObjs, map[string]any{
			keyNodeLabel: lvl,
		})
	}
	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: map[string]any{
			naming.KeyName: name,
			naming.KeyLabels: map[string]any{
				naming.LabelManagedBy: naming.ManagedBy,
			},
		},
		naming.KeySpec: map[string]any{
			keyLevels: levelObjs,
		},
	}}
	u.SetGroupVersionKind(TopologyGVK)
	return u
}

// RootCohort builds the cluster-wide Kueue Cohort carrying elastic capacity.
func RootCohort(name string, flavors []FlavorQuota, extraResources ...string) *unstructured.Unstructured {
	return RootCohortWithResources(name, flavors, nil, extraResources)
}

// RootCohortWithResources builds the cluster-wide Kueue Cohort carrying elastic capacity
// with explicit multi-vendor GPU and extra (RDMA/MIG) resource coverage.
func RootCohortWithResources(
	name string,
	flavors []FlavorQuota,
	gpuResources []string,
	extraResources []string,
) *unstructured.Unstructured {
	spec := map[string]any{
		keyResourceGroups: []any{},
	}
	if len(flavors) > 0 {
		layout := resolveResourceLayout(flavors, gpuResources, extraResources)
		spec[keyResourceGroups] = []any{map[string]any{
			keyCoveredResources: coveredResourcesList(layout),
			keyFlavors:          buildFlavorObjects(flavors, layout, false),
		}}
	}
	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: map[string]any{
			naming.KeyName: name,
			naming.KeyLabels: map[string]any{
				naming.LabelManagedBy: naming.ManagedBy,
			},
		},
		naming.KeySpec: spec,
	}}
	u.SetGroupVersionKind(CohortGVK)
	return u
}

// DepartmentCohort builds an intermediate department Kueue Cohort parented under parentName.
func DepartmentCohort(name, parentName string, fairSharingWeight *int32) *unstructured.Unstructured {
	spec := map[string]any{}
	if parentName != "" {
		spec[keyParentName] = parentName
	}
	if fairSharingWeight != nil && *fairSharingWeight > 0 {
		spec[keyFairSharing] = map[string]any{
			keyWeight: strconv.Itoa(int(*fairSharingWeight)),
		}
	}
	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: map[string]any{
			naming.KeyName: name,
			naming.KeyLabels: map[string]any{
				naming.LabelManagedBy:     naming.ManagedBy,
				naming.LabelCohortManaged: valueTrue,
			},
		},
		naming.KeySpec: spec,
	}}
	u.SetGroupVersionKind(CohortGVK)
	return u
}

// WorkloadPriorityClass builds a Kueue v1beta2 WorkloadPriorityClass decoupling
// Kueue queueing/preemption priority from Kubernetes Pod PriorityClasses.
func WorkloadPriorityClass(name, description string, value int32) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: map[string]any{
			naming.KeyName: name,
			naming.KeyLabels: map[string]any{
				naming.LabelManagedBy: naming.ManagedBy,
			},
		},
		"value":       int64(value),
		"description": description,
	}}
	u.SetGroupVersionKind(WorkloadPriorityClassGVK)
	return u
}

// ClusterQueue builds a Kueue ClusterQueue targeting Namespace via kubernetes.io/metadata.name
// (or all kueue-managed namespaces when opts.Shared is true).
func ClusterQueue(opts ClusterQueueOptions) *unstructured.Unstructured {
	withinCQ := opts.WithinClusterQueue
	if withinCQ == "" {
		withinCQ = policyLowerPriority
	}
	reclaim := opts.ReclaimWithinCohort
	if reclaim == "" {
		reclaim = "Any"
	}
	borrowPolicy := opts.BorrowWithinCohortPolicy
	if borrowPolicy == "" {
		borrowPolicy = policyLowerPriority
	}
	borrowObj := map[string]any{
		"policy": borrowPolicy,
	}
	if opts.BorrowMaxPriorityThreshold != nil && borrowPolicy != policyNever {
		borrowObj["maxPriorityThreshold"] = int64(*opts.BorrowMaxPriorityThreshold)
	}

	cqName := strings.TrimSpace(opts.Name)
	if cqName == "" {
		cqName = naming.QueueClusterQueue(opts.Namespace, opts.QueueName)
	}

	labels := map[string]any{
		naming.LabelManagedBy: naming.ManagedBy,
		naming.LabelOwnerKind: naming.OwnerKindWorkspace,
	}
	if opts.Shared {
		labels[naming.LabelSharedQueue] = valueTrue
	} else {
		labels[naming.LabelQueueNamespace] = opts.Namespace
		if opts.ShardLabel != "" {
			labels[naming.LabelShard] = opts.ShardLabel
		}
	}
	if opts.QueueClass != "" {
		labels[naming.LabelQueueClass] = opts.QueueClass
	}
	metaObj := map[string]any{
		naming.KeyName:   cqName,
		naming.KeyLabels: labels,
	}
	if opts.QueueName != "" {
		metaObj["annotations"] = map[string]any{naming.AnnotationQueue: opts.QueueName}
	}
	if len(opts.OwnerReferences) > 0 {
		metaObj["ownerReferences"] = opts.OwnerReferences
	}

	queueingStrategy := strings.TrimSpace(opts.QueueingStrategy)
	if queueingStrategy == "" {
		queueingStrategy = naming.QueueingStrategyBestEffortFIFO
	}

	nsSelector := map[string]any{
		keyMatchLabels: map[string]any{corev1.LabelMetadataName: opts.Namespace},
	}
	if opts.Shared {
		nsSelector = map[string]any{
			keyMatchLabels: map[string]any{naming.LabelKueueManaged: valueTrue},
		}
	}

	layout := resolveResourceLayout(opts.Flavors, opts.GPUResources, opts.ExtraResources)
	spec := map[string]any{
		keyNamespaceSelector: nsSelector,
		keyResourceGroups: []any{map[string]any{
			keyCoveredResources: coveredResourcesList(layout),
			keyFlavors:          buildFlavorObjects(opts.Flavors, layout, true),
		}},
		keyQueueingStrategy: queueingStrategy,
		keyPreemption: map[string]any{
			keyWithinClusterQueue:  withinCQ,
			keyReclaimWithinCohort: reclaim,
			keyBorrowWithinCohort:  borrowObj,
		},
	}
	if opts.Cohort != "" {
		spec[keyCohortName] = opts.Cohort
	}
	if opts.FairSharingWeight != nil && *opts.FairSharingWeight > 0 {
		spec[keyFairSharing] = map[string]any{
			keyWeight: strconv.Itoa(int(*opts.FairSharingWeight)),
		}
	}
	if opts.Suspend {
		stopPolicy := string(v1.SuspendPolicyHold)
		if opts.StopPolicy == string(v1.SuspendPolicyHoldAndDrain) {
			stopPolicy = string(v1.SuspendPolicyHoldAndDrain)
		}
		spec[keyStopPolicy] = stopPolicy
	}

	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: metaObj,
		naming.KeySpec:     spec,
	}}
	u.SetGroupVersionKind(ClusterQueueGVK)
	return u
}

// LocalQueueOptions configures namespace-scoped Kueue LocalQueue projection,
// including in-place stopPolicy enforcement (None / Hold / HoldAndDrain) so
// Workspaces bound to shared ClusterQueues suspend cleanly without recreating
// their LocalQueue or churning throwaway ClusterQueues.
type LocalQueueOptions struct {
	Namespace       string
	Name            string
	ClusterQueue    string
	ShardLabel      string
	Suspend         bool
	StopPolicy      string
	OwnerReferences []any
}

// LocalQueue builds a namespace-scoped Kueue LocalQueue pointing at the queue's ClusterQueue.
func LocalQueue(
	namespace, name string,
	ownerRefs []any,
) *unstructured.Unstructured {
	return LocalQueueForClusterQueue(namespace, name, naming.QueueClusterQueue(namespace, name), ownerRefs)
}

// LocalQueueForClusterQueue builds a namespace-scoped Kueue LocalQueue pointing at clusterQueue.
func LocalQueueForClusterQueue(
	namespace, name, clusterQueue string,
	ownerRefs []any,
	shardLabel ...string,
) *unstructured.Unstructured {
	shard := ""
	if len(shardLabel) > 0 {
		shard = shardLabel[0]
	}
	return LocalQueueWithOptions(LocalQueueOptions{
		Namespace:       namespace,
		Name:            name,
		ClusterQueue:    clusterQueue,
		ShardLabel:      shard,
		OwnerReferences: ownerRefs,
	})
}

// LocalQueueWithOptions builds a namespace-scoped Kueue LocalQueue with explicit
// stopPolicy support.
func LocalQueueWithOptions(opts LocalQueueOptions) *unstructured.Unstructured {
	labels := map[string]any{
		naming.LabelManagedBy:      naming.ManagedBy,
		naming.LabelOwnerKind:      naming.OwnerKindWorkspace,
		naming.LabelQueueNamespace: opts.Namespace,
	}
	if opts.ShardLabel != "" {
		labels[naming.LabelShard] = opts.ShardLabel
	}
	metaObj := map[string]any{
		naming.KeyName:      opts.Name,
		naming.KeyNamespace: opts.Namespace,
		naming.KeyLabels:    labels,
	}
	if len(opts.OwnerReferences) > 0 {
		metaObj["ownerReferences"] = opts.OwnerReferences
	}
	stopPolicy := "None"
	if opts.Suspend {
		stopPolicy = string(v1.SuspendPolicyHold)
		if opts.StopPolicy == string(v1.SuspendPolicyHoldAndDrain) {
			stopPolicy = string(v1.SuspendPolicyHoldAndDrain)
		}
	}
	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: metaObj,
		naming.KeySpec: map[string]any{
			keyClusterQueue: opts.ClusterQueue,
			keyStopPolicy:   stopPolicy,
		},
	}}
	u.SetGroupVersionKind(LocalQueueGVK)
	return u
}

// QueueState projects a ClusterQueue stopPolicy onto QueueStatus.State.
func QueueState(stopPolicy string) string {
	if stopPolicy == string(v1.SuspendPolicyHold) || stopPolicy == string(v1.SuspendPolicyHoldAndDrain) {
		return queueStateSuspended
	}
	return queueStateOpen
}

func asTrimmedString(raw any) string {
	if raw == nil {
		return ""
	}
	if s, ok := raw.(string); ok {
		return strings.TrimSpace(s)
	}
	return strings.TrimSpace(fmt.Sprint(raw))
}

func clampInt32(v int64) int32 {
	if v <= 0 {
		return 0
	}
	if v > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(v)
}

func parseUnstructuredGPUQty(raw any) int32 {
	switch v := raw.(type) {
	case int64:
		return clampInt32(v)
	case float64:
		if math.IsNaN(v) || v <= 0 {
			return 0
		}
		if v >= math.MaxInt32 {
			return math.MaxInt32
		}
		return int32(v)
	case string:
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return clampInt32(n)
		}
		if q, err := resource.ParseQuantity(v); err == nil {
			return clampInt32(q.Value())
		}
	default:
		if q, err := resource.ParseQuantity(fmt.Sprint(v)); err == nil {
			return clampInt32(q.Value())
		}
	}
	return 0
}

// ExtractClusterQueueFlavorUsage returns active GPU allocations or reservations keyed
// by Kueue ResourceFlavor name from a live ClusterQueue unstructured status map.
func ExtractClusterQueueFlavorUsage(cq *unstructured.Unstructured) map[string]int32 {
	return ExtractClusterQueueFlavorUsageWithGPU(cq)
}

func saturatingAddInt32(a, b int32) int32 {
	sum := int64(a) + int64(b)
	if sum <= 0 {
		return 0
	}
	if sum > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(sum)
}

var usageStatusFields = [2]string{"flavorsUsage", "flavorsReservation"}

// ExtractClusterQueueFlavorUsageWithGPU returns active GPU allocations or reservations keyed
// by Kueue ResourceFlavor name, taking the per-flavor maximum across flavorsUsage and
// flavorsReservation so admitted-but-starting workloads are never under-reported.
func ExtractClusterQueueFlavorUsageWithGPU(cq *unstructured.Unstructured, extraGPUs ...string) map[string]int32 {
	if cq == nil {
		return nil
	}
	statusObj, _ := cq.Object[naming.KeyStatus].(map[string]any)
	if len(statusObj) == 0 {
		return nil
	}
	var merged map[string]int32
	for _, field := range usageStatusFields {
		flavors, _ := statusObj[field].([]any)
		if len(flavors) == 0 {
			continue
		}
		var fieldTotals map[string]int32
		for _, f := range flavors {
			fm, ok := f.(map[string]any)
			if !ok {
				continue
			}
			flavorName := asTrimmedString(fm[naming.KeyName])
			if flavorName == "" {
				continue
			}
			resList, _ := fm[keyResources].([]any)
			var fSum int32
			for _, r := range resList {
				rm, ok := r.(map[string]any)
				if !ok || rm[naming.KeyName] == nil {
					continue
				}
				resName := corev1.ResourceName(asTrimmedString(rm[naming.KeyName]))
				if !instancetype.IsGPUResourceNameWithExtra(resName, extraGPUs) &&
					!instancetype.IsMIGResourceName(resName) {
					continue
				}
				fSum = saturatingAddInt32(fSum, parseUnstructuredGPUQty(rm["total"]))
			}
			if fSum > 0 {
				if fieldTotals == nil {
					fieldTotals = make(map[string]int32, len(flavors))
				}
				fieldTotals[flavorName] = saturatingAddInt32(fieldTotals[flavorName], fSum)
			}
		}
		for flavorName, count := range fieldTotals {
			if merged == nil {
				merged = make(map[string]int32, len(fieldTotals))
			}
			if count > merged[flavorName] {
				merged[flavorName] = count
			}
		}
	}
	return merged
}
