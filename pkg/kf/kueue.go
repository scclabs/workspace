package kf

import (
	"fmt"
	"slices"
	"strings"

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
)

// FlavorQuota declares one ordered ResourceFlavor quota entry inside a projected ClusterQueue or Cohort.
type FlavorQuota struct {
	Name           string
	NominalGPU     int32
	BorrowLimitPtr *int32
	LendingLimit   *int32
}

// FlavorFungibilitySpec mirrors Kueue ClusterQueue.spec.flavorFungibility.
type FlavorFungibilitySpec struct {
	WhenCanBorrow  string
	WhenCanPreempt string
}

// AdmissionCheckRule configures one AdmissionCheck entry in admissionChecksStrategy.
type AdmissionCheckRule struct {
	Name      string
	OnFlavors []string
}

// ClusterQueueOptions configures Kueue ClusterQueue projection for one Workspace queue.
type ClusterQueueOptions struct {
	Workspace                  string
	Namespace                  string
	QueueName                  string
	Cohort                     string
	QueueClass                 string
	Flavors                    []FlavorQuota
	Suspend                    bool
	WithinClusterQueue         string
	ReclaimWithinCohort        string
	BorrowWithinCohortPolicy   string
	BorrowMaxPriorityThreshold *int32
	FlavorFungibility          *FlavorFungibilitySpec
	AdmissionChecks            []AdmissionCheckRule
	ExtraResources             []string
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

func mergedUncappedResources(extra []string) []uncappedResource {
	if len(extra) == 0 {
		return baseUncappedResources
	}
	seen := map[string]bool{
		string(instancetype.ResourceGPU): true,
	}
	out := make([]uncappedResource, 0, len(baseUncappedResources)+len(extra))
	for _, u := range baseUncappedResources {
		seen[u.name] = true
		out = append(out, u)
	}
	var added []string
	for _, name := range extra {
		name = strings.TrimSpace(name)
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		added = append(added, name)
	}
	slices.Sort(added)
	for _, name := range added {
		out = append(out, uncappedResource{name: name, quota: "1000000"})
	}
	return out
}

func coveredResourcesList(extra []string) []any {
	uncapped := mergedUncappedResources(extra)
	covered := make([]any, 0, 1+len(uncapped))
	covered = append(covered, string(instancetype.ResourceGPU))
	for _, u := range uncapped {
		covered = append(covered, u.name)
	}
	return covered
}

func buildFlavorObjects(flavors []FlavorQuota, extra []string, includeLimits bool) []any {
	uncapped := mergedUncappedResources(extra)
	out := make([]any, 0, len(flavors))
	for _, fq := range flavors {
		nom := max(fq.NominalGPU, 0)
		gpuQuota := map[string]any{
			naming.KeyName:  string(instancetype.ResourceGPU),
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
		resources := make([]any, 0, 1+len(uncapped))
		resources = append(resources, gpuQuota)
		for _, u := range uncapped {
			resources = append(resources, map[string]any{
				naming.KeyName:  u.name,
				keyNominalQuota: u.quota,
			})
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

// RootCohort builds the cluster-wide Kueue Cohort carrying elastic and tidal capacity.
func RootCohort(name string, flavors []FlavorQuota, extraResources ...string) *unstructured.Unstructured {
	spec := map[string]any{}
	if len(flavors) > 0 {
		spec[keyResourceGroups] = []any{map[string]any{
			keyCoveredResources: coveredResourcesList(extraResources),
			keyFlavors:          buildFlavorObjects(flavors, extraResources, false),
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

// ClusterQueue builds a Kueue ClusterQueue from ClusterQueueOptions.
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

	labels := map[string]any{
		naming.LabelManagedBy: naming.ManagedBy,
		naming.LabelWorkspace: opts.Workspace,
	}
	if opts.QueueClass != "" {
		labels[naming.LabelQueueClass] = opts.QueueClass
	}
	metaObj := map[string]any{
		naming.KeyName:   naming.QueueClusterQueue(opts.Namespace, opts.QueueName),
		naming.KeyLabels: labels,
	}
	if opts.QueueName != "" {
		metaObj["annotations"] = map[string]any{naming.AnnotationQueue: opts.QueueName}
	}
	if len(opts.OwnerReferences) > 0 {
		metaObj["ownerReferences"] = opts.OwnerReferences
	}

	spec := map[string]any{
		keyNamespaceSelector: map[string]any{
			keyMatchLabels: map[string]any{naming.LabelWorkspace: opts.Workspace},
		},
		keyResourceGroups: []any{map[string]any{
			keyCoveredResources: coveredResourcesList(opts.ExtraResources),
			keyFlavors:          buildFlavorObjects(opts.Flavors, opts.ExtraResources, true),
		}},
		keyQueueingStrategy: "BestEffortFIFO",
		keyPreemption: map[string]any{
			keyWithinClusterQueue:  withinCQ,
			keyReclaimWithinCohort: reclaim,
			keyBorrowWithinCohort:  borrowObj,
		},
	}
	if opts.FlavorFungibility != nil {
		ff := map[string]any{}
		if opts.FlavorFungibility.WhenCanBorrow != "" {
			ff["whenCanBorrow"] = opts.FlavorFungibility.WhenCanBorrow
		}
		if opts.FlavorFungibility.WhenCanPreempt != "" {
			ff["whenCanPreempt"] = opts.FlavorFungibility.WhenCanPreempt
		}
		if len(ff) > 0 {
			spec["flavorFungibility"] = ff
		}
	}
	if len(opts.AdmissionChecks) > 0 {
		rules := make([]any, 0, len(opts.AdmissionChecks))
		for _, ac := range opts.AdmissionChecks {
			if ac.Name == "" {
				continue
			}
			rule := map[string]any{naming.KeyName: ac.Name}
			if len(ac.OnFlavors) > 0 {
				onFlavors := make([]any, 0, len(ac.OnFlavors))
				for _, fn := range ac.OnFlavors {
					onFlavors = append(onFlavors, fn)
				}
				rule["onFlavors"] = onFlavors
			}
			rules = append(rules, rule)
		}
		if len(rules) > 0 {
			spec["admissionChecksStrategy"] = map[string]any{
				"admissionChecks": rules,
			}
		}
	}
	if opts.Cohort != "" {
		spec["cohortName"] = opts.Cohort
	}
	if opts.Suspend {
		spec["stopPolicy"] = "Hold"
	}

	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: metaObj,
		naming.KeySpec:     spec,
	}}
	u.SetGroupVersionKind(ClusterQueueGVK)
	return u
}

// LocalQueue builds a namespace-scoped Kueue LocalQueue pointing at the queue's ClusterQueue.
func LocalQueue(
	workspace, namespace, name string,
	ownerRefs []any,
) *unstructured.Unstructured {
	metaObj := map[string]any{
		naming.KeyName:      name,
		naming.KeyNamespace: namespace,
		naming.KeyLabels: map[string]any{
			naming.LabelManagedBy: naming.ManagedBy,
			naming.LabelWorkspace: workspace,
		},
	}
	if len(ownerRefs) > 0 {
		metaObj["ownerReferences"] = ownerRefs
	}
	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: metaObj,
		naming.KeySpec: map[string]any{
			keyClusterQueue: naming.QueueClusterQueue(namespace, name),
		},
	}}
	u.SetGroupVersionKind(LocalQueueGVK)
	return u
}

// QueueState projects a ClusterQueue stopPolicy onto QueueStatus.State.
func QueueState(stopPolicy string) string {
	if stopPolicy == "Hold" || stopPolicy == "HoldAndDrain" {
		return queueStateSuspended
	}
	return queueStateOpen
}

func parseUnstructuredGPUQty(raw any) int32 {
	switch v := raw.(type) {
	case int64:
		return int32(v)
	case float64:
		return int32(v)
	case string:
		if q, err := resource.ParseQuantity(v); err == nil {
			return int32(q.Value())
		}
	default:
		if q, err := resource.ParseQuantity(fmt.Sprint(v)); err == nil {
			return int32(q.Value())
		}
	}
	return 0
}

// ExtractClusterQueueFlavorUsage returns active GPU allocations or reservations keyed
// by Kueue ResourceFlavor name from a live ClusterQueue unstructured status map.
func ExtractClusterQueueFlavorUsage(cq *unstructured.Unstructured) map[string]int32 {
	if cq == nil {
		return nil
	}
	for _, field := range []string{"flavorsUsage", "flavorsReservation"} {
		flavors, found, _ := unstructured.NestedSlice(cq.Object, naming.KeyStatus, field)
		if !found || len(flavors) == 0 {
			continue
		}
		byFlavor := map[string]int32{}
		var total int32
		for _, f := range flavors {
			fm, ok := f.(map[string]any)
			if !ok {
				continue
			}
			flavorName := strings.TrimSpace(fmt.Sprint(fm[naming.KeyName]))
			if fm[naming.KeyName] == nil {
				flavorName = ""
			}
			resList, _, _ := unstructured.NestedSlice(fm, keyResources)
			var fSum int32
			for _, r := range resList {
				rm, ok := r.(map[string]any)
				if !ok || rm[naming.KeyName] != string(instancetype.ResourceGPU) {
					continue
				}
				fSum += parseUnstructuredGPUQty(rm["total"])
			}
			if fSum > 0 {
				total += fSum
				if flavorName != "" {
					byFlavor[flavorName] += fSum
				}
			}
		}
		if total > 0 {
			return byFlavor
		}
	}
	return nil
}
