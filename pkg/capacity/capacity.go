// Package capacity implements pure, cluster-free N+1 hot-spare accounting,
// capacity safety invariant evaluation, and Kueue ClusterQueue/LocalQueue
// derivation for NamespaceQueue configurations.
package capacity

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	valueTrue       = "true"
	valueFalse      = "false"
	queueClassOD    = "OnDemand"
	queueClassSpot  = "Spot"
	policyNever     = "Never"
	policyLowerPrio = "LowerPriority"
	policyAny       = "Any"
)

// ErrNoQueuesEnabled is returned when both ondemand and spot queues are disabled.
var ErrNoQueuesEnabled = errors.New("at least one of ondemand or spot queue must be enabled")

// ClusterCapacityOptions configures N+1 hot-spare defaults, platform compute
// settings, and multi-vendor GPU resources for cluster-level capacity projection
// onto the internal root Kueue Cohort (root-gpu-pool).
type ClusterCapacityOptions struct {
	DefaultHotSpareNodes int32
	ComputeConfig        platform.ComputeConfig
	GPUResources         []string
}

// FlavorStatus summarizes the observed physical capacity, hot-spare buffer,
// namespace reservations, and shared cohort headroom of one Kueue ResourceFlavor.
type FlavorStatus struct {
	Flavor                string
	GPUModel              string
	GPUResource           string
	RDMA                  bool
	HealthyNodes          int32
	SchedulableGPUs       int32
	HotSpareGPUs          int32
	ReservedWorkspaceGPUs int32
	EffectiveCohortGPUs   int32
	SellableGuaranteeGPUs int32
	DegradedShortfallGPUs int32
}

// FlavorProjection holds the Kueue ResourceFlavor metadata and Cohort quota derived
// for one (gpuModel, rdma) hardware family.
type FlavorProjection struct {
	Name                string
	GPUModel            string
	GPUResource         string
	RDMA                bool
	NodeLabels          map[string]string
	Taints              []v1.ResourcePoolTaint
	TopologyName        string
	TopologyLevels      []string
	EffectiveCohortGPUs int32
	OwningPool          *v1.ResourcePool
}

// ClusterCapacityResult is the deterministic capacity computation output for
// the cluster's internal root Kueue Cohort (root-gpu-pool).
type ClusterCapacityResult struct {
	Phase         string
	InvariantHeld bool
	Reason        string
	Message       string
	Flavors       []FlavorStatus
	Projections   []FlavorProjection
}

// NamespaceQueueLane describes one Kueue ClusterQueue + LocalQueue pair projected for a NamespaceQueue.
type NamespaceQueueLane struct {
	Name                       string
	DisplayName                string
	QueueClass                 string // "OnDemand" | "Spot"
	Cohort                     string
	DepartmentCohort           string
	FairSharingWeight          *int32
	StopPolicy                 string
	WithinClusterQueue         string
	ReclaimWithinCohort        string
	BorrowWithinCohortPolicy   string
	BorrowMaxPriorityThreshold *int32
	Flavors                    []kf.FlavorQuota
}

type familyKey struct {
	gpuModel string
	rdma     bool
}

type familyAcc struct {
	healthyNodes   int32
	schedGPUs      int32
	maxGPUPerNode  int32
	reservedGPUs   int32
	hotSpareNodes  int32
	hasHotSpare    bool
	gpuResource    string
	taints         []v1.ResourcePoolTaint
	topologyName   string
	topologyLevels []string
	owningPool     *v1.ResourcePool
}

type poolIndex struct {
	byName   map[string]*v1.ResourcePool
	matchers []poolMatcher
}

type poolMatcher struct {
	pool *v1.ResourcePool
	sel  labels.Selector
}

func compilePoolIndex(pools []v1.ResourcePool) poolIndex {
	idx := poolIndex{
		byName:   make(map[string]*v1.ResourcePool, len(pools)),
		matchers: make([]poolMatcher, len(pools)),
	}
	for i := range pools {
		p := &pools[i]
		idx.byName[p.Name] = p
		var sel labels.Selector
		if len(p.Spec.NodeSelector) > 0 {
			sel = labels.SelectorFromSet(p.Spec.NodeSelector)
		}
		idx.matchers[i] = poolMatcher{pool: p, sel: sel}
	}
	slices.SortFunc(idx.matchers, func(a, b poolMatcher) int {
		return strings.Compare(a.pool.Name, b.pool.Name)
	})
	return idx
}

// EffectiveOnDemandEnabled reports whether nq has an active ondemand queue under computeCfg.
func EffectiveOnDemandEnabled(nq *v1.NamespaceQueue, computeCfg platform.ComputeConfig) bool {
	if nq != nil && nq.Spec.OnDemandEnabled != nil {
		return *nq.Spec.OnDemandEnabled
	}
	return computeCfg.EffectiveOnDemandEnabled()
}

// ComputeClusterCapacity evaluates N+1 hot spares, the capacity safety invariant,
// and shared elastic headroom across all compute Nodes, ResourcePools, and NamespaceQueues.
func ComputeClusterCapacity(
	opts ClusterCapacityOptions,
	nodes []corev1.Node,
	pools []v1.ResourcePool,
	queues []v1.NamespaceQueue,
) ClusterCapacityResult {
	byFam := map[familyKey]*familyAcc{}
	getFam := func(k familyKey) *familyAcc {
		if acc, ok := byFam[k]; ok {
			return acc
		}
		acc := &familyAcc{}
		byFam[k] = acc
		return acc
	}

	pIdx := compilePoolIndex(pools)
	indexPools(pIdx, nodes, opts.GPUResources, getFam)
	scanHealthyNodes(nodes, pIdx, opts.GPUResources, getFam)
	aggregateQueueReservations(queues, opts.ComputeConfig, getFam)

	return buildClusterCapacityResult(opts, byFam)
}

func indexPools(
	pIdx poolIndex,
	nodes []corev1.Node,
	gpuResources []string,
	getFam func(familyKey) *familyAcc,
) {
	for _, m := range pIdx.matchers {
		p := m.pool
		k, ok := poolFamilyKeyWithSelector(p, m.sel, nodes, gpuResources)
		if !ok {
			continue
		}
		acc := getFam(k)
		if acc.owningPool == nil {
			acc.owningPool = p
		}
		if p.Spec.HotSpareNodes != nil {
			if !acc.hasHotSpare || *p.Spec.HotSpareNodes > acc.hotSpareNodes {
				acc.hotSpareNodes = *p.Spec.HotSpareNodes
				acc.hasHotSpare = true
			}
		}
		if len(p.Spec.Taints) > 0 {
			acc.taints = mergePoolTaints(acc.taints, p.Spec.Taints)
		}
		if len(p.Spec.TopologyLevels) > 0 && len(acc.topologyLevels) == 0 {
			acc.topologyLevels = append([]string(nil), p.Spec.TopologyLevels...)
			if tn := strings.TrimSpace(p.Spec.TopologyName); tn != "" {
				acc.topologyName = tn
			} else {
				acc.topologyName = naming.PoolTopologyName(p.Name)
			}
		} else if tn := strings.TrimSpace(p.Spec.TopologyName); tn != "" && acc.topologyName == "" {
			acc.topologyName = tn
		}
	}
}

func scanHealthyNodes(
	nodes []corev1.Node,
	pIdx poolIndex,
	gpuResources []string,
	getFam func(familyKey) *familyAcc,
) {
	for i := range nodes {
		n := &nodes[i]
		if !isHealthySchedulableNode(n) {
			continue
		}
		matchedPool := matchingPoolForNode(n, pIdx)
		if matchedPool == nil &&
			(n.Labels[naming.LabelPool] != "" || instancetype.NodeHasTaintKey(n, naming.TaintDedicatedPool)) {
			continue
		}
		gpuRes, gpus := instancetype.NodeGPUInfo(n, gpuResources...)
		gpuModel, rdma := nodeIdentityWithGPU(n, gpuResources)
		k := familyKey{gpuModel: gpuModel, rdma: rdma}
		acc := getFam(k)
		acc.healthyNodes++
		acc.schedGPUs += gpus
		if gpus > acc.maxGPUPerNode {
			acc.maxGPUPerNode = gpus
		}
		if gpuRes != "" && acc.gpuResource == "" {
			acc.gpuResource = string(gpuRes)
		}
	}
}

// IsInactiveQueueForReservations reports whether nq is terminating or permanently
// rejected so it should neither reserve cohort capacity nor sponsor department cohorts.
func IsInactiveQueueForReservations(nq *v1.NamespaceQueue) bool {
	if nq == nil || !nq.DeletionTimestamp.IsZero() {
		return true
	}
	cond := meta.FindStatusCondition(nq.Status.Conditions, v1.ConditionReady)
	if cond != nil && cond.Status == metav1.ConditionFalse {
		switch cond.Reason {
		case "ReservedNamespace", "NamespaceNotFound", "ManagedByWorkspace":
			return true
		}
	}
	return false
}

func aggregateQueueReservations(
	queues []v1.NamespaceQueue,
	computeCfg platform.ComputeConfig,
	getFam func(familyKey) *familyAcc,
) {
	for i := range queues {
		nq := &queues[i]
		if IsInactiveQueueForReservations(nq) || !EffectiveOnDemandEnabled(nq, computeCfg) {
			continue
		}
		for _, cq := range nq.Spec.Guarantees {
			gpuModel := normalizeGPUModel(cq.GPUModel)
			k := familyKey{gpuModel: gpuModel, rdma: cq.RDMA}
			acc := getFam(k)
			acc.reservedGPUs += cq.GuaranteedGPUs
		}
	}
}

func buildClusterCapacityResult(
	opts ClusterCapacityOptions,
	byFam map[familyKey]*familyAcc,
) ClusterCapacityResult {
	var (
		statuses      = make([]FlavorStatus, 0, len(byFam))
		projections   = make([]FlavorProjection, 0, len(byFam))
		invariantOK   = true
		anyDegraded   = false
		oversubNames  []string
		degradedNames []string
	)

	for _, k := range sortedFamilyKeys(byFam) {
		acc := byFam[k]
		flavorName := naming.FlavorName(k.gpuModel, k.rdma)

		hotSpareNodes := resolveHotSpareNodes(opts, acc, k)
		hotSpareGPUs := hotSpareNodes * acc.maxGPUPerNode
		if acc.maxGPUPerNode == 0 && k.gpuModel != naming.GPUModelCPU && acc.reservedGPUs > 0 {
			hotSpareGPUs = 0
		}
		usable := max(acc.schedGPUs-hotSpareGPUs, 0)

		var effectiveCohort, sellableGuarantee, shortfall int32
		switch {
		case usable >= acc.reservedGPUs:
			effectiveCohort = usable - acc.reservedGPUs
			sellableGuarantee = effectiveCohort
		case acc.schedGPUs >= acc.reservedGPUs:
			effectiveCohort = acc.schedGPUs - acc.reservedGPUs
			sellableGuarantee = 0
			shortfall = acc.reservedGPUs - usable
			anyDegraded = true
			degradedNames = append(degradedNames, flavorName)
		default:
			effectiveCohort = 0
			sellableGuarantee = 0
			shortfall = acc.reservedGPUs - acc.schedGPUs
			invariantOK = false
			anyDegraded = true
			oversubNames = append(oversubNames, flavorName)
		}

		topoName := acc.topologyName
		topoLevels := acc.topologyLevels
		if topoName == "" && len(topoLevels) == 0 &&
			k.gpuModel != naming.GPUModelCPU &&
			len(opts.ComputeConfig.DefaultTopologyLevels) > 0 {
			topoName = naming.DefaultClusterTopologyName
			topoLevels = append([]string(nil), opts.ComputeConfig.DefaultTopologyLevels...)
		}

		statuses = append(statuses, FlavorStatus{
			Flavor:                flavorName,
			GPUModel:              k.gpuModel,
			GPUResource:           acc.gpuResource,
			RDMA:                  k.rdma,
			HealthyNodes:          acc.healthyNodes,
			SchedulableGPUs:       acc.schedGPUs,
			HotSpareGPUs:          hotSpareGPUs,
			ReservedWorkspaceGPUs: acc.reservedGPUs,
			EffectiveCohortGPUs:   effectiveCohort,
			SellableGuaranteeGPUs: sellableGuarantee,
			DegradedShortfallGPUs: shortfall,
		})
		projections = append(projections, FlavorProjection{
			Name:                flavorName,
			GPUModel:            k.gpuModel,
			GPUResource:         acc.gpuResource,
			RDMA:                k.rdma,
			NodeLabels:          normalizedLabels(k.gpuModel, k.rdma),
			Taints:              acc.taints,
			TopologyName:        topoName,
			TopologyLevels:      topoLevels,
			EffectiveCohortGPUs: effectiveCohort,
			OwningPool:          acc.owningPool,
		})
	}

	phase := "Ready"
	reason := "InvariantHeld"
	msg := fmt.Sprintf("reconciled %d flavor(s) within N+1 hot-spare safety bounds", len(statuses))
	if !invariantOK {
		phase = "Oversubscribed"
		reason = "InsufficientHealthyCapacity"
		msg = fmt.Sprintf("guaranteed workspace quotas exceed healthy physical GPUs on: %s", strings.Join(oversubNames, ", "))
	} else if anyDegraded {
		phase = "Degraded"
		reason = "HotSpareConsumed"
		msg = fmt.Sprintf(
			"hot-spare reserve absorbed node loss; elastic headroom throttled on: %s",
			strings.Join(degradedNames, ", "),
		)
	}

	return ClusterCapacityResult{
		Phase:         phase,
		InvariantHeld: invariantOK,
		Reason:        reason,
		Message:       msg,
		Flavors:       statuses,
		Projections:   projections,
	}
}

type queueLaneConfig struct {
	cohort            string
	departmentCohort  string
	fairSharingWeight *int32
	stopPolicy        string
}

func resolveQueueLaneConfig(nq *v1.NamespaceQueue, computeCfg platform.ComputeConfig) queueLaneConfig {
	deptCohort := naming.DepartmentCohortName(nq.Spec.Cohort)
	cohort := naming.RootCohort
	if deptCohort != "" {
		cohort = deptCohort
	}
	var fairSharingWeight *int32
	if nq.Spec.FairSharingWeight != nil && *nq.Spec.FairSharingWeight > 0 {
		w := *nq.Spec.FairSharingWeight
		fairSharingWeight = &w
	} else if computeCfg.EffectiveFairSharingEnabled() {
		w := int32(1)
		fairSharingWeight = &w
	}
	stopPolicy := string(v1.SuspendPolicyHold)
	if nq.Spec.SuspendPolicy == v1.SuspendPolicyHoldAndDrain {
		stopPolicy = string(v1.SuspendPolicyHoldAndDrain)
	}
	return queueLaneConfig{
		cohort:            cohort,
		departmentCohort:  deptCohort,
		fairSharingWeight: fairSharingWeight,
		stopPolicy:        stopPolicy,
	}
}

func cloneInt32Ptr(p *int32) *int32 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// BuildNamespaceQueues constructs the desired Kueue queue lanes (ondemand and/or spot)
// for a NamespaceQueue using platform compute defaults.
func BuildNamespaceQueues(
	nq *v1.NamespaceQueue,
	capRes *ClusterCapacityResult,
	pools []v1.ResourcePool,
	computeCfg platform.ComputeConfig,
) ([]NamespaceQueueLane, error) {
	if nq == nil || nq.Name == "" {
		return nil, nil
	}
	if capRes == nil {
		capRes = &ClusterCapacityResult{}
	}

	onDemandEnabled := EffectiveOnDemandEnabled(nq, computeCfg)
	spotEnabled := nq.Spec.Spot == nil || nq.Spec.Spot.Enabled == nil || *nq.Spec.Spot.Enabled
	if !onDemandEnabled && !spotEnabled {
		return nil, ErrNoQueuesEnabled
	}

	qctx := collectQueueFamilies(capRes, pools, nq)
	laneCfg := resolveQueueLaneConfig(nq, computeCfg)
	thresh := naming.DefaultBorrowMaxPriorityThreshold

	out := make([]NamespaceQueueLane, 0, 2)
	if onDemandEnabled {
		out = append(out, buildOnDemandQueueLane(
			buildOnDemandFlavors(qctx),
			thresh,
			laneCfg,
		))
	}
	if spotEnabled {
		var borrowByFamily map[string]int32
		if nq.Spec.Spot != nil {
			borrowByFamily = nq.Spec.Spot.BorrowLimitByFamily
		}
		out = append(out, buildSpotQueueLane(
			borrowByFamily,
			qctx,
			laneCfg,
		))
	}
	return out, nil
}

// EffectiveDefaultQueue resolves the effective default LocalQueue name for nq.
func EffectiveDefaultQueue(
	nq *v1.NamespaceQueue,
	desired []NamespaceQueueLane,
	computeCfg platform.ComputeConfig,
) string {
	hasQueue := func(name string) bool {
		for i := range desired {
			if desired[i].Name == name {
				return true
			}
		}
		return false
	}
	if nq != nil && nq.Spec.DefaultQueue != "" && hasQueue(nq.Spec.DefaultQueue) {
		return nq.Spec.DefaultQueue
	}
	if def := computeCfg.EffectiveDefaultQueue(); def != "" && hasQueue(def) {
		return def
	}
	if hasQueue(naming.OndemandQueueName) {
		return naming.OndemandQueueName
	}
	if len(desired) > 0 {
		return desired[0].Name
	}
	return naming.OndemandQueueName
}

type resolvedFamily struct {
	key         familyKey
	flavorName  string
	gpuResource string
}

type queueFamilyContext struct {
	families     []resolvedFamily
	wsQuotaByFam map[familyKey]v1.WorkspaceComputeQuota
	access       poolAccess
}

// poolAccess is the set of hardware families a namespace may use, derived from
// spec.resourcePools. A nil poolAccess allows every pool.
type poolAccess map[familyKey]bool

func (a poolAccess) allows(fk familyKey) bool {
	return a == nil || a[fk]
}

func namespacePoolAccess(resourcePools []string, pools []v1.ResourcePool) poolAccess {
	if len(resourcePools) == 0 {
		return nil
	}
	access := make(poolAccess, len(resourcePools))
	want := make(map[string]struct{}, len(resourcePools))
	for _, rp := range resourcePools {
		want[rp] = struct{}{}
	}
	for i := range pools {
		p := &pools[i]
		if _, ok := want[p.Name]; !ok {
			continue
		}
		if fk, ok := poolFamilyKey(p); ok {
			access[fk] = true
		}
		delete(want, p.Name)
		if len(want) == 0 {
			break
		}
	}
	return access
}

func collectQueueFamilies(
	capRes *ClusterCapacityResult,
	pools []v1.ResourcePool,
	nq *v1.NamespaceQueue,
) queueFamilyContext {
	qctx := queueFamilyContext{}
	if len(nq.Spec.Guarantees) > 0 {
		qctx.wsQuotaByFam = make(map[familyKey]v1.WorkspaceComputeQuota, len(nq.Spec.Guarantees))
	}
	capHint := max(len(capRes.Flavors)+len(nq.Spec.Guarantees), 4)
	resolved := make([]resolvedFamily, 0, capHint)
	addFamily := func(fk familyKey, flavor, gpuResource string) {
		for i := range resolved {
			if resolved[i].key == fk {
				if resolved[i].gpuResource == "" && gpuResource != "" {
					resolved[i].gpuResource = gpuResource
				}
				return
			}
		}
		if flavor == "" {
			flavor = naming.FlavorName(fk.gpuModel, fk.rdma)
		}
		resolved = append(resolved, resolvedFamily{
			key:         fk,
			flavorName:  flavor,
			gpuResource: gpuResource,
		})
	}

	for i := range capRes.Flavors {
		fl := &capRes.Flavors[i]
		fk := familyKey{gpuModel: normalizeGPUModel(fl.GPUModel), rdma: fl.RDMA}
		addFamily(fk, fl.Flavor, fl.GPUResource)
	}
	if len(capRes.Flavors) == 0 {
		for i := range pools {
			if fk, ok := poolFamilyKey(&pools[i]); ok {
				addFamily(fk, "", "")
			}
		}
	}

	for _, cq := range nq.Spec.Guarantees {
		fk := familyKey{gpuModel: normalizeGPUModel(cq.GPUModel), rdma: cq.RDMA}
		addFamily(fk, "", "")
		qctx.wsQuotaByFam[fk] = cq
	}
	if nq.Spec.Spot != nil {
		for famStr := range nq.Spec.Spot.BorrowLimitByFamily {
			if fk, ok := parseFamilyKey(famStr); ok {
				addFamily(fk, "", "")
			}
		}
	}

	// spec.resourcePools narrows the flavors to the pools the namespace may use,
	// so Kueue itself refuses to place its workloads anywhere else.
	if qctx.access = namespacePoolAccess(nq.Spec.ResourcePools, pools); qctx.access != nil {
		kept := resolved[:0]
		for _, rf := range resolved {
			if _, guaranteed := qctx.wsQuotaByFam[rf.key]; guaranteed || qctx.access.allows(rf.key) {
				kept = append(kept, rf)
			}
		}
		resolved = kept
	}
	slices.SortFunc(resolved, func(a, b resolvedFamily) int {
		if a.key.gpuModel != b.key.gpuModel {
			return strings.Compare(a.key.gpuModel, b.key.gpuModel)
		}
		switch {
		case !a.key.rdma && b.key.rdma:
			return -1
		case a.key.rdma && !b.key.rdma:
			return 1
		default:
			return 0
		}
	})
	qctx.families = resolved
	return qctx
}

func buildOnDemandQueueLane(
	flavors []kf.FlavorQuota,
	thresh int32,
	laneCfg queueLaneConfig,
) NamespaceQueueLane {
	return NamespaceQueueLane{
		Name:                       naming.OndemandQueueName,
		DisplayName:                "On-Demand (Guaranteed + Elastic)",
		QueueClass:                 queueClassOD,
		Cohort:                     laneCfg.cohort,
		DepartmentCohort:           laneCfg.departmentCohort,
		FairSharingWeight:          cloneInt32Ptr(laneCfg.fairSharingWeight),
		StopPolicy:                 laneCfg.stopPolicy,
		WithinClusterQueue:         policyLowerPrio,
		ReclaimWithinCohort:        policyAny,
		BorrowWithinCohortPolicy:   policyLowerPrio,
		BorrowMaxPriorityThreshold: &thresh,
		Flavors:                    flavors,
	}
}

func buildSpotQueueLane(
	borrowByFlavor map[string]int32,
	qctx queueFamilyContext,
	laneCfg queueLaneConfig,
) NamespaceQueueLane {
	return NamespaceQueueLane{
		Name:                     naming.SpotQueueName,
		DisplayName:              "Spot (Preemptible Opportunistic)",
		QueueClass:               queueClassSpot,
		Cohort:                   laneCfg.cohort,
		DepartmentCohort:         laneCfg.departmentCohort,
		FairSharingWeight:        cloneInt32Ptr(laneCfg.fairSharingWeight),
		StopPolicy:               laneCfg.stopPolicy,
		WithinClusterQueue:       policyNever,
		ReclaimWithinCohort:      policyNever,
		BorrowWithinCohortPolicy: policyNever,
		Flavors:                  buildSpotFlavors(qctx, borrowByFlavor),
	}
}

func buildOnDemandFlavors(qctx queueFamilyContext) []kf.FlavorQuota {
	flavors := make([]kf.FlavorQuota, 0, max(len(qctx.families), 1))
	for _, rf := range qctx.families {
		entry := kf.FlavorQuota{
			Name:        rf.flavorName,
			GPUResource: rf.gpuResource,
		}
		if cq, ok := qctx.wsQuotaByFam[rf.key]; ok {
			entry.NominalGPU = cq.GuaranteedGPUs
			entry.BorrowLimitPtr = cq.BorrowLimitGPUs
			entry.LendingLimit = cq.LendingLimitGPUs
		} else if rf.key.gpuModel != naming.GPUModelCPU {
			// GPU families omitted from guarantees default to borrowingLimit=0 on the
			// ondemand queue so opportunistic GPU usage must go through the spot queue.
			zero := int32(0)
			entry.BorrowLimitPtr = &zero
		}
		flavors = append(flavors, entry)
	}
	if len(flavors) == 0 {
		flavors = append(flavors, kf.FlavorQuota{
			Name:       naming.GPUModelCPU,
			NominalGPU: 0,
		})
	}
	return flavors
}

func buildSpotFlavors(
	qctx queueFamilyContext,
	borrowByFlavor map[string]int32,
) []kf.FlavorQuota {
	spotFlavors := make([]kf.FlavorQuota, 0, max(len(qctx.families), 1))
	for _, rf := range qctx.families {
		spotFlavors = append(spotFlavors, kf.FlavorQuota{
			Name:           rf.flavorName,
			GPUResource:    rf.gpuResource,
			NominalGPU:     0,
			BorrowLimitPtr: lookupFamilyLimit(borrowByFlavor, rf),
		})
	}
	if len(spotFlavors) == 0 {
		spotFlavors = append(spotFlavors, kf.FlavorQuota{
			Name:       naming.GPUModelCPU,
			NominalGPU: 0,
		})
	}
	return spotFlavors
}

func lookupFamilyLimit(byFlavor map[string]int32, rf resolvedFamily) *int32 {
	if len(byFlavor) == 0 {
		return nil
	}
	if lim, ok := byFlavor[rf.flavorName]; ok {
		v := lim
		return &v
	}
	if lim, ok := byFlavor[rf.key.gpuModel]; ok {
		v := lim
		return &v
	}
	return nil
}

func resolveHotSpareNodes(opts ClusterCapacityOptions, acc *familyAcc, k familyKey) int32 {
	if k.gpuModel == naming.GPUModelCPU {
		return 0
	}
	if acc.hasHotSpare {
		return acc.hotSpareNodes
	}
	if acc.reservedGPUs == 0 {
		return 0
	}
	return opts.DefaultHotSpareNodes
}

func isHealthySchedulableNode(n *corev1.Node) bool {
	if !instancetype.IsComputeNode(n) {
		return false
	}
	if !instancetype.NodeReady(n) || n.Spec.Unschedulable {
		return false
	}
	if instancetype.NodeHasTaintKey(n, naming.TaintNodeWarming) {
		return false
	}
	return true
}

func matchingPoolForNode(n *corev1.Node, pIdx poolIndex) *v1.ResourcePool {
	if pName := n.Labels[naming.LabelPool]; pName != "" {
		if p, ok := pIdx.byName[pName]; ok {
			return p
		}
	}
	if apName := n.Labels[naming.LabelAutoPool]; apName != "" {
		if p, ok := pIdx.byName[apName]; ok {
			return p
		}
	}
	nodeLabels := labels.Set(n.Labels)
	for _, m := range pIdx.matchers {
		if m.sel != nil && m.sel.Matches(nodeLabels) {
			return m.pool
		}
	}
	return nil
}

func gpuSlugFromResourceName(res corev1.ResourceName) string {
	vendor, device, ok := strings.Cut(string(res), "/")
	if !ok {
		return naming.GPUSlug(string(res))
	}
	if device != "" && !strings.EqualFold(device, "gpu") {
		return naming.GPUSlug(device)
	}
	if prefix, _, hasDot := strings.Cut(vendor, "."); hasDot && prefix != "" {
		return naming.SanitizeName(prefix)
	}
	return naming.GPUSlug(vendor)
}

func nodeIdentityWithGPU(n *corev1.Node, gpuResources []string) (gpuModel string, rdma bool) {
	gpuModel = strings.TrimSpace(n.Labels[naming.LabelGPUModel])
	if gpuModel == "" {
		gpuRes, gpuCount := instancetype.NodeGPUInfo(n, gpuResources...)
		rawModel := instancetype.NodeGPUModel(n)
		switch {
		case rawModel != "":
			gpuModel = naming.GPUSlug(rawModel)
		case gpuCount > 0:
			if gpuRes != "" && gpuRes != instancetype.ResourceGPU {
				gpuModel = gpuSlugFromResourceName(gpuRes)
			} else {
				gpuModel = naming.GPUSlug("")
			}
		default:
			gpuModel = naming.GPUModelCPU
		}
	} else {
		gpuModel = normalizeGPUModel(gpuModel)
	}
	switch n.Labels[naming.LabelNetworkRDMA] {
	case valueTrue:
		rdma = true
	case valueFalse:
		rdma = false
	default:
		rdma = instancetype.NodeHasRDMA(n)
	}
	return gpuModel, rdma
}

func poolFamilyKey(p *v1.ResourcePool) (familyKey, bool) {
	var sel labels.Selector
	if p != nil && len(p.Spec.NodeSelector) > 0 {
		sel = labels.SelectorFromSet(p.Spec.NodeSelector)
	}
	return poolFamilyKeyWithSelector(p, sel, nil, nil)
}

func poolFamilyKeyWithSelector(
	p *v1.ResourcePool,
	sel labels.Selector,
	nodes []corev1.Node,
	gpuResources []string,
) (familyKey, bool) {
	if p == nil {
		return familyKey{}, false
	}
	if m := strings.TrimSpace(p.Spec.GPUModel); m != "" {
		return familyKey{gpuModel: normalizeGPUModel(m), rdma: p.Spec.RDMA}, true
	}
	if m := strings.TrimSpace(p.Spec.NodeSelector[naming.LabelGPUModel]); m != "" {
		rdma := p.Spec.RDMA || p.Spec.NodeSelector[naming.LabelNetworkRDMA] == valueTrue
		return familyKey{gpuModel: normalizeGPUModel(m), rdma: rdma}, true
	}
	if sel != nil && len(nodes) > 0 {
		for i := range nodes {
			if sel.Matches(labels.Set(nodes[i].Labels)) {
				m, r := nodeIdentityWithGPU(&nodes[i], gpuResources)
				return familyKey{gpuModel: m, rdma: r}, true
			}
		}
	}
	if m := instancetype.FirstNodeLabel(
		p.Spec.NodeSelector,
		naming.LabelGPUProduct,
		"gpu.nvidia.com/model",
		"amd.com/gpu.product-name",
		"huawei.com/ascend-type",
		"accelerator",
		"workspace.scclabs.dev/gpu-type",
	); m != "" {
		rdma := p.Spec.RDMA || p.Spec.NodeSelector[naming.LabelNetworkRDMA] == valueTrue
		return familyKey{gpuModel: normalizeGPUModel(m), rdma: rdma}, true
	}
	trimmed := strings.TrimPrefix(p.Name, "elastic-")
	for _, suf := range naming.LegacyFlavorSuffixes {
		trimmed = strings.TrimSuffix(trimmed, suf)
	}
	if fk, ok := parseFamilyKey(trimmed); ok {
		if p.Spec.RDMA {
			fk.rdma = true
		}
		return fk, true
	}
	return familyKey{}, false
}

func normalizeGPUModel(model string) string {
	s := strings.TrimSpace(model)
	if s == "" || strings.EqualFold(s, naming.GPUModelCPU) {
		return naming.GPUModelCPU
	}
	return naming.GPUSlug(s)
}

func parseFamilyKey(s string) (familyKey, bool) {
	s = naming.SanitizeName(s)
	if s == "" {
		return familyKey{}, false
	}
	if s == naming.GPUModelCPU {
		return familyKey{gpuModel: naming.GPUModelCPU, rdma: false}, true
	}
	if base, ok := strings.CutSuffix(s, "-rdma"); ok && base != "" {
		return familyKey{gpuModel: normalizeGPUModel(base), rdma: true}, true
	}
	return familyKey{gpuModel: normalizeGPUModel(s), rdma: false}, true
}

// FlavorFamilyKey converts a Kueue ResourceFlavor name (e.g. "h800-rdma", or legacy
// "h800-rdma-ondemand") into its normalized hardware family key (e.g. "h800-rdma").
func FlavorFamilyKey(flavorName string) (string, bool) {
	trimmed := strings.TrimSpace(flavorName)
	for _, suf := range naming.LegacyFlavorSuffixes {
		if base, ok := strings.CutSuffix(trimmed, suf); ok {
			trimmed = base
			break
		}
	}
	if fk, ok := parseFamilyKey(trimmed); ok {
		return naming.HardwareFamilyKey(fk.gpuModel, fk.rdma), true
	}
	return "", false
}

func normalizedLabels(gpuModel string, rdma bool) map[string]string {
	rdmaStr := valueFalse
	if rdma {
		rdmaStr = valueTrue
	}
	return map[string]string{
		naming.LabelGPUModel:    gpuModel,
		naming.LabelNetworkRDMA: rdmaStr,
	}
}

func mergePoolTaints(dst, src []v1.ResourcePoolTaint) []v1.ResourcePoolTaint {
	out := append([]v1.ResourcePoolTaint(nil), dst...)
	for _, s := range src {
		dup := false
		for _, d := range out {
			if d.Key == s.Key && d.Value == s.Value && d.Effect == s.Effect {
				dup = true
				break
			}
		}
		if !dup {
			out = append(out, s)
		}
	}
	return out
}

func sortedFamilyKeys[V any](m map[familyKey]V) []familyKey {
	keys := make([]familyKey, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b familyKey) int {
		if a.gpuModel != b.gpuModel {
			return strings.Compare(a.gpuModel, b.gpuModel)
		}
		switch {
		case !a.rdma && b.rdma:
			return -1
		case a.rdma && !b.rdma:
			return 1
		default:
			return 0
		}
	})
	return keys
}
