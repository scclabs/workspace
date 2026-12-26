// Package capacity implements pure, cluster-free N+1 hot-spare accounting,
// capacity safety invariant evaluation, and Kueue ClusterQueue/LocalQueue
// derivation for Workspace compute configurations.
package capacity

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/resourcepool"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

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

func saturatingMulInt32(a, b int32) int32 {
	prod := int64(a) * int64(b)
	if prod <= 0 {
		return 0
	}
	if prod > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(prod)
}

const (
	valueTrue          = "true"
	valueFalse         = "false"
	queueClassReserved = "Reserved"
	queueClassOD       = "OnDemand"
	queueClassSpot     = "Spot"
	policyNever        = "Never"
	policyLowerPrio    = "LowerPriority"
	policyAny          = "Any"
)

// ErrNoQueuesEnabled is returned when reserved, ondemand, and spot queues are all disabled.
var ErrNoQueuesEnabled = errors.New("at least one of reserved, ondemand, or spot queue must be enabled")

// ClusterCapacityOptions configures N+1 hot-spare defaults, platform compute
// settings, and multi-vendor GPU resources for cluster-level capacity projection
// onto the internal root Kueue Cohort (root-gpu-pool).
type ClusterCapacityOptions struct {
	DefaultHotSpareNodes int32
	ComputeConfig        platform.ComputeConfig
	ResourcePoolConfig   platform.ResourcePoolConfig
	GPUResources         []string
}

// FlavorStatus summarizes the observed physical capacity, hot-spare buffer,
// namespace reservations, and shared cohort headroom of one Kueue ResourceFlavor.
type FlavorStatus struct {
	Flavor                string
	GPUModel              string
	GPUResource           string
	RDMA                  bool
	Pool                  string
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
	// PoolFamilies maps each ResourcePool name to its resolved hardware family key
	// ("<gpuModel>" or "<gpuModel>-rdma") for cross-shard serialization (Catalog ConfigMap).
	PoolFamilies map[string]string
	poolFamilies map[string]familyKey
}

func (r *ClusterCapacityResult) lookupPoolFamily(poolName string) (familyKey, bool) {
	if r == nil || poolName == "" {
		return familyKey{}, false
	}
	if fk, ok := r.poolFamilies[poolName]; ok {
		return fk, true
	}
	if raw := r.PoolFamilies[poolName]; raw != "" {
		return parseFamilyKey(raw)
	}
	return familyKey{}, false
}

// WorkspaceQueueLane describes one Kueue ClusterQueue + LocalQueue pair projected for a Workspace.
type WorkspaceQueueLane struct {
	Name                       string
	DisplayName                string
	QueueClass                 string // "Reserved" | "OnDemand" | "Spot"
	Cohort                     string
	DepartmentCohort           string
	SharedClusterQueue         bool
	QueueingStrategy           string
	FairSharingWeight          *int32
	StopPolicy                 string
	WithinClusterQueue         string
	ReclaimWithinCohort        string
	BorrowWithinCohortPolicy   string
	BorrowMaxPriorityThreshold *int32
	Flavors                    []kueue.FlavorQuota
}

type familyKey struct {
	gpuModel string
	rdma     bool
	pool     string
}

type familyAcc struct {
	healthyNodes           int32
	schedGPUs              int32
	maxGPUPerNode          int32
	reservedGPUs           int32
	hotSpareNodes          int32
	hasHotSpare            bool
	hasDefaultHotSparePool bool
	gpuResource            string
	taints                 []v1.ResourcePoolTaint
	topologyName           string
	topologyLevels         []string
	owningPool             *v1.ResourcePool
}

type poolIndex struct {
	byName         map[string]*v1.ResourcePool
	byPoolLabel    map[string]*v1.ResourcePool
	byAutoLabel    map[string]*v1.ResourcePool
	matchers       []poolMatcher
	customMatchers []poolMatcher
}

type poolMatcher struct {
	pool     *v1.ResourcePool
	labelKey string
	labelVal string
	sel      labels.Selector
}

var (
	zeroBorrowLimit              int32
	zeroStrBorrowLimit           = "0"
	defaultBorrowMaxPrioVal      = naming.DefaultBorrowMaxPriorityThreshold
	defaultFairSharingWeight     = int32(10)
	defaultSpotFairSharingWeight = int32(1)
)

func compilePoolIndex(pools []v1.ResourcePool) poolIndex {
	idx := poolIndex{
		byName:   make(map[string]*v1.ResourcePool, len(pools)),
		matchers: make([]poolMatcher, len(pools)),
	}
	for i := range pools {
		p := &pools[i]
		idx.byName[p.Name] = p
		idx.matchers[i] = poolMatcher{pool: p}
	}
	slices.SortFunc(idx.matchers, func(a, b poolMatcher) int {
		return strings.Compare(a.pool.Name, b.pool.Name)
	})
	for i := range idx.matchers {
		m := &idx.matchers[i]
		ns := m.pool.Spec.NodeSelector
		switch len(ns) {
		case 0:
			continue
		case 1:
			if v, ok := ns[naming.LabelPool]; ok {
				m.labelKey, m.labelVal = naming.LabelPool, v
				if idx.byPoolLabel == nil {
					idx.byPoolLabel = make(map[string]*v1.ResourcePool, len(pools))
				}
				if _, exists := idx.byPoolLabel[v]; !exists {
					idx.byPoolLabel[v] = m.pool
				}
				continue
			}
			if v, ok := ns[naming.LabelAutoPool]; ok {
				m.labelKey, m.labelVal = naming.LabelAutoPool, v
				if idx.byAutoLabel == nil {
					idx.byAutoLabel = make(map[string]*v1.ResourcePool, len(pools))
				}
				if _, exists := idx.byAutoLabel[v]; !exists {
					idx.byAutoLabel[v] = m.pool
				}
				continue
			}
		}
		m.sel = labels.SelectorFromSet(ns)
		idx.customMatchers = append(idx.customMatchers, *m)
	}
	return idx
}

// EffectiveReservedEnabled reports whether ws has an active reserved queue under computeCfg.
func EffectiveReservedEnabled(ws *v1.Workspace, computeCfg platform.ComputeConfig) bool {
	if ws == nil || ws.Spec.Compute == nil || ws.Spec.Compute.Reserved == nil {
		return false
	}
	if ws.Spec.Compute.Reserved.Enabled != nil {
		return *ws.Spec.Compute.Reserved.Enabled
	}
	if !computeCfg.EffectiveReservedEnabled() {
		return false
	}
	return len(ws.Spec.Compute.Reserved.Quotas) > 0
}

// EffectiveOnDemandEnabled reports whether ws has an active post-paid ondemand queue under computeCfg.
func EffectiveOnDemandEnabled(ws *v1.Workspace, computeCfg platform.ComputeConfig) bool {
	if ws != nil && ws.Spec.Compute != nil && ws.Spec.Compute.OnDemand != nil && ws.Spec.Compute.OnDemand.Enabled != nil {
		return *ws.Spec.Compute.OnDemand.Enabled
	}
	return computeCfg.EffectiveOnDemandEnabled()
}

// EffectiveSpotEnabled reports whether ws has an active preemptible spot queue under computeCfg.
func EffectiveSpotEnabled(ws *v1.Workspace, computeCfg platform.ComputeConfig) bool {
	if ws != nil && ws.Spec.Compute != nil {
		if ws.Spec.Compute.Spot != nil && ws.Spec.Compute.Spot.Enabled != nil {
			return *ws.Spec.Compute.Spot.Enabled
		}
		if ws.Spec.Compute.DefaultQueue == naming.SpotQueueName {
			return true
		}
		if ws.Spec.Compute.Spot != nil && (len(ws.Spec.Compute.Spot.BorrowLimitByFamily) > 0 ||
			ws.Spec.Compute.Spot.MaxExecutionTime != nil ||
			ws.Spec.Compute.Spot.QueueingStrategy != "" ||
			ws.Spec.Compute.Spot.FairSharingWeight != nil) {
			return true
		}
	}
	return computeCfg.EffectiveSpotEnabled()
}

// ComputeClusterCapacity evaluates N+1 hot spares, the capacity safety invariant,
// and shared elastic headroom across all compute Nodes, ResourcePools, and Workspaces.
func ComputeClusterCapacity(
	opts ClusterCapacityOptions,
	nodes []corev1.Node,
	pools []v1.ResourcePool,
	workspaces []v1.Workspace,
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
	poolFams := resolvePoolFamilies(pIdx, nodes, opts.GPUResources)
	isolatedPools := detectIsolatedTaintedPools(pIdx, poolFams)
	indexPools(pIdx, poolFams, isolatedPools, opts.GPUResources, getFam)
	nodeGPUResByFam, nodeGPUResByModel := scanHealthyNodes(
		nodes, pIdx, opts.GPUResources, opts.ResourcePoolConfig, isolatedPools, getFam,
	)
	aggregateWorkspaceReservations(workspaces, opts.ComputeConfig, pIdx, poolFams, isolatedPools, getFam)
	populateMissingFamilyGPUResources(byFam, nodeGPUResByFam, nodeGPUResByModel, opts.GPUResources)

	res := buildClusterCapacityResult(opts, byFam)
	res.poolFamilies = poolFams
	if len(poolFams) > 0 {
		res.PoolFamilies = make(map[string]string, len(poolFams))
		for name, fk := range poolFams {
			res.PoolFamilies[name] = naming.HardwareFamilyKey(fk.gpuModel, fk.rdma)
		}
	}
	return res
}

func resolvePoolFamilies(
	pIdx poolIndex,
	nodes []corev1.Node,
	gpuResources []string,
) map[string]familyKey {
	out := make(map[string]familyKey, len(pIdx.matchers))
	for _, m := range pIdx.matchers {
		if k, ok := poolFamilyKeyWithMatcher(m, nodes, gpuResources); ok {
			out[m.pool.Name] = k
		}
	}
	return out
}

// detectIsolatedTaintedPools returns every pool carrying custom spec.taints so its
// taints are always isolated into a pool-scoped ResourceFlavor instead of bleeding
// tolerations onto shared base-family flavors for Workspaces that did not opt in.
func detectIsolatedTaintedPools(
	pIdx poolIndex,
	poolFams map[string]familyKey,
) map[string]bool {
	var isolated map[string]bool
	for _, m := range pIdx.matchers {
		if _, ok := poolFams[m.pool.Name]; !ok {
			continue
		}
		if len(m.pool.Spec.Taints) > 0 {
			if isolated == nil {
				isolated = map[string]bool{}
			}
			isolated[m.pool.Name] = true
		}
	}
	return isolated
}

// EffectiveHealthCheck resolves the effective hardware health check for a ResourcePool,
// inheriting platform-level unhealthy conditions/labels when poolHC declares neither,
// and inheriting platform autoTaintUnhealthy when poolHC.AutoTaintUnhealthy is nil.
func EffectiveHealthCheck(
	poolHC *v1.ResourcePoolHealthCheck, cfg platform.ResourcePoolConfig,
) *v1.ResourcePoolHealthCheck {
	defaultConds := func() []v1.ResourcePoolNodeCondition {
		if len(cfg.UnhealthyNodeConditions) == 0 {
			return nil
		}
		conds := make([]v1.ResourcePoolNodeCondition, len(cfg.UnhealthyNodeConditions))
		for i, c := range cfg.UnhealthyNodeConditions {
			conds[i] = v1.ResourcePoolNodeCondition{
				Type:   c.Type,
				Status: c.Status,
				Reason: c.Reason,
			}
		}
		return conds
	}
	if poolHC == nil {
		if len(cfg.UnhealthyNodeConditions) == 0 && len(cfg.UnhealthyNodeLabels) == 0 && !cfg.AutoTaintUnhealthy {
			return nil
		}
		autoTaint := cfg.AutoTaintUnhealthy
		return &v1.ResourcePoolHealthCheck{
			UnhealthyNodeConditions: defaultConds(),
			UnhealthyNodeLabels:     cfg.UnhealthyNodeLabels,
			AutoTaintUnhealthy:      &autoTaint,
		}
	}
	conds := poolHC.UnhealthyNodeConditions
	lbls := poolHC.UnhealthyNodeLabels
	if len(conds) == 0 && len(lbls) == 0 {
		conds = defaultConds()
		lbls = cfg.UnhealthyNodeLabels
	}
	autoTaint := poolHC.AutoTaintUnhealthy
	if autoTaint == nil {
		v := cfg.AutoTaintUnhealthy
		autoTaint = &v
	}
	return &v1.ResourcePoolHealthCheck{
		UnhealthyNodeConditions: conds,
		UnhealthyNodeLabels:     lbls,
		AutoTaintUnhealthy:      autoTaint,
	}
}

func indexPools(
	pIdx poolIndex,
	poolFams map[string]familyKey,
	isolatedPools map[string]bool,
	gpuResources []string,
	getFam func(familyKey) *familyAcc,
) {
	for _, m := range pIdx.matchers {
		p := m.pool
		k, ok := poolFams[p.Name]
		if !ok {
			continue
		}
		if isolatedPools[p.Name] {
			k.pool = p.Name
		}
		acc := getFam(k)
		if acc.owningPool == nil {
			acc.owningPool = p
		}
		if acc.gpuResource == "" && k.gpuModel != naming.GPUModelCPU {
			acc.gpuResource = inferPoolOrModelGPUResource(k.gpuModel, p.Spec.GPUModel, gpuResources, false)
		}
		if p.Spec.HotSpareNodes != nil {
			if !acc.hasHotSpare || *p.Spec.HotSpareNodes > acc.hotSpareNodes {
				acc.hotSpareNodes = *p.Spec.HotSpareNodes
				acc.hasHotSpare = true
			}
		} else {
			// BUG-15: Track sibling pools that omit hotSpareNodes so another pool's
			// explicit 0 does not silence the cluster default for this pool.
			acc.hasDefaultHotSparePool = true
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

func nodeGPUResourceKey(n *corev1.Node, gpuResources []string) (corev1.ResourceName, int32) {
	gpuRes, gpus := instancetype.NodeGPUInfo(n, gpuResources...)
	if gpuRes != "" {
		return gpuRes, gpus
	}
	var best corev1.ResourceName
	for _, list := range []corev1.ResourceList{n.Status.Allocatable, n.Status.Capacity} {
		for resName := range list {
			if !instancetype.IsGPUResourceNameWithExtra(resName, gpuResources) {
				continue
			}
			if best == "" || (best == instancetype.ResourceGPU && resName != instancetype.ResourceGPU) ||
				((best == instancetype.ResourceGPU) == (resName == instancetype.ResourceGPU) && resName < best) {
				best = resName
			}
		}
	}
	return best, gpus
}

func preferVendorGPUResource(cur, candidate string) string {
	if candidate == "" {
		return cur
	}
	if cur == "" || (cur == string(instancetype.ResourceGPU) && candidate != string(instancetype.ResourceGPU)) {
		return candidate
	}
	return cur
}

func inferPoolOrModelGPUResource(gpuModel, rawPoolGPUModel string, gpuResources []string, defaultToNVIDIA bool) string {
	if gpuModel == "" || gpuModel == naming.GPUModelCPU {
		return ""
	}
	if raw := strings.TrimSpace(rawPoolGPUModel); raw != "" && strings.Contains(raw, "/") {
		return string(instancetype.GPUResourceName(raw))
	}
	for _, rawRes := range gpuResources {
		r := strings.TrimSpace(rawRes)
		if r == "" {
			continue
		}
		if naming.GPUSlugFromResourceName(r) == gpuModel || naming.GPUSlug(r) == gpuModel {
			return r
		}
	}
	if raw := strings.TrimSpace(rawPoolGPUModel); raw != "" {
		if res := instancetype.GPUResourceName(raw); res != "" && res != instancetype.ResourceGPU {
			return string(res)
		}
	}
	if defaultToNVIDIA {
		return string(instancetype.ResourceGPU)
	}
	return ""
}

func populateMissingFamilyGPUResources(
	byFam map[familyKey]*familyAcc,
	nodeGPUResByFam map[familyKey]string,
	nodeGPUResByModel map[string]string,
	gpuResources []string,
) {
	for k, acc := range byFam {
		if k.gpuModel == "" || k.gpuModel == naming.GPUModelCPU {
			acc.gpuResource = ""
			continue
		}
		if res := nodeGPUResByFam[k]; res != "" {
			acc.gpuResource = preferVendorGPUResource(acc.gpuResource, res)
		} else if res := nodeGPUResByModel[k.gpuModel]; res != "" {
			acc.gpuResource = preferVendorGPUResource(acc.gpuResource, res)
		}
		if acc.gpuResource == "" {
			var rawPoolModel string
			if acc.owningPool != nil {
				rawPoolModel = acc.owningPool.Spec.GPUModel
			}
			acc.gpuResource = inferPoolOrModelGPUResource(k.gpuModel, rawPoolModel, gpuResources, true)
		}
	}
}

func scanHealthyNodes(
	nodes []corev1.Node,
	pIdx poolIndex,
	gpuResources []string,
	rpCfg platform.ResourcePoolConfig,
	isolatedPools map[string]bool,
	getFam func(familyKey) *familyAcc,
) (map[familyKey]string, map[string]string) {
	// Hoist platform default health-check conversion out of the N-node loop (PERF-04).
	defaultHC := EffectiveHealthCheck(nil, rpCfg)
	var nodeGPUResByFam map[familyKey]string
	var nodeGPUResByModel map[string]string
	for i := range nodes {
		n := &nodes[i]
		if !instancetype.IsComputeNode(n) {
			continue
		}
		matchedPool := matchingPoolForNode(n, pIdx)
		if matchedPool == nil &&
			(n.Labels[naming.LabelPool] != "" || instancetype.NodeHasTaintKey(n, naming.TaintDedicatedPool)) {
			continue
		}
		gpuRes, gpus := nodeGPUResourceKey(n, gpuResources)
		gpuModel, rdma := nodeIdentityFromGPUInfo(n, gpuRes, gpus)
		k := familyKey{gpuModel: gpuModel, rdma: rdma}
		if matchedPool != nil && isolatedPools[matchedPool.Name] {
			k.pool = matchedPool.Name
		}
		if k.gpuModel != naming.GPUModelCPU && gpuRes != "" {
			if nodeGPUResByFam == nil {
				nodeGPUResByFam = make(map[familyKey]string, 4)
				nodeGPUResByModel = make(map[string]string, 4)
			}
			nodeGPUResByFam[k] = preferVendorGPUResource(nodeGPUResByFam[k], string(gpuRes))
			nodeGPUResByModel[k.gpuModel] = preferVendorGPUResource(nodeGPUResByModel[k.gpuModel], string(gpuRes))
		}
		if !isHealthySchedulableNode(n) {
			continue
		}
		hc := defaultHC
		if matchedPool != nil && matchedPool.Spec.HealthCheck != nil {
			hc = EffectiveHealthCheck(matchedPool.Spec.HealthCheck, rpCfg)
		}
		if resourcepool.NodeExcludedFromSchedulable(n, hc) {
			continue
		}
		acc := getFam(k)
		acc.healthyNodes++
		acc.schedGPUs = saturatingAddInt32(acc.schedGPUs, gpus)
		if gpus > acc.maxGPUPerNode {
			acc.maxGPUPerNode = gpus
		}
		if k.gpuModel != naming.GPUModelCPU && gpuRes != "" {
			acc.gpuResource = preferVendorGPUResource(acc.gpuResource, string(gpuRes))
		}
	}
	return nodeGPUResByFam, nodeGPUResByModel
}

// IsInactiveWorkspaceForReservations reports whether ws is terminating, lacks compute,
// or is permanently rejected so it should neither reserve cohort capacity nor sponsor department cohorts.
func IsInactiveWorkspaceForReservations(ws *v1.Workspace) bool {
	if ws == nil || !ws.DeletionTimestamp.IsZero() || ws.Spec.Compute == nil {
		return true
	}
	cond := meta.FindStatusCondition(ws.Status.Conditions, v1.ConditionReady)
	if cond != nil && cond.Status == metav1.ConditionFalse {
		switch cond.Reason {
		case "ReservedNamespace", "NamespaceNotFound", "NamespaceConflict":
			return true
		}
	}
	return false
}

func aggregateWorkspaceReservations(
	workspaces []v1.Workspace,
	computeCfg platform.ComputeConfig,
	pIdx poolIndex,
	poolFams map[string]familyKey,
	isolatedPools map[string]bool,
	getFam func(familyKey) *familyAcc,
) {
	for i := range workspaces {
		ws := &workspaces[i]
		if IsInactiveWorkspaceForReservations(ws) || !EffectiveReservedEnabled(ws, computeCfg) {
			continue
		}
		// BUG-15: When a Workspace explicitly targets isolated tainted ResourcePools
		// (and no untainted shared pool of that family), attribute its reserved GPUs
		// to that isolated pool's familyKey instead of the shared base family.
		isolatedTargetForBase := func(base familyKey) string {
			if len(ws.Spec.ResourcePools) == 0 {
				return ""
			}
			var matchedIso string
			for _, rpName := range ws.Spec.ResourcePools {
				pf, ok := poolFams[rpName]
				if !ok || pf.gpuModel != base.gpuModel || pf.rdma != base.rdma {
					continue
				}
				if p, exists := pIdx.byName[rpName]; exists && len(p.Spec.Taints) == 0 {
					return ""
				}
				if isolatedPools[rpName] && matchedIso == "" {
					matchedIso = rpName
				}
			}
			return matchedIso
		}
		// Deduplicate duplicate (gpuModel, rdma) entries per Workspace (last-wins, matching lookupReservedQuota).
		quotas := ws.Spec.Compute.Reserved.Quotas
		if len(quotas) <= 1 {
			for _, rq := range quotas {
				k := canonicalFamilyKey(rq.GPUModel, rq.RDMA)
				k.pool = isolatedTargetForBase(k)
				acc := getFam(k)
				acc.reservedGPUs = saturatingAddInt32(acc.reservedGPUs, rq.GPUs)
			}
			continue
		}
		dedup := make(map[familyKey]int32, len(quotas))
		for _, rq := range quotas {
			k := canonicalFamilyKey(rq.GPUModel, rq.RDMA)
			k.pool = isolatedTargetForBase(k)
			dedup[k] = rq.GPUs
		}
		for k, gpus := range dedup {
			acc := getFam(k)
			acc.reservedGPUs = saturatingAddInt32(acc.reservedGPUs, gpus)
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
		nodeLabels := normalizedLabels(k.gpuModel, k.rdma)
		if k.pool != "" {
			flavorName = naming.BoundedName(flavorName + "-" + naming.SanitizeName(k.pool))
			if acc.owningPool != nil && len(acc.owningPool.Spec.NodeSelector) > 0 {
				maps.Copy(nodeLabels, acc.owningPool.Spec.NodeSelector)
			} else {
				nodeLabels[naming.LabelPool] = k.pool
			}
		}

		hotSpareNodes := resolveHotSpareNodes(opts, acc, k)
		hotSpareGPUs := saturatingMulInt32(hotSpareNodes, acc.maxGPUPerNode)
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
		if topoName == "" && len(topoLevels) == 0 && len(opts.ComputeConfig.DefaultTopologyLevels) > 0 {
			if k.gpuModel == naming.GPUModelCPU {
				topoName = naming.DefaultCPUTopologyName
				topoLevels = []string{corev1.LabelHostname}
			} else {
				topoName = naming.DefaultClusterTopologyName
				topoLevels = append([]string(nil), opts.ComputeConfig.DefaultTopologyLevels...)
			}
		}

		statuses = append(statuses, FlavorStatus{
			Flavor:                flavorName,
			GPUModel:              k.gpuModel,
			GPUResource:           acc.gpuResource,
			RDMA:                  k.rdma,
			Pool:                  k.pool,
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
			NodeLabels:          nodeLabels,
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
	onDemandWeight    *int32
	spotWeight        *int32
	stopPolicy        string
	reservedStrategy  string
	onDemandStrategy  string
	spotStrategy      string
	sharedOnDemand    bool
	sharedSpot        bool
	cpuQuota          string
	memoryQuota       string
}

func resolveQueueLaneConfig(ws *v1.Workspace, computeCfg platform.ComputeConfig) queueLaneConfig {
	deptCohort := ""
	var fairSharingWeight *int32
	var onDemandWeight *int32
	var spotWeight *int32
	reservedStrategy := computeCfg.EffectiveQueueingStrategy(naming.ReservedQueueName)
	onDemandStrategy := computeCfg.EffectiveQueueingStrategy(naming.OndemandQueueName)
	spotStrategy := computeCfg.EffectiveQueueingStrategy(naming.SpotQueueName)
	var cpuQuota, memoryQuota string

	if ws != nil && ws.Spec.Quota != nil {
		if ws.Spec.Quota.MaxCPU != nil {
			cpuQuota = ws.Spec.Quota.MaxCPU.String()
		}
		if ws.Spec.Quota.MaxMemory != nil {
			memoryQuota = ws.Spec.Quota.MaxMemory.String()
		}
	}

	if ws != nil && ws.Spec.Compute != nil {
		deptCohort = naming.DepartmentCohortName(ws.Spec.Compute.Cohort)
		if ws.Spec.Compute.FairSharingWeight != nil && *ws.Spec.Compute.FairSharingWeight > 0 {
			w := *ws.Spec.Compute.FairSharingWeight
			fairSharingWeight = &w
		}
		if ws.Spec.Compute.Reserved != nil && ws.Spec.Compute.Reserved.QueueingStrategy != "" {
			reservedStrategy = ws.Spec.Compute.Reserved.QueueingStrategy
		}
		if ws.Spec.Compute.OnDemand != nil {
			if ws.Spec.Compute.OnDemand.QueueingStrategy != "" {
				onDemandStrategy = ws.Spec.Compute.OnDemand.QueueingStrategy
			}
			if ws.Spec.Compute.OnDemand.FairSharingWeight != nil && *ws.Spec.Compute.OnDemand.FairSharingWeight > 0 {
				w := *ws.Spec.Compute.OnDemand.FairSharingWeight
				onDemandWeight = &w
			}
		}
		if ws.Spec.Compute.Spot != nil {
			if ws.Spec.Compute.Spot.QueueingStrategy != "" {
				spotStrategy = ws.Spec.Compute.Spot.QueueingStrategy
			}
			if ws.Spec.Compute.Spot.FairSharingWeight != nil && *ws.Spec.Compute.Spot.FairSharingWeight > 0 {
				w := *ws.Spec.Compute.Spot.FairSharingWeight
				spotWeight = &w
			}
		}
	}
	cohort := naming.RootCohort
	if deptCohort != "" {
		cohort = deptCohort
	}
	if fairSharingWeight == nil && computeCfg.EffectiveFairSharingEnabled() {
		fairSharingWeight = &defaultFairSharingWeight
	}
	if onDemandWeight == nil {
		onDemandWeight = fairSharingWeight
	}
	if spotWeight == nil && (computeCfg.EffectiveFairSharingEnabled() || fairSharingWeight != nil) {
		spotWeight = &defaultSpotFairSharingWeight
	}
	stopPolicy := string(v1.SuspendPolicyHold)
	if ws != nil && ws.Spec.SuspendPolicy == v1.SuspendPolicyHoldAndDrain {
		stopPolicy = string(v1.SuspendPolicyHoldAndDrain)
	}
	var odSpec, spSpec *v1.WorkspaceElasticQueueSpec
	if ws != nil && ws.Spec.Compute != nil {
		odSpec = ws.Spec.Compute.OnDemand
		spSpec = ws.Spec.Compute.Spot
	}
	return queueLaneConfig{
		cohort:            cohort,
		departmentCohort:  deptCohort,
		fairSharingWeight: fairSharingWeight,
		onDemandWeight:    onDemandWeight,
		spotWeight:        spotWeight,
		stopPolicy:        stopPolicy,
		reservedStrategy:  reservedStrategy,
		onDemandStrategy:  onDemandStrategy,
		spotStrategy:      spotStrategy,
		sharedOnDemand:    canUseSharedElasticCQ(ws, odSpec, naming.OndemandQueueName, computeCfg),
		sharedSpot:        canUseSharedElasticCQ(ws, spSpec, naming.SpotQueueName, computeCfg),
		cpuQuota:          cpuQuota,
		memoryQuota:       memoryQuota,
	}
}

func canUseSharedElasticCQ(
	ws *v1.Workspace,
	qSpec *v1.WorkspaceElasticQueueSpec,
	queueName string,
	computeCfg platform.ComputeConfig,
) bool {
	if ws == nil || ws.Spec.Compute == nil || !computeCfg.EffectiveSharedElasticClusterQueue() {
		return false
	}
	if len(ws.Spec.ResourcePools) > 0 || ws.Spec.Compute.FairSharingWeight != nil {
		return false
	}
	if ws.Spec.Quota != nil && (ws.Spec.Quota.MaxCPU != nil || ws.Spec.Quota.MaxMemory != nil) {
		return false
	}
	if qSpec != nil {
		if len(qSpec.BorrowLimitByFamily) > 0 || qSpec.FairSharingWeight != nil {
			return false
		}
		if qSpec.QueueingStrategy != "" && qSpec.QueueingStrategy != computeCfg.EffectiveQueueingStrategy(queueName) {
			return false
		}
	}
	return true
}

// ActiveSharedElasticQueues reports in O(1) with zero heap allocations which
// cohort-shared elastic ClusterQueues (ondemand / spot) ws requires.
func ActiveSharedElasticQueues(ws *v1.Workspace, computeCfg platform.ComputeConfig) (cohort string, onDemand, spot bool) {
	if IsInactiveWorkspaceForReservations(ws) {
		return "", false, false
	}
	// BUG-15: Normalize department cohort name identically to resolveQueueLaneConfig.
	cohort = naming.DepartmentCohortName(ws.Spec.Compute.Cohort)
	if cohort == "" {
		cohort = naming.RootCohort
	}
	if EffectiveOnDemandEnabled(ws, computeCfg) &&
		canUseSharedElasticCQ(ws, ws.Spec.Compute.OnDemand, naming.OndemandQueueName, computeCfg) {
		onDemand = true
	}
	if EffectiveSpotEnabled(ws, computeCfg) &&
		canUseSharedElasticCQ(ws, ws.Spec.Compute.Spot, naming.SpotQueueName, computeCfg) {
		spot = true
	}
	return cohort, onDemand, spot
}

// BuildSharedElasticClusterQueue constructs the cohort-shared elastic ClusterQueue lane
// (ondemand or spot) used by standard Workspaces without per-tenant queue overrides.
func BuildSharedElasticClusterQueue(
	cohort, queueName string,
	capRes *ClusterCapacityResult,
	pools []v1.ResourcePool,
	computeCfg platform.ComputeConfig,
) WorkspaceQueueLane {
	if capRes == nil {
		capRes = &ClusterCapacityResult{}
	}
	var familiesBuf [inlineFamilyCap]resolvedFamily
	var quotasBuf [inlineGuaranteeCap]normalizedReservedQuota
	families, _, _ := collectQueueFamilies(familiesBuf[:0], quotasBuf[:0], capRes, pools, &v1.Workspace{})
	flavors := appendElasticFlavors(make([]kueue.FlavorQuota, 0, max(len(families), 1)), families, nil, "", "")
	laneCfg := queueLaneConfig{
		cohort:           cohort,
		onDemandStrategy: computeCfg.EffectiveQueueingStrategy(naming.OndemandQueueName),
		spotStrategy:     computeCfg.EffectiveQueueingStrategy(naming.SpotQueueName),
		sharedOnDemand:   true,
		sharedSpot:       true,
	}
	if computeCfg.EffectiveFairSharingEnabled() {
		laneCfg.onDemandWeight = &defaultFairSharingWeight
		laneCfg.spotWeight = &defaultSpotFairSharingWeight
	}
	if queueName == naming.SpotQueueName {
		return buildSpotQueueLane(flavors, laneCfg)
	}
	return buildOnDemandQueueLane(flavors, laneCfg)
}

// BuildWorkspaceQueues constructs the desired Kueue queue lanes (reserved, ondemand, and/or spot)
// for a Workspace using platform compute defaults.
func BuildWorkspaceQueues(
	ws *v1.Workspace,
	capRes *ClusterCapacityResult,
	pools []v1.ResourcePool,
	computeCfg platform.ComputeConfig,
) ([]WorkspaceQueueLane, error) {
	if ws == nil || ws.Name == "" || ws.Spec.Compute == nil {
		return nil, nil
	}
	if capRes == nil {
		capRes = &ClusterCapacityResult{}
	}

	reservedEnabled := EffectiveReservedEnabled(ws, computeCfg)
	onDemandEnabled := EffectiveOnDemandEnabled(ws, computeCfg)
	spotEnabled := EffectiveSpotEnabled(ws, computeCfg)
	if !reservedEnabled && !onDemandEnabled && !spotEnabled {
		return nil, ErrNoQueuesEnabled
	}

	var familiesBuf [inlineFamilyCap]resolvedFamily
	var quotasBuf [inlineGuaranteeCap]normalizedReservedQuota
	families, reservedQuotas, wsQuotaByFam := collectQueueFamilies(
		familiesBuf[:0], quotasBuf[:0], capRes, pools, ws,
	)
	laneCfg := resolveQueueLaneConfig(ws, computeCfg)

	laneCount := 0
	if reservedEnabled {
		laneCount++
	}
	if onDemandEnabled {
		laneCount++
	}
	if spotEnabled {
		laneCount++
	}
	flavorCount := max(len(families), 1)
	flavorPool := make([]kueue.FlavorQuota, 0, flavorCount*laneCount)
	out := make([]WorkspaceQueueLane, 0, laneCount)

	if reservedEnabled {
		resFlavors := appendReservedFlavors(
			flavorPool, families, reservedQuotas, wsQuotaByFam, laneCfg.cpuQuota, laneCfg.memoryQuota,
		)
		n := len(resFlavors)
		resFlavors = resFlavors[:n:n]
		flavorPool = flavorPool[n:n:cap(flavorPool)]
		out = append(out, buildReservedQueueLane(resFlavors, laneCfg))
	}
	var elasticFamilies []resolvedFamily
	if onDemandEnabled || spotEnabled {
		access := namespacePoolAccess(ws.Spec.ResourcePools, pools, capRes)
		elasticFamilies = make([]resolvedFamily, 0, len(families))
		for _, rf := range families {
			if access.allows(rf.key) {
				elasticFamilies = append(elasticFamilies, rf)
			}
		}
	}
	if onDemandEnabled {
		var borrowByFamily map[string]int32
		if ws.Spec.Compute.OnDemand != nil {
			borrowByFamily = ws.Spec.Compute.OnDemand.BorrowLimitByFamily
		}
		odFlavors := appendElasticFlavors(flavorPool, elasticFamilies, borrowByFamily, laneCfg.cpuQuota, laneCfg.memoryQuota)
		n := len(odFlavors)
		odFlavors = odFlavors[:n:n]
		flavorPool = flavorPool[n:n:cap(flavorPool)]
		out = append(out, buildOnDemandQueueLane(odFlavors, laneCfg))
	}
	if spotEnabled {
		var borrowByFamily map[string]int32
		if ws.Spec.Compute.Spot != nil {
			borrowByFamily = ws.Spec.Compute.Spot.BorrowLimitByFamily
		}
		spotFlavors := appendElasticFlavors(flavorPool, elasticFamilies, borrowByFamily, laneCfg.cpuQuota, laneCfg.memoryQuota)
		out = append(out, buildSpotQueueLane(spotFlavors, laneCfg))
	}
	return out, nil
}

// EffectiveDefaultQueue resolves the effective default LocalQueue name for ws.
func EffectiveDefaultQueue(
	ws *v1.Workspace,
	desired []WorkspaceQueueLane,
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
	if ws != nil && ws.Spec.Compute != nil &&
		ws.Spec.Compute.DefaultQueue != "" && hasQueue(ws.Spec.Compute.DefaultQueue) {
		return ws.Spec.Compute.DefaultQueue
	}
	if def := strings.TrimSpace(computeCfg.DefaultQueue); def != "" && hasQueue(def) {
		return def
	}
	for _, candidate := range []string{naming.ReservedQueueName, naming.OndemandQueueName, naming.SpotQueueName} {
		if hasQueue(candidate) {
			return candidate
		}
	}
	if len(desired) > 0 {
		return desired[0].Name
	}
	return naming.OndemandQueueName
}

const (
	inlineFamilyCap    = 16
	inlineGuaranteeCap = 8
)

type resolvedFamily struct {
	key         familyKey
	flavorName  string
	gpuResource string
}

type normalizedReservedQuota struct {
	key   familyKey
	quota v1.WorkspaceReservedQuota
}

func lookupReservedQuota(
	fk familyKey,
	quotas []normalizedReservedQuota,
	wsQuotaByFam map[familyKey]v1.WorkspaceReservedQuota,
) (v1.WorkspaceReservedQuota, bool) {
	if wsQuotaByFam != nil {
		rq, ok := wsQuotaByFam[fk]
		return rq, ok
	}
	for _, g := range slices.Backward(quotas) {
		if g.key == fk {
			return g.quota, true
		}
	}
	return v1.WorkspaceReservedQuota{}, false
}

// poolAccess is the set of hardware families and isolated pool names a namespace may use,
// derived from spec.resourcePools. A nil poolAccess allows shared (non-pool-isolated) flavors only.
type poolAccess struct {
	families map[familyKey]bool
	pools    map[string]bool
}

func (a *poolAccess) allows(fk familyKey) bool {
	if fk.pool != "" {
		return a != nil && a.pools[fk.pool]
	}
	return a == nil || a.families[familyKey{gpuModel: fk.gpuModel, rdma: fk.rdma}]
}

func namespacePoolAccess(resourcePools []string, pools []v1.ResourcePool, capRes *ClusterCapacityResult) *poolAccess {
	if len(resourcePools) == 0 {
		return nil
	}
	access := &poolAccess{
		families: make(map[familyKey]bool, len(resourcePools)),
		pools:    make(map[string]bool, len(resourcePools)),
	}
	want := make(map[string]struct{}, len(resourcePools))
	for _, rp := range resourcePools {
		want[rp] = struct{}{}
		access.pools[rp] = true
	}
	for i := range pools {
		p := &pools[i]
		if _, ok := want[p.Name]; !ok {
			continue
		}
		// SEC-20: Tainted isolated pools grant access ONLY to their pool-isolated
		// flavor (access.pools[p.Name]), NEVER to the shared untainted family flavor.
		if len(p.Spec.Taints) == 0 {
			// Prefer node-resolved family from ComputeClusterCapacity (or HardwareCatalog)
			// before static poolFamilyKey so manual pools omitting spec.gpuModel keep RDMA accuracy.
			if fk, ok := capRes.lookupPoolFamily(p.Name); ok {
				access.families[familyKey{gpuModel: fk.gpuModel, rdma: fk.rdma}] = true
			} else if fk, ok := poolFamilyKey(p); ok {
				access.families[familyKey{gpuModel: fk.gpuModel, rdma: fk.rdma}] = true
			}
		}
		delete(want, p.Name)
		if len(want) == 0 {
			break
		}
	}
	return access
}

func resolvedFamiliesSorted(rs []resolvedFamily) bool {
	for i := 1; i < len(rs); i++ {
		a, b := rs[i-1].key, rs[i].key
		if a.gpuModel > b.gpuModel ||
			(a.gpuModel == b.gpuModel && a.rdma && !b.rdma) ||
			(a.gpuModel == b.gpuModel && a.rdma == b.rdma && a.pool > b.pool) {
			return false
		}
	}
	return true
}

func addElasticFamilies(addFamily func(familyKey, string, string), elastic *v1.WorkspaceElasticQueueSpec) {
	if elastic == nil {
		return
	}
	for famStr := range elastic.BorrowLimitByFamily {
		if fk, ok := parseFamilyKey(famStr); ok {
			addFamily(fk, "", "")
		}
	}
}

func sortResolvedFamilies(resolved []resolvedFamily) {
	if resolvedFamiliesSorted(resolved) {
		return
	}
	slices.SortFunc(resolved, func(a, b resolvedFamily) int {
		if a.key.gpuModel != b.key.gpuModel {
			return strings.Compare(a.key.gpuModel, b.key.gpuModel)
		}
		if a.key.rdma != b.key.rdma {
			if !a.key.rdma {
				return -1
			}
			return 1
		}
		return strings.Compare(a.key.pool, b.key.pool)
	})
}

func buildQueueGPUResourceResolver(
	capRes *ClusterCapacityResult,
	pools []v1.ResourcePool,
) (func(familyKey, string) string, []string) {
	var knownGPURes []string
	var modelGPURes map[string]string
	for i := range capRes.Flavors {
		fl := &capRes.Flavors[i]
		if fl.GPUResource != "" {
			if modelGPURes == nil {
				modelGPURes = make(map[string]string, len(capRes.Flavors))
			}
			m := normalizeGPUModel(fl.GPUModel)
			modelGPURes[m] = preferVendorGPUResource(modelGPURes[m], fl.GPUResource)
			if !slices.Contains(knownGPURes, fl.GPUResource) {
				knownGPURes = append(knownGPURes, fl.GPUResource)
			}
		}
	}
	resolve := func(fk familyKey, explicit string) string {
		if fk.gpuModel == "" || fk.gpuModel == naming.GPUModelCPU {
			return ""
		}
		if explicit != "" {
			return explicit
		}
		if res := modelGPURes[fk.gpuModel]; res != "" {
			return res
		}
		var rawPoolModel string
		for i := range pools {
			p := &pools[i]
			if fk.pool != "" && p.Name != fk.pool {
				continue
			}
			if pf, ok := poolFamilyKey(p); ok && pf.gpuModel == fk.gpuModel {
				rawPoolModel = p.Spec.GPUModel
				if strings.Contains(rawPoolModel, "/") {
					break
				}
			}
		}
		return inferPoolOrModelGPUResource(fk.gpuModel, rawPoolModel, knownGPURes, true)
	}
	return resolve, knownGPURes
}

func collectQueueFamilies(
	resolved []resolvedFamily,
	quotas []normalizedReservedQuota,
	capRes *ClusterCapacityResult,
	pools []v1.ResourcePool,
	ws *v1.Workspace,
) ([]resolvedFamily, []normalizedReservedQuota, map[familyKey]v1.WorkspaceReservedQuota) {
	var wsQuotaByFam map[familyKey]v1.WorkspaceReservedQuota
	var reservedQuotas []v1.WorkspaceReservedQuota
	if ws.Spec.Compute != nil && ws.Spec.Compute.Reserved != nil {
		reservedQuotas = ws.Spec.Compute.Reserved.Quotas
	}
	if n := len(reservedQuotas); n > cap(quotas) {
		wsQuotaByFam = make(map[familyKey]v1.WorkspaceReservedQuota, n)
	}

	capHint := len(capRes.Flavors) + len(reservedQuotas)
	if ws.Spec.Compute != nil {
		if ws.Spec.Compute.OnDemand != nil {
			capHint += len(ws.Spec.Compute.OnDemand.BorrowLimitByFamily)
		}
		if ws.Spec.Compute.Spot != nil {
			capHint += len(ws.Spec.Compute.Spot.BorrowLimitByFamily)
		}
	}
	if capHint > cap(resolved) {
		resolved = make([]resolvedFamily, 0, capHint)
	}

	resolveQueueGPURes, knownGPURes := buildQueueGPUResourceResolver(capRes, pools)

	addFamily := func(fk familyKey, flavor, gpuResource string) {
		gpuResource = resolveQueueGPURes(fk, gpuResource)
		for i := range resolved {
			if resolved[i].key == fk {
				resolved[i].gpuResource = preferVendorGPUResource(resolved[i].gpuResource, gpuResource)
				return
			}
		}
		if flavor == "" {
			flavor = naming.FlavorName(fk.gpuModel, fk.rdma)
			if fk.pool != "" {
				flavor = naming.BoundedName(flavor + "-" + naming.SanitizeName(fk.pool))
			}
		}
		resolved = append(resolved, resolvedFamily{
			key:         fk,
			flavorName:  flavor,
			gpuResource: gpuResource,
		})
	}

	for i := range capRes.Flavors {
		fl := &capRes.Flavors[i]
		fk := familyKey{gpuModel: normalizeGPUModel(fl.GPUModel), rdma: fl.RDMA, pool: fl.Pool}
		addFamily(fk, fl.Flavor, fl.GPUResource)
	}
	if len(capRes.Flavors) == 0 {
		for i := range pools {
			if fk, ok := poolFamilyKey(&pools[i]); ok {
				if len(pools[i].Spec.Taints) > 0 {
					fk.pool = pools[i].Name
				}
				addFamily(fk, "", inferPoolOrModelGPUResource(fk.gpuModel, pools[i].Spec.GPUModel, knownGPURes, false))
			}
		}
	}

	for _, rq := range reservedQuotas {
		fk := canonicalFamilyKey(rq.GPUModel, rq.RDMA)
		fk.pool = resolveReservedIsolatedPool(ws.Spec.ResourcePools, fk, pools, capRes)
		addFamily(fk, "", "")
		if wsQuotaByFam != nil {
			wsQuotaByFam[fk] = rq
		} else {
			quotas = append(quotas, normalizedReservedQuota{key: fk, quota: rq})
		}
	}
	if ws.Spec.Compute != nil {
		addElasticFamilies(addFamily, ws.Spec.Compute.OnDemand)
		addElasticFamilies(addFamily, ws.Spec.Compute.Spot)
	}

	// Enforce pool isolation: pool-isolated tainted flavors require explicit opt-in via
	// spec.resourcePools, and spec.resourcePools narrows eligible flavors to allowed pools.
	access := namespacePoolAccess(ws.Spec.ResourcePools, pools, capRes)
	kept := resolved[:0]
	for _, rf := range resolved {
		if rq, guaranteed := lookupReservedQuota(rf.key, quotas, wsQuotaByFam); (guaranteed && rq.GPUs > 0) || access.allows(rf.key) {
			kept = append(kept, rf)
		}
	}
	resolved = kept
	sortResolvedFamilies(resolved)
	return resolved, quotas, wsQuotaByFam
}

// resolveReservedIsolatedPool mirrors aggregateWorkspaceReservations so a Workspace
// targeting only tainted pool(s) of a hardware family binds its reserved quota to that
// isolated pool flavor instead of leaking a shared base-family flavor into its ClusterQueue.
func resolveReservedIsolatedPool(
	resourcePools []string,
	base familyKey,
	pools []v1.ResourcePool,
	capRes *ClusterCapacityResult,
) string {
	if len(resourcePools) == 0 {
		return ""
	}
	byName := make(map[string]*v1.ResourcePool, len(pools))
	for i := range pools {
		byName[pools[i].Name] = &pools[i]
	}
	var matchedIso string
	for _, rpName := range resourcePools {
		p := byName[rpName]
		if p == nil {
			continue
		}
		pf, ok := capRes.lookupPoolFamily(rpName)
		if !ok {
			pf, ok = poolFamilyKey(p)
		}
		if !ok || pf.gpuModel != base.gpuModel || pf.rdma != base.rdma {
			continue
		}
		if len(p.Spec.Taints) == 0 {
			return ""
		}
		if matchedIso == "" {
			matchedIso = rpName
		}
	}
	return matchedIso
}

func buildReservedQueueLane(
	flavors []kueue.FlavorQuota,
	laneCfg queueLaneConfig,
) WorkspaceQueueLane {
	return WorkspaceQueueLane{
		Name:                     naming.ReservedQueueName,
		DisplayName:              "Reserved (Pre-Paid Guaranteed)",
		QueueClass:               queueClassReserved,
		Cohort:                   laneCfg.cohort,
		DepartmentCohort:         laneCfg.departmentCohort,
		QueueingStrategy:         laneCfg.reservedStrategy,
		FairSharingWeight:        laneCfg.fairSharingWeight,
		StopPolicy:               laneCfg.stopPolicy,
		WithinClusterQueue:       policyLowerPrio,
		ReclaimWithinCohort:      policyAny,
		BorrowWithinCohortPolicy: policyNever,
		Flavors:                  flavors,
	}
}

func buildOnDemandQueueLane(
	flavors []kueue.FlavorQuota,
	laneCfg queueLaneConfig,
) WorkspaceQueueLane {
	return WorkspaceQueueLane{
		Name:                       naming.OndemandQueueName,
		DisplayName:                "On-Demand (Post-Paid Elastic)",
		QueueClass:                 queueClassOD,
		Cohort:                     laneCfg.cohort,
		DepartmentCohort:           laneCfg.departmentCohort,
		SharedClusterQueue:         laneCfg.sharedOnDemand,
		QueueingStrategy:           laneCfg.onDemandStrategy,
		FairSharingWeight:          laneCfg.onDemandWeight,
		StopPolicy:                 laneCfg.stopPolicy,
		WithinClusterQueue:         policyLowerPrio,
		ReclaimWithinCohort:        policyAny,
		BorrowWithinCohortPolicy:   policyLowerPrio,
		BorrowMaxPriorityThreshold: &defaultBorrowMaxPrioVal,
		Flavors:                    flavors,
	}
}

func buildSpotQueueLane(
	flavors []kueue.FlavorQuota,
	laneCfg queueLaneConfig,
) WorkspaceQueueLane {
	return WorkspaceQueueLane{
		Name:                     naming.SpotQueueName,
		DisplayName:              "Spot (Preemptible Opportunistic)",
		QueueClass:               queueClassSpot,
		Cohort:                   laneCfg.cohort,
		DepartmentCohort:         laneCfg.departmentCohort,
		SharedClusterQueue:       laneCfg.sharedSpot,
		QueueingStrategy:         laneCfg.spotStrategy,
		FairSharingWeight:        laneCfg.spotWeight,
		StopPolicy:               laneCfg.stopPolicy,
		WithinClusterQueue:       policyNever,
		ReclaimWithinCohort:      policyNever,
		BorrowWithinCohortPolicy: policyNever,
		Flavors:                  flavors,
	}
}

func appendReservedFlavors(
	dst []kueue.FlavorQuota,
	families []resolvedFamily,
	quotas []normalizedReservedQuota,
	wsQuotaByFam map[familyKey]v1.WorkspaceReservedQuota,
	cpuQuota, memoryQuota string,
) []kueue.FlavorQuota {
	for _, rf := range families {
		entry := kueue.FlavorQuota{
			Name:        rf.flavorName,
			GPUResource: rf.gpuResource,
		}
		if rq, ok := lookupReservedQuota(rf.key, quotas, wsQuotaByFam); ok {
			entry.NominalGPU = rq.GPUs
			entry.BorrowLimitPtr = &zeroBorrowLimit
			entry.LendingLimit = rq.LendingLimitGPUs
		} else if rf.key.gpuModel != naming.GPUModelCPU {
			entry.BorrowLimitPtr = &zeroBorrowLimit
		}
		if rf.key.gpuModel == naming.GPUModelCPU {
			if cpuQuota != "" {
				entry.NominalCPU = cpuQuota
				entry.BorrowCPULimit = &zeroStrBorrowLimit
			}
			if memoryQuota != "" {
				entry.NominalMemory = memoryQuota
				entry.BorrowMemLimit = &zeroStrBorrowLimit
			}
		}
		dst = append(dst, entry)
	}
	if len(dst) == 0 {
		entry := kueue.FlavorQuota{
			Name:       naming.GPUModelCPU,
			NominalGPU: 0,
		}
		if cpuQuota != "" {
			entry.NominalCPU = cpuQuota
			entry.BorrowCPULimit = &zeroStrBorrowLimit
		}
		if memoryQuota != "" {
			entry.NominalMemory = memoryQuota
			entry.BorrowMemLimit = &zeroStrBorrowLimit
		}
		dst = append(dst, entry)
	}
	return dst
}

func appendElasticFlavors(
	dst []kueue.FlavorQuota,
	families []resolvedFamily,
	borrowByFlavor map[string]int32,
	cpuQuota, memoryQuota string,
) []kueue.FlavorQuota {
	normLimits := normalizeBorrowLimits(borrowByFlavor)
	for _, rf := range families {
		entry := kueue.FlavorQuota{
			Name:           rf.flavorName,
			GPUResource:    rf.gpuResource,
			NominalGPU:     0,
			BorrowLimitPtr: lookupFamilyLimit(borrowByFlavor, normLimits, rf),
		}
		if rf.key.gpuModel == naming.GPUModelCPU {
			if cpuQuota != "" {
				entry.NominalCPU = cpuQuota
			}
			if memoryQuota != "" {
				entry.NominalMemory = memoryQuota
			}
		}
		dst = append(dst, entry)
	}
	if len(dst) == 0 {
		entry := kueue.FlavorQuota{
			Name:       naming.GPUModelCPU,
			NominalGPU: 0,
		}
		if cpuQuota != "" {
			entry.NominalCPU = cpuQuota
		}
		if memoryQuota != "" {
			entry.NominalMemory = memoryQuota
		}
		dst = append(dst, entry)
	}
	return dst
}

func normalizeBorrowLimits(raw map[string]int32) map[familyKey]int32 {
	if len(raw) == 0 {
		return nil
	}
	norm := make(map[familyKey]int32, len(raw))
	for k, v := range raw {
		// SEC-14: Defense-in-depth clamp negative limits to 0 so invalid values
		// never drop borrowingLimit into unlimited borrowing.
		v = max(v, 0)
		if fk, ok := parseFamilyKey(k); ok {
			base := familyKey{gpuModel: fk.gpuModel, rdma: fk.rdma}
			if existing, dup := norm[base]; !dup || v < existing {
				norm[base] = v
			}
		}
	}
	return norm
}

func lookupFamilyLimit(byFlavor map[string]int32, normLimits map[familyKey]int32, rf resolvedFamily) *int32 {
	if len(byFlavor) == 0 {
		return nil
	}
	if lim, ok := byFlavor[rf.flavorName]; ok {
		v := max(lim, 0)
		return &v
	}
	baseKey := familyKey{gpuModel: rf.key.gpuModel, rdma: rf.key.rdma}
	if lim, ok := normLimits[baseKey]; ok {
		v := max(lim, 0)
		return &v
	}
	return nil
}

func resolveHotSpareNodes(opts ClusterCapacityOptions, acc *familyAcc, k familyKey) int32 {
	if k.gpuModel == naming.GPUModelCPU {
		return 0
	}
	var spare int32
	if acc.hasHotSpare {
		spare = acc.hotSpareNodes
	}
	if (!acc.hasHotSpare || acc.hasDefaultHotSparePool) && acc.reservedGPUs > 0 {
		if opts.DefaultHotSpareNodes > spare {
			spare = opts.DefaultHotSpareNodes
		}
	}
	return spare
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
		if p, ok := pIdx.byPoolLabel[pName]; ok {
			return p
		}
	}
	if len(pIdx.customMatchers) > 0 {
		nodeLabels := labels.Set(n.Labels)
		for _, m := range pIdx.customMatchers {
			if m.sel.Matches(nodeLabels) {
				return m.pool
			}
		}
	}
	if apName := n.Labels[naming.LabelAutoPool]; apName != "" {
		if p, ok := pIdx.byAutoLabel[apName]; ok {
			return p
		}
	}
	return nil
}

func nodeIdentityFromGPUInfo(n *corev1.Node, gpuRes corev1.ResourceName, gpuCount int32) (gpuModel string, rdma bool) {
	gpuModel = strings.TrimSpace(n.Labels[naming.LabelGPUModel])
	if gpuModel == "" {
		rawModel := instancetype.NodeGPUModel(n)
		switch {
		case rawModel != "":
			gpuModel = naming.GPUSlug(rawModel)
		case gpuCount > 0:
			if gpuRes != "" && gpuRes != instancetype.ResourceGPU {
				gpuModel = naming.GPUSlugFromResourceName(string(gpuRes))
			} else {
				gpuModel = naming.GPUSlug("")
			}
		default:
			gpuModel = naming.GPUModelCPU
		}
	} else {
		gpuModel = normalizeGPUModel(gpuModel)
	}
	if gpuModel == naming.GPUModelCPU {
		return naming.GPUModelCPU, false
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

func nodeIdentityWithGPU(n *corev1.Node, gpuResources []string) (gpuModel string, rdma bool) {
	if strings.TrimSpace(n.Labels[naming.LabelGPUModel]) != "" {
		return nodeIdentityFromGPUInfo(n, "", 0)
	}
	gpuRes, gpuCount := instancetype.NodeGPUInfo(n, gpuResources...)
	return nodeIdentityFromGPUInfo(n, gpuRes, gpuCount)
}

func poolFamilyKey(p *v1.ResourcePool) (familyKey, bool) {
	return poolFamilyKeyWithMatcher(poolMatcher{pool: p}, nil, nil)
}

func poolFamilyKeyWithMatcher(
	m poolMatcher,
	nodes []corev1.Node,
	gpuResources []string,
) (familyKey, bool) {
	p := m.pool
	if p == nil {
		return familyKey{}, false
	}
	if model := strings.TrimSpace(p.Spec.GPUModel); model != "" {
		return canonicalFamilyKey(model, p.Spec.RDMA), true
	}
	if model := strings.TrimSpace(p.Spec.NodeSelector[naming.LabelGPUModel]); model != "" {
		rdma := p.Spec.RDMA || p.Spec.NodeSelector[naming.LabelNetworkRDMA] == valueTrue
		return canonicalFamilyKey(model, rdma), true
	}
	if len(nodes) > 0 {
		if m.labelKey != "" {
			for i := range nodes {
				if nodes[i].Labels[m.labelKey] == m.labelVal {
					model, rdma := nodeIdentityWithGPU(&nodes[i], gpuResources)
					return familyKey{gpuModel: model, rdma: rdma}, true
				}
			}
		} else if m.sel != nil {
			for i := range nodes {
				if m.sel.Matches(labels.Set(nodes[i].Labels)) {
					model, rdma := nodeIdentityWithGPU(&nodes[i], gpuResources)
					return familyKey{gpuModel: model, rdma: rdma}, true
				}
			}
		}
	}
	if model := instancetype.FirstNodeLabel(
		p.Spec.NodeSelector,
		naming.LabelGPUProduct,
		"gpu.nvidia.com/model",
		"amd.com/gpu.product-name",
		"huawei.com/ascend-type",
		"accelerator",
		"workspace.scclabs.dev/gpu-type",
	); model != "" {
		rdma := p.Spec.RDMA || p.Spec.NodeSelector[naming.LabelNetworkRDMA] == valueTrue
		return familyKey{gpuModel: normalizeGPUModel(model), rdma: rdma}, true
	}
	trimmed := strings.TrimPrefix(p.Name, "elastic-")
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

func canonicalFamilyKey(gpuModel string, rdma bool) familyKey {
	m := normalizeGPUModel(gpuModel)
	if m == naming.GPUModelCPU {
		return familyKey{gpuModel: naming.GPUModelCPU, rdma: false}
	}
	return familyKey{gpuModel: m, rdma: rdma}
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
		return canonicalFamilyKey(base, true), true
	}
	return canonicalFamilyKey(s, false), true
}

// FlavorFamilyKey converts a Kueue ResourceFlavor name (e.g. "h800-rdma" or
// pool-isolated "h800-rdma-pool-vip") into its normalized hardware family key
// (e.g. "h800-rdma") (BUG-15).
func FlavorFamilyKey(flavorName string) (string, bool) {
	s := naming.SanitizeName(strings.TrimSpace(flavorName))
	if s == "" {
		return "", false
	}
	if s == naming.GPUModelCPU || strings.HasPrefix(s, naming.GPUModelCPU+"-") {
		return naming.GPUModelCPU, true
	}
	if slug, ok := naming.GPUSlugPrefix(s); ok {
		if s == slug+"-rdma" || strings.HasPrefix(s, slug+"-rdma-") {
			return naming.HardwareFamilyKey(slug, true), true
		}
		return naming.HardwareFamilyKey(slug, false), true
	}
	if base, ok := strings.CutSuffix(s, "-rdma"); ok && base != "" {
		return naming.HardwareFamilyKey(normalizeGPUModel(base), true), true
	}
	if before, _, hasRDMA := strings.Cut(s, "-rdma-"); hasRDMA && before != "" {
		return naming.HardwareFamilyKey(normalizeGPUModel(before), true), true
	}
	if fk, ok := parseFamilyKey(s); ok {
		return naming.HardwareFamilyKey(fk.gpuModel, fk.rdma), true
	}
	return "", false
}

func normalizedLabels(gpuModel string, rdma bool) map[string]string {
	if gpuModel == naming.GPUModelCPU {
		return map[string]string{
			naming.LabelGPUModel: naming.GPUModelCPU,
		}
	}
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
		if a.rdma != b.rdma {
			if !a.rdma {
				return -1
			}
			return 1
		}
		return strings.Compare(a.pool, b.pool)
	})
	return keys
}
