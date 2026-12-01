// Package capacity implements pure, cluster-free N+1 hot-spare accounting,
// capacity safety invariant evaluation, and Kueue ClusterQueue/LocalQueue
// derivation for Workspace computeQuotas, spotQuota, and subQueues.
package capacity

import (
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/resourcepool"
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

// ClusterCapacityOptions configures N+1 hot-spare defaults for cluster-level
// capacity projection onto the internal root Kueue Cohort (root-gpu-pool).
type ClusterCapacityOptions struct {
	DefaultHotSpareNodes int32
}

// FlavorStatus summarizes the observed physical capacity, hot-spare buffer,
// workspace reservations, and shared cohort headroom of one Kueue ResourceFlavor.
type FlavorStatus struct {
	Flavor                string
	GPUModel              string
	RDMA                  bool
	Provisioning          string
	HealthyNodes          int32
	SchedulableGPUs       int32
	HotSpareGPUs          int32
	ReservedWorkspaceGPUs int32
	EffectiveCohortGPUs   int32
	SellableGuaranteeGPUs int32
	DegradedShortfallGPUs int32
}

// FlavorProjection holds the Kueue ResourceFlavor metadata and Cohort quota derived
// for one (gpuModel, rdma, provisioning) tuple.
type FlavorProjection struct {
	Name                string
	GPUModel            string
	RDMA                bool
	Provisioning        string
	NodeLabels          map[string]string
	Taints              []v1.ResourcePoolTaint
	EffectiveCohortGPUs int32
	AdmissionCheck      string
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

// WorkspaceQueueSpec describes one Kueue ClusterQueue + LocalQueue pair projected for a Workspace.
type WorkspaceQueueSpec struct {
	Name                       string
	DisplayName                string
	QueueClass                 string // "OnDemand" | "Spot"
	Cohort                     string
	WithinClusterQueue         string
	ReclaimWithinCohort        string
	BorrowWithinCohortPolicy   string
	BorrowMaxPriorityThreshold *int32
	FlavorFungibility          *kf.FlavorFungibilitySpec
	Flavors                    []kf.FlavorQuota
	AdmissionChecks            []kf.AdmissionCheckRule
}

type familyKey struct {
	gpuModel string
	rdma     bool
}

type onDemandAcc struct {
	healthyNodes  int32
	schedGPUs     int32
	maxGPUPerNode int32
	reservedGPUs  int32
	hotSpareNodes int32
	hasHotSpare   bool
	owningPool    *v1.ResourcePool
}

type tidalAcc struct {
	schedNodes int32
	schedGPUs  int32
	taints     []v1.ResourcePoolTaint
	nodeLabels map[string]string
	owningPool *v1.ResourcePool
}

type iaasSpotAcc struct {
	capGPUs        int32
	admissionCheck string
	taints         []v1.ResourcePoolTaint
	nodeLabels     map[string]string
	owningPool     *v1.ResourcePool
}

// ComputeClusterCapacity evaluates N+1 hot spares, the capacity safety invariant,
// shared elastic headroom, and live tidal/IaaS spot capacities across the cluster.
func ComputeClusterCapacity(
	opts ClusterCapacityOptions,
	nodes []corev1.Node,
	pools []v1.ResourcePool,
	workspaces []v1.Workspace,
) ClusterCapacityResult {
	onDemandByFam := map[familyKey]*onDemandAcc{}
	getOD := func(k familyKey) *onDemandAcc {
		if acc, ok := onDemandByFam[k]; ok {
			return acc
		}
		acc := &onDemandAcc{}
		onDemandByFam[k] = acc
		return acc
	}
	tidalByFam := map[familyKey]*tidalAcc{}
	iaasByFam := map[familyKey]*iaasSpotAcc{}

	indexPools(pools, nodes, getOD, tidalByFam, iaasByFam)
	scanHealthyOnDemandNodes(nodes, pools, getOD)
	aggregateWorkspaceReservations(workspaces, getOD)

	return buildClusterCapacityResult(opts, onDemandByFam, tidalByFam, iaasByFam)
}

func indexPools(
	pools []v1.ResourcePool,
	nodes []corev1.Node,
	getOD func(familyKey) *onDemandAcc,
	tidalByFam map[familyKey]*tidalAcc,
	iaasByFam map[familyKey]*iaasSpotAcc,
) {
	for i := range pools {
		p := &pools[i]
		prov := resourcepool.EffectiveProvisioning(&p.Spec)
		k, ok := poolFamilyKey(p, nodes)
		if !ok {
			continue
		}
		switch prov {
		case naming.ProvisioningOnDemand:
			acc := getOD(k)
			if acc.owningPool == nil {
				acc.owningPool = p
			}
			if p.Spec.HotSpareNodes != nil {
				if !acc.hasHotSpare || *p.Spec.HotSpareNodes > acc.hotSpareNodes {
					acc.hotSpareNodes = *p.Spec.HotSpareNodes
					acc.hasHotSpare = true
				}
			}
		case naming.ProvisioningTidal:
			acc, exists := tidalByFam[k]
			if !exists {
				acc = &tidalAcc{
					nodeLabels: normalizedLabels(k.gpuModel, k.rdma, naming.ProvisioningTidal),
					owningPool: p,
				}
				tidalByFam[k] = acc
			}
			eff := resourcepool.EffectivePoolSpec(p)
			acc.taints = mergePoolTaints(acc.taints, ensureTidalTaints(eff.Taints))
			if resourcepool.IsPoolAcceptingNewWorkloads(p) {
				acc.schedNodes += p.Status.SchedulableNodes
				acc.schedGPUs += p.Status.SchedulableGPU
			}
		case naming.ProvisioningIaaSSpot:
			acc, exists := iaasByFam[k]
			if !exists {
				acc = &iaasSpotAcc{
					nodeLabels: normalizedLabels(k.gpuModel, k.rdma, naming.ProvisioningIaaSSpot),
					owningPool: p,
				}
				iaasByFam[k] = acc
			}
			eff := resourcepool.EffectivePoolSpec(p)
			acc.taints = mergePoolTaints(acc.taints, ensureIaaSSpotTaints(eff.Taints))
			if ac := iaasAdmissionCheck(p); acc.admissionCheck == "" && ac != "" {
				acc.admissionCheck = ac
			}
			if p.Spec.IaaSSpot != nil && p.Spec.IaaSSpot.CapGPUs > 0 {
				acc.capGPUs += p.Spec.IaaSSpot.CapGPUs
			} else {
				acc.capGPUs += p.Status.SchedulableGPU
			}
		}
	}
}

func scanHealthyOnDemandNodes(nodes []corev1.Node, pools []v1.ResourcePool, getOD func(familyKey) *onDemandAcc) {
	for i := range nodes {
		n := &nodes[i]
		if !isHealthySchedulableNode(n) {
			continue
		}
		matchedPool := matchingPoolForNode(n, pools)
		gpuModel, rdma, prov := nodeIdentity(n, matchedPool)
		if prov != naming.ProvisioningOnDemand {
			continue
		}
		if matchedPool == nil &&
			(n.Labels[naming.LabelPool] != "" || instancetype.NodeHasTaintKey(n, naming.TaintDedicatedPool)) {
			continue
		}
		k := familyKey{gpuModel: gpuModel, rdma: rdma}
		acc := getOD(k)
		acc.healthyNodes++
		gpus := instancetype.NodeGPUCount(n)
		acc.schedGPUs += gpus
		if gpus > acc.maxGPUPerNode {
			acc.maxGPUPerNode = gpus
		}
	}
}

func aggregateWorkspaceReservations(workspaces []v1.Workspace, getOD func(familyKey) *onDemandAcc) {
	for i := range workspaces {
		ws := &workspaces[i]
		if !ws.DeletionTimestamp.IsZero() {
			continue
		}
		if ws.Spec.Compute == nil {
			continue
		}
		for _, cq := range ws.Spec.Compute.Guarantees {
			gpuModel := normalizeGPUModel(cq.GPUModel)
			k := familyKey{gpuModel: gpuModel, rdma: cq.RDMA}
			acc := getOD(k)
			acc.reservedGPUs += cq.GuaranteedGPUs
		}
	}
}

func buildClusterCapacityResult(
	opts ClusterCapacityOptions,
	onDemandByFam map[familyKey]*onDemandAcc,
	tidalByFam map[familyKey]*tidalAcc,
	iaasByFam map[familyKey]*iaasSpotAcc,
) ClusterCapacityResult {
	totalFlavors := len(onDemandByFam) + len(tidalByFam) + len(iaasByFam)
	var (
		statuses      = make([]FlavorStatus, 0, totalFlavors)
		projections   = make([]FlavorProjection, 0, totalFlavors)
		invariantOK   = true
		anyDegraded   = false
		oversubNames  []string
		degradedNames []string
	)

	for _, k := range sortedFamilyKeys(onDemandByFam) {
		acc := onDemandByFam[k]
		flavorName := naming.FlavorName(k.gpuModel, k.rdma, naming.ProvisioningOnDemand)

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

		statuses = append(statuses, FlavorStatus{
			Flavor:                flavorName,
			GPUModel:              k.gpuModel,
			RDMA:                  k.rdma,
			Provisioning:          naming.ProvisioningOnDemand,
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
			RDMA:                k.rdma,
			Provisioning:        naming.ProvisioningOnDemand,
			NodeLabels:          normalizedLabels(k.gpuModel, k.rdma, naming.ProvisioningOnDemand),
			EffectiveCohortGPUs: effectiveCohort,
			OwningPool:          acc.owningPool,
		})
	}

	for _, k := range sortedFamilyKeys(tidalByFam) {
		acc := tidalByFam[k]
		flavorName := naming.FlavorName(k.gpuModel, k.rdma, naming.ProvisioningTidal)
		statuses = append(statuses, FlavorStatus{
			Flavor:              flavorName,
			GPUModel:            k.gpuModel,
			RDMA:                k.rdma,
			Provisioning:        naming.ProvisioningTidal,
			HealthyNodes:        acc.schedNodes,
			SchedulableGPUs:     acc.schedGPUs,
			EffectiveCohortGPUs: acc.schedGPUs,
		})
		projections = append(projections, FlavorProjection{
			Name:                flavorName,
			GPUModel:            k.gpuModel,
			RDMA:                k.rdma,
			Provisioning:        naming.ProvisioningTidal,
			NodeLabels:          acc.nodeLabels,
			Taints:              acc.taints,
			EffectiveCohortGPUs: acc.schedGPUs,
			OwningPool:          acc.owningPool,
		})
	}

	for _, k := range sortedFamilyKeys(iaasByFam) {
		acc := iaasByFam[k]
		flavorName := naming.FlavorName(k.gpuModel, k.rdma, naming.ProvisioningIaaSSpot)
		statuses = append(statuses, FlavorStatus{
			Flavor:              flavorName,
			GPUModel:            k.gpuModel,
			RDMA:                k.rdma,
			Provisioning:        naming.ProvisioningIaaSSpot,
			SchedulableGPUs:     acc.capGPUs,
			EffectiveCohortGPUs: acc.capGPUs,
		})
		projections = append(projections, FlavorProjection{
			Name:                flavorName,
			GPUModel:            k.gpuModel,
			RDMA:                k.rdma,
			Provisioning:        naming.ProvisioningIaaSSpot,
			NodeLabels:          acc.nodeLabels,
			Taints:              acc.taints,
			EffectiveCohortGPUs: acc.capGPUs,
			AdmissionCheck:      acc.admissionCheck,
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

// BuildWorkspaceQueues constructs the desired Kueue queue specifications
// (ondemand, optional spot waterfall, and any custom subQueues) for ws.
func BuildWorkspaceQueues(
	ws *v1.Workspace,
	capRes *ClusterCapacityResult,
	pools []v1.ResourcePool,
) []WorkspaceQueueSpec {
	if ws == nil || ws.Name == "" {
		return nil
	}
	if capRes == nil {
		capRes = &ClusterCapacityResult{}
	}

	qctx := collectQueueFamilies(capRes, pools, ws)
	thresh := naming.DefaultBorrowMaxPriorityThreshold

	out := []WorkspaceQueueSpec{
		buildOnDemandQueueSpec(
			naming.OndemandQueueName,
			"On-Demand (Guaranteed + Elastic)",
			buildOnDemandFlavors(qctx, qctx.wsQuotaByFam, nil),
			thresh,
		),
	}

	spot := (*v1.WorkspaceSpotQuota)(nil)
	if ws.Spec.Compute != nil {
		spot = ws.Spec.Compute.Spot
	}
	allowTidal := spot == nil || spot.AllowTidal == nil || *spot.AllowTidal
	allowIaaS := spot != nil && spot.AllowIaaSSpot != nil && *spot.AllowIaaSSpot
	spotEnabled := spot == nil || spot.Enabled == nil || *spot.Enabled

	if spotEnabled {
		var borrowByFamily map[string]int32
		if spot != nil {
			borrowByFamily = spot.BorrowLimitByFamily
		}
		out = append(out, buildSpotQueueSpec(
			naming.SpotQueueName,
			"Spot & Tidal (Preemptible Waterfall)",
			borrowByFamily,
			allowTidal,
			allowIaaS,
			qctx,
		))
	}

	return append(out, buildCustomSubQueues(ws, qctx, allowTidal, allowIaaS, thresh)...)
}

type queueFamilyContext struct {
	famKeys        []familyKey
	tidalAvailable map[familyKey]bool
	iaasAvailable  map[familyKey]bool
	iaasChecks     map[familyKey]string
	wsQuotaByFam   map[familyKey]v1.WorkspaceComputeQuota
	access         poolAccess
}

// onDemandAllowed reports whether the workspace may use the on-demand flavor
// of fk: either it holds a guarantee there or one of its pools provides it.
func (q *queueFamilyContext) onDemandAllowed(fk familyKey) bool {
	_, guaranteed := q.wsQuotaByFam[fk]
	return guaranteed || q.access.allows(fk, naming.ProvisioningOnDemand)
}

// poolAccess is the set of (family, provisioning) pairs a workspace may use,
// derived from spec.resourcePools. A nil poolAccess allows every pool.
type poolAccess map[familyKey]map[string]bool

func (a poolAccess) allows(fk familyKey, prov string) bool {
	return a == nil || a[fk][prov]
}

func workspacePoolAccess(ws *v1.Workspace, pools []v1.ResourcePool) poolAccess {
	if len(ws.Spec.ResourcePools) == 0 {
		return nil
	}
	access := poolAccess{}
	for i := range pools {
		p := &pools[i]
		if !slices.Contains(ws.Spec.ResourcePools, p.Name) {
			continue
		}
		fk, ok := poolFamilyKey(p, nil)
		if !ok {
			continue
		}
		if access[fk] == nil {
			access[fk] = map[string]bool{}
		}
		access[fk][resourcepool.EffectiveProvisioning(&p.Spec)] = true
	}
	return access
}

func collectQueueFamilies(
	capRes *ClusterCapacityResult,
	pools []v1.ResourcePool,
	ws *v1.Workspace,
) queueFamilyContext {
	qctx := queueFamilyContext{
		tidalAvailable: map[familyKey]bool{},
		iaasAvailable:  map[familyKey]bool{},
		iaasChecks:     map[familyKey]string{},
		wsQuotaByFam:   map[familyKey]v1.WorkspaceComputeQuota{},
	}
	families := map[familyKey]bool{}

	for _, fl := range capRes.Flavors {
		fk := familyKey{gpuModel: normalizeGPUModel(fl.GPUModel), rdma: fl.RDMA}
		families[fk] = true
		switch fl.Provisioning {
		case naming.ProvisioningTidal:
			qctx.tidalAvailable[fk] = true
		case naming.ProvisioningIaaSSpot:
			qctx.iaasAvailable[fk] = true
		}
	}
	for _, proj := range capRes.Projections {
		if proj.Provisioning == naming.ProvisioningIaaSSpot && proj.AdmissionCheck != "" {
			fk := familyKey{gpuModel: normalizeGPUModel(proj.GPUModel), rdma: proj.RDMA}
			if qctx.iaasChecks[fk] == "" {
				qctx.iaasChecks[fk] = proj.AdmissionCheck
			}
		}
	}

	mergePoolQueueFamilies(families, &qctx, pools, len(capRes.Flavors) > 0)
	mergeWorkspaceQueueFamilies(families, &qctx, ws)

	// spec.resourcePools narrows the flavors to the pools the workspace may use,
	// so Kueue itself refuses to place its workloads anywhere else.
	if qctx.access = workspacePoolAccess(ws, pools); qctx.access != nil {
		for fk := range families {
			_, guaranteed := qctx.wsQuotaByFam[fk]
			if !guaranteed && qctx.access[fk] == nil {
				delete(families, fk)
			}
		}
		for fk := range qctx.tidalAvailable {
			qctx.tidalAvailable[fk] = qctx.tidalAvailable[fk] && qctx.access.allows(fk, naming.ProvisioningTidal)
		}
		for fk := range qctx.iaasAvailable {
			qctx.iaasAvailable[fk] = qctx.iaasAvailable[fk] && qctx.access.allows(fk, naming.ProvisioningIaaSSpot)
		}
	}
	qctx.famKeys = sortedFamilyKeys(families)
	return qctx
}

func mergePoolQueueFamilies(
	families map[familyKey]bool,
	qctx *queueFamilyContext,
	pools []v1.ResourcePool,
	hasClusterFlavors bool,
) {
	for i := range pools {
		p := &pools[i]
		prov := resourcepool.EffectiveProvisioning(&p.Spec)
		fk, ok := poolFamilyKey(p, nil)
		if !ok {
			continue
		}
		if prov == naming.ProvisioningIaaSSpot && iaasAdmissionCheck(p) != "" {
			recordPoolAdmissionCheck(families, qctx.iaasChecks, fk, iaasAdmissionCheck(p), hasClusterFlavors)
		}
		if hasClusterFlavors && (prov == naming.ProvisioningOnDemand || p.Spec.GPUModel == "") {
			continue
		}
		families[fk] = true
		switch prov {
		case naming.ProvisioningTidal:
			qctx.tidalAvailable[fk] = true
		case naming.ProvisioningIaaSSpot:
			qctx.iaasAvailable[fk] = true
		}
	}
}

func recordPoolAdmissionCheck(
	families map[familyKey]bool,
	iaasChecks map[familyKey]string,
	fk familyKey,
	checkName string,
	hasClusterFlavors bool,
) {
	if families[fk] || !hasClusterFlavors {
		if iaasChecks[fk] == "" {
			iaasChecks[fk] = checkName
		}
		return
	}
	for existingFK := range families {
		if existingFK.gpuModel == fk.gpuModel && iaasChecks[existingFK] == "" {
			iaasChecks[existingFK] = checkName
		}
	}
}

func mergeWorkspaceQueueFamilies(
	families map[familyKey]bool,
	qctx *queueFamilyContext,
	ws *v1.Workspace,
) {
	if ws.Spec.Compute != nil {
		for _, cq := range ws.Spec.Compute.Guarantees {
			fk := familyKey{gpuModel: normalizeGPUModel(cq.GPUModel), rdma: cq.RDMA}
			families[fk] = true
			qctx.wsQuotaByFam[fk] = cq
		}
		if ws.Spec.Compute.Spot != nil {
			for famStr := range ws.Spec.Compute.Spot.BorrowLimitByFamily {
				if fk, ok := parseFamilyKey(famStr); ok {
					families[fk] = true
				}
			}
		}
		for _, sq := range ws.Spec.Compute.SubQueues {
			for famStr := range sq.BorrowLimitByFamily {
				if fk, ok := parseFamilyKey(famStr); ok {
					families[fk] = true
				}
			}
		}
	}
}

func buildCustomSubQueues(
	ws *v1.Workspace,
	qctx queueFamilyContext,
	allowTidal, allowIaaS bool,
	thresh int32,
) []WorkspaceQueueSpec {
	seenSub := map[string]bool{
		naming.OndemandQueueName: true,
		naming.SpotQueueName:     true,
	}
	var out []WorkspaceQueueSpec
	if ws.Spec.Compute == nil {
		return nil
	}
	for _, sq := range ws.Spec.Compute.SubQueues {
		name := strings.TrimSpace(sq.Name)
		if name == "" || seenSub[name] {
			continue
		}
		seenSub[name] = true
		if strings.EqualFold(strings.TrimSpace(sq.QueueClass), queueClassSpot) {
			out = append(out, buildSpotQueueSpec(
				name, name, sq.BorrowLimitByFamily, allowTidal, allowIaaS, qctx,
			))
			continue
		}
		out = append(out, buildOnDemandQueueSpec(
			name, name, buildOnDemandFlavors(qctx, nil, sq.BorrowLimitByFamily), thresh,
		))
	}
	return out
}

func buildOnDemandQueueSpec(
	name, displayName string,
	flavors []kf.FlavorQuota,
	thresh int32,
) WorkspaceQueueSpec {
	return WorkspaceQueueSpec{
		Name:                       name,
		DisplayName:                displayName,
		QueueClass:                 queueClassOD,
		Cohort:                     naming.RootCohort,
		WithinClusterQueue:         policyLowerPrio,
		ReclaimWithinCohort:        policyAny,
		BorrowWithinCohortPolicy:   policyLowerPrio,
		BorrowMaxPriorityThreshold: &thresh,
		Flavors:                    flavors,
	}
}

func buildSpotQueueSpec(
	name, displayName string,
	borrowByFlavor map[string]int32,
	allowTidal, allowIaaS bool,
	qctx queueFamilyContext,
) WorkspaceQueueSpec {
	flavors, checks := buildSpotWaterfallFlavors(qctx, borrowByFlavor, allowTidal, allowIaaS)
	return WorkspaceQueueSpec{
		Name:                     name,
		DisplayName:              displayName,
		QueueClass:               queueClassSpot,
		Cohort:                   naming.RootCohort,
		WithinClusterQueue:       policyNever,
		ReclaimWithinCohort:      policyNever,
		BorrowWithinCohortPolicy: policyNever,
		FlavorFungibility: &kf.FlavorFungibilitySpec{
			WhenCanBorrow:  "MayStopSearch",
			WhenCanPreempt: "TryNextFlavor",
		},
		Flavors:         flavors,
		AdmissionChecks: checks,
	}
}

func buildOnDemandFlavors(
	qctx queueFamilyContext,
	wsQuotaByFam map[familyKey]v1.WorkspaceComputeQuota,
	borrowOverrides map[string]int32,
) []kf.FlavorQuota {
	flavors := make([]kf.FlavorQuota, 0, len(qctx.famKeys))
	for _, fk := range qctx.famKeys {
		if !qctx.onDemandAllowed(fk) {
			continue
		}
		entry := kf.FlavorQuota{
			Name: naming.FlavorName(fk.gpuModel, fk.rdma, naming.ProvisioningOnDemand),
		}
		if cq, ok := wsQuotaByFam[fk]; ok {
			entry.NominalGPU = cq.GuaranteedGPUs
			entry.BorrowLimitPtr = cq.BorrowLimitGPUs
			entry.LendingLimit = cq.LendingLimitGPUs
		} else if borrowOverrides != nil {
			entry.BorrowLimitPtr = lookupFamilyLimit(borrowOverrides, fk)
		}
		flavors = append(flavors, entry)
	}
	if len(flavors) == 0 {
		flavors = append(flavors, kf.FlavorQuota{
			Name:       naming.FlavorName(naming.GPUModelCPU, false, naming.ProvisioningOnDemand),
			NominalGPU: 0,
		})
	}
	return flavors
}

func buildSpotWaterfallFlavors(
	qctx queueFamilyContext,
	borrowByFlavor map[string]int32,
	allowTidal, allowIaaS bool,
) ([]kf.FlavorQuota, []kf.AdmissionCheckRule) {
	spotFlavors := make([]kf.FlavorQuota, 0, len(qctx.famKeys)*3)
	checksByName := map[string][]string{}
	for _, fk := range qctx.famKeys {
		borrowLimit := lookupFamilyLimit(borrowByFlavor, fk)
		if qctx.onDemandAllowed(fk) {
			spotFlavors = append(spotFlavors, kf.FlavorQuota{
				Name:           naming.FlavorName(fk.gpuModel, fk.rdma, naming.ProvisioningOnDemand),
				NominalGPU:     0,
				BorrowLimitPtr: borrowLimit,
			})
		}
		if allowTidal && qctx.tidalAvailable[fk] {
			spotFlavors = append(spotFlavors, kf.FlavorQuota{
				Name:           naming.FlavorName(fk.gpuModel, fk.rdma, naming.ProvisioningTidal),
				NominalGPU:     0,
				BorrowLimitPtr: borrowLimit,
			})
		}
		if allowIaaS && qctx.iaasAvailable[fk] {
			iaasFlavor := naming.FlavorName(fk.gpuModel, fk.rdma, naming.ProvisioningIaaSSpot)
			spotFlavors = append(spotFlavors, kf.FlavorQuota{
				Name:           iaasFlavor,
				NominalGPU:     0,
				BorrowLimitPtr: borrowLimit,
			})
			if ac := qctx.iaasChecks[fk]; ac != "" {
				checksByName[ac] = append(checksByName[ac], iaasFlavor)
			}
		}
	}
	if len(spotFlavors) == 0 {
		spotFlavors = append(spotFlavors, kf.FlavorQuota{
			Name:       naming.FlavorName(naming.GPUModelCPU, false, naming.ProvisioningOnDemand),
			NominalGPU: 0,
		})
	}
	checkNames := make([]string, 0, len(checksByName))
	for name := range checksByName {
		checkNames = append(checkNames, name)
	}
	slices.Sort(checkNames)
	rules := make([]kf.AdmissionCheckRule, 0, len(checkNames))
	for _, name := range checkNames {
		fls := checksByName[name]
		slices.Sort(fls)
		rules = append(rules, kf.AdmissionCheckRule{Name: name, OnFlavors: fls})
	}
	return spotFlavors, rules
}

func lookupFamilyLimit(byFlavor map[string]int32, fk familyKey) *int32 {
	if len(byFlavor) == 0 {
		return nil
	}
	famStr := naming.HardwareFamilyKey(fk.gpuModel, fk.rdma)
	if lim, ok := byFlavor[famStr]; ok {
		v := lim
		return &v
	}
	if lim, ok := byFlavor[fk.gpuModel]; ok {
		v := lim
		return &v
	}
	return nil
}

func iaasAdmissionCheck(p *v1.ResourcePool) string {
	if p == nil || p.Spec.IaaSSpot == nil {
		return ""
	}
	return p.Spec.IaaSSpot.AdmissionCheck
}

func resolveHotSpareNodes(opts ClusterCapacityOptions, acc *onDemandAcc, k familyKey) int32 {
	if k.gpuModel == naming.GPUModelCPU {
		return 0
	}
	if acc.hasHotSpare {
		return acc.hotSpareNodes
	}
	return opts.DefaultHotSpareNodes
}

func isHealthySchedulableNode(n *corev1.Node) bool {
	if n == nil || !n.DeletionTimestamp.IsZero() {
		return false
	}
	if _, ok := n.Labels["node-role.kubernetes.io/control-plane"]; ok {
		return false
	}
	if _, ok := n.Labels["node-role.kubernetes.io/master"]; ok {
		return false
	}
	if !instancetype.NodeReady(n) || n.Spec.Unschedulable {
		return false
	}
	if instancetype.NodeHasTaintKey(n, naming.TaintNodeWarming) ||
		instancetype.NodeHasTaintKey(n, naming.TaintTidalDraining) {
		return false
	}
	return true
}

func matchingPoolForNode(n *corev1.Node, pools []v1.ResourcePool) *v1.ResourcePool {
	var fallback *v1.ResourcePool
	for i := range pools {
		p := &pools[i]
		selectorMatches := len(p.Spec.NodeSelector) > 0 &&
			labels.SelectorFromSet(p.Spec.NodeSelector).Matches(labels.Set(n.Labels))
		matched := selectorMatches ||
			n.Labels[naming.LabelPool] == p.Name ||
			n.Labels[naming.LabelAutoPool] == p.Name
		if !matched {
			continue
		}
		return p
	}
	return fallback
}

func nodeIdentity(n *corev1.Node, pool *v1.ResourcePool) (gpuModel string, rdma bool, prov string) {
	gpuModel = strings.TrimSpace(n.Labels[naming.LabelGPUModel])
	if gpuModel == "" {
		if instancetype.NodeGPUCount(n) > 0 || instancetype.NodeGPUModel(n) != "" {
			gpuModel = instancetype.NodeGPUModel(n)
			gpuModel = naming.GPUSlug(gpuModel)
		} else {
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
	prov = strings.TrimSpace(n.Labels[naming.LabelCapacityProvisioning])
	if prov == "" {
		switch {
		case pool != nil:
			prov = resourcepool.EffectiveProvisioning(&pool.Spec)
		case n.Labels[naming.LabelNodeLifecycle] == naming.NodeLifecycleTidal ||
			instancetype.NodeHasTaintKey(n, naming.TaintTidalPool):
			prov = naming.ProvisioningTidal
		case instancetype.NodeHasTaintKey(n, naming.TaintIaaSSpotPool):
			prov = naming.ProvisioningIaaSSpot
		default:
			prov = naming.ProvisioningOnDemand
		}
	}
	return gpuModel, rdma, prov
}

func poolFamilyKey(p *v1.ResourcePool, nodes []corev1.Node) (familyKey, bool) {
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
	if len(p.Spec.NodeSelector) > 0 && len(nodes) > 0 {
		sel := labels.SelectorFromSet(p.Spec.NodeSelector)
		for i := range nodes {
			if sel.Matches(labels.Set(nodes[i].Labels)) {
				m, r, _ := nodeIdentity(&nodes[i], p)
				return familyKey{gpuModel: m, rdma: r}, true
			}
		}
	}
	if m := instancetype.FirstNodeLabel(
		p.Spec.NodeSelector,
		naming.LabelGPUProduct,
		"gpu.nvidia.com/model",
		"accelerator",
		"workspace.scclabs.dev/gpu-type",
	); m != "" {
		rdma := p.Spec.RDMA || p.Spec.NodeSelector[naming.LabelNetworkRDMA] == valueTrue
		return familyKey{gpuModel: normalizeGPUModel(m), rdma: rdma}, true
	}
	if fk, ok := parseFlavorKey(p.Name); ok {
		if p.Spec.RDMA {
			fk.rdma = true
		}
		return fk, true
	}
	trimmed := strings.TrimPrefix(strings.TrimPrefix(strings.TrimPrefix(p.Name, "elastic-"), "tidal-"), "spot-")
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

// FlavorFamilyKey converts a Kueue ResourceFlavor name (e.g. "h800-rdma-ondemand")
// into its normalized hardware family key (e.g. "h800-rdma").
func FlavorFamilyKey(flavorName string) (string, bool) {
	if fk, ok := parseFlavorKey(flavorName); ok {
		return naming.HardwareFamilyKey(fk.gpuModel, fk.rdma), true
	}
	return "", false
}

func parseFlavorKey(flavorName string) (familyKey, bool) {
	for _, prov := range []string{
		naming.ProvisioningOnDemand,
		naming.ProvisioningTidal,
		naming.ProvisioningIaaSSpot,
	} {
		if famPart, ok := strings.CutSuffix(flavorName, "-"+prov); ok {
			if fk, ok := parseFamilyKey(famPart); ok {
				return fk, true
			}
		}
	}
	return familyKey{}, false
}

func normalizedLabels(gpuModel string, rdma bool, prov string) map[string]string {
	rdmaStr := valueFalse
	if rdma {
		rdmaStr = valueTrue
	}
	return map[string]string{
		naming.LabelGPUModel:             gpuModel,
		naming.LabelNetworkRDMA:          rdmaStr,
		naming.LabelCapacityProvisioning: prov,
	}
}

func ensureTidalTaints(existing []v1.ResourcePoolTaint) []v1.ResourcePoolTaint {
	for _, t := range existing {
		if t.Key == naming.TaintTidalPool {
			return existing
		}
	}
	return append(append([]v1.ResourcePoolTaint(nil), existing...), v1.ResourcePoolTaint{
		Key:    naming.TaintTidalPool,
		Effect: string(corev1.TaintEffectNoSchedule),
	})
}

func ensureIaaSSpotTaints(existing []v1.ResourcePoolTaint) []v1.ResourcePoolTaint {
	for _, t := range existing {
		if t.Key == naming.TaintIaaSSpotPool {
			return existing
		}
	}
	return append(append([]v1.ResourcePoolTaint(nil), existing...), v1.ResourcePoolTaint{
		Key:    naming.TaintIaaSSpotPool,
		Value:  valueTrue,
		Effect: string(corev1.TaintEffectNoSchedule),
	})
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
