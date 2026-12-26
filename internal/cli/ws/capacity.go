/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package ws

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/capacity"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// CapacityOptions configures output rendering for `kubectl ws capacity`.
type CapacityOptions struct {
	Output string
}

// PoolCapacitySummary captures physical pool metrics shown in `kubectl ws capacity`.
type PoolCapacitySummary struct {
	Pool               string           `json:"pool"`
	Phase              string           `json:"phase"`
	SchedulableNodes   int32            `json:"schedulableNodes"`
	HealthyNodes       int32            `json:"healthyNodes"`
	TotalNodes         int32            `json:"totalNodes"`
	AllocatedGPU       int32            `json:"allocatedGPU"`
	FreeGPU            int32            `json:"freeGPU"`
	TotalGPU           int32            `json:"totalGPU"`
	ReclaimableSpotGPU int32            `json:"reclaimableSpotGPU"`
	HotSpareGPU        int32            `json:"hotSpareGPU"`
	FreeGPUBuckets     map[string]int32 `json:"freeGPUBuckets,omitempty"`
	NodeSlotsTruncated bool             `json:"nodeSlotsTruncated,omitempty"`
	Topology           string           `json:"topology,omitempty"`
}

// FlavorCapacitySummary captures root-cohort hardware family accounting.
type FlavorCapacitySummary struct {
	Flavor                string `json:"flavor"`
	GPUModel              string `json:"gpuModel"`
	RDMA                  bool   `json:"rdma"`
	HealthyNodes          int32  `json:"healthyNodes"`
	SchedulableGPUs       int32  `json:"schedulableGPUs"`
	ReservedGuaranteedGPU int32  `json:"reservedGuaranteedGPUs"`
	HotSpareGPUs          int32  `json:"hotSpareGPUs"`
	SellableGuaranteeGPUs int32  `json:"sellableGuaranteeGPUs"`
	CohortElasticGPUs     int32  `json:"cohortElasticGPUs"`
	ShortfallGPUs         int32  `json:"shortfallGPUs"`
}

// ClusterInvariantSummary captures the overall N+1 hot-spare invariant evaluation.
type ClusterInvariantSummary struct {
	Phase   string `json:"phase"`
	Held    bool   `json:"held"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

// CapacityReport is the structured payload rendered by `kubectl ws capacity`.
type CapacityReport struct {
	ResourcePools []PoolCapacitySummary   `json:"resourcePools"`
	Flavors       []FlavorCapacitySummary `json:"flavors"`
	Invariant     ClusterInvariantSummary `json:"invariant"`
}

// Capacity computes and prints cluster physical & logical capacity dashboards.
func (s *Service) Capacity(ctx context.Context, opts CapacityOptions) error {
	format := strings.ToLower(strings.TrimSpace(opts.Output))
	switch format {
	case "", outputFormatTable, outputFormatText, outputFormatJSON, outputFormatYAML:
	default:
		return fmt.Errorf("unsupported output format %q: expected table, json, or yaml", opts.Output)
	}
	report, err := s.ComputeCapacityReport(ctx)
	if err != nil {
		return err
	}
	switch format {
	case "", outputFormatTable, outputFormatText:
		return s.renderCapacityTables(report)
	case outputFormatJSON, outputFormatYAML:
		return writeStructuredOutput(s.out(), format, report)
	default:
		return fmt.Errorf("unsupported output format %q: expected table, json, or yaml", opts.Output)
	}
}

// ComputeCapacityReport gathers Nodes, ResourcePools, Workspaces, and platform config
// to build a deterministic cluster capacity snapshot.
func (s *Service) ComputeCapacityReport(ctx context.Context) (*CapacityReport, error) {
	if _, err := s.requireCoreClient(); err != nil {
		return nil, err
	}
	cfg, err := s.loadPlatformConfigOrDefault(ctx)
	if err != nil {
		return nil, fmt.Errorf("load platform config: %w", err)
	}
	nodeList, err := s.Clients.Kube.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list Nodes: %w", err)
	}

	poolList, err := s.listResourcePools(ctx)
	if err != nil && !isResourceMissingErr(err) {
		return nil, fmt.Errorf("list ResourcePools: %w", err)
	}
	var poolItems []v1.ResourcePool
	if poolList != nil {
		poolItems = poolList.Items
	}
	slices.SortFunc(poolItems, func(a, b v1.ResourcePool) int {
		return strings.Compare(a.Name, b.Name)
	})

	wsList, err := s.listWorkspaces(ctx)
	if err != nil && !isResourceMissingErr(err) {
		return nil, fmt.Errorf("list Workspaces: %w", err)
	}
	var wsItems []v1.Workspace
	if wsList != nil {
		wsItems = wsList.Items
	}

	capRes := capacity.ComputeClusterCapacity(
		capacity.ClusterCapacityOptions{
			DefaultHotSpareNodes: cfg.Compute.DefaultHotSpareNodes,
			ComputeConfig:        cfg.Compute,
			ResourcePoolConfig:   cfg.ResourcePool,
			GPUResources:         cfg.GPU.ResourceNames,
		},
		nodeList.Items,
		poolItems,
		wsItems,
	)

	topoByFlavor := make(map[string]string, len(capRes.Projections))
	for _, proj := range capRes.Projections {
		if proj.TopologyName != "" {
			topoByFlavor[proj.Name] = proj.TopologyName
		}
	}

	pools := make([]PoolCapacitySummary, 0, len(poolItems))
	for i := range poolItems {
		p := &poolItems[i]
		pools = append(pools, PoolCapacitySummary{
			Pool:               p.Name,
			Phase:              p.Status.Phase,
			SchedulableNodes:   p.Status.SchedulableNodes,
			HealthyNodes:       p.Status.HealthyNodes,
			TotalNodes:         p.Status.TotalNodes,
			AllocatedGPU:       p.Status.AllocatedGPU,
			FreeGPU:            p.Status.FreeGPU,
			TotalGPU:           p.Status.TotalGPU,
			ReclaimableSpotGPU: p.Status.ReclaimableSpotGPU,
			HotSpareGPU:        p.Status.HotSpareGPU,
			FreeGPUBuckets:     maps.Clone(p.Status.FreeGPUBuckets),
			NodeSlotsTruncated: p.Status.NodeSlotsTruncated,
			Topology:           effectivePoolTopology(p, cfg, topoByFlavor, capRes.PoolFamilies),
		})
	}

	flavors := make([]FlavorCapacitySummary, 0, len(capRes.Flavors))
	for _, fl := range capRes.Flavors {
		flavors = append(flavors, FlavorCapacitySummary{
			Flavor:                fl.Flavor,
			GPUModel:              fl.GPUModel,
			RDMA:                  fl.RDMA,
			HealthyNodes:          fl.HealthyNodes,
			SchedulableGPUs:       fl.SchedulableGPUs,
			ReservedGuaranteedGPU: fl.ReservedWorkspaceGPUs,
			HotSpareGPUs:          fl.HotSpareGPUs,
			SellableGuaranteeGPUs: fl.SellableGuaranteeGPUs,
			CohortElasticGPUs:     fl.EffectiveCohortGPUs,
			ShortfallGPUs:         fl.DegradedShortfallGPUs,
		})
	}

	return &CapacityReport{
		ResourcePools: pools,
		Flavors:       flavors,
		Invariant: ClusterInvariantSummary{
			Phase:   capRes.Phase,
			Held:    capRes.InvariantHeld,
			Reason:  capRes.Reason,
			Message: capRes.Message,
		},
	}, nil
}

func effectivePoolTopology(
	p *v1.ResourcePool, cfg *platform.Config, topoByFlavor, poolFamilies map[string]string,
) string {
	if p == nil {
		return ""
	}
	if name := strings.TrimSpace(p.Spec.TopologyName); name != "" {
		return name
	}
	if len(p.Spec.TopologyLevels) > 0 {
		return naming.PoolTopologyName(p.Name)
	}
	gpuModel := strings.TrimSpace(p.Spec.GPUModel)
	rdma := p.Spec.RDMA || p.Spec.NodeSelector[naming.LabelNetworkRDMA] == valueTrue
	if gpuModel == "" {
		gpuModel = strings.TrimSpace(p.Spec.NodeSelector[naming.LabelGPUModel])
	}
	if gpuModel == "" && (len(p.Spec.NodeSelector) > 0 || p.Status.TotalGPU > 0) {
		if famModel, famRDMA, ok := parseHardwareFamilyKey(poolFamilies[p.Name]); ok &&
			(!strings.EqualFold(famModel, naming.GPUModelCPU) || p.Status.TotalGPU == 0) {
			gpuModel = famModel
			rdma = rdma || famRDMA
		}
	} else if gpuModel != "" && !strings.EqualFold(gpuModel, naming.GPUModelCPU) {
		if famModel, famRDMA, ok := parseHardwareFamilyKey(poolFamilies[p.Name]); ok &&
			famModel == naming.GPUSlug(gpuModel) {
			rdma = rdma || famRDMA
		}
	}
	isCPUPool := strings.EqualFold(gpuModel, naming.GPUModelCPU) || (gpuModel == "" && p.Status.TotalGPU == 0)
	if gpuModel != "" {
		base := naming.GPUModelCPU
		if !strings.EqualFold(gpuModel, naming.GPUModelCPU) {
			base = naming.FlavorName(naming.GPUSlug(gpuModel), rdma)
		}
		if len(p.Spec.Taints) > 0 {
			if tn := topoByFlavor[naming.BoundedName(base+"-"+naming.SanitizeName(p.Name))]; tn != "" {
				return tn
			}
		}
		if tn := topoByFlavor[base]; tn != "" {
			return tn
		}
	}
	if cfg != nil && len(cfg.Compute.DefaultTopologyLevels) > 0 {
		if isCPUPool {
			return naming.DefaultCPUTopologyName
		}
		return naming.DefaultClusterTopologyName
	}
	return ""
}

func (s *Service) renderCapacityTables(report *CapacityReport) error {
	out := s.out()
	_, _ = fmt.Fprintln(out, "ResourcePools:")
	if len(report.ResourcePools) == 0 {
		_, _ = fmt.Fprintln(out, "  (none)")
	} else {
		tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "POOL\tPHASE\tNODES (SCHED/HEALTHY/TOTAL)\tGPU (ALLOC/FREE/TOTAL)\tRECLAIMABLE_SPOT\tHOT_SPARE\tFREE_GPU_BUCKETS\tTOPOLOGY")
		var truncatedPools []string
		for _, p := range report.ResourcePools {
			if p.NodeSlotsTruncated {
				truncatedPools = append(truncatedPools, p.Pool)
			}
			_, _ = fmt.Fprintf(tw, "%s\t%s\t%d/%d/%d\t%d/%d/%d\t%d\t%d\t%s\t%s\n",
				p.Pool,
				valueOrDash(p.Phase),
				p.SchedulableNodes, p.HealthyNodes, p.TotalNodes,
				p.AllocatedGPU, p.FreeGPU, p.TotalGPU,
				p.ReclaimableSpotGPU,
				p.HotSpareGPU,
				formatFreeGPUBuckets(p.FreeGPUBuckets, p.NodeSlotsTruncated),
				valueOrDash(p.Topology),
			)
		}
		if err := tw.Flush(); err != nil {
			return err
		}
		if len(truncatedPools) > 0 {
			_, _ = fmt.Fprintf(out, "Note: per-node NodeSlots truncated on pool(s) %s; consult FREE_GPU_BUCKETS for cluster-wide free GPU distribution.\n",
				strings.Join(truncatedPools, ", "))
		}
	}

	_, _ = fmt.Fprintln(out, "\nHardware Families (Root Cohort):")
	if len(report.Flavors) == 0 {
		_, _ = fmt.Fprintln(out, "  (none)")
	} else {
		tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "FLAVOR\tSCHEDULABLE_GPU\tRESERVED_GUARANTEED\tHOT_SPARE\tSELLABLE_GUARANTEE\tCOHORT_ELASTIC\tSHORTFALL")
		for _, fl := range report.Flavors {
			_, _ = fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%d\t%d\t%d\n",
				fl.Flavor,
				fl.SchedulableGPUs,
				fl.ReservedGuaranteedGPU,
				fl.HotSpareGPUs,
				fl.SellableGuaranteeGPUs,
				fl.CohortElasticGPUs,
				fl.ShortfallGPUs,
			)
		}
		if err := tw.Flush(); err != nil {
			return err
		}
	}

	_, _ = fmt.Fprintf(out, "\nCluster Invariant: %s (%s) - %s\n",
		report.Invariant.Phase, report.Invariant.Reason, report.Invariant.Message)
	return nil
}

func formatFreeGPUBuckets(buckets map[string]int32, truncated bool) string {
	var keys []string
	for k, v := range buckets {
		if v > 0 {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		if truncated {
			return "truncated"
		}
		return "-"
	}
	slices.SortFunc(keys, func(a, b string) int {
		ai, aErr := strconv.Atoi(a)
		bi, bErr := strconv.Atoi(b)
		if aErr == nil && bErr == nil {
			return cmp.Compare(ai, bi)
		}
		return strings.Compare(a, b)
	})
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%sg=%d", k, buckets[k]))
	}
	summary := strings.Join(parts, ",")
	if truncated {
		return summary + " (truncated)"
	}
	return summary
}
