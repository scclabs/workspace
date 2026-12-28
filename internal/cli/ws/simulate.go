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
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/capacity"
	"github.com/scclabs/workspace/pkg/naming"
)

// SimulateOptions configures the read-only capacity What-If evaluation.
type SimulateOptions struct {
	Workspace     string
	GPUModel      string
	RDMA          bool
	RDMASet       bool
	Guaranteed    int32
	GuaranteedSet bool
	// Output is "", "table", "json", or "yaml" (--json is shorthand for json).
	Output string
}

// SimulateFlavor is one hardware family row in a simulated capacity snapshot.
type SimulateFlavor struct {
	Flavor                string `json:"flavor"`
	GPUModel              string `json:"gpuModel"`
	RDMA                  bool   `json:"rdma"`
	SchedulableGPUs       int32  `json:"schedulableGPUs"`
	ReservedGPUs          int32  `json:"reservedGPUs"`
	HotSpareGPUs          int32  `json:"hotSpareGPUs"`
	SellableGuaranteeGPUs int32  `json:"sellableGuaranteeGPUs"`
	ShortfallGPUs         int32  `json:"shortfallGPUs"`
}

// SimulateSnapshot is the projected cluster state for one side of the comparison.
type SimulateSnapshot struct {
	Phase         string           `json:"phase"`
	Reason        string           `json:"reason"`
	Message       string           `json:"message"`
	InvariantHeld bool             `json:"invariantHeld"`
	TargetFlavor  *SimulateFlavor  `json:"targetFlavor,omitempty"`
	Flavors       []SimulateFlavor `json:"flavors"`
}

// SimulateChange is one before/after metric delta on the simulated family.
type SimulateChange struct {
	Field  string `json:"field"`
	Before int32  `json:"before"`
	After  int32  `json:"after"`
	Delta  int32  `json:"delta"`
}

// SimulateReport is the structured payload rendered by `kubectl ws simulate`.
type SimulateReport struct {
	Workspace      string           `json:"workspace"`
	Namespace      string           `json:"namespace"`
	Queue          string           `json:"queue"`
	QueueExisting  bool             `json:"queueExisting"`
	GPUModel       string           `json:"gpuModel"`
	RDMA           bool             `json:"rdma"`
	GuaranteedGPUs int32            `json:"guaranteedGPUs"`
	Before         SimulateSnapshot `json:"before"`
	After          SimulateSnapshot `json:"after"`
	Changes        []SimulateChange `json:"changes"`
	Warnings       []string         `json:"warnings,omitempty"`
}

// Simulate evaluates the capacity impact of a guaranteed-GPU change without
// writing anything to the cluster.
func (s *Service) Simulate(ctx context.Context, opts SimulateOptions) error {
	format := strings.ToLower(strings.TrimSpace(opts.Output))
	switch format {
	case "", outputFormatTable, outputFormatText, outputFormatJSON, outputFormatYAML:
	default:
		return fmt.Errorf("unsupported output format %q: expected table, json, or yaml", opts.Output)
	}
	report, err := s.ComputeSimulation(ctx, opts)
	if err != nil {
		return err
	}
	switch format {
	case "", outputFormatTable, outputFormatText:
		return s.renderSimulation(report)
	case outputFormatJSON, outputFormatYAML:
		return writeStructuredOutput(s.out(), format, report)
	default:
		return fmt.Errorf("unsupported output format %q: expected table, json, or yaml", opts.Output)
	}
}

// ComputeSimulation snapshots ResourcePools and Workspaces, then projects
// the root cohort accounting before and after applying the requested change.
func (s *Service) ComputeSimulation(ctx context.Context, opts SimulateOptions) (*SimulateReport, error) {
	wsName := strings.TrimSpace(opts.Workspace)
	if wsName == "" {
		return nil, fmt.Errorf("--workspace is required")
	}
	if opts.Guaranteed < 0 {
		return nil, fmt.Errorf("--guaranteed must be >= 0 (got %d)", opts.Guaranteed)
	}
	if _, err := s.requireCoreClient(); err != nil {
		return nil, err
	}
	cfg, err := s.loadPlatformConfigOrDefault(ctx)
	if err != nil {
		return nil, fmt.Errorf("load platform config: %w", err)
	}
	ws, err := s.getWorkspace(ctx, wsName)
	if err != nil {
		return nil, err
	}
	namespace := workspaceTargetNamespaceWithPrefix(ws, cfg.NamespacePrefix)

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

	idx := -1
	for i := range wsItems {
		if wsItems[i].Name == ws.Name {
			idx = i
			break
		}
	}
	existingQueue := ws.Spec.Compute != nil && ws.Spec.Compute.Reserved != nil

	optsCap := capacity.ClusterCapacityOptions{
		DefaultHotSpareNodes: cfg.Compute.DefaultHotSpareNodes,
		ComputeConfig:        cfg.Compute,
		ResourcePoolConfig:   cfg.ResourcePool,
		GPUResources:         cfg.GPU.ResourceNames,
	}
	before := capacity.ComputeClusterCapacity(optsCap, nodeList.Items, poolItems, wsItems)

	gpuModel, effectiveRDMA, err := resolveSimulatedGPUModel(opts, ws, poolItems, before.PoolFamilies)
	if err != nil {
		return nil, err
	}

	guaranteed := opts.Guaranteed
	if !opts.GuaranteedSet {
		if g, ok := findWorkspaceReservedQuota(ws, gpuModel, effectiveRDMA); ok {
			guaranteed = g.GPUs
		}
	}

	changed := simulateWorkspace(ws, gpuModel, effectiveRDMA, guaranteed)
	afterWS := slices.Clone(wsItems)
	if idx >= 0 {
		afterWS[idx] = changed
	} else {
		afterWS = append(afterWS, changed)
	}
	after := capacity.ComputeClusterCapacity(optsCap, nodeList.Items, poolItems, afterWS)

	flavorName := resolveSimulatedFlavorName(ws, gpuModel, effectiveRDMA, poolItems, before.PoolFamilies)
	report := &SimulateReport{
		Workspace:      ws.Name,
		Namespace:      namespace,
		Queue:          naming.ReservedQueueName,
		QueueExisting:  existingQueue,
		GPUModel:       gpuModel,
		RDMA:           effectiveRDMA,
		GuaranteedGPUs: guaranteed,
		Before:         simulateSnapshot(before, flavorName),
		After:          simulateSnapshot(after, flavorName),
	}
	report.Changes = simulateChanges(report.Before.TargetFlavor, report.After.TargetFlavor)
	report.Warnings = simulateWarnings(&changed, existingQueue, guaranteed, report)
	return report, nil
}

// workspaceTargetNamespaceWithPrefix resolves the Workspace's managed namespace,
// applying platform.config.namespacePrefix when neither status.namespace nor
// spec.namespace is populated yet (BUG-20).
func workspaceTargetNamespaceWithPrefix(ws *v1.Workspace, prefix string) string {
	if ws == nil {
		return ""
	}
	if ns := strings.TrimSpace(ws.Status.Namespace); ns != "" {
		return ns
	}
	if ns := strings.TrimSpace(ws.Spec.Namespace); ns != "" {
		return ns
	}
	if p := strings.TrimSpace(prefix); p != "" {
		return p + ws.Name
	}
	return ws.Name
}

func parseHardwareFamilyKey(key string) (gpuModel string, rdma bool, ok bool) {
	k := strings.TrimSpace(key)
	if k == "" {
		return "", false, false
	}
	if strings.EqualFold(k, naming.GPUModelCPU) {
		return naming.GPUModelCPU, false, true
	}
	if model, hasSuffix := strings.CutSuffix(k, "-rdma"); hasSuffix && model != "" {
		return naming.GPUSlug(model), true, true
	}
	return naming.GPUSlug(k), false, true
}

func resolvePoolSimulatedFamily(
	p *v1.ResourcePool, poolFamilies map[string]string,
) (gpuModel string, rdma bool, ok bool) {
	if p == nil {
		return "", false, false
	}
	rawModel := strings.TrimSpace(p.Spec.GPUModel)
	if rawModel == "" {
		if famModel, famRDMA, famOK := parseHardwareFamilyKey(poolFamilies[p.Name]); famOK {
			return famModel, famRDMA, true
		}
		rawModel = strings.TrimSpace(p.Spec.NodeSelector[naming.LabelGPUModel])
	}
	if rawModel == "" {
		return "", false, false
	}
	if strings.EqualFold(rawModel, naming.GPUModelCPU) {
		return naming.GPUModelCPU, false, true
	}
	model := naming.GPUSlug(rawModel)
	pRDMA := p.Spec.RDMA || p.Spec.NodeSelector[naming.LabelNetworkRDMA] == valueTrue
	if famModel, famRDMA, famOK := parseHardwareFamilyKey(poolFamilies[p.Name]); famOK && famModel == model {
		pRDMA = pRDMA || famRDMA
	}
	return model, pRDMA, true
}

// resolveSimulatedFlavorName mirrors capacity.aggregateWorkspaceReservations so a
// Workspace pinned exclusively to tainted pool(s) for (gpuModel, rdma) targets the
// pool-isolated flavor instead of the shared base flavor.
func resolveSimulatedFlavorName(
	ws *v1.Workspace, gpuModel string, rdma bool, pools []v1.ResourcePool, poolFamilies map[string]string,
) string {
	base := naming.FlavorName(gpuModel, rdma)
	if ws == nil || len(ws.Spec.ResourcePools) == 0 {
		return base
	}
	byName := make(map[string]*v1.ResourcePool, len(pools))
	for i := range pools {
		byName[pools[i].Name] = &pools[i]
	}
	var matchedIsolated string
	for _, rpName := range ws.Spec.ResourcePools {
		p, ok := byName[rpName]
		if !ok {
			continue
		}
		pModel, pRDMA, famOK := resolvePoolSimulatedFamily(p, poolFamilies)
		if !famOK || pModel != gpuModel || pRDMA != rdma {
			continue
		}
		if len(p.Spec.Taints) == 0 {
			return base
		}
		if matchedIsolated == "" {
			matchedIsolated = rpName
		}
	}
	if matchedIsolated != "" {
		return naming.BoundedName(base + "-" + naming.SanitizeName(matchedIsolated))
	}
	return base
}

// resolveSimulatedGPUModel picks the simulated family (and RDMA flag when --rdma
// was omitted) from flags, the existing reserved quotas, or ResourcePools
// (prioritizing ws.Spec.ResourcePools).
func resolveSimulatedGPUModel(
	opts SimulateOptions, ws *v1.Workspace, pools []v1.ResourcePool, poolFamilies map[string]string,
) (string, bool, error) {
	if raw := strings.TrimSpace(opts.GPUModel); raw != "" {
		if strings.EqualFold(raw, naming.GPUModelCPU) {
			return naming.GPUModelCPU, false, nil
		}
		model := naming.GPUSlug(raw)
		if opts.RDMASet || opts.RDMA {
			return model, opts.RDMA, nil
		}
		if ws != nil && ws.Spec.Compute != nil && ws.Spec.Compute.Reserved != nil {
			for _, g := range ws.Spec.Compute.Reserved.Quotas {
				if normalizeSimulatedGPUModel(g.GPUModel) == model {
					return model, g.RDMA, nil
				}
			}
		}
		return model, false, nil
	}
	if ws != nil && ws.Spec.Compute != nil && ws.Spec.Compute.Reserved != nil {
		for _, g := range ws.Spec.Compute.Reserved.Quotas {
			if g.RDMA == opts.RDMA {
				return normalizeSimulatedGPUModel(g.GPUModel), g.RDMA, nil
			}
		}
		if !opts.RDMASet && len(ws.Spec.Compute.Reserved.Quotas) > 0 {
			g := ws.Spec.Compute.Reserved.Quotas[0]
			m := normalizeSimulatedGPUModel(g.GPUModel)
			return m, m != naming.GPUModelCPU && g.RDMA, nil
		}
	}

	if ws != nil && len(ws.Spec.ResourcePools) > 0 {
		byName := make(map[string]*v1.ResourcePool, len(pools))
		for i := range pools {
			byName[pools[i].Name] = &pools[i]
		}
		pinned := make([]*v1.ResourcePool, 0, len(ws.Spec.ResourcePools))
		for _, name := range ws.Spec.ResourcePools {
			if p, ok := byName[name]; ok {
				pinned = append(pinned, p)
			}
		}
		if model, rdma, ok := pickSimulatedFamilyFromPools(pinned, opts, poolFamilies); ok {
			return model, rdma, nil
		}
	}

	all := make([]*v1.ResourcePool, 0, len(pools))
	for i := range pools {
		all = append(all, &pools[i])
	}
	if model, rdma, ok := pickSimulatedFamilyFromPools(all, opts, poolFamilies); ok {
		return model, rdma, nil
	}
	return "", false, fmt.Errorf("cannot infer the GPU family: pass --gpu-model (no ResourcePool or reserved quota declares one)")
}

func pickSimulatedFamilyFromPools(
	candidates []*v1.ResourcePool, opts SimulateOptions, poolFamilies map[string]string,
) (string, bool, bool) {
	// First pass: prefer a GPU pool matching opts.RDMA.
	for _, p := range candidates {
		model, pRDMA, ok := resolvePoolSimulatedFamily(p, poolFamilies)
		if !ok || model == naming.GPUModelCPU {
			continue
		}
		if pRDMA == opts.RDMA {
			return model, pRDMA, true
		}
	}
	// Second pass: any GPU pool (inheriting its RDMA capability when --rdma was omitted).
	for _, p := range candidates {
		model, pRDMA, ok := resolvePoolSimulatedFamily(p, poolFamilies)
		if !ok || model == naming.GPUModelCPU {
			continue
		}
		rdma := opts.RDMA
		if !opts.RDMASet {
			rdma = pRDMA
		}
		return model, rdma, true
	}
	// Third pass: explicit CPU-only pool fallback when no GPU pool exists.
	for _, p := range candidates {
		model, _, ok := resolvePoolSimulatedFamily(p, poolFamilies)
		if ok && model == naming.GPUModelCPU {
			return naming.GPUModelCPU, false, true
		}
	}
	return "", false, false
}

// normalizeSimulatedGPUModel mirrors capacity's family normalization.
func normalizeSimulatedGPUModel(model string) string {
	s := strings.TrimSpace(model)
	if s == "" || strings.EqualFold(s, naming.GPUModelCPU) {
		return naming.GPUModelCPU
	}
	return naming.GPUSlug(s)
}

// findWorkspaceReservedQuota returns the reserved quota matching one hardware family.
func findWorkspaceReservedQuota(ws *v1.Workspace, gpuModel string, rdma bool) (v1.WorkspaceReservedQuota, bool) {
	if ws == nil || ws.Spec.Compute == nil || ws.Spec.Compute.Reserved == nil {
		return v1.WorkspaceReservedQuota{}, false
	}
	for _, g := range ws.Spec.Compute.Reserved.Quotas {
		if normalizeSimulatedGPUModel(g.GPUModel) == gpuModel && g.RDMA == rdma {
			return g, true
		}
	}
	return v1.WorkspaceReservedQuota{}, false
}

// simulateWorkspace returns a copy of ws with the target family reserved quota set.
func simulateWorkspace(ws *v1.Workspace, gpuModel string, rdma bool, guaranteed int32) v1.Workspace {
	out := *ws.DeepCopy()
	if out.Spec.Compute == nil {
		out.Spec.Compute = &v1.WorkspaceComputeSpec{}
	}
	if out.Spec.Compute.Reserved == nil {
		out.Spec.Compute.Reserved = &v1.WorkspaceReservedQueueSpec{}
	}
	if guaranteed > 0 {
		out.Spec.Compute.Reserved.Enabled = new(true)
	}
	replaced := false
	for i := range out.Spec.Compute.Reserved.Quotas {
		g := &out.Spec.Compute.Reserved.Quotas[i]
		if normalizeSimulatedGPUModel(g.GPUModel) == gpuModel && g.RDMA == rdma {
			g.GPUs = guaranteed
			if g.GPUModel == "" {
				g.GPUModel = gpuModel
			}
			replaced = true
		}
	}
	if !replaced {
		out.Spec.Compute.Reserved.Quotas = append(out.Spec.Compute.Reserved.Quotas, v1.WorkspaceReservedQuota{
			GPUModel: gpuModel,
			RDMA:     rdma,
			GPUs:     guaranteed,
		})
	}
	return out
}

// simulateSnapshot converts a capacity result into the reported snapshot shape.
func simulateSnapshot(res capacity.ClusterCapacityResult, flavorName string) SimulateSnapshot {
	snap := SimulateSnapshot{
		Phase:         res.Phase,
		Reason:        res.Reason,
		Message:       res.Message,
		InvariantHeld: res.InvariantHeld,
		Flavors:       make([]SimulateFlavor, 0, len(res.Flavors)),
	}
	for i := range res.Flavors {
		fl := res.Flavors[i]
		row := SimulateFlavor{
			Flavor:                fl.Flavor,
			GPUModel:              fl.GPUModel,
			RDMA:                  fl.RDMA,
			SchedulableGPUs:       fl.SchedulableGPUs,
			ReservedGPUs:          fl.ReservedWorkspaceGPUs,
			HotSpareGPUs:          fl.HotSpareGPUs,
			SellableGuaranteeGPUs: fl.SellableGuaranteeGPUs,
			ShortfallGPUs:         fl.DegradedShortfallGPUs,
		}
		if fl.Flavor == flavorName {
			rowCopy := row
			snap.TargetFlavor = &rowCopy
		}
		snap.Flavors = append(snap.Flavors, row)
	}
	return snap
}

// simulateChanges lists the target-family metric deltas before → after.
func simulateChanges(before, after *SimulateFlavor) []SimulateChange {
	if before == nil && after == nil {
		return nil
	}
	zero := SimulateFlavor{}
	if before == nil {
		before = &zero
	}
	if after == nil {
		after = &zero
	}
	rows := []SimulateChange{
		{Field: "SchedulableGPUs", Before: before.SchedulableGPUs, After: after.SchedulableGPUs},
		{Field: "ReservedGPUs", Before: before.ReservedGPUs, After: after.ReservedGPUs},
		{Field: "HotSpareGPUs", Before: before.HotSpareGPUs, After: after.HotSpareGPUs},
		{Field: "SellableGuaranteeGPUs", Before: before.SellableGuaranteeGPUs, After: after.SellableGuaranteeGPUs},
		{Field: "ShortfallGPUs", Before: before.ShortfallGPUs, After: after.ShortfallGPUs},
	}
	out := make([]SimulateChange, 0, len(rows))
	for _, row := range rows {
		row.Delta = row.After - row.Before
		if row.Delta != 0 {
			out = append(out, row)
		}
	}
	return out
}

// simulateWarnings explains phase transitions and evaluation caveats.
func simulateWarnings(ws *v1.Workspace, existing bool, guaranteed int32, report *SimulateReport) []string {
	var warnings []string
	if !existing {
		warnings = append(warnings, fmt.Sprintf(
			"Workspace %q has no reserved quota yet; the change is simulated as a new reserved queue", ws.Name))
	}
	if isWorkspaceEffectivelySuspended(ws, time.Now()) {
		warnings = append(warnings, fmt.Sprintf(
			"Workspace %q is suspended: its guaranteed quotas still reserve cohort capacity while suspended", ws.Name))
	}
	if capacity.IsInactiveWorkspaceForReservations(ws) {
		warnings = append(warnings, fmt.Sprintf(
			"Workspace %q is currently inactive for capacity reservations (terminating or failed namespace admission); its quotas do not reserve capacity until resolved", ws.Name))
	}
	if guaranteed == 0 {
		warnings = append(warnings, "guaranteedGPUs=0 keeps the family purely elastic (no protected quota)")
	}
	switch report.After.Phase {
	case phaseDegraded:
		warnings = append(warnings, "after the change the cohort is Degraded: hot-spare reserve absorbed node loss, elastic headroom is throttled")
	case phaseOversub:
		warnings = append(warnings, "after the change the cohort is Oversubscribed: guaranteed quotas exceed healthy physical GPUs")
	}
	if report.Before.Phase != report.After.Phase {
		warnings = append(warnings, fmt.Sprintf("cohort phase would move %s -> %s", report.Before.Phase, report.After.Phase))
	}
	return warnings
}

// renderSimulation prints the human-readable What-If table.
func (s *Service) renderSimulation(report *SimulateReport) error {
	out := s.out()
	if _, err := fmt.Fprintf(out,
		"What-If capacity simulation for Workspace %q (namespace %s, family %s, rdma=%t, guaranteed=%d)\n\n",
		report.Workspace, report.Namespace, report.GPUModel, report.RDMA, report.GuaranteedGPUs); err != nil {
		return err
	}
	if err := renderSimulationSnapshot(out, "BEFORE", report.Before, report.GPUModel, report.RDMA); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(out); err != nil {
		return err
	}
	if err := renderSimulationSnapshot(out, "AFTER", report.After, report.GPUModel, report.RDMA); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(out, "\nDELTA (target family):"); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "METRIC\tBEFORE\tAFTER\tDELTA"); err != nil {
		return err
	}
	for _, c := range report.Changes {
		if _, err := fmt.Fprintf(tw, "%s\t%d\t%d\t%s\n", c.Field, c.Before, c.After, formatSignedDelta(c.Delta)); err != nil {
			return err
		}
	}
	if len(report.Changes) == 0 {
		if _, err := fmt.Fprintln(tw, "(no metric changes on the target family)\t\t\t"); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if len(report.Warnings) > 0 {
		if _, err := fmt.Fprintln(out, "\nWARNINGS:"); err != nil {
			return err
		}
		for _, w := range report.Warnings {
			if _, err := fmt.Fprintf(out, "  - %s\n", w); err != nil {
				return err
			}
		}
	}
	return nil
}

// renderSimulationSnapshot prints one phase plus the target family row.
func renderSimulationSnapshot(out io.Writer, title string, snap SimulateSnapshot, gpuModel string, rdma bool) error {
	if _, err := fmt.Fprintf(out, "%s: cohort %s (%s)\n  %s\n", title, snap.Phase, snap.Reason, snap.Message); err != nil {
		return err
	}
	fl := snap.TargetFlavor
	if fl == nil {
		fl = &SimulateFlavor{Flavor: naming.FlavorName(gpuModel, rdma)}
	}
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "  SCHEDULABLE_GPU\tRESERVED_GUARANTEED\tHOT_SPARE\tSELLABLE_GUARANTEE\tSHORTFALL"); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(tw, "  %d\t%d\t%d\t%d\t%d\n",
		fl.SchedulableGPUs, fl.ReservedGPUs, fl.HotSpareGPUs, fl.SellableGuaranteeGPUs, fl.ShortfallGPUs); err != nil {
		return err
	}
	return tw.Flush()
}

// formatSignedDelta renders a delta with an explicit sign for readability.
func formatSignedDelta(delta int32) string {
	if delta > 0 {
		return fmt.Sprintf("+%d", delta)
	}
	return fmt.Sprintf("%d", delta)
}
