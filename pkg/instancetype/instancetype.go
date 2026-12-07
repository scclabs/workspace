// Package instancetype provides pure Node hardware inspection, InstanceType slicing,
// specification validation, and Pod resource conversion helpers.
package instancetype

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// GVK of the InstanceType resource.
var GVK = schema.GroupVersionKind{Group: "workspace.scclabs.dev", Version: "v1alpha1", Kind: "InstanceType"}

const (
	// ResourceGPU is the NVIDIA GPU device plugin resource name.
	ResourceGPU corev1.ResourceName = "nvidia.com/gpu"
	// ResourceRDMA is the default RDMA device plugin resource name.
	ResourceRDMA corev1.ResourceName = "rdma/hca"

	rdmaResourcePrefix   = "rdma/"
	migResourcePrefix    = "nvidia.com/mig-"
	ascendResourcePrefix = "huawei.com/Ascend"
	gpuResourceSuffix    = "/gpu"
	valueTrue            = "true"
	milliCore            = int64(1000)
	gib                  = int64(1) << 30
)

// IsComputeNode reports whether node is an active non-control-plane compute node.
func IsComputeNode(n *corev1.Node) bool {
	if n == nil || !n.DeletionTimestamp.IsZero() {
		return false
	}
	if _, ok := n.Labels["node-role.kubernetes.io/control-plane"]; ok {
		return false
	}
	if _, ok := n.Labels["node-role.kubernetes.io/master"]; ok {
		return false
	}
	return true
}

// NodeReady reports whether node has Ready=True.
func NodeReady(n *corev1.Node) bool {
	if n == nil {
		return false
	}
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// NodeHasTaintKey reports whether node currently carries a taint with key.
func NodeHasTaintKey(n *corev1.Node, key string) bool {
	if n == nil || key == "" {
		return false
	}
	for _, t := range n.Spec.Taints {
		if t.Key == key {
			return true
		}
	}
	return false
}

func nodeExplicitResourceCount(n *corev1.Node, name corev1.ResourceName) (int32, bool) {
	if q, ok := n.Status.Allocatable[name]; ok {
		if q.Value() > 0 {
			return int32(q.Value()), true
		}
		return 0, true
	}
	if q, ok := n.Status.Capacity[name]; ok && q.Value() > 0 {
		return int32(q.Value()), true
	}
	return 0, false
}

func isGenericNonNVIDIAGPUResource(name corev1.ResourceName) bool {
	if name == ResourceGPU {
		return false
	}
	s := string(name)
	return (len(s) > len(gpuResourceSuffix) && strings.HasSuffix(s, gpuResourceSuffix)) ||
		strings.HasPrefix(s, ascendResourcePrefix)
}

func findGenericNodeGPU(list, allocatable corev1.ResourceList, skipAllocatableZero bool) (corev1.ResourceName, int32) {
	var names []string
	for name, q := range list {
		if q.Value() <= 0 || !isGenericNonNVIDIAGPUResource(name) {
			continue
		}
		if skipAllocatableZero {
			if _, present := allocatable[name]; present {
				continue
			}
		}
		names = append(names, string(name))
	}
	if len(names) == 0 {
		return "", 0
	}
	slices.Sort(names)
	res := corev1.ResourceName(names[0])
	q := list[res]
	return res, int32(q.Value())
}

// NodeGPUInfo detects the primary GPU extended resource and allocatable count (falling back to Capacity)
// on a node. Precedence: nvidia.com/gpu, then configured extraResources, then generic */gpu or huawei.com/Ascend*.
func NodeGPUInfo(n *corev1.Node, extraResources ...string) (resName corev1.ResourceName, count int32) {
	if n == nil {
		return "", 0
	}
	if cnt, present := nodeExplicitResourceCount(n, ResourceGPU); present && cnt > 0 {
		return ResourceGPU, cnt
	}
	for _, raw := range extraResources {
		res := corev1.ResourceName(strings.TrimSpace(raw))
		if res == "" || res == ResourceGPU {
			continue
		}
		if cnt, present := nodeExplicitResourceCount(n, res); present && cnt > 0 {
			return res, cnt
		}
	}
	if res, cnt := findGenericNodeGPU(n.Status.Allocatable, n.Status.Allocatable, false); cnt > 0 {
		return res, cnt
	}
	if res, cnt := findGenericNodeGPU(n.Status.Capacity, n.Status.Allocatable, true); cnt > 0 {
		return res, cnt
	}
	return "", 0
}

// NodeGPUCount returns the allocatable GPU count (falling back to Capacity),
// checking NVIDIA GPUs first and generic non-NVIDIA GPU resources next.
func NodeGPUCount(n *corev1.Node) int32 {
	_, count := NodeGPUInfo(n)
	return count
}

// NodeGPUCountWithExtra returns the allocatable GPU count (falling back to Capacity),
// also checking platform-configured extended GPU resource names.
func NodeGPUCountWithExtra(n *corev1.Node, extraResources ...string) int32 {
	_, count := NodeGPUInfo(n, extraResources...)
	return count
}

// FirstNodeLabel returns the first non-empty label value for candidate keys.
func FirstNodeLabel(nodeLabels map[string]string, keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(nodeLabels[k]); v != "" {
			return v
		}
	}
	return ""
}

// NodeGPUModel reads the canonical GPU product label from a Node.
func NodeGPUModel(n *corev1.Node) string {
	if n == nil {
		return ""
	}
	return FirstNodeLabel(n.Labels,
		naming.LabelGPUProduct,
		"gpu.nvidia.com/model",
		"amd.com/gpu.product-name",
		"huawei.com/ascend-type",
		"accelerator",
		"workspace.scclabs.dev/gpu-type",
	)
}

// NodeHasGPUIdentity reports whether node carries GPU hardware labels even when
// its GPU device plugin has not reported allocatable GPUs yet.
func NodeHasGPUIdentity(n *corev1.Node) bool {
	if n == nil {
		return false
	}
	if NodeGPUModel(n) != "" || strings.TrimSpace(n.Labels["gpu.nvidia.com/class"]) != "" {
		return true
	}
	if cur := strings.TrimSpace(n.Labels[naming.LabelGPUModel]); cur != "" && !strings.EqualFold(cur, naming.GPUModelCPU) {
		return true
	}
	return false
}

// NodeCPUModel returns the first matching CPU model label key and raw value on n.
func NodeCPUModel(n *corev1.Node) (labelKey, rawValue string) {
	if n == nil {
		return "", ""
	}
	for _, k := range []string{
		naming.LabelCPUModel,
		"node.kubernetes.io/cpu",
		"scclabs.dev/cpu",
	} {
		if v := strings.TrimSpace(n.Labels[k]); v != "" {
			return k, v
		}
	}
	return "", ""
}

// NodeHasRDMA reports whether node advertises RDMA capability via labels or rdma/* resources.
func NodeHasRDMA(n *corev1.Node) bool {
	if n == nil {
		return false
	}
	if n.Labels[naming.LabelNetworkRDMA] == valueTrue ||
		n.Labels["feature.node.kubernetes.io/network-rdma.available"] == valueTrue {
		return true
	}
	return hasRDMAResource(n.Status.Allocatable) || hasRDMAResource(n.Status.Capacity)
}

func hasRDMAResource(list corev1.ResourceList) bool {
	for name, q := range list {
		if q.Value() > 0 && strings.HasPrefix(string(name), rdmaResourcePrefix) {
			return true
		}
	}
	return false
}

// ClusterRDMAResourceNames collects distinct RDMA extended resource names from
// cluster nodes (rdma/*) and platform config so Kueue queues can cover them.
func ClusterRDMAResourceNames(nodes []corev1.Node, cfg platform.InstanceTypeRDMA) []string {
	seen := map[string]bool{}
	addList := func(list corev1.ResourceList, prefixOnly bool) {
		for name, q := range list {
			if q.Sign() <= 0 {
				continue
			}
			key := string(name)
			if prefixOnly && !strings.HasPrefix(key, rdmaResourcePrefix) {
				continue
			}
			seen[key] = true
		}
	}
	addList(cfg.Resources, false)
	for i := range nodes {
		addList(nodes[i].Status.Allocatable, true)
		addList(nodes[i].Status.Capacity, true)
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func nodeHasAnyResource(n *corev1.Node, targets corev1.ResourceList) bool {
	if n == nil || len(targets) == 0 {
		return false
	}
	for name := range targets {
		if q, ok := n.Status.Allocatable[name]; ok && q.Value() > 0 {
			return true
		}
		if q, ok := n.Status.Capacity[name]; ok && q.Value() > 0 {
			return true
		}
	}
	return false
}

func detectNodeRDMAResource(n *corev1.Node) corev1.ResourceName {
	for _, list := range []corev1.ResourceList{n.Status.Allocatable, n.Status.Capacity} {
		if q, ok := list[ResourceRDMA]; ok && q.Value() > 0 {
			return ResourceRDMA
		}
		var names []string
		for name, q := range list {
			if q.Value() > 0 && strings.HasPrefix(string(name), rdmaResourcePrefix) {
				names = append(names, string(name))
			}
		}
		if len(names) > 0 {
			slices.Sort(names)
			return corev1.ResourceName(names[0])
		}
	}
	return ResourceRDMA
}

func resolveRDMASpec(n *corev1.Node, cfg platform.InstanceTypeRDMA) *v1.InstanceTypeRDMASpec {
	mode := v1.RDMAModeIB
	if len(cfg.Annotations) > 0 {
		mode = v1.RDMAModeMultus
	}
	switch v1.RDMAMode(cfg.Mode) {
	case v1.RDMAModeMultus:
		if len(cfg.Annotations) > 0 {
			mode = v1.RDMAModeMultus
		}
	case v1.RDMAModeIB:
		mode = v1.RDMAModeIB
	}
	if override := v1.RDMAMode(strings.TrimSpace(n.Labels[naming.LabelRDMAMode])); override != "" {
		switch override {
		case v1.RDMAModeMultus:
			if len(cfg.Annotations) > 0 {
				mode = v1.RDMAModeMultus
			}
		case v1.RDMAModeIB:
			mode = v1.RDMAModeIB
		}
	}

	var resources corev1.ResourceList
	if len(cfg.Resources) > 0 {
		resources = cfg.Resources.DeepCopy()
	} else {
		resources = corev1.ResourceList{
			detectNodeRDMAResource(n): *resource.NewQuantity(1, resource.DecimalSI),
		}
	}

	var annotations map[string]string
	if mode == v1.RDMAModeMultus && len(cfg.Annotations) > 0 {
		annotations = maps.Clone(cfg.Annotations)
	}

	return &v1.InstanceTypeRDMASpec{
		Mode:        mode,
		Resources:   resources,
		Annotations: annotations,
	}
}

// NodeResource returns the node's allocatable resource value, falling back to capacity.
func NodeResource(n *corev1.Node, name corev1.ResourceName) int64 {
	if n == nil {
		return 0
	}
	if q, ok := n.Status.Allocatable[name]; ok && q.Value() > 0 {
		return q.Value()
	}
	if q, ok := n.Status.Capacity[name]; ok && q.Value() > 0 {
		return q.Value()
	}
	return 0
}

// NodeWarmingReady reports whether a newly joined node has passed readiness
// and hardware capability checks (GPU device plugin & RDMA HCA when required).
func NodeWarmingReady(n *corev1.Node, pool *v1.ResourcePool) bool {
	return NodeWarmingReadyWithGPU(n, pool)
}

// NodeWarmingReadyWithGPU reports whether a newly joined node has passed readiness
// and hardware capability checks, recognizing configured extra GPU resource names.
func NodeWarmingReadyWithGPU(n *corev1.Node, pool *v1.ResourcePool, extraGPUs ...string) bool {
	if !NodeReady(n) || n.Spec.Unschedulable {
		return false
	}
	if pool != nil && pool.Spec.RDMA && !NodeHasRDMA(n) {
		return false
	}
	if (NodeGPUModel(n) != "" || n.Labels["gpu.nvidia.com/class"] != "") && NodeGPUCountWithExtra(n, extraGPUs...) <= 0 {
		return false
	}
	return true
}

// PodRequests returns the effective requests of a pod as the scheduler sees
// them: max(sum(containers)+sidecars, each init container) + overhead.
func PodRequests(p *corev1.Pod) corev1.ResourceList {
	reqs := corev1.ResourceList{}
	if p == nil {
		return reqs
	}
	add := func(dst, src corev1.ResourceList) {
		for k, v := range src {
			q := dst[k]
			q.Add(v)
			dst[k] = q
		}
	}
	for _, c := range p.Spec.Containers {
		add(reqs, c.Resources.Requests)
	}
	sidecars := corev1.ResourceList{}
	for _, c := range p.Spec.InitContainers {
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			add(reqs, c.Resources.Requests)
			add(sidecars, c.Resources.Requests)
			continue
		}
		need := sidecars.DeepCopy()
		add(need, c.Resources.Requests)
		for k, v := range need {
			if cur, ok := reqs[k]; !ok || v.Cmp(cur) > 0 {
				reqs[k] = v.DeepCopy()
			}
		}
	}
	if p.Spec.Resources != nil {
		for k, v := range p.Spec.Resources.Requests {
			if cur, ok := reqs[k]; !ok || v.Cmp(cur) > 0 {
				reqs[k] = v.DeepCopy()
			}
		}
	}
	add(reqs, p.Spec.Overhead)
	return reqs
}

// IsMIGResourceName reports whether name is an NVIDIA MIG device plugin resource (nvidia.com/mig-*).
func IsMIGResourceName(name corev1.ResourceName) bool {
	return strings.HasPrefix(string(name), migResourcePrefix)
}

// IsNVIDIAGPUResource reports whether name is a full NVIDIA GPU or MIG resource.
func IsNVIDIAGPUResource(name corev1.ResourceName) bool {
	return name == ResourceGPU || IsMIGResourceName(name)
}

// IsGPUResourceName reports whether name is a GPU extended resource
// (e.g. nvidia.com/gpu, amd.com/gpu, huawei.com/Ascend910).
func IsGPUResourceName(name corev1.ResourceName) bool {
	return IsGPUResourceNameWithExtra(name, nil)
}

// IsGPUResourceNameWithExtra reports whether name is a GPU extended resource,
// matching nvidia.com/gpu, */gpu, huawei.com/Ascend*, or any entry in extra
// (including explicit nvidia.com/mig-* names or trailing "*" prefix patterns).
func IsGPUResourceNameWithExtra(name corev1.ResourceName, extra []string) bool {
	s := string(name)
	if s == "" {
		return false
	}
	if name == ResourceGPU ||
		(len(s) > len(gpuResourceSuffix) && strings.HasSuffix(s, gpuResourceSuffix)) ||
		strings.HasPrefix(s, ascendResourcePrefix) {
		return true
	}
	for _, raw := range extra {
		e := strings.TrimSpace(raw)
		if e == "" {
			continue
		}
		if prefix, ok := strings.CutSuffix(e, "*"); ok {
			if strings.HasPrefix(s, prefix) {
				return true
			}
			continue
		}
		if s == e {
			return true
		}
	}
	return false
}

// ClusterGPUResourceNames collects distinct GPU extended resource names across cluster
// nodes and configured extras so Kueue ClusterQueues and Cohorts cover multi-vendor GPUs.
// Always falls back to ["nvidia.com/gpu"] when no GPU resources are discovered.
func ClusterGPUResourceNames(nodes []corev1.Node, extra []string) []string {
	seen := map[string]bool{}
	for _, raw := range extra {
		e := strings.TrimSpace(raw)
		if e != "" && !strings.HasSuffix(e, "*") {
			seen[e] = true
		}
	}
	addList := func(list corev1.ResourceList) {
		for name, q := range list {
			if q.Sign() <= 0 {
				continue
			}
			if IsGPUResourceNameWithExtra(name, extra) || IsMIGResourceName(name) {
				seen[string(name)] = true
			}
		}
	}
	for i := range nodes {
		addList(nodes[i].Status.Allocatable)
		addList(nodes[i].Status.Capacity)
	}
	if len(seen) == 0 {
		seen[string(ResourceGPU)] = true
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// PodEffectiveRequests returns a pod's effective GPU, milliCPU, and memory byte requests.
func PodEffectiveRequests(p *corev1.Pod) (gpu int32, milliCPU, memBytes int64) {
	return PodEffectiveRequestsWithExtra(p)
}

// PodEffectiveRequestsWithExtra returns a pod's effective GPU, milliCPU, and memory byte
// requests, recognizing extra configured GPU extended resource names.
func PodEffectiveRequestsWithExtra(p *corev1.Pod, extraGPUs ...string) (gpu int32, milliCPU, memBytes int64) {
	reqs := PodRequests(p)
	var gpuSum int64
	for k, q := range reqs {
		if IsGPUResourceNameWithExtra(k, extraGPUs) && q.Sign() > 0 {
			val := q.Value()
			if val > math.MaxInt32-gpuSum {
				gpuSum = math.MaxInt32
			} else {
				gpuSum += val
			}
		}
	}
	gpu = int32(gpuSum)
	if q, ok := reqs[corev1.ResourceCPU]; ok {
		milliCPU = q.MilliValue()
	}
	if q, ok := reqs[corev1.ResourceMemory]; ok {
		memBytes = q.Value()
	}
	return gpu, milliCPU, memBytes
}

// GPUSliceCounts returns power-of-two GPU slice sizes up to maxGPU.
func GPUSliceCounts(maxGPU int32) []int32 {
	out := make([]int32, 0, 4)
	for n := int32(1); n < maxGPU; n *= 2 {
		out = append(out, n)
	}
	out = append(out, maxGPU)
	return out
}

// CPUSliceCounts returns standard CPU slice sizes up to maxCPU.
func CPUSliceCounts(maxCPU int32) []int32 {
	presets := []int32{2, 4, 8, 16, 32, 64}
	out := make([]int32, 0, 4)
	for _, c := range presets {
		if c < maxCPU {
			out = append(out, c)
		}
	}
	if len(out) == 0 || out[len(out)-1] != maxCPU {
		out = append(out, maxCPU)
	}
	return out
}

func usableCPUAndMemoryGiB(n *corev1.Node, cfg platform.InstanceTypes) (cpuCores, memGiB int32) {
	rawMilli := NodeResource(n, corev1.ResourceCPU) * milliCore
	rawMem := NodeResource(n, corev1.ResourceMemory)
	if q, ok := n.Status.Allocatable[corev1.ResourceCPU]; ok && q.MilliValue() > 0 {
		rawMilli = q.MilliValue()
	}
	resMilli := cfg.Reserved.CPU.MilliValue()
	resMem := cfg.Reserved.Memory.Value()
	if rawMilli > resMilli {
		rawMilli -= resMilli
	}
	if rawMem > resMem {
		rawMem -= resMem
	}
	cpuCores = max(int32(rawMilli/milliCore), 1)
	memGiB = max(int32(rawMem/gib), 1)
	return cpuCores, memGiB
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

// InstanceTypesForNode derives standard sliced InstanceType specs for node,
// deducting platform system reservations when node capacity exceeds them.
func InstanceTypesForNode(n *corev1.Node, cfg platform.InstanceTypes) []*v1.InstanceType {
	return InstanceTypesForNodeWithGPU(n, cfg, platform.GPUConfig{})
}

// InstanceTypesForNodeWithGPU derives standard sliced InstanceType specs for node,
// recognizing platform-configured multi-vendor GPU extended resources.
// Non-NVIDIA GPU nodes set spec.gpuModel to the extended resource name verbatim so
// GPUResourceName and ResourceList project the vendor resource key accurately.
func InstanceTypesForNodeWithGPU(
	n *corev1.Node, cfg platform.InstanceTypes, gpuCfg platform.GPUConfig,
) []*v1.InstanceType {
	if !IsComputeNode(n) {
		return nil
	}
	cpuCores, memGiB := usableCPUAndMemoryGiB(n, cfg)
	gpuRes, gpuCount := NodeGPUInfo(n, gpuCfg.ResourceNames...)

	if gpuCount > 0 {
		rawModel := NodeGPUModel(n)
		specGPUModel := rawModel
		slug := naming.GPUSlug(rawModel)
		displayModel := rawModel
		if gpuRes != ResourceGPU {
			specGPUModel = string(gpuRes)
			if rawModel == "" {
				slug = gpuSlugFromResourceName(gpuRes)
				displayModel = string(gpuRes)
			}
		} else if displayModel == "" {
			displayModel = strings.ToUpper(slug)
		}
		hasRDMA := NodeHasRDMA(n) || nodeHasAnyResource(n, cfg.RDMA.Resources)
		gpuSlices := GPUSliceCounts(gpuCount)
		out := make([]*v1.InstanceType, 0, len(gpuSlices))
		for _, count := range gpuSlices {
			g := count
			sliceCPU := max(cpuCores*count/gpuCount, 1)
			sliceMem := max(memGiB*count/gpuCount, 1)
			name := fmt.Sprintf("gpu-%s-%dx", slug, count)
			display := fmt.Sprintf("%d×%s (%dC / %dGi)", count, displayModel, sliceCPU, sliceMem)
			var rdmaSpec *v1.InstanceTypeRDMASpec
			if hasRDMA && count == gpuCount {
				rdmaSpec = resolveRDMASpec(n, cfg.RDMA)
			}
			out = append(out, &v1.InstanceType{
				ObjectMeta: metav1.ObjectMeta{
					Name: name,
					Annotations: map[string]string{
						naming.AnnotationAutoManaged: valueTrue,
					},
				},
				Spec: v1.InstanceTypeSpec{
					DisplayName: display,
					CPU:         *resource.NewQuantity(int64(sliceCPU), resource.DecimalSI),
					Memory:      *resource.NewQuantity(int64(sliceMem)*gib, resource.BinarySI),
					GPU:         g,
					GPUModel:    specGPUModel,
					RDMA:        rdmaSpec,
				},
			})
		}
		return out
	}

	if NodeHasGPUIdentity(n) {
		return nil
	}

	cpuSlices := CPUSliceCounts(cpuCores)
	var cpuLabelKey, cpuRawModel, cpuSlug string
	if cfg.IncludeCPUModelInName {
		cpuLabelKey, cpuRawModel = NodeCPUModel(n)
		if cpuRawModel != "" {
			cpuSlug = naming.SanitizeName(cpuRawModel)
		}
	}
	out := make([]*v1.InstanceType, 0, len(cpuSlices))
	for _, c := range cpuSlices {
		sliceMem := max(memGiB*c/cpuCores, 1)
		name := fmt.Sprintf("cpu-%dc%dg", c, sliceMem)
		display := fmt.Sprintf("CPU %dC / %dGi", c, sliceMem)
		var selector map[string]string
		if cpuSlug != "" {
			name = fmt.Sprintf("cpu-%s-%dc%dg", cpuSlug, c, sliceMem)
			display = fmt.Sprintf("CPU %s %dC / %dGi", cpuRawModel, c, sliceMem)
			selector = map[string]string{cpuLabelKey: cpuRawModel}
		}
		out = append(out, &v1.InstanceType{
			ObjectMeta: metav1.ObjectMeta{
				Name: name,
				Annotations: map[string]string{
					naming.AnnotationAutoManaged: valueTrue,
				},
			},
			Spec: v1.InstanceTypeSpec{
				DisplayName:  display,
				CPU:          *resource.NewQuantity(int64(c), resource.DecimalSI),
				Memory:       *resource.NewQuantity(int64(sliceMem)*gib, resource.BinarySI),
				NodeSelector: selector,
			},
		})
	}
	return out
}

// SynthesizeInstanceTypesFromNodes deduplicates and sorts derived InstanceType specs across nodes.
func SynthesizeInstanceTypesFromNodes(nodes []*corev1.Node, cfg platform.InstanceTypes) []*v1.InstanceType {
	return SynthesizeInstanceTypesFromNodesWithGPU(nodes, cfg, platform.GPUConfig{})
}

// SynthesizeInstanceTypesFromNodesWithGPU deduplicates and sorts derived InstanceType specs
// across nodes using multi-vendor GPU configuration.
func SynthesizeInstanceTypesFromNodesWithGPU(
	nodes []*corev1.Node, cfg platform.InstanceTypes, gpuCfg platform.GPUConfig,
) []*v1.InstanceType {
	if len(nodes) == 0 {
		return nil
	}
	byName := map[string]*v1.InstanceType{}
	for _, n := range nodes {
		for _, it := range InstanceTypesForNodeWithGPU(n, cfg, gpuCfg) {
			if cur, exists := byName[it.Name]; !exists || (cur.Spec.RDMA == nil && it.Spec.RDMA != nil) {
				byName[it.Name] = it
			}
		}
	}
	out := make([]*v1.InstanceType, 0, len(byName))
	for _, it := range byName {
		out = append(out, it)
	}
	slices.SortFunc(out, func(a, b *v1.InstanceType) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return out
}

// GPUResourceName returns the extended resource key for a GPU model.
// Vendor plugins containing a slash are used verbatim; others default to nvidia.com/gpu.
func GPUResourceName(gpuModel string) corev1.ResourceName {
	if strings.Contains(gpuModel, "/") {
		return corev1.ResourceName(gpuModel)
	}
	return ResourceGPU
}

// ResourceList converts an InstanceTypeSpec's base compute resources into Kubernetes requests/limits.
// RDMA extended resources are only added when a Pod explicitly opts in via workspace.scclabs.dev/rdma=true.
func ResourceList(spec *v1.InstanceTypeSpec) corev1.ResourceList {
	out := corev1.ResourceList{}
	if spec == nil {
		return out
	}
	if spec.CPU.Sign() > 0 {
		out[corev1.ResourceCPU] = spec.CPU.DeepCopy()
	}
	if spec.Memory.Sign() > 0 {
		out[corev1.ResourceMemory] = spec.Memory.DeepCopy()
	}
	if spec.EphemeralStorage != nil && spec.EphemeralStorage.Sign() > 0 {
		out[corev1.ResourceEphemeralStorage] = spec.EphemeralStorage.DeepCopy()
	}
	if spec.GPU > 0 {
		out[GPUResourceName(spec.GPUModel)] = *resource.NewQuantity(int64(spec.GPU), resource.DecimalSI)
	}
	return out
}

// RDMAResourceList returns a copy of the RDMA extended resources declared by spec, if any.
func RDMAResourceList(spec *v1.InstanceTypeSpec) corev1.ResourceList {
	if spec == nil || spec.RDMA == nil || len(spec.RDMA.Resources) == 0 {
		return corev1.ResourceList{}
	}
	return corev1.ResourceList(spec.RDMA.Resources).DeepCopy()
}
