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

func clampInt32(v int64) int32 {
	if v <= 0 {
		return 0
	}
	if v > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(v)
}

func nodeExplicitResourceCount(n *corev1.Node, name corev1.ResourceName) (int32, bool) {
	if q, ok := n.Status.Allocatable[name]; ok {
		if q.Value() > 0 {
			return clampInt32(q.Value()), true
		}
		return 0, true
	}
	if q, ok := n.Status.Capacity[name]; ok && q.Value() > 0 {
		return clampInt32(q.Value()), true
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
	var best corev1.ResourceName
	var bestCount int32
	for name, q := range list {
		if !isGenericNonNVIDIAGPUResource(name) || q.Value() <= 0 {
			continue
		}
		if skipAllocatableZero {
			if _, present := allocatable[name]; present {
				continue
			}
		}
		if best == "" || name < best {
			best = name
			bestCount = clampInt32(q.Value())
		}
	}
	return best, bestCount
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
	// Short-circuit on probed CPU-only nodes when Allocatable reports no extended GPU resources.
	if n.Labels[naming.LabelGPUModel] == naming.GPUModelCPU && len(n.Status.Allocatable) > 0 {
		return "", 0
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

func detectNodeRDMAResourceInList(list corev1.ResourceList) corev1.ResourceName {
	if q, ok := list[ResourceRDMA]; ok && q.Value() > 0 {
		return ResourceRDMA
	}
	var best corev1.ResourceName
	for name, q := range list {
		if !strings.HasPrefix(string(name), rdmaResourcePrefix) || q.Value() <= 0 {
			continue
		}
		if best == "" || name < best {
			best = name
		}
	}
	return best
}

func detectNodeRDMAResource(n *corev1.Node) corev1.ResourceName {
	if r := detectNodeRDMAResourceInList(n.Status.Allocatable); r != "" {
		return r
	}
	if r := detectNodeRDMAResourceInList(n.Status.Capacity); r != "" {
		return r
	}
	return ResourceRDMA
}

func resolveRDMASpecFromSKU(sig nodeSKUSignature, cfg platform.InstanceTypeRDMA) *v1.InstanceTypeRDMASpec {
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
	if override := v1.RDMAMode(sig.rdmaModeOverride); override != "" {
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
		rdmaRes := sig.rdmaRes
		if rdmaRes == "" {
			rdmaRes = ResourceRDMA
		}
		resources = corev1.ResourceList{
			rdmaRes: *resource.NewQuantity(1, resource.DecimalSI),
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

// NodeWarmingReadyWithGPU reports whether a newly joined node has passed readiness
// and hardware capability checks, recognizing configured extra GPU resource names.
func NodeWarmingReadyWithGPU(n *corev1.Node, pool *v1.ResourcePool, extraGPUs ...string) bool {
	if !NodeReady(n) || n.Spec.Unschedulable {
		return false
	}
	if pool != nil && pool.Spec.RDMA && !NodeHasRDMA(n) {
		return false
	}
	poolGPU := ""
	if pool != nil {
		poolGPU = strings.TrimSpace(pool.Spec.GPUModel)
	}
	expectsGPU := NodeHasGPUIdentity(n) || (poolGPU != "" && !strings.EqualFold(poolGPU, naming.GPUModelCPU))
	if expectsGPU && NodeGPUCountWithExtra(n, extraGPUs...) <= 0 {
		return false
	}
	return true
}

// PodRequests returns the effective requests of a pod as the scheduler sees
// them: max(sum(containers)+sum(sidecars), max(each initContainer+preceding sidecars), pod.Spec.Resources) + overhead.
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
	// BUG-14: Track running app+sidecars sum separately from regular initContainer
	// peaks so a sidecar declared AFTER an initContainer is never added onto that
	// earlier initContainer's peak.
	sidecars := corev1.ResourceList{}
	maxInit := corev1.ResourceList{}
	for _, c := range p.Spec.InitContainers {
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			add(reqs, c.Resources.Requests)
			add(sidecars, c.Resources.Requests)
			continue
		}
		need := sidecars.DeepCopy()
		add(need, c.Resources.Requests)
		for k, v := range need {
			if cur, ok := maxInit[k]; !ok || v.Cmp(cur) > 0 {
				maxInit[k] = v.DeepCopy()
			}
		}
	}
	for k, v := range maxInit {
		if cur, ok := reqs[k]; !ok || v.Cmp(cur) > 0 {
			reqs[k] = v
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

// NodeResourceMilli returns allocatable resource in milli-units (falling back to Capacity).
func NodeResourceMilli(n *corev1.Node, name corev1.ResourceName) int64 {
	if n == nil {
		return 0
	}
	if q, ok := n.Status.Allocatable[name]; ok && q.MilliValue() > 0 {
		return q.MilliValue()
	}
	if q, ok := n.Status.Capacity[name]; ok && q.MilliValue() > 0 {
		return q.MilliValue()
	}
	return 0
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
// matching nvidia.com/gpu, */gpu, huawei.com/Ascend*, or any exact entry in extra.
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
		if e != "" && s == e {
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
		if e := strings.TrimSpace(raw); e != "" {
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

func pickPrimaryGPUResource(cur, cand string) string {
	if cand == "" {
		return cur
	}
	if cur == "" || cand < cur {
		return cand
	}
	return cur
}

func listGPURequestScalar(list corev1.ResourceList, extra []string) (int64, string) {
	if len(list) == 0 {
		return 0, ""
	}
	var total int64
	var primary string
	for k, q := range list {
		if k == corev1.ResourceCPU || k == corev1.ResourceMemory || k == corev1.ResourceEphemeralStorage {
			continue
		}
		if q.Sign() <= 0 || !IsGPUResourceNameWithExtra(k, extra) {
			continue
		}
		total += q.Value()
		primary = pickPrimaryGPUResource(primary, string(k))
	}
	return total, primary
}

func extractResourceScalars(
	reqs corev1.ResourceList, extraGPUResources []string,
) (milliCPU, memBytes, gpuCount int64, gpuResource string) {
	if len(reqs) == 0 {
		return 0, 0, 0, ""
	}
	if q, ok := reqs[corev1.ResourceCPU]; ok {
		milliCPU = q.MilliValue()
	}
	if q, ok := reqs[corev1.ResourceMemory]; ok {
		memBytes = q.Value()
	}
	gpuCount, gpuResource = listGPURequestScalar(reqs, extraGPUResources)
	return milliCPU, memBytes, gpuCount, gpuResource
}

// PodEffectiveRequestsScalar computes a Pod's effective CPU (millicores), memory (bytes),
// GPU count, and primary GPU extended resource name matching exact PodRequests semantics
// (max(sum(containers)+sidecars, each initContainer+preceding sidecars, pod.Spec.Resources)
// + pod.Spec.Overhead) with zero heap allocations.
func PodEffectiveRequestsScalar(
	pod *corev1.Pod, extraGPUResources ...string,
) (milliCPU, memBytes, gpuCount int64, gpuResource string) {
	if pod == nil {
		return 0, 0, 0, ""
	}
	for i := range pod.Spec.Containers {
		cCPU, cMem, cGPU, cRes := extractResourceScalars(pod.Spec.Containers[i].Resources.Requests, extraGPUResources)
		milliCPU += cCPU
		memBytes += cMem
		if cGPU > 0 {
			gpuCount += cGPU
			gpuResource = pickPrimaryGPUResource(gpuResource, cRes)
		}
	}

	var sidecarCPU, sidecarMem, sidecarGPU int64
	var maxInitCPU, maxInitMem, maxInitGPU int64
	for i := range pod.Spec.InitContainers {
		ic := &pod.Spec.InitContainers[i]
		cCPU, cMem, cGPU, cRes := extractResourceScalars(ic.Resources.Requests, extraGPUResources)
		if cGPU > 0 {
			gpuResource = pickPrimaryGPUResource(gpuResource, cRes)
		}
		if ic.RestartPolicy != nil && *ic.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			milliCPU += cCPU
			memBytes += cMem
			gpuCount += cGPU
			sidecarCPU += cCPU
			sidecarMem += cMem
			sidecarGPU += cGPU
			continue
		}
		maxInitCPU = max(maxInitCPU, sidecarCPU+cCPU)
		maxInitMem = max(maxInitMem, sidecarMem+cMem)
		maxInitGPU = max(maxInitGPU, sidecarGPU+cGPU)
	}
	milliCPU = max(milliCPU, maxInitCPU)
	memBytes = max(memBytes, maxInitMem)
	gpuCount = max(gpuCount, maxInitGPU)

	if pod.Spec.Resources != nil {
		pCPU, pMem, pGPU, pRes := extractResourceScalars(pod.Spec.Resources.Requests, extraGPUResources)
		milliCPU = max(milliCPU, pCPU)
		memBytes = max(memBytes, pMem)
		if pGPU > 0 {
			gpuCount = max(gpuCount, pGPU)
			gpuResource = pickPrimaryGPUResource(gpuResource, pRes)
		}
	}

	oCPU, oMem, oGPU, oRes := extractResourceScalars(pod.Spec.Overhead, extraGPUResources)
	milliCPU += oCPU
	memBytes += oMem
	if oGPU > 0 {
		gpuCount += oGPU
		gpuResource = pickPrimaryGPUResource(gpuResource, oRes)
	}

	return milliCPU, memBytes, gpuCount, gpuResource
}

// PodEffectiveRequests returns a pod's effective GPU, milliCPU, and memory byte requests.
func PodEffectiveRequests(p *corev1.Pod) (gpu int32, milliCPU, memBytes int64) {
	return PodEffectiveRequestsWithExtra(p)
}

// PodEffectiveRequestsWithExtra returns a pod's effective GPU, milliCPU, and memory byte
// requests, recognizing extra configured GPU extended resource names.
func PodEffectiveRequestsWithExtra(p *corev1.Pod, extraGPUs ...string) (gpu int32, milliCPU, memBytes int64) {
	milliCPU, memBytes, gpuCount, _ := PodEffectiveRequestsScalar(p, extraGPUs...)
	if gpuCount > math.MaxInt32 {
		gpu = math.MaxInt32
	} else {
		gpu = int32(gpuCount)
	}
	return gpu, milliCPU, memBytes
}

// GPUSliceCounts returns power-of-two GPU slice sizes up to maxGPU.
func GPUSliceCounts(maxGPU int32) []int32 {
	if maxGPU <= 0 {
		return nil
	}
	out := make([]int32, 0, 4)
	for n := int64(1); n < int64(maxGPU); n *= 2 {
		out = append(out, int32(n))
	}
	out = append(out, maxGPU)
	return out
}

// CPUSliceCounts returns standard CPU slice sizes up to maxCPU.
func CPUSliceCounts(maxCPU int32) []int32 {
	if maxCPU <= 0 {
		return nil
	}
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
	var rawMilli int64
	if q, ok := n.Status.Allocatable[corev1.ResourceCPU]; ok && q.MilliValue() > 0 {
		rawMilli = q.MilliValue()
	} else {
		rawMilli = NodeResource(n, corev1.ResourceCPU) * milliCore
	}
	rawMem := NodeResource(n, corev1.ResourceMemory)
	// BUG-14: Clamp negative reservations to 0 and subtract monotonically without
	// jumping upward when raw <= reserved.
	resMilli := max(cfg.Reserved.CPU.MilliValue(), 0)
	resMem := max(cfg.Reserved.Memory.Value(), 0)
	usableMilli := max(rawMilli-resMilli, 0)
	usableMem := max(rawMem-resMem, 0)
	cpuCores = max(clampInt32(usableMilli/milliCore), 1)
	memGiB = max(clampInt32(usableMem/gib), 1)
	return cpuCores, memGiB
}

type nodeSKUSignature struct {
	cpuCores         int32
	memGiB           int32
	gpuRes           corev1.ResourceName
	gpuCount         int32
	rawGPUModel      string
	hasRDMA          bool
	rdmaModeOverride string
	rdmaRes          corev1.ResourceName
	cpuLabelKey      string
	cpuRawModel      string
}

func computeNodeSKUSignature(
	n *corev1.Node, cfg platform.InstanceTypes, gpuCfg platform.GPUConfig,
) (nodeSKUSignature, bool) {
	if !IsComputeNode(n) {
		return nodeSKUSignature{}, false
	}
	cpuCores, memGiB := usableCPUAndMemoryGiB(n, cfg)
	gpuRes, gpuCount := NodeGPUInfo(n, gpuCfg.ResourceNames...)
	if gpuCount > 0 {
		hasRDMA := NodeHasRDMA(n) || nodeHasAnyResource(n, cfg.RDMA.Resources)
		var rdmaOverride string
		var rdmaRes corev1.ResourceName
		if hasRDMA {
			rdmaOverride = strings.TrimSpace(n.Labels[naming.LabelRDMAMode])
			if len(cfg.RDMA.Resources) == 0 {
				rdmaRes = detectNodeRDMAResource(n)
			}
		}
		return nodeSKUSignature{
			cpuCores:         cpuCores,
			memGiB:           memGiB,
			gpuRes:           gpuRes,
			gpuCount:         gpuCount,
			rawGPUModel:      NodeGPUModel(n),
			hasRDMA:          hasRDMA,
			rdmaModeOverride: rdmaOverride,
			rdmaRes:          rdmaRes,
		}, true
	}
	if NodeHasGPUIdentity(n) {
		return nodeSKUSignature{}, false
	}
	var cpuLabelKey, cpuRawModel string
	if cfg.IncludeCPUModelInName {
		cpuLabelKey, cpuRawModel = NodeCPUModel(n)
	}
	return nodeSKUSignature{
		cpuCores:    cpuCores,
		memGiB:      memGiB,
		cpuLabelKey: cpuLabelKey,
		cpuRawModel: cpuRawModel,
	}, true
}

func instanceTypesForSKU(sig nodeSKUSignature, cfg platform.InstanceTypes) []*v1.InstanceType {
	if sig.gpuCount > 0 {
		rawModel := sig.rawGPUModel
		specGPUModel := rawModel
		slug := naming.GPUSlug(rawModel)
		displayModel := rawModel
		if sig.gpuRes != ResourceGPU {
			specGPUModel = string(sig.gpuRes)
			if rawModel == "" {
				slug = naming.GPUSlugFromResourceName(string(sig.gpuRes))
				displayModel = string(sig.gpuRes)
			}
		} else if displayModel == "" {
			displayModel = strings.ToUpper(slug)
		}
		gpuSlices := GPUSliceCounts(sig.gpuCount)
		out := make([]*v1.InstanceType, 0, len(gpuSlices))
		for _, count := range gpuSlices {
			g := count
			sliceCPU := max(clampInt32(int64(sig.cpuCores)*int64(count)/int64(sig.gpuCount)), 1)
			sliceMem := max(clampInt32(int64(sig.memGiB)*int64(count)/int64(sig.gpuCount)), 1)
			name := naming.BoundedName(fmt.Sprintf("gpu-%s-%dx", slug, count))
			display := fmt.Sprintf("%d×%s (%dC / %dGi)", count, displayModel, sliceCPU, sliceMem)
			var rdmaSpec *v1.InstanceTypeRDMASpec
			if sig.hasRDMA && count == sig.gpuCount {
				rdmaSpec = resolveRDMASpecFromSKU(sig, cfg.RDMA)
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

	cpuSlices := CPUSliceCounts(sig.cpuCores)
	var cpuSlug string
	if sig.cpuRawModel != "" {
		cpuSlug = naming.SanitizeName(sig.cpuRawModel)
	}
	out := make([]*v1.InstanceType, 0, len(cpuSlices))
	for _, c := range cpuSlices {
		sliceMem := max(clampInt32(int64(sig.memGiB)*int64(c)/int64(sig.cpuCores)), 1)
		name := naming.BoundedName(fmt.Sprintf("cpu-%dc%dg", c, sliceMem))
		display := fmt.Sprintf("CPU %dC / %dGi", c, sliceMem)
		var selector map[string]string
		if cpuSlug != "" {
			name = naming.BoundedName(fmt.Sprintf("cpu-%s-%dc%dg", cpuSlug, c, sliceMem))
			display = fmt.Sprintf("CPU %s %dC / %dGi", sig.cpuRawModel, c, sliceMem)
			selector = map[string]string{sig.cpuLabelKey: sig.cpuRawModel}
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

// InstanceTypesForNodeWithGPU derives standard sliced InstanceType specs for node,
// recognizing platform-configured multi-vendor GPU extended resources.
// Non-NVIDIA GPU nodes set spec.gpuModel to the extended resource name verbatim so
// GPUResourceName and ResourceList project the vendor resource key accurately.
func InstanceTypesForNodeWithGPU(
	n *corev1.Node, cfg platform.InstanceTypes, gpuCfg platform.GPUConfig,
) []*v1.InstanceType {
	sig, ok := computeNodeSKUSignature(n, cfg, gpuCfg)
	if !ok {
		return nil
	}
	return instanceTypesForSKU(sig, cfg)
}

// SynthesizeInstanceTypesFromNodes deduplicates and sorts derived InstanceType specs across nodes.
func SynthesizeInstanceTypesFromNodes(nodes []*corev1.Node, cfg platform.InstanceTypes) []*v1.InstanceType {
	return SynthesizeInstanceTypesFromNodesWithGPU(nodes, cfg, platform.GPUConfig{})
}

// SynthesizeInstanceTypesFromNodesWithGPU deduplicates nodes by hardware SKU signature
// in deterministic order (conservative CPU/memory lower bound per flavor name, preferring RDMA
// capabilities when present), then sorts derived specs across nodes.
func SynthesizeInstanceTypesFromNodesWithGPU(
	nodes []*corev1.Node, cfg platform.InstanceTypes, gpuCfg platform.GPUConfig,
) []*v1.InstanceType {
	if len(nodes) == 0 {
		return nil
	}
	seenSKU := make(map[nodeSKUSignature]struct{}, 16)
	skus := make([]nodeSKUSignature, 0, 16)
	for _, n := range nodes {
		sig, ok := computeNodeSKUSignature(n, cfg, gpuCfg)
		if !ok {
			continue
		}
		if _, dup := seenSKU[sig]; dup {
			continue
		}
		seenSKU[sig] = struct{}{}
		skus = append(skus, sig)
	}
	// Deterministic sort: conservative (smallest CPU, then smallest memory) first, with RDMA preferred.
	slices.SortFunc(skus, func(a, b nodeSKUSignature) int {
		if c := cmp.Compare(a.gpuRes, b.gpuRes); c != 0 {
			return c
		}
		if c := cmp.Compare(a.rawGPUModel, b.rawGPUModel); c != 0 {
			return c
		}
		if c := cmp.Compare(a.gpuCount, b.gpuCount); c != 0 {
			return c
		}
		if c := cmp.Compare(a.cpuCores, b.cpuCores); c != 0 {
			return c
		}
		if c := cmp.Compare(a.memGiB, b.memGiB); c != 0 {
			return c
		}
		if a.hasRDMA != b.hasRDMA {
			if a.hasRDMA {
				return -1
			}
			return 1
		}
		if c := cmp.Compare(a.rdmaModeOverride, b.rdmaModeOverride); c != 0 {
			return c
		}
		if c := cmp.Compare(a.rdmaRes, b.rdmaRes); c != 0 {
			return c
		}
		if c := cmp.Compare(a.cpuLabelKey, b.cpuLabelKey); c != 0 {
			return c
		}
		return cmp.Compare(a.cpuRawModel, b.cpuRawModel)
	})

	byName := make(map[string]*v1.InstanceType, 32)
	for _, sig := range skus {
		for _, it := range instanceTypesForSKU(sig, cfg) {
			cur, exists := byName[it.Name]
			if !exists {
				byName[it.Name] = it
				continue
			}
			// BUG-14: Always keep the conservative lower bound across every SKU
			// mapping to the same InstanceType name, while preserving RDMA if any
			// matching node provides RDMA.
			merged := cur.DeepCopy()
			changedBounds := false
			if it.Spec.CPU.Cmp(merged.Spec.CPU) < 0 {
				merged.Spec.CPU = it.Spec.CPU.DeepCopy()
				changedBounds = true
			}
			if it.Spec.Memory.Cmp(merged.Spec.Memory) < 0 {
				merged.Spec.Memory = it.Spec.Memory.DeepCopy()
				changedBounds = true
			}
			if merged.Spec.RDMA == nil && it.Spec.RDMA != nil {
				merged.Spec.RDMA = it.Spec.RDMA.DeepCopy()
			}
			if changedBounds && merged.Spec.GPU > 0 {
				model := merged.Spec.GPUModel
				if idx := strings.Index(merged.Spec.DisplayName, " ("); idx > 0 {
					prefix := merged.Spec.DisplayName[:idx]
					merged.Spec.DisplayName = fmt.Sprintf("%s (%dC / %dGi)",
						prefix, merged.Spec.CPU.Value(), merged.Spec.Memory.Value()/gib)
				} else if model != "" {
					merged.Spec.DisplayName = fmt.Sprintf("%d×%s (%dC / %dGi)",
						merged.Spec.GPU, model, merged.Spec.CPU.Value(), merged.Spec.Memory.Value()/gib)
				}
			}
			byName[it.Name] = merged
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
