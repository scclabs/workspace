// Package instancetype provides pure Node hardware inspection, InstanceType slicing,
// specification validation, and Pod resource conversion helpers.
package instancetype

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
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
	// ResourceRDMA is the RDMA device plugin resource name.
	ResourceRDMA corev1.ResourceName = "rdma/hca"

	valueTrue = "true"
	milliCore = int64(1000)
	gib       = int64(1) << 30
)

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

// NodeGPUCount returns the allocatable NVIDIA GPU count (falling back to Capacity).
func NodeGPUCount(n *corev1.Node) int32 {
	if n == nil {
		return 0
	}
	if q, ok := n.Status.Allocatable[ResourceGPU]; ok {
		return int32(q.Value())
	}
	if q, ok := n.Status.Capacity[ResourceGPU]; ok {
		return int32(q.Value())
	}
	return 0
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
		"accelerator",
		"workspace.scclabs.dev/gpu-type",
	)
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

// NodeGPUMemoryGiB parses nvidia.com/gpu.memory (MiB) into whole GiB when present.
func NodeGPUMemoryGiB(n *corev1.Node) int32 {
	if n == nil {
		return 0
	}
	raw := strings.TrimSpace(n.Labels[naming.LabelGPUMemory])
	if raw == "" {
		return 0
	}
	mib, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || mib <= 0 {
		return 0
	}
	return int32((mib + 1023) / 1024)
}

// NodeHasRDMA reports whether node advertises RDMA capability via labels or resources.
func NodeHasRDMA(n *corev1.Node) bool {
	if n == nil {
		return false
	}
	if n.Labels[naming.LabelNetworkRDMA] == valueTrue ||
		n.Labels["feature.node.kubernetes.io/network-rdma.available"] == valueTrue {
		return true
	}
	if q, ok := n.Status.Allocatable[ResourceRDMA]; ok && q.Value() > 0 {
		return true
	}
	if q, ok := n.Status.Capacity[ResourceRDMA]; ok && q.Value() > 0 {
		return true
	}
	return false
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
	if !NodeReady(n) || n.Spec.Unschedulable {
		return false
	}
	if pool != nil && pool.Spec.RDMAEnabled && !NodeHasRDMA(n) {
		return false
	}
	if (NodeGPUModel(n) != "" || n.Labels["gpu.nvidia.com/class"] != "") && NodeGPUCount(n) <= 0 {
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
	add(reqs, p.Spec.Overhead)
	return reqs
}

// PodEffectiveRequests returns a pod's effective GPU, milliCPU, and memory byte requests.
func PodEffectiveRequests(p *corev1.Pod) (gpu int32, milliCPU, memBytes int64) {
	reqs := PodRequests(p)
	if q, ok := reqs[ResourceGPU]; ok {
		gpu = int32(q.Value())
	}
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

// InstanceTypesForNode derives standard sliced InstanceType specs for node,
// deducting platform system reservations when node capacity exceeds them.
func InstanceTypesForNode(n *corev1.Node, cfg platform.InstanceTypes) []*v1.InstanceType {
	if n == nil {
		return nil
	}
	cpuCores, memGiB := usableCPUAndMemoryGiB(n, cfg)
	gpuCount := NodeGPUCount(n)

	if gpuCount > 0 {
		gpuModel := NodeGPUModel(n)
		slug := naming.GPUSlug(gpuModel)
		gpuMemGiB := NodeGPUMemoryGiB(n)
		rdma := NodeHasRDMA(n)
		gpuSlices := GPUSliceCounts(gpuCount)
		out := make([]*v1.InstanceType, 0, len(gpuSlices))
		for _, count := range gpuSlices {
			g := count
			sliceCPU := max(cpuCores*count/gpuCount, 1)
			sliceMem := max(memGiB*count/gpuCount, 1)
			displayModel := gpuModel
			if displayModel == "" {
				displayModel = strings.ToUpper(slug)
			}
			name := fmt.Sprintf("gpu-%s-%dx", slug, count)
			display := fmt.Sprintf("%d×%s (%dC / %dGi)", count, displayModel, sliceCPU, sliceMem)
			if rdma {
				name = fmt.Sprintf("gpu-%s-rdma-%dx", slug, count)
				display = fmt.Sprintf("%d×%s RDMA (%dC / %dGi)", count, displayModel, sliceCPU, sliceMem)
			}
			var shm string
			if cfg.SharedMemoryPerGPU != nil && !cfg.SharedMemoryPerGPU.IsZero() {
				shm = resource.NewQuantity(cfg.SharedMemoryPerGPU.Value()*int64(count), resource.BinarySI).String()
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
					CPU:          sliceCPU,
					Memory:       fmt.Sprintf("%dGi", sliceMem),
					GPU:          &g,
					GPUType:      gpuModel,
					GPUMemoryGiB: gpuMemGiB,
					SharedMemory: shm,
					RDMA:         rdma,
				},
			})
		}
		return out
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
				CPU:          c,
				Memory:       fmt.Sprintf("%dGi", sliceMem),
				NodeSelector: selector,
			},
		})
	}
	return out
}

// SynthesizeInstanceTypesFromNodes deduplicates and sorts derived InstanceType specs across nodes.
func SynthesizeInstanceTypesFromNodes(nodes []*corev1.Node, cfg platform.InstanceTypes) []*v1.InstanceType {
	if len(nodes) == 0 {
		return nil
	}
	byName := map[string]*v1.InstanceType{}
	for _, n := range nodes {
		for _, it := range InstanceTypesForNode(n, cfg) {
			if _, exists := byName[it.Name]; !exists {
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

// Validate returns human-readable validation errors for an InstanceType specification.
func Validate(it *v1.InstanceType) []string {
	if it == nil {
		return []string{"instanceType is nil"}
	}
	var out []string
	if it.Spec.CPU <= 0 {
		out = append(out, "spec.cpu must be at least 1")
	}
	if _, err := resource.ParseQuantity(it.Spec.Memory); err != nil || it.Spec.Memory == "" {
		if it.Spec.Memory == "" {
			out = append(out, "spec.memory is required")
		} else {
			out = append(out, "spec.memory: "+err.Error())
		}
	}
	if it.Spec.EphemeralStorage != "" {
		if _, err := resource.ParseQuantity(it.Spec.EphemeralStorage); err != nil {
			out = append(out, "spec.ephemeralStorage: "+err.Error())
		}
	}
	if it.Spec.SharedMemory != "" {
		if _, err := resource.ParseQuantity(it.Spec.SharedMemory); err != nil {
			out = append(out, "spec.sharedMemory: "+err.Error())
		}
	}
	if it.Spec.GPU != nil && *it.Spec.GPU > 0 && strings.TrimSpace(it.Spec.GPUType) == "" {
		out = append(out, "spec.gpuType is required when spec.gpu is set")
	}
	if strings.TrimSpace(it.Spec.GPUType) != "" && (it.Spec.GPU == nil || *it.Spec.GPU == 0) {
		out = append(out, "spec.gpu must be set when spec.gpuType is set")
	}
	return out
}

// GPUResourceName returns the extended resource key for a GPU type.
// Vendor plugins containing a slash are used verbatim; others default to nvidia.com/gpu.
func GPUResourceName(gpuType string) corev1.ResourceName {
	if strings.Contains(gpuType, "/") {
		return corev1.ResourceName(gpuType)
	}
	return ResourceGPU
}

// ResourceList converts an InstanceTypeSpec into Kubernetes resource requests/limits.
func ResourceList(spec *v1.InstanceTypeSpec) corev1.ResourceList {
	out := corev1.ResourceList{}
	if spec == nil {
		return out
	}
	if spec.CPU > 0 {
		out[corev1.ResourceCPU] = *resource.NewQuantity(int64(spec.CPU), resource.DecimalSI)
	}
	if spec.Memory != "" {
		if mem, err := resource.ParseQuantity(spec.Memory); err == nil {
			out[corev1.ResourceMemory] = mem
		}
	}
	if spec.EphemeralStorage != "" {
		if disk, err := resource.ParseQuantity(spec.EphemeralStorage); err == nil {
			out[corev1.ResourceEphemeralStorage] = disk
		}
	}
	if spec.GPU != nil && *spec.GPU > 0 {
		out[GPUResourceName(spec.GPUType)] = *resource.NewQuantity(int64(*spec.GPU), resource.DecimalSI)
	}
	if spec.RDMA {
		out[ResourceRDMA] = *resource.NewQuantity(1, resource.DecimalSI)
	}
	return out
}

// Toleration converts an InstanceTypeToleration into a corev1.Toleration.
func Toleration(t *v1.InstanceTypeToleration) *corev1.Toleration {
	if t == nil {
		return nil
	}
	out := &corev1.Toleration{
		Key:      t.Key,
		Operator: corev1.TolerationOperator(t.Operator),
		Value:    t.Value,
		Effect:   corev1.TaintEffect(t.Effect),
	}
	if out.Operator == "" {
		if out.Value != "" {
			out.Operator = corev1.TolerationOpEqual
		} else {
			out.Operator = corev1.TolerationOpExists
		}
	}
	return out
}
