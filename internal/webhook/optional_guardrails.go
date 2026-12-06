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

package webhook

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	maxSafeGPUCount      = int64(10000)
	maxSafeQuantityBytes = int64(1) << 50 // 1 PiB
)

func isOptionalInstanceType(ns *corev1.Namespace, cfg *platform.Config) bool {
	if ns != nil && ns.Labels[naming.LabelInstanceTypePolicy] != "" {
		return ns.Labels[naming.LabelInstanceTypePolicy] == string(v1.InstanceTypePolicyOptional)
	}
	return cfg != nil && cfg.InstanceTypes.DefaultPolicy == string(v1.InstanceTypePolicyOptional)
}

func isForbiddenNVIDIAEnvName(name string) bool {
	return name == "NVIDIA_VISIBLE_DEVICES" || name == "NVIDIA_MOUNT_DEVICES"
}

func isForbiddenNVIDIAEnvPrefix(prefix string) bool {
	return strings.HasPrefix(prefix, "NVIDIA_VISIBLE_DEVICES") ||
		strings.HasPrefix(prefix, "NVIDIA_MOUNT_DEVICES")
}

// validateFinalRuntimeClass ensures runtimeClassName=nvidia is only used on Pods
// requesting a positive nvidia.com/gpu quantity, blocking 0-GPU runtime smuggling.
func validateFinalRuntimeClass(ps *corev1.PodSpec) error {
	if ps == nil || ps.RuntimeClassName == nil || *ps.RuntimeClassName != runtimeClassNVIDIA {
		return nil
	}
	_, nvidiaGPU, _, _, err := podUpperBoundResources(ps)
	if err != nil {
		return err
	}
	if nvidiaGPU <= 0 {
		return fmt.Errorf(
			"runtimeClassName %q requires a positive %s resource request in Workspace namespaces",
			runtimeClassNVIDIA, instancetype.ResourceGPU,
		)
	}
	return nil
}

// validateForbiddenEnvFrom inspects referenced ConfigMaps and Secrets in envFrom
// (when readable in the workspace namespace) to reject NVIDIA_VISIBLE_DEVICES and
// NVIDIA_MOUNT_DEVICES overrides injected indirectly via envFrom.
func validateForbiddenEnvFrom(ctx context.Context, c client.Reader, namespace string, ps *corev1.PodSpec) error {
	if c == nil || namespace == "" || ps == nil {
		return nil
	}
	checkSources := func(scope string, sources []corev1.EnvFromSource) error {
		for i := range sources {
			src := &sources[i]
			if isForbiddenNVIDIAEnvPrefix(src.Prefix) {
				return fmt.Errorf("%s: envFrom prefix %q is forbidden in Workspace namespaces", scope, src.Prefix)
			}
			if src.ConfigMapRef != nil && src.ConfigMapRef.Name != "" {
				cm := &corev1.ConfigMap{}
				if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: src.ConfigMapRef.Name}, cm); err != nil {
					if apierrors.IsNotFound(err) {
						continue
					}
					return fmt.Errorf("%s: read envFrom ConfigMap %q: %w", scope, src.ConfigMapRef.Name, err)
				}
				for k := range cm.Data {
					if isForbiddenNVIDIAEnvName(src.Prefix + k) {
						return fmt.Errorf("%s: envFrom ConfigMap %q defines forbidden env %q", scope, src.ConfigMapRef.Name, src.Prefix+k)
					}
				}
				for k := range cm.BinaryData {
					if isForbiddenNVIDIAEnvName(src.Prefix + k) {
						return fmt.Errorf("%s: envFrom ConfigMap %q defines forbidden env %q", scope, src.ConfigMapRef.Name, src.Prefix+k)
					}
				}
			}
			if src.SecretRef != nil && src.SecretRef.Name != "" {
				sec := &corev1.Secret{}
				if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: src.SecretRef.Name}, sec); err != nil {
					if apierrors.IsNotFound(err) {
						continue
					}
					return fmt.Errorf("%s: read envFrom Secret %q: %w", scope, src.SecretRef.Name, err)
				}
				for k := range sec.Data {
					if isForbiddenNVIDIAEnvName(src.Prefix + k) {
						return fmt.Errorf("%s: envFrom Secret %q defines forbidden env %q", scope, src.SecretRef.Name, src.Prefix+k)
					}
				}
				for k := range sec.StringData {
					if isForbiddenNVIDIAEnvName(src.Prefix + k) {
						return fmt.Errorf("%s: envFrom Secret %q defines forbidden env %q", scope, src.SecretRef.Name, src.Prefix+k)
					}
				}
			}
		}
		return nil
	}
	for i := range ps.Containers {
		if err := checkSources(fmt.Sprintf("container %q", ps.Containers[i].Name), ps.Containers[i].EnvFrom); err != nil {
			return err
		}
	}
	for i := range ps.InitContainers {
		if err := checkSources(fmt.Sprintf("initContainer %q", ps.InitContainers[i].Name), ps.InitContainers[i].EnvFrom); err != nil {
			return err
		}
	}
	for i := range ps.EphemeralContainers {
		if err := checkSources(fmt.Sprintf("ephemeralContainer %q", ps.EphemeralContainers[i].Name), ps.EphemeralContainers[i].EnvFrom); err != nil {
			return err
		}
	}
	return nil
}

func loadPlatformConfig(ctx context.Context, loader *platform.Loader) (*platform.Config, error) {
	if loader == nil {
		return platform.Parse(nil)
	}
	return loader.Get(ctx)
}

// BuildTrustedSAPrefixes constructs the deduplicated list of trusted controller
// ServiceAccount prefixes from the operator's own namespace and optional CSV flags.
// When explicit is true and csv is empty, only operatorNamespace is included and
// platform defaults (devbox-system, kubeport-system) are not appended.
func BuildTrustedSAPrefixes(operatorNamespace, csv string, explicit bool) []string {
	var out []string
	add := func(p string) {
		p = strings.TrimSpace(p)
		if p != "" && !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	if ns := strings.TrimSpace(operatorNamespace); ns != "" {
		add("system:serviceaccount:" + ns + ":")
	}
	if explicit || strings.TrimSpace(csv) != "" {
		for p := range strings.SplitSeq(csv, ",") {
			add(p)
		}
		return out
	}
	for _, p := range defaultTrustedSAPrefixes {
		add(p)
	}
	return out
}

func isTrustedCallerWithPrefixes(username string, customPrefixes []string) bool {
	if strings.HasPrefix(username, "system:node:") {
		return true
	}
	prefixes := customPrefixes
	if prefixes == nil {
		prefixes = defaultTrustedSAPrefixes
	}
	for _, p := range prefixes {
		if strings.HasPrefix(username, p) {
			return true
		}
	}
	return false
}

// applyOptionalNativePodSpec validates and normalizes a PodSpec submitted without
// an InstanceType in an instanceTypePolicy=Optional Workspace. It fills missing
// CPU/memory defaults on containers and initContainers, enforces per-GPU and
// CPU-only resource ratio guardrails across both requests and limits (including
// Pod-level spec.resources), injects NVIDIA RuntimeClass and toleration when
// nvidia.com/gpu is requested, and optionally applies full-node RDMA.
func applyOptionalNativePodSpec(
	ctx context.Context,
	c client.Reader,
	spec *corev1.PodSpec,
	annotations *map[string]string,
	rdmaRequested bool,
	stampCNIGranted bool,
	cfg *platform.Config,
) (bool, error) {
	if err := rejectOptionalUnauthorizedDevices(spec, cfg.InstanceTypes.RDMA.Resources); err != nil {
		return false, err
	}
	changed := defaultOptionalContainerResources(spec, cfg.InstanceTypes.OptionalGuardrails)

	gpu, nvidiaGPU, milliCPU, memBytes, err := podUpperBoundResources(spec)
	if err != nil {
		return false, err
	}
	if err := validateOptionalResourceGuardrails(gpu, milliCPU, memBytes, cfg.InstanceTypes.OptionalGuardrails); err != nil {
		return false, err
	}

	if nvidiaGPU > 0 {
		if spec.RuntimeClassName == nil {
			rc := runtimeClassNVIDIA
			spec.RuntimeClassName = &rc
			changed = true
		}
		if !hasToleration(spec.Tolerations, string(instancetype.ResourceGPU)) {
			spec.Tolerations = append(spec.Tolerations, corev1.Toleration{
				Key:      string(instancetype.ResourceGPU),
				Operator: corev1.TolerationOpExists,
				Effect:   corev1.TaintEffectNoSchedule,
			})
			changed = true
		}
	}

	if rdmaRequested {
		matchedIT, err := resolveOptionalRDMAInstanceType(ctx, c, gpu, spec.NodeSelector)
		if err != nil {
			return false, err
		}
		if len(matchedIT.Spec.NodeSelector) > 0 {
			if spec.NodeSelector == nil {
				spec.NodeSelector = map[string]string{}
			}
			for k, v := range matchedIT.Spec.NodeSelector {
				if spec.NodeSelector[k] != v {
					spec.NodeSelector[k] = v
					changed = true
				}
			}
		}
		if applyRDMAToPodSpec(spec, annotations, matchedIT.Spec.RDMA, stampCNIGranted) {
			changed = true
		}
	}

	return changed, nil
}

func rejectOptionalUnauthorizedDevices(spec *corev1.PodSpec, configuredRDMA corev1.ResourceList) error {
	isForbiddenDevice := func(name corev1.ResourceName) bool {
		s := string(name)
		if strings.HasPrefix(s, "rdma/") ||
			strings.HasPrefix(s, "mellanox.com/") ||
			s == "nvidia.com/roce" ||
			strings.HasPrefix(s, "nvidia.com/mig-") {
			return true
		}
		_, inCfg := configuredRDMA[name]
		return inCfg
	}
	checkList := func(scope string, list corev1.ResourceList) error {
		for name, qty := range list {
			if qty.Sign() > 0 && isForbiddenDevice(name) {
				return fmt.Errorf(
					"%s cannot request device resource %q directly; RDMA and MIG resources are injected by the platform",
					scope, name,
				)
			}
		}
		return nil
	}
	for i := range spec.Containers {
		c := &spec.Containers[i]
		if err := checkList(fmt.Sprintf("container %q", c.Name), c.Resources.Requests); err != nil {
			return err
		}
		if err := checkList(fmt.Sprintf("container %q", c.Name), c.Resources.Limits); err != nil {
			return err
		}
	}
	for i := range spec.InitContainers {
		c := &spec.InitContainers[i]
		if err := checkList(fmt.Sprintf("initContainer %q", c.Name), c.Resources.Requests); err != nil {
			return err
		}
		if err := checkList(fmt.Sprintf("initContainer %q", c.Name), c.Resources.Limits); err != nil {
			return err
		}
	}
	if spec.Resources != nil {
		if err := checkList("pod spec.resources", spec.Resources.Requests); err != nil {
			return err
		}
		if err := checkList("pod spec.resources", spec.Resources.Limits); err != nil {
			return err
		}
	}
	return nil
}

func defaultOptionalContainerResources(spec *corev1.PodSpec, g platform.OptionalInstanceTypeGuardrails) bool {
	changed := false
	normalizeList := func(containers []corev1.Container) {
		for i := range containers {
			res := &containers[i].Resources
			if normalizeContainerResource(res, corev1.ResourceCPU, g.DefaultCPU) {
				changed = true
			}
			if normalizeContainerResource(res, corev1.ResourceMemory, g.DefaultMemory) {
				changed = true
			}
			for _, gpuKey := range collectContainerGPUKeys(res) {
				if normalizeContainerResource(res, gpuKey, resource.Quantity{}) {
					changed = true
				}
			}
		}
	}
	normalizeList(spec.Containers)
	normalizeList(spec.InitContainers)
	if spec.Resources != nil {
		if normalizeContainerResource(spec.Resources, corev1.ResourceCPU, resource.Quantity{}) {
			changed = true
		}
		if normalizeContainerResource(spec.Resources, corev1.ResourceMemory, resource.Quantity{}) {
			changed = true
		}
	}
	return changed
}

func collectContainerGPUKeys(res *corev1.ResourceRequirements) []corev1.ResourceName {
	seen := map[corev1.ResourceName]bool{}
	var out []corev1.ResourceName
	for k := range res.Requests {
		if instancetype.IsGPUResourceName(k) && !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	for k := range res.Limits {
		if instancetype.IsGPUResourceName(k) && !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	return out
}

func normalizeContainerResource(res *corev1.ResourceRequirements, name corev1.ResourceName, fallback resource.Quantity) bool {
	changed := false
	req, hasReq := res.Requests[name]
	lim, hasLim := res.Limits[name]
	if !hasReq || req.IsZero() {
		val := fallback
		if hasLim && !lim.IsZero() {
			val = lim
		}
		if val.Sign() > 0 {
			if res.Requests == nil {
				res.Requests = corev1.ResourceList{}
			}
			res.Requests[name] = val.DeepCopy()
			req = val
			hasReq = true
			changed = true
		}
	}
	if (!hasLim || lim.IsZero()) && hasReq && req.Sign() > 0 {
		if res.Limits == nil {
			res.Limits = corev1.ResourceList{}
		}
		res.Limits[name] = req.DeepCopy()
		changed = true
	}
	return changed
}

func validateQuantityBounds(scope string, name corev1.ResourceName, q resource.Quantity) error {
	if q.Sign() < 0 {
		return fmt.Errorf("%s has negative %s quantity (%s)", scope, name, q.String())
	}
	if instancetype.IsGPUResourceName(name) {
		if q.Value() > maxSafeGPUCount {
			return fmt.Errorf("%s %s quantity (%s) exceeds maximum supported bound (%d)", scope, name, q.String(), maxSafeGPUCount)
		}
		return nil
	}
	if q.Value() > maxSafeQuantityBytes {
		return fmt.Errorf("%s %s quantity (%s) exceeds maximum supported bound", scope, name, q.String())
	}
	return nil
}

func extractResourceBounds(scope string, reqs, lims corev1.ResourceList) (
	nv, cpuMilli, mem int64, customGPUs map[corev1.ResourceName]int64, err error,
) {
	addKey := func(name corev1.ResourceName, q resource.Quantity) {
		switch {
		case name == corev1.ResourceCPU:
			cpuMilli = max(cpuMilli, q.MilliValue())
		case name == corev1.ResourceMemory:
			mem = max(mem, q.Value())
		case name == instancetype.ResourceGPU:
			nv = max(nv, q.Value())
		case instancetype.IsGPUResourceName(name):
			if customGPUs == nil {
				customGPUs = make(map[corev1.ResourceName]int64, 1)
			}
			customGPUs[name] = max(customGPUs[name], q.Value())
		}
	}
	for name, q := range reqs {
		if bErr := validateQuantityBounds(scope, name, q); bErr != nil {
			return 0, 0, 0, nil, bErr
		}
		addKey(name, q)
	}
	for name, q := range lims {
		if bErr := validateQuantityBounds(scope, name, q); bErr != nil {
			return 0, 0, 0, nil, bErr
		}
		addKey(name, q)
	}
	return nv, cpuMilli, mem, customGPUs, nil
}

func addGPUMap(dst *map[corev1.ResourceName]int64, src map[corev1.ResourceName]int64) {
	if len(src) == 0 {
		return
	}
	if *dst == nil {
		*dst = make(map[corev1.ResourceName]int64, len(src))
	}
	for k, v := range src {
		(*dst)[k] += v
	}
}

func maxGPUMap(dst *map[corev1.ResourceName]int64, src map[corev1.ResourceName]int64) {
	if len(src) == 0 {
		return
	}
	if *dst == nil {
		*dst = make(map[corev1.ResourceName]int64, len(src))
	}
	for k, v := range src {
		(*dst)[k] = max((*dst)[k], v)
	}
}

// podUpperBoundResources computes the effective Pod total GPU, NVIDIA GPU,
// milliCPU, and memory upper bounds across both requests and limits (including
// initContainers, native sidecars, and Pod-level spec.resources), rejecting
// negative or out-of-range quantities without allocating DeepCopy snapshots.
func podUpperBoundResources(spec *corev1.PodSpec) (gpu, nvidiaGPU int32, milliCPU, memBytes int64, err error) {
	var (
		sumNV, sumOtherGPU, sumCPU, sumMem    int64
		sidecarNV, sidecarCPU, sidecarMem     int64
		maxInitNV, maxInitCPU, maxInitMem     int64
		extraGPUSums, sidecarExtra, initExtra map[corev1.ResourceName]int64
	)

	for i := range spec.Containers {
		c := &spec.Containers[i]
		nv, cpu, mem, customGPUs, bErr := extractResourceBounds(fmt.Sprintf("container %q", c.Name), c.Resources.Requests, c.Resources.Limits)
		if bErr != nil {
			return 0, 0, 0, 0, bErr
		}
		sumNV += nv
		sumCPU += cpu
		sumMem += mem
		addGPUMap(&extraGPUSums, customGPUs)
	}

	for i := range spec.InitContainers {
		c := &spec.InitContainers[i]
		nv, cpu, mem, customGPUs, bErr := extractResourceBounds(fmt.Sprintf("initContainer %q", c.Name), c.Resources.Requests, c.Resources.Limits)
		if bErr != nil {
			return 0, 0, 0, 0, bErr
		}
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			sumNV += nv
			sumCPU += cpu
			sumMem += mem
			sidecarNV += nv
			sidecarCPU += cpu
			sidecarMem += mem
			addGPUMap(&extraGPUSums, customGPUs)
			addGPUMap(&sidecarExtra, customGPUs)
			continue
		}
		maxInitNV = max(maxInitNV, nv+sidecarNV)
		maxInitCPU = max(maxInitCPU, cpu+sidecarCPU)
		maxInitMem = max(maxInitMem, mem+sidecarMem)
		for k, v := range sidecarExtra {
			maxGPUMap(&initExtra, map[corev1.ResourceName]int64{k: v + customGPUs[k]})
		}
		for k, v := range customGPUs {
			if _, seen := sidecarExtra[k]; !seen {
				maxGPUMap(&initExtra, map[corev1.ResourceName]int64{k: v})
			}
		}
	}

	nvTotal := max(sumNV, maxInitNV)
	milliCPU = max(sumCPU, maxInitCPU)
	memBytes = max(sumMem, maxInitMem)
	maxGPUMap(&extraGPUSums, initExtra)

	if spec.Resources != nil {
		nv, cpu, mem, customGPUs, bErr := extractResourceBounds("pod spec.resources", spec.Resources.Requests, spec.Resources.Limits)
		if bErr != nil {
			return 0, 0, 0, 0, bErr
		}
		nvTotal = max(nvTotal, nv)
		milliCPU = max(milliCPU, cpu)
		memBytes = max(memBytes, mem)
		maxGPUMap(&extraGPUSums, customGPUs)
	}

	for name, q := range spec.Overhead {
		switch {
		case name == corev1.ResourceCPU:
			milliCPU += q.MilliValue()
		case name == corev1.ResourceMemory:
			memBytes += q.Value()
		case name == instancetype.ResourceGPU:
			nvTotal += q.Value()
		case instancetype.IsGPUResourceName(name):
			addGPUMap(&extraGPUSums, map[corev1.ResourceName]int64{name: q.Value()})
		}
	}

	for _, v := range extraGPUSums {
		if v > 0 {
			sumOtherGPU = min(sumOtherGPU+v, math.MaxInt32)
		}
	}

	if nvTotal > 0 {
		nvidiaGPU = int32(min(nvTotal, maxSafeGPUCount))
	}
	if totalGPU := min(nvTotal+sumOtherGPU, math.MaxInt32); totalGPU > 0 {
		gpu = int32(totalGPU)
	}
	return gpu, nvidiaGPU, milliCPU, memBytes, nil
}

func safeMul(count int32, perUnit int64) int64 {
	if count <= 0 || perUnit <= 0 {
		return 0
	}
	if int64(count) > math.MaxInt64/perUnit {
		return math.MaxInt64
	}
	return int64(count) * perUnit
}

func validateOptionalResourceGuardrails(
	gpu int32,
	milliCPU, memBytes int64,
	g platform.OptionalInstanceTypeGuardrails,
) error {
	if gpu > 0 {
		maxCPU := safeMul(gpu, g.MaxCPUPerGPU.MilliValue())
		if maxCPU > 0 && milliCPU > maxCPU {
			return fmt.Errorf(
				"pod CPU (%s) exceeds optional-mode guardrail (%s for %d GPU(s)); reduce CPU or specify %s",
				resource.NewMilliQuantity(milliCPU, resource.DecimalSI).String(),
				resource.NewMilliQuantity(maxCPU, resource.DecimalSI).String(),
				gpu, naming.LabelInstanceType,
			)
		}
		maxMem := safeMul(gpu, g.MaxMemoryPerGPU.Value())
		if maxMem > 0 && memBytes > maxMem {
			return fmt.Errorf(
				"pod memory (%s) exceeds optional-mode guardrail (%s for %d GPU(s)); reduce memory or specify %s",
				resource.NewQuantity(memBytes, resource.BinarySI).String(),
				resource.NewQuantity(maxMem, resource.BinarySI).String(),
				gpu, naming.LabelInstanceType,
			)
		}
		return nil
	}

	maxCPU := g.MaxCPUOnlyPodCPU.MilliValue()
	if maxCPU > 0 && milliCPU > maxCPU {
		return fmt.Errorf(
			"CPU-only pod CPU (%s) exceeds optional-mode guardrail (%s); reduce CPU or specify %s",
			resource.NewMilliQuantity(milliCPU, resource.DecimalSI).String(),
			g.MaxCPUOnlyPodCPU.String(),
			naming.LabelInstanceType,
		)
	}
	maxMem := g.MaxCPUOnlyPodMemory.Value()
	if maxMem > 0 && memBytes > maxMem {
		return fmt.Errorf(
			"CPU-only pod memory (%s) exceeds optional-mode guardrail (%s); reduce memory or specify %s",
			resource.NewQuantity(memBytes, resource.BinarySI).String(),
			g.MaxCPUOnlyPodMemory.String(),
			naming.LabelInstanceType,
		)
	}
	return nil
}

// resolveOptionalRDMAInstanceType verifies that a native GPU request without an
// InstanceType meets the full-node GPU count of RDMA-capable InstanceTypes (within
// the pinned gpu-model family if specified, or across all RDMA families otherwise).
func resolveOptionalRDMAInstanceType(
	ctx context.Context,
	c client.Reader,
	gpu int32,
	nodeSelector map[string]string,
) (*v1.InstanceType, error) {
	if gpu <= 0 {
		return nil, fmt.Errorf(
			"%s=true without an InstanceType requires a full-node GPU request (got 0 GPUs)",
			naming.LabelNetworkRDMA,
		)
	}
	var list v1.InstanceTypeList
	if err := c.List(ctx, &list); err != nil {
		return nil, fmt.Errorf("list instance types for RDMA validation: %w", err)
	}
	pinnedSlug := ""
	if raw := nodeSelector[naming.LabelGPUModel]; raw != "" {
		pinnedSlug = naming.GPUSlug(raw)
	}

	var best *v1.InstanceType
	var maxRequiredGPU int32
	for i := range list.Items {
		it := &list.Items[i]
		if it.Spec.RDMA == nil || it.Spec.GPU <= 0 {
			continue
		}
		if pinnedSlug != "" && naming.GPUSlug(it.Spec.GPUModel) != pinnedSlug {
			continue
		}
		if it.Spec.GPU > maxRequiredGPU {
			maxRequiredGPU = it.Spec.GPU
		}
		if gpu >= it.Spec.GPU && (best == nil || it.Spec.GPU > best.Spec.GPU) {
			best = it
		}
	}
	if best == nil || gpu < maxRequiredGPU {
		return nil, fmt.Errorf(
			"%s=true without an InstanceType requires a full-node GPU request matching an RDMA-capable InstanceType (requested %d GPU(s))",
			naming.LabelNetworkRDMA, gpu,
		)
	}
	return best, nil
}
