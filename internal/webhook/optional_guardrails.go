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
	"maps"
	"math"
	"slices"
	"strings"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	maxSafeGPUCount      = int64(10000)
	maxSafeCPUMilli      = int64(1_000_000_000) // 1,000,000 cores
	maxSafeQuantityBytes = int64(1) << 50       // 1 PiB
)

var (
	maxSafeGPUQty   = *resource.NewQuantity(maxSafeGPUCount, resource.DecimalSI)
	maxSafeCPUQty   = *resource.NewMilliQuantity(maxSafeCPUMilli, resource.DecimalSI)
	maxSafeBytesQty = *resource.NewQuantity(maxSafeQuantityBytes, resource.BinarySI)
)

func formatScope(scopeKind, scopeName string) string {
	if scopeName == "" {
		return scopeKind
	}
	return fmt.Sprintf("%s %q", scopeKind, scopeName)
}

func safeAddInt64(a, b int64) (int64, bool) {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64, false
	}
	if b < 0 && a < math.MinInt64-b {
		return math.MinInt64, false
	}
	return a + b, true
}

func checkedAddInt64(a, b int64, resLabel string) (int64, error) {
	sum, ok := safeAddInt64(a, b)
	if !ok {
		return 0, denyErr(reasonOptionalGuardrail, "aggregate %s resource quantity overflows int64", resLabel)
	}
	return sum, nil
}

// isOptionalInstanceType reports whether the namespace runs native resources
// instead of the InstanceType catalog. The workspace policy and namespace label
// win; otherwise only an explicit platform-level Optional opts out. A missing or
// unreadable platform config fails closed to Strict so the optional guardrails
// cannot be skipped by simply omitting configuration.
func isOptionalInstanceType(info *admissionNamespaceInfo, cfg *platform.Config) bool {
	if info != nil {
		if info.instanceTypePolicy != "" {
			return info.instanceTypePolicy == string(v1.InstanceTypePolicyOptional)
		}
		if info.ns != nil && info.ns.Labels[naming.LabelInstanceTypePolicy] != "" {
			return info.ns.Labels[naming.LabelInstanceTypePolicy] == string(v1.InstanceTypePolicyOptional)
		}
	}
	if cfg != nil && cfg.InstanceTypes.DefaultPolicy != "" {
		return cfg.InstanceTypes.DefaultPolicy == string(v1.InstanceTypePolicyOptional)
	}
	return false
}

// validateFinalRuntimeClass ensures GPU/accelerator RuntimeClasses (nvidia or any
// vendorRules[].runtimeClassName) are only used on Pods requesting a positive
// matching accelerator resource (or webhook-granted MIG when allowMIG is true),
// blocking 0-GPU runtime smuggling (SEC-03).
func validateFinalRuntimeClass(ps *corev1.PodSpec, allowMIG bool, cfg *platform.Config, extraGPUs ...string) error {
	if ps == nil || ps.RuntimeClassName == nil || *ps.RuntimeClassName == "" {
		return nil
	}
	rc := *ps.RuntimeClassName
	if rc == runtimeClassNVIDIA {
		bounds, err := podUpperBoundResourcesWithExtra(ps, extraGPUs)
		if err != nil {
			return err
		}
		if bounds.nvidiaGPU <= 0 && (!allowMIG || bounds.migGPU <= 0) {
			return denyErr(
				reasonSecurityGuard,
				"runtimeClassName %q requires a positive %s resource request in Workspace namespaces",
				runtimeClassNVIDIA, instancetype.ResourceGPU,
			)
		}
		return nil
	}
	for _, r := range effectiveVendorRules(cfg) {
		if r.RuntimeClassName != "" && r.RuntimeClassName == rc {
			if !podSpecRequestsVendorResource(ps, r) {
				return denyErr(
					reasonSecurityGuard,
					"runtimeClassName %q requires a positive %s resource request in Workspace namespaces",
					rc, r.ResourcePrefix,
				)
			}
			return nil
		}
	}
	return nil
}

var (
	defaultCfgOnce sync.Once
	defaultCfgVal  *platform.Config
	defaultCfgErr  error
)

func loadPlatformConfig(ctx context.Context, loader *platformloader.Loader) (*platform.Config, error) {
	if loader == nil {
		defaultCfgOnce.Do(func() {
			defaultCfgVal, defaultCfgErr = platform.Parse(nil)
		})
		return defaultCfgVal, defaultCfgErr
	}
	return loader.Get(ctx)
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
	if cfg == nil {
		var err error
		if cfg, err = platform.Parse(nil); err != nil {
			return false, err
		}
	}
	if !rdmaRequested {
		if err := rejectOptionalUnauthorizedDevices(spec, cfg.InstanceTypes.RDMA.Resources); err != nil {
			return false, err
		}
	} else {
		if err := rejectOptionalUnauthorizedDevicesForRDMA(spec, cfg.InstanceTypes.RDMA.Resources); err != nil {
			return false, err
		}
	}
	extraGPUs := gpuExtraResources(cfg)
	changed := defaultOptionalContainerResources(spec, cfg.InstanceTypes.OptionalGuardrails, extraGPUs...)

	bounds, err := podUpperBoundResourcesWithExtra(spec, extraGPUs)
	if err != nil {
		return false, err
	}
	if err := validateOptionalResourceGuardrails(bounds.gpu, bounds.milliCPU, bounds.memBytes, cfg.InstanceTypes.OptionalGuardrails); err != nil {
		return false, err
	}

	if bounds.nvidiaGPU > 0 {
		if !hasToleration(spec.Tolerations, string(instancetype.ResourceGPU)) {
			spec.Tolerations = append(spec.Tolerations, corev1.Toleration{
				Key:      string(instancetype.ResourceGPU),
				Operator: corev1.TolerationOpExists,
				Effect:   corev1.TaintEffectNoSchedule,
			})
			changed = true
		}
	}
	if spec.RuntimeClassName == nil {
		if rc := resolveVendorRuntimeClassForPodSpec(spec, bounds.nvidiaGPU > 0, cfg); rc != "" {
			spec.RuntimeClassName = &rc
			changed = true
		}
	}

	if rdmaRequested {
		matchedIT, err := resolveOptionalRDMAInstanceType(ctx, c, bounds, spec.NodeSelector)
		if err != nil {
			return false, err
		}
		if matchedIT.Spec.RDMA != nil {
			if matchedIT.Spec.RDMA.Mode != "" &&
				matchedIT.Spec.RDMA.Mode != v1.RDMAModeMultus &&
				matchedIT.Spec.RDMA.Mode != v1.RDMAModeIB {
				return false, denyErr(
					reasonRDMAPolicy,
					"InstanceType %q uses forbidden RDMA mode %q; only Multus or IB is allowed",
					matchedIT.Name, matchedIT.Spec.RDMA.Mode,
				)
			}
			if err := cfg.ValidateRDMAAnnotations(matchedIT.Spec.RDMA.Annotations); err != nil {
				return false, fmt.Errorf("InstanceType %q: %w", matchedIT.Name, err)
			}
			if err := rejectUnauthorizedPrimaryRDMAResources(spec, cfg.InstanceTypes.RDMA.Resources, matchedIT.Spec.RDMA.Resources); err != nil {
				return false, err
			}
		} else if err := rejectOptionalUnauthorizedDevices(spec, cfg.InstanceTypes.RDMA.Resources); err != nil {
			return false, err
		}
		if len(matchedIT.Spec.NodeSelector) > 0 {
			if spec.NodeSelector == nil {
				spec.NodeSelector = make(map[string]string, len(matchedIT.Spec.NodeSelector))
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

func resolveVendorRuntimeClassForResource(gpuResName corev1.ResourceName, cfg *platform.Config) string {
	for _, rule := range effectiveVendorRules(cfg) {
		if rc := strings.TrimSpace(rule.RuntimeClassName); rc != "" && matchesVendorResource(gpuResName, rule) {
			return rc
		}
	}
	if instancetype.IsNVIDIAGPUResource(gpuResName) {
		return runtimeClassNVIDIA
	}
	return ""
}

func resolveVendorRuntimeClassForPodSpec(spec *corev1.PodSpec, hasNVIDIAGPU bool, cfg *platform.Config) string {
	for _, rule := range effectiveVendorRules(cfg) {
		if rc := strings.TrimSpace(rule.RuntimeClassName); rc != "" && podSpecRequestsVendorResource(spec, rule) {
			return rc
		}
	}
	if hasNVIDIAGPU {
		return runtimeClassNVIDIA
	}
	return ""
}

func isForbiddenOptionalDevice(name corev1.ResourceName, configuredRDMA corev1.ResourceList) bool {
	s := string(name)
	if strings.HasPrefix(s, "rdma/") ||
		strings.HasPrefix(s, "mellanox.com/") ||
		s == "nvidia.com/roce" ||
		instancetype.IsMIGResourceName(name) {
		return true
	}
	_, inCfg := configuredRDMA[name]
	return inCfg
}

func rejectOptionalUnauthorizedDevices(spec *corev1.PodSpec, configuredRDMA corev1.ResourceList) error {
	return rejectOptionalDevices(spec, configuredRDMA, false)
}

// rejectOptionalUnauthorizedDevicesForRDMA blocks MIG resources everywhere and RDMA
// resources outside containers[0] so Optional-mode RDMA remains idempotent across
// reinvocation, UPDATE, and child ReplicaSet/Pod admission.
func rejectOptionalUnauthorizedDevicesForRDMA(spec *corev1.PodSpec, configuredRDMA corev1.ResourceList) error {
	return rejectOptionalDevices(spec, configuredRDMA, true)
}

func rejectOptionalDevices(spec *corev1.PodSpec, configuredRDMA corev1.ResourceList, allowPrimaryRDMA bool) error {
	checkList := func(scopeKind, scopeName string, list corev1.ResourceList, migOnly bool) error {
		for name, qty := range list {
			if qty.Sign() <= 0 || !isForbiddenOptionalDevice(name, configuredRDMA) {
				continue
			}
			if migOnly && !instancetype.IsMIGResourceName(name) {
				continue
			}
			reason := reasonRDMAPolicy
			if instancetype.IsMIGResourceName(name) {
				reason = reasonMIGForbidden
			}
			return denyErr(
				reason,
				"%s cannot request device resource %q directly; RDMA and MIG resources are injected by the platform",
				formatScope(scopeKind, scopeName), name,
			)
		}
		return nil
	}
	for i := range spec.Containers {
		c := &spec.Containers[i]
		migOnly := allowPrimaryRDMA && i == 0
		if err := checkList("container", c.Name, c.Resources.Requests, migOnly); err != nil {
			return err
		}
		if err := checkList("container", c.Name, c.Resources.Limits, migOnly); err != nil {
			return err
		}
	}
	for i := range spec.InitContainers {
		c := &spec.InitContainers[i]
		if err := checkList("initContainer", c.Name, c.Resources.Requests, false); err != nil {
			return err
		}
		if err := checkList("initContainer", c.Name, c.Resources.Limits, false); err != nil {
			return err
		}
	}
	if spec.Resources != nil {
		if err := checkList("pod spec.resources", "", spec.Resources.Requests, false); err != nil {
			return err
		}
		if err := checkList("pod spec.resources", "", spec.Resources.Limits, false); err != nil {
			return err
		}
	}
	if len(spec.Overhead) > 0 {
		if err := checkList("pod spec.overhead", "", spec.Overhead, false); err != nil {
			return err
		}
	}
	return nil
}

// rejectUnauthorizedPrimaryRDMAResources verifies any pre-existing RDMA device on
// containers[0] matches the resolved full-node InstanceType's allowed RDMA keys
// and does not exceed its authorized quantity.
func rejectUnauthorizedPrimaryRDMAResources(
	spec *corev1.PodSpec,
	configuredRDMA, allowedRDMA corev1.ResourceList,
) error {
	if len(spec.Containers) == 0 {
		return nil
	}
	c := &spec.Containers[0]
	check := func(list corev1.ResourceList) error {
		for name, qty := range list {
			if qty.Sign() <= 0 || !isForbiddenOptionalDevice(name, configuredRDMA) {
				continue
			}
			if instancetype.IsMIGResourceName(name) {
				return denyErr(reasonMIGForbidden, "container %q cannot request MIG resource %q directly", c.Name, name)
			}
			want, ok := allowedRDMA[name]
			if !ok || qty.Cmp(want) > 0 {
				return denyErr(
					reasonRDMAPolicy,
					"container %q cannot request device resource %q directly; RDMA and MIG resources are injected by the platform",
					c.Name, name,
				)
			}
		}
		return nil
	}
	if err := check(c.Resources.Requests); err != nil {
		return err
	}
	return check(c.Resources.Limits)
}

func defaultOptionalContainerResources(spec *corev1.PodSpec, g platform.OptionalInstanceTypeGuardrails, extraGPUs ...string) bool {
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
			for _, gpuKey := range collectContainerGPUKeys(res, extraGPUs) {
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

func collectContainerGPUKeys(res *corev1.ResourceRequirements, extraGPUs []string) []corev1.ResourceName {
	var out []corev1.ResourceName
	add := func(k corev1.ResourceName) {
		if !instancetype.IsGPUResourceNameWithExtra(k, extraGPUs) || slices.Contains(out, k) {
			return
		}
		out = append(out, k)
	}
	for k := range res.Requests {
		add(k)
	}
	for k := range res.Limits {
		add(k)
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

func validateQuantityBounds(scopeKind, scopeName string, name corev1.ResourceName, q resource.Quantity, extraGPUs []string) error {
	if q.Sign() < 0 {
		return denyErr(reasonOptionalGuardrail, "%s has negative %s quantity (%s)", formatScope(scopeKind, scopeName), name, q.String())
	}
	if name == corev1.ResourceCPU {
		if q.Cmp(maxSafeCPUQty) > 0 {
			return denyErr(
				reasonOptionalGuardrail,
				"%s %s quantity (%s) exceeds maximum supported bound (%s)",
				formatScope(scopeKind, scopeName), name, q.String(), maxSafeCPUQty.String(),
			)
		}
		return nil
	}
	if instancetype.IsGPUResourceNameWithExtra(name, extraGPUs) || instancetype.IsMIGResourceName(name) {
		if q.Cmp(maxSafeGPUQty) > 0 {
			return denyErr(
				reasonOptionalGuardrail,
				"%s %s quantity (%s) exceeds maximum supported bound (%d)",
				formatScope(scopeKind, scopeName), name, q.String(), maxSafeGPUCount,
			)
		}
		return nil
	}
	if q.Cmp(maxSafeBytesQty) > 0 {
		return denyErr(
			reasonOptionalGuardrail,
			"%s %s quantity (%s) exceeds maximum supported bound",
			formatScope(scopeKind, scopeName), name, q.String(),
		)
	}
	return nil
}

func extractResourceBounds(scopeKind, scopeName string, reqs, lims corev1.ResourceList, extraGPUs []string) (
	nv, mig, cpuMilli, mem int64, customGPUs map[corev1.ResourceName]int64, err error,
) {
	addKey := func(name corev1.ResourceName, q resource.Quantity) {
		switch {
		case name == corev1.ResourceCPU:
			cpuMilli = max(cpuMilli, q.MilliValue())
		case name == corev1.ResourceMemory:
			mem = max(mem, q.Value())
		case name == instancetype.ResourceGPU:
			nv = max(nv, q.Value())
		case instancetype.IsMIGResourceName(name):
			mig = max(mig, q.Value())
		case instancetype.IsGPUResourceNameWithExtra(name, extraGPUs):
			if customGPUs == nil {
				customGPUs = make(map[corev1.ResourceName]int64, 1)
			}
			customGPUs[name] = max(customGPUs[name], q.Value())
		}
	}
	for name, q := range reqs {
		if bErr := validateQuantityBounds(scopeKind, scopeName, name, q, extraGPUs); bErr != nil {
			return 0, 0, 0, 0, nil, bErr
		}
		addKey(name, q)
	}
	for name, q := range lims {
		if bErr := validateQuantityBounds(scopeKind, scopeName, name, q, extraGPUs); bErr != nil {
			return 0, 0, 0, 0, nil, bErr
		}
		addKey(name, q)
	}
	return nv, mig, cpuMilli, mem, customGPUs, nil
}

func addGPUMap(dst *map[corev1.ResourceName]int64, src map[corev1.ResourceName]int64) error {
	if len(src) == 0 {
		return nil
	}
	if *dst == nil {
		*dst = make(map[corev1.ResourceName]int64, len(src))
	}
	for k, v := range src {
		sum, err := checkedAddInt64((*dst)[k], v, string(k))
		if err != nil {
			return err
		}
		(*dst)[k] = sum
	}
	return nil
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

type podResourceUpperBounds struct {
	gpu           int32
	nvidiaGPU     int32
	migGPU        int32
	milliCPU      int64
	memBytes      int64
	gpuByResource map[corev1.ResourceName]int32
}

func (b podResourceUpperBounds) gpuForResource(res corev1.ResourceName) int32 {
	if res == instancetype.ResourceGPU {
		return b.nvidiaGPU
	}
	return b.gpuByResource[res]
}

type resourceTuple struct {
	nv    int64
	mig   int64
	cpu   int64
	mem   int64
	extra map[corev1.ResourceName]int64
}

func (t *resourceTuple) add(o resourceTuple) error {
	var err error
	if t.nv, err = checkedAddInt64(t.nv, o.nv, string(instancetype.ResourceGPU)); err != nil {
		return err
	}
	if t.mig, err = checkedAddInt64(t.mig, o.mig, "mig"); err != nil {
		return err
	}
	if t.cpu, err = checkedAddInt64(t.cpu, o.cpu, string(corev1.ResourceCPU)); err != nil {
		return err
	}
	if t.mem, err = checkedAddInt64(t.mem, o.mem, string(corev1.ResourceMemory)); err != nil {
		return err
	}
	return addGPUMap(&t.extra, o.extra)
}

func (t *resourceTuple) maxWith(o resourceTuple) {
	t.nv = max(t.nv, o.nv)
	t.mig = max(t.mig, o.mig)
	t.cpu = max(t.cpu, o.cpu)
	t.mem = max(t.mem, o.mem)
	maxGPUMap(&t.extra, o.extra)
}

func addOverheadToTuple(t *resourceTuple, overhead corev1.ResourceList, extraGPUs []string) error {
	for name, q := range overhead {
		if err := validateQuantityBounds("pod spec.overhead", "", name, q, extraGPUs); err != nil {
			return err
		}
		var err error
		switch name {
		case corev1.ResourceCPU:
			t.cpu, err = checkedAddInt64(t.cpu, q.MilliValue(), string(corev1.ResourceCPU))
		case corev1.ResourceMemory:
			t.mem, err = checkedAddInt64(t.mem, q.Value(), string(corev1.ResourceMemory))
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// podUpperBoundResourcesWithExtra computes the effective Pod total GPU, full
// NVIDIA GPU, NVIDIA MIG, milliCPU, and memory upper bounds across both requests
// and limits (including initContainers, native sidecars, Pod-level spec.resources,
// and spec.overhead), recognizing configured multi-vendor GPU extended resources
// without allocating DeepCopy snapshots or risking int64 overflow.
func podUpperBoundResourcesWithExtra(spec *corev1.PodSpec, extraGPUs []string) (podResourceUpperBounds, error) {
	var sum, sidecar, maxInit resourceTuple

	for i := range spec.Containers {
		c := &spec.Containers[i]
		nv, mig, cpu, mem, customGPUs, err := extractResourceBounds(
			"container", c.Name, c.Resources.Requests, c.Resources.Limits, extraGPUs,
		)
		if err != nil {
			return podResourceUpperBounds{}, err
		}
		if err := sum.add(resourceTuple{nv: nv, mig: mig, cpu: cpu, mem: mem, extra: customGPUs}); err != nil {
			return podResourceUpperBounds{}, err
		}
	}

	for i := range spec.InitContainers {
		c := &spec.InitContainers[i]
		nv, mig, cpu, mem, customGPUs, err := extractResourceBounds(
			"initContainer", c.Name, c.Resources.Requests, c.Resources.Limits, extraGPUs,
		)
		if err != nil {
			return podResourceUpperBounds{}, err
		}
		cur := resourceTuple{nv: nv, mig: mig, cpu: cpu, mem: mem, extra: customGPUs}
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			if err := sum.add(cur); err != nil {
				return podResourceUpperBounds{}, err
			}
			if err := sidecar.add(cur); err != nil {
				return podResourceUpperBounds{}, err
			}
			continue
		}
		combined := resourceTuple{nv: sidecar.nv, mig: sidecar.mig, cpu: sidecar.cpu, mem: sidecar.mem}
		if len(sidecar.extra) > 0 {
			combined.extra = maps.Clone(sidecar.extra)
		}
		if err := combined.add(cur); err != nil {
			return podResourceUpperBounds{}, err
		}
		maxInit.maxWith(combined)
	}

	total := sum
	total.maxWith(maxInit)

	if spec.Resources != nil {
		nv, mig, cpu, mem, customGPUs, err := extractResourceBounds(
			"pod spec.resources", "", spec.Resources.Requests, spec.Resources.Limits, extraGPUs,
		)
		if err != nil {
			return podResourceUpperBounds{}, err
		}
		total.maxWith(resourceTuple{nv: nv, mig: mig, cpu: cpu, mem: mem, extra: customGPUs})
	}

	if err := addOverheadToTuple(&total, spec.Overhead, extraGPUs); err != nil {
		return podResourceUpperBounds{}, err
	}

	var sumOtherGPU int64
	for _, v := range total.extra {
		if v > 0 {
			if s, ok := safeAddInt64(sumOtherGPU, v); ok {
				sumOtherGPU = min(s, math.MaxInt32)
			} else {
				sumOtherGPU = math.MaxInt32
			}
		}
	}

	out := podResourceUpperBounds{
		milliCPU: total.cpu,
		memBytes: total.mem,
	}
	if len(total.extra) > 0 {
		out.gpuByResource = make(map[corev1.ResourceName]int32, len(total.extra))
		for k, v := range total.extra {
			if v > 0 {
				out.gpuByResource[k] = int32(min(v, maxSafeGPUCount))
			}
		}
	}
	if total.nv > 0 {
		out.nvidiaGPU = int32(min(total.nv, maxSafeGPUCount))
	}
	if total.mig > 0 {
		out.migGPU = int32(min(total.mig, maxSafeGPUCount))
	}
	totalGPU, ok1 := safeAddInt64(total.nv, total.mig)
	totalGPU2, ok2 := safeAddInt64(totalGPU, sumOtherGPU)
	if !ok1 || !ok2 {
		out.gpu = math.MaxInt32
	} else if clamped := min(totalGPU2, math.MaxInt32); clamped > 0 {
		out.gpu = int32(clamped)
	}
	return out, nil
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
			return denyErr(
				reasonOptionalGuardrail,
				"pod CPU (%s) exceeds optional-mode guardrail (%s for %d GPU(s)); reduce CPU or specify %s",
				resource.NewMilliQuantity(milliCPU, resource.DecimalSI).String(),
				resource.NewMilliQuantity(maxCPU, resource.DecimalSI).String(),
				gpu, naming.LabelInstanceType,
			)
		}
		maxMem := safeMul(gpu, g.MaxMemoryPerGPU.Value())
		if maxMem > 0 && memBytes > maxMem {
			return denyErr(
				reasonOptionalGuardrail,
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
		return denyErr(
			reasonOptionalGuardrail,
			"CPU-only pod CPU (%s) exceeds optional-mode guardrail (%s); reduce CPU or specify %s",
			resource.NewMilliQuantity(milliCPU, resource.DecimalSI).String(),
			g.MaxCPUOnlyPodCPU.String(),
			naming.LabelInstanceType,
		)
	}
	maxMem := g.MaxCPUOnlyPodMemory.Value()
	if maxMem > 0 && memBytes > maxMem {
		return denyErr(
			reasonOptionalGuardrail,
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
	bounds podResourceUpperBounds,
	nodeSelector map[string]string,
) (*v1.InstanceType, error) {
	if bounds.gpu <= 0 {
		return nil, denyErr(
			reasonRDMAPolicy,
			"%s=true without an InstanceType requires a full-node GPU request (got 0 GPUs)",
			naming.LabelNetworkRDMA,
		)
	}
	var list v1.InstanceTypeList
	if err := c.List(ctx, &list); err != nil {
		return nil, fmt.Errorf("list instance types for RDMA validation: %w", err)
	}
	slices.SortFunc(list.Items, func(a, b v1.InstanceType) int {
		return strings.Compare(a.Name, b.Name)
	})
	pinnedSlug := ""
	if raw := nodeSelector[naming.LabelGPUModel]; raw != "" {
		pinnedSlug = naming.GPUSlug(raw)
	}

	var best *v1.InstanceType
	var maxRequiredGPU int32
	for i := range list.Items {
		it := &list.Items[i]
		if it.Spec.RDMA == nil || it.Spec.GPU <= 0 || isMIGInstanceType(it) {
			continue
		}
		if pinnedSlug != "" && !instanceTypeMatchesGPUSlug(it, pinnedSlug) {
			continue
		}
		itRes := instancetype.GPUResourceName(it.Spec.GPUModel)
		vendorGPU := bounds.gpuForResource(itRes)
		if vendorGPU <= 0 {
			continue
		}
		if it.Spec.GPU > maxRequiredGPU {
			maxRequiredGPU = it.Spec.GPU
		}
		if vendorGPU >= it.Spec.GPU && (best == nil || it.Spec.GPU > best.Spec.GPU) {
			best = it
		}
	}
	if best == nil || bounds.gpuForResource(instancetype.GPUResourceName(best.Spec.GPUModel)) < maxRequiredGPU {
		return nil, denyErr(
			reasonRDMAPolicy,
			"%s=true without an InstanceType requires a full-node GPU request matching an RDMA-capable InstanceType (requested %d GPU(s))",
			naming.LabelNetworkRDMA, bounds.gpu,
		)
	}
	return best, nil
}

func instanceTypeMatchesGPUSlug(it *v1.InstanceType, pinnedSlug string) bool {
	if it == nil || pinnedSlug == "" {
		return true
	}
	if naming.GPUSlug(it.Spec.GPUModel) == pinnedSlug {
		return true
	}
	if strings.Contains(it.Spec.GPUModel, "/") && naming.GPUSlugFromResourceName(it.Spec.GPUModel) == pinnedSlug {
		return true
	}
	if raw := it.Spec.NodeSelector[naming.LabelGPUModel]; raw != "" && naming.GPUSlug(raw) == pinnedSlug {
		return true
	}
	return strings.HasPrefix(it.Name, "gpu-"+pinnedSlug+"-")
}
