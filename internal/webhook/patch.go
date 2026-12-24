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
	"bytes"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"

	"gomodules.xyz/jsonpatch/v2"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

const (
	patchOpAdd     = "add"
	patchOpRemove  = "remove"
	patchOpReplace = "replace"
)

func escapeJSONPointer(s string) string {
	if !strings.ContainsAny(s, "~/") {
		return s
	}
	s = strings.ReplaceAll(s, "~", "~0")
	return strings.ReplaceAll(s, "/", "~1")
}

// patchBufferPool recycles the scratch buffers used to encode JSON Pointer paths.
// Path building was the dominant source of short-lived allocations in the patch
// hot path (key escapes plus numeric index formatting); reusing the buffer keeps
// the mutation path close to one allocation per emitted operation.
var patchBufferPool = sync.Pool{
	New: func() any { return new(bytes.Buffer) },
}

const maxPooledPatchBufferBytes = 1024

func getPatchBuffer() *bytes.Buffer {
	buf, ok := patchBufferPool.Get().(*bytes.Buffer)
	if !ok {
		return new(bytes.Buffer)
	}
	buf.Reset()
	return buf
}

func putPatchBuffer(buf *bytes.Buffer) {
	if buf.Cap() > maxPooledPatchBufferBytes {
		return
	}
	buf.Reset()
	patchBufferPool.Put(buf)
}

func writeJSONPointerSegment(buf *bytes.Buffer, segment string) {
	for i := 0; i < len(segment); i++ {
		switch segment[i] {
		case '~':
			buf.WriteString("~0")
		case '/':
			buf.WriteString("~1")
		default:
			buf.WriteByte(segment[i])
		}
	}
}

// pointerPath joins basePath and a JSON Pointer segment. Segments that need
// escaping are built in a pooled buffer to avoid the intermediate allocations of
// two chained strings.ReplaceAll calls.
func pointerPath(basePath, segment string) string {
	if !strings.ContainsAny(segment, "~/") {
		return basePath + "/" + segment
	}
	buf := getPatchBuffer()
	buf.WriteString(basePath)
	buf.WriteByte('/')
	writeJSONPointerSegment(buf, segment)
	out := buf.String()
	putPatchBuffer(buf)
	return out
}

// indexPath joins basePath and a numeric array index using a pooled buffer so the
// strconv.Itoa intermediate is never allocated.
func indexPath(basePath string, index int) string {
	buf := getPatchBuffer()
	buf.WriteString(basePath)
	buf.WriteByte('/')
	buf.Write(strconv.AppendInt(buf.AvailableBuffer(), int64(index), 10))
	out := buf.String()
	putPatchBuffer(buf)
	return out
}

// indexSuffixPath is indexPath(basePath, index) + suffix, encoded in one pass.
func indexSuffixPath(basePath string, index int, suffix string) string {
	buf := getPatchBuffer()
	buf.WriteString(basePath)
	buf.WriteByte('/')
	buf.Write(strconv.AppendInt(buf.AvailableBuffer(), int64(index), 10))
	buf.WriteString(suffix)
	out := buf.String()
	putPatchBuffer(buf)
	return out
}

func patchedResponse(ops []jsonpatch.JsonPatchOperation) admission.Response {
	if len(ops) == 0 {
		return admission.Allowed("no mutation needed")
	}
	return admission.Patched("", ops...)
}

func stringMapToAny(m map[string]string) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func diffStringMap(ops *[]jsonpatch.JsonPatchOperation, basePath string, orig, cur map[string]string) {
	if len(orig) == 0 {
		if len(cur) == 0 {
			return
		}
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpAdd,
			Path:      basePath,
			Value:     stringMapToAny(cur),
		})
		return
	}
	if len(cur) == 0 {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpRemove,
			Path:      basePath,
		})
		return
	}

	var removed []string
	for k := range orig {
		if _, ok := cur[k]; !ok {
			removed = append(removed, k)
		}
	}
	if len(removed) > 1 {
		slices.Sort(removed)
	}
	for _, k := range removed {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpRemove,
			Path:      pointerPath(basePath, k),
		})
	}

	var upserted []string
	for k, v := range cur {
		if ov, ok := orig[k]; !ok || ov != v {
			upserted = append(upserted, k)
		}
	}
	if len(upserted) > 1 {
		slices.Sort(upserted)
	}
	for _, k := range upserted {
		op := patchOpAdd
		if _, existed := orig[k]; existed {
			op = patchOpReplace
		}
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: op,
			Path:      pointerPath(basePath, k),
			Value:     cur[k],
		})
	}
}

func diffResourceList(ops *[]jsonpatch.JsonPatchOperation, basePath string, orig, cur corev1.ResourceList) {
	if len(orig) == 0 {
		if len(cur) == 0 {
			return
		}
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpAdd,
			Path:      basePath,
			Value:     cur.DeepCopy(),
		})
		return
	}
	if len(cur) == 0 {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpRemove,
			Path:      basePath,
		})
		return
	}

	var removed []corev1.ResourceName
	for k := range orig {
		if _, ok := cur[k]; !ok {
			removed = append(removed, k)
		}
	}
	if len(removed) > 1 {
		slices.Sort(removed)
	}
	for _, k := range removed {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpRemove,
			Path:      pointerPath(basePath, string(k)),
		})
	}

	var upserted []corev1.ResourceName
	for k, q := range cur {
		if oq, ok := orig[k]; !ok || oq.Cmp(q) != 0 {
			upserted = append(upserted, k)
		}
	}
	if len(upserted) > 1 {
		slices.Sort(upserted)
	}
	for _, k := range upserted {
		op := patchOpAdd
		if _, existed := orig[k]; existed {
			op = patchOpReplace
		}
		q := cur[k]
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: op,
			Path:      pointerPath(basePath, string(k)),
			Value:     q.String(),
		})
	}
}

func diffResourceRequirements(
	ops *[]jsonpatch.JsonPatchOperation,
	basePath string,
	origReq, origLim, curReq, curLim corev1.ResourceList,
	hasClaims bool,
) {
	if len(origReq) == 0 && len(origLim) == 0 && !hasClaims {
		if len(curReq) == 0 && len(curLim) == 0 {
			return
		}
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpAdd,
			Path:      basePath,
			Value: corev1.ResourceRequirements{
				Requests: curReq.DeepCopy(),
				Limits:   curLim.DeepCopy(),
			},
		})
		return
	}
	diffResourceList(ops, basePath+"/requests", origReq, curReq)
	diffResourceList(ops, basePath+"/limits", origLim, curLim)
}

func diffTemplateMetadata(
	ops *[]jsonpatch.JsonPatchOperation,
	tmplPtr string,
	hasMeta bool,
	origLabels, curLabels, origAnns, curAnns map[string]string,
) {
	if !hasMeta {
		if len(curLabels) == 0 && len(curAnns) == 0 {
			return
		}
		metaVal := make(map[string]any, 2)
		if len(curLabels) > 0 {
			metaVal["labels"] = stringMapToAny(curLabels)
		}
		if len(curAnns) > 0 {
			metaVal["annotations"] = stringMapToAny(curAnns)
		}
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpAdd,
			Path:      tmplPtr + "/metadata",
			Value:     metaVal,
		})
		return
	}
	diffStringMap(ops, tmplPtr+"/metadata/labels", origLabels, curLabels)
	diffStringMap(ops, tmplPtr+"/metadata/annotations", origAnns, curAnns)
}

type containerPatchSnapshot struct {
	origReq   corev1.ResourceList
	origLim   corev1.ResourceList
	origEnv   []corev1.EnvVar
	hadSecCtx bool
	hadCaps   bool
	dropLen   int
	mountsLen int
}

type podSpecPatchSnapshot struct {
	nodeSelector         map[string]string
	hadPodResources      bool
	hadPodClaims         bool
	podResReq            corev1.ResourceList
	podResLim            corev1.ResourceList
	hadSecCtx            bool
	hadSeccomp           bool
	hadAutomountSA       bool
	origAutomountSA      bool
	hadRuntimeClass      bool
	origRuntimeClass     string
	origPriorityClass    string
	hadPriority          bool
	origPriority         int32
	hadPreemptionPolicy  bool
	origPreemptionPolicy corev1.PreemptionPolicy
	tolLen               int
	volLen               int
	volHadSizeLimit      []bool
	containers           []containerPatchSnapshot
	initContainers       []containerPatchSnapshot
	ephemeralMountsLen   []int
	ephemeralEnv         [][]corev1.EnvVar
}

type podPatchSnapshot struct {
	labels      map[string]string
	annotations map[string]string
	spec        podSpecPatchSnapshot
}

func snapshotPod(pod *corev1.Pod) podPatchSnapshot {
	return podPatchSnapshot{
		labels:      maps.Clone(pod.Labels),
		annotations: maps.Clone(pod.Annotations),
		spec:        snapshotPodSpec(&pod.Spec),
	}
}

func snapshotPodSpec(ps *corev1.PodSpec) podSpecPatchSnapshot {
	snap := podSpecPatchSnapshot{
		nodeSelector:      maps.Clone(ps.NodeSelector),
		hadSecCtx:         ps.SecurityContext != nil,
		hadSeccomp:        ps.SecurityContext != nil && ps.SecurityContext.SeccompProfile != nil,
		origPriorityClass: ps.PriorityClassName,
		tolLen:            len(ps.Tolerations),
		volLen:            len(ps.Volumes),
	}
	if ps.Resources != nil {
		snap.hadPodResources = true
		snap.hadPodClaims = len(ps.Resources.Claims) > 0
		snap.podResReq = maps.Clone(ps.Resources.Requests)
		snap.podResLim = maps.Clone(ps.Resources.Limits)
	}
	if ps.AutomountServiceAccountToken != nil {
		snap.hadAutomountSA = true
		snap.origAutomountSA = *ps.AutomountServiceAccountToken
	}
	if ps.RuntimeClassName != nil {
		snap.hadRuntimeClass = true
		snap.origRuntimeClass = *ps.RuntimeClassName
	}
	if ps.Priority != nil {
		snap.hadPriority = true
		snap.origPriority = *ps.Priority
	}
	if ps.PreemptionPolicy != nil {
		snap.hadPreemptionPolicy = true
		snap.origPreemptionPolicy = *ps.PreemptionPolicy
	}
	if len(ps.Volumes) > 0 {
		snap.volHadSizeLimit = make([]bool, len(ps.Volumes))
		for i := range ps.Volumes {
			v := &ps.Volumes[i]
			snap.volHadSizeLimit[i] = v.EmptyDir != nil && v.EmptyDir.SizeLimit != nil
		}
	}
	if len(ps.Containers) > 0 {
		snap.containers = snapshotContainers(ps.Containers)
	}
	if len(ps.InitContainers) > 0 {
		snap.initContainers = snapshotContainers(ps.InitContainers)
	}
	if len(ps.EphemeralContainers) > 0 {
		snap.ephemeralMountsLen = make([]int, len(ps.EphemeralContainers))
		snap.ephemeralEnv = make([][]corev1.EnvVar, len(ps.EphemeralContainers))
		for i := range ps.EphemeralContainers {
			snap.ephemeralMountsLen[i] = len(ps.EphemeralContainers[i].VolumeMounts)
			snap.ephemeralEnv[i] = slices.Clone(ps.EphemeralContainers[i].Env)
		}
	}
	return snap
}

func snapshotContainers(cs []corev1.Container) []containerPatchSnapshot {
	out := make([]containerPatchSnapshot, len(cs))
	for i := range cs {
		c := &cs[i]
		s := containerPatchSnapshot{
			origReq:   maps.Clone(c.Resources.Requests),
			origLim:   maps.Clone(c.Resources.Limits),
			origEnv:   slices.Clone(c.Env),
			hadSecCtx: c.SecurityContext != nil,
			mountsLen: len(c.VolumeMounts),
		}
		if c.SecurityContext != nil && c.SecurityContext.Capabilities != nil {
			s.hadCaps = true
			s.dropLen = len(c.SecurityContext.Capabilities.Drop)
		}
		out[i] = s
	}
	return out
}

func buildPodPatches(orig *podPatchSnapshot, pod *corev1.Pod) []jsonpatch.JsonPatchOperation {
	ops := make([]jsonpatch.JsonPatchOperation, 0, 12)
	diffStringMap(&ops, "/metadata/labels", orig.labels, pod.Labels)
	diffStringMap(&ops, "/metadata/annotations", orig.annotations, pod.Annotations)
	appendPodSpecPatches(&ops, "/spec", &orig.spec, &pod.Spec)
	return ops
}

func appendPodSpecPatches(ops *[]jsonpatch.JsonPatchOperation, basePath string, orig *podSpecPatchSnapshot, ps *corev1.PodSpec) {
	diffStringMap(ops, basePath+"/nodeSelector", orig.nodeSelector, ps.NodeSelector)
	appendPodSpecScalarPatches(ops, basePath, orig, ps)
	appendPodSpecTolerationsAndVolumesPatches(ops, basePath, orig, ps)
	appendContainerListPatches(ops, basePath+"/containers", orig.containers, ps.Containers)
	appendContainerListPatches(ops, basePath+"/initContainers", orig.initContainers, ps.InitContainers)
	for i := 0; i < len(orig.ephemeralMountsLen) && i < len(ps.EphemeralContainers); i++ {
		cBase := indexPath(basePath+"/ephemeralContainers", i)
		if i < len(orig.ephemeralEnv) {
			diffEnvVars(ops, cBase+"/env", orig.ephemeralEnv[i], ps.EphemeralContainers[i].Env)
		}
		origLen := orig.ephemeralMountsLen[i]
		mounts := ps.EphemeralContainers[i].VolumeMounts
		if len(mounts) > origLen {
			appendVolumeMountPatches(ops, cBase+"/volumeMounts", origLen, mounts)
		}
	}
}

func appendPodSpecScalarPatches(ops *[]jsonpatch.JsonPatchOperation, basePath string, orig *podSpecPatchSnapshot, ps *corev1.PodSpec) {
	if orig.hadPodResources && ps.Resources == nil {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpRemove,
			Path:      basePath + "/resources",
		})
	} else if ps.Resources != nil {
		diffResourceRequirements(ops, basePath+"/resources", orig.podResReq, orig.podResLim, ps.Resources.Requests, ps.Resources.Limits, orig.hadPodClaims || len(ps.Resources.Claims) > 0)
	}

	if orig.hadAutomountSA && ps.AutomountServiceAccountToken == nil {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpRemove,
			Path:      basePath + "/automountServiceAccountToken",
		})
	} else if ps.AutomountServiceAccountToken != nil && (!orig.hadAutomountSA || *ps.AutomountServiceAccountToken != orig.origAutomountSA) {
		op := patchOpAdd
		if orig.hadAutomountSA {
			op = patchOpReplace
		}
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: op,
			Path:      basePath + "/automountServiceAccountToken",
			Value:     *ps.AutomountServiceAccountToken,
		})
	}

	if orig.hadRuntimeClass && ps.RuntimeClassName == nil {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpRemove,
			Path:      basePath + "/runtimeClassName",
		})
	} else if ps.RuntimeClassName != nil && (!orig.hadRuntimeClass || *ps.RuntimeClassName != orig.origRuntimeClass) {
		op := patchOpAdd
		if orig.hadRuntimeClass {
			op = patchOpReplace
		}
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: op,
			Path:      basePath + "/runtimeClassName",
			Value:     *ps.RuntimeClassName,
		})
	}

	appendPodSpecPriorityPatches(ops, basePath, orig, ps)

	if !orig.hadSecCtx && ps.SecurityContext != nil {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpAdd,
			Path:      basePath + "/securityContext",
			Value:     ps.SecurityContext,
		})
	} else if orig.hadSecCtx && !orig.hadSeccomp && ps.SecurityContext != nil && ps.SecurityContext.SeccompProfile != nil {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpAdd,
			Path:      basePath + "/securityContext/seccompProfile",
			Value:     ps.SecurityContext.SeccompProfile,
		})
	}
}

func appendPodSpecPriorityPatches(ops *[]jsonpatch.JsonPatchOperation, basePath string, orig *podSpecPatchSnapshot, ps *corev1.PodSpec) {
	if ps.PriorityClassName != orig.origPriorityClass {
		op := patchOpAdd
		if orig.origPriorityClass != "" {
			op = patchOpReplace
		}
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: op,
			Path:      basePath + "/priorityClassName",
			Value:     ps.PriorityClassName,
		})
	}

	if orig.hadPriority && ps.Priority == nil {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpRemove,
			Path:      basePath + "/priority",
		})
	} else if ps.Priority != nil && (!orig.hadPriority || *ps.Priority != orig.origPriority) {
		op := patchOpAdd
		if orig.hadPriority {
			op = patchOpReplace
		}
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: op,
			Path:      basePath + "/priority",
			Value:     float64(*ps.Priority),
		})
	}

	if orig.hadPreemptionPolicy && ps.PreemptionPolicy == nil {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpRemove,
			Path:      basePath + "/preemptionPolicy",
		})
	} else if ps.PreemptionPolicy != nil && (!orig.hadPreemptionPolicy || *ps.PreemptionPolicy != orig.origPreemptionPolicy) {
		op := patchOpAdd
		if orig.hadPreemptionPolicy {
			op = patchOpReplace
		}
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: op,
			Path:      basePath + "/preemptionPolicy",
			Value:     string(*ps.PreemptionPolicy),
		})
	}
}

func appendPodSpecTolerationsAndVolumesPatches(ops *[]jsonpatch.JsonPatchOperation, basePath string, orig *podSpecPatchSnapshot, ps *corev1.PodSpec) {
	if len(ps.Tolerations) > orig.tolLen {
		if orig.tolLen == 0 {
			*ops = append(*ops, jsonpatch.JsonPatchOperation{
				Operation: patchOpAdd,
				Path:      basePath + "/tolerations",
				Value:     ps.Tolerations,
			})
		} else {
			for i := orig.tolLen; i < len(ps.Tolerations); i++ {
				*ops = append(*ops, jsonpatch.JsonPatchOperation{
					Operation: patchOpAdd,
					Path:      basePath + "/tolerations/-",
					Value:     ps.Tolerations[i],
				})
			}
		}
	}

	for i := 0; i < orig.volLen && i < len(ps.Volumes); i++ {
		if !orig.volHadSizeLimit[i] && ps.Volumes[i].EmptyDir != nil && ps.Volumes[i].EmptyDir.SizeLimit != nil {
			*ops = append(*ops, jsonpatch.JsonPatchOperation{
				Operation: patchOpAdd,
				Path:      indexSuffixPath(basePath+"/volumes", i, "/emptyDir/sizeLimit"),
				Value:     ps.Volumes[i].EmptyDir.SizeLimit.String(),
			})
		}
	}
	if len(ps.Volumes) > orig.volLen {
		if orig.volLen == 0 {
			*ops = append(*ops, jsonpatch.JsonPatchOperation{
				Operation: patchOpAdd,
				Path:      basePath + "/volumes",
				Value:     ps.Volumes,
			})
		} else {
			for i := orig.volLen; i < len(ps.Volumes); i++ {
				*ops = append(*ops, jsonpatch.JsonPatchOperation{
					Operation: patchOpAdd,
					Path:      basePath + "/volumes/-",
					Value:     ps.Volumes[i],
				})
			}
		}
	}
}

func appendContainerListPatches(
	ops *[]jsonpatch.JsonPatchOperation,
	listPath string,
	orig []containerPatchSnapshot,
	cs []corev1.Container,
) {
	for i := 0; i < len(orig) && i < len(cs); i++ {
		o := &orig[i]
		c := &cs[i]
		cBase := indexPath(listPath, i)
		diffResourceRequirements(ops, cBase+"/resources", o.origReq, o.origLim, c.Resources.Requests, c.Resources.Limits, len(c.Resources.Claims) > 0)
		diffEnvVars(ops, cBase+"/env", o.origEnv, c.Env)
		if !o.hadSecCtx && c.SecurityContext != nil {
			*ops = append(*ops, jsonpatch.JsonPatchOperation{
				Operation: patchOpAdd,
				Path:      cBase + "/securityContext",
				Value:     c.SecurityContext,
			})
		} else if o.hadSecCtx && !o.hadCaps && c.SecurityContext != nil && c.SecurityContext.Capabilities != nil {
			*ops = append(*ops, jsonpatch.JsonPatchOperation{
				Operation: patchOpAdd,
				Path:      cBase + "/securityContext/capabilities",
				Value:     c.SecurityContext.Capabilities,
			})
		} else if o.hadCaps && c.SecurityContext != nil && c.SecurityContext.Capabilities != nil &&
			len(c.SecurityContext.Capabilities.Drop) > o.dropLen {
			if o.dropLen == 0 {
				*ops = append(*ops, jsonpatch.JsonPatchOperation{
					Operation: patchOpAdd,
					Path:      cBase + "/securityContext/capabilities/drop",
					Value:     c.SecurityContext.Capabilities.Drop,
				})
			} else {
				for j := o.dropLen; j < len(c.SecurityContext.Capabilities.Drop); j++ {
					*ops = append(*ops, jsonpatch.JsonPatchOperation{
						Operation: patchOpAdd,
						Path:      cBase + "/securityContext/capabilities/drop/-",
						Value:     c.SecurityContext.Capabilities.Drop[j],
					})
				}
			}
		}
		if len(c.VolumeMounts) > o.mountsLen {
			appendVolumeMountPatches(ops, cBase+"/volumeMounts", o.mountsLen, c.VolumeMounts)
		}
	}
}

func appendVolumeMountPatches(
	ops *[]jsonpatch.JsonPatchOperation,
	path string,
	origLen int,
	mounts []corev1.VolumeMount,
) {
	if origLen == 0 {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpAdd,
			Path:      path,
			Value:     mounts,
		})
		return
	}
	for j := origLen; j < len(mounts); j++ {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpAdd,
			Path:      path + "/-",
			Value:     mounts[j],
		})
	}
}

func diffEnvVars(ops *[]jsonpatch.JsonPatchOperation, path string, orig, cur []corev1.EnvVar) {
	if len(orig) == 0 {
		if len(cur) == 0 {
			return
		}
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpAdd,
			Path:      path,
			Value:     cur,
		})
		return
	}
	if len(cur) == 0 {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpRemove,
			Path:      path,
		})
		return
	}
	if envSlicesEqual(orig, cur) {
		return
	}
	*ops = append(*ops, jsonpatch.JsonPatchOperation{
		Operation: patchOpReplace,
		Path:      path,
		Value:     cur,
	})
}

func envSlicesEqual(a, b []corev1.EnvVar) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !envVarsEqual(a[i], b[i]) {
			return false
		}
	}
	return true
}

func envVarsEqual(a, b corev1.EnvVar) bool {
	if a.Name != b.Name || a.Value != b.Value {
		return false
	}
	if a.ValueFrom == nil && b.ValueFrom == nil {
		return true
	}
	if a.ValueFrom == nil || b.ValueFrom == nil {
		return false
	}
	return equality.Semantic.DeepEqual(a.ValueFrom, b.ValueFrom)
}
