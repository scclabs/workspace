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
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"gomodules.xyz/jsonpatch/v2"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

type rawTemplateMeta struct {
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

type litePodSpec struct {
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
}

type genericPodTemplate[S any] struct {
	Metadata *rawTemplateMeta `json:"metadata,omitempty"`
	Spec     *S               `json:"spec,omitempty"`
}

// extractedTemplate captures a PodTemplate located inside a workload spec
// along with its dot-path (for preserved-metadata scoping), RFC 6901 JSON
// pointer (for targeted JSON patch generation), metadata presence flag, and
// either a pre-decoded PodSpec (single-pass known-kind extraction), lightweight
// tolerations (oldObject UPDATE extraction), or raw JSON (unknown-kind fallback).
type extractedTemplate struct {
	path        string
	jsonPtr     string
	hasMetadata bool
	labels      map[string]string
	annotations map[string]string
	specRaw     json.RawMessage
	podSpec     *corev1.PodSpec
	tolerations []corev1.Toleration
}

func buildExtractedTemplate[S any](dotPath, jsonPtr string, t genericPodTemplate[S]) (extractedTemplate, bool) {
	if t.Spec == nil {
		return extractedTemplate{}, false
	}
	entry := extractedTemplate{
		path:        dotPath,
		jsonPtr:     jsonPtr,
		hasMetadata: t.Metadata != nil,
	}
	if t.Metadata != nil {
		entry.labels = t.Metadata.Labels
		entry.annotations = t.Metadata.Annotations
	}
	switch s := any(t.Spec).(type) {
	case *corev1.PodSpec:
		entry.podSpec = s
	case *litePodSpec:
		entry.tolerations = s.Tolerations
	}
	return entry, true
}

func isNonNullJSON(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}

// workloadAdapter encapsulates kind-specific PodTemplate path extraction,
// multi-node RDMA replica counting, incoming validation, and custom mutation
// for each known Kubernetes or third-party workload CRD.
type workloadAdapter struct {
	// enabled optionally gates this adapter behind platform config (e.g. Integrations.DevBox).
	enabled func(cfg *platform.Config) bool
	// templateOnly marks template CRDs (SandboxTemplate, TrainingRuntime) that
	// do not receive top-level Kueue queue injection or multi-node RDMA replica checks.
	templateOnly bool
	// serving marks long-running serving workloads (Deployment, ReplicaSet, StatefulSet, DaemonSet).
	serving bool
	// extractTemplates performs O(1) direct PodTemplate lookup on specRaw without recursive walks.
	extractTemplates func(specRaw json.RawMessage) ([]extractedTemplate, error)
	// extractTemplatesLite extracts ONLY metadata and tolerations for oldObject on UPDATE,
	// skipping container/volume/env decoding completely.
	extractTemplatesLite func(specRaw json.RawMessage) ([]extractedTemplate, error)
	// countRDMAPods computes RDMA-enabled replica count on a decoded unstructured workload.
	countRDMAPods func(root map[string]any, topLabels, topAnns map[string]string) int64
	// validateIncoming performs kind-specific admission validation before mutation.
	validateIncoming func(req admission.Request, env, oldEnv *workloadEnvelope, caller string) error
	// applyCustom handles non-PodTemplate InstanceType mutation/validation (e.g. TrainJob, DevBox).
	applyCustom func(ctx context.Context, m *WorkloadMutator, wctx *workloadMutationContext) (bool, bool, error)
}

var workloadAdapters = map[string]*workloadAdapter{
	kindDeployment: {
		serving:              true,
		extractTemplates:     extractSingleTemplate[corev1.PodSpec],
		extractTemplatesLite: extractSingleTemplate[litePodSpec],
		countRDMAPods:        replicasRDMAPods,
	},
	kindReplicaSet: {
		serving:              true,
		extractTemplates:     extractSingleTemplate[corev1.PodSpec],
		extractTemplatesLite: extractSingleTemplate[litePodSpec],
		countRDMAPods:        replicasRDMAPods,
	},
	kindStatefulSet: {
		serving:              true,
		extractTemplates:     extractSingleTemplate[corev1.PodSpec],
		extractTemplatesLite: extractSingleTemplate[litePodSpec],
		countRDMAPods:        replicasRDMAPods,
	},
	kindDaemonSet: {
		serving:              true,
		extractTemplates:     extractSingleTemplate[corev1.PodSpec],
		extractTemplatesLite: extractSingleTemplate[litePodSpec],
	},
	kindJob: {
		extractTemplates:     extractSingleTemplate[corev1.PodSpec],
		extractTemplatesLite: extractSingleTemplate[litePodSpec],
		countRDMAPods:        jobRDMAPods,
	},
	kindCronJob: {
		extractTemplates:     extractCronJobTemplate[corev1.PodSpec],
		extractTemplatesLite: extractCronJobTemplate[litePodSpec],
		countRDMAPods:        cronJobRDMAPods,
	},
	kindPyTorchJob: {
		extractTemplates:     replicaSpecsTemplateExtractor[corev1.PodSpec]("pytorchReplicaSpecs"),
		extractTemplatesLite: replicaSpecsTemplateExtractor[litePodSpec]("pytorchReplicaSpecs"),
		countRDMAPods:        replicaSpecsRDMACounter("pytorchReplicaSpecs"),
	},
	kindTFJob: {
		extractTemplates:     replicaSpecsTemplateExtractor[corev1.PodSpec]("tfReplicaSpecs"),
		extractTemplatesLite: replicaSpecsTemplateExtractor[litePodSpec]("tfReplicaSpecs"),
		countRDMAPods:        replicaSpecsRDMACounter("tfReplicaSpecs"),
	},
	kindXGBoostJob: {
		extractTemplates:     replicaSpecsTemplateExtractor[corev1.PodSpec]("xgboostReplicaSpecs"),
		extractTemplatesLite: replicaSpecsTemplateExtractor[litePodSpec]("xgboostReplicaSpecs"),
		countRDMAPods:        replicaSpecsRDMACounter("xgboostReplicaSpecs"),
	},
	kindMPIJob: {
		extractTemplates:     replicaSpecsTemplateExtractor[corev1.PodSpec]("mpiReplicaSpecs"),
		extractTemplatesLite: replicaSpecsTemplateExtractor[litePodSpec]("mpiReplicaSpecs"),
		countRDMAPods:        mpiJobRDMAPods,
	},
	kindPaddleJob: {
		extractTemplates:     replicaSpecsTemplateExtractor[corev1.PodSpec]("paddleReplicaSpecs"),
		extractTemplatesLite: replicaSpecsTemplateExtractor[litePodSpec]("paddleReplicaSpecs"),
		countRDMAPods:        replicaSpecsRDMACounter("paddleReplicaSpecs"),
	},
	kindMXJob: {
		extractTemplates:     replicaSpecsTemplateExtractor[corev1.PodSpec]("mxReplicaSpecs"),
		extractTemplatesLite: replicaSpecsTemplateExtractor[litePodSpec]("mxReplicaSpecs"),
		countRDMAPods:        replicaSpecsRDMACounter("mxReplicaSpecs"),
	},
	kindJAXJob: {
		extractTemplates:     replicaSpecsTemplateExtractor[corev1.PodSpec]("jaxReplicaSpecs"),
		extractTemplatesLite: replicaSpecsTemplateExtractor[litePodSpec]("jaxReplicaSpecs"),
		countRDMAPods:        replicaSpecsRDMACounter("jaxReplicaSpecs"),
	},
	kindTrainJob: {
		extractTemplates:     extractNoTemplates,
		extractTemplatesLite: extractNoTemplates,
		countRDMAPods:        trainJobRDMAPods,
		applyCustom:          applyTrainJobAdapter,
	},
	kindRayCluster: {
		extractTemplates:     extractRayClusterTemplates[corev1.PodSpec],
		extractTemplatesLite: extractRayClusterTemplates[litePodSpec],
		countRDMAPods: func(root map[string]any, topLabels, topAnns map[string]string) int64 {
			return rayClusterRDMAPods(root, topLabels, topAnns, "spec")
		},
	},
	kindRayJob: {
		extractTemplates:     extractRayJobTemplates[corev1.PodSpec],
		extractTemplatesLite: extractRayJobTemplates[litePodSpec],
		countRDMAPods: func(root map[string]any, topLabels, topAnns map[string]string) int64 {
			return rayClusterRDMAPods(root, topLabels, topAnns, "spec", "rayClusterSpec")
		},
	},
	kindJobSet: {
		extractTemplates:     extractJobSetTemplates[corev1.PodSpec],
		extractTemplatesLite: extractJobSetTemplates[litePodSpec],
		countRDMAPods:        jobSetRDMAPods,
	},
	kindLeaderWorkerSet: {
		extractTemplates:     extractLWSTemplates[corev1.PodSpec],
		extractTemplatesLite: extractLWSTemplates[litePodSpec],
		countRDMAPods:        lwsRDMAPodsPerGroup,
	},
	kindSandboxTemplate: {
		templateOnly:         true,
		extractTemplates:     extractSandboxTemplates[corev1.PodSpec],
		extractTemplatesLite: extractSandboxTemplates[litePodSpec],
	},
	kindTrainingRuntime: {
		templateOnly:         true,
		extractTemplates:     extractNoTemplates,
		extractTemplatesLite: extractNoTemplates,
	},
	kindDevBox: {
		enabled: func(cfg *platform.Config) bool {
			return cfg != nil && cfg.Integrations.DevBox
		},
		extractTemplates:     extractNoTemplates,
		extractTemplatesLite: extractNoTemplates,
		validateIncoming:     rejectDevBoxDisallowedKueueMetadataEnv,
		applyCustom:          applyDevBoxAdapter,
	},
}

func lookupWorkloadAdapter(kind string, cfg *platform.Config) *workloadAdapter {
	a, ok := workloadAdapters[kind]
	if !ok {
		return nil
	}
	if a.enabled != nil && !a.enabled(cfg) {
		return nil
	}
	return a
}

func isTemplateOnlyKind(kind string) bool {
	if a := workloadAdapters[kind]; a != nil {
		return a.templateOnly
	}
	return false
}

func isServingWorkloadKind(kind string) bool {
	if a := workloadAdapters[kind]; a != nil {
		return a.serving
	}
	return false
}

func extractNoTemplates(_ json.RawMessage) ([]extractedTemplate, error) {
	return nil, nil
}

func extractSingleTemplate[S any](specRaw json.RawMessage) ([]extractedTemplate, error) {
	if !isNonNullJSON(specRaw) {
		return nil, nil
	}
	var spec struct {
		Template genericPodTemplate[S] `json:"template"`
	}
	if err := json.Unmarshal(specRaw, &spec); err != nil {
		return nil, fmt.Errorf("decode spec.template: %w", err)
	}
	entry, ok := buildExtractedTemplate("spec.template", "/spec/template", spec.Template)
	if !ok {
		return nil, nil
	}
	return []extractedTemplate{entry}, nil
}

func extractCronJobTemplate[S any](specRaw json.RawMessage) ([]extractedTemplate, error) {
	if !isNonNullJSON(specRaw) {
		return nil, nil
	}
	var spec struct {
		JobTemplate struct {
			Spec struct {
				Template genericPodTemplate[S] `json:"template"`
			} `json:"spec"`
		} `json:"jobTemplate"`
	}
	if err := json.Unmarshal(specRaw, &spec); err != nil {
		return nil, fmt.Errorf("decode CronJob spec.jobTemplate: %w", err)
	}
	entry, ok := buildExtractedTemplate("spec.jobTemplate.spec.template", "/spec/jobTemplate/spec/template", spec.JobTemplate.Spec.Template)
	if !ok {
		return nil, nil
	}
	return []extractedTemplate{entry}, nil
}

func replicaSpecsTemplateExtractor[S any](fieldName string) func(json.RawMessage) ([]extractedTemplate, error) {
	return func(specRaw json.RawMessage) ([]extractedTemplate, error) {
		if !isNonNullJSON(specRaw) {
			return nil, nil
		}
		var top map[string]json.RawMessage
		if err := json.Unmarshal(specRaw, &top); err != nil {
			return nil, fmt.Errorf("decode spec.%s: %w", fieldName, err)
		}
		rawSpecs, ok := top[fieldName]
		if !ok || !isNonNullJSON(rawSpecs) {
			return nil, nil
		}
		var roleMap map[string]struct {
			Template genericPodTemplate[S] `json:"template"`
		}
		if err := json.Unmarshal(rawSpecs, &roleMap); err != nil {
			return nil, fmt.Errorf("decode spec.%s map: %w", fieldName, err)
		}
		if len(roleMap) == 0 {
			return nil, nil
		}
		roles := make([]string, 0, len(roleMap))
		for r := range roleMap {
			roles = append(roles, r)
		}
		if len(roles) > 1 {
			slices.Sort(roles)
		}
		out := make([]extractedTemplate, 0, len(roles))
		for _, role := range roles {
			dotPath := "spec." + fieldName + "." + role + ".template"
			jsonPtr := "/spec/" + fieldName + "/" + escapeJSONPointer(role) + "/template"
			if entry, found := buildExtractedTemplate(dotPath, jsonPtr, roleMap[role].Template); found {
				out = append(out, entry)
			}
		}
		return out, nil
	}
}

type rawRayClusterSpec[S any] struct {
	HeadGroupSpec struct {
		Template genericPodTemplate[S] `json:"template"`
	} `json:"headGroupSpec"`
	WorkerGroupSpecs []struct {
		Template genericPodTemplate[S] `json:"template"`
	} `json:"workerGroupSpecs"`
}

func extractRaySpecTemplates[S any](dotPrefix, ptrPrefix string, rs rawRayClusterSpec[S]) []extractedTemplate {
	out := make([]extractedTemplate, 0, 1+len(rs.WorkerGroupSpecs))
	if entry, ok := buildExtractedTemplate(dotPrefix+".headGroupSpec.template", ptrPrefix+"/headGroupSpec/template", rs.HeadGroupSpec.Template); ok {
		out = append(out, entry)
	}
	for i := range rs.WorkerGroupSpecs {
		idx := strconv.Itoa(i)
		if entry, ok := buildExtractedTemplate(
			dotPrefix+".workerGroupSpecs["+idx+"].template",
			ptrPrefix+"/workerGroupSpecs/"+idx+"/template",
			rs.WorkerGroupSpecs[i].Template,
		); ok {
			out = append(out, entry)
		}
	}
	return out
}

func extractRayClusterTemplates[S any](specRaw json.RawMessage) ([]extractedTemplate, error) {
	if !isNonNullJSON(specRaw) {
		return nil, nil
	}
	var rs rawRayClusterSpec[S]
	if err := json.Unmarshal(specRaw, &rs); err != nil {
		return nil, fmt.Errorf("decode RayCluster spec: %w", err)
	}
	return extractRaySpecTemplates("spec", "/spec", rs), nil
}

func extractRayJobTemplates[S any](specRaw json.RawMessage) ([]extractedTemplate, error) {
	if !isNonNullJSON(specRaw) {
		return nil, nil
	}
	var spec struct {
		RayClusterSpec       rawRayClusterSpec[S]  `json:"rayClusterSpec"`
		SubmitterPodTemplate genericPodTemplate[S] `json:"submitterPodTemplate"`
	}
	if err := json.Unmarshal(specRaw, &spec); err != nil {
		return nil, fmt.Errorf("decode RayJob spec: %w", err)
	}
	out := extractRaySpecTemplates("spec.rayClusterSpec", "/spec/rayClusterSpec", spec.RayClusterSpec)
	if entry, ok := buildExtractedTemplate("spec.submitterPodTemplate", "/spec/submitterPodTemplate", spec.SubmitterPodTemplate); ok {
		out = append(out, entry)
	}
	return out, nil
}

func extractJobSetTemplates[S any](specRaw json.RawMessage) ([]extractedTemplate, error) {
	if !isNonNullJSON(specRaw) {
		return nil, nil
	}
	var spec struct {
		ReplicatedJobs []struct {
			Template struct {
				Spec struct {
					Template genericPodTemplate[S] `json:"template"`
				} `json:"spec"`
			} `json:"template"`
		} `json:"replicatedJobs"`
	}
	if err := json.Unmarshal(specRaw, &spec); err != nil {
		return nil, fmt.Errorf("decode JobSet spec: %w", err)
	}
	if len(spec.ReplicatedJobs) == 0 {
		return nil, nil
	}
	out := make([]extractedTemplate, 0, len(spec.ReplicatedJobs))
	for i := range spec.ReplicatedJobs {
		idx := strconv.Itoa(i)
		if entry, ok := buildExtractedTemplate(
			"spec.replicatedJobs["+idx+"].template.spec.template",
			"/spec/replicatedJobs/"+idx+"/template/spec/template",
			spec.ReplicatedJobs[i].Template.Spec.Template,
		); ok {
			out = append(out, entry)
		}
	}
	return out, nil
}

func extractLWSTemplates[S any](specRaw json.RawMessage) ([]extractedTemplate, error) {
	if !isNonNullJSON(specRaw) {
		return nil, nil
	}
	var spec struct {
		LeaderWorkerTemplate struct {
			LeaderTemplate genericPodTemplate[S] `json:"leaderTemplate"`
			WorkerTemplate genericPodTemplate[S] `json:"workerTemplate"`
		} `json:"leaderWorkerTemplate"`
	}
	if err := json.Unmarshal(specRaw, &spec); err != nil {
		return nil, fmt.Errorf("decode LeaderWorkerSet spec: %w", err)
	}
	out := make([]extractedTemplate, 0, 2)
	if entry, ok := buildExtractedTemplate("spec.leaderWorkerTemplate.leaderTemplate", "/spec/leaderWorkerTemplate/leaderTemplate", spec.LeaderWorkerTemplate.LeaderTemplate); ok {
		out = append(out, entry)
	}
	if entry, ok := buildExtractedTemplate("spec.leaderWorkerTemplate.workerTemplate", "/spec/leaderWorkerTemplate/workerTemplate", spec.LeaderWorkerTemplate.WorkerTemplate); ok {
		out = append(out, entry)
	}
	return out, nil
}

func extractSandboxTemplates[S any](specRaw json.RawMessage) ([]extractedTemplate, error) {
	if !isNonNullJSON(specRaw) {
		return nil, nil
	}
	var spec struct {
		PodTemplate genericPodTemplate[S] `json:"podTemplate"`
		Template    genericPodTemplate[S] `json:"template"`
	}
	if err := json.Unmarshal(specRaw, &spec); err != nil {
		return nil, fmt.Errorf("decode SandboxTemplate spec: %w", err)
	}
	out := make([]extractedTemplate, 0, 2)
	if entry, ok := buildExtractedTemplate("spec.podTemplate", "/spec/podTemplate", spec.PodTemplate); ok {
		out = append(out, entry)
	}
	if entry, ok := buildExtractedTemplate("spec.template", "/spec/template", spec.Template); ok {
		out = append(out, entry)
	}
	return out, nil
}

// extractWorkloadTemplates uses O(1) direct known-kind lookup when kind is registered
// in workloadAdapters and falls back to generic recursive PodTemplate discovery ONLY
// for unknown third-party kinds. When lite is true (used for oldObject on UPDATE),
// known kinds decode only template metadata and tolerations without parsing containers.
func extractWorkloadTemplates(kind string, specRaw json.RawMessage, cfg *platform.Config, lite bool) ([]extractedTemplate, error) {
	if a := lookupWorkloadAdapter(kind, cfg); a != nil {
		if lite && a.extractTemplatesLite != nil {
			return a.extractTemplatesLite(specRaw)
		}
		return a.extractTemplates(specRaw)
	}
	// Disabled DevBox adapter still has no embedded pod templates (avoid wasted walk).
	if kind == kindDevBox {
		return nil, nil
	}
	if !isNonNullJSON(specRaw) {
		return nil, nil
	}
	var specMap map[string]any
	if err := json.Unmarshal(specRaw, &specMap); err != nil {
		return nil, fmt.Errorf("decode unknown workload spec: %w", err)
	}
	return extractTemplatesGenericFallback(specMap)
}

func extractTemplatesGenericFallback(specMap map[string]any) ([]extractedTemplate, error) {
	var rawEntries []podTemplateEntry
	walkForPodTemplates(specMap, "spec", "/spec", &rawEntries)
	if len(rawEntries) == 0 {
		return nil, nil
	}
	out := make([]extractedTemplate, 0, len(rawEntries))
	for _, re := range rawEntries {
		specBytes, err := json.Marshal(re.tmpl["spec"])
		if err != nil {
			return nil, fmt.Errorf("marshal pod template spec at %s: %w", re.path, err)
		}
		_, hasMeta := re.tmpl["metadata"].(map[string]any)
		out = append(out, extractedTemplate{
			path:        re.path,
			jsonPtr:     re.jsonPtr,
			hasMetadata: hasMeta,
			labels:      stringMapAt(re.tmpl, "metadata", "labels"),
			annotations: stringMapAt(re.tmpl, "metadata", "annotations"),
			specRaw:     specBytes,
		})
	}
	return out, nil
}

// ---- DevBox adapter (gated behind cfg.Integrations.DevBox) ----

func rejectDevBoxDisallowedKueueMetadataEnv(req admission.Request, env, oldEnv *workloadEnvelope, caller string) error {
	if strings.HasPrefix(caller, "system:serviceaccount:kueue-system:") {
		return nil
	}
	newVals := collectDevBoxDisallowedKueueMetaFromMaps(env.Metadata.Labels, env.Metadata.Annotations)
	if req.Operation != admissionv1.Update || oldEnv == nil {
		if len(newVals) == 0 {
			return nil
		}
		keys := make([]string, 0, len(newVals))
		for k := range newVals {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		return fmt.Errorf("DevBox %s is reserved for Kueue controllers; only %s are permitted",
			describeScopedKey(keys[0]), strings.Join(allowedDevBoxKueueKeys, ", "))
	}
	oldVals := collectDevBoxDisallowedKueueMetaFromMaps(oldEnv.Metadata.Labels, oldEnv.Metadata.Annotations)
	if maps.Equal(oldVals, newVals) {
		return nil
	}
	var changed []string
	for k, v := range newVals {
		if ov, ok := oldVals[k]; !ok || ov != v {
			changed = append(changed, k)
		}
	}
	for k := range oldVals {
		if _, ok := newVals[k]; !ok {
			changed = append(changed, k)
		}
	}
	slices.Sort(changed)
	return fmt.Errorf("DevBox %s may only be modified by Kueue controllers", describeScopedKey(changed[0]))
}

func collectDevBoxDisallowedKueueMetaFromMaps(labels, annotations map[string]string) map[string]string {
	var out map[string]string
	record := func(scope string, m map[string]string) {
		for k, v := range m {
			if strings.HasPrefix(k, labelKueuePrefix) && !slices.Contains(allowedDevBoxKueueKeys, k) {
				if out == nil {
					out = make(map[string]string, 2)
				}
				out[scope+":"+k] = v
			}
		}
	}
	record("label", labels)
	record("annotation", annotations)
	return out
}

func devBoxResourcesUnchangedRaw(oldSpecRaw, newSpecRaw json.RawMessage) bool {
	if !isNonNullJSON(oldSpecRaw) {
		return false
	}
	var oldWrap, newWrap struct {
		Resources json.RawMessage `json:"resources"`
	}
	_ = json.Unmarshal(oldSpecRaw, &oldWrap)
	_ = json.Unmarshal(newSpecRaw, &newWrap)
	if bytes.Equal(bytes.TrimSpace(oldWrap.Resources), bytes.TrimSpace(newWrap.Resources)) {
		return true
	}
	var oldRes, newRes any
	_ = json.Unmarshal(oldWrap.Resources, &oldRes)
	_ = json.Unmarshal(newWrap.Resources, &newRes)
	return equality.Semantic.DeepEqual(oldRes, newRes)
}

func applyDevBoxAdapter(ctx context.Context, m *WorkloadMutator, wctx *workloadMutationContext) (bool, bool, error) {
	if wctx.protectedExistingMarker {
		return false, wctx.topRDMA, nil
	}
	topLabels := wctx.env.Metadata.Labels
	topAnns := wctx.env.Metadata.Annotations
	itName := instanceTypeFromMeta(topLabels, topAnns)
	if itName == "" {
		itName = wctx.defaultIT
	}
	if itName != "" {
		it := &v1.InstanceType{}
		if getErr := m.catalogReader().Get(ctx, types.NamespacedName{Name: itName}, it); getErr == nil {
			if migErr := validateInstanceTypeMIGPolicy(it, wctx.cfg); migErr != nil {
				return false, false, migErr
			}
		} else if !apierrors.IsNotFound(getErr) {
			return false, false, fmt.Errorf("read instance type %q: %w", itName, getErr)
		}
	}
	if !wctx.trusted {
		if dErr := validateDevBoxWorkload(ctx, m.secretReader(), m.Client, wctx.namespace, wctx.env.Spec, topLabels, topAnns, wctx.defaultIT, wctx.optionalIT, wctx.valOpts, wctx.cfg); dErr != nil {
			return false, false, dErr
		}
	}
	if wctx.defaultIT != "" && instanceTypeFromMeta(topLabels, topAnns) == "" {
		if wctx.env.Metadata.Labels == nil {
			wctx.env.Metadata.Labels = map[string]string{}
		}
		wctx.env.Metadata.Labels[naming.LabelInstanceType] = wctx.defaultIT
		return true, wctx.topRDMA, nil
	}
	return false, wctx.topRDMA, nil
}

// validateDevBoxWorkload enforces tenant toleration, resource, env, envFrom,
// volume, securityContext, runtimeClassName, and nodeName guardrails at the
// DevBox CR boundary so the trusted devbox-system controller cannot be used
// as a confused deputy to bypass Pod-level security checks.
type devBoxAccessPayload struct {
	Ports []devBoxPortPayload `json:"ports,omitempty"`
}

type devBoxPortPayload struct {
	Name string                 `json:"name,omitempty"`
	Auth *devBoxPortAuthPayload `json:"auth,omitempty"`
}

type devBoxPortAuthPayload struct {
	SecretRef *corev1.LocalObjectReference `json:"secretRef,omitempty"`
}

type devBoxSpecPayload struct {
	HostNetwork        bool                         `json:"hostNetwork,omitempty"`
	HostPID            bool                         `json:"hostPID,omitempty"`
	HostIPC            bool                         `json:"hostIPC,omitempty"`
	HostUsers          *bool                        `json:"hostUsers,omitempty"`
	Privileged         *bool                        `json:"privileged,omitempty"`
	NodeName           string                       `json:"nodeName,omitempty"`
	RuntimeClassName   string                       `json:"runtimeClassName,omitempty"`
	SecurityContext    json.RawMessage              `json:"securityContext,omitempty"`
	PodSecurityContext *corev1.PodSecurityContext   `json:"podSecurityContext,omitempty"`
	Tolerations        []corev1.Toleration          `json:"tolerations,omitempty"`
	Resources          *corev1.ResourceRequirements `json:"resources,omitempty"`
	Env                []corev1.EnvVar              `json:"env,omitempty"`
	EnvFrom            []corev1.EnvFromSource       `json:"envFrom,omitempty"`
	Volumes            []corev1.Volume              `json:"volumes,omitempty"`
	Access             *devBoxAccessPayload         `json:"access,omitempty"`
}

func validateDevBoxSecurityFields(spec *devBoxSpecPayload, specRaw json.RawMessage, valOpts tenantPodValidateOpts) error {
	if spec.HostNetwork {
		return fmt.Errorf("DevBox spec.hostNetwork is forbidden in Workspace namespaces")
	}
	if spec.HostPID || spec.HostIPC || (spec.HostUsers != nil && !*spec.HostUsers) {
		return fmt.Errorf("DevBox hostPID, hostIPC, and hostUsers=false are forbidden in Workspace namespaces")
	}
	if spec.Privileged != nil && *spec.Privileged {
		return fmt.Errorf("DevBox spec.privileged is forbidden in Workspace namespaces")
	}
	if strings.TrimSpace(spec.NodeName) != "" {
		return fmt.Errorf("DevBox spec.nodeName cannot be set directly in Workspace namespaces")
	}
	if strings.TrimSpace(spec.RuntimeClassName) != "" {
		return fmt.Errorf("DevBox spec.runtimeClassName cannot be set directly in Workspace namespaces")
	}
	if err := validateTenantPodSecurityContext(spec.PodSecurityContext); err != nil {
		return err
	}
	if isNonNullJSON(spec.SecurityContext) {
		if err := validateRawSecurityContext("DevBox spec.securityContext", spec.SecurityContext); err != nil {
			return err
		}
	}
	if len(spec.Tolerations) > 0 {
		if err := validateTenantTolerations(spec.Tolerations, valOpts); err != nil {
			return err
		}
	}
	if len(spec.Volumes) > 0 {
		if err := validateTenantVolumes(spec.Volumes); err != nil {
			return err
		}
	}
	// Guard against hostPath nested in alternative DevBox volume fields (e.g. extraVolumes).
	if bytes.Contains(specRaw, []byte(`"hostPath"`)) {
		var rawMap map[string]any
		if err := json.Unmarshal(specRaw, &rawMap); err == nil && hasNonNilKeyRecursive(rawMap, "hostPath") {
			return fmt.Errorf("DevBox hostPath volumes are forbidden in Workspace namespaces")
		}
	}
	return nil
}

func validateDevBoxWorkload(
	ctx context.Context,
	catReader, apiReader client.Reader,
	namespace string,
	specRaw json.RawMessage,
	topLabels, topAnns map[string]string,
	defaultIT string,
	optionalIT bool,
	valOpts tenantPodValidateOpts,
	cfg *platform.Config,
) error {
	if !isNonNullJSON(specRaw) {
		return nil
	}
	var spec devBoxSpecPayload
	if err := json.Unmarshal(specRaw, &spec); err != nil {
		return fmt.Errorf("decode DevBox spec: %w", err)
	}
	if err := validateDevBoxSecurityFields(&spec, specRaw, valOpts); err != nil {
		return err
	}
	for i := range spec.Env {
		if isForbiddenNVIDIAEnvName(spec.Env[i].Name) {
			return fmt.Errorf("DevBox spec.env %q is forbidden in Workspace namespaces", spec.Env[i].Name)
		}
	}
	for i := range spec.EnvFrom {
		if isForbiddenNVIDIAEnvPrefix(spec.EnvFrom[i].Prefix) {
			return fmt.Errorf("DevBox spec.envFrom prefix %q is forbidden in Workspace namespaces", spec.EnvFrom[i].Prefix)
		}
	}
	if len(spec.Volumes) > 0 || len(spec.Env) > 0 || len(spec.EnvFrom) > 0 {
		ps := &corev1.PodSpec{
			Volumes:    spec.Volumes,
			Containers: []corev1.Container{{Name: "devbox", Env: spec.Env, EnvFrom: spec.EnvFrom}},
		}
		if err := validatePodSecretAndEnvRefs(ctx, catReader, apiReader, namespace, ps); err != nil {
			return err
		}
	}
	if err := validateDevBoxPortAuthSecrets(ctx, catReader, apiReader, namespace, spec.Access); err != nil {
		return err
	}

	if spec.Resources == nil || (len(spec.Resources.Requests) == 0 && len(spec.Resources.Limits) == 0) || valOpts.devBoxResourcesUnchanged {
		return nil
	}
	ps := &corev1.PodSpec{Containers: []corev1.Container{{Name: "devbox", Resources: *spec.Resources}}}
	var configuredRDMA corev1.ResourceList
	if cfg != nil {
		configuredRDMA = cfg.InstanceTypes.RDMA.Resources
	}
	if err := rejectOptionalUnauthorizedDevices(ps, configuredRDMA); err != nil {
		return err
	}
	itName := instanceTypeFromMeta(topLabels, topAnns)
	if itName == "" {
		itName = defaultIT
	}
	if optionalIT && itName == "" {
		bounds, err := podUpperBoundResourcesWithExtra(ps, gpuExtraResources(cfg))
		if err != nil {
			return err
		}
		if cfg != nil {
			if err := validateOptionalResourceGuardrails(bounds.gpu, bounds.milliCPU, bounds.memBytes, cfg.InstanceTypes.OptionalGuardrails); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateDevBoxPortAuthSecrets(
	ctx context.Context,
	catReader, apiReader client.Reader,
	namespace string,
	access *devBoxAccessPayload,
) error {
	if access == nil || len(access.Ports) == 0 || namespace == "" {
		return nil
	}
	secVal := newSecretEnvValidator(catReader, apiReader, namespace)
	for i := range access.Ports {
		port := &access.Ports[i]
		if port.Auth == nil || port.Auth.SecretRef == nil {
			continue
		}
		portLabel := port.Name
		if portLabel == "" {
			portLabel = strconv.Itoa(i)
		}
		if _, err := secVal.getSecret(ctx, "DevBox port auth", portLabel, port.Auth.SecretRef.Name); err != nil {
			return err
		}
	}
	return nil
}

func validateRawSecurityContext(scope string, raw json.RawMessage) error {
	var csc corev1.SecurityContext
	if err := json.Unmarshal(raw, &csc); err != nil {
		return fmt.Errorf("invalid %s: %w", scope, err)
	}
	if err := validateTenantContainer(&corev1.Container{Name: scope, SecurityContext: &csc}); err != nil {
		return err
	}
	var psc corev1.PodSecurityContext
	if err := json.Unmarshal(raw, &psc); err != nil {
		return fmt.Errorf("invalid %s: %w", scope, err)
	}
	return validateTenantPodSecurityContext(&psc)
}

func hasNonNilKeyRecursive(v any, target string) bool {
	switch t := v.(type) {
	case map[string]any:
		if val, ok := t[target]; ok && val != nil {
			return true
		}
		for _, child := range t {
			if hasNonNilKeyRecursive(child, target) {
				return true
			}
		}
	case []any:
		for _, child := range t {
			if hasNonNilKeyRecursive(child, target) {
				return true
			}
		}
	}
	return false
}

// ---- TrainJob adapter (Kubeflow Trainer v2) ----

func applyTrainJobAdapter(ctx context.Context, m *WorkloadMutator, wctx *workloadMutationContext) (bool, bool, error) {
	if wctx.protectedExistingMarker {
		return false, wctx.topRDMA, nil
	}
	if !wctx.trusted {
		if err := validateTrainJobOverridesAndPatches(
			ctx, m.secretReader(), m.Client, wctx.namespace, wctx.env.Spec,
			wctx.nsInfo, wctx.effectiveQueue, wctx.isKueueCaller, wctx.valOpts, wctx.cfg,
		); err != nil {
			return false, false, err
		}
	}
	mutated, rdma, tErr := m.mutateTrainJob(ctx, wctx)
	return mutated, rdma || wctx.topRDMA, tErr
}

type rawTrainJobSpec struct {
	Trainer json.RawMessage `json:"trainer,omitempty"`
}

type rawTrainJobTrainer struct {
	NumNodes         *int64          `json:"numNodes,omitempty"`
	ResourcesPerNode json.RawMessage `json:"resourcesPerNode,omitempty"`
}

func decodeTrainJobResourcesPerNodeRaw(specRaw json.RawMessage) (res corev1.ResourceRequirements, hasSpec, hasTrainer, hasRes bool, err error) {
	hasSpec = isNonNullJSON(specRaw)
	if !hasSpec {
		return res, false, false, false, nil
	}
	var ts rawTrainJobSpec
	if err := json.Unmarshal(specRaw, &ts); err != nil {
		return res, true, false, false, fmt.Errorf("read TrainJob spec: %w", err)
	}
	hasTrainer = isNonNullJSON(ts.Trainer)
	if !hasTrainer {
		return res, true, false, false, nil
	}
	var tr rawTrainJobTrainer
	if err := json.Unmarshal(ts.Trainer, &tr); err != nil {
		return res, true, true, false, fmt.Errorf("read spec.trainer: %w", err)
	}
	hasRes = isNonNullJSON(tr.ResourcesPerNode)
	if !hasRes {
		return res, true, true, false, nil
	}
	if err := json.Unmarshal(tr.ResourcesPerNode, &res); err != nil {
		return res, true, true, true, fmt.Errorf("invalid spec.trainer.resourcesPerNode: %w", err)
	}
	return res, true, true, true, nil
}

func appendTrainJobResourcesPatches(
	ops *[]jsonpatch.JsonPatchOperation,
	hasSpec, hasTrainer bool,
	origReq, origLim, newReq, newLim corev1.ResourceList,
) {
	if !hasSpec {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpAdd,
			Path:      "/spec",
			Value: map[string]any{
				"trainer": map[string]any{
					"resourcesPerNode": corev1.ResourceRequirements{
						Requests: newReq.DeepCopy(),
						Limits:   newLim.DeepCopy(),
					},
				},
			},
		})
		return
	}
	if !hasTrainer {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpAdd,
			Path:      "/spec/trainer",
			Value: map[string]any{
				"resourcesPerNode": corev1.ResourceRequirements{
					Requests: newReq.DeepCopy(),
					Limits:   newLim.DeepCopy(),
				},
			},
		})
		return
	}
	diffResourceRequirements(ops, "/spec/trainer/resourcesPerNode", origReq, origLim, newReq, newLim, false)
}

func (m *WorkloadMutator) mutateTrainJob(ctx context.Context, wctx *workloadMutationContext) (bool, bool, error) {
	topLabels := wctx.env.Metadata.Labels
	topAnns := wctx.env.Metadata.Annotations
	rdmaRequested, err := parseRDMARequest(topLabels, topAnns)
	if err != nil {
		return false, false, err
	}
	itName := instanceTypeFromMeta(topLabels, topAnns)
	if itName == "" {
		itName = wctx.defaultIT
	}
	if itName == "" {
		if !wctx.optionalIT {
			if !wctx.trusted {
				return false, false, denyErr(reasonInstanceTypeMissing, "TrainJob must specify %s in labels or annotations", naming.LabelInstanceType)
			}
			return false, rdmaRequested, nil
		}
		return m.validateOptionalTrainJob(ctx, wctx, rdmaRequested)
	}

	it, rdmaRequested, err := m.resolveAndValidateInstanceType(ctx, itName, topLabels, topAnns, topLabels, topAnns, wctx.cfg)
	if err != nil {
		return false, false, err
	}

	changed := false
	if topLabels[naming.LabelInstanceType] == "" {
		if wctx.env.Metadata.Labels == nil {
			wctx.env.Metadata.Labels = map[string]string{}
		}
		wctx.env.Metadata.Labels[naming.LabelInstanceType] = itName
		changed = true
	}
	if rdmaRequested && wctx.env.Metadata.Labels[naming.LabelNetworkRDMA] == "" {
		if wctx.env.Metadata.Labels == nil {
			wctx.env.Metadata.Labels = map[string]string{}
		}
		wctx.env.Metadata.Labels[naming.LabelNetworkRDMA] = valueTrue
		changed = true
	}

	res, hasSpec, hasTrainer, _, err := decodeTrainJobResourcesPerNodeRaw(wctx.env.Spec)
	if err != nil {
		return false, false, err
	}
	origReq := maps.Clone(res.Requests)
	origLim := maps.Clone(res.Limits)

	expected := instancetype.ResourceList(&it.Spec)
	if rdmaRequested && it.Spec.RDMA != nil {
		for k, v := range it.Spec.RDMA.Resources {
			expected[k] = v.DeepCopy()
		}
	}
	if it.Spec.GPU <= 0 {
		clearGPUResources(expected, gpuExtraResources(wctx.cfg))
	}
	if !resourceListEqual(res.Requests, expected) || !resourceListEqual(res.Limits, expected) {
		overwriteFlavorResources(&res, expected, it.Spec.GPU > 0, gpuExtraResources(wctx.cfg)...)
		appendTrainJobResourcesPatches(&wctx.ops, hasSpec, hasTrainer, origReq, origLim, res.Requests, res.Limits)
		changed = true
	}
	return changed, rdmaRequested, nil
}

func (m *WorkloadMutator) validateOptionalTrainJob(
	ctx context.Context,
	wctx *workloadMutationContext,
	rdmaRequested bool,
) (bool, bool, error) {
	res, hasSpec, hasTrainer, found, err := decodeTrainJobResourcesPerNodeRaw(wctx.env.Spec)
	if err != nil {
		return false, false, err
	}
	if !found || (len(res.Requests) == 0 && len(res.Limits) == 0) {
		if rdmaRequested {
			return false, false, denyErr(
				reasonRDMAPolicy,
				"%s=true on Optional TrainJob without InstanceType requires explicit spec.trainer.resourcesPerNode",
				naming.LabelNetworkRDMA,
			)
		}
		return false, false, nil
	}
	origReq := maps.Clone(res.Requests)
	origLim := maps.Clone(res.Limits)
	ps := &corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Resources: res}}}
	resChanged, err := applyOptionalNativePodSpec(ctx, m.catalogReader(), ps, nil, rdmaRequested, false, wctx.cfg)
	if err != nil {
		return false, false, err
	}
	labelChanged := false
	if rdmaRequested && wctx.env.Metadata.Labels[naming.LabelNetworkRDMA] == "" {
		if wctx.env.Metadata.Labels == nil {
			wctx.env.Metadata.Labels = map[string]string{}
		}
		wctx.env.Metadata.Labels[naming.LabelNetworkRDMA] = valueTrue
		labelChanged = true
	}
	if resChanged {
		newRes := ps.Containers[0].Resources
		appendTrainJobResourcesPatches(&wctx.ops, hasSpec, hasTrainer, origReq, origLim, newRes.Requests, newRes.Limits)
		return true, rdmaRequested, nil
	}
	return labelChanged, rdmaRequested, nil
}

func validateTrainJobOverridesAndPatches(
	ctx context.Context,
	catReader, apiReader client.Reader,
	namespace string,
	specRaw json.RawMessage,
	nsInfo *admissionNamespaceInfo,
	effectiveQueue string,
	isKueueCaller bool,
	valOpts tenantPodValidateOpts,
	cfg *platform.Config,
) error {
	if !isNonNullJSON(specRaw) {
		return nil
	}
	var spec struct {
		RuntimePatches       json.RawMessage `json:"runtimePatches,omitempty"`
		PodTemplateOverrides []struct {
			Metadata rawTemplateMeta `json:"metadata,omitempty"`
			Spec     json.RawMessage `json:"spec,omitempty"`
		} `json:"podTemplateOverrides,omitempty"`
	}
	if err := json.Unmarshal(specRaw, &spec); err != nil {
		return fmt.Errorf("read TrainJob overrides: %w", err)
	}
	if isNonNullJSON(spec.RuntimePatches) {
		var patches []any
		if err := json.Unmarshal(spec.RuntimePatches, &patches); err != nil {
			return fmt.Errorf("read spec.runtimePatches: %w", err)
		}
		if err := validateTrainJobRuntimePatchesSlice(ctx, catReader, apiReader, namespace, patches, effectiveQueue, valOpts, cfg); err != nil {
			return err
		}
	}
	for idx := range spec.PodTemplateOverrides {
		ov := &spec.PodTemplateOverrides[idx]
		ovScope := "spec.podTemplateOverrides[" + strconv.Itoa(idx) + "]"
		if err := rejectProtectedMetadata("PodTemplateOverride", ovScope, ov.Metadata.Labels, ov.Metadata.Annotations, valOpts.preservedProtected, cfg); err != nil {
			return err
		}
		if valOpts.kueueEnabled && !isKueueCaller {
			if raw, exists := ov.Metadata.Labels[naming.LabelKueueMaxExecTimeSeconds]; exists {
				queue := effectiveQueue
				if q := ov.Metadata.Labels[labelKueueQueueName]; q != "" {
					queue = q
				}
				if queue == "" && nsInfo != nil {
					queue = nsInfo.defaultQueue
				}
				ceilingSecs, _ := nsInfo.maxExecTimeForQueue(queue)
				if err := validateMaxExecTimeValue(raw, ceilingSecs); err != nil {
					return err
				}
			}
		}
		if ov.Metadata.Labels[naming.LabelNetworkRDMA] != "" || ov.Metadata.Annotations[naming.LabelNetworkRDMA] != "" {
			return denyErr(reasonRDMAPolicy, "%s on TrainJob must be set on top-level metadata, not spec.podTemplateOverrides", naming.LabelNetworkRDMA)
		}
		if !isNonNullJSON(ov.Spec) {
			continue
		}
		var ps corev1.PodSpec
		if err := json.Unmarshal(ov.Spec, &ps); err != nil {
			return fmt.Errorf("unmarshal podTemplateOverrides spec: %w", err)
		}
		if err := validateTenantPodTemplateSpec(&ps, valOpts); err != nil {
			return err
		}
		if _, err := alignQueuePriorityAndLabels(effectiveQueue, nil, &ps, false, false); err != nil {
			return err
		}
		if err := validatePodSecretAndEnvRefs(ctx, catReader, apiReader, namespace, &ps); err != nil {
			return err
		}
	}
	return nil
}

func validateTrainJobRuntimePatchesSlice(
	ctx context.Context,
	catReader, apiReader client.Reader,
	namespace string,
	patches []any,
	effectiveQueue string,
	valOpts tenantPodValidateOpts,
	cfg *platform.Config,
) error {
	secVal := newSecretEnvValidator(catReader, apiReader, namespace)
	var walk func(v any, curPath string) error
	walk = func(v any, curPath string) error {
		switch t := v.(type) {
		case map[string]any:
			if err := validateRuntimePatchMap(ctx, secVal, t, curPath, effectiveQueue, valOpts, cfg); err != nil {
				return err
			}
			for k, child := range t {
				nextPath := k
				if curPath != "" {
					nextPath = curPath + "." + k
				}
				if err := walk(child, nextPath); err != nil {
					return err
				}
			}
		case []any:
			for i, child := range t {
				if err := walk(child, curPath+"["+strconv.Itoa(i)+"]"); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return walk(patches, "spec.runtimePatches")
}

func validateRuntimePatchMap(
	ctx context.Context,
	secVal *secretEnvValidator,
	m map[string]any,
	curPath string,
	effectiveQueue string,
	valOpts tenantPodValidateOpts,
	cfg *platform.Config,
) error {
	if err := validateRuntimePatchScalarFields(m, curPath, effectiveQueue, valOpts.kueueEnabled); err != nil {
		return err
	}
	if err := validateRuntimePatchMetaMaps(m, curPath, valOpts.preservedProtected, cfg); err != nil {
		return err
	}
	return validateRuntimePatchNestedFields(ctx, secVal, m, curPath, valOpts)
}

func validateRuntimePatchScalarFields(m map[string]any, curPath, effectiveQueue string, kueueEnabled bool) error {
	if err := validateRuntimePatchBoolAndStringScalars(m, curPath); err != nil {
		return err
	}
	if raw, ok := m["hostPath"]; ok && raw != nil {
		return fmt.Errorf("%s.hostPath is forbidden in TrainJob runtimePatches", curPath)
	}
	if raw, ok := m["seLinuxOptions"]; ok && raw != nil {
		return fmt.Errorf("%s.seLinuxOptions is forbidden in TrainJob runtimePatches", curPath)
	}
	if raw, ok := m["hostPort"]; ok && raw != nil {
		if n, isNum := raw.(float64); !isNum || n != 0 {
			return fmt.Errorf("%s.hostPort is forbidden in TrainJob runtimePatches", curPath)
		}
	}
	if rawPrio, ok := m["priorityClassName"]; ok {
		if prio, isStr := rawPrio.(string); isStr && prio != "" {
			if err := validateTenantPriorityClass(prio, kueueEnabled); err != nil {
				return err
			}
			ps := corev1.PodSpec{PriorityClassName: prio}
			if _, err := alignQueuePriorityAndLabels(effectiveQueue, nil, &ps, false, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateRuntimePatchBoolAndStringScalars(m map[string]any, curPath string) error {
	for _, boolKey := range []string{"hostNetwork", "hostPID", "hostIPC", "privileged", "allowPrivilegeEscalation"} {
		if raw, ok := m[boolKey]; ok && raw != nil {
			if b, isBool := raw.(bool); !isBool || b {
				return fmt.Errorf("%s.%s is forbidden in TrainJob runtimePatches", curPath, boolKey)
			}
		}
	}
	if raw, ok := m["hostUsers"]; ok && raw != nil {
		if b, isBool := raw.(bool); !isBool || !b {
			return fmt.Errorf("%s.hostUsers=false is forbidden in TrainJob runtimePatches", curPath)
		}
	}
	if raw, ok := m["procMount"]; ok && raw != nil {
		if s, isStr := raw.(string); !isStr || s == string(corev1.UnmaskedProcMount) {
			return fmt.Errorf("%s.procMount=%v is forbidden in TrainJob runtimePatches", curPath, raw)
		}
	}
	for _, strKey := range []string{"nodeName", "runtimeClassName"} {
		if raw, ok := m[strKey]; ok && raw != nil {
			if s, isStr := raw.(string); !isStr || strings.TrimSpace(s) != "" {
				return fmt.Errorf("%s.%s cannot be set in TrainJob runtimePatches", curPath, strKey)
			}
		}
	}
	return nil
}

func validateRuntimePatchMetaMaps(m map[string]any, curPath string, preserved map[protectedMetaKey]string, cfg *platform.Config) error {
	for _, metaField := range []string{"labels", "annotations"} {
		raw, ok := m[metaField]
		if !ok || raw == nil {
			continue
		}
		kv, isMap := raw.(map[string]any)
		if !isMap {
			continue
		}
		strMap := make(map[string]string, len(kv))
		for k, v := range kv {
			if strings.HasPrefix(k, labelKueuePrefix) {
				return denyErr(reasonKueueTamper, "%s.%s[%q] is forbidden in TrainJob runtimePatches", curPath, metaField, k)
			}
			if k == naming.LabelNetworkRDMA {
				return denyErr(reasonRDMAPolicy, "%s on TrainJob must be set on top-level metadata, not spec.runtimePatches", naming.LabelNetworkRDMA)
			}
			if sv, ok := v.(string); ok {
				strMap[k] = sv
			}
		}
		scope := strings.TrimSuffix(curPath, ".metadata")
		if metaField == "labels" {
			if err := rejectProtectedMetadata("TrainJobRuntimePatch", scope, strMap, nil, preserved, cfg); err != nil {
				return err
			}
		} else {
			if err := rejectProtectedMetadata("TrainJobRuntimePatch", scope, nil, strMap, preserved, cfg); err != nil {
				return err
			}
		}
	}
	return nil
}

func decodeNestedPatchField[T any](m map[string]any, key, curPath string) (T, bool, error) {
	var zero T
	raw, ok := m[key]
	if !ok || raw == nil {
		return zero, false, nil
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return zero, true, fmt.Errorf("marshal %s.%s: %w", curPath, key, err)
	}
	var out T
	if err := json.Unmarshal(b, &out); err != nil {
		return zero, true, fmt.Errorf("invalid %s.%s: %w", curPath, key, err)
	}
	return out, true, nil
}

func validateRuntimePatchNestedFields(
	ctx context.Context,
	secVal *secretEnvValidator,
	m map[string]any,
	curPath string,
	valOpts tenantPodValidateOpts,
) error {
	if tols, found, err := decodeNestedPatchField[[]corev1.Toleration](m, "tolerations", curPath); err != nil {
		return err
	} else if found {
		if err := validateTenantTolerations(tols, valOpts); err != nil {
			return err
		}
	}
	if vols, found, err := decodeNestedPatchField[[]corev1.Volume](m, "volumes", curPath); err != nil {
		return err
	} else if found {
		if err := validateTenantVolumes(vols); err != nil {
			return err
		}
		if err := secVal.checkVolumes(ctx, vols); err != nil {
			return err
		}
	}
	if err := validateRuntimePatchSecuritySubfields(m, curPath); err != nil {
		return err
	}
	return validateRuntimePatchEnvFields(ctx, secVal, m, curPath)
}

func validateRuntimePatchSecuritySubfields(m map[string]any, curPath string) error {
	if raw, ok := m["securityContext"]; ok && raw != nil {
		b, err := json.Marshal(raw)
		if err != nil {
			return fmt.Errorf("marshal %s.securityContext: %w", curPath, err)
		}
		if err := validateRawSecurityContext(curPath+".securityContext", b); err != nil {
			return err
		}
	}
	if raw, ok := m["sysctls"]; ok && raw != nil {
		if arr, isArr := raw.([]any); !isArr || len(arr) > 0 {
			return fmt.Errorf("%s.sysctls are forbidden in TrainJob runtimePatches", curPath)
		}
	}
	if raw, ok := m["capabilities"]; ok && raw != nil {
		if capMap, isMap := raw.(map[string]any); isMap {
			if addRaw, hasAdd := capMap["add"]; hasAdd && addRaw != nil {
				if arr, isArr := addRaw.([]any); !isArr || len(arr) > 0 {
					return fmt.Errorf("%s.capabilities.add is forbidden in TrainJob runtimePatches", curPath)
				}
			}
		}
	}
	return nil
}

func validateRuntimePatchEnvFields(
	ctx context.Context,
	secVal *secretEnvValidator,
	m map[string]any,
	curPath string,
) error {
	if env, found, err := decodeNestedPatchField[[]corev1.EnvVar](m, "env", curPath); err != nil {
		return err
	} else if found {
		for i := range env {
			if isForbiddenNVIDIAEnvName(env[i].Name) {
				return fmt.Errorf("%s.env %q is forbidden in TrainJob runtimePatches", curPath, env[i].Name)
			}
		}
		if err := secVal.checkEnvAndEnvFrom(ctx, "runtimePatch", curPath, env, nil); err != nil {
			return err
		}
	}
	if envFrom, found, err := decodeNestedPatchField[[]corev1.EnvFromSource](m, "envFrom", curPath); err != nil {
		return err
	} else if found {
		if err := secVal.checkEnvAndEnvFrom(ctx, "runtimePatch", curPath, nil, envFrom); err != nil {
			return err
		}
	}
	return nil
}

// ---- Multi-node RDMA replica counters ----

func validateMultinodeRDMAWorkload(obj *unstructured.Unstructured) error {
	topLabels := obj.GetLabels()
	topAnns := obj.GetAnnotations()
	if countWorkloadRDMAPods(obj, topLabels, topAnns) >= 2 {
		return nil
	}
	return fmt.Errorf(
		"%s=true is only permitted on multi-node distributed workloads with at least 2 RDMA-enabled replicas (got kind %s)",
		naming.LabelNetworkRDMA, obj.GetKind(),
	)
}

func validateMultinodeRDMAFromEnvelope(env *workloadEnvelope, cfg *platform.Config) error {
	a := lookupWorkloadAdapter(env.Kind, cfg)
	if a == nil || a.countRDMAPods == nil {
		return fmt.Errorf(
			"%s=true is only permitted on multi-node distributed workloads with at least 2 RDMA-enabled replicas (got kind %s)",
			naming.LabelNetworkRDMA, env.Kind,
		)
	}
	var specMap map[string]any
	if isNonNullJSON(env.Spec) {
		if err := json.Unmarshal(env.Spec, &specMap); err != nil {
			return fmt.Errorf("decode %s spec for RDMA check: %w", env.Kind, err)
		}
	}
	root := map[string]any{"spec": specMap}
	if a.countRDMAPods(root, env.Metadata.Labels, env.Metadata.Annotations) >= 2 {
		return nil
	}
	return fmt.Errorf(
		"%s=true is only permitted on multi-node distributed workloads with at least 2 RDMA-enabled replicas (got kind %s)",
		naming.LabelNetworkRDMA, env.Kind,
	)
}

func countWorkloadRDMAPods(obj *unstructured.Unstructured, topLabels, topAnns map[string]string) int64 {
	if a := workloadAdapters[obj.GetKind()]; a != nil && a.countRDMAPods != nil {
		return a.countRDMAPods(obj.Object, topLabels, topAnns)
	}
	return 0
}

func templateHasRDMA(tmpl, topLabels, topAnns map[string]string) bool {
	on, err := resolveTemplateRDMA(tmpl, nil, topLabels, topAnns)
	return err == nil && on
}

func mapTemplateHasRDMA(tmpl map[string]any, topLabels, topAnns map[string]string) bool {
	if tmpl == nil {
		on, err := parseRDMARequest(topLabels, topAnns)
		return err == nil && on
	}
	on, err := resolveTemplateRDMA(
		stringMapAt(tmpl, "metadata", "labels"),
		stringMapAt(tmpl, "metadata", "annotations"),
		topLabels, topAnns,
	)
	return err == nil && on
}

func defaultOneIfOmitted(val int64, present bool) int64 {
	if !present {
		return 1
	}
	if val <= 0 {
		return 0
	}
	return val
}

func jobRDMAPods(root map[string]any, topLabels, topAnns map[string]string) int64 {
	tmpl, _, _ := unstructured.NestedMap(root, "spec", "template")
	if !mapTemplateHasRDMA(tmpl, topLabels, topAnns) {
		return 0
	}
	par, hasPar := nestedInt64(root, "spec", "parallelism")
	comp, hasComp := nestedInt64(root, "spec", "completions")
	effPar := defaultOneIfOmitted(par, hasPar)
	effComp := effPar
	if hasComp {
		effComp = max(comp, 0)
	}
	return min(effPar, effComp)
}

func replicasRDMAPods(root map[string]any, topLabels, topAnns map[string]string) int64 {
	tmpl, _, _ := unstructured.NestedMap(root, "spec", "template")
	if !mapTemplateHasRDMA(tmpl, topLabels, topAnns) {
		return 0
	}
	rep, hasRep := nestedInt64(root, "spec", "replicas")
	return defaultOneIfOmitted(rep, hasRep)
}

func trainJobRDMAPods(root map[string]any, topLabels, topAnns map[string]string) int64 {
	if !templateHasRDMA(nil, topLabels, topAnns) {
		return 0
	}
	numNodes, hasNodes := nestedInt64(root, "spec", "trainer", "numNodes")
	return defaultOneIfOmitted(numNodes, hasNodes)
}

func replicaSpecsRDMACounter(field string) func(map[string]any, map[string]string, map[string]string) int64 {
	return func(root map[string]any, topLabels, topAnns map[string]string) int64 {
		return replicaSpecRDMAPods(root, topLabels, topAnns, "spec", field)
	}
}

func cronJobRDMAPods(root map[string]any, topLabels, topAnns map[string]string) int64 {
	effLabels := maps.Clone(topLabels)
	if jl := stringMapAt(root, "spec", "jobTemplate", "metadata", "labels"); len(jl) > 0 {
		if effLabels == nil {
			effLabels = map[string]string{}
		}
		maps.Copy(effLabels, jl)
	}
	effAnns := maps.Clone(topAnns)
	if ja := stringMapAt(root, "spec", "jobTemplate", "metadata", "annotations"); len(ja) > 0 {
		if effAnns == nil {
			effAnns = map[string]string{}
		}
		maps.Copy(effAnns, ja)
	}
	tmpl, _, _ := unstructured.NestedMap(root, "spec", "jobTemplate", "spec", "template")
	if !mapTemplateHasRDMA(tmpl, effLabels, effAnns) {
		return 0
	}
	par, hasPar := nestedInt64(root, "spec", "jobTemplate", "spec", "parallelism")
	comp, hasComp := nestedInt64(root, "spec", "jobTemplate", "spec", "completions")
	effPar := defaultOneIfOmitted(par, hasPar)
	effComp := effPar
	if hasComp {
		effComp = max(comp, 0)
	}
	return min(effPar, effComp)
}

func mpiJobRDMAPods(root map[string]any, topLabels, topAnns map[string]string) int64 {
	workerTmpl, _, _ := unstructured.NestedMap(root, "spec", "mpiReplicaSpecs", "Worker", "template")
	if !mapTemplateHasRDMA(workerTmpl, topLabels, topAnns) {
		return 0
	}
	workers, hasW := nestedInt64(root, "spec", "mpiReplicaSpecs", "Worker", "replicas")
	if !hasW || workers < 2 {
		return 0
	}
	return workers
}

func lwsRDMAPodsPerGroup(root map[string]any, topLabels, topAnns map[string]string) int64 {
	rep, hasRep := nestedInt64(root, "spec", "replicas")
	if defaultOneIfOmitted(rep, hasRep) <= 0 {
		return 0
	}
	size, hasSize := nestedInt64(root, "spec", "leaderWorkerTemplate", "size")
	effSize := defaultOneIfOmitted(size, hasSize)
	if effSize < 2 {
		return 0
	}
	workerTmpl, _, _ := unstructured.NestedMap(root, "spec", "leaderWorkerTemplate", "workerTemplate")
	workerRDMA := mapTemplateHasRDMA(workerTmpl, topLabels, topAnns)
	leaderTmpl, hasLeader, _ := unstructured.NestedMap(root, "spec", "leaderWorkerTemplate", "leaderTemplate")
	if !hasLeader || len(leaderTmpl) == 0 {
		if workerRDMA {
			return effSize
		}
		return 0
	}
	var count int64
	if mapTemplateHasRDMA(leaderTmpl, topLabels, topAnns) {
		count++
	}
	if workerRDMA {
		count += effSize - 1
	}
	return count
}

func rayClusterRDMAPods(root map[string]any, topLabels, topAnns map[string]string, prefix ...string) int64 {
	spec, found, _ := unstructured.NestedMap(root, prefix...)
	if !found {
		return 0
	}
	var total int64
	headTmpl, hasHead, _ := unstructured.NestedMap(spec, "headGroupSpec", "template")
	if hasHead && mapTemplateHasRDMA(headTmpl, topLabels, topAnns) {
		total++
	}
	workers, found, _ := unstructured.NestedSlice(spec, "workerGroupSpecs")
	if !found {
		return total
	}
	for _, item := range workers {
		wg, ok := item.(map[string]any)
		if !ok {
			continue
		}
		tmpl, _, _ := unstructured.NestedMap(wg, "template")
		if !mapTemplateHasRDMA(tmpl, topLabels, topAnns) {
			continue
		}
		rep, hasRep := nestedInt64(wg, "replicas")
		total += defaultOneIfOmitted(rep, hasRep)
	}
	return total
}

func jobSetRDMAPods(root map[string]any, topLabels, topAnns map[string]string) int64 {
	rjs, found, _ := unstructured.NestedSlice(root, "spec", "replicatedJobs")
	if !found {
		return 0
	}
	var total int64
	for _, item := range rjs {
		rj, ok := item.(map[string]any)
		if !ok {
			continue
		}
		tmpl, _, _ := unstructured.NestedMap(rj, "template", "spec", "template")
		if !mapTemplateHasRDMA(tmpl, topLabels, topAnns) {
			continue
		}
		replicas, hasRep := nestedInt64(rj, "replicas")
		par, hasPar := nestedInt64(rj, "template", "spec", "parallelism")
		effPar := defaultOneIfOmitted(par, hasPar)
		if comp, hasComp := nestedInt64(rj, "template", "spec", "completions"); hasComp {
			effPar = min(effPar, max(comp, int64(0)))
		}
		total += defaultOneIfOmitted(replicas, hasRep) * effPar
	}
	return total
}

func replicaSpecRDMAPods(root map[string]any, topLabels, topAnns map[string]string, path ...string) int64 {
	specs, found, _ := unstructured.NestedMap(root, path...)
	if !found {
		return 0
	}
	var total int64
	for _, v := range specs {
		rs, ok := v.(map[string]any)
		if !ok {
			continue
		}
		tmpl, _, _ := unstructured.NestedMap(rs, "template")
		if !mapTemplateHasRDMA(tmpl, topLabels, topAnns) {
			continue
		}
		rep, hasRep := nestedInt64(rs, "replicas")
		total += defaultOneIfOmitted(rep, hasRep)
	}
	return total
}

func nestedInt64(obj map[string]any, fields ...string) (int64, bool) {
	val, found, err := unstructured.NestedFieldNoCopy(obj, fields...)
	if err != nil || !found || val == nil {
		return 0, false
	}
	switch n := val.(type) {
	case int64:
		return n, true
	case float64:
		return int64(n), true
	case int:
		return int64(n), true
	case int32:
		return int64(n), true
	default:
		return 0, false
	}
}
