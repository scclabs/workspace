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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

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
	path              string
	jsonPtr           string
	hasMetadata       bool
	labels            map[string]string
	annotations       map[string]string
	parentMetaPath    string
	parentLabels      map[string]string
	parentAnnotations map[string]string
	specRaw           json.RawMessage
	podSpec           *corev1.PodSpec
	tolerations       []corev1.Toleration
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
	// enabled optionally gates this adapter behind platform config and startup integrations (e.g. DevBox).
	enabled func(cfg *platform.Config, enabledIntegrations map[string]bool) bool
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
	kindSandbox: {
		extractTemplates:     extractSandboxTemplates[corev1.PodSpec],
		extractTemplatesLite: extractSandboxTemplates[litePodSpec],
	},
	kindSandboxTemplate: {
		templateOnly:         true,
		extractTemplates:     extractSandboxTemplates[corev1.PodSpec],
		extractTemplatesLite: extractSandboxTemplates[litePodSpec],
	},
	kindTrainingRuntime: {
		templateOnly:         true,
		extractTemplates:     extractTrainingRuntimeTemplates[corev1.PodSpec],
		extractTemplatesLite: extractTrainingRuntimeTemplates[litePodSpec],
		applyCustom:          applyTrainingRuntimeAdapter,
	},
	kindDevBox: {
		enabled:              isDevBoxEnabled,
		extractTemplates:     extractNoTemplates,
		extractTemplatesLite: extractNoTemplates,
		validateIncoming:     rejectDevBoxDisallowedKueueMetadataEnv,
		applyCustom:          applyDevBoxAdapter,
	},
}

func lookupWorkloadAdapter(kind string, cfg *platform.Config, enabledIntegrations map[string]bool) *workloadAdapter {
	a, ok := workloadAdapters[kind]
	if !ok {
		return nil
	}
	if a.enabled != nil && !a.enabled(cfg, enabledIntegrations) {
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
				Metadata *rawTemplateMeta `json:"metadata,omitempty"`
				Spec     struct {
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
		jobMetaPath := "spec.replicatedJobs[" + idx + "].template"
		entry, ok := buildExtractedTemplate(
			jobMetaPath+".spec.template",
			"/spec/replicatedJobs/"+idx+"/template/spec/template",
			spec.ReplicatedJobs[i].Template.Spec.Template,
		)
		if rjMeta := spec.ReplicatedJobs[i].Template.Metadata; rjMeta != nil {
			if !ok {
				entry = extractedTemplate{path: jobMetaPath + ".spec.template"}
				ok = true
			}
			entry.parentMetaPath = jobMetaPath
			entry.parentLabels = rjMeta.Labels
			entry.parentAnnotations = rjMeta.Annotations
		}
		if ok {
			out = append(out, entry)
		}
	}
	return out, nil
}

func extractTrainingRuntimeTemplates[S any](specRaw json.RawMessage) ([]extractedTemplate, error) {
	if !isNonNullJSON(specRaw) {
		return nil, nil
	}
	var spec struct {
		Template struct {
			Spec struct {
				ReplicatedJobs []struct {
					Template struct {
						Metadata *rawTemplateMeta `json:"metadata,omitempty"`
						Spec     struct {
							Template genericPodTemplate[S] `json:"template"`
						} `json:"spec"`
					} `json:"template"`
				} `json:"replicatedJobs"`
			} `json:"spec"`
		} `json:"template"`
	}
	if err := json.Unmarshal(specRaw, &spec); err != nil {
		return nil, fmt.Errorf("decode TrainingRuntime spec: %w", err)
	}
	rjs := spec.Template.Spec.ReplicatedJobs
	if len(rjs) == 0 {
		return nil, nil
	}
	out := make([]extractedTemplate, 0, len(rjs))
	for i := range rjs {
		idx := strconv.Itoa(i)
		jobMetaPath := "spec.template.spec.replicatedJobs[" + idx + "].template"
		entry, ok := buildExtractedTemplate(
			jobMetaPath+".spec.template",
			"/spec/template/spec/replicatedJobs/"+idx+"/template/spec/template",
			rjs[i].Template.Spec.Template,
		)
		if rjMeta := rjs[i].Template.Metadata; rjMeta != nil {
			if !ok {
				entry = extractedTemplate{path: jobMetaPath + ".spec.template"}
				ok = true
			}
			entry.parentMetaPath = jobMetaPath
			entry.parentLabels = rjMeta.Labels
			entry.parentAnnotations = rjMeta.Annotations
		}
		if ok {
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
func extractWorkloadTemplates(kind string, specRaw json.RawMessage, cfg *platform.Config, enabledIntegrations map[string]bool, lite bool) ([]extractedTemplate, error) {
	if a := lookupWorkloadAdapter(kind, cfg, enabledIntegrations); a != nil {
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

func validateMultinodeRDMAFromEnvelope(env *workloadEnvelope, cfg *platform.Config, enabledIntegrations map[string]bool) error {
	a := lookupWorkloadAdapter(env.Kind, cfg, enabledIntegrations)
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
	root := map[string]any{metaKeySpec: specMap}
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
		stringMapAt(tmpl, metaKeyMetadata, metaKeyLabels),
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
		// SEC-17: Suspended worker groups do not schedule Pods and must not count toward multi-node RDMA.
		if suspended, found, _ := unstructured.NestedBool(wg, "suspend"); found && suspended {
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
		rjTopLabels := mergeStringMaps(topLabels, stringMapAt(rj, "template", metaKeyMetadata, metaKeyLabels))
		rjTopAnns := mergeStringMaps(topAnns, stringMapAt(rj, "template", metaKeyMetadata, metaKeyAnnotations))
		tmpl, _, _ := unstructured.NestedMap(rj, "template", metaKeySpec, "template")
		if !mapTemplateHasRDMA(tmpl, rjTopLabels, rjTopAnns) {
			continue
		}
		replicas, hasRep := nestedInt64(rj, "replicas")
		par, hasPar := nestedInt64(rj, "template", metaKeySpec, "parallelism")
		effPar := defaultOneIfOmitted(par, hasPar)
		if comp, hasComp := nestedInt64(rj, "template", metaKeySpec, "completions"); hasComp {
			effPar = min(effPar, max(comp, int64(0)))
		}
		total += defaultOneIfOmitted(replicas, hasRep) * effPar
	}
	return total
}

func mergeStringMaps(base, overlay map[string]string) map[string]string {
	if len(overlay) == 0 {
		return base
	}
	merged := maps.Clone(base)
	if merged == nil {
		merged = make(map[string]string, len(overlay))
	}
	maps.Copy(merged, overlay)
	return merged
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
