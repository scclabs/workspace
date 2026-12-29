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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	kindTrainTask             = "TrainTask"
	trainingMetadataPrefix    = "training.scclabs.dev/"
	labelTrainingInstanceType = trainingMetadataPrefix + "instance-type"
	trainerAPIVersionPrefix   = "trainer.kubeflow.org/"
)

func isTrainTaskOwnedByController(refs []metav1.OwnerReference, allowedController bool) bool {
	if !allowedController {
		return false
	}
	ref := controllerOwnerRef(refs)
	return ref != nil && ref.Kind == kindTrainTask && strings.HasPrefix(ref.APIVersion, trainingMetadataPrefix)
}

func trainJobControllerOwnerRef(refs []metav1.OwnerReference) *metav1.OwnerReference {
	ref := controllerOwnerRef(refs)
	if ref == nil || ref.Kind != kindTrainJob || !strings.HasPrefix(ref.APIVersion, trainerAPIVersionPrefix) {
		return nil
	}
	return ref
}

func (m *WorkloadMutator) fetchParentMetadata(
	ctx context.Context,
	nsName string,
	ref *metav1.OwnerReference,
) (labels, annotations map[string]string) {
	if m.MetadataReader != nil {
		if meta, err := fetchOwnerMetadata(ctx, m.MetadataReader, nsName, ref); err == nil {
			return meta.Labels, meta.Annotations
		}
	}
	if m.Client == nil {
		return nil, nil
	}
	if meta, err := fetchOwnerMetadata(ctx, m.Client, nsName, ref); err == nil {
		return meta.Labels, meta.Annotations
	} else if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) || apimeta.IsNoMatchError(err) {
		return nil, nil
	}
	if obj, objErr := fetchOwnerObject(ctx, m.Client, nsName, ref); objErr == nil {
		return obj.GetLabels(), obj.GetAnnotations()
	}
	return nil, nil
}

// inheritTrainJobParentMetadata propagates workspace InstanceType and RDMA
// labels from a controller-owning Kubeflow TrainJob onto its child JobSet
// when the trainer controller omitted them, ensuring child JobSet/Job/Pod
// templates receive authoritative InstanceType mutation and pass Strict VAPs.
func (m *WorkloadMutator) inheritTrainJobParentMetadata(
	ctx context.Context,
	env *workloadEnvelope,
	nsName string,
	allowedController bool,
	cfg *platform.Config,
) bool {
	if !allowedController || env == nil || env.Kind != kindJobSet {
		return false
	}
	if isTrainingIntegrationEnabled(cfg, m.EnabledIntegrations) &&
		isTrainTaskOwnedByController(env.Metadata.OwnerReferences, allowedController) &&
		instanceTypeFromLabels(env.Metadata.Labels) == "" {
		if it := strings.TrimSpace(env.Metadata.Labels[labelTrainingInstanceType]); it != "" {
			if env.Metadata.Labels == nil {
				env.Metadata.Labels = map[string]string{}
			}
			env.Metadata.Labels[naming.LabelInstanceType] = it
			return true
		}
	}
	ref := trainJobControllerOwnerRef(env.Metadata.OwnerReferences)
	if ref == nil {
		return false
	}
	needIT := instanceTypeFromLabels(env.Metadata.Labels) == ""
	needRDMA := env.Metadata.Labels[naming.LabelNetworkRDMA] == "" && env.Metadata.Annotations[naming.LabelNetworkRDMA] == ""
	if !needIT && !needRDMA {
		return false
	}
	parentLabels, parentAnns := m.fetchParentMetadata(ctx, nsName, ref)
	if len(parentLabels) == 0 && len(parentAnns) == 0 {
		return false
	}
	changed := false
	if needIT {
		if it := strings.TrimSpace(parentLabels[naming.LabelInstanceType]); it != "" {
			if env.Metadata.Labels == nil {
				env.Metadata.Labels = map[string]string{}
			}
			env.Metadata.Labels[naming.LabelInstanceType] = it
			changed = true
		}
	}
	if needRDMA {
		rdmaVal := strings.TrimSpace(parentLabels[naming.LabelNetworkRDMA])
		if rdmaVal == "" {
			rdmaVal = strings.TrimSpace(parentAnns[naming.LabelNetworkRDMA])
		}
		if rdmaVal == valueTrue {
			if env.Metadata.Labels == nil {
				env.Metadata.Labels = map[string]string{}
			}
			env.Metadata.Labels[naming.LabelNetworkRDMA] = valueTrue
			changed = true
		}
	}
	return changed
}

func applyTrainingRuntimeAdapter(ctx context.Context, m *WorkloadMutator, wctx *workloadMutationContext) (bool, bool, error) {
	if wctx.trusted || wctx.protectedExistingMarker {
		return false, wctx.topRDMA, nil
	}
	var rootSpec struct {
		Template struct {
			Metadata struct {
				Labels      map[string]string `json:"labels,omitempty"`
				Annotations map[string]string `json:"annotations,omitempty"`
			} `json:"metadata,omitempty"`
		} `json:"template,omitempty"`
	}
	if err := json.Unmarshal(wctx.env.Spec, &rootSpec); err == nil {
		if err := rejectProtectedMetadata(
			kindTrainingRuntime, "spec.template", rootSpec.Template.Metadata.Labels, rootSpec.Template.Metadata.Annotations,
			wctx.valOpts.preservedProtected, wctx.cfg, m.EnabledIntegrations,
		); err != nil {
			return false, false, err
		}
		if !wctx.allowedController {
			if prefixes := effectiveControllerOwnedMetadataPrefixes(wctx.cfg, m.EnabledIntegrations); len(prefixes) > 0 {
				var oldRootLabels, oldRootAnns map[string]string
				if wctx.oldEnv != nil {
					oldRootLabels, oldRootAnns = extractTrainingRuntimeRootMeta(wctx.oldEnv.Spec)
				}
				isUpdate := wctx.operation == admissionv1.Update && wctx.oldEnv != nil
				if err := rejectControllerOwnedMetadataDiff("label", rootSpec.Template.Metadata.Labels, oldRootLabels, isUpdate, prefixes); err != nil {
					return false, false, err
				}
				if err := rejectControllerOwnedMetadataDiff("annotation", rootSpec.Template.Metadata.Annotations, oldRootAnns, isUpdate, prefixes); err != nil {
					return false, false, err
				}
			}
		}
	}
	var configuredRDMA corev1.ResourceList
	if wctx.cfg != nil {
		configuredRDMA = wctx.cfg.InstanceTypes.RDMA.Resources
	}
	extraGPUs := gpuExtraResources(wctx.cfg)
	for i := range wctx.templates {
		tmpl := &wctx.templates[i]
		if tmpl.parentMetaPath != "" {
			if err := rejectProtectedMetadata(
				kindTrainingRuntime, tmpl.parentMetaPath, tmpl.parentLabels, tmpl.parentAnnotations,
				wctx.valOpts.preservedProtected, wctx.cfg, m.EnabledIntegrations,
			); err != nil {
				return false, false, err
			}
		}
		if err := rejectProtectedMetadata(
			kindTrainingRuntime, tmpl.path, tmpl.labels, tmpl.annotations,
			wctx.valOpts.preservedProtected, wctx.cfg, m.EnabledIntegrations,
		); err != nil {
			return false, false, err
		}
		if tmpl.podSpec == nil {
			continue
		}
		if err := validateTenantPodTemplateSpec(tmpl.podSpec, wctx.valOpts, wctx.cfg); err != nil {
			return false, false, err
		}
		if err := rejectOptionalUnauthorizedDevices(tmpl.podSpec, configuredRDMA); err != nil {
			return false, false, err
		}
		if err := validateFinalRuntimeClass(tmpl.podSpec, false, wctx.cfg, extraGPUs...); err != nil {
			return false, false, err
		}
		if err := validatePodSecretAndEnvRefs(ctx, m.MetadataReader, m.secretReader(), m.Client, wctx.namespace, tmpl.podSpec, wctx.cfg); err != nil {
			return false, false, err
		}
	}
	return false, wctx.topRDMA, nil
}

func applyTrainJobAdapter(ctx context.Context, m *WorkloadMutator, wctx *workloadMutationContext) (bool, bool, error) {
	if wctx.protectedExistingMarker {
		return false, wctx.topRDMA, nil
	}
	var oldSpecRaw json.RawMessage
	if wctx.oldEnv != nil {
		oldSpecRaw = wctx.oldEnv.Spec
	}
	if !wctx.trusted {
		if err := validateTrainJobOverridesAndPatches(
			ctx, m.MetadataReader, m.secretReader(), m.Client, wctx.namespace, wctx.env.Spec, oldSpecRaw,
			wctx.nsInfo, wctx.effectiveQueue, wctx.isKueueCaller, wctx.valOpts, wctx.cfg, m.EnabledIntegrations,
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

const fieldResourcesPerNode = "resourcesPerNode"

func appendTrainJobResourcesPatches(
	ops *[]jsonpatch.JsonPatchOperation,
	hasSpec, hasTrainer bool,
	origReq, origLim, newReq, newLim corev1.ResourceList,
	hasClaims bool,
) {
	if !hasSpec {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpAdd,
			Path:      "/spec",
			Value: map[string]any{
				"trainer": map[string]any{
					fieldResourcesPerNode: corev1.ResourceRequirements{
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
				fieldResourcesPerNode: corev1.ResourceRequirements{
					Requests: newReq.DeepCopy(),
					Limits:   newLim.DeepCopy(),
				},
			},
		})
		return
	}
	diffResourceRequirements(ops, "/spec/trainer/resourcesPerNode", origReq, origLim, newReq, newLim, hasClaims)
}

func (m *WorkloadMutator) mutateTrainJob(ctx context.Context, wctx *workloadMutationContext) (bool, bool, error) {
	topLabels := wctx.env.Metadata.Labels
	topAnns := wctx.env.Metadata.Annotations
	rdmaRequested, err := parseRDMARequest(topLabels, topAnns)
	if err != nil {
		return false, false, err
	}
	itName := instanceTypeFromLabels(topLabels)
	if itName == "" && isTrainingIntegrationEnabled(wctx.cfg, m.EnabledIntegrations) &&
		isTrainTaskOwnedByController(wctx.env.Metadata.OwnerReferences, wctx.allowedController) {
		itName = strings.TrimSpace(topLabels[labelTrainingInstanceType])
	}
	if itName == "" {
		itName = wctx.defaultIT
	}
	if itName == "" {
		if !wctx.optionalIT {
			if !wctx.trusted {
				return false, false, denyErr(reasonInstanceTypeMissing, "TrainJob must specify %s in labels", naming.LabelInstanceType)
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
		appendTrainJobResourcesPatches(&wctx.ops, hasSpec, hasTrainer, origReq, origLim, res.Requests, res.Limits, len(res.Claims) > 0)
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
		appendTrainJobResourcesPatches(&wctx.ops, hasSpec, hasTrainer, origReq, origLim, newRes.Requests, newRes.Limits, len(res.Claims) > 0)
		return true, rdmaRequested, nil
	}
	return labelChanged, rdmaRequested, nil
}

func validateTrainJobRuntimePatchesRaw(
	ctx context.Context,
	metaReader, catReader, apiReader client.Reader,
	namespace string,
	runtimePatchesRaw, oldSpecRaw json.RawMessage,
	effectiveQueue string,
	isKueueCaller bool,
	valOpts tenantPodValidateOpts,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) error {
	if !isNonNullJSON(runtimePatchesRaw) {
		if !isKueueCaller {
			if oldKueue := collectTrainJobRuntimePatchKueueMeta(oldSpecRaw); len(oldKueue) > 0 {
				return denyRemovedTrainJobRuntimePatchKueueMeta(oldKueue, nil)
			}
		}
		return nil
	}
	var patches []any
	if err := json.Unmarshal(runtimePatchesRaw, &patches); err != nil {
		return fmt.Errorf("read spec.runtimePatches: %w", err)
	}
	var preservedKueue map[protectedMetaKey]string
	if !isKueueCaller {
		preservedKueue = collectTrainJobRuntimePatchKueueMeta(oldSpecRaw)
	}
	return validateTrainJobRuntimePatchesSlice(
		ctx, metaReader, catReader, apiReader, namespace, patches, effectiveQueue,
		isKueueCaller, preservedKueue, valOpts, cfg, enabledIntegrations,
	)
}

func validateTrainJobOverridesAndPatches(
	ctx context.Context,
	metaReader, catReader, apiReader client.Reader,
	namespace string,
	specRaw, oldSpecRaw json.RawMessage,
	nsInfo *admissionNamespaceInfo,
	effectiveQueue string,
	isKueueCaller bool,
	valOpts tenantPodValidateOpts,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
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
	if err := validateTrainJobRuntimePatchesRaw(
		ctx, metaReader, catReader, apiReader, namespace, spec.RuntimePatches, oldSpecRaw,
		effectiveQueue, isKueueCaller, valOpts, cfg, enabledIntegrations,
	); err != nil {
		return err
	}
	for idx := range spec.PodTemplateOverrides {
		ov := &spec.PodTemplateOverrides[idx]
		if err := validateTrainJobPodTemplateOverride(
			ctx, metaReader, catReader, apiReader, namespace, idx,
			ov.Metadata, ov.Spec, nsInfo, effectiveQueue, isKueueCaller, valOpts, cfg, enabledIntegrations,
		); err != nil {
			return err
		}
	}
	return nil
}

func validateTrainJobPodTemplateOverride(
	ctx context.Context,
	metaReader, catReader, apiReader client.Reader,
	namespace string,
	idx int,
	meta rawTemplateMeta,
	specRaw json.RawMessage,
	nsInfo *admissionNamespaceInfo,
	effectiveQueue string,
	isKueueCaller bool,
	valOpts tenantPodValidateOpts,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) error {
	ovScope := "spec.podTemplateOverrides[" + strconv.Itoa(idx) + "]"
	if err := rejectProtectedMetadata("PodTemplateOverride", ovScope, meta.Labels, meta.Annotations, valOpts.preservedProtected, cfg, enabledIntegrations); err != nil {
		return err
	}
	if prefixes := effectiveControllerOwnedMetadataPrefixes(cfg, enabledIntegrations); len(prefixes) > 0 {
		if err := rejectControllerOwnedMetadataDiff("label", meta.Labels, nil, false, prefixes); err != nil {
			return err
		}
		if err := rejectControllerOwnedMetadataDiff("annotation", meta.Annotations, nil, false, prefixes); err != nil {
			return err
		}
	}
	overrideQueue, err := validateTrainJobOverrideQueueLabels(ovScope, meta.Labels, nsInfo, effectiveQueue, isKueueCaller, valOpts.kueueEnabled)
	if err != nil {
		return err
	}
	if meta.Labels[naming.LabelNetworkRDMA] != "" || meta.Annotations[naming.LabelNetworkRDMA] != "" {
		return denyErr(reasonRDMAPolicy, "%s on TrainJob must be set on top-level metadata, not spec.podTemplateOverrides", naming.LabelNetworkRDMA)
	}
	if meta.Labels[naming.LabelInstanceType] != "" {
		return denyErr(reasonSecurityGuard, "%s on TrainJob must be set on top-level metadata, not spec.podTemplateOverrides", naming.LabelInstanceType)
	}
	if !isNonNullJSON(specRaw) {
		return nil
	}
	var ps corev1.PodSpec
	if err := json.Unmarshal(specRaw, &ps); err != nil {
		return fmt.Errorf("unmarshal podTemplateOverrides spec: %w", err)
	}
	if err := validateTenantPodTemplateSpec(&ps, valOpts, cfg); err != nil {
		return err
	}
	var configuredRDMA corev1.ResourceList
	if cfg != nil {
		configuredRDMA = cfg.InstanceTypes.RDMA.Resources
	}
	if err := rejectOptionalUnauthorizedDevices(&ps, configuredRDMA); err != nil {
		return err
	}
	if _, err := alignQueuePriorityAndLabelsWithAllowed(overrideQueue, &ps, false, false, naming.PriorityBatch, valOpts.allowedPriorityClasses); err != nil {
		return err
	}
	return validatePodSecretAndEnvRefs(ctx, metaReader, catReader, apiReader, namespace, &ps, cfg)
}

func validateTrainJobOverrideQueueLabels(
	ovScope string,
	labels map[string]string,
	nsInfo *admissionNamespaceInfo,
	effectiveQueue string,
	isKueueCaller, kueueEnabled bool,
) (string, error) {
	overrideQueue := effectiveQueue
	if !kueueEnabled || isKueueCaller {
		return overrideQueue, nil
	}
	if q := labels[labelKueueQueueName]; q != "" {
		if effectiveQueue != "" && q != effectiveQueue {
			return "", denyErr(reasonQueuePolicy,
				"%s on TrainJob must match top-level queue %q, not %q in %s",
				labelKueueQueueName, effectiveQueue, q, ovScope)
		}
		if nsInfo != nil && nsInfo.queueManaged {
			if err := validateEnabledQueueName(q, nsInfo.enabledQueues); err != nil {
				return "", err
			}
		}
		overrideQueue = q
	}
	if overrideQueue == "" && nsInfo != nil && nsInfo.queueManaged {
		overrideQueue = nsInfo.defaultQueue
	}
	if rawWPC := labels[naming.LabelKueuePriorityClass]; rawWPC != "" {
		if err := validateWorkloadPriorityClassForQueue(overrideQueue, rawWPC); err != nil {
			return "", err
		}
	}
	if raw, exists := labels[naming.LabelKueueMaxExecTimeSeconds]; exists {
		ceilingSecs, _ := nsInfo.maxExecTimeForQueue(overrideQueue)
		if err := validateMaxExecTimeValue(raw, ceilingSecs); err != nil {
			return "", err
		}
	}
	return overrideQueue, nil
}

func collectTrainJobRuntimePatchKueueMeta(specRaw json.RawMessage) map[protectedMetaKey]string {
	if !isNonNullJSON(specRaw) || !bytes.Contains(specRaw, []byte(labelKueuePrefix)) {
		return nil
	}
	var spec struct {
		RuntimePatches []any `json:"runtimePatches,omitempty"`
	}
	if err := json.Unmarshal(specRaw, &spec); err != nil || len(spec.RuntimePatches) == 0 {
		return nil
	}
	var out map[protectedMetaKey]string
	var walk func(v any, curPath string)
	walk = func(v any, curPath string) {
		switch t := v.(type) {
		case map[string]any:
			for _, metaField := range []string{metaKeyLabels, metaKeyAnnotations} {
				kv, ok := t[metaField].(map[string]any)
				if !ok {
					continue
				}
				for k, val := range kv {
					if !strings.HasPrefix(k, labelKueuePrefix) {
						continue
					}
					if sv, isStr := val.(string); isStr {
						if out == nil {
							out = make(map[protectedMetaKey]string, 4)
						}
						out[protectedMetaKey{scope: curPath, metaKind: metaField, key: k}] = sv
					}
				}
			}
			for k, child := range t {
				nextPath := k
				if curPath != "" {
					nextPath = curPath + "." + k
				}
				walk(child, nextPath)
			}
		case []any:
			for i, child := range t {
				walk(child, curPath+"["+strconv.Itoa(i)+"]")
			}
		}
	}
	walk(spec.RuntimePatches, "spec.runtimePatches")
	return out
}

func denyRemovedTrainJobRuntimePatchKueueMeta(oldKueue, seenKueue map[protectedMetaKey]string) error {
	var missing []string
	for k := range oldKueue {
		if _, ok := seenKueue[k]; !ok {
			missing = append(missing, fmt.Sprintf("%s.%s[%q]", k.scope, k.metaKind, k.key))
		}
	}
	if len(missing) == 0 {
		return nil
	}
	slices.Sort(missing)
	return denyErr(reasonKueueTamper, "%s may only be modified by Kueue controllers", missing[0])
}

func validateTrainJobRuntimePatchesSlice(
	ctx context.Context,
	metaReader, catReader, apiReader client.Reader,
	namespace string,
	patches []any,
	effectiveQueue string,
	isKueueCaller bool,
	preservedKueue map[protectedMetaKey]string,
	valOpts tenantPodValidateOpts,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) error {
	secVal := newSecretEnvValidator(metaReader, catReader, apiReader, namespace, cfg)
	var seenKueue map[protectedMetaKey]string
	if !isKueueCaller && len(preservedKueue) > 0 {
		seenKueue = make(map[protectedMetaKey]string, len(preservedKueue))
	}
	var walk func(v any, curPath string) error
	walk = func(v any, curPath string) error {
		switch t := v.(type) {
		case map[string]any:
			if err := validateRuntimePatchMap(ctx, secVal, t, curPath, effectiveQueue, isKueueCaller, preservedKueue, seenKueue, valOpts, cfg, enabledIntegrations); err != nil {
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
	if err := walk(patches, "spec.runtimePatches"); err != nil {
		return err
	}
	if !isKueueCaller && len(preservedKueue) > 0 {
		return denyRemovedTrainJobRuntimePatchKueueMeta(preservedKueue, seenKueue)
	}
	return nil
}

func validateRuntimePatchMap(
	ctx context.Context,
	secVal *secretEnvValidator,
	m map[string]any,
	curPath string,
	effectiveQueue string,
	isKueueCaller bool,
	preservedKueue map[protectedMetaKey]string,
	seenKueue map[protectedMetaKey]string,
	valOpts tenantPodValidateOpts,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) error {
	if err := validateRuntimePatchScalarFields(m, curPath, effectiveQueue, valOpts); err != nil {
		return err
	}
	if err := validateRuntimePatchMetaMaps(m, curPath, isKueueCaller, preservedKueue, seenKueue, valOpts.preservedProtected, cfg, enabledIntegrations); err != nil {
		return err
	}
	return validateRuntimePatchNestedFields(ctx, secVal, m, curPath, valOpts, cfg)
}

func validateRuntimePatchScalarFields(m map[string]any, curPath, effectiveQueue string, valOpts tenantPodValidateOpts) error {
	if err := validateRuntimePatchBoolAndStringScalars(m, curPath); err != nil {
		return err
	}
	if err := validateRuntimePatchIdentityAndOverhead(m, curPath, valOpts.isAgentRunner); err != nil {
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
			if err := validateTenantPriorityClassWithAllowed(prio, valOpts.kueueEnabled, valOpts.allowedPriorityClasses); err != nil {
				return err
			}
			ps := corev1.PodSpec{PriorityClassName: prio}
			if _, err := alignQueuePriorityAndLabelsWithAllowed(effectiveQueue, &ps, false, false, naming.PriorityBatch, valOpts.allowedPriorityClasses); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateRuntimePatchIdentityAndOverhead(m map[string]any, curPath string, isAgentRunner bool) error {
	for _, saKey := range []string{"serviceAccountName", "serviceAccount"} {
		if raw, ok := m[saKey]; ok && raw != nil {
			saName, isStr := raw.(string)
			if !isStr {
				return fmt.Errorf("%s.%s must be a string in TrainJob runtimePatches", curPath, saKey)
			}
			saName = strings.TrimSpace(saName)
			if naming.IsManagedAgentSAName(saName) {
				return fmt.Errorf("%s.%s %q is reserved for trusted platform controllers", curPath, saKey, saName)
			}
			if isAgentRunner && saName != "" && saName != "default" {
				return fmt.Errorf("%s.%s: ws-agent-runner workloads may only use the default ServiceAccount, not %q", curPath, saKey, saName)
			}
		}
	}
	if isAgentRunner {
		if raw, ok := m["automountServiceAccountToken"]; ok && raw != nil {
			if b, isBool := raw.(bool); !isBool || b {
				return fmt.Errorf("%s.automountServiceAccountToken=true is forbidden for ws-agent-runner in TrainJob runtimePatches", curPath)
			}
		}
	}
	if raw, ok := m["overhead"]; ok && raw != nil {
		if om, isMap := raw.(map[string]any); !isMap || len(om) > 0 {
			return fmt.Errorf("%s.overhead is forbidden in TrainJob runtimePatches", curPath)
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

const (
	metaKeyMetadata    = "metadata"
	metaKeySpec        = "spec"
	metaKeyLabels      = "labels"
	metaKeyAnnotations = "annotations"
)

func validateRuntimePatchMetaMaps(
	m map[string]any,
	curPath string,
	isKueueCaller bool,
	preservedKueue map[protectedMetaKey]string,
	seenKueue map[protectedMetaKey]string,
	preserved map[protectedMetaKey]string,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) error {
	for _, metaField := range []string{metaKeyLabels, metaKeyAnnotations} {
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
				if isKueueCaller {
					continue
				}
				if sv, isStr := v.(string); isStr && isPreservedProtected(preservedKueue, curPath, metaField, k, sv) {
					if seenKueue != nil {
						seenKueue[protectedMetaKey{scope: curPath, metaKind: metaField, key: k}] = sv
					}
					continue
				}
				return denyErr(reasonKueueTamper, "%s.%s[%q] is forbidden in TrainJob runtimePatches", curPath, metaField, k)
			}
			if k == naming.LabelNetworkRDMA {
				return denyErr(reasonRDMAPolicy, "%s on TrainJob must be set on top-level metadata, not spec.runtimePatches", naming.LabelNetworkRDMA)
			}
			if metaField == metaKeyLabels && k == naming.LabelInstanceType {
				return denyErr(reasonSecurityGuard, "%s on TrainJob must be set on top-level metadata, not spec.runtimePatches", naming.LabelInstanceType)
			}
			if sv, ok := v.(string); ok {
				strMap[k] = sv
			}
		}
		scope := strings.TrimSuffix(curPath, ".metadata")
		ctrlOwnedPrefixes := effectiveControllerOwnedMetadataPrefixes(cfg, enabledIntegrations)
		if metaField == "labels" {
			if err := rejectProtectedMetadata("TrainJobRuntimePatch", scope, strMap, nil, preserved, cfg, enabledIntegrations); err != nil {
				return err
			}
			if len(ctrlOwnedPrefixes) > 0 {
				if err := rejectControllerOwnedMetadataDiff("label", strMap, nil, false, ctrlOwnedPrefixes); err != nil {
					return err
				}
			}
		} else {
			if err := rejectProtectedMetadata("TrainJobRuntimePatch", scope, nil, strMap, preserved, cfg, enabledIntegrations); err != nil {
				return err
			}
			if len(ctrlOwnedPrefixes) > 0 {
				if err := rejectControllerOwnedMetadataDiff("annotation", strMap, nil, false, ctrlOwnedPrefixes); err != nil {
					return err
				}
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
	cfg *platform.Config,
) error {
	var configuredRDMA corev1.ResourceList
	if cfg != nil {
		configuredRDMA = cfg.InstanceTypes.RDMA.Resources
	}
	for _, resKey := range []string{"resources", fieldResourcesPerNode} {
		if res, found, err := decodeNestedPatchField[corev1.ResourceRequirements](m, resKey, curPath); err != nil {
			return err
		} else if found {
			ps := &corev1.PodSpec{Containers: []corev1.Container{{Name: curPath + "." + resKey, Resources: res}}}
			if err := rejectOptionalUnauthorizedDevices(ps, configuredRDMA); err != nil {
				return err
			}
		}
	}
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
		if err := validateTenantVolumesWithOpts(vols, valOpts.isAgentRunner, cfg); err != nil {
			return err
		}
		if valOpts.isAgentRunner {
			for i := range vols {
				if err := validateAgentRunnerNoSecretVolume(&vols[i]); err != nil {
					return err
				}
			}
		}
		if err := secVal.checkVolumes(ctx, vols); err != nil {
			return err
		}
	}
	if pullSecrets, found, err := decodeNestedPatchField[[]corev1.LocalObjectReference](m, "imagePullSecrets", curPath); err != nil {
		return err
	} else if found {
		if err := secVal.checkImagePullSecrets(pullSecrets); err != nil {
			return err
		}
	}
	if err := validateRuntimePatchSecuritySubfields(m, curPath, cfg); err != nil {
		return err
	}
	return validateRuntimePatchEnvFields(ctx, secVal, m, curPath, cfg)
}

func validateRawSecurityContext(scope string, raw json.RawMessage, cfg *platform.Config) error {
	var csc corev1.SecurityContext
	if err := json.Unmarshal(raw, &csc); err != nil {
		return fmt.Errorf("invalid %s: %w", scope, err)
	}
	if err := validateTenantContainer(&corev1.Container{Name: scope, SecurityContext: &csc}, cfg); err != nil {
		return err
	}
	var psc corev1.PodSecurityContext
	if err := json.Unmarshal(raw, &psc); err != nil {
		return fmt.Errorf("invalid %s: %w", scope, err)
	}
	return validateTenantPodSecurityContext(&psc)
}

func validateRuntimePatchSecuritySubfields(m map[string]any, curPath string, cfg *platform.Config) error {
	if raw, ok := m["securityContext"]; ok && raw != nil {
		b, err := json.Marshal(raw)
		if err != nil {
			return fmt.Errorf("marshal %s.securityContext: %w", curPath, err)
		}
		if err := validateRawSecurityContext(curPath+".securityContext", b, cfg); err != nil {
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
	cfg *platform.Config,
) error {
	if env, found, err := decodeNestedPatchField[[]corev1.EnvVar](m, "env", curPath); err != nil {
		return err
	} else if found {
		for i := range env {
			if isForbiddenAcceleratorEnvVar(env[i], cfg) {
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
