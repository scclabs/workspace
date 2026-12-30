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
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"gomodules.xyz/jsonpatch/v2"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

var (
	allowedRuntimeClasses = []string{
		"",
		runtimeClassNVIDIA,
		"gvisor",
		"kata",
	}
	allowedPriorityClasses = []string{
		"",
		naming.PriorityServing,
		naming.PriorityInteractive,
		naming.PriorityBatch,
		naming.PrioritySpot,
	}
	forbiddenTolerationKeys = []string{
		"node-role.kubernetes.io/control-plane",
		"node-role.kubernetes.io/master",
		"CriticalAddonsOnly",
		naming.TaintNodeWarming,
	}
	labelKueuePrefix       = "kueue.x-k8s.io/"
	allowedDevBoxKueueKeys = []string{
		labelKueueQueueName,
		"kueue.x-k8s.io/priority-class",
		naming.LabelKueueMaxExecTimeSeconds,
	}
	workspacePrefixBytes = []byte("workspace.scclabs.dev/")
)

type lightweightObjectMeta struct {
	Name              string                  `json:"name,omitempty"`
	Namespace         string                  `json:"namespace,omitempty"`
	DeletionTimestamp *metav1.Time            `json:"deletionTimestamp,omitempty"`
	Labels            map[string]string       `json:"labels,omitempty"`
	Annotations       map[string]string       `json:"annotations,omitempty"`
	OwnerReferences   []metav1.OwnerReference `json:"ownerReferences,omitempty"`
}

type workloadEnvelope struct {
	APIVersion string                `json:"apiVersion"`
	Kind       string                `json:"kind"`
	Metadata   lightweightObjectMeta `json:"metadata"`
	Spec       json.RawMessage       `json:"spec,omitempty"`
}

type cronJobMetaState struct {
	hasMeta     bool
	labels      map[string]string
	annotations map[string]string
	origLabels  map[string]string
}

type workloadMutationContext struct {
	operation               admissionv1.Operation
	namespace               string
	env                     *workloadEnvelope
	oldEnv                  *workloadEnvelope
	templates               []extractedTemplate
	oldTemplates            []extractedTemplate
	cronMeta                *cronJobMetaState
	nsInfo                  *admissionNamespaceInfo
	trusted                 bool
	devBoxHelperJob         bool
	allowedController       bool
	isKueueCaller           bool
	protectedExistingMarker bool
	defaultIT               string
	optionalIT              bool
	inferenceEPP            bool
	effectiveQueue          string
	injectQueueDefaults     bool
	valOpts                 tenantPodValidateOpts
	cfg                     *platform.Config
	topRDMA                 bool
	agentOwnerPod           string
	ops                     []jsonpatch.JsonPatchOperation
}

type protectedMetaKey struct {
	scope    string
	metaKind string
	key      string
}

type tenantPodValidateOpts struct {
	kueueEnabled         bool
	allowPoolTolerations bool
	existingPoolTols     []corev1.Toleration
	// isAgentRunner is true when the admission caller is the namespace's managed
	// ws-agent-runner ServiceAccount.
	isAgentRunner bool
	// devBoxOwnerName is set when the admission request is a Pod created by
	// system:serviceaccount:devbox-system:* with a controller DevBox ownerRef,
	// unlocking surgical per-DevBox allowances (own -rootdisk/-docker PVCs,
	// PSS-baseline POSIX capabilities, safe ping_group_range sysctl, managed agent SA).
	devBoxOwnerName string
	// allowOverlayShmEmptyDir permits an unsized Memory emptyDir during pre-mutation
	// validation on DevBox Pods carrying overlay.nri.scclabs.dev/shm-size-percent.*
	// so backfillOverlayShmSizeLimits can populate a positive sizeLimit before final check.
	allowOverlayShmEmptyDir bool
	// allowDevBoxHelperPVC permits devbox-system helper Jobs/Pods (e.g. DevBoxCommit)
	// to mount managed *-rootdisk/*-docker PVCs while enforcing all other tenant Pod guards.
	allowDevBoxHelperPVC bool
	// allowAgentViewSA permits CPU-only helper Deployments/Pods created by controllers in
	// security.agentViewHelperNamespaces to reference strictly ws-agent-view (read-only).
	allowAgentViewSA bool
	// existingPoolTolsByPath scopes preserved workspace.scclabs.dev/* pool tolerations
	// to the exact template path they previously appeared on, preventing cross-podSet
	// toleration smuggling on multi-podSet workloads.
	existingPoolTolsByPath map[string][]corev1.Toleration
	// allowedPriorityClasses optionally restricts tenant Pod PriorityClasses to a
	// Workspace-configured subset of the four platform PriorityClasses.
	allowedPriorityClasses []string
	// devBoxResourcesUnchanged is true on DevBox UPDATE when spec.resources is
	// identical to oldObject so pre-existing objects remain editable.
	devBoxResourcesUnchanged bool
	// preservedProtected holds protected metadata key/value pairs already present
	// in top-level or pod-template metadata of oldObject on UPDATE, so non-trusted
	// controllers such as Kueue can update workloads created by platform controllers
	// without re-adding them.
	preservedProtected map[protectedMetaKey]string
}

// WorkloadMutator injects the Workspace default Kueue queue onto root workloads
// (Job, JobSet, MPIJob, PyTorchJob, TrainJob, DevBox), pre-populates
// InstanceType resources on embedded PodTemplates (or TrainJob
// spec.trainer.resourcesPerNode), and validates multi-node RDMA and PodSpec
// safety constraints on tenant-submitted workloads.
type WorkloadMutator struct {
	Client client.Reader
	// CatalogReader optionally provides a cached client.Reader for low-cardinality
	// catalog lookups (Namespace, InstanceType). Falls back to Client.
	CatalogReader client.Reader
	// MetadataReader optionally provides a zero-RTT PartialObjectMetadata informer cache
	// for Secret and Owner metadata lookups before falling back to Client.
	MetadataReader client.Reader
	// Config optionally provides platform-wide Optional-mode resource guardrails,
	// integration toggles, and security allowlists.
	Config *platformloader.Loader
	// KueueEnabled controls whether default kueue.x-k8s.io/queue-name labels are
	// injected onto root workloads.
	KueueEnabled bool
	// EnabledIntegrations optionally gates optional integrations (e.g. "devbox")
	// to match startup flags / Helm release configuration.
	EnabledIntegrations map[string]bool
	// TrustedSAPrefixes optionally overrides the controller ServiceAccount
	// prefixes exempted from tenant PodSpec privilege checks.
	TrustedSAPrefixes []string
	// IdentityNamespaces lists dedicated identity namespaces (e.g. workspace-accounts,
	// workspace-managers) whose ServiceAccounts must never be treated as system controllers.
	IdentityNamespaces []string
	// SecretCacheEnabled indicates CatalogReader has RBAC and informer caching for managed Secrets.
	SecretCacheEnabled bool

	rsCache ownerVerifyCache
}

func (m *WorkloadMutator) catalogReader() client.Reader {
	return resolveCatalogReader(m.CatalogReader, m.Client)
}

func (m *WorkloadMutator) secretReader() client.Reader {
	return resolveSecretReader(m.SecretCacheEnabled, m.CatalogReader, m.Client)
}

// Handle processes top-level workload CREATE and UPDATE admission requests.
func (m *WorkloadMutator) Handle(ctx context.Context, req admission.Request) admission.Response {
	resp, reason := m.handle(ctx, req)
	observeAdmission(webhookNameWorkload, resp, reason)
	return resp
}

func decodeOldWorkloadEnvelope(
	req admission.Request,
	env *workloadEnvelope,
	origTopLabels map[string]string,
	templates []extractedTemplate,
	cronMeta *cronJobMetaState,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) (*workloadEnvelope, []extractedTemplate, *cronJobMetaState, error) {
	if req.Operation != admissionv1.Update || len(req.OldObject.Raw) == 0 {
		return nil, nil, nil, nil
	}
	if bytes.Equal(req.Object.Raw, req.OldObject.Raw) {
		oldEnvCopy := *env
		oldEnvCopy.Metadata.Labels = origTopLabels
		var oldCronMeta *cronJobMetaState
		if cronMeta != nil {
			oldCronCopy := cronJobMetaState{
				hasMeta:     cronMeta.hasMeta,
				labels:      cronMeta.origLabels,
				annotations: cronMeta.annotations,
			}
			oldCronMeta = &oldCronCopy
		}
		return &oldEnvCopy, templates, oldCronMeta, nil
	}
	oldEnv := &workloadEnvelope{}
	if err := json.Unmarshal(req.OldObject.Raw, oldEnv); err != nil {
		return nil, nil, nil, fmt.Errorf("decode oldObject: %w", err)
	}
	var oldTemplates []extractedTemplate
	var err error
	if oldEnv.Kind == env.Kind && bytes.Equal(oldEnv.Spec, env.Spec) {
		oldTemplates = templates
	} else {
		oldTemplates, err = extractWorkloadTemplates(oldEnv.Kind, oldEnv.Spec, cfg, enabledIntegrations, true)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("decode oldObject templates: %w", err)
		}
	}
	var oldCronMeta *cronJobMetaState
	if oldEnv.Kind == kindCronJob {
		oldCronMeta = extractCronJobMeta(oldEnv.Spec)
	}
	return oldEnv, oldTemplates, oldCronMeta, nil
}

func (m *WorkloadMutator) validateMultinodeRDMAIfRequired(
	req admission.Request,
	env *workloadEnvelope,
	hasParent, anyRDMA bool,
	cfg *platform.Config,
) error {
	if (hasParent && env.Kind != kindJobSet) || !anyRDMA || isTemplateOnlyKind(env.Kind) {
		return nil
	}
	if req.Operation == admissionv1.Update && isServingWorkloadKind(env.Kind) && envReplicasZero(env.Spec) {
		return nil
	}
	return validateMultinodeRDMAFromEnvelope(env, cfg, m.EnabledIntegrations)
}

func (m *WorkloadMutator) handle(ctx context.Context, req admission.Request) (admission.Response, string) {
	if req.SubResource == "scale" {
		return m.handleScaleSubresource(ctx, req)
	}
	var env workloadEnvelope
	if err := json.Unmarshal(req.Object.Raw, &env); err != nil {
		return admission.Errored(http.StatusBadRequest, err), reasonInvalidRequest
	}
	if isDeletingFinalizerOnlyUpdate(req, &env) {
		return admission.Allowed("finalizer-only update on deleting workload is exempt"), reasonExempt
	}

	nsName := req.Namespace
	if nsName == "" {
		nsName = env.Metadata.Namespace
	}
	cfg, cfgErr := loadPlatformConfig(ctx, m.Config)
	if cfgErr != nil {
		return admission.Errored(http.StatusInternalServerError, cfgErr), reasonInternalError
	}
	nsInfo, skip, err := lookupNamespaceAdmission(ctx, m.catalogReader(), nsName, cfg)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err), reasonInternalError
	}
	if skip {
		return admission.Allowed("namespace is not a managed workspace workload namespace"), reasonNotManaged
	}

	templates, err := extractWorkloadTemplates(env.Kind, env.Spec, cfg, m.EnabledIntegrations, false)
	if err != nil {
		return admission.Errored(http.StatusBadRequest, err), reasonInvalidRequest
	}

	var cronMeta *cronJobMetaState
	if env.Kind == kindCronJob {
		cronMeta = extractCronJobMeta(env.Spec)
	}

	origTopLabels := maps.Clone(env.Metadata.Labels)

	oldEnv, oldTemplates, oldCronMeta, err := decodeOldWorkloadEnvelope(
		req, &env, origTopLabels, templates, cronMeta, cfg, m.EnabledIntegrations,
	)
	if err != nil {
		return admission.Errored(http.StatusBadRequest, err), reasonInvalidRequest
	}

	trusted := isTrustedCallerForConfig(req.UserInfo.Username, m.TrustedSAPrefixes, cfg, m.EnabledIntegrations) ||
		m.isVerifiedTrustedReplicaSet(ctx, nsName, req.UserInfo.Username, &env)
	devBoxHelperJob := !trusted && isDevBoxHelperJob(&env, templates, req.UserInfo.Username, cfg, m.EnabledIntegrations)
	allowedController := isAllowedControllerCaller(req.UserInfo.Username, nsName, m.IdentityNamespaces, cfg)
	isKueueCaller := strings.HasPrefix(req.UserInfo.Username, "system:serviceaccount:kueue-system:")
	agentRunner, agentOwnerPod := stampWorkloadAgentOwner(req, &env, cronMeta, nsName, trusted)
	if agentRunner {
		if denyMsg := validateAgentRunnerWorkload(req, &env, oldEnv, templates, cronMeta, cfg); denyMsg != "" {
			return admission.Denied(denyMsg), reasonSecurityGuard
		}
	}

	protectedExistingMarker, denyMsg, reason := m.validateIncomingWorkload(
		req, &env, oldEnv, templates, oldTemplates, cronMeta, oldCronMeta, trusted, devBoxHelperJob, allowedController, isKueueCaller, cfg,
	)
	if denyMsg != "" {
		return admission.Denied(denyMsg), reason
	}

	hasParent := hasParentWorkloadOwner(env.Metadata.OwnerReferences)
	effectiveQueue, injectQueueDefaults, qErr := m.prepareTopLevelQueue(
		req, &env, oldEnv, templates, cronMeta, oldCronMeta, nsInfo, hasParent, trusted || devBoxHelperJob, isKueueCaller, agentRunner, cfg,
	)
	if qErr != nil {
		return admission.Denied(qErr.Error()), denyReason(qErr, reasonMaxExecTime)
	}

	m.inheritTrainJobParentMetadata(ctx, &env, nsName, allowedController)

	inferenceEPP := isInferenceEPPWorkload(&env, templates, req.UserInfo.Username, allowedController, cfg, m.EnabledIntegrations)
	agentViewHelper := isAgentViewHelperWorkload(&env, templates, req.UserInfo.Username, nsName, allowedController, cfg)
	cpuOnlyHelper := inferenceEPP || agentViewHelper
	defaultIT := nsInfo.defaultInstanceType
	optionalIT := isOptionalInstanceType(nsInfo, cfg)
	if cpuOnlyHelper {
		defaultIT = ""
		optionalIT = true
	}

	valOpts := m.buildWorkloadValidateOpts(&env, oldEnv, oldTemplates, oldCronMeta, nsInfo, allowedController, isKueueCaller, agentRunner, cfg)
	if agentViewHelper {
		valOpts.allowAgentViewSA = true
	}
	wctx := &workloadMutationContext{
		operation:               req.Operation,
		namespace:               nsName,
		env:                     &env,
		oldEnv:                  oldEnv,
		templates:               templates,
		oldTemplates:            oldTemplates,
		cronMeta:                cronMeta,
		nsInfo:                  nsInfo,
		trusted:                 trusted,
		devBoxHelperJob:         devBoxHelperJob,
		allowedController:       allowedController,
		isKueueCaller:           isKueueCaller,
		protectedExistingMarker: protectedExistingMarker,
		defaultIT:               defaultIT,
		optionalIT:              optionalIT,
		inferenceEPP:            cpuOnlyHelper,
		effectiveQueue:          effectiveQueue,
		injectQueueDefaults:     injectQueueDefaults,
		valOpts:                 valOpts,
		cfg:                     cfg,
		agentOwnerPod:           agentOwnerPod,
	}

	_, anyRDMA, err := m.applyWorkloadInstanceType(ctx, wctx)
	if err != nil {
		return admission.Denied(err.Error()), denyReason(err, reasonSecurityGuard)
	}

	if err := m.validateMultinodeRDMAIfRequired(req, &env, hasParent, anyRDMA, cfg); err != nil {
		return admission.Denied(err.Error()), reasonRDMAPolicy
	}

	if req.Operation == admissionv1.Create {
		wctx.ops = append(wctx.ops, injectDefaultJobTTL(&env, nsInfo)...)
	}

	diffStringMap(&wctx.ops, "/metadata/labels", origTopLabels, env.Metadata.Labels)
	if cronMeta != nil {
		diffTemplateMetadata(&wctx.ops, "/spec/jobTemplate", cronMeta.hasMeta, cronMeta.origLabels, cronMeta.labels, nil, nil)
	}

	if len(wctx.ops) == 0 {
		return admission.Allowed("no workload mutation needed"), reasonOK
	}
	return patchedResponse(wctx.ops), reasonOK
}

func isDeletingFinalizerOnlyUpdate(req admission.Request, env *workloadEnvelope) bool {
	if env.Metadata.DeletionTimestamp == nil || req.Operation != admissionv1.Update || len(req.OldObject.Raw) == 0 {
		return false
	}
	var oldEnvCheck workloadEnvelope
	if err := json.Unmarshal(req.OldObject.Raw, &oldEnvCheck); err != nil {
		return false
	}
	return bytes.Equal(bytes.TrimSpace(oldEnvCheck.Spec), bytes.TrimSpace(env.Spec)) &&
		maps.Equal(oldEnvCheck.Metadata.Labels, env.Metadata.Labels) &&
		maps.Equal(oldEnvCheck.Metadata.Annotations, env.Metadata.Annotations) &&
		equality.Semantic.DeepEqual(oldEnvCheck.Metadata.OwnerReferences, env.Metadata.OwnerReferences)
}

// handleScaleSubresource enforces S7 multi-node RDMA protection on */scale UPDATE
// requests (e.g. kubectl scale --replicas=1 on a 2-replica RDMA Deployment/StatefulSet).
func (m *WorkloadMutator) handleScaleSubresource(ctx context.Context, req admission.Request) (admission.Response, string) {
	if req.Operation != admissionv1.Update {
		return admission.Allowed("scale subresource mutation only checks update"), reasonOK
	}
	var scale struct {
		Metadata struct {
			Name      string `json:"name,omitempty"`
			Namespace string `json:"namespace,omitempty"`
		} `json:"metadata"`
		Spec struct {
			Replicas int32 `json:"replicas"`
		} `json:"spec"`
	}
	if err := json.Unmarshal(req.Object.Raw, &scale); err != nil {
		return admission.Errored(http.StatusBadRequest, err), reasonInvalidRequest
	}
	nsName := req.Namespace
	if nsName == "" {
		nsName = scale.Metadata.Namespace
	}
	objName := req.Name
	if objName == "" {
		objName = scale.Metadata.Name
	}
	cfg, cfgErr := loadPlatformConfig(ctx, m.Config)
	if cfgErr != nil {
		return admission.Errored(http.StatusInternalServerError, cfgErr), reasonInternalError
	}
	if isTrustedCallerForConfig(req.UserInfo.Username, m.TrustedSAPrefixes, cfg, m.EnabledIntegrations) {
		return admission.Allowed("trusted caller scale allowed"), reasonExempt
	}
	_, skip, err := lookupNamespaceAdmission(ctx, m.catalogReader(), nsName, cfg)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err), reasonInternalError
	}
	if skip || m.Client == nil || objName == "" {
		return admission.Allowed("scale allowed"), reasonOK
	}

	gvk, ok := scaleTargetGVK(req.Resource)
	if !ok {
		return admission.Allowed("scale target kind does not require RDMA validation"), reasonOK
	}
	parent := &unstructured.Unstructured{}
	parent.SetGroupVersionKind(gvk)
	if err := m.Client.Get(ctx, types.NamespacedName{Namespace: nsName, Name: objName}, parent); err != nil {
		if apierrors.IsNotFound(err) {
			return admission.Allowed("scale target not found"), reasonOK
		}
		return admission.Errored(http.StatusInternalServerError, err), reasonInternalError
	}
	// SEC-07: Enforce protected workload immutability on */scale BEFORE allowing
	// replicas==0 or replicas>=2 so non-trusted tenants cannot DoS or bypass Kueue
	// quotas on platform-owned trusted-workload, helper, or controller-owned child workloads.
	allowedController := isAllowedControllerCaller(req.UserInfo.Username, nsName, m.IdentityNamespaces, cfg)
	if denyMsg := m.checkScaleTargetProtected(parent, gvk.Kind, allowedController, cfg); denyMsg != "" {
		return admission.Denied(denyMsg), reasonSecurityGuard
	}
	if isAgentRunnerCaller(req.UserInfo.Username, nsName) {
		if denyMsg := checkAgentScaleGuard(parent, scale.Spec.Replicas, callerPodNameFromUserExtra(req.UserInfo.Extra), cfg); denyMsg != "" {
			return admission.Denied(denyMsg), reasonSecurityGuard
		}
	}
	if scale.Spec.Replicas == 0 || scale.Spec.Replicas >= 2 {
		return admission.Allowed("scale replicas allowed"), reasonOK
	}
	// Only enforce multi-node RDMA check if the workload actually declares RDMA
	// (independent of its current spec.replicas so 2 -> 0 -> 1 scale cannot bypass).
	if !workloadDeclaresRDMA(parent, parent.GetLabels(), parent.GetAnnotations()) {
		return admission.Allowed("non-RDMA workload scale allowed"), reasonOK
	}
	if err := unstructured.SetNestedField(parent.Object, int64(scale.Spec.Replicas), "spec", "replicas"); err != nil {
		return admission.Errored(http.StatusInternalServerError, err), reasonInternalError
	}
	if err := validateMultinodeRDMAWorkload(parent); err != nil {
		return admission.Denied(err.Error()), reasonRDMAPolicy
	}
	return admission.Allowed("multi-node RDMA scale allowed"), reasonOK
}

func (m *WorkloadMutator) checkScaleTargetProtected(
	parent *unstructured.Unstructured,
	kind string,
	allowedController bool,
	cfg *platform.Config,
) string {
	ctrlOwnedPrefixes := effectiveControllerOwnedMetadataPrefixes(cfg, m.EnabledIntegrations)
	kfEnabled := isKubeflowEnabled(cfg, m.EnabledIntegrations)
	if !allowedController {
		if ref := controllerOwnerRef(parent.GetOwnerReferences()); ref != nil {
			if matchesAnyPrefix(ref.APIVersion, ctrlOwnedPrefixes) != "" {
				return fmt.Sprintf("cannot scale protected %s-owned workload via /scale subresource", ref.Kind)
			}
			if kfEnabled && strings.HasPrefix(ref.APIVersion, trainerAPIVersionPrefix) {
				return fmt.Sprintf("cannot scale protected %s-owned workload via /scale subresource", ref.Kind)
			}
		}
	}
	checkMeta := func(labels, anns map[string]string) string {
		if anns[naming.AnnotationTrustedWorkload] == valueTrue {
			return "cannot scale protected trusted-workload via /scale subresource"
		}
		if helperKey, isHelper := helperRoleLabelKey(labels, cfg, m.EnabledIntegrations); isHelper {
			return fmt.Sprintf("cannot scale protected %s=helper workload via /scale subresource", helperKey)
		}
		if !allowedController && len(ctrlOwnedPrefixes) > 0 {
			if p := hasAnyPrefixKey(labels, ctrlOwnedPrefixes); p != "" {
				return fmt.Sprintf("cannot scale protected %s* workload via /scale subresource", p)
			}
			if p := hasAnyPrefixKey(anns, ctrlOwnedPrefixes); p != "" {
				return fmt.Sprintf("cannot scale protected %s* workload via /scale subresource", p)
			}
		}
		return ""
	}
	if msg := checkMeta(parent.GetLabels(), parent.GetAnnotations()); msg != "" {
		return msg
	}
	metaPaths := [][]string{{metaKeySpec, "template", metaKeyMetadata}}
	if kind == kindLeaderWorkerSet {
		metaPaths = append(metaPaths,
			[]string{metaKeySpec, "leaderWorkerTemplate", "leaderTemplate", metaKeyMetadata},
			[]string{metaKeySpec, "leaderWorkerTemplate", "workerTemplate", metaKeyMetadata},
		)
	}
	for _, p := range metaPaths {
		labels := stringMapAt(parent.Object, append(slices.Clone(p), metaKeyLabels)...)
		anns := stringMapAt(parent.Object, append(slices.Clone(p), metaKeyAnnotations)...)
		if msg := checkMeta(labels, anns); msg != "" {
			return msg
		}
	}
	return ""
}

func scaleTargetGVK(res metav1.GroupVersionResource) (schema.GroupVersionKind, bool) {
	switch res.Resource {
	case "deployments":
		return schema.GroupVersionKind{Group: res.Group, Version: res.Version, Kind: kindDeployment}, true
	case "replicasets":
		return schema.GroupVersionKind{Group: res.Group, Version: res.Version, Kind: kindReplicaSet}, true
	case "statefulsets":
		return schema.GroupVersionKind{Group: res.Group, Version: res.Version, Kind: kindStatefulSet}, true
	case "leaderworkersets":
		return schema.GroupVersionKind{Group: res.Group, Version: res.Version, Kind: kindLeaderWorkerSet}, true
	default:
		return schema.GroupVersionKind{}, false
	}
}

func extractCronJobMeta(specRaw json.RawMessage) *cronJobMetaState {
	state := &cronJobMetaState{}
	if !isNonNullJSON(specRaw) {
		return state
	}
	var spec struct {
		JobTemplate struct {
			Metadata json.RawMessage `json:"metadata,omitempty"`
		} `json:"jobTemplate"`
	}
	if err := json.Unmarshal(specRaw, &spec); err != nil {
		return state
	}
	state.hasMeta = isNonNullJSON(spec.JobTemplate.Metadata)
	if !state.hasMeta {
		return state
	}
	var meta rawTemplateMeta
	if err := json.Unmarshal(spec.JobTemplate.Metadata, &meta); err != nil {
		return state
	}
	state.labels = meta.Labels
	state.annotations = meta.Annotations
	state.origLabels = maps.Clone(meta.Labels)
	return state
}

func isDevBoxHelperJob(
	env *workloadEnvelope,
	templates []extractedTemplate,
	username string,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) bool {
	if !isDevBoxEnabled(cfg, enabledIntegrations) || !isDevBoxCaller(username) || env == nil || env.Kind != kindJob {
		return false
	}
	if env.Metadata.Labels[labelWorkloadRole] == workloadRoleHelper {
		return true
	}
	for i := range templates {
		if templates[i].labels[labelWorkloadRole] == workloadRoleHelper {
			return true
		}
	}
	return false
}

func (m *WorkloadMutator) validateIncomingWorkload(
	req admission.Request,
	env, oldEnv *workloadEnvelope,
	templates, oldTemplates []extractedTemplate,
	cronMeta, oldCronMeta *cronJobMetaState,
	trusted, devBoxHelperJob, allowedController, isKueueCaller bool,
	cfg *platform.Config,
) (protectedExistingMarker bool, denyMsg string, reason string) {
	if trusted {
		return false, "", ""
	}
	if req.Operation == admissionv1.Create {
		if ref := controllerOwnerRef(env.Metadata.OwnerReferences); ref != nil && !allowedController {
			return false, fmt.Sprintf("controller ownerReference %s/%s cannot be set on workloads by tenant callers", ref.Kind, ref.Name), reasonSecurityGuard
		}
	}
	if req.Operation == admissionv1.Update {
		var oldRefs []metav1.OwnerReference
		if oldEnv != nil {
			oldRefs = oldEnv.Metadata.OwnerReferences
		}
		if ref := addedOrModifiedControllerOwnerRef(oldRefs, env.Metadata.OwnerReferences); ref != nil && !allowedController {
			return false, fmt.Sprintf("controller ownerReference %s/%s cannot be added or modified on workloads by tenant callers", ref.Kind, ref.Name), reasonSecurityGuard
		}
	}
	if req.Operation == admissionv1.Update && oldEnv != nil {
		markerFound, err := validateProtectedTrustedOrHelperUpdate(
			env, oldEnv, oldTemplates, oldCronMeta, devBoxHelperJob, allowedController, isKueueCaller, cfg, m.EnabledIntegrations,
		)
		if err != nil {
			return false, err.Error(), reasonSecurityGuard
		}
		protectedExistingMarker = markerFound
	}
	if env.Kind == kindStatefulSet {
		if vctErr := validateStatefulSetVolumeClaimTemplates(env.Spec, cfg); vctErr != nil {
			return false, vctErr.Error(), reasonSecurityGuard
		}
	}
	if !allowedController || !hasKueueSuspendedParent(env.Metadata.OwnerReferences) {
		if kErr := rejectKueueManagedTamperEnv(req, env, oldEnv, templates, oldTemplates, cronMeta, oldCronMeta, req.UserInfo.Username); kErr != nil {
			return false, kErr.Error(), reasonKueueTamper
		}
	}
	if !isKueueCaller && (!allowedController || !hasParentWorkloadOwner(env.Metadata.OwnerReferences)) {
		if qcErr := rejectQueueClassTamperEnv(req, env, oldEnv, templates, oldTemplates, cronMeta, oldCronMeta); qcErr != nil {
			return false, qcErr.Error(), reasonSecurityGuard
		}
	}
	if !allowedController {
		lwsAllowed := m.KueueEnabled && isLWSEnabled(cfg, m.EnabledIntegrations) && env.Kind == kindLeaderWorkerSet
		if sErr := rejectKueueSuspendingParentTamper(req.Operation == admissionv1.Update, lwsAllowed, env, oldEnv, templates, oldTemplates, cronMeta, oldCronMeta); sErr != nil {
			return false, sErr.Error(), reasonKueueTamper
		}
	}
	if ctrlOwnedPrefixes := effectiveControllerOwnedMetadataPrefixes(cfg, m.EnabledIntegrations); len(ctrlOwnedPrefixes) > 0 {
		if iErr := validateControllerOwnedWorkloadMetadata(
			req.Operation == admissionv1.Update, env, oldEnv, templates, oldTemplates, cronMeta, oldCronMeta,
			allowedController, ctrlOwnedPrefixes,
		); iErr != nil {
			return false, iErr.Error(), reasonSecurityGuard
		}
	}
	if a := lookupWorkloadAdapter(env.Kind, cfg, m.EnabledIntegrations); a != nil && a.validateIncoming != nil {
		if aErr := a.validateIncoming(req, env, oldEnv, req.UserInfo.Username); aErr != nil {
			return false, aErr.Error(), reasonKueueTamper
		}
	}
	return protectedExistingMarker, "", ""
}

// validateProtectedTrustedOrHelperUpdate closes confused-deputy UPDATE bypasses
// (C-3): if an existing workload carries trusted-workload="true" or
// devbox.scclabs.dev/workload-role="helper", non-trusted callers may ONLY update
// non-template metadata or suspend/replicas (never spec.template, Job
// parallelism/completions, or any other spec field).
func validateProtectedTrustedOrHelperUpdate(
	env, oldEnv *workloadEnvelope,
	oldTemplates []extractedTemplate,
	oldCronMeta *cronJobMetaState,
	devBoxHelperJob, allowedController, isKueueCaller bool,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) (bool, error) {
	marker := findProtectedWorkloadMarker(oldEnv, oldTemplates, oldCronMeta, devBoxHelperJob, allowedController, cfg, enabledIntegrations)
	if marker == "" {
		return false, nil
	}
	if bytes.Equal(bytes.TrimSpace(oldEnv.Spec), bytes.TrimSpace(env.Spec)) {
		return true, nil
	}
	var oldSpecMap, newSpecMap map[string]any
	if isNonNullJSON(oldEnv.Spec) {
		if err := json.Unmarshal(oldEnv.Spec, &oldSpecMap); err != nil {
			return true, fmt.Errorf("cannot verify spec immutability for workload carrying %s: %w", marker, err)
		}
	}
	if isNonNullJSON(env.Spec) {
		if err := json.Unmarshal(env.Spec, &newSpecMap); err != nil {
			return true, fmt.Errorf("cannot verify spec immutability for workload carrying %s: %w", marker, err)
		}
	}
	stripAllowedProtectedUpdateSpecFields(oldSpecMap, isKueueCaller)
	stripAllowedProtectedUpdateSpecFields(newSpecMap, isKueueCaller)
	if !equality.Semantic.DeepEqual(oldSpecMap, newSpecMap) {
		return true, fmt.Errorf("cannot modify spec of workload carrying %s as a non-trusted caller", marker)
	}
	return true, nil
}

func findMetadataProtectedMarker(
	labels, annotations map[string]string,
	allowDevBoxHelper bool,
	ctrlOwnedPrefixes []string,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) string {
	if annotations[naming.AnnotationTrustedWorkload] == valueTrue {
		return naming.AnnotationTrustedWorkload
	}
	if helperKey, ok := helperRoleLabelKey(labels, cfg, enabledIntegrations); ok &&
		(!allowDevBoxHelper || helperKey != labelWorkloadRole) {
		return helperKey + "=" + workloadRoleHelper
	}
	if len(ctrlOwnedPrefixes) > 0 {
		if p := hasAnyPrefixKey(labels, ctrlOwnedPrefixes); p != "" {
			return p + "*"
		}
		if p := hasAnyPrefixKey(annotations, ctrlOwnedPrefixes); p != "" {
			return p + "*"
		}
	}
	return ""
}

func findProtectedWorkloadMarker(
	oldEnv *workloadEnvelope,
	oldTemplates []extractedTemplate,
	oldCronMeta *cronJobMetaState,
	devBoxHelperJob, allowedController bool,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) string {
	if oldEnv == nil {
		return ""
	}
	var ctrlOwnedPrefixes []string
	if !allowedController {
		ctrlOwnedPrefixes = effectiveControllerOwnedMetadataPrefixes(cfg, enabledIntegrations)
	}
	if m := findMetadataProtectedMarker(oldEnv.Metadata.Labels, oldEnv.Metadata.Annotations, devBoxHelperJob, ctrlOwnedPrefixes, cfg, enabledIntegrations); m != "" {
		return m
	}
	kfGuard := !allowedController && isKubeflowEnabled(cfg, enabledIntegrations)
	if ref := controllerOwnerRef(oldEnv.Metadata.OwnerReferences); ref != nil {
		if matchesAnyPrefix(ref.APIVersion, ctrlOwnedPrefixes) != "" {
			return "controller ownerReference " + ref.APIVersion + "/" + ref.Kind
		}
		if kfGuard && strings.HasPrefix(ref.APIVersion, trainerAPIVersionPrefix) {
			return "controller ownerReference " + ref.APIVersion + "/" + ref.Kind
		}
	}
	if oldCronMeta != nil {
		if m := findMetadataProtectedMarker(oldCronMeta.labels, oldCronMeta.annotations, false, ctrlOwnedPrefixes, cfg, enabledIntegrations); m != "" {
			return m
		}
	}
	for i := range oldTemplates {
		if m := findMetadataProtectedMarker(oldTemplates[i].parentLabels, oldTemplates[i].parentAnnotations, false, ctrlOwnedPrefixes, cfg, enabledIntegrations); m != "" {
			return m
		}
		if m := findMetadataProtectedMarker(oldTemplates[i].labels, oldTemplates[i].annotations, devBoxHelperJob, ctrlOwnedPrefixes, cfg, enabledIntegrations); m != "" {
			return m
		}
	}
	return ""
}

func stripAllowedProtectedUpdateSpecFields(specMap map[string]any, isKueueCaller bool) {
	if len(specMap) == 0 {
		return
	}
	// SEC-17: Never strip spec.replicas for non-trusted tenant callers on trusted-workload objects,
	// preventing unbounded scaling outside Kueue quotas. Restrict suspend toggles to Kueue controllers
	// so tenants cannot DoS or unsuspend platform-owned helper/trusted workloads.
	if isKueueCaller {
		delete(specMap, "suspend")
		if rp, ok := specMap["runPolicy"].(map[string]any); ok {
			delete(rp, "suspend")
			if len(rp) == 0 {
				delete(specMap, "runPolicy")
			}
		}
		// Kueue controllers inject scheduling placement fields (nodeSelector,
		// tolerations, schedulingGates, priorityClassName, affinity, and pod
		// template labels/annotations) when unsuspending admitted helper Jobs while
		// leaving containers, volumes, and security contexts completely unchanged.
		stripKueueSchedulingFields(specMap["template"])
	}
}

func stripKueueSchedulingFields(tmplRaw any) {
	tmpl, ok := tmplRaw.(map[string]any)
	if !ok {
		return
	}
	if meta, ok := tmpl["metadata"].(map[string]any); ok {
		delete(meta, metaKeyLabels)
		delete(meta, "annotations")
		if len(meta) == 0 {
			delete(tmpl, "metadata")
		}
	}
	if podSpec, ok := tmpl["spec"].(map[string]any); ok {
		delete(podSpec, "nodeSelector")
		delete(podSpec, "tolerations")
		delete(podSpec, "schedulingGates")
		delete(podSpec, "priorityClassName")
		delete(podSpec, "affinity")
	}
}

func (m *WorkloadMutator) buildWorkloadValidateOpts(
	env, oldEnv *workloadEnvelope,
	oldTemplates []extractedTemplate,
	oldCronMeta *cronJobMetaState,
	nsInfo *admissionNamespaceInfo,
	allowedController, isKueueCaller, isAgentRunner bool,
	cfg *platform.Config,
) tenantPodValidateOpts {
	valOpts := tenantPodValidateOpts{
		kueueEnabled:         m.KueueEnabled,
		allowPoolTolerations: m.KueueEnabled && (isKueueCaller || (allowedController && hasKueueSuspendedParent(env.Metadata.OwnerReferences))),
		isAgentRunner:        isAgentRunner,
	}
	if nsInfo != nil && len(nsInfo.allowedPriorityClasses) > 0 {
		valOpts.allowedPriorityClasses = nsInfo.allowedPriorityClasses
	}
	if oldEnv != nil {
		valOpts.existingPoolTols, valOpts.existingPoolTolsByPath = collectExistingPoolTolerationsEnv(oldEnv, oldTemplates)
		valOpts.preservedProtected = collectPreservedProtectedMetadataEnv(oldEnv, oldTemplates, oldCronMeta, cfg, m.EnabledIntegrations)
		if env.Kind == kindDevBox && isDevBoxEnabled(cfg, m.EnabledIntegrations) {
			valOpts.devBoxResourcesUnchanged = devBoxResourcesUnchangedRaw(oldEnv.Spec, env.Spec)
		}
	}
	return valOpts
}

func (m *WorkloadMutator) prepareTopLevelQueue(
	req admission.Request,
	env, oldEnv *workloadEnvelope,
	templates []extractedTemplate,
	cronMeta, oldCronMeta *cronJobMetaState,
	nsInfo *admissionNamespaceInfo,
	hasParent, trusted, isKueueCaller, agentRunner bool,
	cfg *platform.Config,
) (string, bool, error) {
	if !m.KueueEnabled || nsInfo == nil || !nsInfo.queueManaged || hasParent || isTemplateOnlyKind(env.Kind) {
		return "", false, nil
	}
	defaultQ := nsInfo.defaultQueue
	if agentRunner {
		defaultQ = nsInfo.agentDefaultQueue()
	}
	if err := m.maybeInjectTopLevelQueue(env, templates, cronMeta, defaultQ, hasParent, trusted, cfg); err != nil {
		return "", false, err
	}
	effectiveQueue := workloadEffectiveQueueEnv(env, cronMeta)
	if !trusted && !isKueueCaller && len(nsInfo.enabledQueues) > 0 {
		queueUnchanged := req.Operation == admissionv1.Update && oldEnv != nil &&
			workloadEffectiveQueueEnv(oldEnv, oldCronMeta) == effectiveQueue
		if !queueUnchanged {
			if err := validateEnabledQueueName(effectiveQueue, nsInfo.enabledQueues); err != nil {
				return "", false, err
			}
		}
		if env.Kind == kindCronJob && cronMeta != nil {
			if topQ := strings.TrimSpace(env.Metadata.Labels[labelKueueQueueName]); topQ != "" && topQ != effectiveQueue {
				if err := validateEnabledQueueName(topQ, nsInfo.enabledQueues); err != nil {
					return "", false, err
				}
			}
		}
	}
	// BUG-26: Re-inject queue priority defaults when cleared to "" on non-trusted
	// UPDATE for mutable workload kinds (never mutate immutable Job spec.template).
	injectQueueDefaults := effectiveQueue != "" && (req.Operation != admissionv1.Update || (!trusted && !isKueueCaller && env.Kind != kindJob))
	if err := m.applyWorkloadPriorityClass(
		req, env, cronMeta, effectiveQueue, trusted, isKueueCaller, cfg,
	); err != nil {
		return "", false, err
	}
	if err := m.applyWorkloadMaxExecTime(
		req, env, oldEnv, cronMeta, oldCronMeta, nsInfo, effectiveQueue, hasParent, trusted, isKueueCaller, cfg,
	); err != nil {
		return "", false, err
	}
	return effectiveQueue, injectQueueDefaults, nil
}

func (m *WorkloadMutator) applyWorkloadPriorityClass(
	req admission.Request,
	env *workloadEnvelope,
	cronMeta *cronJobMetaState,
	effectiveQueue string,
	trusted, isKueueCaller bool,
	cfg *platform.Config,
) error {
	_, isHelper := helperRoleLabelKey(env.Metadata.Labels, cfg, m.EnabledIntegrations)
	if trusted && (isHelper || isServingWorkloadKind(env.Kind)) {
		return nil
	}
	enforceTenant := !trusted && !isKueueCaller
	if enforceTenant {
		if topWPC := env.Metadata.Labels[naming.LabelKueuePriorityClass]; topWPC != "" {
			if err := validateWorkloadPriorityClassForQueue(effectiveQueue, topWPC); err != nil {
				return err
			}
		}
		if env.Kind == kindCronJob && cronMeta != nil {
			if jobWPC := cronMeta.labels[naming.LabelKueuePriorityClass]; jobWPC != "" {
				if err := validateWorkloadPriorityClassForQueue(effectiveQueue, jobWPC); err != nil {
					return err
				}
			}
		}
	}
	wantWPC := defaultWorkloadPriorityClassForQueue(effectiveQueue)
	if wantWPC == "" {
		return nil
	}
	if env.Metadata.Labels[naming.LabelKueuePriorityClass] == "" && (req.Operation != admissionv1.Update || enforceTenant) {
		if env.Metadata.Labels == nil {
			env.Metadata.Labels = map[string]string{}
		}
		env.Metadata.Labels[naming.LabelKueuePriorityClass] = wantWPC
	}
	if env.Kind == kindCronJob && cronMeta != nil && cronMeta.labels[naming.LabelKueuePriorityClass] == "" &&
		(req.Operation != admissionv1.Update || enforceTenant) {
		if cronMeta.labels == nil {
			cronMeta.labels = map[string]string{}
		}
		cronMeta.labels[naming.LabelKueuePriorityClass] = wantWPC
	}
	return nil
}

func (m *WorkloadMutator) applyWorkloadMaxExecTime(
	req admission.Request,
	env, oldEnv *workloadEnvelope,
	cronMeta, oldCronMeta *cronJobMetaState,
	nsInfo *admissionNamespaceInfo,
	effectiveQueue string,
	hasParent, trusted, isKueueCaller bool,
	cfg *platform.Config,
) error {
	if !m.KueueEnabled || hasParent || isTemplateOnlyKind(env.Kind) {
		return nil
	}
	_, isHelper := helperRoleLabelKey(env.Metadata.Labels, cfg, m.EnabledIntegrations)
	if trusted && (isHelper || isServingWorkloadKind(env.Kind)) {
		return nil
	}
	ceilingSecs, ceilingStr := nsInfo.maxExecTimeForQueue(effectiveQueue)
	enforceTenant := !trusted && !isKueueCaller
	skipDefault := (isServingWorkloadKind(env.Kind) || env.Kind == kindLeaderWorkerSet) && effectiveQueue != naming.SpotQueueName
	if req.Operation == admissionv1.Update {
		if !enforceTenant {
			return nil
		}
		if skipDefault {
			if topVal, hasTop := env.Metadata.Labels[naming.LabelKueueMaxExecTimeSeconds]; hasTop {
				return validateMaxExecTimeValue(topVal, ceilingSecs)
			}
			return nil
		}
		return applyUpdateWorkloadMaxExecTimeEnv(env, oldEnv, cronMeta, oldCronMeta, effectiveQueue, ceilingSecs, ceilingStr)
	}
	if skipDefault {
		ceilingStr = ""
	}
	return applyCreateWorkloadMaxExecTimeEnv(env, cronMeta, ceilingSecs, ceilingStr, enforceTenant)
}

func applyCreateWorkloadMaxExecTimeEnv(
	env *workloadEnvelope,
	cronMeta *cronJobMetaState,
	ceilingSecs int64,
	ceilingStr string,
	enforceTenant bool,
) error {
	topRaw, hasTop := env.Metadata.Labels[naming.LabelKueueMaxExecTimeSeconds]
	if env.Kind == kindCronJob && cronMeta != nil {
		return applyCreateCronJobMaxExecTimeEnv(env, cronMeta, topRaw, hasTop, ceilingSecs, ceilingStr, enforceTenant)
	}
	if hasTop {
		if enforceTenant {
			return validateMaxExecTimeValue(topRaw, ceilingSecs)
		}
		return nil
	}
	if ceilingStr == "" {
		return nil
	}
	if env.Metadata.Labels == nil {
		env.Metadata.Labels = map[string]string{}
	}
	env.Metadata.Labels[naming.LabelKueueMaxExecTimeSeconds] = ceilingStr
	return nil
}

func applyCreateCronJobMaxExecTimeEnv(
	env *workloadEnvelope,
	cronMeta *cronJobMetaState,
	topRaw string,
	hasTop bool,
	ceilingSecs int64,
	ceilingStr string,
	enforceTenant bool,
) error {
	jobRaw, hasJob := cronMeta.labels[naming.LabelKueueMaxExecTimeSeconds]
	if enforceTenant {
		if hasTop {
			if err := validateMaxExecTimeValue(topRaw, ceilingSecs); err != nil {
				return err
			}
		}
		if hasJob {
			if err := validateMaxExecTimeValue(jobRaw, ceilingSecs); err != nil {
				return err
			}
		}
	}
	if hasTop && hasJob {
		return nil
	}
	chosen := ceilingStr
	if hasJob {
		chosen = jobRaw
	} else if hasTop {
		chosen = topRaw
	}
	if chosen == "" {
		return nil
	}
	if !hasTop {
		if env.Metadata.Labels == nil {
			env.Metadata.Labels = map[string]string{}
		}
		env.Metadata.Labels[naming.LabelKueueMaxExecTimeSeconds] = chosen
	}
	if !hasJob {
		if cronMeta.labels == nil {
			cronMeta.labels = map[string]string{}
		}
		cronMeta.labels[naming.LabelKueueMaxExecTimeSeconds] = chosen
	}
	return nil
}

func applyUpdateWorkloadMaxExecTimeEnv(
	env, oldEnv *workloadEnvelope,
	cronMeta, oldCronMeta *cronJobMetaState,
	effectiveQueue string,
	ceilingSecs int64,
	ceilingStr string,
) error {
	queueChanged := oldEnv == nil || workloadEffectiveQueueEnv(oldEnv, oldCronMeta) != effectiveQueue
	var oldTopLabels map[string]string
	if oldEnv != nil {
		oldTopLabels = oldEnv.Metadata.Labels
	}
	topVal, hasTop := env.Metadata.Labels[naming.LabelKueueMaxExecTimeSeconds]
	oldTopVal, hasOldTop := oldTopLabels[naming.LabelKueueMaxExecTimeSeconds]

	if env.Kind == kindCronJob && cronMeta != nil {
		return applyUpdateCronJobMaxExecTimeEnv(
			env, cronMeta, oldCronMeta, topVal, hasTop, oldTopVal, hasOldTop,
			queueChanged, ceilingSecs, ceilingStr,
		)
	}
	if hasTop {
		if queueChanged || !hasOldTop || topVal != oldTopVal {
			return validateMaxExecTimeValue(topVal, ceilingSecs)
		}
		return nil
	}
	if hasOldTop && ceilingSecs > 0 {
		return denyErr(
			reasonMaxExecTime,
			"%s cannot be removed when namespace queue limit (%ds) is configured",
			naming.LabelKueueMaxExecTimeSeconds, ceilingSecs,
		)
	}
	if queueChanged && ceilingSecs > 0 && ceilingStr != "" {
		if env.Metadata.Labels == nil {
			env.Metadata.Labels = map[string]string{}
		}
		env.Metadata.Labels[naming.LabelKueueMaxExecTimeSeconds] = ceilingStr
	}
	return nil
}

func applyUpdateCronJobMaxExecTimeEnv(
	env *workloadEnvelope,
	cronMeta, oldCronMeta *cronJobMetaState,
	topVal string, hasTop bool,
	oldTopVal string, hasOldTop bool,
	queueChanged bool,
	ceilingSecs int64,
	ceilingStr string,
) error {
	jobVal, hasJob := cronMeta.labels[naming.LabelKueueMaxExecTimeSeconds]
	var oldJobLabels map[string]string
	if oldCronMeta != nil {
		oldJobLabels = oldCronMeta.labels
	}
	oldJobVal, hasOldJob := oldJobLabels[naming.LabelKueueMaxExecTimeSeconds]

	if hasTop && (queueChanged || !hasOldTop || topVal != oldTopVal) {
		if err := validateMaxExecTimeValue(topVal, ceilingSecs); err != nil {
			return err
		}
	}
	if hasJob && (queueChanged || !hasOldJob || jobVal != oldJobVal) {
		if err := validateMaxExecTimeValue(jobVal, ceilingSecs); err != nil {
			return err
		}
	}
	if (!hasTop && hasOldTop && ceilingSecs > 0) || (!hasJob && hasOldJob && ceilingSecs > 0) {
		return denyErr(
			reasonMaxExecTime,
			"%s cannot be removed when namespace queue limit (%ds) is configured",
			naming.LabelKueueMaxExecTimeSeconds, ceilingSecs,
		)
	}
	if hasTop && hasJob {
		return nil
	}
	if !queueChanged && !hasTop && !hasJob {
		return nil
	}
	chosen := ceilingStr
	if hasJob {
		chosen = jobVal
	} else if hasTop {
		chosen = topVal
	}
	if chosen == "" {
		return nil
	}
	if !hasTop {
		if env.Metadata.Labels == nil {
			env.Metadata.Labels = map[string]string{}
		}
		env.Metadata.Labels[naming.LabelKueueMaxExecTimeSeconds] = chosen
	}
	if !hasJob {
		if cronMeta.labels == nil {
			cronMeta.labels = map[string]string{}
		}
		cronMeta.labels[naming.LabelKueueMaxExecTimeSeconds] = chosen
	}
	return nil
}

func (m *WorkloadMutator) maybeInjectTopLevelQueue(
	env *workloadEnvelope,
	templates []extractedTemplate,
	cronMeta *cronJobMetaState,
	defaultQueue string,
	hasParent, trusted bool,
	cfg *platform.Config,
) error {
	if !m.KueueEnabled || hasParent || isTemplateOnlyKind(env.Kind) {
		return nil
	}
	_, isHelper := helperRoleLabelKey(env.Metadata.Labels, cfg, m.EnabledIntegrations)
	if trusted && (isHelper || isServingWorkloadKind(env.Kind)) {
		return nil
	}
	if (isServingWorkloadKind(env.Kind) || env.Kind == kindLeaderWorkerSet) && len(templates) > 0 {
		return resolveServingOrLWSTopLevelQueue(env, templates, defaultQueue)
	}
	if env.Kind == kindCronJob && cronMeta != nil {
		chosen := cronMeta.labels[labelKueueQueueName]
		if chosen == "" {
			chosen = env.Metadata.Labels[labelKueueQueueName]
		}
		if chosen == "" {
			chosen = defaultQueue
		}
		if env.Metadata.Labels[labelKueueQueueName] != chosen {
			if env.Metadata.Labels == nil {
				env.Metadata.Labels = map[string]string{}
			}
			env.Metadata.Labels[labelKueueQueueName] = chosen
		}
		if cronMeta.labels[labelKueueQueueName] != chosen {
			if cronMeta.labels == nil {
				cronMeta.labels = map[string]string{}
			}
			cronMeta.labels[labelKueueQueueName] = chosen
		}
		return nil
	}
	if env.Metadata.Labels[labelKueueQueueName] != "" {
		return nil
	}
	if env.Metadata.Labels == nil {
		env.Metadata.Labels = map[string]string{}
	}
	env.Metadata.Labels[labelKueueQueueName] = defaultQueue
	return nil
}

func resolveServingOrLWSTopLevelQueue(
	env *workloadEnvelope,
	templates []extractedTemplate,
	defaultQueue string,
) error {
	topQ := env.Metadata.Labels[labelKueueQueueName]
	tmplQ := ""
	for i := range templates {
		q := templates[i].labels[labelKueueQueueName]
		if q == "" {
			continue
		}
		if topQ != "" && q != topQ {
			return denyErr(
				reasonQueuePolicy,
				"conflicting %s label between workload metadata (%q) and pod template (%q)",
				labelKueueQueueName, topQ, q,
			)
		}
		if tmplQ != "" && q != tmplQ {
			return denyErr(
				reasonQueuePolicy,
				"conflicting %s label across pod templates (%q vs %q)",
				labelKueueQueueName, tmplQ, q,
			)
		}
		tmplQ = q
	}
	chosen := tmplQ
	if chosen == "" {
		chosen = topQ
	}
	if chosen == "" {
		chosen = defaultQueue
	}
	if chosen != "" && env.Metadata.Labels[labelKueueQueueName] != chosen {
		if env.Metadata.Labels == nil {
			env.Metadata.Labels = map[string]string{}
		}
		env.Metadata.Labels[labelKueueQueueName] = chosen
	}
	return nil
}

func workloadEffectiveQueueEnv(env *workloadEnvelope, cronMeta *cronJobMetaState) string {
	if env == nil {
		return ""
	}
	if env.Kind == kindCronJob && cronMeta != nil {
		if q := cronMeta.labels[labelKueueQueueName]; q != "" {
			return q
		}
	}
	return env.Metadata.Labels[labelKueueQueueName]
}

func (m *WorkloadMutator) isVerifiedTrustedReplicaSet(
	ctx context.Context,
	namespace string,
	username string,
	env *workloadEnvelope,
) bool {
	if username != saDeploymentController || env.Kind != kindReplicaSet {
		return false
	}
	ref := controllerOwnerRef(env.Metadata.OwnerReferences)
	if ref == nil || ref.Kind != kindDeployment {
		return false
	}
	cacheKey := rdmaOwnerCacheKey{
		namespace:  namespace,
		apiVersion: ref.APIVersion,
		kind:       ref.Kind,
		name:       ref.Name,
		uid:        ref.UID,
	}
	if ref.UID != "" {
		if trusted, hit := m.rsCache.get(cacheKey); hit {
			return trusted
		}
	}
	v, err, _ := m.rsCache.flight.Do(cacheKey.flightKey(), func() (any, error) {
		if ref.UID != "" {
			if trusted, hit := m.rsCache.get(cacheKey); hit {
				return trusted, nil
			}
		}
		// BUG-16: Detach singleflight lookup from caller ctx cancellation so one
		// canceled request never fails coalesced sibling admission waiters.
		sfCtx, sfCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer sfCancel()
		dep, fetchErr := fetchOwnerObject(sfCtx, m.Client, namespace, ref)
		if fetchErr != nil || (ref.UID != "" && dep.GetUID() != ref.UID) {
			return false, fetchErr
		}
		anns := stringMapAt(dep.Object, "spec", "template", "metadata", "annotations")
		isTrusted := anns[naming.AnnotationTrustedWorkload] == valueTrue
		if ref.UID != "" {
			// PERF-05: Cache BOTH positive and negative results for immutable Deployment UIDs
			// so tenant ReplicaSets stop incurring 100% uncached Deployment GETs.
			m.rsCache.set(cacheKey, isTrusted)
		}
		return isTrusted, nil
	})
	if err != nil {
		return false
	}
	trusted, _ := v.(bool)
	return trusted
}

func addedOrModifiedControllerOwnerRef(oldRefs, newRefs []metav1.OwnerReference) *metav1.OwnerReference {
	for i := range newRefs {
		nr := &newRefs[i]
		if nr.Controller == nil || !*nr.Controller {
			continue
		}
		matched := false
		for j := range oldRefs {
			if equality.Semantic.DeepEqual(nr, &oldRefs[j]) {
				matched = true
				break
			}
		}
		if !matched {
			return nr
		}
	}
	return nil
}

// injectDefaultJobTTL injects the Namespace default spec.ttlSecondsAfterFinished
// onto batch/v1 Jobs that do not set it explicitly. It runs only on CREATE and
// reads the cached Workspace.spec.compute defaultJobTTLSecondsAfterFinished.
func injectDefaultJobTTL(env *workloadEnvelope, nsInfo *admissionNamespaceInfo) []jsonpatch.JsonPatchOperation {
	if env == nil || env.Kind != kindJob || nsInfo == nil || nsInfo.defaultJobTTL <= 0 {
		return nil
	}
	if !isNonNullJSON(env.Spec) {
		return nil
	}
	var spec map[string]any
	if err := json.Unmarshal(env.Spec, &spec); err != nil {
		return nil
	}
	if existing, ok := spec["ttlSecondsAfterFinished"]; ok && existing != nil {
		return nil
	}
	return []jsonpatch.JsonPatchOperation{{
		Operation: "add",
		Path:      "/spec/ttlSecondsAfterFinished",
		Value:     nsInfo.defaultJobTTL,
	}}
}

func describeScopedKey(scoped string) string {
	scope, key, _ := strings.Cut(scoped, ":")
	return fmt.Sprintf("%s %q", scope, key)
}

func rejectKueueManagedTamperEnv(
	req admission.Request,
	env, oldEnv *workloadEnvelope,
	templates, oldTemplates []extractedTemplate,
	cronMeta, oldCronMeta *cronJobMetaState,
	caller string,
) error {
	if strings.HasPrefix(caller, "system:serviceaccount:kueue-system:") {
		return nil
	}
	newVals := collectKueueProtectedLabelsEnv(env, templates, cronMeta)
	if req.Operation != admissionv1.Update || oldEnv == nil {
		for k := range newVals {
			return fmt.Errorf("label %q is reserved for Kueue controllers", k)
		}
		return nil
	}
	oldVals := collectKueueProtectedLabelsEnv(oldEnv, oldTemplates, oldCronMeta)
	if len(newVals) == 0 && len(oldVals) == 0 {
		return nil
	}
	for k, v := range newVals {
		if ov, ok := oldVals[k]; !ok || ov != v {
			return fmt.Errorf("label %q is reserved for Kueue controllers", k)
		}
	}
	for k := range oldVals {
		if _, ok := newVals[k]; !ok {
			return fmt.Errorf("label %q is reserved for Kueue controllers", k)
		}
	}
	return nil
}

const (
	annotationKueuePodSuspendingParent = "kueue.x-k8s.io/pod-suspending-parent"
	kindPersistentVolumeClaim          = "PersistentVolumeClaim"
)

func rejectSuspendingParentDiff(cur, old map[string]string, isUpdate, allowLWSValue bool) error {
	if v, has := cur[annotationKueuePodSuspendingParent]; has {
		if !allowLWSValue || v != lwsSuspendingParentValue {
			if !isUpdate || old == nil {
				return fmt.Errorf("annotation %q is reserved for Kueue controllers", annotationKueuePodSuspendingParent)
			}
			if ov, ok := old[annotationKueuePodSuspendingParent]; !ok || ov != v {
				return fmt.Errorf("annotation %q is reserved for Kueue controllers", annotationKueuePodSuspendingParent)
			}
		}
	}
	if isUpdate && old != nil {
		if _, was := old[annotationKueuePodSuspendingParent]; was {
			if _, has := cur[annotationKueuePodSuspendingParent]; !has {
				return fmt.Errorf("annotation %q is reserved for Kueue controllers", annotationKueuePodSuspendingParent)
			}
		}
	}
	return nil
}

func rejectKueueSuspendingParentTamper(
	isUpdate, lwsAllowed bool,
	env, oldEnv *workloadEnvelope,
	templates, oldTemplates []extractedTemplate,
	cronMeta, oldCronMeta *cronJobMetaState,
) error {
	var oldTopAnns map[string]string
	if oldEnv != nil {
		oldTopAnns = oldEnv.Metadata.Annotations
	}
	if err := rejectSuspendingParentDiff(env.Metadata.Annotations, oldTopAnns, isUpdate, false); err != nil {
		return err
	}
	if cronMeta != nil {
		var oldCronAnns map[string]string
		if oldCronMeta != nil {
			oldCronAnns = oldCronMeta.annotations
		}
		if err := rejectSuspendingParentDiff(cronMeta.annotations, oldCronAnns, isUpdate, false); err != nil {
			return err
		}
	}
	oldByPath := make(map[string]extractedTemplate, len(oldTemplates))
	for i := range oldTemplates {
		oldByPath[oldTemplates[i].path] = oldTemplates[i]
	}
	for i := range templates {
		ot, hasOld := oldByPath[templates[i].path]
		if templates[i].parentMetaPath != "" {
			if err := rejectSuspendingParentDiff(templates[i].parentAnnotations, ot.parentAnnotations, isUpdate && hasOld, lwsAllowed); err != nil {
				return err
			}
		}
		if err := rejectSuspendingParentDiff(templates[i].annotations, ot.annotations, isUpdate && hasOld, lwsAllowed); err != nil {
			return err
		}
	}
	if env.Kind == kindTrainJob {
		if err := rejectTrainJobOverrideSuspendingParent(env, oldEnv, isUpdate); err != nil {
			return err
		}
	}
	if env.Kind == kindTrainingRuntime {
		if err := rejectTrainingRuntimeRootSuspendingParent(env, oldEnv, isUpdate); err != nil {
			return err
		}
	}
	return nil
}

func extractTrainingRuntimeRootMeta(specRaw json.RawMessage) (map[string]string, map[string]string) {
	if !isNonNullJSON(specRaw) {
		return nil, nil
	}
	var rootSpec struct {
		Template struct {
			Metadata rawTemplateMeta `json:"metadata,omitempty"`
		} `json:"template,omitempty"`
	}
	if err := json.Unmarshal(specRaw, &rootSpec); err != nil {
		return nil, nil
	}
	return rootSpec.Template.Metadata.Labels, rootSpec.Template.Metadata.Annotations
}

func rejectTrainJobOverrideSuspendingParent(env, oldEnv *workloadEnvelope, isUpdate bool) error {
	parseOverrides := func(e *workloadEnvelope) []rawTemplateMeta {
		if e == nil || !bytes.Contains(e.Spec, []byte(annotationKueuePodSuspendingParent)) {
			return nil
		}
		var spec struct {
			PodTemplateOverrides []struct {
				Metadata rawTemplateMeta `json:"metadata,omitempty"`
			} `json:"podTemplateOverrides,omitempty"`
		}
		if err := json.Unmarshal(e.Spec, &spec); err != nil {
			return nil
		}
		out := make([]rawTemplateMeta, len(spec.PodTemplateOverrides))
		for i := range spec.PodTemplateOverrides {
			out[i] = spec.PodTemplateOverrides[i].Metadata
		}
		return out
	}
	cur := parseOverrides(env)
	if len(cur) == 0 && !isUpdate {
		return nil
	}
	old := parseOverrides(oldEnv)
	maxLen := max(len(cur), len(old))
	for i := range maxLen {
		var curAnns, oldAnns map[string]string
		if i < len(cur) {
			curAnns = cur[i].Annotations
		}
		if i < len(old) {
			oldAnns = old[i].Annotations
		}
		if err := rejectSuspendingParentDiff(curAnns, oldAnns, isUpdate && i < len(old), false); err != nil {
			return err
		}
	}
	return nil
}

func rejectTrainingRuntimeRootSuspendingParent(env, oldEnv *workloadEnvelope, isUpdate bool) error {
	_, curAnns := extractTrainingRuntimeRootMeta(env.Spec)
	var oldAnns map[string]string
	if oldEnv != nil {
		_, oldAnns = extractTrainingRuntimeRootMeta(oldEnv.Spec)
	}
	return rejectSuspendingParentDiff(curAnns, oldAnns, isUpdate && oldEnv != nil, false)
}

func rejectQueueClassTamperEnv(
	req admission.Request,
	env, oldEnv *workloadEnvelope,
	templates, oldTemplates []extractedTemplate,
	cronMeta, oldCronMeta *cronJobMetaState,
) error {
	newVals := collectSingleProtectedLabelEnv(env, templates, cronMeta, naming.LabelQueueClass)
	if req.Operation != admissionv1.Update || oldEnv == nil {
		if len(newVals) > 0 {
			return fmt.Errorf("label %q is reserved for platform controllers", naming.LabelQueueClass)
		}
		return nil
	}
	oldVals := collectSingleProtectedLabelEnv(oldEnv, oldTemplates, oldCronMeta, naming.LabelQueueClass)
	if !maps.Equal(newVals, oldVals) {
		return fmt.Errorf("label %q is reserved for platform controllers", naming.LabelQueueClass)
	}
	return nil
}

func collectSingleProtectedLabelEnv(
	env *workloadEnvelope,
	templates []extractedTemplate,
	cronMeta *cronJobMetaState,
	targetKey string,
) map[string]string {
	var out map[string]string
	record := func(scope string, m map[string]string) {
		if v, ok := m[targetKey]; ok {
			if out == nil {
				out = make(map[string]string, 2)
			}
			out[scope+":"+targetKey] = v
		}
	}
	record("top", env.Metadata.Labels)
	if cronMeta != nil {
		record("spec.jobTemplate", cronMeta.labels)
	}
	for i := range templates {
		if templates[i].parentMetaPath != "" {
			record(templates[i].parentMetaPath, templates[i].parentLabels)
		}
		record(templates[i].path, templates[i].labels)
	}
	if env.Kind == kindTrainJob && bytes.Contains(env.Spec, []byte(targetKey)) {
		var spec struct {
			PodTemplateOverrides []struct {
				Metadata rawTemplateMeta `json:"metadata,omitempty"`
			} `json:"podTemplateOverrides,omitempty"`
			RuntimePatches []any `json:"runtimePatches,omitempty"`
		}
		if err := json.Unmarshal(env.Spec, &spec); err == nil {
			for i := range spec.PodTemplateOverrides {
				record("override["+strconv.Itoa(i)+"]", spec.PodTemplateOverrides[i].Metadata.Labels)
			}
			if len(spec.RuntimePatches) > 0 {
				var walk func(v any, curPath string)
				walk = func(v any, curPath string) {
					switch t := v.(type) {
					case map[string]any:
						if kv, ok := t[metaKeyLabels].(map[string]any); ok {
							if rawVal, exists := kv[targetKey]; exists {
								if out == nil {
									out = make(map[string]string, 2)
								}
								out[curPath+":"+targetKey] = fmt.Sprint(rawVal)
							}
						}
						for k, child := range t {
							walk(child, curPath+"."+k)
						}
					case []any:
						for i, child := range t {
							walk(child, curPath+"["+strconv.Itoa(i)+"]")
						}
					}
				}
				walk(spec.RuntimePatches, "spec.runtimePatches")
			}
		}
	}
	if env.Kind == kindTrainingRuntime && bytes.Contains(env.Spec, []byte(targetKey)) {
		rootLabels, _ := extractTrainingRuntimeRootMeta(env.Spec)
		record("spec.template", rootLabels)
	}
	return out
}

func validateStatefulSetVolumeClaimTemplates(specRaw json.RawMessage, cfg *platform.Config) error {
	if !isNonNullJSON(specRaw) {
		return nil
	}
	var s struct {
		VolumeClaimTemplates []corev1.PersistentVolumeClaim `json:"volumeClaimTemplates,omitempty"`
	}
	if err := json.Unmarshal(specRaw, &s); err != nil {
		return fmt.Errorf("decode StatefulSet volumeClaimTemplates: %w", err)
	}
	for i := range s.VolumeClaimTemplates {
		vct := &s.VolumeClaimTemplates[i]
		if ds := vct.Spec.DataSource; ds != nil && ds.Kind == kindPersistentVolumeClaim &&
			isReservedTenantPVCName(strings.TrimSpace(ds.Name), cfg) {
			return fmt.Errorf("volumeClaimTemplates[%d]: cloning reserved managed PVC %q is forbidden in Workspace namespaces", i, ds.Name)
		}
		if dsr := vct.Spec.DataSourceRef; dsr != nil && dsr.Kind == kindPersistentVolumeClaim &&
			isReservedTenantPVCName(strings.TrimSpace(dsr.Name), cfg) {
			return fmt.Errorf("volumeClaimTemplates[%d]: cloning reserved managed PVC %q is forbidden in Workspace namespaces", i, dsr.Name)
		}
	}
	return nil
}

func collectKueueProtectedLabelsEnv(
	env *workloadEnvelope,
	templates []extractedTemplate,
	cronMeta *cronJobMetaState,
) map[string]string {
	var out map[string]string
	record := func(scope string, labels, annotations map[string]string) {
		for _, k := range []string{labelKueueManaged, labelKueueWorkload, labelKueuePodSet, labelKueueClusterQueueName} {
			if v, ok := labels[k]; ok {
				if out == nil {
					out = make(map[string]string, 2)
				}
				out[scope+":"+k] = v
			}
		}
		if v, ok := annotations[labelKueueWorkload]; ok {
			if out == nil {
				out = make(map[string]string, 2)
			}
			out[scope+":ann:"+labelKueueWorkload] = v
		}
	}
	record("top", env.Metadata.Labels, env.Metadata.Annotations)
	if cronMeta != nil {
		record("spec.jobTemplate", cronMeta.labels, cronMeta.annotations)
	}
	for i := range templates {
		if templates[i].parentMetaPath != "" {
			record(templates[i].parentMetaPath, templates[i].parentLabels, templates[i].parentAnnotations)
		}
		record(templates[i].path, templates[i].labels, templates[i].annotations)
	}
	if env.Kind == kindTrainJob && bytes.Contains(env.Spec, []byte(labelKueuePrefix)) {
		var spec struct {
			PodTemplateOverrides []struct {
				Metadata rawTemplateMeta `json:"metadata,omitempty"`
			} `json:"podTemplateOverrides,omitempty"`
		}
		if err := json.Unmarshal(env.Spec, &spec); err == nil {
			for i := range spec.PodTemplateOverrides {
				record("override["+strconv.Itoa(i)+"]", spec.PodTemplateOverrides[i].Metadata.Labels, spec.PodTemplateOverrides[i].Metadata.Annotations)
			}
		}
	}
	if env.Kind == kindTrainingRuntime && bytes.Contains(env.Spec, []byte(labelKueuePrefix)) {
		rootLabels, rootAnns := extractTrainingRuntimeRootMeta(env.Spec)
		record("spec.template", rootLabels, rootAnns)
	}
	return out
}

func rejectProtectedMetadata(
	kind, scope string,
	labels, annotations map[string]string,
	preserved map[protectedMetaKey]string,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) error {
	for k, v := range labels {
		if isProtectedKey(kind, k, cfg, enabledIntegrations) && !isPreservedProtected(preserved, scope, "labels", k, v) {
			return fmt.Errorf("label %q is reserved for platform controllers", k)
		}
	}
	for k, v := range annotations {
		if (isProtectedKey(kind, k, cfg, enabledIntegrations) || matchesConfiguredProtectedPodAnnotationPrefixes(k, cfg)) &&
			!isPreservedProtected(preserved, scope, "annotations", k, v) {
			return fmt.Errorf("annotation %q is reserved for platform controllers", k)
		}
		if strings.HasPrefix(k, "container.apparmor.security.beta.kubernetes.io/") &&
			strings.EqualFold(strings.TrimSpace(v), "unconfined") {
			return fmt.Errorf("annotation %q=unconfined is forbidden in Workspace namespaces", k)
		}
	}
	return nil
}

func isPreservedProtected(preserved map[protectedMetaKey]string, scope, metaKind, key, value string) bool {
	if len(preserved) == 0 {
		return false
	}
	old, ok := preserved[protectedMetaKey{scope: scope, metaKind: metaKind, key: key}]
	return ok && old == value
}

// collectPreservedProtectedMetadataEnv inspects ONLY top-level metadata, CronJob
// jobTemplate metadata, extracted PodTemplate metadata, and TrainJob
// podTemplateOverrides metadata (never walking status, env, or managedFields).
func collectPreservedProtectedMetadataEnv(
	oldEnv *workloadEnvelope,
	oldTemplates []extractedTemplate,
	oldCronMeta *cronJobMetaState,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) map[protectedMetaKey]string {
	if oldEnv == nil {
		return nil
	}
	var out map[protectedMetaKey]string
	recordMap := func(scope, metaKind string, m map[string]string) {
		for k, v := range m {
			if isProtectedMetadataPrefix(k, cfg, enabledIntegrations) ||
				(metaKind == metaKeyAnnotations && matchesConfiguredProtectedPodAnnotationPrefixes(k, cfg)) {
				if out == nil {
					out = make(map[protectedMetaKey]string, 4)
				}
				out[protectedMetaKey{scope: scope, metaKind: metaKind, key: k}] = v
			}
		}
	}
	recordMap("", "labels", oldEnv.Metadata.Labels)
	recordMap("", "annotations", oldEnv.Metadata.Annotations)
	if oldCronMeta != nil {
		recordMap("spec.jobTemplate", "labels", oldCronMeta.labels)
		recordMap("spec.jobTemplate", "annotations", oldCronMeta.annotations)
	}
	for i := range oldTemplates {
		if oldTemplates[i].parentMetaPath != "" {
			recordMap(oldTemplates[i].parentMetaPath, "labels", oldTemplates[i].parentLabels)
			recordMap(oldTemplates[i].parentMetaPath, "annotations", oldTemplates[i].parentAnnotations)
		}
		recordMap(oldTemplates[i].path, "labels", oldTemplates[i].labels)
		recordMap(oldTemplates[i].path, "annotations", oldTemplates[i].annotations)
	}
	if oldEnv.Kind == kindTrainJob && isNonNullJSON(oldEnv.Spec) {
		var spec struct {
			PodTemplateOverrides []struct {
				Metadata rawTemplateMeta `json:"metadata,omitempty"`
			} `json:"podTemplateOverrides,omitempty"`
			RuntimePatches []any `json:"runtimePatches,omitempty"`
		}
		if err := json.Unmarshal(oldEnv.Spec, &spec); err == nil {
			for i := range spec.PodTemplateOverrides {
				scope := "spec.podTemplateOverrides[" + strconv.Itoa(i) + "]"
				recordMap(scope, metaKeyLabels, spec.PodTemplateOverrides[i].Metadata.Labels)
				recordMap(scope, metaKeyAnnotations, spec.PodTemplateOverrides[i].Metadata.Annotations)
			}
			if len(spec.RuntimePatches) > 0 {
				var walkMeta func(v any, curPath string)
				walkMeta = func(v any, curPath string) {
					switch t := v.(type) {
					case map[string]any:
						scope := strings.TrimSuffix(curPath, ".metadata")
						for _, metaField := range []string{metaKeyLabels, metaKeyAnnotations} {
							if kv, ok := t[metaField].(map[string]any); ok {
								strMap := make(map[string]string, len(kv))
								for k, val := range kv {
									if sv, ok := val.(string); ok {
										strMap[k] = sv
									}
								}
								recordMap(scope, metaField, strMap)
							}
						}
						for k, child := range t {
							walkMeta(child, curPath+"."+k)
						}
					case []any:
						for i, child := range t {
							walkMeta(child, curPath+"["+strconv.Itoa(i)+"]")
						}
					}
				}
				walkMeta(spec.RuntimePatches, "spec.runtimePatches")
			}
		}
	}
	return out
}

func isProtectedMetadataPrefix(key string, cfg *platform.Config, enabledIntegrations map[string]bool) bool {
	if isCNIOrCoreProtectedPrefix(key, cfg) {
		return true
	}
	if key == naming.LabelWorkloadRole {
		return true
	}
	if isGatewayProtectedKey(key, cfg) {
		return true
	}
	if matchesConfiguredProtectedPrefixes(key, cfg) {
		return true
	}
	if isDevBoxEnabled(cfg, enabledIntegrations) &&
		(strings.HasPrefix(key, devBoxMetadataPrefix) ||
			strings.HasPrefix(key, dockerNRIAnnotationPrefix) ||
			strings.HasPrefix(key, resviewNRIAnnotationPrefix)) {
		return true
	}
	if cfg != nil && cfg.Integrations.OverlayNRI && strings.HasPrefix(key, overlayNRIAnnotationPrefix) {
		return true
	}
	return false
}

func isProtectedKey(kind, key string, cfg *platform.Config, enabledIntegrations map[string]bool) bool {
	if !isProtectedMetadataPrefix(key, cfg, enabledIntegrations) {
		return false
	}
	if kind == kindDevBox && isDevBoxEnabled(cfg, enabledIntegrations) &&
		strings.HasPrefix(key, devBoxMetadataPrefix) && key != labelWorkloadRole {
		return false
	}
	return true
}

func rejectDevBoxHelperJobForbiddenMetadata(labels, annotations map[string]string, cfg *platform.Config) error {
	for k := range labels {
		if k == naming.LabelWorkloadRole || isCNIOrCoreProtectedPrefix(k, cfg) ||
			isGatewayProtectedKey(k, cfg) || matchesConfiguredProtectedPrefixes(k, cfg) {
			return fmt.Errorf("label %q is reserved for platform controllers", k)
		}
	}
	for k, v := range annotations {
		if isCNIOrCoreProtectedPrefix(k, cfg) ||
			isGatewayProtectedKey(k, cfg) ||
			matchesConfiguredProtectedPrefixes(k, cfg) ||
			matchesConfiguredProtectedPodAnnotationPrefixes(k, cfg) {
			return fmt.Errorf("annotation %q is reserved for platform controllers", k)
		}
		if strings.HasPrefix(k, "container.apparmor.security.beta.kubernetes.io/") &&
			strings.EqualFold(strings.TrimSpace(v), "unconfined") {
			return fmt.Errorf("annotation %q=unconfined is forbidden in Workspace namespaces", k)
		}
	}
	return nil
}

func (m *WorkloadMutator) validateDevBoxHelperJob(ctx context.Context, wctx *workloadMutationContext) error {
	if err := rejectDevBoxHelperJobForbiddenMetadata(wctx.env.Metadata.Labels, wctx.env.Metadata.Annotations, wctx.cfg); err != nil {
		return err
	}
	var configuredRDMA corev1.ResourceList
	if wctx.cfg != nil {
		configuredRDMA = wctx.cfg.InstanceTypes.RDMA.Resources
	}
	extraGPUs := gpuExtraResources(wctx.cfg)
	helperOpts := wctx.valOpts
	helperOpts.allowDevBoxHelperPVC = true
	for i := range wctx.templates {
		entry := &wctx.templates[i]
		if err := rejectDevBoxHelperJobForbiddenMetadata(entry.labels, entry.annotations, wctx.cfg); err != nil {
			return err
		}
		var podSpec *corev1.PodSpec
		switch {
		case entry.podSpec != nil:
			podSpec = entry.podSpec
		case isNonNullJSON(entry.specRaw):
			podSpec = &corev1.PodSpec{}
			if err := json.Unmarshal(entry.specRaw, podSpec); err != nil {
				return fmt.Errorf("unmarshal helper Job pod template spec: %w", err)
			}
		default:
			continue
		}
		tmplOpts := helperOpts
		if len(wctx.valOpts.existingPoolTolsByPath) > 0 {
			tmplOpts.existingPoolTols = wctx.valOpts.existingPoolTolsByPath[entry.path]
		}
		if err := validateTenantPodTemplateSpec(podSpec, tmplOpts, wctx.cfg); err != nil {
			return err
		}
		if err := validatePodSecretAndEnvRefsForDevBoxHelper(ctx, m.MetadataReader, m.secretReader(), m.Client, wctx.namespace, podSpec, wctx.cfg); err != nil {
			return err
		}
		if err := rejectOptionalUnauthorizedDevices(podSpec, configuredRDMA); err != nil {
			return err
		}
		if err := validateFinalRuntimeClass(podSpec, false, wctx.cfg, extraGPUs...); err != nil {
			return err
		}
	}
	return nil
}

func (m *WorkloadMutator) applyWorkloadInstanceType(ctx context.Context, wctx *workloadMutationContext) (bool, bool, error) {
	topLabels := wctx.env.Metadata.Labels
	topAnns := wctx.env.Metadata.Annotations
	if wctx.devBoxHelperJob {
		if err := m.validateDevBoxHelperJob(ctx, wctx); err != nil {
			return false, false, err
		}
		return false, false, nil
	}
	if helperKey, ok := helperRoleLabelKey(topLabels, wctx.cfg, m.EnabledIntegrations); ok {
		if !wctx.trusted && !isPreservedProtected(wctx.valOpts.preservedProtected, "", "labels", helperKey, workloadRoleHelper) {
			return false, false, fmt.Errorf("label %s=%s is reserved for platform controllers", helperKey, workloadRoleHelper)
		}
		if wctx.trusted {
			return false, false, nil
		}
		// Non-trusted UPDATE on an existing helper object: never return early
		// before validating top-level, CronJob, and template protected metadata.
	}

	if !wctx.trusted {
		if err := rejectProtectedMetadata(wctx.env.Kind, "", topLabels, topAnns, wctx.valOpts.preservedProtected, wctx.cfg, m.EnabledIntegrations); err != nil {
			return false, false, err
		}
		if wctx.env.Kind == kindCronJob && wctx.cronMeta != nil {
			if err := rejectProtectedMetadata(kindCronJob, "spec.jobTemplate", wctx.cronMeta.labels, wctx.cronMeta.annotations, wctx.valOpts.preservedProtected, wctx.cfg, m.EnabledIntegrations); err != nil {
				return false, false, err
			}
		}
	}

	topRDMA, err := parseRDMARequest(topLabels, topAnns)
	if err != nil {
		return false, false, err
	}
	wctx.topRDMA = topRDMA

	if a := lookupWorkloadAdapter(wctx.env.Kind, wctx.cfg, m.EnabledIntegrations); a != nil && a.applyCustom != nil {
		return a.applyCustom(ctx, m, wctx)
	}

	if len(wctx.templates) == 0 {
		if wctx.protectedExistingMarker || isTemplateOnlyKind(wctx.env.Kind) {
			return false, topRDMA, nil
		}
		if wctx.defaultIT != "" && instanceTypeFromLabels(topLabels) == "" {
			if wctx.env.Metadata.Labels == nil {
				wctx.env.Metadata.Labels = map[string]string{}
			}
			wctx.env.Metadata.Labels[naming.LabelInstanceType] = wctx.defaultIT
			return true, topRDMA, nil
		}
		return false, topRDMA, nil
	}

	changed := false
	anyRDMA := topRDMA
	for i := range wctx.templates {
		mutated, tmplRDMA, mErr := m.mutatePodTemplate(ctx, wctx, &wctx.templates[i])
		if mErr != nil {
			return false, false, mErr
		}
		if mutated {
			changed = true
		}
		if tmplRDMA {
			anyRDMA = true
		}
	}
	return changed, anyRDMA, nil
}

func (m *WorkloadMutator) resolveAndValidateInstanceType(
	ctx context.Context,
	itName string,
	tmplLabels, tmplAnns, topLabels, topAnns map[string]string,
	cfg *platform.Config,
) (*v1.InstanceType, bool, error) {
	rdmaRequested, err := resolveTemplateRDMA(tmplLabels, tmplAnns, topLabels, topAnns)
	if err != nil {
		return nil, false, err
	}
	it, err := fetchAndValidateInstanceType(ctx, m.catalogReader(), itName, rdmaRequested, cfg)
	if err != nil {
		return nil, false, err
	}
	return it, rdmaRequested, nil
}

func (m *WorkloadMutator) validateTenantTemplate(
	ctx context.Context,
	namespace string,
	podSpec *corev1.PodSpec,
	valOpts tenantPodValidateOpts,
	cfg *platform.Config,
) error {
	if err := validateTenantPodTemplateSpec(podSpec, valOpts, cfg); err != nil {
		return err
	}
	return validatePodSecretAndEnvRefs(ctx, m.MetadataReader, m.secretReader(), m.Client, namespace, podSpec, cfg)
}

func resolveTemplateInstanceType(tmplLabels, topLabels map[string]string, defaultIT string) string {
	if itName := instanceTypeFromLabels(tmplLabels); itName != "" {
		return itName
	}
	if itName := instanceTypeFromLabels(topLabels); itName != "" {
		return itName
	}
	return defaultIT
}

func (m *WorkloadMutator) validatePodTemplateMetadata(
	tmplScope string,
	tmplLabels, tmplAnns map[string]string,
	wctx *workloadMutationContext,
) (exempt bool, err error) {
	if helperKey, ok := helperRoleLabelKey(tmplLabels, wctx.cfg, m.EnabledIntegrations); ok {
		if !wctx.trusted && !isPreservedProtected(wctx.valOpts.preservedProtected, tmplScope, "labels", helperKey, workloadRoleHelper) {
			return false, fmt.Errorf("label %s=%s is reserved for platform controllers", helperKey, workloadRoleHelper)
		}
		if wctx.trusted {
			return true, nil
		}
		// Non-trusted UPDATE on an existing helper template: still validate all
		// template metadata before honoring the C-3-verified unchanged template.
	}
	if wctx.trusted {
		return false, nil
	}
	if err := rejectProtectedMetadata("PodTemplate", tmplScope, tmplLabels, tmplAnns, wctx.valOpts.preservedProtected, wctx.cfg, m.EnabledIntegrations); err != nil {
		return false, err
	}
	if m.KueueEnabled && !wctx.isKueueCaller {
		queue := wctx.effectiveQueue
		if q := tmplLabels[labelKueueQueueName]; q != "" {
			if wctx.effectiveQueue != "" && q != wctx.effectiveQueue {
				return false, denyErr(reasonQueuePolicy,
					"PodTemplate %s %s=%q conflicts with workload queue %q",
					tmplScope, labelKueueQueueName, q, wctx.effectiveQueue)
			}
			if wctx.nsInfo != nil && wctx.nsInfo.queueManaged {
				if err := validateEnabledQueueName(q, wctx.nsInfo.enabledQueues); err != nil {
					return false, err
				}
			}
			queue = q
		}
		if queue == "" && wctx.nsInfo != nil && wctx.nsInfo.queueManaged {
			queue = wctx.nsInfo.defaultQueue
		}
		if rawWPC := tmplLabels[naming.LabelKueuePriorityClass]; rawWPC != "" {
			if err := validateWorkloadPriorityClassForQueue(queue, rawWPC); err != nil {
				return false, err
			}
		}
		if raw, exists := tmplLabels[naming.LabelKueueMaxExecTimeSeconds]; exists {
			ceilingSecs, _ := wctx.nsInfo.maxExecTimeForQueue(queue)
			if err := validateMaxExecTimeValue(raw, ceilingSecs); err != nil {
				return false, err
			}
		}
	}
	if wctx.protectedExistingMarker {
		// C-3 already verified that spec / spec.template is completely unchanged
		// from oldObject; skip rejecting unchanged platform-owned templates for
		// missing tenant InstanceType or platform-only PodSpec settings.
		return true, nil
	}
	return false, nil
}

func (m *WorkloadMutator) mutatePodTemplate(
	ctx context.Context,
	wctx *workloadMutationContext,
	entry *extractedTemplate,
) (bool, bool, error) {
	if entry.parentMetaPath != "" {
		parentExempt, err := m.validatePodTemplateMetadata(entry.parentMetaPath, entry.parentLabels, entry.parentAnnotations, wctx)
		if err != nil || parentExempt {
			return false, false, err
		}
	}
	tmplLabels := entry.labels
	tmplAnns := entry.annotations
	exempt, err := m.validatePodTemplateMetadata(entry.path, tmplLabels, tmplAnns, wctx)
	if err != nil || exempt {
		return false, false, err
	}
	if entry.podSpec == nil && !isNonNullJSON(entry.specRaw) {
		return false, false, nil
	}

	topLabels, topAnns := effectiveTemplateTopMeta(wctx, entry)
	rdmaRequested, err := resolveTemplateRDMA(tmplLabels, tmplAnns, topLabels, topAnns)
	if err != nil {
		return false, false, err
	}

	var podSpec *corev1.PodSpec
	if entry.podSpec != nil {
		podSpec = entry.podSpec
	} else {
		podSpec = &corev1.PodSpec{}
		if err := json.Unmarshal(entry.specRaw, podSpec); err != nil {
			return false, false, fmt.Errorf("unmarshal pod template spec: %w", err)
		}
	}

	if !wctx.trusted {
		tmplValOpts := wctx.valOpts
		if wctx.valOpts.existingPoolTolsByPath != nil {
			tmplValOpts.existingPoolTols = wctx.valOpts.existingPoolTolsByPath[entry.path]
		}
		if err := m.validateTenantTemplate(ctx, wctx.namespace, podSpec, tmplValOpts, wctx.cfg); err != nil {
			return false, false, err
		}
	}
	if wctx.inferenceEPP {
		if err := validateInferenceEPPPodSpec(podSpec, rdmaRequested, wctx.cfg); err != nil {
			return false, false, err
		}
	}

	origLabels := tmplLabels
	labelsCloned := false
	ensureLabelsWritable := func() {
		if !labelsCloned {
			tmplLabels = maps.Clone(origLabels)
			if tmplLabels == nil {
				tmplLabels = make(map[string]string, 2)
			}
			labelsCloned = true
		}
	}
	origAnns := tmplAnns
	annsCloned := false
	ensureAnnsWritable := func() {
		if !annsCloned {
			tmplAnns = maps.Clone(origAnns)
			if tmplAnns == nil {
				tmplAnns = make(map[string]string, 2)
			}
			annsCloned = true
		}
	}
	var origSpec podSpecPatchSnapshot
	specSnapshotted := false
	ensureSpecSnap := func() {
		if !specSnapshotted {
			origSpec = snapshotPodSpec(podSpec)
			specSnapshotted = true
		}
	}

	if wctx.injectQueueDefaults {
		ensureLabelsWritable()
		ensureSpecSnap()
	}
	queueAligned, qErr := alignQueuePriorityAndLabelsWithAllowed(
		wctx.effectiveQueue, podSpec, wctx.injectQueueDefaults, wctx.trusted || wctx.isKueueCaller, naming.PriorityBatch, wctx.valOpts.allowedPriorityClasses,
	)
	if qErr != nil {
		return false, false, qErr
	}
	if applyServingQueueLabels(wctx, &tmplLabels, ensureLabelsWritable, ensureSpecSnap) {
		queueAligned = true
	}
	if wctx.agentOwnerPod != "" && tmplLabels[naming.LabelAgentOwnerPod] != wctx.agentOwnerPod {
		ensureLabelsWritable()
		ensureSpecSnap()
		tmplLabels[naming.LabelAgentOwnerPod] = wctx.agentOwnerPod
		queueAligned = true
	}
	if wctx.valOpts.isAgentRunner && podSpec.AutomountServiceAccountToken == nil {
		ensureSpecSnap()
		automount := false
		podSpec.AutomountServiceAccountToken = &automount
		queueAligned = true
	}

	itName := resolveTemplateInstanceType(tmplLabels, topLabels, wctx.defaultIT)
	if itName == "" {
		return m.mutatePodTemplateWithoutInstanceType(
			ctx, wctx, entry, podSpec, &origSpec, ensureSpecSnap, ensureLabelsWritable, ensureAnnsWritable,
			origLabels, &tmplLabels, origAnns, &tmplAnns, rdmaRequested, queueAligned,
		)
	}
	return m.mutatePodTemplateWithInstanceType(
		ctx, wctx, entry, podSpec, itName, topLabels, topAnns, &origSpec, ensureSpecSnap, ensureLabelsWritable, ensureAnnsWritable,
		origLabels, &tmplLabels, origAnns, &tmplAnns, queueAligned,
	)
}

func effectiveTemplateTopMeta(wctx *workloadMutationContext, entry *extractedTemplate) (map[string]string, map[string]string) {
	topLabels := wctx.env.Metadata.Labels
	topAnns := wctx.env.Metadata.Annotations
	// BUG-17: Include CronJob.spec.jobTemplate.metadata alongside top-level CronJob metadata.
	if wctx.env.Kind == kindCronJob && wctx.cronMeta != nil {
		topLabels = mergeStringMaps(topLabels, wctx.cronMeta.labels)
		topAnns = mergeStringMaps(topAnns, wctx.cronMeta.annotations)
	}
	// Include JobSet/TrainingRuntime replicatedJobs[].template.metadata alongside top-level
	// metadata so child Job instance-type / RDMA labels cannot bypass JobSet Kueue accounting.
	if entry.parentMetaPath != "" {
		topLabels = mergeStringMaps(topLabels, entry.parentLabels)
		topAnns = mergeStringMaps(topAnns, entry.parentAnnotations)
	}
	return topLabels, topAnns
}

func applyServingQueueLabels(
	wctx *workloadMutationContext,
	tmplLabels *map[string]string,
	ensureLabelsWritable, ensureSpecSnap func(),
) bool {
	if wctx.trusted || (!isServingWorkloadKind(wctx.env.Kind) && wctx.env.Kind != kindSandbox && wctx.env.Kind != kindLeaderWorkerSet) || wctx.effectiveQueue == "" {
		return false
	}
	changed := false
	if (*tmplLabels)[labelKueueQueueName] == "" {
		ensureLabelsWritable()
		ensureSpecSnap()
		(*tmplLabels)[labelKueueQueueName] = wctx.effectiveQueue
		changed = true
	}
	if !wctx.isKueueCaller {
		if wpc := defaultWorkloadPriorityClassForQueue(wctx.effectiveQueue); wpc != "" && (*tmplLabels)[naming.LabelKueuePriorityClass] == "" {
			ensureLabelsWritable()
			ensureSpecSnap()
			(*tmplLabels)[naming.LabelKueuePriorityClass] = wpc
			changed = true
		}
	}
	return changed
}

func (m *WorkloadMutator) mutatePodTemplateWithInstanceType(
	ctx context.Context,
	wctx *workloadMutationContext,
	entry *extractedTemplate,
	podSpec *corev1.PodSpec,
	itName string,
	topLabels map[string]string,
	topAnns map[string]string,
	origSpec *podSpecPatchSnapshot,
	ensureSpecSnap, ensureLabelsWritable, ensureAnnsWritable func(),
	origLabels map[string]string,
	tmplLabels *map[string]string,
	origAnns map[string]string,
	tmplAnns *map[string]string,
	queueAligned bool,
) (bool, bool, error) {
	it, rdmaRequested, err := m.resolveAndValidateInstanceType(ctx, itName, *tmplLabels, *tmplAnns, topLabels, topAnns, wctx.cfg)
	if err != nil {
		return false, false, err
	}
	if !wctx.trusted {
		if err := validateStrictSecondaryContainers(podSpec, &it.Spec); err != nil {
			return false, false, err
		}
	}

	labelChanged := queueAligned
	if (*tmplLabels)[naming.LabelInstanceType] == "" {
		ensureLabelsWritable()
		(*tmplLabels)[naming.LabelInstanceType] = itName
		labelChanged = true
	}
	if rdmaRequested && (*tmplLabels)[naming.LabelNetworkRDMA] == "" {
		ensureLabelsWritable()
		(*tmplLabels)[naming.LabelNetworkRDMA] = valueTrue
		labelChanged = true
	}

	annChanged := false
	if shouldStampTrustedWorkload(wctx, entry.path) && (*tmplAnns)[naming.AnnotationTrustedWorkload] != valueTrue {
		ensureAnnsWritable()
		(*tmplAnns)[naming.AnnotationTrustedWorkload] = valueTrue
		annChanged = true
	}

	extraGPUs := gpuExtraResources(wctx.cfg)
	// Defer CNI/Spiderpool and security.workspace.scclabs.dev/* grant annotations
	// to PodMutator so direct user-authored CNI/MIG grants on workload templates
	// are always rejected.
	specChanged := applyInstanceTypeToPodSpecWithConfig(podSpec, tmplAnns, it, rdmaRequested, false, ensureSpecSnap, wctx.cfg, extraGPUs...)
	ensureSpecSnap()
	if enforceAcceleratorDeviceIsolation(podSpec, wctx.cfg) {
		specChanged = true
	}
	if !wctx.trusted {
		if err := validateFinalRuntimeClass(podSpec, isMIGInstanceType(it), wctx.cfg, extraGPUs...); err != nil {
			return false, false, err
		}
	}

	if !labelChanged && !annChanged && !specChanged && !queueAligned {
		return false, rdmaRequested, nil
	}

	beforeLen := len(wctx.ops)
	if labelChanged || annChanged || queueAligned {
		diffTemplateMetadata(&wctx.ops, entry.jsonPtr, entry.hasMetadata, origLabels, *tmplLabels, origAnns, *tmplAnns)
	}
	if specChanged || queueAligned {
		appendPodSpecPatches(&wctx.ops, entry.jsonPtr+"/spec", origSpec, podSpec)
	}
	return len(wctx.ops) > beforeLen, rdmaRequested, nil
}

// shouldStampTrustedWorkload enforces S6: trusted-workload="true" is only stamped
// on CREATE by a trusted caller, and on UPDATE is only preserved when oldObject
// already carried trusted-workload="true" (preventing confused-deputy privilege
// escalation when a trusted controller patches a tenant-owned workload).
func shouldStampTrustedWorkload(wctx *workloadMutationContext, tmplPath string) bool {
	if !wctx.trusted {
		return false
	}
	if wctx.operation != admissionv1.Update {
		return true
	}
	if wctx.oldEnv != nil && wctx.oldEnv.Metadata.Annotations[naming.AnnotationTrustedWorkload] == valueTrue {
		return true
	}
	for i := range wctx.oldTemplates {
		if wctx.oldTemplates[i].path == tmplPath &&
			wctx.oldTemplates[i].annotations[naming.AnnotationTrustedWorkload] == valueTrue {
			return true
		}
	}
	return false
}

func (m *WorkloadMutator) mutatePodTemplateWithoutInstanceType(
	ctx context.Context,
	wctx *workloadMutationContext,
	entry *extractedTemplate,
	podSpec *corev1.PodSpec,
	origSpec *podSpecPatchSnapshot,
	ensureSpecSnap, ensureLabelsWritable, ensureAnnsWritable func(),
	origLabels map[string]string,
	tmplLabels *map[string]string,
	origAnns map[string]string,
	tmplAnns *map[string]string,
	rdmaRequested bool,
	queueAligned bool,
) (bool, bool, error) {
	annChanged := false
	if shouldStampTrustedWorkload(wctx, entry.path) && (*tmplAnns)[naming.AnnotationTrustedWorkload] != valueTrue {
		ensureAnnsWritable()
		(*tmplAnns)[naming.AnnotationTrustedWorkload] = valueTrue
		annChanged = true
	}
	if !wctx.optionalIT {
		if !wctx.trusted {
			return false, false, denyErr(reasonInstanceTypeMissing, "workload must specify %s in labels", naming.LabelInstanceType)
		}
		if !queueAligned && !annChanged {
			return false, rdmaRequested, nil
		}
		beforeLen := len(wctx.ops)
		diffTemplateMetadata(&wctx.ops, entry.jsonPtr, entry.hasMetadata, origLabels, *tmplLabels, origAnns, *tmplAnns)
		if queueAligned {
			appendPodSpecPatches(&wctx.ops, entry.jsonPtr+"/spec", origSpec, podSpec)
		}
		return len(wctx.ops) > beforeLen, rdmaRequested, nil
	}

	ensureSpecSnap()
	optChanged, err := applyOptionalNativePodSpec(ctx, m.catalogReader(), podSpec, tmplAnns, rdmaRequested, false, wctx.cfg)
	if err != nil {
		return false, false, err
	}
	if enforceAcceleratorDeviceIsolation(podSpec, wctx.cfg) {
		optChanged = true
	}
	if !wctx.trusted {
		if err := validateFinalRuntimeClass(podSpec, false, wctx.cfg, gpuExtraResources(wctx.cfg)...); err != nil {
			return false, false, err
		}
	}
	labelChanged := false
	if rdmaRequested && (*tmplLabels)[naming.LabelNetworkRDMA] == "" {
		ensureLabelsWritable()
		(*tmplLabels)[naming.LabelNetworkRDMA] = valueTrue
		labelChanged = true
	}
	if !optChanged && !labelChanged && !annChanged && !queueAligned {
		return false, rdmaRequested, nil
	}
	beforeLen := len(wctx.ops)
	if labelChanged || annChanged || queueAligned {
		diffTemplateMetadata(&wctx.ops, entry.jsonPtr, entry.hasMetadata, origLabels, *tmplLabels, origAnns, *tmplAnns)
	}
	if optChanged || queueAligned {
		appendPodSpecPatches(&wctx.ops, entry.jsonPtr+"/spec", origSpec, podSpec)
	}
	return len(wctx.ops) > beforeLen, rdmaRequested, nil
}

func validateTenantPodTemplateSpec(ps *corev1.PodSpec, opts tenantPodValidateOpts, cfg *platform.Config) error {
	if ps.HostNetwork {
		return fmt.Errorf("spec.hostNetwork is forbidden in Workspace namespaces; enable Multus/Spiderpool RDMA via %s=true on a multi-node workload", naming.LabelNetworkRDMA)
	}
	if ps.HostPID || ps.HostIPC || (ps.HostUsers != nil && !*ps.HostUsers) {
		return fmt.Errorf("hostPID, hostIPC, and hostUsers=false are forbidden in Workspace namespaces")
	}
	if ps.NodeName != "" {
		return fmt.Errorf("spec.nodeName cannot be set directly in Workspace namespaces")
	}
	if len(ps.Overhead) > 0 {
		return fmt.Errorf("spec.overhead cannot be set directly in Workspace namespaces")
	}
	saName := strings.TrimSpace(ps.ServiceAccountName)
	legacySA := strings.TrimSpace(ps.DeprecatedServiceAccount)
	for _, candidateSA := range []string{saName, legacySA} {
		if naming.IsManagedAgentSAName(candidateSA) && opts.devBoxOwnerName == "" &&
			(!opts.allowAgentViewSA || candidateSA != naming.ServiceAccountAgentView) {
			return fmt.Errorf("spec.serviceAccountName %q is reserved for trusted platform controllers", candidateSA)
		}
		if opts.isAgentRunner && candidateSA != "" && candidateSA != "default" {
			return fmt.Errorf("ws-agent-runner workloads may only use the default ServiceAccount, not %q", candidateSA)
		}
	}
	if opts.isAgentRunner {
		if ps.AutomountServiceAccountToken != nil && *ps.AutomountServiceAccountToken {
			return fmt.Errorf("ws-agent-runner workloads cannot set automountServiceAccountToken=true")
		}
		if err := validateAgentRunnerNoSecretRefs(ps); err != nil {
			return err
		}
	}
	if ps.RuntimeClassName != nil && !isAllowedRuntimeClass(*ps.RuntimeClassName, cfg) {
		return fmt.Errorf("runtimeClassName %q is not allowed in Workspace namespaces", *ps.RuntimeClassName)
	}
	if err := validateTenantPriorityClassWithAllowed(ps.PriorityClassName, opts.kueueEnabled, opts.allowedPriorityClasses); err != nil {
		return err
	}
	if err := validateTenantTolerations(ps.Tolerations, opts); err != nil {
		return err
	}
	if err := validateTenantPodSecurityContextWithOpts(ps.SecurityContext, opts.devBoxOwnerName != ""); err != nil {
		return err
	}
	if err := validateTenantVolumesForOpts(ps.Volumes, opts, cfg); err != nil {
		return err
	}
	for i := range ps.InitContainers {
		if err := validateTenantContainer(&ps.InitContainers[i], cfg); err != nil {
			return err
		}
	}
	for i := range ps.Containers {
		if err := validateTenantContainerWithOpts(&ps.Containers[i], cfg, opts.devBoxOwnerName != ""); err != nil {
			return err
		}
	}
	return validateTenantEphemeralContainers(ps.EphemeralContainers, cfg)
}

func validateTenantPriorityClassWithAllowed(name string, kueueEnabled bool, workspaceAllowed []string) error {
	if kueueEnabled {
		if !slices.Contains(allowedPriorityClasses, name) {
			return fmt.Errorf("priorityClassName %q is not allowed in Workspace namespaces", name)
		}
		if name != "" && len(workspaceAllowed) > 0 && !slices.Contains(workspaceAllowed, name) {
			return fmt.Errorf("priorityClassName %q is not allowed by Workspace allowedPriorityClasses (%s)", name, strings.Join(workspaceAllowed, ", "))
		}
		return nil
	}
	if strings.HasPrefix(name, "system-") {
		return fmt.Errorf("priorityClassName %q is reserved for Kubernetes system components", name)
	}
	if name != "" && len(workspaceAllowed) > 0 && !slices.Contains(workspaceAllowed, name) {
		return fmt.Errorf("priorityClassName %q is not allowed by Workspace allowedPriorityClasses (%s)", name, strings.Join(workspaceAllowed, ", "))
	}
	return nil
}

func tolerationMatchesAllowed(tol, allowed corev1.Toleration) bool {
	if tol.Key != allowed.Key || tol.Value != allowed.Value || tol.Effect != allowed.Effect {
		return false
	}
	opA := tol.Operator
	if opA == "" {
		opA = corev1.TolerationOpEqual
	}
	opB := allowed.Operator
	if opB == "" {
		opB = corev1.TolerationOpEqual
	}
	if opA != opB {
		return false
	}
	if tol.TolerationSeconds == nil && allowed.TolerationSeconds == nil {
		return true
	}
	if tol.TolerationSeconds == nil || allowed.TolerationSeconds == nil {
		return false
	}
	return *tol.TolerationSeconds == *allowed.TolerationSeconds
}

func tolerationSliceContains(allowed []corev1.Toleration, tol corev1.Toleration) bool {
	for i := range allowed {
		if tolerationMatchesAllowed(tol, allowed[i]) {
			return true
		}
	}
	return false
}

func validateTenantTolerations(tolerations []corev1.Toleration, opts tenantPodValidateOpts) error {
	for i := range tolerations {
		tol := &tolerations[i]
		if tol.Key == "" && tol.Operator == corev1.TolerationOpExists {
			return fmt.Errorf("wildcard Exists toleration is forbidden in Workspace namespaces")
		}
		if slices.Contains(forbiddenTolerationKeys, tol.Key) {
			return fmt.Errorf("toleration for %q is forbidden in Workspace namespaces", tol.Key)
		}
		if strings.HasPrefix(tol.Key, "workspace.scclabs.dev/") &&
			!opts.allowPoolTolerations && !tolerationSliceContains(opts.existingPoolTols, *tol) {
			return fmt.Errorf("toleration for %q is platform-managed and forbidden in Workspace namespaces", tol.Key)
		}
	}
	return nil
}

func collectExistingPoolTolerationsEnv(
	oldEnv *workloadEnvelope,
	oldTemplates []extractedTemplate,
) ([]corev1.Toleration, map[string][]corev1.Toleration) {
	if oldEnv == nil || !bytes.Contains(oldEnv.Spec, workspacePrefixBytes) {
		return nil, nil
	}
	var out []corev1.Toleration
	var byPath map[string][]corev1.Toleration
	appendTols := func(tols []corev1.Toleration, path string) {
		for i := range tols {
			if !strings.HasPrefix(tols[i].Key, "workspace.scclabs.dev/") {
				continue
			}
			if !tolerationSliceContains(out, tols[i]) {
				out = append(out, tols[i])
			}
			if path != "" {
				if byPath == nil {
					byPath = make(map[string][]corev1.Toleration, len(oldTemplates))
				}
				if !tolerationSliceContains(byPath[path], tols[i]) {
					byPath[path] = append(byPath[path], tols[i])
				}
			}
		}
	}
	decodeSpecTols := func(specRaw json.RawMessage, path string) {
		if !bytes.Contains(specRaw, workspacePrefixBytes) {
			return
		}
		var partial struct {
			Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
		}
		if err := json.Unmarshal(specRaw, &partial); err == nil {
			appendTols(partial.Tolerations, path)
		}
	}
	for i := range oldTemplates {
		p := oldTemplates[i].path
		switch {
		case oldTemplates[i].podSpec != nil:
			appendTols(oldTemplates[i].podSpec.Tolerations, p)
		case len(oldTemplates[i].tolerations) > 0:
			appendTols(oldTemplates[i].tolerations, p)
		case len(oldTemplates[i].specRaw) > 0:
			decodeSpecTols(oldTemplates[i].specRaw, p)
		}
	}
	switch oldEnv.Kind {
	case kindTrainJob:
		var spec struct {
			PodTemplateOverrides []struct {
				Spec json.RawMessage `json:"spec,omitempty"`
			} `json:"podTemplateOverrides,omitempty"`
			RuntimePatches []any `json:"runtimePatches,omitempty"`
		}
		if err := json.Unmarshal(oldEnv.Spec, &spec); err == nil {
			for i := range spec.PodTemplateOverrides {
				decodeSpecTols(spec.PodTemplateOverrides[i].Spec, "")
			}
			if len(spec.RuntimePatches) > 0 {
				var walkTols func(v any)
				walkTols = func(v any) {
					switch t := v.(type) {
					case map[string]any:
						if rawTols, ok := t["tolerations"]; ok && rawTols != nil {
							if b, mErr := json.Marshal(rawTols); mErr == nil {
								var tols []corev1.Toleration
								if uErr := json.Unmarshal(b, &tols); uErr == nil {
									appendTols(tols, "")
								}
							}
						}
						for _, child := range t {
							walkTols(child)
						}
					case []any:
						for _, child := range t {
							walkTols(child)
						}
					}
				}
				walkTols(spec.RuntimePatches)
			}
		}
	case kindDevBox:
		decodeSpecTols(oldEnv.Spec, "")
	}
	return out, byPath
}

func validateTenantVolumes(volumes []corev1.Volume, cfg *platform.Config) error {
	return validateTenantVolumesWithOpts(volumes, false, cfg)
}

func validateTenantVolumesWithOpts(volumes []corev1.Volume, isAgentRunner bool, cfg *platform.Config) error {
	return validateTenantVolumesForOpts(volumes, tenantPodValidateOpts{isAgentRunner: isAgentRunner}, cfg)
}

func validateTenantVolumesForOpts(volumes []corev1.Volume, opts tenantPodValidateOpts, cfg *platform.Config) error {
	for i := range volumes {
		v := &volumes[i]
		if !isAllowedVolume(v) {
			return fmt.Errorf("volume %q uses a forbidden volume source in Workspace namespaces", v.Name)
		}
		if v.PersistentVolumeClaim != nil {
			claimName := strings.TrimSpace(v.PersistentVolumeClaim.ClaimName)
			if isReservedTenantPVCName(claimName, cfg) {
				isOwnDevBoxPVC := (opts.allowDevBoxHelperPVC &&
					(strings.HasSuffix(claimName, "-rootdisk") || strings.HasSuffix(claimName, "-docker"))) ||
					(opts.devBoxOwnerName != "" &&
						(claimName == opts.devBoxOwnerName+"-rootdisk" || claimName == opts.devBoxOwnerName+"-docker"))
				if !isOwnDevBoxPVC {
					return fmt.Errorf("volume %q: mounting reserved managed PVC %q is forbidden in Workspace namespaces", v.Name, v.PersistentVolumeClaim.ClaimName)
				}
			}
		}
		if v.Ephemeral != nil {
			if opts.isAgentRunner {
				return fmt.Errorf("volume %q: ws-agent-runner workloads cannot use generic ephemeral PVC volumes", v.Name)
			}
			if v.Ephemeral.VolumeClaimTemplate != nil {
				spec := v.Ephemeral.VolumeClaimTemplate.Spec
				if spec.DataSource != nil && spec.DataSource.Kind == kindPersistentVolumeClaim &&
					isReservedTenantPVCName(strings.TrimSpace(spec.DataSource.Name), cfg) {
					return fmt.Errorf("volume %q: cloning reserved managed PVC %q is forbidden in Workspace namespaces", v.Name, spec.DataSource.Name)
				}
				if spec.DataSourceRef != nil && spec.DataSourceRef.Kind == kindPersistentVolumeClaim &&
					isReservedTenantPVCName(strings.TrimSpace(spec.DataSourceRef.Name), cfg) {
					return fmt.Errorf("volume %q: cloning reserved managed PVC %q is forbidden in Workspace namespaces", v.Name, spec.DataSourceRef.Name)
				}
			}
		}
		if opts.isAgentRunner && v.Projected != nil {
			for j := range v.Projected.Sources {
				if v.Projected.Sources[j].ServiceAccountToken != nil {
					return fmt.Errorf("volume %q: ws-agent-runner workloads cannot mount projected serviceAccountToken volumes", v.Name)
				}
			}
		}
		if v.EmptyDir != nil && v.EmptyDir.Medium == corev1.StorageMediumMemory {
			if v.EmptyDir.SizeLimit == nil || v.EmptyDir.SizeLimit.Sign() <= 0 {
				if !opts.allowOverlayShmEmptyDir || v.EmptyDir.SizeLimit != nil {
					return fmt.Errorf("volume %q: emptyDir with medium=Memory must specify a positive sizeLimit", v.Name)
				}
			}
		}
	}
	return nil
}

const (
	agentMaxReplicas       int32 = 5
	agentMaxJobParallelism int32 = 4
	agentMaxJobCompletions int32 = 10
)

func validateAgentRunnerWorkload(
	req admission.Request,
	env, oldEnv *workloadEnvelope,
	templates []extractedTemplate,
	cronMeta *cronJobMetaState,
	cfg *platform.Config,
) string {
	callerPod := callerPodNameFromUserExtra(req.UserInfo.Extra)
	if req.Operation == admissionv1.Update && oldEnv != nil {
		if managedBy := oldEnv.Metadata.Labels[naming.LabelManagedBy]; managedBy != "" && isProtectedManagedBy(managedBy, cfg) {
			return fmt.Sprintf("ws-agent-runner cannot update platform-managed workload (managed-by=%s)", managedBy)
		}
		if callerPod != "" {
			if oldEnv.Metadata.Labels[naming.LabelAgentOwnerPod] != callerPod || env.Metadata.Labels[naming.LabelAgentOwnerPod] != callerPod {
				return fmt.Sprintf("ws-agent-runner pod %q may only update workloads carrying immutable %s=%s", callerPod, naming.LabelAgentOwnerPod, callerPod)
			}
			if cronMeta != nil && cronMeta.labels[naming.LabelAgentOwnerPod] != callerPod {
				return fmt.Sprintf("ws-agent-runner CronJob jobTemplate must carry %s=%s", naming.LabelAgentOwnerPod, callerPod)
			}
			for i := range templates {
				if templates[i].labels[naming.LabelAgentOwnerPod] != callerPod {
					return fmt.Sprintf("ws-agent-runner workload PodTemplate must carry %s=%s", naming.LabelAgentOwnerPod, callerPod)
				}
			}
		}
	}
	switch env.Kind {
	case kindDeployment, kindReplicaSet, kindStatefulSet:
		var s struct {
			Replicas             *int32            `json:"replicas,omitempty"`
			VolumeClaimTemplates []json.RawMessage `json:"volumeClaimTemplates,omitempty"`
		}
		if err := json.Unmarshal(env.Spec, &s); err == nil {
			if s.Replicas != nil && *s.Replicas > agentMaxReplicas {
				return fmt.Sprintf("ws-agent-runner %s replicas %d exceeds maximum allowed (%d)", env.Kind, *s.Replicas, agentMaxReplicas)
			}
			if env.Kind == kindStatefulSet && len(s.VolumeClaimTemplates) > 0 {
				return "ws-agent-runner StatefulSet cannot specify spec.volumeClaimTemplates"
			}
		}
	case kindJob:
		var s struct {
			Parallelism *int32 `json:"parallelism,omitempty"`
			Completions *int32 `json:"completions,omitempty"`
		}
		if err := json.Unmarshal(env.Spec, &s); err == nil {
			if s.Parallelism != nil && *s.Parallelism > agentMaxJobParallelism {
				return fmt.Sprintf("ws-agent-runner Job parallelism %d exceeds maximum allowed (%d)", *s.Parallelism, agentMaxJobParallelism)
			}
			if s.Completions != nil && *s.Completions > agentMaxJobCompletions {
				return fmt.Sprintf("ws-agent-runner Job completions %d exceeds maximum allowed (%d)", *s.Completions, agentMaxJobCompletions)
			}
		}
	case kindCronJob:
		var s struct {
			JobTemplate struct {
				Spec struct {
					Parallelism *int32 `json:"parallelism,omitempty"`
					Completions *int32 `json:"completions,omitempty"`
				} `json:"spec"`
			} `json:"jobTemplate"`
		}
		if err := json.Unmarshal(env.Spec, &s); err == nil {
			if s.JobTemplate.Spec.Parallelism != nil && *s.JobTemplate.Spec.Parallelism > agentMaxJobParallelism {
				return fmt.Sprintf("ws-agent-runner CronJob jobTemplate parallelism %d exceeds maximum allowed (%d)", *s.JobTemplate.Spec.Parallelism, agentMaxJobParallelism)
			}
			if s.JobTemplate.Spec.Completions != nil && *s.JobTemplate.Spec.Completions > agentMaxJobCompletions {
				return fmt.Sprintf("ws-agent-runner CronJob jobTemplate completions %d exceeds maximum allowed (%d)", *s.JobTemplate.Spec.Completions, agentMaxJobCompletions)
			}
		}
	}
	return ""
}

func envReplicasZero(specRaw json.RawMessage) bool {
	var s struct {
		Replicas *int32 `json:"replicas,omitempty"`
	}
	return json.Unmarshal(specRaw, &s) == nil && s.Replicas != nil && *s.Replicas == 0
}

func workloadDeclaresRDMA(obj *unstructured.Unstructured, topLabels, topAnns map[string]string) bool {
	if obj == nil {
		return false
	}
	if obj.GetKind() == kindLeaderWorkerSet {
		leaderTmpl, _, _ := unstructured.NestedMap(obj.Object, "spec", "leaderWorkerTemplate", "leaderTemplate")
		workerTmpl, _, _ := unstructured.NestedMap(obj.Object, "spec", "leaderWorkerTemplate", "workerTemplate")
		return mapTemplateHasRDMA(leaderTmpl, topLabels, topAnns) || mapTemplateHasRDMA(workerTmpl, topLabels, topAnns)
	}
	tmpl, _, _ := unstructured.NestedMap(obj.Object, "spec", "template")
	return mapTemplateHasRDMA(tmpl, topLabels, topAnns)
}

func stampWorkloadAgentOwner(
	req admission.Request,
	env *workloadEnvelope,
	cronMeta *cronJobMetaState,
	nsName string,
	trusted bool,
) (bool, string) {
	agentRunner := !trusted && isAgentRunnerCaller(req.UserInfo.Username, nsName)
	if !agentRunner || req.Operation != admissionv1.Create {
		return agentRunner, ""
	}
	agentOwnerPod := callerPodNameFromUserExtra(req.UserInfo.Extra)
	if agentOwnerPod == "" {
		return agentRunner, ""
	}
	if env.Metadata.Labels == nil {
		env.Metadata.Labels = map[string]string{}
	}
	env.Metadata.Labels[naming.LabelAgentOwnerPod] = agentOwnerPod
	if cronMeta != nil {
		if cronMeta.labels == nil {
			cronMeta.labels = map[string]string{}
		}
		cronMeta.labels[naming.LabelAgentOwnerPod] = agentOwnerPod
	}
	return agentRunner, agentOwnerPod
}

func checkAgentScaleGuard(parent *unstructured.Unstructured, replicas int32, callerPod string, cfg *platform.Config) string {
	labels := parent.GetLabels()
	if managedBy := labels[naming.LabelManagedBy]; managedBy != "" && isProtectedManagedBy(managedBy, cfg) {
		return fmt.Sprintf("ws-agent-runner cannot scale platform-managed workload (managed-by=%s)", managedBy)
	}
	if callerPod != "" && labels[naming.LabelAgentOwnerPod] != callerPod {
		return fmt.Sprintf("ws-agent-runner pod %q may only scale workloads carrying %s=%s", callerPod, naming.LabelAgentOwnerPod, callerPod)
	}
	if replicas > agentMaxReplicas {
		return fmt.Sprintf("ws-agent-runner scale replicas %d exceeds maximum allowed (%d)", replicas, agentMaxReplicas)
	}
	return ""
}

func isProtectedManagedBy(val string, cfg *platform.Config) bool {
	if val == naming.ManagedBy {
		return true
	}
	if cfg == nil {
		return false
	}
	for _, raw := range cfg.Security.ProtectedManagedBy {
		if strings.TrimSpace(raw) == val {
			return true
		}
	}
	return false
}

func validateTenantEphemeralContainers(containers []corev1.EphemeralContainer, cfg *platform.Config) error {
	for i := range containers {
		ec := &containers[i]
		if err := validateTenantContainer(&corev1.Container{
			Name:            ec.Name,
			Ports:           ec.Ports,
			Env:             ec.Env,
			EnvFrom:         ec.EnvFrom,
			SecurityContext: ec.SecurityContext,
		}, cfg); err != nil {
			return err
		}
	}
	return nil
}

func validateTenantPodSecurityContext(psc *corev1.PodSecurityContext) error {
	return validateTenantPodSecurityContextWithOpts(psc, false)
}

func validateTenantPodSecurityContextWithOpts(psc *corev1.PodSecurityContext, allowDevBoxPingSysctl bool) error {
	if psc == nil {
		return nil
	}
	if psc.SeccompProfile != nil && psc.SeccompProfile.Type == corev1.SeccompProfileTypeUnconfined {
		return fmt.Errorf("pod seccompProfile.type=Unconfined is forbidden in Workspace namespaces")
	}
	if psc.AppArmorProfile != nil && psc.AppArmorProfile.Type == corev1.AppArmorProfileTypeUnconfined {
		return fmt.Errorf("pod appArmorProfile.type=Unconfined is forbidden in Workspace namespaces")
	}
	if psc.SELinuxOptions != nil {
		return fmt.Errorf("pod seLinuxOptions is forbidden in Workspace namespaces")
	}
	if len(psc.Sysctls) > 0 {
		if !allowDevBoxPingSysctl {
			return fmt.Errorf("pod sysctls are forbidden in Workspace namespaces")
		}
		for i := range psc.Sysctls {
			if psc.Sysctls[i].Name != "net.ipv4.ping_group_range" {
				return fmt.Errorf("pod sysctl %q is forbidden in Workspace namespaces", psc.Sysctls[i].Name)
			}
		}
	}
	return nil
}

func isAllowedVolume(v *corev1.Volume) bool {
	hasAllowed := v.EmptyDir != nil ||
		v.PersistentVolumeClaim != nil ||
		v.ConfigMap != nil ||
		v.Secret != nil ||
		v.DownwardAPI != nil ||
		v.Projected != nil ||
		v.Ephemeral != nil
	if !hasAllowed {
		return false
	}
	return v.VolumeSource == corev1.VolumeSource{
		EmptyDir:              v.EmptyDir,
		PersistentVolumeClaim: v.PersistentVolumeClaim,
		ConfigMap:             v.ConfigMap,
		Secret:                v.Secret,
		DownwardAPI:           v.DownwardAPI,
		Projected:             v.Projected,
		Ephemeral:             v.Ephemeral,
	}
}

func validateTenantContainer(c *corev1.Container, cfg *platform.Config) error {
	return validateTenantContainerWithOpts(c, cfg, false)
}

func validateTenantContainerWithOpts(c *corev1.Container, cfg *platform.Config, allowDevBoxPOSIXCaps bool) error {
	for i := range c.Ports {
		if c.Ports[i].HostPort != 0 {
			return fmt.Errorf("container %q: hostPort is forbidden in Workspace namespaces", c.Name)
		}
	}
	for i := range c.Env {
		if isForbiddenAcceleratorEnvVar(c.Env[i], cfg) {
			return fmt.Errorf("container %q: env %q is forbidden in Workspace namespaces", c.Name, c.Env[i].Name)
		}
	}
	for i := range c.EnvFrom {
		if isForbiddenAcceleratorEnvPrefix(c.EnvFrom[i].Prefix, cfg) {
			return fmt.Errorf("container %q: envFrom prefix %q is forbidden in Workspace namespaces", c.Name, c.EnvFrom[i].Prefix)
		}
	}
	sc := c.SecurityContext
	if sc == nil {
		return nil
	}
	if sc.Privileged != nil && *sc.Privileged {
		return fmt.Errorf("container %q: privileged containers are forbidden in Workspace namespaces", c.Name)
	}
	if sc.AllowPrivilegeEscalation != nil && *sc.AllowPrivilegeEscalation {
		return fmt.Errorf("container %q: allowPrivilegeEscalation=true is forbidden in Workspace namespaces", c.Name)
	}
	if sc.ProcMount != nil && *sc.ProcMount == corev1.UnmaskedProcMount {
		return fmt.Errorf("container %q: procMount=Unmasked is forbidden in Workspace namespaces", c.Name)
	}
	if sc.SeccompProfile != nil && sc.SeccompProfile.Type == corev1.SeccompProfileTypeUnconfined {
		return fmt.Errorf("container %q: seccompProfile.type=Unconfined is forbidden in Workspace namespaces", c.Name)
	}
	if sc.AppArmorProfile != nil && sc.AppArmorProfile.Type == corev1.AppArmorProfileTypeUnconfined {
		return fmt.Errorf("container %q: appArmorProfile.type=Unconfined is forbidden in Workspace namespaces", c.Name)
	}
	if sc.SELinuxOptions != nil {
		return fmt.Errorf("container %q: seLinuxOptions is forbidden in Workspace namespaces", c.Name)
	}
	if sc.Capabilities != nil && len(sc.Capabilities.Add) > 0 {
		if allowDevBoxPOSIXCaps &&
			sc.AllowPrivilegeEscalation != nil && !*sc.AllowPrivilegeEscalation &&
			slices.Contains(sc.Capabilities.Drop, "ALL") {
			for _, capName := range sc.Capabilities.Add {
				if !isAllowedDevBoxPOSIXCapability(capName) {
					return fmt.Errorf(
						"container %q: adding capability %q is forbidden under PSA baseline; RDMA memlock is provided via node RLIMIT_MEMLOCK",
						c.Name, capName,
					)
				}
			}
			return nil
		}
		return fmt.Errorf(
			"container %q: adding capability %q is forbidden under PSA baseline; RDMA memlock is provided via node RLIMIT_MEMLOCK",
			c.Name, sc.Capabilities.Add[0],
		)
	}
	return nil
}

func resolveTemplateRDMA(tmplLabels, tmplAnns, topLabels, topAnns map[string]string) (bool, error) {
	if tmplLabels[naming.LabelNetworkRDMA] != "" || tmplAnns[naming.LabelNetworkRDMA] != "" {
		return parseRDMARequest(tmplLabels, tmplAnns)
	}
	return parseRDMARequest(topLabels, topAnns)
}

type podTemplateEntry struct {
	path    string
	jsonPtr string
	tmpl    map[string]any
}

func walkForPodTemplates(node any, curPath, curPtr string, out *[]podTemplateEntry) {
	switch cur := node.(type) {
	case map[string]any:
		if isPodTemplate(cur) {
			*out = append(*out, podTemplateEntry{path: curPath, jsonPtr: curPtr, tmpl: cur})
			return
		}
		for _, k := range slices.Sorted(maps.Keys(cur)) {
			walkForPodTemplates(cur[k], curPath+"."+k, curPtr+"/"+escapeJSONPointer(k), out)
		}
	case []any:
		for i, item := range cur {
			idx := strconv.Itoa(i)
			walkForPodTemplates(item, curPath+"["+idx+"]", curPtr+"/"+idx, out)
		}
	}
}

func isPodTemplate(m map[string]any) bool {
	spec, ok := m["spec"].(map[string]any)
	if !ok {
		return false
	}
	_, hasContainers := spec["containers"]
	return hasContainers
}

func stringMapAt(obj map[string]any, fields ...string) map[string]string {
	raw, found, err := unstructured.NestedStringMap(obj, fields...)
	if err != nil || !found {
		return nil
	}
	return raw
}
