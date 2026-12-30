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

// Package webhook provides admission mutators that inject Workspace default
// Kueue queues, enforce authoritative InstanceType resource alignment,
// configure Multus/Spiderpool RDMA networking, and enforce baseline security
// defaults on managed Workspace workloads and Pods.
package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"gomodules.xyz/jsonpatch/v2"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/capacity"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/internal/template"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims;persistentvolumes,verbs=get;list;watch
// +kubebuilder:rbac:groups=agents.x-k8s.io,resources=sandboxes,verbs=get;list;watch
// +kubebuilder:rbac:groups=apps,resources=daemonsets;deployments;replicasets;statefulsets,verbs=get;list;watch
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch
// +kubebuilder:rbac:groups=devbox.scclabs.dev,resources=devboxes,verbs=get;list;watch
// +kubebuilder:rbac:groups=extensions.agents.x-k8s.io,resources=sandboxtemplates,verbs=get;list;watch
// +kubebuilder:rbac:groups=jobset.x-k8s.io,resources=jobsets,verbs=get;list;watch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=resourceflavors;workloads,verbs=get;list;watch
// +kubebuilder:rbac:groups=kubeflow.org,resources=jaxjobs;mpijobs;paddlejobs;pytorchjobs;tfjobs;xgboostjobs,verbs=get;list;watch
// +kubebuilder:rbac:groups=trainer.kubeflow.org,resources=trainjobs,verbs=get;list;watch
// +kubebuilder:rbac:groups=leaderworkerset.x-k8s.io,resources=leaderworkersets,verbs=get;list;watch
// +kubebuilder:rbac:groups=ray.io,resources=rayclusters;rayjobs,verbs=get;list;watch
// +kubebuilder:rbac:groups=scheduling.k8s.io,resources=priorityclasses,verbs=get;list;watch

const (
	labelKueueQueueName  = "kueue.x-k8s.io/queue-name"
	labelWorkloadRole    = "devbox.scclabs.dev/workload-role"
	workloadRoleHelper   = "helper"
	devBoxMetadataPrefix = "devbox.scclabs.dev/"
	kindJob              = "Job"
	// minDefaultJobTTLSeconds is the floor for a Namespace-projected default
	// batch/v1 Job ttlSecondsAfterFinished.
	minDefaultJobTTLSeconds  = 60
	kindCronJob              = "CronJob"
	kindJobSet               = "JobSet"
	kindTrainJob             = "TrainJob"
	kindMPIJob               = "MPIJob"
	kindPyTorchJob           = "PyTorchJob"
	kindTFJob                = "TFJob"
	kindPaddleJob            = "PaddleJob"
	kindXGBoostJob           = "XGBoostJob"
	kindJAXJob               = "JAXJob"
	kindDeployment           = "Deployment"
	kindReplicaSet           = "ReplicaSet"
	kindStatefulSet          = "StatefulSet"
	kindDaemonSet            = "DaemonSet"
	kindLeaderWorkerSet      = "LeaderWorkerSet"
	kindRayCluster           = "RayCluster"
	kindRayJob               = "RayJob"
	kindSandbox              = "Sandbox"
	kindSandboxTemplate      = "SandboxTemplate"
	kindTrainingRuntime      = "TrainingRuntime"
	kindDevBox               = "DevBox"
	kindPod                  = "Pod"
	saJobController          = "system:serviceaccount:kube-system:job-controller"
	saDeploymentController   = "system:serviceaccount:kube-system:deployment-controller"
	saRSController           = "system:serviceaccount:kube-system:replicaset-controller"
	saSSController           = "system:serviceaccount:kube-system:statefulset-controller"
	saDSController           = "system:serviceaccount:kube-system:daemonset-controller"
	labelKueueManaged        = "kueue.x-k8s.io/managed"
	labelKueueWorkload       = "kueue.x-k8s.io/workload"
	labelKueueLocalQueueName = "kueue.x-k8s.io/local-queue-name"
	valueTrue                = "true"
	// runtimeClassNVIDIA is the RuntimeClass that exposes NVIDIA GPUs to a container.
	runtimeClassNVIDIA = "nvidia"
	// overlayNRIAnnotationPrefix namespaces Pod annotations consumed by the host overlay-nri plugin.
	overlayNRIAnnotationPrefix       = "overlay.nri.scclabs.dev/"
	overlayShmSizePercentAnnotPrefix = overlayNRIAnnotationPrefix + "shm-size-percent."
	// dockerNRIAnnotationPrefix and resviewNRIAnnotationPrefix namespace DevBox NRI plugin annotations.
	dockerNRIAnnotationPrefix  = "docker.nri.scclabs.dev/"
	resviewNRIAnnotationPrefix = "resview.nri.scclabs.dev/"
	shmMountPath               = "/dev/shm"

	primaryMinCPUMilli = int64(100)
	primaryMinMemBytes = int64(64 << 20)
	primaryMinEphBytes = int64(128 << 20)
)

var (
	// coreProtectedMetadataPrefixes are always reserved for platform controllers and webhooks.
	// Non-trusted callers may not set these keys on Workloads, PodTemplates, or Pods.
	coreProtectedMetadataPrefixes = []string{
		"security.workspace.scclabs.dev/",
		"k8s.v1.cni.cncf.io/",
		"v1.multus-cni.io/",
		"ipam.spidernet.io/",
		"cni.projectcalico.org/",
		"whereabouts.cni.cncf.io/",
		"k8s.ovn.org/",
	}

	// cniAnnotationPrefixes are stripped on non-trusted Pod CREATE before
	// authoritative RDMA/MIG injection so unknown CRDs cannot smuggle CNI/IPAM config.
	cniAnnotationPrefixes = []string{
		"k8s.v1.cni.cncf.io/",
		"v1.multus-cni.io/",
		"ipam.spidernet.io/",
		"cni.projectcalico.org/",
		"whereabouts.cni.cncf.io/",
		"k8s.ovn.org/",
		"security.workspace.scclabs.dev/",
	}

	defaultStrictSecondaryCPU = resource.MustParse("100m")
	defaultStrictSecondaryMem = resource.MustParse("128Mi")
	defaultStrictSecondaryEph = resource.MustParse("1Gi")
)

func isGatewayProtectedKey(key string, cfg *platform.Config) bool {
	if cfg != nil {
		return key == cfg.Gateway.EffectiveDedicatedWorkspaceLabel() ||
			key == cfg.Gateway.EffectiveDedicatedNamespaceLabel()
	}
	return key == platform.DefaultDedicatedWorkspaceLabel ||
		key == platform.DefaultDedicatedNamespaceLabel
}

func matchesConfiguredProtectedPrefixes(key string, cfg *platform.Config) bool {
	if cfg == nil {
		return false
	}
	for _, raw := range cfg.Security.ProtectedMetadataPrefixes {
		if p := strings.TrimSpace(raw); p != "" && strings.HasPrefix(key, p) {
			return true
		}
	}
	return false
}

func matchesConfiguredProtectedPodAnnotationPrefixes(key string, cfg *platform.Config) bool {
	if cfg == nil {
		return false
	}
	for _, raw := range cfg.Security.ProtectedPodAnnotationPrefixes {
		if p := strings.TrimSpace(raw); p != "" && strings.HasPrefix(key, p) {
			return true
		}
	}
	return false
}

func isConfiguredForbiddenCNIKey(key string, cfg *platform.Config) bool {
	if cfg == nil {
		return false
	}
	for _, raw := range cfg.InstanceTypes.RDMA.ForbiddenAnnotationKeys {
		if fk := strings.TrimSpace(raw); fk != "" && key == fk {
			return true
		}
	}
	return false
}

func matchesConfiguredCNIPrefixOrForbiddenKey(key string, cfg *platform.Config) bool {
	if cfg == nil {
		return false
	}
	for _, raw := range cfg.InstanceTypes.RDMA.AllowedAnnotationPrefixes {
		if p := strings.TrimSpace(raw); p != "" && strings.HasPrefix(key, p) {
			return true
		}
	}
	return isConfiguredForbiddenCNIKey(key, cfg)
}

func isCNIOrCoreProtectedPrefix(key string, cfg *platform.Config) bool {
	for _, p := range coreProtectedMetadataPrefixes {
		if strings.HasPrefix(key, p) {
			return true
		}
	}
	return matchesConfiguredCNIPrefixOrForbiddenKey(key, cfg)
}

func isExemptNamespaceSuffix(nsName string, cfg *platform.Config) bool {
	if cfg == nil {
		return false
	}
	for _, raw := range cfg.Security.ExemptNamespaceSuffixes {
		if suf := strings.TrimSpace(raw); suf != "" && strings.HasSuffix(nsName, suf) {
			return true
		}
	}
	return false
}

// PodMutator enforces InstanceType resource alignment, defaults the Kueue queue
// label on standalone/leaf-queued Pods, sets the GPU RuntimeClass, injects
// Multus/Spiderpool RDMA networking on verified multi-node workloads, and applies
// baseline security defaults (RuntimeDefault seccomp, drop NET_RAW).
type PodMutator struct {
	Client client.Reader
	// CatalogReader optionally provides a cached client.Reader for low-cardinality
	// catalog lookups (Namespace, InstanceType, StorageClass, ResourceQuota). Falls back to Client.
	CatalogReader client.Reader
	// MetadataReader optionally provides a zero-RTT PartialObjectMetadata informer cache
	// for Secret, Owner, and StorageClass lookups before falling back to Client.
	MetadataReader client.Reader
	Decoder        admission.Decoder
	// Config optionally provides platform-wide Optional-mode resource guardrails,
	// integration toggles, security allowlists, and CSI config mask rules.
	Config *platformloader.Loader
	// KueueEnabled controls whether default kueue.x-k8s.io/queue-name labels are
	// injected onto Pods without Kueue-suspended parents.
	KueueEnabled bool
	// EnabledIntegrations optionally gates optional integrations (e.g. "devbox")
	// to match startup flags / Helm release configuration.
	EnabledIntegrations map[string]bool
	// TrustedSAPrefixes optionally overrides controller ServiceAccount prefixes
	// permitted to submit standalone helper pods or platform serving pods directly.
	TrustedSAPrefixes []string
	// IdentityNamespaces lists dedicated identity namespaces (e.g. workspace-accounts,
	// workspace-managers) whose ServiceAccounts must never be treated as system controllers.
	IdentityNamespaces []string
	// QuotaCacheEnabled indicates CatalogReader has RBAC and informer caching for ResourceQuotas.
	QuotaCacheEnabled bool
	// SecretCacheEnabled indicates CatalogReader has RBAC and informer caching for managed Secrets.
	SecretCacheEnabled bool

	pvcCache    pvcMaskCache
	rdmaCache   rdmaOwnerCache
	ownerCache  ownerVerifyCache
	kueueCache  kueueWorkloadCache
	flavorCache resourceFlavorCache
}

func (m *PodMutator) catalogReader() client.Reader {
	return resolveCatalogReader(m.CatalogReader, m.Client)
}

func (m *PodMutator) quotaReader() client.Reader {
	if m.QuotaCacheEnabled && m.CatalogReader != nil {
		return m.CatalogReader
	}
	if m.Client != nil {
		return m.Client
	}
	return m.CatalogReader
}

func (m *PodMutator) secretReader() client.Reader {
	return resolveSecretReader(m.SecretCacheEnabled, m.CatalogReader, m.Client)
}

// Handle processes Pod admission mutation requests (CREATE and pods/ephemeralcontainers UPDATE).
func (m *PodMutator) Handle(ctx context.Context, req admission.Request) admission.Response {
	resp, reason := m.handle(ctx, req)
	observeAdmission(webhookNamePod, resp, reason)
	return resp
}

type podCallerContext struct {
	trusted                 bool
	allowedController       bool
	devBoxRef               *metav1.OwnerReference
	devBoxOwned             bool
	isDevBoxPod             bool
	devBoxOwnerName         string
	allowOverlayShmEmptyDir bool
}

func (m *PodMutator) resolvePodCallerContext(pod *corev1.Pod, username, nsName string, cfg *platform.Config) podCallerContext {
	devBoxRef := devBoxControllerOwnerRef(pod.OwnerReferences, cfg, m.EnabledIntegrations)
	devBoxOwned := devBoxRef != nil
	isDevBoxPod := devBoxOwned && isDevBoxCaller(username)
	devBoxOwnerName := ""
	if isDevBoxPod {
		devBoxOwnerName = devBoxRef.Name
	}
	return podCallerContext{
		trusted:                 isTrustedCallerForConfig(username, m.TrustedSAPrefixes, cfg, m.EnabledIntegrations) || isVerifiedPlatformServingPod(pod, username),
		allowedController:       isAllowedControllerCaller(username, nsName, m.IdentityNamespaces, cfg),
		devBoxRef:               devBoxRef,
		devBoxOwned:             devBoxOwned,
		isDevBoxPod:             isDevBoxPod,
		devBoxOwnerName:         devBoxOwnerName,
		allowOverlayShmEmptyDir: isDevBoxPod && cfg != nil && cfg.Integrations.OverlayNRI && podHasOverlayShmAnnotation(pod),
	}
}

func stampKueueAdmittedAnnotation(pod *corev1.Pod, info *kueueAdmittedWorkloadInfo) bool {
	if info == nil {
		return false
	}
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	if pod.Annotations[naming.AnnotationKueueAdmitted] == valueTrue {
		return false
	}
	pod.Annotations[naming.AnnotationKueueAdmitted] = valueTrue
	return true
}

func (m *PodMutator) validatePodCreate(
	ctx context.Context,
	pod *corev1.Pod,
	nsName, username string,
	nsInfo *admissionNamespaceInfo,
	pctx *podCallerContext,
	cfg *platform.Config,
) (*kueueAdmittedWorkloadInfo, string, string) {
	var kueueAdmittedInfo *kueueAdmittedWorkloadInfo
	if !pctx.trusted && !pctx.isDevBoxPod && pctx.allowedController && m.KueueEnabled && nsInfo.queueManaged {
		var kErr error
		kueueAdmittedInfo, kErr = m.verifyKueueAdmittedParent(ctx, pod, nsName, nsInfo, username, cfg)
		if kErr != nil {
			return nil, kErr.Error(), denyReason(kErr, reasonQueuePolicy)
		}
	}
	if denyMsg, reason := validateIncomingPod(
		pod, username, nsName, pctx.trusted, pctx.allowedController, m.KueueEnabled,
		nsInfo.allowedPriorityClasses, pctx.devBoxOwnerName, pctx.allowOverlayShmEmptyDir, kueueAdmittedInfo,
		cfg, m.EnabledIntegrations,
	); denyMsg != "" {
		return nil, denyMsg, reason
	}
	if !pctx.trusted {
		if err := m.validateNonTrustedPodRefs(ctx, pod, nsName, username, pctx.allowedController, pctx.devBoxOwnerName, cfg); err != nil {
			return nil, err.Error(), reasonSecurityGuard
		}
	}
	return kueueAdmittedInfo, "", ""
}

func (m *PodMutator) handle(ctx context.Context, req admission.Request) (admission.Response, string) {
	pod := &corev1.Pod{}
	if err := m.Decoder.Decode(req, pod); err != nil {
		return admission.Errored(http.StatusBadRequest, err), reasonInvalidRequest
	}

	nsName := req.Namespace
	if nsName == "" {
		nsName = pod.Namespace
	}
	if nsName == "" {
		return admission.Denied("pod namespace is required"), reasonInvalidRequest
	}
	cfg, cfgErr := loadPlatformConfig(ctx, m.Config)
	if cfgErr != nil {
		return admission.Errored(http.StatusInternalServerError, cfgErr), reasonInternalError
	}
	catReader := m.catalogReader()
	nsInfo, skip, err := lookupNamespaceAdmission(ctx, catReader, nsName, cfg)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err), reasonInternalError
	}
	if skip {
		return admission.Allowed("namespace is not a managed workspace workload namespace"), reasonNotManaged
	}

	pctx := m.resolvePodCallerContext(pod, req.UserInfo.Username, nsName, cfg)

	if req.Operation == admissionv1.Update && req.SubResource == "ephemeralcontainers" {
		return m.handleEphemeralContainersUpdate(ctx, req, pod, nsName, nsInfo, pctx.trusted, cfg)
	}

	if helperKey, ok := helperRoleLabelKey(pod.Labels, cfg, m.EnabledIntegrations); ok {
		if !isJobOwnedHelperPod(pod.OwnerReferences, req.UserInfo.Username) && !pctx.trusted {
			return admission.Denied(fmt.Sprintf(
				"label %s=%s is reserved for platform controllers",
				helperKey, workloadRoleHelper,
			)), reasonSecurityGuard
		}
		if helperKey == naming.LabelWorkloadRole || pctx.trusted {
			return admission.Allowed("helper pod is exempt from workspace mutation"), reasonExempt
		}
		return m.handleDevBoxHelperPod(ctx, catReader, pod, nsName, req.UserInfo.Username, nsInfo, cfg)
	}

	kueueAdmittedInfo, denyMsg, denyRes := m.validatePodCreate(ctx, pod, nsName, req.UserInfo.Username, nsInfo, &pctx, cfg)
	if denyMsg != "" {
		return admission.Denied(denyMsg), denyRes
	}

	origSnap := snapshotPod(pod)
	changed := applyTenantPodBaseline(pod, pctx.trusted, pctx.isDevBoxPod, cfg, m.EnabledIntegrations)
	if stampKueueAdmittedAnnotation(pod, kueueAdmittedInfo) {
		changed = true
	}
	agentViewHelper := isAgentViewHelperPod(pod, req.UserInfo.Username, cfg)
	agentRunner, agentChanged, agentDeny := applyPodAgentAccessLabels(req, pod, nsName, nsInfo, pctx.trusted, pctx.isDevBoxPod, agentViewHelper)
	if agentDeny != "" {
		return admission.Denied(agentDeny), reasonSecurityGuard
	}
	csiChanged, csiErr := m.applyPodEgressAndCSIMasks(ctx, catReader, nsName, pod, nsInfo, cfg)
	if csiErr != nil {
		return admission.Denied(csiErr.Error()), reasonSecurityGuard
	}
	if agentChanged || csiChanged {
		changed = true
	}

	if pctx.devBoxOwned && m.inheritDevBoxParentMetadata(ctx, pod, nsName, pctx.devBoxRef, nsInfo.queueManaged) {
		changed = true
	}

	isKueueCaller := strings.HasPrefix(req.UserInfo.Username, "system:serviceaccount:kueue-system:")
	qChanged, qErr := m.applyPodQueueAlignment(ctx, pod, nsInfo, req.UserInfo.Username, pctx.trusted, isKueueCaller, pctx.devBoxOwned, agentRunner, kueueAdmittedInfo, cfg)
	if qErr != nil {
		return admission.Denied(qErr.Error()), denyReason(qErr, reasonQueuePolicy)
	}
	if qChanged {
		changed = true
	}

	rdmaRequested, err := parseRDMARequest(pod.Labels, pod.Annotations)
	if err != nil {
		return admission.Denied(err.Error()), reasonRDMAPolicy
	}
	if rdmaRequested {
		if err := m.verifyPodMultiNodeOwner(ctx, nsName, pod.OwnerReferences); err != nil {
			return admission.Denied(err.Error()), reasonRDMAPolicy
		}
	}

	inferenceEPP, defaultIT, eppErr := m.resolvePodInferenceEPP(pod, req.UserInfo.Username, nsInfo.defaultInstanceType, rdmaRequested, cfg, &changed)
	if eppErr != nil {
		return admission.Denied(eppErr.Error()), denyReason(eppErr, reasonSecurityGuard)
	}
	itName := resolvePodInstanceTypeName(pod, defaultIT, pctx.trusted, &changed)
	if itName == "" {
		return m.handlePodWithoutInstanceType(ctx, req, nsInfo, cfg, &origSnap, pod, rdmaRequested, pctx.trusted, inferenceEPP, pctx.allowOverlayShmEmptyDir, changed)
	}
	return m.handlePodWithInstanceType(ctx, cfg, &origSnap, pod, itName, rdmaRequested, pctx.trusted, pctx.allowOverlayShmEmptyDir, changed)
}

func (m *PodMutator) handleDevBoxHelperPod(
	ctx context.Context,
	catReader client.Reader,
	pod *corev1.Pod,
	nsName, username string,
	nsInfo *admissionNamespaceInfo,
	cfg *platform.Config,
) (admission.Response, string) {
	if err := rejectDevBoxHelperJobForbiddenMetadata(pod.Labels, pod.Annotations, cfg); err != nil {
		return admission.Denied(err.Error()), reasonSecurityGuard
	}
	opts := tenantPodValidateOpts{
		kueueEnabled:         m.KueueEnabled,
		allowPoolTolerations: m.KueueEnabled && hasKueueSchedulingGate(pod.Spec.SchedulingGates),
		allowDevBoxHelperPVC: true,
	}
	if podHasWorkspacePoolToleration(pod) && m.KueueEnabled && nsInfo != nil && nsInfo.queueManaged {
		info, kErr := m.verifyKueueAdmittedParent(ctx, pod, nsName, nsInfo, username, cfg)
		if kErr != nil {
			return admission.Denied(kErr.Error()), denyReason(kErr, reasonQueuePolicy)
		}
		if info != nil {
			opts.existingPoolTols = info.poolTolerations
		}
	}
	if nsInfo != nil && len(nsInfo.allowedPriorityClasses) > 0 {
		opts.allowedPriorityClasses = nsInfo.allowedPriorityClasses
	}
	if err := validateTenantPodTemplateSpec(&pod.Spec, opts, cfg); err != nil {
		return admission.Denied(err.Error()), reasonSecurityGuard
	}
	if err := validatePodSecretAndEnvRefsForDevBoxHelper(ctx, m.MetadataReader, m.secretReader(), m.Client, nsName, &pod.Spec, cfg); err != nil {
		return admission.Denied(err.Error()), reasonSecurityGuard
	}
	var configuredRDMA corev1.ResourceList
	if cfg != nil {
		configuredRDMA = cfg.InstanceTypes.RDMA.Resources
	}
	if err := rejectOptionalUnauthorizedDevices(&pod.Spec, configuredRDMA); err != nil {
		return admission.Denied(err.Error()), denyReason(err, reasonRDMAPolicy)
	}
	origSnap := snapshotPod(pod)
	changed := applyTenantPodBaseline(pod, false, false, cfg, m.EnabledIntegrations)
	if enforceAcceleratorDeviceIsolation(&pod.Spec, cfg) {
		changed = true
	}
	csiChanged, csiErr := m.applyPodEgressAndCSIMasks(ctx, catReader, nsName, pod, nsInfo, cfg)
	if csiErr != nil {
		return admission.Denied(csiErr.Error()), reasonSecurityGuard
	}
	if csiChanged {
		changed = true
	}
	if err := validateFinalRuntimeClass(&pod.Spec, false, cfg, gpuExtraResources(cfg)...); err != nil {
		return admission.Denied(err.Error()), denyReason(err, reasonSecurityGuard)
	}
	if !changed {
		return admission.Allowed("devbox helper pod validated"), reasonOK
	}
	return patchedResponse(buildPodPatches(&origSnap, pod)), reasonOK
}

func (m *PodMutator) validateNonTrustedPodRefs(
	ctx context.Context,
	pod *corev1.Pod,
	nsName, username string,
	allowedController bool,
	devBoxOwnerName string,
	cfg *platform.Config,
) error {
	if !allowedController {
		if _, has := pod.Annotations[annotationKueuePodSuspendingParent]; has {
			return fmt.Errorf("annotation %q is reserved for Kueue controllers", annotationKueuePodSuspendingParent)
		}
		if prefixes := effectiveControllerOwnedMetadataPrefixes(cfg, m.EnabledIntegrations); len(prefixes) > 0 {
			if err := rejectControllerOwnedMetadataDiff("label", pod.Labels, nil, false, prefixes); err != nil {
				return err
			}
			if err := rejectControllerOwnedMetadataDiff("annotation", pod.Annotations, nil, false, prefixes); err != nil {
				return err
			}
		}
	}
	if err := validatePodSecretAndEnvRefsWithDevBox(ctx, m.MetadataReader, m.secretReader(), m.Client, nsName, &pod.Spec, cfg, devBoxOwnerName); err != nil {
		return err
	}
	return m.verifyPodControllerOwner(ctx, nsName, username, pod.OwnerReferences, cfg)
}

func (m *PodMutator) resolvePodInferenceEPP(
	pod *corev1.Pod,
	username, defaultIT string,
	rdmaRequested bool,
	cfg *platform.Config,
	changed *bool,
) (bool, string, error) {
	if !isInferenceEPPPod(pod, username, cfg, m.EnabledIntegrations) && !isAgentViewHelperPod(pod, username, cfg) {
		return false, defaultIT, nil
	}
	if err := validateInferenceEPPPodSpec(&pod.Spec, rdmaRequested, cfg); err != nil {
		return false, "", err
	}
	if pod.Labels[naming.LabelAgentKubeAPIAccess] != valueTrue {
		if pod.Labels == nil {
			pod.Labels = map[string]string{}
		}
		pod.Labels[naming.LabelAgentKubeAPIAccess] = valueTrue
		*changed = true
	}
	return true, "", nil
}

func (m *PodMutator) handlePodWithInstanceType(
	ctx context.Context,
	cfg *platform.Config,
	origSnap *podPatchSnapshot,
	pod *corev1.Pod,
	itName string,
	rdmaRequested bool,
	trusted bool,
	allowOverlayShmEmptyDir bool,
	changed bool,
) (admission.Response, string) {
	it, itErr := fetchAndValidateInstanceType(ctx, m.catalogReader(), itName, rdmaRequested, cfg)
	if itErr != nil {
		return admission.Denied(itErr.Error()), denyReason(itErr, reasonInstanceTypeNotFound)
	}

	if !trusted {
		if err := validateStrictSecondaryContainers(&pod.Spec, &it.Spec); err != nil {
			return admission.Denied(err.Error()), reasonSecurityGuard
		}
	}

	extraGPUs := gpuExtraResources(cfg)
	if applyInstanceTypeToPodSpecWithConfig(&pod.Spec, &pod.Annotations, it, rdmaRequested, true, nil, cfg, extraGPUs...) {
		changed = true
	}
	if enforceAcceleratorDeviceIsolation(&pod.Spec, cfg) {
		changed = true
	}
	if cfg != nil && cfg.Integrations.OverlayNRI && backfillOverlayShmSizeLimits(pod) {
		changed = true
	}
	if allowOverlayShmEmptyDir {
		if err := validateMemoryEmptyDirSizeLimits(pod.Spec.Volumes); err != nil {
			return admission.Denied(err.Error()), reasonSecurityGuard
		}
	}
	if !trusted {
		allowMIG := pod.Annotations[naming.AnnotationMIGGranted] == valueTrue
		if err := validateFinalRuntimeClass(&pod.Spec, allowMIG, cfg, extraGPUs...); err != nil {
			return admission.Denied(err.Error()), denyReason(err, reasonSecurityGuard)
		}
	}
	if !changed {
		return admission.Allowed("pod requires no mutation"), reasonOK
	}
	return patchedResponse(buildPodPatches(origSnap, pod)), reasonOK
}

func (m *PodMutator) handleEphemeralContainersUpdate(
	ctx context.Context,
	req admission.Request,
	pod *corev1.Pod,
	nsName string,
	nsInfo *admissionNamespaceInfo,
	trusted bool,
	cfg *platform.Config,
) (admission.Response, string) {
	if trusted {
		return admission.Allowed("trusted caller ephemeral container update allowed"), reasonExempt
	}
	if denyMsg := m.checkProtectedPodEphemeralContainers(pod.Labels, pod.Annotations, pod.OwnerReferences, cfg); denyMsg != "" {
		return admission.Denied(denyMsg), reasonSecurityGuard
	}
	if len(pod.Spec.EphemeralContainers) == 0 {
		return admission.Allowed("no ephemeral containers to validate"), reasonOK
	}

	var oldNames map[string]struct{}
	if len(req.OldObject.Raw) > 0 {
		var oldPod struct {
			Metadata lightweightObjectMeta `json:"metadata"`
			Spec     struct {
				EphemeralContainers []struct {
					Name string `json:"name"`
				} `json:"ephemeralContainers"`
			} `json:"spec"`
		}
		if err := json.Unmarshal(req.OldObject.Raw, &oldPod); err != nil {
			return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode oldObject: %w", err)), reasonInvalidRequest
		}
		if denyMsg := m.checkProtectedPodEphemeralContainers(oldPod.Metadata.Labels, oldPod.Metadata.Annotations, oldPod.Metadata.OwnerReferences, cfg); denyMsg != "" {
			return admission.Denied(denyMsg), reasonSecurityGuard
		}
		if len(oldPod.Spec.EphemeralContainers) > 0 {
			oldNames = make(map[string]struct{}, len(oldPod.Spec.EphemeralContainers))
			for i := range oldPod.Spec.EphemeralContainers {
				oldNames[oldPod.Spec.EphemeralContainers[i].Name] = struct{}{}
			}
		}
	}

	var newIndices []int
	var newECs []corev1.EphemeralContainer
	for i := range pod.Spec.EphemeralContainers {
		ec := pod.Spec.EphemeralContainers[i]
		if _, existed := oldNames[ec.Name]; existed {
			continue
		}
		newIndices = append(newIndices, i)
		newECs = append(newECs, ec)
	}
	if len(newECs) == 0 {
		return admission.Allowed("no new ephemeral containers added"), reasonOK
	}

	if err := validateTenantEphemeralContainers(newECs, cfg); err != nil {
		return admission.Denied(err.Error()), reasonSecurityGuard
	}
	catReader := m.catalogReader()
	isAgentRunner := isAgentRunnerCaller(req.UserInfo.Username, nsName)
	if err := validateEphemeralContainersSecretAndEnvRefsWithOpts(ctx, m.MetadataReader, m.secretReader(), m.Client, nsName, pod.Spec.Volumes, newECs, isAgentRunner, cfg); err != nil {
		return admission.Denied(err.Error()), reasonSecurityGuard
	}

	snaps := make([]ecPatchSnapshot, len(newIndices))
	var proxyDefaults []corev1.EnvVar
	if nsInfo != nil {
		proxyDefaults = egressProxyEnvVars(nsInfo.egressProxyProfile, cfg)
	}
	hasPodSeccomp := pod.Spec.SecurityContext != nil &&
		pod.Spec.SecurityContext.SeccompProfile != nil &&
		(pod.Spec.SecurityContext.SeccompProfile.Type == corev1.SeccompProfileTypeRuntimeDefault ||
			pod.Spec.SecurityContext.SeccompProfile.Type == corev1.SeccompProfileTypeLocalhost)
	changed := false
	for j, idx := range newIndices {
		ec := &pod.Spec.EphemeralContainers[idx]
		snaps[j] = snapshotEphemeralContainer(ec)
		if ensureSecurityContextDropNetRaw(&ec.SecurityContext) {
			changed = true
		}
		if !hasPodSeccomp && ensureSecurityContextRuntimeDefaultSeccomp(&ec.SecurityContext) {
			changed = true
		}
		if len(proxyDefaults) > 0 && injectDefaultEnvVarsSlice(&ec.Env, proxyDefaults) {
			changed = true
		}
	}
	if enforceEphemeralContainerDeviceIsolation(&pod.Spec, newIndices, cfg) {
		changed = true
	}

	if len(cfg.Storage.CSIConfigMasks) > 0 {
		csiChanged, err := maskEphemeralContainersCSIMountsWithKey(
			ctx, m.Client, catReader, nsName, pod, newIndices, cfg.Storage.CSIConfigMasks, cfg.CSIRulesFingerprint(), &m.pvcCache,
		)
		if err != nil {
			return admission.Denied(err.Error()), reasonSecurityGuard
		}
		if csiChanged {
			changed = true
		}
	}
	if !changed {
		return admission.Allowed("ephemeral containers validated"), reasonOK
	}

	return patchedResponse(buildEphemeralContainersPatch(pod.Spec.EphemeralContainers, newIndices, snaps)), reasonOK
}

func (m *PodMutator) checkProtectedPodEphemeralContainers(
	labels, annotations map[string]string,
	ownerRefs []metav1.OwnerReference,
	cfg *platform.Config,
) string {
	if annotations[naming.AnnotationTrustedWorkload] == valueTrue {
		return "cannot attach ephemeral containers to protected trusted-workload Pod"
	}
	if helperKey, ok := helperRoleLabelKey(labels, cfg, m.EnabledIntegrations); ok {
		return fmt.Sprintf("cannot attach ephemeral containers to protected %s=%s Pod", helperKey, workloadRoleHelper)
	}
	if labels[naming.LabelAgentKubeAPIAccess] == valueTrue {
		return fmt.Sprintf("cannot attach ephemeral containers to protected %s=true Pod", naming.LabelAgentKubeAPIAccess)
	}
	if isDevBoxEnabled(cfg, m.EnabledIntegrations) &&
		(devBoxControllerOwnerRef(ownerRefs, cfg, m.EnabledIntegrations) != nil ||
			hasPrefixKey(labels, devBoxMetadataPrefix) ||
			hasPrefixKey(annotations, devBoxMetadataPrefix)) {
		return "cannot attach ephemeral containers to protected DevBox Pod"
	}
	if prefixes := effectiveControllerOwnedMetadataPrefixes(cfg, m.EnabledIntegrations); len(prefixes) > 0 {
		if p := hasAnyPrefixKey(labels, prefixes); p != "" {
			return fmt.Sprintf("cannot attach ephemeral containers to protected %s* Pod", p)
		}
		if p := hasAnyPrefixKey(annotations, prefixes); p != "" {
			return fmt.Sprintf("cannot attach ephemeral containers to protected %s* Pod", p)
		}
	}
	return ""
}

type ecPatchSnapshot struct {
	origEnv    []corev1.EnvVar
	hadSecCtx  bool
	hadCaps    bool
	hadSeccomp bool
	dropLen    int
	mountsLen  int
}

func snapshotEphemeralContainer(ec *corev1.EphemeralContainer) ecPatchSnapshot {
	s := ecPatchSnapshot{
		origEnv:   slices.Clone(ec.Env),
		hadSecCtx: ec.SecurityContext != nil,
		mountsLen: len(ec.VolumeMounts),
	}
	if ec.SecurityContext != nil {
		s.hadSeccomp = ec.SecurityContext.SeccompProfile != nil
		if ec.SecurityContext.Capabilities != nil {
			s.hadCaps = true
			s.dropLen = len(ec.SecurityContext.Capabilities.Drop)
		}
	}
	return s
}

func buildEphemeralContainersPatch(
	ecs []corev1.EphemeralContainer,
	newIndices []int,
	snaps []ecPatchSnapshot,
) []jsonpatch.JsonPatchOperation {
	var ops []jsonpatch.JsonPatchOperation
	for j, idx := range newIndices {
		ec := &ecs[idx]
		o := &snaps[j]
		cBase := "/spec/ephemeralContainers/" + strconv.Itoa(idx)
		diffEnvVars(&ops, cBase+"/env", o.origEnv, ec.Env)
		appendEphemeralSecCtxPatch(&ops, cBase, o, ec.SecurityContext)
		if len(ec.VolumeMounts) > o.mountsLen {
			appendVolumeMountPatches(&ops, cBase+"/volumeMounts", o.mountsLen, ec.VolumeMounts)
		}
	}
	return ops
}

func appendEphemeralSecCtxPatch(
	ops *[]jsonpatch.JsonPatchOperation,
	cBase string,
	o *ecPatchSnapshot,
	sc *corev1.SecurityContext,
) {
	if sc == nil {
		return
	}
	if !o.hadSecCtx {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpAdd,
			Path:      cBase + "/securityContext",
			Value:     sc,
		})
		return
	}
	if !o.hadSeccomp && sc.SeccompProfile != nil {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpAdd,
			Path:      cBase + "/securityContext/seccompProfile",
			Value:     sc.SeccompProfile,
		})
	}
	if sc.Capabilities == nil {
		return
	}
	if !o.hadCaps {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpAdd,
			Path:      cBase + "/securityContext/capabilities",
			Value:     sc.Capabilities,
		})
		return
	}
	if len(sc.Capabilities.Drop) <= o.dropLen {
		return
	}
	if o.dropLen == 0 {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpAdd,
			Path:      cBase + "/securityContext/capabilities/drop",
			Value:     sc.Capabilities.Drop,
		})
		return
	}
	for k := o.dropLen; k < len(sc.Capabilities.Drop); k++ {
		*ops = append(*ops, jsonpatch.JsonPatchOperation{
			Operation: patchOpAdd,
			Path:      cBase + "/securityContext/capabilities/drop/-",
			Value:     sc.Capabilities.Drop[k],
		})
	}
}

func (m *PodMutator) applyPodEgressAndCSIMasks(
	ctx context.Context,
	catReader client.Reader,
	nsName string,
	pod *corev1.Pod,
	nsInfo *admissionNamespaceInfo,
	cfg *platform.Config,
) (bool, error) {
	changed := applyEgressProxyEnv(pod, nsInfo.egressProxyProfile, cfg)
	if len(cfg.Storage.CSIConfigMasks) > 0 {
		csiChanged, csiErr := maskCSIConfigMountsWithKey(ctx, m.Client, catReader, nsName, pod, cfg.Storage.CSIConfigMasks, cfg.CSIRulesFingerprint(), &m.pvcCache)
		if csiErr != nil {
			return false, csiErr
		}
		if csiChanged {
			changed = true
		}
	}
	return changed, nil
}

func applyPodAgentAccessLabels(
	req admission.Request,
	pod *corev1.Pod,
	nsName string,
	nsInfo *admissionNamespaceInfo,
	trusted bool,
	isDevBoxPod bool,
	isAgentViewHelper bool,
) (agentRunner, changed bool, denyMsg string) {
	isAgentViewHelperSA := isAgentViewHelper && pod.Spec.ServiceAccountName == naming.ServiceAccountAgentView
	if (trusted || isDevBoxPod || isAgentViewHelperSA) &&
		naming.IsManagedAgentSAName(pod.Spec.ServiceAccountName) {
		if !isAgentViewHelperSA && nsInfo.hasWorkspaceCR && !agentSAAllowedForMode(pod.Spec.ServiceAccountName, nsInfo.agentAccessMode) {
			return false, false, fmt.Sprintf(
				"ServiceAccount %q is not permitted under Workspace agentAccess.mode=%q",
				pod.Spec.ServiceAccountName, nsInfo.effectiveAgentAccessMode(),
			)
		}
		if pod.Labels[naming.LabelAgentKubeAPIAccess] != valueTrue {
			if pod.Labels == nil {
				pod.Labels = map[string]string{}
			}
			pod.Labels[naming.LabelAgentKubeAPIAccess] = valueTrue
			changed = true
		}
		return false, changed, ""
	}
	agentRunner = !trusted && !isDevBoxPod && isAgentRunnerCaller(req.UserInfo.Username, nsName)
	if agentRunner && req.Operation == admissionv1.Create {
		if callerPod := callerPodNameFromUserExtra(req.UserInfo.Extra); callerPod != "" && pod.Labels[naming.LabelAgentOwnerPod] != callerPod {
			if pod.Labels == nil {
				pod.Labels = map[string]string{}
			}
			pod.Labels[naming.LabelAgentOwnerPod] = callerPod
			changed = true
		}
		if pod.Spec.AutomountServiceAccountToken == nil {
			automount := false
			pod.Spec.AutomountServiceAccountToken = &automount
			changed = true
		}
	}
	return agentRunner, changed, ""
}

func isVerifiedPlatformServingPod(pod *corev1.Pod, username string) bool {
	switch username {
	case saRSController, saSSController, saDSController:
		return pod.Annotations[naming.AnnotationTrustedWorkload] == valueTrue &&
			isPlatformServingControllerPod(pod.OwnerReferences)
	default:
		return false
	}
}

func hasControllerParentOwner(
	refs []metav1.OwnerReference,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) bool {
	ref := controllerOwnerRef(refs)
	if ref == nil {
		return false
	}
	return devBoxControllerOwnerRef(refs, cfg, enabledIntegrations) == nil
}

func podHasOverlayShmAnnotation(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	for k := range pod.Annotations {
		if strings.HasPrefix(k, overlayShmSizePercentAnnotPrefix) {
			return true
		}
	}
	return false
}

func validateMemoryEmptyDirSizeLimits(volumes []corev1.Volume) error {
	for i := range volumes {
		v := &volumes[i]
		if v.EmptyDir != nil && v.EmptyDir.Medium == corev1.StorageMediumMemory {
			if v.EmptyDir.SizeLimit == nil || v.EmptyDir.SizeLimit.Sign() <= 0 {
				return fmt.Errorf("volume %q: emptyDir with medium=Memory must specify a positive sizeLimit", v.Name)
			}
		}
	}
	return nil
}

func validateIncomingPodKueueMetadata(
	pod *corev1.Pod,
	isKueue, allowedController, hasParent bool,
) (string, string) {
	if isKueue {
		return "", ""
	}
	if managedVal, hasManaged := pod.Labels[labelKueueManaged]; hasManaged &&
		(managedVal != valueTrue || !hasKueueSchedulingGate(pod.Spec.SchedulingGates)) {
		return fmt.Sprintf("label %s cannot be set without Kueue admission schedulingGates", labelKueueManaged), reasonKueueTamper
	}
	if allowedController && hasParent {
		return "", ""
	}
	for _, k := range []string{labelKueueWorkload, labelKueuePodSet, labelKueueClusterQueueName} {
		if _, has := pod.Labels[k]; has {
			return fmt.Sprintf("label %q is reserved for Kueue controllers", k), reasonKueueTamper
		}
	}
	if _, hasAnnWL := pod.Annotations[labelKueueWorkload]; hasAnnWL {
		return fmt.Sprintf("annotation %q is reserved for Kueue controllers", labelKueueWorkload), reasonKueueTamper
	}
	if _, hasQC := pod.Labels[naming.LabelQueueClass]; hasQC {
		return fmt.Sprintf("label %q is reserved for platform controllers", naming.LabelQueueClass), reasonSecurityGuard
	}
	return "", ""
}

func validateIncomingPodProtectedMetadata(
	pod *corev1.Pod,
	inferenceEPP, isDevBoxPod bool,
	cfg *platform.Config,
) (string, string) {
	for k, v := range pod.Labels {
		if k == naming.LabelWorkloadRole || strings.HasPrefix(k, "security.workspace.scclabs.dev/") {
			if (inferenceEPP || (isDevBoxPod && naming.IsManagedAgentSAName(pod.Spec.ServiceAccountName))) &&
				k == naming.LabelAgentKubeAPIAccess && v == valueTrue {
				continue
			}
			return fmt.Sprintf("label %q is reserved for platform controllers", k), reasonSecurityGuard
		}
		if isCNIOrCoreProtectedPrefix(k, cfg) ||
			(strings.HasPrefix(k, devBoxMetadataPrefix) && !isDevBoxPod) ||
			matchesConfiguredProtectedPrefixes(k, cfg) {
			return fmt.Sprintf("label %q is reserved for platform controllers", k), reasonSecurityGuard
		}
		if isGatewayProtectedKey(k, cfg) {
			return fmt.Sprintf("label %q is reserved for platform gateway controllers", k), reasonSecurityGuard
		}
	}
	for k, v := range pod.Annotations {
		if isConfiguredForbiddenCNIKey(k, cfg) {
			return fmt.Sprintf("annotation %q is forbidden in Workspace namespaces", k), reasonSecurityGuard
		}
		if (strings.HasPrefix(k, devBoxMetadataPrefix) && !isDevBoxPod) ||
			matchesConfiguredProtectedPrefixes(k, cfg) ||
			matchesConfiguredProtectedPodAnnotationPrefixes(k, cfg) {
			return fmt.Sprintf("annotation %q is reserved for platform controllers", k), reasonSecurityGuard
		}
		if isGatewayProtectedKey(k, cfg) {
			return fmt.Sprintf("annotation %q is reserved for platform gateway controllers", k), reasonSecurityGuard
		}
		if strings.HasPrefix(k, "container.apparmor.security.beta.kubernetes.io/") &&
			strings.EqualFold(strings.TrimSpace(v), "unconfined") {
			return fmt.Sprintf("annotation %q=unconfined is forbidden in Workspace namespaces", k), reasonSecurityGuard
		}
	}
	return "", ""
}

func validateIncomingPod(
	pod *corev1.Pod,
	username string,
	namespace string,
	trusted bool,
	allowedController bool,
	kueueEnabled bool,
	allowedPrios []string,
	devBoxOwnerName string,
	allowOverlayShmEmptyDir bool,
	kueueAdmittedInfo *kueueAdmittedWorkloadInfo,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) (string, string) {
	if trusted {
		return "", ""
	}
	isKueue := strings.HasPrefix(username, "system:serviceaccount:kueue-system:")
	isDevBoxPod := devBoxOwnerName != ""
	hasParent := hasControllerParentOwner(pod.OwnerReferences, cfg, enabledIntegrations)
	if denyMsg, reason := validateIncomingPodKueueMetadata(pod, isKueue, allowedController, hasParent); denyMsg != "" {
		return denyMsg, reason
	}
	inferenceEPP := isInferenceEPPPod(pod, username, cfg, enabledIntegrations)
	agentViewHelper := isAgentViewHelperPod(pod, username, cfg)
	if denyMsg, reason := validateIncomingPodProtectedMetadata(pod, inferenceEPP || agentViewHelper, isDevBoxPod, cfg); denyMsg != "" {
		return denyMsg, reason
	}
	opts := tenantPodValidateOpts{
		kueueEnabled:            kueueEnabled,
		allowPoolTolerations:    kueueEnabled && isKueue,
		allowedPriorityClasses:  allowedPrios,
		isAgentRunner:           !isDevBoxPod && isAgentRunnerCaller(username, namespace),
		devBoxOwnerName:         devBoxOwnerName,
		allowOverlayShmEmptyDir: allowOverlayShmEmptyDir,
		allowAgentViewSA:        agentViewHelper,
	}
	if kueueAdmittedInfo != nil {
		opts.existingPoolTols = kueueAdmittedInfo.poolTolerations
	}
	if err := validateTenantPodTemplateSpec(&pod.Spec, opts, cfg); err != nil {
		return err.Error(), reasonSecurityGuard
	}
	return "", ""
}

func hasKueueSchedulingGate(gates []corev1.PodSchedulingGate) bool {
	for i := range gates {
		if strings.HasPrefix(gates[i].Name, "kueue.x-k8s.io/") {
			return true
		}
	}
	return false
}

func applyTenantPodBaseline(pod *corev1.Pod, trusted, isDevBoxPod bool, cfg *platform.Config, enabledIntegrations map[string]bool) bool {
	if trusted {
		return false
	}
	cniChanged := stripProtectedCNIAnnotations(pod.Annotations, cfg)
	platformChanged := false
	if !isDevBoxPod {
		if cfg != nil && cfg.Integrations.OverlayNRI {
			platformChanged = stripAnnotationPrefixes(pod.Annotations, overlayNRIAnnotationPrefix)
		}
		if isDevBoxEnabled(cfg, enabledIntegrations) {
			if stripAnnotationPrefixes(pod.Annotations, dockerNRIAnnotationPrefix, resviewNRIAnnotationPrefix) {
				platformChanged = true
			}
		}
	}
	secChanged := ensurePodSecurityDefaults(pod)
	return cniChanged || platformChanged || secChanged
}

func resolvePodInstanceTypeName(pod *corev1.Pod, defaultIT string, trusted bool, changed *bool) string {
	itName := instanceTypeFromLabels(pod.Labels)
	if itName == "" && defaultIT != "" &&
		(!trusted || !isPlatformServingControllerPod(pod.OwnerReferences)) {
		itName = defaultIT
		if pod.Labels == nil {
			pod.Labels = map[string]string{}
		}
		pod.Labels[naming.LabelInstanceType] = itName
		*changed = true
	}
	return itName
}

func (m *PodMutator) handlePodWithoutInstanceType(
	ctx context.Context,
	req admission.Request,
	nsInfo *admissionNamespaceInfo,
	cfg *platform.Config,
	origSnap *podPatchSnapshot,
	pod *corev1.Pod,
	rdmaRequested bool,
	trusted bool,
	inferenceEPP bool,
	allowOverlayShmEmptyDir bool,
	changed bool,
) (admission.Response, string) {
	extraGPUs := gpuExtraResources(cfg)
	if trusted && isPlatformServingControllerPod(pod.OwnerReferences) && !rdmaRequested {
		nsName := req.Namespace
		if nsInfo != nil && nsInfo.ns != nil && nsInfo.ns.Name != "" {
			nsName = nsInfo.ns.Name
		}
		if namespaceHasComputeResourceQuota(ctx, m.quotaReader(), nsName) && cfg != nil {
			if defaultOptionalContainerResources(&pod.Spec, cfg.InstanceTypes.OptionalGuardrails, extraGPUs...) {
				changed = true
			}
		}
		if !changed {
			return admission.Allowed("platform controller pod requires no instanceType mutation"), reasonExempt
		}
		return patchedResponse(buildPodPatches(origSnap, pod)), reasonOK
	}
	if !inferenceEPP && !isOptionalInstanceType(nsInfo, cfg) {
		return admission.Denied(fmt.Sprintf(
			"pod must specify %s in labels",
			naming.LabelInstanceType,
		)), reasonInstanceTypeMissing
	}
	optChanged, optErr := applyOptionalNativePodSpec(ctx, m.catalogReader(), &pod.Spec, &pod.Annotations, rdmaRequested, true, cfg)
	if optErr != nil {
		return admission.Denied(optErr.Error()), denyReason(optErr, reasonOptionalGuardrail)
	}
	if enforceAcceleratorDeviceIsolation(&pod.Spec, cfg) {
		optChanged = true
	}
	if cfg != nil && cfg.Integrations.OverlayNRI && backfillOverlayShmSizeLimits(pod) {
		optChanged = true
	}
	if allowOverlayShmEmptyDir {
		if err := validateMemoryEmptyDirSizeLimits(pod.Spec.Volumes); err != nil {
			return admission.Denied(err.Error()), reasonSecurityGuard
		}
	}
	if !trusted {
		if err := validateFinalRuntimeClass(&pod.Spec, false, cfg, extraGPUs...); err != nil {
			return admission.Denied(err.Error()), denyReason(err, reasonSecurityGuard)
		}
	}
	if !changed && !optChanged {
		return admission.Allowed("optional instanceType pod requires no mutation"), reasonOK
	}
	return patchedResponse(buildPodPatches(origSnap, pod)), reasonOK
}

func namespaceHasComputeResourceQuota(ctx context.Context, c client.Reader, ns string) bool {
	if c == nil || ns == "" {
		return false
	}
	rq := &corev1.ResourceQuota{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: naming.NamespaceResourceQuotaName}, rq); err != nil {
		return false
	}
	if _, hasCPU := rq.Spec.Hard[corev1.ResourceRequestsCPU]; hasCPU {
		return true
	}
	_, hasMem := rq.Spec.Hard[corev1.ResourceRequestsMemory]
	return hasMem
}

func stripProtectedCNIAnnotations(annotations map[string]string, cfg *platform.Config) bool {
	if len(annotations) == 0 {
		return false
	}
	changed := false
	for k := range annotations {
		stripped := false
		for _, p := range cniAnnotationPrefixes {
			if strings.HasPrefix(k, p) {
				delete(annotations, k)
				changed = true
				stripped = true
				break
			}
		}
		if !stripped && matchesConfiguredCNIPrefixOrForbiddenKey(k, cfg) {
			delete(annotations, k)
			changed = true
		}
	}
	return changed
}

func stripAnnotationPrefixes(annotations map[string]string, prefixes ...string) bool {
	if len(annotations) == 0 || len(prefixes) == 0 {
		return false
	}
	changed := false
	for k := range annotations {
		for _, p := range prefixes {
			if strings.HasPrefix(k, p) {
				delete(annotations, k)
				changed = true
				break
			}
		}
	}
	return changed
}

func ensurePodSecurityDefaults(pod *corev1.Pod) bool {
	changed := false
	if pod.Spec.SecurityContext == nil {
		pod.Spec.SecurityContext = &corev1.PodSecurityContext{}
	}
	if pod.Spec.SecurityContext.SeccompProfile == nil {
		pod.Spec.SecurityContext.SeccompProfile = &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		}
		changed = true
	}
	for i := range pod.Spec.Containers {
		if ensureContainerDropNetRaw(&pod.Spec.Containers[i]) {
			changed = true
		}
	}
	for i := range pod.Spec.InitContainers {
		if ensureContainerDropNetRaw(&pod.Spec.InitContainers[i]) {
			changed = true
		}
	}
	return changed
}

func ensureContainerDropNetRaw(c *corev1.Container) bool {
	return ensureSecurityContextDropNetRaw(&c.SecurityContext)
}

func ensureSecurityContextRuntimeDefaultSeccomp(sc **corev1.SecurityContext) bool {
	if *sc == nil {
		*sc = &corev1.SecurityContext{}
	}
	if (*sc).SeccompProfile != nil {
		return false
	}
	(*sc).SeccompProfile = &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}
	return true
}

func ensureSecurityContextDropNetRaw(sc **corev1.SecurityContext) bool {
	if *sc == nil {
		*sc = &corev1.SecurityContext{}
	}
	if (*sc).Capabilities == nil {
		(*sc).Capabilities = &corev1.Capabilities{}
	}
	for _, capName := range (*sc).Capabilities.Drop {
		if capName == "ALL" || capName == "NET_RAW" {
			return false
		}
	}
	(*sc).Capabilities.Drop = append((*sc).Capabilities.Drop, "NET_RAW")
	return true
}

func isJobOwnedHelperPod(refs []metav1.OwnerReference, username string) bool {
	if username != saJobController {
		return false
	}
	ref := controllerOwnerRef(refs)
	return ref != nil && ref.Kind == kindJob
}

// verifyPodMultiNodeOwner walks up to 4 controllerOwnerRef hops (supporting
// multi-hop chains such as LWS -> Leader StatefulSet -> Leader Pod -> Worker
// StatefulSet -> Worker Pod) to ensure a Pod requesting RDMA belongs to a
// workload with at least 2 RDMA replicas. Verified chains are cached for a
// short TTL (defaultRDMAOwnerCacheTTL) so large multi-node fan-outs avoid redundant API GET storms.
func (m *PodMutator) verifyPodMultiNodeOwner(
	ctx context.Context,
	namespace string,
	refs []metav1.OwnerReference,
) error {
	ref := controllerOwnerRef(refs)
	if ref == nil {
		return fmt.Errorf("%s=true is only permitted on multi-node distributed workloads, not standalone Pods", naming.LabelNetworkRDMA)
	}
	if ref.UID == "" {
		return verifyPodMultiNodeOwnerChain(ctx, m.Client, namespace, refs, ref)
	}
	cacheKey := rdmaOwnerCacheKey{
		namespace:  namespace,
		apiVersion: ref.APIVersion,
		kind:       ref.Kind,
		name:       ref.Name,
		uid:        ref.UID,
	}
	if m.rdmaCache.hasVerified(cacheKey) {
		return nil
	}
	_, err, _ := m.rdmaCache.flight.Do(cacheKey.flightKey(), func() (any, error) {
		if m.rdmaCache.hasVerified(cacheKey) {
			return nil, nil
		}
		// BUG-16: Detach singleflight lookup from caller ctx cancellation so one
		// canceled request never fails coalesced sibling admission waiters.
		sfCtx, sfCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer sfCancel()
		if chainErr := verifyPodMultiNodeOwnerChain(sfCtx, m.Client, namespace, refs, ref); chainErr != nil {
			return nil, chainErr
		}
		m.rdmaCache.markVerified(cacheKey)
		return nil, nil
	})
	return err
}

func verifyPodMultiNodeOwnerChain(
	ctx context.Context,
	c client.Reader,
	namespace string,
	refs []metav1.OwnerReference,
	firstRef *metav1.OwnerReference,
) error {
	curRefs := refs
	for range 4 {
		cur := controllerOwnerRef(curRefs)
		if cur == nil {
			break
		}
		if cur.Kind != kindPod && !isMultiNodeCapableKind(cur.Kind) {
			return fmt.Errorf("%s=true is not permitted on Pods owned by %s", naming.LabelNetworkRDMA, cur.Kind)
		}
		owner, err := fetchOwnerObject(ctx, c, namespace, cur)
		if err != nil {
			return fmt.Errorf("verify multi-node RDMA owner %s/%s: %w", cur.Kind, cur.Name, err)
		}
		if cur.Kind != kindPod && validateMultinodeRDMAWorkload(owner) == nil {
			return nil
		}
		curRefs = owner.GetOwnerReferences()
	}
	return fmt.Errorf(
		"%s=true is only permitted on multi-node workloads with at least 2 replicas (owner %s/%s has fewer than 2 RDMA replicas)",
		naming.LabelNetworkRDMA, firstRef.Kind, firstRef.Name,
	)
}

func controllerOwnerRef(refs []metav1.OwnerReference) *metav1.OwnerReference {
	for i := range refs {
		if refs[i].Controller != nil && *refs[i].Controller {
			return &refs[i]
		}
	}
	return nil
}

func fetchOwnerMetadata(
	ctx context.Context,
	c client.Reader,
	namespace string,
	ref *metav1.OwnerReference,
) (*metav1.PartialObjectMetadata, error) {
	gv, err := schema.ParseGroupVersion(ref.APIVersion)
	if err != nil {
		return nil, err
	}
	meta := &metav1.PartialObjectMetadata{}
	meta.SetGroupVersionKind(gv.WithKind(ref.Kind))
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: ref.Name}, meta); err != nil {
		return nil, err
	}
	if ref.UID != "" && meta.GetUID() != ref.UID {
		return nil, fmt.Errorf("owner %s/%s UID mismatch", ref.Kind, ref.Name)
	}
	return meta, nil
}

func fetchOwnerObject(
	ctx context.Context,
	c client.Reader,
	namespace string,
	ref *metav1.OwnerReference,
) (*unstructured.Unstructured, error) {
	gv, err := schema.ParseGroupVersion(ref.APIVersion)
	if err != nil {
		return nil, err
	}
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(gv.WithKind(ref.Kind))
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: ref.Name}, u); err != nil {
		return nil, err
	}
	// S7: Verify ownerRef.UID == target.GetUID() on every hop whenever UID is set.
	if ref.UID != "" && u.GetUID() != ref.UID {
		return nil, fmt.Errorf("owner %s/%s UID mismatch", ref.Kind, ref.Name)
	}
	return u, nil
}

func isMultiNodeCapableKind(kind string) bool {
	switch kind {
	case kindJob, kindJobSet, kindTrainJob, kindMPIJob, kindPyTorchJob, kindTFJob,
		kindPaddleJob, kindXGBoostJob, kindJAXJob, kindDeployment, kindReplicaSet,
		kindStatefulSet, kindLeaderWorkerSet, kindRayCluster, kindRayJob:
		return true
	}
	return false
}

func isServingOwnerKind(kind string) bool {
	switch kind {
	case kindReplicaSet, kindStatefulSet, kindDaemonSet, kindLeaderWorkerSet:
		return true
	}
	return false
}

func (m *PodMutator) verifyPodControllerOwner(
	ctx context.Context,
	namespace string,
	username string,
	refs []metav1.OwnerReference,
	cfg *platform.Config,
) error {
	ref := controllerOwnerRef(refs)
	if ref == nil {
		return nil
	}
	if devBoxControllerOwnerRef(refs, cfg, m.EnabledIntegrations) != nil && isDevBoxCaller(username) {
		return nil
	}
	if !isAllowedControllerCaller(username, namespace, m.IdentityNamespaces, cfg) {
		return fmt.Errorf("controller ownerReference %s/%s cannot be set on Pods by tenant callers", ref.Kind, ref.Name)
	}
	if ref.Kind == kindJob && username != saJobController {
		return fmt.Errorf("controller ownerReference Kind=Job is reserved for %s", saJobController)
	}
	if ref.Kind == kindJob {
		return nil
	}
	isKueueParent := hasKueueSuspendedParent(refs)
	if isKueueParent || isServingOwnerKind(ref.Kind) {
		cacheKey := rdmaOwnerCacheKey{
			namespace:  namespace,
			apiVersion: ref.APIVersion,
			kind:       ref.Kind,
			name:       ref.Name,
			uid:        ref.UID,
		}
		if ref.UID != "" && m.ownerCache.hasVerified(cacheKey) {
			return nil
		}
		_, err, _ := m.ownerCache.flight.Do(cacheKey.flightKey(), func() (any, error) {
			if ref.UID != "" && m.ownerCache.hasVerified(cacheKey) {
				return nil, nil
			}
			// BUG-16: Detach singleflight lookup from caller ctx cancellation.
			sfCtx, sfCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer sfCancel()
			// Zero-RTT PartialObjectMetadata UID check for serving owners when MetadataReader
			// serves the GVK; safely fall through if ReaderFailOnMissingInformer rejects it (PERF-05).
			if !isKueueParent && m.MetadataReader != nil {
				_, metaErr := fetchOwnerMetadata(sfCtx, m.MetadataReader, namespace, ref)
				if metaErr == nil {
					if ref.UID != "" {
						m.ownerCache.markVerified(cacheKey)
					}
					return nil, nil
				}
			}
			owner, fetchErr := fetchOwnerObject(sfCtx, m.Client, namespace, ref)
			if fetchErr != nil {
				return nil, fmt.Errorf("verify parent %s/%s: %w", ref.Kind, ref.Name, fetchErr)
			}
			if isKueueParent && isParentWorkloadSuspended(owner) {
				return nil, fmt.Errorf("cannot create child Pod while parent %s/%s is suspended", ref.Kind, ref.Name)
			}
			if ref.UID != "" {
				m.ownerCache.markVerified(cacheKey)
			}
			return nil, nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func isParentWorkloadSuspended(owner *unstructured.Unstructured) bool {
	if s, ok, _ := unstructured.NestedBool(owner.Object, "spec", "suspend"); ok && s {
		return true
	}
	if s, ok, _ := unstructured.NestedBool(owner.Object, "spec", "runPolicy", "suspend"); ok && s {
		return true
	}
	return false
}

func hasControllerOwnerKind(refs []metav1.OwnerReference, kind string) bool {
	ref := controllerOwnerRef(refs)
	return ref != nil && ref.Kind == kind
}

// hasParentWorkloadOwner reports whether ownerRefs includes a parent workload
// controller (used by WorkloadMutator to avoid duplicate top-level queue labels
// on child JobSets/Jobs/ReplicaSets/LWS Worker StatefulSets).
func hasParentWorkloadOwner(refs []metav1.OwnerReference) bool {
	ref := controllerOwnerRef(refs)
	if ref == nil {
		return false
	}
	switch ref.Kind {
	case kindJob, kindJobSet, kindTrainJob, kindMPIJob, kindPyTorchJob, kindTFJob,
		kindPaddleJob, kindXGBoostJob, kindJAXJob, kindRayCluster, kindRayJob,
		kindDeployment, kindReplicaSet, kindStatefulSet, kindDaemonSet, kindLeaderWorkerSet,
		kindSandbox, kindPod:
		return true
	}
	return false
}

// hasKueueSuspendedParent reports whether ownerRefs includes a batch/training
// controller that Kueue suspends at the parent object level without stamping
// kueue.x-k8s.io/queue-name on individual child Pods.
func hasKueueSuspendedParent(refs []metav1.OwnerReference) bool {
	ref := controllerOwnerRef(refs)
	if ref == nil {
		return false
	}
	switch ref.Kind {
	case kindJob, kindJobSet, kindTrainJob, kindMPIJob, kindPyTorchJob, kindTFJob,
		kindPaddleJob, kindXGBoostJob, kindJAXJob, kindRayCluster, kindRayJob:
		return true
	}
	return false
}

func podHasKueueSuspendedParent(
	pod *corev1.Pod,
	username string,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) bool {
	if pod == nil {
		return false
	}
	if hasKueueSuspendedParent(pod.OwnerReferences) {
		return true
	}
	return isLWSEnabled(cfg, enabledIntegrations) &&
		username == saSSController &&
		hasControllerOwnerKind(pod.OwnerReferences, kindStatefulSet) &&
		pod.Annotations[annotationKueuePodSuspendingParent] == lwsSuspendingParentValue
}

// isPlatformServingControllerPod reports whether the Pod is owned by a serving
// controller (ReplicaSet, StatefulSet, DaemonSet, LeaderWorkerSet).
func isPlatformServingControllerPod(refs []metav1.OwnerReference) bool {
	ref := controllerOwnerRef(refs)
	if ref == nil {
		return false
	}
	switch ref.Kind {
	case kindReplicaSet, kindStatefulSet, kindDaemonSet, kindLeaderWorkerSet:
		return true
	}
	return false
}

func instanceTypeFromLabels(labels map[string]string) string {
	return labels[naming.LabelInstanceType]
}

func parseRDMARequest(labels, annotations map[string]string) (bool, error) {
	lblVal := labels[naming.LabelNetworkRDMA]
	annVal := annotations[naming.LabelNetworkRDMA]
	if lblVal != "" && annVal != "" && lblVal != annVal {
		return false, denyErr(reasonRDMAPolicy, "conflicting %s label (%q) and annotation (%q)", naming.LabelNetworkRDMA, lblVal, annVal)
	}
	raw := lblVal
	if raw == "" {
		raw = annVal
	}
	switch raw {
	case "", "false":
		return false, nil
	case valueTrue:
		return true, nil
	default:
		return false, denyErr(reasonRDMAPolicy, "invalid %s value %q: must be \"true\" or \"false\"", naming.LabelNetworkRDMA, raw)
	}
}

// backfillOverlayShmSizeLimits sizes memory-backed /dev/shm emptyDir volumes
// for containers carrying overlay.nri.scclabs.dev/shm-size-percent.<container>
// once InstanceType memory limits have been injected onto the Pod. Existing
// sizeLimits are preserved so explicit sizing is never overwritten.
func backfillOverlayShmSizeLimits(pod *corev1.Pod) bool {
	if pod == nil || len(pod.Annotations) == 0 || len(pod.Spec.Volumes) == 0 {
		return false
	}
	var keys []string
	for k := range pod.Annotations {
		if strings.HasPrefix(k, overlayShmSizePercentAnnotPrefix) {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return false
	}
	slices.Sort(keys)
	changed := false
	for _, k := range keys {
		ctrName := strings.TrimPrefix(k, overlayShmSizePercentAnnotPrefix)
		if ctrName == "" {
			continue
		}
		pct, err := strconv.Atoi(strings.TrimSpace(pod.Annotations[k]))
		if err != nil || pct < 1 || pct > 100 {
			continue
		}
		ctr := findContainerByName(pod.Spec.Containers, ctrName)
		if ctr == nil {
			continue
		}
		memLimit, ok := ctr.Resources.Limits[corev1.ResourceMemory]
		if !ok || memLimit.Sign() <= 0 {
			continue
		}
		vol := findShmMemoryVolumeForContainer(ctr, pod.Spec.Volumes)
		if vol == nil || vol.EmptyDir.SizeLimit != nil {
			continue
		}
		bytes := memLimit.Value() * int64(pct) / 100
		if bytes <= 0 {
			continue
		}
		vol.EmptyDir.SizeLimit = resource.NewQuantity(bytes, resource.BinarySI)
		changed = true
	}
	return changed
}

func findContainerByName(containers []corev1.Container, name string) *corev1.Container {
	for i := range containers {
		if containers[i].Name == name {
			return &containers[i]
		}
	}
	return nil
}

func findShmMemoryVolumeForContainer(c *corev1.Container, volumes []corev1.Volume) *corev1.Volume {
	for i := range c.VolumeMounts {
		if path.Clean(c.VolumeMounts[i].MountPath) != shmMountPath {
			continue
		}
		volName := c.VolumeMounts[i].Name
		for j := range volumes {
			if volumes[j].Name == volName &&
				volumes[j].EmptyDir != nil &&
				volumes[j].EmptyDir.Medium == corev1.StorageMediumMemory {
				return &volumes[j]
			}
		}
	}
	return nil
}

func alignStrictContainerResource(
	res *corev1.ResourceRequirements,
	name corev1.ResourceName,
	fallback resource.Quantity,
	onMutate func(),
) {
	req, hasReq := res.Requests[name]
	lim, hasLim := res.Limits[name]

	var target resource.Quantity
	switch {
	case hasReq && !req.IsZero() && hasLim && !lim.IsZero():
		if lim.Cmp(req) > 0 {
			target = lim
		} else {
			target = req
		}
	case hasLim && !lim.IsZero():
		target = lim
	case hasReq && !req.IsZero():
		target = req
	default:
		if fallback.Sign() <= 0 {
			return
		}
		target = fallback
	}

	if !hasReq || req.Cmp(target) != 0 {
		if onMutate != nil {
			onMutate()
		}
		if res.Requests == nil {
			res.Requests = corev1.ResourceList{}
		}
		res.Requests[name] = target.DeepCopy()
	}
	if !hasLim || lim.Cmp(target) != 0 {
		if onMutate != nil {
			onMutate()
		}
		if res.Limits == nil {
			res.Limits = corev1.ResourceList{}
		}
		res.Limits[name] = target.DeepCopy()
	}
}

func alignStrictSecondaryContainer(c *corev1.Container, defaultEph resource.Quantity, onMutate func()) {
	alignStrictContainerResource(&c.Resources, corev1.ResourceCPU, defaultStrictSecondaryCPU, onMutate)
	alignStrictContainerResource(&c.Resources, corev1.ResourceMemory, defaultStrictSecondaryMem, onMutate)
	alignStrictContainerResource(&c.Resources, corev1.ResourceEphemeralStorage, defaultEph, onMutate)
}

func adjustPrimaryFlavorForSidecars(
	spec *corev1.PodSpec,
	itSpec *v1.InstanceTypeSpec,
	primaryFlavor corev1.ResourceList,
	markChanged func(),
) {
	if len(spec.Containers) <= 1 && len(spec.InitContainers) == 0 {
		return
	}
	defaultSecEph := defaultStrictSecondaryEph
	if itEph, ok := primaryFlavor[corev1.ResourceEphemeralStorage]; ok && itEph.Sign() > 0 && itEph.Cmp(defaultSecEph) < 0 {
		defaultSecEph = itEph
	}

	for i := 1; i < len(spec.Containers); i++ {
		alignStrictSecondaryContainer(&spec.Containers[i], defaultSecEph, markChanged)
	}
	for i := range spec.InitContainers {
		if isSidecar(&spec.InitContainers[i]) {
			alignStrictSecondaryContainer(&spec.InitContainers[i], defaultSecEph, markChanged)
		}
	}

	sidecarCPU, sidecarMem, sidecarEph := secondaryAndSidecarRequests(spec, false)
	if sidecarCPU > 0 {
		remMilli := max(itSpec.CPU.MilliValue()-sidecarCPU, primaryMinCPUMilli)
		primaryFlavor[corev1.ResourceCPU] = *resource.NewMilliQuantity(remMilli, resource.DecimalSI)
	}
	if sidecarMem > 0 {
		remMem := max(itSpec.Memory.Value()-sidecarMem, primaryMinMemBytes)
		primaryFlavor[corev1.ResourceMemory] = *resource.NewQuantity(remMem, resource.BinarySI)
	}
	if sidecarEph > 0 {
		if itEph, hasEph := primaryFlavor[corev1.ResourceEphemeralStorage]; hasEph && itEph.Sign() > 0 {
			remEph := max(itEph.Value()-sidecarEph, primaryMinEphBytes)
			primaryFlavor[corev1.ResourceEphemeralStorage] = *resource.NewQuantity(remEph, resource.BinarySI)
		}
	}
}

func alignStrictNonSidecarInitContainers(spec *corev1.PodSpec, primaryFlavor corev1.ResourceList, markChanged func()) {
	if len(spec.InitContainers) == 0 {
		return
	}
	initCPU := primaryFlavor[corev1.ResourceCPU]
	initMem := primaryFlavor[corev1.ResourceMemory]
	initEph := defaultStrictSecondaryEph
	if q, ok := primaryFlavor[corev1.ResourceEphemeralStorage]; ok && q.Sign() > 0 {
		initEph = q
	}
	for i := range spec.InitContainers {
		c := &spec.InitContainers[i]
		if isSidecar(c) {
			continue
		}
		alignStrictContainerResource(&c.Resources, corev1.ResourceCPU, initCPU, markChanged)
		alignStrictContainerResource(&c.Resources, corev1.ResourceMemory, initMem, markChanged)
		alignStrictContainerResource(&c.Resources, corev1.ResourceEphemeralStorage, initEph, markChanged)
	}
}

func resourceListEqual(a, b corev1.ResourceList) bool {
	if len(a) != len(b) {
		return false
	}
	for k, qa := range a {
		qb, ok := b[k]
		if !ok || qa.Cmp(qb) != 0 {
			return false
		}
	}
	return true
}

// applyInstanceTypeToPodSpec authoritatively applies an InstanceType to a PodSpec
// and reports whether any field in spec or annotations actually changed.
// When stampTrustGrants is false (used at top-level workload admission), CNI/Spiderpool
// annotations and security.workspace.scclabs.dev/* grant annotations are deferred to
// PodMutator while resources and selectors are populated so Kueue computes exact quota.
func applyInstanceTypeToPodSpec(
	spec *corev1.PodSpec,
	annotations *map[string]string,
	it *v1.InstanceType,
	enableRDMA bool,
	stampTrustGrants bool,
	extraGPUs ...string,
) bool {
	return applyInstanceTypeToPodSpecWithHook(spec, annotations, it, enableRDMA, stampTrustGrants, nil, extraGPUs...)
}

func applyInstanceTypeToPodSpecWithHook(
	spec *corev1.PodSpec,
	annotations *map[string]string,
	it *v1.InstanceType,
	enableRDMA bool,
	stampTrustGrants bool,
	onFirstMutate func(),
	extraGPUs ...string,
) bool {
	return applyInstanceTypeToPodSpecWithConfig(spec, annotations, it, enableRDMA, stampTrustGrants, onFirstMutate, nil, extraGPUs...)
}

func applyInstanceTypeToPodSpecWithConfig(
	spec *corev1.PodSpec,
	annotations *map[string]string,
	it *v1.InstanceType,
	enableRDMA bool,
	stampTrustGrants bool,
	onFirstMutate func(),
	cfg *platform.Config,
	extraGPUs ...string,
) bool {
	changed := false
	markChanged := func() {
		if !changed {
			if onFirstMutate != nil {
				onFirstMutate()
			}
			changed = true
		}
	}

	// Clear Pod-level spec.resources so KEP-2837 Pod-level resources cannot
	// bypass Strict InstanceType slice alignment or smuggle extended devices.
	if spec.Resources != nil {
		markChanged()
		spec.Resources = nil
	}

	primaryFlavor := instancetype.ResourceList(&it.Spec)
	adjustPrimaryFlavorForSidecars(spec, &it.Spec, primaryFlavor, markChanged)
	if enableRDMA && it.Spec.RDMA != nil {
		for name, qty := range it.Spec.RDMA.Resources {
			primaryFlavor[name] = qty.DeepCopy()
		}
	}
	if !itSpecHasGPU(it) {
		clearGPUResources(primaryFlavor, extraGPUs)
	}
	if len(spec.Containers) > 0 {
		res := &spec.Containers[0].Resources
		if !resourceListEqual(res.Requests, primaryFlavor) || !resourceListEqual(res.Limits, primaryFlavor) {
			markChanged()
			overwriteFlavorResources(res, primaryFlavor, it.Spec.GPU > 0, extraGPUs...)
		}
	}

	alignStrictNonSidecarInitContainers(spec, primaryFlavor, markChanged)

	// Unconditionally enforce every InstanceType nodeSelector key so tenants
	// cannot override hardware/pool placement constraints.
	if len(it.Spec.NodeSelector) > 0 {
		for k, v := range it.Spec.NodeSelector {
			if spec.NodeSelector[k] != v {
				markChanged()
				if spec.NodeSelector == nil {
					spec.NodeSelector = make(map[string]string, len(it.Spec.NodeSelector))
				}
				spec.NodeSelector[k] = v
			}
		}
	}

	for i := range it.Spec.Tolerations {
		tol := it.Spec.Tolerations[i]
		if !hasToleration(spec.Tolerations, tol.Key) {
			markChanged()
			spec.Tolerations = append(spec.Tolerations, tol)
		}
	}

	applyInstanceTypeGPUAndEnvWithConfig(spec, annotations, it, stampTrustGrants, cfg, markChanged)

	if enableRDMA && it.Spec.RDMA != nil {
		applyRDMAToPodSpecWithHook(spec, annotations, it.Spec.RDMA, stampTrustGrants, markChanged)
	}
	return changed
}

func applyInstanceTypeGPUAndEnv(
	spec *corev1.PodSpec,
	annotations *map[string]string,
	it *v1.InstanceType,
	stampTrustGrants bool,
	markChanged func(),
) {
	applyInstanceTypeGPUAndEnvWithConfig(spec, annotations, it, stampTrustGrants, nil, markChanged)
}

func applyInstanceTypeGPUAndEnvWithConfig(
	spec *corev1.PodSpec,
	annotations *map[string]string,
	it *v1.InstanceType,
	stampTrustGrants bool,
	cfg *platform.Config,
	markChanged func(),
) {
	gpuResName := instancetype.GPUResourceName(it.Spec.GPUModel)
	if it.Spec.GPU <= 0 {
		return
	}
	if spec.RuntimeClassName == nil {
		if rc := resolveVendorRuntimeClassForResource(gpuResName, cfg); rc != "" {
			markChanged()
			spec.RuntimeClassName = &rc
		}
	}
	if len(spec.Containers) > 0 && instancetype.IsNVIDIAGPUResource(gpuResName) &&
		slices.ContainsFunc(spec.Containers[0].Env, isVoidNVIDIAVisibleDevices) {
		markChanged()
		stripVoidNVIDIAVisibleDevices(&spec.Containers[0])
	}
	if len(spec.Containers) > 0 && stampTrustGrants && annotations != nil && instancetype.IsMIGResourceName(gpuResName) {
		if (*annotations)[naming.AnnotationMIGGranted] != valueTrue {
			markChanged()
			if *annotations == nil {
				*annotations = map[string]string{}
			}
			(*annotations)[naming.AnnotationMIGGranted] = valueTrue
		}
	}
}

func itSpecHasGPU(it *v1.InstanceType) bool {
	return it != nil && it.Spec.GPU > 0
}

const (
	envNVIDIAVisibleDevices = "NVIDIA_VISIBLE_DEVICES"
)

func isVoidNVIDIAVisibleDevices(e corev1.EnvVar) bool {
	if e.Name != envNVIDIAVisibleDevices || e.ValueFrom != nil {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(e.Value)) {
	case "", "void", "none":
		return true
	}
	return false
}

// stripVoidNVIDIAVisibleDevices removes NVIDIA_VISIBLE_DEVICES entries that
// suppress GPU visibility ("void", "none", or "") from the primary container
// when an NVIDIA GPU InstanceType is injected (e.g. DevBox Pods whose CR
// omitted spec.resources so the DevBox controller defaulted to void).
func stripVoidNVIDIAVisibleDevices(c *corev1.Container) bool {
	if c == nil || !slices.ContainsFunc(c.Env, isVoidNVIDIAVisibleDevices) {
		return false
	}
	kept := make([]corev1.EnvVar, 0, len(c.Env)-1)
	for i := range c.Env {
		if isVoidNVIDIAVisibleDevices(c.Env[i]) {
			continue
		}
		kept = append(kept, c.Env[i])
	}
	if len(kept) == 0 {
		c.Env = nil
	} else {
		c.Env = kept
	}
	return true
}

func applyRDMAToPodSpec(
	spec *corev1.PodSpec,
	annotations *map[string]string,
	rdma *v1.InstanceTypeRDMASpec,
	stampCNIGranted bool,
) bool {
	return applyRDMAToPodSpecWithHook(spec, annotations, rdma, stampCNIGranted, nil)
}

func applyRDMAToPodSpecWithHook(
	spec *corev1.PodSpec,
	annotations *map[string]string,
	rdma *v1.InstanceTypeRDMASpec,
	stampCNIGranted bool,
	onMutate func(),
) bool {
	changed := false
	notify := func() {
		if !changed {
			if onMutate != nil {
				onMutate()
			}
			changed = true
		}
	}
	if len(spec.Containers) > 0 && len(rdma.Resources) > 0 {
		res := &spec.Containers[0].Resources
		needsOverwrite := false
		for name, qty := range rdma.Resources {
			if cur, ok := res.Requests[name]; !ok || cur.Cmp(qty) != 0 {
				needsOverwrite = true
				break
			}
			if cur, ok := res.Limits[name]; !ok || cur.Cmp(qty) != 0 {
				needsOverwrite = true
				break
			}
		}
		if needsOverwrite {
			notify()
			overwriteResources(res, rdma.Resources)
		}
	}
	if spec.NodeSelector[naming.LabelNetworkRDMA] != valueTrue {
		notify()
		if spec.NodeSelector == nil {
			spec.NodeSelector = map[string]string{}
		}
		spec.NodeSelector[naming.LabelNetworkRDMA] = valueTrue
	}

	mode := rdma.Mode
	if mode == "" {
		if len(rdma.Annotations) > 0 {
			mode = v1.RDMAModeMultus
		} else {
			mode = v1.RDMAModeIB
		}
	}
	switch mode {
	case v1.RDMAModeMultus:
		if stampCNIGranted && annotations != nil {
			for k, v := range rdma.Annotations {
				if (*annotations)[k] != v {
					notify()
					if *annotations == nil {
						*annotations = map[string]string{}
					}
					(*annotations)[k] = v
				}
			}
			if (*annotations)[naming.AnnotationCNIGranted] != valueTrue {
				notify()
				if *annotations == nil {
					*annotations = map[string]string{}
				}
				(*annotations)[naming.AnnotationCNIGranted] = valueTrue
			}
		}
	case v1.RDMAModeIB:
		if stampCNIGranted && annotations != nil {
			if (*annotations)[naming.AnnotationCNIGranted] != valueTrue {
				notify()
				if *annotations == nil {
					*annotations = map[string]string{}
				}
				(*annotations)[naming.AnnotationCNIGranted] = valueTrue
			}
		}
	}
	return changed
}

// isSidecar reports whether an init container is a native sidecar.
func isSidecar(c *corev1.Container) bool {
	return c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways
}

func clearGPUResources(list corev1.ResourceList, extraGPUs []string) {
	for name := range list {
		if instancetype.IsGPUResourceNameWithExtra(name, extraGPUs) || instancetype.IsMIGResourceName(name) {
			delete(list, name)
		}
	}
}

// overwriteFlavorResources authoritatively replaces every resource on both
// requests and limits with the InstanceType flavor, stripping any user-supplied
// extended resources (e.g. smuggled rdma/*, nvidia.com/vgpu, or conflicting GPU/MIG
// types) so slice alignment and RDMA/MIG gating cannot be bypassed.
func overwriteFlavorResources(
	res *corev1.ResourceRequirements,
	flavor corev1.ResourceList,
	hasGPU bool,
	extraGPUs ...string,
) {
	res.Requests = make(corev1.ResourceList, len(flavor))
	res.Limits = make(corev1.ResourceList, len(flavor))
	overwriteResources(res, flavor)
	if !hasGPU {
		clearGPUResources(res.Requests, extraGPUs)
		clearGPUResources(res.Limits, extraGPUs)
	}
}

func containerEffectiveBaseResources(c *corev1.Container, applyDefaults bool) (milliCPU, memBytes, ephBytes int64) {
	milliCPU = max(c.Resources.Requests.Cpu().MilliValue(), c.Resources.Limits.Cpu().MilliValue())
	memBytes = max(c.Resources.Requests.Memory().Value(), c.Resources.Limits.Memory().Value())
	ephBytes = max(c.Resources.Requests.StorageEphemeral().Value(), c.Resources.Limits.StorageEphemeral().Value())
	if applyDefaults {
		if milliCPU == 0 {
			milliCPU = defaultStrictSecondaryCPU.MilliValue()
		}
		if memBytes == 0 {
			memBytes = defaultStrictSecondaryMem.Value()
		}
		if ephBytes == 0 {
			ephBytes = defaultStrictSecondaryEph.Value()
		}
	}
	return milliCPU, memBytes, ephBytes
}

// secondaryAndSidecarRequests returns the overflow-saturated sum of CPU (milliCPU),
// memory (bytes), and ephemeral-storage (bytes) requested/limited across
// containers[1..N] and native sidecar initContainers.
func secondaryAndSidecarRequests(ps *corev1.PodSpec, applyDefaults bool) (milliCPU, memBytes, ephBytes int64) {
	accum := func(c *corev1.Container) {
		cpu, mem, eph := containerEffectiveBaseResources(c, applyDefaults)
		milliCPU, _ = safeAddInt64(milliCPU, cpu)
		memBytes, _ = safeAddInt64(memBytes, mem)
		ephBytes, _ = safeAddInt64(ephBytes, eph)
	}
	for i := 1; i < len(ps.Containers); i++ {
		accum(&ps.Containers[i])
	}
	for i := range ps.InitContainers {
		if isSidecar(&ps.InitContainers[i]) {
			accum(&ps.InitContainers[i])
		}
	}
	return milliCPU, memBytes, ephBytes
}

func validateStrictContainerResourceBounds(scopeKind, scopeName string, res *corev1.ResourceRequirements) error {
	for name, qty := range res.Requests {
		if err := validateQuantityBounds(scopeKind, scopeName, name, qty, nil); err != nil {
			return err
		}
	}
	for name, qty := range res.Limits {
		if err := validateQuantityBounds(scopeKind, scopeName, name, qty, nil); err != nil {
			return err
		}
	}
	return nil
}

type strictResourceSum struct {
	cpu int64
	mem int64
	eph int64
}

func (s *strictResourceSum) addChecked(cpu, mem, eph int64) error {
	var err error
	if s.cpu, err = checkedAddInt64(s.cpu, cpu, string(corev1.ResourceCPU)); err != nil {
		return err
	}
	if s.mem, err = checkedAddInt64(s.mem, mem, string(corev1.ResourceMemory)); err != nil {
		return err
	}
	if s.eph, err = checkedAddInt64(s.eph, eph, string(corev1.ResourceEphemeralStorage)); err != nil {
		return err
	}
	return nil
}

func checkInitContainerAgainstSlice(name string, runningSidecars strictResourceSum, icCPU, icMem, icEph int64, itSpec *v1.InstanceTypeSpec) error {
	if itSpec == nil {
		return nil
	}
	totCPU, err := checkedAddInt64(runningSidecars.cpu, icCPU, string(corev1.ResourceCPU))
	if err != nil {
		return err
	}
	if totCPU > itSpec.CPU.MilliValue() {
		return fmt.Errorf("initContainer %q + preceding sidecars CPU (%dm) exceeds InstanceType slice (%s)",
			name, totCPU, itSpec.CPU.String())
	}
	totMem, err := checkedAddInt64(runningSidecars.mem, icMem, string(corev1.ResourceMemory))
	if err != nil {
		return err
	}
	if totMem > itSpec.Memory.Value() {
		return fmt.Errorf("initContainer %q + preceding sidecars memory (%d) exceeds InstanceType slice (%s)",
			name, totMem, itSpec.Memory.String())
	}
	if itSpec.EphemeralStorage != nil && itSpec.EphemeralStorage.Sign() > 0 && icEph > 0 {
		totEph, err := checkedAddInt64(runningSidecars.eph, icEph, string(corev1.ResourceEphemeralStorage))
		if err != nil {
			return err
		}
		if totEph > itSpec.EphemeralStorage.Value() {
			return fmt.Errorf("initContainer %q + preceding sidecars ephemeral-storage (%d) exceeds InstanceType slice (%s)",
				name, totEph, itSpec.EphemeralStorage.String())
		}
	}
	return nil
}

func checkSecondaryTotalsAgainstSlice(sec strictResourceSum, itSpec *v1.InstanceTypeSpec) error {
	if itSpec == nil {
		return nil
	}
	maxSecCPU := itSpec.CPU.MilliValue() - primaryMinCPUMilli
	if maxSecCPU <= 0 {
		maxSecCPU = max(itSpec.CPU.MilliValue()-1, 0)
	}
	if sec.cpu > 0 && sec.cpu > maxSecCPU {
		return fmt.Errorf("secondary/sidecar containers CPU (%dm) exceeds maximum headroom (%dm) of InstanceType CPU (%s)",
			sec.cpu, maxSecCPU, itSpec.CPU.String())
	}
	maxSecMem := itSpec.Memory.Value() - primaryMinMemBytes
	if maxSecMem <= 0 {
		maxSecMem = max(itSpec.Memory.Value()-1, 0)
	}
	if sec.mem > 0 && sec.mem > maxSecMem {
		return fmt.Errorf("secondary/sidecar containers memory (%d) exceeds maximum headroom (%d) of InstanceType memory (%s)",
			sec.mem, maxSecMem, itSpec.Memory.String())
	}
	if itSpec.EphemeralStorage != nil && itSpec.EphemeralStorage.Sign() > 0 && sec.eph > 0 {
		maxSecEph := itSpec.EphemeralStorage.Value() - primaryMinEphBytes
		if maxSecEph <= 0 {
			maxSecEph = max(itSpec.EphemeralStorage.Value()-1, 0)
		}
		if sec.eph > maxSecEph {
			return fmt.Errorf("secondary/sidecar containers ephemeral-storage (%d) exceeds maximum headroom (%d) of InstanceType ephemeral-storage (%s)",
				sec.eph, maxSecEph, itSpec.EphemeralStorage.String())
		}
	}
	return nil
}

// validateStrictSecondaryContainers blocks secondary app containers (containers[1..N]),
// initContainers (including native sidecars), and Pod-level spec.resources from
// requesting extended device resources (e.g. nvidia.com/*, rdma/*), overflowing
// int64 arithmetic, or exceeding the InstanceType's CPU/memory/ephemeral-storage slice.
func validateStrictSecondaryContainers(ps *corev1.PodSpec, itSpec *v1.InstanceTypeSpec) error {
	if ps.Resources != nil {
		if err := checkNoExtendedResourceList("pod spec.resources", "", ps.Resources.Requests); err != nil {
			return err
		}
		if err := checkNoExtendedResourceList("pod spec.resources", "", ps.Resources.Limits); err != nil {
			return err
		}
		if err := validateStrictContainerResourceBounds("pod spec.resources", "", ps.Resources); err != nil {
			return err
		}
	}

	var sec, runningSidecars strictResourceSum
	for i := 1; i < len(ps.Containers); i++ {
		c := &ps.Containers[i]
		if err := checkNoExtendedResources("container", c); err != nil {
			return err
		}
		if err := validateStrictContainerResourceBounds("container", c.Name, &c.Resources); err != nil {
			return err
		}
		cpu, mem, eph := containerEffectiveBaseResources(c, true)
		if err := sec.addChecked(cpu, mem, eph); err != nil {
			return err
		}
	}

	for i := range ps.InitContainers {
		ic := &ps.InitContainers[i]
		if err := checkNoExtendedResources("initContainer", ic); err != nil {
			return err
		}
		if err := validateStrictContainerResourceBounds("initContainer", ic.Name, &ic.Resources); err != nil {
			return err
		}
		if isSidecar(ic) {
			icCPU, icMem, icEph := containerEffectiveBaseResources(ic, true)
			if err := runningSidecars.addChecked(icCPU, icMem, icEph); err != nil {
				return err
			}
			if err := sec.addChecked(icCPU, icMem, icEph); err != nil {
				return err
			}
			continue
		}
		icCPU, icMem, icEph := containerEffectiveBaseResources(ic, false)
		if err := checkInitContainerAgainstSlice(ic.Name, runningSidecars, icCPU, icMem, icEph, itSpec); err != nil {
			return err
		}
	}
	return checkSecondaryTotalsAgainstSlice(sec, itSpec)
}

func checkNoExtendedResources(scopeKind string, c *corev1.Container) error {
	if err := checkNoExtendedResourceList(scopeKind, c.Name, c.Resources.Requests); err != nil {
		return err
	}
	return checkNoExtendedResourceList(scopeKind, c.Name, c.Resources.Limits)
}

func checkNoExtendedResourceList(scopeKind, scopeName string, list corev1.ResourceList) error {
	for name, qty := range list {
		if qty.Sign() > 0 && (strings.Contains(string(name), "/") || strings.HasPrefix(string(name), corev1.ResourceHugePagesPrefix)) {
			return fmt.Errorf("%s: extended resource %q is only managed on the primary container via InstanceType",
				formatScope(scopeKind, scopeName), name)
		}
	}
	return nil
}

// overwriteResources sets every resource in src on both requests and limits.
func overwriteResources(res *corev1.ResourceRequirements, src corev1.ResourceList) {
	if len(src) == 0 {
		return
	}
	if res.Requests == nil {
		res.Requests = make(corev1.ResourceList, len(src))
	}
	if res.Limits == nil {
		res.Limits = make(corev1.ResourceList, len(src))
	}
	for name, qty := range src {
		res.Requests[name] = qty.DeepCopy()
		res.Limits[name] = qty.DeepCopy()
	}
}

func hasToleration(tols []corev1.Toleration, key string) bool {
	for i := range tols {
		if tols[i].Key == key {
			return true
		}
	}
	return false
}

type admissionNamespaceInfo struct {
	ns                  *corev1.Namespace
	instanceTypePolicy  string
	queueManaged        bool
	defaultQueue        string
	defaultInstanceType string
	maxExecTimeReserved string
	maxExecTimeOnDemand string
	maxExecTimeSpot     string
	// egressProxyProfile names the platform egress profile whose httpProxy is
	// injected into Pods (workspace.scclabs.dev/egress-proxy-profile).
	egressProxyProfile string
	// defaultJobTTL carries the Workspace default spec.ttlSecondsAfterFinished
	// for batch/v1 Jobs.
	defaultJobTTL int32
	// allowedPriorityClasses optionally restricts Kubernetes Pod PriorityClasses
	// selectable in this Workspace (empty allows all four platform PriorityClasses).
	allowedPriorityClasses []string
	// enabledQueues lists the Kueue LocalQueue names enabled on this Workspace
	// (subset of reserved, ondemand, spot). Empty when no Workspace CR is present.
	enabledQueues []string
	// hasWorkspaceCR is true when a backing Workspace CR was resolved for this Namespace.
	hasWorkspaceCR bool
	// agentAccessMode holds the effective Workspace.spec.agentAccess.mode.
	agentAccessMode v1.AgentAccessMode
}

func (info *admissionNamespaceInfo) effectiveAgentAccessMode() v1.AgentAccessMode {
	if info == nil || info.agentAccessMode == "" {
		return v1.AgentAccessModeDisabled
	}
	return info.agentAccessMode
}

// agentDefaultQueue prefers elastic queues (ondemand, then spot) for workloads
// submitted by ws-agent-runner so automated agent jobs do not drain pre-paid
// reserved capacity when queue-name is omitted.
func (info *admissionNamespaceInfo) agentDefaultQueue() string {
	if info == nil {
		return ""
	}
	for _, preferred := range []string{naming.OndemandQueueName, naming.SpotQueueName} {
		if slices.Contains(info.enabledQueues, preferred) {
			return preferred
		}
	}
	return info.defaultQueue
}

// lookupNamespaceAdmission resolves admission defaults from the target Namespace
// and its materialized Workspace CR in the local informer cache (zero APIServer RTT).
// If the Workspace still references an unmaterialized WorkspaceTemplate, template
// defaults are merged on the fly from cache as a safety net.
func lookupNamespaceAdmission(
	ctx context.Context,
	c client.Reader,
	nsName string,
	cfg *platform.Config,
) (*admissionNamespaceInfo, bool, error) {
	if nsName == "" {
		return nil, true, nil
	}
	ns := &corev1.Namespace{}
	if err := c.Get(ctx, types.NamespacedName{Name: nsName}, ns); err != nil {
		if client.IgnoreNotFound(err) == nil {
			return nil, true, nil
		}
		return nil, false, err
	}
	if ns.Labels[naming.LabelWebhookMutate] != valueTrue && ns.Labels[naming.LabelWorkspace] == "" {
		return nil, true, nil
	}
	if isExemptNamespaceSuffix(nsName, cfg) {
		return nil, true, nil
	}
	info := &admissionNamespaceInfo{
		ns:                 ns,
		instanceTypePolicy: strings.TrimSpace(ns.Labels[naming.LabelInstanceTypePolicy]),
		egressProxyProfile: strings.TrimSpace(ns.Labels[naming.LabelEgressProxyProfile]),
	}

	wsName := strings.TrimSpace(ns.Labels[naming.LabelWorkspace])
	if wsName == "" {
		wsName = nsName
	}
	var computeCfg platform.ComputeConfig
	if cfg != nil {
		computeCfg = cfg.Compute
	}
	ws := &v1.Workspace{}
	wsErr := c.Get(ctx, types.NamespacedName{Name: wsName}, ws)
	switch {
	case wsErr == nil:
		wsTargetNS := ws.Spec.Namespace
		if wsTargetNS == "" {
			prefix := ""
			if cfg != nil {
				prefix = cfg.NamespacePrefix
			}
			wsTargetNS = naming.Namespace(prefix, ws.Name)
		}
		if ns.Labels[naming.LabelWorkspace] != "" || wsTargetNS == nsName {
			applyWorkspaceRecordToAdmissionInfo(ctx, c, ns, ws, info, computeCfg)
		} else {
			info.queueManaged = ns.Labels[naming.LabelQueueManaged] == valueTrue ||
				ns.Labels[naming.LabelKueueManaged] == valueTrue
		}
	case apierrors.IsNotFound(wsErr):
		// When no Workspace CR is present (e.g. standalone webhook-mutate namespaces
		// or minimal unit tests), honor explicit queue/kueue labels on standalone
		// namespaces and keep queue injection active for Workspace-labeled ones.
		info.queueManaged = ns.Labels[naming.LabelWorkspace] != "" ||
			ns.Labels[naming.LabelQueueManaged] == valueTrue ||
			ns.Labels[naming.LabelKueueManaged] == valueTrue
	default:
		// BUG-16: Fail closed on transient/RBAC Workspace read errors rather than
		// falling through with an empty enabledQueues list.
		return nil, false, wsErr
	}

	if info.queueManaged && info.defaultQueue == "" {
		if cfg != nil {
			info.defaultQueue = cfg.Compute.EffectiveDefaultQueue()
		} else {
			info.defaultQueue = naming.OndemandQueueName
		}
		if len(info.enabledQueues) > 0 && !slices.Contains(info.enabledQueues, info.defaultQueue) {
			info.defaultQueue = info.enabledQueues[0]
		}
	}
	return info, false, nil
}

func applyWorkspaceRecordToAdmissionInfo(
	ctx context.Context,
	c client.Reader,
	ns *corev1.Namespace,
	ws *v1.Workspace,
	info *admissionNamespaceInfo,
	computeCfg platform.ComputeConfig,
) {
	info.hasWorkspaceCR = true
	effectiveSpec := ws.Spec
	if effectiveSpec.TemplateRef != nil &&
		strings.TrimSpace(effectiveSpec.TemplateRef.Name) != "" &&
		ws.Status.AppliedTemplate == nil &&
		ws.Annotations[naming.AnnotationTemplateApplied] == "" {
		tpl := &v1.WorkspaceTemplate{}
		if tplErr := c.Get(ctx, types.NamespacedName{Name: strings.TrimSpace(effectiveSpec.TemplateRef.Name)}, tpl); tplErr == nil {
			effectiveSpec = template.Merge(effectiveSpec, &tpl.Spec.Defaults)
		}
	}
	if effectiveSpec.AgentAccess != nil && effectiveSpec.AgentAccess.Mode != "" {
		info.agentAccessMode = effectiveSpec.AgentAccess.Mode
	} else {
		info.agentAccessMode = v1.AgentAccessModeDisabled
	}
	if effectiveSpec.Compute != nil {
		info.queueManaged = true
		applyWorkspaceAdmissionConfig(info, effectiveSpec.Compute, ws.Status.LocalQueue, computeCfg)
		return
	}
	if q := strings.TrimSpace(ws.Status.LocalQueue); q != "" {
		info.queueManaged = true
		info.defaultQueue = q
	} else if ns.Labels[naming.LabelQueueManaged] == valueTrue || ns.Labels[naming.LabelKueueManaged] == valueTrue {
		info.queueManaged = true
	}
	if info.queueManaged {
		populateDefaultEnabledQueues(info, computeCfg)
		if info.defaultQueue != "" && !slices.Contains(info.enabledQueues, info.defaultQueue) {
			info.enabledQueues = append(info.enabledQueues, info.defaultQueue)
		}
	}
}

func populateDefaultEnabledQueues(info *admissionNamespaceInfo, computeCfg platform.ComputeConfig) {
	effWS := &v1.Workspace{}
	if capacity.EffectiveReservedEnabled(effWS, computeCfg) {
		info.enabledQueues = append(info.enabledQueues, naming.ReservedQueueName)
	}
	if capacity.EffectiveOnDemandEnabled(effWS, computeCfg) {
		info.enabledQueues = append(info.enabledQueues, naming.OndemandQueueName)
	}
	if capacity.EffectiveSpotEnabled(effWS, computeCfg) {
		info.enabledQueues = append(info.enabledQueues, naming.SpotQueueName)
	}
}

func applyWorkspaceAdmissionConfig(info *admissionNamespaceInfo, compute *v1.WorkspaceComputeSpec, statusLocalQueue string, computeCfg platform.ComputeConfig) {
	effWS := &v1.Workspace{Spec: v1.WorkspaceSpec{Compute: compute}}
	if capacity.EffectiveReservedEnabled(effWS, computeCfg) {
		info.enabledQueues = append(info.enabledQueues, naming.ReservedQueueName)
	}
	if capacity.EffectiveOnDemandEnabled(effWS, computeCfg) {
		info.enabledQueues = append(info.enabledQueues, naming.OndemandQueueName)
	}
	if capacity.EffectiveSpotEnabled(effWS, computeCfg) {
		info.enabledQueues = append(info.enabledQueues, naming.SpotQueueName)
	}
	if compute.InstanceTypePolicy != "" {
		info.instanceTypePolicy = string(compute.InstanceTypePolicy)
	}
	if q := strings.TrimSpace(compute.DefaultQueue); q != "" {
		info.defaultQueue = q
	} else if q := strings.TrimSpace(statusLocalQueue); q != "" &&
		(len(info.enabledQueues) == 0 || slices.Contains(info.enabledQueues, q)) {
		info.defaultQueue = q
	}
	if it := strings.TrimSpace(compute.DefaultInstanceType); it != "" {
		info.defaultInstanceType = it
	}
	if compute.DefaultJobTTLSecondsAfterFinished != nil {
		if ttl := *compute.DefaultJobTTLSecondsAfterFinished; ttl >= minDefaultJobTTLSeconds {
			info.defaultJobTTL = ttl
		}
	}
	if len(compute.AllowedPriorityClasses) > 0 {
		info.allowedPriorityClasses = slices.Clone(compute.AllowedPriorityClasses)
	}
	if fallback := durationToWholeSeconds(compute.MaxExecutionTime); fallback != "" {
		info.maxExecTimeReserved = fallback
		info.maxExecTimeOnDemand = fallback
		info.maxExecTimeSpot = fallback
	}
	if compute.Reserved != nil {
		if s := durationToWholeSeconds(compute.Reserved.MaxExecutionTime); s != "" {
			info.maxExecTimeReserved = s
		}
	}
	if compute.OnDemand != nil {
		if s := durationToWholeSeconds(compute.OnDemand.MaxExecutionTime); s != "" {
			info.maxExecTimeOnDemand = s
		}
	}
	if compute.Spot != nil {
		if s := durationToWholeSeconds(compute.Spot.MaxExecutionTime); s != "" {
			info.maxExecTimeSpot = s
		}
	}
}

func durationToWholeSeconds(d *metav1.Duration) string {
	if d == nil || d.Duration < time.Second {
		return ""
	}
	return strconv.FormatInt(int64(d.Duration/time.Second), 10)
}

// egressProxyEnvVars returns the proxy env defaults for a platform egress
// profile, or nil when the profile is unknown or defines no httpProxy.
func egressProxyEnvVars(profile string, cfg *platform.Config) []corev1.EnvVar {
	profile = strings.TrimSpace(profile)
	if profile == "" || cfg == nil {
		return nil
	}
	p, ok := cfg.Network.EgressProfiles[profile]
	if !ok || strings.TrimSpace(p.HTTPProxy) == "" {
		return nil
	}
	env := []corev1.EnvVar{
		{Name: "HTTP_PROXY", Value: p.HTTPProxy},
		{Name: "HTTPS_PROXY", Value: p.HTTPProxy},
	}
	if noProxy := strings.TrimSpace(p.NoProxy); noProxy != "" {
		env = append(env, corev1.EnvVar{Name: "NO_PROXY", Value: noProxy})
	}
	return env
}

// applyEgressProxyEnv injects the platform egress proxy defaults into Pod
// containers that do not declare the same variable explicitly, so tenant values
// always win. It returns whether the Pod was mutated.
func applyEgressProxyEnv(pod *corev1.Pod, profile string, cfg *platform.Config) bool {
	defaults := egressProxyEnvVars(profile, cfg)
	if len(defaults) == 0 {
		return false
	}
	changed := false
	for i := range pod.Spec.InitContainers {
		if injectDefaultEnvVars(&pod.Spec.InitContainers[i], defaults) {
			changed = true
		}
	}
	for i := range pod.Spec.Containers {
		if injectDefaultEnvVars(&pod.Spec.Containers[i], defaults) {
			changed = true
		}
	}
	return changed
}

// injectDefaultEnvVars appends defaults whose names are not already declared by
// the container (compared case-insensitively, the way proxy resolvers treat them).
func injectDefaultEnvVars(c *corev1.Container, defaults []corev1.EnvVar) bool {
	if c == nil {
		return false
	}
	return injectDefaultEnvVarsSlice(&c.Env, defaults)
}

func injectDefaultEnvVarsSlice(env *[]corev1.EnvVar, defaults []corev1.EnvVar) bool {
	declared := make(map[string]struct{}, len(*env))
	for _, e := range *env {
		declared[strings.ToUpper(e.Name)] = struct{}{}
	}
	changed := false
	for _, d := range defaults {
		if _, exists := declared[strings.ToUpper(d.Name)]; exists {
			continue
		}
		*env = append(*env, d)
		changed = true
	}
	return changed
}

func devBoxControllerOwnerRef(
	refs []metav1.OwnerReference,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) *metav1.OwnerReference {
	if !isDevBoxEnabled(cfg, enabledIntegrations) {
		return nil
	}
	ref := controllerOwnerRef(refs)
	if ref == nil || ref.Kind != kindDevBox || !strings.HasPrefix(ref.APIVersion, devBoxMetadataPrefix) {
		return nil
	}
	return ref
}

func (m *PodMutator) fetchDevBoxParentLabels(
	ctx context.Context,
	nsName string,
	ref *metav1.OwnerReference,
) map[string]string {
	if m.MetadataReader != nil {
		if meta, err := fetchOwnerMetadata(ctx, m.MetadataReader, nsName, ref); err == nil {
			return meta.Labels
		}
	}
	if m.Client == nil {
		return nil
	}
	meta, err := fetchOwnerMetadata(ctx, m.Client, nsName, ref)
	if err == nil {
		return meta.Labels
	}
	if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) || apimeta.IsNoMatchError(err) {
		return nil
	}
	if obj, objErr := fetchOwnerObject(ctx, m.Client, nsName, ref); objErr == nil {
		return obj.GetLabels()
	}
	return nil
}

// inheritDevBoxParentMetadata propagates Kueue queue/priority/max-exec-time and
// InstanceType labels from the controller-owning DevBox CR onto its child Pod
// when the DevBox controller omitted them, ensuring DevBox Pods enter Kueue.
func (m *PodMutator) inheritDevBoxParentMetadata(
	ctx context.Context,
	pod *corev1.Pod,
	nsName string,
	ref *metav1.OwnerReference,
	queueManaged bool,
) bool {
	if ref == nil || pod == nil {
		return false
	}
	wantQueue := m.KueueEnabled && queueManaged
	needInherit := instanceTypeFromLabels(pod.Labels) == "" ||
		(wantQueue && (pod.Labels[labelKueueQueueName] == "" ||
			pod.Labels[naming.LabelKueuePriorityClass] == "" ||
			pod.Labels[naming.LabelKueueMaxExecTimeSeconds] == ""))
	if !needInherit {
		return false
	}
	parentLabels := m.fetchDevBoxParentLabels(ctx, nsName, ref)
	if len(parentLabels) == 0 {
		return false
	}
	changed := false
	copyIfMissing := func(key string) {
		if pod.Labels[key] != "" {
			return
		}
		if v := strings.TrimSpace(parentLabels[key]); v != "" {
			if pod.Labels == nil {
				pod.Labels = map[string]string{}
			}
			pod.Labels[key] = v
			changed = true
		}
	}
	copyIfMissing(naming.LabelInstanceType)
	if wantQueue {
		copyIfMissing(labelKueueQueueName)
		copyIfMissing(naming.LabelKueuePriorityClass)
		copyIfMissing(naming.LabelKueueMaxExecTimeSeconds)
	}
	return changed
}

func alignPodWorkloadPriorityClass(
	mutated *corev1.Pod,
	effectiveQueue string,
	hasSuspendedParent, queueGoverned, isKueueCaller bool,
) (bool, error) {
	if curWPC := mutated.Labels[naming.LabelKueuePriorityClass]; curWPC != "" {
		if queueGoverned && !isKueueCaller {
			if err := validateWorkloadPriorityClassForQueue(effectiveQueue, curWPC); err != nil {
				return false, err
			}
		}
		return false, nil
	}
	if hasSuspendedParent || !queueGoverned || effectiveQueue == "" {
		return false, nil
	}
	wpc := defaultWorkloadPriorityClassForQueue(effectiveQueue)
	if wpc == "" {
		return false, nil
	}
	if mutated.Labels == nil {
		mutated.Labels = map[string]string{}
	}
	mutated.Labels[naming.LabelKueuePriorityClass] = wpc
	return true, nil
}

func resolveAndValidatePodQueue(
	mutated *corev1.Pod,
	nsInfo *admissionNamespaceInfo,
	hasSuspendedParent, queueGoverned, isKueueCaller, agentRunner bool,
) (string, bool, error) {
	changed := false
	if !hasSuspendedParent && queueGoverned && mutated.Labels[labelKueueQueueName] == "" {
		if mutated.Labels == nil {
			mutated.Labels = map[string]string{}
		}
		defaultQ := nsInfo.defaultQueue
		if agentRunner {
			defaultQ = nsInfo.agentDefaultQueue()
		}
		mutated.Labels[labelKueueQueueName] = defaultQ
		changed = true
	}
	effectiveQueue := mutated.Labels[labelKueueQueueName]
	if effectiveQueue == "" {
		effectiveQueue = mutated.Labels[labelKueueLocalQueueName]
	}
	if !hasSuspendedParent && queueGoverned && !isKueueCaller {
		if err := validateEnabledQueueName(effectiveQueue, nsInfo.enabledQueues); err != nil {
			return "", false, err
		}
	}
	return effectiveQueue, changed, nil
}

// applyPodQueueAlignment defaults the Kueue queue and max execution time on
// standalone/leaf-queued Pods (including DevBox workload Pods) and aligns
// queue-class, WorkloadPriorityClass, and priorityClassName.
func (m *PodMutator) applyPodQueueAlignment(
	ctx context.Context,
	mutated *corev1.Pod,
	nsInfo *admissionNamespaceInfo,
	username string,
	trusted bool,
	isKueueCaller bool,
	devBoxOwned bool,
	agentRunner bool,
	kueueAdmittedInfo *kueueAdmittedWorkloadInfo,
	cfg *platform.Config,
) (bool, error) {
	if !m.KueueEnabled || !nsInfo.queueManaged {
		return false, nil
	}
	hasSuspendedParent := kueueAdmittedInfo != nil || (trusted && podHasKueueSuspendedParent(mutated, username, cfg, m.EnabledIntegrations))
	queueGoverned := !trusted || devBoxOwned
	effectiveQueue, changed, err := resolveAndValidatePodQueue(mutated, nsInfo, hasSuspendedParent, queueGoverned, isKueueCaller, agentRunner)
	if err != nil {
		return false, err
	}
	if kueueAdmittedInfo != nil {
		for _, k := range []string{labelKueueQueueName, labelKueueLocalQueueName} {
			if q := strings.TrimSpace(mutated.Labels[k]); q != "" && q != kueueAdmittedInfo.queueName {
				return false, denyErr(
					reasonQueuePolicy,
					"pod label %s=%q conflicts with admitted Kueue Workload queue %q",
					k, q, kueueAdmittedInfo.queueName,
				)
			}
		}
		effectiveQueue = kueueAdmittedInfo.queueName
	}
	wpcChanged, err := alignPodWorkloadPriorityClass(mutated, effectiveQueue, hasSuspendedParent, queueGoverned, isKueueCaller)
	if err != nil {
		return false, err
	}
	if wpcChanged {
		changed = true
	}
	origPriorityClass := mutated.Spec.PriorityClassName
	if devBoxOwned && origPriorityClass != "" && !isKueueCaller {
		if err := validateTenantPriorityClassWithAllowed(origPriorityClass, m.KueueEnabled, nsInfo.allowedPriorityClasses); err != nil {
			return false, err
		}
	}
	defaultNonSpotPriority := naming.PriorityBatch
	if devBoxOwned {
		defaultNonSpotPriority = naming.PriorityInteractive
	}
	qChanged, err := alignQueuePriorityAndLabelsWithAllowed(
		effectiveQueue,
		&mutated.Spec,
		true,
		!queueGoverned,
		defaultNonSpotPriority,
		nsInfo.allowedPriorityClasses,
	)
	if err != nil {
		return false, err
	}
	if qChanged {
		changed = true
	}
	// Built-in Kubernetes Priority admission mutates Pod.Spec.Priority to 0 before
	// MutatingAdmissionWebhooks run when priorityClassName is omitted. Sync Spec.Priority
	// with the injected PriorityClass value (or clear it if lookup is unavailable) so
	// Priority validation accepts the mutated Pod with the real integer priority.
	if origPriorityClass == "" && mutated.Spec.PriorityClassName != "" {
		if m.syncInjectedPodPriority(ctx, mutated) {
			changed = true
		}
	}
	if !hasSuspendedParent && effectiveQueue != "" {
		skipDefaultMaxExec := isPlatformServingControllerPod(mutated.OwnerReferences) && effectiveQueue != naming.SpotQueueName
		tChanged, tErr := applyPodMaxExecTime(mutated, nsInfo, effectiveQueue, trusted, queueGoverned, skipDefaultMaxExec)
		if tErr != nil {
			return false, tErr
		}
		if tChanged {
			changed = true
		}
	}
	return changed, nil
}

func (m *PodMutator) syncInjectedPodPriority(ctx context.Context, pod *corev1.Pod) bool {
	pc := &schedulingv1.PriorityClass{}
	if m.catalogReader() != nil && m.catalogReader().Get(ctx, types.NamespacedName{Name: pod.Spec.PriorityClassName}, pc) == nil {
		changed := false
		val := pc.Value
		if pod.Spec.Priority == nil || *pod.Spec.Priority != val {
			pod.Spec.Priority = &val
			changed = true
		}
		if pc.PreemptionPolicy != nil {
			pp := *pc.PreemptionPolicy
			if pod.Spec.PreemptionPolicy == nil || *pod.Spec.PreemptionPolicy != pp {
				pod.Spec.PreemptionPolicy = &pp
				changed = true
			}
		}
		return changed
	}
	changed := false
	if pod.Spec.Priority != nil {
		pod.Spec.Priority = nil
		changed = true
	}
	if pod.Spec.PreemptionPolicy != nil {
		pod.Spec.PreemptionPolicy = nil
		changed = true
	}
	return changed
}

func helperRoleLabelKey(labels map[string]string, cfg *platform.Config, enabledIntegrations map[string]bool) (string, bool) {
	if labels[naming.LabelWorkloadRole] == naming.WorkloadRoleHelper {
		return naming.LabelWorkloadRole, true
	}
	if isDevBoxEnabled(cfg, enabledIntegrations) && labels[labelWorkloadRole] == workloadRoleHelper {
		return labelWorkloadRole, true
	}
	return "", false
}

func applyPodMaxExecTime(
	mutated *corev1.Pod,
	nsInfo *admissionNamespaceInfo,
	effectiveQueue string,
	trusted bool,
	injectDefault bool,
	skipDefault bool,
) (bool, error) {
	ceilingSecs, ceilingStr := nsInfo.maxExecTimeForQueue(effectiveQueue)
	if raw, exists := mutated.Labels[naming.LabelKueueMaxExecTimeSeconds]; exists {
		if !trusted {
			if err := validateMaxExecTimeValue(raw, ceilingSecs); err != nil {
				return false, err
			}
		}
		return false, nil
	}
	if !injectDefault || skipDefault || ceilingStr == "" {
		return false, nil
	}
	if mutated.Labels == nil {
		mutated.Labels = map[string]string{}
	}
	mutated.Labels[naming.LabelKueueMaxExecTimeSeconds] = ceilingStr
	return true, nil
}

// alignQueuePriorityAndLabels ensures workloads routed to the spot queue carry
// a low-priority PriorityClassName (defaulting to ws-spot, rejecting high-priority
// classes), and defaults empty priorityClassName on tenant reserved/ondemand
// workloads to ws-batch.
func defaultWorkloadPriorityClassForQueue(queueName string) string {
	switch queueName {
	case naming.ReservedQueueName:
		return naming.WorkloadPriorityReserved
	case naming.OndemandQueueName:
		return naming.WorkloadPriorityOnDemand
	case naming.SpotQueueName:
		return naming.WorkloadPrioritySpot
	default:
		return ""
	}
}

// validateEnabledQueueName rejects explicit kueue.x-k8s.io/queue-name values that
// are not enabled on the target Workspace, giving immediate admission feedback
// instead of leaving Pods permanently SchedulingGated in Kueue.
func validateEnabledQueueName(queueName string, enabledQueues []string) error {
	queueName = strings.TrimSpace(queueName)
	if queueName == "" || len(enabledQueues) == 0 {
		return nil
	}
	if slices.Contains(enabledQueues, queueName) {
		return nil
	}
	return denyErr(
		reasonQueuePolicy,
		"queue %q is not enabled in this Workspace (enabled queues: %s)",
		queueName, strings.Join(enabledQueues, ", "),
	)
}

// validateWorkloadPriorityClassForQueue rejects tenant kueue.x-k8s.io/priority-class
// values that do not strictly match effectiveQueue, closing cross-queue priority
// spoofing (e.g. ws-reserved on ondemand or ws-ondemand on spot).
func validateWorkloadPriorityClassForQueue(effectiveQueue, wpc string) error {
	wpc = strings.TrimSpace(wpc)
	if wpc == "" {
		return nil
	}
	want := defaultWorkloadPriorityClassForQueue(effectiveQueue)
	if want != "" {
		if wpc != want {
			return denyErr(
				reasonKueueTamper,
				"label %s=%q does not match queue %q (expected %q)",
				naming.LabelKueuePriorityClass, wpc, effectiveQueue, want,
			)
		}
		return nil
	}
	if wpc == naming.WorkloadPriorityReserved || wpc == naming.WorkloadPriorityOnDemand {
		return denyErr(
			reasonKueueTamper,
			"label %s=%q is reserved for platform queues",
			naming.LabelKueuePriorityClass, wpc,
		)
	}
	return nil
}

func effectiveDefaultNonSpotPriority(preferred string, allowed []string) string {
	if len(allowed) == 0 {
		return preferred
	}
	if preferred != "" && slices.Contains(allowed, preferred) {
		return preferred
	}
	for _, candidate := range []string{naming.PriorityBatch, naming.PriorityInteractive, naming.PriorityServing} {
		if slices.Contains(allowed, candidate) {
			return candidate
		}
	}
	return ""
}

func alignQueuePriorityAndLabelsWithAllowed(
	queueName string,
	podSpec *corev1.PodSpec,
	injectDefaults bool,
	trusted bool,
	defaultNonSpotPriority string,
	allowed []string,
) (bool, error) {
	changed := false
	switch queueName {
	case naming.SpotQueueName:
		if podSpec != nil {
			if podSpec.PriorityClassName == "" {
				if injectDefaults {
					if !trusted && len(allowed) > 0 && !slices.Contains(allowed, naming.PrioritySpot) {
						return false, denyErr(
							reasonQueuePolicy,
							"priorityClassName %q required by the %s queue is not allowed by Workspace allowedPriorityClasses (%s)",
							naming.PrioritySpot, naming.SpotQueueName, strings.Join(allowed, ", "),
						)
					}
					podSpec.PriorityClassName = naming.PrioritySpot
					changed = true
				}
			} else if !trusted && podSpec.PriorityClassName != naming.PrioritySpot {
				return false, denyErr(
					reasonQueuePolicy,
					"workloads in the %s queue must use %s priorityClassName (got %q)",
					naming.SpotQueueName, naming.PrioritySpot, podSpec.PriorityClassName,
				)
			}
		}
	case naming.ReservedQueueName, naming.OndemandQueueName:
		if podSpec != nil {
			if podSpec.PriorityClassName == "" {
				if injectDefaults && !trusted {
					chosen := effectiveDefaultNonSpotPriority(defaultNonSpotPriority, allowed)
					if chosen == "" {
						return false, denyErr(
							reasonQueuePolicy,
							"no non-spot priorityClassName is permitted by Workspace allowedPriorityClasses (%s)",
							strings.Join(allowed, ", "),
						)
					}
					podSpec.PriorityClassName = chosen
					changed = true
				}
			} else if !trusted && podSpec.PriorityClassName == naming.PrioritySpot {
				return false, denyErr(
					reasonQueuePolicy,
					"workloads in the %s queue must not use spot priorityClassName %q",
					queueName, podSpec.PriorityClassName,
				)
			}
		}
	}
	return changed, nil
}
