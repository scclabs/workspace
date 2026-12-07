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
	"maps"
	"net/http"
	"path"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	labelKueueQueueName      = "kueue.x-k8s.io/queue-name"
	labelWorkloadRole        = "devbox.scclabs.dev/workload-role"
	workloadRoleHelper       = "helper"
	kindJob                  = "Job"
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
	queueClassSpot           = "Spot"
	// runtimeClassNVIDIA is the RuntimeClass that exposes NVIDIA GPUs to a container.
	runtimeClassNVIDIA = "nvidia"
	// overlayNRIAnnotationPrefix namespaces Pod annotations consumed by the host overlay-nri plugin.
	overlayNRIAnnotationPrefix       = "overlay.nri.scclabs.dev/"
	overlayShmSizePercentAnnotPrefix = overlayNRIAnnotationPrefix + "shm-size-percent."
	shmMountPath                     = "/dev/shm"
)

var (
	// protectedMetadataPrefixes are reserved for platform controllers and webhooks.
	// Non-trusted callers may not set these keys on Workloads or PodTemplates.
	protectedMetadataPrefixes = []string{
		"devbox.scclabs.dev/",
		"security.workspace.scclabs.dev/",
		"k8s.v1.cni.cncf.io/",
		"v1.multus-cni.io/",
		"ipam.spidernet.io/",
		overlayNRIAnnotationPrefix,
	}

	// cniAnnotationPrefixes are stripped on non-trusted Pod CREATE before
	// authoritative RDMA injection so unknown CRDs cannot smuggle CNI/IPAM config.
	cniAnnotationPrefixes = []string{
		"k8s.v1.cni.cncf.io/",
		"v1.multus-cni.io/",
		"ipam.spidernet.io/",
		"security.workspace.scclabs.dev/",
	}

	// platformStripPrefixes are non-CNI platform hook annotation prefixes stripped
	// on non-trusted Pod CREATE so tenants cannot trigger privileged node NRI hooks.
	platformStripPrefixes = []string{
		overlayNRIAnnotationPrefix,
	}
)

// PodMutator enforces InstanceType resource alignment, defaults the Kueue queue
// label on standalone/leaf-queued Pods, sets the GPU RuntimeClass, injects
// Multus/Spiderpool RDMA networking on verified multi-node workloads, and applies
// baseline security defaults (RuntimeDefault seccomp, drop NET_RAW).
type PodMutator struct {
	Client client.Reader
	// CatalogReader optionally provides a cached client.Reader for low-cardinality
	// catalog lookups (Namespace, InstanceType, StorageClass). Falls back to Client.
	CatalogReader client.Reader
	Decoder       admission.Decoder
	// Config optionally provides platform-wide Optional-mode resource guardrails.
	Config *platform.Loader
	// KueueEnabled controls whether default kueue.x-k8s.io/queue-name labels are
	// injected onto Pods without Kueue-suspended parents.
	KueueEnabled bool
	// TrustedSAPrefixes optionally overrides controller ServiceAccount prefixes
	// permitted to submit standalone helper pods or platform serving pods directly.
	TrustedSAPrefixes []string
	// IdentityNamespaces lists dedicated identity namespaces (e.g. workspace-accounts,
	// workspace-managers) whose ServiceAccounts must never be treated as system controllers.
	IdentityNamespaces []string
}

func (m *PodMutator) catalogReader() client.Reader {
	if m.CatalogReader != nil {
		return m.CatalogReader
	}
	return m.Client
}

// Handle processes Pod admission mutation requests.
func (m *PodMutator) Handle(ctx context.Context, req admission.Request) admission.Response {
	resp, reason := m.handle(ctx, req)
	observeAdmission(webhookNamePod, resp, reason)
	return resp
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

	trusted := isTrustedCallerWithPrefixes(req.UserInfo.Username, m.TrustedSAPrefixes) ||
		isVerifiedPlatformServingPod(pod, req.UserInfo.Username)
	if pod.Labels[labelWorkloadRole] == workloadRoleHelper {
		if !isJobOwnedHelperPod(pod.OwnerReferences, req.UserInfo.Username) && !trusted {
			return admission.Denied(fmt.Sprintf(
				"label %s=%s is reserved for platform controllers",
				labelWorkloadRole, workloadRoleHelper,
			)), reasonSecurityGuard
		}
		return admission.Allowed("helper pod is exempt from workspace mutation"), reasonExempt
	}

	if denyMsg, reason := validateIncomingPod(pod, req.UserInfo.Username, trusted, m.KueueEnabled); denyMsg != "" {
		return admission.Denied(denyMsg), reason
	}
	if !trusted {
		if err := validateForbiddenEnvFrom(ctx, m.Client, nsName, &pod.Spec); err != nil {
			return admission.Denied(err.Error()), reasonSecurityGuard
		}
		if err := validateForbiddenPlatformSecrets(ctx, m.Client, nsName, &pod.Spec); err != nil {
			return admission.Denied(err.Error()), reasonSecurityGuard
		}
		if err := m.verifyPodControllerOwner(ctx, nsName, req.UserInfo.Username, pod.OwnerReferences); err != nil {
			return admission.Denied(err.Error()), reasonSecurityGuard
		}
	}

	mutated := pod.DeepCopy()
	changed := applyTenantPodBaseline(mutated, trusted)
	jfsChanged, err := maskJuiceFSConfigMountsWithCatalog(ctx, m.Client, catReader, nsName, mutated)
	if err != nil {
		return admission.Denied(err.Error()), reasonSecurityGuard
	}
	if jfsChanged {
		changed = true
	}

	qChanged, qErr := m.applyPodQueueAlignment(ctx, mutated, nsInfo, trusted)
	if qErr != nil {
		return admission.Denied(qErr.Error()), denyReason(qErr, reasonQueuePolicy)
	}
	if qChanged {
		changed = true
	}

	rdmaRequested, err := parseRDMARequest(mutated.Labels, mutated.Annotations)
	if err != nil {
		return admission.Denied(err.Error()), reasonRDMAPolicy
	}
	if rdmaRequested {
		if err := verifyPodMultiNodeOwner(ctx, m.Client, nsName, mutated.OwnerReferences); err != nil {
			return admission.Denied(err.Error()), reasonRDMAPolicy
		}
	}

	itName := resolvePodInstanceTypeName(mutated, nsInfo.defaultInstanceType, trusted, &changed)
	if itName == "" {
		return m.handlePodWithoutInstanceType(ctx, req, nsInfo.ns, cfg, mutated, rdmaRequested, trusted, changed)
	}

	it, itErr := m.fetchAndCheckInstanceType(ctx, itName, rdmaRequested, cfg)
	if itErr != nil {
		return admission.Denied(itErr.Error()), denyReason(itErr, reasonInstanceTypeNotFound)
	}

	if !trusted {
		if err := validateStrictSecondaryContainers(&pod.Spec, &it.Spec); err != nil {
			return admission.Denied(err.Error()), reasonSecurityGuard
		}
	}

	extraGPUs := gpuExtraResources(cfg)
	applyInstanceTypeToPod(mutated, it, rdmaRequested, extraGPUs...)
	if !trusted {
		allowMIG := mutated.Annotations[naming.AnnotationMIGGranted] == valueTrue
		if err := validateFinalRuntimeClass(&mutated.Spec, allowMIG, extraGPUs...); err != nil {
			return admission.Denied(err.Error()), denyReason(err, reasonSecurityGuard)
		}
	}
	return marshalPatch(req, mutated), reasonOK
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

func validateIncomingPod(pod *corev1.Pod, username string, trusted bool, kueueEnabled bool) (string, string) {
	if trusted {
		return "", ""
	}
	isKueue := strings.HasPrefix(username, "system:serviceaccount:kueue-system:")
	if !isKueue &&
		pod.Labels[labelKueueManaged] != "" &&
		!hasKueueSchedulingGate(pod.Spec.SchedulingGates) {
		return fmt.Sprintf("label %s cannot be set without Kueue admission schedulingGates", labelKueueManaged), reasonKueueTamper
	}
	for k, v := range pod.Annotations {
		if strings.HasPrefix(k, "container.apparmor.security.beta.kubernetes.io/") &&
			strings.EqualFold(strings.TrimSpace(v), "unconfined") {
			return fmt.Sprintf("annotation %q=unconfined is forbidden in Workspace namespaces", k), reasonSecurityGuard
		}
	}
	opts := tenantPodValidateOpts{
		kueueEnabled:         kueueEnabled,
		allowPoolTolerations: kueueEnabled && (isKueue || hasKueueSuspendedParent(pod.OwnerReferences)),
	}
	if err := validateTenantPodTemplateSpec(&pod.Spec, opts); err != nil {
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

func applyTenantPodBaseline(pod *corev1.Pod, trusted bool) bool {
	if trusted {
		return false
	}
	cniChanged := stripProtectedCNIAnnotations(pod.Annotations)
	platformChanged := stripProtectedPlatformAnnotations(pod.Annotations)
	secChanged := ensurePodSecurityDefaults(pod)
	return cniChanged || platformChanged || secChanged
}

func resolvePodInstanceTypeName(pod *corev1.Pod, defaultIT string, trusted bool, changed *bool) string {
	itName := instanceTypeFromMeta(pod.Labels, pod.Annotations)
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

func (m *PodMutator) fetchAndCheckInstanceType(
	ctx context.Context,
	itName string,
	rdmaRequested bool,
	cfg *platform.Config,
) (*v1.InstanceType, error) {
	it := &v1.InstanceType{}
	if err := m.catalogReader().Get(ctx, types.NamespacedName{Name: itName}, it); err != nil {
		return nil, denyErr(reasonInstanceTypeNotFound, "instance type %q not found: %v", itName, err)
	}
	if err := validateInstanceTypeMIGPolicy(it, cfg); err != nil {
		return nil, err
	}
	if !rdmaRequested {
		return it, nil
	}
	if it.Spec.RDMA == nil {
		return nil, denyErr(
			reasonRDMAPolicy,
			"instance type %q does not support RDMA; only full-node RDMA instance types may set %s=true",
			itName, naming.LabelNetworkRDMA,
		)
	}
	if it.Spec.RDMA.Mode != "" && it.Spec.RDMA.Mode != v1.RDMAModeMultus && it.Spec.RDMA.Mode != v1.RDMAModeIB {
		return nil, denyErr(
			reasonRDMAPolicy,
			"instance type %q uses forbidden RDMA mode %q; only Multus (Spiderpool) or IB is allowed",
			itName, it.Spec.RDMA.Mode,
		)
	}
	return it, nil
}

func (m *PodMutator) handlePodWithoutInstanceType(
	ctx context.Context,
	req admission.Request,
	nsObj *corev1.Namespace,
	cfg *platform.Config,
	mutated *corev1.Pod,
	rdmaRequested bool,
	trusted bool,
	changed bool,
) (admission.Response, string) {
	extraGPUs := gpuExtraResources(cfg)
	if trusted && isPlatformServingControllerPod(mutated.OwnerReferences) && !rdmaRequested {
		nsName := req.Namespace
		if nsObj != nil && nsObj.Name != "" {
			nsName = nsObj.Name
		}
		if namespaceHasComputeResourceQuota(ctx, m.Client, nsName) && cfg != nil {
			if defaultOptionalContainerResources(&mutated.Spec, cfg.InstanceTypes.OptionalGuardrails, extraGPUs...) {
				changed = true
			}
		}
		if !changed {
			return admission.Allowed("platform controller pod requires no instanceType mutation"), reasonExempt
		}
		return marshalPatch(req, mutated), reasonOK
	}
	if !isOptionalInstanceType(nsObj, cfg) {
		return admission.Denied(fmt.Sprintf(
			"pod must specify %s in labels or annotations",
			naming.LabelInstanceType,
		)), reasonInstanceTypeMissing
	}
	optChanged, optErr := applyOptionalNativePodSpec(ctx, m.catalogReader(), &mutated.Spec, &mutated.Annotations, rdmaRequested, true, cfg)
	if optErr != nil {
		return admission.Denied(optErr.Error()), denyReason(optErr, reasonOptionalGuardrail)
	}
	if !trusted {
		if err := validateFinalRuntimeClass(&mutated.Spec, false, extraGPUs...); err != nil {
			return admission.Denied(err.Error()), denyReason(err, reasonSecurityGuard)
		}
	}
	if !changed && !optChanged {
		return admission.Allowed("optional instanceType pod requires no mutation"), reasonOK
	}
	return marshalPatch(req, mutated), reasonOK
}

func namespaceHasComputeResourceQuota(ctx context.Context, c client.Reader, ns string) bool {
	if c == nil || ns == "" {
		return false
	}
	for _, rqName := range []string{naming.NamespaceResourceQuotaName, naming.ResourceQuotaName} {
		rq := &corev1.ResourceQuota{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: rqName}, rq); err != nil {
			continue
		}
		if _, hasCPU := rq.Spec.Hard[corev1.ResourceRequestsCPU]; hasCPU {
			return true
		}
		if _, hasMem := rq.Spec.Hard[corev1.ResourceRequestsMemory]; hasMem {
			return true
		}
	}
	return false
}

func marshalPatch(req admission.Request, obj any) admission.Response {
	raw, err := json.Marshal(obj)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}
	return admission.PatchResponseFromRaw(req.Object.Raw, raw)
}

func stripProtectedCNIAnnotations(annotations map[string]string) bool {
	if len(annotations) == 0 {
		return false
	}
	changed := false
	for k := range annotations {
		for _, p := range cniAnnotationPrefixes {
			if strings.HasPrefix(k, p) {
				delete(annotations, k)
				changed = true
				break
			}
		}
	}
	return changed
}

func stripProtectedPlatformAnnotations(annotations map[string]string) bool {
	if len(annotations) == 0 {
		return false
	}
	changed := false
	for k := range annotations {
		for _, p := range platformStripPrefixes {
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
	if c.SecurityContext == nil {
		c.SecurityContext = &corev1.SecurityContext{}
	}
	if c.SecurityContext.Capabilities == nil {
		c.SecurityContext.Capabilities = &corev1.Capabilities{}
	}
	for _, capName := range c.SecurityContext.Capabilities.Drop {
		if capName == "ALL" || capName == "NET_RAW" {
			return false
		}
	}
	c.SecurityContext.Capabilities.Drop = append(c.SecurityContext.Capabilities.Drop, "NET_RAW")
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
// workload with at least 2 RDMA replicas.
func verifyPodMultiNodeOwner(
	ctx context.Context,
	c client.Reader,
	namespace string,
	refs []metav1.OwnerReference,
) error {
	ref := controllerOwnerRef(refs)
	if ref == nil {
		return fmt.Errorf("%s=true is only permitted on multi-node distributed workloads, not standalone Pods", naming.LabelNetworkRDMA)
	}
	curRefs := refs
	firstRef := ref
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
	return u, nil
}

func isMultiNodeCapableKind(kind string) bool {
	return slices.Contains([]string{
		kindJob, kindJobSet, kindTrainJob, kindMPIJob, kindPyTorchJob, kindTFJob,
		kindPaddleJob, kindXGBoostJob, kindJAXJob, kindDeployment, kindReplicaSet,
		kindStatefulSet, kindLeaderWorkerSet, kindRayCluster, kindRayJob,
	}, kind)
}

func effectiveIdentityNamespaces(configured []string) []string {
	if len(configured) > 0 {
		return configured
	}
	return []string{naming.AccountsNamespace, naming.ManagersNamespace}
}

func isSystemControllerCaller(username, workloadNamespace string, identityNamespaces []string) bool {
	if !strings.HasPrefix(username, "system:serviceaccount:") ||
		strings.HasPrefix(username, "system:serviceaccount:"+workloadNamespace+":") {
		return false
	}
	for _, ns := range effectiveIdentityNamespaces(identityNamespaces) {
		if ns != "" && strings.HasPrefix(username, "system:serviceaccount:"+ns+":") {
			return false
		}
	}
	return true
}

func (m *PodMutator) verifyPodControllerOwner(
	ctx context.Context,
	namespace string,
	username string,
	refs []metav1.OwnerReference,
) error {
	ref := controllerOwnerRef(refs)
	if ref == nil {
		return nil
	}
	if !isSystemControllerCaller(username, namespace, m.IdentityNamespaces) {
		return fmt.Errorf("controller ownerReference %s/%s cannot be set on Pods by tenant callers", ref.Kind, ref.Name)
	}
	if ref.Kind == kindJob && username != saJobController {
		return fmt.Errorf("controller ownerReference Kind=Job is reserved for %s", saJobController)
	}
	if hasKueueSuspendedParent(refs) && ref.Kind != kindJob {
		owner, err := fetchOwnerObject(ctx, m.Client, namespace, ref)
		if err != nil {
			return fmt.Errorf("verify parent %s/%s: %w", ref.Kind, ref.Name, err)
		}
		if ref.UID != "" && owner.GetUID() != ref.UID {
			return fmt.Errorf("parent %s/%s UID mismatch", ref.Kind, ref.Name)
		}
		if isParentWorkloadSuspended(owner) {
			return fmt.Errorf("cannot create child Pod while parent %s/%s is suspended", ref.Kind, ref.Name)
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

// hasParentWorkloadOwner reports whether ownerRefs includes a parent workload
// controller (used by WorkloadMutator to avoid duplicate top-level queue labels
// on child JobSets/Jobs/ReplicaSets).
func hasParentWorkloadOwner(refs []metav1.OwnerReference) bool {
	ref := controllerOwnerRef(refs)
	if ref == nil {
		return false
	}
	switch ref.Kind {
	case kindJob, kindJobSet, kindTrainJob, kindMPIJob, kindPyTorchJob, kindTFJob,
		kindPaddleJob, kindXGBoostJob, kindJAXJob, kindRayCluster, kindRayJob,
		kindDeployment, kindReplicaSet, kindStatefulSet, kindDaemonSet, kindLeaderWorkerSet:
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

func instanceTypeFromMeta(labels, annotations map[string]string) string {
	if v := labels[naming.LabelInstanceType]; v != "" {
		return v
	}
	return annotations[naming.LabelInstanceType]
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

func applyInstanceTypeToPod(pod *corev1.Pod, it *v1.InstanceType, enableRDMA bool, extraGPUs ...string) {
	applyInstanceTypeToPodSpec(&pod.Spec, &pod.Annotations, it, enableRDMA, true, extraGPUs...)
	backfillOverlayShmSizeLimits(pod)
}

// backfillOverlayShmSizeLimits sizes memory-backed /dev/shm emptyDir volumes
// for containers carrying overlay.nri.scclabs.dev/shm-size-percent.<container>
// once InstanceType memory limits have been injected onto the Pod. Existing
// sizeLimits are preserved so explicit sizing is never overwritten.
func backfillOverlayShmSizeLimits(pod *corev1.Pod) {
	if pod == nil || len(pod.Annotations) == 0 || len(pod.Spec.Volumes) == 0 {
		return
	}
	var keys []string
	for k := range pod.Annotations {
		if strings.HasPrefix(k, overlayShmSizePercentAnnotPrefix) {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return
	}
	slices.Sort(keys)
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
	}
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

// applyInstanceTypeToPodSpec authoritatively applies an InstanceType to a PodSpec.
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
) {
	// Clear Pod-level spec.resources so KEP-2837 Pod-level resources cannot
	// bypass Strict InstanceType slice alignment or smuggle extended devices.
	spec.Resources = nil

	flavor := instancetype.ResourceList(&it.Spec)
	sidecarCPU, sidecarMem := secondaryAndSidecarRequests(spec)
	primaryFlavor := maps.Clone(flavor)
	if sidecarCPU > 0 {
		remMilli := max(it.Spec.CPU.MilliValue()-sidecarCPU, 100)
		primaryFlavor[corev1.ResourceCPU] = *resource.NewMilliQuantity(remMilli, resource.DecimalSI)
	}
	if sidecarMem > 0 {
		remMem := max(it.Spec.Memory.Value()-sidecarMem, 64<<20)
		primaryFlavor[corev1.ResourceMemory] = *resource.NewQuantity(remMem, resource.BinarySI)
	}
	if len(spec.Containers) > 0 {
		overwriteFlavorResources(&spec.Containers[0].Resources, primaryFlavor, it.Spec.GPU > 0, extraGPUs...)
	}
	initShape := corev1.ResourceList{}
	for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		if q, ok := primaryFlavor[name]; ok {
			initShape[name] = q
		}
	}
	for i := range spec.InitContainers {
		c := &spec.InitContainers[i]
		if isSidecar(c) {
			continue
		}
		if len(c.Resources.Requests) == 0 && len(c.Resources.Limits) == 0 {
			fillResources(&c.Resources, initShape)
		}
	}

	if len(it.Spec.NodeSelector) > 0 {
		if spec.NodeSelector == nil {
			spec.NodeSelector = map[string]string{}
		}
		for k, v := range it.Spec.NodeSelector {
			if _, exists := spec.NodeSelector[k]; !exists {
				spec.NodeSelector[k] = v
			}
		}
	}

	for i := range it.Spec.Tolerations {
		tol := it.Spec.Tolerations[i]
		if !hasToleration(spec.Tolerations, tol.Key) {
			spec.Tolerations = append(spec.Tolerations, tol)
		}
	}

	gpuResName := instancetype.GPUResourceName(it.Spec.GPUModel)
	if it.Spec.GPU > 0 {
		if spec.RuntimeClassName == nil && instancetype.IsNVIDIAGPUResource(gpuResName) {
			rc := runtimeClassNVIDIA
			spec.RuntimeClassName = &rc
		}
		if len(spec.Containers) > 0 && stampTrustGrants && annotations != nil && instancetype.IsMIGResourceName(gpuResName) {
			if *annotations == nil {
				*annotations = map[string]string{}
			}
			(*annotations)[naming.AnnotationMIGGranted] = valueTrue
		}
	}

	if enableRDMA && it.Spec.RDMA != nil {
		applyRDMAToPodSpec(spec, annotations, it.Spec.RDMA, stampTrustGrants)
	}
}

func applyRDMAToPodSpec(
	spec *corev1.PodSpec,
	annotations *map[string]string,
	rdma *v1.InstanceTypeRDMASpec,
	stampCNIGranted bool,
) bool {
	changed := false
	if len(spec.Containers) > 0 && len(rdma.Resources) > 0 {
		res := &spec.Containers[0].Resources
		for name, qty := range rdma.Resources {
			if cur, ok := res.Requests[name]; !ok || cur.Cmp(qty) != 0 {
				changed = true
			}
			if cur, ok := res.Limits[name]; !ok || cur.Cmp(qty) != 0 {
				changed = true
			}
		}
		overwriteResources(res, rdma.Resources)
	}
	if spec.NodeSelector == nil {
		spec.NodeSelector = map[string]string{}
	}
	if spec.NodeSelector[naming.LabelNetworkRDMA] != valueTrue {
		spec.NodeSelector[naming.LabelNetworkRDMA] = valueTrue
		changed = true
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
			if *annotations == nil {
				*annotations = map[string]string{}
			}
			maps.Copy(*annotations, rdma.Annotations)
			(*annotations)[naming.AnnotationCNIGranted] = valueTrue
			changed = true
		}
	case v1.RDMAModeIB:
		if stampCNIGranted && annotations != nil {
			if *annotations == nil {
				*annotations = map[string]string{}
			}
			(*annotations)[naming.AnnotationCNIGranted] = valueTrue
			changed = true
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
	clearGPUResources(res.Requests, extraGPUs)
	clearGPUResources(res.Limits, extraGPUs)
	res.Requests = corev1.ResourceList{}
	res.Limits = corev1.ResourceList{}
	overwriteResources(res, flavor)
	if !hasGPU {
		clearGPUResources(res.Requests, extraGPUs)
		clearGPUResources(res.Limits, extraGPUs)
	}
}

// secondaryAndSidecarRequests returns the sum of CPU (milliCPU) and Memory (bytes)
// requested/limited across containers[1..N] and native sidecar initContainers.
func secondaryAndSidecarRequests(ps *corev1.PodSpec) (milliCPU, memBytes int64) {
	accum := func(c *corev1.Container) {
		cpu := c.Resources.Requests.Cpu().MilliValue()
		if lim := c.Resources.Limits.Cpu().MilliValue(); lim > cpu {
			cpu = lim
		}
		mem := c.Resources.Requests.Memory().Value()
		if lim := c.Resources.Limits.Memory().Value(); lim > mem {
			mem = lim
		}
		milliCPU += cpu
		memBytes += mem
	}
	for i := 1; i < len(ps.Containers); i++ {
		accum(&ps.Containers[i])
	}
	for i := range ps.InitContainers {
		if isSidecar(&ps.InitContainers[i]) {
			accum(&ps.InitContainers[i])
		}
	}
	return milliCPU, memBytes
}

// validateStrictSecondaryContainers blocks secondary app containers (containers[1..N]),
// initContainers (including native sidecars), and Pod-level spec.resources from
// requesting extended device resources (e.g. nvidia.com/*, rdma/*) or exceeding the
// InstanceType's CPU/memory slice.
func validateStrictSecondaryContainers(ps *corev1.PodSpec, itSpec *v1.InstanceTypeSpec) error {
	if ps.Resources != nil {
		if err := checkNoExtendedResourceList("pod spec.resources", ps.Resources.Requests); err != nil {
			return err
		}
		if err := checkNoExtendedResourceList("pod spec.resources", ps.Resources.Limits); err != nil {
			return err
		}
	}
	for i := 1; i < len(ps.Containers); i++ {
		if err := checkNoExtendedResources(&ps.Containers[i]); err != nil {
			return err
		}
	}
	var runningSidecarCPU, runningSidecarMem int64
	for i := range ps.InitContainers {
		ic := &ps.InitContainers[i]
		if err := checkNoExtendedResources(ic); err != nil {
			return err
		}
		icCPU := max(ic.Resources.Requests.Cpu().MilliValue(), ic.Resources.Limits.Cpu().MilliValue())
		icMem := max(ic.Resources.Requests.Memory().Value(), ic.Resources.Limits.Memory().Value())
		if isSidecar(ic) {
			runningSidecarCPU += icCPU
			runningSidecarMem += icMem
			continue
		}
		if itSpec != nil {
			if runningSidecarCPU+icCPU > itSpec.CPU.MilliValue() {
				return fmt.Errorf("initContainer %q + preceding sidecars CPU (%dm) exceeds InstanceType slice (%s)",
					ic.Name, runningSidecarCPU+icCPU, itSpec.CPU.String())
			}
			if runningSidecarMem+icMem > itSpec.Memory.Value() {
				return fmt.Errorf("initContainer %q + preceding sidecars memory (%d) exceeds InstanceType slice (%s)",
					ic.Name, runningSidecarMem+icMem, itSpec.Memory.String())
			}
		}
	}
	if itSpec != nil {
		secCPU, secMem := secondaryAndSidecarRequests(ps)
		// Reserve the primary container's 100m CPU / 64Mi memory floor applied by
		// applyInstanceTypeToPodSpec so secondary/sidecar totals cannot push the Pod above InstanceType.
		const primaryMinCPU = int64(100)
		const primaryMinMem = int64(64 << 20)
		maxSecCPU := itSpec.CPU.MilliValue() - primaryMinCPU
		if maxSecCPU <= 0 {
			maxSecCPU = max(itSpec.CPU.MilliValue()-1, 0)
		}
		if secCPU > 0 && secCPU > maxSecCPU {
			return fmt.Errorf("secondary/sidecar containers CPU (%dm) exceeds maximum headroom (%dm) of InstanceType CPU (%s)",
				secCPU, maxSecCPU, itSpec.CPU.String())
		}
		maxSecMem := itSpec.Memory.Value() - primaryMinMem
		if maxSecMem <= 0 {
			maxSecMem = max(itSpec.Memory.Value()-1, 0)
		}
		if secMem > 0 && secMem > maxSecMem {
			return fmt.Errorf("secondary/sidecar containers memory (%d) exceeds maximum headroom (%d) of InstanceType memory (%s)",
				secMem, maxSecMem, itSpec.Memory.String())
		}
	}
	return nil
}

func checkNoExtendedResources(c *corev1.Container) error {
	scope := fmt.Sprintf("container %q", c.Name)
	if err := checkNoExtendedResourceList(scope, c.Resources.Requests); err != nil {
		return err
	}
	return checkNoExtendedResourceList(scope, c.Resources.Limits)
}

func checkNoExtendedResourceList(scope string, list corev1.ResourceList) error {
	for name, qty := range list {
		if qty.Sign() > 0 && (strings.Contains(string(name), "/") || strings.HasPrefix(string(name), corev1.ResourceHugePagesPrefix)) {
			return fmt.Errorf("%s: extended resource %q is only managed on the primary container via InstanceType", scope, name)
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
		res.Requests = corev1.ResourceList{}
	}
	if res.Limits == nil {
		res.Limits = corev1.ResourceList{}
	}
	for name, qty := range src {
		res.Requests[name] = qty.DeepCopy()
		res.Limits[name] = qty.DeepCopy()
	}
}

// fillResources sets every flavor resource missing from the container's
// requests and limits.
func fillResources(res *corev1.ResourceRequirements, flavor corev1.ResourceList) {
	if len(flavor) == 0 {
		return
	}
	if res.Requests == nil {
		res.Requests = corev1.ResourceList{}
	}
	if res.Limits == nil {
		res.Limits = corev1.ResourceList{}
	}
	for name, qty := range flavor {
		setResourceIfMissing(res.Requests, name, qty)
		setResourceIfMissing(res.Limits, name, qty)
	}
}

func setResourceIfMissing(dst corev1.ResourceList, name corev1.ResourceName, qty resource.Quantity) {
	if _, ok := dst[name]; !ok {
		dst[name] = qty.DeepCopy()
	}
}

func hasToleration(tols []corev1.Toleration, key string) bool {
	for _, t := range tols {
		if t.Key == key {
			return true
		}
	}
	return false
}

type admissionNamespaceInfo struct {
	ns                  *corev1.Namespace
	defaultQueue        string
	defaultInstanceType string
	maxExecTimeOnDemand string
	maxExecTimeSpot     string
}

// lookupNamespaceAdmission resolves admission defaults purely from the target
// Namespace labels (projected by Workspace and NamespaceQueue controllers and
// protected by namespace-label-guard) plus platform defaults, without querying
// Workspace or NamespaceQueue CRDs.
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
	if strings.HasSuffix(nsName, naming.BuildNamespaceSuffix) && ns.Labels[naming.LabelInstanceTypePolicy] == "" {
		return nil, true, nil
	}
	defQueue := strings.TrimSpace(ns.Labels[naming.LabelDefaultQueue])
	if defQueue == "" {
		if cfg != nil {
			defQueue = cfg.Compute.EffectiveDefaultQueue()
		} else {
			defQueue = naming.OndemandQueueName
		}
	}
	var maxExecOnDemand, maxExecSpot string
	if secs, ok := parsePositiveSeconds(strings.TrimSpace(ns.Labels[naming.LabelDefaultMaxExecTimeOnDemand])); ok {
		maxExecOnDemand = strconv.FormatInt(secs, 10)
	}
	if secs, ok := parsePositiveSeconds(strings.TrimSpace(ns.Labels[naming.LabelDefaultMaxExecTimeSpot])); ok {
		maxExecSpot = strconv.FormatInt(secs, 10)
	}
	return &admissionNamespaceInfo{
		ns:                  ns,
		defaultQueue:        defQueue,
		defaultInstanceType: strings.TrimSpace(ns.Labels[naming.LabelDefaultInstanceType]),
		maxExecTimeOnDemand: maxExecOnDemand,
		maxExecTimeSpot:     maxExecSpot,
	}, false, nil
}

// applyPodQueueAlignment defaults the Kueue queue and max execution time on
// standalone/leaf-queued Pods and aligns queue-class and priorityClassName.
func (m *PodMutator) applyPodQueueAlignment(ctx context.Context, mutated *corev1.Pod, nsInfo *admissionNamespaceInfo, trusted bool) (bool, error) {
	if !m.KueueEnabled {
		return false, nil
	}
	changed := false
	hasSuspendedParent := hasKueueSuspendedParent(mutated.OwnerReferences)
	if !hasSuspendedParent && !trusted && mutated.Labels[labelKueueQueueName] == "" {
		if mutated.Labels == nil {
			mutated.Labels = map[string]string{}
		}
		mutated.Labels[labelKueueQueueName] = nsInfo.defaultQueue
		changed = true
	}
	effectiveQueue := mutated.Labels[labelKueueQueueName]
	if effectiveQueue == "" {
		effectiveQueue = mutated.Labels[labelKueueLocalQueueName]
	}
	if effectiveQueue == "" && mutated.Labels[naming.LabelQueueClass] == queueClassSpot {
		effectiveQueue = naming.SpotQueueName
	}
	origPriorityClass := mutated.Spec.PriorityClassName
	qChanged, err := alignQueuePriorityAndLabels(
		effectiveQueue,
		&mutated.Labels,
		&mutated.Spec,
		true,
		trusted,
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
		pc := &schedulingv1.PriorityClass{}
		if m.catalogReader() != nil && m.catalogReader().Get(ctx, types.NamespacedName{Name: mutated.Spec.PriorityClassName}, pc) == nil {
			val := pc.Value
			if mutated.Spec.Priority == nil || *mutated.Spec.Priority != val {
				mutated.Spec.Priority = &val
				changed = true
			}
		} else if mutated.Spec.Priority != nil {
			mutated.Spec.Priority = nil
			changed = true
		}
	}
	if !hasSuspendedParent && effectiveQueue != "" {
		tChanged, tErr := applyPodMaxExecTime(mutated, nsInfo, effectiveQueue, trusted)
		if tErr != nil {
			return false, tErr
		}
		if tChanged {
			changed = true
		}
	}
	return changed, nil
}

func applyPodMaxExecTime(
	mutated *corev1.Pod,
	nsInfo *admissionNamespaceInfo,
	effectiveQueue string,
	trusted bool,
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
	if trusted || ceilingStr == "" {
		return false, nil
	}
	if mutated.Labels == nil {
		mutated.Labels = map[string]string{}
	}
	mutated.Labels[naming.LabelKueueMaxExecTimeSeconds] = ceilingStr
	return true, nil
}

// alignQueuePriorityAndLabels ensures workloads routed to the spot queue carry
// workspace.scclabs.dev/queue-class=Spot and a low-priority PriorityClassName
// (defaulting to kp-spot-opportunistic, rejecting high-priority classes), and
// defaults empty priorityClassName on tenant ondemand workloads to kp-train.
func alignQueuePriorityAndLabels(
	queueName string,
	lbls *map[string]string,
	podSpec *corev1.PodSpec,
	injectDefaults bool,
	trusted bool,
) (bool, error) {
	changed := false
	switch queueName {
	case naming.SpotQueueName:
		if injectDefaults && lbls != nil {
			if (*lbls)[naming.LabelQueueClass] != queueClassSpot {
				if *lbls == nil {
					*lbls = map[string]string{}
				}
				(*lbls)[naming.LabelQueueClass] = queueClassSpot
				changed = true
			}
		}
		if podSpec != nil {
			if podSpec.PriorityClassName == "" {
				if injectDefaults {
					podSpec.PriorityClassName = naming.PrioritySpotOpportunistic
					changed = true
				}
			} else if !trusted &&
				podSpec.PriorityClassName != naming.PrioritySpotOpportunistic &&
				podSpec.PriorityClassName != naming.PriorityTidalBatch {
				return false, denyErr(
					reasonQueuePolicy,
					"workloads in the %s queue must use %s priorityClassName (got %q)",
					naming.SpotQueueName, naming.PrioritySpotOpportunistic, podSpec.PriorityClassName,
				)
			}
		}
	case naming.OndemandQueueName:
		if injectDefaults && !trusted && podSpec != nil && podSpec.PriorityClassName == "" {
			podSpec.PriorityClassName = naming.PriorityTrain
			changed = true
		}
	}
	return changed, nil
}
