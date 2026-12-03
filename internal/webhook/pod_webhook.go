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
// Kueue queues, enforce authoritative InstanceType resource alignment, and
// configure RDMA networking on managed Workspace workloads and Pods.
package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	labelKueueQueueName = "kueue.x-k8s.io/queue-name"
	labelWorkloadRole   = "devbox.scclabs.dev/workload-role"
	workloadRoleHelper  = "helper"
	kindJob             = "Job"
	kindJobSet          = "JobSet"
	kindTrainJob        = "TrainJob"
	kindLeaderWorkerSet = "LeaderWorkerSet"
	saJobController     = "system:serviceaccount:kube-system:job-controller"
	valueTrue           = "true"
	// runtimeClassNVIDIA is the RuntimeClass that exposes NVIDIA GPUs to a container.
	runtimeClassNVIDIA = "nvidia"
)

// PodMutator enforces InstanceType resource alignment, defaults the Kueue queue
// label on standalone/leaf-queued Pods, sets the GPU RuntimeClass, and injects
// RDMA networking on managed Workspace Pods. /dev/shm is the workload's own
// concern: an InstanceType describes hardware, not how much of its memory a
// workload keeps in tmpfs.
type PodMutator struct {
	Client  client.Reader
	Decoder admission.Decoder
	// Config optionally provides platform-wide Optional-mode resource guardrails.
	Config *platform.Loader
	// TrustedSAPrefixes optionally overrides controller ServiceAccount prefixes
	// permitted to submit standalone helper pods directly.
	TrustedSAPrefixes []string
}

// Handle processes Pod admission mutation requests.
func (m *PodMutator) Handle(ctx context.Context, req admission.Request) admission.Response {
	pod := &corev1.Pod{}
	if err := m.Decoder.Decode(req, pod); err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	hasParent := hasParentWorkloadOwner(pod.OwnerReferences)
	if pod.Labels[labelWorkloadRole] == workloadRoleHelper {
		if !isJobOwnedHelperPod(pod.OwnerReferences, req.UserInfo.Username) &&
			!isTrustedCallerWithPrefixes(req.UserInfo.Username, m.TrustedSAPrefixes) {
			return admission.Denied(fmt.Sprintf(
				"label %s=%s is reserved for platform controllers",
				labelWorkloadRole, workloadRoleHelper,
			))
		}
		return admission.Allowed("helper pod is exempt from workspace mutation")
	}

	ws, skip, err := lookupWorkspaceForAdmission(ctx, m.Client, req.Namespace)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}
	if skip {
		return admission.Allowed("namespace is not a managed workspace workload namespace")
	}

	mutated := pod.DeepCopy()
	changed := false

	// Only inject a Pod-level queue-name when the Pod is not owned by a parent
	// workload controller (Job, MPIJob, ReplicaSet, etc.). Parent workloads are
	// queued at the root workload object so non-default queues (e.g. spot) are
	// preserved and platform Deployments are not forced into Kueue pod-integration.
	if !hasParent && mutated.Labels[labelKueueQueueName] == "" {
		if mutated.Labels == nil {
			mutated.Labels = map[string]string{}
		}
		mutated.Labels[labelKueueQueueName] = workspaceDefaultQueue(ws)
		changed = true
	}

	rdmaRequested, err := parseRDMARequest(mutated.Labels, mutated.Annotations)
	if err != nil {
		return admission.Denied(err.Error())
	}
	if rdmaRequested && !hasParent {
		return admission.Denied(fmt.Sprintf(
			"%s=true is only permitted on multi-node distributed workloads, not standalone Pods",
			naming.LabelNetworkRDMA,
		))
	}

	itName := instanceTypeFromMeta(mutated.Labels, mutated.Annotations)
	if itName == "" && ws != nil && ws.Spec.Compute != nil && ws.Spec.Compute.DefaultInstanceType != "" &&
		!isPlatformServingControllerPod(mutated.OwnerReferences) {
		itName = ws.Spec.Compute.DefaultInstanceType
		if mutated.Labels == nil {
			mutated.Labels = map[string]string{}
		}
		mutated.Labels[naming.LabelInstanceType] = itName
		changed = true
	}
	if itName == "" {
		return m.handlePodWithoutInstanceType(ctx, req, ws, mutated, rdmaRequested, changed)
	}

	it := &v1.InstanceType{}
	if err := m.Client.Get(ctx, types.NamespacedName{Name: itName}, it); err != nil {
		return admission.Denied(fmt.Sprintf("instance type %q not found: %v", itName, err))
	}
	if rdmaRequested && it.Spec.RDMA == nil {
		return admission.Denied(fmt.Sprintf(
			"instance type %q does not support RDMA; only full-node RDMA instance types may set %s=true",
			itName, naming.LabelNetworkRDMA,
		))
	}

	applyInstanceTypeToPod(mutated, it, rdmaRequested)
	return marshalPatch(req, mutated)
}

func (m *PodMutator) handlePodWithoutInstanceType(
	ctx context.Context,
	req admission.Request,
	ws *v1.Workspace,
	mutated *corev1.Pod,
	rdmaRequested bool,
	changed bool,
) admission.Response {
	if isPlatformServingControllerPod(mutated.OwnerReferences) && !rdmaRequested {
		if ws != nil && (ws.Spec.Quota.MaxCPU != nil || ws.Spec.Quota.MaxMemory != nil) {
			cfg, cfgErr := loadPlatformConfig(ctx, m.Config)
			if cfgErr != nil {
				return admission.Errored(http.StatusInternalServerError, cfgErr)
			}
			if defaultOptionalContainerResources(&mutated.Spec, cfg.InstanceTypes.OptionalGuardrails) {
				changed = true
			}
		}
		if !changed {
			return admission.Allowed("platform controller pod requires no instanceType mutation")
		}
		return marshalPatch(req, mutated)
	}
	if !isOptionalInstanceType(ws) {
		return admission.Denied(fmt.Sprintf(
			"pod must specify %s in labels or annotations",
			naming.LabelInstanceType,
		))
	}
	cfg, cfgErr := loadPlatformConfig(ctx, m.Config)
	if cfgErr != nil {
		return admission.Errored(http.StatusInternalServerError, cfgErr)
	}
	optChanged, optErr := applyOptionalNativePodSpec(ctx, m.Client, &mutated.Spec, &mutated.Annotations, rdmaRequested, true, cfg)
	if optErr != nil {
		return admission.Denied(optErr.Error())
	}
	if !changed && !optChanged {
		return admission.Allowed("optional instanceType pod requires no mutation")
	}
	return marshalPatch(req, mutated)
}

func marshalPatch(req admission.Request, obj any) admission.Response {
	raw, err := json.Marshal(obj)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}
	return admission.PatchResponseFromRaw(req.Object.Raw, raw)
}

func isJobOwnedHelperPod(refs []metav1.OwnerReference, username string) bool {
	if username != saJobController {
		return false
	}
	for i := range refs {
		ref := &refs[i]
		if ref.Controller != nil && *ref.Controller && ref.Kind == kindJob {
			return true
		}
	}
	return false
}

// hasParentWorkloadOwner reports whether ownerRefs includes a controller that
// manages queueing at the parent object level (or is a platform serving controller).
func hasParentWorkloadOwner(refs []metav1.OwnerReference) bool {
	for i := range refs {
		ref := &refs[i]
		if ref.Controller == nil || !*ref.Controller {
			continue
		}
		switch ref.Kind {
		case kindJob, kindJobSet, kindTrainJob, "MPIJob", "PyTorchJob", "TFJob",
			"PaddleJob", "XGBoostJob", "JAXJob", "RayJob", "RayCluster",
			"ReplicaSet", "StatefulSet", "DaemonSet", kindLeaderWorkerSet:
			return true
		}
	}
	return false
}

// isPlatformServingControllerPod reports whether the Pod is owned by a serving
// controller (ReplicaSet, StatefulSet, DaemonSet, LeaderWorkerSet) that tenants
// cannot create directly and platform operators (e.g. fileserver, infersvc) manage.
func isPlatformServingControllerPod(refs []metav1.OwnerReference) bool {
	for i := range refs {
		ref := &refs[i]
		if ref.Controller == nil || !*ref.Controller {
			continue
		}
		switch ref.Kind {
		case "ReplicaSet", "StatefulSet", "DaemonSet", kindLeaderWorkerSet:
			return true
		}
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
	raw := labels[naming.LabelNetworkRDMA]
	if raw == "" {
		raw = annotations[naming.LabelNetworkRDMA]
	}
	switch raw {
	case "", "false":
		return false, nil
	case valueTrue:
		return true, nil
	default:
		return false, fmt.Errorf("invalid %s value %q: must be \"true\" or \"false\"", naming.LabelNetworkRDMA, raw)
	}
}

func applyInstanceTypeToPod(pod *corev1.Pod, it *v1.InstanceType, enableRDMA bool) {
	applyInstanceTypeToPodSpec(&pod.Spec, &pod.Annotations, it, enableRDMA, true)
}

// applyInstanceTypeToPodSpec authoritatively applies an InstanceType to a PodSpec.
// When applyHostNetwork is false (used at top-level workload admission before
// ValidatingAdmissionPolicy checks user-supplied hostNetwork), hostNetwork and
// dnsPolicy are deferred to PodMutator while resources and selectors are still
// populated so Kueue computes exact quota.
func applyInstanceTypeToPodSpec(
	spec *corev1.PodSpec,
	annotations *map[string]string,
	it *v1.InstanceType,
	enableRDMA bool,
	applyHostNetwork bool,
) {
	flavor := instancetype.ResourceList(&it.Spec)
	if len(spec.Containers) > 0 {
		overwriteFlavorResources(&spec.Containers[0].Resources, flavor, it.Spec.GPU > 0)
	}
	// An init container without CPU/memory leaves the Pod Burstable, so kubelet
	// no longer knows a Pod memory limit and sizes memory-backed emptyDirs to
	// the node's allocatable memory. Init containers only count towards the
	// Pod's effective request as max(init, sum(app)), so mirroring the flavor's
	// CPU and memory reserves nothing extra. Extended resources (GPU, RDMA) are
	// left to the main container. Native sidecars (restartPolicy: Always) are
	// skipped: they run alongside the app containers and add to their sum.
	initShape := corev1.ResourceList{}
	for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		if q, ok := flavor[name]; ok {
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

	if it.Spec.GPU > 0 && spec.RuntimeClassName == nil &&
		instancetype.GPUResourceName(it.Spec.GPUModel) == instancetype.ResourceGPU {
		rc := runtimeClassNVIDIA
		spec.RuntimeClassName = &rc
	}

	if enableRDMA && it.Spec.RDMA != nil {
		applyRDMAToPodSpec(spec, annotations, it.Spec.RDMA, applyHostNetwork)
	}
}

func applyRDMAToPodSpec(
	spec *corev1.PodSpec,
	annotations *map[string]string,
	rdma *v1.InstanceTypeRDMASpec,
	applyHostNetwork bool,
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
		mode = v1.RDMAModeHostNetwork
	}
	switch mode {
	case v1.RDMAModeHostNetwork:
		if applyHostNetwork {
			if !spec.HostNetwork {
				spec.HostNetwork = true
				changed = true
			}
			if spec.DNSPolicy == "" || spec.DNSPolicy == corev1.DNSClusterFirst {
				spec.DNSPolicy = corev1.DNSClusterFirstWithHostNet
				changed = true
			}
		}
	case v1.RDMAModeMultus:
		if len(rdma.Annotations) > 0 && annotations != nil {
			if *annotations == nil {
				*annotations = map[string]string{}
			}
			for k, v := range rdma.Annotations {
				if _, exists := (*annotations)[k]; !exists {
					(*annotations)[k] = v
					changed = true
				}
			}
		}
	case v1.RDMAModeIB:
		// IB only needs RDMA extended resources and nodeSelector.
	}
	return changed
}

// isSidecar reports whether an init container is a native sidecar.
func isSidecar(c *corev1.Container) bool {
	return c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways
}

// overwriteFlavorResources authoritatively sets every flavor resource on both
// requests and limits, replacing any user-supplied or third-party-defaulted
// compute values so slice alignment cannot be bypassed.
func overwriteFlavorResources(res *corev1.ResourceRequirements, flavor corev1.ResourceList, hasGPU bool) {
	overwriteResources(res, flavor)
	if !hasGPU {
		delete(res.Requests, instancetype.ResourceGPU)
		delete(res.Limits, instancetype.ResourceGPU)
	}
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

// lookupWorkspaceForAdmission returns the Workspace owning nsName, or skip=true
// when the namespace is unmanaged or is a companion build namespace (<ns>-build).
func lookupWorkspaceForAdmission(ctx context.Context, c client.Reader, nsName string) (*v1.Workspace, bool, error) {
	wsName, err := workspaceForNamespace(ctx, c, nsName)
	if err != nil {
		return nil, false, err
	}
	if wsName == "" {
		return nil, true, nil
	}
	ws := &v1.Workspace{}
	if err := c.Get(ctx, types.NamespacedName{Name: wsName}, ws); err != nil {
		return nil, false, client.IgnoreNotFound(err)
	}
	if (ws.Status.Namespace != "" && nsName != ws.Status.Namespace) ||
		(ws.Status.Namespace == "" && nsName == naming.BuildNamespace(ws.Name)) {
		return nil, true, nil
	}
	return ws, false, nil
}

func workspaceDefaultQueue(ws *v1.Workspace) string {
	if ws != nil {
		if ws.Status.LocalQueue != "" {
			return ws.Status.LocalQueue
		}
		if ws.Spec.Compute != nil && ws.Spec.Compute.DefaultQueue != "" {
			return ws.Spec.Compute.DefaultQueue
		}
	}
	return naming.OndemandQueueName
}

func workspaceForNamespace(ctx context.Context, c client.Reader, nsName string) (string, error) {
	if nsName == "" {
		return "", nil
	}
	ns := &corev1.Namespace{}
	if err := c.Get(ctx, types.NamespacedName{Name: nsName}, ns); err != nil {
		return "", client.IgnoreNotFound(err)
	}
	return ns.Labels[naming.LabelWorkspace], nil
}
