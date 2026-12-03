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

// Package webhook provides the optional Pod admission webhook that applies
// InstanceType defaults. Workspace policy (suspension, pool and StorageClass
// allowlists) is enforced by ResourceQuota and Kueue, not by admission.
package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
)

const (
	labelKueueQueueName = "kueue.x-k8s.io/queue-name"
	// runtimeClassNVIDIA is the RuntimeClass that exposes NVIDIA GPUs to a container.
	runtimeClassNVIDIA = "nvidia"
)

// PodMutator defaults container resources, node selectors, tolerations, the
// GPU RuntimeClass, and Kueue queue labels from an InstanceType on managed
// Workspace Pods. /dev/shm is the workload's own concern: an InstanceType
// describes hardware, not how much of its memory a workload keeps in tmpfs.
type PodMutator struct {
	Client  client.Reader
	Decoder admission.Decoder
}

// Handle processes Pod admission mutation requests.
func (m *PodMutator) Handle(ctx context.Context, req admission.Request) admission.Response {
	pod := &corev1.Pod{}
	if err := m.Decoder.Decode(req, pod); err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	wsName, err := workspaceForNamespace(ctx, m.Client, req.Namespace)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}
	if wsName == "" {
		return admission.Allowed("namespace is not managed by a Workspace")
	}

	itName := pod.Labels[naming.LabelInstanceType]
	if itName == "" {
		itName = pod.Annotations[naming.LabelInstanceType]
	}

	mutated := pod.DeepCopy()
	changed := false

	ws := &v1.Workspace{}
	hasWS := m.Client.Get(ctx, types.NamespacedName{Name: wsName}, ws) == nil
	if hasWS && ((ws.Status.Namespace != "" && req.Namespace != ws.Status.Namespace) ||
		(ws.Status.Namespace == "" && req.Namespace == naming.BuildNamespace(ws.Name))) {
		return admission.Allowed("companion namespace is not the workspace workload namespace")
	}
	defaultQueue := naming.OndemandQueueName
	if hasWS && ws.Status.LocalQueue != "" {
		defaultQueue = ws.Status.LocalQueue
	}
	if hasWS && mutated.Labels[labelKueueQueueName] == "" {
		if mutated.Labels == nil {
			mutated.Labels = map[string]string{}
		}
		mutated.Labels[labelKueueQueueName] = defaultQueue
		changed = true
	}

	if itName != "" {
		it := &v1.InstanceType{}
		if err := m.Client.Get(ctx, types.NamespacedName{Name: itName}, it); err != nil {
			return admission.Denied(fmt.Sprintf("instance type %q not found: %v", itName, err))
		}
		rdmaRequested, err := parsePodRDMARequest(mutated)
		if err != nil {
			return admission.Denied(err.Error())
		}
		if rdmaRequested && it.Spec.RDMA == nil {
			return admission.Denied(fmt.Sprintf(
				"instance type %q does not support RDMA; only full-node RDMA instance types may set %s=true",
				itName, naming.LabelNetworkRDMA,
			))
		}
		applyInstanceTypeToPod(mutated, it, rdmaRequested)
		changed = true
	}

	if !changed {
		return admission.Allowed("no instanceType mutation needed")
	}
	raw, err := json.Marshal(mutated)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}
	return admission.PatchResponseFromRaw(req.Object.Raw, raw)
}

func parsePodRDMARequest(pod *corev1.Pod) (bool, error) {
	raw := pod.Labels[naming.LabelNetworkRDMA]
	if raw == "" {
		raw = pod.Annotations[naming.LabelNetworkRDMA]
	}
	switch raw {
	case "", "false":
		return false, nil
	case "true":
		return true, nil
	default:
		return false, fmt.Errorf("invalid %s value %q: must be \"true\" or \"false\"", naming.LabelNetworkRDMA, raw)
	}
}

func applyInstanceTypeToPod(pod *corev1.Pod, it *v1.InstanceType, enableRDMA bool) {
	flavor := instancetype.ResourceList(&it.Spec)
	if len(pod.Spec.Containers) > 0 {
		fillResources(&pod.Spec.Containers[0].Resources, flavor)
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
	for i := range pod.Spec.InitContainers {
		c := &pod.Spec.InitContainers[i]
		if isSidecar(c) {
			continue
		}
		if len(c.Resources.Requests) == 0 && len(c.Resources.Limits) == 0 {
			fillResources(&c.Resources, initShape)
		}
	}

	if len(it.Spec.NodeSelector) > 0 {
		if pod.Spec.NodeSelector == nil {
			pod.Spec.NodeSelector = map[string]string{}
		}
		for k, v := range it.Spec.NodeSelector {
			if _, exists := pod.Spec.NodeSelector[k]; !exists {
				pod.Spec.NodeSelector[k] = v
			}
		}
	}

	for i := range it.Spec.Tolerations {
		tol := it.Spec.Tolerations[i]
		if !hasToleration(pod.Spec.Tolerations, tol.Key) {
			pod.Spec.Tolerations = append(pod.Spec.Tolerations, tol)
		}
	}

	if it.Spec.GPU > 0 && pod.Spec.RuntimeClassName == nil &&
		instancetype.GPUResourceName(it.Spec.GPUModel) == instancetype.ResourceGPU {
		rc := runtimeClassNVIDIA
		pod.Spec.RuntimeClassName = &rc
	}

	if enableRDMA && it.Spec.RDMA != nil {
		applyRDMAToPod(pod, it.Spec.RDMA)
	}
}

func applyRDMAToPod(pod *corev1.Pod, rdma *v1.InstanceTypeRDMASpec) {
	if len(pod.Spec.Containers) > 0 {
		fillResources(&pod.Spec.Containers[0].Resources, rdma.Resources)
	}
	if pod.Spec.NodeSelector == nil {
		pod.Spec.NodeSelector = map[string]string{}
	}
	if _, exists := pod.Spec.NodeSelector[naming.LabelNetworkRDMA]; !exists {
		pod.Spec.NodeSelector[naming.LabelNetworkRDMA] = "true"
	}

	mode := rdma.Mode
	if mode == "" {
		mode = v1.RDMAModeHostNetwork
	}
	switch mode {
	case v1.RDMAModeHostNetwork:
		pod.Spec.HostNetwork = true
		if pod.Spec.DNSPolicy == "" || pod.Spec.DNSPolicy == corev1.DNSClusterFirst {
			pod.Spec.DNSPolicy = corev1.DNSClusterFirstWithHostNet
		}
	case v1.RDMAModeMultus:
		if len(rdma.Annotations) > 0 {
			if pod.Annotations == nil {
				pod.Annotations = map[string]string{}
			}
			for k, v := range rdma.Annotations {
				if _, exists := pod.Annotations[k]; !exists {
					pod.Annotations[k] = v
				}
			}
		}
	case v1.RDMAModeIB:
		// IB only needs RDMA extended resources and nodeSelector.
	}
}

// isSidecar reports whether an init container is a native sidecar.
func isSidecar(c *corev1.Container) bool {
	return c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways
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
