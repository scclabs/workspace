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

// Package webhook provides optional admission webhooks for InstanceType defaulting
// on Pods and Workspace suspension/pool/storage quota guards.
package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/resourcepool"
)

const (
	labelKueueQueueName = "kueue.x-k8s.io/queue-name"
	dshmVolumeName      = "dshm"
	dshmMountPath       = "/dev/shm"
)

// PodMutator defaults container resources, node selectors, shared-pool slots/tolerations,
// /dev/shm mounts, and Kueue queue labels from an InstanceType on managed Workspace Pods.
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
	if hasWS && ws.Status.LocalQueue != "" && mutated.Labels[labelKueueQueueName] == "" {
		if mutated.Labels == nil {
			mutated.Labels = map[string]string{}
		}
		mutated.Labels[labelKueueQueueName] = ws.Status.LocalQueue
		changed = true
	}

	if itName != "" {
		it := &v1.InstanceType{}
		if err := m.Client.Get(ctx, types.NamespacedName{Name: itName}, it); err != nil {
			return admission.Denied(fmt.Sprintf("instance type %q not found: %v", itName, err))
		}
		if it.Spec.Visibility == v1.VisibilityRestricted && !slices.Contains(it.Spec.AllowedWorkspaces, wsName) {
			return admission.Denied(fmt.Sprintf("workspace %q is not allowed to use instance type %q", wsName, itName))
		}
		applyInstanceTypeToPod(mutated, it)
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

func applyInstanceTypeToPod(pod *corev1.Pod, it *v1.InstanceType) {
	if len(pod.Spec.Containers) > 0 {
		c := &pod.Spec.Containers[0]
		if c.Resources.Requests == nil {
			c.Resources.Requests = corev1.ResourceList{}
		}
		if c.Resources.Limits == nil {
			c.Resources.Limits = corev1.ResourceList{}
		}
		setResourceIfMissing(c.Resources.Requests, corev1.ResourceCPU, it.Spec.CPU)
		setResourceIfMissing(c.Resources.Limits, corev1.ResourceCPU, it.Spec.CPU)
		setResourceIfMissing(c.Resources.Requests, corev1.ResourceMemory, it.Spec.Memory)
		setResourceIfMissing(c.Resources.Limits, corev1.ResourceMemory, it.Spec.Memory)
		if it.Spec.GPU.Count > 0 {
			gpuQty := *resource.NewQuantity(int64(it.Spec.GPU.Count), resource.DecimalSI)
			setResourceIfMissing(c.Resources.Requests, instancetype.ResourceGPU, gpuQty)
			setResourceIfMissing(c.Resources.Limits, instancetype.ResourceGPU, gpuQty)
		}
		for k, v := range it.Spec.ExtendedResources {
			setResourceIfMissing(c.Resources.Requests, k, v)
			setResourceIfMissing(c.Resources.Limits, k, v)
		}
		if it.Spec.Shared {
			slotQty := *resource.NewQuantity(1, resource.DecimalSI)
			slotRes := corev1.ResourceName(naming.ResourceSharedSlot)
			setResourceIfMissing(c.Resources.Requests, slotRes, slotQty)
			setResourceIfMissing(c.Resources.Limits, slotRes, slotQty)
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

	if it.Spec.Shared && !hasToleration(pod.Spec.Tolerations, naming.TaintSharedPool) {
		pod.Spec.Tolerations = append(pod.Spec.Tolerations, corev1.Toleration{
			Key:      naming.TaintSharedPool,
			Operator: corev1.TolerationOpEqual,
			Value:    "true",
			Effect:   corev1.TaintEffectNoSchedule,
		})
	}

	if it.Spec.SharedMemory != nil && !it.Spec.SharedMemory.IsZero() && len(pod.Spec.Containers) > 0 {
		ensureShmMount(pod, it.Spec.SharedMemory.DeepCopy())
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

func ensureShmMount(pod *corev1.Pod, size resource.Quantity) {
	for _, vm := range pod.Spec.Containers[0].VolumeMounts {
		if vm.MountPath == dshmMountPath {
			return
		}
	}
	hasVol := false
	for _, v := range pod.Spec.Volumes {
		if v.Name == dshmVolumeName {
			hasVol = true
			break
		}
	}
	if !hasVol {
		sz := size
		pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
			Name: dshmVolumeName,
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{
					Medium:    corev1.StorageMediumMemory,
					SizeLimit: &sz,
				},
			},
		})
	}
	pod.Spec.Containers[0].VolumeMounts = append(pod.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{
		Name:      dshmVolumeName,
		MountPath: dshmMountPath,
	})
}

// QuotaGuardValidator enforces Workspace suspension, ResourcePool access, and StorageClass allowlists.
type QuotaGuardValidator struct {
	Client  client.Reader
	Decoder admission.Decoder
}

// Handle validates Pod and PersistentVolumeClaim creation against Workspace constraints.
func (v *QuotaGuardValidator) Handle(ctx context.Context, req admission.Request) admission.Response {
	wsName, err := workspaceForNamespace(ctx, v.Client, req.Namespace)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}
	if wsName == "" {
		return admission.Allowed("namespace is not managed by a Workspace")
	}

	ws := &v1.Workspace{}
	if err := v.Client.Get(ctx, types.NamespacedName{Name: wsName}, ws); err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}

	switch req.Kind.Kind {
	case "Pod":
		pod := &corev1.Pod{}
		if err := v.Decoder.Decode(req, pod); err != nil {
			return admission.Errored(http.StatusBadRequest, err)
		}
		if ws.Spec.Suspend {
			return admission.Denied(fmt.Sprintf("workspace %q is suspended", ws.Name))
		}
		if pool := pod.Labels[naming.LabelPool]; pool != "" {
			if len(ws.Spec.ResourcePools) > 0 && !slices.Contains(ws.Spec.ResourcePools, pool) {
				return admission.Denied(fmt.Sprintf("workspace %q is not allowed to schedule on pool %q", ws.Name, pool))
			}
			rp := &v1.ResourcePool{}
			if err := v.Client.Get(ctx, types.NamespacedName{Name: pool}, rp); err != nil {
				return admission.Denied(fmt.Sprintf("resource pool %q not found: %v", pool, err))
			}
			if !resourcepool.WorkspaceAllowed(rp, ws.Name) {
				return admission.Denied(fmt.Sprintf("workspace %q is denied by restricted pool %q", ws.Name, pool))
			}
		}
	case "PersistentVolumeClaim":
		pvc := &corev1.PersistentVolumeClaim{}
		if err := v.Decoder.Decode(req, pvc); err != nil {
			return admission.Errored(http.StatusBadRequest, err)
		}
		if len(ws.Spec.StoragePools) > 0 {
			sc := ""
			if pvc.Spec.StorageClassName != nil {
				sc = *pvc.Spec.StorageClassName
			}
			if sc == "" || !slices.Contains(ws.Spec.StoragePools, sc) {
				return admission.Denied(fmt.Sprintf("storageClass %q is not allowed in workspace %q", sc, ws.Name))
			}
		}
	}
	return admission.Allowed("ok")
}

func workspaceForNamespace(ctx context.Context, c client.Reader, nsName string) (string, error) {
	if nsName == "" {
		return "", nil
	}
	ns := &corev1.Namespace{}
	if err := c.Get(ctx, types.NamespacedName{Name: nsName}, ns); err != nil {
		return "", client.IgnoreNotFound(err)
	}
	if len(ns.Labels) == 0 {
		return "", nil
	}
	return maps.Clone(ns.Labels)[naming.LabelWorkspace], nil
}
