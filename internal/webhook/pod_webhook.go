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
	dshmVolumeName      = "dshm"
	dshmMountPath       = "/dev/shm"
)

// PodMutator defaults container resources, node selectors, tolerations,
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
		for resName, qty := range instancetype.ResourceList(&it.Spec) {
			setResourceIfMissing(c.Resources.Requests, resName, qty)
			setResourceIfMissing(c.Resources.Limits, resName, qty)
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
			continue
		}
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
