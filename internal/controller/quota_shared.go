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

package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/platform"
)

// buildResourceQuota constructs a namespace ResourceQuota covering platform
// default object counts (defaults, nil for standalone NamespaceQuota), pods/freeze,
// optional CPU/memory/GPU caps, storage limits, and the storagePools allowlist
// (which zeroes PVC count on every StorageClass outside storagePools).
// Returns nil when no caps are configured.
func buildResourceQuota(
	q v1.WorkspaceQuota,
	suspend bool,
	storagePools []string,
	ns, name string,
	labels map[string]string,
	storageClasses []string,
	defaults *platform.DefaultQuota,
	gpuResources ...string,
) *corev1.ResourceQuota {
	hard := corev1.ResourceList{}
	if defaults != nil {
		setInt := func(name corev1.ResourceName, v *int32) {
			if v != nil && *v >= 0 {
				hard[name] = *resource.NewQuantity(int64(*v), resource.DecimalSI)
			}
		}
		setInt(corev1.ResourceName("count/persistentvolumeclaims"), defaults.PersistentVolumeClaims)
		setInt(corev1.ResourceName("count/services"), defaults.Services)
		setInt(corev1.ResourceName("count/secrets"), defaults.Secrets)
		setInt(corev1.ResourceName("count/configmaps"), defaults.ConfigMaps)
		setInt(corev1.ResourceServicesNodePorts, defaults.NodePorts)
		setInt(corev1.ResourceServicesLoadBalancers, defaults.LoadBalancers)
	}
	if suspend {
		hard[corev1.ResourcePods] = *resource.NewQuantity(0, resource.DecimalSI)
	} else if q.MaxPods > 0 {
		hard[corev1.ResourcePods] = *resource.NewQuantity(int64(q.MaxPods), resource.DecimalSI)
	}
	if q.MaxCPU != nil && q.MaxCPU.Sign() > 0 {
		hard[corev1.ResourceRequestsCPU] = q.MaxCPU.DeepCopy()
		hard[corev1.ResourceLimitsCPU] = q.MaxCPU.DeepCopy()
	}
	if q.MaxMemory != nil && q.MaxMemory.Sign() > 0 {
		hard[corev1.ResourceRequestsMemory] = q.MaxMemory.DeepCopy()
		hard[corev1.ResourceLimitsMemory] = q.MaxMemory.DeepCopy()
	}
	if q.MaxGPUs != nil && *q.MaxGPUs >= 0 {
		gpuQty := *resource.NewQuantity(int64(*q.MaxGPUs), resource.DecimalSI)
		hard[corev1.ResourceName("requests."+string(instancetype.ResourceGPU))] = gpuQty
		for _, raw := range gpuResources {
			res := strings.TrimSpace(raw)
			if res != "" && res != string(instancetype.ResourceGPU) {
				hard[corev1.ResourceName("requests."+res)] = gpuQty.DeepCopy()
			}
		}
	}
	if q.MaxStorage != nil && q.MaxStorage.Sign() > 0 {
		hard[corev1.ResourceRequestsStorage] = q.MaxStorage.DeepCopy()
	}
	for _, scq := range q.StorageClasses {
		prefix := scq.StorageClassName + ".storageclass.storage.k8s.io/"
		if scq.Storage != nil {
			hard[corev1.ResourceName(prefix+"requests.storage")] = scq.Storage.DeepCopy()
		}
		if scq.Volumes != nil {
			hard[corev1.ResourceName(prefix+"persistentvolumeclaims")] = *resource.NewQuantity(int64(*scq.Volumes), resource.DecimalSI)
		}
	}
	if len(storagePools) > 0 {
		for _, sc := range storageClasses {
			if slices.Contains(storagePools, sc) {
				continue
			}
			prefix := sc + ".storageclass.storage.k8s.io/"
			delete(hard, corev1.ResourceName(prefix+"requests.storage"))
			hard[corev1.ResourceName(prefix+"persistentvolumeclaims")] = *resource.NewQuantity(0, resource.DecimalSI)
		}
	}
	if len(hard) == 0 {
		return nil
	}
	return &corev1.ResourceQuota{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ResourceQuota"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: labels},
		Spec:       corev1.ResourceQuotaSpec{Hard: hard},
	}
}

// buildLimitRange constructs a per-container LimitRange from ContainerLimitRange.
// Returns nil when lr is nil or no positive limits/defaults are configured.
func buildLimitRange(
	lr *v1.ContainerLimitRange,
	ns, name string,
	labels map[string]string,
) *corev1.LimitRange {
	if lr == nil {
		return nil
	}
	def := corev1.ResourceList{}
	defReq := corev1.ResourceList{}
	maxLim := corev1.ResourceList{}
	if lr.DefaultCPU != nil && lr.DefaultCPU.Sign() > 0 {
		def[corev1.ResourceCPU] = lr.DefaultCPU.DeepCopy()
	}
	if lr.DefaultMemory != nil && lr.DefaultMemory.Sign() > 0 {
		def[corev1.ResourceMemory] = lr.DefaultMemory.DeepCopy()
	}
	if lr.DefaultRequestCPU != nil && lr.DefaultRequestCPU.Sign() > 0 {
		defReq[corev1.ResourceCPU] = lr.DefaultRequestCPU.DeepCopy()
	}
	if lr.DefaultRequestMemory != nil && lr.DefaultRequestMemory.Sign() > 0 {
		defReq[corev1.ResourceMemory] = lr.DefaultRequestMemory.DeepCopy()
	}
	if lr.MaxCPU != nil && lr.MaxCPU.Sign() > 0 {
		maxLim[corev1.ResourceCPU] = lr.MaxCPU.DeepCopy()
	}
	if lr.MaxMemory != nil && lr.MaxMemory.Sign() > 0 {
		maxLim[corev1.ResourceMemory] = lr.MaxMemory.DeepCopy()
	}
	if len(def) == 0 && len(defReq) == 0 && len(maxLim) == 0 {
		return nil
	}
	item := corev1.LimitRangeItem{Type: corev1.LimitTypeContainer}
	if len(def) > 0 {
		item.Default = def
	}
	if len(defReq) > 0 {
		item.DefaultRequest = defReq
	}
	if len(maxLim) > 0 {
		item.Max = maxLim
	}
	return &corev1.LimitRange{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "LimitRange"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: labels},
		Spec:       corev1.LimitRangeSpec{Limits: []corev1.LimitRangeItem{item}},
	}
}

func storageClassPartialMetadata() *metav1.PartialObjectMetadata {
	meta := &metav1.PartialObjectMetadata{}
	meta.SetGroupVersionKind(storagev1.SchemeGroupVersion.WithKind("StorageClass"))
	return meta
}

func listStorageClassNames(ctx context.Context, r client.Reader) ([]string, error) {
	metaList := &metav1.PartialObjectMetadataList{}
	metaList.SetGroupVersionKind(storagev1.SchemeGroupVersion.WithKind("StorageClassList"))
	if err := r.List(ctx, metaList); err == nil {
		if len(metaList.Items) > 0 {
			names := make([]string, 0, len(metaList.Items))
			for i := range metaList.Items {
				names = append(names, metaList.Items[i].Name)
			}
			return names, nil
		}
		return nil, nil
	}
	var list storagev1.StorageClassList
	if err := r.List(ctx, &list); err != nil {
		return nil, fmt.Errorf("list storageclasses: %w", err)
	}
	names := make([]string, 0, len(list.Items))
	for i := range list.Items {
		names = append(names, list.Items[i].Name)
	}
	return names, nil
}
