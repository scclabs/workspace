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

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func resourceQuota(ws *v1.Workspace, cfg *platform.Config, ns string, storageClasses []string) *corev1.ResourceQuota {
	var defaults *platform.DefaultQuota
	if cfg != nil {
		defaults = &cfg.DefaultQuota
	}
	return buildResourceQuota(
		ws.Spec.Quota, ws.Spec.Suspend, ws.Spec.StoragePools, ns, naming.ResourceQuotaName, workspaceLabels(ws), storageClasses, defaults,
	)
}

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
		hard[corev1.ResourceName("requests."+string(instancetype.ResourceGPU))] = *resource.NewQuantity(int64(*q.MaxGPUs), resource.DecimalSI)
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

func listStorageClassNames(ctx context.Context, r client.Reader) ([]string, error) {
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
