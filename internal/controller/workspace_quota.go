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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const reasonQuotaControllerDisabled = "QuotaControllerDisabled"

// reconcileQuotaStage projects (or cleans up when empty) ResourceQuota and LimitRange for a Workspace.
func (r *WorkspaceReconciler) reconcileQuotaStage(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string, effectiveSuspend bool,
) (bool, error) {
	hasDefaultQuota := !ws.Spec.AdoptExistingNamespace && cfg != nil && defaultQuotaConfigured(cfg.DefaultQuota)
	wantsQuota := ws.Spec.Quota != nil || effectiveSuspend || len(ws.Spec.StoragePools) > 0 || hasDefaultQuota

	if !wantsQuota {
		if !r.QuotaDisabled {
			if err := r.cleanupQuotaStage(ctx, ns); err != nil {
				return false, err
			}
		}
		meta.RemoveStatusCondition(&ws.Status.Conditions, v1.ConditionQuota)
		return true, nil
	}
	if r.QuotaDisabled {
		setCondition(ws, v1.ConditionQuota, metav1.ConditionFalse, reasonQuotaControllerDisabled,
			"quota module is disabled on this operator")
		return false, nil
	}

	var scNames []string
	if len(ws.Spec.StoragePools) > 0 {
		var err error
		scNames, err = listStorageClassNames(ctx, r.apiReader())
		if err != nil {
			return false, err
		}
	}

	var qSpec v1.WorkspaceQuota
	if ws.Spec.Quota != nil {
		qSpec = *ws.Spec.Quota
	}
	var defaults *platform.DefaultQuota
	if hasDefaultQuota {
		defaults = &cfg.DefaultQuota
	}
	var gpuRes []string
	if cfg != nil {
		gpuRes = cfg.GPU.ResourceNames
	}

	labels := workspaceLabels(ws)
	rq := buildResourceQuota(
		qSpec, effectiveSuspend, ws.Spec.StoragePools,
		ns, naming.NamespaceResourceQuotaName, labels, scNames, defaults, gpuRes...,
	)
	if rq == nil {
		if _, err := deleteIfPresentInCache(ctx, r.Client, &corev1.ResourceQuota{
			ObjectMeta: metav1.ObjectMeta{Name: naming.NamespaceResourceQuotaName, Namespace: ns},
		}); err != nil {
			return false, fmt.Errorf("delete empty ResourceQuota %s: %w", ns, err)
		}
	} else {
		if _, err := applyIfChanged(ctx, r.Client, rq); err != nil {
			return false, fmt.Errorf("apply ResourceQuota %s: %w", ns, err)
		}
	}

	lr := buildLimitRange(qSpec.LimitRange, ns, naming.LimitRangeName, labels)
	if lr == nil {
		if _, err := deleteIfPresentInCache(ctx, r.Client, &corev1.LimitRange{
			ObjectMeta: metav1.ObjectMeta{Name: naming.LimitRangeName, Namespace: ns},
		}); err != nil {
			return false, fmt.Errorf("delete LimitRange %s: %w", ns, err)
		}
	} else {
		if _, err := applyIfChanged(ctx, r.Client, lr); err != nil {
			return false, fmt.Errorf("apply LimitRange %s: %w", ns, err)
		}
	}

	if rq == nil && lr == nil {
		setCondition(ws, v1.ConditionQuota, metav1.ConditionTrue, reasonDisabled, "no quota or limitRange caps configured")
		return true, nil
	}
	setCondition(ws, v1.ConditionQuota, metav1.ConditionTrue, reasonApplied, "quota applied")
	return true, nil
}

func defaultQuotaConfigured(dq platform.DefaultQuota) bool {
	return dq.PersistentVolumeClaims != nil ||
		dq.Services != nil ||
		dq.Secrets != nil ||
		dq.ConfigMaps != nil ||
		dq.NodePorts != nil ||
		dq.LoadBalancers != nil
}

func (r *WorkspaceReconciler) cleanupQuotaStage(ctx context.Context, ns string) error {
	if _, err := deleteIfPresentInCache(ctx, r.Client, &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: naming.NamespaceResourceQuotaName, Namespace: ns},
	}); err != nil {
		return err
	}
	if _, err := deleteIfPresentInCache(ctx, r.Client, &corev1.LimitRange{
		ObjectMeta: metav1.ObjectMeta{Name: naming.LimitRangeName, Namespace: ns},
	}); err != nil {
		return err
	}
	return nil
}
