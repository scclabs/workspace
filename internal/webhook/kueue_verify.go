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
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	labelKueuePodSet           = "kueue.x-k8s.io/podset"
	labelKueueClusterQueueName = "kueue.x-k8s.io/cluster-queue-name"
	labelKueueJobUID           = "kueue.x-k8s.io/job-uid"
	maxKueueOwnerWalkHops      = 5
)

// podClaimsKueueAdmittedParent reports whether a controller-owned Pod is being
// created under a parent workload managed by Kueue (rather than standalone /
// Pod-integration Pods gated directly by Kueue's pod webhook).
// Recognizing Kueue's uniform post-admission labels/annotations (kueue.x-k8s.io/podset,
// annotation kueue.x-k8s.io/workload) allows any existing or future Kueue framework
// to work without enumerating third-party CRD kinds.
func podClaimsKueueAdmittedParent(
	pod *corev1.Pod,
	username string,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) bool {
	if pod == nil {
		return false
	}
	if pod.Labels[labelKueuePodSet] != "" || pod.Annotations[labelKueueWorkload] != "" {
		return true
	}
	return podHasKueueSuspendedParent(pod, username, cfg, enabledIntegrations)
}

// verifyKueueAdmittedParent verifies that a controller-owned Pod claiming
// parent-level Kueue admission corresponds to a live, Admitted Kueue Workload
// in the same namespace whose owner UID matches the Pod's verified owner chain,
// whose queueName is enabled for the Workspace, and whose assigned ResourceFlavors
// authorize any workspace.scclabs.dev/* pool tolerations on the Pod.
func (m *PodMutator) verifyKueueAdmittedParent(
	ctx context.Context,
	pod *corev1.Pod,
	nsName string,
	nsInfo *admissionNamespaceInfo,
	username string,
	cfg *platform.Config,
) (*kueueAdmittedWorkloadInfo, error) {
	if !m.KueueEnabled || nsInfo == nil || !nsInfo.queueManaged {
		return nil, nil
	}
	firstRef := controllerOwnerRef(pod.OwnerReferences)
	if firstRef == nil {
		return nil, nil
	}
	if !podClaimsKueueAdmittedParent(pod, username, cfg, m.EnabledIntegrations) {
		return nil, nil
	}
	if m.Client == nil {
		return nil, fmt.Errorf("cannot verify admitted Kueue Workload for %s/%s without API client", firstRef.Kind, firstRef.Name)
	}

	wlName := strings.TrimSpace(pod.Annotations[labelKueueWorkload])
	cacheKey := kueueWorkloadCacheKey{
		namespace:    nsName,
		workloadName: wlName,
		ownerUID:     firstRef.UID,
	}
	var info kueueAdmittedWorkloadInfo
	if firstRef.UID != "" {
		if cached, ok := m.kueueCache.get(cacheKey); ok {
			info = cached
		}
	}
	if info.workloadName == "" {
		res, err, _ := m.kueueCache.flight.Do(cacheKey.flightKey(), func() (any, error) {
			if firstRef.UID != "" {
				if cached, ok := m.kueueCache.get(cacheKey); ok {
					return cached, nil
				}
			}
			sfCtx, sfCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer sfCancel()
			resolved, resolveErr := m.resolveAdmittedKueueWorkload(sfCtx, nsName, pod.OwnerReferences, wlName)
			if resolveErr != nil {
				return kueueAdmittedWorkloadInfo{}, resolveErr
			}
			if firstRef.UID != "" {
				m.kueueCache.set(cacheKey, resolved)
			}
			return resolved, nil
		})
		if err != nil {
			return nil, err
		}
		info = res.(kueueAdmittedWorkloadInfo)
	}

	if err := validateEnabledQueueName(info.queueName, nsInfo.enabledQueues); err != nil {
		return nil, fmt.Errorf("parent Kueue Workload %q queue %q is not enabled in Workspace: %w", info.workloadName, info.queueName, err)
	}
	if prio := strings.TrimSpace(pod.Spec.PriorityClassName); prio != "" {
		if err := validateTenantPriorityClassWithAllowed(prio, true, nsInfo.allowedPriorityClasses); err != nil {
			return nil, err
		}
		if _, err := alignQueuePriorityAndLabelsWithAllowed(
			info.queueName,
			&corev1.PodSpec{PriorityClassName: prio},
			false,
			false,
			naming.PriorityBatch,
			nsInfo.allowedPriorityClasses,
		); err != nil {
			return nil, err
		}
	}
	return &info, nil
}

func (m *PodMutator) resolveAdmittedKueueWorkload(
	ctx context.Context,
	nsName string,
	podOwnerRefs []metav1.OwnerReference,
	annotatedWLName string,
) (kueueAdmittedWorkloadInfo, error) {
	ancestorUIDs, err := m.collectVerifiedAncestorUIDs(ctx, nsName, podOwnerRefs)
	if err != nil {
		return kueueAdmittedWorkloadInfo{}, err
	}

	wl, err := m.fetchMatchingKueueWorkload(ctx, nsName, annotatedWLName, ancestorUIDs)
	if err != nil {
		return kueueAdmittedWorkloadInfo{}, err
	}
	if !isKueueWorkloadAdmitted(wl) {
		return kueueAdmittedWorkloadInfo{}, fmt.Errorf("parent Kueue Workload %s/%s is not Admitted", nsName, wl.GetName())
	}
	if len(ancestorUIDs) > 0 && !kueueWorkloadMatchesAncestorUIDs(wl, ancestorUIDs) {
		return kueueAdmittedWorkloadInfo{}, fmt.Errorf("kueue Workload %s/%s does not match this Pod's verified controller owner chain", nsName, wl.GetName())
	}
	queueName, _, _ := unstructured.NestedString(wl.Object, "spec", "queueName")
	queueName = strings.TrimSpace(queueName)
	if queueName == "" {
		return kueueAdmittedWorkloadInfo{}, fmt.Errorf("kueue Workload %s/%s has empty spec.queueName", nsName, wl.GetName())
	}

	poolTols, err := m.collectWorkloadFlavorPoolTolerations(ctx, wl)
	if err != nil {
		return kueueAdmittedWorkloadInfo{}, err
	}
	return kueueAdmittedWorkloadInfo{
		workloadName:    wl.GetName(),
		queueName:       queueName,
		poolTolerations: poolTols,
	}, nil
}

// collectVerifiedAncestorUIDs walks up to maxKueueOwnerWalkHops controller
// ownerReferences starting from the Pod, verifying ownerRef.UID == obj.UID on
// every readable hop. If a higher-level third-party CRD is unreadable (403 or
// NoMatch), UIDs already collected from lower trusted controller hops remain valid.
// A UID mismatch on any readable hop always fails closed.
func (m *PodMutator) collectVerifiedAncestorUIDs(
	ctx context.Context,
	nsName string,
	refs []metav1.OwnerReference,
) ([]types.UID, error) {
	var uids []types.UID
	curRefs := refs
	for range maxKueueOwnerWalkHops {
		ref := controllerOwnerRef(curRefs)
		if ref == nil {
			break
		}
		nextRefs, ok, err := m.readOwnerRefsVerified(ctx, nsName, ref)
		if err != nil {
			return nil, err
		}
		if ref.UID != "" && !slices.Contains(uids, ref.UID) {
			uids = append(uids, ref.UID)
		}
		if !ok || len(nextRefs) == 0 {
			break
		}
		curRefs = nextRefs
	}
	return uids, nil
}

func (m *PodMutator) readOwnerRefsVerified(
	ctx context.Context,
	nsName string,
	ref *metav1.OwnerReference,
) ([]metav1.OwnerReference, bool, error) {
	if m.MetadataReader != nil {
		if meta, err := fetchOwnerMetadata(ctx, m.MetadataReader, nsName, ref); err == nil {
			return meta.OwnerReferences, true, nil
		} else if strings.Contains(err.Error(), "UID mismatch") {
			return nil, false, err
		}
	}
	if m.Client == nil {
		return nil, false, nil
	}
	if meta, err := fetchOwnerMetadata(ctx, m.Client, nsName, ref); err == nil {
		return meta.OwnerReferences, true, nil
	} else if strings.Contains(err.Error(), "UID mismatch") {
		return nil, false, err
	} else if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) || apimeta.IsNoMatchError(err) {
		return nil, false, nil
	}
	if obj, err := fetchOwnerObject(ctx, m.Client, nsName, ref); err == nil {
		return obj.GetOwnerReferences(), true, nil
	} else if strings.Contains(err.Error(), "UID mismatch") {
		return nil, false, err
	}
	return nil, false, nil
}

func (m *PodMutator) fetchMatchingKueueWorkload(
	ctx context.Context,
	nsName string,
	annotatedWLName string,
	ancestorUIDs []types.UID,
) (*unstructured.Unstructured, error) {
	if annotatedWLName != "" {
		wl := &unstructured.Unstructured{}
		wl.SetGroupVersionKind(kueue.WorkloadGVK)
		if err := m.Client.Get(ctx, types.NamespacedName{Namespace: nsName, Name: annotatedWLName}, wl); err != nil {
			return nil, fmt.Errorf("verify Kueue Workload %s/%s: %w", nsName, annotatedWLName, err)
		}
		return wl, nil
	}
	for _, uid := range ancestorUIDs {
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(kueue.WorkloadGVK.GroupVersion().WithKind("WorkloadList"))
		if err := m.Client.List(ctx, list,
			client.InNamespace(nsName),
			client.MatchingLabels{labelKueueJobUID: string(uid)},
		); err != nil {
			return nil, fmt.Errorf("list Kueue Workloads for owner UID %s in %s: %w", uid, nsName, err)
		}
		for i := range list.Items {
			if isKueueWorkloadAdmitted(&list.Items[i]) {
				return &list.Items[i], nil
			}
		}
		if len(list.Items) > 0 {
			return &list.Items[0], nil
		}
	}
	return nil, fmt.Errorf("no admitted Kueue Workload found for controller-owned Pod in namespace %s", nsName)
}

func isKueueWorkloadAdmitted(wl *unstructured.Unstructured) bool {
	if wl == nil {
		return false
	}
	conds, found, err := unstructured.NestedSlice(wl.Object, "status", "conditions")
	if err != nil || !found {
		return false
	}
	for _, raw := range conds {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if m["type"] == "Admitted" && m["status"] == "True" {
			return true
		}
	}
	return false
}

func kueueWorkloadMatchesAncestorUIDs(wl *unstructured.Unstructured, ancestorUIDs []types.UID) bool {
	if wl == nil || len(ancestorUIDs) == 0 {
		return false
	}
	if jobUID := types.UID(strings.TrimSpace(wl.GetLabels()[labelKueueJobUID])); jobUID != "" {
		if slices.Contains(ancestorUIDs, jobUID) {
			return true
		}
	}
	for _, ref := range wl.GetOwnerReferences() {
		if ref.UID != "" && slices.Contains(ancestorUIDs, ref.UID) {
			return true
		}
	}
	return false
}

func (m *PodMutator) collectWorkloadFlavorPoolTolerations(
	ctx context.Context,
	wl *unstructured.Unstructured,
) ([]corev1.Toleration, error) {
	flavorNames := extractWorkloadAssignedFlavors(wl)
	if len(flavorNames) == 0 {
		return nil, nil
	}
	var out []corev1.Toleration
	for _, flvName := range flavorNames {
		tols, err := m.getResourceFlavorPoolTolerations(ctx, flvName)
		if err != nil {
			return nil, err
		}
		for i := range tols {
			if !slices.Contains(out, tols[i]) {
				out = append(out, tols[i])
			}
		}
	}
	return out, nil
}

func extractWorkloadAssignedFlavors(wl *unstructured.Unstructured) []string {
	if wl == nil {
		return nil
	}
	assignments, found, err := unstructured.NestedSlice(wl.Object, "status", "admission", "podSetAssignments")
	if err != nil || !found {
		return nil
	}
	var names []string
	for _, raw := range assignments {
		item, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		flavors, ok := item["flavors"].(map[string]any)
		if !ok {
			continue
		}
		for _, flvRaw := range flavors {
			if flv, ok := flvRaw.(string); ok {
				flv = strings.TrimSpace(flv)
				if flv != "" && !slices.Contains(names, flv) {
					names = append(names, flv)
				}
			}
		}
	}
	slices.Sort(names)
	return names
}

func (m *PodMutator) getResourceFlavorPoolTolerations(ctx context.Context, flavorName string) ([]corev1.Toleration, error) {
	if cached, ok := m.flavorCache.get(flavorName); ok {
		return cached, nil
	}
	res, err, _ := m.flavorCache.flight.Do(flavorName, func() (any, error) {
		if cached, ok := m.flavorCache.get(flavorName); ok {
			return cached, nil
		}
		sfCtx, sfCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer sfCancel()
		rf := &unstructured.Unstructured{}
		rf.SetGroupVersionKind(kueue.ResourceFlavorGVK)
		if getErr := m.Client.Get(sfCtx, types.NamespacedName{Name: flavorName}, rf); getErr != nil {
			if apierrors.IsNotFound(getErr) {
				m.flavorCache.set(flavorName, nil)
				return []corev1.Toleration(nil), nil
			}
			return nil, fmt.Errorf("read Kueue ResourceFlavor %q: %w", flavorName, getErr)
		}
		rawTols, found, _ := unstructured.NestedSlice(rf.Object, "spec", "tolerations")
		var poolTols []corev1.Toleration
		if found && len(rawTols) > 0 {
			if rawBytes, mErr := json.Marshal(rawTols); mErr == nil {
				var decoded []corev1.Toleration
				if uErr := json.Unmarshal(rawBytes, &decoded); uErr == nil {
					for i := range decoded {
						if strings.HasPrefix(decoded[i].Key, "workspace.scclabs.dev/") {
							poolTols = append(poolTols, decoded[i])
						}
					}
				}
			}
		}
		m.flavorCache.set(flavorName, poolTols)
		return poolTols, nil
	})
	if err != nil {
		return nil, err
	}
	return res.([]corev1.Toleration), nil
}
