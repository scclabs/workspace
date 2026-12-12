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
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
	"github.com/scclabs/workspace/pkg/template"
)

func (r *WorkspaceReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now().UTC()
	}
	return time.Now().UTC()
}

const (
	expiredStageSuspended        = "suspended"
	expiredStageRetentionExpired = "retention_expired"
)

func (r *WorkspaceReconciler) evaluateWorkspaceTTL(ws, orig *v1.Workspace) (bool, time.Duration) {
	if ws.Spec.ExpiresAt == nil {
		meta.RemoveStatusCondition(&ws.Status.Conditions, v1.ConditionExpired)
		meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionRetentionExpired)
		metrics.DeleteExpired(ws.Name)
		return false, 0
	}
	now := r.now()
	expStr := ws.Spec.ExpiresAt.UTC().Format(time.RFC3339)
	if !now.Before(ws.Spec.ExpiresAt.Time) {
		setCondition(ws, v1.ConditionExpired, metav1.ConditionTrue, reasonWorkspaceExpired,
			fmt.Sprintf("workspace expired at %s", expStr))
		if !meta.IsStatusConditionTrue(orig.Status.Conditions, v1.ConditionExpired) {
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonWorkspaceExpired, "Expire",
				"Workspace %s expired at %s and has been suspended", ws.Name, expStr)
		}
		requeue := r.evaluateRetentionGrace(ws, orig, now, expStr)
		metrics.ObserveExpiredState(ws.Name, map[string]bool{
			expiredStageSuspended:        true,
			expiredStageRetentionExpired: meta.IsStatusConditionTrue(ws.Status.Conditions, naming.ConditionRetentionExpired),
		})
		return true, requeue
	}
	setCondition(ws, v1.ConditionExpired, metav1.ConditionFalse, "Active",
		fmt.Sprintf("workspace expires at %s", expStr))
	meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionRetentionExpired)
	metrics.ObserveExpiredState(ws.Name, map[string]bool{
		expiredStageSuspended:        false,
		expiredStageRetentionExpired: false,
	})
	return false, ws.Spec.ExpiresAt.Sub(now)
}

// evaluateRetentionGrace gates post-expiry deletion on lifecycle.gracePeriodAfterExpiry.
// The namespace is never deleted automatically: the RetentionExpired condition marks
// the workspace as eligible for external retention policy or manual cleanup.
func (r *WorkspaceReconciler) evaluateRetentionGrace(
	ws, orig *v1.Workspace, now time.Time, expStr string,
) time.Duration {
	var grace time.Duration
	if ws.Spec.Lifecycle != nil && ws.Spec.Lifecycle.GracePeriodAfterExpiry != nil {
		grace = ws.Spec.Lifecycle.GracePeriodAfterExpiry.Duration
	}
	if grace <= 0 {
		meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionRetentionExpired)
		return 0
	}
	deadline := ws.Spec.ExpiresAt.Add(grace)
	deadlineStr := deadline.UTC().Format(time.RFC3339)
	if now.Before(deadline) {
		setCondition(ws, naming.ConditionRetentionExpired, metav1.ConditionFalse, reasonGracePeriod,
			fmt.Sprintf("workspace expired at %s and is retained until %s", expStr, deadlineStr))
		if conditionReason(orig.Status.Conditions, naming.ConditionRetentionExpired) != reasonGracePeriod {
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonGracePeriod, "Expire",
				"Workspace %s expired at %s and is retained until %s", ws.Name, expStr, deadlineStr)
		}
		return deadline.Sub(now)
	}
	setCondition(ws, naming.ConditionRetentionExpired, metav1.ConditionTrue, reasonRetentionExpired,
		fmt.Sprintf("workspace retention grace period ended at %s", deadlineStr))
	if !meta.IsStatusConditionTrue(orig.Status.Conditions, naming.ConditionRetentionExpired) {
		recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonRetentionExpired, "Expire",
			"Workspace %s retention grace period ended at %s", ws.Name, deadlineStr)
	}
	return 0
}

// accessFreezeActive reports whether expired workspace access must be frozen.
func accessFreezeActive(ws *v1.Workspace, expired bool) bool {
	return expired && ws.Spec.Lifecycle != nil &&
		ws.Spec.Lifecycle.FreezeAccessOnExpiry != nil && *ws.Spec.Lifecycle.FreezeAccessOnExpiry
}

// resolveTemplateDefaults merges WorkspaceTemplate defaults into the in-memory
// spec projection used to build child CRs for this reconcile pass. Workspace.spec
const annotationAppliedTemplateDefaults = "workspace.scclabs.dev/applied-template-defaults"

// resolveTemplateDefaults merges defaults from spec.templateRef into the
// in-memory ws.Spec before stage projections run. For TemplateSyncOnce, the
// first-applied defaults are snapshotted into annotationAppliedTemplateDefaults
// on the Workspace so subsequent reconciles keep projecting the frozen defaults
// without being affected by later edits to the WorkspaceTemplate.
func (r *WorkspaceReconciler) resolveTemplateDefaults(ctx context.Context, ws *v1.Workspace) error {
	ref := ws.Spec.TemplateRef
	if ref == nil {
		ws.Status.AppliedTemplate = nil
		meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionTemplateResolved)
		if ws.Annotations != nil && ws.Annotations[annotationAppliedTemplateDefaults] != "" {
			base := ws.DeepCopy()
			delete(ws.Annotations, annotationAppliedTemplateDefaults)
			if err := r.Patch(ctx, ws, client.MergeFrom(base)); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
		return nil
	}
	policy := ref.SyncPolicy
	if policy == "" {
		policy = v1.TemplateSyncOnce
	}
	applied := ws.Status.AppliedTemplate
	if policy == v1.TemplateSyncOnce && applied != nil && applied.Name == ref.Name {
		if raw := ws.Annotations[annotationAppliedTemplateDefaults]; raw != "" {
			var snap v1.WorkspaceTemplateDefaults
			if err := json.Unmarshal([]byte(raw), &snap); err == nil {
				ws.Spec = template.Merge(ws.Spec, &snap)
				if applied.SyncPolicy != string(policy) {
					appliedCopy := *applied
					appliedCopy.SyncPolicy = string(policy)
					ws.Status.AppliedTemplate = &appliedCopy
				}
				setCondition(ws, naming.ConditionTemplateResolved, metav1.ConditionTrue, reasonTemplateApplied,
					fmt.Sprintf("applied WorkspaceTemplate %s generation %d", applied.Name, applied.Generation))
				return nil
			}
		}
	}
	tpl := &v1.WorkspaceTemplate{}
	if err := r.Get(ctx, types.NamespacedName{Name: ref.Name}, tpl); err != nil {
		if apierrors.IsNotFound(err) {
			setCondition(ws, naming.ConditionTemplateResolved, metav1.ConditionFalse, reasonTemplateNotFound,
				fmt.Sprintf("WorkspaceTemplate %s does not exist", ref.Name))
			return nil
		}
		return err
	}

	if policy == v1.TemplateSyncOnce {
		if raw, err := json.Marshal(&tpl.Spec.Defaults); err == nil {
			if ws.Annotations[annotationAppliedTemplateDefaults] != string(raw) {
				base := ws.DeepCopy()
				if ws.Annotations == nil {
					ws.Annotations = map[string]string{}
				}
				ws.Annotations[annotationAppliedTemplateDefaults] = string(raw)
				if err := r.Patch(ctx, ws, client.MergeFrom(base)); err != nil {
					return err
				}
			}
		}
	}

	ws.Spec = template.Merge(ws.Spec, &tpl.Spec.Defaults)

	if applied == nil || applied.Name != ref.Name ||
		applied.Generation != tpl.Generation || applied.SyncPolicy != string(policy) {
		appliedAt := metav1.NewTime(r.now())
		if applied != nil && applied.Name == ref.Name && applied.AppliedAt != nil {
			appliedAt = *applied.AppliedAt
		}
		ws.Status.AppliedTemplate = &v1.WorkspaceAppliedTemplateStatus{
			Name:       ref.Name,
			Generation: tpl.Generation,
			SyncPolicy: string(policy),
			AppliedAt:  &appliedAt,
		}
		if applied == nil || applied.Name != ref.Name {
			recordEventf(r.Recorder, ws, corev1.EventTypeNormal, reasonTemplateApplied, "ApplyTemplate",
				"Applied WorkspaceTemplate %s to Workspace %s", ref.Name, ws.Name)
		}
	}
	setCondition(ws, naming.ConditionTemplateResolved, metav1.ConditionTrue, reasonTemplateApplied,
		fmt.Sprintf("applied WorkspaceTemplate %s generation %d", ref.Name, tpl.Generation))
	return nil
}

func (r *WorkspaceReconciler) deleteLegacyNetworkPolicies(ctx context.Context, ns string) error {
	if _, err := deleteIfPresentInCache(ctx, r.Client, &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: naming.NetworkPolicyName, Namespace: ns},
	}); err != nil {
		return fmt.Errorf("delete legacy NetworkPolicy %s/%s: %w", ns, naming.NetworkPolicyName, err)
	}
	if kf.CiliumInstalled(r.restMapper()) {
		if err := deleteCiliumPolicyNamed(ctx, r.Client, ns, naming.CiliumNetworkPolicyName); err != nil {
			return fmt.Errorf("delete legacy CiliumNetworkPolicy %s/%s: %w", ns, naming.CiliumNetworkPolicyName, err)
		}
	}
	return nil
}

func isForbiddenNamespaceMetadataKey(key string) bool {
	k := strings.TrimSpace(key)
	if k == "" {
		return true
	}
	return strings.HasPrefix(k, "workspace.scclabs.dev/") ||
		strings.Contains(k, ".workspace.scclabs.dev/") ||
		strings.HasPrefix(k, "pod-security.kubernetes.io/") ||
		strings.HasPrefix(k, "kubernetes.io/") ||
		strings.Contains(k, ".kubernetes.io/") ||
		strings.HasPrefix(k, "k8s.io/") ||
		strings.Contains(k, ".k8s.io/") ||
		strings.HasPrefix(k, "kueue.x-k8s.io/") ||
		strings.HasPrefix(k, "obs.scclabs.dev/") ||
		strings.HasPrefix(k, "imgbuild.scclabs.dev/") ||
		strings.HasPrefix(k, naming.PrefixGateway)
}

func trashRetentionValue(ws *v1.Workspace, cfg *platform.Config) string {
	if ws.Spec.TrashRetention != nil && ws.Spec.TrashRetention.Duration > 0 {
		return ws.Spec.TrashRetention.Duration.String()
	}
	return cfg.Storage.DefaultTrashRetention
}

func effectiveInstanceTypePolicy(ws *v1.Workspace, cfg *platform.Config) v1.InstanceTypePolicy {
	if ws != nil && ws.Spec.Compute != nil && ws.Spec.Compute.InstanceTypePolicy != "" {
		return ws.Spec.Compute.InstanceTypePolicy
	}
	if cfg != nil && cfg.InstanceTypes.DefaultPolicy == string(v1.InstanceTypePolicyOptional) {
		return v1.InstanceTypePolicyOptional
	}
	return v1.InstanceTypePolicyStrict
}

var workspaceConditionalNamespaceLabels = []string{
	naming.LabelNetworkIsolated,
	naming.LabelKueueManaged,
}

func workspaceNamespaceNeedsApply(desired, cur *corev1.Namespace, ws, orig *v1.Workspace) bool {
	if cur == nil {
		return true
	}
	if orig == nil || orig.Status.ObservedGeneration != ws.Generation {
		// Spec changed (e.g. removed custom namespaceMetadata key); run SSA so removed keys clear.
		return true
	}
	if !managedObjectMatches(desired, cur) {
		return true
	}
	for _, k := range workspaceConditionalNamespaceLabels {
		if _, want := desired.Labels[k]; !want {
			if _, have := cur.Labels[k]; have {
				return true
			}
		}
	}
	if _, want := desired.Annotations[naming.AnnotationHasSharedResources]; !want {
		if _, have := cur.Annotations[naming.AnnotationHasSharedResources]; have {
			return true
		}
	}
	return false
}

func (r *WorkspaceReconciler) ensureNamespaceWithAdopted(
	ctx context.Context, ws, orig *v1.Workspace, cfg *platform.Config, ns string,
) (*corev1.Namespace, bool, bool, error) {
	if isReservedOrSystemNamespace(ns, r.platformNamespace(), r.accountsNamespace(), r.managersNamespace(), cfg) {
		return nil, false, false, &namespaceConflictError{ns: ns}
	}
	cur := &corev1.Namespace{}
	err := r.Get(ctx, types.NamespacedName{Name: ns}, cur)
	var adopted, hadShared bool
	var existing *corev1.Namespace
	switch {
	case err == nil:
		existing = cur
		hadShared = cur.Annotations[naming.AnnotationHasSharedResources] == valueTrue
		owner := cur.Labels[naming.LabelWorkspace]
		switch {
		case owner == ws.Name:
			adopted = cur.Annotations[naming.AnnotationAdopted] == valueTrue
		case owner == "" && ws.Spec.AdoptExistingNamespace:
			adopted = true
		default:
			return nil, false, false, &namespaceConflictError{ns: ns}
		}
	case apierrors.IsNotFound(err):
		adopted = false
	default:
		return nil, false, false, err
	}

	labels, annotations := r.buildWorkspaceNamespaceMeta(ws, cfg, adopted, hadShared)
	desired := &corev1.Namespace{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: kindNamespace},
		ObjectMeta: metav1.ObjectMeta{
			Name:        ns,
			Labels:      labels,
			Annotations: annotations,
		},
	}
	if !workspaceNamespaceNeedsApply(desired, existing, ws, orig) {
		return existing, adopted, hadShared, nil
	}
	if err := apply(ctx, r.Client, desired); err != nil {
		return nil, adopted, hadShared, err
	}
	return mergedAppliedNamespace(existing, desired), adopted, hadShared, nil
}

func mergedAppliedNamespace(existing, desired *corev1.Namespace) *corev1.Namespace {
	if existing == nil {
		return desired.DeepCopy()
	}
	out := existing.DeepCopy()
	if len(desired.Labels) > 0 {
		if out.Labels == nil {
			out.Labels = make(map[string]string, len(desired.Labels))
		}
		maps.Copy(out.Labels, desired.Labels)
	}
	for _, k := range workspaceConditionalNamespaceLabels {
		if _, want := desired.Labels[k]; !want {
			delete(out.Labels, k)
		}
	}
	if len(desired.Annotations) > 0 {
		if out.Annotations == nil {
			out.Annotations = make(map[string]string, len(desired.Annotations))
		}
		maps.Copy(out.Annotations, desired.Annotations)
	}
	if _, want := desired.Annotations[naming.AnnotationHasSharedResources]; !want {
		delete(out.Annotations, naming.AnnotationHasSharedResources)
	}
	return out
}

func (r *WorkspaceReconciler) buildWorkspaceNamespaceMeta(
	ws *v1.Workspace, cfg *platform.Config, adopted, hadShared bool,
) (map[string]string, map[string]string) {
	labels := map[string]string{}
	annotations := map[string]string{}
	if ws.Spec.NamespaceMetadata != nil {
		for k, v := range ws.Spec.NamespaceMetadata.Labels {
			if !isForbiddenNamespaceMetadataKey(k) {
				labels[k] = v
			}
		}
		for k, v := range ws.Spec.NamespaceMetadata.Annotations {
			if !isForbiddenNamespaceMetadataKey(k) {
				annotations[k] = v
			}
		}
	}

	maps.Copy(labels, workspaceLabels(ws))
	instanceTypePolicy := effectiveInstanceTypePolicy(ws, cfg)
	if adopted && (ws.Spec.Compute == nil || ws.Spec.Compute.InstanceTypePolicy == "") {
		// An adopted Namespace already runs third-party workloads. security-policy=enforce
		// treats a missing instance-type-policy as Strict, which would reject every Pod that
		// does not declare an InstanceType, so adoption defaults to Optional unless the
		// Workspace explicitly asks for Strict.
		instanceTypePolicy = v1.InstanceTypePolicyOptional
	}
	labels[naming.LabelInstanceTypePolicy] = string(instanceTypePolicy)
	if ws.Spec.Network != nil && (ws.Spec.Network.IsolateCrossWorkspace == nil || *ws.Spec.Network.IsolateCrossWorkspace) {
		labels[naming.LabelNetworkIsolated] = valueTrue
	}
	if ws.Spec.Compute != nil {
		labels[naming.LabelWebhookMutate] = valueTrue
	}
	enforceSec := !adopted
	if ws.Spec.EnforceSecurityPolicy != nil {
		enforceSec = *ws.Spec.EnforceSecurityPolicy
	}
	if enforceSec {
		labels[naming.LabelSecurityPolicy] = naming.SecurityPolicyEnforce
	}
	syncShared := !adopted
	if ws.Spec.SyncSharedResources != nil {
		syncShared = *ws.Spec.SyncSharedResources
	}
	if syncShared {
		labels[naming.LabelSyncShared] = valueTrue
	}
	if r.Kueue && ws.Spec.Compute != nil {
		labels[naming.LabelKueueManaged] = valueTrue
	}
	if !adopted {
		if cfg.PodSecurity.Enforce != "" {
			labels["pod-security.kubernetes.io/enforce"] = cfg.PodSecurity.Enforce
		}
		if cfg.PodSecurity.Audit != "" {
			labels["pod-security.kubernetes.io/audit"] = cfg.PodSecurity.Audit
		}
		if cfg.PodSecurity.Warn != "" {
			labels["pod-security.kubernetes.io/warn"] = cfg.PodSecurity.Warn
		}
	}
	annotations[naming.AnnotationTrashRetention] = trashRetentionValue(ws, cfg)
	if adopted {
		annotations[naming.AnnotationAdopted] = valueTrue
	}
	hasSharedConfigured := len(cfg.SharedResources.ConfigMaps) > 0 || len(cfg.SharedResources.Secrets) > 0
	if hasSharedConfigured || hadShared {
		annotations[naming.AnnotationHasSharedResources] = valueTrue
	}
	return labels, annotations
}

// ensureCSIMaskConfigMaps provisions immutable empty-file ConfigMaps declared in
// cfg.Storage.CSIConfigMasks (used by PodMutator to mask sensitive CSI driver
// config files inside tenant containers). Creates nothing when unconfigured.
func (r *WorkspaceReconciler) ensureCSIMaskConfigMaps(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string,
) error {
	if cfg == nil || len(cfg.Storage.CSIConfigMasks) == 0 {
		return nil
	}
	byName := make(map[string]map[string]string, len(cfg.Storage.CSIConfigMasks))
	order := make([]string, 0, len(cfg.Storage.CSIConfigMasks))
	for _, rule := range cfg.Storage.CSIConfigMasks {
		cmName := strings.TrimSpace(rule.ConfigMapName)
		if cmName == "" {
			continue
		}
		maskFile := strings.TrimSpace(rule.MaskFileName)
		if maskFile == "" {
			maskFile = "empty"
		}
		if _, ok := byName[cmName]; !ok {
			byName[cmName] = map[string]string{}
			order = append(order, cmName)
		}
		byName[cmName][maskFile] = ""
	}
	immutable := true
	labels := workspaceLabels(ws)
	for _, cmName := range order {
		if err := applyIfChangedWithReader(ctx, r.Client, r.apiReader(), &corev1.ConfigMap{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
			ObjectMeta: metav1.ObjectMeta{
				Name:      cmName,
				Namespace: ns,
				Labels:    labels,
			},
			Immutable: &immutable,
			Data:      byName[cmName],
		}); err != nil {
			return err
		}
	}
	return nil
}

func (r *WorkspaceReconciler) finalize(ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string) error {
	log := logf.FromContext(ctx)

	cur := &corev1.Namespace{}
	nsErr := r.Get(ctx, types.NamespacedName{Name: ns}, cur)
	if nsErr != nil && !apierrors.IsNotFound(nsErr) {
		return nsErr
	}
	nsOwned := nsErr == nil && cur.Labels[naming.LabelWorkspace] == ws.Name
	adopted := nsOwned && cur.Annotations[naming.AnnotationAdopted] == valueTrue
	retainPolicy := !adopted && ws.Spec.DeletionPolicy != v1.DeletionDelete

	// Clean up Kueue queues first on every deletion policy.
	if r.Kueue && !r.QueueDisabled {
		if err := r.cleanupQueueStage(ctx, ns); err != nil {
			return err
		}
	}

	if nsOwned {
		if _, err := deleteIfPresentInCache(ctx, r.Client, &corev1.ResourceQuota{
			ObjectMeta: metav1.ObjectMeta{Name: naming.ResourceQuotaName, Namespace: ns},
		}); err != nil {
			return err
		}
		if err := r.deleteLegacyNetworkPolicies(ctx, ns); err != nil {
			return err
		}
		if !retainPolicy {
			if !r.NetworkDisabled {
				if err := r.cleanupNetworkStage(ctx, cfg, ns); err != nil {
					return err
				}
			}
			if !r.QuotaDisabled {
				if err := r.cleanupQuotaStage(ctx, ns); err != nil {
					return err
				}
			}
		}
	}

	if err := r.finalizeIdentity(ctx, ws, ns); err != nil {
		return err
	}

	if adopted {
		if err := r.finalizeAdoptedWorkspace(ctx, ws, ns, cur); err != nil {
			return err
		}
		log.Info("Cleaned up adopted Workspace Namespace without deleting it", "namespace", ns)
		return nil
	}
	if retainPolicy {
		if err := r.finalizeRetainedWorkspace(ctx, ws, ns, cur, nsOwned); err != nil {
			return err
		}
		log.Info("Retained Workspace Namespace with existing network and quota policies", "namespace", ns)
		return nil
	}
	return r.finalizeDeletedWorkspace(ctx, ws, ns, cur, nsOwned)
}

func (r *WorkspaceReconciler) finalizeDeletedWorkspace(
	ctx context.Context, _ *v1.Workspace, ns string, cur *corev1.Namespace, nsOwned bool,
) error {
	if nsOwned && cur.DeletionTimestamp.IsZero() {
		logf.FromContext(ctx).Info("Deleting Workspace Namespace", "namespace", ns)
		if err := r.Delete(ctx, cur); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func (r *WorkspaceReconciler) finalizeAdoptedWorkspace(
	ctx context.Context, ws *v1.Workspace, ns string, cur *corev1.Namespace,
) error {
	if err := r.cleanupSharedResources(ctx, ws.Name, ns); err != nil {
		return err
	}
	return r.cleanupAdoptedNamespace(ctx, cur)
}

func (r *WorkspaceReconciler) finalizeRetainedWorkspace(
	ctx context.Context, ws *v1.Workspace, ns string, cur *corev1.Namespace, nsOwned bool,
) error {
	keepNetwork := ws.Spec.Network != nil
	if nsOwned {
		if err := r.cleanupSharedResources(ctx, ws.Name, ns); err != nil {
			return err
		}
		if err := r.cleanupRetainedNamespace(ctx, cur, keepNetwork); err != nil {
			return err
		}
	}
	return nil
}

func (r *WorkspaceReconciler) reconcileWorkspace(
	ctx context.Context,
	ws, orig *v1.Workspace,
	cfg *platform.Config,
	ns string,
	effectiveSuspend, accessFrozen bool,
	ttlRequeue time.Duration,
) (bool, bool, time.Duration, error) {
	curNS, adopted, hadShared, err := r.ensureNamespaceWithAdopted(ctx, ws, orig, cfg, ns)
	if err != nil {
		return false, effectiveSuspend, ttlRequeue, err
	}
	setCondition(ws, v1.ConditionNamespace, metav1.ConditionTrue, reasonApplied,
		fmt.Sprintf("namespace %s ready", ns))

	if !adopted {
		if err := r.ensureDefaultServiceAccount(ctx, ns); err != nil {
			return false, effectiveSuspend, ttlRequeue, err
		}
	}
	if err := r.ensurePlatformClientRoleBinding(ctx, ws, ns); err != nil {
		return false, effectiveSuspend, ttlRequeue, err
	}

	var sharedRequeue time.Duration
	syncShared := !adopted
	if ws.Spec.SyncSharedResources != nil {
		syncShared = *ws.Spec.SyncSharedResources
	}
	if r.SyncDisabled && syncShared {
		if err := r.ensureCSIMaskConfigMaps(ctx, ws, cfg, ns); err != nil {
			return false, effectiveSuspend, ttlRequeue, err
		}
		sharedRequeue, err = r.reconcileSharedResources(ctx, ws, cfg, ns, hadShared)
		if err != nil {
			return false, effectiveSuspend, ttlRequeue, err
		}
	}

	netReady, proxyProfile, err := r.reconcileNetworkStage(ctx, ws, orig, curNS, cfg, ns)
	if err != nil {
		return false, effectiveSuspend, ttlRequeue, err
	}
	quotaReady, err := r.reconcileQuotaStage(ctx, ws, cfg, ns, effectiveSuspend)
	if err != nil {
		return false, effectiveSuspend, ttlRequeue, err
	}
	queueReady, ql, err := r.reconcileQueueStage(ctx, ws, cfg, ns, effectiveSuspend)
	if err != nil {
		return false, effectiveSuspend, ttlRequeue, err
	}

	rbRequeue, err := r.reconcileRoleBindingLifecycle(ctx, ws, ns, accessFrozen)
	if err != nil {
		return false, effectiveSuspend, ttlRequeue, err
	}
	requeueAfter := minPositiveDuration(minPositiveDuration(ttlRequeue, sharedRequeue), rbRequeue)

	// Single atomic Namespace label update for network proxy + three-tier queue labels.
	nsLabelUpdates := map[string]string{
		naming.LabelEgressProxyProfile:         proxyProfile,
		naming.LabelDefaultQueue:               ql.defaultQueue,
		naming.LabelDefaultInstanceType:        ql.defaultInstanceType,
		naming.LabelDefaultJobTTL:              ql.defaultJobTTL,
		naming.LabelDefaultMaxExecTimeReserved: ql.maxExecReserved,
		naming.LabelDefaultMaxExecTimeOnDemand: ql.maxExecOnDemand,
		naming.LabelDefaultMaxExecTimeSpot:     ql.maxExecSpot,
	}
	if err := patchNamespaceLabelsAndAnnotations(ctx, r.Client, curNS, nsLabelUpdates, nil); err != nil {
		return false, effectiveSuspend, requeueAfter, fmt.Errorf("patch namespace %s stage labels: %w", ns, err)
	}

	allReady := netReady && quotaReady && queueReady
	metrics.ObserveWorkspace(ws.Name, allReady, workspaceReservedByFamily(ws))
	return allReady, effectiveSuspend, requeueAfter, nil
}

func workspaceReservedByFamily(ws *v1.Workspace) map[string]int32 {
	out := map[string]int32{}
	if ws != nil && ws.Spec.Compute != nil && ws.Spec.Compute.Reserved != nil {
		if ws.Spec.Compute.Reserved.Enabled == nil || *ws.Spec.Compute.Reserved.Enabled {
			for _, rq := range ws.Spec.Compute.Reserved.Quotas {
				fam := naming.HardwareFamilyKey(rq.GPUModel, rq.RDMA)
				out[fam] += rq.GPUs
			}
		}
	}
	return out
}

func (r *WorkspaceReconciler) cleanupAdoptedNamespace(ctx context.Context, cur *corev1.Namespace) error {
	return r.cleanupRetainedNamespace(ctx, cur, false)
}

func (r *WorkspaceReconciler) cleanupRetainedNamespace(
	ctx context.Context, cur *corev1.Namespace, keepNetworkIsolated bool,
) error {
	// Strip Workspace-managed labels and annotations while preserving user labels and the Namespace itself.
	orig := cur.DeepCopy()
	for _, k := range []string{
		naming.LabelManagedBy,
		naming.LabelWorkspace,
		naming.LabelInstanceTypePolicy,
		naming.LabelWebhookMutate,
		naming.LabelSecurityPolicy,
		naming.LabelKueueManaged,
		naming.LabelDefaultQueue,
		naming.LabelDefaultInstanceType,
		naming.LabelDefaultJobTTL,
		naming.LabelEgressProxyProfile,
		naming.LabelDefaultMaxExecTimeReserved,
		naming.LabelDefaultMaxExecTimeOnDemand,
		naming.LabelDefaultMaxExecTimeSpot,
		naming.LabelSyncShared,
	} {
		delete(cur.Labels, k)
	}
	if !keepNetworkIsolated {
		delete(cur.Labels, naming.LabelNetworkIsolated)
	}
	for _, k := range []string{
		naming.AnnotationTrashRetention,
		naming.AnnotationAdopted,
		naming.AnnotationHasSharedResources,
	} {
		delete(cur.Annotations, k)
	}
	if maps.Equal(orig.Labels, cur.Labels) && maps.Equal(orig.Annotations, cur.Annotations) {
		return nil
	}
	return client.IgnoreNotFound(r.Patch(ctx, cur, client.MergeFrom(orig)))
}
