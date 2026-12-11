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
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
	"github.com/scclabs/workspace/pkg/template"
)

func (r *WorkspaceReconciler) isWorkspaceExpired(ws *v1.Workspace) bool {
	return ws != nil && ws.Spec.ExpiresAt != nil && !r.now().Before(ws.Spec.ExpiresAt.Time)
}

const (
	expiredStageSuspended        = "suspended"
	expiredStageRetentionExpired = "retention_expired"
)

func (r *WorkspaceReconciler) evaluateWorkspaceTTL(ws, orig *v1.Workspace) (bool, time.Duration) {
	if ws.Spec.ExpiresAt == nil {
		meta.RemoveStatusCondition(&ws.Status.Conditions, v1.ConditionExpired)
		meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionRetentionExpired)
		metrics.ObserveExpiredState(ws.Name, map[string]bool{
			expiredStageSuspended:        false,
			expiredStageRetentionExpired: false,
		})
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
// itself is never written back, so removing templateRef reverts the projection.
func (r *WorkspaceReconciler) resolveTemplateDefaults(ctx context.Context, ws *v1.Workspace) error {
	ref := ws.Spec.TemplateRef
	if ref == nil {
		ws.Status.AppliedTemplate = nil
		meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionTemplateResolved)
		return nil
	}
	policy := ref.SyncPolicy
	if policy == "" {
		policy = v1.TemplateSyncOnce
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

	ws.Spec = template.Merge(ws.Spec, &tpl.Spec.Defaults)

	applied := ws.Status.AppliedTemplate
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
	naming.LabelObservabilityEnabled,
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
) (bool, bool, error) {
	if isReservedOrSystemNamespace(ns, r.platformNamespace(), r.accountsNamespace(), r.managersNamespace(), cfg) {
		return false, false, &namespaceConflictError{ns: ns}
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
			return false, false, &namespaceConflictError{ns: ns}
		}
	case apierrors.IsNotFound(err):
		adopted = false
	default:
		return false, false, err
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
		return adopted, hadShared, nil
	}
	return adopted, hadShared, apply(ctx, r.Client, desired)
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
	if ws.Spec.Network.IsolateCrossWorkspace == nil || *ws.Spec.Network.IsolateCrossWorkspace {
		labels[naming.LabelNetworkIsolated] = valueTrue
	}
	labels[naming.LabelWebhookMutate] = valueTrue
	labels[naming.LabelSecurityPolicy] = naming.SecurityPolicyEnforce
	labels[naming.LabelSyncShared] = valueTrue
	if r.Kueue {
		labels[naming.LabelKueueManaged] = valueTrue
	}
	effectiveSuspend := ws.Spec.Suspend || r.isWorkspaceExpired(ws)
	if cfg != nil && cfg.Integrations.MetricsTenant && !effectiveSuspend {
		labels[naming.LabelObservabilityEnabled] = valueTrue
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

func (r *WorkspaceReconciler) finalize(ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string) (bool, error) {
	log := logf.FromContext(ctx)

	cur := &corev1.Namespace{}
	nsErr := r.Get(ctx, types.NamespacedName{Name: ns}, cur)
	if nsErr != nil && !apierrors.IsNotFound(nsErr) {
		return false, nsErr
	}
	nsOwned := nsErr == nil && cur.Labels[naming.LabelWorkspace] == ws.Name
	adopted := nsOwned && cur.Annotations[naming.AnnotationAdopted] == valueTrue
	retainPolicy := !adopted && ws.Spec.DeletionPolicy != v1.DeletionDelete

	// Delete Workspace-created child CRs and wait for their finalizers, keeping
	// pre-existing adopted CRs owned until LabelWorkspace is cleared below.
	// On DeletionRetain, NamespaceNetwork and NamespaceQuota are preserved and
	// detached into standalone CRs after stripping Workspace governance labels.
	allGone, err := r.deleteFinalizeChildren(ctx, ws.Name, ns, retainPolicy)
	if err != nil || !allGone {
		return false, err
	}

	if nsOwned {
		if _, err := deleteIfPresentInCache(ctx, r.Client, &corev1.ResourceQuota{
			ObjectMeta: metav1.ObjectMeta{Name: naming.ResourceQuotaName, Namespace: ns},
		}); err != nil {
			return false, err
		}
		if err := r.deleteLegacyNetworkPolicies(ctx, ns); err != nil {
			return false, err
		}
	}

	if r.RegistryDisabled {
		if err := r.finalizeRegistryWithOptions(ctx, ws, ns, adopted || retainPolicy); err != nil {
			return false, err
		}
	}
	if err := r.finalizeIdentity(ctx, ws, ns); err != nil {
		return false, err
	}
	if r.AccessDisabled {
		if err := r.finalizeAccessWhenDisabled(ctx, ws, cfg, ns, nsOwned); err != nil {
			return false, err
		}
	}

	if adopted {
		if err := r.finalizeAdoptedWorkspace(ctx, ws, ns, cur); err != nil {
			return false, err
		}
		log.Info("Cleaned up adopted Workspace Namespace without deleting it", "namespace", ns)
		return true, nil
	}
	if retainPolicy {
		if err := r.finalizeRetainedWorkspace(ctx, ws, ns, cur, nsOwned); err != nil {
			return false, err
		}
		log.Info("Retained Workspace Namespace with detached standalone network and quota policies", "namespace", ns)
		return true, nil
	}
	if err := r.finalizeDeletedWorkspace(ctx, ws, ns, cur, nsOwned); err != nil {
		return false, err
	}
	return true, nil
}

func workspaceChildObjects(ns string) []client.Object {
	return []client.Object{
		&v1.NamespaceQueue{ObjectMeta: metav1.ObjectMeta{Name: ns}},
		&v1.NamespaceQuota{ObjectMeta: metav1.ObjectMeta{Name: ns}},
		&v1.NamespaceNetwork{ObjectMeta: metav1.ObjectMeta{Name: ns}},
		&v1.NamespaceAccess{ObjectMeta: metav1.ObjectMeta{Name: ns}},
		&v1.NamespaceStorage{ObjectMeta: metav1.ObjectMeta{Name: ns}},
		&v1.NamespaceRegistry{ObjectMeta: metav1.ObjectMeta{Name: singletonCRName, Namespace: ns}},
		&v1.NamespaceObservability{ObjectMeta: metav1.ObjectMeta{Name: singletonCRName, Namespace: ns}},
	}
}

func (r *WorkspaceReconciler) deleteFinalizeChildren(
	ctx context.Context, wsName, ns string, retainPolicy bool,
) (bool, error) {
	children := []client.Object{
		&v1.NamespaceQueue{ObjectMeta: metav1.ObjectMeta{Name: ns}},
	}
	if !retainPolicy {
		children = append(children,
			&v1.NamespaceQuota{ObjectMeta: metav1.ObjectMeta{Name: ns}},
			&v1.NamespaceNetwork{ObjectMeta: metav1.ObjectMeta{Name: ns}},
		)
	}
	if !r.AccessDisabled {
		children = append(children, &v1.NamespaceAccess{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	}
	if !r.StorageDisabled && !retainPolicy {
		children = append(children, &v1.NamespaceStorage{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	}
	if !r.RegistryDisabled && !isNilRegistryProvider(r.Harbor) {
		children = append(children, &v1.NamespaceRegistry{ObjectMeta: metav1.ObjectMeta{Name: singletonCRName, Namespace: ns}})
	}
	if !r.ObservabilityDisabled {
		children = append(children, &v1.NamespaceObservability{ObjectMeta: metav1.ObjectMeta{Name: singletonCRName, Namespace: ns}})
	}
	allGone := true
	for _, child := range children {
		gone, err := r.deleteOwnedChild(ctx, wsName, child, false)
		if err != nil {
			return false, err
		}
		if !gone {
			allGone = false
		}
	}
	return allGone, nil
}

func (r *WorkspaceReconciler) finalizeDeletedWorkspace(
	ctx context.Context, ws *v1.Workspace, ns string, cur *corev1.Namespace, nsOwned bool,
) error {
	for _, child := range workspaceChildObjects(ns) {
		if _, err := r.deleteOwnedChild(ctx, ws.Name, child, true); err != nil {
			return err
		}
	}
	if nsOwned && cur.DeletionTimestamp.IsZero() {
		logf.FromContext(ctx).Info("Deleting Workspace Namespace", "namespace", ns)
		if err := r.Delete(ctx, cur); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return r.deleteOwnedBuildNamespace(ctx, ws, ns)
}

func (r *WorkspaceReconciler) finalizeAdoptedWorkspace(
	ctx context.Context, ws *v1.Workspace, ns string, cur *corev1.Namespace,
) error {
	if err := r.cleanupSharedResources(ctx, ws.Name, ns); err != nil {
		return err
	}
	if err := r.cleanupAdoptedNamespace(ctx, cur); err != nil {
		return err
	}
	for _, child := range workspaceChildObjects(ns) {
		if _, err := r.deleteOwnedChild(ctx, ws.Name, child, true); err != nil {
			return err
		}
	}
	return r.deleteOwnedBuildNamespace(ctx, ws, ns)
}

func (r *WorkspaceReconciler) finalizeRetainedWorkspace(
	ctx context.Context, ws *v1.Workspace, ns string, cur *corev1.Namespace, nsOwned bool,
) error {
	hasRetainedNetwork := r.ownedChildExists(ctx, ws.Name, &v1.NamespaceNetwork{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	if nsOwned {
		if err := r.cleanupSharedResources(ctx, ws.Name, ns); err != nil {
			return err
		}
		// Strip Workspace governance labels (including kueue-managed, webhook-mutate,
		// instance-type-policy, and workspace.scclabs.dev/name) before detaching
		// NamespaceNetwork and NamespaceQuota so the retained Namespace stays
		// cleanly isolated and quota-bound without broken Workspace/Kueue state.
		if err := r.cleanupRetainedNamespace(ctx, cur, hasRetainedNetwork); err != nil {
			return err
		}
	}
	detached := []client.Object{
		&v1.NamespaceNetwork{ObjectMeta: metav1.ObjectMeta{Name: ns}},
		&v1.NamespaceQuota{ObjectMeta: metav1.ObjectMeta{Name: ns}},
	}
	if !r.StorageDisabled {
		detached = append(detached, &v1.NamespaceStorage{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	}
	for _, child := range detached {
		if err := r.detachOwnedChild(ctx, ws.Name, child); err != nil {
			return err
		}
	}
	for _, child := range []client.Object{
		&v1.NamespaceQueue{ObjectMeta: metav1.ObjectMeta{Name: ns}},
		&v1.NamespaceAccess{ObjectMeta: metav1.ObjectMeta{Name: ns}},
	} {
		if _, err := r.deleteOwnedChild(ctx, ws.Name, child, true); err != nil {
			return err
		}
	}
	return r.deleteOwnedBuildNamespace(ctx, ws, ns)
}

func (r *WorkspaceReconciler) deleteOwnedBuildNamespace(ctx context.Context, ws *v1.Workspace, ns string) error {
	bns := naming.BuildNamespace(ns)
	buildNS := &corev1.Namespace{}
	if err := r.Get(ctx, types.NamespacedName{Name: bns}, buildNS); err != nil {
		return client.IgnoreNotFound(err)
	}
	if buildNS.Labels[naming.LabelBuildFor] != ws.Name && buildNS.Labels[naming.LabelWorkspace] != ws.Name {
		return nil
	}
	if buildNS.DeletionTimestamp.IsZero() {
		logf.FromContext(ctx).Info("Deleting Workspace build Namespace", "workspace", ws.Name, "namespace", bns)
		if err := r.Delete(ctx, buildNS); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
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
		naming.LabelDefaultMaxExecTimeOnDemand,
		naming.LabelDefaultMaxExecTimeSpot,
		naming.LabelObservabilityEnabled,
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

// templateGenerationPredicate reacts to WorkspaceTemplate default changes.
var templateGenerationPredicate = predicate.GenerationChangedPredicate{}

// workspacesUsingTemplate enqueues Continuous-sync workspaces referencing the
// changed WorkspaceTemplate. Once-sync workspaces keep their applied defaults.
func (r *WorkspaceReconciler) workspacesUsingTemplate(
	ctx context.Context, c client.Reader, name string,
) []reconcile.Request {
	list := &v1.WorkspaceList{}
	if err := c.List(ctx, list, client.MatchingFields{IndexTemplateRefName: name}); err != nil {
		// Field index unavailable (e.g. unit tests): fall back to a full scan.
		list = &v1.WorkspaceList{}
		if err := c.List(ctx, list); err != nil {
			return nil
		}
	}
	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		ws := &list.Items[i]
		if ws.Spec.TemplateRef == nil || ws.Spec.TemplateRef.Name != name {
			continue
		}
		if ws.Spec.TemplateRef.SyncPolicy != v1.TemplateSyncContinuous {
			continue
		}
		r.markNeedsFull(ws.Name)
		out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: ws.Name}})
	}
	return out
}
