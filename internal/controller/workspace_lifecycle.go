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
	"hash/fnv"
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/metrics"
	"github.com/scclabs/workspace/internal/template"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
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

	// podSecurityLabelPrefix is the Pod Security Admission label namespace; the three keys below it
	// are the levels the operator projects for managed Namespaces and fills in for adopted ones.
	podSecurityLabelPrefix  = "pod-security.kubernetes.io/"
	podSecurityLabelEnforce = podSecurityLabelPrefix + "enforce"
	podSecurityLabelAudit   = podSecurityLabelPrefix + "audit"
	podSecurityLabelWarn    = podSecurityLabelPrefix + "warn"

	annotationCustomMetadataHash   = "workspace.scclabs.dev/custom-metadata-hash"
	annotationProjectedPodSecurity = "workspace.scclabs.dev/projected-pod-security"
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

func (r *WorkspaceReconciler) resolveUntemplatedDefaults(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config,
) error {
	ws.Status.AppliedTemplate = nil
	meta.RemoveStatusCondition(&ws.Status.Conditions, naming.ConditionTemplateResolved)
	if ws.Spec.DeletionProtection == nil && ws.Status.ObservedGeneration == 0 &&
		cfg != nil && cfg.Lifecycle.DefaultDeletionProtection {
		base := ws.DeepCopy()
		v := true
		ws.Spec.DeletionProtection = &v
		if err := r.Patch(ctx, ws, client.MergeFrom(base)); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func (r *WorkspaceReconciler) materializeTemplateSpec(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config,
	tplName string, tplGen int64, policy v1.TemplateSyncPolicy, defaults *v1.WorkspaceTemplateDefaults, emitEvent bool,
) error {
	mergedSpec := template.Merge(ws.Spec, defaults)
	if mergedSpec.DeletionProtection == nil && cfg != nil && cfg.Lifecycle.DefaultDeletionProtection {
		v := true
		mergedSpec.DeletionProtection = &v
	}
	wantAnn := fmt.Sprintf("%s@%d", tplName, tplGen)
	if !equality.Semantic.DeepEqual(ws.Spec, mergedSpec) || ws.Annotations[naming.AnnotationTemplateApplied] != wantAnn {
		base := ws.DeepCopy()
		ws.Spec = mergedSpec
		if ws.Annotations == nil {
			ws.Annotations = map[string]string{}
		}
		ws.Annotations[naming.AnnotationTemplateApplied] = wantAnn
		if err := r.Patch(ctx, ws, client.MergeFrom(base)); err != nil {
			return err
		}
	}
	applied := ws.Status.AppliedTemplate
	appliedAt := metav1.NewTime(r.now())
	if applied != nil && applied.Name == tplName && applied.AppliedAt != nil {
		appliedAt = *applied.AppliedAt
	}
	ws.Status.AppliedTemplate = &v1.WorkspaceAppliedTemplateStatus{
		Name:       tplName,
		Generation: tplGen,
		SyncPolicy: string(policy),
		AppliedAt:  &appliedAt,
	}
	if emitEvent && (applied == nil || applied.Name != tplName) {
		recordEventf(r.Recorder, ws, corev1.EventTypeNormal, reasonTemplateApplied, "ApplyTemplate",
			"Applied WorkspaceTemplate %s to Workspace %s", tplName, ws.Name)
	}
	setCondition(ws, naming.ConditionTemplateResolved, metav1.ConditionTrue, reasonTemplateApplied,
		fmt.Sprintf("applied WorkspaceTemplate %s generation %d", tplName, tplGen))
	return nil
}

// resolveTemplateDefaults materializes WorkspaceTemplate defaults (and platform
// lifecycle.defaultDeletionProtection) directly onto the persisted Workspace.spec
// once, keyed solely off controller-only ws.Status.AppliedTemplate so forged
// user-writable annotations can never bypass template enforcement (SEC-08).
func (r *WorkspaceReconciler) resolveTemplateDefaults(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config,
) error {
	if r.CoreWorkspaceDisabled {
		return nil
	}
	ref := ws.Spec.TemplateRef
	if ref == nil {
		return r.resolveUntemplatedDefaults(ctx, ws, cfg)
	}
	policy := ref.SyncPolicy
	if policy == "" {
		policy = v1.TemplateSyncOnce
	}
	if ws.Status.AppliedTemplate != nil && ws.Status.AppliedTemplate.Name == ref.Name {
		setCondition(ws, naming.ConditionTemplateResolved, metav1.ConditionTrue, reasonTemplateApplied,
			fmt.Sprintf("applied WorkspaceTemplate %s generation %d", ws.Status.AppliedTemplate.Name, ws.Status.AppliedTemplate.Generation))
		return nil
	}
	tpl := &v1.WorkspaceTemplate{}
	if err := r.Get(ctx, types.NamespacedName{Name: ref.Name}, tpl); err != nil {
		if apierrors.IsNotFound(err) {
			setCondition(ws, naming.ConditionTemplateResolved, metav1.ConditionFalse, reasonTemplateNotFound,
				fmt.Sprintf("WorkspaceTemplate %s does not exist", ref.Name))
			return &templateNotFoundError{name: ref.Name}
		}
		return err
	}
	return r.materializeTemplateSpec(ctx, ws, cfg, ref.Name, tpl.Generation, policy, &tpl.Spec.Defaults, true)
}

func isForbiddenNamespaceMetadataKey(key string, cfg *platform.Config) bool {
	k := strings.TrimSpace(key)
	if k == "" {
		return true
	}
	if strings.HasPrefix(k, "workspace.scclabs.dev/") ||
		strings.Contains(k, ".workspace.scclabs.dev/") ||
		strings.HasPrefix(k, podSecurityLabelPrefix) ||
		strings.HasPrefix(k, "kubernetes.io/") ||
		strings.Contains(k, ".kubernetes.io/") ||
		strings.HasPrefix(k, "k8s.io/") ||
		strings.Contains(k, ".k8s.io/") ||
		strings.HasPrefix(k, "kueue.x-k8s.io/") {
		return true
	}
	if cfg != nil {
		for _, rawPrefix := range cfg.Security.ProtectedMetadataPrefixes {
			if p := strings.TrimSpace(rawPrefix); p != "" && strings.HasPrefix(k, p) {
				return true
			}
		}
	}
	return false
}

func trashRetentionValue(ws *v1.Workspace, cfg *platform.Config) string {
	if ws.Spec.TrashRetention != nil && ws.Spec.TrashRetention.Duration > 0 {
		return ws.Spec.TrashRetention.Duration.String()
	}
	return cfg.Storage.DefaultTrashRetention
}

// effectiveInstanceTypePolicy projects the InstanceType policy onto the workspace
// namespace label the security VAPs read. Only an explicit platform-level
// Optional opts out of the catalog; a missing platform config fails closed to
// Strict rather than defaulting the isolation off.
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
	naming.LabelWebhookMutate,
	naming.LabelQueueManaged,
	naming.LabelKueueManaged,
	naming.LabelSecurityPolicy,
	naming.LabelSyncShared,
	naming.LabelEgressProxyProfile,
	naming.LabelShard,
}

var workspaceConditionalNamespaceAnnotations = []string{
	naming.AnnotationHasSharedResources,
	naming.AnnotationTrashRetention,
	naming.AnnotationAdopted,
	naming.AnnotationAccessFrozen,
	annotationCustomMetadataHash,
	annotationProjectedPodSecurity,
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
	for _, k := range workspaceConditionalNamespaceAnnotations {
		if _, want := desired.Annotations[k]; !want {
			if _, have := cur.Annotations[k]; have {
				return true
			}
		}
	}
	return false
}

func (r *WorkspaceReconciler) ensureNamespaceWithAdopted(
	ctx context.Context, ws, orig *v1.Workspace, cfg *platform.Config, ns string, accessFrozen bool,
) (*corev1.Namespace, bool, bool, error) {
	if isReservedOrSystemNamespace(ns, r.platformNamespace(), r.accountsNamespace(), r.managersNamespace(), cfg) {
		return nil, false, false, &namespaceConflictError{ns: ns}
	}
	cur := &corev1.Namespace{}
	err := r.Get(ctx, types.NamespacedName{Name: ns}, cur)
	if apierrors.IsNotFound(err) && r.APIReader != nil {
		// On sharded Namespace caches filtered by LabelShard, an existing unowned or
		// cross-shard Namespace is not in this shard's cache; always re-check via
		// APIReader so NamespaceConflict is never bypassed into a force-apply hijack.
		err = r.APIReader.Get(ctx, types.NamespacedName{Name: ns}, cur)
	}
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
		if !cur.DeletionTimestamp.IsZero() {
			return nil, adopted, hadShared, &namespaceTerminatingError{ns: ns}
		}
	case apierrors.IsNotFound(err):
		if ws.Spec.AdoptExistingNamespace {
			return nil, false, false, &namespaceNotFoundError{ns: ns}
		}
		adopted = false
	default:
		return nil, false, false, err
	}

	labels, annotations := r.buildWorkspaceNamespaceMeta(ws, cfg, adopted, hadShared, accessFrozen, existing)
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
	for _, k := range workspaceConditionalNamespaceAnnotations {
		if _, want := desired.Annotations[k]; !want {
			delete(out.Annotations, k)
		}
	}
	return out
}

func resolveWorkspaceEgressProxyProfile(ws *v1.Workspace, cfg *platform.Config) string {
	netIn := ws.EffectiveNetwork()
	if netIn.InjectProxy == nil || !*netIn.InjectProxy {
		return ""
	}
	var profilesCatalog map[string]platform.EgressProfile
	if cfg != nil {
		profilesCatalog = cfg.Network.EgressProfiles
	}
	res := resolveEgressProfiles(netIn, profilesCatalog)
	if len(res.Unknown) > 0 {
		return ""
	}
	return res.ProxyProfile
}

// podSecurityLabelValues is the set of Pod Security Admission levels the platform configures.
// Only these keys declare a level; any other key under podSecurityLabelPrefix is unrelated.
func podSecurityLabelValues(ps platform.PodSecurityConfig) map[string]string {
	values := map[string]string{}
	if ps.Enforce != "" {
		values[podSecurityLabelEnforce] = ps.Enforce
	}
	if ps.Audit != "" {
		values[podSecurityLabelAudit] = ps.Audit
	}
	if ps.Warn != "" {
		values[podSecurityLabelWarn] = ps.Warn
	}
	return values
}

// applyPodSecurityLabels projects every configured level onto a Namespace the operator manages.
func applyPodSecurityLabels(labels map[string]string, ps platform.PodSecurityConfig) {
	maps.Copy(labels, podSecurityLabelValues(ps))
}

// projectPodSecurityLabels fills in the configured levels an adopted Namespace does not declare
// itself, so that adoption can never leave it without an `enforce` level — a namespace that
// declares only an advisory level, or an unrelated key under the same prefix, is not a namespace
// that opted out of enforcement. A level the namespace does declare is left verbatim, even a looser
// one: that declaration belongs to whoever created the Namespace, and adoption does not rewrite it.
// Operator-projected keys are tracked in annotationProjectedPodSecurity so subsequent Workspace
// spec SSA updates retain them instead of letting SSA delete previously projected keys.
func projectPodSecurityLabels(
	labels, annotations map[string]string,
	ps platform.PodSecurityConfig,
	ns *corev1.Namespace,
) {
	prevProjected := map[string]bool{}
	alreadyAdopted := false
	hasTrackingAnn := false
	if ns != nil {
		alreadyAdopted = ns.Annotations[naming.AnnotationAdopted] == valueTrue
		if raw, ok := ns.Annotations[annotationProjectedPodSecurity]; ok {
			hasTrackingAnn = true
			for k := range strings.SplitSeq(raw, ",") {
				if trimmed := strings.TrimSpace(k); trimmed != "" {
					prevProjected[trimmed] = true
				}
			}
		}
	}
	var projected []string
	for key, value := range podSecurityLabelValues(ps) {
		if ns != nil {
			if curVal, declared := ns.Labels[key]; declared {
				ownedByOperator := prevProjected[key] || (alreadyAdopted && !hasTrackingAnn && curVal == value)
				if !ownedByOperator {
					continue
				}
			}
		}
		labels[key] = value
		projected = append(projected, key)
	}
	if len(projected) > 0 {
		slices.Sort(projected)
		annotations[annotationProjectedPodSecurity] = strings.Join(projected, ",")
	}
}

func copyAllowedNamespaceMetadata(
	dstLabels, dstAnns map[string]string,
	metaSpec *v1.NamespaceMetadataSpec,
	cfg *platform.Config,
) string {
	if metaSpec == nil {
		return ""
	}
	var lblKeys, annKeys []string
	for k, v := range metaSpec.Labels {
		if !isForbiddenNamespaceMetadataKey(k, cfg) {
			dstLabels[k] = v
			lblKeys = append(lblKeys, k)
		}
	}
	for k, v := range metaSpec.Annotations {
		if !isForbiddenNamespaceMetadataKey(k, cfg) {
			dstAnns[k] = v
			annKeys = append(annKeys, k)
		}
	}
	if len(lblKeys) == 0 && len(annKeys) == 0 {
		return ""
	}
	slices.Sort(lblKeys)
	slices.Sort(annKeys)
	h := fnv.New64a()
	_, _ = h.Write([]byte("L:"))
	for _, k := range lblKeys {
		_, _ = h.Write([]byte(k))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(dstLabels[k]))
		_, _ = h.Write([]byte{0})
	}
	_, _ = h.Write([]byte("A:"))
	for _, k := range annKeys {
		_, _ = h.Write([]byte(k))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(dstAnns[k]))
		_, _ = h.Write([]byte{0})
	}
	return fmt.Sprintf("%016x", h.Sum64())
}

func boolOrDefault(p *bool, def bool) bool {
	if p != nil {
		return *p
	}
	return def
}

func (r *WorkspaceReconciler) buildWorkspaceNamespaceMeta(
	ws *v1.Workspace, cfg *platform.Config, adopted, hadShared, accessFrozen bool, existing *corev1.Namespace,
) (map[string]string, map[string]string) {
	labels := map[string]string{}
	annotations := map[string]string{}
	if customMetaHash := copyAllowedNamespaceMetadata(labels, annotations, ws.Spec.NamespaceMetadata, cfg); customMetaHash != "" {
		annotations[annotationCustomMetadataHash] = customMetaHash
	}

	maps.Copy(labels, r.workspaceLabels(ws))
	instanceTypePolicy := effectiveInstanceTypePolicy(ws, cfg)
	if adopted && (ws.Spec.Compute == nil || ws.Spec.Compute.InstanceTypePolicy == "") {
		instanceTypePolicy = v1.InstanceTypePolicyOptional
	}
	labels[naming.LabelInstanceTypePolicy] = string(instanceTypePolicy)
	if r.networkIsolationDesired(ws, cfg) {
		labels[naming.LabelNetworkIsolated] = valueTrue
	}
	// Adoption is not a relaxation: a pre-existing Namespace is projected onto the same tenant
	// admission layers as a managed one, so adopting a "legacy" Namespace cannot silently drop
	// the zero-trust VAPs bound by workspace.scclabs.dev/security-policy. The relaxation is
	// opt-in per Workspace (spec.enforceSecurityPolicy=false, cluster-admin only) and the
	// webhook-mutate label follows the same decision.
	enforceSec := boolOrDefault(ws.Spec.EnforceSecurityPolicy, true)
	if enforceSec {
		labels[naming.LabelSecurityPolicy] = naming.SecurityPolicyEnforce
	}
	egressProxyProfile := ""
	if !r.NetworkDisabled {
		egressProxyProfile = resolveWorkspaceEgressProxyProfile(ws, cfg)
		if egressProxyProfile != "" {
			labels[naming.LabelEgressProxyProfile] = egressProxyProfile
		}
	}
	hasCSIMasks := cfg != nil && len(cfg.Storage.CSIConfigMasks) > 0
	if enforceSec || ws.Spec.Compute != nil || egressProxyProfile != "" || hasCSIMasks ||
		ws.Spec.Registry.IsEnabled() || ws.EffectiveAgentAccessMode() != v1.AgentAccessModeDisabled {
		labels[naming.LabelWebhookMutate] = valueTrue
	}
	syncShared := boolOrDefault(ws.Spec.SyncSharedResources, !adopted)
	if syncShared {
		labels[naming.LabelSyncShared] = valueTrue
	}
	if ws.Spec.Compute != nil {
		labels[naming.LabelQueueManaged] = valueTrue
		if r.Kueue {
			labels[naming.LabelKueueManaged] = valueTrue
		}
	}
	// Pod Security Admission follows the same rule as the VAP layer: a managed Namespace always
	// carries the platform level, an adopted one gets every level it does not declare itself, and
	// the explicit opt-out above projects none of them — an opt-out must not re-tighten a
	// brownfield Namespace behind its owner's back.
	switch {
	case !adopted:
		applyPodSecurityLabels(labels, cfg.PodSecurity)
	case enforceSec:
		projectPodSecurityLabels(labels, annotations, cfg.PodSecurity, existing)
	}
	if accessFrozen {
		annotations[naming.AnnotationAccessFrozen] = valueTrue
	}
	if tr := trashRetentionValue(ws, cfg); tr != "" {
		annotations[naming.AnnotationTrashRetention] = tr
	}
	if adopted {
		annotations[naming.AnnotationAdopted] = valueTrue
	}
	if hadShared || (syncShared && (len(cfg.SharedResources.ConfigMaps) > 0 || len(cfg.SharedResources.Secrets) > 0)) {
		annotations[naming.AnnotationHasSharedResources] = valueTrue
	}
	return labels, annotations
}

func (r *WorkspaceReconciler) finalize(ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string) error {
	log := logf.FromContext(ctx)

	cur := &corev1.Namespace{}
	nsErr := r.Get(ctx, types.NamespacedName{Name: ns}, cur)
	if apierrors.IsNotFound(nsErr) && r.APIReader != nil {
		nsErr = r.APIReader.Get(ctx, types.NamespacedName{Name: ns}, cur)
	}
	if nsErr != nil && !apierrors.IsNotFound(nsErr) {
		return nsErr
	}
	nsOwned := nsErr == nil && cur.Labels[naming.LabelWorkspace] == ws.Name
	nsNotFound := apierrors.IsNotFound(nsErr)
	adopted := nsOwned && (ws.Spec.AdoptExistingNamespace || cur.Annotations[naming.AnnotationAdopted] == valueTrue)
	retainPolicy := !adopted && ws.Spec.DeletionPolicy != v1.DeletionDelete

	// Clean up Kueue queues only when ns belongs to this Workspace (or was already deleted),
	// never when deleting a NamespaceConflict Workspace whose target ns belongs to another tenant.
	if r.Kueue && !r.QueueDisabled && (nsOwned || nsNotFound) {
		if err := r.cleanupQueueStage(ctx, ns); err != nil {
			return err
		}
	}

	if err := r.cleanupStageResourcesForFinalize(ctx, cfg, ns, nsOwned, retainPolicy); err != nil {
		return err
	}

	if !r.CoreWorkspaceDisabled {
		if err := r.finalizeIdentity(ctx, ws, ns); err != nil {
			return err
		}
	}
	if r.CoreWorkspaceDisabled {
		return nil
	}

	if adopted {
		if err := r.finalizeAdoptedWorkspace(ctx, ws, ns, cur); err != nil {
			return err
		}
		log.Info("Cleaned up adopted Workspace Namespace without deleting it", "namespace", ns)
		return nil
	}
	if retainPolicy {
		if err := r.finalizeRetainedWorkspace(ctx, ws, ns, cur, nsOwned, cfg); err != nil {
			return err
		}
		log.Info("Retained Workspace Namespace with existing network and quota policies", "namespace", ns)
		return nil
	}
	return r.finalizeDeletedWorkspace(ctx, ws, ns, cur, nsOwned)
}

func (r *WorkspaceReconciler) cleanupStageResourcesForFinalize(
	ctx context.Context, cfg *platform.Config, ns string, nsOwned, retainPolicy bool,
) error {
	if !nsOwned {
		return nil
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
		return nil
	}
	if r.CoreWorkspaceDisabled && !r.NetworkDisabled {
		return r.cleanupReferenceGrant(ctx, cfg, ns)
	}
	return nil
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
	if err := cleanupCSIMaskConfigMapsForNS(ctx, r.Client, ns, ws.Name); err != nil {
		return err
	}
	return r.cleanupAdoptedNamespace(ctx, cur)
}

func (r *WorkspaceReconciler) finalizeRetainedWorkspace(
	ctx context.Context, ws *v1.Workspace, ns string, cur *corev1.Namespace, nsOwned bool, cfg *platform.Config,
) error {
	// The retained Namespace keeps its isolation label whenever isolation is in effect for ws,
	// including the platform-default isolation projected for an omitted spec.network.
	keepNetwork := r.networkIsolationDesired(ws, cfg)
	if nsOwned {
		if !r.NetworkDisabled {
			if err := r.cleanupReferenceGrant(ctx, cfg, ns); err != nil {
				return err
			}
		}
		if err := r.cleanupSharedResources(ctx, ws.Name, ns); err != nil {
			return err
		}
		if err := cleanupCSIMaskConfigMapsForNS(ctx, r.Client, ns, ws.Name); err != nil {
			return err
		}
		if err := r.cleanupRetainedNamespace(ctx, cur, keepNetwork); err != nil {
			return err
		}
	}
	return nil
}

type reconcileStageResult struct {
	proxyProfile string
	netReady     bool
	quotaReady   bool
	queueReady   bool
	sharedReady  bool
	sharedRan    bool
	sharedResync time.Duration
	rbRequeue    time.Duration
}

func (r *WorkspaceReconciler) reconcileSharedStageIfNeeded(
	ctx context.Context, ws *v1.Workspace, curNS *corev1.Namespace, cfg *platform.Config, ns string,
	adopted, hadShared bool, prev *workspaceSyncState, digests workspaceStageDigests,
) (bool, bool, time.Duration, time.Duration, error) {
	syncShared := boolOrDefault(ws.Spec.SyncSharedResources, !adopted)
	crossNSActive := syncShared && hasCrossNamespaceSharedRefs(cfg, r.platformNamespace(), !r.SharedSecretSyncDisabled)
	if prev != nil && (prev.dirtyStages&stageShared) == 0 && prev.lastSharedReady && prev.digests.shared == digests.shared {
		if !crossNSActive {
			return true, false, 0, 0, nil
		}
		now := r.now()
		if !prev.lastSharedSyncAt.IsZero() && now.Sub(prev.lastSharedSyncAt) < crossNSSharedResyncInterval {
			rem := crossNSSharedResyncInterval - now.Sub(prev.lastSharedSyncAt)
			return true, false, rem, rem, nil
		}
	}
	// Always provision CSI mask ConfigMaps even when syncSharedResources=false (e.g. adopted
	// Workspaces) because PodMutator enforces CSI config masking whenever csiConfigMasks are configured.
	if err := ensureCSIMaskConfigMapsForNS(ctx, r.Client, cfg, ns, ws.Name, ShardLabelValue(ws.Name, r.ShardCount)); err != nil {
		return false, false, 0, 0, err
	}
	// LEG-03: WorkspaceReconciler exclusively owns shared resources and CSI mask ConfigMaps
	// for Workspace-backed namespaces. When syncSharedResources is disabled (or toggled off),
	// clean up any previously mirrored resources instead of racing with NamespaceSyncReconciler.
	if !syncShared {
		if hadShared {
			if err := r.cleanupSharedResources(ctx, ws.Name, ns); err != nil {
				return false, false, 0, 0, err
			}
			if err := patchNamespaceLabelsAndAnnotations(ctx, r.Client, curNS, nil, map[string]string{
				naming.AnnotationHasSharedResources: "",
			}); err != nil {
				return false, false, 0, 0, err
			}
		}
		return true, true, 0, 0, nil
	}
	requeue, err := r.reconcileSharedResources(ctx, ws, cfg, ns, hadShared)
	if err != nil {
		return false, false, 0, 0, err
	}
	// BUG-10: do not mark sharedReady=true while waiting on ServiceAccount/default attachment.
	ready := requeue == 0
	var periodicResync time.Duration
	if crossNSActive {
		periodicResync = crossNSSharedResyncInterval
		requeue = minPositiveDuration(requeue, crossNSSharedResyncInterval)
	}
	return ready, true, requeue, periodicResync, nil
}

func (r *WorkspaceReconciler) reconcileCoreStages(
	ctx context.Context, ws, orig *v1.Workspace, curNS *corev1.Namespace, cfg *platform.Config,
	ns string, effectiveSuspend bool, prev *workspaceSyncState, digests workspaceStageDigests,
) (reconcileStageResult, time.Duration, error) {
	var stageRes reconcileStageResult
	var err error
	if prev != nil && (prev.dirtyStages&stageNetwork) == 0 && prev.lastNetReady && prev.digests.network == digests.network &&
		(r.networkStageProjectsNothing(ws, cfg) || meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionNetwork)) {
		stageRes.netReady = prev.lastNetReady
		stageRes.proxyProfile = prev.lastProxyProf
	} else {
		stageRes.netReady, stageRes.proxyProfile, err = r.reconcileNetworkStage(ctx, ws, orig, curNS, cfg, ns)
		if err != nil {
			return stageRes, 0, err
		}
	}

	if prev != nil && (prev.dirtyStages&stageQuota) == 0 && prev.lastQuotaReady && prev.digests.quota == digests.quota &&
		(ws.Spec.Quota == nil || meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionQuota)) {
		stageRes.quotaReady = prev.lastQuotaReady
	} else {
		stageRes.quotaReady, err = r.reconcileQuotaStage(ctx, ws, cfg, ns, effectiveSuspend)
		if err != nil {
			return stageRes, 0, err
		}
	}

	var queueRequeue time.Duration
	if prev != nil && (prev.dirtyStages&stageQueue) == 0 && prev.lastQueueReady && prev.digests.queue == digests.queue &&
		(!r.Kueue || ws.Spec.Compute == nil || meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionQueues)) {
		stageRes.queueReady = prev.lastQueueReady
		if r.Kueue && !r.QueueDisabled && ws.Spec.Compute != nil {
			r.refreshWorkspaceQueueUsage(ctx, ws, cfg, ns, effectiveSuspend)
		}
	} else {
		stageRes.queueReady, queueRequeue, err = r.reconcileQueueStage(ctx, ws, cfg, ns, effectiveSuspend)
		if err != nil {
			return stageRes, 0, err
		}
	}
	return stageRes, queueRequeue, nil
}

func (r *WorkspaceReconciler) evaluateRegistryReadiness(ws *v1.Workspace) bool {
	if r.RegistryAsyncEnabled {
		if ws.Spec.Registry == nil || !ws.Spec.Registry.IsEnabled() {
			return true
		}
		if ws.Status.Registry == nil || ws.Status.Registry.Phase != registryPhaseReady {
			return false
		}
		cond := meta.FindStatusCondition(ws.Status.Conditions, v1.ConditionRegistry)
		return cond != nil && cond.Status == metav1.ConditionTrue && cond.Reason != reasonDisabled
	}
	// When Harbor async reconciler is disabled on this operator, maintain Disabled status inline.
	prevProj := preservedProvisionedProject(ws.Status.Registry)
	if ws.Spec.Registry == nil {
		if prevProj != "" {
			ws.Status.Registry = &v1.WorkspaceRegistryStatus{
				Phase:              registryPhaseDisabled,
				ProvisionedProject: prevProj,
				Message:            "registry integration disabled via spec.registry removal",
			}
		} else {
			ws.Status.Registry = nil
		}
		meta.RemoveStatusCondition(&ws.Status.Conditions, v1.ConditionRegistry)
		return true
	}
	msg := "harbor integration is not enabled on this operator"
	if !ws.Spec.Registry.IsEnabled() {
		msg = "registry integration disabled via spec.registry.enabled"
	}
	ws.Status.Registry = &v1.WorkspaceRegistryStatus{
		Phase:              registryPhaseDisabled,
		ProvisionedProject: prevProj,
		Message:            msg,
	}
	setCondition(ws, v1.ConditionRegistry, metav1.ConditionTrue, reasonDisabled, msg)
	return true
}

func (r *WorkspaceReconciler) reconcileWorkspace(
	ctx context.Context,
	ws, orig *v1.Workspace,
	cfg *platform.Config,
	ns string,
	effectiveSuspend, accessFrozen bool,
	ttlRequeue time.Duration,
	prev *workspaceSyncState,
	digests workspaceStageDigests,
) (bool, bool, time.Duration, reconcileStageResult, error) {
	var stageRes reconcileStageResult
	curNS, adopted, hadShared, waitRequeue, err := r.resolveNamespaceForReconcile(ctx, ws, orig, cfg, ns, accessFrozen, prev, digests)
	if err != nil {
		return false, effectiveSuspend, ttlRequeue, stageRes, err
	}
	if waitRequeue > 0 {
		return false, effectiveSuspend, waitRequeue, stageRes, nil
	}
	ws.Status.Namespace = ns

	identityDirty := !r.CoreWorkspaceDisabled && (prev == nil || (prev.dirtyStages&stageIdentity) != 0 || prev.digests.identity != digests.identity)
	if identityDirty {
		if err := r.ensurePlatformClientRoleBinding(ctx, ws, ns); err != nil {
			return false, effectiveSuspend, ttlRequeue, stageRes, err
		}
		if err := r.reconcileAgentAccess(ctx, ws, cfg, ns, accessFrozen); err != nil {
			return false, effectiveSuspend, ttlRequeue, stageRes, err
		}
	}

	sharedReady := true
	var sharedRan bool
	var sharedRequeue, sharedResync time.Duration
	if !r.CoreWorkspaceDisabled {
		sharedReady, sharedRan, sharedRequeue, sharedResync, err = r.reconcileSharedStageIfNeeded(
			ctx, ws, curNS, cfg, ns, adopted, hadShared, prev, digests,
		)
		if err != nil {
			return false, effectiveSuspend, ttlRequeue, stageRes, err
		}
	}

	stageRes, queueRequeue, err := r.reconcileCoreStages(ctx, ws, orig, curNS, cfg, ns, effectiveSuspend, prev, digests)
	if err != nil {
		return false, effectiveSuspend, ttlRequeue, stageRes, err
	}
	stageRes.sharedReady = sharedReady
	stageRes.sharedRan = sharedRan
	stageRes.sharedResync = sharedResync

	registryReady := r.evaluateRegistryReadiness(ws)

	var rbRequeue time.Duration
	if !r.CoreWorkspaceDisabled {
		rbRequeue, err = r.reconcileRoleBindingLifecycle(ctx, ws, ns, accessFrozen)
		if err != nil {
			return false, effectiveSuspend, ttlRequeue, stageRes, err
		}
	}
	stageRes.rbRequeue = rbRequeue
	requeueAfter := minPositiveDuration(ttlRequeue, sharedRequeue, queueRequeue, rbRequeue)

	if !r.NetworkDisabled {
		if err := patchNamespaceLabelsAndAnnotations(ctx, r.Client, curNS, map[string]string{
			naming.LabelEgressProxyProfile: stageRes.proxyProfile,
		}, nil); err != nil {
			return false, effectiveSuspend, requeueAfter, stageRes, fmt.Errorf("patch namespace %s stage labels: %w", ns, err)
		}
	}

	allReady := stageRes.netReady && stageRes.quotaReady && stageRes.queueReady && registryReady
	metrics.ObserveWorkspace(ws.Name, allReady, workspaceReservedByFamily(ws))
	return allReady, effectiveSuspend, requeueAfter, stageRes, nil
}

func (r *WorkspaceReconciler) resolveNamespaceForReconcile(
	ctx context.Context,
	ws, orig *v1.Workspace,
	cfg *platform.Config,
	ns string,
	accessFrozen bool,
	prev *workspaceSyncState,
	digests workspaceStageDigests,
) (curNS *corev1.Namespace, adopted, hadShared bool, waitRequeue time.Duration, err error) {
	if r.CoreWorkspaceDisabled {
		if isReservedOrSystemNamespace(ns, r.platformNamespace(), r.accountsNamespace(), r.managersNamespace(), cfg) {
			return nil, false, false, 0, &namespaceConflictError{ns: ns}
		}
		existing := &corev1.Namespace{}
		if getErr := r.Get(ctx, types.NamespacedName{Name: ns}, existing); getErr != nil {
			if apierrors.IsNotFound(getErr) && r.APIReader != nil {
				getErr = r.APIReader.Get(ctx, types.NamespacedName{Name: ns}, existing)
			}
			if apierrors.IsNotFound(getErr) {
				setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, phasePending,
					fmt.Sprintf("waiting for namespace %s to exist while core workspace stage is disabled", ns))
				return nil, false, false, 5 * time.Second, nil
			}
			return nil, false, false, 0, getErr
		}
		owner := existing.Labels[naming.LabelWorkspace]
		if owner != "" && owner != ws.Name {
			return nil, false, false, 0, &namespaceConflictError{ns: ns}
		}
		if owner == "" {
			setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, phasePending,
				fmt.Sprintf("waiting for namespace %s to be bound to workspace %s while core workspace stage is disabled", ns, ws.Name))
			return nil, false, false, 5 * time.Second, nil
		}
		if !existing.DeletionTimestamp.IsZero() {
			return nil, false, false, 0, &namespaceTerminatingError{ns: ns}
		}
		adopted = existing.Annotations[naming.AnnotationAdopted] == valueTrue
		hadShared = existing.Annotations[naming.AnnotationHasSharedResources] == valueTrue
		setCondition(ws, v1.ConditionNamespace, metav1.ConditionTrue, reasonApplied,
			fmt.Sprintf("namespace %s ready", ns))
		return existing, adopted, hadShared, 0, nil
	}

	if prev != nil && (prev.dirtyStages&stageNamespace) == 0 && prev.digests.namespace == digests.namespace {
		existing := &corev1.Namespace{}
		if getErr := r.Get(ctx, types.NamespacedName{Name: ns}, existing); getErr == nil &&
			existing.Labels[naming.LabelWorkspace] == ws.Name &&
			existing.DeletionTimestamp.IsZero() {
			adopted = existing.Annotations[naming.AnnotationAdopted] == valueTrue
			hadShared = existing.Annotations[naming.AnnotationHasSharedResources] == valueTrue
			return existing, adopted, hadShared, 0, nil
		}
	}
	curNS, adopted, hadShared, err = r.ensureNamespaceWithAdopted(ctx, ws, orig, cfg, ns, accessFrozen)
	if err != nil {
		return nil, false, false, 0, err
	}
	setCondition(ws, v1.ConditionNamespace, metav1.ConditionTrue, reasonApplied,
		fmt.Sprintf("namespace %s ready", ns))
	if !adopted {
		if err := r.ensureDefaultServiceAccount(ctx, ns); err != nil {
			return nil, false, false, 0, err
		}
	}
	return curNS, adopted, hadShared, 0, nil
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
	// Strip Workspace-managed labels and annotations via explicit key-level merge
	// patch while preserving user/system labels, annotations, and the Namespace itself.
	labelDeletions := map[string]string{
		naming.LabelManagedBy:          "",
		naming.LabelWorkspace:          "",
		naming.LabelShard:              "",
		naming.LabelInstanceTypePolicy: "",
		naming.LabelWebhookMutate:      "",
		naming.LabelQueueManaged:       "",
		naming.LabelSecurityPolicy:     "",
		naming.LabelKueueManaged:       "",
		naming.LabelEgressProxyProfile: "",
		naming.LabelSyncShared:         "",
	}
	if !keepNetworkIsolated {
		labelDeletions[naming.LabelNetworkIsolated] = ""
	}
	annDeletions := map[string]string{
		naming.AnnotationTrashRetention:     "",
		naming.AnnotationAdopted:            "",
		naming.AnnotationHasSharedResources: "",
		naming.AnnotationAccessFrozen:       "",
		annotationCustomMetadataHash:        "",
		annotationProjectedPodSecurity:      "",
	}
	return patchNamespaceLabelsAndAnnotations(ctx, r.Client, cur, labelDeletions, annDeletions)
}
