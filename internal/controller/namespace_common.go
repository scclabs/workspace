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
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	rbacAPIVersion                    = "rbac.authorization.k8s.io/v1"
	reasonReservedNamespace           = "ReservedNamespace"
	reasonNamespaceNotFound           = "NamespaceNotFound"
	reasonNamespaceConflict           = "NamespaceConflict"
	reasonWorkspaceExpired            = "WorkspaceExpired"
	reasonResumed                     = "Resumed"
	reasonSharedResourceMissing       = "SharedResourceMissing"
	reasonSharedResourceConflict      = "SharedResourceConflict"
	reasonSharedResourceBlocked       = "SharedResourceBlocked"
	reasonCohortConflict              = "CohortConflict"
	reasonTopologyConflict            = "TopologyConflict"
	reasonApplied                     = "Applied"
	reasonDisabled                    = "Disabled"
	reasonDegradedNoCilium            = "DegradedNoCilium"
	reasonUnknownEgressProfile        = "UnknownEgressProfile"
	reasonDegradedUnprotectedPodNetns = "DegradedUnprotectedPodNetns"
	singletonCRName                   = "default"
	defaultServiceAccount             = "default"
	saPullSecretFieldOwner            = client.FieldOwner("workspace-controller-sa-pullsecret")
)

// namespaceReconcilerBase holds shared dependencies and helpers for namespace-level
// reconcilers: cached Namespace reads, platform config loading, identity namespace
// resolution, and reserved/system namespace protection.
type namespaceReconcilerBase struct {
	Client            client.Client
	APIReader         client.Reader
	Config            *platformloader.Loader
	PlatformNamespace string
	AccountsNamespace string
	ManagersNamespace string
	Now               func() time.Time
}

func (b *namespaceReconcilerBase) apiReader() client.Reader {
	if b.APIReader != nil {
		return b.APIReader
	}
	return b.Client
}

func (b *namespaceReconcilerBase) platformNamespace() string {
	if ns := strings.TrimSpace(b.PlatformNamespace); ns != "" {
		return ns
	}
	if b.Config != nil && strings.TrimSpace(b.Config.Namespace) != "" {
		return strings.TrimSpace(b.Config.Namespace)
	}
	return platform.Namespace()
}

func (b *namespaceReconcilerBase) accountsNamespace() string {
	if ns := strings.TrimSpace(b.AccountsNamespace); ns != "" {
		return ns
	}
	return naming.AccountsNamespace
}

func (b *namespaceReconcilerBase) managersNamespace() string {
	if ns := strings.TrimSpace(b.ManagersNamespace); ns != "" {
		return ns
	}
	return naming.ManagersNamespace
}

func (b *namespaceReconcilerBase) platformConfig(ctx context.Context) (*platform.Config, error) {
	if b.Config != nil {
		return b.Config.Get(ctx)
	}
	return platform.Parse(nil)
}

func (b *namespaceReconcilerBase) now() time.Time {
	if b.Now != nil {
		return b.Now().UTC()
	}
	return time.Now().UTC()
}

func (b *namespaceReconcilerBase) isReservedOrSystemNamespace(ns string, cfg *platform.Config) bool {
	return isReservedOrSystemNamespace(ns, b.platformNamespace(), b.accountsNamespace(), b.managersNamespace(), cfg)
}

func recordEventf(rec events.EventRecorder, obj client.Object, eventType, reason, action, note string, args ...any) {
	if rec == nil || obj == nil {
		return
	}
	rec.Eventf(obj, nil, eventType, reason, action, note, args...)
}

func conditionReason(conds []metav1.Condition, condType string) string {
	if c := meta.FindStatusCondition(conds, condType); c != nil {
		return c.Reason
	}
	return ""
}

func patchNamespaceLabelsAndAnnotations(
	ctx context.Context,
	c client.Client,
	cur *corev1.Namespace,
	labelUpdates map[string]string,
	annUpdates map[string]string,
) error {
	if cur == nil || (len(labelUpdates) == 0 && len(annUpdates) == 0) {
		return nil
	}
	buildMapPatch := func(curMap, updates map[string]string) map[string]any {
		var patch map[string]any
		for key, val := range updates {
			if val == "" {
				if curMap != nil {
					if _, exists := curMap[key]; exists {
						if patch == nil {
							patch = make(map[string]any, len(updates))
						}
						patch[key] = nil
					}
				}
				continue
			}
			if curMap[key] != val {
				if patch == nil {
					patch = make(map[string]any, len(updates))
				}
				patch[key] = val
			}
		}
		return patch
	}
	lblPatch := buildMapPatch(cur.Labels, labelUpdates)
	annPatch := buildMapPatch(cur.Annotations, annUpdates)
	if len(lblPatch) == 0 && len(annPatch) == 0 {
		return nil
	}
	metaPatch := map[string]any{}
	if len(lblPatch) > 0 {
		metaPatch["labels"] = lblPatch
	}
	if len(annPatch) > 0 {
		metaPatch["annotations"] = annPatch
	}
	raw, err := json.Marshal(map[string]any{"metadata": metaPatch})
	if err != nil {
		return err
	}
	// Explicit key-level JSON merge patch avoids {"metadata":{"annotations":null}}
	// wiping unrelated server-side annotations hidden by StripNamespaceCacheTransform.
	return client.IgnoreNotFound(c.Patch(ctx, cur, client.RawPatch(types.MergePatchType, raw)))
}

func containsTrimmed(list []string, target string) bool {
	for _, raw := range list {
		if strings.TrimSpace(raw) == target {
			return true
		}
	}
	return false
}

// isReservedOrSystemNamespace rejects static reserved namespaces, exempt suffixes,
// and any platform infrastructure namespaces configured in cfg (reservedNamespaces,
// DNS, gateway, globalIngressAllowNamespaces, systemNamespaces, and allowedEgressNamespaces).
func isReservedOrSystemNamespace(ns, platformNS, accountsNS, managersNS string, cfg *platform.Config) bool {
	var suffixes, extra []string
	if cfg != nil {
		suffixes = cfg.Security.ExemptNamespaceSuffixes
		extra = cfg.Network.ReservedNamespaces
	}
	if naming.IsReservedNamespaceWithSuffixes(ns, platformNS, accountsNS, managersNS, suffixes, extra) {
		return true
	}
	if cfg == nil {
		return false
	}
	for _, sysNS := range []string{
		strings.TrimSpace(cfg.Network.DNSNamespace),
		strings.TrimSpace(cfg.Gateway.Namespace),
	} {
		if sysNS != "" && ns == sysNS {
			return true
		}
	}
	return containsTrimmed(cfg.Network.EffectiveGlobalIngressNamespaces(), ns) ||
		containsTrimmed(cfg.Network.SystemNamespaces, ns) ||
		containsTrimmed(cfg.Network.AllowedEgressNamespaces, ns)
}

// patchStatusIfChanged patches obj's status only when it differs from orig.
// Optimistic-lock conflicts (409) are replayed with a freshly read
// ResourceVersion, so metadata-only races no longer surface as errors.
// Replaying is skipped when the generation or status moved underneath us: that
// reconcile's view is stale, and overwriting a newer status would leave the
// object permanently behind. The conflict is returned instead so the workqueue
// schedules a fresh reconcile.
type apiReaderProvider interface {
	apiReader() client.Reader
}

func patchStatusIfChanged[T client.Object, S any](
	ctx context.Context,
	sc client.StatusClient,
	obj, orig T,
	curStatus, origStatus *S,
) error {
	if equality.Semantic.DeepEqual(curStatus, origStatus) {
		return nil
	}
	var reader client.Reader
	if p, ok := sc.(apiReaderProvider); ok {
		reader = p.apiReader()
	}
	if reader == nil {
		reader, _ = sc.(client.Reader)
	}
	if reader == nil {
		return sc.Status().Patch(ctx, obj, statusPatch(orig))
	}
	err := sc.Status().Patch(ctx, obj, statusPatch(orig))
	if !apierrors.IsConflict(err) {
		return err
	}
	latest := obj.DeepCopyObject().(T)
	if getErr := reader.Get(ctx, client.ObjectKeyFromObject(obj), latest); getErr != nil {
		return err
	}
	if latest.GetGeneration() != orig.GetGeneration() ||
		!equality.Semantic.DeepEqual(statusField(latest), any(origStatus)) {
		return err
	}
	base := orig.DeepCopyObject().(T)
	base.SetResourceVersion(latest.GetResourceVersion())
	return sc.Status().Patch(ctx, obj, statusPatch(base))
}

// statusField returns the addressable Status field of obj, or nil when the
// type carries none. It lets patchStatusIfChanged compare a re-read object's
// status without a type-specific accessor.
func statusField(obj any) any {
	v := reflect.ValueOf(obj)
	if v.Kind() == reflect.Pointer && !v.IsNil() {
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return nil
	}
	f := v.FieldByName("Status")
	if !f.IsValid() || !f.CanAddr() {
		return nil
	}
	return f.Addr().Interface()
}

// applyIfChanged compares desired obj against the locally cached object before
// issuing a server-side Apply, turning steady-state reconciles into 0 API writes.
// Returns (true, nil) when Apply was invoked, (false, nil) when skipped as unchanged.
func applyIfChanged(ctx context.Context, c client.Client, obj client.Object) (bool, error) {
	if obj == nil {
		return false, nil
	}
	existing := newEmptyObjectLike(obj)
	if existing == nil {
		return true, apply(ctx, c, obj)
	}
	err := c.Get(ctx, client.ObjectKeyFromObject(obj), existing)
	if apierrors.IsNotFound(err) {
		return true, apply(ctx, c, obj)
	}
	if err != nil {
		return false, err
	}
	if managedObjectMatches(obj, existing) {
		return false, nil
	}
	return true, apply(ctx, c, obj)
}

// deleteIfPresentInCache checks the local cache before sending a Delete call,
// avoiding repeated 404 Delete requests during steady-state reconciles.
func deleteIfPresentInCache(ctx context.Context, c client.Client, obj client.Object) (bool, error) {
	if obj == nil {
		return false, nil
	}
	existing := newEmptyObjectLike(obj)
	if existing == nil {
		if err := c.Delete(ctx, obj); err != nil {
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				return false, nil
			}
			return false, err
		}
		return true, nil
	}
	err := c.Get(ctx, client.ObjectKeyFromObject(obj), existing)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !existing.GetDeletionTimestamp().IsZero() {
		return false, nil
	}
	if err := c.Delete(ctx, existing); err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func newEmptyObjectLike(obj client.Object) client.Object {
	switch o := obj.(type) {
	case *unstructured.Unstructured:
		u := &unstructured.Unstructured{}
		u.SetGroupVersionKind(o.GroupVersionKind())
		return u
	case *corev1.ResourceQuota:
		return &corev1.ResourceQuota{}
	case *corev1.LimitRange:
		return &corev1.LimitRange{}
	case *networkingv1.NetworkPolicy:
		return &networkingv1.NetworkPolicy{}
	case *rbacv1.RoleBinding:
		return &rbacv1.RoleBinding{}
	case *corev1.Secret:
		return &corev1.Secret{}
	case *corev1.ConfigMap:
		return &corev1.ConfigMap{}
	case *corev1.ServiceAccount:
		return &corev1.ServiceAccount{}
	case *corev1.Namespace:
		return &corev1.Namespace{}
	default:
		return nil
	}
}

func isOperatorOwnedMetaKey(k string) bool {
	return k == naming.LabelManagedBy ||
		strings.HasPrefix(k, "workspace.scclabs.dev/") ||
		k == "k8s.v1.cni.cncf.io/policy-for"
}

func managedMetaMapMatches(desired, existing map[string]string, checkOwnedRemovals bool) bool {
	for k, v := range desired {
		if existing[k] != v {
			return false
		}
	}
	if checkOwnedRemovals {
		for k := range existing {
			if isOperatorOwnedMetaKey(k) {
				if _, ok := desired[k]; !ok {
					return false
				}
			}
		}
	}
	return true
}

func ownerReferencesPresent(desired, existing []metav1.OwnerReference) bool {
	for _, want := range desired {
		found := false
		for _, cur := range existing {
			if cur.APIVersion == want.APIVersion &&
				cur.Kind == want.Kind &&
				cur.Name == want.Name &&
				cur.UID == want.UID &&
				boolPtrEqual(cur.Controller, want.Controller) &&
				boolPtrEqual(cur.BlockOwnerDeletion, want.BlockOwnerDeletion) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func boolPtrEqual(a, b *bool) bool {
	av := a != nil && *a
	bv := b != nil && *b
	return av == bv
}

func managedNamespaceAnnotationsMatch(desired, existing map[string]string) bool {
	wantHash := desired[annotationCustomMetadataHash]
	if existing[annotationCustomMetadataHash] != wantHash {
		return false
	}
	for k, v := range desired {
		if wantHash != "" && !strings.HasPrefix(k, "workspace.scclabs.dev/") {
			// StripNamespaceCacheTransform drops non-workspace annotations from the
			// cached Namespace; custom annotations are tracked deterministically via
			// workspace.scclabs.dev/custom-metadata-hash.
			continue
		}
		if existing[k] != v {
			return false
		}
	}
	return true
}

func managedObjectMatches(desired, existing client.Object) bool {
	_, isNS := desired.(*corev1.Namespace)
	checkRemovals := !isNS
	if !managedMetaMapMatches(desired.GetLabels(), existing.GetLabels(), checkRemovals) {
		return false
	}
	if isNS {
		if !managedNamespaceAnnotationsMatch(desired.GetAnnotations(), existing.GetAnnotations()) {
			return false
		}
	} else if !managedMetaMapMatches(desired.GetAnnotations(), existing.GetAnnotations(), checkRemovals) {
		return false
	}
	if !ownerReferencesPresent(desired.GetOwnerReferences(), existing.GetOwnerReferences()) {
		return false
	}
	return managedPayloadMatches(desired, existing)
}

func managedPayloadMatches(desired, existing client.Object) bool {
	if d, ok := desired.(*unstructured.Unstructured); ok {
		e, ok := existing.(*unstructured.Unstructured)
		return ok && unstructuredSpecMatches(d, e)
	}
	matched, handled := managedCorePayloadMatches(desired, existing)
	return handled && matched
}

func managedCorePayloadMatches(desired, existing client.Object) (matched, handled bool) {
	switch d := desired.(type) {
	case *corev1.ResourceQuota:
		e, ok := existing.(*corev1.ResourceQuota)
		return ok && equality.Semantic.DeepEqual(d.Spec, e.Spec), true
	case *corev1.LimitRange:
		e, ok := existing.(*corev1.LimitRange)
		return ok && equality.Semantic.DeepEqual(d.Spec, e.Spec), true
	case *networkingv1.NetworkPolicy:
		e, ok := existing.(*networkingv1.NetworkPolicy)
		return ok && equality.Semantic.DeepEqual(d.Spec, e.Spec), true
	case *rbacv1.RoleBinding:
		e, ok := existing.(*rbacv1.RoleBinding)
		return ok && equality.Semantic.DeepEqual(d.RoleRef, e.RoleRef) &&
			equality.Semantic.DeepEqual(d.Subjects, e.Subjects), true
	case *corev1.Secret:
		e, ok := existing.(*corev1.Secret)
		return ok && secretPayloadMatches(d, e), true
	case *corev1.ConfigMap:
		e, ok := existing.(*corev1.ConfigMap)
		if !ok {
			return false, true
		}
		dImm := d.Immutable != nil && *d.Immutable
		eImm := e.Immutable != nil && *e.Immutable
		return dImm == eImm && maps.Equal(d.Data, e.Data) && byteMapEqual(d.BinaryData, e.BinaryData), true
	case *corev1.ServiceAccount:
		e, ok := existing.(*corev1.ServiceAccount)
		return ok && serviceAccountPayloadMatches(d, e), true
	case *corev1.Namespace:
		_, ok := existing.(*corev1.Namespace)
		return ok, true
	default:
		return false, false
	}
}

func secretPayloadMatches(d, e *corev1.Secret) bool {
	dType := d.Type
	if dType == "" {
		dType = corev1.SecretTypeOpaque
	}
	eType := e.Type
	if eType == "" {
		eType = corev1.SecretTypeOpaque
	}
	return dType == eType && secretDataEqual(d, e)
}

func serviceAccountPayloadMatches(d, e *corev1.ServiceAccount) bool {
	if d.AutomountServiceAccountToken != nil &&
		(e.AutomountServiceAccountToken == nil || *d.AutomountServiceAccountToken != *e.AutomountServiceAccountToken) {
		return false
	}
	if len(d.ImagePullSecrets) > 0 && !equality.Semantic.DeepEqual(d.ImagePullSecrets, e.ImagePullSecrets) {
		return false
	}
	return true
}

func secretDataEqual(desired, existing *corev1.Secret) bool {
	if len(desired.StringData) == 0 {
		return byteMapEqual(desired.Data, existing.Data)
	}
	merged := make(map[string][]byte, len(desired.Data)+len(desired.StringData))
	maps.Copy(merged, desired.Data)
	for k, v := range desired.StringData {
		merged[k] = []byte(v)
	}
	return byteMapEqual(merged, existing.Data)
}

func byteMapEqual(a, b map[string][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok || !slices.Equal(av, bv) {
			return false
		}
	}
	return true
}

func unstructuredSpecMatches(desired, existing *unstructured.Unstructured) bool {
	dSpec, _ := desired.Object[naming.KeySpec].(map[string]any)
	eSpec, _ := existing.Object[naming.KeySpec].(map[string]any)
	switch desired.GroupVersionKind() {
	case kueue.ClusterQueueGVK:
		return clusterQueueSpecEqual(dSpec, eSpec)
	case kueue.LocalQueueGVK:
		return unstructuredString(dSpec["clusterQueue"]) == unstructuredString(eSpec["clusterQueue"]) &&
			normalizeClusterQueueStopPolicy(dSpec["stopPolicy"]) ==
				normalizeClusterQueueStopPolicy(eSpec["stopPolicy"])
	case kueue.CohortGVK:
		return unstructuredString(dSpec["parentName"]) == unstructuredString(eSpec["parentName"]) &&
			unstructuredKeysEqual(dSpec, eSpec, "resourceGroups", "fairSharing")
	case kueue.ResourceFlavorGVK:
		return unstructuredString(dSpec["topologyName"]) == unstructuredString(eSpec["topologyName"]) &&
			unstructuredKeysEqual(dSpec, eSpec, "nodeLabels", "nodeTaints", "tolerations")
	case kueue.TopologyGVK:
		return unstructuredKeysEqual(dSpec, eSpec, "levels")
	case kueue.WorkloadPriorityClassGVK:
		return unstructuredValueEqual(desired.Object["value"], existing.Object["value"]) &&
			unstructuredString(desired.Object["description"]) == unstructuredString(existing.Object["description"])
	default:
		return unstructuredValueEqual(dSpec, eSpec) &&
			unstructuredValueEqual(desired.Object["specs"], existing.Object["specs"])
	}
}

func clusterQueueSpecEqual(desired, existing map[string]any) bool {
	if unstructuredString(desired["cohortName"]) != unstructuredString(existing["cohortName"]) {
		return false
	}
	if !unstructuredKeysEqual(desired, existing,
		"namespaceSelector", "resourceGroups", "queueingStrategy", "preemption", "fairSharing",
	) {
		return false
	}
	return normalizeClusterQueueStopPolicy(desired["stopPolicy"]) ==
		normalizeClusterQueueStopPolicy(existing["stopPolicy"])
}

func unstructuredString(v any) string {
	s, _ := v.(string)
	return s
}

const stopPolicyNone = "None"

func normalizeClusterQueueStopPolicy(v any) string {
	s := unstructuredString(v)
	if s == "" || s == stopPolicyNone {
		return stopPolicyNone
	}
	return s
}

func unstructuredKeysEqual(desired, existing map[string]any, keys ...string) bool {
	for _, k := range keys {
		if !unstructuredValueEqual(desired[k], existing[k]) {
			return false
		}
	}
	return true
}

func isEmptyUnstructured(v any) bool {
	switch t := v.(type) {
	case nil:
		return true
	case []any:
		return len(t) == 0
	case map[string]any:
		return len(t) == 0
	default:
		return false
	}
}

func unstructuredValueEqual(a, b any) bool {
	if isEmptyUnstructured(a) && isEmptyUnstructured(b) {
		return true
	}
	switch av := a.(type) {
	case map[string]any:
		bv, ok := b.(map[string]any)
		if !ok {
			return false
		}
		for k, val := range av {
			if !unstructuredValueEqual(val, bv[k]) {
				return false
			}
		}
		for k, val := range bv {
			if _, exists := av[k]; !exists && !isEmptyUnstructured(val) {
				return false
			}
		}
		return true
	case []any:
		bv, ok := b.([]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for i := range av {
			if !unstructuredValueEqual(av[i], bv[i]) {
				return false
			}
		}
		return true
	case string:
		if bs, ok := b.(string); ok {
			if av == bs {
				return true
			}
			return quantitiesEqual(av, bs)
		}
		return quantityMatchesScalar(av, b)
	case int, int32, int64, float64:
		return scalarMatchesUnstructured(av, b)
	case bool:
		bb, ok := b.(bool)
		return ok && av == bb
	default:
		return equality.Semantic.DeepEqual(a, b)
	}
}

func toInt64Exact(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case float64:
		i := int64(n)
		if float64(i) == n {
			return i, true
		}
		return 0, false
	default:
		return 0, false
	}
}

func scalarMatchesUnstructured(a, b any) bool {
	if ai, okA := toInt64Exact(a); okA {
		if bi, okB := toInt64Exact(b); okB {
			return ai == bi
		}
		if bs, ok := b.(string); ok {
			return quantityMatchesInt64(bs, ai)
		}
		return false
	}
	if af, okA := a.(float64); okA {
		if bf, okB := b.(float64); okB {
			return af == bf
		}
	}
	return equality.Semantic.DeepEqual(a, b)
}

func quantityMatchesScalar(s string, b any) bool {
	if bi, ok := toInt64Exact(b); ok {
		return quantityMatchesInt64(s, bi)
	}
	return false
}

func quantityMatchesInt64(s string, target int64) bool {
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return n == target
	}
	q, err := resource.ParseQuantity(s)
	if err != nil {
		return false
	}
	return q.Cmp(*resource.NewQuantity(target, resource.DecimalSI)) == 0
}

func quantitiesEqual(a, b string) bool {
	qa, errA := resource.ParseQuantity(a)
	if errA != nil {
		return false
	}
	qb, errB := resource.ParseQuantity(b)
	if errB != nil {
		return false
	}
	return qa.Cmp(qb) == 0
}

func minPositiveDuration(ds ...time.Duration) time.Duration {
	var best time.Duration
	for _, d := range ds {
		if d <= 0 {
			continue
		}
		if best == 0 || d < best {
			best = d
		}
	}
	return best
}

// syncDefaultSAPullSecrets coalesces all imagePullSecrets additions and removals
// for a Namespace's default ServiceAccount into a single optimistic-locked Patch
// with conflict retries, eliminating 409 storms when multiple shared/registry
// pull Secrets are synced together (BUG-05, PERF-02).
func syncDefaultSAPullSecrets(
	ctx context.Context, c client.Client, retryReader client.Reader, ns string, addNames, removeNames []string,
) (time.Duration, error) {
	if len(addNames) == 0 && len(removeNames) == 0 {
		return 0, nil
	}
	var addSet, rmSet map[string]struct{}
	if len(addNames) > 0 {
		addSet = make(map[string]struct{}, len(addNames))
		for _, n := range addNames {
			if n != "" {
				addSet[n] = struct{}{}
			}
		}
	}
	if len(removeNames) > 0 {
		rmSet = make(map[string]struct{}, len(removeNames))
		for _, n := range removeNames {
			if n != "" {
				if _, adding := addSet[n]; !adding {
					rmSet[n] = struct{}{}
				}
			}
		}
	}
	if len(addSet) == 0 && len(rmSet) == 0 {
		return 0, nil
	}
	key := types.NamespacedName{Namespace: ns, Name: defaultServiceAccount}
	var requeue time.Duration
	attempt := 0
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		reader := client.Reader(c)
		if attempt > 0 && retryReader != nil {
			reader = retryReader
		}
		attempt++
		sa := &corev1.ServiceAccount{}
		if err := reader.Get(ctx, key, sa); err != nil {
			if apierrors.IsNotFound(err) {
				if len(addSet) > 0 {
					requeue = 2 * time.Second
				}
				return nil
			}
			return err
		}
		changed := false
		kept := make([]corev1.LocalObjectReference, 0, len(sa.ImagePullSecrets)+len(addSet))
		present := make(map[string]struct{}, len(sa.ImagePullSecrets))
		for _, ref := range sa.ImagePullSecrets {
			if _, drop := rmSet[ref.Name]; drop {
				changed = true
				continue
			}
			present[ref.Name] = struct{}{}
			kept = append(kept, ref)
		}
		for _, name := range addNames {
			if name == "" {
				continue
			}
			if _, exists := present[name]; !exists {
				present[name] = struct{}{}
				kept = append(kept, corev1.LocalObjectReference{Name: name})
				changed = true
			}
		}
		if !changed {
			return nil
		}
		orig := sa.DeepCopy()
		sa.ImagePullSecrets = kept
		// ServiceAccount.imagePullSecrets has no merge key, so optimistic lock +
		// RetryOnConflict preserves concurrent writers' entries.
		return c.Patch(ctx, sa, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}), saPullSecretFieldOwner)
	})
	return requeue, err
}

func ensureDefaultSAPullSecret(ctx context.Context, c client.Client, reader client.Reader, ns, secretName string) (time.Duration, error) {
	return syncDefaultSAPullSecrets(ctx, c, reader, ns, []string{secretName}, nil)
}

func removeDefaultSAPullSecret(ctx context.Context, c client.Client, reader client.Reader, ns, secretName string) error {
	_, err := syncDefaultSAPullSecrets(ctx, c, reader, ns, nil, []string{secretName})
	return err
}
