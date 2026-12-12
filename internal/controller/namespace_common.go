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
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	rbacAPIVersion                    = "rbac.authorization.k8s.io/v1"
	reasonReservedNamespace           = "ReservedNamespace"
	reasonNamespaceNotFound           = "NamespaceNotFound"
	reasonNamespaceConflict           = "NamespaceConflict"
	reasonManagedByWorkspace          = "ManagedByWorkspace"
	reasonChildConflict               = "ChildConflict"
	reasonAccessNotEnabled            = "AccessNotEnabled"
	reasonAccessControllerDisabled    = "AccessControllerDisabled"
	reasonAccountConflict             = "AccountConflict"
	reasonSubjectExpired              = "SubjectExpired"
	reasonTokenRevoked                = "TokenRevoked"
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

// namespaceReconcilerBase holds shared dependencies and helpers for modular
// Namespace* reconcilers: cached Namespace reads, platform config loading,
// identity namespace resolution, UTC clock injection, and reserved/system
// namespace protection.
type namespaceReconcilerBase struct {
	Client            client.Client
	APIReader         client.Reader
	Config            *platform.Loader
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

// getActiveNamespace reads Namespace name from the cached Client (falling back
// to APIReader only if Client is nil).
func (b *namespaceReconcilerBase) getActiveNamespace(
	ctx context.Context, name string,
) (*corev1.Namespace, bool, error) {
	var reader client.Reader = b.Client
	if reader == nil {
		reader = b.APIReader
	}
	return getActiveNamespace(ctx, reader, name)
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

func setReadyCondition(conds *[]metav1.Condition, gen int64, status metav1.ConditionStatus, reason, msg string) {
	meta.SetStatusCondition(conds, metav1.Condition{
		Type:               v1alpha1.ConditionReady,
		Status:             status,
		Reason:             reason,
		Message:            msg,
		ObservedGeneration: gen,
	})
}

// rejectReservedNamespace marks a modular Namespace* CR not ready because the
// target namespace belongs to the platform. The validation event is emitted only
// on a reason transition so steady-state reconciles stay quiet.
func rejectReservedNamespace(
	rec events.EventRecorder, obj client.Object, conds *[]metav1.Condition,
	generation int64, prevReason, ownerKind, ns string,
) {
	setReadyCondition(conds, generation, metav1.ConditionFalse, reasonReservedNamespace,
		fmt.Sprintf("namespace %s is reserved by the platform", ns))
	if prevReason != reasonReservedNamespace {
		recordEventf(rec, obj, corev1.EventTypeWarning, reasonReservedNamespace, "Validate",
			"Namespace %s is reserved by the platform", ns)
	}
	metrics.ObserveModularReady(ownerKind, ns, false)
}

// rejectInactiveNamespace marks a modular Namespace* CR not ready because the
// target namespace is missing or terminating.
func rejectInactiveNamespace(conds *[]metav1.Condition, generation int64, ownerKind, ns string) {
	setReadyCondition(conds, generation, metav1.ConditionFalse, reasonNamespaceNotFound,
		fmt.Sprintf("namespace %s does not exist or is terminating", ns))
	metrics.ObserveModularReady(ownerKind, ns, false)
}

// markManagedByWorkspace marks a modular Namespace* CR not ready because another
// Workspace owns the target namespace, so the standalone CR defers to it.
func markManagedByWorkspace(conds *[]metav1.Condition, generation int64, ownerKind, ns, wsName string) {
	setReadyCondition(conds, generation, metav1.ConditionFalse, reasonManagedByWorkspace,
		fmt.Sprintf("namespace %s is managed by Workspace %s", ns, wsName))
	metrics.ObserveModularReady(ownerKind, ns, false)
}

func getActiveNamespace(ctx context.Context, r client.Reader, name string) (*corev1.Namespace, bool, error) {
	ns := &corev1.Namespace{}
	if err := r.Get(ctx, types.NamespacedName{Name: name}, ns); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if !ns.DeletionTimestamp.IsZero() {
		return ns, false, nil
	}
	return ns, true, nil
}

func patchNamespaceLabel(ctx context.Context, c client.Client, cur *corev1.Namespace, key, val string) error {
	return patchNamespaceLabels(ctx, c, cur, map[string]string{key: val})
}

func patchNamespaceLabels(ctx context.Context, c client.Client, cur *corev1.Namespace, updates map[string]string) error {
	return patchNamespaceLabelsAndAnnotations(ctx, c, cur, updates, nil)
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
	changed := false
	orig := cur.DeepCopy()
	applyMap := func(dst *map[string]string, updates map[string]string) {
		for key, val := range updates {
			if val == "" {
				if *dst != nil {
					if _, exists := (*dst)[key]; exists {
						delete(*dst, key)
						changed = true
					}
				}
				continue
			}
			if (*dst)[key] != val {
				if *dst == nil {
					*dst = map[string]string{}
				}
				(*dst)[key] = val
				changed = true
			}
		}
	}
	applyMap(&cur.Labels, labelUpdates)
	applyMap(&cur.Annotations, annUpdates)
	if !changed {
		return nil
	}
	return client.IgnoreNotFound(c.Patch(ctx, cur, client.MergeFrom(orig)))
}

func containsTrimmed(list []string, target string) bool {
	for _, raw := range list {
		if strings.TrimSpace(raw) == target {
			return true
		}
	}
	return false
}

// isReservedOrSystemNamespace rejects static reserved namespaces as well as any
// platform infrastructure namespaces configured in cfg (reservedNamespaces, DNS,
// gateway, sandbox, systemNamespaces, and allowedEgressNamespaces such as
// ingress-nginx or harbor).
func isReservedOrSystemNamespace(ns, platformNS, accountsNS, managersNS string, cfg *platform.Config) bool {
	var extra []string
	if cfg != nil {
		extra = cfg.Network.ReservedNamespaces
	}
	if naming.IsReservedNamespace(ns, platformNS, accountsNS, managersNS, extra...) {
		return true
	}
	if cfg == nil {
		return false
	}
	for _, sysNS := range []string{
		strings.TrimSpace(cfg.Network.DNSNamespace),
		strings.TrimSpace(cfg.Network.SandboxNamespace),
		strings.TrimSpace(cfg.Gateway.Namespace),
	} {
		if sysNS != "" && ns == sysNS {
			return true
		}
	}
	return containsTrimmed(cfg.Network.SystemNamespaces, ns) ||
		containsTrimmed(cfg.Network.AllowedEgressNamespaces, ns)
}

// ownedByWorkspace reports whether obj has a controller OwnerReference pointing
// to the Workspace named wsName, allowing composite Workspace delegation while
// rejecting unrelated standalone CRs on Workspace-managed namespaces.
func ownedByWorkspace(obj client.Object, wsName string) bool {
	if obj == nil || wsName == "" {
		return false
	}
	ref := metav1.GetControllerOf(obj)
	return ref != nil && ref.Kind == naming.OwnerKindWorkspace && ref.Name == wsName
}

func byNamespaceName() handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		if o.GetName() == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: o.GetName()}}}
	})
}

func byOwnerKindNamespace(kind string) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		if o.GetLabels()[naming.LabelOwnerKind] == kind && o.GetNamespace() != "" {
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: o.GetNamespace()}}}
		}
		return nil
	})
}

// ownerKindPredicate filters owned child object events by LabelOwnerKind while
// ignoring status-only updates (e.g. ResourceQuota.Status.Used, Cilium/Kueue
// status churn) that do not change Generation, Spec/payload, Labels,
// Annotations, OwnerReferences, or DeletionTimestamp.
func ownerKindPredicate(kind string) predicate.Predicate {
	matchesOwner := func(o client.Object) bool {
		return o != nil && o.GetLabels()[naming.LabelOwnerKind] == kind
	}
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return matchesOwner(e.Object) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return matchesOwner(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return false
			}
			oldMatch := matchesOwner(e.ObjectOld)
			newMatch := matchesOwner(e.ObjectNew)
			if !oldMatch && !newMatch {
				return false
			}
			if oldMatch != newMatch {
				return true
			}
			if e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero() ||
				!maps.Equal(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels()) ||
				!maps.Equal(e.ObjectOld.GetAnnotations(), e.ObjectNew.GetAnnotations()) ||
				!equality.Semantic.DeepEqual(e.ObjectOld.GetOwnerReferences(), e.ObjectNew.GetOwnerReferences()) {
				return true
			}
			if e.ObjectOld.GetGeneration() > 0 || e.ObjectNew.GetGeneration() > 0 {
				return e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration()
			}
			return !ownedObjectPayloadEqual(e.ObjectOld, e.ObjectNew)
		},
	}
}

func ownedObjectPayloadEqual(oldObj, newObj client.Object) bool {
	switch o := oldObj.(type) {
	case *corev1.ResourceQuota:
		n, ok := newObj.(*corev1.ResourceQuota)
		return ok && equality.Semantic.DeepEqual(o.Spec, n.Spec)
	case *corev1.LimitRange:
		n, ok := newObj.(*corev1.LimitRange)
		return ok && equality.Semantic.DeepEqual(o.Spec, n.Spec)
	case *networkingv1.NetworkPolicy:
		n, ok := newObj.(*networkingv1.NetworkPolicy)
		return ok && equality.Semantic.DeepEqual(o.Spec, n.Spec)
	case *rbacv1.Role:
		n, ok := newObj.(*rbacv1.Role)
		return ok && equality.Semantic.DeepEqual(o.Rules, n.Rules)
	case *rbacv1.RoleBinding:
		n, ok := newObj.(*rbacv1.RoleBinding)
		return ok && equality.Semantic.DeepEqual(o.RoleRef, n.RoleRef) &&
			equality.Semantic.DeepEqual(o.Subjects, n.Subjects)
	case *corev1.ServiceAccount:
		n, ok := newObj.(*corev1.ServiceAccount)
		return ok &&
			equality.Semantic.DeepEqual(o.Secrets, n.Secrets) &&
			equality.Semantic.DeepEqual(o.ImagePullSecrets, n.ImagePullSecrets) &&
			equality.Semantic.DeepEqual(o.AutomountServiceAccountToken, n.AutomountServiceAccountToken)
	case *corev1.Secret:
		n, ok := newObj.(*corev1.Secret)
		return ok && o.Type == n.Type && equality.Semantic.DeepEqual(o.Data, n.Data)
	case *corev1.ConfigMap:
		n, ok := newObj.(*corev1.ConfigMap)
		return ok && equality.Semantic.DeepEqual(o.Data, n.Data) &&
			equality.Semantic.DeepEqual(o.BinaryData, n.BinaryData)
	case *corev1.PersistentVolumeClaim:
		n, ok := newObj.(*corev1.PersistentVolumeClaim)
		return ok && pvcPayloadMatches(o, n)
	case *unstructured.Unstructured:
		n, ok := newObj.(*unstructured.Unstructured)
		return ok && equality.Semantic.DeepEqual(o.Object[naming.KeySpec], n.Object[naming.KeySpec])
	default:
		return false
	}
}

// clusterQueueUsagePredicate matches Update events on NamespaceQueue-owned
// ClusterQueues where status.flavorsUsage or status.flavorsReservation changed,
// allowing NamespaceQueueReconciler to run a fast status-only refresh.
func clusterQueueUsagePredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldCQ, okOld := e.ObjectOld.(*unstructured.Unstructured)
			newCQ, okNew := e.ObjectNew.(*unstructured.Unstructured)
			if !okOld || !okNew {
				return false
			}
			if newCQ.GetLabels()[naming.LabelOwnerKind] != naming.OwnerKindNamespaceQueue {
				return false
			}
			oldUsage, oldRes := clusterQueueStatusUsageFields(oldCQ)
			newUsage, newRes := clusterQueueStatusUsageFields(newCQ)
			return !equality.Semantic.DeepEqual(oldUsage, newUsage) ||
				!equality.Semantic.DeepEqual(oldRes, newRes)
		},
	}
}

func clusterQueueStatusUsageFields(cq *unstructured.Unstructured) (flavorsUsage, flavorsReservation any) {
	if cq == nil {
		return nil, nil
	}
	statusObj, _ := cq.Object[naming.KeyStatus].(map[string]any)
	if len(statusObj) == 0 {
		return nil, nil
	}
	return statusObj["flavorsUsage"], statusObj["flavorsReservation"]
}

// patchStatusIfChanged patches obj's status only when it differs from orig.
// Optimistic-lock conflicts (409) are replayed with a freshly read
// ResourceVersion, so metadata-only races—for example a Namespace* controller
// reacting to a Workspace that was just created—no longer surface as errors.
// Replaying is skipped when the generation or status moved underneath us: that
// reconcile's view is stale, and overwriting a newer status would leave the
// object permanently behind. The conflict is returned instead so the workqueue
// schedules a fresh reconcile.
func patchStatusIfChanged[T client.Object, S any](
	ctx context.Context,
	sc client.StatusClient,
	obj, orig T,
	curStatus, origStatus *S,
) error {
	if equality.Semantic.DeepEqual(curStatus, origStatus) {
		return nil
	}
	reader, canRead := sc.(client.Reader)
	if !canRead {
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
		!reflect.DeepEqual(statusField(latest), any(origStatus)) {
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
	case *rbacv1.Role:
		return &rbacv1.Role{}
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
	case *corev1.PersistentVolumeClaim:
		return &corev1.PersistentVolumeClaim{}
	case *v1alpha1.NamespaceNetwork:
		return &v1alpha1.NamespaceNetwork{}
	case *v1alpha1.NamespaceQuota:
		return &v1alpha1.NamespaceQuota{}
	case *v1alpha1.NamespaceQueue:
		return &v1alpha1.NamespaceQueue{}
	case *v1alpha1.NamespaceAccess:
		return &v1alpha1.NamespaceAccess{}
	case *v1alpha1.NamespaceStorage:
		return &v1alpha1.NamespaceStorage{}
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

func managedObjectMatches(desired, existing client.Object) bool {
	_, isNS := desired.(*corev1.Namespace)
	checkRemovals := !isNS
	if !managedMetaMapMatches(desired.GetLabels(), existing.GetLabels(), checkRemovals) {
		return false
	}
	if !managedMetaMapMatches(desired.GetAnnotations(), existing.GetAnnotations(), checkRemovals) {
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
	if matched, handled := managedCorePayloadMatches(desired, existing); handled {
		return matched
	}
	return managedWorkspacePayloadMatches(desired, existing)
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
	case *rbacv1.Role:
		e, ok := existing.(*rbacv1.Role)
		return ok && equality.Semantic.DeepEqual(d.Rules, e.Rules), true
	case *rbacv1.RoleBinding:
		e, ok := existing.(*rbacv1.RoleBinding)
		return ok && equality.Semantic.DeepEqual(d.RoleRef, e.RoleRef) &&
			equality.Semantic.DeepEqual(d.Subjects, e.Subjects), true
	case *corev1.Secret:
		e, ok := existing.(*corev1.Secret)
		return ok && secretPayloadMatches(d, e), true
	case *corev1.ConfigMap:
		e, ok := existing.(*corev1.ConfigMap)
		return ok && maps.Equal(d.Data, e.Data) && byteMapEqual(d.BinaryData, e.BinaryData), true
	case *corev1.ServiceAccount:
		e, ok := existing.(*corev1.ServiceAccount)
		return ok && serviceAccountPayloadMatches(d, e), true
	case *corev1.Namespace:
		_, ok := existing.(*corev1.Namespace)
		return ok, true
	case *corev1.PersistentVolumeClaim:
		e, ok := existing.(*corev1.PersistentVolumeClaim)
		return ok && pvcPayloadMatches(d, e), true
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

// pvcPayloadMatches compares only the claim fields the operator owns. The API
// server defaults volumeMode and, once bound, sets spec.volumeName on dynamically
// provisioned claims, so a whole-Spec comparison would never converge.
func pvcPayloadMatches(desired, existing *corev1.PersistentVolumeClaim) bool {
	if len(desired.Spec.AccessModes) != len(existing.Spec.AccessModes) {
		return false
	}
	for _, mode := range desired.Spec.AccessModes {
		if !slices.Contains(existing.Spec.AccessModes, mode) {
			return false
		}
	}
	if desired.Spec.StorageClassName != nil &&
		(existing.Spec.StorageClassName == nil || *desired.Spec.StorageClassName != *existing.Spec.StorageClassName) {
		return false
	}
	if desired.Spec.VolumeName != "" && desired.Spec.VolumeName != existing.Spec.VolumeName {
		return false
	}
	for name, want := range desired.Spec.Resources.Requests {
		got, ok := existing.Spec.Resources.Requests[name]
		if !ok || got.Cmp(want) != 0 {
			return false
		}
	}
	return true
}

func managedWorkspacePayloadMatches(desired, existing client.Object) bool {
	switch d := desired.(type) {
	case *v1alpha1.NamespaceNetwork:
		e, ok := existing.(*v1alpha1.NamespaceNetwork)
		return ok && equality.Semantic.DeepEqual(d.Spec, e.Spec)
	case *v1alpha1.NamespaceQuota:
		e, ok := existing.(*v1alpha1.NamespaceQuota)
		return ok && equality.Semantic.DeepEqual(d.Spec, e.Spec)
	case *v1alpha1.NamespaceQueue:
		e, ok := existing.(*v1alpha1.NamespaceQueue)
		return ok && equality.Semantic.DeepEqual(d.Spec, e.Spec)
	case *v1alpha1.NamespaceAccess:
		e, ok := existing.(*v1alpha1.NamespaceAccess)
		return ok && equality.Semantic.DeepEqual(d.Spec, e.Spec)
	case *v1alpha1.NamespaceStorage:
		e, ok := existing.(*v1alpha1.NamespaceStorage)
		return ok && equality.Semantic.DeepEqual(d.Spec, e.Spec)
	default:
		return false
	}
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
	case kf.ClusterQueueGVK:
		return clusterQueueSpecEqual(dSpec, eSpec)
	case kf.LocalQueueGVK:
		return unstructuredString(dSpec["clusterQueue"]) == unstructuredString(eSpec["clusterQueue"])
	case kf.CohortGVK:
		return unstructuredString(dSpec["parentName"]) == unstructuredString(eSpec["parentName"]) &&
			unstructuredKeysEqual(dSpec, eSpec, "resourceGroups", "fairSharing")
	case kf.ResourceFlavorGVK:
		return unstructuredString(dSpec["topologyName"]) == unstructuredString(eSpec["topologyName"]) &&
			unstructuredKeysEqual(dSpec, eSpec, "nodeLabels", "nodeTaints", "tolerations")
	case kf.TopologyGVK:
		return unstructuredKeysEqual(dSpec, eSpec, "levels")
	default:
		return unstructuredValueEqual(dSpec, eSpec)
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

func normalizeClusterQueueStopPolicy(v any) string {
	s := unstructuredString(v)
	if s == "" || s == "None" {
		return "None"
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

func ensureDefaultSAPullSecret(ctx context.Context, c client.Client, reader client.Reader, ns, secretName string) (time.Duration, error) {
	if reader == nil {
		reader = c
	}
	sa := &corev1.ServiceAccount{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: ns, Name: defaultServiceAccount}, sa); err != nil {
		if apierrors.IsNotFound(err) {
			return 2 * time.Second, nil
		}
		return 0, err
	}
	for _, ref := range sa.ImagePullSecrets {
		if ref.Name == secretName {
			return 0, nil
		}
	}
	orig := sa.DeepCopy()
	sa.ImagePullSecrets = append(sa.ImagePullSecrets, corev1.LocalObjectReference{Name: secretName})
	// ServiceAccount.imagePullSecrets has no merge key, so any patch replaces
	// the whole list; the optimistic lock keeps concurrent writers' entries.
	return 0, c.Patch(ctx, sa, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}), saPullSecretFieldOwner)
}

func removeDefaultSAPullSecret(ctx context.Context, c client.Client, reader client.Reader, ns, secretName string) error {
	if reader == nil {
		reader = c
	}
	sa := &corev1.ServiceAccount{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: ns, Name: defaultServiceAccount}, sa); err != nil {
		return client.IgnoreNotFound(err)
	}
	orig := sa.DeepCopy()
	kept := sa.ImagePullSecrets[:0]
	for _, ref := range sa.ImagePullSecrets {
		if ref.Name != secretName {
			kept = append(kept, ref)
		}
	}
	if len(kept) == len(orig.ImagePullSecrets) {
		return nil
	}
	sa.ImagePullSecrets = kept
	return c.Patch(ctx, sa, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}), saPullSecretFieldOwner)
}
