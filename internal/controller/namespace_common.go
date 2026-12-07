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
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/harbor"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
	"github.com/scclabs/workspace/pkg/registry"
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
	reasonRegistryConflict            = "RegistryConflict"
	reasonSharedResourceMissing       = "SharedResourceMissing"
	reasonSharedResourceConflict      = "SharedResourceConflict"
	reasonSharedResourceBlocked       = "SharedResourceBlocked"
	reasonCohortConflict              = "CohortConflict"
	reasonTopologyConflict            = "TopologyConflict"
	reasonApplied                     = "Applied"
	reasonDisabled                    = "Disabled"
	reasonDegradedNoCilium            = "DegradedNoCilium"
	reasonDegradedUnprotectedPodNetns = "DegradedUnprotectedPodNetns"
	singletonCRName                   = "default"
)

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

func isNilRegistryProvider(p registry.Provider) bool {
	if p == nil {
		return true
	}
	if hc, ok := p.(*harbor.Client); ok {
		return hc == nil
	}
	return false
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

// isReservedOrSystemNamespace rejects static reserved namespaces as well as any
// platform infrastructure namespaces configured in cfg (DNS, gateway, sandbox,
// systemNamespaces, and allowedEgressNamespaces such as ingress-nginx or harbor).
func isReservedOrSystemNamespace(ns, platformNS, accountsNS, managersNS string, cfg *platform.Config) bool {
	if naming.IsReservedNamespace(ns, platformNS, accountsNS, managersNS) {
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
	if slices.Contains(cfg.Network.SystemNamespaces, ns) || slices.Contains(cfg.Network.AllowedEgressNamespaces, ns) {
		return true
	}
	return false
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

func ownerKindPredicate(kind string) predicate.Predicate {
	return predicate.NewPredicateFuncs(func(o client.Object) bool {
		return o.GetLabels()[naming.LabelOwnerKind] == kind
	})
}
