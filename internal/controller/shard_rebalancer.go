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
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/cilium"
	"github.com/scclabs/workspace/internal/integration/gateway"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/integration/multus"
	"github.com/scclabs/workspace/pkg/naming"
)

// ShardRebalancer is a startup leader-elected runnable that reconciles stale
// workspace.scclabs.dev/shard labels across all Workspaces, owned Namespaces,
// and managed tenant child objects whenever --shard-count changes (BUG-02).
type ShardRebalancer struct {
	Client     client.Client
	APIReader  client.Reader
	ShardCount int
	// EnabledIntegrations holds lowercase integration names enabled via
	// --enabled-integrations (e.g. cilium, multus, gatewayapi). When nil,
	// all optional integrations are attempted and skipped if absent or forbidden.
	EnabledIntegrations map[string]bool
	// KueueDisabled skips Kueue LocalQueue and ClusterQueue rebalancing when
	// Kueue is disabled or not installed.
	KueueDisabled bool
}

func (s ShardRebalancer) integrationEnabled(name string) bool {
	if s.EnabledIntegrations == nil {
		return true
	}
	return s.EnabledIntegrations[strings.ToLower(name)]
}

func isOptionalRebalanceListSkipErr(err error) bool {
	return meta.IsNoMatchError(err) || apierrors.IsNotFound(err) || apierrors.IsForbidden(err)
}

// NeedLeaderElection ensures only the active global leader rebalances shard labels.
func (ShardRebalancer) NeedLeaderElection() bool { return true }

// Start scans existing Workspaces once on startup (retrying transient API errors)
// and updates any mismatched shard labels so resharding never strands objects.
func (s ShardRebalancer) Start(ctx context.Context) error {
	if s.ShardCount <= 1 || s.Client == nil {
		return nil
	}
	log := logf.FromContext(ctx).WithName("shard-rebalancer")
	return wait.PollUntilContextCancel(ctx, 5*time.Second, true, func(ctx context.Context) (bool, error) {
		updated, err := s.RebalanceOnce(ctx)
		if err != nil {
			log.Error(err, "Failed to rebalance shard labels, retrying", "shardCount", s.ShardCount)
			return false, nil
		}
		if updated > 0 {
			log.Info("Rebalanced Workspace shard labels", "updatedObjects", updated, "shardCount", s.ShardCount)
		}
		return true, nil
	})
}

func (s ShardRebalancer) reader() client.Reader {
	if s.APIReader != nil {
		return s.APIReader
	}
	return s.Client
}

// RebalanceOnce repairs mismatched workspace.scclabs.dev/shard labels on every
// Workspace, its owned Namespace, and managed tenant child objects.
func (s ShardRebalancer) RebalanceOnce(ctx context.Context) (int, error) {
	if s.ShardCount <= 1 || s.Client == nil {
		return 0, nil
	}
	r := s.reader()
	var list v1.WorkspaceList
	if err := r.List(ctx, &list); err != nil {
		return 0, fmt.Errorf("list workspaces for shard rebalance: %w", err)
	}
	updated := 0
	for i := range list.Items {
		ws := &list.Items[i]
		if !ws.DeletionTimestamp.IsZero() {
			continue
		}
		wantShard := ShardLabelValue(ws.Name, s.ShardCount)
		if ws.Labels[naming.LabelShard] != wantShard {
			base := ws.DeepCopy()
			if ws.Labels == nil {
				ws.Labels = map[string]string{}
			}
			ws.Labels[naming.LabelShard] = wantShard
			if err := s.Client.Patch(ctx, ws, client.MergeFrom(base)); err != nil && !apierrors.IsNotFound(err) {
				return updated, fmt.Errorf("patch workspace %s shard label: %w", ws.Name, err)
			}
			updated++
		}
		nsName := ws.Status.Namespace
		if nsName == "" {
			nsName = ws.Spec.Namespace
		}
		if nsName == "" {
			continue
		}
		n, err := s.rebalanceNamespace(ctx, r, ws.Name, nsName, wantShard)
		updated += n
		if err != nil {
			return updated, err
		}
	}
	return updated, nil
}

func (s ShardRebalancer) rebalanceNamespace(
	ctx context.Context, r client.Reader, wsName, nsName, wantShard string,
) (int, error) {
	updated := 0
	ns := &corev1.Namespace{}
	if err := r.Get(ctx, types.NamespacedName{Name: nsName}, ns); err != nil {
		if apierrors.IsNotFound(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("get namespace %s for shard rebalance: %w", nsName, err)
	}
	if ns.Labels[naming.LabelWorkspace] != wsName || !ns.DeletionTimestamp.IsZero() {
		return 0, nil
	}
	if ns.Labels[naming.LabelShard] != wantShard {
		base := ns.DeepCopy()
		ns.Labels[naming.LabelShard] = wantShard
		if err := s.Client.Patch(ctx, ns, client.MergeFrom(base)); err != nil && !apierrors.IsNotFound(err) {
			return updated, fmt.Errorf("patch namespace %s shard label: %w", nsName, err)
		}
		updated++
	}

	matchManaged := client.MatchingLabels{naming.LabelManagedBy: naming.ManagedBy}
	patchIfMismatched := func(obj client.Object) error {
		if !obj.GetDeletionTimestamp().IsZero() {
			return nil
		}
		lbls := obj.GetLabels()
		if lbls[naming.LabelShard] == wantShard {
			return nil
		}
		base := obj.DeepCopyObject().(client.Object)
		if lbls == nil {
			lbls = map[string]string{}
		}
		lbls[naming.LabelShard] = wantShard
		obj.SetLabels(lbls)
		if err := s.Client.Patch(ctx, obj, client.MergeFrom(base)); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		updated++
		return nil
	}

	if err := s.rebalanceTypedNamespaceChildren(ctx, r, nsName, matchManaged, patchIfMismatched); err != nil {
		return updated, err
	}
	if err := s.rebalanceUnstructuredNamespaceChildren(ctx, r, nsName, matchManaged, patchIfMismatched); err != nil {
		return updated, err
	}
	if !s.KueueDisabled {
		cqList := &unstructured.UnstructuredList{}
		cqList.SetGroupVersionKind(kueue.GroupVersion.WithKind("ClusterQueueList"))
		if err := r.List(ctx, cqList, client.MatchingLabels{
			naming.LabelManagedBy:      naming.ManagedBy,
			naming.LabelQueueNamespace: nsName,
		}); err != nil {
			if !isOptionalRebalanceListSkipErr(err) {
				return updated, err
			}
			if apierrors.IsForbidden(err) {
				logf.FromContext(ctx).WithName("shard-rebalancer").V(1).Info(
					"Skipping ClusterQueue shard rebalance without RBAC permission",
					"namespace", nsName,
				)
			}
		} else {
			for i := range cqList.Items {
				if err := patchIfMismatched(&cqList.Items[i]); err != nil {
					return updated, err
				}
			}
		}
	}
	return updated, nil
}

func rebalanceTypedList[L client.ObjectList, T any, P interface {
	*T
	client.Object
}](
	ctx context.Context,
	r client.Reader,
	nsName, kind string,
	list L,
	items func(L) []T,
	opts []client.ListOption,
	patchFn func(client.Object) error,
) error {
	if err := r.List(ctx, list, opts...); err != nil {
		if apierrors.IsForbidden(err) {
			logf.FromContext(ctx).WithName("shard-rebalancer").V(1).Info(
				"Skipping optional child shard rebalance without RBAC permission",
				"namespace", nsName, "kind", kind,
			)
			return nil
		}
		return err
	}
	slice := items(list)
	for i := range slice {
		if err := patchFn(P(&slice[i])); err != nil {
			return err
		}
	}
	return nil
}

func (s ShardRebalancer) rebalanceTypedNamespaceChildren(
	ctx context.Context,
	r client.Reader,
	nsName string,
	matchManaged client.MatchingLabels,
	patchFn func(client.Object) error,
) error {
	opts := []client.ListOption{client.InNamespace(nsName), matchManaged}

	if err := rebalanceTypedList(ctx, r, nsName, "NetworkPolicy", &networkingv1.NetworkPolicyList{},
		func(l *networkingv1.NetworkPolicyList) []networkingv1.NetworkPolicy { return l.Items }, opts, patchFn); err != nil {
		return err
	}
	if err := rebalanceTypedList(ctx, r, nsName, "ResourceQuota", &corev1.ResourceQuotaList{},
		func(l *corev1.ResourceQuotaList) []corev1.ResourceQuota { return l.Items }, opts, patchFn); err != nil {
		return err
	}
	if err := rebalanceTypedList(ctx, r, nsName, "LimitRange", &corev1.LimitRangeList{},
		func(l *corev1.LimitRangeList) []corev1.LimitRange { return l.Items }, opts, patchFn); err != nil {
		return err
	}
	if err := rebalanceTypedList(ctx, r, nsName, "RoleBinding", &rbacv1.RoleBindingList{},
		func(l *rbacv1.RoleBindingList) []rbacv1.RoleBinding { return l.Items }, opts, patchFn); err != nil {
		return err
	}
	if err := rebalanceTypedList(ctx, r, nsName, "ConfigMap", &corev1.ConfigMapList{},
		func(l *corev1.ConfigMapList) []corev1.ConfigMap { return l.Items }, opts, patchFn); err != nil {
		return err
	}
	return rebalanceTypedList(ctx, r, nsName, "Secret", &corev1.SecretList{},
		func(l *corev1.SecretList) []corev1.Secret { return l.Items }, opts, patchFn)
}

func (s ShardRebalancer) rebalanceUnstructuredNamespaceChildren(
	ctx context.Context,
	r client.Reader,
	nsName string,
	matchManaged client.MatchingLabels,
	patchFn func(client.Object) error,
) error {
	inNS := client.InNamespace(nsName)
	log := logf.FromContext(ctx).WithName("shard-rebalancer")
	gvks := make([]schema.GroupVersionKind, 0, 4)
	if s.integrationEnabled("cilium") {
		gvks = append(gvks, cilium.NetworkPolicyGVK)
	}
	if s.integrationEnabled("multus") {
		gvks = append(gvks, multus.MultiNetworkPolicyGVK)
	}
	if s.integrationEnabled("gatewayapi") {
		gvks = append(gvks, gateway.ReferenceGrantGVK)
	}
	if !s.KueueDisabled {
		gvks = append(gvks, kueue.LocalQueueGVK)
	}
	for _, gvk := range gvks {
		ul := &unstructured.UnstructuredList{}
		ul.SetGroupVersionKind(gvk.GroupVersion().WithKind(gvk.Kind + "List"))
		if err := r.List(ctx, ul, inNS, matchManaged); err != nil {
			if isOptionalRebalanceListSkipErr(err) {
				if apierrors.IsForbidden(err) {
					log.V(1).Info("Skipping optional resource shard rebalance without RBAC permission",
						"namespace", nsName, "kind", gvk.Kind, "group", gvk.Group)
				}
				continue
			}
			return err
		}
		for i := range ul.Items {
			if err := patchFn(&ul.Items[i]); err != nil {
				return err
			}
		}
	}
	return nil
}
