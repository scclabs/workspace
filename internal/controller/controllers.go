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
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/cilium"
	"github.com/scclabs/workspace/internal/integration/gateway"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/integration/multus"
	"github.com/scclabs/workspace/pkg/naming"
)

// Controller module names accepted by --controllers.
const (
	NameWorkspace    = "workspace"
	NameResourcePool = "resourcepool"
	NameNetwork      = "network"
	NameQuota        = "quota"
	NameQueue        = "queue"
	NameSync         = "sync"

	// MetricsCardinalityFull exports all per-family workspace/queue gauges.
	MetricsCardinalityFull = "full"
	// MetricsCardinalityCompact suppresses high-cardinality per-family gauges.
	MetricsCardinalityCompact = "compact"
	// MetricsCardinalitySummary exports cluster-level counts plus unhealthy/expired exceptions only.
	MetricsCardinalitySummary = "summary"

	// Operating modes accepted by --mode.
	ModeAll            = "all"
	ModeController     = "controller"
	ModeGlobal         = "global"
	ModeWorkspaceShard = "workspace-shard"
	ModeWebhook        = "webhook"
)

var allControllerNames = []string{
	NameWorkspace,
	NameResourcePool,
	NameNetwork,
	NameQuota,
	NameQueue,
	NameSync,
}

// DefaultControllersCSV returns all supported controller module names joined by commas.
func DefaultControllersCSV() string {
	return strings.Join(allControllerNames, ",")
}

// ParseMetricsCardinality validates the --metrics-cardinality flag value and
// returns the canonical cardinality mode (full, compact, or summary).
func ParseMetricsCardinality(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", MetricsCardinalityCompact:
		return MetricsCardinalityCompact, nil
	case MetricsCardinalityFull:
		return MetricsCardinalityFull, nil
	case MetricsCardinalitySummary:
		return MetricsCardinalitySummary, nil
	default:
		return "", fmt.Errorf(
			"unknown metrics cardinality %q (valid: %s, %s, %s)",
			raw, MetricsCardinalityFull, MetricsCardinalityCompact, MetricsCardinalitySummary,
		)
	}
}

// ParseControllers parses a comma-separated --controllers flag value.
// When flagSet is false, all controllers are enabled and enableResourcePool
// controls whether "resourcepool" is active for backward compatibility.
func ParseControllers(raw string, flagSet, enableResourcePool bool) (map[string]bool, error) {
	valid := make(map[string]struct{}, len(allControllerNames))
	for _, n := range allControllerNames {
		valid[n] = struct{}{}
	}
	enabled := make(map[string]bool, len(allControllerNames))
	if !flagSet {
		for _, n := range allControllerNames {
			enabled[n] = true
		}
		if !enableResourcePool {
			enabled[NameResourcePool] = false
		}
		return enabled, nil
	}
	for part := range strings.SplitSeq(raw, ",") {
		name := strings.ToLower(strings.TrimSpace(part))
		if name == "" {
			continue
		}
		if _, ok := valid[name]; !ok {
			return nil, fmt.Errorf("unknown controller %q (valid: %s)", name, DefaultControllersCSV())
		}
		enabled[name] = true
	}
	if !enableResourcePool {
		enabled[NameResourcePool] = false
	}
	// network, quota, and queue are in-process stages of WorkspaceReconciler;
	// enabling any stage automatically enables the Workspace controller so it
	// never silently idles (B6).
	if enabled[NameNetwork] || enabled[NameQuota] || enabled[NameQueue] {
		enabled[NameWorkspace] = true
	}
	return enabled, nil
}

func unstructuredCacheKey(gvk schema.GroupVersionKind) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(gvk)
	return u
}

// ManagerCacheOptionsInput configures BuildManagerCacheOptionsForMode for all
// control-plane topologies (all, controller, global, workspace-shard).
type ManagerCacheOptionsInput struct {
	Mode               string
	EnabledControllers map[string]bool
	EnableKueue        bool
	// ClusterSecretCache enables the cluster-wide Secret informer (AllNamespaces with
	// managed-by/shard label selector). Disabled on default/HA installs without shared
	// Secret sync, Harbor registry, or in-process webhook so minimal RBAC never hits 403 (BUG-01).
	ClusterSecretCache bool
	// EnabledIntegrations holds lowercase integration names enabled via --enabled-integrations
	// (e.g. cilium, multus, gatewayapi). When nil (unit tests), all integrations are assumed enabled.
	EnabledIntegrations map[string]bool
	// OptionalAPIServed reports whether an optional integration kind (Cilium, Gateway API,
	// Multus MultiNetworkPolicy, Kueue) is served by the API server. controller-runtime
	// fails manager creation on a kind it cannot map, so kinds that are not served must not
	// get an informer. nil means "assume served" (used by unit tests that inspect options).
	OptionalAPIServed func(schema.GroupVersionKind) bool
	PlatformNamespace string
	ManagersNamespace string
	AccountsNamespace string
	ShardID           int
	ShardCount        int
}

// BuildManagerCacheOptionsForMode builds tailored controller-runtime cache options
// for each operating mode:
//   - global: cluster-wide ResourcePool/Cohort/Node/Pod/Workload controllers only
//     (zero tenant Secret/NetworkPolicy/Quota/RoleBinding/LocalQueue caches).
//   - workspace-shard: strictly 1/S shard-filtered tenant caches for ALL shards
//     including Shard 0, zero Node/Pod informers (reads HardwareCatalog ConfigMap).
//   - all / controller: combined single-process topology; non-zero shards apply
//     1/S tenant filtering across Workspace, Namespace, ConfigMap, Secret, and child
//     objects with zero Node/Pod informers.
func BuildManagerCacheOptionsForMode(in ManagerCacheOptionsInput) cache.Options {
	shardID, shardCount := in.ShardID, in.ShardCount
	if shardCount <= 0 {
		shardCount = 1
	}
	validShard := ValidateShardConfig(shardID, shardCount) == nil
	isGlobalMode := in.Mode == ModeGlobal
	isWorkspaceShardMode := in.Mode == ModeWorkspaceShard
	shardFilterAllTenants := shardCount > 1 && validShard && (isWorkspaceShardMode || shardID > 0)

	managedSelector := labels.SelectorFromSet(labels.Set{naming.LabelManagedBy: naming.ManagedBy})
	tenantManagedSelector := managedSelector
	if shardFilterAllTenants {
		tenantManagedSelector = labels.SelectorFromSet(labels.Set{
			naming.LabelManagedBy: naming.ManagedBy,
			naming.LabelShard:     strconv.Itoa(shardID),
		})
	}
	tenantManaged := cache.ByObject{Label: tenantManagedSelector}
	stripStatus := StripUnstructuredStatusTransform()
	stripNS := StripNamespaceCacheTransform()

	byObject := map[client.Object]cache.ByObject{}

	if isGlobalMode {
		return buildGlobalManagerCacheOptions(in, managedSelector, stripStatus, stripNS)
	}

	// Cache all ConfigMaps in platformNamespace (platform config, hardware catalog,
	// shared sources) and shard-filtered managed ConfigMaps across tenant namespaces.
	cmNamespaces := map[string]cache.Config{
		cache.AllNamespaces: {LabelSelector: tenantManagedSelector},
	}
	if in.PlatformNamespace != "" {
		cmNamespaces[in.PlatformNamespace] = cache.Config{}
	}
	byObject[&corev1.ConfigMap{}] = cache.ByObject{Namespaces: cmNamespaces}

	if shardFilterAllTenants {
		shardSel := labels.SelectorFromSet(labels.Set{naming.LabelShard: strconv.Itoa(shardID)})
		byObject[&v1.Workspace{}] = cache.ByObject{Label: shardSel}
		byObject[&corev1.Namespace{}] = cache.ByObject{Label: shardSel, Transform: stripNS}
	} else {
		byObject[&corev1.Namespace{}] = cache.ByObject{Transform: stripNS}
	}

	if in.EnabledControllers[NameWorkspace] || in.EnabledControllers[NameQuota] {
		byObject[&corev1.ResourceQuota{}] = tenantManaged
		byObject[&corev1.LimitRange{}] = tenantManaged
	}
	if in.EnabledControllers[NameWorkspace] || in.EnabledControllers[NameNetwork] {
		addNetworkCacheOptions(byObject, in, tenantManaged, tenantManagedSelector, stripStatus)
	}
	if in.EnabledControllers[NameWorkspace] || in.EnabledControllers[NameSync] {
		// RoleBindings created by Tier 1 clients (pkg/access, kubectl-ws) or inside
		// standalone access-enabled namespaces may not carry a shard label, so scope
		// the RoleBinding informer by managed-by only (never by shard).
		byObject[&rbacv1.RoleBinding{}] = cache.ByObject{Label: managedSelector}
	}
	if in.EnabledControllers[NameWorkspace] || in.EnabledControllers[NameSync] {
		// BUG-01: Only register the cluster-wide (AllNamespaces) Secret informer when
		// ClusterSecretCache is true (shared Secret sync, Harbor registry, or in-process
		// webhook); otherwise restrict Secret caching strictly to platformNamespace so
		// default/HA minimal RBAC (source-secrets-reader Role) never hits cluster 403.
		secNamespaces := map[string]cache.Config{}
		if in.ClusterSecretCache {
			secNamespaces[cache.AllNamespaces] = cache.Config{LabelSelector: tenantManagedSelector}
		}
		if in.PlatformNamespace != "" {
			secNamespaces[in.PlatformNamespace] = cache.Config{
				LabelSelector: labels.SelectorFromSet(labels.Set{naming.LabelShareable: valueTrue}),
			}
		}
		if len(secNamespaces) > 0 {
			byObject[&corev1.Secret{}] = cache.ByObject{Namespaces: secNamespaces}
		}
	}

	// Cache platform-manager ServiceAccounts, managed tenant ServiceAccounts in
	// accountsNamespace, and only the "default" ServiceAccount across tenant namespaces.
	saNamespaces := map[string]cache.Config{}
	if in.EnabledControllers[NameWorkspace] && in.ManagersNamespace != "" {
		saNamespaces[in.ManagersNamespace] = cache.Config{}
	}
	if in.EnabledControllers[NameWorkspace] && in.AccountsNamespace != "" {
		saNamespaces[in.AccountsNamespace] = cache.Config{LabelSelector: managedSelector}
	}
	if in.EnabledControllers[NameWorkspace] || in.EnabledControllers[NameSync] {
		saNamespaces[cache.AllNamespaces] = cache.Config{
			FieldSelector: fields.OneTermEqualSelector("metadata.name", defaultServiceAccount),
		}
	}
	if len(saNamespaces) > 0 {
		byObject[&corev1.ServiceAccount{}] = cache.ByObject{Namespaces: saNamespaces}
	}

	addKueueAndNodeCacheOptions(byObject, in, managedSelector, tenantManagedSelector, stripStatus, isWorkspaceShardMode, shardFilterAllTenants)

	return cache.Options{
		DefaultTransform: StripManagerObjectTransform(),
		ByObject:         byObject,
	}
}

func addNetworkCacheOptions(
	byObject map[client.Object]cache.ByObject,
	in ManagerCacheOptionsInput,
	tenantManaged cache.ByObject,
	tenantManagedSelector labels.Selector,
	stripStatus func(any) (any, error),
) {
	byObject[&networkingv1.NetworkPolicy{}] = tenantManaged
	// Optional integration CRDs get an informer only when both enabled in RBAC
	// and served by the API server; otherwise manager creation fails with
	// "no matches for kind" or cache sync fails with 403 Forbidden.
	if in.integrationEnabled("cilium") && in.optionalAPIServed(cilium.NetworkPolicyGVK) {
		byObject[unstructuredCacheKey(cilium.NetworkPolicyGVK)] = cache.ByObject{
			Label:     tenantManagedSelector,
			Transform: stripStatus,
		}
	}
	if in.integrationEnabled("multus") && in.optionalAPIServed(multus.MultiNetworkPolicyGVK) {
		byObject[unstructuredCacheKey(multus.MultiNetworkPolicyGVK)] = cache.ByObject{
			Label:     tenantManagedSelector,
			Transform: stripStatus,
		}
	}
	if in.integrationEnabled("gatewayapi") && in.optionalAPIServed(gateway.ReferenceGrantGVK) {
		byObject[unstructuredCacheKey(gateway.ReferenceGrantGVK)] = cache.ByObject{
			Label:     tenantManagedSelector,
			Transform: stripStatus,
		}
	}
}

func addKueueAndNodeCacheOptions(
	byObject map[client.Object]cache.ByObject,
	in ManagerCacheOptionsInput,
	managedSelector, tenantManagedSelector labels.Selector,
	stripStatus func(any) (any, error),
	isWorkspaceShardMode, shardFilterAllTenants bool,
) {
	if in.kueueEnabled() && (in.EnabledControllers[NameQueue] || in.EnabledControllers[NameWorkspace] || in.EnabledControllers[NameResourcePool]) {
		queueTransform := StripQueueCacheTransform()
		byObject[unstructuredCacheKey(kueue.LocalQueueGVK)] = cache.ByObject{
			Label:     tenantManagedSelector,
			Transform: queueTransform,
		}
		byObject[unstructuredCacheKey(kueue.ClusterQueueGVK)] = cache.ByObject{
			Label:     tenantManagedSelector,
			Transform: queueTransform,
		}
		if !isWorkspaceShardMode && !shardFilterAllTenants {
			byObject[unstructuredCacheKey(kueue.CohortGVK)] = cache.ByObject{
				Label:     managedSelector,
				Transform: stripStatus,
			}
			byObject[unstructuredCacheKey(kueue.ResourceFlavorGVK)] = cache.ByObject{
				Label:     managedSelector,
				Transform: stripStatus,
			}
			if in.optionalAPIServed(kueue.TopologyGVK) {
				byObject[unstructuredCacheKey(kueue.TopologyGVK)] = cache.ByObject{
					Label:     managedSelector,
					Transform: stripStatus,
				}
			}
			if in.optionalAPIServed(kueue.WorkloadPriorityClassGVK) {
				byObject[unstructuredCacheKey(kueue.WorkloadPriorityClassGVK)] = cache.ByObject{
					Label:     managedSelector,
					Transform: stripStatus,
				}
			}
			if in.optionalAPIServed(kueue.WorkloadGVK) {
				byObject[unstructuredCacheKey(kueue.WorkloadGVK)] = cache.ByObject{
					Transform: StripKueueWorkloadTransform(),
				}
			}
		}
	}

	// Non-global shards read the compact HardwareCatalog ConfigMap instead of watching Nodes.
	if !isWorkspaceShardMode && !shardFilterAllTenants {
		if in.EnabledControllers[NameResourcePool] {
			byObject[&corev1.Pod{}] = cache.ByObject{
				Field:     fields.ParseSelectorOrDie("status.phase!=Succeeded,status.phase!=Failed"),
				Transform: StripPodCacheTransform(),
			}
			byObject[&corev1.Node{}] = cache.ByObject{
				Transform: StripNodeCacheTransform(),
			}
		} else if in.EnabledControllers[NameQueue] {
			byObject[&corev1.Node{}] = cache.ByObject{
				Transform: StripNodeCacheTransform(),
			}
		}
	}
}

func buildGlobalManagerCacheOptions(
	in ManagerCacheOptionsInput,
	managedSelector labels.Selector,
	stripStatus, stripNS func(any) (any, error),
) cache.Options {
	byObject := map[client.Object]cache.ByObject{}
	if in.PlatformNamespace != "" {
		byObject[&corev1.ConfigMap{}] = cache.ByObject{
			Namespaces: map[string]cache.Config{in.PlatformNamespace: {}},
		}
	}
	byObject[&corev1.Namespace{}] = cache.ByObject{Transform: stripNS}
	byObject[&corev1.Node{}] = cache.ByObject{Transform: StripNodeCacheTransform()}
	if in.EnabledControllers[NameResourcePool] {
		byObject[&corev1.Pod{}] = cache.ByObject{
			Field:     fields.ParseSelectorOrDie("status.phase!=Succeeded,status.phase!=Failed"),
			Transform: StripPodCacheTransform(),
		}
	}
	if in.kueueEnabled() {
		queueTransform := StripQueueCacheTransform()
		byObject[unstructuredCacheKey(kueue.ClusterQueueGVK)] = cache.ByObject{
			Label:     managedSelector,
			Transform: queueTransform,
		}
		byObject[unstructuredCacheKey(kueue.CohortGVK)] = cache.ByObject{
			Label:     managedSelector,
			Transform: stripStatus,
		}
		byObject[unstructuredCacheKey(kueue.ResourceFlavorGVK)] = cache.ByObject{
			Label:     managedSelector,
			Transform: stripStatus,
		}
		if in.optionalAPIServed(kueue.TopologyGVK) {
			byObject[unstructuredCacheKey(kueue.TopologyGVK)] = cache.ByObject{
				Label:     managedSelector,
				Transform: stripStatus,
			}
		}
		if in.optionalAPIServed(kueue.WorkloadPriorityClassGVK) {
			byObject[unstructuredCacheKey(kueue.WorkloadPriorityClassGVK)] = cache.ByObject{
				Label:     managedSelector,
				Transform: stripStatus,
			}
		}
		if in.optionalAPIServed(kueue.WorkloadGVK) {
			byObject[unstructuredCacheKey(kueue.WorkloadGVK)] = cache.ByObject{
				Transform: StripKueueWorkloadTransform(),
			}
		}
	}
	return cache.Options{
		DefaultTransform: StripManagerObjectTransform(),
		ByObject:         byObject,
	}
}

// BuildWebhookCacheOptions constructs lightweight, fail-closed cache options for
// dedicated --mode=webhook deployments. ReaderFailOnMissingInformer prevents the
// admission hot path from lazily starting cluster-wide Secret/ReplicaSet informers
// while explicitly pre-caching every catalog/policy object required during admission.
func BuildWebhookCacheOptions(platformNamespace string) cache.Options {
	managedSelector := labels.SelectorFromSet(labels.Set{naming.LabelManagedBy: naming.ManagedBy})
	byObject := map[client.Object]cache.ByObject{
		&corev1.Namespace{}:             {Transform: StripNamespaceCacheTransform()},
		&v1.Workspace{}:                 {},
		&v1.WorkspaceTemplate{}:         {},
		&v1.InstanceType{}:              {},
		&schedulingv1.PriorityClass{}:   {},
		&storagev1.StorageClass{}:       {},
		&corev1.ResourceQuota{}:         {Label: managedSelector},
		&corev1.PersistentVolumeClaim{}: {Transform: StripPVCCacheTransform()},
	}
	if platformNamespace != "" {
		byObject[&corev1.ConfigMap{}] = cache.ByObject{
			Namespaces: map[string]cache.Config{platformNamespace: {}},
		}
	}
	return cache.Options{
		DefaultTransform:            StripManagerObjectTransform(),
		ByObject:                    byObject,
		ReaderFailOnMissingInformer: true,
	}
}

// WebhookPrewarmObjects returns the catalog and policy object types whose
// informers must be registered up front in --mode=webhook before mgr.Start.
// Because BuildWebhookCacheOptions enables ReaderFailOnMissingInformer=true and
// dedicated webhook deployments register no controllers, failing to pre-register
// these informers causes every admission read to fail with ErrResourceNotCached.
//
// Every object returned here has guaranteed read-only RBAC in webhook-rbac.yaml.
// PersistentVolumeClaim is intentionally excluded because PVC RBAC is opt-in for
// CSI config masks and PodMutator reads PVCs via its uncached API client + SIEVE cache.
func WebhookPrewarmObjects(platformNamespace string) []client.Object {
	objs := []client.Object{
		&corev1.Namespace{},
		&v1.Workspace{},
		&v1.WorkspaceTemplate{},
		&v1.InstanceType{},
		&schedulingv1.PriorityClass{},
		&storagev1.StorageClass{},
		&corev1.ResourceQuota{},
	}
	if platformNamespace != "" {
		objs = append(objs, &corev1.ConfigMap{})
	}
	return objs
}

// PrewarmWebhookCache registers the bounded catalog/policy informers required
// by --mode=webhook without blocking on initial sync (cacheSyncTracker waits
// for all registered informers to sync before marking /readyz healthy).
func PrewarmWebhookCache(ctx context.Context, c cache.Cache, platformNamespace string) error {
	for _, obj := range WebhookPrewarmObjects(platformNamespace) {
		if _, err := c.GetInformer(ctx, obj, cache.BlockUntilSynced(false)); err != nil {
			return fmt.Errorf("register webhook informer for %T: %w", obj, err)
		}
	}
	return nil
}
