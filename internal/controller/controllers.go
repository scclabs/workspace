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
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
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
// returns whether compact cardinality mode is selected.
func ParseMetricsCardinality(raw string) (compact bool, err error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", MetricsCardinalityFull:
		return false, nil
	case MetricsCardinalityCompact, "low":
		return true, nil
	default:
		return false, fmt.Errorf(
			"unknown metrics cardinality %q (valid: %s, %s)",
			raw, MetricsCardinalityFull, MetricsCardinalityCompact,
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

// BuildManagerCacheOptions constructs the controller-runtime cache options with
// apiserver-side label/field selectors, shard-scoped tenant filtering (when
// shardCount > 1 on non-zero shards), and memory-shrinking object transforms for
// all enabled controllers. Secret .Data is intentionally never stripped so
// platform sharedResources remain intact.
//
// Optional shard arguments are (shardID, shardCount).
func BuildManagerCacheOptions(
	enabledControllers map[string]bool,
	enableKueue bool,
	platformNamespace, managersNamespace string,
	shard ...int,
) cache.Options {
	shardID, shardCount := 0, 1
	if len(shard) >= 2 {
		shardID, shardCount = shard[0], shard[1]
	}
	nonZeroShard := shardCount > 1 && shardID > 0 && ValidateShardConfig(shardID, shardCount) == nil

	managedSelector := labels.SelectorFromSet(labels.Set{naming.LabelManagedBy: naming.ManagedBy})
	tenantManagedSelector := managedSelector
	if nonZeroShard {
		tenantManagedSelector = labels.SelectorFromSet(labels.Set{
			naming.LabelManagedBy: naming.ManagedBy,
			naming.LabelShard:     strconv.Itoa(shardID),
		})
	}
	tenantManaged := cache.ByObject{Label: tenantManagedSelector}
	stripStatus := StripUnstructuredStatusTransform()

	// Cache all ConfigMaps in platformNamespace (platform config + shared sources)
	// and all workspace-managed ConfigMaps across namespaces (shared mirrors + CSI masks)
	// to eliminate uncached API server reads on steady-state reconciles.
	cmNamespaces := map[string]cache.Config{
		cache.AllNamespaces: {LabelSelector: managedSelector},
	}
	if platformNamespace != "" {
		cmNamespaces[platformNamespace] = cache.Config{}
	}
	byObject := map[client.Object]cache.ByObject{
		&corev1.ConfigMap{}: {Namespaces: cmNamespaces},
	}

	if nonZeroShard {
		byObject[&v1.Workspace{}] = cache.ByObject{
			Label: labels.SelectorFromSet(labels.Set{
				naming.LabelShard: strconv.Itoa(shardID),
			}),
		}
	}

	if enabledControllers[NameWorkspace] || enabledControllers[NameQuota] {
		byObject[&corev1.ResourceQuota{}] = tenantManaged
		byObject[&corev1.LimitRange{}] = tenantManaged
	}
	if enabledControllers[NameWorkspace] || enabledControllers[NameNetwork] {
		byObject[&networkingv1.NetworkPolicy{}] = tenantManaged
		byObject[unstructuredCacheKey(cilium.NetworkPolicyGVK)] = cache.ByObject{
			Label:     tenantManagedSelector,
			Transform: stripStatus,
		}
		byObject[unstructuredCacheKey(multus.MultiNetworkPolicyGVK)] = cache.ByObject{
			Label:     tenantManagedSelector,
			Transform: stripStatus,
		}
		byObject[unstructuredCacheKey(gateway.ReferenceGrantGVK)] = cache.ByObject{
			Label:     tenantManagedSelector,
			Transform: stripStatus,
		}
	}
	if enabledControllers[NameWorkspace] {
		byObject[&rbacv1.RoleBinding{}] = tenantManaged
	}
	if enabledControllers[NameWorkspace] || enabledControllers[NameSync] {
		// Keep Secret .Data untouched for platform sharedResources mirroring;
		// platformNamespace source secrets are read via SharedSecretCache without stripping.
		byObject[&corev1.Secret{}] = cache.ByObject{Label: managedSelector}
	}

	// Cache platform-manager ServiceAccounts in managersNamespace and only the
	// "default" ServiceAccount across tenant namespaces so ensureDefaultServiceAccount
	// and imagePullSecrets attachment require zero uncached API reads.
	saNamespaces := map[string]cache.Config{}
	if enabledControllers[NameWorkspace] && managersNamespace != "" {
		saNamespaces[managersNamespace] = cache.Config{}
	}
	if enabledControllers[NameWorkspace] || enabledControllers[NameSync] {
		saNamespaces[cache.AllNamespaces] = cache.Config{
			FieldSelector: fields.OneTermEqualSelector("metadata.name", defaultServiceAccount),
		}
	}
	if len(saNamespaces) > 0 {
		byObject[&corev1.ServiceAccount{}] = cache.ByObject{Namespaces: saNamespaces}
	}

	if enableKueue && (enabledControllers[NameQueue] || enabledControllers[NameWorkspace] || enabledControllers[NameResourcePool]) {
		queueTransform := StripQueueCacheTransform()
		byObject[unstructuredCacheKey(kueue.LocalQueueGVK)] = cache.ByObject{
			Label:     tenantManagedSelector,
			Transform: queueTransform,
		}
		byObject[unstructuredCacheKey(kueue.ClusterQueueGVK)] = cache.ByObject{
			Label:     tenantManagedSelector,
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
		byObject[unstructuredCacheKey(kueue.TopologyGVK)] = cache.ByObject{
			Label:     managedSelector,
			Transform: stripStatus,
		}
		byObject[unstructuredCacheKey(kueue.WorkloadGVK)] = cache.ByObject{
			Transform: StripKueueWorkloadTransform(),
		}
	}

	if enabledControllers[NameResourcePool] {
		if !nonZeroShard {
			byObject[&corev1.Pod{}] = cache.ByObject{
				Field:     fields.ParseSelectorOrDie("status.phase!=Succeeded,status.phase!=Failed"),
				Transform: StripPodCacheTransform(),
			}
		}
		byObject[&corev1.Node{}] = cache.ByObject{
			Transform: StripNodeCacheTransform(),
		}
	} else if enabledControllers[NameQueue] {
		byObject[&corev1.Node{}] = cache.ByObject{
			Transform: StripNodeCacheTransform(),
		}
	}

	return cache.Options{
		DefaultTransform: StripManagerObjectTransform(),
		ByObject:         byObject,
	}
}

// BuildWebhookCacheOptions constructs lightweight cache options for dedicated
// --mode=webhook deployments, avoiding controller-only watches while keeping
// platform ConfigMaps and metadata reads fast and memory-bounded.
func BuildWebhookCacheOptions(platformNamespace string) cache.Options {
	byObject := map[client.Object]cache.ByObject{}
	if platformNamespace != "" {
		byObject[&corev1.ConfigMap{}] = cache.ByObject{
			Namespaces: map[string]cache.Config{platformNamespace: {}},
		}
	}
	return cache.Options{
		DefaultTransform: StripManagerObjectTransform(),
		ByObject:         byObject,
	}
}
