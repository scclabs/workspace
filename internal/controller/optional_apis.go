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
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/scclabs/workspace/internal/integration/kueue"
)

var optionalAPILog = logf.Log.WithName("optional-apis")

// kueueCoreCacheKinds is the required Kueue v1beta2 API set needed to activate Kueue
// queue/cohort/flavor reconciliation and webhook queue injection (matching `kubectl ws doctor`).
// Optional Kueue CRDs (Topology, WorkloadPriorityClass, Workload) are gated individually so
// clusters installing Kueue without optional/alpha CRDs still activate Kueue support.
var kueueCoreCacheKinds = []schema.GroupVersionKind{
	kueue.LocalQueueGVK,
	kueue.ClusterQueueGVK,
	kueue.CohortGVK,
	kueue.ResourceFlavorGVK,
}

// OptionalAPIDiscovery returns a predicate reporting whether gvk is served by the API server
// behind cfg, determined by discovery, and validates startup connectivity on optional groups.
//
// The predicate memoizes its answer per kind: the first query for a kind decides it for the
// lifetime of the predicate. Startup therefore sees one consistent answer per kind, and the
// cache options, controller reconcilers, and Kueue wiring in cmd/main.go cannot disagree.
//
// Outcomes for a kind that is not served:
//   - NotFound or no-match (the group or kind is not installed): false, silently.
//   - Transport / 5xx / 429 / 403 errors during startup preflight: returned as an error by
//     PreflightOptionalAPIDiscovery so the manager fails fast instead of permanently caching
//     false across the pod lifetime.
var defaultOptionalAPIGroupVersions = []string{
	"cilium.io/v2",
	"k8s.cni.cncf.io/v1beta1",
	"gateway.networking.k8s.io/v1beta1",
	kueue.GroupVersion.String(),
}

func OptionalAPIDiscovery(cfg *rest.Config) (func(schema.GroupVersionKind) bool, error) {
	return OptionalAPIDiscoveryForGroupVersions(cfg, defaultOptionalAPIGroupVersions)
}

// OptionalAPIDiscoveryForGroupVersions probes only the supplied groupVersions
// during startup preflight so webhook-only or modular controller processes avoid
// unnecessary discovery round-trips on disabled optional API groups.
func OptionalAPIDiscoveryForGroupVersions(cfg *rest.Config, groupVersions []string) (func(schema.GroupVersionKind) bool, error) {
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return newOptionalAPIDiscoveryFromClient(dc, groupVersions)
}

func newOptionalAPIDiscoveryFromClient(dc discovery.DiscoveryInterface, groupVersions []string) (func(schema.GroupVersionKind) bool, error) {
	var (
		mu        sync.Mutex
		answers   = map[schema.GroupVersionKind]bool{}
		probedGVs = make(map[string]bool, len(groupVersions))
	)
	for _, gv := range groupVersions {
		if gv == "" || probedGVs[gv] {
			continue
		}
		list, err := dc.ServerResourcesForGroupVersion(gv)
		if err != nil {
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				probedGVs[gv] = true
				continue
			}
			return nil, err
		}
		probedGVs[gv] = true
		if list == nil {
			continue
		}
		parsedGV, parseErr := schema.ParseGroupVersion(gv)
		if parseErr != nil {
			continue
		}
		for _, r := range list.APIResources {
			if r.Kind != "" {
				answers[parsedGV.WithKind(r.Kind)] = true
			}
		}
	}
	return func(gvk schema.GroupVersionKind) bool {
		mu.Lock()
		defer mu.Unlock()
		if served, ok := answers[gvk]; ok {
			return served
		}
		if probedGVs[gvk.GroupVersion().String()] {
			answers[gvk] = false
			return false
		}
		served, _ := discoverKindServed(dc, gvk)
		answers[gvk] = served
		return served
	}, nil
}

func discoverKindServed(dc discovery.DiscoveryInterface, gvk schema.GroupVersionKind) (bool, error) {
	gv := gvk.GroupVersion().String()
	list, err := dc.ServerResourcesForGroupVersion(gv)
	if err != nil {
		if !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
			optionalAPILog.Error(err, "Failed to discover optional API kind, treating it as not served until restart",
				"kind", gvk.Kind, "groupVersion", gv)
			return false, err
		}
		return false, nil
	}
	if list == nil {
		return false, nil
	}
	for _, r := range list.APIResources {
		if r.Kind == gvk.Kind {
			return true, nil
		}
	}
	return false, nil
}

// KueueServed reports whether every core Kueue kind (LocalQueue, ClusterQueue, Cohort,
// ResourceFlavor) is served. Optional Kueue CRDs (Topology, WorkloadPriorityClass, Workload)
// are checked individually via served(gvk). A nil predicate reports true, matching optionalAPIServed.
func KueueServed(served func(schema.GroupVersionKind) bool) bool {
	if served == nil {
		return true
	}
	for _, gvk := range kueueCoreCacheKinds {
		if !served(gvk) {
			return false
		}
	}
	return true
}

// optionalAPIServed applies the optional-API predicate from the input. A nil predicate
// keeps the historical behaviour of registering every integration informer.
func (in ManagerCacheOptionsInput) optionalAPIServed(gvk schema.GroupVersionKind) bool {
	if in.OptionalAPIServed == nil {
		return true
	}
	return in.OptionalAPIServed(gvk)
}

func (in ManagerCacheOptionsInput) integrationEnabled(name string) bool {
	if in.EnabledIntegrations == nil {
		return true
	}
	return in.EnabledIntegrations[name]
}

// KueueWorkloadGVK returns the Kueue v1beta2 Workload GroupVersionKind.
func KueueWorkloadGVK() schema.GroupVersionKind {
	return kueue.WorkloadGVK
}

// kueueEnabled reports whether Kueue informers are registered: the EnableKueue flag and the
// core Kueue API set must both be present.
func (in ManagerCacheOptionsInput) kueueEnabled() bool {
	return in.EnableKueue && KueueServed(in.OptionalAPIServed)
}
