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

// kueueCacheKinds is every Kueue kind the manager cache can register an informer for.
var kueueCacheKinds = []schema.GroupVersionKind{
	kueue.LocalQueueGVK,
	kueue.ClusterQueueGVK,
	kueue.CohortGVK,
	kueue.ResourceFlavorGVK,
	kueue.TopologyGVK,
	kueue.WorkloadPriorityClassGVK,
	kueue.WorkloadGVK,
}

// OptionalAPIDiscovery returns a predicate reporting whether gvk is served by the API server
// behind cfg, determined by discovery.
//
// The predicate memoizes its answer per kind: the first query for a kind decides it for the
// lifetime of the predicate. Startup therefore sees one consistent answer per kind, even if
// the API server blips afterwards, and the cache options and the Kueue wiring in cmd/main.go
// cannot disagree.
//
// Outcomes for a kind that is not served:
//   - NotFound or no-match (the group or kind is not installed): false, silently.
//   - Any other error (timeout, 5xx, 403, ...): false, logged once for that kind at error
//     level. There is no retry, so the kind stays "not served" until the process restarts.
//
// "Not served" does not mean "uncached only". For a kind with no registered informer,
// controller-runtime's informer cache with ReaderFailOnMissingInformer unset (the default;
// BuildManagerCacheOptionsForMode does not set it) starts an informer on the first read. That
// informer is unfiltered and cluster-wide, so the label selector and transform configured for
// the kind are lost. This was checked in controller-runtime v0.25.0 (internal/informers.go,
// Informers.Get). The predicate itself does not guard callers: a caller that uses an optional
// kind must check availability on its own. That was not audited across all call sites.
func OptionalAPIDiscovery(cfg *rest.Config) (func(schema.GroupVersionKind) bool, error) {
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return nil, err
	}
	var (
		mu      sync.Mutex
		answers = map[schema.GroupVersionKind]bool{}
	)
	return func(gvk schema.GroupVersionKind) bool {
		mu.Lock()
		defer mu.Unlock()
		if served, ok := answers[gvk]; ok {
			return served
		}
		served := discoverKindServed(dc, gvk)
		answers[gvk] = served
		return served
	}, nil
}

func discoverKindServed(dc discovery.DiscoveryInterface, gvk schema.GroupVersionKind) bool {
	gv := gvk.GroupVersion().String()
	list, err := dc.ServerResourcesForGroupVersion(gv)
	if err != nil {
		if !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
			optionalAPILog.Error(err, "Failed to discover optional API kind, treating it as not served until restart",
				"kind", gvk.Kind, "groupVersion", gv)
		}
		return false
	}
	if list == nil {
		return false
	}
	for _, r := range list.APIResources {
		if r.Kind == gvk.Kind {
			return true
		}
	}
	return false
}

// KueueServed reports whether every Kueue kind the manager cache uses is served. Kueue is
// all-or-nothing: the cache registers either the whole Kueue set or none of it, so a cluster
// with a partial Kueue install runs without Kueue informers and without Kueue wiring. A nil
// predicate reports true, matching optionalAPIServed.
func KueueServed(served func(schema.GroupVersionKind) bool) bool {
	if served == nil {
		return true
	}
	for _, gvk := range kueueCacheKinds {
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

// kueueEnabled reports whether Kueue informers are registered: the EnableKueue flag and the
// full Kueue API set must both be present.
func (in ManagerCacheOptionsInput) kueueEnabled() bool {
	return in.EnableKueue && KueueServed(in.OptionalAPIServed)
}
