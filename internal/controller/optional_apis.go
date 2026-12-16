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
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
)

// OptionalAPIDiscovery returns a predicate that reports whether a kind is served by the
// API server behind cfg, using discovery. A discovery error (including NotFound for a
// group that is not installed) is reported as "not served"; reconcilers that depend on
// the kind keep their own RESTMapper-based guards, so a false negative only skips the
// informer and never breaks startup.
func OptionalAPIDiscovery(cfg *rest.Config) (func(schema.GroupVersionKind) bool, error) {
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return func(gvk schema.GroupVersionKind) bool {
		list, err := dc.ServerResourcesForGroupVersion(gvk.GroupVersion().String())
		if err != nil || list == nil {
			return false
		}
		for _, r := range list.APIResources {
			if r.Kind == gvk.Kind {
				return true
			}
		}
		return false
	}, nil
}

// optionalAPIServed applies the optional-API predicate from the input. A nil predicate
// keeps the historical behaviour of registering every integration informer.
func (in ManagerCacheOptionsInput) optionalAPIServed(gvk schema.GroupVersionKind) bool {
	if in.OptionalAPIServed == nil {
		return true
	}
	return in.OptionalAPIServed(gvk)
}
