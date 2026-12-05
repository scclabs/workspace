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
	"strings"
)

// Controller module names accepted by --controllers.
const (
	NameWorkspace     = "workspace"
	NameResourcePool  = "resourcepool"
	NameNetwork       = "network"
	NameQuota         = "quota"
	NameQueue         = "queue"
	NameAccess        = "access"
	NameRegistry      = "registry"
	NameObservability = "observability"
)

var allControllerNames = []string{
	NameWorkspace,
	NameResourcePool,
	NameNetwork,
	NameQuota,
	NameQueue,
	NameAccess,
	NameRegistry,
	NameObservability,
}

// DefaultControllersCSV returns all supported controller module names joined by commas.
func DefaultControllersCSV() string {
	return strings.Join(allControllerNames, ",")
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
	if enabled[NameWorkspace] {
		// Workspace is a composite controller delegating network, quota, and queue
		// reconciliation to the corresponding atomic Namespace* controllers.
		enabled[NameNetwork] = true
		enabled[NameQuota] = true
		enabled[NameQueue] = true
	}
	if !enableResourcePool {
		enabled[NameResourcePool] = false
	}
	return enabled, nil
}
