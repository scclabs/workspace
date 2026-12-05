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

import "testing"

func TestParseControllers(t *testing.T) {
	all, err := ParseControllers(DefaultControllersCSV(), false, true)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, name := range allControllerNames {
		if !all[name] {
			t.Errorf("expected controller %q enabled by default", name)
		}
	}

	noRP, err := ParseControllers(DefaultControllersCSV(), false, false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if noRP[NameResourcePool] {
		t.Errorf("expected resourcepool disabled when enableResourcePool=false")
	}
	if !noRP[NameNetwork] || !noRP[NameWorkspace] {
		t.Errorf("expected other controllers enabled: %+v", noRP)
	}

	netOnly, err := ParseControllers("network, quota", true, true)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !netOnly[NameNetwork] || !netOnly[NameQuota] || netOnly[NameWorkspace] || netOnly[NameQueue] || netOnly[NameAccess] {
		t.Errorf("unexpected controller map: %+v", netOnly)
	}

	wsComp, err := ParseControllers("workspace", true, false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !wsComp[NameWorkspace] || !wsComp[NameNetwork] || !wsComp[NameQuota] || !wsComp[NameQueue] || wsComp[NameResourcePool] {
		t.Errorf("workspace composite auto-enables network/quota/queue: %+v", wsComp)
	}

	if _, err := ParseControllers("network,bogus", true, true); err == nil {
		t.Fatalf("expected error on unknown controller")
	}
}
