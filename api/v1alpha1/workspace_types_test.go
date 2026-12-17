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

package v1alpha1

import (
	"reflect"
	"testing"
)

// TestEffectiveNetworkNormalizesOmittedSpec pins the nil == {} normalization that both the
// controller and the CLI rely on: an omitted spec.network is reconciled exactly like an empty
// network block, i.e. with the platform-default isolation, never as "no network policy at all".
func TestEffectiveNetworkNormalizesOmittedSpec(t *testing.T) {
	ws := &Workspace{}
	if got := ws.EffectiveNetwork(); !reflect.DeepEqual(got, WorkspaceNetworkSpec{}) {
		t.Fatalf("omitted spec.network = %+v, want empty spec", got)
	}

	var nilWS *Workspace
	if got := nilWS.EffectiveNetwork(); !reflect.DeepEqual(got, WorkspaceNetworkSpec{}) {
		t.Fatalf("nil Workspace = %+v, want empty spec", got)
	}

	empty := &Workspace{Spec: WorkspaceSpec{Network: &WorkspaceNetworkSpec{}}}
	if got := empty.EffectiveNetwork(); !reflect.DeepEqual(got, WorkspaceNetworkSpec{}) {
		t.Fatalf("empty spec.network = %+v, want empty spec", got)
	}
}

// TestIsolatesCrossWorkspaceDefaultsOn keeps the "nil means true" contract for both an omitted
// spec.network and an omitted isolateCrossWorkspace inside an explicit block, while an explicit
// opt-out still wins.
func TestIsolatesCrossWorkspaceDefaultsOn(t *testing.T) {
	if !(&Workspace{}).EffectiveNetwork().IsolatesCrossWorkspace() {
		t.Fatal("omitted spec.network must isolate cross-workspace")
	}
	if !(&WorkspaceNetworkSpec{}).IsolatesCrossWorkspace() {
		t.Fatal("omitted isolateCrossWorkspace must isolate cross-workspace")
	}

	off := false
	explicit := WorkspaceNetworkSpec{IsolateCrossWorkspace: &off}
	if explicit.IsolatesCrossWorkspace() {
		t.Fatal("explicit isolateCrossWorkspace=false must not isolate")
	}
	ws := &Workspace{Spec: WorkspaceSpec{Network: &explicit}}
	if ws.EffectiveNetwork().IsolatesCrossWorkspace() {
		t.Fatal("explicit isolateCrossWorkspace=false must survive EffectiveNetwork")
	}

	on := true
	if !(WorkspaceNetworkSpec{IsolateCrossWorkspace: &on}).IsolatesCrossWorkspace() {
		t.Fatal("explicit isolateCrossWorkspace=true must isolate")
	}
}

// TestEffectiveEgressModeDefaultsToAllowAll covers the default the CLI audit ledger reports.
func TestEffectiveEgressModeDefaultsToAllowAll(t *testing.T) {
	if got := (&Workspace{}).EffectiveNetwork().EffectiveEgressMode(); got != EgressModeAllowAll {
		t.Fatalf("omitted specification egress mode = %q, want AllowAll", got)
	}
	if got := (WorkspaceNetworkSpec{}).EffectiveEgressMode(); got != EgressModeAllowAll {
		t.Fatalf("empty specification egress mode = %q, want AllowAll", got)
	}
	if got := (&Workspace{}).EffectiveNetwork().EffectiveEgressMode(); got != EgressModeAllowAll {
		t.Fatalf("omitted spec.network egress mode = %q, want AllowAll", got)
	}
	denyAll := WorkspaceNetworkSpec{EgressMode: EgressModeDenyAll}
	if got := denyAll.EffectiveEgressMode(); got != EgressModeDenyAll {
		t.Fatalf("explicit egress mode = %q, want DenyAll", got)
	}
}
