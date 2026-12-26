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
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"regexp"
	"strconv"
	"strings"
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

func TestKubebuilderValidationMarkersAndPatterns(t *testing.T) {
	fset := token.NewFileSet()
	var fieldComments = map[string][]string{}
	var typeComments = map[string][]string{}

	for _, filename := range []string{"workspace_types.go", "instancetype_types.go"} {
		fileAST, err := parser.ParseFile(fset, filename, nil, parser.ParseComments)
		if err != nil {
			t.Fatalf("parse %s: %v", filename, err)
		}
		// Ensure every quoted kubebuilder marker string unquotes cleanly for controller-gen.
		for _, cg := range fileAST.Comments {
			for _, c := range cg.List {
				line := strings.TrimSpace(strings.TrimPrefix(c.Text, "//"))
				if !strings.HasPrefix(line, "+kubebuilder:validation:") {
					continue
				}
				rest := line
				for len(rest) > 0 {
					_, afterEq, ok := strings.Cut(rest, "=")
					if !ok {
						break
					}
					if strings.HasPrefix(afterEq, "\"") {
						q, err := strconv.QuotedPrefix(afterEq)
						if err != nil {
							t.Fatalf("%s invalid quoted marker %q: %v", filename, line, err)
						}
						if _, err := strconv.Unquote(q); err != nil {
							t.Fatalf("%s invalid quoted marker %q: %v", filename, line, err)
						}
						rest = afterEq[len(q):]
						continue
					}
					_, next, hasComma := strings.Cut(afterEq, ",")
					if !hasComma {
						break
					}
					rest = next
				}
			}
		}
		for _, decl := range fileAST.Decls {
			gd, ok := decl.(*ast.GenDecl)
			if !ok || gd.Tok != token.TYPE {
				continue
			}
			for _, spec := range gd.Specs {
				ts, ok := spec.(*ast.TypeSpec)
				if !ok {
					continue
				}
				docGroup := ts.Doc
				if docGroup == nil {
					docGroup = gd.Doc
				}
				if docGroup != nil {
					for _, c := range docGroup.List {
						typeComments[ts.Name.Name] = append(typeComments[ts.Name.Name], strings.TrimSpace(strings.TrimPrefix(c.Text, "//")))
					}
				}
				st, ok := ts.Type.(*ast.StructType)
				if !ok {
					continue
				}
				for _, fld := range st.Fields.List {
					if fld.Doc == nil || len(fld.Names) == 0 {
						continue
					}
					key := ts.Name.Name + "." + fld.Names[0].Name
					for _, c := range fld.Doc.List {
						fieldComments[key] = append(fieldComments[key], strings.TrimSpace(strings.TrimPrefix(c.Text, "//")))
					}
				}
			}
		}
	}

	extractPattern := func(key string) *regexp.Regexp {
		t.Helper()
		for _, line := range fieldComments[key] {
			if raw, ok := strings.CutPrefix(line, "+kubebuilder:validation:items:Pattern="); ok {
				unquoted, err := strconv.Unquote(raw)
				if err != nil {
					t.Fatalf("unquote pattern on %s: %v", key, err)
				}
				re, err := regexp.Compile(unquoted)
				if err != nil {
					t.Fatalf("compile pattern %q on %s: %v", unquoted, key, err)
				}
				return re
			}
		}
		t.Fatalf("missing items:Pattern marker on %s (comments=%v)", key, fieldComments[key])
		return nil
	}

	hasMarker := func(lines []string, substr string) bool {
		for _, l := range lines {
			if strings.Contains(l, substr) {
				return true
			}
		}
		return false
	}

	for _, nsField := range []string{"WorkspaceNetworkSpec.IngressAllowNamespaces", "WorkspaceNetworkSpec.EgressAllowNamespaces"} {
		if !hasMarker(fieldComments[nsField], "+kubebuilder:validation:MaxItems=256") ||
			!hasMarker(fieldComments[nsField], "+kubebuilder:validation:items:MaxLength=63") {
			t.Fatalf("%s missing MaxItems=256 / items:MaxLength=63: %v", nsField, fieldComments[nsField])
		}
		re := extractPattern(nsField)
		for _, valid := range []string{"a", "team-alpha", "ns-01"} {
			if !re.MatchString(valid) {
				t.Fatalf("%s pattern rejected valid DNS-1123 label %q", nsField, valid)
			}
		}
		for _, invalid := range []string{"", "-leading", "trailing-", "UpperCase", "ns/sub", "has space"} {
			if re.MatchString(invalid) {
				t.Fatalf("%s pattern accepted invalid DNS-1123 label %q", nsField, invalid)
			}
		}
	}

	for _, cidrField := range []string{"WorkspaceNetworkSpec.EgressAllowCIDRs", "WorkspaceNetworkSpec.EgressDenyCIDRs"} {
		if !hasMarker(fieldComments[cidrField], "+kubebuilder:validation:MaxItems=256") ||
			!hasMarker(fieldComments[cidrField], "isCIDR(self)") {
			t.Fatalf("%s missing MaxItems=256 / isCIDR(self) CEL validation: %v", cidrField, fieldComments[cidrField])
		}
	}

	domField := "WorkspaceNetworkSpec.EgressAllowDomains"
	if !hasMarker(fieldComments[domField], "+kubebuilder:validation:MaxItems=256") ||
		!hasMarker(fieldComments[domField], "+kubebuilder:validation:items:MaxLength=253") {
		t.Fatalf("%s missing MaxItems=256 / items:MaxLength=253: %v", domField, fieldComments[domField])
	}
	domRe := extractPattern(domField)
	for _, valid := range []string{"*", "*.example.com", "**.amazonaws.com", "s3-*.amazonaws.com", "api.example.com", "pypi.org"} {
		if !domRe.MatchString(valid) {
			t.Fatalf("EgressAllowDomains pattern rejected valid pattern %q", valid)
		}
	}
	for _, invalid := range []string{"", ".example.com", "example.com.", "example..com", "-bad.com", "bad-.com", "https://example.com", "example.com:443", "foo bar"} {
		if domRe.MatchString(invalid) {
			t.Fatalf("EgressAllowDomains pattern accepted invalid pattern %q", invalid)
		}
	}

	if !hasMarker(typeComments["WorkspaceReservedQuota"], "self.lendingLimitGPUs <= self.gpus") {
		t.Fatalf("WorkspaceReservedQuota missing lendingLimitGPUs <= gpus XValidation: %v", typeComments["WorkspaceReservedQuota"])
	}
	if !hasMarker(typeComments["InstanceTypeSpec"], "self.ephemeralStorage") {
		t.Fatalf("InstanceTypeSpec missing ephemeralStorage > 0 XValidation: %v", typeComments["InstanceTypeSpec"])
	}
	for _, fragment := range []string{"k.contains('/')", "!k.startsWith('kubernetes.io/')", "!k.startsWith('k8s.io/')"} {
		if !hasMarker(typeComments["InstanceTypeRDMASpec"], fragment) {
			t.Fatalf("InstanceTypeRDMASpec missing %q in RDMA resource key rule: %v", fragment, typeComments["InstanceTypeRDMASpec"])
		}
	}
}
