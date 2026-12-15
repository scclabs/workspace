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
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestBuildCiliumNetworkPolicyDefaultsBlockRFC1918CGNATPortsAndKubeAPIServer(t *testing.T) {
	cfg, err := platform.Parse(nil)
	if err != nil {
		t.Fatalf("Parse(nil): %v", err)
	}
	net := v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowAll}
	cnp := buildCiliumNetworkPolicyWithProfiles(net, cfg, "team-a", nil, "team-a", nil, nil)

	egress, _, _ := unstructured.NestedSlice(cnp.Object, "spec", "egress")
	rawEgress, _ := json.Marshal(egress)
	if strings.Contains(string(rawEgress), "kube-apiserver") {
		t.Fatalf("expected default AllowAll Cilium egress NOT to allow kube-apiserver, got %s", rawEgress)
	}
	if !strings.Contains(string(rawEgress), `"world"`) {
		t.Fatalf("expected AllowAll Cilium egress to allow world, got %s", rawEgress)
	}

	egressDeny, found, _ := unstructured.NestedSlice(cnp.Object, "spec", "egressDeny")
	if !found || len(egressDeny) == 0 {
		t.Fatalf("expected non-empty egressDeny in default CiliumNetworkPolicy")
	}

	seenFullPort := map[string]bool{}
	seenCGNATPortRule := false
	seenAliyunIMDS := false
	for _, rawRule := range egressDeny {
		rule, _ := rawRule.(map[string]any)
		if cidrSet, ok := rule["toCIDRSet"].([]any); ok && len(cidrSet) == 1 {
			entry, _ := cidrSet[0].(map[string]any)
			cidr, _ := entry["cidr"].(string)
			_, hasPorts := rule["toPorts"]
			if !hasPorts {
				seenFullPort[cidr] = true
			} else if cidr == "100.64.0.0/10" {
				rawPorts, _ := json.Marshal(rule["toPorts"])
				for _, p := range []string{`"22"`, `"23"`, `"10250"`, `"10255"`} {
					if !strings.Contains(string(rawPorts), p) {
						t.Fatalf("100.64.0.0/10 deny rule missing expected port %s: %s", p, rawPorts)
					}
				}
				for _, allowed := range []string{`"2379"`, `"3389"`, `"8080"`, `"30000"`} {
					if strings.Contains(string(rawPorts), allowed) {
						t.Fatalf("100.64.0.0/10 deny rule unexpectedly blocked service port %s: %s", allowed, rawPorts)
					}
				}
				seenCGNATPortRule = true
			}
		}
		if toCIDR, ok := rule["toCIDR"].([]any); ok {
			for _, c := range toCIDR {
				if c == "100.100.100.200/32" {
					seenAliyunIMDS = true
				}
			}
		}
	}
	for _, want := range []string{"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7"} {
		if !seenFullPort[want] {
			t.Fatalf("missing full-port intranet egressDeny for %s; got %+v", want, seenFullPort)
		}
	}
	if !seenCGNATPortRule {
		t.Fatalf("missing port-scoped egressDeny for 100.64.0.0/10")
	}
	if !seenAliyunIMDS {
		t.Fatalf("missing full-port egressDeny for 100.100.100.200/32")
	}
}

func TestBuildCiliumNetworkPolicyAllowKubeAPIServerToggle(t *testing.T) {
	defaultOff, err := platform.Parse(nil)
	if err != nil {
		t.Fatal(err)
	}
	defaultOn, err := platform.Parse([]byte("network:\n  defaultAllowKubeAPIServer: true\n"))
	if err != nil {
		t.Fatal(err)
	}

	hasKubeAPIServerEgress := func(cnp *unstructured.Unstructured) bool {
		egress, _, _ := unstructured.NestedSlice(cnp.Object, "spec", "egress")
		raw, _ := json.Marshal(egress)
		return strings.Contains(string(raw), `"kube-apiserver"`)
	}

	cases := []struct {
		name string
		cfg  *platform.Config
		net  v1.WorkspaceNetworkSpec
		want bool
	}{
		{
			name: "default AllowAll blocks kube-apiserver",
			cfg:  defaultOff,
			net:  v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowAll},
			want: false,
		},
		{
			name: "workspace opt-in AllowAll allows kube-apiserver",
			cfg:  defaultOff,
			net:  v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowAll, AllowKubeAPIServer: new(true)},
			want: true,
		},
		{
			name: "workspace opt-in Allowlist allows kube-apiserver",
			cfg:  defaultOff,
			net:  v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowlist, AllowKubeAPIServer: new(true)},
			want: true,
		},
		{
			name: "platform default on allows kube-apiserver",
			cfg:  defaultOn,
			net:  v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowAll},
			want: true,
		},
		{
			name: "workspace explicit false overrides platform default on",
			cfg:  defaultOn,
			net:  v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowAll, AllowKubeAPIServer: new(false)},
			want: false,
		},
		{
			name: "DenyAll never allows kube-apiserver even with explicit opt-in",
			cfg:  defaultOn,
			net:  v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeDenyAll, AllowKubeAPIServer: new(true)},
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cnp := buildCiliumNetworkPolicyWithProfiles(tc.net, tc.cfg, "team-a", nil, "team-a", nil, nil)
			if got := hasKubeAPIServerEgress(cnp); got != tc.want {
				t.Fatalf("hasKubeAPIServerEgress = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestBuildCiliumEgressDenyAutoExceptsPlatformTrustedCIDRsOnly(t *testing.T) {
	cfg, err := platform.Parse([]byte(`
ingress:
  domain: apps.example.com
  port: 7443
  cidrs:
    - 10.243.147.246/32
network:
  allowedEgressCIDRs:
    - 10.20.0.0/16
    - 100.64.1.10/32
  egressProfiles:
    corp-proxy:
      cidrs:
        - 10.20.30.40/32
        - 10.30.40.50/32
      ports: [3128]
    unused-profile:
      cidrs:
        - 10.88.0.1/32
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}

	// Allowlist workspace referencing corp-proxy and attempting tenant RFC1918 bypass 10.99.0.0/16.
	inSpec := v1.WorkspaceNetworkSpec{
		EgressMode:       v1.EgressModeAllowlist,
		EgressProfiles:   []string{"corp-proxy"},
		EgressAllowCIDRs: []string{"10.99.0.0/16", "198.51.100.0/24"},
	}
	profiles := resolveEgressProfiles(inSpec, cfg.Network.EgressProfiles)
	cnp := buildCiliumNetworkPolicyWithProfiles(
		profiles.Network, cfg, "team-a", nil, "team-a", profiles.PortlessProfileCIDRs, profiles.PortScoped,
	)
	applyProfilePortRulesToCilium(cnp, profiles.PortScoped)

	findIntranetExcepts := func(cnp *unstructured.Unstructured, targetCIDR string) []string {
		egressDeny, _, _ := unstructured.NestedSlice(cnp.Object, "spec", "egressDeny")
		for _, rawRule := range egressDeny {
			rule, _ := rawRule.(map[string]any)
			cidrSet, _ := rule["toCIDRSet"].([]any)
			if len(cidrSet) != 1 {
				continue
			}
			entry, _ := cidrSet[0].(map[string]any)
			if entry["cidr"] != targetCIDR {
				continue
			}
			rawEx, _ := entry["except"].([]any)
			out := make([]string, 0, len(rawEx))
			for _, x := range rawEx {
				if s, ok := x.(string); ok {
					out = append(out, s)
				}
			}
			return out
		}
		return nil
	}

	except10 := findIntranetExcepts(cnp, "10.0.0.0/8")
	// 10.20.0.0/16 (allowedEgressCIDRs), 10.30.40.50/32 (corp-proxy), and 10.243.147.246/32 (ingress.cidrs)
	// must be auto-excepted; 10.20.30.40/32 is already covered by 10.20.0.0/16 so deduplicated cleanly.
	wantExcept10 := []string{"10.20.0.0/16", "10.30.40.50/32", "10.243.147.246/32"}
	if !slices.Equal(except10, wantExcept10) {
		t.Fatalf("10.0.0.0/8 auto-excepts = %v, want %v", except10, wantExcept10)
	}
	// Tenant-supplied 10.99.0.0/16 and unreferenced profile 10.88.0.1/32 must NEVER be auto-excepted.
	for _, forbidden := range []string{"10.99.0.0/16", "10.88.0.1/32"} {
		if slices.Contains(except10, forbidden) {
			t.Fatalf("10.0.0.0/8 except unexpectedly contained %s: %v", forbidden, except10)
		}
	}
	// Port-scoped 100.64.0.0/10 keeps high-risk ports blocked (no auto-except for 100.64.1.10/32).
	if exceptCGNAT := findIntranetExcepts(cnp, "100.64.0.0/10"); len(exceptCGNAT) != 0 {
		t.Fatalf("port-scoped 100.64.0.0/10 should not receive auto-excepts, got %v", exceptCGNAT)
	}

	// SEC-02: Port-scoped targets carved out of intranetCIDRs (corp-proxy:3128 and
	// ingress.cidrs:7443) must have complementary egressDeny rules blocking all non-allowed
	// TCP ports and all UDP ports so neither AllowAll nor Allowlist can reach arbitrary ports.
	rawCNP, _ := json.Marshal(cnp.Object)
	for _, want := range []string{
		`"cidr":"10.30.40.50/32"`,
		`"endPort":3127,"port":"1","protocol":"TCP"`,
		`"endPort":65535,"port":"3129","protocol":"TCP"`,
		`"cidr":"10.243.147.246/32"`,
		`"endPort":7442,"port":"1","protocol":"TCP"`,
		`"endPort":65535,"port":"7444","protocol":"TCP"`,
	} {
		if !strings.Contains(string(rawCNP), want) {
			t.Fatalf("Cilium egressDeny missing SEC-02 port-complement rule %s; got %s", want, rawCNP)
		}
	}

	// DenyAll must NOT auto-except any platform CIDRs.
	denyCNP := buildCiliumNetworkPolicyWithProfiles(
		v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeDenyAll},
		cfg, "team-a", nil, "team-a", profiles.PortlessProfileCIDRs, profiles.PortScoped,
	)
	if exceptDeny := findIntranetExcepts(denyCNP, "10.0.0.0/8"); len(exceptDeny) != 0 {
		t.Fatalf("DenyAll must not auto-except platform CIDRs, got %v", exceptDeny)
	}
}

func TestBuildNetworkPolicyNativeIntranetAndProfileBehavior(t *testing.T) {
	cfg, err := platform.Parse([]byte(`
network:
  nodeIPs:
    - 10.243.144.51
  egressProfiles:
    corp-proxy:
      cidrs:
        - 10.20.30.40/32
      ports: [3128]
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}

	// AllowAll default: NodeIPs TCP 6443 not opened when allowKubeAPIServer is false.
	npDefault := buildNetworkPolicy(
		v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowAll},
		cfg, "team-a", nil, "team-a", false,
	)
	rawDefault, _ := json.Marshal(npDefault.Spec.Egress)
	if strings.Contains(string(rawDefault), "6443") {
		t.Fatalf("native NetworkPolicy AllowAll unexpectedly allowed TCP 6443 when allowKubeAPIServer=false: %s", rawDefault)
	}
	if !strings.Contains(string(rawDefault), "10.0.0.0/8") || strings.Contains(string(rawDefault), "100.64.0.0/10") {
		t.Fatalf("native NetworkPolicy AllowAll except list unexpected: %s", rawDefault)
	}

	// AllowAll with allowKubeAPIServer=true opens NodeIPs TCP 6443/443.
	npAPI := buildNetworkPolicy(
		v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowAll, AllowKubeAPIServer: new(true)},
		cfg, "team-a", nil, "team-a", false,
	)
	rawAPI, _ := json.Marshal(npAPI.Spec.Egress)
	if !strings.Contains(string(rawAPI), "6443") || !strings.Contains(string(rawAPI), "10.243.144.51/32") {
		t.Fatalf("native NetworkPolicy with allowKubeAPIServer=true missing node API rule: %s", rawAPI)
	}

	// Allowlist: Tier-0 corp-proxy (10.20.30.40/32:3128) is preserved while tenant 10.99.0.0/16 is dropped.
	inSpec := v1.WorkspaceNetworkSpec{
		EgressMode:       v1.EgressModeAllowlist,
		EgressProfiles:   []string{"corp-proxy"},
		EgressAllowCIDRs: []string{"10.99.0.0/16", "198.51.100.0/24"},
	}
	profiles := resolveEgressProfiles(inSpec, cfg.Network.EgressProfiles)
	npAllow := buildNetworkPolicy(
		profiles.Network, cfg, "team-a", nil, "team-a", false, profiles.PortlessProfileCIDRs...,
	)
	applyProfilePortRulesToNetworkPolicy(npAllow, profiles.PortScoped, effectiveProfileDenyPrefixes(profiles.Network, cfg))
	rawAllow, _ := json.Marshal(npAllow.Spec.Egress)
	if !strings.Contains(string(rawAllow), "10.20.30.40/32") || !strings.Contains(string(rawAllow), "198.51.100.0/24") {
		t.Fatalf("native Allowlist missing Tier-0 corp-proxy or public CIDR: %s", rawAllow)
	}
	if strings.Contains(string(rawAllow), "10.99.0.0/16") {
		t.Fatalf("native Allowlist failed to strip tenant RFC1918 CIDR 10.99.0.0/16: %s", rawAllow)
	}
}

func TestBuildCiliumEgressDenyEnforcesDenyAllAndAllowlistOverrides(t *testing.T) {
	cfg, err := platform.Parse([]byte(`
network:
  dnsNamespace: kube-system
  allowedEgressNamespaces:
    - shared-svc
  egressProfiles:
    corp-proxy:
      cidrs:
        - 10.20.30.40/32
      ports: [3128]
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}

	// 1. DenyAll must deny IPv4/IPv6 via /1 halves (never /0, which collapses to
	//    reserved:world in IPv4-only Cilium), preserving NodeLocalDNS, kube-apiserver
	//    443/6443 deny, and cross-namespace NotIn deny outside [kube-system, team-a].
	denyCNP := buildCiliumNetworkPolicyWithProfiles(
		v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeDenyAll}, cfg, "team-a", nil, "team-a", nil, nil,
	)
	denyRules, _, _ := unstructured.NestedSlice(denyCNP.Object, "spec", "egressDeny")
	rawDeny, _ := json.Marshal(denyRules)
	for _, want := range []string{
		`"cidr":"0.0.0.0/1"`,
		`"cidr":"128.0.0.0/1","except":["169.254.25.10/32"]`,
		`"cidr":"::/1"`,
		`"cidr":"8000::/1"`,
		`"kube-apiserver"`,
		`{"key":"k8s:io.kubernetes.pod.namespace","operator":"Exists"}`,
		`"operator":"NotIn","values":["kube-system","team-a"]`,
	} {
		if !strings.Contains(string(rawDeny), want) {
			t.Fatalf("DenyAll egressDeny missing %s; got %s", want, rawDeny)
		}
	}
	for _, forbidden := range []string{`"cidr":"0.0.0.0/0"`, `"cidr":"::/0"`} {
		if strings.Contains(string(rawDeny), forbidden) {
			t.Fatalf("DenyAll egressDeny must not emit %s (collapses to reserved:world in Cilium); got %s", forbidden, rawDeny)
		}
	}

	// 2. CIDR-only Allowlist must deny IPv4/IPv6 via /1 halves (except NodeLocalDNS,
	//    Tier-0 profile CIDR, and public tenant CIDR — never tenant RFC1918) plus
	//    unauthorized namespaces, without emitting /0 rules.
	inAllow := v1.WorkspaceNetworkSpec{
		EgressMode:            v1.EgressModeAllowlist,
		EgressProfiles:        []string{"corp-proxy"},
		EgressAllowCIDRs:      []string{"10.99.0.0/16", "198.51.100.0/24", "2001:db8::/32"},
		EgressAllowNamespaces: []string{"peer-ns"},
	}
	profiles := resolveEgressProfiles(inAllow, cfg.Network.EgressProfiles)
	allowCNP := buildCiliumNetworkPolicyWithProfiles(profiles.Network, cfg, "team-a", nil, "team-a", profiles.PortlessProfileCIDRs, profiles.PortScoped)
	allowDeny, _, _ := unstructured.NestedSlice(allowCNP.Object, "spec", "egressDeny")
	rawAllowDeny, _ := json.Marshal(allowDeny)
	for _, want := range []string{
		`"cidr":"0.0.0.0/1","except":["10.20.30.40/32"]`,
		`"cidr":"128.0.0.0/1","except":["198.51.100.0/24","169.254.25.10/32"]`,
		`"cidr":"::/1","except":["2001:db8::/32"]`,
		`"cidr":"8000::/1"`,
		`"operator":"NotIn","values":["kube-system","peer-ns","shared-svc","team-a"]`,
	} {
		if !strings.Contains(string(rawAllowDeny), want) {
			t.Fatalf("CIDR-only Allowlist egressDeny missing %s; got %s", want, rawAllowDeny)
		}
	}
	for _, forbidden := range []string{`"cidr":"0.0.0.0/0"`, `"cidr":"::/0"`, `"10.99.0.0/16"`} {
		if strings.Contains(string(rawAllowDeny), forbidden) {
			t.Fatalf("CIDR-only Allowlist egressDeny must not contain %s: %s", forbidden, rawAllowDeny)
		}
	}

	// 3. FQDN Allowlist must enforce cross-namespace NotIn deny without emitting /1 or /0 deny
	//    (which would override toFQDNs in Cilium).
	fqdnCNP := buildCiliumNetworkPolicyWithProfiles(v1.WorkspaceNetworkSpec{
		EgressMode:         v1.EgressModeAllowlist,
		EgressAllowDomains: []string{"pypi.org"},
	}, cfg, "team-a", nil, "team-a", nil, nil)
	fqdnDeny, _, _ := unstructured.NestedSlice(fqdnCNP.Object, "spec", "egressDeny")
	rawFQDNDeny, _ := json.Marshal(fqdnDeny)
	for _, forbidden := range []string{`"cidr":"0.0.0.0/0"`, `"cidr":"0.0.0.0/1"`, `"cidr":"128.0.0.0/1"`} {
		if strings.Contains(string(rawFQDNDeny), forbidden) {
			t.Fatalf("FQDN Allowlist must not emit %s egressDeny (would block toFQDNs): %s", forbidden, rawFQDNDeny)
		}
	}
	if !strings.Contains(string(rawFQDNDeny), `"operator":"NotIn","values":["kube-system","shared-svc","team-a"]`) {
		t.Fatalf("FQDN Allowlist missing cross-namespace NotIn egressDeny: %s", rawFQDNDeny)
	}
}
