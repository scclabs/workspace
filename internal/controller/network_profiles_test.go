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
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/gateway"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestResolveEgressProfilesMergesAndDeduplicates(t *testing.T) {
	cfg := &platform.Config{Network: platform.Network{EgressProfiles: map[string]platform.EgressProfile{
		"pypi":        {Domains: []string{"pypi.org", "files.pythonhosted.org", "pypi.org"}},
		"huggingface": {Domains: []string{"huggingface.co", "pypi.org"}},
		"corp-proxy": {
			CIDRs:     []string{"10.20.30.40/32"},
			Ports:     []int32{3128},
			HTTPProxy: "http://10.20.30.40:3128",
			NoProxy:   ".svc,.cluster.local",
		},
	}}}
	spec := v1.WorkspaceNetworkSpec{
		EgressMode:         v1.EgressModeAllowlist,
		EgressAllowDomains: []string{"internal.example.com", "pypi.org"},
		EgressAllowCIDRs:   []string{"192.0.2.0/24"},
		EgressProfiles:     []string{"pypi", "huggingface", "corp-proxy"},
		InjectProxy:        new(true),
	}

	res := resolveEgressProfiles(spec, cfg.Network.EgressProfiles)
	if len(res.Unknown) != 0 {
		t.Fatalf("unexpected unknown profiles: %v", res.Unknown)
	}
	wantDomains := []string{"files.pythonhosted.org", "huggingface.co", "internal.example.com", "pypi.org"}
	if !slices.Equal(res.Network.EgressAllowDomains, wantDomains) {
		t.Fatalf("merged domains = %v, want %v", res.Network.EgressAllowDomains, wantDomains)
	}
	wantCIDRs := []string{"192.0.2.0/24"}
	if !slices.Equal(res.Network.EgressAllowCIDRs, wantCIDRs) {
		t.Fatalf("merged plain CIDRs = %v, want %v", res.Network.EgressAllowCIDRs, wantCIDRs)
	}
	if len(res.PortScoped) != 1 || res.PortScoped[0].CIDR != "10.20.30.40/32" ||
		!slices.Equal(res.PortScoped[0].Ports, []int32{3128}) {
		t.Fatalf("port-scoped CIDRs = %+v", res.PortScoped)
	}
	if res.ProxyProfile != "corp-proxy" {
		t.Fatalf("proxy resolution = %+v", res)
	}
}

func TestResolveEgressProfilesUnknown(t *testing.T) {
	spec := v1.WorkspaceNetworkSpec{
		EgressProfiles: []string{"missing", "pypi", "missing"},
	}
	res := resolveEgressProfiles(spec, map[string]platform.EgressProfile{"pypi": {Domains: []string{"pypi.org"}}})
	if !slices.Equal(res.Unknown, []string{"missing"}) {
		t.Fatalf("unknown = %v, want [missing]", res.Unknown)
	}
}

func TestResolveEgressProfilesNoProfilesIsNoop(t *testing.T) {
	spec := v1.WorkspaceNetworkSpec{
		EgressAllowDomains: []string{"b.example.com", "a.example.com"},
	}
	res := resolveEgressProfiles(spec, nil)
	if !slices.Equal(res.Network.EgressAllowDomains, spec.EgressAllowDomains) {
		t.Fatalf("domains mutated without profiles: %v", res.Network.EgressAllowDomains)
	}
	if len(res.PortScoped) != 0 || res.ProxyProfile != "" || len(res.Unknown) != 0 {
		t.Fatalf("unexpected resolution without profiles: %+v", res)
	}
}

func TestApplyProfilePortRulesToNetworkPolicy(t *testing.T) {
	np := &networkingv1.NetworkPolicy{}
	applyProfilePortRulesToNetworkPolicy(np, []profilePortCIDR{{CIDR: "10.20.30.40/32", Ports: []int32{3128}}}, nil)
	if len(np.Spec.Egress) != 1 {
		t.Fatalf("expected one port-scoped egress rule, got %+v", np.Spec.Egress)
	}
	rule := np.Spec.Egress[0]
	if rule.To[0].IPBlock == nil || rule.To[0].IPBlock.CIDR != "10.20.30.40/32" {
		t.Fatalf("unexpected peer: %+v", rule.To)
	}
	if len(rule.Ports) != 1 || rule.Ports[0].Port == nil || rule.Ports[0].Port.IntValue() != 3128 ||
		rule.Ports[0].Protocol == nil || *rule.Ports[0].Protocol != corev1.ProtocolTCP {
		t.Fatalf("unexpected ports: %+v", rule.Ports)
	}
}

func TestDesiredReferenceGrant(t *testing.T) {
	cfg := &platform.Config{
		Gateway:      platform.Gateway{Name: "platform-gw", Namespace: "gateway-system"},
		Integrations: platform.IntegrationsConfig{GatewayAPI: true},
	}
	if !gatewayReferenceGrantEnabled(cfg) {
		t.Fatal("expected ReferenceGrant enabled with gatewayAPI + gateway namespace")
	}
	grant := desiredReferenceGrant("team-a", cfg, ownerLabels(naming.OwnerKindWorkspace))
	if grant.GroupVersionKind() != gateway.ReferenceGrantGVK {
		t.Fatalf("gvk = %v", grant.GroupVersionKind())
	}
	if grant.GetName() != referenceGrantName || grant.GetNamespace() != "team-a" {
		t.Fatalf("grant identity = %s/%s", grant.GetNamespace(), grant.GetName())
	}
	from, _, _ := unstructured.NestedSlice(grant.Object, "spec", "from")
	if len(from) != 2 {
		t.Fatalf("from = %v", from)
	}
	if gw, _ := from[0].(map[string]any)["namespace"].(string); gw != "gateway-system" {
		t.Fatalf("from namespace = %q", gw)
	}
	to, _, _ := unstructured.NestedSlice(grant.Object, "spec", "to")
	if len(to) != 1 {
		t.Fatalf("expected Service-only ReferenceGrant without inference integration, got %v", to)
	}

	withInference := &platform.Config{
		Gateway:      cfg.Gateway,
		Integrations: platform.IntegrationsConfig{GatewayAPI: true, Inference: true},
	}
	inferGrant := desiredReferenceGrant("team-a", withInference, ownerLabels(naming.OwnerKindWorkspace))
	inferTo, _, _ := unstructured.NestedSlice(inferGrant.Object, "spec", "to")
	if len(inferTo) != 2 {
		t.Fatalf("expected Service + InferencePool in ReferenceGrant with inference integration, got %v", inferTo)
	}
	if poolKind, _ := inferTo[1].(map[string]any)["kind"].(string); poolKind != "InferencePool" {
		t.Fatalf("expected second target kind InferencePool, got %v", inferTo[1])
	}

	gwAllowPool := cfg.Gateway
	gwAllowPool.AllowInferencePool = true
	withAllowPool := &platform.Config{
		Gateway:      gwAllowPool,
		Integrations: platform.IntegrationsConfig{GatewayAPI: true, Inference: false},
	}
	allowPoolGrant := desiredReferenceGrant("team-a", withAllowPool, ownerLabels(naming.OwnerKindWorkspace))
	allowPoolTo, _, _ := unstructured.NestedSlice(allowPoolGrant.Object, "spec", "to")
	if len(allowPoolTo) != 2 {
		t.Fatalf("expected Service + InferencePool in ReferenceGrant with gateway.allowInferencePool=true, got %v", allowPoolTo)
	}

	disabled := &platform.Config{
		Gateway:      cfg.Gateway,
		Integrations: platform.IntegrationsConfig{GatewayAPI: false},
	}
	if gatewayReferenceGrantEnabled(disabled) {
		t.Fatal("expected ReferenceGrant disabled without integrations.gatewayAPI")
	}
	noNS := &platform.Config{
		Gateway:      platform.Gateway{Name: "platform-gw"},
		Integrations: platform.IntegrationsConfig{GatewayAPI: true},
	}
	if gatewayReferenceGrantEnabled(noNS) {
		t.Fatal("expected ReferenceGrant disabled without platform gateway namespace")
	}
}
