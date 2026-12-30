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
	"context"
	"net/netip"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/cilium"
	"github.com/scclabs/workspace/internal/integration/gateway"
	"github.com/scclabs/workspace/internal/integration/multus"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func filterReservedPeerNamespaces(
	in []string, platformNS, accountsNS, managersNS string, cfg *platform.Config,
) []string {
	if len(in) == 0 {
		return nil
	}
	var suffixes, extra []string
	if cfg != nil {
		suffixes = cfg.Security.ExemptNamespaceSuffixes
		extra = cfg.Network.ReservedNamespaces
	}
	out := make([]string, 0, len(in))
	for _, raw := range in {
		ns := strings.TrimSpace(raw)
		if ns == "" {
			continue
		}
		if naming.IsReservedNamespaceWithSuffixes(ns, platformNS, accountsNS, managersNS, suffixes, extra) {
			continue
		}
		if !slices.Contains(out, ns) {
			out = append(out, ns)
		}
	}
	return out
}

func isReservedTenantPeerNS(ns string, cfg *platform.Config) bool {
	var suffixes, extra []string
	if cfg != nil {
		suffixes = cfg.Security.ExemptNamespaceSuffixes
		extra = cfg.Network.ReservedNamespaces
	}
	return naming.IsReservedNamespaceWithSuffixes(
		ns, platform.Namespace(), naming.AccountsNamespace, naming.ManagersNamespace, suffixes, extra,
	)
}

const (
	nodeLocalDNSCIDR                = "169.254.25.10/32"
	annotationMultiNetworkPolicyFor = "k8s.v1.cni.cncf.io/policy-for"
	ciliumPodNamespaceKey           = "k8s:io.kubernetes.pod.namespace"
	keySelectorKey                  = "key"
	keySelectorOperator             = "operator"
	keyEndpointSelector             = "endpointSelector"
	keyEgress                       = "egress"
	keyMatchExpressions             = "matchExpressions"
	keyValues                       = "values"
)

func ownerLabels(kind string) map[string]string {
	return map[string]string{
		naming.LabelManagedBy: naming.ManagedBy,
		naming.LabelOwnerKind: kind,
	}
}

func nsPeer(name string) networkingv1.NetworkPolicyPeer {
	return networkingv1.NetworkPolicyPeer{NamespaceSelector: &metav1.LabelSelector{
		MatchLabels: map[string]string{corev1.LabelMetadataName: name},
	}}
}

func effectiveAllowKubeAPIServer(net v1.WorkspaceNetworkSpec, cfg *platform.Config) bool {
	if net.EffectiveEgressMode() == v1.EgressModeDenyAll {
		return false
	}
	if net.AllowKubeAPIServer != nil {
		return *net.AllowKubeAPIServer
	}
	return cfg != nil && cfg.Network.DefaultAllowKubeAPIServer
}

// effectiveProfileDenyPrefixes extends effectiveDenyPrefixes with cluster Pod/Cluster/
// Service/Node CIDRs (excluding IntranetCIDRs) so Tier-0 platform-owned egressProfiles
// can legitimately reference internal corporate proxies/registries while never punching
// holes into cluster pods, services, nodes, or metadata endpoints.
func effectiveProfileDenyPrefixes(net v1.WorkspaceNetworkSpec, cfg *platform.Config) []netip.Prefix {
	base := effectiveDenyPrefixes(net, cfg)
	if cfg == nil {
		return base
	}
	extraLists := [][]string{
		cfg.Network.ClusterCIDRs,
		cfg.Network.PodCIDRs,
		cfg.Network.ServiceCIDRs,
		cfg.NodeCIDRsV4(),
		cfg.NodeCIDRsV6(),
	}
	out := make([]netip.Prefix, len(base), len(base)+16)
	copy(out, base)
	for _, list := range extraLists {
		for _, raw := range list {
			if p, err := netip.ParsePrefix(strings.TrimSpace(raw)); err == nil {
				if !slices.Contains(out, p) {
					out = append(out, p)
				}
			}
		}
	}
	return out
}

func effectiveDenyPrefixes(net v1.WorkspaceNetworkSpec, cfg *platform.Config) []netip.Prefix {
	if cfg == nil {
		cfg = &platform.Config{}
	}
	base := cfg.DefaultEgressDenyPrefixes()
	if len(net.EgressDenyCIDRs) == 0 {
		return base
	}
	out := make([]netip.Prefix, len(base), len(base)+len(net.EgressDenyCIDRs))
	copy(out, base)
	for _, raw := range net.EgressDenyCIDRs {
		if p, err := netip.ParsePrefix(strings.TrimSpace(raw)); err == nil {
			out = append(out, p)
		}
	}
	return out
}

// effectiveAllowlistDenyPrefixes extends effectiveDenyPrefixes with all
// platform AllowAllExceptCIDRs (intranet, pod, cluster, service) and NodeCIDRs
// so native NetworkPolicy Allowlist & profile port rules can never punch holes
// into cluster/host/private networks (SEC-10).
func effectiveAllowlistDenyPrefixes(net v1.WorkspaceNetworkSpec, cfg *platform.Config) []netip.Prefix {
	base := effectiveDenyPrefixes(net, cfg)
	if cfg == nil {
		return base
	}
	extraLists := [][]string{
		cfg.AllowAllExceptCIDRsV4(),
		cfg.AllowAllExceptCIDRsV6(),
		cfg.NodeCIDRsV4(),
		cfg.NodeCIDRsV6(),
	}
	out := make([]netip.Prefix, len(base), len(base)+16)
	copy(out, base)
	for _, list := range extraLists {
		for _, raw := range list {
			if p, err := netip.ParsePrefix(strings.TrimSpace(raw)); err == nil {
				if !slices.Contains(out, p) {
					out = append(out, p)
				}
			}
		}
	}
	return out
}

func hasIPv6CIDRs(net v1.WorkspaceNetworkSpec, cfg *platform.Config) bool {
	if cfg != nil && cfg.HasIPv6CIDRs() {
		return true
	}
	for _, list := range [][]string{net.EgressDenyCIDRs, net.EgressAllowCIDRs} {
		for _, raw := range list {
			if p, err := netip.ParsePrefix(strings.TrimSpace(raw)); err == nil && p.Addr().Is6() {
				return true
			}
		}
	}
	return false
}

func allowPrefixWithDenies(allowPrefix netip.Prefix, denyPrefixes []netip.Prefix) (networkingv1.IPBlock, bool) {
	var except []string
	for _, denyPrefix := range denyPrefixes {
		if allowPrefix.Addr().Is4() != denyPrefix.Addr().Is4() {
			continue
		}
		if denyPrefix.Contains(allowPrefix.Addr()) && denyPrefix.Bits() <= allowPrefix.Bits() {
			return networkingv1.IPBlock{}, false
		}
		if allowPrefix.Contains(denyPrefix.Addr()) && allowPrefix.Bits() < denyPrefix.Bits() {
			masked := denyPrefix.Masked().String()
			if !slices.Contains(except, masked) {
				except = append(except, masked)
			}
		}
	}
	return networkingv1.IPBlock{CIDR: allowPrefix.Masked().String(), Except: except}, true
}

func allowCIDRWithDenies(allowCIDR string, denyPrefixes []netip.Prefix) (networkingv1.IPBlock, bool) {
	trimmed := strings.TrimSpace(allowCIDR)
	allowPrefix, err := netip.ParsePrefix(trimmed)
	if err != nil {
		return networkingv1.IPBlock{}, false
	}
	return allowPrefixWithDenies(allowPrefix, denyPrefixes)
}

func buildNetworkPolicyDNSRule(cfg *platform.Config) networkingv1.NetworkPolicyEgressRule {
	if cfg == nil {
		cfg = &platform.Config{}
	}
	udp, tcp := corev1.ProtocolUDP, corev1.ProtocolTCP
	dns := intstr.FromInt32(53)
	// Scope DNS egress strictly to NodeLocalDNS (169.254.25.10/32) and the configured DNS namespace;
	// never emit a destination-less port 53 rule that permits arbitrary UDP/TCP tunneling.
	peers := []networkingv1.NetworkPolicyPeer{
		{IPBlock: &networkingv1.IPBlock{CIDR: nodeLocalDNSCIDR}},
	}
	if dnsNS := strings.TrimSpace(cfg.Network.DNSNamespace); dnsNS != "" {
		peers = append(peers, nsPeer(dnsNS))
	}
	return networkingv1.NetworkPolicyEgressRule{
		To:    peers,
		Ports: []networkingv1.NetworkPolicyPort{{Protocol: &udp, Port: &dns}, {Protocol: &tcp, Port: &dns}},
	}
}

func buildNetworkPolicyIngress(
	net v1.WorkspaceNetworkSpec,
	cfg *platform.Config,
	ns, wsName string,
	isolateEastWest, tightenOnly bool,
) ([]networkingv1.PolicyType, []networkingv1.NetworkPolicyIngressRule) {
	if cfg == nil {
		cfg = &platform.Config{}
	}
	if !isolateEastWest {
		if tightenOnly {
			return nil, nil
		}
		return []networkingv1.PolicyType{networkingv1.PolicyTypeIngress}, []networkingv1.NetworkPolicyIngressRule{{}}
	}
	same := networkingv1.NetworkPolicyPeer{PodSelector: &metav1.LabelSelector{}}
	from := []networkingv1.NetworkPolicyPeer{same}
	seenNS := map[string]struct{}{ns: {}}
	addNS := func(n string) {
		n = strings.TrimSpace(n)
		if n == "" {
			return
		}
		if _, ok := seenNS[n]; ok {
			return
		}
		seenNS[n] = struct{}{}
		from = append(from, nsPeer(n))
	}
	for _, n := range cfg.Network.SystemNamespaces {
		addNS(n)
	}
	for _, n := range cfg.Network.EffectiveGlobalIngressNamespaces() {
		addNS(n)
	}
	for _, n := range net.IngressAllowNamespaces {
		if trimmed := strings.TrimSpace(n); trimmed != "" && !isReservedTenantPeerNS(trimmed, cfg) {
			addNS(trimmed)
		}
	}
	if net.GatewayAccessMode == gatewayDedicatedMode {
		// Always scope dedicated gateway ingress to the configured gateway namespace
		// so tenants in other namespaces cannot bypass east-west isolation with forged Pod labels.
		if gwNS := strings.TrimSpace(cfg.Gateway.Namespace); gwNS != "" {
			labelKey, labelVal := cfg.Gateway.EffectiveDedicatedNamespaceLabel(), ns
			if wsName != "" {
				labelKey, labelVal = cfg.Gateway.EffectiveDedicatedWorkspaceLabel(), wsName
			}
			from = append(from, networkingv1.NetworkPolicyPeer{
				NamespaceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{corev1.LabelMetadataName: gwNS},
				},
				PodSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{labelKey: labelVal},
				},
			})
		}
	} else if cfg.Gateway.Enabled() {
		addNS(cfg.Gateway.Namespace)
	}
	return []networkingv1.PolicyType{networkingv1.PolicyTypeIngress}, []networkingv1.NetworkPolicyIngressRule{{From: from}}
}

func buildNetworkPolicyEgress(
	net v1.WorkspaceNetworkSpec,
	cfg *platform.Config,
	ns string,
	mode v1.EgressMode,
	denyPrefixes []netip.Prefix,
	isolateEastWest bool,
	profileCIDRs []string,
) []networkingv1.NetworkPolicyEgressRule {
	if cfg == nil {
		cfg = &platform.Config{}
	}
	same := networkingv1.NetworkPolicyPeer{PodSelector: &metav1.LabelSelector{}}
	egressTo := []networkingv1.NetworkPolicyPeer{same}
	seenNS := map[string]struct{}{ns: {}}
	addEgressNS := func(raw string) {
		n := strings.TrimSpace(raw)
		if n == "" {
			return
		}
		if _, dup := seenNS[n]; dup {
			return
		}
		seenNS[n] = struct{}{}
		egressTo = append(egressTo, nsPeer(n))
	}
	// SEC-10: DenyAll forbids all non-DNS external/platform egress; Allowlist and
	// AllowAll only permit explicitly configured AllowedEgressNamespaces (never
	// ingress-only monitoring/gateway/system namespaces) and subtract private/node
	// CIDRs from allowlist IPBlocks.
	if mode != v1.EgressModeDenyAll {
		for _, allowedNS := range platformEgressAllowedNamespaces(cfg) {
			addEgressNS(allowedNS)
		}
		for _, prefix := range cfg.AllowedEgressPrefixes() {
			if blk, ok := allowPrefixWithDenies(prefix, denyPrefixes); ok {
				egressTo = append(egressTo, networkingv1.NetworkPolicyPeer{IPBlock: &blk})
			}
		}
	}

	switch mode {
	case v1.EgressModeAllowlist:
		allowlistDenies := effectiveAllowlistDenyPrefixes(net, cfg)
		profileDenies := effectiveProfileDenyPrefixes(net, cfg)
		for _, n := range net.EgressAllowNamespaces {
			if trimmed := strings.TrimSpace(n); trimmed != "" && !isReservedTenantPeerNS(trimmed, cfg) {
				addEgressNS(trimmed)
			}
		}
		for _, cidr := range net.EgressAllowCIDRs {
			trimmed := strings.TrimSpace(cidr)
			if trimmed == "" {
				continue
			}
			denies := allowlistDenies
			if slices.Contains(profileCIDRs, trimmed) {
				denies = profileDenies
			}
			if blk, ok := allowCIDRWithDenies(trimmed, denies); ok {
				egressTo = append(egressTo, networkingv1.NetworkPolicyPeer{IPBlock: &blk})
			}
		}
	case v1.EgressModeAllowAll:
		if !isolateEastWest {
			egressTo = append(egressTo, networkingv1.NetworkPolicyPeer{
				NamespaceSelector: &metav1.LabelSelector{},
			})
		} else {
			for _, n := range net.EgressAllowNamespaces {
				if trimmed := strings.TrimSpace(n); trimmed != "" && !isReservedTenantPeerNS(trimmed, cfg) {
					addEgressNS(trimmed)
				}
			}
		}
		v4Except := networkPolicyAllowAllExcept(false, net, cfg)
		if !hasSlashZeroPrefix(v4Except, false) {
			egressTo = append(egressTo, networkingv1.NetworkPolicyPeer{
				IPBlock: &networkingv1.IPBlock{CIDR: "0.0.0.0/0", Except: v4Except},
			})
		}
		if hasIPv6CIDRs(net, cfg) {
			v6Except := networkPolicyAllowAllExcept(true, net, cfg)
			if !hasSlashZeroPrefix(v6Except, true) {
				egressTo = append(egressTo, networkingv1.NetworkPolicyPeer{
					IPBlock: &networkingv1.IPBlock{CIDR: "::/0", Except: v6Except},
				})
			}
		}
		if len(profileCIDRs) > 0 {
			profileDenies := effectiveProfileDenyPrefixes(net, cfg)
			for _, cidr := range profileCIDRs {
				if blk, ok := allowCIDRWithDenies(cidr, profileDenies); ok {
					egressTo = append(egressTo, networkingv1.NetworkPolicyPeer{IPBlock: &blk})
				}
			}
		}
	}

	egressRules := []networkingv1.NetworkPolicyEgressRule{
		{To: egressTo},
		buildNetworkPolicyDNSRule(cfg),
	}
	if mode != v1.EgressModeDenyAll {
		if ingRule := buildNetworkPolicyIngressEgressRule(cfg); ingRule != nil {
			egressRules = append(egressRules, *ingRule)
		}
		if nodeRule := networkPolicyNodeAccessRule(cfg, effectiveAllowKubeAPIServer(net, cfg)); nodeRule != nil {
			egressRules = append(egressRules, *nodeRule)
		}
	}
	return egressRules
}

func buildNetworkPolicyIngressEgressRule(cfg *platform.Config) *networkingv1.NetworkPolicyEgressRule {
	if cfg == nil || cfg.Ingress.Domain == "" {
		return nil
	}
	var peers []networkingv1.NetworkPolicyPeer
	if ns := strings.TrimSpace(cfg.Ingress.Namespace); ns != "" {
		peers = append(peers, nsPeer(ns))
	}
	for _, c := range cfg.IngressCIDRsV4() {
		peers = append(peers, networkingv1.NetworkPolicyPeer{
			IPBlock: &networkingv1.IPBlock{CIDR: c},
		})
	}
	for _, c := range cfg.IngressCIDRsV6() {
		peers = append(peers, networkingv1.NetworkPolicyPeer{
			IPBlock: &networkingv1.IPBlock{CIDR: c},
		})
	}
	if len(peers) == 0 {
		return nil
	}
	portVal := cfg.Ingress.Port
	if portVal == 0 {
		portVal = 443
	}
	tcp := corev1.ProtocolTCP
	port := intstr.FromInt(portVal)
	return &networkingv1.NetworkPolicyEgressRule{
		To: peers,
		Ports: []networkingv1.NetworkPolicyPort{{
			Protocol: &tcp,
			Port:     &port,
		}},
	}
}

func buildNetworkPolicy(
	net v1.WorkspaceNetworkSpec,
	cfg *platform.Config,
	ns string,
	labels map[string]string,
	wsName string,
	tightenOnly bool,
	profileCIDRs ...string,
) *networkingv1.NetworkPolicy {
	if cfg == nil {
		cfg = &platform.Config{}
	}
	isolateEastWest := net.IsolateCrossWorkspace == nil || *net.IsolateCrossWorkspace
	policyTypes, ingressRules := buildNetworkPolicyIngress(
		net, cfg, ns, wsName, isolateEastWest, tightenOnly,
	)

	np := &networkingv1.NetworkPolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy"},
		ObjectMeta: metav1.ObjectMeta{Name: naming.NamespaceNetworkPolicyName, Namespace: ns, Labels: labels},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{},
			Ingress:     ingressRules,
			PolicyTypes: policyTypes,
		},
	}

	mode := net.EffectiveEgressMode()
	if !isolateEastWest && mode == v1.EgressModeAllowAll && !hasNativePlatformEgressRestrictions(net, cfg) {
		if len(np.Spec.PolicyTypes) == 0 {
			return nil
		}
		return np
	}

	denyPrefixes := effectiveDenyPrefixes(net, cfg)
	np.Spec.PolicyTypes = append(np.Spec.PolicyTypes, networkingv1.PolicyTypeEgress)
	np.Spec.Egress = buildNetworkPolicyEgress(net, cfg, ns, mode, denyPrefixes, isolateEastWest, profileCIDRs)
	return np
}

func dnsToPorts(interceptDNS bool) []any {
	entry := map[string]any{
		keyPorts: []any{
			map[string]any{keyPort: "53", keyProtocol: protoUDP},
			map[string]any{keyPort: "53", keyProtocol: protoTCP},
		},
	}
	if interceptDNS {
		// Cilium DNS proxy interception is required so toFQDNs rules learn resolved IPs.
		entry["rules"] = map[string]any{
			"dns": []any{map[string]any{"matchPattern": "*"}},
		}
	}
	return []any{entry}
}

// platformEgressAllowedNamespaces returns ONLY namespaces explicitly configured
// for tenant egress (never mixing ingress-only monitoring/gateway/system namespaces
// into egress policies, SEC-10).
func platformEgressAllowedNamespaces(cfg *platform.Config) []string {
	if cfg == nil {
		return nil
	}
	var out []string
	for _, raw := range cfg.Network.AllowedEgressNamespaces {
		if ns := strings.TrimSpace(raw); ns != "" && !slices.Contains(out, ns) {
			out = append(out, ns)
		}
	}
	return out
}

func nonEmptyStrings(vals []string) []any {
	var out []any
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func buildCiliumIngressEgressRules(cfg *platform.Config) []any {
	if cfg == nil || cfg.Ingress.Domain == "" {
		return nil
	}
	port := cfg.Ingress.Port
	if port == 0 {
		port = 443
	}
	ingressPorts := []any{map[string]any{
		keyPorts: []any{map[string]any{keyPort: strconv.Itoa(port), keyProtocol: protoTCP}},
	}}
	var rules []any
	if ingNS := strings.TrimSpace(cfg.Ingress.Namespace); ingNS != "" {
		rules = append(rules, map[string]any{
			keyToEndpoints: []any{map[string]any{
				keyMatchLabels: map[string]any{ciliumPodNamespaceKey: ingNS},
			}},
			keyToPorts: ingressPorts,
		})
	}
	v4, v6 := cfg.IngressCIDRsV4(), cfg.IngressCIDRsV6()
	if len(v4)+len(v6) > 0 {
		cidrs := make([]any, 0, len(v4)+len(v6))
		for _, c := range v4 {
			cidrs = append(cidrs, c)
		}
		for _, c := range v6 {
			cidrs = append(cidrs, c)
		}
		rules = append(rules, map[string]any{
			keyToCIDR:  cidrs,
			keyToPorts: ingressPorts,
		})
	}
	return rules
}

func buildCiliumIngressRules(
	net v1.WorkspaceNetworkSpec,
	cfg *platform.Config,
	ns, wsName string,
) []any {
	fromEndpoints := []any{map[string]any{}}
	seenNS := map[string]struct{}{ns: {}}
	addNS := func(raw string) {
		n := strings.TrimSpace(raw)
		if n == "" {
			return
		}
		if _, dup := seenNS[n]; dup {
			return
		}
		seenNS[n] = struct{}{}
		fromEndpoints = append(fromEndpoints, map[string]any{
			keyMatchLabels: map[string]any{ciliumPodNamespaceKey: n},
		})
	}
	for _, n := range cfg.Network.SystemNamespaces {
		addNS(n)
	}
	for _, n := range cfg.Network.EffectiveGlobalIngressNamespaces() {
		addNS(n)
	}
	for _, n := range net.IngressAllowNamespaces {
		if trimmed := strings.TrimSpace(n); trimmed != "" && !isReservedTenantPeerNS(trimmed, cfg) {
			addNS(trimmed)
		}
	}
	if net.GatewayAccessMode == gatewayDedicatedMode {
		if gwNS := strings.TrimSpace(cfg.Gateway.Namespace); gwNS != "" {
			labelKey, labelVal := cfg.Gateway.EffectiveDedicatedNamespaceLabel(), ns
			if wsName != "" {
				labelKey, labelVal = cfg.Gateway.EffectiveDedicatedWorkspaceLabel(), wsName
			}
			fromEndpoints = append(fromEndpoints, map[string]any{
				keyMatchLabels: map[string]any{
					ciliumPodNamespaceKey: gwNS,
					"k8s:" + labelKey:     labelVal,
				},
			})
		}
	} else if cfg.Gateway.Enabled() {
		addNS(cfg.Gateway.Namespace)
	}
	return []any{
		map[string]any{"fromEndpoints": fromEndpoints},
		map[string]any{"fromEntities": []any{entityHost}},
	}
}

func boolArgOrFalse(args []bool) bool {
	return len(args) > 0 && args[0]
}

func buildCiliumNetworkPolicyWithProfiles(
	net v1.WorkspaceNetworkSpec,
	cfg *platform.Config,
	ns string,
	labels map[string]string,
	wsName string,
	portlessProfileCIDRs []string,
	portScoped []profilePortCIDR,
	deferKubeAPIDeny ...bool,
) *unstructured.Unstructured {
	deferKubeAPIDenyToAgentPolicy := boolArgOrFalse(deferKubeAPIDeny)
	if cfg == nil {
		cfg = &platform.Config{}
	}
	mode := net.EffectiveEgressMode()
	allowFQDNs := nonEmptyStrings(net.EgressAllowDomains)
	interceptDNS := mode == v1.EgressModeAllowlist && len(allowFQDNs) > 0
	isolateEastWest := net.IsolateCrossWorkspace == nil || *net.IsolateCrossWorkspace

	// Allow intra-namespace pods and strictly scoped DNS (NodeLocalDNS 169.254.25.10/32,
	// host entity DNS, and CoreDNS pod endpoints in DNSNamespace).
	egress := []any{
		map[string]any{keyToEndpoints: []any{map[string]any{}}},
		map[string]any{
			keyToCIDR:  []any{nodeLocalDNSCIDR},
			keyToPorts: dnsToPorts(interceptDNS),
		},
		map[string]any{
			keyToEntities: []any{entityHost},
			keyToPorts:    dnsToPorts(interceptDNS),
		},
	}
	if dnsNS := strings.TrimSpace(cfg.Network.DNSNamespace); dnsNS != "" {
		egress = append(egress, map[string]any{
			keyToEndpoints: []any{map[string]any{
				keyMatchLabels: map[string]any{ciliumPodNamespaceKey: dnsNS},
			}},
			keyToPorts: dnsToPorts(interceptDNS),
		})
	}

	var allowedNS []string
	if mode != v1.EgressModeDenyAll {
		allowedNS = platformEgressAllowedNamespaces(cfg)
		for _, raw := range net.EgressAllowNamespaces {
			n := strings.TrimSpace(raw)
			if n != "" && n != ns && !isReservedTenantPeerNS(n, cfg) && !slices.Contains(allowedNS, n) {
				allowedNS = append(allowedNS, n)
			}
		}
		if len(allowedNS) > 0 {
			peers := make([]any, 0, len(allowedNS))
			for _, n := range allowedNS {
				peers = append(peers, map[string]any{
					keyMatchLabels: map[string]any{ciliumPodNamespaceKey: n},
				})
			}
			egress = append(egress, map[string]any{keyToEndpoints: peers})
		}
		allowedV4, allowedV6 := cfg.AllowedEgressCIDRsV4(), cfg.AllowedEgressCIDRsV6()
		if len(allowedV4)+len(allowedV6) > 0 {
			allowedCIDRs := make([]any, 0, len(allowedV4)+len(allowedV6))
			for _, c := range allowedV4 {
				allowedCIDRs = append(allowedCIDRs, c)
			}
			for _, c := range allowedV6 {
				allowedCIDRs = append(allowedCIDRs, c)
			}
			egress = append(egress, map[string]any{keyToCIDR: allowedCIDRs})
		}
		egress = append(egress, buildCiliumIngressEgressRules(cfg)...)
	}

	egressDeny := buildCiliumEgressDeny(net, cfg, ns, isolateEastWest, allowedNS, allowFQDNs, portlessProfileCIDRs, portScoped, deferKubeAPIDenyToAgentPolicy)

	switch mode {
	case v1.EgressModeAllowlist:
		allowlistDenies := effectiveAllowlistDenyPrefixes(net, cfg)
		profileDenies := effectiveProfileDenyPrefixes(net, cfg)
		var cids []any
		for _, raw := range net.EgressAllowCIDRs {
			trimmed := strings.TrimSpace(raw)
			if trimmed == "" {
				continue
			}
			denies := allowlistDenies
			if slices.Contains(portlessProfileCIDRs, trimmed) {
				denies = profileDenies
			}
			if blk, ok := allowCIDRWithDenies(trimmed, denies); ok {
				cids = append(cids, toCIDRRule(blk.CIDR, blk.Except))
			}
		}
		if len(cids) > 0 {
			egress = append(egress, map[string]any{keyToCIDRSet: cids})
		}
		if len(allowFQDNs) > 0 {
			fqdns := make([]any, 0, len(allowFQDNs))
			for _, raw := range allowFQDNs {
				dom := raw.(string)
				if strings.Contains(dom, "*") {
					fqdns = append(fqdns, map[string]any{"matchPattern": dom})
				} else {
					fqdns = append(fqdns, map[string]any{"matchName": dom})
				}
			}
			egress = append(egress, map[string]any{"toFQDNs": fqdns})
		}
	case v1.EgressModeAllowAll:
		// Allow public egress (internal/private CIDRs are denied via egressDeny) without
		// opening arbitrary host/node ports, kube-apiserver, or unauthorized cluster namespaces.
		entities := []any{"world"}
		if !isolateEastWest {
			entities = append(entities, entityCluster)
		}
		egress = append(egress, map[string]any{keyToEntities: entities})
	}
	if effectiveAllowKubeAPIServer(net, cfg) {
		egress = append(egress, map[string]any{
			keyToEntities: []any{entityKubeAPIServer},
			keyToPorts: []any{map[string]any{
				keyPorts: []any{
					map[string]any{keyPort: "6443", keyProtocol: protoTCP},
					map[string]any{keyPort: "443", keyProtocol: protoTCP},
				},
			}},
		})
	}

	spec := map[string]any{
		keyEndpointSelector: map[string]any{},
		keyEgress:           egress,
	}
	if isolateEastWest {
		spec["ingress"] = buildCiliumIngressRules(net, cfg, ns, wsName)
	}
	if len(egressDeny) > 0 {
		spec["egressDeny"] = egressDeny
	}

	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: map[string]any{
			naming.KeyName:      naming.NamespaceCiliumNetworkPolicyName,
			naming.KeyNamespace: ns,
		},
		naming.KeySpec: spec,
	}}
	u.SetGroupVersionKind(cilium.NetworkPolicyGVK)
	u.SetLabels(labels)
	return u
}

func hasNativePlatformEgressRestrictions(net v1.WorkspaceNetworkSpec, cfg *platform.Config) bool {
	if len(net.EgressDenyCIDRs) > 0 {
		return true
	}
	if cfg == nil {
		return false
	}
	return len(cfg.AllowAllExceptCIDRsV4()) > 0 ||
		len(cfg.AllowAllExceptCIDRsV6()) > 0 ||
		len(cfg.NodeCIDRsV4()) > 0 ||
		len(cfg.NodeCIDRsV6()) > 0
}

func hasCiliumPlatformEgressRestrictions(net v1.WorkspaceNetworkSpec, cfg *platform.Config) bool {
	if hasNativePlatformEgressRestrictions(net, cfg) {
		return true
	}
	return cfg != nil && (len(cfg.ParsedDeniedNodePorts()) > 0 || len(cfg.ParsedIntranetCIDRs()) > 0)
}

func networkPolicyAllowAllExcept(ipv6 bool, net v1.WorkspaceNetworkSpec, cfg *platform.Config) []string {
	if cfg == nil {
		cfg = &platform.Config{}
	}
	var base, nodeCIDRs []string
	if ipv6 {
		base = cfg.AllowAllExceptCIDRsV6()
		nodeCIDRs = cfg.NodeCIDRsV6()
	} else {
		base = cfg.AllowAllExceptCIDRsV4()
		nodeCIDRs = cfg.NodeCIDRsV4()
	}
	except := make([]string, 0, len(base)+len(nodeCIDRs)+len(net.EgressDenyCIDRs))
	add := func(c string) {
		if c != "" && !slices.Contains(except, c) {
			except = append(except, c)
		}
	}
	for _, c := range base {
		add(c)
	}
	for _, c := range nodeCIDRs {
		add(c)
	}
	for _, raw := range net.EgressDenyCIDRs {
		c := strings.TrimSpace(raw)
		if c == "" {
			continue
		}
		p, err := netip.ParsePrefix(c)
		if err != nil {
			if !ipv6 {
				add(c)
			}
			continue
		}
		if p.Addr().Is6() == ipv6 {
			add(c)
		}
	}
	return except
}

func hasSlashZeroPrefix(cidrs []string, ipv6 bool) bool {
	for _, raw := range cidrs {
		if p, err := netip.ParsePrefix(strings.TrimSpace(raw)); err == nil && p.Bits() == 0 && p.Addr().Is6() == ipv6 {
			return true
		}
	}
	return false
}

func clusterInternalProtectPrefixes(cfg *platform.Config) []netip.Prefix {
	if cfg == nil {
		return nil
	}
	lists := [][]string{
		cfg.Network.ClusterCIDRs,
		cfg.Network.PodCIDRs,
		cfg.Network.ServiceCIDRs,
		cfg.NodeCIDRsV4(),
		cfg.NodeCIDRsV6(),
	}
	var out []netip.Prefix
	for _, list := range lists {
		for _, raw := range list {
			if p, err := netip.ParsePrefix(strings.TrimSpace(raw)); err == nil {
				m := p.Masked()
				if !slices.Contains(out, m) {
					out = append(out, m)
				}
			}
		}
	}
	return out
}

func prefixOverlapsAny(p netip.Prefix, list []netip.Prefix) bool {
	for _, other := range list {
		if p.Addr().Is4() == other.Addr().Is4() && p.Overlaps(other) {
			return true
		}
	}
	return false
}

func prefixCoveredByAny(p netip.Prefix, list []netip.Prefix) bool {
	for _, other := range list {
		if other.Addr().Is4() == p.Addr().Is4() && other.Bits() <= p.Bits() && other.Contains(p.Addr()) {
			return true
		}
	}
	return false
}

func networkPolicyNodeAccessRule(cfg *platform.Config, allowKubeAPIServer bool) *networkingv1.NetworkPolicyEgressRule {
	if cfg == nil {
		return nil
	}
	cidrs := cfg.NodeIPCIDRs()
	if len(cidrs) == 0 {
		return nil
	}
	nodePeers := make([]networkingv1.NetworkPolicyPeer, 0, len(cidrs))
	for _, cidr := range cidrs {
		nodePeers = append(nodePeers, networkingv1.NetworkPolicyPeer{
			IPBlock: &networkingv1.IPBlock{CIDR: cidr},
		})
	}
	tcp := corev1.ProtocolTCP
	var nodePorts []networkingv1.NetworkPolicyPort
	if allowKubeAPIServer {
		apiPort := intstr.FromInt32(6443)
		httpsPort := intstr.FromInt32(443)
		nodePorts = append(nodePorts,
			networkingv1.NetworkPolicyPort{Protocol: &tcp, Port: &apiPort},
			networkingv1.NetworkPolicyPort{Protocol: &tcp, Port: &httpsPort},
		)
	}
	if cfg.Ingress.Domain != "" && cfg.Ingress.Port > 0 &&
		(!allowKubeAPIServer || (cfg.Ingress.Port != 443 && cfg.Ingress.Port != 6443)) {
		ingPort := intstr.FromInt32(int32(cfg.Ingress.Port))
		nodePorts = append(nodePorts, networkingv1.NetworkPolicyPort{Protocol: &tcp, Port: &ingPort})
	}
	if len(nodePorts) == 0 {
		return nil
	}
	return &networkingv1.NetworkPolicyEgressRule{To: nodePeers, Ports: nodePorts}
}

// buildAgentKubeAPICiliumPolicy constructs a companion CiliumNetworkPolicy with
// two scoped specs: Pods stamped by PodMutator with security.workspace.scclabs.dev/agent-kubeapi=true
// are permitted to reach kube-apiserver TCP 443/6443, while all other Pods in the
// namespace remain explicitly egressDenied on kube-apiserver TCP 443/6443.
func buildAgentKubeAPICiliumPolicy(ns string, labels map[string]string) *unstructured.Unstructured {
	kubeAPIPorts := []any{map[string]any{
		keyPorts: []any{
			map[string]any{keyPort: "443", keyProtocol: protoTCP},
			map[string]any{keyPort: "6443", keyProtocol: protoTCP},
		},
	}}
	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: map[string]any{
			naming.KeyName:      naming.NamespaceAgentKubeAPICNPName,
			naming.KeyNamespace: ns,
		},
		"specs": []any{
			map[string]any{
				keyEndpointSelector: map[string]any{
					keyMatchLabels: map[string]any{
						"k8s:" + naming.LabelAgentKubeAPIAccess: valueTrue,
					},
				},
				keyEgress: []any{
					map[string]any{
						keyToEntities: []any{entityKubeAPIServer},
						keyToPorts:    kubeAPIPorts,
					},
				},
			},
			map[string]any{
				keyEndpointSelector: map[string]any{
					keyMatchExpressions: []any{
						map[string]any{
							keySelectorKey:      "k8s:" + naming.LabelAgentKubeAPIAccess,
							keySelectorOperator: string(metav1.LabelSelectorOpNotIn),
							keyValues:           []any{valueTrue},
						},
					},
				},
				"egressDeny": []any{
					map[string]any{
						keyToEntities: []any{entityKubeAPIServer},
						keyToPorts:    kubeAPIPorts,
					},
				},
			},
		},
	}}
	u.SetGroupVersionKind(cilium.NetworkPolicyGVK)
	u.SetLabels(labels)
	return u
}

// buildAgentKubeAPINetworkPolicy constructs a companion native NetworkPolicy opening
// kube-apiserver TCP 443/6443 to NodeIPCIDRs strictly for Pods stamped with
// security.workspace.scclabs.dev/agent-kubeapi=true on non-Cilium clusters.
func buildAgentKubeAPINetworkPolicy(cfg *platform.Config, ns string, labels map[string]string) *networkingv1.NetworkPolicy {
	if cfg == nil {
		return nil
	}
	cidrs := cfg.NodeIPCIDRs()
	if len(cidrs) == 0 {
		return nil
	}
	peers := make([]networkingv1.NetworkPolicyPeer, 0, len(cidrs))
	for _, cidr := range cidrs {
		peers = append(peers, networkingv1.NetworkPolicyPeer{
			IPBlock: &networkingv1.IPBlock{CIDR: cidr},
		})
	}
	tcp := corev1.ProtocolTCP
	apiPort := intstr.FromInt32(6443)
	httpsPort := intstr.FromInt32(443)
	return &networkingv1.NetworkPolicy{
		TypeMeta: metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.NamespaceAgentKubeAPINPName,
			Namespace: ns,
			Labels:    labels,
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{
				MatchLabels: map[string]string{naming.LabelAgentKubeAPIAccess: valueTrue},
			},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
			Egress: []networkingv1.NetworkPolicyEgressRule{
				{
					To: peers,
					Ports: []networkingv1.NetworkPolicyPort{
						{Protocol: &tcp, Port: &apiPort},
						{Protocol: &tcp, Port: &httpsPort},
					},
				},
			},
		},
	}
}

func toCIDRRule(cidr string, except []string) map[string]any {
	r := map[string]any{"cidr": cidr}
	if len(except) > 0 {
		ex := make([]any, 0, len(except))
		for _, x := range except {
			if trimmed := strings.TrimSpace(x); trimmed != "" {
				ex = append(ex, trimmed)
			}
		}
		if len(ex) > 0 {
			r["except"] = ex
		}
	}
	return r
}

func ciliumDeniedNodePorts(ranges []platform.PortRange) []any {
	out := make([]any, 0, len(ranges)*2)
	for _, pr := range ranges {
		for _, proto := range []string{protoTCP, protoUDP} {
			p := map[string]any{
				keyPort:     strconv.Itoa(pr.Start),
				keyProtocol: proto,
			}
			if pr.End > pr.Start {
				p[keyEndPort] = int64(pr.End)
			}
			out = append(out, p)
		}
	}
	return out
}

// ciliumComplementTCPAndAllUDPPorts returns Cilium toPorts entries blocking
// every TCP port NOT in allowedTCPPorts plus all UDP ports (1-65535).
// Combined with carving a port-scoped platform CIDR out of full-port intranetCIDRs,
// this keeps authorized ports reachable while blocking full-port intranet escape (SEC-02).
func ciliumComplementTCPAndAllUDPPorts(allowedTCPPorts []int32) []any {
	allowed := make([]int32, 0, len(allowedTCPPorts))
	for _, p := range allowedTCPPorts {
		if p >= 1 && p <= 65535 {
			allowed = append(allowed, p)
		}
	}
	slices.Sort(allowed)
	allowed = slices.Compact(allowed)

	var out []any
	addTCPRange := func(start, end int32) {
		if start > end {
			return
		}
		entry := map[string]any{
			keyPort:     strconv.Itoa(int(start)),
			keyProtocol: protoTCP,
		}
		if end > start {
			entry[keyEndPort] = int64(end)
		}
		out = append(out, entry)
	}
	cur := int32(1)
	for _, p := range allowed {
		if p > cur {
			addTCPRange(cur, p-1)
		}
		cur = p + 1
	}
	if cur <= 65535 {
		addTCPRange(cur, 65535)
	}
	out = append(out, map[string]any{
		keyPort:     "1",
		keyEndPort:  int64(65535),
		keyProtocol: protoUDP,
	})
	return out
}

type portScopedPrefixTarget struct {
	Prefix netip.Prefix
	Ports  []int32
}

// collectCiliumPortScopedTargets returns port-scoped platform targets (ingress.cidrs
// on ingress.port and referenced port-scoped egressProfiles) not already covered by
// full-port portlessExcept prefixes, merging allowed TCP ports per canonical prefix.
func collectCiliumPortScopedTargets(
	net v1.WorkspaceNetworkSpec,
	cfg *platform.Config,
	portScoped []profilePortCIDR,
	portlessExcept []netip.Prefix,
) []portScopedPrefixTarget {
	if cfg == nil || net.EffectiveEgressMode() == v1.EgressModeDenyAll {
		return nil
	}
	isCoveredByPortless := func(p netip.Prefix) bool {
		return prefixCoveredByAny(p, portlessExcept)
	}
	internalProtected := clusterInternalProtectPrefixes(cfg)
	byPrefix := map[netip.Prefix][]int32{}
	addTarget := func(raw string, ports []int32) {
		p, err := netip.ParsePrefix(strings.TrimSpace(raw))
		if err != nil {
			return
		}
		m := p.Masked()
		if isCoveredByPortless(m) || prefixOverlapsAny(m, internalProtected) {
			return
		}
		byPrefix[m] = append(byPrefix[m], ports...)
	}
	if cfg.Ingress.Domain != "" {
		ingPort := cfg.Ingress.Port
		if ingPort <= 0 {
			ingPort = 443
		}
		for _, c := range cfg.IngressCIDRsV4() {
			addTarget(c, []int32{int32(ingPort)})
		}
		for _, c := range cfg.IngressCIDRsV6() {
			addTarget(c, []int32{int32(ingPort)})
		}
	}
	for _, entry := range portScoped {
		if len(entry.Ports) > 0 {
			addTarget(entry.CIDR, entry.Ports)
		}
	}
	if len(byPrefix) == 0 {
		return nil
	}
	out := make([]portScopedPrefixTarget, 0, len(byPrefix))
	for p, ports := range byPrefix {
		slices.Sort(ports)
		ports = slices.Compact(ports)
		out = append(out, portScopedPrefixTarget{Prefix: p, Ports: ports})
	}
	slices.SortFunc(out, func(a, b portScopedPrefixTarget) int {
		if a.Prefix.Bits() != b.Prefix.Bits() {
			return a.Prefix.Bits() - b.Prefix.Bits()
		}
		return a.Prefix.Addr().Compare(b.Prefix.Addr())
	})
	return out
}

// platformAutoExceptPrefixes collects full-port Tier-0 platform-owned allowlist CIDRs
// (network.allowedEgressCIDRs and portless referenced network.egressProfiles CIDRs)
// that may be carved portlessly out of intranetCIDRs egressDeny rules when
// egressMode != DenyAll. Port-scoped targets (ingress.cidrs, port-scoped profiles)
// and tenant egressAllowCIDRs are never carved portlessly (SEC-02, SEC-10).
func platformAutoExceptPrefixes(
	net v1.WorkspaceNetworkSpec, cfg *platform.Config, portlessProfileCIDRs []string,
) []netip.Prefix {
	if cfg == nil || net.EffectiveEgressMode() == v1.EgressModeDenyAll {
		return nil
	}
	var out []netip.Prefix
	internalProtected := clusterInternalProtectPrefixes(cfg)
	addPrefix := func(p netip.Prefix) {
		m := p.Masked()
		if prefixOverlapsAny(m, internalProtected) {
			return
		}
		if !slices.Contains(out, m) {
			out = append(out, m)
		}
	}
	addRaw := func(raw string) {
		if p, err := netip.ParsePrefix(strings.TrimSpace(raw)); err == nil {
			addPrefix(p)
		}
	}
	for _, p := range cfg.AllowedEgressPrefixes() {
		addPrefix(p)
	}
	for _, c := range portlessProfileCIDRs {
		addRaw(c)
	}
	slices.SortFunc(out, func(a, b netip.Prefix) int {
		if a.Bits() != b.Bits() {
			return a.Bits() - b.Bits()
		}
		return a.Addr().Compare(b.Addr())
	})
	return out
}

// mergeAutoExcepts appends strict sub-prefixes from candidates onto existing
// except CIDRs for a full-port intranet deny prefix, skipping duplicates and
// entries already covered by an existing broader except prefix.
func mergeAutoExcepts(parent netip.Prefix, existing []string, candidates []netip.Prefix) []string {
	var parsedExisting []netip.Prefix
	var out []string
	for _, raw := range existing {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		out = append(out, s)
		if p, err := netip.ParsePrefix(s); err == nil {
			parsedExisting = append(parsedExisting, p.Masked())
		}
	}
	for _, cand := range candidates {
		if parent.Addr().Is4() != cand.Addr().Is4() || !parent.Contains(cand.Addr()) || parent.Bits() >= cand.Bits() {
			continue
		}
		covered := false
		for _, ex := range parsedExisting {
			if ex.Addr().Is4() == cand.Addr().Is4() && ex.Contains(cand.Addr()) && ex.Bits() <= cand.Bits() {
				covered = true
				break
			}
		}
		if covered {
			continue
		}
		parsedExisting = append(parsedExisting, cand)
		out = append(out, cand.String())
	}
	return out
}

func buildCiliumEgressDeny(
	net v1.WorkspaceNetworkSpec,
	cfg *platform.Config,
	ns string,
	isolateEastWest bool,
	allowedNS []string,
	allowFQDNs []any,
	portlessProfileCIDRs []string,
	portScoped []profilePortCIDR,
	deferKubeAPIDenyToAgentPolicy bool,
) []any {
	if cfg == nil {
		cfg = &platform.Config{}
	}
	portlessExcept := platformAutoExceptPrefixes(net, cfg, portlessProfileCIDRs)
	portScopedTargets := collectCiliumPortScopedTargets(net, cfg, portScoped, portlessExcept)
	allCarvedExcept := collectAllCarvedExcept(portlessExcept, portScopedTargets)

	mode := net.EffectiveEgressMode()
	out, coveredWithoutExcept, fullPortIntranet := appendCiliumIntranetDenies(cfg, allCarvedExcept)
	out = appendCiliumPortScopedComplements(out, net, cfg, mode, portScopedTargets, portlessExcept, fullPortIntranet)
	out = appendCiliumExplicitAndNodePortDenies(out, net, cfg, coveredWithoutExcept)
	out = appendCiliumModeDenies(
		out, net, cfg, ns, mode, isolateEastWest, allowedNS, allowFQDNs, allCarvedExcept, coveredWithoutExcept, deferKubeAPIDenyToAgentPolicy,
	)
	return out
}

func collectAllCarvedExcept(portlessExcept []netip.Prefix, portScopedTargets []portScopedPrefixTarget) []netip.Prefix {
	allCarvedExcept := make([]netip.Prefix, 0, len(portlessExcept)+len(portScopedTargets))
	allCarvedExcept = append(allCarvedExcept, portlessExcept...)
	for _, pt := range portScopedTargets {
		if !slices.Contains(allCarvedExcept, pt.Prefix) {
			allCarvedExcept = append(allCarvedExcept, pt.Prefix)
		}
	}
	slices.SortFunc(allCarvedExcept, func(a, b netip.Prefix) int {
		if a.Bits() != b.Bits() {
			return a.Bits() - b.Bits()
		}
		return a.Addr().Compare(b.Addr())
	})
	return allCarvedExcept
}

func appendCiliumIntranetDenies(
	cfg *platform.Config, allCarvedExcept []netip.Prefix,
) ([]any, map[string]bool, []netip.Prefix) {
	var out []any
	coveredWithoutExcept := map[string]bool{}
	var fullPortIntranetPrefixes []netip.Prefix
	for _, r := range cfg.ParsedIntranetCIDRs() {
		if len(r.Ports) == 0 {
			fullPortIntranetPrefixes = append(fullPortIntranetPrefixes, r.Prefix)
			if prefixCoveredByAny(r.Prefix.Masked(), allCarvedExcept) {
				// Entire intranet prefix is covered by an authorized platform target
				// (portless allow or port-scoped target with its own complement deny).
				continue
			}
		}
		excepts := r.Except
		if len(r.Ports) == 0 && len(allCarvedExcept) > 0 {
			excepts = mergeAutoExcepts(r.Prefix, r.Except, allCarvedExcept)
		}
		// SEC-09: Split /0 intranet deny prefixes into /1 halves per IP family.
		if len(r.Ports) == 0 && r.Prefix.Bits() == 0 {
			var parsedEx []netip.Prefix
			for _, rawEx := range excepts {
				if exP, err := netip.ParsePrefix(strings.TrimSpace(rawEx)); err == nil {
					parsedEx = append(parsedEx, exP.Masked())
				}
			}
			if r.Prefix.Addr().Is4() {
				out = appendCiliumFamilyDeny(out, ciliumIPv4Halves, parsedEx)
			} else {
				out = appendCiliumFamilyDeny(out, ciliumIPv6Halves, parsedEx)
			}
			continue
		}
		rule := map[string]any{
			keyToCIDRSet: []any{toCIDRRule(r.CIDR, excepts)},
		}
		if len(r.Ports) > 0 {
			rule[keyToPorts] = []any{map[string]any{keyPorts: ciliumDeniedNodePorts(r.Ports)}}
		} else if len(excepts) == 0 {
			coveredWithoutExcept[r.CIDR] = true
		}
		out = append(out, rule)
	}
	return out, coveredWithoutExcept, fullPortIntranetPrefixes
}

// appendCiliumPortScopedComplements emits complementary egressDeny rules blocking
// all non-authorized TCP ports and all UDP for port-scoped targets carved out of
// intranetCIDRs or in Allowlist mode (SEC-02).
func appendCiliumPortScopedComplements(
	out []any,
	net v1.WorkspaceNetworkSpec,
	cfg *platform.Config,
	mode v1.EgressMode,
	portScopedTargets []portScopedPrefixTarget,
	portlessExcept []netip.Prefix,
	fullPortIntranetPrefixes []netip.Prefix,
) []any {
	if len(portScopedTargets) == 0 {
		return out
	}
	// Union ports inherited from any enclosing broader port-scoped target so nested
	// targets (e.g. 10.0.0.0/16:443 + 10.0.1.0/24:8080) keep all authorized ports.
	effective := make([]portScopedPrefixTarget, len(portScopedTargets))
	for i, pt := range portScopedTargets {
		ports := slices.Clone(pt.Ports)
		for j, other := range portScopedTargets {
			if i == j {
				continue
			}
			if other.Prefix.Addr().Is4() == pt.Prefix.Addr().Is4() &&
				other.Prefix.Bits() < pt.Prefix.Bits() &&
				other.Prefix.Contains(pt.Prefix.Addr()) {
				ports = append(ports, other.Ports...)
			}
		}
		slices.Sort(ports)
		effective[i] = portScopedPrefixTarget{Prefix: pt.Prefix, Ports: slices.Compact(ports)}
	}
	var tenantAllowPrefixes []netip.Prefix
	if mode == v1.EgressModeAllowlist {
		allowlistDenies := effectiveAllowlistDenyPrefixes(net, cfg)
		for _, raw := range net.EgressAllowCIDRs {
			if blk, ok := allowCIDRWithDenies(raw, allowlistDenies); ok && len(blk.Except) == 0 {
				if p, err := netip.ParsePrefix(blk.CIDR); err == nil {
					tenantAllowPrefixes = append(tenantAllowPrefixes, p.Masked())
				}
			}
		}
	}
	for i, pt := range effective {
		insideIntranet := false
		for _, intra := range fullPortIntranetPrefixes {
			if intra.Addr().Is4() == pt.Prefix.Addr().Is4() && intra.Overlaps(pt.Prefix) {
				insideIntranet = true
				break
			}
		}
		if !insideIntranet && mode != v1.EgressModeAllowlist {
			continue
		}
		if !insideIntranet && mode == v1.EgressModeAllowlist && prefixCoveredByAny(pt.Prefix, tenantAllowPrefixes) {
			continue
		}
		exceptCandidates := make([]netip.Prefix, 0, len(portlessExcept)+len(effective)+len(tenantAllowPrefixes))
		exceptCandidates = append(exceptCandidates, portlessExcept...)
		for j, other := range effective {
			if i != j && other.Prefix.Addr().Is4() == pt.Prefix.Addr().Is4() &&
				other.Prefix.Bits() > pt.Prefix.Bits() && pt.Prefix.Contains(other.Prefix.Addr()) {
				exceptCandidates = append(exceptCandidates, other.Prefix)
			}
		}
		if !insideIntranet && mode == v1.EgressModeAllowlist {
			exceptCandidates = append(exceptCandidates, tenantAllowPrefixes...)
		}
		excepts := mergeAutoExcepts(pt.Prefix, nil, exceptCandidates)
		out = append(out, map[string]any{
			keyToCIDRSet: []any{toCIDRRule(pt.Prefix.String(), excepts)},
			keyToPorts:   []any{map[string]any{keyPorts: ciliumComplementTCPAndAllUDPPorts(pt.Ports)}},
		})
	}
	return out
}

func appendCiliumExplicitAndNodePortDenies(
	out []any, net v1.WorkspaceNetworkSpec, cfg *platform.Config, coveredWithoutExcept map[string]bool,
) []any {
	seenDeny := map[string]struct{}{}
	addDenyCIDR := func(raw string) {
		c := strings.TrimSpace(raw)
		if c == "" || coveredWithoutExcept[c] {
			return
		}
		if _, dup := seenDeny[c]; dup {
			return
		}
		seenDeny[c] = struct{}{}
		// SEC-09: Never emit raw 0.0.0.0/0 or ::/0 in egressDeny (split into /1 halves).
		if p, err := netip.ParsePrefix(c); err == nil && p.Bits() == 0 {
			if p.Addr().Is4() {
				out = appendCiliumFamilyDeny(out, ciliumIPv4Halves, nil)
			} else {
				out = appendCiliumFamilyDeny(out, ciliumIPv6Halves, nil)
			}
			return
		}
		out = append(out, map[string]any{keyToCIDR: []any{c}})
	}
	for _, c := range cfg.DefaultEgressDenyCIDRsV4() {
		addDenyCIDR(c)
	}
	for _, c := range cfg.DefaultEgressDenyCIDRsV6() {
		addDenyCIDR(c)
	}
	for _, c := range net.EgressDenyCIDRs {
		addDenyCIDR(c)
	}
	if denyPorts := ciliumDeniedNodePorts(cfg.ParsedDeniedNodePorts()); len(denyPorts) > 0 {
		// Cilium matches local/remote cluster nodes by reserved entity identity
		// rather than CIDR, so deny node management ports by entity as well as CIDR.
		out = append(out, map[string]any{
			keyToEntities: []any{entityHost, "remote-node", entityKubeAPIServer},
			keyToPorts:    []any{map[string]any{keyPorts: denyPorts}},
		})
		for _, list := range [][]string{cfg.NodeCIDRsV4(), cfg.NodeCIDRsV6()} {
			for _, cidr := range list {
				out = append(out, map[string]any{
					keyToCIDRSet: []any{toCIDRRule(cidr, nil)},
					keyToPorts:   []any{map[string]any{keyPorts: denyPorts}},
				})
			}
		}
	}
	return out
}

func appendCiliumModeDenies(
	out []any,
	net v1.WorkspaceNetworkSpec,
	cfg *platform.Config,
	ns string,
	mode v1.EgressMode,
	isolateEastWest bool,
	allowedNS []string,
	allowFQDNs []any,
	allCarvedExcept []netip.Prefix,
	coveredWithoutExcept map[string]bool,
	deferKubeAPIDenyToAgentPolicy bool,
) []any {
	// Explicitly enforce DenyAll, CIDR-only Allowlist, kube-apiserver, and cross-namespace
	// isolation via egressDeny so additive foreign NetworkPolicies in the same namespace
	// (e.g. workload controller NetworkPolicies) can never widen Workspace egress policy.
	if !effectiveAllowKubeAPIServer(net, cfg) && !deferKubeAPIDenyToAgentPolicy {
		out = append(out, map[string]any{
			keyToEntities: []any{entityKubeAPIServer},
			keyToPorts: []any{map[string]any{
				keyPorts: []any{
					map[string]any{keyPort: "443", keyProtocol: protoTCP},
					map[string]any{keyPort: "6443", keyProtocol: protoTCP},
				},
			}},
		})
	}
	dnsNS := strings.TrimSpace(cfg.Network.DNSNamespace)
	switch mode {
	case v1.EgressModeDenyAll:
		// Split /0 into /1 halves per IP family rather than emitting 0.0.0.0/0 or ::/0:
		// on IPv4-only Cilium clusters, toCIDRSet: [{cidr: "::/0"}] compiles to an
		// unconditional reserved:world selector that shadows IPv4 except rules.
		out = appendCiliumFamilyDeny(out, ciliumIPv4Halves, []netip.Prefix{netip.MustParsePrefix(nodeLocalDNSCIDR)})
		out = appendCiliumFamilyDeny(out, ciliumIPv6Halves, nil)
		out = appendCiliumCrossNamespaceDeny(out, []string{ns, dnsNS})
	case v1.EgressModeAllowlist:
		if isolateEastWest {
			out = appendCiliumCrossNamespaceDeny(out, crossNSKeepList(ns, dnsNS, allowedNS, cfg))
		}
		if len(allowFQDNs) == 0 {
			out = appendCiliumAllowlistCIDRDeny(out, net, cfg, allCarvedExcept, coveredWithoutExcept)
		}
	case v1.EgressModeAllowAll:
		// SEC-09: Enforce cross-namespace Pod egress isolation via egressDeny in
		// AllowAll too so additive foreign NetworkPolicies or CGNAT PodCIDRs never
		// widen east-west Pod access across tenant namespaces.
		if isolateEastWest {
			out = appendCiliumCrossNamespaceDeny(out, crossNSKeepList(ns, dnsNS, allowedNS, cfg))
		}
	}
	return out
}

func crossNSKeepList(ns, dnsNS string, allowedNS []string, cfg *platform.Config) []string {
	keep := make([]string, 0, len(allowedNS)+3)
	keep = append(keep, ns, dnsNS)
	keep = append(keep, allowedNS...)
	if cfg.Ingress.Domain != "" {
		keep = append(keep, cfg.Ingress.Namespace)
	}
	return keep
}

func appendCiliumCrossNamespaceDeny(out []any, keepNamespaces []string) []any {
	keep := make([]string, 0, len(keepNamespaces))
	for _, raw := range keepNamespaces {
		if n := strings.TrimSpace(raw); n != "" && !slices.Contains(keep, n) {
			keep = append(keep, n)
		}
	}
	if len(keep) == 0 {
		return out
	}
	slices.Sort(keep)
	vals := make([]any, len(keep))
	for i, n := range keep {
		vals[i] = n
	}
	return append(out, map[string]any{
		keyToEndpoints: []any{map[string]any{
			// Require Exists alongside NotIn so Cilium only denies Kubernetes Pod endpoints
			// in other namespaces and never matches non-pod identities (reserved:host,
			// NodeLocalDNS 169.254.25.10/32, or reserved:world / toFQDNs).
			keyMatchExpressions: []any{
				map[string]any{
					keySelectorKey:      ciliumPodNamespaceKey,
					keySelectorOperator: string(metav1.LabelSelectorOpExists),
				},
				map[string]any{
					keySelectorKey:      ciliumPodNamespaceKey,
					keySelectorOperator: string(metav1.LabelSelectorOpNotIn),
					keyValues:           vals,
				},
			},
		}},
	})
}

var (
	ciliumIPv4Halves = [2]netip.Prefix{
		netip.MustParsePrefix("0.0.0.0/1"),
		netip.MustParsePrefix("128.0.0.0/1"),
	}
	ciliumIPv6Halves = [2]netip.Prefix{
		netip.MustParsePrefix("::/1"),
		netip.MustParsePrefix("8000::/1"),
	}
)

// appendCiliumFamilyDeny emits family-scoped /1 deny rules (0.0.0.0/1 + 128.0.0.0/1
// or ::/1 + 8000::/1) minus any allowed sub-prefixes. Using /1 halves instead of /0
// prevents Cilium from collapsing "::/0" (or "0.0.0.0/0") to the family-agnostic
// reserved:world selector, which otherwise overrides every except entry in the other
// address family on IPv4-only (or single-stack) Cilium clusters.
func appendCiliumFamilyDeny(out []any, halves [2]netip.Prefix, allowed []netip.Prefix) []any {
	var rules []any
	for _, half := range halves {
		covered := false
		for _, p := range allowed {
			if p.Addr().Is4() == half.Addr().Is4() && p.Bits() <= half.Bits() && p.Contains(half.Addr()) {
				covered = true
				break
			}
		}
		if covered {
			continue
		}
		excepts := mergeAutoExcepts(half, nil, allowed)
		rules = append(rules, toCIDRRule(half.String(), excepts))
	}
	if len(rules) == 0 {
		return out
	}
	return append(out, map[string]any{keyToCIDRSet: rules})
}

func appendCiliumAllowlistCIDRDeny(
	out []any,
	net v1.WorkspaceNetworkSpec,
	cfg *platform.Config,
	platformCarved []netip.Prefix,
	coveredFullDeny map[string]bool,
) []any {
	allowlistDenies := effectiveAllowlistDenyPrefixes(net, cfg)
	var v4Allowed, v6Allowed []netip.Prefix
	var allowAllV4, allowAllV6 bool
	addAllowed := func(p netip.Prefix) {
		m := p.Masked()
		if m.Addr().Is4() {
			if m.Bits() == 0 {
				allowAllV4 = true
				return
			}
			if !slices.Contains(v4Allowed, m) {
				v4Allowed = append(v4Allowed, m)
			}
			return
		}
		if m.Bits() == 0 {
			allowAllV6 = true
			return
		}
		if !slices.Contains(v6Allowed, m) {
			v6Allowed = append(v6Allowed, m)
		}
	}
	nodeLocalDNS := netip.MustParsePrefix(nodeLocalDNSCIDR)
	addAllowed(nodeLocalDNS)
	for _, p := range platformCarved {
		addAllowed(p)
	}
	platformExWithDNS := make([]netip.Prefix, 0, len(platformCarved)+1)
	platformExWithDNS = append(platformExWithDNS, nodeLocalDNS)
	platformExWithDNS = append(platformExWithDNS, platformCarved...)
	emittedSubDeny := map[string]bool{}
	for _, raw := range net.EgressAllowCIDRs {
		if p, err := netip.ParsePrefix(strings.TrimSpace(raw)); err == nil {
			if blk, ok := allowPrefixWithDenies(p, allowlistDenies); ok {
				addAllowed(p)
				// SEC-09: Re-enforce every subtracted deny range (Pod/Service/Cluster/Node/Intranet CIDRs)
				// in egressDeny so broad tenant CIDRs (e.g. 0.0.0.0/0, 100.64.0.0/10) cannot bypass
				// cluster/node isolation when allowlist /1 halves are opened.
				for _, rawEx := range blk.Except {
					if coveredFullDeny[rawEx] || emittedSubDeny[rawEx] {
						continue
					}
					emittedSubDeny[rawEx] = true
					exP, parseErr := netip.ParsePrefix(rawEx)
					if parseErr != nil {
						continue
					}
					exExcepts := mergeAutoExcepts(exP.Masked(), nil, platformExWithDNS)
					out = append(out, map[string]any{
						keyToCIDRSet: []any{toCIDRRule(exP.Masked().String(), exExcepts)},
					})
				}
			}
		}
	}
	sortPrefixes := func(ps []netip.Prefix) {
		slices.SortFunc(ps, func(a, b netip.Prefix) int {
			if a.Bits() != b.Bits() {
				return a.Bits() - b.Bits()
			}
			return a.Addr().Compare(b.Addr())
		})
	}
	if !allowAllV4 {
		sortPrefixes(v4Allowed)
		out = appendCiliumFamilyDeny(out, ciliumIPv4Halves, v4Allowed)
	}
	if !allowAllV6 {
		sortPrefixes(v6Allowed)
		out = appendCiliumFamilyDeny(out, ciliumIPv6Halves, v6Allowed)
	}
	return out
}

// referenceGrantName is the tenant-namespace ReferenceGrant projected when the
// Gateway API integration is enabled.
const referenceGrantName = "workspace-gateway-access"

// profilePortCIDR is a platform egress-profile CIDR reachable only on the listed
// TCP destination ports.
type profilePortCIDR struct {
	CIDR  string
	Ports []int32
}

// egressProfileResolution is the expansion of Workspace.spec.network.egressProfiles
// against the platform egress profile catalog.
type egressProfileResolution struct {
	// Network is a copy of the spec with profile domains and portless CIDRs merged in.
	Network v1.WorkspaceNetworkSpec
	// PortScoped lists profile CIDRs that must only be reachable on the given ports.
	PortScoped []profilePortCIDR
	// PortlessProfileCIDRs lists only Tier-0 CIDRs contributed by portless referenced profiles.
	// Port-scoped CIDRs are strictly excluded so they are never exempted portlessly (SEC-02).
	PortlessProfileCIDRs []string
	// ProxyProfile names the profile supplying the injected httpProxy ("" when none).
	ProxyProfile string
	// Unknown lists referenced profile names absent from the platform catalog.
	Unknown []string
}

// resolveEgressProfiles expands the referenced platform egress profiles into the
// Workspace network spec. Domains and portless CIDRs are merged with the tenant's
// explicit egressAllowDomains/egressAllowCIDRs and deduplicated. Referenced names
// missing from the catalog are reported in Unknown instead of silently relaxing
// the network policy. In DenyAll mode egressProfiles are not expanded (CON-12).
func resolveEgressProfiles(
	spec v1.WorkspaceNetworkSpec, profiles map[string]platform.EgressProfile,
) egressProfileResolution {
	net := spec
	res := egressProfileResolution{Network: net}
	if len(spec.EgressProfiles) == 0 || spec.EffectiveEgressMode() == v1.EgressModeDenyAll {
		return res
	}
	domains := make([]string, 0, len(net.EgressAllowDomains))
	for _, raw := range net.EgressAllowDomains {
		if v := strings.TrimSpace(raw); v != "" {
			domains = append(domains, v)
		}
	}
	cidrs := make([]string, 0, len(net.EgressAllowCIDRs))
	for _, raw := range net.EgressAllowCIDRs {
		if v := strings.TrimSpace(raw); v != "" {
			cidrs = append(cidrs, v)
		}
	}
	portScopedIdx := make(map[string]int, len(profiles))
	for _, raw := range spec.EgressProfiles {
		name := strings.TrimSpace(raw)
		if name == "" {
			continue
		}
		profile, ok := profiles[name]
		if !ok {
			if !slices.Contains(res.Unknown, name) {
				res.Unknown = append(res.Unknown, name)
			}
			continue
		}
		for _, rawDomain := range profile.Domains {
			if v := strings.TrimSpace(rawDomain); v != "" {
				domains = append(domains, v)
			}
		}
		for _, rawCIDR := range profile.CIDRs {
			v := strings.TrimSpace(rawCIDR)
			if v == "" {
				continue
			}
			if len(profile.Ports) > 0 {
				// BUG-23: Merge ports when multiple referenced profiles target the same CIDR.
				if idx, dup := portScopedIdx[v]; dup {
					merged := append(res.PortScoped[idx].Ports, profile.Ports...)
					slices.Sort(merged)
					res.PortScoped[idx].Ports = slices.Compact(merged)
					continue
				}
				ports := slices.Clone(profile.Ports)
				slices.Sort(ports)
				ports = slices.Compact(ports)
				portScopedIdx[v] = len(res.PortScoped)
				res.PortScoped = append(res.PortScoped, profilePortCIDR{
					CIDR:  v,
					Ports: ports,
				})
				continue
			}
			res.PortlessProfileCIDRs = append(res.PortlessProfileCIDRs, v)
			cidrs = append(cidrs, v)
		}
		if profile.HTTPProxy != "" && res.ProxyProfile == "" {
			res.ProxyProfile = name
		}
	}
	slices.Sort(domains)
	slices.Sort(cidrs)
	slices.Sort(res.PortlessProfileCIDRs)
	res.Network.EgressAllowDomains = slices.Compact(domains)
	res.Network.EgressAllowCIDRs = slices.Compact(cidrs)
	res.PortlessProfileCIDRs = slices.Compact(res.PortlessProfileCIDRs)
	slices.Sort(res.Unknown)
	return res
}

// applyProfilePortRulesToNetworkPolicy appends port-restricted allowlist rules for
// port-scoped profile CIDRs to a native NetworkPolicy.
func applyProfilePortRulesToNetworkPolicy(
	np *networkingv1.NetworkPolicy, portScoped []profilePortCIDR, denyPrefixes []netip.Prefix,
) {
	if np == nil || len(portScoped) == 0 {
		return
	}
	for _, entry := range portScoped {
		blk, ok := allowCIDRWithDenies(entry.CIDR, denyPrefixes)
		if !ok {
			continue
		}
		ports := make([]networkingv1.NetworkPolicyPort, 0, len(entry.Ports))
		for _, p := range entry.Ports {
			port := intstr.FromInt32(p)
			proto := corev1.ProtocolTCP
			ports = append(ports, networkingv1.NetworkPolicyPort{Protocol: &proto, Port: &port})
		}
		np.Spec.Egress = append(np.Spec.Egress, networkingv1.NetworkPolicyEgressRule{
			To:    []networkingv1.NetworkPolicyPeer{{IPBlock: &blk}},
			Ports: ports,
		})
	}
}

// applyProfilePortRulesToCilium appends port-restricted allowlist rules for
// port-scoped profile CIDRs to a CiliumNetworkPolicy egress list, subtracting
// any supplied deny prefixes (cluster/pod/service/node/metadata CIDRs).
func applyProfilePortRulesToCilium(cnp *unstructured.Unstructured, portScoped []profilePortCIDR, denyPrefixes ...netip.Prefix) {
	if cnp == nil || len(portScoped) == 0 {
		return
	}
	egress, _, err := unstructured.NestedSlice(cnp.Object, naming.KeySpec, "egress")
	if err != nil {
		return
	}
	for _, entry := range portScoped {
		ports := make([]any, 0, len(entry.Ports))
		for _, p := range entry.Ports {
			ports = append(ports, map[string]any{keyPort: strconv.Itoa(int(p)), keyProtocol: protoTCP})
		}
		if len(denyPrefixes) > 0 {
			blk, ok := allowCIDRWithDenies(entry.CIDR, denyPrefixes)
			if !ok {
				continue
			}
			if len(blk.Except) > 0 {
				egress = append(egress, map[string]any{
					keyToCIDRSet: []any{toCIDRRule(blk.CIDR, blk.Except)},
					keyToPorts:   []any{map[string]any{keyPorts: ports}},
				})
				continue
			}
			egress = append(egress, map[string]any{
				keyToCIDR:  []any{blk.CIDR},
				keyToPorts: []any{map[string]any{keyPorts: ports}},
			})
			continue
		}
		egress = append(egress, map[string]any{
			keyToCIDR:  []any{entry.CIDR},
			keyToPorts: []any{map[string]any{keyPorts: ports}},
		})
	}
	_ = unstructured.SetNestedSlice(cnp.Object, egress, naming.KeySpec, "egress")
}

// desiredReferenceGrant builds the tenant-namespace ReferenceGrant allowing
// HTTPRoutes in the platform Gateway namespace to reference Services (and GAIE
// InferencePools when gateway.allowInferencePool or integrations.inference is enabled) in ns.
func desiredReferenceGrant(ns string, cfg *platform.Config, labels map[string]string) *unstructured.Unstructured {
	gwNS := strings.TrimSpace(cfg.Gateway.Namespace)
	to := []any{
		map[string]any{keyGroup: "", keyKind: "Service"},
	}
	if cfg != nil && (cfg.Gateway.AllowInferencePool || cfg.Integrations.Inference) {
		to = append(to, map[string]any{keyGroup: "inference.networking.k8s.io", keyKind: "InferencePool"})
	}
	grant := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: map[string]any{
			naming.KeyName:      referenceGrantName,
			naming.KeyNamespace: ns,
		},
		naming.KeySpec: map[string]any{
			"from": []any{
				map[string]any{keyGroup: gateway.Group, keyKind: gateway.HTTPRouteGVK.Kind, keyNamespace: gwNS},
				map[string]any{keyGroup: gateway.Group, keyKind: gateway.GRPCRouteGVK.Kind, keyNamespace: gwNS},
			},
			"to": to,
		},
	}}
	grant.SetGroupVersionKind(gateway.ReferenceGrantGVK)
	if len(labels) > 0 {
		grant.SetLabels(labels)
	}
	return grant
}

// gatewayReferenceGrantEnabled reports whether the operator should project the
// Gateway API ReferenceGrant for this config.
func gatewayReferenceGrantEnabled(cfg *platform.Config) bool {
	return cfg != nil && cfg.Integrations.GatewayAPI && cfg.Gateway.Enabled() &&
		strings.TrimSpace(cfg.Gateway.Namespace) != ""
}

// deleteReferenceGrant removes the projected managed tenant-namespace ReferenceGrant.
// When ignoreForbidden is true (e.g. integrations.gatewayAPI is disabled and RBAC
// is not granted), 403 Forbidden is treated as a clean no-op and the caller should
// pass an uncached reader so no ReferenceGrant informer is started.
func deleteReferenceGrant(ctx context.Context, c client.Client, reader client.Reader, ns string, ignoreForbidden bool) error {
	if reader == nil {
		reader = c
	}
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(gateway.ReferenceGrantGVK)
	err := reader.Get(ctx, client.ObjectKey{Namespace: ns, Name: referenceGrantName}, existing)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) || (ignoreForbidden && apierrors.IsForbidden(err)) {
		return nil
	}
	if err != nil {
		return err
	}
	if existing.GetLabels()[naming.LabelManagedBy] != naming.ManagedBy || !existing.GetDeletionTimestamp().IsZero() {
		return nil
	}
	if err := c.Delete(ctx, existing); err != nil &&
		!apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) && (!ignoreForbidden || !apierrors.IsForbidden(err)) {
		return err
	}
	return nil
}

func deleteCiliumPolicyNamed(ctx context.Context, c client.Client, ns, name string) error {
	cnp := &unstructured.Unstructured{}
	cnp.SetGroupVersionKind(cilium.NetworkPolicyGVK)
	cnp.SetName(name)
	cnp.SetNamespace(ns)
	_, err := deleteIfPresentInCache(ctx, c, cnp)
	return err
}

func buildMultiNetworkPolicy(
	ns, policyFor string,
	cfg *platform.Config,
	labels map[string]string,
	extraIngressNS []string,
	extraEgressNS ...string,
) *unstructured.Unstructured {
	// Use a single namespaceSelector with matchExpressions (In) covering both
	// the local namespace and any explicitly peered namespaces:
	//   1. Avoids bare podSelector:{} without namespaceSelector, which upstream
	//      telekom/multi-networkpolicy-nftables v0.4.1 evaluates across all namespaces.
	//   2. Collapses multiple peered namespaces into one peer/nft set, avoiding
	//      duplicate "<all>" rule comment collisions across multiple namespaceSelector peers.
	collectNS := func(lists ...[]string) []any {
		out := []any{ns}
		seen := map[string]struct{}{ns: {}}
		for _, list := range lists {
			for _, raw := range list {
				allowed := strings.TrimSpace(raw)
				if allowed == "" || isReservedTenantPeerNS(allowed, cfg) {
					continue
				}
				if _, ok := seen[allowed]; ok {
					continue
				}
				seen[allowed] = struct{}{}
				out = append(out, allowed)
			}
		}
		return out
	}
	makePeer := func(allowed []any) map[string]any {
		vals := make([]any, len(allowed))
		copy(vals, allowed)
		return map[string]any{
			"namespaceSelector": map[string]any{
				"matchExpressions": []any{
					map[string]any{
						keySelectorKey:      corev1.LabelMetadataName,
						keySelectorOperator: string(metav1.LabelSelectorOpIn),
						"values":            vals,
					},
				},
			},
		}
	}

	ingressNS := collectNS(extraIngressNS)
	egressNS := collectNS(extraEgressNS)
	u := &unstructured.Unstructured{
		Object: map[string]any{
			"spec": map[string]any{
				"podSelector": map[string]any{},
				"policyTypes": []any{"Ingress", "Egress"},
				"ingress": []any{
					map[string]any{"from": []any{makePeer(ingressNS)}},
				},
				"egress": []any{
					map[string]any{"to": []any{makePeer(egressNS)}},
				},
			},
		},
	}
	u.SetGroupVersionKind(multus.MultiNetworkPolicyGVK)
	u.SetName(naming.NamespaceRoCENetworkPolicyName)
	u.SetNamespace(ns)
	u.SetLabels(labels)
	u.SetAnnotations(map[string]string{
		annotationMultiNetworkPolicyFor: policyFor,
	})
	return u
}

func deleteMultiNetworkPolicyNamed(ctx context.Context, c client.Client, ns, name string) error {
	mnp := &unstructured.Unstructured{}
	mnp.SetGroupVersionKind(multus.MultiNetworkPolicyGVK)
	mnp.SetName(name)
	mnp.SetNamespace(ns)
	_, err := deleteIfPresentInCache(ctx, c, mnp)
	return err
}
