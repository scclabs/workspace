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
	"fmt"
	"net/netip"
	"slices"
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
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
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

func effectiveEgressMode(net v1.WorkspaceNetworkSpec) v1.EgressMode {
	if net.EgressMode != "" {
		return net.EgressMode
	}
	return v1.EgressModeAllowAll
}

func effectiveEgressDenyCIDRs(net v1.WorkspaceNetworkSpec, cfg *platform.Config) []string {
	var out []string
	add := func(cidrs []string) {
		for _, raw := range cidrs {
			c := strings.TrimSpace(raw)
			if c != "" && !slices.Contains(out, c) {
				out = append(out, c)
			}
		}
	}
	if cfg != nil {
		add(cfg.Network.DefaultEgressDenyCIDRs)
	}
	add(net.EgressDenyCIDRs)
	return out
}

func ipv4CIDRs(cidrs []string) []string {
	var out []string
	for _, c := range cidrs {
		p, err := netip.ParsePrefix(c)
		if err != nil || p.Addr().Is4() {
			out = append(out, c)
		}
	}
	return out
}

func ipv6CIDRs(cidrs []string) []string {
	var out []string
	for _, c := range cidrs {
		p, err := netip.ParsePrefix(c)
		if err == nil && p.Addr().Is6() {
			out = append(out, c)
		}
	}
	return out
}

func hasIPv6CIDRs(net v1.WorkspaceNetworkSpec, denyCIDRs []string, cfg *platform.Config) bool {
	if len(ipv6CIDRs(denyCIDRs)) > 0 || len(ipv6CIDRs(net.EgressAllowCIDRs)) > 0 {
		return true
	}
	if cfg == nil {
		return false
	}
	for _, r := range cfg.Network.IntranetCIDRs {
		if len(ipv6CIDRs([]string{r.CIDR})) > 0 || len(ipv6CIDRs(r.Except)) > 0 {
			return true
		}
	}
	return len(ipv6CIDRs(cfg.Network.PodCIDRs)) > 0 ||
		len(ipv6CIDRs(cfg.Network.ServiceCIDRs)) > 0 ||
		len(ipv6CIDRs(cfg.Network.AllowedEgressCIDRs)) > 0 ||
		len(ipv6CIDRs(cfg.Network.NodeCIDRs)) > 0
}

func allowIPBlockWithDenies(allowCIDR string, denyCIDRs []string) (networkingv1.IPBlock, bool) {
	allowPrefix, err := netip.ParsePrefix(allowCIDR)
	if err != nil {
		return networkingv1.IPBlock{CIDR: allowCIDR}, true
	}
	var except []string
	for _, dc := range denyCIDRs {
		denyPrefix, dErr := netip.ParsePrefix(dc)
		if dErr != nil || allowPrefix.Addr().Is4() != denyPrefix.Addr().Is4() {
			continue
		}
		if denyPrefix.Contains(allowPrefix.Addr()) && denyPrefix.Bits() <= allowPrefix.Bits() {
			return networkingv1.IPBlock{}, false
		}
		if allowPrefix.Contains(denyPrefix.Addr()) && allowPrefix.Bits() < denyPrefix.Bits() {
			except = append(except, denyPrefix.Masked().String())
		}
	}
	return networkingv1.IPBlock{CIDR: allowPrefix.Masked().String(), Except: except}, true
}

func buildNetworkPolicyIngress(
	net v1.WorkspaceNetworkSpec,
	cfg *platform.Config,
	ns, wsName string,
	extraIngressNS []string,
	isolateEastWest, tightenOnly bool,
) ([]networkingv1.PolicyType, []networkingv1.NetworkPolicyIngressRule) {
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
	addNS(cfg.Network.SandboxNamespace)
	for _, n := range net.IngressAllowNamespaces {
		addNS(n)
	}
	for _, n := range extraIngressNS {
		addNS(n)
	}
	if net.GatewayAccessMode == gatewayDedicatedMode {
		labelKey, labelVal := "gateway.scclabs.dev/namespace", ns
		if wsName != "" {
			labelKey, labelVal = "gateway.scclabs.dev/workspace", wsName
		}
		from = append(from, networkingv1.NetworkPolicyPeer{
			NamespaceSelector: &metav1.LabelSelector{},
			PodSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{labelKey: labelVal},
			},
		})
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
	denyCIDRs []string,
	isolateEastWest bool,
) []networkingv1.NetworkPolicyEgressRule {
	same := networkingv1.NetworkPolicyPeer{PodSelector: &metav1.LabelSelector{}}
	udp, tcp := corev1.ProtocolUDP, corev1.ProtocolTCP
	dns := intstr.FromInt32(53)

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
	for _, allowedNS := range platformAllowedNamespaces(cfg) {
		addEgressNS(allowedNS)
	}
	for _, cidr := range cfg.Network.AllowedEgressCIDRs {
		if cidr != "" {
			if blk, ok := allowIPBlockWithDenies(cidr, denyCIDRs); ok {
				egressTo = append(egressTo, networkingv1.NetworkPolicyPeer{IPBlock: &blk})
			}
		}
	}

	switch mode {
	case v1.EgressModeAllowlist:
		for _, n := range net.EgressAllowNamespaces {
			addEgressNS(n)
		}
		for _, cidr := range net.EgressAllowCIDRs {
			if cidr != "" {
				if blk, ok := allowIPBlockWithDenies(cidr, denyCIDRs); ok {
					egressTo = append(egressTo, networkingv1.NetworkPolicyPeer{IPBlock: &blk})
				}
			}
		}
	case v1.EgressModeAllowAll:
		if !isolateEastWest {
			egressTo = append(egressTo, networkingv1.NetworkPolicyPeer{
				NamespaceSelector: &metav1.LabelSelector{},
			})
		} else {
			for _, n := range net.EgressAllowNamespaces {
				addEgressNS(n)
			}
		}
		egressTo = append(egressTo, networkingv1.NetworkPolicyPeer{
			IPBlock: &networkingv1.IPBlock{CIDR: "0.0.0.0/0", Except: networkPolicyAllowAllExcept(denyCIDRs, cfg)},
		})
		if hasIPv6CIDRs(net, denyCIDRs, cfg) {
			egressTo = append(egressTo, networkingv1.NetworkPolicyPeer{
				IPBlock: &networkingv1.IPBlock{CIDR: "::/0", Except: networkPolicyAllowAllExceptV6(denyCIDRs, cfg)},
			})
		}
	}

	egressRules := []networkingv1.NetworkPolicyEgressRule{
		{To: egressTo},
		// Ports-only DNS rule keeps host-network NodeLocalDNS (169.254.25.10) reachable.
		{
			Ports: []networkingv1.NetworkPolicyPort{{Protocol: &udp, Port: &dns}, {Protocol: &tcp, Port: &dns}},
		},
	}
	if cfg.Network.DNSNamespace != "" {
		egressRules = append(egressRules, networkingv1.NetworkPolicyEgressRule{
			To:    []networkingv1.NetworkPolicyPeer{nsPeer(cfg.Network.DNSNamespace)},
			Ports: []networkingv1.NetworkPolicyPort{{Protocol: &udp, Port: &dns}, {Protocol: &tcp, Port: &dns}},
		})
	}
	if mode == v1.EgressModeAllowAll {
		if nodeRule := networkPolicyNodeAccessRule(cfg); nodeRule != nil {
			egressRules = append(egressRules, *nodeRule)
		}
	}
	return egressRules
}

func buildNetworkPolicy(
	net v1.WorkspaceNetworkSpec,
	cfg *platform.Config,
	ns, name string,
	labels map[string]string,
	wsName string,
	extraIngressNS []string,
	tightenOnly bool,
) *networkingv1.NetworkPolicy {
	isolateEastWest := net.IsolateCrossWorkspace == nil || *net.IsolateCrossWorkspace
	policyTypes, ingressRules := buildNetworkPolicyIngress(
		net, cfg, ns, wsName, extraIngressNS, isolateEastWest, tightenOnly,
	)

	np := &networkingv1.NetworkPolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: labels},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{},
			Ingress:     ingressRules,
			PolicyTypes: policyTypes,
		},
	}

	mode := effectiveEgressMode(net)
	denyCIDRs := effectiveEgressDenyCIDRs(net, cfg)
	if mode == v1.EgressModeAllowAll && !hasPlatformEgressRestrictions(net, cfg) {
		if len(np.Spec.PolicyTypes) == 0 {
			return nil
		}
		return np
	}

	np.Spec.PolicyTypes = append(np.Spec.PolicyTypes, networkingv1.PolicyTypeEgress)
	np.Spec.Egress = buildNetworkPolicyEgress(net, cfg, ns, mode, denyCIDRs, isolateEastWest)
	return np
}

func dnsToPorts(interceptDNS bool) []any {
	entry := map[string]any{
		keyPorts: []any{
			map[string]any{keyPort: "53", keyProtocol: "UDP"},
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

func platformAllowedNamespaces(cfg *platform.Config) []string {
	var out []string
	add := func(ns string) {
		if ns != "" && !slices.Contains(out, ns) {
			out = append(out, ns)
		}
	}
	add(cfg.Network.SandboxNamespace)
	for _, n := range cfg.Network.SystemNamespaces {
		add(n)
	}
	for _, n := range cfg.Network.AllowedEgressNamespaces {
		add(n)
	}
	if cfg.Gateway.Enabled() {
		add(cfg.Gateway.Namespace)
	}
	return out
}

func nonEmptyStrings(vals []string) []any {
	var out []any
	for _, v := range vals {
		if v != "" {
			out = append(out, v)
		}
	}
	return out
}

func buildCiliumNetworkPolicy(
	net v1.WorkspaceNetworkSpec,
	cfg *platform.Config,
	ns, name string,
	labels map[string]string,
) *unstructured.Unstructured {
	mode := effectiveEgressMode(net)
	allowFQDNs := nonEmptyStrings(net.EgressAllowDomains)
	interceptDNS := mode == v1.EgressModeAllowlist && len(allowFQDNs) > 0
	isolateEastWest := net.IsolateCrossWorkspace == nil || *net.IsolateCrossWorkspace

	// Allow intra-namespace pods, ports-only DNS (for NodeLocalDNS 169.254.25.10),
	// host DNS, and CoreDNS pod endpoints.
	egress := []any{
		map[string]any{keyToEndpoints: []any{map[string]any{}}},
		map[string]any{keyToPorts: dnsToPorts(interceptDNS)},
		map[string]any{
			keyToEntities: []any{entityHost},
			keyToPorts:    dnsToPorts(interceptDNS),
		},
	}
	if cfg.Network.DNSNamespace != "" {
		egress = append(egress, map[string]any{
			keyToEndpoints: []any{map[string]any{
				keyMatchLabels: map[string]any{"k8s:io.kubernetes.pod.namespace": cfg.Network.DNSNamespace},
			}},
			keyToPorts: dnsToPorts(interceptDNS),
		})
	}

	allowedNS := platformAllowedNamespaces(cfg)
	if mode == v1.EgressModeAllowlist || mode == v1.EgressModeAllowAll {
		for _, raw := range net.EgressAllowNamespaces {
			n := strings.TrimSpace(raw)
			if n != "" && n != ns && !slices.Contains(allowedNS, n) {
				allowedNS = append(allowedNS, n)
			}
		}
	}
	if len(allowedNS) > 0 {
		peers := make([]any, 0, len(allowedNS))
		for _, n := range allowedNS {
			peers = append(peers, map[string]any{
				keyMatchLabels: map[string]any{"k8s:io.kubernetes.pod.namespace": n},
			})
		}
		egress = append(egress, map[string]any{keyToEndpoints: peers})
	}
	if allowedCIDRs := nonEmptyStrings(cfg.Network.AllowedEgressCIDRs); len(allowedCIDRs) > 0 {
		egress = append(egress, map[string]any{keyToCIDR: allowedCIDRs})
	}
	if cfg.Ingress.Domain != "" {
		port := cfg.Ingress.Port
		if port == 0 {
			port = 443
		}
		// Under kube-proxy IPVS, Ingress/Harbor VIPs map to reserved:host/remote-node/cluster entities.
		egress = append(egress, map[string]any{
			keyToEntities: []any{entityHost, "remote-node", entityCluster},
			keyToPorts: []any{map[string]any{
				keyPorts: []any{map[string]any{keyPort: fmt.Sprintf("%d", port), keyProtocol: protoTCP}},
			}},
		})
	}

	egressDeny := buildCiliumEgressDeny(net, cfg)

	switch mode {
	case v1.EgressModeAllowlist:
		if cidrs := nonEmptyStrings(net.EgressAllowCIDRs); len(cidrs) > 0 {
			egress = append(egress, map[string]any{keyToCIDR: cidrs})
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
		// Allow public egress (internal CIDRs are denied via egressDeny) and
		// port-scoped Kubernetes API access, without opening arbitrary host/node
		// ports or unauthorized cluster namespaces.
		entities := []any{"world"}
		if !isolateEastWest {
			entities = append(entities, entityCluster)
		}
		egress = append(egress,
			map[string]any{keyToEntities: entities},
			map[string]any{
				keyToEntities: []any{entityKubeAPIServer},
				keyToPorts: []any{map[string]any{
					keyPorts: []any{
						map[string]any{keyPort: "6443", keyProtocol: protoTCP},
						map[string]any{keyPort: "443", keyProtocol: protoTCP},
					},
				}},
			},
		)
	}

	spec := map[string]any{
		"endpointSelector": map[string]any{},
		"egress":           egress,
	}
	if len(egressDeny) > 0 {
		spec["egressDeny"] = egressDeny
	}

	u := &unstructured.Unstructured{Object: map[string]any{
		naming.KeyMetadata: map[string]any{
			naming.KeyName:      name,
			naming.KeyNamespace: ns,
		},
		naming.KeySpec: spec,
	}}
	u.SetGroupVersionKind(kf.CiliumNetworkPolicyGVK)
	u.SetLabels(labels)
	return u
}

func hasPlatformEgressRestrictions(net v1.WorkspaceNetworkSpec, cfg *platform.Config) bool {
	if len(effectiveEgressDenyCIDRs(net, cfg)) > 0 {
		return true
	}
	if cfg == nil {
		return false
	}
	return len(cfg.Network.IntranetCIDRs) > 0 ||
		len(cfg.Network.NodeCIDRs) > 0 ||
		len(cfg.Network.DeniedNodePorts) > 0 ||
		len(cfg.Network.PodCIDRs) > 0 ||
		len(cfg.Network.ServiceCIDRs) > 0
}

func networkPolicyAllowAllExcept(denyCIDRs []string, cfg *platform.Config) []string {
	except := ipv4CIDRs(denyCIDRs)
	addExcept := func(cidrs []string) {
		for _, c := range ipv4CIDRs(cidrs) {
			if c != "" && !slices.Contains(except, c) {
				except = append(except, c)
			}
		}
	}
	for _, r := range cfg.Network.IntranetCIDRs {
		addExcept([]string{r.CIDR})
	}
	addExcept(cfg.Network.PodCIDRs)
	addExcept(cfg.Network.ServiceCIDRs)
	return except
}

func networkPolicyAllowAllExceptV6(denyCIDRs []string, cfg *platform.Config) []string {
	except := ipv6CIDRs(denyCIDRs)
	addExcept := func(cidrs []string) {
		for _, c := range ipv6CIDRs(cidrs) {
			if c != "" && !slices.Contains(except, c) {
				except = append(except, c)
			}
		}
	}
	if cfg != nil {
		for _, r := range cfg.Network.IntranetCIDRs {
			addExcept([]string{r.CIDR})
		}
		addExcept(cfg.Network.PodCIDRs)
		addExcept(cfg.Network.ServiceCIDRs)
	}
	return except
}

func networkPolicyNodeAccessRule(cfg *platform.Config) *networkingv1.NetworkPolicyEgressRule {
	if len(cfg.Network.NodeIPs) == 0 {
		return nil
	}
	nodePeers := make([]networkingv1.NetworkPolicyPeer, 0, len(cfg.Network.NodeIPs))
	for _, rawIP := range cfg.Network.NodeIPs {
		ip := strings.TrimSpace(rawIP)
		if ip == "" {
			continue
		}
		cidr := ip + "/32"
		if addr, err := netip.ParseAddr(ip); err == nil && addr.Is6() {
			cidr = ip + "/128"
		}
		nodePeers = append(nodePeers, networkingv1.NetworkPolicyPeer{
			IPBlock: &networkingv1.IPBlock{CIDR: cidr},
		})
	}
	if len(nodePeers) == 0 {
		return nil
	}
	tcp := corev1.ProtocolTCP
	apiPort := intstr.FromInt32(6443)
	httpsPort := intstr.FromInt32(443)
	nodePorts := []networkingv1.NetworkPolicyPort{
		{Protocol: &tcp, Port: &apiPort},
		{Protocol: &tcp, Port: &httpsPort},
	}
	if cfg.Ingress.Port > 0 && cfg.Ingress.Port != 443 && cfg.Ingress.Port != 6443 {
		ingPort := intstr.FromInt32(int32(cfg.Ingress.Port))
		nodePorts = append(nodePorts, networkingv1.NetworkPolicyPort{Protocol: &tcp, Port: &ingPort})
	}
	return &networkingv1.NetworkPolicyEgressRule{To: nodePeers, Ports: nodePorts}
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

func effectiveDeniedNodePorts(cfg *platform.Config) []string {
	if cfg == nil {
		return nil
	}
	if len(cfg.Network.DeniedNodePorts) > 0 {
		return cfg.Network.DeniedNodePorts
	}
	if len(cfg.Network.NodeCIDRs) > 0 {
		return platform.DefaultDeniedNodePorts()
	}
	return nil
}

func ciliumTCPPorts(specs []string) []any {
	out := make([]any, 0, len(specs))
	for _, raw := range specs {
		start, end, err := platform.ParsePortRange(raw)
		if err != nil {
			continue
		}
		p := map[string]any{
			keyPort:     fmt.Sprintf("%d", start),
			keyProtocol: protoTCP,
		}
		if end > start {
			p[keyEndPort] = int64(end)
		}
		out = append(out, p)
	}
	return out
}

func buildCiliumEgressDeny(net v1.WorkspaceNetworkSpec, cfg *platform.Config) []any {
	var out []any
	coveredWithoutExcept := map[string]bool{}
	if cfg != nil {
		for _, r := range cfg.Network.IntranetCIDRs {
			cidr := strings.TrimSpace(r.CIDR)
			if cidr == "" {
				continue
			}
			out = append(out, map[string]any{
				keyToCIDRSet: []any{toCIDRRule(cidr, r.Except)},
			})
			if len(r.Except) == 0 {
				coveredWithoutExcept[cidr] = true
			}
		}
	}
	for _, cidr := range effectiveEgressDenyCIDRs(net, cfg) {
		if coveredWithoutExcept[cidr] {
			continue
		}
		out = append(out, map[string]any{keyToCIDR: []any{cidr}})
	}
	if denyPorts := ciliumTCPPorts(effectiveDeniedNodePorts(cfg)); len(denyPorts) > 0 {
		// Cilium matches local/remote cluster nodes by reserved entity identity
		// rather than CIDR, so deny node management ports by entity as well as CIDR.
		out = append(out, map[string]any{
			keyToEntities: []any{entityHost, "remote-node", entityKubeAPIServer},
			keyToPorts:    []any{map[string]any{keyPorts: denyPorts}},
		})
		for _, rawCIDR := range cfg.Network.NodeCIDRs {
			cidr := strings.TrimSpace(rawCIDR)
			if cidr == "" {
				continue
			}
			out = append(out, map[string]any{
				keyToCIDRSet: []any{toCIDRRule(cidr, nil)},
				keyToPorts:   []any{map[string]any{keyPorts: denyPorts}},
			})
		}
	}
	return out
}

func deleteCiliumPolicyNamed(ctx context.Context, c client.Client, ns, name string) error {
	cnp := &unstructured.Unstructured{}
	cnp.SetGroupVersionKind(kf.CiliumNetworkPolicyGVK)
	cnp.SetName(name)
	cnp.SetNamespace(ns)
	err := c.Delete(ctx, cnp)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil
	}
	return err
}

const annotationMultiNetworkPolicyFor = "k8s.v1.cni.cncf.io/policy-for"

func buildMultiNetworkPolicy(
	ns, policyFor string,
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
				if allowed == "" {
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
						"key":      corev1.LabelMetadataName,
						"operator": string(metav1.LabelSelectorOpIn),
						"values":   vals,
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
	u.SetGroupVersionKind(kf.MultiNetworkPolicyGVK)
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
	mnp.SetGroupVersionKind(kf.MultiNetworkPolicyGVK)
	mnp.SetName(name)
	mnp.SetNamespace(ns)
	err := c.Delete(ctx, mnp)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil
	}
	return err
}
