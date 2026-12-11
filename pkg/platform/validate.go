package platform

import (
	"encoding/json"
	"fmt"
	"net/netip"
	"net/url"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/scclabs/workspace/pkg/naming"
)

func validateCIDRSlice(field string, vals []string) error {
	for i, raw := range vals {
		v := strings.TrimSpace(raw)
		if _, err := netip.ParsePrefix(v); err != nil {
			return fmt.Errorf("%s[%d] %q: %w", field, i, raw, err)
		}
		vals[i] = v
	}
	return nil
}

func validateDNSLabelSlice(field string, vals []string) error {
	for i, raw := range vals {
		v := strings.TrimSpace(raw)
		if v == "" {
			return fmt.Errorf("%s[%d]: must not be empty", field, i)
		}
		if errs := validation.IsDNS1123Label(v); len(errs) > 0 {
			return fmt.Errorf("%s[%d] %q: %s", field, i, raw, errs[0])
		}
		vals[i] = v
	}
	return nil
}

func hasUnsafePathSegment(p string) bool {
	if strings.ContainsRune(p, '\x00') || strings.ContainsRune(p, '\\') {
		return true
	}
	for seg := range strings.SplitSeq(p, "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}

func validateStorageConfig(s *StorageConfig) error {
	if err := validateSharedDatasets(s.SharedDatasets); err != nil {
		return err
	}
	for i := range s.CSIConfigMasks {
		r := &s.CSIConfigMasks[i]
		r.Provisioner = strings.TrimSpace(r.Provisioner)
		r.StorageClassPrefix = strings.TrimSpace(r.StorageClassPrefix)
		r.ConfigMapName = strings.TrimSpace(r.ConfigMapName)
		r.MountSubPath = strings.TrimSpace(r.MountSubPath)
		r.MaskFileName = strings.TrimSpace(r.MaskFileName)
		if r.Provisioner == "" && r.StorageClassPrefix == "" {
			return fmt.Errorf("storage.csiConfigMasks[%d]: provisioner or storageClassPrefix is required", i)
		}
		if r.ConfigMapName == "" {
			return fmt.Errorf("storage.csiConfigMasks[%d].configMapName is required", i)
		}
		if errs := validation.IsDNS1123Subdomain(r.ConfigMapName); len(errs) > 0 {
			return fmt.Errorf("storage.csiConfigMasks[%d].configMapName %q: %s", i, r.ConfigMapName, errs[0])
		}
		if r.MountSubPath == "" || hasUnsafePathSegment(r.MountSubPath) {
			return fmt.Errorf("storage.csiConfigMasks[%d].mountSubPath %q is invalid", i, r.MountSubPath)
		}
		if r.MaskFileName == "" || strings.Contains(r.MaskFileName, "/") || hasUnsafePathSegment(r.MaskFileName) {
			return fmt.Errorf("storage.csiConfigMasks[%d].maskFileName %q is invalid", i, r.MaskFileName)
		}
	}
	return nil
}

func validateRegistryConfig(r *RegistryConfig) error {
	for i, raw := range r.ReservedProjects {
		v := strings.TrimSpace(raw)
		if v == "" {
			return fmt.Errorf("registry.reservedProjects[%d]: must not be empty", i)
		}
		r.ReservedProjects[i] = v
	}
	return nil
}

func validateSecurityConfig(s *SecurityConfig) error {
	if err := validateDNSLabelSlice("security.trustedControllerNamespaces", s.TrustedControllerNamespaces); err != nil {
		return err
	}
	for i, raw := range s.BlockedSharedSecretNames {
		v := strings.TrimSpace(raw)
		if v == "" {
			return fmt.Errorf("security.blockedSharedSecretNames[%d]: must not be empty", i)
		}
		s.BlockedSharedSecretNames[i] = v
	}
	return nil
}

func validateComputeConfig(c *ComputeConfig) error {
	c.DefaultQueue = strings.TrimSpace(c.DefaultQueue)
	switch c.DefaultQueue {
	case "", queueNameOnDemand, queueNameSpot:
	default:
		return fmt.Errorf("invalid compute.defaultQueue %q: must be ondemand or spot", c.DefaultQueue)
	}
	if c.DefaultQueue == queueNameOnDemand && !c.EffectiveOnDemandEnabled() {
		return fmt.Errorf("compute.defaultQueue cannot be ondemand when compute.ondemandEnabled is false")
	}
	if len(c.DefaultTopologyLevels) > maxTopologyLevels {
		return fmt.Errorf(
			"compute.defaultTopologyLevels has %d entries; max is %d",
			len(c.DefaultTopologyLevels), maxTopologyLevels,
		)
	}
	seenLevels := make(map[string]struct{}, len(c.DefaultTopologyLevels))
	for i, raw := range c.DefaultTopologyLevels {
		v := strings.TrimSpace(raw)
		if v == "" || strings.ContainsAny(v, " \t\r\n") || len(validation.IsQualifiedName(v)) > 0 {
			return fmt.Errorf("compute.defaultTopologyLevels[%d] %q: must be a valid Kubernetes label key", i, raw)
		}
		if _, dup := seenLevels[v]; dup {
			return fmt.Errorf("compute.defaultTopologyLevels[%d] %q: duplicate topology level", i, v)
		}
		seenLevels[v] = struct{}{}
		c.DefaultTopologyLevels[i] = v
	}
	return nil
}

const secretTypeHelmReleaseV1 corev1.SecretType = "helm.sh/release.v1"

func isReservedSharedSecretName(name string) bool {
	switch name {
	case naming.RegistryPullSecretName,
		naming.RegistryPushSecretName,
		naming.NamespaceRegistryPullSecretName,
		naming.NamespaceRegistryPushSecretName,
		ConfigMapName:
		return true
	}
	return strings.HasPrefix(name, "default-token-")
}

func isBlockedSharedSourceSecretName(name string) bool {
	if name == "workspace-harbor" || isReservedSharedSecretName(name) {
		return true
	}
	return strings.HasSuffix(name, "-webhook-server-cert") ||
		strings.HasSuffix(name, "-metrics-server-cert")
}

// ValidateSharedSecretSource rejects sensitive, internal, or unapproved source
// Secrets before the Workspace controller mirrors them into tenant namespaces.
// Every mirrored Secret — including Secrets in platformNS — must explicitly
// carry label workspace.scclabs.dev/shareable="true". Optional blockedNames
// (e.g. cfg.Security.BlockedSharedSecretNames...) are rejected in addition to
// the built-in reserved Secret names.
func ValidateSharedSecretSource(src *corev1.Secret, platformNS string, blockedNames ...string) error {
	if src == nil {
		return fmt.Errorf("source Secret is nil")
	}
	switch src.Type {
	case corev1.SecretTypeServiceAccountToken,
		corev1.SecretTypeBootstrapToken,
		secretTypeHelmReleaseV1:
		return fmt.Errorf("secret type %q cannot be mirrored as a shared resource", src.Type)
	}
	if strings.HasPrefix(string(src.Type), "helm.sh/release.") {
		return fmt.Errorf("secret type %q cannot be mirrored as a shared resource", src.Type)
	}
	if src.Labels[naming.LabelPlatformSecret] == "true" {
		return fmt.Errorf("secret carries %s=true and cannot be mirrored", naming.LabelPlatformSecret)
	}
	if src.Labels[naming.LabelManagedBy] == naming.ManagedBy {
		return fmt.Errorf("secret is managed by %s and cannot be re-mirrored", naming.ManagedBy)
	}
	if isBlockedSharedSourceSecretName(src.Name) {
		return fmt.Errorf("secret name %q is reserved and cannot be mirrored", src.Name)
	}
	for _, raw := range blockedNames {
		if b := strings.TrimSpace(raw); b != "" && src.Name == b {
			return fmt.Errorf("secret name %q is blocked by security policy and cannot be mirrored", src.Name)
		}
	}
	if src.Labels[naming.LabelShareable] != "true" {
		if src.Namespace != "" && platformNS != "" && src.Namespace != platformNS {
			return fmt.Errorf(
				"cross-namespace secret in %q requires opt-in label %s=true to be mirrored",
				src.Namespace, naming.LabelShareable,
			)
		}
		return fmt.Errorf("secret requires opt-in label %s=true to be mirrored", naming.LabelShareable)
	}
	return nil
}

func isReservedSharedConfigMapName(name string) bool {
	return name == naming.JuiceFSMaskConfigMapName || name == "kube-root-ca.crt" || name == ConfigMapName
}

func validateSharedObjectRefs(kind string, refs []SharedObjectRef, isSecret bool) error {
	seenTargets := make(map[string]struct{}, len(refs))
	for i := range refs {
		ref := &refs[i]
		ref.Name = strings.TrimSpace(ref.Name)
		ref.Namespace = strings.TrimSpace(ref.Namespace)
		ref.TargetName = strings.TrimSpace(ref.TargetName)
		if ref.Name == "" {
			return fmt.Errorf("sharedResources.%s[%d].name is required", kind, i)
		}
		if errs := validation.IsDNS1123Subdomain(ref.Name); len(errs) > 0 {
			return fmt.Errorf("sharedResources.%s[%d].name %q: %s", kind, i, ref.Name, errs[0])
		}
		if ref.Namespace != "" {
			if errs := validation.IsDNS1123Label(ref.Namespace); len(errs) > 0 {
				return fmt.Errorf("sharedResources.%s[%d].namespace %q: %s", kind, i, ref.Namespace, errs[0])
			}
		}
		if ref.TargetName != "" {
			if errs := validation.IsDNS1123Subdomain(ref.TargetName); len(errs) > 0 {
				return fmt.Errorf("sharedResources.%s[%d].targetName %q: %s", kind, i, ref.TargetName, errs[0])
			}
		}
		target := ref.EffectiveTargetName()
		if _, dup := seenTargets[target]; dup {
			return fmt.Errorf("sharedResources.%s[%d]: duplicate targetName %q", kind, i, target)
		}
		seenTargets[target] = struct{}{}
		if isSecret {
			if isReservedSharedSecretName(target) {
				return fmt.Errorf("sharedResources.%s[%d]: targetName %q is reserved by the platform", kind, i, target)
			}
		} else {
			if ref.AttachImagePullSecret {
				return fmt.Errorf("sharedResources.%s[%d]: attachImagePullSecret is only valid for secrets", kind, i)
			}
			if isReservedSharedConfigMapName(target) {
				return fmt.Errorf("sharedResources.%s[%d]: targetName %q is reserved by the platform", kind, i, target)
			}
		}
	}
	return nil
}

func validateSharedResources(sr *SharedResourcesConfig) error {
	if err := validateSharedObjectRefs("configMaps", sr.ConfigMaps, false); err != nil {
		return err
	}
	return validateSharedObjectRefs("secrets", sr.Secrets, true)
}

func validateGPUConfig(g *GPUConfig) error {
	seen := make(map[string]struct{}, len(g.ResourceNames))
	for i, raw := range g.ResourceNames {
		v := strings.TrimSpace(raw)
		switch v {
		case "", string(corev1.ResourceCPU), string(corev1.ResourceMemory), string(corev1.ResourceEphemeralStorage):
			return fmt.Errorf("gpu.resourceNames[%d] %q: must be a vendor extended resource containing '/'", i, raw)
		}
		if !strings.Contains(v, "/") || len(validation.IsQualifiedName(v)) > 0 {
			return fmt.Errorf(
				"gpu.resourceNames[%d] %q: must be a valid extended resource name containing '/'",
				i, raw,
			)
		}
		if strings.HasPrefix(v, "rdma/") || strings.HasPrefix(v, "kubernetes.io/") {
			return fmt.Errorf("gpu.resourceNames[%d] %q: must not use reserved prefix", i, raw)
		}
		if _, dup := seen[v]; dup {
			return fmt.Errorf("gpu.resourceNames[%d] %q: duplicate resource name", i, v)
		}
		seen[v] = struct{}{}
		g.ResourceNames[i] = v
	}
	return nil
}

// validateEgressProfiles validates the Tier 0 egress profile catalog. Profile
// names are DNS labels so they can be projected onto Namespace labels.
func validateEgressProfiles(profiles map[string]EgressProfile) error {
	proxyOwner := ""
	for name, profile := range profiles {
		field := "network.egressProfiles." + name
		if errs := validation.IsDNS1123Label(name); len(errs) > 0 {
			return fmt.Errorf("%s: profile name %q: %s", field, name, errs[0])
		}
		for i, raw := range profile.Domains {
			v := strings.TrimSpace(raw)
			if v == "" {
				return fmt.Errorf("%s.domains[%d]: must not be empty", field, i)
			}
			if strings.ContainsAny(v, " \t\r\n/") {
				return fmt.Errorf("%s.domains[%d] %q: must be a DNS name or wildcard pattern", field, i, raw)
			}
			profile.Domains[i] = v
		}
		if err := validateCIDRSlice(field+".cidrs", profile.CIDRs); err != nil {
			return err
		}
		if len(profile.Ports) > maxEgressProfilePorts {
			return fmt.Errorf("%s.ports has %d entries; max is %d", field, len(profile.Ports), maxEgressProfilePorts)
		}
		seenPorts := make(map[int32]struct{}, len(profile.Ports))
		for i, port := range profile.Ports {
			if port < 1 || port > 65535 {
				return fmt.Errorf("%s.ports[%d]: port %d must be between 1 and 65535", field, i, port)
			}
			if _, dup := seenPorts[port]; dup {
				return fmt.Errorf("%s.ports[%d]: duplicate port %d", field, i, port)
			}
			seenPorts[port] = struct{}{}
		}
		if len(profile.Ports) > 0 && len(profile.CIDRs) == 0 {
			return fmt.Errorf("%s.ports requires at least one cidr", field)
		}
		profile.HTTPProxy = strings.TrimSpace(profile.HTTPProxy)
		profile.NoProxy = strings.TrimSpace(profile.NoProxy)
		if profile.HTTPProxy != "" {
			u, err := url.Parse(profile.HTTPProxy)
			if err != nil || (u.Scheme != schemeHTTP && u.Scheme != schemeHTTPS) || u.Host == "" {
				return fmt.Errorf("%s.httpProxy %q: must be an absolute http(s) URL", field, profile.HTTPProxy)
			}
			if proxyOwner != "" {
				return fmt.Errorf(
					"%s.httpProxy: profiles %q and %q both define httpProxy; a namespace may reference only one proxy profile",
					field, proxyOwner, name,
				)
			}
			proxyOwner = name
		}
		profiles[name] = profile
	}
	return nil
}

// validateSharedDatasets validates the read-only shared dataset catalog.
func validateSharedDatasets(datasets []SharedDatasetConfig) error {
	seen := make(map[string]struct{}, len(datasets))
	for i := range datasets {
		d := &datasets[i]
		d.Name = strings.TrimSpace(d.Name)
		d.StorageClassName = strings.TrimSpace(d.StorageClassName)
		d.VolumeHandle = strings.TrimSpace(d.VolumeHandle)
		d.Size = strings.TrimSpace(d.Size)
		d.AccessMode = strings.TrimSpace(d.AccessMode)
		field := fmt.Sprintf("storage.sharedDatasets[%d]", i)
		if errs := validation.IsDNS1123Label(d.Name); len(errs) > 0 {
			return fmt.Errorf("%s.name %q: %s", field, d.Name, errs[0])
		}
		if _, dup := seen[d.Name]; dup {
			return fmt.Errorf("%s.name %q: duplicate dataset", field, d.Name)
		}
		seen[d.Name] = struct{}{}
		if d.StorageClassName == "" || d.VolumeHandle == "" {
			return fmt.Errorf("%s: storageClassName and volumeHandle are required", field)
		}
		if d.Size != "" {
			if _, err := resource.ParseQuantity(d.Size); err != nil {
				return fmt.Errorf("%s.size %q: %w", field, d.Size, err)
			}
		}
		if d.AccessMode == "" {
			d.AccessMode = "ReadOnlyMany"
		}
		if d.AccessMode != "ReadOnlyMany" && d.AccessMode != "ReadOnlyOnce" {
			return fmt.Errorf("%s.accessMode %q: shared datasets must be ReadOnlyMany or ReadOnlyOnce", field, d.AccessMode)
		}
	}
	return nil
}

// validateResourcePoolConfig validates node health matchers.
func validateResourcePoolConfig(rp *ResourcePoolConfig) error {
	for i := range rp.UnhealthyNodeConditions {
		c := &rp.UnhealthyNodeConditions[i]
		c.Type = strings.TrimSpace(c.Type)
		c.Status = strings.TrimSpace(c.Status)
		c.Reason = strings.TrimSpace(c.Reason)
		if c.Type == "" || strings.ContainsAny(c.Type, " \t\r\n") {
			return fmt.Errorf("resourcePool.unhealthyNodeConditions[%d].type %q is invalid", i, c.Type)
		}
		if c.Status == "" {
			c.Status = string(corev1.ConditionTrue)
		}
		switch corev1.ConditionStatus(c.Status) {
		case corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionUnknown:
		default:
			return fmt.Errorf(
				"resourcePool.unhealthyNodeConditions[%d].status %q: must be True, False, or Unknown", i, c.Status,
			)
		}
	}
	seen := make(map[string]struct{}, len(rp.UnhealthyNodeLabels))
	for key, val := range rp.UnhealthyNodeLabels {
		if errs := validation.IsQualifiedName(key); len(errs) > 0 {
			return fmt.Errorf("resourcePool.unhealthyNodeLabels %q: %s", key, errs[0])
		}
		if _, dup := seen[key]; dup {
			return fmt.Errorf("resourcePool.unhealthyNodeLabels %q: duplicate label key", key)
		}
		seen[key] = struct{}{}
		if errs := validation.IsValidLabelValue(val); len(errs) > 0 {
			return fmt.Errorf("resourcePool.unhealthyNodeLabels[%q] %q: %s", key, val, errs[0])
		}
	}
	return nil
}

func validateNetworkConfig(n *Network) error {
	if err := validateDNSLabelSlice("network.reservedNamespaces", n.ReservedNamespaces); err != nil {
		return err
	}
	if err := validateEgressProfiles(n.EgressProfiles); err != nil {
		return err
	}
	for i := range n.IntranetCIDRs {
		r := &n.IntranetCIDRs[i]
		r.CIDR = strings.TrimSpace(r.CIDR)
		if _, err := netip.ParsePrefix(r.CIDR); err != nil {
			return fmt.Errorf("network.intranetCIDRs[%d].cidr %q: %w", i, r.CIDR, err)
		}
		if err := validateCIDRSlice(fmt.Sprintf("network.intranetCIDRs[%d].except", i), r.Except); err != nil {
			return err
		}
	}
	for _, list := range []struct {
		name string
		vals []string
	}{
		{"network.defaultEgressDenyCIDRs", n.DefaultEgressDenyCIDRs},
		{"network.allowedEgressCIDRs", n.AllowedEgressCIDRs},
		{"network.clusterCIDRs", n.ClusterCIDRs},
		{"network.nodeCIDRs", n.NodeCIDRs},
		{"network.podCIDRs", n.PodCIDRs},
		{"network.serviceCIDRs", n.ServiceCIDRs},
	} {
		if err := validateCIDRSlice(list.name, list.vals); err != nil {
			return err
		}
	}
	for i, raw := range n.NodeIPs {
		v := strings.TrimSpace(raw)
		if _, err := netip.ParseAddr(v); err != nil {
			return fmt.Errorf("network.nodeIPs[%d] %q: %w", i, raw, err)
		}
		n.NodeIPs[i] = v
	}
	for i, raw := range n.DeniedNodePorts {
		v := strings.TrimSpace(raw)
		if _, _, err := ParsePortRange(v); err != nil {
			return fmt.Errorf("network.deniedNodePorts[%d]: %w", i, err)
		}
		n.DeniedNodePorts[i] = v
	}
	for i, raw := range n.RoCEPolicyFor {
		ref, ok := normalizeNamespacedNADRef(raw)
		if !ok {
			return fmt.Errorf("network.rocePolicyFor[%d] %q: must be namespace-qualified <namespace>/<name>", i, raw)
		}
		n.RoCEPolicyFor[i] = ref
	}
	return nil
}

func splitCIDRs(cidrs []string) (v4, v6 []string, prefixes []netip.Prefix) {
	if len(cidrs) == 0 {
		return nil, nil, nil
	}
	prefixes = make([]netip.Prefix, 0, len(cidrs))
	for _, raw := range cidrs {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		p, err := netip.ParsePrefix(s)
		if err != nil {
			continue
		}
		prefixes = append(prefixes, p)
		if p.Addr().Is6() {
			v6 = append(v6, s)
		} else {
			v4 = append(v4, s)
		}
	}
	return v4, v6, prefixes
}

func appendUniqueStrings(dst, src []string) []string {
	for _, s := range src {
		if s != "" && !slices.Contains(dst, s) {
			dst = append(dst, s)
		}
	}
	return dst
}

func buildParsedNetworkCache(n *Network, ing *Ingress) *parsedNetworkCache {
	nc := &parsedNetworkCache{}
	nc.defaultEgressDenyV4, nc.defaultEgressDenyV6, nc.defaultEgressDenyPrefix = splitCIDRs(n.DefaultEgressDenyCIDRs)
	nc.allowedEgressV4, nc.allowedEgressV6, nc.allowedEgressPrefix = splitCIDRs(n.AllowedEgressCIDRs)
	nc.nodeCIDRsV4, nc.nodeCIDRsV6, _ = splitCIDRs(n.NodeCIDRs)
	nc.ingressCIDRsV4, nc.ingressCIDRsV6, _ = splitCIDRs(ing.CIDRs)

	podV4, podV6, _ := splitCIDRs(n.PodCIDRs)
	clusterV4, clusterV6, _ := splitCIDRs(n.ClusterCIDRs)
	svcV4, svcV6, _ := splitCIDRs(n.ServiceCIDRs)

	nc.allowAllExceptV4 = appendUniqueStrings(nc.allowAllExceptV4, nc.defaultEgressDenyV4)
	nc.allowAllExceptV6 = appendUniqueStrings(nc.allowAllExceptV6, nc.defaultEgressDenyV6)
	hasIntranetV6 := false
	for _, r := range n.IntranetCIDRs {
		if p, err := netip.ParsePrefix(strings.TrimSpace(r.CIDR)); err == nil {
			s := strings.TrimSpace(r.CIDR)
			if p.Addr().Is6() {
				hasIntranetV6 = true
				nc.allowAllExceptV6 = appendUniqueStrings(nc.allowAllExceptV6, []string{s})
			} else {
				nc.allowAllExceptV4 = appendUniqueStrings(nc.allowAllExceptV4, []string{s})
			}
		}
		for _, ex := range r.Except {
			if p, err := netip.ParsePrefix(strings.TrimSpace(ex)); err == nil && p.Addr().Is6() {
				hasIntranetV6 = true
			}
		}
	}
	nc.allowAllExceptV4 = appendUniqueStrings(nc.allowAllExceptV4, clusterV4)
	nc.allowAllExceptV4 = appendUniqueStrings(nc.allowAllExceptV4, podV4)
	nc.allowAllExceptV4 = appendUniqueStrings(nc.allowAllExceptV4, svcV4)
	nc.allowAllExceptV6 = appendUniqueStrings(nc.allowAllExceptV6, clusterV6)
	nc.allowAllExceptV6 = appendUniqueStrings(nc.allowAllExceptV6, podV6)
	nc.allowAllExceptV6 = appendUniqueStrings(nc.allowAllExceptV6, svcV6)

	if len(n.NodeIPs) > 0 {
		nc.nodeIPCIDRs = make([]string, 0, len(n.NodeIPs))
		for _, raw := range n.NodeIPs {
			ip := strings.TrimSpace(raw)
			addr, err := netip.ParseAddr(ip)
			if err != nil {
				continue
			}
			if addr.Is6() {
				nc.nodeIPCIDRs = append(nc.nodeIPCIDRs, ip+"/128")
				nc.hasIPv6 = true
			} else {
				nc.nodeIPCIDRs = append(nc.nodeIPCIDRs, ip+"/32")
			}
		}
	}

	rawPorts := n.DeniedNodePorts
	if len(rawPorts) == 0 && len(n.NodeCIDRs) > 0 {
		rawPorts = DefaultDeniedNodePorts()
	}
	if len(rawPorts) > 0 {
		nc.deniedNodePorts = make([]PortRange, 0, len(rawPorts))
		for _, raw := range rawPorts {
			if start, end, err := ParsePortRange(raw); err == nil {
				nc.deniedNodePorts = append(nc.deniedNodePorts, PortRange{Start: start, End: end})
			}
		}
	}

	nc.hasIPv6 = nc.hasIPv6 ||
		hasIntranetV6 ||
		len(nc.defaultEgressDenyV6) > 0 ||
		len(nc.allowedEgressV6) > 0 ||
		len(nc.nodeCIDRsV6) > 0 ||
		len(nc.ingressCIDRsV6) > 0 ||
		len(clusterV6) > 0 ||
		len(podV6) > 0 ||
		len(svcV6) > 0
	return nc
}

// normalizeNamespacedNADRef trims whitespace, strips an optional @ifname suffix,
// and verifies the remaining string is a namespace-qualified "<namespace>/<name>".
func normalizeNamespacedNADRef(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	if before, _, ok := strings.Cut(s, "@"); ok {
		s = strings.TrimSpace(before)
	}
	ns, name, ok := strings.Cut(s, "/")
	if !ok {
		return "", false
	}
	ns, name = strings.TrimSpace(ns), strings.TrimSpace(name)
	if ns == "" || name == "" || strings.Contains(name, "/") ||
		strings.ContainsAny(ns, " \t\r\n,") || strings.ContainsAny(name, " \t\r\n,") {
		return "", false
	}
	return ns + "/" + name, true
}

// EffectiveRoCEPolicyFor returns the comma-separated namespace-qualified Multus
// NetworkAttachmentDefinition list for MultiNetworkPolicy k8s.v1.cni.cncf.io/policy-for.
// Explicit network.rocePolicyFor takes precedence; otherwise namespace-qualified entries
// are derived from instanceTypes.rdma.annotations["k8s.v1.cni.cncf.io/networks"].
func (c *Config) EffectiveRoCEPolicyFor() string {
	if c == nil {
		return ""
	}
	var out []string
	add := func(ref string) {
		if ref != "" && !slices.Contains(out, ref) {
			out = append(out, ref)
		}
	}
	if len(c.Network.RoCEPolicyFor) > 0 {
		for _, raw := range c.Network.RoCEPolicyFor {
			if ref, ok := normalizeNamespacedNADRef(raw); ok {
				add(ref)
			}
		}
		return strings.Join(out, ",")
	}
	raw := strings.TrimSpace(c.InstanceTypes.RDMA.Annotations[multusNetworksAnnotation])
	if raw == "" {
		return ""
	}
	if strings.HasPrefix(raw, "[") {
		var specs []struct {
			Name      string `json:"name"`
			Namespace string `json:"namespace"`
		}
		if err := json.Unmarshal([]byte(raw), &specs); err == nil {
			for _, item := range specs {
				if ref, ok := normalizeNamespacedNADRef(item.Namespace + "/" + item.Name); ok {
					add(ref)
				}
			}
			return strings.Join(out, ",")
		}
	}
	for entry := range strings.SplitSeq(raw, ",") {
		if ref, ok := normalizeNamespacedNADRef(entry); ok {
			add(ref)
		}
	}
	return strings.Join(out, ",")
}

func validateDefaultQuota(q DefaultQuota) error {
	for _, f := range []struct {
		name string
		val  *int32
	}{
		{"defaultQuota.persistentVolumeClaims", q.PersistentVolumeClaims},
		{"defaultQuota.services", q.Services},
		{"defaultQuota.secrets", q.Secrets},
		{"defaultQuota.configMaps", q.ConfigMaps},
		{"defaultQuota.nodePorts", q.NodePorts},
		{"defaultQuota.loadBalancers", q.LoadBalancers},
	} {
		if f.val != nil && *f.val < 0 {
			return fmt.Errorf("%s must be >= 0, got %d", f.name, *f.val)
		}
	}
	return nil
}

// normalize trims trailing slashes and rejects anything but absolute http(s) URLs,
// so a typo never lands in every workspace status.
func (o *Observability) normalize() error {
	for _, f := range []struct {
		name string
		val  *string
	}{
		{"observability.metricsGatewayURL", &o.MetricsGatewayURL},
		{"observability.logsGatewayURL", &o.LogsGatewayURL},
		{"observability.grafanaURL", &o.GrafanaURL},
	} {
		v := strings.TrimRight(strings.TrimSpace(*f.val), "/")
		if v == "" {
			*f.val = ""
			continue
		}
		u, err := url.Parse(v)
		if err != nil || (u.Scheme != schemeHTTP && u.Scheme != schemeHTTPS) || u.Host == "" ||
			u.RawQuery != "" || u.Fragment != "" || u.User != nil {
			return fmt.Errorf("%s must be an absolute http(s) URL without query, fragment or userinfo, got %q", f.name, *f.val)
		}
		*f.val = v
	}
	return nil
}
