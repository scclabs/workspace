package platform

import (
	"encoding/json"
	"fmt"
	"net/netip"
	"net/url"
	"path"
	"slices"
	"strings"
	"unicode"

	corev1 "k8s.io/api/core/v1"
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
		cleanedSubPath := path.Clean(strings.TrimLeft(r.MountSubPath, "/"))
		if r.MountSubPath == "" || hasUnsafePathSegment(r.MountSubPath) ||
			cleanedSubPath == "" || cleanedSubPath == "." || cleanedSubPath == ".." || strings.HasPrefix(cleanedSubPath, "../") {
			return fmt.Errorf("storage.csiConfigMasks[%d].mountSubPath %q is invalid", i, r.MountSubPath)
		}
		if r.MaskFileName == "" || r.MaskFileName == "." || r.MaskFileName == ".." ||
			strings.Contains(r.MaskFileName, "/") || hasUnsafePathSegment(r.MaskFileName) {
			return fmt.Errorf("storage.csiConfigMasks[%d].maskFileName %q is invalid", i, r.MaskFileName)
		}
	}
	return nil
}

func trimNonEmptyStrings(field string, items []string) error {
	for i, raw := range items {
		v := strings.TrimSpace(raw)
		if v == "" {
			return fmt.Errorf("%s[%d]: must not be empty", field, i)
		}
		items[i] = v
	}
	return nil
}

func isValidProtectedPVCSuffix(s string) bool {
	if len(s) < 2 {
		return false
	}
	for _, r := range s {
		isAllowed := (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '.'
		if !isAllowed {
			return false
		}
	}
	return true
}

func validateDomainPrefix(field, raw string, forbidPlatformCore bool) (string, error) {
	v := strings.TrimSpace(raw)
	if !strings.HasSuffix(v, "/") {
		return "", fmt.Errorf("%s %q: must be a DNS domain prefix ending in '/'", field, raw)
	}
	domain := strings.TrimSuffix(v, "/")
	if domain == "" || len(validation.IsDNS1123Subdomain(domain)) > 0 {
		return "", fmt.Errorf("%s %q: must be a valid DNS domain prefix ending in '/'", field, raw)
	}
	if v == "kubernetes.io/" || v == "k8s.io/" ||
		strings.HasSuffix(v, ".kubernetes.io/") || strings.HasSuffix(v, ".k8s.io/") {
		return "", fmt.Errorf("%s %q: must not target reserved Kubernetes core prefixes", field, raw)
	}
	if forbidPlatformCore &&
		(v == "workspace.scclabs.dev/" || v == "security.workspace.scclabs.dev/" || v == "kueue.x-k8s.io/") {
		return "", fmt.Errorf("%s %q: must not override reserved platform prefixes", field, raw)
	}
	return v, nil
}

func validateSecurityConfig(s *SecurityConfig) error {
	if err := validateDNSLabelSlice("security.trustedControllerNamespaces", s.TrustedControllerNamespaces); err != nil {
		return err
	}
	for _, check := range []struct {
		field string
		items []string
	}{
		{"security.blockedSharedSecretNames", s.BlockedSharedSecretNames},
		{"security.protectedMetadataPrefixes", s.ProtectedMetadataPrefixes},
		{"security.protectedManagedBy", s.ProtectedManagedBy},
		{"security.reservedSecretNames", s.ReservedSecretNames},
		{"security.reservedSecretPrefixes", s.ReservedSecretPrefixes},
	} {
		if err := trimNonEmptyStrings(check.field, check.items); err != nil {
			return err
		}
	}
	for i, raw := range s.ExemptNamespaceSuffixes {
		v := strings.TrimSpace(raw)
		if v == "" || strings.ContainsAny(v, " \t\r\n/") {
			return fmt.Errorf("security.exemptNamespaceSuffixes[%d] %q is invalid", i, raw)
		}
		s.ExemptNamespaceSuffixes[i] = v
	}
	for i, raw := range s.ProtectedPVCSuffixes {
		v := strings.TrimSpace(raw)
		if !isValidProtectedPVCSuffix(v) {
			return fmt.Errorf(
				"security.protectedPVCSuffixes[%d] %q: must be at least 2 characters matching ^[a-z0-9.-]+$",
				i, raw,
			)
		}
		s.ProtectedPVCSuffixes[i] = v
	}
	for i, raw := range s.ProtectedPodAnnotationPrefixes {
		v, err := validateDomainPrefix(fmt.Sprintf("security.protectedPodAnnotationPrefixes[%d]", i), raw, false)
		if err != nil {
			return err
		}
		s.ProtectedPodAnnotationPrefixes[i] = v
	}
	seenCtrlPrefixes := make(map[string]struct{}, len(s.ControllerOwnedMetadataPrefixes))
	for i := range s.ControllerOwnedMetadataPrefixes {
		rule := &s.ControllerOwnedMetadataPrefixes[i]
		prefixField := fmt.Sprintf("security.controllerOwnedMetadataPrefixes[%d].prefix", i)
		p, err := validateDomainPrefix(prefixField, rule.Prefix, true)
		if err != nil {
			return err
		}
		if _, dup := seenCtrlPrefixes[p]; dup {
			return fmt.Errorf("security.controllerOwnedMetadataPrefixes[%d].prefix %q: duplicate prefix", i, p)
		}
		seenCtrlPrefixes[p] = struct{}{}
		rule.Prefix = p
		if len(rule.ControllerNamespaces) == 0 {
			return fmt.Errorf("security.controllerOwnedMetadataPrefixes[%d].controllerNamespaces: must not be empty", i)
		}
		fieldNS := fmt.Sprintf("security.controllerOwnedMetadataPrefixes[%d].controllerNamespaces", i)
		if err := validateDNSLabelSlice(fieldNS, rule.ControllerNamespaces); err != nil {
			return err
		}
		for j, ns := range rule.ControllerNamespaces {
			if ns == naming.AccountsNamespace || ns == naming.ManagersNamespace {
				return fmt.Errorf("%s[%d] %q: must not reference identity namespace", fieldNS, j, ns)
			}
		}
	}
	if err := validateDNSLabelSlice("security.agentViewHelperNamespaces", s.AgentViewHelperNamespaces); err != nil {
		return err
	}
	for i, ns := range s.AgentViewHelperNamespaces {
		if ns == naming.AccountsNamespace || ns == naming.ManagersNamespace {
			return fmt.Errorf("security.agentViewHelperNamespaces[%d] %q: must not reference identity namespace", i, ns)
		}
	}
	return nil
}

func validateComputeConfig(c *ComputeConfig) error {
	c.DefaultQueue = strings.TrimSpace(c.DefaultQueue)
	switch c.DefaultQueue {
	case "", naming.ReservedQueueName, queueNameOnDemand, queueNameSpot:
	default:
		return fmt.Errorf("invalid compute.defaultQueue %q: must be reserved, ondemand, or spot", c.DefaultQueue)
	}
	if c.DefaultQueue == naming.ReservedQueueName && !c.EffectiveReservedEnabled() {
		return fmt.Errorf("compute.defaultQueue cannot be reserved when compute.reservedEnabled is false")
	}
	if c.DefaultQueue == queueNameOnDemand && !c.EffectiveOnDemandEnabled() {
		return fmt.Errorf("compute.defaultQueue cannot be ondemand when compute.ondemandEnabled is false")
	}
	if c.DefaultQueue == queueNameSpot && !c.EffectiveSpotEnabled() {
		return fmt.Errorf("compute.defaultQueue cannot be spot when compute.spotEnabled is false")
	}
	for _, field := range []struct {
		name string
		val  *string
	}{
		{"compute.reservedQueueingStrategy", &c.ReservedQueueingStrategy},
		{"compute.ondemandQueueingStrategy", &c.OnDemandQueueingStrategy},
		{"compute.spotQueueingStrategy", &c.SpotQueueingStrategy},
	} {
		*field.val = strings.TrimSpace(*field.val)
		switch *field.val {
		case "", naming.QueueingStrategyBestEffortFIFO, naming.QueueingStrategyStrictFIFO:
		default:
			return fmt.Errorf(
				"invalid %s %q: must be %s or %s",
				field.name, *field.val, naming.QueueingStrategyBestEffortFIFO, naming.QueueingStrategyStrictFIFO,
			)
		}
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

func isReservedSharedSecretName(name string, extraReserved []string) bool {
	if name == ConfigMapName || name == "webhook-server-cert" || name == "metrics-server-cert" {
		return true
	}
	if strings.HasPrefix(name, "default-token-") {
		return true
	}
	for _, raw := range extraReserved {
		if r := strings.TrimSpace(raw); r != "" && name == r {
			return true
		}
	}
	return false
}

func isBlockedSharedSourceSecretName(name string, extraReserved, reservedPrefixes []string) bool {
	if isReservedSharedSecretName(name, extraReserved) {
		return true
	}
	for _, raw := range reservedPrefixes {
		if p := strings.TrimSpace(raw); p != "" && strings.HasPrefix(name, p) {
			return true
		}
	}
	return strings.HasSuffix(name, "-webhook-server-cert") ||
		strings.HasSuffix(name, "-metrics-server-cert")
}

// ValidateSharedSecretSourceWithPrefixes rejects sensitive, internal, or unapproved
// source Secrets before the Workspace controller mirrors them into tenant namespaces.
// Every mirrored Secret — including Secrets in platformNS — must explicitly carry
// label workspace.scclabs.dev/shareable="true". Optional blockedNames and
// reservedPrefixes are rejected in addition to the built-in reserved Secret names (SEC-16).
func ValidateSharedSecretSourceWithPrefixes(
	src *corev1.Secret, platformNS string, blockedNames, reservedPrefixes []string,
) error {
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
	if isBlockedSharedSourceSecretName(src.Name, blockedNames, reservedPrefixes) {
		return fmt.Errorf("secret name %q is reserved and cannot be mirrored", src.Name)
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

func isReservedSharedConfigMapName(name string, masks []CSIConfigMaskRule) bool {
	if name == "kube-root-ca.crt" || name == ConfigMapName {
		return true
	}
	for _, m := range masks {
		if m.ConfigMapName != "" && name == m.ConfigMapName {
			return true
		}
	}
	return false
}

func validateSharedObjectRefs(
	kind string,
	refs []SharedObjectRef,
	isSecret bool,
	reservedSecrets, reservedPrefixes []string,
	masks []CSIConfigMaskRule,
) error {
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
			if isBlockedSharedSourceSecretName(ref.Name, reservedSecrets, reservedPrefixes) {
				return fmt.Errorf("sharedResources.%s[%d]: source name %q is reserved by the platform", kind, i, ref.Name)
			}
			if isBlockedSharedSourceSecretName(target, reservedSecrets, reservedPrefixes) {
				return fmt.Errorf("sharedResources.%s[%d]: targetName %q is reserved by the platform", kind, i, target)
			}
		} else {
			if ref.AttachImagePullSecret {
				return fmt.Errorf("sharedResources.%s[%d]: attachImagePullSecret is only valid for secrets", kind, i)
			}
			if isReservedSharedConfigMapName(ref.Name, masks) {
				return fmt.Errorf("sharedResources.%s[%d]: source name %q is reserved by the platform", kind, i, ref.Name)
			}
			if isReservedSharedConfigMapName(target, masks) {
				return fmt.Errorf("sharedResources.%s[%d]: targetName %q is reserved by the platform", kind, i, target)
			}
		}
	}
	return nil
}

func validateSharedResources(
	sr *SharedResourcesConfig,
	reservedSecrets, reservedPrefixes []string,
	masks []CSIConfigMaskRule,
) error {
	err := validateSharedObjectRefs(
		"configMaps", sr.ConfigMaps, false, reservedSecrets, reservedPrefixes, masks,
	)
	if err != nil {
		return err
	}
	return validateSharedObjectRefs("secrets", sr.Secrets, true, reservedSecrets, reservedPrefixes, masks)
}

func isValidGPUVendorResourcePrefix(p string) bool {
	if p == "" || !strings.Contains(p, "/") || strings.HasPrefix(p, "/") || strings.ContainsAny(p, " \t\r\n") {
		return false
	}
	if strings.HasPrefix(p, "rdma/") || strings.HasPrefix(p, "kubernetes.io/") || strings.HasPrefix(p, "k8s.io/") ||
		strings.Contains(p, ".kubernetes.io/") || strings.Contains(p, ".k8s.io/") {
		return false
	}
	probe := p
	if strings.HasSuffix(probe, "/") {
		probe += "x"
	}
	return len(validation.IsQualifiedName(probe)) == 0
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
		if strings.HasPrefix(v, "rdma/") || (!g.AllowMIGInstanceTypes && strings.HasPrefix(v, migResourcePrefix)) ||
			strings.HasPrefix(v, "kubernetes.io/") || strings.HasPrefix(v, "k8s.io/") ||
			strings.Contains(v, ".kubernetes.io/") || strings.Contains(v, ".k8s.io/") {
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
	names := make([]string, 0, len(profiles))
	for name := range profiles {
		names = append(names, name)
	}
	slices.Sort(names)

	for _, name := range names {
		profile := profiles[name]
		field := "network.egressProfiles." + name
		if errs := validation.IsDNS1123Label(name); len(errs) > 0 {
			return fmt.Errorf("%s: profile name %q: %s", field, name, errs[0])
		}
		for i, raw := range profile.Domains {
			v := strings.TrimSpace(raw)
			if v == "" {
				return fmt.Errorf("%s.domains[%d]: must not be empty", field, i)
			}
			if !isValidEgressDomainPattern(v) {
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
			if u.User != nil {
				return fmt.Errorf("%s.httpProxy: must not embed credentials (userinfo)", field)
			}
		}
		if profile.NoProxy != "" {
			for _, r := range profile.NoProxy {
				if unicode.IsControl(r) || unicode.IsSpace(r) {
					return fmt.Errorf("%s.noProxy: must not contain whitespace or control characters", field)
				}
			}
		}
		profiles[name] = profile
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
	for key, val := range rp.UnhealthyNodeLabels {
		if errs := validation.IsQualifiedName(key); len(errs) > 0 {
			return fmt.Errorf("resourcePool.unhealthyNodeLabels %q: %s", key, errs[0])
		}
		if errs := validation.IsValidLabelValue(val); len(errs) > 0 {
			return fmt.Errorf("resourcePool.unhealthyNodeLabels[%q] %q: %s", key, val, errs[0])
		}
	}
	return nil
}

func isValidEgressDomainPattern(v string) bool {
	if len(v) == 0 || len(v) > 253 || strings.HasPrefix(v, ".") || strings.HasSuffix(v, ".") || strings.Contains(v, "..") {
		return false
	}
	for _, r := range v {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return false
		}
		isAllowed := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') || r == '-' || r == '.' || r == '*'
		if !isAllowed {
			return false
		}
	}
	return true
}

func validateNetworkConfig(n *Network) error {
	n.Engine = strings.ToLower(strings.TrimSpace(n.Engine))
	switch n.Engine {
	case "", NetworkEngineAuto, NetworkEngineKubernetes, NetworkEngineCilium, NetworkEngineDual:
	default:
		return fmt.Errorf("invalid network.engine %q: must be auto, kubernetes, cilium, or dual", n.Engine)
	}
	n.OmitSpecPolicy = strings.ToLower(strings.TrimSpace(n.OmitSpecPolicy))
	switch n.OmitSpecPolicy {
	case "", NetworkOmitSpecIsolate, NetworkOmitSpecDisabled:
	default:
		return fmt.Errorf("invalid network.omitSpecPolicy %q: must be isolate or disabled", n.OmitSpecPolicy)
	}
	if err := validateDNSLabelSlice("network.systemNamespaces", n.SystemNamespaces); err != nil {
		return err
	}
	if n.DNSNamespace != "" {
		n.DNSNamespace = strings.TrimSpace(n.DNSNamespace)
		if errs := validation.IsDNS1123Label(n.DNSNamespace); len(errs) > 0 {
			return fmt.Errorf("network.dnsNamespace %q: %s", n.DNSNamespace, errs[0])
		}
	}
	if err := validateDNSLabelSlice("network.globalIngressAllowNamespaces", n.GlobalIngressAllowNamespaces); err != nil {
		return err
	}
	if err := validateDNSLabelSlice("network.reservedNamespaces", n.ReservedNamespaces); err != nil {
		return err
	}
	if err := validateDNSLabelSlice("network.allowedEgressNamespaces", n.AllowedEgressNamespaces); err != nil {
		return err
	}
	if err := validateEgressProfiles(n.EgressProfiles); err != nil {
		return err
	}
	for i := range n.IntranetCIDRs {
		r := &n.IntranetCIDRs[i]
		r.CIDR = strings.TrimSpace(r.CIDR)
		parent, err := netip.ParsePrefix(r.CIDR)
		if err != nil {
			return fmt.Errorf("network.intranetCIDRs[%d].cidr %q: %w", i, r.CIDR, err)
		}
		if err := validateCIDRSlice(fmt.Sprintf("network.intranetCIDRs[%d].except", i), r.Except); err != nil {
			return err
		}
		for j, ex := range r.Except {
			ep, _ := netip.ParsePrefix(ex)
			if ep.Addr().Is6() != parent.Addr().Is6() || !parent.Contains(ep.Addr()) || ep.Bits() < parent.Bits() {
				return fmt.Errorf(
					"network.intranetCIDRs[%d].except[%d] %q: must be a sub-prefix of %q with matching IP family",
					i, j, ex, r.CIDR,
				)
			}
		}
		for j, raw := range r.Ports {
			v := strings.TrimSpace(raw)
			if _, _, err := ParsePortRange(v); err != nil {
				return fmt.Errorf("network.intranetCIDRs[%d].ports[%d]: %w", i, j, err)
			}
			r.Ports[j] = v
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
	if len(n.IntranetCIDRs) > 0 {
		nc.intranetCIDRs = make([]ParsedCIDRRange, 0, len(n.IntranetCIDRs))
	}
	for _, r := range n.IntranetCIDRs {
		s := strings.TrimSpace(r.CIDR)
		p, err := netip.ParsePrefix(s)
		if err != nil {
			continue
		}
		var ports []PortRange
		if len(r.Ports) > 0 {
			ports = make([]PortRange, 0, len(r.Ports))
			for _, rawPort := range r.Ports {
				if start, end, pErr := ParsePortRange(rawPort); pErr == nil {
					ports = append(ports, PortRange{Start: start, End: end})
				}
			}
		}
		var excepts []string
		for _, ex := range r.Except {
			trimmed := strings.TrimSpace(ex)
			if trimmed == "" {
				continue
			}
			excepts = append(excepts, trimmed)
			if ep, eErr := netip.ParsePrefix(trimmed); eErr == nil && ep.Addr().Is6() {
				hasIntranetV6 = true
			}
		}
		nc.intranetCIDRs = append(nc.intranetCIDRs, ParsedCIDRRange{
			CIDR:   s,
			Prefix: p,
			Except: excepts,
			Ports:  ports,
		})
		if p.Addr().Is6() {
			hasIntranetV6 = true
		}
		// Only full-port intranet denies apply to native NetworkPolicy IPBlock.Except;
		// port-scoped denies (e.g. CGNAT 100.64.0.0/10 high-risk ports) are Cilium-only
		// because native NetworkPolicy has no port-scoped deny primitive.
		if len(ports) == 0 {
			if p.Addr().Is6() {
				nc.allowAllExceptV6 = appendUniqueStrings(nc.allowAllExceptV6, []string{s})
			} else {
				nc.allowAllExceptV4 = appendUniqueStrings(nc.allowAllExceptV4, []string{s})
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
	if len(rawPorts) == 0 {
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
