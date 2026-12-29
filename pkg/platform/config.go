// Package platform loads the platform config the operator reads: namespace
// prefix, ingress/gateway settings, instance type reservation, N+1 hot spares,
// network settings, shared storage defaults, security settings, and pod security labels.
// The config is an optional ConfigMap written by the platform; missing ConfigMap
// falls back to Parse(nil) defaults.
package platform

import (
	"fmt"
	"hash/fnv"
	"maps"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/yaml"

	"github.com/scclabs/workspace/pkg/naming"
)

const (
	// schemeHTTP and schemeHTTPS are the accepted URL schemes for platform proxy and
	// monitoring endpoints.
	schemeHTTP  = "http"
	schemeHTTPS = "https"
	// ConfigMapName holds the platform config under key ConfigKey.
	ConfigMapName = "workspace-platform"
	ConfigKey     = "config.yaml"
	// DefaultNamespace is where the operator and its config live.
	DefaultNamespace = "workspace-system"
	// PodSecurityPrivileged, PodSecurityBaseline, and PodSecurityRestricted are valid PSA levels.
	PodSecurityPrivileged = "privileged"
	PodSecurityBaseline   = "baseline"
	PodSecurityRestricted = "restricted"
	// DefaultGatewayPrefix is the default metadata key prefix for optional gateway integration.
	DefaultGatewayPrefix = "gateway.scclabs.dev/"
	// DefaultDedicatedWorkspaceLabel is the default Pod label key identifying dedicated gateway Pods for a Workspace.
	DefaultDedicatedWorkspaceLabel = DefaultGatewayPrefix + "workspace"
	// DefaultDedicatedNamespaceLabel is the default Pod label key identifying dedicated gateway Pods for a Namespace.
	DefaultDedicatedNamespaceLabel = DefaultGatewayPrefix + "namespace"
	// DefaultHotSpareNodesCount is the default N+1 hot-spare node reserve when omitted in platform config.
	DefaultHotSpareNodesCount int32 = 1

	// NetworkEngineAuto uses Cilium when installed (without emitting overlapping allow-all native
	// NetworkPolicy rules that undermine Cilium entity isolation), otherwise native Kubernetes NetworkPolicy.
	NetworkEngineAuto       = "auto"
	NetworkEngineKubernetes = "kubernetes"
	NetworkEngineCilium     = "cilium"
	NetworkEngineDual       = "dual"

	// NetworkOmitSpecIsolate (default) projects the platform-default isolation for Workspaces that
	// omit spec.network: east-west isolation on plus the platform egress deny defaults. A tenant
	// therefore cannot opt out of isolation by simply leaving spec.network out.
	NetworkOmitSpecIsolate = "isolate"
	// NetworkOmitSpecDisabled restores the legacy behaviour where an omitted spec.network projects
	// no NetworkPolicy at all, leaving the namespace without east-west isolation or egress denies.
	// Legacy/compatibility only: it is unsafe for multi-tenant clusters.
	NetworkOmitSpecDisabled = "disabled"

	queueNameOnDemand        = "ondemand"
	queueNameSpot            = "spot"
	maxTopologyLevels        = 8
	multusNetworksAnnotation = "k8s.v1.cni.cncf.io/networks"
	spiderpoolStaticIP       = "ipam.spidernet.io/ip"
	spiderpoolStaticIPs      = "ipam.spidernet.io/ips"
	ascendResourcePrefix     = "huawei.com/Ascend"
	migResourcePrefix        = "nvidia.com/mig-"
)

// Ingress is how user-facing services are exposed.
type Ingress struct {
	// Domain is the wildcard DNS suffix, e.g. dev1.example.com.
	Domain string `json:"domain,omitempty"`
	// Port is the external HTTPS port (443 is omitted from URLs).
	Port int `json:"port,omitempty"`
	// Namespace optionally names the ingress controller namespace for NetworkPolicy rules.
	Namespace string `json:"namespace,omitempty"`
	// CIDRs optionally lists ingress VIP/load-balancer CIDRs allowed on the ingress port.
	CIDRs []string `json:"cidrs,omitempty"`
}

// Gateway publishes services through a Gateway API Gateway.
type Gateway struct {
	// Name and Namespace of the Gateway the routes attach to. Its listeners
	// must admit routes from the workspace namespaces.
	Name      string `json:"name,omitempty"`
	Namespace string `json:"namespace,omitempty"`
	// DedicatedWorkspaceLabel is the Pod label key matching dedicated gateway Pods
	// for a Workspace (defaults to "gateway.scclabs.dev/workspace").
	DedicatedWorkspaceLabel string `json:"dedicatedWorkspaceLabel,omitempty"`
	// DedicatedNamespaceLabel is the Pod label key matching dedicated gateway Pods
	// for a Namespace (defaults to "gateway.scclabs.dev/namespace").
	DedicatedNamespaceLabel string `json:"dedicatedNamespaceLabel,omitempty"`
}

// Enabled reports whether a gateway is configured.
func (g Gateway) Enabled() bool { return g.Name != "" }

// EffectiveDedicatedWorkspaceLabel returns the configured dedicated workspace label or its default.
func (g Gateway) EffectiveDedicatedWorkspaceLabel() string {
	if s := strings.TrimSpace(g.DedicatedWorkspaceLabel); s != "" {
		return s
	}
	return DefaultDedicatedWorkspaceLabel
}

// EffectiveDedicatedNamespaceLabel returns the configured dedicated namespace label or its default.
func (g Gateway) EffectiveDedicatedNamespaceLabel() string {
	if s := strings.TrimSpace(g.DedicatedNamespaceLabel); s != "" {
		return s
	}
	return DefaultDedicatedNamespaceLabel
}

// InstanceTypeRDMA configures default RDMA injection settings for synthesized
// full-node GPU InstanceTypes on RDMA-capable nodes.
type InstanceTypeRDMA struct {
	// Mode selects Multus (default for RoCE via Multus + Spiderpool CNI annotations)
	// or IB (InfiniBand extended resources only).
	Mode string `json:"mode,omitempty"`
	// Resources declares extended RDMA device resources (e.g. rdma/hca: 1).
	// When empty, NodeHardwareProbe detects rdma/* resources from Node.Status.Allocatable
	// and falls back to rdma/hca: 1.
	Resources corev1.ResourceList `json:"resources,omitempty"`
	// Annotations declares Pod CNI annotations (e.g. Multus networks) injected when Mode is Multus.
	Annotations map[string]string `json:"annotations,omitempty"`
	// AllowedAnnotationPrefixes optionally restricts which CNI/IPAM annotation prefixes may
	// appear in rdma.annotations (in addition to k8s.v1.cni.cncf.io/networks). When empty,
	// defaults to v1.multus-cni.io/, ipam.spidernet.io/, cni.projectcalico.org/,
	// whereabouts.cni.cncf.io/, and k8s.ovn.org/ (excluding ForbiddenAnnotationKeys).
	AllowedAnnotationPrefixes []string `json:"allowedAnnotationPrefixes,omitempty"`
	// ForbiddenAnnotationKeys lists exact CNI/IPAM annotation keys never allowed in rdma.annotations
	// (defaults to static IP override keys such as ipam.spidernet.io/ip and ipam.spidernet.io/ips).
	ForbiddenAnnotationKeys []string `json:"forbiddenAnnotationKeys,omitempty"`
}

// OptionalInstanceTypeGuardrails bounds native container resource requests when a
// Workspace uses instanceTypePolicy=Optional and a workload omits InstanceType.
type OptionalInstanceTypeGuardrails struct {
	// MaxCPUPerGPU caps total Pod CPU per requested GPU (default "24").
	MaxCPUPerGPU resource.Quantity `json:"maxCPUPerGPU,omitempty"`
	// MaxMemoryPerGPU caps total Pod memory per requested GPU (default "192Gi").
	MaxMemoryPerGPU resource.Quantity `json:"maxMemoryPerGPU,omitempty"`
	// MaxCPUOnlyPodCPU caps total Pod CPU when no GPU is requested (default "32").
	MaxCPUOnlyPodCPU resource.Quantity `json:"maxCPUOnlyPodCPU,omitempty"`
	// MaxCPUOnlyPodMemory caps total Pod memory when no GPU is requested (default "128Gi").
	MaxCPUOnlyPodMemory resource.Quantity `json:"maxCPUOnlyPodMemory,omitempty"`
	// DefaultCPU is injected into app containers that omit CPU requests/limits (default "500m").
	DefaultCPU resource.Quantity `json:"defaultCPU,omitempty"`
	// DefaultMemory is injected into app containers that omit memory requests/limits (default "1Gi").
	DefaultMemory resource.Quantity `json:"defaultMemory,omitempty"`
}

// InstanceTypes controls system resource reservation and naming style when
// deriving InstanceType flavors from compute nodes.
type InstanceTypes struct {
	// DefaultPolicy sets the cluster-wide fallback InstanceTypePolicy ("Strict" or "Optional")
	// when a Workspace omits spec.compute.instanceTypePolicy. Defaults to "Strict".
	DefaultPolicy string `json:"defaultPolicy,omitempty"`
	// Reserved is kept back on every node for the system before slicing.
	Reserved struct {
		CPU    resource.Quantity `json:"cpu"`
		Memory resource.Quantity `json:"memory"`
	} `json:"reserved"`
	// IncludeCPUModelInName includes the normalized CPU model slug in auto-generated
	// CPU-only InstanceType names (e.g. "cpu-xeon-6530-8c32g") and binds their
	// nodeSelector to that CPU label. Enable for heterogeneous CPU-only clusters.
	IncludeCPUModelInName bool `json:"includeCPUModelInName,omitempty"`
	// RDMA defines cluster-wide default RDMA settings applied to auto-synthesized
	// full-node GPU InstanceTypes on RDMA-capable nodes.
	RDMA InstanceTypeRDMA `json:"rdma,omitempty"`
	// OptionalGuardrails configures per-Pod resource guardrails and defaults for
	// Workspaces with spec.compute.instanceTypePolicy=Optional.
	OptionalGuardrails OptionalInstanceTypeGuardrails `json:"optionalGuardrails,omitzero"`
}

// CIDRRange represents an IP CIDR block with optional excluded sub-CIDRs and
// optional port/range restrictions (enforced by Cilium egressDeny).
type CIDRRange struct {
	CIDR   string   `json:"cidr"`
	Except []string `json:"except,omitempty"`
	// Ports optionally scopes the deny rule to specific TCP/UDP ports or inclusive
	// ranges (e.g. "22", "30000-32767"). Empty denies all ports and protocols.
	// Port-scoped denies are enforced via CiliumNetworkPolicy egressDeny;
	// native Kubernetes NetworkPolicy has no port-scoped deny primitive.
	Ports []string `json:"ports,omitempty"`
}

// ParsedCIDRRange holds a pre-parsed CIDRRange entry with validated prefix,
// excluded sub-CIDRs, and optional parsed port ranges.
type ParsedCIDRRange struct {
	CIDR   string
	Prefix netip.Prefix
	Except []string
	Ports  []PortRange
}

// PortRange represents a validated inclusive port range [Start, End].
type PortRange struct {
	Start int
	End   int
}

// DefaultEgressDenyCIDRs returns the default cloud metadata and link-local CIDRs
// denied on outbound workspace traffic when network.defaultEgressDenyCIDRs is omitted.
func DefaultEgressDenyCIDRs() []string {
	return []string{
		"169.254.169.254/32",
		"169.254.170.2/32",
		"100.100.100.200/32",
		"fd00:ec2::254/128",
		"fe80::/10",
	}
}

// DefaultIntranetDeniedPorts returns the default minimal remote-login and kubelet
// ports blocked on CGNAT/shared-service ranges (100.64.0.0/10) while avoiding
// conflicts with managed data-plane services (RDS, etcd, caches, proxies, etc.).
func DefaultIntranetDeniedPorts() []string {
	return []string{
		"22",
		"23",
		"10250",
		"10255",
	}
}

// DefaultIntranetCIDRs returns the default private and CGNAT CIDR deny rules
// applied when network.intranetCIDRs is omitted in platform config:
//   - RFC1918 (10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16) and IPv6 ULA (fc00::/7): full-port deny.
//   - RFC6598 CGNAT (100.64.0.0/10): deny high-risk management/control-plane ports only
//     (cloud metadata 100.100.100.200/32 remains fully blocked via DefaultEgressDenyCIDRs).
//
// Set network.intranetCIDRs: [] explicitly to disable defaults.
func DefaultIntranetCIDRs() []CIDRRange {
	return []CIDRRange{
		{CIDR: "10.0.0.0/8"},
		{CIDR: "172.16.0.0/12"},
		{CIDR: "192.168.0.0/16"},
		{CIDR: "fc00::/7"},
		{CIDR: "100.64.0.0/10", Ports: DefaultIntranetDeniedPorts()},
	}
}

// DefaultTrustedControllerNamespaces returns the default controller namespaces trusted
// by admission webhooks when security.trustedControllerNamespaces is omitted.
func DefaultTrustedControllerNamespaces() []string {
	return []string{
		"kube-system",
		"kueue-system",
	}
}

// DefaultDeniedNodePorts returns the default TCP management ports blocked toward
// cluster nodes when network.deniedNodePorts is omitted.
func DefaultDeniedNodePorts() []string {
	return []string{
		"22",
		"8080",
		"2379",
		"2380",
		"9100",
		"10250",
		"10255",
		"10257",
		"10259",
		"30000-32767",
	}
}

// ParsePortRange parses a single TCP port ("9100") or inclusive range ("30000-32767").
func ParsePortRange(raw string) (start, end int, err error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, 0, fmt.Errorf("empty port specification")
	}
	if before, after, ok := strings.Cut(s, "-"); ok {
		start, err = strconv.Atoi(strings.TrimSpace(before))
		if err != nil || start < 1 || start > 65535 {
			return 0, 0, fmt.Errorf("invalid port range start in %q", raw)
		}
		end, err = strconv.Atoi(strings.TrimSpace(after))
		if err != nil || end < 1 || end > 65535 || end < start {
			return 0, 0, fmt.Errorf("invalid port range end in %q", raw)
		}
		return start, end, nil
	}
	start, err = strconv.Atoi(s)
	if err != nil || start < 1 || start > 65535 {
		return 0, 0, fmt.Errorf("invalid port %q", raw)
	}
	return start, start, nil
}

// EgressProfile is a platform-defined, Tier 0-owned named egress allowlist group
// optionally paired with a corporate HTTP proxy template. Tenants only reference
// profiles by name from Workspace.spec.network.egressProfiles.
type EgressProfile struct {
	// Domains lists outbound DNS names or wildcard patterns (e.g. "*.hf.co")
	// enforced through CiliumNetworkPolicy toFQDNs.
	Domains []string `json:"domains,omitempty"`
	// CIDRs lists outbound IP/CIDR blocks allowed when the profile is referenced.
	CIDRs []string `json:"cidrs,omitempty"`
	// Ports optionally restricts CIDRs to the listed TCP destination ports.
	Ports []int32 `json:"ports,omitempty"`
	// HTTPProxy is the proxy URL injected as HTTP_PROXY/HTTPS_PROXY when a
	// Workspace opts in via spec.network.injectProxy.
	HTTPProxy string `json:"httpProxy,omitempty"`
	// NoProxy is injected as NO_PROXY and should list cluster-internal suffixes
	// (e.g. ".svc,.cluster.local") plus bypassed CIDRs.
	NoProxy string `json:"noProxy,omitempty"`
}

// maxEgressProfilePorts bounds the port list of a single egress profile.
const maxEgressProfilePorts = 16

// Network configures workspace isolation.
type Network struct {
	// Engine selects the network isolation backend: "auto" (default: pure Cilium when
	// CiliumNetworkPolicy CRD is installed, otherwise Kubernetes NetworkPolicy),
	// "kubernetes", "cilium", or "dual" (both policies; requires explicit pod/cluster CIDRs
	// so native allow-all does not undermine Cilium entity isolation).
	Engine string `json:"engine,omitempty"`
	// OmitSpecPolicy controls what an omitted Workspace.spec.network means: "isolate" (default)
	// projects the platform-default isolation (east-west isolation plus the default egress deny
	// CIDRs) for Workspaces that leave the field out, so isolation cannot be skipped by omission;
	// "disabled" restores the legacy behaviour where an omitted spec.network projects no
	// NetworkPolicy at all. "disabled" removes east-west isolation and the cloud-metadata egress
	// deny for every Workspace that omits the field, so only use it for compatibility.
	OmitSpecPolicy string `json:"omitSpecPolicy,omitempty"`
	// SystemNamespaces may always reach workspace pods (ingress controller, monitoring).
	SystemNamespaces []string `json:"systemNamespaces,omitempty"`
	// DNSNamespace runs the cluster DNS, allowed when egress is restricted.
	DNSNamespace string `json:"dnsNamespace,omitempty"`
	// GlobalIngressAllowNamespaces lists extra controller/platform namespaces permitted to reach
	// workspace pods (generalizes the deprecated sandboxNamespace field).
	GlobalIngressAllowNamespaces []string `json:"globalIngressAllowNamespaces,omitempty"`
	// SandboxNamespace optionally names a sandbox controller namespace permitted to reach workspace pods.
	// Deprecated: prefer network.globalIngressAllowNamespaces.
	SandboxNamespace string `json:"sandboxNamespace,omitempty"`
	// ReservedNamespaces lists extra platform or sibling-project namespaces that Workspaces
	// must never claim or label.
	ReservedNamespaces []string `json:"reservedNamespaces,omitempty"`
	// AllowedEgressNamespaces lists internal platform namespaces (e.g. Harbor,
	// MinIO/S3, internal PyPI/HF mirrors) that remain reachable even when
	// egress is restricted.
	AllowedEgressNamespaces []string `json:"allowedEgressNamespaces,omitempty"`
	// AllowedEgressCIDRs lists internal IP CIDR blocks (e.g. private registry,
	// object storage, K8s API endpoints) allowed when egress is restricted.
	AllowedEgressCIDRs []string `json:"allowedEgressCIDRs,omitempty"`
	// DefaultEgressDenyCIDRs lists IPv4/IPv6 CIDRs denied by default on every workspace's
	// outbound traffic when omitted in config (defaults to DefaultEgressDenyCIDRs() to block
	// cloud metadata services and IPv6 link-local). Set to [] explicitly to disable defaults.
	DefaultEgressDenyCIDRs []string `json:"defaultEgressDenyCIDRs,omitempty"`
	// IntranetCIDRs lists internal/private CIDR ranges denied on outbound workspace
	// traffic (via Cilium toCIDRSet with optional except and optional port list, and
	// native NetworkPolicy IPBlock.Except for full-port entries). When omitted, defaults
	// to DefaultIntranetCIDRs() (full-port deny on RFC1918 + fc00::/7, high-risk port
	// deny on 100.64.0.0/10). Set to [] explicitly to disable defaults.
	IntranetCIDRs []CIDRRange `json:"intranetCIDRs,omitempty"`
	// DefaultAllowKubeAPIServer controls whether workspaces in non-DenyAll egress modes
	// may reach kube-apiserver (TCP 443/6443) when Workspace.spec.network.allowKubeAPIServer
	// is omitted. Defaults to false (least privilege); set true for cluster-wide default access.
	DefaultAllowKubeAPIServer bool `json:"defaultAllowKubeAPIServer,omitempty"`
	// ClusterCIDRs lists cluster Pod/cluster CIDRs excluded from native NetworkPolicy allow-all.
	ClusterCIDRs []string `json:"clusterCIDRs,omitempty"`
	// NodeCIDRs lists cluster node network CIDRs whose management ports
	// (DeniedNodePorts) are blocked on outbound workspace traffic.
	NodeCIDRs []string `json:"nodeCIDRs,omitempty"`
	// NodeIPs lists cluster node IP addresses explicitly permitted on API and
	// Ingress ports under native NetworkPolicy fallback.
	NodeIPs []string `json:"nodeIPs,omitempty"`
	// DeniedNodePorts lists TCP ports or inclusive ranges (e.g. "9100", "30000-32767")
	// denied toward cluster nodes (when NodeCIDRs is set). Defaults to DefaultDeniedNodePorts()
	// whenever omitted.
	DeniedNodePorts []string `json:"deniedNodePorts,omitempty"`
	// PodCIDRs lists cluster Pod CIDRs excluded from native NetworkPolicy 0.0.0.0/0 allow.
	PodCIDRs []string `json:"podCIDRs,omitempty"`
	// ServiceCIDRs lists cluster Service CIDRs excluded from native NetworkPolicy 0.0.0.0/0 allow.
	ServiceCIDRs []string `json:"serviceCIDRs,omitempty"`
	// RoCEPolicyFor optionally lists namespace-qualified NetworkAttachmentDefinition
	// names (e.g. ["spiderpool/hca"] or ["kube-system/roce-0", "kube-system/roce-1"])
	// targeted by MultiNetworkPolicy for east-west RoCE IP isolation.
	// When empty, it is automatically derived from
	// instanceTypes.rdma.annotations["k8s.v1.cni.cncf.io/networks"].
	RoCEPolicyFor []string `json:"rocePolicyFor,omitempty"`
	// EgressProfiles defines platform-owned named egress allowlist groups
	// referenced by Workspace.spec.network.egressProfiles. Only Tier 0
	// (workspace-platform ConfigMap) may define them.
	EgressProfiles map[string]EgressProfile `json:"egressProfiles,omitempty"`
}

// EffectiveEngine returns the normalized network engine ("auto", "kubernetes", "cilium", or "dual").
func (n Network) EffectiveEngine() string {
	switch strings.ToLower(strings.TrimSpace(n.Engine)) {
	case NetworkEngineKubernetes:
		return NetworkEngineKubernetes
	case NetworkEngineCilium:
		return NetworkEngineCilium
	case NetworkEngineDual:
		return NetworkEngineDual
	default:
		return NetworkEngineAuto
	}
}

// EffectiveOmitSpecPolicy returns the normalized policy for an omitted Workspace.spec.network:
// "isolate" (default) or "disabled".
func (n Network) EffectiveOmitSpecPolicy() string {
	if strings.EqualFold(strings.TrimSpace(n.OmitSpecPolicy), NetworkOmitSpecDisabled) {
		return NetworkOmitSpecDisabled
	}
	return NetworkOmitSpecIsolate
}

// EffectiveGlobalIngressNamespaces merges GlobalIngressAllowNamespaces and legacy SandboxNamespace.
func (n Network) EffectiveGlobalIngressNamespaces() []string {
	out := make([]string, 0, len(n.GlobalIngressAllowNamespaces)+1)
	for _, ns := range n.GlobalIngressAllowNamespaces {
		if s := strings.TrimSpace(ns); s != "" && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	if sb := strings.TrimSpace(n.SandboxNamespace); sb != "" && !slices.Contains(out, sb) {
		out = append(out, sb)
	}
	return out
}

// DefaultQuota configures platform-wide default namespace ResourceQuota object
// limits merged into every Workspace ResourceQuota. Nil fields are left unset.
type DefaultQuota struct {
	PersistentVolumeClaims *int32 `json:"persistentVolumeClaims,omitempty"`
	Services               *int32 `json:"services,omitempty"`
	Secrets                *int32 `json:"secrets,omitempty"`
	ConfigMaps             *int32 `json:"configMaps,omitempty"`
	NodePorts              *int32 `json:"nodePorts,omitempty"`
	LoadBalancers          *int32 `json:"loadBalancers,omitempty"`
}

// CSIConfigMaskRule declares one CSI driver credential-masking projection rule
// mounted over sensitive driver config paths inside tenant Pods.
type CSIConfigMaskRule struct {
	// Provisioner matches a StorageClass provisioner (e.g. "csi.juicefs.com").
	Provisioner string `json:"provisioner,omitempty"`
	// StorageClassPrefix optionally matches StorageClass names by prefix.
	StorageClassPrefix string `json:"storageClassPrefix,omitempty"`
	// ConfigMapName is the namespace-local mask ConfigMap projected into tenant Pods.
	ConfigMapName string `json:"configMapName,omitempty"`
	// MountSubPath is the container mount path or sub-path to mask (e.g. ".config").
	MountSubPath string `json:"mountSubPath,omitempty"`
	// MaskFileName is the ConfigMap data key mounted at MountSubPath (e.g. "empty").
	MaskFileName string `json:"maskFileName,omitempty"`
}

// StorageConfig configures project trash retention defaults and CSI credential-masking rules.
type StorageConfig struct {
	DefaultTrashRetention string              `json:"defaultTrashRetention,omitempty"`
	CSIConfigMasks        []CSIConfigMaskRule `json:"csiConfigMasks,omitempty"`
}

// IntegrationsConfig toggles optional ecosystem integrations managed by the operator.
type IntegrationsConfig struct {
	// DevBox enables DevBox workload integration.
	DevBox bool `json:"devbox,omitempty"`
	// Training enables SCCLabs Training (training.scclabs.dev) workload integration.
	Training bool `json:"training,omitempty"`
	// Inference enables SCCLabs Inference (inference.scclabs.dev) serving integration.
	Inference bool `json:"inference,omitempty"`
	// OverlayNRI enables overlay-NRI runtime integration.
	OverlayNRI bool `json:"overlayNRI,omitempty"`
	// GatewayAPI enables Gateway API tenant isolation (ReferenceGrant projection
	// and HTTPRoute hostname/parentRef guards).
	GatewayAPI bool `json:"gatewayAPI,omitempty"`
}

// NodeConditionMatcher matches a Node status condition marking the node unhealthy.
type NodeConditionMatcher struct {
	// Type is the Node condition type (e.g. GpuXidError).
	Type string `json:"type"`
	// Status is the condition status to match (defaults to True).
	Status string `json:"status,omitempty"`
	// Reason optionally narrows the match to a condition reason.
	Reason string `json:"reason,omitempty"`
}

// ResourcePoolConfig configures node hardware health awareness for physical capacity.
type ResourcePoolConfig struct {
	// UnhealthyNodeConditions lists Node conditions whose presence excludes a node
	// from sellable pool capacity (and optionally taints it).
	UnhealthyNodeConditions []NodeConditionMatcher `json:"unhealthyNodeConditions,omitempty"`
	// UnhealthyNodeLabels lists node label key/value pairs marking a node unhealthy.
	UnhealthyNodeLabels map[string]string `json:"unhealthyNodeLabels,omitempty"`
	// AutoTaintUnhealthy adds a NoSchedule taint to unhealthy nodes when true.
	AutoTaintUnhealthy bool `json:"autoTaintUnhealthy,omitempty"`
}

// LifecycleConfig configures tenant lifecycle defaults applied when the
// Workspace does not set the corresponding field explicitly.
type LifecycleConfig struct {
	// DefaultDeletionProtection is applied to Workspaces that leave
	// spec.deletionProtection unset.
	DefaultDeletionProtection bool `json:"defaultDeletionProtection,omitempty"`
}

// DefaultProtectedPVCSuffixes returns the default managed PVC suffixes forbidden
// from tenant mounting or dataSource cloning when security.protectedPVCSuffixes
// is omitted.
func DefaultProtectedPVCSuffixes() []string {
	return []string{
		"-rootdisk",
		"-docker",
	}
}

// ControllerOwnedMetadataPrefixRule declares a metadata label/annotation prefix
// owned by external controllers running in ControllerNamespaces. Tenant callers
// cannot forge, alter, or strip matching keys, while trusted system controllers
// (including ControllerNamespaces and downstream Kubernetes controllers propagating
// metadata) remain permitted.
type ControllerOwnedMetadataPrefixRule struct {
	// Prefix is the DNS domain prefix ending in '/' (e.g. "serving.example.io/").
	Prefix string `json:"prefix"`
	// ControllerNamespaces lists Kubernetes namespaces whose controller
	// ServiceAccounts own this prefix and are added to trustedControllerNamespaces.
	ControllerNamespaces []string `json:"controllerNamespaces"`
}

// SecurityConfig configures admission trust boundaries, metadata prefixes, and shared-resource protections.
type SecurityConfig struct {
	// TrustedControllerNamespaces lists Kubernetes namespaces whose controller
	// ServiceAccounts are trusted by admission webhooks (defaults to ["kube-system", "kueue-system"]).
	// Set to [] explicitly to disable defaults.
	TrustedControllerNamespaces []string `json:"trustedControllerNamespaces,omitempty"`
	// BlockedSharedSecretNames lists additional Secret names forbidden from being mirrored
	// via sharedResources.secrets.
	BlockedSharedSecretNames []string `json:"blockedSharedSecretNames,omitempty"`
	// ProtectedMetadataPrefixes lists extra metadata label/annotation prefixes forbidden from
	// tenant Workspace.spec.namespaceMetadata and Pod/Workload mutations (e.g. sibling operators).
	ProtectedMetadataPrefixes []string `json:"protectedMetadataPrefixes,omitempty"`
	// ProtectedManagedBy lists app.kubernetes.io/managed-by values whose Secrets are protected
	// from tenant Pod mounting/env access (defaults to ["workspace"]).
	ProtectedManagedBy []string `json:"protectedManagedBy,omitempty"`
	// ReservedSecretNames lists exact Secret names protected from tenant Pod mounting/env access
	// and forbidden as sharedResources.secrets targets (defaults to empty in zero-coupling Core mode).
	ReservedSecretNames []string `json:"reservedSecretNames,omitempty"`
	// ReservedSecretPrefixes lists Secret name prefixes (e.g. "devbox-commit-") protected from
	// tenant Secret mutations, Pod mounting/env/imagePullSecrets access, and sharedResources.secrets targets.
	ReservedSecretPrefixes []string `json:"reservedSecretPrefixes,omitempty"`
	// ExemptNamespaceSuffixes lists optional companion namespace suffixes (e.g. "-build")
	// reserved from Workspace claiming and exempted from tenant workload mutation.
	ExemptNamespaceSuffixes []string `json:"exemptNamespaceSuffixes,omitempty"`
	// ProtectedPVCSuffixes lists PVC name suffixes forbidden from tenant mounting or
	// dataSource/dataSourceRef cloning. Nil defaults to ["-rootdisk", "-docker"];
	// set to [] explicitly to disable defaults (when integrations.devbox is false).
	ProtectedPVCSuffixes []string `json:"protectedPVCSuffixes,omitempty"`
	// ProtectedPodAnnotationPrefixes lists extra Pod/Workload annotation prefixes
	// (ending in '/') reserved for trusted platform controllers (e.g. NRI/runtime plugins).
	ProtectedPodAnnotationPrefixes []string `json:"protectedPodAnnotationPrefixes,omitempty"`
	// ControllerOwnedMetadataPrefixes declares metadata label/annotation prefixes
	// owned by external workload controllers in trusted controller namespaces.
	ControllerOwnedMetadataPrefixes []ControllerOwnedMetadataPrefixRule `json:"controllerOwnedMetadataPrefixes,omitempty"`
}

// EffectiveProtectedManagedBy returns the deduplicated app.kubernetes.io/managed-by values
// always including "workspace".
func (s SecurityConfig) EffectiveProtectedManagedBy() []string {
	out := []string{naming.ManagedBy}
	for _, raw := range s.ProtectedManagedBy {
		if v := strings.TrimSpace(raw); v != "" && !slices.Contains(out, v) {
			out = append(out, v)
		}
	}
	return out
}

// EffectiveProtectedPVCSuffixes returns the deduplicated PVC name suffixes protected
// from tenant mounting and cloning. Nil ProtectedPVCSuffixes defaults to
// DefaultProtectedPVCSuffixes(); an explicit empty slice disables defaults unless
// devboxEnabled is true (which always retains "-rootdisk" and "-docker").
func (s SecurityConfig) EffectiveProtectedPVCSuffixes(devboxEnabled bool) []string {
	var out []string
	if s.ProtectedPVCSuffixes == nil {
		out = append(out, DefaultProtectedPVCSuffixes()...)
	} else {
		for _, raw := range s.ProtectedPVCSuffixes {
			if v := strings.TrimSpace(raw); v != "" && !slices.Contains(out, v) {
				out = append(out, v)
			}
		}
	}
	if devboxEnabled {
		for _, def := range DefaultProtectedPVCSuffixes() {
			if !slices.Contains(out, def) {
				out = append(out, def)
			}
		}
	}
	return out
}

// EffectiveControllerOwnedMetadataPrefixes returns the deduplicated metadata prefixes
// owned by external controllers (always including "inference.scclabs.dev/" when
// inferenceEnabled is true).
func (s SecurityConfig) EffectiveControllerOwnedMetadataPrefixes(inferenceEnabled bool) []string {
	var out []string
	if inferenceEnabled {
		out = append(out, "inference.scclabs.dev/")
	}
	for _, rule := range s.ControllerOwnedMetadataPrefixes {
		if p := strings.TrimSpace(rule.Prefix); p != "" && !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	return out
}

// EffectiveControllerOwnedNamespaces returns the deduplicated controller namespaces
// declared under ControllerOwnedMetadataPrefixes.
func (s SecurityConfig) EffectiveControllerOwnedNamespaces() []string {
	var out []string
	for _, rule := range s.ControllerOwnedMetadataPrefixes {
		for _, rawNS := range rule.ControllerNamespaces {
			if ns := strings.TrimSpace(rawNS); ns != "" && !slices.Contains(out, ns) {
				out = append(out, ns)
			}
		}
	}
	return out
}

// AcceleratorVendorRule describes vendor-specific GPU discovery, runtime, and zero-GPU isolation env rules.
type AcceleratorVendorRule struct {
	// ResourcePrefix matches extended resource names (exact match or prefix ending in '-' or '/').
	ResourcePrefix string `json:"resourcePrefix"`
	// MIGResourcePrefix optionally matches sliced/MIG resource names for this vendor.
	MIGResourcePrefix string `json:"migResourcePrefix,omitempty"`
	// RuntimeClassName optionally names the Pod RuntimeClass injected for GPU workloads.
	RuntimeClassName string `json:"runtimeClassName,omitempty"`
	// VoidIsolationEnvs maps container env vars injected into 0-GPU containers (including sidecars,
	// initContainers, and ephemeralContainers) to prevent host device leakage.
	VoidIsolationEnvs map[string]string `json:"voidIsolationEnvs,omitempty"`
	// ForbiddenEnvKeys lists device-visibility env var names forbidden from tenant containers.
	ForbiddenEnvKeys []string `json:"forbiddenEnvKeys,omitempty"`
}

// DefaultAcceleratorVendorRules returns built-in isolation rules for NVIDIA, AMD, and Huawei Ascend.
func DefaultAcceleratorVendorRules() []AcceleratorVendorRule {
	return []AcceleratorVendorRule{
		{
			ResourcePrefix:    "nvidia.com/gpu",
			MIGResourcePrefix: migResourcePrefix,
			RuntimeClassName:  "nvidia",
			VoidIsolationEnvs: map[string]string{
				"NVIDIA_VISIBLE_DEVICES": "void",
			},
			ForbiddenEnvKeys: []string{
				"NVIDIA_VISIBLE_DEVICES",
				"NVIDIA_MOUNT_DEVICES",
			},
		},
		{
			ResourcePrefix: "amd.com/gpu",
			VoidIsolationEnvs: map[string]string{
				"ROCR_VISIBLE_DEVICES": "",
				"HIP_VISIBLE_DEVICES":  "",
			},
			ForbiddenEnvKeys: []string{
				"ROCR_VISIBLE_DEVICES",
				"HIP_VISIBLE_DEVICES",
				"GPU_DEVICE_ORDINAL",
			},
		},
		{
			ResourcePrefix: ascendResourcePrefix,
			VoidIsolationEnvs: map[string]string{
				"ASCEND_RT_VISIBLE_DEVICES": "",
			},
			ForbiddenEnvKeys: []string{
				"ASCEND_RT_VISIBLE_DEVICES",
				"ASCEND_VISIBLE_DEVICES",
			},
		},
	}
}

// PodSecurityConfig controls Pod Security Admission labels applied to workspace namespaces.
type PodSecurityConfig struct {
	// Enforce sets pod-security.kubernetes.io/enforce (defaults to "baseline").
	Enforce string `json:"enforce,omitempty"`
	// Audit sets pod-security.kubernetes.io/audit (defaults to "baseline").
	Audit string `json:"audit,omitempty"`
	// Warn sets pod-security.kubernetes.io/warn (defaults to "baseline").
	Warn string `json:"warn,omitempty"`
}

// ComputeConfig configures cluster-wide Kueue queue defaults (e.g. spot-only tidal clusters)
// and N+1 hot-spare node reserve defaults.
type ComputeConfig struct {
	// DefaultHotSpareNodes configures the cluster default N+1 hot-spare reserve for pools
	// in hardware families with guaranteed tenant quotas (defaults to 1 when omitted; set 0 to disable).
	DefaultHotSpareNodes int32 `json:"defaultHotSpareNodes,omitempty"`
	// ReservedEnabled controls whether namespaces with reserved quotas receive a "reserved" queue by default.
	// Nil defaults to true; set false on pure elastic/tidal clusters.
	ReservedEnabled *bool `json:"reservedEnabled,omitempty"`
	// OnDemandEnabled controls whether namespaces get a post-paid "ondemand" queue by default.
	// Nil defaults to true; set false on pure tidal/spot-only clusters.
	OnDemandEnabled *bool `json:"ondemandEnabled,omitempty"`
	// SpotEnabled controls whether namespaces get a preemptible "spot" queue by default.
	// Nil defaults to false on regular clusters (reduces ClusterQueue fan-out) and true
	// when ondemandEnabled is false (pure tidal/spot-only clusters) or defaultQueue is "spot".
	SpotEnabled *bool `json:"spotEnabled,omitempty"`
	// SharedElasticClusterQueue lets standard elastic LocalQueues (ondemand/spot) without
	// per-tenant borrow limits, custom weights, pool restrictions, or suspend overrides
	// share a cohort-level ClusterQueue instead of creating 1:1 per-workspace ClusterQueues.
	// Nil defaults to true.
	SharedElasticClusterQueue *bool `json:"sharedElasticClusterQueue,omitempty"`
	// DefaultQueue selects the cluster-wide default LocalQueue ("reserved", "ondemand", or "spot").
	// Empty defaults to "reserved" (when quotas are configured) -> "ondemand" -> "spot".
	DefaultQueue string `json:"defaultQueue,omitempty"`
	// ReservedQueueingStrategy optionally sets the default Kueue queueingStrategy for reserved
	// ClusterQueues ("BestEffortFIFO" or "StrictFIFO"; empty defaults to "BestEffortFIFO").
	ReservedQueueingStrategy string `json:"reservedQueueingStrategy,omitempty"`
	// OnDemandQueueingStrategy optionally sets the default Kueue queueingStrategy for ondemand
	// ClusterQueues ("BestEffortFIFO" or "StrictFIFO"; empty defaults to "BestEffortFIFO").
	OnDemandQueueingStrategy string `json:"ondemandQueueingStrategy,omitempty"`
	// SpotQueueingStrategy optionally sets the default Kueue queueingStrategy for spot
	// ClusterQueues ("BestEffortFIFO" or "StrictFIFO"; empty defaults to "BestEffortFIFO").
	SpotQueueingStrategy string `json:"spotQueueingStrategy,omitempty"`
	// DefaultTopologyLevels optionally sets cluster-wide default Kueue Topology node label
	// keys (broadest to narrowest) applied to GPU ResourceFlavors without pool-level override.
	// When set, CPU ResourceFlavors without pool-level override bind to ws-topo-cpu
	// (kubernetes.io/hostname) so ClusterQueues never mix TAS and non-TAS flavors.
	DefaultTopologyLevels []string `json:"defaultTopologyLevels,omitempty"`
	// EnableFairSharing optionally enables cluster-wide default Cohort FairSharing weights.
	EnableFairSharing *bool `json:"enableFairSharing,omitempty"`
}

// EffectiveReservedEnabled reports whether namespaces may receive a "reserved" queue by default.
func (c ComputeConfig) EffectiveReservedEnabled() bool {
	return c.ReservedEnabled == nil || *c.ReservedEnabled
}

// EffectiveOnDemandEnabled reports whether namespaces receive an "ondemand" queue by default.
func (c ComputeConfig) EffectiveOnDemandEnabled() bool {
	return c.OnDemandEnabled == nil || *c.OnDemandEnabled
}

// EffectiveSpotEnabled reports whether namespaces receive a "spot" queue by default.
// Defaults to false unless explicitly enabled, defaultQueue is "spot", or ondemand is disabled.
func (c ComputeConfig) EffectiveSpotEnabled() bool {
	if c.SpotEnabled != nil {
		return *c.SpotEnabled
	}
	return !c.EffectiveOnDemandEnabled() || strings.TrimSpace(c.DefaultQueue) == queueNameSpot
}

// EffectiveSharedElasticClusterQueue reports whether standard elastic queues share a cohort-level ClusterQueue.
func (c ComputeConfig) EffectiveSharedElasticClusterQueue() bool {
	return c.SharedElasticClusterQueue == nil || *c.SharedElasticClusterQueue
}

// EffectiveQueueingStrategy returns the default Kueue queueingStrategy for the given logical queue name.
func (c ComputeConfig) EffectiveQueueingStrategy(queueName string) string {
	var raw string
	switch queueName {
	case naming.ReservedQueueName:
		raw = strings.TrimSpace(c.ReservedQueueingStrategy)
	case queueNameOnDemand:
		raw = strings.TrimSpace(c.OnDemandQueueingStrategy)
	case queueNameSpot:
		raw = strings.TrimSpace(c.SpotQueueingStrategy)
	}
	if raw == "" {
		return naming.QueueingStrategyBestEffortFIFO
	}
	return raw
}

// EffectiveFairSharingEnabled reports whether default Cohort FairSharing is enabled cluster-wide.
func (c ComputeConfig) EffectiveFairSharingEnabled() bool {
	return c.EnableFairSharing != nil && *c.EnableFairSharing
}

// EffectiveDefaultQueue returns the cluster-wide default LocalQueue ("reserved", "ondemand", or "spot"),
// or "" when all queues are disabled.
func (c ComputeConfig) EffectiveDefaultQueue() string {
	if q := strings.TrimSpace(c.DefaultQueue); q != "" {
		return q
	}
	if c.EffectiveOnDemandEnabled() {
		return queueNameOnDemand
	}
	if c.EffectiveSpotEnabled() {
		return queueNameSpot
	}
	if c.EffectiveReservedEnabled() {
		return naming.ReservedQueueName
	}
	return ""
}

// SharedObjectRef identifies a platform ConfigMap or Secret mirrored into Workspace namespaces.
// Every mirrored Secret — including Secrets inside the platform namespace — must explicitly
// carry label workspace.scclabs.dev/shareable="true". Sensitive system Secrets (ServiceAccount
// tokens, bootstrap tokens, Helm releases, platform-managed Secrets, webhook/metrics
// certificates, and security.blockedSharedSecretNames) are always refused.
type SharedObjectRef struct {
	// Name is the source object name (required, DNS-1123 subdomain).
	Name string `json:"name"`
	// Namespace is the source namespace (defaults to the operator platform namespace when empty).
	Namespace string `json:"namespace,omitempty"`
	// TargetName overrides the object name in each Workspace namespace (defaults to Name).
	TargetName string `json:"targetName,omitempty"`
	// AttachImagePullSecret, for Secrets only, appends TargetName to each Workspace's
	// default ServiceAccount imagePullSecrets.
	AttachImagePullSecret bool `json:"attachImagePullSecret,omitempty"`
}

// EffectiveTargetName returns the destination object name inside a Workspace namespace.
func (r SharedObjectRef) EffectiveTargetName() string {
	if t := strings.TrimSpace(r.TargetName); t != "" {
		return t
	}
	return strings.TrimSpace(r.Name)
}

// EffectiveNamespace returns the source namespace, defaulting to platformNS when omitted.
func (r SharedObjectRef) EffectiveNamespace(platformNS string) string {
	if ns := strings.TrimSpace(r.Namespace); ns != "" {
		return ns
	}
	return platformNS
}

// SharedResourcesConfig lists platform ConfigMaps and Secrets synced into Workspace namespaces.
type SharedResourcesConfig struct {
	ConfigMaps []SharedObjectRef `json:"configMaps,omitempty"`
	Secrets    []SharedObjectRef `json:"secrets,omitempty"`
}

// GPUConfig configures multi-vendor GPU extended resources, vendor isolation rules, and controlled MIG support.
type GPUConfig struct {
	// ResourceNames lists additional extended GPU resource names recognized across nodes,
	// Kueue ClusterQueues, and InstanceTypes (e.g. "amd.com/gpu", "huawei.com/Ascend910").
	ResourceNames []string `json:"resourceNames,omitempty"`
	// AllowMIGInstanceTypes enables controlled nvidia.com/mig-* InstanceType injection
	// via the admission webhook.
	AllowMIGInstanceTypes bool `json:"allowMIGInstanceTypes,omitempty"`
	// VendorRules optionally extends or overrides built-in accelerator vendor isolation rules.
	VendorRules []AcceleratorVendorRule `json:"vendorRules,omitempty"`
}

func cloneVendorRule(r AcceleratorVendorRule) AcceleratorVendorRule {
	out := r
	if p := strings.TrimSpace(r.ResourcePrefix); p != "" {
		out.ResourcePrefix = p
	}
	out.VoidIsolationEnvs = maps.Clone(r.VoidIsolationEnvs)
	out.ForbiddenEnvKeys = slices.Clone(r.ForbiddenEnvKeys)
	return out
}

func mergeVendorRule(base, override AcceleratorVendorRule) AcceleratorVendorRule {
	merged := cloneVendorRule(base)
	if mig := strings.TrimSpace(override.MIGResourcePrefix); mig != "" {
		merged.MIGResourcePrefix = mig
	}
	if rc := strings.TrimSpace(override.RuntimeClassName); rc != "" {
		merged.RuntimeClassName = rc
	}
	if override.VoidIsolationEnvs != nil {
		merged.VoidIsolationEnvs = maps.Clone(override.VoidIsolationEnvs)
	}
	if len(override.ForbiddenEnvKeys) > 0 {
		merged.ForbiddenEnvKeys = slices.Clone(override.ForbiddenEnvKeys)
	}
	return merged
}

// EffectiveVendorRules returns built-in vendor rules merged with configured overrides.
func (g GPUConfig) EffectiveVendorRules() []AcceleratorVendorRule {
	base := DefaultAcceleratorVendorRules()
	if len(g.VendorRules) == 0 {
		return base
	}
	out := make([]AcceleratorVendorRule, 0, len(base)+len(g.VendorRules))
	for _, r := range base {
		out = append(out, cloneVendorRule(r))
	}
	for _, r := range g.VendorRules {
		prefix := strings.TrimSpace(r.ResourcePrefix)
		replaced := false
		for i := range out {
			if out[i].ResourcePrefix == prefix {
				out[i] = mergeVendorRule(out[i], r)
				replaced = true
				break
			}
		}
		if !replaced {
			out = append(out, cloneVendorRule(r))
		}
	}
	return out
}

// parsedNetworkCache holds immutable pre-parsed IPv4/IPv6 CIDR slices, netip prefixes,
// and TCP port ranges built once during Parse() so network controllers do zero repeated
// string/CIDR/port parsing per reconcile.
type parsedNetworkCache struct {
	defaultEgressDenyV4     []string
	defaultEgressDenyV6     []string
	defaultEgressDenyPrefix []netip.Prefix

	allowedEgressV4     []string
	allowedEgressV6     []string
	allowedEgressPrefix []netip.Prefix

	allowAllExceptV4 []string
	allowAllExceptV6 []string

	nodeCIDRsV4 []string
	nodeCIDRsV6 []string
	nodeIPCIDRs []string

	ingressCIDRsV4 []string
	ingressCIDRsV6 []string

	intranetCIDRs   []ParsedCIDRRange
	deniedNodePorts []PortRange
	hasIPv6         bool
}

// Config is the platform config the operator reads.
type Config struct {
	// NamespacePrefix is optionally prepended to workspace names (empty for 1:1 naming).
	NamespacePrefix string `json:"namespacePrefix,omitempty"`
	// DefaultHotSpareNodes mirrors Compute.DefaultHotSpareNodes for legacy top-level callers.
	DefaultHotSpareNodes int32 `json:"defaultHotSpareNodes,omitempty"`

	Ingress Ingress `json:"ingress"`
	Gateway Gateway `json:"gateway,omitzero"`

	Compute         ComputeConfig         `json:"compute,omitzero"`
	InstanceTypes   InstanceTypes         `json:"instanceTypes"`
	Network         Network               `json:"network"`
	Storage         StorageConfig         `json:"storage"`
	Integrations    IntegrationsConfig    `json:"integrations,omitzero"`
	Security        SecurityConfig        `json:"security,omitzero"`
	DefaultQuota    DefaultQuota          `json:"defaultQuota,omitzero"`
	PodSecurity     PodSecurityConfig     `json:"podSecurity"`
	SharedResources SharedResourcesConfig `json:"sharedResources,omitzero"`
	GPU             GPUConfig             `json:"gpu,omitzero"`
	ResourcePool    ResourcePoolConfig    `json:"resourcePool,omitzero"`
	Lifecycle       LifecycleConfig       `json:"lifecycle,omitzero"`

	netCache              *parsedNetworkCache
	intranetCIDRsExplicit bool
	csiRulesFP            string
	configHash            uint64
	hardwareHash          uint64
	networkHash           uint64
	sharedResHash         uint64
	defaultQuotaHash      uint64
	computeHash           uint64
}

// ConfigHash returns a deterministic 64-bit hash of the full platform configuration.
func (c *Config) ConfigHash() uint64 {
	if c == nil {
		return 0
	}
	return c.configHash
}

// HardwareProbeHash returns a deterministic 64-bit hash covering only GPU, InstanceTypes,
// and ResourcePool settings so unrelated ConfigMap edits do not re-enqueue all cluster Nodes.
func (c *Config) HardwareProbeHash() uint64 {
	if c == nil {
		return 0
	}
	return c.hardwareHash
}

// NetworkHash returns a deterministic 64-bit hash covering Network, Ingress,
// Gateway, and GatewayAPI integration settings.
func (c *Config) NetworkHash() uint64 {
	if c == nil {
		return 0
	}
	return c.networkHash
}

// DefaultQuotaHash returns a deterministic 64-bit hash covering DefaultQuota and GPU resource names.
func (c *Config) DefaultQuotaHash() uint64 {
	if c == nil {
		return 0
	}
	return c.defaultQuotaHash
}

// ComputeHash returns a deterministic 64-bit hash covering platform Compute settings.
func (c *Config) ComputeHash() uint64 {
	if c == nil {
		return 0
	}
	return c.computeHash
}

// SharedResourcesHash returns a deterministic 64-bit hash covering SharedResources and CSI masks.
func (c *Config) SharedResourcesHash() uint64 {
	if c == nil {
		return 0
	}
	return c.sharedResHash
}

// CSIRulesFingerprint computes a deterministic cache key string for a slice of
// CSI config mask rules.
func CSIRulesFingerprint(rules []CSIConfigMaskRule) string {
	if len(rules) == 0 {
		return ""
	}
	if len(rules) == 1 {
		r := rules[0]
		return r.Provisioner + "\x00" + r.StorageClassPrefix + "\x00" +
			r.ConfigMapName + "\x00" + r.MountSubPath + "\x00" + r.MaskFileName
	}
	var b strings.Builder
	for i, r := range rules {
		if i > 0 {
			b.WriteByte('\x01')
		}
		b.WriteString(r.Provisioner)
		b.WriteByte('\x00')
		b.WriteString(r.StorageClassPrefix)
		b.WriteByte('\x00')
		b.WriteString(r.ConfigMapName)
		b.WriteByte('\x00')
		b.WriteString(r.MountSubPath)
		b.WriteByte('\x00')
		b.WriteString(r.MaskFileName)
	}
	return b.String()
}

// CSIRulesFingerprint returns the precomputed fingerprint for Storage.CSIConfigMasks,
// or computes it on the fly for manually constructed Config literals.
func (c *Config) CSIRulesFingerprint() string {
	if c == nil || len(c.Storage.CSIConfigMasks) == 0 {
		return ""
	}
	if c.csiRulesFP != "" {
		return c.csiRulesFP
	}
	return CSIRulesFingerprint(c.Storage.CSIConfigMasks)
}

// networkCache returns the pre-parsed immutable network cache built during Parse,
// or computes one on the fly for manually constructed test Config literals.
func (c *Config) networkCache() *parsedNetworkCache {
	if c == nil {
		return nil
	}
	if c.netCache != nil {
		return c.netCache
	}
	return buildParsedNetworkCache(&c.Network, &c.Ingress)
}

// DefaultEgressDenyCIDRsV4 returns pre-parsed IPv4 CIDRs from Network.DefaultEgressDenyCIDRs.
// Callers must treat the returned slice as read-only.
func (c *Config) DefaultEgressDenyCIDRsV4() []string {
	if nc := c.networkCache(); nc != nil {
		return nc.defaultEgressDenyV4
	}
	return nil
}

// DefaultEgressDenyCIDRsV6 returns pre-parsed IPv6 CIDRs from Network.DefaultEgressDenyCIDRs.
// Callers must treat the returned slice as read-only.
func (c *Config) DefaultEgressDenyCIDRsV6() []string {
	if nc := c.networkCache(); nc != nil {
		return nc.defaultEgressDenyV6
	}
	return nil
}

// DefaultEgressDenyPrefixes returns pre-parsed netip.Prefix entries for Network.DefaultEgressDenyCIDRs.
// Callers must treat the returned slice as read-only.
func (c *Config) DefaultEgressDenyPrefixes() []netip.Prefix {
	if nc := c.networkCache(); nc != nil {
		return nc.defaultEgressDenyPrefix
	}
	return nil
}

// AllowedEgressCIDRsV4 returns pre-parsed IPv4 CIDRs from Network.AllowedEgressCIDRs.
// Callers must treat the returned slice as read-only.
func (c *Config) AllowedEgressCIDRsV4() []string {
	if nc := c.networkCache(); nc != nil {
		return nc.allowedEgressV4
	}
	return nil
}

// AllowedEgressCIDRsV6 returns pre-parsed IPv6 CIDRs from Network.AllowedEgressCIDRs.
// Callers must treat the returned slice as read-only.
func (c *Config) AllowedEgressCIDRsV6() []string {
	if nc := c.networkCache(); nc != nil {
		return nc.allowedEgressV6
	}
	return nil
}

// AllowedEgressPrefixes returns pre-parsed netip.Prefix entries for Network.AllowedEgressCIDRs.
// Callers must treat the returned slice as read-only.
func (c *Config) AllowedEgressPrefixes() []netip.Prefix {
	if nc := c.networkCache(); nc != nil {
		return nc.allowedEgressPrefix
	}
	return nil
}

// AllowAllExceptCIDRsV4 returns the deduplicated pre-parsed IPv4 exclusion CIDRs
// combining DefaultEgressDenyCIDRs, IntranetCIDRs, ClusterCIDRs, PodCIDRs, and ServiceCIDRs.
// Callers must treat the returned slice as read-only.
func (c *Config) AllowAllExceptCIDRsV4() []string {
	if nc := c.networkCache(); nc != nil {
		return nc.allowAllExceptV4
	}
	return nil
}

// AllowAllExceptCIDRsV6 returns the deduplicated pre-parsed IPv6 exclusion CIDRs
// combining DefaultEgressDenyCIDRs, IntranetCIDRs, ClusterCIDRs, PodCIDRs, and ServiceCIDRs.
// Callers must treat the returned slice as read-only.
func (c *Config) AllowAllExceptCIDRsV6() []string {
	if nc := c.networkCache(); nc != nil {
		return nc.allowAllExceptV6
	}
	return nil
}

// NodeCIDRsV4 returns pre-parsed IPv4 CIDRs from Network.NodeCIDRs.
// Callers must treat the returned slice as read-only.
func (c *Config) NodeCIDRsV4() []string {
	if nc := c.networkCache(); nc != nil {
		return nc.nodeCIDRsV4
	}
	return nil
}

// NodeCIDRsV6 returns pre-parsed IPv6 CIDRs from Network.NodeCIDRs.
// Callers must treat the returned slice as read-only.
func (c *Config) NodeCIDRsV6() []string {
	if nc := c.networkCache(); nc != nil {
		return nc.nodeCIDRsV6
	}
	return nil
}

// NodeIPCIDRs returns pre-formatted host CIDRs (/32 or /128) for Network.NodeIPs.
// Callers must treat the returned slice as read-only.
func (c *Config) NodeIPCIDRs() []string {
	if nc := c.networkCache(); nc != nil {
		return nc.nodeIPCIDRs
	}
	return nil
}

// IngressCIDRsV4 returns pre-parsed IPv4 CIDRs from Ingress.CIDRs.
// Callers must treat the returned slice as read-only.
func (c *Config) IngressCIDRsV4() []string {
	if nc := c.networkCache(); nc != nil {
		return nc.ingressCIDRsV4
	}
	return nil
}

// IngressCIDRsV6 returns pre-parsed IPv6 CIDRs from Ingress.CIDRs.
// Callers must treat the returned slice as read-only.
func (c *Config) IngressCIDRsV6() []string {
	if nc := c.networkCache(); nc != nil {
		return nc.ingressCIDRsV6
	}
	return nil
}

// ParsedDeniedNodePorts returns the pre-parsed denied node port ranges
// (falling back to DefaultDeniedNodePorts when DeniedNodePorts is empty).
// Callers must treat the returned slice as read-only.
func (c *Config) ParsedDeniedNodePorts() []PortRange {
	if nc := c.networkCache(); nc != nil {
		return nc.deniedNodePorts
	}
	return nil
}

// ParsedIntranetCIDRs returns pre-parsed IntranetCIDRs entries including any
// optional port-scoped deny ranges. Callers must treat the returned slice as read-only.
func (c *Config) ParsedIntranetCIDRs() []ParsedCIDRRange {
	if nc := c.networkCache(); nc != nil {
		return nc.intranetCIDRs
	}
	return nil
}

// HasExplicitIntranetCIDRs reports whether network.intranetCIDRs was explicitly
// configured as non-empty in platform config (rather than populated from defaults).
func (c *Config) HasExplicitIntranetCIDRs() bool {
	if c == nil || len(c.Network.IntranetCIDRs) == 0 {
		return false
	}
	if c.configHash == 0 {
		return true
	}
	return c.intranetCIDRsExplicit
}

// HasIPv6CIDRs reports whether any configured platform network or ingress CIDR uses IPv6.
func (c *Config) HasIPv6CIDRs() bool {
	if nc := c.networkCache(); nc != nil {
		return nc.hasIPv6
	}
	return false
}

func defaultQuantity(q *resource.Quantity, v string) {
	if q.IsZero() {
		*q = resource.MustParse(v)
	}
}

func validateOptionalGuardrails(g OptionalInstanceTypeGuardrails) error {
	for _, f := range []struct {
		name string
		qty  resource.Quantity
	}{
		{"instanceTypes.optionalGuardrails.maxCPUPerGPU", g.MaxCPUPerGPU},
		{"instanceTypes.optionalGuardrails.maxMemoryPerGPU", g.MaxMemoryPerGPU},
		{"instanceTypes.optionalGuardrails.maxCPUOnlyPodCPU", g.MaxCPUOnlyPodCPU},
		{"instanceTypes.optionalGuardrails.maxCPUOnlyPodMemory", g.MaxCPUOnlyPodMemory},
		{"instanceTypes.optionalGuardrails.defaultCPU", g.DefaultCPU},
		{"instanceTypes.optionalGuardrails.defaultMemory", g.DefaultMemory},
	} {
		if f.qty.Sign() <= 0 {
			return fmt.Errorf("%s must be greater than zero", f.name)
		}
	}
	return nil
}

var defaultAllowedRDMAAnnotationPrefixes = []string{
	"v1.multus-cni.io/",
	"ipam.spidernet.io/",
	"cni.projectcalico.org/",
	"whereabouts.cni.cncf.io/",
	"k8s.ovn.org/",
}

// ValidateRDMAAnnotations checks that every key in an InstanceType's
// spec.rdma.annotations complies with the platform's allowed CNI/IPAM prefix
// list and forbidden key policy before Pod admission copies them onto Pods (SEC-21).
func (c *Config) ValidateRDMAAnnotations(annotations map[string]string) error {
	var rdma InstanceTypeRDMA
	if c != nil {
		rdma = c.InstanceTypes.RDMA
	}
	for k := range annotations {
		if !isAllowedRDMAAnnotationKey(k, rdma) {
			return fmt.Errorf(
				"instanceType rdma.annotations[%q] is not allowed by platform RDMA annotation policy",
				k,
			)
		}
	}
	return nil
}

func isAllowedRDMAAnnotationKey(k string, rdma InstanceTypeRDMA) bool {
	if k == multusNetworksAnnotation {
		return true
	}
	if strings.HasPrefix(k, "workspace.scclabs.dev/") ||
		strings.Contains(k, ".workspace.scclabs.dev/") ||
		strings.Contains(k, "kubernetes.io/") ||
		strings.Contains(k, "k8s.io/") {
		return false
	}
	if k == spiderpoolStaticIP || k == spiderpoolStaticIPs {
		return false
	}
	for _, bad := range rdma.ForbiddenAnnotationKeys {
		if strings.TrimSpace(bad) == k {
			return false
		}
	}
	prefixes := rdma.AllowedAnnotationPrefixes
	if len(prefixes) == 0 {
		prefixes = defaultAllowedRDMAAnnotationPrefixes
	}
	for _, pfx := range prefixes {
		if p := strings.TrimSpace(pfx); p != "" && strings.HasPrefix(k, p) {
			return len(validation.IsQualifiedName(k)) == 0
		}
	}
	return false
}

func isForbiddenRDMAResource(name corev1.ResourceName, extraGPUs []string) bool {
	switch name {
	case corev1.ResourceCPU,
		corev1.ResourceMemory,
		corev1.ResourceEphemeralStorage,
		"nvidia.com/gpu",
		"amd.com/gpu":
		return true
	}
	s := string(name)
	if strings.HasPrefix(s, ascendResourcePrefix) || strings.HasPrefix(s, migResourcePrefix) ||
		strings.HasPrefix(s, "hugepages-") || strings.HasSuffix(s, "/gpu") ||
		strings.HasPrefix(s, "kubernetes.io/") || strings.HasPrefix(s, "k8s.io/") ||
		strings.Contains(s, ".kubernetes.io/") || strings.Contains(s, ".k8s.io/") {
		return true
	}
	for _, g := range extraGPUs {
		if strings.TrimSpace(g) == s {
			return true
		}
	}
	return false
}

func validateInstanceTypeRDMA(rdma InstanceTypeRDMA, extraGPUs []string) error {
	switch rdma.Mode {
	case "IB":
		if len(rdma.Annotations) > 0 {
			return fmt.Errorf("instanceTypes.rdma.annotations is only allowed when mode is Multus")
		}
	case "Multus":
		if len(rdma.Annotations) == 0 {
			return fmt.Errorf("instanceTypes.rdma.annotations is required when mode is Multus")
		}
	default:
		return fmt.Errorf(
			"invalid instanceTypes.rdma.mode %q: must be Multus or IB (HostNetwork is forbidden)",
			rdma.Mode,
		)
	}
	if len(rdma.Annotations) > 32 {
		return fmt.Errorf("instanceTypes.rdma.annotations has %d entries; max is 32", len(rdma.Annotations))
	}
	for k := range rdma.Annotations {
		if !isAllowedRDMAAnnotationKey(k, rdma) {
			return fmt.Errorf(
				"instanceTypes.rdma.annotations[%q] is not allowed; reserved or static-IP keys are forbidden",
				k,
			)
		}
	}
	if len(rdma.Resources) > 8 {
		return fmt.Errorf("instanceTypes.rdma.resources has %d entries; max is 8", len(rdma.Resources))
	}
	for name, qty := range rdma.Resources {
		resStr := string(name)
		if !strings.Contains(resStr, "/") || len(validation.IsQualifiedName(resStr)) > 0 {
			return fmt.Errorf("instanceTypes.rdma.resources[%q] must be a valid extended resource name", name)
		}
		if isForbiddenRDMAResource(name, extraGPUs) {
			return fmt.Errorf("instanceTypes.rdma.resources must not declare base/GPU/MIG resource %q", name)
		}
		if qty.Sign() <= 0 {
			return fmt.Errorf("instanceTypes.rdma.resources[%q] must be greater than zero", name)
		}
		if _, ok := qty.AsInt64(); !ok || qty.MilliValue()%1000 != 0 {
			return fmt.Errorf("instanceTypes.rdma.resources[%q] must be a whole integer quantity, got %s", name, qty.String())
		}
	}
	return nil
}

type computeConfigAlias ComputeConfig

type rawComputeConfig struct {
	computeConfigAlias
	RawDefaultHotSpareNodes *int32 `json:"defaultHotSpareNodes,omitempty"`
}

type configAlias Config

type rawConfig struct {
	configAlias
	RawDefaultHotSpareNodes *int32           `json:"defaultHotSpareNodes,omitempty"`
	RawCompute              rawComputeConfig `json:"compute,omitzero"`
}

// Parse parses YAML in a single pass, applies defaults, validates all fields
// strictly, and builds the immutable pre-parsed network cache.
func Parse(data []byte) (*Config, error) {
	return parseYAML(data, false)
}

// ParseStrict parses YAML rejecting unknown fields (useful for kubectl ws doctor and CI validation).
func ParseStrict(data []byte) (*Config, error) {
	return parseYAML(data, true)
}

func parseYAML(data []byte, strict bool) (*Config, error) {
	var raw rawConfig
	if len(data) > 0 {
		var err error
		if strict {
			err = yaml.UnmarshalStrict(data, &raw)
		} else {
			err = yaml.Unmarshal(data, &raw)
		}
		if err != nil {
			return nil, fmt.Errorf("parse platform config: %w", err)
		}
	}
	c := (*Config)(&raw.configAlias)
	c.Compute = ComputeConfig(raw.RawCompute.computeConfigAlias)

	if err := applyHotSpareDefault(c, raw.RawCompute.RawDefaultHotSpareNodes, raw.RawDefaultHotSpareNodes); err != nil {
		return nil, err
	}
	if err := applyIngressAndGatewayDefaults(&c.Ingress, &c.Gateway); err != nil {
		return nil, err
	}
	if err := validateGPUConfig(&c.GPU); err != nil {
		return nil, err
	}
	if err := applyInstanceTypesDefaults(&c.InstanceTypes, c.GPU.ResourceNames); err != nil {
		return nil, err
	}
	c.intranetCIDRsExplicit = c.Network.IntranetCIDRs != nil
	applyBaseDefaults(c)

	if err := validateAllConfigSections(c); err != nil {
		return nil, err
	}
	c.netCache = buildParsedNetworkCache(&c.Network, &c.Ingress)
	c.csiRulesFP = CSIRulesFingerprint(c.Storage.CSIConfigMasks)
	computeConfigHashes(c, data)
	return c, nil
}

func hashMarshaled(v any) uint64 {
	b, _ := yaml.Marshal(v)
	h := fnv.New64a()
	_, _ = h.Write(b)
	return h.Sum64()
}

func computeConfigHashes(c *Config, rawData []byte) {
	h := fnv.New64a()
	if len(rawData) > 0 {
		_, _ = h.Write(rawData)
	} else {
		_, _ = h.Write([]byte("default"))
	}
	c.configHash = h.Sum64()
	c.hardwareHash = hashMarshaled(struct {
		GPU           GPUConfig
		InstanceTypes InstanceTypes
		ResourcePool  ResourcePoolConfig
	}{c.GPU, c.InstanceTypes, c.ResourcePool})
	c.networkHash = hashMarshaled(struct {
		Network                 Network
		Ingress                 Ingress
		Gateway                 Gateway
		GatewayAPI              bool
		Inference               bool
		RoCEPolicyFor           string
		ExemptNamespaceSuffixes []string
	}{
		c.Network,
		c.Ingress,
		c.Gateway,
		c.Integrations.GatewayAPI,
		c.Integrations.Inference,
		c.EffectiveRoCEPolicyFor(),
		c.Security.ExemptNamespaceSuffixes,
	})
	c.sharedResHash = hashMarshaled(struct {
		SharedResources          SharedResourcesConfig
		CSIConfigMasks           []CSIConfigMaskRule
		BlockedSharedSecretNames []string
		ReservedSecretPrefixes   []string
	}{
		c.SharedResources,
		c.Storage.CSIConfigMasks,
		c.Security.BlockedSharedSecretNames,
		c.Security.ReservedSecretPrefixes,
	})
	c.defaultQuotaHash = hashMarshaled(struct {
		DefaultQuota DefaultQuota
		GPUResources []string
	}{c.DefaultQuota, c.GPU.ResourceNames})
	c.computeHash = hashMarshaled(c.Compute)
}

func applyHotSpareDefault(c *Config, computeVal, topLevelVal *int32) error {
	switch {
	case computeVal != nil:
		if *computeVal < 0 {
			return fmt.Errorf("compute.defaultHotSpareNodes must be >= 0, got %d", *computeVal)
		}
		c.Compute.DefaultHotSpareNodes = *computeVal
		c.DefaultHotSpareNodes = *computeVal
	case topLevelVal != nil:
		if *topLevelVal < 0 {
			return fmt.Errorf("defaultHotSpareNodes must be >= 0, got %d", *topLevelVal)
		}
		c.DefaultHotSpareNodes = *topLevelVal
		c.Compute.DefaultHotSpareNodes = *topLevelVal
	default:
		c.Compute.DefaultHotSpareNodes = DefaultHotSpareNodesCount
		c.DefaultHotSpareNodes = DefaultHotSpareNodesCount
	}
	return nil
}

func applyIngressAndGatewayDefaults(ing *Ingress, gw *Gateway) error {
	if ing.Port == 0 {
		ing.Port = 443
	}
	if ing.Port < 1 || ing.Port > 65535 {
		return fmt.Errorf("ingress.port must be between 1 and 65535, got %d", ing.Port)
	}
	ing.Domain = strings.TrimSpace(ing.Domain)
	if ing.Domain != "" {
		trimmedDomain := strings.TrimPrefix(ing.Domain, "*.")
		if strings.ContainsAny(ing.Domain, " \t\r\n/") || len(validation.IsDNS1123Subdomain(trimmedDomain)) > 0 {
			return fmt.Errorf("ingress.domain %q: must be a valid DNS domain", ing.Domain)
		}
	}
	ing.Namespace = strings.TrimSpace(ing.Namespace)
	if ing.Namespace != "" {
		if errs := validation.IsDNS1123Label(ing.Namespace); len(errs) > 0 {
			return fmt.Errorf("ingress.namespace %q: %s", ing.Namespace, errs[0])
		}
	}
	if err := validateCIDRSlice("ingress.cidrs", ing.CIDRs); err != nil {
		return err
	}

	gw.Name = strings.TrimSpace(gw.Name)
	if gw.Name != "" {
		if errs := validation.IsDNS1123Subdomain(gw.Name); len(errs) > 0 {
			return fmt.Errorf("gateway.name %q: %s", gw.Name, errs[0])
		}
	}
	gw.Namespace = strings.TrimSpace(gw.Namespace)
	gw.DedicatedWorkspaceLabel = strings.TrimSpace(gw.DedicatedWorkspaceLabel)
	if gw.DedicatedWorkspaceLabel == "" {
		gw.DedicatedWorkspaceLabel = DefaultDedicatedWorkspaceLabel
	}
	if errs := validation.IsQualifiedName(gw.DedicatedWorkspaceLabel); len(errs) > 0 {
		return fmt.Errorf("gateway.dedicatedWorkspaceLabel %q: %s", gw.DedicatedWorkspaceLabel, errs[0])
	}
	gw.DedicatedNamespaceLabel = strings.TrimSpace(gw.DedicatedNamespaceLabel)
	if gw.DedicatedNamespaceLabel == "" {
		gw.DedicatedNamespaceLabel = DefaultDedicatedNamespaceLabel
	}
	if errs := validation.IsQualifiedName(gw.DedicatedNamespaceLabel); len(errs) > 0 {
		return fmt.Errorf("gateway.dedicatedNamespaceLabel %q: %s", gw.DedicatedNamespaceLabel, errs[0])
	}
	return nil
}

func applyInstanceTypesDefaults(it *InstanceTypes, extraGPUs []string) error {
	it.DefaultPolicy = strings.TrimSpace(it.DefaultPolicy)
	if it.DefaultPolicy == "" {
		// An unset policy must not read as "native resources are fine": that
		// silently disabled the InstanceType catalog on every default deployment,
		// letting raw GPU requests bypass GPU/accelerator bookkeeping. Strict is
		// the fail-closed default; Optional must be written out explicitly.
		it.DefaultPolicy = "Strict"
	}
	if it.DefaultPolicy != "Strict" && it.DefaultPolicy != "Optional" {
		return fmt.Errorf(
			"invalid instanceTypes.defaultPolicy %q: must be Strict or Optional",
			it.DefaultPolicy,
		)
	}
	if it.Reserved.CPU.Sign() < 0 {
		return fmt.Errorf("instanceTypes.reserved.cpu must be non-negative, got %s", it.Reserved.CPU.String())
	}
	if it.Reserved.Memory.Sign() < 0 {
		return fmt.Errorf("instanceTypes.reserved.memory must be non-negative, got %s", it.Reserved.Memory.String())
	}
	defaultQuantity(&it.Reserved.CPU, "2")
	defaultQuantity(&it.Reserved.Memory, "16Gi")
	defaultQuantity(&it.OptionalGuardrails.MaxCPUPerGPU, "24")
	defaultQuantity(&it.OptionalGuardrails.MaxMemoryPerGPU, "192Gi")
	defaultQuantity(&it.OptionalGuardrails.MaxCPUOnlyPodCPU, "32")
	defaultQuantity(&it.OptionalGuardrails.MaxCPUOnlyPodMemory, "128Gi")
	defaultQuantity(&it.OptionalGuardrails.DefaultCPU, "500m")
	defaultQuantity(&it.OptionalGuardrails.DefaultMemory, "1Gi")
	if err := validateOptionalGuardrails(it.OptionalGuardrails); err != nil {
		return err
	}
	if it.RDMA.Mode == "" {
		if len(it.RDMA.Annotations) > 0 {
			it.RDMA.Mode = "Multus"
		} else {
			it.RDMA.Mode = "IB"
		}
	}
	return validateInstanceTypeRDMA(it.RDMA, extraGPUs)
}

func applyBaseDefaults(c *Config) {
	c.Network.SandboxNamespace = strings.TrimSpace(c.Network.SandboxNamespace)
	if c.Network.DNSNamespace == "" {
		c.Network.DNSNamespace = "kube-system"
	}
	if c.Network.DefaultEgressDenyCIDRs == nil {
		c.Network.DefaultEgressDenyCIDRs = DefaultEgressDenyCIDRs()
	}
	if c.Network.IntranetCIDRs == nil {
		c.Network.IntranetCIDRs = DefaultIntranetCIDRs()
	}
	if c.Storage.DefaultTrashRetention == "" {
		c.Storage.DefaultTrashRetention = "168h"
	}
	if c.PodSecurity.Enforce == "" {
		c.PodSecurity.Enforce = PodSecurityBaseline
	}
	if c.PodSecurity.Audit == "" {
		c.PodSecurity.Audit = PodSecurityBaseline
	}
	if c.PodSecurity.Warn == "" {
		c.PodSecurity.Warn = PodSecurityBaseline
	}
	if c.Security.TrustedControllerNamespaces == nil {
		c.Security.TrustedControllerNamespaces = DefaultTrustedControllerNamespaces()
		if c.Integrations.DevBox {
			c.Security.TrustedControllerNamespaces = append(c.Security.TrustedControllerNamespaces, "devbox-system")
		}
		if c.Integrations.Training {
			c.Security.TrustedControllerNamespaces = append(c.Security.TrustedControllerNamespaces, "training-system")
		}
		if c.Integrations.Inference {
			c.Security.TrustedControllerNamespaces = append(c.Security.TrustedControllerNamespaces, "inference-system")
		}
		c.Security.TrustedControllerNamespaces = appendUniqueStrings(
			c.Security.TrustedControllerNamespaces,
			c.Security.EffectiveControllerOwnedNamespaces(),
		)
	}
}

func validateAllConfigSections(c *Config) error {
	if err := validateBaseConfigFields(c); err != nil {
		return err
	}
	if err := validateNetworkConfig(&c.Network); err != nil {
		return err
	}
	if err := validateStorageConfig(&c.Storage); err != nil {
		return err
	}
	if err := validateSecurityConfig(&c.Security); err != nil {
		return err
	}
	if err := validateDefaultQuota(c.DefaultQuota); err != nil {
		return err
	}
	if err := validateComputeConfig(&c.Compute); err != nil {
		return err
	}
	blockedSecrets := appendUniqueStrings(
		appendUniqueStrings(nil, c.Security.ReservedSecretNames),
		c.Security.BlockedSharedSecretNames,
	)
	if err := validateSharedResources(
		&c.SharedResources, blockedSecrets, c.Security.ReservedSecretPrefixes, c.Storage.CSIConfigMasks,
	); err != nil {
		return err
	}
	return validateResourcePoolConfig(&c.ResourcePool)
}

func validateBaseConfigFields(c *Config) error {
	c.NamespacePrefix = strings.TrimSpace(c.NamespacePrefix)
	if c.NamespacePrefix != "" {
		// Ensure prefix + "a" produces a valid DNS-1123 label (at most 23 chars so 40-char workspace fits 63).
		if len(c.NamespacePrefix) > 23 {
			return fmt.Errorf("namespacePrefix %q exceeds 23 characters", c.NamespacePrefix)
		}
		if errs := validation.IsDNS1123Label(c.NamespacePrefix + "a"); len(errs) > 0 {
			return fmt.Errorf("namespacePrefix %q is not a valid DNS label prefix: %s", c.NamespacePrefix, errs[0])
		}
	}
	if c.Gateway.Namespace != "" {
		if errs := validation.IsDNS1123Label(strings.TrimSpace(c.Gateway.Namespace)); len(errs) > 0 {
			return fmt.Errorf("gateway.namespace %q: %s", c.Gateway.Namespace, errs[0])
		}
	}
	for _, level := range []struct {
		field string
		val   string
	}{
		{"podSecurity.enforce", c.PodSecurity.Enforce},
		{"podSecurity.audit", c.PodSecurity.Audit},
		{"podSecurity.warn", c.PodSecurity.Warn},
	} {
		switch level.val {
		case PodSecurityPrivileged, PodSecurityBaseline, PodSecurityRestricted:
		default:
			return fmt.Errorf("%s %q must be privileged, baseline, or restricted", level.field, level.val)
		}
	}
	if d := strings.TrimSpace(c.Storage.DefaultTrashRetention); d != "" {
		parsed, err := time.ParseDuration(d)
		if err != nil || parsed <= 0 {
			return fmt.Errorf("storage.defaultTrashRetention %q must be a positive duration", d)
		}
	}
	for i := range c.GPU.VendorRules {
		vr := &c.GPU.VendorRules[i]
		vr.ResourcePrefix = strings.TrimSpace(vr.ResourcePrefix)
		if !isValidGPUVendorResourcePrefix(vr.ResourcePrefix) {
			return fmt.Errorf(
				"gpu.vendorRules[%d].resourcePrefix %q: must be a valid non-reserved vendor resource prefix containing '/'",
				i, vr.ResourcePrefix,
			)
		}
		vr.MIGResourcePrefix = strings.TrimSpace(vr.MIGResourcePrefix)
		if vr.MIGResourcePrefix != "" && !isValidGPUVendorResourcePrefix(vr.MIGResourcePrefix) {
			return fmt.Errorf(
				"gpu.vendorRules[%d].migResourcePrefix %q: must be a valid non-reserved resource prefix containing '/'",
				i, vr.MIGResourcePrefix,
			)
		}
		if rc := strings.TrimSpace(vr.RuntimeClassName); rc != "" {
			if errs := validation.IsDNS1123Subdomain(rc); len(errs) > 0 {
				return fmt.Errorf("gpu.vendorRules[%d].runtimeClassName %q: %s", i, rc, errs[0])
			}
			vr.RuntimeClassName = rc
		}
		for j, envKey := range vr.ForbiddenEnvKeys {
			k := strings.TrimSpace(envKey)
			if k == "" || len(validation.IsEnvVarName(k)) > 0 {
				return fmt.Errorf(
					"gpu.vendorRules[%d].forbiddenEnvKeys[%d] %q: must be a valid environment variable name",
					i, j, envKey,
				)
			}
			vr.ForbiddenEnvKeys[j] = k
		}
		for envKey := range vr.VoidIsolationEnvs {
			if strings.TrimSpace(envKey) == "" || len(validation.IsEnvVarName(envKey)) > 0 {
				return fmt.Errorf(
					"gpu.vendorRules[%d].voidIsolationEnvs[%q]: key must be a valid environment variable name",
					i, envKey,
				)
			}
		}
	}
	return nil
}
