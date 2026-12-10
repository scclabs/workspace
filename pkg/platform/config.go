// Package platform loads the platform config the operator reads: namespace
// prefix, ingress/gateway settings, instance type reservation, N+1 hot spares,
// network settings, shared storage defaults, security settings, and pod security labels.
// The config is an optional ConfigMap written by the platform; missing ConfigMap
// falls back to Parse(nil) defaults.
package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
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
	// PodSecurityBaseline is the default Pod Security Admission level enforced on workspace namespaces.
	PodSecurityBaseline = "baseline"
	// DefaultDedicatedWorkspaceLabel is the default Pod label key identifying dedicated gateway Pods for a Workspace.
	DefaultDedicatedWorkspaceLabel = naming.PrefixGateway + "workspace"
	// DefaultDedicatedNamespaceLabel is the default Pod label key identifying dedicated gateway Pods for a Namespace.
	DefaultDedicatedNamespaceLabel = naming.PrefixGateway + "namespace"
	// DefaultHotSpareNodesCount is the default N+1 hot-spare node reserve when omitted in platform config.
	DefaultHotSpareNodesCount int32 = 1

	queueNameOnDemand        = "ondemand"
	queueNameSpot            = "spot"
	defaultCacheTTL          = 15 * time.Second
	maxTopologyLevels        = 8
	multusNetworksAnnotation = "k8s.v1.cni.cncf.io/networks"
	spiderpoolIPAMPrefix     = "ipam.spidernet.io/"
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
	// for a standalone NamespaceNetwork (defaults to "gateway.scclabs.dev/namespace").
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

// CIDRRange represents an IP CIDR block with optional excluded sub-CIDRs.
type CIDRRange struct {
	CIDR   string   `json:"cidr"`
	Except []string `json:"except,omitempty"`
}

// PortRange represents a validated inclusive TCP port range [Start, End].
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

// DefaultTrustedControllerNamespaces returns the default controller namespaces trusted
// by admission webhooks when security.trustedControllerNamespaces is omitted.
func DefaultTrustedControllerNamespaces() []string {
	return []string{
		"kube-system",
		"kueue-system",
	}
}

// DefaultDeniedNodePorts returns the default TCP management ports blocked toward
// cluster nodes when network.nodeCIDRs is configured without explicit deniedNodePorts.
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
// profiles by name from NamespaceNetwork.spec.egressProfiles.
type EgressProfile struct {
	// Domains lists outbound DNS names or wildcard patterns (e.g. "*.hf.co")
	// enforced through CiliumNetworkPolicy toFQDNs.
	Domains []string `json:"domains,omitempty"`
	// CIDRs lists outbound IP/CIDR blocks allowed when the profile is referenced.
	CIDRs []string `json:"cidrs,omitempty"`
	// Ports optionally restricts CIDRs to the listed TCP destination ports.
	Ports []int32 `json:"ports,omitempty"`
	// HTTPProxy is the proxy URL injected as HTTP_PROXY/HTTPS_PROXY when a
	// NamespaceNetwork opts in via spec.injectProxy.
	HTTPProxy string `json:"httpProxy,omitempty"`
	// NoProxy is injected as NO_PROXY and should list cluster-internal suffixes
	// (e.g. ".svc,.cluster.local") plus bypassed CIDRs.
	NoProxy string `json:"noProxy,omitempty"`
}

// maxEgressProfilePorts bounds the port list of a single egress profile.
const maxEgressProfilePorts = 16

// Network configures workspace isolation.
type Network struct {
	// SystemNamespaces may always reach workspace pods (ingress controller, monitoring).
	SystemNamespaces []string `json:"systemNamespaces,omitempty"`
	// DNSNamespace runs the cluster DNS, allowed when egress is restricted.
	DNSNamespace string `json:"dnsNamespace,omitempty"`
	// SandboxNamespace optionally names a sandbox controller namespace permitted to reach workspace pods.
	SandboxNamespace string `json:"sandboxNamespace,omitempty"`
	// ReservedNamespaces lists extra platform or sibling-project namespaces that Workspaces
	// and modular Namespace* CRs must never claim or label.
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
	// traffic (via Cilium toCIDRSet with optional except, and native NetworkPolicy IPBlock.Except).
	IntranetCIDRs []CIDRRange `json:"intranetCIDRs,omitempty"`
	// ClusterCIDRs lists cluster Pod/cluster CIDRs excluded from native NetworkPolicy allow-all.
	ClusterCIDRs []string `json:"clusterCIDRs,omitempty"`
	// NodeCIDRs lists cluster node network CIDRs whose management ports
	// (DeniedNodePorts) are blocked on outbound workspace traffic.
	NodeCIDRs []string `json:"nodeCIDRs,omitempty"`
	// NodeIPs lists cluster node IP addresses explicitly permitted on API and
	// Ingress ports under native NetworkPolicy fallback.
	NodeIPs []string `json:"nodeIPs,omitempty"`
	// DeniedNodePorts lists TCP ports or inclusive ranges (e.g. "9100", "30000-32767")
	// denied toward cluster nodes. Defaults to DefaultDeniedNodePorts() when NodeCIDRs is set.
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
	// referenced by NamespaceNetwork.spec.egressProfiles. Only Tier 0
	// (workspace-platform ConfigMap) may define them.
	EgressProfiles map[string]EgressProfile `json:"egressProfiles,omitempty"`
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

// StorageConfig configures project trash retention defaults, CSI credential-masking
// rules, and the read-only shared dataset catalog.
type StorageConfig struct {
	DefaultTrashRetention string              `json:"defaultTrashRetention,omitempty"`
	CSIConfigMasks        []CSIConfigMaskRule `json:"csiConfigMasks,omitempty"`
	// SharedDatasets lists read-only platform datasets distributable to tenants.
	SharedDatasets []SharedDatasetConfig `json:"sharedDatasets,omitempty"`
}

// SharedDatasetConfig declares a read-only platform dataset and the storage
// pool it is projected from into tenant Namespaces.
type SharedDatasetConfig struct {
	// Name is the catalog name tenants reference from NamespaceStorage.
	Name string `json:"name"`
	// StorageClassName selects the platform storage pool backing the dataset.
	StorageClassName string `json:"storageClassName,omitempty"`
	// VolumeHandle identifies the pre-provisioned volume or CSI handle.
	VolumeHandle string `json:"volumeHandle,omitempty"`
	// Size is the advertised dataset size (e.g. "10Ti").
	Size string `json:"size,omitempty"`
	// AccessMode is restricted to read-only modes (defaults to ReadOnlyMany).
	AccessMode string `json:"accessMode,omitempty"`
}

// Storage is an alias for StorageConfig preserved for caller compatibility.
type Storage = StorageConfig

// RegistryConfig configures container registry policy defaults.
type RegistryConfig struct {
	// ReservedProjects lists extra registry project names that Workspaces
	// and NamespaceRegistries must never claim or create.
	ReservedProjects []string `json:"reservedProjects,omitempty"`
}

// IntegrationsConfig toggles optional ecosystem integrations managed by the operator.
type IntegrationsConfig struct {
	// DevBox enables DevBox workload integration.
	DevBox bool `json:"devbox,omitempty"`
	// OverlayNRI enables overlay-NRI runtime integration.
	OverlayNRI bool `json:"overlayNRI,omitempty"`
	// MetricsTenant enables scclabs/observability MetricsTenant CR projection.
	MetricsTenant bool `json:"metricsTenant,omitempty"`
	// GatewayAPI enables Gateway API tenant isolation (ReferenceGrant projection
	// and HTTPRoute hostname/parentRef guards).
	GatewayAPI bool `json:"gatewayAPI,omitempty"`
	// IdleReaper enables the optional idle GPU reaper that queries Prometheus/DCGM.
	IdleReaper bool `json:"idleReaper,omitempty"`
	// KueueProvisioning enables Kueue ProvisioningRequest admission check passthrough.
	KueueProvisioning bool `json:"kueueProvisioning,omitempty"`
}

// IdleReaperConfig configures the optional idle GPU reaper endpoints (F6 phase two).
type IdleReaperConfig struct {
	// PrometheusURL is the Prometheus/DCGM query endpoint used for utilization sampling.
	PrometheusURL string `json:"prometheusURL,omitempty"`
	// GPUUtilizationMetric overrides the utilization metric name.
	GPUUtilizationMetric string `json:"gpuUtilizationMetric,omitempty"`
	// QueryTimeout is the per-sample query timeout (Go duration, defaults to 10s).
	QueryTimeout string `json:"queryTimeout,omitempty"`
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

// SecurityConfig configures admission trust boundaries and shared-resource protections.
type SecurityConfig struct {
	// TrustedControllerNamespaces lists Kubernetes namespaces whose controller
	// ServiceAccounts are trusted by admission webhooks (defaults to ["kube-system", "kueue-system"]).
	// Set to [] explicitly to disable defaults.
	TrustedControllerNamespaces []string `json:"trustedControllerNamespaces,omitempty"`
	// BlockedSharedSecretNames lists additional Secret names forbidden from being mirrored
	// via sharedResources.secrets.
	BlockedSharedSecretNames []string `json:"blockedSharedSecretNames,omitempty"`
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

// Observability publishes where a workspace reads its monitoring data. The
// operator only reports URLs; credentials are issued separately so the status
// never carries a secret.
type Observability struct {
	// MetricsGatewayURL is the base URL of the namespace-scoped VictoriaMetrics
	// gateway (e.g. https://metrics.example.com). Each workspace reads
	// "<metricsGatewayURL>/ns/<namespace>/prometheus" with a scoped API key or
	// an STS token. Empty disables the status block.
	MetricsGatewayURL string `json:"metricsGatewayURL,omitempty"`
	// LogsGatewayURL is the base URL of the namespace-scoped log query gateway
	// (e.g. https://logs.example.com). Empty leaves logsURL out of status.
	LogsGatewayURL string `json:"logsGatewayURL,omitempty"`
	// GrafanaURL is the shared Grafana console users sign in to. Empty leaves it out.
	GrafanaURL string `json:"grafanaURL,omitempty"`
}

// ComputeConfig configures cluster-wide Kueue queue defaults (e.g. spot-only tidal clusters)
// and N+1 hot-spare node reserve defaults.
type ComputeConfig struct {
	// DefaultHotSpareNodes configures the cluster default N+1 hot-spare reserve for pools
	// in hardware families with guaranteed tenant quotas (defaults to 1 when omitted; set 0 to disable).
	DefaultHotSpareNodes int32 `json:"defaultHotSpareNodes,omitempty"`
	// OnDemandEnabled controls whether namespaces get an "ondemand" queue by default.
	// Nil defaults to true; set false on pure tidal/spot-only clusters.
	OnDemandEnabled *bool `json:"ondemandEnabled,omitempty"`
	// DefaultQueue selects the cluster-wide default LocalQueue ("ondemand" or "spot").
	// Empty defaults to "ondemand" when OnDemandEnabled is true, or "spot" when false.
	DefaultQueue string `json:"defaultQueue,omitempty"`
	// DefaultTopologyLevels optionally sets cluster-wide default Kueue Topology node label
	// keys (broadest to narrowest) applied to GPU ResourceFlavors without pool-level override.
	DefaultTopologyLevels []string `json:"defaultTopologyLevels,omitempty"`
	// EnableFairSharing optionally enables cluster-wide default Cohort FairSharing weights.
	EnableFairSharing *bool `json:"enableFairSharing,omitempty"`
}

// EffectiveOnDemandEnabled reports whether namespaces receive an "ondemand" queue by default.
func (c ComputeConfig) EffectiveOnDemandEnabled() bool {
	return c.OnDemandEnabled == nil || *c.OnDemandEnabled
}

// EffectiveFairSharingEnabled reports whether default Cohort FairSharing is enabled cluster-wide.
func (c ComputeConfig) EffectiveFairSharingEnabled() bool {
	return c.EnableFairSharing != nil && *c.EnableFairSharing
}

// EffectiveDefaultQueue returns the cluster-wide default LocalQueue ("ondemand" or "spot").
func (c ComputeConfig) EffectiveDefaultQueue() string {
	if q := strings.TrimSpace(c.DefaultQueue); q != "" {
		return q
	}
	if !c.EffectiveOnDemandEnabled() {
		return queueNameSpot
	}
	return queueNameOnDemand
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

// GPUConfig configures multi-vendor GPU extended resources and controlled MIG support.
type GPUConfig struct {
	// ResourceNames lists additional extended GPU resource names recognized across nodes,
	// Kueue ClusterQueues, and InstanceTypes (e.g. "amd.com/gpu", "huawei.com/Ascend910").
	ResourceNames []string `json:"resourceNames,omitempty"`
	// AllowMIGInstanceTypes enables controlled nvidia.com/mig-* InstanceType injection
	// via the admission webhook.
	AllowMIGInstanceTypes bool `json:"allowMIGInstanceTypes,omitempty"`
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
	Registry        RegistryConfig        `json:"registry,omitzero"`
	Integrations    IntegrationsConfig    `json:"integrations,omitzero"`
	Security        SecurityConfig        `json:"security,omitzero"`
	DefaultQuota    DefaultQuota          `json:"defaultQuota,omitzero"`
	PodSecurity     PodSecurityConfig     `json:"podSecurity"`
	Observability   Observability         `json:"observability,omitzero"`
	SharedResources SharedResourcesConfig `json:"sharedResources,omitzero"`
	GPU             GPUConfig             `json:"gpu,omitzero"`
	ResourcePool    ResourcePoolConfig    `json:"resourcePool,omitzero"`
	IdleReaper      IdleReaperConfig      `json:"idleReaper,omitzero"`
	Lifecycle       LifecycleConfig       `json:"lifecycle,omitzero"`

	netCache *parsedNetworkCache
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

// ParsedDeniedNodePorts returns the pre-parsed denied TCP node port ranges
// (falling back to DefaultDeniedNodePorts when NodeCIDRs is set and DeniedNodePorts is empty).
// Callers must treat the returned slice as read-only.
func (c *Config) ParsedDeniedNodePorts() []PortRange {
	if nc := c.networkCache(); nc != nil {
		return nc.deniedNodePorts
	}
	return nil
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

func isAllowedRDMAAnnotationKey(k string) bool {
	if k == multusNetworksAnnotation {
		return true
	}
	return strings.HasPrefix(k, spiderpoolIPAMPrefix) && k != spiderpoolStaticIP && k != spiderpoolStaticIPs
}

func isForbiddenRDMAResource(name corev1.ResourceName) bool {
	switch name {
	case corev1.ResourceCPU,
		corev1.ResourceMemory,
		corev1.ResourceEphemeralStorage,
		"nvidia.com/gpu",
		"amd.com/gpu":
		return true
	}
	s := string(name)
	return strings.HasPrefix(s, ascendResourcePrefix) || strings.HasPrefix(s, migResourcePrefix)
}

func validateInstanceTypeRDMA(rdma InstanceTypeRDMA) error {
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
		if !isAllowedRDMAAnnotationKey(k) {
			return fmt.Errorf(
				"instanceTypes.rdma.annotations[%q] is not allowed; only %s and non-static-IP %s* keys are permitted",
				k, multusNetworksAnnotation, spiderpoolIPAMPrefix,
			)
		}
	}
	if len(rdma.Resources) > 8 {
		return fmt.Errorf("instanceTypes.rdma.resources has %d entries; max is 8", len(rdma.Resources))
	}
	for name, qty := range rdma.Resources {
		if isForbiddenRDMAResource(name) {
			return fmt.Errorf("instanceTypes.rdma.resources must not declare base/GPU/MIG resource %q", name)
		}
		if qty.Sign() <= 0 {
			return fmt.Errorf("instanceTypes.rdma.resources[%q] must be greater than zero", name)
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
	var raw rawConfig
	if len(data) > 0 {
		if err := yaml.Unmarshal(data, &raw); err != nil {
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
	if err := applyInstanceTypesDefaults(&c.InstanceTypes); err != nil {
		return nil, err
	}
	applyBaseDefaults(c)

	if err := validateAllConfigSections(c); err != nil {
		return nil, err
	}
	c.netCache = buildParsedNetworkCache(&c.Network, &c.Ingress)
	return c, nil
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

func applyInstanceTypesDefaults(it *InstanceTypes) error {
	it.DefaultPolicy = strings.TrimSpace(it.DefaultPolicy)
	if it.DefaultPolicy == "" {
		it.DefaultPolicy = "Strict"
	}
	if it.DefaultPolicy != "Strict" && it.DefaultPolicy != "Optional" {
		return fmt.Errorf(
			"invalid instanceTypes.defaultPolicy %q: must be Strict or Optional",
			it.DefaultPolicy,
		)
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
	return validateInstanceTypeRDMA(it.RDMA)
}

func applyBaseDefaults(c *Config) {
	c.Network.SandboxNamespace = strings.TrimSpace(c.Network.SandboxNamespace)
	if c.Network.DNSNamespace == "" {
		c.Network.DNSNamespace = "kube-system"
	}
	if c.Network.DefaultEgressDenyCIDRs == nil {
		c.Network.DefaultEgressDenyCIDRs = DefaultEgressDenyCIDRs()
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
	}
}

func validateAllConfigSections(c *Config) error {
	if err := c.Observability.normalize(); err != nil {
		return err
	}
	if err := validateNetworkConfig(&c.Network); err != nil {
		return err
	}
	if err := validateStorageConfig(&c.Storage); err != nil {
		return err
	}
	if err := validateRegistryConfig(&c.Registry); err != nil {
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
	if err := validateSharedResources(&c.SharedResources); err != nil {
		return err
	}
	if err := validateResourcePoolConfig(&c.ResourcePool); err != nil {
		return err
	}
	if err := validateIdleReaperConfig(&c.IdleReaper); err != nil {
		return err
	}
	return validateGPUConfig(&c.GPU)
}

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

// validateIdleReaperConfig validates the optional idle reaper endpoint settings.
func validateIdleReaperConfig(r *IdleReaperConfig) error {
	r.PrometheusURL = strings.TrimSpace(r.PrometheusURL)
	r.GPUUtilizationMetric = strings.TrimSpace(r.GPUUtilizationMetric)
	r.QueryTimeout = strings.TrimSpace(r.QueryTimeout)
	if r.PrometheusURL != "" {
		u, err := url.Parse(r.PrometheusURL)
		if err != nil || (u.Scheme != schemeHTTP && u.Scheme != schemeHTTPS) || u.Host == "" {
			return fmt.Errorf("idleReaper.prometheusURL %q: must be an absolute http(s) URL", r.PrometheusURL)
		}
	}
	if r.GPUUtilizationMetric == "" {
		r.GPUUtilizationMetric = DefaultIdleReaperMetric
	}
	if r.QueryTimeout == "" {
		r.QueryTimeout = "10s"
	}
	if d, err := time.ParseDuration(r.QueryTimeout); err != nil || d <= 0 {
		return fmt.Errorf("idleReaper.queryTimeout %q: must be a positive duration", r.QueryTimeout)
	}
	return nil
}

// DefaultIdleReaperMetric is the default DCGM utilization metric queried by the idle reaper.
const DefaultIdleReaperMetric = "DCGM_FI_DEV_GPU_UTIL"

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

// Namespace returns the platform namespace from WORKSPACE_NAMESPACE or the default.
func Namespace() string {
	if ns := os.Getenv("WORKSPACE_NAMESPACE"); ns != "" {
		return ns
	}
	return DefaultNamespace
}

// Load reads the platform ConfigMap, returning default Parse(nil) config if the ConfigMap is absent.
func Load(ctx context.Context, c client.Reader, namespace string) (*Config, error) {
	cm := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: ConfigMapName}, cm); err != nil {
		if apierrors.IsNotFound(err) {
			return Parse(nil)
		}
		return nil, fmt.Errorf("get platform config %s/%s: %w", namespace, ConfigMapName, err)
	}
	return Parse([]byte(cm.Data[ConfigKey]))
}

type cachedConfig struct {
	cfg             *Config
	resourceVersion string
	notFound        bool
	fetchedAt       time.Time
}

type refreshCall struct {
	done chan struct{}
	cfg  *Config
	err  error
}

// Loader caches the platform config using a lock-free atomic fast path,
// ResourceVersion short-circuiting, and single-flight slow-path refresh.
type Loader struct {
	Reader    client.Reader
	Namespace string
	// TTL optionally overrides the default 15s cache lifetime when positive.
	TTL time.Duration

	cache     atomic.Pointer[cachedConfig]
	refreshMu sync.Mutex
	inFlight  *refreshCall
	gen       uint64
}

func (l *Loader) ttl() time.Duration {
	if l.TTL > 0 {
		return l.TTL
	}
	return defaultCacheTTL
}

// Get returns the cached config via a lock-free atomic fast path, reloading it
// at most once per TTL (default 15 seconds) via single-flight refresh.
func (l *Loader) Get(ctx context.Context) (*Config, error) {
	if snap := l.cache.Load(); snap != nil && snap.cfg != nil && time.Since(snap.fetchedAt) < l.ttl() {
		return snap.cfg, nil
	}
	return l.refresh(ctx)
}

func (l *Loader) refresh(ctx context.Context) (*Config, error) {
	for {
		l.refreshMu.Lock()
		if snap := l.cache.Load(); snap != nil && snap.cfg != nil && time.Since(snap.fetchedAt) < l.ttl() {
			l.refreshMu.Unlock()
			return snap.cfg, nil
		}
		if call := l.inFlight; call != nil {
			l.refreshMu.Unlock()
			select {
			case <-call.done:
				if call.err == nil {
					return call.cfg, nil
				}
				if ctx.Err() == nil && (errors.Is(call.err, context.Canceled) || errors.Is(call.err, context.DeadlineExceeded)) {
					continue
				}
				return nil, call.err
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		startGen := l.gen
		prevSnap := l.cache.Load()
		call := &refreshCall{done: make(chan struct{})}
		l.inFlight = call
		l.refreshMu.Unlock()

		nextSnap, err := l.fetch(ctx, prevSnap)
		if err == nil {
			call.cfg = nextSnap.cfg
		} else {
			call.err = err
		}

		l.refreshMu.Lock()
		if err == nil && l.gen == startGen {
			l.cache.Store(nextSnap)
		}
		if l.inFlight == call {
			l.inFlight = nil
		}
		close(call.done)
		l.refreshMu.Unlock()

		if err != nil {
			return nil, err
		}
		return nextSnap.cfg, nil
	}
}

func (l *Loader) fetch(ctx context.Context, prev *cachedConfig) (*cachedConfig, error) {
	cm := &corev1.ConfigMap{}
	err := l.Reader.Get(ctx, types.NamespacedName{Namespace: l.Namespace, Name: ConfigMapName}, cm)
	if err != nil {
		if apierrors.IsNotFound(err) {
			if prev != nil && prev.notFound && prev.cfg != nil {
				return &cachedConfig{cfg: prev.cfg, notFound: true, fetchedAt: time.Now()}, nil
			}
			cfg, parseErr := Parse(nil)
			if parseErr != nil {
				return nil, parseErr
			}
			return &cachedConfig{cfg: cfg, notFound: true, fetchedAt: time.Now()}, nil
		}
		return nil, fmt.Errorf("get platform config %s/%s: %w", l.Namespace, ConfigMapName, err)
	}
	if prev != nil && !prev.notFound && prev.cfg != nil &&
		cm.ResourceVersion != "" && cm.ResourceVersion == prev.resourceVersion {
		return &cachedConfig{
			cfg:             prev.cfg,
			resourceVersion: cm.ResourceVersion,
			fetchedAt:       time.Now(),
		}, nil
	}
	cfg, err := Parse([]byte(cm.Data[ConfigKey]))
	if err != nil {
		return nil, err
	}
	return &cachedConfig{
		cfg:             cfg,
		resourceVersion: cm.ResourceVersion,
		fetchedAt:       time.Now(),
	}, nil
}

// Invalidate drops the cached config so that the next Get reads the ConfigMap
// again immediately instead of waiting for the cache TTL to expire.
func (l *Loader) Invalidate() {
	if l == nil {
		return
	}
	l.refreshMu.Lock()
	l.gen++
	l.inFlight = nil
	l.cache.Store(nil)
	l.refreshMu.Unlock()
}
