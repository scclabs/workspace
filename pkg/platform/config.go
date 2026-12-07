// Package platform loads the platform config the operator reads: namespace
// prefix, ingress/gateway settings, instance type reservation, N+1 hot spares,
// network settings, shared storage defaults, and pod security labels.
// The config is an optional ConfigMap written by the platform; missing ConfigMap
// falls back to Parse(nil) defaults.
package platform

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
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
	// ConfigMapName holds the platform config under key ConfigKey.
	ConfigMapName = "workspace-platform"
	ConfigKey     = "config.yaml"
	// DefaultNamespace is where the operator and its config live.
	DefaultNamespace = "workspace-system"
	// PodSecurityBaseline is the default Pod Security Admission level enforced on workspace namespaces.
	PodSecurityBaseline = "baseline"
	queueNameOnDemand   = "ondemand"
	queueNameSpot       = "spot"
)

// Ingress is how user-facing services are exposed.
type Ingress struct {
	ClassName string `json:"className,omitempty"`
	// Domain is the wildcard DNS suffix, e.g. dev1.example.com.
	Domain string `json:"domain,omitempty"`
	// Port is the external HTTPS port (443 is omitted from URLs).
	Port int `json:"port,omitempty"`
	// TLSSecret is an optional certificate Secret in each project namespace;
	// empty uses the ingress controller default certificate.
	TLSSecret string `json:"tlsSecret,omitempty"`
}

// Gateway publishes services through a Gateway API Gateway.
type Gateway struct {
	// Name and Namespace of the Gateway the routes attach to. Its listeners
	// must admit routes from the workspace namespaces.
	Name      string `json:"name,omitempty"`
	Namespace string `json:"namespace,omitempty"`
}

// Enabled reports whether a gateway is configured.
func (g Gateway) Enabled() bool { return g.Name != "" }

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

// Network configures workspace isolation.
type Network struct {
	// SystemNamespaces may always reach workspace pods (ingress controller,
	// monitoring).
	SystemNamespaces []string `json:"systemNamespaces,omitempty"`
	// DNSNamespace runs the cluster DNS, allowed when egress is restricted.
	DNSNamespace string `json:"dnsNamespace,omitempty"`
	// SandboxNamespace runs the sandbox controller, which reaches workspace pods.
	SandboxNamespace string `json:"sandboxNamespace,omitempty"`
	// AllowedEgressNamespaces lists internal platform namespaces (e.g. Harbor,
	// MinIO/S3, internal PyPI/HF mirrors) that remain reachable even when
	// egress is restricted.
	AllowedEgressNamespaces []string `json:"allowedEgressNamespaces,omitempty"`
	// AllowedEgressCIDRs lists internal IP CIDR blocks (e.g. private registry,
	// object storage, K8s API endpoints) allowed when egress is restricted.
	AllowedEgressCIDRs []string `json:"allowedEgressCIDRs,omitempty"`
	// DefaultEgressDenyCIDRs lists IPv4 CIDRs denied by default on every workspace's
	// outbound traffic when omitted in config (defaults to ["169.254.169.254/32"] to
	// block cloud instance metadata services). Set to [] explicitly to disable defaults.
	DefaultEgressDenyCIDRs []string `json:"defaultEgressDenyCIDRs,omitempty"`
	// IntranetCIDRs lists internal/private CIDR ranges denied on outbound workspace
	// traffic (via Cilium toCIDRSet with optional except, and native NetworkPolicy IPBlock.Except).
	IntranetCIDRs []CIDRRange `json:"intranetCIDRs,omitempty"`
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

// Storage configures project trash retention defaults.
type Storage struct {
	DefaultTrashRetention string `json:"defaultTrashRetention,omitempty"`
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

// ComputeConfig configures cluster-wide Kueue queue defaults (e.g. spot-only tidal clusters).
type ComputeConfig struct {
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
// Source Secrets from outside the operator platform namespace or of type kubernetes.io/tls
// must explicitly carry label workspace.scclabs.dev/shareable="true". Sensitive system Secrets
// (ServiceAccount tokens, bootstrap tokens, Helm releases, platform-managed Secrets, and webhook/metrics
// certificates) are always refused.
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

// Config is the platform config the operator reads.
type Config struct {
	// NamespacePrefix is optionally prepended to workspace names (empty for 1:1 naming).
	NamespacePrefix string `json:"namespacePrefix,omitempty"`
	// DefaultHotSpareNodes configures the cluster default N+1 hot-spare reserve for pools
	// in hardware families with guaranteed tenant quotas.
	DefaultHotSpareNodes int32 `json:"defaultHotSpareNodes,omitempty"`

	Ingress Ingress `json:"ingress"`
	Gateway Gateway `json:"gateway,omitzero"`

	Compute         ComputeConfig         `json:"compute,omitzero"`
	InstanceTypes   InstanceTypes         `json:"instanceTypes"`
	Network         Network               `json:"network"`
	Storage         Storage               `json:"storage"`
	DefaultQuota    DefaultQuota          `json:"defaultQuota,omitzero"`
	PodSecurity     PodSecurityConfig     `json:"podSecurity"`
	Observability   Observability         `json:"observability,omitzero"`
	SharedResources SharedResourcesConfig `json:"sharedResources,omitzero"`
	GPU             GPUConfig             `json:"gpu,omitzero"`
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
	if len(rdma.Resources) > 8 {
		return fmt.Errorf("instanceTypes.rdma.resources has %d entries; max is 8", len(rdma.Resources))
	}
	for name, qty := range rdma.Resources {
		switch name {
		case corev1.ResourceCPU, corev1.ResourceMemory, corev1.ResourceEphemeralStorage, "nvidia.com/gpu":
			return fmt.Errorf("instanceTypes.rdma.resources must not declare base compute resource %q", name)
		}
		if qty.Sign() <= 0 {
			return fmt.Errorf("instanceTypes.rdma.resources[%q] must be greater than zero", name)
		}
	}
	return nil
}

// Parse parses YAML and applies defaults.
func Parse(data []byte) (*Config, error) {
	c := &Config{}
	if err := yaml.Unmarshal(data, c); err != nil {
		return nil, fmt.Errorf("parse platform config: %w", err)
	}
	var rawPresence struct {
		Network *struct {
			SandboxNamespace *string `json:"sandboxNamespace"`
		} `json:"network"`
	}
	if len(data) > 0 {
		_ = yaml.Unmarshal(data, &rawPresence)
	}
	if c.Ingress.Port == 0 {
		c.Ingress.Port = 443
	}
	c.InstanceTypes.DefaultPolicy = strings.TrimSpace(c.InstanceTypes.DefaultPolicy)
	if c.InstanceTypes.DefaultPolicy == "" {
		c.InstanceTypes.DefaultPolicy = "Strict"
	}
	if c.InstanceTypes.DefaultPolicy != "Strict" && c.InstanceTypes.DefaultPolicy != "Optional" {
		return nil, fmt.Errorf(
			"invalid instanceTypes.defaultPolicy %q: must be Strict or Optional",
			c.InstanceTypes.DefaultPolicy,
		)
	}
	defaultQuantity(&c.InstanceTypes.Reserved.CPU, "2")
	defaultQuantity(&c.InstanceTypes.Reserved.Memory, "16Gi")
	defaultQuantity(&c.InstanceTypes.OptionalGuardrails.MaxCPUPerGPU, "24")
	defaultQuantity(&c.InstanceTypes.OptionalGuardrails.MaxMemoryPerGPU, "192Gi")
	defaultQuantity(&c.InstanceTypes.OptionalGuardrails.MaxCPUOnlyPodCPU, "32")
	defaultQuantity(&c.InstanceTypes.OptionalGuardrails.MaxCPUOnlyPodMemory, "128Gi")
	defaultQuantity(&c.InstanceTypes.OptionalGuardrails.DefaultCPU, "500m")
	defaultQuantity(&c.InstanceTypes.OptionalGuardrails.DefaultMemory, "1Gi")
	if err := validateOptionalGuardrails(c.InstanceTypes.OptionalGuardrails); err != nil {
		return nil, err
	}
	if c.InstanceTypes.RDMA.Mode == "" {
		if len(c.InstanceTypes.RDMA.Annotations) > 0 {
			c.InstanceTypes.RDMA.Mode = "Multus"
		} else {
			c.InstanceTypes.RDMA.Mode = "IB"
		}
	}
	if err := validateInstanceTypeRDMA(c.InstanceTypes.RDMA); err != nil {
		return nil, err
	}
	if c.Network.DNSNamespace == "" {
		c.Network.DNSNamespace = "kube-system"
	}
	sandboxExplicit := rawPresence.Network != nil && rawPresence.Network.SandboxNamespace != nil
	if c.Network.SandboxNamespace == "" && !sandboxExplicit {
		c.Network.SandboxNamespace = "agent-sandbox-system"
	}
	if c.Network.DefaultEgressDenyCIDRs == nil {
		c.Network.DefaultEgressDenyCIDRs = []string{"169.254.169.254/32"}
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
	if err := c.Observability.normalize(); err != nil {
		return nil, err
	}
	if err := validateNetworkConfig(&c.Network); err != nil {
		return nil, err
	}
	if err := validateDefaultQuota(c.DefaultQuota); err != nil {
		return nil, err
	}
	if err := validateComputeConfig(&c.Compute); err != nil {
		return nil, err
	}
	if err := validateSharedResources(&c.SharedResources); err != nil {
		return nil, err
	}
	if err := validateGPUConfig(&c.GPU); err != nil {
		return nil, err
	}
	return c, nil
}

const maxTopologyLevels = 8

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
func ValidateSharedSecretSource(src *corev1.Secret, platformNS string) error {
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
	shareable := src.Labels[naming.LabelShareable] == "true"
	if src.Type == corev1.SecretTypeTLS && !shareable {
		return fmt.Errorf("TLS secret requires opt-in label %s=true to be mirrored", naming.LabelShareable)
	}
	if src.Namespace != platformNS && !shareable {
		return fmt.Errorf(
			"cross-namespace secret in %q requires opt-in label %s=true to be mirrored",
			src.Namespace, naming.LabelShareable,
		)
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

func validateNetworkConfig(n *Network) error {
	for i := range n.IntranetCIDRs {
		r := &n.IntranetCIDRs[i]
		r.CIDR = strings.TrimSpace(r.CIDR)
		if _, err := netip.ParsePrefix(r.CIDR); err != nil {
			return fmt.Errorf("network.intranetCIDRs[%d].cidr %q: %w", i, r.CIDR, err)
		}
		for j := range r.Except {
			r.Except[j] = strings.TrimSpace(r.Except[j])
			if _, err := netip.ParsePrefix(r.Except[j]); err != nil {
				return fmt.Errorf("network.intranetCIDRs[%d].except[%d] %q: %w", i, j, r.Except[j], err)
			}
		}
	}
	for _, list := range []struct {
		name string
		vals []string
	}{
		{"network.nodeCIDRs", n.NodeCIDRs},
		{"network.podCIDRs", n.PodCIDRs},
		{"network.serviceCIDRs", n.ServiceCIDRs},
	} {
		for i, raw := range list.vals {
			v := strings.TrimSpace(raw)
			if _, err := netip.ParsePrefix(v); err != nil {
				return fmt.Errorf("%s[%d] %q: %w", list.name, i, raw, err)
			}
			list.vals[i] = v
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

const multusNetworksAnnotation = "k8s.v1.cni.cncf.io/networks"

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
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" ||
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

// Loader caches the platform config for a short time.
type Loader struct {
	Reader    client.Reader
	Namespace string

	mu   sync.Mutex
	cfg  *Config
	time time.Time
}

// Get returns the cached config, reloading it after 15 seconds.
func (l *Loader) Get(ctx context.Context) (*Config, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cfg != nil && time.Since(l.time) < 15*time.Second {
		return l.cfg, nil
	}
	cfg, err := Load(ctx, l.Reader, l.Namespace)
	if err != nil {
		return nil, err
	}
	l.cfg, l.time = cfg, time.Now()
	return cfg, nil
}

// Invalidate drops the cached config, so that the next Get reads the
// ConfigMap again. Controllers call it when the ConfigMap changes, so that a
// change takes effect at once instead of after the cache expires.
func (l *Loader) Invalidate() {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.cfg = nil
}
