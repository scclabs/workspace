// Package platform loads the platform config the operator reads: namespace
// prefix, ingress/gateway settings, instance type reservation, N+1 hot spares,
// network settings, shared storage defaults, and pod security labels.
// The config is an optional ConfigMap written by the platform; missing ConfigMap
// falls back to Parse(nil) defaults.
package platform

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

const (
	// ConfigMapName holds the platform config under key ConfigKey.
	ConfigMapName = "workspace-platform"
	ConfigKey     = "config.yaml"
	// DefaultNamespace is where the operator and its config live.
	DefaultNamespace = "workspace-system"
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
}

// Storage configures project trash retention defaults.
type Storage struct {
	DefaultTrashRetention string `json:"defaultTrashRetention,omitempty"`
}

// PodSecurityConfig controls Pod Security Admission labels applied to workspace namespaces.
type PodSecurityConfig struct {
	// Enforce sets pod-security.kubernetes.io/enforce (defaults to "privileged" so
	// trusted platform controllers such as DevBox OverlayFS pivot_root can run while
	// tenant workloads are restricted by ValidatingAdmissionPolicy and webhooks).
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
	// GrafanaURL is the shared Grafana console users sign in to. Empty leaves it out.
	GrafanaURL string `json:"grafanaURL,omitempty"`
}

// Config is the platform config the operator reads.
type Config struct {
	// NamespacePrefix is optionally prepended to workspace names (empty for 1:1 naming).
	NamespacePrefix string `json:"namespacePrefix,omitempty"`
	// DefaultHotSpareNodes configures the cluster default N+1 hot-spare reserve for on-demand pools.
	DefaultHotSpareNodes int32 `json:"defaultHotSpareNodes,omitempty"`

	Ingress Ingress `json:"ingress"`
	Gateway Gateway `json:"gateway,omitzero"`

	InstanceTypes InstanceTypes     `json:"instanceTypes"`
	Network       Network           `json:"network"`
	Storage       Storage           `json:"storage"`
	PodSecurity   PodSecurityConfig `json:"podSecurity"`
	Observability Observability     `json:"observability,omitzero"`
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
		c.PodSecurity.Enforce = "privileged"
	}
	if c.PodSecurity.Audit == "" {
		c.PodSecurity.Audit = "baseline"
	}
	if c.PodSecurity.Warn == "" {
		c.PodSecurity.Warn = "baseline"
	}
	if err := c.Observability.normalize(); err != nil {
		return nil, err
	}
	return c, nil
}

// normalize trims trailing slashes and rejects anything but absolute http(s) URLs,
// so a typo never lands in every workspace status.
func (o *Observability) normalize() error {
	for _, f := range []struct {
		name string
		val  *string
	}{
		{"observability.metricsGatewayURL", &o.MetricsGatewayURL},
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
	l.mu.Lock()
	defer l.mu.Unlock()
	l.cfg = nil
}
