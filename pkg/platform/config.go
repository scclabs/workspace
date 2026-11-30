// Package platform loads the platform config the operator reads: namespace
// prefix, ingress/gateway settings, instance type reservation, N+1 hot spares,
// network settings, shared storage defaults, and pod security labels.
// The config is an optional ConfigMap written by the platform; missing ConfigMap
// falls back to Parse(nil) defaults.
package platform

import (
	"context"
	"fmt"
	"os"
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

// URL returns the external URL of host <sub>.<domain>.
func (i Ingress) URL(sub string) string {
	u := "https://" + i.Host(sub)
	if i.Port != 0 && i.Port != 443 {
		u += fmt.Sprintf(":%d", i.Port)
	}
	return u
}

// Host returns <sub>.<domain>.
func (i Ingress) Host(sub string) string { return sub + "." + i.Domain }

// Gateway publishes services through a Gateway API Gateway.
type Gateway struct {
	// Name and Namespace of the Gateway the routes attach to. Its listeners
	// must admit routes from the workspace namespaces.
	Name      string `json:"name,omitempty"`
	Namespace string `json:"namespace,omitempty"`
	// SectionName is the listener the routes attach to; empty means any.
	SectionName string `json:"sectionName,omitempty"`
	// Scheme and Port are the listener as seen from outside, for the URLs
	// shown to users. Scheme defaults to https.
	Scheme string `json:"scheme,omitempty"`
	Port   int    `json:"port,omitempty"`
}

// Enabled reports whether a gateway is configured.
func (g Gateway) Enabled() bool { return g.Name != "" }

// URL returns the external URL of host, omitting the scheme's default port.
func (g Gateway) URL(host string) string {
	u := g.Scheme + "://" + host
	if g.Port != 0 && g.Port != defaultPort(g.Scheme) {
		u += fmt.Sprintf(":%d", g.Port)
	}
	return u
}

func defaultPort(scheme string) int {
	if scheme == "http" {
		return 80
	}
	return 443
}

// InstanceTypes controls system resource reservation and shared memory defaults
// when deriving InstanceType flavors from compute nodes.
type InstanceTypes struct {
	// Reserved is kept back on every node for the system before slicing.
	Reserved struct {
		CPU    resource.Quantity `json:"cpu"`
		Memory resource.Quantity `json:"memory"`
	} `json:"reserved"`
	// SharedMemoryPerGPU is the recommended /dev/shm slice per GPU.
	SharedMemoryPerGPU *resource.Quantity `json:"sharedMemoryPerGPU,omitempty"`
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
}

// SharedVolumeConfig sets defaults for the per-workspace RWX shared volume.
type SharedVolumeConfig struct {
	// Enabled provisions a default workspace-shared RWX PVC in every workspace unless overridden.
	Enabled bool `json:"enabled,omitempty"`
	// StorageClassName is the RWX StorageClass used for shared volumes.
	StorageClassName string `json:"storageClassName,omitempty"`
	// DefaultSize is the requested size of workspace-shared when not overridden on the Workspace.
	DefaultSize resource.Quantity `json:"defaultSize"`
}

// Storage configures project shared volumes and trash retention.
type Storage struct {
	SharedVolume          SharedVolumeConfig `json:"sharedVolume"`
	DefaultTrashRetention string             `json:"defaultTrashRetention,omitempty"`
}

// PodSecurityConfig controls Pod Security Admission labels applied to workspace namespaces.
type PodSecurityConfig struct {
	// Enforce sets pod-security.kubernetes.io/enforce (defaults to "privileged" so
	// operator-managed DevBox OverlayFS pivot_root and RDMA hostNetwork pods run).
	Enforce string `json:"enforce,omitempty"`
	// Audit sets pod-security.kubernetes.io/audit (defaults to "baseline").
	Audit string `json:"audit,omitempty"`
	// Warn sets pod-security.kubernetes.io/warn (defaults to "baseline").
	Warn string `json:"warn,omitempty"`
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
}

func defaultQuantity(q *resource.Quantity, v string) {
	if q.IsZero() {
		*q = resource.MustParse(v)
	}
}

// Parse parses YAML and applies defaults.
func Parse(data []byte) (*Config, error) {
	c := &Config{}
	if err := yaml.Unmarshal(data, c); err != nil {
		return nil, fmt.Errorf("parse platform config: %w", err)
	}
	if c.Ingress.Port == 0 {
		c.Ingress.Port = 443
	}
	if c.Gateway.Scheme == "" {
		c.Gateway.Scheme = "https"
	}
	defaultQuantity(&c.InstanceTypes.Reserved.CPU, "2")
	defaultQuantity(&c.InstanceTypes.Reserved.Memory, "16Gi")
	if c.Network.DNSNamespace == "" {
		c.Network.DNSNamespace = "kube-system"
	}
	if c.Network.SandboxNamespace == "" {
		c.Network.SandboxNamespace = "agent-sandbox-system"
	}
	defaultQuantity(&c.Storage.SharedVolume.DefaultSize, "100Gi")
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
	return c, nil
}

// Namespace returns the platform namespace from WORKSPACE_NAMESPACE, PROJECT_NAMESPACE, or the default.
func Namespace() string {
	if ns := os.Getenv("WORKSPACE_NAMESPACE"); ns != "" {
		return ns
	}
	if ns := os.Getenv("PROJECT_NAMESPACE"); ns != "" {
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
