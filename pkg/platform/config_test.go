package platform

import (
	"testing"
)

func TestDefaults(t *testing.T) {
	c, err := Parse(nil)
	if err != nil {
		t.Fatal(err)
	}
	if c.NamespacePrefix != "" {
		t.Errorf("default NamespacePrefix = %q, want empty 1:1 mapping", c.NamespacePrefix)
	}
	if c.DefaultHotSpareNodes != 0 {
		t.Errorf("default DefaultHotSpareNodes = %d, want 0", c.DefaultHotSpareNodes)
	}
	if c.Ingress.Port != 443 {
		t.Errorf("default ingress port = %d, want 443", c.Ingress.Port)
	}
	if c.InstanceTypes.DefaultPolicy != "Strict" ||
		c.InstanceTypes.Reserved.CPU.String() != "2" || c.InstanceTypes.Reserved.Memory.String() != "16Gi" ||
		c.InstanceTypes.IncludeCPUModelInName || c.InstanceTypes.RDMA.Mode != "IB" {
		t.Errorf("defaults: %+v", c.InstanceTypes)
	}
	if c.Network.SandboxNamespace != "agent-sandbox-system" ||
		len(c.Network.DefaultEgressDenyCIDRs) != 1 || c.Network.DefaultEgressDenyCIDRs[0] != "169.254.169.254/32" {
		t.Errorf("defaults: %+v", c.Network)
	}
	if c.PodSecurity.Enforce != "baseline" || c.PodSecurity.Audit != "baseline" || c.PodSecurity.Warn != "baseline" {
		t.Errorf("default podSecurity = %+v", c.PodSecurity)
	}
}

func TestExtendedConfigParsing(t *testing.T) {
	c, err := Parse([]byte(`
namespacePrefix: ws-
defaultHotSpareNodes: 1
instanceTypes:
  includeCPUModelInName: true
network:
  allowedEgressNamespaces: [harbor, minio]
  allowedEgressCIDRs: [10.20.0.0/16, 10.96.0.0/12]
storage:
  defaultTrashRetention: 72h
podSecurity:
  enforce: restricted
  audit: restricted
  warn: restricted
`))
	if err != nil {
		t.Fatal(err)
	}
	if c.DefaultHotSpareNodes != 1 {
		t.Errorf("defaultHotSpareNodes = %d, want 1", c.DefaultHotSpareNodes)
	}
	if !c.InstanceTypes.IncludeCPUModelInName {
		t.Errorf("includeCPUModelInName = false, want true")
	}
	if c.PodSecurity.Enforce != "restricted" || c.PodSecurity.Audit != "restricted" || c.PodSecurity.Warn != "restricted" {
		t.Errorf("podSecurity = %+v", c.PodSecurity)
	}
	if c.NamespacePrefix != "ws-" {
		t.Errorf("namespacePrefix = %q, want ws-", c.NamespacePrefix)
	}
	if len(c.Network.AllowedEgressNamespaces) != 2 || len(c.Network.AllowedEgressCIDRs) != 2 || c.Network.AllowedEgressCIDRs[0] != "10.20.0.0/16" {
		t.Errorf("network = %+v", c.Network)
	}
	if c.Storage.DefaultTrashRetention != "72h" {
		t.Errorf("defaultTrashRetention = %q, want 72h", c.Storage.DefaultTrashRetention)
	}
}

func TestInstanceTypesRDMAConfig(t *testing.T) {
	c, err := Parse([]byte(`
instanceTypes:
  rdma:
    mode: Multus
    resources:
      rdma/rdma_shared_device_a: "1"
    annotations:
      k8s.v1.cni.cncf.io/networks: kube-system/roce-net
`))
	if err != nil {
		t.Fatalf("valid Multus config rejected: %v", err)
	}
	if c.InstanceTypes.RDMA.Mode != "Multus" ||
		c.InstanceTypes.RDMA.Annotations["k8s.v1.cni.cncf.io/networks"] != "kube-system/roce-net" {
		t.Fatalf("unexpected rdma config: %+v", c.InstanceTypes.RDMA)
	}
	if q := c.InstanceTypes.RDMA.Resources["rdma/rdma_shared_device_a"]; q.Value() != 1 {
		t.Fatalf("unexpected rdma resource: %+v", c.InstanceTypes.RDMA.Resources)
	}

	if _, err := Parse([]byte(`
instanceTypes:
  rdma:
    mode: Multus
`)); err == nil {
		t.Fatal("expected Multus without annotations to fail Parse")
	}
	if _, err := Parse([]byte(`
instanceTypes:
  rdma:
    mode: InvalidMode
`)); err == nil {
		t.Fatal("expected invalid rdma mode to fail Parse")
	}
	if _, err := Parse([]byte(`
instanceTypes:
  rdma:
    mode: HostNetwork
`)); err == nil {
		t.Fatal("expected HostNetwork mode to fail Parse")
	}
	if _, err := Parse([]byte(`
instanceTypes:
  rdma:
    mode: IB
    annotations:
      k8s.v1.cni.cncf.io/networks: kube-system/roce-net
`)); err == nil {
		t.Fatal("expected annotations in IB mode to fail Parse")
	}
	if _, err := Parse([]byte(`
instanceTypes:
  rdma:
    resources:
      nvidia.com/gpu: "1"
`)); err == nil {
		t.Fatal("expected base compute resource in rdma.resources to fail Parse")
	}
	if _, err := Parse([]byte(`
instanceTypes:
  rdma:
    resources:
      rdma/hca: "0"
`)); err == nil {
		t.Fatal("expected zero quantity in rdma.resources to fail Parse")
	}
}

func TestObservabilityParsing(t *testing.T) {
	cfg, err := Parse([]byte(`
observability:
  metricsGatewayURL: "https://metrics.example.com/"
  grafanaURL: https://grafana.example.com
`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Observability.MetricsGatewayURL != "https://metrics.example.com" {
		t.Fatalf("metricsGatewayURL = %q, want trailing slash trimmed", cfg.Observability.MetricsGatewayURL)
	}
	if cfg.Observability.GrafanaURL != "https://grafana.example.com" {
		t.Fatalf("grafanaURL = %q", cfg.Observability.GrafanaURL)
	}

	cfg, err = Parse(nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Observability != (Observability{}) {
		t.Fatalf("default observability = %+v, want empty", cfg.Observability)
	}

	for _, bad := range []string{
		"metrics.example.com",
		"ftp://metrics.example.com",
		"https://metrics.example.com?ns=a",
		"https://user:pw@metrics.example.com",
		"https:///no-host",
	} {
		if _, err := Parse([]byte("observability:\n  metricsGatewayURL: \"" + bad + "\"\n")); err == nil {
			t.Fatalf("metricsGatewayURL %q must be rejected", bad)
		}
	}
}

func TestBasicProfileConfigOptions(t *testing.T) {
	cfg, err := Parse([]byte(`
instanceTypes:
  defaultPolicy: Optional
network:
  sandboxNamespace: ""
  defaultEgressDenyCIDRs: []
`))
	if err != nil {
		t.Fatalf("Parse basic profile config failed: %v", err)
	}
	if cfg.InstanceTypes.DefaultPolicy != "Optional" {
		t.Fatalf("defaultPolicy = %q, want Optional", cfg.InstanceTypes.DefaultPolicy)
	}
	if cfg.Network.SandboxNamespace != "" {
		t.Fatalf("explicit empty sandboxNamespace = %q, want empty", cfg.Network.SandboxNamespace)
	}
	if len(cfg.Network.DefaultEgressDenyCIDRs) != 0 {
		t.Fatalf("explicit empty defaultEgressDenyCIDRs = %v, want empty", cfg.Network.DefaultEgressDenyCIDRs)
	}

	if _, err := Parse([]byte("instanceTypes:\n  defaultPolicy: Invalid\n")); err == nil {
		t.Fatal("expected invalid defaultPolicy to fail Parse")
	}
}
