package platform

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/scclabs/workspace/pkg/naming"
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

func TestNetworkHardeningAndDefaultQuotaParsing(t *testing.T) {
	cfg, err := Parse([]byte(`
network:
  intranetCIDRs:
    - cidr: 10.243.144.0/22
      except:
        - 10.243.144.51/32
    - cidr: 100.64.0.0/10
  nodeCIDRs:
    - 10.243.144.0/22
  nodeIPs:
    - 10.243.144.51
  deniedNodePorts:
    - "22"
    - "9100"
    - "30000-32767"
  podCIDRs:
    - 172.24.0.0/13
  serviceCIDRs:
    - 172.23.0.0/16
defaultQuota:
  persistentVolumeClaims: 50
  services: 30
  secrets: 100
  configMaps: 100
  nodePorts: 0
  loadBalancers: 0
`))
	if err != nil {
		t.Fatalf("Parse valid network hardening & defaultQuota failed: %v", err)
	}
	if len(cfg.Network.IntranetCIDRs) != 2 || len(cfg.Network.IntranetCIDRs[0].Except) != 1 {
		t.Fatalf("unexpected intranetCIDRs: %+v", cfg.Network.IntranetCIDRs)
	}
	if len(cfg.Network.NodeCIDRs) != 1 || len(cfg.Network.NodeIPs) != 1 || len(cfg.Network.DeniedNodePorts) != 3 {
		t.Fatalf("unexpected node network config: %+v", cfg.Network)
	}
	if cfg.DefaultQuota.PersistentVolumeClaims == nil || *cfg.DefaultQuota.PersistentVolumeClaims != 50 ||
		cfg.DefaultQuota.NodePorts == nil || *cfg.DefaultQuota.NodePorts != 0 {
		t.Fatalf("unexpected defaultQuota: %+v", cfg.DefaultQuota)
	}

	for _, bad := range []string{
		"network:\n  intranetCIDRs:\n    - cidr: not-a-cidr\n",
		"network:\n  intranetCIDRs:\n    - cidr: 10.0.0.0/8\n      except: [bad]\n",
		"network:\n  nodeCIDRs: [not-a-cidr]\n",
		"network:\n  nodeIPs: [10.0.0.1/32]\n",
		"network:\n  deniedNodePorts: [\"32767-30000\"]\n",
		"network:\n  deniedNodePorts: [\"0\"]\n",
		"defaultQuota:\n  secrets: -1\n",
	} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Fatalf("expected invalid config to fail Parse:\n%s", bad)
		}
	}
}

func TestComputeConfigParsing(t *testing.T) {
	def, err := Parse(nil)
	if err != nil {
		t.Fatal(err)
	}
	if !def.Compute.EffectiveOnDemandEnabled() || def.Compute.EffectiveDefaultQueue() != "ondemand" {
		t.Fatalf("unexpected default compute config: %+v", def.Compute)
	}

	tidal, err := Parse([]byte("compute:\n  ondemandEnabled: false\n"))
	if err != nil {
		t.Fatal(err)
	}
	if tidal.Compute.EffectiveOnDemandEnabled() || tidal.Compute.EffectiveDefaultQueue() != "spot" {
		t.Fatalf("expected spot-only tidal compute defaults, got %+v", tidal.Compute)
	}

	spotDef, err := Parse([]byte("compute:\n  defaultQueue: spot\n"))
	if err != nil {
		t.Fatal(err)
	}
	if !spotDef.Compute.EffectiveOnDemandEnabled() || spotDef.Compute.EffectiveDefaultQueue() != "spot" {
		t.Fatalf("unexpected spot defaultQueue config: %+v", spotDef.Compute)
	}

	for _, bad := range []string{
		"compute:\n  defaultQueue: custom\n",
		"compute:\n  ondemandEnabled: false\n  defaultQueue: ondemand\n",
	} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Fatalf("expected invalid compute config to fail Parse:\n%s", bad)
		}
	}
}

func TestEffectiveRoCEPolicyFor(t *testing.T) {
	var nilCfg *Config
	if got := nilCfg.EffectiveRoCEPolicyFor(); got != "" {
		t.Fatalf("nil config EffectiveRoCEPolicyFor() = %q, want empty", got)
	}

	cases := []struct {
		name string
		yaml string
		want string
	}{
		{
			name: "empty defaults",
			yaml: "",
			want: "",
		},
		{
			name: "derived from single multus annotation",
			yaml: `
instanceTypes:
  rdma:
    mode: Multus
    annotations:
      k8s.v1.cni.cncf.io/networks: spiderpool/hca
`,
			want: "spiderpool/hca",
		},
		{
			name: "derived from multi-rail csv with interface suffix and dedup",
			yaml: `
instanceTypes:
  rdma:
    mode: Multus
    annotations:
      k8s.v1.cni.cncf.io/networks: "spiderpool/hca-0@net1, spiderpool/hca-1@net2, spiderpool/hca-0, unqualified-nad"
`,
			want: "spiderpool/hca-0,spiderpool/hca-1",
		},
		{
			name: "derived from json array multus annotation",
			yaml: `
instanceTypes:
  rdma:
    mode: Multus
    annotations:
      k8s.v1.cni.cncf.io/networks: '[{"name":"hca-0","namespace":"spiderpool","interface":"net1"},{"name":"hca-1","namespace":"kube-system"},{"name":"local-only"}]'
`,
			want: "spiderpool/hca-0,kube-system/hca-1",
		},
		{
			name: "explicit network.rocePolicyFor overrides rdma annotation",
			yaml: `
instanceTypes:
  rdma:
    mode: Multus
    annotations:
      k8s.v1.cni.cncf.io/networks: spiderpool/hca
network:
  rocePolicyFor:
    - kube-system/roce-0@net1
    - kube-system/roce-1
    - kube-system/roce-0
`,
			want: "kube-system/roce-0,kube-system/roce-1",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Parse([]byte(tc.yaml))
			if err != nil {
				t.Fatalf("Parse failed: %v", err)
			}
			if got := cfg.EffectiveRoCEPolicyFor(); got != tc.want {
				t.Fatalf("EffectiveRoCEPolicyFor() = %q, want %q", got, tc.want)
			}
		})
	}

	for _, bad := range []string{
		"network:\n  rocePolicyFor: [hca]\n",
		"network:\n  rocePolicyFor: [\"/hca\"]\n",
		"network:\n  rocePolicyFor: [\"spiderpool/\"]\n",
		"network:\n  rocePolicyFor: [\"a/b/c\"]\n",
	} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Fatalf("expected invalid rocePolicyFor config to fail Parse:\n%s", bad)
		}
	}
}

func TestV024PlatformConfigParsing(t *testing.T) {
	cfg, err := Parse([]byte(`
observability:
  metricsGatewayURL: "https://metrics.example.com/"
  logsGatewayURL: "https://logs.example.com/"
  grafanaURL: "https://grafana.example.com/"
compute:
  defaultTopologyLevels:
    - nvidia.com/superpod-su
    - kubernetes.io/hostname
  enableFairSharing: true
sharedResources:
  configMaps:
    - name: pip-mirror
      targetName: pip-conf
    - name: hf-mirror
      namespace: shared-cfg
  secrets:
    - name: corp-ca
    - name: private-ghcr
      namespace: shared-secrets
      targetName: ghcr-pull
      attachImagePullSecret: true
gpu:
  resourceNames:
    - amd.com/gpu
    - huawei.com/Ascend910
    - metax-tech.com/gpu
  allowMIGInstanceTypes: true
`))
	if err != nil {
		t.Fatalf("Parse valid v0.24 config failed: %v", err)
	}
	if cfg.Observability.LogsGatewayURL != "https://logs.example.com" {
		t.Fatalf("logsGatewayURL = %q, want trimmed URL", cfg.Observability.LogsGatewayURL)
	}
	if len(cfg.Compute.DefaultTopologyLevels) != 2 ||
		cfg.Compute.DefaultTopologyLevels[0] != "nvidia.com/superpod-su" ||
		!cfg.Compute.EffectiveFairSharingEnabled() {
		t.Fatalf("unexpected compute config: %+v", cfg.Compute)
	}
	if len(cfg.SharedResources.ConfigMaps) != 2 ||
		cfg.SharedResources.ConfigMaps[0].EffectiveTargetName() != "pip-conf" ||
		cfg.SharedResources.ConfigMaps[0].EffectiveNamespace("workspace-system") != "workspace-system" ||
		cfg.SharedResources.ConfigMaps[1].EffectiveNamespace("workspace-system") != "shared-cfg" {
		t.Fatalf("unexpected shared ConfigMaps: %+v", cfg.SharedResources.ConfigMaps)
	}
	if len(cfg.SharedResources.Secrets) != 2 ||
		cfg.SharedResources.Secrets[0].EffectiveTargetName() != "corp-ca" ||
		!cfg.SharedResources.Secrets[1].AttachImagePullSecret {
		t.Fatalf("unexpected shared Secrets: %+v", cfg.SharedResources.Secrets)
	}
	if len(cfg.GPU.ResourceNames) != 3 || !cfg.GPU.AllowMIGInstanceTypes {
		t.Fatalf("unexpected gpu config: %+v", cfg.GPU)
	}

	def, err := Parse(nil)
	if err != nil {
		t.Fatal(err)
	}
	if def.Compute.EffectiveFairSharingEnabled() {
		t.Fatalf("default EffectiveFairSharingEnabled = true, want false")
	}

	for _, bad := range []string{
		"observability:\n  logsGatewayURL: \"ftp://logs.example.com\"\n",
		"observability:\n  logsGatewayURL: \"https://logs.example.com?q=1\"\n",
		"compute:\n  defaultTopologyLevels: [\"bad label\"]\n",
		"compute:\n  defaultTopologyLevels: [kubernetes.io/hostname, kubernetes.io/hostname]\n",
		"compute:\n  defaultTopologyLevels: [a, b, c, d, e, f, g, h, i]\n",
		"sharedResources:\n  configMaps:\n    - name: \"\"\n",
		"sharedResources:\n  configMaps:\n    - name: BAD_NAME\n",
		"sharedResources:\n  configMaps:\n    - name: ok\n      namespace: BAD_NS\n",
		"sharedResources:\n  configMaps:\n    - name: ok\n      targetName: workspace-jfs-mask\n",
		"sharedResources:\n  configMaps:\n    - name: ok\n      attachImagePullSecret: true\n",
		"sharedResources:\n  configMaps:\n    - name: a\n      targetName: same\n    - name: b\n      targetName: same\n",
		"sharedResources:\n  secrets:\n    - name: workspace-registry-pull\n",
		"sharedResources:\n  secrets:\n    - name: custom\n      targetName: workspace-registry\n",
		"sharedResources:\n  secrets:\n    - name: custom\n      targetName: namespace-registry-pull\n",
		"sharedResources:\n  secrets:\n    - name: default-token-abcde\n",
		"gpu:\n  resourceNames: [cpu]\n",
		"gpu:\n  resourceNames: [memory]\n",
		"gpu:\n  resourceNames: [ephemeral-storage]\n",
		"gpu:\n  resourceNames: [rdma/hca]\n",
		"gpu:\n  resourceNames: [noslash]\n",
		"gpu:\n  resourceNames: [kubernetes.io/gpu]\n",
		"gpu:\n  resourceNames: [amd.com/gpu, amd.com/gpu]\n",
	} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Fatalf("expected invalid v0.24 config to fail Parse:\n%s", bad)
		}
	}
}

func TestValidateSharedSecretSource(t *testing.T) {
	const platformNS = "workspace-system"

	blocked := []struct {
		name string
		sec  *corev1.Secret
	}{
		{
			name: "service-account-token",
			sec: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "sa-tok", Namespace: platformNS, Labels: map[string]string{naming.LabelShareable: "true"}},
				Type:       corev1.SecretTypeServiceAccountToken,
			},
		},
		{
			name: "bootstrap-token",
			sec: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "boot-tok", Namespace: platformNS, Labels: map[string]string{naming.LabelShareable: "true"}},
				Type:       corev1.SecretTypeBootstrapToken,
			},
		},
		{
			name: "helm-release",
			sec: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "sh.helm.release.v1.ws.v1", Namespace: platformNS, Labels: map[string]string{naming.LabelShareable: "true"}},
				Type:       corev1.SecretType("helm.sh/release.v1"),
			},
		},
		{
			name: "platform-secret-label",
			sec: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "internal", Namespace: platformNS, Labels: map[string]string{naming.LabelPlatformSecret: "true", naming.LabelShareable: "true"}},
				Type:       corev1.SecretTypeOpaque,
			},
		},
		{
			name: "managed-by-workspace",
			sec: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "mirrored", Namespace: platformNS, Labels: map[string]string{naming.LabelManagedBy: naming.ManagedBy, naming.LabelShareable: "true"}},
				Type:       corev1.SecretTypeOpaque,
			},
		},
		{
			name: "webhook-cert",
			sec: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "workspace-webhook-server-cert", Namespace: platformNS, Labels: map[string]string{naming.LabelShareable: "true"}},
				Type:       corev1.SecretTypeTLS,
			},
		},
		{
			name: "metrics-cert",
			sec: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "workspace-metrics-server-cert", Namespace: platformNS, Labels: map[string]string{naming.LabelShareable: "true"}},
				Type:       corev1.SecretTypeTLS,
			},
		},
		{
			name: "workspace-harbor",
			sec: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "workspace-harbor", Namespace: platformNS, Labels: map[string]string{naming.LabelShareable: "true"}},
				Type:       corev1.SecretTypeOpaque,
			},
		},
		{
			name: "tls-without-opt-in",
			sec: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "corp-tls", Namespace: platformNS},
				Type:       corev1.SecretTypeTLS,
			},
		},
		{
			name: "cross-ns-without-opt-in",
			sec: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "other-secret", Namespace: "other-ns"},
				Type:       corev1.SecretTypeOpaque,
			},
		},
	}
	for _, tc := range blocked {
		if err := ValidateSharedSecretSource(tc.sec, platformNS); err == nil {
			t.Fatalf("expected %s to be blocked, got nil", tc.name)
		}
	}

	allowed := []struct {
		name string
		sec  *corev1.Secret
	}{
		{
			name: "platform-ns-opaque",
			sec: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "corp-pip", Namespace: platformNS},
				Type:       corev1.SecretTypeOpaque,
			},
		},
		{
			name: "platform-ns-tls-with-opt-in",
			sec: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "corp-tls", Namespace: platformNS, Labels: map[string]string{naming.LabelShareable: "true"}},
				Type:       corev1.SecretTypeTLS,
			},
		},
		{
			name: "cross-ns-with-opt-in",
			sec: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "global-regcred", Namespace: "shared-creds", Labels: map[string]string{naming.LabelShareable: "true"}},
				Type:       corev1.SecretTypeDockerConfigJson,
			},
		},
	}
	for _, tc := range allowed {
		if err := ValidateSharedSecretSource(tc.sec, platformNS); err != nil {
			t.Fatalf("expected %s to be allowed, got %v", tc.name, err)
		}
	}
}
