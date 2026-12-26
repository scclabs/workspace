package platform

import (
	"slices"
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
	if c.Compute.DefaultHotSpareNodes != 1 || c.DefaultHotSpareNodes != 1 {
		t.Errorf("default DefaultHotSpareNodes = (%d, %d), want (1, 1)", c.Compute.DefaultHotSpareNodes, c.DefaultHotSpareNodes)
	}
	if c.Ingress.Port != 443 || c.Ingress.Namespace != "" || len(c.Ingress.CIDRs) != 0 {
		t.Errorf("default ingress = %+v, want port 443 and empty namespace/cidrs", c.Ingress)
	}
	if c.Gateway.DedicatedWorkspaceLabel != DefaultDedicatedWorkspaceLabel ||
		c.Gateway.DedicatedNamespaceLabel != DefaultDedicatedNamespaceLabel {
		t.Errorf("default gateway labels = %+v", c.Gateway)
	}
	if c.InstanceTypes.DefaultPolicy != "Strict" ||
		c.InstanceTypes.Reserved.CPU.String() != "2" || c.InstanceTypes.Reserved.Memory.String() != "16Gi" ||
		c.InstanceTypes.IncludeCPUModelInName || c.InstanceTypes.RDMA.Mode != "IB" {
		t.Errorf("defaults: %+v", c.InstanceTypes)
	}
	wantDeny := DefaultEgressDenyCIDRs()
	if c.Network.SandboxNamespace != "" || !slices.Equal(c.Network.DefaultEgressDenyCIDRs, wantDeny) {
		t.Errorf("defaults: sandbox=%q deny=%v want deny=%v", c.Network.SandboxNamespace, c.Network.DefaultEgressDenyCIDRs, wantDeny)
	}
	if !c.HasIPv6CIDRs() || len(c.DefaultEgressDenyCIDRsV4()) != 3 || len(c.DefaultEgressDenyCIDRsV6()) != 2 {
		t.Errorf("default pre-parsed deny CIDRs: v4=%v v6=%v hasV6=%v",
			c.DefaultEgressDenyCIDRsV4(), c.DefaultEgressDenyCIDRsV6(), c.HasIPv6CIDRs())
	}
	if len(c.Network.IntranetCIDRs) != 5 || c.HasExplicitIntranetCIDRs() {
		t.Errorf("default intranetCIDRs = %+v, explicit=%v", c.Network.IntranetCIDRs, c.HasExplicitIntranetCIDRs())
	}
	if c.Network.DefaultAllowKubeAPIServer {
		t.Errorf("default defaultAllowKubeAPIServer = true, want false")
	}
	parsedIntra := c.ParsedIntranetCIDRs()
	if len(parsedIntra) != 5 || parsedIntra[4].CIDR != "100.64.0.0/10" || len(parsedIntra[4].Ports) != len(DefaultIntranetDeniedPorts()) {
		t.Errorf("unexpected default parsed intranetCIDRs: %+v", parsedIntra)
	}
	// Port-scoped 100.64.0.0/10 must not be excluded wholesale from native AllowAllExceptCIDRsV4.
	if slices.Contains(c.AllowAllExceptCIDRsV4(), "100.64.0.0/10") {
		t.Errorf("port-scoped 100.64.0.0/10 leaked into AllowAllExceptCIDRsV4: %v", c.AllowAllExceptCIDRsV4())
	}
	for _, wantPrivate := range []string{"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"} {
		if !slices.Contains(c.AllowAllExceptCIDRsV4(), wantPrivate) {
			t.Errorf("missing default private CIDR %s in AllowAllExceptCIDRsV4: %v", wantPrivate, c.AllowAllExceptCIDRsV4())
		}
	}
	if !slices.Contains(c.AllowAllExceptCIDRsV6(), "fc00::/7") {
		t.Errorf("missing fc00::/7 in AllowAllExceptCIDRsV6: %v", c.AllowAllExceptCIDRsV6())
	}
	if !slices.Equal(c.Security.TrustedControllerNamespaces, []string{"kube-system", "kueue-system"}) {
		t.Errorf("default security.trustedControllerNamespaces = %v", c.Security.TrustedControllerNamespaces)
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
	for _, bad := range []string{
		"instanceTypes:\n  rdma:\n    resources:\n      amd.com/gpu: \"1\"\n",
		"instanceTypes:\n  rdma:\n    resources:\n      huawei.com/Ascend910: \"1\"\n",
		"instanceTypes:\n  rdma:\n    resources:\n      nvidia.com/mig-1g.5gb: \"1\"\n",
		"instanceTypes:\n  rdma:\n    mode: Multus\n    annotations:\n      ipam.spidernet.io/ip: \"10.0.0.1\"\n",
		"instanceTypes:\n  rdma:\n    mode: Multus\n    annotations:\n      ipam.spidernet.io/ips: \"10.0.0.1\"\n",
		"instanceTypes:\n  rdma:\n    mode: Multus\n    annotations:\n      evil.example.com/inject: \"true\"\n",
	} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Fatalf("expected forbidden rdma config to fail Parse:\n%s", bad)
		}
	}
	// Spiderpool ippool annotation is permitted alongside Multus networks.
	if _, err := Parse([]byte(`
instanceTypes:
  rdma:
    mode: Multus
    annotations:
      k8s.v1.cni.cncf.io/networks: kube-system/roce-net
      ipam.spidernet.io/ippool: kube-system/roce-pool
`)); err != nil {
		t.Fatalf("expected valid Multus + Spiderpool ippool annotations to pass: %v", err)
	}
}

func TestBasicProfileConfigOptions(t *testing.T) {
	cfg, err := Parse([]byte(`
instanceTypes:
  defaultPolicy: Optional
network:
  sandboxNamespace: ""
  defaultEgressDenyCIDRs: []
  intranetCIDRs: []
  defaultAllowKubeAPIServer: true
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
	if len(cfg.Network.IntranetCIDRs) != 0 || cfg.HasExplicitIntranetCIDRs() {
		t.Fatalf("explicit empty intranetCIDRs = %+v (explicit=%v), want empty", cfg.Network.IntranetCIDRs, cfg.HasExplicitIntranetCIDRs())
	}
	if !cfg.Network.DefaultAllowKubeAPIServer {
		t.Fatalf("defaultAllowKubeAPIServer = false, want true")
	}

	if _, err := Parse([]byte("instanceTypes:\n  defaultPolicy: Invalid\n")); err == nil {
		t.Fatal("expected invalid defaultPolicy to fail Parse")
	}
}

// An unset instanceTypes.defaultPolicy must not read as "native resources are
// fine": that silently disabled the InstanceType catalog on every default
// deployment. Strict is the safe default; Optional stays reachable by writing
// the policy out explicitly.
func TestDefaultInstanceTypePolicyIsStrictUnlessWrittenOut(t *testing.T) {
	cfg, err := Parse(nil)
	if err != nil {
		t.Fatalf("Parse(nil) failed: %v", err)
	}
	if cfg.InstanceTypes.DefaultPolicy != "Strict" {
		t.Fatalf(
			"empty platform config defaultPolicy = %q, want Strict",
			cfg.InstanceTypes.DefaultPolicy,
		)
	}

	cfg, err = Parse([]byte("instanceTypes:\n  defaultPolicy: Optional\n"))
	if err != nil {
		t.Fatalf("Parse with explicit Optional failed: %v", err)
	}
	if cfg.InstanceTypes.DefaultPolicy != "Optional" {
		t.Fatalf(
			"explicit defaultPolicy = %q, want Optional (the explicit opt-out must keep working)",
			cfg.InstanceTypes.DefaultPolicy,
		)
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
      ports: ["22", "2379-2380"]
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
	if len(cfg.Network.IntranetCIDRs) != 2 || len(cfg.Network.IntranetCIDRs[0].Except) != 1 ||
		len(cfg.Network.IntranetCIDRs[1].Ports) != 2 || !cfg.HasExplicitIntranetCIDRs() {
		t.Fatalf("unexpected intranetCIDRs: %+v (explicit=%v)", cfg.Network.IntranetCIDRs, cfg.HasExplicitIntranetCIDRs())
	}
	if parsed := cfg.ParsedIntranetCIDRs(); len(parsed) != 2 ||
		!slices.Equal(parsed[1].Ports, []PortRange{{Start: 22, End: 22}, {Start: 2379, End: 2380}}) {
		t.Fatalf("unexpected parsed intranetCIDRs: %+v", parsed)
	}
	if slices.Contains(cfg.AllowAllExceptCIDRsV4(), "100.64.0.0/10") || !slices.Contains(cfg.AllowAllExceptCIDRsV4(), "10.243.144.0/22") {
		t.Fatalf("unexpected AllowAllExceptCIDRsV4 for mixed full/port intranetCIDRs: %v", cfg.AllowAllExceptCIDRsV4())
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
		"network:\n  intranetCIDRs:\n    - cidr: 100.64.0.0/10\n      ports: [\"0\"]\n",
		"network:\n  intranetCIDRs:\n    - cidr: 100.64.0.0/10\n      ports: [\"3000-2000\"]\n",
		"network:\n  intranetCIDRs:\n    - cidr: 100.64.0.0/10\n      ports: [\"abc\"]\n",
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
		"compute:\n  defaultTopologyLevels: [\"bad label\"]\n",
		"compute:\n  defaultTopologyLevels: [kubernetes.io/hostname, kubernetes.io/hostname]\n",
		"compute:\n  defaultTopologyLevels: [a, b, c, d, e, f, g, h, i]\n",
		"sharedResources:\n  configMaps:\n    - name: \"\"\n",
		"sharedResources:\n  configMaps:\n    - name: BAD_NAME\n",
		"sharedResources:\n  configMaps:\n    - name: ok\n      namespace: BAD_NS\n",
		"storage:\n  csiConfigMasks:\n    - provisioner: csi.example.com\n      configMapName: custom-csi-mask\n      mountSubPath: .config\n      maskFileName: empty\nsharedResources:\n  configMaps:\n    - name: ok\n      targetName: custom-csi-mask\n",
		"sharedResources:\n  configMaps:\n    - name: ok\n      attachImagePullSecret: true\n",
		"sharedResources:\n  configMaps:\n    - name: a\n      targetName: same\n    - name: b\n      targetName: same\n",
		"security:\n  reservedSecretNames: [custom-reserved-secret]\nsharedResources:\n  secrets:\n    - name: custom-reserved-secret\n",
		"sharedResources:\n  secrets:\n    - name: metrics-server-cert\n",
		"sharedResources:\n  secrets:\n    - name: webhook-server-cert\n",
		"sharedResources:\n  secrets:\n    - name: default-token-abcde\n",
		"gpu:\n  resourceNames: [habana.ai/gaudi]\ninstanceTypes:\n  rdma:\n    resources:\n      habana.ai/gaudi: \"1\"\n",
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
			name: "unprefixed-metrics-cert",
			sec: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "metrics-server-cert", Namespace: platformNS, Labels: map[string]string{naming.LabelShareable: "true"}},
				Type:       corev1.SecretTypeTLS,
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
		{
			name: "platform-ns-opaque-without-opt-in",
			sec: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "corp-pip", Namespace: platformNS},
				Type:       corev1.SecretTypeOpaque,
			},
		},
	}
	for _, tc := range blocked {
		if err := ValidateSharedSecretSourceWithPrefixes(tc.sec, platformNS, nil, nil); err == nil {
			t.Fatalf("expected %s to be blocked, got nil", tc.name)
		}
	}

	// Extra security.blockedSharedSecretNames reject even shareable=true secrets.
	customBlocked := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "oidc-client-secret",
			Namespace: platformNS,
			Labels:    map[string]string{naming.LabelShareable: "true"},
		},
		Type: corev1.SecretTypeOpaque,
	}
	if err := ValidateSharedSecretSourceWithPrefixes(customBlocked, platformNS, []string{"oidc-client-secret"}, nil); err == nil {
		t.Fatal("expected secret in blockedSharedSecretNames to be blocked")
	}

	allowed := []struct {
		name string
		sec  *corev1.Secret
	}{
		{
			name: "platform-ns-opaque-with-opt-in",
			sec: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "corp-pip",
					Namespace: platformNS,
					Labels:    map[string]string{naming.LabelShareable: "true"},
				},
				Type: corev1.SecretTypeOpaque,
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
		if err := ValidateSharedSecretSourceWithPrefixes(tc.sec, platformNS, []string{"other-blocked"}, nil); err != nil {
			t.Fatalf("expected %s to be allowed, got %v", tc.name, err)
		}
	}
}

func TestHotSpareExplicitZeroAndDecoupledConfigSections(t *testing.T) {
	// Explicit compute.defaultHotSpareNodes: 0 overrides default 1.
	zeroCompute, err := Parse([]byte("compute:\n  defaultHotSpareNodes: 0\n"))
	if err != nil {
		t.Fatalf("Parse compute.defaultHotSpareNodes=0: %v", err)
	}
	if zeroCompute.Compute.DefaultHotSpareNodes != 0 || zeroCompute.DefaultHotSpareNodes != 0 {
		t.Fatalf("expected 0 hot spare, got compute=%d top=%d",
			zeroCompute.Compute.DefaultHotSpareNodes, zeroCompute.DefaultHotSpareNodes)
	}

	// Legacy top-level defaultHotSpareNodes: 0 also overrides default 1.
	zeroTop, err := Parse([]byte("defaultHotSpareNodes: 0\n"))
	if err != nil {
		t.Fatalf("Parse top-level defaultHotSpareNodes=0: %v", err)
	}
	if zeroTop.Compute.DefaultHotSpareNodes != 0 || zeroTop.DefaultHotSpareNodes != 0 {
		t.Fatalf("expected 0 hot spare from top-level, got compute=%d top=%d",
			zeroTop.Compute.DefaultHotSpareNodes, zeroTop.DefaultHotSpareNodes)
	}

	// Compute value takes precedence over top-level if both set.
	both, err := Parse([]byte("defaultHotSpareNodes: 3\ncompute:\n  defaultHotSpareNodes: 2\n"))
	if err != nil {
		t.Fatalf("Parse both hot spare: %v", err)
	}
	if both.Compute.DefaultHotSpareNodes != 2 || both.DefaultHotSpareNodes != 2 {
		t.Fatalf("expected compute hot spare 2 to win, got compute=%d top=%d",
			both.Compute.DefaultHotSpareNodes, both.DefaultHotSpareNodes)
	}

	full, err := Parse([]byte(`
ingress:
  domain: apps.example.com
  port: 8443
  namespace: ingress-nginx
  cidrs:
    - 203.0.113.10/32
    - 2001:db8:1::/64
gateway:
  name: shared-gw
  namespace: envoy-gateway-system
  dedicatedWorkspaceLabel: custom.example.com/workspace
  dedicatedNamespaceLabel: custom.example.com/namespace
network:
  sandboxNamespace: agent-sandbox-system
  reservedNamespaces: [devbox-system, kubeport-system]
  defaultEgressDenyCIDRs: [169.254.169.254/32, fd00:ec2::254/128]
  allowedEgressCIDRs: [10.20.0.0/16, fd00:10::/64]
  clusterCIDRs: [10.244.0.0/16, fd00:244::/56]
  nodeCIDRs: [192.168.10.0/24]
  nodeIPs: [192.168.10.11, fd00:beef::1]
  serviceCIDRs: [10.96.0.0/12]
integrations:
  devBox: true
  training: true
  inference: true
  overlayNRI: true
storage:
  defaultTrashRetention: 24h
  csiConfigMasks:
    - provisioner: csi.juicefs.com
      storageClassPrefix: jfs-
      configMapName: workspace-jfs-mask
      mountSubPath: .config
      maskFileName: empty
security:
  trustedControllerNamespaces: [kube-system, kueue-system, devbox-system]
  blockedSharedSecretNames: [admin-token, harbor-admin]
`))
	if err != nil {
		t.Fatalf("Parse full decoupled config failed: %v", err)
	}

	if full.Ingress.Namespace != "ingress-nginx" || full.Ingress.Port != 8443 {
		t.Fatalf("unexpected ingress: %+v", full.Ingress)
	}
	if !slices.Equal(full.IngressCIDRsV4(), []string{"203.0.113.10/32"}) ||
		!slices.Equal(full.IngressCIDRsV6(), []string{"2001:db8:1::/64"}) {
		t.Fatalf("unexpected pre-parsed ingress CIDRs: v4=%v v6=%v", full.IngressCIDRsV4(), full.IngressCIDRsV6())
	}
	if full.Gateway.DedicatedWorkspaceLabel != "custom.example.com/workspace" ||
		full.Gateway.DedicatedNamespaceLabel != "custom.example.com/namespace" {
		t.Fatalf("unexpected gateway labels: %+v", full.Gateway)
	}
	if !slices.Equal(full.Network.ReservedNamespaces, []string{"devbox-system", "kubeport-system"}) {
		t.Fatalf("unexpected reservedNamespaces: %v", full.Network.ReservedNamespaces)
	}
	if !slices.Equal(full.DefaultEgressDenyCIDRsV4(), []string{"169.254.169.254/32"}) ||
		!slices.Equal(full.DefaultEgressDenyCIDRsV6(), []string{"fd00:ec2::254/128"}) ||
		len(full.DefaultEgressDenyPrefixes()) != 2 {
		t.Fatalf("unexpected cached defaultEgressDeny: v4=%v v6=%v", full.DefaultEgressDenyCIDRsV4(), full.DefaultEgressDenyCIDRsV6())
	}
	if !slices.Equal(full.AllowedEgressCIDRsV4(), []string{"10.20.0.0/16"}) ||
		!slices.Equal(full.AllowedEgressCIDRsV6(), []string{"fd00:10::/64"}) ||
		len(full.AllowedEgressPrefixes()) != 2 {
		t.Fatalf("unexpected cached allowedEgress: v4=%v v6=%v", full.AllowedEgressCIDRsV4(), full.AllowedEgressCIDRsV6())
	}
	if !slices.Equal(full.AllowAllExceptCIDRsV4(), []string{"169.254.169.254/32", "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "10.244.0.0/16", "10.96.0.0/12"}) ||
		!slices.Equal(full.AllowAllExceptCIDRsV6(), []string{"fd00:ec2::254/128", "fc00::/7", "fd00:244::/56"}) {
		t.Fatalf("unexpected cached allowAllExcept: v4=%v v6=%v", full.AllowAllExceptCIDRsV4(), full.AllowAllExceptCIDRsV6())
	}
	if !slices.Equal(full.NodeCIDRsV4(), []string{"192.168.10.0/24"}) ||
		!slices.Equal(full.NodeIPCIDRs(), []string{"192.168.10.11/32", "fd00:beef::1/128"}) {
		t.Fatalf("unexpected cached node cidrs/ips: cidrs=%v ips=%v", full.NodeCIDRsV4(), full.NodeIPCIDRs())
	}
	// NodeCIDRs set with empty DeniedNodePorts defaults ParsedDeniedNodePorts to DefaultDeniedNodePorts.
	if ports := full.ParsedDeniedNodePorts(); len(ports) != len(DefaultDeniedNodePorts()) || ports[len(ports)-1] != (PortRange{Start: 30000, End: 32767}) {
		t.Fatalf("unexpected ParsedDeniedNodePorts: %+v", ports)
	}
	if !full.HasIPv6CIDRs() {
		t.Fatal("expected HasIPv6CIDRs=true")
	}
	if !full.Integrations.DevBox || !full.Integrations.Training || !full.Integrations.Inference || !full.Integrations.OverlayNRI {
		t.Fatalf("unexpected integrations: %+v", full.Integrations)
	}
	if len(full.Storage.CSIConfigMasks) != 1 || full.Storage.CSIConfigMasks[0].Provisioner != "csi.juicefs.com" {
		t.Fatalf("unexpected storage masks: %+v", full.Storage)
	}
	if len(full.Security.TrustedControllerNamespaces) != 3 || len(full.Security.BlockedSharedSecretNames) != 2 {
		t.Fatalf("unexpected security config: %+v", full.Security)
	}

	// Explicit empty trustedControllerNamespaces overrides defaults.
	emptyTrust, err := Parse([]byte("security:\n  trustedControllerNamespaces: []\n"))
	if err != nil {
		t.Fatalf("Parse empty trustedControllerNamespaces: %v", err)
	}
	if len(emptyTrust.Security.TrustedControllerNamespaces) != 0 {
		t.Fatalf("expected empty trustedControllerNamespaces, got %v", emptyTrust.Security.TrustedControllerNamespaces)
	}

	// Manual struct literal without Parse() still works via lazy fallback.
	manual := &Config{
		Network: Network{
			DefaultEgressDenyCIDRs: []string{"169.254.169.254/32"},
			DeniedNodePorts:        []string{"22", "9100-9105"},
		},
	}
	if !slices.Equal(manual.DefaultEgressDenyCIDRsV4(), []string{"169.254.169.254/32"}) ||
		!slices.Equal(manual.ParsedDeniedNodePorts(), []PortRange{{Start: 22, End: 22}, {Start: 9100, End: 9105}}) ||
		manual.HasIPv6CIDRs() {
		t.Fatalf("unexpected lazy fallback cache on manual Config: v4=%v ports=%v v6=%v",
			manual.DefaultEgressDenyCIDRsV4(), manual.ParsedDeniedNodePorts(), manual.HasIPv6CIDRs())
	}

	// Strict CIDR and section validation failures.
	for _, bad := range []string{
		"compute:\n  defaultHotSpareNodes: -1\n",
		"defaultHotSpareNodes: -1\n",
		"network:\n  defaultEgressDenyCIDRs: [not-a-cidr]\n",
		"network:\n  allowedEgressCIDRs: [10.0.0.1]\n",
		"network:\n  clusterCIDRs: [bad-cidr]\n",
		"network:\n  serviceCIDRs: [999.0.0.0/8]\n",
		"network:\n  reservedNamespaces: [INVALID_NS]\n",
		"ingress:\n  cidrs: [invalid-cidr]\n",
		"ingress:\n  namespace: INVALID_NS\n",
		"ingress:\n  port: 70000\n",
		"gateway:\n  dedicatedWorkspaceLabel: \"bad label key\"\n",
		"storage:\n  csiConfigMasks:\n    - configMapName: mask\n      mountSubPath: .config\n      maskFileName: empty\n",
		"storage:\n  csiConfigMasks:\n    - provisioner: csi.juicefs.com\n      configMapName: mask\n      mountSubPath: ../escape\n      maskFileName: empty\n",
		"storage:\n  csiConfigMasks:\n    - provisioner: csi.juicefs.com\n      configMapName: mask\n      mountSubPath: .config\n      maskFileName: sub/file\n",
		"security:\n  trustedControllerNamespaces: [BAD_NS]\n",
		"security:\n  blockedSharedSecretNames: [\"\"]\n",
	} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Fatalf("expected invalid config to fail Parse:\n%s", bad)
		}
	}
}

func TestEgressProfilesConfig(t *testing.T) {
	c, err := Parse([]byte(`
network:
  egressProfiles:
    pypi:
      domains: ["pypi.org", "files.pythonhosted.org"]
    corp-proxy:
      cidrs: ["10.20.30.40/32"]
      ports: [3128]
      httpProxy: "http://10.20.30.40:3128"
      noProxy: ".svc,.cluster.local,10.0.0.0/8"
`))
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Network.EgressProfiles["pypi"].Domains; !slices.Equal(got, []string{"pypi.org", "files.pythonhosted.org"}) {
		t.Fatalf("pypi domains = %v", got)
	}
	proxy := c.Network.EgressProfiles["corp-proxy"]
	if !slices.Equal(proxy.CIDRs, []string{"10.20.30.40/32"}) || !slices.Equal(proxy.Ports, []int32{3128}) ||
		proxy.HTTPProxy != "http://10.20.30.40:3128" || proxy.NoProxy != ".svc,.cluster.local,10.0.0.0/8" {
		t.Fatalf("corp-proxy profile = %+v", proxy)
	}

	invalidCases := map[string]string{
		"bad name": `
network:
  egressProfiles:
    "Bad_Name":
      domains: ["pypi.org"]
`,
		"bad cidr": `
network:
  egressProfiles:
    pypi:
      cidrs: ["not-a-cidr"]
`,
		"bad port": `
network:
  egressProfiles:
    pypi:
      cidrs: ["10.0.0.1/32"]
      ports: [70000]
`,
		"ports without cidrs": `
network:
  egressProfiles:
    pypi:
      ports: [3128]
`,
		"bad proxy url": `
network:
  egressProfiles:
    pypi:
      httpProxy: "not-a-url"
`,
		"proxy url with userinfo": `
network:
  egressProfiles:
    pypi:
      httpProxy: "http://user:pass@proxy.internal:3128"
`,
		"noProxy with newline": `
network:
  egressProfiles:
    pypi:
      httpProxy: "http://proxy.internal:3128"
      noProxy: ".svc\n.cluster.local"
`,
		"noProxy with space": `
network:
  egressProfiles:
    pypi:
      httpProxy: "http://proxy.internal:3128"
      noProxy: ".svc .cluster.local"
`,
		"empty domain": `
network:
  egressProfiles:
    pypi:
      domains: ["  "]
`,
	}
	for name, data := range invalidCases {
		if _, err := Parse([]byte(data)); err == nil {
			t.Errorf("%s: expected validation error", name)
		}
	}

	// Multiple global egress profiles may define httpProxy (B16).
	multiProxy, err := Parse([]byte(`
network:
  egressProfiles:
    proxy-a:
      httpProxy: "http://proxy-a:3128"
    proxy-b:
      httpProxy: "http://proxy-b:3128"
`))
	if err != nil {
		t.Fatalf("multiple global httpProxy profiles should be allowed: %v", err)
	}
	if multiProxy.Network.EgressProfiles["proxy-a"].HTTPProxy != "http://proxy-a:3128" ||
		multiProxy.Network.EgressProfiles["proxy-b"].HTTPProxy != "http://proxy-b:3128" {
		t.Fatalf("unexpected multiProxy profiles: %+v", multiProxy.Network.EgressProfiles)
	}
}

func TestResourcePoolHealthAndLifecycleConfig(t *testing.T) {
	c, err := Parse([]byte(`
resourcePool:
  unhealthyNodeConditions:
    - type: GpuXidError
    - type: RdmaLinkDown
      status: "False"
  unhealthyNodeLabels:
    node.kubernetes.io/gpu-unhealthy: "true"
  autoTaintUnhealthy: true
lifecycle:
  defaultDeletionProtection: true
integrations:
  gatewayAPI: true
`))
	if err != nil {
		t.Fatal(err)
	}
	conds := c.ResourcePool.UnhealthyNodeConditions
	if len(conds) != 2 || conds[0].Type != "GpuXidError" || conds[0].Status != "True" || conds[1].Status != "False" {
		t.Fatalf("unhealthyNodeConditions = %+v", conds)
	}
	if c.ResourcePool.UnhealthyNodeLabels["node.kubernetes.io/gpu-unhealthy"] != "true" || !c.ResourcePool.AutoTaintUnhealthy {
		t.Fatalf("resourcePool = %+v", c.ResourcePool)
	}
	if !c.Lifecycle.DefaultDeletionProtection {
		t.Fatal("expected lifecycle.defaultDeletionProtection=true")
	}
	if !c.Integrations.GatewayAPI {
		t.Fatalf("integrations = %+v", c.Integrations)
	}

	for name, data := range map[string]string{
		"bad condition status": `
resourcePool:
  unhealthyNodeConditions:
    - {type: GpuXidError, status: Maybe}
`,
		"empty condition type": `
resourcePool:
  unhealthyNodeConditions:
    - {status: "True"}
`,
		"bad label key": `
resourcePool:
  unhealthyNodeLabels:
    "not a key": "true"
`,
	} {
		if _, err := Parse([]byte(data)); err == nil {
			t.Errorf("%s: expected validation error", name)
		}
	}
}

func FuzzPlatformConfigParse(f *testing.F) {
	f.Add([]byte(""))
	f.Add([]byte("namespacePrefix: ws-\n"))
	f.Add([]byte("network:\n  egressProfiles:\n    p1:\n      httpProxy: http://proxy:3128\n      noProxy: .svc,.cluster.local\n"))
	f.Add([]byte("storage:\n  csiConfigMasks:\n    - provisioner: csi.juicefs.com\n      configMapName: mask\n      mountSubPath: .jfs\n      maskFileName: mask\n"))
	f.Add([]byte(":::invalid-yaml:::"))
	f.Fuzz(func(t *testing.T, data []byte) {
		cfg, err := Parse(data)
		if err != nil {
			return
		}
		if cfg == nil {
			t.Fatalf("Parse returned nil config without error")
		}
		_ = cfg.CSIRulesFingerprint()
		_ = cfg.EffectiveRoCEPolicyFor()
	})
}

// TestNetworkOmitSpecPolicyConfig pins the network.omitSpecPolicy knob that restores the legacy
// "spec.network omitted projects nothing" behaviour; the default must keep projecting the
// platform-default isolation.
func TestNetworkOmitSpecPolicyConfig(t *testing.T) {
	tests := []struct {
		name     string
		config   string
		wantNorm string
		wantEff  string
	}{
		{name: "absent defaults to isolate", wantEff: NetworkOmitSpecIsolate},
		{
			name:     "explicit isolate",
			config:   "network:\n  omitSpecPolicy: isolate\n",
			wantNorm: NetworkOmitSpecIsolate,
			wantEff:  NetworkOmitSpecIsolate,
		},
		{
			name:     "explicit disabled",
			config:   "network:\n  omitSpecPolicy: disabled\n",
			wantNorm: NetworkOmitSpecDisabled,
			wantEff:  NetworkOmitSpecDisabled,
		},
		{
			name:     "mixed case and padding normalize",
			config:   "network:\n  omitSpecPolicy: \"  Disabled \"\n",
			wantNorm: NetworkOmitSpecDisabled,
			wantEff:  NetworkOmitSpecDisabled,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Parse([]byte(tc.config))
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			if got := cfg.Network.OmitSpecPolicy; got != tc.wantNorm {
				t.Fatalf("network.omitSpecPolicy = %q, want %q", got, tc.wantNorm)
			}
			if got := cfg.Network.EffectiveOmitSpecPolicy(); got != tc.wantEff {
				t.Fatalf("EffectiveOmitSpecPolicy = %q, want %q", got, tc.wantEff)
			}
			if got := (Network{}).EffectiveOmitSpecPolicy(); got != NetworkOmitSpecIsolate {
				t.Fatalf("zero-value Network EffectiveOmitSpecPolicy = %q, want %q", got, NetworkOmitSpecIsolate)
			}
		})
	}

	for _, bad := range []string{
		"network:\n  omitSpecPolicy: \"Off\"\n",
		"network:\n  omitSpecPolicy: isolation\n",
	} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Fatalf("expected invalid config to fail Parse:\n%s", bad)
		}
	}
}
