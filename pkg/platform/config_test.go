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
	if c.Ingress.URL("x") != "https://x." {
		t.Errorf("port 443 must be omitted: %s", c.Ingress.URL("x"))
	}
	if c.DefaultQuota.GPUCount("any") != 8 {
		t.Errorf("defaults: %+v", c.DefaultQuota)
	}
	if c.InstanceTypes.Reserved.CPU.String() != "2" {
		t.Errorf("defaults: %+v", c.InstanceTypes)
	}
	if c.Network.SandboxNamespace != "agent-sandbox-system" {
		t.Errorf("defaults: %+v", c.Network)
	}
	if c.PodSecurity.Enforce != "privileged" || c.PodSecurity.Audit != "baseline" || c.PodSecurity.Warn != "baseline" {
		t.Errorf("default podSecurity = %+v", c.PodSecurity)
	}
}

func TestGatewayURL(t *testing.T) {
	for _, tc := range []struct {
		scheme string
		port   int
		want   string
	}{
		{"http", 8080, "http://web.example.com:8080"},
		{"http", 80, "http://web.example.com"},
		{"https", 443, "https://web.example.com"},
		{"https", 8443, "https://web.example.com:8443"},
	} {
		g := Gateway{Name: "gw", Scheme: tc.scheme, Port: tc.port}
		if got := g.URL("web.example.com"); got != tc.want {
			t.Errorf("URL(%s:%d) = %q, want %q", tc.scheme, tc.port, got, tc.want)
		}
	}
}

func TestExtendedConfigParsing(t *testing.T) {
	c, err := Parse([]byte(`
namespacePrefix: ws-
network:
  allowedEgressNamespaces: [harbor, minio]
  allowedEgressCIDRs: [10.20.0.0/16, 10.96.0.0/12]
storage:
  sharedVolume:
    enabled: true
    defaultSize: 500Gi
    storageClassName: ceph-fs
  publicDatasets:
    - name: imagenet
      storageClassName: nfs-ro
      defaultMountPath: /datasets/imagenet
      allowedWorkspaces: [demo]
  defaultTrashRetention: 72h
spot:
  defaultMaxQueueDuration: 6h
  defaultMaxRequeueCount: 3
podSecurity:
  enforce: baseline
  audit: restricted
  warn: restricted
`))
	if err != nil {
		t.Fatal(err)
	}
	if c.PodSecurity.Enforce != "baseline" || c.PodSecurity.Audit != "restricted" || c.PodSecurity.Warn != "restricted" {
		t.Errorf("podSecurity = %+v", c.PodSecurity)
	}
	if c.NamespacePrefix != "ws-" {
		t.Errorf("namespacePrefix = %q, want ws-", c.NamespacePrefix)
	}
	if len(c.Network.AllowedEgressNamespaces) != 2 || len(c.Network.AllowedEgressCIDRs) != 2 || c.Network.AllowedEgressCIDRs[0] != "10.20.0.0/16" {
		t.Errorf("network = %+v", c.Network)
	}
	if !c.Storage.SharedVolume.Enabled || c.Storage.SharedVolume.DefaultSize.String() != "500Gi" {
		t.Errorf("sharedVolume = %+v", c.Storage.SharedVolume)
	}
	if len(c.Storage.PublicDatasets) != 1 || c.Storage.PublicDatasets[0].DefaultMountPath != "/datasets/imagenet" ||
		len(c.Storage.PublicDatasets[0].AllowedWorkspaces) != 1 || c.Storage.PublicDatasets[0].AllowedWorkspaces[0] != "demo" {
		t.Errorf("publicDatasets = %+v", c.Storage.PublicDatasets)
	}
	if c.Spot.MaxRequeueCount() != 3 || c.Spot.DefaultMaxQueueDuration != "6h" {
		t.Errorf("spot = %+v", c.Spot)
	}
}
