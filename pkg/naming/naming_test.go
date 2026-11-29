package naming

import "testing"

func TestGPUClass(t *testing.T) {
	for in, want := range map[string]string{
		"NVIDIA-GeForce-RTX-5090": "rtx-5090",
		"NVIDIA-H100-80GB-HBM3":   "h100-80gb-hbm3",
		"Tesla-V100-SXM2-32GB":    "v100-sxm2-32gb",
		"NVIDIA A800 (PCIe)":      "a800-pcie",
	} {
		if got := GPUClass(in); got != want {
			t.Errorf("GPUClass(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestNames(t *testing.T) {
	if got := InstanceTypeName("rtx-5090", 8); got != "rtx-5090.x8" {
		t.Errorf("InstanceTypeName = %q", got)
	}
	if got := InstanceTypeName("a", 16); got != "a.x16" {
		t.Errorf("InstanceTypeName = %q", got)
	}
	if got := SharedInstanceTypeName("rtx-5090"); got != "rtx-5090.shared" {
		t.Errorf("SharedInstanceTypeName = %q", got)
	}
	if got := Namespace("", "demo"); got != "demo" {
		t.Errorf("Namespace default = %q", got)
	}
	if got := Namespace("ws-", "demo"); got != "ws-demo" {
		t.Errorf("Namespace prefixed = %q", got)
	}
	if got := PoolClusterQueue("demo", DefaultPoolName); got != "demo" {
		t.Errorf("PoolClusterQueue(default) = %q", got)
	}
	if got := PoolClusterQueue("demo", "llm-exclusive"); got != "demo-llm-exclusive" {
		t.Errorf("PoolClusterQueue(llm-exclusive) = %q", got)
	}
	if got := QueueClusterQueue("demo", OndemandQueueName); got != "demo-ondemand" {
		t.Errorf("QueueClusterQueue = %q", got)
	}
	if got := PoolResourceFlavor("llm-exclusive", "h100-80gb"); got != "pool-llm-exclusive-h100-80gb" {
		t.Errorf("PoolResourceFlavor = %q", got)
	}
	if got := FlavorName("H800", true, ProvisioningTidal); got != "h800-rdma-tidal" {
		t.Errorf("FlavorName = %q", got)
	}
	if got := PublicDatasetConfigMap("imagenet-1k"); got != "dataset-imagenet-1k" {
		t.Errorf("PublicDatasetConfigMap = %q", got)
	}
}
