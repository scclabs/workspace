package naming

import "testing"

func TestGPUSlug(t *testing.T) {
	for in, want := range map[string]string{
		"NVIDIA-GeForce-RTX-5090": "5090",
		"NVIDIA-H100-80GB-HBM3":   "h100",
		"NVIDIA-H800-SXM5-80GB":   "h800",
		"Tesla-V100-SXM2-32GB":    "v100",
		"NVIDIA A800 (PCIe)":      "a800",
		"NVIDIA-L40S":             "l40s",
		"Custom-Accel-X1":         "custom-accel-x1",
		"":                        "generic",
	} {
		if got := GPUSlug(in); got != want {
			t.Errorf("GPUSlug(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestNames(t *testing.T) {
	if got := Namespace("", "demo"); got != "demo" {
		t.Errorf("Namespace default = %q", got)
	}
	if got := Namespace("ws-", "demo"); got != "ws-demo" {
		t.Errorf("Namespace prefixed = %q", got)
	}
	if got := QueueClusterQueue("demo", OndemandQueueName); got != "demo-ondemand" {
		t.Errorf("QueueClusterQueue = %q", got)
	}
	if got := HardwareFamilyKey("h800", true); got != "h800-rdma" {
		t.Errorf("HardwareFamilyKey = %q", got)
	}
	if got := HardwareFamilyKey("cpu", true); got != "cpu" {
		t.Errorf("HardwareFamilyKey(cpu) = %q", got)
	}
	if got := FlavorName("H800", true); got != "h800-rdma" {
		t.Errorf("FlavorName = %q", got)
	}
	if got := FlavorName("rtx-5090", false); got != "rtx-5090" {
		t.Errorf("FlavorName default = %q", got)
	}
	if got := FlavorName("cpu", false); got != "cpu" {
		t.Errorf("FlavorName cpu = %q", got)
	}
}
