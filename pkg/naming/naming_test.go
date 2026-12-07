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

func TestV024NamingHelpersAndConstants(t *testing.T) {
	if AnnotationMIGGranted != "security.workspace.scclabs.dev/mig-granted" {
		t.Errorf("AnnotationMIGGranted = %q", AnnotationMIGGranted)
	}
	if LabelDefaultMaxExecTimeOnDemand != "workspace.scclabs.dev/max-exec-time-ondemand" {
		t.Errorf("LabelDefaultMaxExecTimeOnDemand = %q", LabelDefaultMaxExecTimeOnDemand)
	}
	if LabelDefaultMaxExecTimeSpot != "workspace.scclabs.dev/max-exec-time-spot" {
		t.Errorf("LabelDefaultMaxExecTimeSpot = %q", LabelDefaultMaxExecTimeSpot)
	}
	if LabelKueueMaxExecTimeSeconds != "kueue.x-k8s.io/max-exec-time-seconds" {
		t.Errorf("LabelKueueMaxExecTimeSeconds = %q", LabelKueueMaxExecTimeSeconds)
	}
	if LimitRangeName != "namespace-limits" {
		t.Errorf("LimitRangeName = %q", LimitRangeName)
	}
	if LabelSharedResource != "workspace.scclabs.dev/shared-resource" {
		t.Errorf("LabelSharedResource = %q", LabelSharedResource)
	}
	if LabelCohortManaged != "workspace.scclabs.dev/cohort-managed" {
		t.Errorf("LabelCohortManaged = %q", LabelCohortManaged)
	}
	if DefaultClusterTopologyName != "ws-topo-default" {
		t.Errorf("DefaultClusterTopologyName = %q", DefaultClusterTopologyName)
	}

	if got := PoolTopologyName("h800-rdma"); got != "ws-topo-h800-rdma" {
		t.Errorf("PoolTopologyName(h800-rdma) = %q", got)
	}
	if got := PoolTopologyName("Pool_A/1"); got != "ws-topo-pool-a-1" {
		t.Errorf("PoolTopologyName(Pool_A/1) = %q", got)
	}
	if got := PoolTopologyName(""); got != DefaultClusterTopologyName {
		t.Errorf("PoolTopologyName('') = %q, want %q", got, DefaultClusterTopologyName)
	}
	longPool := "very-long-resource-pool-name-exceeding-sixty-three-characters-limit"
	if got := PoolTopologyName(longPool); len(got) > 63 {
		t.Errorf("PoolTopologyName(long) len = %d > 63 (%q)", len(got), got)
	}

	if got := DepartmentCohortName("team-nlp"); got != "team-nlp" {
		t.Errorf("DepartmentCohortName(team-nlp) = %q", got)
	}
	if got := DepartmentCohortName("Dept_Vision"); got != "dept-vision" {
		t.Errorf("DepartmentCohortName(Dept_Vision) = %q", got)
	}
	if got := DepartmentCohortName(RootCohort); got != "" {
		t.Errorf("DepartmentCohortName(RootCohort) = %q, want empty", got)
	}
	if got := DepartmentCohortName("   "); got != "" {
		t.Errorf("DepartmentCohortName(blank) = %q, want empty", got)
	}
	if got := DepartmentCohortName(longPool); len(got) > 63 || got == "" {
		t.Errorf("DepartmentCohortName(long) = %q (len %d)", got, len(got))
	}
}
