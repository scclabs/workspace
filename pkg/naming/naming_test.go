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
	if got := HardwareFamilyKey("NVIDIA-H800-80GB-HBM3", true); got != "h800-rdma" {
		t.Errorf("HardwareFamilyKey(raw H800) = %q, want h800-rdma", got)
	}
	if got := HardwareFamilyKey("NVIDIA-GeForce-RTX-5090", false); got != "5090" {
		t.Errorf("HardwareFamilyKey(raw 5090) = %q, want 5090", got)
	}
	if got := HardwareFamilyKey("cpu", true); got != "cpu" {
		t.Errorf("HardwareFamilyKey(cpu) = %q", got)
	}
	if got := HardwareFamilyKey("", true); got != "cpu" {
		t.Errorf("HardwareFamilyKey(empty) = %q", got)
	}
	if got := FlavorName("H800", true); got != "h800-rdma" {
		t.Errorf("FlavorName = %q", got)
	}
	if got := FlavorName("rtx-5090", false); got != "5090" {
		t.Errorf("FlavorName default = %q, want 5090", got)
	}
	if got := FlavorName("cpu", false); got != "cpu" {
		t.Errorf("FlavorName cpu = %q", got)
	}
}

func TestGPUSlugFromResourceName(t *testing.T) {
	for in, want := range map[string]string{
		"amd.com/gpu":           "amd",
		"nvidia.com/gpu":        "nvidia",
		"huawei.com/Ascend910":  "ascend910",
		"huawei.com/Ascend910B": "910b",
		"cambricon.com/mlu":     "mlu",
		"enflame.com/gcu":       "gcu",
		"metax-tech.com/gpu":    "metax-tech",
		"custom/gpu":            "custom",
		"NVIDIA-H800-80GB":      "h800",
		"":                      "generic",
	} {
		if got := GPUSlugFromResourceName(in); got != want {
			t.Errorf("GPUSlugFromResourceName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestConstantsAndReservedNamespaces(t *testing.T) {
	const (
		platformNS = "workspace-system"
		accountsNS = AccountsNamespace
		managersNS = ManagersNamespace
	)
	for _, ns := range []string{
		"",
		"default",
		"kube-system",
		"kube-public",
		platformNS,
		accountsNS,
		managersNS,
		"kueue-system",
		"cert-manager",
		"cilium-secrets",
	} {
		if !IsReservedNamespace(ns, platformNS, accountsNS, managersNS) {
			t.Errorf("IsReservedNamespace(%q) = false, want true", ns)
		}
	}
	// Sibling project namespaces and companion suffixes are no longer hardcoded; they opt in via config.
	for _, ns := range []string{"devbox-system", "kubeport-system", "agent-sandbox-system", "team-a", "team-a-build"} {
		if IsReservedNamespace(ns, platformNS, accountsNS, managersNS) {
			t.Errorf("IsReservedNamespace(%q) without extra = true, want false", ns)
		}
	}
	if !IsReservedNamespaceWithSuffixes("team-a-build", platformNS, accountsNS, managersNS, []string{"-build"}, nil) {
		t.Errorf("IsReservedNamespaceWithSuffixes(team-a-build) = false, want true")
	}
	for _, ns := range []string{"devbox-system", "kubeport-system", "agent-sandbox-system"} {
		if !IsReservedNamespace(ns, platformNS, accountsNS, managersNS, "devbox-system", "kubeport-system", "agent-sandbox-system") {
			t.Errorf("IsReservedNamespace(%q) with extra = false, want true", ns)
		}
	}
}

func TestV024NamingHelpersAndConstants(t *testing.T) {
	if AnnotationMIGGranted != "security.workspace.scclabs.dev/mig-granted" {
		t.Errorf("AnnotationMIGGranted = %q", AnnotationMIGGranted)
	}
	if LabelQueueManaged != "workspace.scclabs.dev/queue-managed" {
		t.Errorf("LabelQueueManaged = %q", LabelQueueManaged)
	}
	if LabelShard != "workspace.scclabs.dev/shard" {
		t.Errorf("LabelShard = %q", LabelShard)
	}
	if LabelGrantedByTier != "workspace.scclabs.dev/granted-by-tier" {
		t.Errorf("LabelGrantedByTier = %q", LabelGrantedByTier)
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
	if DefaultCPUTopologyName != "ws-topo-cpu" {
		t.Errorf("DefaultCPUTopologyName = %q", DefaultCPUTopologyName)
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

func TestDeepAudit_H13c_L01_GPUSlugBoundariesAndBoundedName(t *testing.T) {
	// H-13c: Workstation GPUs must not collide with shorter datacenter slugs.
	for in, want := range map[string]string{
		"NVIDIA-RTX-A4000":      "nvidia-rtx-a4000",
		"NVIDIA-RTX-A1000":      "nvidia-rtx-a1000",
		"NVIDIA-L4000":          "nvidia-l4000",
		"NVIDIA-T400":           "nvidia-t400",
		"NVIDIA-A40":            "a40",
		"NVIDIA-A100-SXM4-80GB": "a100",
		"Tesla-T4":              "t4",
		"NVIDIA-L40":            "l40",
		"NVIDIA-L40S":           "l40s",
		"RTX5090":               "5090",
		"Huawei-Ascend910B":     "910b",
	} {
		if got := GPUSlug(in); got != want {
			t.Errorf("H-13c: GPUSlug(%q) = %q, want %q", in, got, want)
		}
	}

	// L-01: BoundedName on >63 chars with all-hyphen prefix must not emit a leading dash.
	allHyphens := "---------------------------------------------------------------x"
	got := BoundedName(allHyphens)
	if len(got) == 0 || len(got) > 63 || got[0] == '-' {
		t.Fatalf("L-01: BoundedName(allHyphens) = %q (must be valid non-leading-dash label <=63 chars)", got)
	}
}
