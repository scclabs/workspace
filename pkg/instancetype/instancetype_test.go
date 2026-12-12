package instancetype

import (
	"fmt"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestSynthesizeInstanceTypesFromNodes(t *testing.T) {
	var cfg platform.InstanceTypes
	cfg.Reserved.CPU = resource.MustParse("8")
	cfg.Reserved.Memory = resource.MustParse("64Gi")

	gpuNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "h800-node-01",
			Labels: map[string]string{
				naming.LabelGPUProduct:  "NVIDIA-H800-80GB",
				naming.LabelGPUMemory:   "81920",
				naming.LabelNetworkRDMA: "true",
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("120"),
				corev1.ResourceMemory: resource.MustParse("1088Gi"),
				ResourceGPU:           resource.MustParse("8"),
				ResourceRDMA:          resource.MustParse("8"),
			},
		},
	}
	cpuNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-node-01"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("40"),
				corev1.ResourceMemory: resource.MustParse("192Gi"),
			},
		},
	}

	got := SynthesizeInstanceTypesFromNodes([]*corev1.Node{gpuNode, cpuNode}, cfg)
	byName := map[string]*v1.InstanceType{}
	for _, it := range got {
		byName[it.Name] = it
	}
	for _, want := range []string{
		"gpu-h800-1x", "gpu-h800-2x", "gpu-h800-4x", "gpu-h800-8x",
		"cpu-2c8g", "cpu-4c16g", "cpu-8c32g", "cpu-16c64g", "cpu-32c128g",
	} {
		if _, ok := byName[want]; !ok {
			t.Fatalf("missing synthesized InstanceType %q; got %v", want, byName)
		}
	}
	it4 := byName["gpu-h800-4x"]
	if it4.Spec.CPU.Cmp(resource.MustParse("56")) != 0 ||
		it4.Spec.Memory.Cmp(resource.MustParse("512Gi")) != 0 ||
		it4.Spec.RDMA != nil {
		t.Fatalf("unexpected gpu-h800-4x spec (sub-slice must not enable RDMA): %+v", it4.Spec)
	}
	if it4.Spec.GPU != 4 || it4.Spec.GPUModel != "NVIDIA-H800-80GB" {
		t.Fatalf("unexpected gpu/gpuModel: %d/%q", it4.Spec.GPU, it4.Spec.GPUModel)
	}
	if it4.Annotations[naming.AnnotationAutoManaged] != "true" {
		t.Fatalf("expected auto-managed annotation on synthesized flavor")
	}

	it8 := byName["gpu-h800-8x"]
	if it8.Spec.RDMA == nil || it8.Spec.RDMA.Mode != v1.RDMAModeIB {
		t.Fatalf("expected full-node gpu-h800-8x to carry IB RDMA spec when no Multus annotations configured, got %+v", it8.Spec.RDMA)
	}
	if q := it8.Spec.RDMA.Resources[ResourceRDMA]; q.Value() != 1 {
		t.Fatalf("gpu-h800-8x rdma resource = %v, want 1", q.String())
	}
}

func TestSynthesizeRDMAModesAndNodeOverrides(t *testing.T) {
	var cfg platform.InstanceTypes
	cfg.RDMA = platform.InstanceTypeRDMA{
		Mode:        string(v1.RDMAModeMultus),
		Resources:   corev1.ResourceList{"rdma/rdma_shared_device_a": resource.MustParse("1")},
		Annotations: map[string]string{"k8s.v1.cni.cncf.io/networks": "kube-system/roce-net"},
	}

	nonRDMANode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "h800-non-rdma",
			Labels: map[string]string{naming.LabelGPUProduct: "NVIDIA-H800-80GB"},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("120"),
				corev1.ResourceMemory: resource.MustParse("1088Gi"),
				ResourceGPU:           resource.MustParse("8"),
			},
		},
	}
	roceNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "h800-roce",
			Labels: map[string]string{naming.LabelGPUProduct: "NVIDIA-H800-80GB"},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:          resource.MustParse("120"),
				corev1.ResourceMemory:       resource.MustParse("1088Gi"),
				ResourceGPU:                 resource.MustParse("8"),
				"rdma/rdma_shared_device_a": resource.MustParse("100"),
			},
		},
	}
	ibNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "a100-ib",
			Labels: map[string]string{
				naming.LabelGPUProduct: "NVIDIA-A100-80GB",
				naming.LabelRDMAMode:   string(v1.RDMAModeIB),
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("120"),
				corev1.ResourceMemory: resource.MustParse("1088Gi"),
				ResourceGPU:           resource.MustParse("8"),
				"rdma/ib_hca":         resource.MustParse("8"),
			},
		},
	}

	// Non-RDMA node appears first; synthesis must still preserve RDMA spec from roceNode.
	got := SynthesizeInstanceTypesFromNodes([]*corev1.Node{nonRDMANode, roceNode, ibNode}, cfg)
	byName := map[string]*v1.InstanceType{}
	for _, it := range got {
		byName[it.Name] = it
	}

	h800 := byName["gpu-h800-8x"]
	if h800 == nil || h800.Spec.RDMA == nil || h800.Spec.RDMA.Mode != v1.RDMAModeMultus ||
		h800.Spec.RDMA.Annotations["k8s.v1.cni.cncf.io/networks"] != "kube-system/roce-net" {
		t.Fatalf("unexpected gpu-h800-8x RDMA spec: %+v", h800)
	}
	if q := h800.Spec.RDMA.Resources["rdma/rdma_shared_device_a"]; q.Value() != 1 {
		t.Fatalf("gpu-h800-8x rdma resource = %v, want 1", q.String())
	}

	a100 := byName["gpu-a100-8x"]
	if a100 == nil || a100.Spec.RDMA == nil || a100.Spec.RDMA.Mode != v1.RDMAModeIB || len(a100.Spec.RDMA.Annotations) != 0 {
		t.Fatalf("expected node label override to IB without annotations, got %+v", a100)
	}

	gotNames := ClusterRDMAResourceNames([]corev1.Node{*nonRDMANode, *roceNode, *ibNode}, platform.InstanceTypeRDMA{
		Resources: corev1.ResourceList{
			"nvidia.com/roce": resource.MustParse("1"),
			"rdma/ib_hca":     resource.MustParse("1"),
		},
	})
	wantNames := []string{"nvidia.com/roce", "rdma/ib_hca", "rdma/rdma_shared_device_a"}
	if len(gotNames) != len(wantNames) {
		t.Fatalf("ClusterRDMAResourceNames = %v, want %v", gotNames, wantNames)
	}
	for i := range wantNames {
		if gotNames[i] != wantNames[i] {
			t.Fatalf("ClusterRDMAResourceNames[%d] = %q, want %q", i, gotNames[i], wantNames[i])
		}
	}
}

func TestSynthesizeCPUInstanceTypesWithModelSwitch(t *testing.T) {
	var cfg platform.InstanceTypes
	cfg.Reserved.CPU = resource.MustParse("2")
	cfg.Reserved.Memory = resource.MustParse("16Gi")
	cfg.IncludeCPUModelInName = true

	xeonNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "cpu-xeon-01",
			Labels: map[string]string{"node.kubernetes.io/cpu": "xeon-6530"},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("18"),
				corev1.ResourceMemory: resource.MustParse("80Gi"),
			},
		},
	}
	epycNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "cpu-epyc-01",
			Labels: map[string]string{naming.LabelCPUModel: "EPYC 9654"},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("18"),
				corev1.ResourceMemory: resource.MustParse("80Gi"),
			},
		},
	}

	got := SynthesizeInstanceTypesFromNodes([]*corev1.Node{xeonNode, epycNode}, cfg)
	byName := map[string]*v1.InstanceType{}
	for _, it := range got {
		byName[it.Name] = it
	}
	xeon8, ok := byName["cpu-xeon-6530-8c32g"]
	if !ok {
		t.Fatalf("missing cpu-xeon-6530-8c32g; got %v", byName)
	}
	if xeon8.Spec.NodeSelector["node.kubernetes.io/cpu"] != "xeon-6530" {
		t.Fatalf("unexpected xeon nodeSelector: %+v", xeon8.Spec.NodeSelector)
	}
	epyc8, ok := byName["cpu-epyc-9654-8c32g"]
	if !ok {
		t.Fatalf("missing cpu-epyc-9654-8c32g; got %v", byName)
	}
	if epyc8.Spec.NodeSelector[naming.LabelCPUModel] != "EPYC 9654" {
		t.Fatalf("unexpected epyc nodeSelector: %+v", epyc8.Spec.NodeSelector)
	}

	// Switch off: falls back to generic cpu-<c>c<mem>g without CPU model nodeSelector.
	cfg.IncludeCPUModelInName = false
	generic := SynthesizeInstanceTypesFromNodes([]*corev1.Node{xeonNode}, cfg)
	foundGeneric := false
	for _, it := range generic {
		if it.Name == "cpu-8c32g" && len(it.Spec.NodeSelector) == 0 {
			foundGeneric = true
		}
	}
	if !foundGeneric {
		t.Fatalf("expected generic cpu-8c32g when IncludeCPUModelInName=false")
	}
}

func TestSynthesizeSkipsControlPlaneAndUnreportedGPUNodes(t *testing.T) {
	var cfg platform.InstanceTypes
	cfg.Reserved.CPU = resource.MustParse("2")
	cfg.Reserved.Memory = resource.MustParse("16Gi")

	now := metav1.Now()
	cpNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "mn-01",
			Labels: map[string]string{"node-role.kubernetes.io/control-plane": ""},
		},
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("64"),
			corev1.ResourceMemory: resource.MustParse("256Gi"),
		}},
	}
	masterNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "master-01",
			Labels: map[string]string{"node-role.kubernetes.io/master": ""},
		},
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("32"),
			corev1.ResourceMemory: resource.MustParse("128Gi"),
		}},
	}
	deletingNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "cpu-deleting",
			DeletionTimestamp: &now,
		},
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("16"),
			corev1.ResourceMemory: resource.MustParse("64Gi"),
		}},
	}
	unreportedGPU := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "gn-01",
			Labels: map[string]string{naming.LabelGPUProduct: "NVIDIA-GeForce-RTX-5090"},
		},
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("128"),
			corev1.ResourceMemory: resource.MustParse("1024Gi"),
		}},
	}
	unreportedClassGPU := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "gn-02",
			Labels: map[string]string{"gpu.nvidia.com/class": "H800"},
		},
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("128"),
			corev1.ResourceMemory: resource.MustParse("1024Gi"),
		}},
	}

	got := SynthesizeInstanceTypesFromNodes(
		[]*corev1.Node{cpNode, masterNode, deletingNode, unreportedGPU, unreportedClassGPU},
		cfg,
	)
	if len(got) != 0 {
		t.Fatalf("expected no synthesized InstanceTypes, got %d (%v)", len(got), got)
	}
}

func TestValidateAndResourceList(t *testing.T) {
	valid := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-h100-8x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("64"),
			Memory:   resource.MustParse("512Gi"),
			GPU:      8,
			GPUModel: "NVIDIA-H100",
			RDMA: &v1.InstanceTypeRDMASpec{
				Mode:      v1.RDMAModeIB,
				Resources: corev1.ResourceList{ResourceRDMA: resource.MustParse("1")},
			},
			Tolerations: []corev1.Toleration{{
				Key:      naming.TaintDedicatedPool,
				Operator: corev1.TolerationOpEqual,
				Value:    "team-a",
				Effect:   corev1.TaintEffectNoSchedule,
			}},
		},
	}
	res := ResourceList(&valid.Spec)
	if q := res[ResourceGPU]; q.Value() != 8 {
		t.Fatalf("gpu resource = %d, want 8", q.Value())
	}
	if _, hasRDMA := res[ResourceRDMA]; hasRDMA {
		t.Fatalf("base ResourceList must not include RDMA resource, got %+v", res)
	}
	rdmaRes := RDMAResourceList(&valid.Spec)
	if q := rdmaRes[ResourceRDMA]; q.Value() != 1 {
		t.Fatalf("rdma resource = %d, want 1", q.Value())
	}
	if len(valid.Spec.Tolerations) != 1 || valid.Spec.Tolerations[0].Value != "team-a" {
		t.Fatalf("unexpected tolerations: %+v", valid.Spec.Tolerations)
	}
}

func TestPodEffectiveRequestsWithSidecars(t *testing.T) {
	always := corev1.ContainerRestartPolicyAlways
	pod := &corev1.Pod{
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{
				{
					Name:          "sidecar",
					RestartPolicy: &always,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
					},
				},
				{
					Name: "init",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
					},
				},
			},
			Containers: []corev1.Container{{
				Name: "main",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("2"),
						corev1.ResourceMemory: resource.MustParse("16Gi"),
						ResourceGPU:           resource.MustParse("2"),
					},
				},
			}},
		},
	}
	gpu, milliCPU, mem := PodEffectiveRequests(pod)
	// Sidecar (500m) + init (4000m) = 4500m > sidecar (500m) + main (2000m) = 2500m.
	if gpu != 2 || milliCPU != 4500 || mem != 16<<30 {
		t.Fatalf("PodEffectiveRequests = (%d, %d, %d), want (2, 4500, 16Gi)", gpu, milliCPU, mem)
	}
}

func TestMultiVendorGPUAndMIGHelpers(t *testing.T) {
	if !IsMIGResourceName("nvidia.com/mig-1g.5gb") || IsMIGResourceName(ResourceGPU) {
		t.Fatalf("IsMIGResourceName unexpected results")
	}
	if !IsNVIDIAGPUResource(ResourceGPU) || !IsNVIDIAGPUResource("nvidia.com/mig-3g.40gb") || IsNVIDIAGPUResource("amd.com/gpu") {
		t.Fatalf("IsNVIDIAGPUResource unexpected results")
	}
	if !IsGPUResourceName(ResourceGPU) || !IsGPUResourceName("amd.com/gpu") || !IsGPUResourceName("huawei.com/Ascend910") {
		t.Fatalf("IsGPUResourceName should match NVIDIA, */gpu, and huawei.com/Ascend*")
	}
	if IsGPUResourceName("nvidia.com/mig-1g.5gb") || IsGPUResourceName("rdma/hca") || IsGPUResourceName("/gpu") {
		t.Fatalf("IsGPUResourceName matched non-standard resource unexpectedly")
	}
	if !IsGPUResourceNameWithExtra("cambricon.com/mlu", []string{"cambricon.com/mlu"}) ||
		!IsGPUResourceNameWithExtra("nvidia.com/mig-1g.5gb", []string{"nvidia.com/mig-*"}) ||
		!IsGPUResourceNameWithExtra("nvidia.com/mig-1g.5gb", []string{"nvidia.com/mig-1g.5gb"}) {
		t.Fatalf("IsGPUResourceNameWithExtra failed to match configured extras")
	}

	amdNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "amd-node-01",
			Labels: map[string]string{"amd.com/gpu.product-name": "MI300X"},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("128"),
				corev1.ResourceMemory: resource.MustParse("1024Gi"),
				"amd.com/gpu":         resource.MustParse("8"),
			},
		},
	}
	ascendNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "ascend-node-01"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:     resource.MustParse("96"),
				corev1.ResourceMemory:  resource.MustParse("512Gi"),
				"huawei.com/Ascend910": resource.MustParse("4"),
			},
		},
	}
	customNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "mlu-node-01"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("64"),
				corev1.ResourceMemory: resource.MustParse("256Gi"),
				"cambricon.com/mlu":   resource.MustParse("2"),
			},
		},
	}
	migNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "mig-node-01"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				"nvidia.com/mig-1g.5gb": resource.MustParse("7"),
			},
		},
	}

	if res, cnt := NodeGPUInfo(amdNode); res != "amd.com/gpu" || cnt != 8 {
		t.Fatalf("NodeGPUInfo(amd) = (%q, %d), want (amd.com/gpu, 8)", res, cnt)
	}
	if cnt := NodeGPUCount(ascendNode); cnt != 4 {
		t.Fatalf("NodeGPUCount(ascend) = %d, want 4", cnt)
	}
	if res, cnt := NodeGPUInfo(customNode, "cambricon.com/mlu"); res != "cambricon.com/mlu" || cnt != 2 {
		t.Fatalf("NodeGPUInfo(custom) = (%q, %d), want (cambricon.com/mlu, 2)", res, cnt)
	}
	if cnt := NodeGPUCountWithExtra(customNode, "cambricon.com/mlu"); cnt != 2 {
		t.Fatalf("NodeGPUCountWithExtra(custom) = %d, want 2", cnt)
	}
	// Allocatable zero must not fall back to Capacity.
	unhealthyNV := &corev1.Node{
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{ResourceGPU: resource.MustParse("0")},
			Capacity:    corev1.ResourceList{ResourceGPU: resource.MustParse("8")},
		},
	}
	if cnt := NodeGPUCount(unhealthyNV); cnt != 0 {
		t.Fatalf("NodeGPUCount(allocatable=0) = %d, want 0", cnt)
	}

	// ClusterGPUResourceNames fallback on CPU-only cluster.
	cpuOnly := corev1.Node{
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("16")}},
	}
	fallback := ClusterGPUResourceNames([]corev1.Node{cpuOnly}, nil)
	if len(fallback) != 1 || fallback[0] != string(ResourceGPU) {
		t.Fatalf("ClusterGPUResourceNames fallback = %v, want [nvidia.com/gpu]", fallback)
	}
	clusterRes := ClusterGPUResourceNames(
		[]corev1.Node{*amdNode, *ascendNode, *customNode, *migNode},
		[]string{"cambricon.com/mlu", "metax-tech.com/gpu"},
	)
	wantClusterRes := []string{
		"amd.com/gpu",
		"cambricon.com/mlu",
		"huawei.com/Ascend910",
		"metax-tech.com/gpu",
		"nvidia.com/mig-1g.5gb",
	}
	if len(clusterRes) != len(wantClusterRes) {
		t.Fatalf("ClusterGPUResourceNames = %v, want %v", clusterRes, wantClusterRes)
	}
	for i := range wantClusterRes {
		if clusterRes[i] != wantClusterRes[i] {
			t.Fatalf("ClusterGPUResourceNames[%d] = %q, want %q", i, clusterRes[i], wantClusterRes[i])
		}
	}

	// Multi-vendor InstanceType synthesis preserves exact vendor resource name in spec.gpuModel.
	var itCfg platform.InstanceTypes
	itCfg.Reserved.CPU = resource.MustParse("8")
	itCfg.Reserved.Memory = resource.MustParse("64Gi")
	gpuCfg := platform.GPUConfig{ResourceNames: []string{"cambricon.com/mlu"}}

	amdTypes := InstanceTypesForNodeWithGPU(amdNode, itCfg, gpuCfg)
	if len(amdTypes) != 4 || amdTypes[3].Name != "gpu-mi300x-8x" || amdTypes[3].Spec.GPUModel != "amd.com/gpu" {
		t.Fatalf("unexpected AMD InstanceTypes: %+v", amdTypes)
	}
	resList := ResourceList(&amdTypes[3].Spec)
	if q := resList["amd.com/gpu"]; q.Value() != 8 {
		t.Fatalf("AMD ResourceList = %+v, want amd.com/gpu=8", resList)
	}

	ascendTypes := InstanceTypesForNodeWithGPU(ascendNode, itCfg, gpuCfg)
	if len(ascendTypes) != 3 || ascendTypes[2].Name != "gpu-ascend910-4x" || ascendTypes[2].Spec.GPUModel != "huawei.com/Ascend910" {
		t.Fatalf("unexpected Ascend InstanceTypes: %+v", ascendTypes)
	}

	customTypes := SynthesizeInstanceTypesFromNodesWithGPU([]*corev1.Node{customNode}, itCfg, gpuCfg)
	if len(customTypes) != 2 || customTypes[1].Name != "gpu-mlu-2x" || customTypes[1].Spec.GPUModel != "cambricon.com/mlu" {
		t.Fatalf("unexpected custom GPU InstanceTypes: %+v", customTypes)
	}

	// PodEffectiveRequestsWithExtra counts configured custom GPUs.
	pod := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name: "train",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						"cambricon.com/mlu": resource.MustParse("2"),
						corev1.ResourceCPU:  resource.MustParse("4"),
					},
				},
			}},
		},
	}
	gCnt, milli, _ := PodEffectiveRequestsWithExtra(pod, "cambricon.com/mlu")
	if gCnt != 2 || milli != 4000 {
		t.Fatalf("PodEffectiveRequestsWithExtra = (%d, %d), want (2, 4000)", gCnt, milli)
	}
}

func TestPodEffectiveRequestsScalarParity(t *testing.T) {
	always := corev1.ContainerRestartPolicyAlways
	cases := []struct {
		name    string
		pod     *corev1.Pod
		extra   []string
		wantRes string
	}{
		{name: "nil-pod", pod: nil},
		{name: "empty-pod", pod: &corev1.Pod{}},
		{
			name: "multi-container-gpu-overhead",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name: "c1",
							Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("1500m"),
								corev1.ResourceMemory: resource.MustParse("4Gi"),
								ResourceGPU:           resource.MustParse("2"),
							}},
						},
						{
							Name: "c2",
							Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("500m"),
								corev1.ResourceMemory: resource.MustParse("2Gi"),
								ResourceGPU:           resource.MustParse("2"),
							}},
						},
					},
					Overhead: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("250m"),
						corev1.ResourceMemory: resource.MustParse("512Mi"),
					},
				},
			},
			wantRes: string(ResourceGPU),
		},
		{
			name: "init-exceeds-containers-with-sidecar-and-overhead",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					InitContainers: []corev1.Container{
						{
							Name:          "sidecar-1",
							RestartPolicy: &always,
							Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("500m"),
								corev1.ResourceMemory: resource.MustParse("1Gi"),
							}},
						},
						{
							Name: "heavy-init",
							Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("6"),
								corev1.ResourceMemory: resource.MustParse("16Gi"),
								ResourceGPU:           resource.MustParse("4"),
							}},
						},
						{
							Name:          "sidecar-2",
							RestartPolicy: &always,
							Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("1"),
								corev1.ResourceMemory: resource.MustParse("2Gi"),
							}},
						},
					},
					Containers: []corev1.Container{{
						Name: "app",
						Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("2"),
							corev1.ResourceMemory: resource.MustParse("8Gi"),
							ResourceGPU:           resource.MustParse("1"),
						}},
					}},
					Overhead: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("100m"),
						corev1.ResourceMemory: resource.MustParse("256Mi"),
					},
				},
			},
			wantRes: string(ResourceGPU),
		},
		{
			name: "pod-level-resources-and-amd-gpu",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Resources: &corev1.ResourceRequirements{Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("16"),
						corev1.ResourceMemory: resource.MustParse("64Gi"),
						"amd.com/gpu":         resource.MustParse("4"),
					}},
					Containers: []corev1.Container{{
						Name: "app",
						Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("4"),
							corev1.ResourceMemory: resource.MustParse("16Gi"),
							"amd.com/gpu":         resource.MustParse("2"),
						}},
					}},
				},
			},
			wantRes: "amd.com/gpu",
		},
		{
			name: "extra-custom-gpu-resource",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name: "train",
						Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("8"),
							corev1.ResourceMemory: resource.MustParse("32Gi"),
							"cambricon.com/mlu":   resource.MustParse("2"),
						}},
					}},
				},
			},
			extra:   []string{"cambricon.com/mlu"},
			wantRes: "cambricon.com/mlu",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reqs := PodRequests(tc.pod)
			wantCPU := int64(0)
			if q, ok := reqs[corev1.ResourceCPU]; ok {
				wantCPU = q.MilliValue()
			}
			wantMem := int64(0)
			if q, ok := reqs[corev1.ResourceMemory]; ok {
				wantMem = q.Value()
			}
			var wantGPU int64
			for k, q := range reqs {
				if IsGPUResourceNameWithExtra(k, tc.extra) && q.Sign() > 0 {
					wantGPU += q.Value()
				}
			}

			gotCPU, gotMem, gotGPU, gotRes := PodEffectiveRequestsScalar(tc.pod, tc.extra...)
			if gotCPU != wantCPU || gotMem != wantMem || gotGPU != wantGPU || gotRes != tc.wantRes {
				t.Fatalf("PodEffectiveRequestsScalar = (%d, %d, %d, %q), want (%d, %d, %d, %q)",
					gotCPU, gotMem, gotGPU, gotRes, wantCPU, wantMem, wantGPU, tc.wantRes)
			}
		})
	}
}

func TestNodeGPUInfoCPUShortCircuit(t *testing.T) {
	cpuNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "cpu-labeled",
			Labels: map[string]string{naming.LabelGPUModel: naming.GPUModelCPU},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("64"),
				corev1.ResourceMemory: resource.MustParse("256Gi"),
				corev1.ResourcePods:   resource.MustParse("110"),
			},
			Capacity: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("64"),
				corev1.ResourceMemory: resource.MustParse("256Gi"),
				corev1.ResourcePods:   resource.MustParse("110"),
			},
		},
	}
	if res, cnt := NodeGPUInfo(cpuNode); res != "" || cnt != 0 {
		t.Fatalf("NodeGPUInfo(cpuNode) = (%q, %d), want ('', 0)", res, cnt)
	}

	// If an extended GPU resource appears on Allocatable, it is still detected.
	cpuNode.Status.Allocatable["amd.com/gpu"] = resource.MustParse("4")
	if res, cnt := NodeGPUInfo(cpuNode); res != "amd.com/gpu" || cnt != 4 {
		t.Fatalf("NodeGPUInfo(cpuNode+amd) = (%q, %d), want (amd.com/gpu, 4)", res, cnt)
	}
}

func BenchmarkPodEffectiveRequestsScalar(b *testing.B) {
	always := corev1.ContainerRestartPolicyAlways
	pod := &corev1.Pod{
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{
				{
					Name:          "sidecar",
					RestartPolicy: &always,
					Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("500m"),
						corev1.ResourceMemory: resource.MustParse("1Gi"),
					}},
				},
				{
					Name: "init",
					Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("4"),
						corev1.ResourceMemory: resource.MustParse("8Gi"),
					}},
				},
			},
			Containers: []corev1.Container{{
				Name: "train",
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("16"),
					corev1.ResourceMemory: resource.MustParse("128Gi"),
					ResourceGPU:           resource.MustParse("8"),
				}},
			}},
			Overhead: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("250m"),
				corev1.ResourceMemory: resource.MustParse("512Mi"),
			},
		},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		cpu, mem, gpu, res := PodEffectiveRequestsScalar(pod)
		if cpu == 0 || mem == 0 || gpu != 8 || res != string(ResourceGPU) {
			b.Fatalf("unexpected result: %d %d %d %q", cpu, mem, gpu, res)
		}
	}
}

func BenchmarkSynthesizeInstanceTypes_5000Nodes(b *testing.B) {
	var cfg platform.InstanceTypes
	cfg.Reserved.CPU = resource.MustParse("8")
	cfg.Reserved.Memory = resource.MustParse("64Gi")
	cfg.RDMA = platform.InstanceTypeRDMA{
		Mode:        string(v1.RDMAModeMultus),
		Resources:   corev1.ResourceList{"rdma/hca": resource.MustParse("1")},
		Annotations: map[string]string{"k8s.v1.cni.cncf.io/networks": "kube-system/roce-net"},
	}

	const totalNodes = 5000
	gpuModels := []string{"NVIDIA-H800-80GB", "NVIDIA-H100-80GB", "NVIDIA-A100-80GB", "NVIDIA-GeForce-RTX-5090"}
	nodes := make([]*corev1.Node, 0, totalNodes)
	for i := range totalNodes {
		if i%2 == 0 {
			model := gpuModels[(i/2)%len(gpuModels)]
			rdma := "false"
			if i%4 == 0 {
				rdma = "true"
			}
			nodes = append(nodes, &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{
					Name: fmt.Sprintf("gpu-%05d", i),
					Labels: map[string]string{
						naming.LabelGPUProduct:  model,
						naming.LabelNetworkRDMA: rdma,
					},
				},
				Status: corev1.NodeStatus{
					Allocatable: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("120"),
						corev1.ResourceMemory: resource.MustParse("1088Gi"),
						ResourceGPU:           resource.MustParse("8"),
					},
				},
			})
			continue
		}
		nodes = append(nodes, &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   fmt.Sprintf("cpu-%05d", i),
				Labels: map[string]string{naming.LabelGPUModel: naming.GPUModelCPU},
			},
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("72"),
					corev1.ResourceMemory: resource.MustParse("320Gi"),
					corev1.ResourcePods:   resource.MustParse("110"),
				},
			},
		})
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		got := SynthesizeInstanceTypesFromNodesWithGPU(nodes, cfg, platform.GPUConfig{})
		if len(got) == 0 {
			b.Fatal("expected synthesized InstanceTypes")
		}
	}
}

func TestSliceCountsNonPositive(t *testing.T) {
	for _, v := range []int32{-4, 0} {
		if got := GPUSliceCounts(v); got != nil {
			t.Errorf("GPUSliceCounts(%d) = %v, want nil", v, got)
		}
		if got := CPUSliceCounts(v); got != nil {
			t.Errorf("CPUSliceCounts(%d) = %v, want nil", v, got)
		}
	}
}
