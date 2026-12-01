package instancetype

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestSynthesizeInstanceTypesFromNodes(t *testing.T) {
	shmPerGPU := resource.MustParse("16Gi")
	var cfg platform.InstanceTypes
	cfg.Reserved.CPU = resource.MustParse("8")
	cfg.Reserved.Memory = resource.MustParse("64Gi")
	cfg.SharedMemoryPerGPU = &shmPerGPU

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
		"gpu-h800-rdma-1x", "gpu-h800-rdma-2x", "gpu-h800-rdma-4x", "gpu-h800-rdma-8x",
		"cpu-2c8g", "cpu-4c16g", "cpu-8c32g", "cpu-16c64g", "cpu-32c128g",
	} {
		if _, ok := byName[want]; !ok {
			t.Fatalf("missing synthesized InstanceType %q; got %v", want, byName)
		}
	}
	it4 := byName["gpu-h800-rdma-4x"]
	if it4.Spec.CPU.Cmp(resource.MustParse("56")) != 0 ||
		it4.Spec.Memory.Cmp(resource.MustParse("512Gi")) != 0 ||
		!it4.Spec.RDMA ||
		it4.Spec.SharedMemory == nil || it4.Spec.SharedMemory.Cmp(resource.MustParse("64Gi")) != 0 {
		t.Fatalf("unexpected gpu-h800-rdma-4x spec: %+v", it4.Spec)
	}
	if it4.Spec.GPU != 4 || it4.Spec.GPUModel != "NVIDIA-H800-80GB" {
		t.Fatalf("unexpected gpu/gpuModel: %d/%q", it4.Spec.GPU, it4.Spec.GPUModel)
	}
	if it4.Annotations[naming.AnnotationAutoManaged] != "true" {
		t.Fatalf("expected auto-managed annotation on synthesized flavor")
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

func TestValidateAndResourceList(t *testing.T) {
	valid := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-h100-4x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("32"),
			Memory:   resource.MustParse("256Gi"),
			GPU:      4,
			GPUModel: "NVIDIA-H100",
			RDMA:     true,
			Tolerations: []corev1.Toleration{{
				Key:      naming.TaintDedicatedPool,
				Operator: corev1.TolerationOpEqual,
				Value:    "team-a",
				Effect:   corev1.TaintEffectNoSchedule,
			}},
		},
	}
	if probs := Validate(valid); len(probs) != 0 {
		t.Fatalf("unexpected validation problems: %v", probs)
	}
	res := ResourceList(&valid.Spec)
	if q := res[ResourceGPU]; q.Value() != 4 {
		t.Fatalf("gpu resource = %d, want 4", q.Value())
	}
	if q := res[ResourceRDMA]; q.Value() != 1 {
		t.Fatalf("rdma resource = %d, want 1", q.Value())
	}
	if len(valid.Spec.Tolerations) != 1 || valid.Spec.Tolerations[0].Value != "team-a" {
		t.Fatalf("unexpected tolerations: %+v", valid.Spec.Tolerations)
	}

	invalid := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "broken"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("0"),
			Memory: resource.MustParse("0"),
			GPU:    4,
		},
	}
	if probs := Validate(invalid); len(probs) < 3 {
		t.Fatalf("expected >= 3 validation errors, got %v", probs)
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
