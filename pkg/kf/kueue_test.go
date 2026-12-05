package kf

import (
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestKueueCoveredResourcesIncludeRDMAAndExtra(t *testing.T) {
	flavors := []FlavorQuota{{Name: "5090-rdma", NominalGPU: 8}}
	extra := []string{"rdma/rdma_shared_device_a", "nvidia.com/roce", "rdma/hca", "nvidia.com/gpu"}

	cq := ClusterQueue(ClusterQueueOptions{
		Namespace:      "team-a",
		QueueName:      "ondemand",
		Cohort:         "root-gpu-pool",
		Flavors:        flavors,
		ExtraResources: extra,
	})
	cohort := RootCohort("root-gpu-pool", flavors, extra...)

	want := []string{
		"nvidia.com/gpu",
		"rdma/hca",
		"cpu",
		"memory",
		"ephemeral-storage",
		"nvidia.com/roce",
		"rdma/rdma_shared_device_a",
	}

	for name, obj := range map[string]*unstructured.Unstructured{"ClusterQueue": cq, "RootCohort": cohort} {
		rgs, found, err := unstructured.NestedSlice(obj.Object, "spec", "resourceGroups")
		if err != nil || !found || len(rgs) != 1 {
			t.Fatalf("%s: resourceGroups missing: found=%v err=%v", name, found, err)
		}
		rg := rgs[0].(map[string]any)
		rawCovered, _, _ := unstructured.NestedStringSlice(rg, "coveredResources")
		if !slices.Equal(rawCovered, want) {
			t.Fatalf("%s: coveredResources = %v, want %v", name, rawCovered, want)
		}
	}

	nsLabels, found, err := unstructured.NestedStringMap(cq.Object, "spec", "namespaceSelector", "matchLabels")
	if err != nil || !found || nsLabels[corev1.LabelMetadataName] != "team-a" {
		t.Fatalf("ClusterQueue namespaceSelector = %v (found=%v, err=%v), want %s=team-a",
			nsLabels, found, err, corev1.LabelMetadataName)
	}
}
