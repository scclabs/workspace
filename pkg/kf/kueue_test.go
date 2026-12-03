package kf

import (
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestKueueCoveredResourcesIncludeRDMAAndExtra(t *testing.T) {
	flavors := []FlavorQuota{{Name: "5090-rdma-ondemand", NominalGPU: 8}}
	extra := []string{"rdma/rdma_shared_device_a", "nvidia.com/roce", "rdma/hca", "nvidia.com/gpu"}

	cq := ClusterQueue(ClusterQueueOptions{
		Workspace:      "team-a",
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
}
