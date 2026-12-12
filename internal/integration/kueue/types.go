// Package kueue provides optional Kueue v1beta2 unstructured resource builders,
// API discovery helpers, and status usage extractors.
package kueue

import (
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const Group = "kueue.x-k8s.io"

// The operator speaks Kueue v1beta2 only.
var (
	GroupVersion             = schema.GroupVersion{Group: Group, Version: "v1beta2"}
	LocalQueueGVK            = GroupVersion.WithKind("LocalQueue")
	ClusterQueueGVK          = GroupVersion.WithKind("ClusterQueue")
	ResourceFlavorGVK        = GroupVersion.WithKind("ResourceFlavor")
	CohortGVK                = GroupVersion.WithKind("Cohort")
	TopologyGVK              = GroupVersion.WithKind("Topology")
	WorkloadGVK              = GroupVersion.WithKind("Workload")
	WorkloadPriorityClassGVK = GroupVersion.WithKind("WorkloadPriorityClass")

	requiredGVKs = []schema.GroupVersionKind{
		ResourceFlavorGVK, ClusterQueueGVK, LocalQueueGVK, CohortGVK,
	}
)

// Installed reports whether the Kueue v1beta2 ResourceFlavor, ClusterQueue,
// LocalQueue and Cohort APIs are all served.
func Installed(mapper meta.RESTMapper) bool {
	for _, gvk := range requiredGVKs {
		if !gvkServed(mapper, gvk) {
			return false
		}
	}
	return true
}

// TopologyInstalled reports whether the Kueue v1beta2 Topology API is served.
func TopologyInstalled(mapper meta.RESTMapper) bool {
	return gvkServed(mapper, TopologyGVK)
}

// WorkloadPriorityClassInstalled reports whether the Kueue v1beta2 WorkloadPriorityClass API is served.
func WorkloadPriorityClassInstalled(mapper meta.RESTMapper) bool {
	return gvkServed(mapper, WorkloadPriorityClassGVK)
}

// WorkloadInstalled reports whether the Kueue v1beta2 Workload API is served.
func WorkloadInstalled(mapper meta.RESTMapper) bool {
	return gvkServed(mapper, WorkloadGVK)
}

func gvkServed(mapper meta.RESTMapper, gvk schema.GroupVersionKind) bool {
	if mapper == nil {
		return false
	}
	_, err := mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	return err == nil
}
