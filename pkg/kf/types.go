// Package kf names the Kueue, Cilium, and Multus MultiNetworkPolicy APIs the
// workspace operator interacts with using unstructured objects so they remain
// optional dependencies.
package kf

import (
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	// KueueGroup is the Kueue API group.
	KueueGroup = "kueue.x-k8s.io"
	// CiliumGroup is the Cilium CNI API group.
	CiliumGroup = "cilium.io"
	// MultiNetworkPolicyGroup is the Kubernetes Network Plumbing WG policy API group.
	MultiNetworkPolicyGroup = "k8s.cni.cncf.io"
	// GatewayAPIGroup is the Kubernetes Gateway API group.
	GatewayAPIGroup = "gateway.networking.k8s.io"
)

// The operator speaks Kueue v1beta2 only.
var (
	KueueGroupVersion        = schema.GroupVersion{Group: KueueGroup, Version: "v1beta2"}
	LocalQueueGVK            = KueueGroupVersion.WithKind("LocalQueue")
	ClusterQueueGVK          = KueueGroupVersion.WithKind("ClusterQueue")
	ResourceFlavorGVK        = KueueGroupVersion.WithKind("ResourceFlavor")
	CohortGVK                = KueueGroupVersion.WithKind("Cohort")
	TopologyGVK              = KueueGroupVersion.WithKind("Topology")
	WorkloadGVK              = KueueGroupVersion.WithKind("Workload")
	WorkloadPriorityClassGVK = KueueGroupVersion.WithKind("WorkloadPriorityClass")
	CiliumNetworkPolicyGVK   = schema.GroupVersionKind{Group: CiliumGroup, Version: "v2", Kind: "CiliumNetworkPolicy"}
	MultiNetworkPolicyGVK    = schema.GroupVersionKind{
		Group: MultiNetworkPolicyGroup, Version: "v1beta1", Kind: "MultiNetworkPolicy",
	}
	ReferenceGrantGVK = schema.GroupVersionKind{Group: GatewayAPIGroup, Version: "v1beta1", Kind: "ReferenceGrant"}
	HTTPRouteGVK      = schema.GroupVersionKind{Group: GatewayAPIGroup, Version: "v1", Kind: "HTTPRoute"}
	GRPCRouteGVK      = schema.GroupVersionKind{Group: GatewayAPIGroup, Version: "v1", Kind: "GRPCRoute"}
	kueueRequiredGVKs = []schema.GroupVersionKind{
		ResourceFlavorGVK, ClusterQueueGVK, LocalQueueGVK, CohortGVK,
	}
)

// KueueInstalled reports whether the Kueue v1beta2 ResourceFlavor, ClusterQueue,
// LocalQueue and Cohort APIs are all served.
func KueueInstalled(mapper meta.RESTMapper) bool {
	for _, gvk := range kueueRequiredGVKs {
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

// CiliumInstalled reports whether cilium.io/v2 CiliumNetworkPolicy is served.
func CiliumInstalled(mapper meta.RESTMapper) bool {
	return gvkServed(mapper, CiliumNetworkPolicyGVK)
}

// MultiNetworkPolicyInstalled reports whether k8s.cni.cncf.io/v1beta1 MultiNetworkPolicy is served.
func MultiNetworkPolicyInstalled(mapper meta.RESTMapper) bool {
	return gvkServed(mapper, MultiNetworkPolicyGVK)
}

// GatewayAPIInstalled reports whether the Gateway API v1beta1 ReferenceGrant API is served.
// Tenants may use Gateway API v1 HTTPRoute/GRPCRoute while the operator only
// depends on the v1beta1 ReferenceGrant resource.
func GatewayAPIInstalled(mapper meta.RESTMapper) bool {
	return gvkServed(mapper, ReferenceGrantGVK)
}

func gvkServed(mapper meta.RESTMapper, gvk schema.GroupVersionKind) bool {
	if mapper == nil {
		return false
	}
	_, err := mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	return err == nil
}
