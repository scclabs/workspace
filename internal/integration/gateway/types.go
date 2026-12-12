// Package gateway declares optional Kubernetes Gateway API unstructured descriptors.
package gateway

import (
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const Group = "gateway.networking.k8s.io"

var (
	ReferenceGrantGVK = schema.GroupVersionKind{Group: Group, Version: "v1beta1", Kind: "ReferenceGrant"}
	HTTPRouteGVK      = schema.GroupVersionKind{Group: Group, Version: "v1", Kind: "HTTPRoute"}
	GRPCRouteGVK      = schema.GroupVersionKind{Group: Group, Version: "v1", Kind: "GRPCRoute"}
)

// Installed reports whether the Gateway API v1beta1 ReferenceGrant API is served.
func Installed(mapper meta.RESTMapper) bool {
	if mapper == nil {
		return false
	}
	_, err := mapper.RESTMapping(ReferenceGrantGVK.GroupKind(), ReferenceGrantGVK.Version)
	return err == nil
}
