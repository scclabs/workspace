// Package multus declares optional Multus MultiNetworkPolicy unstructured API descriptors.
package multus

import (
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const Group = "k8s.cni.cncf.io"

var MultiNetworkPolicyGVK = schema.GroupVersionKind{
	Group: Group, Version: "v1beta1", Kind: "MultiNetworkPolicy",
}

// Installed reports whether k8s.cni.cncf.io/v1beta1 MultiNetworkPolicy is served.
func Installed(mapper meta.RESTMapper) bool {
	if mapper == nil {
		return false
	}
	_, err := mapper.RESTMapping(MultiNetworkPolicyGVK.GroupKind(), MultiNetworkPolicyGVK.Version)
	return err == nil
}
