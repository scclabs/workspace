// Package cilium declares optional Cilium CNI unstructured API descriptors.
package cilium

import (
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const Group = "cilium.io"

var NetworkPolicyGVK = schema.GroupVersionKind{Group: Group, Version: "v2", Kind: "CiliumNetworkPolicy"}

// Installed reports whether cilium.io/v2 CiliumNetworkPolicy is served.
func Installed(mapper meta.RESTMapper) bool {
	if mapper == nil {
		return false
	}
	_, err := mapper.RESTMapping(NetworkPolicyGVK.GroupKind(), NetworkPolicyGVK.Version)
	return err == nil
}
