// Package kf names the Kueue and Cilium APIs the workspace operator interacts
// with using unstructured objects so they remain optional dependencies.
package kf

import (
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	// KueueGroup is the Kueue API group.
	KueueGroup = "kueue.x-k8s.io"
	// KueueVersionV1Beta2 is the preferred Kueue API version.
	KueueVersionV1Beta2 = "v1beta2"
	// KueueVersionV1Beta1 is the legacy Kueue API version fallback.
	KueueVersionV1Beta1 = "v1beta1"
	// CiliumGroup is the Cilium CNI API group.
	CiliumGroup = "cilium.io"
)

var (
	KueueGroupVersion      = schema.GroupVersion{Group: KueueGroup, Version: KueueVersionV1Beta2}
	LocalQueueGVK          = KueueGroupVersion.WithKind("LocalQueue")
	ClusterQueueGVK        = KueueGroupVersion.WithKind("ClusterQueue")
	ResourceFlavorGVK      = KueueGroupVersion.WithKind("ResourceFlavor")
	CohortGVK              = KueueGroupVersion.WithKind("Cohort")
	CiliumNetworkPolicyGVK = schema.GroupVersionKind{Group: CiliumGroup, Version: "v2", Kind: "CiliumNetworkPolicy"}
)

// KueueVersions holds the cluster-supported Kueue GVKs (v1beta2 preferred, v1beta1 fallback).
type KueueVersions struct {
	Version        string
	ResourceFlavor schema.GroupVersionKind
	ClusterQueue   schema.GroupVersionKind
	LocalQueue     schema.GroupVersionKind
	Cohort         schema.GroupVersionKind
	HasCohort      bool
}

// ResolveKueueVersions selects the newest Kueue API version served by mapper.
func ResolveKueueVersions(mapper meta.RESTMapper) (KueueVersions, bool) {
	if mapper == nil {
		return KueueVersions{}, false
	}
	for _, ver := range []string{KueueVersionV1Beta2, KueueVersionV1Beta1} {
		gv := schema.GroupVersion{Group: KueueGroup, Version: ver}
		kv := KueueVersions{
			Version:        ver,
			ResourceFlavor: gv.WithKind("ResourceFlavor"),
			ClusterQueue:   gv.WithKind("ClusterQueue"),
			LocalQueue:     gv.WithKind("LocalQueue"),
			Cohort:         gv.WithKind("Cohort"),
		}
		if gvkServed(mapper, kv.ResourceFlavor) && gvkServed(mapper, kv.ClusterQueue) && gvkServed(mapper, kv.LocalQueue) {
			if gvkServed(mapper, kv.Cohort) {
				kv.HasCohort = true
			} else if ver == KueueVersionV1Beta2 {
				v1a1 := schema.GroupVersionKind{Group: KueueGroup, Version: "v1alpha1", Kind: "Cohort"}
				if gvkServed(mapper, v1a1) {
					kv.Cohort = v1a1
					kv.HasCohort = true
				}
			}
			return kv, true
		}
	}
	return KueueVersions{}, false
}

// CiliumInstalled reports whether cilium.io/v2 CiliumNetworkPolicy is served.
func CiliumInstalled(mapper meta.RESTMapper) bool {
	return gvkServed(mapper, CiliumNetworkPolicyGVK)
}

func gvkServed(mapper meta.RESTMapper, gvk schema.GroupVersionKind) bool {
	if mapper == nil {
		return false
	}
	_, err := mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	return err == nil
}
