// Package kf names the Kubeflow, Kueue and Cilium APIs the Workspace controller
// interacts with using unstructured objects so they remain optional dependencies.
package kf

import (
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	// Group of the Kubeflow Trainer v2 API.
	Group = "trainer.kubeflow.org"
	// KueueGroup is the Kueue API group.
	KueueGroup = "kueue.x-k8s.io"
	// KueueVersionV1Beta2 is the preferred Kueue API version.
	KueueVersionV1Beta2 = "v1beta2"
	// CiliumGroup is the Cilium CNI API group.
	CiliumGroup = "cilium.io"
)

var (
	KueueGroupVersion        = schema.GroupVersion{Group: KueueGroup, Version: KueueVersionV1Beta2}
	LocalQueueGVK            = KueueGroupVersion.WithKind("LocalQueue")
	ClusterQueueGVK          = KueueGroupVersion.WithKind("ClusterQueue")
	ResourceFlavorGVK        = KueueGroupVersion.WithKind("ResourceFlavor")
	WorkloadPriorityClassGVK = KueueGroupVersion.WithKind("WorkloadPriorityClass")
	CiliumNetworkPolicyGVK   = schema.GroupVersionKind{Group: CiliumGroup, Version: "v2", Kind: "CiliumNetworkPolicy"}
)

// KueueVersions holds the cluster-supported Kueue GVKs (v1beta2 preferred, v1beta1 fallback).
type KueueVersions struct {
	Version               string
	ResourceFlavor        schema.GroupVersionKind
	ClusterQueue          schema.GroupVersionKind
	LocalQueue            schema.GroupVersionKind
	Cohort                schema.GroupVersionKind
	WorkloadPriorityClass schema.GroupVersionKind
	HasCohort             bool
	HasPriorityClass      bool
}

// ResolveKueueVersions selects the newest Kueue API version served by mapper.
func ResolveKueueVersions(mapper meta.RESTMapper) (KueueVersions, bool) {
	if mapper == nil {
		return KueueVersions{}, false
	}
	for _, ver := range []string{KueueVersionV1Beta2, "v1beta1"} {
		gv := schema.GroupVersion{Group: KueueGroup, Version: ver}
		kv := KueueVersions{
			Version:               ver,
			ResourceFlavor:        gv.WithKind("ResourceFlavor"),
			ClusterQueue:          gv.WithKind("ClusterQueue"),
			LocalQueue:            gv.WithKind("LocalQueue"),
			Cohort:                gv.WithKind("Cohort"),
			WorkloadPriorityClass: gv.WithKind("WorkloadPriorityClass"),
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
			kv.HasPriorityClass = gvkServed(mapper, kv.WorkloadPriorityClass)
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

// PriorityClass defines a standard Kueue WorkloadPriorityClass provisioned by the operator.
type PriorityClass struct {
	Name        string
	Value       int32
	Description string
}

// StandardPriorityClasses lists the four workload priority tiers aligned with
// online inference, interactive dev sandboxes, batch training and preemptible spot.
var StandardPriorityClasses = []PriorityClass{
	{Name: "workspace-inference", Value: 1000, Description: "Non-preemptible online inference services"},
	{Name: "workspace-interactive", Value: 750, Description: "Interactive development sandboxes"},
	{Name: "workspace-training", Value: 500, Description: "Guaranteed training and batch jobs"},
	{Name: "workspace-spot", Value: 100, Description: "Preemptible spot workloads borrowing idle capacity"},
}
