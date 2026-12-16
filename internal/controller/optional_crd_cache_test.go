/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/scclabs/workspace/internal/integration/cilium"
	"github.com/scclabs/workspace/internal/integration/gateway"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/integration/multus"
	"github.com/scclabs/workspace/pkg/naming"
)

// Regression: when the optional Cilium, Gateway API and Multus MultiNetworkPolicy
// CRDs are not installed (e.g. the documented default / generic-Kubernetes install),
// the manager must still start. The network controller cache options previously
// registered those GVKs unconditionally, so ctrl.NewManager failed with
// `no matches for kind "CiliumNetworkPolicy"` and the controller crash-looped.
//
// envtest CRDs come from config/crd/bases and internal/controller/testdata/crds. They
// include Kueue ClusterQueue, LocalQueue, Cohort, ResourceFlavor and
// WorkloadPriorityClass, but not Kueue Topology or Workload, and none of the Cilium,
// Gateway API or MultiNetworkPolicy kinds. The discovery spec below asserts this
// rather than assuming it.
var _ = Describe("Manager cache options without optional CRDs", func() {
	It("discovers which optional kinds are served", func() {
		served, err := OptionalAPIDiscovery(cfg)
		Expect(err).NotTo(HaveOccurred())
		Expect(served(schema.GroupVersionKind{Group: "workspace.scclabs.dev", Version: "v1alpha1", Kind: "Workspace"})).To(BeTrue())
		Expect(served(cilium.NetworkPolicyGVK)).To(BeFalse())
		Expect(served(multus.MultiNetworkPolicyGVK)).To(BeFalse())
		Expect(served(gateway.ReferenceGrantGVK)).To(BeFalse())
		Expect(served(kueue.ClusterQueueGVK)).To(BeTrue())
		Expect(served(kueue.TopologyGVK)).To(BeFalse())
		Expect(served(kueue.WorkloadGVK)).To(BeFalse())
	})

	// Old behaviour, kept as an executable reproduction: with no predicate every optional
	// kind is registered, and manager creation must fail on the first unmapped one.
	It("fails manager creation when the optional kinds are registered without a discovery predicate", func() {
		opts := BuildManagerCacheOptionsForMode(ManagerCacheOptionsInput{
			Mode: ModeAll,
			EnabledControllers: map[string]bool{
				NameWorkspace: true,
				NameNetwork:   true,
				NameQuota:     true,
				NameSync:      true,
			},
			EnableKueue:       false,
			OptionalAPIServed: nil,
			PlatformNamespace: configNamespace,
			ManagersNamespace: "workspace-managers",
			AccountsNamespace: naming.AccountsNamespace,
		})

		_, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme:  scheme.Scheme,
			Metrics: metricsserver.Options{BindAddress: "0"},
			Cache:   opts,
		})
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("no matches for"))
	})

	It("starts a manager when Cilium, Gateway API and MultiNetworkPolicy CRDs are absent", func() {
		served, err := OptionalAPIDiscovery(cfg)
		Expect(err).NotTo(HaveOccurred())
		opts := BuildManagerCacheOptionsForMode(ManagerCacheOptionsInput{
			Mode: ModeAll,
			EnabledControllers: map[string]bool{
				NameWorkspace: true,
				NameNetwork:   true,
				NameQuota:     true,
				NameSync:      true,
			},
			EnableKueue:       false,
			OptionalAPIServed: served,
			PlatformNamespace: configNamespace,
			ManagersNamespace: "workspace-managers",
			AccountsNamespace: naming.AccountsNamespace,
		})

		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme:  scheme.Scheme,
			Metrics: metricsserver.Options{BindAddress: "0"},
			Cache:   opts,
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(mgr).NotTo(BeNil())
	})

	// Partial Kueue: ClusterQueue is served but Topology and Workload are not. Requesting
	// Kueue must not crash startup; Kueue is treated as absent as a whole.
	It("starts a manager when ClusterQueue is served but Kueue Topology and Workload are not", func() {
		served, err := OptionalAPIDiscovery(cfg)
		Expect(err).NotTo(HaveOccurred())
		Expect(served(kueue.ClusterQueueGVK)).To(BeTrue())
		Expect(served(kueue.TopologyGVK)).To(BeFalse())

		opts := BuildManagerCacheOptionsForMode(ManagerCacheOptionsInput{
			Mode: ModeAll,
			EnabledControllers: map[string]bool{
				NameWorkspace: true,
				NameNetwork:   true,
				NameQuota:     true,
				NameSync:      true,
				NameQueue:     true,
			},
			EnableKueue:       true,
			OptionalAPIServed: served,
			PlatformNamespace: configNamespace,
			ManagersNamespace: "workspace-managers",
			AccountsNamespace: naming.AccountsNamespace,
		})

		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme:  scheme.Scheme,
			Metrics: metricsserver.Options{BindAddress: "0"},
			Cache:   opts,
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(mgr).NotTo(BeNil())
	})

	// Core Kueue present without optional Topology/WorkloadPriorityClass: core Kueue
	// informers (LocalQueue, ClusterQueue, Cohort, ResourceFlavor) ARE registered while
	// missing optional Kueue CRDs are skipped individually without disabling Kueue.
	It("registers core Kueue informers while skipping unserved optional Topology and WorkloadPriorityClass", func() {
		served := func(gvk schema.GroupVersionKind) bool {
			return gvk != kueue.TopologyGVK && gvk != kueue.WorkloadPriorityClassGVK
		}
		Expect(KueueServed(served)).To(BeTrue())
		opts := BuildManagerCacheOptionsForMode(ManagerCacheOptionsInput{
			Mode: ModeAll,
			EnabledControllers: map[string]bool{
				NameWorkspace: true,
				NameQueue:     true,
			},
			EnableKueue:       true,
			OptionalAPIServed: served,
			PlatformNamespace: configNamespace,
			ManagersNamespace: "workspace-managers",
			AccountsNamespace: naming.AccountsNamespace,
		})
		for _, gvk := range []schema.GroupVersionKind{
			kueue.LocalQueueGVK,
			kueue.ClusterQueueGVK,
			kueue.CohortGVK,
			kueue.ResourceFlavorGVK,
			kueue.WorkloadGVK,
		} {
			Expect(opts.ByObject).To(HaveKey(unstructuredCacheKey(gvk)), "kind %s", gvk.Kind)
		}
		for _, gvk := range []schema.GroupVersionKind{
			kueue.TopologyGVK,
			kueue.WorkloadPriorityClassGVK,
		} {
			Expect(opts.ByObject).NotTo(HaveKey(unstructuredCacheKey(gvk)), "kind %s", gvk.Kind)
		}
	})

	// Missing core Kueue CRD (e.g. ResourceFlavor or Cohort): no Kueue informer of any
	// kind is registered.
	It("registers no Kueue informer when any core Kueue kind is not served", func() {
		served := func(gvk schema.GroupVersionKind) bool {
			return gvk != kueue.ResourceFlavorGVK
		}
		Expect(KueueServed(served)).To(BeFalse())
		opts := BuildManagerCacheOptionsForMode(ManagerCacheOptionsInput{
			Mode: ModeAll,
			EnabledControllers: map[string]bool{
				NameWorkspace: true,
				NameQueue:     true,
			},
			EnableKueue:       true,
			OptionalAPIServed: served,
			PlatformNamespace: configNamespace,
			ManagersNamespace: "workspace-managers",
			AccountsNamespace: naming.AccountsNamespace,
		})
		for _, gvk := range []schema.GroupVersionKind{
			kueue.LocalQueueGVK,
			kueue.ClusterQueueGVK,
			kueue.CohortGVK,
			kueue.ResourceFlavorGVK,
			kueue.TopologyGVK,
			kueue.WorkloadPriorityClassGVK,
			kueue.WorkloadGVK,
		} {
			Expect(opts.ByObject).NotTo(HaveKey(unstructuredCacheKey(gvk)), "kind %s", gvk.Kind)
		}
	})
})
