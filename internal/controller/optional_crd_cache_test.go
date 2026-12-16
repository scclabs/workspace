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
	"github.com/scclabs/workspace/internal/integration/multus"
	"github.com/scclabs/workspace/pkg/naming"
)

// Regression: when the optional Cilium, Gateway API and Multus MultiNetworkPolicy
// CRDs are not installed (e.g. the documented default / generic-Kubernetes install),
// the manager must still start. The network controller cache options previously
// registered those GVKs unconditionally, so ctrl.NewManager failed with
// `no matches for kind "CiliumNetworkPolicy"` and the controller crash-looped.
//
// envtest in this suite only serves the workspace and Kueue CRDs, so the three
// optional APIs are absent here by construction.
var _ = Describe("Manager cache options without optional CRDs", func() {
	It("discovers which optional kinds are served", func() {
		served, err := OptionalAPIDiscovery(cfg)
		Expect(err).NotTo(HaveOccurred())
		Expect(served(schema.GroupVersionKind{Group: "workspace.scclabs.dev", Version: "v1alpha1", Kind: "Workspace"})).To(BeTrue())
		Expect(served(cilium.NetworkPolicyGVK)).To(BeFalse())
		Expect(served(multus.MultiNetworkPolicyGVK)).To(BeFalse())
		Expect(served(gateway.ReferenceGrantGVK)).To(BeFalse())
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
})
