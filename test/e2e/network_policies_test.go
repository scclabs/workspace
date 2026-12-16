//go:build e2e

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

package e2e

import (
	"context"
	"encoding/json"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	workspacev1alpha1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

var _ = Describe("Network Isolation, Cilium Egress Modes & Proxy Profiles", func() {
	It("transitions across AllowAll, Allowlist (CIDR/FQDN/KubeAPI/Profiles), and DenyAll with proxy injection", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		peerWSName := env.Name("net-peer")
		wsName := env.Name("net-main")

		peerWS := &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: peerWSName},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				Network: &workspacev1alpha1.WorkspaceNetworkSpec{
					IsolateCrossWorkspace: new(true),
					EgressMode:            workspacev1alpha1.EgressModeAllowAll,
				},
			},
		}
		env.CreateWorkspace(ctx, peerWS)
		env.WaitWorkspaceReady(ctx, peerWSName)

		netSpec := &workspacev1alpha1.WorkspaceNetworkSpec{
			IsolateCrossWorkspace:  new(true),
			EgressMode:             workspacev1alpha1.EgressModeAllowAll,
			EgressDenyCIDRs:        []string{"198.51.100.0/24"},
			IngressAllowNamespaces: []string{peerWSName},
			EgressAllowNamespaces:  []string{peerWSName},
		}
		if env.Capabilities.EgressProxyProfile != "" {
			netSpec.EgressProfiles = []string{env.Capabilities.EgressProxyProfile}
			netSpec.InjectProxy = new(true)
		}

		ws := &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: wsName},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				Network:        netSpec,
				Compute: &workspacev1alpha1.WorkspaceComputeSpec{
					InstanceTypePolicy: workspacev1alpha1.InstanceTypePolicyOptional,
					OnDemand:           &workspacev1alpha1.WorkspaceElasticQueueSpec{Enabled: new(true)},
				},
			},
		}
		env.CreateWorkspace(ctx, ws)
		env.WaitWorkspaceReady(ctx, wsName)

		By("verifying AllowAll policy, cross-namespace peer selectors, and egress proxy injection")
		if env.Capabilities.HasCilium {
			Eventually(func(g Gomega) {
				cnp, err := env.Dynamic.Resource(gvrCiliumNP).Namespace(wsName).Get(
					ctx, naming.NamespaceCiliumNetworkPolicyName, metav1.GetOptions{},
				)
				g.Expect(err).NotTo(HaveOccurred())
				raw, err := json.Marshal(cnp.Object["spec"])
				g.Expect(err).NotTo(HaveOccurred())
				specJSON := string(raw)
				g.Expect(specJSON).To(ContainSubstring(peerWSName), "cross-workspace allow namespaces must be rendered")
				// Denied CIDR must be enforced via egressDeny (or carved via toCIDRSet[].except) and never explicitly allowed.
				var cnpSpec struct {
					Egress []struct {
						ToCIDR    []string `json:"toCIDR"`
						ToCIDRSet []struct {
							CIDR   string   `json:"cidr"`
							Except []string `json:"except"`
						} `json:"toCIDRSet"`
					} `json:"egress"`
					EgressDeny []struct {
						ToCIDR    []string `json:"toCIDR"`
						ToCIDRSet []struct {
							CIDR string `json:"cidr"`
						} `json:"toCIDRSet"`
					} `json:"egressDeny"`
				}
				g.Expect(json.Unmarshal(raw, &cnpSpec)).To(Succeed())
				deniedEnforced := false
				for _, rule := range cnpSpec.Egress {
					g.Expect(rule.ToCIDR).NotTo(ContainElement("198.51.100.0/24"), "denied CIDR must not be explicitly allowed")
					for _, cs := range rule.ToCIDRSet {
						for _, ex := range cs.Except {
							if ex == "198.51.100.0/24" {
								deniedEnforced = true
							}
						}
					}
				}
				for _, rule := range cnpSpec.EgressDeny {
					for _, cidr := range rule.ToCIDR {
						if cidr == "198.51.100.0/24" {
							deniedEnforced = true
						}
					}
					for _, cs := range rule.ToCIDRSet {
						if cs.CIDR == "198.51.100.0/24" {
							deniedEnforced = true
						}
					}
				}
				g.Expect(deniedEnforced).To(BeTrue(), "denied CIDR 198.51.100.0/24 must be enforced in Cilium egressDeny or toCIDRSet[].except")
			}, fastTimeout, pollInterval).Should(Succeed())
		} else {
			_, err := env.Kube.NetworkingV1().NetworkPolicies(wsName).Get(ctx, naming.NamespaceNetworkPolicyName, metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred())
		}

		if env.Capabilities.EgressProxyProfile != "" {
			ns, err := env.Kube.CoreV1().Namespaces().Get(ctx, wsName, metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred())
			Expect(ns.Labels[naming.LabelEgressProxyProfile]).To(Equal(env.Capabilities.EgressProxyProfile))

			// Verify PodMutator injects HTTP_PROXY/HTTPS_PROXY/NO_PROXY via Server-Side DryRun.
			dryPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "proxy-check",
					Namespace: wsName,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "app",
						Image: env.SafeImage(),
					}},
				},
			}
			Eventually(func(g Gomega) {
				mutated, err := env.Kube.CoreV1().Pods(wsName).Create(ctx, dryPod, metav1.CreateOptions{
					DryRun: []string{metav1.DryRunAll},
				})
				g.Expect(err).NotTo(HaveOccurred())
				envMap := map[string]string{}
				for _, ev := range mutated.Spec.Containers[0].Env {
					envMap[ev.Name] = ev.Value
				}
				g.Expect(envMap).To(HaveKey("HTTP_PROXY"))
				g.Expect(envMap).To(HaveKey("HTTPS_PROXY"))
				g.Expect(envMap).To(HaveKey("NO_PROXY"))
			}, fastTimeout, pollInterval).Should(Succeed())
		}

		By("switching Workspace to Allowlist mode with CIDRs, domains, allowKubeAPIServer, and domain profile")
		Expect(retryOnConflict(ctx, func() error {
			var cur workspacev1alpha1.Workspace
			if err := env.Client.Get(ctx, types.NamespacedName{Name: wsName}, &cur); err != nil {
				return err
			}
			cur.Spec.Network.EgressMode = workspacev1alpha1.EgressModeAllowlist
			cur.Spec.Network.EgressAllowCIDRs = []string{"203.0.113.0/24"}
			cur.Spec.Network.EgressAllowDomains = []string{"example.com"}
			cur.Spec.Network.AllowKubeAPIServer = new(true)
			cur.Spec.Network.InjectProxy = new(false)
			if env.Capabilities.EgressDomainProfile != "" {
				cur.Spec.Network.EgressProfiles = []string{env.Capabilities.EgressDomainProfile}
			} else {
				cur.Spec.Network.EgressProfiles = nil
			}
			return env.Client.Update(ctx, &cur)
		})).To(Succeed())

		env.WaitWorkspaceReady(ctx, wsName)
		if env.Capabilities.HasCilium {
			Eventually(func(g Gomega) {
				cnp, err := env.Dynamic.Resource(gvrCiliumNP).Namespace(wsName).Get(
					ctx, naming.NamespaceCiliumNetworkPolicyName, metav1.GetOptions{},
				)
				g.Expect(err).NotTo(HaveOccurred())
				raw, err := json.Marshal(cnp.Object["spec"])
				g.Expect(err).NotTo(HaveOccurred())
				specJSON := string(raw)
				g.Expect(specJSON).To(ContainSubstring("203.0.113.0/24"))
				g.Expect(specJSON).To(ContainSubstring("example.com"))
				g.Expect(specJSON).To(ContainSubstring("kube-apiserver"))
				if env.Capabilities.EgressDomainProfile != "" {
					prof := env.Capabilities.PlatformConfig.Network.EgressProfiles[env.Capabilities.EgressDomainProfile]
					if len(prof.Domains) > 0 {
						g.Expect(specJSON).To(ContainSubstring(prof.Domains[0]))
					}
				}
			}, fastTimeout, pollInterval).Should(Succeed())
		}

		By("switching Workspace to DenyAll and confirming allowlists & proxy label are cleared")
		Expect(retryOnConflict(ctx, func() error {
			var cur workspacev1alpha1.Workspace
			if err := env.Client.Get(ctx, types.NamespacedName{Name: wsName}, &cur); err != nil {
				return err
			}
			cur.Spec.Network.EgressMode = workspacev1alpha1.EgressModeDenyAll
			cur.Spec.Network.EgressAllowCIDRs = nil
			cur.Spec.Network.EgressAllowDomains = nil
			cur.Spec.Network.EgressProfiles = nil
			cur.Spec.Network.AllowKubeAPIServer = new(false)
			return env.Client.Update(ctx, &cur)
		})).To(Succeed())

		env.WaitWorkspaceReady(ctx, wsName)
		Eventually(func(g Gomega) {
			ns, err := env.Kube.CoreV1().Namespaces().Get(ctx, wsName, metav1.GetOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(ns.Labels).NotTo(HaveKey(naming.LabelEgressProxyProfile))
			if env.Capabilities.HasCilium {
				cnp, cnpErr := env.Dynamic.Resource(gvrCiliumNP).Namespace(wsName).Get(
					ctx, naming.NamespaceCiliumNetworkPolicyName, metav1.GetOptions{},
				)
				g.Expect(cnpErr).NotTo(HaveOccurred())
				specMap, ok := cnp.Object["spec"].(map[string]any)
				g.Expect(ok).To(BeTrue())
				egressRaw, _ := json.Marshal(specMap["egress"])
				egressDenyRaw, _ := json.Marshal(specMap["egressDeny"])
				g.Expect(string(egressRaw)).NotTo(ContainSubstring("example.com"))
				g.Expect(string(egressRaw)).NotTo(ContainSubstring("203.0.113.0/24"))
				g.Expect(string(egressRaw)).NotTo(ContainSubstring("kube-apiserver"))
				g.Expect(string(egressDenyRaw)).To(ContainSubstring("kube-apiserver"),
					"DenyAll must explicitly deny kube-apiserver in spec.egressDeny")
			}
		}, fastTimeout, pollInterval).Should(Succeed())
	})
})
