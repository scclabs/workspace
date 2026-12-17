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
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

// Network isolation downgrade guard (F3): a Tier 1 platform manager holds cluster-wide write
// access to Workspaces but must not be able to silently lift east-west isolation on an existing
// Workspace -- they may tighten isolation, never release it. Lifting stays a cluster-administrator
// decision, mirroring spec.enforceSecurityPolicy.
var _ = Describe("Network isolation downgrade guard (F3)", Ordered, func() {
	const (
		downgradeRelease = "vapnet"
		tier1User        = "system:serviceaccount:workspace-managers:wsn-net-ops"
		tier1Group       = "vapnet-tier1-writers"
		isolatedWS       = "vapnet-ws-isolated"
		openWS           = "vapnet-ws-open"
		adminWS          = "vapnet-ws-admin-lift"
		probeWS          = "vapnet-probe"
	)

	var (
		appliedVAPs []*unstructured.Unstructured
		tier1Cli    client.Client
	)

	BeforeAll(func() {
		appliedVAPs = renderChartVAPsForRelease(downgradeRelease)
		Expect(appliedVAPs).NotTo(BeEmpty())

		// Policies must exist before bindings so the API server never evaluates a binding
		// whose policy is missing (failurePolicy=Fail would then deny unrelated requests).
		for _, kind := range []string{"ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"} {
			for _, u := range appliedVAPs {
				if u.GetKind() != kind {
					continue
				}
				obj := u.DeepCopy()
				Expect(k8sClient.Create(ctx, obj)).To(Succeed(), "create %s/%s", obj.GetKind(), obj.GetName())
			}
		}
		DeferCleanup(func() {
			for _, u := range slices.Backward(appliedVAPs) {
				obj := u.DeepCopy()
				_ = client.IgnoreNotFound(k8sClient.Delete(ctx, obj))
			}
		})

		// Tier 1 platform manager: Workspace write access, no cluster-admin group.
		tier1Role := &rbacv1.ClusterRole{
			ObjectMeta: metav1.ObjectMeta{Name: tier1Group},
			Rules: []rbacv1.PolicyRule{
				{APIGroups: []string{"workspace.scclabs.dev"}, Resources: []string{"workspaces"}, Verbs: []string{"get", "create", "update"}},
			},
		}
		tier1CRB := &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: tier1Group},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: tier1Role.Name},
			Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "Group", Name: tier1Group}},
		}
		Expect(k8sClient.Create(ctx, tier1Role)).To(Succeed())
		Expect(k8sClient.Create(ctx, tier1CRB)).To(Succeed())
		DeferCleanup(func() {
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, tier1CRB))
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, tier1Role))
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: isolatedWS}}))
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: openWS}}))
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: adminWS}}))
		})

		tier1Cli = clientAsUserWithGroups(tier1User, []string{tier1Group, "system:serviceaccounts", "system:authenticated"})

		// Wait until kube-apiserver serves this release's adopt-scope-policy. The probe forges the
		// template-applied annotation, so it is denied by the policy's template rule, not by the
		// isolation rule below: it proves the rendered policy and binding are live and evaluating.
		// The isolation ratchet itself is proven by the deny specs further down.
		Eventually(func() bool {
			probe := &v1.Workspace{
				ObjectMeta: metav1.ObjectMeta{
					Name:        probeWS,
					Annotations: map[string]string{naming.AnnotationTemplateApplied: "forged"},
				},
			}
			err := tier1Cli.Create(ctx, probe, client.DryRunAll)
			return apierrors.IsForbidden(err) && strings.Contains(err.Error(), downgradeRelease+"-workspace-adopt-scope-policy")
		}, 15*time.Second, 200*time.Millisecond).Should(BeTrue())

		// An isolating Workspace: explicit spec.network with isolateCrossWorkspace left unset.
		Expect(k8sClient.Create(ctx, &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: isolatedWS},
			Spec:       v1.WorkspaceSpec{Network: &v1.WorkspaceNetworkSpec{}},
		})).To(Succeed())

		// A Workspace that already opted out explicitly -- the documented tenant escape hatch.
		Expect(k8sClient.Create(ctx, &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: openWS},
			Spec: v1.WorkspaceSpec{
				Network: &v1.WorkspaceNetworkSpec{IsolateCrossWorkspace: ptr.To(false)},
			},
		})).To(Succeed())
	})

	It("denies a Tier 1 manager flipping an isolating Workspace to isolateCrossWorkspace=false", func() {
		Eventually(func(g Gomega) {
			var live v1.Workspace
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: isolatedWS}, &live)).To(Succeed())
			g.Expect(live.Spec.Network).NotTo(BeNil())
			live.Spec.Network.IsolateCrossWorkspace = ptr.To(false)
			updateErr := tier1Cli.Update(ctx, &live)
			g.Expect(updateErr).To(Satisfy(apierrors.IsForbidden),
				"Tier 1 must be forbidden from lifting east-west isolation on an existing Workspace")
			g.Expect(updateErr.Error()).To(ContainSubstring("spec.network.isolateCrossWorkspace"))
		}, 10*time.Second, 100*time.Millisecond).Should(Succeed())

		// The denied write must not have landed: the Workspace still isolates.
		var live v1.Workspace
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: isolatedWS}, &live)).To(Succeed())
		Expect(live.EffectiveNetwork().IsolatesCrossWorkspace()).To(BeTrue(),
			"a denied downgrade must leave the Workspace isolating")
	})

	It("denies a Tier 1 manager flipping an omitted spec.network to an explicit opt-out", func() {
		const omittedWS = "vapnet-ws-omitted"
		Expect(k8sClient.Create(ctx, &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: omittedWS},
			Spec:       v1.WorkspaceSpec{},
		})).To(Succeed())
		DeferCleanup(func() {
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: omittedWS}}))
		})

		Eventually(func(g Gomega) {
			var live v1.Workspace
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: omittedWS}, &live)).To(Succeed())
			// An omitted spec.network projects the platform-default isolation, so writing an
			// explicit opt-out is a downgrade, not a no-op.
			live.Spec.Network = &v1.WorkspaceNetworkSpec{IsolateCrossWorkspace: ptr.To(false)}
			updateErr := tier1Cli.Update(ctx, &live)
			g.Expect(updateErr).To(Satisfy(apierrors.IsForbidden),
				"an omitted spec.network must not be quietly converted into an explicit opt-out")
			g.Expect(updateErr.Error()).To(ContainSubstring("spec.network.isolateCrossWorkspace"))
		}, 10*time.Second, 100*time.Millisecond).Should(Succeed())
	})

	It("allows a Tier 1 manager to tighten an opted-out Workspace to isolateCrossWorkspace=true", func() {
		Eventually(func(g Gomega) {
			var live v1.Workspace
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: openWS}, &live)).To(Succeed())
			live.Spec.Network.IsolateCrossWorkspace = ptr.To(true)
			g.Expect(tier1Cli.Update(ctx, &live)).To(Succeed(),
				"tightening isolation must stay available to a Tier 1 manager")
		}, 10*time.Second, 100*time.Millisecond).Should(Succeed())

		var live v1.Workspace
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: openWS}, &live)).To(Succeed())
		Expect(live.Spec.Network).NotTo(BeNil())
		Expect(live.Spec.Network.IsolateCrossWorkspace).NotTo(BeNil())
		Expect(*live.Spec.Network.IsolateCrossWorkspace).To(BeTrue(),
			"a permitted tightening must actually land")
	})

	It("allows a Tier 1 manager to update an isolating Workspace without touching the isolation flag", func() {
		Eventually(func(g Gomega) {
			var live v1.Workspace
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: isolatedWS}, &live)).To(Succeed())
			if live.Labels == nil {
				live.Labels = map[string]string{}
			}
			live.Labels["vapnet.example.com/touched"] = "true"
			g.Expect(tier1Cli.Update(ctx, &live)).To(Succeed(),
				"the ratchet must not block ordinary management writes that keep the Workspace isolating")
		}, 10*time.Second, 100*time.Millisecond).Should(Succeed())

		var live v1.Workspace
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: isolatedWS}, &live)).To(Succeed())
		Expect(live.Labels).To(HaveKey("vapnet.example.com/touched"))
		Expect(live.EffectiveNetwork().IsolatesCrossWorkspace()).To(BeTrue())
	})

	It("allows a Tier 1 manager to create a new Workspace that explicitly opts out", func() {
		optOut := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: "vapnet-ws-optout-new"},
			Spec: v1.WorkspaceSpec{
				Network: &v1.WorkspaceNetworkSpec{IsolateCrossWorkspace: ptr.To(false)},
			},
		}
		Expect(tier1Cli.Create(ctx, optOut, client.DryRunAll)).To(Succeed(),
			"the documented per-Workspace opt-out must remain available on CREATE")
	})

	It("allows a cluster administrator to lift isolation", func() {
		adminLifted := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: adminWS},
			Spec:       v1.WorkspaceSpec{Network: &v1.WorkspaceNetworkSpec{}},
		}
		Expect(k8sClient.Create(ctx, adminLifted)).To(Succeed())

		Eventually(func(g Gomega) {
			var live v1.Workspace
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: adminWS}, &live)).To(Succeed())
			live.Spec.Network.IsolateCrossWorkspace = ptr.To(false)
			g.Expect(k8sClient.Update(ctx, &live)).To(Succeed(),
				"a cluster administrator keeps the final say on isolation")
		}, 10*time.Second, 100*time.Millisecond).Should(Succeed())

		var live v1.Workspace
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: adminWS}, &live)).To(Succeed())
		Expect(live.EffectiveNetwork().IsolatesCrossWorkspace()).To(BeFalse())
	})
})
