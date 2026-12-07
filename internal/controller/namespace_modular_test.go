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
	"fmt"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

var _ = Describe("Modular Namespace Controllers", func() {
	const (
		timeout  = 15 * time.Second
		interval = 150 * time.Millisecond
	)

	It("reconciles NamespaceNetwork and NamespaceQuota on an existing Namespace with clean teardown (AC-1)", func() {
		const nsName = "mod-standalone-a"

		// Creating NamespaceNetwork before Namespace exists reports NamespaceNotFound.
		nn := &v1.NamespaceNetwork{
			ObjectMeta: metav1.ObjectMeta{Name: nsName},
			Spec: v1.NamespaceNetworkSpec{
				WorkspaceNetworkSpec: v1.WorkspaceNetworkSpec{
					EgressMode:             v1.EgressModeAllowlist,
					EgressAllowCIDRs:       []string{"10.20.0.0/16"},
					IngressAllowNamespaces: []string{"monitoring"},
				},
			},
		}
		Expect(k8sClient.Create(ctx, nn)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, nn)) })

		Eventually(func(g Gomega) {
			cur := &v1.NamespaceNetwork{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			cond := meta.FindStatusCondition(cur.Status.Conditions, v1.ConditionReady)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(cond.Reason).To(Equal(reasonNamespaceNotFound))
		}, timeout, interval).Should(Succeed())

		// Create existing Namespace with custom PSA label and default SA automount=true.
		Expect(k8sClient.Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   nsName,
				Labels: map[string]string{"pod-security.kubernetes.io/enforce": "privileged", "team": "custom"},
			},
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1.ServiceAccount{
			ObjectMeta:                   metav1.ObjectMeta{Name: "default", Namespace: nsName},
			AutomountServiceAccountToken: new(true),
		})).To(Succeed())

		// NamespaceNetwork converges once Namespace appears, without touching PSA or default SA.
		Eventually(func(g Gomega) {
			cur := &v1.NamespaceNetwork{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(cur.Status.Conditions, v1.ConditionReady)).To(BeTrue())

			np := &networkingv1.NetworkPolicy{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: naming.NamespaceNetworkPolicyName}, np)).To(Succeed())
			g.Expect(np.Labels[naming.LabelOwnerKind]).To(Equal(naming.OwnerKindNamespaceNetwork))
			g.Expect(fmt.Sprint(np.Spec.Ingress)).To(ContainSubstring("monitoring"))

			ns := &corev1.Namespace{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, ns)).To(Succeed())
			g.Expect(ns.Labels[naming.LabelNetworkIsolated]).To(Equal(valueTrue))
			g.Expect(ns.Labels["pod-security.kubernetes.io/enforce"]).To(Equal("privileged"))
			g.Expect(ns.Labels).NotTo(HaveKey(naming.LabelSecurityPolicy))
			g.Expect(ns.Labels).NotTo(HaveKey(naming.LabelWebhookMutate))

			sa := &corev1.ServiceAccount{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: "default"}, sa)).To(Succeed())
			g.Expect(sa.AutomountServiceAccountToken).To(Equal(new(true)))
		}, timeout, interval).Should(Succeed())

		// Tighten-only check: setting isolateCrossWorkspace=false omits PolicyTypeIngress (no allow-all ingress).
		Eventually(func(g Gomega) {
			cur := &v1.NamespaceNetwork{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			cur.Spec.IsolateCrossWorkspace = new(false)
			g.Expect(k8sClient.Update(ctx, cur)).To(Succeed())
		}, timeout, interval).Should(Succeed())

		Eventually(func(g Gomega) {
			np := &networkingv1.NetworkPolicy{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: naming.NamespaceNetworkPolicyName}, np)).To(Succeed())
			g.Expect(np.Spec.PolicyTypes).NotTo(ContainElement(networkingv1.PolicyTypeIngress))
			g.Expect(np.Spec.PolicyTypes).To(ContainElement(networkingv1.PolicyTypeEgress))

			ns := &corev1.Namespace{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, ns)).To(Succeed())
			g.Expect(ns.Labels).NotTo(HaveKey(naming.LabelNetworkIsolated))
		}, timeout, interval).Should(Succeed())

		// Attach NamespaceQuota with StorageClass allowlist.
		scFast := &storagev1.StorageClass{
			ObjectMeta:  metav1.ObjectMeta{Name: "mod-sc-fast"},
			Provisioner: "example.com/fast",
		}
		scSlow := &storagev1.StorageClass{
			ObjectMeta:  metav1.ObjectMeta{Name: "mod-sc-slow"},
			Provisioner: "example.com/slow",
		}
		Expect(k8sClient.Create(ctx, scFast)).To(Succeed())
		Expect(k8sClient.Create(ctx, scSlow)).To(Succeed())
		DeferCleanup(func() {
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, scFast))
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, scSlow))
		})

		nq := &v1.NamespaceQuota{
			ObjectMeta: metav1.ObjectMeta{Name: nsName},
			Spec: v1.NamespaceQuotaSpec{
				StoragePools: []string{"mod-sc-fast"},
				Quota: v1.WorkspaceQuota{
					MaxPods:   32,
					MaxCPU:    new(resource.MustParse("16")),
					MaxMemory: new(resource.MustParse("64Gi")),
					MaxGPUs:   new(int32(4)),
				},
			},
		}
		Expect(k8sClient.Create(ctx, nq)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, nq)) })

		Eventually(func(g Gomega) {
			cur := &v1.NamespaceQuota{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(cur.Status.Conditions, v1.ConditionReady)).To(BeTrue())

			rq := &corev1.ResourceQuota{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: naming.NamespaceResourceQuotaName}, rq)).To(Succeed())
			g.Expect(rq.Spec.Hard[corev1.ResourcePods]).To(Equal(resource.MustParse("32")))
			g.Expect(rq.Spec.Hard[corev1.ResourceName("mod-sc-slow.storageclass.storage.k8s.io/persistentvolumeclaims")]).
				To(Equal(resource.MustParse("0")))
		}, timeout, interval).Should(Succeed())

		// Deleting both CRs cleans up policies/quotas and keeps the Namespace intact.
		Expect(k8sClient.Delete(ctx, nn)).To(Succeed())
		Expect(k8sClient.Delete(ctx, nq)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, &v1.NamespaceNetwork{}))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, &v1.NamespaceQuota{}))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: naming.NamespaceNetworkPolicyName}, &networkingv1.NetworkPolicy{}))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: naming.NamespaceResourceQuotaName}, &corev1.ResourceQuota{}))).To(BeTrue())
			ns := &corev1.Namespace{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, ns)).To(Succeed())
			g.Expect(ns.DeletionTimestamp.IsZero()).To(BeTrue())
		}, timeout, interval).Should(Succeed())
	})

	It("rejects reserved namespaces with ReservedNamespace and writes no objects (AC-2)", func() {
		nn := &v1.NamespaceNetwork{ObjectMeta: metav1.ObjectMeta{Name: "kube-system"}}
		nq := &v1.NamespaceQuota{ObjectMeta: metav1.ObjectMeta{Name: "default"}, Spec: v1.NamespaceQuotaSpec{Suspend: true}}
		na := &v1.NamespaceAccess{
			ObjectMeta: metav1.ObjectMeta{Name: configNamespace},
			Spec:       v1.NamespaceAccessSpec{Subjects: []v1.NamespaceAccessSubject{{Name: "alice", Role: "runner"}}},
		}
		Expect(k8sClient.Create(ctx, nn)).To(Succeed())
		Expect(k8sClient.Create(ctx, nq)).To(Succeed())
		Expect(k8sClient.Create(ctx, na)).To(Succeed())
		DeferCleanup(func() {
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, nn))
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, nq))
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, na))
		})

		Eventually(func(g Gomega) {
			cNN := &v1.NamespaceNetwork{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "kube-system"}, cNN)).To(Succeed())
			condNN := meta.FindStatusCondition(cNN.Status.Conditions, v1.ConditionReady)
			g.Expect(condNN).NotTo(BeNil())
			g.Expect(condNN.Reason).To(Equal(reasonReservedNamespace))

			cNQ := &v1.NamespaceQuota{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "default"}, cNQ)).To(Succeed())
			condNQ := meta.FindStatusCondition(cNQ.Status.Conditions, v1.ConditionReady)
			g.Expect(condNQ).NotTo(BeNil())
			g.Expect(condNQ.Reason).To(Equal(reasonReservedNamespace))

			cNA := &v1.NamespaceAccess{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: configNamespace}, cNA)).To(Succeed())
			condNA := meta.FindStatusCondition(cNA.Status.Conditions, v1.ConditionReady)
			g.Expect(condNA).NotTo(BeNil())
			g.Expect(condNA.Reason).To(Equal(reasonReservedNamespace))
		}, timeout, interval).Should(Succeed())

		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{
			Namespace: "kube-system", Name: naming.NamespaceNetworkPolicyName,
		}, &networkingv1.NetworkPolicy{}))).To(BeTrue())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{
			Namespace: "default", Name: naming.NamespaceResourceQuotaName,
		}, &corev1.ResourceQuota{}))).To(BeTrue())
	})

	It("enforces access-enabled gate, manages wsn-* lifecycle, UID rotation, delegation, and coexists with wsa-* (AC-3)", func() {
		const nsName = "mod-access-ns"
		Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}})).To(Succeed())

		// Pre-existing wsa-* account created by kubectl-ws must never be touched by NamespaceAccess.
		legacyWSA := &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:      naming.TenantServiceAccountName(nsName, "legacy"),
				Namespace: naming.AccountsNamespace,
				Labels: map[string]string{
					naming.LabelManagedBy:    naming.ManagedBy,
					naming.LabelIdentityTier: naming.IdentityTierTenant,
					naming.LabelWorkspace:    nsName,
				},
			},
		}
		Expect(k8sClient.Create(ctx, legacyWSA)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, legacyWSA)) })

		na := &v1.NamespaceAccess{
			ObjectMeta: metav1.ObjectMeta{Name: nsName},
			Spec: v1.NamespaceAccessSpec{
				Subjects: []v1.NamespaceAccessSubject{
					{Name: "alice", Role: naming.AccessRoleRunner},
					{Name: "bob", Role: naming.AccessRoleAdmin},
				},
				DelegateIssuance: true,
			},
		}
		Expect(k8sClient.Create(ctx, na)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, na)) })

		// Without access-enabled=true label, NamespaceAccess reports AccessNotEnabled and writes nothing.
		aliceSAName := naming.NamespaceAccountName(nsName, "alice")
		bobSAName := naming.NamespaceAccountName(nsName, "bob")
		Eventually(func(g Gomega) {
			cur := &v1.NamespaceAccess{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			cond := meta.FindStatusCondition(cur.Status.Conditions, v1.ConditionReady)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(cond.Reason).To(Equal(reasonAccessNotEnabled))
		}, timeout, interval).Should(Succeed())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: aliceSAName}, &corev1.ServiceAccount{}))).To(BeTrue())

		// Label Namespace access-enabled=true -> accounts, RoleBindings, and delegated issuer Role converge.
		ns := &corev1.Namespace{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, ns)).To(Succeed())
		origNS := ns.DeepCopy()
		ns.Labels = map[string]string{naming.LabelAccessEnabled: valueTrue}
		Expect(k8sClient.Patch(ctx, ns, client.MergeFrom(origNS))).To(Succeed())

		var initialAliceUID types.UID
		Eventually(func(g Gomega) {
			cur := &v1.NamespaceAccess{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(cur.Status.Conditions, v1.ConditionReady)).To(BeTrue())
			g.Expect(cur.Status.Accounts).To(HaveLen(2))

			aliceSA := &corev1.ServiceAccount{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: aliceSAName}, aliceSA)).To(Succeed())
			initialAliceUID = aliceSA.UID

			aliceRB := &rbacv1.RoleBinding{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: naming.TenantRoleBindingName(aliceSAName)}, aliceRB)).To(Succeed())
			g.Expect(aliceRB.RoleRef.Name).To(Equal(naming.ClusterRoleExternalRunner))

			issuerRole := &rbacv1.Role{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: naming.NamespaceIssuerRoleName(nsName)}, issuerRole)).To(Succeed())
			g.Expect(issuerRole.Rules).To(HaveLen(1))
			g.Expect(issuerRole.Rules[0].ResourceNames).To(ConsistOf(aliceSAName, bobSAName))
		}, timeout, interval).Should(Succeed())

		// Suspend alice while bob remains an active admin -> delegated issuer Role persists with alice excluded.
		Eventually(func(g Gomega) {
			cur := &v1.NamespaceAccess{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			cur.Spec.Subjects = []v1.NamespaceAccessSubject{
				{Name: "alice", Role: naming.AccessRoleRunner, Suspended: true, RevokeNonce: 1},
				{Name: "bob", Role: naming.AccessRoleAdmin},
			}
			g.Expect(k8sClient.Update(ctx, cur)).To(Succeed())
		}, timeout, interval).Should(Succeed())

		Eventually(func(g Gomega) {
			cur := &v1.NamespaceAccess{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(cur.Status.Conditions, v1.ConditionReady)).To(BeTrue())

			aliceSA := &corev1.ServiceAccount{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: aliceSAName}, aliceSA)).To(Succeed())
			g.Expect(aliceSA.UID).NotTo(Equal(initialAliceUID))
			g.Expect(aliceSA.Annotations[naming.AnnotationRevocationGeneration]).To(Equal("1"))

			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{
				Namespace: nsName, Name: naming.TenantRoleBindingName(aliceSAName),
			}, &rbacv1.RoleBinding{}))).To(BeTrue())

			issuerRole := &rbacv1.Role{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: naming.NamespaceIssuerRoleName(nsName)}, issuerRole)).To(Succeed())
			g.Expect(issuerRole.Rules).To(HaveLen(1))
			g.Expect(issuerRole.Rules[0].ResourceNames).To(ConsistOf(bobSAName))
		}, timeout, interval).Should(Succeed())

		// Change bob role to view (removing last delegated admin issuer) and keep alice suspended.
		Eventually(func(g Gomega) {
			cur := &v1.NamespaceAccess{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			cur.Spec.Subjects = []v1.NamespaceAccessSubject{
				{Name: "alice", Role: naming.AccessRoleRunner, Suspended: true, RevokeNonce: 1},
				{Name: "bob", Role: naming.AccessRoleView},
			}
			g.Expect(k8sClient.Update(ctx, cur)).To(Succeed())
		}, timeout, interval).Should(Succeed())

		Eventually(func(g Gomega) {
			cur := &v1.NamespaceAccess{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(cur.Status.Conditions, v1.ConditionReady)).To(BeTrue())

			aliceSA := &corev1.ServiceAccount{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: aliceSAName}, aliceSA)).To(Succeed())
			g.Expect(aliceSA.UID).NotTo(Equal(initialAliceUID))
			g.Expect(aliceSA.Annotations[naming.AnnotationRevocationGeneration]).To(Equal("1"))

			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{
				Namespace: nsName, Name: naming.TenantRoleBindingName(aliceSAName),
			}, &rbacv1.RoleBinding{}))).To(BeTrue())

			bobRB := &rbacv1.RoleBinding{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: naming.TenantRoleBindingName(bobSAName)}, bobRB)).To(Succeed())
			g.Expect(bobRB.RoleRef.Name).To(Equal(naming.ClusterRoleWorkspaceView))

			// No active admin subjects remain -> delegated issuer Role is removed.
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{
				Namespace: naming.AccountsNamespace, Name: naming.NamespaceIssuerRoleName(nsName),
			}, &rbacv1.Role{}))).To(BeTrue())
		}, timeout, interval).Should(Succeed())

		// Withdrawing the access-enabled opt-in revokes previously granted access (bob's RoleBinding
		// and both wsn-* ServiceAccounts), not merely stops reconciling it.
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, ns)).To(Succeed())
		origNS = ns.DeepCopy()
		delete(ns.Labels, naming.LabelAccessEnabled)
		Expect(k8sClient.Patch(ctx, ns, client.MergeFrom(origNS))).To(Succeed())
		Eventually(func(g Gomega) {
			cur := &v1.NamespaceAccess{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			cond := meta.FindStatusCondition(cur.Status.Conditions, v1.ConditionReady)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Reason).To(Equal(reasonAccessNotEnabled))
			g.Expect(cur.Status.Accounts).To(BeEmpty())
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{
				Namespace: nsName, Name: naming.TenantRoleBindingName(bobSAName),
			}, &rbacv1.RoleBinding{}))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: aliceSAName}, &corev1.ServiceAccount{}))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: bobSAName}, &corev1.ServiceAccount{}))).To(BeTrue())
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: legacyWSA.Name}, &corev1.ServiceAccount{})).To(Succeed())
		}, timeout, interval).Should(Succeed())

		// Deleting NamespaceAccess cleans up wsn-* accounts while leaving legacy wsa-* untouched.
		Expect(k8sClient.Delete(ctx, na)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, &v1.NamespaceAccess{}))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: aliceSAName}, &corev1.ServiceAccount{}))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: bobSAName}, &corev1.ServiceAccount{}))).To(BeTrue())
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: legacyWSA.Name}, &corev1.ServiceAccount{})).To(Succeed())
		}, timeout, interval).Should(Succeed())
	})

	It("reports ManagedByWorkspace mutual exclusion and supports Workspace adoptExistingNamespace safely (AC-6)", func() {
		const nsName = "mod-adopt-ns"
		Expect(k8sClient.Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   nsName,
				Labels: map[string]string{"pod-security.kubernetes.io/enforce": "privileged", "keep": "yes"},
			},
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1.ServiceAccount{
			ObjectMeta:                   metav1.ObjectMeta{Name: "default", Namespace: nsName},
			AutomountServiceAccountToken: new(true),
		})).To(Succeed())

		// First attach standalone NamespaceNetwork.
		nn := &v1.NamespaceNetwork{ObjectMeta: metav1.ObjectMeta{Name: nsName}}
		Expect(k8sClient.Create(ctx, nn)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, nn)) })
		Eventually(func(g Gomega) {
			cur := &v1.NamespaceNetwork{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(cur.Status.Conditions, v1.ConditionReady)).To(BeTrue())
		}, timeout, interval).Should(Succeed())

		// Workspace WITHOUT adoptExistingNamespace=true fails with NamespaceConflict.
		wsNoAdopt := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: "ws-no-adopt"},
			Spec:       v1.WorkspaceSpec{Namespace: nsName},
		}
		Expect(k8sClient.Create(ctx, wsNoAdopt)).To(Succeed())
		Eventually(func(g Gomega) {
			cur := &v1.Workspace{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: wsNoAdopt.Name}, cur)).To(Succeed())
			cond := meta.FindStatusCondition(cur.Status.Conditions, v1.ConditionReady)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Reason).To(Equal("NamespaceConflict"))
		}, timeout, interval).Should(Succeed())
		Expect(k8sClient.Delete(ctx, wsNoAdopt)).To(Succeed())

		// Standalone NamespaceNetwork on a Workspace-labeled Namespace (without controller OwnerReference)
		// reports ManagedByWorkspace mutual exclusion.
		const foreignWSNS = "mod-ws-mutex-ns"
		Expect(k8sClient.Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   foreignWSNS,
				Labels: map[string]string{naming.LabelWorkspace: "external-ws"},
			},
		})).To(Succeed())
		mutexNN := &v1.NamespaceNetwork{ObjectMeta: metav1.ObjectMeta{Name: foreignWSNS}}
		Expect(k8sClient.Create(ctx, mutexNN)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, mutexNN)) })
		Eventually(func(g Gomega) {
			cur := &v1.NamespaceNetwork{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: foreignWSNS}, cur)).To(Succeed())
			cond := meta.FindStatusCondition(cur.Status.Conditions, v1.ConditionReady)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Reason).To(Equal(reasonManagedByWorkspace))
		}, timeout, interval).Should(Succeed())

		// Workspace WITH adoptExistingNamespace=true adopts cleanly, preserves PSA & default SA,
		// writes all 4 governance labels, and takes controller ownership of NamespaceNetwork/NamespaceQuota/NamespaceQueue.
		wsAdopt := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: "ws-adopt"},
			Spec: v1.WorkspaceSpec{
				Namespace:              nsName,
				AdoptExistingNamespace: true,
				DeletionPolicy:         v1.DeletionDelete,
				Quota:                  v1.WorkspaceQuota{MaxPods: 10},
			},
		}
		Expect(k8sClient.Create(ctx, wsAdopt)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, wsAdopt)) })

		Eventually(func(g Gomega) {
			cur := &v1.Workspace{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: wsAdopt.Name}, cur)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(cur.Status.Conditions, v1.ConditionReady)).To(BeTrue())

			ns := &corev1.Namespace{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, ns)).To(Succeed())
			g.Expect(ns.Annotations[naming.AnnotationAdopted]).To(Equal(valueTrue))
			g.Expect(ns.Labels["pod-security.kubernetes.io/enforce"]).To(Equal("privileged"))
			g.Expect(ns.Labels[naming.LabelNetworkIsolated]).To(Equal(valueTrue))
			g.Expect(ns.Labels[naming.LabelWebhookMutate]).To(Equal(valueTrue))
			g.Expect(ns.Labels[naming.LabelSecurityPolicy]).To(Equal(naming.SecurityPolicyEnforce))
			g.Expect(ns.Labels[naming.LabelKueueManaged]).To(Equal(valueTrue))

			sa := &corev1.ServiceAccount{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: "default"}, sa)).To(Succeed())
			g.Expect(sa.AutomountServiceAccountToken).To(Equal(new(true)))

			curNN := &v1.NamespaceNetwork{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, curNN)).To(Succeed())
			g.Expect(ownedByWorkspace(curNN, wsAdopt.Name)).To(BeTrue())
			cond := meta.FindStatusCondition(curNN.Status.Conditions, v1.ConditionReady)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{
				Namespace: nsName, Name: naming.NamespaceNetworkPolicyName,
			}, &networkingv1.NetworkPolicy{})).To(Succeed())
		}, timeout, interval).Should(Succeed())

		// Deleting adopted Workspace (even with deletionPolicy=Delete) retains the Namespace
		// while removing Workspace-owned resources and labels.
		Expect(k8sClient.Delete(ctx, wsAdopt)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: wsAdopt.Name}, &v1.Workspace{}))).To(BeTrue())
			ns := &corev1.Namespace{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, ns)).To(Succeed())
			g.Expect(ns.DeletionTimestamp.IsZero()).To(BeTrue())
			g.Expect(ns.Labels["keep"]).To(Equal("yes"))
			g.Expect(ns.Labels).NotTo(HaveKey(naming.LabelWorkspace))
			g.Expect(ns.Labels).NotTo(HaveKey(naming.LabelSecurityPolicy))
			g.Expect(ns.Annotations).NotTo(HaveKey(naming.AnnotationAdopted))
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{
				Namespace: nsName, Name: naming.NamespaceResourceQuotaName,
			}, &corev1.ResourceQuota{}))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{
				Name: nsName,
			}, &v1.NamespaceQueue{}))).To(BeTrue())
			// Pre-existing standalone NamespaceNetwork was detached (not deleted) on un-adoption.
			detachedNN := &v1.NamespaceNetwork{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, detachedNN)).To(Succeed())
			g.Expect(detachedNN.OwnerReferences).To(BeEmpty())
		}, timeout, interval).Should(Succeed())
	})

	It("projects NamespaceObservability URLs and NamespaceRegistry Disabled state (AC-5)", func() {
		const nsName = "mod-obs-ns"
		Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}})).To(Succeed())

		obs := &v1.NamespaceObservability{ObjectMeta: metav1.ObjectMeta{Name: singletonCRName, Namespace: nsName}}
		reg := &v1.NamespaceRegistry{ObjectMeta: metav1.ObjectMeta{Name: singletonCRName, Namespace: nsName}}
		Expect(k8sClient.Create(ctx, obs)).To(Succeed())
		Expect(k8sClient.Create(ctx, reg)).To(Succeed())
		DeferCleanup(func() {
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, obs))
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, reg))
		})

		// Initially observability URLs are unset -> Disabled; Harbor client nil -> Disabled.
		Eventually(func(g Gomega) {
			curObs := &v1.NamespaceObservability{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: singletonCRName}, curObs)).To(Succeed())
			g.Expect(curObs.Status.Phase).To(Equal(registryPhaseDisabled))

			curReg := &v1.NamespaceRegistry{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: singletonCRName}, curReg)).To(Succeed())
			g.Expect(curReg.Status.Phase).To(Equal(registryPhaseDisabled))
		}, timeout, interval).Should(Succeed())

		// Update platform ConfigMap with observability endpoints -> NamespaceObservability updates automatically.
		cm := &corev1.ConfigMap{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: configNamespace, Name: platform.ConfigMapName}, cm)).To(Succeed())
		origData := cm.Data[platform.ConfigKey]
		DeferCleanup(func() {
			cur := &corev1.ConfigMap{}
			if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: configNamespace, Name: platform.ConfigMapName}, cur); err == nil {
				cur.Data[platform.ConfigKey] = origData
				_ = k8sClient.Update(ctx, cur)
			}
		})
		cm.Data[platform.ConfigKey] = origData + "\nobservability:\n  metricsGatewayURL: https://metrics.example.com\n  grafanaURL: https://grafana.example.com\n"
		Expect(k8sClient.Update(ctx, cm)).To(Succeed())

		Eventually(func(g Gomega) {
			curObs := &v1.NamespaceObservability{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: singletonCRName}, curObs)).To(Succeed())
			g.Expect(curObs.Status.Phase).To(Equal(registryPhaseReady))
			g.Expect(curObs.Status.MetricsURL).To(Equal("https://metrics.example.com/ns/" + nsName + "/prometheus"))
			g.Expect(curObs.Status.GrafanaURL).To(Equal("https://grafana.example.com"))
		}, timeout, interval).Should(Succeed())

		_ = slices.Contains([]string{nsName}, nsName)
	})

	It("projects and cleans up RoCE MultiNetworkPolicy with security-policy guard warning", func() {
		const nsName = "mod-roce-ns"

		// Install minimal k8s.cni.cncf.io/v1beta1 MultiNetworkPolicy CRD dynamically.
		mnpCRD := &unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": "apiextensions.k8s.io/v1",
				"kind":       "CustomResourceDefinition",
				"metadata":   map[string]any{"name": "multi-networkpolicies.k8s.cni.cncf.io"},
				"spec": map[string]any{
					"group": kf.MultiNetworkPolicyGroup,
					"names": map[string]any{
						"kind":     "MultiNetworkPolicy",
						"listKind": "MultiNetworkPolicyList",
						"plural":   "multi-networkpolicies",
						"singular": "multi-networkpolicy",
					},
					"scope": "Namespaced",
					"versions": []any{map[string]any{
						"name":    "v1beta1",
						"served":  true,
						"storage": true,
						"schema": map[string]any{
							"openAPIV3Schema": map[string]any{
								"type":                                 "object",
								"x-kubernetes-preserve-unknown-fields": true,
							},
						},
					}},
				},
			},
		}
		Expect(k8sClient.Create(ctx, mnpCRD)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, mnpCRD)) })

		// Wait until API server serves MultiNetworkPolicy.
		Eventually(func() error {
			list := &unstructured.UnstructuredList{}
			list.SetGroupVersionKind(kf.MultiNetworkPolicyGVK.GroupVersion().WithKind("MultiNetworkPolicyList"))
			return k8sClient.List(ctx, list)
		}, timeout, interval).Should(Succeed())

		// Configure platform RDMA Multus annotation so EffectiveRoCEPolicyFor derives "spiderpool/hca".
		cm := &corev1.ConfigMap{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: configNamespace, Name: platform.ConfigMapName}, cm)).To(Succeed())
		origData := cm.Data[platform.ConfigKey]
		DeferCleanup(func() {
			cur := &corev1.ConfigMap{}
			if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: configNamespace, Name: platform.ConfigMapName}, cur); err == nil {
				cur.Data[platform.ConfigKey] = origData
				_ = k8sClient.Update(ctx, cur)
			}
		})
		cm.Data[platform.ConfigKey] = origData + "\nnetwork:\n  rocePolicyFor: [spiderpool/hca]\n"
		Expect(k8sClient.Update(ctx, cm)).To(Succeed())

		// Create an existing Namespace WITHOUT workspace.scclabs.dev/security-policy=enforce.
		Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}})).To(Succeed())
		nn := &v1.NamespaceNetwork{
			ObjectMeta: metav1.ObjectMeta{Name: nsName},
			Spec: v1.NamespaceNetworkSpec{
				WorkspaceNetworkSpec: v1.WorkspaceNetworkSpec{
					IngressAllowNamespaces: []string{"partner-ns"},
				},
			},
		}
		Expect(k8sClient.Create(ctx, nn)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, nn)) })

		// MultiNetworkPolicy is created, and Condition warns DegradedUnprotectedPodNetns.
		Eventually(func(g Gomega) {
			cur := &v1.NamespaceNetwork{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			cond := meta.FindStatusCondition(cur.Status.Conditions, v1.ConditionReady)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(cond.Reason).To(Equal(reasonDegradedUnprotectedPodNetns))

			mnp := &unstructured.Unstructured{}
			mnp.SetGroupVersionKind(kf.MultiNetworkPolicyGVK)
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: naming.NamespaceRoCENetworkPolicyName}, mnp)).To(Succeed())
			g.Expect(mnp.GetAnnotations()[annotationMultiNetworkPolicyFor]).To(Equal("spiderpool/hca"))
			g.Expect(fmt.Sprint(mnp.Object["spec"])).To(ContainSubstring("partner-ns"))
		}, timeout, interval).Should(Succeed())

		// Adding workspace.scclabs.dev/security-policy=enforce clears the degraded warning.
		Eventually(func(g Gomega) {
			ns := &corev1.Namespace{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, ns)).To(Succeed())
			if ns.Labels == nil {
				ns.Labels = map[string]string{}
			}
			ns.Labels[naming.LabelSecurityPolicy] = naming.SecurityPolicyEnforce
			g.Expect(k8sClient.Update(ctx, ns)).To(Succeed())
		}, timeout, interval).Should(Succeed())

		Eventually(func(g Gomega) {
			cur := &v1.NamespaceNetwork{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			cond := meta.FindStatusCondition(cur.Status.Conditions, v1.ConditionReady)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Reason).To(Equal(reasonApplied))
		}, timeout, interval).Should(Succeed())

		// Disabling isolateCrossWorkspace deletes MultiNetworkPolicy.
		Eventually(func(g Gomega) {
			cur := &v1.NamespaceNetwork{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			cur.Spec.IsolateCrossWorkspace = new(false)
			g.Expect(k8sClient.Update(ctx, cur)).To(Succeed())
		}, timeout, interval).Should(Succeed())

		Eventually(func(g Gomega) {
			mnp := &unstructured.Unstructured{}
			mnp.SetGroupVersionKind(kf.MultiNetworkPolicyGVK)
			err := k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: naming.NamespaceRoCENetworkPolicyName}, mnp)
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
		}, timeout, interval).Should(Succeed())
	})

	It("orchestrates Workspace v0.24 composite features end-to-end (LimitRange, NamespaceMetadata, Access, EgressAllowNamespaces, TTL)", func() {
		const wsName = "mod-v24-e2e"
		expiredTime := metav1.NewTime(time.Now().Add(-time.Minute))
		ws := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: wsName},
			Spec: v1.WorkspaceSpec{
				DeletionPolicy: v1.DeletionDelete,
				ExpiresAt:      &expiredTime,
				NamespaceMetadata: &v1.NamespaceMetadataSpec{
					Labels:      map[string]string{"org.example.com/team": "ml"},
					Annotations: map[string]string{"org.example.com/owner": "alice"},
				},
				Quota: v1.WorkspaceQuota{
					MaxPods: 20,
					LimitRange: &v1.ContainerLimitRange{
						DefaultCPU:           new(resource.MustParse("2")),
						DefaultMemory:        new(resource.MustParse("4Gi")),
						DefaultRequestCPU:    new(resource.MustParse("500m")),
						DefaultRequestMemory: new(resource.MustParse("1Gi")),
						MaxCPU:               new(resource.MustParse("8")),
						MaxMemory:            new(resource.MustParse("16Gi")),
					},
				},
				Network: v1.WorkspaceNetworkSpec{
					EgressMode:            v1.EgressModeAllowlist,
					EgressAllowNamespaces: []string{"partner-egress"},
				},
				Access: &v1.NamespaceAccessSpec{
					Subjects: []v1.NamespaceAccessSubject{
						{Name: "bot", Role: naming.AccessRoleRunner},
						{Kind: v1.AccessSubjectKindUser, Name: "alice@example.com", Role: naming.AccessRoleAdmin},
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, ws)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, ws)) })

		Eventually(func(g Gomega) {
			cur := &v1.Workspace{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: wsName}, cur)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(cur.Status.Conditions, v1.ConditionReady)).To(BeTrue())
			g.Expect(meta.IsStatusConditionTrue(cur.Status.Conditions, v1.ConditionAccess)).To(BeTrue())
			g.Expect(meta.IsStatusConditionTrue(cur.Status.Conditions, v1.ConditionExpired)).To(BeTrue())
			g.Expect(cur.Status.Phase).To(Equal(phaseSuspended))

			ns := &corev1.Namespace{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: wsName}, ns)).To(Succeed())
			g.Expect(ns.Labels["org.example.com/team"]).To(Equal("ml"))
			g.Expect(ns.Annotations["org.example.com/owner"]).To(Equal("alice"))

			rq := &corev1.ResourceQuota{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: wsName, Name: naming.NamespaceResourceQuotaName}, rq)).To(Succeed())
			podsQty := rq.Spec.Hard[corev1.ResourcePods]
			g.Expect(podsQty.Value()).To(Equal(int64(0)))

			lr := &corev1.LimitRange{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: wsName, Name: naming.LimitRangeName}, lr)).To(Succeed())
			g.Expect(lr.Spec.Limits).To(HaveLen(1))
			g.Expect(lr.Spec.Limits[0].Max[corev1.ResourceCPU]).To(Equal(resource.MustParse("8")))

			np := &networkingv1.NetworkPolicy{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: wsName, Name: naming.NamespaceNetworkPolicyName}, np)).To(Succeed())
			g.Expect(fmt.Sprint(np.Spec.Egress)).To(ContainSubstring("partner-egress"))

			na := &v1.NamespaceAccess{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: wsName}, na)).To(Succeed())
			g.Expect(ownedByWorkspace(na, wsName)).To(BeTrue())
			g.Expect(na.Status.Accounts).To(HaveLen(2))

			botSA := &corev1.ServiceAccount{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: naming.NamespaceAccountName(wsName, "bot")}, botSA)).To(Succeed())
			userRB := &rbacv1.RoleBinding{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{
				Namespace: wsName,
				Name:      externalSubjectRoleBindingName(wsName, v1.AccessSubjectKindUser, "alice@example.com"),
			}, userRB)).To(Succeed())
			g.Expect(userRB.Subjects).To(HaveLen(1))
			g.Expect(userRB.Subjects[0].Kind).To(Equal(rbacv1.UserKind))
			g.Expect(userRB.Subjects[0].Name).To(Equal("alice@example.com"))
		}, timeout, interval).Should(Succeed())

		// Deleting Workspace cleans up owned NamespaceAccess (and its SA in workspace-accounts).
		Expect(k8sClient.Delete(ctx, ws)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: wsName}, &v1.Workspace{}))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: wsName}, &v1.NamespaceAccess{}))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{
				Namespace: naming.AccountsNamespace, Name: naming.NamespaceAccountName(wsName, "bot"),
			}, &corev1.ServiceAccount{}))).To(BeTrue())
		}, timeout, interval).Should(Succeed())
	})
})
