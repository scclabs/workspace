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
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	workspacev1alpha1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

var _ = Describe("Workspace Lifecycle, Templates, Adoption & Shared Sync", func() {
	It("materializes WorkspaceTemplate once, respects explicit overrides, syncs shared resources, and heals drift", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		tplName := env.Name("tpl-once")
		wsName := env.Name("ws-tpl")

		tpl := &workspacev1alpha1.WorkspaceTemplate{
			ObjectMeta: metav1.ObjectMeta{
				Name:   tplName,
				Labels: env.RunLabels(),
			},
			Spec: workspacev1alpha1.WorkspaceTemplateSpec{
				DisplayName: "E2E Standard Tier",
				Defaults: workspacev1alpha1.WorkspaceTemplateDefaults{
					Quota: &workspacev1alpha1.WorkspaceQuota{
						MaxPods:    24,
						MaxCPU:     ptrQuantity("16"),
						MaxMemory:  ptrQuantity("32Gi"),
						MaxStorage: ptrQuantity("100Gi"),
						LimitRange: &workspacev1alpha1.ContainerLimitRange{
							DefaultRequestCPU:    ptrQuantity("250m"),
							DefaultRequestMemory: ptrQuantity("512Mi"),
							DefaultCPU:           ptrQuantity("2"),
							DefaultMemory:        ptrQuantity("4Gi"),
							MaxCPU:               ptrQuantity("8"),
							MaxMemory:            ptrQuantity("16Gi"),
						},
					},
					Network: &workspacev1alpha1.WorkspaceNetworkSpec{
						IsolateCrossWorkspace: new(true),
						EgressMode:            workspacev1alpha1.EgressModeAllowAll,
					},
					Compute: &workspacev1alpha1.WorkspaceComputeSpec{
						InstanceTypePolicy: workspacev1alpha1.InstanceTypePolicyOptional,
						OnDemand:           &workspacev1alpha1.WorkspaceElasticQueueSpec{Enabled: new(true)},
					},
					DeletionProtection: new(true),
				},
			},
		}
		Expect(env.Client.Create(ctx, tpl)).To(Succeed())
		DeferCleanup(func() {
			_ = env.Client.Delete(context.Background(), tpl)
		})

		ws := &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{
				Name: wsName,
			},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DisplayName: "E2E Template Workspace",
				TemplateRef: &workspacev1alpha1.WorkspaceTemplateRef{Name: tplName},
				// Explicit override: maxPods=32 must override template's 24, while maxCPU/limitRange come from template.
				Quota: &workspacev1alpha1.WorkspaceQuota{
					MaxPods: 32,
				},
				NamespaceMetadata: &workspacev1alpha1.NamespaceMetadataSpec{
					Labels:      map[string]string{"team": "e2e-alpha"},
					Annotations: map[string]string{"custom.e2e.io/owner": "alpha"},
				},
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
			},
		}
		env.CreateWorkspace(ctx, ws)

		By("verifying template defaults were materialized and explicit overrides won")
		readyWS := env.WaitWorkspaceReady(ctx, wsName)
		Expect(readyWS.Status.Phase).To(Equal("Running"))
		Expect(readyWS.Status.Namespace).To(Equal(wsName))
		Expect(readyWS.Status.AppliedTemplate).NotTo(BeNil())
		Expect(readyWS.Status.AppliedTemplate.Name).To(Equal(tplName))
		Expect(readyWS.Status.AppliedTemplate.SyncPolicy).To(Equal(string(workspacev1alpha1.TemplateSyncOnce)))
		Expect(readyWS.Spec.Quota).NotTo(BeNil())
		Expect(readyWS.Spec.Quota.MaxPods).To(Equal(int32(32)), "explicit Workspace maxPods must override template")
		Expect(readyWS.Spec.Quota.MaxCPU.String()).To(Equal("16"), "template maxCPU must be materialized")
		Expect(readyWS.Spec.DeletionProtection).NotTo(BeNil())
		Expect(*readyWS.Spec.DeletionProtection).To(BeTrue(), "template deletionProtection must be materialized")

		By("verifying syncPolicy=Once does not mutate existing Workspace when template changes")
		Expect(retryOnConflict(ctx, func() error {
			var cur workspacev1alpha1.WorkspaceTemplate
			if err := env.Client.Get(ctx, types.NamespacedName{Name: tplName}, &cur); err != nil {
				return err
			}
			cur.Spec.Defaults.Quota.MaxCPU = ptrQuantity("64")
			return env.Client.Update(ctx, &cur)
		})).To(Succeed())

		Consistently(func(g Gomega) {
			var cur workspacev1alpha1.Workspace
			g.Expect(env.Client.Get(ctx, types.NamespacedName{Name: wsName}, &cur)).To(Succeed())
			g.Expect(cur.Spec.Quota.MaxCPU.String()).To(Equal("16"))
		}, 4*time.Second, 500*time.Millisecond).Should(Succeed())

		By("verifying Namespace metadata, ResourceQuota, LimitRange, and shared resources")
		ns, err := env.Kube.CoreV1().Namespaces().Get(ctx, wsName, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(ns.Labels[naming.LabelWorkspace]).To(Equal(wsName))
		Expect(ns.Labels["team"]).To(Equal("e2e-alpha"))
		Expect(ns.Annotations["custom.e2e.io/owner"]).To(Equal("alpha"))

		rq, err := env.Kube.CoreV1().ResourceQuotas(wsName).Get(ctx, naming.NamespaceResourceQuotaName, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(rq.Spec.Hard[corev1.ResourcePods]).To(Equal(resource.MustParse("32")))
		Expect(rq.Spec.Hard[corev1.ResourceRequestsCPU]).To(Equal(resource.MustParse("16")))

		lr, err := env.Kube.CoreV1().LimitRanges(wsName).Get(ctx, naming.LimitRangeName, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(lr.Spec.Limits).NotTo(BeEmpty())

		if env.Capabilities.SharedConfigMapName != "" {
			Eventually(func(g Gomega) {
				cm, getErr := env.Kube.CoreV1().ConfigMaps(wsName).Get(ctx, env.Capabilities.SharedConfigMapName, metav1.GetOptions{})
				g.Expect(getErr).NotTo(HaveOccurred())
				g.Expect(cm.Labels[naming.LabelSharedResource]).To(Equal("true"))
			}, fastTimeout, pollInterval).Should(Succeed())
		}
		if env.Capabilities.SharedSecretName != "" {
			Eventually(func(g Gomega) {
				sec, getErr := env.Kube.CoreV1().Secrets(wsName).Get(ctx, env.Capabilities.SharedSecretName, metav1.GetOptions{})
				g.Expect(getErr).NotTo(HaveOccurred())
				g.Expect(sec.Labels[naming.LabelSharedResource]).To(Equal("true"))
			}, fastTimeout, pollInterval).Should(Succeed())
		}
		if env.Capabilities.HasJuiceFSMask {
			Eventually(func(g Gomega) {
				_, getErr := env.Kube.CoreV1().ConfigMaps(wsName).Get(ctx, env.Capabilities.JuiceFSMaskCMName, metav1.GetOptions{})
				g.Expect(getErr).NotTo(HaveOccurred())
			}, fastTimeout, pollInterval).Should(Succeed())
		}

		By("verifying key-level MergePatch preserves unrelated Namespace annotations when namespaceMetadata updates")
		patchBytes := []byte(`{"metadata":{"annotations":{"external.argocd.io/tracking":"keep-me"}}}`)
		_, err = env.Kube.CoreV1().Namespaces().Patch(ctx, wsName, types.MergePatchType, patchBytes, metav1.PatchOptions{})
		Expect(err).NotTo(HaveOccurred())

		Expect(retryOnConflict(ctx, func() error {
			var cur workspacev1alpha1.Workspace
			if err := env.Client.Get(ctx, types.NamespacedName{Name: wsName}, &cur); err != nil {
				return err
			}
			cur.Spec.NamespaceMetadata.Labels["team"] = "e2e-beta"
			cur.Spec.NamespaceMetadata.Annotations["custom.e2e.io/owner"] = "beta"
			return env.Client.Update(ctx, &cur)
		})).To(Succeed())

		env.WaitWorkspaceReady(ctx, wsName)
		ns, err = env.Kube.CoreV1().Namespaces().Get(ctx, wsName, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(ns.Labels["team"]).To(Equal("e2e-beta"))
		Expect(ns.Annotations["custom.e2e.io/owner"]).To(Equal("beta"))
		Expect(ns.Annotations["external.argocd.io/tracking"]).To(Equal("keep-me"),
			"controller MergePatch must not wipe unrelated server-side Namespace annotations")

		By("verifying drift self-healing when managed ResourceQuota and shared ConfigMap are deleted")
		Expect(env.Kube.CoreV1().ResourceQuotas(wsName).Delete(ctx, naming.NamespaceResourceQuotaName, metav1.DeleteOptions{})).To(Succeed())
		Eventually(func() error {
			_, getErr := env.Kube.CoreV1().ResourceQuotas(wsName).Get(ctx, naming.NamespaceResourceQuotaName, metav1.GetOptions{})
			return getErr
		}, fastTimeout, pollInterval).Should(Succeed(), "controller must self-heal deleted ResourceQuota")

		if env.Capabilities.SharedConfigMapName != "" {
			By("verifying workspace-secret-policy protects shared ConfigMap from direct deletion and controller self-heals authorized deletion")
			nonCtrlErr := env.Kube.CoreV1().ConfigMaps(wsName).Delete(ctx, env.Capabilities.SharedConfigMapName, metav1.DeleteOptions{})
			Expect(apierrors.IsForbidden(nonCtrlErr)).To(BeTrue(), "workspace-secret-policy must forbid non-controller deletion of shared ConfigMap")

			ctrlKube, _, impErr := env.ImpersonateClients("system:serviceaccount:" + env.Namespace + ":workspace-controller-manager")
			Expect(impErr).NotTo(HaveOccurred())
			Expect(ctrlKube.CoreV1().ConfigMaps(wsName).Delete(ctx, env.Capabilities.SharedConfigMapName, metav1.DeleteOptions{})).To(Succeed())
			Eventually(func() error {
				_, getErr := env.Kube.CoreV1().ConfigMaps(wsName).Get(ctx, env.Capabilities.SharedConfigMapName, metav1.GetOptions{})
				return getErr
			}, fastTimeout, pollInterval).Should(Succeed(), "controller must self-heal deleted shared ConfigMap")
		}

		By("verifying deletionProtection blocks DELETE until disabled, then DeletionPolicy=Delete removes Namespace")
		delErr := env.Client.Delete(ctx, readyWS)
		Expect(delErr).To(HaveOccurred(), "deletionProtection=true must refuse Workspace DELETE")
		Expect(delErr.Error()).To(ContainSubstring("deletionProtection"))

		Expect(env.ForceDeleteWorkspace(ctx, wsName)).To(Succeed())
		env.WaitNamespaceGone(ctx, wsName)
	})

	It("adopts an existing Namespace non-invasively, hardens it, and always retains it with unrelated annotations intact on deletion", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		nsName := env.Name("adopt-ns")
		wsName := env.Name("adopt-ws")

		preExistingNS := &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: nsName,
				Labels: map[string]string{
					e2eRunLabel:                        env.RunID,
					e2eSuiteLabel:                      e2eSuiteLabelValue,
					"pod-security.kubernetes.io/warn":  "restricted",
					"existing.example.com/environment": "legacy",
				},
				Annotations: map[string]string{
					"argocd.argoproj.io/sync-wave": "1",
					"custom.example.com/preserve":  "true",
				},
			},
		}
		_, err := env.Kube.CoreV1().Namespaces().Create(ctx, preExistingNS, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() {
			_ = env.Kube.CoreV1().Namespaces().Delete(context.Background(), nsName, metav1.DeleteOptions{})
		})

		ws := &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: wsName},
			Spec: workspacev1alpha1.WorkspaceSpec{
				Namespace:              nsName,
				AdoptExistingNamespace: true,
				// Even with Delete policy, adopted namespaces must ALWAYS be retained.
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				Quota:          &workspacev1alpha1.WorkspaceQuota{MaxPods: 12},
			},
		}
		env.CreateWorkspace(ctx, ws)

		readyWS := env.WaitWorkspaceReady(ctx, wsName)
		Expect(readyWS.Status.Namespace).To(Equal(nsName))

		By("verifying adopted Namespace preserves existing labels, annotations, and still receives JuiceFS mask if enabled")
		ns, err := env.Kube.CoreV1().Namespaces().Get(ctx, nsName, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(ns.Labels[naming.LabelWorkspace]).To(Equal(wsName))
		Expect(ns.Annotations[naming.AnnotationAdopted]).To(Equal("true"))
		Expect(ns.Labels["pod-security.kubernetes.io/warn"]).To(Equal("restricted"))
		Expect(ns.Labels["existing.example.com/environment"]).To(Equal("legacy"))
		Expect(ns.Annotations["argocd.argoproj.io/sync-wave"]).To(Equal("1"))

		By("verifying adoption does not exempt the Namespace from the tenant admission layers")
		Expect(ns.Labels[naming.LabelSecurityPolicy]).To(Equal(naming.SecurityPolicyEnforce),
			"adopted Namespace must bind the tenant admission policies like a managed one")
		Expect(ns.Labels[naming.LabelWebhookMutate]).To(Equal("true"))
		// The Namespace declares its own warn level, so that key must survive untouched; the
		// levels it does not declare must be filled in with the platform baseline, `enforce` above
		// all, which is what actually rejects Pods.
		Expect(ns.Labels["pod-security.kubernetes.io/warn"]).To(Equal("restricted"))
		Expect(ns.Labels["pod-security.kubernetes.io/enforce"]).To(Equal("baseline"))
		Expect(ns.Labels["pod-security.kubernetes.io/audit"]).To(Equal("baseline"))
		if env.Capabilities.HasJuiceFSMask {
			Eventually(func() error {
				_, getErr := env.Kube.CoreV1().ConfigMaps(nsName).Get(ctx, env.Capabilities.JuiceFSMaskCMName, metav1.GetOptions{})
				return getErr
			}, fastTimeout, pollInterval).Should(Succeed(), "adopted namespace must still get CSI config mask ConfigMap")
		}

		By("deleting the adopting Workspace and verifying Namespace is retained with management labels stripped")
		Expect(env.ForceDeleteWorkspace(ctx, wsName)).To(Succeed())

		ns, err = env.Kube.CoreV1().Namespaces().Get(ctx, nsName, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred(), "adopted Namespace must never be deleted on Workspace deletion")
		Expect(ns.DeletionTimestamp.IsZero()).To(BeTrue())
		Expect(ns.Labels).NotTo(HaveKey(naming.LabelWorkspace))
		Expect(ns.Annotations).NotTo(HaveKey(naming.AnnotationAdopted))
		Expect(ns.Labels["existing.example.com/environment"]).To(Equal("legacy"))
		Expect(ns.Annotations["argocd.argoproj.io/sync-wave"]).To(Equal("1"))
		Expect(ns.Annotations["custom.example.com/preserve"]).To(Equal("true"))
		_, rqErr := env.Kube.CoreV1().ResourceQuotas(nsName).Get(ctx, naming.NamespaceResourceQuotaName, metav1.GetOptions{})
		Expect(apierrors.IsNotFound(rqErr)).To(BeTrue(), "managed ResourceQuota must be cleaned up on adopted Workspace deletion")

		Expect(env.Kube.CoreV1().Namespaces().Delete(ctx, nsName, metav1.DeleteOptions{})).To(Succeed())
		env.WaitNamespaceGone(ctx, nsName)
	})

	It("supports Retain deletionPolicy without wiping unrelated annotations", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		wsName := env.Name("retain-ws")
		ws := &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: wsName},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionRetain,
				Quota:          &workspacev1alpha1.WorkspaceQuota{MaxPods: 8},
			},
		}
		env.CreateWorkspace(ctx, ws)
		env.WaitWorkspaceReady(ctx, wsName)

		patchBytes := []byte(`{"metadata":{"labels":{"` + e2eRunLabel + `":"` + env.RunID + `"},"annotations":{"custom.retain.io/keep":"yes","argocd.argoproj.io/sync":"keep"}}}`)
		_, err := env.Kube.CoreV1().Namespaces().Patch(ctx, wsName, types.MergePatchType, patchBytes, metav1.PatchOptions{})
		Expect(err).NotTo(HaveOccurred())

		Expect(env.ForceDeleteWorkspace(ctx, wsName)).To(Succeed())

		ns, err := env.Kube.CoreV1().Namespaces().Get(ctx, wsName, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred(), "Retain deletionPolicy must preserve the Namespace")
		Expect(ns.Labels).NotTo(HaveKey(naming.LabelWorkspace))
		Expect(ns.Annotations["custom.retain.io/keep"]).To(Equal("yes"))
		Expect(ns.Annotations["argocd.argoproj.io/sync"]).To(Equal("keep"))

		Expect(env.Kube.CoreV1().Namespaces().Delete(ctx, wsName, metav1.DeleteOptions{})).To(Succeed())
		env.WaitNamespaceGone(ctx, wsName)
	})

	It("transitions cleanly through Suspend (Hold / HoldAndDrain), Resume, and Expiry with freezeAccessOnExpiry", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		wsName := env.Name("life-ws")
		ws := &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: wsName},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				Quota:          &workspacev1alpha1.WorkspaceQuota{MaxPods: 10},
				Compute: &workspacev1alpha1.WorkspaceComputeSpec{
					OnDemand: &workspacev1alpha1.WorkspaceElasticQueueSpec{Enabled: new(true)},
				},
				Lifecycle: &workspacev1alpha1.WorkspaceLifecycleSpec{
					FreezeAccessOnExpiry: new(true),
				},
			},
		}
		env.CreateWorkspace(ctx, ws)
		env.WaitWorkspaceReady(ctx, wsName)

		By("suspending Workspace with Hold policy")
		Expect(retryOnConflict(ctx, func() error {
			var cur workspacev1alpha1.Workspace
			if err := env.Client.Get(ctx, types.NamespacedName{Name: wsName}, &cur); err != nil {
				return err
			}
			cur.Spec.Suspend = true
			cur.Spec.SuspendPolicy = workspacev1alpha1.SuspendPolicyHold
			return env.Client.Update(ctx, &cur)
		})).To(Succeed())

		Eventually(func(g Gomega) {
			var cur workspacev1alpha1.Workspace
			g.Expect(env.Client.Get(ctx, types.NamespacedName{Name: wsName}, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal("Suspended"))
			rq, getErr := env.Kube.CoreV1().ResourceQuotas(wsName).Get(ctx, naming.NamespaceResourceQuotaName, metav1.GetOptions{})
			g.Expect(getErr).NotTo(HaveOccurred())
			g.Expect(rq.Spec.Hard[corev1.ResourcePods]).To(Equal(resource.MustParse("0")))
			if env.Capabilities.HasKueue {
				lq, lqErr := env.Dynamic.Resource(gvrLocalQueue).Namespace(wsName).Get(ctx, naming.OndemandQueueName, metav1.GetOptions{})
				g.Expect(lqErr).NotTo(HaveOccurred())
				g.Expect(unstructuredNestedString(lq, "spec", "stopPolicy")).To(Equal("Hold"))
			}
		}, defaultTimeout, pollInterval).Should(Succeed())

		By("switching suspendPolicy to HoldAndDrain")
		Expect(retryOnConflict(ctx, func() error {
			var cur workspacev1alpha1.Workspace
			if err := env.Client.Get(ctx, types.NamespacedName{Name: wsName}, &cur); err != nil {
				return err
			}
			cur.Spec.SuspendPolicy = workspacev1alpha1.SuspendPolicyHoldAndDrain
			return env.Client.Update(ctx, &cur)
		})).To(Succeed())

		if env.Capabilities.HasKueue {
			Eventually(func(g Gomega) {
				lq, lqErr := env.Dynamic.Resource(gvrLocalQueue).Namespace(wsName).Get(ctx, naming.OndemandQueueName, metav1.GetOptions{})
				g.Expect(lqErr).NotTo(HaveOccurred())
				g.Expect(unstructuredNestedString(lq, "spec", "stopPolicy")).To(Equal("HoldAndDrain"))
			}, fastTimeout, pollInterval).Should(Succeed())
		}

		By("resuming Workspace and confirming Running state and pods quota restored")
		Expect(retryOnConflict(ctx, func() error {
			var cur workspacev1alpha1.Workspace
			if err := env.Client.Get(ctx, types.NamespacedName{Name: wsName}, &cur); err != nil {
				return err
			}
			cur.Spec.Suspend = false
			return env.Client.Update(ctx, &cur)
		})).To(Succeed())

		Eventually(func(g Gomega) {
			var cur workspacev1alpha1.Workspace
			g.Expect(env.Client.Get(ctx, types.NamespacedName{Name: wsName}, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal("Running"))
			rq, getErr := env.Kube.CoreV1().ResourceQuotas(wsName).Get(ctx, naming.NamespaceResourceQuotaName, metav1.GetOptions{})
			g.Expect(getErr).NotTo(HaveOccurred())
			g.Expect(rq.Spec.Hard[corev1.ResourcePods]).To(Equal(resource.MustParse("10")))
		}, defaultTimeout, pollInterval).Should(Succeed())

		By("creating a Tier 2 tenant account and expiring the Workspace to verify access freeze & restore")
		kcPath := filepath.Join(env.TempDir, wsName+"-freeze.kubeconfig")
		_, stderr, err := env.RunCLI(ctx, "access", "create", "expuser", "-w", wsName, "--role", "view", "--issue", "-o", kcPath)
		Expect(err).NotTo(HaveOccurred(), "create access failed: %s", stderr)
		DeferCleanup(func() {
			_, _, _ = env.RunCLI(context.Background(), "access", "delete", "expuser", "-w", wsName)
		})

		tenantKube, _, err := env.ClientForKubeconfig(kcPath)
		Expect(err).NotTo(HaveOccurred())
		_, err = tenantKube.CoreV1().Pods(wsName).List(ctx, metav1.ListOptions{})
		Expect(err).NotTo(HaveOccurred(), "Tier 2 tenant must have access before expiry")

		// Expire Workspace into the past.
		past := metav1.NewTime(time.Now().UTC().Add(-2 * time.Minute))
		Expect(retryOnConflict(ctx, func() error {
			var cur workspacev1alpha1.Workspace
			if err := env.Client.Get(ctx, types.NamespacedName{Name: wsName}, &cur); err != nil {
				return err
			}
			cur.Spec.ExpiresAt = &past
			return env.Client.Update(ctx, &cur)
		})).To(Succeed())

		env.WaitWorkspaceCondition(ctx, wsName, workspacev1alpha1.ConditionExpired, metav1.ConditionTrue, "")

		saName := naming.TenantServiceAccountName(wsName, "expuser")
		rbName := naming.TenantRoleBindingName(saName)
		Eventually(func(g Gomega) {
			rb, rbErr := env.Kube.RbacV1().RoleBindings(wsName).Get(ctx, rbName, metav1.GetOptions{})
			g.Expect(rbErr).NotTo(HaveOccurred())
			g.Expect(rb.Subjects).To(BeEmpty(), "expired freeze must clear RoleBinding subjects")
			g.Expect(rb.Annotations).To(HaveKey(naming.AnnotationFrozenRoleRef))

			_, listErr := tenantKube.CoreV1().Pods(wsName).List(ctx, metav1.ListOptions{})
			g.Expect(apierrors.IsForbidden(listErr)).To(BeTrue(), "frozen Tier 2 kubeconfig must get 403 Forbidden")
		}, defaultTimeout, pollInterval).Should(Succeed())

		// Issuing a new kubeconfig while frozen must be refused by CLI & SDK.
		_, _, err = env.RunCLI(ctx, "access", "kubeconfig", "expuser", "-w", wsName, "--stdout")
		Expect(err).To(HaveOccurred(), "issuing kubeconfig while Workspace is expired/frozen must fail")
		_, _, err = env.AccessClient.CreateToken(ctx, saName, 15*time.Minute)
		Expect(err).To(HaveOccurred(), "SDK CreateToken while frozen must fail")

		By("extending expiresAt into the future and verifying Tier 2 access is losslessly restored")
		future := metav1.NewTime(time.Now().UTC().Add(2 * time.Hour))
		Expect(retryOnConflict(ctx, func() error {
			var cur workspacev1alpha1.Workspace
			if err := env.Client.Get(ctx, types.NamespacedName{Name: wsName}, &cur); err != nil {
				return err
			}
			cur.Spec.ExpiresAt = &future
			return env.Client.Update(ctx, &cur)
		})).To(Succeed())

		Eventually(func(g Gomega) {
			var cur workspacev1alpha1.Workspace
			g.Expect(env.Client.Get(ctx, types.NamespacedName{Name: wsName}, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal("Running"))
			cond := meta.FindStatusCondition(cur.Status.Conditions, workspacev1alpha1.ConditionExpired)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))

			_, listErr := tenantKube.CoreV1().Pods(wsName).List(ctx, metav1.ListOptions{})
			g.Expect(listErr).NotTo(HaveOccurred(), "Tier 2 kubeconfig access must be restored after extending expiresAt")
		}, defaultTimeout, pollInterval).Should(Succeed())

		// Cleanly delete Tier 2 access via CLI before deleting Workspace.
		_, stderr, err = env.RunCLI(ctx, "access", "delete", "expuser", "-w", wsName)
		Expect(err).NotTo(HaveOccurred(), "access delete failed: %s", stderr)
	})
})

func ptrQuantity(s string) *resource.Quantity {
	q := resource.MustParse(s)
	return &q
}
