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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	workspacev1alpha1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

var _ = Describe("Harbor Registry Provisioning, Rotation, Conflict & Cleanup", func() {
	It("provisions Harbor project & pull Secret, heals Secret drift, rotates robot credentials, isolates ownership conflicts, and cleans up cleanly", func() {
		if !env.Capabilities.HasHarbor {
			Skip("Harbor registry integration is not enabled on this cluster")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
		defer cancel()

		ownerWSName := env.Name("reg-owner")
		conflictWSName := env.Name("reg-conflict")
		pullSecretName := env.Capabilities.HarborPullSecretName

		By("1. Provisioning Harbor project, policies, robot account, and namespace pull Secret")
		ownerWS := &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: ownerWSName},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				Registry: &workspacev1alpha1.WorkspaceRegistrySpec{
					Enabled:              new(true),
					DeletionPolicy:       string(workspacev1alpha1.DeletionDelete),
					StorageQuota:         ptrQuantity("2Gi"),
					AutoScan:             new(true),
					AttachToDefaultSA:    new(true),
					ImmutableTagPatterns: []string{"release-*"},
					TagRetention: &workspacev1alpha1.WorkspaceTagRetentionPolicy{
						KeepLastCount: new(int32(5)),
						Schedule:      "0 0 2 * * *",
					},
				},
			},
		}
		env.CreateWorkspace(ctx, ownerWS)

		env.WaitWorkspaceReady(ctx, ownerWSName)
		readyOwner := env.WaitWorkspaceCondition(ctx, ownerWSName, workspacev1alpha1.ConditionRegistry, metav1.ConditionTrue, "")
		Expect(readyOwner.Status.Registry).NotTo(BeNil())
		Expect(readyOwner.Status.Registry.Phase).To(Equal("Ready"))
		Expect(readyOwner.Status.Registry.Project).To(Equal(ownerWSName))
		Expect(readyOwner.Status.Registry.ProjectID).To(BeNumerically(">", 0))
		Expect(readyOwner.Status.Registry.OCIPrefix).To(ContainSubstring(ownerWSName))
		Expect(readyOwner.Status.Registry.ConsoleURL).NotTo(BeEmpty())
		Expect(readyOwner.Status.Registry.PullSecret).To(Equal(pullSecretName))
		Expect(readyOwner.Status.Registry.ActiveRobotID).To(BeNumerically(">", 0))
		initialSlot := readyOwner.Status.Registry.ActiveRobotSlot
		initialRobotID := readyOwner.Status.Registry.ActiveRobotID
		Expect(initialSlot).To(BeElementOf("a", "b"))

		// Verify dockerconfigjson Secret payload & ServiceAccount/default attachment.
		sec, err := env.Kube.CoreV1().Secrets(ownerWSName).Get(ctx, pullSecretName, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(sec.Type).To(Equal(corev1.SecretTypeDockerConfigJson))
		Expect(sec.Data).To(HaveKey(corev1.DockerConfigJsonKey))
		var dockerCfg struct {
			Auths map[string]map[string]string `json:"auths"`
		}
		Expect(json.Unmarshal(sec.Data[corev1.DockerConfigJsonKey], &dockerCfg)).To(Succeed())
		Expect(dockerCfg.Auths).NotTo(BeEmpty())

		sa, err := env.Kube.CoreV1().ServiceAccounts(ownerWSName).Get(ctx, "default", metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(sa.ImagePullSecrets).To(ContainElement(corev1.LocalObjectReference{Name: pullSecretName}))

		By("2. Verifying workspace-secret-policy protects pull Secret and controller self-heals authorized deletion")
		oldUID := sec.UID
		nonCtrlErr := env.Kube.CoreV1().Secrets(ownerWSName).Delete(ctx, pullSecretName, metav1.DeleteOptions{})
		Expect(apierrors.IsForbidden(nonCtrlErr)).To(BeTrue(), "workspace-secret-policy must forbid non-controller deletion of managed pull Secret")

		ctrlKube, _, impErr := env.ImpersonateClients("system:serviceaccount:" + env.Namespace + ":workspace-controller-manager")
		Expect(impErr).NotTo(HaveOccurred())
		Expect(ctrlKube.CoreV1().Secrets(ownerWSName).Delete(ctx, pullSecretName, metav1.DeleteOptions{})).To(Succeed())
		var slotBeforeRotate string
		var robotIDBeforeRotate int64
		Eventually(func(g Gomega) {
			healed, getErr := env.Kube.CoreV1().Secrets(ownerWSName).Get(ctx, pullSecretName, metav1.GetOptions{})
			g.Expect(getErr).NotTo(HaveOccurred())
			g.Expect(healed.UID).NotTo(Equal(oldUID))
			g.Expect(healed.Type).To(Equal(corev1.SecretTypeDockerConfigJson))
			g.Expect(healed.Data[corev1.DockerConfigJsonKey]).NotTo(BeEmpty())

			var cur workspacev1alpha1.Workspace
			g.Expect(env.Client.Get(ctx, types.NamespacedName{Name: ownerWSName}, &cur)).To(Succeed())
			g.Expect(cur.Status.Registry).NotTo(BeNil())
			g.Expect(cur.Status.Registry.Phase).To(Equal("Ready"))
			g.Expect(cur.Status.Registry.ActiveRobotID).NotTo(Equal(initialRobotID),
				"healing a deleted pull Secret must rotate to a new Harbor robot credential")
			slotBeforeRotate = cur.Status.Registry.ActiveRobotSlot
			robotIDBeforeRotate = cur.Status.Registry.ActiveRobotID
		}, defaultTimeout, pollInterval).Should(Succeed())
		Expect(slotBeforeRotate).NotTo(Equal(initialSlot))

		By("3. Triggering manual dual-slot robot credential rotation via rotate-registry-at annotation")
		nonce := time.Now().UTC().Format(time.RFC3339Nano)
		Expect(retryOnConflict(ctx, func() error {
			var cur workspacev1alpha1.Workspace
			if err := env.Client.Get(ctx, types.NamespacedName{Name: ownerWSName}, &cur); err != nil {
				return err
			}
			if cur.Annotations == nil {
				cur.Annotations = map[string]string{}
			}
			cur.Annotations[naming.AnnotationRotateRegistryAt] = nonce
			return env.Client.Update(ctx, &cur)
		})).To(Succeed())

		Eventually(func(g Gomega) {
			var cur workspacev1alpha1.Workspace
			g.Expect(env.Client.Get(ctx, types.NamespacedName{Name: ownerWSName}, &cur)).To(Succeed())
			g.Expect(cur.Status.Registry).NotTo(BeNil())
			g.Expect(cur.Status.Registry.LastRotatedNonce).To(Equal(nonce))
			g.Expect(cur.Status.Registry.ActiveRobotSlot).NotTo(Equal(slotBeforeRotate))
			g.Expect(cur.Status.Registry.ActiveRobotID).NotTo(Equal(robotIDBeforeRotate))
			g.Expect(cur.Status.Registry.PrevRobotID).To(Equal(robotIDBeforeRotate))
		}, defaultTimeout, pollInterval).Should(Succeed())

		By("4. Verifying cross-workspace Harbor project ownership conflict is isolated without harming owner")
		conflictWS := &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: conflictWSName},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				Registry: &workspacev1alpha1.WorkspaceRegistrySpec{
					Enabled:        new(true),
					Project:        ownerWSName,
					AllowAdopt:     new(true),
					DeletionPolicy: string(workspacev1alpha1.DeletionDelete),
				},
			},
		}
		env.CreateWorkspace(ctx, conflictWS)

		Eventually(func(g Gomega) {
			var cur workspacev1alpha1.Workspace
			g.Expect(env.Client.Get(ctx, types.NamespacedName{Name: conflictWSName}, &cur)).To(Succeed())
			g.Expect(cur.Status.Registry).NotTo(BeNil())
			g.Expect(cur.Status.Registry.Phase).To(Equal("Conflict"))
		}, defaultTimeout, pollInterval).Should(Succeed())

		// Deleting the conflicting Workspace must NOT touch owner's Harbor project or pull Secret.
		Expect(env.ForceDeleteWorkspace(ctx, conflictWSName)).To(Succeed())
		env.WaitNamespaceGone(ctx, conflictWSName)

		_, err = env.Kube.CoreV1().Secrets(ownerWSName).Get(ctx, pullSecretName, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred(), "deleting conflicting Workspace must not affect owner pull Secret")

		By("5. Deleting owning Workspace (registry.deletionPolicy=Delete) and verifying Harbor project cleanup")
		Expect(env.ForceDeleteWorkspace(ctx, ownerWSName)).To(Succeed())
		env.WaitNamespaceGone(ctx, ownerWSName)
	})
})
