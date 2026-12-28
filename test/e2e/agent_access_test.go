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
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	authv1 "k8s.io/api/authentication/v1"
	authzv1 "k8s.io/api/authorization/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	workspacev1alpha1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

var _ = Describe("Scoped In-Namespace Agent Access & Guardrails", func() {
	It("provisions ws-agent-view/ws-agent-runner, enforces Pod-bound anti-explosion guardrails, heals Cilium specs drift, and locks Pod labels", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
		defer cancel()

		wsName := env.Name("agent-e2e")
		env.CreateWorkspace(ctx, &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: wsName},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				AgentAccess:    &workspacev1alpha1.WorkspaceAgentAccessSpec{Mode: workspacev1alpha1.AgentAccessModeRunner},
				Network:        &workspacev1alpha1.WorkspaceNetworkSpec{IsolateCrossWorkspace: new(true)},
				Quota:          &workspacev1alpha1.WorkspaceQuota{MaxPods: 20},
				Compute: &workspacev1alpha1.WorkspaceComputeSpec{
					InstanceTypePolicy: workspacev1alpha1.InstanceTypePolicyOptional,
					DefaultQueue:       naming.OndemandQueueName,
					OnDemand:           &workspacev1alpha1.WorkspaceElasticQueueSpec{Enabled: new(true)},
				},
			},
		})
		DeferCleanup(func() {
			_ = env.ForceDeleteWorkspace(context.Background(), wsName)
		})
		env.WaitWorkspaceReady(ctx, wsName)

		By("1. Verifying ws-agent-view/ws-agent-runner ServiceAccounts, RBAC */scale restriction, and CiliumNetworkPolicy specs self-healing")
		_, err := env.Kube.CoreV1().ServiceAccounts(wsName).Get(ctx, naming.ServiceAccountAgentView, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred(), "ws-agent-view ServiceAccount must be provisioned")
		_, err = env.Kube.CoreV1().ServiceAccounts(wsName).Get(ctx, naming.ServiceAccountAgentRunner, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred(), "ws-agent-runner ServiceAccount must be provisioned")

		agentUsername := "system:serviceaccount:" + wsName + ":" + naming.ServiceAccountAgentRunner
		sarPatchScale, err := env.Kube.AuthorizationV1().SubjectAccessReviews().Create(ctx, &authzv1.SubjectAccessReview{
			Spec: authzv1.SubjectAccessReviewSpec{
				User: agentUsername,
				ResourceAttributes: &authzv1.ResourceAttributes{
					Namespace:   wsName,
					Group:       "apps",
					Resource:    "deployments",
					Subresource: "scale",
					Verb:        "patch",
				},
			},
		}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(sarPatchScale.Status.Allowed).To(BeFalse(), "ws-agent-runner must not be granted patch on deployments/scale")

		if env.Capabilities.HasCilium {
			cnpClient := env.Dynamic.Resource(gvrCiliumNP).Namespace(wsName)
			_, err = cnpClient.Get(ctx, naming.NamespaceAgentKubeAPICNPName, metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred(), "CiliumNetworkPolicy/namespace-agent-kubeapi must exist")

			tamperPatch := []byte(`{"specs":[{"endpointSelector":{"matchLabels":{"tampered":"true"}},"egress":[{"toEntities":["none"]}]}]}`)
			_, err = cnpClient.Patch(ctx, naming.NamespaceAgentKubeAPICNPName, types.MergePatchType, tamperPatch, metav1.PatchOptions{})
			Expect(err).NotTo(HaveOccurred())

			Eventually(func(g Gomega) {
				cur, getErr := cnpClient.Get(ctx, naming.NamespaceAgentKubeAPICNPName, metav1.GetOptions{})
				g.Expect(getErr).NotTo(HaveOccurred())
				raw, _ := cur.MarshalJSON()
				g.Expect(string(raw)).To(ContainSubstring(naming.LabelAgentKubeAPIAccess))
				g.Expect(string(raw)).NotTo(ContainSubstring(`"tampered"`))
			}, fastTimeout, pollInterval).Should(Succeed(), "controller must heal drift in top-level CiliumNetworkPolicy specs")
		}

		By("2. Minting a real Pod-bound ws-agent-runner JWT and verifying Webhook + VAP anti-explosion guardrails")
		_, err = env.Kube.CoreV1().Secrets(wsName).Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "tenant-secret-e2e"},
			StringData: map[string]string{"pass": "supersecret"},
		}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())

		var hostPod *corev1.Pod
		if env.Capabilities.HasDevBox {
			parentBox, boxErr := env.Dynamic.Resource(gvrDevBox).Namespace(wsName).Create(ctx, &unstructured.Unstructured{
				Object: map[string]any{
					"apiVersion": "devbox.scclabs.dev/v1alpha1",
					"kind":       "DevBox",
					"metadata": map[string]any{
						"name":      "agent-host-box",
						"namespace": wsName,
					},
					"spec": map[string]any{
						"image":        env.SafeImage(),
						"desiredState": "Stopped",
					},
				},
			}, metav1.CreateOptions{})
			Expect(boxErr).NotTo(HaveOccurred(), "creating backing Stopped DevBox CR for agent host Pod must succeed")
			DeferCleanup(func() {
				_ = env.Dynamic.Resource(gvrDevBox).Namespace(wsName).Delete(context.Background(), parentBox.GetName(), metav1.DeleteOptions{})
			})

			devboxKube, _, impErr := env.ImpersonateClients("system:serviceaccount:devbox-system:devbox-controller-manager")
			Expect(impErr).NotTo(HaveOccurred())
			// Without a DevBox controller ownerReference, even devbox-system cannot mount ws-agent-runner.
			_, err = devboxKube.CoreV1().Pods(wsName).Create(ctx, &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "agent-host-unowned"},
				Spec: corev1.PodSpec{
					ServiceAccountName: naming.ServiceAccountAgentRunner,
					Containers:         []corev1.Container{{Name: "devbox", Image: env.SafeImage()}},
				},
			}, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
			Expect(err).To(HaveOccurred(), "devbox-system Pod without DevBox ownerReference must not mount ws-agent-runner")

			// Real DevBox-owned Pod from devbox-system mounting ws-agent-runner is allowed and stamped agent-kubeapi=true.
			hostPod, err = devboxKube.CoreV1().Pods(wsName).Create(ctx, &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: "agent-host-pod",
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "devbox.scclabs.dev/v1alpha1",
						Kind:       "DevBox",
						Name:       parentBox.GetName(),
						UID:        parentBox.GetUID(),
						Controller: new(true),
					}},
				},
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: new(int64(1)),
					ServiceAccountName:            naming.ServiceAccountAgentRunner,
					Containers: []corev1.Container{{
						Name:    "devbox",
						Image:   env.SafeImage(),
						Command: []string{"sh", "-c", "sleep 3600"},
					}},
				},
			}, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred(), "DevBox-owned Pod mounting ws-agent-runner must be allowed")
		} else {
			trustedKube, _, impErr := env.ImpersonateClients("system:serviceaccount:" + env.Namespace + ":workspace-controller-manager")
			Expect(impErr).NotTo(HaveOccurred())
			hostPod, err = trustedKube.CoreV1().Pods(wsName).Create(ctx, &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "agent-host-pod"},
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: new(int64(1)),
					ServiceAccountName:            naming.ServiceAccountAgentRunner,
					Containers: []corev1.Container{{
						Name:    "devbox",
						Image:   env.SafeImage(),
						Command: []string{"sh", "-c", "sleep 3600"},
					}},
				},
			}, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred(), "trusted controller Pod mounting ws-agent-runner must be allowed")
		}
		Expect(hostPod.Labels[naming.LabelAgentKubeAPIAccess]).To(Equal("true"), "DevBox-owned Pod mounting ws-agent-runner must be stamped agent-kubeapi=true")

		expSecs := int64(900)
		tr, err := env.Kube.CoreV1().ServiceAccounts(wsName).CreateToken(ctx, naming.ServiceAccountAgentRunner, &authv1.TokenRequest{
			Spec: authv1.TokenRequestSpec{
				ExpirationSeconds: &expSecs,
				BoundObjectRef: &authv1.BoundObjectReference{
					Kind:       "Pod",
					APIVersion: "v1",
					Name:       hostPod.Name,
					UID:        hostPod.UID,
				},
			},
		}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())

		agentCfg := rest.AnonymousClientConfig(env.RestConfig)
		agentCfg.BearerToken = tr.Status.Token
		agentKube, err := kubernetes.NewForConfig(agentCfg)
		Expect(err).NotTo(HaveOccurred())

		// Compliant Pod is allowed with automountServiceAccountToken=false and agent-owner-pod auto-stamped.
		okPod, err := agentKube.CoreV1().Pods(wsName).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "agent-ok-pod"},
			Spec: corev1.PodSpec{
				TerminationGracePeriodSeconds: new(int64(1)),
				Containers: []corev1.Container{{
					Name:    "worker",
					Image:   env.SafeImage(),
					Command: []string{"sh", "-c", "sleep 3600"},
				}},
			},
		}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred(), "compliant ws-agent-runner Pod must be allowed")
		Expect(okPod.Spec.AutomountServiceAccountToken).NotTo(BeNil())
		Expect(*okPod.Spec.AutomountServiceAccountToken).To(BeFalse(), "automountServiceAccountToken=false must be auto-injected")
		Expect(okPod.Labels[naming.LabelAgentOwnerPod]).To(Equal(hostPod.Name), "agent-owner-pod must be stamped from bound Pod JWT")

		// Secret volume, secretKeyRef env, ephemeral PVC, and CronJob parallelism>4 must all be denied.
		_, err = agentKube.CoreV1().Pods(wsName).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "agent-bad-secvol"},
			Spec: corev1.PodSpec{
				Volumes:    []corev1.Volume{{Name: "s", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "tenant-secret-e2e"}}}},
				Containers: []corev1.Container{{Name: "w", Image: env.SafeImage()}},
			},
		}, metav1.CreateOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "ws-agent-runner Secret volume must be denied: %v", err)

		_, err = agentKube.CoreV1().Pods(wsName).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "agent-bad-secenv"},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:  "w",
					Image: env.SafeImage(),
					Env: []corev1.EnvVar{{
						Name:      "PASS",
						ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "tenant-secret-e2e"}, Key: "pass"}},
					}},
				}},
			},
		}, metav1.CreateOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "ws-agent-runner secretKeyRef env must be denied: %v", err)

		_, err = agentKube.CoreV1().Pods(wsName).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "agent-bad-ephemeral"},
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{{
					Name: "eph",
					VolumeSource: corev1.VolumeSource{Ephemeral: &corev1.EphemeralVolumeSource{
						VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{
							Spec: corev1.PersistentVolumeClaimSpec{
								AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
								Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
							},
						},
					}},
				}},
				Containers: []corev1.Container{{Name: "w", Image: env.SafeImage()}},
			},
		}, metav1.CreateOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "ws-agent-runner generic ephemeral PVC must be denied: %v", err)

		_, err = agentKube.BatchV1().CronJobs(wsName).Create(ctx, &batchv1.CronJob{
			ObjectMeta: metav1.ObjectMeta{Name: "agent-bad-cron"},
			Spec: batchv1.CronJobSpec{
				Schedule: "*/5 * * * *",
				JobTemplate: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						Parallelism: new(int32(10)),
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								RestartPolicy: corev1.RestartPolicyNever,
								Containers:    []corev1.Container{{Name: "w", Image: env.SafeImage()}},
							},
						},
					},
				},
			},
		}, metav1.CreateOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "ws-agent-runner CronJob with parallelism=10 must be denied: %v", err)

		// Compliant Deployment allowed, /scale update blocked by RBAC.
		_, err = agentKube.AppsV1().Deployments(wsName).Create(ctx, &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "agent-ok-dep"},
			Spec: appsv1.DeploymentSpec{
				Replicas: new(int32(1)),
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "agent-ok-dep"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "agent-ok-dep"}},
					Spec: corev1.PodSpec{
						TerminationGracePeriodSeconds: new(int64(1)),
						Containers:                    []corev1.Container{{Name: "w", Image: env.SafeImage(), Command: []string{"sh", "-c", "sleep 3600"}}},
					},
				},
			},
		}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred(), "compliant ws-agent-runner Deployment must be allowed")

		_, err = agentKube.AppsV1().Deployments(wsName).UpdateScale(ctx, "agent-ok-dep", &autoscalingv1.Scale{
			ObjectMeta: metav1.ObjectMeta{Name: "agent-ok-dep", Namespace: wsName},
			Spec:       autoscalingv1.ScaleSpec{Replicas: 4},
		}, metav1.UpdateOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "ws-agent-runner /scale update must be denied by RBAC: %v", err)

		// H-02: ws-agent-runner StatefulSet with volumeClaimTemplates must be denied.
		_, err = agentKube.AppsV1().StatefulSets(wsName).Create(ctx, &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: "agent-bad-sts-vct"},
			Spec: appsv1.StatefulSetSpec{
				ServiceName: "agent-bad-sts-vct",
				Selector:    &metav1.LabelSelector{MatchLabels: map[string]string{"app": "agent-bad-sts-vct"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "agent-bad-sts-vct"}},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "w", Image: env.SafeImage()}},
					},
				},
				VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{
					ObjectMeta: metav1.ObjectMeta{Name: "data"},
					Spec: corev1.PersistentVolumeClaimSpec{
						AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
						Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
					},
				}},
			},
		}, metav1.CreateOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "ws-agent-runner StatefulSet volumeClaimTemplates must be denied: %v", err)

		// H-03: ws-agent-runner ConfigMap ownership isolation (must carry agent-owner-pod; cannot delete tenant ConfigMap).
		_, err = env.Kube.CoreV1().ConfigMaps(wsName).Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: "tenant-cm-e2e"},
			Data:       map[string]string{"owner": "tenant"},
		}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())

		err = agentKube.CoreV1().ConfigMaps(wsName).Delete(ctx, "tenant-cm-e2e", metav1.DeleteOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "ws-agent-runner must be denied deleting unowned tenant ConfigMap: %v", err)

		_, err = agentKube.CoreV1().ConfigMaps(wsName).Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: "agent-unlabelled-cm"},
			Data:       map[string]string{"k": "v"},
		}, metav1.CreateOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "ws-agent-runner must be denied creating ConfigMap without agent-owner-pod: %v", err)

		ownedCM, err := agentKube.CoreV1().ConfigMaps(wsName).Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "agent-owned-cm",
				Labels: map[string]string{naming.LabelAgentOwnerPod: hostPod.Name},
			},
			Data: map[string]string{"k": "v"},
		}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred(), "ws-agent-runner creating ConfigMap with matching agent-owner-pod must be allowed")
		Expect(ownedCM.Labels[naming.LabelAgentOwnerPod]).To(Equal(hostPod.Name))

		By("3. Verifying tenant-policy locks queue-name and instance-type on Pod UPDATE")
		_, err = agentKube.CoreV1().Pods(wsName).Patch(ctx, okPod.Name, types.MergePatchType,
			[]byte(`{"metadata":{"labels":{"kueue.x-k8s.io/queue-name":"spot"}}}`), metav1.PatchOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "Pod UPDATE mutating queue-name must be denied: %v", err)

		_, err = agentKube.CoreV1().Pods(wsName).Patch(ctx, okPod.Name, types.MergePatchType,
			[]byte(`{"metadata":{"labels":{"workspace.scclabs.dev/instance-type":"cpu-2c"}}}`), metav1.PatchOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "Pod UPDATE mutating instance-type must be denied: %v", err)
		Expect(strings.ToLower(err.Error())).To(ContainSubstring("instance-type"))

		By("4. Verifying enforceSecurityPolicy=false with agentAccess=Runner keeps webhook-mutate=true and flags audit")
		Expect(retryOnConflict(ctx, func() error {
			var cur workspacev1alpha1.Workspace
			if getErr := env.Client.Get(ctx, types.NamespacedName{Name: wsName}, &cur); getErr != nil {
				return getErr
			}
			cur.Spec.EnforceSecurityPolicy = new(false)
			return env.Client.Update(ctx, &cur)
		})).To(Succeed())

		Eventually(func(g Gomega) {
			nsObj, getErr := env.Kube.CoreV1().Namespaces().Get(ctx, wsName, metav1.GetOptions{})
			g.Expect(getErr).NotTo(HaveOccurred())
			g.Expect(nsObj.Labels[naming.LabelSecurityPolicy]).To(BeEmpty())
			g.Expect(nsObj.Labels[naming.LabelWebhookMutate]).To(Equal("true"), "webhook-mutate=true must remain set while agentAccess=Runner")
		}, fastTimeout, pollInterval).Should(Succeed())

		auditOut, _, err := env.RunCLI(ctx, "audit", "--format", "table")
		Expect(err).NotTo(HaveOccurred())
		Expect(auditOut).To(ContainSubstring("MissingSecurityPolicy"))
		Expect(auditOut).To(ContainSubstring("AgentRunnerWithoutSecurityPolicy"))
	})
})
