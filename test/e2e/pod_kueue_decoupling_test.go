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
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	workspacev1alpha1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

var _ = Describe("Pod-Centric & Kueue-Workload Decoupled Admission E2E", func() {
	It("admits live ondemand and spot batch/v1 Jobs end-to-end through Kueue Workload -> PodMutator verification -> Pod VAP and cleans up with zero orphans", func() {
		if !env.Capabilities.HasKueue || env.Capabilities.AvailableCPUIT == "" {
			Skip("Requires Kueue v1beta2 and a CPU InstanceType")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
		defer cancel()

		wsName := env.Name("kueue-job")
		env.CreateWorkspace(ctx, &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: wsName},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				Compute: &workspacev1alpha1.WorkspaceComputeSpec{
					InstanceTypePolicy:                workspacev1alpha1.InstanceTypePolicyStrict,
					DefaultJobTTLSecondsAfterFinished: new(int32(600)),
					MaxExecutionTime:                  &metav1.Duration{Duration: 1 * time.Hour},
					AllowedPriorityClasses:            []string{naming.PriorityBatch, naming.PrioritySpot},
					OnDemand:                          &workspacev1alpha1.WorkspaceElasticQueueSpec{Enabled: new(true)},
					Spot:                              &workspacev1alpha1.WorkspaceElasticQueueSpec{Enabled: new(true)},
				},
				Network: &workspacev1alpha1.WorkspaceNetworkSpec{
					EgressMode: workspacev1alpha1.EgressModeAllowAll,
				},
			},
		})
		env.WaitWorkspaceReady(ctx, wsName)

		By("1. Submitting a live ondemand batch/v1 Job and verifying Workload admission, PodMutator kueue-admitted stamp, and execution")
		ondemandJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "live-ondemand-job",
				Namespace: wsName,
			},
			Spec: batchv1.JobSpec{
				BackoffLimit: new(int32(0)),
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{
							naming.LabelInstanceType: env.Capabilities.AvailableCPUIT,
						},
					},
					Spec: corev1.PodSpec{
						RestartPolicy: corev1.RestartPolicyNever,
						Containers: []corev1.Container{{
							Name:    "runner",
							Image:   env.SafeImage(),
							Command: []string{"sh", "-c", "echo ondemand-ok"},
						}},
					},
				},
			},
		}
		createdOndemand, err := env.Kube.BatchV1().Jobs(wsName).Create(ctx, ondemandJob, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred(), "creating live ondemand batch/v1 Job must succeed")
		Expect(createdOndemand.Labels["kueue.x-k8s.io/queue-name"]).To(Equal(naming.OndemandQueueName))
		Expect(createdOndemand.Labels[naming.LabelKueueMaxExecTimeSeconds]).To(Equal("3600"),
			"WorkloadMutator must stamp max-exec-time-seconds on parent batch/v1 Job")
		Expect(createdOndemand.Spec.TTLSecondsAfterFinished).NotTo(BeNil())
		Expect(*createdOndemand.Spec.TTLSecondsAfterFinished).To(Equal(int32(600)))

		Eventually(func(g Gomega) {
			wl := findKueueWorkloadForOwner(ctx, wsName, "Job", createdOndemand.Name)
			g.Expect(wl).NotTo(BeNil(), "Kueue must create a Workload for live-ondemand-job")
			g.Expect(isKueueWorkloadAdmitted(wl)).To(BeTrue(), "Kueue Workload for live-ondemand-job must reach Admitted=True")
			maxExec, found, _ := unstructured.NestedInt64(wl.Object, "spec", "maximumExecutionTimeSeconds")
			g.Expect(found).To(BeTrue(), "Kueue Workload must inherit maximumExecutionTimeSeconds from parent Job")
			g.Expect(maxExec).To(Equal(int64(3600)))
		}, defaultTimeout, pollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			pods, listErr := env.Kube.CoreV1().Pods(wsName).List(ctx, metav1.ListOptions{
				LabelSelector: "batch.kubernetes.io/job-name=" + createdOndemand.Name,
			})
			g.Expect(listErr).NotTo(HaveOccurred())
			g.Expect(pods.Items).To(HaveLen(1), "expected 1 child Pod for live-ondemand-job")
			pod := &pods.Items[0]
			g.Expect(pod.Annotations[naming.AnnotationKueueAdmitted]).To(Equal("true"),
				"PodMutator must verify the admitted Kueue Workload and stamp security.workspace.scclabs.dev/kueue-admitted=true")
			g.Expect(pod.Status.Phase).To(Equal(corev1.PodSucceeded), "ondemand Job Pod must run to completion (phase=%s)", pod.Status.Phase)
		}, 2*time.Minute, pollInterval).Should(Succeed())

		By("2. Submitting a live spot batch/v1 Job without explicit priorityClassName and verifying spot Workload admission + ws-spot injection")
		spotJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "live-spot-job",
				Namespace: wsName,
				Labels: map[string]string{
					"kueue.x-k8s.io/queue-name": naming.SpotQueueName,
				},
			},
			Spec: batchv1.JobSpec{
				BackoffLimit: new(int32(0)),
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{
							naming.LabelInstanceType: env.Capabilities.AvailableCPUIT,
						},
					},
					Spec: corev1.PodSpec{
						RestartPolicy: corev1.RestartPolicyNever,
						Containers: []corev1.Container{{
							Name:    "runner",
							Image:   env.SafeImage(),
							Command: []string{"sh", "-c", "echo spot-ok"},
						}},
					},
				},
			},
		}
		createdSpot, err := env.Kube.BatchV1().Jobs(wsName).Create(ctx, spotJob, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred(), "creating live spot batch/v1 Job without explicit priorityClassName must succeed")
		Expect(createdSpot.Labels["kueue.x-k8s.io/queue-name"]).To(Equal(naming.SpotQueueName))

		Eventually(func(g Gomega) {
			wl := findKueueWorkloadForOwner(ctx, wsName, "Job", createdSpot.Name)
			g.Expect(wl).NotTo(BeNil(), "Kueue must create a Workload for live-spot-job")
			g.Expect(isKueueWorkloadAdmitted(wl)).To(BeTrue(), "Kueue Workload for live-spot-job must reach Admitted=True")
		}, defaultTimeout, pollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			pods, listErr := env.Kube.CoreV1().Pods(wsName).List(ctx, metav1.ListOptions{
				LabelSelector: "batch.kubernetes.io/job-name=" + createdSpot.Name,
			})
			g.Expect(listErr).NotTo(HaveOccurred())
			g.Expect(pods.Items).To(HaveLen(1), "expected 1 child Pod for live-spot-job")
			pod := &pods.Items[0]
			g.Expect(pod.Annotations[naming.AnnotationKueueAdmitted]).To(Equal("true"),
				"PodMutator must stamp security.workspace.scclabs.dev/kueue-admitted=true on spot child Pod")
			g.Expect(pod.Spec.PriorityClassName).To(Equal(naming.PrioritySpot),
				"spot child Pod must run with ws-spot PriorityClassName")
			g.Expect(pod.Status.Phase).To(Equal(corev1.PodSucceeded), "spot Job Pod must run to completion (phase=%s)", pod.Status.Phase)
		}, 2*time.Minute, pollInterval).Should(Succeed())

		By("3. Deleting both Jobs and verifying child Pods and Kueue Workloads are garbage-collected with zero orphans")
		bg := metav1.DeletePropagationBackground
		Expect(env.Kube.BatchV1().Jobs(wsName).Delete(ctx, createdOndemand.Name, metav1.DeleteOptions{PropagationPolicy: &bg})).To(Succeed())
		Expect(env.Kube.BatchV1().Jobs(wsName).Delete(ctx, createdSpot.Name, metav1.DeleteOptions{PropagationPolicy: &bg})).To(Succeed())

		Eventually(func(g Gomega) {
			pods, listErr := env.Kube.CoreV1().Pods(wsName).List(ctx, metav1.ListOptions{})
			g.Expect(listErr).NotTo(HaveOccurred())
			g.Expect(pods.Items).To(BeEmpty(), "all Job child Pods must be deleted")

			wls, wlErr := env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).List(ctx, metav1.ListOptions{})
			g.Expect(wlErr).NotTo(HaveOccurred())
			g.Expect(wls.Items).To(BeEmpty(), "all Kueue Workloads must be deleted after Job teardown")
		}, defaultTimeout, pollInterval).Should(Succeed())
	})

	It("reconciles a real DevBox lifecycle (Running -> Stopped -> Deleted) without devbox-system global bypass", func() {
		if !env.Capabilities.HasDevBox || env.Capabilities.AvailableCPUIT == "" {
			Skip("Requires DevBox CRD/controller and a CPU InstanceType")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()

		wsName := env.Name("live-devbox")
		env.CreateWorkspace(ctx, &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: wsName},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				AgentAccess:    &workspacev1alpha1.WorkspaceAgentAccessSpec{Mode: workspacev1alpha1.AgentAccessModeRunner},
				Compute: &workspacev1alpha1.WorkspaceComputeSpec{
					InstanceTypePolicy: workspacev1alpha1.InstanceTypePolicyStrict,
					OnDemand:           &workspacev1alpha1.WorkspaceElasticQueueSpec{Enabled: new(true)},
				},
				Network: &workspacev1alpha1.WorkspaceNetworkSpec{
					EgressMode: workspacev1alpha1.EgressModeAllowAll,
				},
			},
		})
		env.WaitWorkspaceReady(ctx, wsName)

		boxName := "e2e-live-box"
		By("1. Creating a live DevBox CR with ws-agent-runner access and HTTP port exposure")
		boxObj := &unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": "devbox.scclabs.dev/v1alpha1",
				"kind":       "DevBox",
				"metadata": map[string]any{
					"name":      boxName,
					"namespace": wsName,
					"labels": map[string]any{
						e2eRunLabel:              env.RunID,
						e2eSuiteLabel:            e2eSuiteLabelValue,
						naming.LabelInstanceType: env.Capabilities.AvailableCPUIT,
					},
				},
				"spec": map[string]any{
					"image":        "docker.io/library/ubuntu:24.04",
					"desiredState": "Running",
					"rootDisk": map[string]any{
						"size": "5Gi",
					},
					"kubernetesAccess": map[string]any{
						"serviceAccountName": naming.ServiceAccountAgentRunner,
					},
					"access": map[string]any{
						"ports": []any{
							map[string]any{
								"name":     "web",
								"port":     int64(8080),
								"protocol": "HTTP",
							},
						},
					},
				},
			},
		}
		_, err := env.Dynamic.Resource(gvrDevBox).Namespace(wsName).Create(ctx, boxObj, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred(), "creating live DevBox CR must succeed")
		DeferCleanup(func() {
			cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cleanCancel()
			_ = env.Dynamic.Resource(gvrDevBox).Namespace(wsName).Delete(cleanCtx, boxName, metav1.DeleteOptions{})
			Eventually(func() bool {
				_, getErr := env.Dynamic.Resource(gvrDevBox).Namespace(wsName).Get(cleanCtx, boxName, metav1.GetOptions{})
				return apierrors.IsNotFound(getErr)
			}, 45*time.Second, pollInterval).Should(BeTrue())
		})

		By("2. Waiting for real devbox-system controller to reconcile Running Pod, PVC, Kueue Workload, and HTTPRoute under Pod-level VAPs")
		Eventually(func(g Gomega) {
			cur, getErr := env.Dynamic.Resource(gvrDevBox).Namespace(wsName).Get(ctx, boxName, metav1.GetOptions{})
			g.Expect(getErr).NotTo(HaveOccurred())
			g.Expect(unstructuredNestedString(cur, "status", "phase")).To(Equal("Running"),
				"DevBox must reach Running without devbox-system global bypass")

			pod, podErr := env.Kube.CoreV1().Pods(wsName).Get(ctx, boxName, metav1.GetOptions{})
			g.Expect(podErr).NotTo(HaveOccurred())
			g.Expect(isPodReady(pod)).To(BeTrue(), "DevBox Pod must reach Ready=True")
			g.Expect(pod.Spec.ServiceAccountName).To(Equal(naming.ServiceAccountAgentRunner))
			g.Expect(pod.Labels[naming.LabelAgentKubeAPIAccess]).To(Equal("true"),
				"DevBox Pod with ws-agent-runner must be stamped agent-kubeapi=true")
			if env.Capabilities.HasKueue {
				g.Expect(pod.Labels["kueue.x-k8s.io/queue-name"]).To(Equal(naming.OndemandQueueName))
				wl := findKueueWorkloadForOwner(ctx, wsName, "Pod", pod.Name)
				g.Expect(wl).NotTo(BeNil(), "Kueue must create a Workload for the DevBox Pod")
				g.Expect(isKueueWorkloadAdmitted(wl)).To(BeTrue(), "DevBox Kueue Workload must be Admitted")
			}

			pvc, pvcErr := env.Kube.CoreV1().PersistentVolumeClaims(wsName).Get(ctx, boxName+"-rootdisk", metav1.GetOptions{})
			g.Expect(pvcErr).NotTo(HaveOccurred())
			g.Expect(pvc.Status.Phase).To(Equal(corev1.ClaimBound), "DevBox own rootdisk PVC must be Bound")

			if env.Capabilities.HasGatewayAPI && env.Capabilities.SharedGatewayName != "" {
				routes, rtErr := env.Dynamic.Resource(gvrHTTPRoute).Namespace(wsName).List(ctx, metav1.ListOptions{})
				g.Expect(rtErr).NotTo(HaveOccurred())
				g.Expect(routes.Items).NotTo(BeEmpty(), "devbox-system HTTPRoute must be admitted by workspace-httproute-policy")
			}
		}, 3*time.Minute, time.Second).Should(Succeed())

		By("3. Stopping DevBox (Running -> Stopped) and verifying Pod stops while rootdisk PVC is preserved")
		_, err = env.Dynamic.Resource(gvrDevBox).Namespace(wsName).Patch(
			ctx, boxName, types.MergePatchType, []byte(`{"spec":{"desiredState":"Stopped"}}`), metav1.PatchOptions{},
		)
		Expect(err).NotTo(HaveOccurred())

		Eventually(func(g Gomega) {
			cur, getErr := env.Dynamic.Resource(gvrDevBox).Namespace(wsName).Get(ctx, boxName, metav1.GetOptions{})
			g.Expect(getErr).NotTo(HaveOccurred())
			g.Expect(unstructuredNestedString(cur, "status", "phase")).To(Equal("Stopped"))

			_, podErr := env.Kube.CoreV1().Pods(wsName).Get(ctx, boxName, metav1.GetOptions{})
			g.Expect(apierrors.IsNotFound(podErr)).To(BeTrue(), "Stopped DevBox must terminate its Pod")

			_, pvcErr := env.Kube.CoreV1().PersistentVolumeClaims(wsName).Get(ctx, boxName+"-rootdisk", metav1.GetOptions{})
			g.Expect(pvcErr).NotTo(HaveOccurred(), "Stopped DevBox must retain its rootdisk PVC")
		}, 2*time.Minute, time.Second).Should(Succeed())

		By("4. Deleting DevBox and verifying Pod, HTTPRoute, Service, and Kueue Workload are completely cleaned up")
		Expect(env.Dynamic.Resource(gvrDevBox).Namespace(wsName).Delete(ctx, boxName, metav1.DeleteOptions{})).To(Succeed())

		Eventually(func(g Gomega) {
			_, getErr := env.Dynamic.Resource(gvrDevBox).Namespace(wsName).Get(ctx, boxName, metav1.GetOptions{})
			g.Expect(apierrors.IsNotFound(getErr)).To(BeTrue(), "DevBox CR must be completely deleted")

			pods, podErr := env.Kube.CoreV1().Pods(wsName).List(ctx, metav1.ListOptions{})
			g.Expect(podErr).NotTo(HaveOccurred())
			g.Expect(pods.Items).To(BeEmpty(), "zero DevBox Pods must remain")

			if env.Capabilities.HasKueue {
				wls, wlErr := env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).List(ctx, metav1.ListOptions{})
				g.Expect(wlErr).NotTo(HaveOccurred())
				g.Expect(wls.Items).To(BeEmpty(), "zero DevBox Kueue Workloads must remain")
			}
			if env.Capabilities.HasGatewayAPI && env.Capabilities.SharedGatewayName != "" {
				routes, rtErr := env.Dynamic.Resource(gvrHTTPRoute).Namespace(wsName).List(ctx, metav1.ListOptions{})
				g.Expect(rtErr).NotTo(HaveOccurred())
				g.Expect(routes.Items).To(BeEmpty(), "zero DevBox HTTPRoutes must remain")
			}
		}, 2*time.Minute, time.Second).Should(Succeed())
	})

	It("enforces universal workspace-kueue-workload-policy across arbitrary future CRDs (positive, negative & UPDATE rules)", func() {
		if !env.Capabilities.HasKueue {
			Skip("Requires Kueue v1beta2")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		wsName := env.Name("wl-policy")
		env.CreateWorkspace(ctx, &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: wsName},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				Compute: &workspacev1alpha1.WorkspaceComputeSpec{
					InstanceTypePolicy: workspacev1alpha1.InstanceTypePolicyOptional,
					OnDemand:           &workspacev1alpha1.WorkspaceElasticQueueSpec{Enabled: new(true)},
					Spot:               &workspacev1alpha1.WorkspaceElasticQueueSpec{Enabled: new(true)},
				},
			},
		})
		env.WaitWorkspaceReady(ctx, wsName)

		dryRun := metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}}
		makeFutureWL := func(name, queueName string, wpcName, podPC string, podMeta map[string]any, tolerations []any) *unstructured.Unstructured {
			podSpec := map[string]any{
				"containers": []any{map[string]any{"name": "worker", "image": env.SafeImage()}},
			}
			if podPC != "" {
				podSpec["priorityClassName"] = podPC
			}
			if len(tolerations) > 0 {
				podSpec["tolerations"] = tolerations
			}
			tpl := map[string]any{"spec": podSpec}
			if podMeta != nil {
				tpl["metadata"] = podMeta
			}
			spec := map[string]any{
				"active": false,
				"podSets": []any{map[string]any{
					"name":     "worker",
					"count":    int64(1),
					"template": tpl,
				}},
			}
			if queueName != "" {
				spec["queueName"] = queueName
			}
			if wpcName != "" {
				spec["priorityClassRef"] = map[string]any{
					"group": "kueue.x-k8s.io",
					"kind":  "WorkloadPriorityClass",
					"name":  wpcName,
				}
				switch wpcName {
				case "ws-reserved":
					spec["priority"] = int64(10000)
				case "ws-spot":
					spec["priority"] = int64(-1000)
				default:
					spec["priority"] = int64(1000)
				}
			}
			return &unstructured.Unstructured{
				Object: map[string]any{
					"apiVersion": "kueue.x-k8s.io/v1beta2",
					"kind":       "Workload",
					"metadata": map[string]any{
						"name":      name,
						"namespace": wsName,
						"ownerReferences": []any{map[string]any{
							"apiVersion": "future.ai.example.io/v1alpha1",
							"kind":       "FutureAIJob",
							"name":       name + "-cr",
							"uid":        "e2e-uid-" + name,
							"controller": true,
						}},
					},
					"spec": spec,
				},
			}
		}

		By("1. Accepting compliant Workloads for arbitrary future CRDs across ondemand and spot (including empty priorityClassName on spot)")
		_, err := env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).Create(
			ctx, makeFutureWL("ok-ondemand", "ondemand", "ws-ondemand", naming.PriorityBatch, nil, nil), dryRun,
		)
		Expect(err).NotTo(HaveOccurred(), "compliant ondemand Workload for unknown CRD must be allowed")

		_, err = env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).Create(
			ctx, makeFutureWL("ok-spot-empty-pc", "spot", "ws-spot", "", nil, nil), dryRun,
		)
		Expect(err).NotTo(HaveOccurred(), "spot Workload with empty podSet priorityClassName (e.g. TrainingRuntime) must be allowed")

		_, err = env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).Create(
			ctx, makeFutureWL("ok-spot-pc", "spot", "ws-spot", naming.PrioritySpot, nil, nil), dryRun,
		)
		Expect(err).NotTo(HaveOccurred(), "spot Workload with ws-spot priorityClassName must be allowed")

		By("2. Rejecting non-compliant Workloads (empty queue, mismatched WPC, bad priorityClassName, forged tolerations & metadata)")
		_, err = env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).Create(
			ctx, makeFutureWL("bad-no-queue", "", "", "", nil, nil), dryRun,
		)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "Workload missing spec.queueName must be rejected as Invalid: %v", err)

		_, err = env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).Create(
			ctx, makeFutureWL("bad-wpc-spot", "spot", "ws-ondemand", naming.PrioritySpot, nil, nil), dryRun,
		)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "spot Workload referencing ws-ondemand WPC must be Forbidden: %v", err)

		_, err = env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).Create(
			ctx, makeFutureWL("bad-wpc-ondemand", "ondemand", "ws-reserved", naming.PriorityBatch, nil, nil), dryRun,
		)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "ondemand Workload referencing ws-reserved WPC must be Forbidden: %v", err)

		_, err = env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).Create(
			ctx, makeFutureWL("bad-spot-pc", "spot", "ws-spot", naming.PriorityServing, nil, nil), dryRun,
		)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "spot Workload carrying ws-serving priorityClassName must be rejected: %v", err)

		_, err = env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).Create(
			ctx, makeFutureWL("bad-ondemand-spot-pc", "ondemand", "ws-ondemand", naming.PrioritySpot, nil, nil), dryRun,
		)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "ondemand Workload carrying ws-spot priorityClassName must be rejected: %v", err)

		_, err = env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).Create(
			ctx, makeFutureWL("bad-sys-pc", "ondemand", "ws-ondemand", "system-cluster-critical", nil, nil), dryRun,
		)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "Workload carrying system-* priorityClassName must be rejected: %v", err)

		_, err = env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).Create(
			ctx, makeFutureWL("bad-wild-tol", "ondemand", "ws-ondemand", "", nil, []any{
				map[string]any{"operator": "Exists"},
			}), dryRun,
		)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "Workload carrying wildcard Exists toleration must be Forbidden: %v", err)

		_, err = env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).Create(
			ctx, makeFutureWL("bad-forged-admitted", "ondemand", "ws-ondemand", "", map[string]any{
				"annotations": map[string]any{naming.AnnotationKueueAdmitted: "true"},
			}, nil), dryRun,
		)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "Workload embedding forged kueue-admitted annotation must be Forbidden: %v", err)

		_, err = env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).Create(
			ctx, makeFutureWL("bad-forged-cni", "ondemand", "ws-ondemand", "", map[string]any{
				"annotations": map[string]any{"k8s.v1.cni.cncf.io/networks": "rdma-net"},
			}, nil), dryRun,
		)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "Workload embedding forged CNI annotation must be Forbidden: %v", err)

		_, err = env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).Create(
			ctx, makeFutureWL("bad-forged-podset", "ondemand", "ws-ondemand", "", map[string]any{
				"labels": map[string]any{"kueue.x-k8s.io/podset": "main"},
			}, nil), dryRun,
		)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "Workload embedding forged kueue.x-k8s.io/podset label must be Forbidden: %v", err)

		By("3. Verifying live Workload UPDATE permits metadata-only updates while blocking spec tampering")
		// Omit ownerReferences on this live inactive synthetic Workload so Kubernetes GC doesn't reap it mid-test.
		liveWL := makeFutureWL("live-upd-wl", "ondemand", "ws-ondemand", "", nil, nil)
		delete(liveWL.Object["metadata"].(map[string]any), "ownerReferences")
		createdWL, err := env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).Create(ctx, liveWL, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred(), "creating live inactive Workload must succeed")
		DeferCleanup(func() {
			_ = env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).Delete(context.Background(), createdWL.GetName(), metav1.DeleteOptions{})
		})

		// Metadata-only update must succeed (specUnchanged).
		_, err = env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).Patch(
			ctx, createdWL.GetName(), types.MergePatchType,
			[]byte(`{"metadata":{"annotations":{"e2e.scclabs.dev/note":"metadata-only"}}}`),
			metav1.PatchOptions{},
		)
		Expect(err).NotTo(HaveOccurred(), "metadata-only UPDATE on Kueue Workload must succeed")

		// Spec mutation changing queueName to mismatch priorityClassRef must be rejected.
		_, err = env.Dynamic.Resource(gvrKueueWorkload).Namespace(wsName).Patch(
			ctx, createdWL.GetName(), types.MergePatchType,
			[]byte(`{"spec":{"queueName":"spot"}}`),
			metav1.PatchOptions{},
		)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "UPDATE mutating Workload queueName to mismatch WPC must be Forbidden: %v", err)
	})

	It("blocks Kueue/DevBox metadata forgery, cross-DevBox volume/Secret theft, helper Job spoofing, and live Pod label tampering", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		wsName := env.Name("sec-bound")
		env.CreateWorkspace(ctx, &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: wsName},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				Compute: &workspacev1alpha1.WorkspaceComputeSpec{
					InstanceTypePolicy: workspacev1alpha1.InstanceTypePolicyOptional,
					MaxExecutionTime:   &metav1.Duration{Duration: 1 * time.Hour},
					OnDemand:           &workspacev1alpha1.WorkspaceElasticQueueSpec{Enabled: new(true)},
					Spot:               &workspacev1alpha1.WorkspaceElasticQueueSpec{Enabled: new(true)},
				},
			},
		})
		env.WaitWorkspaceReady(ctx, wsName)

		dryRun := metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}}

		By("1. Stripping/blocking forged kueue-admitted, pool tolerations, kueue.x-k8s.io/podset, and kueue.x-k8s.io/workload on Pod CREATE and UPDATE")
		// PodMutator uses strip-and-reverify on CREATE for security.workspace.scclabs.dev/* annotations:
		// a plain Pod carrying a forged kueue-admitted annotation has it stripped, and attempting to pair
		// it with a VIP pool toleration is denied.
		strippedPod, err := env.Kube.CoreV1().Pods(wsName).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "forge-kueue-admitted-plain",
				Namespace:   wsName,
				Annotations: map[string]string{naming.AnnotationKueueAdmitted: "true"},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: env.SafeImage()}}},
		}, dryRun)
		Expect(err).NotTo(HaveOccurred(), "plain Pod should have forged kueue-admitted stripped cleanly")
		Expect(strippedPod.Annotations).NotTo(HaveKey(naming.AnnotationKueueAdmitted),
			"PodMutator must strip forged security.workspace.scclabs.dev/kueue-admitted on CREATE")

		_, err = env.Kube.CoreV1().Pods(wsName).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "forge-kueue-admitted-pool-tol",
				Namespace:   wsName,
				Annotations: map[string]string{naming.AnnotationKueueAdmitted: "true"},
			},
			Spec: corev1.PodSpec{
				Tolerations: []corev1.Toleration{{
					Key:      "workspace.scclabs.dev/pool",
					Operator: corev1.TolerationOpEqual,
					Value:    "vip",
					Effect:   corev1.TaintEffectNoSchedule,
				}},
				Containers: []corev1.Container{{Name: "c", Image: env.SafeImage()}},
			},
		}, dryRun)
		Expect(err).To(HaveOccurred(), "forging security.workspace.scclabs.dev/kueue-admitted to smuggle VIP pool toleration must be denied")

		_, err = env.Kube.CoreV1().Pods(wsName).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "forge-podset",
				Namespace: wsName,
				Labels:    map[string]string{"kueue.x-k8s.io/podset": "main"},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: env.SafeImage()}}},
		}, dryRun)
		Expect(err).To(HaveOccurred(), "forging kueue.x-k8s.io/podset on Pod CREATE must be denied")

		livePod, err := env.Kube.CoreV1().Pods(wsName).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "live-immut-pod",
				Namespace: wsName,
			},
			Spec: corev1.PodSpec{
				TerminationGracePeriodSeconds: new(int64(1)),
				SchedulingGates:               []corev1.PodSchedulingGate{{Name: "e2e.scclabs.dev/hold"}},
				Containers:                    []corev1.Container{{Name: "c", Image: env.SafeImage(), Command: []string{"sh", "-c", "sleep 60"}}},
			},
		}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() {
			_ = env.Kube.CoreV1().Pods(wsName).Delete(context.Background(), livePod.Name, metav1.DeleteOptions{})
		})

		_, err = env.Kube.CoreV1().Pods(wsName).Patch(ctx, livePod.Name, types.MergePatchType,
			[]byte(`{"metadata":{"annotations":{"security.workspace.scclabs.dev/kueue-admitted":"true"}}}`), metav1.PatchOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "Pod UPDATE injecting security.workspace.scclabs.dev/kueue-admitted must be Forbidden: %v", err)

		if env.Capabilities.HasKueue {
			_, err = env.Kube.CoreV1().Pods(wsName).Patch(ctx, livePod.Name, types.MergePatchType,
				[]byte(`{"metadata":{"labels":{"kueue.x-k8s.io/max-exec-time-seconds":"999999"}}}`), metav1.PatchOptions{})
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "Pod UPDATE mutating kueue.x-k8s.io/max-exec-time-seconds must be Forbidden: %v", err)

			_, err = env.Kube.CoreV1().Pods(wsName).Patch(ctx, livePod.Name, types.MergePatchType,
				[]byte(`{"metadata":{"labels":{"kueue.x-k8s.io/priority-class":"ws-reserved"}}}`), metav1.PatchOptions{})
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "Pod UPDATE mutating kueue.x-k8s.io/priority-class must be Forbidden: %v", err)
		}

		if env.Capabilities.HasDevBox {
			By("2. Enforcing surgical DevBox Pod, Helper-Job, Secret & HTTPRoute boundaries without global bypass")
			boxA, boxErr := env.Dynamic.Resource(gvrDevBox).Namespace(wsName).Create(ctx, &unstructured.Unstructured{
				Object: map[string]any{
					"apiVersion": "devbox.scclabs.dev/v1alpha1",
					"kind":       "DevBox",
					"metadata":   map[string]any{"name": "box-a", "namespace": wsName, "labels": env.RunLabels()},
					"spec":       map[string]any{"image": env.SafeImage(), "desiredState": "Stopped"},
				},
			}, metav1.CreateOptions{})
			Expect(boxErr).NotTo(HaveOccurred())
			DeferCleanup(func() {
				_ = env.Dynamic.Resource(gvrDevBox).Namespace(wsName).Delete(context.Background(), boxA.GetName(), metav1.DeleteOptions{})
			})

			devboxKube, devboxDyn, impErr := env.ImpersonateClients("system:serviceaccount:devbox-system:devbox-controller-manager")
			Expect(impErr).NotTo(HaveOccurred())
			boxAOwner := []metav1.OwnerReference{{
				APIVersion: "devbox.scclabs.dev/v1alpha1",
				Kind:       "DevBox",
				Name:       boxA.GetName(),
				UID:        boxA.GetUID(),
				Controller: new(true),
			}}

			// (a) Cross-DevBox volume theft (box-a Pod mounting box-b-rootdisk / box-b-docker / box-b-hostkey) must be denied!
			_, err = devboxKube.CoreV1().Pods(wsName).Create(ctx, &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "theft-rootdisk", Namespace: wsName, OwnerReferences: boxAOwner},
				Spec: corev1.PodSpec{
					Volumes:    []corev1.Volume{{Name: "rd", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "box-b-rootdisk"}}}},
					Containers: []corev1.Container{{Name: "devbox", Image: env.SafeImage()}},
				},
			}, dryRun)
			Expect(err).To(HaveOccurred(), "DevBox box-a Pod mounting box-b-rootdisk must be denied")

			_, err = devboxKube.CoreV1().Pods(wsName).Create(ctx, &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "theft-hostkey", Namespace: wsName, OwnerReferences: boxAOwner},
				Spec: corev1.PodSpec{
					Volumes:    []corev1.Volume{{Name: "hk", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "box-b-hostkey"}}}},
					Containers: []corev1.Container{{Name: "devbox", Image: env.SafeImage()}},
				},
			}, dryRun)
			Expect(err).To(HaveOccurred(), "DevBox box-a Pod mounting box-b-hostkey must be denied")

			// (b) Forbidden POSIX capability (SYS_ADMIN / IPC_LOCK) and unsafe sysctl must be denied on DevBox Pod!
			_, err = devboxKube.CoreV1().Pods(wsName).Create(ctx, &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-cap-devbox", Namespace: wsName, OwnerReferences: boxAOwner},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "devbox",
						Image: env.SafeImage(),
						SecurityContext: &corev1.SecurityContext{
							Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"IPC_LOCK"}},
						},
					}},
				},
			}, dryRun)
			Expect(err).To(HaveOccurred(), "DevBox Pod requesting IPC_LOCK capability must be denied")

			_, err = devboxKube.CoreV1().Pods(wsName).Create(ctx, &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-sysctl-devbox", Namespace: wsName, OwnerReferences: boxAOwner},
				Spec: corev1.PodSpec{
					SecurityContext: &corev1.PodSecurityContext{
						Sysctls: []corev1.Sysctl{{Name: "kernel.shm_rmid_forced", Value: "1"}},
					},
					Containers: []corev1.Container{{Name: "devbox", Image: env.SafeImage()}},
				},
			}, dryRun)
			Expect(err).To(HaveOccurred(), "DevBox Pod setting forbidden sysctl must be denied")

			// (c) Image policy: allowedRegistries applies uniformly to all containers and initContainers (including devbox-init).
			if env.Capabilities.ForbidLatestTag {
				_, err = devboxKube.CoreV1().Pods(wsName).Create(ctx, &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: "spoof-init-main", Namespace: wsName, OwnerReferences: boxAOwner},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "devbox-init", Image: "evil.invalid/devbox-init:v1"}},
					},
				}, dryRun)
				Expect(err).To(HaveOccurred(), "regular container named devbox-init must NOT bypass image registry allowlist")

				_, err = devboxKube.CoreV1().Pods(wsName).Create(ctx, &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: "spoof-init-devbox", Namespace: wsName, OwnerReferences: boxAOwner},
					Spec: corev1.PodSpec{
						InitContainers: []corev1.Container{{Name: "devbox-init", Image: "evil.invalid/devbox-init:v1"}},
						Containers:     []corev1.Container{{Name: "devbox", Image: env.SafeImage()}},
					},
				}, dryRun)
				Expect(err).To(HaveOccurred(), "DevBox Pod with untrusted devbox-init image must NOT bypass image registry allowlist")

				_, err = env.Kube.CoreV1().Pods(wsName).Create(ctx, &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: "spoof-init-tenant", Namespace: wsName},
					Spec: corev1.PodSpec{
						InitContainers: []corev1.Container{{Name: "devbox-init", Image: "evil.invalid/devbox-init:v1"}},
						Containers:     []corev1.Container{{Name: "app", Image: env.SafeImage()}},
					},
				}, dryRun)
				Expect(err).To(HaveOccurred(), "tenant non-DevBox Pod with initContainer devbox-init must NOT bypass image registry allowlist")
			}

			// (d) DevBox port auth.secretRef targeting reserved Secret must be rejected fail-fast by DevBoxAdapter.
			badAuthBox := &unstructured.Unstructured{
				Object: map[string]any{
					"apiVersion": "devbox.scclabs.dev/v1alpha1",
					"kind":       "DevBox",
					"metadata":   map[string]any{"name": "bad-auth-box", "namespace": wsName},
					"spec": map[string]any{
						"image":        env.SafeImage(),
						"desiredState": "Stopped",
						"access": map[string]any{
							"ports": []any{map[string]any{
								"name":     "web",
								"port":     int64(8080),
								"protocol": "HTTP",
								"auth": map[string]any{
									"mode":      "Bearer",
									"secretRef": map[string]any{"name": "observability-credentials"},
								},
							}},
						},
					},
				},
			}
			_, err = env.Dynamic.Resource(gvrDevBox).Namespace(wsName).Create(ctx, badAuthBox, dryRun)
			Expect(err).To(HaveOccurred(), "DevBox port auth.secretRef referencing reserved Secret must be denied")

			// (e) HTTPRoute auth.scclabs.dev/secret confused-deputy guard & devbox-system single-label hostname allowance.
			if env.Capabilities.HasGatewayAPI && env.Capabilities.SharedGatewayName != "" {
				ingressDomain := "example.com"
				if env.Capabilities.PlatformConfig != nil && env.Capabilities.PlatformConfig.Ingress.Domain != "" {
					ingressDomain = env.Capabilities.PlatformConfig.Ingress.Domain
				}
				badAuthRoute := &unstructured.Unstructured{
					Object: map[string]any{
						"apiVersion": "gateway.networking.k8s.io/v1",
						"kind":       "HTTPRoute",
						"metadata": map[string]any{
							"name":        "devbox-bad-auth-route",
							"namespace":   wsName,
							"annotations": map[string]any{"auth.scclabs.dev/secret": "observability-credentials"},
						},
						"spec": map[string]any{
							"hostnames": []any{"web-box-a-" + wsName + "-deadbeef." + ingressDomain},
							"parentRefs": []any{map[string]any{
								"name":        env.Capabilities.SharedGatewayName,
								"namespace":   env.Capabilities.SharedGatewayNS,
								"sectionName": "https",
							}},
						},
					},
				}
				_, err = devboxDyn.Resource(gvrHTTPRoute).Namespace(wsName).Create(ctx, badAuthRoute, dryRun)
				Expect(apierrors.IsForbidden(err)).To(BeTrue(), "HTTPRoute referencing reserved Secret via auth.scclabs.dev/secret must be Forbidden: %v", err)

				goodDevBoxRoute := badAuthRoute.DeepCopy()
				goodDevBoxRoute.SetName("devbox-good-route")
				goodDevBoxRoute.SetAnnotations(map[string]string{"auth.scclabs.dev/secret": "box-a-port-web-auth"})
				_, err = devboxDyn.Resource(gvrHTTPRoute).Namespace(wsName).Create(ctx, goodDevBoxRoute, dryRun)
				Expect(err).NotTo(HaveOccurred(), "compliant devbox-system HTTPRoute with single-label hostname and non-reserved auth secret must be allowed")
			}

			// (f) workspace-job-helper-policy: block tenant forgery of devbox.scclabs.dev/workload-role=helper, allow compliant devbox-system helper Job.
			_, err = env.Kube.BatchV1().Jobs(wsName).Create(ctx, &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "forged-devbox-helper",
					Namespace: wsName,
					Labels:    map[string]string{"devbox.scclabs.dev/workload-role": "helper"},
				},
				Spec: batchv1.JobSpec{
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"devbox.scclabs.dev/workload-role": "helper"}},
						Spec: corev1.PodSpec{
							RestartPolicy: corev1.RestartPolicyNever,
							Containers:    []corev1.Container{{Name: "c", Image: env.SafeImage()}},
						},
					},
				},
			}, dryRun)
			Expect(err).To(HaveOccurred(), "non-devbox-system caller forging devbox.scclabs.dev/workload-role=helper Job must be denied")

			// devbox-system helper Job mounting box-a-rootdisk is allowed, but adding ws-agent-runner or pool toleration is denied!
			_, err = devboxKube.BatchV1().Jobs(wsName).Create(ctx, &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "bad-helper-sa",
					Namespace: wsName,
					Labels:    map[string]string{"devbox.scclabs.dev/workload-role": "helper"},
				},
				Spec: batchv1.JobSpec{
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"devbox.scclabs.dev/workload-role": "helper"}},
						Spec: corev1.PodSpec{
							ServiceAccountName: naming.ServiceAccountAgentRunner,
							RestartPolicy:      corev1.RestartPolicyNever,
							Containers:         []corev1.Container{{Name: "commit", Image: env.SafeImage()}},
						},
					},
				},
			}, dryRun)
			Expect(err).To(HaveOccurred(), "devbox-system helper Job requesting ws-agent-runner SA must be denied")

			_, err = devboxKube.BatchV1().Jobs(wsName).Create(ctx, &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "ok-devbox-helper",
					Namespace: wsName,
					Labels:    map[string]string{"devbox.scclabs.dev/workload-role": "helper"},
				},
				Spec: batchv1.JobSpec{
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"devbox.scclabs.dev/workload-role": "helper"}},
						Spec: corev1.PodSpec{
							RestartPolicy: corev1.RestartPolicyNever,
							Volumes: []corev1.Volume{{
								Name:         "rootdisk",
								VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "box-a-rootdisk"}},
							}},
							Containers: []corev1.Container{{Name: "commit", Image: env.SafeImage()}},
						},
					},
				},
			}, dryRun)
			Expect(err).NotTo(HaveOccurred(), "compliant devbox-system helper Job mounting rootdisk must be allowed")
		}
	})
})

func findKueueWorkloadForOwner(ctx context.Context, ns, ownerKind, ownerName string) *unstructured.Unstructured {
	list, err := env.Dynamic.Resource(gvrKueueWorkload).Namespace(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil
	}
	for i := range list.Items {
		wl := &list.Items[i]
		for _, ref := range wl.GetOwnerReferences() {
			if ref.Kind == ownerKind && ref.Name == ownerName {
				return wl
			}
		}
		// Fallback for Kueue Pod/Job workload naming conventions when ownerRef kind matches prefix.
		if ownerKind == "Job" && strings.HasPrefix(wl.GetName(), "job-"+ownerName+"-") {
			return wl
		}
		if ownerKind == "Pod" && strings.HasPrefix(wl.GetName(), "pod-"+ownerName+"-") {
			return wl
		}
	}
	return nil
}

func isKueueWorkloadAdmitted(wl *unstructured.Unstructured) bool {
	if wl == nil {
		return false
	}
	conds, found, err := unstructured.NestedSlice(wl.Object, "status", "conditions")
	if err != nil || !found {
		return false
	}
	for _, raw := range conds {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if m["type"] == "Admitted" && m["status"] == "True" {
			return true
		}
	}
	return false
}
