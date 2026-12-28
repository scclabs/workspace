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
	"fmt"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	authzv1 "k8s.io/api/authorization/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	workspacev1alpha1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/access"
	"github.com/scclabs/workspace/pkg/naming"
)

var admissionSpecSeq atomic.Int32

var _ = Describe("Admission Webhooks, Workload Adapters & Zero-Trust VAPs", func() {
	var (
		strictWS   string
		optionalWS string
	)

	BeforeEach(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		seq := admissionSpecSeq.Add(1)
		strictWS = env.Name(fmt.Sprintf("adm-s%d", seq))
		optionalWS = env.Name(fmt.Sprintf("adm-o%d", seq))

		storagePools := []string(nil)
		if env.Capabilities.JuiceFSStorageClass != "" && env.Capabilities.OtherStorageClass != "" {
			storagePools = []string{env.Capabilities.JuiceFSStorageClass}
		}

		env.CreateWorkspace(ctx, &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{
				Name: strictWS,
				// Deliberately pass a forged shard label on CREATE; WorkspaceMutator must overwrite/strip it.
				Labels: map[string]string{
					naming.LabelShard: "999",
				},
			},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				StoragePools:   storagePools,
				Compute: &workspacev1alpha1.WorkspaceComputeSpec{
					InstanceTypePolicy:                workspacev1alpha1.InstanceTypePolicyStrict,
					DefaultJobTTLSecondsAfterFinished: new(int32(1800)),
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

		env.CreateWorkspace(ctx, &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: optionalWS},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				Compute: &workspacev1alpha1.WorkspaceComputeSpec{
					InstanceTypePolicy: workspacev1alpha1.InstanceTypePolicyOptional,
					OnDemand:           &workspacev1alpha1.WorkspaceElasticQueueSpec{Enabled: new(true)},
				},
			},
		})

		sWS := env.WaitWorkspaceReady(ctx, strictWS)
		env.WaitWorkspaceReady(ctx, optionalWS)

		By("confirming forged shard label '999' on Workspace CREATE was corrected by WorkspaceMutator")
		if env.Capabilities.ShardCount > 1 {
			Expect(sWS.Labels[naming.LabelShard]).NotTo(Equal("999"))
		} else {
			Expect(sWS.Labels).NotTo(HaveKey(naming.LabelShard))
		}
	})

	It("mutates Pods, Jobs, JobSets, TrainJobs, and ephemeral JuiceFS mounts accurately", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		dryRun := metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}}

		By("1. Pod with GPU InstanceType in Strict Workspace receives resources, queue, max-exec-time, and nvidia runtime")
		if env.Capabilities.AvailableGPUIT != "" {
			gpuPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "gpu-pod",
					Namespace: strictWS,
					Labels: map[string]string{
						naming.LabelInstanceType: env.Capabilities.AvailableGPUIT,
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "trainer",
						Image: env.SafeImage(),
					}},
				},
			}
			mutated, err := env.Kube.CoreV1().Pods(strictWS).Create(ctx, gpuPod, dryRun)
			Expect(err).NotTo(HaveOccurred())
			Expect(mutated.Spec.Containers[0].Resources.Requests).To(HaveKey(corev1.ResourceName("nvidia.com/gpu")))
			Expect(mutated.Spec.Containers[0].Resources.Limits[corev1.ResourceName("nvidia.com/gpu")]).To(Equal(resource.MustParse("1")))
			Expect(mutated.Spec.RuntimeClassName).NotTo(BeNil())
			Expect(*mutated.Spec.RuntimeClassName).To(Equal("nvidia"))
			if env.Capabilities.HasKueue {
				Expect(mutated.Labels["kueue.x-k8s.io/queue-name"]).To(Equal(naming.OndemandQueueName))
				Expect(mutated.Labels[naming.LabelKueueMaxExecTimeSeconds]).To(Equal("3600"))
			}
		}

		By("2. CPU Pod in Optional Workspace gets NVIDIA_VISIBLE_DEVICES=void guard and native resources preserved")
		cpuPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "cpu-pod",
				Namespace: optionalWS,
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:  "worker",
					Image: env.SafeImage(),
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("200m"),
							corev1.ResourceMemory: resource.MustParse("256Mi"),
						},
					},
				}},
			},
		}
		mutCPU, err := env.Kube.CoreV1().Pods(optionalWS).Create(ctx, cpuPod, dryRun)
		Expect(err).NotTo(HaveOccurred())
		foundVoid := false
		for _, ev := range mutCPU.Spec.Containers[0].Env {
			if ev.Name == "NVIDIA_VISIBLE_DEVICES" && ev.Value == "void" {
				foundVoid = true
			}
		}
		Expect(foundVoid).To(BeTrue(), "CPU-only pod must receive NVIDIA_VISIBLE_DEVICES=void")

		By("3. Ephemeral JuiceFS volume triggers fail-closed CSI config mask injection")
		if env.Capabilities.HasJuiceFSMask && env.Capabilities.JuiceFSStorageClass != "" {
			scName := env.Capabilities.JuiceFSStorageClass
			jfsPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "jfs-ephemeral-pod",
					Namespace: optionalWS,
				},
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name: "jfs-data",
						VolumeSource: corev1.VolumeSource{
							Ephemeral: &corev1.EphemeralVolumeSource{
								VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{
									Spec: corev1.PersistentVolumeClaimSpec{
										StorageClassName: &scName,
										AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany},
										Resources: corev1.VolumeResourceRequirements{
											Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
										},
									},
								},
							},
						},
					}},
					Containers: []corev1.Container{{
						Name:  "reader",
						Image: env.SafeImage(),
						VolumeMounts: []corev1.VolumeMount{{
							Name:      "jfs-data",
							MountPath: "/data",
						}},
					}},
				},
			}
			mutJFS, err := env.Kube.CoreV1().Pods(optionalWS).Create(ctx, jfsPod, dryRun)
			Expect(err).NotTo(HaveOccurred())
			hasMaskVol := false
			for _, v := range mutJFS.Spec.Volumes {
				if v.Projected != nil {
					for _, src := range v.Projected.Sources {
						if src.ConfigMap != nil && src.ConfigMap.Name == env.Capabilities.JuiceFSMaskCMName {
							Expect(src.ConfigMap.Optional == nil || !*src.ConfigMap.Optional).To(BeTrue(),
								"CSI mask projected ConfigMap must not be optional")
							hasMaskVol = true
						}
					}
				}
			}
			Expect(hasMaskVol).To(BeTrue(), "ephemeral JuiceFS volume must trigger projected CSI mask ConfigMap injection")

			hasMaskMount := false
			for _, vm := range mutJFS.Spec.Containers[0].VolumeMounts {
				if vm.Name == env.Capabilities.JuiceFSMaskCMName && vm.ReadOnly && vm.MountPath == "/data/.config" {
					hasMaskMount = true
				}
			}
			Expect(hasMaskMount).To(BeTrue(), "ephemeral JuiceFS container must receive read-only /data/.config mask mount")
		}

		By("4. batch/v1 Job receives queue-name, defaultJobTTLSecondsAfterFinished, and InstanceType resources")
		if env.Capabilities.AvailableCPUIT != "" {
			job := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "e2e-batch-job",
					Namespace: strictWS,
				},
				Spec: batchv1.JobSpec{
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels: map[string]string{
								naming.LabelInstanceType: env.Capabilities.AvailableCPUIT,
							},
						},
						Spec: corev1.PodSpec{
							RestartPolicy: corev1.RestartPolicyNever,
							Containers: []corev1.Container{{
								Name:  "task",
								Image: env.SafeImage(),
							}},
						},
					},
				},
			}
			mutJob, err := env.Kube.BatchV1().Jobs(strictWS).Create(ctx, job, dryRun)
			Expect(err).NotTo(HaveOccurred())
			Expect(mutJob.Spec.TTLSecondsAfterFinished).NotTo(BeNil())
			Expect(*mutJob.Spec.TTLSecondsAfterFinished).To(Equal(int32(1800)))
			if env.Capabilities.HasKueue {
				Expect(mutJob.Labels["kueue.x-k8s.io/queue-name"]).To(Equal(naming.OndemandQueueName))
			}
		}

		By("5. JobSet replicatedJobs[].template.metadata injects GPU resources, denies single-pod RDMA & forged trusted-workload")
		if env.Capabilities.HasJobSet && env.Capabilities.AvailableFullNodeIT != "" {
			validJS := &unstructured.Unstructured{
				Object: map[string]any{
					"apiVersion": "jobset.x-k8s.io/v1alpha2",
					"kind":       "JobSet",
					"metadata": map[string]any{
						"name":      "e2e-js-valid",
						"namespace": strictWS,
					},
					"spec": map[string]any{
						"replicatedJobs": []any{
							map[string]any{
								"name":     "workers",
								"replicas": int64(1),
								"template": map[string]any{
									"metadata": map[string]any{
										"labels": map[string]any{
											naming.LabelInstanceType: env.Capabilities.AvailableFullNodeIT,
										},
									},
									"spec": map[string]any{
										"parallelism": int64(2),
										"completions": int64(2),
										"template": map[string]any{
											"spec": map[string]any{
												"restartPolicy": "Never",
												"containers": []any{
													map[string]any{
														"name":  "worker",
														"image": env.SafeImage(),
													},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			}
			mutJS, err := env.Dynamic.Resource(gvrJobSet).Namespace(strictWS).Create(ctx, validJS, dryRun)
			Expect(err).NotTo(HaveOccurred())
			rjs, _, _ := unstructured.NestedSlice(mutJS.Object, "spec", "replicatedJobs")
			Expect(rjs).To(HaveLen(1))
			rjMap := rjs[0].(map[string]any)
			containers, _, _ := unstructured.NestedSlice(rjMap, "template", "spec", "template", "spec", "containers")
			Expect(containers).To(HaveLen(1))
			reqs, _, _ := unstructured.NestedStringMap(containers[0].(map[string]any), "resources", "requests")
			Expect(reqs).To(HaveKey("nvidia.com/gpu"), "JobSet replicatedJobs[].template.metadata must inject GPU resources")

			// Single-pod RDMA via replicatedJobs[].template.metadata must be denied!
			badRDMAJS := validJS.DeepCopy()
			badRDMAJS.SetName("e2e-js-bad-rdma")
			rjsBad, _, _ := unstructured.NestedSlice(badRDMAJS.Object, "spec", "replicatedJobs")
			rjBad := rjsBad[0].(map[string]any)
			_ = unstructured.SetNestedField(rjBad, "true", "template", "metadata", "labels", naming.LabelNetworkRDMA)
			_ = unstructured.SetNestedField(rjBad, int64(1), "template", "spec", "parallelism")
			_ = unstructured.SetNestedField(rjBad, int64(1), "template", "spec", "completions")
			_ = unstructured.SetNestedSlice(badRDMAJS.Object, rjsBad, "spec", "replicatedJobs")
			_, err = env.Dynamic.Resource(gvrJobSet).Namespace(strictWS).Create(ctx, badRDMAJS, dryRun)
			Expect(err).To(HaveOccurred(), "single-pod RDMA via JobSet replicatedJobs[].template.metadata must be denied")

			// Forged trusted-workload annotation on replicatedJobs[].template.metadata must be denied!
			forgedJS := validJS.DeepCopy()
			forgedJS.SetName("e2e-js-forged")
			rjsForged, _, _ := unstructured.NestedSlice(forgedJS.Object, "spec", "replicatedJobs")
			rjForged := rjsForged[0].(map[string]any)
			_ = unstructured.SetNestedField(rjForged, "true", "template", "metadata", "annotations", naming.AnnotationTrustedWorkload)
			_ = unstructured.SetNestedSlice(forgedJS.Object, rjsForged, "spec", "replicatedJobs")
			_, err = env.Dynamic.Resource(gvrJobSet).Namespace(strictWS).Create(ctx, forgedJS, dryRun)
			Expect(err).To(HaveOccurred(), "forged trusted-workload annotation on JobSet must be denied")
		}

		By("6. TrainJob rejects forged instance-type in spec.runtimePatches")
		if env.Capabilities.HasTrainJob && env.Capabilities.AvailableTrainRT != "" && env.Capabilities.AvailableGPUIT != "" {
			badTJ := &unstructured.Unstructured{
				Object: map[string]any{
					"apiVersion": "trainer.kubeflow.org/v1alpha1",
					"kind":       "TrainJob",
					"metadata": map[string]any{
						"name":      "e2e-tj-spoof",
						"namespace": strictWS,
					},
					"spec": map[string]any{
						"runtimeRef": map[string]any{
							"name": env.Capabilities.AvailableTrainRT,
						},
						"runtimePatches": []any{
							map[string]any{
								"manager": "tenant-spoof",
								"trainingRuntimeSpec": map[string]any{
									"template": map[string]any{
										"spec": map[string]any{
											"replicatedJobs": []any{
												map[string]any{
													"name": "node",
													"template": map[string]any{
														"spec": map[string]any{
															"template": map[string]any{
																"metadata": map[string]any{
																	"labels": map[string]any{
																		naming.LabelInstanceType: env.Capabilities.AvailableGPUIT,
																	},
																},
															},
														},
													},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			}
			_, err := env.Dynamic.Resource(gvrTrainJob).Namespace(strictWS).Create(ctx, badTJ, dryRun)
			Expect(err).To(HaveOccurred(), "TrainJob spec.runtimePatches attempting to set instance-type must be denied")
		}

		By("7. LeaderWorkerSet admission & pod-suspending-parent anti-forgery (#99/#100 C-02)")
		if env.Capabilities.HasLWS && env.Capabilities.AvailableCPUIT != "" {
			validLWS := &unstructured.Unstructured{
				Object: map[string]any{
					"apiVersion": "leaderworkerset.x-k8s.io/v1",
					"kind":       "LeaderWorkerSet",
					"metadata": map[string]any{
						"name":      "e2e-lws-valid",
						"namespace": optionalWS,
					},
					"spec": map[string]any{
						"replicas": int64(1),
						"leaderWorkerTemplate": map[string]any{
							"size": int64(2),
							"workerTemplate": map[string]any{
								"metadata": map[string]any{
									"labels": map[string]any{
										naming.LabelInstanceType: env.Capabilities.AvailableCPUIT,
									},
								},
								"spec": map[string]any{
									"containers": []any{
										map[string]any{
											"name":  "worker",
											"image": env.SafeImage(),
										},
									},
								},
							},
						},
					},
				},
			}
			_, err := env.Dynamic.Resource(gvrLWS).Namespace(optionalWS).Create(ctx, validLWS, dryRun)
			Expect(err).NotTo(HaveOccurred(), "compliant tenant LeaderWorkerSet must be admitted")

			_, err = env.Kube.AppsV1().Deployments(optionalWS).Create(ctx, &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "e2e-forged-suspending-parent",
					Namespace: optionalWS,
				},
				Spec: appsv1.DeploymentSpec{
					Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "lws-forge"}},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels: map[string]string{"app": "lws-forge"},
							Annotations: map[string]string{
								"kueue.x-k8s.io/pod-suspending-parent": "leaderworkerset.x-k8s.io/leaderworkerset",
							},
						},
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{{Name: "c", Image: env.SafeImage()}},
						},
					},
				},
			}, dryRun)
			Expect(err).To(HaveOccurred(), "forging kueue.x-k8s.io/pod-suspending-parent on tenant Deployment must be denied")
		}

		By("8. Gateway API ReferenceGrant includes GAIE InferencePool when integrations.inference is enabled (#99)")
		if env.Capabilities.HasGatewayAPI && env.Capabilities.SharedGatewayName != "" && env.Capabilities.HasInference {
			Eventually(func(g Gomega) {
				rg, rgErr := env.Dynamic.Resource(gvrReferenceGrant).Namespace(optionalWS).Get(ctx, "workspace-gateway-access", metav1.GetOptions{})
				g.Expect(rgErr).NotTo(HaveOccurred(), "expected ReferenceGrant/workspace-gateway-access")
				toSlice, found, err := unstructured.NestedSlice(rg.Object, "spec", "to")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(found).To(BeTrue())
				var hasService, hasInferencePool bool
				for _, entry := range toSlice {
					m, ok := entry.(map[string]any)
					if !ok {
						continue
					}
					if m["group"] == "" && m["kind"] == "Service" {
						hasService = true
					}
					if m["group"] == "inference.networking.k8s.io" && m["kind"] == "InferencePool" {
						hasInferencePool = true
					}
				}
				g.Expect(hasService).To(BeTrue(), "ReferenceGrant must grant Service")
				g.Expect(hasInferencePool).To(BeTrue(), "ReferenceGrant must grant inference.networking.k8s.io/InferencePool when integrations.inference is enabled")
			}, fastTimeout, pollInterval).Should(Succeed())
		}
	})

	It("enforces Zero-Trust VAPs and Webhook security denials across Pods, PVCs, Secrets, HTTPRoutes & PriorityClasses", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		dryRun := metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}}

		By("1. Rejecting Pod missing instance-type in Strict Workspace")
		_, err := env.Kube.CoreV1().Pods(strictWS).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "no-it", Namespace: strictWS},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "c", Image: env.SafeImage()}},
			},
		}, dryRun)
		Expect(err).To(HaveOccurred(), "Strict Workspace must reject Pod without instance-type")

		By("2. Rejecting forbidden registry and :latest image tag when imagePolicy is enabled")
		if env.Capabilities.ForbidLatestTag {
			_, err = env.Kube.CoreV1().Pods(optionalWS).Create(ctx, &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-reg", Namespace: optionalWS},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "c", Image: "evil.invalid/app:v1"}},
				},
			}, dryRun)
			Expect(err).To(HaveOccurred(), "forbidden image registry must be rejected")

			_, err = env.Kube.CoreV1().Pods(optionalWS).Create(ctx, &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-latest", Namespace: optionalWS},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "c", Image: "docker.io/library/busybox:latest"}},
				},
			}, dryRun)
			Expect(err).To(HaveOccurred(), ":latest image tag must be rejected")
		}

		By("3. Rejecting privileged, hostNetwork, hostPID, and hostPath Pods")
		_, err = env.Kube.CoreV1().Pods(optionalWS).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "priv-pod", Namespace: optionalWS},
			Spec: corev1.PodSpec{
				HostNetwork: true,
				Containers: []corev1.Container{{
					Name:  "c",
					Image: env.SafeImage(),
					SecurityContext: &corev1.SecurityContext{
						Privileged: new(true),
					},
				}},
			},
		}, dryRun)
		Expect(err).To(HaveOccurred(), "privileged/hostNetwork Pod must be denied")

		By("4. Rejecting forged RDMA resource & forged security.workspace.scclabs.dev/cni-granted annotation")
		_, err = env.Kube.CoreV1().Pods(optionalWS).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "forged-rdma",
				Namespace: optionalWS,
				Annotations: map[string]string{
					naming.AnnotationCNIGranted: "true",
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:  "c",
					Image: env.SafeImage(),
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{corev1.ResourceName("rdma/hca"): resource.MustParse("1")},
					},
				}},
			},
		}, dryRun)
		Expect(err).To(HaveOccurred(), "forged RDMA/cni-granted Pod must be denied")

		By("5. Rejecting disallowed PriorityClass (ws-serving not in allowedPriorityClasses) and non-ws-spot on spot queue")
		if env.Capabilities.AvailableCPUIT != "" {
			_, err = env.Kube.CoreV1().Pods(strictWS).Create(ctx, &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "bad-pc",
					Namespace: strictWS,
					Labels:    map[string]string{naming.LabelInstanceType: env.Capabilities.AvailableCPUIT},
				},
				Spec: corev1.PodSpec{
					PriorityClassName: naming.PriorityServing,
					Containers:        []corev1.Container{{Name: "c", Image: env.SafeImage()}},
				},
			}, dryRun)
			Expect(err).To(HaveOccurred(), "disallowed PriorityClass must be rejected")

			_, err = env.Kube.CoreV1().Pods(strictWS).Create(ctx, &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "spot-bad-pc",
					Namespace: strictWS,
					Labels: map[string]string{
						naming.LabelInstanceType:    env.Capabilities.AvailableCPUIT,
						"kueue.x-k8s.io/queue-name": naming.SpotQueueName,
					},
				},
				Spec: corev1.PodSpec{
					PriorityClassName: naming.PriorityBatch,
					Containers:        []corev1.Container{{Name: "c", Image: env.SafeImage()}},
				},
			}, dryRun)
			Expect(err).To(HaveOccurred(), "spot queue with non-ws-spot PriorityClass must be rejected")
		}

		By("6. Rejecting PVC using a StorageClass outside spec.storagePools")
		if env.Capabilities.JuiceFSStorageClass != "" && env.Capabilities.OtherStorageClass != "" {
			disallowedSC := env.Capabilities.OtherStorageClass
			_, err = env.Kube.CoreV1().PersistentVolumeClaims(strictWS).Create(ctx, &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-sc-pvc", Namespace: strictWS},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: &disallowedSC,
					AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
					},
				},
			}, dryRun)
			Expect(err).To(HaveOccurred(), "PVC outside storagePools allowlist must be rejected")
		}

		By("7. Rejecting reserved Secret names and protected metadata prefixes")
		_, err = env.Kube.CoreV1().Secrets(optionalWS).Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "observability-credentials",
				Namespace: optionalWS,
			},
			StringData: map[string]string{"k": "v"},
		}, dryRun)
		Expect(err).To(HaveOccurred(), "reserved Secret name must be rejected by workspace-secret-policy")

		_, err = env.Kube.AppsV1().Deployments(optionalWS).Create(ctx, &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "forged-deploy",
				Namespace: optionalWS,
				Annotations: map[string]string{
					naming.AnnotationTrustedWorkload: "true",
				},
			},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "x"}},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "c", Image: env.SafeImage()}},
					},
				},
			},
		}, dryRun)
		Expect(err).To(HaveOccurred(), "Deployment carrying forged trusted-workload annotation must be denied")

		By("8. Enforcing HTTPRoute Gateway API policy as a real Tier 2 tenant (rejects unauthorized gateway, accepts shared gateway https)")
		if env.Capabilities.HasGatewayAPI && env.Capabilities.SharedGatewayName != "" {
			rec, grantErr := env.AccessClient.Grant(ctx, access.GrantOptions{
				Namespace: optionalWS,
				Workspace: optionalWS,
				Kind:      access.KindServiceAccount,
				Subject:   "gw-tenant",
				Role:      naming.AccessRoleEdit,
			})
			Expect(grantErr).NotTo(HaveOccurred())
			DeferCleanup(func() {
				_, _, _ = env.RunCLI(context.Background(), "access", "delete", "gw-tenant", "-w", optionalWS)
			})
			_, tenantDyn, impErr := env.ImpersonateClients(
				"system:serviceaccount:"+env.AccountsNS+":"+rec.ServiceAccount,
				"system:serviceaccounts",
				"system:serviceaccounts:"+env.AccountsNS,
			)
			Expect(impErr).NotTo(HaveOccurred())

			ingressDomain := "example.com"
			if env.Capabilities.PlatformConfig != nil && env.Capabilities.PlatformConfig.Ingress.Domain != "" {
				ingressDomain = env.Capabilities.PlatformConfig.Ingress.Domain
			}

			badRoute := &unstructured.Unstructured{
				Object: map[string]any{
					"apiVersion": "gateway.networking.k8s.io/v1",
					"kind":       "HTTPRoute",
					"metadata": map[string]any{
						"name":      "e2e-bad-route",
						"namespace": optionalWS,
					},
					"spec": map[string]any{
						"hostnames": []any{"app." + optionalWS + "." + ingressDomain},
						"parentRefs": []any{
							map[string]any{
								"name":        "unauthorized-gw",
								"namespace":   "kube-system",
								"sectionName": "https",
							},
						},
					},
				},
			}
			_, err = tenantDyn.Resource(gvrHTTPRoute).Namespace(optionalWS).Create(ctx, badRoute, dryRun)
			Expect(err).To(HaveOccurred(), "HTTPRoute referencing unauthorized gateway must be denied by workspace-httproute-policy")

			badHostRoute := &unstructured.Unstructured{
				Object: map[string]any{
					"apiVersion": "gateway.networking.k8s.io/v1",
					"kind":       "HTTPRoute",
					"metadata": map[string]any{
						"name":      "e2e-bad-host-route",
						"namespace": optionalWS,
					},
					"spec": map[string]any{
						"hostnames": []any{"spoof.other-tenant." + ingressDomain},
						"parentRefs": []any{
							map[string]any{
								"name":        env.Capabilities.SharedGatewayName,
								"namespace":   env.Capabilities.SharedGatewayNS,
								"sectionName": "https",
							},
						},
					},
				},
			}
			_, err = tenantDyn.Resource(gvrHTTPRoute).Namespace(optionalWS).Create(ctx, badHostRoute, dryRun)
			Expect(err).To(HaveOccurred(), "HTTPRoute with cross-tenant hostname must be denied by workspace-httproute-policy")

			goodRoute := &unstructured.Unstructured{
				Object: map[string]any{
					"apiVersion": "gateway.networking.k8s.io/v1",
					"kind":       "HTTPRoute",
					"metadata": map[string]any{
						"name":      "e2e-good-route",
						"namespace": optionalWS,
					},
					"spec": map[string]any{
						"hostnames": []any{"app." + optionalWS + "." + ingressDomain},
						"parentRefs": []any{
							map[string]any{
								"name":        env.Capabilities.SharedGatewayName,
								"namespace":   env.Capabilities.SharedGatewayNS,
								"sectionName": "https",
							},
						},
					},
				},
			}
			_, err = tenantDyn.Resource(gvrHTTPRoute).Namespace(optionalWS).Create(ctx, goodRoute, dryRun)
			Expect(err).NotTo(HaveOccurred(), "HTTPRoute targeting shared gateway https listener with scoped hostname must be allowed")
		}

		By("9. Enforcing Pod-level DevBox image & security policy and universal kueue-workload-policy")
		if env.Capabilities.HasDevBox {
			devboxCtrlKube, _, impErr := env.ImpersonateClients("system:serviceaccount:devbox-system:devbox-controller-manager")
			Expect(impErr).NotTo(HaveOccurred())
			devBoxOwnerRef := []metav1.OwnerReference{{
				APIVersion: "devbox.scclabs.dev/v1alpha1",
				Kind:       "DevBox",
				Name:       "e2e-bad-devbox",
				UID:        types.UID("e2e-uid-bad-devbox"),
				Controller: new(true),
			}}
			if env.Capabilities.ForbidLatestTag {
				badImgDevBoxPod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:            "e2e-bad-devbox-img",
						Namespace:       optionalWS,
						OwnerReferences: devBoxOwnerRef,
					},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "devbox", Image: "evil.invalid/devbox:latest"}},
					},
				}
				_, err = devboxCtrlKube.CoreV1().Pods(optionalWS).Create(ctx, badImgDevBoxPod, dryRun)
				Expect(err).To(HaveOccurred(), "DevBox Pod with disallowed registry/:latest must be denied even when created by devbox-system")
			}
			badHostNetDevBoxPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "e2e-bad-devbox-hostnet",
					Namespace:       optionalWS,
					OwnerReferences: devBoxOwnerRef,
				},
				Spec: corev1.PodSpec{
					HostNetwork: true,
					Containers:  []corev1.Container{{Name: "devbox", Image: env.SafeImage()}},
				},
			}
			_, err = devboxCtrlKube.CoreV1().Pods(optionalWS).Create(ctx, badHostNetDevBoxPod, dryRun)
			Expect(err).To(HaveOccurred(), "DevBox Pod with hostNetwork=true must be denied even when created by devbox-system")
		}
		if env.Capabilities.HasKueue {
			gvrKueueWorkload := schema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "workloads"}
			badFutureWL := &unstructured.Unstructured{
				Object: map[string]any{
					"apiVersion": "kueue.x-k8s.io/v1beta2",
					"kind":       "Workload",
					"metadata": map[string]any{
						"name":      "e2e-future-crd-vip-tol",
						"namespace": optionalWS,
						"ownerReferences": []any{map[string]any{
							"apiVersion": "future.ai.example.io/v1alpha1",
							"kind":       "FutureAIJob",
							"name":       "e2e-future-run",
							"uid":        "e2e-uid-future-run",
							"controller": true,
						}},
					},
					"spec": map[string]any{
						"queueName": "ondemand",
						"podSets": []any{map[string]any{
							"name":  "worker",
							"count": 1,
							"template": map[string]any{
								"spec": map[string]any{
									"tolerations": []any{map[string]any{
										"key":      "workspace.scclabs.dev/pool",
										"operator": "Equal",
										"value":    "vip",
										"effect":   "NoSchedule",
									}},
									"containers": []any{map[string]any{"name": "worker", "image": env.SafeImage()}},
								},
							},
						}},
					},
				},
			}
			_, err = env.Dynamic.Resource(gvrKueueWorkload).Namespace(optionalWS).Create(ctx, badFutureWL, dryRun)
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "Kueue Workload for unknown future CRD smuggling VIP pool toleration must be denied by kueue-workload-policy: %v", err)
		}

		By("10. Deep review security regressions (#99/#100): CNI IPAM Pod UPDATE, -rootdisk PVC cloning, protected Pod lock, queue/inference spoofing, InferenceDeployment RBAC")
		// H-01: Live Pod UPDATE injecting forbidden CNI IPAM annotations must be denied by workspace-tenant-policy.
		livePod, err := env.Kube.CoreV1().Pods(optionalWS).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "e2e-cni-update-pod", Namespace: optionalWS},
			Spec: corev1.PodSpec{
				TerminationGracePeriodSeconds: new(int64(1)),
				SchedulingGates:               []corev1.PodSchedulingGate{{Name: "e2e.scclabs.dev/hold"}},
				Containers:                    []corev1.Container{{Name: "c", Image: env.SafeImage(), Command: []string{"sh", "-c", "sleep 60"}}},
			},
		}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() {
			_ = env.Kube.CoreV1().Pods(optionalWS).Delete(context.Background(), livePod.Name, metav1.DeleteOptions{})
		})

		_, err = env.Kube.CoreV1().Pods(optionalWS).Patch(ctx, livePod.Name, types.MergePatchType,
			[]byte(`{"metadata":{"annotations":{"ipam.spidernet.io/ip":"10.0.0.99"}}}`), metav1.PatchOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "Pod UPDATE injecting ipam.spidernet.io/ip must be denied: %v", err)

		_, err = env.Kube.CoreV1().Pods(optionalWS).Patch(ctx, livePod.Name, types.MergePatchType,
			[]byte(`{"metadata":{"annotations":{"cni.projectcalico.org/ipAddrs":"[\"10.0.0.99\"]"}}}`), metav1.PatchOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "Pod UPDATE injecting cni.projectcalico.org/ipAddrs must be denied: %v", err)

		// C-01: Protected DevBox Pod created by devbox-system (owned by a real DevBox CR) cannot be mutated in-place or given ephemeralContainers by non-trusted callers.
		if env.Capabilities.HasDevBox {
			parentBox, boxErr := env.Dynamic.Resource(gvrDevBox).Namespace(optionalWS).Create(ctx, &unstructured.Unstructured{
				Object: map[string]any{
					"apiVersion": "devbox.scclabs.dev/v1alpha1",
					"kind":       "DevBox",
					"metadata": map[string]any{
						"name":      "e2e-prot-devbox",
						"namespace": optionalWS,
					},
					"spec": map[string]any{
						"image":        env.SafeImage(),
						"desiredState": "Stopped",
					},
				},
			}, metav1.CreateOptions{})
			Expect(boxErr).NotTo(HaveOccurred(), "creating backing Stopped DevBox CR for C-01 Pod ownership must succeed")
			DeferCleanup(func() {
				_ = env.Dynamic.Resource(gvrDevBox).Namespace(optionalWS).Delete(context.Background(), parentBox.GetName(), metav1.DeleteOptions{})
			})

			devboxCtrlKube, _, impErr := env.ImpersonateClients("system:serviceaccount:devbox-system:devbox-controller-manager")
			Expect(impErr).NotTo(HaveOccurred())
			protPod, protErr := devboxCtrlKube.CoreV1().Pods(optionalWS).Create(ctx, &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "e2e-prot-devbox-pod",
					Namespace: optionalWS,
					Labels: map[string]string{
						"app.kubernetes.io/managed-by": "devbox",
						"devbox.scclabs.dev/name":      parentBox.GetName(),
					},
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
					SchedulingGates:               []corev1.PodSchedulingGate{{Name: "e2e.scclabs.dev/hold"}},
					Containers:                    []corev1.Container{{Name: "devbox", Image: env.SafeImage(), Command: []string{"sh", "-c", "sleep 60"}}},
				},
			}, metav1.CreateOptions{})
			Expect(protErr).NotTo(HaveOccurred(), "devbox controller creating DevBox-owned Pod must succeed")
			DeferCleanup(func() {
				_ = env.Kube.CoreV1().Pods(optionalWS).Delete(context.Background(), protPod.Name, metav1.DeleteOptions{})
			})

			_, err = env.Kube.CoreV1().Pods(optionalWS).Patch(ctx, protPod.Name, types.StrategicMergePatchType,
				[]byte(`{"spec":{"containers":[{"name":"devbox","image":"docker.io/library/alpine:3.20"}]}}`), metav1.PatchOptions{})
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "non-trusted in-place image PATCH on protected DevBox Pod must be denied: %v", err)

			protPodCopy := protPod.DeepCopy()
			protPodCopy.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
				EphemeralContainerCommon: corev1.EphemeralContainerCommon{
					Name:  "debug",
					Image: env.SafeImage(),
				},
			}}
			_, err = env.Kube.CoreV1().Pods(optionalWS).UpdateEphemeralContainers(ctx, protPod.Name, protPodCopy, metav1.UpdateOptions{})
			Expect(err).To(HaveOccurred(), "non-trusted ephemeralContainers injection on protected DevBox Pod must be denied")
		}

		// H-02: Cloning managed *-rootdisk PVCs via PVC dataSource or StatefulSet volumeClaimTemplates must be denied.
		_, err = env.Kube.CoreV1().PersistentVolumeClaims(optionalWS).Create(ctx, &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "e2e-clone-rootdisk", Namespace: optionalWS},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
				DataSource: &corev1.TypedLocalObjectReference{
					Kind: "PersistentVolumeClaim",
					Name: "devbox-gpu-rootdisk",
				},
			},
		}, dryRun)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "PVC dataSource cloning *-rootdisk must be denied by workspace-secret-policy: %v", err)

		_, err = env.Kube.AppsV1().StatefulSets(optionalWS).Create(ctx, &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: "e2e-sts-clone-rootdisk", Namespace: optionalWS},
			Spec: appsv1.StatefulSetSpec{
				ServiceName: "e2e-sts-clone-rootdisk",
				Selector:    &metav1.LabelSelector{MatchLabels: map[string]string{"app": "sts-clone"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "sts-clone"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: env.SafeImage()}}},
				},
				VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{
					ObjectMeta: metav1.ObjectMeta{Name: "data"},
					Spec: corev1.PersistentVolumeClaimSpec{
						AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
						Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
						DataSource: &corev1.TypedLocalObjectReference{
							Kind: "PersistentVolumeClaim",
							Name: "devbox-gpu-rootdisk",
						},
					},
				}},
			},
		}, dryRun)
		Expect(err).To(HaveOccurred(), "StatefulSet volumeClaimTemplates cloning *-rootdisk must be denied")

		// M-03 / M-04: Spoofing workspace.scclabs.dev/queue-class or kueue.x-k8s.io/workload must be denied.
		_, err = env.Kube.CoreV1().Pods(optionalWS).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "e2e-spoof-queue-class",
				Namespace: optionalWS,
				Labels:    map[string]string{naming.LabelQueueClass: "Spot"},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: env.SafeImage()}}},
		}, dryRun)
		Expect(err).To(HaveOccurred(), "spoofing workspace.scclabs.dev/queue-class on Pod must be denied")

		_, err = env.Kube.CoreV1().Pods(optionalWS).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "e2e-spoof-kueue-wl",
				Namespace: optionalWS,
				Labels:    map[string]string{"kueue.x-k8s.io/workload": "fake-wl"},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: env.SafeImage()}}},
		}, dryRun)
		Expect(err).To(HaveOccurred(), "spoofing kueue.x-k8s.io/workload label on Pod must be denied")

		// #99: InferenceDeployment RBAC aggregation and inference.scclabs.dev/* metadata anti-forgery.
		if env.Capabilities.HasInference {
			_, err = env.Kube.CoreV1().Pods(optionalWS).Create(ctx, &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "e2e-spoof-inference",
					Namespace: optionalWS,
					Labels:    map[string]string{"inference.scclabs.dev/deployment": "spoofed"},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: env.SafeImage()}}},
			}, dryRun)
			Expect(err).To(HaveOccurred(), "forging inference.scclabs.dev/* label on tenant Pod must be denied")

			infRec, grantErr := env.AccessClient.Grant(ctx, access.GrantOptions{
				Namespace: optionalWS,
				Workspace: optionalWS,
				Kind:      access.KindServiceAccount,
				Subject:   "inf-editor",
				Role:      naming.AccessRoleEdit,
			})
			Expect(grantErr).NotTo(HaveOccurred())
			DeferCleanup(func() {
				_, _, _ = env.RunCLI(context.Background(), "access", "delete", "inf-editor", "-w", optionalWS)
			})
			sarInf, sarErr := env.Kube.AuthorizationV1().SubjectAccessReviews().Create(ctx, &authzv1.SubjectAccessReview{
				Spec: authzv1.SubjectAccessReviewSpec{
					User: "system:serviceaccount:" + env.AccountsNS + ":" + infRec.ServiceAccount,
					ResourceAttributes: &authzv1.ResourceAttributes{
						Namespace: optionalWS,
						Group:     "inference.scclabs.dev",
						Resource:  "inferencedeployments",
						Verb:      "create",
					},
				},
			}, metav1.CreateOptions{})
			Expect(sarErr).NotTo(HaveOccurred())
			Expect(sarInf.Status.Allowed).To(BeTrue(), "workspace-edit must aggregate inference.scclabs.dev/inferencedeployments")
		}
	})
})
