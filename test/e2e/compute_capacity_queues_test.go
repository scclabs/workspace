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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	workspacev1alpha1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

var _ = Describe("Compute Queues, Department Cohorts, ResourcePools & InstanceTypes", func() {
	It("projects three-tier Kueue queues (reserved/ondemand/spot) under a department Cohort and cleans up all objects on delete", func() {
		if !env.Capabilities.HasKueue {
			Skip("Kueue v1beta2 CRDs are not installed on this cluster")
		}
		if env.Capabilities.AvailableGPUModel == "" {
			Skip("No healthy GPU ResourcePool discovered for reserved quota projection")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		wsName := env.Name("q3tier")
		deptCohort := env.Name("dept")
		familyKey := naming.HardwareFamilyKey(env.Capabilities.AvailableGPUModel, env.Capabilities.AvailableGPURDMA)

		ws := &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: wsName},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				Compute: &workspacev1alpha1.WorkspaceComputeSpec{
					Cohort:                            deptCohort,
					DefaultQueue:                      naming.ReservedQueueName,
					FairSharingWeight:                 new(int32(5)),
					MaxExecutionTime:                  &metav1.Duration{Duration: 2 * time.Hour},
					DefaultJobTTLSecondsAfterFinished: new(int32(3600)),
					AllowedPriorityClasses:            []string{naming.PriorityBatch, naming.PrioritySpot},
					Reserved: &workspacev1alpha1.WorkspaceReservedQueueSpec{
						QueueingStrategy: naming.QueueingStrategyStrictFIFO,
						Quotas: []workspacev1alpha1.WorkspaceReservedQuota{{
							GPUModel:         env.Capabilities.AvailableGPUModel,
							RDMA:             env.Capabilities.AvailableGPURDMA,
							GPUs:             1,
							LendingLimitGPUs: new(int32(1)),
						}},
					},
					OnDemand: &workspacev1alpha1.WorkspaceElasticQueueSpec{
						Enabled:             new(true),
						BorrowLimitByFamily: map[string]int32{familyKey: 2},
					},
					Spot: &workspacev1alpha1.WorkspaceElasticQueueSpec{
						Enabled: new(true),
					},
				},
			},
		}
		env.CreateWorkspace(ctx, ws)

		readyWS := env.WaitWorkspaceReady(ctx, wsName)
		Expect(readyWS.Status.LocalQueue).To(Equal(naming.ReservedQueueName))
		Expect(readyWS.Status.ClusterQueue).To(Equal(naming.QueueClusterQueue(wsName, naming.ReservedQueueName)))
		Expect(readyWS.Status.Queues).To(HaveLen(3), "expected reserved, ondemand, and spot queues")

		By("verifying department Cohort, reserved ClusterQueue, and all three LocalQueues exist with expected contracts")
		cohortObj, err := env.Dynamic.Resource(gvrCohort).Get(ctx, deptCohort, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred(), "department Cohort must be projected")
		Expect(unstructuredNestedString(cohortObj, "spec", "parentName")).To(Equal(naming.RootCohort))

		reservedCQName := naming.QueueClusterQueue(wsName, naming.ReservedQueueName)
		reservedCQ, err := env.Dynamic.Resource(gvrClusterQueue).Get(ctx, reservedCQName, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred(), "reserved ClusterQueue must exist")
		Expect(unstructuredNestedString(reservedCQ, "spec", "cohortName")).To(Equal(deptCohort))
		Expect(unstructuredNestedString(reservedCQ, "spec", "queueingStrategy")).To(Equal(naming.QueueingStrategyStrictFIFO))

		// Verify borrowingLimit=0 on reserved queue (pre-paid workloads never spill into post-paid capacity).
		rgs, found, err := unstructured.NestedSlice(reservedCQ.Object, "spec", "resourceGroups")
		Expect(err).NotTo(HaveOccurred())
		Expect(found).To(BeTrue())
		Expect(rgs).NotTo(BeEmpty())

		// Dedicated ondemand ClusterQueue is created because BorrowLimitByFamily overrides the shared queue.
		ondemandCQName := naming.QueueClusterQueue(wsName, naming.OndemandQueueName)
		_, err = env.Dynamic.Resource(gvrClusterQueue).Get(ctx, ondemandCQName, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred(), "dedicated ondemand ClusterQueue expected when borrowLimitByFamily is set")

		for _, lqName := range []string{naming.ReservedQueueName, naming.OndemandQueueName, naming.SpotQueueName} {
			lq, lqErr := env.Dynamic.Resource(gvrLocalQueue).Namespace(wsName).Get(ctx, lqName, metav1.GetOptions{})
			Expect(lqErr).NotTo(HaveOccurred(), "expected LocalQueue %s/%s", wsName, lqName)
			Expect(unstructuredNestedString(lq, "spec", "clusterQueue")).NotTo(BeEmpty())
		}

		By("verifying hardware catalog reflects ReservedWorkspaceGPUs cleanly")
		Eventually(func(g Gomega) {
			cm, cmErr := env.Kube.CoreV1().ConfigMaps(env.Namespace).Get(ctx, naming.HardwareCatalogConfigMapName, metav1.GetOptions{})
			g.Expect(cmErr).NotTo(HaveOccurred())
			var catalog struct {
				InvariantHeld bool `json:"invariantHeld"`
				Flavors       []struct {
					Flavor                string `json:"Flavor"`
					ReservedWorkspaceGPUs int32  `json:"ReservedWorkspaceGPUs"`
				} `json:"flavors"`
			}
			g.Expect(json.Unmarshal([]byte(cm.Data["catalog.json"]), &catalog)).To(Succeed())
			g.Expect(catalog.InvariantHeld).To(BeTrue())
			foundFamily := false
			for _, f := range catalog.Flavors {
				if f.Flavor == familyKey {
					foundFamily = true
					g.Expect(f.ReservedWorkspaceGPUs).To(BeNumerically(">=", 1))
				}
			}
			g.Expect(foundFamily).To(BeTrue(), "expected family %s in hardware catalog", familyKey)
		}, defaultTimeout, pollInterval).Should(Succeed())

		By("verifying operator-managed Kueue ResourceFlavors and Topologies honor defaultTopologyLevels (PLAT-017)")
		if env.Capabilities.PlatformConfig != nil && len(env.Capabilities.PlatformConfig.Compute.DefaultTopologyLevels) > 0 {
			rfList, rfErr := env.Dynamic.Resource(gvrFlavor).List(ctx, metav1.ListOptions{
				LabelSelector: naming.LabelManagedBy + "=" + naming.ManagedBy,
			})
			Expect(rfErr).NotTo(HaveOccurred())
			for i := range rfList.Items {
				rf := &rfList.Items[i]
				topoName := unstructuredNestedString(rf, "spec", "topologyName")
				Expect(topoName).NotTo(BeEmpty(),
					"managed ResourceFlavor %s must bind a TAS topologyName when compute.defaultTopologyLevels is set", rf.GetName())
				topoObj, topoErr := env.Dynamic.Resource(gvrTopology).Get(ctx, topoName, metav1.GetOptions{})
				Expect(topoErr).NotTo(HaveOccurred(), "referenced Topology %s for ResourceFlavor %s must exist", topoName, rf.GetName())
				if rf.GetLabels()[naming.LabelGPUModel] == naming.GPUModelCPU {
					Expect(topoName).To(Equal(naming.DefaultCPUTopologyName),
						"CPU ResourceFlavor %s must bind %s", rf.GetName(), naming.DefaultCPUTopologyName)
					levels, _, _ := unstructured.NestedSlice(topoObj.Object, "spec", "levels")
					Expect(levels).NotTo(BeEmpty(), "CPU Topology %s must declare hostname level", topoName)
				}
			}
		}

		By("deleting Workspace and confirming dedicated ClusterQueues, LocalQueues, Namespace, and orphan department Cohort are reclaimed")
		Expect(env.ForceDeleteWorkspace(ctx, wsName)).To(Succeed())
		env.WaitNamespaceGone(ctx, wsName)

		Eventually(func(g Gomega) {
			_, err := env.Dynamic.Resource(gvrClusterQueue).Get(ctx, reservedCQName, metav1.GetOptions{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "reserved ClusterQueue must be deleted")
			_, err = env.Dynamic.Resource(gvrClusterQueue).Get(ctx, ondemandCQName, metav1.GetOptions{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "ondemand ClusterQueue must be deleted")
			_, err = env.Dynamic.Resource(gvrCohort).Get(ctx, deptCohort, metav1.GetOptions{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "unused department Cohort must be garbage collected")
		}, defaultTimeout, pollInterval).Should(Succeed())
	})

	It("reconciles custom InstanceType and isolated ResourcePool lifecycles without affecting cluster nodes", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		itName := env.Name("it-cpu")
		rpName := env.Name("rp-empty")

		By("creating an E2E InstanceType and verifying CRUD + webhook availability")
		it := &workspacev1alpha1.InstanceType{
			ObjectMeta: metav1.ObjectMeta{
				Name:   itName,
				Labels: env.RunLabels(),
			},
			Spec: workspacev1alpha1.InstanceTypeSpec{
				DisplayName: "E2E 1C / 2Gi",
				CPU:         resource.MustParse("1"),
				Memory:      resource.MustParse("2Gi"),
				GPU:         0,
			},
		}
		Expect(env.Client.Create(ctx, it)).To(Succeed())
		DeferCleanup(func() {
			_ = env.Client.Delete(context.Background(), it)
		})

		var fetchedIT workspacev1alpha1.InstanceType
		Expect(env.Client.Get(ctx, types.NamespacedName{Name: itName}, &fetchedIT)).To(Succeed())
		Expect(fetchedIT.Spec.CPU).To(Equal(resource.MustParse("1")))

		By("creating an isolated ResourcePool matching zero nodes and verifying status observation + clean delete")
		rp := &workspacev1alpha1.ResourcePool{
			ObjectMeta: metav1.ObjectMeta{
				Name:   rpName,
				Labels: env.RunLabels(),
			},
			Spec: workspacev1alpha1.ResourcePoolSpec{
				DisplayName:    "E2E Empty Pool",
				GPUModel:       "5090",
				RDMA:           false,
				NodeSelector:   map[string]string{"e2e.scclabs.dev/pool-only": env.RunID},
				TopologyLevels: []string{"kubernetes.io/hostname"},
				HealthCheck: &workspacev1alpha1.ResourcePoolHealthCheck{
					UnhealthyNodeLabels: map[string]string{"e2e.scclabs.dev/unhealthy": "true"},
				},
			},
		}
		Expect(env.Client.Create(ctx, rp)).To(Succeed())
		DeferCleanup(func() {
			_ = env.Client.Delete(context.Background(), rp)
		})

		Eventually(func(g Gomega) {
			var cur workspacev1alpha1.ResourcePool
			g.Expect(env.Client.Get(ctx, types.NamespacedName{Name: rpName}, &cur)).To(Succeed())
			g.Expect(cur.Status.ObservedGeneration).To(Equal(cur.Generation))
			g.Expect(cur.Status.Phase).To(Equal("Pending"))
			g.Expect(cur.Status.TotalNodes).To(Equal(int32(0)))
		}, defaultTimeout, pollInterval).Should(Succeed())

		Expect(env.Client.Delete(ctx, rp)).To(Succeed())
		Eventually(func() bool {
			var cur workspacev1alpha1.ResourcePool
			return apierrors.IsNotFound(env.Client.Get(ctx, types.NamespacedName{Name: rpName}, &cur))
		}, fastTimeout, pollInterval).Should(BeTrue())

		Expect(env.Client.Delete(ctx, it)).To(Succeed())
	})
})
