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
	"context"
	"os"
	"path/filepath"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const minimalKueueTopologyCRDYAML = `apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: topologies.kueue.x-k8s.io
spec:
  group: kueue.x-k8s.io
  names:
    kind: Topology
    listKind: TopologyList
    plural: topologies
    singular: topology
  scope: Cluster
  versions:
  - name: v1beta2
    served: true
    storage: true
    schema:
      openAPIV3Schema:
        type: object
        properties:
          spec:
            type: object
            required:
            - levels
            properties:
              levels:
                type: array
                items:
                  type: object
                  required:
                  - nodeLabel
                  properties:
                    nodeLabel:
                      type: string
`

var _ = Describe("PLAT-017 ResourceFlavor CEL upgrade validation", func() {
	It("allows SSA in-place upgrade of a non-TAS CPU ResourceFlavor to ws-topo-cpu and enforces immutability thereafter", func() {
		const rfName = "cel-plat017-cpu-upgrade"
		// Strip managed-by=workspace so suite_test's background CohortProjectionReconciler
		// does not sweep this synthetic CEL fixture mid-test.
		stripManagedBy := func(u *unstructured.Unstructured) {
			lbls := u.GetLabels()
			delete(lbls, naming.LabelManagedBy)
			u.SetLabels(lbls)
		}
		legacyRF := kueue.ResourceFlavorWithTopology(rfName, "elastic-cpu", map[string]string{
			naming.LabelGPUModel: naming.GPUModelCPU,
		}, nil, "")
		stripManagedBy(legacyRF)
		Expect(k8sClient.Create(ctx, legacyRF)).To(Succeed())
		DeferCleanup(func() {
			del := &unstructured.Unstructured{}
			del.SetGroupVersionKind(kueue.ResourceFlavorGVK)
			del.SetName(rfName)
			_ = k8sClient.Delete(ctx, del)
		})

		// Transition spec.topologyName from unset -> ws-topo-cpu must satisfy Kueue's CEL rules.
		upgradedRF := kueue.ResourceFlavorWithTopology(rfName, "elastic-cpu", map[string]string{
			naming.LabelGPUModel: naming.GPUModelCPU,
		}, nil, naming.DefaultCPUTopologyName)
		stripManagedBy(upgradedRF)
		changed, err := applyIfChanged(ctx, k8sClient, upgradedRF)
		Expect(err).NotTo(HaveOccurred())
		Expect(changed).To(BeTrue())

		live := &unstructured.Unstructured{}
		live.SetGroupVersionKind(kueue.ResourceFlavorGVK)
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: rfName}, live)).To(Succeed())
		gotTopo, found, err := unstructured.NestedString(live.Object, "spec", "topologyName")
		Expect(err).NotTo(HaveOccurred())
		Expect(found).To(BeTrue())
		Expect(gotTopo).To(Equal(naming.DefaultCPUTopologyName))

		// Second applyIfChanged is a steady-state no-op.
		changed, err = applyIfChanged(ctx, k8sClient, upgradedRF)
		Expect(err).NotTo(HaveOccurred())
		Expect(changed).To(BeFalse())

		// Once set, clearing topologyName must be rejected by Kueue's CEL immutability rule.
		clearedRF := kueue.ResourceFlavorWithTopology(rfName, "elastic-cpu", map[string]string{
			naming.LabelGPUModel: naming.GPUModelCPU,
		}, nil, "")
		stripManagedBy(clearedRF)
		_, err = applyIfChanged(ctx, k8sClient, clearedRF)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected CEL Invalid error when clearing topologyName, got %v", err)
	})
})

// TestCohortProjectionCPUTASTopologyEnvtest verifies end-to-end against a real kube-apiserver
// (with Kueue ResourceFlavor, ClusterQueue, Cohort, and Topology CRDs installed) that a cluster
// configuring compute.defaultTopologyLevels with both GPU and CPU pools:
//   - creates Topology/ws-topo-default and Topology/ws-topo-cpu (kubernetes.io/hostname),
//   - upgrades an existing non-TAS ResourceFlavor/cpu in-place past real Kueue CEL validation,
//   - never mixes TAS and non-TAS ResourceFlavors inside a projected ClusterQueue.
func TestCohortProjectionCPUTASTopologyEnvtest(t *testing.T) {
	testCtx := context.Background()

	topoDir := t.TempDir()
	topoCRDPath := filepath.Join(topoDir, "topologies.kueue.x-k8s.io.yaml")
	if err := os.WriteFile(topoCRDPath, []byte(minimalKueueTopologyCRDYAML), 0o600); err != nil {
		t.Fatalf("write Topology CRD: %v", err)
	}

	env := &envtest.Environment{
		CRDDirectoryPaths: []string{
			filepath.Join("..", "..", "config", "crd", "bases"),
			filepath.Join("testdata", "crds"),
			topoDir,
		},
		ErrorIfCRDPathMissing: true,
	}
	if dir := getFirstFoundEnvTestBinaryDir(); dir != "" {
		env.BinaryAssetsDirectory = dir
	}

	restCfg, err := env.Start()
	if err != nil {
		t.Fatalf("start envtest: %v", err)
	}
	t.Cleanup(func() {
		if stopErr := env.Stop(); stopErr != nil {
			t.Errorf("stop envtest: %v", stopErr)
		}
	})

	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("add core scheme: %v", err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatalf("add workspace scheme: %v", err)
	}
	cl, err := client.New(restCfg, client.Options{Scheme: s})
	if err != nil {
		t.Fatalf("create envtest client: %v", err)
	}

	if err := cl.Create(testCtx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: configNamespace},
	}); err != nil {
		t.Fatalf("create platform namespace: %v", err)
	}
	if err := cl.Create(testCtx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: configNamespace},
		Data: map[string]string{
			platform.ConfigKey: `compute:
  defaultTopologyLevels:
    - nvidia.com/superpod-su
    - kubernetes.io/hostname
`,
		},
	}); err != nil {
		t.Fatalf("create platform config: %v", err)
	}

	createReadyNode := func(name string, labels map[string]string, gpus int64) {
		t.Helper()
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		}
		if err := cl.Create(testCtx, node); err != nil {
			t.Fatalf("create Node %s: %v", name, err)
		}
		alloc := corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("32"),
			corev1.ResourceMemory: resource.MustParse("128Gi"),
		}
		if gpus > 0 {
			alloc[instancetype.ResourceGPU] = *resource.NewQuantity(gpus, resource.DecimalSI)
		}
		node.Status = corev1.NodeStatus{
			Allocatable: alloc,
			Capacity:    alloc,
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		}
		if err := cl.Status().Update(testCtx, node); err != nil {
			t.Fatalf("update Node %s status: %v", name, err)
		}
	}

	createReadyNode("gpu-5090-1", map[string]string{
		naming.LabelGPUProduct:  "NVIDIA-GeForce-RTX-5090",
		naming.LabelNetworkRDMA: "false",
	}, 4)
	createReadyNode("gpu-5090-rdma-1", map[string]string{
		naming.LabelGPUProduct:  "NVIDIA-GeForce-RTX-5090",
		naming.LabelNetworkRDMA: "true",
	}, 8)
	createReadyNode("cpu-worker-1", map[string]string{
		naming.LabelGPUModel: naming.GPUModelCPU,
	}, 0)

	for _, rp := range []*v1.ResourcePool{
		{ObjectMeta: metav1.ObjectMeta{Name: "elastic-5090"}, Spec: v1.ResourcePoolSpec{GPUModel: "5090"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "elastic-5090-rdma"}, Spec: v1.ResourcePoolSpec{GPUModel: "5090", RDMA: true}},
		{ObjectMeta: metav1.ObjectMeta{Name: "elastic-cpu"}, Spec: v1.ResourcePoolSpec{GPUModel: naming.GPUModelCPU}},
	} {
		if err := cl.Create(testCtx, rp); err != nil {
			t.Fatalf("create ResourcePool %s: %v", rp.Name, err)
		}
	}

	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-infer"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{{GPUModel: "5090", GPUs: 2}},
				},
				OnDemand: &v1.WorkspaceElasticQueueSpec{Enabled: new(true)},
			},
		},
	}
	if err := cl.Create(testCtx, ws); err != nil {
		t.Fatalf("create Workspace: %v", err)
	}

	// Seed a legacy non-TAS CPU ResourceFlavor (no spec.topologyName) to verify live upgrade.
	legacyCPURF := kueue.ResourceFlavorWithTopology(naming.GPUModelCPU, "elastic-cpu", map[string]string{
		naming.LabelGPUModel: naming.GPUModelCPU,
	}, nil, "")
	if err := cl.Create(testCtx, legacyCPURF); err != nil {
		t.Fatalf("create legacy ResourceFlavor/cpu: %v", err)
	}

	r := &CohortProjectionReconciler{
		Client:    cl,
		APIReader: cl,
		Config:    &platformloader.Loader{Reader: cl, Namespace: configNamespace},
	}
	req := ctrl.Request{NamespacedName: client.ObjectKey{Name: naming.RootCohort}}
	if _, err := r.Reconcile(testCtx, req); err != nil {
		t.Fatalf("CohortProjectionReconciler.Reconcile failed: %v", err)
	}

	// Verify both managed Topologies exist with exact expected levels.
	assertTopoLevels := func(name string, want []string) {
		t.Helper()
		topo := &unstructured.Unstructured{}
		topo.SetGroupVersionKind(kueue.TopologyGVK)
		if err := cl.Get(testCtx, client.ObjectKey{Name: name}, topo); err != nil {
			t.Fatalf("get Topology %s: %v", name, err)
		}
		rawLevels, _, _ := unstructured.NestedSlice(topo.Object, "spec", "levels")
		if len(rawLevels) != len(want) {
			t.Fatalf("Topology %s levels = %v, want %v", name, rawLevels, want)
		}
		for i, wantLvl := range want {
			gotLvl, _ := rawLevels[i].(map[string]any)["nodeLabel"].(string)
			if gotLvl != wantLvl {
				t.Fatalf("Topology %s level[%d] = %q, want %q", name, i, gotLvl, wantLvl)
			}
		}
	}
	assertTopoLevels(naming.DefaultClusterTopologyName, []string{"nvidia.com/superpod-su", corev1.LabelHostname})
	assertTopoLevels(naming.DefaultCPUTopologyName, []string{corev1.LabelHostname})

	// Verify ClusterQueue/shared-root-gpu-pool-ondemand contains both GPU and CPU flavors and every flavor has TAS topologyName set.
	cqName := naming.SharedClusterQueue(naming.RootCohort, naming.OndemandQueueName)
	cq := &unstructured.Unstructured{}
	cq.SetGroupVersionKind(kueue.ClusterQueueGVK)
	if err := cl.Get(testCtx, client.ObjectKey{Name: cqName}, cq); err != nil {
		t.Fatalf("get ClusterQueue %s: %v", cqName, err)
	}
	rgs, _, _ := unstructured.NestedSlice(cq.Object, "spec", "resourceGroups")
	if len(rgs) == 0 {
		t.Fatalf("ClusterQueue %s has no resourceGroups", cqName)
	}
	seenFlavors := map[string]string{}
	for _, rg := range rgs {
		flavors, _, _ := unstructured.NestedSlice(rg.(map[string]any), "flavors")
		for _, fl := range flavors {
			flName, _ := fl.(map[string]any)["name"].(string)
			rf := &unstructured.Unstructured{}
			rf.SetGroupVersionKind(kueue.ResourceFlavorGVK)
			if err := cl.Get(testCtx, client.ObjectKey{Name: flName}, rf); err != nil {
				t.Fatalf("get ResourceFlavor %s referenced by %s: %v", flName, cqName, err)
			}
			topoName, _, _ := unstructured.NestedString(rf.Object, "spec", "topologyName")
			if topoName == "" {
				t.Fatalf("ClusterQueue %s mixes non-TAS flavor %s with TAS flavors", cqName, flName)
			}
			seenFlavors[flName] = topoName
		}
	}
	for wantFlavor, wantTopo := range map[string]string{
		"5090":             naming.DefaultClusterTopologyName,
		"5090-rdma":        naming.DefaultClusterTopologyName,
		naming.GPUModelCPU: naming.DefaultCPUTopologyName,
	} {
		if got := seenFlavors[wantFlavor]; got != wantTopo {
			t.Fatalf("ClusterQueue %s flavor %s topologyName = %q, want %q (all=%v)", cqName, wantFlavor, got, wantTopo, seenFlavors)
		}
	}

	// Second reconcile must remain idempotent with zero errors.
	if _, err := r.Reconcile(testCtx, req); err != nil {
		t.Fatalf("second Reconcile failed: %v", err)
	}
}
