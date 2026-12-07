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
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestEnsureAutoElasticPoolCorrectsDriftedHardware(t *testing.T) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-1", Labels: map[string]string{
			naming.LabelGPUModel:    "5090",
			naming.LabelNetworkRDMA: valueTrue,
		}},
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{
			instancetype.ResourceGPU: *resource.NewQuantity(8, resource.DecimalSI),
		}},
	}
	poolName, _, _, rdma := autoElasticPoolIdentity(node, nil)
	if poolName != "elastic-5090-rdma" || !rdma {
		t.Fatalf("auto pool identity = %s rdma=%v, want elastic-5090-rdma rdma=true", poolName, rdma)
	}
	// The stored pool lost spec.rdma, e.g. through a stale full-object update.
	drifted := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{
			Name:        poolName,
			Annotations: map[string]string{naming.AnnotationAutoManaged: valueTrue},
		},
		Spec: v1.ResourcePoolSpec{
			GPUModel:     "5090",
			NodeSelector: map[string]string{naming.LabelAutoPool: poolName},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(node, drifted).Build()

	if err := ensureAutoElasticPoolForNode(context.Background(), c, node, nil, nil); err != nil {
		t.Fatal(err)
	}
	var got v1.ResourcePool
	if err := c.Get(context.Background(), client.ObjectKey{Name: poolName}, &got); err != nil {
		t.Fatal(err)
	}
	if !got.Spec.RDMA || got.Spec.GPUModel != "5090" {
		t.Fatalf("auto pool hardware = %q rdma=%v, want 5090 rdma=true", got.Spec.GPUModel, got.Spec.RDMA)
	}
}

func TestEnsureHardwareInstanceTypesSyncsAutoManagedRDMA(t *testing.T) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}

	rdmaNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "h800-rdma-1",
			Labels: map[string]string{
				naming.LabelGPUProduct:  "NVIDIA-H800-80GB",
				naming.LabelNetworkRDMA: valueTrue,
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:       resource.MustParse("120"),
				corev1.ResourceMemory:    resource.MustParse("1088Gi"),
				instancetype.ResourceGPU: resource.MustParse("8"),
			},
		},
	}
	nonRDMANode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "h800-plain-1",
			Labels: map[string]string{naming.LabelGPUProduct: "NVIDIA-H800-80GB"},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:       resource.MustParse("120"),
				corev1.ResourceMemory:    resource.MustParse("1088Gi"),
				instancetype.ResourceGPU: resource.MustParse("8"),
			},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(rdmaNode, nonRDMANode).Build()

	// Initial synthesis with default IB config.
	var cfg platform.InstanceTypes
	cfg.RDMA.Mode = string(v1.RDMAModeIB)
	if err := reconcileHardwareInstanceTypes(context.Background(), c, cfg, platform.GPUConfig{}); err != nil {
		t.Fatal(err)
	}

	var it8 v1.InstanceType
	if err := c.Get(context.Background(), client.ObjectKey{Name: "gpu-h800-8x"}, &it8); err != nil {
		t.Fatal(err)
	}
	if it8.Spec.RDMA == nil || it8.Spec.RDMA.Mode != v1.RDMAModeIB {
		t.Fatalf("initial gpu-h800-8x rdma = %+v, want IB", it8.Spec.RDMA)
	}

	// ConfigMap switches to Multus: auto-managed full-node InstanceType must sync.
	cfg.RDMA = platform.InstanceTypeRDMA{
		Mode:        string(v1.RDMAModeMultus),
		Resources:   corev1.ResourceList{"rdma/roce_gdr": resource.MustParse("8")},
		Annotations: map[string]string{"k8s.v1.cni.cncf.io/networks": "kube-system/roce-net"},
	}
	if err := reconcileHardwareInstanceTypes(context.Background(), c, cfg, platform.GPUConfig{}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKey{Name: "gpu-h800-8x"}, &it8); err != nil {
		t.Fatal(err)
	}
	if it8.Spec.RDMA == nil || it8.Spec.RDMA.Mode != v1.RDMAModeMultus ||
		it8.Spec.RDMA.Annotations["k8s.v1.cni.cncf.io/networks"] != "kube-system/roce-net" {
		t.Fatalf("synced gpu-h800-8x rdma = %+v, want Multus", it8.Spec.RDMA)
	}

	// Once only a non-RDMA node remains, Spec.RDMA on gpu-h800-8x must not be wiped.
	if err := c.Delete(context.Background(), rdmaNode); err != nil {
		t.Fatal(err)
	}
	if err := reconcileHardwareInstanceTypes(context.Background(), c, cfg, platform.GPUConfig{}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKey{Name: "gpu-h800-8x"}, &it8); err != nil {
		t.Fatal(err)
	}
	if it8.Spec.RDMA == nil || it8.Spec.RDMA.Mode != v1.RDMAModeMultus {
		t.Fatalf("non-RDMA node wiped gpu-h800-8x rdma: %+v", it8.Spec.RDMA)
	}

	// Removing auto-managed preserves manual admin customization.
	delete(it8.Annotations, naming.AnnotationAutoManaged)
	if err := c.Update(context.Background(), &it8); err != nil {
		t.Fatal(err)
	}
	cfg.RDMA = platform.InstanceTypeRDMA{Mode: string(v1.RDMAModeIB)}
	if err := reconcileHardwareInstanceTypes(context.Background(), c, cfg, platform.GPUConfig{}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKey{Name: "gpu-h800-8x"}, &it8); err != nil {
		t.Fatal(err)
	}
	if it8.Spec.RDMA == nil || it8.Spec.RDMA.Mode != v1.RDMAModeMultus {
		t.Fatalf("manual InstanceType was overwritten: %+v", it8.Spec.RDMA)
	}
}

func TestReconcileHardwareInstanceTypesPrunesStaleAndProtectsAdmin(t *testing.T) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}

	cpNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "mn-1",
			Labels: map[string]string{"node-role.kubernetes.io/control-plane": ""},
		},
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("64"),
			corev1.ResourceMemory: resource.MustParse("256Gi"),
		}},
	}
	gpuNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "gn-1",
			Labels: map[string]string{naming.LabelGPUProduct: "NVIDIA-GeForce-RTX-5090"},
		},
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{
			corev1.ResourceCPU:       resource.MustParse("128"),
			corev1.ResourceMemory:    resource.MustParse("1024Gi"),
			instancetype.ResourceGPU: resource.MustParse("8"),
		}},
	}
	staleCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "cpu-61c234g",
			Annotations: map[string]string{naming.AnnotationAutoManaged: valueTrue},
		},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("61"),
			Memory: resource.MustParse("234Gi"),
		},
	}
	adminCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-4c8g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("4"),
			Memory: resource.MustParse("8Gi"),
		},
	}
	customizedGPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "gpu-5090-4x",
			Annotations: map[string]string{naming.AnnotationAutoManaged: valueTrue},
		},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("48"),
			Memory:   resource.MustParse("400Gi"),
			GPU:      4,
			GPUModel: "NVIDIA-GeForce-RTX-5090",
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).
		WithObjects(cpNode, gpuNode, staleCPU, adminCPU, customizedGPU).
		Build()
	cfg, _ := platform.Parse(nil)

	if err := reconcileHardwareInstanceTypes(context.Background(), c, cfg.InstanceTypes, cfg.GPU); err != nil {
		t.Fatal(err)
	}

	var list v1.InstanceTypeList
	if err := c.List(context.Background(), &list); err != nil {
		t.Fatal(err)
	}
	got := map[string]v1.InstanceType{}
	for _, it := range list.Items {
		got[it.Name] = it
	}
	if _, exists := got["cpu-61c234g"]; exists {
		t.Fatalf("expected stale auto-managed cpu-61c234g to be pruned")
	}
	if _, exists := got["cpu-4c8g"]; !exists {
		t.Fatalf("expected admin-managed cpu-4c8g to be preserved")
	}
	for _, want := range []string{"gpu-5090-1x", "gpu-5090-2x", "gpu-5090-4x", "gpu-5090-8x"} {
		if _, exists := got[want]; !exists {
			t.Fatalf("missing expected InstanceType %q; got %v", want, got)
		}
	}
	gpu4 := got["gpu-5090-4x"]
	if gpu4.Spec.CPU.Cmp(resource.MustParse("48")) != 0 {
		t.Fatalf("expected customized gpu-5090-4x CPU=48 to be preserved, got %s", gpu4.Spec.CPU.String())
	}
}

func TestReconcileHardwareInstanceTypesPreservesGPUDuringPluginFlapAndPrunesOnNodeDelete(t *testing.T) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}

	flappingGPU := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "gn-1",
			Labels: map[string]string{naming.LabelGPUProduct: "NVIDIA-GeForce-RTX-5090"},
		},
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("128"),
			corev1.ResourceMemory: resource.MustParse("1024Gi"),
		}},
	}
	existingGPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "gpu-5090-8x",
			Annotations: map[string]string{naming.AnnotationAutoManaged: valueTrue},
		},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("125"),
			Memory:   resource.MustParse("990Gi"),
			GPU:      8,
			GPUModel: "NVIDIA-GeForce-RTX-5090",
		},
	}
	staleCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "cpu-125c990g",
			Annotations: map[string]string{naming.AnnotationAutoManaged: valueTrue},
		},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("125"),
			Memory: resource.MustParse("990Gi"),
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).
		WithObjects(flappingGPU, existingGPU, staleCPU).
		Build()
	r := &NodeHardwareProbeReconciler{Client: c}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "gn-1"},
	}); err != nil {
		t.Fatal(err)
	}

	var list v1.InstanceTypeList
	if err := c.List(context.Background(), &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != 1 || list.Items[0].Name != "gpu-5090-8x" {
		t.Fatalf("during device plugin flap, expected only gpu-5090-8x to remain, got %v", list.Items)
	}

	// Once the GPU node is actually removed, reconciling the deleted node prunes gpu-5090-8x.
	if err := c.Delete(context.Background(), flappingGPU); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "gn-1"},
	}); err != nil {
		t.Fatal(err)
	}
	list = v1.InstanceTypeList{}
	if err := c.List(context.Background(), &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != 0 {
		t.Fatalf("after GPU node deletion, expected all auto-managed InstanceTypes to be pruned, got %v", list.Items)
	}
}

func TestNodeHardwareProbeReconcileDeterministicAcrossSameModelNodes(t *testing.T) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}

	nodeA := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "h800-a",
			Labels: map[string]string{
				naming.LabelGPUProduct:  "NVIDIA-H800-80GB",
				naming.LabelNetworkRDMA: valueTrue,
				naming.LabelRDMAMode:    string(v1.RDMAModeIB),
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:       resource.MustParse("120"),
				corev1.ResourceMemory:    resource.MustParse("1088Gi"),
				instancetype.ResourceGPU: resource.MustParse("8"),
				"rdma/ib_hca":            resource.MustParse("8"),
			},
		},
	}
	nodeB := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "h800-b",
			Labels: map[string]string{
				naming.LabelGPUProduct:  "NVIDIA-H800-80GB",
				naming.LabelNetworkRDMA: valueTrue,
				naming.LabelRDMAMode:    string(v1.RDMAModeMultus),
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:       resource.MustParse("120"),
				corev1.ResourceMemory:    resource.MustParse("1088Gi"),
				instancetype.ResourceGPU: resource.MustParse("8"),
				"rdma/roce_hca":          resource.MustParse("8"),
			},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(nodeA, nodeB).Build()
	r := &NodeHardwareProbeReconciler{Client: c}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "h800-a"}}); err != nil {
		t.Fatal(err)
	}
	var afterA v1.InstanceType
	if err := c.Get(context.Background(), client.ObjectKey{Name: "gpu-h800-8x"}, &afterA); err != nil {
		t.Fatal(err)
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "h800-b"}}); err != nil {
		t.Fatal(err)
	}
	var afterB v1.InstanceType
	if err := c.Get(context.Background(), client.ObjectKey{Name: "gpu-h800-8x"}, &afterB); err != nil {
		t.Fatal(err)
	}

	if afterA.Spec.RDMA == nil || afterB.Spec.RDMA == nil ||
		afterA.Spec.RDMA.Mode != v1.RDMAModeIB || afterB.Spec.RDMA.Mode != v1.RDMAModeIB {
		t.Fatalf("expected deterministic IB RDMA mode without oscillation: afterA=%+v afterB=%+v",
			afterA.Spec.RDMA, afterB.Spec.RDMA)
	}
}

func TestNodeHardwareProbeMultiVendorGPUAndAutoPoolEvent(t *testing.T) {
	s := newControllerTestScheme(t)
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: "gpu:\n  resourceNames:\n    - enflame.com/gcu\n",
		},
	}
	amdNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "amd-node-1",
			Labels: map[string]string{"amd.com/gpu.product-name": "AMD-Instinct-MI300X"},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("128"),
				corev1.ResourceMemory: resource.MustParse("1024Gi"),
				"amd.com/gpu":         resource.MustParse("8"),
			},
		},
	}
	gcuNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gcu-node-1",
		},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{Key: "enflame.com/gcu", Effect: corev1.TaintEffectNoSchedule}},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("64"),
				corev1.ResourceMemory: resource.MustParse("256Gi"),
				"enflame.com/gcu":     resource.MustParse("4"),
			},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(cfgCM, amdNode, gcuNode).Build()
	rec := events.NewFakeRecorder(16)
	r := &NodeHardwareProbeReconciler{
		Client:   c,
		Config:   &platform.Loader{Reader: c, Namespace: platform.DefaultNamespace},
		Recorder: rec,
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "amd-node-1"}}); err != nil {
		t.Fatalf("Reconcile amd-node-1: %v", err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "gcu-node-1"}}); err != nil {
		t.Fatalf("Reconcile gcu-node-1: %v", err)
	}

	// Verify auto-managed ResourcePools and Events.
	for _, wantPool := range []struct {
		name  string
		model string
	}{
		{"elastic-mi300x", "mi300x"},
		{"elastic-gcu", "gcu"},
	} {
		var rp v1.ResourcePool
		if err := c.Get(context.Background(), client.ObjectKey{Name: wantPool.name}, &rp); err != nil {
			t.Fatalf("expected auto pool %s: %v", wantPool.name, err)
		}
		if rp.Spec.GPUModel != wantPool.model {
			t.Fatalf("pool %s GPUModel = %q, want %q", wantPool.name, rp.Spec.GPUModel, wantPool.model)
		}
	}
	evs := drainRecorderEvents(rec)
	if len(evs) != 2 || !strings.Contains(evs[0], "AutoPoolCreated") || !strings.Contains(evs[1], "AutoPoolCreated") {
		t.Fatalf("expected 2 AutoPoolCreated events, got %v", evs)
	}

	// Re-reconcile same nodes => no duplicate AutoPoolCreated event.
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "amd-node-1"}}); err != nil {
		t.Fatal(err)
	}
	if evs := drainRecorderEvents(rec); len(evs) != 0 {
		t.Fatalf("expected no duplicate AutoPoolCreated event, got %v", evs)
	}

	// Verify synthesized multi-vendor InstanceTypes carry exact vendor resource in spec.gpuModel.
	var itAMD, itGCU v1.InstanceType
	if err := c.Get(context.Background(), client.ObjectKey{Name: "gpu-mi300x-8x"}, &itAMD); err != nil {
		t.Fatalf("expected gpu-mi300x-8x: %v", err)
	}
	if itAMD.Spec.GPUModel != "amd.com/gpu" {
		t.Fatalf("gpu-mi300x-8x GPUModel = %q, want amd.com/gpu", itAMD.Spec.GPUModel)
	}
	if err := c.Get(context.Background(), client.ObjectKey{Name: "gpu-gcu-4x"}, &itGCU); err != nil {
		t.Fatalf("expected gpu-gcu-4x: %v", err)
	}
	if itGCU.Spec.GPUModel != "enflame.com/gcu" {
		t.Fatalf("gpu-gcu-4x GPUModel = %q, want enflame.com/gcu", itGCU.Spec.GPUModel)
	}

	// Device-plugin flap on AMD node preserves gpu-mi300x-8x.
	var curAMD corev1.Node
	if err := c.Get(context.Background(), client.ObjectKey{Name: "amd-node-1"}, &curAMD); err != nil {
		t.Fatal(err)
	}
	delete(curAMD.Status.Allocatable, "amd.com/gpu")
	if err := c.Status().Update(context.Background(), &curAMD); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "amd-node-1"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKey{Name: "gpu-mi300x-8x"}, &itAMD); err != nil {
		t.Fatalf("expected gpu-mi300x-8x preserved during AMD plugin flap: %v", err)
	}
}

func TestHardwareProbeSingleMergedNodePatch(t *testing.T) {
	s := newControllerTestScheme(t)
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "h800-fresh",
			Labels: map[string]string{
				naming.LabelGPUProduct:         "NVIDIA-H800-80GB",
				naming.LegacyLabelProvisioning: "old",
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:       resource.MustParse("128"),
				corev1.ResourceMemory:    resource.MustParse("1024Gi"),
				instancetype.ResourceGPU: resource.MustParse("8"),
				"rdma/hca":               resource.MustParse("8"),
			},
		},
	}
	fc := fake.NewClientBuilder().WithScheme(s).WithObjects(node).Build()
	cc := &countingClient{Client: fc}
	r := &NodeHardwareProbeReconciler{Client: cc}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "h800-fresh"}}); err != nil {
		t.Fatal(err)
	}
	if cc.nodePatches.Load() != 1 {
		t.Fatalf("expected exactly 1 merged Node patch for normalized + auto-pool labels, got %d", cc.nodePatches.Load())
	}
	var got corev1.Node
	if err := fc.Get(context.Background(), client.ObjectKey{Name: "h800-fresh"}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Labels[naming.LabelGPUModel] != "h800" ||
		got.Labels[naming.LabelNetworkRDMA] != valueTrue ||
		got.Labels[naming.LabelAutoPool] != "elastic-h800-rdma" ||
		got.Labels[naming.LegacyLabelProvisioning] != "" {
		t.Fatalf("unexpected merged labels: %v", got.Labels)
	}

	// Steady-state reconcile performs 0 Node patches.
	cc.resetCounts()
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "h800-fresh"}}); err != nil {
		t.Fatal(err)
	}
	if cc.nodePatches.Load() != 0 {
		t.Fatalf("expected 0 Node patches on steady-state reconcile, got %d", cc.nodePatches.Load())
	}
}

func TestCoalescedSingletonTriggerBurst(t *testing.T) {
	trig := newCoalescedSingletonTrigger(25 * time.Millisecond)
	defer trig.Stop()

	for range 5000 {
		trig.Trigger()
	}

	select {
	case <-trig.Channel():
	case <-time.After(time.Second):
		t.Fatal("expected coalesced trigger event")
	}

	// No extra duplicate event should arrive from the 5,000-trigger burst.
	select {
	case ev := <-trig.Channel():
		t.Fatalf("expected exactly 1 coalesced event, got extra %v", ev)
	case <-time.After(60 * time.Millisecond):
	}

	// A subsequent trigger after completion schedules a fresh coalesced run.
	trig.Trigger()
	select {
	case <-trig.Channel():
	case <-time.After(time.Second):
		t.Fatal("expected trailing trigger event")
	}
}

func TestHardwareProbeResourcePoolWatchScoping(t *testing.T) {
	s := newControllerTestScheme(t)
	n1 := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{naming.LabelAutoPool: "elastic-h800", "team": "a"}}}
	n2 := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n2", Labels: map[string]string{naming.LabelAutoPool: "elastic-a100", "team": "b"}}}
	fc := fake.NewClientBuilder().WithScheme(s).WithObjects(n1, n2).Build()
	r := &NodeHardwareProbeReconciler{Client: fc}
	h := r.resourcePoolWatchHandler()

	drainQueue := func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) []string {
		var names []string
		for q.Len() > 0 {
			item, _ := q.Get()
			names = append(names, item.Name)
			q.Done(item)
		}
		return names
	}

	// 1. Auto-managed ResourcePool Create & Update enqueue ZERO nodes.
	wq := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	defer wq.ShutDown()
	autoRP := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800", Annotations: map[string]string{naming.AnnotationAutoManaged: valueTrue}},
		Spec:       v1.ResourcePoolSpec{NodeSelector: map[string]string{naming.LabelAutoPool: "elastic-h800"}},
	}
	h.Create(context.Background(), event.CreateEvent{Object: autoRP}, wq)
	h.Update(context.Background(), event.UpdateEvent{ObjectOld: autoRP, ObjectNew: autoRP.DeepCopy()}, wq)
	if got := drainQueue(wq); len(got) != 0 {
		t.Fatalf("auto-managed pool Create/Update should enqueue 0 nodes, got %v", got)
	}

	// 2. Auto-managed ResourcePool Delete enqueues ONLY n1 (matching LabelAutoPool).
	h.Delete(context.Background(), event.DeleteEvent{Object: autoRP}, wq)
	if got := drainQueue(wq); len(got) != 1 || got[0] != "n1" {
		t.Fatalf("auto-managed pool Delete should enqueue only [n1], got %v", got)
	}

	// 3. Manual ResourcePool Create enqueues ONLY matching node [n1], not n2.
	manualRP := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a-pool"},
		Spec:       v1.ResourcePoolSpec{NodeSelector: map[string]string{"team": "a"}},
	}
	h.Create(context.Background(), event.CreateEvent{Object: manualRP}, wq)
	if got := drainQueue(wq); len(got) != 1 || got[0] != "n1" {
		t.Fatalf("manual pool Create should enqueue only [n1], got %v", got)
	}

	// 4. Manual pool non-selector Update (e.g. DisplayName/Taints) enqueues 0 nodes.
	manualUpdated := manualRP.DeepCopy()
	manualUpdated.Spec.DisplayName = "Renamed"
	h.Update(context.Background(), event.UpdateEvent{ObjectOld: manualRP, ObjectNew: manualUpdated}, wq)
	if got := drainQueue(wq); len(got) != 0 {
		t.Fatalf("manual pool non-selector Update should enqueue 0 nodes, got %v", got)
	}
}

func TestPlatformPriorityClassesGateDevBox(t *testing.T) {
	s := newControllerTestScheme(t)

	// DevBox disabled (default): kp-devbox must NOT be created.
	cOff := fake.NewClientBuilder().WithScheme(s).Build()
	if err := ensurePlatformPriorityClasses(context.Background(), cOff, false); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{naming.PriorityInferHigh, naming.PriorityTrain, naming.PrioritySpotOpportunistic} {
		if err := cOff.Get(context.Background(), client.ObjectKey{Name: want}, &schedulingv1.PriorityClass{}); err != nil {
			t.Fatalf("expected PriorityClass %s: %v", want, err)
		}
	}
	if err := cOff.Get(context.Background(), client.ObjectKey{Name: naming.PriorityDevBox}, &schedulingv1.PriorityClass{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected kp-devbox omitted when integrations.devBox=false, got err=%v", err)
	}

	// DevBox enabled: kp-devbox IS created.
	cOn := fake.NewClientBuilder().WithScheme(s).Build()
	if err := ensurePlatformPriorityClasses(context.Background(), cOn, true); err != nil {
		t.Fatal(err)
	}
	if err := cOn.Get(context.Background(), client.ObjectKey{Name: naming.PriorityDevBox}, &schedulingv1.PriorityClass{}); err != nil {
		t.Fatalf("expected kp-devbox created when integrations.devBox=true: %v", err)
	}
}
