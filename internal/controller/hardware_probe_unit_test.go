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
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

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
	poolName, _, _, rdma := autoElasticPoolIdentity(node)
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
			Provisioning: v1.ResourcePoolProvisioningOnDemand,
			NodeSelector: map[string]string{naming.LabelAutoPool: poolName},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(node, drifted).Build()

	if err := ensureAutoElasticPoolForNode(context.Background(), c, node); err != nil {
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

	// Initial synthesis with default HostNetwork config.
	var cfg platform.InstanceTypes
	cfg.RDMA.Mode = string(v1.RDMAModeHostNetwork)
	if err := ensureHardwareInstanceTypes(context.Background(), c, []*corev1.Node{rdmaNode}, cfg); err != nil {
		t.Fatal(err)
	}

	var it8 v1.InstanceType
	if err := c.Get(context.Background(), client.ObjectKey{Name: "gpu-h800-8x"}, &it8); err != nil {
		t.Fatal(err)
	}
	if it8.Spec.RDMA == nil || it8.Spec.RDMA.Mode != v1.RDMAModeHostNetwork {
		t.Fatalf("initial gpu-h800-8x rdma = %+v, want HostNetwork", it8.Spec.RDMA)
	}

	// ConfigMap switches to Multus: auto-managed full-node InstanceType must sync.
	cfg.RDMA = platform.InstanceTypeRDMA{
		Mode:        string(v1.RDMAModeMultus),
		Resources:   corev1.ResourceList{"rdma/roce_gdr": resource.MustParse("8")},
		Annotations: map[string]string{"k8s.v1.cni.cncf.io/networks": "kube-system/roce-net"},
	}
	if err := ensureHardwareInstanceTypes(context.Background(), c, []*corev1.Node{rdmaNode}, cfg); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKey{Name: "gpu-h800-8x"}, &it8); err != nil {
		t.Fatal(err)
	}
	if it8.Spec.RDMA == nil || it8.Spec.RDMA.Mode != v1.RDMAModeMultus ||
		it8.Spec.RDMA.Annotations["k8s.v1.cni.cncf.io/networks"] != "kube-system/roce-net" {
		t.Fatalf("synced gpu-h800-8x rdma = %+v, want Multus", it8.Spec.RDMA)
	}

	// Reconciling a non-RDMA node must not wipe Spec.RDMA on gpu-h800-8x.
	if err := ensureHardwareInstanceTypes(context.Background(), c, []*corev1.Node{nonRDMANode}, cfg); err != nil {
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
	if err := ensureHardwareInstanceTypes(context.Background(), c, []*corev1.Node{rdmaNode}, cfg); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKey{Name: "gpu-h800-8x"}, &it8); err != nil {
		t.Fatal(err)
	}
	if it8.Spec.RDMA == nil || it8.Spec.RDMA.Mode != v1.RDMAModeMultus {
		t.Fatalf("manual InstanceType was overwritten: %+v", it8.Spec.RDMA)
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
				naming.LabelRDMAMode:    string(v1.RDMAModeHostNetwork),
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
