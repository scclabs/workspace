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
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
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
