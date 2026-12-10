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
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/capacity"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func benchControllerScheme(b *testing.B) *runtime.Scheme {
	b.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		b.Fatal(err)
	}
	if err := v1.AddToScheme(s); err != nil {
		b.Fatal(err)
	}
	return s
}

// indexedBenchClient models controller-runtime's SharedIndexInformer O(1) FieldIndexer
// lookups on top of client-go/tools/cache.Indexer while delegating unindexed calls.
type indexedBenchClient struct {
	client.Client
	indexers map[schema.GroupVersionKind]toolscache.Indexer
}

func (c *indexedBenchClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	var lo client.ListOptions
	lo.ApplyOptions(opts)
	if lo.FieldSelector != nil {
		reqs := lo.FieldSelector.Requirements()
		if len(reqs) == 1 {
			var gvk schema.GroupVersionKind
			switch typedList := list.(type) {
			case *v1.NamespaceQueueList:
				gvk = v1.GroupVersion.WithKind("NamespaceQueue")
			case *corev1.ServiceAccountList:
				gvk = corev1.SchemeGroupVersion.WithKind("ServiceAccount")
			case *rbacv1.RoleBindingList:
				gvk = rbacv1.SchemeGroupVersion.WithKind("RoleBinding")
			case *unstructured.UnstructuredList:
				gvk = typedList.GroupVersionKind()
				gvk.Kind = strings.TrimSuffix(gvk.Kind, "List")
			}
			if idx, ok := c.indexers[gvk]; ok {
				items, err := idx.ByIndex(reqs[0].Field, reqs[0].Value)
				if err != nil {
					return err
				}
				switch typed := list.(type) {
				case *v1.NamespaceQueueList:
					typed.Items = typed.Items[:0]
					for _, raw := range items {
						typed.Items = append(typed.Items, *raw.(*v1.NamespaceQueue))
					}
				case *corev1.ServiceAccountList:
					typed.Items = typed.Items[:0]
					for _, raw := range items {
						typed.Items = append(typed.Items, *raw.(*corev1.ServiceAccount))
					}
				case *rbacv1.RoleBindingList:
					typed.Items = typed.Items[:0]
					for _, raw := range items {
						typed.Items = append(typed.Items, *raw.(*rbacv1.RoleBinding))
					}
				case *unstructured.UnstructuredList:
					typed.Items = typed.Items[:0]
					for _, raw := range items {
						typed.Items = append(typed.Items, *raw.(*unstructured.Unstructured))
					}
				}
				return nil
			}
		}
	}
	return c.Client.List(ctx, list, opts...)
}

func benchmarkFamilyHasGuaranteedGPUs(b *testing.B, n int) {
	s := benchControllerScheme(b)
	idx := toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{
		IndexQueueGuaranteeFamily: func(obj any) ([]string, error) {
			return ExtractQueueGuaranteeFamilies(obj.(client.Object)), nil
		},
	})
	models := []string{"a100", "l40s", "h100", "h800"}
	for i := range n {
		nq := &v1.NamespaceQueue{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("ns-%05d", i)},
			Spec: v1.NamespaceQueueSpec{
				WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
					Guarantees: []v1.WorkspaceComputeQuota{{
						GPUModel:       models[i%len(models)],
						RDMA:           true,
						GuaranteedGPUs: 8,
					}},
				},
			},
		}
		if err := idx.Add(nq); err != nil {
			b.Fatal(err)
		}
	}
	base := fake.NewClientBuilder().WithScheme(s).Build()
	cl := &indexedBenchClient{
		Client: base,
		indexers: map[schema.GroupVersionKind]toolscache.Indexer{
			v1.GroupVersion.WithKind("NamespaceQueue"): idx,
		},
	}
	r := &ResourcePoolReconciler{Client: cl}
	pool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-b200-rdma"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "b200", RDMA: true},
	}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		has, err := r.familyHasGuaranteedGPUs(ctx, pool, nil)
		if err != nil || has {
			b.Fatalf("unexpected has=%v err=%v", has, err)
		}
	}
}

func BenchmarkFamilyHasGuaranteedGPUs_100(b *testing.B) {
	benchmarkFamilyHasGuaranteedGPUs(b, 100)
}

func BenchmarkFamilyHasGuaranteedGPUs_10000(b *testing.B) {
	benchmarkFamilyHasGuaranteedGPUs(b, 10000)
}

func benchmarkPruneRemovedAccounts(b *testing.B, n int) {
	s := benchControllerScheme(b)
	byAccessNS := func(obj any) ([]string, error) {
		if v := obj.(client.Object).GetLabels()[naming.LabelAccessNamespace]; v != "" {
			return []string{v}, nil
		}
		return nil, nil
	}
	saIdx := toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{IndexAccessNamespace: byAccessNS})
	rbIdx := toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{IndexAccessNamespace: byAccessNS})
	for i := range n {
		ns := fmt.Sprintf("ns-%05d", i)
		saName := fmt.Sprintf("sa-%05d", i)
		sa := &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:      saName,
				Namespace: "workspace-accounts",
				Labels: map[string]string{
					naming.LabelOwnerKind:       naming.OwnerKindNamespaceAccess,
					naming.LabelAccessNamespace: ns,
				},
			},
		}
		rb := &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "rb-" + saName,
				Namespace: ns,
				Labels: map[string]string{
					naming.LabelOwnerKind:       naming.OwnerKindNamespaceAccess,
					naming.LabelAccessNamespace: ns,
				},
			},
		}
		if err := saIdx.Add(sa); err != nil {
			b.Fatal(err)
		}
		if err := rbIdx.Add(rb); err != nil {
			b.Fatal(err)
		}
	}
	cl := &indexedBenchClient{
		Client: fake.NewClientBuilder().WithScheme(s).Build(),
		indexers: map[schema.GroupVersionKind]toolscache.Indexer{
			corev1.SchemeGroupVersion.WithKind("ServiceAccount"): saIdx,
			rbacv1.SchemeGroupVersion.WithKind("RoleBinding"):    rbIdx,
		},
	}
	r := &NamespaceAccessReconciler{Client: cl}
	targetNS := "ns-00000"
	desiredSAs := map[string]struct{}{"sa-00000": {}}
	desiredRBs := map[string]struct{}{"rb-sa-00000": {}}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := r.pruneRemovedAccounts(ctx, cl, "workspace-accounts", targetNS, desiredSAs, desiredRBs); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPruneRemovedAccounts_100(b *testing.B) {
	benchmarkPruneRemovedAccounts(b, 100)
}

func BenchmarkPruneRemovedAccounts_10000(b *testing.B) {
	benchmarkPruneRemovedAccounts(b, 10000)
}

func benchmarkPruneStaleQueues(b *testing.B, n int) {
	s := benchControllerScheme(b)
	byLabel := func(key string) toolscache.IndexFunc {
		return func(obj any) ([]string, error) {
			if v := obj.(client.Object).GetLabels()[key]; v != "" {
				return []string{v}, nil
			}
			return nil, nil
		}
	}
	lqIdx := toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{
		IndexQueueNamespace: byLabel(naming.LabelQueueNamespace),
		IndexWorkspaceName:  byLabel(naming.LabelWorkspace),
	})
	cqIdx := toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{
		IndexQueueNamespace: byLabel(naming.LabelQueueNamespace),
		IndexWorkspaceName:  byLabel(naming.LabelWorkspace),
	})
	for i := range n {
		ns := fmt.Sprintf("ns-%05d", i)
		lq := &unstructured.Unstructured{}
		lq.SetGroupVersionKind(kf.LocalQueueGVK)
		lq.SetNamespace(ns)
		lq.SetName("ondemand")
		lq.SetLabels(map[string]string{
			naming.LabelQueueNamespace: ns,
			naming.LabelWorkspace:      ns,
		})
		cq := &unstructured.Unstructured{}
		cq.SetGroupVersionKind(kf.ClusterQueueGVK)
		cq.SetName(naming.QueueClusterQueue(ns, "ondemand"))
		cq.SetLabels(map[string]string{
			naming.LabelQueueNamespace: ns,
			naming.LabelWorkspace:      ns,
		})
		if err := lqIdx.Add(lq); err != nil {
			b.Fatal(err)
		}
		if err := cqIdx.Add(cq); err != nil {
			b.Fatal(err)
		}
	}
	cl := &indexedBenchClient{
		Client: fake.NewClientBuilder().WithScheme(s).Build(),
		indexers: map[schema.GroupVersionKind]toolscache.Indexer{
			kf.LocalQueueGVK:   lqIdx,
			kf.ClusterQueueGVK: cqIdx,
		},
	}
	r := &NamespaceQueueReconciler{Client: cl, Kueue: true}
	targetNS := "ns-00000"
	wantLQs := map[string]bool{"ondemand": true}
	wantCQs := map[string]bool{naming.QueueClusterQueue(targetNS, "ondemand"): true}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := r.pruneStaleQueues(ctx, targetNS, targetNS, wantLQs, wantCQs); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPruneStaleQueues_100(b *testing.B) {
	benchmarkPruneStaleQueues(b, 100)
}

func BenchmarkPruneStaleQueues_10000(b *testing.B) {
	benchmarkPruneStaleQueues(b, 10000)
}

func BenchmarkCacheTransform_Pod100(b *testing.B) {
	envs := make([]corev1.EnvVar, 0, 32)
	for range 32 {
		envs = append(envs, corev1.EnvVar{Name: "LARGE_VAR", Value: strings.Repeat("x", 256)})
	}
	template := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-0",
			Namespace: "team-a",
			Labels:    map[string]string{naming.LabelQueueClass: "Spot", "app": "train"},
			Annotations: map[string]string{
				annotationLastAppliedConfig: strings.Repeat("a", 2048),
			},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kube-scheduler"}},
		},
		Spec: corev1.PodSpec{
			NodeName: "node-0",
			Containers: []corev1.Container{{
				Name:    "main",
				Command: []string{"python", "-c", strings.Repeat("y", 512)},
				Env:     envs,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("8"),
						corev1.ResourceMemory: resource.MustParse("64Gi"),
					},
				},
			}},
		},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Message: strings.Repeat("c", 256)}},
		},
	}
	rawBefore, _ := json.Marshal(&template)
	strippedAny, _ := StripPodCacheTransform()(template.DeepCopy())
	rawAfter, _ := json.Marshal(strippedAny)

	transform := StripPodCacheTransform()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for range 100 {
			p := template.DeepCopy()
			if _, err := transform(p); err != nil {
				b.Fatal(err)
			}
		}
	}
	b.ReportMetric(float64(len(rawBefore)), "rawBytesBefore")
	b.ReportMetric(float64(len(rawAfter)), "rawBytesAfter")
}

func BenchmarkNodeAccountingStore_100kPods_Delta(b *testing.B) {
	store := NewNodeAccountingStore()
	const (
		totalPods  = 100000
		totalNodes = 2000
	)
	nodeNames := make([]string, totalNodes)
	for i := range totalNodes {
		nodeNames[i] = fmt.Sprintf("gpu-node-%04d", i)
	}
	cpuReq := resource.MustParse("8")
	memReq := resource.MustParse("64Gi")
	gpuReq := resource.MustParse("1")
	baseReqs := corev1.ResourceList{
		corev1.ResourceCPU:       cpuReq,
		corev1.ResourceMemory:    memReq,
		instancetype.ResourceGPU: gpuReq,
	}
	for i := range totalPods {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("pod-%06d", i),
				Namespace: "team-scale",
				UID:       types.UID(fmt.Sprintf("uid-%06d", i)),
			},
			Spec: corev1.PodSpec{
				NodeName: nodeNames[i%totalNodes],
				Containers: []corev1.Container{{
					Resources: corev1.ResourceRequirements{Requests: baseReqs},
				}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		store.UpsertPod(p)
	}

	probePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-churn",
			Namespace: "team-scale",
			UID:       "uid-churn",
			Labels:    map[string]string{naming.LabelQueueClass: "Spot"},
		},
		Spec: corev1.PodSpec{
			NodeName: nodeNames[0],
			Containers: []corev1.Container{{
				Resources: corev1.ResourceRequirements{Requests: baseReqs},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	b.ReportAllocs()
	b.ResetTimer()
	i := 0
	for b.Loop() {
		probePod.Spec.NodeName = nodeNames[i%totalNodes]
		store.UpsertPod(probePod)
		_, _, _, _, _ = store.NodeTotals(probePod.Spec.NodeName)
		i++
	}
}

func BenchmarkClusterHardwareCatalog_10kQueues_Lookup(b *testing.B) {
	cat := NewClusterHardwareCatalog()
	pools := []v1.ResourcePool{
		{ObjectMeta: metav1.ObjectMeta{Name: "elastic-h800-rdma"}, Spec: v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true}},
		{ObjectMeta: metav1.ObjectMeta{Name: "elastic-h100-rdma"}, Spec: v1.ResourcePoolSpec{GPUModel: "h100", RDMA: true}},
		{ObjectMeta: metav1.ObjectMeta{Name: "elastic-a100"}, Spec: v1.ResourcePoolSpec{GPUModel: "a100"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "elastic-cpu"}, Spec: v1.ResourcePoolSpec{GPUModel: "cpu"}},
	}
	res := capacity.ClusterCapacityResult{
		Phase:         phaseReady,
		InvariantHeld: true,
		Flavors: []capacity.FlavorStatus{
			{Flavor: "a100", GPUModel: "a100", GPUResource: "nvidia.com/gpu", HealthyNodes: 500, SchedulableGPUs: 4000},
			{Flavor: "cpu", GPUModel: "cpu", HealthyNodes: 1000},
			{Flavor: "h100-rdma", GPUModel: "h100", GPUResource: "nvidia.com/gpu", RDMA: true, HealthyNodes: 500, SchedulableGPUs: 4000},
			{Flavor: "h800-rdma", GPUModel: "h800", GPUResource: "nvidia.com/gpu", RDMA: true, HealthyNodes: 1000, SchedulableGPUs: 8000},
		},
	}
	cat.Update(res, pools, []string{"nvidia.com/gpu"}, []string{"rdma/hca"})

	const totalQueues = 10000
	queues := make([]v1.NamespaceQueue, totalQueues)
	for i := range totalQueues {
		queues[i] = v1.NamespaceQueue{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("team-%05d", i)},
			Spec: v1.NamespaceQueueSpec{
				ResourcePools: []string{"elastic-h800-rdma", "elastic-cpu"},
				WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
					Guarantees: []v1.WorkspaceComputeQuota{{
						GPUModel:       "h800",
						RDMA:           true,
						GuaranteedGPUs: 8,
					}},
				},
			},
		}
	}
	computeCfg := platform.ComputeConfig{}

	b.ReportAllocs()
	b.ResetTimer()
	idx := 0
	for b.Loop() {
		snap := cat.Load()
		nq := &queues[idx%totalQueues]
		for _, poolName := range nq.Spec.ResourcePools {
			if !snap.HasPool(poolName) {
				b.Fatalf("missing pool %s", poolName)
			}
		}
		if _, err := capacity.BuildNamespaceQueues(nq, &snap.CapacityResult, snap.Pools, computeCfg); err != nil {
			b.Fatal(err)
		}
		idx++
	}
}

func BenchmarkApplyIfChanged_SteadyStateNoOp(b *testing.B) {
	s := benchControllerScheme(b)
	fc := fake.NewClientBuilder().WithScheme(s).WithRESTMapper(newKueueTestRESTMapper(false)).Build()
	ctx := context.Background()

	borrowZero := int32(0)
	cq := kf.ClusterQueue(kf.ClusterQueueOptions{
		Namespace:  "team-bench",
		QueueName:  naming.OndemandQueueName,
		Cohort:     naming.RootCohort,
		QueueClass: "OnDemand",
		Flavors: []kf.FlavorQuota{
			{Name: "h800-rdma", NominalGPU: 8},
			{Name: "a100", NominalGPU: 0, BorrowLimitPtr: &borrowZero},
			{Name: "cpu", NominalGPU: 0},
		},
		GPUResources:   []string{"nvidia.com/gpu"},
		ExtraResources: []string{"rdma/hca"},
	})
	if applied, err := applyIfChanged(ctx, fc, cq.DeepCopy()); err != nil || !applied {
		b.Fatalf("seed applyIfChanged: applied=%v err=%v", applied, err)
	}

	cc := &countingClient{Client: fc}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		applied, err := applyIfChanged(ctx, cc, cq)
		if err != nil || applied {
			b.Fatalf("expected steady-state no-op: applied=%v err=%v", applied, err)
		}
	}
	if cc.applies.Load() != 0 {
		b.Fatalf("expected 0 API applies in steady state, got %d", cc.applies.Load())
	}
}

// BenchmarkPodTransform_100kPods exercises the Pod cache Transform over a 100k Pod
// population. Red line: the stripped payload must stay under 1.2 KiB per Pod.
func BenchmarkPodTransform_100kPods(b *testing.B) {
	const totalPods = 100000
	pods := make([]*corev1.Pod, totalPods)
	for i := range totalPods {
		envs := make([]corev1.EnvVar, 0, 16)
		for e := range 16 {
			envs = append(envs, corev1.EnvVar{Name: fmt.Sprintf("VAR_%d", e), Value: strings.Repeat("x", 64)})
		}
		pods[i] = &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("pod-%06d", i),
				Namespace: fmt.Sprintf("team-%03d", i%256),
				UID:       types.UID(fmt.Sprintf("uid-%06d", i)),
				Labels: map[string]string{
					naming.LabelQueueClass:   "Spot",
					naming.LabelInstanceType: "h800-1x",
				},
				Annotations: map[string]string{
					annotationLastAppliedConfig:   strings.Repeat("a", 512),
					"workspace.scclabs.dev/queue": "ondemand",
				},
				ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kube-scheduler"}},
			},
			Spec: corev1.PodSpec{
				NodeName:          fmt.Sprintf("gpu-node-%04d", i%2000),
				PriorityClassName: naming.PrioritySpotOpportunistic,
				Volumes:           []corev1.Volume{{Name: "data"}},
				Containers: []corev1.Container{{
					Name:    "trainer",
					Image:   "nvcr.io/nvidia/pytorch:24.07",
					Command: []string{"python", "-c", strings.Repeat("z", 256)},
					Env:     envs,
					VolumeMounts: []corev1.VolumeMount{{
						Name: "data", MountPath: "/data",
					}},
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:                    resource.MustParse("8"),
							corev1.ResourceMemory:                 resource.MustParse("64Gi"),
							corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
						},
					},
				}},
			},
			Status: corev1.PodStatus{
				Phase:      corev1.PodRunning,
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			},
		}
	}

	transform := StripPodCacheTransform()
	rawBefore, err := json.Marshal(pods[0])
	if err != nil {
		b.Fatal(err)
	}
	sampleAny, err := transform(pods[0].DeepCopy())
	if err != nil {
		b.Fatal(err)
	}
	rawAfter, err := json.Marshal(sampleAny)
	if err != nil {
		b.Fatal(err)
	}
	if len(rawAfter) >= 1229 {
		b.Fatalf("stripped Pod payload %d bytes exceeds 1.2 KiB budget", len(rawAfter))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		if _, err := transform(pods[i%totalPods]); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(len(rawAfter)), "stripped-bytes/pod")
	b.ReportMetric(float64(len(rawBefore)), "raw-bytes/pod")
}

// BenchmarkNodeTransform_10kNodes exercises the Node cache Transform over a 10k Node
// population carrying kubelet image/volume status churn.
func BenchmarkNodeTransform_10kNodes(b *testing.B) {
	const totalNodes = 10000
	nodes := make([]*corev1.Node, totalNodes)
	images := make([]corev1.ContainerImage, 0, 32)
	for i := range 32 {
		images = append(images, corev1.ContainerImage{
			Names:     []string{fmt.Sprintf("registry.example.com/train:%d", i)},
			SizeBytes: 1 << 30,
		})
	}
	for i := range totalNodes {
		nodes[i] = &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:            fmt.Sprintf("gpu-node-%05d", i),
				UID:             types.UID(fmt.Sprintf("node-uid-%05d", i)),
				ResourceVersion: "123456",
				Labels: map[string]string{
					naming.LabelGPUProduct:        "NVIDIA-H800",
					naming.LabelNetworkRDMA:       "true",
					naming.LabelPool:              "pool-a",
					"topology.kubernetes.io/zone": "az-1",
				},
				Annotations: map[string]string{
					annotationLastAppliedConfig:        strings.Repeat("a", 1024),
					naming.AnnotationManagedPoolTaints: `{"pool-a":[]}`,
				},
				ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubelet"}},
			},
			Spec: corev1.NodeSpec{
				PodCIDR: "10.244.0.0/24",
				Taints:  []corev1.Taint{{Key: naming.TaintDedicatedPool, Effect: corev1.TaintEffectNoSchedule}},
			},
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{
					corev1.ResourceCPU:                    resource.MustParse("128"),
					corev1.ResourceMemory:                 resource.MustParse("1Ti"),
					corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
				},
				Capacity: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("128")},
				Images:   images,
				VolumesInUse: []corev1.UniqueVolumeName{
					"kubernetes.io/csi/pv-1", "kubernetes.io/csi/pv-2",
				},
				Conditions: []corev1.NodeCondition{
					{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
					{Type: corev1.NodeMemoryPressure, Status: corev1.ConditionFalse},
				},
			},
		}
	}

	transform := StripNodeCacheTransform()
	rawBefore, err := json.Marshal(nodes[0])
	if err != nil {
		b.Fatal(err)
	}
	sampleAny, err := transform(nodes[0].DeepCopy())
	if err != nil {
		b.Fatal(err)
	}
	rawAfter, err := json.Marshal(sampleAny)
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		if _, err := transform(nodes[i%totalNodes]); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(len(rawAfter)), "stripped-bytes/node")
	b.ReportMetric(float64(len(rawBefore)), "raw-bytes/node")
}
