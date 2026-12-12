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

package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	authnv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
)

func benchScheme(b *testing.B) *runtime.Scheme {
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

func BenchmarkPodMutator_Handle_Create(b *testing.B) {
	s := benchScheme(b)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-bench",
			Labels: map[string]string{
				naming.LabelWorkspace:     "team-bench",
				naming.LabelWebhookMutate: "true",
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-bench"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue:        "ondemand",
				DefaultInstanceType: "h800-1x",
			},
		},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "h800-1x"},
		Spec: v1.InstanceTypeSpec{
			GPUModel: "h800",
			GPU:      1,
			CPU:      resource.MustParse("8"),
			Memory:   resource.MustParse("64Gi"),
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, it).Build()
	mutator := &PodMutator{
		Client:       cl,
		Decoder:      admission.NewDecoder(s),
		KueueEnabled: true,
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-pod",
			Namespace: "team-bench",
			Labels:    map[string]string{naming.LabelInstanceType: "h800-1x"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "main",
				Image: "nvcr.io/nvidia/pytorch:24.07",
			}},
		},
	}
	raw, err := json.Marshal(pod)
	if err != nil {
		b.Fatal(err)
	}
	req := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-bench",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:workspace-accounts:tenant-bench"},
			Object:    runtime.RawExtension{Raw: raw},
		},
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		resp := mutator.Handle(ctx, req)
		if !resp.Allowed {
			b.Fatalf("expected allowed, got %s", resp.Result.Message)
		}
	}
}

func BenchmarkWorkloadMutator_Handle_Update(b *testing.B) {
	s := benchScheme(b)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-bench",
			Labels: map[string]string{
				naming.LabelWorkspace:     "team-bench",
				naming.LabelWebhookMutate: "true",
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-bench"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue:        "ondemand",
				DefaultInstanceType: "h800-1x",
			},
		},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "h800-1x"},
		Spec: v1.InstanceTypeSpec{
			GPUModel: "h800",
			GPU:      1,
			CPU:      resource.MustParse("8"),
			Memory:   resource.MustParse("64Gi"),
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, it).Build()
	mutator := &WorkloadMutator{
		Client:       cl,
		KueueEnabled: true,
	}

	one := int32(1)
	job := &batchv1.Job{
		TypeMeta: metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "bench-job",
			Namespace: "team-bench",
			Labels: map[string]string{
				naming.LabelInstanceType: "h800-1x",
				labelKueueQueueName:      "ondemand",
			},
		},
		Spec: batchv1.JobSpec{
			Parallelism: &one,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						"security.workspace.scclabs.dev/verified": "true",
					},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Tolerations: []corev1.Toleration{{
						Key:      naming.TaintDedicatedPool,
						Operator: corev1.TolerationOpEqual,
						Value:    "pool-a",
						Effect:   corev1.TaintEffectNoSchedule,
					}},
					Containers: []corev1.Container{{
						Name:  "trainer",
						Image: "nvcr.io/nvidia/pytorch:24.07",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:       resource.MustParse("8"),
								corev1.ResourceMemory:    resource.MustParse("64Gi"),
								instancetype.ResourceGPU: resource.MustParse("1"),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:       resource.MustParse("8"),
								corev1.ResourceMemory:    resource.MustParse("64Gi"),
								instancetype.ResourceGPU: resource.MustParse("1"),
							},
						},
					}},
				},
			},
		},
	}
	raw, err := json.Marshal(job)
	if err != nil {
		b.Fatal(err)
	}
	req := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Update,
			Namespace: "team-bench",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:kueue-system:kueue-controller-manager"},
			Object:    runtime.RawExtension{Raw: raw},
			OldObject: runtime.RawExtension{Raw: raw},
		},
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		resp := mutator.Handle(ctx, req)
		if !resp.Allowed {
			b.Fatalf("expected allowed, got %s", resp.Result.Message)
		}
	}
}

func BenchmarkPodUpperBoundResources(b *testing.B) {
	restartAlways := corev1.ContainerRestartPolicyAlways
	spec := &corev1.PodSpec{
		InitContainers: []corev1.Container{
			{
				Name: "init-heavy",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("2"),
						corev1.ResourceMemory: resource.MustParse("4Gi"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("4"),
						corev1.ResourceMemory: resource.MustParse("8Gi"),
					},
				},
			},
			{
				Name:          "sidecar",
				RestartPolicy: &restartAlways,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("500m"),
						corev1.ResourceMemory: resource.MustParse("1Gi"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("1"),
						corev1.ResourceMemory: resource.MustParse("2Gi"),
					},
				},
			},
		},
		Containers: []corev1.Container{
			{
				Name: "main",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:       resource.MustParse("16"),
						corev1.ResourceMemory:    resource.MustParse("128Gi"),
						instancetype.ResourceGPU: resource.MustParse("2"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:       resource.MustParse("32"),
						corev1.ResourceMemory:    resource.MustParse("256Gi"),
						instancetype.ResourceGPU: resource.MustParse("2"),
					},
				},
			},
			{
				Name: "helper",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("1"),
						corev1.ResourceMemory: resource.MustParse("2Gi"),
					},
				},
			},
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		bounds, err := podUpperBoundResourcesWithExtra(spec, nil)
		if err != nil || bounds.gpu != 2 || bounds.nvidiaGPU != 2 || bounds.milliCPU <= 0 || bounds.memBytes <= 0 {
			b.Fatalf("unexpected result bounds=%+v err=%v", bounds, err)
		}
	}
}

// inMemoryCatalogReader emulates controller-runtime's informer cache (DeepCopyInto,
// without fake.Client's JSON serialization overhead) so benchmarks also measure
// real production webhook CPU and allocation cost.
type inMemoryCatalogReader struct {
	client.Reader
	namespaces    map[string]*corev1.Namespace
	workspaces    map[string]*v1.Workspace
	instanceTypes map[string]*v1.InstanceType
}

func (r *inMemoryCatalogReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	switch out := obj.(type) {
	case *corev1.Namespace:
		if ns, ok := r.namespaces[key.Name]; ok {
			ns.DeepCopyInto(out)
			return nil
		}
		return errors.NewNotFound(schema.GroupResource{Resource: "namespaces"}, key.Name)
	case *v1.Workspace:
		if ws, ok := r.workspaces[key.Name]; ok {
			ws.DeepCopyInto(out)
			return nil
		}
		return errors.NewNotFound(schema.GroupResource{Group: v1.GroupVersion.Group, Resource: "workspaces"}, key.Name)
	case *v1.InstanceType:
		if it, ok := r.instanceTypes[key.Name]; ok {
			it.DeepCopyInto(out)
			return nil
		}
		return errors.NewNotFound(schema.GroupResource{Group: v1.GroupVersion.Group, Resource: "instancetypes"}, key.Name)
	}
	if r.Reader != nil {
		return r.Reader.Get(ctx, key, obj, opts...)
	}
	return errors.NewNotFound(schema.GroupResource{}, key.Name)
}

func newBenchCatalogFixtures() (*corev1.Namespace, *v1.InstanceType, *inMemoryCatalogReader) {
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-bench",
			Labels: map[string]string{
				naming.LabelWorkspace:     "team-bench",
				naming.LabelWebhookMutate: "true",
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-bench"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue:        "ondemand",
				DefaultInstanceType: "h800-1x",
			},
		},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "h800-1x"},
		Spec: v1.InstanceTypeSpec{
			GPUModel: "h800",
			GPU:      1,
			CPU:      resource.MustParse("8"),
			Memory:   resource.MustParse("64Gi"),
		},
	}
	cat := &inMemoryCatalogReader{
		namespaces:    map[string]*corev1.Namespace{ns.Name: ns},
		workspaces:    map[string]*v1.Workspace{ws.Name: ws},
		instanceTypes: map[string]*v1.InstanceType{it.Name: it},
	}
	return ns, it, cat
}

func BenchmarkPodMutator_Handle_Create_CachedCatalog(b *testing.B) {
	s := benchScheme(b)
	ns, it, cat := newBenchCatalogFixtures()
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, it).Build()
	cat.Reader = cl
	mutator := &PodMutator{
		Client:        cl,
		CatalogReader: cat,
		Decoder:       admission.NewDecoder(s),
		KueueEnabled:  true,
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-pod",
			Namespace: "team-bench",
			Labels:    map[string]string{naming.LabelInstanceType: "h800-1x"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "main",
				Image: "nvcr.io/nvidia/pytorch:24.07",
			}},
		},
	}
	raw, err := json.Marshal(pod)
	if err != nil {
		b.Fatal(err)
	}
	req := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-bench",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:workspace-accounts:tenant-bench"},
			Object:    runtime.RawExtension{Raw: raw},
		},
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		resp := mutator.Handle(ctx, req)
		if !resp.Allowed {
			b.Fatalf("expected allowed, got %s", resp.Result.Message)
		}
	}
}

func BenchmarkWorkloadMutator_Handle_Update_NoOp(b *testing.B) {
	s := benchScheme(b)
	ns, it, cat := newBenchCatalogFixtures()
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, it).Build()
	cat.Reader = cl
	mutator := &WorkloadMutator{
		Client:        cl,
		CatalogReader: cat,
		KueueEnabled:  true,
	}

	one := int32(1)
	rc := runtimeClassNVIDIA
	job := &batchv1.Job{
		TypeMeta: metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "bench-job-noop",
			Namespace: "team-bench",
			Labels: map[string]string{
				naming.LabelInstanceType: "h800-1x",
				labelKueueQueueName:      "ondemand",
			},
		},
		Spec: batchv1.JobSpec{
			Parallelism: &one,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						naming.LabelInstanceType: "h800-1x",
					},
					Annotations: map[string]string{
						"security.workspace.scclabs.dev/verified": "true",
					},
				},
				Spec: corev1.PodSpec{
					RestartPolicy:    corev1.RestartPolicyNever,
					RuntimeClassName: &rc,
					Tolerations: []corev1.Toleration{{
						Key:      naming.TaintDedicatedPool,
						Operator: corev1.TolerationOpEqual,
						Value:    "pool-a",
						Effect:   corev1.TaintEffectNoSchedule,
					}},
					Containers: []corev1.Container{{
						Name:  "trainer",
						Image: "nvcr.io/nvidia/pytorch:24.07",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:       resource.MustParse("8"),
								corev1.ResourceMemory:    resource.MustParse("64Gi"),
								instancetype.ResourceGPU: resource.MustParse("1"),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:       resource.MustParse("8"),
								corev1.ResourceMemory:    resource.MustParse("64Gi"),
								instancetype.ResourceGPU: resource.MustParse("1"),
							},
						},
					}},
				},
			},
		},
	}
	raw, err := json.Marshal(job)
	if err != nil {
		b.Fatal(err)
	}
	req := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Update,
			Namespace: "team-bench",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:kueue-system:kueue-controller-manager"},
			Object:    runtime.RawExtension{Raw: raw},
			OldObject: runtime.RawExtension{Raw: raw},
		},
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		resp := mutator.Handle(ctx, req)
		if !resp.Allowed || len(resp.Patches) != 0 {
			b.Fatalf("expected allowed no-op, got allowed=%v patches=%d", resp.Allowed, len(resp.Patches))
		}
	}
}

func BenchmarkWorkloadMutator_Handle_Update_JobSet(b *testing.B) {
	s := benchScheme(b)
	ns, it, cat := newBenchCatalogFixtures()
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, it).Build()
	cat.Reader = cl
	mutator := &WorkloadMutator{
		Client:        cl,
		CatalogReader: cat,
		KueueEnabled:  true,
	}

	makeJobSet := func(suspend bool) []byte {
		js := map[string]any{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata": map[string]any{
				"name":      "bench-jobset",
				"namespace": "team-bench",
				"labels": map[string]string{
					naming.LabelInstanceType: "h800-1x",
					labelKueueQueueName:      "ondemand",
				},
			},
			"spec": map[string]any{
				"suspend": suspend,
				"replicatedJobs": []any{
					map[string]any{
						"name":     "leader",
						"replicas": 1,
						"template": map[string]any{
							"spec": map[string]any{
								"template": map[string]any{
									"metadata": map[string]any{
										"labels": map[string]string{naming.LabelInstanceType: "h800-1x"},
									},
									"spec": map[string]any{
										"runtimeClassName": runtimeClassNVIDIA,
										"containers": []any{
											map[string]any{
												"name":  "leader",
												"image": "nvcr.io/nvidia/pytorch:24.07",
												"resources": map[string]any{
													"requests": map[string]string{"cpu": "7900m", "memory": "65408Mi", "nvidia.com/gpu": "1"},
													"limits":   map[string]string{"cpu": "7900m", "memory": "65408Mi", "nvidia.com/gpu": "1"},
												},
											},
											map[string]any{
												"name":  "metrics",
												"image": "prom/node-exporter:v1.8",
												"env": []any{
													map[string]any{"name": "NVIDIA_VISIBLE_DEVICES", "value": "void"},
												},
												"resources": map[string]any{
													"requests": map[string]string{"cpu": "100m", "memory": "128Mi", "ephemeral-storage": "1Gi"},
													"limits":   map[string]string{"cpu": "100m", "memory": "128Mi", "ephemeral-storage": "1Gi"},
												},
											},
										},
									},
								},
							},
						},
					},
					map[string]any{
						"name":     "workers",
						"replicas": 4,
						"template": map[string]any{
							"spec": map[string]any{
								"template": map[string]any{
									"metadata": map[string]any{
										"labels": map[string]string{naming.LabelInstanceType: "h800-1x"},
									},
									"spec": map[string]any{
										"runtimeClassName": runtimeClassNVIDIA,
										"containers": []any{
											map[string]any{
												"name":  "worker",
												"image": "nvcr.io/nvidia/pytorch:24.07",
												"resources": map[string]any{
													"requests": map[string]string{"cpu": "8", "memory": "64Gi", "nvidia.com/gpu": "1"},
													"limits":   map[string]string{"cpu": "8", "memory": "64Gi", "nvidia.com/gpu": "1"},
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
		raw, err := json.Marshal(js)
		if err != nil {
			b.Fatal(err)
		}
		return raw
	}

	rawOld := makeJobSet(true)
	rawNew := makeJobSet(false)
	req := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Update,
			Namespace: "team-bench",
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:kueue-system:kueue-controller-manager"},
			OldObject: runtime.RawExtension{Raw: rawOld},
			Object:    runtime.RawExtension{Raw: rawNew},
		},
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		resp := mutator.Handle(ctx, req)
		if !resp.Allowed || len(resp.Patches) != 0 {
			b.Fatalf("expected allowed no-op JobSet unsuspend, got allowed=%v patches=%d msg=%v", resp.Allowed, len(resp.Patches), resp.Result)
		}
	}
}

func benchmarkPvcMaskCacheGet(b *testing.B, parallel bool) {
	const entries = 1024
	var c pvcMaskCache
	keys := make([]pvcMaskCacheKey, entries)
	for i := range entries {
		keys[i] = pvcMaskCacheKey{
			namespace: fmt.Sprintf("team-%03d", i%128),
			claimName: fmt.Sprintf("pvc-%05d", i),
			rulesKey:  "csi.example.com\x00\x00config\x00/mnt\x00mask.conf",
		}
		c.set(keys[i], pvcMaskCacheEntry{matched: i%2 == 0})
	}

	b.ReportAllocs()
	b.ResetTimer()
	if parallel {
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				if _, ok := c.get(keys[i%entries]); !ok {
					b.Fatal("expected cache hit")
				}
				i++
			}
		})
		return
	}
	for i := 0; b.Loop(); i++ {
		if _, ok := c.get(keys[i%entries]); !ok {
			b.Fatal("expected cache hit")
		}
	}
}

// BenchmarkPvcMaskCache_Get_Sequential measures the sharded cache read path.
func BenchmarkPvcMaskCache_Get_Sequential(b *testing.B) {
	benchmarkPvcMaskCacheGet(b, false)
}

// BenchmarkPvcMaskCache_Get_Parallel measures read throughput and lock contention
// under concurrent admission traffic.
func BenchmarkPvcMaskCache_Get_Parallel(b *testing.B) {
	benchmarkPvcMaskCacheGet(b, true)
}

func BenchmarkRdmaOwnerCache_HasVerified_Parallel(b *testing.B) {
	const entries = 1024
	now := time.Unix(2000, 0)
	var c rdmaOwnerCache
	c.now = func() time.Time { return now }
	keys := make([]rdmaOwnerCacheKey, entries)
	for i := range entries {
		keys[i] = rdmaOwnerCacheKey{
			namespace:  fmt.Sprintf("team-%03d", i%128),
			apiVersion: "apps/v1",
			kind:       "Deployment",
			name:       fmt.Sprintf("deploy-%05d", i),
			uid:        types.UID(fmt.Sprintf("uid-%05d", i)),
		}
		c.markVerified(keys[i])
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if !c.hasVerified(keys[i%entries]) {
				b.Fatal("expected cache hit")
			}
			i++
		}
	})
}
