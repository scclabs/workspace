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
	"errors"
	"strings"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	authnv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func webhookMetricCount(t *testing.T, webhook, result, reason string) float64 {
	t.Helper()
	families, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		t.Fatalf("Gather metrics: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() != "workspace_webhook_admissions_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			labels := map[string]string{}
			for _, lp := range m.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			if labels["webhook"] == webhook && labels["result"] == result && labels["reason"] == reason {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func assertWebhookMetricInc(t *testing.T, webhook, result, reason string, before float64) {
	t.Helper()
	after := webhookMetricCount(t, webhook, result, reason)
	if got := after - before; got != 1 {
		t.Fatalf("workspace_webhook_admissions_total{webhook=%q,result=%q,reason=%q} delta = %v, want 1 (before=%v after=%v)",
			webhook, result, reason, got, before, after)
	}
}

func newPlatformLoaderForTest(t *testing.T, s *runtime.Scheme, yamlData string) *platformloader.Loader {
	t.Helper()
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      platform.ConfigMapName,
			Namespace: platform.DefaultNamespace,
		},
		Data: map[string]string{
			platform.ConfigKey: yamlData,
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(cm).Build()
	return &platformloader.Loader{Reader: c, Namespace: platform.DefaultNamespace}
}

func patchValueByPath(resp admission.Response, path string) (any, bool) {
	for _, p := range resp.Patches {
		if p.Path == path {
			return p.Value, true
		}
	}
	return nil, false
}

func hasPatchOpPath(resp admission.Response, op, path string) bool {
	for _, p := range resp.Patches {
		if p.Operation == op && p.Path == path {
			return true
		}
	}
	return false
}

func TestWebhookAdmissionMetricsPodAndWorkload(t *testing.T) {
	s := testScheme(t)
	nsStrict := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "metrics-strict",
			Labels: map[string]string{
				naming.LabelWorkspace:          "metrics-strict",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	wsStrict := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "metrics-strict"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				InstanceTypePolicy: v1.InstanceTypePolicyStrict,
				DefaultQueue:       naming.OndemandQueueName,
				OnDemand: &v1.WorkspaceElasticQueueSpec{
					MaxExecutionTime: &metav1.Duration{Duration: 3600 * time.Second},
				},
			},
		},
	}
	nsOpt := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "metrics-opt",
			Labels: map[string]string{
				naming.LabelWorkspace:          "metrics-opt",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	wsOpt := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "metrics-opt"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				InstanceTypePolicy: v1.InstanceTypePolicyOptional,
				DefaultQueue:       naming.OndemandQueueName,
			},
		},
	}
	nsUnmanaged := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "unmanaged-ns"},
	}
	itCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-2c4g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("2"),
			Memory: resource.MustParse("4Gi"),
		},
	}
	itMIG := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "mig-1g"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("4"),
			Memory:   resource.MustParse("16Gi"),
			GPU:      1,
			GPUModel: "nvidia.com/mig-1g.10gb",
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(nsStrict, wsStrict, nsOpt, wsOpt, nsUnmanaged, itCPU, itMIG).Build()
	devBoxCfg := newPlatformLoaderForTest(t, s, "integrations:\n  devBox: true\n")
	pm := &PodMutator{Client: c, Decoder: admission.NewDecoder(s), Config: devBoxCfg, KueueEnabled: true}
	wm := &WorkloadMutator{Client: c, Config: devBoxCfg, KueueEnabled: true}

	runPod := func(ns, user string, pod *corev1.Pod) admission.Response {
		raw, _ := json.Marshal(pod)
		return pm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: ns,
				UserInfo:  authnv1.UserInfo{Username: user},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}
	runWorkload := func(ns, user string, obj map[string]any) admission.Response {
		raw, _ := json.Marshal(obj)
		return wm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: ns,
				UserInfo:  authnv1.UserInfo{Username: user},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	// 1. Pod: errored (invalid JSON) -> errored/invalid_request
	b := webhookMetricCount(t, webhookNamePod, metricResultErrored, reasonInvalidRequest)
	resp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "metrics-strict",
			Object:    runtime.RawExtension{Raw: []byte("{bad-json")},
		},
	})
	if resp.Allowed {
		t.Fatal("expected invalid JSON pod to error")
	}
	assertWebhookMetricInc(t, webhookNamePod, metricResultErrored, reasonInvalidRequest, b)

	// 2. Pod: unmanaged namespace -> allowed/not_managed
	b = webhookMetricCount(t, webhookNamePod, metricResultAllowed, reasonNotManaged)
	resp = runPod("unmanaged-ns", "alice", &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p-unmanaged", Namespace: "unmanaged-ns"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
	})
	if !resp.Allowed {
		t.Fatalf("expected unmanaged pod allowed, got %+v", resp.Result)
	}
	assertWebhookMetricInc(t, webhookNamePod, metricResultAllowed, reasonNotManaged, b)

	// 3. Pod: trusted helper pod -> allowed/exempt
	b = webhookMetricCount(t, webhookNamePod, metricResultAllowed, reasonExempt)
	resp = runPod("metrics-strict", "system:serviceaccount:workspace-system:controller", &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "p-helper",
			Namespace: "metrics-strict",
			Labels:    map[string]string{labelWorkloadRole: workloadRoleHelper},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
	})
	if !resp.Allowed {
		t.Fatalf("expected helper pod allowed, got %+v", resp.Result)
	}
	assertWebhookMetricInc(t, webhookNamePod, metricResultAllowed, reasonExempt, b)

	// 4. Pod: mutated (valid InstanceType pod) -> mutated/ok
	b = webhookMetricCount(t, webhookNamePod, metricResultMutated, reasonOK)
	resp = runPod("metrics-strict", "alice", &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "p-ok",
			Namespace: "metrics-strict",
			Labels:    map[string]string{naming.LabelInstanceType: "cpu-2c4g"},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
	})
	if !resp.Allowed || len(resp.Patches) == 0 {
		t.Fatalf("expected mutated pod, got allowed=%v patches=%d", resp.Allowed, len(resp.Patches))
	}
	assertWebhookMetricInc(t, webhookNamePod, metricResultMutated, reasonOK, b)

	// 5. Pod: allowed unchanged (Optional pod already meeting all defaults) -> allowed/ok
	b = webhookMetricCount(t, webhookNamePod, metricResultAllowed, reasonOK)
	resp = runPod("metrics-opt", "alice", &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "p-unchanged",
			Namespace: "metrics-opt",
			Labels: map[string]string{
				labelKueueQueueName:            naming.OndemandQueueName,
				naming.LabelKueuePriorityClass: naming.WorkloadPriorityOnDemand,
			},
		},
		Spec: corev1.PodSpec{
			PriorityClassName: naming.PriorityBatch,
			SecurityContext: &corev1.PodSecurityContext{
				SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
			},
			Containers: []corev1.Container{{
				Name:  "c",
				Image: "busybox",
				Env:   []corev1.EnvVar{{Name: "NVIDIA_VISIBLE_DEVICES", Value: "void"}},
				SecurityContext: &corev1.SecurityContext{
					Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"NET_RAW"}},
				},
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("1"),
						corev1.ResourceMemory: resource.MustParse("1Gi"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("1"),
						corev1.ResourceMemory: resource.MustParse("1Gi"),
					},
				},
			}},
		},
	})
	if !resp.Allowed || len(resp.Patches) != 0 {
		t.Fatalf("expected unchanged optional pod allowed, got allowed=%v patches=%+v", resp.Allowed, resp.Patches)
	}
	assertWebhookMetricInc(t, webhookNamePod, metricResultAllowed, reasonOK, b)

	// 6. Pod denied reasons: missing IT, not found IT, MIG forbidden, optional guardrail, kueue tamper, security guard, rdma policy, max_exec_time
	podDenyCases := []struct {
		name   string
		ns     string
		pod    *corev1.Pod
		reason string
	}{
		{
			name:   "missing-it",
			ns:     "metrics-strict",
			reason: reasonInstanceTypeMissing,
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "p-no-it", Namespace: "metrics-strict"},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
			},
		},
		{
			name:   "not-found-it",
			ns:     "metrics-strict",
			reason: reasonInstanceTypeNotFound,
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: "p-bad-it", Namespace: "metrics-strict",
					Labels: map[string]string{naming.LabelInstanceType: "does-not-exist"},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
			},
		},
		{
			name:   "mig-disabled",
			ns:     "metrics-strict",
			reason: reasonMIGForbidden,
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: "p-mig-it", Namespace: "metrics-strict",
					Labels: map[string]string{naming.LabelInstanceType: "mig-1g"},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
			},
		},
		{
			name:   "optional-guardrail",
			ns:     "metrics-opt",
			reason: reasonOptionalGuardrail,
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "p-big-cpu", Namespace: "metrics-opt"},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name:  "c",
					Image: "busybox",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("64"), corev1.ResourceMemory: resource.MustParse("1Gi")},
					},
				}}},
			},
		},
		{
			name:   "kueue-tamper",
			ns:     "metrics-strict",
			reason: reasonKueueTamper,
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: "p-kueue-tamper", Namespace: "metrics-strict",
					Labels: map[string]string{labelKueueManaged: "true", naming.LabelInstanceType: "cpu-2c4g"},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
			},
		},
		{
			name:   "security-guard",
			ns:     "metrics-strict",
			reason: reasonSecurityGuard,
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: "p-hostnet", Namespace: "metrics-strict",
					Labels: map[string]string{naming.LabelInstanceType: "cpu-2c4g"},
				},
				Spec: corev1.PodSpec{HostNetwork: true, Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
			},
		},
		{
			name:   "rdma-policy",
			ns:     "metrics-strict",
			reason: reasonRDMAPolicy,
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: "p-rdma", Namespace: "metrics-strict",
					Labels: map[string]string{naming.LabelInstanceType: "cpu-2c4g", naming.LabelNetworkRDMA: "true"},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
			},
		},
		{
			name:   "max-exec-time",
			ns:     "metrics-strict",
			reason: reasonMaxExecTime,
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: "p-exec", Namespace: "metrics-strict",
					Labels: map[string]string{
						naming.LabelInstanceType:            "cpu-2c4g",
						naming.LabelKueueMaxExecTimeSeconds: "7200",
					},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
			},
		},
	}
	for _, tc := range podDenyCases {
		t.Run("pod-deny-"+tc.name, func(t *testing.T) {
			before := webhookMetricCount(t, webhookNamePod, metricResultDenied, tc.reason)
			r := runPod(tc.ns, "alice", tc.pod)
			if r.Allowed {
				t.Fatalf("expected pod %s to be denied", tc.name)
			}
			assertWebhookMetricInc(t, webhookNamePod, metricResultDenied, tc.reason, before)
		})
	}

	// 7. WorkloadMutator metrics: invalid_request, exempt (deleting), not_managed, allowed (unchanged), mutated, denied
	b = webhookMetricCount(t, webhookNameWorkload, metricResultErrored, reasonInvalidRequest)
	resp = wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "metrics-strict",
			Object:    runtime.RawExtension{Raw: []byte("{not-json")},
		},
	})
	if resp.Allowed {
		t.Fatal("expected invalid JSON workload to error")
	}
	assertWebhookMetricInc(t, webhookNameWorkload, metricResultErrored, reasonInvalidRequest, b)

	b = webhookMetricCount(t, webhookNameWorkload, metricResultAllowed, reasonExempt)
	deletingJobRaw, _ := json.Marshal(map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   map[string]any{"name": "deleting-job", "namespace": "metrics-strict", "deletionTimestamp": "2026-12-07T00:00:00Z"},
	})
	resp = wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Update,
			Namespace: "metrics-strict",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: deletingJobRaw},
			OldObject: runtime.RawExtension{Raw: deletingJobRaw},
		},
	})
	if !resp.Allowed {
		t.Fatalf("expected finalizer-only deleting job update allowed, got %+v", resp.Result)
	}
	assertWebhookMetricInc(t, webhookNameWorkload, metricResultAllowed, reasonExempt, b)

	b = webhookMetricCount(t, webhookNameWorkload, metricResultAllowed, reasonNotManaged)
	resp = runWorkload("unmanaged-ns", "alice", map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   map[string]any{"name": "j-unmanaged", "namespace": "unmanaged-ns"},
	})
	if !resp.Allowed {
		t.Fatalf("expected unmanaged job allowed, got %+v", resp.Result)
	}
	assertWebhookMetricInc(t, webhookNameWorkload, metricResultAllowed, reasonNotManaged, b)

	b = webhookMetricCount(t, webhookNameWorkload, metricResultAllowed, reasonOK)
	resp = runWorkload("metrics-opt", "alice", map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata": map[string]any{
			"name":      "db-unchanged",
			"namespace": "metrics-opt",
			"labels": map[string]string{
				labelKueueQueueName:            naming.OndemandQueueName,
				naming.LabelKueuePriorityClass: naming.WorkloadPriorityOnDemand,
			},
		},
		"spec": map[string]any{"image": "ubuntu:24.04"},
	})
	if !resp.Allowed || len(resp.Patches) != 0 {
		t.Fatalf("expected unchanged DevBox allowed, got allowed=%v patches=%+v", resp.Allowed, resp.Patches)
	}
	assertWebhookMetricInc(t, webhookNameWorkload, metricResultAllowed, reasonOK, b)

	b = webhookMetricCount(t, webhookNameWorkload, metricResultMutated, reasonOK)
	resp = runWorkload("metrics-strict", "alice", map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      "j-ok",
			"namespace": "metrics-strict",
			"labels":    map[string]string{naming.LabelInstanceType: "cpu-2c4g"},
		},
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{},
				"spec": map[string]any{
					"containers": []any{map[string]any{"name": "c", "image": "busybox"}},
				},
			},
		},
	})
	if !resp.Allowed || len(resp.Patches) == 0 {
		t.Fatalf("expected mutated job, got allowed=%v patches=%d", resp.Allowed, len(resp.Patches))
	}
	assertWebhookMetricInc(t, webhookNameWorkload, metricResultMutated, reasonOK, b)

	b = webhookMetricCount(t, webhookNameWorkload, metricResultDenied, reasonKueueTamper)
	resp = runWorkload("metrics-strict", "alice", map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      "j-tamper",
			"namespace": "metrics-strict",
			"labels":    map[string]string{labelKueueManaged: "true", naming.LabelInstanceType: "cpu-2c4g"},
		},
	})
	if resp.Allowed {
		t.Fatal("expected kueue tamper job denied")
	}
	assertWebhookMetricInc(t, webhookNameWorkload, metricResultDenied, reasonKueueTamper, b)

	b = webhookMetricCount(t, webhookNameWorkload, metricResultDenied, reasonMIGForbidden)
	resp = runWorkload("metrics-strict", "alice", map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      "j-mig",
			"namespace": "metrics-strict",
			"labels":    map[string]string{naming.LabelInstanceType: "mig-1g"},
		},
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{},
				"spec": map[string]any{
					"containers": []any{map[string]any{"name": "c", "image": "busybox"}},
				},
			},
		},
	})
	if resp.Allowed {
		t.Fatal("expected MIG job denied when disabled")
	}
	assertWebhookMetricInc(t, webhookNameWorkload, metricResultDenied, reasonMIGForbidden, b)

	// 8. Internal error paths (namespace lookup fails) -> errored/internal_error
	errClient := fake.NewClientBuilder().WithScheme(s).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			return errors.New("apiserver unavailable")
		},
	}).Build()
	pmErr := &PodMutator{Client: errClient, Decoder: admission.NewDecoder(s)}
	b = webhookMetricCount(t, webhookNamePod, metricResultErrored, reasonInternalError)
	rawPod, _ := json.Marshal(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p-err", Namespace: "metrics-strict"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
	})
	resp = pmErr.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "metrics-strict",
			Object:    runtime.RawExtension{Raw: rawPod},
		},
	})
	if resp.Allowed {
		t.Fatal("expected internal error pod to fail")
	}
	assertWebhookMetricInc(t, webhookNamePod, metricResultErrored, reasonInternalError, b)

	wmErr := &WorkloadMutator{Client: errClient}
	b = webhookMetricCount(t, webhookNameWorkload, metricResultErrored, reasonInternalError)
	rawJobErr, _ := json.Marshal(map[string]any{
		"apiVersion": "batch/v1", "kind": "Job",
		"metadata": map[string]any{"name": "j-err", "namespace": "metrics-strict"},
	})
	resp = wmErr.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "metrics-strict",
			Object:    runtime.RawExtension{Raw: rawJobErr},
		},
	})
	if resp.Allowed {
		t.Fatal("expected internal error workload to fail")
	}
	assertWebhookMetricInc(t, webhookNameWorkload, metricResultErrored, reasonInternalError, b)

	// 9. Cardinality check: ensure no pod/namespace names leaked into reason labels.
	families, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		t.Fatalf("Gather metrics: %v", err)
	}
	allowedReasons := map[string]bool{
		reasonOK:                   true,
		reasonExempt:               true,
		reasonNotManaged:           true,
		reasonInstanceTypeMissing:  true,
		reasonInstanceTypeNotFound: true,
		reasonRDMAPolicy:           true,
		reasonSecurityGuard:        true,
		reasonOptionalGuardrail:    true,
		reasonKueueTamper:          true,
		reasonQueuePolicy:          true,
		reasonMaxExecTime:          true,
		reasonMIGForbidden:         true,
		reasonInvalidRequest:       true,
		reasonInternalError:        true,
	}
	for _, mf := range families {
		if mf.GetName() != "workspace_webhook_admissions_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "reason" && !allowedReasons[lp.GetValue()] {
					t.Fatalf("unexpected high-cardinality or unknown reason label %q", lp.GetValue())
				}
			}
		}
	}
}

func TestDefaultMaxExecutionTimeInjectionAndEnforcement(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-timeout",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-timeout",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-timeout"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				InstanceTypePolicy: v1.InstanceTypePolicyStrict,
				DefaultQueue:       naming.OndemandQueueName,
				OnDemand: &v1.WorkspaceElasticQueueSpec{
					MaxExecutionTime: &metav1.Duration{Duration: 86400 * time.Second},
				},
				Spot: &v1.WorkspaceElasticQueueSpec{
					MaxExecutionTime: &metav1.Duration{Duration: 14400 * time.Second},
				},
			},
		},
	}
	itCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-4c8g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("4"),
			Memory: resource.MustParse("8Gi"),
		},
	}
	webRS := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Name: "web-rs", Namespace: "team-timeout"},
	}
	parentJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "parent-job", Namespace: "team-timeout", UID: types.UID("uid-parent-job")},
	}
	parentJobWL := newTestKueueWorkload("team-timeout", "job-parent-job-1", naming.OndemandQueueName, types.UID("uid-parent-job"), true)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, itCPU, webRS, parentJob, parentJobWL).Build()
	wm := &WorkloadMutator{Client: c, KueueEnabled: true}
	pm := &PodMutator{Client: c, Decoder: admission.NewDecoder(s), KueueEnabled: true}

	admitWorkload := func(op admissionv1.Operation, user string, obj, oldObj map[string]any) admission.Response {
		raw, _ := json.Marshal(obj)
		var rawOld []byte
		if oldObj != nil {
			rawOld, _ = json.Marshal(oldObj)
		}
		return wm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: op,
				Namespace: "team-timeout",
				UserInfo:  authnv1.UserInfo{Username: user},
				Object:    runtime.RawExtension{Raw: raw},
				OldObject: runtime.RawExtension{Raw: rawOld},
			},
		})
	}
	makeJob := func(labels map[string]string) map[string]any {
		return map[string]any{
			"apiVersion": "batch/v1",
			"kind":       "Job",
			"metadata": map[string]any{
				"name":      "train-job",
				"namespace": "team-timeout",
				"labels":    labels,
			},
			"spec": map[string]any{
				"template": map[string]any{
					"metadata": map[string]any{},
					"spec": map[string]any{
						"containers": []any{map[string]any{"name": "c", "image": "busybox"}},
					},
				},
			},
		}
	}

	// 1. Job without queue or max-exec-time defaults to ondemand -> injects 86400.
	resp := admitWorkload(admissionv1.Create, "alice", makeJob(map[string]string{
		naming.LabelInstanceType: "cpu-4c8g",
	}), nil)
	if !resp.Allowed {
		t.Fatalf("expected ondemand job allowed, got %+v", resp.Result)
	}
	if v, ok := patchValueByPath(resp, "/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds"); !ok || v != "86400" {
		t.Fatalf("expected max-exec-time-seconds=86400 patch, got %+v", resp.Patches)
	}

	// 2. Job on spot queue without max-exec-time -> injects 14400.
	resp = admitWorkload(admissionv1.Create, "alice", makeJob(map[string]string{
		naming.LabelInstanceType: "cpu-4c8g",
		labelKueueQueueName:      naming.SpotQueueName,
	}), nil)
	if !resp.Allowed {
		t.Fatalf("expected spot job allowed, got %+v", resp.Result)
	}
	if v, ok := patchValueByPath(resp, "/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds"); !ok || v != "14400" {
		t.Fatalf("expected spot max-exec-time-seconds=14400 patch, got %+v", resp.Patches)
	}

	// 3. CronJob without max-exec-time -> injects onto BOTH top-level and spec.jobTemplate.metadata.labels!
	cronJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "CronJob",
		"metadata": map[string]any{
			"name":      "nightly",
			"namespace": "team-timeout",
			"labels":    map[string]string{naming.LabelInstanceType: "cpu-4c8g"},
		},
		"spec": map[string]any{
			"schedule": "0 * * * *",
			"jobTemplate": map[string]any{
				"metadata": map[string]any{"labels": map[string]string{labelKueueQueueName: naming.SpotQueueName}},
				"spec": map[string]any{
					"template": map[string]any{
						"metadata": map[string]any{},
						"spec": map[string]any{
							"containers": []any{map[string]any{"name": "c", "image": "busybox"}},
						},
					},
				},
			},
		},
	}
	resp = admitWorkload(admissionv1.Create, "alice", cronJob, nil)
	if !resp.Allowed {
		t.Fatalf("expected cronjob allowed, got %+v", resp.Result)
	}
	if v, ok := patchValueByPath(resp, "/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds"); !ok || v != "14400" {
		t.Fatalf("expected CronJob top-level max-exec-time-seconds=14400, got patches=%+v", resp.Patches)
	}
	if v, ok := patchValueByPath(resp, "/spec/jobTemplate/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds"); !ok || v != "14400" {
		t.Fatalf("expected CronJob jobTemplate max-exec-time-seconds=14400, got patches=%+v", resp.Patches)
	}

	// 4. Explicit shorter timeout is allowed and preserved.
	resp = admitWorkload(admissionv1.Create, "alice", makeJob(map[string]string{
		naming.LabelInstanceType:            "cpu-4c8g",
		labelKueueQueueName:                 naming.SpotQueueName,
		naming.LabelKueueMaxExecTimeSeconds: "3600",
	}), nil)
	if !resp.Allowed {
		t.Fatalf("expected shorter explicit timeout allowed, got %+v", resp.Result)
	}
	if _, mutated := patchValueByPath(resp, "/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds"); mutated {
		t.Fatalf("shorter explicit max-exec-time-seconds must not be overwritten: %+v", resp.Patches)
	}

	// 5. Explicit timeout exceeding namespace queue limit is denied with clear message.
	resp = admitWorkload(admissionv1.Create, "alice", makeJob(map[string]string{
		naming.LabelInstanceType:            "cpu-4c8g",
		labelKueueQueueName:                 naming.SpotQueueName,
		naming.LabelKueueMaxExecTimeSeconds: "20000",
	}), nil)
	if resp.Allowed {
		t.Fatal("expected timeout > spot ceiling (20000 > 14400) to be denied")
	}
	if resp.Result == nil || !strings.Contains(resp.Result.Message, "exceeds namespace queue limit (14400s)") {
		t.Fatalf("unexpected deny message: %+v", resp.Result)
	}

	// 6. Invalid explicit timeout values (0, negative, non-numeric, empty, int32 overflow) are denied.
	for _, bad := range []string{"0", "-10", "3600s", "abc", "", "999999999999"} {
		resp = admitWorkload(admissionv1.Create, "alice", makeJob(map[string]string{
			naming.LabelInstanceType:            "cpu-4c8g",
			naming.LabelKueueMaxExecTimeSeconds: bad,
		}), nil)
		if resp.Allowed {
			t.Fatalf("expected invalid max-exec-time-seconds=%q to be denied", bad)
		}
	}

	// 7. UPDATE tampering: raising timeout above ceiling, stripping timeout, or switching ondemand->spot without lowering is denied.
	oldJob := makeJob(map[string]string{
		naming.LabelInstanceType:            "cpu-4c8g",
		labelKueueQueueName:                 naming.OndemandQueueName,
		naming.LabelKueueMaxExecTimeSeconds: "86400",
	})
	raisedJob := makeJob(map[string]string{
		naming.LabelInstanceType:            "cpu-4c8g",
		labelKueueQueueName:                 naming.OndemandQueueName,
		naming.LabelKueueMaxExecTimeSeconds: "172800",
	})
	if r := admitWorkload(admissionv1.Update, "alice", raisedJob, oldJob); r.Allowed {
		t.Fatal("expected raising max-exec-time-seconds above ceiling on UPDATE to be denied")
	}
	strippedJob := makeJob(map[string]string{
		naming.LabelInstanceType: "cpu-4c8g",
		labelKueueQueueName:      naming.OndemandQueueName,
	})
	if r := admitWorkload(admissionv1.Update, "alice", strippedJob, oldJob); r.Allowed {
		t.Fatal("expected deleting max-exec-time-seconds on UPDATE to be denied")
	}
	switchedQueueJob := makeJob(map[string]string{
		naming.LabelInstanceType:            "cpu-4c8g",
		labelKueueQueueName:                 naming.SpotQueueName,
		naming.LabelKueueMaxExecTimeSeconds: "86400",
	})
	if r := admitWorkload(admissionv1.Update, "alice", switchedQueueJob, oldJob); r.Allowed {
		t.Fatal("expected switching queue ondemand->spot while keeping 86400s (> 14400s) to be denied")
	}
	loweredJob := makeJob(map[string]string{
		naming.LabelInstanceType:            "cpu-4c8g",
		labelKueueQueueName:                 naming.OndemandQueueName,
		naming.LabelKueueMaxExecTimeSeconds: "7200",
	})
	if r := admitWorkload(admissionv1.Update, "alice", loweredJob, oldJob); !r.Allowed {
		t.Fatalf("expected lowering max-exec-time-seconds on UPDATE allowed, got %+v", r.Result)
	}

	// 8. Trusted serving workload skips max-exec-time injection.
	trustedDep := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"name": "platform-svc", "namespace": "team-timeout"},
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{},
				"spec": map[string]any{
					"containers": []any{map[string]any{"name": "c", "image": "busybox"}},
				},
			},
		},
	}
	resp = admitWorkload(admissionv1.Create, "system:serviceaccount:workspace-system:controller", trustedDep, nil)
	if !resp.Allowed {
		t.Fatalf("expected trusted serving deployment allowed, got %+v", resp.Result)
	}
	if _, injected := patchValueByPath(resp, "/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds"); injected {
		t.Fatalf("trusted serving workload must not receive max-exec-time-seconds: %+v", resp.Patches)
	}

	// 9. PodMutator: standalone Pod gets ondemand (86400) / spot (14400) defaults; shorter allowed; longer & invalid denied; Job child Pod NOT injected.
	admitPod := func(user string, pod *corev1.Pod) admission.Response {
		raw, _ := json.Marshal(pod)
		return pm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-timeout",
				UserInfo:  authnv1.UserInfo{Username: user},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}
	podOnDemand := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "standalone-od", Namespace: "team-timeout",
			Labels: map[string]string{naming.LabelInstanceType: "cpu-4c8g"},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
	}
	resp = admitPod("alice", podOnDemand)
	if !resp.Allowed {
		t.Fatalf("expected standalone ondemand pod allowed, got %+v", resp.Result)
	}
	if v, ok := patchValueByPath(resp, "/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds"); !ok || v != "86400" {
		t.Fatalf("expected pod ondemand max-exec-time-seconds=86400, got %+v", resp.Patches)
	}

	podSpot := podOnDemand.DeepCopy()
	podSpot.Labels[labelKueueQueueName] = naming.SpotQueueName
	resp = admitPod("alice", podSpot)
	if !resp.Allowed {
		t.Fatalf("expected standalone spot pod allowed, got %+v", resp.Result)
	}
	if v, ok := patchValueByPath(resp, "/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds"); !ok || v != "14400" {
		t.Fatalf("expected pod spot max-exec-time-seconds=14400, got %+v", resp.Patches)
	}

	podSpotShort := podSpot.DeepCopy()
	podSpotShort.Labels[naming.LabelKueueMaxExecTimeSeconds] = "1800"
	resp = admitPod("alice", podSpotShort)
	if !resp.Allowed {
		t.Fatalf("expected shorter explicit pod timeout allowed, got %+v", resp.Result)
	}
	if _, mutated := patchValueByPath(resp, "/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds"); mutated {
		t.Fatalf("shorter explicit pod timeout must not be overwritten: %+v", resp.Patches)
	}

	podSpotTooLong := podSpot.DeepCopy()
	podSpotTooLong.Labels[naming.LabelKueueMaxExecTimeSeconds] = "99999"
	resp = admitPod("alice", podSpotTooLong)
	if resp.Allowed || resp.Result == nil || !strings.Contains(resp.Result.Message, "exceeds namespace queue limit (14400s)") {
		t.Fatalf("expected pod timeout > spot ceiling denied, got allowed=%v result=%+v", resp.Allowed, resp.Result)
	}

	podInvalid := podSpot.DeepCopy()
	podInvalid.Labels[naming.LabelKueueMaxExecTimeSeconds] = "nope"
	if resp = admitPod("alice", podInvalid); resp.Allowed {
		t.Fatal("expected invalid pod max-exec-time-seconds denied")
	}

	// Job-owned child Pod must NOT have max-exec-time-seconds injected (parent Job owns timeout).
	isCtrl := true
	jobChildPod := podOnDemand.DeepCopy()
	jobChildPod.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "batch/v1", Kind: kindJob, Name: "parent-job", UID: types.UID("uid-parent-job"), Controller: &isCtrl,
	}}
	resp = admitPod(saJobController, jobChildPod)
	if !resp.Allowed {
		t.Fatalf("expected job child pod allowed, got %+v", resp.Result)
	}
	if _, injected := patchValueByPath(resp, "/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds"); injected {
		t.Fatalf("job-owned child pod must not get max-exec-time-seconds injected: %+v", resp.Patches)
	}

	// Leaf-queued ReplicaSet child Pod in ondemand skips default max-exec-time-seconds
	// so long-running serving workloads (e.g. fileserver, vLLM) are not periodically evicted,
	// whereas a spot ReplicaSet child Pod DOES receive spot max-exec-time-seconds.
	rsChildPod := podOnDemand.DeepCopy()
	rsChildPod.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "apps/v1", Kind: kindReplicaSet, Name: "web-rs", Controller: &isCtrl,
	}}
	resp = admitPod(saRSController, rsChildPod)
	if !resp.Allowed {
		t.Fatalf("expected ReplicaSet child pod allowed, got %+v", resp.Result)
	}
	if _, injected := patchValueByPath(resp, "/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds"); injected {
		t.Fatalf("ondemand ReplicaSet child pod must not get default max-exec-time-seconds injected: %+v", resp.Patches)
	}

	rsSpotChildPod := podSpot.DeepCopy()
	rsSpotChildPod.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "apps/v1", Kind: kindReplicaSet, Name: "web-rs", Controller: &isCtrl,
	}}
	resp = admitPod(saRSController, rsSpotChildPod)
	if !resp.Allowed {
		t.Fatalf("expected spot ReplicaSet child pod allowed, got %+v", resp.Result)
	}
	if v, ok := patchValueByPath(resp, "/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds"); !ok || v != "14400" {
		t.Fatalf("expected spot ReplicaSet child pod max-exec-time-seconds=14400, got %+v", resp.Patches)
	}

	// DevBox accepts shorter explicit max-exec-time-seconds and rejects > limit.
	devboxShort := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata": map[string]any{
			"name":      "db-short",
			"namespace": "team-timeout",
			"labels": map[string]string{
				labelKueueQueueName:                 naming.SpotQueueName,
				naming.LabelKueueMaxExecTimeSeconds: "3600",
			},
		},
		"spec": map[string]any{"image": "ubuntu:24.04"},
	}
	if r := admitWorkload(admissionv1.Create, "alice", devboxShort, nil); !r.Allowed {
		t.Fatalf("expected DevBox with shorter max-exec-time-seconds allowed, got %+v", r.Result)
	}
	devboxLong := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata": map[string]any{
			"name":      "db-long",
			"namespace": "team-timeout",
			"labels": map[string]string{
				labelKueueQueueName:                 naming.SpotQueueName,
				naming.LabelKueueMaxExecTimeSeconds: "50000",
			},
		},
		"spec": map[string]any{"image": "ubuntu:24.04"},
	}
	if r := admitWorkload(admissionv1.Create, "alice", devboxLong, nil); r.Allowed {
		t.Fatal("expected DevBox with max-exec-time-seconds > spot limit to be denied")
	}

	// KueueEnabled=false does NOT inject max-exec-time-seconds.
	wmNoKueue := &WorkloadMutator{Client: c, KueueEnabled: false}
	rawNoKueue, _ := json.Marshal(makeJob(map[string]string{naming.LabelInstanceType: "cpu-4c8g"}))
	respNoKueue := wmNoKueue.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-timeout",
			UserInfo:  authnv1.UserInfo{Username: "alice"},
			Object:    runtime.RawExtension{Raw: rawNoKueue},
		},
	})
	if !respNoKueue.Allowed {
		t.Fatalf("expected job allowed with KueueEnabled=false, got %+v", respNoKueue.Result)
	}
	if _, injected := patchValueByPath(respNoKueue, "/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds"); injected {
		t.Fatalf("KueueEnabled=false must not inject max-exec-time-seconds: %+v", respNoKueue.Patches)
	}

	// 10. Regression (Critical #5a): switching a suspended workload on UPDATE from ondemand (NO limit)
	//     to spot (14400s limit) MUST inject max-exec-time-seconds=14400 on Job AND CronJob!
	nsSpotOnlyCeiling := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-spot-ceiling",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-spot-ceiling",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	wsSpotOnlyCeiling := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-spot-ceiling"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				InstanceTypePolicy: v1.InstanceTypePolicyStrict,
				DefaultQueue:       naming.OndemandQueueName,
				Spot: &v1.WorkspaceElasticQueueSpec{
					MaxExecutionTime: &metav1.Duration{Duration: 14400 * time.Second},
				},
			},
		},
	}
	cSpot := fake.NewClientBuilder().WithScheme(s).WithObjects(nsSpotOnlyCeiling, wsSpotOnlyCeiling, itCPU).Build()
	wmSpot := &WorkloadMutator{Client: cSpot, KueueEnabled: true}
	admitSpotUpdate := func(obj, oldObj map[string]any) admission.Response {
		raw, _ := json.Marshal(obj)
		rawOld, _ := json.Marshal(oldObj)
		return wmSpot.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Update,
				Namespace: "team-spot-ceiling",
				UserInfo:  authnv1.UserInfo{Username: "alice"},
				Object:    runtime.RawExtension{Raw: raw},
				OldObject: runtime.RawExtension{Raw: rawOld},
			},
		})
	}
	oldODJob := makeJob(map[string]string{
		naming.LabelInstanceType: "cpu-4c8g",
		labelKueueQueueName:      naming.OndemandQueueName,
	})
	oldODJob["metadata"].(map[string]any)["namespace"] = "team-spot-ceiling"
	newSpotJob := makeJob(map[string]string{
		naming.LabelInstanceType: "cpu-4c8g",
		labelKueueQueueName:      naming.SpotQueueName,
	})
	newSpotJob["metadata"].(map[string]any)["namespace"] = "team-spot-ceiling"
	resp = admitSpotUpdate(newSpotJob, oldODJob)
	if !resp.Allowed {
		t.Fatalf("expected ondemand->spot UPDATE allowed with injected ceiling, got %+v", resp.Result)
	}
	if v, ok := patchValueByPath(resp, "/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds"); !ok || v != "14400" {
		t.Fatalf("expected ondemand->spot UPDATE to inject max-exec-time-seconds=14400, got patches=%+v", resp.Patches)
	}

	makeSpotCron := func(queue string) map[string]any {
		return map[string]any{
			"apiVersion": "batch/v1",
			"kind":       "CronJob",
			"metadata": map[string]any{
				"name":      "nightly-switch",
				"namespace": "team-spot-ceiling",
				"labels": map[string]string{
					naming.LabelInstanceType: "cpu-4c8g",
					labelKueueQueueName:      queue,
				},
			},
			"spec": map[string]any{
				"schedule": "0 * * * *",
				"jobTemplate": map[string]any{
					"metadata": map[string]any{"labels": map[string]string{labelKueueQueueName: queue}},
					"spec": map[string]any{
						"template": map[string]any{
							"metadata": map[string]any{},
							"spec": map[string]any{
								"containers": []any{map[string]any{"name": "c", "image": "busybox"}},
							},
						},
					},
				},
			},
		}
	}
	resp = admitSpotUpdate(makeSpotCron(naming.SpotQueueName), makeSpotCron(naming.OndemandQueueName))
	if !resp.Allowed {
		t.Fatalf("expected CronJob ondemand->spot UPDATE allowed with injected ceiling, got %+v", resp.Result)
	}
	if v, ok := patchValueByPath(resp, "/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds"); !ok || v != "14400" {
		t.Fatalf("expected CronJob top-level max-exec-time-seconds=14400 on UPDATE, got patches=%+v", resp.Patches)
	}
	if v, ok := patchValueByPath(resp, "/spec/jobTemplate/metadata/labels/kueue.x-k8s.io~1max-exec-time-seconds"); !ok || v != "14400" {
		t.Fatalf("expected CronJob jobTemplate max-exec-time-seconds=14400 on UPDATE, got patches=%+v", resp.Patches)
	}

	// 11. Regression (Critical #5b): PodTemplate max-exec-time-seconds MUST be validated on Workload UPDATE too!
	makeDeploy := func(tmplLabels map[string]string) map[string]any {
		return map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"metadata": map[string]any{
				"name":      "web",
				"namespace": "team-timeout",
				"labels": map[string]string{
					naming.LabelInstanceType:            "cpu-4c8g",
					labelKueueQueueName:                 naming.SpotQueueName,
					naming.LabelKueueMaxExecTimeSeconds: "14400",
				},
			},
			"spec": map[string]any{
				"template": map[string]any{
					"metadata": map[string]any{"labels": tmplLabels},
					"spec": map[string]any{
						"containers": []any{map[string]any{"name": "c", "image": "busybox"}},
					},
				},
			},
		}
	}
	oldDeploy := makeDeploy(map[string]string{naming.LabelInstanceType: "cpu-4c8g"})
	overCeilingDeploy := makeDeploy(map[string]string{
		naming.LabelInstanceType:            "cpu-4c8g",
		naming.LabelKueueMaxExecTimeSeconds: "99999",
	})
	if r := admitWorkload(admissionv1.Update, "alice", overCeilingDeploy, oldDeploy); r.Allowed {
		t.Fatal("expected Deployment UPDATE with PodTemplate max-exec-time-seconds > spot ceiling (99999 > 14400) to be denied")
	}
	invalidTmplDeploy := makeDeploy(map[string]string{
		naming.LabelInstanceType:            "cpu-4c8g",
		naming.LabelKueueMaxExecTimeSeconds: "not-a-number",
	})
	if r := admitWorkload(admissionv1.Update, "alice", invalidTmplDeploy, oldDeploy); r.Allowed {
		t.Fatal("expected Deployment UPDATE with invalid PodTemplate max-exec-time-seconds to be denied")
	}
	validTmplDeploy := makeDeploy(map[string]string{
		naming.LabelInstanceType:            "cpu-4c8g",
		naming.LabelKueueMaxExecTimeSeconds: "3600",
	})
	if r := admitWorkload(admissionv1.Update, "alice", validTmplDeploy, oldDeploy); !r.Allowed {
		t.Fatalf("expected Deployment UPDATE with PodTemplate max-exec-time-seconds <= spot ceiling allowed, got %+v", r.Result)
	}
}

func TestControlledMIGInstanceTypeSupport(t *testing.T) {
	s := testScheme(t)
	nsStrict := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-mig",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-mig",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	nsOpt := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-mig-opt",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-mig-opt",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	itMIG := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-mig-1g"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("4"),
			Memory:   resource.MustParse("16Gi"),
			GPU:      1,
			GPUModel: "nvidia.com/mig-1g.10gb",
		},
	}
	itCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-2c4g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("2"),
			Memory: resource.MustParse("4Gi"),
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(nsStrict, nsOpt, itMIG, itCPU).Build()

	cfgDisabled := newPlatformLoaderForTest(t, s, "gpu:\n  allowMIGInstanceTypes: false\nintegrations:\n  devBox: true\n")
	cfgEnabled := newPlatformLoaderForTest(t, s, "gpu:\n  allowMIGInstanceTypes: true\n  resourceNames:\n    - nvidia.com/mig-1g.10gb\nintegrations:\n  devBox: true\n")

	pmDisabled := &PodMutator{Client: c, Decoder: admission.NewDecoder(s), Config: cfgDisabled}
	pmEnabled := &PodMutator{Client: c, Decoder: admission.NewDecoder(s), Config: cfgEnabled}
	wmDisabled := &WorkloadMutator{Client: c, Config: cfgDisabled}
	wmEnabled := &WorkloadMutator{Client: c, Config: cfgEnabled}

	admitPod := func(m *PodMutator, ns string, pod *corev1.Pod) admission.Response {
		raw, _ := json.Marshal(pod)
		return m.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: ns,
				UserInfo:  authnv1.UserInfo{Username: "alice"},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}
	admitWorkload := func(m *WorkloadMutator, ns string, op admissionv1.Operation, user string, obj, oldObj map[string]any) admission.Response {
		raw, _ := json.Marshal(obj)
		var rawOld []byte
		if oldObj != nil {
			rawOld, _ = json.Marshal(oldObj)
		}
		return m.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: op,
				Namespace: ns,
				UserInfo:  authnv1.UserInfo{Username: user},
				Object:    runtime.RawExtension{Raw: raw},
				OldObject: runtime.RawExtension{Raw: rawOld},
			},
		})
	}

	migPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "mig-pod",
			Namespace: "team-mig",
			Labels:    map[string]string{naming.LabelInstanceType: "gpu-mig-1g"},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "nvidia/cuda:12.4"}}},
	}

	// 1. Denied when allowMIGInstanceTypes=false.
	resp := admitPod(pmDisabled, "team-mig", migPod)
	if resp.Allowed {
		t.Fatal("expected MIG InstanceType pod denied when allowMIGInstanceTypes=false")
	}
	if resp.Result == nil || !strings.Contains(resp.Result.Message, "allowMIGInstanceTypes") {
		t.Fatalf("expected allowMIGInstanceTypes error message, got %+v", resp.Result)
	}

	// 2. Allowed when allowMIGInstanceTypes=true: injects nvidia.com/mig-1g.10gb, runtimeClassName=nvidia, and mig-granted=true.
	resp = admitPod(pmEnabled, "team-mig", migPod)
	if !resp.Allowed {
		t.Fatalf("expected MIG InstanceType pod allowed when enabled, got %+v", resp.Result)
	}
	if v, ok := patchValueByPath(resp, "/spec/runtimeClassName"); !ok || v != runtimeClassNVIDIA {
		t.Fatalf("expected runtimeClassName=nvidia patch for MIG pod, got %+v", resp.Patches)
	}
	if v, ok := patchValueByPath(resp, "/metadata/annotations"); !ok {
		t.Fatalf("expected mig-granted annotation patch, got %+v", resp.Patches)
	} else if annMap, isMap := v.(map[string]any); !isMap || annMap[naming.AnnotationMIGGranted] != valueTrue {
		t.Fatalf("expected %s=true in annotations patch, got %+v", naming.AnnotationMIGGranted, v)
	}
	// Verify authoritative resource injection directly as well.
	mutatedMIG := migPod.DeepCopy()
	applyInstanceTypeToPodSpec(&mutatedMIG.Spec, &mutatedMIG.Annotations, itMIG, false, true)
	if q := mutatedMIG.Spec.Containers[0].Resources.Limits[corev1.ResourceName("nvidia.com/mig-1g.10gb")]; q.Value() != 1 {
		t.Fatalf("expected nvidia.com/mig-1g.10gb=1 limit, got %+v", mutatedMIG.Spec.Containers[0].Resources.Limits)
	}
	if mutatedMIG.Annotations[naming.AnnotationMIGGranted] != valueTrue {
		t.Fatalf("expected %s=true on pod, got %+v", naming.AnnotationMIGGranted, mutatedMIG.Annotations)
	}
	if mutatedMIG.Spec.RuntimeClassName == nil || *mutatedMIG.Spec.RuntimeClassName != runtimeClassNVIDIA {
		t.Fatalf("expected runtimeClassName=nvidia on MIG pod, got %v", mutatedMIG.Spec.RuntimeClassName)
	}

	// 3. Raw tenant MIG request in Optional mode (no InstanceType) is STILL denied even when allowMIGInstanceTypes=true!
	rawMIGPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "raw-mig",
			Namespace:   "team-mig-opt",
			Annotations: map[string]string{naming.AnnotationMIGGranted: valueTrue},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "main",
				Image: "nvidia/cuda:12.4",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:                            resource.MustParse("2"),
						corev1.ResourceMemory:                         resource.MustParse("4Gi"),
						corev1.ResourceName("nvidia.com/mig-1g.10gb"): resource.MustParse("1"),
					},
				},
			}},
		},
	}
	if r := admitPod(pmEnabled, "team-mig-opt", rawMIGPod); r.Allowed {
		t.Fatal("expected raw tenant MIG request in Optional mode to remain denied even with allowMIGInstanceTypes=true and forged mig-granted")
	}

	// 4. Forged security.workspace.scclabs.dev/mig-granted on non-MIG Pod is stripped, and cannot bypass runtimeClassName=nvidia check!
	forgedCPU := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "forged-cpu",
			Namespace:   "team-mig",
			Labels:      map[string]string{naming.LabelInstanceType: "cpu-2c4g"},
			Annotations: map[string]string{naming.AnnotationMIGGranted: valueTrue},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "busybox"}}},
	}
	resp = admitPod(pmEnabled, "team-mig", forgedCPU)
	if !resp.Allowed {
		t.Fatalf("expected non-MIG pod with forged annotation to be allowed after stripping, got %+v", resp.Result)
	}
	if !hasPatchOpPath(resp, "remove", "/metadata/annotations") &&
		!hasPatchOpPath(resp, "remove", "/metadata/annotations/security.workspace.scclabs.dev~1mig-granted") {
		t.Fatalf("expected forged mig-granted annotation to be stripped, got patches=%+v", resp.Patches)
	}

	forgedRuntime := forgedCPU.DeepCopy()
	forgedRuntime.Spec.RuntimeClassName = new(runtimeClassNVIDIA)
	if r := admitPod(pmEnabled, "team-mig", forgedRuntime); r.Allowed {
		t.Fatal("expected forged mig-granted + runtimeClassName=nvidia on CPU InstanceType to be denied")
	}

	// 5. WorkloadMutator: MIG Job & TrainJob denied when disabled, allowed when enabled (without stamping mig-granted on Job template).
	migJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      "mig-job",
			"namespace": "team-mig",
			"labels":    map[string]string{naming.LabelInstanceType: "gpu-mig-1g"},
		},
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{},
				"spec": map[string]any{
					"containers": []any{map[string]any{"name": "main", "image": "nvidia/cuda:12.4"}},
				},
			},
		},
	}
	if r := admitWorkload(wmDisabled, "team-mig", admissionv1.Create, "alice", migJob, nil); r.Allowed {
		t.Fatal("expected MIG Job denied when allowMIGInstanceTypes=false")
	}
	resp = admitWorkload(wmEnabled, "team-mig", admissionv1.Create, "alice", migJob, nil)
	if !resp.Allowed {
		t.Fatalf("expected MIG Job allowed when allowMIGInstanceTypes=true, got %+v", resp.Result)
	}
	if v, ok := patchValueByPath(resp, "/spec/template/spec/runtimeClassName"); !ok || v != runtimeClassNVIDIA {
		t.Fatalf("expected MIG Job template runtimeClassName=nvidia, got patches=%+v", resp.Patches)
	}
	for _, p := range resp.Patches {
		if strings.Contains(p.Path, "mig-granted") {
			t.Fatalf("WorkloadMutator must defer mig-granted annotation to PodMutator, got patch %+v", p)
		}
	}
	// Kueue UPDATE unsuspending a MIG Job continues to be allowed cleanly.
	if r := admitWorkload(wmEnabled, "team-mig", admissionv1.Update, "system:serviceaccount:kueue-system:controller", migJob, migJob); !r.Allowed {
		t.Fatalf("expected Kueue UPDATE on MIG Job allowed, got %+v", r.Result)
	}

	// Forged mig-granted on Job metadata is denied by WorkloadMutator.
	forgedJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":        "forged-mig-job",
			"namespace":   "team-mig",
			"labels":      map[string]string{naming.LabelInstanceType: "gpu-mig-1g"},
			"annotations": map[string]string{naming.AnnotationMIGGranted: valueTrue},
		},
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{},
				"spec": map[string]any{
					"containers": []any{map[string]any{"name": "main", "image": "nvidia/cuda:12.4"}},
				},
			},
		},
	}
	if r := admitWorkload(wmEnabled, "team-mig", admissionv1.Create, "alice", forgedJob, nil); r.Allowed {
		t.Fatal("expected forged mig-granted annotation on Job to be denied")
	}

	// TrainJob with MIG InstanceType.
	migTrainJob := map[string]any{
		"apiVersion": "trainer.kubeflow.org/v1alpha1",
		"kind":       "TrainJob",
		"metadata": map[string]any{
			"name":      "mig-tj",
			"namespace": "team-mig",
			"labels":    map[string]string{naming.LabelInstanceType: "gpu-mig-1g"},
		},
		"spec": map[string]any{
			"trainer": map[string]any{"numNodes": 1},
		},
	}
	if r := admitWorkload(wmDisabled, "team-mig", admissionv1.Create, "alice", migTrainJob, nil); r.Allowed {
		t.Fatal("expected MIG TrainJob denied when allowMIGInstanceTypes=false")
	}
	if r := admitWorkload(wmEnabled, "team-mig", admissionv1.Create, "alice", migTrainJob, nil); !r.Allowed {
		t.Fatalf("expected MIG TrainJob allowed when allowMIGInstanceTypes=true, got %+v", r.Result)
	}

	// DevBox referencing a MIG InstanceType must enforce gpu.allowMIGInstanceTypes at CR admission.
	migDevBox := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata": map[string]any{
			"name":      "mig-devbox",
			"namespace": "team-mig",
			"labels":    map[string]string{naming.LabelInstanceType: "gpu-mig-1g"},
		},
		"spec": map[string]any{"image": "nvidia/cuda:12.4"},
	}
	beforeMIGDeny := webhookMetricCount(t, webhookNameWorkload, metricResultDenied, reasonMIGForbidden)
	if r := admitWorkload(wmDisabled, "team-mig", admissionv1.Create, "alice", migDevBox, nil); r.Allowed {
		t.Fatal("expected MIG DevBox denied when allowMIGInstanceTypes=false")
	}
	assertWebhookMetricInc(t, webhookNameWorkload, metricResultDenied, reasonMIGForbidden, beforeMIGDeny)
	if r := admitWorkload(wmEnabled, "team-mig", admissionv1.Create, "alice", migDevBox, nil); !r.Allowed {
		t.Fatalf("expected MIG DevBox allowed when allowMIGInstanceTypes=true, got %+v", r.Result)
	}

	// DevBox inheriting a MIG defaultInstanceType from the Namespace is also denied when disabled.
	nsDefaultMIG := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-mig-default",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-mig-default",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	wsDefaultMIG := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-mig-default"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				InstanceTypePolicy:  v1.InstanceTypePolicyStrict,
				DefaultInstanceType: "gpu-mig-1g",
			},
		},
	}
	cDefMIG := fake.NewClientBuilder().WithScheme(s).WithObjects(nsDefaultMIG, wsDefaultMIG, itMIG).Build()
	wmDefDisabled := &WorkloadMutator{Client: cDefMIG, Config: cfgDisabled}
	defaultMIGDevBox := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata":   map[string]any{"name": "default-mig-box", "namespace": "team-mig-default"},
		"spec":       map[string]any{"image": "nvidia/cuda:12.4"},
	}
	if r := admitWorkload(wmDefDisabled, "team-mig-default", admissionv1.Create, "alice", defaultMIGDevBox, nil); r.Allowed {
		t.Fatal("expected DevBox inheriting MIG defaultInstanceType to be denied when allowMIGInstanceTypes=false")
	}
}

func TestMultiVendorGPUStrictAndOptionalModes(t *testing.T) {
	s := testScheme(t)
	nsStrict := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-vendor-strict",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-vendor-strict",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	nsOpt := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-vendor-opt",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-vendor-opt",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
			},
		},
	}
	itAMD := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-mi300x-2x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("32"),
			Memory:   resource.MustParse("256Gi"),
			GPU:      2,
			GPUModel: "amd.com/gpu",
		},
	}
	itAscend := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-910b-4x"},
		Spec: v1.InstanceTypeSpec{
			CPU:      resource.MustParse("64"),
			Memory:   resource.MustParse("512Gi"),
			GPU:      4,
			GPUModel: "huawei.com/Ascend910",
		},
	}
	itCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-4c8g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("4"),
			Memory: resource.MustParse("8Gi"),
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(nsStrict, nsOpt, itAMD, itAscend, itCPU).Build()
	cfgLoader := newPlatformLoaderForTest(t, s, `
integrations:
  devBox: true
gpu:
  resourceNames:
    - amd.com/gpu
    - huawei.com/Ascend910
    - cambricon.com/mlu
`)
	pm := &PodMutator{Client: c, Decoder: admission.NewDecoder(s), Config: cfgLoader}
	wm := &WorkloadMutator{Client: c, Config: cfgLoader}

	admitPod := func(ns string, pod *corev1.Pod) admission.Response {
		raw, _ := json.Marshal(pod)
		return pm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: ns,
				UserInfo:  authnv1.UserInfo{Username: "alice"},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}
	admitWorkload := func(ns string, obj map[string]any) admission.Response {
		raw, _ := json.Marshal(obj)
		return wm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: ns,
				UserInfo:  authnv1.UserInfo{Username: "alice"},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	// 1. Strict InstanceType: AMD and Ascend pods do NOT get runtimeClassName=nvidia, and smuggled conflicting GPUs are cleared.
	for _, tc := range []struct {
		name    string
		itName  string
		it      *v1.InstanceType
		wantRes corev1.ResourceName
		wantQty int64
	}{
		{"amd-mi300x", "gpu-mi300x-2x", itAMD, "amd.com/gpu", 2},
		{"huawei-ascend", "gpu-910b-4x", itAscend, "huawei.com/Ascend910", 4},
	} {
		t.Run("strict-"+tc.name, func(t *testing.T) {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "pod-" + tc.name,
					Namespace: "team-vendor-strict",
					Labels:    map[string]string{naming.LabelInstanceType: tc.itName},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "main",
						Image: "vendor/train:latest",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								instancetype.ResourceGPU:                      resource.MustParse("1"),
								corev1.ResourceName("nvidia.com/mig-1g.10gb"): resource.MustParse("1"),
								corev1.ResourceName("cambricon.com/mlu"):      resource.MustParse("2"),
							},
							Limits: corev1.ResourceList{
								instancetype.ResourceGPU:                      resource.MustParse("1"),
								corev1.ResourceName("nvidia.com/mig-1g.10gb"): resource.MustParse("1"),
								corev1.ResourceName("cambricon.com/mlu"):      resource.MustParse("2"),
							},
						},
					}},
				},
			}
			resp := admitPod("team-vendor-strict", pod)
			if !resp.Allowed {
				t.Fatalf("expected %s pod allowed, got %+v", tc.name, resp.Result)
			}
			if _, hasRC := patchValueByPath(resp, "/spec/runtimeClassName"); hasRC {
				t.Fatalf("non-NVIDIA %s pod must NOT inject runtimeClassName, got patches=%+v", tc.name, resp.Patches)
			}

			mutated := pod.DeepCopy()
			applyInstanceTypeToPodSpec(&mutated.Spec, &mutated.Annotations, tc.it, false, true, "amd.com/gpu", "huawei.com/Ascend910", "cambricon.com/mlu")
			if mutated.Spec.RuntimeClassName != nil {
				t.Fatalf("expected nil RuntimeClassName for %s, got %q", tc.name, *mutated.Spec.RuntimeClassName)
			}
			if mutated.Annotations[naming.AnnotationMIGGranted] != "" {
				t.Fatalf("non-MIG %s pod must not get mig-granted annotation", tc.name)
			}
			gotLims := mutated.Spec.Containers[0].Resources.Limits
			if q := gotLims[tc.wantRes]; q.Value() != tc.wantQty {
				t.Fatalf("expected %s=%d, got %+v", tc.wantRes, tc.wantQty, gotLims)
			}
			for _, smuggled := range []corev1.ResourceName{
				instancetype.ResourceGPU,
				"nvidia.com/mig-1g.10gb",
				"cambricon.com/mlu",
			} {
				if _, found := gotLims[smuggled]; found {
					t.Fatalf("expected smuggled GPU %q to be cleared, got %+v", smuggled, gotLims)
				}
			}

			// Explicit runtimeClassName=nvidia on non-NVIDIA InstanceType must be denied.
			badRC := pod.DeepCopy()
			badRC.Spec.RuntimeClassName = new(runtimeClassNVIDIA)
			if r := admitPod("team-vendor-strict", badRC); r.Allowed {
				t.Fatalf("expected explicit runtimeClassName=nvidia on %s InstanceType to be denied", tc.name)
			}
		})
	}

	// 2. Strict CPU InstanceType clears any smuggled non-NVIDIA GPU / MIG resource.
	cpuRes := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceName("amd.com/gpu"):            resource.MustParse("2"),
			corev1.ResourceName("huawei.com/Ascend910"):   resource.MustParse("2"),
			corev1.ResourceName("cambricon.com/mlu"):      resource.MustParse("1"),
			corev1.ResourceName("nvidia.com/mig-1g.10gb"): resource.MustParse("1"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceName("amd.com/gpu"):            resource.MustParse("2"),
			corev1.ResourceName("huawei.com/Ascend910"):   resource.MustParse("2"),
			corev1.ResourceName("cambricon.com/mlu"):      resource.MustParse("1"),
			corev1.ResourceName("nvidia.com/mig-1g.10gb"): resource.MustParse("1"),
		},
	}
	overwriteFlavorResources(&cpuRes, instancetype.ResourceList(&itCPU.Spec), false, "cambricon.com/mlu")
	if len(cpuRes.Requests) != 2 || len(cpuRes.Limits) != 2 {
		t.Fatalf("expected only cpu+memory after overwriteFlavorResources on CPU IT, got req=%+v lim=%+v", cpuRes.Requests, cpuRes.Limits)
	}

	// 3. WorkloadMutator Strict AMD Job does not inject runtimeClassName=nvidia.
	amdJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      "amd-job",
			"namespace": "team-vendor-strict",
			"labels":    map[string]string{naming.LabelInstanceType: "gpu-mi300x-2x"},
		},
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{},
				"spec": map[string]any{
					"containers": []any{map[string]any{"name": "main", "image": "rocm/pytorch"}},
				},
			},
		},
	}
	resp := admitWorkload("team-vendor-strict", amdJob)
	if !resp.Allowed {
		t.Fatalf("expected AMD job allowed, got %+v", resp.Result)
	}
	if _, hasRC := patchValueByPath(resp, "/spec/template/spec/runtimeClassName"); hasRC {
		t.Fatalf("AMD Job must NOT inject runtimeClassName=nvidia, got patches=%+v", resp.Patches)
	}

	// 4. Optional mode: amd.com/gpu, huawei.com/Ascend910, metax-tech.com/gpu, and configured extra cambricon.com/mlu
	//    are allowed, counted against maxCPUPerGPU/maxMemoryPerGPU (48C <= 2*24C, even though > 32C CPU-only limit!),
	//    rejected when > 2*24C (e.g. 64C), and do NOT trigger runtimeClassName=nvidia or nvidia.com/gpu toleration!
	for _, resName := range []corev1.ResourceName{"amd.com/gpu", "huawei.com/Ascend910", "metax-tech.com/gpu", "cambricon.com/mlu"} {
		t.Run("optional-"+string(resName), func(t *testing.T) {
			okPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "opt-ok", Namespace: "team-vendor-opt"},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "main",
						Image: "vendor/train:latest",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("48"),
								corev1.ResourceMemory: resource.MustParse("256Gi"),
								resName:               resource.MustParse("2"),
							},
						},
					}},
				},
			}
			r := admitPod("team-vendor-opt", okPod)
			if !r.Allowed {
				t.Fatalf("expected 2x %s with 48C/256Gi allowed under per-GPU guardrails, got %+v", resName, r.Result)
			}
			if _, hasRC := patchValueByPath(r, "/spec/runtimeClassName"); hasRC {
				t.Fatalf("Optional %s pod must NOT inject runtimeClassName=nvidia, got patches=%+v", resName, r.Patches)
			}
			for _, p := range r.Patches {
				if strings.Contains(p.Path, "/spec/tolerations") {
					t.Fatalf("Optional %s pod must NOT inject nvidia.com/gpu toleration, got patch=%+v", resName, p)
				}
			}

			// Verify requests normalized from limits for extra GPU resource too.
			cfg, _ := cfgLoader.Get(context.Background())
			specCopy := okPod.Spec.DeepCopy()
			changed, err := applyOptionalNativePodSpec(context.Background(), c, specCopy, nil, false, false, cfg)
			if err != nil || !changed {
				t.Fatalf("applyOptionalNativePodSpec(%s) = (%v, %v), want (true, nil)", resName, changed, err)
			}
			if q := specCopy.Containers[0].Resources.Requests[resName]; q.Value() != 2 {
				t.Fatalf("expected requests[%s]=2 normalized from limits, got %+v", resName, specCopy.Containers[0].Resources.Requests)
			}
			if specCopy.RuntimeClassName != nil {
				t.Fatalf("expected nil RuntimeClassName for %s, got %q", resName, *specCopy.RuntimeClassName)
			}
			if hasToleration(specCopy.Tolerations, string(instancetype.ResourceGPU)) {
				t.Fatalf("unexpected nvidia.com/gpu toleration on %s pod: %+v", resName, specCopy.Tolerations)
			}

			// Exceeding maxCPUPerGPU (64C > 2*24C=48C) must be denied.
			tooBigCPU := okPod.DeepCopy()
			tooBigCPU.Spec.Containers[0].Resources.Limits[corev1.ResourceCPU] = resource.MustParse("64")
			if r := admitPod("team-vendor-opt", tooBigCPU); r.Allowed {
				t.Fatalf("expected 2x %s with 64C (> 48C) to be denied", resName)
			}

			// Explicit runtimeClassName=nvidia with only non-NVIDIA GPU must be denied.
			badRC := okPod.DeepCopy()
			badRC.Spec.RuntimeClassName = new(runtimeClassNVIDIA)
			if r := admitPod("team-vendor-opt", badRC); r.Allowed {
				t.Fatalf("expected Optional %s pod with explicit runtimeClassName=nvidia to be denied", resName)
			}
		})
	}

	// 5. Optional DevBox with configured extra GPU (cambricon.com/mlu) gets per-GPU CPU headroom (48C <= 2*24C allowed, 64C denied).
	okDevBox := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata":   map[string]any{"name": "mlu-box", "namespace": "team-vendor-opt"},
		"spec": map[string]any{
			"image": "ubuntu:24.04",
			"resources": map[string]any{
				"limits": map[string]any{
					"cpu":               "48",
					"memory":            "128Gi",
					"cambricon.com/mlu": "2",
				},
			},
		},
	}
	if r := admitWorkload("team-vendor-opt", okDevBox); !r.Allowed {
		t.Fatalf("expected Optional DevBox with 2x cambricon.com/mlu and 48C allowed, got %+v", r.Result)
	}
	okDevBox["spec"].(map[string]any)["resources"].(map[string]any)["limits"].(map[string]any)["cpu"] = "64"
	if r := admitWorkload("team-vendor-opt", okDevBox); r.Allowed {
		t.Fatal("expected Optional DevBox with 2x cambricon.com/mlu and 64C (> 48C) to be denied")
	}
}

func TestPodMutatorSyncsIntegerPriorityOnDefaultPriorityClass(t *testing.T) {
	s := testScheme(t)
	_ = schedulingv1.AddToScheme(s)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-prio",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-prio",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-prio"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue:       naming.OndemandQueueName,
				InstanceTypePolicy: v1.InstanceTypePolicyStrict,
			},
		},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-2c4g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("2"),
			Memory: resource.MustParse("4Gi"),
		},
	}
	pcTrain := &schedulingv1.PriorityClass{
		ObjectMeta: metav1.ObjectMeta{Name: naming.PriorityBatch},
		Value:      1000,
	}

	// Case 1: PriorityClass exists -> pre-filled priority=0 from built-in Priority mutator is updated to 1000.
	cWithPC := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, it, pcTrain).Build()
	pmWithPC := &PodMutator{Client: cWithPC, CatalogReader: cWithPC, Decoder: admission.NewDecoder(s), KueueEnabled: true}
	zero := int32(0)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "standalone-default-prio",
			Namespace: "team-prio",
			Labels:    map[string]string{naming.LabelInstanceType: "cpu-2c4g"},
		},
		Spec: corev1.PodSpec{
			Priority:   &zero,
			Containers: []corev1.Container{{Name: "app", Image: "busybox:1.36"}},
		},
	}
	raw, err := json.Marshal(pod)
	if err != nil {
		t.Fatal(err)
	}
	resp := pmWithPC.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-prio",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: raw},
			UserInfo:  authnv1.UserInfo{Username: "alice"},
		},
	})
	if !resp.Allowed {
		t.Fatalf("expected allowed, got %+v", resp.Result)
	}
	var gotPriority *int32
	for _, p := range resp.Patches {
		if p.Path == "/spec/priority" {
			if f, ok := p.Value.(float64); ok {
				v := int32(f)
				gotPriority = &v
			}
		}
	}
	if gotPriority == nil || *gotPriority != 1000 {
		t.Fatalf("expected /spec/priority synced to 1000, patches=%+v", resp.Patches)
	}

	// Case 2: PriorityClass absent -> stale priority=0 is removed (nil) rather than left mismatched.
	cNoPC := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, it).Build()
	pmNoPC := &PodMutator{Client: cNoPC, CatalogReader: cNoPC, Decoder: admission.NewDecoder(s), KueueEnabled: true}
	respNoPC := pmNoPC.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-prio",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: raw},
			UserInfo:  authnv1.UserInfo{Username: "alice"},
		},
	})
	if !respNoPC.Allowed {
		t.Fatalf("expected allowed without PriorityClass, got %+v", respNoPC.Result)
	}
	removed := false
	for _, p := range respNoPC.Patches {
		if p.Path == "/spec/priority" && p.Operation == "remove" {
			removed = true
		}
	}
	if !removed {
		t.Fatalf("expected /spec/priority removed when PriorityClass unavailable, patches=%+v", respNoPC.Patches)
	}
}
