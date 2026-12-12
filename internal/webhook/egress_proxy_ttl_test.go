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
	"strings"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const egressProxyTestConfig = `network:
  egressProfiles:
    corp-proxy:
      cidrs: ["10.20.30.40/32"]
      ports: [3128]
      httpProxy: "http://10.20.30.40:3128"
      noProxy: ".svc,.cluster.local,10.0.0.0/8"
`

func egressProxyTestPlatformConfigMap() *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: egressProxyTestConfig},
	}
}

// proxyEnvValue resolves the value of name in the patched env list of the
// container at path cPath (e.g. "/spec/containers/0"), whether the mutator emits
// a whole-list add/replace or a keyed env patch.
func proxyEnvValue(t *testing.T, resp admission.Response, cPath, name string) (string, bool) {
	t.Helper()
	envPath := cPath + "/env"
	for _, p := range resp.Patches {
		if p.Path == envPath {
			envs, ok := p.Value.([]corev1.EnvVar)
			if !ok {
				continue
			}
			for _, e := range envs {
				if e.Name == name {
					return e.Value, true
				}
			}
		}
		if p.Path == envPath+"/"+name {
			s, _ := p.Value.(string)
			return s, true
		}
	}
	return "", false
}

func patchValueEqualsInt32(v any, want int32) bool {
	switch n := v.(type) {
	case int32:
		return n == want
	case int64:
		return n == int64(want)
	case int:
		return n == int(want)
	case float64:
		return n == float64(want)
	default:
		return false
	}
}

func TestPodMutatorInjectsEgressProxyEnv(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: "team-proxy",
		Labels: map[string]string{
			naming.LabelWorkspace:          "team-proxy",
			naming.LabelWebhookMutate:      "true",
			naming.LabelEgressProxyProfile: "corp-proxy",
		},
	}}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-small"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("4"),
			Memory: resource.MustParse("8Gi"),
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, it, egressProxyTestPlatformConfigMap()).Build()
	m := &PodMutator{
		Client:  c,
		Decoder: admission.NewDecoder(s),
		Config:  &platformloader.Loader{Reader: c, Namespace: platform.DefaultNamespace},
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "proxy-pod",
			Namespace: "team-proxy",
			Labels:    map[string]string{naming.LabelInstanceType: "cpu-small"},
		},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{{
				Name:  "setup",
				Image: "busybox",
				Env:   []corev1.EnvVar{{Name: "HTTP_PROXY", Value: "http://tenant-proxy:8080"}},
			}},
			Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}},
		},
	}
	raw, _ := json.Marshal(pod)
	resp := m.Handle(context.Background(), admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Namespace: "team-proxy",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: raw},
	}})
	if !resp.Allowed {
		t.Fatalf("expected allowed, got %+v", resp.Result)
	}

	httpProxy, ok := proxyEnvValue(t, resp, "/spec/containers/0", "HTTP_PROXY")
	if !ok || httpProxy != "http://10.20.30.40:3128" {
		t.Fatalf("expected HTTP_PROXY injected on main container, got %+v", resp.Patches)
	}
	if httpsProxy, ok := proxyEnvValue(t, resp, "/spec/containers/0", "HTTPS_PROXY"); !ok || httpsProxy != "http://10.20.30.40:3128" {
		t.Fatalf("expected HTTPS_PROXY injected on main container, got %+v", resp.Patches)
	}
	if noProxy, ok := proxyEnvValue(t, resp, "/spec/containers/0", "NO_PROXY"); !ok || noProxy != ".svc,.cluster.local,10.0.0.0/8" {
		t.Fatalf("expected NO_PROXY injected on main container, got %+v", resp.Patches)
	}

	// The init container declares HTTP_PROXY explicitly, so it must be preserved
	// and the remaining proxy vars injected.
	for _, p := range resp.Patches {
		if p.Path == "/spec/initContainers/0/env/0/value" {
			t.Fatalf("explicit HTTP_PROXY must not be overwritten, got patch %+v", p)
		}
		if p.Path == "/spec/initContainers/0/env/0" {
			t.Fatalf("explicit HTTP_PROXY env entry must not be replaced, got patch %+v", p)
		}
	}
	if v, ok := proxyEnvValue(t, resp, "/spec/initContainers/0", "HTTP_PROXY"); !ok || v != "http://tenant-proxy:8080" {
		t.Fatalf("explicit init container HTTP_PROXY must be preserved, got %q ok=%v patches=%+v", v, ok, resp.Patches)
	}
	if v, ok := proxyEnvValue(t, resp, "/spec/initContainers/0", "HTTPS_PROXY"); !ok || v != "http://10.20.30.40:3128" {
		t.Fatalf("expected HTTPS_PROXY injected on init container, got %q ok=%v patches=%+v", v, ok, resp.Patches)
	}
}

func TestPodMutatorSkipsEgressProxyWithoutProfileLabel(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:   "team-plain",
		Labels: map[string]string{naming.LabelWorkspace: "team-plain", naming.LabelWebhookMutate: "true"},
	}}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-small"},
		Spec:       v1.InstanceTypeSpec{CPU: resource.MustParse("4"), Memory: resource.MustParse("8Gi")},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, it, egressProxyTestPlatformConfigMap()).Build()
	m := &PodMutator{
		Client:  c,
		Decoder: admission.NewDecoder(s),
		Config:  &platformloader.Loader{Reader: c, Namespace: platform.DefaultNamespace},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "plain-pod",
			Namespace: "team-plain",
			Labels:    map[string]string{naming.LabelInstanceType: "cpu-small"},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "ubuntu"}}},
	}
	raw, _ := json.Marshal(pod)
	resp := m.Handle(context.Background(), admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Namespace: "team-plain",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: raw},
	}})
	if !resp.Allowed {
		t.Fatalf("expected allowed, got %+v", resp.Result)
	}
	for _, p := range resp.Patches {
		if strings.Contains(p.Path, "HTTP_PROXY") || strings.Contains(p.Path, "HTTPS_PROXY") || strings.Contains(p.Path, "NO_PROXY") {
			t.Fatalf("expected no proxy env injection without profile label, got %+v", p)
		}
	}
}

func TestWorkloadMutatorInjectsDefaultJobTTL(t *testing.T) {
	s := testScheme(t)
	newNamespace := func(name string, labels map[string]string) *corev1.Namespace {
		return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-small"},
		Spec:       v1.InstanceTypeSpec{CPU: resource.MustParse("4"), Memory: resource.MustParse("8Gi")},
	}
	wsTTL := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-ttl"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultJobTTLSecondsAfterFinished: new(int32(3600)),
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(
		newNamespace("team-ttl", map[string]string{
			naming.LabelWorkspace: "team-ttl",
		}),
		wsTTL,
		newNamespace("team-no-ttl", map[string]string{naming.LabelWorkspace: "team-no-ttl"}),
		it,
	).Build()
	m := &WorkloadMutator{Client: c}

	newJob := func(ns string, ttl any) map[string]any {
		spec := map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{},
				"spec": map[string]any{
					"restartPolicy": "Never",
					"containers":    []any{map[string]any{"name": "trainer", "image": "pytorch:latest"}},
				},
			},
		}
		if ttl != nil {
			spec["ttlSecondsAfterFinished"] = ttl
		}
		return map[string]any{
			"apiVersion": "batch/v1",
			"kind":       "Job",
			"metadata": map[string]any{
				"name":      "train",
				"namespace": ns,
				"labels":    map[string]any{naming.LabelInstanceType: "cpu-small"},
			},
			"spec": spec,
		}
	}

	admit := func(ns string, job map[string]any, op admissionv1.Operation) admission.Response {
		raw, err := json.Marshal(job)
		if err != nil {
			t.Fatalf("marshal job: %v", err)
		}
		return m.Handle(context.Background(), admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: ns,
			Operation: op,
			Object:    runtime.RawExtension{Raw: raw},
		}})
	}

	resp := admit("team-ttl", newJob("team-ttl", nil), admissionv1.Create)
	if !resp.Allowed {
		t.Fatalf("expected allowed, got %+v", resp.Result)
	}
	var sawTTL bool
	for _, p := range resp.Patches {
		if p.Path == "/spec/ttlSecondsAfterFinished" {
			sawTTL = true
			if !patchValueEqualsInt32(p.Value, 3600) {
				t.Fatalf("expected ttl=3600 patch, got %+v", p)
			}
		}
	}
	if !sawTTL {
		t.Fatalf("expected default Job TTL patch, got %+v", resp.Patches)
	}

	// An explicit TTL is authoritative and must never be overwritten.
	respExplicit := admit("team-ttl", newJob("team-ttl", 120), admissionv1.Create)
	if !respExplicit.Allowed {
		t.Fatalf("expected allowed, got %+v", respExplicit.Result)
	}
	for _, p := range respExplicit.Patches {
		if p.Path == "/spec/ttlSecondsAfterFinished" {
			t.Fatalf("explicit Job TTL must not be overwritten, got %+v", p)
		}
	}

	// Namespaces without the projected label keep Job defaults untouched.
	respNoLabel := admit("team-no-ttl", newJob("team-no-ttl", nil), admissionv1.Create)
	if !respNoLabel.Allowed {
		t.Fatalf("expected allowed, got %+v", respNoLabel.Result)
	}
	for _, p := range respNoLabel.Patches {
		if p.Path == "/spec/ttlSecondsAfterFinished" {
			t.Fatalf("expected no TTL patch without namespace label, got %+v", p)
		}
	}

	// UPDATE must never inject the default TTL.
	respUpdate := admit("team-ttl", newJob("team-ttl", nil), admissionv1.Update)
	if !respUpdate.Allowed {
		t.Fatalf("expected allowed, got %+v", respUpdate.Result)
	}
	for _, p := range respUpdate.Patches {
		if p.Path == "/spec/ttlSecondsAfterFinished" {
			t.Fatalf("expected no TTL injection on UPDATE, got %+v", p)
		}
	}
}
