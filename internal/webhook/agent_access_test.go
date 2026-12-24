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
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestPodMutatorAgentAccessStampAndGuards(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = v1.AddToScheme(scheme)

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-a",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-a",
				naming.LabelWebhookMutate:      "true",
				naming.LabelInstanceTypePolicy: "Optional",
				naming.LabelQueueManaged:       "true",
			},
		},
	}
	enabled := true
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Spec: v1.WorkspaceSpec{
			AgentAccess: &v1.WorkspaceAgentAccessSpec{Mode: v1.AgentAccessModeRunner},
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue: naming.ReservedQueueName,
				Reserved:     &v1.WorkspaceReservedQueueSpec{Enabled: &enabled},
				OnDemand:     &v1.WorkspaceElasticQueueSpec{Enabled: &enabled},
			},
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ns, ws).Build()
	m := &PodMutator{
		Client:              c,
		CatalogReader:       c,
		Decoder:             admission.NewDecoder(scheme),
		KueueEnabled:        true,
		TrustedSAPrefixes:   []string{"system:serviceaccount:devbox-system:"},
		EnabledIntegrations: map[string]bool{"devbox": true},
	}

	// 1. Trusted devbox-system controller mounting ws-agent-runner receives security.workspace.scclabs.dev/agent-kubeapi=true.
	devboxPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "dev-1", Namespace: "team-a"},
		Spec: corev1.PodSpec{
			ServiceAccountName: naming.ServiceAccountAgentRunner,
			Containers:         []corev1.Container{{Name: "devbox", Image: "ubuntu:24.04"}},
		},
	}
	raw, _ := json.Marshal(devboxPod)
	resp := m.Handle(ctx, admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-a",
			UserInfo:  authenticationv1.UserInfo{Username: "system:serviceaccount:devbox-system:devbox-controller-manager"},
			Object:    runtime.RawExtension{Raw: raw},
		},
	})
	if !resp.Allowed {
		t.Fatalf("expected trusted DevBox pod with ws-agent-runner to be allowed, got: %v", resp.Result)
	}
	foundAgentNetLabel := false
	for _, p := range resp.Patches {
		if p.Path == "/metadata/labels" || p.Path == "/metadata/labels/security.workspace.scclabs.dev~1agent-kubeapi" {
			foundAgentNetLabel = true
		}
	}
	if !foundAgentNetLabel {
		t.Fatalf("expected agent-kubeapi label patch, got patches: %+v", resp.Patches)
	}

	// 2. Untrusted tenant attempting to mount ws-agent-runner is denied.
	badPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "hijack", Namespace: "team-a"},
		Spec: corev1.PodSpec{
			ServiceAccountName: naming.ServiceAccountAgentRunner,
			Containers:         []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
		},
	}
	rawBad, _ := json.Marshal(badPod)
	respBad := m.Handle(ctx, admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-a",
			UserInfo:  authenticationv1.UserInfo{Username: "system:serviceaccount:team-a:ws-agent-runner"},
			Object:    runtime.RawExtension{Raw: rawBad},
		},
	})
	if respBad.Allowed {
		t.Fatalf("expected untrusted pod specifying ws-agent-runner to be denied")
	}

	// 3. ws-agent-runner creating a clean Pod auto-stamps agent-owner-pod and routes to ondemand (skipping reserved).
	agentPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "agent-test", Namespace: "team-a"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
		},
	}
	rawAgent, _ := json.Marshal(agentPod)
	respAgent := m.Handle(ctx, admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-a",
			UserInfo: authenticationv1.UserInfo{
				Username: "system:serviceaccount:team-a:ws-agent-runner",
				Extra:    map[string]authenticationv1.ExtraValue{"authentication.kubernetes.io/pod-name": {"dev-1"}},
			},
			Object: runtime.RawExtension{Raw: rawAgent},
		},
	})
	if !respAgent.Allowed {
		t.Fatalf("expected agent test pod to be allowed, got: %v", respAgent.Result)
	}
	patchJSON, _ := json.Marshal(respAgent.Patches)
	if !containsAll(string(patchJSON), naming.LabelAgentOwnerPod, "dev-1", naming.OndemandQueueName) {
		t.Fatalf("expected patches to stamp agent-owner-pod=dev-1 and queue=ondemand, got: %s", string(patchJSON))
	}
}

func TestWorkloadMutatorAgentOwnerStampAndReservedSecretSuffixes(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = v1.AddToScheme(scheme)

	for _, sec := range []string{"mybox-hostkey", "mybox-registry"} {
		if !isReservedPlatformSecretName(sec, &platform.Config{}) {
			t.Fatalf("expected %q to be rejected as reserved platform Secret", sec)
		}
	}
	if isReservedPlatformSecretName("my-port-auth", &platform.Config{}) {
		t.Fatalf("expected tenant port-auth Secret \"my-port-auth\" not to match built-in reserved suffix")
	}

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-a",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-a",
				naming.LabelWebhookMutate:      "true",
				naming.LabelInstanceTypePolicy: "Optional",
				naming.LabelQueueManaged:       "true",
			},
		},
	}
	enabled := true
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Spec: v1.WorkspaceSpec{
			AgentAccess: &v1.WorkspaceAgentAccessSpec{Mode: v1.AgentAccessModeRunner},
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue: naming.ReservedQueueName,
				Reserved:     &v1.WorkspaceReservedQueueSpec{Enabled: &enabled},
				OnDemand:     &v1.WorkspaceElasticQueueSpec{Enabled: &enabled},
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ns, ws).Build()
	m := &WorkloadMutator{
		Client:        c,
		CatalogReader: c,
		KueueEnabled:  true,
	}

	dep := &appsv1.Deployment{
		TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{Name: "agent-dep", Namespace: "team-a"},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "demo"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "demo"}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "web", Image: "nginx:1.27"}},
				},
			},
		},
	}
	raw, _ := json.Marshal(dep)
	resp := m.Handle(ctx, admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-a",
			UserInfo: authenticationv1.UserInfo{
				Username: "system:serviceaccount:team-a:ws-agent-runner",
				Extra:    map[string]authenticationv1.ExtraValue{"authentication.kubernetes.io/pod-name": {"dev-1"}},
			},
			Object: runtime.RawExtension{Raw: raw},
		},
	})
	if !resp.Allowed {
		t.Fatalf("expected agent deployment to be allowed, got: %v", resp.Result)
	}
	patchJSON, _ := json.Marshal(resp.Patches)
	if !containsAll(string(patchJSON), naming.LabelAgentOwnerPod, "dev-1", "/spec/template/metadata/labels", naming.OndemandQueueName) {
		t.Fatalf("expected Deployment metadata and PodTemplate patches to carry agent-owner-pod=dev-1 and queue=ondemand, got: %s", string(patchJSON))
	}
}

func containsAll(haystack string, needles ...string) bool {
	for _, n := range needles {
		if !containsSubstr(haystack, n) {
			return false
		}
	}
	return true
}

func containsSubstr(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
