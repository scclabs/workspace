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
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/template"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestReconcileAgentAccessLifecycle(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add corev1: %v", err)
	}
	if err := rbacv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add rbacv1: %v", err)
	}
	if err := v1.AddToScheme(scheme); err != nil {
		t.Fatalf("add v1alpha1: %v", err)
	}

	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	r := &WorkspaceReconciler{Client: c, APIReader: c, Scheme: scheme}
	ns := "team-agent"
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-agent"},
		Spec: v1.WorkspaceSpec{
			AgentAccess: &v1.WorkspaceAgentAccessSpec{Mode: v1.AgentAccessModeRunner},
		},
	}

	// Runner mode creates both ws-agent-view and ws-agent-runner SAs and RoleBindings.
	if err := r.reconcileAgentAccess(ctx, ws, nil, ns, false); err != nil {
		t.Fatalf("reconcileAgentAccess(Runner): %v", err)
	}
	for _, tc := range []struct {
		sa, rb, role string
	}{
		{naming.ServiceAccountAgentView, naming.RoleBindingAgentView, naming.ClusterRoleWorkspaceView},
		{naming.ServiceAccountAgentRunner, naming.RoleBindingAgentRunner, naming.ClusterRoleAgentRunner},
	} {
		sa := &corev1.ServiceAccount{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: tc.sa}, sa); err != nil {
			t.Fatalf("expected SA %s: %v", tc.sa, err)
		}
		if sa.AutomountServiceAccountToken == nil || *sa.AutomountServiceAccountToken {
			t.Fatalf("expected SA %s automountServiceAccountToken=false, got %v", tc.sa, sa.AutomountServiceAccountToken)
		}
		if sa.Labels[naming.LabelPodMountableSA] != valueTrue {
			t.Fatalf("expected SA %s label %s=true, got %v", tc.sa, naming.LabelPodMountableSA, sa.Labels)
		}
		rb := &rbacv1.RoleBinding{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: tc.rb}, rb); err != nil {
			t.Fatalf("expected RoleBinding %s: %v", tc.rb, err)
		}
		if rb.RoleRef.Name != tc.role {
			t.Fatalf("RoleBinding %s roleRef=%s, want %s", tc.rb, rb.RoleRef.Name, tc.role)
		}
	}

	// Access frozen removes RoleBindings and strips pod-mountable-sa label.
	if err := r.reconcileAgentAccess(ctx, ws, nil, ns, true); err != nil {
		t.Fatalf("reconcileAgentAccess(Runner, frozen): %v", err)
	}
	for _, rbName := range []string{naming.RoleBindingAgentView, naming.RoleBindingAgentRunner} {
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: rbName}, &rbacv1.RoleBinding{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected frozen RoleBinding %s to be deleted, got err=%v", rbName, err)
		}
	}
	runnerSA := &corev1.ServiceAccount{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: naming.ServiceAccountAgentRunner}, runnerSA); err != nil {
		t.Fatalf("get frozen SA: %v", err)
	}
	if _, has := runnerSA.Labels[naming.LabelPodMountableSA]; has {
		t.Fatalf("expected pod-mountable-sa label removed while frozen, got %v", runnerSA.Labels)
	}

	// Downgrade to ReadOnly restores ws-agent-view and keeps ws-agent-runner disabled.
	ws.Spec.AgentAccess.Mode = v1.AgentAccessModeReadOnly
	if err := r.reconcileAgentAccess(ctx, ws, nil, ns, false); err != nil {
		t.Fatalf("reconcileAgentAccess(ReadOnly): %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: naming.RoleBindingAgentView}, &rbacv1.RoleBinding{}); err != nil {
		t.Fatalf("expected ws-agent-view RoleBinding in ReadOnly mode: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: naming.RoleBindingAgentRunner}, &rbacv1.RoleBinding{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected ws-agent-runner RoleBinding deleted in ReadOnly mode, got err=%v", err)
	}

	// Disabled mode with agentViewHelperNamespaces provisions ws-agent-view SA + RoleBinding
	// WITHOUT pod-mountable-sa=true so interactive DevBox pods cannot mount it while trusted
	// platform helpers (e.g. Dedicated EPP in inference-system) can.
	ws.Spec.AgentAccess.Mode = v1.AgentAccessModeDisabled
	helperCfg := &platform.Config{
		Security: platform.SecurityConfig{
			AgentViewHelperNamespaces: []string{"inference-system"},
		},
	}
	if err := r.reconcileAgentAccess(ctx, ws, helperCfg, ns, false); err != nil {
		t.Fatalf("reconcileAgentAccess(Disabled + agentViewHelperNamespaces): %v", err)
	}
	viewSA := &corev1.ServiceAccount{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: naming.ServiceAccountAgentView}, viewSA); err != nil {
		t.Fatalf("expected ws-agent-view SA when agentViewHelperNamespaces configured: %v", err)
	}
	if _, has := viewSA.Labels[naming.LabelPodMountableSA]; has {
		t.Fatalf("expected ws-agent-view SA NOT to carry %s when agentAccess.mode=Disabled, got %v",
			naming.LabelPodMountableSA, viewSA.Labels)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: naming.RoleBindingAgentView}, &rbacv1.RoleBinding{}); err != nil {
		t.Fatalf("expected ws-agent-view RoleBinding when agentViewHelperNamespaces configured: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: naming.RoleBindingAgentRunner}, &rbacv1.RoleBinding{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected ws-agent-runner RoleBinding absent when agentAccess.mode=Disabled, got err=%v", err)
	}
	// Freezing access still revokes ws-agent-view RoleBinding even when agentViewHelperNamespaces is set.
	if err := r.reconcileAgentAccess(ctx, ws, helperCfg, ns, true); err != nil {
		t.Fatalf("reconcileAgentAccess(Disabled + helper, frozen): %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: naming.RoleBindingAgentView}, &rbacv1.RoleBinding{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected frozen ws-agent-view RoleBinding to be deleted, got err=%v", err)
	}
}

func TestBuildAgentKubeAPICiliumPolicyAndMainCNPDeferral(t *testing.T) {
	cfg := &platform.Config{}
	net := v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowAll}
	labels := map[string]string{naming.LabelManagedBy: naming.ManagedBy, naming.LabelWorkspace: "team-a"}

	// When deferred to agent policy, namespace-network-egress omits blanket kube-apiserver 443/6443 egressDeny.
	cnpDeferred := buildCiliumNetworkPolicyWithProfiles(net, cfg, "team-a", labels, "team-a", nil, nil, true)
	denyRules, _, _ := unstructured.NestedSlice(cnpDeferred.Object, "spec", "egressDeny")
	for _, raw := range denyRules {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		ents, _, _ := unstructured.NestedSlice(m, "toEntities")
		if len(ents) == 1 && ents[0] == entityKubeAPIServer {
			t.Fatalf("expected main CNP to defer blanket kube-apiserver egressDeny when agent policy is active")
		}
	}

	agentCNP := buildAgentKubeAPICiliumPolicy("team-a", labels)
	specs, found, err := unstructured.NestedSlice(agentCNP.Object, "specs")
	if err != nil || !found || len(specs) != 2 {
		t.Fatalf("expected 2 specs in agent kube-apiserver CNP, got found=%v len=%d err=%v", found, len(specs), err)
	}
}

func TestTemplateMergeAgentAccess(t *testing.T) {
	merged := template.Merge(v1.WorkspaceSpec{}, &v1.WorkspaceTemplateDefaults{
		AgentAccess: &v1.WorkspaceAgentAccessSpec{Mode: v1.AgentAccessModeReadOnly},
	})
	if merged.AgentAccess == nil || merged.AgentAccess.Mode != v1.AgentAccessModeReadOnly {
		t.Fatalf("expected inherited agentAccess.mode=ReadOnly, got %+v", merged.AgentAccess)
	}

	explicit := template.Merge(v1.WorkspaceSpec{
		AgentAccess: &v1.WorkspaceAgentAccessSpec{Mode: v1.AgentAccessModeDisabled},
	}, &v1.WorkspaceTemplateDefaults{
		AgentAccess: &v1.WorkspaceAgentAccessSpec{Mode: v1.AgentAccessModeRunner},
	})
	if explicit.AgentAccess == nil || explicit.AgentAccess.Mode != v1.AgentAccessModeDisabled {
		t.Fatalf("expected explicit Disabled to override template Runner, got %+v", explicit.AgentAccess)
	}
}
