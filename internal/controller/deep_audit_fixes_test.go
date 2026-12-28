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
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/harbor"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestDeepAudit_H01_H10c_M05_AdoptedPSARetentionAndFrozenAndEgressDigest(t *testing.T) {
	cfg, err := platform.Parse(nil)
	if err != nil {
		t.Fatalf("platform.Parse: %v", err)
	}
	r := &WorkspaceReconciler{}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-adopted"},
		Spec: v1.WorkspaceSpec{
			AdoptExistingNamespace: true,
		},
	}

	// Pass 1: Pre-existing Namespace declares warn=restricted, lacks enforce & audit.
	preNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-adopted",
			Labels: map[string]string{
				"pod-security.kubernetes.io/warn": "restricted",
			},
		},
	}
	labels1, anns1 := r.buildWorkspaceNamespaceMeta(ws, cfg, true, false, false, preNS)
	if labels1["pod-security.kubernetes.io/enforce"] != platform.PodSecurityBaseline {
		t.Fatalf("H-01: pass 1 expected enforce=baseline, got %v", labels1)
	}
	if labels1["pod-security.kubernetes.io/audit"] != platform.PodSecurityBaseline {
		t.Fatalf("H-01: pass 1 expected audit=baseline, got %v", labels1)
	}
	if _, exists := labels1["pod-security.kubernetes.io/warn"]; exists {
		t.Fatalf("H-01: pass 1 must not claim pre-existing warn label, got %v", labels1)
	}
	wantProjected := "pod-security.kubernetes.io/audit,pod-security.kubernetes.io/enforce"
	if anns1[annotationProjectedPodSecurity] != wantProjected {
		t.Fatalf("H-01: pass 1 projected-pod-security = %q, want %s", anns1[annotationProjectedPodSecurity], wantProjected)
	}

	// Pass 2: Simulate subsequent Workspace spec update after SSA applied pass 1.
	// enforce and audit are now present on the Namespace; controller MUST still emit them!
	afterPass1NS := preNS.DeepCopy()
	afterPass1NS.Labels["pod-security.kubernetes.io/enforce"] = platform.PodSecurityBaseline
	afterPass1NS.Labels["pod-security.kubernetes.io/audit"] = platform.PodSecurityBaseline
	afterPass1NS.Annotations = map[string]string{
		annotationProjectedPodSecurity: anns1[annotationProjectedPodSecurity],
	}
	labels2, anns2 := r.buildWorkspaceNamespaceMeta(ws, cfg, true, false, true, afterPass1NS)
	if labels2["pod-security.kubernetes.io/enforce"] != platform.PodSecurityBaseline ||
		labels2["pod-security.kubernetes.io/audit"] != platform.PodSecurityBaseline {
		t.Fatalf("H-01: pass 2 stripped operator-projected PSA labels: %v", labels2)
	}
	if _, exists := labels2["pod-security.kubernetes.io/warn"]; exists {
		t.Fatalf("H-01: pass 2 unexpectedly claimed pre-existing warn label: %v", labels2)
	}
	if anns2[annotationProjectedPodSecurity] != wantProjected {
		t.Fatalf("H-01: pass 2 projected-pod-security = %q, want %s", anns2[annotationProjectedPodSecurity], wantProjected)
	}
	// H-10c: frozen=true must project workspace.scclabs.dev/access-frozen=true onto Namespace.
	if anns2[naming.AnnotationAccessFrozen] != valueTrue {
		t.Fatalf("H-10c: expected %s=true on frozen Workspace Namespace, got %v", naming.AnnotationAccessFrozen, anns2)
	}

	// M-05: Toggling spec.network.egressMode or access-frozen must invalidate namespace stage digest.
	wsAllow := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-egress"},
		Spec: v1.WorkspaceSpec{
			Network: &v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowlist},
		},
	}
	wsDeny := wsAllow.DeepCopy()
	wsDeny.Spec.Network.EgressMode = v1.EgressModeDenyAll
	dAllow := computeWorkspaceStageDigests(wsAllow, cfg, "cat", false, false)
	dDeny := computeWorkspaceStageDigests(wsDeny, cfg, "cat", false, false)
	if dAllow.namespace == dDeny.namespace {
		t.Fatal("M-05: expected namespace stage digest to change when spec.network.egressMode changes")
	}
	dFrozen := computeWorkspaceStageDigests(wsAllow, cfg, "cat", false, true)
	if dAllow.namespace == dFrozen.namespace {
		t.Fatal("H-10c: expected namespace stage digest to change when access-frozen toggles")
	}
}

func TestDeepAudit_H12_UnstructuredStatuslessSpecAndPolicyForSelfHeal(t *testing.T) {
	pred := unstructuredManagedChildWatchPredicate()
	oldObj := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "k8s.cni.cncf.io/v1beta1",
			"kind":       "MultiNetworkPolicy",
			"metadata": map[string]any{
				"name":        "ws-roce",
				"namespace":   "team-a",
				"generation":  int64(1),
				"labels":      map[string]any{naming.LabelManagedBy: naming.ManagedBy},
				"annotations": map[string]any{"k8s.v1.cni.cncf.io/policy-for": "kube-system/roce-net"},
			},
			"spec": map[string]any{"policyTypes": []any{"Ingress"}},
		},
	}

	// Same generation, mutated spec (status-less CRD) -> MUST trigger Update.
	specTampered := oldObj.DeepCopy()
	specTampered.Object["spec"] = map[string]any{"policyTypes": []any{"Ingress", "Egress"}}
	if !pred.Update(event.UpdateEvent{ObjectOld: oldObj, ObjectNew: specTampered}) {
		t.Fatal("H-12: expected unstructuredManagedChildWatchPredicate to detect spec change at same generation")
	}

	// Same generation, mutated policy-for annotation -> MUST trigger Update.
	annTampered := oldObj.DeepCopy()
	annTampered.SetAnnotations(map[string]string{"k8s.v1.cni.cncf.io/policy-for": "evil/net"})
	if !pred.Update(event.UpdateEvent{ObjectOld: oldObj, ObjectNew: annTampered}) {
		t.Fatal("H-12: expected unstructuredManagedChildWatchPredicate to detect policy-for annotation tamper")
	}

	// Cohort status-less ResourceFlavor spec tamper at same generation -> MUST trigger self-heal.
	rfOld := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "ResourceFlavor",
			"metadata": map[string]any{
				"name":       "h800",
				"generation": int64(1),
				"labels":     map[string]any{naming.LabelManagedBy: naming.ManagedBy},
			},
			"spec": map[string]any{"nodeLabels": map[string]any{"gpu": "h800"}},
		},
	}
	rfNew := rfOld.DeepCopy()
	rfNew.Object["spec"] = map[string]any{"nodeLabels": map[string]any{"gpu": "tampered"}}
	cohortPred := managedKueueSelfHealPredicate()
	if !cohortPred.Update(event.UpdateEvent{ObjectOld: rfOld, ObjectNew: rfNew}) {
		t.Fatal("H-12: expected managedKueueSelfHeal to detect ResourceFlavor spec tamper at same generation")
	}
}

func TestDeepAudit_H13a_ConflictingWorkspaceDoesNotWipeOtherNamespaceMetrics(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = v1.AddToScheme(scheme)

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "shared-ns",
			Labels: map[string]string{naming.LabelWorkspace: "owner-ws"},
		},
	}
	fc := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ns).Build()
	r := &WorkspaceReconciler{Client: fc}

	if r.shouldDeleteNamespaceMetrics(context.Background(), "conflict-ws", "shared-ns", "") {
		t.Fatal("H-13a: conflicting Workspace must NOT delete metrics for Namespace owned by owner-ws")
	}

	if !r.shouldDeleteNamespaceMetrics(context.Background(), "owner-ws", "shared-ns", "shared-ns") {
		t.Fatal("H-13a: owning Workspace should delete metrics for its own Namespace")
	}
}

func TestDeepAudit_M06_HarborRobotTTLRecoveredAcrossRestart(t *testing.T) {
	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = v1.AddToScheme(scheme)

	// Operator configured for 90d robotTTL (20% threshold = 18d), but Harbor server
	// capped actual robot TTL to 10 days (20% threshold = 2d).
	// After a restart at 6 days remaining (4 days after creation), 6d <= 18d (configured)
	// but 6d > 2d (actual Harbor TTL), so recovering actual TTL via GetRobot must NOT rotate!
	robotName := "robot$ws-team-ttl-a"
	payload, err := harbor.DockerConfigJSON("harbor.example.com", robotName, "secret-val")
	if err != nil {
		t.Fatal(err)
	}
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.DefaultRegistryPullSecretName,
			Namespace: "team-ttl",
			Labels: map[string]string{
				naming.LabelManagedBy:      naming.ManagedBy,
				naming.LabelWorkspace:      "team-ttl",
				naming.LabelPlatformSecret: valueTrue,
			},
		},
		Type: corev1.SecretTypeDockerConfigJson,
		Data: map[string][]byte{corev1.DockerConfigJsonKey: payload},
	}
	fc := fake.NewClientBuilder().WithScheme(scheme).WithObjects(sec).Build()

	createdAt := now.Add(-4 * 24 * time.Hour)
	expiresAt := now.Add(6 * 24 * time.Hour) // 10d actual TTL
	fakeHarbor := &fakeHarborProvider{
		cfg: harbor.Config{
			URL:                 "https://harbor.example.com",
			RobotTTL:            90 * 24 * time.Hour,
			RotationThreshold:   0.2,
			RotationGracePeriod: 10 * time.Minute,
			PullSecretName:      naming.DefaultRegistryPullSecretName,
		},
		robots: map[int64]*harbor.RobotAccount{
			42: {
				ID:           42,
				Name:         robotName,
				Duration:     10,
				CreationTime: createdAt,
				ExpiresAt:    expiresAt,
			},
		},
	}

	r := &WorkspaceRegistryReconciler{
		Client: fc,
		Harbor: fakeHarbor,
		Now:    func() time.Time { return now },
	}
	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-ttl"}}
	prev := &v1.WorkspaceRegistryStatus{
		ActiveRobotID:        42,
		ActiveRobotName:      robotName,
		ActiveRobotSlot:      "a",
		ActiveRobotExpiresAt: &metav1.Time{Time: expiresAt},
	}
	res, err := r.reconcilePullSecretAndRobots(
		context.Background(), ws, prev, "team-ttl", "team-ttl",
		naming.DefaultRegistryPullSecretName, "ws-team-ttl",
		sec.Labels, nil, false,
	)
	if err != nil {
		t.Fatalf("reconcilePullSecretAndRobots: %v", err)
	}
	if res.rotated {
		t.Fatal("M-06: expected post-restart reconcile to recover 10d Harbor TTL and skip premature rotation")
	}
	if got := r.getObservedRobotTTL("team-ttl", 42); got != 10*24*time.Hour {
		t.Fatalf("M-06: observedRobotTTL = %s, want 240h0m0s", got)
	}
}

func TestDeepAudit_M07_NativeNetworkPolicyAllowsConfiguredIngressEgress(t *testing.T) {
	cfg, err := platform.Parse([]byte(`
ingress:
  domain: apps.example.com
  port: 8443
  namespace: ingress-nginx
  cidrs:
    - 10.99.0.0/24
`))
	if err != nil {
		t.Fatalf("platform.Parse: %v", err)
	}
	np := buildNetworkPolicy(
		v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowlist},
		cfg, "team-np", map[string]string{naming.LabelManagedBy: naming.ManagedBy}, "team-np", false,
	)
	var foundNS, foundCIDR bool
	for _, rule := range np.Spec.Egress {
		portMatch := false
		for _, p := range rule.Ports {
			if p.Port != nil && p.Port.IntVal == 8443 {
				portMatch = true
			}
		}
		if !portMatch {
			continue
		}
		for _, peer := range rule.To {
			if peer.NamespaceSelector != nil && peer.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] == "ingress-nginx" {
				foundNS = true
			}
			if peer.IPBlock != nil && peer.IPBlock.CIDR == "10.99.0.0/24" {
				foundCIDR = true
			}
		}
	}
	if !foundNS || !foundCIDR {
		t.Fatalf("M-07: expected native NetworkPolicy egress rule to include ingress namespace (%v) and CIDR (%v) on port 8443", foundNS, foundCIDR)
	}
}
