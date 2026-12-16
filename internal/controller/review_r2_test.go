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
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestReviewR2_CleanupRetainedNamespacePreservesStrippedAnnotations(t *testing.T) {
	s := newControllerTestScheme(t)
	ctx := context.Background()
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-keep-anns",
			Labels: map[string]string{
				naming.LabelManagedBy: naming.ManagedBy,
				naming.LabelWorkspace: "team-keep-anns",
				"user.example.com/ok": "yes",
			},
			Annotations: map[string]string{
				naming.AnnotationAdopted:    valueTrue,
				"argocd.argoproj.io/sync":   "keep-me",
				"cilium.io/proxy-keepalive": "keep-me-too",
			},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(ns).Build()
	r := &WorkspaceReconciler{Client: cl, APIReader: cl, Scheme: s}

	// Simulate the StripNamespaceCacheTransform-stripped copy returned by the informer cache.
	strippedObj, err := StripNamespaceCacheTransform()(ns.DeepCopy())
	if err != nil {
		t.Fatalf("StripNamespaceCacheTransform: %v", err)
	}
	stripped := strippedObj.(*corev1.Namespace)
	if len(stripped.Annotations) != 1 {
		t.Fatalf("expected stripped cache copy to keep only workspace annotation, got %v", stripped.Annotations)
	}

	if err := r.cleanupRetainedNamespace(ctx, stripped, false); err != nil {
		t.Fatalf("cleanupRetainedNamespace: %v", err)
	}
	got := &corev1.Namespace{}
	if err := cl.Get(ctx, types.NamespacedName{Name: ns.Name}, got); err != nil {
		t.Fatalf("get namespace: %v", err)
	}
	if got.Annotations["argocd.argoproj.io/sync"] != "keep-me" || got.Annotations["cilium.io/proxy-keepalive"] != "keep-me-too" {
		t.Fatalf("unrelated server-side Namespace annotations were wiped: %v", got.Annotations)
	}
	if _, stillSet := got.Annotations[naming.AnnotationAdopted]; stillSet {
		t.Fatalf("expected %s removed, got %v", naming.AnnotationAdopted, got.Annotations)
	}
	if got.Labels["user.example.com/ok"] != "yes" || got.Labels[naming.LabelWorkspace] != "" {
		t.Fatalf("unexpected labels after cleanup: %v", got.Labels)
	}
}

func TestReviewR2_CoreWorkspaceDisabledRejectsConflictAndSkipsWorkspaceMutations(t *testing.T) {
	s := newControllerTestScheme(t)
	ctx := context.Background()
	otherNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "victim-ns",
			Labels: map[string]string{naming.LabelWorkspace: "other-ws"},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "attacker-ws"},
		Spec:       v1.WorkspaceSpec{Namespace: "victim-ns"},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&v1.Workspace{}).WithObjects(otherNS, ws).Build()
	r := &WorkspaceReconciler{
		Client:                cl,
		APIReader:             cl,
		Scheme:                s,
		CoreWorkspaceDisabled: true,
		NetworkDisabled:       true,
		QueueDisabled:         true,
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "attacker-ws"}}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	got := &v1.Workspace{}
	if err := cl.Get(ctx, types.NamespacedName{Name: "attacker-ws"}, got); err != nil {
		t.Fatal(err)
	}
	if len(got.Finalizers) != 0 {
		t.Fatalf("CoreWorkspaceDisabled must not attach finalizer onto Workspace, got %v", got.Finalizers)
	}
	if conditionReason(got.Status.Conditions, v1.ConditionReady) != reasonNamespaceConflict {
		t.Fatalf("expected NamespaceConflict for other-tenant namespace, got conditions=%+v", got.Status.Conditions)
	}
}

func TestReviewR2_RegistryCleanupGuardsOwnershipAndRecreatesMismatchedSecretType(t *testing.T) {
	s := newControllerTestScheme(t)
	ctx := context.Background()

	// Cross-tenant namespace must NOT be touched by cleanupRegistryResources.
	victimNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "victim-ns",
			Labels: map[string]string{naming.LabelWorkspace: "victim-ws"},
		},
	}
	victimSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "workspace-registry-pull",
			Namespace: "victim-ns",
			Labels: map[string]string{
				naming.LabelManagedBy: naming.ManagedBy,
				naming.LabelWorkspace: "victim-ws",
			},
		},
		Type: corev1.SecretTypeDockerConfigJson,
	}
	sharedSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "shared-mirror",
			Namespace: "team-a",
			Labels: map[string]string{
				naming.LabelManagedBy:      naming.ManagedBy,
				naming.LabelSharedResource: valueTrue,
				naming.LabelWorkspace:      "team-a",
			},
		},
	}
	if isManagedRegistryPullSecret(sharedSec, "team-a", "shared-mirror", false) {
		t.Fatal("shared Secret must never be classified as a managed registry pull Secret")
	}

	driftedSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "workspace-registry-pull",
			Namespace: "team-a",
			Labels: map[string]string{
				naming.LabelManagedBy: naming.ManagedBy,
				naming.LabelWorkspace: "team-a",
			},
		},
		Type: corev1.SecretTypeOpaque,
	}

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(victimNS, victimSec, driftedSec).Build()
	rec := &WorkspaceRegistryReconciler{Client: cl, APIReader: cl, PullSecretName: "workspace-registry-pull"}
	attackerWS := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "attacker-ws"}}
	if err := rec.cleanupRegistryResources(ctx, attackerWS, "victim-ns"); err != nil {
		t.Fatalf("cleanupRegistryResources: %v", err)
	}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "victim-ns", Name: "workspace-registry-pull"}, &corev1.Secret{}); err != nil {
		t.Fatalf("expected victim pull Secret untouched, got err=%v", err)
	}

	// Secret with drifted Type=Opaque must be deleted & recreated as dockerconfigjson.
	dockerCfg := []byte(`{"auths":{"harbor.local":{"username":"robot$a","password":"pw"}}}`)
	if err := syncManagedPullSecret(ctx, cl, cl, "team-a", "team-a", "workspace-registry-pull", false,
		map[string]string{naming.LabelManagedBy: naming.ManagedBy, naming.LabelWorkspace: "team-a"},
		nil, dockerCfg); err != nil {
		t.Fatalf("syncManagedPullSecret recreate: %v", err)
	}
	gotSec := &corev1.Secret{}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "team-a", Name: "workspace-registry-pull"}, gotSec); err != nil {
		t.Fatal(err)
	}
	if gotSec.Type != corev1.SecretTypeDockerConfigJson || !pullSecretPayloadValid(gotSec, "harbor.local", "robot$a") {
		t.Fatalf("expected recreated valid dockerconfigjson secret, got type=%s data=%s", gotSec.Type, string(gotSec.Data[corev1.DockerConfigJsonKey]))
	}
	if pullSecretPayloadValid(gotSec, "harbor.local", "robot$wrong") {
		t.Fatal("pullSecretPayloadValid must reject wrong robot username")
	}
}

func TestReviewR2_CrossNamespaceTier2SARevokeAndFreezeBlocked(t *testing.T) {
	s := newControllerTestScheme(t)
	ctx := context.Background()
	victimSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wsa-victim-alice",
			Namespace: naming.AccountsNamespace,
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelAccessNamespace: "team-victim",
				naming.LabelWorkspace:       "team-victim",
			},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(victimSA).Build()
	subs := []rbacv1.Subject{{
		Kind:      rbacv1.ServiceAccountKind,
		Name:      victimSA.Name,
		Namespace: naming.AccountsNamespace,
	}}
	revokeExpiredTier2ServiceAccounts(ctx, cl, cl, naming.AccountsNamespace, "team-attacker", "team-attacker", subs)
	got := &corev1.ServiceAccount{}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: victimSA.Name}, got); err != nil {
		t.Fatalf("cross-tenant revokeExpiredTier2ServiceAccounts must not delete victim SA: %v", err)
	}
	r := &WorkspaceReconciler{Client: cl, AccountsNamespace: naming.AccountsNamespace}
	r.setTier2ServiceAccountsFrozen(ctx, "team-attacker", "team-attacker", subs, true)
	if err := cl.Get(ctx, types.NamespacedName{Namespace: naming.AccountsNamespace, Name: victimSA.Name}, got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[naming.AnnotationAccessFrozen] == valueTrue {
		t.Fatal("cross-tenant setTier2ServiceAccountsFrozen must not freeze victim SA")
	}
}

func TestReviewR2_AdoptedWorkspaceStillProvisionsCSIMaskConfigMap(t *testing.T) {
	s := newControllerTestScheme(t)
	ctx := context.Background()
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			"config.yaml": `
storage:
  csiConfigMasks:
    - provisioner: csi.juicefs.com
      configMapName: workspace-jfs-mask
      maskFileName: empty
      mountSubPath: .config
`,
		},
	}
	existingNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "legacy-ns"}}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "legacy-ws"},
		Spec: v1.WorkspaceSpec{
			Namespace:              "legacy-ns",
			AdoptExistingNamespace: true,
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&v1.Workspace{}).WithObjects(cfgCM, existingNS, ws).Build()
	r := &WorkspaceReconciler{
		Client:          cl,
		APIReader:       cl,
		Scheme:          s,
		Config:          &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace},
		NetworkDisabled: true,
		QuotaDisabled:   true,
		QueueDisabled:   true,
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "legacy-ws"}}); err != nil {
		t.Fatalf("Reconcile adopted workspace: %v", err)
	}
	maskCM := &corev1.ConfigMap{}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "legacy-ns", Name: "workspace-jfs-mask"}, maskCM); apierrors.IsNotFound(err) {
		t.Fatal("expected CSI mask ConfigMap provisioned in adopted Workspace even when syncSharedResources defaults to false")
	} else if err != nil {
		t.Fatal(err)
	}
}

func TestReviewR2_NetworkPolicySlashZeroAndCiliumNestedPortScoped(t *testing.T) {
	cfg, err := platform.Parse([]byte(`
network:
  intranetCIDRs:
    - cidr: 10.0.0.0/8
  egressProfiles:
    broad:
      cidrs: ["10.0.0.0/16"]
      ports: [443]
    narrow:
      cidrs: ["10.0.1.0/24"]
      ports: [8080]
`))
	if err != nil {
		t.Fatalf("platform.Parse: %v", err)
	}
	// 1. Native NetworkPolicy AllowAll with 0.0.0.0/0 deny omits invalid 0.0.0.0/0 IPBlock and emits profile CIDRs.
	profiles := resolveEgressProfiles(v1.WorkspaceNetworkSpec{
		EgressMode:      v1.EgressModeAllowAll,
		EgressDenyCIDRs: []string{"0.0.0.0/0"},
		EgressProfiles:  []string{"broad", "narrow"},
	}, cfg.Network.EgressProfiles)
	np := buildNetworkPolicy(profiles.Network, cfg, "team-net", nil, "team-net", false, profiles.PortlessProfileCIDRs...)
	for _, r := range np.Spec.Egress {
		for _, peer := range r.To {
			if peer.IPBlock != nil && peer.IPBlock.CIDR == "0.0.0.0/0" {
				t.Fatalf("expected 0.0.0.0/0 IPBlock omitted when 0.0.0.0/0 is denied, got %+v", peer.IPBlock)
			}
		}
	}

	// 2. Cilium nested port-scoped targets union ports and carve sub-prefix exception on outer complement.
	cnp := buildCiliumNetworkPolicyWithProfiles(
		profiles.Network, cfg, "team-net", nil, "team-net", profiles.PortlessProfileCIDRs, profiles.PortScoped,
	)
	egressDeny, _, _ := unstructured.NestedSlice(cnp.Object, "spec", "egressDeny")
	foundOuterWithExcept := false
	foundInnerWithUnion := false
	for _, rawRule := range egressDeny {
		rule, _ := rawRule.(map[string]any)
		cidrSet, _ := rule["toCIDRSet"].([]any)
		if len(cidrSet) != 1 {
			continue
		}
		entry, _ := cidrSet[0].(map[string]any)
		switch entry["cidr"] {
		case "10.0.0.0/16":
			ex, _ := entry["except"].([]any)
			for _, x := range ex {
				if x == "10.0.1.0/24" {
					foundOuterWithExcept = true
				}
			}
		case "10.0.1.0/24":
			// Complement of {443, 8080} must NOT deny port 443 or 8080.
			toPorts, _ := rule["toPorts"].([]any)
			if len(toPorts) == 1 {
				pm, _ := toPorts[0].(map[string]any)
				ports, _ := pm["ports"].([]any)
				denies443 := false
				denies8080 := false
				for _, rp := range ports {
					p, _ := rp.(map[string]any)
					if p["protocol"] == "TCP" && p["port"] == "443" {
						denies443 = true
					}
					if p["protocol"] == "TCP" && p["port"] == "8080" {
						denies8080 = true
					}
				}
				if !denies443 && !denies8080 {
					foundInnerWithUnion = true
				}
			}
		}
	}
	if !foundOuterWithExcept {
		t.Fatalf("expected outer 10.0.0.0/16 complement deny to except nested 10.0.1.0/24, egressDeny=%+v", egressDeny)
	}
	if !foundInnerWithUnion {
		t.Fatalf("expected inner 10.0.1.0/24 complement deny to preserve unioned ports {443, 8080}, egressDeny=%+v", egressDeny)
	}
	_ = time.Second
}

func TestWorkspaceReconcilerTerminatingNamespaceWaitsCleanly(t *testing.T) {
	ctx := context.Background()
	scheme := newControllerTestScheme(t)

	now := metav1.Now()
	terminatingNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "recreate-ws",
			DeletionTimestamp: &now,
			Finalizers:        []string{"kubernetes"},
			Labels: map[string]string{
				naming.LabelWorkspace: "recreate-ws",
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "recreate-ws",
			Finalizers: []string{naming.FinalizerWorkspace},
		},
		Spec: v1.WorkspaceSpec{
			DeletionPolicy: v1.DeletionDelete,
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1.Workspace{}).
		WithObjects(terminatingNS, ws).
		Build()

	r := &WorkspaceReconciler{
		Client:    c,
		APIReader: c,
		Scheme:    scheme,
	}
	res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: ws.Name}})
	if err != nil {
		t.Fatalf("expected nil error when waiting on terminating namespace, got %v", err)
	}
	if res.RequeueAfter <= 0 {
		t.Fatalf("expected positive RequeueAfter while namespace is terminating, got %+v", res)
	}

	var got v1.Workspace
	if err := c.Get(ctx, types.NamespacedName{Name: ws.Name}, &got); err != nil {
		t.Fatalf("get workspace: %v", err)
	}
	if got.Status.Phase != phasePending {
		t.Fatalf("Phase = %q, want %q", got.Status.Phase, phasePending)
	}
	if conditionReason(got.Status.Conditions, v1.ConditionNamespace) != "NamespaceTerminating" {
		t.Fatalf("expected NamespaceReady reason=NamespaceTerminating, got conditions=%+v", got.Status.Conditions)
	}
	if conditionReason(got.Status.Conditions, v1.ConditionReady) != "NamespaceTerminating" {
		t.Fatalf("expected Ready reason=NamespaceTerminating, got conditions=%+v", got.Status.Conditions)
	}
}
