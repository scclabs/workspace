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
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	jsonpatch "github.com/evanphx/json-patch/v5"
	admissionv1 "k8s.io/api/admission/v1"
	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/metrics"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/internal/resourcepool"
	"github.com/scclabs/workspace/internal/webhook"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func applyAdmissionPatchesJSON(origRaw []byte, resp admission.Response) []byte {
	Expect(resp.Allowed).To(BeTrue(), "expected webhook Allowed, got %+v", resp.Result)
	if len(resp.Patches) == 0 {
		return origRaw
	}
	patchBytes, err := json.Marshal(resp.Patches)
	Expect(err).NotTo(HaveOccurred())
	patch, err := jsonpatch.DecodePatch(patchBytes)
	Expect(err).NotTo(HaveOccurred())
	mutated, err := patch.Apply(origRaw)
	Expect(err).NotTo(HaveOccurred())
	return mutated
}

// Gate 17: Live kube-apiserver chained Webhook -> ValidatingAdmissionPolicy tests.
var _ = Describe("Chained Webhook to VAP Consistency (Gate 17)", Ordered, func() {
	const (
		chainNS       = "vap-chain-amd"
		chainTplName  = "vap-chain-tpl"
		chainWSName   = "vap-chain-ws"
		tier1SAUser   = "system:serviceaccount:workspace-managers:wsm-chain-ops"
		tenantUser    = "chain-tenant@example.com"
		amdRuntimeCls = "amd-rocm"
	)

	var (
		appliedVAPs []*unstructured.Unstructured
		tier1Cli    client.Client
		tenantCli   client.Client
	)

	BeforeAll(func() {
		// Render VAPs with webhook.enabled=true + identity.enabled=true + custom AMD/Ascend config.
		appliedVAPs = renderChartVAPsForRelease("chainvap",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
			"--set", "identity.enabled=true",
			"--set", "kueue.enabled=false",
			"--set", "platform.config.gpu.resourceNames[0]=amd.com/gpu",
			"--set", "platform.config.gpu.resourceNames[1]=huawei.com/Ascend910",
		)
		for _, u := range appliedVAPs {
			uCopy := u.DeepCopy()
			err := k8sClient.Create(ctx, uCopy)
			if apierrors.IsAlreadyExists(err) {
				existing := &unstructured.Unstructured{}
				existing.SetGroupVersionKind(uCopy.GroupVersionKind())
				Expect(k8sClient.Get(ctx, client.ObjectKey{Name: uCopy.GetName()}, existing)).To(Succeed())
				uCopy.SetResourceVersion(existing.GetResourceVersion())
				Expect(k8sClient.Update(ctx, uCopy)).To(Succeed())
			} else {
				Expect(err).NotTo(HaveOccurred())
			}
		}

		// Create tenant namespace governed by security-policy=enforce & webhook-mutate=true.
		Expect(k8sClient.Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: chainNS,
				Labels: map[string]string{
					naming.LabelWorkspace:          chainNS,
					naming.LabelSecurityPolicy:     naming.SecurityPolicyEnforce,
					naming.LabelWebhookMutate:      "true",
					naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
				},
			},
		})).To(Succeed())

		// Create WorkspaceTemplate owned by Tier 0.
		Expect(k8sClient.Create(ctx, &v1.WorkspaceTemplate{
			ObjectMeta: metav1.ObjectMeta{Name: chainTplName},
			Spec: v1.WorkspaceTemplateSpec{
				Defaults: v1.WorkspaceTemplateDefaults{
					Quota:   &v1.WorkspaceQuota{MaxPods: 32},
					Network: &v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowAll},
				},
			},
		})).To(Succeed())

		// Grant RBAC (non-system:masters) so Tier 1 and Tenant requests pass RBAC
		// and are evaluated live by kube-apiserver ValidatingAdmissionPolicies.
		chainTier1Role := &rbacv1.ClusterRole{
			ObjectMeta: metav1.ObjectMeta{Name: "vap-chain-tier1-writers"},
			Rules: []rbacv1.PolicyRule{
				{APIGroups: []string{"workspace.scclabs.dev"}, Resources: []string{"workspaces"}, Verbs: []string{"get", "create", "update"}},
				{APIGroups: []string{"rbac.authorization.k8s.io"}, Resources: []string{"rolebindings"}, Verbs: []string{"get", "create", "update"}},
				{APIGroups: []string{"rbac.authorization.k8s.io"}, Resources: []string{"clusterroles"}, ResourceNames: []string{"workspace-view"}, Verbs: []string{"bind"}},
			},
		}
		chainTier1CRB := &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "vap-chain-tier1-writers"},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: chainTier1Role.Name},
			Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "Group", Name: "vap-chain-tier1-writers"}},
		}
		Expect(k8sClient.Create(ctx, chainTier1Role)).To(Succeed())
		Expect(k8sClient.Create(ctx, chainTier1CRB)).To(Succeed())

		chainTenantRole := &rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: "vap-chain-tenant-pods", Namespace: chainNS},
			Rules: []rbacv1.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: []string{"get", "create"}},
			},
		}
		chainTenantRB := &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "vap-chain-tenant-pods", Namespace: chainNS},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: chainTenantRole.Name},
			Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "User", Name: tenantUser}},
		}
		Expect(k8sClient.Create(ctx, chainTenantRole)).To(Succeed())
		Expect(k8sClient.Create(ctx, chainTenantRB)).To(Succeed())

		tier1Cli = clientAsUserWithGroups(tier1SAUser, []string{"vap-chain-tier1-writers", "system:serviceaccounts", "system:authenticated"})
		tenantCli = clientAsUserWithGroups(tenantUser, []string{"system:authenticated"})

		// Wait until kube-apiserver has loaded chainvap's adopt-scope-policy AND unloaded
		// any stale adopt-scope-policy from earlier Ordered Describe suites (e.g. vaptest).
		Eventually(func() bool {
			probe := &v1.Workspace{
				ObjectMeta: metav1.ObjectMeta{
					Name: "vap-chain-probe",
					Annotations: map[string]string{
						naming.AnnotationTemplateApplied: "forged",
					},
				},
			}
			err := tier1Cli.Create(ctx, probe, client.DryRunAll)
			if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), "chainvap-workspace-adopt-scope-policy") {
				return false
			}
			shardProbe := &v1.Workspace{
				ObjectMeta: metav1.ObjectMeta{
					Name:   "vap-chain-shard-probe",
					Labels: map[string]string{naming.LabelShard: "0"},
				},
			}
			return tier1Cli.Create(ctx, shardProbe, client.DryRunAll) == nil
		}, 15*time.Second, 200*time.Millisecond).Should(BeTrue())
	})

	AfterAll(func() {
		_ = k8sClient.Delete(ctx, &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: chainWSName}})
		_ = k8sClient.Delete(ctx, &v1.WorkspaceTemplate{ObjectMeta: metav1.ObjectMeta{Name: chainTplName}})
		_ = k8sClient.Delete(ctx, &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "vap-chain-tier1-writers"}})
		_ = k8sClient.Delete(ctx, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "vap-chain-tier1-writers"}})
		_ = k8sClient.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: chainNS}})
		for _, u := range slices.Backward(appliedVAPs) {
			_ = k8sClient.Delete(ctx, u)
		}
	})

	It("BUG-02 + SEC-17: Tier 1 WorkspaceMutator output with templateRef passes adopt-scope-policy and blocks shard tamper", func() {
		mutator := &webhook.WorkspaceMutator{
			Client:     k8sClient,
			ShardCount: 4,
		}
		origWS := &v1.Workspace{
			TypeMeta:   metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: "Workspace"},
			ObjectMeta: metav1.ObjectMeta{Name: chainWSName},
			Spec: v1.WorkspaceSpec{
				TemplateRef: &v1.WorkspaceTemplateRef{Name: chainTplName},
			},
		}
		origRaw, err := json.Marshal(origWS)
		Expect(err).NotTo(HaveOccurred())

		resp := mutator.Handle(ctx, admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				UserInfo:  authnv1.UserInfo{Username: tier1SAUser},
				Object:    runtime.RawExtension{Raw: origRaw},
			},
		})
		mutatedRaw := applyAdmissionPatchesJSON(origRaw, resp)

		var mutatedWS v1.Workspace
		Expect(json.Unmarshal(mutatedRaw, &mutatedWS)).To(Succeed())
		Expect(mutatedWS.Spec.Quota).NotTo(BeNil())
		Expect(mutatedWS.Spec.Quota.MaxPods).To(Equal(int32(32)))
		Expect(mutatedWS.Annotations[naming.AnnotationTemplateApplied]).To(BeEmpty(),
			"BUG-02: WorkspaceMutator must not stamp workspace.scclabs.dev/template-applied")

		// Feed the real post-mutation Workspace into live kube-apiserver VAP (adopt-scope-policy) as Tier 1!
		// Note: Tier 1 CREATE omits shard label; WorkspaceMutator stamps the deterministic shard label.
		// Simulate API server flow where adopt-scope-policy inspects post-mutation Workspace.
		// Strip shard label only if VAP forbids non-admin setting shard on CREATE (Wait: verify whether
		// WorkspaceMutator + adopt-scope-policy accepts deterministic shard or if shard is stamped!).
		Expect(tier1Cli.Create(ctx, &mutatedWS)).To(Succeed())

		// SEC-17: Tier 1 UPDATE attempting to tamper workspace.scclabs.dev/shard MUST be rejected by adopt-scope-policy!
		// Retry on 409 Conflict while the background WorkspaceReconciler concurrently adds finalizers/status.
		Eventually(func(g Gomega) {
			var live v1.Workspace
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: chainWSName}, &live)).To(Succeed())
			tampered := live.DeepCopy()
			if tampered.Labels == nil {
				tampered.Labels = map[string]string{}
			}
			tampered.Labels[naming.LabelShard] = "999"
			updateErr := tier1Cli.Update(ctx, tampered)
			g.Expect(updateErr).To(Satisfy(apierrors.IsForbidden), "SEC-17: Tier 1 must be forbidden from mutating workspace.scclabs.dev/shard")
			g.Expect(updateErr.Error()).To(ContainSubstring("workspace.scclabs.dev/shard"))
		}, 10*time.Second, 100*time.Millisecond).Should(Succeed())
	})

	It("BUG-03 + SEC-03: AMD/Ascend 0-GPU PodMutator output passes tenant-policy VAP while forged values are denied", func() {
		amdCfgCM := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: configNamespace},
			Data: map[string]string{
				platform.ConfigKey: "gpu:\n  resourceNames:\n    - amd.com/gpu\n    - huawei.com/Ascend910\n",
			},
		}
		fc := fake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(
			amdCfgCM,
			&corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name: chainNS,
					Labels: map[string]string{
						naming.LabelWorkspace:          chainNS,
						naming.LabelWebhookMutate:      "true",
						naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
					},
				},
			},
		).Build()
		pm := &webhook.PodMutator{
			Client:        fc,
			CatalogReader: fc,
			Decoder:       admission.NewDecoder(scheme.Scheme),
			Config:        &platformloader.Loader{Reader: fc, Namespace: configNamespace},
		}
		origPod := &corev1.Pod{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
			ObjectMeta: metav1.ObjectMeta{Name: "amd-0gpu-chained", Namespace: chainNS},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:  "app",
					Image: "ubuntu:24.04",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("500m"),
							corev1.ResourceMemory: resource.MustParse("512Mi"),
						},
					},
				}},
			},
		}
		origRaw, err := json.Marshal(origPod)
		Expect(err).NotTo(HaveOccurred())

		resp := pm.Handle(ctx, admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: chainNS,
				UserInfo:  authnv1.UserInfo{Username: tenantUser},
				Object:    runtime.RawExtension{Raw: origRaw},
			},
		})
		mutatedRaw := applyAdmissionPatchesJSON(origRaw, resp)
		var mutatedPod corev1.Pod
		Expect(json.Unmarshal(mutatedRaw, &mutatedPod)).To(Succeed())

		// Verify PodMutator injected AMD/Ascend void isolation env vars.
		envMap := map[string]string{}
		for _, e := range mutatedPod.Spec.Containers[0].Env {
			envMap[e.Name] = e.Value
		}
		Expect(envMap).To(HaveKeyWithValue("NVIDIA_VISIBLE_DEVICES", "void"))
		Expect(envMap).To(HaveKeyWithValue("ROCR_VISIBLE_DEVICES", ""))
		Expect(envMap).To(HaveKeyWithValue("HIP_VISIBLE_DEVICES", ""))
		Expect(envMap).To(HaveKeyWithValue("ASCEND_RT_VISIBLE_DEVICES", ""))

		// Feed the exact PodMutator output into live kube-apiserver tenant-policy VAP: MUST SUCCEED (BUG-03)!
		Expect(tenantCli.Create(ctx, &mutatedPod)).To(Succeed())

		// Contrast: tampering ROCR_VISIBLE_DEVICES="0" MUST be rejected by tenant-policy VAP!
		badPod := mutatedPod.DeepCopy()
		badPod.Name = "amd-0gpu-tampered"
		badPod.ResourceVersion = ""
		for i := range badPod.Spec.Containers[0].Env {
			if badPod.Spec.Containers[0].Env[i].Name == "ROCR_VISIBLE_DEVICES" {
				badPod.Spec.Containers[0].Env[i].Value = "0"
			}
		}
		err = tenantCli.Create(ctx, badPod)
		Expect(err).To(Satisfy(apierrors.IsForbidden), "BUG-03: non-void ROCR_VISIBLE_DEVICES must be rejected by tenant-policy")
		Expect(err.Error()).To(ContainSubstring("Accelerator device visibility"))
	})

	It("SEC-12: platform-rb-scope-policy rejects mismatched workspace.scclabs.dev/name label on Tier 1 RoleBinding", func() {
		badRB := &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "ws-tenant-mismatched",
				Namespace: chainNS,
				Labels: map[string]string{
					naming.LabelManagedBy:     naming.ManagedBy,
					naming.LabelGrantedByTier: naming.IdentityTierPlatform,
					naming.LabelWorkspace:     "other-workspace",
				},
			},
			RoleRef: rbacv1.RoleRef{
				APIGroup: rbacv1.GroupName,
				Kind:     "ClusterRole",
				Name:     "workspace-view",
			},
			Subjects: []rbacv1.Subject{{
				Kind:      rbacv1.ServiceAccountKind,
				Name:      "wsa-other-alice",
				Namespace: naming.AccountsNamespace,
			}},
		}
		err := tier1Cli.Create(ctx, badRB)
		Expect(err).To(Satisfy(apierrors.IsForbidden), "SEC-12: mismatched workspace.scclabs.dev/name label must be denied")
		Expect(err.Error()).To(ContainSubstring("platform-rb-scope-policy"))

		// Contrast: setting workspace.scclabs.dev/name to match the RoleBinding namespace succeeds.
		goodRB := badRB.DeepCopy()
		goodRB.Name = "ws-tenant-matched"
		goodRB.Labels[naming.LabelWorkspace] = chainNS
		Expect(tier1Cli.Create(ctx, goodRB)).To(Succeed())
	})
})

// BUG-01: Default/HA controller cache options must NOT register AllNamespaces Secret informer.
func TestWave0_BUG01_DefaultCacheNeverRegistersAllNamespacesSecret(t *testing.T) {
	all, err := ParseControllers(DefaultControllersCSV(), false, true)
	if err != nil {
		t.Fatal(err)
	}
	opts := BuildManagerCacheOptionsForMode(ManagerCacheOptionsInput{
		Mode:               ModeController,
		EnabledControllers: all,
		EnableKueue:        true,
		ClusterSecretCache: false,
		PlatformNamespace:  "workspace-system",
		ManagersNamespace:  "workspace-managers",
		AccountsNamespace:  naming.AccountsNamespace,
	})
	for obj, bo := range opts.ByObject {
		if _, isSec := obj.(*corev1.Secret); isSec {
			if _, hasAll := bo.Namespaces[cache.AllNamespaces]; hasAll {
				t.Fatalf("BUG-01: ClusterSecretCache=false must NEVER register cache.AllNamespaces Secret informer: %+v", bo.Namespaces)
			}
			if _, hasPlat := bo.Namespaces["workspace-system"]; !hasPlat {
				t.Fatalf("BUG-01: expected platform namespace Secret cache entry, got %+v", bo.Namespaces)
			}
		}
	}
}

// BUG-06: Dual-controller auto-pool eligibility must exempt hardware-unhealthy, node-warming, and managed pool taints.
func TestWave0_BUG06_AutoPoolEligibilityExemptsManagedAndWarmingTaints(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gpu-warming-1",
			Labels: map[string]string{
				naming.LabelGPUModel: "h800",
				naming.LabelAutoPool: "elastic-h800",
			},
		},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{
				{Key: naming.TaintNodeWarming, Effect: corev1.TaintEffectNoSchedule},
				{Key: naming.TaintHardwareUnhealthy, Effect: corev1.TaintEffectNoSchedule},
				{Key: "workspace.scclabs.dev/pool", Value: "elastic-h800", Effect: corev1.TaintEffectNoSchedule},
			},
		},
	}
	resourcepool.SetManagedPoolTaints(node, map[string][]v1.ResourcePoolTaint{
		"elastic-h800": {{Key: "workspace.scclabs.dev/pool", Value: "elastic-h800", Effect: string(corev1.TaintEffectNoSchedule)}},
	})
	if !isNodeEligibleForAutoPoolWithLabels(node, node.Labels, nil, nil) {
		t.Fatal("BUG-06: node carrying warming/unhealthy/managed-pool taints must remain eligible for auto-pool")
	}
	// Contrast: an external non-managed NoSchedule taint still disqualifies the node.
	node.Spec.Taints = append(node.Spec.Taints, corev1.Taint{
		Key: "dedicated", Value: "other-team", Effect: corev1.TaintEffectNoSchedule,
	})
	if isNodeEligibleForAutoPoolWithLabels(node, node.Labels, nil, nil) {
		t.Fatal("node carrying unmanaged external NoSchedule taint must not be eligible for auto-pool")
	}
}

// SEC-10: CohortProjectionReconciler must not overwrite unmanaged Topology or Department Cohort objects.
func TestWave1_SEC10_UnmanagedTopologyAndCohortConflictProtection(t *testing.T) {
	s := newControllerTestScheme(t)
	ctx := context.Background()

	unmanagedTopo := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Topology",
		"metadata":   map[string]any{"name": "ws-topo-custom"},
		"spec":       map[string]any{"levels": []any{map[string]any{"nodeLabel": "topology.kubernetes.io/zone"}}},
	}}
	unmanagedTopo.SetGroupVersionKind(kueue.TopologyGVK)

	// Simulate label-filtered cache (empty for unmanaged objects) + uncached APIReader that sees unmanagedTopo.
	cachedCli := fake.NewClientBuilder().WithScheme(s).Build()
	apiReader := fake.NewClientBuilder().WithScheme(s).WithObjects(unmanagedTopo).Build()
	rec := events.NewFakeRecorder(8)

	r := &CohortProjectionReconciler{
		Client:    cachedCli,
		APIReader: apiReader,
		Recorder:  rec,
	}
	active := map[string]bool{}
	_, _ = r.ensureManagedTopology(ctx, "ws-topo-custom", []string{"kubernetes.io/hostname"}, active)
	if !active["ws-topo-custom"] {
		t.Fatalf("SEC-10: expected conflict recorded in active map")
	}
	// Also verify nil active map does not panic.
	_, _ = r.ensureManagedTopology(ctx, "ws-topo-custom", []string{"kubernetes.io/hostname"}, nil)

	// cachedCli must NOT have been written with a ForceOwnership SSA takeover!
	got := &unstructured.Unstructured{}
	got.SetGroupVersionKind(kueue.TopologyGVK)
	if err := cachedCli.Get(ctx, client.ObjectKey{Name: "ws-topo-custom"}, got); !apierrors.IsNotFound(err) {
		t.Fatalf("SEC-10: expected unmanaged Topology NOT overwritten, got err=%v obj=%+v", err, got)
	}
}

// SEC-19: Expired Tier 2 SA must be deleted even while Workspace access is frozen.
func TestWave1_SEC19_ExpiredAccessDeletedEvenWhenFrozen(t *testing.T) {
	s := newControllerTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

	expiredSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wsa-team-exp-alice",
			Namespace: naming.AccountsNamespace,
			Labels: map[string]string{
				naming.LabelManagedBy:    naming.ManagedBy,
				naming.LabelIdentityTier: naming.IdentityTierTenant,
				naming.LabelWorkspace:    "team-exp",
			},
			Annotations: map[string]string{
				naming.AnnotationAccessFrozen:  "true",
				naming.AnnotationExpiresAt:     now.Add(-1 * time.Hour).Format(time.RFC3339),
				naming.AnnotationFrozenRoleRef: `{"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"ClusterRole","name":"workspace-edit"},"subjects":[{"kind":"ServiceAccount","name":"wsa-team-exp-alice","namespace":"` + naming.AccountsNamespace + `"}]}`,
			},
		},
	}
	expiredRB := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.TenantRoleBindingName(expiredSA.Name),
			Namespace: "team-exp",
			Labels: map[string]string{
				naming.LabelManagedBy:    naming.ManagedBy,
				naming.LabelIdentityTier: naming.IdentityTierTenant,
				naming.LabelWorkspace:    "team-exp",
			},
			Annotations: map[string]string{
				naming.AnnotationAccessFrozen:  "true",
				naming.AnnotationExpiresAt:     now.Add(-1 * time.Hour).Format(time.RFC3339),
				naming.AnnotationFrozenRoleRef: `{"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"ClusterRole","name":"workspace-edit"},"subjects":[{"kind":"ServiceAccount","name":"wsa-team-exp-alice","namespace":"` + naming.AccountsNamespace + `"}]}`,
			},
		},
		RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "workspace-edit"},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(expiredSA, expiredRB).Build()
	r := &WorkspaceReconciler{
		Client:            cl,
		APIReader:         cl,
		AccountsNamespace: naming.AccountsNamespace,
		Now:               func() time.Time { return now },
	}
	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-exp"}}
	if _, err := r.reconcileRoleBindingLifecycle(ctx, ws, "team-exp", true); err != nil {
		t.Fatalf("reconcileRoleBindingLifecycle: %v", err)
	}
	if err := cl.Get(ctx, client.ObjectKey{Namespace: "team-exp", Name: expiredRB.Name}, &rbacv1.RoleBinding{}); !apierrors.IsNotFound(err) {
		t.Fatalf("SEC-19: expected expired frozen RoleBinding deleted, got err=%v", err)
	}
	if err := cl.Get(ctx, client.ObjectKey{Namespace: naming.AccountsNamespace, Name: expiredSA.Name}, &corev1.ServiceAccount{}); !apierrors.IsNotFound(err) {
		t.Fatalf("SEC-19: expected expired frozen Tier 2 SA deleted, got err=%v", err)
	}
}

// BUG-23 #3: Deleted Workspace must not resurrect compute GPU-seconds series on late Workload completion.
func TestWave2_BUG23_WorkloadAccountingDoesNotResurrectDeletedWorkspace(t *testing.T) {
	s := newControllerTestScheme(t)
	ctx := context.Background()
	t1 := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(60 * time.Second)
	wsName := "team-zombie-gpu"

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   wsName,
			Labels: map[string]string{naming.LabelWorkspace: wsName},
		},
	}
	wl := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Workload",
		"metadata":   map[string]any{"name": "wl-1", "namespace": wsName, "uid": "uid-zombie-1"},
		"spec":       map[string]any{"queueName": naming.OndemandQueueName},
		"status": map[string]any{
			"conditions": []any{
				map[string]any{"type": "Admitted", "status": "True", "lastTransitionTime": t1.Format(time.RFC3339)},
			},
			"admission": map[string]any{
				"podSetAssignments": []any{
					map[string]any{
						"flavors":       map[string]any{"nvidia.com/gpu": "h800-rdma"},
						"resourceUsage": map[string]any{"nvidia.com/gpu": "4"},
					},
				},
			},
		},
	}}
	wl.SetGroupVersionKind(kueue.WorkloadGVK)

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, wl).Build()
	curNow := t1
	r := &WorkloadAccountingReconciler{Client: cl, Now: func() time.Time { return curNow }}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: wsName, Name: "wl-1"}}

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	// Workspace gets deleted while workload is active.
	r.markWorkspaceDeleted(wsName)

	// Late Workload deletion/finish must NOT record or resurrect GPU seconds.
	curNow = t2
	if err := cl.Delete(ctx, wl); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if r.recorded.count() != 0 {
		t.Fatalf("BUG-23: expected 0 recorded completions after Workspace deletion, got %d", r.recorded.count())
	}
	metrics.DeleteComputeGPUSeconds(wsName)
	_ = slices.Clone([]string{wsName})
}
