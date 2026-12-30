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

package ws

import (
	"bytes"
	"context"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	fakediscovery "k8s.io/client-go/discovery/fake"
	k8stesting "k8s.io/client-go/testing"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestS14AccessKubeconfigAndExecSecurityGuardrails(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)

	makeTenantSA := func(subject string, anns map[string]string) *corev1.ServiceAccount {
		saName := naming.TenantServiceAccountName("team-llm", subject)
		mergedAnns := map[string]string{
			naming.AnnotationSubject: subject,
		}
		maps.Copy(mergedAnns, anns)
		return &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:      saName,
				Namespace: "workspace-accounts",
				Labels: map[string]string{
					naming.LabelManagedBy:       naming.ManagedBy,
					naming.LabelIdentityTier:    naming.IdentityTierTenant,
					naming.LabelWorkspace:       "team-llm",
					naming.LabelAccessNamespace: "team-llm",
					naming.LabelAccessRole:      naming.AccessRoleRunner,
				},
				Annotations: mergedAnns,
			},
		}
	}

	expiredSA := makeTenantSA("expired-user", map[string]string{
		naming.AnnotationExpiresAt: now.Add(-1 * time.Hour).Format(time.RFC3339),
	})
	frozenSA := makeTenantSA("frozen-user", map[string]string{
		naming.AnnotationAccessFrozen: valueTrue,
	})
	suspendedSA := makeTenantSA("suspended-user", map[string]string{
		naming.AnnotationSuspended: valueTrue,
	})
	clampedSA := makeTenantSA("clamped-user", map[string]string{
		naming.AnnotationExpiresAt: now.Add(2 * time.Hour).Format(time.RFC3339),
	})
	tooSoonSA := makeTenantSA("soon-user", map[string]string{
		naming.AnnotationExpiresAt: now.Add(5 * time.Minute).Format(time.RFC3339),
	})

	svc, kube, _, _, _ := newTestService(t, expiredSA, frozenSA, suspendedSA, clampedSA, tooSoonSA)
	svc.Now = func() time.Time { return now }

	var capturedExpSec int64
	kube.PrependReactor("create", "serviceaccounts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "token" {
			return false, nil, nil
		}
		tr := action.(k8stesting.CreateAction).GetObject().(*authnv1.TokenRequest).DeepCopy()
		if tr.Spec.ExpirationSeconds != nil {
			capturedExpSec = *tr.Spec.ExpirationSeconds
		}
		tr.Status.Token = "jwt-clamped-token"
		tr.Status.ExpirationTimestamp = metav1.NewTime(now.Add(time.Duration(capturedExpSec) * time.Second))
		return true, tr, nil
	})

	// 1. Expired SA must be rejected by both kubeconfig and exec.
	if err := svc.IssueAccessKubeconfig(ctx, KubeconfigOptions{
		SubjectOrName: "expired-user", Workspace: "team-llm", Duration: time.Hour, Stdout: true,
	}); err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("expected expired SA rejection in IssueAccessKubeconfig, got %v", err)
	}
	if _, err := svc.ExecAccess(ctx, AccessExecOptions{
		SubjectOrName: "expired-user", Workspace: "team-llm", Duration: 15 * time.Minute, Command: []string{"true"},
	}); err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("expected expired SA rejection in ExecAccess, got %v", err)
	}

	// 2. Frozen SA must be rejected by both kubeconfig and exec.
	if err := svc.IssueAccessKubeconfig(ctx, KubeconfigOptions{
		SubjectOrName: "frozen-user", Workspace: "team-llm", Duration: time.Hour, Stdout: true,
	}); err == nil || !strings.Contains(err.Error(), "frozen") {
		t.Fatalf("expected frozen SA rejection in IssueAccessKubeconfig, got %v", err)
	}
	if _, err := svc.ExecAccess(ctx, AccessExecOptions{
		SubjectOrName: "frozen-user", Workspace: "team-llm", Duration: 15 * time.Minute, Command: []string{"true"},
	}); err == nil || !strings.Contains(err.Error(), "frozen") {
		t.Fatalf("expected frozen SA rejection in ExecAccess, got %v", err)
	}

	// 3. Suspended SA must be rejected by both kubeconfig and exec.
	if err := svc.IssueAccessKubeconfig(ctx, KubeconfigOptions{
		SubjectOrName: "suspended-user", Workspace: "team-llm", Duration: time.Hour, Stdout: true,
	}); err == nil || !strings.Contains(err.Error(), "suspended") {
		t.Fatalf("expected suspended SA rejection in IssueAccessKubeconfig, got %v", err)
	}
	if _, err := svc.ExecAccess(ctx, AccessExecOptions{
		SubjectOrName: "suspended-user", Workspace: "team-llm", Duration: 15 * time.Minute, Command: []string{"true"},
	}); err == nil || !strings.Contains(err.Error(), "suspended") {
		t.Fatalf("expected suspended SA rejection in ExecAccess, got %v", err)
	}

	// 4. SA expiring in < 10m rejected.
	if err := svc.IssueAccessKubeconfig(ctx, KubeconfigOptions{
		SubjectOrName: "soon-user", Workspace: "team-llm", Duration: time.Hour, Stdout: true,
	}); err == nil {
		t.Fatal("expected SA expiring in <10m to be rejected")
	}

	// 5. Requested 24h TTL is clamped to remaining 2h (7200s).
	capturedExpSec = 0
	if err := svc.IssueAccessKubeconfig(ctx, KubeconfigOptions{
		SubjectOrName: "clamped-user", Workspace: "team-llm", Duration: 24 * time.Hour, Stdout: true,
	}); err != nil {
		t.Fatalf("expected clamped IssueAccessKubeconfig to succeed, got %v", err)
	}
	if capturedExpSec != 7200 {
		t.Fatalf("expected TokenRequest ExpirationSeconds clamped to 7200, got %d", capturedExpSec)
	}
}

func TestS15PlatformRejectsDefaultAndUnmanagedSA(t *testing.T) {
	ctx := context.Background()

	defaultSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "default",
			Namespace: "workspace-managers",
		},
	}
	unmanagedSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "external-ops",
			Namespace: "workspace-managers",
		},
	}
	wrongTierSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wrong-tier",
			Namespace: "workspace-managers",
			Labels: map[string]string{
				naming.LabelManagedBy:    naming.ManagedBy,
				naming.LabelIdentityTier: naming.IdentityTierTenant,
			},
		},
	}

	svc, _, _, _, _ := newTestService(t, defaultSA, unmanagedSA, wrongTierSA)

	for _, target := range []string{"default", "external-ops", "wrong-tier"} {
		t.Run(target, func(t *testing.T) {
			if err := svc.CreatePlatform(ctx, PlatformCreateOptions{Subject: target, Name: target}); err == nil {
				t.Fatalf("CreatePlatform(--name %s) must fail", target)
			}
			if err := svc.IssuePlatformKubeconfig(ctx, KubeconfigOptions{SubjectOrName: target, Name: target, Stdout: true}); err == nil {
				t.Fatalf("IssuePlatformKubeconfig(--name %s) must fail", target)
			}
			if err := svc.RevokePlatform(ctx, target, target); err == nil {
				t.Fatalf("RevokePlatform(--name %s) must fail", target)
			}
			if err := svc.SuspendPlatform(ctx, target, target); err == nil {
				t.Fatalf("SuspendPlatform(--name %s) must fail", target)
			}
			if err := svc.ResumePlatform(ctx, target, target); err == nil {
				t.Fatalf("ResumePlatform(--name %s) must fail", target)
			}
			if err := svc.DeletePlatform(ctx, target, target); err == nil {
				t.Fatalf("DeletePlatform(--name %s) must fail", target)
			}
		})
	}
}

func TestB16AuditSpotDisabledAndErrorPropagation(t *testing.T) {
	ctx := context.Background()
	spotFalse := false
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-no-spot"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Spot: &v1.WorkspaceElasticQueueSpec{
					Enabled:             &spotFalse,
					BorrowLimitByFamily: map[string]int32{"h800-rdma": 8},
				},
			},
		},
		Status: v1.WorkspaceStatus{Namespace: "team-no-spot"},
	}
	frozenSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.TenantServiceAccountName("team-no-spot", "bob"),
			Namespace: naming.AccountsNamespace,
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelWorkspace:       "team-no-spot",
				naming.LabelAccessNamespace: "team-no-spot",
				naming.LabelAccessRole:      naming.AccessRoleRunner,
			},
			Annotations: map[string]string{
				naming.AnnotationSubject:      "bob",
				naming.AnnotationAccessFrozen: valueTrue,
			},
		},
	}

	svc, handles := newEnhancementService(t, []runtime.Object{frozenSA}, []runtime.Object{ws}, nil)
	report, err := svc.ComputeAudit(ctx)
	if err != nil {
		t.Fatalf("ComputeAudit: %v", err)
	}
	if len(report.Rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(report.Rows))
	}
	if report.Rows[0].SpotBorrow != "disabled" {
		t.Fatalf("expected SpotBorrow=disabled when spot.enabled=false, got %q", report.Rows[0].SpotBorrow)
	}
	if report.Rows[0].AccessSubjects != 1 || report.Rows[0].AccessActive != 0 {
		t.Fatalf("expected frozen SA counted as 0/1 active, got %d/%d",
			report.Rows[0].AccessActive, report.Rows[0].AccessSubjects)
	}

	// RBAC 403 on ServiceAccount List must return an error, not swallow it.
	handles.kube.PrependReactor("list", "serviceaccounts", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "serviceaccounts"}, "", nil)
	})
	if _, err := svc.ComputeAudit(ctx); err == nil || !apierrors.IsForbidden(err) {
		t.Fatalf("expected 403 Forbidden error from ServiceAccount list, got %v", err)
	}

	// RBAC 403 on RoleBinding List must also return an error.
	svcRB, handlesRB := newEnhancementService(t, nil, []runtime.Object{ws}, nil)
	handlesRB.kube.PrependReactor("list", "rolebindings", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: "rbac.authorization.k8s.io", Resource: "rolebindings"}, "", nil)
	})
	if _, err := svcRB.ComputeAudit(ctx); err == nil || !apierrors.IsForbidden(err) {
		t.Fatalf("expected 403 Forbidden error from RoleBinding list, got %v", err)
	}
}

func TestB16SimulateSuspendedWarningConditionsAndHealthConfig(t *testing.T) {
	ctx := context.Background()
	hotSpare := int32(0)

	// 1. Suspended Workspace warning must accurately state quotas STILL reserve capacity.
	pool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "h800-pool"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true, HotSpareNodes: &hotSpare},
	}
	suspendedWS := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-susp"},
		Spec: v1.WorkspaceSpec{
			Suspend: true,
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{{GPUModel: "h800", RDMA: true, GPUs: 8}},
				},
			},
		},
		Status: v1.WorkspaceStatus{Namespace: "team-susp"},
	}
	conflictWS := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-conflict"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{{GPUModel: "h800", RDMA: true, GPUs: 8}},
				},
			},
		},
		Status: v1.WorkspaceStatus{
			Namespace: "team-conflict",
			Conditions: []metav1.Condition{{
				Type:   v1.ConditionReady,
				Status: metav1.ConditionFalse,
				Reason: "NamespaceConflict",
			}},
		},
	}

	// Node gpu-2 has GpuXidError=True (B10: platform ResourcePoolConfig must exclude it!).
	unhealthyNode := makeComputeNode("gpu-2", "h800", true, 8, true)
	unhealthyNode.Status.Conditions = append(unhealthyNode.Status.Conditions, corev1.NodeCondition{
		Type:   "GpuXidError",
		Status: corev1.ConditionTrue,
	})
	healthCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: "compute:\n  defaultHotSpareNodes: 0\nresourcePool:\n  unhealthyNodeConditions:\n    - type: GpuXidError\n      status: \"True\"\n",
		},
	}

	svc, _ := newEnhancementService(t,
		[]runtime.Object{healthCM, makeComputeNode("gpu-1", "h800", true, 8, true), unhealthyNode},
		[]runtime.Object{pool, suspendedWS, conflictWS},
		nil,
	)

	// Verify suspended WS simulation:
	// - gpu-2 excluded by ResourcePoolConfig -> only 8 schedulable GPUs!
	// - suspendedWS reserves 8 GPUs; conflictWS reserves 0 GPUs (because Status.Conditions preserved!).
	suspReport, err := svc.ComputeSimulation(ctx, SimulateOptions{
		Workspace: "team-susp", GPUModel: "h800", RDMA: true, Guaranteed: 8, GuaranteedSet: true,
	})
	if err != nil {
		t.Fatalf("ComputeSimulation(team-susp): %v", err)
	}
	if suspReport.Before.TargetFlavor.SchedulableGPUs != 8 {
		t.Fatalf("expected 8 schedulable GPUs (unhealthy gpu-2 excluded by ResourcePoolConfig), got %d",
			suspReport.Before.TargetFlavor.SchedulableGPUs)
	}
	if !slices.ContainsFunc(suspReport.Warnings, func(w string) bool {
		return strings.Contains(w, "still reserve cohort capacity")
	}) {
		t.Fatalf("expected suspended warning stating capacity is still reserved, got %v", suspReport.Warnings)
	}
	if slices.ContainsFunc(suspReport.Warnings, func(w string) bool {
		return strings.Contains(w, "do not reserve")
	}) {
		t.Fatalf("false 'do not reserve' warning must not appear for suspended workspace: %v", suspReport.Warnings)
	}

	// Verify conflict-failed WS preserves Status.Conditions during simulation (stays inactive -> 0 reserved delta).
	conflictReport, err := svc.ComputeSimulation(ctx, SimulateOptions{
		Workspace: "team-conflict", GPUModel: "h800", RDMA: true, Guaranteed: 8, GuaranteedSet: true,
	})
	if err != nil {
		t.Fatalf("ComputeSimulation(team-conflict): %v", err)
	}
	if conflictReport.Before.TargetFlavor.ReservedGPUs != 8 || conflictReport.After.TargetFlavor.ReservedGPUs != 8 {
		t.Fatalf("conflict-failed workspace must stay inactive and not add 8 GPUs (before=%d after=%d)",
			conflictReport.Before.TargetFlavor.ReservedGPUs, conflictReport.After.TargetFlavor.ReservedGPUs)
	}
	if !slices.ContainsFunc(conflictReport.Warnings, func(w string) bool {
		return strings.Contains(w, "inactive for capacity reservations")
	}) {
		t.Fatalf("expected inactive reservation warning for conflict-failed workspace, got %v", conflictReport.Warnings)
	}

	// Verify Capacity also applies ResourcePoolConfig (B10).
	capReport, err := svc.ComputeCapacityReport(ctx)
	if err != nil {
		t.Fatalf("ComputeCapacityReport: %v", err)
	}
	if len(capReport.Flavors) != 1 || capReport.Flavors[0].SchedulableGPUs != 8 {
		t.Fatalf("expected CapacityReport to exclude unhealthy gpu-2 (8 schedulable GPUs), got %+v", capReport.Flavors)
	}

	// Verify -o format error message lists table, json, or yaml.
	if err := svc.Simulate(ctx, SimulateOptions{Workspace: "team-susp", Output: "xml"}); err == nil || !strings.Contains(err.Error(), "yaml") {
		t.Fatalf("expected simulate format error to list yaml, got %v", err)
	}
}

func TestB16DoctorStrictYAMLAndCapabilityAwareChecks(t *testing.T) {
	ctx := context.Background()
	readyPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "workspace-controller-manager-0",
			Namespace: platform.DefaultNamespace,
			Labels:    map[string]string{"control-plane": "controller-manager"},
		},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}

	// 1. Strict YAML catches misspelled keys in workspace-platform ConfigMap.
	typoCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: "defaultHotSpareNodess: 2\n"},
	}
	svcTypo, kubeTypo, _, _, outTypo, _ := newFullTestService(t, []runtime.Object{readyPod, typoCM}, nil)
	kubeTypo.Discovery().(*fakediscovery.FakeDiscovery).Resources = fullDiscoveryResources()[:1]
	if err := svcTypo.Doctor(ctx, DoctorOptions{}); err == nil {
		t.Fatalf("expected misspelled platform config key to FAIL doctor:\n%s", outTypo.String())
	}
	if !strings.Contains(outTypo.String(), "[FAIL] platform-config") {
		t.Fatalf("expected [FAIL] platform-config for unknown YAML key, got:\n%s", outTypo.String())
	}

	// 2. Core-only cluster (default ConfigMap, no optional CRDs, no --enable-kueue=true):
	//    all 5 optional integrations report [SKIP] (not enabled), zero false [WARN].
	svcCore, kubeCore, _, _, outCore, _ := newFullTestService(t, []runtime.Object{readyPod}, nil)
	kubeCore.Discovery().(*fakediscovery.FakeDiscovery).Resources = fullDiscoveryResources()[:1]
	if err := svcCore.Doctor(ctx, DoctorOptions{}); err != nil {
		t.Fatalf("expected core-only cluster doctor to exit 0, got %v\n%s", err, outCore.String())
	}
	for _, want := range []string{
		"[SKIP] kueue-v1beta2",
		"[SKIP] cilium-cni",
		"[SKIP] multus-multinetworkpolicy",
		"[SKIP] gateway-api",
		"[SKIP] cert-manager",
	} {
		if !strings.Contains(outCore.String(), want) {
			t.Fatalf("expected %q on core-only cluster:\n%s", want, outCore.String())
		}
	}

	// 3. Manager Deployment with --enable-kueue=true + Gateway configured + cert-manager annotation -> WARN when CRDs absent.
	mgrDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "workspace-controller-manager",
			Namespace: platform.DefaultNamespace,
			Labels:    map[string]string{"control-plane": "controller-manager"},
		},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name: "manager",
						Args: []string{"--enable-kueue=true"},
					}},
				},
			},
		},
	}
	wlPath := "/mutate-workload"
	podPath := "/mutate--v1-pod"
	cmWebhook := &admissionregistrationv1.MutatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "workspace-webhooks",
			Labels:      map[string]string{"app.kubernetes.io/name": "workspace"},
			Annotations: map[string]string{certManagerInjectCAAnnotation: "workspace-system/serving-cert"},
		},
		Webhooks: []admissionregistrationv1.MutatingWebhook{
			{
				Name: "00-mworkload.workspace.scclabs.dev",
				ClientConfig: admissionregistrationv1.WebhookClientConfig{
					CABundle: []byte("ca"),
					Service:  &admissionregistrationv1.ServiceReference{Namespace: platform.DefaultNamespace, Name: "svc", Path: &wlPath},
				},
			},
			{
				Name: "01-mpod.workspace.scclabs.dev",
				ClientConfig: admissionregistrationv1.WebhookClientConfig{
					CABundle: []byte("ca"),
					Service:  &admissionregistrationv1.ServiceReference{Namespace: platform.DefaultNamespace, Name: "svc", Path: &podPath},
				},
			},
		},
	}
	gwCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: "gateway:\n  name: shared-gw\n  namespace: gateway-system\n",
		},
	}
	svcEnabled, kubeEnabled, _, _, outEnabled, _ := newFullTestService(t, []runtime.Object{readyPod, mgrDeploy, cmWebhook, gwCM}, nil)
	kubeEnabled.Discovery().(*fakediscovery.FakeDiscovery).Resources = fullDiscoveryResources()[:1]
	if err := svcEnabled.Doctor(ctx, DoctorOptions{}); err != nil {
		t.Fatalf("expected warn-only doctor to exit 0, got %v\n%s", err, outEnabled.String())
	}
	for _, want := range []string{"[WARN] kueue-v1beta2", "[WARN] gateway-api", "[WARN] cert-manager"} {
		if !strings.Contains(outEnabled.String(), want) {
			t.Fatalf("expected %q when integrations enabled:\n%s", want, outEnabled.String())
		}
	}

	// 4. Manager Deployment with --enable-kueue=false overrides compute config -> SKIP kueue-v1beta2.
	mgrDisabled := mgrDeploy.DeepCopy()
	mgrDisabled.Spec.Template.Spec.Containers[0].Args = []string{"--enable-kueue=false"}
	explicitKueueCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: "compute:\n  defaultQueue: ondemand\n"},
	}
	svcDis, kubeDis, _, _, outDis, _ := newFullTestService(t, []runtime.Object{readyPod, mgrDisabled, explicitKueueCM}, nil)
	kubeDis.Discovery().(*fakediscovery.FakeDiscovery).Resources = fullDiscoveryResources()[:1]
	if err := svcDis.Doctor(ctx, DoctorOptions{}); err != nil {
		t.Fatalf("expected doctor exit 0, got %v\n%s", err, outDis.String())
	}
	if !strings.Contains(outDis.String(), "[SKIP] kueue-v1beta2") {
		t.Fatalf("expected [SKIP] kueue-v1beta2 when manager has --enable-kueue=false, got:\n%s", outDis.String())
	}
}

func TestB16DryRunRESTMapperScopeAndQuantityNormalization(t *testing.T) {
	ctx := context.Background()

	// 1. RESTMapper dynamically detects a custom cluster-scoped CRD not in the fallback list.
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{
		{Group: "example.io", Version: "v1"},
		{Group: "", Version: "v1"},
	})
	mapper.Add(schema.GroupVersionKind{Group: "example.io", Version: "v1", Kind: "ClusterWidget"}, meta.RESTScopeRoot)
	mapper.Add(schema.GroupVersionKind{Group: "", Version: "v1", Kind: "Pod"}, meta.RESTScopeNamespace)

	manifest := `apiVersion: example.io/v1
kind: ClusterWidget
metadata:
  name: global-widget
---
apiVersion: v1
kind: Pod
metadata:
  name: qty-pod
  annotations:
    note: "1000m"
spec:
  containers:
  - name: app
    image: busybox
    resources:
      requests:
        cpu: "1000m"
        memory: "1024Mi"
      limits:
        cpu: "500m"
`
	path := dryRunManifest(t, manifest)

	// Reactor returns server-canonicalized quantities ("1" instead of "1000m", "1Gi" instead of "1024Mi")
	// plus one genuine mutation (limits.cpu: "500m" -> "2") and one annotation string change ("1000m" -> "1").
	reactor := func(action k8stesting.Action) (bool, runtime.Object, error) {
		u := action.(k8stesting.CreateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
		if u.GetKind() == "Pod" {
			anns := u.GetAnnotations()
			anns["note"] = "1"
			u.SetAnnotations(anns)
			containers, _, _ := unstructured.NestedSlice(u.Object, "spec", "containers")
			c0 := containers[0].(map[string]any)
			c0["resources"] = map[string]any{
				"requests": map[string]any{"cpu": "1", "memory": "1Gi"},
				"limits":   map[string]any{"cpu": "2"},
			}
			_ = unstructured.SetNestedSlice(u.Object, containers, "spec", "containers")
		}
		return true, u, nil
	}

	svc, _ := newEnhancementService(t, nil, nil, reactor)
	svc.Clients.Mapper = mapper

	report, err := svc.ComputeDryRun(ctx, DryRunOptions{File: path, Namespace: "team-alpha"})
	if err != nil {
		t.Fatalf("ComputeDryRun: %v", err)
	}
	if len(report.Resources) != 2 {
		t.Fatalf("expected 2 resources, got %d", len(report.Resources))
	}
	// ClusterWidget MUST remain cluster-scoped (no namespace stamped from -n).
	if report.Resources[0].Namespace != "" {
		t.Fatalf("expected cluster-scoped ClusterWidget to keep empty namespace, got %q", report.Resources[0].Namespace)
	}
	// Pod MUST receive -n team-alpha.
	podRes := report.Resources[1]
	if podRes.Namespace != "team-alpha" {
		t.Fatalf("expected namespaced Pod to get team-alpha, got %q", podRes.Namespace)
	}

	changedPaths := make([]string, 0, len(podRes.Changes))
	for _, c := range podRes.Changes {
		changedPaths = append(changedPaths, c.Path)
	}
	// "1000m"=="1" and "1024Mi"=="1Gi" must NOT show as diffs.
	for _, forbidden := range []string{
		"spec.containers[0].resources.requests.cpu",
		"spec.containers[0].resources.requests.memory",
	} {
		if slices.Contains(changedPaths, forbidden) {
			t.Fatalf("equivalent resource.Quantity %q must not be reported as mutation: %+v", forbidden, podRes.Changes)
		}
	}
	// Real quantity change ("500m" -> "2") and non-quantity annotation string change ("1000m" -> "1") MUST be reported.
	for _, want := range []string{
		"spec.containers[0].resources.limits.cpu",
		"metadata.annotations.note",
	} {
		if !slices.Contains(changedPaths, want) {
			t.Fatalf("expected genuine mutation %q in %v", want, changedPaths)
		}
	}

	// Verify -o format error message lists table, json, or yaml.
	if err := svc.DryRun(ctx, DryRunOptions{File: path, Output: "xml"}); err == nil || !strings.Contains(err.Error(), "yaml") {
		t.Fatalf("expected dry-run format error to list yaml, got %v", err)
	}
}

func TestWave2AdoptLegacyRemoved(t *testing.T) {
	var out, errOut bytes.Buffer
	root := NewRootCmd(&out, &errOut, func(*KubeFlags) (*Clients, error) {
		return &Clients{}, nil
	})
	accessCmd, _, err := root.Find([]string{"access"})
	if err != nil {
		t.Fatalf("find access command: %v", err)
	}
	for _, sub := range accessCmd.Commands() {
		if sub.Name() == "adopt-legacy" {
			t.Fatal("deprecated `access adopt-legacy` subcommand must be removed")
		}
	}
}
