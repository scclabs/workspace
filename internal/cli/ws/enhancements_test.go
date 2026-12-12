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
	"encoding/csv"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/kubernetes/fake"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/access"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// newEnhancementService builds a service and optionally swaps the controller
// client for one carrying admission-like create interceptors.
func newEnhancementService(
	t *testing.T,
	kubeObjs []runtime.Object,
	ctrlObjs []ctrlclient.Object,
	interceptorFuncs *interceptor.Funcs,
) (*Service, *fakeClients) {
	t.Helper()
	svc, kube, ctrlCl, outBuf, errBuf := newFullTestService(t, kubeObjs, ctrlObjs)
	handles := &fakeClients{kube: kube, out: outBuf, errOut: errBuf, ctrl: ctrlCl}
	if interceptorFuncs == nil {
		return svc, handles
	}
	scheme, err := NewClientScheme()
	if err != nil {
		t.Fatalf("NewClientScheme: %v", err)
	}
	cl := ctrlfake.NewClientBuilder().WithScheme(scheme).WithObjects(ctrlObjs...).WithInterceptorFuncs(*interceptorFuncs).Build()
	svc.Clients.Ctrl = cl
	svc.Clients.WS = NewCtrlWorkspaceReader(cl)
	handles.ctrl = cl
	return svc, handles
}

// fakeClients keeps the handles tests need after service construction.
type fakeClients struct {
	kube   *fake.Clientset
	out    *bytes.Buffer
	errOut *bytes.Buffer
	ctrl   ctrlclient.Client
}

// simulateFixture is the shared cluster snapshot for the simulate tests.
func simulateFixture(hotSpareOne int32) []ctrlclient.Object {
	pool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "h800-pool"},
		Spec: v1.ResourcePoolSpec{
			GPUModel:      "h800",
			RDMA:          true,
			HotSpareNodes: &hotSpareOne,
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-llm"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{{GPUModel: "h800", RDMA: true, GPUs: 8}},
				},
			},
		},
		Status: v1.WorkspaceStatus{Namespace: "team-llm"},
	}
	return []ctrlclient.Object{pool, ws}
}

// simulateKubeObjects is the node fleet behind the simulate fixture.
func simulateKubeObjects() []runtime.Object {
	return []runtime.Object{
		simulatePlatformCM(),
		makeComputeNode("gpu-1", "h800", true, 8, true),
		makeComputeNode("gpu-2", "h800", true, 8, true),
		makeComputeNode("gpu-3", "h800", true, 8, true),
	}
}

func simulatePlatformCM() *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: "defaultHotSpareNodes: 1\n"},
	}
}

func TestSimulatePhaseTransitions(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name         string
		guaranteed   int32
		guaranteedOK bool
		markDown     []string
		wantBefore   string
		wantAfter    string
		wantSellable int32
	}{
		{
			name:         "ready keeps elastic headroom when guarantee drops to zero",
			guaranteed:   0,
			guaranteedOK: true,
			wantBefore:   phaseReady,
			wantAfter:    phaseReady,
			wantSellable: 16,
		},
		{
			name:         "degraded when node loss consumes the hot-spare reserve",
			guaranteed:   8,
			guaranteedOK: true,
			markDown:     []string{"gpu-2", "gpu-3"},
			wantBefore:   phaseDegraded,
			wantAfter:    phaseDegraded,
			wantSellable: 0,
		},
		{
			name:         "oversubscribed when the planned guarantee exceeds healthy gpus",
			guaranteed:   16,
			guaranteedOK: true,
			markDown:     []string{"gpu-2", "gpu-3"},
			wantBefore:   phaseDegraded,
			wantAfter:    phaseOversub,
			wantSellable: 0,
		},
		{
			name:         "unset guarantee reuses the current reservation",
			wantBefore:   phaseReady,
			wantAfter:    phaseReady,
			wantSellable: 8,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			hotSpare := int32(1)
			svc, handles := newEnhancementService(t, simulateKubeObjects(), simulateFixture(hotSpare), nil)
			for _, name := range tc.markDown {
				node, err := handles.kube.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
				if err != nil {
					t.Fatalf("get node %s: %v", name, err)
				}
				node.Status.Conditions[0].Status = corev1.ConditionFalse
				if _, err := handles.kube.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{}); err != nil {
					t.Fatalf("update node %s: %v", name, err)
				}
			}

			report, err := svc.ComputeSimulation(ctx, SimulateOptions{
				Workspace:     "team-llm",
				GPUModel:      "H800",
				RDMA:          true,
				Guaranteed:    tc.guaranteed,
				GuaranteedSet: tc.guaranteedOK,
			})
			if err != nil {
				t.Fatalf("ComputeSimulation: %v", err)
			}
			if report.Before.Phase != tc.wantBefore || report.After.Phase != tc.wantAfter {
				t.Fatalf("phase before/after = %s/%s, want %s/%s (%s)",
					report.Before.Phase, report.After.Phase, tc.wantBefore, tc.wantAfter, report.After.Message)
			}
			if report.After.TargetFlavor == nil {
				t.Fatalf("missing target flavor in %+v", report.After)
			}
			if got := report.After.TargetFlavor.SellableGuaranteeGPUs; got != tc.wantSellable {
				t.Fatalf("sellableGuaranteeGPUs after = %d, want %d", got, tc.wantSellable)
			}
			if report.GPUModel != "h800" || !report.RDMA || report.Queue != naming.ReservedQueueName {
				t.Fatalf("unexpected report identity: %+v", report)
			}
			if !tc.guaranteedOK && report.GuaranteedGPUs != 8 {
				t.Fatalf("GuaranteedGPUs = %d, want the existing 8", report.GuaranteedGPUs)
			}

			// The table renderer must expose both phases and the delta rows.
			handles.out.Reset()
			if err := svc.Simulate(ctx, SimulateOptions{
				Workspace: "team-llm", GPUModel: "h800", RDMA: true,
				Guaranteed: tc.guaranteed, GuaranteedSet: tc.guaranteedOK,
			}); err != nil {
				t.Fatalf("Simulate table: %v", err)
			}
			out := handles.out.String()
			for _, want := range []string{"BEFORE", "AFTER", "SCHEDULABLE_GPU", "SELLABLE_GUARANTEE", "DELTA", tc.wantAfter} {
				if !strings.Contains(out, want) {
					t.Fatalf("simulate output missing %q:\n%s", want, out)
				}
			}
		})
	}
}

func TestSimulateJSONAndInferredQueue(t *testing.T) {
	ctx := context.Background()
	hotSpare := int32(1)
	pool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "h800-pool"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true, HotSpareNodes: &hotSpare},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-new"},
		Spec:       v1.WorkspaceSpec{Namespace: "team-new"},
	}
	svc, handles := newEnhancementService(t, simulateKubeObjects(), []ctrlclient.Object{pool, ws}, nil)

	if err := svc.Simulate(ctx, SimulateOptions{
		Workspace: "team-new", GPUModel: "h800", RDMA: true, Guaranteed: 4, GuaranteedSet: true, Output: "json",
	}); err != nil {
		t.Fatalf("Simulate json: %v", err)
	}
	var report SimulateReport
	if err := json.Unmarshal(handles.out.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal simulate json: %v", err)
	}
	if report.QueueExisting {
		t.Fatalf("expected a synthesized queue, got %+v", report)
	}
	if report.Namespace != "team-new" {
		t.Fatalf("namespace = %q, want team-new (from spec)", report.Namespace)
	}
	if report.After.TargetFlavor == nil || report.After.TargetFlavor.ReservedGPUs != 4 {
		t.Fatalf("unexpected target flavor: %+v", report.After.TargetFlavor)
	}
	if !slices.ContainsFunc(report.Warnings, func(w string) bool { return strings.Contains(w, "no reserved quota") }) {
		t.Fatalf("expected a synthesized-queue warning, got %v", report.Warnings)
	}
	// 24 schedulable - 8 hot spare - 4 reserved = 12 sellable.
	if got := report.After.TargetFlavor.SellableGuaranteeGPUs; got != 12 {
		t.Fatalf("sellable after = %d, want 12", got)
	}
}

func TestSimulateValidation(t *testing.T) {
	ctx := context.Background()
	hotSpare := int32(1)
	svc, _ := newEnhancementService(t, simulateKubeObjects(), simulateFixture(hotSpare), nil)

	if err := svc.Simulate(ctx, SimulateOptions{}); err == nil || !strings.Contains(err.Error(), "--workspace is required") {
		t.Fatalf("missing workspace error = %v", err)
	}
	if err := svc.Simulate(ctx, SimulateOptions{Workspace: "team-llm", Guaranteed: -1, GuaranteedSet: true}); err == nil {
		t.Fatal("expected error for negative --guaranteed")
	}
	if err := svc.Simulate(ctx, SimulateOptions{Workspace: "missing", GPUModel: "h800"}); err == nil {
		t.Fatal("expected error for unknown workspace")
	}
	if err := svc.Simulate(ctx, SimulateOptions{Workspace: "team-llm", Output: "csv"}); err == nil {
		t.Fatal("expected error for unsupported output format")
	}
}

// dryRunManifest writes a multi-document manifest for the dry-run tests.
func dryRunManifest(t *testing.T, source string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "workload.yaml")
	if err := os.WriteFile(path, []byte(source), 0o600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	return path
}

const dryRunManifestSource = `apiVersion: v1
kind: Pod
metadata:
  name: trainer
spec:
  containers:
  - name: main
    image: busybox
---
apiVersion: v1
kind: Service
metadata:
  name: trainer-svc
spec:
  ports:
  - port: 80
`

// mutatingAdmissionInterceptor mimics the workspace mutating webhook.
func mutatingAdmissionInterceptor(t *testing.T) *interceptor.Funcs {
	t.Helper()
	return &interceptor.Funcs{
		Create: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.CreateOption) error {
			u, ok := obj.(*unstructured.Unstructured)
			if ok && u.GetKind() == "Pod" {
				labels := u.GetLabels()
				if labels == nil {
					labels = map[string]string{}
				}
				labels["kueue.x-k8s.io/queue-name"] = "ondemand"
				u.SetLabels(labels)
				annotations := u.GetAnnotations()
				if annotations == nil {
					annotations = map[string]string{}
				}
				annotations["kueue.x-k8s.io/max-exec-time-seconds"] = "86400"
				u.SetAnnotations(annotations)
				containers, _, err := unstructured.NestedSlice(u.Object, "spec", "containers")
				if err != nil {
					t.Errorf("nested containers: %v", err)
				}
				if len(containers) == 1 {
					container := containers[0].(map[string]any)
					container["resources"] = map[string]any{
						"limits": map[string]any{"nvidia.com/gpu": int64(8)},
					}
					if err := unstructured.SetNestedSlice(u.Object, containers, "spec", "containers"); err != nil {
						t.Errorf("set containers: %v", err)
					}
				}
				if err := unstructured.SetNestedField(u.Object, "nvidia", "spec", "runtimeClassName"); err != nil {
					t.Errorf("set runtimeClassName: %v", err)
				}
			}
			return c.Create(ctx, obj, opts...)
		},
	}
}

// rejectingAdmissionInterceptor mimics a ValidatingAdmissionPolicy refusal.
func rejectingAdmissionInterceptor() *interceptor.Funcs {
	return &interceptor.Funcs{
		Create: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.CreateOption) error {
			u, ok := obj.(*unstructured.Unstructured)
			if !ok || u.GetKind() != "Pod" {
				return c.Create(ctx, obj, opts...)
			}
			return apierrors.NewInvalid(
				schema.GroupKind{Group: "", Kind: "Pod"},
				u.GetName(),
				field.ErrorList{field.Invalid(
					field.NewPath("spec", "containers").Index(0).Child("resources", "limits"),
					"nvidia.com/gpu", "rdma pods must request all node GPUs in multiples of 8")},
			)
		},
	}
}

func TestDryRunInjectedDiff(t *testing.T) {
	ctx := context.Background()
	path := dryRunManifest(t, dryRunManifestSource)
	svc, handles := newEnhancementService(t, nil, nil, mutatingAdmissionInterceptor(t))

	report, err := svc.ComputeDryRun(ctx, DryRunOptions{File: path, Namespace: "team-llm"})
	if err != nil {
		t.Fatalf("ComputeDryRun: %v", err)
	}
	if report.Accepted != 2 || report.Rejected != 0 {
		t.Fatalf("accepted/rejected = %d/%d, want 2/0 (%+v)", report.Accepted, report.Rejected, report.Resources)
	}
	pod := report.Resources[0]
	if pod.Namespace != "team-llm" {
		t.Fatalf("namespace defaulting failed: %+v", pod)
	}
	wantPaths := []string{
		"metadata.labels[kueue.x-k8s.io/queue-name]",
		"metadata.annotations[kueue.x-k8s.io/max-exec-time-seconds]",
		"spec.runtimeClassName",
		"spec.containers[0].resources.limits[nvidia.com/gpu]",
	}
	paths := make([]string, 0, len(pod.Changes))
	for _, c := range pod.Changes {
		paths = append(paths, c.Path)
		if !c.Injected {
			t.Fatalf("change %q should be flagged as injected", c.Path)
		}
	}
	for _, want := range wantPaths {
		if !slices.Contains(paths, want) {
			t.Fatalf("missing change %q in %v", want, paths)
		}
	}
	if svcReport := report.Resources[1]; len(svcReport.Changes) != 0 {
		t.Fatalf("Service should be unchanged, got %+v", svcReport.Changes)
	}

	handles.out.Reset()
	if err := svc.DryRun(ctx, DryRunOptions{File: path, Namespace: "team-llm"}); err != nil {
		t.Fatalf("DryRun table: %v", err)
	}
	out := handles.out.String()
	for _, want := range []string{"Pod/team-llm/trainer: ACCEPTED", "queue-name", "runtimeClassName", "Summary: 2 accepted, 0 rejected", "nothing is created"} {
		if !strings.Contains(out, want) {
			t.Fatalf("dry-run output missing %q:\n%s", want, out)
		}
	}

	handles.out.Reset()
	if err := svc.DryRun(ctx, DryRunOptions{File: path, Namespace: "team-llm", Output: "json"}); err != nil {
		t.Fatalf("DryRun json: %v", err)
	}
	var jsonReport DryRunReport
	if err := json.Unmarshal(handles.out.Bytes(), &jsonReport); err != nil {
		t.Fatalf("unmarshal dry-run json: %v", err)
	}
	if !jsonReport.DryRun || len(jsonReport.Resources) != 2 {
		t.Fatalf("unexpected dry-run json: %+v", jsonReport)
	}
}

func TestDryRunAdmissionRejection(t *testing.T) {
	ctx := context.Background()
	path := dryRunManifest(t, dryRunManifestSource)
	svc, handles := newEnhancementService(t, nil, nil, rejectingAdmissionInterceptor())

	err := svc.DryRun(ctx, DryRunOptions{File: path})
	if err == nil || !strings.Contains(err.Error(), "1 of 2 resource(s) rejected") {
		t.Fatalf("DryRun error = %v, want rejection summary", err)
	}
	out := handles.out.String()
	for _, want := range []string{"Pod/trainer: REJECTED", "Service/trainer-svc: ACCEPTED", "HTTP 422", "hints:", "RDMA resources need an RDMA-capable ResourcePool"} {
		if !strings.Contains(out, want) {
			t.Fatalf("rejection output missing %q:\n%s", want, out)
		}
	}

	report, err := svc.ComputeDryRun(ctx, DryRunOptions{File: path})
	if err != nil {
		t.Fatalf("ComputeDryRun: %v", err)
	}
	if report.Rejected != 1 || report.Accepted != 1 {
		t.Fatalf("accepted/rejected = %d/%d, want 1/1", report.Accepted, report.Rejected)
	}
	rej := report.Resources[0].Rejection
	if rej == nil {
		t.Fatalf("missing rejection: %+v", report.Resources[0])
	}
	if rej.Status != 422 || rej.Reason != string(metav1.StatusReasonInvalid) {
		t.Fatalf("unexpected rejection status: %+v", rej)
	}
	if len(rej.Causes) == 0 || !strings.Contains(rej.Causes[0], "nvidia.com/gpu") {
		t.Fatalf("unexpected causes: %v", rej.Causes)
	}
	if !slices.ContainsFunc(rej.Hints, func(h string) bool { return strings.Contains(h, "RDMA") }) {
		t.Fatalf("expected an RDMA hint, got %v", rej.Hints)
	}
}

func TestDryRunInputValidation(t *testing.T) {
	ctx := context.Background()
	svc, _ := newEnhancementService(t, nil, nil, mutatingAdmissionInterceptor(t))

	if _, err := svc.ComputeDryRun(ctx, DryRunOptions{}); err == nil || !strings.Contains(err.Error(), "-f <manifest.yaml> is required") {
		t.Fatalf("missing file error = %v", err)
	}
	if _, err := svc.ComputeDryRun(ctx, DryRunOptions{File: filepath.Join(t.TempDir(), "nope.yaml")}); err == nil {
		t.Fatal("expected error for unreadable manifest")
	}
	empty := dryRunManifest(t, "# only a comment\n")
	if _, err := svc.ComputeDryRun(ctx, DryRunOptions{File: empty}); err == nil || !strings.Contains(err.Error(), "no Kubernetes objects") {
		t.Fatalf("empty manifest error = %v", err)
	}
	missingKind := dryRunManifest(t, "apiVersion: v1\nmetadata:\n  name: x\n")
	if _, err := svc.ComputeDryRun(ctx, DryRunOptions{File: missingKind}); err == nil {
		t.Fatal("expected error for missing kind")
	}
	missingName := dryRunManifest(t, "apiVersion: v1\nkind: ConfigMap\n")
	if _, err := svc.ComputeDryRun(ctx, DryRunOptions{File: missingName}); err == nil {
		t.Fatal("expected error for missing metadata.name")
	}
	if err := svc.DryRun(ctx, DryRunOptions{File: dryRunManifest(t, dryRunManifestSource), Output: "csv"}); err == nil {
		t.Fatal("expected error for unsupported output format")
	}
}

// auditFixture builds Workspaces with native Tier 2 access bindings for the ledger.
func auditFixture() ([]runtime.Object, []ctrlclient.Object) {
	expiresSoon := fixedNow.Add(24 * time.Hour).UTC().Format(time.RFC3339)
	expiresAt := metav1.NewTime(fixedNow.Add(30 * 24 * time.Hour))
	isolated := true
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-llm"},
		Spec: v1.WorkspaceSpec{
			ExpiresAt: &expiresAt,
			Network:   &v1.WorkspaceNetworkSpec{IsolateCrossWorkspace: &isolated},
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{{GPUModel: "h800", RDMA: true, GPUs: 8}},
				},
				Spot: &v1.WorkspaceElasticQueueSpec{
					BorrowLimitByFamily: map[string]int32{"h800-rdma": 4},
				},
			},
		},
		Status: v1.WorkspaceStatus{
			Namespace: "team-llm",
			Conditions: []metav1.Condition{{
				Type:   v1.ConditionReady,
				Status: metav1.ConditionFalse,
				Reason: "QueueDegraded",
			}},
		},
	}
	wsSuspended := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "data-ns"},
		Spec: v1.WorkspaceSpec{
			Suspend: true,
			Network: &v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeDenyAll},
		},
		Status: v1.WorkspaceStatus{Namespace: "data-ns"},
	}
	teamNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-llm",
			Labels: map[string]string{
				naming.LabelWorkspace:                "team-llm",
				naming.LabelNetworkIsolated:          valueTrue,
				"pod-security.kubernetes.io/enforce": "restricted",
			},
		},
	}
	aliceRB := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.ExternalSubjectRoleBindingName(access.KindUser, "alice"),
			Namespace: "team-llm",
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelWorkspace:       "team-llm",
				naming.LabelAccessNamespace: "team-llm",
				naming.LabelSubjectKind:     access.KindUser,
				naming.LabelAccessRole:      naming.AccessRoleRunner,
			},
			Annotations: map[string]string{
				naming.AnnotationSubject:   "alice",
				naming.AnnotationExpiresAt: expiresSoon,
			},
		},
	}
	bobRB := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.ExternalSubjectRoleBindingName(access.KindUser, "bob"),
			Namespace: "team-llm",
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelWorkspace:       "team-llm",
				naming.LabelAccessNamespace: "team-llm",
				naming.LabelSubjectKind:     access.KindUser,
				naming.LabelAccessRole:      naming.AccessRoleAdmin,
			},
			Annotations: map[string]string{
				naming.AnnotationSubject: "bob",
			},
		},
	}
	ciBotSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.TenantServiceAccountName("team-llm", "ci-bot"),
			Namespace: naming.AccountsNamespace,
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelWorkspace:       "team-llm",
				naming.LabelAccessNamespace: "team-llm",
				naming.LabelAccessRole:      naming.AccessRoleRunner,
			},
			Annotations: map[string]string{
				naming.AnnotationSubject:   "ci-bot",
				naming.AnnotationSuspended: valueTrue,
			},
		},
	}
	kubeObjs := []runtime.Object{teamNS, aliceRB, bobRB, ciBotSA}
	ctrlObjs := []ctrlclient.Object{ws, wsSuspended}
	return kubeObjs, ctrlObjs
}

func TestAuditFormats(t *testing.T) {
	ctx := context.Background()
	kubeObjs, ctrlObjs := auditFixture()
	svc, handles := newEnhancementService(t, kubeObjs, ctrlObjs, nil)

	report, err := svc.ComputeAudit(ctx)
	if err != nil {
		t.Fatalf("ComputeAudit: %v", err)
	}
	if len(report.Rows) != 2 {
		t.Fatalf("rows = %d, want 2 Workspaces: %+v", len(report.Rows), report.Rows)
	}
	wsRow := report.Rows[0]
	if wsRow.Kind != "Workspace" || wsRow.Name != "data-ns" {
		t.Fatalf("row 0 = %+v, want Workspace data-ns first", wsRow)
	}
	if !wsRow.Suspended || wsRow.EgressMode != string(v1.EgressModeDenyAll) {
		t.Fatalf("data-ns should be reported as suspended with DenyAll egress: %+v", wsRow)
	}
	auditWS := report.Rows[1]
	if auditWS.Kind != "Workspace" || auditWS.Namespace != "team-llm" {
		t.Fatalf("workspace row = %+v", auditWS)
	}
	if auditWS.Isolation != "Isolated" || auditWS.PodSecurity != "restricted" {
		t.Fatalf("isolation/psa = %q/%q", auditWS.Isolation, auditWS.PodSecurity)
	}
	if len(auditWS.Guarantees) != 1 || auditWS.Guarantees[0].Family != "h800-rdma" || auditWS.Guarantees[0].GuaranteedGPUs != 8 {
		t.Fatalf("guarantees = %+v", auditWS.Guarantees)
	}
	if auditWS.SpotBorrow != "h800-rdma:4" {
		t.Fatalf("spot = %q", auditWS.SpotBorrow)
	}
	if auditWS.AccessSubjects != 3 || auditWS.AccessActive != 2 {
		t.Fatalf("access = %d/%d, want 2/3", auditWS.AccessActive, auditWS.AccessSubjects)
	}
	if auditWS.AccessEarliestExpiry != fixedNow.Add(24*time.Hour).UTC().Format(time.RFC3339) {
		t.Fatalf("earliest access expiry = %q", auditWS.AccessEarliestExpiry)
	}
	if !slices.Contains(auditWS.Conditions, "Workspace/Ready: QueueDegraded") {
		t.Fatalf("conditions = %v", auditWS.Conditions)
	}
	if report.Anomalies == 0 {
		t.Fatal("expected anomalies for abnormal condition")
	}

	handles.out.Reset()
	if err := svc.Audit(ctx, AuditOptions{}); err != nil {
		t.Fatalf("Audit table: %v", err)
	}
	table := handles.out.String()
	for _, want := range []string{"KIND", "GUARANTEED", "CONDITIONS", "Workspace", "team-llm", "h800-rdma:8", "data-ns", "restricted"} {
		if !strings.Contains(table, want) {
			t.Fatalf("audit table missing %q:\n%s", want, table)
		}
	}

	handles.out.Reset()
	if err := svc.Audit(ctx, AuditOptions{Format: "json"}); err != nil {
		t.Fatalf("Audit json: %v", err)
	}
	var jsonReport AuditReport
	if err := json.Unmarshal(handles.out.Bytes(), &jsonReport); err != nil {
		t.Fatalf("unmarshal audit json: %v", err)
	}
	if len(jsonReport.Rows) != 2 || jsonReport.Anomalies != report.Anomalies {
		t.Fatalf("unexpected audit json: %+v", jsonReport)
	}

	handles.out.Reset()
	if err := svc.Audit(ctx, AuditOptions{Format: "csv"}); err != nil {
		t.Fatalf("Audit csv: %v", err)
	}
	records, err := csv.NewReader(bytes.NewReader(handles.out.Bytes())).ReadAll()
	if err != nil {
		t.Fatalf("parse csv: %v", err)
	}
	if len(records) != 3 {
		t.Fatalf("csv records = %d, want header + 2 rows:\n%s", len(records), handles.out.String())
	}
	if !slices.Equal(records[0], auditHeaders) {
		t.Fatalf("csv header = %v, want %v", records[0], auditHeaders)
	}
	if records[1][0] != "Workspace" || records[2][0] != "Workspace" {
		t.Fatalf("unexpected csv rows: %v", records)
	}

	if err := svc.Audit(ctx, AuditOptions{Format: "xml"}); err == nil {
		t.Fatal("expected error for unsupported audit format")
	}
}
