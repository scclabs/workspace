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
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

var fixedNow = time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

func newFullTestService(
	t *testing.T,
	kubeObjs []runtime.Object,
	ctrlObjs []ctrlclient.Object,
) (*Service, *fake.Clientset, ctrlclient.Client, *bytes.Buffer, *bytes.Buffer) {
	t.Helper()
	scheme, err := NewClientScheme()
	if err != nil {
		t.Fatalf("NewClientScheme: %v", err)
	}
	ctrlCl := ctrlfake.NewClientBuilder().WithScheme(scheme).WithObjects(ctrlObjs...).Build()

	accNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   naming.AccountsNamespace,
			Labels: map[string]string{naming.LabelIdentity: naming.IdentityAccounts},
		},
	}
	mgrNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   naming.ManagersNamespace,
			Labels: map[string]string{naming.LabelIdentity: naming.IdentityManagers},
		},
	}
	allKube := append([]runtime.Object{accNS, mgrNS}, kubeObjs...)
	kube := fake.NewClientset(allKube...)

	kube.PrependReactor("create", "serviceaccounts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca, ok := action.(k8stesting.CreateAction)
		if !ok || action.GetSubresource() != "token" {
			return false, nil, nil
		}
		tr := ca.GetObject().(*authnv1.TokenRequest).DeepCopy()
		exp := int64(3600)
		if tr.Spec.ExpirationSeconds != nil {
			exp = *tr.Spec.ExpirationSeconds
		}
		tr.Status.Token = "jwt-declarative-token"
		tr.Status.ExpirationTimestamp = metav1.NewTime(fixedNow.Add(time.Duration(exp) * time.Second))
		return true, tr, nil
	})
	kube.PrependReactor("create", "selfsubjectreviews", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		return true, &authnv1.SelfSubjectReview{
			Status: authnv1.SelfSubjectReviewStatus{
				UserInfo: authnv1.UserInfo{Username: "platform-admin"},
			},
		}, nil
	})

	outBuf := &bytes.Buffer{}
	errBuf := &bytes.Buffer{}
	svc := &Service{
		Clients: &Clients{
			Kube: kube,
			WS:   NewCtrlWorkspaceReader(ctrlCl),
			Ctrl: ctrlCl,
			Endpoint: ClusterEndpoint{
				ClusterName: "bz1-dev1",
				Server:      "https://api.bz1-dev1.example.com:6443",
				CAData:      []byte("FAKE-CA"),
			},
		},
		AccountsNS:      naming.AccountsNamespace,
		ManagersNS:      naming.ManagersNamespace,
		PlatformNS:      platform.DefaultNamespace,
		Out:             outBuf,
		Err:             errBuf,
		Now:             func() time.Time { return fixedNow },
		PollInterval:    2 * time.Millisecond,
		ConvergeTimeout: 30 * time.Millisecond,
	}
	return svc, kube, ctrlCl, outBuf, errBuf
}

func fullDiscoveryResources() []*metav1.APIResourceList {
	wsRes := make([]metav1.APIResource, 0, len(expectedWorkspaceCRDs))
	for _, name := range expectedWorkspaceCRDs {
		wsRes = append(wsRes, metav1.APIResource{Name: name})
	}
	return []*metav1.APIResourceList{
		{
			GroupVersion: v1.GroupVersion.String(),
			APIResources: wsRes,
		},
		{
			GroupVersion: kf.KueueGroupVersion.String(),
			APIResources: []metav1.APIResource{
				{Name: "resourceflavors", Kind: "ResourceFlavor"},
				{Name: "clusterqueues", Kind: "ClusterQueue"},
				{Name: "localqueues", Kind: "LocalQueue"},
				{Name: "cohorts", Kind: "Cohort"},
			},
		},
		{
			GroupVersion: "cilium.io/v2",
			APIResources: []metav1.APIResource{
				{Name: "ciliumnetworkpolicies", Kind: "CiliumNetworkPolicy"},
			},
		},
		{
			GroupVersion: "k8s.cni.cncf.io/v1beta1",
			APIResources: []metav1.APIResource{
				{Name: "multi-networkpolicies", Kind: "MultiNetworkPolicy"},
			},
		},
	}
}

func makeComputeNode(name, gpuModel string, rdma bool, gpus int64, ready bool) *corev1.Node {
	status := corev1.ConditionTrue
	if !ready {
		status = corev1.ConditionFalse
	}
	rdmaStr := "false"
	if rdma {
		rdmaStr = "true"
	}
	alloc := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("64"),
		corev1.ResourceMemory: resource.MustParse("512Gi"),
	}
	if gpus > 0 {
		alloc["nvidia.com/gpu"] = *resource.NewQuantity(gpus, resource.DecimalSI)
	}
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			Labels: map[string]string{
				naming.LabelGPUModel:    gpuModel,
				naming.LabelNetworkRDMA: rdmaStr,
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: alloc,
			Conditions: []corev1.NodeCondition{{
				Type:   corev1.NodeReady,
				Status: status,
			}},
		},
	}
}

func TestVersionAndCompletionCommands(t *testing.T) {
	origVer, origCommit, origDate := Version, GitCommit, BuildDate
	t.Cleanup(func() {
		Version, GitCommit, BuildDate = origVer, origCommit, origDate
	})
	Version = "0.24.0-test"
	GitCommit = "abc1234"
	BuildDate = "2026-12-07T00:00:00Z"

	// Offline loader MUST NOT be invoked by version or completion.
	offlineLoader := func(*KubeFlags) (*Clients, error) {
		return nil, errors.New("loader must not be called offline")
	}

	var out, errOut bytes.Buffer
	cmd := NewRootCmd(&out, &errOut, offlineLoader)
	cmd.SetArgs([]string{"version"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("version command failed: %v", err)
	}
	got := out.String()
	for _, want := range []string{"0.24.0-test", "abc1234", "2026-12-07T00:00:00Z"} {
		if !strings.Contains(got, want) {
			t.Fatalf("expected version output to contain %q, got:\n%s", want, got)
		}
	}

	// --short
	out.Reset()
	cmd = NewRootCmd(&out, &errOut, offlineLoader)
	cmd.SetArgs([]string{"version", "--short"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("version --short failed: %v", err)
	}
	if strings.TrimSpace(out.String()) != "0.24.0-test" {
		t.Fatalf("unexpected --short output: %q", out.String())
	}

	// -o json & -o yaml
	out.Reset()
	cmd = NewRootCmd(&out, &errOut, offlineLoader)
	cmd.SetArgs([]string{"version", "-o", "json"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("version -o json failed: %v", err)
	}
	var vi VersionInfo
	if err := json.Unmarshal(out.Bytes(), &vi); err != nil {
		t.Fatalf("unmarshal version JSON: %v", err)
	}
	if vi.Version != "0.24.0-test" || vi.GitCommit != "abc1234" {
		t.Fatalf("unexpected VersionInfo JSON: %+v", vi)
	}

	out.Reset()
	cmd = NewRootCmd(&out, &errOut, offlineLoader)
	cmd.SetArgs([]string{"version", "-o", "yaml"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("version -o yaml failed: %v", err)
	}
	if !strings.Contains(out.String(), "version: 0.24.0-test") {
		t.Fatalf("unexpected version YAML:\n%s", out.String())
	}

	// Shell completions
	for _, shell := range []string{"bash", "zsh", "fish", "powershell"} {
		out.Reset()
		cmd = NewRootCmd(&out, &errOut, offlineLoader)
		cmd.SetArgs([]string{"completion", shell})
		if err := cmd.Execute(); err != nil {
			t.Fatalf("completion %s failed: %v", shell, err)
		}
		if out.Len() < 100 {
			t.Fatalf("expected non-trivial completion output for %s, got %d bytes", shell, out.Len())
		}
	}

	out.Reset()
	cmd = NewRootCmd(&out, &errOut, offlineLoader)
	cmd.SetArgs([]string{"completion", "tcsh"})
	if err := cmd.Execute(); err == nil {
		t.Fatal("expected unsupported shell tcsh to fail")
	}
}

func TestCapacityDashboardReadyDegradedOversubscribed(t *testing.T) {
	ctx := context.Background()
	hotSpareOne := int32(1)
	platformCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      platform.ConfigMapName,
			Namespace: platform.DefaultNamespace,
		},
		Data: map[string]string{
			platform.ConfigKey: "defaultHotSpareNodes: 1\ncompute:\n  defaultTopologyLevels: [topology.kubernetes.io/zone, kubernetes.io/hostname]\n",
		},
	}

	h800Pool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "h800-pool"},
		Spec: v1.ResourcePoolSpec{
			GPUModel:       "h800",
			RDMA:           true,
			HotSpareNodes:  &hotSpareOne,
			TopologyLevels: []string{"nvidia.com/superpod-su", "kubernetes.io/hostname"},
		},
		Status: v1.ResourcePoolStatus{
			Phase:              phaseRunning,
			SchedulableNodes:   3,
			HealthyNodes:       3,
			TotalNodes:         3,
			AllocatedGPU:       8,
			FreeGPU:            16,
			TotalGPU:           24,
			ReclaimableSpotGPU: 4,
			HotSpareGPU:        8,
		},
	}
	rtxPool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "rtx-5090-pool"},
		Spec: v1.ResourcePoolSpec{
			GPUModel: "5090",
		},
		Status: v1.ResourcePoolStatus{
			Phase:            phaseRunning,
			SchedulableNodes: 1,
			HealthyNodes:     1,
			TotalNodes:       1,
			AllocatedGPU:     0,
			FreeGPU:          4,
			TotalGPU:         4,
		},
	}
	nq := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "team-llm"},
		Spec: v1.NamespaceQueueSpec{
			WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
				Guarantees: []v1.WorkspaceComputeQuota{{
					GPUModel:       "h800",
					RDMA:           true,
					GuaranteedGPUs: 8,
				}},
			},
		},
	}

	kubeObjs := []runtime.Object{
		platformCM,
		makeComputeNode("gpu-1", "h800", true, 8, true),
		makeComputeNode("gpu-2", "h800", true, 8, true),
		makeComputeNode("gpu-3", "h800", true, 8, true),
		makeComputeNode("rtx-1", "5090", false, 4, true),
	}
	svc, kube, ctrlCl, outBuf, _ := newFullTestService(t, kubeObjs, []ctrlclient.Object{h800Pool, rtxPool, nq})

	// Ready case: 24 schedulable - 8 hotSpare - 8 reserved = 8 sellable / 8 elastic.
	if err := svc.Capacity(ctx, CapacityOptions{}); err != nil {
		t.Fatalf("Capacity table: %v", err)
	}
	tableOut := outBuf.String()
	for _, want := range []string{
		"POOL", "NODES (SCHED/HEALTHY/TOTAL)", "GPU (ALLOC/FREE/TOTAL)", "RECLAIMABLE_SPOT", "HOT_SPARE", "TOPOLOGY",
		"h800-pool", "3/3/3", "8/16/24", "ws-topo-h800-pool",
		"rtx-5090-pool", naming.DefaultClusterTopologyName,
		"FLAVOR", "SCHEDULABLE_GPU", "RESERVED_GUARANTEED", "SELLABLE_GUARANTEE", "COHORT_ELASTIC", "SHORTFALL",
		"h800-rdma", "Cluster Invariant: Ready (InvariantHeld)",
	} {
		if !strings.Contains(tableOut, want) {
			t.Fatalf("capacity output missing %q:\n%s", want, tableOut)
		}
	}

	// JSON & YAML output
	outBuf.Reset()
	if err := svc.Capacity(ctx, CapacityOptions{Output: "json"}); err != nil {
		t.Fatalf("Capacity json: %v", err)
	}
	var report CapacityReport
	if err := json.Unmarshal(outBuf.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal capacity json: %v", err)
	}
	if report.Invariant.Phase != phaseReady || !report.Invariant.Held || len(report.ResourcePools) != 2 {
		t.Fatalf("unexpected capacity report: %+v", report)
	}

	outBuf.Reset()
	if err := svc.Capacity(ctx, CapacityOptions{Output: "yaml"}); err != nil {
		t.Fatalf("Capacity yaml: %v", err)
	}
	var yamlReport CapacityReport
	if err := yaml.Unmarshal(outBuf.Bytes(), &yamlReport); err != nil {
		t.Fatalf("unmarshal capacity yaml: %v", err)
	}
	if yamlReport.Invariant.Phase != phaseReady {
		t.Fatalf("unexpected yaml report: %+v", yamlReport)
	}

	// Degraded case: mark 2 of 3 H800 nodes NotReady -> 8 schedulable GPUs == 8 reserved, 8 hot-spare shortfall.
	for _, nName := range []string{"gpu-2", "gpu-3"} {
		n, err := kube.CoreV1().Nodes().Get(ctx, nName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get node %s: %v", nName, err)
		}
		n.Status.Conditions[0].Status = corev1.ConditionFalse
		if _, err := kube.CoreV1().Nodes().Update(ctx, n, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("update node %s: %v", nName, err)
		}
	}
	outBuf.Reset()
	if err := svc.Capacity(ctx, CapacityOptions{}); err != nil {
		t.Fatalf("Capacity degraded: %v", err)
	}
	if !strings.Contains(outBuf.String(), "Cluster Invariant: Degraded (HotSpareConsumed)") {
		t.Fatalf("expected Degraded invariant, got:\n%s", outBuf.String())
	}

	// Oversubscribed case: raise guarantee above 8 healthy GPUs.
	nqUpd := &v1.NamespaceQueue{}
	if err := ctrlCl.Get(ctx, types.NamespacedName{Name: "team-llm"}, nqUpd); err != nil {
		t.Fatalf("get nq: %v", err)
	}
	nqUpd.Spec.Guarantees[0].GuaranteedGPUs = 16
	if err := ctrlCl.Update(ctx, nqUpd); err != nil {
		t.Fatalf("update nq: %v", err)
	}
	outBuf.Reset()
	if err := svc.Capacity(ctx, CapacityOptions{}); err != nil {
		t.Fatalf("Capacity oversubscribed: %v", err)
	}
	if !strings.Contains(outBuf.String(), "Cluster Invariant: Oversubscribed (InsufficientHealthyCapacity)") {
		t.Fatalf("expected Oversubscribed invariant, got:\n%s", outBuf.String())
	}
}

func TestStatusSummaryAndDetail(t *testing.T) {
	ctx := context.Background()
	quotaBytes := int64(200) << 30 // 200Gi
	futureExp := metav1.NewTime(fixedNow.Add(48 * time.Hour))
	pastExp := metav1.NewTime(fixedNow.Add(-2 * time.Hour))

	wsA := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "team-llm",
			CreationTimestamp: metav1.NewTime(fixedNow.Add(-24 * time.Hour)),
		},
		Spec: v1.WorkspaceSpec{
			DisplayName: "LLM Research",
			ExpiresAt:   &futureExp,
			Compute:     &v1.WorkspaceComputeSpec{Cohort: "dept-ai"},
		},
		Status: v1.WorkspaceStatus{
			Phase:      phaseRunning,
			Namespace:  "team-llm",
			LocalQueue: "ondemand",
			Queues: []v1.QueueStatus{
				{Name: "ondemand", QueueClass: "OnDemand", ClusterQueue: "team-llm-ondemand", State: "Open"},
				{Name: "spot", QueueClass: "Spot", ClusterQueue: "team-llm-spot", State: "Open"},
			},
			AllocatedGPUs: map[string]int32{"h800-rdma": 8},
			Registry: &v1.WorkspaceRegistryStatus{
				Phase:             phaseReady,
				Project:           "team-llm",
				OCIPrefix:         "registry.example.com/team-llm",
				StorageQuotaBytes: &quotaBytes,
				PullSecret:        naming.RegistryPullSecretName,
				PushSecret:        naming.RegistryPushSecretName,
				ConsoleURL:        "https://registry.example.com/harbor/projects/1",
			},
			Observability: &v1.WorkspaceObservabilityStatus{
				MetricsURL:        "https://metrics.example.com/ns/team-llm/prometheus",
				GrafanaURL:        "https://grafana.example.com/?orgId=7",
				GrafanaOrgID:      7,
				LogsURL:           "https://logs.example.com/ns/team-llm",
				CredentialsSecret: "metrics-credentials",
			},
			Conditions: []metav1.Condition{
				{Type: v1.ConditionReady, Status: metav1.ConditionTrue, Reason: phaseReady},
				{Type: v1.ConditionNamespace, Status: metav1.ConditionTrue, Reason: "Active"},
			},
		},
	}
	wsB := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-exp"},
		Spec: v1.WorkspaceSpec{
			Suspend:       true,
			SuspendPolicy: v1.SuspendPolicyHoldAndDrain,
			ExpiresAt:     &pastExp,
		},
		Status: v1.WorkspaceStatus{
			Phase:     statusSuspended,
			Namespace: "team-exp",
			Conditions: []metav1.Condition{
				{Type: v1.ConditionReady, Status: metav1.ConditionTrue, Reason: phaseReady},
				{Type: v1.ConditionExpired, Status: metav1.ConditionTrue, Reason: statusExpired, Message: "workspace TTL elapsed"},
			},
		},
	}

	wsC := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-ttl-only"},
		Spec: v1.WorkspaceSpec{
			Suspend:   false,
			ExpiresAt: &pastExp,
		},
		Status: v1.WorkspaceStatus{
			Phase:     statusSuspended,
			Namespace: "team-ttl-only",
			Conditions: []metav1.Condition{
				{Type: v1.ConditionReady, Status: metav1.ConditionTrue, Reason: phaseReady},
				{Type: v1.ConditionExpired, Status: metav1.ConditionTrue, Reason: "WorkspaceExpired", Message: "workspace expired"},
			},
		},
	}

	svc, _, _, outBuf, _ := newFullTestService(t, nil, []ctrlclient.Object{wsA, wsB, wsC})

	// Summary table (omitted workspace)
	if err := svc.Status(ctx, StatusOptions{}); err != nil {
		t.Fatalf("Status summary: %v", err)
	}
	summary := outBuf.String()
	for _, want := range []string{
		"NAME", "NAMESPACE", "PHASE", "READY", "SUSPENDED", "QUEUES", "ALLOC_GPU", "REGISTRY", "EXPIRES",
		"team-llm", "Running", "ondemand(Open),spot(Open)", "h800-rdma=8", "Ready",
		"team-exp", "Suspended", "true (HoldAndDrain)", "(expired)",
		"team-ttl-only",
	} {
		if !strings.Contains(summary, want) {
			t.Fatalf("status summary missing %q:\n%s", want, summary)
		}
	}
	for line := range strings.SplitSeq(summary, "\n") {
		if strings.HasPrefix(line, "team-ttl-only") && !strings.Contains(line, "true") {
			t.Fatalf("expected expired-only workspace summary row to report SUSPENDED=true, got: %q", line)
		}
	}

	// Single workspace detailed view for expired-only workspace reports Suspended: true
	outBuf.Reset()
	if err := svc.Status(ctx, StatusOptions{Workspace: "team-ttl-only"}); err != nil {
		t.Fatalf("Status detail expired-only: %v", err)
	}
	if !strings.Contains(outBuf.String(), "Suspended:      true (policy=Hold)") {
		t.Fatalf("expected expired-only workspace detail to report Suspended: true, got:\n%s", outBuf.String())
	}

	// Single workspace detailed view
	outBuf.Reset()
	if err := svc.Status(ctx, StatusOptions{Workspace: "team-llm"}); err != nil {
		t.Fatalf("Status detail: %v", err)
	}
	detail := outBuf.String()
	for _, want := range []string{
		"Name:           team-llm",
		"DisplayName:    LLM Research",
		"Phase:          Running",
		"Suspended:      false (policy=Hold)",
		"Cohort:         dept-ai",
		"h800-rdma=8",
		"team-llm-ondemand",
		"registry.example.com/team-llm",
		"200Gi",
		"https://metrics.example.com/ns/team-llm/prometheus",
		"https://grafana.example.com/?orgId=7 (orgId=7)",
		"https://logs.example.com/ns/team-llm",
		"NamespaceReady",
	} {
		if !strings.Contains(detail, want) {
			t.Fatalf("status detail missing %q:\n%s", want, detail)
		}
	}

	// JSON output
	outBuf.Reset()
	if err := svc.Status(ctx, StatusOptions{Workspace: "team-llm", Output: "json"}); err != nil {
		t.Fatalf("Status detail json: %v", err)
	}
	var decoded v1.Workspace
	if err := json.Unmarshal(outBuf.Bytes(), &decoded); err != nil {
		t.Fatalf("unmarshal workspace json: %v", err)
	}
	if decoded.Name != "team-llm" || decoded.Status.Observability.LogsURL != "https://logs.example.com/ns/team-llm" {
		t.Fatalf("unexpected decoded workspace: %+v", decoded)
	}
}

func TestSuspendAndResumeWorkspaceAndStandaloneNamespace(t *testing.T) {
	ctx := context.Background()
	isCtrl := true
	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-llm"}}
	standaloneNQ := &v1.NamespaceQueue{ObjectMeta: metav1.ObjectMeta{Name: "ns-mod"}}
	standaloneQuota := &v1.NamespaceQuota{ObjectMeta: metav1.ObjectMeta{Name: "ns-mod"}}
	queueOnlyNQ := &v1.NamespaceQueue{ObjectMeta: metav1.ObjectMeta{Name: "ns-qonly"}}
	ownedNQ := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-llm",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: v1.GroupVersion.String(),
				Kind:       naming.OwnerKindWorkspace,
				Name:       "team-llm",
				Controller: &isCtrl,
			}},
		},
	}

	svc, _, ctrlCl, outBuf, _ := newFullTestService(t, nil, []ctrlclient.Object{
		ws, standaloneNQ, standaloneQuota, queueOnlyNQ, ownedNQ,
	})

	// Mutual exclusivity & missing args
	if err := svc.Suspend(ctx, SuspendOptions{Workspace: "team-llm", Namespace: "ns-mod"}); err == nil {
		t.Fatal("expected error when both workspace and namespace set")
	}
	if err := svc.Suspend(ctx, SuspendOptions{}); err == nil {
		t.Fatal("expected error when neither workspace nor namespace set")
	}

	// Workspace suspend without --drain preserves suspendPolicy
	if err := svc.Suspend(ctx, SuspendOptions{Workspace: "team-llm"}); err != nil {
		t.Fatalf("Suspend ws hold: %v", err)
	}
	gotWS := &v1.Workspace{}
	_ = ctrlCl.Get(ctx, types.NamespacedName{Name: "team-llm"}, gotWS)
	if !gotWS.Spec.Suspend || gotWS.Spec.SuspendPolicy == v1.SuspendPolicyHoldAndDrain {
		t.Fatalf("expected suspend=true without HoldAndDrain, got %+v", gotWS.Spec)
	}

	// Workspace suspend with --drain sets HoldAndDrain
	if err := svc.Suspend(ctx, SuspendOptions{Workspace: "team-llm", Drain: true}); err != nil {
		t.Fatalf("Suspend ws drain: %v", err)
	}
	_ = ctrlCl.Get(ctx, types.NamespacedName{Name: "team-llm"}, gotWS)
	if !gotWS.Spec.Suspend || gotWS.Spec.SuspendPolicy != v1.SuspendPolicyHoldAndDrain {
		t.Fatalf("expected suspend=true and HoldAndDrain, got %+v", gotWS.Spec)
	}

	// Workspace resume
	if err := svc.Resume(ctx, ResumeOptions{Workspace: "team-llm"}); err != nil {
		t.Fatalf("Resume ws: %v", err)
	}
	_ = ctrlCl.Get(ctx, types.NamespacedName{Name: "team-llm"}, gotWS)
	if gotWS.Spec.Suspend {
		t.Fatal("expected ws suspend=false after resume")
	}

	// Standalone namespace suspend with --drain updates both NamespaceQueue and NamespaceQuota
	outBuf.Reset()
	if err := svc.Suspend(ctx, SuspendOptions{Namespace: "ns-mod", Drain: true}); err != nil {
		t.Fatalf("Suspend standalone ns: %v", err)
	}
	gotNQ := &v1.NamespaceQueue{}
	gotQuota := &v1.NamespaceQuota{}
	_ = ctrlCl.Get(ctx, types.NamespacedName{Name: "ns-mod"}, gotNQ)
	_ = ctrlCl.Get(ctx, types.NamespacedName{Name: "ns-mod"}, gotQuota)
	if !gotNQ.Spec.Suspend || gotNQ.Spec.SuspendPolicy != v1.SuspendPolicyHoldAndDrain || !gotQuota.Spec.Suspend {
		t.Fatalf("expected both NamespaceQueue (HoldAndDrain) and NamespaceQuota suspended, got nq=%+v quota=%+v", gotNQ.Spec, gotQuota.Spec)
	}

	// Standalone namespace resume updates both
	if err := svc.Resume(ctx, ResumeOptions{Namespace: "ns-mod"}); err != nil {
		t.Fatalf("Resume standalone ns: %v", err)
	}
	_ = ctrlCl.Get(ctx, types.NamespacedName{Name: "ns-mod"}, gotNQ)
	_ = ctrlCl.Get(ctx, types.NamespacedName{Name: "ns-mod"}, gotQuota)
	if gotNQ.Spec.Suspend || gotQuota.Spec.Suspend {
		t.Fatalf("expected both resumed, got nq=%+v quota=%+v", gotNQ.Spec, gotQuota.Spec)
	}

	// Standalone queue-only namespace succeeds without NamespaceQuota
	if err := svc.Suspend(ctx, SuspendOptions{Namespace: "ns-qonly"}); err != nil {
		t.Fatalf("Suspend queue-only ns: %v", err)
	}

	// Workspace-owned child CR via -n rejected
	if err := svc.Suspend(ctx, SuspendOptions{Namespace: "team-llm"}); err == nil {
		t.Fatal("expected error suspending Workspace-owned NamespaceQueue via -n")
	}
	// Missing standalone namespace fails
	if err := svc.Suspend(ctx, SuspendOptions{Namespace: "nonexistent"}); err == nil {
		t.Fatal("expected error when neither NamespaceQueue nor NamespaceQuota exists")
	}
	// Reserved namespace rejected
	if err := svc.Suspend(ctx, SuspendOptions{Namespace: "kube-system"}); err == nil {
		t.Fatal("expected reserved namespace to be rejected")
	}
}

func TestDoctorClusterHealthyDegradedAndFailing(t *testing.T) {
	ctx := context.Background()

	readyPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "workspace-controller-manager-0",
			Namespace: platform.DefaultNamespace,
			Labels:    map[string]string{"control-plane": "controller-manager"},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{{
				Type:   corev1.PodReady,
				Status: corev1.ConditionTrue,
			}},
		},
	}
	validCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      platform.ConfigMapName,
			Namespace: platform.DefaultNamespace,
		},
		Data: map[string]string{
			platform.ConfigKey: "defaultHotSpareNodes: 1\ninstanceTypes:\n  defaultPolicy: Strict\n",
		},
	}
	healthyPool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "h800-pool"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true},
		Status: v1.ResourcePoolStatus{
			Phase:        phaseRunning,
			HealthyNodes: 2,
			TotalNodes:   2,
			Conditions:   []metav1.Condition{{Type: v1.ConditionPoolCapacity, Status: metav1.ConditionTrue, Reason: "Observed"}},
		},
	}
	readyWS := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-ok"},
		Status: v1.WorkspaceStatus{
			Phase:      phaseRunning,
			Namespace:  "team-ok",
			Conditions: []metav1.Condition{{Type: v1.ConditionReady, Status: metav1.ConditionTrue, Reason: phaseReady}},
		},
	}
	nq := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "team-ok"},
		Spec: v1.NamespaceQueueSpec{
			WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
				Guarantees: []v1.WorkspaceComputeQuota{{GPUModel: "h800", RDMA: true, GuaranteedGPUs: 8}},
			},
		},
	}
	wlPath := "/mutate-workload"
	podPath := "/mutate--v1-pod"
	healthyWebhook := &admissionregistrationv1.MutatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "00-workspace-mutating-webhook-configuration",
			Labels: map[string]string{"app.kubernetes.io/name": "workspace"},
		},
		Webhooks: []admissionregistrationv1.MutatingWebhook{
			{
				Name: "00-mworkload.workspace.scclabs.dev",
				ClientConfig: admissionregistrationv1.WebhookClientConfig{
					CABundle: []byte("fake-ca-cert"),
					Service:  &admissionregistrationv1.ServiceReference{Namespace: platform.DefaultNamespace, Name: "workspace-webhook-service", Path: &wlPath},
				},
			},
			{
				Name: "01-mpod.workspace.scclabs.dev",
				ClientConfig: admissionregistrationv1.WebhookClientConfig{
					CABundle: []byte("fake-ca-cert"),
					Service:  &admissionregistrationv1.ServiceReference{Namespace: platform.DefaultNamespace, Name: "workspace-webhook-service", Path: &podPath},
				},
			},
		},
	}
	healthyVAP := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "workspace-tenant-policy",
			Labels: map[string]string{"app.kubernetes.io/name": "workspace"},
		},
	}
	healthyVAPBinding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "workspace-tenant-policy-binding",
			Labels: map[string]string{"app.kubernetes.io/name": "workspace"},
		},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName: "workspace-tenant-policy",
		},
	}

	// 1. Healthy cluster
	svc, kube, _, outBuf, _ := newFullTestService(t,
		[]runtime.Object{
			readyPod,
			validCM,
			healthyWebhook,
			healthyVAP,
			healthyVAPBinding,
			makeComputeNode("gpu-1", "h800", true, 8, true),
			makeComputeNode("gpu-2", "h800", true, 8, true),
		},
		[]ctrlclient.Object{healthyPool, readyWS, nq},
	)
	kube.Discovery().(*fakediscovery.FakeDiscovery).Resources = fullDiscoveryResources()

	if err := svc.Doctor(ctx, DoctorOptions{}); err != nil {
		t.Fatalf("expected healthy cluster doctor to pass, got err=%v\n%s", err, outBuf.String())
	}
	if strings.Contains(outBuf.String(), "[FAIL]") || strings.Contains(outBuf.String(), "[WARN]") {
		t.Fatalf("expected all PASS on healthy cluster, got:\n%s", outBuf.String())
	}

	// 2. Degraded cluster (warnings only -> exit nil)
	degradedPool := healthyPool.DeepCopy()
	degradedPool.Status.Phase = phaseDegraded
	degradedPool.Status.HealthyNodes = 1
	expiredWS := readyWS.DeepCopy()
	expiredWS.Status.Conditions = append(expiredWS.Status.Conditions, metav1.Condition{
		Type:    v1.ConditionExpired,
		Status:  metav1.ConditionTrue,
		Reason:  statusExpired,
		Message: "expired",
	})
	svcWarn, kubeWarn, _, outWarn, _ := newFullTestService(t,
		[]runtime.Object{
			readyPod,
			validCM,
			makeComputeNode("gpu-1", "h800", true, 8, true),
			makeComputeNode("gpu-2", "h800", true, 8, false),
		},
		[]ctrlclient.Object{degradedPool, expiredWS, nq},
	)
	// Only workspace CRDs + Kueue installed (no Cilium / MultiNetworkPolicy)
	kubeWarn.Discovery().(*fakediscovery.FakeDiscovery).Resources = fullDiscoveryResources()[:2]
	if err := svcWarn.Doctor(ctx, DoctorOptions{}); err != nil {
		t.Fatalf("expected degraded cluster (WARN only) to exit 0, got %v\n%s", err, outWarn.String())
	}
	for _, want := range []string{"[WARN] cilium-cni", "[WARN] multus-multinetworkpolicy", "[WARN] cluster-capacity", "[WARN] resourcepools", "[WARN] workspaces-expired"} {
		if !strings.Contains(outWarn.String(), want) {
			t.Fatalf("expected %q in degraded doctor output:\n%s", want, outWarn.String())
		}
	}

	// 3. Failing cluster (returns ExitCodeError{Code: 1})
	badCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      platform.ConfigMapName,
			Namespace: platform.DefaultNamespace,
		},
		Data: map[string]string{
			platform.ConfigKey: "instanceTypes:\n  defaultPolicy: InvalidPolicy\n",
		},
	}
	failedWS := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-broken"},
		Status: v1.WorkspaceStatus{
			Phase:      "Failed",
			Conditions: []metav1.Condition{{Type: v1.ConditionReady, Status: metav1.ConditionFalse, Reason: "ChildConflict"}},
		},
	}
	oversubNQ := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "team-broken"},
		Spec: v1.NamespaceQueueSpec{
			WorkspaceComputeSpec: v1.WorkspaceComputeSpec{
				Guarantees: []v1.WorkspaceComputeQuota{{GPUModel: "h800", RDMA: true, GuaranteedGPUs: 32}},
			},
		},
	}
	svcFail, _, _, outFail, _ := newFullTestService(t,
		[]runtime.Object{badCM, makeComputeNode("gpu-1", "h800", true, 8, true)},
		[]ctrlclient.Object{failedWS, oversubNQ},
	)
	err := svcFail.Doctor(ctx, DoctorOptions{Output: "json"})
	exitErr, ok := errors.AsType[*ExitCodeError](err)
	if !ok || exitErr.Code != 1 {
		t.Fatalf("expected ExitCodeError{Code: 1}, got %v", err)
	}
	var report DoctorReport
	if decErr := json.Unmarshal(outFail.Bytes(), &report); decErr != nil {
		t.Fatalf("unmarshal doctor JSON: %v", decErr)
	}
	if report.Failed < 4 {
		t.Fatalf("expected multiple FAIL checks (manager-pods, crds, platform-config, cluster-capacity, workspaces), got %+v", report)
	}
}

func TestDoctorTargetHealthyMislabeledDegradedAndConflicts(t *testing.T) {
	ctx := context.Background()

	// 1. Healthy Workspace target
	healthyNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-ok",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-ok",
				naming.LabelSecurityPolicy:     naming.SecurityPolicyEnforce,
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
				naming.LabelWebhookMutate:      "true",
				naming.LabelKueueManaged:       "true",
				naming.LabelDefaultQueue:       "ondemand",
				naming.LabelNetworkIsolated:    "true",
			},
		},
	}
	healthySecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.RegistryPullSecretName,
			Namespace: "team-ok",
			Annotations: map[string]string{
				naming.AnnotationRobotExpiresAt: fixedNow.Add(30 * 24 * time.Hour).Format(time.RFC3339),
			},
		},
	}
	healthyWS := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-ok"},
		Status: v1.WorkspaceStatus{
			Phase:     phaseRunning,
			Namespace: "team-ok",
			Queues:    []v1.QueueStatus{{Name: "ondemand", ClusterQueue: "team-ok-ondemand", State: "Open"}},
			Registry: &v1.WorkspaceRegistryStatus{
				Phase:      phaseReady,
				PullSecret: naming.RegistryPullSecretName,
			},
			Conditions: []metav1.Condition{
				{Type: v1.ConditionReady, Status: metav1.ConditionTrue, Reason: phaseReady},
			},
		},
	}
	healthyLQ := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": kf.KueueGroupVersion.String(),
			"kind":       "LocalQueue",
			"metadata":   map[string]any{"name": "ondemand", "namespace": "team-ok"},
		},
	}
	healthyCQ := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": kf.KueueGroupVersion.String(),
			"kind":       "ClusterQueue",
			"metadata":   map[string]any{"name": "team-ok-ondemand"},
		},
	}

	svcOK, _, _, outOK, _ := newFullTestService(t,
		[]runtime.Object{healthyNS, healthySecret},
		[]ctrlclient.Object{healthyWS, healthyLQ, healthyCQ},
	)
	if err := svcOK.Doctor(ctx, DoctorOptions{Workspace: "team-ok"}); err != nil {
		t.Fatalf("expected healthy target doctor to pass, got %v\n%s", err, outOK.String())
	}
	if strings.Contains(outOK.String(), "[FAIL]") || strings.Contains(outOK.String(), "[WARN]") {
		t.Fatalf("expected all PASS for healthy workspace, got:\n%s", outOK.String())
	}

	// 2. Mislabeled standalone namespace: security-policy=enforce WITHOUT instance-type-policy,
	//    kueue-managed=true without default-queue/webhook-mutate, and NamespaceAccess without access-enabled=true.
	mislabeledNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "bad-labels",
			Labels: map[string]string{
				naming.LabelSecurityPolicy: naming.SecurityPolicyEnforce,
				naming.LabelKueueManaged:   "true",
			},
		},
	}
	naUnopted := &v1.NamespaceAccess{
		ObjectMeta: metav1.ObjectMeta{Name: "bad-labels"},
		Status: v1.NamespaceAccessStatus{
			Accounts: []v1.NamespaceAccessAccountStatus{{Name: "old-bot", State: statusExpired}},
			Conditions: []metav1.Condition{{
				Type:    v1.ConditionReady,
				Status:  metav1.ConditionFalse,
				Reason:  "AccessNotEnabled",
				Message: "namespace requires access-enabled=true",
			}},
		},
	}
	svcMis, _, _, outMis, _ := newFullTestService(t,
		[]runtime.Object{mislabeledNS},
		[]ctrlclient.Object{naUnopted},
	)
	err := svcMis.Doctor(ctx, DoctorOptions{Namespace: "bad-labels"})
	if exitErr, ok := errors.AsType[*ExitCodeError](err); !ok || exitErr.Code != 1 {
		t.Fatalf("expected mislabeled namespace doctor to exit 1, got %v", err)
	}
	for _, want := range []string{
		"[FAIL] governance-labels:instance-type-policy",
		"[FAIL] governance-labels:access-enabled",
		"[WARN] governance-labels:kueue-default-queue",
		"[WARN] namespaceaccess-expired-subjects",
		"[FAIL] kueue-queues",
	} {
		if !strings.Contains(outMis.String(), want) {
			t.Fatalf("mislabeled doctor output missing %q:\n%s", want, outMis.String())
		}
	}

	// 3. Degraded network conditions, conflicts, expired workspace, and expired Harbor secret
	conflictNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-bad",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-bad",
				naming.LabelSecurityPolicy:     naming.SecurityPolicyEnforce,
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
				naming.LabelWebhookMutate:      "true",
			},
		},
	}
	expiredSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.RegistryPullSecretName,
			Namespace: "team-bad",
			Annotations: map[string]string{
				naming.AnnotationRobotExpiresAt: fixedNow.Add(-1 * time.Hour).Format(time.RFC3339),
			},
		},
	}
	conflictWS := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-bad"},
		Status: v1.WorkspaceStatus{
			Phase:     "Failed",
			Namespace: "team-bad",
			Registry:  &v1.WorkspaceRegistryStatus{Phase: "Conflict", PullSecret: naming.RegistryPullSecretName},
			Conditions: []metav1.Condition{
				{Type: v1.ConditionReady, Status: metav1.ConditionFalse, Reason: reasonChildConflict, Message: "child owned elsewhere"},
				{Type: v1.ConditionRegistry, Status: metav1.ConditionFalse, Reason: reasonRegistryConflict, Message: "harbor conflict"},
				{Type: v1.ConditionExpired, Status: metav1.ConditionTrue, Reason: statusExpired, Message: "expired"},
			},
		},
	}
	degradedNN := &v1.NamespaceNetwork{
		ObjectMeta: metav1.ObjectMeta{Name: "team-bad"},
		Status: v1.NamespaceNetworkStatus{
			Conditions: []metav1.Condition{
				{Type: v1.ConditionReady, Status: metav1.ConditionTrue, Reason: reasonDegradedNoCilium, Message: "no cilium"},
				{Type: "RoCE", Status: metav1.ConditionTrue, Reason: reasonDegradedUnprotectedPodNetns, Message: "unprotected netns"},
			},
		},
	}
	svcBad, _, _, outBad, _ := newFullTestService(t,
		[]runtime.Object{conflictNS, expiredSecret},
		[]ctrlclient.Object{conflictWS, degradedNN},
	)
	err = svcBad.Doctor(ctx, DoctorOptions{Workspace: "team-bad"})
	if exitErr, ok := errors.AsType[*ExitCodeError](err); !ok || exitErr.Code != 1 {
		t.Fatalf("expected conflict target doctor to exit 1, got %v", err)
	}
	for _, want := range []string{
		"[FAIL] workspace/team-bad:conflict",
		"[WARN] workspace/team-bad:expired",
		"[WARN] namespacenetwork/team-bad:degraded",
		reasonDegradedNoCilium,
		reasonDegradedUnprotectedPodNetns,
		reasonChildConflict,
		reasonRegistryConflict,
		"[FAIL] harbor-pull-secret",
	} {
		if !strings.Contains(outBad.String(), want) {
			t.Fatalf("conflict doctor output missing %q:\n%s", want, outBad.String())
		}
	}
}

func TestDeclarativeNamespaceAccessCRUDAndOIDC(t *testing.T) {
	ctx := context.Background()
	nsObj := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "standalone-team",
			Labels: map[string]string{naming.LabelAccessEnabled: "true"},
		},
	}
	wsnSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.NamespaceAccountName("standalone-team", "alice"),
			Namespace: naming.AccountsNamespace,
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelOwnerKind:       naming.OwnerKindNamespaceAccess,
				naming.LabelAccessNamespace: "standalone-team",
				naming.LabelAccessRole:      naming.AccessRoleRunner,
			},
			Annotations: map[string]string{
				naming.AnnotationSubject: "alice",
			},
		},
	}
	isCtrl := true
	ownedNA := &v1.NamespaceAccess{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ws-managed",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: v1.GroupVersion.String(),
				Kind:       naming.OwnerKindWorkspace,
				Name:       "ws-managed",
				Controller: &isCtrl,
			}},
		},
	}
	ownedNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ws-managed"}}

	svc, _, ctrlCl, outBuf, errBuf := newFullTestService(t,
		[]runtime.Object{nsObj, ownedNS, wsnSA},
		[]ctrlclient.Object{ownedNA},
	)

	// Helper running Cobra root CLI against svc.Clients.
	runCLI := func(args ...string) (string, error) {
		var out, eOut bytes.Buffer
		root := NewRootCmd(&out, &eOut, func(*KubeFlags) (*Clients, error) {
			return svc.Clients, nil
		})
		root.SetArgs(args)
		err := root.Execute()
		return out.String(), err
	}

	// 1. Create ServiceAccount subject with --ttl and --issue via Service (uses deterministic fixedNow)
	if err := svc.CreateAccess(ctx, AccessCreateOptions{
		Subject:   "alice",
		Namespace: "standalone-team",
		Role:      naming.AccessRoleRunner,
		TTL:       24 * time.Hour,
		Issue:     true,
		Duration:  time.Hour,
		Stdout:    true,
	}); err != nil {
		t.Fatalf("CreateAccess -n alice with TTL+issue: %v (stderr=%s)", err, errBuf.String())
	}
	if !strings.Contains(outBuf.String(), "namespace: standalone-team") {
		t.Fatalf("expected kubeconfig stdout for standalone-team, got:\n%s", outBuf.String())
	}

	na := &v1.NamespaceAccess{}
	if err := ctrlCl.Get(ctx, types.NamespacedName{Name: "standalone-team"}, na); err != nil {
		t.Fatalf("get NamespaceAccess: %v", err)
	}
	if len(na.Spec.Subjects) != 1 || na.Spec.Subjects[0].Name != "alice" ||
		na.Spec.Subjects[0].Kind != v1.AccessSubjectKindServiceAccount ||
		na.Spec.Subjects[0].ExpiresAt == nil || !na.Spec.Subjects[0].ExpiresAt.Time.Equal(fixedNow.Add(24*time.Hour)) {
		t.Fatalf("unexpected created subject: %+v", na.Spec.Subjects)
	}

	// 2. Create OIDC User with --expires-at and Group via Cobra CLI
	if _, err := runCLI("access", "create", "alice@example.com", "-n", "standalone-team",
		"--kind", "User", "--role", "admin", "--expires-at", "2027-01-01T00:00:00Z"); err != nil {
		t.Fatalf("CLI create OIDC User: %v", err)
	}
	if _, err := runCLI("access", "create", "oidc:ml-team", "-n", "standalone-team",
		"--kind", "Group", "--role", "view"); err != nil {
		t.Fatalf("CLI create OIDC Group: %v", err)
	}

	// 3. List -n standalone-team displays SA plus OIDC User & Group
	listOut, err := runCLI("access", "list", "-n", "standalone-team")
	if err != nil {
		t.Fatalf("CLI access list -n: %v", err)
	}
	for _, want := range []string{"wsn-standalone-team-alice", "user:alice@example.com", "group:oidc:ml-team"} {
		if !strings.Contains(listOut, want) {
			t.Fatalf("access list -n missing %q:\n%s", want, listOut)
		}
	}

	// 4. Upsert existing subject updates role while preserving ExpiresAt
	if _, err := runCLI("access", "create", "alice", "-n", "standalone-team", "--role", "admin"); err != nil {
		t.Fatalf("CLI upsert alice: %v", err)
	}
	_ = ctrlCl.Get(ctx, types.NamespacedName{Name: "standalone-team"}, na)
	idx, err := findSubjectIndex(na.Spec.Subjects, v1.AccessSubjectKindServiceAccount, "alice")
	if err != nil || idx < 0 || na.Spec.Subjects[idx].Role != "admin" || na.Spec.Subjects[idx].ExpiresAt == nil {
		t.Fatalf("expected role updated to admin and expiresAt preserved, got err=%v subjects=%+v", err, na.Spec.Subjects)
	}

	// 5. set-role via CLI (including --kind filtering)
	if _, err := runCLI("access", "set-role", "alice", "-n", "standalone-team", "--kind", "ServiceAccount", "--role", "view"); err != nil {
		t.Fatalf("CLI set-role -n: %v", err)
	}
	_ = ctrlCl.Get(ctx, types.NamespacedName{Name: "standalone-team"}, na)
	idx, _ = findSubjectIndex(na.Spec.Subjects, v1.AccessSubjectKindServiceAccount, "alice")
	if na.Spec.Subjects[idx].Role != "view" {
		t.Fatalf("expected role=view after set-role, got %+v", na.Spec.Subjects)
	}
	// Wrong --kind must not match alice
	if _, err := runCLI("access", "set-role", "alice", "-n", "standalone-team", "--kind", "User", "--role", "admin"); err == nil {
		t.Fatal("expected set-role with mismatched --kind User for ServiceAccount alice to fail")
	}

	// 6. revoke increments revokeNonce (accounting for status.observedRevokeNonce keyed by (Kind, Name))
	na.Status.Accounts = []v1.NamespaceAccessAccountStatus{
		{Name: "alice", Kind: v1.AccessSubjectKindUser, ObservedRevokeNonce: 99},
		{Name: "alice", Kind: v1.AccessSubjectKindServiceAccount, ObservedRevokeNonce: 2},
	}
	_ = ctrlCl.Update(ctx, na)
	if _, err := runCLI("access", "revoke", "alice", "-n", "standalone-team"); err != nil {
		t.Fatalf("CLI revoke -n: %v", err)
	}
	_ = ctrlCl.Get(ctx, types.NamespacedName{Name: "standalone-team"}, na)
	idx, _ = findSubjectIndex(na.Spec.Subjects, v1.AccessSubjectKindServiceAccount, "alice")
	if gotNonce := na.Spec.Subjects[idx].RevokeNonce; gotNonce != 3 {
		t.Fatalf("expected revokeNonce=3 (ignoring User entry nonce=99), got %d", gotNonce)
	}
	// Revoking OIDC User is rejected
	if _, err := runCLI("access", "revoke", "alice@example.com", "-n", "standalone-team"); err == nil {
		t.Fatal("expected revoking User subject to be rejected")
	}

	// 7. suspend & resume via CLI
	if _, err := runCLI("access", "suspend", "alice", "-n", "standalone-team", "--kind", "ServiceAccount"); err != nil {
		t.Fatalf("CLI suspend -n: %v", err)
	}
	_ = ctrlCl.Get(ctx, types.NamespacedName{Name: "standalone-team"}, na)
	idx, _ = findSubjectIndex(na.Spec.Subjects, v1.AccessSubjectKindServiceAccount, "alice")
	if !na.Spec.Subjects[idx].Suspended {
		t.Fatal("expected alice suspended=true")
	}
	if _, err := runCLI("access", "resume", "alice", "-n", "standalone-team", "--kind", "ServiceAccount"); err != nil {
		t.Fatalf("CLI resume -n: %v", err)
	}
	_ = ctrlCl.Get(ctx, types.NamespacedName{Name: "standalone-team"}, na)
	idx, _ = findSubjectIndex(na.Spec.Subjects, v1.AccessSubjectKindServiceAccount, "alice")
	if na.Spec.Subjects[idx].Suspended {
		t.Fatal("expected alice suspended=false")
	}

	// 7b. Subject that is BOTH suspended=true AND expired MUST display Expired (matching controller precedence).
	pastExp := metav1.NewTime(fixedNow.Add(-time.Minute))
	eqExp := metav1.NewTime(fixedNow)
	if got := effectiveSubjectState(v1.NamespaceAccessSubject{Suspended: true, ExpiresAt: &pastExp}, fixedNow); got != statusExpired {
		t.Fatalf("effectiveSubjectState(suspended+past) = %q, want %q", got, statusExpired)
	}
	if got := effectiveSubjectState(v1.NamespaceAccessSubject{Suspended: true, ExpiresAt: &eqExp}, fixedNow); got != statusExpired {
		t.Fatalf("effectiveSubjectState(suspended+now) = %q, want %q", got, statusExpired)
	}
	na.Spec.Subjects = append(na.Spec.Subjects, v1.NamespaceAccessSubject{
		Kind:      v1.AccessSubjectKindUser,
		Name:      "expired-and-suspended@example.com",
		Role:      naming.AccessRoleView,
		Suspended: true,
		ExpiresAt: &pastExp,
	})
	if err := ctrlCl.Update(ctx, na); err != nil {
		t.Fatal(err)
	}
	outBuf.Reset()
	if err := svc.ListAccessFiltered(ctx, "", "standalone-team"); err != nil {
		t.Fatalf("ListAccessFiltered: %v", err)
	}
	var foundExpRow bool
	for line := range strings.SplitSeq(outBuf.String(), "\n") {
		if strings.Contains(line, "user:expired-and-suspended@example.com") {
			foundExpRow = true
			if !strings.Contains(line, statusExpired) || strings.Contains(line, statusSuspended) {
				t.Fatalf("expected expired+suspended external subject row to report Expired, got: %q", line)
			}
		}
	}
	if !foundExpRow {
		t.Fatalf("expected user:expired-and-suspended@example.com in list output:\n%s", outBuf.String())
	}
	// Clean up extra test subject via --kind User
	if _, err := runCLI("access", "delete", "expired-and-suspended@example.com", "-n", "standalone-team", "--kind", "User"); err != nil {
		t.Fatalf("CLI delete expired-and-suspended: %v", err)
	}

	// 8. delete removes alice while keeping OIDC User & Group
	if _, err := runCLI("access", "delete", "alice", "-n", "standalone-team", "--kind", "ServiceAccount"); err != nil {
		t.Fatalf("CLI delete -n: %v", err)
	}
	_ = ctrlCl.Get(ctx, types.NamespacedName{Name: "standalone-team"}, na)
	idx, _ = findSubjectIndex(na.Spec.Subjects, v1.AccessSubjectKindServiceAccount, "alice")
	if idx >= 0 || len(na.Spec.Subjects) != 2 {
		t.Fatalf("expected alice removed and 2 subjects remaining, got %+v", na.Spec.Subjects)
	}

	// 9. Guardrails & validation errors (including system:* rejection and --kind with -w)
	guardCases := [][]string{
		{"access", "create", "bob", "-w", "ws", "-n", "standalone-team"},
		{"access", "create", "bob"},
		{"access", "create", "bob", "-w", "ws", "--kind", "User"},
		{"access", "create", "bob", "-w", "ws", "--ttl", "1h"},
		{"access", "create", "bob", "-n", "standalone-team", "--name", "custom-sa"},
		{"access", "create", "bob", "-n", "standalone-team", "--ttl", "1h", "--expires-at", "2027-01-01T00:00:00Z"},
		{"access", "create", "bob", "-n", "standalone-team", "--kind", "User", "--issue"},
		{"access", "create", "system:admin", "-n", "standalone-team", "--kind", "User"},
		{"access", "create", "system:masters", "-n", "standalone-team", "--kind", "Group"},
		{"access", "create", "bob", "-n", "ws-managed"},
		{"access", "set-role", "bob", "-w", "ws", "-n", "standalone-team", "--role", "view"},
		{"access", "set-role", "bob", "-w", "ws", "--kind", "User", "--role", "view"},
		{"access", "revoke", "bob", "-w", "ws", "-n", "standalone-team"},
		{"access", "suspend", "bob", "-w", "ws", "-n", "standalone-team"},
		{"access", "suspend", "bob", "-w", "ws", "--kind", "User"},
		{"access", "resume", "bob", "-w", "ws", "-n", "standalone-team"},
		{"access", "resume", "bob", "-w", "ws", "--kind", "User"},
		{"access", "delete", "bob", "-w", "ws", "-n", "standalone-team"},
		{"access", "delete", "bob", "-w", "ws", "--kind", "User"},
	}
	for _, tc := range guardCases {
		if _, err := runCLI(tc...); err == nil {
			t.Fatalf("expected CLI guardrail failure for args %v", tc)
		}
	}

	// Sanitized SA collision in NamespaceAccess rejected (a.b vs a-b)
	if _, err := runCLI("access", "create", "a.b", "-n", "standalone-team"); err != nil {
		t.Fatalf("create a.b: %v", err)
	}
	if _, err := runCLI("access", "create", "a-b", "-n", "standalone-team"); err == nil {
		t.Fatal("expected sanitized SA collision between a.b and a-b to fail")
	}
}

func TestCLIWiringAndNamespaceRegistryDoctorChecks(t *testing.T) {
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-cli"},
		Status: v1.WorkspaceStatus{
			Phase:      phaseRunning,
			Namespace:  "team-cli",
			Conditions: []metav1.Condition{{Type: v1.ConditionReady, Status: metav1.ConditionTrue, Reason: phaseReady}},
		},
	}
	nsRegNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "ns-reg"},
	}
	nsReg := &v1.NamespaceRegistry{
		ObjectMeta: metav1.ObjectMeta{Name: registrySingletonName, Namespace: "ns-reg"},
		Status: v1.NamespaceRegistryStatus{
			WorkspaceRegistryStatus: v1.WorkspaceRegistryStatus{
				Phase:      phaseReady,
				PullSecret: naming.NamespaceRegistryPullSecretName,
			},
			Conditions: []metav1.Condition{{Type: v1.ConditionReady, Status: metav1.ConditionTrue, Reason: phaseReady}},
		},
	}
	soonSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.NamespaceRegistryPullSecretName,
			Namespace: "ns-reg",
			Annotations: map[string]string{
				naming.AnnotationRobotExpiresAt: fixedNow.Add(24 * time.Hour).Format(time.RFC3339),
			},
		},
	}

	svc, kube, ctrlCl, _, _ := newFullTestService(t,
		[]runtime.Object{nsRegNS, soonSecret},
		[]ctrlclient.Object{ws, nsReg},
	)
	runCLI := func(args ...string) (string, error) {
		var out, errOut bytes.Buffer
		root := NewRootCmd(&out, &errOut, func(*KubeFlags) (*Clients, error) {
			return svc.Clients, nil
		})
		root.SetArgs(args)
		err := root.Execute()
		return out.String(), err
	}

	if out, err := runCLI("status"); err != nil || !strings.Contains(out, "team-cli") {
		t.Fatalf("CLI status failed: err=%v out=%q", err, out)
	}
	if out, err := runCLI("capacity"); err != nil || !strings.Contains(out, "Cluster Invariant:") {
		t.Fatalf("CLI capacity failed: err=%v out=%q", err, out)
	}
	if _, err := runCLI("suspend", "team-cli", "--drain"); err != nil {
		t.Fatalf("CLI suspend failed: %v", err)
	}
	gotWS := &v1.Workspace{}
	_ = ctrlCl.Get(context.Background(), types.NamespacedName{Name: "team-cli"}, gotWS)
	if !gotWS.Spec.Suspend || gotWS.Spec.SuspendPolicy != v1.SuspendPolicyHoldAndDrain {
		t.Fatalf("CLI suspend did not patch workspace: %+v", gotWS.Spec)
	}
	if _, err := runCLI("resume", "team-cli"); err != nil {
		t.Fatalf("CLI resume failed: %v", err)
	}

	// Doctor on ns-reg catches expiring-soon Harbor pull secret as WARN (exit 0)
	if err := svc.Doctor(context.Background(), DoctorOptions{Namespace: "ns-reg"}); err != nil {
		t.Fatalf("expected expiring-soon secret to warn (exit 0), got %v", err)
	}
	if !strings.Contains(svc.Out.(*bytes.Buffer).String(), "[WARN] harbor-pull-secret") {
		t.Fatalf("expected [WARN] harbor-pull-secret, got:\n%s", svc.Out.(*bytes.Buffer).String())
	}

	// Deleting expected Harbor pull secret causes doctor FAIL (exit 1)
	_ = kube.CoreV1().Secrets("ns-reg").Delete(context.Background(), naming.NamespaceRegistryPullSecretName, metav1.DeleteOptions{})
	svc.Out.(*bytes.Buffer).Reset()
	err := svc.Doctor(context.Background(), DoctorOptions{Namespace: "ns-reg"})
	if exitErr, ok := errors.AsType[*ExitCodeError](err); !ok || exitErr.Code != 1 {
		t.Fatalf("expected missing Harbor pull secret to exit 1, got %v", err)
	}
	if !strings.Contains(svc.Out.(*bytes.Buffer).String(), "[FAIL] harbor-pull-secret") {
		t.Fatalf("expected [FAIL] harbor-pull-secret, got:\n%s", svc.Out.(*bytes.Buffer).String())
	}
}

func TestWriteKubeconfigFileAtomicAndSymlinkSafe(t *testing.T) {
	dir := t.TempDir()
	outPath := filepath.Join(dir, "sub", "tenant.kubeconfig")

	// 1. Fresh write creates parent dir (0700) and file (0600) with no leftover temp files.
	if err := WriteKubeconfigFile(outPath, []byte("token-v1\n")); err != nil {
		t.Fatalf("WriteKubeconfigFile v1: %v", err)
	}
	info, err := os.Stat(outPath)
	if err != nil {
		t.Fatalf("stat kubeconfig: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("expected mode 0600, got %o", perm)
	}
	entries, err := os.ReadDir(filepath.Dir(outPath))
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "tenant.kubeconfig" {
		t.Fatalf("expected no leftover temp files, got %v", entries)
	}

	// 2. Atomic overwrite replaces symlink itself rather than writing through symlink target.
	victim := filepath.Join(dir, "victim.txt")
	if err := os.WriteFile(victim, []byte("original-secret"), 0o600); err != nil {
		t.Fatalf("write victim: %v", err)
	}
	linkPath := filepath.Join(dir, "link.kubeconfig")
	if err := os.Symlink(victim, linkPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if err := WriteKubeconfigFile(linkPath, []byte("token-v2\n")); err != nil {
		t.Fatalf("WriteKubeconfigFile over symlink: %v", err)
	}
	victimBytes, err := os.ReadFile(victim)
	if err != nil {
		t.Fatalf("read victim: %v", err)
	}
	if string(victimBytes) != "original-secret" {
		t.Fatalf("expected symlink target untouched, got %q", string(victimBytes))
	}
	linkInfo, err := os.Lstat(linkPath)
	if err != nil {
		t.Fatalf("lstat linkPath: %v", err)
	}
	if linkInfo.Mode()&os.ModeSymlink != 0 {
		t.Fatal("expected atomic rename to replace symlink with regular file")
	}
	if linkInfo.Mode().Perm() != 0o600 {
		t.Fatalf("expected replaced file mode 0600, got %o", linkInfo.Mode().Perm())
	}
	got, err := os.ReadFile(linkPath)
	if err != nil || string(got) != "token-v2\n" {
		t.Fatalf("unexpected kubeconfig contents: %q (err=%v)", string(got), err)
	}
}

func TestStatusQuotaAndAccessSections(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	exp := metav1.NewTime(now.Add(48 * time.Hour))

	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "team-qa",
			CreationTimestamp: metav1.NewTime(now.Add(-24 * time.Hour)),
		},
		Status: v1.WorkspaceStatus{
			Namespace: "team-qa",
			Phase:     phaseRunning,
			Conditions: []metav1.Condition{{
				Type:   v1.ConditionReady,
				Status: metav1.ConditionTrue,
				Reason: phaseReady,
			}},
		},
	}
	nqt := &v1.NamespaceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "team-qa"},
		Spec: v1.NamespaceQuotaSpec{
			StoragePools: []string{"nvme-fast"},
			Quota: v1.WorkspaceQuota{
				MaxPods: 100,
			},
		},
	}
	rq := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: naming.ResourceQuotaName, Namespace: "team-qa"},
		Status: corev1.ResourceQuotaStatus{
			Hard: corev1.ResourceList{
				corev1.ResourcePods:        resource.MustParse("100"),
				corev1.ResourceRequestsCPU: resource.MustParse("64"),
			},
			Used: corev1.ResourceList{
				corev1.ResourcePods:        resource.MustParse("12"),
				corev1.ResourceRequestsCPU: resource.MustParse("8"),
			},
		},
	}
	na := &v1.NamespaceAccess{
		ObjectMeta: metav1.ObjectMeta{Name: "team-qa"},
		Spec:       v1.NamespaceAccessSpec{DelegateIssuance: true},
		Status: v1.NamespaceAccessStatus{
			Accounts: []v1.NamespaceAccessAccountStatus{
				{
					Name:           "alice",
					Kind:           v1.AccessSubjectKindServiceAccount,
					ServiceAccount: "wsn-team-qa-alice",
					Role:           "admin",
					State:          "Active",
					ExpiresAt:      &exp,
				},
				{
					Name:  "oidc:ml-team",
					Kind:  v1.AccessSubjectKindGroup,
					Role:  "runner",
					State: "Active",
				},
			},
		},
	}

	svc, _, _, outBuf, _ := newFullTestService(t, []runtime.Object{rq}, []ctrlclient.Object{ws, nqt, na})
	svc.Now = func() time.Time { return now }

	if err := svc.Status(ctx, StatusOptions{Workspace: "team-qa"}); err != nil {
		t.Fatalf("Status detail: %v", err)
	}
	out := outBuf.String()
	for _, want := range []string{
		"Quota:",
		"StoragePools:  nvme-fast",
		"ResourceQuota: " + naming.ResourceQuotaName,
		"pods",
		"12",
		"100",
		"requests.cpu",
		"Access:",
		"DelegateIssuance: true",
		"alice",
		"wsn-team-qa-alice",
		"oidc:ml-team",
		"Group",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("status detail missing %q:\n%s", want, out)
		}
	}

	// JSON output contract stays v1.Workspace.
	outBuf.Reset()
	if err := svc.Status(ctx, StatusOptions{Workspace: "team-qa", Output: "json"}); err != nil {
		t.Fatalf("Status json: %v", err)
	}
	var decoded v1.Workspace
	if err := json.Unmarshal(outBuf.Bytes(), &decoded); err != nil || decoded.Name != "team-qa" {
		t.Fatalf("expected v1.Workspace JSON output, got err=%v decoded=%+v", err, decoded)
	}
}

func TestDoctorWebhooksVAPAndNamespaceObservability(t *testing.T) {
	ctx := context.Background()
	wlPath := "/mutate-workload"

	// 1. Cluster doctor: missing CA bundle on webhook -> FAIL; unbound VAP -> FAIL.
	badWebhook := &admissionregistrationv1.MutatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "00-workspace-mutating-webhook-configuration",
			Labels: map[string]string{"app.kubernetes.io/name": "workspace"},
		},
		Webhooks: []admissionregistrationv1.MutatingWebhook{{
			Name: "00-mworkload.workspace.scclabs.dev",
			ClientConfig: admissionregistrationv1.WebhookClientConfig{
				Service: &admissionregistrationv1.ServiceReference{Namespace: platform.DefaultNamespace, Name: "ws-webhook", Path: &wlPath},
			},
		}},
	}
	unboundVAP := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "workspace-tenant-policy",
			Labels: map[string]string{"app.kubernetes.io/name": "workspace"},
		},
	}
	svcBad, kubeBad, _, outBad, _ := newFullTestService(t, []runtime.Object{badWebhook, unboundVAP}, nil)
	kubeBad.Discovery().(*fakediscovery.FakeDiscovery).Resources = fullDiscoveryResources()
	err := svcBad.Doctor(ctx, DoctorOptions{})
	if exitErr, ok := errors.AsType[*ExitCodeError](err); !ok || exitErr.Code != 1 {
		t.Fatalf("expected doctor FAIL on missing CA bundle and unbound VAP, got %v", err)
	}
	for _, want := range []string{"[FAIL] mutating-webhooks", "missing CA bundle", "[FAIL] validating-admission-policies", "have no binding"} {
		if !strings.Contains(outBad.String(), want) {
			t.Fatalf("expected %q in cluster doctor output:\n%s", want, outBad.String())
		}
	}

	// 2. Target doctor inspects NamespaceObservability singleton ("default").
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-obs",
			Labels: map[string]string{
				naming.LabelSecurityPolicy:     naming.SecurityPolicyEnforce,
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
				naming.LabelWebhookMutate:      "true",
			},
		},
	}
	nobsFail := &v1.NamespaceObservability{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "team-obs"},
		Status: v1.NamespaceObservabilityStatus{
			Phase: "Error",
			Conditions: []metav1.Condition{{
				Type:    v1.ConditionReady,
				Status:  metav1.ConditionFalse,
				Reason:  "MetricsTenantError",
				Message: "failed to sync MetricsTenant",
			}},
		},
	}
	svcObs, _, _, outObs, _ := newFullTestService(t, []runtime.Object{ns}, []ctrlclient.Object{nobsFail})
	err = svcObs.Doctor(ctx, DoctorOptions{Namespace: "team-obs"})
	if exitErr, ok := errors.AsType[*ExitCodeError](err); !ok || exitErr.Code != 1 {
		t.Fatalf("expected target doctor FAIL for unhealthy NamespaceObservability, got %v", err)
	}
	if !strings.Contains(outObs.String(), "[FAIL] namespaceobservability/team-obs/default") {
		t.Fatalf("expected NamespaceObservability check failure in doctor output:\n%s", outObs.String())
	}
}

func TestCapacityNodeSlotsTruncatedAndFreeGPUBuckets(t *testing.T) {
	ctx := context.Background()
	largePool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "h800-mega"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "h800", RDMA: true},
		Status: v1.ResourcePoolStatus{
			Phase:              phaseRunning,
			SchedulableNodes:   300,
			HealthyNodes:       300,
			TotalNodes:         300,
			AllocatedGPU:       400,
			FreeGPU:            2000,
			TotalGPU:           2400,
			HotSpareGPU:        8,
			NodeSlotsTruncated: true,
			FreeGPUBuckets: map[string]int32{
				"8": 220,
				"4": 60,
				"0": 20,
			},
		},
	}

	svc, _, _, outBuf, _ := newFullTestService(t, nil, []ctrlclient.Object{largePool})
	if err := svc.Capacity(ctx, CapacityOptions{}); err != nil {
		t.Fatalf("Capacity table: %v", err)
	}
	out := outBuf.String()
	for _, want := range []string{
		"FREE_GPU_BUCKETS",
		"0g=20,4g=60,8g=220 (truncated)",
		"per-node NodeSlots truncated on pool(s) h800-mega",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("capacity output missing %q:\n%s", want, out)
		}
	}

	// JSON output preserves freeGPUBuckets and nodeSlotsTruncated.
	outBuf.Reset()
	if err := svc.Capacity(ctx, CapacityOptions{Output: "json"}); err != nil {
		t.Fatalf("Capacity json: %v", err)
	}
	var report CapacityReport
	if err := json.Unmarshal(outBuf.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal capacity JSON: %v", err)
	}
	if len(report.ResourcePools) != 1 || !report.ResourcePools[0].NodeSlotsTruncated || report.ResourcePools[0].FreeGPUBuckets["8"] != 220 {
		t.Fatalf("unexpected capacity JSON pools: %+v", report.ResourcePools)
	}
}
