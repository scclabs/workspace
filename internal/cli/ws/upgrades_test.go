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
	rbacv1 "k8s.io/api/rbac/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	fakediscovery "k8s.io/client-go/discovery/fake"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/yaml"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/pkg/access"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

var fixedNow = time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

var testDynamicListKinds = map[schema.GroupVersionResource]string{
	kueue.GroupVersion.WithResource("localqueues"):             "LocalQueueList",
	kueue.GroupVersion.WithResource("clusterqueues"):           "ClusterQueueList",
	kueue.GroupVersion.WithResource("workloadpriorityclasses"): "WorkloadPriorityClassList",
	{Group: "", Version: "v1", Resource: "pods"}:               "PodList",
	{Group: "", Version: "v1", Resource: "services"}:           "ServiceList",
	{Group: "", Version: "v1", Resource: "configmaps"}:         "ConfigMapList",
	{Group: "example.io", Version: "v1", Resource: "foos"}:     "FooList",
	v1.GroupVersion.WithResource("workspaces"):                 "WorkspaceList",
}

func newFullTestService(
	t *testing.T,
	kubeObjs []runtime.Object,
	extraObjs []runtime.Object,
) (*Service, *fake.Clientset, *fakeCoreClient, *dynamicfake.FakeDynamicClient, *bytes.Buffer, *bytes.Buffer) {
	t.Helper()
	scheme, err := NewClientScheme()
	if err != nil {
		t.Fatalf("NewClientScheme: %v", err)
	}
	var coreObjs []runtime.Object
	var dynObjs []runtime.Object
	for _, obj := range extraObjs {
		switch obj.(type) {
		case *v1.Workspace, *v1.ResourcePool, *v1.InstanceType, *v1.WorkspaceTemplate:
			coreObjs = append(coreObjs, obj)
		default:
			dynObjs = append(dynObjs, obj)
		}
	}
	coreCl := newFakeCoreClient(coreObjs...)
	dynCl := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, testDynamicListKinds, dynObjs...)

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
			Kube:    kube,
			Dynamic: dynCl,
			Core:    coreCl,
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
	return svc, kube, coreCl, dynCl, outBuf, errBuf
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
			GroupVersion: kueue.GroupVersion.String(),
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
			platform.ConfigKey: "compute:\n  defaultHotSpareNodes: 1\n  defaultTopologyLevels: [topology.kubernetes.io/zone, kubernetes.io/hostname]\n",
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
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-llm"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{{
						GPUModel: "h800",
						RDMA:     true,
						GPUs:     8,
					}},
				},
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
	svc, kube, coreCl, _, outBuf, _ := newFullTestService(t, kubeObjs, []runtime.Object{h800Pool, rtxPool, ws})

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
	wsUpd, err := coreCl.Workspaces().Get(ctx, "team-llm")
	if err != nil {
		t.Fatalf("get ws: %v", err)
	}
	wsUpd.Spec.Compute.Reserved.Quotas[0].GPUs = 16
	if _, err := coreCl.Workspaces().Update(ctx, wsUpd); err != nil {
		t.Fatalf("update ws: %v", err)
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

	svc, _, _, _, outBuf, _ := newFullTestService(t, nil, []runtime.Object{wsA, wsB, wsC})

	// Summary table (omitted workspace)
	if err := svc.Status(ctx, StatusOptions{}); err != nil {
		t.Fatalf("Status summary: %v", err)
	}
	summary := outBuf.String()
	for _, want := range []string{
		"NAME", "NAMESPACE", "PHASE", "READY", "SUSPENDED", "QUEUES", "ALLOC_GPU", "EXPIRES",
		"team-llm", "Running", "ondemand(Open),spot(Open)", "h800-rdma=8",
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
	if decoded.Name != "team-llm" || decoded.Status.LocalQueue != "ondemand" {
		t.Fatalf("unexpected decoded workspace: %+v", decoded)
	}
}

func TestSuspendAndResumeWorkspaceByNameAndNamespace(t *testing.T) {
	ctx := context.Background()
	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-llm"}}
	teamNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-llm",
			Labels: map[string]string{naming.LabelWorkspace: "team-llm"},
		},
	}
	unmanagedNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-unmanaged"}}

	svc, _, coreCl, _, _, _ := newFullTestService(t,
		[]runtime.Object{teamNS, unmanagedNS},
		[]runtime.Object{ws},
	)

	// Mutual exclusivity & missing args
	if err := svc.Suspend(ctx, SuspendOptions{Workspace: "team-llm", Namespace: "team-llm"}); err == nil {
		t.Fatal("expected error when both workspace and namespace set")
	}
	if err := svc.Suspend(ctx, SuspendOptions{}); err == nil {
		t.Fatal("expected error when neither workspace nor namespace set")
	}

	// Workspace suspend without --drain preserves suspendPolicy
	if err := svc.Suspend(ctx, SuspendOptions{Workspace: "team-llm"}); err != nil {
		t.Fatalf("Suspend ws hold: %v", err)
	}
	gotWS, _ := coreCl.Workspaces().Get(ctx, "team-llm")
	if !gotWS.Spec.Suspend || gotWS.Spec.SuspendPolicy == v1.SuspendPolicyHoldAndDrain {
		t.Fatalf("expected suspend=true without HoldAndDrain, got %+v", gotWS.Spec)
	}

	// Workspace suspend by -n <ns> with --drain sets HoldAndDrain
	if err := svc.Suspend(ctx, SuspendOptions{Namespace: "team-llm", Drain: true}); err != nil {
		t.Fatalf("Suspend ws via -n drain: %v", err)
	}
	gotWS, _ = coreCl.Workspaces().Get(ctx, "team-llm")
	if !gotWS.Spec.Suspend || gotWS.Spec.SuspendPolicy != v1.SuspendPolicyHoldAndDrain {
		t.Fatalf("expected suspend=true and HoldAndDrain, got %+v", gotWS.Spec)
	}

	// Workspace resume by -n <ns>
	if err := svc.Resume(ctx, ResumeOptions{Namespace: "team-llm"}); err != nil {
		t.Fatalf("Resume ws via -n: %v", err)
	}
	gotWS, _ = coreCl.Workspaces().Get(ctx, "team-llm")
	if gotWS.Spec.Suspend {
		t.Fatal("expected ws suspend=false after resume")
	}

	// Unmanaged namespace rejected
	if err := svc.Suspend(ctx, SuspendOptions{Namespace: "ns-unmanaged"}); err == nil {
		t.Fatal("expected unmanaged namespace to be rejected")
	}
	// Missing namespace fails
	if err := svc.Suspend(ctx, SuspendOptions{Namespace: "nonexistent"}); err == nil {
		t.Fatal("expected error for nonexistent namespace")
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
			platform.ConfigKey: "compute:\n  defaultHotSpareNodes: 1\ninstanceTypes:\n  defaultPolicy: Strict\n",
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
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{{GPUModel: "h800", RDMA: true, GPUs: 8}},
				},
			},
		},
		Status: v1.WorkspaceStatus{
			Phase:      phaseRunning,
			Namespace:  "team-ok",
			Conditions: []metav1.Condition{{Type: v1.ConditionReady, Status: metav1.ConditionTrue, Reason: phaseReady}},
		},
	}
	wsPath := "/mutate-workspace-scclabs-dev-v1alpha1-workspace"
	wlPath := "/mutate-workload"
	podPath := "/mutate--v1-pod"
	healthyWebhook := &admissionregistrationv1.MutatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "00-workspace-mutating-webhook-configuration",
			Labels: map[string]string{"app.kubernetes.io/name": "workspace"},
		},
		Webhooks: []admissionregistrationv1.MutatingWebhook{
			{
				Name: "00-mworkspace.workspace.scclabs.dev",
				ClientConfig: admissionregistrationv1.WebhookClientConfig{
					CABundle: []byte("fake-ca-cert"),
					Service:  &admissionregistrationv1.ServiceReference{Namespace: platform.DefaultNamespace, Name: "workspace-webhook-service", Path: &wsPath},
				},
			},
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
	// The chart's image policies are on by default (admissionPolicy.imagePolicy.enabled),
	// so a healthy install carries them alongside the tenant security policy.
	imagePolicyVAP := func(name string) *admissionregistrationv1.ValidatingAdmissionPolicy {
		return &admissionregistrationv1.ValidatingAdmissionPolicy{
			ObjectMeta: metav1.ObjectMeta{
				Name:   name,
				Labels: map[string]string{"app.kubernetes.io/name": "workspace"},
			},
			Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
				Validations: []admissionregistrationv1.Validation{{
					Expression: "variables.images.all(img, (!variables.isCreate && img in variables.oldImages) || img.matches('^.+@sha256:[0-9a-f]{64}$') || (!img.contains('@') && !img.endsWith(':latest') && !img.endsWith(':') && img.lastIndexOf(':') > 0 && img.lastIndexOf(':') > img.lastIndexOf('/') + 1))",
				}},
			},
		}
	}
	imagePolicyBinding := func(
		policyName string, actions ...admissionregistrationv1.ValidationAction,
	) *admissionregistrationv1.ValidatingAdmissionPolicyBinding {
		return &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
			ObjectMeta: metav1.ObjectMeta{
				Name:   policyName + "-binding",
				Labels: map[string]string{"app.kubernetes.io/name": "workspace"},
			},
			Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
				PolicyName:        policyName,
				ValidationActions: actions,
			},
		}
	}
	healthyImagePolicy := imagePolicyVAP("ws-workspace-image-policy")
	healthyWorkloadImagePolicy := imagePolicyVAP("ws-workspace-workload-image-policy")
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
	svc, kube, _, _, outBuf, _ := newFullTestService(t,
		[]runtime.Object{
			readyPod,
			validCM,
			healthyWebhook,
			healthyVAP,
			healthyVAPBinding,
			healthyImagePolicy,
			imagePolicyBinding(healthyImagePolicy.Name, admissionregistrationv1.Deny),
			healthyWorkloadImagePolicy,
			imagePolicyBinding(healthyWorkloadImagePolicy.Name, admissionregistrationv1.Deny),
			makeComputeNode("gpu-1", "h800", true, 8, true),
			makeComputeNode("gpu-2", "h800", true, 8, true),
		},
		[]runtime.Object{healthyPool, readyWS},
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
	svcWarn, kubeWarn, _, _, outWarn, _ := newFullTestService(t,
		[]runtime.Object{
			readyPod,
			validCM,
			makeComputeNode("gpu-1", "h800", true, 8, true),
			makeComputeNode("gpu-2", "h800", true, 8, false),
		},
		[]runtime.Object{degradedPool, expiredWS},
	)
	// Only workspace CRDs + Kueue installed (no Cilium / MultiNetworkPolicy)
	kubeWarn.Discovery().(*fakediscovery.FakeDiscovery).Resources = fullDiscoveryResources()[:2]
	if err := svcWarn.Doctor(ctx, DoctorOptions{}); err != nil {
		t.Fatalf("expected degraded cluster (WARN only) to exit 0, got %v\n%s", err, outWarn.String())
	}
	for _, want := range []string{"[SKIP] cilium-cni", "[SKIP] multus-multinetworkpolicy", "[WARN] cluster-capacity", "[WARN] resourcepools", "[WARN] workspaces-expired"} {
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
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Quotas: []v1.WorkspaceReservedQuota{{GPUModel: "h800", RDMA: true, GPUs: 32}},
				},
			},
		},
		Status: v1.WorkspaceStatus{
			Phase:      "Failed",
			Conditions: []metav1.Condition{{Type: v1.ConditionReady, Status: metav1.ConditionFalse, Reason: "ChildConflict"}},
		},
	}
	svcFail, _, _, _, outFail, _ := newFullTestService(t,
		[]runtime.Object{badCM, makeComputeNode("gpu-1", "h800", true, 8, true)},
		[]runtime.Object{failedWS},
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
				naming.LabelNetworkIsolated:    "true",
			},
		},
	}
	healthyWS := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-ok"},
		Status: v1.WorkspaceStatus{
			Phase:      phaseRunning,
			Namespace:  "team-ok",
			LocalQueue: "ondemand",
			Queues:     []v1.QueueStatus{{Name: "ondemand", ClusterQueue: "team-ok-ondemand", State: "Open"}},
			Conditions: []metav1.Condition{
				{Type: v1.ConditionReady, Status: metav1.ConditionTrue, Reason: phaseReady},
			},
		},
	}
	healthyLQ := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": kueue.GroupVersion.String(),
			"kind":       "LocalQueue",
			"metadata":   map[string]any{"name": "ondemand", "namespace": "team-ok"},
		},
	}
	healthyCQ := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": kueue.GroupVersion.String(),
			"kind":       "ClusterQueue",
			"metadata":   map[string]any{"name": "team-ok-ondemand"},
		},
	}

	svcOK, _, _, _, outOK, _ := newFullTestService(t,
		[]runtime.Object{healthyNS},
		[]runtime.Object{healthyWS, healthyLQ, healthyCQ},
	)
	if err := svcOK.Doctor(ctx, DoctorOptions{Workspace: "team-ok"}); err != nil {
		t.Fatalf("expected healthy target doctor to pass, got %v\n%s", err, outOK.String())
	}
	if strings.Contains(outOK.String(), "[FAIL]") || strings.Contains(outOK.String(), "[WARN]") {
		t.Fatalf("expected all PASS for healthy workspace, got:\n%s", outOK.String())
	}

	// 2. Mislabeled namespace: security-policy=enforce WITHOUT instance-type-policy,
	//    kueue-managed=true without default-queue/webhook-mutate.
	mislabeledNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "bad-labels",
			Labels: map[string]string{
				naming.LabelSecurityPolicy: naming.SecurityPolicyEnforce,
				naming.LabelKueueManaged:   "true",
			},
		},
	}
	svcMis, _, _, _, outMis, _ := newFullTestService(t,
		[]runtime.Object{mislabeledNS},
		nil,
	)
	err := svcMis.Doctor(ctx, DoctorOptions{Namespace: "bad-labels"})
	if exitErr, ok := errors.AsType[*ExitCodeError](err); !ok || exitErr.Code != 1 {
		t.Fatalf("expected mislabeled namespace doctor to exit 1, got %v", err)
	}
	for _, want := range []string{
		"[FAIL] governance-labels:instance-type-policy",
		"[WARN] governance-labels:kueue-webhook",
		"[FAIL] kueue-queues",
	} {
		if !strings.Contains(outMis.String(), want) {
			t.Fatalf("mislabeled doctor output missing %q:\n%s", want, outMis.String())
		}
	}

	// 3. Degraded network conditions, conflicts, and expired workspace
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
	conflictWS := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-bad"},
		Status: v1.WorkspaceStatus{
			Phase:     "Failed",
			Namespace: "team-bad",
			Conditions: []metav1.Condition{
				{Type: v1.ConditionReady, Status: metav1.ConditionFalse, Reason: reasonChildConflict, Message: "child owned elsewhere"},
				{Type: v1.ConditionNetwork, Status: metav1.ConditionTrue, Reason: reasonDegradedNoCilium, Message: "no cilium"},
				{Type: v1.ConditionExpired, Status: metav1.ConditionTrue, Reason: statusExpired, Message: "expired"},
			},
		},
	}
	svcBad, _, _, _, outBad, _ := newFullTestService(t,
		[]runtime.Object{conflictNS},
		[]runtime.Object{conflictWS},
	)
	err = svcBad.Doctor(ctx, DoctorOptions{Workspace: "team-bad"})
	if exitErr, ok := errors.AsType[*ExitCodeError](err); !ok || exitErr.Code != 1 {
		t.Fatalf("expected conflict target doctor to exit 1, got %v", err)
	}
	for _, want := range []string{
		"[FAIL] workspace/team-bad:conflict",
		"[WARN] workspace/team-bad:expired",
		"[WARN] workspace/team-bad:degraded",
		reasonDegradedNoCilium,
		reasonChildConflict,
	} {
		if !strings.Contains(outBad.String(), want) {
			t.Fatalf("conflict doctor output missing %q:\n%s", want, outBad.String())
		}
	}
}

func TestNativeAccessCRUDAndOIDC(t *testing.T) {
	ctx := context.Background()
	nsObj := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "standalone-team",
			Labels: map[string]string{naming.LabelAccessEnabled: "true"},
		},
	}
	unoptedNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "unopted-ns"}}

	svc, kube, _, _, outBuf, errBuf := newFullTestService(t,
		[]runtime.Object{nsObj, unoptedNS},
		nil,
	)

	runCLI := func(args ...string) (string, error) {
		var out, eOut bytes.Buffer
		root := newRootCmdWithNow(&out, &eOut, func(*KubeFlags) (*Clients, error) {
			return svc.Clients, nil
		}, func() time.Time { return fixedNow })
		root.SetArgs(args)
		err := root.Execute()
		return out.String(), err
	}

	// 1. Create ServiceAccount subject with --ttl and --issue via Service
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

	saName := naming.TenantServiceAccountName("standalone-team", "alice")
	sa, err := kube.CoreV1().ServiceAccounts(naming.AccountsNamespace).Get(ctx, saName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get SA %s: %v", saName, err)
	}
	if gotExp := sa.Annotations[naming.AnnotationExpiresAt]; gotExp != fixedNow.Add(24*time.Hour).UTC().Format(time.RFC3339) {
		t.Fatalf("unexpected SA expiresAt=%q", gotExp)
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
	for _, want := range []string{saName, "alice@example.com", "oidc:ml-team", "User", "Group"} {
		if !strings.Contains(listOut, want) {
			t.Fatalf("access list -n missing %q:\n%s", want, listOut)
		}
	}

	// 4. set-role via CLI (including --kind User)
	if _, err := runCLI("access", "set-role", "alice", "-n", "standalone-team", "--kind", "ServiceAccount", "--role", "view"); err != nil {
		t.Fatalf("CLI set-role SA: %v", err)
	}
	if _, err := runCLI("access", "set-role", "alice@example.com", "-n", "standalone-team", "--kind", "User", "--role", "edit"); err != nil {
		t.Fatalf("CLI set-role User: %v", err)
	}
	userRBName := naming.ExternalSubjectRoleBindingName(access.KindUser, "alice@example.com")
	userRB, err := kube.RbacV1().RoleBindings("standalone-team").Get(ctx, userRBName, metav1.GetOptions{})
	if err != nil || userRB.RoleRef.Name != "workspace-edit" {
		t.Fatalf("expected User RB roleRef=workspace-edit, got rb=%+v err=%v", userRB, err)
	}

	// 5. suspend & resume SA via CLI
	if _, err := runCLI("access", "suspend", "alice", "-n", "standalone-team", "--kind", "ServiceAccount"); err != nil {
		t.Fatalf("CLI suspend -n: %v", err)
	}
	if _, err := runCLI("access", "resume", "alice", "-n", "standalone-team", "--kind", "ServiceAccount"); err != nil {
		t.Fatalf("CLI resume -n: %v", err)
	}

	// 6. delete SA and OIDC User
	if _, err := runCLI("access", "delete", "alice", "-n", "standalone-team", "--kind", "ServiceAccount"); err != nil {
		t.Fatalf("CLI delete SA: %v", err)
	}
	if _, err := kube.CoreV1().ServiceAccounts(naming.AccountsNamespace).Get(ctx, saName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected SA deleted, got err=%v", err)
	}
	if _, err := runCLI("access", "delete", "alice@example.com", "-n", "standalone-team", "--kind", "User"); err != nil {
		t.Fatalf("CLI delete User: %v", err)
	}
	if _, err := kube.RbacV1().RoleBindings("standalone-team").Get(ctx, userRBName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected User RB deleted, got err=%v", err)
	}

	// 7. Guardrails & validation errors
	guardCases := [][]string{
		{"access", "create", "bob", "-w", "ws", "-n", "standalone-team"},
		{"access", "create", "bob"},
		{"access", "create", "bob", "-n", "standalone-team", "--ttl", "1h", "--expires-at", "2027-01-01T00:00:00Z"},
		{"access", "create", "bob", "-n", "standalone-team", "--kind", "User", "--issue"},
		{"access", "create", "system:admin", "-n", "standalone-team", "--kind", "User"},
		{"access", "create", "system:masters", "-n", "standalone-team", "--kind", "Group"},
		{"access", "create", "bob", "-n", "unopted-ns"},
		{"access", "suspend", "bob", "-n", "standalone-team", "--kind", "User"},
		{"access", "resume", "bob", "-n", "standalone-team", "--kind", "User"},
	}
	for _, tc := range guardCases {
		if _, err := runCLI(tc...); err == nil {
			t.Fatalf("expected CLI guardrail failure for args %v", tc)
		}
	}

	// Sanitized SA collision rejected (a.b vs a-b)
	if _, err := runCLI("access", "create", "a.b", "-n", "standalone-team"); err != nil {
		t.Fatalf("create a.b: %v", err)
	}
	if _, err := runCLI("access", "create", "a-b", "-n", "standalone-team"); err == nil {
		t.Fatal("expected sanitized SA collision between a.b and a-b to fail")
	}
}

func TestCLIWiring(t *testing.T) {
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-cli"},
		Status: v1.WorkspaceStatus{
			Phase:      phaseRunning,
			Namespace:  "team-cli",
			Conditions: []metav1.Condition{{Type: v1.ConditionReady, Status: metav1.ConditionTrue, Reason: phaseReady}},
		},
	}

	svc, _, coreCl, _, _, _ := newFullTestService(t,
		nil,
		[]runtime.Object{ws},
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
	gotWS, _ := coreCl.Workspaces().Get(context.Background(), "team-cli")
	if !gotWS.Spec.Suspend || gotWS.Spec.SuspendPolicy != v1.SuspendPolicyHoldAndDrain {
		t.Fatalf("CLI suspend did not patch workspace: %+v", gotWS.Spec)
	}
	if _, err := runCLI("resume", "team-cli"); err != nil {
		t.Fatalf("CLI resume failed: %v", err)
	}
}

func TestWriteKubeconfigFileAtomicAndSymlinkSafe(t *testing.T) {
	dir := t.TempDir()
	outPath := filepath.Join(dir, "sub", "tenant.kubeconfig")

	// 1. Fresh write creates parent dir (0700) and file (0600) with no leftover temp files.
	if err := access.WriteKubeconfigFile(outPath, []byte("token-v1\n")); err != nil {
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
	if err := access.WriteKubeconfigFile(linkPath, []byte("token-v2\n")); err != nil {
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
	expStr := now.Add(48 * time.Hour).UTC().Format(time.RFC3339)

	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "team-qa",
			CreationTimestamp: metav1.NewTime(now.Add(-24 * time.Hour)),
		},
		Spec: v1.WorkspaceSpec{
			StoragePools: []string{"nvme-fast"},
			Quota:        &v1.WorkspaceQuota{MaxPods: 100},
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
	rq := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: naming.NamespaceResourceQuotaName, Namespace: "team-qa"},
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
	aliceSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wsa-team-qa-alice",
			Namespace: naming.AccountsNamespace,
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelWorkspace:       "team-qa",
				naming.LabelAccessNamespace: "team-qa",
				naming.LabelAccessRole:      naming.AccessRoleAdmin,
			},
			Annotations: map[string]string{
				naming.AnnotationSubject:   "alice",
				naming.AnnotationExpiresAt: expStr,
			},
		},
	}
	groupRB := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.ExternalSubjectRoleBindingName(access.KindGroup, "oidc:ml-team"),
			Namespace: "team-qa",
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelWorkspace:       "team-qa",
				naming.LabelAccessNamespace: "team-qa",
				naming.LabelSubjectKind:     access.KindGroup,
				naming.LabelAccessRole:      naming.AccessRoleRunner,
			},
			Annotations: map[string]string{
				naming.AnnotationSubject: "oidc:ml-team",
			},
		},
	}

	svc, _, _, _, outBuf, _ := newFullTestService(t, []runtime.Object{rq, aliceSA, groupRB}, []runtime.Object{ws})
	svc.Now = func() time.Time { return now }

	if err := svc.Status(ctx, StatusOptions{Workspace: "team-qa"}); err != nil {
		t.Fatalf("Status detail: %v", err)
	}
	out := outBuf.String()
	for _, want := range []string{
		"Quota:",
		"StoragePools:  nvme-fast",
		"ResourceQuota: " + naming.NamespaceResourceQuotaName,
		"pods",
		"12",
		"100",
		"requests.cpu",
		"Access:",
		"alice",
		"wsa-team-qa-alice",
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

func TestDoctorWebhooksAndVAP(t *testing.T) {
	ctx := context.Background()
	wlPath := "/mutate-workload"

	// Cluster doctor: missing CA bundle on webhook -> FAIL; unbound VAP -> FAIL.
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
	svcBad, kubeBad, _, _, outBad, _ := newFullTestService(t, []runtime.Object{badWebhook, unboundVAP}, nil)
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
}

// Tag hygiene (forbidLatestTag) is the one image-policy control a default install
// enforces, so doctor must make its escape hatch visible: an install that turned
// the policy off, or kept only the registry allowlist, accepts a :latest or
// untagged workload that the chart's default now rejects.
func TestDoctorImagePolicyPosture(t *testing.T) {
	ctx := context.Background()

	tagHygieneVAP := func(name string) *admissionregistrationv1.ValidatingAdmissionPolicy {
		return &admissionregistrationv1.ValidatingAdmissionPolicy{
			ObjectMeta: metav1.ObjectMeta{
				Name:   name,
				Labels: map[string]string{"app.kubernetes.io/name": "workspace"},
			},
			Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
				Validations: []admissionregistrationv1.Validation{{
					Expression: "img.matches('^.+@sha256:[0-9a-f]{64}$') || !img.endsWith(':latest')",
				}},
			},
		}
	}
	binding := func(
		policyName string, actions ...admissionregistrationv1.ValidationAction,
	) *admissionregistrationv1.ValidatingAdmissionPolicyBinding {
		return &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
			ObjectMeta: metav1.ObjectMeta{
				Name:   policyName + "-binding",
				Labels: map[string]string{"app.kubernetes.io/name": "workspace"},
			},
			Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
				PolicyName:        policyName,
				ValidationActions: actions,
			},
		}
	}
	allowlistOnlyVAP := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "workspace-image-policy",
			Labels: map[string]string{"app.kubernetes.io/name": "workspace"},
		},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			Validations: []admissionregistrationv1.Validation{{
				Expression: "[].exists(p, img.startsWith(p + '/'))",
			}},
		},
	}
	unrelatedVAP := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "workspace-tenant-policy",
			Labels: map[string]string{"app.kubernetes.io/name": "workspace"},
		},
	}

	for _, tc := range []struct {
		name     string
		objs     []runtime.Object
		severity string
		want     []string
	}{
		{
			name: "tag-hygiene-enforced",
			objs: []runtime.Object{
				tagHygieneVAP("workspace-image-policy"),
				binding("workspace-image-policy", admissionregistrationv1.Deny),
				tagHygieneVAP("workspace-workload-image-policy"),
				binding("workspace-workload-image-policy", admissionregistrationv1.Deny),
			},
			severity: "PASS",
			want: []string{
				"container image tag hygiene enforced by",
				"workspace-image-policy, workspace-workload-image-policy",
			},
		},
		{
			// The canary the CHANGELOG documents: the policy carries the tag rule
			// but the binding only reports, so nothing is rejected.
			name: "advisory-actions-warn",
			objs: []runtime.Object{
				tagHygieneVAP("workspace-image-policy"),
				binding("workspace-image-policy", admissionregistrationv1.Warn, admissionregistrationv1.Audit),
			},
			severity: "WARN",
			want: []string{
				"workspace-image-policy is bound with advisory actions only",
				"reported but not rejected",
				"actions=[Deny]",
			},
		},
		{
			// A rolled-back install can leave the policy without its binding; the
			// other checks FAIL it, and the posture must not read as enforced.
			name: "unbound-policy-warns",
			objs: []runtime.Object{
				tagHygieneVAP("workspace-image-policy"),
			},
			severity: "WARN",
			want: []string{
				"workspace-image-policy has no binding and rejects nothing",
			},
		},
		{
			name: "allowlist-only-warns",
			objs: []runtime.Object{
				allowlistOnlyVAP,
				binding("workspace-image-policy", admissionregistrationv1.Deny),
			},
			severity: "WARN",
			want: []string{
				"workspace-image-policy does not reject :latest or untagged images",
				"forbidLatestTag=true",
			},
		},
		{
			name:     "policy-disabled-warns",
			objs:     []runtime.Object{unrelatedVAP},
			severity: "WARN",
			want: []string{
				"no workspace image policy found, so :latest and untagged images are accepted",
				"admissionPolicy.imagePolicy.enabled=true",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, kube, _, _, out, _ := newFullTestService(t, tc.objs, nil)
			kube.Discovery().(*fakediscovery.FakeDiscovery).Resources = fullDiscoveryResources()
			_ = svc.Doctor(ctx, DoctorOptions{})
			got := out.String()
			if marker := "[" + tc.severity + "] image-policy"; !strings.Contains(got, marker) {
				t.Fatalf("expected %q in doctor output:\n%s", marker, got)
			}
			for _, other := range []string{"PASS", "WARN", "FAIL"} {
				if other == tc.severity {
					continue
				}
				if strings.Contains(got, "["+other+"] image-policy") {
					t.Fatalf("unexpected [%s] image-policy in doctor output:\n%s", other, got)
				}
			}
			for _, want := range tc.want {
				if !strings.Contains(got, want) {
					t.Fatalf("expected %q in doctor output:\n%s", want, got)
				}
			}
		})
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

	svc, _, _, _, outBuf, _ := newFullTestService(t, nil, []runtime.Object{largePool})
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

func TestDryRunClusterScopedAndSizeLimit(t *testing.T) {
	manifest := `apiVersion: workspace.scclabs.dev/v1alpha1
kind: Workspace
metadata:
  name: team-alpha
spec: {}
---
apiVersion: v1
kind: Pod
metadata:
  name: worker-1
spec: {}
`
	tmp := t.TempDir() + "/mixed.yaml"
	if err := os.WriteFile(tmp, []byte(manifest), 0o600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	docs, err := readManifestDocumentsWithScope(tmp, "team-alpha", nil)
	if err != nil {
		t.Fatalf("readManifestDocuments: %v", err)
	}
	if len(docs) != 2 {
		t.Fatalf("expected 2 docs, got %d", len(docs))
	}
	if got := docs[0].GetNamespace(); got != "" {
		t.Fatalf("expected cluster-scoped Workspace to have empty namespace, got %q", got)
	}
	if got := docs[1].GetNamespace(); got != "team-alpha" {
		t.Fatalf("expected namespaced Pod to receive namespace team-alpha, got %q", got)
	}
}

func TestDoctorOptionalIntegrationsSkipAndWarn(t *testing.T) {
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

	// All optional integrations disabled -> SKIP when APIs absent.
	disabledCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: "compute:\n  reservedEnabled: false\n  ondemandEnabled: false\n  spotEnabled: false\n",
		},
	}
	svcSkip, kubeSkip, _, _, outSkip, _ := newFullTestService(t, []runtime.Object{readyPod, disabledCM}, nil)
	kubeSkip.Discovery().(*fakediscovery.FakeDiscovery).Resources = fullDiscoveryResources()[:1]
	if err := svcSkip.Doctor(ctx, DoctorOptions{}); err != nil {
		t.Fatalf("expected doctor to exit 0 when optional APIs skipped, got %v\n%s", err, outSkip.String())
	}
	for _, want := range []string{"[SKIP] kueue-v1beta2", "[SKIP] cilium-cni", "[SKIP] multus-multinetworkpolicy"} {
		if !strings.Contains(outSkip.String(), want) {
			t.Fatalf("expected %q in output:\n%s", want, outSkip.String())
		}
	}

	// Kueue + Cilium + Multus explicitly enabled in platform config -> WARN when APIs absent.
	enabledCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: "compute:\n  defaultQueue: ondemand\nnetwork:\n  intranetCIDRs:\n    - cidr: 10.0.0.0/8\n  rocePolicyFor:\n    - kube-system/roce-net\n",
		},
	}
	svcWarn, kubeWarn, _, _, outWarn, _ := newFullTestService(t, []runtime.Object{readyPod, enabledCM}, nil)
	kubeWarn.Discovery().(*fakediscovery.FakeDiscovery).Resources = fullDiscoveryResources()[:1]
	if err := svcWarn.Doctor(ctx, DoctorOptions{}); err != nil {
		t.Fatalf("expected doctor warn-only to exit 0, got %v\n%s", err, outWarn.String())
	}
	for _, want := range []string{"[WARN] kueue-v1beta2", "[WARN] cilium-cni", "[WARN] multus-multinetworkpolicy"} {
		if !strings.Contains(outWarn.String(), want) {
			t.Fatalf("expected %q in output:\n%s", want, outWarn.String())
		}
	}
	if !strings.Contains(outWarn.String(), "Kueue v0.15+") {
		t.Fatalf("expected Kueue v0.15+ guidance in doctor output:\n%s", outWarn.String())
	}
}

func TestDoctorKueueWorkloadPriorityClassesCheck(t *testing.T) {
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
	makeWPC := func(name string, val int64) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": kueue.GroupVersion.String(),
			"kind":       "WorkloadPriorityClass",
			"metadata":   map[string]any{"name": name},
			"value":      val,
		}}
	}
	resourcesWithOpt := fullDiscoveryResources()
	for i := range resourcesWithOpt {
		if resourcesWithOpt[i].GroupVersion == kueue.GroupVersion.String() {
			resourcesWithOpt[i].APIResources = append(resourcesWithOpt[i].APIResources,
				metav1.APIResource{Name: "topologies", Kind: "Topology"},
				metav1.APIResource{Name: "workloads", Kind: "Workload"},
				metav1.APIResource{Name: "workloadpriorityclasses", Kind: "WorkloadPriorityClass"},
			)
		}
	}

	// 1. All 3 platform WorkloadPriorityClasses present with expected values -> PASS.
	svcPass, kubePass, _, _, outPass, _ := newFullTestService(t,
		[]runtime.Object{readyPod},
		[]runtime.Object{
			makeWPC(naming.WorkloadPriorityReserved, int64(naming.WorkloadPriorityReservedValue)),
			makeWPC(naming.WorkloadPriorityOnDemand, int64(naming.WorkloadPriorityOnDemandValue)),
			makeWPC(naming.WorkloadPrioritySpot, int64(naming.WorkloadPrioritySpotValue)),
		},
	)
	kubePass.Discovery().(*fakediscovery.FakeDiscovery).Resources = resourcesWithOpt
	if err := svcPass.Doctor(ctx, DoctorOptions{}); err != nil {
		t.Fatalf("unexpected doctor error: %v\n%s", err, outPass.String())
	}
	for _, want := range []string{
		"[PASS] kueue-v1beta2",
		"optional: Topology, Workload, WorkloadPriorityClass",
		"[PASS] kueue-workload-priority-classes",
	} {
		if !strings.Contains(outPass.String(), want) {
			t.Fatalf("expected %q in output:\n%s", want, outPass.String())
		}
	}

	// 2. Drifted value + missing ws-spot -> WARN with exact details.
	svcDrift, kubeDrift, _, _, outDrift, _ := newFullTestService(t,
		[]runtime.Object{readyPod},
		[]runtime.Object{
			makeWPC(naming.WorkloadPriorityReserved, 999),
			makeWPC(naming.WorkloadPriorityOnDemand, int64(naming.WorkloadPriorityOnDemandValue)),
		},
	)
	kubeDrift.Discovery().(*fakediscovery.FakeDiscovery).Resources = resourcesWithOpt
	if err := svcDrift.Doctor(ctx, DoctorOptions{}); err != nil {
		t.Fatalf("unexpected doctor error: %v\n%s", err, outDrift.String())
	}
	for _, want := range []string{
		"[WARN] kueue-workload-priority-classes",
		"ws-reserved value=999 (want 10000)",
		"ws-spot missing",
	} {
		if !strings.Contains(outDrift.String(), want) {
			t.Fatalf("expected %q in drift output:\n%s", want, outDrift.String())
		}
	}

	// 3. Pod PriorityClass/ws-spot: value=0 -> PASS; negative value (-1000) -> WARN.
	pcZero := &schedulingv1.PriorityClass{ObjectMeta: metav1.ObjectMeta{Name: naming.PrioritySpot}, Value: 0}
	svcPCPass, kubePCPass, _, _, outPCPass, _ := newFullTestService(t, []runtime.Object{readyPod, pcZero}, nil)
	kubePCPass.Discovery().(*fakediscovery.FakeDiscovery).Resources = resourcesWithOpt
	if err := svcPCPass.Doctor(ctx, DoctorOptions{}); err != nil {
		t.Fatalf("unexpected doctor error: %v\n%s", err, outPCPass.String())
	}
	if !strings.Contains(outPCPass.String(), "[PASS] pod-priority-classes") {
		t.Fatalf("expected [PASS] pod-priority-classes in output:\n%s", outPCPass.String())
	}

	pcNeg := &schedulingv1.PriorityClass{ObjectMeta: metav1.ObjectMeta{Name: naming.PrioritySpot}, Value: -1000}
	svcPCWarn, kubePCWarn, _, _, outPCWarn, _ := newFullTestService(t, []runtime.Object{readyPod, pcNeg}, nil)
	kubePCWarn.Discovery().(*fakediscovery.FakeDiscovery).Resources = resourcesWithOpt
	if err := svcPCWarn.Doctor(ctx, DoctorOptions{}); err != nil {
		t.Fatalf("unexpected doctor error: %v\n%s", err, outPCWarn.String())
	}
	for _, want := range []string{"[WARN] pod-priority-classes", "negative value (-1000)", "kubectl delete priorityclass ws-spot"} {
		if !strings.Contains(outPCWarn.String(), want) {
			t.Fatalf("expected %q in output:\n%s", want, outPCWarn.String())
		}
	}
}

func TestCapacityDashboardCPUPoolDefaultTopology(t *testing.T) {
	ctx := context.Background()
	platformCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      platform.ConfigMapName,
			Namespace: platform.DefaultNamespace,
		},
		Data: map[string]string{
			platform.ConfigKey: "compute:\n  defaultTopologyLevels: [nvidia.com/superpod-su, kubernetes.io/hostname]\n",
		},
	}
	cpuNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "cpu-1",
			Labels: map[string]string{naming.LabelGPUModel: naming.GPUModelCPU},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("32"),
				corev1.ResourceMemory: resource.MustParse("128Gi"),
			},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	cpuPool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-cpu"},
		Spec:       v1.ResourcePoolSpec{GPUModel: naming.GPUModelCPU},
		Status:     v1.ResourcePoolStatus{Phase: phaseRunning, SchedulableNodes: 1, HealthyNodes: 1, TotalNodes: 1},
	}
	unnamedCPUPool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-generic"},
		Status:     v1.ResourcePoolStatus{Phase: phaseRunning, TotalGPU: 0},
	}
	gpuPool := &v1.ResourcePool{
		ObjectMeta: metav1.ObjectMeta{Name: "elastic-5090"},
		Spec:       v1.ResourcePoolSpec{GPUModel: "5090"},
		Status:     v1.ResourcePoolStatus{Phase: phaseRunning, TotalGPU: 4},
	}

	svc, _, _, _, outBuf, _ := newFullTestService(
		t,
		[]runtime.Object{platformCM, cpuNode, makeComputeNode("gpu-1", "5090", false, 4, true)},
		[]runtime.Object{cpuPool, unnamedCPUPool, gpuPool},
	)
	if err := svc.Capacity(ctx, CapacityOptions{Output: "json"}); err != nil {
		t.Fatalf("Capacity json: %v", err)
	}
	var report CapacityReport
	if err := json.Unmarshal(outBuf.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal capacity json: %v", err)
	}
	gotByPool := make(map[string]string, len(report.ResourcePools))
	for _, p := range report.ResourcePools {
		gotByPool[p.Pool] = p.Topology
	}
	if gotByPool["elastic-cpu"] != naming.DefaultCPUTopologyName {
		t.Fatalf("elastic-cpu topology = %q, want %q", gotByPool["elastic-cpu"], naming.DefaultCPUTopologyName)
	}
	if gotByPool["cpu-generic"] != naming.DefaultCPUTopologyName {
		t.Fatalf("cpu-generic topology = %q, want %q", gotByPool["cpu-generic"], naming.DefaultCPUTopologyName)
	}
	if gotByPool["elastic-5090"] != naming.DefaultClusterTopologyName {
		t.Fatalf("elastic-5090 topology = %q, want %q", gotByPool["elastic-5090"], naming.DefaultClusterTopologyName)
	}
}
