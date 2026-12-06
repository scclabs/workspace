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
	"errors"
	"fmt"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/capacity"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestCiliumNetworkPolicyAllowlistAndDeny(t *testing.T) {
	cfg := &platform.Config{}
	cfg.Network.DNSNamespace = "kube-system"
	cfg.Network.SandboxNamespace = "agent-sandbox-system"
	cfg.Network.SystemNamespaces = []string{"ingress-nginx", "kubeport-system"}
	cfg.Network.AllowedEgressNamespaces = []string{"harbor", "kubeport-system"}
	cfg.Network.AllowedEgressCIDRs = []string{"172.23.0.1/32"}
	cfg.Gateway.Name = "shared-gw"
	cfg.Gateway.Namespace = "envoy-gateway-system"
	cfg.Ingress.Domain = "dev1.example.com"
	cfg.Ingress.Port = 7443

	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "ai-team"},
		Spec: v1.WorkspaceSpec{
			Network: v1.WorkspaceNetworkSpec{
				EgressMode:         v1.EgressModeAllowlist,
				EgressAllowCIDRs:   []string{"10.10.0.0/16"},
				EgressAllowDomains: []string{"pypi.org", "*.huggingface.co"},
				EgressDenyCIDRs:    []string{"169.254.169.254/32"},
			},
		},
	}

	cnp := ciliumNetworkPolicy(ws, cfg, "ai-team")
	if cnp.GroupVersionKind() != kf.CiliumNetworkPolicyGVK {
		t.Fatalf("GVK = %v, want CiliumNetworkPolicy", cnp.GroupVersionKind())
	}
	egress, _, _ := unstructured.NestedSlice(cnp.Object, "spec", "egress")
	s := fmt.Sprint(egress)
	for _, want := range []string{
		"toEntities:[host]",
		"port:53",
		"matchPattern:*",
		"kube-system",
		"agent-sandbox-system",
		"harbor",
		"envoy-gateway-system",
		"172.23.0.1/32",
		"toEntities:[host remote-node cluster]",
		"port:7443",
		"matchName:pypi.org",
		"matchPattern:*.huggingface.co",
		"10.10.0.0/16",
	} {
		if !strings.Contains(s, want) {
			t.Fatalf("missing %q in Cilium egress rules: %s", want, s)
		}
	}
	deny, _, _ := unstructured.NestedSlice(cnp.Object, "spec", "egressDeny")
	if !strings.Contains(fmt.Sprint(deny), "169.254.169.254/32") {
		t.Fatalf("missing Cilium egressDeny rule: %v", deny)
	}
}

func TestCiliumNetworkPolicyModes(t *testing.T) {
	cfg := &platform.Config{}
	cfg.Network.DNSNamespace = "kube-system"
	cfg.Ingress.Domain = "dev1.example.com"

	for _, mode := range []v1.EgressMode{v1.EgressModeAllowAll} {
		ws := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: "team-open"},
			Spec:       v1.WorkspaceSpec{Network: v1.WorkspaceNetworkSpec{EgressMode: mode}},
		}
		cnp := ciliumNetworkPolicy(ws, cfg, "team-open")
		egress, _, _ := unstructured.NestedSlice(cnp.Object, "spec", "egress")
		s := fmt.Sprint(egress)
		if !strings.Contains(s, "toEntities:[host]") || !strings.Contains(s, "port:53") {
			t.Fatalf("%s missing host NodeLocalDNS rule: %s", mode, s)
		}
		if strings.Contains(s, "toEntities:[all]") {
			t.Fatalf("%s must not allow toEntities:[all]: %s", mode, s)
		}
		if !strings.Contains(s, "toEntities:[world]") {
			t.Fatalf("%s missing toEntities:[world]: %s", mode, s)
		}
		if !strings.Contains(s, "toEntities:[kube-apiserver]") || !strings.Contains(s, "port:6443") {
			t.Fatalf("%s missing port-scoped kube-apiserver egress rule: %s", mode, s)
		}
		if !strings.Contains(s, "toEntities:[host remote-node cluster]") || !strings.Contains(s, "port:443") {
			t.Fatalf("%s missing ingress VIP port rule: %s", mode, s)
		}
		if strings.Contains(s, "matchPattern:*") {
			t.Fatalf("%s should not install DNS L7 proxy interception: %s", mode, s)
		}
	}

	wsDeny := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-deny"},
		Spec:       v1.WorkspaceSpec{Network: v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeDenyAll}},
	}
	cnpDeny := ciliumNetworkPolicy(wsDeny, cfg, "team-deny")
	egressDeny, _, _ := unstructured.NestedSlice(cnpDeny.Object, "spec", "egress")
	sDeny := fmt.Sprint(egressDeny)
	if strings.Contains(sDeny, "toEntities:[all]") || strings.Contains(sDeny, "toEntities:[world]") {
		t.Fatalf("DenyAll must not allow all/world egress: %s", sDeny)
	}
	if !strings.Contains(sDeny, "port:443") {
		t.Fatalf("DenyAll with empty Ingress.Port should default internal ingress port to 443: %s", sDeny)
	}
}

func TestKueueV1Beta2Only(t *testing.T) {
	v1beta1 := meta.NewDefaultRESTMapper([]schema.GroupVersion{{Group: kf.KueueGroup, Version: "v1beta1"}})
	v1beta2 := meta.NewDefaultRESTMapper([]schema.GroupVersion{kf.KueueGroupVersion})
	for _, kind := range []string{"ResourceFlavor", "ClusterQueue", "LocalQueue", "Cohort"} {
		v1beta1.Add(schema.GroupVersionKind{Group: kf.KueueGroup, Version: "v1beta1", Kind: kind}, meta.RESTScopeRoot)
		v1beta2.Add(kf.KueueGroupVersion.WithKind(kind), meta.RESTScopeRoot)
	}
	if kf.KueueInstalled(v1beta1) {
		t.Fatal("KueueInstalled() must be false when only v1beta1 is served")
	}
	if !kf.KueueInstalled(v1beta2) {
		t.Fatal("KueueInstalled() must be true when v1beta2 is served")
	}

	cqV2 := kf.ClusterQueue(kf.ClusterQueueOptions{
		Namespace: "team-a",
		QueueName: "spot",
		Cohort:    "root-gpu-pool",
		Flavors:   []kf.FlavorQuota{{Name: "h800-rdma", NominalGPU: 0}},
	})
	if c, _, _ := unstructured.NestedString(cqV2.Object, "spec", "cohortName"); c != "root-gpu-pool" {
		t.Fatalf("expected v1beta2 spec.cohortName=root-gpu-pool, got %q", c)
	}
	nsMatch, _, _ := unstructured.NestedString(cqV2.Object, "spec", "namespaceSelector", "matchLabels", "kubernetes.io/metadata.name")
	if nsMatch != "team-a" {
		t.Fatalf("expected v1beta2 namespaceSelector matchLabels kubernetes.io/metadata.name=team-a, got %q", nsMatch)
	}
}

func TestResourceQuotaNonComputeOnlyAndOnDemand(t *testing.T) {
	emptyWS := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "empty"}}
	if rq := resourceQuota(emptyWS, nil, "empty", nil); rq != nil {
		t.Fatalf("expected nil ResourceQuota when no caps or suspend configured, got %+v", rq)
	}

	scSize := resource.MustParse("500Gi")
	maxStorage := resource.MustParse("200Gi")
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-b"},
		Spec: v1.WorkspaceSpec{
			Suspend: true,
			Quota: v1.WorkspaceQuota{
				MaxPods:    25,
				MaxStorage: &maxStorage,
				StorageClasses: []v1.StorageClassQuota{{
					StorageClassName: "ceph-fs",
					Storage:          &scSize,
				}},
			},
		},
	}
	rq := resourceQuota(ws, nil, "team-b", nil)
	if rq == nil {
		t.Fatal("expected ResourceQuota when suspend and storage limits are set")
	}
	if pods := rq.Spec.Hard[corev1.ResourcePods]; pods.Value() != 0 {
		t.Fatalf("suspended pods quota = %d, want 0", pods.Value())
	}
	if sto := rq.Spec.Hard[corev1.ResourceRequestsStorage]; sto.Cmp(resource.MustParse("200Gi")) != 0 {
		t.Fatalf("storage quota = %s, want 200Gi", sto.String())
	}
	for _, forbidden := range []corev1.ResourceName{
		corev1.ResourceRequestsCPU,
		corev1.ResourceRequestsMemory,
		"requests.nvidia.com/gpu",
	} {
		if _, exists := rq.Spec.Hard[forbidden]; exists {
			t.Fatalf("ResourceQuota must not set compute resource %q (managed by Kueue)", forbidden)
		}
	}

	ws.Spec.Suspend = false
	rqLive := resourceQuota(ws, nil, "team-b", nil)
	if pods := rqLive.Spec.Hard[corev1.ResourcePods]; pods.Value() != 25 {
		t.Fatalf("active pods quota = %d, want 25", pods.Value())
	}

	maxCPU := resource.MustParse("64")
	maxMem := resource.MustParse("256Gi")
	ws.Spec.Quota.MaxCPU = &maxCPU
	ws.Spec.Quota.MaxMemory = &maxMem
	rqCompute := resourceQuota(ws, nil, "team-b", nil)
	if cpu := rqCompute.Spec.Hard[corev1.ResourceRequestsCPU]; cpu.Cmp(maxCPU) != 0 {
		t.Fatalf("cpu requests quota = %s, want 64", cpu.String())
	}
	if cpuLim := rqCompute.Spec.Hard[corev1.ResourceLimitsCPU]; cpuLim.Cmp(maxCPU) != 0 {
		t.Fatalf("cpu limits quota = %s, want 64", cpuLim.String())
	}
	if mem := rqCompute.Spec.Hard[corev1.ResourceRequestsMemory]; mem.Cmp(maxMem) != 0 {
		t.Fatalf("memory requests quota = %s, want 256Gi", mem.String())
	}
	if memLim := rqCompute.Spec.Hard[corev1.ResourceLimitsMemory]; memLim.Cmp(maxMem) != 0 {
		t.Fatalf("memory limits quota = %s, want 256Gi", memLim.String())
	}

	if got := effectiveInstanceTypePolicy(ws, nil); got != v1.InstanceTypePolicyStrict {
		t.Fatalf("default instanceTypePolicy = %q, want Strict", got)
	}
	optCfg := &platform.Config{}
	optCfg.InstanceTypes.DefaultPolicy = "Optional"
	if got := effectiveInstanceTypePolicy(ws, optCfg); got != v1.InstanceTypePolicyOptional {
		t.Fatalf("platform-defaulted instanceTypePolicy = %q, want Optional", got)
	}
	ws.Spec.Compute = &v1.WorkspaceComputeSpec{InstanceTypePolicy: v1.InstanceTypePolicyStrict}
	if got := effectiveInstanceTypePolicy(ws, optCfg); got != v1.InstanceTypePolicyStrict {
		t.Fatalf("explicit Strict must override platform Optional, got %q", got)
	}
	ws.Spec.Compute = &v1.WorkspaceComputeSpec{InstanceTypePolicy: v1.InstanceTypePolicyOptional}
	if got := effectiveInstanceTypePolicy(ws, nil); got != v1.InstanceTypePolicyOptional {
		t.Fatalf("configured instanceTypePolicy = %q, want Optional", got)
	}

	// Native maxGPUs quota: 0 forbids GPU, positive caps requests.nvidia.com/gpu.
	zeroGPU := int32(0)
	ws.Spec.Quota.MaxGPUs = &zeroGPU
	rqZeroGPU := resourceQuota(ws, nil, "team-b", nil)
	if q, ok := rqZeroGPU.Spec.Hard["requests.nvidia.com/gpu"]; !ok || q.Value() != 0 {
		t.Fatalf("maxGPUs=0 quota = %v (present=%v), want 0", q, ok)
	}
	eightGPU := int32(8)
	ws.Spec.Quota.MaxGPUs = &eightGPU
	rqEightGPU := resourceQuota(ws, nil, "team-b", nil)
	if q, ok := rqEightGPU.Spec.Hard["requests.nvidia.com/gpu"]; !ok || q.Value() != 8 {
		t.Fatalf("maxGPUs=8 quota = %v (present=%v), want 8", q, ok)
	}
}

func TestResourceQuotaStoragePoolsAllowlist(t *testing.T) {
	size := resource.MustParse("100Gi")
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-c"},
		Spec: v1.WorkspaceSpec{
			StoragePools: []string{"shared-fs"},
			Quota: v1.WorkspaceQuota{StorageClasses: []v1.StorageClassQuota{
				{StorageClassName: "shared-fs", Storage: &size},
				{StorageClassName: "local-nvme", Storage: &size},
			}},
		},
	}
	rq := resourceQuota(ws, nil, "team-c", []string{"shared-fs", "local-nvme", "block-nvme"})
	if rq == nil {
		t.Fatal("expected ResourceQuota for storagePools allowlist")
	}
	pvcKey := func(sc string) corev1.ResourceName {
		return corev1.ResourceName(sc + ".storageclass.storage.k8s.io/persistentvolumeclaims")
	}
	for _, denied := range []string{"local-nvme", "block-nvme"} {
		if q, ok := rq.Spec.Hard[pvcKey(denied)]; !ok || q.Value() != 0 {
			t.Fatalf("StorageClass %s must be capped at 0 PVCs, got %v (present=%v)", denied, q, ok)
		}
	}
	if _, ok := rq.Spec.Hard["local-nvme.storageclass.storage.k8s.io/requests.storage"]; ok {
		t.Fatal("a denied StorageClass must not keep its capacity cap")
	}
	if _, ok := rq.Spec.Hard[pvcKey("shared-fs")]; ok {
		t.Fatal("allowed StorageClass must not be capped by the allowlist")
	}
	if q := rq.Spec.Hard["shared-fs.storageclass.storage.k8s.io/requests.storage"]; q.Cmp(size) != 0 {
		t.Fatalf("allowed StorageClass capacity = %s, want 100Gi", q.String())
	}
}

func TestObservabilityStatus(t *testing.T) {
	if got := observabilityStatus(&platform.Config{}, "team-a"); got != nil {
		t.Fatalf("unconfigured observability = %+v, want nil", got)
	}

	cfg := &platform.Config{}
	cfg.Observability.MetricsGatewayURL = "https://metrics.example.com"
	cfg.Observability.GrafanaURL = "https://grafana.example.com"
	got := observabilityStatus(cfg, "team-a")
	if got == nil {
		t.Fatal("observability status is nil")
	}
	if want := "https://metrics.example.com/ns/team-a/prometheus"; got.MetricsURL != want {
		t.Fatalf("metricsURL = %q, want %q", got.MetricsURL, want)
	}
	if got.GrafanaURL != "https://grafana.example.com" {
		t.Fatalf("grafanaURL = %q", got.GrafanaURL)
	}

	// Grafana alone still publishes a status block.
	cfg2 := &platform.Config{}
	cfg2.Observability.GrafanaURL = "https://grafana.example.com"
	got2 := observabilityStatus(cfg2, "team-a")
	if got2 == nil || got2.MetricsURL != "" || got2.GrafanaURL == "" {
		t.Fatalf("grafana-only status = %+v", got2)
	}

	// Dynamic MetricsTenant projection populates Secrets and Grafana Org ID/URL.
	sch := runtime.NewScheme()
	mtObj := &unstructured.Unstructured{}
	mtObj.SetGroupVersionKind(metricsTenantGVK)
	mtObj.SetNamespace("team-a")
	mtObj.SetName(singletonCRName)
	mtObj.Object["status"] = map[string]any{
		"phase":             "Ready",
		"metricsURL":        "https://metrics.example.com/ns/team-a/prometheus",
		"credentialsSecret": "observability-credentials",
		"grafana": map[string]any{
			"phase":       "Ready",
			"url":         "https://grafana.example.com/?orgId=7",
			"orgID":       int64(7),
			"loginSecret": "observability-grafana-login",
		},
	}
	fc := fake.NewClientBuilder().WithScheme(sch).WithObjects(mtObj).Build()
	proj, pending, err := projectObservabilityStatus(t.Context(), fc, cfg, "team-a")
	if err != nil || pending || proj == nil {
		t.Fatalf("projectObservabilityStatus = %+v pending=%v err=%v", proj, pending, err)
	}
	if proj.CredentialsSecret != "observability-credentials" ||
		proj.GrafanaOrgID != 7 ||
		proj.GrafanaURL != "https://grafana.example.com/?orgId=7" ||
		proj.GrafanaLoginSecret != "observability-grafana-login" {
		t.Fatalf("unexpected projected status: %+v", proj)
	}

	// Missing MetricsTenant falls back cleanly to static platform URLs.
	emptyFC := fake.NewClientBuilder().WithScheme(sch).Build()
	fb, fbPending, fbErr := projectObservabilityStatus(t.Context(), emptyFC, cfg, "team-a")
	if fbErr != nil || fbPending || fb == nil || fb.MetricsURL != "https://metrics.example.com/ns/team-a/prometheus" {
		t.Fatalf("fallback status = %+v pending=%v err=%v", fb, fbPending, fbErr)
	}
}

func TestEffectiveDefaultQueue(t *testing.T) {
	desiredBoth := []capacity.NamespaceQueueLane{
		{Name: naming.OndemandQueueName},
		{Name: naming.SpotQueueName},
	}
	desiredSpotOnly := []capacity.NamespaceQueueLane{
		{Name: naming.SpotQueueName},
	}
	cfgDefault, _ := platform.Parse(nil)
	cfgSpotDefault, _ := platform.Parse([]byte("compute:\n  ondemandEnabled: false\n  defaultQueue: spot\n"))

	cases := []struct {
		name    string
		nq      *v1.NamespaceQueue
		desired []capacity.NamespaceQueueLane
		cfg     *platform.Config
		want    string
	}{
		{name: "empty defaults to ondemand", nq: &v1.NamespaceQueue{}, desired: desiredBoth, cfg: cfgDefault, want: naming.OndemandQueueName},
		{name: "spot selected", nq: &v1.NamespaceQueue{Spec: v1.NamespaceQueueSpec{DefaultQueue: naming.SpotQueueName}}, desired: desiredBoth, cfg: cfgDefault, want: naming.SpotQueueName},
		{name: "platform defaultQueue=spot", nq: &v1.NamespaceQueue{}, desired: desiredBoth, cfg: cfgSpotDefault, want: naming.SpotQueueName},
		{name: "spot-only queue falls back to spot", nq: &v1.NamespaceQueue{}, desired: desiredSpotOnly, cfg: cfgDefault, want: naming.SpotQueueName},
		{name: "missing queue falls back to first available", nq: &v1.NamespaceQueue{Spec: v1.NamespaceQueueSpec{DefaultQueue: "unknown"}}, desired: desiredBoth, cfg: cfgDefault, want: naming.OndemandQueueName},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := capacity.EffectiveDefaultQueue(tc.nq, tc.desired, tc.cfg.Compute); got != tc.want {
				t.Fatalf("EffectiveDefaultQueue() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestDefaultEgressDenyCIDRsAndEmptySandboxNamespace(t *testing.T) {
	cfg, err := platform.Parse([]byte(`
network:
  sandboxNamespace: ""
`))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "oss-team"},
		Spec: v1.WorkspaceSpec{
			Network: v1.WorkspaceNetworkSpec{
				EgressMode: v1.EgressModeAllowAll,
			},
		},
	}

	np := networkPolicy(ws, cfg, "oss-team")
	if strings.Contains(fmt.Sprint(np.Spec.Ingress), "agent-sandbox-system") {
		t.Fatalf("empty sandboxNamespace must not appear in Ingress rules: %+v", np.Spec.Ingress)
	}
	if !strings.Contains(fmt.Sprint(np.Spec.Egress), "169.254.169.254/32") {
		t.Fatalf("expected default IMDS deny CIDR 169.254.169.254/32 in AllowAll NetworkPolicy egress: %+v", np.Spec.Egress)
	}
	if strings.Contains(fmt.Sprint(np.Spec.Egress), "DoesNotExist") {
		t.Fatalf("isolated AllowAll NetworkPolicy must not open all non-workspace namespaces (e.g. kube-system): %+v", np.Spec.Egress)
	}

	cnp := ciliumNetworkPolicy(ws, cfg, "oss-team")
	deny, _, _ := unstructured.NestedSlice(cnp.Object, "spec", "egressDeny")
	if !strings.Contains(fmt.Sprint(deny), "169.254.169.254/32") {
		t.Fatalf("expected default IMDS deny CIDR in CiliumNetworkPolicy egressDeny: %v", deny)
	}

	// Allowlist mode subtracts denied CIDRs from matching supernets and drops exact denied CIDRs.
	wsAllowlist := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "oss-allow"},
		Spec: v1.WorkspaceSpec{
			Network: v1.WorkspaceNetworkSpec{
				EgressMode:       v1.EgressModeAllowlist,
				EgressAllowCIDRs: []string{"169.254.169.254/32", "169.254.0.0/16", "10.20.0.0/16"},
			},
		},
	}
	npAllow := networkPolicy(wsAllowlist, cfg, "oss-allow")
	var foundAllow10, foundSupernetWithExcept bool
	for _, peer := range npAllow.Spec.Egress[0].To {
		if peer.IPBlock == nil {
			continue
		}
		if peer.IPBlock.CIDR == "169.254.169.254/32" {
			t.Fatalf("denied CIDR 169.254.169.254/32 must be dropped from Allowlist: %+v", peer.IPBlock)
		}
		if peer.IPBlock.CIDR == "10.20.0.0/16" {
			foundAllow10 = true
		}
		if peer.IPBlock.CIDR == "169.254.0.0/16" && len(peer.IPBlock.Except) == 1 && peer.IPBlock.Except[0] == "169.254.169.254/32" {
			foundSupernetWithExcept = true
		}
	}
	if !foundAllow10 {
		t.Fatalf("expected 10.20.0.0/16 allowed: %+v", npAllow.Spec.Egress)
	}
	if !foundSupernetWithExcept {
		t.Fatalf("expected 169.254.0.0/16 with Except [169.254.169.254/32]: %+v", npAllow.Spec.Egress)
	}
}

func TestBasicProfileReconcileQueuesSkipsNodeAndPoolList(t *testing.T) {
	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	_ = v1.AddToScheme(s)

	basicNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "basic-ws"}}
	poolNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "basic-ws-pool"}}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(basicNS, poolNS).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			switch list.(type) {
			case *corev1.NodeList, *v1.ResourcePoolList:
				return errors.New("Node/ResourcePool List must not be called when Kueue and ResourcePool are disabled")
			}
			return cl.List(ctx, list, opts...)
		},
	}).Build()

	r := &NamespaceQueueReconciler{
		Client:              c,
		APIReader:           c,
		Kueue:               false,
		ResourcePoolEnabled: false,
	}
	cfg, _ := platform.Parse(nil)
	nq := &v1.NamespaceQueue{ObjectMeta: metav1.ObjectMeta{Name: "basic-ws"}}
	if err := r.reconcileQueues(context.Background(), nq, basicNS, cfg, ""); err != nil {
		t.Fatalf("reconcileQueues in basic mode failed: %v", err)
	}
	qCond := meta.FindStatusCondition(nq.Status.Conditions, v1.ConditionQueues)
	if qCond == nil || qCond.Status != metav1.ConditionFalse || qCond.Reason != reasonDisabled ||
		nq.Status.LocalQueue != "" || nq.Status.ClusterQueue != "" {
		t.Fatalf("unexpected basic queue status: %+v", nq.Status)
	}

	// Setting spec.resourcePools when ResourcePool controller is disabled reports ResourcePoolDisabled.
	nqWithPool := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "basic-ws-pool"},
		Spec:       v1.NamespaceQueueSpec{ResourcePools: []string{"h800-rdma"}},
	}
	if err := r.reconcileQueues(context.Background(), nqWithPool, poolNS, cfg, ""); err != nil {
		t.Fatalf("reconcileQueues returned unexpected error: %v", err)
	}
	readyCond := meta.FindStatusCondition(nqWithPool.Status.Conditions, v1.ConditionReady)
	if readyCond == nil || readyCond.Status != metav1.ConditionFalse || readyCond.Reason != reasonResourcePoolOff {
		t.Fatalf("expected Ready=False Reason=ResourcePoolDisabled when spec.resourcePools is set while disabled, got %+v", readyCond)
	}
}

func TestCiliumAndNetworkPolicyIntranetAndNodePortHardening(t *testing.T) {
	cfg, err := platform.Parse([]byte(`
ingress:
  domain: dev1.bz1.paratera.com
  port: 7443
network:
  dnsNamespace: kube-system
  systemNamespaces: [ingress-nginx, kubeport-system]
  allowedEgressNamespaces: [harbor, kubeport-system]
  intranetCIDRs:
    - cidr: 10.243.144.0/22
      except:
        - 10.243.144.51/32
        - 10.243.145.105/32
    - cidr: 10.0.0.0/8
      except: [10.243.144.0/22]
    - cidr: 172.16.0.0/12
      except: [172.24.0.0/13, 172.23.0.0/16]
    - cidr: 192.168.0.0/16
    - cidr: 100.64.0.0/10
    - cidr: 169.254.169.254/32
  nodeCIDRs: [10.243.144.0/22]
  nodeIPs: [10.243.144.51, 10.243.145.105]
  deniedNodePorts: ["22", "8080", "2379", "9100", "10250", "30000-32767"]
  podCIDRs: [172.24.0.0/13]
  serviceCIDRs: [172.23.0.0/16]
defaultQuota:
  persistentVolumeClaims: 50
  services: 30
  secrets: 100
  configMaps: 100
  nodePorts: 0
  loadBalancers: 0
`))
	if err != nil {
		t.Fatalf("Parse config failed: %v", err)
	}

	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "modelbest"},
		Spec: v1.WorkspaceSpec{
			Network: v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowAll},
		},
	}

	cnp := ciliumNetworkPolicy(ws, cfg, "modelbest")
	egress, _, _ := unstructured.NestedSlice(cnp.Object, "spec", "egress")
	egressStr := fmt.Sprint(egress)
	if strings.Contains(egressStr, "toEntities:[all]") {
		t.Fatalf("AllowAll CNP must not contain toEntities:[all]: %s", egressStr)
	}
	if !strings.Contains(egressStr, "toEntities:[world]") {
		t.Fatalf("AllowAll CNP missing toEntities:[world]: %s", egressStr)
	}
	if !strings.Contains(egressStr, "toEntities:[kube-apiserver]") || !strings.Contains(egressStr, "port:6443") {
		t.Fatalf("AllowAll CNP missing port-scoped kube-apiserver egress: %s", egressStr)
	}
	if !strings.Contains(egressStr, "port:7443") {
		t.Fatalf("AllowAll CNP missing ingress port 7443 allow rule: %s", egressStr)
	}

	// Verify there is a ports-only DNS rule (port 53 with NO to* selectors).
	foundPortsOnlyDNS := false
	for _, raw := range egress {
		rule, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		hasToSelector := false
		for k := range rule {
			if strings.HasPrefix(k, "to") && k != keyToPorts {
				hasToSelector = true
				break
			}
		}
		if !hasToSelector && strings.Contains(fmt.Sprint(rule[keyToPorts]), "port:53") {
			foundPortsOnlyDNS = true
			break
		}
	}
	if !foundPortsOnlyDNS {
		t.Fatalf("AllowAll CNP must contain a ports-only DNS (53) rule without to* selectors: %v", egress)
	}

	// Verify egressDeny contains toCIDRSet with except, entity-level node port deny,
	// numeric endPort for ranges, and NEVER denies port 6443.
	deny, _, _ := unstructured.NestedSlice(cnp.Object, "spec", "egressDeny")
	denyStr := fmt.Sprint(deny)
	if !strings.Contains(denyStr, "toCIDRSet") || !strings.Contains(denyStr, "except:[10.243.144.51/32 10.243.145.105/32]") {
		t.Fatalf("CNP egressDeny missing toCIDRSet with node IP exceptions: %s", denyStr)
	}
	if !strings.Contains(denyStr, "toEntities:[host remote-node kube-apiserver]") {
		t.Fatalf("CNP egressDeny missing entity-scoped node management port deny: %s", denyStr)
	}
	if !strings.Contains(denyStr, "port:9100") || !strings.Contains(denyStr, "port:30000") || !strings.Contains(denyStr, "endPort:32767") {
		t.Fatalf("CNP egressDeny missing expected node ports / endPort range: %s", denyStr)
	}
	if strings.Contains(denyStr, "port:6443") {
		t.Fatalf("CNP egressDeny must never deny API port 6443: %s", denyStr)
	}

	// Verify native NetworkPolicy Except includes all intranetCIDRs + pod/service CIDRs,
	// has a ports-only DNS rule, and has a dedicated port-scoped NodeIPs allow rule.
	np := networkPolicy(ws, cfg, "modelbest")
	var foundWorldBlock, foundNodePeer, foundNPPortsOnlyDNS bool
	for _, rule := range np.Spec.Egress {
		if len(rule.To) == 0 && len(rule.Ports) == 2 && rule.Ports[0].Port.IntVal == 53 {
			foundNPPortsOnlyDNS = true
		}
		for _, peer := range rule.To {
			if peer.IPBlock == nil {
				continue
			}
			if peer.IPBlock.CIDR == "0.0.0.0/0" {
				foundWorldBlock = true
				for _, want := range []string{
					"10.243.144.0/22", "10.0.0.0/8", "172.16.0.0/12",
					"192.168.0.0/16", "100.64.0.0/10", "169.254.169.254/32",
					"172.24.0.0/13", "172.23.0.0/16",
				} {
					if !strings.Contains(fmt.Sprint(peer.IPBlock.Except), want) {
						t.Fatalf("native NetworkPolicy 0.0.0.0/0 Except missing %s: %v", want, peer.IPBlock.Except)
					}
				}
			}
			if peer.IPBlock.CIDR == "10.243.144.51/32" && len(rule.Ports) > 0 {
				foundNodePeer = true
			}
		}
	}
	if !foundWorldBlock || !foundNodePeer || !foundNPPortsOnlyDNS {
		t.Fatalf("native NetworkPolicy missing expected rules: world=%v nodePeer=%v portsOnlyDNS=%v egress=%+v",
			foundWorldBlock, foundNodePeer, foundNPPortsOnlyDNS, np.Spec.Egress)
	}

	// Verify DefaultQuota is merged into Workspace ResourceQuota.
	rq := resourceQuota(ws, cfg, "modelbest", nil)
	if rq == nil {
		t.Fatal("expected ResourceQuota when platform DefaultQuota is configured")
	}
	for k, want := range map[corev1.ResourceName]int64{
		corev1.ResourceName("count/persistentvolumeclaims"): 50,
		corev1.ResourceName("count/services"):               30,
		corev1.ResourceName("count/secrets"):                100,
		corev1.ResourceName("count/configmaps"):             100,
		corev1.ResourceServicesNodePorts:                    0,
		corev1.ResourceServicesLoadBalancers:                0,
	} {
		q, ok := rq.Spec.Hard[k]
		if !ok || q.Value() != want {
			t.Fatalf("default quota %s = %v (present=%v), want %d", k, q, ok, want)
		}
	}
}

func TestBuildMultiNetworkPolicy(t *testing.T) {
	mnp := buildMultiNetworkPolicy(
		"team-alpha",
		naming.NamespaceRoCENetworkPolicyName,
		"spiderpool/hca-0,spiderpool/hca-1",
		ownerLabels(naming.OwnerKindNamespaceNetwork),
		[]string{"team-beta", "team-alpha", "team-beta", " "},
	)
	if mnp.GroupVersionKind() != kf.MultiNetworkPolicyGVK {
		t.Fatalf("GVK = %v, want %v", mnp.GroupVersionKind(), kf.MultiNetworkPolicyGVK)
	}
	if got := mnp.GetAnnotations()[annotationMultiNetworkPolicyFor]; got != "spiderpool/hca-0,spiderpool/hca-1" {
		t.Fatalf("policy-for annotation = %q, want spiderpool/hca-0,spiderpool/hca-1", got)
	}
	policyTypes, _, _ := unstructured.NestedSlice(mnp.Object, "spec", "policyTypes")
	if len(policyTypes) != 2 || policyTypes[0] != "Ingress" || policyTypes[1] != "Egress" {
		t.Fatalf("policyTypes = %v, want [Ingress Egress]", policyTypes)
	}
	ingress, _, _ := unstructured.NestedSlice(mnp.Object, "spec", "ingress")
	egress, _, _ := unstructured.NestedSlice(mnp.Object, "spec", "egress")
	if len(ingress) != 1 || len(egress) != 1 {
		t.Fatalf("expected 1 ingress and 1 egress rule, got ingress=%v egress=%v", ingress, egress)
	}
	from, _, _ := unstructured.NestedSlice(ingress[0].(map[string]any), "from")
	to, _, _ := unstructured.NestedSlice(egress[0].(map[string]any), "to")
	// Single namespaceSelector peer with matchExpressions In: [team-alpha, team-beta].
	if len(from) != 1 || len(to) != 1 {
		t.Fatalf("expected 1 collapsed namespaceSelector peer per direction, got from=%v to=%v", from, to)
	}
	for _, dir := range []struct {
		name  string
		peers []any
	}{{"ingress", from}, {"egress", to}} {
		peer := dir.peers[0].(map[string]any)
		if _, hasPodSel := peer["podSelector"]; hasPodSel {
			t.Fatalf("%s peer must use explicit namespaceSelector (not bare podSelector): %v", dir.name, peer)
		}
		exprs, _, _ := unstructured.NestedSlice(peer, "namespaceSelector", "matchExpressions")
		if len(exprs) != 1 {
			t.Fatalf("%s matchExpressions = %v, want 1", dir.name, exprs)
		}
		vals, _, _ := unstructured.NestedSlice(exprs[0].(map[string]any), "values")
		if len(vals) != 2 || vals[0] != "team-alpha" || vals[1] != "team-beta" {
			t.Fatalf("%s allowed namespaces = %v, want [team-alpha team-beta]", dir.name, vals)
		}
	}
}

func networkPolicy(ws *v1.Workspace, cfg *platform.Config, ns string) *networkingv1.NetworkPolicy {
	return buildNetworkPolicy(
		ws.Spec.Network, cfg, ns, naming.NetworkPolicyName, workspaceLabels(ws), ws.Name, nil, false,
	)
}

func ciliumNetworkPolicy(ws *v1.Workspace, cfg *platform.Config, ns string) *unstructured.Unstructured {
	return buildCiliumNetworkPolicy(ws.Spec.Network, cfg, ns, naming.CiliumNetworkPolicyName, workspaceLabels(ws))
}

func resourceQuota(ws *v1.Workspace, cfg *platform.Config, ns string, storageClasses []string) *corev1.ResourceQuota {
	var defaults *platform.DefaultQuota
	if cfg != nil {
		defaults = &cfg.DefaultQuota
	}
	return buildResourceQuota(
		ws.Spec.Quota, ws.Spec.Suspend, ws.Spec.StoragePools, ns, naming.ResourceQuotaName, workspaceLabels(ws), storageClasses, defaults,
	)
}
