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
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/managedfields"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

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
	cfg.Ingress.Namespace = "ingress-nginx"
	cfg.Ingress.CIDRs = []string{"198.51.100.10/32"}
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
		"toCIDR:[169.254.25.10/32]",
		"toEntities:[host]",
		"port:53",
		"matchPattern:*",
		"kube-system",
		"agent-sandbox-system",
		"harbor",
		"envoy-gateway-system",
		"172.23.0.1/32",
		"198.51.100.10/32",
		"port:7443",
		"matchName:pypi.org",
		"matchPattern:*.huggingface.co",
		"10.10.0.0/16",
	} {
		if !strings.Contains(s, want) {
			t.Fatalf("missing %q in Cilium egress rules: %s", want, s)
		}
	}
	if strings.Contains(s, "cluster") || strings.Contains(s, "remote-node") {
		t.Fatalf("Cilium egress must never emit blanket cluster/remote-node entity rules: %s", s)
	}
	deny, _, _ := unstructured.NestedSlice(cnp.Object, "spec", "egressDeny")
	if !strings.Contains(fmt.Sprint(deny), "169.254.169.254/32") {
		t.Fatalf("missing Cilium egressDeny rule: %v", deny)
	}
}

func TestCiliumNetworkPolicyModes(t *testing.T) {
	// Domain alone without ingress.namespace or ingress.cidrs must NEVER open reserved:cluster.
	cfgDomainOnly := &platform.Config{}
	cfgDomainOnly.Network.DNSNamespace = "kube-system"
	cfgDomainOnly.Ingress.Domain = "dev1.example.com"
	cnpDomainOnly := ciliumNetworkPolicy(&v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-domain-only"},
		Spec:       v1.WorkspaceSpec{Network: v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowAll}},
	}, cfgDomainOnly, "team-domain-only")
	egressDomainOnly, _, _ := unstructured.NestedSlice(cnpDomainOnly.Object, "spec", "egress")
	if strings.Contains(fmt.Sprint(egressDomainOnly), "cluster") {
		t.Fatalf("Ingress.Domain without namespace/cidrs must never emit cluster entity rule: %v", egressDomainOnly)
	}

	cfg := &platform.Config{}
	cfg.Network.DNSNamespace = "kube-system"
	cfg.Ingress.Domain = "dev1.example.com"
	cfg.Ingress.Namespace = "ingress-nginx"

	for _, mode := range []v1.EgressMode{v1.EgressModeAllowAll} {
		ws := &v1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: "team-open"},
			Spec:       v1.WorkspaceSpec{Network: v1.WorkspaceNetworkSpec{EgressMode: mode}},
		}
		cnp := ciliumNetworkPolicy(ws, cfg, "team-open")
		egress, _, _ := unstructured.NestedSlice(cnp.Object, "spec", "egress")
		s := fmt.Sprint(egress)
		if !strings.Contains(s, "toEntities:[host]") || !strings.Contains(s, "toCIDR:[169.254.25.10/32]") || !strings.Contains(s, "port:53") {
			t.Fatalf("%s missing scoped DNS rules: %s", mode, s)
		}
		if strings.Contains(s, "toEntities:[all]") || strings.Contains(s, "cluster") {
			t.Fatalf("%s must not allow toEntities:[all] or cluster: %s", mode, s)
		}
		if !strings.Contains(s, "toEntities:[world]") {
			t.Fatalf("%s missing toEntities:[world]: %s", mode, s)
		}
		if !strings.Contains(s, "toEntities:[kube-apiserver]") || !strings.Contains(s, "port:6443") {
			t.Fatalf("%s missing port-scoped kube-apiserver egress rule: %s", mode, s)
		}
		if !strings.Contains(s, "ingress-nginx") || !strings.Contains(s, "port:443") {
			t.Fatalf("%s missing scoped ingress namespace port 443 rule: %s", mode, s)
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
	if strings.Contains(sDeny, "toEntities:[all]") || strings.Contains(sDeny, "toEntities:[world]") || strings.Contains(sDeny, "cluster") {
		t.Fatalf("DenyAll must not allow all/world/cluster egress: %s", sDeny)
	}
	if !strings.Contains(sDeny, "ingress-nginx") || !strings.Contains(sDeny, "port:443") {
		t.Fatalf("DenyAll with empty Ingress.Port should default internal ingress port to 443 scoped to ingress-nginx: %s", sDeny)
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

	// Dynamic MetricsTenant projection populates Secrets and Grafana Org ID/URL when enabled and CRD is installed.
	cfg.Integrations.MetricsTenant = true
	mtMapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{metricsTenantGVK.GroupVersion()})
	mtMapper.Add(metricsTenantGVK, meta.RESTScopeNamespace)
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
	proj, pending, err := projectObservabilityStatus(t.Context(), fc, mtMapper, cfg, "team-a")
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
	fb, fbPending, fbErr := projectObservabilityStatus(t.Context(), emptyFC, mtMapper, cfg, "team-a")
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
		{name: "spot selected", nq: &v1.NamespaceQueue{Spec: v1.NamespaceQueueSpec{WorkspaceComputeSpec: v1.WorkspaceComputeSpec{DefaultQueue: naming.SpotQueueName}}}, desired: desiredBoth, cfg: cfgDefault, want: naming.SpotQueueName},
		{name: "platform defaultQueue=spot", nq: &v1.NamespaceQueue{}, desired: desiredBoth, cfg: cfgSpotDefault, want: naming.SpotQueueName},
		{name: "spot-only queue falls back to spot", nq: &v1.NamespaceQueue{}, desired: desiredSpotOnly, cfg: cfgDefault, want: naming.SpotQueueName},
		{name: "missing queue falls back to first available", nq: &v1.NamespaceQueue{Spec: v1.NamespaceQueueSpec{WorkspaceComputeSpec: v1.WorkspaceComputeSpec{DefaultQueue: "unknown"}}}, desired: desiredBoth, cfg: cfgDefault, want: naming.OndemandQueueName},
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
		if peer.IPBlock.CIDR == "169.254.0.0/16" &&
			slices.Contains(peer.IPBlock.Except, "169.254.169.254/32") &&
			slices.Contains(peer.IPBlock.Except, "169.254.170.2/32") {
			foundSupernetWithExcept = true
		}
	}
	if !foundAllow10 {
		t.Fatalf("expected 10.20.0.0/16 allowed: %+v", npAllow.Spec.Egress)
	}
	if !foundSupernetWithExcept {
		t.Fatalf("expected 169.254.0.0/16 with IMDS/ECS Except [169.254.169.254/32, 169.254.170.2/32]: %+v", npAllow.Spec.Egress)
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
  namespace: ingress-nginx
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

	// Verify EVERY port 53 DNS rule is strictly destination-scoped (never a destination-less port 53 tunnel bypass).
	foundScopedDNS := false
	for _, raw := range egress {
		rule, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if !strings.Contains(fmt.Sprint(rule[keyToPorts]), "port:53") {
			continue
		}
		hasToSelector := false
		for k := range rule {
			if strings.HasPrefix(k, "to") && k != keyToPorts {
				hasToSelector = true
				break
			}
		}
		if !hasToSelector {
			t.Fatalf("AllowAll CNP must NEVER emit a destination-less port 53 DNS rule: %v", rule)
		}
		foundScopedDNS = true
	}
	if !foundScopedDNS {
		t.Fatalf("AllowAll CNP missing scoped DNS (53) rules: %v", egress)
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

	// Verify native NetworkPolicy Except includes all intranetCIDRs + nodeCIDRs + pod/service CIDRs,
	// has a strictly destination-scoped DNS rule (never destination-less port 53), and has a dedicated
	// port-scoped NodeIPs allow rule.
	np := networkPolicy(ws, cfg, "modelbest")
	var foundWorldBlock, foundNodePeer, foundNPScopedDNS bool
	for _, rule := range np.Spec.Egress {
		if len(rule.Ports) == 2 && rule.Ports[0].Port != nil && rule.Ports[0].Port.IntVal == 53 {
			if len(rule.To) == 0 {
				t.Fatalf("native NetworkPolicy must NEVER emit a destination-less port 53 DNS rule: %+v", rule)
			}
			var hasNodeLocal, hasDNSNS bool
			for _, peer := range rule.To {
				if peer.IPBlock != nil && peer.IPBlock.CIDR == nodeLocalDNSCIDR {
					hasNodeLocal = true
				}
				if peer.NamespaceSelector != nil && peer.NamespaceSelector.MatchLabels[corev1.LabelMetadataName] == "kube-system" {
					hasDNSNS = true
				}
			}
			if hasNodeLocal && hasDNSNS {
				foundNPScopedDNS = true
			}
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
	if !foundWorldBlock || !foundNodePeer || !foundNPScopedDNS {
		t.Fatalf("native NetworkPolicy missing expected rules: world=%v nodePeer=%v scopedDNS=%v egress=%+v",
			foundWorldBlock, foundNodePeer, foundNPScopedDNS, np.Spec.Egress)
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
	// Ingress peer collapses [team-alpha, team-beta]; egress peer stays intra-namespace only [team-alpha]
	// because no extraEgressNS were provided (ingress peers must never leak into RoCE egress).
	if len(from) != 1 || len(to) != 1 {
		t.Fatalf("expected 1 collapsed namespaceSelector peer per direction, got from=%v to=%v", from, to)
	}
	for _, dir := range []struct {
		name  string
		peers []any
		want  []string
	}{
		{"ingress", from, []string{"team-alpha", "team-beta"}},
		{"egress", to, []string{"team-alpha"}},
	} {
		peer := dir.peers[0].(map[string]any)
		if _, hasPodSel := peer["podSelector"]; hasPodSel {
			t.Fatalf("%s peer must use explicit namespaceSelector (not bare podSelector): %v", dir.name, peer)
		}
		exprs, _, _ := unstructured.NestedSlice(peer, "namespaceSelector", "matchExpressions")
		if len(exprs) != 1 {
			t.Fatalf("%s matchExpressions = %v, want 1", dir.name, exprs)
		}
		vals, _, _ := unstructured.NestedSlice(exprs[0].(map[string]any), "values")
		if len(vals) != len(dir.want) {
			t.Fatalf("%s allowed namespaces = %v, want %v", dir.name, vals, dir.want)
		}
		for i, w := range dir.want {
			if vals[i] != w {
				t.Fatalf("%s allowed namespaces[%d] = %v, want %q (full=%v)", dir.name, i, vals[i], w, vals)
			}
		}
	}
}

func networkPolicy(ws *v1.Workspace, cfg *platform.Config, ns string) *networkingv1.NetworkPolicy {
	return buildNetworkPolicy(
		ws.Spec.Network, cfg, ns, naming.NetworkPolicyName, workspaceLabels(ws), ws.Name, false,
	)
}

func ciliumNetworkPolicy(ws *v1.Workspace, cfg *platform.Config, ns string) *unstructured.Unstructured {
	return buildCiliumNetworkPolicy(ws.Spec.Network, cfg, ns, naming.CiliumNetworkPolicyName, workspaceLabels(ws))
}

func resourceQuota(ws *v1.Workspace, cfg *platform.Config, ns string, storageClasses []string) *corev1.ResourceQuota {
	var defaults *platform.DefaultQuota
	var gpuResources []string
	if cfg != nil {
		defaults = &cfg.DefaultQuota
		gpuResources = cfg.GPU.ResourceNames
	}
	return buildResourceQuota(
		ws.Spec.Quota, ws.Spec.Suspend, ws.Spec.StoragePools, ns, naming.ResourceQuotaName, workspaceLabels(ws), storageClasses, defaults, gpuResources...,
	)
}

func drainEvents(rec *events.FakeRecorder) []string {
	var out []string
	for {
		select {
		case ev := <-rec.Events:
			out = append(out, ev)
		default:
			return out
		}
	}
}

func gatherControllerMetric(t *testing.T, name string, wantLabels map[string]string) (float64, bool) {
	t.Helper()
	families, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		t.Fatalf("Gather metrics: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			if len(m.GetLabel()) != len(wantLabels) {
				continue
			}
			matched := true
			for _, lp := range m.GetLabel() {
				if wantLabels[lp.GetName()] != lp.GetValue() {
					matched = false
					break
				}
			}
			if !matched {
				continue
			}
			if g := m.GetGauge(); g != nil {
				return g.GetValue(), true
			}
			if c := m.GetCounter(); c != nil {
				return c.GetValue(), true
			}
		}
	}
	return 0, false
}

func controllerUnitScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("add client-go scheme: %v", err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatalf("add workspace scheme: %v", err)
	}
	return s
}

func TestObservabilityLogsURLAndMetrics(t *testing.T) {
	// LogsGatewayURL alone produces non-nil status.
	cfgLogsOnly := &platform.Config{}
	cfgLogsOnly.Observability.LogsGatewayURL = "https://logs.example.com"
	got := observabilityStatus(cfgLogsOnly, "team-logs")
	if got == nil || got.LogsURL != "https://logs.example.com/ns/team-logs/logs" || got.MetricsURL != "" || got.GrafanaURL != "" {
		t.Fatalf("logs-only observabilityStatus = %+v", got)
	}

	// MetricsTenant status.logsURL overrides/projects cleanly even when platform URLs are empty.
	sch := runtime.NewScheme()
	mtMapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{metricsTenantGVK.GroupVersion()})
	mtMapper.Add(metricsTenantGVK, meta.RESTScopeNamespace)
	mtObj := &unstructured.Unstructured{}
	mtObj.SetGroupVersionKind(metricsTenantGVK)
	mtObj.SetNamespace("team-logs")
	mtObj.SetName(singletonCRName)
	mtObj.Object["status"] = map[string]any{
		"phase":   "Ready",
		"logsURL": "https://loki.example.com/ns/team-logs/logs",
	}
	fc := fake.NewClientBuilder().WithScheme(sch).WithObjects(mtObj).Build()
	mtCfg := &platform.Config{Integrations: platform.IntegrationsConfig{MetricsTenant: true}}
	proj, pending, err := projectObservabilityStatus(t.Context(), fc, mtMapper, mtCfg, "team-logs")
	if err != nil || pending || proj == nil || proj.LogsURL != "https://loki.example.com/ns/team-logs/logs" {
		t.Fatalf("projectObservabilityStatus logsURL = %+v pending=%v err=%v", proj, pending, err)
	}

	// NamespaceObservabilityReconciler populates logsURL and modular_ready metric, then cleans up on NotFound.
	s := controllerUnitScheme(t)
	nsObj := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "obs-metric-ns"}}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: "workspace-system"},
		Data: map[string]string{
			platform.ConfigKey: "observability:\n  logsGatewayURL: https://logs.example.com\n",
		},
	}
	no := &v1.NamespaceObservability{
		ObjectMeta: metav1.ObjectMeta{Name: singletonCRName, Namespace: "obs-metric-ns", Generation: 1},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(no).WithObjects(nsObj, cm, no).Build()
	rec := &NamespaceObservabilityReconciler{
		Client:    c,
		APIReader: c,
		Config:    &platform.Loader{Reader: c, Namespace: "workspace-system"},
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "obs-metric-ns", Name: singletonCRName}}
	if _, err := rec.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("NamespaceObservability Reconcile: %v", err)
	}
	gotNO := &v1.NamespaceObservability{}
	if err := c.Get(t.Context(), req.NamespacedName, gotNO); err != nil {
		t.Fatalf("get NamespaceObservability: %v", err)
	}
	if gotNO.Status.Phase != registryPhaseReady || gotNO.Status.LogsURL != "https://logs.example.com/ns/obs-metric-ns/logs" {
		t.Fatalf("unexpected NamespaceObservability status: %+v", gotNO.Status)
	}
	if val, ok := gatherControllerMetric(t, "workspace_modular_ready", map[string]string{
		"kind": naming.OwnerKindNamespaceObservability, "name": "obs-metric-ns",
	}); !ok || val != 1 {
		t.Fatalf("expected workspace_modular_ready=1 for NamespaceObservability, got val=%v ok=%v", val, ok)
	}
	if err := c.Delete(t.Context(), gotNO); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile after delete: %v", err)
	}
	if _, ok := gatherControllerMetric(t, "workspace_modular_ready", map[string]string{
		"kind": naming.OwnerKindNamespaceObservability, "name": "obs-metric-ns",
	}); ok {
		t.Fatalf("expected workspace_modular_ready series deleted for removed NamespaceObservability")
	}
}

func TestNetworkEgressAllowNamespacesAndDualStackIPv6(t *testing.T) {
	cfg, err := platform.Parse([]byte(`
network:
  dnsNamespace: kube-system
  systemNamespaces: [ingress-nginx]
  allowedEgressNamespaces: [harbor]
  defaultEgressDenyCIDRs:
    - 169.254.169.254/32
    - fe80::/10
  intranetCIDRs:
    - cidr: 10.0.0.0/8
    - cidr: fc00::/7
  podCIDRs: [10.244.0.0/16, fd00:10:244::/56]
  serviceCIDRs: [10.96.0.0/12, fd00:10:96::/112]
`))
	if err != nil {
		t.Fatalf("Parse dual-stack config: %v", err)
	}

	// 1. AllowAll with dual-stack IPv6 + EgressAllowNamespaces + IngressAllowNamespaces.
	wsOpen := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "ds-open"},
		Spec: v1.WorkspaceSpec{
			Network: v1.WorkspaceNetworkSpec{
				EgressMode:             v1.EgressModeAllowAll,
				IngressAllowNamespaces: []string{"partner-in"},
				EgressAllowNamespaces:  []string{"partner-out", "harbor", "ds-open"},
			},
		},
	}
	npOpen := networkPolicy(wsOpen, cfg, "ds-open")
	if !strings.Contains(fmt.Sprint(npOpen.Spec.Ingress), "partner-in") {
		t.Fatalf("IngressAllowNamespaces missing from NetworkPolicy ingress: %+v", npOpen.Spec.Ingress)
	}
	if !strings.Contains(fmt.Sprint(npOpen.Spec.Egress), "partner-out") {
		t.Fatalf("EgressAllowNamespaces missing from AllowAll NetworkPolicy egress: %+v", npOpen.Spec.Egress)
	}
	var foundV4, foundV6 bool
	for _, peer := range npOpen.Spec.Egress[0].To {
		if peer.IPBlock == nil {
			continue
		}
		if peer.IPBlock.CIDR == "0.0.0.0/0" {
			foundV4 = true
			if strings.Contains(fmt.Sprint(peer.IPBlock.Except), "fc00::/7") {
				t.Fatalf("IPv4 Except must not contain IPv6 CIDRs: %v", peer.IPBlock.Except)
			}
		}
		if peer.IPBlock.CIDR == "::/0" {
			foundV6 = true
			for _, want := range []string{"fe80::/10", "fc00::/7", "fd00:10:244::/56", "fd00:10:96::/112"} {
				if !strings.Contains(fmt.Sprint(peer.IPBlock.Except), want) {
					t.Fatalf("IPv6 ::/0 Except missing %s: %v", want, peer.IPBlock.Except)
				}
			}
			if strings.Contains(fmt.Sprint(peer.IPBlock.Except), "10.0.0.0/8") {
				t.Fatalf("IPv6 Except must not contain IPv4 CIDRs: %v", peer.IPBlock.Except)
			}
		}
	}
	if !foundV4 || !foundV6 {
		t.Fatalf("expected both 0.0.0.0/0 and ::/0 peers in dual-stack AllowAll NetworkPolicy: v4=%v v6=%v", foundV4, foundV6)
	}

	cnpOpen := ciliumNetworkPolicy(wsOpen, cfg, "ds-open")
	egressOpen, _, _ := unstructured.NestedSlice(cnpOpen.Object, "spec", "egress")
	if !strings.Contains(fmt.Sprint(egressOpen), "partner-out") {
		t.Fatalf("EgressAllowNamespaces missing from AllowAll CiliumNetworkPolicy: %v", egressOpen)
	}
	denyOpen, _, _ := unstructured.NestedSlice(cnpOpen.Object, "spec", "egressDeny")
	if !strings.Contains(fmt.Sprint(denyOpen), "fc00::/7") || !strings.Contains(fmt.Sprint(denyOpen), "fe80::/10") {
		t.Fatalf("IPv6 deny CIDRs missing from CiliumNetworkPolicy egressDeny: %v", denyOpen)
	}

	// 2. Pure IPv4 config must NOT emit ::/0 peer.
	ipv4OnlyCfg, err := platform.Parse([]byte("network:\n  podCIDRs: [10.244.0.0/16]\n  defaultEgressDenyCIDRs: [169.254.169.254/32]\n"))
	if err != nil {
		t.Fatal(err)
	}
	npV4Only := networkPolicy(wsOpen, ipv4OnlyCfg, "ds-open")
	if strings.Contains(fmt.Sprint(npV4Only.Spec.Egress), "::/0") {
		t.Fatalf("pure IPv4 config must not emit ::/0 peer: %+v", npV4Only.Spec.Egress)
	}

	// 3. Allowlist with IPv6 allow/deny subtraction + EgressAllowNamespaces.
	wsAllow := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "ds-allow"},
		Spec: v1.WorkspaceSpec{
			Network: v1.WorkspaceNetworkSpec{
				EgressMode:            v1.EgressModeAllowlist,
				EgressAllowNamespaces: []string{"model-serving"},
				EgressAllowCIDRs:      []string{"2001:db8::/32", "fe80::1/128"},
				EgressDenyCIDRs:       []string{"2001:db8:dead::/48"},
			},
		},
	}
	npAllow := networkPolicy(wsAllow, cfg, "ds-allow")
	if !strings.Contains(fmt.Sprint(npAllow.Spec.Egress), "model-serving") {
		t.Fatalf("Allowlist NetworkPolicy missing EgressAllowNamespaces: %+v", npAllow.Spec.Egress)
	}
	var foundV6Allow bool
	for _, peer := range npAllow.Spec.Egress[0].To {
		if peer.IPBlock == nil {
			continue
		}
		if peer.IPBlock.CIDR == "fe80::1/128" {
			t.Fatalf("denied IPv6 CIDR fe80::1/128 must be dropped: %+v", peer.IPBlock)
		}
		if peer.IPBlock.CIDR == "2001:db8::/32" && len(peer.IPBlock.Except) == 1 && peer.IPBlock.Except[0] == "2001:db8:dead::/48" {
			foundV6Allow = true
		}
	}
	if !foundV6Allow {
		t.Fatalf("expected IPv6 allow CIDR 2001:db8::/32 with Except [2001:db8:dead::/48], got %+v", npAllow.Spec.Egress[0].To)
	}
	cnpAllow := ciliumNetworkPolicy(wsAllow, cfg, "ds-allow")
	egressAllow, _, _ := unstructured.NestedSlice(cnpAllow.Object, "spec", "egress")
	if !strings.Contains(fmt.Sprint(egressAllow), "model-serving") || !strings.Contains(fmt.Sprint(egressAllow), "2001:db8::/32") {
		t.Fatalf("Allowlist CiliumNetworkPolicy missing EgressAllowNamespaces/IPv6 CIDR: %v", egressAllow)
	}

	// 4. DenyAll must NOT allow EgressAllowNamespaces.
	wsDeny := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "ds-deny"},
		Spec: v1.WorkspaceSpec{
			Network: v1.WorkspaceNetworkSpec{
				EgressMode:            v1.EgressModeDenyAll,
				EgressAllowNamespaces: []string{"should-be-blocked"},
			},
		},
	}
	npDeny := networkPolicy(wsDeny, cfg, "ds-deny")
	if strings.Contains(fmt.Sprint(npDeny.Spec.Egress), "should-be-blocked") {
		t.Fatalf("DenyAll NetworkPolicy must not include EgressAllowNamespaces: %+v", npDeny.Spec.Egress)
	}
	cnpDeny := ciliumNetworkPolicy(wsDeny, cfg, "ds-deny")
	egressDeny, _, _ := unstructured.NestedSlice(cnpDeny.Object, "spec", "egress")
	if strings.Contains(fmt.Sprint(egressDeny), "should-be-blocked") {
		t.Fatalf("DenyAll CiliumNetworkPolicy must not include EgressAllowNamespaces: %v", egressDeny)
	}

	// 5. MultiNetworkPolicy keeps ingress and egress peer lists strictly separated (no ingress->egress leak).
	mnp := buildMultiNetworkPolicy(
		"team-alpha",
		"spiderpool/hca",
		ownerLabels(naming.OwnerKindNamespaceNetwork),
		[]string{"peer-in"},
		"peer-out",
	)
	mnpIngress, _, _ := unstructured.NestedSlice(mnp.Object, "spec", "ingress")
	mnpEgress, _, _ := unstructured.NestedSlice(mnp.Object, "spec", "egress")
	if !strings.Contains(fmt.Sprint(mnpIngress), "peer-in") || strings.Contains(fmt.Sprint(mnpIngress), "peer-out") {
		t.Fatalf("RoCE ingress must allow peer-in only (not peer-out): %v", mnpIngress)
	}
	if !strings.Contains(fmt.Sprint(mnpEgress), "peer-out") || strings.Contains(fmt.Sprint(mnpEgress), "peer-in") {
		t.Fatalf("RoCE egress must allow peer-out only (not peer-in): %v", mnpEgress)
	}

	// 6. DenyAll + ingressAllowNamespaces=[monitoring] allows RoCE ingress from monitoring ONLY and blocks RoCE egress to monitoring.
	mnpDeny := buildMultiNetworkPolicy(
		"team-alpha",
		"spiderpool/hca",
		ownerLabels(naming.OwnerKindNamespaceNetwork),
		[]string{"monitoring"},
	)
	mnpDenyIn, _, _ := unstructured.NestedSlice(mnpDeny.Object, "spec", "ingress")
	mnpDenyOut, _, _ := unstructured.NestedSlice(mnpDeny.Object, "spec", "egress")
	if !strings.Contains(fmt.Sprint(mnpDenyIn), "monitoring") {
		t.Fatalf("DenyAll RoCE ingress should include monitoring: %v", mnpDenyIn)
	}
	if strings.Contains(fmt.Sprint(mnpDenyOut), "monitoring") {
		t.Fatalf("DenyAll RoCE egress must block monitoring (intra-namespace only): %v", mnpDenyOut)
	}
}

func TestNamespaceNetworkEventsAndMetrics(t *testing.T) {
	s := controllerUnitScheme(t)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "net-ev-ns"}}
	nn := &v1.NamespaceNetwork{
		ObjectMeta: metav1.ObjectMeta{Name: "net-ev-ns", Generation: 1},
		Spec: v1.NamespaceNetworkSpec{
			WorkspaceNetworkSpec: v1.WorkspaceNetworkSpec{
				EgressMode:         v1.EgressModeAllowlist,
				EgressAllowDomains: []string{"pypi.org"},
			},
		},
	}
	roceNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "net-roce-ev-ns"}}
	roceNN := &v1.NamespaceNetwork{
		ObjectMeta: metav1.ObjectMeta{Name: "net-roce-ev-ns", Generation: 1},
	}
	reservedNN := &v1.NamespaceNetwork{
		ObjectMeta: metav1.ObjectMeta{Name: "kube-system", Generation: 1},
	}
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: "workspace-system"},
		Data:       map[string]string{platform.ConfigKey: "network:\n  rocePolicyFor: [spiderpool/hca]\n"},
	}

	// controller-runtime fake SSA rejects IntOrString ports on NetworkPolicy ApplyConfigurationFromUnstructured;
	// emulate upsert for NetworkPolicy in unit test while delegating other kinds to fake Apply.
	upsertApply := interceptor.Funcs{
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			raw, err := json.Marshal(obj)
			if err != nil {
				return err
			}
			var hdr struct {
				Kind string `json:"kind"`
			}
			if json.Unmarshal(raw, &hdr) == nil && hdr.Kind == "NetworkPolicy" {
				np := &networkingv1.NetworkPolicy{}
				if err := json.Unmarshal(raw, np); err != nil {
					return err
				}
				cur := &networkingv1.NetworkPolicy{}
				if err := c.Get(ctx, client.ObjectKeyFromObject(np), cur); apierrors.IsNotFound(err) {
					return c.Create(ctx, np)
				} else if err != nil {
					return err
				}
				np.ResourceVersion = cur.ResourceVersion
				return c.Update(ctx, np)
			}
			return c.Apply(ctx, obj, opts...)
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(nn, roceNN, reservedNN).
		WithObjects(ns, nn, roceNS, roceNN, reservedNN, cfgCM).
		WithInterceptorFuncs(upsertApply).
		Build()
	rec := events.NewFakeRecorder(16)
	r := &NamespaceNetworkReconciler{
		Client:    c,
		APIReader: c,
		Recorder:  rec,
	}

	// 1. DegradedNoCilium emits Warning event once and sets workspace_modular_ready=1.
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "net-ev-ns"}}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile net-ev-ns: %v", err)
	}
	evs := drainEvents(rec)
	if len(evs) != 1 || !strings.Contains(evs[0], reasonDegradedNoCilium) {
		t.Fatalf("expected 1 DegradedNoCilium event, got %v", evs)
	}
	// Second reconcile must NOT duplicate event.
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile net-ev-ns 2nd: %v", err)
	}
	if dup := drainEvents(rec); len(dup) != 0 {
		t.Fatalf("expected no duplicate DegradedNoCilium event, got %v", dup)
	}
	if val, ok := gatherControllerMetric(t, "workspace_modular_ready", map[string]string{
		"kind": naming.OwnerKindNamespaceNetwork, "name": "net-ev-ns",
	}); !ok || val != 1 {
		t.Fatalf("expected workspace_modular_ready=1, got val=%v ok=%v", val, ok)
	}

	// 2. DegradedUnprotectedPodNetns emits Warning event when MultiNetworkPolicy is applied without security-policy=enforce.
	rm := meta.NewDefaultRESTMapper([]schema.GroupVersion{kf.MultiNetworkPolicyGVK.GroupVersion()})
	rm.Add(kf.MultiNetworkPolicyGVK, meta.RESTScopeNamespace)
	rRoCE := &NamespaceNetworkReconciler{
		Client:     c,
		APIReader:  c,
		RESTMapper: rm,
		Config:     &platform.Loader{Reader: c, Namespace: "workspace-system"},
		Recorder:   rec,
	}
	if _, err := rRoCE.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "net-roce-ev-ns"}}); err != nil {
		t.Fatalf("Reconcile roce: %v", err)
	}
	roceEvs := drainEvents(rec)
	if len(roceEvs) != 1 || !strings.Contains(roceEvs[0], reasonDegradedUnprotectedPodNetns) {
		t.Fatalf("expected 1 DegradedUnprotectedPodNetns event, got %v", roceEvs)
	}

	// 3. ReservedNamespace emits Warning event and sets workspace_modular_ready=0.
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "kube-system"}}); err != nil {
		t.Fatalf("Reconcile reserved: %v", err)
	}
	resEvs := drainEvents(rec)
	if len(resEvs) != 1 || !strings.Contains(resEvs[0], reasonReservedNamespace) {
		t.Fatalf("expected ReservedNamespace event, got %v", resEvs)
	}
	if val, ok := gatherControllerMetric(t, "workspace_modular_ready", map[string]string{
		"kind": naming.OwnerKindNamespaceNetwork, "name": "kube-system",
	}); !ok || val != 0 {
		t.Fatalf("expected workspace_modular_ready=0 for reserved ns, got val=%v ok=%v", val, ok)
	}

	// 4. Deleting NamespaceNetwork deletes modular ready metric.
	cur := &v1.NamespaceNetwork{}
	_ = c.Get(t.Context(), req.NamespacedName, cur)
	if err := c.Delete(t.Context(), cur); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("finalize NamespaceNetwork: %v", err)
	}
	if _, ok := gatherControllerMetric(t, "workspace_modular_ready", map[string]string{
		"kind": naming.OwnerKindNamespaceNetwork, "name": "net-ev-ns",
	}); ok {
		t.Fatalf("expected workspace_modular_ready deleted after NamespaceNetwork finalize")
	}
}

func TestNamespaceQuotaLimitRangeAndMultiVendorGPU(t *testing.T) {
	s := controllerUnitScheme(t)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "quota-lr-ns"}}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: "workspace-system"},
		Data: map[string]string{
			platform.ConfigKey: "gpu:\n  resourceNames:\n    - amd.com/gpu\n    - huawei.com/Ascend910\n",
		},
	}
	nq := &v1.NamespaceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "quota-lr-ns", Generation: 1},
		Spec: v1.NamespaceQuotaSpec{
			Quota: v1.WorkspaceQuota{
				MaxGPUs: new(int32(4)),
				LimitRange: &v1.ContainerLimitRange{
					DefaultCPU:           new(resource.MustParse("2")),
					DefaultMemory:        new(resource.MustParse("4Gi")),
					DefaultRequestCPU:    new(resource.MustParse("500m")),
					DefaultRequestMemory: new(resource.MustParse("1Gi")),
					MaxCPU:               new(resource.MustParse("16")),
					MaxMemory:            new(resource.MustParse("64Gi")),
				},
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(nq).WithObjects(ns, cm, nq).Build()
	rec := events.NewFakeRecorder(8)
	r := &NamespaceQuotaReconciler{
		Client:            c,
		APIReader:         c,
		Config:            &platform.Loader{Reader: c, Namespace: "workspace-system"},
		Recorder:          rec,
		PlatformNamespace: "workspace-system",
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "quota-lr-ns"}}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile NamespaceQuota: %v", err)
	}

	// Verify multi-vendor GPU quotas in ResourceQuota.
	rq := &corev1.ResourceQuota{}
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: "quota-lr-ns", Name: naming.NamespaceResourceQuotaName}, rq); err != nil {
		t.Fatalf("get ResourceQuota: %v", err)
	}
	for _, key := range []corev1.ResourceName{
		"requests.nvidia.com/gpu",
		"requests.amd.com/gpu",
		"requests.huawei.com/Ascend910",
	} {
		q, ok := rq.Spec.Hard[key]
		if !ok || q.Value() != 4 {
			t.Fatalf("ResourceQuota[%s] = %v (present=%v), want 4", key, q, ok)
		}
	}

	// Verify LimitRange created with expected defaults & max.
	lr := &corev1.LimitRange{}
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: "quota-lr-ns", Name: naming.LimitRangeName}, lr); err != nil {
		t.Fatalf("get LimitRange: %v", err)
	}
	if lr.Labels[naming.LabelOwnerKind] != naming.OwnerKindNamespaceQuota || len(lr.Spec.Limits) != 1 {
		t.Fatalf("unexpected LimitRange: %+v", lr)
	}
	item := lr.Spec.Limits[0]
	defCPU := item.Default[corev1.ResourceCPU]
	defReqMem := item.DefaultRequest[corev1.ResourceMemory]
	maxMem := item.Max[corev1.ResourceMemory]
	if item.Type != corev1.LimitTypeContainer ||
		defCPU.Cmp(resource.MustParse("2")) != 0 ||
		defReqMem.Cmp(resource.MustParse("1Gi")) != 0 ||
		maxMem.Cmp(resource.MustParse("64Gi")) != 0 {
		t.Fatalf("unexpected LimitRange item: %+v", item)
	}
	if val, ok := gatherControllerMetric(t, "workspace_modular_ready", map[string]string{
		"kind": naming.OwnerKindNamespaceQuota, "name": "quota-lr-ns",
	}); !ok || val != 1 {
		t.Fatalf("expected workspace_modular_ready=1 for NamespaceQuota, got val=%v ok=%v", val, ok)
	}

	// Removing LimitRange from spec deletes owned LimitRange cleanly.
	curNQ := &v1.NamespaceQuota{}
	_ = c.Get(t.Context(), req.NamespacedName, curNQ)
	curNQ.Spec.Quota.LimitRange = nil
	if err := c.Update(t.Context(), curNQ); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile after clearing LimitRange: %v", err)
	}
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: "quota-lr-ns", Name: naming.LimitRangeName}, &corev1.LimitRange{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected LimitRange deleted when spec.quota.limitRange=nil, got err=%v", err)
	}

	// Re-create LimitRange, then delete NamespaceQuota and confirm both LimitRange and metric are cleaned up.
	_ = c.Get(t.Context(), req.NamespacedName, curNQ)
	curNQ.Spec.Quota.LimitRange = &v1.ContainerLimitRange{MaxCPU: new(resource.MustParse("8"))}
	if err := c.Update(t.Context(), curNQ); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	_ = c.Get(t.Context(), req.NamespacedName, curNQ)
	if err := c.Delete(t.Context(), curNQ); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("finalize NamespaceQuota: %v", err)
	}
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: "quota-lr-ns", Name: naming.LimitRangeName}, &corev1.LimitRange{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected LimitRange deleted on NamespaceQuota finalize, got err=%v", err)
	}
	if _, ok := gatherControllerMetric(t, "workspace_modular_ready", map[string]string{
		"kind": naming.OwnerKindNamespaceQuota, "name": "quota-lr-ns",
	}); ok {
		t.Fatalf("expected workspace_modular_ready deleted after NamespaceQuota finalize")
	}
}

func TestWorkspaceTTLMetadataAccessAndFieldForwarding(t *testing.T) {
	s := controllerUnitScheme(t)
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	expFuture := metav1.NewTime(now.Add(2 * time.Hour))
	maxExec := metav1.Duration{Duration: 4 * time.Hour}
	spotMaxExec := metav1.Duration{Duration: time.Hour}

	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "ttl-ws", UID: "ws-ttl-uid", Generation: 1},
		Spec: v1.WorkspaceSpec{
			SuspendPolicy: v1.SuspendPolicyHoldAndDrain,
			ExpiresAt:     &expFuture,
			NamespaceMetadata: &v1.NamespaceMetadataSpec{
				Labels: map[string]string{
					"team":                               "ml-research",
					"workspace.scclabs.dev/name":         "spoofed",
					"pod-security.kubernetes.io/enforce": "privileged",
					"kubernetes.io/metadata.name":        "spoofed",
					"app.kubernetes.io/managed-by":       "spoofed",
					"k8s.io/spoof":                       "bad",
					"kueue.x-k8s.io/queue-name":          "bad",
					"obs.scclabs.dev/enabled":            "false",
				},
				Annotations: map[string]string{
					"org.example.com/cost-center":   "ai-42",
					"workspace.scclabs.dev/adopted": "true",
				},
			},
			Compute: &v1.WorkspaceComputeSpec{
				FairSharingWeight: new(int32(5)),
				Cohort:            "dept-ai",
				MaxExecutionTime:  &maxExec,
				Spot: &v1.WorkspaceSpotQuota{
					MaxExecutionTime: &spotMaxExec,
				},
			},
			Network: v1.WorkspaceNetworkSpec{
				IngressAllowNamespaces: []string{"monitoring"},
				EgressAllowNamespaces:  []string{"model-hub"},
			},
			Access: &v1.NamespaceAccessSpec{
				Subjects: []v1.NamespaceAccessSubject{
					{Kind: v1.AccessSubjectKindUser, Name: "alice@example.com", Role: naming.AccessRoleAdmin},
				},
			},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(
		ws, &v1.NamespaceQuota{}, &v1.NamespaceNetwork{}, &v1.NamespaceQueue{}, &v1.NamespaceAccess{},
	).WithObjects(ws).Build()
	rec := events.NewFakeRecorder(16)
	r := &WorkspaceReconciler{
		Client:    c,
		APIReader: c,
		Scheme:    s,
		Config:    &platform.Loader{Reader: c, Namespace: "workspace-system"},
		Recorder:  rec,
		Now:       func() time.Time { return now },
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "ttl-ws"}}

	// 1. Initial reconcile creates Namespace (with safe metadata only) and all 4 child CRs + TTL requeue.
	res, err := r.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("initial Workspace Reconcile: %v", err)
	}
	if res.RequeueAfter != 2*time.Hour {
		t.Fatalf("RequeueAfter = %v, want 2h", res.RequeueAfter)
	}

	gotNS := &corev1.Namespace{}
	if err := c.Get(t.Context(), types.NamespacedName{Name: "ttl-ws"}, gotNS); err != nil {
		t.Fatalf("get Namespace: %v", err)
	}
	if gotNS.Labels["team"] != "ml-research" || gotNS.Annotations["org.example.com/cost-center"] != "ai-42" {
		t.Fatalf("expected custom NamespaceMetadata merged, got labels=%v anns=%v", gotNS.Labels, gotNS.Annotations)
	}
	if gotNS.Labels[naming.LabelWorkspace] != "ttl-ws" || gotNS.Labels[naming.LabelManagedBy] != naming.ManagedBy {
		t.Fatalf("platform governance labels overwritten: %v", gotNS.Labels)
	}
	for _, forbidden := range []string{"k8s.io/spoof", "kueue.x-k8s.io/queue-name", "obs.scclabs.dev/enabled"} {
		if _, exists := gotNS.Labels[forbidden]; exists {
			t.Fatalf("forbidden label %q must not be propagated to Namespace", forbidden)
		}
	}
	if gotNS.Annotations[naming.AnnotationAdopted] != "" {
		t.Fatalf("forbidden annotation workspace.scclabs.dev/adopted must not be propagated")
	}

	// Verify forwarded NamespaceQueue fields.
	gotQueue := &v1.NamespaceQueue{}
	if err := c.Get(t.Context(), types.NamespacedName{Name: "ttl-ws"}, gotQueue); err != nil {
		t.Fatalf("get child NamespaceQueue: %v", err)
	}
	if gotQueue.Spec.Suspend || gotQueue.Spec.SuspendPolicy != v1.SuspendPolicyHoldAndDrain ||
		gotQueue.Spec.FairSharingWeight == nil || *gotQueue.Spec.FairSharingWeight != 5 ||
		gotQueue.Spec.Cohort != "dept-ai" ||
		gotQueue.Spec.MaxExecutionTime == nil || gotQueue.Spec.MaxExecutionTime.Duration != 4*time.Hour ||
		gotQueue.Spec.Spot == nil || gotQueue.Spec.Spot.MaxExecutionTime == nil ||
		gotQueue.Spec.Spot.MaxExecutionTime.Duration != time.Hour {
		t.Fatalf("NamespaceQueue missing forwarded v0.24 fields: %+v", gotQueue.Spec)
	}

	// Verify forwarded NamespaceNetwork fields.
	gotNet := &v1.NamespaceNetwork{}
	if err := c.Get(t.Context(), types.NamespacedName{Name: "ttl-ws"}, gotNet); err != nil {
		t.Fatalf("get child NamespaceNetwork: %v", err)
	}
	if len(gotNet.Spec.IngressAllowNamespaces) != 1 || gotNet.Spec.IngressAllowNamespaces[0] != "monitoring" ||
		len(gotNet.Spec.EgressAllowNamespaces) != 1 || gotNet.Spec.EgressAllowNamespaces[0] != "model-hub" {
		t.Fatalf("NamespaceNetwork missing forwarded allowlist namespaces: %+v", gotNet.Spec)
	}

	// Verify owned NamespaceAccess created.
	gotAcc := &v1.NamespaceAccess{}
	if err := c.Get(t.Context(), types.NamespacedName{Name: "ttl-ws"}, gotAcc); err != nil {
		t.Fatalf("get child NamespaceAccess: %v", err)
	}
	if !ownedByWorkspace(gotAcc, "ttl-ws") || len(gotAcc.Spec.Subjects) != 1 || gotAcc.Spec.Subjects[0].Name != "alice@example.com" {
		t.Fatalf("unexpected child NamespaceAccess: %+v", gotAcc)
	}

	// Mark all 4 child CRs Ready -> Workspace becomes Running with ConditionExpired=False(Active).
	markChildrenReady := func() {
		for _, obj := range []client.Object{
			&v1.NamespaceQuota{}, &v1.NamespaceNetwork{}, &v1.NamespaceQueue{}, &v1.NamespaceAccess{},
		} {
			_ = c.Get(t.Context(), types.NamespacedName{Name: "ttl-ws"}, obj)
			switch o := obj.(type) {
			case *v1.NamespaceQuota:
				o.Status.ObservedGeneration = o.Generation
				setReadyCondition(&o.Status.Conditions, o.Generation, metav1.ConditionTrue, reasonApplied, "ok")
			case *v1.NamespaceNetwork:
				o.Status.ObservedGeneration = o.Generation
				setReadyCondition(&o.Status.Conditions, o.Generation, metav1.ConditionTrue, reasonApplied, "ok")
			case *v1.NamespaceQueue:
				o.Status.ObservedGeneration = o.Generation
				setReadyCondition(&o.Status.Conditions, o.Generation, metav1.ConditionTrue, reasonApplied, "ok")
			case *v1.NamespaceAccess:
				o.Status.ObservedGeneration = o.Generation
				setReadyCondition(&o.Status.Conditions, o.Generation, metav1.ConditionTrue, reasonApplied, "ok")
			}
			if err := c.Status().Update(t.Context(), obj); err != nil {
				t.Fatalf("mark child ready: %v", err)
			}
		}
	}
	markChildrenReady()

	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile Running: %v", err)
	}
	gotWS := &v1.Workspace{}
	_ = c.Get(t.Context(), req.NamespacedName, gotWS)
	if gotWS.Status.Phase != phaseRunning || !meta.IsStatusConditionTrue(gotWS.Status.Conditions, v1.ConditionReady) ||
		!meta.IsStatusConditionTrue(gotWS.Status.Conditions, v1.ConditionAccess) {
		t.Fatalf("expected Running+Ready+AccessReady, got status=%+v", gotWS.Status)
	}
	expCond := meta.FindStatusCondition(gotWS.Status.Conditions, v1.ConditionExpired)
	if expCond == nil || expCond.Status != metav1.ConditionFalse || expCond.Reason != "Active" {
		t.Fatalf("expected Expired=False(Active), got %+v", expCond)
	}
	drainEvents(rec)

	// 2. Advance clock past ExpiresAt -> Workspace expires, suspends Quota & Queue, emits WorkspaceExpired + Suspended events!
	now = expFuture.Add(time.Minute)
	res, err = r.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("Reconcile expired: %v", err)
	}
	if res.RequeueAfter != 0 {
		t.Fatalf("expired Workspace should not requeue for TTL, got %v", res.RequeueAfter)
	}
	_ = c.Get(t.Context(), req.NamespacedName, gotWS)
	expCond = meta.FindStatusCondition(gotWS.Status.Conditions, v1.ConditionExpired)
	if expCond == nil || expCond.Status != metav1.ConditionTrue || expCond.Reason != reasonWorkspaceExpired {
		t.Fatalf("expected Expired=True(WorkspaceExpired), got %+v", expCond)
	}
	if gotWS.Status.Phase != phaseSuspended {
		t.Fatalf("expected expired Workspace Phase=Suspended, got %q", gotWS.Status.Phase)
	}
	gotQuota := &v1.NamespaceQuota{}
	_ = c.Get(t.Context(), types.NamespacedName{Name: "ttl-ws"}, gotQuota)
	_ = c.Get(t.Context(), types.NamespacedName{Name: "ttl-ws"}, gotQueue)
	if !gotQuota.Spec.Suspend || !gotQueue.Spec.Suspend || gotQueue.Spec.SuspendPolicy != v1.SuspendPolicyHoldAndDrain {
		t.Fatalf("expected Suspend=true propagated to Quota & Queue: quota=%v queue=%+v", gotQuota.Spec.Suspend, gotQueue.Spec)
	}
	evs := drainEvents(rec)
	if !strings.Contains(strings.Join(evs, "\n"), reasonWorkspaceExpired) || !strings.Contains(strings.Join(evs, "\n"), phaseSuspended) {
		t.Fatalf("expected WorkspaceExpired and Suspended events, got %v", evs)
	}

	// 3. Clearing ExpiresAt and Access removes ConditionExpired, resumes Workspace, deletes owned NamespaceAccess, emits Resumed!
	gotWS.Spec.ExpiresAt = nil
	gotWS.Spec.Access = nil
	if err := c.Update(t.Context(), gotWS); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile resumed: %v", err)
	}
	_ = c.Get(t.Context(), req.NamespacedName, gotWS)
	if gotWS.Status.Phase != phaseRunning {
		t.Fatalf("expected Phase=Running after clearing ExpiresAt, got %q", gotWS.Status.Phase)
	}
	if meta.FindStatusCondition(gotWS.Status.Conditions, v1.ConditionExpired) != nil {
		t.Fatalf("expected stale Expired condition removed")
	}
	if meta.FindStatusCondition(gotWS.Status.Conditions, v1.ConditionAccess) != nil {
		t.Fatalf("expected stale AccessReady condition removed")
	}
	if err := c.Get(t.Context(), types.NamespacedName{Name: "ttl-ws"}, &v1.NamespaceAccess{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected owned NamespaceAccess deleted when spec.access=nil, got err=%v", err)
	}
	evs = drainEvents(rec)
	if !strings.Contains(strings.Join(evs, "\n"), reasonResumed) {
		t.Fatalf("expected Resumed event, got %v", evs)
	}
}

func TestWorkspaceAccessDisabledAndPreExistingAdoption(t *testing.T) {
	s := controllerUnitScheme(t)

	// 1. AccessDisabled sets ConditionAccess=False(AccessControllerDisabled) without failing other children.
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "acc-off", UID: "uid-acc-off", Generation: 1},
		Spec: v1.WorkspaceSpec{
			Access: &v1.NamespaceAccessSpec{
				Subjects: []v1.NamespaceAccessSubject{{Name: "bob", Role: naming.AccessRoleView}},
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(
		ws, &v1.NamespaceQuota{}, &v1.NamespaceNetwork{}, &v1.NamespaceQueue{},
	).WithObjects(ws).Build()
	r := &WorkspaceReconciler{
		Client:         c,
		APIReader:      c,
		Scheme:         s,
		Config:         &platform.Loader{Reader: c, Namespace: "workspace-system"},
		AccessDisabled: true,
	}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "acc-off"}}); err != nil {
		t.Fatalf("Reconcile with AccessDisabled: %v", err)
	}
	gotWS := &v1.Workspace{}
	_ = c.Get(t.Context(), types.NamespacedName{Name: "acc-off"}, gotWS)
	accCond := meta.FindStatusCondition(gotWS.Status.Conditions, v1.ConditionAccess)
	if accCond == nil || accCond.Status != metav1.ConditionFalse || accCond.Reason != reasonAccessControllerDisabled {
		t.Fatalf("expected AccessReady=False(AccessControllerDisabled), got %+v", accCond)
	}
	// Other children were still reconciled.
	if err := c.Get(t.Context(), types.NamespacedName{Name: "acc-off"}, &v1.NamespaceQuota{}); err != nil {
		t.Fatalf("expected NamespaceQuota still created when AccessDisabled: %v", err)
	}

	// 2. Non-adopted Workspace conflicts with standalone NamespaceAccess and emits ChildConflict event.
	standaloneAcc := &v1.NamespaceAccess{ObjectMeta: metav1.ObjectMeta{Name: "conflict-ws"}}
	wsConflict := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "conflict-ws", UID: "uid-conflict", Generation: 1},
		Spec: v1.WorkspaceSpec{
			Access: &v1.NamespaceAccessSpec{
				Subjects: []v1.NamespaceAccessSubject{{Name: "bob", Role: naming.AccessRoleView}},
			},
		},
	}
	c2 := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(
		wsConflict, &v1.NamespaceQuota{}, &v1.NamespaceNetwork{}, &v1.NamespaceQueue{}, standaloneAcc,
	).WithObjects(wsConflict, standaloneAcc).Build()
	rec2 := events.NewFakeRecorder(8)
	r2 := &WorkspaceReconciler{
		Client:    c2,
		APIReader: c2,
		Scheme:    s,
		Config:    &platform.Loader{Reader: c2, Namespace: "workspace-system"},
		Recorder:  rec2,
	}
	if _, err := r2.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "conflict-ws"}}); err != nil {
		t.Fatalf("ChildConflict should report via status without error, got %v", err)
	}
	_ = c2.Get(t.Context(), types.NamespacedName{Name: "conflict-ws"}, wsConflict)
	if conditionReason(wsConflict.Status.Conditions, v1.ConditionReady) != reasonChildConflict {
		t.Fatalf("expected ChildConflict condition, got %+v", wsConflict.Status.Conditions)
	}
	if evs := drainEvents(rec2); !strings.Contains(strings.Join(evs, "\n"), reasonChildConflict) {
		t.Fatalf("expected ChildConflict event, got %v", evs)
	}

	// 3. Adopted Workspace adopts pre-existing standalone NamespaceAccess and releases it (not deletes) when spec.access=nil.
	preNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "adopt-acc-ns"}}
	preAcc := &v1.NamespaceAccess{ObjectMeta: metav1.ObjectMeta{Name: "adopt-acc-ns"}}
	wsAdopt := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "adopt-acc-ws", UID: "uid-adopt-acc", Generation: 1},
		Spec: v1.WorkspaceSpec{
			Namespace:              "adopt-acc-ns",
			AdoptExistingNamespace: true,
			Access: &v1.NamespaceAccessSpec{
				Subjects: []v1.NamespaceAccessSubject{{Name: "carol", Role: naming.AccessRoleRunner}},
			},
		},
	}
	c3 := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(
		wsAdopt, &v1.NamespaceQuota{}, &v1.NamespaceNetwork{}, &v1.NamespaceQueue{}, preAcc,
	).WithObjects(preNS, preAcc, wsAdopt).Build()
	r3 := &WorkspaceReconciler{
		Client:    c3,
		APIReader: c3,
		Scheme:    s,
		Config:    &platform.Loader{Reader: c3, Namespace: "workspace-system"},
	}
	if _, err := r3.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "adopt-acc-ws"}}); err != nil {
		t.Fatalf("Reconcile adopt access: %v", err)
	}
	gotAcc := &v1.NamespaceAccess{}
	_ = c3.Get(t.Context(), types.NamespacedName{Name: "adopt-acc-ns"}, gotAcc)
	if !ownedByWorkspace(gotAcc, "adopt-acc-ws") || gotAcc.Annotations[naming.AnnotationPreExistingChild] != valueTrue {
		t.Fatalf("expected pre-existing NamespaceAccess adopted with annotation, got %+v", gotAcc.ObjectMeta)
	}
	// Clearing spec.access detaches OwnerRef without deleting pre-existing NamespaceAccess.
	_ = c3.Get(t.Context(), types.NamespacedName{Name: "adopt-acc-ws"}, wsAdopt)
	wsAdopt.Spec.Access = nil
	if err := c3.Update(t.Context(), wsAdopt); err != nil {
		t.Fatal(err)
	}
	if _, err := r3.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "adopt-acc-ws"}}); err != nil {
		t.Fatalf("Reconcile detach pre-existing access: %v", err)
	}
	_ = c3.Get(t.Context(), types.NamespacedName{Name: "adopt-acc-ns"}, gotAcc)
	if len(gotAcc.OwnerReferences) != 0 || gotAcc.Annotations[naming.AnnotationPreExistingChild] != "" {
		t.Fatalf("expected pre-existing NamespaceAccess detached intact, got %+v", gotAcc.ObjectMeta)
	}
}

func TestWorkspaceSharedResourcesSyncAttachConflictAndPrune(t *testing.T) {
	s := controllerUnitScheme(t)
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: "workspace-system"},
		Data: map[string]string{
			platform.ConfigKey: `
sharedResources:
  configMaps:
    - name: ca-bundle
      targetName: corp-ca
    - name: missing-cm
    - name: conflict-cm
  secrets:
    - name: global-regcred
      namespace: shared-creds
      targetName: shared-pull-cred
      attachImagePullSecret: true
    - name: missing-sec
`,
		},
	}
	srcCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "ca-bundle", Namespace: "workspace-system"},
		Data:       map[string]string{"ca.crt": "CERT-V1"},
	}
	srcConflictCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "conflict-cm", Namespace: "workspace-system"},
		Data:       map[string]string{"k": "platform"},
	}
	unmanagedCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "conflict-cm", Namespace: "shared-ws"},
		Data:       map[string]string{"k": "tenant-owned"},
	}
	srcSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "global-regcred",
			Namespace: "shared-creds",
			Labels:    map[string]string{naming.LabelShareable: valueTrue},
		},
		Type: corev1.SecretTypeDockerConfigJson,
		Data: map[string][]byte{corev1.DockerConfigJsonKey: []byte(`{"auths":{}}`)},
	}
	existingSA := &corev1.ServiceAccount{
		ObjectMeta:       metav1.ObjectMeta{Name: "default", Namespace: "shared-ws"},
		ImagePullSecrets: []corev1.LocalObjectReference{{Name: "tenant-pull"}, {Name: naming.RegistryPullSecretName}},
	}
	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "shared-ws", UID: "uid-shared", Generation: 1}}

	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(
		ws, &v1.NamespaceQuota{}, &v1.NamespaceNetwork{}, &v1.NamespaceQueue{},
	).WithObjects(cfgCM, srcCM, srcConflictCM, unmanagedCM, srcSecret, existingSA, ws).Build()
	rec := events.NewFakeRecorder(16)
	loader := &platform.Loader{Reader: c, Namespace: "workspace-system"}
	r := &WorkspaceReconciler{
		Client:    c,
		APIReader: c,
		Scheme:    s,
		Config:    loader,
		Recorder:  rec,
	}
	syncRec := &NamespaceSyncReconciler{
		Client:            c,
		APIReader:         c,
		Config:            loader,
		Recorder:          rec,
		PlatformNamespace: "workspace-system",
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "shared-ws"}}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile shared resources: %v", err)
	}
	if _, err := syncRec.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("NamespaceSyncReconciler initial reconcile: %v", err)
	}

	// Verify mirrored ConfigMap.
	mirroredCM := &corev1.ConfigMap{}
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: "shared-ws", Name: "corp-ca"}, mirroredCM); err != nil {
		t.Fatalf("get mirrored ConfigMap: %v", err)
	}
	if mirroredCM.Data["ca.crt"] != "CERT-V1" || mirroredCM.Labels[naming.LabelSharedResource] != valueTrue ||
		mirroredCM.Labels[naming.LabelWorkspace] != "shared-ws" || mirroredCM.Labels[naming.LabelManagedBy] != naming.ManagedBy {
		t.Fatalf("unexpected mirrored ConfigMap: %+v", mirroredCM)
	}

	// Verify unmanaged ConfigMap was NOT overwritten.
	gotConflict := &corev1.ConfigMap{}
	_ = c.Get(t.Context(), types.NamespacedName{Namespace: "shared-ws", Name: "conflict-cm"}, gotConflict)
	if gotConflict.Data["k"] != "tenant-owned" {
		t.Fatalf("unmanaged ConfigMap was overwritten: %+v", gotConflict.Data)
	}

	// Verify mirrored Secret & default SA imagePullSecrets preservation.
	mirroredSec := &corev1.Secret{}
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: "shared-ws", Name: "shared-pull-cred"}, mirroredSec); err != nil {
		t.Fatalf("get mirrored Secret: %v", err)
	}
	if mirroredSec.Type != corev1.SecretTypeDockerConfigJson || mirroredSec.Labels[naming.LabelSharedResource] != valueTrue {
		t.Fatalf("unexpected mirrored Secret: %+v", mirroredSec)
	}
	gotSA := &corev1.ServiceAccount{}
	_ = c.Get(t.Context(), types.NamespacedName{Namespace: "shared-ws", Name: "default"}, gotSA)
	pullNames := make([]string, 0, len(gotSA.ImagePullSecrets))
	for _, ref := range gotSA.ImagePullSecrets {
		pullNames = append(pullNames, ref.Name)
	}
	for _, want := range []string{"tenant-pull", naming.RegistryPullSecretName, "shared-pull-cred"} {
		if !strings.Contains(strings.Join(pullNames, ","), want) {
			t.Fatalf("default SA imagePullSecrets = %v, missing %q", pullNames, want)
		}
	}

	// Verify missing & conflict warnings emitted without failing reconciliation.
	evs := strings.Join(drainEvents(rec), "\n")
	if !strings.Contains(evs, reasonSharedResourceMissing) || !strings.Contains(evs, reasonSharedResourceConflict) {
		t.Fatalf("expected SharedResourceMissing and SharedResourceConflict events, got:\n%s", evs)
	}

	// Update source ConfigMap data -> mirrored ConfigMap updates in-place.
	srcCM.Data["ca.crt"] = "CERT-V2"
	if err := c.Update(t.Context(), srcCM); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile update shared ConfigMap: %v", err)
	}
	if _, err := syncRec.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("NamespaceSyncReconciler update shared ConfigMap: %v", err)
	}
	_ = c.Get(t.Context(), types.NamespacedName{Namespace: "shared-ws", Name: "corp-ca"}, mirroredCM)
	if mirroredCM.Data["ca.crt"] != "CERT-V2" {
		t.Fatalf("mirrored ConfigMap not updated: %+v", mirroredCM.Data)
	}

	// Remove all entries from cfg.SharedResources -> stale managed copies pruned & pull secret detached,
	// while unmanaged ConfigMap and existing SA pull secrets stay intact!
	cfgCM.Data[platform.ConfigKey] = "sharedResources: {}\n"
	if err := c.Update(t.Context(), cfgCM); err != nil {
		t.Fatal(err)
	}
	loader.Invalidate()
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile prune shared resources: %v", err)
	}
	if _, err := syncRec.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("NamespaceSyncReconciler prune shared resources: %v", err)
	}
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: "shared-ws", Name: "corp-ca"}, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected stale shared ConfigMap pruned, got err=%v", err)
	}
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: "shared-ws", Name: "shared-pull-cred"}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected stale shared Secret pruned, got err=%v", err)
	}
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: "shared-ws", Name: "conflict-cm"}, &corev1.ConfigMap{}); err != nil {
		t.Fatalf("unmanaged ConfigMap must not be pruned: %v", err)
	}
	_ = c.Get(t.Context(), types.NamespacedName{Namespace: "shared-ws", Name: "default"}, gotSA)
	if len(gotSA.ImagePullSecrets) != 2 || gotSA.ImagePullSecrets[0].Name != "tenant-pull" || gotSA.ImagePullSecrets[1].Name != naming.RegistryPullSecretName {
		t.Fatalf("expected pruned shared pull secret detached while preserving tenant/Harbor entries, got %+v", gotSA.ImagePullSecrets)
	}
	gotNS := &corev1.Namespace{}
	_ = c.Get(t.Context(), types.NamespacedName{Name: "shared-ws"}, gotNS)
	if gotNS.Annotations[naming.AnnotationHasSharedResources] != "" {
		t.Fatalf("expected %s annotation cleared after pruning, got %+v", naming.AnnotationHasSharedResources, gotNS.Annotations)
	}
}

func TestWorkspaceSharedSecretSafetyValidation(t *testing.T) {
	s := controllerUnitScheme(t)
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: "workspace-system"},
		Data: map[string]string{
			platform.ConfigKey: `
sharedResources:
  secrets:
    - name: sa-token-secret
    - name: helm-rel-secret
    - name: platform-locked-secret
    - name: ws-managed-secret
    - name: workspace-webhook-server-cert
    - name: workspace-metrics-server-cert
    - name: workspace-harbor
    - name: unlabelled-tls
    - name: cross-ns-unlabelled
      namespace: external-ns
    - name: cross-ns-shareable
      namespace: external-ns
    - name: platform-ns-opaque
    - name: platform-ns-unlabelled
    - name: blocked-by-config
    - name: shareable-tls
security:
  blockedSharedSecretNames:
    - blocked-by-config
`,
		},
	}
	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "safe-ws", UID: "uid-safe", Generation: 1}}
	objs := []client.Object{
		cfgCM,
		ws,
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "sa-token-secret", Namespace: "workspace-system", Labels: map[string]string{naming.LabelShareable: valueTrue}},
			Type:       corev1.SecretTypeServiceAccountToken,
			Data:       map[string][]byte{"token": []byte("secret")},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "helm-rel-secret", Namespace: "workspace-system"},
			Type:       corev1.SecretType("helm.sh/release.v1"),
			Data:       map[string][]byte{"release": []byte("data")},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "platform-locked-secret", Namespace: "workspace-system", Labels: map[string]string{naming.LabelPlatformSecret: valueTrue}},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{"k": []byte("v")},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "ws-managed-secret", Namespace: "workspace-system", Labels: map[string]string{naming.LabelManagedBy: naming.ManagedBy}},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{"k": []byte("v")},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "workspace-webhook-server-cert", Namespace: "workspace-system", Labels: map[string]string{naming.LabelShareable: valueTrue}},
			Type:       corev1.SecretTypeTLS,
			Data:       map[string][]byte{"tls.key": []byte("key")},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "workspace-metrics-server-cert", Namespace: "workspace-system", Labels: map[string]string{naming.LabelShareable: valueTrue}},
			Type:       corev1.SecretTypeTLS,
			Data:       map[string][]byte{"tls.key": []byte("key")},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "workspace-harbor", Namespace: "workspace-system", Labels: map[string]string{naming.LabelShareable: valueTrue}},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{"password": []byte("admin")},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "unlabelled-tls", Namespace: "workspace-system"},
			Type:       corev1.SecretTypeTLS,
			Data:       map[string][]byte{"tls.crt": []byte("crt")},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "cross-ns-unlabelled", Namespace: "external-ns"},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{"k": []byte("v")},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "cross-ns-shareable", Namespace: "external-ns", Labels: map[string]string{naming.LabelShareable: valueTrue}},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{"k": []byte("shared-ok")},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "platform-ns-opaque", Namespace: "workspace-system", Labels: map[string]string{naming.LabelShareable: valueTrue}},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{"k": []byte("plat-ok")},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "platform-ns-unlabelled", Namespace: "workspace-system"},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{"k": []byte("must-block")},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "blocked-by-config", Namespace: "workspace-system", Labels: map[string]string{naming.LabelShareable: valueTrue}},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{"k": []byte("must-block-m1")},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "shareable-tls", Namespace: "workspace-system", Labels: map[string]string{naming.LabelShareable: valueTrue}},
			Type:       corev1.SecretTypeTLS,
			Data:       map[string][]byte{"tls.crt": []byte("ok-crt")},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(
		ws, &v1.NamespaceQuota{}, &v1.NamespaceNetwork{}, &v1.NamespaceQueue{},
	).WithObjects(objs...).Build()
	rec := events.NewFakeRecorder(32)
	loader := &platform.Loader{Reader: c, Namespace: "workspace-system"}
	r := &WorkspaceReconciler{
		Client:    c,
		APIReader: c,
		Scheme:    s,
		Config:    loader,
		Recorder:  rec,
	}
	syncRec := &NamespaceSyncReconciler{
		Client:            c,
		APIReader:         c,
		Config:            loader,
		Recorder:          rec,
		PlatformNamespace: "workspace-system",
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "safe-ws"}}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if _, err := syncRec.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("NamespaceSyncReconciler: %v", err)
	}

	for _, blockedName := range []string{
		"sa-token-secret", "helm-rel-secret", "platform-locked-secret", "ws-managed-secret",
		"workspace-webhook-server-cert", "workspace-metrics-server-cert", "workspace-harbor",
		"unlabelled-tls", "cross-ns-unlabelled", "platform-ns-unlabelled", "blocked-by-config",
	} {
		if err := c.Get(t.Context(), types.NamespacedName{Namespace: "safe-ws", Name: blockedName}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected blocked secret %q NOT to be mirrored, got err=%v", blockedName, err)
		}
	}
	for _, allowedName := range []string{"cross-ns-shareable", "platform-ns-opaque", "shareable-tls"} {
		if err := c.Get(t.Context(), types.NamespacedName{Namespace: "safe-ws", Name: allowedName}, &corev1.Secret{}); err != nil {
			t.Fatalf("expected safe secret %q to be mirrored, got err=%v", allowedName, err)
		}
	}
	evs := strings.Join(drainEvents(rec), "\n")
	if count := strings.Count(evs, reasonSharedResourceBlocked); count != 11 {
		t.Fatalf("expected 11 SharedResourceBlocked events, got %d:\n%s", count, evs)
	}

	// Removing shareable=true from cross-ns-shareable immediately prunes the previously mirrored copy.
	srcCross := &corev1.Secret{}
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: "external-ns", Name: "cross-ns-shareable"}, srcCross); err != nil {
		t.Fatal(err)
	}
	delete(srcCross.Labels, naming.LabelShareable)
	if err := c.Update(t.Context(), srcCross); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile after revoking shareable: %v", err)
	}
	if _, err := syncRec.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("NamespaceSyncReconciler after revoking shareable: %v", err)
	}
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: "safe-ws", Name: "cross-ns-shareable"}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected previously mirrored secret pruned after shareable label removed, got err=%v", err)
	}
}

func TestWorkspaceSharedResourcesSkipsUncachedListWhenEmpty(t *testing.T) {
	s := controllerUnitScheme(t)
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: "workspace-system"},
		Data:       map[string]string{platform.ConfigKey: "sharedResources: {}\n"},
	}
	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "fast-ws", UID: "uid-fast", Generation: 1}}

	var cmLists, secLists int
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(
		ws, &v1.NamespaceQuota{}, &v1.NamespaceNetwork{}, &v1.NamespaceQueue{},
	).WithObjects(cfgCM, ws).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			switch list.(type) {
			case *corev1.ConfigMapList:
				cmLists++
			case *corev1.SecretList:
				secLists++
			}
			return cl.List(ctx, list, opts...)
		},
	}).Build()

	r := &WorkspaceReconciler{
		Client:    c,
		APIReader: c,
		Scheme:    s,
		Config:    &platform.Loader{Reader: c, Namespace: "workspace-system"},
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "fast-ws"}}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if cmLists != 0 || secLists != 0 {
		t.Fatalf("expected 0 uncached ConfigMap/Secret List calls when SharedResources is empty, got cmLists=%d secLists=%d", cmLists, secLists)
	}
}

func TestCleanupAdoptedNamespaceStripsAllManagedLabels(t *testing.T) {
	s := controllerUnitScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "adopted-clean",
			Labels: map[string]string{
				naming.LabelManagedBy:                  naming.ManagedBy,
				naming.LabelWorkspace:                  "adopted-clean",
				naming.LabelInstanceTypePolicy:         string(v1.InstanceTypePolicyOptional),
				naming.LabelNetworkIsolated:            valueTrue,
				naming.LabelWebhookMutate:              valueTrue,
				naming.LabelSecurityPolicy:             naming.SecurityPolicyEnforce,
				naming.LabelKueueManaged:               valueTrue,
				naming.LabelDefaultQueue:               naming.OndemandQueueName,
				naming.LabelDefaultInstanceType:        "cpu-4c8g",
				naming.LabelDefaultMaxExecTimeOnDemand: "86400",
				naming.LabelDefaultMaxExecTimeSpot:     "14400",
				naming.LabelObservabilityEnabled:       valueTrue,
				"user.example.com/keep":                "yes",
			},
			Annotations: map[string]string{
				naming.AnnotationTrashRetention:     "168h",
				naming.AnnotationAdopted:            valueTrue,
				naming.AnnotationHasSharedResources: valueTrue,
				"user.example.com/note":             "preserve",
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns).Build()
	r := &WorkspaceReconciler{Client: c, APIReader: c, Scheme: s}

	if err := r.cleanupAdoptedNamespace(t.Context(), ns.DeepCopy()); err != nil {
		t.Fatalf("cleanupAdoptedNamespace: %v", err)
	}
	got := &corev1.Namespace{}
	if err := c.Get(t.Context(), types.NamespacedName{Name: "adopted-clean"}, got); err != nil {
		t.Fatal(err)
	}
	for _, stripped := range []string{
		naming.LabelManagedBy,
		naming.LabelWorkspace,
		naming.LabelInstanceTypePolicy,
		naming.LabelNetworkIsolated,
		naming.LabelWebhookMutate,
		naming.LabelSecurityPolicy,
		naming.LabelKueueManaged,
		naming.LabelDefaultQueue,
		naming.LabelDefaultInstanceType,
		naming.LabelDefaultMaxExecTimeOnDemand,
		naming.LabelDefaultMaxExecTimeSpot,
		naming.LabelObservabilityEnabled,
	} {
		if _, exists := got.Labels[stripped]; exists {
			t.Fatalf("expected managed label %q stripped from adopted namespace, got labels=%v", stripped, got.Labels)
		}
	}
	if got.Labels["user.example.com/keep"] != "yes" {
		t.Fatalf("expected user label preserved, got labels=%v", got.Labels)
	}
	for _, strippedAnn := range []string{
		naming.AnnotationTrashRetention,
		naming.AnnotationAdopted,
		naming.AnnotationHasSharedResources,
	} {
		if _, exists := got.Annotations[strippedAnn]; exists {
			t.Fatalf("expected managed annotation %q stripped from adopted namespace, got annotations=%v", strippedAnn, got.Annotations)
		}
	}
	if got.Annotations["user.example.com/note"] != "preserve" {
		t.Fatalf("expected user annotation preserved, got annotations=%v", got.Annotations)
	}
}

func TestNamespaceAccessBlocksSystemPrincipalsAndKeysByKindAndName(t *testing.T) {
	// 1. Defensive controller check blocks system:* User and Group principals.
	for _, sub := range []v1.NamespaceAccessSubject{
		{Kind: v1.AccessSubjectKindUser, Name: "system:admin", Role: naming.AccessRoleAdmin},
		{Kind: v1.AccessSubjectKindGroup, Name: "system:masters", Role: naming.AccessRoleAdmin},
		{Kind: v1.AccessSubjectKindGroup, Name: "system:authenticated", Role: naming.AccessRoleView},
	} {
		if _, err := resolveAccessSubjects("team-a", naming.AccountsNamespace, []v1.NamespaceAccessSubject{sub}); err == nil {
			t.Fatalf("expected system:* subject %+v to be rejected", sub)
		}
	}

	// 2. prevObserved & prevState are keyed by (Kind, Name), so changing kind in place does NOT leak prior state.
	s := controllerUnitScheme(t)
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	past := metav1.NewTime(now.Add(-time.Hour))
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-kind-key",
			Labels: map[string]string{naming.LabelAccessEnabled: valueTrue},
		},
	}
	na := &v1.NamespaceAccess{
		ObjectMeta: metav1.ObjectMeta{Name: "team-kind-key", Generation: 2},
		Spec: v1.NamespaceAccessSpec{
			Subjects: []v1.NamespaceAccessSubject{{
				Kind:      v1.AccessSubjectKindUser,
				Name:      "alice",
				Role:      naming.AccessRoleRunner,
				ExpiresAt: &past,
			}},
		},
		// Status had ServiceAccount/alice already Expired (empty Kind normalizes to ServiceAccount).
		Status: v1.NamespaceAccessStatus{
			Accounts: []v1.NamespaceAccessAccountStatus{{
				Name:                "alice",
				Kind:                "",
				State:               accessStateExpired,
				ObservedRevokeNonce: 5,
			}},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(na).WithObjects(ns, na).Build()
	rec := events.NewFakeRecorder(8)
	r := &NamespaceAccessReconciler{
		Client:    c,
		APIReader: c,
		Recorder:  rec,
		Now:       func() time.Time { return now },
	}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-kind-key"}}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	// Because prevState was for (ServiceAccount, alice) and the new subject is (User, alice),
	// SubjectExpired event MUST still fire for User/alice!
	evs := strings.Join(drainEvents(rec), "\n")
	if !strings.Contains(evs, reasonSubjectExpired) || !strings.Contains(evs, `User "alice"`) {
		t.Fatalf("expected SubjectExpired event for User/alice (not suppressed by ServiceAccount/alice prevState), got:\n%s", evs)
	}
}

func TestNamespaceNetworkDenyAllRoCEIngressDoesNotLeakToEgress(t *testing.T) {
	s := controllerUnitScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "roce-deny-ns",
			Labels: map[string]string{naming.LabelSecurityPolicy: naming.SecurityPolicyEnforce},
		},
	}
	nn := &v1.NamespaceNetwork{
		ObjectMeta: metav1.ObjectMeta{Name: "roce-deny-ns", Generation: 1},
		Spec: v1.NamespaceNetworkSpec{
			WorkspaceNetworkSpec: v1.WorkspaceNetworkSpec{
				EgressMode:             v1.EgressModeDenyAll,
				IngressAllowNamespaces: []string{"monitoring"},
				EgressAllowNamespaces:  []string{"blocked-egress"},
			},
		},
	}
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: "workspace-system"},
		Data:       map[string]string{platform.ConfigKey: "network:\n  rocePolicyFor: [spiderpool/hca]\n"},
	}
	rm := meta.NewDefaultRESTMapper([]schema.GroupVersion{kf.MultiNetworkPolicyGVK.GroupVersion()})
	rm.Add(kf.MultiNetworkPolicyGVK, meta.RESTScopeNamespace)

	var appliedMNP *unstructured.Unstructured
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(nn).WithObjects(ns, nn, cfgCM).
		WithInterceptorFuncs(interceptor.Funcs{
			Apply: func(ctx context.Context, cl client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
				raw, err := json.Marshal(obj)
				if err != nil {
					return err
				}
				u := &unstructured.Unstructured{}
				if err := json.Unmarshal(raw, &u.Object); err == nil && u.GetKind() == "MultiNetworkPolicy" {
					appliedMNP = u
				}
				return nil
			},
		}).Build()

	r := &NamespaceNetworkReconciler{
		Client:     c,
		APIReader:  c,
		RESTMapper: rm,
		Config:     &platform.Loader{Reader: c, Namespace: "workspace-system"},
	}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "roce-deny-ns"}}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if appliedMNP == nil {
		t.Fatal("expected MultiNetworkPolicy to be applied")
	}
	inRules, _, _ := unstructured.NestedSlice(appliedMNP.Object, "spec", "ingress")
	outRules, _, _ := unstructured.NestedSlice(appliedMNP.Object, "spec", "egress")
	if !strings.Contains(fmt.Sprint(inRules), "monitoring") || strings.Contains(fmt.Sprint(inRules), "blocked-egress") {
		t.Fatalf("RoCE ingress should include monitoring only (plus self), got %v", inRules)
	}
	if strings.Contains(fmt.Sprint(outRules), "monitoring") || strings.Contains(fmt.Sprint(outRules), "blocked-egress") {
		t.Fatalf("DenyAll RoCE egress must be strictly intra-namespace only, got %v", outRules)
	}
	if !strings.Contains(fmt.Sprint(outRules), "roce-deny-ns") {
		t.Fatalf("DenyAll RoCE egress must still allow intra-namespace traffic, got %v", outRules)
	}
}

// Security C-1: <ns>-build uses workspace.scclabs.dev/build-for (stripping stale
// workspace.scclabs.dev/name on upgrade), disables default SA token automount,
// enforces workspace-build-isolation NetworkPolicy, and is deleted on DeletionDelete.
func TestSecurityC1BuildNamespaceUpgradeHardeningAndDeleteCleanup(t *testing.T) {
	s := controllerUnitScheme(t)
	ctx := t.Context()
	const wsName = "team-c1"
	const bns = wsName + naming.BuildNamespaceSuffix

	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: wsName, UID: "uid-c1"},
		Spec:       v1.WorkspaceSpec{DeletionPolicy: v1.DeletionDelete},
	}
	primaryNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: wsName, Labels: workspaceLabels(ws)},
	}
	// Pre-hardening <ns>-build carried stale workspace.scclabs.dev/name.
	staleBuildNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   bns,
			Labels: map[string]string{naming.LabelManagedBy: naming.ManagedBy, naming.LabelWorkspace: wsName},
		},
	}
	foreignBuildNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "other-ws-build",
			Labels: map[string]string{naming.LabelManagedBy: naming.ManagedBy, naming.LabelBuildFor: "other-ws"},
		},
	}
	fc := fake.NewClientBuilder().WithScheme(s).
		WithTypeConverters(managedfields.NewDeducedTypeConverter()).
		WithObjects(ws, primaryNS, staleBuildNS, foreignBuildNS).Build()
	r := &WorkspaceReconciler{Client: fc, APIReader: fc, Scheme: s}

	cfg, err := platform.Parse([]byte("network:\n  dnsNamespace: kube-system\n  allowedEgressNamespaces: [harbor]\n"))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.ensureBuildNamespace(ctx, ws, cfg, bns); err != nil {
		t.Fatalf("ensureBuildNamespace: %v", err)
	}

	gotBNS := &corev1.Namespace{}
	if err := fc.Get(ctx, types.NamespacedName{Name: bns}, gotBNS); err != nil {
		t.Fatalf("get build NS: %v", err)
	}
	if gotBNS.Labels[naming.LabelBuildFor] != wsName {
		t.Fatalf("expected %s=%s, got %q", naming.LabelBuildFor, wsName, gotBNS.Labels[naming.LabelBuildFor])
	}
	if _, hasWS := gotBNS.Labels[naming.LabelWorkspace]; hasWS {
		t.Fatalf("stale %s must be stripped from build namespace", naming.LabelWorkspace)
	}

	gotSA := &corev1.ServiceAccount{}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: bns, Name: defaultServiceAccount}, gotSA); err != nil {
		t.Fatalf("get build default SA: %v", err)
	}
	if gotSA.AutomountServiceAccountToken == nil || *gotSA.AutomountServiceAccountToken {
		t.Fatalf("expected build default SA automountServiceAccountToken=false, got %v", gotSA.AutomountServiceAccountToken)
	}

	gotNP := &networkingv1.NetworkPolicy{}
	if err := fc.Get(ctx, types.NamespacedName{Namespace: bns, Name: buildNetworkPolicyName}, gotNP); err != nil {
		t.Fatalf("get build isolation NetworkPolicy: %v", err)
	}
	if len(gotNP.Spec.Ingress) != 0 {
		t.Fatalf("build NetworkPolicy must deny all ingress, got %+v", gotNP.Spec.Ingress)
	}
	if !slices.Contains(gotNP.Spec.PolicyTypes, networkingv1.PolicyTypeIngress) ||
		!slices.Contains(gotNP.Spec.PolicyTypes, networkingv1.PolicyTypeEgress) {
		t.Fatalf("build NetworkPolicy must enforce both Ingress and Egress, got %+v", gotNP.Spec.PolicyTypes)
	}

	// Finalize with DeletionDelete deletes both primary NS and <ns>-build.
	done, err := r.finalize(ctx, ws, cfg, wsName)
	if err != nil || !done {
		t.Fatalf("finalize DeletionDelete: done=%v err=%v", done, err)
	}
	if err := fc.Get(ctx, types.NamespacedName{Name: wsName}, &corev1.Namespace{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected primary NS deleted, got %v", err)
	}
	if err := fc.Get(ctx, types.NamespacedName{Name: bns}, &corev1.Namespace{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected <ns>-build deleted on DeletionDelete, got %v", err)
	}

	// Foreign <ns>-build must NEVER be deleted by another Workspace.
	if err := r.deleteOwnedBuildNamespace(ctx, ws, "other-ws"); err != nil {
		t.Fatalf("deleteOwnedBuildNamespace foreign: %v", err)
	}
	if err := fc.Get(ctx, types.NamespacedName{Name: "other-ws-build"}, &corev1.Namespace{}); err != nil {
		t.Fatalf("foreign build namespace must remain intact: %v", err)
	}
}

// Security C-2 & H-3: Dedicated gateway pins NamespaceSelector to cfg.Gateway.Namespace
// (omitted when empty), nil cfg never panics, NodeCIDRs are included in native NetworkPolicy
// Except, isolateEastWest always emits PolicyTypeEgress even with empty defaultEgressDenyCIDRs,
// and gateway.scclabs.dev/* is blocked in Workspace namespaceMetadata.
func TestSecurityC2AndH3NetworkPolicyHardeningAndNilSafety(t *testing.T) {
	// Nil config safety across all network builders (#10 Bug #5).
	_ = buildNetworkPolicy(v1.WorkspaceNetworkSpec{}, nil, "nil-ns", "np", nil, "nil-ws", false)
	_ = buildCiliumNetworkPolicy(v1.WorkspaceNetworkSpec{}, nil, "nil-ns", "cnp", nil)
	_ = buildBuildNamespaceNetworkPolicy(nil, "nil-ns-build", "nil-ws")

	// C-2: Dedicated mode with configured gateway namespace + custom dedicated label keys.
	cfgGW := &platform.Config{}
	cfgGW.Gateway.Namespace = "envoy-gateway-system"
	cfgGW.Gateway.DedicatedWorkspaceLabel = "custom.gw/ws"
	cfgGW.Gateway.DedicatedNamespaceLabel = "custom.gw/ns"
	netSpec := v1.WorkspaceNetworkSpec{GatewayAccessMode: gatewayDedicatedMode}
	npPinned := buildNetworkPolicy(netSpec, cfgGW, "team-c2", "np", nil, "ws-c2", false)
	var foundDedicatedPeer bool
	for _, peer := range npPinned.Spec.Ingress[0].From {
		if peer.PodSelector != nil && peer.PodSelector.MatchLabels["custom.gw/ws"] == "ws-c2" {
			foundDedicatedPeer = true
			if peer.NamespaceSelector == nil || peer.NamespaceSelector.MatchLabels[corev1.LabelMetadataName] != "envoy-gateway-system" {
				t.Fatalf("Dedicated gateway peer MUST pin NamespaceSelector to envoy-gateway-system, got %+v", peer.NamespaceSelector)
			}
		}
	}
	if !foundDedicatedPeer {
		t.Fatalf("expected dedicated gateway ingress peer with custom.gw/ws=ws-c2, got %+v", npPinned.Spec.Ingress)
	}

	// C-2: Dedicated mode with empty gateway.namespace must OMIT the dedicated gateway peer completely.
	cfgNoGW := &platform.Config{}
	npNoGW := buildNetworkPolicy(netSpec, cfgNoGW, "team-c2", "np", nil, "ws-c2", false)
	for _, peer := range npNoGW.Spec.Ingress[0].From {
		if peer.NamespaceSelector != nil && len(peer.NamespaceSelector.MatchLabels) == 0 {
			t.Fatalf("Dedicated gateway with empty namespace must NEVER emit wildcard NamespaceSelector{}: %+v", peer)
		}
		if peer.PodSelector != nil && len(peer.PodSelector.MatchLabels) > 0 {
			t.Fatalf("Dedicated gateway with empty namespace must omit dedicated PodSelector peer: %+v", peer)
		}
	}

	// H-3: NodeCIDRs must be enforced in native NetworkPolicy Except (both IPv4 & IPv6).
	cfgNode, err := platform.Parse([]byte("network:\n  nodeCIDRs: [10.99.0.0/16, fd00:99::/48]\n  defaultEgressDenyCIDRs: []\n"))
	if err != nil {
		t.Fatal(err)
	}
	npNode := buildNetworkPolicy(v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowAll}, cfgNode, "team-node", "np", nil, "team-node", false)
	if !strings.Contains(fmt.Sprint(npNode.Spec.Egress), "10.99.0.0/16") ||
		!strings.Contains(fmt.Sprint(npNode.Spec.Egress), "fd00:99::/48") {
		t.Fatalf("native NetworkPolicy Except missing nodeCIDRs: %+v", npNode.Spec.Egress)
	}

	// H-3: isolateEastWest=true ALWAYS emits PolicyTypeEgress even when defaultEgressDenyCIDRs is explicitly empty.
	cfgEmptyDeny, err := platform.Parse([]byte("network:\n  defaultEgressDenyCIDRs: []\n"))
	if err != nil {
		t.Fatal(err)
	}
	npIso := buildNetworkPolicy(v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowAll}, cfgEmptyDeny, "team-iso", "np", nil, "team-iso", false)
	if !slices.Contains(npIso.Spec.PolicyTypes, networkingv1.PolicyTypeEgress) {
		t.Fatalf("isolateEastWest=true must ALWAYS include PolicyTypeEgress even with empty denies: %+v", npIso.Spec.PolicyTypes)
	}

	// gateway.scclabs.dev/* is rejected by isForbiddenNamespaceMetadataKey.
	if !isForbiddenNamespaceMetadataKey(naming.PrefixGateway + "workspace") {
		t.Fatal("gateway.scclabs.dev/* must be forbidden in namespaceMetadata")
	}
}

// Deliverable 2 & Bug #8: CSI mask ConfigMaps are opt-in only, MetricsTenant &
// obs.scclabs.dev/enabled are gated behind cfg.Integrations.MetricsTenant + RESTMapper,
// GrafanaLoginSecret-only status is never dropped, and NamespaceObservability enforces
// reserved/system namespaces + sets obs.scclabs.dev/enabled=true without 2s polling.
func TestCSIConfigMasksAndObservabilityGating(t *testing.T) {
	s := controllerUnitScheme(t)
	ctx := t.Context()

	// 1. Unconfigured CSIConfigMasks creates NO workspace-jfs-mask ConfigMap; MetricsTenant=false omits obs label.
	ws := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "team-clean", UID: "uid-clean", Generation: 1}}
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: "workspace-system"},
		Data:       map[string]string{platform.ConfigKey: "observability:\n  grafanaURL: https://grafana.example.com\n"},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(
		ws, &v1.NamespaceQuota{}, &v1.NamespaceNetwork{}, &v1.NamespaceQueue{},
	).WithObjects(cfgCM, ws).Build()
	r := &WorkspaceReconciler{
		Client:    c,
		APIReader: c,
		Scheme:    s,
		Config:    &platform.Loader{Reader: c, Namespace: "workspace-system"},
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-clean"}}); err != nil {
		t.Fatalf("Reconcile default config: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "team-clean", Name: naming.JuiceFSMaskConfigMapName}, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected NO workspace-jfs-mask when storage.csiConfigMasks is empty, got err=%v", err)
	}
	gotNS := &corev1.Namespace{}
	if err := c.Get(ctx, types.NamespacedName{Name: "team-clean"}, gotNS); err != nil {
		t.Fatal(err)
	}
	if got := gotNS.Labels[naming.LabelObservabilityEnabled]; got != "" {
		t.Fatalf("obs.scclabs.dev/enabled must NOT be set when integrations.metricsTenant=false, got %q", got)
	}

	// 2. Configured storage.csiConfigMasks creates the configured immutable mask ConfigMap.
	maskCfg, err := platform.Parse([]byte("storage:\n  csiConfigMasks:\n    - provisioner: csi.juicefs.com\n      configMapName: custom-csi-mask\n      mountSubPath: .config\n      maskFileName: blank\n"))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.ensureCSIMaskConfigMaps(ctx, ws, maskCfg, "team-clean"); err != nil {
		t.Fatalf("ensureCSIMaskConfigMaps: %v", err)
	}
	gotMask := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "team-clean", Name: "custom-csi-mask"}, gotMask); err != nil {
		t.Fatalf("expected custom-csi-mask ConfigMap: %v", err)
	}
	if gotMask.Immutable == nil || !*gotMask.Immutable || gotMask.Data["blank"] != "" {
		t.Fatalf("unexpected mask ConfigMap: immutable=%v data=%v", gotMask.Immutable, gotMask.Data)
	}

	// 3. projectObservabilityStatus: disabled skips MetricsTenant lookup; enabled preserves GrafanaLoginSecret-only status.
	mtMapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{metricsTenantGVK.GroupVersion()})
	mtMapper.Add(metricsTenantGVK, meta.RESTScopeNamespace)
	mtObj := metricsTenantObject()
	mtObj.SetNamespace("team-obs")
	mtObj.SetName(singletonCRName)
	mtObj.Object["status"] = map[string]any{
		"phase": "Provisioning",
		"grafana": map[string]any{
			"loginSecret": "grafana-login-only",
		},
	}
	mtGetCalls := 0
	mtClient := fake.NewClientBuilder().WithScheme(s).WithObjects(mtObj).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if u, ok := obj.(*unstructured.Unstructured); ok && u.GroupVersionKind() == metricsTenantGVK {
					mtGetCalls++
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		}).Build()

	disabledCfg := &platform.Config{}
	if st, _, err := projectObservabilityStatus(ctx, mtClient, mtMapper, disabledCfg, "team-obs"); err != nil || st != nil {
		t.Fatalf("expected nil status when metricsTenant disabled, got st=%+v err=%v", st, err)
	}
	if mtGetCalls != 0 {
		t.Fatalf("expected 0 MetricsTenant GETs when integrations.metricsTenant=false, got %d", mtGetCalls)
	}

	enabledCfg := &platform.Config{Integrations: platform.IntegrationsConfig{MetricsTenant: true}}
	st, pending, err := projectObservabilityStatus(ctx, mtClient, mtMapper, enabledCfg, "team-obs")
	if err != nil || !pending || st == nil || st.GrafanaLoginSecret != "grafana-login-only" {
		t.Fatalf("GrafanaLoginSecret-only status must NOT be dropped as nil: st=%+v pending=%v err=%v", st, pending, err)
	}

	// 4. NamespaceObservabilityReconciler: projects obs.scclabs.dev/enabled=true, no 2s polling requeue, enforces reserved/missing NS.
	obsNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-obs"}}
	obsNO := &v1.NamespaceObservability{ObjectMeta: metav1.ObjectMeta{Name: singletonCRName, Namespace: "team-obs", Generation: 1}}
	sysNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ingress-nginx"}}
	sysNO := &v1.NamespaceObservability{ObjectMeta: metav1.ObjectMeta{Name: singletonCRName, Namespace: "ingress-nginx", Generation: 1}}
	missingNO := &v1.NamespaceObservability{ObjectMeta: metav1.ObjectMeta{Name: singletonCRName, Namespace: "gone-ns", Generation: 1}}
	obsCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: "workspace-system"},
		Data:       map[string]string{platform.ConfigKey: "integrations:\n  metricsTenant: true\nnetwork:\n  allowedEgressNamespaces: [ingress-nginx]\n"},
	}
	cObs := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(obsNO, sysNO, missingNO).
		WithObjects(obsCM, obsNS, obsNO, sysNS, sysNO, missingNO, mtObj.DeepCopy()).Build()
	obsRec := &NamespaceObservabilityReconciler{
		Client:     cObs,
		APIReader:  cObs,
		RESTMapper: mtMapper,
		Config:     &platform.Loader{Reader: cObs, Namespace: "workspace-system"},
	}
	res, err := obsRec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "team-obs", Name: singletonCRName}})
	if err != nil {
		t.Fatalf("NamespaceObservability Reconcile: %v", err)
	}
	if res.RequeueAfter != 0 {
		t.Fatalf("NamespaceObservability must NOT emit 2s polling requeue, got %v", res.RequeueAfter)
	}
	gotObsNS := &corev1.Namespace{}
	_ = cObs.Get(ctx, types.NamespacedName{Name: "team-obs"}, gotObsNS)
	if gotObsNS.Labels[naming.LabelObservabilityEnabled] != valueTrue {
		t.Fatalf("expected obs.scclabs.dev/enabled=true on standalone Namespace, got %+v", gotObsNS.Labels)
	}

	// Reserved system namespace rejected (#10 Bug #8).
	if _, err := obsRec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ingress-nginx", Name: singletonCRName}}); err != nil {
		t.Fatalf("Reconcile reserved system NS: %v", err)
	}
	gotSysNO := &v1.NamespaceObservability{}
	_ = cObs.Get(ctx, types.NamespacedName{Namespace: "ingress-nginx", Name: singletonCRName}, gotSysNO)
	if cond := meta.FindStatusCondition(gotSysNO.Status.Conditions, v1.ConditionReady); cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != reasonReservedNamespace {
		t.Fatalf("expected Ready=False (ReservedNamespace), got %+v", cond)
	}

	// Missing namespace rejected.
	if _, err := obsRec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "gone-ns", Name: singletonCRName}}); err != nil {
		t.Fatalf("Reconcile missing NS: %v", err)
	}
	gotMissingNO := &v1.NamespaceObservability{}
	_ = cObs.Get(ctx, types.NamespacedName{Namespace: "gone-ns", Name: singletonCRName}, gotMissingNO)
	if cond := meta.FindStatusCondition(gotMissingNO.Status.Conditions, v1.ConditionReady); cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != reasonNamespaceNotFound {
		t.Fatalf("expected Ready=False (NamespaceNotFound), got %+v", cond)
	}
}

// Bug #3: Workspace DeletionRetain strips Workspace/Kueue governance labels so
// retained Namespaces are never deadlocked without LocalQueues, while detaching
// NamespaceNetwork & NamespaceQuota into active standalone CRs so isolation and
// quota never drop.
func TestWorkspaceDeletionRetainGovernanceConsistencyBug3(t *testing.T) {
	s := controllerUnitScheme(t)
	ctx := t.Context()
	const wsName = "team-retain-clean"

	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: wsName, UID: "uid-ret"},
		Spec:       v1.WorkspaceSpec{DeletionPolicy: v1.DeletionRetain},
	}
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: wsName,
			Labels: map[string]string{
				"custom-user-label":              "preserve-me",
				naming.LabelManagedBy:            naming.ManagedBy,
				naming.LabelWorkspace:            wsName,
				naming.LabelKueueManaged:         valueTrue,
				naming.LabelWebhookMutate:        valueTrue,
				naming.LabelSecurityPolicy:       naming.SecurityPolicyEnforce,
				naming.LabelInstanceTypePolicy:   string(v1.InstanceTypePolicyStrict),
				naming.LabelNetworkIsolated:      valueTrue,
				naming.LabelObservabilityEnabled: valueTrue,
			},
			Annotations: map[string]string{
				naming.AnnotationTrashRetention: "72h",
			},
		},
	}
	ownerRef := []metav1.OwnerReference{workspaceOwnerRef(ws)}
	nn := &v1.NamespaceNetwork{
		ObjectMeta: metav1.ObjectMeta{Name: wsName, Labels: workspaceLabels(ws), OwnerReferences: ownerRef},
	}
	nq := &v1.NamespaceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: wsName, Labels: workspaceLabels(ws), OwnerReferences: ownerRef},
	}
	nqueue := &v1.NamespaceQueue{
		ObjectMeta: metav1.ObjectMeta{Name: wsName, Labels: workspaceLabels(ws), OwnerReferences: ownerRef},
	}
	nacc := &v1.NamespaceAccess{
		ObjectMeta: metav1.ObjectMeta{Name: wsName, Labels: workspaceLabels(ws), OwnerReferences: ownerRef},
	}

	fc := fake.NewClientBuilder().WithScheme(s).WithObjects(ws, ns, nn, nq, nqueue, nacc).Build()
	r := &WorkspaceReconciler{Client: fc, APIReader: fc, Scheme: s}

	// Pass 1 deletes NamespaceQueue and NamespaceAccess and waits until they disappear.
	done, err := r.finalize(ctx, ws, &platform.Config{}, wsName)
	if err != nil {
		t.Fatalf("finalize pass 1: %v", err)
	}
	if done {
		t.Fatal("expected finalize pass 1 to wait for deleted NamespaceQueue/NamespaceAccess")
	}
	// Pass 2 completes retain cleanup: strips Workspace/Kueue labels and detaches NamespaceNetwork/NamespaceQuota.
	done, err = r.finalize(ctx, ws, &platform.Config{}, wsName)
	if err != nil || !done {
		t.Fatalf("finalize pass 2: done=%v err=%v", done, err)
	}

	gotNS := &corev1.Namespace{}
	if err := fc.Get(ctx, types.NamespacedName{Name: wsName}, gotNS); err != nil {
		t.Fatalf("retained NS must still exist: %v", err)
	}
	if gotNS.Labels["custom-user-label"] != "preserve-me" {
		t.Fatalf("custom user label lost on retain: %+v", gotNS.Labels)
	}
	if gotNS.Labels[naming.LabelNetworkIsolated] != valueTrue {
		t.Fatalf("LabelNetworkIsolated should be preserved alongside detached NamespaceNetwork: %+v", gotNS.Labels)
	}
	for _, stripped := range []string{
		naming.LabelWorkspace, naming.LabelKueueManaged, naming.LabelWebhookMutate,
		naming.LabelInstanceTypePolicy, naming.LabelSecurityPolicy, naming.LabelObservabilityEnabled,
	} {
		if _, exists := gotNS.Labels[stripped]; exists {
			t.Fatalf("expected governance label %s stripped on DeletionRetain, got %+v", stripped, gotNS.Labels)
		}
	}

	// NamespaceQueue and NamespaceAccess were deleted.
	if err := fc.Get(ctx, types.NamespacedName{Name: wsName}, &v1.NamespaceQueue{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected NamespaceQueue deleted on DeletionRetain, got %v", err)
	}
	if err := fc.Get(ctx, types.NamespacedName{Name: wsName}, &v1.NamespaceAccess{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected NamespaceAccess deleted on DeletionRetain, got %v", err)
	}

	// NamespaceNetwork and NamespaceQuota remain alive and detached (no OwnerReference or LabelWorkspace).
	gotNN := &v1.NamespaceNetwork{}
	if err := fc.Get(ctx, types.NamespacedName{Name: wsName}, gotNN); err != nil {
		t.Fatalf("expected NamespaceNetwork retained: %v", err)
	}
	if len(gotNN.OwnerReferences) != 0 || gotNN.Labels[naming.LabelWorkspace] != "" {
		t.Fatalf("expected detached NamespaceNetwork, got owners=%+v labels=%+v", gotNN.OwnerReferences, gotNN.Labels)
	}
	gotNQ := &v1.NamespaceQuota{}
	if err := fc.Get(ctx, types.NamespacedName{Name: wsName}, gotNQ); err != nil {
		t.Fatalf("expected NamespaceQuota retained: %v", err)
	}
	if len(gotNQ.OwnerReferences) != 0 || gotNQ.Labels[naming.LabelWorkspace] != "" {
		t.Fatalf("expected detached NamespaceQuota, got owners=%+v labels=%+v", gotNQ.OwnerReferences, gotNQ.Labels)
	}
}

// Deliverable 1: Create-then-cached-Get NotFound race sets Reconciling (not Failed),
// C-10 syncs InstanceTypePolicy into child NamespaceQueue, D-3 watches shared sources,
// StorageClass watch only enqueues storagePools quotas, child watch predicate filters noise,
// and finalizer-less delete cleans up Workspace metrics.
func TestWorkspaceCreateThenCachedGetRaceInstanceTypePolicyAndPredicates(t *testing.T) {
	s := controllerUnitScheme(t)
	ctx := t.Context()

	// 1. Create-then-cached-Get race + C-10 InstanceTypePolicy sync.
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-race", UID: "uid-race", Generation: 1},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{InstanceTypePolicy: v1.InstanceTypePolicyOptional},
		},
	}
	hideQuotaOnce := true
	fc := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(
		ws, &v1.NamespaceQuota{}, &v1.NamespaceNetwork{}, &v1.NamespaceQueue{},
	).WithObjects(ws).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1.NamespaceQuota); ok && hideQuotaOnce {
				// Simulate cache lag on the Get immediately after Apply.
				var probe v1.NamespaceQuota
				if cl.Get(ctx, key, &probe) == nil {
					hideQuotaOnce = false
					return apierrors.NewNotFound(schema.GroupResource{Group: v1.GroupVersion.Group, Resource: "namespacequotas"}, key.Name)
				}
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	}).Build()
	r := &WorkspaceReconciler{Client: fc, APIReader: fc, Scheme: s}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-race"}}); err != nil {
		t.Fatalf("create-then-cached-Get race must NOT fail reconcile, got %v", err)
	}
	gotWS := &v1.Workspace{}
	_ = fc.Get(ctx, types.NamespacedName{Name: "team-race"}, gotWS)
	if gotWS.Status.Phase == "Failed" {
		t.Fatalf("expected Pending/Reconciling instead of Failed on cache lag, got %+v", gotWS.Status)
	}
	if cond := meta.FindStatusCondition(gotWS.Status.Conditions, v1.ConditionQuota); cond == nil || cond.Reason != "Reconciling" {
		t.Fatalf("expected Quota condition Reconciling on cache lag, got %+v", cond)
	}
	gotQueue := &v1.NamespaceQueue{}
	if err := fc.Get(ctx, types.NamespacedName{Name: "team-race"}, gotQueue); err != nil {
		t.Fatalf("expected child NamespaceQueue: %v", err)
	}
	if gotQueue.Spec.InstanceTypePolicy != v1.InstanceTypePolicyOptional {
		t.Fatalf("C-10: expected NamespaceQueue.Spec.InstanceTypePolicy=Optional, got %q", gotQueue.Spec.InstanceTypePolicy)
	}

	// 2. Finalizer-less delete cleans up Workspace metrics.
	nowMeta := metav1.Now()
	wsNoFin := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-nofin", DeletionTimestamp: &nowMeta, Finalizers: []string{"other.io/keep"}},
	}
	fcNoFin := fake.NewClientBuilder().WithScheme(s).WithObjects(wsNoFin).Build()
	rNoFin := &WorkspaceReconciler{Client: fcNoFin, APIReader: fcNoFin, Scheme: s}
	if _, err := rNoFin.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-nofin"}}); err != nil {
		t.Fatalf("finalizer-less delete reconcile: %v", err)
	}
	if _, ok := gatherControllerMetric(t, "workspace_ready", map[string]string{"workspace": "team-nofin"}); ok {
		t.Fatal("expected workspace_ready metric removed on finalizer-less delete")
	}

	// 3. StorageClass watch filter only enqueues NamespaceQuotas with spec.storagePools.
	qWithPools := &v1.NamespaceQuota{ObjectMeta: metav1.ObjectMeta{Name: "ns-with-pools"}, Spec: v1.NamespaceQuotaSpec{StoragePools: []string{"fast"}}}
	qNoPools := &v1.NamespaceQuota{ObjectMeta: metav1.ObjectMeta{Name: "ns-no-pools"}}
	fcSC := fake.NewClientBuilder().WithScheme(s).WithObjects(qWithPools, qNoPools).Build()
	reqs := namespaceQuotaStoragePoolRequests(ctx, fcSC)
	if len(reqs) != 1 || reqs[0].Name != "ns-with-pools" {
		t.Fatalf("StorageClass watch filter expected [ns-with-pools], got %+v", reqs)
	}

	// 4. D-3 shared ConfigMap/Secret watch predicates.
	r.updateSharedSourceWatchSets(&platform.Config{
		SharedResources: platform.SharedResourcesConfig{
			ConfigMaps: []platform.SharedObjectRef{{Name: "corp-ca"}},
			Secrets:    []platform.SharedObjectRef{{Name: "corp-pull"}},
		},
	})
	cmPred := r.platformOrSharedConfigMapPredicate("workspace-system")
	caOld := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "corp-ca", Namespace: "workspace-system"}, Data: map[string]string{"ca.crt": "v1"}}
	caNew := caOld.DeepCopy()
	caNew.Data["ca.crt"] = "v2"
	if !cmPred.Update(event.UpdateEvent{ObjectOld: caOld, ObjectNew: caNew}) {
		t.Fatal("shared ConfigMap predicate must fire when data rotates")
	}
	if cmPred.Update(event.UpdateEvent{ObjectOld: caOld, ObjectNew: caOld.DeepCopy()}) {
		t.Fatal("shared ConfigMap predicate must ignore no-op update")
	}
	secPred := r.sharedSourceSecretPredicate("workspace-system")
	secOld := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "corp-pull", Namespace: "workspace-system"}, Data: map[string][]byte{"k": []byte("v1")}}
	secNew := secOld.DeepCopy()
	secNew.Data["k"] = []byte("v2")
	if !secPred.Update(event.UpdateEvent{ObjectOld: secOld, ObjectNew: secNew}) {
		t.Fatal("shared Secret predicate must fire when data rotates")
	}

	// 5. Workspace child watch predicate ignores no-op updates and passes Ready/AllocatedGPUs changes.
	cPred := workspaceChildWatchPredicate()
	qOld := &v1.NamespaceQueue{ObjectMeta: metav1.ObjectMeta{Name: "team-race", OwnerReferences: []metav1.OwnerReference{workspaceOwnerRef(ws)}}}
	qSame := qOld.DeepCopy()
	qSame.ResourceVersion = "99"
	if cPred.Update(event.UpdateEvent{ObjectOld: qOld, ObjectNew: qSame}) {
		t.Fatal("child watch predicate must ignore resourceVersion-only update")
	}
	qReady := qOld.DeepCopy()
	setReadyCondition(&qReady.Status.Conditions, 1, metav1.ConditionTrue, reasonApplied, "ok")
	if !cPred.Update(event.UpdateEvent{ObjectOld: qOld, ObjectNew: qReady}) {
		t.Fatal("child watch predicate must pass Ready condition transition")
	}
}

// Deliverable 1: Verify 0 steady-state API writes across Workspace (full + status-only
// fast path), NamespaceNetwork, NamespaceQuota, and NamespaceObservability reconcilers.
func TestSteadyStateZeroAPIWritesAcrossTenantControllers(t *testing.T) {
	s := controllerUnitScheme(t)
	ctx := t.Context()

	var writes int
	countWrites := interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			writes++
			return cl.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			writes++
			return cl.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			writes++
			return cl.Patch(ctx, obj, patch, opts...)
		},
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			writes++
			return cl.Delete(ctx, obj, opts...)
		},
		Apply: func(ctx context.Context, cl client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			writes++
			return cl.Apply(ctx, obj, opts...)
		},
		SubResourcePatch: func(ctx context.Context, cl client.Client, subResourceName string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			writes++
			return cl.SubResource(subResourceName).Patch(ctx, obj, patch, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, cl client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			writes++
			return cl.SubResource(subResourceName).Update(ctx, obj, opts...)
		},
	}

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: "workspace-system"},
		Data:       map[string]string{platform.ConfigKey: "observability:\n  grafanaURL: https://grafana.example.com\n"},
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-zero"}}
	nn := &v1.NamespaceNetwork{ObjectMeta: metav1.ObjectMeta{Name: "team-zero", Generation: 1}}
	nq := &v1.NamespaceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "team-zero", Generation: 1},
		Spec:       v1.NamespaceQuotaSpec{Quota: v1.WorkspaceQuota{MaxPods: 10}},
	}
	no := &v1.NamespaceObservability{ObjectMeta: metav1.ObjectMeta{Name: singletonCRName, Namespace: "team-zero", Generation: 1}}

	fc := fake.NewClientBuilder().WithScheme(s).
		WithTypeConverters(managedfields.NewDeducedTypeConverter()).
		WithStatusSubresource(nn, nq, no).
		WithObjects(cm, ns, nn, nq, no).
		WithInterceptorFuncs(countWrites).Build()
	loader := &platform.Loader{Reader: fc, Namespace: "workspace-system"}

	// 1. NamespaceNetwork steady-state: 0 API writes.
	netRec := &NamespaceNetworkReconciler{Client: fc, APIReader: fc, Config: loader}
	if _, err := netRec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-zero"}}); err != nil {
		t.Fatalf("NamespaceNetwork initial: %v", err)
	}
	writes = 0
	if _, err := netRec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-zero"}}); err != nil {
		t.Fatalf("NamespaceNetwork steady-state: %v", err)
	}
	if writes != 0 {
		t.Fatalf("expected 0 API writes on steady-state NamespaceNetwork reconcile, got %d", writes)
	}

	// 2. NamespaceQuota steady-state: 0 API writes.
	quotaRec := &NamespaceQuotaReconciler{Client: fc, APIReader: fc, Config: loader}
	if _, err := quotaRec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-zero"}}); err != nil {
		t.Fatalf("NamespaceQuota initial: %v", err)
	}
	writes = 0
	if _, err := quotaRec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-zero"}}); err != nil {
		t.Fatalf("NamespaceQuota steady-state: %v", err)
	}
	if writes != 0 {
		t.Fatalf("expected 0 API writes on steady-state NamespaceQuota reconcile, got %d", writes)
	}

	// 3. NamespaceObservability steady-state: 0 API writes.
	obsRec := &NamespaceObservabilityReconciler{Client: fc, APIReader: fc, Config: loader}
	if _, err := obsRec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "team-zero", Name: singletonCRName}}); err != nil {
		t.Fatalf("NamespaceObservability initial: %v", err)
	}
	writes = 0
	if _, err := obsRec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "team-zero", Name: singletonCRName}}); err != nil {
		t.Fatalf("NamespaceObservability steady-state: %v", err)
	}
	if writes != 0 {
		t.Fatalf("expected 0 API writes on steady-state NamespaceObservability reconcile, got %d", writes)
	}

	// 4. WorkspaceReconciler steady-state (both full reconcile and status-only fast path): 0 API writes!
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "ws-zero", UID: "uid-ws-zero", Generation: 1},
		Spec:       v1.WorkspaceSpec{Quota: v1.WorkspaceQuota{MaxPods: 8}},
	}
	fcWS := fake.NewClientBuilder().WithScheme(s).
		WithTypeConverters(managedfields.NewDeducedTypeConverter()).
		WithStatusSubresource(ws, &v1.NamespaceQuota{}, &v1.NamespaceNetwork{}, &v1.NamespaceQueue{}).
		WithObjects(cm.DeepCopy(), ws).
		WithInterceptorFuncs(countWrites).Build()
	wsRec := &WorkspaceReconciler{
		Client:    fcWS,
		APIReader: fcWS,
		Scheme:    s,
		Config:    &platform.Loader{Reader: fcWS, Namespace: "workspace-system"},
	}
	wsReq := ctrl.Request{NamespacedName: types.NamespacedName{Name: "ws-zero"}}
	if _, err := wsRec.Reconcile(ctx, wsReq); err != nil {
		t.Fatalf("Workspace initial reconcile: %v", err)
	}
	// Mark child CRs Ready so Workspace converges to Running.
	for _, child := range []client.Object{&v1.NamespaceQuota{}, &v1.NamespaceNetwork{}, &v1.NamespaceQueue{}} {
		if err := fcWS.Get(ctx, types.NamespacedName{Name: "ws-zero"}, child); err != nil {
			t.Fatalf("get child %T: %v", child, err)
		}
		switch c := child.(type) {
		case *v1.NamespaceQuota:
			c.Status.ObservedGeneration = c.Generation
			setReadyCondition(&c.Status.Conditions, c.Generation, metav1.ConditionTrue, reasonApplied, "ok")
		case *v1.NamespaceNetwork:
			c.Status.ObservedGeneration = c.Generation
			setReadyCondition(&c.Status.Conditions, c.Generation, metav1.ConditionTrue, reasonApplied, "ok")
		case *v1.NamespaceQueue:
			c.Status.ObservedGeneration = c.Generation
			setReadyCondition(&c.Status.Conditions, c.Generation, metav1.ConditionTrue, reasonApplied, "ok")
		}
		if err := fcWS.Status().Update(ctx, child); err != nil {
			t.Fatalf("update child %T status: %v", child, err)
		}
	}
	if _, err := wsRec.Reconcile(ctx, wsReq); err != nil {
		t.Fatalf("Workspace converge reconcile: %v", err)
	}

	// Steady-state full reconcile: 0 API writes.
	writes = 0
	if _, err := wsRec.Reconcile(ctx, wsReq); err != nil {
		t.Fatalf("Workspace steady-state full reconcile: %v", err)
	}
	if writes != 0 {
		t.Fatalf("expected 0 API writes on steady-state Workspace full reconcile, got %d", writes)
	}

	// Steady-state fast status-only path (triggered by child status event): 0 API writes.
	wsRec.markStatusOnly("ws-zero")
	writes = 0
	if _, err := wsRec.Reconcile(ctx, wsReq); err != nil {
		t.Fatalf("Workspace steady-state status-only reconcile: %v", err)
	}
	if writes != 0 {
		t.Fatalf("expected 0 API writes on steady-state Workspace status-only reconcile, got %d", writes)
	}
}
