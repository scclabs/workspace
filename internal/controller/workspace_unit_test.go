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
	"fmt"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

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
		if !strings.Contains(s, "toEntities:[all]") {
			t.Fatalf("%s missing toEntities:[all]: %s", mode, s)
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
		Workspace: "team-a",
		Namespace: "team-a",
		QueueName: "spot",
		Cohort:    "root-gpu-pool",
		Flavors:   []kf.FlavorQuota{{Name: "h800-iaas-spot", NominalGPU: 0}},
		AdmissionChecks: []kf.AdmissionCheckRule{{
			Name:      "kueue-provisioning",
			OnFlavors: []string{"h800-iaas-spot"},
		}},
	})
	if c, _, _ := unstructured.NestedString(cqV2.Object, "spec", "cohortName"); c != "root-gpu-pool" {
		t.Fatalf("expected v1beta2 spec.cohortName=root-gpu-pool, got %q", c)
	}
	acs, found, _ := unstructured.NestedSlice(cqV2.Object, "spec", "admissionChecksStrategy", "admissionChecks")
	if !found || len(acs) != 1 {
		t.Fatalf("expected admissionChecksStrategy.admissionChecks on v1beta2 ClusterQueue, got found=%v %v", found, acs)
	}
}

func TestResourceQuotaNonComputeOnlyAndOnDemand(t *testing.T) {
	emptyWS := &v1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: "empty"}}
	if rq := resourceQuota(emptyWS, "empty", nil); rq != nil {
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
	rq := resourceQuota(ws, "team-b", nil)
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
	rqLive := resourceQuota(ws, "team-b", nil)
	if pods := rqLive.Spec.Hard[corev1.ResourcePods]; pods.Value() != 25 {
		t.Fatalf("active pods quota = %d, want 25", pods.Value())
	}

	maxCPU := resource.MustParse("64")
	maxMem := resource.MustParse("256Gi")
	ws.Spec.Quota.MaxCPU = &maxCPU
	ws.Spec.Quota.MaxMemory = &maxMem
	rqCompute := resourceQuota(ws, "team-b", nil)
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

	if got := effectiveInstanceTypePolicy(ws); got != v1.InstanceTypePolicyStrict {
		t.Fatalf("default instanceTypePolicy = %q, want Strict", got)
	}
	ws.Spec.Compute = &v1.WorkspaceComputeSpec{InstanceTypePolicy: v1.InstanceTypePolicyOptional}
	if got := effectiveInstanceTypePolicy(ws); got != v1.InstanceTypePolicyOptional {
		t.Fatalf("configured instanceTypePolicy = %q, want Optional", got)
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
	rq := resourceQuota(ws, "team-c", []string{"shared-fs", "local-nvme", "block-nvme"})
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
}

func TestEffectiveDefaultQueue(t *testing.T) {
	desired := []capacity.WorkspaceQueueSpec{
		{Name: naming.OndemandQueueName},
		{Name: naming.SpotQueueName},
		{Name: "eval"},
	}
	cases := []struct {
		name string
		ws   *v1.Workspace
		want string
	}{
		{name: "nil compute defaults to ondemand", ws: &v1.Workspace{}, want: naming.OndemandQueueName},
		{name: "spot selected", ws: &v1.Workspace{Spec: v1.WorkspaceSpec{Compute: &v1.WorkspaceComputeSpec{DefaultQueue: naming.SpotQueueName}}}, want: naming.SpotQueueName},
		{name: "subQueue selected", ws: &v1.Workspace{Spec: v1.WorkspaceSpec{Compute: &v1.WorkspaceComputeSpec{DefaultQueue: "eval"}}}, want: "eval"},
		{name: "missing queue falls back to ondemand", ws: &v1.Workspace{Spec: v1.WorkspaceSpec{Compute: &v1.WorkspaceComputeSpec{DefaultQueue: "unknown"}}}, want: naming.OndemandQueueName},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := effectiveDefaultQueue(tc.ws, desired); got != tc.want {
				t.Fatalf("effectiveDefaultQueue() = %q, want %q", got, tc.want)
			}
		})
	}
}
