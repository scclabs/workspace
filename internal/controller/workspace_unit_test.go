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
	"github.com/scclabs/workspace/pkg/kf"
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

func TestResolveKueueVersionsFallbackToV1Beta1(t *testing.T) {
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{{Group: kf.KueueGroup, Version: "v1beta1"}})
	for _, kind := range []string{"ResourceFlavor", "ClusterQueue", "LocalQueue", "Cohort"} {
		mapper.Add(schema.GroupVersionKind{Group: kf.KueueGroup, Version: "v1beta1", Kind: kind}, meta.RESTScopeRoot)
	}
	kv, ok := kf.ResolveKueueVersions(mapper)
	if !ok || kv.Version != "v1beta1" || !kv.HasCohort {
		t.Fatalf("ResolveKueueVersions() = (%+v, %v), want v1beta1 with cohort", kv, ok)
	}

	cqV1 := kf.ClusterQueue(kv.ClusterQueue, kf.ClusterQueueOptions{
		Workspace: "team-a",
		Namespace: "team-a",
		QueueName: "ondemand",
		Cohort:    "root-gpu-pool",
		Flavors:   []kf.FlavorQuota{{Name: "h800-ondemand", NominalGPU: 4}},
	})
	if c, _, _ := unstructured.NestedString(cqV1.Object, "spec", "cohort"); c != "root-gpu-pool" {
		t.Fatalf("expected v1beta1 spec.cohort=root-gpu-pool, got %q", c)
	}

	cqV2 := kf.ClusterQueue(kf.ClusterQueueGVK, kf.ClusterQueueOptions{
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
	if rq := resourceQuota(emptyWS, "empty"); rq != nil {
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
	rq := resourceQuota(ws, "team-b")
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
	rqLive := resourceQuota(ws, "team-b")
	if pods := rqLive.Spec.Hard[corev1.ResourcePods]; pods.Value() != 25 {
		t.Fatalf("active pods quota = %d, want 25", pods.Value())
	}
}
