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
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	"github.com/scclabs/workspace/internal/integration/cilium"
	"github.com/scclabs/workspace/internal/integration/gateway"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/integration/multus"
	"github.com/scclabs/workspace/pkg/naming"
)

func TestParseControllers(t *testing.T) {
	all, err := ParseControllers(DefaultControllersCSV(), false, true)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, name := range allControllerNames {
		if !all[name] {
			t.Errorf("expected controller %q enabled by default", name)
		}
	}

	noRP, err := ParseControllers(DefaultControllersCSV(), false, false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if noRP[NameResourcePool] {
		t.Errorf("expected resourcepool disabled when enableResourcePool=false")
	}
	if !noRP[NameNetwork] || !noRP[NameWorkspace] {
		t.Errorf("expected other controllers enabled: %+v", noRP)
	}

	netOnly, err := ParseControllers("network, quota", true, true)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// B6: enabling network/quota/queue automatically enables workspace so WorkspaceReconciler runs.
	if !netOnly[NameNetwork] || !netOnly[NameQuota] || !netOnly[NameWorkspace] || netOnly[NameQueue] {
		t.Errorf("unexpected controller map: %+v", netOnly)
	}

	wsOnly, err := ParseControllers("workspace", true, false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !wsOnly[NameWorkspace] || wsOnly[NameNetwork] || wsOnly[NameQuota] || wsOnly[NameQueue] || wsOnly[NameResourcePool] {
		t.Errorf("workspace-only should not force-enable stages: %+v", wsOnly)
	}

	if _, err := ParseControllers("network,bogus", true, true); err == nil {
		t.Fatalf("expected error on unknown controller")
	}
}

func TestParseMetricsCardinality(t *testing.T) {
	for _, tc := range []struct {
		in      string
		want    string
		wantErr bool
	}{
		{in: "", want: MetricsCardinalityFull},
		{in: "full", want: MetricsCardinalityFull},
		{in: "FULL", want: MetricsCardinalityFull},
		{in: "compact", want: MetricsCardinalityCompact},
		{in: " COMPACT ", want: MetricsCardinalityCompact},
		{in: "summary", want: MetricsCardinalitySummary},
		{in: "SUMMARY", want: MetricsCardinalitySummary},
		{in: "low", wantErr: true},
		{in: "minimal", wantErr: true},
	} {
		got, err := ParseMetricsCardinality(tc.in)
		if (err != nil) != tc.wantErr {
			t.Errorf("ParseMetricsCardinality(%q) err=%v, wantErr=%v", tc.in, err, tc.wantErr)
			continue
		}
		if got != tc.want {
			t.Errorf("ParseMetricsCardinality(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestBuildManagerCacheOptions(t *testing.T) {
	all, err := ParseControllers(DefaultControllersCSV(), false, true)
	if err != nil {
		t.Fatal(err)
	}
	opts := BuildManagerCacheOptions(all, true, "workspace-system", "workspace-managers")
	if opts.DefaultTransform == nil {
		t.Fatal("expected DefaultTransform to be set")
	}

	var (
		podOpt    *cache.ByObject
		nodeOpt   *cache.ByObject
		secretOpt *cache.ByObject
		gvkOpts   = map[schema.GroupVersionKind]cache.ByObject{}
	)
	for obj, bo := range opts.ByObject {
		switch o := obj.(type) {
		case *corev1.Pod:
			cp := bo
			podOpt = &cp
		case *corev1.Node:
			cp := bo
			nodeOpt = &cp
		case *corev1.Secret:
			cp := bo
			secretOpt = &cp
		case *unstructured.Unstructured:
			gvkOpts[o.GroupVersionKind()] = bo
		}
	}

	if podOpt == nil || podOpt.Field == nil || podOpt.Transform == nil {
		t.Fatalf("expected Pod cache ByObject with Field selector and Transform, got %+v", podOpt)
	}
	if got := podOpt.Field.String(); got != "status.phase!=Failed,status.phase!=Succeeded" &&
		got != "status.phase!=Succeeded,status.phase!=Failed" {
		t.Fatalf("unexpected Pod field selector: %q", got)
	}
	if nodeOpt == nil || nodeOpt.Transform == nil {
		t.Fatalf("expected Node cache ByObject with Transform, got %+v", nodeOpt)
	}
	if secretOpt == nil || secretOpt.Transform != nil {
		t.Fatalf("Secret cache must be label-scoped without stripping .Data, got %+v", secretOpt)
	}
	// Verify DefaultTransform preserves Secret .Data while stripping ManagedFields.
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:          "shared-tls",
			Namespace:     "workspace-system",
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "helm"}},
		},
		Data: map[string][]byte{"tls.crt": []byte("cert-bytes")},
	}
	transformed, err := opts.DefaultTransform(sec)
	if err != nil {
		t.Fatal(err)
	}
	gotSec := transformed.(*corev1.Secret)
	if string(gotSec.Data["tls.crt"]) != "cert-bytes" || len(gotSec.ManagedFields) != 0 {
		t.Fatalf("DefaultTransform altered Secret Data or left ManagedFields: %+v", gotSec)
	}

	for _, gvk := range []schema.GroupVersionKind{
		cilium.NetworkPolicyGVK,
		multus.MultiNetworkPolicyGVK,
		gateway.ReferenceGrantGVK,
		kueue.LocalQueueGVK,
		kueue.ClusterQueueGVK,
		kueue.CohortGVK,
		kueue.ResourceFlavorGVK,
		kueue.TopologyGVK,
	} {
		bo, ok := gvkOpts[gvk]
		if !ok {
			t.Fatalf("missing ByObject cache config for %s", gvk)
		}
		if bo.Label == nil || bo.Label.String() != naming.LabelManagedBy+"="+naming.ManagedBy {
			t.Fatalf("%s missing managed-by label selector, got %v", gvk, bo.Label)
		}
		if bo.Transform == nil {
			t.Fatalf("%s missing Transform", gvk)
		}
	}
	if bo, ok := gvkOpts[kueue.WorkloadGVK]; !ok || bo.Transform == nil {
		t.Fatalf("expected WorkloadGVK with StripKueueWorkloadTransform, got %+v", bo)
	}
}
