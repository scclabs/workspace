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
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache/informertest"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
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
		{in: "", want: MetricsCardinalityCompact},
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
	opts := BuildManagerCacheOptionsForMode(ManagerCacheOptionsInput{
		Mode:               ModeAll,
		EnabledControllers: all,
		EnableKueue:        true,
		ClusterSecretCache: true,
		PlatformNamespace:  "workspace-system",
		ManagersNamespace:  "workspace-managers",
		AccountsNamespace:  naming.AccountsNamespace,
	})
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
		kueue.WorkloadPriorityClassGVK,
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

func TestBuildWebhookCacheOptionsAndPrewarm(t *testing.T) {
	opts := BuildWebhookCacheOptions("workspace-system")
	if !opts.ReaderFailOnMissingInformer {
		t.Fatal("expected BuildWebhookCacheOptions to set ReaderFailOnMissingInformer=true")
	}

	configuredTypes := make(map[reflect.Type]struct{}, len(opts.ByObject))
	for obj := range opts.ByObject {
		configuredTypes[reflect.TypeOf(obj)] = struct{}{}
	}

	prewarm := WebhookPrewarmObjects("workspace-system")
	if len(prewarm) != 8 {
		t.Fatalf("expected 8 webhook prewarm objects (with ConfigMap), got %d", len(prewarm))
	}
	for _, obj := range prewarm {
		rt := reflect.TypeOf(obj)
		if _, ok := configuredTypes[rt]; !ok {
			t.Errorf("WebhookPrewarmObjects contains %T which is missing from BuildWebhookCacheOptions.ByObject", obj)
		}
		if _, isPVC := obj.(*corev1.PersistentVolumeClaim); isPVC {
			t.Error("WebhookPrewarmObjects must not prewarm PersistentVolumeClaim because PVC RBAC is opt-in")
		}
	}

	if noCM := WebhookPrewarmObjects(""); len(noCM) != 7 {
		t.Fatalf("expected 7 webhook prewarm objects without platformNamespace, got %d", len(noCM))
	}

	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	fakeCache := &informertest.FakeInformers{Scheme: s}
	if err := PrewarmWebhookCache(context.Background(), fakeCache, "workspace-system"); err != nil {
		t.Fatalf("PrewarmWebhookCache returned error: %v", err)
	}
	if got := len(fakeCache.InformersByGVK); got != 8 {
		t.Fatalf("expected 8 registered informers in fake cache, got %d (%+v)", got, fakeCache.InformersByGVK)
	}
	cmGVK := corev1.SchemeGroupVersion.WithKind("ConfigMap")
	if _, ok := fakeCache.InformersByGVK[cmGVK]; !ok {
		t.Fatalf("expected ConfigMap informer to be pre-registered in webhook cache")
	}
}

func TestShardedManagerCacheRoleBindingNotShardFiltered(t *testing.T) {
	all, err := ParseControllers(DefaultControllersCSV(), false, true)
	if err != nil {
		t.Fatal(err)
	}
	opts := BuildManagerCacheOptionsForMode(ManagerCacheOptionsInput{
		EnabledControllers: all,
		EnableKueue:        true,
		PlatformNamespace:  "workspace-system",
		AccountsNamespace:  "workspace-accounts",
		ManagersNamespace:  "workspace-managers",
		Mode:               ModeWorkspaceShard,
		ShardID:            1,
		ShardCount:         4,
	})
	var rbOpt *cache.ByObject
	for obj, bo := range opts.ByObject {
		if _, ok := obj.(*rbacv1.RoleBinding); ok {
			cp := bo
			rbOpt = &cp
		}
	}
	if rbOpt == nil || rbOpt.Label == nil {
		t.Fatalf("expected RoleBinding cache ByObject with managed-by Label selector, got %+v", rbOpt)
	}
	if got := rbOpt.Label.String(); got != naming.LabelManagedBy+"="+naming.ManagedBy {
		t.Fatalf("sharded RoleBinding cache selector = %q, want %q (must not filter by shard so Tier 2 RoleBindings remain visible)",
			got, naming.LabelManagedBy+"="+naming.ManagedBy)
	}
}
