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

package template

import (
	"encoding/json"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
)

func mustQuantity(t *testing.T, raw string) *resource.Quantity {
	t.Helper()
	q := resource.MustParse(raw)
	return &q
}

func ptrDuration(d time.Duration) *metav1.Duration { return &metav1.Duration{Duration: d} }

func fullDefaults(t *testing.T) *v1.WorkspaceTemplateDefaults {
	t.Helper()
	return &v1.WorkspaceTemplateDefaults{
		Network: &v1.WorkspaceNetworkSpec{
			IsolateCrossWorkspace: new(true),
			EgressMode:            v1.EgressModeAllowlist,
			EgressAllowDomains:    []string{"pypi.org", "huggingface.co"},
			AllowKubeAPIServer:    new(true),
			GatewayAccessMode:     "Shared",
		},
		Quota: &v1.WorkspaceQuota{
			MaxPods:    200,
			MaxStorage: mustQuantity(t, "2Ti"),
			LimitRange: &v1.ContainerLimitRange{
				DefaultCPU:           mustQuantity(t, "500m"),
				DefaultRequestMemory: mustQuantity(t, "1Gi"),
			},
		},
		Compute: &v1.WorkspaceComputeSpec{
			DefaultQueue:           "reserved",
			InstanceTypePolicy:     v1.InstanceTypePolicyStrict,
			MaxExecutionTime:       ptrDuration(72 * time.Hour),
			AllowedPriorityClasses: []string{"ws-batch", "ws-spot"},
			Reserved: &v1.WorkspaceReservedQueueSpec{
				Enabled: new(true),
				Quotas: []v1.WorkspaceReservedQuota{
					{GPUModel: "h800", RDMA: true, GPUs: 8},
				},
			},
			OnDemand: &v1.WorkspaceElasticQueueSpec{
				Enabled:          new(true),
				MaxExecutionTime: ptrDuration(48 * time.Hour),
			},
			Spot: &v1.WorkspaceElasticQueueSpec{
				Enabled:          new(true),
				MaxExecutionTime: ptrDuration(24 * time.Hour),
			},
		},
		StoragePools:       []string{"fast-nvme"},
		ResourcePools:      []string{"pool-a"},
		DeletionProtection: new(true),
		Lifecycle: &v1.WorkspaceLifecycleSpec{
			FreezeAccessOnExpiry:   new(true),
			GracePeriodAfterExpiry: ptrDuration(7 * 24 * time.Hour),
		},
		Registry: &v1.WorkspaceRegistrySpec{
			Enabled:           new(true),
			StorageQuota:      mustQuantity(t, "100Gi"),
			AttachToDefaultSA: new(true),
			DeletionPolicy:    "Retain",
			TagRetention: &v1.WorkspaceTagRetentionPolicy{
				KeepLastCount:     new(int32(20)),
				KeepDays:          new(int32(30)),
				ExcludeTagPattern: "v*,release-*",
				Schedule:          "0 0 2 * * *",
			},
			ImmutableTagPatterns: []string{"v*"},
			AutoScan:             new(true),
		},
	}
}

func TestMergeNilDefaultsReturnsCopy(t *testing.T) {
	spec := v1.WorkspaceSpec{
		DisplayName: "team-a",
		Network:     &v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeDenyAll},
	}
	got := Merge(spec, nil)
	if !equality.Semantic.DeepEqual(got, spec) {
		t.Fatalf("Merge with nil defaults changed the spec: got %+v want %+v", got, spec)
	}
	got.Network.EgressAllowDomains = []string{"changed"}
	if len(spec.Network.EgressAllowDomains) != 0 {
		t.Fatalf("Merge result aliases the input spec")
	}
}

func TestMergeInheritsUnsetWorkspaceFields(t *testing.T) {
	def := fullDefaults(t)
	got := Merge(v1.WorkspaceSpec{DisplayName: "team-a"}, def)

	if got.Network.EgressMode != v1.EgressModeAllowlist {
		t.Errorf("EgressMode = %q, want Allowlist", got.Network.EgressMode)
	}
	if len(got.Compute.AllowedPriorityClasses) != 2 || got.Compute.AllowedPriorityClasses[0] != "ws-batch" || got.Compute.AllowedPriorityClasses[1] != "ws-spot" {
		t.Errorf("AllowedPriorityClasses = %v, want [ws-batch ws-spot]", got.Compute.AllowedPriorityClasses)
	}
	if !equality.Semantic.DeepEqual(got.Network.EgressAllowDomains, []string{"pypi.org", "huggingface.co"}) {
		t.Errorf("EgressAllowDomains = %v", got.Network.EgressAllowDomains)
	}
	if got.Quota.MaxPods != 200 {
		t.Errorf("Quota.MaxPods = %d, want 200", got.Quota.MaxPods)
	}
	if got.Quota.MaxStorage == nil || got.Quota.MaxStorage.Cmp(resource.MustParse("2Ti")) != 0 {
		t.Errorf("Quota.MaxStorage = %v, want 2Ti", got.Quota.MaxStorage)
	}
	if got.Quota.LimitRange == nil || got.Quota.LimitRange.DefaultCPU.Cmp(resource.MustParse("500m")) != 0 {
		t.Errorf("Quota.LimitRange.DefaultCPU = %v, want 500m", got.Quota.LimitRange)
	}
	if got.Compute == nil || got.Compute.DefaultQueue != "reserved" {
		t.Fatalf("Compute = %+v, want template compute", got.Compute)
	}
	if got.Compute.Reserved == nil || len(got.Compute.Reserved.Quotas) != 1 || got.Compute.Reserved.Quotas[0].GPUs != 8 {
		t.Errorf("Compute.Reserved = %+v, want inherited reserved quotas", got.Compute.Reserved)
	}
	if got.Compute.OnDemand == nil || got.Compute.OnDemand.Enabled == nil || !*got.Compute.OnDemand.Enabled {
		t.Errorf("Compute.OnDemand = %+v, want enabled", got.Compute.OnDemand)
	}
	if got.Compute.MaxExecutionTime == nil || got.Compute.MaxExecutionTime.Duration != 72*time.Hour {
		t.Errorf("Compute.MaxExecutionTime = %v", got.Compute.MaxExecutionTime)
	}
	if got.Compute.Spot == nil || got.Compute.Spot.Enabled == nil || !*got.Compute.Spot.Enabled {
		t.Errorf("Compute.Spot = %+v, want enabled", got.Compute.Spot)
	}
	if !equality.Semantic.DeepEqual(got.StoragePools, []string{"fast-nvme"}) {
		t.Errorf("StoragePools = %v", got.StoragePools)
	}
	if !equality.Semantic.DeepEqual(got.ResourcePools, []string{"pool-a"}) {
		t.Errorf("ResourcePools = %v", got.ResourcePools)
	}
	if got.DeletionProtection == nil || !*got.DeletionProtection {
		t.Errorf("DeletionProtection = %v, want true", got.DeletionProtection)
	}
	if got.Lifecycle == nil || got.Lifecycle.GracePeriodAfterExpiry == nil ||
		got.Lifecycle.GracePeriodAfterExpiry.Duration != 7*24*time.Hour {
		t.Errorf("Lifecycle = %+v", got.Lifecycle)
	}
	if got.Registry == nil || !got.Registry.IsEnabled() {
		t.Fatalf("Registry = %+v, want inherited enabled registry", got.Registry)
	}
	if got.Registry.StorageQuota == nil || got.Registry.StorageQuota.Cmp(resource.MustParse("100Gi")) != 0 {
		t.Errorf("Registry.StorageQuota = %v, want 100Gi", got.Registry.StorageQuota)
	}
	if got.Registry.AttachToDefaultSA == nil || !*got.Registry.AttachToDefaultSA {
		t.Errorf("Registry.AttachToDefaultSA = %v, want true", got.Registry.AttachToDefaultSA)
	}
	if got.Registry.DeletionPolicy != "Retain" {
		t.Errorf("Registry.DeletionPolicy = %q, want Retain", got.Registry.DeletionPolicy)
	}
	if got.Registry.TagRetention == nil || got.Registry.TagRetention.KeepLastCount == nil || *got.Registry.TagRetention.KeepLastCount != 20 {
		t.Errorf("Registry.TagRetention = %+v, want KeepLastCount=20", got.Registry.TagRetention)
	}
	if !equality.Semantic.DeepEqual(got.Registry.ImmutableTagPatterns, []string{"v*"}) {
		t.Errorf("Registry.ImmutableTagPatterns = %v", got.Registry.ImmutableTagPatterns)
	}
	if got.Registry.AutoScan == nil || !*got.Registry.AutoScan {
		t.Errorf("Registry.AutoScan = %v, want true", got.Registry.AutoScan)
	}
}

func TestMergeWorkspaceFieldsWin(t *testing.T) {
	def := fullDefaults(t)
	spec := v1.WorkspaceSpec{
		Network: &v1.WorkspaceNetworkSpec{
			IsolateCrossWorkspace: new(false),
			EgressMode:            v1.EgressModeDenyAll,
			EgressAllowCIDRs:      []string{"10.0.0.0/8"},
			AllowKubeAPIServer:    new(false),
		},
		Quota: &v1.WorkspaceQuota{
			MaxPods: 10,
			LimitRange: &v1.ContainerLimitRange{
				MaxCPU: mustQuantity(t, "4"),
			},
		},
		Compute: &v1.WorkspaceComputeSpec{
			DefaultQueue:     "spot",
			Spot:             &v1.WorkspaceElasticQueueSpec{Enabled: new(false)},
			MaxExecutionTime: ptrDuration(time.Hour),
		},
		StoragePools:       []string{"own-class"},
		DeletionProtection: new(false),
		Lifecycle: &v1.WorkspaceLifecycleSpec{
			FreezeAccessOnExpiry: new(false),
		},
		Registry: &v1.WorkspaceRegistrySpec{
			Enabled:           new(true),
			Project:           "custom-proj",
			StorageQuota:      mustQuantity(t, "500Gi"),
			AttachToDefaultSA: new(false),
			TagRetention: &v1.WorkspaceTagRetentionPolicy{
				KeepLastCount: new(int32(5)),
			},
			AutoScan: new(false),
		},
	}
	got := Merge(spec, def)

	if *got.Network.IsolateCrossWorkspace {
		t.Errorf("IsolateCrossWorkspace = true, want explicit false")
	}
	if got.Network.AllowKubeAPIServer == nil || *got.Network.AllowKubeAPIServer {
		t.Errorf("AllowKubeAPIServer = %v, want explicit false", got.Network.AllowKubeAPIServer)
	}
	if got.Network.EgressMode != v1.EgressModeDenyAll {
		t.Errorf("EgressMode = %q, want DenyAll", got.Network.EgressMode)
	}
	// BUG-09: DenyAll must not inherit template EgressAllowDomains / EgressProfiles / AllowKubeAPIServer.
	if len(got.Network.EgressAllowDomains) != 0 {
		t.Errorf("EgressAllowDomains = %v, want empty under DenyAll", got.Network.EgressAllowDomains)
	}
	// Non-DenyAll still inherits template domains when unset on the Workspace.
	allowlistSpec := v1.WorkspaceSpec{
		Network: &v1.WorkspaceNetworkSpec{
			EgressMode:       v1.EgressModeAllowlist,
			EgressAllowCIDRs: []string{"10.0.0.0/8"},
		},
	}
	if gotAllow := Merge(allowlistSpec, def); !equality.Semantic.DeepEqual(gotAllow.Network.EgressAllowDomains, []string{"pypi.org", "huggingface.co"}) {
		t.Errorf("Allowlist EgressAllowDomains = %v, want inherited template domains", gotAllow.Network.EgressAllowDomains)
	}
	if got.Quota.MaxPods != 10 {
		t.Errorf("Quota.MaxPods = %d, want explicit 10", got.Quota.MaxPods)
	}
	// LimitRange merges per field: MaxCPU explicit, DefaultCPU/DefaultRequestMemory inherited.
	if got.Quota.LimitRange.MaxCPU.Cmp(resource.MustParse("4")) != 0 {
		t.Errorf("LimitRange.MaxCPU = %v, want 4", got.Quota.LimitRange.MaxCPU)
	}
	if got.Quota.LimitRange.DefaultCPU == nil || got.Quota.LimitRange.DefaultCPU.Cmp(resource.MustParse("500m")) != 0 {
		t.Errorf("LimitRange.DefaultCPU = %v, want inherited 500m", got.Quota.LimitRange.DefaultCPU)
	}
	if got.Compute.DefaultQueue != "spot" {
		t.Errorf("Compute.DefaultQueue = %q, want spot", got.Compute.DefaultQueue)
	}
	if got.Compute.MaxExecutionTime.Duration != time.Hour {
		t.Errorf("Compute.MaxExecutionTime = %v, want 1h", got.Compute.MaxExecutionTime)
	}
	if got.Compute.Spot.Enabled == nil || *got.Compute.Spot.Enabled {
		t.Errorf("Compute.Spot.Enabled = %v, want explicit false", got.Compute.Spot.Enabled)
	}
	if got.Compute.Spot.MaxExecutionTime == nil || got.Compute.Spot.MaxExecutionTime.Duration != 24*time.Hour {
		t.Errorf("Compute.Spot.MaxExecutionTime = %v, want inherited 24h", got.Compute.Spot.MaxExecutionTime)
	}
	if !equality.Semantic.DeepEqual(got.StoragePools, []string{"own-class"}) {
		t.Errorf("StoragePools = %v, want explicit own-class", got.StoragePools)
	}
	if got.DeletionProtection == nil || *got.DeletionProtection {
		t.Errorf("DeletionProtection = %v, want explicit false", got.DeletionProtection)
	}
	if got.Lifecycle.FreezeAccessOnExpiry == nil || *got.Lifecycle.FreezeAccessOnExpiry {
		t.Errorf("Lifecycle.FreezeAccessOnExpiry = %v, want explicit false", got.Lifecycle.FreezeAccessOnExpiry)
	}
	if got.Lifecycle.GracePeriodAfterExpiry == nil {
		t.Errorf("Lifecycle.GracePeriodAfterExpiry not inherited")
	}
	if got.Registry == nil || !got.Registry.IsEnabled() || got.Registry.Project != "custom-proj" {
		t.Fatalf("Registry = %+v, want enabled custom-proj", got.Registry)
	}
	if got.Registry.StorageQuota == nil || got.Registry.StorageQuota.Cmp(resource.MustParse("500Gi")) != 0 {
		t.Errorf("Registry.StorageQuota = %v, want 500Gi", got.Registry.StorageQuota)
	}
	if got.Registry.AttachToDefaultSA == nil || *got.Registry.AttachToDefaultSA {
		t.Errorf("Registry.AttachToDefaultSA = %v, want explicit false", got.Registry.AttachToDefaultSA)
	}
	if got.Registry.DeletionPolicy != "Retain" {
		t.Errorf("Registry.DeletionPolicy = %q, want inherited Retain", got.Registry.DeletionPolicy)
	}
	if got.Registry.TagRetention == nil || *got.Registry.TagRetention.KeepLastCount != 5 || *got.Registry.TagRetention.KeepDays != 30 {
		t.Errorf("Registry.TagRetention = %+v, want explicit KeepLastCount=5 and inherited KeepDays=30", got.Registry.TagRetention)
	}
	if !equality.Semantic.DeepEqual(got.Registry.ImmutableTagPatterns, []string{"v*"}) {
		t.Errorf("Registry.ImmutableTagPatterns = %v, want inherited [v*]", got.Registry.ImmutableTagPatterns)
	}
	if got.Registry.AutoScan == nil || *got.Registry.AutoScan {
		t.Errorf("Registry.AutoScan = %v, want explicit false", got.Registry.AutoScan)
	}

	// Explicit registry: {enabled: false} opts out of a template with registry.enabled=true.
	optOut := Merge(v1.WorkspaceSpec{Registry: &v1.WorkspaceRegistrySpec{Enabled: new(false)}}, def)
	if optOut.Registry == nil || optOut.Registry.IsEnabled() {
		t.Errorf("expected explicit registry.enabled=false to stay false, got %+v", optOut.Registry)
	}
	// Omitting enabled while overriding storageQuota inherits template enabled=true (BUG-07).
	inherited := Merge(v1.WorkspaceSpec{Registry: &v1.WorkspaceRegistrySpec{StorageQuota: mustQuantity(t, "250Gi")}}, def)
	if inherited.Registry == nil || !inherited.Registry.IsEnabled() {
		t.Errorf("expected omitted registry.enabled to inherit template true, got %+v", inherited.Registry)
	}
	// Explicit allowAdopt=false overrides template allowAdopt=true.
	defAdopt := def.DeepCopy()
	defAdopt.Registry.AllowAdopt = new(true)
	overrideAdopt := Merge(v1.WorkspaceSpec{Registry: &v1.WorkspaceRegistrySpec{AllowAdopt: new(false)}}, defAdopt)
	if overrideAdopt.Registry == nil || overrideAdopt.Registry.IsAllowAdopt() {
		t.Errorf("expected explicit registry.allowAdopt=false to override template true, got %+v", overrideAdopt.Registry)
	}
}

func TestMergeDoesNotMutateInputs(t *testing.T) {
	def := fullDefaults(t)
	spec := v1.WorkspaceSpec{
		Quota:   &v1.WorkspaceQuota{MaxPods: 0, LimitRange: &v1.ContainerLimitRange{MaxMemory: mustQuantity(t, "8Gi")}},
		Compute: &v1.WorkspaceComputeSpec{Spot: &v1.WorkspaceElasticQueueSpec{}},
		Network: &v1.WorkspaceNetworkSpec{EgressAllowDomains: []string{"corp.example.com"}},
	}
	defCopy := def.DeepCopy()
	specCopy := spec.DeepCopy()

	got := Merge(spec, def)
	if !equality.Semantic.DeepEqual(def, defCopy) {
		t.Fatalf("Merge mutated template defaults: %+v", def)
	}
	if !equality.Semantic.DeepEqual(spec, *specCopy) {
		t.Fatalf("Merge mutated workspace spec: %+v", spec)
	}

	// The result must not alias template-owned objects.
	*got.Quota.LimitRange.DefaultCPU = resource.MustParse("7")
	got.StoragePools[0] = "mutated"
	got.Lifecycle.GracePeriodAfterExpiry.Duration = 0
	*got.Registry.StorageQuota = resource.MustParse("1Gi")
	got.Registry.ImmutableTagPatterns[0] = "mutated"
	*got.Registry.TagRetention.KeepLastCount = 999
	if def.Quota.LimitRange.DefaultCPU.Cmp(resource.MustParse("500m")) != 0 {
		t.Errorf("result aliases template LimitRange")
	}
	if def.StoragePools[0] != "fast-nvme" {
		t.Errorf("result aliases template StoragePools")
	}
	if def.Lifecycle.GracePeriodAfterExpiry.Duration != 7*24*time.Hour {
		t.Errorf("result aliases template Lifecycle")
	}
	if def.Registry.StorageQuota.Cmp(resource.MustParse("100Gi")) != 0 {
		t.Errorf("result aliases template Registry.StorageQuota")
	}
	if def.Registry.ImmutableTagPatterns[0] != "v*" {
		t.Errorf("result aliases template Registry.ImmutableTagPatterns")
	}
	if *def.Registry.TagRetention.KeepLastCount != 20 {
		t.Errorf("result aliases template Registry.TagRetention")
	}
	if got.Network.EgressAllowDomains[0] != "corp.example.com" {
		t.Errorf("explicit EgressAllowDomains lost: %v", got.Network.EgressAllowDomains)
	}
}

func TestMergeDeterministic(t *testing.T) {
	def := fullDefaults(t)
	spec := v1.WorkspaceSpec{DisplayName: "team-a"}
	first := Merge(spec, def)
	second := Merge(spec, def)
	if !equality.Semantic.DeepEqual(first, second) {
		t.Fatalf("Merge is not deterministic")
	}
}

func TestMergeZeroValueDefaultsKeepsSpec(t *testing.T) {
	spec := v1.WorkspaceSpec{
		Quota: &v1.WorkspaceQuota{MaxPods: 5},
	}
	got := Merge(spec, &v1.WorkspaceTemplateDefaults{})
	if got.Quota.MaxPods != 5 {
		t.Errorf("Quota.MaxPods = %d, want 5", got.Quota.MaxPods)
	}
	if got.Compute != nil {
		t.Errorf("Compute = %+v, want nil", got.Compute)
	}
	if got.Lifecycle != nil || got.DeletionProtection != nil {
		t.Errorf("unexpected inherited lifecycle/deletionProtection")
	}
}

func TestMergeQueueingStrategyAndFairSharingWeight(t *testing.T) {
	def := &v1.WorkspaceTemplateDefaults{
		Compute: &v1.WorkspaceComputeSpec{
			Reserved: &v1.WorkspaceReservedQueueSpec{
				QueueingStrategy: "StrictFIFO",
			},
			OnDemand: &v1.WorkspaceElasticQueueSpec{
				QueueingStrategy:  "StrictFIFO",
				FairSharingWeight: new(int32(50)),
			},
			Spot: &v1.WorkspaceElasticQueueSpec{
				QueueingStrategy:  "StrictFIFO",
				FairSharingWeight: new(int32(10)),
			},
		},
	}
	spec := v1.WorkspaceSpec{
		Compute: &v1.WorkspaceComputeSpec{
			Reserved: &v1.WorkspaceReservedQueueSpec{
				Quotas: []v1.WorkspaceReservedQuota{{GPUModel: "h800", GPUs: 8}},
			},
			OnDemand: &v1.WorkspaceElasticQueueSpec{
				Enabled: new(true),
			},
			Spot: &v1.WorkspaceElasticQueueSpec{
				Enabled:           new(true),
				FairSharingWeight: new(int32(25)),
			},
		},
	}
	got := Merge(spec, def)
	if got.Compute.Reserved.QueueingStrategy != "StrictFIFO" {
		t.Errorf("Reserved.QueueingStrategy = %q, want StrictFIFO", got.Compute.Reserved.QueueingStrategy)
	}
	if got.Compute.OnDemand.QueueingStrategy != "StrictFIFO" {
		t.Errorf("OnDemand.QueueingStrategy = %q, want StrictFIFO", got.Compute.OnDemand.QueueingStrategy)
	}
	if got.Compute.OnDemand.FairSharingWeight == nil || *got.Compute.OnDemand.FairSharingWeight != 50 {
		t.Errorf("OnDemand.FairSharingWeight = %v, want 50", got.Compute.OnDemand.FairSharingWeight)
	}
	if got.Compute.Spot.QueueingStrategy != "StrictFIFO" {
		t.Errorf("Spot.QueueingStrategy = %q, want StrictFIFO", got.Compute.Spot.QueueingStrategy)
	}
	if got.Compute.Spot.FairSharingWeight == nil || *got.Compute.Spot.FairSharingWeight != 25 {
		t.Errorf("Spot.FairSharingWeight = %v, want explicit 25", got.Compute.Spot.FairSharingWeight)
	}
}

func FuzzTemplateMerge(f *testing.F) {
	f.Add([]byte(`{"displayName":"team-a"}`), []byte(`{"storagePools":["fast"],"deletionProtection":true}`))
	f.Add([]byte(`{"network":{"egressMode":"DenyAll"}}`), []byte(`{"network":{"egressMode":"Allowlist","egressAllowDomains":["pypi.org"]}}`))
	f.Add([]byte(`{}`), []byte(`{}`))
	f.Fuzz(func(t *testing.T, specJSON, defJSON []byte) {
		var spec v1.WorkspaceSpec
		if err := json.Unmarshal(specJSON, &spec); err != nil {
			return
		}
		var def v1.WorkspaceTemplateDefaults
		if err := json.Unmarshal(defJSON, &def); err != nil {
			return
		}
		specBefore := spec.DeepCopy()
		defBefore := def.DeepCopy()

		got1 := Merge(spec, &def)
		got2 := Merge(spec, &def)
		if !equality.Semantic.DeepEqual(got1, got2) {
			t.Fatalf("Merge is non-deterministic")
		}
		if !equality.Semantic.DeepEqual(&spec, specBefore) {
			t.Fatalf("Merge mutated input spec")
		}
		if !equality.Semantic.DeepEqual(&def, defBefore) {
			t.Fatalf("Merge mutated input defaults")
		}
	})
}
