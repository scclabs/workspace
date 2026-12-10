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
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
)

func refactorTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("add clientgo scheme: %v", err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatalf("add workspace scheme: %v", err)
	}
	return s
}

// flakyStatusClient injects a bounded number of optimistic-lock conflicts into
// status patches so the retry path of patchStatusIfChanged can be exercised.
type flakyStatusClient struct {
	client.Client

	mu        sync.Mutex
	patches   int
	conflicts int
	lastPatch client.Object
}

func (c *flakyStatusClient) Status() client.SubResourceWriter {
	return &flakyStatusWriter{SubResourceWriter: c.Client.Status(), c: c}
}

func (c *flakyStatusClient) patchCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.patches
}

type flakyStatusWriter struct {
	client.SubResourceWriter
	c *flakyStatusClient
}

func (w *flakyStatusWriter) Patch(
	ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption,
) error {
	w.c.mu.Lock()
	w.c.patches++
	remaining := w.c.conflicts
	if remaining > 0 {
		w.c.conflicts--
	}
	w.c.lastPatch = obj
	w.c.mu.Unlock()
	if remaining > 0 {
		return apierrors.NewConflict(
			v1.GroupVersion.WithResource("workspaces").GroupResource(), obj.GetName(),
			fmt.Errorf("the object has been modified"))
	}
	return w.c.Client.Status().Patch(ctx, obj, patch, opts...)
}

func newRefactorTestWorkspace() *v1.Workspace {
	return &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "ws-a", UID: types.UID("uid-a")},
		Status: v1.WorkspaceStatus{
			Phase: phaseRunning,
		},
	}
}

func TestPatchStatusIfChangedRetriesConflict(t *testing.T) {
	s := refactorTestScheme(t)
	ctx := context.Background()
	ws := newRefactorTestWorkspace()
	base := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.Workspace{}).
		WithObjects(ws.DeepCopy()).
		Build()
	c := &flakyStatusClient{Client: base, conflicts: 1}

	orig := ws.DeepCopy()
	setCondition(ws, "Test", metav1.ConditionTrue, "Applied", "ok")
	if err := patchStatusIfChanged(ctx, c, ws, orig, &ws.Status, &orig.Status); err != nil {
		t.Fatalf("patchStatusIfChanged returned error: %v", err)
	}
	if got := c.patchCount(); got != 2 {
		t.Fatalf("expected 2 patch attempts (one conflict + one success), got %d", got)
	}

	got := &v1.Workspace{}
	if err := base.Get(ctx, types.NamespacedName{Name: ws.Name}, got); err != nil {
		t.Fatalf("get workspace: %v", err)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, "Test")
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != "Applied" {
		t.Fatalf("condition not persisted after retry: %+v", cond)
	}
	// The retry must reuse the freshly read ResourceVersion rather than the stale one.
	if ws.ResourceVersion != got.ResourceVersion {
		t.Fatalf("patched object ResourceVersion %q differs from stored %q",
			ws.ResourceVersion, got.ResourceVersion)
	}
}

func TestPatchStatusIfChangedSkipsIdenticalStatus(t *testing.T) {
	s := refactorTestScheme(t)
	ctx := context.Background()
	ws := newRefactorTestWorkspace()
	base := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.Workspace{}).
		WithObjects(ws.DeepCopy()).
		Build()
	c := &flakyStatusClient{Client: base, conflicts: 1}

	orig := ws.DeepCopy()
	if err := patchStatusIfChanged(ctx, c, ws, orig, &ws.Status, &orig.Status); err != nil {
		t.Fatalf("patchStatusIfChanged returned error: %v", err)
	}
	if got := c.patchCount(); got != 0 {
		t.Fatalf("expected no patch for unchanged status, got %d", got)
	}
}

func TestPatchStatusIfChangedPropagatesNonConflict(t *testing.T) {
	s := refactorTestScheme(t)
	ctx := context.Background()
	ws := newRefactorTestWorkspace()
	base := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.Workspace{}).
		WithObjects(ws.DeepCopy()).
		Build()
	c := &brokenStatusClient{Client: base}

	orig := ws.DeepCopy()
	setCondition(ws, "Test", metav1.ConditionTrue, "Applied", "ok")
	err := patchStatusIfChanged(ctx, c, ws, orig, &ws.Status, &orig.Status)
	if err == nil || !apierrors.IsNotFound(err) {
		t.Fatalf("expected NotFound error to propagate, got %v", err)
	}
	if c.patches != 1 {
		t.Fatalf("expected a single attempt for a non-conflict error, got %d", c.patches)
	}
}

// brokenStatusClient always fails status patches with NotFound.
type brokenStatusClient struct {
	client.Client
	patches int
}

func (c *brokenStatusClient) Status() client.SubResourceWriter {
	return &brokenStatusWriter{SubResourceWriter: c.Client.Status(), c: c}
}

type brokenStatusWriter struct {
	client.SubResourceWriter
	c *brokenStatusClient
}

func (w *brokenStatusWriter) Patch(
	ctx context.Context, obj client.Object, patch client.Patch, _ ...client.SubResourcePatchOption,
) error {
	w.c.patches++
	return apierrors.NewNotFound(v1.GroupVersion.WithResource("workspaces").GroupResource(), obj.GetName())
}

func TestBillingRequeueAfter(t *testing.T) {
	r := &WorkspaceReconciler{}
	billing := &v1.WorkspaceBillingSpec{CostCenter: "cc"}
	cases := []struct {
		name      string
		billing   *v1.WorkspaceBillingSpec
		phase     string
		suspended bool
		want      time.Duration
	}{
		{name: "running billed workspace samples every minute", billing: billing, phase: phaseRunning, want: time.Minute},
		{name: "suspended workspace does not accrue", billing: billing, phase: phaseRunning, suspended: true},
		{name: "unbilled workspace is not requeued", phase: phaseRunning},
		{name: "non-running workspace is not requeued", billing: billing, phase: "Pending"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ws := newRefactorTestWorkspace()
			ws.Spec.Billing = tc.billing
			ws.Status.Phase = tc.phase
			if got := r.billingRequeueAfter(ws, tc.suspended); got != tc.want {
				t.Fatalf("billingRequeueAfter() = %v, want %v", got, tc.want)
			}
		})
	}

	ws := newRefactorTestWorkspace()
	ws.Spec.Billing = billing
	if got := r.billingRequeueAfter(ws, false); got != defaultBillingSampleInterval {
		t.Fatalf("default cadence = %v, want %v", got, defaultBillingSampleInterval)
	}
	r.BillingSampleInterval = 15 * time.Second
	if got := r.billingRequeueAfter(ws, false); got != 15*time.Second {
		t.Fatalf("overridden cadence = %v, want 15s", got)
	}
	if got := r.billingRequeueAfter(nil, false); got != 0 {
		t.Fatalf("nil workspace cadence = %v, want 0", got)
	}
}

func TestEffectiveEgressModeFallback(t *testing.T) {
	if got := effectiveEgressMode(v1.WorkspaceNetworkSpec{}); got != v1.EgressModeAllowAll {
		t.Fatalf("empty EgressMode = %q, want %q", got, v1.EgressModeAllowAll)
	}
	if got := effectiveEgressMode(v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowlist}); got != v1.EgressModeAllowlist {
		t.Fatalf("explicit Allowlist = %q, want %q", got, v1.EgressModeAllowlist)
	}
	if got := effectiveEgressMode(v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeDenyAll}); got != v1.EgressModeDenyAll {
		t.Fatalf("explicit DenyAll = %q, want %q", got, v1.EgressModeDenyAll)
	}
}

func TestBuildNetworkPolicyEmptyEgressModeMatchesAllowAll(t *testing.T) {
	unset := buildNetworkPolicy(v1.WorkspaceNetworkSpec{}, nil, "tenant-a", "policy", map[string]string{}, "ws-a", false)
	explicit := buildNetworkPolicy(
		v1.WorkspaceNetworkSpec{EgressMode: v1.EgressModeAllowAll}, nil, "tenant-a", "policy",
		map[string]string{}, "ws-a", false)
	if unset == nil || explicit == nil {
		t.Fatalf("expected both policies to render, got unset=%v explicit=%v", unset, explicit)
	}
	if !equality.Semantic.DeepEqual(unset, explicit) {
		t.Fatalf("empty EgressMode rendered differently from explicit AllowAll")
	}
}

func TestBuildNetworkPolicyAllowlistEgressMode(t *testing.T) {
	net := v1.WorkspaceNetworkSpec{
		EgressMode:            v1.EgressModeAllowlist,
		EgressAllowCIDRs:      []string{"10.1.0.0/16"},
		EgressAllowDomains:    nil,
		IsolateCrossWorkspace: new(true),
	}
	np := buildNetworkPolicy(net, nil, "tenant-a", "policy", map[string]string{}, "ws-a", false)
	if np == nil {
		t.Fatalf("expected an allowlist policy to render")
	}
	if !slices.Contains(np.Spec.PolicyTypes, networkingv1.PolicyTypeEgress) {
		t.Fatalf("allowlist policy must include Egress policy type: %v", np.Spec.PolicyTypes)
	}
	found := false
	for _, rule := range np.Spec.Egress {
		for _, peer := range rule.To {
			if peer.IPBlock != nil && peer.IPBlock.CIDR == "10.1.0.0/16" {
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("allowlisted CIDR missing from rendered egress rules: %+v", np.Spec.Egress)
	}
}
