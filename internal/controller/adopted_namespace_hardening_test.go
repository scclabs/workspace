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
	"maps"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// psaLabelPrefix mirrors the production constant; the test keeps its own literal so it still compiles
// (and fails for the right reason) against a tree without the fix.
const psaLabelPrefix = "pod-security.kubernetes.io/"

// psaLevelKeys are the only keys under psaLabelPrefix that declare a Pod Security Admission level.
// Anything else under that prefix is an unrelated key: it must neither count as a declaration nor
// be overwritten.
var psaLevelKeys = []string{"enforce", "audit", "warn"}

func psaLevelsOf(labels map[string]string) map[string]string {
	out := map[string]string{}
	for _, lvl := range psaLevelKeys {
		if v, ok := labels[psaLabelPrefix+lvl]; ok {
			out[psaLabelPrefix+lvl] = v
		}
	}
	return out
}

// newAdoptedWorkspaceFixture builds a reconciler for an adopted Workspace owning a pre-existing
// Namespace that carries legacyLabels.
func newAdoptedWorkspaceFixture(t *testing.T, legacyLabels map[string]string, enforceSec *bool, targetNamespace string) (context.Context, *WorkspaceReconciler) {
	t.Helper()
	s := newWorkspaceTestScheme(t)
	ctx := context.Background()
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: ""},
	}
	preExisting := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   targetNamespace,
			Labels: map[string]string{"existing.example.com/environment": "legacy"},
		},
	}
	maps.Copy(preExisting.Labels, legacyLabels)
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: targetNamespace, UID: types.UID("uid-" + targetNamespace), Generation: 1},
		Spec: v1.WorkspaceSpec{
			Namespace:              targetNamespace,
			AdoptExistingNamespace: true,
			EnforceSecurityPolicy:  enforceSec,
		},
	}
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.Workspace{}).
		WithObjects(cfgCM, ws, preExisting).
		WithInterceptorFuncs(newUpsertNetworkPolicyInterceptor()).
		Build()
	r := &WorkspaceReconciler{
		Client:    cl,
		APIReader: cl,
		Scheme:    s,
		Config:    &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace},
	}
	return ctx, r
}

// F6: adopting a pre-existing Namespace projected no tenant VAP label
// (workspace.scclabs.dev/security-policy=enforce), usually no webhook-mutate label
// and never any Pod Security Admission label, so a "lossless" adoption silently
// dropped all three admission layers: the tenant zero-trust policies are bound by
// namespaceSelector on that label, and a bare namespace then ran on the cluster
// default PSA level (often privileged). Adoption now defaults to enforcement, and
// the PSA level the platform would project is filled in for every level key the
// namespace does not declare itself — an adopted namespace therefore always ends up
// with an `enforce` level unless a cluster administrator opts out per Workspace with
// an explicit spec.enforceSecurityPolicy=false.
func TestAdoptedNamespaceDefaultsToEnforcement(t *testing.T) {
	cases := []struct {
		name           string
		adopt          bool
		enforceSec     *bool
		existingLabels map[string]string
		wantEnforce    bool
		wantWebhook    bool
		wantPSA        map[string]string
	}{
		{
			name:        "adopted bare namespace gets enforcement and the platform PSA baseline",
			adopt:       true,
			wantEnforce: true,
			wantWebhook: true,
			wantPSA: map[string]string{
				psaLabelPrefix + "enforce": platform.PodSecurityBaseline,
				psaLabelPrefix + "audit":   platform.PodSecurityBaseline,
				psaLabelPrefix + "warn":    platform.PodSecurityBaseline,
			},
		},
		{
			name:  "adopted namespace that declares enforce and warn keeps them and only gets the missing audit level",
			adopt: true,
			existingLabels: map[string]string{
				psaLabelPrefix + "enforce": platform.PodSecurityPrivileged,
				psaLabelPrefix + "warn":    platform.PodSecurityRestricted,
			},
			wantEnforce: true,
			wantWebhook: true,
			wantPSA: map[string]string{
				psaLabelPrefix + "enforce": platform.PodSecurityPrivileged,
				psaLabelPrefix + "warn":    platform.PodSecurityRestricted,
				psaLabelPrefix + "audit":   platform.PodSecurityBaseline,
			},
		},
		{
			name:  "adopted namespace declaring only an advisory level still gets an enforce level",
			adopt: true,
			existingLabels: map[string]string{
				psaLabelPrefix + "audit": platform.PodSecurityPrivileged,
			},
			wantEnforce: true,
			wantWebhook: true,
			wantPSA: map[string]string{
				psaLabelPrefix + "audit":   platform.PodSecurityPrivileged,
				psaLabelPrefix + "enforce": platform.PodSecurityBaseline,
				psaLabelPrefix + "warn":    platform.PodSecurityBaseline,
			},
		},
		{
			name:  "an unrelated key under the PSA prefix is neither a declaration nor overwritten",
			adopt: true,
			existingLabels: map[string]string{
				psaLabelPrefix + "revision": "3",
			},
			wantEnforce: true,
			wantWebhook: true,
			wantPSA: map[string]string{
				psaLabelPrefix + "enforce": platform.PodSecurityBaseline,
				psaLabelPrefix + "audit":   platform.PodSecurityBaseline,
				psaLabelPrefix + "warn":    platform.PodSecurityBaseline,
			},
		},
		{
			name:        "explicit opt-out keeps a brownfield namespace relaxed and its PSA labels untouched",
			adopt:       true,
			enforceSec:  new(false),
			wantEnforce: false,
			wantWebhook: false,
			wantPSA:     map[string]string{},
		},
		{
			name:        "managed namespace keeps its baseline projection",
			adopt:       false,
			wantEnforce: true,
			wantWebhook: true,
			wantPSA: map[string]string{
				psaLabelPrefix + "enforce": platform.PodSecurityBaseline,
				psaLabelPrefix + "audit":   platform.PodSecurityBaseline,
				psaLabelPrefix + "warn":    platform.PodSecurityBaseline,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const nsName = "team-adopt-f6"
			s := newWorkspaceTestScheme(t)
			ctx := context.Background()
			cfgCM := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
				Data:       map[string]string{platform.ConfigKey: ""},
			}
			preExisting := &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name:   nsName,
					Labels: map[string]string{"existing.example.com/environment": "legacy"},
				},
			}
			maps.Copy(preExisting.Labels, tc.existingLabels)
			ws := &v1.Workspace{
				ObjectMeta: metav1.ObjectMeta{Name: nsName, UID: types.UID("uid-adopt-f6"), Generation: 1},
				Spec: v1.WorkspaceSpec{
					Namespace:              nsName,
					AdoptExistingNamespace: tc.adopt,
					EnforceSecurityPolicy:  tc.enforceSec,
				},
			}
			objs := []client.Object{cfgCM, ws}
			if tc.adopt {
				objs = append(objs, preExisting)
			}
			cl := fake.NewClientBuilder().
				WithScheme(s).
				WithStatusSubresource(&v1.Workspace{}).
				WithObjects(objs...).
				WithInterceptorFuncs(newUpsertNetworkPolicyInterceptor()).
				Build()
			r := &WorkspaceReconciler{
				Client:    cl,
				APIReader: cl,
				Scheme:    s,
				Config:    &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace},
			}
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: nsName}}); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			ns := &corev1.Namespace{}
			if err := cl.Get(ctx, types.NamespacedName{Name: nsName}, ns); err != nil {
				t.Fatalf("get namespace: %v", err)
			}

			gotEnforce := ns.Labels[naming.LabelSecurityPolicy] == naming.SecurityPolicyEnforce
			if gotEnforce != tc.wantEnforce {
				t.Errorf("%s = %q, want enforce=%v; labels=%v",
					naming.LabelSecurityPolicy, ns.Labels[naming.LabelSecurityPolicy], tc.wantEnforce, ns.Labels)
			}
			gotWebhook := ns.Labels[naming.LabelWebhookMutate] == valueTrue
			if gotWebhook != tc.wantWebhook {
				t.Errorf("%s = %q, want %v; labels=%v",
					naming.LabelWebhookMutate, ns.Labels[naming.LabelWebhookMutate], tc.wantWebhook, ns.Labels)
			}
			gotPSA := psaLevelsOf(ns.Labels)
			if len(gotPSA) != len(tc.wantPSA) {
				t.Fatalf("PSA level labels = %v, want exactly %v; labels=%v", gotPSA, tc.wantPSA, ns.Labels)
			}
			for k, want := range tc.wantPSA {
				if gotPSA[k] != want {
					t.Errorf("PSA level label %s = %q, want %q; labels=%v", k, gotPSA[k], want, ns.Labels)
				}
			}
			if tc.adopt {
				for k, want := range tc.existingLabels {
					if ns.Labels[k] != want {
						t.Errorf("pre-existing label %s = %q, want %q (must not be rewritten)", k, ns.Labels[k], want)
					}
				}
				if got := ns.Labels["existing.example.com/environment"]; got != "legacy" {
					t.Errorf("unrelated pre-existing label = %q, want legacy", got)
				}
			}
		})
	}
}

// The escape hatch is not a one-way door: flipping spec.enforceSecurityPolicy back to false
// must release the labels the operator claimed via server-side apply (rather than leaving the
// namespace stuck at a level nobody maintains), and flipping it back to true must re-project
// them. The fake tracker implements the same field-ownership removal the API server does.
func TestAdoptedNamespaceOptOutReleasesProjectedLabels(t *testing.T) {
	const nsName = "team-adopt-f6-flip"
	ctx, r := newAdoptedWorkspaceFixture(t, nil, nil, nsName)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: nsName}}

	reconcile := func(generation int64, enforce *bool) *corev1.Namespace {
		t.Helper()
		cur := &v1.Workspace{}
		if err := r.Get(ctx, req.NamespacedName, cur); err != nil {
			t.Fatalf("get workspace: %v", err)
		}
		cur.Spec.EnforceSecurityPolicy = enforce
		// The API server bumps metadata.generation when the spec changes; the fake client does
		// not, and the namespace stage short-circuits on an unchanged generation.
		cur.Generation = generation
		if err := r.Update(ctx, cur); err != nil {
			t.Fatalf("update workspace: %v", err)
		}
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		ns := &corev1.Namespace{}
		if err := r.Get(ctx, types.NamespacedName{Name: nsName}, ns); err != nil {
			t.Fatalf("get namespace: %v", err)
		}
		return ns
	}

	for _, lvl := range psaLevelKeys {
		if ns := reconcile(1, nil); ns.Labels[psaLabelPrefix+lvl] != platform.PodSecurityBaseline {
			t.Fatalf("after adoption, %s = %q, want %q",
				psaLabelPrefix+lvl, ns.Labels[psaLabelPrefix+lvl], platform.PodSecurityBaseline)
		}
	}
	adopted := reconcile(2, nil)
	if adopted.Labels[naming.LabelSecurityPolicy] != naming.SecurityPolicyEnforce {
		t.Fatalf("%s = %q after adoption, want %q",
			naming.LabelSecurityPolicy, adopted.Labels[naming.LabelSecurityPolicy], naming.SecurityPolicyEnforce)
	}

	optedOut := reconcile(2, new(false))
	if got := optedOut.Labels[naming.LabelSecurityPolicy]; got != "" {
		t.Errorf("%s = %q after opt-out, want it released", naming.LabelSecurityPolicy, got)
	}
	if got := optedOut.Labels[naming.LabelWebhookMutate]; got != "" {
		t.Errorf("%s = %q after opt-out, want it released", naming.LabelWebhookMutate, got)
	}
	if got := psaLevelsOf(optedOut.Labels); len(got) != 0 {
		t.Errorf("PSA level labels = %v after opt-out, want none projected by the operator", got)
	}
	if got := optedOut.Labels["existing.example.com/environment"]; got != "legacy" {
		t.Errorf("unrelated pre-existing label = %q after opt-out, want legacy", got)
	}

	reenabled := reconcile(3, new(true))
	if got := psaLevelsOf(reenabled.Labels); got[psaLabelPrefix+"enforce"] != platform.PodSecurityBaseline || len(got) != len(psaLevelKeys) {
		t.Errorf("PSA level labels = %v after re-enabling, want the full %q baseline", got, platform.PodSecurityBaseline)
	}
	if got := reenabled.Labels[naming.LabelSecurityPolicy]; got != naming.SecurityPolicyEnforce {
		t.Errorf("%s = %q after re-enabling, want %q", naming.LabelSecurityPolicy, got, naming.SecurityPolicyEnforce)
	}
}
