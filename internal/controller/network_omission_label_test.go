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
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// imdsDenyShape inspects the egress rules of np for the cloud metadata endpoint and reports whether
// it is denied via IPBlock.Except on a deny-everything peer (inExcept) and whether it is instead
// projected as a reachable allow peer (allowPeer). Asserting only that the CIDR string appears
// somewhere would also pass for a regression that turns the deny into an allow.
func imdsDenyShape(np *networkingv1.NetworkPolicy) (inExcept, allowPeer bool) {
	const (
		imds     = "169.254.169.254/32"
		denyAll4 = "0.0.0.0/0"
	)
	for _, rule := range np.Spec.Egress {
		for _, peer := range rule.To {
			if peer.IPBlock == nil {
				continue
			}
			if peer.IPBlock.CIDR == imds {
				allowPeer = true
			}
			if peer.IPBlock.CIDR != denyAll4 {
				continue
			}
			for _, except := range peer.IPBlock.Except {
				if except == imds {
					inExcept = true
				}
			}
		}
	}
	return inExcept, allowPeer
}

// F2: the network-isolated label is a claim about what this operator enforces. An omitted
// spec.network is projected as the platform default isolation only while the network stage is
// actually running, so neither the legacy network.omitSpecPolicy=disabled behaviour nor
// --controllers=... without "network" may leave the namespace labelled isolated.
func TestNetworkOmissionIsolationLabel(t *testing.T) {
	cases := []struct {
		name            string
		configData      string
		networkDisabled bool
		spec            *v1.WorkspaceNetworkSpec
		wantLabel       bool
		wantPolicy      bool
	}{
		{
			name:       "omitted spec projects platform default isolation",
			configData: "",
			wantLabel:  true,
			wantPolicy: true,
		},
		{
			name:       "omitted spec with legacy omitSpecPolicy=disabled projects nothing",
			configData: "network:\n  omitSpecPolicy: disabled\n",
			wantLabel:  false,
			wantPolicy: false,
		},
		{
			name:            "omitted spec with the network stage disabled must not claim isolation",
			configData:      "",
			networkDisabled: true,
			wantLabel:       false,
			wantPolicy:      false,
		},
		{
			// Historical behaviour kept as-is: an explicit spec.network carries the label even
			// with the network stage off. Only the omission semantics changed here.
			name:            "explicit spec keeps the label with the network stage disabled",
			configData:      "",
			networkDisabled: true,
			spec:            &v1.WorkspaceNetworkSpec{},
			wantLabel:       true,
			wantPolicy:      false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newWorkspaceTestScheme(t)
			ctx := context.Background()
			cfgCM := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
				Data:       map[string]string{platform.ConfigKey: tc.configData},
			}
			ws := &v1.Workspace{
				ObjectMeta: metav1.ObjectMeta{Name: "team-netskip", UID: types.UID("uid-netskip"), Generation: 1},
				Spec:       v1.WorkspaceSpec{Network: tc.spec},
			}
			cl := fake.NewClientBuilder().
				WithScheme(s).
				WithStatusSubresource(&v1.Workspace{}).
				WithObjects(cfgCM, ws).
				WithInterceptorFuncs(newUpsertNetworkPolicyInterceptor()).
				Build()
			r := &WorkspaceReconciler{
				Client:          cl,
				APIReader:       cl,
				Scheme:          s,
				Config:          &platformloader.Loader{Reader: cl, Namespace: platform.DefaultNamespace},
				NetworkDisabled: tc.networkDisabled,
			}
			req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "team-netskip"}}
			if _, err := r.Reconcile(ctx, req); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			ns := &corev1.Namespace{}
			if err := cl.Get(ctx, types.NamespacedName{Name: "team-netskip"}, ns); err != nil {
				t.Fatalf("get namespace: %v", err)
			}
			gotLabel := ns.Labels[naming.LabelNetworkIsolated] == valueTrue
			if gotLabel != tc.wantLabel {
				t.Fatalf("%s label = %v (%q), want %v; labels=%v",
					naming.LabelNetworkIsolated, gotLabel, ns.Labels[naming.LabelNetworkIsolated], tc.wantLabel, ns.Labels)
			}
			err := cl.Get(ctx, types.NamespacedName{Namespace: "team-netskip", Name: naming.NamespaceNetworkPolicyName},
				&networkingv1.NetworkPolicy{})
			gotPolicy := err == nil
			if !gotPolicy && !apierrors.IsNotFound(err) {
				t.Fatalf("get NetworkPolicy: %v", err)
			}
			if gotPolicy != tc.wantPolicy {
				t.Fatalf("NetworkPolicy present = %v, want %v (err=%v)", gotPolicy, tc.wantPolicy, err)
			}
		})
	}
}
