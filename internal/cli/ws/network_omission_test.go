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

package ws

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// legacyOmitSpecCM restores the pre-fix behaviour for Workspaces that omit spec.network.
func legacyOmitSpecCM() *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data:       map[string]string{platform.ConfigKey: "network:\n  omitSpecPolicy: disabled\n"},
	}
}

// TestAuditIsolationForOmittedNetworkSpec pins the compliance ledger to the platform-default
// isolation: a Workspace without spec.network is reported as Isolated, and only
// network.omitSpecPolicy=disabled restores the legacy "omitted means no NetworkPolicy" reading.
func TestAuditIsolationForOmittedNetworkSpec(t *testing.T) {
	ctx := context.Background()
	omittedWS := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "omitted-net"},
		Status:     v1.WorkspaceStatus{Namespace: "omitted-net", LocalQueue: "ondemand"},
	}

	tests := []struct {
		name       string
		kubeObjs   []runtime.Object
		wantIso    string
		wantEgress string
	}{
		{
			name:       "default policy audits omitted spec as isolated",
			wantIso:    "Isolated",
			wantEgress: string(v1.EgressModeAllowAll),
		},
		{
			name:       "disabled policy keeps the legacy omitted reading",
			kubeObjs:   []runtime.Object{legacyOmitSpecCM()},
			wantIso:    "Shared",
			wantEgress: string(v1.EgressModeAllowAll),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			svc, _ := newEnhancementService(t, tc.kubeObjs, []runtime.Object{omittedWS}, nil)
			report, err := svc.ComputeAudit(ctx)
			if err != nil {
				t.Fatalf("ComputeAudit: %v", err)
			}
			if len(report.Rows) != 1 {
				t.Fatalf("rows = %d, want 1: %+v", len(report.Rows), report.Rows)
			}
			row := report.Rows[0]
			if row.Isolation != tc.wantIso {
				t.Fatalf("isolation = %q, want %q (row %+v)", row.Isolation, tc.wantIso, row)
			}
			if row.EgressMode != tc.wantEgress {
				t.Fatalf("egressMode = %q, want %q (row %+v)", row.EgressMode, tc.wantEgress, row)
			}
		})
	}
}

// TestAuditIsolationHonoursExplicitOptOut keeps an explicit isolateCrossWorkspace=false reported
// as Shared: the platform default only applies to an omitted spec.network.
func TestAuditIsolationHonoursExplicitOptOut(t *testing.T) {
	off := false
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "shared-net"},
		Spec: v1.WorkspaceSpec{
			Network: &v1.WorkspaceNetworkSpec{IsolateCrossWorkspace: &off},
		},
		Status: v1.WorkspaceStatus{Namespace: "shared-net"},
	}
	svc, _ := newEnhancementService(t, nil, []runtime.Object{ws}, nil)
	report, err := svc.ComputeAudit(context.Background())
	if err != nil {
		t.Fatalf("ComputeAudit: %v", err)
	}
	if len(report.Rows) != 1 {
		t.Fatalf("rows = %d, want 1: %+v", len(report.Rows), report.Rows)
	}
	if row := report.Rows[0]; row.Isolation != "Shared" {
		t.Fatalf("isolation = %q, want Shared (row %+v)", row.Isolation, row)
	}
}

// TestDoctorNetworkIsolationLabelForOmittedNetworkSpec keeps `ws doctor` consistent with the
// controller: a Workspace that omits spec.network must carry the network-isolated label.
func TestDoctorNetworkIsolationLabelForOmittedNetworkSpec(t *testing.T) {
	ctx := context.Background()
	const (
		wsName = "omitted-net"
		queue  = "ondemand"
	)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: wsName,
			Labels: map[string]string{
				naming.LabelWorkspace:          wsName,
				naming.LabelSecurityPolicy:     naming.SecurityPolicyEnforce,
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
				naming.LabelWebhookMutate:      valueTrue,
				naming.LabelKueueManaged:       valueTrue,
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: wsName},
		Status: v1.WorkspaceStatus{
			Phase:      phaseRunning,
			Namespace:  wsName,
			LocalQueue: queue,
			Queues:     []v1.QueueStatus{{Name: queue, ClusterQueue: wsName + "-" + queue, State: "Open"}},
			Conditions: []metav1.Condition{
				{Type: v1.ConditionReady, Status: metav1.ConditionTrue, Reason: phaseReady},
			},
		},
	}
	localQueue := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": kueue.GroupVersion.String(),
			"kind":       "LocalQueue",
			"metadata":   map[string]any{"name": queue, "namespace": wsName},
		},
	}
	clusterQueue := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": kueue.GroupVersion.String(),
			"kind":       "ClusterQueue",
			"metadata":   map[string]any{"name": wsName + "-" + queue},
		},
	}

	tests := []struct {
		name     string
		kubeObjs []runtime.Object
		wantWarn bool
	}{
		{name: "default policy expects the isolated label", wantWarn: true},
		{name: "disabled policy does not expect it", kubeObjs: []runtime.Object{legacyOmitSpecCM()}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			kubeObjs := append([]runtime.Object{ns}, tc.kubeObjs...)
			svc, _, _, _, out, _ := newFullTestService(t, kubeObjs,
				[]runtime.Object{ws, localQueue, clusterQueue})
			// A non-zero exit is expected in both cases: the missing network-isolated label
			// itself makes the target doctor unhealthy.
			_ = svc.Doctor(ctx, DoctorOptions{Workspace: wsName})
			got := out.String()
			const want = "[WARN] governance-labels:network-isolated"
			if tc.wantWarn && !strings.Contains(got, want) {
				t.Fatalf("doctor output missing network-isolated warning:\n%s", got)
			}
			if !tc.wantWarn && strings.Contains(got, want) {
				t.Fatalf("doctor output should not warn about network-isolated:\n%s", got)
			}
		})
	}
}
