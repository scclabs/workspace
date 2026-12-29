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

package chart_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/scclabs/workspace/pkg/platform"
)

func writeTempValuesFile(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "values.yaml")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatalf("write temp values file: %v", err)
	}
	return p
}

func decodeClusterRole(t *testing.T, u *unstructured.Unstructured) *rbacv1.ClusterRole {
	t.Helper()
	var cr rbacv1.ClusterRole
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &cr); err != nil {
		t.Fatalf("decode ClusterRole %s: %v", u.GetName(), err)
	}
	return &cr
}

func TestExtraAggregatedRoles_HappyPathAndInheritance(t *testing.T) {
	valuesPath := writeTempValuesFile(t, `
rbac:
  externalAccessRoles:
    enabled: true
  extraAggregatedRoles:
    - name: spark
      adminRules:
        - apiGroups: ["sparkoperator.k8s.io"]
          resources: ["sparkapplications", "scheduledsparkapplications"]
          verbs: ["get", "list", "watch", "create", "update", "patch", "delete", "deletecollection"]
      editRules:
        - apiGroups: ["sparkoperator.k8s.io"]
          resources: ["sparkapplications"]
          verbs: ["get", "list", "watch", "create", "update", "patch", "delete", "deletecollection"]
        - apiGroups: ["sparkoperator.k8s.io"]
          resources: ["sparkapplications/status"]
          verbs: ["get"]
      viewRules:
        - apiGroups: ["sparkoperator.k8s.io"]
          resources: ["sparkapplications", "sparkapplications/status"]
          verbs: ["get", "list", "watch"]
      catalogRules:
        - apiGroups: ["sparkoperator.k8s.io"]
          resources: ["clustersparktemplates"]
          verbs: ["get", "list", "watch"]
    - name: argo-optout
      editRules:
        - apiGroups: ["argoproj.io"]
          resources: ["workflows"]
          verbs: ["get", "list", "watch", "create", "delete"]
      viewRules:
        - apiGroups: ["argoproj.io"]
          resources: ["workflows"]
          verbs: ["get", "list", "watch"]
      runnerRules: []
      agentViewRules: []
    - name: catalog-ws-readonly
      catalogRules:
        - apiGroups: ["workspace.scclabs.dev"]
          resources: ["instancetypes"]
          verbs: ["get", "list", "watch"]
`)

	objs, _ := renderChart(t, "workspace-system", "--set", "crd.enabled=false", "-f", valuesPath)
	assertUniqueResources(t, objs)

	// 1. spark renders admin, edit, view, agent-view (inherited from viewRules),
	//    runner (inherited from editRules with deletecollection stripped), and catalog.
	wantLabels := map[string]string{
		"testrel-workspace-extra-spark-admin":      "workspace.scclabs.dev/aggregate-to-admin",
		"testrel-workspace-extra-spark-edit":       "workspace.scclabs.dev/aggregate-to-edit",
		"testrel-workspace-extra-spark-view":       "workspace.scclabs.dev/aggregate-to-view",
		"testrel-workspace-extra-spark-agent-view": "workspace.scclabs.dev/aggregate-to-agent-runner",
		"testrel-workspace-extra-spark-runner":     "workspace.scclabs.dev/aggregate-to-external-runner",
		"testrel-workspace-extra-spark-catalog":    "workspace.scclabs.dev/aggregate-to-catalog-viewer",
	}
	for roleName, aggLabel := range wantLabels {
		u := findObject(objs, "ClusterRole", "", roleName)
		if u == nil {
			t.Fatalf("expected ClusterRole %s to be rendered", roleName)
		}
		cr := decodeClusterRole(t, u)
		if cr.Labels[aggLabel] != "true" {
			t.Errorf("ClusterRole %s missing aggregation label %s=true, labels=%v", roleName, aggLabel, cr.Labels)
		}
		if len(cr.Rules) == 0 {
			t.Errorf("ClusterRole %s has empty rules", roleName)
		}
		if roleName == "testrel-workspace-extra-spark-runner" {
			for _, r := range cr.Rules {
				if slices.Contains(r.Verbs, "deletecollection") {
					t.Errorf("inherited runner ClusterRole %s must strip deletecollection, got verbs=%v", roleName, r.Verbs)
				}
			}
		}
	}

	// 2. argo-optout explicitly opted out of runnerRules and agentViewRules.
	if findObject(objs, "ClusterRole", "", "testrel-workspace-extra-argo-optout-edit") == nil {
		t.Fatal("expected ClusterRole testrel-workspace-extra-argo-optout-edit")
	}
	if findObject(objs, "ClusterRole", "", "testrel-workspace-extra-argo-optout-view") == nil {
		t.Fatal("expected ClusterRole testrel-workspace-extra-argo-optout-view")
	}
	if findObject(objs, "ClusterRole", "", "testrel-workspace-extra-argo-optout-runner") != nil {
		t.Error("expected runnerRules: [] to suppress runner ClusterRole")
	}
	if findObject(objs, "ClusterRole", "", "testrel-workspace-extra-argo-optout-agent-view") != nil {
		t.Error("expected agentViewRules: [] to suppress agent-view ClusterRole")
	}

	// 3. Read-only workspace.scclabs.dev rule in catalogRules is allowed.
	if findObject(objs, "ClusterRole", "", "testrel-workspace-extra-catalog-ws-readonly-catalog") == nil {
		t.Fatal("expected read-only catalogRules on workspace.scclabs.dev to succeed")
	}

	// 4. When externalAccessRoles.enabled=false, runner and catalog roles are omitted.
	noExtObjs, _ := renderChart(t, "workspace-system",
		"--set", "crd.enabled=false",
		"-f", valuesPath,
		"--set", "rbac.externalAccessRoles.enabled=false",
	)
	if findObject(noExtObjs, "ClusterRole", "", "testrel-workspace-extra-spark-runner") != nil {
		t.Error("runner ClusterRole must not render when rbac.externalAccessRoles.enabled=false")
	}
	if findObject(noExtObjs, "ClusterRole", "", "testrel-workspace-extra-spark-catalog") != nil {
		t.Error("catalog ClusterRole must not render when rbac.externalAccessRoles.enabled=false")
	}
	if findObject(noExtObjs, "ClusterRole", "", "testrel-workspace-extra-spark-edit") == nil {
		t.Error("edit ClusterRole must still render when rbac.externalAccessRoles.enabled=false")
	}
}

func TestExtraAggregatedRoles_SecurityGuardrailsFailRender(t *testing.T) {
	cases := []struct {
		name       string
		valuesYAML string
		wantErr    string
	}{
		{
			name: "invalid-dns-name",
			valuesYAML: `
rbac:
  extraAggregatedRoles:
    - name: "Bad_Name!"
      viewRules:
        - apiGroups: ["example.io"]
          resources: ["foos"]
          verbs: ["get"]
`,
			wantErr: "DNS-1123",
		},
		{
			name: "duplicate-name",
			valuesYAML: `
rbac:
  extraAggregatedRoles:
    - name: dup
      viewRules:
        - apiGroups: ["example.io"]
          resources: ["foos"]
          verbs: ["get"]
    - name: dup
      viewRules:
        - apiGroups: ["example.io"]
          resources: ["bars"]
          verbs: ["get"]
`,
			wantErr: "duplicated",
		},
		{
			name: "empty-rules",
			valuesYAML: `
rbac:
  extraAggregatedRoles:
    - name: empty-entry
`,
			wantErr: "at least one non-empty rule list",
		},
		{
			name: "wildcard-apiGroup",
			valuesYAML: `
rbac:
  extraAggregatedRoles:
    - name: wild-group
      viewRules:
        - apiGroups: ["*"]
          resources: ["foos"]
          verbs: ["get"]
`,
			wantErr: "wildcards",
		},
		{
			name: "wildcard-resource",
			valuesYAML: `
rbac:
  extraAggregatedRoles:
    - name: wild-res
      viewRules:
        - apiGroups: ["example.io"]
          resources: ["*"]
          verbs: ["get"]
`,
			wantErr: "wildcards",
		},
		{
			name: "wildcard-verb",
			valuesYAML: `
rbac:
  extraAggregatedRoles:
    - name: wild-verb
      editRules:
        - apiGroups: ["example.io"]
          resources: ["foos"]
          verbs: ["*"]
`,
			wantErr: "not an allowed tenant RBAC verb",
		},
		{
			name: "nonResourceURLs-forbidden",
			valuesYAML: `
rbac:
  extraAggregatedRoles:
    - name: non-res
      viewRules:
        - apiGroups: ["example.io"]
          resources: ["foos"]
          nonResourceURLs: ["/metrics"]
          verbs: ["get"]
`,
			wantErr: "nonResourceURLs",
		},
		{
			name: "forbidden-rbac-group",
			valuesYAML: `
rbac:
  extraAggregatedRoles:
    - name: esc-rbac
      editRules:
        - apiGroups: ["rbac.authorization.k8s.io"]
          resources: ["roles"]
          verbs: ["get", "create"]
`,
			wantErr: "forbidden in tenant aggregated roles",
		},
		{
			name: "forbidden-cilium-group",
			valuesYAML: `
rbac:
  extraAggregatedRoles:
    - name: esc-cilium
      viewRules:
        - apiGroups: ["cilium.io"]
          resources: ["ciliumnetworkpolicies"]
          verbs: ["get"]
`,
			wantErr: "forbidden in tenant aggregated roles",
		},
		{
			name: "forbidden-workspace-write",
			valuesYAML: `
rbac:
  extraAggregatedRoles:
    - name: esc-ws
      editRules:
        - apiGroups: ["workspace.scclabs.dev"]
          resources: ["workspaces"]
          verbs: ["get", "update"]
`,
			wantErr: "workspace.scclabs.dev",
		},
		{
			name: "forbidden-core-secrets",
			valuesYAML: `
rbac:
  extraAggregatedRoles:
    - name: esc-secrets
      viewRules:
        - apiGroups: [""]
          resources: ["secrets"]
          verbs: ["get", "list"]
`,
			wantErr: "forbidden in tenant aggregated roles",
		},
		{
			name: "forbidden-core-serviceaccounts-token",
			valuesYAML: `
rbac:
  extraAggregatedRoles:
    - name: esc-sa-token
      editRules:
        - apiGroups: [""]
          resources: ["serviceaccounts/token"]
          verbs: ["create"]
`,
			wantErr: "forbidden in tenant aggregated roles",
		},
		{
			name: "forbidden-core-pods-exec",
			valuesYAML: `
rbac:
  extraAggregatedRoles:
    - name: esc-exec
      editRules:
        - apiGroups: [""]
          resources: ["pods/exec"]
          verbs: ["create"]
`,
			wantErr: "forbidden in tenant aggregated roles",
		},
		{
			name: "forbidden-networkpolicies",
			valuesYAML: `
rbac:
  extraAggregatedRoles:
    - name: esc-netpol
      editRules:
        - apiGroups: ["networking.k8s.io"]
          resources: ["networkpolicies"]
          verbs: ["create"]
`,
			wantErr: "forbidden in tenant aggregated roles",
		},
		{
			name: "forbidden-kueue-write",
			valuesYAML: `
rbac:
  extraAggregatedRoles:
    - name: esc-kueue
      editRules:
        - apiGroups: ["kueue.x-k8s.io"]
          resources: ["workloads"]
          verbs: ["get", "patch"]
`,
			wantErr: "read-only verbs",
		},
		{
			name: "forbidden-write-in-viewRules",
			valuesYAML: `
rbac:
  extraAggregatedRoles:
    - name: bad-view
      viewRules:
        - apiGroups: ["example.io"]
          resources: ["foos"]
          verbs: ["get", "delete"]
`,
			wantErr: "read-only verbs",
		},
		{
			name: "forbidden-write-in-agentViewRules",
			valuesYAML: `
rbac:
  extraAggregatedRoles:
    - name: bad-agent
      agentViewRules:
        - apiGroups: ["example.io"]
          resources: ["foos"]
          verbs: ["create"]
`,
			wantErr: "read-only verbs",
		},
		{
			name: "forbidden-deletecollection-in-explicit-runnerRules",
			valuesYAML: `
rbac:
  extraAggregatedRoles:
    - name: bad-runner
      runnerRules:
        - apiGroups: ["example.io"]
          resources: ["foos"]
          verbs: ["get", "deletecollection"]
`,
			wantErr: "deletecollection",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := writeTempValuesFile(t, tc.valuesYAML)
			errOut := renderChartExpectFail(t, "workspace-system", "--set", "crd.enabled=false", "-f", p)
			if !strings.Contains(errOut, tc.wantErr) {
				t.Errorf("expected render failure containing %q, got:\n%s", tc.wantErr, errOut)
			}
		})
	}
}

func TestValuesAdmissionPrimitives_RenderAndConfigMapSync(t *testing.T) {
	valuesPath := writeTempValuesFile(t, `
admissionPolicy:
  extraTrustedControllerNamespaces:
    - spark-operator
    - argo-workflows
  protectedPVCSuffixes:
    - "-rootdisk"
    - "-docker"
    - "-snapshot"
  protectedPodAnnotationPrefixes:
    - "custom-nri.example.io/"
  controllerOwnedMetadataPrefixes:
    - prefix: "serving.example.io/"
      controllerNamespaces:
        - serving-system
`)

	objs, _ := renderChart(t, "workspace-system", "--set", "crd.enabled=false", "-f", valuesPath)
	assertUniqueResources(t, objs)

	// 1. workspace-platform ConfigMap parses strictly and mirrors all declarative primitives.
	cm := findObject(objs, "ConfigMap", "workspace-system", platform.ConfigMapName)
	if cm == nil {
		t.Fatalf("expected ConfigMap/%s", platform.ConfigMapName)
	}
	rawCfg, found, err := unstructured.NestedString(cm.Object, "data", platform.ConfigKey)
	if err != nil || !found {
		t.Fatalf("missing config.yaml in workspace-platform: found=%v err=%v", found, err)
	}
	cfg, err := platform.ParseStrict([]byte(rawCfg))
	if err != nil {
		t.Fatalf("workspace-platform failed ParseStrict: %v\n%s", err, rawCfg)
	}
	for _, ns := range []string{"kube-system", "kueue-system", "spark-operator", "argo-workflows", "serving-system"} {
		if !slices.Contains(cfg.Security.TrustedControllerNamespaces, ns) {
			t.Errorf("expected %q in security.trustedControllerNamespaces, got %v", ns, cfg.Security.TrustedControllerNamespaces)
		}
	}
	for _, suf := range []string{"-rootdisk", "-docker", "-snapshot"} {
		if !slices.Contains(cfg.Security.ProtectedPVCSuffixes, suf) {
			t.Errorf("expected %q in security.protectedPVCSuffixes, got %v", suf, cfg.Security.ProtectedPVCSuffixes)
		}
	}
	if !slices.Contains(cfg.Security.ProtectedPodAnnotationPrefixes, "custom-nri.example.io/") {
		t.Errorf("expected custom-nri.example.io/ in security.protectedPodAnnotationPrefixes, got %v", cfg.Security.ProtectedPodAnnotationPrefixes)
	}
	if len(cfg.Security.ControllerOwnedMetadataPrefixes) != 1 ||
		cfg.Security.ControllerOwnedMetadataPrefixes[0].Prefix != "serving.example.io/" {
		t.Errorf("unexpected security.controllerOwnedMetadataPrefixes: %+v", cfg.Security.ControllerOwnedMetadataPrefixes)
	}

	// 2. hardening-policy activates even with overlayNRI=false and devbox=false when protectedPodAnnotationPrefixes is set.
	for _, vapName := range []string{"testrel-workspace-pod-hardening-policy", "testrel-workspace-workload-hardening-policy"} {
		vap := findObject(objs, "ValidatingAdmissionPolicy", "", vapName)
		if vap == nil {
			t.Fatalf("expected %s to render when protectedPodAnnotationPrefixes is non-empty", vapName)
		}
		raw, _ := vap.MarshalJSON()
		if !strings.Contains(string(raw), "custom-nri.example.io/") {
			t.Errorf("expected %s to reference custom-nri.example.io/", vapName)
		}
	}

	// 3. tenant-policy, secret-policy, agent-guard-policy, and job-helper-policy reference -snapshot and serving.example.io/.
	for _, vapName := range []string{
		"testrel-workspace-tenant-policy",
		"testrel-workspace-secret-policy",
		"testrel-workspace-agent-guard-policy",
		"testrel-workspace-job-helper-policy",
	} {
		vap := findObject(objs, "ValidatingAdmissionPolicy", "", vapName)
		if vap == nil {
			t.Fatalf("expected %s", vapName)
		}
		raw, _ := vap.MarshalJSON()
		if !strings.Contains(string(raw), "-snapshot") {
			t.Errorf("expected %s to include custom PVC suffix -snapshot", vapName)
		}
		if (vapName == "testrel-workspace-tenant-policy" || vapName == "testrel-workspace-job-helper-policy") &&
			(!strings.Contains(string(raw), "serving.example.io/") || !strings.Contains(string(raw), "serving-system")) {
			t.Errorf("expected %s to include serving.example.io/ and serving-system", vapName)
		}
	}

	// 4. Explicit protectedPVCSuffixes: [] removes PVC suffix guards when devbox=false and syncs [] to ConfigMap.
	emptyPVCPath := writeTempValuesFile(t, `
admissionPolicy:
  protectedPVCSuffixes: []
`)
	emptyObjs, _ := renderChart(t, "workspace-system", "--set", "crd.enabled=false", "-f", emptyPVCPath)
	emptyCM := findObject(emptyObjs, "ConfigMap", "workspace-system", platform.ConfigMapName)
	emptyRawCfg, _, _ := unstructured.NestedString(emptyCM.Object, "data", platform.ConfigKey)
	emptyCfg, err := platform.ParseStrict([]byte(emptyRawCfg))
	if err != nil {
		t.Fatalf("empty protectedPVCSuffixes ConfigMap failed ParseStrict: %v\n%s", err, emptyRawCfg)
	}
	if eff := emptyCfg.Security.EffectiveProtectedPVCSuffixes(false); len(eff) != 0 {
		t.Errorf("expected empty effective protectedPVCSuffixes when explicitly set to [], got %v", eff)
	}
	tenantVAP := findObject(emptyObjs, "ValidatingAdmissionPolicy", "", "testrel-workspace-tenant-policy")
	tenantRaw, _ := tenantVAP.MarshalJSON()
	if strings.Contains(string(tenantRaw), "-rootdisk") {
		t.Error("expected tenant-policy to omit -rootdisk check when protectedPVCSuffixes: [] and devbox=false")
	}

	// 5. Negative render validations for new admissionPolicy fields.
	badCases := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name:    "extraTrustedControllerNamespaces-identity-ns",
			yaml:    "admissionPolicy:\n  extraTrustedControllerNamespaces: [workspace-accounts]\n",
			wantErr: "identity namespace",
		},
		{
			name:    "protectedPVCSuffixes-too-short",
			yaml:    "admissionPolicy:\n  protectedPVCSuffixes: [\"-\"]\n",
			wantErr: "at least 2 characters",
		},
		{
			name:    "protectedPodAnnotationPrefixes-missing-slash",
			yaml:    "admissionPolicy:\n  protectedPodAnnotationPrefixes: [\"custom.example.io\"]\n",
			wantErr: "ending in '/'",
		},
		{
			name:    "protectedPodAnnotationPrefixes-k8s-core",
			yaml:    "admissionPolicy:\n  protectedPodAnnotationPrefixes: [\"kubernetes.io/\"]\n",
			wantErr: "reserved Kubernetes core prefixes",
		},
		{
			name:    "controllerOwnedMetadataPrefixes-reserved-workspace",
			yaml:    "admissionPolicy:\n  controllerOwnedMetadataPrefixes:\n    - prefix: \"workspace.scclabs.dev/\"\n      controllerNamespaces: [\"foo-system\"]\n",
			wantErr: "reserved platform",
		},
		{
			name:    "controllerOwnedMetadataPrefixes-empty-namespaces",
			yaml:    "admissionPolicy:\n  controllerOwnedMetadataPrefixes:\n    - prefix: \"serving.example.io/\"\n      controllerNamespaces: []\n",
			wantErr: "non-empty list",
		},
	}
	for _, bc := range badCases {
		t.Run(bc.name, func(t *testing.T) {
			bp := writeTempValuesFile(t, bc.yaml)
			errOut := renderChartExpectFail(t, "workspace-system", "--set", "crd.enabled=false", "-f", bp)
			if !strings.Contains(errOut, bc.wantErr) {
				t.Errorf("expected failure containing %q, got:\n%s", bc.wantErr, errOut)
			}
		})
	}
}
