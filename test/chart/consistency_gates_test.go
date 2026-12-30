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
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/version"
	plugincel "k8s.io/apiserver/pkg/admission/plugin/cel"
	"k8s.io/apiserver/pkg/admission/plugin/policy/validating"
	"k8s.io/apiserver/pkg/admission/plugin/webhook/matchconditions"
	"k8s.io/apiserver/pkg/cel/environment"

	"github.com/scclabs/workspace/pkg/platform"
)

// TestConsistencyDocsAndChartPlatformConfigParseStrict implements Gate 11:
//  1. Extracts the complete `workspace-platform` YAML example from docs/deployment.md
//     and validates it with platform.ParseStrict (blocking doc-vs-schema drift).
//  2. Renders configmap-platform.yaml across multiple Helm profiles (default,
//     ecosystem preset, juicefsMask + custom csiConfigMasks, gatewayAPI, custom
//     gpu.vendorRules) and validates every rendered config.yaml with platform.ParseStrict.
func TestConsistencyDocsAndChartPlatformConfigParseStrict(t *testing.T) {
	t.Run("docs-deployment-platform-yaml-parse-strict", func(t *testing.T) {
		docPath := filepath.Join("..", "..", "docs", "deployment.md")
		raw, err := os.ReadFile(docPath)
		if err != nil {
			t.Fatalf("read %s: %v", docPath, err)
		}
		yamlBlock := extractPlatformYAMLBlock(string(raw))
		if yamlBlock == "" {
			t.Fatalf("could not locate workspace-platform yaml block in %s", docPath)
		}
		cfg, err := platform.ParseStrict([]byte(yamlBlock))
		if err != nil {
			t.Fatalf("docs/deployment.md workspace-platform YAML failed platform.ParseStrict: %v\n%s", err, yamlBlock)
		}
		if cfg.Network.EffectiveEngine() != platform.NetworkEngineAuto {
			t.Errorf("docs/deployment.md network.engine = %q, want auto", cfg.Network.EffectiveEngine())
		}
	})

	presetPath := filepath.Join("..", "..", "charts", "workspace", "presets", "scclabs-ecosystem-values.yaml")
	cases := []struct {
		name string
		args []string
		post func(t *testing.T, cfg *platform.Config)
	}{
		{
			name: "default",
			args: []string{"--set", "crd.enabled=false"},
		},
		{
			name: "ecosystem-preset-auto-sync",
			args: []string{
				"-f", presetPath,
				"--set", "crd.enabled=false",
				"--set", "webhook.enabled=true",
				"--set", "certManager.enabled=true",
			},
			post: func(t *testing.T, cfg *platform.Config) {
				for _, want := range []string{"workspace", "imgbuild", "observability", "devbox"} {
					if !slices.Contains(cfg.Security.ProtectedManagedBy, want) {
						t.Errorf("CON-10: expected protectedManagedBy to auto-sync %q, got %v", want, cfg.Security.ProtectedManagedBy)
					}
				}
				for _, want := range []string{"imgbuild-registry-pull", "observability-credentials"} {
					if !slices.Contains(cfg.Security.ReservedSecretNames, want) {
						t.Errorf("CON-10: expected reservedSecretNames to auto-sync %q, got %v", want, cfg.Security.ReservedSecretNames)
					}
				}
				if !slices.Contains(cfg.Security.ReservedSecretPrefixes, "devbox-commit-") {
					t.Errorf("CON-10: expected devbox-commit- in reservedSecretPrefixes, got %v", cfg.Security.ReservedSecretPrefixes)
				}
				if !slices.Contains(cfg.Security.ExemptNamespaceSuffixes, "-build") {
					t.Errorf("CON-10: expected -build in exemptNamespaceSuffixes, got %v", cfg.Security.ExemptNamespaceSuffixes)
				}
				if cfg.Integrations.Inference {
					t.Errorf("expected ecosystem preset to migrate inference off deprecated integrations.inference, got %+v", cfg.Integrations)
				}
				if !cfg.Gateway.AllowInferencePool {
					t.Errorf("expected ecosystem preset to set platform.config.gateway.allowInferencePool=true, got %+v", cfg.Gateway)
				}
				if !slices.Contains(cfg.Security.AgentViewHelperNamespaces, "inference-system") {
					t.Errorf("expected ecosystem preset to include inference-system in agentViewHelperNamespaces, got %v", cfg.Security.AgentViewHelperNamespaces)
				}
				for _, wantNS := range []string{"inference-system", "training-system"} {
					if !slices.Contains(cfg.Security.TrustedControllerNamespaces, wantNS) {
						t.Errorf("expected ecosystem preset to include %q in trustedControllerNamespaces, got %v", wantNS, cfg.Security.TrustedControllerNamespaces)
					}
				}
			},
		},
		{
			name: "juicefs-mask-plus-custom-csi-mask",
			args: []string{
				"--set", "crd.enabled=false",
				"--set", "integrations.juicefsMask.enabled=true",
				"--set", "platform.config.storage.csiConfigMasks[0].provisioner=csi.custom.io",
				"--set", "platform.config.storage.csiConfigMasks[0].storageClassPrefix=custom-csi-",
				"--set", "platform.config.storage.csiConfigMasks[0].configMapName=custom-mask-cm",
				"--set", "platform.config.storage.csiConfigMasks[0].mountSubPath=.secret",
				"--set", "platform.config.storage.csiConfigMasks[0].maskFileName=empty",
			},
			post: func(t *testing.T, cfg *platform.Config) {
				if len(cfg.Storage.CSIConfigMasks) < 2 {
					t.Fatalf("BUG-17: expected both custom and default JuiceFS csiConfigMasks, got %+v", cfg.Storage.CSIConfigMasks)
				}
				var sawCustom, sawJuiceFS bool
				for _, r := range cfg.Storage.CSIConfigMasks {
					if r.Provisioner == "csi.custom.io" && r.ConfigMapName == "custom-mask-cm" {
						sawCustom = true
					}
					if r.ConfigMapName == "workspace-jfs-mask" {
						sawJuiceFS = true
					}
				}
				if !sawCustom || !sawJuiceFS {
					t.Errorf("BUG-17: expected both custom-csi and workspace-jfs-mask rules, got %+v", cfg.Storage.CSIConfigMasks)
				}
			},
		},
		{
			name: "gateway-api-auto-protected-prefix",
			args: []string{
				"--set", "crd.enabled=false",
				"--set", "integrations.gatewayAPI.enabled=true",
				"--set", "platform.config.gateway.name=shared",
				"--set", "platform.config.gateway.namespace=gateway-system",
				"--set", "platform.config.ingress.domain=dev.example.com",
			},
			post: func(t *testing.T, cfg *platform.Config) {
				if !slices.Contains(cfg.Security.ProtectedMetadataPrefixes, "gateway.scclabs.dev/") {
					t.Errorf("CON-10: expected gateway.scclabs.dev/ auto-merged into protectedMetadataPrefixes, got %v", cfg.Security.ProtectedMetadataPrefixes)
				}
			},
		},
		{
			name: "custom-vendor-rules",
			args: []string{
				"--set", "crd.enabled=false",
				"--set", "platform.config.gpu.vendorRules[0].resourcePrefix=acme.io/xpu",
				"--set", "platform.config.gpu.vendorRules[0].runtimeClassName=acme-xpu",
				"--set", "platform.config.gpu.vendorRules[0].voidIsolationEnvs.ACME_VISIBLE_DEVICES=none",
				"--set", "platform.config.gpu.vendorRules[0].forbiddenEnvKeys[0]=ACME_VISIBLE_DEVICES",
			},
			post: func(t *testing.T, cfg *platform.Config) {
				if len(cfg.GPU.VendorRules) != 1 || cfg.GPU.VendorRules[0].ResourcePrefix != "acme.io/xpu" {
					t.Fatalf("expected parsed custom vendorRule, got %+v", cfg.GPU.VendorRules)
				}
			},
		},
		{
			name: "declarative-values-integrations",
			args: []string{
				"--set", "crd.enabled=false",
				"--set", "admissionPolicy.extraTrustedControllerNamespaces[0]=spark-operator",
				"--set", "admissionPolicy.protectedPVCSuffixes[0]=-rootdisk",
				"--set", "admissionPolicy.protectedPVCSuffixes[1]=-snapshot",
				"--set", "admissionPolicy.protectedPodAnnotationPrefixes[0]=custom-nri.example.io/",
				"--set", "admissionPolicy.controllerOwnedMetadataPrefixes[0].prefix=serving.example.io/",
				"--set", "admissionPolicy.controllerOwnedMetadataPrefixes[0].controllerNamespaces[0]=serving-system",
				"--set", "admissionPolicy.agentViewHelperNamespaces[0]=serving-system",
			},
			post: func(t *testing.T, cfg *platform.Config) {
				if !slices.Contains(cfg.Security.TrustedControllerNamespaces, "spark-operator") ||
					!slices.Contains(cfg.Security.TrustedControllerNamespaces, "serving-system") {
					t.Errorf("expected spark-operator and serving-system in trustedControllerNamespaces, got %v", cfg.Security.TrustedControllerNamespaces)
				}
				if !slices.Contains(cfg.Security.ProtectedPVCSuffixes, "-snapshot") {
					t.Errorf("expected -snapshot in protectedPVCSuffixes, got %v", cfg.Security.ProtectedPVCSuffixes)
				}
				if !slices.Contains(cfg.Security.ProtectedPodAnnotationPrefixes, "custom-nri.example.io/") {
					t.Errorf("expected custom-nri.example.io/ in protectedPodAnnotationPrefixes, got %v", cfg.Security.ProtectedPodAnnotationPrefixes)
				}
				if len(cfg.Security.ControllerOwnedMetadataPrefixes) != 1 || cfg.Security.ControllerOwnedMetadataPrefixes[0].Prefix != "serving.example.io/" {
					t.Errorf("unexpected controllerOwnedMetadataPrefixes: %+v", cfg.Security.ControllerOwnedMetadataPrefixes)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			objs, _ := renderChart(t, "workspace-system", tc.args...)
			cm := findObject(objs, "ConfigMap", "workspace-system", platform.ConfigMapName)
			if cm == nil {
				t.Fatalf("expected ConfigMap/workspace-system/%s", platform.ConfigMapName)
			}
			rawCfg, found, err := unstructured.NestedString(cm.Object, "data", platform.ConfigKey)
			if err != nil || !found {
				t.Fatalf("missing data[%q] in ConfigMap: found=%v err=%v", platform.ConfigKey, found, err)
			}
			cfg, err := platform.ParseStrict([]byte(rawCfg))
			if err != nil {
				t.Fatalf("rendered workspace-platform failed platform.ParseStrict: %v\n%s", err, rawCfg)
			}
			if tc.post != nil {
				tc.post(t, cfg)
			}
		})
	}
}

func extractPlatformYAMLBlock(markdown string) string {
	idx := strings.Index(markdown, "## 平台配置")
	if idx < 0 {
		return ""
	}
	sub := markdown[idx:]
	start := strings.Index(sub, "```yaml\n")
	if start < 0 {
		return ""
	}
	sub = sub[start+len("```yaml\n"):]
	end := strings.Index(sub, "\n```")
	if end < 0 {
		return ""
	}
	return sub[:end]
}

// TestConsistencyRBACRoleParity implements Gate 13:
// 1) Compares controller-gen config/rbac/role.yaml with full-enabled Helm manager-role.yaml.
// 2) Verifies mode=webhook, dedicated webhook-rbac, and mode=global least-privilege invariants.
func TestConsistencyRBACRoleParity(t *testing.T) {
	t.Run("kustomize-role-matches-full-helm-manager-role", func(t *testing.T) {
		rolePath := filepath.Join("..", "..", "config", "rbac", "role.yaml")
		raw, err := os.ReadFile(rolePath)
		if err != nil {
			t.Fatalf("read %s: %v", rolePath, err)
		}
		kustObjs := decodeManifests(t, raw)
		if len(kustObjs) != 1 {
			t.Fatalf("expected 1 ClusterRole in %s, got %d", rolePath, len(kustObjs))
		}
		kustPerms := flattenRolePermissions(t, kustObjs[0])

		helmObjs, _ := renderChart(t, "workspace-system",
			"--set", "crd.enabled=false",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
			"--set", "sync.secrets.enabled=true",
			"--set", "registry.enabled=true",
			"--set", "registry.harbor.url=https://harbor.example.com",
			"--set", "registry.harbor.existingSecret=harbor-creds",
			"--set", "integrations.devbox.enabled=true",
			"--set", "integrations.overlayNRI.enabled=true",
			"--set", "integrations.juicefsMask.enabled=true",
			"--set", "integrations.gatewayAPI.enabled=true",
			"--set", "platform.config.gateway.name=gw",
			"--set", "platform.config.gateway.namespace=gw-ns",
			"--set", "platform.config.ingress.domain=dev.example.com",
			"--set", "integrations.kubeflow.enabled=true",
			"--set", "integrations.ray.enabled=true",
			"--set", "integrations.jobset.enabled=true",
			"--set", "integrations.lws.enabled=true",
			"--set", "integrations.agents.enabled=true",
			"--set", "integrations.cilium.enabled=true",
			"--set", "integrations.multus.enabled=true",
		)
		helmRole := findObject(helmObjs, "ClusterRole", "", "testrel-workspace-manager-role")
		if helmRole == nil {
			t.Fatal("expected ClusterRole/testrel-workspace-manager-role")
		}
		helmPerms := flattenRolePermissions(t, helmRole)
		// Also merge accounts-cleaner Role permissions (ServiceAccount list/delete in workspace-accounts)
		// because controller-gen aggregates namespace-scoped markers into config/rbac/role.yaml.
		cleanerRole := findObject(helmObjs, "Role", "workspace-accounts", "testrel-workspace-accounts-cleaner")
		if cleanerRole != nil {
			for k, verbs := range flattenRolePermissions(t, cleanerRole) {
				if helmPerms[k] == nil {
					helmPerms[k] = map[string]bool{}
				}
				for v := range verbs {
					helmPerms[k][v] = true
				}
			}
		}

		// Every resource in config/rbac/role.yaml must match full-enabled Helm permissions
		// (except serviceaccounts: Helm narrows ClusterRole to create/get/list/patch/update/watch
		// and puts delete on accounts-cleaner Role, which we merged above).
		for key, kVerbs := range kustPerms {
			hVerbs, ok := helmPerms[key]
			if !ok {
				t.Errorf("CON-11 drift: %s present in config/rbac/role.yaml but missing from full Helm manager-role", key)
				continue
			}
			for v := range kVerbs {
				if !hVerbs[v] {
					t.Errorf("CON-11 drift: %s verb %q present in config/rbac/role.yaml but missing from full Helm manager-role", key, v)
				}
			}
		}
		for key, hVerbs := range helmPerms {
			kVerbs, ok := kustPerms[key]
			if !ok {
				t.Errorf("CON-11 drift: %s present in full Helm manager-role but missing from config/rbac/role.yaml", key)
				continue
			}
			for v := range hVerbs {
				if !kVerbs[v] {
					t.Errorf("CON-11 drift: %s verb %q present in full Helm manager-role but missing from config/rbac/role.yaml", key, v)
				}
			}
		}
	})

	t.Run("mode-webhook-strictly-readonly", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "crd.enabled=false",
			"--set", "manager.mode=webhook",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
			"--set", "integrations.devbox.enabled=true",
			"--set", "integrations.agents.enabled=true",
		)
		if findObject(objs, "Role", "workspace-accounts", "testrel-workspace-accounts-cleaner") != nil {
			t.Error("SEC-15: mode=webhook must NOT render accounts-cleaner Role")
		}
		if findObject(objs, "Role", "workspace-system", "testrel-workspace-leader-election-role") != nil {
			t.Error("SEC-15: mode=webhook must NOT render leader-election-role")
		}
		role := findObject(objs, "ClusterRole", "", "testrel-workspace-manager-role")
		if role == nil {
			t.Fatal("expected manager-role in mode=webhook")
		}
		perms := flattenRolePermissions(t, role)
		for key, verbs := range perms {
			for v := range verbs {
				if v != "get" && v != "list" && v != "watch" {
					t.Errorf("SEC-15: mode=webhook manager-role grants forbidden write verb %q on %s", v, key)
				}
			}
		}
		if secVerbs := perms["/secrets"]; secVerbs["list"] || secVerbs["watch"] {
			t.Errorf("SEC-15: mode=webhook must NOT grant cluster-wide secrets list/watch, got %v", secVerbs)
		}
		if !perms["/pods"]["get"] {
			t.Error("BUG-17: mode=webhook must grant pods:get for LWS RDMA worker verification")
		}
	})

	t.Run("dedicated-webhook-rbac-least-privilege", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "crd.enabled=false",
			"--set", "webhook.enabled=true",
			"--set", "webhook.deployment.dedicated=true",
			"--set", "certManager.enabled=true",
			"--set", "integrations.agents.enabled=true",
		)
		whRole := findObject(objs, "ClusterRole", "", "testrel-workspace-webhook-role")
		if whRole == nil {
			t.Fatal("expected ClusterRole/testrel-workspace-webhook-role")
		}
		perms := flattenRolePermissions(t, whRole)
		if secVerbs := perms["/secrets"]; !secVerbs["get"] || secVerbs["list"] || secVerbs["watch"] {
			t.Errorf("SEC-15: webhook-role secrets verbs must be [get] only, got %v", secVerbs)
		}
		if cmVerbs := perms["/configmaps"]; !cmVerbs["get"] || cmVerbs["list"] || cmVerbs["watch"] {
			t.Errorf("SEC-15: webhook-role cluster configmaps verbs must be [get] only, got %v", cmVerbs)
		}
		if !perms["/pods"]["get"] || perms["/pods"]["list"] || perms["/pods"]["watch"] {
			t.Errorf("BUG-17: webhook-role pods verbs must be [get] only, got %v", perms["/pods"])
		}
		if _, hasRP := perms["workspace.scclabs.dev/resourcepools"]; hasRP {
			t.Error("SEC-15: webhook-role must NOT grant unused resourcepools permission")
		}
		if !perms["agents.x-k8s.io/sandboxes"]["get"] || !perms["extensions.agents.x-k8s.io/sandboxtemplates"]["get"] {
			t.Error("CON-09: webhook-role must grant read access to agents.x-k8s.io sandboxes/sandboxtemplates when enabled")
		}
		if findObject(objs, "Role", "workspace-system", "testrel-workspace-webhook-platform-config-reader") == nil {
			t.Error("SEC-15: expected release-namespace Role for webhook platform ConfigMap list/watch")
		}
	})

	t.Run("mode-global-no-tenant-write-permissions", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "crd.enabled=false",
			"--set", "manager.mode=global",
		)
		if findObject(objs, "Role", "workspace-accounts", "testrel-workspace-accounts-cleaner") != nil {
			t.Error("SEC-15: standalone mode=global must NOT render accounts-cleaner Role")
		}
		role := findObject(objs, "ClusterRole", "", "testrel-workspace-manager-role")
		if role == nil {
			t.Fatal("expected manager-role in mode=global")
		}
		perms := flattenRolePermissions(t, role)
		forbiddenWrites := []string{
			"/resourcequotas",
			"/limitranges",
			"/secrets",
			"networking.k8s.io/networkpolicies",
			"rbac.authorization.k8s.io/rolebindings",
			"kueue.x-k8s.io/localqueues",
		}
		for _, res := range forbiddenWrites {
			for v := range perms[res] {
				if v == "create" || v == "update" || v == "patch" || v == "delete" {
					t.Errorf("SEC-15: standalone mode=global must NOT grant %q on tenant resource %s", v, res)
				}
			}
		}
	})
}

func flattenRolePermissions(t *testing.T, obj *unstructured.Unstructured) map[string]map[string]bool {
	t.Helper()
	var rules []rbacv1.PolicyRule
	switch obj.GetKind() {
	case "ClusterRole":
		var cr rbacv1.ClusterRole
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &cr); err != nil {
			t.Fatalf("convert ClusterRole %s: %v", obj.GetName(), err)
		}
		rules = cr.Rules
	case "Role":
		var r rbacv1.Role
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &r); err != nil {
			t.Fatalf("convert Role %s: %v", obj.GetName(), err)
		}
		rules = r.Rules
	default:
		t.Fatalf("unexpected RBAC kind %q", obj.GetKind())
	}
	out := make(map[string]map[string]bool)
	for _, rule := range rules {
		for _, grp := range rule.APIGroups {
			for _, res := range rule.Resources {
				key := grp + "/" + res
				if len(rule.ResourceNames) > 0 {
					names := slices.Clone(rule.ResourceNames)
					slices.Sort(names)
					key += "[" + strings.Join(names, ",") + "]"
				}
				if out[key] == nil {
					out[key] = map[string]bool{}
				}
				for _, v := range rule.Verbs {
					out[key][v] = true
				}
			}
		}
	}
	return out
}

// TestConsistencyRenderedVAPsCompileCEL implements Gate 16:
// Compiles EVERY matchCondition, variable, validation, and messageExpression of
// every rendered ValidatingAdmissionPolicy AND every matchCondition of every
// rendered MutatingWebhookConfiguration using Kubernetes' real CEL compiler
// across default, full-ecosystem, custom gpu.vendorRules, and webhook-disabled profiles.
func TestConsistencyRenderedVAPsCompileCEL(t *testing.T) {
	// Pin CEL compatibility to Kubernetes 1.30 (Chart.yaml kubeVersion floor) so
	// newer CEL stdlib functions (e.g. lists.flatten() from K8s 1.34+) fail CI before deploy.
	envSet := environment.MustBaseEnvSet(version.MajorMinor(1, 30))
	presetPath := filepath.Join("..", "..", "charts", "workspace", "presets", "scclabs-ecosystem-values.yaml")

	profiles := []struct {
		name string
		args []string
	}{
		{
			name: "default",
			args: []string{"--set", "crd.enabled=false"},
		},
		{
			name: "webhook-disabled-standalone-vap",
			args: []string{
				"--set", "crd.enabled=false",
				"--set", "webhook.enabled=false",
				"--set", "integrations.devbox.enabled=true",
				"--set", "integrations.agents.enabled=true",
			},
		},
		{
			name: "full-ecosystem-gateway-image-registry",
			args: []string{
				"-f", presetPath,
				"--set", "crd.enabled=false",
				"--set", "webhook.enabled=true",
				"--set", "certManager.enabled=true",
				"--set", "integrations.gatewayAPI.enabled=true",
				"--set", "platform.config.gateway.name=shared",
				"--set", "platform.config.gateway.namespace=gateway-system",
				"--set", "platform.config.ingress.domain=dev.example.com",
				"--set", "admissionPolicy.httprouteSectionNames[0]=https",
				"--set", "admissionPolicy.imagePolicy.enabled=true",
				"--set", "admissionPolicy.imagePolicy.allowedRegistries[0]=harbor.example.com/",
				"--set", "admissionPolicy.imagePolicy.forbidLatestTag=true",
				"--set", "registry.enabled=true",
				"--set", "registry.harbor.url=https://harbor.example.com",
				"--set", "registry.harbor.existingSecret=harbor-creds",
			},
		},
		{
			name: "custom-gpu-vendor-rules",
			args: []string{
				"--set", "crd.enabled=false",
				"--set", "webhook.enabled=true",
				"--set", "certManager.enabled=true",
				"--set", "platform.config.gpu.vendorRules[0].resourcePrefix=acme.io/xpu",
				"--set", "platform.config.gpu.vendorRules[0].migResourcePrefix=acme.io/xpu-slice-",
				"--set", "platform.config.gpu.vendorRules[0].runtimeClassName=acme-xpu",
				"--set", "platform.config.gpu.vendorRules[0].voidIsolationEnvs.ACME_VISIBLE_DEVICES=none",
				"--set", "platform.config.gpu.vendorRules[0].forbiddenEnvKeys[0]=ACME_VISIBLE_DEVICES",
			},
		},
		{
			name: "declarative-values-integrations",
			args: []string{
				"--set", "crd.enabled=false",
				"--set", "webhook.enabled=true",
				"--set", "certManager.enabled=true",
				"--set", "admissionPolicy.extraTrustedControllerNamespaces[0]=spark-operator",
				"--set", "admissionPolicy.protectedPVCSuffixes[0]=-rootdisk",
				"--set", "admissionPolicy.protectedPVCSuffixes[1]=-snapshot",
				"--set", "admissionPolicy.protectedPodAnnotationPrefixes[0]=custom-nri.example.io/",
				"--set", "admissionPolicy.controllerOwnedMetadataPrefixes[0].prefix=serving.example.io/",
				"--set", "admissionPolicy.controllerOwnedMetadataPrefixes[0].controllerNamespaces[0]=serving-system",
				"--set", "admissionPolicy.agentViewHelperNamespaces[0]=serving-system",
			},
		},
	}

	for _, prof := range profiles {
		t.Run(prof.name, func(t *testing.T) {
			objs, _ := renderChart(t, "workspace-system", prof.args...)
			vapCount := 0
			for _, u := range objs {
				switch u.GetKind() {
				case "ValidatingAdmissionPolicy":
					vapCount++
					compileValidatingAdmissionPolicyCEL(t, envSet, u)
				case "MutatingWebhookConfiguration":
					compileMutatingWebhookMatchConditionsCEL(t, envSet, u)
				}
			}
			if vapCount == 0 {
				t.Fatal("expected at least one ValidatingAdmissionPolicy to be compiled")
			}
			if prof.name == "custom-gpu-vendor-rules" {
				tenantVAP := findObject(objs, "ValidatingAdmissionPolicy", "", "testrel-workspace-tenant-policy")
				if tenantVAP == nil {
					t.Fatal("expected tenant-policy")
				}
				raw, _ := tenantVAP.MarshalJSON()
				body := string(raw)
				if !strings.Contains(body, "acme.io/xpu") || !strings.Contains(body, "acme-xpu") || !strings.Contains(body, "ACME_VISIBLE_DEVICES") {
					t.Errorf("SEC-03/BUG-03: custom vendorRules missing from tenant-policy CEL:\n%s", body)
				}
				if !strings.Contains(body, "ephemeralContainers") {
					t.Error("SEC-03: tenant-policy must validate ephemeralContainers for GPU isolation")
				}
			}
		})
	}
}

func compileValidatingAdmissionPolicyCEL(t *testing.T, envSet *environment.EnvSet, u *unstructured.Unstructured) {
	t.Helper()
	var vap admissionregistrationv1.ValidatingAdmissionPolicy
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &vap); err != nil {
		t.Fatalf("convert VAP %s: %v", u.GetName(), err)
	}
	compiler, err := plugincel.NewCompositedCompiler(envSet)
	if err != nil {
		t.Fatalf("NewCompositedCompiler: %v", err)
	}
	opts := plugincel.OptionalVariableDeclarations{
		HasParams:     vap.Spec.ParamKind != nil,
		HasAuthorizer: true,
	}
	for _, mc := range vap.Spec.MatchConditions {
		res := compiler.CompileCELExpression(&matchconditions.MatchCondition{
			Name:       mc.Name,
			Expression: mc.Expression,
		}, opts, environment.StoredExpressions)
		if res.Error != nil {
			t.Errorf("VAP %s matchCondition %q failed CEL compile: %v\nexpr: %s", vap.Name, mc.Name, res.Error, mc.Expression)
		}
	}
	for _, v := range vap.Spec.Variables {
		res := compiler.CompileAndStoreVariable(&validating.Variable{
			Name:       v.Name,
			Expression: v.Expression,
		}, opts, environment.StoredExpressions)
		if res.Error != nil {
			t.Errorf("VAP %s variable %q failed CEL compile: %v\nexpr: %s", vap.Name, v.Name, res.Error, v.Expression)
		}
	}
	for i, val := range vap.Spec.Validations {
		res := compiler.CompileCELExpression(&validating.ValidationCondition{
			Expression: val.Expression,
			Message:    val.Message,
		}, opts, environment.StoredExpressions)
		if res.Error != nil {
			t.Errorf("VAP %s validation[%d] failed CEL compile: %v\nexpr: %s", vap.Name, i, res.Error, val.Expression)
		}
		if val.MessageExpression != "" {
			msgRes := compiler.CompileCELExpression(&validating.MessageExpressionCondition{
				MessageExpression: val.MessageExpression,
			}, opts, environment.StoredExpressions)
			if msgRes.Error != nil {
				t.Errorf("VAP %s validation[%d].messageExpression failed CEL compile: %v\nexpr: %s", vap.Name, i, msgRes.Error, val.MessageExpression)
			}
		}
	}
}

func compileMutatingWebhookMatchConditionsCEL(t *testing.T, envSet *environment.EnvSet, u *unstructured.Unstructured) {
	t.Helper()
	var mwc admissionregistrationv1.MutatingWebhookConfiguration
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &mwc); err != nil {
		t.Fatalf("convert MutatingWebhookConfiguration %s: %v", u.GetName(), err)
	}
	compiler := plugincel.NewCompiler(envSet)
	opts := plugincel.OptionalVariableDeclarations{HasAuthorizer: true}
	for _, wh := range mwc.Webhooks {
		for _, mc := range wh.MatchConditions {
			res := compiler.CompileCELExpression(&matchconditions.MatchCondition{
				Name:       mc.Name,
				Expression: mc.Expression,
			}, opts, environment.StoredExpressions)
			if res.Error != nil {
				t.Errorf("MWC %s webhook %s matchCondition %q failed CEL compile: %v\nexpr: %s",
					mwc.Name, wh.Name, mc.Name, res.Error, mc.Expression)
			}
		}
	}
}

// TestConsistencyHelmNullAndInvalidTopologyFail guards BUG-07, BUG-17 #3, and SEC-15 #4.
func TestConsistencyHelmNullAndInvalidTopologyFail(t *testing.T) {
	t.Run("null-values-blocks-do-not-panic", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "crd.enabled=false",
			"--set", "controllers=null",
			"--set", "rbac=null",
			"--set", "admissionPolicy=null",
			"--set", "metrics=null",
			"--set", "serviceAccount=null",
		)
		if len(objs) == 0 {
			t.Fatal("expected non-empty rendered manifests with null value blocks")
		}
	})

	t.Run("mode-global-with-nondedicated-webhook-fails", func(t *testing.T) {
		errOut := renderChartExpectFail(t, "workspace-system",
			"--set", "manager.mode=global",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
		)
		if !strings.Contains(strings.ToLower(errOut), "dedicated") {
			t.Errorf("BUG-07: expected failure mentioning webhook.deployment.dedicated, got: %s", errOut)
		}
	})

	t.Run("mode-workspace-shard-single-shard-with-nondedicated-webhook-fails", func(t *testing.T) {
		errOut := renderChartExpectFail(t, "workspace-system",
			"--set", "manager.mode=workspace-shard",
			"--set", "webhook.enabled=true",
			"--set", "certManager.enabled=true",
		)
		if !strings.Contains(strings.ToLower(errOut), "dedicated") {
			t.Errorf("BUG-07: expected failure mentioning webhook.deployment.dedicated, got: %s", errOut)
		}
	})

	t.Run("servicemonitor-secure-without-ca-or-explicit-insecure-fails", func(t *testing.T) {
		errOut := renderChartExpectFail(t, "workspace-system",
			"--set", "prometheus.enabled=true",
			"--set", "metrics.secure=true",
			"--set", "certManager.enabled=false",
		)
		if !strings.Contains(errOut, "insecureSkipVerify") {
			t.Errorf("SEC-15: expected ServiceMonitor failure requiring certManager, caSecretName, or explicit insecureSkipVerify, got: %s", errOut)
		}
		// Explicit opt-in succeeds cleanly.
		objs, _ := renderChart(t, "workspace-system",
			"--set", "crd.enabled=false",
			"--set", "prometheus.enabled=true",
			"--set", "metrics.secure=true",
			"--set", "certManager.enabled=false",
			"--set", "prometheus.tlsConfig.insecureSkipVerify=true",
		)
		if findObject(objs, "ServiceMonitor", "workspace-system", "testrel-workspace-controller-manager-metrics-monitor") == nil {
			t.Error("expected ServiceMonitor to render when prometheus.tlsConfig.insecureSkipVerify=true is explicitly set")
		}
	})

	t.Run("servicemonitor-custom-tls-secret-name", func(t *testing.T) {
		objs, _ := renderChart(t, "workspace-system",
			"--set", "crd.enabled=false",
			"--set", "metrics.tlsSecretName=custom-metrics-tls",
			"--set", "prometheus.enabled=true",
			"--set", "prometheus.tlsConfig.caSecretName=custom-metrics-ca",
		)
		dep := findObject(objs, "Deployment", "workspace-system", "testrel-workspace-controller-manager")
		if dep == nil {
			t.Fatal("expected manager Deployment")
		}
		raw, _ := dep.MarshalJSON()
		if !strings.Contains(string(raw), "custom-metrics-tls") {
			t.Errorf("SEC-15: expected manager Deployment to mount custom metrics.tlsSecretName, got: %s", fmt.Sprintf("%.500s", string(raw)))
		}
	})
}
