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
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/capacity"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// DoctorSeverity classifies an individual diagnostic check outcome.
type DoctorSeverity string

const (
	// SeverityPass indicates a healthy check.
	SeverityPass DoctorSeverity = "PASS"
	// SeverityWarn indicates a degraded or advisory condition.
	SeverityWarn DoctorSeverity = "WARN"
	// SeverityFail indicates a broken or misconfigured condition causing non-zero exit.
	SeverityFail DoctorSeverity = "FAIL"

	reasonDegradedNoCilium            = "DegradedNoCilium"
	reasonDegradedUnprotectedPodNetns = "DegradedUnprotectedPodNetns"
	reasonChildConflict               = "ChildConflict"
	reasonRegistryConflict            = "RegistryConflict"
	registrySingletonName             = "default"
	workspaceAppLabelSelector         = "app.kubernetes.io/name=workspace"
	robotExpiryWarnWindow             = 72 * time.Hour
)

var expectedWorkspaceCRDs = []string{
	"workspaces",
	"workspacetemplates",
	"resourcepools",
	"instancetypes",
	"namespacequeues",
	"namespacequotas",
	"namespacenetworks",
	"namespaceaccesses",
	"namespaceregistries",
	"namespacestorages",
	"namespaceobservabilities",
}

// DoctorOptions configures `kubectl ws doctor [workspace | -n <namespace>]`.
type DoctorOptions struct {
	Workspace string
	Namespace string
	Output    string
}

// DoctorCheck records one diagnostic check outcome and optional remediation hint.
type DoctorCheck struct {
	Name    string         `json:"name"`
	Status  DoctorSeverity `json:"status"`
	Message string         `json:"message"`
	Hint    string         `json:"hint,omitempty"`
}

// DoctorReport aggregates all checks run by `kubectl ws doctor`.
type DoctorReport struct {
	Scope  string        `json:"scope"`
	Checks []DoctorCheck `json:"checks"`
	Passed int           `json:"passed"`
	Warned int           `json:"warned"`
	Failed int           `json:"failed"`
}

func (r *DoctorReport) add(name string, status DoctorSeverity, message, hint string) {
	r.Checks = append(r.Checks, DoctorCheck{
		Name:    name,
		Status:  status,
		Message: message,
		Hint:    hint,
	})
	switch status {
	case SeverityPass:
		r.Passed++
	case SeverityWarn:
		r.Warned++
	case SeverityFail:
		r.Failed++
	}
}

// Doctor runs read-only diagnostics for the cluster or a specific Workspace/Namespace.
// Returns ExitCodeError{Code: 1} when any check fails.
func (s *Service) Doctor(ctx context.Context, opts DoctorOptions) error {
	wsName := strings.TrimSpace(opts.Workspace)
	nsName := strings.TrimSpace(opts.Namespace)
	if wsName != "" && nsName != "" {
		return errors.New("specify either a workspace argument or --namespace, not both")
	}
	format := strings.ToLower(strings.TrimSpace(opts.Output))
	switch format {
	case "", outputFormatText, outputFormatTable, outputFormatJSON, outputFormatYAML:
	default:
		return fmt.Errorf("unsupported output format %q: expected text, json, or yaml", opts.Output)
	}

	var report *DoctorReport
	if wsName == "" && nsName == "" {
		report = s.runClusterDoctor(ctx)
	} else {
		report = s.runTargetDoctor(ctx, wsName, nsName)
	}

	if format == outputFormatJSON || format == outputFormatYAML {
		if err := writeStructuredOutput(s.out(), format, report); err != nil {
			return err
		}
	} else {
		s.renderDoctorReport(report)
	}
	if report.Failed > 0 {
		return &ExitCodeError{Code: 1}
	}
	return nil
}

func (s *Service) renderDoctorReport(report *DoctorReport) {
	out := s.out()
	_, _ = fmt.Fprintf(out, "Diagnostics (%s):\n", report.Scope)
	for _, c := range report.Checks {
		_, _ = fmt.Fprintf(out, "[%s] %s: %s\n", c.Status, c.Name, c.Message)
		if c.Hint != "" {
			_, _ = fmt.Fprintf(out, "       hint: %s\n", c.Hint)
		}
	}
	_, _ = fmt.Fprintf(out, "\nSummary: %d passed, %d warning(s), %d failed\n",
		report.Passed, report.Warned, report.Failed)
}

func (s *Service) runClusterDoctor(ctx context.Context) *DoctorReport {
	report := &DoctorReport{Scope: "cluster"}
	s.checkManagerPods(ctx, report)
	s.checkWorkspaceCRDs(report)
	s.checkMutatingWebhooks(ctx, report)
	s.checkValidatingAdmissionPolicies(ctx, report)
	s.checkKueueAPI(report)
	s.checkCiliumAPI(report)
	s.checkMultiNetworkPolicyAPI(report)
	cfg := s.checkPlatformConfig(ctx, report)
	s.checkClusterCapacity(ctx, cfg, report)
	s.checkClusterWorkspaces(ctx, report)
	s.checkClusterResourcePools(ctx, report)
	return report
}

func (s *Service) checkMutatingWebhooks(ctx context.Context, report *DoctorReport) {
	client := s.Clients.Kube.AdmissionregistrationV1().MutatingWebhookConfigurations()
	list, err := client.List(ctx, metav1.ListOptions{LabelSelector: workspaceAppLabelSelector})
	if err != nil {
		if apierrors.IsForbidden(err) {
			report.add("mutating-webhooks", SeverityWarn,
				fmt.Sprintf("cannot list MutatingWebhookConfigurations: %v", err),
				"Grant read access to admissionregistration.k8s.io/mutatingwebhookconfigurations to verify webhook health")
			return
		}
		report.add("mutating-webhooks", SeverityFail,
			fmt.Sprintf("failed to list MutatingWebhookConfigurations: %v", err), "")
		return
	}
	configs := list.Items
	if len(configs) == 0 {
		all, allErr := client.List(ctx, metav1.ListOptions{})
		if allErr == nil {
			for i := range all.Items {
				if isWorkspaceMutatingWebhookConfig(&all.Items[i]) {
					configs = append(configs, all.Items[i])
				}
			}
		}
	}
	if len(configs) == 0 {
		report.add("mutating-webhooks", SeverityWarn,
			"no workspace MutatingWebhookConfiguration found",
			"Enable webhook.enabled=true in Helm if InstanceType/Kueue admission mutation is expected")
		return
	}

	var missingCA []string
	var totalHooks int
	var hasWorkloadHook, hasPodHook bool
	for i := range configs {
		cfg := &configs[i]
		for j := range cfg.Webhooks {
			w := &cfg.Webhooks[j]
			totalHooks++
			if len(w.ClientConfig.CABundle) == 0 {
				missingCA = append(missingCA, fmt.Sprintf("%s/%s", cfg.Name, w.Name))
			}
			if w.ClientConfig.Service != nil && w.ClientConfig.Service.Path != nil {
				switch *w.ClientConfig.Service.Path {
				case "/mutate-workload":
					hasWorkloadHook = true
				case "/mutate--v1-pod":
					hasPodHook = true
				}
			}
		}
	}
	if totalHooks == 0 {
		report.add("mutating-webhooks", SeverityFail,
			fmt.Sprintf("workspace MutatingWebhookConfiguration %q defines 0 webhooks", configs[0].Name),
			"Re-apply charts/workspace/templates/webhook/mutating-webhook-configuration.yaml")
		return
	}
	if len(missingCA) > 0 {
		report.add("mutating-webhooks", SeverityFail,
			fmt.Sprintf("MutatingWebhookConfiguration missing CA bundle on %d webhook(s): %s",
				len(missingCA), strings.Join(missingCA, ", ")),
			"Verify cert-manager CA injector or set webhook.caBundle in Helm values")
		return
	}
	var missingPaths []string
	if !hasWorkloadHook {
		missingPaths = append(missingPaths, "/mutate-workload")
	}
	if !hasPodHook {
		missingPaths = append(missingPaths, "/mutate--v1-pod")
	}
	if len(missingPaths) > 0 {
		report.add("mutating-webhooks", SeverityWarn,
			fmt.Sprintf("%d MutatingWebhookConfiguration(s) missing expected path(s): %s",
				len(configs), strings.Join(missingPaths, ", ")),
			"Check charts/workspace/templates/webhook/mutating-webhook-configuration.yaml for complete webhook rules")
		return
	}
	report.add("mutating-webhooks", SeverityPass,
		fmt.Sprintf("%d workspace MutatingWebhookConfiguration(s) healthy (%d webhook(s), CA bundle present)",
			len(configs), totalHooks), "")
}

func isWorkspaceMutatingWebhookConfig(cfg *admissionregistrationv1.MutatingWebhookConfiguration) bool {
	if cfg == nil {
		return false
	}
	for i := range cfg.Webhooks {
		w := &cfg.Webhooks[i]
		if strings.HasSuffix(w.Name, ".workspace.scclabs.dev") {
			return true
		}
		if w.ClientConfig.Service != nil && w.ClientConfig.Service.Path != nil {
			if p := *w.ClientConfig.Service.Path; p == "/mutate-workload" || p == "/mutate--v1-pod" {
				return true
			}
		}
	}
	return false
}

func (s *Service) checkValidatingAdmissionPolicies(ctx context.Context, report *DoctorReport) {
	adm := s.Clients.Kube.AdmissionregistrationV1()
	policies, err := adm.ValidatingAdmissionPolicies().List(ctx, metav1.ListOptions{LabelSelector: workspaceAppLabelSelector})
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			report.add("validating-admission-policies", SeverityWarn,
				"admissionregistration.k8s.io/v1 ValidatingAdmissionPolicy API not available",
				"Kubernetes 1.30+ is required for ValidatingAdmissionPolicy defense-in-depth enforcement")
			return
		}
		if apierrors.IsForbidden(err) {
			report.add("validating-admission-policies", SeverityWarn,
				fmt.Sprintf("cannot list ValidatingAdmissionPolicies: %v", err),
				"Grant read access to admissionregistration.k8s.io/validatingadmissionpolicies to verify policy health")
			return
		}
		report.add("validating-admission-policies", SeverityFail,
			fmt.Sprintf("failed to list ValidatingAdmissionPolicies: %v", err), "")
		return
	}
	if len(policies.Items) == 0 {
		report.add("validating-admission-policies", SeverityWarn,
			"no workspace ValidatingAdmissionPolicy found",
			"Enable admissionPolicy.enforceTenantSecurityPolicy=true in Helm for defense-in-depth admission enforcement")
		return
	}

	bindings, bErr := adm.ValidatingAdmissionPolicyBindings().List(ctx, metav1.ListOptions{LabelSelector: workspaceAppLabelSelector})
	if bErr != nil {
		if apierrors.IsForbidden(bErr) {
			report.add("validating-admission-policies", SeverityWarn,
				fmt.Sprintf("cannot list ValidatingAdmissionPolicyBindings: %v", bErr),
				"Grant read access to admissionregistration.k8s.io/validatingadmissionpolicybindings")
			return
		}
		report.add("validating-admission-policies", SeverityFail,
			fmt.Sprintf("failed to list ValidatingAdmissionPolicyBindings: %v", bErr), "")
		return
	}
	boundPolicies := make(map[string]int, len(bindings.Items))
	for i := range bindings.Items {
		boundPolicies[bindings.Items[i].Spec.PolicyName]++
	}

	var unbound []string
	var typeWarnings []string
	for i := range policies.Items {
		p := &policies.Items[i]
		if boundPolicies[p.Name] == 0 {
			unbound = append(unbound, p.Name)
		}
		if p.Status.TypeChecking != nil && len(p.Status.TypeChecking.ExpressionWarnings) > 0 {
			typeWarnings = append(typeWarnings, fmt.Sprintf("%s(%d)", p.Name, len(p.Status.TypeChecking.ExpressionWarnings)))
		}
	}
	slices.Sort(unbound)
	slices.Sort(typeWarnings)
	if len(unbound) > 0 {
		report.add("validating-admission-policies", SeverityFail,
			fmt.Sprintf("%d/%d workspace ValidatingAdmissionPolicy(ies) have no binding: %s",
				len(unbound), len(policies.Items), strings.Join(unbound, ", ")),
			"Apply matching ValidatingAdmissionPolicyBinding manifests from charts/workspace/templates/admission/")
		return
	}
	if len(typeWarnings) > 0 {
		report.add("validating-admission-policies", SeverityWarn,
			fmt.Sprintf("%d workspace ValidatingAdmissionPolicy(ies) have CEL type-checking warning(s): %s",
				len(typeWarnings), strings.Join(typeWarnings, ", ")),
			"Inspect policy status.typeChecking.expressionWarnings via `kubectl describe validatingadmissionpolicy`")
		return
	}
	report.add("validating-admission-policies", SeverityPass,
		fmt.Sprintf("%d workspace ValidatingAdmissionPolicy(ies) active and bound (%d binding(s))",
			len(policies.Items), len(bindings.Items)), "")
}

func (s *Service) checkManagerPods(ctx context.Context, report *DoctorReport) {
	ns := s.platformNS()
	podList, err := s.Clients.Kube.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
		LabelSelector: "control-plane=controller-manager",
	})
	if err != nil {
		report.add("manager-pods", SeverityFail,
			fmt.Sprintf("failed to list controller-manager pods in %s: %v", ns, err),
			fmt.Sprintf("Verify RBAC and namespace %q (override with --platform-namespace or WORKSPACE_NAMESPACE)", ns))
		return
	}
	if len(podList.Items) == 0 {
		altList, altErr := s.Clients.Kube.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
			LabelSelector: workspaceAppLabelSelector,
		})
		if altErr == nil && len(altList.Items) > 0 {
			podList = altList
		}
	}
	total := len(podList.Items)
	if total == 0 {
		report.add("manager-pods", SeverityFail,
			fmt.Sprintf("no controller-manager pods found in namespace %q", ns),
			fmt.Sprintf("Check Helm release in %q or set --platform-namespace / WORKSPACE_NAMESPACE", ns))
		return
	}
	ready := 0
	for i := range podList.Items {
		if isPodReady(&podList.Items[i]) {
			ready++
		}
	}
	switch {
	case ready == 0:
		report.add("manager-pods", SeverityFail,
			fmt.Sprintf("0/%d controller-manager pod(s) ready in %s", total, ns),
			fmt.Sprintf("Inspect pods with: kubectl -n %s describe pods -l control-plane=controller-manager", ns))
	case ready < total:
		report.add("manager-pods", SeverityWarn,
			fmt.Sprintf("%d/%d controller-manager pod(s) ready in %s", ready, total, ns),
			fmt.Sprintf("Inspect unready replicas with: kubectl -n %s get pods -l control-plane=controller-manager", ns))
	default:
		report.add("manager-pods", SeverityPass,
			fmt.Sprintf("%d/%d controller-manager pod(s) ready in %s", ready, total, ns), "")
	}
}

func isPodReady(pod *corev1.Pod) bool {
	if pod.Status.Phase != corev1.PodRunning {
		return false
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func (s *Service) discoverResources(gv string) (names map[string]bool, kinds map[string]bool, err error) {
	rl, err := s.Clients.Kube.Discovery().ServerResourcesForGroupVersion(gv)
	if err != nil {
		return nil, nil, err
	}
	names = make(map[string]bool, len(rl.APIResources))
	kinds = make(map[string]bool, len(rl.APIResources))
	for _, r := range rl.APIResources {
		if strings.Contains(r.Name, "/") {
			continue
		}
		names[r.Name] = true
		if r.Kind != "" {
			kinds[r.Kind] = true
		}
	}
	return names, kinds, nil
}

func (s *Service) checkWorkspaceCRDs(report *DoctorReport) {
	gv := v1.GroupVersion.String()
	names, _, err := s.discoverResources(gv)
	if err != nil {
		report.add("crds", SeverityFail,
			fmt.Sprintf("API group %s is not served: %v", gv, err),
			"Install workspace CRDs from charts/workspace/templates/crd/ or run `make install`")
		return
	}
	var missing []string
	for _, crd := range expectedWorkspaceCRDs {
		if !names[crd] {
			missing = append(missing, crd)
		}
	}
	if len(missing) > 0 {
		report.add("crds", SeverityFail,
			fmt.Sprintf("missing %s CRD(s): %s", gv, strings.Join(missing, ", ")),
			"Upgrade CRDs from charts/workspace/templates/crd/ to match operator v0.24.0")
		return
	}
	report.add("crds", SeverityPass,
		fmt.Sprintf("all %d %s CRDs are installed", len(expectedWorkspaceCRDs), gv), "")
}

func (s *Service) checkKueueAPI(report *DoctorReport) {
	gv := kf.KueueGroupVersion.String()
	names, kinds, err := s.discoverResources(gv)
	if err != nil {
		report.add("kueue-v1beta2", SeverityWarn,
			fmt.Sprintf("Kueue %s APIs not available", gv),
			"Install Kueue v0.11+ (v1beta2) for GPU queue scheduling, or ignore if running basic profile without Kueue")
		return
	}
	required := []struct{ kind, plural string }{
		{"ResourceFlavor", "resourceflavors"},
		{"ClusterQueue", "clusterqueues"},
		{"LocalQueue", "localqueues"},
		{"Cohort", "cohorts"},
	}
	var missing []string
	for _, r := range required {
		if !kinds[r.kind] && !names[r.plural] {
			missing = append(missing, r.kind)
		}
	}
	if len(missing) > 0 {
		report.add("kueue-v1beta2", SeverityWarn,
			fmt.Sprintf("Kueue %s missing resource(s): %s", gv, strings.Join(missing, ", ")),
			"Ensure Kueue v1beta2 CRDs are fully installed and served")
		return
	}
	report.add("kueue-v1beta2", SeverityPass,
		fmt.Sprintf("Kueue %s APIs available (ResourceFlavor, ClusterQueue, LocalQueue, Cohort)", gv), "")
}

func (s *Service) checkCiliumAPI(report *DoctorReport) {
	gv := schema.GroupVersion{Group: kf.CiliumGroup, Version: "v2"}.String()
	names, kinds, err := s.discoverResources(gv)
	if err != nil || (!kinds["CiliumNetworkPolicy"] && !names["ciliumnetworkpolicies"]) {
		report.add("cilium-cni", SeverityWarn,
			"cilium.io/v2 CiliumNetworkPolicy API not available",
			"FQDN egressAllowDomains and CIDR deny rules require Cilium; native L3/L4 NetworkPolicy fallback applies")
		return
	}
	report.add("cilium-cni", SeverityPass, "cilium.io/v2 CiliumNetworkPolicy API available", "")
}

func (s *Service) checkMultiNetworkPolicyAPI(report *DoctorReport) {
	gv := schema.GroupVersion{Group: kf.MultiNetworkPolicyGroup, Version: "v1beta1"}.String()
	names, kinds, err := s.discoverResources(gv)
	if err != nil || (!kinds["MultiNetworkPolicy"] && !names["multi-networkpolicies"]) {
		report.add("multus-multinetworkpolicy", SeverityWarn,
			"k8s.cni.cncf.io/v1beta1 MultiNetworkPolicy API not available",
			"Install Multus + MultiNetworkPolicy CRD if RoCE east-west namespace isolation is required")
		return
	}
	report.add("multus-multinetworkpolicy", SeverityPass,
		"k8s.cni.cncf.io/v1beta1 MultiNetworkPolicy API available", "")
}

func (s *Service) checkPlatformConfig(ctx context.Context, report *DoctorReport) *platform.Config {
	ns := s.platformNS()
	cmExists := true
	if _, err := s.Clients.Kube.CoreV1().ConfigMaps(ns).Get(ctx, platform.ConfigMapName, metav1.GetOptions{}); err != nil {
		if apierrors.IsNotFound(err) {
			cmExists = false
		}
	}
	cfg, err := s.loadPlatformConfig(ctx)
	if err != nil {
		report.add("platform-config", SeverityFail,
			fmt.Sprintf("invalid ConfigMap %s/%s: %v", ns, platform.ConfigMapName, err),
			fmt.Sprintf("Fix data[%q] in ConfigMap %s/%s", platform.ConfigKey, ns, platform.ConfigMapName))
		defCfg, _ := platform.Parse(nil)
		return defCfg
	}
	if !cmExists {
		report.add("platform-config", SeverityPass,
			fmt.Sprintf("ConfigMap %s/%s absent; using built-in defaults (defaultPolicy=%s, defaultQueue=%s)",
				ns, platform.ConfigMapName, cfg.InstanceTypes.DefaultPolicy, cfg.Compute.EffectiveDefaultQueue()),
			"")
		return cfg
	}
	report.add("platform-config", SeverityPass,
		fmt.Sprintf("ConfigMap %s/%s valid (defaultPolicy=%s, hotSpareNodes=%d, defaultQueue=%s)",
			ns, platform.ConfigMapName, cfg.InstanceTypes.DefaultPolicy, cfg.DefaultHotSpareNodes, cfg.Compute.EffectiveDefaultQueue()),
		"")
	return cfg
}

func (s *Service) checkClusterCapacity(ctx context.Context, cfg *platform.Config, report *DoctorReport) {
	ctrlClient, err := s.requireCtrlClient()
	if err != nil {
		report.add("cluster-capacity", SeverityWarn, err.Error(), "")
		return
	}
	nodeList, err := s.Clients.Kube.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		report.add("cluster-capacity", SeverityFail, fmt.Sprintf("failed to list Nodes: %v", err), "")
		return
	}
	var poolList v1.ResourcePoolList
	if err := ctrlClient.List(ctx, &poolList); err != nil && !meta.IsNoMatchError(err) {
		report.add("cluster-capacity", SeverityFail, fmt.Sprintf("failed to list ResourcePools: %v", err), "")
		return
	}
	var queueList v1.NamespaceQueueList
	if err := ctrlClient.List(ctx, &queueList); err != nil && !meta.IsNoMatchError(err) {
		report.add("cluster-capacity", SeverityFail, fmt.Sprintf("failed to list NamespaceQueues: %v", err), "")
		return
	}

	capOpts := capacity.ClusterCapacityOptions{}
	if cfg != nil {
		capOpts.DefaultHotSpareNodes = cfg.DefaultHotSpareNodes
		capOpts.ComputeConfig = cfg.Compute
		capOpts.GPUResources = cfg.GPU.ResourceNames
	}
	capRes := capacity.ComputeClusterCapacity(
		capOpts,
		nodeList.Items,
		poolList.Items,
		queueList.Items,
	)
	switch capRes.Phase {
	case phaseReady:
		report.add("cluster-capacity", SeverityPass,
			fmt.Sprintf("%s (%s): %s", capRes.Phase, capRes.Reason, capRes.Message), "")
	case phaseDegraded:
		report.add("cluster-capacity", SeverityWarn,
			fmt.Sprintf("%s (%s): %s", capRes.Phase, capRes.Reason, capRes.Message),
			"Restore unhealthy/cordoned nodes or add capacity before selling new guaranteed quotas (`kubectl ws capacity`)")
	default:
		report.add("cluster-capacity", SeverityFail,
			fmt.Sprintf("%s (%s): %s", capRes.Phase, capRes.Reason, capRes.Message),
			"Guaranteed GPUs exceed healthy physical capacity; add nodes or reduce NamespaceQueue guarantees (`kubectl ws capacity`)")
	}
}

func (s *Service) checkClusterWorkspaces(ctx context.Context, report *DoctorReport) {
	wsList, err := s.listWorkspaces(ctx)
	if err != nil {
		if meta.IsNoMatchError(err) {
			return
		}
		report.add("workspaces", SeverityFail, fmt.Sprintf("failed to list Workspaces: %v", err), "")
		return
	}
	slices.SortFunc(wsList.Items, func(a, b v1.Workspace) int {
		return strings.Compare(a.Name, b.Name)
	})
	var notReady []string
	var expired []string
	for i := range wsList.Items {
		ws := &wsList.Items[i]
		readyCond := meta.FindStatusCondition(ws.Status.Conditions, v1.ConditionReady)
		if readyCond == nil || readyCond.Status != metav1.ConditionTrue {
			reason := "Unknown"
			if readyCond != nil && readyCond.Reason != "" {
				reason = readyCond.Reason
			}
			notReady = append(notReady, fmt.Sprintf("%s(%s)", ws.Name, reason))
		}
		if meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionExpired) {
			expired = append(expired, ws.Name)
		}
	}
	if len(notReady) > 0 {
		report.add("workspaces", SeverityFail,
			fmt.Sprintf("%d/%d Workspace(s) not Ready: %s", len(notReady), len(wsList.Items), strings.Join(notReady, ", ")),
			"Run `kubectl ws doctor <workspace>` or `kubectl ws status <workspace>` for details")
	} else {
		report.add("workspaces", SeverityPass,
			fmt.Sprintf("all %d Workspace(s) Ready", len(wsList.Items)), "")
	}
	if len(expired) > 0 {
		report.add("workspaces-expired", SeverityWarn,
			fmt.Sprintf("%d Workspace(s) Expired: %s", len(expired), strings.Join(expired, ", ")),
			"Extend or clear spec.expiresAt and run `kubectl ws resume <workspace>` if still needed")
	}
}

func (s *Service) checkClusterResourcePools(ctx context.Context, report *DoctorReport) {
	ctrlClient, err := s.requireCtrlClient()
	if err != nil {
		return
	}
	var poolList v1.ResourcePoolList
	if err := ctrlClient.List(ctx, &poolList); err != nil {
		if meta.IsNoMatchError(err) {
			return
		}
		report.add("resourcepools", SeverityFail, fmt.Sprintf("failed to list ResourcePools: %v", err), "")
		return
	}
	slices.SortFunc(poolList.Items, func(a, b v1.ResourcePool) int {
		return strings.Compare(a.Name, b.Name)
	})
	var failedPools []string
	var degradedPools []string
	for i := range poolList.Items {
		p := &poolList.Items[i]
		capCond := meta.FindStatusCondition(p.Status.Conditions, v1.ConditionPoolCapacity)
		if capCond != nil && capCond.Status == metav1.ConditionFalse {
			failedPools = append(failedPools, fmt.Sprintf("%s(%s)", p.Name, valueOrDash(capCond.Reason)))
			continue
		}
		if p.Status.Phase != "" && p.Status.Phase != phaseRunning {
			degradedPools = append(degradedPools,
				fmt.Sprintf("%s(%s %d/%d healthy)", p.Name, p.Status.Phase, p.Status.HealthyNodes, p.Status.TotalNodes))
		}
	}
	switch {
	case len(failedPools) > 0:
		report.add("resourcepools", SeverityFail,
			fmt.Sprintf("ResourcePool capacity observation failed: %s", strings.Join(failedPools, ", ")),
			"Inspect pool status with `kubectl ws capacity` and controller logs")
	case len(degradedPools) > 0:
		report.add("resourcepools", SeverityWarn,
			fmt.Sprintf("%d/%d ResourcePool(s) not Running: %s", len(degradedPools), len(poolList.Items), strings.Join(degradedPools, ", ")),
			"Run `kubectl ws capacity` to inspect unhealthy, cordoned, or warming nodes")
	default:
		report.add("resourcepools", SeverityPass,
			fmt.Sprintf("all %d ResourcePool(s) Running", len(poolList.Items)), "")
	}
}

type targetResources struct {
	nsObj *corev1.Namespace
	ws    *v1.Workspace
	nn    *v1.NamespaceNetwork
	nq    *v1.NamespaceQueue
	nqt   *v1.NamespaceQuota
	na    *v1.NamespaceAccess
	nr    *v1.NamespaceRegistry
	nobs  *v1.NamespaceObservability
}

func (s *Service) runTargetDoctor(ctx context.Context, wsName, nsName string) *DoctorReport {
	scope := "namespace/" + nsName
	if wsName != "" {
		scope = "workspace/" + wsName
	}
	report := &DoctorReport{Scope: scope}

	res := &targetResources{}
	targetNS := nsName
	if wsName != "" {
		ws, err := s.getWorkspace(ctx, wsName)
		if err != nil {
			report.add("workspace", SeverityFail,
				fmt.Sprintf("Workspace %q not found or unreadable: %v", wsName, err),
				"Verify the Workspace name with `kubectl ws status`")
			return report
		}
		res.ws = ws
		targetNS = ws.Status.Namespace
		if targetNS == "" {
			targetNS = ws.Spec.Namespace
		}
		if targetNS == "" {
			targetNS = ws.Name
		}
	}

	s.checkTargetNamespace(ctx, targetNS, res, report)
	if res.ws == nil && res.nsObj != nil {
		if ownerWS := res.nsObj.Labels[naming.LabelWorkspace]; ownerWS != "" {
			if ws, err := s.getWorkspace(ctx, ownerWS); err == nil {
				res.ws = ws
			}
		}
	}

	s.fetchTargetCRs(ctx, targetNS, res)
	if res.nsObj != nil {
		s.checkGovernanceLabels(targetNS, res, report)
	}
	s.checkTargetCRConditions(targetNS, res, report)
	s.checkTargetKueueQueues(ctx, targetNS, res, report)
	s.checkTargetHarborPullSecret(ctx, targetNS, res, report)
	return report
}

func (s *Service) checkTargetNamespace(ctx context.Context, targetNS string, res *targetResources, report *DoctorReport) {
	nsObj, err := s.Clients.Kube.CoreV1().Namespaces().Get(ctx, targetNS, metav1.GetOptions{})
	if err != nil {
		report.add("namespace", SeverityFail,
			fmt.Sprintf("Namespace %q not found or unreadable: %v", targetNS, err),
			"Ensure the target Namespace exists and is active")
		return
	}
	res.nsObj = nsObj
	if !nsObj.DeletionTimestamp.IsZero() || nsObj.Status.Phase == corev1.NamespaceTerminating {
		report.add("namespace", SeverityFail,
			fmt.Sprintf("Namespace %q is Terminating", targetNS),
			"Check stuck finalizers on resources inside the namespace")
		return
	}
	if res.ws != nil && nsObj.Labels[naming.LabelWorkspace] != res.ws.Name {
		report.add("namespace", SeverityFail,
			fmt.Sprintf("Namespace %q label %s=%q does not match Workspace %q",
				targetNS, naming.LabelWorkspace, nsObj.Labels[naming.LabelWorkspace], res.ws.Name),
			"Check for NamespaceConflict on the Workspace or adopt the existing namespace explicitly")
		return
	}
	report.add("namespace", SeverityPass, fmt.Sprintf("Namespace %q exists and is Active", targetNS), "")
}

func (s *Service) fetchTargetCRs(ctx context.Context, targetNS string, res *targetResources) {
	ctrlClient, err := s.requireCtrlClient()
	if err != nil {
		return
	}
	nn := &v1.NamespaceNetwork{}
	if err := ctrlClient.Get(ctx, types.NamespacedName{Name: targetNS}, nn); err == nil {
		res.nn = nn
	}
	nqt := &v1.NamespaceQuota{}
	if err := ctrlClient.Get(ctx, types.NamespacedName{Name: targetNS}, nqt); err == nil {
		res.nqt = nqt
	}
	nq := &v1.NamespaceQueue{}
	if err := ctrlClient.Get(ctx, types.NamespacedName{Name: targetNS}, nq); err == nil {
		res.nq = nq
	}
	na := &v1.NamespaceAccess{}
	if err := ctrlClient.Get(ctx, types.NamespacedName{Name: targetNS}, na); err == nil {
		res.na = na
	}
	nr := &v1.NamespaceRegistry{}
	if err := ctrlClient.Get(ctx, types.NamespacedName{Namespace: targetNS, Name: registrySingletonName}, nr); err == nil {
		res.nr = nr
	}
	nobs := &v1.NamespaceObservability{}
	if err := ctrlClient.Get(ctx, types.NamespacedName{Namespace: targetNS, Name: registrySingletonName}, nobs); err == nil {
		res.nobs = nobs
	}
}

func (s *Service) checkGovernanceLabels(targetNS string, res *targetResources, report *DoctorReport) {
	labels := res.nsObj.Labels
	issues := checkSecurityGovernanceLabels(targetNS, labels, report)
	issues += checkKueueGovernanceLabels(targetNS, labels, report)
	issues += checkNetworkAndAccessLabels(targetNS, labels, res, report)

	if issues == 0 {
		report.add("governance-labels", SeverityPass,
			fmt.Sprintf("governance labels consistent (security=%s, itPolicy=%s, webhook=%s, kueue=%s, queue=%s, netIso=%s, access=%s)",
				valueOrDash(labels[naming.LabelSecurityPolicy]),
				valueOrDash(labels[naming.LabelInstanceTypePolicy]),
				valueOrDash(labels[naming.LabelWebhookMutate]),
				valueOrDash(labels[naming.LabelKueueManaged]),
				valueOrDash(labels[naming.LabelDefaultQueue]),
				valueOrDash(labels[naming.LabelNetworkIsolated]),
				valueOrDash(labels[naming.LabelAccessEnabled])),
			"")
	}
}

func checkSecurityGovernanceLabels(targetNS string, labels map[string]string, report *DoctorReport) int {
	secPolicy := labels[naming.LabelSecurityPolicy]
	itPolicy := labels[naming.LabelInstanceTypePolicy]
	webhookMutate := labels[naming.LabelWebhookMutate]

	issues := 0
	if secPolicy != "" && secPolicy != naming.SecurityPolicyEnforce {
		report.add("governance-labels:security-policy", SeverityWarn,
			fmt.Sprintf("unexpected %s=%q on namespace %q", naming.LabelSecurityPolicy, secPolicy, targetNS),
			fmt.Sprintf("Use %s=%s to enforce tenant security policies", naming.LabelSecurityPolicy, naming.SecurityPolicyEnforce))
		issues++
	}
	if itPolicy != "" && itPolicy != string(v1.InstanceTypePolicyStrict) && itPolicy != string(v1.InstanceTypePolicyOptional) {
		report.add("governance-labels:instance-type-policy", SeverityFail,
			fmt.Sprintf("invalid %s=%q on namespace %q", naming.LabelInstanceTypePolicy, itPolicy, targetNS),
			fmt.Sprintf("Set %s to Strict or Optional", naming.LabelInstanceTypePolicy))
		issues++
	}
	if secPolicy == naming.SecurityPolicyEnforce && itPolicy == "" {
		report.add("governance-labels:instance-type-policy", SeverityFail,
			fmt.Sprintf("%s=%s is set without %s on namespace %q",
				naming.LabelSecurityPolicy, naming.SecurityPolicyEnforce, naming.LabelInstanceTypePolicy, targetNS),
			fmt.Sprintf("Set %s=Strict or Optional on namespace %q (missing policy defaults to Strict in security VAPs)",
				naming.LabelInstanceTypePolicy, targetNS))
		issues++
	}
	if secPolicy == naming.SecurityPolicyEnforce && webhookMutate != valueTrue {
		report.add("governance-labels:webhook-mutate", SeverityWarn,
			fmt.Sprintf("%s=%s is set without %s=true on namespace %q",
				naming.LabelSecurityPolicy, naming.SecurityPolicyEnforce, naming.LabelWebhookMutate, targetNS),
			fmt.Sprintf("Add %s=true so PodMutator/WorkloadMutator inject InstanceType resources and CNI grants",
				naming.LabelWebhookMutate))
		issues++
	}
	if webhookMutate != "" && webhookMutate != valueTrue {
		report.add("governance-labels:webhook-mutate", SeverityWarn,
			fmt.Sprintf("unexpected %s=%q on namespace %q", naming.LabelWebhookMutate, webhookMutate, targetNS),
			fmt.Sprintf("Set %s=true or remove the label", naming.LabelWebhookMutate))
		issues++
	}
	return issues
}

func checkKueueGovernanceLabels(targetNS string, labels map[string]string, report *DoctorReport) int {
	webhookMutate := labels[naming.LabelWebhookMutate]
	kueueManaged := labels[naming.LabelKueueManaged]
	defaultQueue := labels[naming.LabelDefaultQueue]

	issues := 0
	if defaultQueue != "" && defaultQueue != naming.OndemandQueueName && defaultQueue != naming.SpotQueueName {
		report.add("governance-labels:default-queue", SeverityFail,
			fmt.Sprintf("invalid %s=%q on namespace %q", naming.LabelDefaultQueue, defaultQueue, targetNS),
			fmt.Sprintf("Set %s to %q or %q", naming.LabelDefaultQueue, naming.OndemandQueueName, naming.SpotQueueName))
		issues++
	}
	if kueueManaged == valueTrue && defaultQueue == "" {
		report.add("governance-labels:kueue-default-queue", SeverityWarn,
			fmt.Sprintf("%s=true is set without %s on namespace %q", naming.LabelKueueManaged, naming.LabelDefaultQueue, targetNS),
			"Reconcile NamespaceQueue or set workspace.scclabs.dev/default-queue so workloads get a default LocalQueue")
		issues++
	}
	if kueueManaged == valueTrue && webhookMutate != valueTrue {
		report.add("governance-labels:kueue-webhook", SeverityWarn,
			fmt.Sprintf("%s=true is set without %s=true on namespace %q", naming.LabelKueueManaged, naming.LabelWebhookMutate, targetNS),
			"Add workspace.scclabs.dev/webhook-mutate=true so WorkloadMutator injects kueue.x-k8s.io/queue-name")
		issues++
	}
	if defaultQueue != "" && kueueManaged != valueTrue {
		report.add("governance-labels:kueue-managed", SeverityWarn,
			fmt.Sprintf("%s=%q is set without %s=true on namespace %q", naming.LabelDefaultQueue, defaultQueue, naming.LabelKueueManaged, targetNS),
			"Add workspace.scclabs.dev/kueue-managed=true or verify NamespaceQueue status")
		issues++
	}
	return issues
}

func checkNetworkAndAccessLabels(targetNS string, labels map[string]string, res *targetResources, report *DoctorReport) int {
	netIsolated := labels[naming.LabelNetworkIsolated]
	accessEnabled := labels[naming.LabelAccessEnabled]

	issues := 0
	if netIsolated != "" && netIsolated != valueTrue {
		report.add("governance-labels:network-isolated", SeverityWarn,
			fmt.Sprintf("unexpected %s=%q on namespace %q", naming.LabelNetworkIsolated, netIsolated, targetNS),
			"Set workspace.scclabs.dev/network-isolated=true or remove the label")
		issues++
	}
	if res.nn != nil && (res.nn.Spec.IsolateCrossWorkspace == nil || *res.nn.Spec.IsolateCrossWorkspace) && netIsolated != valueTrue {
		report.add("governance-labels:network-isolated", SeverityWarn,
			fmt.Sprintf("NamespaceNetwork %q expects %s=true on namespace %q", res.nn.Name, naming.LabelNetworkIsolated, targetNS),
			"Wait for NamespaceNetwork controller to reconcile or check NamespaceNetwork Ready condition")
		issues++
	}
	if accessEnabled != "" && accessEnabled != valueTrue {
		report.add("governance-labels:access-enabled", SeverityWarn,
			fmt.Sprintf("unexpected %s=%q on namespace %q", naming.LabelAccessEnabled, accessEnabled, targetNS),
			"Set workspace.scclabs.dev/access-enabled=true or remove the label")
		issues++
	}
	if res.na != nil && labels[naming.LabelWorkspace] == "" && accessEnabled != valueTrue {
		report.add("governance-labels:access-enabled", SeverityFail,
			fmt.Sprintf("NamespaceAccess %q exists on standalone namespace %q without %s=true",
				res.na.Name, targetNS, naming.LabelAccessEnabled),
			fmt.Sprintf("Label namespace %q with %s=true (otherwise NamespaceAccessReconciler revokes all accounts)",
				targetNS, naming.LabelAccessEnabled))
		issues++
	}
	return issues
}

func (s *Service) checkTargetCRConditions(targetNS string, res *targetResources, report *DoctorReport) {
	if res.ws != nil {
		inspectCRConditions("workspace/"+res.ws.Name, res.ws.Status.Conditions, report)
	}
	if res.nn != nil {
		inspectCRConditions("namespacenetwork/"+res.nn.Name, res.nn.Status.Conditions, report)
	}
	if res.nqt != nil {
		inspectCRConditions("namespacequota/"+res.nqt.Name, res.nqt.Status.Conditions, report)
	}
	if res.nq != nil {
		inspectCRConditions("namespacequeue/"+res.nq.Name, res.nq.Status.Conditions, report)
	}
	if res.na != nil {
		inspectCRConditions("namespaceaccess/"+res.na.Name, res.na.Status.Conditions, report)
		var expiredAccounts []string
		for _, acc := range res.na.Status.Accounts {
			if acc.State == statusExpired {
				expiredAccounts = append(expiredAccounts, acc.Name)
			}
		}
		if len(expiredAccounts) > 0 {
			report.add("namespaceaccess-expired-subjects", SeverityWarn,
				fmt.Sprintf("NamespaceAccess %q has expired subject(s): %s", targetNS, strings.Join(expiredAccounts, ", ")),
				fmt.Sprintf("Update expiresAt or remove expired subjects via `kubectl ws access delete <subject> -n %s`", targetNS))
		}
	}
	if res.nr != nil {
		inspectCRConditions("namespaceregistry/"+targetNS+"/"+res.nr.Name, res.nr.Status.Conditions, report)
	}
	if res.nobs != nil {
		inspectCRConditions("namespaceobservability/"+targetNS+"/"+res.nobs.Name, res.nobs.Status.Conditions, report)
	}
}

func inspectCRConditions(checkPrefix string, conditions []metav1.Condition, report *DoctorReport) {
	if len(conditions) == 0 {
		report.add(checkPrefix, SeverityWarn, "no status conditions reported yet",
			"Wait for the controller to reconcile or check operator logs")
		return
	}
	findings := 0
	for _, c := range conditions {
		if c.Type == v1.ConditionExpired {
			if c.Status == metav1.ConditionTrue {
				report.add(checkPrefix+":expired", SeverityWarn,
					fmt.Sprintf("Expired: %s", valueOrDash(c.Message)),
					"Extend or remove spec.expiresAt and run `kubectl ws resume` to re-enable workloads")
				findings++
			}
			continue
		}
		switch c.Reason {
		case reasonDegradedNoCilium:
			report.add(checkPrefix+":degraded", SeverityWarn,
				fmt.Sprintf("%s: %s", c.Reason, valueOrDash(c.Message)),
				"Install Cilium CNI for FQDN egressAllowDomains enforcement or remove egressAllowDomains")
			findings++
		case reasonDegradedUnprotectedPodNetns:
			report.add(checkPrefix+":degraded", SeverityWarn,
				fmt.Sprintf("%s: %s", c.Reason, valueOrDash(c.Message)),
				"Add workspace.scclabs.dev/security-policy=enforce and PSA baseline on the namespace to prevent CAP_NET_ADMIN bypass")
			findings++
		case reasonChildConflict:
			report.add(checkPrefix+":conflict", SeverityFail,
				fmt.Sprintf("%s: %s", c.Reason, valueOrDash(c.Message)),
				"Delete the conflicting standalone Namespace* CR or recreate the Workspace with spec.adoptExistingNamespace=true")
			findings++
		case reasonRegistryConflict:
			report.add(checkPrefix+":conflict", SeverityFail,
				fmt.Sprintf("%s: %s", c.Reason, valueOrDash(c.Message)),
				"Resolve Harbor project ownership conflict or set spec.registry.allowAdopt=true")
			findings++
		default:
			if c.Type == v1.ConditionReady && c.Status != metav1.ConditionTrue {
				report.add(checkPrefix, SeverityFail,
					fmt.Sprintf("Ready=%s (%s): %s", c.Status, valueOrDash(c.Reason), valueOrDash(c.Message)),
					"Inspect resource status and controller-manager logs for reconciliation errors")
				findings++
			} else if c.Type != v1.ConditionReady && c.Status == metav1.ConditionFalse && c.Reason != statusDisabled {
				report.add(checkPrefix+":"+strings.ToLower(c.Type), SeverityFail,
					fmt.Sprintf("%s=False (%s): %s", c.Type, valueOrDash(c.Reason), valueOrDash(c.Message)),
					"Inspect resource status and controller-manager logs")
				findings++
			}
		}
	}
	if findings == 0 {
		readyCond := meta.FindStatusCondition(conditions, v1.ConditionReady)
		if readyCond != nil && readyCond.Status == metav1.ConditionTrue {
			report.add(checkPrefix, SeverityPass,
				fmt.Sprintf("Ready=True (%s)", valueOrDash(readyCond.Reason)), "")
		} else {
			report.add(checkPrefix, SeverityWarn, "Ready condition is missing",
				"Wait for the controller to report a Ready condition")
		}
	}
}

func (s *Service) checkTargetKueueQueues(ctx context.Context, targetNS string, res *targetResources, report *DoctorReport) {
	expected := expectedQueuesForTarget(targetNS, res)
	if len(expected) == 0 {
		return
	}
	ctrlClient, err := s.requireCtrlClient()
	if err != nil {
		report.add("kueue-queues", SeverityWarn, err.Error(), "")
		return
	}

	var missing []string
	for _, q := range expected {
		lq := &unstructured.Unstructured{}
		lq.SetGroupVersionKind(kf.LocalQueueGVK)
		if err := ctrlClient.Get(ctx, types.NamespacedName{Namespace: targetNS, Name: q.Name}, lq); err != nil {
			if meta.IsNoMatchError(err) {
				report.add("kueue-queues", SeverityWarn,
					"Kueue v1beta2 LocalQueue/ClusterQueue APIs are not installed",
					"Install Kueue v1beta2 or disable Kueue on this cluster")
				return
			}
			if apierrors.IsNotFound(err) {
				missing = append(missing, fmt.Sprintf("LocalQueue/%s/%s", targetNS, q.Name))
			} else {
				report.add("kueue-queues", SeverityFail,
					fmt.Sprintf("failed to read LocalQueue %s/%s: %v", targetNS, q.Name, err), "")
				return
			}
		}

		cqName := q.ClusterQueue
		if cqName == "" {
			cqName = naming.QueueClusterQueue(targetNS, q.Name)
		}
		cq := &unstructured.Unstructured{}
		cq.SetGroupVersionKind(kf.ClusterQueueGVK)
		if err := ctrlClient.Get(ctx, types.NamespacedName{Name: cqName}, cq); err != nil {
			if meta.IsNoMatchError(err) {
				report.add("kueue-queues", SeverityWarn,
					"Kueue v1beta2 ClusterQueue API is not installed", "")
				return
			}
			if apierrors.IsNotFound(err) {
				missing = append(missing, "ClusterQueue/"+cqName)
			} else {
				report.add("kueue-queues", SeverityFail,
					fmt.Sprintf("failed to read ClusterQueue %s: %v", cqName, err), "")
				return
			}
		}
	}

	if len(missing) > 0 {
		report.add("kueue-queues", SeverityFail,
			fmt.Sprintf("missing Kueue object(s): %s", strings.Join(missing, ", ")),
			fmt.Sprintf("Check NamespaceQueue/%s status and Kueue controller logs", targetNS))
		return
	}
	names := make([]string, 0, len(expected))
	for _, q := range expected {
		names = append(names, q.Name)
	}
	report.add("kueue-queues", SeverityPass,
		fmt.Sprintf("all expected Kueue LocalQueue/ClusterQueue pairs exist (%s)", strings.Join(names, ", ")), "")
}

func expectedQueuesForTarget(targetNS string, res *targetResources) []v1.QueueStatus {
	if res.nq != nil && len(res.nq.Status.Queues) > 0 {
		return res.nq.Status.Queues
	}
	if res.ws != nil && len(res.ws.Status.Queues) > 0 {
		return res.ws.Status.Queues
	}
	if res.nsObj != nil && res.nsObj.Labels[naming.LabelKueueManaged] == valueTrue {
		qName := res.nsObj.Labels[naming.LabelDefaultQueue]
		if qName == "" {
			qName = naming.OndemandQueueName
		}
		return []v1.QueueStatus{{
			Name:         qName,
			ClusterQueue: naming.QueueClusterQueue(targetNS, qName),
		}}
	}
	return nil
}

func (s *Service) checkTargetHarborPullSecret(ctx context.Context, targetNS string, res *targetResources, report *DoctorReport) {
	secretName, required := expectedPullSecretForTarget(res)
	if secretName == "" {
		// Opportunistically inspect standard Harbor pull secrets if present on the namespace.
		for _, candidate := range []string{naming.RegistryPullSecretName, naming.NamespaceRegistryPullSecretName} {
			sec, err := s.Clients.Kube.CoreV1().Secrets(targetNS).Get(ctx, candidate, metav1.GetOptions{})
			if err == nil {
				s.inspectPullSecretExpiry(targetNS, sec, report)
				return
			}
		}
		return
	}
	sec, err := s.Clients.Kube.CoreV1().Secrets(targetNS).Get(ctx, secretName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			if required {
				report.add("harbor-pull-secret", SeverityFail,
					fmt.Sprintf("expected Harbor pull Secret %s/%s not found", targetNS, secretName),
					"Check Workspace/NamespaceRegistry status and operator Harbor credentials")
			}
			return
		}
		report.add("harbor-pull-secret", SeverityFail,
			fmt.Sprintf("failed to read Secret %s/%s: %v", targetNS, secretName, err), "")
		return
	}
	s.inspectPullSecretExpiry(targetNS, sec, report)
}

func expectedPullSecretForTarget(res *targetResources) (name string, required bool) {
	if res.ws != nil && res.ws.Status.Registry != nil &&
		res.ws.Status.Registry.Phase != "" && res.ws.Status.Registry.Phase != statusDisabled {
		name = res.ws.Status.Registry.PullSecret
		if name == "" {
			name = naming.RegistryPullSecretName
		}
		return name, true
	}
	if res.nr != nil && res.nr.Status.Phase != "" && res.nr.Status.Phase != statusDisabled {
		name = res.nr.Status.PullSecret
		if name == "" {
			name = naming.NamespaceRegistryPullSecretName
		}
		return name, true
	}
	return "", false
}

func (s *Service) inspectPullSecretExpiry(targetNS string, sec *corev1.Secret, report *DoctorReport) {
	rawExp := strings.TrimSpace(sec.Annotations[naming.AnnotationRobotExpiresAt])
	if rawExp == "" {
		report.add("harbor-pull-secret", SeverityPass,
			fmt.Sprintf("Harbor pull Secret %s/%s present", targetNS, sec.Name), "")
		return
	}
	exp, err := time.Parse(time.RFC3339, rawExp)
	if err != nil {
		report.add("harbor-pull-secret", SeverityWarn,
			fmt.Sprintf("Harbor pull Secret %s/%s has unparseable %s=%q",
				targetNS, sec.Name, naming.AnnotationRobotExpiresAt, rawExp),
			"Verify Harbor robot secret annotations and controller logs")
		return
	}
	now := s.now()
	if !exp.After(now) {
		report.add("harbor-pull-secret", SeverityFail,
			fmt.Sprintf("Harbor pull Secret %s/%s robot credential expired at %s",
				targetNS, sec.Name, exp.UTC().Format(time.RFC3339)),
			"Check operator Harbor connectivity and robot dual-slot rotation logs")
		return
	}
	if exp.Before(now.Add(robotExpiryWarnWindow)) {
		report.add("harbor-pull-secret", SeverityWarn,
			fmt.Sprintf("Harbor pull Secret %s/%s robot credential expires soon (%s)",
				targetNS, sec.Name, exp.UTC().Format(time.RFC3339)),
			"Verify operator Harbor robot rotation is running cleanly")
		return
	}
	report.add("harbor-pull-secret", SeverityPass,
		fmt.Sprintf("Harbor pull Secret %s/%s present (expires %s)",
			targetNS, sec.Name, exp.UTC().Format(time.RFC3339)), "")
}

// Compile-time guard verifying ctrlclient is used via service helpers.
var _ ctrlclient.Object = (*v1.Workspace)(nil)
