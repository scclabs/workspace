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
	"strconv"
	"strings"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/capacity"
	"github.com/scclabs/workspace/internal/integration/cilium"
	"github.com/scclabs/workspace/internal/integration/gateway"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/internal/integration/multus"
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
	// SeveritySkip indicates a check skipped because the optional integration is not enabled.
	SeveritySkip DoctorSeverity = "SKIP"

	reasonDegradedNoCilium            = "DegradedNoCilium"
	reasonDegradedUnprotectedPodNetns = "DegradedUnprotectedPodNetns"
	reasonChildConflict               = "ChildConflict"
	workspaceAppLabelSelector         = "app.kubernetes.io/name=workspace"
	certManagerGroupVersion           = "cert-manager.io/v1"
	certManagerInjectCAAnnotation     = "cert-manager.io/inject-ca-from"
)

var expectedWorkspaceCRDs = []string{
	"workspaces",
	"workspacetemplates",
	"resourcepools",
	"instancetypes",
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
	Scope   string        `json:"scope"`
	Checks  []DoctorCheck `json:"checks"`
	Passed  int           `json:"passed"`
	Warned  int           `json:"warned"`
	Failed  int           `json:"failed"`
	Skipped int           `json:"skipped,omitempty"`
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
	case SeveritySkip:
		r.Skipped++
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
	if report.Skipped > 0 {
		_, _ = fmt.Fprintf(out, "\nSummary: %d passed, %d warning(s), %d failed, %d skipped\n",
			report.Passed, report.Warned, report.Failed, report.Skipped)
	} else {
		_, _ = fmt.Fprintf(out, "\nSummary: %d passed, %d warning(s), %d failed\n",
			report.Passed, report.Warned, report.Failed)
	}
}

type clusterDoctorSnapshot struct {
	coreErr    error
	nodes      []corev1.Node
	nodesErr   error
	pools      []v1.ResourcePool
	poolsErr   error
	workspaces []v1.Workspace
	wsErr      error
}

// clusterCapabilities captures optional feature enablement detected from manager
// Deployment/StatefulSet/Pod arguments and webhook annotations.
type clusterCapabilities struct {
	kueueFlag                 *bool
	certManagerExpected       bool
	sawControllersFlag        bool
	anyControllerRunsQueue    bool
	anyRunnerExplicitTrue     bool
	anyRunnerNotExplicitFalse bool
}

func (s *Service) collectClusterDoctorSnapshot(ctx context.Context) *clusterDoctorSnapshot {
	snap := &clusterDoctorSnapshot{}
	if _, err := s.requireCoreClient(); err != nil {
		snap.coreErr = err
		return snap
	}
	if nodeList, nErr := s.Clients.Kube.CoreV1().Nodes().List(ctx, metav1.ListOptions{}); nErr != nil {
		snap.nodesErr = nErr
	} else {
		snap.nodes = nodeList.Items
	}
	if poolList, pErr := s.listResourcePools(ctx); pErr != nil {
		snap.poolsErr = pErr
	} else if poolList != nil {
		snap.pools = poolList.Items
	}
	if wsList, wErr := s.listWorkspaces(ctx); wErr != nil {
		snap.wsErr = wErr
	} else if wsList != nil {
		snap.workspaces = wsList.Items
	}
	return snap
}

const managerPodSelector = "control-plane=controller-manager"

func (s *Service) detectManagerCapabilities(ctx context.Context, pods []corev1.Pod) clusterCapabilities {
	var caps clusterCapabilities
	ns := s.platformNS()

	inspectContainers := func(containers []corev1.Container) {
		for i := range containers {
			args := append([]string(nil), containers[i].Command...)
			args = append(args, containers[i].Args...)
			parseManagerArgs(&caps, args)
		}
	}

	seenDeps := make(map[string]struct{})
	for _, selector := range []string{workspaceAppLabelSelector, managerPodSelector} {
		if deps, err := s.Clients.Kube.AppsV1().Deployments(ns).List(ctx, metav1.ListOptions{
			LabelSelector: selector,
		}); err == nil {
			for i := range deps.Items {
				if _, ok := seenDeps[deps.Items[i].Name]; ok {
					continue
				}
				seenDeps[deps.Items[i].Name] = struct{}{}
				inspectContainers(deps.Items[i].Spec.Template.Spec.Containers)
			}
		}
	}
	seenSTS := make(map[string]struct{})
	for _, selector := range []string{workspaceAppLabelSelector, managerPodSelector} {
		if stsList, err := s.Clients.Kube.AppsV1().StatefulSets(ns).List(ctx, metav1.ListOptions{
			LabelSelector: selector,
		}); err == nil {
			for i := range stsList.Items {
				if _, ok := seenSTS[stsList.Items[i].Name]; ok {
					continue
				}
				seenSTS[stsList.Items[i].Name] = struct{}{}
				inspectContainers(stsList.Items[i].Spec.Template.Spec.Containers)
			}
		}
	}
	for i := range pods {
		inspectContainers(pods[i].Spec.Containers)
	}
	return caps
}

func parseManagerArgs(caps *clusterCapabilities, args []string) {
	var explicitKueue *bool
	var hasControllersFlag bool
	var runsQueueOrCohort bool

	for i := 0; i < len(args); i++ {
		arg := strings.TrimSpace(args[i])
		switch {
		case arg == "--enable-kueue":
			v := true
			explicitKueue = &v
		case strings.HasPrefix(arg, "--enable-kueue="):
			if b, err := strconv.ParseBool(strings.TrimPrefix(arg, "--enable-kueue=")); err == nil {
				explicitKueue = &b
			}
		case strings.HasPrefix(arg, "--controllers="):
			hasControllersFlag = true
			csv := strings.TrimPrefix(arg, "--controllers=")
			if csvRunsQueueOrCohort(csv) {
				runsQueueOrCohort = true
			}
		case arg == "--controllers" && i+1 < len(args):
			i++
			hasControllersFlag = true
			if csvRunsQueueOrCohort(args[i]) {
				runsQueueOrCohort = true
			}
		}
	}

	if hasControllersFlag {
		caps.sawControllersFlag = true
		if runsQueueOrCohort {
			caps.anyControllerRunsQueue = true
		}
	}

	isQueueOrCohortRunner := (hasControllersFlag && runsQueueOrCohort) || (!hasControllersFlag && explicitKueue != nil)
	if isQueueOrCohortRunner {
		caps.anyControllerRunsQueue = true
		if explicitKueue != nil && *explicitKueue {
			caps.anyRunnerExplicitTrue = true
		}
		if explicitKueue == nil || *explicitKueue {
			caps.anyRunnerNotExplicitFalse = true
		}
	}

	switch {
	case caps.anyRunnerExplicitTrue:
		v := true
		caps.kueueFlag = &v
	case caps.sawControllersFlag && !caps.anyControllerRunsQueue:
		v := false
		caps.kueueFlag = &v
	case caps.anyControllerRunsQueue && !caps.anyRunnerNotExplicitFalse:
		v := false
		caps.kueueFlag = &v
	default:
		caps.kueueFlag = nil
	}
}

func csvRunsQueueOrCohort(csv string) bool {
	return csvContains(csv, "queue") || csvContains(csv, "cohort") ||
		csvContains(csv, "all") || csvContains(csv, "*")
}

func csvContains(csv, target string) bool {
	for item := range strings.SplitSeq(csv, ",") {
		if strings.EqualFold(strings.TrimSpace(item), target) {
			return true
		}
	}
	return false
}

func (s *Service) runClusterDoctor(ctx context.Context) *DoctorReport {
	report := &DoctorReport{Scope: "cluster"}
	pods := s.checkManagerPods(ctx, report)
	caps := s.detectManagerCapabilities(ctx, pods)
	s.checkWorkspaceCRDs(report)
	s.checkMutatingWebhooks(ctx, &caps, report)
	s.checkValidatingAdmissionPolicies(ctx, report)
	cfg := s.checkPlatformConfig(ctx, report)
	snap := s.collectClusterDoctorSnapshot(ctx)
	s.checkKueueAPI(ctx, cfg, caps, snap, report)
	s.checkPodPriorityClasses(ctx, report)
	s.checkCiliumAPI(cfg, report)
	s.checkMultiNetworkPolicyAPI(cfg, report)
	s.checkGatewayAPI(cfg, report)
	s.checkCertManagerAPI(caps, report)
	s.checkClusterCapacity(cfg, snap, report)
	s.checkClusterWorkspaces(snap, report)
	s.checkClusterRegistry(snap, report)
	s.checkClusterResourcePools(snap, report)
	return report
}

func (s *Service) checkMutatingWebhooks(ctx context.Context, caps *clusterCapabilities, report *DoctorReport) {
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
	var hasWorkspaceHook, hasWorkloadHook, hasPodHook bool
	for i := range configs {
		cfg := &configs[i]
		if caps != nil && strings.TrimSpace(cfg.Annotations[certManagerInjectCAAnnotation]) != "" {
			caps.certManagerExpected = true
		}
		for j := range cfg.Webhooks {
			w := &cfg.Webhooks[j]
			totalHooks++
			if len(w.ClientConfig.CABundle) == 0 {
				missingCA = append(missingCA, fmt.Sprintf("%s/%s", cfg.Name, w.Name))
			}
			if w.ClientConfig.Service != nil && w.ClientConfig.Service.Path != nil {
				switch *w.ClientConfig.Service.Path {
				case "/mutate-workspace-scclabs-dev-v1alpha1-workspace":
					hasWorkspaceHook = true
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
	if !hasWorkspaceHook {
		missingPaths = append(missingPaths, "/mutate-workspace-scclabs-dev-v1alpha1-workspace")
	}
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
		checkImagePolicyPosture(nil, nil, report)
		return
	}

	bindings, bErr := adm.ValidatingAdmissionPolicyBindings().List(ctx, metav1.ListOptions{LabelSelector: workspaceAppLabelSelector})
	if bErr == nil {
		checkImagePolicyPosture(policies.Items, bindings, report)
	}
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
	var retiredVAPs []string
	hasWorkloadQueuePolicy := false
	hasBoundKueueWorkloadPolicy := false
	retiredSuffixes := []string{
		"-devbox-policy",
		"-devbox-hardening-policy",
		"-kubeflow-policy",
		"-ray-policy",
		"-jobset-policy",
		"-lws-policy",
	}
	for i := range policies.Items {
		p := &policies.Items[i]
		if boundPolicies[p.Name] == 0 {
			unbound = append(unbound, p.Name)
		}
		if p.Status.TypeChecking != nil && len(p.Status.TypeChecking.ExpressionWarnings) > 0 {
			typeWarnings = append(typeWarnings, fmt.Sprintf("%s(%d)", p.Name, len(p.Status.TypeChecking.ExpressionWarnings)))
		}
		if strings.HasSuffix(p.Name, "-workload-queue-policy") {
			hasWorkloadQueuePolicy = true
		}
		if strings.HasSuffix(p.Name, "-kueue-workload-policy") && boundPolicies[p.Name] > 0 {
			hasBoundKueueWorkloadPolicy = true
		}
		for _, suf := range retiredSuffixes {
			if strings.HasSuffix(p.Name, suf) {
				retiredVAPs = append(retiredVAPs, p.Name)
				break
			}
		}
	}
	slices.Sort(unbound)
	slices.Sort(typeWarnings)
	slices.Sort(retiredVAPs)
	if len(retiredVAPs) > 0 {
		report.add("validating-admission-policies:retired", SeverityWarn,
			fmt.Sprintf("retired pre-decoupling per-CRD ValidatingAdmissionPolicy(ies) still present: %s",
				strings.Join(retiredVAPs, ", ")),
			"Upgrade/prune the Helm release so Pod-level tenant-policy and universal kueue-workload-policy replace retired per-CRD VAPs")
	}
	if hasWorkloadQueuePolicy && !hasBoundKueueWorkloadPolicy {
		report.add("validating-admission-policies:kueue-workload-policy", SeverityWarn,
			"workload-queue-policy is installed without a bound kueue-workload-policy",
			"Upgrade the Helm release so universal kueue.x-k8s.io/Workload validation is enforced across all Kueue-managed workloads")
	}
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

// imagePolicyTagHygieneFragment is the only place the chart's validation
// expressions name the tag they reject, so its presence distinguishes a policy
// that enforces tag hygiene from one that carries only the registry allowlist.
const imagePolicyTagHygieneFragment = ":latest"

// checkImagePolicyPosture reports whether container image tag hygiene is enforced.
// Tag hygiene is the one image-policy control that is on by default, so an install
// that turned it off — or that kept only the registry allowlist — accepts the
// :latest and untagged images the chart's default rejects, and an operator must be
// able to see that from the cluster rather than from the values file.
//
// The posture is what the cluster enforces, not what a policy object contains: a
// policy that carries the tag-hygiene rule but is bound with actions [Warn, Audit]
// — the canary the CHANGELOG documents for migrating tenants — reports the image
// but rejects nothing, and a policy whose binding is gone rejects nothing at all.
func checkImagePolicyPosture(
	policies []admissionregistrationv1.ValidatingAdmissionPolicy,
	bindings *admissionregistrationv1.ValidatingAdmissionPolicyBindingList,
	report *DoctorReport,
) {
	actionsByPolicy := imagePolicyBindingActions(bindings)

	var enforced, advisory, unbound, withoutHygiene []string
	hasPodEnforced := false
	hasWorkloadEnforced := false
	for i := range policies {
		p := &policies[i]
		if !strings.HasSuffix(p.Name, "-image-policy") {
			continue
		}
		actions, bound := actionsByPolicy[p.Name]
		switch {
		case !imagePolicyEnforcesTagHygiene(p):
			withoutHygiene = append(withoutHygiene, p.Name)
		case !bound:
			unbound = append(unbound, p.Name)
		case slices.Contains(actions, admissionregistrationv1.Deny):
			enforced = append(enforced, p.Name)
			if strings.HasSuffix(p.Name, "-workload-image-policy") {
				hasWorkloadEnforced = true
			} else {
				hasPodEnforced = true
			}
		default:
			advisory = append(advisory, p.Name)
		}
	}
	for _, names := range [][]string{enforced, advisory, unbound, withoutHygiene} {
		slices.Sort(names)
	}

	if hasPodEnforced && hasWorkloadEnforced && len(advisory) == 0 && len(unbound) == 0 && len(withoutHygiene) == 0 {
		report.add("image-policy", SeverityPass,
			fmt.Sprintf("container image tag hygiene enforced by %s", strings.Join(enforced, ", ")), "")
		return
	}

	var findings []string
	if len(advisory) > 0 {
		findings = append(findings, fmt.Sprintf(
			"image policy %s is bound with advisory actions only, so :latest and untagged images are reported but not rejected",
			strings.Join(advisory, ", ")))
	}
	if len(unbound) > 0 {
		findings = append(findings, fmt.Sprintf(
			"image policy %s has no binding and rejects nothing", strings.Join(unbound, ", ")))
	}
	if len(withoutHygiene) > 0 {
		findings = append(findings, fmt.Sprintf(
			"image policy %s does not reject :latest or untagged images", strings.Join(withoutHygiene, ", ")))
	}
	if len(enforced) > 0 {
		if !hasPodEnforced {
			findings = append(findings, "Pod-level *-image-policy is missing or not enforcing Deny, so standalone Pods with :latest or untagged images are accepted")
		}
		if !hasWorkloadEnforced {
			findings = append(findings, "workload-level *-workload-image-policy is missing or not enforcing Deny, so workload controllers with :latest or untagged images are accepted")
		}
	}
	if len(findings) == 0 {
		findings = append(findings, "no workspace image policy found, so :latest and untagged images are accepted")
	}
	report.add("image-policy", SeverityWarn, strings.Join(findings, "; "),
		"Set admissionPolicy.imagePolicy.enabled=true, forbidLatestTag=true and actions=[Deny] in Helm — all three are the chart defaults — and re-apply the chart")
}

// imagePolicyBindingActions indexes the validation actions bound to each policy by
// name. A policy absent from the map has no binding; one bound by several bindings
// carries the union of their actions, since a single Deny among them rejects.
func imagePolicyBindingActions(
	bindings *admissionregistrationv1.ValidatingAdmissionPolicyBindingList,
) map[string][]admissionregistrationv1.ValidationAction {
	if bindings == nil {
		return nil
	}
	out := make(map[string][]admissionregistrationv1.ValidationAction, len(bindings.Items))
	for i := range bindings.Items {
		b := &bindings.Items[i]
		if _, ok := out[b.Spec.PolicyName]; !ok {
			out[b.Spec.PolicyName] = nil
		}
		for _, a := range b.Spec.ValidationActions {
			if !slices.Contains(out[b.Spec.PolicyName], a) {
				out[b.Spec.PolicyName] = append(out[b.Spec.PolicyName], a)
			}
		}
	}
	return out
}

func imagePolicyEnforcesTagHygiene(p *admissionregistrationv1.ValidatingAdmissionPolicy) bool {
	for i := range p.Spec.Validations {
		if strings.Contains(p.Spec.Validations[i].Expression, imagePolicyTagHygieneFragment) {
			return true
		}
	}
	return false
}

func (s *Service) checkManagerPods(ctx context.Context, report *DoctorReport) []corev1.Pod {
	ns := s.platformNS()
	// BUG-18: Inspect all workspace control-plane pods (controller-manager,
	// global-controller, webhook-server) across splitControlPlane and dedicated
	// webhook topologies, merging legacy control-plane=controller-manager pods.
	appList, appErr := s.Clients.Kube.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
		LabelSelector: workspaceAppLabelSelector,
	})
	mgrList, mgrErr := s.Clients.Kube.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
		LabelSelector: managerPodSelector,
	})
	if appErr != nil && mgrErr != nil {
		report.add("manager-pods", SeverityFail,
			fmt.Sprintf("failed to list workspace pods in %s: %v", ns, mgrErr),
			fmt.Sprintf("Verify RBAC and namespace %q (override with --platform-namespace or WORKSPACE_NAMESPACE)", ns))
		return nil
	}
	seen := make(map[string]struct{})
	var pods []corev1.Pod
	addPods := func(list *corev1.PodList) {
		if list == nil {
			return
		}
		for i := range list.Items {
			p := list.Items[i]
			if _, ok := seen[p.Name]; ok {
				continue
			}
			seen[p.Name] = struct{}{}
			pods = append(pods, p)
		}
	}
	addPods(appList)
	addPods(mgrList)
	total := len(pods)
	if total == 0 {
		report.add("manager-pods", SeverityFail,
			fmt.Sprintf("no controller-manager pods found in namespace %q", ns),
			fmt.Sprintf("Check Helm release in %q or set --platform-namespace / WORKSPACE_NAMESPACE", ns))
		return nil
	}
	ready := 0
	var unreadyNames []string
	for i := range pods {
		if isPodReady(&pods[i]) {
			ready++
		} else {
			unreadyNames = append(unreadyNames, pods[i].Name)
		}
	}
	slices.Sort(unreadyNames)
	switch {
	case ready == 0:
		report.add("manager-pods", SeverityFail,
			fmt.Sprintf("0/%d workspace control-plane pod(s) ready in %s (%s)", total, ns, strings.Join(unreadyNames, ", ")),
			fmt.Sprintf("Inspect pods with: kubectl -n %s describe pods -l %s", ns, workspaceAppLabelSelector))
	case ready < total:
		report.add("manager-pods", SeverityWarn,
			fmt.Sprintf("%d/%d workspace control-plane pod(s) ready in %s (unready: %s)", ready, total, ns, strings.Join(unreadyNames, ", ")),
			fmt.Sprintf("Inspect unready replicas with: kubectl -n %s get pods -l %s", ns, workspaceAppLabelSelector))
	default:
		report.add("manager-pods", SeverityPass,
			fmt.Sprintf("%d/%d workspace control-plane pod(s) ready in %s", ready, total, ns), "")
	}
	return pods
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
			"Upgrade CRDs from charts/workspace/templates/crd/ to match the installed operator version")
		return
	}
	report.add("crds", SeverityPass,
		fmt.Sprintf("all %d %s CRDs are installed", len(expectedWorkspaceCRDs), gv), "")
}

func isKueueExpected(cfg *platform.Config, caps clusterCapabilities, snap *clusterDoctorSnapshot) bool {
	if caps.kueueFlag != nil {
		return *caps.kueueFlag
	}
	if cfg != nil && !cfg.Compute.EffectiveReservedEnabled() &&
		!cfg.Compute.EffectiveOnDemandEnabled() &&
		!cfg.Compute.EffectiveSpotEnabled() {
		return false
	}
	if hasExplicitKueueConfig(cfg) {
		return true
	}
	if snap != nil {
		for i := range snap.workspaces {
			if snap.workspaces[i].Spec.Compute != nil {
				return true
			}
		}
	}
	return false
}

func hasExplicitKueueConfig(cfg *platform.Config) bool {
	if cfg == nil {
		return false
	}
	c := cfg.Compute
	if (c.ReservedEnabled != nil && *c.ReservedEnabled) ||
		(c.OnDemandEnabled != nil && *c.OnDemandEnabled) ||
		(c.SpotEnabled != nil && *c.SpotEnabled) {
		return true
	}
	if strings.TrimSpace(c.DefaultQueue) != "" ||
		len(c.DefaultTopologyLevels) > 0 ||
		(c.EnableFairSharing != nil && *c.EnableFairSharing) {
		return true
	}
	return false
}

func isCiliumEnabledInConfig(cfg *platform.Config) bool {
	if cfg == nil {
		return false
	}
	switch cfg.Network.EffectiveEngine() {
	case platform.NetworkEngineKubernetes:
		return false
	case platform.NetworkEngineCilium, platform.NetworkEngineDual:
		return true
	}
	if cfg.HasExplicitIntranetCIDRs() {
		return true
	}
	for _, p := range cfg.Network.EgressProfiles {
		if len(p.Domains) > 0 {
			return true
		}
	}
	return false
}

func isMultusEnabledInConfig(cfg *platform.Config) bool {
	if cfg == nil {
		return false
	}
	return cfg.EffectiveRoCEPolicyFor() != "" || cfg.InstanceTypes.RDMA.Mode == "Multus"
}

func isGatewayEnabledInConfig(cfg *platform.Config) bool {
	if cfg == nil {
		return false
	}
	return cfg.Integrations.GatewayAPI || cfg.Gateway.Enabled()
}

func (s *Service) checkKueueAPI(ctx context.Context, cfg *platform.Config, caps clusterCapabilities, snap *clusterDoctorSnapshot, report *DoctorReport) {
	gv := kueue.GroupVersion.String()
	names, kinds, err := s.discoverResources(gv)
	if err != nil {
		if !isKueueExpected(cfg, caps, snap) {
			report.add("kueue-v1beta2", SeveritySkip,
				fmt.Sprintf("Kueue %s APIs not available (not enabled)", gv), "")
			return
		}
		report.add("kueue-v1beta2", SeverityWarn,
			fmt.Sprintf("Kueue %s APIs not available", gv),
			"Install Kueue v0.15+ (v0.16+ recommended, serving kueue.x-k8s.io/v1beta2) for GPU queue scheduling, or disable Kueue with --enable-kueue=false")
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
			"Ensure Kueue v0.15+ (v1beta2) CRDs are fully installed and served")
		return
	}
	optional := []struct{ kind, plural string }{
		{"Topology", "topologies"},
		{"Workload", "workloads"},
		{"WorkloadPriorityClass", "workloadpriorityclasses"},
	}
	var optAvailable []string
	for _, o := range optional {
		if kinds[o.kind] || names[o.plural] {
			optAvailable = append(optAvailable, o.kind)
		}
	}
	msg := fmt.Sprintf("Kueue %s APIs available (ResourceFlavor, ClusterQueue, LocalQueue, Cohort)", gv)
	if len(optAvailable) > 0 {
		msg += fmt.Sprintf("; optional: %s", strings.Join(optAvailable, ", "))
	}
	report.add("kueue-v1beta2", SeverityPass, msg, "")

	if (kinds["WorkloadPriorityClass"] || names["workloadpriorityclasses"]) &&
		(caps.kueueFlag == nil || *caps.kueueFlag) {
		s.checkKueueWorkloadPriorityClasses(ctx, report)
	}
}

func (s *Service) checkKueueWorkloadPriorityClasses(ctx context.Context, report *DoctorReport) {
	if s.Clients == nil || s.Clients.Dynamic == nil {
		return
	}
	expected := []struct {
		name  string
		value int64
	}{
		{naming.WorkloadPriorityReserved, int64(naming.WorkloadPriorityReservedValue)},
		{naming.WorkloadPriorityOnDemand, int64(naming.WorkloadPriorityOnDemandValue)},
		{naming.WorkloadPrioritySpot, int64(naming.WorkloadPrioritySpotValue)},
	}
	wpcGVR := kueue.GroupVersion.WithResource("workloadpriorityclasses")
	var problems []string
	for _, want := range expected {
		obj, err := s.Clients.Dynamic.Resource(wpcGVR).Get(ctx, want.name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsForbidden(err) {
				report.add("kueue-workload-priority-classes", SeveritySkip,
					"cannot inspect Kueue WorkloadPriorityClasses (RBAC forbidden)", "")
				return
			}
			if apierrors.IsNotFound(err) {
				problems = append(problems, fmt.Sprintf("%s missing", want.name))
				continue
			}
			problems = append(problems, fmt.Sprintf("%s error: %v", want.name, err))
			continue
		}
		gotVal, found, _ := unstructured.NestedInt64(obj.Object, "value")
		if !found || gotVal != want.value {
			problems = append(problems, fmt.Sprintf("%s value=%d (want %d)", want.name, gotVal, want.value))
		}
	}
	if len(problems) > 0 {
		report.add("kueue-workload-priority-classes", SeverityWarn,
			fmt.Sprintf("Kueue platform WorkloadPriorityClass drift: %s", strings.Join(problems, "; ")),
			"Ensure global/shard-0 CohortProjectionReconciler is running with Kueue v1beta2 enabled")
		return
	}
	report.add("kueue-workload-priority-classes", SeverityPass,
		fmt.Sprintf("Kueue platform WorkloadPriorityClasses ready (%s=%d, %s=%d, %s=%d)",
			naming.WorkloadPriorityReserved, naming.WorkloadPriorityReservedValue,
			naming.WorkloadPriorityOnDemand, naming.WorkloadPriorityOnDemandValue,
			naming.WorkloadPrioritySpot, naming.WorkloadPrioritySpotValue), "")
}

func (s *Service) checkPodPriorityClasses(ctx context.Context, report *DoctorReport) {
	if s.Clients == nil || s.Clients.Kube == nil {
		return
	}
	pc, err := s.Clients.Kube.SchedulingV1().PriorityClasses().Get(ctx, naming.PrioritySpot, metav1.GetOptions{})
	if err != nil {
		return
	}
	if pc.Value < 0 {
		report.add("pod-priority-classes", SeverityWarn,
			fmt.Sprintf("PriorityClass/%s has negative value (%d), incompatible with JobSet/TrainJob Pod label jobset.sigs.k8s.io/priority",
				naming.PrioritySpot, pc.Value),
			"Recreate ws-spot with value=0 (zero downtime for running Pods): kubectl delete priorityclass ws-spot && helm upgrade ...")
		return
	}
	report.add("pod-priority-classes", SeverityPass,
		fmt.Sprintf("PriorityClass/%s value=%d (non-negative, JobSet-compatible)", naming.PrioritySpot, pc.Value), "")
}

func (s *Service) checkCiliumAPI(cfg *platform.Config, report *DoctorReport) {
	gv := cilium.NetworkPolicyGVK.GroupVersion().String()
	names, kinds, err := s.discoverResources(gv)
	if err != nil || (!kinds["CiliumNetworkPolicy"] && !names["ciliumnetworkpolicies"]) {
		if !isCiliumEnabledInConfig(cfg) {
			report.add("cilium-cni", SeveritySkip,
				"cilium.io/v2 CiliumNetworkPolicy API not available (not enabled)", "")
			return
		}
		report.add("cilium-cni", SeverityWarn,
			"cilium.io/v2 CiliumNetworkPolicy API not available",
			"FQDN egressAllowDomains and CIDR deny rules require Cilium; native L3/L4 NetworkPolicy fallback applies")
		return
	}
	report.add("cilium-cni", SeverityPass, "cilium.io/v2 CiliumNetworkPolicy API available", "")
}

func (s *Service) checkMultiNetworkPolicyAPI(cfg *platform.Config, report *DoctorReport) {
	gv := multus.MultiNetworkPolicyGVK.GroupVersion().String()
	names, kinds, err := s.discoverResources(gv)
	if err != nil || (!kinds["MultiNetworkPolicy"] && !names["multi-networkpolicies"]) {
		if !isMultusEnabledInConfig(cfg) {
			report.add("multus-multinetworkpolicy", SeveritySkip,
				"k8s.cni.cncf.io/v1beta1 MultiNetworkPolicy API not available (not enabled)", "")
			return
		}
		report.add("multus-multinetworkpolicy", SeverityWarn,
			"k8s.cni.cncf.io/v1beta1 MultiNetworkPolicy API not available",
			"Install Multus + MultiNetworkPolicy CRD if RoCE east-west namespace isolation is required")
		return
	}
	report.add("multus-multinetworkpolicy", SeverityPass,
		"k8s.cni.cncf.io/v1beta1 MultiNetworkPolicy API available", "")
}

func (s *Service) checkGatewayAPI(cfg *platform.Config, report *DoctorReport) {
	refGV := gateway.ReferenceGrantGVK.GroupVersion().String()
	routeGV := gateway.HTTPRouteGVK.GroupVersion().String()
	refNames, refKinds, refErr := s.discoverResources(refGV)
	routeNames, routeKinds, routeErr := s.discoverResources(routeGV)

	hasRefGrant := refErr == nil && (refKinds["ReferenceGrant"] || refNames["referencegrants"])
	hasHTTPRoute := routeErr == nil && (routeKinds["HTTPRoute"] || routeNames["httproutes"])
	if !hasRefGrant && !hasHTTPRoute {
		if !isGatewayEnabledInConfig(cfg) {
			report.add("gateway-api", SeveritySkip,
				"gateway.networking.k8s.io APIs not available (not enabled)", "")
			return
		}
		report.add("gateway-api", SeverityWarn,
			"gateway.networking.k8s.io Gateway API CRDs not available",
			"Install Kubernetes Gateway API CRDs (ReferenceGrant/HTTPRoute) or disable gateway integration in platform config")
		return
	}
	if isGatewayEnabledInConfig(cfg) && (!hasRefGrant || !hasHTTPRoute) {
		report.add("gateway-api", SeverityWarn,
			fmt.Sprintf("gateway.networking.k8s.io partially installed (ReferenceGrant=%t, HTTPRoute=%t)", hasRefGrant, hasHTTPRoute),
			"Install both Gateway API v1beta1 ReferenceGrant and v1 HTTPRoute CRDs")
		return
	}
	report.add("gateway-api", SeverityPass, "gateway.networking.k8s.io APIs available", "")
}

func (s *Service) checkCertManagerAPI(caps clusterCapabilities, report *DoctorReport) {
	names, kinds, err := s.discoverResources(certManagerGroupVersion)
	if err != nil || (!kinds["Certificate"] && !names["certificates"]) {
		if !caps.certManagerExpected {
			report.add("cert-manager", SeveritySkip,
				"cert-manager.io/v1 APIs not available (not enabled)", "")
			return
		}
		report.add("cert-manager", SeverityWarn,
			"cert-manager.io/v1 APIs not available (referenced by webhook cert-manager.io/inject-ca-from)",
			"Install cert-manager or switch Helm webhook certificates to static caBundle")
		return
	}
	report.add("cert-manager", SeverityPass, "cert-manager.io/v1 APIs available", "")
}

func (s *Service) checkPlatformConfig(ctx context.Context, report *DoctorReport) *platform.Config {
	ns := s.platformNS()
	cm, err := s.Clients.Kube.CoreV1().ConfigMaps(ns).Get(ctx, platform.ConfigMapName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			cfg, _ := platform.Parse(nil)
			report.add("platform-config", SeverityPass,
				fmt.Sprintf("ConfigMap %s/%s absent; using built-in defaults (defaultPolicy=%s, defaultQueue=%s)",
					ns, platform.ConfigMapName, cfg.InstanceTypes.DefaultPolicy, cfg.Compute.EffectiveDefaultQueue()),
				"")
			return cfg
		}
		report.add("platform-config", SeverityFail,
			fmt.Sprintf("failed to read ConfigMap %s/%s: %v", ns, platform.ConfigMapName, err),
			fmt.Sprintf("Verify RBAC and ConfigMap %s/%s", ns, platform.ConfigMapName))
		defCfg, _ := platform.Parse(nil)
		return defCfg
	}
	rawCfg, hasConfigKey := cm.Data[platform.ConfigKey]
	if !hasConfigKey {
		cfg, _ := platform.Parse(nil)
		report.add("platform-config", SeverityWarn,
			fmt.Sprintf("ConfigMap %s/%s exists but is missing data[%q]; using built-in defaults (defaultPolicy=%s, defaultQueue=%s)",
				ns, platform.ConfigMapName, platform.ConfigKey, cfg.InstanceTypes.DefaultPolicy, cfg.Compute.EffectiveDefaultQueue()),
			fmt.Sprintf("Populate data[%q] in ConfigMap %s/%s or remove the empty ConfigMap", platform.ConfigKey, ns, platform.ConfigMapName))
		return cfg
	}
	cfg, parseErr := platform.ParseStrict([]byte(rawCfg))
	if parseErr != nil {
		report.add("platform-config", SeverityFail,
			fmt.Sprintf("invalid ConfigMap %s/%s: %v", ns, platform.ConfigMapName, parseErr),
			fmt.Sprintf("Fix unknown or invalid fields in data[%q] of ConfigMap %s/%s", platform.ConfigKey, ns, platform.ConfigMapName))
		defCfg, _ := platform.Parse(nil)
		return defCfg
	}
	report.add("platform-config", SeverityPass,
		fmt.Sprintf("ConfigMap %s/%s valid (defaultPolicy=%s, hotSpareNodes=%d, defaultQueue=%s)",
			ns, platform.ConfigMapName, cfg.InstanceTypes.DefaultPolicy, cfg.Compute.DefaultHotSpareNodes, cfg.Compute.EffectiveDefaultQueue()),
		"")
	if hasTopLevelYAMLKey(rawCfg, "defaultHotSpareNodes") {
		report.add("platform-config:deprecated", SeverityWarn,
			"top-level platform config key defaultHotSpareNodes is deprecated (scheduled for removal in v0.30)",
			"Migrate to compute.defaultHotSpareNodes in ConfigMap "+ns+"/"+platform.ConfigMapName)
	}
	if strings.TrimSpace(cfg.Network.SandboxNamespace) != "" {
		report.add("platform-config:deprecated-sandbox", SeverityWarn,
			"platform config key network.sandboxNamespace is deprecated (scheduled for removal in v0.30)",
			"Migrate to network.globalIngressAllowNamespaces in ConfigMap "+ns+"/"+platform.ConfigMapName)
	}
	return cfg
}

func hasTopLevelYAMLKey(raw, key string) bool {
	prefix := key + ":"
	for line := range strings.SplitSeq(raw, "\n") {
		if strings.HasPrefix(line, prefix) {
			return true
		}
	}
	return false
}

func (s *Service) checkClusterCapacity(cfg *platform.Config, snap *clusterDoctorSnapshot, report *DoctorReport) {
	if snap.coreErr != nil {
		report.add("cluster-capacity", SeverityWarn, snap.coreErr.Error(), "")
		return
	}
	if snap.nodesErr != nil {
		report.add("cluster-capacity", SeverityFail, fmt.Sprintf("failed to list Nodes: %v", snap.nodesErr), "")
		return
	}
	if snap.poolsErr != nil && !isResourceMissingErr(snap.poolsErr) {
		report.add("cluster-capacity", SeverityFail, fmt.Sprintf("failed to list ResourcePools: %v", snap.poolsErr), "")
		return
	}
	if snap.wsErr != nil && !isResourceMissingErr(snap.wsErr) {
		report.add("cluster-capacity", SeverityFail, fmt.Sprintf("failed to list Workspaces: %v", snap.wsErr), "")
		return
	}

	capOpts := capacity.ClusterCapacityOptions{}
	if cfg != nil {
		capOpts.DefaultHotSpareNodes = cfg.Compute.DefaultHotSpareNodes
		capOpts.ComputeConfig = cfg.Compute
		capOpts.ResourcePoolConfig = cfg.ResourcePool
		capOpts.GPUResources = cfg.GPU.ResourceNames
	}
	capRes := capacity.ComputeClusterCapacity(
		capOpts,
		snap.nodes,
		snap.pools,
		snap.workspaces,
	)
	switch capRes.Phase {
	case phaseReady:
		report.add("cluster-capacity", SeverityPass,
			fmt.Sprintf("%s (%s): %s", capRes.Phase, capRes.Reason, capRes.Message), "")
	case phaseDegraded:
		report.add("cluster-capacity", SeverityWarn,
			fmt.Sprintf("%s (%s): %s", capRes.Phase, capRes.Reason, capRes.Message),
			"Restore unhealthy/cordoned nodes or add capacity before selling new reserved quotas (`kubectl ws capacity`)")
	default:
		report.add("cluster-capacity", SeverityFail,
			fmt.Sprintf("%s (%s): %s", capRes.Phase, capRes.Reason, capRes.Message),
			"Reserved GPUs exceed healthy physical capacity; add nodes or reduce Workspace reserved quotas (`kubectl ws capacity`)")
	}
}

func (s *Service) checkClusterWorkspaces(snap *clusterDoctorSnapshot, report *DoctorReport) {
	if snap.coreErr != nil {
		return
	}
	if snap.wsErr != nil {
		if isResourceMissingErr(snap.wsErr) {
			return
		}
		report.add("workspaces", SeverityFail, fmt.Sprintf("failed to list Workspaces: %v", snap.wsErr), "")
		return
	}
	items := slices.Clone(snap.workspaces)
	slices.SortFunc(items, func(a, b v1.Workspace) int {
		return strings.Compare(a.Name, b.Name)
	})
	var notReady []string
	var expired []string
	for i := range items {
		ws := &items[i]
		readyCond := meta.FindStatusCondition(ws.Status.Conditions, v1.ConditionReady)
		if readyCond == nil || readyCond.Status != metav1.ConditionTrue {
			reason := statusUnknown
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
			fmt.Sprintf("%d/%d Workspace(s) not Ready: %s", len(notReady), len(items), strings.Join(notReady, ", ")),
			"Run `kubectl ws doctor <workspace>` or `kubectl ws status <workspace>` for details")
	} else {
		report.add("workspaces", SeverityPass,
			fmt.Sprintf("all %d Workspace(s) Ready", len(items)), "")
	}
	if len(expired) > 0 {
		report.add("workspaces-expired", SeverityWarn,
			fmt.Sprintf("%d Workspace(s) Expired: %s", len(expired), strings.Join(expired, ", ")),
			"Extend or clear spec.expiresAt and run `kubectl ws resume <workspace>` if still needed")
	}
}

func (s *Service) checkClusterRegistry(snap *clusterDoctorSnapshot, report *DoctorReport) {
	if snap.coreErr != nil || snap.wsErr != nil {
		return
	}
	var enabledCount int
	var disabled []string
	var notReady []string
	for i := range snap.workspaces {
		ws := &snap.workspaces[i]
		if !ws.Spec.Registry.IsEnabled() {
			continue
		}
		enabledCount++
		cond := meta.FindStatusCondition(ws.Status.Conditions, v1.ConditionRegistry)
		reg := ws.Status.Registry
		if (cond != nil && cond.Reason == statusDisabled) || (reg != nil && reg.Phase == statusDisabled) {
			disabled = append(disabled, ws.Name)
			continue
		}
		if cond == nil || cond.Status != metav1.ConditionTrue {
			reason := statusUnknown
			if cond != nil && cond.Reason != "" {
				reason = cond.Reason
			}
			notReady = append(notReady, fmt.Sprintf("%s(%s)", ws.Name, reason))
		}
	}
	if enabledCount == 0 {
		return
	}
	slices.Sort(disabled)
	slices.Sort(notReady)
	if len(notReady) > 0 {
		msg := fmt.Sprintf("%d/%d registry-enabled Workspace(s) not Ready: %s", len(notReady), enabledCount, strings.Join(notReady, ", "))
		if len(disabled) > 0 {
			msg += fmt.Sprintf(" (Harbor registry integration disabled on operator for: %s)", strings.Join(disabled, ", "))
		}
		report.add("registry", SeverityWarn, msg,
			"Run `kubectl ws status <workspace>` and check controller-manager Harbor logs")
		return
	}
	if len(disabled) > 0 {
		report.add("registry", SeverityWarn,
			fmt.Sprintf("%d/%d Workspace(s) request spec.registry.enabled=true, but Harbor registry integration is disabled on the operator: %s",
				len(disabled), enabledCount, strings.Join(disabled, ", ")),
			"Configure Harbor registry integration on the operator or set spec.registry.enabled=false")
		return
	}
	report.add("registry", SeverityPass,
		fmt.Sprintf("all %d registry-enabled Workspace(s) have RegistryReady=True", enabledCount), "")
}

func (s *Service) checkClusterResourcePools(snap *clusterDoctorSnapshot, report *DoctorReport) {
	if snap.coreErr != nil {
		return
	}
	if snap.poolsErr != nil {
		if isResourceMissingErr(snap.poolsErr) {
			return
		}
		report.add("resourcepools", SeverityFail, fmt.Sprintf("failed to list ResourcePools: %v", snap.poolsErr), "")
		return
	}
	items := slices.Clone(snap.pools)
	slices.SortFunc(items, func(a, b v1.ResourcePool) int {
		return strings.Compare(a.Name, b.Name)
	})
	var failedPools []string
	var degradedPools []string
	for i := range items {
		p := &items[i]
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
			fmt.Sprintf("%d/%d ResourcePool(s) not Running: %s", len(degradedPools), len(items), strings.Join(degradedPools, ", ")),
			"Run `kubectl ws capacity` to inspect unhealthy, cordoned, or warming nodes")
	default:
		report.add("resourcepools", SeverityPass,
			fmt.Sprintf("all %d ResourcePool(s) Running", len(items)), "")
	}
}

type targetResources struct {
	nsObj *corev1.Namespace
	ws    *v1.Workspace
	// omittedNetworkProjects records whether the platform projects the default isolation for a
	// Workspace that omits spec.network (false only for network.omitSpecPolicy=disabled).
	omittedNetworkProjects bool
}

func (s *Service) runTargetDoctor(ctx context.Context, wsName, nsName string) *DoctorReport {
	scope := "namespace/" + nsName
	if wsName != "" {
		scope = "workspace/" + wsName
	}
	report := &DoctorReport{Scope: scope}

	res := &targetResources{omittedNetworkProjects: true}
	prefix := ""
	cfg, cfgErr := s.loadPlatformConfig(ctx)
	if cfgErr != nil && !apierrors.IsNotFound(cfgErr) {
		report.add("platform-config", SeverityWarn,
			fmt.Sprintf("failed to load platform ConfigMap %s/%s: %v (using built-in defaults)", s.platformNS(), platform.ConfigMapName, cfgErr),
			fmt.Sprintf("Verify RBAC and syntax of ConfigMap %s/%s", s.platformNS(), platform.ConfigMapName))
	}
	if cfgErr == nil && cfg != nil {
		prefix = cfg.NamespacePrefix
		res.omittedNetworkProjects = cfg.Network.EffectiveOmitSpecPolicy() != platform.NetworkOmitSpecDisabled
	}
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
		targetNS = workspaceTargetNamespaceWithPrefix(ws, prefix)
	}

	s.checkTargetNamespace(ctx, targetNS, res, report)
	if res.ws == nil && res.nsObj != nil {
		if ownerWS := res.nsObj.Labels[naming.LabelWorkspace]; ownerWS != "" {
			if ws, err := s.getWorkspace(ctx, ownerWS); err == nil {
				res.ws = ws
			}
		}
	}

	if res.nsObj != nil {
		s.checkGovernanceLabels(targetNS, res, report)
	}
	s.checkTargetCRConditions(res, report)
	s.checkTargetRegistry(res, report)
	s.checkTargetKueueQueues(ctx, targetNS, res, cfg, report)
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

func workspaceDefaultQueue(ws *v1.Workspace) string {
	if ws == nil {
		return ""
	}
	if q := strings.TrimSpace(ws.Status.LocalQueue); q != "" {
		return q
	}
	if ws.Spec.Compute != nil {
		return strings.TrimSpace(ws.Spec.Compute.DefaultQueue)
	}
	return ""
}

func (s *Service) checkGovernanceLabels(targetNS string, res *targetResources, report *DoctorReport) {
	labels := res.nsObj.Labels
	issues := checkSecurityGovernanceLabels(targetNS, labels, report)
	if res.ws != nil && labels[naming.LabelSecurityPolicy] != naming.SecurityPolicyEnforce {
		if res.ws.EffectiveAgentAccessMode() == v1.AgentAccessModeRunner {
			report.add("governance-labels:agent-security-policy", SeverityFail,
				fmt.Sprintf("Workspace %q enables agentAccess.mode=Runner on namespace %q without %s=%s (agent-guard-policy VAP is inactive)",
					res.ws.Name, targetNS, naming.LabelSecurityPolicy, naming.SecurityPolicyEnforce),
				"Re-enable spec.enforceSecurityPolicy=true (or disable agentAccess.mode=Runner) so agent-guard-policy protects the namespace")
			issues++
		} else if res.ws.Spec.AdoptExistingNamespace {
			report.add("governance-labels:adopted-security-policy", SeverityWarn,
				fmt.Sprintf("adopted Workspace %q namespace %q does not enforce tenant security policy (%s=%s absent)",
					res.ws.Name, targetNS, naming.LabelSecurityPolicy, naming.SecurityPolicyEnforce),
				"Adoption does not exempt a namespace from tenant admission: expect this only under an explicit spec.enforceSecurityPolicy=false opt-out or before the first reconcile; drop the opt-out once existing workloads are compatible with tenant VAPs")
			issues++
		} else {
			report.add("governance-labels:security-policy-missing", SeverityWarn,
				fmt.Sprintf("Workspace %q namespace %q does not enforce tenant security policy (%s=%s absent)",
					res.ws.Name, targetNS, naming.LabelSecurityPolicy, naming.SecurityPolicyEnforce),
				"Remove spec.enforceSecurityPolicy=false or reconcile the Workspace so tenant security VAPs apply")
			issues++
		}
	}
	issues += checkKueueGovernanceLabels(targetNS, labels, res, report)
	issues += checkNetworkAndAccessLabels(targetNS, labels, res, report)

	if issues == 0 {
		report.add("governance-labels", SeverityPass,
			fmt.Sprintf("governance labels consistent (security=%s, itPolicy=%s, webhook=%s, kueue=%s, queue=%s, netIso=%s, access=%s)",
				valueOrDash(labels[naming.LabelSecurityPolicy]),
				valueOrDash(labels[naming.LabelInstanceTypePolicy]),
				valueOrDash(labels[naming.LabelWebhookMutate]),
				valueOrDash(labels[naming.LabelKueueManaged]),
				valueOrDash(workspaceDefaultQueue(res.ws)),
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

func checkKueueGovernanceLabels(targetNS string, labels map[string]string, res *targetResources, report *DoctorReport) int {
	webhookMutate := labels[naming.LabelWebhookMutate]
	kueueManaged := labels[naming.LabelKueueManaged] == valueTrue || labels[naming.LabelQueueManaged] == valueTrue

	issues := 0
	if defaultQueue := workspaceDefaultQueue(res.ws); defaultQueue != "" &&
		defaultQueue != naming.ReservedQueueName &&
		defaultQueue != naming.OndemandQueueName &&
		defaultQueue != naming.SpotQueueName {
		report.add("governance-labels:default-queue", SeverityFail,
			fmt.Sprintf("invalid Workspace defaultQueue %q for namespace %q", defaultQueue, targetNS),
			fmt.Sprintf("Set spec.compute.defaultQueue to %q, %q, or %q",
				naming.ReservedQueueName, naming.OndemandQueueName, naming.SpotQueueName))
		issues++
	}
	if kueueManaged && webhookMutate != valueTrue {
		report.add("governance-labels:kueue-webhook", SeverityWarn,
			fmt.Sprintf("queue enforcement is enabled without %s=true on namespace %q", naming.LabelWebhookMutate, targetNS),
			"Add workspace.scclabs.dev/webhook-mutate=true so WorkloadMutator injects kueue.x-k8s.io/queue-name")
		issues++
	}
	return issues
}

// networkIsolationExpected reports whether the Workspace expects its namespace to carry the
// network-isolated label. An omitted spec.network projects the platform-default isolation, so it
// is expected unless the platform restored the legacy network.omitSpecPolicy=disabled behaviour.
func networkIsolationExpected(ws *v1.Workspace, omittedNetworkProjects bool) bool {
	if ws == nil {
		return false
	}
	if ws.Spec.Network == nil && !omittedNetworkProjects {
		return false
	}
	return ws.EffectiveNetwork().IsolatesCrossWorkspace()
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
	if res.ws != nil && networkIsolationExpected(res.ws, res.omittedNetworkProjects) && netIsolated != valueTrue {
		report.add("governance-labels:network-isolated", SeverityWarn,
			fmt.Sprintf("Workspace %q expects %s=true on namespace %q", res.ws.Name, naming.LabelNetworkIsolated, targetNS),
			"Wait for Workspace controller to reconcile or check Workspace Network condition")
		issues++
	}
	if accessEnabled != "" && accessEnabled != valueTrue {
		report.add("governance-labels:access-enabled", SeverityWarn,
			fmt.Sprintf("unexpected %s=%q on namespace %q", naming.LabelAccessEnabled, accessEnabled, targetNS),
			"Set workspace.scclabs.dev/access-enabled=true or remove the label")
		issues++
	}
	return issues
}

func (s *Service) checkTargetCRConditions(res *targetResources, report *DoctorReport) {
	if res.ws != nil {
		inspectCRConditions("workspace/"+res.ws.Name, res.ws.Status.Conditions, report)
	}
}

func (s *Service) checkTargetRegistry(res *targetResources, report *DoctorReport) {
	if res.ws == nil {
		return
	}
	if !res.ws.Spec.Registry.IsEnabled() && res.ws.Status.Registry == nil {
		return
	}
	reg := res.ws.Status.Registry
	cond := meta.FindStatusCondition(res.ws.Status.Conditions, v1.ConditionRegistry)
	if res.ws.Spec.Registry.IsEnabled() {
		if (cond != nil && cond.Reason == statusDisabled) || (reg != nil && reg.Phase == statusDisabled) {
			msg := "Workspace requests spec.registry.enabled=true, but Harbor registry integration is disabled on the operator"
			if cond != nil && cond.Message != "" {
				msg = fmt.Sprintf("%s (%s)", msg, cond.Message)
			}
			report.add("registry", SeverityWarn, msg,
				"Configure Harbor registry integration on the operator or set spec.registry.enabled=false")
			return
		}
		if cond != nil && cond.Status == metav1.ConditionTrue && reg != nil {
			report.add("registry", SeverityPass,
				fmt.Sprintf("RegistryReady=True (project=%s, pullSecret=%s, phase=%s)",
					valueOrDash(reg.Project), valueOrDash(reg.PullSecret), valueOrDash(reg.Phase)), "")
			return
		}
		reason := "Pending"
		msg := "registry reconciliation pending"
		if cond != nil {
			if cond.Reason != "" {
				reason = cond.Reason
			}
			if cond.Message != "" {
				msg = cond.Message
			}
		}
		sev := SeverityWarn
		if reg != nil && (reg.Phase == "Conflict" || reg.Phase == "Error") {
			sev = SeverityFail
		}
		report.add("registry", sev,
			fmt.Sprintf("RegistryReady=False (%s): %s", reason, msg),
			"Check Harbor connectivity, credentials, and controller-manager logs")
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
		if c.Type == naming.ConditionRetentionExpired {
			if c.Status == metav1.ConditionTrue {
				report.add(checkPrefix+":retention-expired", SeverityWarn,
					fmt.Sprintf("RetentionExpired: %s", valueOrDash(c.Message)),
					"Workspace exceeded its post-expiry retention grace period; archive data or extend spec.expiresAt")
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
		case reasonChildConflict, "NamespaceConflict":
			report.add(checkPrefix+":conflict", SeverityFail,
				fmt.Sprintf("%s: %s", c.Reason, valueOrDash(c.Message)),
				"Resolve the conflicting resource or recreate the Workspace with spec.adoptExistingNamespace=true")
			findings++
		default:
			if c.Type == v1.ConditionReady && c.Status != metav1.ConditionTrue {
				report.add(checkPrefix, SeverityFail,
					fmt.Sprintf("Ready=%s (%s): %s", c.Status, valueOrDash(c.Reason), valueOrDash(c.Message)),
					"Inspect resource status and controller-manager logs for reconciliation errors")
				findings++
			} else if c.Type != v1.ConditionReady && c.Status == metav1.ConditionFalse && c.Reason != statusDisabled {
				if c.Type == v1.ConditionRegistry && (c.Reason == "" || c.Reason == "Pending") {
					// Pending Harbor registry reconciliation is reported as WARN by checkTargetRegistry.
					continue
				}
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

func isAPIGroupNotInstalledErr(err error) bool {
	if err == nil {
		return false
	}
	if meta.IsNoMatchError(err) {
		return true
	}
	return apierrors.IsNotFound(err) && strings.Contains(err.Error(), "could not find the requested resource")
}

func (s *Service) checkTargetKueueQueues(
	ctx context.Context, targetNS string, res *targetResources, cfg *platform.Config, report *DoctorReport,
) {
	if res.ws != nil {
		if qCond := meta.FindStatusCondition(res.ws.Status.Conditions, v1.ConditionQueues); qCond != nil &&
			(qCond.Reason == "KueueDisabled" ||
				qCond.Reason == "KueueNotInstalled" ||
				qCond.Reason == "QueueControllerDisabled" ||
				qCond.Reason == statusDisabled) {
			return
		}
	}
	expected := expectedQueuesForTarget(targetNS, res, cfg)
	if len(expected) == 0 {
		return
	}
	dynClient, err := s.requireDynamicClient()
	if err != nil {
		report.add("kueue-queues", SeverityWarn, err.Error(), "")
		return
	}

	lqGVR := kueue.GroupVersion.WithResource("localqueues")
	cqGVR := kueue.GroupVersion.WithResource("clusterqueues")

	var missing []string
	for _, q := range expected {
		if _, err := dynClient.Resource(lqGVR).Namespace(targetNS).Get(ctx, q.Name, metav1.GetOptions{}); err != nil {
			if isAPIGroupNotInstalledErr(err) {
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
		if _, err := dynClient.Resource(cqGVR).Get(ctx, cqName, metav1.GetOptions{}); err != nil {
			if isAPIGroupNotInstalledErr(err) {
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
			fmt.Sprintf("Check Workspace status for namespace %q and Kueue controller logs", targetNS))
		return
	}
	names := make([]string, 0, len(expected))
	for _, q := range expected {
		names = append(names, q.Name)
	}
	report.add("kueue-queues", SeverityPass,
		fmt.Sprintf("all expected Kueue LocalQueue/ClusterQueue pairs exist (%s)", strings.Join(names, ", ")), "")
}

func expectedQueuesForTarget(targetNS string, res *targetResources, cfg *platform.Config) []v1.QueueStatus {
	if res.ws != nil && len(res.ws.Status.Queues) > 0 {
		return res.ws.Status.Queues
	}
	var computeCfg platform.ComputeConfig
	if cfg != nil {
		computeCfg = cfg.Compute
	}
	sharedElastic := computeCfg.EffectiveSharedElasticClusterQueue()
	cohort := naming.RootCohort
	if res.ws != nil && res.ws.Spec.Compute != nil && strings.TrimSpace(res.ws.Spec.Compute.Cohort) != "" {
		cohort = naming.DepartmentCohortName(res.ws.Spec.Compute.Cohort)
	}
	defaultCQ := func(qName string) string {
		if sharedElastic && (qName == naming.OndemandQueueName || qName == naming.SpotQueueName) &&
			doctorWorkspaceUsesSharedElasticCQ(res.ws, qName, computeCfg) {
			return naming.SharedClusterQueue(cohort, qName)
		}
		return naming.QueueClusterQueue(targetNS, qName)
	}
	if qName := workspaceDefaultQueue(res.ws); qName != "" {
		return []v1.QueueStatus{{
			Name:         qName,
			ClusterQueue: defaultCQ(qName),
		}}
	}
	if res.nsObj != nil &&
		(res.nsObj.Labels[naming.LabelKueueManaged] == valueTrue || res.nsObj.Labels[naming.LabelQueueManaged] == valueTrue) {
		qName := computeCfg.EffectiveDefaultQueue()
		return []v1.QueueStatus{{
			Name:         qName,
			ClusterQueue: defaultCQ(qName),
		}}
	}
	return nil
}

// doctorWorkspaceUsesSharedElasticCQ mirrors capacity.canUseSharedElasticCQ so
// doctor does not flag dedicated ClusterQueues as missing shared ClusterQueues.
func doctorWorkspaceUsesSharedElasticCQ(ws *v1.Workspace, qName string, computeCfg platform.ComputeConfig) bool {
	if ws == nil {
		return true
	}
	if len(ws.Spec.ResourcePools) > 0 {
		return false
	}
	if ws.Spec.Quota != nil && (ws.Spec.Quota.MaxCPU != nil || ws.Spec.Quota.MaxMemory != nil) {
		return false
	}
	if ws.Spec.Compute == nil {
		return true
	}
	if ws.Spec.Compute.FairSharingWeight != nil {
		return false
	}
	var elastic *v1.WorkspaceElasticQueueSpec
	switch qName {
	case naming.OndemandQueueName:
		elastic = ws.Spec.Compute.OnDemand
	case naming.SpotQueueName:
		elastic = ws.Spec.Compute.Spot
	default:
		return false
	}
	if elastic == nil {
		return true
	}
	if len(elastic.BorrowLimitByFamily) > 0 {
		return false
	}
	if elastic.FairSharingWeight != nil {
		return false
	}
	if elastic.QueueingStrategy != "" && elastic.QueueingStrategy != computeCfg.EffectiveQueueingStrategy(qName) {
		return false
	}
	return true
}
