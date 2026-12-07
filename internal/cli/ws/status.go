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
	"fmt"
	"io"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

// StatusOptions configures `kubectl ws status [workspace]`.
type StatusOptions struct {
	Workspace string
	Output    string
}

// Status prints either a detailed single-Workspace overview or a summary table of all Workspaces.
func (s *Service) Status(ctx context.Context, opts StatusOptions) error {
	format := strings.ToLower(strings.TrimSpace(opts.Output))
	switch format {
	case "", outputFormatTable, outputFormatText, outputFormatJSON, outputFormatYAML:
	default:
		return fmt.Errorf("unsupported output format %q: expected table, json, or yaml", opts.Output)
	}

	wsName := strings.TrimSpace(opts.Workspace)
	if wsName != "" {
		return s.statusOne(ctx, wsName, format)
	}
	return s.statusAll(ctx, format)
}

func (s *Service) statusAll(ctx context.Context, format string) error {
	list, err := s.listWorkspaces(ctx)
	if err != nil {
		return fmt.Errorf("list Workspaces: %w", err)
	}
	slices.SortFunc(list.Items, func(a, b v1.Workspace) int {
		return strings.Compare(a.Name, b.Name)
	})
	if format == outputFormatJSON || format == outputFormatYAML {
		return writeStructuredOutput(s.out(), format, list)
	}

	tw := tabwriter.NewWriter(s.out(), 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAME\tNAMESPACE\tPHASE\tREADY\tSUSPENDED\tQUEUES\tALLOC_GPU\tREGISTRY\tEXPIRES")
	now := s.now()
	for i := range list.Items {
		ws := &list.Items[i]
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			ws.Name,
			valueOrDash(ws.Status.Namespace),
			valueOrDash(ws.Status.Phase),
			workspaceReadyLabel(ws),
			workspaceSuspendedSummary(ws),
			formatQueuesSummary(ws.Status.Queues),
			formatAllocatedGPUs(ws.Status.AllocatedGPUs),
			workspaceRegistrySummary(ws.Status.Registry),
			formatExpiresAt(ws.Spec.ExpiresAt, ws.Status.Conditions, now),
		)
	}
	return tw.Flush()
}

func (s *Service) statusOne(ctx context.Context, name, format string) error {
	ws, err := s.getWorkspace(ctx, name)
	if err != nil {
		return fmt.Errorf("get Workspace %q: %w", name, err)
	}
	if format == outputFormatJSON || format == outputFormatYAML {
		return writeStructuredOutput(s.out(), format, ws)
	}

	out := s.out()
	now := s.now()

	_, _ = fmt.Fprintf(out, "Name:           %s\n", ws.Name)
	if strings.TrimSpace(ws.Spec.DisplayName) != "" {
		_, _ = fmt.Fprintf(out, "DisplayName:    %s\n", ws.Spec.DisplayName)
	}
	_, _ = fmt.Fprintf(out, "Namespace:      %s\n", valueOrDash(ws.Status.Namespace))
	_, _ = fmt.Fprintf(out, "Phase:          %s\n", valueOrDash(ws.Status.Phase))
	_, _ = fmt.Fprintf(out, "Ready:          %s\n", workspaceReadyDetail(ws))
	_, _ = fmt.Fprintf(out, "Suspended:      %t (policy=%s)\n", isWorkspaceEffectivelySuspended(ws), effectiveSuspendPolicy(ws.Spec.SuspendPolicy))
	_, _ = fmt.Fprintf(out, "ExpiresAt:      %s\n", formatExpiresAt(ws.Spec.ExpiresAt, ws.Status.Conditions, now))
	cohort := naming.RootCohort
	if ws.Spec.Compute != nil && strings.TrimSpace(ws.Spec.Compute.Cohort) != "" {
		cohort = ws.Spec.Compute.Cohort
	}
	_, _ = fmt.Fprintf(out, "Cohort:         %s\n", cohort)
	_, _ = fmt.Fprintf(out, "DefaultQueue:   %s\n", valueOrDash(ws.Status.LocalQueue))
	_, _ = fmt.Fprintf(out, "AllocatedGPUs:  %s\n", formatAllocatedGPUs(ws.Status.AllocatedGPUs))
	_, _ = fmt.Fprintf(out, "Age:            %s\n", formatAge(ws.CreationTimestamp.Time, now))

	s.renderWorkspaceQueues(ws.Status.Queues)
	nqt, rq, na := s.fetchWorkspaceQuotaAndAccess(ctx, ws)
	s.renderWorkspaceQuota(ws, nqt, rq)
	s.renderWorkspaceAccess(ws, na, now)
	s.renderWorkspaceRegistry(ws.Status.Registry)
	s.renderWorkspaceObservability(ws.Status.Observability)
	s.renderWorkspaceConditions(ws.Status.Conditions)
	return nil
}

func (s *Service) fetchWorkspaceQuotaAndAccess(
	ctx context.Context,
	ws *v1.Workspace,
) (*v1.NamespaceQuota, *corev1.ResourceQuota, *v1.NamespaceAccess) {
	targetNS := ws.Status.Namespace
	if targetNS == "" {
		targetNS = ws.Spec.Namespace
	}
	if targetNS == "" {
		targetNS = ws.Name
	}

	var nqt *v1.NamespaceQuota
	var na *v1.NamespaceAccess
	if s.Clients != nil && s.Clients.Ctrl != nil {
		gotQuota := &v1.NamespaceQuota{}
		if err := s.Clients.Ctrl.Get(ctx, types.NamespacedName{Name: targetNS}, gotQuota); err == nil {
			nqt = gotQuota
		}
		gotAccess := &v1.NamespaceAccess{}
		if err := s.Clients.Ctrl.Get(ctx, types.NamespacedName{Name: targetNS}, gotAccess); err == nil {
			na = gotAccess
		}
	}

	var rq *corev1.ResourceQuota
	if s.Clients != nil && s.Clients.Kube != nil && targetNS != "" {
		for _, rqName := range []string{naming.ResourceQuotaName, naming.NamespaceResourceQuotaName} {
			gotRQ, err := s.Clients.Kube.CoreV1().ResourceQuotas(targetNS).Get(ctx, rqName, metav1.GetOptions{})
			if err == nil {
				rq = gotRQ
				break
			}
		}
	}
	return nqt, rq, na
}

func (s *Service) renderWorkspaceQuota(ws *v1.Workspace, nqt *v1.NamespaceQuota, rq *corev1.ResourceQuota) {
	out := s.out()
	_, _ = fmt.Fprintln(out, "\nQuota:")

	var storagePools []string
	var suspended bool
	quotaSpec := ws.Spec.Quota
	if nqt != nil {
		storagePools = nqt.Spec.StoragePools
		suspended = nqt.Spec.Suspend
		quotaSpec = nqt.Spec.Quota
	} else {
		storagePools = ws.Spec.StoragePools
	}

	hasConfigured := hasConfiguredQuotaSpec(quotaSpec) || len(storagePools) > 0 || suspended
	if rq == nil && !hasConfigured {
		_, _ = fmt.Fprintln(out, "  (not configured)")
		return
	}
	if suspended {
		_, _ = fmt.Fprintln(out, "  Suspended:     true")
	}
	if len(storagePools) > 0 {
		_, _ = fmt.Fprintf(out, "  StoragePools:  %s\n", strings.Join(storagePools, ", "))
	}
	if rq != nil {
		_, _ = fmt.Fprintf(out, "  ResourceQuota: %s\n", rq.Name)
		hard := rq.Status.Hard
		if len(hard) == 0 {
			hard = rq.Spec.Hard
		}
		renderResourceQuotaTable(out, hard, rq.Status.Used)
		return
	}
	renderConfiguredQuotaSpec(out, quotaSpec)
}

func hasConfiguredQuotaSpec(q v1.WorkspaceQuota) bool {
	return q.MaxPods > 0 || q.MaxCPU != nil || q.MaxMemory != nil ||
		q.MaxGPUs != nil || q.MaxStorage != nil || len(q.StorageClasses) > 0
}

func renderResourceQuotaTable(out io.Writer, hard, used corev1.ResourceList) {
	if len(hard) == 0 {
		_, _ = fmt.Fprintln(out, "  (no hard limits)")
		return
	}
	keys := make([]corev1.ResourceName, 0, len(hard))
	for k := range hard {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "  RESOURCE\tUSED\tHARD")
	for _, k := range keys {
		hardQty := hard[k]
		usedStr := "0"
		if uq, ok := used[k]; ok {
			usedStr = uq.String()
		}
		_, _ = fmt.Fprintf(tw, "  %s\t%s\t%s\n", string(k), usedStr, hardQty.String())
	}
	_ = tw.Flush()
}

func renderConfiguredQuotaSpec(out io.Writer, q v1.WorkspaceQuota) {
	if q.MaxPods > 0 {
		_, _ = fmt.Fprintf(out, "  MaxPods:       %d\n", q.MaxPods)
	}
	if q.MaxCPU != nil {
		_, _ = fmt.Fprintf(out, "  MaxCPU:        %s\n", q.MaxCPU.String())
	}
	if q.MaxMemory != nil {
		_, _ = fmt.Fprintf(out, "  MaxMemory:     %s\n", q.MaxMemory.String())
	}
	if q.MaxGPUs != nil {
		_, _ = fmt.Fprintf(out, "  MaxGPUs:       %d\n", *q.MaxGPUs)
	}
	if q.MaxStorage != nil {
		_, _ = fmt.Fprintf(out, "  MaxStorage:    %s\n", q.MaxStorage.String())
	}
	for _, sc := range q.StorageClasses {
		parts := make([]string, 0, 2)
		if sc.Storage != nil {
			parts = append(parts, "storage="+sc.Storage.String())
		}
		if sc.Volumes != nil {
			parts = append(parts, fmt.Sprintf("volumes=%d", *sc.Volumes))
		}
		if len(parts) > 0 {
			_, _ = fmt.Fprintf(out, "  StorageClass:  %s (%s)\n", sc.StorageClassName, strings.Join(parts, ", "))
		}
	}
}

func (s *Service) renderWorkspaceAccess(ws *v1.Workspace, na *v1.NamespaceAccess, now time.Time) {
	out := s.out()
	_, _ = fmt.Fprintln(out, "\nAccess:")

	delegate := (na != nil && na.Spec.DelegateIssuance) || (na == nil && ws.Spec.Access != nil && ws.Spec.Access.DelegateIssuance)
	if delegate {
		_, _ = fmt.Fprintln(out, "  DelegateIssuance: true")
	}

	if na != nil && len(na.Status.Accounts) > 0 {
		accounts := slices.Clone(na.Status.Accounts)
		slices.SortFunc(accounts, func(a, b v1.NamespaceAccessAccountStatus) int {
			return strings.Compare(a.Name, b.Name)
		})
		tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "  SUBJECT\tKIND\tROLE\tSTATE\tSERVICE_ACCOUNT\tEXPIRES")
		for _, acc := range accounts {
			kind := acc.Kind
			if kind == "" {
				kind = v1.AccessSubjectKindServiceAccount
			}
			_, _ = fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\t%s\t%s\n",
				acc.Name,
				kind,
				valueOrDash(acc.Role),
				valueOrDash(acc.State),
				valueOrDash(acc.ServiceAccount),
				formatSubjectExpiresAt(acc.ExpiresAt, now),
			)
		}
		_ = tw.Flush()
		return
	}

	var subjects []v1.NamespaceAccessSubject
	if na != nil && len(na.Spec.Subjects) > 0 {
		subjects = na.Spec.Subjects
	} else if ws.Spec.Access != nil && len(ws.Spec.Access.Subjects) > 0 {
		subjects = ws.Spec.Access.Subjects
	}
	if len(subjects) == 0 {
		if !delegate {
			_, _ = fmt.Fprintln(out, "  (not configured)")
		}
		return
	}

	sorted := slices.Clone(subjects)
	slices.SortFunc(sorted, func(a, b v1.NamespaceAccessSubject) int {
		return strings.Compare(a.Name, b.Name)
	})
	tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "  SUBJECT\tKIND\tROLE\tSTATE\tEXPIRES")
	for _, sub := range sorted {
		kind := sub.Kind
		if kind == "" {
			kind = v1.AccessSubjectKindServiceAccount
		}
		role := sub.Role
		if role == "" {
			role = "runner"
		}
		state := "Pending"
		if sub.Suspended {
			state = "Suspended"
		}
		_, _ = fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\t%s\n",
			sub.Name,
			kind,
			role,
			state,
			formatSubjectExpiresAt(sub.ExpiresAt, now),
		)
	}
	_ = tw.Flush()
}

func formatSubjectExpiresAt(expiresAt *metav1.Time, now time.Time) string {
	if expiresAt == nil || expiresAt.IsZero() {
		return "-"
	}
	ts := expiresAt.UTC().Format(time.RFC3339)
	if !expiresAt.After(now) {
		return ts + " (expired)"
	}
	return ts
}

func (s *Service) renderWorkspaceQueues(queues []v1.QueueStatus) {
	out := s.out()
	_, _ = fmt.Fprintln(out, "\nQueues:")
	if len(queues) == 0 {
		_, _ = fmt.Fprintln(out, "  (none)")
		return
	}
	tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "  QUEUE\tCLASS\tCLUSTER_QUEUE\tSTATE")
	for _, q := range queues {
		_, _ = fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\n",
			q.Name,
			valueOrDash(q.QueueClass),
			valueOrDash(q.ClusterQueue),
			valueOrDash(q.State),
		)
	}
	_ = tw.Flush()
}

func (s *Service) renderWorkspaceRegistry(reg *v1.WorkspaceRegistryStatus) {
	out := s.out()
	_, _ = fmt.Fprintln(out, "\nHarbor Registry:")
	if reg == nil {
		_, _ = fmt.Fprintln(out, "  (not configured)")
		return
	}
	_, _ = fmt.Fprintf(out, "  Phase:         %s\n", valueOrDash(reg.Phase))
	if reg.Project != "" {
		_, _ = fmt.Fprintf(out, "  Project:       %s\n", reg.Project)
	}
	if reg.OCIPrefix != "" {
		_, _ = fmt.Fprintf(out, "  OCI Prefix:    %s\n", reg.OCIPrefix)
	}
	if reg.PublicOCIPrefix != "" {
		_, _ = fmt.Fprintf(out, "  Public OCI:    %s\n", reg.PublicOCIPrefix)
	}
	if reg.StorageQuotaBytes != nil {
		_, _ = fmt.Fprintf(out, "  Storage Quota: %s\n", formatStorageQuotaBytes(reg.StorageQuotaBytes))
	}
	if reg.PullSecret != "" {
		_, _ = fmt.Fprintf(out, "  Pull Secret:   %s\n", reg.PullSecret)
	}
	if reg.PushSecret != "" {
		_, _ = fmt.Fprintf(out, "  Push Secret:   %s\n", reg.PushSecret)
	}
	if reg.ConsoleURL != "" {
		_, _ = fmt.Fprintf(out, "  Console URL:   %s\n", reg.ConsoleURL)
	}
	if reg.Message != "" {
		_, _ = fmt.Fprintf(out, "  Message:       %s\n", reg.Message)
	}
}

func (s *Service) renderWorkspaceObservability(obs *v1.WorkspaceObservabilityStatus) {
	out := s.out()
	_, _ = fmt.Fprintln(out, "\nObservability:")
	if obs == nil || (obs.MetricsURL == "" && obs.GrafanaURL == "" && obs.LogsURL == "" &&
		obs.CredentialsSecret == "" && obs.GrafanaLoginSecret == "") {
		_, _ = fmt.Fprintln(out, "  (not configured)")
		return
	}
	_, _ = fmt.Fprintf(out, "  Metrics URL:   %s\n", valueOrDash(obs.MetricsURL))
	if obs.GrafanaURL != "" && obs.GrafanaOrgID > 0 {
		_, _ = fmt.Fprintf(out, "  Grafana URL:   %s (orgId=%d)\n", obs.GrafanaURL, obs.GrafanaOrgID)
	} else {
		_, _ = fmt.Fprintf(out, "  Grafana URL:   %s\n", valueOrDash(obs.GrafanaURL))
	}
	_, _ = fmt.Fprintf(out, "  Logs URL:      %s\n", valueOrDash(obs.LogsURL))
	if obs.CredentialsSecret != "" {
		_, _ = fmt.Fprintf(out, "  Creds Secret:  %s\n", obs.CredentialsSecret)
	}
	if obs.GrafanaLoginSecret != "" {
		_, _ = fmt.Fprintf(out, "  Grafana Creds: %s\n", obs.GrafanaLoginSecret)
	}
}

func (s *Service) renderWorkspaceConditions(conditions []metav1.Condition) {
	out := s.out()
	_, _ = fmt.Fprintln(out, "\nConditions:")
	if len(conditions) == 0 {
		_, _ = fmt.Fprintln(out, "  (none)")
		return
	}
	tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "  TYPE\tSTATUS\tREASON\tMESSAGE")
	for _, c := range conditions {
		_, _ = fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\n",
			c.Type,
			string(c.Status),
			valueOrDash(c.Reason),
			valueOrDash(c.Message),
		)
	}
	_ = tw.Flush()
}

func workspaceReadyLabel(ws *v1.Workspace) string {
	cond := meta.FindStatusCondition(ws.Status.Conditions, v1.ConditionReady)
	if cond == nil {
		return "-"
	}
	return string(cond.Status)
}

func workspaceReadyDetail(ws *v1.Workspace) string {
	cond := meta.FindStatusCondition(ws.Status.Conditions, v1.ConditionReady)
	if cond == nil {
		return "Unknown"
	}
	if cond.Status == metav1.ConditionTrue {
		return string(cond.Status)
	}
	if cond.Message != "" {
		return fmt.Sprintf("%s (%s: %s)", cond.Status, valueOrDash(cond.Reason), cond.Message)
	}
	if cond.Reason != "" {
		return fmt.Sprintf("%s (%s)", cond.Status, cond.Reason)
	}
	return string(cond.Status)
}

func effectiveSuspendPolicy(policy v1.SuspendPolicy) v1.SuspendPolicy {
	if policy == v1.SuspendPolicyHoldAndDrain {
		return v1.SuspendPolicyHoldAndDrain
	}
	return v1.SuspendPolicyHold
}

func isWorkspaceEffectivelySuspended(ws *v1.Workspace) bool {
	return ws.Spec.Suspend || meta.IsStatusConditionTrue(ws.Status.Conditions, v1.ConditionExpired)
}

func workspaceSuspendedSummary(ws *v1.Workspace) string {
	if !isWorkspaceEffectivelySuspended(ws) {
		return "false"
	}
	if ws.Spec.SuspendPolicy == v1.SuspendPolicyHoldAndDrain {
		return "true (HoldAndDrain)"
	}
	return valueTrue
}

func formatQueuesSummary(queues []v1.QueueStatus) string {
	if len(queues) == 0 {
		return "-"
	}
	parts := make([]string, 0, len(queues))
	for _, q := range queues {
		if q.State != "" {
			parts = append(parts, fmt.Sprintf("%s(%s)", q.Name, q.State))
		} else {
			parts = append(parts, q.Name)
		}
	}
	return strings.Join(parts, ",")
}

func formatAllocatedGPUs(alloc map[string]int32) string {
	if len(alloc) == 0 {
		return "0"
	}
	keys := make([]string, 0, len(alloc))
	for k, v := range alloc {
		if v > 0 {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return "0"
	}
	slices.Sort(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, alloc[k]))
	}
	return strings.Join(parts, ",")
}

func workspaceRegistrySummary(reg *v1.WorkspaceRegistryStatus) string {
	if reg == nil || strings.TrimSpace(reg.Phase) == "" {
		return "-"
	}
	return reg.Phase
}

func formatExpiresAt(exp *metav1.Time, conditions []metav1.Condition, now time.Time) string {
	if exp == nil || exp.IsZero() {
		if meta.IsStatusConditionTrue(conditions, v1.ConditionExpired) {
			return statusExpired
		}
		return "-"
	}
	ts := exp.UTC().Format(time.RFC3339)
	if meta.IsStatusConditionTrue(conditions, v1.ConditionExpired) || !now.Before(exp.Time) {
		return ts + " (expired)"
	}
	return ts
}

func formatStorageQuotaBytes(b *int64) string {
	if b == nil {
		return "-"
	}
	if *b < 0 {
		return "unlimited"
	}
	return resource.NewQuantity(*b, resource.BinarySI).String()
}
