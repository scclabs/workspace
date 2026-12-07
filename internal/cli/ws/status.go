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
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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
	s.renderWorkspaceRegistry(ws.Status.Registry)
	s.renderWorkspaceObservability(ws.Status.Observability)
	s.renderWorkspaceConditions(ws.Status.Conditions)
	return nil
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
