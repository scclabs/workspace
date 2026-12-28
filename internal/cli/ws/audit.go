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
	"encoding/csv"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/capacity"
	"github.com/scclabs/workspace/pkg/access"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// AuditOptions configures the compliance ledger export.
type AuditOptions struct {
	Format string
}

// AuditGuarantee is one guaranteed-GPU family entry in an audit row.
type AuditGuarantee struct {
	Family         string `json:"family"`
	GuaranteedGPUs int32  `json:"guaranteedGPUs"`
}

// AuditRow is one compliance ledger line covering a Workspace.
type AuditRow struct {
	Kind                 string           `json:"kind"`
	Name                 string           `json:"name"`
	Namespace            string           `json:"namespace,omitempty"`
	Suspended            bool             `json:"suspended"`
	Isolation            string           `json:"isolation"`
	EgressMode           string           `json:"egressMode,omitempty"`
	PodSecurity          string           `json:"podSecurity,omitempty"`
	Guarantees           []AuditGuarantee `json:"guarantees,omitempty"`
	SpotBorrow           string           `json:"spotBorrow,omitempty"`
	ExpiresAt            string           `json:"expiresAt,omitempty"`
	AgentAccess          string           `json:"agentAccess,omitempty"`
	AccessSubjects       int              `json:"accessSubjects"`
	AccessActive         int              `json:"accessActive"`
	AccessEarliestExpiry string           `json:"accessEarliestExpiry,omitempty"`
	RegistryPhase        string           `json:"registryPhase,omitempty"`
	Conditions           []string         `json:"conditions,omitempty"`
}

// AuditReport is the structured compliance ledger.
type AuditReport struct {
	GeneratedAt time.Time  `json:"generatedAt"`
	Rows        []AuditRow `json:"rows"`
	Anomalies   int        `json:"anomalies"`
}

// Audit exports a cluster-wide compliance ledger.
func (s *Service) Audit(ctx context.Context, opts AuditOptions) error {
	format := strings.ToLower(strings.TrimSpace(opts.Format))
	switch format {
	case "", outputFormatTable, outputFormatText, outputFormatJSON, outputFormatYAML, "csv":
	default:
		return fmt.Errorf("unsupported format %q: expected table, json, yaml, or csv", opts.Format)
	}
	report, err := s.ComputeAudit(ctx)
	if err != nil {
		return err
	}
	switch format {
	case "", outputFormatTable, outputFormatText:
		return s.renderAuditTable(report)
	case outputFormatJSON, outputFormatYAML:
		return writeStructuredOutput(s.out(), format, report)
	case "csv":
		return s.renderAuditCSV(report)
	default:
		return fmt.Errorf("unsupported format %q: expected table, json, yaml, or csv", opts.Format)
	}
}

type auditSnapshot struct {
	workspaces    []v1.Workspace
	namespaces    map[string]*corev1.Namespace
	saByWorkspace map[string][]access.SubjectRecord
	rbByNamespace map[string][]access.SubjectRecord
}

func resolveTenantSAStatus(sa *corev1.ServiceAccount, now time.Time) string {
	if sa.Annotations[naming.AnnotationSuspended] == valueTrue {
		return access.StatusSuspended
	}
	if sa.Annotations[naming.AnnotationAccessFrozen] == valueTrue {
		return access.StatusFrozen
	}
	if exp := sa.Annotations[naming.AnnotationExpiresAt]; exp != "" {
		if t, parseErr := time.Parse(time.RFC3339, exp); parseErr == nil && !now.Before(t) {
			return access.StatusExpired
		}
	}
	return access.StatusActive
}

func (s *Service) collectAuditSnapshot(ctx context.Context, now time.Time) (*auditSnapshot, error) {
	wsList, err := s.listWorkspaces(ctx)
	if err != nil && !isResourceMissingErr(err) {
		return nil, fmt.Errorf("list Workspaces: %w", err)
	}
	var workspaces []v1.Workspace
	if wsList != nil {
		workspaces = wsList.Items
	}
	nsList, err := s.Clients.Kube.CoreV1().Namespaces().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list Namespaces: %w", err)
	}
	snap := &auditSnapshot{
		workspaces:    workspaces,
		namespaces:    make(map[string]*corev1.Namespace, len(nsList.Items)),
		saByWorkspace: make(map[string][]access.SubjectRecord),
		rbByNamespace: make(map[string][]access.SubjectRecord),
	}
	for i := range nsList.Items {
		snap.namespaces[nsList.Items[i].Name] = &nsList.Items[i]
	}

	// Batch-list managed tenant ServiceAccounts once instead of per-Workspace N+1 calls.
	accNS := strings.TrimSpace(s.AccountsNS)
	if accNS == "" {
		accNS = naming.AccountsNamespace
	}
	saSel, err := labels.ValidatedSelectorFromSet(labels.Set{
		naming.LabelManagedBy:    naming.ManagedBy,
		naming.LabelIdentityTier: naming.IdentityTierTenant,
	})
	if err != nil {
		return nil, fmt.Errorf("build tenant ServiceAccount selector: %w", err)
	}
	saList, saErr := s.Clients.Kube.CoreV1().ServiceAccounts(accNS).List(ctx, metav1.ListOptions{
		LabelSelector: saSel.String(),
	})
	if saErr != nil {
		return nil, fmt.Errorf("list tenant ServiceAccounts in %s: %w", accNS, saErr)
	}
	nsToWorkspace := make(map[string]string, len(workspaces))
	for i := range workspaces {
		if targetNS := strings.TrimSpace(workspaces[i].Status.Namespace); targetNS != "" {
			if nsObj := snap.namespaces[targetNS]; nsObj != nil && nsObj.Labels[naming.LabelWorkspace] == workspaces[i].Name {
				nsToWorkspace[targetNS] = workspaces[i].Name
			}
		}
	}
	for i := range saList.Items {
		sa := &saList.Items[i]
		wsName := sa.Labels[naming.LabelWorkspace]
		if wsName == "" {
			wsName = nsToWorkspace[sa.Labels[naming.LabelAccessNamespace]]
		}
		if wsName == "" {
			continue
		}
		status := resolveTenantSAStatus(sa, now)
		snap.saByWorkspace[wsName] = append(snap.saByWorkspace[wsName], access.SubjectRecord{
			Name:           sa.Name,
			Kind:           access.KindServiceAccount,
			Subject:        sa.Annotations[naming.AnnotationSubject],
			Namespace:      sa.Labels[naming.LabelAccessNamespace],
			Workspace:      wsName,
			Role:           sa.Labels[naming.LabelAccessRole],
			Status:         status,
			ServiceAccount: sa.Name,
			ExpiresAt:      sa.Annotations[naming.AnnotationExpiresAt],
			CreatedAt:      sa.CreationTimestamp.Time,
		})
	}

	// Batch-list managed external-subject RoleBindings cluster-wide once.
	rbSel, err := labels.ValidatedSelectorFromSet(labels.Set{
		naming.LabelManagedBy: naming.ManagedBy,
	})
	if err != nil {
		return nil, fmt.Errorf("build tenant RoleBinding selector: %w", err)
	}
	rbList, rbErr := s.Clients.Kube.RbacV1().RoleBindings(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
		LabelSelector: rbSel.String(),
	})
	if rbErr != nil {
		return nil, fmt.Errorf("list tenant RoleBindings: %w", rbErr)
	}
	for i := range rbList.Items {
		rb := &rbList.Items[i]
		kind := rb.Labels[naming.LabelSubjectKind]
		if kind != access.KindUser && kind != access.KindGroup {
			continue
		}
		subj := rb.Annotations[naming.AnnotationSubject]
		if subj == "" && len(rb.Subjects) > 0 {
			subj = rb.Subjects[0].Name
		}
		status := access.StatusActive
		exp := rb.Annotations[naming.AnnotationExpiresAt]
		if rb.Annotations[naming.AnnotationAccessFrozen] == valueTrue {
			status = access.StatusFrozen
		} else if exp != "" {
			if t, parseErr := time.Parse(time.RFC3339, exp); parseErr == nil && !now.Before(t) {
				status = access.StatusExpired
			}
		}
		snap.rbByNamespace[rb.Namespace] = append(snap.rbByNamespace[rb.Namespace], access.SubjectRecord{
			Name:        rb.Name,
			Kind:        kind,
			Subject:     subj,
			Namespace:   rb.Namespace,
			Workspace:   rb.Labels[naming.LabelWorkspace],
			Role:        rb.Labels[naming.LabelAccessRole],
			Status:      status,
			RoleBinding: rb.Name,
			ExpiresAt:   exp,
			CreatedAt:   rb.CreationTimestamp.Time,
		})
	}

	return snap, nil
}

// ComputeAudit gathers every Workspace into a deterministic compliance ledger.
func (s *Service) ComputeAudit(ctx context.Context) (*AuditReport, error) {
	now := s.now()
	snap, err := s.collectAuditSnapshot(ctx, now)
	if err != nil {
		return nil, err
	}
	cfg, cfgErr := s.loadPlatformConfigOrDefault(ctx)
	if cfgErr != nil {
		_, _ = fmt.Fprintf(s.errOut(), "Warning: failed to load platform config (%v); using defaults\n", cfgErr)
	}
	var (
		nsPrefix   string
		computeCfg platform.ComputeConfig
	)
	// A Workspace that omits spec.network is reconciled as the platform-default isolation, unless
	// the platform restored the legacy network.omitSpecPolicy=disabled behaviour.
	omittedNetworkProjects := true
	if cfg != nil {
		nsPrefix = cfg.NamespacePrefix
		computeCfg = cfg.Compute
		omittedNetworkProjects = cfg.Network.EffectiveOmitSpecPolicy() != platform.NetworkOmitSpecDisabled
	}
	namespaces := snap.namespaces

	rows := make([]AuditRow, 0, len(snap.workspaces))
	for i := range snap.workspaces {
		ws := &snap.workspaces[i]
		ns := workspaceTargetNamespaceWithPrefix(ws, nsPrefix)
		var ownedNS *corev1.Namespace
		if nsObj := namespaces[ns]; nsObj != nil && nsObj.Labels[naming.LabelWorkspace] == ws.Name {
			ownedNS = nsObj
		}
		egressMode := string(ws.EffectiveNetwork().EffectiveEgressMode())
		row := AuditRow{
			Kind:        "Workspace",
			Name:        ws.Name,
			Namespace:   ns,
			Suspended:   isWorkspaceEffectivelySuspended(ws, now),
			Isolation:   auditIsolation(ws, ownedNS, omittedNetworkProjects),
			EgressMode:  egressMode,
			PodSecurity: auditPodSecurity(ownedNS),
			ExpiresAt:   formatAuditTime(ws.Spec.ExpiresAt),
			AgentAccess: string(ws.EffectiveAgentAccessMode()),
			Conditions:  auditAbnormalConditions("Workspace", ws.Status.Conditions),
		}
		if ws.Status.Registry != nil {
			row.RegistryPhase = ws.Status.Registry.Phase
		}
		if ownedNS != nil && ownedNS.Labels[naming.LabelSecurityPolicy] != naming.SecurityPolicyEnforce {
			if ws.Spec.AdoptExistingNamespace {
				row.Conditions = append(row.Conditions, "Workspace/SecurityPolicy: AdoptedWithoutSecurityPolicy")
			} else {
				row.Conditions = append(row.Conditions, "Workspace/SecurityPolicy: MissingSecurityPolicy")
			}
			if ws.EffectiveAgentAccessMode() == v1.AgentAccessModeRunner {
				row.Conditions = append(row.Conditions, "Workspace/AgentAccess: AgentRunnerWithoutSecurityPolicy")
			}
			slices.Sort(row.Conditions)
		}
		if capacity.EffectiveReservedEnabled(ws, computeCfg) {
			row.Guarantees = auditGuarantees(ws.Spec.Compute.Reserved.Quotas)
		}
		row.SpotBorrow = auditSpot(ws, computeCfg)
		recs := snap.saByWorkspace[ws.Name]
		if ownedNS != nil {
			if rbs := snap.rbByNamespace[ns]; len(rbs) > 0 {
				combined := make([]access.SubjectRecord, 0, len(recs)+len(rbs))
				combined = append(combined, recs...)
				for _, rb := range rbs {
					if rb.Workspace == "" || rb.Workspace == ws.Name {
						combined = append(combined, rb)
					}
				}
				recs = combined
			}
		}
		row.AccessSubjects, row.AccessActive, row.AccessEarliestExpiry = auditAccessRecords(recs, now)
		rows = append(rows, row)
	}

	slices.SortFunc(rows, func(a, b AuditRow) int {
		if a.Kind != b.Kind {
			return strings.Compare(a.Kind, b.Kind)
		}
		if a.Namespace != b.Namespace {
			return strings.Compare(a.Namespace, b.Namespace)
		}
		return strings.Compare(a.Name, b.Name)
	})

	report := &AuditReport{GeneratedAt: now.UTC(), Rows: rows}
	for i := range rows {
		if auditRowAnomalous(&rows[i]) {
			report.Anomalies++
		}
	}
	return report, nil
}

// isolationIsolated and isolationShared are the two east-west isolation values
// shown in the audit report's isolation column.
const (
	isolationIsolated = "Isolated"
	isolationShared   = "Shared"
)

// auditIsolation resolves east-west isolation from the actual namespace label
// first (what the network controller enforces), falling back to spec when the
// namespace is absent. An omitted spec.network projects the platform-default
// isolation, so it reports Isolated unless the platform restored the legacy
// network.omitSpecPolicy=disabled behaviour (omittedNetworkProjects=false).
func auditIsolation(ws *v1.Workspace, ns *corev1.Namespace, omittedNetworkProjects bool) string {
	if ns != nil {
		if ns.Labels[naming.LabelNetworkIsolated] == valueTrue {
			return isolationIsolated
		}
		return isolationShared
	}
	if ws == nil {
		return "-"
	}
	if ws.Spec.Network == nil && !omittedNetworkProjects {
		return isolationShared
	}
	if ws.EffectiveNetwork().IsolatesCrossWorkspace() {
		return isolationIsolated
	}
	return isolationShared
}

// auditPodSecurity reads the enforced Pod Security Admission level.
func auditPodSecurity(ns *corev1.Namespace) string {
	if ns == nil {
		return ""
	}
	if level := strings.TrimSpace(ns.Labels["pod-security.kubernetes.io/enforce"]); level != "" {
		return level
	}
	return "-"
}

// auditGuarantees renders reserved quotas per hardware family.
func auditGuarantees(cq []v1.WorkspaceReservedQuota) []AuditGuarantee {
	if len(cq) == 0 {
		return nil
	}
	out := make([]AuditGuarantee, 0, len(cq))
	for _, g := range cq {
		out = append(out, AuditGuarantee{
			Family:         naming.FlavorName(normalizeSimulatedGPUModel(g.GPUModel), g.RDMA),
			GuaranteedGPUs: g.GPUs,
		})
	}
	slices.SortFunc(out, func(a, b AuditGuarantee) int { return strings.Compare(a.Family, b.Family) })
	return out
}

// auditSpot summarizes opportunistic Spot quota aligned with capacity.EffectiveSpotEnabled.
func auditSpot(ws *v1.Workspace, computeCfg platform.ComputeConfig) string {
	if ws == nil || ws.Spec.Compute == nil {
		return ""
	}
	if !capacity.EffectiveSpotEnabled(ws, computeCfg) {
		if ws.Spec.Compute.Spot != nil && ws.Spec.Compute.Spot.Enabled != nil && !*ws.Spec.Compute.Spot.Enabled {
			return "disabled"
		}
		return ""
	}
	spot := ws.Spec.Compute.Spot
	if spot == nil || len(spot.BorrowLimitByFamily) == 0 {
		return "enabled"
	}
	families := make([]string, 0, len(spot.BorrowLimitByFamily))
	for family := range spot.BorrowLimitByFamily {
		families = append(families, family)
	}
	slices.Sort(families)
	parts := make([]string, 0, len(families))
	for _, family := range families {
		parts = append(parts, fmt.Sprintf("%s:%d", sanitizeTableCell(family), spot.BorrowLimitByFamily[family]))
	}
	return strings.Join(parts, ",")
}

// auditAccessRecords counts native Tier 2 subjects and reports the earliest access expiry.
func auditAccessRecords(records []access.SubjectRecord, now time.Time) (subjects, active int, earliest string) {
	subjects = len(records)
	var earliestTime time.Time
	for i := range records {
		rec := records[i]
		if rec.Status != access.StatusActive {
			continue
		}
		active++
		if rec.ExpiresAt != "" {
			if t, err := time.Parse(time.RFC3339, rec.ExpiresAt); err == nil && t.After(now) {
				if earliestTime.IsZero() || t.Before(earliestTime) {
					earliestTime = t
				}
			}
		}
	}
	if !earliestTime.IsZero() {
		earliest = earliestTime.UTC().Format(time.RFC3339)
	}
	return subjects, active, earliest
}

// auditAbnormalConditions renders conditions that are not healthy.
func auditAbnormalConditions(prefix string, conditions []metav1.Condition) []string {
	out := make([]string, 0, len(conditions))
	for i := range conditions {
		cond := &conditions[i]
		switch cond.Type {
		case v1.ConditionExpired, naming.ConditionRetentionExpired:
			if cond.Status != metav1.ConditionTrue {
				continue
			}
		default:
			if cond.Status == metav1.ConditionTrue &&
				cond.Reason != reasonDegradedNoCilium &&
				cond.Reason != reasonDegradedUnprotectedPodNetns {
				continue
			}
		}
		out = append(out, fmt.Sprintf("%s/%s: %s", prefix, cond.Type, cond.Reason))
	}
	slices.Sort(out)
	return out
}

// formatAuditTime renders an optional timestamp in a stable form.
func formatAuditTime(t *metav1.Time) string {
	if t == nil || t.Time.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

// auditRowAnomalous reports whether a row needs operator attention.
func auditRowAnomalous(row *AuditRow) bool {
	return len(row.Conditions) > 0
}

// auditHeaders is the shared table/CSV header.
var auditHeaders = []string{
	"KIND", "NAME", "NAMESPACE", "SUSPENDED", "ISOLATION", "PSA", "GUARANTEED",
	"SPOT_BORROW", "EXPIRES", "ACCESS", "CONDITIONS",
}

// auditCells flattens one row into the shared column order.
func auditCells(row *AuditRow) []string {
	guaranteed := make([]string, 0, len(row.Guarantees))
	for _, g := range row.Guarantees {
		guaranteed = append(guaranteed, fmt.Sprintf("%s:%d", g.Family, g.GuaranteedGPUs))
	}
	accessStr := "-"
	if row.AccessSubjects > 0 || row.AccessActive > 0 {
		accessStr = fmt.Sprintf("%d/%d", row.AccessActive, row.AccessSubjects)
		if row.AccessEarliestExpiry != "" {
			accessStr += " until " + row.AccessEarliestExpiry
		}
	}
	conditions := "-"
	if len(row.Conditions) > 0 {
		conditions = strings.Join(row.Conditions, "; ")
	}
	return []string{
		row.Kind,
		row.Name,
		valueOrDash(row.Namespace),
		strconv.FormatBool(row.Suspended),
		row.Isolation,
		valueOrDash(row.PodSecurity),
		valueOrDash(strings.Join(guaranteed, ",")),
		valueOrDash(row.SpotBorrow),
		valueOrDash(row.ExpiresAt),
		accessStr,
		conditions,
	}
}

func sanitizeTableCell(s string) string {
	if !strings.ContainsAny(s, "\t\r\n") {
		return s
	}
	return strings.NewReplacer("\t", " ", "\r", " ", "\n", " ").Replace(s)
}

// sanitizeCSVCell neutralizes spreadsheet formula injection (CWE-1236) by prefixing
// a leading apostrophe to cells starting with =, +, -, @, tab, or CR (preserving
// the bare "-" placeholder).
func sanitizeCSVCell(s string) string {
	if s == "" || s == "-" {
		return s
	}
	switch s[0] {
	case '=', '+', '-', '@', '\t', '\r':
		return "'" + s
	}
	if trimmed := strings.TrimLeft(s, " \t\r\n"); trimmed != "" {
		switch trimmed[0] {
		case '=', '+', '-', '@':
			return "'" + s
		}
	}
	return s
}

// renderAuditTable prints the human-readable compliance ledger.
func (s *Service) renderAuditTable(report *AuditReport) error {
	out := s.out()
	if _, err := fmt.Fprintf(out, "Compliance ledger: %d object(s), %d anomaly(ies)\n\n", len(report.Rows), report.Anomalies); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, strings.Join(auditHeaders, "\t")); err != nil {
		return err
	}
	for i := range report.Rows {
		cells := auditCells(&report.Rows[i])
		for j := range cells {
			cells[j] = sanitizeTableCell(cells[j])
		}
		if _, err := fmt.Fprintln(tw, strings.Join(cells, "\t")); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// renderAuditCSV prints the ledger as RFC 4180 CSV for spreadsheet imports.
func (s *Service) renderAuditCSV(report *AuditReport) error {
	w := csv.NewWriter(s.out())
	if err := w.Write(auditHeaders); err != nil {
		return err
	}
	for i := range report.Rows {
		cells := auditCells(&report.Rows[i])
		for j := range cells {
			cells[j] = sanitizeCSVCell(cells[j])
		}
		if err := w.Write(cells); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}
