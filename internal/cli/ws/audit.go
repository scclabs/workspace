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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

const (
	auditRobotOK       = "ok"
	auditRobotExpiring = "expiring"
	auditRobotExpired  = "expired"
	auditRobotUnknown  = "unknown"
	// auditRobotWarnWindow mirrors the doctor warning window for robot rotation.
	auditRobotWarnWindow = 7 * 24 * time.Hour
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

// AuditRow is one compliance ledger line covering a Workspace or a standalone
// Namespace* CR.
type AuditRow struct {
	Kind                 string           `json:"kind"`
	Name                 string           `json:"name"`
	Namespace            string           `json:"namespace,omitempty"`
	ManagedBy            string           `json:"managedBy,omitempty"`
	Suspended            bool             `json:"suspended"`
	Isolation            string           `json:"isolation"`
	EgressMode           string           `json:"egressMode,omitempty"`
	PodSecurity          string           `json:"podSecurity,omitempty"`
	Guarantees           []AuditGuarantee `json:"guarantees,omitempty"`
	SpotBorrow           string           `json:"spotBorrow,omitempty"`
	ExpiresAt            string           `json:"expiresAt,omitempty"`
	AccessSubjects       int              `json:"accessSubjects"`
	AccessActive         int              `json:"accessActive"`
	AccessEarliestExpiry string           `json:"accessEarliestExpiry,omitempty"`
	Registry             string           `json:"registry,omitempty"`
	RobotExpiresAt       string           `json:"robotExpiresAt,omitempty"`
	RobotState           string           `json:"robotState,omitempty"`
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
	report, err := s.ComputeAudit(ctx)
	if err != nil {
		return err
	}
	switch strings.ToLower(strings.TrimSpace(opts.Format)) {
	case "", outputFormatTable, outputFormatText:
		return s.renderAuditTable(report)
	case outputFormatJSON, outputFormatYAML:
		return writeStructuredOutput(s.out(), strings.ToLower(strings.TrimSpace(opts.Format)), report)
	case "csv":
		return s.renderAuditCSV(report)
	default:
		return fmt.Errorf("unsupported format %q: expected table, json, or csv", opts.Format)
	}
}

type auditSnapshot struct {
	workspaces []v1.Workspace
	queueList  []v1.NamespaceQueue
	quotaList  []v1.NamespaceQuota
	netList    []v1.NamespaceNetwork
	accessList []v1.NamespaceAccess
	namespaces map[string]*corev1.Namespace
	queues     map[string]*v1.NamespaceQueue
	accesses   map[string]*v1.NamespaceAccess
	registries map[string]*v1.NamespaceRegistry
}

func (s *Service) collectAuditSnapshot(ctx context.Context) (*auditSnapshot, error) {
	ctrlClient, err := s.requireCtrlClient()
	if err != nil {
		return nil, err
	}
	var wsList v1.WorkspaceList
	if err := ctrlClient.List(ctx, &wsList); err != nil && !meta.IsNoMatchError(err) {
		return nil, fmt.Errorf("list Workspaces: %w", err)
	}
	var queueList v1.NamespaceQueueList
	if err := ctrlClient.List(ctx, &queueList); err != nil && !meta.IsNoMatchError(err) {
		return nil, fmt.Errorf("list NamespaceQueues: %w", err)
	}
	var quotaList v1.NamespaceQuotaList
	if err := ctrlClient.List(ctx, &quotaList); err != nil && !meta.IsNoMatchError(err) {
		return nil, fmt.Errorf("list NamespaceQuotas: %w", err)
	}
	var networkList v1.NamespaceNetworkList
	if err := ctrlClient.List(ctx, &networkList); err != nil && !meta.IsNoMatchError(err) {
		return nil, fmt.Errorf("list NamespaceNetworks: %w", err)
	}
	var accessList v1.NamespaceAccessList
	if err := ctrlClient.List(ctx, &accessList); err != nil && !meta.IsNoMatchError(err) {
		return nil, fmt.Errorf("list NamespaceAccesses: %w", err)
	}
	var registryList v1.NamespaceRegistryList
	if err := ctrlClient.List(ctx, &registryList); err != nil && !meta.IsNoMatchError(err) {
		return nil, fmt.Errorf("list NamespaceRegistries: %w", err)
	}
	nsList, err := s.Clients.Kube.CoreV1().Namespaces().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list Namespaces: %w", err)
	}
	snap := &auditSnapshot{
		workspaces: wsList.Items,
		queueList:  queueList.Items,
		quotaList:  quotaList.Items,
		netList:    networkList.Items,
		accessList: accessList.Items,
		namespaces: make(map[string]*corev1.Namespace, len(nsList.Items)),
		queues:     make(map[string]*v1.NamespaceQueue, len(queueList.Items)),
		accesses:   make(map[string]*v1.NamespaceAccess, len(accessList.Items)),
		registries: make(map[string]*v1.NamespaceRegistry, len(registryList.Items)),
	}
	for i := range nsList.Items {
		snap.namespaces[nsList.Items[i].Name] = &nsList.Items[i]
	}
	for i := range queueList.Items {
		snap.queues[queueList.Items[i].Name] = &queueList.Items[i]
	}
	for i := range accessList.Items {
		snap.accesses[accessList.Items[i].Name] = &accessList.Items[i]
	}
	for i := range registryList.Items {
		snap.registries[registryList.Items[i].Namespace] = &registryList.Items[i]
	}
	return snap, nil
}

// ComputeAudit gathers every Workspace plus standalone Namespace* CRs into a
// deterministic compliance ledger.
func (s *Service) ComputeAudit(ctx context.Context) (*AuditReport, error) {
	snap, err := s.collectAuditSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	namespaces := snap.namespaces
	queues := snap.queues
	accesses := snap.accesses
	registries := snap.registries

	now := s.now()
	rows := make([]AuditRow, 0, len(snap.workspaces)+len(queues))
	managed := make(map[string]string, len(snap.workspaces))
	for i := range snap.workspaces {
		ws := &snap.workspaces[i]
		ns := workspaceTargetNamespace(ws)
		if ns != "" {
			managed[ns] = ws.Name
		}
		row := AuditRow{
			Kind:        "Workspace",
			Name:        ws.Name,
			Namespace:   ns,
			Suspended:   isWorkspaceEffectivelySuspended(ws),
			Isolation:   auditIsolation(ws, namespaces[ns]),
			EgressMode:  string(ws.Spec.Network.EgressMode),
			PodSecurity: auditPodSecurity(namespaces[ns]),
			ExpiresAt:   formatAuditTime(ws.Spec.ExpiresAt),
			Conditions:  auditAbnormalConditions("Workspace", ws.Status.Conditions),
		}
		if q := queues[ns]; q != nil {
			row.Guarantees = auditGuarantees(q.Spec.Guarantees)
			row.SpotBorrow = auditSpot(q.Spec.Spot)
			row.Suspended = row.Suspended || q.Spec.Suspend
		} else if ws.Spec.Compute != nil {
			row.Guarantees = auditGuarantees(ws.Spec.Compute.Guarantees)
			row.SpotBorrow = auditSpot(ws.Spec.Compute.Spot)
		}
		if a := accesses[ns]; a != nil {
			row.AccessSubjects, row.AccessActive, row.AccessEarliestExpiry = auditAccess(a, now)
		}
		s.auditRegistry(ctx, ns, ws.Status.Registry, registries[ns], now, &row)
		rows = append(rows, row)
	}

	for i := range snap.queueList {
		q := &snap.queueList[i]
		if _, ok := managed[q.Name]; ok {
			continue
		}
		row := AuditRow{
			Kind:        "NamespaceQueue",
			Name:        q.Name,
			Namespace:   q.Name,
			Suspended:   q.Spec.Suspend,
			Isolation:   auditIsolation(nil, namespaces[q.Name]),
			PodSecurity: auditPodSecurity(namespaces[q.Name]),
			Guarantees:  auditGuarantees(q.Spec.Guarantees),
			SpotBorrow:  auditSpot(q.Spec.Spot),
			Conditions:  auditAbnormalConditions("NamespaceQueue", q.Status.Conditions),
		}
		if a := accesses[q.Name]; a != nil {
			row.AccessSubjects, row.AccessActive, row.AccessEarliestExpiry = auditAccess(a, now)
		}
		s.auditRegistry(ctx, q.Name, nil, registries[q.Name], now, &row)
		rows = append(rows, row)
	}
	for i := range snap.quotaList {
		q := &snap.quotaList[i]
		if _, ok := managed[q.Name]; ok {
			continue
		}
		rows = append(rows, AuditRow{
			Kind:        "NamespaceQuota",
			Name:        q.Name,
			Namespace:   q.Name,
			Suspended:   q.Spec.Suspend,
			Isolation:   auditIsolation(nil, namespaces[q.Name]),
			PodSecurity: auditPodSecurity(namespaces[q.Name]),
			Conditions:  auditAbnormalConditions("NamespaceQuota", q.Status.Conditions),
		})
	}
	for i := range snap.netList {
		n := &snap.netList[i]
		if _, ok := managed[n.Name]; ok {
			continue
		}
		rows = append(rows, AuditRow{
			Kind:        "NamespaceNetwork",
			Name:        n.Name,
			Namespace:   n.Name,
			Isolation:   auditIsolation(nil, namespaces[n.Name]),
			EgressMode:  string(n.Spec.EgressMode),
			PodSecurity: auditPodSecurity(namespaces[n.Name]),
			Conditions:  auditAbnormalConditions("NamespaceNetwork", n.Status.Conditions),
		})
	}
	for i := range snap.accessList {
		a := &snap.accessList[i]
		if _, ok := managed[a.Name]; ok {
			continue
		}
		subjects, active, earliest := auditAccess(a, now)
		rows = append(rows, AuditRow{
			Kind:                 "NamespaceAccess",
			Name:                 a.Name,
			Namespace:            a.Name,
			Isolation:            auditIsolation(nil, namespaces[a.Name]),
			PodSecurity:          auditPodSecurity(namespaces[a.Name]),
			AccessSubjects:       subjects,
			AccessActive:         active,
			AccessEarliestExpiry: earliest,
			Conditions:           auditAbnormalConditions("NamespaceAccess", a.Status.Conditions),
		})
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

// auditRegistry fills registry phase and Harbor robot expiry for one namespace.
func (s *Service) auditRegistry(
	ctx context.Context,
	ns string,
	wsReg *v1.WorkspaceRegistryStatus,
	nr *v1.NamespaceRegistry,
	now time.Time,
	row *AuditRow,
) {
	secretName := ""
	if wsReg != nil && wsReg.Phase != "" && wsReg.Phase != statusDisabled {
		row.Registry = wsReg.Phase
		secretName = wsReg.PullSecret
	} else if nr != nil && nr.Status.Phase != "" && nr.Status.Phase != statusDisabled {
		row.Registry = nr.Status.Phase
		secretName = nr.Status.PullSecret
	}
	if ns == "" || row.Registry == "" {
		return
	}
	if secretName == "" {
		secretName = naming.RegistryPullSecretName
	}
	sec, err := s.Clients.Kube.CoreV1().Secrets(ns).Get(ctx, secretName, metav1.GetOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			row.Conditions = append(row.Conditions, fmt.Sprintf("Registry: pull Secret read failed (%v)", err))
		}
		return
	}
	rawExp := strings.TrimSpace(sec.Annotations[naming.AnnotationRobotExpiresAt])
	if rawExp == "" {
		return
	}
	exp, err := time.Parse(time.RFC3339, rawExp)
	if err != nil {
		row.Conditions = append(row.Conditions, fmt.Sprintf("Registry: unparseable robot expiry %q", rawExp))
		return
	}
	row.RobotExpiresAt = exp.UTC().Format(time.RFC3339)
	switch {
	case !exp.After(now):
		row.RobotState = auditRobotExpired
	case exp.Before(now.Add(auditRobotWarnWindow)):
		row.RobotState = auditRobotExpiring
	default:
		row.RobotState = auditRobotOK
	}
}

// auditIsolation resolves east-west isolation from the Workspace spec or the
// namespace label, which is what the network controller actually enforces.
func auditIsolation(ws *v1.Workspace, ns *corev1.Namespace) string {
	if ns != nil {
		if ns.Labels[naming.LabelNetworkIsolated] == valueTrue {
			return "Isolated"
		}
	}
	if ws != nil && ws.Spec.Network.IsolateCrossWorkspace != nil {
		if *ws.Spec.Network.IsolateCrossWorkspace {
			return "Isolated"
		}
		return "Shared"
	}
	if ns != nil {
		return "Shared"
	}
	return "-"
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

// auditGuarantees renders guaranteed quotas per hardware family.
func auditGuarantees(cq []v1.WorkspaceComputeQuota) []AuditGuarantee {
	if len(cq) == 0 {
		return nil
	}
	out := make([]AuditGuarantee, 0, len(cq))
	for _, g := range cq {
		out = append(out, AuditGuarantee{
			Family:         naming.FlavorName(normalizeSimulatedGPUModel(g.GPUModel), g.RDMA),
			GuaranteedGPUs: g.GuaranteedGPUs,
		})
	}
	slices.SortFunc(out, func(a, b AuditGuarantee) int { return strings.Compare(a.Family, b.Family) })
	return out
}

// auditSpot summarizes opportunistic Spot quota.
func auditSpot(spot *v1.WorkspaceSpotQuota) string {
	if spot == nil {
		return ""
	}
	if len(spot.BorrowLimitByFamily) == 0 {
		return "enabled"
	}
	families := make([]string, 0, len(spot.BorrowLimitByFamily))
	for family := range spot.BorrowLimitByFamily {
		families = append(families, family)
	}
	slices.Sort(families)
	parts := make([]string, 0, len(families))
	for _, family := range families {
		parts = append(parts, fmt.Sprintf("%s:%d", family, spot.BorrowLimitByFamily[family]))
	}
	return strings.Join(parts, ",")
}

// auditAccess counts declared subjects and reports the earliest access expiry.
func auditAccess(a *v1.NamespaceAccess, now time.Time) (subjects, active int, earliest string) {
	subjects = len(a.Spec.Subjects)
	var earliestTime time.Time
	for i := range a.Spec.Subjects {
		sub := a.Spec.Subjects[i]
		if sub.Suspended {
			continue
		}
		if sub.ExpiresAt != nil && !sub.ExpiresAt.After(now) {
			continue
		}
		active++
		if sub.ExpiresAt != nil && (earliestTime.IsZero() || sub.ExpiresAt.Time.Before(earliestTime)) {
			earliestTime = sub.ExpiresAt.Time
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
		case v1.ConditionExpired, naming.ConditionRetentionExpired, naming.ConditionBudgetWarning:
			if cond.Status != metav1.ConditionTrue {
				continue
			}
		default:
			if cond.Status == metav1.ConditionTrue {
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
	switch row.RobotState {
	case auditRobotExpired, auditRobotExpiring:
		return true
	}
	return len(row.Conditions) > 0
}

// auditHeaders is the shared table/CSV header.
var auditHeaders = []string{
	"KIND", "NAME", "NAMESPACE", "SUSPENDED", "ISOLATION", "PSA", "GUARANTEED",
	"SPOT_BORROW", "EXPIRES", "ACCESS", "ROBOT_EXPIRES", "CONDITIONS",
}

// auditCells flattens one row into the shared column order.
func auditCells(row *AuditRow) []string {
	guaranteed := make([]string, 0, len(row.Guarantees))
	for _, g := range row.Guarantees {
		guaranteed = append(guaranteed, fmt.Sprintf("%s:%d", g.Family, g.GuaranteedGPUs))
	}
	access := "-"
	if row.AccessSubjects > 0 || row.AccessActive > 0 {
		access = fmt.Sprintf("%d/%d", row.AccessActive, row.AccessSubjects)
		if row.AccessEarliestExpiry != "" {
			access += " until " + row.AccessEarliestExpiry
		}
	}
	robot := row.RobotExpiresAt
	if row.RobotState != "" && robot != "" {
		robot = fmt.Sprintf("%s (%s)", robot, row.RobotState)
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
		access,
		valueOrDash(robot),
		conditions,
	}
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
		if _, err := fmt.Fprintln(tw, strings.Join(auditCells(&report.Rows[i]), "\t")); err != nil {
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
		if err := w.Write(auditCells(&report.Rows[i])); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}
