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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"text/tabwriter"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	yamlutil "k8s.io/apimachinery/pkg/util/yaml"

	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	maxDryRunManifestBytes = 16 << 20 // 16 MiB
	kindClusterRole        = "ClusterRole"
)

// dryRunClusterScopedKinds lists cluster-scoped Kubernetes and workspace/Kueue
// resource kinds that must never receive a metadata.namespace stamp from -n.
var dryRunClusterScopedKinds = map[string]bool{
	"APIService":                       true,
	"CSIDriver":                        true,
	"CSINode":                          true,
	"ClusterQueue":                     true,
	kindClusterRole:                    true,
	"ClusterRoleBinding":               true,
	"Cohort":                           true,
	"CustomResourceDefinition":         true,
	"FlowSchema":                       true,
	"GatewayClass":                     true,
	"IngressClass":                     true,
	"InstanceType":                     true,
	"MutatingWebhookConfiguration":     true,
	"Namespace":                        true,
	"Node":                             true,
	"PersistentVolume":                 true,
	"PriorityClass":                    true,
	"PriorityLevelConfiguration":       true,
	"ResourceFlavor":                   true,
	"ResourcePool":                     true,
	"RuntimeClass":                     true,
	"StorageClass":                     true,
	"Topology":                         true,
	"ValidatingAdmissionPolicy":        true,
	"ValidatingAdmissionPolicyBinding": true,
	"ValidatingWebhookConfiguration":   true,
	"VolumeAttachment":                 true,
	"Workspace":                        true,
	"WorkspaceTemplate":                true,
}

// dryRunSkippedPaths are fields the API server always rewrites; they would
// drown out the admission mutations the user cares about.
var dryRunSkippedKeys = map[string]bool{
	"creationTimestamp":    true,
	"deletionTimestamp":    true,
	"generation":           true,
	"managedFields":        true,
	"resourceVersion":      true,
	"selfLink":             true,
	"uid":                  true,
	"status":               true,
	"observedGeneration":   true,
	"lastTransitionTime":   true,
	"lastProbeTime":        true,
	"f:lastTransitionTime": true,
}

// dryRunInterestingFields mark values a workspace webhook/VAP is expected to set.
var dryRunInterestingFields = []string{
	"queue-name",
	"instance-type",
	"runtimeclassname",
	"max-exec-time",
	"rdma",
	"nvidia.com/gpu",
	"security.workspace.scclabs.dev",
}

// DryRunOptions configures the admission dry-run rehearsal.
type DryRunOptions struct {
	File      string
	Namespace string
	Output    string
}

// DryRunChange is one field-level difference between the submitted document and
// the object the API server returned after mutation.
type DryRunChange struct {
	Path     string `json:"path"`
	Before   string `json:"before,omitempty"`
	After    string `json:"after,omitempty"`
	Injected bool   `json:"injected"`
	Key      bool   `json:"key,omitempty"`
}

// DryRunRejection describes why admission refused a document.
type DryRunRejection struct {
	Status  int      `json:"status,omitempty"`
	Reason  string   `json:"reason,omitempty"`
	Message string   `json:"message,omitempty"`
	Causes  []string `json:"causes,omitempty"`
	Hints   []string `json:"hints,omitempty"`
}

// DryRunResourceResult reports one document's dry-run outcome.
type DryRunResourceResult struct {
	Kind      string           `json:"kind"`
	Name      string           `json:"name"`
	Namespace string           `json:"namespace,omitempty"`
	Accepted  bool             `json:"accepted"`
	Changes   []DryRunChange   `json:"changes,omitempty"`
	Rejection *DryRunRejection `json:"rejection,omitempty"`
}

// DryRunReport is the structured payload rendered by `kubectl ws dry-run`.
type DryRunReport struct {
	File      string                 `json:"file"`
	DryRun    bool                   `json:"dryRun"`
	Accepted  int                    `json:"accepted"`
	Rejected  int                    `json:"rejected"`
	Resources []DryRunResourceResult `json:"resources"`
}

// DryRun submits every document with Server-Side DryRun so admission mutates
// and validates it without persisting anything, then prints the injected diff.
func (s *Service) DryRun(ctx context.Context, opts DryRunOptions) error {
	report, err := s.ComputeDryRun(ctx, opts)
	if err != nil {
		return err
	}
	format := strings.ToLower(strings.TrimSpace(opts.Output))
	switch format {
	case "", outputFormatTable, outputFormatText:
		if err := s.renderDryRun(report); err != nil {
			return err
		}
	case outputFormatJSON, outputFormatYAML:
		if err := writeStructuredOutput(s.out(), format, report); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported output format %q: expected table or json", opts.Output)
	}
	if report.Rejected > 0 {
		return fmt.Errorf("%d of %d resource(s) rejected by admission (nothing was created)", report.Rejected, len(report.Resources))
	}
	return nil
}

// ComputeDryRun parses the manifest and performs one dry-run create per document.
func (s *Service) ComputeDryRun(ctx context.Context, opts DryRunOptions) (*DryRunReport, error) {
	path := strings.TrimSpace(opts.File)
	if path == "" {
		return nil, fmt.Errorf("-f <manifest.yaml> is required")
	}
	ctrlClient, err := s.requireCtrlClient()
	if err != nil {
		return nil, err
	}
	docs, err := readManifestDocuments(path, opts.Namespace)
	if err != nil {
		return nil, err
	}
	if len(docs) == 0 {
		return nil, fmt.Errorf("no Kubernetes objects found in %q", path)
	}
	report := &DryRunReport{File: path, DryRun: true, Resources: make([]DryRunResourceResult, 0, len(docs))}
	for _, submitted := range docs {
		result := DryRunResourceResult{
			Kind:      submitted.GetKind(),
			Name:      submitted.GetName(),
			Namespace: submitted.GetNamespace(),
		}
		original := submitted.DeepCopy()
		mutated := submitted.DeepCopy()
		if err := ctrlClient.Create(ctx, mutated, ctrlclient.DryRunAll); err != nil {
			result.Rejection = dryRunRejection(err)
			report.Rejected++
			report.Resources = append(report.Resources, result)
			continue
		}
		result.Accepted = true
		result.Changes = diffObjects(original, mutated)
		report.Accepted++
		report.Resources = append(report.Resources, result)
	}
	return report, nil
}

// readManifestDocuments parses a multi-document YAML/JSON stream.
func readManifestDocuments(path, namespace string) ([]*unstructured.Unstructured, error) {
	var (
		r   io.Reader
		f   *os.File
		err error
	)
	if path == "-" {
		r = os.Stdin
	} else {
		f, err = os.Open(path)
		if err != nil {
			return nil, fmt.Errorf("read manifest %q: %w", path, err)
		}
		defer func() { _ = f.Close() }()
		r = f
	}
	data, err := io.ReadAll(io.LimitReader(r, maxDryRunManifestBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read manifest %q: %w", path, err)
	}
	if len(data) > maxDryRunManifestBytes {
		return nil, fmt.Errorf("manifest %q exceeds maximum size of %d bytes", path, maxDryRunManifestBytes)
	}
	dec := yamlutil.NewYAMLOrJSONDecoder(bytes.NewReader(data), 4096)
	docs := make([]*unstructured.Unstructured, 0, 4)
	for {
		var obj unstructured.Unstructured
		if err := dec.Decode(&obj); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("parse manifest %q: %w", path, err)
		}
		if len(obj.Object) == 0 {
			continue
		}
		if obj.GetAPIVersion() == "" || obj.GetKind() == "" {
			return nil, fmt.Errorf("manifest %q document %d is missing apiVersion or kind", path, len(docs)+1)
		}
		if namespace != "" && obj.GetNamespace() == "" && !dryRunClusterScopedKinds[obj.GetKind()] {
			obj.SetNamespace(namespace)
		}
		if obj.GetName() == "" && obj.GetGenerateName() == "" {
			return nil, fmt.Errorf("manifest %q document %d (%s) is missing metadata.name", path, len(docs)+1, obj.GetKind())
		}
		docs = append(docs, &obj)
	}
	return docs, nil
}

// dryRunRejection formats an admission error into a diagnosable rejection.
func dryRunRejection(err error) *DryRunRejection {
	rej := &DryRunRejection{Message: err.Error()}
	var statusErr apierrors.APIStatus
	if errors.As(err, &statusErr) {
		st := statusErr.Status()
		rej.Status = int(st.Code)
		rej.Reason = string(st.Reason)
		if st.Message != "" {
			rej.Message = st.Message
		}
		if st.Details != nil {
			for _, cause := range st.Details.Causes {
				rej.Causes = append(rej.Causes, strings.TrimSpace(cause.Field+": "+cause.Message))
			}
		}
	}
	var noMatch *meta.NoKindMatchError
	switch {
	case errors.As(err, &noMatch):
		rej.Reason = "UnknownResource"
		rej.Hints = append(rej.Hints, fmt.Sprintf(
			"CRD %q is not installed; install the workspace chart before submitting %s", noMatch.GroupKind.Kind, noMatch.GroupKind.Kind))
	case apierrors.IsAlreadyExists(err):
		rej.Reason = "AlreadyExists"
		rej.Hints = append(rej.Hints, "the object already exists; delete it or use `kubectl apply --server-side --dry-run=server` to rehearse updates")
	}
	rej.Hints = append(rej.Hints, dryRunHints(rej.Message+" "+strings.Join(rej.Causes, " "))...)
	return rej
}

// dryRunHints maps known rejection signatures onto actionable remediation.
func dryRunHints(text string) []string {
	lower := strings.ToLower(text)
	var hints []string
	add := func(fragment, hint string) {
		if strings.Contains(lower, fragment) && !slices.Contains(hints, hint) {
			hints = append(hints, hint)
		}
	}
	add("instance-type", "InstanceType policy rejected the workload: pick an InstanceType allowed by Workspace spec.compute.instanceTypePolicy (see `kubectl ws status <workspace>`)")
	add("instance-type-policy", "InstanceType policy rejected the workload: request an allowed InstanceType or ask an admin to relax instanceTypePolicy to Optional")
	add("max-exec-time", "The workload exceeds the namespace max execution time: shorten the Job/Pod or raise compute.maxExecutionTime on the Workspace")
	add("rdma", "RDMA resources need an RDMA-capable ResourcePool: confirm the family has rdma=true in `kubectl ws capacity` and request a multiple of the node GPU count")
	add("queue-name", "Kueue queue label is required: run `kubectl ws doctor <workspace>` and check the namespace kueue-managed label plus LocalQueue names")
	add("kueue", "Kueue rejected the queue reference: label workloads with kueue.x-k8s.io/queue-name=reserved|ondemand|spot and verify the ClusterQueue exists")
	add("security-policy", "The security ValidatingAdmissionPolicy rejected this Pod: run as non-root with no privilege escalation and drop capabilities")
	add("pod-security", "Pod Security Admission rejected this Pod: match the namespace pod-security.kubernetes.io/enforce level")
	add("resourcequota", "The namespace ResourceQuota would be exceeded: check `kubectl ws status <workspace>` quota usage")
	add("expired", "The Workspace or its credentials expired: extend spec.expiresAt or re-issue credentials via `kubectl ws status <workspace>`")
	if len(hints) == 0 {
		hints = append(hints, "Inspect the full admission chain with `kubectl ws doctor <workspace>` and the webhook logs in the platform namespace")
	}
	return hints
}

// diffObjects lists field-level differences, skipping server-side bookkeeping.
func diffObjects(before, after *unstructured.Unstructured) []DryRunChange {
	changes := make([]DryRunChange, 0, 8)
	diffValues(before.Object, after.Object, "", &changes)
	slices.SortFunc(changes, func(a, b DryRunChange) int { return strings.Compare(a.Path, b.Path) })
	return changes
}

// diffValues recursively compares two unstructured subtrees.
func diffValues(before, after any, path string, out *[]DryRunChange) {
	switch av := after.(type) {
	case map[string]any:
		bv, _ := before.(map[string]any)
		keys := make([]string, 0, len(av)+len(bv))
		for k := range av {
			keys = append(keys, k)
		}
		for k := range bv {
			if _, ok := av[k]; !ok {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys)
		for _, k := range keys {
			if dryRunSkippedKeys[k] {
				continue
			}
			aVal, aOK := av[k]
			bVal, bOK := bv[k]
			if !aOK {
				aVal = nil
			}
			if !bOK {
				bVal = nil
			}
			childPath := dryRunChildPath(path, k)
			if isMapOrSlice(aVal) || isMapOrSlice(bVal) {
				diffValues(bVal, aVal, childPath, out)
				continue
			}
			if dryRunEqual(aVal, bVal) {
				continue
			}
			*out = append(*out, newDryRunChange(childPath, bVal, aVal))
		}
	case []any:
		bv, ok := before.([]any)
		if !ok || len(bv) != len(av) {
			if !dryRunEqual(before, after) {
				*out = append(*out, newDryRunChange(path, before, after))
			}
			return
		}
		for i := range av {
			childPath := fmt.Sprintf("%s[%d]", path, i)
			if isMapOrSlice(av[i]) || isMapOrSlice(bv[i]) {
				diffValues(bv[i], av[i], childPath, out)
				continue
			}
			if dryRunEqual(bv[i], av[i]) {
				continue
			}
			*out = append(*out, newDryRunChange(childPath, bv[i], av[i]))
		}
	default:
		if !dryRunEqual(before, after) {
			*out = append(*out, newDryRunChange(path, before, after))
		}
	}
}

// newDryRunChange renders one diff entry, flagging webhook injections.
func newDryRunChange(path string, before, after any) DryRunChange {
	c := DryRunChange{
		Path:     path,
		Before:   dryRunFormat(before),
		After:    dryRunFormat(after),
		Injected: before == nil || dryRunFormat(before) == "",
	}
	lower := strings.ToLower(path)
	for _, field := range dryRunInterestingFields {
		if strings.Contains(lower, field) {
			c.Key = true
			break
		}
	}
	return c
}

// dryRunChildPath renders a field path, using bracket notation for keys that
// contain dots or slashes (labels, annotations, and resource names).
func dryRunChildPath(parent, key string) string {
	if strings.ContainsAny(key, "./") {
		return parent + "[" + key + "]"
	}
	if parent == "" {
		return key
	}
	return parent + "." + key
}

// isMapOrSlice reports whether v is a composite value needing recursion.
func isMapOrSlice(v any) bool {
	switch v.(type) {
	case map[string]any, []any:
		return true
	default:
		return false
	}
}

// dryRunEqual compares two scalar or composite values semantically.
func dryRunEqual(a, b any) bool {
	return dryRunFormat(a) == dryRunFormat(b)
}

// dryRunFormat renders a value for display, using JSON for composites.
func dryRunFormat(v any) string {
	switch val := v.(type) {
	case nil:
		return ""
	case string:
		return val
	default:
		raw, err := json.Marshal(val)
		if err != nil {
			return fmt.Sprintf("%v", val)
		}
		return string(raw)
	}
}

// renderDryRun prints the human-readable admission rehearsal report.
func (s *Service) renderDryRun(report *DryRunReport) error {
	out := s.out()
	if _, err := fmt.Fprintf(out, "Server-side dry-run of %s (nothing is created)\n\n", report.File); err != nil {
		return err
	}
	for _, res := range report.Resources {
		header := fmt.Sprintf("%s/%s", res.Kind, res.Name)
		if res.Namespace != "" {
			header = fmt.Sprintf("%s/%s/%s", res.Kind, res.Namespace, res.Name)
		}
		status := "ACCEPTED"
		if !res.Accepted {
			status = "REJECTED"
		}
		if _, err := fmt.Fprintf(out, "%s: %s\n", header, status); err != nil {
			return err
		}
		if res.Rejection != nil {
			if err := renderDryRunRejection(out, res.Rejection); err != nil {
				return err
			}
			if _, err := fmt.Fprintln(out); err != nil {
				return err
			}
			continue
		}
		if len(res.Changes) == 0 {
			if _, err := fmt.Fprintln(out, "  no admission mutations"); err != nil {
				return err
			}
			if _, err := fmt.Fprintln(out); err != nil {
				return err
			}
			continue
		}
		tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
		if _, err := fmt.Fprintln(tw, "  \tFIELD\tBEFORE\tAFTER"); err != nil {
			return err
		}
		for _, c := range res.Changes {
			marker := " "
			if c.Key {
				marker = "*"
			}
			if _, err := fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\n", marker, c.Path, valueOrDash(c.Before), c.After); err != nil {
				return err
			}
		}
		if err := tw.Flush(); err != nil {
			return err
		}
		if _, err := fmt.Fprintln(out); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintf(out, "Summary: %d accepted, %d rejected (rows marked * are injected admission fields)\n",
		report.Accepted, report.Rejected)
	return err
}

// renderDryRunRejection prints the rejection with remediation hints.
func renderDryRunRejection(out io.Writer, rej *DryRunRejection) error {
	if rej.Status != 0 || rej.Reason != "" {
		if _, err := fmt.Fprintf(out, "  rejected: %s (HTTP %d)\n", rej.Reason, rej.Status); err != nil {
			return err
		}
	}
	for line := range strings.SplitSeq(rej.Message, "\n") {
		if _, err := fmt.Fprintf(out, "  %s\n", strings.TrimSpace(line)); err != nil {
			return err
		}
	}
	if len(rej.Causes) > 0 {
		if _, err := fmt.Fprintln(out, "  causes:"); err != nil {
			return err
		}
		for _, cause := range rej.Causes {
			if _, err := fmt.Fprintf(out, "    - %s\n", cause); err != nil {
				return err
			}
		}
	}
	if len(rej.Hints) > 0 {
		if _, err := fmt.Fprintln(out, "  hints:"); err != nil {
			return err
		}
		for _, hint := range rej.Hints {
			if _, err := fmt.Fprintf(out, "    - %s\n", hint); err != nil {
				return err
			}
		}
	}
	return nil
}
