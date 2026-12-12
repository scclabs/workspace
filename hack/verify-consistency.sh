#!/usr/bin/env bash
# Cross-artifact consistency gate.
#
# Verifies that the Helm chart, generated CRD manifests, Prometheus metrics and
# the user-facing docs have not drifted apart. Designed to run in CI and locally:
#
#   ./hack/verify-consistency.sh
#
# Checks:
#   1. config/crd/bases/workspace.scclabs.dev_*.yaml and
#      charts/workspace/templates/crd/*.workspace.scclabs.dev.yaml carry the same
#      CRD set and identical content (ignoring Helm wrapper lines).
#   2. charts/workspace/Chart.yaml version and appVersion match.
#   3. Bidirectional Prometheus metric parity between pkg/metrics/metrics.go and
#      docs/operations.md.
#   4. Forbidden legacy terms do not appear in docs/ or charts/.
#   5. No Go source imports the deprecated stdlib "sort" package (use "slices").
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

errors=0
pass() { printf '  ok    %s\n' "$*"; }
fail() { printf '  FAIL  %s\n' "$*" >&2; errors=$((errors + 1)); }
section() { printf '\n== %s ==\n' "$*"; }

tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT

# 1. CRD manifest parity ------------------------------------------------------
section "CRD manifest parity (config/crd/bases <-> charts/workspace/templates/crd)"

base_dir="config/crd/bases"
chart_dir="charts/workspace/templates/crd"

if [ ! -d "$base_dir" ]; then
  fail "missing $base_dir"
elif [ ! -d "$chart_dir" ]; then
  fail "missing $chart_dir"
else
  # workspace.scclabs.dev_instancetypes.yaml -> instancetypes
  (cd "$base_dir" && ls workspace.scclabs.dev_*.yaml 2>/dev/null | sed -e 's/^workspace\.scclabs\.dev_//' -e 's/\.yaml$//') >"$tmp_dir/base-crds.txt" || true
  # instancetypes.workspace.scclabs.dev.yaml -> instancetypes
  (cd "$chart_dir" && ls ./*.workspace.scclabs.dev.yaml 2>/dev/null | sed -e 's#^\./##' -e 's/\.workspace\.scclabs\.dev\.yaml$//') >"$tmp_dir/chart-crds.txt" || true

  sort -o "$tmp_dir/base-crds.txt" "$tmp_dir/base-crds.txt"
  sort -o "$tmp_dir/chart-crds.txt" "$tmp_dir/chart-crds.txt"

  base_count="$(wc -l <"$tmp_dir/base-crds.txt" | tr -d ' ')"
  chart_count="$(wc -l <"$tmp_dir/chart-crds.txt" | tr -d ' ')"

  if [ "$base_count" -eq 0 ]; then
    fail "no CRDs found in $base_dir (run 'make manifests')"
  elif [ "$base_count" -ne "$chart_count" ]; then
    fail "CRD count mismatch: $base_count in $base_dir, $chart_count in $chart_dir"
  else
    pass "$base_count CRDs in both manifests directories"
  fi

  if ! diff -u "$tmp_dir/base-crds.txt" "$tmp_dir/chart-crds.txt" >"$tmp_dir/crd-diff.txt"; then
    fail "CRD name mismatch between $base_dir and $chart_dir (run 'make manifests' and hack/sync-chart-crds.sh)"
    sed 's/^/        /' "$tmp_dir/crd-diff.txt" >&2 || true
  elif [ "$base_count" -gt 0 ]; then
    pass "CRD names match"
    content_diffs=0
    while IFS= read -r crd; do
      [ -n "$crd" ] || continue
      base_file="$base_dir/workspace.scclabs.dev_${crd}.yaml"
      chart_file="$chart_dir/${crd}.workspace.scclabs.dev.yaml"
      awk 'NR == 1 && $0 == "---" { next } { print }' "$base_file" >"$tmp_dir/base-${crd}.yaml"
      awk '
        $0 == "{{- if .Values.crd.enabled }}" { next }
        $0 == "{{- end }}" { next }
        $0 == "    {{- if .Values.crd.keep }}" { next }
        $0 == "    \"helm.sh/resource-policy\": keep" { next }
        $0 == "    {{- end }}" { next }
        { print }
      ' "$chart_file" >"$tmp_dir/chart-${crd}.yaml"
      if ! diff -u "$tmp_dir/base-${crd}.yaml" "$tmp_dir/chart-${crd}.yaml" >"$tmp_dir/crd-content-${crd}.diff"; then
        fail "CRD content drift for $crd (run './hack/sync-chart-crds.sh')"
        head -n 30 "$tmp_dir/crd-content-${crd}.diff" | sed 's/^/        /' >&2 || true
        content_diffs=$((content_diffs + 1))
      fi
    done <"$tmp_dir/base-crds.txt"
    if [ "$content_diffs" -eq 0 ]; then
      pass "CRD content matches across all $base_count CRDs"
    fi
  fi
fi

# 2. Chart version parity -----------------------------------------------------
section "Chart version parity (charts/workspace/Chart.yaml)"

chart_yaml="charts/workspace/Chart.yaml"
if [ ! -f "$chart_yaml" ]; then
  fail "missing $chart_yaml"
else
  chart_version="$(awk '$1 == "version:" { print $2; exit }' "$chart_yaml" | sed -e 's/^"//' -e 's/"$//')"
  app_version="$(awk '$1 == "appVersion:" { print $2; exit }' "$chart_yaml" | sed -e 's/^"//' -e 's/"$//')"
  if [ -z "$chart_version" ]; then
    fail "$chart_yaml is missing a version field"
  elif [ -z "$app_version" ]; then
    fail "$chart_yaml is missing an appVersion field"
  elif [ "$chart_version" != "$app_version" ]; then
    fail "Chart.yaml version ($chart_version) != appVersion ($app_version)"
  else
    pass "version == appVersion ($chart_version)"
  fi
fi

# 3. Metric documentation -----------------------------------------------------
section "Prometheus metric documentation (pkg/metrics/metrics.go <-> docs/operations.md)"

metrics_file="pkg/metrics/metrics.go"
operations_doc="docs/operations.md"
if [ ! -f "$metrics_file" ]; then
  fail "missing $metrics_file"
elif [ ! -f "$operations_doc" ]; then
  fail "missing $operations_doc"
else
  grep -hoE 'Name: "workspace_[a-z0-9_]+"' "$metrics_file" \
    | sed -E 's/^Name: "([^"]+)"/\1/' \
    | sort -u >"$tmp_dir/metrics.txt" || true

  grep -hoE 'workspace_[a-z0-9_]+' "$operations_doc" \
    | sort -u >"$tmp_dir/doc-metrics.txt" || true

  metric_count="$(wc -l <"$tmp_dir/metrics.txt" | tr -d ' ')"
  if [ "$metric_count" -eq 0 ]; then
    fail "no workspace_* metric names found in $metrics_file"
  else
    missing=0
    while IFS= read -r metric; do
      [ -n "$metric" ] || continue
      if ! grep -Fq "$metric" "$operations_doc"; then
        fail "metric $metric is not documented in $operations_doc"
        missing=$((missing + 1))
      fi
    done <"$tmp_dir/metrics.txt"
    if [ "$missing" -eq 0 ]; then
      pass "all $metric_count workspace_* metrics documented"
    fi

    stale=0
    while IFS= read -r doc_metric; do
      [ -n "$doc_metric" ] || continue
      if ! grep -Fxq "$doc_metric" "$tmp_dir/metrics.txt"; then
        fail "stale metric $doc_metric in $operations_doc does not exist in $metrics_file"
        stale=$((stale + 1))
      fi
    done <"$tmp_dir/doc-metrics.txt"
    if [ "$stale" -eq 0 ]; then
      pass "no stale workspace_* metrics in $operations_doc"
    fi
  fi
fi

# 4. Forbidden legacy terms ---------------------------------------------------
section "Forbidden legacy terms in docs/ and charts/"

legacy_pattern='NamespaceQueue|NamespaceNetwork|NamespaceQuota|NamespaceAccess|IdleReaper|modular-scope-policy|harbor\.allowInsecureHTTP'
if grep -rnE "$legacy_pattern" docs/ charts/ \
  --exclude='implementation-plan.md' >"$tmp_dir/legacy-terms.txt" 2>/dev/null; then
  fail "forbidden legacy term(s) found in docs/ or charts/:"
  sed 's/^/        /' "$tmp_dir/legacy-terms.txt" >&2
else
  pass "no forbidden legacy terms in docs/ or charts/"
fi

# 5. Forbidden "sort" import --------------------------------------------------
section "Go imports (stdlib \"sort\" is forbidden, use \"slices\")"

if grep -rnE '^[[:space:]]*([a-zA-Z_][a-zA-Z0-9_]*[[:space:]]+)?"sort"[[:space:]]*$' \
  --exclude-dir=.git --exclude-dir=bin --exclude-dir=vendor \
  --include='*.go' . >"$tmp_dir/sort-imports.txt" 2>/dev/null; then
  fail "forbidden \"sort\" import found:"
  sed 's/^/        /' "$tmp_dir/sort-imports.txt" >&2
else
  pass "no \"sort\" imports"
fi

# Summary ---------------------------------------------------------------------
section "Summary"
if [ "$errors" -ne 0 ]; then
  printf 'consistency check failed with %d error(s)\n' "$errors" >&2
  exit 1
fi
printf 'all consistency checks passed\n'
