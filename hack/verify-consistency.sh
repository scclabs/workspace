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
#      CRD set (same count and same names).
#   2. charts/workspace/Chart.yaml version and appVersion match.
#   3. Every workspace_* metric registered in pkg/metrics/metrics.go is documented
#      in docs/operations.md.
#   4. No Go source imports the deprecated stdlib "sort" package (use "slices").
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
section "Prometheus metric documentation (pkg/metrics/metrics.go -> docs/operations.md)"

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
  fi
fi

# 4. Forbidden "sort" import --------------------------------------------------
section "Go imports (stdlib \"sort\" is forbidden, use \"slices\")"

if grep -rnE '^[[:space:]]*([a-zA-Z_][a-zA-Z0-9_]*[[:space:]]+)?"sort"[[:space:]]*$' \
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
