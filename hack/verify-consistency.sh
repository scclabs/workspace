#!/usr/bin/env bash
# Cross-artifact consistency gate.
#
# Verifies that the Helm chart, generated CRD manifests, Prometheus metrics,
# Go dependencies, samples, and user-facing docs have not drifted apart.
# Designed to run in CI and locally:
#
#   ./hack/verify-consistency.sh
#
# Checks:
#   1. CRD parity (config/crd/bases <-> charts/workspace/templates/crd).
#   2. Chart version == appVersion == internal/cli/ws/version.go default Version.
#   3. Bidirectional Prometheus metric parity (pkg/metrics/metrics.go <->
#      docs/operations.md <-> charts/workspace/templates/prometheus/prometheus-rules.yaml).
#   4. Zero forbidden legacy terms in README.md, docs/, charts/, config/.
#   5. Zero Go stdlib "sort" imports (use "slices").
#   6. Zero controller-runtime dependency in ./cmd/kubectl-ws and ./pkg/access.
#   7. config/samples/kustomization.yaml includes all 4 CRD samples.
#   8. Zero sibling/third-party hardcoding in default helm template render.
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
section "1. CRD manifest parity (config/crd/bases <-> charts/workspace/templates/crd)"

base_dir="config/crd/bases"
chart_dir="charts/workspace/templates/crd"

if [ ! -d "$base_dir" ]; then
  fail "missing $base_dir"
elif [ ! -d "$chart_dir" ]; then
  fail "missing $chart_dir"
else
  (cd "$base_dir" && ls workspace.scclabs.dev_*.yaml 2>/dev/null | sed -e 's/^workspace\.scclabs\.dev_//' -e 's/\.yaml$//') >"$tmp_dir/base-crds.txt" || true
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
        $0 == "  {{- if .Values.crd.keep }}" { in_keep = 1; next }
        in_keep && $0 == "  annotations:" { next }
        in_keep && $0 == "    \"helm.sh/resource-policy\": keep" { next }
        in_keep && $0 == "  {{- end }}" { in_keep = 0; next }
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

# 2. Chart & CLI version parity -----------------------------------------------
section "2. Version parity (Chart.yaml version == appVersion == internal/cli/ws/version.go)"

chart_yaml="charts/workspace/Chart.yaml"
cli_version_file="internal/cli/ws/version.go"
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
    pass "Chart.yaml version == appVersion ($chart_version)"
  fi

  if [ ! -f "$cli_version_file" ]; then
    fail "missing $cli_version_file"
  else
    cli_version="$(awk '$1 == "Version" && $2 == "=" { gsub(/"/, "", $3); print $3; exit }' "$cli_version_file")"
    if [ -z "$cli_version" ]; then
      fail "could not parse default Version from $cli_version_file"
    elif [ "$cli_version" != "$chart_version" ]; then
      fail "CLI default Version ($cli_version) != Chart.yaml version ($chart_version)"
    else
      pass "CLI default Version == Chart.yaml version ($cli_version)"
    fi
  fi
fi

# 3. Metric documentation & alert rules parity --------------------------------
section "3. Prometheus metrics (pkg/metrics/metrics.go <-> docs/operations.md <-> prometheus-rules.yaml)"

metrics_file="pkg/metrics/metrics.go"
operations_doc="docs/operations.md"
prom_rules="charts/workspace/templates/prometheus/prometheus-rules.yaml"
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
      pass "all $metric_count workspace_* metrics documented in $operations_doc"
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

    if [ ! -f "$prom_rules" ]; then
      fail "missing $prom_rules"
    else
      grep -hoE 'workspace_[a-z0-9_]+' "$prom_rules" \
        | sort -u >"$tmp_dir/rule-metrics.txt" || true
      rule_stale=0
      while IFS= read -r rule_metric; do
        [ -n "$rule_metric" ] || continue
        if ! grep -Fxq "$rule_metric" "$tmp_dir/metrics.txt"; then
          fail "alert rule metric $rule_metric in $prom_rules does not exist in $metrics_file"
          rule_stale=$((rule_stale + 1))
        fi
      done <"$tmp_dir/rule-metrics.txt"
      if [ "$rule_stale" -eq 0 ]; then
        pass "all PrometheusRule metrics exist in $metrics_file"
      fi
    fi
  fi
fi

# 4. Forbidden legacy terms ---------------------------------------------------
section "4. Forbidden legacy terms in README.md, docs/, charts/, config/"

legacy_pattern='NamespaceQueue|NamespaceNetwork|NamespaceQuota|NamespaceAccess|IdleReaper|modular-scope-policy|harbor\.allowInsecureHTTP|adopt-legacy|tidal-draining'
if grep -rnE "$legacy_pattern" README.md docs/ charts/ config/ \
  --exclude='implementation-plan.md' >"$tmp_dir/legacy-terms.txt" 2>/dev/null; then
  fail "forbidden legacy term(s) found:"
  sed 's/^/        /' "$tmp_dir/legacy-terms.txt" >&2
else
  pass "no forbidden legacy terms in README.md, docs/, charts/, config/"
fi

# 5. Forbidden "sort" import --------------------------------------------------
section "5. Go imports (stdlib \"sort\" is forbidden, use \"slices\")"

if grep -rnE '^[[:space:]]*([a-zA-Z_][a-zA-Z0-9_]*[[:space:]]+)?"sort"[[:space:]]*$' \
  --exclude-dir=.git --exclude-dir=bin --exclude-dir=vendor \
  --include='*.go' . >"$tmp_dir/sort-imports.txt" 2>/dev/null; then
  fail "forbidden \"sort\" import found:"
  sed 's/^/        /' "$tmp_dir/sort-imports.txt" >&2
else
  pass "no \"sort\" imports"
fi

# 6. Pure client-go boundary (zero controller-runtime in CLI & pkg/access) ----
section "6. Dependency boundary (zero controller-runtime in ./cmd/kubectl-ws and ./pkg/access)"

if command -v go >/dev/null 2>&1; then
  if go list -deps ./cmd/kubectl-ws ./pkg/access 2>"$tmp_dir/golist.err" | grep -E '^sigs\.k8s\.io/controller-runtime' >"$tmp_dir/ctrl-deps.txt"; then
    fail "forbidden sigs.k8s.io/controller-runtime dependency found in ./cmd/kubectl-ws or ./pkg/access:"
    sed 's/^/        /' "$tmp_dir/ctrl-deps.txt" >&2
  elif [ -s "$tmp_dir/golist.err" ]; then
    fail "go list -deps failed for ./cmd/kubectl-ws ./pkg/access:"
    sed 's/^/        /' "$tmp_dir/golist.err" >&2
  else
    pass "zero controller-runtime dependency in ./cmd/kubectl-ws and ./pkg/access"
  fi
else
  fail "go binary not found in PATH"
fi

# 7. Samples kustomization completeness ---------------------------------------
section "7. Samples completeness (config/samples/kustomization.yaml includes all 4 CRDs)"

samples_kust="config/samples/kustomization.yaml"
if [ ! -f "$samples_kust" ]; then
  fail "missing $samples_kust"
else
  missing_samples=0
  for sample in \
    workspace_v1alpha1_workspace.yaml \
    workspace_v1alpha1_resourcepool.yaml \
    workspace_v1alpha1_instancetype.yaml \
    workspace_v1alpha1_workspacetemplate.yaml; do
    if ! grep -Fq "$sample" "$samples_kust"; then
      fail "$samples_kust is missing $sample"
      missing_samples=$((missing_samples + 1))
    elif [ ! -f "config/samples/$sample" ]; then
      fail "missing sample file config/samples/$sample"
      missing_samples=$((missing_samples + 1))
    fi
  done
  if [ "$missing_samples" -eq 0 ]; then
    pass "all 4 CRD samples registered in $samples_kust"
  fi
fi

# 8. Zero sibling/third-party hardcoding in default Helm template render ------
section "8. Zero sibling/third-party hardcoding in default helm template render"

if command -v helm >/dev/null 2>&1; then
  helm template workspace charts/workspace --namespace workspace-system --set crd.enabled=false >"$tmp_dir/default-render.yaml"
  coupling_pattern='imgbuild|observability|obs\.scclabs\.dev|devbox|spiderpool|ipam\.spidernet\.io'
  if grep -niE "$coupling_pattern" "$tmp_dir/default-render.yaml" >"$tmp_dir/coupling-leaks.txt"; then
    fail "default helm template render leaked sibling/third-party hardcoding:"
    head -n 30 "$tmp_dir/coupling-leaks.txt" | sed 's/^/        /' >&2
  else
    pass "zero sibling/third-party hardcoding in default helm template render"
  fi
else
  fail "helm binary not found in PATH"
fi

# Summary ---------------------------------------------------------------------
section "Summary"
if [ "$errors" -ne 0 ]; then
  printf 'consistency check failed with %d error(s)\n' "$errors" >&2
  exit 1
fi
printf 'all consistency checks passed\n'
