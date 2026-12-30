#!/usr/bin/env bash
# Cross-artifact consistency gate (20 CI-blocking gates).
#
# Verifies that the Helm chart, generated CRD/RBAC manifests, VAP annotations &
# CEL expressions, Webhook -> VAP chains, Prometheus metrics, Go package
# boundaries, CLI flags/subcommands, platform Config schema, samples, supply
# chain pins, and docs have not drifted apart.
#
# Usage:
#   ./hack/verify-consistency.sh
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
section "3. Prometheus metrics (internal/metrics/metrics.go <-> docs/operations.md <-> prometheus-rules.yaml)"

metrics_file="internal/metrics/metrics.go"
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

legacy_pattern='NamespaceQueue|NamespaceNetwork|NamespaceQuota|NamespaceAccess|IdleReaper|modular-scope-policy|harbor\.allowInsecureHTTP|harbor-allow-insecure-http|adopt-legacy-namespace|tidal-draining|globalEgressAllowNamespaces|ws-shared-|frozen-roleref|infersvc|infer\.scclabs\.dev|InferenceService|ModelRoute|LoRABinding|RolloutChannel|devbox-policy|devbox-hardening-policy|kubeflow-policy|ray-policy|jobset-policy|lws-policy|requireDevBoxInstanceTypeAndQueue'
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
  coupling_pattern='imgbuild|observability|obs\.scclabs\.dev|devbox|spiderpool|ipam\.spidernet\.io|ciliumnetworkpolicies|multi-networkpolicies|workspace\.scclabs\.dev/build-for|gateway\.scclabs\.dev/|training\.scclabs\.dev|training-system|inference\.scclabs\.dev|inference-system|inferencedeployments|infer\.scclabs\.dev|infersvc-system|infersvc'
  if grep -niE "$coupling_pattern" "$tmp_dir/default-render.yaml" >"$tmp_dir/coupling-leaks.txt"; then
    fail "default helm template render leaked sibling/third-party hardcoding:"
    head -n 30 "$tmp_dir/coupling-leaks.txt" | sed 's/^/        /' >&2
  else
    pass "zero sibling/third-party hardcoding in default helm template render"
  fi
else
  fail "helm binary not found in PATH"
fi

# 9. Go source legacy scan & pkg/ -> internal/ import boundary ----------------
section "9. Go source legacy scan and pkg/ -> internal/ boundary"

if grep -rnE '\b(NamespaceQueue|NamespaceNetwork|NamespaceQuota|NamespaceAccess|IdleReaper)s?\b' \
  --include='*.go' --exclude='*_test.go' api/ cmd/ internal/ pkg/ >"$tmp_dir/go-legacy.txt" 2>/dev/null; then
  fail "legacy CRD/reconciler identifier found in production Go source:"
  sed 's/^/        /' "$tmp_dir/go-legacy.txt" >&2
else
  pass "no legacy CRD/reconciler identifiers in production Go source"
fi

if command -v go >/dev/null 2>&1; then
  if go list -f '{{.ImportPath}} -> {{.Imports}}' ./pkg/... 2>"$tmp_dir/pkg-imports.err" | grep -E 'github\.com/scclabs/workspace/internal/' >"$tmp_dir/pkg-internal.txt"; then
    fail "public ./pkg/... package imports ./internal/...:"
    sed 's/^/        /' "$tmp_dir/pkg-internal.txt" >&2
  elif [ -s "$tmp_dir/pkg-imports.err" ]; then
    fail "go list ./pkg/... failed:"
    sed 's/^/        /' "$tmp_dir/pkg-imports.err" >&2
  else
    pass "zero ./pkg/... imports of ./internal/..."
  fi
fi

# 10. Manager CLI flags 3-way parity ------------------------------------------
section "10. Manager CLI flags 3-way parity (cmd/main.go <-> charts/templates <-> docs/deployment.md)"

if [ ! -f "cmd/main.go" ] || [ ! -f "docs/deployment.md" ]; then
  fail "missing cmd/main.go or docs/deployment.md"
else
  grep -oE 'flag\.[A-Za-z0-9]+Var\([^,]+,[[:space:]]*"[a-z0-9-]+"' cmd/main.go \
    | sed -E 's/.*"([a-z0-9-]+)"/\1/' \
    | sort -u >"$tmp_dir/main-flags.txt" || true

  missing_flags=0
  while IFS= read -r fl; do
    [ -n "$fl" ] || continue
    case "$fl" in
      webhook-cert-name|webhook-cert-key|metrics-cert-name|metrics-cert-key) continue ;;
    esac
    if ! grep -Fq -- "--${fl}" docs/deployment.md; then
      fail "manager flag --${fl} in cmd/main.go is missing from docs/deployment.md"
      missing_flags=$((missing_flags + 1))
    fi
  done <"$tmp_dir/main-flags.txt"
  if [ "$missing_flags" -eq 0 ]; then
    pass "all manager flags in cmd/main.go are documented in docs/deployment.md"
  fi

  # Verify every --flag passed in manager / global / webhook Helm templates exists in cmd/main.go (or zap).
  grep -hoE -- '--[a-z][a-z0-9-]+' \
    charts/workspace/templates/manager/manager.yaml \
    charts/workspace/templates/manager/global-deployment.yaml \
    charts/workspace/templates/webhook/deployment.yaml \
    | sed 's/^--//' | sort -u >"$tmp_dir/chart-flags.txt" || true
  unknown_chart_flags=0
  while IFS= read -r cfl; do
    [ -n "$cfl" ] || continue
    case "$cfl" in
      zap-*) continue ;;
    esac
    if ! grep -Fxq "$cfl" "$tmp_dir/main-flags.txt"; then
      fail "Helm deployment template passes unknown manager flag --${cfl} (not in cmd/main.go)"
      unknown_chart_flags=$((unknown_chart_flags + 1))
    fi
  done <"$tmp_dir/chart-flags.txt"
  if [ "$unknown_chart_flags" -eq 0 ]; then
    pass "all Helm manager/global/webhook flags match cmd/main.go"
  fi
fi

# 11. platform.Config schema & ParseStrict (docs + rendered ConfigMaps) -------
section "11. platform.Config schema & ParseStrict (docs/deployment.md + configmap-platform.yaml)"

if [ ! -f "pkg/platform/config.go" ] || [ ! -f "docs/deployment.md" ]; then
  fail "missing pkg/platform/config.go or docs/deployment.md"
else
  missing_keys=0
  for key in \
    namespacePrefix \
    globalIngressAllowNamespaces \
    reservedSecretNames \
    reservedSecretPrefixes \
    exemptNamespaceSuffixes \
    protectedPVCSuffixes \
    protectedPodAnnotationPrefixes \
    controllerOwnedMetadataPrefixes \
    agentViewHelperNamespaces \
    allowInferencePool \
    blockedSharedSecretNames \
    vendorRules \
    resourcePrefix \
    allowedAnnotationPrefixes \
    forbiddenAnnotationKeys \
    csiConfigMasks \
    defaultHotSpareNodes \
    sharedElasticClusterQueue; do
    if ! grep -Fq "$key" pkg/platform/config.go; then
      fail "expected key $key missing from pkg/platform/config.go"
      missing_keys=$((missing_keys + 1))
    elif ! grep -Fq "$key" docs/deployment.md; then
      fail "platform.Config key $key missing from docs/deployment.md"
      missing_keys=$((missing_keys + 1))
    fi
  done
  if [ "$missing_keys" -eq 0 ]; then
    pass "critical platform.Config keys verified in both code and docs/deployment.md"
  fi

  if command -v go >/dev/null 2>&1 && command -v helm >/dev/null 2>&1; then
    if go test -count=1 -run '^TestConsistencyDocsAndChartPlatformConfigParseStrict$' ./test/chart/... >"$tmp_dir/gate11.out" 2>&1; then
      pass "docs/deployment.md YAML and rendered configmap-platform.yaml passed platform.ParseStrict"
    else
      fail "platform.ParseStrict gate failed:"
      sed 's/^/        /' "$tmp_dir/gate11.out" >&2
    fi
  fi
fi

# 12. Workspace Condition & CRD field parity ----------------------------------
section "12. CRD Conditions & spec.registry field parity (api/v1alpha1 + pkg/naming <-> docs/crd.md)"

if [ ! -f "api/v1alpha1/workspace_types.go" ] || [ ! -f "docs/crd.md" ]; then
  fail "missing api/v1alpha1/workspace_types.go or docs/crd.md"
else
  {
    grep -oE 'Condition[A-Za-z]+[[:space:]]*=[[:space:]]*"[A-Za-z]+"' api/v1alpha1/workspace_types.go || true
    grep -oE 'Condition[A-Za-z]+[[:space:]]*=[[:space:]]*"[A-Za-z]+"' pkg/naming/naming.go || true
  } | sed -E 's/.*"([A-Za-z]+)"/\1/' | sort -u >"$tmp_dir/ws-conditions.txt"
  missing_conds=0
  while IFS= read -r cond; do
    [ -n "$cond" ] || continue
    if ! grep -Fq "$cond" docs/crd.md; then
      fail "Workspace condition $cond missing from docs/crd.md"
      missing_conds=$((missing_conds + 1))
    fi
  done <"$tmp_dir/ws-conditions.txt"
  if [ "$missing_conds" -eq 0 ]; then
    pass "all Workspace Condition constants documented in docs/crd.md"
  fi

  if grep -nE 'keepLastPushed|immutableTags|schedule:[[:space:]]*Weekly|public:[[:space:]]*false' docs/crd.md >"$tmp_dir/fictional-crd.txt" 2>/dev/null; then
    fail "fictional spec.registry field(s) found in docs/crd.md:"
    sed 's/^/        /' "$tmp_dir/fictional-crd.txt" >&2
  else
    pass "zero fictional spec.registry fields in docs/crd.md"
  fi
fi

# 13. RBAC dual-source diff & least-privilege invariants ----------------------
section "13. RBAC dual-source parity (config/rbac/role.yaml <-> Helm) & least-privilege modes"

if [ ! -f "config/rbac/role.yaml" ]; then
  fail "missing config/rbac/role.yaml"
elif ! grep -B 6 -A 2 'clusterroles' config/rbac/role.yaml | grep -Fq 'workspace-admin'; then
  fail "config/rbac/role.yaml clusterroles bind rule is missing resourceNames restriction (SEC-11)"
else
  pass "config/rbac/role.yaml restricts clusterroles:bind via resourceNames"
fi

if command -v helm >/dev/null 2>&1; then
  helm template workspace charts/workspace --namespace workspace-system --set crd.enabled=false -s templates/rbac/manager-role.yaml >"$tmp_dir/default-role.yaml"
  if grep -A 10 'resources:' "$tmp_dir/default-role.yaml" | grep -B 1 -A 8 ' - secrets$' | grep -qE 'create|update|patch|delete'; then
    fail "default Helm manager-role grants cluster-wide Secret write verbs"
  else
    pass "default Helm manager-role has zero cluster-wide Secret write verbs"
  fi

  if command -v go >/dev/null 2>&1; then
    if go test -count=1 -run '^TestConsistencyRBACRoleParity$' ./test/chart/... >"$tmp_dir/gate13.out" 2>&1; then
      pass "config/rbac/role.yaml parity + mode=webhook + webhook-rbac + mode=global least-privilege passed"
    else
      fail "RBAC parity / least-privilege gate failed:"
      sed 's/^/        /' "$tmp_dir/gate13.out" >&2
    fi
  fi
fi

# 14. Helm render matrix + null blocks + invalid topology fail ----------------
section "14. Helm render matrix closure (14 profiles + null blocks + negative topology fail)"

if command -v helm >/dev/null 2>&1; then
  matrix_failures=0
  run_matrix_case() {
    local label="$1"
    shift
    if ! helm template workspace charts/workspace --namespace workspace-system "$@" >/dev/null 2>"$tmp_dir/matrix.err"; then
      fail "helm matrix case [$label] failed: $(head -n 3 "$tmp_dir/matrix.err")"
      matrix_failures=$((matrix_failures + 1))
    fi
  }

  run_matrix_case "01-default"
  run_matrix_case "02-minimal-no-kueue-no-rp" --set kueue.enabled=false --set resourcePool.enabled=false
  run_matrix_case "03-ecosystem-preset" -f charts/workspace/presets/scclabs-ecosystem-values.yaml --set webhook.enabled=true --set certManager.enabled=true
  run_matrix_case "04-dedicated-webhook-hpa-pdb-prom-netpol" --set webhook.enabled=true --set webhook.deployment.dedicated=true --set webhook.hpa.enabled=true --set webhook.deployment.pdb.enabled=true --set certManager.enabled=true --set prometheus.enabled=true --set prometheus.rules.enabled=true --set networkPolicy.enabled=true
  run_matrix_case "05-sharding-4-dedicated-webhook" --set manager.sharding.enabled=true --set manager.sharding.shardCount=4 --set webhook.enabled=true --set webhook.deployment.dedicated=true --set certManager.enabled=true
  run_matrix_case "06-split-control-plane" --set topology.splitControlPlane.enabled=true --set topology.splitControlPlane.shards.count=4 --set webhook.enabled=true --set webhook.deployment.dedicated=true --set certManager.enabled=true --set prometheus.enabled=true --set networkPolicy.enabled=true
  run_matrix_case "07-mode-controller" --set manager.mode=controller
  run_matrix_case "08-mode-webhook" --set manager.mode=webhook --set webhook.enabled=true --set certManager.enabled=true
  run_matrix_case "09-mode-global" --set manager.mode=global
  run_matrix_case "10-mode-workspace-shard" --set manager.mode=workspace-shard --set manager.sharding.enabled=true --set manager.sharding.shardCount=2
  run_matrix_case "11-registry-harbor" --set registry.enabled=true --set registry.harbor.url=https://harbor.example.com --set registry.harbor.existingSecret=harbor-creds
  run_matrix_case "12-gateway-api" --set integrations.gatewayAPI.enabled=true --set platform.config.gateway.name=gw --set platform.config.gateway.namespace=gw-ns --set platform.config.ingress.domain=apps.example.com --set 'admissionPolicy.httprouteSectionNames={https}'
  run_matrix_case "13-image-policy" --set admissionPolicy.imagePolicy.enabled=true --set 'admissionPolicy.imagePolicy.allowedRegistries={harbor.example.com/}' --set admissionPolicy.imagePolicy.forbidLatestTag=true
  run_matrix_case "14-summary-metrics-omit-nodeslots" --set manager.metricsCardinality=summary --set manager.omitNodeSlotsInStatus=true --set prometheus.enabled=true --set prometheus.tlsConfig.caSecretName=custom-metrics-ca

  if [ "$matrix_failures" -eq 0 ]; then
    pass "all 14 Helm deployment profiles rendered cleanly"
  fi

  if command -v go >/dev/null 2>&1; then
    if go test -count=1 -run '^TestConsistencyHelmNullAndInvalidTopologyFail$' ./test/chart/... >"$tmp_dir/gate14.out" 2>&1; then
      pass "Helm null value blocks & invalid topology fail guards passed"
    else
      fail "Helm null / invalid topology guard failed:"
      sed 's/^/        /' "$tmp_dir/gate14.out" >&2
    fi
  fi
fi

# 15. VAP annotation/label literal alignment vs pkg/naming/naming.go ----------
section "15. VAP annotation/label literals <-> pkg/naming/naming.go"

grep -hoE '(security\.)?workspace\.scclabs\.dev/[a-z0-9-]+' \
  charts/workspace/templates/admission/*.yaml \
  charts/workspace/templates/rbac/*.yaml \
  charts/workspace/templates/webhook/*.yaml \
  | sort -u >"$tmp_dir/vap-keys.txt" || true

unknown_vap_keys=0
while IFS= read -r key; do
  [ -n "$key" ] || continue
  # Explicitly allow legacy/RBAC-aggregation keys that are intentionally not in pkg/naming/naming.go.
  case "$key" in
    workspace.scclabs.dev/aggregate-to-admin|\
    workspace.scclabs.dev/aggregate-to-agent-runner|\
    workspace.scclabs.dev/aggregate-to-catalog-viewer|\
    workspace.scclabs.dev/aggregate-to-edit|\
    workspace.scclabs.dev/aggregate-to-external-runner|\
    workspace.scclabs.dev/aggregate-to-member|\
    workspace.scclabs.dev/aggregate-to-view|\
    workspace.scclabs.dev/applied-template-defaults)
      continue ;;
  esac
  if ! grep -Fq "\"${key}\"" pkg/naming/naming.go; then
    fail "VAP/RBAC/Webhook literal ${key} is not declared in pkg/naming/naming.go (prevents typos like frozen-roleref)"
    unknown_vap_keys=$((unknown_vap_keys + 1))
  fi
done <"$tmp_dir/vap-keys.txt"
if [ "$unknown_vap_keys" -eq 0 ]; then
  pass "all $(wc -l <"$tmp_dir/vap-keys.txt" | tr -d ' ') VAP/RBAC/Webhook workspace.scclabs.dev/* literals verified against pkg/naming/naming.go"
fi

# 16. Full rendered VAP & Webhook CEL compilation -----------------------------
section "16. Rendered VAP & MutatingWebhookConfiguration CEL compilation (4 profiles)"

if command -v go >/dev/null 2>&1 && command -v helm >/dev/null 2>&1; then
  if go test -count=1 -run '^TestConsistencyRenderedVAPsCompileCEL$' ./test/chart/... >"$tmp_dir/gate16.out" 2>&1; then
    pass "all rendered ValidatingAdmissionPolicy & MutatingWebhookConfiguration CEL expressions compiled cleanly"
  else
    fail "VAP / Webhook CEL compilation failed:"
    sed 's/^/        /' "$tmp_dir/gate16.out" >&2
  fi
fi

# 17. Webhook -> VAP chained consistency gate ---------------------------------
section "17. Webhook -> VAP chained admission consistency (BUG-02, BUG-03, SEC-12, SEC-17)"

envtest_assets="${KUBEBUILDER_ASSETS:-}"
if [ -z "$envtest_assets" ] && [ -x "./bin/setup-envtest" ]; then
  envtest_assets="$(./bin/setup-envtest use --bin-dir "$ROOT_DIR/bin" -p path 2>/dev/null || true)"
fi
if [ -n "$envtest_assets" ] && command -v go >/dev/null 2>&1 && command -v helm >/dev/null 2>&1; then
  if KUBEBUILDER_ASSETS="$envtest_assets" go test -count=1 -run '^TestControllers$' ./internal/controller -ginkgo.focus="Gate 17" >"$tmp_dir/gate17.out" 2>&1; then
    pass "live envtest Webhook -> VAP chained admission specs passed"
  else
    fail "Webhook -> VAP chained admission gate failed:"
    sed 's/^/        /' "$tmp_dir/gate17.out" >&2
  fi
else
  # Offline fallback: verify the chained test package compiles cleanly.
  if go test -c -o /dev/null ./internal/controller/... >"$tmp_dir/gate17.out" 2>&1; then
    pass "Webhook -> VAP chained tests compile (envtest assets absent in offline environment)"
  else
    fail "Webhook -> VAP chained test compilation failed:"
    sed 's/^/        /' "$tmp_dir/gate17.out" >&2
  fi
fi

# 18. CLI subcommands & --format doc parity -----------------------------------
section "18. CLI subcommands & --format parity (internal/cli/ws/cmd.go <-> docs/{security,operations}.md)"

if [ ! -f "internal/cli/ws/cmd.go" ]; then
  fail "missing internal/cli/ws/cmd.go"
else
  missing_cmds=0
  for subcmd in capacity status suspend resume doctor simulate dry-run audit platform access version completion; do
    if ! grep -Fq "kubectl ws ${subcmd}" docs/security.md && ! grep -Fq "kubectl ws ${subcmd}" docs/operations.md; then
      fail "CLI subcommand 'kubectl ws ${subcmd}' missing from docs/security.md and docs/operations.md"
      missing_cmds=$((missing_cmds + 1))
    fi
  done
  for psub in create list kubeconfig revoke suspend resume delete; do
    if ! grep -Fq "kubectl ws platform ${psub}" docs/security.md; then
      fail "CLI subcommand 'kubectl ws platform ${psub}' missing from docs/security.md"
      missing_cmds=$((missing_cmds + 1))
    fi
  done
  for asub in create list kubeconfig set-role exec revoke suspend resume delete; do
    if ! grep -Fq "kubectl ws access ${asub}" docs/security.md; then
      fail "CLI subcommand 'kubectl ws access ${asub}' missing from docs/security.md"
      missing_cmds=$((missing_cmds + 1))
    fi
  done
  for fmt in table json yaml csv; do
    if ! grep -qE "audit.*${fmt}" docs/security.md || ! grep -qE "${fmt}" docs/operations.md; then
      fail "CLI audit --format ${fmt} missing from docs/security.md or docs/operations.md"
      missing_cmds=$((missing_cmds + 1))
    fi
  done
  if [ "$missing_cmds" -eq 0 ]; then
    pass "all CLI subcommands and audit formats documented consistently"
  fi
fi

# 19. Dead code & deprecated symbol regression guard --------------------------
section "19. Dead code & deprecated symbol regression guard"

dead_pattern='SharedSecretCache|ws-shared-|frozen-roleref|\$vr\.resourceName|devboxHardeningActions|func UncommentCode'
if grep -rnE "$dead_pattern" \
  --exclude-dir=.git --exclude-dir=bin --exclude-dir=vendor \
  --exclude='implementation-plan.md' --exclude='verify-consistency.sh' \
  api/ cmd/ internal/ pkg/ charts/ config/ test/ docs/ README.md >"$tmp_dir/dead-symbols.txt" 2>/dev/null; then
  fail "forbidden dead/deprecated symbol re-introduced:"
  sed 's/^/        /' "$tmp_dir/dead-symbols.txt" >&2
else
  pass "zero forbidden dead/deprecated symbols in codebase"
fi

if grep -rn 'trashRetention' config/samples/ >"$tmp_dir/sample-trash.txt" 2>/dev/null; then
  fail "deprecated trashRetention must not appear in config/samples/:"
  sed 's/^/        /' "$tmp_dir/sample-trash.txt" >&2
else
  pass "config/samples/ free of deprecated trashRetention"
fi

# 20. Supply-chain locks & Kustomize RBAC hygiene -----------------------------
section "20. Supply-chain locks & config/rbac hygiene"

if grep -nE 'version:[[:space:]]*latest' .custom-gcl.yml >"$tmp_dir/gcl-latest.txt" 2>/dev/null; then
  fail ".custom-gcl.yml must pin explicit module version (found version: latest):"
  sed 's/^/        /' "$tmp_dir/gcl-latest.txt" >&2
else
  pass ".custom-gcl.yml pins explicit plugin version"
fi

if ! grep -qE '^(ARG[[:space:]]+BASE_IMAGE=|FROM[[:space:]]+(--platform=[^[:space:]]+[[:space:]]+)?)golang:.*@sha256:[0-9a-f]{64}' Dockerfile || \
   ! grep -qE '^FROM[[:space:]]+gcr\.io/distroless/static:nonroot@sha256:[0-9a-f]{64}' Dockerfile; then
  fail "Dockerfile base images must be pinned by @sha256 digest"
else
  pass "Dockerfile base images pinned by @sha256 digest"
fi

if ! grep -qE '^defaultBaseImage:[[:space:]]*gcr\.io/distroless/static:nonroot@sha256:[0-9a-f]{64}' .ko.yaml; then
  fail ".ko.yaml defaultBaseImage must be pinned by @sha256 digest"
else
  pass ".ko.yaml defaultBaseImage pinned by @sha256 digest"
fi

if ! grep -Fq 'KO_SHA256' .github/workflows/release.yml || ! grep -Fq -- '--sbom=spdx' .github/workflows/release.yml; then
  fail ".github/workflows/release.yml must pin ko SHA256 checksum and enable --sbom=spdx"
else
  pass ".github/workflows/release.yml pins ko checksum and enables SPDX SBOM"
fi

extra_rbac="$(ls config/rbac/ 2>/dev/null | grep -v '^role\.yaml$' || true)"
if [ -n "$extra_rbac" ]; then
  fail "drifted legacy Kustomize files found in config/rbac/ (only generated role.yaml is permitted): $extra_rbac"
else
  pass "config/rbac/ contains only controller-gen role.yaml"
fi

# Summary ---------------------------------------------------------------------
section "Summary"
if [ "$errors" -ne 0 ]; then
  printf 'consistency check failed with %d error(s)\n' "$errors" >&2
  exit 1
fi
printf 'all 20 consistency gates passed\n'
