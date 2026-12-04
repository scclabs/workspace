#!/usr/bin/env bash
# Compatibility wrapper delegating to kubectl-ws (cmd/kubectl-ws):
#   - External tenant mode (--workspace <ws>): creates/reuses a Tier 2 tenant
#     account in workspace-accounts and issues a scoped kubeconfig.
#   - Global platform mode (--platform): creates/reuses a Tier 1 platform
#     manager account in workspace-managers and issues a kubeconfig.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

DURATION="${DURATION:-24h}"
MODE=""
WORKSPACE=""
SUBJECT=""
ROLE="runner"
PLATFORM_NAME="${PLATFORM_SA:-workspace-platform-client}"
OUTPUT=""
KUBE_CONTEXT=""

usage() {
  cat <<'EOF'
Usage (deprecated wrapper; prefer `kubectl ws` / `bin/kubectl-ws` directly):
  hack/issue-kubeconfig.sh --workspace <workspace-name> [--subject <user>] [--role runner|admin|view] [--duration 24h] [--context <ctx>] [--output <file>]
  hack/issue-kubeconfig.sh --platform [--name <platform-name>] [--duration 24h] [--context <ctx>] [--output <file>]

Environment overrides:
  WORKSPACE_ACCOUNTS_NAMESPACE  Tenant accounts namespace (default: workspace-accounts; legacy alias: ACCOUNTS_NS)
  WORKSPACE_MANAGERS_NAMESPACE  Platform managers namespace (default: workspace-managers)
  WORKSPACE_NAMESPACE           Operator release namespace (default: workspace-system; legacy alias: SYSTEM_NS)
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --workspace)
      MODE="external"
      WORKSPACE="${2:-}"
      shift 2
      ;;
    --subject)
      SUBJECT="${2:-}"
      shift 2
      ;;
    --role)
      ROLE="${2:-}"
      shift 2
      ;;
    --platform)
      MODE="platform"
      shift
      ;;
    --name)
      PLATFORM_NAME="${2:-}"
      shift 2
      ;;
    --duration)
      DURATION="${2:-}"
      shift 2
      ;;
    --context)
      KUBE_CONTEXT="${2:-}"
      shift 2
      ;;
    --output|-o)
      OUTPUT="${2:-}"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown argument: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if [[ -z "$MODE" ]]; then
  usage >&2
  exit 1
fi

if [[ -n "${ACCOUNTS_NS:-}" && -z "${WORKSPACE_ACCOUNTS_NAMESPACE:-}" ]]; then
  export WORKSPACE_ACCOUNTS_NAMESPACE="$ACCOUNTS_NS"
fi
if [[ -n "${SYSTEM_NS:-}" && -z "${WORKSPACE_NAMESPACE:-}" ]]; then
  export WORKSPACE_NAMESPACE="$SYSTEM_NS"
fi

run_cli() {
  if [[ -x "${REPO_ROOT}/bin/kubectl-ws" ]]; then
    exec "${REPO_ROOT}/bin/kubectl-ws" "$@"
  elif command -v kubectl-ws >/dev/null 2>&1; then
    exec kubectl-ws "$@"
  else
    exec go -C "${REPO_ROOT}" run ./cmd/kubectl-ws "$@"
  fi
}

COMMON_ARGS=()
if [[ -n "$KUBE_CONTEXT" ]]; then
  COMMON_ARGS+=(--context "$KUBE_CONTEXT")
fi

OUT_ARGS=()
if [[ -n "$OUTPUT" ]]; then
  OUT_ARGS+=(-o "$OUTPUT")
else
  OUT_ARGS+=(--stdout)
fi

if [[ "$MODE" == "external" ]]; then
  if [[ -z "$WORKSPACE" ]]; then
    echo "--workspace requires a Workspace name" >&2
    exit 1
  fi
  if [[ -z "$SUBJECT" ]]; then
    SUBJECT="default"
  fi
  run_cli "${COMMON_ARGS[@]}" access create "$SUBJECT" \
    --workspace "$WORKSPACE" \
    --role "$ROLE" \
    --issue \
    --duration "$DURATION" \
    "${OUT_ARGS[@]}"
else
  run_cli "${COMMON_ARGS[@]}" platform create "$PLATFORM_NAME" \
    --issue \
    --duration "$DURATION" \
    "${OUT_ARGS[@]}"
fi
