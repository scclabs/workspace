#!/usr/bin/env bash
# Issues a scoped kubeconfig via ServiceAccount + TokenRequest:
#   - External tenant mode (--workspace <ws>): creates SA in workspace-accounts,
#     binds workspace-external-runner in the Workspace namespace and
#     workspace-catalog-viewer cluster-wide, and outputs a kubeconfig locked to
#     that namespace.
#   - Internal platform mode (--platform): issues a token for the platform
#     client ServiceAccount in workspace-system.
set -euo pipefail

ACCOUNTS_NS="${ACCOUNTS_NS:-workspace-accounts}"
SYSTEM_NS="${SYSTEM_NS:-workspace-system}"
PLATFORM_SA="${PLATFORM_SA:-workspace-platform-client}"
DURATION="${DURATION:-2160h}"
MODE=""
WORKSPACE=""
OUTPUT=""

usage() {
  cat <<'EOF'
Usage:
  hack/issue-kubeconfig.sh --workspace <workspace-name> [--duration 2160h] [--output <file>]
  hack/issue-kubeconfig.sh --platform [--duration 2160h] [--output <file>]

Environment overrides:
  ACCOUNTS_NS  Namespace holding external tenant ServiceAccounts (default: workspace-accounts)
  SYSTEM_NS    Namespace holding platform client ServiceAccount (default: workspace-system)
  PLATFORM_SA  Platform client ServiceAccount name (default: workspace-platform-client)
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --workspace)
      MODE="external"
      WORKSPACE="${2:-}"
      shift 2
      ;;
    --platform)
      MODE="platform"
      shift
      ;;
    --duration)
      DURATION="${2:-}"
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

CLUSTER_NAME="$(kubectl config view --minify -o jsonpath='{.clusters[0].name}')"
CLUSTER_SERVER="$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}')"
CLUSTER_CA="$(kubectl config view --raw --minify -o jsonpath='{.clusters[0].cluster.certificate-authority-data}')"
if [[ -z "$CLUSTER_CA" ]]; then
  CA_FILE="$(kubectl config view --raw --minify -o jsonpath='{.clusters[0].cluster.certificate-authority}')"
  if [[ -n "$CA_FILE" && -f "$CA_FILE" ]]; then
    CLUSTER_CA="$(base64 < "$CA_FILE" | tr -d '\n')"
  fi
fi

if [[ -z "$CLUSTER_SERVER" ]]; then
  echo "Failed to read cluster server from current kubectl context" >&2
  exit 1
fi

if [[ "$MODE" == "external" ]]; then
  if [[ -z "$WORKSPACE" ]]; then
    echo "--workspace requires a Workspace name" >&2
    exit 1
  fi
  TARGET_NS="$(kubectl get workspaces.workspace.scclabs.dev "$WORKSPACE" -o jsonpath='{.status.namespace}')"
  if [[ -z "$TARGET_NS" ]]; then
    echo "Workspace $WORKSPACE has no status.namespace yet" >&2
    exit 1
  fi

  SA_NAME="tenant-${WORKSPACE}"
  SA_NS="$ACCOUNTS_NS"
  CONTEXT_NS="$TARGET_NS"
  USER_NAME="${SA_NAME}@${CLUSTER_NAME}"

  kubectl create namespace "$ACCOUNTS_NS" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  kubectl -n "$ACCOUNTS_NS" create serviceaccount "$SA_NAME" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  kubectl -n "$TARGET_NS" create rolebinding "${SA_NAME}-runner" \
    --clusterrole=workspace-external-runner \
    --serviceaccount="${ACCOUNTS_NS}:${SA_NAME}" \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  kubectl create clusterrolebinding workspace-external-catalog \
    --clusterrole=workspace-catalog-viewer \
    --group="system:serviceaccounts:${ACCOUNTS_NS}" \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null
else
  if ! kubectl -n "$SYSTEM_NS" get serviceaccount "$PLATFORM_SA" >/dev/null 2>&1 &&
     kubectl -n kubeport-system get serviceaccount "$PLATFORM_SA" >/dev/null 2>&1; then
    SYSTEM_NS="kubeport-system"
  fi
  SA_NAME="$PLATFORM_SA"
  SA_NS="$SYSTEM_NS"
  CONTEXT_NS="$SYSTEM_NS"
  USER_NAME="${SA_NAME}@${CLUSTER_NAME}"
fi

TOKEN="$(kubectl -n "$SA_NS" create token "$SA_NAME" --duration="$DURATION")"

render_kubeconfig() {
  cat <<EOF
apiVersion: v1
kind: Config
clusters:
- name: ${CLUSTER_NAME}
  cluster:
    server: ${CLUSTER_SERVER}
    certificate-authority-data: ${CLUSTER_CA}
contexts:
- name: ${USER_NAME}
  context:
    cluster: ${CLUSTER_NAME}
    namespace: ${CONTEXT_NS}
    user: ${USER_NAME}
current-context: ${USER_NAME}
users:
- name: ${USER_NAME}
  user:
    token: ${TOKEN}
EOF
}

if [[ -n "$OUTPUT" ]]; then
  umask 077
  render_kubeconfig > "$OUTPUT"
  echo "Wrote kubeconfig for ${SA_NS}/${SA_NAME} (namespace=${CONTEXT_NS}, duration=${DURATION}) to ${OUTPUT}" >&2
else
  render_kubeconfig
fi
