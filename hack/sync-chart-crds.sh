#!/usr/bin/env bash
# Syncs controller-gen CRDs from config/crd/bases/ into charts/workspace/templates/crd/
# while wrapping each manifest with crd.enabled and crd.keep Helm guards.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

rm -f charts/workspace/templates/crd/*.workspace.scclabs.dev.yaml

for src in config/crd/bases/workspace.scclabs.dev_*.yaml; do
  [ -f "$src" ] || continue
  plural="${src#config/crd/bases/workspace.scclabs.dev_}"
  plural="${plural%.yaml}"
  dst="charts/workspace/templates/crd/${plural}.workspace.scclabs.dev.yaml"
  has_annotations=0
  if grep -q '^  annotations:$' "$src"; then
    has_annotations=1
  fi
  awk -v has_ann="$has_annotations" '
    BEGIN { print "{{- if .Values.crd.enabled }}" }
    NR == 1 && $0 == "---" { next }
    has_ann == 1 && /^  annotations:$/ && !done {
      print
      print "    {{- if .Values.crd.keep }}"
      print "    \"helm.sh/resource-policy\": keep"
      print "    {{- end }}"
      done = 1
      next
    }
    has_ann == 0 && /^metadata:$/ && !done {
      print
      print "  {{- if .Values.crd.keep }}"
      print "  annotations:"
      print "    \"helm.sh/resource-policy\": keep"
      print "  {{- end }}"
      done = 1
      next
    }
    { print }
    END { print "{{- end }}" }
  ' "$src" > "$dst"
done
