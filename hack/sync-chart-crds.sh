#!/usr/bin/env bash
# Syncs controller-gen CRDs from config/crd/bases/ into charts/workspace/templates/crd/
# while wrapping each manifest with crd.enabled and crd.keep Helm guards.
set -euo pipefail

rm -f charts/workspace/templates/crd/*.workspace.scclabs.dev.yaml

for src in config/crd/bases/workspace.scclabs.dev_*.yaml; do
  [ -f "$src" ] || continue
  plural="${src#config/crd/bases/workspace.scclabs.dev_}"
  plural="${plural%.yaml}"
  dst="charts/workspace/templates/crd/${plural}.workspace.scclabs.dev.yaml"
  awk '
    NR == 1 && $0 == "---" { print "{{- if .Values.crd.enabled }}"; next }
    /^  annotations:$/ && !done {
      print
      print "    {{- if .Values.crd.keep }}"
      print "    \"helm.sh/resource-policy\": keep"
      print "    {{- end }}"
      done = 1
      next
    }
    { print }
    END { print "{{- end }}" }
  ' "$src" > "$dst"
done
