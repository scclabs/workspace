#!/usr/bin/env bash
# Syncs controller-gen CRDs from config/crd/bases/ into charts/workspace/templates/crd/
# while wrapping each manifest with crd.enabled and crd.keep Helm guards.
set -euo pipefail

for pair in \
  "workspace.scclabs.dev_instancetypes.yaml:instancetypes.workspace.scclabs.dev.yaml" \
  "workspace.scclabs.dev_resourcepools.yaml:resourcepools.workspace.scclabs.dev.yaml" \
  "workspace.scclabs.dev_workspaces.yaml:workspaces.workspace.scclabs.dev.yaml" \
  "workspace.scclabs.dev_namespacenetworks.yaml:namespacenetworks.workspace.scclabs.dev.yaml" \
  "workspace.scclabs.dev_namespacequotas.yaml:namespacequotas.workspace.scclabs.dev.yaml" \
  "workspace.scclabs.dev_namespacequeues.yaml:namespacequeues.workspace.scclabs.dev.yaml" \
  "workspace.scclabs.dev_namespaceaccesses.yaml:namespaceaccesses.workspace.scclabs.dev.yaml" \
  "workspace.scclabs.dev_namespaceregistries.yaml:namespaceregistries.workspace.scclabs.dev.yaml" \
  "workspace.scclabs.dev_namespaceobservabilities.yaml:namespaceobservabilities.workspace.scclabs.dev.yaml"; do
  src="config/crd/bases/${pair%%:*}"
  dst="charts/workspace/templates/crd/${pair##*:}"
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
