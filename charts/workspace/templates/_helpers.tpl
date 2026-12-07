{{/*
Expand the name of the chart.
*/}}
{{- define "workspace.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "workspace.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Namespace for generated references.
Always uses the Helm release namespace.
*/}}
{{- define "workspace.namespaceName" -}}
{{- .Release.Namespace }}
{{- end }}

{{/*
Resource name with proper truncation for Kubernetes 63-character limit.
Takes a dict with:
  - .suffix: Resource name suffix (e.g., "metrics", "webhook")
  - .context: Template context (root context with .Values, .Release, etc.)
Dynamically calculates safe truncation to ensure total name length <= 63 chars.
*/}}
{{- define "workspace.resourceName" -}}
{{- $fullname := include "workspace.fullname" .context }}
{{- $suffix := .suffix }}
{{- $maxLen := sub 62 (len $suffix) | int }}
{{- if gt (len $fullname) $maxLen }}
{{- printf "%s-%s" (trunc $maxLen $fullname | trimSuffix "-") $suffix | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" $fullname $suffix | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}

{{/*
ServiceAccount name to use.
When enabled, use the chart's ServiceAccount name.
When disabled, serviceAccount.name must be set; use "default" to pick the namespace default ServiceAccount.
*/}}
{{- define "workspace.serviceAccountName" -}}
{{- if .Values.serviceAccount.enabled }}
{{- include "workspace.resourceName" (dict "suffix" "controller-manager" "context" .) }}
{{- else }}
{{- required "serviceAccount.name is required when serviceAccount.enabled=false (set name: default explicitly to use the namespace default ServiceAccount)" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Raw identity namespace resolution (without recursion) with deprecated fallback.
*/}}
{{- define "workspace.rawAccountsNamespace" -}}
{{- $id := .Values.identity | default dict -}}
{{- $pc := (.Values.rbac | default dict).platformClient | default dict -}}
{{- default (default "workspace-accounts" $pc.accountsNamespace) $id.accountsNamespace -}}
{{- end }}

{{- define "workspace.rawManagersNamespace" -}}
{{- $id := .Values.identity | default dict -}}
{{- default "workspace-managers" $id.managersNamespace -}}
{{- end }}

{{/*
Validate identity namespaces: distinct, valid DNS-1123 labels, and not reserved or equal to release namespace.
*/}}
{{- define "workspace.validateIdentityNamespaces" -}}
{{- $acc := include "workspace.rawAccountsNamespace" . -}}
{{- $mgr := include "workspace.rawManagersNamespace" . -}}
{{- $dnsRe := "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" -}}
{{- range $entry := list (dict "key" "identity.accountsNamespace" "val" $acc) (dict "key" "identity.managersNamespace" "val" $mgr) -}}
{{- if or (gt (len $entry.val) 63) (not (regexMatch $dnsRe $entry.val)) -}}
{{- fail (printf "%s (%q) must be a valid DNS-1123 label of at most 63 characters" $entry.key $entry.val) -}}
{{- end -}}
{{- if eq $entry.val $.Release.Namespace -}}
{{- fail (printf "%s (%q) must not equal the release namespace (%q)" $entry.key $entry.val $.Release.Namespace) -}}
{{- end -}}
{{- if or (eq $entry.val "default") (hasPrefix "kube-" $entry.val) -}}
{{- fail (printf "%s (%q) must not use a reserved Kubernetes namespace" $entry.key $entry.val) -}}
{{- end -}}
{{- end -}}
{{- if eq $acc $mgr -}}
{{- fail (printf "identity.accountsNamespace and identity.managersNamespace must be distinct (both are %q)" $acc) -}}
{{- end -}}
{{- end }}

{{- define "workspace.accountsNamespace" -}}
{{- include "workspace.validateIdentityNamespaces" . -}}
{{- include "workspace.rawAccountsNamespace" . -}}
{{- end }}

{{- define "workspace.managersNamespace" -}}
{{- include "workspace.validateIdentityNamespaces" . -}}
{{- include "workspace.rawManagersNamespace" . -}}
{{- end }}

{{/*
Validated deployment profile: "ai" (default) or "basic".
*/}}
{{- define "workspace.profile" -}}
{{- $p := default "ai" .Values.profile -}}
{{- if not (or (eq $p "ai") (eq $p "basic")) -}}
{{- fail (printf "invalid profile %q: must be \"ai\" or \"basic\"" $p) -}}
{{- end -}}
{{- $p -}}
{{- end }}

{{- define "workspace.isBasicProfile" -}}
{{- if eq (include "workspace.profile" .) "basic" }}true{{ else }}false{{ end -}}
{{- end }}

{{- define "workspace.kueueEnabled" -}}
{{- if and .Values.kueue (not (kindIs "invalid" .Values.kueue.enabled)) -}}
{{- printf "%t" .Values.kueue.enabled -}}
{{- else if eq (include "workspace.isBasicProfile" .) "true" -}}
false
{{- else -}}
true
{{- end -}}
{{- end }}

{{- define "workspace.resourcePoolEnabled" -}}
{{- if and .Values.resourcePool (not (kindIs "invalid" .Values.resourcePool.enabled)) -}}
{{- printf "%t" .Values.resourcePool.enabled -}}
{{- else if eq (include "workspace.isBasicProfile" .) "true" -}}
false
{{- else -}}
true
{{- end -}}
{{- end }}

{{- define "workspace.requireDevBoxPolicy" -}}
{{- if and .Values.admissionPolicy (not (kindIs "invalid" .Values.admissionPolicy.requireDevBoxInstanceTypeAndQueue)) -}}
{{- printf "%t" .Values.admissionPolicy.requireDevBoxInstanceTypeAndQueue -}}
{{- else if eq (include "workspace.isBasicProfile" .) "true" -}}
false
{{- else -}}
true
{{- end -}}
{{- end }}

{{- define "workspace.requireKueueOnStandalonePods" -}}
{{- if and .Values.admissionPolicy (not (kindIs "invalid" .Values.admissionPolicy.requireKueueOnStandalonePods)) -}}
{{- printf "%t" .Values.admissionPolicy.requireKueueOnStandalonePods -}}
{{- else -}}
{{- include "workspace.kueueEnabled" . -}}
{{- end -}}
{{- end }}

{{- define "workspace.trustedSAPrefixesCSV" -}}
{{- if and .Values.admissionPolicy (not (kindIs "invalid" .Values.admissionPolicy.trustedServiceAccountPrefixes)) -}}
{{- join "," .Values.admissionPolicy.trustedServiceAccountPrefixes -}}
{{- else if eq (include "workspace.isBasicProfile" .) "true" -}}
{{- "" -}}
{{- else -}}
system:serviceaccount:workspace-system:,system:serviceaccount:devbox-system:,system:serviceaccount:kubeport-system:
{{- end -}}
{{- end }}

{{- define "workspace.trustedSAPrefixesCEL" -}}
{{- $releasePrefix := printf "system:serviceaccount:%s:" .Release.Namespace -}}
{{- $csv := include "workspace.trustedSAPrefixesCSV" . -}}
{{- $extra := list -}}
{{- if ne $csv "" -}}
{{-   $extra = splitList "," $csv -}}
{{- end -}}
{{- $all := concat (list $releasePrefix) $extra | uniq -}}
{{- range $i, $p := $all }}{{ if $i }}, {{ end }}'{{ $p }}'{{- end -}}
{{- end }}

{{- define "workspace.controllerEnabled" -}}
{{- $name := .name -}}
{{- $ctx := .context -}}
{{- $c := $ctx.Values.controllers | default dict -}}
{{- $wsEnabled := true -}}
{{- if and (hasKey $c "workspace") (not (kindIs "invalid" $c.workspace)) -}}
{{-   $wsEnabled = $c.workspace -}}
{{- end -}}
{{- if eq $name "resourcepool" -}}
{{-   if and (hasKey $c "resourcePool") (not (kindIs "invalid" $c.resourcePool)) -}}
{{-     printf "%t" $c.resourcePool -}}
{{-   else -}}
{{-     include "workspace.resourcePoolEnabled" $ctx -}}
{{-   end -}}
{{- else if and $wsEnabled (or (eq $name "network") (eq $name "quota") (eq $name "queue")) -}}
true
{{- else if hasKey $c $name -}}
{{-   if kindIs "invalid" (index $c $name) -}}
true
{{-   else -}}
{{-     printf "%t" (index $c $name) -}}
{{-   end -}}
{{- else -}}
true
{{- end -}}
{{- end }}

{{- define "workspace.controllersCSV" -}}
{{- $enabled := list -}}
{{- range $name := list "workspace" "resourcepool" "network" "quota" "queue" "access" "registry" "observability" -}}
{{-   if eq (include "workspace.controllerEnabled" (dict "name" $name "context" $)) "true" -}}
{{-     $enabled = append $enabled $name -}}
{{-   end -}}
{{- end -}}
{{- join "," $enabled -}}
{{- end }}

{{- define "workspace.webhookEnabled" -}}
{{- $ws := eq (include "workspace.controllerEnabled" (dict "name" "workspace" "context" .)) "true" -}}
{{- $queue := eq (include "workspace.controllerEnabled" (dict "name" "queue" "context" .)) "true" -}}
{{- $wh := .Values.webhook | default dict -}}
{{- if and $wh.enabled (or $ws $queue) -}}
true
{{- else -}}
false
{{- end -}}
{{- end }}

{{- define "workspace.legacyWorkspaceLabelBinding" -}}
{{- if and .Values.admissionPolicy (hasKey .Values.admissionPolicy "legacyWorkspaceLabelBinding") (not (kindIs "invalid" .Values.admissionPolicy.legacyWorkspaceLabelBinding)) -}}
{{-   printf "%t" .Values.admissionPolicy.legacyWorkspaceLabelBinding -}}
{{- else -}}
true
{{- end -}}
{{- end }}

{{- define "workspace.clusterAdminGroupsCEL" -}}
{{- $groups := list "system:masters" "kubeadm:cluster-admins" -}}
{{- if and .Values.admissionPolicy (hasKey .Values.admissionPolicy "clusterAdminGroups") (not (kindIs "invalid" .Values.admissionPolicy.clusterAdminGroups)) -}}
{{-   $groups = .Values.admissionPolicy.clusterAdminGroups -}}
{{- end -}}
{{- range $i, $g := $groups }}{{ if $i }}, {{ end }}'{{ $g }}'{{- end -}}
{{- end }}

{{- define "workspace.cniStatusSAsCEL" -}}
{{- $sas := list "system:serviceaccount:spiderpool:spiderpool-agent" "system:serviceaccount:kube-system:spiderpool-agent" "system:serviceaccount:kube-system:multus" "system:serviceaccount:kube-system:kube-multus-ds" "system:serviceaccount:spiderpool:multus" -}}
{{- if and .Values.admissionPolicy (hasKey .Values.admissionPolicy "cniStatusServiceAccounts") (not (kindIs "invalid" .Values.admissionPolicy.cniStatusServiceAccounts)) -}}
{{-   $sas = .Values.admissionPolicy.cniStatusServiceAccounts -}}
{{- end -}}
{{- range $i, $s := $sas }}{{ if $i }}, {{ end }}'{{ $s }}'{{- end -}}
{{- end }}

{{- define "workspace.imagePolicyRegistriesCEL" -}}
{{- $imgPol := (.Values.admissionPolicy | default dict).imagePolicy | default dict -}}
{{- $regs := $imgPol.allowedRegistries | default list -}}
{{- range $i, $r := $regs -}}
{{-   if or (not (kindIs "string" $r)) (eq $r "") (contains "'" $r) (contains "\\" $r) (regexMatch "[[:space:]]" $r) -}}
{{-     fail (printf "admissionPolicy.imagePolicy.allowedRegistries entry %q must be a non-empty string without single quotes, backslashes, or whitespace" $r) -}}
{{-   end -}}
{{-   if $i }}, {{ end }}'{{ $r }}'
{{- end -}}
{{- end }}
