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
{{- $sa := .Values.serviceAccount | default dict -}}
{{- if or (not (hasKey $sa "enabled")) $sa.enabled }}
{{- include "workspace.resourceName" (dict "suffix" "controller-manager" "context" .) }}
{{- else }}
{{- required "serviceAccount.name is required when serviceAccount.enabled=false (set name: default explicitly to use the namespace default ServiceAccount)" $sa.name }}
{{- end }}
{{- end }}

{{/*
Effective webhook TLS certificate Secret name.
*/}}
{{- define "workspace.webhookCertSecretName" -}}
{{- $wh := .Values.webhook | default dict -}}
{{- $wh.secretName | default (include "workspace.resourceName" (dict "suffix" "webhook-server-cert" "context" .)) -}}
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

{{/*
Opt-in integration toggle helper (null-safe under --reuse-values).
profile=basic forces all optional/AI integrations off cleanly.
Input dict:
  - name: integration key under .Values.integrations (e.g. "devbox", "overlayNRI", "juicefsMask",
          "gatewayAPI", "kubeflow", "ray", "jobset", "lws", "agents")
  - context: root template context
*/}}
{{- define "workspace.integrationEnabled" -}}
{{- $ctx := .context -}}
{{- $name := .name -}}
{{- if eq (include "workspace.isBasicProfile" $ctx) "true" -}}
false
{{- else -}}
{{-   $integrations := $ctx.Values.integrations | default dict -}}
{{-   if and (kindIs "map" $integrations) (hasKey $integrations $name) -}}
{{-     $entry := index $integrations $name -}}
{{-     if and (kindIs "map" $entry) (hasKey $entry "enabled") (not (kindIs "invalid" $entry.enabled)) $entry.enabled -}}
true
{{-     else -}}
false
{{-     end -}}
{{-   else -}}
false
{{-   end -}}
{{- end -}}
{{- end }}

{{- define "workspace.kueueEnabled" -}}
{{- $kueue := .Values.kueue | default dict -}}
{{- if and (hasKey $kueue "enabled") (not (kindIs "invalid" $kueue.enabled)) -}}
{{- printf "%t" $kueue.enabled -}}
{{- else if eq (include "workspace.isBasicProfile" .) "true" -}}
false
{{- else -}}
true
{{- end -}}
{{- end }}

{{- define "workspace.resourcePoolEnabled" -}}
{{- $rp := .Values.resourcePool | default dict -}}
{{- if and (hasKey $rp "enabled") (not (kindIs "invalid" $rp.enabled)) -}}
{{- printf "%t" $rp.enabled -}}
{{- else if eq (include "workspace.isBasicProfile" .) "true" -}}
false
{{- else -}}
true
{{- end -}}
{{- end }}

{{- define "workspace.requireDevBoxPolicy" -}}
{{- if ne (include "workspace.integrationEnabled" (dict "name" "devbox" "context" .)) "true" -}}
false
{{- else -}}
{{-   $adm := .Values.admissionPolicy | default dict -}}
{{-   if and (hasKey $adm "requireDevBoxInstanceTypeAndQueue") (not (kindIs "invalid" $adm.requireDevBoxInstanceTypeAndQueue)) -}}
{{-     printf "%t" $adm.requireDevBoxInstanceTypeAndQueue -}}
{{-   else -}}
true
{{-   end -}}
{{- end -}}
{{- end }}

{{- define "workspace.requireKueueOnStandalonePods" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- if and (hasKey $adm "requireKueueOnStandalonePods") (not (kindIs "invalid" $adm.requireKueueOnStandalonePods)) -}}
{{- printf "%t" $adm.requireKueueOnStandalonePods -}}
{{- else -}}
{{- include "workspace.kueueEnabled" . -}}
{{- end -}}
{{- end }}

{{/*
Hardening policy actions with backward-compatible fallback from deprecated
admissionPolicy.devboxHardeningActions to admissionPolicy.hardeningPolicyActions.
Returns JSON {"items": [...]}.
*/}}
{{- define "workspace.hardeningPolicyActionsData" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $actions := coalesce $adm.hardeningPolicyActions $adm.devboxHardeningActions (list "Deny") -}}
{{- dict "items" $actions | toJson -}}
{{- end }}

{{/*
Strict shared CEL string-list sanitizer.
Fails rendering on non-string, empty string "", single quote ', backslash \, or whitespace entries.
When requireSAPrefix=true, also validates every entry uses "system:serviceaccount:<namespace>:" format.
Input dict:
  - items: list of strings
  - field: values path for error messages
  - requireSAPrefix: optional bool
*/}}
{{- define "workspace.celStringList" -}}
{{- $items := .items | default list -}}
{{- $field := .field -}}
{{- $requireSAPrefix := .requireSAPrefix | default false -}}
{{- if not (kindIs "slice" $items) -}}
{{-   fail (printf "%s must be a list of strings" $field) -}}
{{- end -}}
{{- range $i, $v := $items -}}
{{-   if or (not (kindIs "string" $v)) (eq $v "") (contains "'" $v) (contains "\"" $v) (contains "\\" $v) (regexMatch "[[:space:]]" $v) (regexMatch "[[:cntrl:]]" $v) -}}
{{-     fail (printf "%s[%d] (%v) must be a non-empty string without single quotes, double quotes, backslashes, control characters, or whitespace" $field $i $v) -}}
{{-   end -}}
{{-   if $requireSAPrefix -}}
{{-     if not (and (hasPrefix "system:serviceaccount:" $v) (hasSuffix ":" $v)) -}}
{{-       fail (printf "%s[%d] (%q) must start with \"system:serviceaccount:\" and end with \":\" (e.g. \"system:serviceaccount:my-ns:\")" $field $i $v) -}}
{{-     end -}}
{{-     $nsPart := trimPrefix "system:serviceaccount:" $v | trimSuffix ":" -}}
{{-     if or (eq $nsPart "") (contains ":" $nsPart) -}}
{{-       fail (printf "%s[%d] (%q) must specify a single namespace in \"system:serviceaccount:<namespace>:\" format" $field $i $v) -}}
{{-     end -}}
{{-   end -}}
{{-   if $i }}, {{ end }}'{{ $v }}'
{{- end -}}
{{- end }}

{{/*
Extra trusted ServiceAccount prefixes beyond the release namespace.
Defaults to empty (release namespace only), adding devbox-system only when
integrations.devbox.enabled=true. Returns JSON {"items": [...]}.
*/}}
{{- define "workspace.trustedSAPrefixesExtraData" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $extra := list -}}
{{- if and (hasKey $adm "trustedServiceAccountPrefixes") (not (kindIs "invalid" $adm.trustedServiceAccountPrefixes)) -}}
{{-   $extra = $adm.trustedServiceAccountPrefixes -}}
{{-   $_ := include "workspace.celStringList" (dict "items" $extra "field" "admissionPolicy.trustedServiceAccountPrefixes" "requireSAPrefix" true) -}}
{{- else if eq (include "workspace.integrationEnabled" (dict "name" "devbox" "context" .)) "true" -}}
{{-   $extra = list "system:serviceaccount:devbox-system:" -}}
{{- end -}}
{{- dict "items" ($extra | uniq) | toJson -}}
{{- end }}

{{- define "workspace.trustedSAPrefixesCSV" -}}
{{- $extra := (include "workspace.trustedSAPrefixesExtraData" . | fromJson).items -}}
{{- join "," $extra -}}
{{- end }}

{{- define "workspace.trustedSAPrefixesCEL" -}}
{{- $releasePrefix := printf "system:serviceaccount:%s:" .Release.Namespace -}}
{{- $extra := (include "workspace.trustedSAPrefixesExtraData" . | fromJson).items -}}
{{- $all := concat (list $releasePrefix) $extra | uniq -}}
{{- include "workspace.celStringList" (dict "items" $all "field" "admissionPolicy.trustedServiceAccountPrefixes" "requireSAPrefix" true) -}}
{{- end }}

{{/*
Explicit allowlist of trusted system controller namespaces for VAPs and
platform.config.security.trustedControllerNamespaces.
Defaults to ["kube-system", "kueue-system"] plus enabled integration controller namespaces.
Returns JSON {"items": [...]}.
*/}}
{{- define "workspace.trustedControllerNamespacesData" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $list := list -}}
{{- if and (hasKey $adm "trustedControllerNamespaces") (not (kindIs "invalid" $adm.trustedControllerNamespaces)) -}}
{{-   $list = $adm.trustedControllerNamespaces -}}
{{- else -}}
{{-   $list = list "kube-system" "kueue-system" -}}
{{-   if eq (include "workspace.integrationEnabled" (dict "name" "devbox" "context" .)) "true" -}}
{{-     $list = append $list "devbox-system" -}}
{{-   end -}}
{{-   if eq (include "workspace.integrationEnabled" (dict "name" "kubeflow" "context" .)) "true" -}}
{{-     $list = concat $list (list "kubeflow" "kubeflow-system") -}}
{{-   end -}}
{{-   if eq (include "workspace.integrationEnabled" (dict "name" "ray" "context" .)) "true" -}}
{{-     $list = concat $list (list "ray-system" "kuberay-system") -}}
{{-   end -}}
{{-   if eq (include "workspace.integrationEnabled" (dict "name" "jobset" "context" .)) "true" -}}
{{-     $list = append $list "jobset-system" -}}
{{-   end -}}
{{-   if eq (include "workspace.integrationEnabled" (dict "name" "lws" "context" .)) "true" -}}
{{-     $list = append $list "lws-system" -}}
{{-   end -}}
{{-   if eq (include "workspace.integrationEnabled" (dict "name" "agents" "context" .)) "true" -}}
{{-     $list = append $list "agent-sandbox-system" -}}
{{-   end -}}
{{- end -}}
{{- $_ := include "workspace.celStringList" (dict "items" $list "field" "admissionPolicy.trustedControllerNamespaces") -}}
{{- dict "items" ($list | uniq) | toJson -}}
{{- end }}

{{- define "workspace.trustedControllerNamespacesCEL" -}}
{{- $items := (include "workspace.trustedControllerNamespacesData" . | fromJson).items -}}
{{- include "workspace.celStringList" (dict "items" $items "field" "admissionPolicy.trustedControllerNamespaces") -}}
{{- end }}

{{/*
CSI mask ConfigMap names protected by secret-policy and driving PVC/StorageClass
webhook RBAC in manager-role. Returns JSON {"items": [...]}.
*/}}
{{- define "workspace.csiMaskConfigMapsData" -}}
{{- $names := list -}}
{{- if eq (include "workspace.integrationEnabled" (dict "name" "juicefsMask" "context" .)) "true" -}}
{{-   $names = append $names "workspace-jfs-mask" -}}
{{- end -}}
{{- $platform := .Values.platform | default dict -}}
{{- $cfg := $platform.config | default dict -}}
{{- $storage := $cfg.storage | default dict -}}
{{- $masks := $storage.csiConfigMasks | default list -}}
{{- if kindIs "slice" $masks -}}
{{-   range $m := $masks -}}
{{-     if kindIs "map" $m -}}
{{-       $cmName := default "workspace-jfs-mask" $m.configMapName -}}
{{-       $names = append $names $cmName -}}
{{-     end -}}
{{-   end -}}
{{- end -}}
{{- $names = $names | uniq -}}
{{- if gt (len $names) 0 -}}
{{-   $_ := include "workspace.celStringList" (dict "items" $names "field" "platform.config.storage.csiConfigMasks[].configMapName") -}}
{{- end -}}
{{- dict "items" $names | toJson -}}
{{- end }}

{{- define "workspace.hasCSIConfigMasks" -}}
{{- $items := (include "workspace.csiMaskConfigMapsData" . | fromJson).items -}}
{{- if gt (len $items) 0 }}true{{ else }}false{{ end -}}
{{- end }}

{{- define "workspace.csiMaskConfigMapsCEL" -}}
{{- $items := (include "workspace.csiMaskConfigMapsData" . | fromJson).items -}}
{{- include "workspace.celStringList" (dict "items" $items "field" "platform.config.storage.csiConfigMasks[].configMapName") -}}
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
{{- else if eq $name "sync" -}}
{{-   if and (hasKey $c "sync") (not (kindIs "invalid" $c.sync)) -}}
{{-     printf "%t" $c.sync -}}
{{-   else -}}
{{-     printf "%t" $wsEnabled -}}
{{-   end -}}
{{- else if and $wsEnabled (or (eq $name "network") (eq $name "quota") (eq $name "queue") (eq $name "storage")) -}}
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
{{- range $name := list "workspace" "resourcepool" "network" "quota" "queue" "access" "storage" "sync" -}}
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
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- if and (hasKey $adm "legacyWorkspaceLabelBinding") (not (kindIs "invalid" $adm.legacyWorkspaceLabelBinding)) -}}
{{-   printf "%t" $adm.legacyWorkspaceLabelBinding -}}
{{- else -}}
true
{{- end -}}
{{- end }}

{{- define "workspace.clusterAdminGroupsCEL" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $groups := list "system:masters" "kubeadm:cluster-admins" -}}
{{- if and (hasKey $adm "clusterAdminGroups") (not (kindIs "invalid" $adm.clusterAdminGroups)) -}}
{{-   $groups = $adm.clusterAdminGroups -}}
{{- end -}}
{{- include "workspace.celStringList" (dict "items" $groups "field" "admissionPolicy.clusterAdminGroups") -}}
{{- end }}

{{- define "workspace.clusterAdminUsersCEL" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $users := list -}}
{{- if and (hasKey $adm "clusterAdminUsers") (not (kindIs "invalid" $adm.clusterAdminUsers)) -}}
{{-   $users = $adm.clusterAdminUsers -}}
{{- end -}}
{{- include "workspace.celStringList" (dict "items" $users "field" "admissionPolicy.clusterAdminUsers") -}}
{{- end }}

{{- define "workspace.cniStatusSAsCEL" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $sas := list "system:serviceaccount:spiderpool:spiderpool-agent" "system:serviceaccount:kube-system:spiderpool-agent" "system:serviceaccount:kube-system:multus" "system:serviceaccount:kube-system:kube-multus-ds" "system:serviceaccount:spiderpool:multus" -}}
{{- if and (hasKey $adm "cniStatusServiceAccounts") (not (kindIs "invalid" $adm.cniStatusServiceAccounts)) -}}
{{-   $sas = $adm.cniStatusServiceAccounts -}}
{{- end -}}
{{- include "workspace.celStringList" (dict "items" $sas "field" "admissionPolicy.cniStatusServiceAccounts") -}}
{{- end }}

{{- define "workspace.imagePolicyRegistriesCEL" -}}
{{- $imgPol := (.Values.admissionPolicy | default dict).imagePolicy | default dict -}}
{{- $regs := $imgPol.allowedRegistries | default list -}}
{{- include "workspace.celStringList" (dict "items" $regs "field" "admissionPolicy.imagePolicy.allowedRegistries") -}}
{{- end }}

{{- define "workspace.protectedManagedByCEL" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $items := list "workspace" "imgbuild" "observability" -}}
{{- if and (hasKey $adm "protectedManagedBy") (not (kindIs "invalid" $adm.protectedManagedBy)) -}}
{{-   $items = $adm.protectedManagedBy -}}
{{- end -}}
{{- if eq (include "workspace.integrationEnabled" (dict "name" "devbox" "context" .)) "true" -}}
{{-   $items = append $items "devbox" -}}
{{- end -}}
{{- include "workspace.celStringList" (dict "items" ($items | uniq) "field" "admissionPolicy.protectedManagedBy") -}}
{{- end }}

{{- define "workspace.reservedSecretNamesCEL" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $items := list "imgbuild-registry-pull" "observability-credentials" "observability-grafana-login" -}}
{{- if and (hasKey $adm "reservedSecretNames") (not (kindIs "invalid" $adm.reservedSecretNames)) -}}
{{-   $items = $adm.reservedSecretNames -}}
{{- end -}}
{{- include "workspace.celStringList" (dict "items" ($items | uniq) "field" "admissionPolicy.reservedSecretNames") -}}
{{- end }}

{{/*
Shared CEL matchCondition expression skipping legacy *-build companion namespaces
(namespaces carrying workspace.scclabs.dev/build-for are also excluded natively by
ValidatingAdmissionPolicyBinding matchResources.namespaceSelector).
Note: Kubernetes ValidatingAdmissionPolicy matchConditions do not populate
namespaceObject, so matchConditions must only inspect request/object/oldObject.
*/}}
{{- define "workspace.notBuildNamespaceCEL" -}}
!request.namespace.endsWith('-build')
{{- end }}

{{/*
DRY helper rendering primary + optional legacy ValidatingAdmissionPolicyBinding
documents for tenant-scoped ValidatingAdmissionPolicies.
Input dict:
  - context: root template context ($)
  - policyName: rendered ValidatingAdmissionPolicy metadata.name
  - bindingSuffix: resourceName suffix for primary binding
  - legacySuffix: resourceName suffix for legacy transition binding
  - actions: list of validationActions (defaults to ["Deny"])
  - labelKey: primary namespace selector label key (defaults to "workspace.scclabs.dev/security-policy")
  - labelValue: primary namespace selector label value (defaults to "enforce")
*/}}
{{- define "workspace.vapBindings" -}}
{{- $ctx := .context -}}
{{- $policyName := .policyName -}}
{{- $bindingSuffix := .bindingSuffix -}}
{{- $legacySuffix := .legacySuffix -}}
{{- $actions := .actions | default (list "Deny") -}}
{{- $labelKey := .labelKey | default "workspace.scclabs.dev/security-policy" -}}
{{- $labelValue := .labelValue | default "enforce" -}}
{{- $legacyBinding := eq (include "workspace.legacyWorkspaceLabelBinding" $ctx) "true" -}}
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicyBinding
metadata:
  name: {{ include "workspace.resourceName" (dict "suffix" $bindingSuffix "context" $ctx) }}
  labels:
    app.kubernetes.io/managed-by: {{ $ctx.Release.Service }}
    app.kubernetes.io/name: {{ include "workspace.name" $ctx }}
    helm.sh/chart: {{ $ctx.Chart.Name }}-{{ $ctx.Chart.Version | replace "+" "_" }}
    app.kubernetes.io/instance: {{ $ctx.Release.Name }}
spec:
  policyName: {{ $policyName }}
  validationActions:
  {{- range $actions }}
  - {{ . }}
  {{- end }}
  matchResources:
    namespaceSelector:
      matchExpressions:
      - key: {{ $labelKey }}
        operator: In
        values: [{{ $labelValue | quote }}]
      - key: workspace.scclabs.dev/build-for
        operator: DoesNotExist
{{- if $legacyBinding }}
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicyBinding
metadata:
  name: {{ include "workspace.resourceName" (dict "suffix" $legacySuffix "context" $ctx) }}
  labels:
    app.kubernetes.io/managed-by: {{ $ctx.Release.Service }}
    app.kubernetes.io/name: {{ include "workspace.name" $ctx }}
    helm.sh/chart: {{ $ctx.Chart.Name }}-{{ $ctx.Chart.Version | replace "+" "_" }}
    app.kubernetes.io/instance: {{ $ctx.Release.Name }}
spec:
  policyName: {{ $policyName }}
  validationActions:
  {{- range $actions }}
  - {{ . }}
  {{- end }}
  matchResources:
    namespaceSelector:
      matchExpressions:
      - key: workspace.scclabs.dev/name
        operator: Exists
      - key: {{ $labelKey }}
        operator: DoesNotExist
      - key: workspace.scclabs.dev/build-for
        operator: DoesNotExist
{{- end }}
{{- end }}
