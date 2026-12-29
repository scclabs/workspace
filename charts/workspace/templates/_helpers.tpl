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
Strict DNS-1123 label validator (<= 63 chars, lowercase alphanumeric and '-').
Input dict: {value, field}
*/}}
{{- define "workspace.validateDNS1123Label" -}}
{{- $val := .value -}}
{{- $field := .field -}}
{{- if or (not (kindIs "string" $val)) (eq $val "") (gt (len $val) 63) (not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" $val)) -}}
{{-   fail (printf "%s (%v) must be a valid DNS-1123 label of at most 63 characters" $field $val) -}}
{{- end -}}
{{- $val -}}
{{- end }}

{{/*
Strict DNS-1123 subdomain validator (<= 253 chars, lowercase alphanumeric, '-', '.').
Used for Kubernetes ServiceAccount and object names interpolated into CEL expressions.
Input dict: {value, field}
*/}}
{{- define "workspace.validateDNS1123Subdomain" -}}
{{- $val := .value -}}
{{- $field := .field -}}
{{- if or (not (kindIs "string" $val)) (eq $val "") (gt (len $val) 253) (contains ".." $val) (not (regexMatch "^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$" $val)) -}}
{{-   fail (printf "%s (%v) must be a valid DNS-1123 subdomain of at most 253 characters" $field $val) -}}
{{- end -}}
{{- $val -}}
{{- end }}

{{/*
Strict scalar CEL single-quoted string sanitizer.
Rejects non-strings, empty strings, quotes, backslashes, whitespace, and control chars.
Input dict: {value, field}
*/}}
{{- define "workspace.celQuote" -}}
{{- $val := .value -}}
{{- $field := .field -}}
{{- if or (not (kindIs "string" $val)) (eq $val "") (contains "'" $val) (contains "\"" $val) (contains "\\" $val) (regexMatch "[[:space:]]" $val) (regexMatch "[[:cntrl:]]" $val) -}}
{{-   fail (printf "%s (%v) must be a non-empty string without single quotes, double quotes, backslashes, control characters, or whitespace" $field $val) -}}
{{- end -}}
'{{ $val }}'
{{- end }}

{{/*
ServiceAccount name to use.
When enabled, use the chart's ServiceAccount name.
When disabled, serviceAccount.name must be a valid DNS-1123 subdomain; use "default" to pick the namespace default ServiceAccount.
*/}}
{{- define "workspace.serviceAccountName" -}}
{{- $sa := .Values.serviceAccount | default dict -}}
{{- if or (not (hasKey $sa "enabled")) (kindIs "invalid" $sa.enabled) $sa.enabled -}}
{{- include "workspace.resourceName" (dict "suffix" "controller-manager" "context" .) -}}
{{- else -}}
{{- $name := required "serviceAccount.name is required when serviceAccount.enabled=false (set name: default explicitly to use the namespace default ServiceAccount)" $sa.name -}}
{{- include "workspace.validateDNS1123Subdomain" (dict "value" $name "field" "serviceAccount.name") -}}
{{- end -}}
{{- end }}

{{/*
ServiceAccount name to use for the dedicated webhook Deployment (least-privilege read-only).
When webhook.deployment.dedicated=false, falls back to workspace.serviceAccountName.
*/}}
{{- define "workspace.webhookServiceAccountName" -}}
{{- if eq (include "workspace.webhookDedicated" .) "true" -}}
{{-   include "workspace.resourceName" (dict "suffix" "webhook" "context" .) -}}
{{- else -}}
{{-   include "workspace.serviceAccountName" . -}}
{{- end -}}
{{- end }}

{{/*
Validated static platform client ServiceAccount name (rbac.platformClient.name).
*/}}
{{- define "workspace.platformClientSAName" -}}
{{- $pc := (.Values.rbac | default dict).platformClient | default dict -}}
{{- $name := $pc.name | default "workspace-platform-client" -}}
{{- include "workspace.validateDNS1123Subdomain" (dict "value" $name "field" "rbac.platformClient.name") -}}
{{- end }}

{{/*
Sanitized CEL single-quoted literal for the controller-manager ServiceAccount username.
*/}}
{{- define "workspace.managerSACEL" -}}
{{- $ns := include "workspace.validateDNS1123Label" (dict "value" .Release.Namespace "field" "Release.Namespace") -}}
{{- $sa := include "workspace.serviceAccountName" . -}}
{{- include "workspace.celQuote" (dict "value" (printf "system:serviceaccount:%s:%s" $ns $sa) "field" "controller-manager ServiceAccount") -}}
{{- end }}

{{/*
Effective webhook TLS certificate Secret name.
*/}}
{{- define "workspace.webhookCertSecretName" -}}
{{- $wh := .Values.webhook | default dict -}}
{{- $wh.secretName | default (include "workspace.resourceName" (dict "suffix" "webhook-server-cert" "context" .)) -}}
{{- end }}

{{/*
Effective metrics TLS certificate Secret name (defaults to release-prefixed secret so shared-secret guards catch it).
Supports custom metrics.tlsSecretName when certManager.enabled=false (SEC-15).
*/}}
{{- define "workspace.metricsCertSecretName" -}}
{{- $metrics := .Values.metrics | default dict -}}
{{- $custom := trim (toString ($metrics.tlsSecretName | default "")) -}}
{{- if ne $custom "" -}}
{{- include "workspace.validateDNS1123Subdomain" (dict "value" $custom "field" "metrics.tlsSecretName") -}}
{{- else -}}
{{- include "workspace.resourceName" (dict "suffix" "metrics-server-cert" "context" .) -}}
{{- end -}}
{{- end }}

{{/*
Whether the controller/webhook pods should mount the metrics TLS certificate Secret.
*/}}
{{- define "workspace.metricsCertEnabled" -}}
{{- $metrics := .Values.metrics | default dict -}}
{{- $custom := trim (toString ($metrics.tlsSecretName | default "")) -}}
{{- $cm := .Values.certManager | default dict -}}
{{- if and (eq (include "workspace.metricsEnabled" .) "true") (eq (include "workspace.metricsSecure" .) "true") (or $cm.enabled (ne $custom "")) -}}
true
{{- else -}}
false
{{- end -}}
{{- end }}

{{/*
Null-safe rbac.helpers.enabled helper (defaults to false).
*/}}
{{- define "workspace.rbacHelpersEnabled" -}}
{{- $helpers := (.Values.rbac | default dict).helpers | default dict -}}
{{- if and (kindIs "map" $helpers) (hasKey $helpers "enabled") (not (kindIs "invalid" $helpers.enabled)) $helpers.enabled -}}
true
{{- else -}}
false
{{- end -}}
{{- end }}

{{/*
Null-safe serviceAccount.enabled helper (defaults to true).
*/}}
{{- define "workspace.serviceAccountEnabled" -}}
{{- $sa := .Values.serviceAccount | default dict -}}
{{- if and (kindIs "map" $sa) (hasKey $sa "enabled") (not (kindIs "invalid" $sa.enabled)) -}}
{{- printf "%t" $sa.enabled -}}
{{- else -}}
true
{{- end -}}
{{- end }}

{{/*
Null-safe manager.enabled helper (defaults to true).
*/}}
{{- define "workspace.managerEnabled" -}}
{{- $mgr := .Values.manager | default dict -}}
{{- if and (hasKey $mgr "enabled") (not (kindIs "invalid" $mgr.enabled)) -}}
{{- printf "%t" $mgr.enabled -}}
{{- else -}}
true
{{- end -}}
{{- end }}

{{/*
Validated manager.mode helper: "all" | "controller" | "global" | "workspace-shard" | "webhook".
*/}}
{{- define "workspace.managerMode" -}}
{{- $mgr := .Values.manager | default dict -}}
{{- $raw := "all" -}}
{{- if and (hasKey $mgr "mode") (not (kindIs "invalid" $mgr.mode)) (ne (toString $mgr.mode) "") -}}
{{-   $raw = lower (trim (toString $mgr.mode)) -}}
{{- end -}}
{{- if not (has $raw (list "all" "controller" "global" "workspace-shard" "webhook")) -}}
{{-   fail (printf "manager.mode (%q) must be one of: all, controller, global, workspace-shard, webhook" $raw) -}}
{{- end -}}
{{- $raw -}}
{{- end }}

{{/*
Whether split control-plane topology (HA global Deployment + sharded workspace-shard StatefulSet) is enabled.
*/}}
{{- define "workspace.splitControlPlaneEnabled" -}}
{{- $mgrEnabled := eq (include "workspace.managerEnabled" .) "true" -}}
{{- $topo := .Values.topology | default dict -}}
{{- $split := $topo.splitControlPlane | default dict -}}
{{- if and $mgrEnabled (kindIs "map" $split) (hasKey $split "enabled") (not (kindIs "invalid" $split.enabled)) $split.enabled -}}
{{-   $mode := include "workspace.managerMode" . -}}
{{-   if eq $mode "webhook" -}}
{{-     fail "topology.splitControlPlane.enabled=true cannot be combined with manager.mode=webhook" -}}
{{-   end -}}
true
{{- else -}}
false
{{- end -}}
{{- end }}

{{/*
Effective shard count across manager.sharding and topology.splitControlPlane.
*/}}
{{- define "workspace.effectiveShardCount" -}}
{{- if eq (include "workspace.splitControlPlaneEnabled" .) "true" -}}
{{-   $shards := ((.Values.topology | default dict).splitControlPlane | default dict).shards | default dict -}}
{{-   $cnt := 4 -}}
{{-   if and (hasKey $shards "count") (not (kindIs "invalid" $shards.count)) (ne (toString $shards.count) "") -}}
{{-     $cnt = $shards.count | int -}}
{{-   end -}}
{{-   if or (lt $cnt 1) (gt $cnt 64) -}}
{{-     fail (printf "topology.splitControlPlane.shards.count must be between 1 and 64 (got %d)" $cnt) -}}
{{-   end -}}
{{-   printf "%d" $cnt -}}
{{- else -}}
{{-   $sharding := (.Values.manager | default dict).sharding | default dict -}}
{{-   $enabled := and (kindIs "map" $sharding) (hasKey $sharding "enabled") (not (kindIs "invalid" $sharding.enabled)) $sharding.enabled -}}
{{-   if $enabled -}}
{{-     $cnt := 1 -}}
{{-     if and (hasKey $sharding "shardCount") (not (kindIs "invalid" $sharding.shardCount)) (ne (toString $sharding.shardCount) "") -}}
{{-       $cnt = $sharding.shardCount | int -}}
{{-     end -}}
{{-     printf "%d" $cnt -}}
{{-   else -}}
1
{{-   end -}}
{{- end -}}
{{- end }}

{{/*
Whether a dedicated webhook Deployment is enabled (splits --mode=controller and --mode=webhook).
BUG-17: Only active when webhook.enabled=true so dedicated=true + enabled=false never rewrites manager.mode.
*/}}
{{- define "workspace.webhookDedicated" -}}
{{- $mgrEnabled := eq (include "workspace.managerEnabled" .) "true" -}}
{{- $mode := include "workspace.managerMode" . -}}
{{- $wh := .Values.webhook | default dict -}}
{{- $whRawEnabled := and (kindIs "map" $wh) (hasKey $wh "enabled") (not (kindIs "invalid" $wh.enabled)) $wh.enabled -}}
{{- $whDep := $wh.deployment | default dict -}}
{{- $dedicated := and (kindIs "map" $whDep) (hasKey $whDep "dedicated") (not (kindIs "invalid" $whDep.dedicated)) $whDep.dedicated -}}
{{- if and $mgrEnabled $whRawEnabled $dedicated (ne $mode "webhook") -}}
true
{{- else -}}
false
{{- end -}}
{{- end }}

{{/*
Validate sharding + webhook topology invariants (BUG-03, BUG-07):
sharded controllers (shardCount > 1 or splitControlPlane) and controller-only modes
(global / workspace-shard) with webhook.enabled=true MUST use webhook.deployment.dedicated=true
so admission never reads a partial shard cache or points at a non-listening port.
*/}}
{{- define "workspace.validateShardingWebhook" -}}
{{- $mgrEnabled := eq (include "workspace.managerEnabled" .) "true" -}}
{{- $mode := include "workspace.managerMode" . -}}
{{- $wh := .Values.webhook | default dict -}}
{{- $whRawEnabled := and (kindIs "map" $wh) (hasKey $wh "enabled") (not (kindIs "invalid" $wh.enabled)) $wh.enabled -}}
{{- $dedicated := eq (include "workspace.webhookDedicated" .) "true" -}}
{{- $split := eq (include "workspace.splitControlPlaneEnabled" .) "true" -}}
{{- $shardCount := include "workspace.effectiveShardCount" . | int -}}
{{- if and $mgrEnabled $whRawEnabled (not $dedicated) (or $split (gt $shardCount 1) (eq $mode "global") (eq $mode "workspace-shard")) -}}
{{-   fail "webhook.deployment.dedicated=true is required when webhook.enabled=true is combined with sharding (shardCount > 1), topology.splitControlPlane.enabled=true, or manager.mode=global/workspace-shard" -}}
{{- end -}}
{{- end }}

{{/*
Null-safe metrics helpers.
*/}}
{{- define "workspace.metricsEnabled" -}}
{{- $mgrEnabled := eq (include "workspace.managerEnabled" .) "true" -}}
{{- $metrics := .Values.metrics | default dict -}}
{{- $enabled := true -}}
{{- if and (hasKey $metrics "enabled") (not (kindIs "invalid" $metrics.enabled)) -}}
{{-   $enabled = $metrics.enabled -}}
{{- end -}}
{{- if and $mgrEnabled $enabled -}}true{{- else -}}false{{- end -}}
{{- end }}

{{- define "workspace.metricsSecure" -}}
{{- $metrics := .Values.metrics | default dict -}}
{{- if and (hasKey $metrics "secure") (not (kindIs "invalid" $metrics.secure)) -}}
{{- printf "%t" $metrics.secure -}}
{{- else -}}
true
{{- end -}}
{{- end }}

{{/*
Whether optional Harbor registry project & pull-Secret orchestration is enabled.
Defaults to false so the chart grants zero cluster-wide Secret write RBAC out of the box.
*/}}
{{- define "workspace.registryEnabled" -}}
{{- $reg := .Values.registry | default dict -}}
{{- if and (kindIs "map" $reg) (hasKey $reg "enabled") (not (kindIs "invalid" $reg.enabled)) $reg.enabled -}}
true
{{- else -}}
false
{{- end -}}
{{- end }}

{{- define "workspace.registryPullSecretName" -}}
{{- $harbor := (.Values.registry | default dict).harbor | default dict -}}
{{- $name := trim (toString ($harbor.pullSecretName | default "workspace-registry-pull")) -}}
{{- if eq $name "" -}}
{{-   $name = "workspace-registry-pull" -}}
{{- end -}}
{{- include "workspace.validateDNS1123Subdomain" (dict "value" $name "field" "registry.harbor.pullSecretName") -}}
{{- end }}

{{- define "workspace.registryAdoptLegacySecret" -}}
{{- $harbor := (.Values.registry | default dict).harbor | default dict -}}
{{- if and (kindIs "map" $harbor) (hasKey $harbor "adoptLegacySecret") (not (kindIs "invalid" $harbor.adoptLegacySecret)) $harbor.adoptLegacySecret -}}
true
{{- else -}}
false
{{- end -}}
{{- end }}

{{- define "workspace.registryExistingSecretName" -}}
{{- $harbor := (.Values.registry | default dict).harbor | default dict -}}
{{- trim (toString ($harbor.existingSecret | default "")) -}}
{{- end }}

{{/*
Whether CiliumNetworkPolicy RBAC should be granted in manager-role.
Enabled via integrations.cilium.enabled=true OR platform.config.network.engine in [cilium, dual].
*/}}
{{- define "workspace.ciliumRBACEnabled" -}}
{{- if eq (include "workspace.integrationEnabled" (dict "name" "cilium" "context" .)) "true" -}}
true
{{- else -}}
{{-   $net := (((.Values.platform | default dict).config | default dict).network | default dict) -}}
{{-   $eng := lower (trim (toString ($net.engine | default ""))) -}}
{{-   if has $eng (list "cilium" "dual") -}}true{{- else -}}false{{- end -}}
{{- end -}}
{{- end }}

{{/*
Whether Multus MultiNetworkPolicy RBAC should be granted in manager-role.
Enabled via integrations.multus.enabled=true OR non-empty platform.config.network.rocePolicyFor
OR non-empty platform.config.instanceTypes.rdma.annotations["k8s.v1.cni.cncf.io/networks"].
*/}}
{{- define "workspace.multusRBACEnabled" -}}
{{- if eq (include "workspace.integrationEnabled" (dict "name" "multus" "context" .)) "true" -}}
true
{{- else -}}
{{-   $cfg := ((.Values.platform | default dict).config | default dict) -}}
{{-   $net := ($cfg.network | default dict) -}}
{{-   $roce := $net.rocePolicyFor -}}
{{-   $hasRoCE := false -}}
{{-   if and (kindIs "slice" $roce) (gt (len $roce) 0) -}}
{{-     $hasRoCE = true -}}
{{-   else if and (kindIs "string" $roce) (ne (trim $roce) "") -}}
{{-     $hasRoCE = true -}}
{{-   end -}}
{{-   $rdmaAnns := ((($cfg.instanceTypes | default dict).rdma | default dict).annotations | default dict) -}}
{{-   if and (not $hasRoCE) (kindIs "map" $rdmaAnns) (hasKey $rdmaAnns "k8s.v1.cni.cncf.io/networks") -}}
{{-     if ne (trim (toString (index $rdmaAnns "k8s.v1.cni.cncf.io/networks"))) "" -}}
{{-       $hasRoCE = true -}}
{{-     end -}}
{{-   end -}}
{{-   if $hasRoCE -}}true{{- else -}}false{{- end -}}
{{- end -}}
{{- end }}

{{/*
Whether cross-namespace shared Secret syncing (and cluster-wide Secret write RBAC) is enabled.
Defaults to false unless sync.secrets.enabled=true or platform.config.sharedResources.secrets is non-empty.
*/}}
{{- define "workspace.syncSecretsEnabled" -}}
{{- $sync := .Values.sync | default dict -}}
{{- $syncSecrets := $sync.secrets | default dict -}}
{{- if and (kindIs "map" $syncSecrets) (hasKey $syncSecrets "enabled") (not (kindIs "invalid" $syncSecrets.enabled)) -}}
{{-   printf "%t" $syncSecrets.enabled -}}
{{- else -}}
{{-   $shared := (((.Values.platform | default dict).config | default dict).sharedResources | default dict) -}}
{{-   $secList := $shared.secrets | default list -}}
{{-   if and (kindIs "slice" $secList) (gt (len $secList) 0) -}}
true
{{-   else -}}
false
{{-   end -}}
{{- end -}}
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
Opt-in integration toggle helper (null-safe under --reuse-values).
Input dict:
  - name: integration key under .Values.integrations (e.g. "devbox", "training", "inference",
          "overlayNRI", "juicefsMask", "gatewayAPI", "kubeflow", "ray", "jobset", "lws", "agents")
  - context: root template context
*/}}
{{- define "workspace.integrationEnabled" -}}
{{- $ctx := .context -}}
{{- $name := .name -}}
{{- $integrations := $ctx.Values.integrations | default dict -}}
{{- if and (kindIs "map" $integrations) (hasKey $integrations $name) -}}
{{-   $entry := index $integrations $name -}}
{{-   if and (kindIs "map" $entry) (hasKey $entry "enabled") (not (kindIs "invalid" $entry.enabled)) $entry.enabled -}}
true
{{-   else -}}
false
{{-   end -}}
{{- else -}}
false
{{- end -}}
{{- end }}

{{/*
Comma-separated list of enabled integrations passed to the manager --enabled-integrations flag.
Auto-enabled Cilium (network.engine=cilium|dual) and Multus (rocePolicyFor / RDMA networks)
are included so controller and ShardRebalancer integration guards match granted RBAC.
*/}}
{{- define "workspace.enabledIntegrationsCSV" -}}
{{- $enabled := list -}}
{{- if eq (include "workspace.ciliumRBACEnabled" $) "true" -}}
{{-   $enabled = append $enabled "cilium" -}}
{{- end -}}
{{- if eq (include "workspace.multusRBACEnabled" $) "true" -}}
{{-   $enabled = append $enabled "multus" -}}
{{- end -}}
{{- range $name := list "devbox" "training" "inference" "overlayNRI" "juicefsMask" "kubeflow" "ray" "jobset" "lws" "agents" "gatewayAPI" -}}
{{-   if eq (include "workspace.integrationEnabled" (dict "name" $name "context" $)) "true" -}}
{{-     $enabled = append $enabled $name -}}
{{-   end -}}
{{- end -}}
{{- join "," $enabled -}}
{{- end }}

{{- define "workspace.kueueEnabled" -}}
{{- $kueue := .Values.kueue | default dict -}}
{{- if and (hasKey $kueue "enabled") (not (kindIs "invalid" $kueue.enabled)) -}}
{{- printf "%t" $kueue.enabled -}}
{{- else -}}
true
{{- end -}}
{{- end }}

{{- define "workspace.resourcePoolEnabled" -}}
{{- $rp := .Values.resourcePool | default dict -}}
{{- if and (hasKey $rp "enabled") (not (kindIs "invalid" $rp.enabled)) -}}
{{- printf "%t" $rp.enabled -}}
{{- else -}}
true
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
Hardening policy actions. Returns JSON {"items": [...]}.
*/}}
{{- define "workspace.hardeningPolicyActionsData" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $actions := $adm.hardeningPolicyActions | default (list "Deny") -}}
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
Defaults to empty (release namespace only). Workload controllers such as
devbox-system, training-system, and inference-system stay in
trustedControllerNamespaces (not trustedServiceAccountPrefixes) so their Pods
remain governed by Pod-level tenant-policy and image-policy instead of
bypassing them. Returns JSON {"items": [...]}.
*/}}
{{- define "workspace.trustedSAPrefixesExtraData" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $extra := list -}}
{{- if and (hasKey $adm "trustedServiceAccountPrefixes") (not (kindIs "invalid" $adm.trustedServiceAccountPrefixes)) -}}
{{-   $extra = $adm.trustedServiceAccountPrefixes -}}
{{-   $_ := include "workspace.celStringList" (dict "items" $extra "field" "admissionPolicy.trustedServiceAccountPrefixes" "requireSAPrefix" true) -}}
{{- end -}}
{{- dict "items" ($extra | uniq) | toJson -}}
{{- end }}

{{- define "workspace.trustedSAPrefixesCSV" -}}
{{- $extra := (include "workspace.trustedSAPrefixesExtraData" . | fromJson).items -}}
{{- join "," $extra -}}
{{- end }}

{{- define "workspace.trustedSAPrefixesCEL" -}}
{{- $ns := include "workspace.validateDNS1123Label" (dict "value" .Release.Namespace "field" "Release.Namespace") -}}
{{- $managerSA := printf "system:serviceaccount:%s:%s" $ns (include "workspace.serviceAccountName" .) -}}
{{- $extra := (include "workspace.trustedSAPrefixesExtraData" . | fromJson).items -}}
{{- $all := concat (list $managerSA) $extra | uniq -}}
{{- include "workspace.celStringList" (dict "items" $all "field" "admissionPolicy.trustedServiceAccountPrefixes") -}}
{{- end }}

{{/*
Explicit allowlist of trusted system controller namespaces for VAPs and
platform.config.security.trustedControllerNamespaces.
Defaults to ["kube-system", "kueue-system"] plus enabled integration controller
namespaces, always unioned with admissionPolicy.extraTrustedControllerNamespaces
and admissionPolicy.controllerOwnedMetadataPrefixes[].controllerNamespaces.
Returns JSON {"items": [...]}.
*/}}
{{- define "workspace.trustedControllerNamespacesData" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $accountsNS := include "workspace.accountsNamespace" . -}}
{{- $managersNS := include "workspace.managersNamespace" . -}}
{{- $list := list -}}
{{- if and (hasKey $adm "trustedControllerNamespaces") (not (kindIs "invalid" $adm.trustedControllerNamespaces)) -}}
{{-   $list = $adm.trustedControllerNamespaces -}}
{{- else -}}
{{-   $list = list "kube-system" "kueue-system" -}}
{{-   if eq (include "workspace.integrationEnabled" (dict "name" "devbox" "context" .)) "true" -}}
{{-     $list = append $list "devbox-system" -}}
{{-   end -}}
{{-   if eq (include "workspace.integrationEnabled" (dict "name" "training" "context" .)) "true" -}}
{{-     $list = append $list "training-system" -}}
{{-   end -}}
{{-   if eq (include "workspace.integrationEnabled" (dict "name" "inference" "context" .)) "true" -}}
{{-     $list = append $list "inference-system" -}}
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
{{- if and (hasKey $adm "extraTrustedControllerNamespaces") (not (kindIs "invalid" $adm.extraTrustedControllerNamespaces)) -}}
{{-   if not (kindIs "slice" $adm.extraTrustedControllerNamespaces) -}}
{{-     fail "admissionPolicy.extraTrustedControllerNamespaces must be a list" -}}
{{-   end -}}
{{-   range $i, $rawNS := $adm.extraTrustedControllerNamespaces -}}
{{-     $ns := include "workspace.validateDNS1123Label" (dict "value" (toString $rawNS) "field" (printf "admissionPolicy.extraTrustedControllerNamespaces[%d]" $i)) -}}
{{-     if or (eq $ns $accountsNS) (eq $ns $managersNS) -}}
{{-       fail (printf "admissionPolicy.extraTrustedControllerNamespaces[%d] must not reference identity namespace %q" $i $ns) -}}
{{-     end -}}
{{-     $list = append $list $ns -}}
{{-   end -}}
{{- end -}}
{{- $ctrlMetaRules := (include "workspace.controllerOwnedMetadataRulesData" . | fromJson).items -}}
{{- range $rule := $ctrlMetaRules -}}
{{-   range $cns := $rule.controllerNamespaces -}}
{{-     $list = append $list $cns -}}
{{-   end -}}
{{- end -}}
{{- $_ := include "workspace.celStringList" (dict "items" ($list | uniq) "field" "admissionPolicy.trustedControllerNamespaces") -}}
{{- dict "items" ($list | uniq) | toJson -}}
{{- end }}

{{- define "workspace.trustedControllerNamespacesCEL" -}}
{{- $items := (include "workspace.trustedControllerNamespacesData" . | fromJson).items -}}
{{- include "workspace.celStringList" (dict "items" $items "field" "admissionPolicy.trustedControllerNamespaces") -}}
{{- end }}

{{/*
CSI mask ConfigMap names protected by secret-policy and driving PVC/PersistentVolume
webhook RBAC in manager-role and webhook-role. Returns JSON {"items": [...]}.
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
{{-       $cmName := default "workspace-csi-mask" $m.configMapName -}}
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
{{- range $name := list "workspace" "resourcepool" "network" "quota" "queue" "sync" -}}
{{-   if eq (include "workspace.controllerEnabled" (dict "name" $name "context" $)) "true" -}}
{{-     $enabled = append $enabled $name -}}
{{-   end -}}
{{- end -}}
{{- join "," $enabled -}}
{{- end }}

{{/*
Effective webhook enablement respecting manager.enabled, manager.mode, and webhook.deployment.dedicated.
- manager.enabled=false -> false
- manager.mode=controller (without webhook.deployment.dedicated) -> false
- manager.mode=webhook -> true (webhook-only mode always serves webhooks)
- manager.mode=all (or dedicated webhook deployment) -> webhook.enabled && (workspace || queue || dedicated)
*/}}
{{- define "workspace.webhookEnabled" -}}
{{- if ne (include "workspace.managerEnabled" .) "true" -}}
false
{{- else -}}
{{-   $mode := include "workspace.managerMode" . -}}
{{-   $wh := .Values.webhook | default dict -}}
{{-   $dedicated := eq (include "workspace.webhookDedicated" .) "true" -}}
{{-   if eq $mode "webhook" -}}
true
{{-   else if eq $mode "controller" -}}
{{-     if and $dedicated $wh.enabled -}}
true
{{-     else -}}
false
{{-     end -}}
{{-   else -}}
{{-     $ws := eq (include "workspace.controllerEnabled" (dict "name" "workspace" "context" .)) "true" -}}
{{-     $queue := eq (include "workspace.controllerEnabled" (dict "name" "queue" "context" .)) "true" -}}
{{-     if and $wh.enabled (or $ws $queue $dedicated) -}}
true
{{-     else -}}
false
{{-     end -}}
{{-   end -}}
{{- end -}}
{{- end }}

{{/*
Legacy transition VAP/webhook binding toggle. Defaults to false when unset/null (matching values.yaml).
*/}}
{{- define "workspace.legacyWorkspaceLabelBinding" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- if and (hasKey $adm "legacyWorkspaceLabelBinding") (not (kindIs "invalid" $adm.legacyWorkspaceLabelBinding)) -}}
{{-   printf "%t" $adm.legacyWorkspaceLabelBinding -}}
{{- else -}}
false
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
{{- $sas := list "system:serviceaccount:kube-system:multus" "system:serviceaccount:kube-system:kube-multus-ds" -}}
{{- if and (hasKey $adm "cniStatusServiceAccounts") (not (kindIs "invalid" $adm.cniStatusServiceAccounts)) -}}
{{-   $sas = $adm.cniStatusServiceAccounts -}}
{{- end -}}
{{- include "workspace.celStringList" (dict "items" $sas "field" "admissionPolicy.cniStatusServiceAccounts") -}}
{{- end }}

{{- define "workspace.cniAnnotationPrefixesData" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $prefixes := list "k8s.v1.cni.cncf.io/" "v1.multus-cni.io/" "cni.projectcalico.org/" "whereabouts.cni.cncf.io/" "k8s.ovn.org/" -}}
{{- if and (hasKey $adm "cniAnnotationPrefixes") (kindIs "slice" $adm.cniAnnotationPrefixes) -}}
{{-   $prefixes = concat $prefixes $adm.cniAnnotationPrefixes -}}
{{- end -}}
{{- if eq (include "workspace.multusRBACEnabled" .) "true" -}}
{{-   $prefixes = append $prefixes "ipam.spidernet.io/" -}}
{{- end -}}
{{- $rdma := ((((.Values.platform | default dict).config | default dict).instanceTypes | default dict).rdma | default dict) -}}
{{- if and (kindIs "map" $rdma) (kindIs "slice" $rdma.allowedAnnotationPrefixes) -}}
{{-   $prefixes = concat $prefixes $rdma.allowedAnnotationPrefixes -}}
{{- end -}}
{{- $prefixes = $prefixes | uniq -}}
{{- if gt (len $prefixes) 0 -}}
{{-   $_ := include "workspace.celStringList" (dict "items" $prefixes "field" "admissionPolicy.cniAnnotationPrefixes") -}}
{{- end -}}
{{- dict "items" $prefixes | toJson -}}
{{- end }}

{{- define "workspace.cniAnnotationPrefixesCEL" -}}
{{- $items := (include "workspace.cniAnnotationPrefixesData" . | fromJson).items -}}
{{- include "workspace.celStringList" (dict "items" $items "field" "admissionPolicy.cniAnnotationPrefixes") -}}
{{- end }}

{{- define "workspace.forbiddenCNIAnnotationsData" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $keys := list -}}
{{- if and (hasKey $adm "forbiddenCNIAnnotations") (not (kindIs "invalid" $adm.forbiddenCNIAnnotations)) -}}
{{-   $keys = $adm.forbiddenCNIAnnotations -}}
{{- end -}}
{{- $rdma := ((((.Values.platform | default dict).config | default dict).instanceTypes | default dict).rdma | default dict) -}}
{{- if and (kindIs "map" $rdma) (kindIs "slice" $rdma.forbiddenAnnotationKeys) -}}
{{-   $keys = concat $keys $rdma.forbiddenAnnotationKeys -}}
{{- end -}}
{{- $keys = $keys | uniq -}}
{{- if gt (len $keys) 0 -}}
{{-   $_ := include "workspace.celStringList" (dict "items" $keys "field" "admissionPolicy.forbiddenCNIAnnotations") -}}
{{- end -}}
{{- dict "items" $keys | toJson -}}
{{- end }}

{{- define "workspace.forbiddenCNIAnnotationsCEL" -}}
{{- $items := (include "workspace.forbiddenCNIAnnotationsData" . | fromJson).items -}}
{{- include "workspace.celStringList" (dict "items" $items "field" "admissionPolicy.forbiddenCNIAnnotations") -}}
{{- end }}

{{- define "workspace.imagePolicyRegistriesCEL" -}}
{{- $imgPol := (.Values.admissionPolicy | default dict).imagePolicy | default dict -}}
{{- $regs := $imgPol.allowedRegistries | default list -}}
{{- include "workspace.celStringList" (dict "items" $regs "field" "admissionPolicy.imagePolicy.allowedRegistries") -}}
{{- end }}

{{- define "workspace.protectedManagedByData" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $items := list "workspace" -}}
{{- if and (hasKey $adm "protectedManagedBy") (not (kindIs "invalid" $adm.protectedManagedBy)) -}}
{{-   $items = $adm.protectedManagedBy -}}
{{- end -}}
{{- if eq (include "workspace.integrationEnabled" (dict "name" "devbox" "context" .)) "true" -}}
{{-   $items = append $items "devbox" -}}
{{- end -}}
{{- if and (eq (include "workspace.registryEnabled" .) "true") (eq (include "workspace.registryAdoptLegacySecret" .) "true") -}}
{{-   $items = append $items "imgbuild" -}}
{{- end -}}
{{- $_ := include "workspace.celStringList" (dict "items" ($items | uniq) "field" "admissionPolicy.protectedManagedBy") -}}
{{- dict "items" ($items | uniq) | toJson -}}
{{- end }}

{{- define "workspace.protectedManagedByCEL" -}}
{{- $items := (include "workspace.protectedManagedByData" . | fromJson).items -}}
{{- include "workspace.celStringList" (dict "items" $items "field" "admissionPolicy.protectedManagedBy") -}}
{{- end }}

{{- define "workspace.reservedSecretNamesData" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $items := list -}}
{{- if and (hasKey $adm "reservedSecretNames") (not (kindIs "invalid" $adm.reservedSecretNames)) -}}
{{-   $items = $adm.reservedSecretNames -}}
{{- end -}}
{{- if eq (include "workspace.registryEnabled" .) "true" -}}
{{-   $items = append $items (include "workspace.registryPullSecretName" .) -}}
{{-   if eq (include "workspace.registryAdoptLegacySecret" .) "true" -}}
{{-     $items = append $items "imgbuild-registry-pull" -}}
{{-   end -}}
{{- end -}}
{{- $_ := include "workspace.celStringList" (dict "items" ($items | uniq) "field" "admissionPolicy.reservedSecretNames") -}}
{{- dict "items" ($items | uniq) | toJson -}}
{{- end }}

{{- define "workspace.reservedSecretPrefixesData" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $items := list -}}
{{- if and (hasKey $adm "reservedSecretPrefixes") (not (kindIs "invalid" $adm.reservedSecretPrefixes)) -}}
{{-   $items = $adm.reservedSecretPrefixes -}}
{{- end -}}
{{- if eq (include "workspace.integrationEnabled" (dict "name" "devbox" "context" .)) "true" -}}
{{-   $items = append $items "devbox-commit-" -}}
{{- end -}}
{{- $_ := include "workspace.celStringList" (dict "items" ($items | uniq) "field" "admissionPolicy.reservedSecretPrefixes") -}}
{{- dict "items" ($items | uniq) | toJson -}}
{{- end }}

{{- define "workspace.reservedSecretPrefixesCEL" -}}
{{- $items := (include "workspace.reservedSecretPrefixesData" . | fromJson).items -}}
{{- include "workspace.celStringList" (dict "items" $items "field" "admissionPolicy.reservedSecretPrefixes") -}}
{{- end }}

{{/*
Built-in platform and TLS certificate Secret names forbidden even in imagePullSecrets.
Includes registry.harbor.existingSecret when registry.enabled=true (SEC-07).
*/}}
{{- define "workspace.platformCertSecretNamesCEL" -}}
{{- $base := list "workspace-platform" "metrics-server-cert" "webhook-server-cert" "workspace-metrics-server-cert" "workspace-webhook-server-cert" (include "workspace.metricsCertSecretName" .) (include "workspace.webhookCertSecretName" .) -}}
{{- if eq (include "workspace.registryEnabled" .) "true" -}}
{{-   $regSec := include "workspace.registryExistingSecretName" . -}}
{{-   if ne $regSec "" -}}
{{-     $base = append $base $regSec -}}
{{-   end -}}
{{- end -}}
{{- include "workspace.celStringList" (dict "items" ($base | uniq) "field" "platform certificate secrets") -}}
{{- end }}

{{/*
Secret names forbidden from being mounted or referenced via volume/env/envFrom
by tenant Pods in Workspace namespaces (S3 defense-in-depth).
*/}}
{{- define "workspace.blockedPodSecretNamesCEL" -}}
{{- $reserved := (include "workspace.reservedSecretNamesData" . | fromJson).items -}}
{{- $base := list "workspace-platform" "metrics-server-cert" "webhook-server-cert" "workspace-metrics-server-cert" "workspace-webhook-server-cert" (include "workspace.metricsCertSecretName" .) (include "workspace.webhookCertSecretName" .) -}}
{{- if eq (include "workspace.registryEnabled" .) "true" -}}
{{-   $regSec := include "workspace.registryExistingSecretName" . -}}
{{-   if ne $regSec "" -}}
{{-     $base = append $base $regSec -}}
{{-   end -}}
{{- end -}}
{{- $all := concat $base $reserved | uniq -}}
{{- include "workspace.celStringList" (dict "items" $all "field" "admissionPolicy.reservedSecretNames") -}}
{{- end }}

{{/*
Unified reserved Secret name suffixes protected across secret-policy, tenant-policy,
httproute-policy, and webhook security guards (SEC-14).
*/}}
{{- define "workspace.reservedSecretSuffixesCEL" -}}
{{- $items := list "-webhook-server-cert" "-metrics-server-cert" "-hostkey" "-credentials" "-registry" -}}
{{- include "workspace.celStringList" (dict "items" $items "field" "reservedSecretSuffixes") -}}
{{- end }}

{{/*
Protected metadata prefixes guarded on tenant Pods/Workloads.
Only includes "gateway.scclabs.dev/" when integrations.gatewayAPI.enabled=true
(plus any explicitly configured platform.config.security.protectedMetadataPrefixes).
*/}}
{{- define "workspace.protectedMetadataPrefixesData" -}}
{{- $items := list -}}
{{- if eq (include "workspace.integrationEnabled" (dict "name" "gatewayAPI" "context" .)) "true" -}}
{{-   $items = append $items "gateway.scclabs.dev/" -}}
{{- end -}}
{{- $sec := (((.Values.platform | default dict).config | default dict).security | default dict) -}}
{{- $user := $sec.protectedMetadataPrefixes | default list -}}
{{- if kindIs "slice" $user -}}
{{-   $items = concat $items $user -}}
{{- end -}}
{{- $items = $items | uniq -}}
{{- if gt (len $items) 0 -}}
{{-   $_ := include "workspace.celStringList" (dict "items" $items "field" "platform.config.security.protectedMetadataPrefixes") -}}
{{- end -}}
{{- dict "items" $items | toJson -}}
{{- end }}

{{- define "workspace.protectedMetadataPrefixesCEL" -}}
{{- $items := (include "workspace.protectedMetadataPrefixesData" . | fromJson).items -}}
{{- include "workspace.celStringList" (dict "items" $items "field" "platform.config.security.protectedMetadataPrefixes") -}}
{{- end }}

{{/*
Dynamic GPU vendor RuntimeClass and resource names derived from platform.config.gpu.vendorRules (BUG-18).
*/}}
{{- define "workspace.allowedRuntimeClassesCEL" -}}
{{- $items := list "nvidia" "gvisor" "kata" -}}
{{- $gpu := (((.Values.platform | default dict).config | default dict).gpu | default dict) -}}
{{- $rules := $gpu.vendorRules | default list -}}
{{- if kindIs "slice" $rules -}}
{{-   range $r := $rules -}}
{{-     if and (kindIs "map" $r) $r.runtimeClassName -}}
{{-       $rc := trim (toString $r.runtimeClassName) -}}
{{-       if ne $rc "" -}}
{{-         $items = append $items $rc -}}
{{-       end -}}
{{-     end -}}
{{-   end -}}
{{- end -}}
{{- include "workspace.celStringList" (dict "items" ($items | uniq) "field" "platform.config.gpu.vendorRules[].runtimeClassName") -}}
{{- end }}

{{/*
Forbidden accelerator device visibility env keys (built-in NVIDIA/AMD/Ascend + custom vendorRules).
*/}}
{{- define "workspace.forbiddenAcceleratorEnvKeysData" -}}
{{- $items := list "NVIDIA_VISIBLE_DEVICES" "NVIDIA_MOUNT_DEVICES" "ROCR_VISIBLE_DEVICES" "HIP_VISIBLE_DEVICES" "GPU_DEVICE_ORDINAL" "ASCEND_RT_VISIBLE_DEVICES" "ASCEND_VISIBLE_DEVICES" -}}
{{- $gpu := (((.Values.platform | default dict).config | default dict).gpu | default dict) -}}
{{- $rules := $gpu.vendorRules | default list -}}
{{- if kindIs "slice" $rules -}}
{{-   range $r := $rules -}}
{{-     if and (kindIs "map" $r) (kindIs "slice" $r.forbiddenEnvKeys) -}}
{{-       range $k := $r.forbiddenEnvKeys -}}
{{-         $tk := trim (toString $k) -}}
{{-         if ne $tk "" -}}
{{-           $items = append $items $tk -}}
{{-         end -}}
{{-       end -}}
{{-     end -}}
{{-     if and (kindIs "map" $r) (kindIs "map" $r.voidIsolationEnvs) -}}
{{-       range $k, $_ := $r.voidIsolationEnvs -}}
{{-         $tk := trim (toString $k) -}}
{{-         if ne $tk "" -}}
{{-           $items = append $items $tk -}}
{{-         end -}}
{{-       end -}}
{{-     end -}}
{{-   end -}}
{{- end -}}
{{- $_ := include "workspace.celStringList" (dict "items" ($items | uniq) "field" "platform.config.gpu.vendorRules[].forbiddenEnvKeys") -}}
{{- dict "items" ($items | uniq) | toJson -}}
{{- end }}

{{- define "workspace.forbiddenAcceleratorEnvKeysCEL" -}}
{{- $items := (include "workspace.forbiddenAcceleratorEnvKeysData" . | fromJson).items -}}
{{- include "workspace.celStringList" (dict "items" $items "field" "platform.config.gpu.vendorRules[].forbiddenEnvKeys") -}}
{{- end }}

{{/*
CEL predicate matching allowed literal void-isolation env vars injected by PodMutator/WorkloadMutator
(BUG-03): NVIDIA_VISIBLE_DEVICES=void, ROCR/HIP/ASCEND_RT_VISIBLE_DEVICES="", plus custom vendorRules.voidIsolationEnvs.
Input: {context: $} — expects CEL variable `e` in scope.
*/}}
{{- define "workspace.allowedVoidAcceleratorEnvCEL" -}}
{{- $voids := dict "NVIDIA_VISIBLE_DEVICES" "void" "ROCR_VISIBLE_DEVICES" "" "HIP_VISIBLE_DEVICES" "" "ASCEND_RT_VISIBLE_DEVICES" "" -}}
{{- $gpu := (((.Values.platform | default dict).config | default dict).gpu | default dict) -}}
{{- $rules := $gpu.vendorRules | default list -}}
{{- if kindIs "slice" $rules -}}
{{-   range $r := $rules -}}
{{-     if and (kindIs "map" $r) (kindIs "map" $r.voidIsolationEnvs) -}}
{{-       range $k, $v := $r.voidIsolationEnvs -}}
{{-         $tk := trim (toString $k) -}}
{{-         if ne $tk "" -}}
{{-           $_ := set $voids $tk (toString $v) -}}
{{-         end -}}
{{-       end -}}
{{-     end -}}
{{-   end -}}
{{- end -}}
{{- $clauses := list -}}
{{- range $k := (keys $voids | sortAlpha) -}}
{{-   $v := index $voids $k -}}
{{-   $kq := include "workspace.celQuote" (dict "value" $k "field" "platform.config.gpu.vendorRules[].voidIsolationEnvs") -}}
{{-   if eq $v "" -}}
{{-     $clauses = append $clauses (printf "(e.name == %s && (!has(e.value) || e.value == '') && !has(e.valueFrom))" $kq) -}}
{{-   else -}}
{{-     $vq := include "workspace.celQuote" (dict "value" $v "field" "platform.config.gpu.vendorRules[].voidIsolationEnvs") -}}
{{-     $clauses = append $clauses (printf "(e.name == %s && has(e.value) && e.value == %s && !has(e.valueFrom))" $kq $vq) -}}
{{-   end -}}
{{- end -}}
{{- join " || " $clauses -}}
{{- end }}

{{/*
Optional HTTPRoute/GRPCRoute allowed parentRef sectionNames (SEC-17).
*/}}
{{- define "workspace.httprouteSectionNamesCEL" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $items := list -}}
{{- if and (hasKey $adm "httprouteSectionNames") (not (kindIs "invalid" $adm.httprouteSectionNames)) -}}
{{-   $items = $adm.httprouteSectionNames -}}
{{- end -}}
{{- include "workspace.celStringList" (dict "items" ($items | uniq) "field" "admissionPolicy.httprouteSectionNames") -}}
{{- end }}

{{/*
SEC-01: Safe deletion-timestamp matchConditions.
Never blindly skip policies when metadata.deletionTimestamp is set: a tenant can attach a
custom finalizer, DELETE the object (leaving it alive), and UPDATE spec/data/labels/annotations
or pods/ephemeralcontainers & pods/resize. Only pure finalizer-only no-op UPDATEs on the main
resource are exempted while terminating.
*/}}
{{- define "workspace.enforceTenantSecurityPolicy" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- if and (hasKey $adm "enforceTenantSecurityPolicy") (eq (toString $adm.enforceTenantSecurityPolicy) "false") -}}
false
{{- else -}}
true
{{- end -}}
{{- end }}

{{- define "workspace.notDeletingSpecCEL" -}}
!has(object.metadata.deletionTimestamp) || request.operation != 'UPDATE' || (has(request.subResource) && request.subResource != '') || (!has(object.spec) != !has(oldObject.spec)) || (has(object.spec) && object.spec != oldObject.spec) || object.metadata.?labels.orValue({}) != oldObject.metadata.?labels.orValue({}) || object.metadata.?annotations.orValue({}) != oldObject.metadata.?annotations.orValue({}) || object.metadata.?ownerReferences.orValue([]) != oldObject.metadata.?ownerReferences.orValue([])
{{- end }}

{{- define "workspace.notDeletingConfigMapSecretCEL" -}}
!has(object.metadata.deletionTimestamp) || request.operation != 'UPDATE' || (has(dyn(object).data) != has(dyn(oldObject).data)) || (has(dyn(object).data) && dyn(object).data != dyn(oldObject).data) || (has(dyn(object).binaryData) != has(dyn(oldObject).binaryData)) || (has(dyn(object).binaryData) && dyn(object).binaryData != dyn(oldObject).binaryData) || (has(dyn(object).stringData) != has(dyn(oldObject).stringData)) || (has(dyn(object).stringData) && dyn(object).stringData != dyn(oldObject).stringData) || object.metadata.?labels.orValue({}) != oldObject.metadata.?labels.orValue({}) || object.metadata.?annotations.orValue({}) != oldObject.metadata.?annotations.orValue({})
{{- end }}

{{- define "workspace.notDeletingNamespaceCEL" -}}
!has(object.metadata.deletionTimestamp) || request.operation != 'UPDATE' || object.metadata.?labels.orValue({}) != oldObject.metadata.?labels.orValue({})
{{- end }}

{{/*
Namespace label keys exempted from tenant admission VAPs & MutatingWebhookConfiguration.
Defaults to [] for zero sibling-project coupling (e.g. ["workspace.scclabs.dev/build-for"] in presets).
Returns JSON {"items": [...]}.
*/}}
{{- define "workspace.exemptNamespaceLabelKeysData" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $items := list -}}
{{- if and (hasKey $adm "exemptNamespaceLabelKeys") (not (kindIs "invalid" $adm.exemptNamespaceLabelKeys)) -}}
{{-   $items = $adm.exemptNamespaceLabelKeys -}}
{{- end -}}
{{- $_ := include "workspace.celStringList" (dict "items" ($items | uniq) "field" "admissionPolicy.exemptNamespaceLabelKeys") -}}
{{- dict "items" ($items | uniq) | toJson -}}
{{- end }}

{{- define "workspace.exemptNamespaceLabelsObjectConditionCEL" -}}
{{- $items := (include "workspace.exemptNamespaceLabelKeysData" . | fromJson).items -}}
{{- if gt (len $items) 0 -}}
{{-   $listCEL := include "workspace.celStringList" (dict "items" $items "field" "admissionPolicy.exemptNamespaceLabelKeys") -}}
![{{ $listCEL }}].exists(k, k in namespaceObject.metadata.labels)
{{- end -}}
{{- end }}

{{/*
Extra RDMA device resource names configured under platform.config.instanceTypes.rdma.resources.
*/}}
{{- define "workspace.rdmaResourcesCEL" -}}
{{- $rdma := (((.Values.platform | default dict).config | default dict).instanceTypes | default dict).rdma | default dict -}}
{{- $resMap := $rdma.resources | default dict -}}
{{- $names := list -}}
{{- if kindIs "map" $resMap -}}
{{-   range $k := keys $resMap | sortAlpha -}}
{{-     $names = append $names $k -}}
{{-   end -}}
{{- end -}}
{{- if gt (len $names) 0 -}}
{{-   include "workspace.celStringList" (dict "items" ($names | uniq) "field" "platform.config.instanceTypes.rdma.resources") -}}
{{- end -}}
{{- end }}

{{/*
Exempt namespace suffixes (defaults to empty; e.g. ["-build"] in ecosystem presets).
Returns JSON {"items": [...]}.
*/}}
{{- define "workspace.exemptNamespaceSuffixesData" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $items := list -}}
{{- if and (hasKey $adm "exemptNamespaceSuffixes") (not (kindIs "invalid" $adm.exemptNamespaceSuffixes)) -}}
{{-   $items = $adm.exemptNamespaceSuffixes -}}
{{- end -}}
{{- $_ := include "workspace.celStringList" (dict "items" ($items | uniq) "field" "admissionPolicy.exemptNamespaceSuffixes") -}}
{{- dict "items" ($items | uniq) | toJson -}}
{{- end }}

{{- define "workspace.exemptNamespaceConditionCEL" -}}
{{- $items := (include "workspace.exemptNamespaceSuffixesData" . | fromJson).items -}}
{{- if gt (len $items) 0 -}}
{{-   $listCEL := include "workspace.celStringList" (dict "items" $items "field" "admissionPolicy.exemptNamespaceSuffixes") -}}
![{{ $listCEL }}].exists(s, request.namespace.endsWith(s))
{{- end -}}
{{- end }}

{{- define "workspace.exemptNamespaceObjectConditionCEL" -}}
{{- $items := (include "workspace.exemptNamespaceSuffixesData" . | fromJson).items -}}
{{- if gt (len $items) 0 -}}
{{-   $listCEL := include "workspace.celStringList" (dict "items" $items "field" "admissionPolicy.exemptNamespaceSuffixes") -}}
![{{ $listCEL }}].exists(s, namespaceObject.metadata.name.endsWith(s))
{{- end -}}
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
{{- $legacyExcludeKeys := .legacyExcludeKeys | default list -}}
{{- $legacyBinding := eq (include "workspace.legacyWorkspaceLabelBinding" $ctx) "true" -}}
{{- $exemptLabelKeys := (include "workspace.exemptNamespaceLabelKeysData" $ctx | fromJson).items -}}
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
      {{- range $k := $exemptLabelKeys }}
      - key: {{ $k }}
        operator: DoesNotExist
      {{- end }}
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
      {{- range $ek := $legacyExcludeKeys }}
      - key: {{ $ek }}
        operator: DoesNotExist
      {{- end }}
      {{- range $k := $exemptLabelKeys }}
      - key: {{ $k }}
        operator: DoesNotExist
      {{- end }}
{{- end }}
{{- end }}

{{/*
Protected PVC suffixes forbidden from tenant mounting and dataSource/dataSourceRef
cloning across tenant-policy, secret-policy, agent-guard-policy, job-helper-policy,
and webhooks. Defaults to ["-rootdisk", "-docker"] when admissionPolicy.protectedPVCSuffixes
is unset/null; always retains "-rootdisk" and "-docker" when integrations.devbox.enabled=true.
Returns JSON {"items": [...], "explicit": bool}.
*/}}
{{- define "workspace.protectedPVCSuffixesData" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $sec := (((.Values.platform | default dict).config | default dict).security | default dict) -}}
{{- $explicit := false -}}
{{- $items := list "-rootdisk" "-docker" -}}
{{- if and (hasKey $adm "protectedPVCSuffixes") (not (kindIs "invalid" $adm.protectedPVCSuffixes)) -}}
{{-   if not (kindIs "slice" $adm.protectedPVCSuffixes) -}}
{{-     fail "admissionPolicy.protectedPVCSuffixes must be a list" -}}
{{-   end -}}
{{-   $items = $adm.protectedPVCSuffixes -}}
{{-   $explicit = true -}}
{{- else if and (hasKey $sec "protectedPVCSuffixes") (not (kindIs "invalid" $sec.protectedPVCSuffixes)) -}}
{{-   if not (kindIs "slice" $sec.protectedPVCSuffixes) -}}
{{-     fail "platform.config.security.protectedPVCSuffixes must be a list" -}}
{{-   end -}}
{{-   $items = $sec.protectedPVCSuffixes -}}
{{-   $explicit = true -}}
{{- end -}}
{{- if and (hasKey $adm "protectedPVCSuffixes") (not (kindIs "invalid" $adm.protectedPVCSuffixes)) (hasKey $sec "protectedPVCSuffixes") (kindIs "slice" $sec.protectedPVCSuffixes) -}}
{{-   $items = concat $items $sec.protectedPVCSuffixes -}}
{{- end -}}
{{- if eq (include "workspace.integrationEnabled" (dict "name" "devbox" "context" .)) "true" -}}
{{-   $items = concat $items (list "-rootdisk" "-docker") -}}
{{- end -}}
{{- $clean := list -}}
{{- range $i, $raw := $items -}}
{{-   $s := trim (toString $raw) -}}
{{-   if or (lt (len $s) 2) (not (regexMatch "^[a-z0-9.-]+$" $s)) -}}
{{-     fail (printf "protectedPVCSuffixes[%d] %q must be at least 2 characters matching ^[a-z0-9.-]+$" $i $raw) -}}
{{-   end -}}
{{-   $clean = append $clean $s -}}
{{- end -}}
{{- $clean = $clean | uniq -}}
{{- if gt (len $clean) 0 -}}
{{-   $_ := include "workspace.celStringList" (dict "items" $clean "field" "admissionPolicy.protectedPVCSuffixes") -}}
{{- end -}}
{{- dict "items" $clean "explicit" $explicit | toJson -}}
{{- end }}

{{- define "workspace.protectedPVCSuffixesCEL" -}}
{{- $items := (include "workspace.protectedPVCSuffixesData" . | fromJson).items -}}
{{- if gt (len $items) 0 -}}
{{-   include "workspace.celStringList" (dict "items" $items "field" "admissionPolicy.protectedPVCSuffixes") -}}
{{- end -}}
{{- end }}

{{/*
Extra Pod/Workload annotation prefixes (ending in '/') reserved for trusted
platform controllers (e.g. NRI / host runtime plugins) beyond built-in
overlayNRI and DevBox annotations. Enforced in hardening-policy and webhooks.
Returns JSON {"items": [...]}.
*/}}
{{- define "workspace.extraProtectedPodAnnotationPrefixesData" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $sec := (((.Values.platform | default dict).config | default dict).security | default dict) -}}
{{- $rawList := list -}}
{{- if and (hasKey $adm "protectedPodAnnotationPrefixes") (not (kindIs "invalid" $adm.protectedPodAnnotationPrefixes)) -}}
{{-   if not (kindIs "slice" $adm.protectedPodAnnotationPrefixes) -}}
{{-     fail "admissionPolicy.protectedPodAnnotationPrefixes must be a list" -}}
{{-   end -}}
{{-   $rawList = concat $rawList $adm.protectedPodAnnotationPrefixes -}}
{{- end -}}
{{- if and (hasKey $sec "protectedPodAnnotationPrefixes") (not (kindIs "invalid" $sec.protectedPodAnnotationPrefixes)) -}}
{{-   if not (kindIs "slice" $sec.protectedPodAnnotationPrefixes) -}}
{{-     fail "platform.config.security.protectedPodAnnotationPrefixes must be a list" -}}
{{-   end -}}
{{-   $rawList = concat $rawList $sec.protectedPodAnnotationPrefixes -}}
{{- end -}}
{{- $clean := list -}}
{{- range $i, $raw := $rawList -}}
{{-   $p := trim (toString $raw) -}}
{{-   if or (not (hasSuffix "/" $p)) (not (regexMatch "^[a-z0-9]([a-z0-9.-]*[a-z0-9])?/$" $p)) (gt (len $p) 254) -}}
{{-     fail (printf "protectedPodAnnotationPrefixes[%d] %q must be a valid DNS domain prefix ending in '/'" $i $raw) -}}
{{-   end -}}
{{-   if or (eq $p "kubernetes.io/") (eq $p "k8s.io/") (hasSuffix ".kubernetes.io/" $p) (hasSuffix ".k8s.io/" $p) -}}
{{-     fail (printf "protectedPodAnnotationPrefixes[%d] %q must not target reserved Kubernetes core prefixes" $i $raw) -}}
{{-   end -}}
{{-   $clean = append $clean $p -}}
{{- end -}}
{{- $clean = $clean | uniq -}}
{{- if gt (len $clean) 0 -}}
{{-   $_ := include "workspace.celStringList" (dict "items" $clean "field" "admissionPolicy.protectedPodAnnotationPrefixes") -}}
{{- end -}}
{{- dict "items" $clean | toJson -}}
{{- end }}

{{- define "workspace.extraProtectedPodAnnotationPrefixesCEL" -}}
{{- $items := (include "workspace.extraProtectedPodAnnotationPrefixesData" . | fromJson).items -}}
{{- if gt (len $items) 0 -}}
{{-   include "workspace.celStringList" (dict "items" $items "field" "admissionPolicy.protectedPodAnnotationPrefixes") -}}
{{- end -}}
{{- end }}

{{/*
Controller-owned metadata prefix rules:
  - prefix: "serving.example.io/"
    controllerNamespaces: ["serving-system"]
Automatically includes {prefix: "inference.scclabs.dev/", controllerNamespaces: ["inference-system"]}
when integrations.inference.enabled=true. Merges admissionPolicy.controllerOwnedMetadataPrefixes
and platform.config.security.controllerOwnedMetadataPrefixes by prefix.
Returns JSON {"items": [{"prefix": "...", "controllerNamespaces": [...]}, ...]}.
*/}}
{{- define "workspace.controllerOwnedMetadataRulesData" -}}
{{- $adm := .Values.admissionPolicy | default dict -}}
{{- $sec := (((.Values.platform | default dict).config | default dict).security | default dict) -}}
{{- $accountsNS := include "workspace.accountsNamespace" . -}}
{{- $managersNS := include "workspace.managersNamespace" . -}}
{{- $rawEntries := list -}}
{{- if eq (include "workspace.integrationEnabled" (dict "name" "inference" "context" .)) "true" -}}
{{-   $rawEntries = append $rawEntries (dict "prefix" "inference.scclabs.dev/" "controllerNamespaces" (list "inference-system")) -}}
{{- end -}}
{{- if and (hasKey $adm "controllerOwnedMetadataPrefixes") (not (kindIs "invalid" $adm.controllerOwnedMetadataPrefixes)) -}}
{{-   if not (kindIs "slice" $adm.controllerOwnedMetadataPrefixes) -}}
{{-     fail "admissionPolicy.controllerOwnedMetadataPrefixes must be a list" -}}
{{-   end -}}
{{-   $rawEntries = concat $rawEntries $adm.controllerOwnedMetadataPrefixes -}}
{{- end -}}
{{- if and (hasKey $sec "controllerOwnedMetadataPrefixes") (not (kindIs "invalid" $sec.controllerOwnedMetadataPrefixes)) -}}
{{-   if not (kindIs "slice" $sec.controllerOwnedMetadataPrefixes) -}}
{{-     fail "platform.config.security.controllerOwnedMetadataPrefixes must be a list" -}}
{{-   end -}}
{{-   $rawEntries = concat $rawEntries $sec.controllerOwnedMetadataPrefixes -}}
{{- end -}}
{{- $byPrefix := dict -}}
{{- $order := list -}}
{{- $forbiddenCore := list "workspace.scclabs.dev/" "security.workspace.scclabs.dev/" "kueue.x-k8s.io/" "kubernetes.io/" "k8s.io/" -}}
{{- range $i, $entry := $rawEntries -}}
{{-   if not (kindIs "map" $entry) -}}
{{-     fail (printf "controllerOwnedMetadataPrefixes[%d] must be a map with prefix and controllerNamespaces" $i) -}}
{{-   end -}}
{{-   $p := trim (toString ($entry.prefix | default "")) -}}
{{-   if or (not (hasSuffix "/" $p)) (not (regexMatch "^[a-z0-9]([a-z0-9.-]*[a-z0-9])?/$" $p)) (gt (len $p) 254) -}}
{{-     fail (printf "controllerOwnedMetadataPrefixes[%d].prefix %q must be a valid DNS domain prefix ending in '/'" $i ($entry.prefix | default "")) -}}
{{-   end -}}
{{-   if or (has $p $forbiddenCore) (hasSuffix ".kubernetes.io/" $p) (hasSuffix ".k8s.io/" $p) -}}
{{-     fail (printf "controllerOwnedMetadataPrefixes[%d].prefix %q must not override reserved platform or Kubernetes prefixes" $i $p) -}}
{{-   end -}}
{{-   $nsList := $entry.controllerNamespaces -}}
{{-   if or (not (kindIs "slice" $nsList)) (eq (len $nsList) 0) -}}
{{-     fail (printf "controllerOwnedMetadataPrefixes[%d].controllerNamespaces must be a non-empty list of namespaces" $i) -}}
{{-   end -}}
{{-   $cleanNS := list -}}
{{-   range $j, $rawNS := $nsList -}}
{{-     $ns := include "workspace.validateDNS1123Label" (dict "value" (toString $rawNS) "field" (printf "controllerOwnedMetadataPrefixes[%d].controllerNamespaces[%d]" $i $j)) -}}
{{-     if or (eq $ns $accountsNS) (eq $ns $managersNS) -}}
{{-       fail (printf "controllerOwnedMetadataPrefixes[%d].controllerNamespaces[%d] must not reference identity namespace %q" $i $j $ns) -}}
{{-     end -}}
{{-     $cleanNS = append $cleanNS $ns -}}
{{-   end -}}
{{-   if hasKey $byPrefix $p -}}
{{-     $mergedNS := concat (index $byPrefix $p) $cleanNS | uniq -}}
{{-     $_ := set $byPrefix $p $mergedNS -}}
{{-   else -}}
{{-     $order = append $order $p -}}
{{-     $_ := set $byPrefix $p ($cleanNS | uniq) -}}
{{-   end -}}
{{- end -}}
{{- $items := list -}}
{{- range $p := $order -}}
{{-   $items = append $items (dict "prefix" $p "controllerNamespaces" (index $byPrefix $p)) -}}
{{- end -}}
{{- if gt (len $order) 0 -}}
{{-   $_ := include "workspace.celStringList" (dict "items" $order "field" "admissionPolicy.controllerOwnedMetadataPrefixes[].prefix") -}}
{{- end -}}
{{- dict "items" $items | toJson -}}
{{- end }}

{{- define "workspace.controllerOwnedMetadataPrefixesData" -}}
{{- $rules := (include "workspace.controllerOwnedMetadataRulesData" . | fromJson).items -}}
{{- $prefixes := list -}}
{{- range $r := $rules -}}
{{-   $prefixes = append $prefixes $r.prefix -}}
{{- end -}}
{{- dict "items" $prefixes | toJson -}}
{{- end }}

{{- define "workspace.controllerOwnedMetadataPrefixesCEL" -}}
{{- $items := (include "workspace.controllerOwnedMetadataPrefixesData" . | fromJson).items -}}
{{- if gt (len $items) 0 -}}
{{-   include "workspace.celStringList" (dict "items" $items "field" "admissionPolicy.controllerOwnedMetadataPrefixes[].prefix") -}}
{{- end -}}
{{- end }}

{{/*
Render-time security guardrail validator for rbac.extraAggregatedRoles PolicyRules.
Input dict:
  - rule: PolicyRule map
  - field: human-readable field path for error reporting
  - readOnly: bool (viewRules, agentViewRules, catalogRules)
  - forbidDeleteCollection: bool (viewRules, agentViewRules, runnerRules, catalogRules)
  - isCatalog: bool (catalogRules)
*/}}
{{- define "workspace.validateExtraAggregatedRule" -}}
{{- $rule := .rule -}}
{{- $field := .field -}}
{{- $readOnly := .readOnly | default false -}}
{{- $forbidDeleteCollection := .forbidDeleteCollection | default false -}}
{{- if not (kindIs "map" $rule) -}}
{{-   fail (printf "%s must be a PolicyRule map" $field) -}}
{{- end -}}
{{- if hasKey $rule "nonResourceURLs" -}}
{{-   fail (printf "%s must not specify nonResourceURLs" $field) -}}
{{- end -}}
{{- $apiGroups := $rule.apiGroups -}}
{{- if or (not (kindIs "slice" $apiGroups)) (eq (len $apiGroups) 0) -}}
{{-   fail (printf "%s.apiGroups must be a non-empty list" $field) -}}
{{- end -}}
{{- $forbiddenGroups := list
      "*"
      "rbac.authorization.k8s.io"
      "apiextensions.k8s.io"
      "admissionregistration.k8s.io"
      "certificates.k8s.io"
      "authentication.k8s.io"
      "authorization.k8s.io"
      "coordination.k8s.io"
      "apiregistration.k8s.io"
      "scheduling.k8s.io"
      "storage.k8s.io"
      "cilium.io"
      "k8s.cni.cncf.io"
    -}}
{{- $hasCoreGroup := false -}}
{{- $hasKueueGroup := false -}}
{{- $hasWorkspaceGroup := false -}}
{{- range $gi, $g := $apiGroups -}}
{{-   if not (kindIs "string" $g) -}}
{{-     fail (printf "%s.apiGroups[%d] must be a string" $field $gi) -}}
{{-   end -}}
{{-   if or (contains "*" $g) (regexMatch "\\s" $g) -}}
{{-     fail (printf "%s.apiGroups[%d] %q must not contain wildcards or whitespace" $field $gi $g) -}}
{{-   end -}}
{{-   if has $g $forbiddenGroups -}}
{{-     fail (printf "%s.apiGroups[%d] %q is forbidden in tenant aggregated roles" $field $gi $g) -}}
{{-   end -}}
{{-   if eq $g "" -}}
{{-     $hasCoreGroup = true -}}
{{-   end -}}
{{-   if eq $g "kueue.x-k8s.io" -}}
{{-     $hasKueueGroup = true -}}
{{-   end -}}
{{-   if eq $g "workspace.scclabs.dev" -}}
{{-     $hasWorkspaceGroup = true -}}
{{-   end -}}
{{- end -}}
{{- if and $hasWorkspaceGroup (not $readOnly) -}}
{{-   fail (printf "%s must not grant write-capable rules on workspace.scclabs.dev (only read-only view/agentView/catalog rules permitted)" $field) -}}
{{- end -}}
{{- $resources := $rule.resources -}}
{{- if or (not (kindIs "slice" $resources)) (eq (len $resources) 0) -}}
{{-   fail (printf "%s.resources must be a non-empty list" $field) -}}
{{- end -}}
{{- $forbiddenCoreBase := list "nodes" "namespaces" "persistentvolumes" "secrets" "serviceaccounts" "resourcequotas" "limitranges" "componentstatuses" -}}
{{- $forbiddenCoreExact := list "pods/binding" "pods/exec" "pods/attach" "pods/portforward" "pods/ephemeralcontainers" "pods/proxy" "services/proxy" -}}
{{- $forbiddenGlobalBase := list
      "networkpolicies"
      "ciliumnetworkpolicies"
      "ciliumclusterwidenetworkpolicies"
      "multi-networkpolicies"
      "network-attachment-definitions"
      "validatingadmissionpolicies"
      "validatingadmissionpolicybindings"
      "mutatingwebhookconfigurations"
      "validatingwebhookconfigurations"
      "clusterroles"
      "clusterrolebindings"
      "roles"
      "rolebindings"
      "customresourcedefinitions"
      "podsecuritypolicies"
      "runtimeclasses"
      "priorityclasses"
      "ingressclasses"
      "ipaddresses"
      "servicecidrs"
    -}}
{{- range $ri, $r := $resources -}}
{{-   if or (not (kindIs "string" $r)) (eq (trim $r) "") (contains "*" $r) (regexMatch "\\s" $r) -}}
{{-     fail (printf "%s.resources[%d] %q must be a non-empty resource name without wildcards or whitespace" $field $ri $r) -}}
{{-   end -}}
{{-   $baseRes := first (splitList "/" $r) -}}
{{-   if has $baseRes $forbiddenGlobalBase -}}
{{-     fail (printf "%s.resources[%d] %q is forbidden in tenant aggregated roles" $field $ri $r) -}}
{{-   end -}}
{{-   if and $hasCoreGroup (or (has $baseRes $forbiddenCoreBase) (has $r $forbiddenCoreExact)) -}}
{{-     fail (printf "%s.resources[%d] %q in core API group is forbidden in tenant aggregated roles" $field $ri $r) -}}
{{-   end -}}
{{- end -}}
{{- if hasKey $rule "resourceNames" -}}
{{-   if not (kindIs "slice" $rule.resourceNames) -}}
{{-     fail (printf "%s.resourceNames must be a list" $field) -}}
{{-   end -}}
{{-   range $ni, $rn := $rule.resourceNames -}}
{{-     if or (not (kindIs "string" $rn)) (eq (trim $rn) "") (contains "*" $rn) -}}
{{-       fail (printf "%s.resourceNames[%d] %q must be a non-empty name without wildcards" $field $ni $rn) -}}
{{-     end -}}
{{-   end -}}
{{- end -}}
{{- $verbs := $rule.verbs -}}
{{- if or (not (kindIs "slice" $verbs)) (eq (len $verbs) 0) -}}
{{-   fail (printf "%s.verbs must be a non-empty list" $field) -}}
{{- end -}}
{{- $allowedAllVerbs := list "get" "list" "watch" "create" "update" "patch" "delete" "deletecollection" -}}
{{- $allowedROVerbs := list "get" "list" "watch" -}}
{{- $mustBeReadOnly := or $readOnly $hasKueueGroup $hasWorkspaceGroup -}}
{{- range $vi, $v := $verbs -}}
{{-   if or (not (kindIs "string" $v)) (not (has $v $allowedAllVerbs)) -}}
{{-     fail (printf "%s.verbs[%d] %q is not an allowed tenant RBAC verb" $field $vi $v) -}}
{{-   end -}}
{{-   if and $mustBeReadOnly (not (has $v $allowedROVerbs)) -}}
{{-     fail (printf "%s.verbs[%d] %q is forbidden; only read-only verbs (get, list, watch) are permitted here" $field $vi $v) -}}
{{-   end -}}
{{-   if and $forbidDeleteCollection (eq $v "deletecollection") -}}
{{-     fail (printf "%s.verbs[%d] \"deletecollection\" is forbidden for this role tier" $field $vi) -}}
{{-   end -}}
{{- end -}}
{{- end }}
