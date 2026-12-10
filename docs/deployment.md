# 部署与配置

## 前置条件

| 依赖 | 要求 | 缺失时 |
| --- | --- | --- |
| Kubernetes | 1.30+（`ValidatingAdmissionPolicy` 与 `MutatingWebhookConfiguration` CEL `matchConditions`） | VAP / Webhook 过滤无法渲染 |
| Kueue | `v1beta2` API（支持 `Topology`、`Cohort`、Fair Sharing、`max-exec-time-seconds`） | 跳过队列/Flavor/Cohort/Topology，`QueuesProjected=False (KueueNotInstalled)` |
| Cilium | 可选，安装 `CiliumNetworkPolicy` CRD | 只渲染双栈 L3/L4 `NetworkPolicy`；`egressAllowDomains` 不生效，条件降级为 `DegradedNoCilium` |
| MultiNetworkPolicy | 可选，安装 `k8s.cni.cncf.io/v1beta1` `MultiNetworkPolicy` CRD 与 `multi-networkpolicy-nftables` | 跳过 RoCE 辅网卡软隔离投影，仅生效主网卡隔离 |
| cert-manager | 可选，`webhook.enabled=true` 时需要（或自备 `webhook.caBundle`） | Chart 渲染失败并给出提示 |
| Harbor | 可选，`harbor.url` 非空时启用 | 不做镜像仓库项目编排 |
| Prometheus Operator | 可选，`prometheus.enabled=true` 或 `prometheus.rules.enabled=true` 时需要 | 跳过 `ServiceMonitor` / `PrometheusRule` |

## Helm 安装

Chart 位于 `charts/workspace`，发布到 `oci://ghcr.io/scclabs/charts`：

```bash
# 核心多租户 GPU/AI 模式（默认 profile=ai，所有外部/兄弟项目 integrations.* 默认关闭、零耦合）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --version 0.25.0 \
  --namespace workspace-system --create-namespace \
  --set harbor.url=https://harbor.example.com \
  --set harbor.clusterName=bz1-dev1 \
  --set harbor.existingSecret=workspace-harbor \
  --set webhook.enabled=true --set certManager.enabled=true \
  --set prometheus.enabled=true --set prometheus.rules.enabled=true

# 按需启用第三方 AI 算子或兄弟项目集成（例如 Kubeflow + Ray + JobSet + DevBox）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --version 0.25.0 \
  --namespace workspace-system --create-namespace \
  --set webhook.enabled=true --set certManager.enabled=true \
  --set integrations.kubeflow.enabled=true \
  --set integrations.ray.enabled=true \
  --set integrations.jobset.enabled=true \
  --set integrations.devbox.enabled=true \
  --set integrations.overlayNRI.enabled=true

# 通用 K8s 模式（profile=basic：关闭 Kueue/ResourcePool 控制器并强制关闭所有可选/AI 集成）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --version 0.25.0 \
  --namespace workspace-system --create-namespace \
  --set profile=basic --set webhook.enabled=true --set certManager.enabled=true

# 可选开启租户镜像仓库白名单（灰度可先设 actions={Warn,Audit}）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --version 0.25.0 \
  --namespace workspace-system --create-namespace \
  --set admissionPolicy.imagePolicy.enabled=true \
  --set 'admissionPolicy.imagePolicy.allowedRegistries={harbor.example.com/,nvcr.io/}' \
  --set admissionPolicy.imagePolicy.forbidLatestTag=true

# 最小裁剪示例：仅部署存量 Namespace 网络隔离控制器（自动裁剪为最小 RBAC 且不渲染 Webhook）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --version 0.25.0 \
  --namespace workspace-system --create-namespace \
  --set profile=basic --set controllers.workspace=false --set controllers.resourcePool=false \
  --set controllers.quota=false --set controllers.queue=false --set controllers.access=false \
  --set controllers.registry=false --set controllers.observability=false \
  --set controllers.network=true
```

默认安装内容：11 个 CRD（含 `WorkspaceTemplate` 与 `NamespaceStorage`，`crd.enabled=true`，卸载保留）、Deployment（1 副本，`--leader-elect`）、ServiceAccount、按模块最小裁剪的 ClusterRole/ClusterRoleBinding、`workspace-platform` ConfigMap（与 Helm `integrations.*` / `security` 保持同步）、metrics Service（`:8443`，TLS + 鉴权）、身份基础设施及 `ValidatingAdmissionPolicy`。

**必须是 linux/amd64 镜像**（或与节点一致的多架构镜像）；Apple Silicon 上 `docker build` 默认产出 arm64，Pod 会以 `exec format error` 崩溃：

```bash
docker buildx build --platform linux/amd64 -t ghcr.io/scclabs/workspace:0.25.0 --push .
```

## Chart 参数

### 核心模式与解耦集成开关

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `profile` | `ai` | 部署模式：`ai`（全功能多租户 GPU/AI 算子，默认开启 ResourcePool/Kueue、`Strict` 规格策略）或 `basic`（通用 K8s 模式：关闭 ResourcePool 与 Kueue 控制器，强制关闭所有 `integrations.*`，默认 `instanceTypes.defaultPolicy: Optional`） |
| `integrations.devbox.enabled` | `false` | 按需启用 DevBox 集成：渲染 `devbox-policy`/`devbox-hardening-policy`/`devbox-image-policy`、DevBox 聚合 RBAC、向受信任 SA/控制器命名空间加入 `devbox-system`、同步 `platform.config.integrations.devbox: true` |
| `integrations.overlayNRI.enabled` | `false` | 按需启用节点 `overlay-nri` 集成：激活 VAP 中的 `overlay.nri.scclabs.dev/*` 保护规则，同步 `platform.config.integrations.overlayNRI: true` |
| `integrations.juicefsMask.enabled` | `false` | 按需启用 JuiceFS CSI `.config` 掩码集成：在 `secret-policy` 中保护 `workspace-jfs-mask` ConfigMap、为 Webhook 授予 `persistentvolumeclaims`/`storageclasses` 只读 RBAC、自动填充 `platform.config.storage.csiConfigMasks` 默认 JuiceFS 规则 |
| `integrations.metricsTenant.enabled` | `false` | 按需启用 `obs.scclabs.dev` `MetricsTenant` 集成：在 `controllers.observability=true` 时为 `manager-role` 授予 `metricstenants` RBAC，并同步 `platform.config.integrations.metricsTenant: true` |
| `integrations.kubeflow.enabled` | `false` | 按需启用 Kubeflow Training Operator（`kubeflow.org`）与 Trainer（`trainer.kubeflow.org`）集成：渲染聚合 RBAC（含 `clustertrainingruntimes` 目录只读）、Webhook 规则、`workload-queue-policy` 与 `manager-role` Webhook 只读权限，并将 `kubeflow`/`kubeflow-system` 加入默认 `trustedControllerNamespaces` |
| `integrations.ray.enabled` | `false` | 按需启用 KubeRay（`ray.io`: `RayJob`/`RayCluster`）集成：聚合 RBAC、Webhook、`workload-queue-policy`、`manager-role` 与 `ray-system`/`kuberay-system` 控制器白名单 |
| `integrations.jobset.enabled` | `false` | 按需启用 JobSet（`jobset.x-k8s.io`）集成：聚合 RBAC、Webhook、`workload-queue-policy`、`manager-role` 与 `jobset-system` 控制器白名单 |
| `integrations.lws.enabled` | `false` | 按需启用 LeaderWorkerSet（`leaderworkerset.x-k8s.io`）集成：聚合 RBAC、Webhook、`workload-queue-policy`、`manager-role` 与 `lws-system` 控制器白名单 |
| `integrations.agents.enabled` | `false` | 按需启用 Agent Sandbox（`agents.x-k8s.io` / `extensions.agents.x-k8s.io`）集成：聚合 RBAC、Webhook 与 `agent-sandbox-system` 控制器白名单 |

### 控制器、运行时调优与基础设施参数

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `controllers.*` | 全 `true`（`resourcePool: null`） | 模块化控制器与最小 RBAC 开关（`workspace`、`resourcePool`、`network`、`quota`、`queue`、`access`、`registry`、`observability`、`storage`）；同时关闭 `workspace` 与 `queue` 时不渲染 `MutatingWebhookConfiguration`；`manager-role` 自动按模块及 `integrations.*` 裁剪最小权限（PVC/StorageClass Webhook 权限仅在启用 `juicefsMask` 或配置 `storage.csiConfigMasks` 时授予；`metricstenants` 仅在同时开启 `integrations.metricsTenant.enabled` 与 `controllers.observability` 时授予） |
| `kueue.enabled` | `null`（跟随 `profile`） | `ai` 默认 `true`，`basic` 默认 `false`；同时联动 `tenant-policy` 队列门控、`workload-queue-policy` 与 Kueue RBAC（含 `topologies`） |
| `resourcePool.enabled` | `null`（跟随 `profile`） | `ai` 默认 `true`，`basic` 默认 `false`；关闭后不运行节点池/硬件探测/Cohort 控制器 |
| `manager.enabled` | `true` | 为 `false` 时只装 CRD 与 RBAC |
| `manager.replicas` | `1` | 多副本需保持 `--leader-elect` |
| `manager.image.repository` / `tag` | `ghcr.io/scclabs/workspace` / Chart `appVersion` | |
| `manager.kubeAPIQPS` / `kubeAPIBurst` | `100` / `200` | 控制客户端访问 API Server 的 QPS 与 Burst（100x 规模默认调优） |
| `manager.maxConcurrentReconciles` | `8` | 按 Namespace 维度控制器的最大并发协调 worker 数 |
| `manager.sharding.enabled` / `shardID` / `shardCount` | `false` / `0` / `1` | 可选水平分片：启用后向 Manager 注入 `--shard-id` / `--shard-count`，租户级控制器按 Namespace 哈希分片。要求 `1 <= shardCount` 且 `0 <= shardID < shardCount`，否则 `helm template` 失败 |
| `manager.metricsCardinality` | `full` | Prometheus 指标基数模式（`full` 或 `compact`；超大集群建议 `compact` 以降低时序基数） |
| `manager.enableHTTP2` | `true` | Webhook 与 Metrics 服务端启用 HTTP/2 多路复用 |
| `manager.zapDevelopment` | `false` | 生产默认 `false`（结构化 JSON 日志）；排障时可设为 `true` |
| `manager.gomemlimit` | `"440MiB"` | 注入 `GOMEMLIMIT` 环境变量（匹配 `512Mi` 内存上限防 OOMKill；设 `""` 可省略） |
| `manager.args` | `[--leader-elect]` | 追加的 manager 参数 |
| `manager.healthProbe.port` | `8081` | `/healthz` 与 `/readyz` |
| `manager.resources` | `100m`/`128Mi` 请求，`1000m`/`512Mi` 限制 | 面向大规模集群的默认资源配置 |
| `manager.nodeSelector` / `tolerations` / `affinity` / `priorityClassName` / `topologySpreadConstraints` / `strategy` / `pod` / `labels` / `annotations` | 空 | 常规 Pod 调度与标签字段 |
| `rbac.namespaced` | `false` | `true` 时改为命名空间级 Role |
| `rbac.helpers.enabled` | `false` | 额外安装 CRD 的 admin/editor/viewer 便捷角色 |
| `rbac.allowMemberPodExec` | `true` | 控制 `project-member-edit` 是否授予 `pods/exec` 与 `pods/attach`（`pods/portforward` 始终保留） |
| `rbac.externalAccessRoles.enabled` / `allowSecrets` | `true` / `false` | 安装聚合型外部 kubeconfig 角色 `workspace-external-runner`（聚合 `workspace-external-runner-core` 及已启用集成，默认不含 `secrets` 读写，需 Secret 权限请使用 `--role admin`）与只读目录角色 `workspace-catalog-viewer`（聚合 `workspace-catalog-viewer-core` 及已启用集成） |
| `rbac.platformClient.enabled` / `name` | `false` / `workspace-platform-client` | 为内部平台预创建静态 ServiceAccount 与 ClusterRoleBinding（旧 `accountsNamespace` 已弃用，请改用 `identity.accountsNamespace`） |
| `identity.enabled` / `createNamespaces` | `true` / `true` | 安装分层身份基础设施（`workspace-accounts` / `workspace-managers` 命名空间与 Deny-All NetworkPolicy、静态平台角色 `workspace-platform-client` / `workspace-accounts-issuer` 及按 release 命名的平台范围 VAP）；需卸载保留命名空间时设 `createNamespaces=false` |
| `identity.accountsNamespace` / `managersNamespace` | `workspace-accounts` / `workspace-managers` | 租户与平台管理 SA 所在命名空间；两者必须互异且不得为保留/release 命名空间 |
| `serviceAccount.enabled` / `name` | `true` / 生成名 | `enabled=false` 时必须给 `name` |
| `crd.enabled` / `keep` | `true` / `true` | `keep` 卸载时保留 CRD |
| `metrics.enabled` / `port` / `secure` | `true` / `8443` / `true` | `secure=false` 走明文 HTTP |
| `certManager.enabled` / `issuerRef` | `false` / `Issuer`/空 | 空名称时生成 chart 内自签 Issuer |
| `webhook.enabled` / `port` / `secretName` / `caBundle` / `failurePolicy` | `false` / `9443` / 生成名 / 空 / `Fail` | `enabled=true` 时要求 cert-manager 或 `caBundle`；Webhook 自动附带 `not-deleting` 与 `skip-noop-update` CEL `matchConditions`，`PodMutator` 同时拦截 `pods` `CREATE` 与 `pods/ephemeralcontainers` `UPDATE` |
| `admissionPolicy.legacyWorkspaceLabelBinding` | `false` | 默认只渲染新标签（`workspace.scclabs.dev/security-policy`）VAP Binding，VAP Binding 数量与每次准入的 CEL 求值开销减半；仍依赖 0.20.x 过渡绑定的存量集群可显式设回 `true` |
| `admissionPolicy.enforceNamespaceLabelGuard` / `clusterAdminGroups` | `true` / `[system:masters, kubeadm:cluster-admins]` | 启用 `namespace-label-guard` VAP，防止非 Manager SA / 非集群管理员篡改 Namespace 上的 `workspace.scclabs.dev/*` 标签（含 `build-for`） |
| `admissionPolicy.clusterAdminUsers` | `[]` | 额外豁免 `namespace-label-guard` 的用户名（如 GitOps Controller SA 或 OIDC 绑定 `cluster-admin` 管理员）；信息性标签 `workspace.scclabs.dev/identity` 不受保护 |
| `admissionPolicy.cniStatusServiceAccounts` | `[system:serviceaccount:spiderpool:spiderpool-agent, system:serviceaccount:kube-system:spiderpool-agent, system:serviceaccount:kube-system:multus, system:serviceaccount:kube-system:kube-multus-ds, system:serviceaccount:spiderpool:multus]` | 允许在 Pod `UPDATE` 阶段写入 `k8s.v1.cni.cncf.io/network-status` 的 Multus ServiceAccount 精确白名单，防止租户伪造 RoCE IP 欺骗 `MultiNetworkPolicy` |
| `admissionPolicy.requireDevBoxInstanceTypeAndQueue` | `null`（仅当 `integrations.devbox.enabled=true` 时生效，此时默认 `true`） | 要求租户命名空间内的 DevBox 声明 InstanceType 与队列 |
| `admissionPolicy.forbidDevBoxExplicitResources` | `true` | `integrations.devbox.enabled=true` 且 `Strict` 模式下拒绝新建 DevBox 手填 `spec.resources` |
| `admissionPolicy.enforceTenantSecurityPolicy` | `true` | 启用租户零信任安全策略（`tenant-policy`、`job-helper-policy`、`config-env-policy`、`pod-hardening-policy`、`workload-hardening-policy`、`secret-policy`、`service-policy`）；`kueue.enabled=true` 时同步启用 `workload-queue-policy` |
| `admissionPolicy.requireKueueOnStandalonePods` | `null`（跟随 `kueue.enabled`） | 要求独立 Pod 创建时携带 Kueue `managed` 与 `schedulingGates` |
| `admissionPolicy.trustedServiceAccountPrefixes` | `null`（默认仅含 release 命名空间 `system:serviceaccount:<release-ns>:`；`integrations.devbox.enabled=true` 时额外加入 `system:serviceaccount:devbox-system:`） | 豁免租户策略的受信任平台控制器 ServiceAccount 前缀；**每项必须为完整格式 `system:serviceaccount:<namespace>:`**（如 `["system:serviceaccount:my-platform-system:"]`），Helm 渲染时严格校验格式并拒绝空串/引号/反斜杠/空白；显式设为 `[]` 可清空额外前缀 |
| `admissionPolicy.trustedControllerNamespaces` | `null`（默认 `["kube-system", "kueue-system"]` + 已启用集成的控制器命名空间） | `tenant-policy` 与 `workload-queue-policy` 中显式认可的系统工作负载控制器命名空间白名单（取代旧版负向黑名单），并自动同步至 `workspace-platform` 的 `security.trustedControllerNamespaces` |
| `admissionPolicy.tenantPolicyActions` | `[Deny]` | 核心租户策略动作（`tenant-policy`、`job-helper-policy`、`config-env-policy`、`workload-queue-policy`、`service-policy`） |
| `admissionPolicy.hardeningPolicyActions` | `null`（默认 `[Deny]`，兼容旧键 `admissionPolicy.devboxHardeningActions`） | 加固策略动作（`pod-hardening-policy`、`workload-hardening-policy`、`devbox-hardening-policy`、`secret-policy`）；灰度期可设为 `[Warn, Audit]` |
| `admissionPolicy.failurePolicy` | `Fail` | VAP 失败策略 |
| `admissionPolicy.imagePolicy.enabled` | `false` | 可选开启租户镜像白名单与标签规范 VAP（`image-policy` + `workload-image-policy`，`integrations.devbox.enabled=true` 时同步渲染 `devbox-image-policy`）；启用时要求 `allowedRegistries` 非空或 `forbidLatestTag=true`，否则 `helm template` 快速失败 |
| `admissionPolicy.imagePolicy.allowedRegistries` | `[]` | 允许的镜像仓库/前缀列表（推荐带尾斜杠，如 `["harbor.example.com/", "nvcr.io/"]`；严格校验禁止空串、单引号、反斜杠与空白字符）；非空时所有容器、`initContainers`、`ephemeralContainers` 及（启用 DevBox 集成时）非空 `DevBox.spec.image` 必须命中 |
| `admissionPolicy.imagePolicy.forbidLatestTag` | `false` | 为 `true` 时拒绝 `:latest`、无显式 tag 且无合法 `@sha256:[0-9a-f]{64}` 摘要的镜像（含畸形 `@sha256:bad`） |
| `admissionPolicy.imagePolicy.actions` | `[Deny]` | `image-policy`、`workload-image-policy` 与 `devbox-image-policy` 的校验动作，灰度可设为 `[Warn, Audit]` |
| `prometheus.enabled` | `false` | 渲染 `ServiceMonitor`（需 prometheus-operator） |
| `prometheus.rules.enabled` | `false` | 渲染 `monitoring.coreos.com/v1` `PrometheusRule` 内置告警规则（共 10 条，独立于 `prometheus.enabled`） |
| `prometheus.rules.labels` / `annotations` | `{}` / `{}` | 附加到 `PrometheusRule` 的自定义标签与注解（如 `release: kube-prometheus`） |
| `prometheus.rules.robotExpiryWarningSeconds` | `172800`（48h） | `WorkspaceHarborRobotExpiringSoon` 告警的剩余有效期阈值（秒），基于 `(workspace_registry_robot_expiry_timestamp_seconds - time())` |
| `networkPolicy.enabled` | `false` | 限制访问 manager 的入站流量 |
| `platform.config` | `{}` | 与 Chart 推导出的 `integrations` / `security` / `storage` 默认项合并后渲染到 `workspace-platform` ConfigMap |
| `harbor.url` / `allowInsecureHTTP` / `clusterName` | `""` / `false` / `""` | Harbor 地址、允许不安全 HTTP/跳过 TLS 校验（传递 `--harbor-insecure`，兼容旧键 `harbor.insecure`）、多集群唯一标识 |
| `harbor.projectPrefix` / `publicProject` / `storageQuotaBytes` | `""` / `public` / `-1` | 项目前缀（空为 1:1）、公共项目名、默认存储配额 |
| `harbor.robotTTL` / `rotationGracePeriod` | `720h` / `10m` | robot 有效期与旧槽位退役宽限期 |
| `harbor.existingSecret` / `usernameKey` / `passwordKey` | `""` / `username` / `password` | 控制器 Harbor 凭据 Secret（配置后自动加入 `workspace-platform` `security.blockedSharedSecretNames` 防止被镜像同步） |

### 内置聚合角色与扩展机制

租户命名空间内的所有标准角色均采用 Kubernetes `ClusterRole` `aggregationRule` 架构：基础核心规则与外部/第三方集成规则彻底解耦，外部平台也可自行安装带对应聚合标签的 `ClusterRole` 无侵入扩展：

| 聚合目标 `ClusterRole` | 基础核心角色 | 聚合标签（任一匹配） | 说明 |
| --- | --- | --- | --- |
| `workspace-admin` | `project-member-admin` + `project-member-edit` | `workspace.scclabs.dev/aggregate-to-admin: "true"`、`aggregate-to-edit: "true"`（兼容旧标签 `aggregate-to-member: admin/edit`） | 项目维护者（含 `configmaps`/`secrets`/`services`/`deployments`/`statefulsets`/`replicasets`/`jobs`/`cronjobs` 读写与 `namespaceregistries`/`namespaceobservabilities` 写权限） |
| `workspace-edit` | `project-member-edit` | `workspace.scclabs.dev/aggregate-to-edit: "true"`（兼容 `aggregate-to-member: edit`） | 项目开发者（`pods`/`pvcs` 读写、可选 `pods/exec`/`attach`、`pods/portforward` 及常规资源只读） |
| `workspace-view` | `project-member-view` | `workspace.scclabs.dev/aggregate-to-view: "true"`（兼容 `aggregate-to-member: view`） | 只读排障视角（含 `pods`/`pods/log`/`pvcs`/`services`/`configmaps`/`deployments`/`statefulsets`/`replicasets`/`jobs`/`cronjobs`/`events`/`resourcequotas`/`limitranges` 只读，不含 `secrets`） |
| `workspace-external-runner` | `workspace-external-runner-core` | `workspace.scclabs.dev/aggregate-to-external-runner: "true"` | 外部 kubeconfig 运行角色（默认不含 `secrets` 读写；按 `integrations.*` 聚合第三方 AI / DevBox CRD 权限） |
| `workspace-catalog-viewer` | `workspace-catalog-viewer-core` | `workspace.scclabs.dev/aggregate-to-catalog-viewer: "true"` | 外部账号集群只读目录（`instancetypes`/`priorityclasses`/`storageclasses`，开启 `integrations.kubeflow.enabled` 时聚合 `clustertrainingruntimes`） |

## Manager 参数

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `--metrics-bind-address` | `0`（Chart 默认 `:8443`） | `:8443` HTTPS 或 `0` 关闭 |
| `--health-probe-bind-address` | `:8081` | `/healthz` 与 `/readyz` |
| `--leader-elect` | `false`（Chart 默认开启） | 生产建议开启 |
| `--metrics-secure` | `true` | Metrics 端 HTTPS + TokenReview/SAR 鉴权 |
| `--enable-http2` | `true` | Webhook 与 Metrics 服务启用 HTTP/2 |
| `--zap-devel` | `false` | `false` 输出结构化 JSON 生产日志，`true` 切换开发格式 |
| `--enable-kueue` | `true` | 关闭后不维护任何 Kueue 对象 |
| `--enable-resourcepool-controller` | `true` | 同时控制 `ResourcePool` / `CohortProjection` / `NodeHardwareProbe` |
| `--controllers` | 全部 8 个模块 | 逗号分隔启用的控制器列表：`workspace,resourcepool,network,quota,queue,access,registry,observability` |
| `--enable-webhook` / `--webhook-port` | `false` / `9443` | Pod 与 Workload 准入突变 |
| `--webhook-cert-path` / `-name` / `-key` | 空 / `tls.crt` / `tls.key` | |
| `--metrics-cert-path` / `-name` / `-key` | 空 / `tls.crt` / `tls.key` | |
| `--harbor-url` / `--harbor-username` / `--harbor-password` / `--harbor-cluster-name` | 环境变量 `HARBOR_URL` / `HARBOR_USERNAME` / `HARBOR_PASSWORD` / `HARBOR_CLUSTER_NAME` | |
| `--harbor-insecure` / `--harbor-project-prefix` / `--harbor-public-project` | `false` / `""` / `public` | |
| `--harbor-storage-quota-bytes` / `--harbor-robot-ttl` / `--harbor-rotation-grace-period` | `-1` / `720h` / `10m` | |
| `--trusted-sa-prefixes` | `""` | 额外豁免租户准入的 SA 前缀（逗号分隔，每项须为 `system:serviceaccount:<ns>:`） |
| `--platform-client-sa` | `""` | 可选内部平台客户端 SA 名 |
| `--accounts-namespace` / `--managers-namespace` | `workspace-accounts` / `workspace-managers` | 身份命名空间；同时用于准入排除与 Workspace 清理/聚合绑定 |
| `--kube-api-qps` | `100` | 控制器客户端访问 Kubernetes API Server 的最大 QPS |
| `--kube-api-burst` | `200` | 控制器客户端访问 Kubernetes API Server 的突发请求上限 |
| `--max-concurrent-reconciles` | `8` | 按 Namespace 维度控制器的最大并发协调数 |
| `--metrics-cardinality` | `full` | Prometheus 指标基数模式（`full` / `compact`） |
| `--registry-provider` | `harbor` | 镜像仓库提供方（当前支持 `harbor`；设为 `none` 关闭仓库编排） |
| `--enable-idle-reaper` | `false` | 启用闲置工作负载回收器（读取 `Workspace.spec.compute.idlePolicy`） |
| `--shard-id` | `0` | 当前 Manager 分片序号（租户级控制器按 Namespace 哈希取模）；需配合 `--shard-count` |
| `--shard-count` | `1` | 分片总数；`1` 表示不分片（等价于单副本语义），要求 `0 <= shard-id < shard-count` |

环境变量 `WORKSPACE_NAMESPACE` 指定平台 ConfigMap 与 Operator 所在命名空间，默认 `workspace-system`（Chart 自动设为 release 命名空间）；`GOMEMLIMIT` 默认由 Chart 设为 `440MiB`。

## 平台配置（`workspace-platform`）

平台配置是 ConfigMap `workspace-platform`（数据键 `config.yaml`）。Chart 会自动将 `integrations.*`、`security.trustedControllerNamespaces`、`security.blockedSharedSecretNames` 与 `storage.csiConfigMasks` 默认项与用户 `platform.config` 合并输出，保证 Go 控制器/Webhook 与 Helm VAP 行为 100% 一致。修改后控制器在 15 秒内（或 ConfigMap 事件触发时立即）重新加载。

```yaml
namespacePrefix: ""               # Workspace 与 Namespace 名前缀，空表示 1:1
integrations:                     # 由 Chart 顶层 integrations.* 自动同步，保持 Go 与 Helm 一致
  devbox: false
  overlayNRI: false
  metricsTenant: false
security:
  trustedControllerNamespaces:    # 默认 ["kube-system", "kueue-system"] + 已启用集成的控制器命名空间
    - kube-system
    - kueue-system
  blockedSharedSecretNames: []    # Chart 自动追加 harbor.existingSecret 与 webhook 证书 Secret 名
compute:
  defaultHotSpareNodes: 1         # 有保底承诺时默认预留的 N+1 热备节点数（纯 spot 无保底时自动为 0）
  ondemandEnabled: true           # 潮汐 GPU 集群可全局设为 false（仅开放 spot 队列）
  defaultQueue: ondemand          # 潮汐 GPU 集群可全局设为 spot（用户缺省提交落入 spot）
  enableFairSharing: false        # 可选：为 Cohort 全局启用默认 Fair Sharing 权重
  defaultTopologyLevels: []       # 可选（最多 8 个唯一节点标签键，从粗到细），如 ["nvidia.com/superpod-su", "kubernetes.io/hostname"]
ingress:
  domain: ""                      # 可选：如 dev1.example.com，出口受限时放行 Ingress 的端口
  port: 443                       # 默认 443
  namespace: ""                   # 可选：Ingress 控制器所在命名空间
  cidrs: []                       # 可选：Ingress 控制器出口放行 CIDR 列表
gateway:
  namespace: ""                   # 空表示未使用 Gateway API
  dedicatedWorkspaceLabel: ""     # Dedicated 模式下匹配目标 Workspace 网关 Pod 的标签键
  dedicatedNamespaceLabel: ""     # Dedicated 模式下限制仅允许对应命名空间网关访问的标签键
registry:
  reservedProjects: []            # 可选：额外禁止租户创建的 Harbor 保留项目名列表
gpu:
  resourceNames: []               # 可选：额外识别的多厂商 GPU 扩展资源名，如 ["amd.com/gpu", "huawei.com/Ascend910"]
  allowMIGInstanceTypes: false    # 可选：允许 Webhook 依据管理员预置 MIG InstanceType 注入 nvidia.com/mig-* 并签发 mig-granted 印章
instanceTypes:
  defaultPolicy: Strict           # Strict（默认）| Optional（profile=basic 时自动默认为 Optional）
  reserved:
    cpu: "2"                      # 自动切片时每节点预留
    memory: 16Gi
  includeCPUModelInName: false    # 多型号纯 CPU 集群设为 true
  rdma:
    mode: IB                      # 默认 IB；当下方 annotations 非空时自动切换为 Multus（全面禁用 HostNetwork）
    resources: {}                 # 空时从节点 Allocatable 探测 rdma/*，兜底 rdma/hca: 1
    annotations: {}               # 仅 mode=Multus 时填写允许的 CNI/IPAM 注解，例如：
                                  # k8s.v1.cni.cncf.io/networks: spiderpool/hca
  optionalGuardrails:             # instanceTypePolicy=Optional 且未指定 InstanceType 时的护栏
    maxCPUPerGPU: "24"
    maxMemoryPerGPU: 192Gi
    maxCPUOnlyPodCPU: "32"
    maxCPUOnlyPodMemory: 128Gi
    defaultCPU: 500m
    defaultMemory: 1Gi
network:
  dnsNamespace: kube-system
  sandboxNamespace: ""            # 默认 ""（空表示关闭；启用 Agent Sandbox 时可设如 agent-sandbox-system）
  reservedNamespaces: []          # 可选：额外禁止 Workspace / Namespace* 操作的保留命名空间列表
  systemNamespaces: []            # 默认 []；按需配置始终允许入站访问租户 Pod 的系统命名空间（如 [ingress-nginx]）
  allowedEgressNamespaces: []     # 默认 []；按需配置出口受限时仍放行的平台命名空间（如 [harbor]）
  allowedEgressCIDRs: []          # 默认 []；按需配置出口受限时放行的内部 CIDR（支持 IPv4 与 IPv6）
  defaultEgressDenyCIDRs:         # 默认封禁云主机 IPv4 + IPv6 IMDS 与链路本地地址；显式设 [] 可关闭
    - "169.254.169.254/32"
    - "169.254.170.2/32"
    - "100.100.100.200/32"
    - "fd00:ec2::254/128"
    - "fe80::/10"
  intranetCIDRs: []               # 可选：全局封禁的私网 CIDR（{cidr, except}，支持 IPv4/IPv6）
  nodeCIDRs: []                   # 可选：集群节点 CIDR，配合 deniedNodePorts 封禁管理端口（支持 IPv4/IPv6）
  nodeIPs: []                     # 可选：原生 NetworkPolicy 兜底放行的节点 IP（API/Ingress 端口）
  deniedNodePorts: []             # 空且配置 nodeCIDRs 时默认封禁 22,8080,2379,2380,9100,10250,10255,10257,10259,30000-32767
  podCIDRs: []                    # 可选：从原生 NetworkPolicy 0.0.0.0/0（及 ::/0）放行中排除的 Pod CIDR
  serviceCIDRs: []                # 可选：从原生 NetworkPolicy 0.0.0.0/0（及 ::/0）放行中排除的 Service CIDR
  rocePolicyFor: []               # 可选：MultiNetworkPolicy 绑定的跨 NS 限定 NAD 列表（如 [spiderpool/hca]）；空时自动从 instanceTypes.rdma.annotations 推导
defaultQuota:                     # 可选：仅合并到 Workspace ResourceQuota 的全局默认对象计数（不应用于独立 NamespaceQuota）
  # 注意：留空（省略字段）表示不限制；显式填 0 会完全禁止租户创建对应类型的任何对象！
  # persistentVolumeClaims: 64
  # services: 32
  # secrets: 64
  # configMaps: 64
  # nodePorts: 0                  # 仅当明确需要禁止 NodePort 时才设为 0
  # loadBalancers: 0              # 仅当明确需要禁止 LoadBalancer 时才设为 0
sharedResources:                  # 可选：自动镜像到每个 Workspace Namespace 的平台 ConfigMap / Secret（携带 workspace.scclabs.dev/shared-resource 标签）
  configMaps:
    - name: corp-ca-bundle
      # namespace: workspace-system # 默认 operator 所在命名空间
      # targetName: corp-ca-bundle  # 默认同 name；禁止与平台保留名冲突
  secrets:
    - name: shared-pip-creds      # 所有被镜像的 Secret 均须显式携带标签 workspace.scclabs.dev/shareable: "true"
      # targetName: shared-pip-creds
      attachImagePullSecret: false  # 仅 Secret 支持；true 时自动追加到 Workspace default SA imagePullSecrets
storage:
  defaultTrashRetention: 168h
  csiConfigMasks: []              # 默认 []；开启 integrations.juicefsMask.enabled=true 时自动注入 JuiceFS .config 掩码规则，也可自定义其他 CSI 驱动规则
podSecurity:
  enforce: baseline               # 默认 baseline；RDMA 节点需在 containerd base_runtime_spec 配置 RLIMIT_MEMLOCK=-1
  audit: baseline
  warn: baseline
observability:
  metricsGatewayURL: ""           # 非空时写入 status.observability.metricsURL
  logsGatewayURL: ""              # 非空时写入 status.observability.logsURL 与 NamespaceObservability.status.logsURL
  grafanaURL: ""
```

**平台配置补充说明**：

- **`defaultQuota` 零值警告**：`defaultQuota` 的每个字段均为可选指针——**省略字段表示不限制，显式设置为 `0` 会向 `ResourceQuota` 写入 `"0"` 从而阻止租户创建任何该类型资源**（例如 `secrets: 0` 或 `services: 0` 会导致工作空间内无法新建任何 Secret/Service）。仅在对 `nodePorts: 0`、`loadBalancers: 0` 等需明确封禁的类型上设 `0`，其余字段请省略或填写正数上限。
- **双栈原生 `NetworkPolicy` IPv6 兜底激活**：默认 `defaultEgressDenyCIDRs` 已包含 IPv6 IMDS/link-local 地址（`fd00:ec2::254/128`、`fe80::/10`）；纯 IPv4 集群若不需要 IPv6 规则，可按需覆盖 `defaultEgressDenyCIDRs` 仅保留 IPv4 条目。在双栈集群上建议同时配置 IPv6 `network.podCIDRs` / `network.serviceCIDRs`。
- **`sharedResources.secrets` 源 Secret 安全校验**：
  - **所有通过 `sharedResources.secrets` 镜像同步的源 Secret**（无论是否同命名空间、无论类型）均必须显式携带 opt-in 标签 `workspace.scclabs.dev/shareable: "true"`，防止误将控制器所在命名空间的业务或基础设施 Secret 暴露给租户；
  - 敏感类型（`kubernetes.io/service-account-token`、`helm.sh/release.v1`、`bootstrap.kubernetes.io/token`）、带 `workspace.scclabs.dev/platform-secret=true` 或 `app.kubernetes.io/managed-by=workspace` 标签的平台密钥，以及位于 `security.blockedSharedSecretNames` 中的名称（Chart 自动纳入 `harbor.existingSecret` 与 Webhook 服务端证书 Secret）**始终禁止被镜像同步**。

## Harbor 集成

配置 `harbor.url`（或 `--harbor-url`）后，控制器为启用的 `Workspace`（及 `NamespaceRegistry`）编排 Harbor 私有项目：

| 行为 | 说明 |
| --- | --- |
| 项目命名 | `Workspace` 默认取 `status.namespace`（`harbor.projectPrefix` 仅用于兼容旧集群）；`NamespaceRegistry` 固定 `<projectPrefix><namespace>` |
| 项目覆盖 | `Workspace.spec.registry.project` 仅集群管理员可在创建时指定，之后不可变；`library`、`default`、`kube-*`、公共项目名以及 `platform.config.registry.reservedProjects` 中的名称为保留名，命中进入 `Conflict` |
| 所有权 | 项目标签 `scclabs.dev/owner=<clusterName>/<UID>`；同名项目标签不符时拒绝接管（`RegistryConflict` / `Conflict`） |
| 接管 | 集群管理员可在 `Workspace` 设置 `spec.registry.allowAdopt: true` 认领无标签项目（Tier 1 平台管理员被 `adopt-scope-policy` 禁止设置 `allowAdopt` 或 `project`）；`NamespaceRegistry` 始终不允许接管 |
| 凭据 | 双槽位 robot `<project>-<cluster>-{pull,push}-{a,b}` 自动轮换；`Workspace` 将拉取凭据写入 `<ns>/workspace-registry-pull` 挂到 `default` SA，推送凭据写入 `<ns>-build/workspace-registry`；`NamespaceRegistry` 只写本 Namespace（`namespace-registry-pull` / `namespace-registry-push`） |
| 关闭 | `Workspace.spec.registry.enabled: false` 吊销 robot 并删除 Secret |
| 配额 | `Workspace` 取 `spec.registry.storageQuota` 或 `harbor.storageQuotaBytes`；`NamespaceRegistry` 固定使用全局默认值 |
| 删除 | `deletionPolicy: Delete` 只删除本归属的空项目，非空或共享项目一律保留 |

**控制器凭据最小权限**：`harbor.existingSecret` 建议使用 system 级 robot（`robot$<name>`）：

| 范围 | 权限 |
| --- | --- |
| system（`namespace: /`） | `project:create,list`；`robot:create,delete,list,read`；`quota:read,update,list`；`label:create,read` |
| 全部 project（`namespace: *`） | `project:read,update,delete`；`label:create,list,read`；`robot:create,delete,list,read`；`repository:pull,push,list,read`；`member:create`（仅 OIDC 组绑定需要）；`quota:read` |

多集群共用一个 Harbor 时，`harbor.clusterName` 必须唯一，否则各集群会互相轮换对方的 robot。

## 模板、分片与闲置回收

- **`WorkspaceTemplate`（Tier 0 模板）**：集群管理员预置 `defaults.{network,quota,compute,storagePools,resourcePools,deletionProtection,lifecycle}`，租户在 `Workspace.spec.templateRef` 引用（`syncPolicy: Once|Continuous`）；Tier 1 `adopt-scope-policy` 禁止在 `UPDATE` 阶段改指向。
- **`manager.sharding`**：`shardCount=1`（默认）行为与单副本完全一致；扩容时按分片数部署多个 Manager 副本（每分片一个 leader）并设置互不相同的 `shardID`。分片仅覆盖租户级控制器。
- **闲置回收**：`--enable-idle-reaper` 依据 `compute.idlePolicy`（`idleTimeoutMinutes` 与 `action`）暂停/排空闲置租户负载，指标 `workspace_idle_reaper_actions_total` 可按租户观测。
- **一致性门禁**：`make helm-lint`、`go test ./test/chart/...` 与 `./hack/verify-consistency.sh`（或 `make verify-consistency`）共同校验 Chart/CRD/指标/文档一致性。

## 本地开发部署

```bash
make install          # 安装 CRD
make run              # 本机运行 manager（读 ~/.kube/config）
make deploy IMG=...   # kustomize 部署到集群
make helm-deploy IMG=ghcr.io/scclabs/workspace:dev
make undeploy && make uninstall
```
