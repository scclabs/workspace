# 部署与配置

## 前置条件

| 依赖 | 要求 | 缺失时 |
| --- | --- | --- |
| Kubernetes | 1.30+（`ValidatingAdmissionPolicy`、`MutatingWebhookConfiguration` CEL `matchConditions`、`apps.kubernetes.io/pod-index`） | VAP / Webhook 过滤或 StatefulSet 自动分片无法使用 |
| Kueue | v0.15+（推荐 v0.16+，验证基线 v0.18.1，仅支持 `kueue.x-k8s.io/v1beta2` API，支持 `Topology`、`Cohort`、Fair Sharing、`WorkloadPriorityClass`、`max-exec-time-seconds`） | 跳过队列/Flavor/Cohort/Topology，`QueuesProjected=True (KueueNotInstalled)` |
| Cilium | 可选，安装 `CiliumNetworkPolicy` CRD | 只渲染双栈 L3/L4 `NetworkPolicy`；`egressAllowDomains` 不生效，条件降级为 `DegradedNoCilium` |
| MultiNetworkPolicy | 可选，安装 `k8s.cni.cncf.io/v1beta1` `MultiNetworkPolicy` CRD 与 `multi-networkpolicy-nftables` | 跳过 RoCE 辅网卡软隔离投影，仅生效主网卡隔离 |
| cert-manager | 可选，`webhook.enabled=true` 时需要（或自备 `webhook.caBundle`） | Chart 渲染失败并给出提示 |
| Prometheus Operator | 可选，`prometheus.enabled=true` 或 `prometheus.rules.enabled=true` 时需要 | 跳过 `ServiceMonitor` / `PrometheusRule` |

## Helm 安装

Chart 位于 `charts/workspace`，发布到 `oci://ghcr.io/scclabs/charts`：

```bash
# 核心多租户 GPU/AI 部署（所有外部/兄弟项目 integrations.* 默认关闭，零耦合）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --namespace workspace-system --create-namespace \
  --set webhook.enabled=true --set certManager.enabled=true \
  --set prometheus.enabled=true --set prometheus.rules.enabled=true

# 内部 SCCLabs 全栈生态部署（叠加 sibling / Spiderpool 预设值文件）
helm upgrade --install workspace ./charts/workspace \
  --namespace workspace-system --create-namespace \
  -f charts/workspace/presets/scclabs-ecosystem-values.yaml \
  --set webhook.enabled=true --set certManager.enabled=true

# 大规模生产拓扑：StatefulSet 原生分片（4 分片）+ 独立无状态 Webhook Deployment + HPA
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --namespace workspace-system --create-namespace \
  --set manager.sharding.enabled=true --set manager.sharding.shardCount=4 \
  --set webhook.enabled=true --set certManager.enabled=true \
  --set webhook.deployment.dedicated=true --set webhook.hpa.enabled=true

# 通用 K8s 模式（关闭 Kueue/ResourcePool 控制器）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --namespace workspace-system --create-namespace \
  --set kueue.enabled=false --set resourcePool.enabled=false \
  --set webhook.enabled=true --set certManager.enabled=true

# 租户镜像标签规范默认开启（拒绝 :latest 与无 tag 镜像）；此处叠加站点仓库白名单
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --namespace workspace-system --create-namespace \
  --set 'admissionPolicy.imagePolicy.allowedRegistries={harbor.example.com/,nvcr.io/}'

# 灰度期可先只告警不拒绝，待租户镜像改造完成后再收敛为 Deny
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --namespace workspace-system --create-namespace \
  --set 'admissionPolicy.imagePolicy.actions={Warn,Audit}'
```

默认安装内容：4 个 CRD（`InstanceType`、`ResourcePool`、`Workspace`、`WorkspaceTemplate`，`crd.enabled=true`，卸载保留）、4 个标准 `PriorityClass`（`ws-serving`/`ws-interactive`/`ws-batch`/`ws-spot`）、Deployment（1 副本，`--leader-elect`，开启多分片时自动切换为 `StatefulSet`）、ServiceAccount、按模块与 `sync.secrets.enabled` 最小裁剪的 ClusterRole/ClusterRoleBinding、`workspace-platform` ConfigMap、metrics Service（`:8443`，TLS + 鉴权）、身份基础设施及 `ValidatingAdmissionPolicy`（含默认开启的 `<release>-workspace-image-policy` 与 `<release>-workspace-workload-image-policy`，即租户镜像标签规范）。

**必须是 linux/amd64 镜像**（或与节点一致的多架构镜像）；Apple Silicon 上 `docker build` 默认产出 arm64，Pod 会以 `exec format error` 崩溃：

```bash
docker buildx build --platform linux/amd64 -t ghcr.io/scclabs/workspace:<tag> --push .
```

## Chart 参数

### 核心模式与解耦集成开关

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `integrations.devbox.enabled` | `false` | 按需启用 DevBox 集成：在 Pod/Secret/HTTPRoute 零信任 VAP 与 `PodMutator` 中启用针对 `DevBox` 属主资源的定向最小放行（自身 `<box>-rootdisk`/`-docker`/`-hostkey`、9 个 PSS Baseline capabilities、`net.ipv4.ping_group_range`、`devbox-init` 平台 initContainer、`docker.nri.scclabs.dev/*` 与 `resview.nri.scclabs.dev/*` NRI 注解、`DevBoxCommit` helper Job 与单级 `<port>-<box>-<ns>-<hash>.<domain>` 路由）并保持 `devbox-system` **不进入**全局 `trustedServiceAccountPrefixes`（消除 confused-deputy 风险，无需维护与 DevBox CRD 字段耦合的 CR VAP）；同时渲染 DevBox 聚合 RBAC（含 `devboxcommits`/`devboxoperations`/`devboxtemplates`）、Webhook 对 `devboxes` 的只读权限、向默认 `trustedControllerNamespaces` 加入 `devbox-system`、同步 `platform.config.integrations.devbox: true` 与 `--enabled-integrations`。协同部署建议由 Workspace 统一承担租户网络隔离（在 `platform.config.network.globalIngressAllowNamespaces` 放行 `devbox-system`/`sshgw-system`、`platform.config.gateway` 配置共享网关、`platform.config.ingress`/`allowedEgressNamespaces` 放行内网镜像仓库），并在 DevBox 侧关闭 `networkPolicy.tenant.enabled` 与 `networkPolicy.tenant.ciliumNodeLocalDNS.enabled`、保持 `defaults.allowedImageRegistries: []`、`defaults.instanceTypeLabel: ""`、`rbac.memberRoles: false`、`access.gateway.create: false`；若 DevBox 使用旧版全量拦截 `devbox-nri-annotations` VAP 且集群开启 Kueue，需更新 DevBox Chart（支持 `UPDATE` 放行未变更 NRI 注解）或在 `admissionPolicy.nri.exemptUsers` 中放行 `system:serviceaccount:kueue-system:kueue-controller-manager` |
| `integrations.training.enabled` | `false` | 按需启用 SCCLabs Training（`training.scclabs.dev`: `TrainTask`/`TrainTaskGroup`）集成（下游依赖 `trainer.kubeflow.org` 与 `jobset.x-k8s.io` 时需同时开启 `integrations.kubeflow.enabled=true` 与 `integrations.jobset.enabled=true`）：渲染聚合 RBAC（`edit`/`view`/`runner`）、向默认 `trustedControllerNamespaces` 加入 `training-system`（保持不进入 `trustedServiceAccountPrefixes`，确保下游 `TrainJob`/`JobSet`/`Job`/`Pod` 仍受完整安全与镜像准入校验）、在 `TrainTask` 创建的 `TrainJob`/`JobSet` 上自动将 `training.scclabs.dev/instance-type` 归一化为 `workspace.scclabs.dev/instance-type`，并同步 `platform.config.integrations.training: true` 与 `--enabled-integrations`。若由 Workspace 统一承担 Cilium 租户出站隔离，建议在 Training 侧关闭 `controller.enableTaskNetworkPolicy: false` 以避免其 `0.0.0.0/0` 原生 `NetworkPolicy` 与 `CiliumNetworkPolicy` 取并集 |
| `integrations.inference.enabled` | `false` | 按需启用 SCCLabs Inference（`inference.scclabs.dev`: `InferenceDeployment`）集成（下游按需渲染 `LeaderWorkerSet` 或 `HTTPRoute` 时可同步开启 `integrations.lws.enabled=true` 与 `integrations.gatewayAPI.enabled=true`）：渲染聚合 RBAC（`edit`/`view`/`runner`/`agent-runner`，含 `/status` 只读）、向默认 `trustedControllerNamespaces` 加入 `inference-system`（保持不进入 `trustedServiceAccountPrefixes`，保留 confused-deputy 防护，确保其创建的 `Deployment`/`LeaderWorkerSet` 与子 `Pod` 仍受完整安全、规格与镜像准入校验）、锁定 `inference.scclabs.dev/*` 标签/注解防租户伪造劫持接流、在 `Strict` 规格策略下安全放行纯 CPU Dedicated EPP（`<name>-epp` `Deployment`/`Pod` 与命名空间内 `RoleBinding`，并通过 `namespace-agent-kubeapi` 按 Pod 标签放行访问 `kube-apiserver`）、同时在租户 `ReferenceGrant/workspace-gateway-access` 中追加放行 `inference.networking.k8s.io/InferencePool` 跨命名空间引用，并同步 `platform.config.integrations.inference: true` 与 `--enabled-integrations`。协同部署时建议在 Inference 侧叠加 `charts/inference/values-external-webhook.yaml`（`omitDefaultResources: true`），并通过 `spec.roles[].podLabels` 指定 `workspace.scclabs.dev/instance-type` |
| `integrations.overlayNRI.enabled` | `false` | 按需启用节点 `overlay-nri` 集成：激活 VAP 中的 `overlay.nri.scclabs.dev/*` 保护规则，同步 `platform.config.integrations.overlayNRI: true` |
| `integrations.juicefsMask.enabled` | `false` | 按需启用 JuiceFS CSI `.config` 掩码集成：在 `secret-policy` 中保护 `workspace-jfs-mask` ConfigMap、为 Webhook 授予 `persistentvolumeclaims`/`storageclasses` 只读 RBAC、自动填充 `platform.config.storage.csiConfigMasks` 默认 JuiceFS 规则 |
| `integrations.gatewayAPI.enabled` | `false` | 按需启用 Gateway API 租户隔离：要求 `platform.config.gateway.{name,namespace}` 与 `platform.config.ingress.domain` 均非空（否则模板渲染直接 `fail`），渲染 `httproute-policy`（覆盖 `HTTPRoute` 与 `GRPCRoute`，阻断 `auth.scclabs.dev/secret` 引用保留 Secret；启用 DevBox 时定向放行 `devbox-system` 的单级 `<port>-<box>-<ns>-<hash>.<domain>` 域名格式）并同步 `platform.config.integrations.gatewayAPI: true` |
| `integrations.kubeflow.enabled` | `false` | 按需启用 Kubeflow Training Operator（`kubeflow.org` 全部 6 种 Job）与 Trainer（`trainer.kubeflow.org`）集成：渲染聚合 RBAC、Webhook 规则与 `manager-role` 只读权限，并将 `kubeflow`/`kubeflow-system` 加入默认 `trustedControllerNamespaces`（队列/优先级/池容忍 VAP 由通用 `kueue-workload-policy` 与 `tenant-policy` 统一覆盖） |
| `integrations.ray.enabled` | `false` | 按需启用 KubeRay（`ray.io`: `RayJob`/`RayCluster`）集成：聚合 RBAC、Webhook、`manager-role` 与 `ray-system`/`kuberay-system` 控制器白名单（VAP 由通用 `kueue-workload-policy` 与 `tenant-policy` 覆盖） |
| `integrations.jobset.enabled` | `false` | 按需启用 JobSet（`jobset.x-k8s.io`）集成：聚合 RBAC、Webhook、`manager-role` 与 `jobset-system` 控制器白名单（VAP 由通用 `kueue-workload-policy` 与 `tenant-policy` 覆盖） |
| `integrations.lws.enabled` | `false` | 按需启用 LeaderWorkerSet（`leaderworkerset.x-k8s.io`，含 `leaderworkersets/scale`）集成：聚合 RBAC、Webhook、`manager-role` 与 `lws-system` 控制器白名单（VAP 由通用 `kueue-workload-policy` 与 `tenant-policy` 覆盖） |
| `integrations.agents.enabled` | `false` | 按需启用 Agent Sandbox（`agents.x-k8s.io` / `extensions.agents.x-k8s.io`）集成：聚合 RBAC、Webhook 与 `agent-sandbox-system` 控制器白名单 |
| `integrations.cilium.enabled` | `false` | 按需授予 `cilium.io/ciliumnetworkpolicies` RBAC 并注入 `--enabled-integrations`（配置 `platform.config.network.engine` 为 `cilium`/`dual` 时自动开启；`engine: auto` 下需显式设 `true` 才会投影 `CiliumNetworkPolicy`） |
| `integrations.multus.enabled` | `false` | 按需授予 `k8s.cni.cncf.io/multi-networkpolicies` RBAC 并注入 `--enabled-integrations`（配置非空 `platform.config.network.rocePolicyFor` 或 Multus RDMA `networks` 注解时自动开启） |

### 控制器、运行时调优与基础设施参数

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `controllers.*` | 全 `true`（`resourcePool: null`、`sync: null`） | 模块化控制器与最小 RBAC 开关（`workspace`、`resourcePool`、`network`、`quota`、`queue`、`sync`）；`manager-role` 自动按模块及 `integrations.*` 裁剪最小权限 |
| `kueue.enabled` | `true` | 是否启用 Kueue 队列/Cohort/Flavor 投影（集群缺失 Kueue `v1beta2` 时运行时自动跳过）；同时联动 `tenant-policy` 队列门控、`workload-queue-policy`、通用 `kueue-workload-policy` 与 Kueue RBAC（含 Webhook 对 `workloads`/`resourceflavors` 的只读核验权限） |
| `resourcePool.enabled` | `true` | 是否启用 `ResourcePool`、`NodeHardwareProbe`、`HardwareCatalogSync`、`CohortProjection` 与 `WorkloadAccounting` 控制器 |
| `priorityClasses.enabled` | `true` | 通过 Helm 静态渲染 4 个标准 `PriorityClass`（`ws-serving`/`ws-interactive`/`ws-batch`/`ws-spot`），即使 `resourcePool.enabled=false` 也不影响准入 |
| `sync.secrets.enabled` | `null`（自动：`sharedResources.secrets` 非空时 `true`，否则 `false`） | 控制是否向 `manager-role` 授予集群级 `secrets` 写权限（同步控制 `--enable-shared-secret-sync` 集群级 Secret Informer 开关）；当 `sync.secrets.enabled=false` 且 `registry.enabled=false` 时零集群级 `secrets` 写权限，仅在 release 命名空间授予源 Secret 只读 `Role` |
| `manager.enabled` | `true` | 为 `false` 时跳过 Deployment/StatefulSet、Metrics Service、Webhook Service/Configuration、PDB、NetworkPolicy、ServiceMonitor 与 cert-manager 资源 |
| `manager.mode` | `all` | 运行模式：`all`（控制器 + 可选 Webhook）、`controller`（仅控制器）、`global`（仅集群级全局控制器）、`workspace-shard`（仅分片租户控制器）或 `webhook`（仅 Webhook，严格只读 RBAC），透传给 `--mode`（非法值渲染失败） |
| `manager.replicas` | `1` | 非分片 Deployment 副本数（多副本需保持 `--leader-elect`） |
| `manager.pdb.enabled` / `minAvailable` / `maxUnavailable` | `false` / `1` / 空 | 可选 `PodDisruptionBudget`，高可用多副本部署时建议开启 |
| `manager.extraVolumes` / `extraVolumeMounts` | `[]` / `[]` | 追加到 manager Pod / 容器的额外卷与挂载点 |
| `manager.image.repository` / `tag` | `ghcr.io/scclabs/workspace` / Chart `appVersion` | |
| `manager.kubeAPIQPS` / `kubeAPIBurst` | `100` / `200` | 控制器客户端访问 API Server 的 QPS 与 Burst |
| `manager.webhookKubeAPIQPS` / `webhookKubeAPIBurst` | `1000` / `2000` | 准入 Webhook 客户端专用 QPS 与 Burst |
| `manager.maxConcurrentReconciles` | `8` | 租户控制器的最大并发协调 worker 数 |
| `manager.sharding.enabled` / `shardID` / `shardCount` | `false` / `0` / `1` | 原生 `StatefulSet` 水平分片：`enabled=true` 且 `1 < shardCount <= 64` 时渲染 `Parallel` `StatefulSet` + Headless Service 并通过 Downward API 注入 `POD_INDEX` 自动传参 `--shard-id=$(POD_INDEX)`；与 `webhook.enabled=true` 联用时强制要求 `webhook.deployment.dedicated=true` |
| `manager.metricsCardinality` | `compact` | Prometheus 指标基数模式：`compact`（默认）、`summary`（万级租户省去逐 Workspace 标签）或 `full`（逐风味 Showback 序列） |
| `manager.omitNodeSlotsInStatus` | `false` | 为 `true` 时省略 `ResourcePool.status.nodeSlots` 明细以大幅压缩万节点 etcd 对象体积 |
| `topology.splitControlPlane.enabled` | `false` | 三分控制面拓扑：拆分 HA `global-controller` Deployment（`--mode=global --leader-elect`）与同构分片 `StatefulSet`（`--mode=workspace-shard`，无 `--leader-elect`），含 `global.{replicas,resources,gomemlimit,pdb}` 与 `shards.{count,resources,gomemlimit}` |
| `manager.enableHTTP2` | `true` | Webhook 与 Metrics 服务端启用 HTTP/2 多路复用 |
| `manager.zapDevelopment` | `false` | 生产默认 `false`（结构化 JSON 日志）；排障时可设为 `true` |
| `manager.gomemlimit` | `"440MiB"` | 注入 `GOMEMLIMIT` 环境变量（匹配 `512Mi` 内存上限防 OOMKill；设 `""` 可省略） |
| `manager.args` | `[--leader-elect]` | 追加的 manager 参数 |
| `manager.healthProbe.port` | `8081` | `/healthz` 与 `/readyz` |
| `manager.resources` | `100m`/`128Mi` 请求，`1000m`/`512Mi` 限制 | 面向大规模集群的默认资源配置 |
| `manager.nodeSelector` / `tolerations` / `affinity` / `priorityClassName` / `topologySpreadConstraints` / `strategy` / `pod` / `labels` / `annotations` | 空 | 常规 Pod 调度与标签字段 |
| `rbac.helpers.enabled` | `false` | 额外安装 CRD 的 admin/editor/viewer 便捷角色 |
| `rbac.allowMemberPodExec` | `false` | 控制 `project-member-edit` 是否授予 `pods/exec`、`pods/attach` 与 `pods/portforward`（默认关闭，交互式访问按集群显式开启；未写或写 `null` 均为关闭） |
| `rbac.allowRunnerPodExec` | `null`（继承 `rbac.allowMemberPodExec`，即默认关闭） | 控制 `workspace-external-runner` 是否授予 `pods/exec`、`pods/attach` 与 `pods/portforward` |
| `rbac.externalAccessRoles.enabled` / `allowSecrets` | `true` / `false` | 安装聚合型外部 kubeconfig 角色 `workspace-external-runner`（默认不含 `secrets` 读写）与只读目录角色 `workspace-catalog-viewer` |
| `rbac.extraAggregatedRoles` | `[]` | 声明式外部/兄弟项目聚合 RBAC 规则（按项目分组，字段：`name`、`adminRules`、`editRules`、`viewRules`、`runnerRules`（默认继承 `editRules` 并剔除 `deletecollection`）、`agentViewRules`（默认继承 `viewRules`）、`catalogRules`）；渲染期强制校验，禁止 `*` 通配符、`rbac`/`crd`/`admission`/`cilium`/`cni` 组、核心敏感资源（`secrets`/`nodes`/`namespaces`/`serviceaccounts`/`pods/exec` 等）、`networkpolicies`、`workspace.scclabs.dev` 写权限、`kueue.x-k8s.io` 写权限及只读角色的写动词 |
| `rbac.platformClient.enabled` / `name` | `false` / `workspace-platform-client` | 为内部平台预创建静态 ServiceAccount（自动打标 `workspace.scclabs.dev/identity-tier: platform` 与 `app.kubernetes.io/managed-by: workspace`）及绑定 |
| `identity.enabled` / `createNamespaces` | `true` / `true` | 安装分层身份基础设施（`workspace-accounts` / `workspace-managers` 命名空间与 Deny-All NetworkPolicy、静态平台角色与平台范围 VAP）；需卸载保留命名空间时设 `createNamespaces=false` |
| `identity.accountsNamespace` / `managersNamespace` | `workspace-accounts` / `workspace-managers` | 租户与平台管理 SA 所在命名空间；两者必须互异且不得为保留/release 命名空间 |
| `serviceAccount.enabled` / `name` | `true` / 生成名 | `enabled=false` 时必须提供合法 DNS-1123 子域 `name`（严格校验防 CEL 注入） |
| `crd.enabled` / `keep` | `true` / `true` | `keep` 卸载时保留 CRD |
| `metrics.enabled` / `port` / `secure` / `tlsSecretName` | `true` / `8443` / `true` / `""` | `secure=false` 走明文 HTTP；开启 `certManager.enabled` + `secure` 时证书 Secret 名为 `<fullname>-metrics-server-cert`，未开 cert-manager 时可通过 `tlsSecretName` 挂载既有 TLS 证书 Secret |
| `certManager.enabled` / `issuerRef` | `false` / `Issuer`/空 | 空名称时生成 chart 内自签 Issuer |
| `webhook.enabled` / `port` / `secretName` / `caBundle` / `failurePolicy` | `false` / `9443` / 生成名 / 空 / `Fail` | `enabled=true` 时要求 cert-manager 或 `caBundle`；包含 `WorkspaceMutator`（CREATE 模板物化）、`PodMutator`（含 `pods/ephemeralcontainers`）与 `WorkloadMutator`（含 `*/scale`） |
| `webhook.allowedClientCIDRs` | `[]` | 可选：`allow-webhook-traffic` NetworkPolicy 的允许访问 CIDR 白名单（如 `kube-apiserver` CIDR） |
| `webhook.deployment.dedicated` / `replicas` / `resources` / `pdb` | `false` / `2` / 继承 `manager.resources` / `enabled: false` | 开启后拆分出独立无状态 Webhook Deployment（`--mode=webhook`，独立最小权限只读 ServiceAccount `<fullname>-webhook` + 专用 Metrics Service/ServiceMonitor/NetworkPolicy），Controller 侧切换为 `--mode=controller` |
| `webhook.hpa.enabled` / `minReplicas` / `maxReplicas` / `targetCPUUtilizationPercentage` | `false` / `2` / `16` / `70` | 为独立 Webhook Deployment 启用 `autoscaling/v2` HPA |
| `admissionPolicy.enforceDeletionGuard` | `true` | 启用 `workspace-deletion-guard` VAP（禁止含 GC 在内的所有非 Manager 调用方删除 `spec.deletionProtection=true` 的 `Workspace`） |
| `admissionPolicy.legacyWorkspaceLabelBinding` | `false` | 默认只渲染新标签（`workspace.scclabs.dev/security-policy`）VAP Binding（`_helpers.tpl` 空值回退同为 `false`）；存量过渡集群可显式设 `true` |
| `admissionPolicy.enforceNamespaceLabelGuard` / `clusterAdminGroups` / `clusterAdminUsers` | `true` / `[system:masters, kubeadm:cluster-admins]` / `[]` | 启用 `namespace-label-guard` VAP，保护 Namespace 上的 `workspace.scclabs.dev/*` 治理标签 |
| `admissionPolicy.exemptNamespaceSuffixes` | `[]` | 豁免租户 VAP 的命名空间后缀列表（默认空，零耦合；自动同步至 `workspace-platform` `security.exemptNamespaceSuffixes`；生态预设中配置 `["-build"]`） |
| `admissionPolicy.exemptNamespaceLabelKeys` | `[]` | 豁免租户 VAP 与 `MutatingWebhookConfiguration` 的命名空间标签键列表（默认空，零耦合；生态预设中配置 `["workspace.scclabs.dev/build-for"]`） |
| `admissionPolicy.httprouteSectionNames` | `[]` | 可选：`integrations.gatewayAPI.enabled=true` 时约束租户 `HTTPRoute`/`GRPCRoute` `parentRefs[].sectionName` 的白名单 |
| `admissionPolicy.cniStatusServiceAccounts` | `[system:serviceaccount:kube-system:multus, system:serviceaccount:kube-system:kube-multus-ds]` | 允许在 Pod `UPDATE` 写入 Multus `network-status` 的 SA 白名单（默认不含第三方 IPAM SA） |
| `admissionPolicy.cniAnnotationPrefixes` / `forbiddenCNIAnnotations` | `[k8s.v1.cni.cncf.io/, v1.multus-cni.io/]` / `[]` | 受保护的 CNI/IPAM 注解前缀与无条件禁止的静态 IP 覆盖键列表（生态预设叠加 `ipam.spidernet.io/`） |
| `admissionPolicy.enforceTenantSecurityPolicy` | `true` | 启用租户零信任安全策略（含保留/证书 Secret 挂载与引用拦截、`ephemeralContainers` `hostPort`、参数化 RDMA 资源保护与通用 `kueue-workload-policy`） |
| `admissionPolicy.requireKueueOnStandalonePods` | `null`（跟随 `kueue.enabled`） | 要求独立 Pod 创建时携带 Kueue `managed` 与 `schedulingGates` |
| `admissionPolicy.trustedServiceAccountPrefixes` | `null`（默认仅含 controller-manager 精确 SA） | 豁免租户策略的受信任平台控制器 SA 前缀（每项须为 `system:serviceaccount:<ns>:` 格式，渲染期严格净化；`devbox-system`、`training-system` 与 `inference-system` 均不自动加入全局信任） |
| `admissionPolicy.trustedControllerNamespaces` | `null`（默认 `["kube-system", "kueue-system"]` + 已启用集成命名空间） | 系统工作负载控制器命名空间显式白名单，同步至 `workspace-platform` |
| `admissionPolicy.extraTrustedControllerNamespaces` | `[]` | 追加的系统工作负载控制器命名空间列表（如 `spark-operator`、`argo-workflows`），自动并入 `trustedControllerNamespaces` 并同步至 VAP 与 `workspace-platform`，无需覆写默认列表 |
| `admissionPolicy.protectedPVCSuffixes` | `null`（默认 `["-rootdisk", "-docker"]`） | 禁止租户挂载或通过 `dataSource`/`dataSourceRef` 克隆的托管 PVC 名称后缀列表（显式设 `[]` 可关闭默认后缀；开启 `integrations.devbox.enabled=true` 时始终保留 `-rootdisk`/`-docker`），自动同步至 VAP 与 `workspace-platform` |
| `admissionPolicy.protectedPodAnnotationPrefixes` | `[]` | 额外受保护的 Pod / 核心工作负载注解前缀列表（须以 `/` 结尾，如自定义 NRI/运行时插件注解）；非空时自动激活 `pod-hardening-policy` 与 `workload-hardening-policy` 并同步至 `workspace-platform` |
| `admissionPolicy.controllerOwnedMetadataPrefixes` | `[]` | 由外部工作负载控制器独占的标签/注解前缀列表（每项含 `prefix` 与非空 `controllerNamespaces`）；自动将 `controllerNamespaces` 并入 `trustedControllerNamespaces`，在 `tenant-policy`、`job-helper-policy` 与 Webhook 中阻止租户伪造/删改并锁定对应控制器创建的 Pod/工作负载（开启 `integrations.inference.enabled=true` 时自动纳入 `inference.scclabs.dev/`） |
| `admissionPolicy.tenantPolicyActions` / `hardeningPolicyActions` | `[Deny]` / `null`（默认 `[Deny]`） | 核心策略与加固策略动作（灰度期可设 `[Warn, Audit]`） |
| `admissionPolicy.failurePolicy` | `Fail` | VAP 失败策略 |
| `admissionPolicy.protectedManagedBy` | `["workspace"]` | `secret-policy` 保护的 `app.kubernetes.io/managed-by` 标签值列表（默认零兄弟耦合；`devbox=true` 自动追加 `"devbox"`） |
| `admissionPolicy.reservedSecretNames` | `[]` | 保留 Secret 名称列表：受 `secret-policy` 保护并禁止租户 Pod 在 `volumes`/`projected`/`env`/`envFrom` 中引用（托管拉取密钥仍可通过 `imagePullSecrets` 使用；证书 Secret 与 `reservedSecretPrefixes` 亦禁止 `imagePullSecrets`；启用 `registry.enabled=true` 时自动追加 `registry.harbor.pullSecretName`） |
| `admissionPolicy.reservedSecretPrefixes` | `[]` | 保留 Secret 名称前缀列表：受 `secret-policy` 与 `tenant-policy` 全路径（含 `imagePullSecrets`）拦截保护（启用 `devbox` 时自动追加 `devbox-commit-`） |
| `admissionPolicy.imagePolicy.{enabled,allowedRegistries,forbidLatestTag,actions}` | `true` / `[]` / `true` / `[Deny]` | 镜像标签规范与可选仓库白名单 VAP（默认开启标签规范：拒绝 `:latest` 与无 tag 镜像；`allowedRegistries` 留空即不校验仓库来源，由站点按需填充，无尾斜杠主机名强制 `/` 边界，拒绝 `:v1` 与非 64 位小写 hex 摘要；`enabled=true` 时 `allowedRegistries` 为空且 `forbidLatestTag` 非 true 会渲染失败；`enabled=false` 完全不渲染） |
| `admissionPolicy.agentAPF.{enabled,namespaces,matchingPrecedence,nominalConcurrencyShares,lendablePercent,queues,handSize,queueLengthLimit}` | `false` / `[]` / `5000` / `5` / `50` / `16` / `2` / `10` | 可选 `PriorityLevelConfiguration` + `FlowSchema`，为列出命名空间的 `ws-agent-view`/`ws-agent-runner` 施加专属 API Priority & Fairness 限流（`enabled=true` 时 `namespaces` 必填具体命名空间列表） |
| `prometheus.enabled` / `prometheus.rules.enabled` / `prometheus.tlsConfig.{caSecretName,caSecretKey,insecureSkipVerify}` | `false` / `false` / `""` / `"ca.crt"` / `false` | 渲染 `ServiceMonitor`（含独立 Webhook 与 `global-controller` Endpoint）；`metrics.secure=true` 且未开 `certManager.enabled` 与 `caSecretName` 时必须显式设置 `insecureSkipVerify: true` 才会跳过 TLS 校验（不再静默降级） |
| `networkPolicy.enabled` / `metricsNamespaceSelector` | `false` / `{metrics: enabled}` | 限制 manager、`global-controller` 与独立 webhook 入站流量，自动放行 `:8081` 健康探针与指标/Webhook 端口；`metricsNamespaceSelector` 控制允许抓取 `/metrics` 的命名空间标签选择器（设 `{}` 或 `null` 表示不限来源命名空间） |
| `platform.config` | `{}` | 与 Chart 推导出的配置默认项合并后渲染到 `workspace-platform` ConfigMap |
| `registry.enabled` | `false` | 可选 Harbor v2 镜像仓异步编排开关（默认关闭，零 Harbor 依赖、零集群级 Secret 写权限） |
| `registry.harbor.url` / `existingSecret` / `usernameKey` / `passwordKey` | `""` / `""` / `username` / `password` | Harbor v2 HTTPS 基地址（拒绝内嵌凭据/查询/锚点）与管理员凭据 Secret（自动加入 `blockedSharedSecretNames` 与 `platformCertSecretNamesCEL`） |
| `registry.harbor.caConfigMap` / `caConfigMapKey` / `insecure` | `""` / `ca.crt` / `false` | 可选 Harbor 自定义根 CA ConfigMap 或跳过 TLS 校验 |
| `registry.harbor.clusterName` / `projectPrefix` / `publicProject` / `storageQuotaBytes` | `""` / `""` / `public` / `-1` | 多集群共享 Harbor 隔离标识、项目前缀、公共只读项目与默认存储配额 |
| `registry.harbor.robotTTL` / `rotationGracePeriod` / `rotationThreshold` | `720h` / `10m` / `0.2` | 双槽只读拉取 Robot 生命周期、宽限退役期与主动轮换阈值 |
| `registry.harbor.pullSecretName` / `adoptLegacySecret` | `workspace-registry-pull` / `false` | 租户拉取 Secret 名与可选旧版 `imgbuild` Secret 接管开关（开启时自动将 `imgbuild` 并入 `protectedManagedBy`） |
| `registry.harbor.qps` / `burst` | `20` / `40` | Harbor 出站 HTTP 令牌桶限流参数（配合 5 次连续失败 / 30s 熔断器） |

### 内置聚合角色与扩展机制

租户命名空间内的所有标准角色均采用 Kubernetes `ClusterRole` `aggregationRule` 架构；`integration-roles.yaml` 中的所有集成 ClusterRole 统一通过 `workspace.resourceName` 命名支持多 Release 并存，且所有启用集成对 `edit`（读写，自动被 `workspace-admin` 聚合）与 `view`（只读）语义完全一致：

| 聚合目标 `ClusterRole` | 基础核心角色 | 聚合标签（任一匹配） | 说明 |
| --- | --- | --- | --- |
| `workspace-admin` | `project-member-admin` + `project-member-edit` + `project-member-view` | `workspace.scclabs.dev/aggregate-to-admin: "true"`、`aggregate-to-edit: "true"`、`aggregate-to-view: "true"` | 项目维护者（含业务 `configmaps`/`secrets`/`services`/工作负载读写及全部已启用集成读写与只读） |
| `workspace-edit` | `project-member-edit` + `project-member-view` | `workspace.scclabs.dev/aggregate-to-edit: "true"`、`aggregate-to-view: "true"` | 项目开发者（`pods`/`pvcs` 读写、可选 `pods/exec`/`attach`、`pods/portforward`、已启用集成读写及常规资源只读） |
| `workspace-view` | `project-member-view` | `workspace.scclabs.dev/aggregate-to-view: "true"` | 只读排障视角（含常规负载与已启用集成只读，不含 `secrets`） |
| `workspace-external-runner` | `workspace-external-runner-core` | `workspace.scclabs.dev/aggregate-to-external-runner: "true"` | 外部 kubeconfig 运行角色（默认不含 `secrets` 读写；交互式 exec/attach/portforward 默认关闭，受 `rbac.allowRunnerPodExec` 控制） |
| `workspace-agent-runner` | `workspace-agent-runner-core` | `workspace.scclabs.dev/aggregate-to-agent-runner: "true"` | 命名空间内 Agent 运行角色（由 `Workspace.spec.agentAccess.mode=Runner` 绑定给 `ws-agent-runner`；零 `secrets`、零 `pods/exec`、零 PVC 写删、零 `*/scale` 写权、零 `deletecollection`，集成资源仅聚合只读） |
| `workspace-catalog-viewer` | `workspace-catalog-viewer-core` | `workspace.scclabs.dev/aggregate-to-catalog-viewer: "true"` | 外部账号集群只读目录（`instancetypes`/`priorityclasses`/`storageclasses`，开启 `kubeflow` 时聚合 `clustertrainingruntimes`，开启 `devbox` 时聚合 `devboxtemplates`） |

新增开源算子或兄弟项目 CRD 时，无需修改 `workspace` 源码，也无需在外部项目 Chart 中维护租户聚合 `ClusterRole`：直接在 `workspace` 的 `values.yaml` 中通过 `rbac.extraAggregatedRoles` 声明该项目的 `editRules`/`viewRules`/`catalogRules` 即可，模板在渲染期强制施加防提权安全护栏（禁用 `*` 通配符、`secrets`/`nodes`/`networkpolicies`/RBAC/CRD 规则及只读角色写动词）。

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
| `--enable-resourcepool-controller` | `true` | 控制 `ResourcePool` / `CohortProjection` / `NodeHardwareProbe` / `HardwareCatalogSync` / `WorkloadAccounting` |
| `--enable-shared-secret-sync` | `false` | 显式开启跨命名空间集群级 Secret Informer（默认关闭，仅在启用跨命名空间共享 Secret 同步或 `--harbor-url` 时开启集群级 Secret 缓存，防止最小 RBAC 403） |
| `--mode` | `all` | 运行模式：`all`、`controller`、`global`、`workspace-shard` 或 `webhook` |
| `--controllers` | 全部 6 个模块 | 逗号分隔启用的控制器列表：`workspace,resourcepool,network,quota,queue,sync` |
| `--enabled-integrations` | `""` | 逗号分隔已启用的外部集成清单（由 Helm 自动注入，绑定 Webhook 控制器信任边界） |
| `--manager-sa-name` | `workspace-controller-manager` | controller-manager 的精确 ServiceAccount 名称，用于收紧准入豁免边界 |
| `--enable-webhook` / `--webhook-port` | `false` / `9443` | Workspace / Pod / Workload 准入突变 |
| `--webhook-shutdown-delay` | `5s` | 启用 Webhook 时收到 `SIGTERM`/`SIGINT` 后先将 `/readyz` 置为未就绪并延迟关闭监听的摘流窗口，保证 HA 零丢包切换 |
| `--webhook-cert-path` / `-name` / `-key` | 空 / `tls.crt` / `tls.key` | |
| `--metrics-cert-path` / `-name` / `-key` | 空 / `tls.crt` / `tls.key` | |
| `--trusted-sa-prefixes` | `""` | 额外豁免租户准入的 SA 前缀（逗号分隔，每项须为 `system:serviceaccount:<ns>:`） |
| `--accounts-namespace` / `--managers-namespace` | `workspace-accounts` / `workspace-managers` | 身份命名空间；同时用于准入排除与 Workspace 清理/聚合绑定 |
| `--kube-api-qps` | `100` | 控制器客户端访问 Kubernetes API Server 的最大 QPS |
| `--kube-api-burst` | `200` | 控制器客户端访问 Kubernetes API Server 的突发请求上限 |
| `--webhook-kube-api-qps` / `--webhook-kube-api-burst` | `1000` / `2000` | Webhook 客户端访问 Kubernetes API Server 的 QPS 与 Burst |
| `--max-concurrent-reconciles` | `8` | 租户控制器的最大并发协调数 |
| `--metrics-cardinality` | `compact` | Prometheus 指标基数模式（`compact` / `summary` / `full`） |
| `--omit-node-slots-in-status` | `false` | 省略 `ResourcePool.status.nodeSlots` 降低 etcd 写入负载 |
| `--shard-id` | `0` | 当前 Manager 分片序号（StatefulSet 模式下自动注入 `$(POD_INDEX)`） |
| `--shard-count` | `1` | 分片总数（`1..64`），要求 `0 <= shard-id < shard-count` |
| `--harbor-url` / `--harbor-ca-file` / `--harbor-insecure` | `""` / `""` / `false` | 可选 Harbor v2 HTTPS 基地址、CA 文件与 TLS 跳过开关（凭据通过 `HARBOR_USERNAME` / `HARBOR_PASSWORD` 环境变量注入） |
| `--harbor-cluster-name` / `--harbor-project-prefix` / `--harbor-public-project` / `--harbor-storage-quota-bytes` | `""` / `""` / `public` / `-1` | Harbor 多集群隔离标识、项目前缀、公共只读项目与默认配额 |
| `--harbor-robot-ttl` / `--harbor-rotation-grace-period` / `--harbor-rotation-threshold` | `720h` / `10m` / `0.2` | Harbor 双槽只读拉取 Robot TTL、宽限退役期与主动轮换阈值 |
| `--harbor-pull-secret-name` / `--harbor-adopt-legacy-secret` | `workspace-registry-pull` / `false` | 租户拉取 Secret 名与旧版 `imgbuild` Secret 接管开关 |
| `--harbor-qps` / `--harbor-burst` | `20` / `40` | Harbor 出站 HTTP 限流 QPS 与 Burst |

环境变量 `WORKSPACE_NAMESPACE` 指定平台 ConfigMap 与 Operator 所在命名空间，默认 `workspace-system`（Chart 自动设为 release 命名空间）；`GOMEMLIMIT` 默认由 Chart 设为 `440MiB`。

## 平台配置（`workspace-platform`）

平台配置是 ConfigMap `workspace-platform`（数据键 `config.yaml`）。Chart 会自动将已启用的 `integrations.*`、`security.trustedControllerNamespaces`、`security.blockedSharedSecretNames`（含 Webhook 与 Metrics 证书 Secret）与 `storage.csiConfigMasks` 默认项与用户 `platform.config` 合并输出。修改后控制器通过 Watch 立即重载；若解析失败自动回退 LKG 并将 `workspace_platform_config_valid` 置为 `0`。

```yaml
namespacePrefix: ""               # Workspace 与 Namespace 名前缀，空表示 1:1
integrations:                     # 由 Chart 按 integrations.* 自动同步
  devbox: false
  training: false
  inference: false
  overlayNRI: false
  gatewayAPI: false
security:
  trustedControllerNamespaces:    # 默认 ["kube-system", "kueue-system"] + 已启用集成的控制器命名空间
    - kube-system
    - kueue-system
  protectedMetadataPrefixes: []   # 可选追加受保护的元数据前缀（除内置 security.workspace.scclabs.dev/ 外；勿填入 tenant 标签前缀 workspace.scclabs.dev/）
  protectedManagedBy:             # 默认 ["workspace"]
    - workspace
  reservedSecretNames: []         # 默认 []（启用 registry 时自动纳入拉取 Secret）
  reservedSecretPrefixes: []      # 默认 []（启用 devbox 时自动纳入 devbox-commit-）
  exemptNamespaceSuffixes: []     # 默认 []（由 Chart 自动同步 admissionPolicy.exemptNamespaceSuffixes）
  protectedPVCSuffixes:           # 默认 ["-rootdisk", "-docker"]；显式设 [] 可关闭（devbox=true 时始终保留）
    - "-rootdisk"
    - "-docker"
  protectedPodAnnotationPrefixes: [] # 可选：额外禁止租户伪造/篡改的 Pod/工作负载注解前缀（须以 '/' 结尾）
  controllerOwnedMetadataPrefixes: [] # 可选：外部控制器独占元数据前缀（字段：prefix、controllerNamespaces）
  blockedSharedSecretNames: []    # Chart 自动追加 webhook / metrics 证书与 Harbor 管理员 Secret 名
compute:
  defaultHotSpareNodes: 1         # 有保底承诺时默认预留的 N+1 热备节点数（纯 spot 无保底时自动为 0）
  reservedEnabled: true           # 是否默认为带保底配额的 Workspace 创建 reserved 队列
  ondemandEnabled: true           # 潮汐 GPU 集群可全局设为 false（仅开放 spot 队列）
  spotEnabled: false              # 代码默认 false；按需全局设为 true 开启抢占式 spot 队列
  defaultQueue: ""                # 空时按 reserved -> ondemand -> spot 自动回退至首个已启用队列
  sharedElasticClusterQueue: true # 代码默认 true；按 Cohort 共享 shared-<cohort>-{ondemand,spot} 弹性 ClusterQueue
  reservedQueueingStrategy: BestEffortFIFO  # BestEffortFIFO（默认）| StrictFIFO
  ondemandQueueingStrategy: BestEffortFIFO  # BestEffortFIFO（默认）| StrictFIFO
  spotQueueingStrategy: BestEffortFIFO      # BestEffortFIFO（默认）| StrictFIFO
  enableFairSharing: false        # 可选：为 Cohort 全局启用默认 Fair Sharing 权重
  defaultTopologyLevels: []       # 可选（最多 8 个唯一节点标签键，从粗到细）
ingress:
  domain: ""                      # 可选（启用 integrations.gatewayAPI 时必填）
  port: 443                       # 默认 443
  namespace: ""                   # 可选：Ingress 控制器所在命名空间
  cidrs: []                       # 可选：Ingress 控制器出口放行 CIDR 列表
gateway:
  name: ""                        # 可选（启用 integrations.gatewayAPI 时必填）
  namespace: ""                   # 可选（启用 integrations.gatewayAPI 时必填）
  dedicatedWorkspaceLabel: ""     # Dedicated 模式下匹配目标 Workspace 网关 Pod 的标签键
  dedicatedNamespaceLabel: ""     # Dedicated 模式下限制仅允许对应命名空间网关访问的标签键
gpu:
  resourceNames: []               # 可选：额外识别的多厂商 GPU 扩展资源名，如 ["amd.com/gpu", "huawei.com/Ascend910"]
  vendorRules: []                 # 可选：多厂商加速卡隔离与 RuntimeClass 映射规则（字段：resourcePrefix/migResourcePrefix/runtimeClassName/voidIsolationEnvs/forbiddenEnvKeys）
  allowMIGInstanceTypes: false    # 可选：允许 Webhook 依据管理员预置 MIG InstanceType 注入 nvidia.com/mig-* 并签发 mig-granted 印章
instanceTypes:
  defaultPolicy: Strict           # Strict（默认，实例规格强制）| Optional（显式退出，允许原生 resources）
  reserved:
    cpu: "2"                      # 自动切片时每节点预留
    memory: 16Gi
  includeCPUModelInName: false    # 多型号纯 CPU 集群设为 true
  rdma:
    mode: IB                      # 默认 IB；当下方 annotations 非空时自动切换为 Multus（全面禁用 HostNetwork）
    resources: {}                 # 空时从节点 Allocatable 探测 rdma/*，兜底 rdma/hca: 1；非空时自动注入 tenant-policy RDMA 拦截表
    annotations: {}               # 仅 mode=Multus 时填写允许的 CNI/IPAM 注解，例如：
                                  # k8s.v1.cni.cncf.io/networks: kube-system/roce-net
    allowedAnnotationPrefixes: [] # 可选：扩展允许的 RDMA CNI/IPAM 注解前缀白名单
    forbiddenAnnotationKeys: []   # 可选：扩展禁止的静态 IP 覆盖注解键黑名单
  optionalGuardrails:             # instanceTypePolicy=Optional 且未指定 InstanceType 时的护栏
    maxCPUPerGPU: "24"
    maxMemoryPerGPU: 192Gi
    maxCPUOnlyPodCPU: "32"
    maxCPUOnlyPodMemory: 128Gi
    defaultCPU: 500m
    defaultMemory: 1Gi
network:
  engine: auto                    # 可选：auto（默认）| kubernetes | cilium | dual（Cilium 存在时避免裸 0.0.0.0/0 抵消 world 隔离）
  omitSpecPolicy: isolate         # 可选：isolate（默认）| disabled。spec.network 缺省时按空 network{} 处理（默认隔离 + 封禁 defaultEgressDenyCIDRs）；disabled 为遗留行为——缺省即不投影任何网络资源，会一并移除跨 Workspace 隔离与云主机 IMDS 封禁
  dnsNamespace: kube-system
  globalIngressAllowNamespaces: [] # 可选：全局放行入站访问租户 Pod 的平台命名空间列表（不赋予租户出站权限）
  reservedNamespaces: []          # 可选：额外禁止 Workspace 操作的保留命名空间列表
  systemNamespaces: []            # 默认 []；始终允许入站访问租户 Pod 的系统命名空间
  allowedEgressNamespaces: []     # 默认 []；出口受限时仍放行的平台命名空间
  allowedEgressCIDRs: []          # 默认 []；出口受限时放行的内部 CIDR（支持 IPv4 与 IPv6）
  defaultEgressDenyCIDRs:         # 默认封禁云主机 IPv4 + IPv6 IMDS 与链路本地地址；显式设 [] 可关闭
    - "169.254.169.254/32"
    - "169.254.170.2/32"
    - "100.100.100.200/32"
    - "fd00:ec2::254/128"
    - "fe80::/10"
  intranetCIDRs:                  # 缺省封禁 RFC1918 + fc00::/7 全端口，以及 100.64.0.0/10 高危端口（仅 Cilium 支持按端口拒绝）；显式设 [] 可关闭
    - cidr: "10.0.0.0/8"          # 平台级 allowedEgressCIDRs 与无端口 egressProfiles 自动并入 except；端口限定 egressProfiles 与 ingress.cidrs 在 Cilium 中精确补齐补集端口拒绝
    - cidr: "172.16.0.0/12"
    - cidr: "192.168.0.0/16"
    - cidr: "fc00::/7"
    - cidr: "100.64.0.0/10"
      ports: ["22", "23", "10250", "10255"]
  defaultAllowKubeAPIServer: false # 默认 false（最小权限）；设为 true 时非 DenyAll 模式默认放行 kube-apiserver TCP 443/6443
  clusterCIDRs: []                # 可选：从原生 NetworkPolicy 放行中排除的集群 Pod/Cluster CIDR
  nodeCIDRs: []                   # 可选：集群节点 CIDR，配合 deniedNodePorts 封禁管理端口
  nodeIPs: []                     # 可选：原生 NetworkPolicy 兜底放行的节点 IP（API/Ingress 端口）
  deniedNodePorts: []             # Cilium host/remote-node 始终封禁默认高危端口；原生 NetPol 配合 nodeCIDRs 生效
  podCIDRs: []                    # 可选：从原生 NetworkPolicy 0.0.0.0/0（及 ::/0）放行中排除的 Pod CIDR
  serviceCIDRs: []                # 可选：从原生 NetworkPolicy 0.0.0.0/0（及 ::/0）放行中排除的 Service CIDR
  rocePolicyFor: []               # 可选：MultiNetworkPolicy 绑定的跨 NS 限定 NAD 列表
  egressProfiles: {}              # 可选：Tier 0 预置的具名出口白名单配置（domains/cidrs/ports/httpProxy/noProxy）
resourcePool:                     # 可选：全局节点硬件健康检测默认值
  unhealthyNodeConditions: []     # 如 [{type: GpuXidError, status: "True", reason: ""}]
  unhealthyNodeLabels: {}         # 如 {node.kubernetes.io/hardware-unhealthy: "true"}
  autoTaintUnhealthy: false       # true 时自动对硬件不健康节点添加 NoSchedule 污点
lifecycle:                        # 可选：租户生命周期全局默认值
  defaultDeletionProtection: false # 创建期物化至未显式声明 spec.deletionProtection 的 Workspace
defaultQuota:                     # 可选：合并到非纳管 Workspace ResourceQuota 的全局默认对象计数
  # 注意：留空（省略字段）表示不限制；显式填 0 会完全禁止租户创建对应类型的任何对象！
  # persistentVolumeClaims: 64
  # services: 32
  # secrets: 64
  # configMaps: 64
  # nodePorts: 0
  # loadBalancers: 0
sharedResources:                  # 可选：自动镜像到每个 Workspace Namespace 的平台 ConfigMap / Secret
  configMaps:
    - name: corp-ca-bundle
  secrets:
    - name: shared-pip-creds      # 须显式携带标签 workspace.scclabs.dev/shareable: "true"（非空时自动开启 sync.secrets.enabled）
      attachImagePullSecret: false
storage:
  defaultTrashRetention: 168h
  csiConfigMasks: []              # 默认 []；开启 integrations.juicefsMask.enabled=true 时自动注入 JuiceFS .config 掩码规则
podSecurity:
  enforce: baseline               # 默认 baseline；RDMA 节点需在 containerd base_runtime_spec 配置 RLIMIT_MEMLOCK=-1
  audit: baseline
  warn: baseline
```

**平台配置补充说明**：

- **`defaultQuota` 零值警告**：省略字段表示不限制，显式设置为 `0` 会向 `ResourceQuota` 写入 `"0"` 从而阻止租户创建任何该类型资源。
- **双栈原生 `NetworkPolicy` IPv6 兜底激活**：默认 `defaultEgressDenyCIDRs` 已包含 IPv6 IMDS/link-local 地址（`fd00:ec2::254/128`、`fe80::/10`）。
- **`sharedResources.secrets` 源 Secret 安全校验**：所有镜像源 Secret（默认读取平台命名空间，亦可显式指定其他非保留源命名空间并配合 `sync.secrets.enabled=true`）均须携带 `workspace.scclabs.dev/shareable: "true"`；敏感类型、平台标签 Secret 与 `security.blockedSharedSecretNames`（自动纳入 Webhook 与 Metrics 证书 Secret）始终禁止镜像。
- **废弃配置迁移时间表（`v0.30` / `v1alpha2`）**：
  - 平台配置顶层 `defaultHotSpareNodes`（改用 `compute.defaultHotSpareNodes`）与 `network.sandboxNamespace`（改用 `network.globalIngressAllowNamespaces`）已废弃并计划于 `v0.30` 移除，`kubectl ws doctor` 会输出迁移提示；
  - Helm 参数 `rbac.platformClient.accountsNamespace`（改用 `identity.accountsNamespace`）、`admissionPolicy.legacyWorkspaceLabelBinding`、`registry.harbor.adoptLegacySecret` 已废弃并在开启时于 `NOTES.txt` 输出告警；
  - `Workspace.spec.trashRetention` 与 `WorkspaceTemplateRef.syncPolicy` 计划于 `v1alpha2` 移除。

## 内部生态协同（`presets/scclabs-ecosystem-values.yaml`）

多租户监控（`scclabs/observability`）与镜像构建（`scclabs/imgbuild`）由独立仓库承接；Harbor 项目与拉取密钥编排在 `workspace` 中作为可选异步控制器提供（`registry.enabled: false` 默认关闭）。Core Chart 默认零硬编码；内部全栈部署直接叠加内置预设文件：

```bash
helm upgrade --install workspace ./charts/workspace \
  --namespace workspace-system --create-namespace \
  -f charts/workspace/presets/scclabs-ecosystem-values.yaml \
  --set webhook.enabled=true --set certManager.enabled=true
```

## 本地开发部署

```bash
make install          # 安装 CRD
make run              # 本机运行 manager（读 ~/.kube/config）
make helm-deploy IMG=ghcr.io/scclabs/workspace:dev
make helm-uninstall && make uninstall
```
