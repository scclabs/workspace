# 观测、运维与排查

## Prometheus 指标

metrics 服务默认 `:8443` HTTPS 并要求鉴权（`--metrics-secure`），启用 `prometheus.enabled=true` 自动创建 `ServiceMonitor`；超大集群可通过 `manager.metricsCardinality=compact`（`--metrics-cardinality=compact`）裁剪高基数按对象维度标签以控制 Prometheus 内存占用：

| 指标 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `workspace_resourcepool_gpu_total` | Gauge | `pool` | 池内总可分配 GPU 数 |
| `workspace_resourcepool_gpu_allocated` | Gauge | `pool` | 池内已分配 GPU 数 |
| `workspace_resourcepool_gpu_free` | Gauge | `pool` | 池内未请求空闲可调度 GPU 数 |
| `workspace_resourcepool_gpu_reclaimable_spot` | Gauge | `pool` | 池内可回收 Spot GPU 数 |
| `workspace_resourcepool_gpu_hot_spare` | Gauge | `pool` | 池内预留 N+1 热备 GPU 数 |
| `workspace_resourcepool_unhealthy_nodes` | Gauge | `pool` | 被 `ResourcePool.spec.healthCheck` 判定为硬件不健康、已从可调度容量中排除的节点数 |
| `workspace_compute_gpu_seconds_total` | Counter | `workspace`, `family`, `queue_class` | Workspace 按硬件族与队列等级（`OnDemand` / `Spot`）累计消耗的 GPU 秒数（F5 计量源） |
| `workspace_compute_guaranteed_gpus` | Gauge | `workspace`, `family` | Workspace 按硬件族声明的保底 GPU 数 |
| `workspace_budget_utilization_ratio` | Gauge | `workspace` | Workspace 已消耗预算占 `spec.billing.budget.limitGPUHours` 的比例（`>= 1` 表示已超预算） |
| `workspace_expired` | Gauge | `workspace`, `stage` | Workspace 是否进入指定到期阶段（`suspended`：到期暂停；`retention_expired`：保留宽限期已过），`1` / `0` |
| `workspace_idle_reaper_actions_total` | Counter | `namespace`, `action` | 空闲 GPU 回收器的累计动作次数（`Warn` 告警 / `Evict` 驱逐） |
| `workspace_ready` | Gauge | `workspace` | Workspace 就绪状态（`1` 就绪 / `0` 未就绪） |
| `workspace_cohort_invariant_held` | Gauge | 无 | 共享 Cohort 容量不变量是否满足（`1` 正常 / `0` 超卖违约） |
| `workspace_cohort_phase` | Gauge | `phase` | 共享 Cohort 当前阶段指标（`Ready` / `Degraded` / `Oversubscribed`） |
| `workspace_cohort_flavor_schedulable_gpus` | Gauge | `flavor` | Cohort 内按硬件 Flavor 统计的可调度 GPU 数 |
| `workspace_cohort_flavor_reserved_gpus` | Gauge | `flavor` | Cohort 内按硬件 Flavor 统计的租户保底 GPU 总和 |
| `workspace_cohort_flavor_hot_spare_gpus` | Gauge | `flavor` | Cohort 内按硬件 Flavor 统计的 N+1 热备 GPU 数 |
| `workspace_cohort_flavor_sellable_guarantee_gpus` | Gauge | `flavor` | Cohort 内按硬件 Flavor 统计的剩余可售保底 GPU 数 |
| `workspace_cohort_flavor_shortfall_gpus` | Gauge | `flavor` | Cohort 内按硬件 Flavor 统计的保底缺口 GPU 数 |
| `workspace_queue_allocated_gpus` | Gauge | `namespace`, `family`, `queue_class` | 各 Namespace 按硬件族与队列等级（`OnDemand`/`Spot`）统计的活跃 GPU 占用（Showback） |
| `workspace_queue_ready` | Gauge | `namespace` | `NamespaceQueue` 就绪状态（`1` / `0`） |
| `workspace_queue_suspended` | Gauge | `namespace` | `NamespaceQueue` 暂停状态（`1` 暂停 / `0` 活跃） |
| `workspace_registry_robot_expiry_seconds` | Gauge | `namespace`, `secret` | Harbor 托管 robot 凭据的剩余有效秒数（按最近一次协调计算，适合直接展示） |
| `workspace_registry_robot_expiry_timestamp_seconds` | Gauge | `namespace`, `secret` | Harbor 托管 robot 凭据的过期 Unix 时间戳（秒），避免未重协调期间剩余时间指标失真 |
| `workspace_registry_rotation_failures_total` | Counter | `namespace`, `secret` | Harbor 托管 robot 凭据轮换失败累计次数 |
| `workspace_webhook_admissions_total` | Counter | `webhook`, `result`, `reason` | 准入 Webhook 决策累计计数（按 webhook、结果与原因分类） |
| `workspace_modular_ready` | Gauge | `kind`, `name` | 模块化 `Namespace*` CR 就绪状态（`1` / `0`） |

## 内置 `PrometheusRule` 告警

启用 `prometheus.rules.enabled=true`（需安装 Prometheus Operator `monitoring.coreos.com/v1` CRD）会渲染 `<fullname>-alerts` `PrometheusRule`，包含以下 10 条内置告警：

| 告警名 | 表达式 | 持续时长 | 级别 | 说明 |
| --- | --- | --- | --- | --- |
| `WorkspaceCohortOversubscribed` | `workspace_cohort_invariant_held == 0` | `5m` | `critical` | 根 Cohort 可调度 GPU 低于租户保底总和 |
| `WorkspaceCohortDegraded` | `workspace_cohort_phase{phase="Degraded"} == 1` | `10m` | `warning` | 根 Cohort 可调度 GPU 低于保底 + N+1 热备 |
| `WorkspaceNotReady` | `workspace_ready == 0` | `15m` | `warning` | 某 `Workspace` 持续未就绪 |
| `WorkspaceModularResourceNotReady` | `workspace_modular_ready == 0` | `15m` | `warning` | 某模块化 `Namespace*` CR 持续未就绪 |
| `WorkspaceHarborRobotExpiringSoon` | `(workspace_registry_robot_expiry_timestamp_seconds - time()) < <robotExpiryWarningSeconds>` | `15m` | `warning` | Harbor robot 距离过期剩余时间低于阈值（默认 `172800` 秒 / 48h，按 `namespace`/`secret` 标签标识） |
| `WorkspaceHarborRotationFailures` | `increase(workspace_registry_rotation_failures_total[15m]) > 0` | 立即 | `warning` | 15 分钟内出现 Harbor robot 轮换失败 |
| `WorkspaceWebhookDenialSpike` | `rate(workspace_webhook_admissions_total{result="denied"}[5m]) > 1` | `5m` | `warning` | 准入 Webhook 拒绝速率持续超过 1 req/s |
| `WorkspaceExpiredRetentionElapsed` | `workspace_expired{stage="retention_expired"} == 1` | `15m` | `warning` | Workspace 已过到期后的保留宽限期（`spec.lifecycle.gracePeriodAfterExpiry`），数据可安排复核或清理 |
| `WorkspaceResourcePoolUnhealthyNodes` | `workspace_resourcepool_unhealthy_nodes > 0` | `10m` | `warning` | ResourcePool 内存在硬件不健康节点，已从可调度容量中排除 |
| `WorkspaceBudgetExceeded` | `workspace_budget_utilization_ratio >= 1` | `5m` | `warning` | Workspace 已达或超过 `spec.billing.budget.limitGPUHours` 预算 |

## 大规模集群性能与运行时调优

Chart 默认配置已面向千节点 / 数百租户规模完成调优：

| 配置项 | 默认值 | 作用 |
| --- | --- | --- |
| `manager.kubeAPIQPS` / `kubeAPIBurst` | `100` / `200` | 提升高并发协调与批量更新时的 API Server 吞吐 |
| `manager.maxConcurrentReconciles` | `8` | 提高按 Namespace 维度控制器的并发处理能力 |
| `manager.enableHTTP2` | `true` | Webhook 与 Metrics 端点启用 HTTP/2 多路复用，降低高并发准入延迟 |
| `manager.zapDevelopment` | `false` | 生产环境使用低开销结构化 JSON 日志 |
| `manager.gomemlimit` / `resources` | `"440MiB"` / `100m..1000m`, `128Mi..512Mi` | 配合 `512Mi` 内存上限配置 Go 软内存上限，避免高峰期 OOMKill |
| `manager.metricsCardinality` | `full`（超大集群可设 `compact`） | 按需降低 Prometheus 高基数标签开销 |
| Webhook CEL `matchConditions` | `not-deleting` + `skip-noop-update` | 在 API Server 侧直接跳过删除中对象与 `spec`/`labels`/`annotations` 未变更的 UPDATE，显著降低 Webhook 流量 |
| `ResourcePool.status.freeGPUBuckets` / `nodeSlotsTruncated` | 自动启用 | 超大节点池自动截断逐节点 `nodeSlots` 防 etcd 膨胀，同时保留精确的空闲卡数分桶统计 |
| `manager.sharding.enabled` / `shardID` / `shardCount` | `false` / `0` / `1` | 可选的水平分片开关：启用后向 Manager 传入 `--shard-id` / `--shard-count`，租户级控制器按 `namespace` 哈希分片，单副本语义不变（`shardCount=1` 时零侵入） |
| `controllers.storage` | `true` | 启用 `NamespaceStorage` 控制器（PVC/共享数据集投影）；关闭后自动裁剪对应 RBAC 与 CRD 控制器 |

## Kubernetes Events

各控制器通过 `EventRecorder`（`""` 与 `events.k8s.io` `events` 权限）向对应 CR 写入关键生命周期事件，方便直接通过 `kubectl describe` 或事件聚合系统审计：

- `Workspace` / `NamespaceQueue`：队列投影、暂停/恢复（`Hold` / `HoldAndDrain`）、到期自动暂停（`Expired`）、子 CR 冲突（`ChildConflict`）与共享资源同步异常。
- `ResourcePool` / Cohort：节点容量变化、热备不足降级（`Degraded`）与保底超卖（`Oversubscribed`）。
- `NamespaceAccess` / `NamespaceRegistry`：主体过期撤销（`Expired`）、UID 轮换吊销、Harbor 项目冲突与 robot 轮换成功/失败。

```bash
kubectl describe ws team-llm
kubectl get events --field-selector involvedObject.kind=Workspace --sort-by='.lastTimestamp'
```

## 常用检查命令

```bash
kubectl ws doctor                           # 集群只读健康诊断（Manager/CRD/API/平台配置/Cohort/WS/RP）
kubectl ws doctor team-llm                  # 单个 Workspace 诊断（NS/治理标签/子 CR/队列/Harbor 拉取凭据）
kubectl ws capacity                         # 集群各 ResourcePool 与硬件族 GPU 容量汇总
kubectl ws status                           # 汇总列出全部 Workspace 阶段、队列、GPU、Harbor 与到期状态
kubectl ws status team-llm                  # 查看单个 Workspace 详细状态与 Conditions
kubectl ws simulate --workspace team-llm --gpu-model 5090 --guaranteed 16
                                            # 只读 What-If：快照 ResourcePool 与 NamespaceQueue，对比调整保底前后的
                                            # Schedulable/Reserved/HotSpare/SellableGuarantee/Shortfall 与 Cohort 阶段（零写入）
kubectl ws dry-run -f job.yaml -n team-llm  # 以 Server-Side DryRun 走完准入（Webhook + VAP），打印注入字段 diff
                                            # （queue-name、InstanceType 资源、runtimeClassName、max-exec-time、RDMA）
                                            # 或 VAP/Webhook 拒绝原因与修复建议（零持久化）
kubectl ws audit                            # 导出集群级合规台账：隔离模式、PSA、保底/Spot 配额、到期、
                                            # NamespaceAccess 主体与 TTL、Harbor robot 到期与异常 Conditions（table/json/csv）
kubectl -n workspace-system get deploy,pod
kubectl get crd | grep workspace.scclabs.dev
kubectl get it,rp,ws
kubectl get nsnet,nsquota,nsqueue,nsacc
kubectl get nsreg,nsobs -A
kubectl get priorityclass | grep kp-
kubectl get topologies.kueue.x-k8s.io,resourceflavors.kueue.x-k8s.io,cohorts.kueue.x-k8s.io
kubectl get clusterqueue,localqueue -A
kubectl get ws team-llm -o jsonpath='{.status}' | jq .
kubectl get rp elastic-5090-rdma -o yaml
kubectl get nodes -o custom-columns=\
NAME:.metadata.name,\
GPU:.metadata.labels.workspace\\.scclabs\\.dev/gpu-model,\
RDMA:.metadata.labels.workspace\\.scclabs\\.dev/rdma,\
AUTOPOOL:.metadata.labels.workspace\\.scclabs\\.dev/auto-pool
```

## 升级说明

- **`v0.25.0`**：Chart `version`/`appVersion` 同步为 `0.25.0`。
  - `admissionPolicy.legacyWorkspaceLabelBinding` 默认值改为 `false`：默认安装只渲染一套新标签（`workspace.scclabs.dev/security-policy`）VAP Binding，集群 VAP Binding 数量与每次 API Server 准入的 CEL 求值开销直接减半；仍依赖 0.20.x 过渡绑定的存量集群可显式设置 `admissionPolicy.legacyWorkspaceLabelBinding=true`。
  - 新增 `manager.sharding.{enabled,shardID,shardCount}`（默认关闭，`shardCount=1` 保持单副本语义），启用后向 Manager 传入 `--shard-id` / `--shard-count`；`--shard-id` 必须满足 `0 <= shardID < shardCount`，否则渲染失败。
  - `adopt-scope-policy` 新增 Tier 1 越权保护：禁止非集群管理员设置或修改 `Workspace.spec.billing`（预算熔断）、将 `spec.deletionProtection` 由 `true` 改为 `false`/移除（防删锁）、以及变更 `spec.templateRef`（模板预设）。
  - `httproute-policy` 对 `platform.config.gateway.name`/`namespace` 与 `platform.config.ingress.domain` 执行严格 CEL 净化（拒绝空串、单/双引号、反斜杠、控制字符与空白），渲染期即拒绝注入型配置。
  - 新增 `workspace_compute_gpu_seconds_total`、`workspace_budget_utilization_ratio`、`workspace_expired`、`workspace_idle_reaper_actions_total`、`workspace_registry_robot_expiry_seconds`、`workspace_resourcepool_unhealthy_nodes` 指标与 3 条告警（共 10 条）。
  - 新增 `hack/verify-consistency.sh` / `make verify-consistency` 门禁：校验 CRD 清单一致性、Chart 版本一致性、全部 `workspace_*` 指标文档覆盖与禁用 `sort` 导入。
- **外部与兄弟项目按需解耦（`integrations.*`）**：默认安装下全部 9 个 `integrations.*` 开关均为 `false`（不再硬编码 `devbox`、`overlayNRI`、`juicefsMask`、`metricsTenant`、`kubeflow`、`ray`、`jobset`、`lws`、`agents` 与 `kubeport-system`）。依赖这些外部算子或兄弟项目的集群在升级时请按需开启对应 `integrations.<name>.enabled=true`。
- **向后兼容与 `--reuse-values` 安全**：
  - `admissionPolicy.devboxHardeningActions` 已更名为 `admissionPolicy.hardeningPolicyActions`，保留旧键兼容回退；
  - `harbor.insecure` 已更名为 `harbor.allowInsecureHTTP`，保留旧键兼容回退；
  - 新增嵌套配置键（`integrations.*`、`manager.*`、`admissionPolicy.*`、`prometheus.rules`、`platform`）均已做空值保护，支持 `helm upgrade --reuse-values` 平滑升级。
- **平台范围 VAP 按 Release 命名**：`platform-rb-scope-policy`、`adopt-scope-policy` 与 `modular-scope-policy` 现统一通过 `workspace.resourceName` 生成名称；若旧版通过非 `workspace` Release 名升级，Helm 会自动清理旧固定名称对象并创建按 Release 命名的新对象。
- **CRD 与 RBAC 变更**：先更新 CRD（`charts/workspace/templates/crd/` 或 `make install`），再执行 `helm upgrade`。`workspace-external-runner` 与 `workspace-catalog-viewer` 现采用 `aggregationRule` 聚合架构；`workspace-platform-client` 对 `instancetypes`/`resourcepools` 收敛为只读；`manager-role` 仅在开启对应 `integrations.*` 或配置 `storage.csiConfigMasks` 时授予第三方 CRD / PVC / `metricstenants` 权限。
- **Harbor Robot 过期指标变更**：指标名更新为时间戳 `workspace_registry_robot_expiry_timestamp_seconds`，内置 `PrometheusRule` 告警已同步切换为 `(workspace_registry_robot_expiry_timestamp_seconds - time()) < <robotExpiryWarningSeconds>`；如集群存在自定义 Grafana 面板或告警，请同步更新 PromQL。
- **共享 Secret 强制标签**：通过 `platform.config.sharedResources.secrets` 镜像的所有源 Secret 均须携带 `workspace.scclabs.dev/shareable: "true"` 标签，升级前请为既有源 Secret 补齐该标签。

## 常见问题排查

| 现象 | 检查 |
| --- | --- |
| `Ready=False (NamespaceConflict)` | 目标 Namespace 已存在且 `workspace.scclabs.dev/name` 不是该 Workspace；如需无损纳管存量 NS，创建时需由集群管理员设置 `spec.adoptExistingNamespace: true` |
| `Ready=False (ReservedNamespace)` | `Workspace` 或 6 个模块化 `Namespace*` CR 指向了 `default`、`kube-*`、`*-build` 或平台/身份/`network.reservedNamespaces` 保留 Namespace |
| `Ready=False (AccessNotEnabled)` | `NamespaceAccess` 目标存量 NS 缺少 `workspace.scclabs.dev/access-enabled=true` 标签 |
| `Ready=False (ManagedByWorkspace)` | 目标 NS 已由 `Workspace` 全量托管，与独立 `NamespaceNetwork` / `NamespaceQuota` / `NamespaceQueue` / `NamespaceRegistry`（以及配置了 `Workspace.spec.access` 时的 `NamespaceAccess`）互斥 |
| `Ready=False (ChildConflict)` | `Workspace`（未设 `adoptExistingNamespace=true`）遇到同名独立子 CR，拒绝覆盖 |
| `Expired=True` 且 `Phase=Suspended` | `Workspace.spec.expiresAt` 已到期触发自动暂停；延长或清空 `spec.expiresAt` 后恢复 |
| `NamespaceAccess` 某主体 `state=Expired` | 该主体的 `expiresAt` 已到期，RoleBinding 已自动撤销；更新或清除 `expiresAt` 即可重新激活 |
| `NamespaceAccess` 或 `Workspace.spec.access` 报错禁止 `system:*` / `kubeadm:*` | 租户授权禁止绑定内置系统或 `kubeadm:*` 主体 |
| Tier 1 无法修改 `InstanceType` / `ResourcePool` 或删除平台 `RoleBinding` | 硬件目录写入仅限 Tier 0 集群管理员；Tier 1 仅能在非 `-build` 租户 NS 内管理 Tier 1 自建的 RoleBinding |
| `sharedResources.secrets` 同步被拒（`SharedResourceBlocked`） | 确认源 Secret 已打标 `workspace.scclabs.dev/shareable=true` 且不在 `security.blockedSharedSecretNames` 或敏感类型黑名单中 |
| `ConfigMap` / `Secret` 创建或更新被 `config-env-policy` 拒绝 | 租户 ConfigMap/Secret 禁止包含 `NVIDIA_VISIBLE_DEVICES` 或 `NVIDIA_MOUNT_DEVICES` 键 |
| Pod / 工作负载被 `tenant-policy` 或 `job-helper-policy` 拒绝 | 检查是否设置了 `gateway.scclabs.dev/*`、`security.workspace.scclabs.dev/*`、尝试修改受保护 `trusted-workload`/`helper` 对象的 `spec`/`spec.template`，或调用方 SA 所在命名空间未列入 `admissionPolicy.trustedControllerNamespaces` |
| 第三方 AI CRD（PyTorchJob / RayJob / JobSet / LWS / DevBox）缺少 RBAC 或未被 Webhook 注入 | 确认已在 Helm 中按需开启对应的 `integrations.<name>.enabled=true`（且未使用 `profile=basic`） |
| `Ready=False` 且提示 `resource pool ... does not exist` | `spec.resourcePools` 引用了不存在的池 |
| `QueuesProjected=False (KueueNotInstalled` / `Disabled)` | 集群缺少 Kueue `v1beta2`，或关闭了 Kueue / ResourcePool（如 `profile=basic` 或 `--enable-kueue=false`） |
| `NetworkIsolationReady` 为 `DegradedNoCilium` | 配置了 `egressAllowDomains` 但集群未安装 Cilium CRD |
| Pod / 工作负载 / DevBox 被 `image-policy` 拒绝 | 镜像未命中 `allowedRegistries` 前缀，或开启 `forbidLatestTag=true` 时使用了 `:latest`/无 tag/非 64 位小写 hex `@sha256:` 摘要（开启 DevBox 集成时 `devbox-image-policy` 同时拒绝空 `spec.image`） |
| MIG Pod 被 `tenant-policy` 拒绝 | 未开启 `webhook.enabled=true` + `gpu.allowMIGInstanceTypes: true`、目标 Namespace 缺少 `workspace.scclabs.dev/webhook-mutate=true`（或 `workspace.scclabs.dev/name`），或租户直接手写 `nvidia.com/mig-*` 而未通过管理员预置的 MIG `InstanceType` |
| 非 NVIDIA GPU Pod 申请 `runtimeClassName: nvidia` 被拒 | `runtimeClassName: nvidia` 严格绑定 NVIDIA（`nvidia.com/gpu` 或获印章的 `nvidia.com/mig-*`）；AMD/昇腾等非 NVIDIA 负载应保持默认空 `runtimeClassName` |
| Pod 被 Webhook 拒绝 | `InstanceType` 不存在，或在非 RDMA 规格上声明 `rdma=true`，或 `kueue.x-k8s.io/max-exec-time-seconds` 超出目标队列上限/非法，或违反 `Optional` 护栏 |
| `RegistryConflict` / `Conflict` | Harbor 同名项目归属其他 Workspace/集群；由集群管理员按 [部署指南](./deployment.md) 接管或改名 |
| Pod 因 `exec format error` 崩溃 | 镜像架构不对，需 `linux/amd64`（或对应节点架构） |
