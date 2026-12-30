# 观测、运维与排查

## Prometheus 指标

metrics 服务默认 `:8443` HTTPS 并要求鉴权（`--metrics-secure`），启用 `prometheus.enabled=true` 自动创建 `ServiceMonitor`（含独立 Webhook 与三分控制面 `global-controller` Endpoint；支持 cert-manager 注入 CA 或 `prometheus.tlsConfig.caSecretName` 自定义 CA，未提供 CA 时需显式 `prometheus.tlsConfig.insecureSkipVerify: true` 方可跳过 TLS 校验）。默认启用 `manager.metricsCardinality=compact`（`--metrics-cardinality=compact`）；万级租户场景可设为 `summary`（常态健康活跃租户输出 0 条 per-workspace 序列、仅对异常/过期/暂停租户保留点名告警序列，GPU 秒数聚合至集群/队列维）；需要逐风味 Showback 序列时可显式设为 `full`：

| 指标 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `workspace_resourcepool_gpu_total` | Gauge | `pool` | 池内总可分配 GPU 数 |
| `workspace_resourcepool_gpu_allocated` | Gauge | `pool` | 池内已分配 GPU 数 |
| `workspace_resourcepool_gpu_free` | Gauge | `pool` | 池内未请求空闲可调度 GPU 数 |
| `workspace_resourcepool_gpu_reclaimable_spot` | Gauge | `pool` | 池内可回收 Spot GPU 数 |
| `workspace_resourcepool_gpu_hot_spare` | Gauge | `pool` | 池内预留 N+1 热备 GPU 数 |
| `workspace_resourcepool_unhealthy_nodes` | Gauge | `pool` | 被 `ResourcePool.spec.healthCheck` 判定为硬件不健康、已从可调度容量中排除的节点数 |
| `workspace_compute_gpu_seconds_total` | Counter | `workspace`, `family`, `queue_class` | Workspace 按硬件族与队列等级（`Reserved` / `OnDemand` / `Spot`）累计消耗的 GPU 秒数（由 `WorkloadAccountingReconciler` 统计） |
| `workspace_compute_guaranteed_gpus` | Gauge | `workspace`, `family` | Workspace 按硬件族声明的保底 GPU 数 |
| `workspace_expired` | Gauge | `workspace`, `stage` | Workspace 是否进入指定到期阶段（`suspended`：到期暂停；`retention_expired`：保留宽限期已过），`1` / `0`（仅对配置了 `spec.expiresAt` 的 Workspace 输出） |
| `workspace_ready` | Gauge | `workspace` | Workspace 就绪状态（`1` 就绪 / `0` 未就绪） |
| `workspace_registry_ready` | Gauge | `workspace` | Workspace Harbor 镜像仓编排就绪状态（`1` 就绪 / `0` 未就绪；仅对启用 `spec.registry` 的 Workspace 输出） |
| `workspace_cohort_invariant_held` | Gauge | 无 | 共享 Cohort 容量不变量是否满足（`1` 正常 / `0` 超卖违约） |
| `workspace_cohort_phase` | Gauge | `phase` | 共享 Cohort 当前阶段指标（`Ready` / `Degraded` / `Oversubscribed`） |
| `workspace_cohort_flavor_schedulable_gpus` | Gauge | `flavor` | Cohort 内按硬件 Flavor 统计的可调度 GPU 数 |
| `workspace_cohort_flavor_reserved_gpus` | Gauge | `flavor` | Cohort 内按硬件 Flavor 统计的租户保底 GPU 总和 |
| `workspace_cohort_flavor_hot_spare_gpus` | Gauge | `flavor` | Cohort 内按硬件 Flavor 统计的 N+1 热备 GPU 数 |
| `workspace_cohort_flavor_sellable_guarantee_gpus` | Gauge | `flavor` | Cohort 内按硬件 Flavor 统计的剩余可售保底 GPU 数 |
| `workspace_cohort_flavor_shortfall_gpus` | Gauge | `flavor` | Cohort 内按硬件 Flavor 统计的保底缺口 GPU 数 |
| `workspace_queue_allocated_gpus` | Gauge | `namespace`, `family`, `queue_class` | 各 Workspace 按硬件族与队列等级（`Reserved`/`OnDemand`/`Spot`）统计的活跃 GPU 占用（Showback） |
| `workspace_queue_ready` | Gauge | `namespace` | Workspace 队列阶段就绪状态（`1` / `0`） |
| `workspace_queue_suspended` | Gauge | `namespace` | Workspace 队列暂停状态（`1` 暂停 / `0` 活跃） |
| `workspace_webhook_admissions_total` | Counter | `webhook`, `result`, `reason` | 准入 Webhook 决策累计计数（按 webhook、结果与原因分类） |
| `workspace_platform_config_valid` | Gauge | 无 | `workspace-platform` ConfigMap 是否解析合法（`1` 正常 / `0` 解析失败已回退至最近有效配置 LKG） |

## 内置 `PrometheusRule` 告警

启用 `prometheus.rules.enabled=true`（需安装 Prometheus Operator `monitoring.coreos.com/v1` CRD）会渲染 `<fullname>-alerts` `PrometheusRule`，包含以下内置告警：

| 告警名 | 表达式 | 持续时长 | 级别 | 说明 |
| --- | --- | --- | --- | --- |
| `WorkspaceCohortOversubscribed` | `workspace_cohort_invariant_held == 0` | `5m` | `critical` | 根 Cohort 可调度 GPU 低于租户保底总和 |
| `WorkspaceCohortDegraded` | `workspace_cohort_phase{phase="Degraded"} == 1` | `10m` | `warning` | 根 Cohort 可调度 GPU 低于保底 + N+1 热备 |
| `WorkspaceNotReady` | `workspace_ready == 0` | `15m` | `warning` | 某 `Workspace` 持续未就绪 |
| `WorkspaceWebhookDenialSpike` | `sum by (webhook, reason) (rate(workspace_webhook_admissions_total{result="denied"}[5m])) > 1` | `5m` | `warning` | 准入 Webhook 拒绝速率持续超过 1 req/s |
| `WorkspaceExpiredRetentionElapsed` | `workspace_expired{stage="retention_expired"} == 1` | `15m` | `warning` | Workspace 已过到期后的保留宽限期（`spec.lifecycle.gracePeriodAfterExpiry`），数据可安排复核或清理 |
| `WorkspaceResourcePoolUnhealthyNodes` | `workspace_resourcepool_unhealthy_nodes > 0` | `10m` | `warning` | ResourcePool 内存在硬件不健康节点，已从可调度容量中排除 |
| `WorkspaceRegistryNotReady` | `workspace_registry_ready == 0` | `15m` | `warning` | 某启用 Harbor 镜像仓的 `Workspace` 持续未就绪 |

## 大规模集群性能与运行时调优

Chart 默认配置已面向万级 Workspace / 千节点规模完成调优：

| 配置项 | 默认值 | 作用 |
| --- | --- | --- |
| `manager.kubeAPIQPS` / `kubeAPIBurst` | `100` / `200` | 提升高并发协调与批量更新时的 API Server 吞吐（Webhook 与 Controller 客户端限流隔离） |
| `manager.maxConcurrentReconciles` | `8` | 提高租户控制器的并发处理能力 |
| `manager.enableHTTP2` | `true` | Webhook 与 Metrics 端点启用 HTTP/2 多路复用，降低高并发准入延迟 |
| `manager.zapDevelopment` | `false` | 生产环境使用低开销结构化 JSON 日志 |
| `manager.gomemlimit` / `resources` | `"440MiB"` / `100m..1000m`, `128Mi..512Mi` | 配合 `512Mi` 内存上限与缓存结构体裁剪（含轻量 `Workload` 与 `PartialObjectMetadata` 投影），防止高峰期 OOMKill |
| `manager.metricsCardinality` | `compact`（支持 `compact` / `summary` / `full`） | 默认采用紧凑指标基数避免大规模集群 Prometheus 时序爆炸；万级租户可选 `summary` |
| `manager.omitNodeSlotsInStatus` | `false` | 万节点集群设为 `true` 可完全省略 `ResourcePool.status.nodeSlots` 减小 etcd 对象 |
| Webhook CEL `matchConditions` | 安全 `not-deleting`（仅放行纯 Finalizer 清理无变更 UPDATE）+ `skip-noop-update` | 在 API Server 侧过滤无变化更新的同时彻底杜绝删除中对象篡改绕过（`pods/ephemeralcontainers` 与 `pods/resize` 永不跳过） |
| `ResourcePool.status.freeGPUBuckets` / `nodeSlotsTruncated` | 自动启用 | 超大节点池自动截断逐节点 `nodeSlots` 防 etcd 膨胀，同时保留精确的空闲卡数分桶统计 |
| `manager.sharding.enabled` / `topology.splitControlPlane.enabled` | `false` / `false`（最大 `64` 分片） | 原生 `Parallel` `StatefulSet` 水平分片；支持三分控制面拓扑（`--mode=global` HA Deployment + `--mode=workspace-shard` 无选主分片 + `--mode=webhook` 独立只读 Webhook），服务端按 `workspace.scclabs.dev/shard` 1/S 全量切分 Informer 缓存并通过 `ShardRebalancer` 启动期自动修复重分片标签 |
| `webhook.deployment.dedicated` / `webhook.hpa.*` | `false` / `min 2 .. max 16` | 独立无状态 Webhook Deployment（`--mode=webhook`，专属只读 SA + 专用 Metrics Service/ServiceMonitor/NetworkPolicy + 1000 QPS）+ HPA 弹性扩缩容 |

## Kubernetes Events

各控制器通过 `EventRecorder`（`""` 与 `events.k8s.io` `events` 权限）向对应 CR 写入关键生命周期事件，方便直接通过 `kubectl describe` 或事件聚合系统审计：

- `Workspace`：模板物化、队列投影、暂停/恢复（`Hold` / `HoldAndDrain`）、到期自动暂停（`Expired`）与共享资源同步异常。
- `ResourcePool` / Cohort：节点容量变化、热备不足降级（`Degraded`）与保底超卖（`Oversubscribed`）。

```bash
kubectl describe ws team-llm
kubectl get events --field-selector involvedObject.kind=Workspace --sort-by='.lastTimestamp'
```

## 常用检查命令

```bash
kubectl ws doctor                           # 集群只读按需能力感知健康诊断（Manager/CRD/API/平台配置/Cohort/WS/RP）
kubectl ws doctor team-llm                  # 单个 Workspace 诊断（NS/治理标签/配额与网络投影/队列）
kubectl ws capacity                         # 集群各 ResourcePool 与硬件族 GPU 容量汇总
kubectl ws status                           # 汇总列出全部 Workspace 阶段、队列、GPU 与到期状态
kubectl ws status team-llm                  # 查看单个 Workspace 详细状态与 Conditions
kubectl ws simulate --workspace team-llm --gpu-model 5090 --guaranteed 16
                                            # 只读 What-If：快照 ResourcePool 与 Workspace 队列，对比调整保底前后的
                                            # Schedulable/Reserved/HotSpare/SellableGuarantee/Shortfall 与 Cohort 阶段（零写入）
kubectl ws dry-run -f job.yaml -n team-llm  # 以 Server-Side DryRun 走完准入（Webhook + VAP），打印归一化注入 diff
                                            # （queue-name、InstanceType 资源、runtimeClassName、max-exec-time、RDMA）
                                            # 或 VAP/Webhook 拒绝原因与修复建议（零持久化）
kubectl ws audit                            # 导出集群级合规台账：隔离模式、PSA、保底/Spot 配额、到期、
                                            # 托管 Tier 2 主体与 TTL 及异常 Conditions（table/json/yaml/csv）
kubectl -n workspace-system get deploy,sts,pod
kubectl get crd | grep workspace.scclabs.dev
kubectl get it,rp,ws,wst
kubectl get priorityclass | grep ws-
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

- **暂停账户即刻吊销凭据，且签发默认寿命降为 8h**：`kubectl-ws access suspend` 与 `platform suspend` 过去只移除 RBAC 绑定（账户自身请求 403，但已签发的 bearer token 仍能通过认证直达自身 TTL 上限 30d）。现在两条命令在移除绑定之后还会删除并重建 ServiceAccount（轮换 UID），`TokenRequest` 签发的 JWT 携带签发时的 SA UID，UID 不匹配即认证失败，因此**暂停前签出的每一枚 token 在下一次请求时就被拒**。**升级影响**：`suspend` 不再是可逆的暂停，而是不可逆的**凭据**操作——`resume` 只恢复 RBAC 绑定，暂停期间被吊销的旧令牌不会复活，被暂停者必须重新签发 `kubectl ws access kubeconfig` / `platform kubeconfig`；事故中把长寿命 token 停下来的工作负载不会因为 `resume` 而自行恢复。轮换失败时命令以非零退出码结束并明确说明「账户已暂停、绑定已移除，但旧令牌可能仍可认证」及重试方式（`access revoke` / `platform revoke`）。同时签发默认寿命由 24h 降为 8h（`DefaultTokenDuration`；单次上限仍为 30d，显式 `--duration` 仍可覆盖）：持续使用同一个 kubeconfig 超过 8 小时而不重新签发的脚本会开始返回 401，请显式指定 `--duration` 或改走 `access exec`。到期触发的**冻结**（`access-frozen`）语义不变，仍不轮换、可通过延长 `spec.expiresAt` 恢复。
- **签发 kubeconfig 需显式目标，且不再继承源 kubeconfig 的 `insecure-skip-tls-verify`**：`kubectl-ws platform create/kubeconfig`、`access create/kubeconfig` 过去在未给 `--output/-o` 时默认把 kubeconfig（含 bearer token）打印到标准输出，现已改为必须显式二选一——`-o <path>`（同目录 `0600` 临时文件原子替换，行为不变）或 `--stdout`（打印并在 stderr 告警），两者都未给、两者同时给出、或 `-o` 指向不可写路径/已有目录，都在任何写入、打印、创建账户或签发 token 之前就拒绝（非零退出码）。**升级影响**：脚本里依赖隐式 stdout 的用法（如 `kubectl ws access kubeconfig alice -w team-llm | kubectl --kubeconfig=/dev/stdin ...`）需补 `--stdout`，交互使用建议改 `-o`；`access exec` 不受影响（它写入退出即删除的 `0700/0600` 临时 kubeconfig，不向标准输出打印）。另外，源 `--kubeconfig` 声明 `insecure-skip-tls-verify: true` 时签发会被拒绝（错误里给出两条出路：换成带集群 CA 的 kubeconfig，或用显式 `--insecure-skip-tls-verify`，后者会把该字段写进产物并在 stderr 告警）；源带 CA 数据（默认）与“无 CA 但不关闭校验”（公信 CA 托管集群）均不受影响。
- **纳管命名空间不再免除安全准入（升级即批量收紧）**：`adoptExistingNamespace: true` 过去同时关掉三层准入——不投影 `workspace.scclabs.dev/security-policy=enforce`（租户零信任 VAP 族按该 `namespaceSelector` 绑定）、通常不投影 `webhook-mutate=true`、且从不投影 PSA 标签。现已统一按 `spec.enforceSecurityPolicy` 走，其缺省值对纳管与托管 Namespace 一律为 `true`；PSA 三层只补齐 Namespace 自身未声明的键（平台 `podSecurity` 默认 `enforce`/`audit`/`warn` 均为 `baseline`），已声明的键不改写，因此纳管后 `enforce` 必然存在。**投影标签在下一次完整 reconcile 时校正**（升级重启控制器即触发，无需改动任何 spec），因此存量纳管 `Workspace` 在升级后首次 reconcile 即被收紧：无法满足租户准入的棕地工作负载（特权 Pod、`hostPath`/`hostNetwork`、未声明实例规格却用原生 `resources` 等）可能在下一次滚动/重启时返回 403。升级前建议先 `kubectl ws audit` 找出纳管 `Workspace`，对暂时无法达标者由集群管理员显式写 `spec.enforceSecurityPolicy: false`（`adopt-scope-policy` VAP 拒绝 Tier 1 平台管理员设置；同时停止投影 PSA 三层——命名空间自带的级别保留，仅由控制器投影过的键则回到集群默认级别）。
- **交互式 Pod 访问默认关闭**：`rbac.allowMemberPodExec` 默认由 `true` 改为 `false`，`project-member-edit` 不再授予 `pods/exec`/`attach`/`portforward`；`rbac.allowRunnerPodExec` 缺省继承前者，因此 Tier 2 默认 `--role runner` kubeconfig 的交互式访问同步关闭（未写或写 `null` 均按关闭处理，不再 fail-open）。升级后 `kubectl exec`/`attach`/`portforward` 会返回 403；需要该能力的集群须显式 `--set rbac.allowMemberPodExec=true`（成员）与/或 `--set rbac.allowRunnerPodExec=true`（Tier 2 runner）。若确认使用，请勿在共享多租户命名空间开启——该权限可进入命名空间内任一 Pod。`rbac.externalAccessRoles.allowSecrets` 仍为 `false` 独立管控。
- **核心零外部耦合与内部预设文件**：默认安装已彻底剥离所有兄弟项目与第三方 CNI 硬编码（`protectedManagedBy: ["workspace"]`、`reservedSecretNames: []`、`exemptNamespaceSuffixes: []`、无 `spiderpool` SA）。使用完整 SCCLabs 生态栈的集群请在 `helm upgrade` 时追加 `-f charts/workspace/presets/scclabs-ecosystem-values.yaml`。
- **最小权限 RBAC 收窄**：
  - `sync.secrets.enabled` 默认在未配置 `platform.config.sharedResources.secrets` 且 `registry.enabled=false` 时为 `false`，不再向控制器授予集群级 `secrets` 写权限（源 Secret 读取收敛至 release 命名空间局部 `Role`；开启 `registry.enabled=true` 时亦会开启集群级 `secrets` 写权限以维护租户拉取密钥）；
  - `ServiceMonitor` 在 `metrics.secure=true` 且未启用 `certManager.enabled` 与 `prometheus.tlsConfig.caSecretName` 时，不再静默启用 `insecureSkipVerify: true` 发送 Prometheus SA BearerToken；请开启 `certManager.enabled=true`、配置 `metrics.tlsSecretName` + `prometheus.tlsConfig.caSecretName`，或显式设置 `prometheus.tlsConfig.insecureSkipVerify=true`；
  - `leader-election-role` 已移除多余的 `configmaps` 权限；
  - `metrics-server-cert` Secret 现统一加前缀 `<fullname>-metrics-server-cert` 且 `ServiceMonitor` 已移除服务端私钥挂载；
  - `workspace-external-runner` 的 `pods/exec`/`attach`/`portforward` 默认关闭（受 `rbac.allowRunnerPodExec` 控制，缺省继承 `rbac.allowMemberPodExec`）；交互式访问需逐集群显式开启。
- **默认指标基数切换为 `compact`**：核心告警与大盘聚合指标 100% 保持兼容；需要逐风味 Showback 序列时设置 `--set manager.metricsCardinality=full`。
- **静态 `PriorityClass` 与 `WorkspaceTemplate` 物化**：`ws-serving`/`ws-interactive`/`ws-batch`/`ws-spot` 现由 Helm 静态渲染（`priorityClasses.enabled=true`）；其中 `ws-spot` 的 `value` 调整为非负 `0`（`preemptionPolicy: Never`）以兼容 JobSet/TrainJob Pod 标签 `jobset.sigs.k8s.io/priority`（Kueue 队列级 `WorkloadPriorityClass/ws-spot` 保持 `-1000` 不变）。因 Kubernetes `PriorityClass.value` 不可变，从旧版 `value: -1000` 升级前需先执行 `kubectl delete priorityclass ws-spot`（不影响存量运行中 Pod），再执行 `helm upgrade`（`kubectl ws doctor` 会自动检测负值并提示）；`WorkspaceTemplate` 改为创建期物化进 `Workspace.spec`，存量带 `templateRef` 的 `Workspace` 升级后自动无感补写物化。
- **Tier 1 RoleBinding 标签与防删锁加固**：`platform-rb-scope-policy` 统一要求 Tier 1 管理的 `RoleBinding` 携带 `workspace.scclabs.dev/granted-by-tier: platform` 且主体范围对称收敛为 `accountsNamespace`；`workspace-deletion-guard` 移除 GC 豁免且 `adopt-scope-policy` 禁止 Tier 1 设置或修改 `Workspace.metadata.ownerReferences`。
- **`v0.30` 清理已废弃参数**：已移除 `integrations.training.enabled`、`registry.harbor.adoptLegacySecret`、`rbac.platformClient.accountsNamespace`、`admissionPolicy.legacyWorkspaceLabelBinding`、`platform.config.defaultHotSpareNodes`（顶层）与 `platform.config.network.sandboxNamespace`；所有受管命名空间均直接按 `workspace.scclabs.dev/security-policy=enforce` 与 `workspace.scclabs.dev/webhook-mutate=true` 绑定 VAP 与 Webhook。
- **CRD 与 RBAC 变更**：先更新 CRD（`charts/workspace/templates/crd/` 或 `make install`），再执行 `helm upgrade`。`integration-roles.yaml` 中的集成 ClusterRole 名称现统一通过 `workspace.resourceName` 生成以支持多 Release 并存。
- **共享 Secret 强制标签**：通过 `platform.config.sharedResources.secrets` 镜像的所有源 Secret 均须携带 `workspace.scclabs.dev/shareable: "true"` 标签。

## 常见问题排查

| 现象 | 检查 |
| --- | --- |
| `workspace_platform_config_valid == 0` | `workspace-platform` ConfigMap YAML 存在语法或校验错误，控制器已自动回退 LKG；检查 Manager 日志并运行 `kubectl ws doctor` |
| `Ready=False (NamespaceConflict)` | 目标 Namespace 已存在且 `workspace.scclabs.dev/name` 不是该 Workspace；如需无损纳管存量 NS，创建时需由集群管理员设置 `spec.adoptExistingNamespace: true` |
| `Ready=False (ReservedNamespace)` | `Workspace` 指向了 `default`、`kube-*` 或平台/身份/`network.reservedNamespaces` 保留 Namespace |
| `Expired=True` 且 `Phase=Suspended` | `Workspace.spec.expiresAt` 已到期触发自动暂停；延长或清空 `spec.expiresAt` 后自动恢复队列与冻结的 RoleBinding |
| Tier 1 无法修改 `InstanceType` / `ResourcePool` 或删除平台 `RoleBinding` | 硬件目录写入仅限 Tier 0 集群管理员；Tier 1 仅能在受管租户 NS 内管理携带 `workspace.scclabs.dev/granted-by-tier=platform` 的 RoleBinding |
| `sharedResources.secrets` 同步被拒（`SharedResourceBlocked`） | 确认源 Secret 已打标 `workspace.scclabs.dev/shareable=true`、不在 `security.blockedSharedSecretNames` 黑名单中，且已开启 `sync.secrets.enabled=true`（配置了 `sharedResources.secrets` 时自动开启） |
| `ConfigMap` / `Secret` 创建或更新被 `config-env-policy` 拒绝 | 租户 ConfigMap/Secret 禁止包含 NVIDIA/AMD/昇腾加速卡设备可见性环境变量键（`NVIDIA_VISIBLE_DEVICES`、`NVIDIA_MOUNT_DEVICES`、`ROCR_VISIBLE_DEVICES`、`HIP_VISIBLE_DEVICES`、`GPU_DEVICE_ORDINAL`、`ASCEND_RT_VISIBLE_DEVICES`、`ASCEND_VISIBLE_DEVICES`） |
| Pod 因挂载/引用保留或证书 Secret 被 `tenant-policy` 拒绝 | 租户 Pod 禁止在 `volumes`/`projected`/`env`/`envFrom` 中引用 `reservedSecretNames`（托管拉取 Secret 可通过 `imagePullSecrets` 使用），且禁止在全部位置（含 `imagePullSecrets`）引用 `workspace-platform`、`reservedSecretPrefixes`、Harbor 管理员 Secret 或 `*-{webhook-server-cert,metrics-server-cert,hostkey,credentials,registry}` |
| Pod / 工作负载被 `tenant-policy` 或 `job-helper-policy` 拒绝 | 检查是否设置了受保护平台前缀（`security.workspace.scclabs.dev/*`、`gateway.scclabs.dev/*` 等）、尝试修改受保护 `trusted-workload`/`helper` 对象的 `spec`/模板、在 `ephemeralContainers` 声明 `hostPort`，或调用方 SA 所在命名空间未列入 `admissionPolicy.trustedControllerNamespaces` |
| 第三方 AI CRD（PyTorchJob / RayJob / JobSet / LWS / DevBox）缺少 RBAC 或未被 Webhook 注入 | 确认已在 Helm 中按需开启对应的 `integrations.<name>.enabled=true` |
| `Ready=False` 且提示 `resource pool ... does not exist` | `spec.resourcePools` 引用了不存在的池 |
| `QueuesProjected=True (KueueNotInstalled` / `Disabled)` | 集群缺少 Kueue `v1beta2`，或关闭了 Kueue（如 `kueue.enabled=false` 或 `--enable-kueue=false`），队列投影已自动跳过 |
| `NetworkIsolationReady` 为 `DegradedNoCilium` | 配置了 `egressAllowDomains` 但集群未安装 Cilium CRD |
| Pod / 工作负载 / DevBox 被 `image-policy` 拒绝 | 该策略默认开启：先看镜像是否使用了 `:latest`/无 tag/空仓库名 `:v1`/非 64 位小写 hex `@sha256:` 摘要（`admissionPolicy.imagePolicy.forbidLatestTag` 默认 `true`），再看是否未命中已配置的 `allowedRegistries` 前缀（无尾斜杠主机名严格要求 `/` 边界，禁止端口拼接绕过）；灰度期可设 `actions={Warn,Audit}` 只告警，`enabled=false` 可整体关闭，`kubectl-ws doctor` 会报告当前集群的镜像策略姿态（区分“binding 含 `Deny` 即真正拒绝”“binding 仅告警”“策略缺少 binding”三类，只有第一类判 PASS） |
| 升级后租户 Pod 突然被 `image-policy` 拒绝 | `admissionPolicy.imagePolicy.enabled` 默认已由 `false` 翻转为 `true`（标签规范默认生效）；按需将租户镜像固定到明确 tag 或 `@sha256:` 摘要、用 `allowedRegistries` 补仓库白名单，或以 `actions={Warn,Audit}` 灰度、`enabled=false` 回退 |
| MIG Pod 被 `tenant-policy` 拒绝 | 未开启 `webhook.enabled=true` + `gpu.allowMIGInstanceTypes: true`、目标 Namespace 缺少 `workspace.scclabs.dev/webhook-mutate=true`，或租户直接手写 `nvidia.com/mig-*` 而未通过管理员预置的 MIG `InstanceType` |
| 非 NVIDIA GPU Pod 申请 `runtimeClassName: nvidia` 被拒 | `runtimeClassName: nvidia` 严格绑定 NVIDIA（`nvidia.com/gpu` 或获印章的 `nvidia.com/mig-*`）；AMD/昇腾等非 NVIDIA 负载应保持默认空 `runtimeClassName` |
| Pod 被 Webhook 拒绝 | `InstanceType` 不存在，或在非 RDMA 规格/单副本（含 `*/scale` 缩容）上声明 `rdma=true`，或 `kueue.x-k8s.io/max-exec-time-seconds` 超出目标队列上限/非法，或违反 `Optional` 护栏 |
| Pod 因 `exec format error` 崩溃 | 镜像架构不对，需 `linux/amd64`（或对应节点架构） |
