# 观测、运维与排查

## Prometheus 指标

metrics 服务默认 `:8443` HTTPS 并要求鉴权（`--metrics-secure`），启用 `prometheus.enabled=true` 自动创建 `ServiceMonitor`：

| 指标 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `workspace_resourcepool_gpu_total` | Gauge | `pool` | 池内总可分配 GPU 数 |
| `workspace_resourcepool_gpu_allocated` | Gauge | `pool` | 池内已分配 GPU 数 |
| `workspace_resourcepool_gpu_free` | Gauge | `pool` | 池内未请求空闲可调度 GPU 数 |
| `workspace_resourcepool_gpu_reclaimable_spot` | Gauge | `pool` | 池内可回收 Spot GPU 数 |
| `workspace_resourcepool_gpu_hot_spare` | Gauge | `pool` | 池内预留 N+1 热备 GPU 数 |
| `workspace_compute_guaranteed_gpus` | Gauge | `workspace`, `family` | Workspace 按硬件族声明的保底 GPU 数 |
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
| `workspace_registry_robot_expiry_seconds` | Gauge | `namespace`, `secret` | Harbor 托管 robot 凭据距离过期的剩余秒数 |
| `workspace_registry_rotation_failures_total` | Counter | `namespace`, `secret` | Harbor 托管 robot 凭据轮换失败累计次数 |
| `workspace_webhook_admissions_total` | Counter | `webhook`, `result`, `reason` | 准入 Webhook 决策累计计数（按 webhook、结果与原因分类） |
| `workspace_modular_ready` | Gauge | `kind`, `name` | 模块化 `Namespace*` CR 就绪状态（`1` / `0`） |

## 内置 `PrometheusRule` 告警

启用 `prometheus.rules.enabled=true`（需安装 Prometheus Operator `monitoring.coreos.com/v1` CRD）会渲染 `<fullname>-alerts` `PrometheusRule`，包含以下 7 条内置告警：

| 告警名 | 表达式 | 持续时长 | 级别 | 说明 |
| --- | --- | --- | --- | --- |
| `WorkspaceCohortOversubscribed` | `workspace_cohort_invariant_held == 0` | `5m` | `critical` | 根 Cohort 可调度 GPU 低于租户保底总和 |
| `WorkspaceCohortDegraded` | `workspace_cohort_phase{phase="Degraded"} == 1` | `10m` | `warning` | 根 Cohort 可调度 GPU 低于保底 + N+1 热备 |
| `WorkspaceNotReady` | `workspace_ready == 0` | `15m` | `warning` | 某 `Workspace` 持续未就绪 |
| `WorkspaceModularResourceNotReady` | `workspace_modular_ready == 0` | `15m` | `warning` | 某模块化 `Namespace*` CR 持续未就绪 |
| `WorkspaceHarborRobotExpiringSoon` | `workspace_registry_robot_expiry_seconds < <robotExpiryWarningSeconds>` | `15m` | `warning` | Harbor robot 剩余有效期低于阈值（默认 `172800` 秒 / 48h） |
| `WorkspaceHarborRotationFailures` | `increase(workspace_registry_rotation_failures_total[15m]) > 0` | 立即 | `warning` | 15 分钟内出现 Harbor robot 轮换失败 |
| `WorkspaceWebhookDenialSpike` | `rate(workspace_webhook_admissions_total{result="denied"}[5m]) > 1` | `5m` | `warning` | 准入 Webhook 拒绝速率持续超过 1 req/s |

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
kubectl ws doctor
kubectl ws capacity
kubectl ws status team-llm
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

## 升级说明（0.23.0 → 0.24.0）

- **全量向后兼容、零中断升级**：新字段（`fairSharingWeight`、`cohort`、`suspendPolicy`、`maxExecutionTime`、`topologyLevels`/`topologyName`、`namespaceMetadata`、`expiresAt`、`quota.limitRange`、`access`、`egressAllowNamespaces`、`sharedResources`、`gpu`）均可选且保持 0.23.0 默认语义；`admissionPolicy.imagePolicy.enabled` 与 `prometheus.rules.enabled` 默认均为 `false`，不会在升级时意外拦截存量镜像或要求 Prometheus Operator CRD。
- **CRD 与 RBAC 变更**：先更新 CRD（`charts/workspace/templates/crd/` 或 `make install`），再执行 `helm upgrade`。`manager-role` 新增 `events.k8s.io` `events`、`""` `limitranges`（`quota`/`workspace` 模块）、`kueue.x-k8s.io` `topologies`（`resourcePool` + Kueue 开启）与 `namespaceaccesses`（`workspace`/`access` 模块），并在仅启用 `queue` + `webhook.enabled=true` 时补充最小只读 `secrets`/`resourcequotas` `get` 权限，继续保持按模块最小裁剪。
- **按需启用新能力**：
  - 镜像准入白名单：灰度阶段设置 `admissionPolicy.imagePolicy.enabled=true`、`actions={Warn,Audit}`，确认无误后再切回 `[Deny]`。
  - 受控 MIG：需同时启用 `webhook.enabled=true` 与平台配置 `gpu.allowMIGInstanceTypes: true` 并创建 MIG `InstanceType`。
  - 内置告警：确认集群已安装 `PrometheusRule` CRD 后设置 `prometheus.rules.enabled=true`。

<details>
<summary>历史升级说明（0.22.0 → 0.23.0）</summary>

- 移除内置潮汐状态机与 `iaas-spot` 池分层，`ResourceFlavor` 收敛为单层 `<family>`。
- `Workspace` 以 `OwnerReference` 下发 `NamespaceNetwork`、`NamespaceQuota`、`NamespaceQueue` 子 CR，平滑移交现有队列。
- 潮汐集群通过 `compute.ondemandEnabled=false`、`compute.defaultQueue=spot` 实现纯 `spot` 默认队列。

</details>

## 常见问题排查

| 现象 | 检查 |
| --- | --- |
| `Ready=False (NamespaceConflict)` | 目标 Namespace 已存在且 `workspace.scclabs.dev/name` 不是该 Workspace；如需无损纳管存量 NS，创建时需由集群管理员设置 `spec.adoptExistingNamespace: true` |
| `Ready=False (ReservedNamespace)` | 模块化 CRD 指向了 `default`、`kube-*` 或平台/身份保留 Namespace |
| `Ready=False (AccessNotEnabled)` | `NamespaceAccess` 目标存量 NS 缺少 `workspace.scclabs.dev/access-enabled=true` 标签 |
| `Ready=False (ManagedByWorkspace)` | 目标 NS 已由 `Workspace` 全量托管，与独立 `NamespaceNetwork` / `NamespaceQuota` / `NamespaceQueue` / `NamespaceRegistry`（以及配置了 `Workspace.spec.access` 时的 `NamespaceAccess`）互斥 |
| `Ready=False (ChildConflict)` | `Workspace`（未设 `adoptExistingNamespace=true`）遇到同名独立 `NamespaceNetwork`/`NamespaceQuota`/`NamespaceQueue`/`NamespaceAccess` 子 CR，拒绝覆盖 |
| `Expired=True` 且 `Phase=Suspended` | `Workspace.spec.expiresAt` 已到期触发自动暂停；延长或清空 `spec.expiresAt` 后恢复 |
| `NamespaceAccess` 某主体 `state=Expired` | 该主体的 `expiresAt` 已到期，RoleBinding 已自动撤销；更新或清除 `expiresAt` 即可重新激活 |
| `Ready=False` 且提示 `resource pool ... does not exist` | `spec.resourcePools` 引用了不存在的池 |
| `QueuesProjected=False (KueueNotInstalled` / `Disabled)` | 集群缺少 Kueue `v1beta2`，或关闭了 Kueue / ResourcePool（如 `profile=basic` 或 `--enable-kueue=false`） |
| `NetworkIsolationReady` 为 `DegradedNoCilium` | 配置了 `egressAllowDomains` 但集群未安装 Cilium CRD |
| Pod / 工作负载 / DevBox 被 `image-policy` 拒绝 | 镜像未命中 `admissionPolicy.imagePolicy.allowedRegistries` 前缀，或开启 `forbidLatestTag=true` 时使用了 `:latest`/无 tag 且无 `@sha256:` 摘要的镜像（`profile=ai` 下 `DevBox` 由 `devbox-image-policy` 校验 `spec.image`） |
| MIG Pod 被 `tenant-policy` 拒绝 | 未开启 `webhook.enabled=true` + `gpu.allowMIGInstanceTypes: true`、目标 Namespace 缺少 `workspace.scclabs.dev/webhook-mutate=true`（或 `workspace.scclabs.dev/name`），或租户直接手写 `nvidia.com/mig-*` 而未通过管理员预置的 MIG `InstanceType` |
| 非 NVIDIA GPU Pod 申请 `runtimeClassName: nvidia` 被拒 | `runtimeClassName: nvidia` 严格绑定 NVIDIA（`nvidia.com/gpu` 或获印章的 `nvidia.com/mig-*`）；AMD/昇腾等非 NVIDIA 负载应保持默认空 `runtimeClassName` |
| Pod 被 Webhook 拒绝 | `InstanceType` 不存在，或在非 RDMA 规格上声明 `rdma=true`，或 `kueue.x-k8s.io/max-exec-time-seconds` 超出目标队列上限/非法，或违反 `Optional` 护栏 |
| DevBox 创建被拒 | 缺少 `instance-type` 或 `queue-name` 标签，或 `Strict` 模式下手填 `spec.resources`，或使用了白名单外的 `kueue.x-k8s.io/*` 标签（仅允许 `queue-name`/`priority-class`/`max-exec-time-seconds`，见 [安全与接入](./security.md)） |
| `RegistryConflict` / `Conflict` | Harbor 同名项目归属其他 Workspace/集群；按 [部署指南](./deployment.md) 接管或改名 |
| Pod 因 `exec format error` 崩溃 | 镜像架构不对，需 `linux/amd64`（或对应节点架构） |
