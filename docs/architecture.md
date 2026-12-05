# 架构与调度机制

## 四层职责

| 层 | 对象 | 职责 |
| --- | --- | --- |
| 硬件规格 | `InstanceType` | 定义可选算力切片（CPU、内存、GPU、RDMA、节点选择器、容忍度），供 Webhook 注入与前端展示 |
| 物理供给 | `ResourcePool` | 节点归属、污点同步、潮汐排空、N+1 热备、槽位统计；不涉及任何租户配额 |
| 逻辑调度 | Kueue（`ResourceFlavor` / `Cohort` / `ClusterQueue`） | CPU / 内存 / GPU 配额、保底、跨租户借用与夺回、Spot 回退 |
| 租户边界 | `Workspace` / `Namespace*` | Namespace、PodSecurity 标签、非算力配额、网络隔离、队列树、账号授权、Harbor 与监控发现 |

设计原则：

- **计算配额只由 Kueue 管**（`profile=ai`）。Operator 不创建 `LimitRange`，默认 `ResourceQuota` 中不出现 `cpu` / `memory` / `nvidia.com/gpu`（在 `profile=basic` 或 `Optional` 模式下可通过 `quota.maxCPU` / `maxMemory` / `maxGPUs` 显式限制）。
- **租户策略不依赖 Webhook**。`suspend`、`resourcePools`、`storagePools` 全部由 `ResourceQuota` 与 Kueue 对象强制执行；Webhook 只做 `InstanceType` 注入与扩展校验，安全底线由 `ValidatingAdmissionPolicy`（VAP）兜底。
- **仅支持 Kueue `v1beta2`**。集群没有该 API 时，队列、Cohort 与 `ResourceFlavor` 相关逻辑自动跳过。
- **Cilium 可选**。网络隔离始终渲染标准 `NetworkPolicy`；集群存在 `CiliumNetworkPolicy` CRD 时额外渲染 Cilium 策略以获得 FQDN 级别的出口控制。

## 控制器与数据流

```text
Node ──► NodeHardwareProbeReconciler ──► 节点标签 / elastic-* ResourcePool / InstanceType / PriorityClass
                                              │
ResourcePool (ondemand|tidal|iaas-spot) ──► ResourcePoolReconciler ──► 污点、潮汐状态、status 容量
                                              │
Workspace ──► CohortProjectionReconciler ──► Kueue ResourceFlavor + 根 Cohort (root-gpu-pool)
     │
     └──────► WorkspaceReconciler ──► Namespace / ResourceQuota / NetworkPolicy(+Cilium) / LocalQueue+ClusterQueue / Harbor Project

存量 Namespace（1:1 / 单例模块化叠加）：
  NamespaceNetwork       ──► NamespaceNetworkReconciler       ──► NetworkPolicy(+Cilium) + network-isolated 标签
  NamespaceQuota         ──► NamespaceQuotaReconciler         ──► ResourceQuota（含 StorageClass 白名单与 suspend）
  NamespaceAccess        ──► NamespaceAccessReconciler        ──► workspace-accounts/wsn-* SA + RoleBinding
  NamespaceRegistry      ──► NamespaceRegistryReconciler      ──► 本 NS Harbor pull/push Secret + default SA 挂载
  NamespaceObservability ──► NamespaceObservabilityReconciler ──► 本 NS 专属 Prometheus / Grafana 端点发现
```

`CohortProjectionReconciler` 仅在同时启用 `--enable-resourcepool-controller`（或 `controllers.resourcePool=true`）且集群提供 Kueue `v1beta2` 时注册。

### 组件职责

| 组件 | 行为 |
| --- | --- |
| `NodeHardwareProbeReconciler` | 为计算节点写入归一化标签（`gpu-model`、`rdma`、`provisioning`）；为未显式归池的节点合成 `elastic-<family>` 按需池；扣除系统预留后自动生成切片 `InstanceType`；Leader 启动时创建 5 个平台 `PriorityClass`（只创建不存在的） |
| `ResourcePoolReconciler` | 按 `spec.nodeSelector` 匹配节点；通过节点注解 `workspace.scclabs.dev/managed-pool-taints` 与 Finalizer 管理污点权属；驱动潮汐状态机；统计 `nodeSlots`、`hotSpareGPU`、`reclaimableSpotGPU` |
| `CohortProjectionReconciler` | 聚合节点、池与租户保底，校验 N+1 不变量，投影 `ResourceFlavor` 与唯一根 Cohort `root-gpu-pool` |
| `WorkspaceReconciler` | 维护 Namespace（支持 `adoptExistingNamespace` 无损纳管）、按需 `ResourceQuota`、网络策略、Kueue 队列树、Harbor 项目与凭据，最后写 `status` |
| `NamespaceNetworkReconciler` | 为同名存量 Namespace 渲染独立 `NetworkPolicy`（`namespace-network`）与 `CiliumNetworkPolicy`（`namespace-network-egress`），并维护 `network-isolated=true` 标签 |
| `NamespaceQuotaReconciler` | 为同名存量 Namespace 渲染独立 `ResourceQuota`（`namespace-quota`），强制 `suspend` 与 `storagePools` 白名单 |
| `NamespaceAccessReconciler` | 为已开放授权（`access-enabled=true` 或 Workspace 托管）的 Namespace 管理 `wsn-<ns>-<subject>` Tier 2 账号、`RoleBinding` 与 UID 轮换吊销 |
| `NamespaceRegistryReconciler` | 在租户 Namespace 内以单例 `default` 自助开通同名 Harbor 项目与拉取凭据（仅写本 Namespace） |
| `NamespaceObservabilityReconciler` | 在租户 Namespace 内以单例 `default` 暴露专属 Prometheus / Grafana URL |
| `PodMutator` / `WorkloadMutator`（可选） | `--enable-webhook` 且启用 `workspace` 控制器时注册 `/mutate--v1-pod` 与 `/mutate-workload`：按 `InstanceType` 补齐资源、节点选择器、容忍度、`runtimeClassName`、默认队列、`Optional` 护栏与 RDMA 设置 |

## 存量 Namespace 模块化架构

除 `Workspace` 全家桶外，API 组 `workspace.scclabs.dev/v1alpha1` 提供 5 个模块化 `Namespace*` CRD，用于对已有业务 Namespace（运行 Ray / Kubeflow / Argo / vLLM 等负载）零侵入叠加单项能力：

- **非侵入默认**：不修改 `default` SA、不修改 PSA 标签、不触发准入拦截，除非显式开启对应标签或创建对应 CR。
- **公共约束约定**（`NamespaceNetwork` / `NamespaceQuota` / `NamespaceAccess`）：
  1. **1:1 同名映射**：`metadata.name` 即目标 Namespace 名（CEL 校验为 ≤63 字符 DNS-1123 Label）。
  2. **保留 Namespace 拒绝**：对 `default`、`kube-*`、平台 Namespace、`workspace-accounts`、`workspace-managers` 置 `Ready=False (ReservedNamespace)`，不做任何写入。
  3. **不接管 Namespace 生命周期**：目标 Namespace 不存在或 `Terminating` 时置 `Ready=False (NamespaceNotFound)`，等待创建后自动收敛；从不创建或删除 Namespace。
  4. **可清理与归属标签**：通过 Finalizer 清理本模块写入的对象与标签；写入物携带 `app.kubernetes.io/managed-by=workspace` 与 `workspace.scclabs.dev/owner-kind=<Kind>`。
  5. **与 `Workspace` 互斥**：当目标 Namespace 已带 `workspace.scclabs.dev/name` 标签时，`NamespaceNetwork`、`NamespaceQuota`、`NamespaceRegistry`（对应 `Workspace` 启用了 registry 时）置 `Ready=False (ManagedByWorkspace)` 并清理自身先前写入的对象，由 `Workspace` 统一接管（两者使用不同对象名，不争抢 SSA FieldOwner）。`NamespaceAccess`（独立 `wsn-*` 前缀）与 `NamespaceObservability`（只读发现）可与 `Workspace` 共存。
- **模块裁剪**：通过 Manager 参数 `--controllers`（或 Helm `controllers.*`）可按需启用/禁用 7 个控制器模块（`workspace,resourcepool,network,quota,access,registry,observability`），Chart 自动同步裁剪 `ClusterRole` 为最小权限；未启用 `workspace` 时不注册 Mutating Webhook。

## 调度机制

### PriorityClass

Manager 在启用 `resourcepool` 控制器时于启动阶段创建（只创建不存在的，不覆盖管理员修改）：

| PriorityClass | 值 | 抢占策略 | 用途 |
| --- | ---: | --- | --- |
| `kp-infer-high` | `10000` | `PreemptLowerPriority` | 在线推理 |
| `kp-devbox` | `5000` | `PreemptLowerPriority` | 交互式开发环境 |
| `kp-train` | `1000` | `PreemptLowerPriority` | 保底训练与批处理 |
| `kp-tidal-batch` | `-500` | `PreemptLowerPriority` | 夜间潮汐批处理 |
| `kp-spot-opportunistic` | `-1000` | `Never` | 机会主义 Spot |

按需类 `ClusterQueue` 统一配置 `withinClusterQueue: LowerPriority`、`reclaimWithinCohort: Any`、`borrowWithinCohort.policy: LowerPriority` 且 `maxPriorityThreshold: -100`：借用方之间不会互相踩踏，原租户保底始终可夺回，高优借用任务仍可抢占 `-500` / `-1000` 的低优负载。

### Kueue 队列投影

每个 `Workspace` 生成：

| 队列 | 名称 | 说明 |
| --- | --- | --- |
| 默认 LocalQueue | `ondemand` | 指向 `<ns>-ondemand` ClusterQueue |
| Spot LocalQueue | `spot` | 指向 `<ns>-spot`，`spec.compute.spot.enabled=false` 时移除 |
| 子队列 | `<subQueue.name>` | 指向 `<ns>-<name>` |

Flavor 命名为 `<family>-<provisioning>`：`<family>` 是 `HardwareFamilyKey(gpuModel, rdma)`（如 `h800-rdma`，纯 CPU 为 `cpu`），`<provisioning>` 为 `ondemand` / `tidal` / `iaas-spot`。

`spec.suspend=true` 时所有 `ClusterQueue` 的 `stopPolicy` 设为 `Hold`，`status.queues[].state` 显示 `Suspended`。被移除的队列（例如删掉 `subQueues` 条目）会被自动清理。

### N+1 热备

每个硬件族的按需容量按节点级预留 N+1 热备（池级 `spec.hotSpareNodes` 优先，否则继承平台配置 `defaultHotSpareNodes`）：

- 可用容量 = 可调度 GPU − 热备 GPU；
- 弹性 Cohort 余量 = 可调度可用容量 − 所有租户 `guaranteedGPUs`；
- 三种状态：`Ready`（余量 ≥ 0）、`Degraded`（可调度 GPU 低于保底需求 + 热备，保底不受影响，仅收窄借用额度）、`Oversubscribed`（可调度 GPU < 租户保底总和，触发不变量告警）。

结果写入 `CohortProjectionReconciler` 维护的 `ResourceFlavor` 与根 Cohort `root-gpu-pool`。

### 潮汐池状态机

```text
Online ──drainStartCron──► PreDrain ──窗口结束──► Draining ──负载归零──► Drained ──offlineCron──► Offline
   ▲                                                                                               │
   └──────────────────────────── onlineCron / desiredState=Online ─────────────────────────────────┘
```

| 状态 | 行为 |
| --- | --- |
| `Online` | 正常可调度 |
| `PreDrain` | 加 `workspace.scclabs.dev/tidal-draining:NoSchedule` 污点，停止接收新任务但不驱逐 |
| `Draining` | Cordon 节点并写 `workspace.scclabs.dev/tidal-cordoned` 注解，`status.drainingWorkloads` 统计未结束 Pod 与 `VolumeAttachment` |
| `Drained` | 负载与卷挂载均已清空，可安全交还 |
| `Offline` | 池下线，`schedulableNodes=0` |

`tidal.desiredState` 非 `Auto` 时手动强控，覆盖 Cron；`status.nextTransitionAt` 给出下一次切换时间。节点归队后若仍带 `workspace.scclabs.dev/node-warming` 污点，在预热完成前不计入可调度容量。

### Spot 瀑布流

`spot` 队列按硬件族依次排列 `ondemand → tidal → iaas-spot` 三个 Flavor：

- `flavorFungibility.whenCanBorrow: MayStopSearch`，`whenCanPreempt: TryNextFlavor`；
- 队列自身不发起抢占（`withinClusterQueue` / `reclaimWithinCohort` / `borrowWithinCohort` 均为 `Never`）；
- `spec.compute.spot.borrowLimitByFamily` 限制每个族同时借用的卡数；
- `allowIaaSSpot=true` 且云池声明了 `admissionCheck` 时，自动挂载 `admissionChecksStrategy` 触发云上节点弹出。
