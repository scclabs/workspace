# 架构与调度机制

## 四层职责

| 层 | 对象 | 职责 |
| --- | --- | --- |
| 硬件规格 | `InstanceType` | 定义可选算力切片（CPU、内存、GPU、RDMA、节点选择器、容忍度），供 Webhook 注入与前端展示 |
| 物理供给 | `ResourcePool` | 节点归属、污点权属同步、N+1 热备、动态可调度容量与槽位统计；节点上下线/排空交由外部系统，不涉及租户配额 |
| 逻辑调度 | Kueue（`ResourceFlavor` / `Cohort` / `ClusterQueue`） | CPU / 内存 / GPU 配额、保底、跨租户借用与夺回、机会主义 Spot 借用 |
| 租户边界 | `Workspace`（Composite）/ `Namespace*` | `Workspace` 全家桶编排 Namespace 与子 CR；6 个 `Namespace*` 原子控制器分别负责网络、配额、队列、授权、Harbor 与监控发现 |

设计原则：

- **计算配额只由 Kueue 管**（`profile=ai`）。Operator 不创建 `LimitRange`，默认 `ResourceQuota` 中不出现 `cpu` / `memory` / `nvidia.com/gpu`（在 `profile=basic` 或 `Optional` 模式下可通过 `quota.maxCPU` / `maxMemory` / `maxGPUs` 显式限制）。
- **节点上下线归外部，动态容量自动收敛**。外部潮汐控制器直接执行节点 `cordon`/`drain`/上下线或打 `workspace.scclabs.dev/node-warming` 污点；`ResourcePool` 与 `CohortProjectionReconciler` 只统计 Ready 且未 Cordon/未预热的节点，自动更新根 Cohort `root-gpu-pool` 的弹性容量。
- **租户策略不依赖 Webhook，且 Webhook 零 CRD 查询**。`suspend`、`resourcePools`、`storagePools` 全部由 `ResourceQuota` 与 Kueue 对象强制执行；`PodMutator`/`WorkloadMutator` 仅读取目标 Namespace 标签完成默认队列与规格注入，安全底线由 `ValidatingAdmissionPolicy`（VAP）兜底。
- **仅支持 Kueue `v1beta2`**。集群没有该 API 时，队列、Cohort 与 `ResourceFlavor` 相关逻辑自动跳过。
- **Cilium 可选**。网络隔离始终渲染标准 `NetworkPolicy`；集群存在 `CiliumNetworkPolicy` CRD 时额外渲染 Cilium 策略以获得 FQDN 级别的出口控制。

## 控制器与数据流

```text
Node ──► NodeHardwareProbeReconciler ──► 节点硬件标签 / elastic-* ResourcePool / InstanceType / PriorityClass
                                              │
ResourcePool ──────────────────────────► ResourcePoolReconciler ──► 节点污点同步、动态可调度容量与槽位 status
                                              │
NamespaceQueue ────────────────────────► CohortProjectionReconciler ──► Kueue ResourceFlavor (<family>) + 根 Cohort (root-gpu-pool)
      │
      └────────────────────────────────► NamespaceQueueReconciler ──► LocalQueue + ClusterQueue + NS 默认队列/策略标签

Workspace (Composite) ──► WorkspaceReconciler
                            ├─► Namespace (+ <ns>-build) / PodSecurity / 平台 RBAC / Harbor Project
                            ├─► NamespaceNetwork (OwnerRef=Workspace) ──► NamespaceNetworkReconciler ──► NetworkPolicy(+Cilium)
                            ├─► NamespaceQuota   (OwnerRef=Workspace) ──► NamespaceQuotaReconciler   ──► ResourceQuota
                            └─► NamespaceQueue   (OwnerRef=Workspace) ──► NamespaceQueueReconciler   ──► LocalQueue + ClusterQueue

存量 Namespace（无需 Workspace，直接按需叠加）：
  NamespaceNetwork       ──► NetworkPolicy(+Cilium) + network-isolated 标签
  NamespaceQuota         ──► ResourceQuota（含 StorageClass 白名单与 suspend）
  NamespaceQueue         ──► LocalQueue + ClusterQueue + webhook-mutate/kueue-managed/default-queue 标签
  NamespaceAccess        ──► workspace-accounts/wsn-* SA + RoleBinding
  NamespaceRegistry      ──► 本 NS Harbor pull/push Secret + default SA 挂载
  NamespaceObservability ──► 本 NS 专属 Prometheus / Grafana 端点发现
```

`CohortProjectionReconciler` 仅在同时启用 `--enable-resourcepool-controller`（或 `controllers.resourcePool=true`）且集群提供 Kueue `v1beta2` 时注册。

### 组件职责

| 组件 | 行为 |
| --- | --- |
| `NodeHardwareProbeReconciler` | 为计算节点写入归一化标签（`gpu-model`、`rdma`）；为未显式归池的节点合成 `elastic-<family>` 池；扣除系统预留后自动生成切片 `InstanceType`；Leader 启动时创建 5 个平台 `PriorityClass` |
| `ResourcePoolReconciler` | 按 `spec.nodeSelector` 匹配节点；通过节点注解 `workspace.scclabs.dev/managed-pool-taints` 与 Finalizer 管理污点权属；统计 `nodeSlots`、`hotSpareGPU`、`reclaimableSpotGPU` |
| `CohortProjectionReconciler` | 聚合节点、池与所有 `NamespaceQueue` 的保底，校验 N+1 不变量，投影单层 `ResourceFlavor`（`<family>`）与唯一根 Cohort `root-gpu-pool` |
| `WorkspaceReconciler` | Composite 全家桶控制器：维护 Namespace（支持 `adoptExistingNamespace` 无损纳管）、下发并聚合 `NamespaceNetwork` / `NamespaceQuota` / `NamespaceQueue` 子 CR（`OwnerReference`）、编排 Harbor 项目与凭据 |
| `NamespaceNetworkReconciler` | 为同名 Namespace 渲染 `NetworkPolicy`（`namespace-network`）与 `CiliumNetworkPolicy`（`namespace-network-egress`），维护 `network-isolated=true` 标签 |
| `NamespaceQuotaReconciler` | 为同名 Namespace 渲染 `ResourceQuota`（`namespace-quota`），强制 `suspend` 与 `storagePools` 白名单（Composite 子 CR 时额外合并平台 `defaultQuota`） |
| `NamespaceQueueReconciler` | 为同名 Namespace 投影 Kueue `LocalQueue` / `ClusterQueue`，同步 `webhook-mutate`、`kueue-managed`、`default-queue`、`default-instance-type` 与默认 `instance-type-policy` 标签 |
| `NamespaceAccessReconciler` | 为已开放授权（`access-enabled=true` 或 Workspace 托管）的 Namespace 管理 `wsn-<ns>-<subject>` Tier 2 账号、`RoleBinding` 与 UID 轮换吊销 |
| `NamespaceRegistryReconciler` | 在租户 Namespace 内以单例 `default` 自助开通同名 Harbor 项目与拉取凭据（仅写本 Namespace） |
| `NamespaceObservabilityReconciler` | 在租户 Namespace 内以单例 `default` 暴露专属 Prometheus / Grafana URL |
| `PodMutator` / `WorkloadMutator`（可选） | `--enable-webhook` 且启用 `workspace` 或 `queue` 控制器时注册 `/mutate--v1-pod` 与 `/mutate-workload`：读取目标 Namespace 标签补齐默认队列、规格资源、节点选择器、容忍度、`spot` 队列低优先级对齐、`Optional` 护栏与 RDMA 设置 |

## 存量 Namespace 模块化与 Composite 协同架构

API 组 `workspace.scclabs.dev/v1alpha1` 提供 6 个模块化 `Namespace*` CRD，既可独立挂载到已有业务 Namespace，也可作为 `Workspace` 的底层执行单元：

- **非侵入默认**：不修改 `default` SA、不修改 PSA 标签；独立 `NamespaceQueue` 在目标 Namespace 未显式配置 `instance-type-policy` 时默认写入 `Optional`，避免拦截存量原生负载。
- **公共约束约定**（`NamespaceNetwork` / `NamespaceQuota` / `NamespaceQueue` / `NamespaceAccess`）：
  1. **1:1 同名映射**：`metadata.name` 即目标 Namespace 名（CEL 校验为 ≤63 字符 DNS-1123 Label）。
  2. **保留/系统 Namespace 拒绝**：对 `default`、`kube-*`、`kueue-system`、`devbox-system`、`cert-manager`、`cilium-secrets`、`*-build` 伴生命名空间、平台/身份 Namespace 以及 `workspace-platform` 中配置的 `dnsNamespace` / `sandboxNamespace` / `systemNamespaces` / `allowedEgressNamespaces` / `gateway.namespace` 置 `Ready=False (ReservedNamespace)`，同时由 `workspace-modular-scope-policy` VAP 在准入层拦截 Tier 1 越权创建。
  3. **不接管 Namespace 生命周期**：目标 Namespace 不存在或 `Terminating` 时置 `Ready=False (NamespaceNotFound)`；从不创建或删除 Namespace。
  4. **Composite 所有权与无损解绑**：`Workspace` 下发的子 CR 携带 `Controller: true` 的 `OwnerReference`；若 `Workspace` 未开启 `adoptExistingNamespace` 而同名独立子 CR 已存在，进入 `Ready=False (ChildConflict)` 拒绝覆盖；若开启 `adoptExistingNamespace: true` 纳管了已有子 CR，则打上 `workspace.scclabs.dev/pre-existing: "true"` 注解，删除 `Workspace` 时仅摘除 `OwnerReference` 交还独立管理而不误删。
- **模块裁剪**：通过 Manager 参数 `--controllers`（或 Helm `controllers.*`）可按需启用/禁用 8 个控制器模块（`workspace,resourcepool,network,quota,queue,access,registry,observability`），Chart 自动同步裁剪 `ClusterRole` 为最小权限。

## 调度机制

### PriorityClass

Manager 在启用 `resourcepool` 控制器时于启动阶段创建（只创建不存在的，不覆盖管理员修改）：

| PriorityClass | 值 | 抢占策略 | 用途 |
| --- | ---: | --- | --- |
| `kp-infer-high` | `10000` | `PreemptLowerPriority` | 在线推理 |
| `kp-devbox` | `5000` | `PreemptLowerPriority` | 交互式开发环境 |
| `kp-train` | `1000` | `PreemptLowerPriority` | 保底训练与批处理 |
| `kp-tidal-batch` | `-500` | `PreemptLowerPriority` | 潮汐批处理（允许在 `spot` 队列使用） |
| `kp-spot-opportunistic` | `-1000` | `Never` | 机会主义 Spot（`spot` 队列缺省注入） |

按需类 `ClusterQueue` 统一配置 `withinClusterQueue: LowerPriority`、`reclaimWithinCohort: Any`、`borrowWithinCohort.policy: LowerPriority` 且 `maxPriorityThreshold: -100`：借用方之间不会互相踩踏，原租户保底始终可夺回，高优借用任务仍可抢占 `-500` / `-1000` 的低优负载。

### Kueue 队列投影与潮汐纯 Spot 模式

每个 `NamespaceQueue`（含 `Workspace` 下发的子 CR）生成：

| 队列 | 名称 | 说明 |
| --- | --- | --- |
| 按需 LocalQueue | `ondemand` | 指向 `<ns>-ondemand` ClusterQueue；`ondemandEnabled=false` 时不创建（若已存在则自动清理） |
| Spot LocalQueue | `spot` | 指向 `<ns>-spot` ClusterQueue；`spot.enabled=false` 时移除 |
| 子队列 | `<subQueue.name>` | 指向 `<ns>-<name>` |

Flavor 统一按硬件族命名为 `<family>`（`HardwareFamilyKey(gpuModel, rdma)`，如 `h800-rdma`、`5090-rdma`，纯 CPU 为 `cpu`）。

- **常规混合集群**：默认同时开启 `ondemand` 与 `spot` 队列，`defaultQueue=ondemand`。
- **潮汐 GPU 集群（全集群计算节点随外部潮汐上下线）**：只需在 `workspace-platform` 设置 `compute.defaultOndemandEnabled: false` 与 `compute.defaultQueue: spot`（或在单个 `Workspace` / `NamespaceQueue` 设置 `ondemandEnabled: false, defaultQueue: spot`），即不给租户开 `ondemand` 配额、仅开放 `spot` 队列且用户缺省提交自动落入 `spot`（自动对齐 `kp-spot-opportunistic`，准入层同时拦截高优先级 `PriorityClass` 混入 `spot`）。
- **暂停（`suspend=true`）**：所有 `ClusterQueue` 的 `stopPolicy` 设为 `Hold`，`status.queues[].state` 显示 `Suspended`。

### N+1 热备

- 若集群存在至少一个声明了 `guaranteedGPUs > 0` 的租户队列（或池级显式设置了 `spec.hotSpareNodes`），按节点级预留 N+1 热备（池级 `spec.hotSpareNodes` 优先，否则继承平台配置 `defaultHotSpareNodes`）；
- 若该硬件族无任何保底承诺（例如纯 `spot` 潮汐集群）且未显式指定 `spec.hotSpareNodes`，则热备自动归零（`hotSpareGPU = 0`），100% 释放上线节点算力供 `spot` 消费；
- 三种状态：`Ready`（余量 ≥ 0）、`Degraded`（可调度 GPU 低于保底需求 + 热备，仅收窄借用额度）、`Oversubscribed`（可调度 GPU < 租户保底总和，触发不变量告警）。
