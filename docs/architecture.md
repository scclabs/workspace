# 架构与调度机制

## 四层职责

| 层 | 对象 | 职责 |
| --- | --- | --- |
| 硬件规格 | `InstanceType` | 定义可选算力切片（CPU、内存、多厂商 GPU / 受控 MIG、RDMA、节点选择器、容忍度），供 Webhook 注入与前端展示（仅 Tier 0 集群管理员可写） |
| 物理供给 | `ResourcePool` | 节点归属、污点权属同步、N+1 热备、Kueue TAS 拓扑声明（`topologyLevels`/`topologyName`）、动态可调度容量、桶化空闲槽位（`freeGPUBuckets`）与截断保护（`nodeSlotsTruncated`）；仅 Tier 0 可写 |
| 逻辑调度 | Kueue（`Topology` / `ResourceFlavor` / `Cohort` / `ClusterQueue`） | CPU / 内存 / 多厂商 GPU 配额、分级部门 Cohort、Fair Sharing、保底与借用夺回、拓扑感知调度（TAS）、`Hold`/`HoldAndDrain` 与机会主义 Spot 借用 |
| 租户预设 | `WorkspaceTemplate` | Tier 0 集群管理员维护的模板目录（`spec.defaults.{network,quota,compute,storagePools,resourcePools,deletionProtection,lifecycle}`），由 `Workspace.spec.templateRef` 以 `Once`/`Continuous` 合并到租户 CR，保证同类租户默认一致（仅 Tier 0 可写） |
| 租户边界 | `Workspace`（Composite）/ `Namespace*` | `Workspace` 全家桶编排 Namespace（含伴生 `<ns>-build` 隔离、自定义元数据、`expiresAt` 生命周期与平台共享资源同步）与子 CR；8 个 `Namespace*` 原子控制器分别负责网络、配额（含 `LimitRange`）、队列、授权、Harbor、监控发现与存储声明 |

设计原则：

- **核心零耦合、外部与兄弟集成全按需（`integrations.*`）**。默认安装仅覆盖核心 Kubernetes 资源与 `workspace.scclabs.dev` CRD，不硬编码任何兄弟项目（`devbox`、`overlay-nri`、`metricsTenant`、`juicefsMask`）或第三方 AI 算子（`kubeflow`、`ray`、`jobset`、`lws`、`agents`）。启用任意 `integrations.*` 后，Helm Chart 自动通过 Kubernetes `ClusterRole` `aggregationRule`、`workspace-platform` ConfigMap、Webhook 规则与 VAP 统一联动；`profile=basic` 强制关闭所有可选/AI 集成。
- **计算配额只由 Kueue 管**（`profile=ai`）。Operator 默认不创建 `LimitRange`（仅当 `quota.limitRange` 显式配置时投影 `LimitRange/namespace-limits`），默认 `ResourceQuota` 中不出现 `cpu` / `memory` / `nvidia.com/gpu`（在 `profile=basic` 或 `Optional` 模式下可通过 `quota.maxCPU` / `maxMemory` / `maxGPUs` 显式限制）。
- **节点上下线归外部，动态容量自动收敛**。外部潮汐控制器直接执行节点 `cordon`/`drain`/上下线或打 `workspace.scclabs.dev/node-warming` 污点；`ResourcePool` 与 `CohortProjectionReconciler` 只统计 Ready 且未 Cordon/未预热的节点，自动更新根 Cohort `root-gpu-pool` 的弹性容量。
- **租户策略不依赖 Webhook，且 Webhook 零 CRD 查询**。`suspend`、`resourcePools`、`storagePools` 全部由 `ResourceQuota` 与 Kueue 对象强制执行；`PodMutator`（拦截 `pods` `CREATE` 与 `pods/ephemeralcontainers` `UPDATE`）与 `WorkloadMutator` 仅读取目标 Namespace 标签完成注入，并通过 K8s 1.30+ CEL `matchConditions`（`not-deleting`、`skip-noop-update`）过滤删除与无变化更新；安全底线由 `ValidatingAdmissionPolicy`（VAP）兜底。
- **仅支持 Kueue `v1beta2`**。集群没有该 API 时，队列、Cohort、`Topology` 与 `ResourceFlavor` 相关逻辑自动跳过。
- **Cilium 与 MultiNetworkPolicy 可选**。网络隔离始终渲染双栈 IPv4/IPv6 标准 `NetworkPolicy`（支持 `Dedicated` 网关的严格 `NamespaceSelector` 隔离）；集群存在 `CiliumNetworkPolicy` CRD 时额外渲染 Cilium 策略以获得 FQDN 级别出口控制；存在 `MultiNetworkPolicy` CRD 且配置了 RoCE NAD 时同步渲染辅网卡隔离。

## 控制器与数据流

```text
Node ──► NodeHardwareProbeReconciler ──► 节点硬件标签(多厂商 GPU) / elastic-* ResourcePool / InstanceType / PriorityClass
                                              │
ResourcePool ──────────────────────────► ResourcePoolReconciler ──► 节点污点同步、动态容量、freeGPUBuckets 与 nodeSlots
                                              │
NamespaceQueue ────────────────────────► CohortProjectionReconciler ──► Kueue Topology + ResourceFlavor (<family>)
      │                                                                  + 根 Cohort (root-gpu-pool) + 部门中间 Cohort
      └────────────────────────────────► NamespaceQueueReconciler ──► LocalQueue + ClusterQueue (FairSharing/SuspendPolicy)
                                                                       + NS 默认队列/策略/max-exec-time 标签

WorkspaceTemplate (Tier 0) ──► Workspace.spec.templateRef (Once|Continuous) ──► 合并 defaults 到 Workspace
Workspace (Composite) ──► WorkspaceReconciler
                            ├─► Namespace (+ 独立隔离的 <ns>-build [build-for=<ws>]) / namespaceMetadata / expiresAt / PSA / 平台 RBAC
                            ├─► SharedResources 同步 (ConfigMap / 带 shareable=true 的 Secret) + Harbor Project
                            ├─► NamespaceNetwork (OwnerRef=Workspace) ──► NamespaceNetworkReconciler ──► NetworkPolicy(+Cilium+MNP) + egressProfiles/injectProxy
                            ├─► NamespaceQuota   (OwnerRef=Workspace, 始终创建) ──► NamespaceQuotaReconciler ──► 可选 ResourceQuota (+LimitRange)
                            ├─► NamespaceQueue   (OwnerRef=Workspace) ──► NamespaceQueueReconciler   ──► LocalQueue + ClusterQueue + schedules
                            ├─► NamespaceAccess  (OwnerRef=Workspace, 可选 spec.access) ──► NamespaceAccessReconciler
                            └─► NamespaceStorage (OwnerRef=Workspace, 可选 spec.storage) ──► NamespaceStorageReconciler ──► PVC / 共享数据集

存量 Namespace（无需 Workspace，直接按需叠加）：
  NamespaceNetwork       ──► NetworkPolicy(+Cilium+MultiNetworkPolicy, 支持双栈 IPv6 与跨 NS 入/出站白名单) + network-isolated 标签
  NamespaceQuota         ──► ResourceQuota（空上限时省略/清理内部 ResourceQuota）+ 可选 LimitRange/namespace-limits
  NamespaceQueue         ──► LocalQueue + ClusterQueue（嵌入 WorkspaceComputeSpec，同步 instanceTypePolicy）+ NS 标签
  NamespaceAccess        ──► workspace-accounts/wsn-* SA 或 OIDC User/Group RoleBinding（支持 expiresAt 自动过期）
  NamespaceRegistry      ──► 本 NS Harbor pull/push Secret + default SA 挂载
  NamespaceObservability ──► 端点发现 +（仅当 integrations.metricsTenant=true 且 CRD 存在时）投影 MetricsTenant
  NamespaceStorage       ──► 存储池白名单 + volumes[] PVC + sharedDatasets[] 只读共享数据集
```

`CohortProjectionReconciler` 仅在同时启用 `--enable-resourcepool-controller`（或 `controllers.resourcePool=true`）且集群提供 Kueue `v1beta2` 时注册。`IdleReaper` 仅在 `--enable-idle-reaper=true` 时注册，按 `compute.idlePolicy` 回收闲置租户工作负载并上报 `workspace_idle_reaper_actions_total`。

### 组件职责

| 组件 | 行为 |
| --- | --- |
| `NodeHardwareProbeReconciler` | 识别 NVIDIA（`nvidia.com/gpu`）、平台 `gpu.resourceNames` 配置项及通用 `*/gpu` / `huawei.com/Ascend*` 加速卡；写入归一化标签（`gpu-model`、`rdma`）；为未显式归池节点合成 `elastic-<family>` 池；扣除系统预留后生成切片 `InstanceType`；Leader 启动时创建 4 个平台 `PriorityClass` |
| `ResourcePoolReconciler` | 按 `spec.nodeSelector` 匹配节点；通过节点注解 `workspace.scclabs.dev/managed-pool-taints` 与 Finalizer 管理污点权属；统计 `freeGPUBuckets`、有界 `nodeSlots`（超限时置 `nodeSlotsTruncated: true`）、`hotSpareGPU`、`reclaimableSpotGPU` 并上报 Prometheus 指标与事件 |
| `CohortProjectionReconciler` | 聚合节点、池与所有 `NamespaceQueue` 的保底，校验 N+1 不变量，投影单层 `ResourceFlavor`（`<family>`，关联可选 TAS `Topology`）、唯一根 Cohort `root-gpu-pool` 以及受管部门中间 Cohort（`workspace.scclabs.dev/cohort-managed`） |
| `WorkspaceReconciler` | Composite 全家桶控制器：维护租户 Namespace 与隔离的 `<ns>-build`（标记 `workspace.scclabs.dev/build-for=<ws>` 而非 `workspace.scclabs.dev/name`）、同步平台 `sharedResources`（所有 Secret 须带 `shareable=true`）、始终下发并聚合 `NamespaceNetwork` / `NamespaceQuota` / `NamespaceQueue`（及可选 `NamespaceAccess`）子 CR、编排 Harbor 项目与凭据 |
| `NamespaceNetworkReconciler` | 为同名 Namespace 渲染双栈 IPv4/IPv6 `NetworkPolicy`（`namespace-network`，`Dedicated` 模式通过 `gateway.dedicatedWorkspaceLabel` / `dedicatedNamespaceLabel` 实施严格 `NamespaceSelector` 隔离）、`CiliumNetworkPolicy`（`namespace-network-egress`）与可选 `MultiNetworkPolicy`（`namespace-roce-isolation`），维护 `network-isolated=true` 标签 |
| `NamespaceQuotaReconciler` | 为同名 Namespace 渲染 `ResourceQuota`（`namespace-quota`，全部配额与 `suspend`/`storagePools`/`defaultQuota` 均为空时省略或清理内部 `ResourceQuota`）与可选 `LimitRange`（`namespace-limits`） |
| `NamespaceQueueReconciler` | 为同名 Namespace 投影 Kueue `LocalQueue` / `ClusterQueue`（嵌入 `WorkspaceComputeSpec`，含多厂商 GPU 配额、`cohort`、`fairSharingWeight`、`suspendPolicy`），同步 `webhook-mutate`、`kueue-managed`、`default-queue`、`default-instance-type`、`max-exec-time-ondemand`/`spot` 与 `instance-type-policy` 标签 |
| `NamespaceAccessReconciler` | 为已开放授权（`access-enabled=true` 或 Workspace 托管）的 Namespace 管理 `wsn-<ns>-<subject>` Tier 2 账号及 OIDC `User`/`Group` `RoleBinding`（禁止 `system:*` 与 `kubeadm:*` 主体），支持 `expiresAt` TTL 到期自动撤销与 `revokeNonce` UID 轮换吊销 |
| `NamespaceRegistryReconciler` | 在非保留租户 Namespace 内以单例 `default` 自助开通同名 Harbor 项目与拉取凭据（仅写本 Namespace），上报 robot 过期时间戳与轮换失败指标 |
| `NamespaceObservabilityReconciler` | 在非保留租户 Namespace 内以单例 `default` 发布本 Namespace 专属 Prometheus / Logs / Grafana URL；仅当 `integrations.metricsTenant` 开启且集群安装 `obs.scclabs.dev/v1alpha1` `MetricsTenant` CRD 时投影 `MetricsTenant` |
| `NamespaceStorageReconciler` | 为同名 Namespace 渲染 `storagePools` 白名单、`volumes[]` PVC 与 `sharedDatasets[]` 只读共享数据集；拒绝保留/系统 Namespace，观测容量与绑定状态 |
| `IdleReaper`（可选，`--enable-idle-reaper`） | 周期性扫描租户工作空间，按 `compute.idlePolicy.gracePeriod` 判定闲置并暂停/削减队列，记录 `workspace_idle_reaper_actions_total` 指标与事件 |
| `PodMutator` / `WorkloadMutator`（可选） | `--enable-webhook` 且启用 `workspace` 或 `queue` 控制器时注册 `/mutate--v1-pod`（拦截 `pods` `CREATE` 与 `pods/ephemeralcontainers` `UPDATE`）与 `/mutate-workload`（带 `not-deleting`/`skip-noop-update` CEL 过滤）：基于目标 Namespace 标签完成默认队列、规格资源、最大执行时长、受控 MIG、可选 CSI 掩码与 RDMA 注入 |

## 存量 Namespace 模块化、解耦与 `<ns>-build` 隔离架构

### 存量 Namespace 模块化与全控制器保留命名空间防护

API 组 `workspace.scclabs.dev/v1alpha1` 提供 7 个模块化 `Namespace*` CRD（`NamespaceNetwork`、`NamespaceQuota`、`NamespaceQueue`、`NamespaceAccess`、`NamespaceRegistry`、`NamespaceObservability`、`NamespaceStorage`），既可独立挂载到已有业务 Namespace，也可作为 `Workspace` 的底层执行单元：

- **非侵入默认**：不修改 `default` SA、不修改 PSA 标签；独立 `NamespaceQueue` 在目标 Namespace 未显式配置 `instance-type-policy` 时默认写入 `Optional`，避免拦截存量原生负载。
- **全控制器一致的保留/系统 Namespace 防护**（覆盖全部 7 个控制器：`NamespaceNetwork`、`NamespaceQuota`、`NamespaceQueue`、`NamespaceAccess`、`NamespaceRegistry`、`NamespaceObservability`、`NamespaceStorage`）：
  1. **1:1 同名映射 / 单例校验**：4 个集群级 `Namespace*` CRD 的 `metadata.name` 即目标 Namespace 名；2 个命名空间级单例（`NamespaceRegistry`、`NamespaceObservability`）强制 `metadata.name == "default"` 并校验其所在 `metadata.namespace`。
  2. **保留/系统 Namespace 统一拒绝**：所有 7 个控制器均拒绝操作 `default`、`kube-*`、`*-build` 伴生命名空间、平台/身份 Namespace、`cert-manager`、`cilium-secrets`、已启用的受信任控制器命名空间（如 `kueue-system` 及启用对应集成时的 `devbox-system` 等），以及 `workspace-platform` 中配置的 `network.reservedNamespaces` / `dnsNamespace` / `sandboxNamespace` / `systemNamespaces` / `allowedEgressNamespaces` / `gateway.namespace`，命中后置 `Ready=False (ReservedNamespace)`；同时 `modular-scope-policy` VAP 在准入层拦截 Tier 1 越权创建。
  3. **不接管 Namespace 生命周期**：目标 Namespace 不存在或 `Terminating` 时置 `Ready=False (NamespaceNotFound)`；从不创建或删除 Namespace。
  4. **Composite 所有权与无损解绑**：`Workspace` 始终下发 `NamespaceNetwork`、`NamespaceQuota`、`NamespaceQueue`（以及配置 `spec.access` 时的 `NamespaceAccess`）子 CR 并携带 `Controller: true` 的 `OwnerReference`；未开启 `adoptExistingNamespace` 时遇到同名独立子 CR 进入 `Ready=False (ChildConflict)`；开启 `adoptExistingNamespace: true` 纳管时标记 `workspace.scclabs.dev/pre-existing: "true"`，删除 `Workspace` 时仅摘除 `OwnerReference` 无损交还独立管理。

### `<ns>-build` 伴生构建命名空间隔离

`Workspace` 为镜像构建流程创建的伴生 `<ns>-build` 命名空间与租户运行命名空间严格隔离：

- `<ns>-build` 携带专属归属标签 `workspace.scclabs.dev/build-for: <ws>`，**不再携带** `workspace.scclabs.dev/name`（避免误落入面向租户 Namespace 的 legacy VAP / Webhook 选择器）；
- 所有租户 VAP 的 `not-build-namespace` 条件同时排除携带 `workspace.scclabs.dev/build-for` 的命名空间与遗留 `*-build` 命名空间；
- Tier 1 `platform-rb-scope-policy` 明确禁止在 `endsWith('-build')` 或带 `workspace.scclabs.dev/build-for` 标签的命名空间内创建/修改/删除 `RoleBinding`，防止 Tier 1 越权读取 `<ns>-build` 中的 Harbor 推送凭据。

### 解耦集成架构（`integrations.*`）

- **默认零耦合**：核心 Chart 默认将全部 9 个 `integrations.*` 开关设为 `false`，仅安装核心 Kubernetes 工作负载规则、核心租户安全 VAP 与最小 RBAC，无任何第三方 CRD 依赖或兄弟项目硬编码；
- **声明式按需开启**：每个集成开关同时联动 4 层：
  1. **聚合 RBAC**：安装带 `workspace.scclabs.dev/aggregate-to-{admin,edit,view,external-runner,catalog-viewer}: "true"` 标签的独立 `ClusterRole`；
  2. **Webhook 与 `manager-role`**：仅在对应开关开启时为第三方 CRD 添加 Webhook 规则与只读 `get` 权限；
  3. **VAP 规则**：按需启用 `devbox-policy` / `devbox-image-policy`、`overlay.nri.scclabs.dev/*`、`workspace-jfs-mask` 及第三方工作负载队列规则，并自动将对应控制器命名空间加入 `trustedControllerNamespaces`；
  4. **`workspace-platform` ConfigMap**：同步写入 `integrations.{devbox,overlayNRI,metricsTenant}`、`storage.csiConfigMasks` 与 `security.trustedControllerNamespaces`，确保控制器/Webhook 运行时与 Helm 清单一致。

## 横向分片、模板合并与健康探测

- **可选分片（`manager.sharding`）**：默认关闭（`shardCount=1`，单副本语义不变）。启用后向 Manager 注入 `--shard-id` / `--shard-count`，租户级控制器（`Workspace`、`Namespace*`、`IdleReaper`）按 `metadata.namespace` 哈希取模选择分片，多个 Manager 副本（每个分片一个 leader）水平扩展协调吞吐；`--shard-id` 必须满足 `0 <= shardID < shardCount`，否则 Chart 渲染失败。分片仅影响租户级协调，`ResourcePool` / `CohortProjection` 等集群级控制器仍单主运行。
- **`WorkspaceTemplate` 合并语义**：`templateRef.syncPolicy: Once` 仅在 `Workspace` 首次创建时合并默认值；`Continuous` 在模板变更时持续回填（不覆盖租户已显式设置的字段）；`templateRef` 在 `UPDATE` 阶段受 `adopt-scope-policy` 保护，Tier 1 不能改指向。
- **`ResourcePool.spec.healthCheck`**：可配置 `intervalSeconds` 与探针参数，`ResourcePoolReconciler` 周期性将不健康节点从可调度容量中剔除，并上报告警 `WorkspaceResourcePoolUnhealthyNodes`。

## 调度机制

### PriorityClass

Manager 在启用 `resourcepool` 控制器时于启动阶段创建（只创建不存在的，不覆盖管理员修改）：

| PriorityClass | 值 | 抢占策略 | 用途 |
| --- | ---: | --- | --- |
| `kp-infer-high` | `10000` | `PreemptLowerPriority` | 在线推理 |
| `kp-devbox` | `5000` | `PreemptLowerPriority` | 交互式开发环境 |
| `kp-train` | `1000` | `PreemptLowerPriority` | 保底训练与批处理 |
| `kp-spot-opportunistic` | `-1000` | `Never` | 机会主义 Spot（`spot` 队列缺省注入；`kp-tidal-batch` 为仅在队列准入白名单中保留的兼容旧名称） |

按需类 `ClusterQueue` 统一配置 `withinClusterQueue: LowerPriority`、`reclaimWithinCohort: Any`、`borrowWithinCohort.policy: LowerPriority` 且 `maxPriorityThreshold: -100`：借用方之间不会互相踩踏，原租户保底始终可夺回，高优借用任务仍可抢占低优 Spot 负载。

### Kueue 队列投影、分级 Cohort 与 Fair Sharing

每个 `NamespaceQueue`（含 `Workspace` 下发的子 CR）生成：

| 队列 | 名称 | 说明 |
| --- | --- | --- |
| 按需 LocalQueue | `ondemand` | 指向 `<ns>-ondemand` ClusterQueue；`ondemandEnabled=false` 时不创建（若已存在则自动清理） |
| Spot LocalQueue | `spot` | 指向 `<ns>-spot` ClusterQueue；`spot.enabled=false` 时移除 |

Flavor 统一按硬件族命名为 `<family>`（`HardwareFamilyKey(gpuModel, rdma)`，如 `h800-rdma`、`5090-rdma`、`mi300x`，纯 CPU 为 `cpu`），并覆盖集群发现的全部多厂商 GPU 与 RDMA 扩展资源。

- **分级部门 Cohort（`cohort`）**：未配置时 `ClusterQueue` 直接挂在根 Cohort `root-gpu-pool` 下；配置 `cohort: <dept>` 时，`CohortProjectionReconciler` 自动创建并维护中间部门 Cohort（`parentName: root-gpu-pool`，标签 `workspace.scclabs.dev/cohort-managed: "true"`），使同部门工作空间优先在部门内互相借用，空闲时再向上跨部门共享。
- **Fair Sharing（`fairSharingWeight`）**：在 `Workspace.spec.compute.fairSharingWeight` / `NamespaceQueue.spec.fairSharingWeight`（范围 `1..10000`）配置，或通过平台配置 `compute.enableFairSharing: true` 全局启用默认权重。高权重队列在竞争 Cohort 借用额度时按权重比例优先获得配额。
- **暂停与排空（`suspend` / `suspendPolicy`）**：`suspend: true`（或 `Workspace.spec.expiresAt` 到期触发自动暂停）时，将所有托管 `ClusterQueue` 的 `stopPolicy` 设为 `Hold`（默认，仅拦截新任务入队）或 `HoldAndDrain`（同时驱逐运行中工作负载），`status.queues[].state` 显示 `Suspended`。
- **最大执行时长默认值与上限（`maxExecutionTime`）**：队列级 `maxExecutionTime` / `spot.maxExecutionTime` 投影到目标 Namespace 标签 `workspace.scclabs.dev/max-exec-time-ondemand` 与 `workspace.scclabs.dev/max-exec-time-spot`。Webhook 在工作负载省略 `kueue.x-k8s.io/max-exec-time-seconds` 时自动注入默认值，同时在 `CREATE`/`UPDATE` 阶段强制执行上限约束——显式值超过目标队列上限（或非法/`<= 0`）将被拒绝，切换队列时按目标队列上限重新校验；配合 `tenant-policy` 在 Pod `UPDATE` 阶段锁定该标签不可变（仅 `kueue-system` 与受信任控制器可修改），防止租户绕过或延长超时限制。
- **潮汐 GPU 集群（纯 Spot）**：在 `workspace-platform` 设置 `compute.ondemandEnabled: false` 与 `compute.defaultQueue: spot`（或在单租户 CR 设置），即可关闭按需队列、仅开放 `spot` 队列并让缺省提交自动落入 `spot`（对齐 `kp-spot-opportunistic`，准入层禁止高优先级混入）。

### 拓扑感知调度（Kueue TAS）

- 在 `ResourcePool` 上声明 `spec.topologyLevels`（最多 8 个按从粗到细排列的节点标签键，如 `["nvidia.com/superpod-su", "kubernetes.io/hostname"]`），`CohortProjectionReconciler` 自动投影 Kueue `Topology`（命名为 `ws-topo-<pool>` 或显式 `spec.topologyName`）并在对应 `ResourceFlavor` 上绑定 `spec.topologyName`。
- 若仅填写 `spec.topologyName`（不填 `topologyLevels`），则直接引用集群中已由管理员预建的外部 Kueue `Topology`。
- 在平台配置 `compute.defaultTopologyLevels` 设置默认拓扑层级时，未单独配置拓扑的 GPU 池自动投影并复用默认拓扑 `ws-topo-default`。

### N+1 热备

- 若集群存在至少一个声明了 `guaranteedGPUs > 0` 的租户队列（或池级显式设置了 `spec.hotSpareNodes`），按节点级预留 N+1 热备（池级 `spec.hotSpareNodes` 优先，否则继承平台配置 `compute.defaultHotSpareNodes`，默认 `1`）；
- 若该硬件族无任何保底承诺（例如纯 `spot` 潮汐集群）且未显式指定 `spec.hotSpareNodes`，则热备自动归零（`hotSpareGPU = 0`），100% 释放上线节点算力供 `spot` 消费；
- 三种状态：`Ready`（余量 ≥ 0）、`Degraded`（可调度 GPU 低于保底需求 + 热备，仅收窄借用额度）、`Oversubscribed`（可调度 GPU < 租户保底总和，触发 `WorkspaceCohortOversubscribed` 严重告警与 Kubernetes 事件）。
