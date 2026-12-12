# 架构与调度机制

## 四层职责

| 层 | 对象 | 职责 |
| --- | --- | --- |
| 硬件规格 | `InstanceType` | 定义可选算力切片（CPU、内存、多厂商 GPU / 受控 MIG、RDMA、节点选择器、容忍度），供 Webhook 注入与前端展示（仅 Tier 0 集群管理员可写） |
| 物理供给 | `ResourcePool` | 节点归属、污点权属同步、N+1 热备、Kueue TAS 拓扑声明（`topologyLevels`/`topologyName`）、动态可调度容量、桶化空闲槽位（`freeGPUBuckets`）与截断保护（`nodeSlotsTruncated`）；仅 Tier 0 可写 |
| 逻辑调度 | Kueue（`Topology` / `ResourceFlavor` / `Cohort` / `ClusterQueue` / `LocalQueue`） | CPU / 内存 / 多厂商 GPU 配额、三层正交队列（`reserved` / `ondemand` / `spot`）、分级部门 Cohort、Fair Sharing、保底与借用夺回、拓扑感知调度（TAS）与 `Hold`/`HoldAndDrain` |
| 租户预设 | `WorkspaceTemplate` | Tier 0 集群管理员维护的模板目录（`spec.defaults.{network,quota,compute,storagePools,resourcePools,deletionProtection,lifecycle}`），供 `Workspace.spec.templateRef` 在创建时 `Once` 合并（仅 Tier 0 可写） |
| 租户边界 | `Workspace` | 唯一租户治理入口：管理托管或纳管的 Namespace（自定义元数据、`expiresAt` 生命周期、`deletionProtection` 防删锁、共享资源同步），并在进程内按需分阶段投影网络隔离、配额（含 `storagePools` 白名单与 `LimitRange`）、三层算力队列与托管 RoleBinding TTL/冻结；租户访问控制由零 CRD 原生方案（`pkg/access` + `kubectl ws access`）直接编排标准 SA/`RoleBinding`/`TokenRequest` |

设计原则：

- **核心零耦合、外部与兄弟集成全按需（`integrations.*`）**。默认安装仅覆盖核心 Kubernetes 资源与 4 个 `workspace.scclabs.dev` CRD，不硬编码任何兄弟项目（`devbox`、`overlayNRI`、`juicefsMask`、`gatewayAPI`）或第三方 AI 算子（`kubeflow`、`ray`、`jobset`、`lws`、`agents`）。启用任意 `integrations.*` 后，Helm Chart 自动通过 Kubernetes `ClusterRole` `aggregationRule`、`workspace-platform` ConfigMap、Webhook 规则与 VAP 统一联动。多租户监控（`scclabs/observability`）、镜像仓库/构建命名空间（`scclabs/imgbuild`）与数据资产管理作为独立项目解耦部署。
- **计算配额由 Kueue 托管**。Operator 默认不创建 `LimitRange`（仅当 `quota.limitRange` 显式配置时投影 `LimitRange/namespace-limits`），默认 `ResourceQuota` 中不出现 `cpu` / `memory` / `nvidia.com/gpu`（在关闭 Kueue 或 `Optional` 模式下可通过 `quota.maxCPU` / `maxMemory` / `maxGPUs` 显式限制）。
- **节点上下线归外部，动态容量自动收敛**。外部潮汐控制器直接执行节点 `cordon`/`drain`/上下线或打 `workspace.scclabs.dev/node-warming` 污点；`ResourcePool` 与 `CohortProjectionReconciler` 只统计 Ready 且未 Cordon/未预热的节点，自动更新根 Cohort `root-gpu-pool` 的弹性容量。
- **租户策略不依赖 Webhook，且 Webhook 零 CRD 查询**。`suspend`、`resourcePools`、`storagePools` 全部由 `ResourceQuota` 与 Kueue 对象强制执行；`PodMutator`（拦截 `pods` `CREATE` 与 `pods/ephemeralcontainers` `UPDATE`）与 `WorkloadMutator` 仅读取目标 Namespace 标签完成注入，并通过 K8s 1.30+ CEL `matchConditions`（`not-deleting`、`skip-noop-update`）过滤删除与无变化更新；安全底线由 `ValidatingAdmissionPolicy`（VAP）兜底。
- **仅支持 Kueue `v1beta2`**。集群没有该 API 或设置了 `kueue.enabled=false` 时，队列、Cohort、`Topology` 与 `ResourceFlavor` 相关逻辑自动跳过。
- **Cilium 与 MultiNetworkPolicy 可选**。网络隔离始终渲染双栈 IPv4/IPv6 标准 `NetworkPolicy`（支持 `Dedicated` 网关的严格 `NamespaceSelector` 隔离）；集群存在 `CiliumNetworkPolicy` CRD 时额外渲染 Cilium 策略以获得 FQDN 级别出口控制；存在 `MultiNetworkPolicy` CRD 且配置了 RoCE NAD 时同步渲染辅网卡隔离。

## 控制器与数据流

```text
Node ──► NodeHardwareProbeReconciler ──► 节点硬件标签(多厂商 GPU) / elastic-* ResourcePool / InstanceType / PriorityClass
                                              │
ResourcePool ──────────────────────────► ResourcePoolReconciler ──► 节点污点同步、动态容量、freeGPUBuckets 与 nodeSlots
                                              │
Workspace (compute) ───────────────────► CohortProjectionReconciler ──► Kueue Topology + ResourceFlavor (<family>)
                                              │                         + 根 Cohort (root-gpu-pool) + 部门中间 Cohort
                                              ▼
WorkspaceTemplate (Tier 0) ──► Workspace.spec.templateRef (Once) ──► 创建时合并 defaults 到 Workspace
Workspace ──────────────────► WorkspaceReconciler（进程内分阶段投影）
                                ├─► Namespace / namespaceMetadata / expiresAt / PSA baseline / 平台管理员 RBAC
                                ├─► Network 阶段 ──► NetworkPolicy (+ CiliumNetworkPolicy + MultiNetworkPolicy + ReferenceGrant)
                                ├─► Quota 阶段   ──► ResourceQuota（含 storagePools 白名单）+ 可选 LimitRange
                                ├─► Queue 阶段   ──► Kueue LocalQueue + ClusterQueue (reserved/ondemand/spot) + NS 治理标签
                                ├─► RBAC 生命周期 ──► 托管 Tier 2 RoleBinding TTL 到期清理与到期冻结
                                └─► SharedResources 同步 ──► NamespaceSyncReconciler (ConfigMap / 带 shareable=true 的 Secret)
```

`CohortProjectionReconciler` 仅在同时启用 `--enable-resourcepool-controller`（或 `controllers.resourcePool=true`）且集群提供 Kueue `v1beta2` 时在 `shardID == 0` 上注册。

### 组件职责

| 组件 | 行为 |
| --- | --- |
| `NodeHardwareProbeReconciler` | 识别 NVIDIA（`nvidia.com/gpu`）、平台 `gpu.resourceNames` 配置项及通用 `*/gpu` / `huawei.com/Ascend*` 加速卡；写入归一化标签（`gpu-model`、`rdma`）；为未显式归池节点合成 `elastic-<family>` 池；扣除系统预留后生成切片 `InstanceType`；启动时创建 4 个平台 `PriorityClass` |
| `ResourcePoolReconciler` | 按 `spec.nodeSelector` 匹配节点；通过节点注解 `workspace.scclabs.dev/managed-pool-taints` 与 Finalizer 管理污点权属；自动剔除不健康节点；统计 `freeGPUBuckets`、有界 `nodeSlots`（超限时置 `nodeSlotsTruncated: true`）、`hotSpareGPU`、`reclaimableSpotGPU` 并上报 Prometheus 指标与事件 |
| `CohortProjectionReconciler` | 聚合节点、池与所有 `Workspace` 的 `reserved` 保底配额，校验 N+1 不变量，投影单层 `ResourceFlavor`（`<family>`，关联可选 TAS `Topology`）、唯一根 Cohort `root-gpu-pool` 以及受管部门中间 Cohort（`workspace.scclabs.dev/cohort-managed`） |
| `WorkspaceReconciler` | 唯一租户控制器：维护新建或纳管（`adoptExistingNamespace: true`）的 Namespace、合并 `WorkspaceTemplate` 默认值，并按需执行进程内 Network / Quota / Queue 投影阶段与受管 RoleBinding TTL/冻结生命周期；未配置对应 `spec.*` 时自动清理对应托管资源 |
| `NamespaceSyncReconciler` | 负责将平台 `sharedResources`（ConfigMap 与带 `workspace.scclabs.dev/shareable=true` 标签的 Secret）以及 CSI 掩码 ConfigMap 镜像同步到租户 Namespace |
| `PodMutator` / `WorkloadMutator`（可选） | `--enable-webhook` 且启用 `workspace` 或 `queue` 控制器时注册 `/mutate--v1-pod`（拦截 `pods` `CREATE` 与 `pods/ephemeralcontainers` `UPDATE`）与 `/mutate-workload`（带 `not-deleting`/`skip-noop-update` CEL 过滤）：基于目标 Namespace 标签完成默认队列、规格资源、最大执行时长、Job TTL、受控 MIG、可选 CSI 掩码与 RDMA 注入 |

## 存量 Namespace 纳管、`<ns>-build` 豁免与解耦集成

### 存量 Namespace 非侵入纳管（`adoptExistingNamespace: true`）

- 将 `Workspace.spec.namespace` 指向已有业务 Namespace 并设置 `adoptExistingNamespace: true`（仅集群管理员可设置，且不可变）：
- **非侵入默认**：保留既有 `default` ServiceAccount 与 PSA 标签，默认不开启 `syncSharedResources` 与 `enforceSecurityPolicy`（均可通过 `spec.syncSharedResources` / `spec.enforceSecurityPolicy` 按需显式开启），`instanceTypePolicy` 默认 `Optional` 以兼容存量原生负载；
- **保留/系统 Namespace 防护**：拒绝纳管 `default`、`kube-*`、`*-build`、平台/身份 Namespace、`cert-manager`、`cilium-secrets` 及受信任控制器命名空间；
- **无损解绑**：删除已纳管的 `Workspace` 时仅剥离 `workspace.scclabs.dev/*` 标签与托管策略，绝不删除原有 Namespace。

### `<ns>-build` 伴生构建命名空间豁免与兄弟仓库边界

镜像仓库项目与伴生 `<ns>-build` 构建命名空间的生命周期由 `scclabs/imgbuild` 管理，多租户监控凭据由 `scclabs/observability` 管理。`workspace` 在准入与命名层保留清晰边界：

- `Workspace` 名称与 `spec.namespace` 禁止以 `-build` 结尾；
- 所有租户 VAP 的 `not-build-namespace` 条件统一跳过 `endsWith('-build')` 命名空间；
- Tier 1 `platform-rb-scope-policy` 明确禁止在 `endsWith('-build')` 命名空间内创建/修改/删除 `RoleBinding`；
- `secret-policy` 通过 `admissionPolicy.protectedManagedBy`（默认 `["workspace", "imgbuild", "observability"]`）与 `admissionPolicy.reservedSecretNames`（默认 `["imgbuild-registry-pull", "observability-credentials", "observability-grafana-login"]`）保护兄弟组件凭据，并通过 `trustedServiceAccountPrefixes` 放行对应系统控制器。

### 解耦集成架构（`integrations.*`）

- **默认零耦合**：核心 Chart 默认将全部 `integrations.*` 开关设为 `false`，仅安装核心 Kubernetes 工作负载规则、核心租户安全 VAP 与最小 RBAC，无任何第三方 CRD 依赖；
- **声明式按需开启**：每个集成开关同时联动 4 层：
  1. **聚合 RBAC**：安装带 `workspace.scclabs.dev/aggregate-to-{admin,edit,view,external-runner,catalog-viewer}: "true"` 标签的独立 `ClusterRole`；
  2. **Webhook 与 `manager-role`**：仅在对应开关开启时为第三方 CRD 添加 Webhook 规则与只读 `get` 权限；
  3. **VAP 规则**：按需启用 `devbox-policy` / `devbox-image-policy`、`overlay.nri.scclabs.dev/*`、`workspace-jfs-mask`、`httproute-policy` 及第三方工作负载队列规则，并自动将对应控制器命名空间加入 `trustedControllerNamespaces`；
  4. **`workspace-platform` ConfigMap**：同步写入 `integrations.{devbox,overlayNRI,gatewayAPI}`、`storage.csiConfigMasks` 与 `security.trustedControllerNamespaces`。

## 横向分片、模板合并与健康探测

- **可选分片（`manager.sharding`）**：默认关闭（`shardCount=1`）。启用后向 Manager 注入 `--shard-id` / `--shard-count`，租户级控制器（`Workspace`、`NamespaceSync`）按 `metadata.namespace` 哈希取模分片；`ResourcePool` / `CohortProjection` / `NodeHardwareProbe` 等集群级控制器仅在 `shardID == 0` 运行。
- **`WorkspaceTemplate` 合并语义**：`templateRef.syncPolicy: Once` 在 `Workspace` 创建时一次性合并默认值，不覆盖租户已显式设置的字段，避免模板后续变更影响存量生产租户；`templateRef` 在 `UPDATE` 阶段受 `adopt-scope-policy` 保护，Tier 1 不可改指向。
- **不健康节点自动剔除**：通过平台配置 `resourcePool.unhealthyNodeConditions` / `unhealthyNodeLabels` 匹配硬件故障节点，`ResourcePoolReconciler` 将其从 `schedulableGPU` 剔除，并可触发 `WorkspaceResourcePoolUnhealthyNodes` 告警。

## 调度机制

### PriorityClass

Manager 在启用 `resourcepool` 控制器时于启动阶段创建（只创建不存在的，不覆盖管理员修改）：

| PriorityClass | 值 | 抢占策略 | 用途 |
| --- | ---: | --- | --- |
| `ws-serving` | `10000` | `PreemptLowerPriority` | 在线推理与高优常驻服务 |
| `ws-interactive` | `5000` | `PreemptLowerPriority` | 交互式开发、Notebook 与调试环境 |
| `ws-batch` | `1000` | `PreemptLowerPriority` | `reserved` / `ondemand` 队列默认注入的通用训练与批处理 |
| `ws-spot` | `-1000` | `Never` | 机会主义 Spot（`spot` 队列强制且缺省注入，不抢占常规负载） |

同时，Kueue 队列级 `WorkloadPriorityClass`（`ws-reserved`: `10000`、`ws-ondemand`: `1000`、`ws-spot`: `-1000`）与 Pod `PriorityClass` 解耦：`ondemand` 的跨租户借用抢占阈值为 `-100`，确保按量借用仅抢占 `ws-spot (-1000)` 而绝不跨租户互抢 `ws-ondemand (1000)`。

### Kueue 三层正交队列、分级 Cohort 与 Fair Sharing

每个开启 `spec.compute` 的 `Workspace` 按需生成最多 3 条正交 `LocalQueue` / `ClusterQueue`：

| 队列 | LocalQueue 名 | ClusterQueue 名 | 计费与配额语义 |
| --- | --- | --- | --- |
| 预付费保底 | `reserved` | `<ns>-reserved` | `nominalQuota = reserved.quotas[].gpus`，`borrowingLimit = 0`（绝不超支），支持 `lendingLimitGPUs` 控制空闲出借 |
| 后付费按量 | `ondemand` | `<ns>-ondemand` | `nominalQuota = 0`，从 Cohort 借用弹性算力，可通过 `borrowLimitByFamily` 按硬件族封顶 |
| 后付费抢占 | `spot` | `<ns>-spot` | `nominalQuota = 0`，机会主义借用，缺省注入 `ws-spot`，准入层禁止混入高优先级 |

Flavor 统一按硬件族命名为 `<family>`（`naming.HardwareFamilyKey(gpuModel, rdma)`，如 `h800-rdma`、`5090-rdma`、`mi300x`，纯 CPU 为 `cpu`），并覆盖集群发现的全部多厂商 GPU 与 RDMA 扩展资源。

- **分级部门 Cohort（`cohort`）**：未配置时 `ClusterQueue` 直接挂在根 Cohort `root-gpu-pool` 下；配置 `cohort: <dept>` 时，`CohortProjectionReconciler` 自动创建并维护中间部门 Cohort（`parentName: root-gpu-pool`），使同部门工作空间优先在部门内互相借用，空闲时再向上跨部门共享。
- **Fair Sharing（`fairSharingWeight`）**：在 `Workspace.spec.compute.fairSharingWeight`（范围 `1..10000`）配置，或通过平台配置 `compute.enableFairSharing: true` 全局启用默认权重。
- **暂停与排空（`suspend` / `suspendPolicy`）**：`suspend: true`（或 `Workspace.spec.expiresAt` 到期触发自动暂停）时，将所有托管 `ClusterQueue` 的 `stopPolicy` 设为 `Hold`（默认，仅拦截新任务入队）或 `HoldAndDrain`（同时驱逐运行中工作负载）。
- **最大执行时长默认值与上限（`maxExecutionTime`）**：队列级 `reserved.maxExecutionTime` / `ondemand.maxExecutionTime` / `spot.maxExecutionTime`（缺省回退 `compute.maxExecutionTime`）投影到目标 Namespace 标签。Webhook 对 `spot` 队列全量负载以及 `reserved`/`ondemand` 中的批处理与独立 Pod 自动补齐默认值并在 `CREATE`/`UPDATE` 阶段强制执行上限约束，同时对 `reserved`/`ondemand` 中的常驻服务（`Deployment`/`StatefulSet` 及其子 Pod）跳过默认超时注入以避免定时误杀；`tenant-policy` 在 Pod `UPDATE` 阶段锁定该标签不可变。
- **潮汐 GPU 集群（纯 Spot）与辅助服务队列**：在 `workspace-platform` 或单租户 `Workspace.spec.compute` 设置 `ondemand.enabled: false` 与 `defaultQueue: spot`，即可仅开放 `spot` 队列并让缺省提交自动落入 `spot`。若租户在潮汐集群仍需自建常驻纯 CPU 辅助服务（如 `fileserver`），可保持 `ondemand.enabled: true` 并将各 GPU 硬件族的 `ondemand.borrowLimitByFamily` 设为 `0`（禁借 GPU、仅放行稳定 CPU 辅助负载）；平台托管的常驻辅助服务则由授信 SA 直通（自动签发 `trusted-workload=true`）或一次性辅助任务打标 `workspace.scclabs.dev/workload-role=helper` 免队列运行。

### 拓扑感知调度（Kueue TAS）

- 在 `ResourcePool` 上声明 `spec.topologyLevels`（最多 8 个按从粗到细排列的节点标签键，如 `["nvidia.com/superpod-su", "kubernetes.io/hostname"]`），`CohortProjectionReconciler` 自动投影 Kueue `Topology`（命名为 `ws-topo-<pool>` 或显式 `spec.topologyName`）并在对应 `ResourceFlavor` 上绑定 `spec.topologyName`。
- 若仅填写 `spec.topologyName`（不填 `topologyLevels`），则直接引用集群中已由管理员预建的外部 Kueue `Topology`。
- 在平台配置 `compute.defaultTopologyLevels` 设置默认拓扑层级时，未单独配置拓扑的 GPU 池自动投影并复用默认拓扑 `ws-topo-default`。

### N+1 热备

- 若集群存在至少一个声明了 `reserved.quotas[].gpus > 0` 的租户队列（或池级显式设置了 `spec.hotSpareNodes`），按节点级预留 N+1 热备（池级 `spec.hotSpareNodes` 优先，否则继承平台配置 `compute.defaultHotSpareNodes`，默认 `1`）；
- 若该硬件族无任何保底承诺（例如纯 `spot` 潮汐集群）且未显式指定 `spec.hotSpareNodes`，则热备自动归零（`hotSpareGPU = 0`），100% 释放上线节点算力；
- 三种状态：`Ready`（余量 ≥ 0）、`Degraded`（可调度 GPU 低于保底需求 + 热备，仅收窄借用额度）、`Oversubscribed`（可调度 GPU < 租户保底总和，触发 `WorkspaceCohortOversubscribed` 严重告警与 Kubernetes 事件）。
