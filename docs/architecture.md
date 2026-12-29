# 架构与调度机制

## 四层职责

| 层 | 对象 | 职责 |
| --- | --- | --- |
| 硬件规格 | `InstanceType` | 定义可选算力切片（CPU、内存、多厂商 GPU / 受控 MIG、RDMA、节点选择器、容忍度），供 Webhook 注入与前端展示（仅 Tier 0 集群管理员可写） |
| 物理供给 | `ResourcePool` | 节点归属、污点权属同步、N+1 热备、Kueue TAS 拓扑声明（`topologyLevels`/`topologyName`）、动态可调度容量、桶化空闲槽位（`freeGPUBuckets`）与截断保护（`nodeSlotsTruncated`）；仅 Tier 0 可写 |
| 逻辑调度 | Kueue（`Topology` / `ResourceFlavor` / `Cohort` / `ClusterQueue` / `LocalQueue`） | CPU / 内存 / 多厂商 GPU 配额、三层正交队列（`reserved` / `ondemand` / `spot`）、默认共享弹性 `ClusterQueue`（`shared-<cohort>-*`）、分级部门 Cohort、Fair Sharing、保底与借用夺回、拓扑感知调度（TAS）与 `Hold`/`HoldAndDrain` |
| 租户预设 | `WorkspaceTemplate` | Tier 0 集群管理员维护的模板目录（`spec.defaults.{network,quota,compute,registry,storagePools,resourcePools,agentAccess,deletionProtection,lifecycle}`），在 `Workspace` 创建期一次性物化到 `Workspace.spec`（仅 Tier 0 可写） |
| 租户边界 | `Workspace` | 唯一租户治理入口：管理托管或纳管的 Namespace（自定义元数据、`expiresAt` 生命周期、`deletionProtection` 防删锁、共享资源同步），并在进程内按需分阶段投影网络隔离、配额（含 `storagePools` 白名单与 `LimitRange`）、三层算力队列与托管 RoleBinding TTL/冻结；租户访问控制由纯 `client-go` 零 CRD 原生方案（`pkg/access` + `kubectl ws access`）直接编排标准 SA/`RoleBinding`/`TokenRequest` |

设计原则：

- **核心零外部耦合、外部与兄弟集成全按需（`integrations.*`）**。默认安装仅覆盖核心 Kubernetes 资源与 4 个 `workspace.scclabs.dev` CRD，默认渲染产物中 **0 硬编码**任何兄弟项目（`imgbuild`、`observability`、`devbox`、`training`、`inference`、`overlayNRI`、`juicefsMask`、`gatewayAPI`）或第三方 AI 算子/CNI（`spiderpool`、`kubeflow`、`ray`、`jobset`、`lws`、`agents`）。启用任意 `integrations.*` 后，Helm Chart 自动通过 Kubernetes `ClusterRole` `aggregationRule`、`workspace-platform` ConfigMap、Webhook 规则、`--enabled-integrations` 参数与 VAP 统一联动；内部全栈部署可叠加 `charts/workspace/presets/scclabs-ecosystem-values.yaml`。
- **计算配额由 Kueue 托管**。Operator 默认不创建 `LimitRange`（仅当 `quota.limitRange` 显式配置时投影 `LimitRange/namespace-limits`），默认 `ResourceQuota` 中不出现 `cpu` / `memory` / `nvidia.com/gpu`（在关闭 Kueue 或 `Optional` 模式下可通过 `quota.maxCPU` / `maxMemory` / `maxGPUs` 显式限制）。
- **节点上下线归外部，动态容量自动收敛**。外部潮汐控制器直接执行节点 `cordon`/`drain`/上下线或打 `workspace.scclabs.dev/node-warming` 污点；`ResourcePool` 与 `CohortProjectionReconciler` 只统计 Ready 且未 Cordon/未预热/硬件健康的节点，自动更新根 Cohort `root-gpu-pool` 的弹性容量。
- **Webhook 零 APIServer 网络查询（纯本地内存投影缓存）**。`suspend`、`resourcePools`、`storagePools` 全部由 `ResourceQuota` 与 Kueue 对象强制执行；`WorkspaceMutator` 在 `Workspace` 创建期将 `WorkspaceTemplate` 默认值直接物化至 `Workspace.spec`；`PodMutator`（拦截 `pods` `CREATE` 与 `pods/ephemeralcontainers` `UPDATE`）与 `WorkloadMutator`（含 `*/scale` 子资源）100% 命中本地内存投影缓存读取物化后的 `Workspace`、`InstanceType` 及 `Secret`/`ConfigMap`/属主 `PartialObjectMetadata` 摘要，消除热路径 APIServer GET RTT，并通过 K8s 1.30+ CEL `matchConditions`（`not-deleting`、`skip-noop-update`）过滤删除与无变化更新；安全底线由 `ValidatingAdmissionPolicy`（VAP）兜底。
- **仅支持 Kueue `v1beta2`**。集群没有该 API 或设置了 `kueue.enabled=false` 时，队列、Cohort、`Topology` 与 `ResourceFlavor` 相关逻辑自动跳过。
- **Cilium 与 MultiNetworkPolicy 可选**。网络隔离支持 `kubernetes` / `cilium` / `dual` 网络引擎语义：开启 `integrations.cilium.enabled=true`（或配置 `network.engine` 为 `cilium`/`dual` 自动开启）且集群存在 `CiliumNetworkPolicy` CRD 时提供 FQDN 级别出口控制与宿主机高危端口封禁；存在 `MultiNetworkPolicy` CRD 且配置了 RoCE NAD 时同步渲染辅网卡隔离。

## 控制器与数据流

```text
Node ──► NodeHardwareProbeReconciler ──► 节点硬件标签(多厂商 GPU) / elastic-* ResourcePool / InstanceType
                                              │
ResourcePool ─────────────────────────► ResourcePoolReconciler ─────────► 节点污点同步、动态容量、freeGPUBuckets 与 nodeSlots
                                              │
Workspace (compute) + Node + Pool ────► CohortProjectionReconciler ─────► Kueue Topology + ResourceFlavor (<family>)
                                              │                           + WorkloadPriorityClass + 根/部门 Cohort
                                              │                           + 共享弹性 ClusterQueue (shared-<cohort>-*)
                                              │                           + 发布 ConfigMap/workspace-hardware-catalog
                                              ├──► HardwareCatalogSyncReconciler（分片读取 ConfigMap，零 Node Watch）
Kueue Workload ───────────────────────► WorkloadAccountingReconciler ───► workspace_compute_gpu_seconds_total 计量累加
                                              ▼
WorkspaceTemplate (Tier 0) ──► WorkspaceMutator (CREATE 物化到 Workspace.spec)
Workspace ──────────────────► WorkspaceReconciler（进程内分阶段投影 + 输入指纹稳态短路）
                                ├─► Namespace / namespaceMetadata / expiresAt / PSA baseline / 平台管理员 RBAC
                                ├─► Network 阶段 ──► NetworkPolicy (+ CiliumNetworkPolicy + MultiNetworkPolicy + ReferenceGrant)
                                ├─► Quota 阶段   ──► ResourceQuota（含 storagePools 白名单）+ 可选 LimitRange
                                ├─► Queue 阶段   ──► Kueue LocalQueue + 专属/共享 ClusterQueue + queue-managed 治理标签
                                ├─► RBAC 生命周期 ──► 托管 Tier 2 RoleBinding TTL 到期清理与到期无损冻结/恢复
                                └─► 共享资源阶段 ──► Workspace 托管 NS 的 ConfigMap / 带 shareable=true 的 Secret 与 CSI 掩码
独立 sync-shared/access-enabled NS ───► NamespaceSyncReconciler（仅服务非 Workspace 独立命名空间）
```

`CohortProjectionReconciler` 与 `WorkloadAccountingReconciler` 仅在启用 `resourcePool` 控制器、集群提供 Kueue `v1beta2` 且运行在集群级全局模式（`--mode=global`，或非 `workspace-shard` 模式下 `shardID == 0`）时注册；`--mode=workspace-shard` 下即使 `shardID == 0` 也不运行任何集群级全局控制器。

### 组件职责

| 组件 | 行为 |
| --- | --- |
| `NodeHardwareProbeReconciler` | 识别 NVIDIA（`nvidia.com/gpu`）、平台 `gpu.resourceNames` 配置项及通用 `*/gpu` / `huawei.com/Ascend*` 加速卡；写入归一化标签（`gpu-model`、`rdma`）；为未显式归池节点合成 `elastic-<family>` 池（豁免 `hardware-unhealthy`/`node-warming` 与池托管污点）；扣除系统预留后确定性生成切片 `InstanceType` |
| `HardwareCatalogSyncReconciler` | 在 `workspace-shard` 与非 0 分片进程监听并读取 `ConfigMap/workspace-hardware-catalog` 维护内存不可变硬件目录快照，实现分片零 `Node` Watch |
| `ResourcePoolReconciler` | 依托零 DeepCopy `ClusterTopologyIndex` 与 64 桶分片锁 `NodePodAccountingIndex`，O(1) 路由 Pod/Node 事件、乐观锁同步污点、自动剔除硬件不健康节点并上报容量指标 |
| `CohortProjectionReconciler` | 聚合节点、池与所有物化后 `Workspace` 的 `reserved` 保底配额，校验 N+1 不变量，O(1) 推导共享弹性 `ClusterQueue`（`shared-<cohort>-{ondemand,spot}`）、`ResourceFlavor`、`Topology`、分级 Cohort 与 `WorkloadPriorityClass`（`ws-reserved`/`ws-ondemand`/`ws-spot`），并发布 `ConfigMap/workspace-hardware-catalog` |
| `WorkloadAccountingReconciler` | 使用裁剪后的轻量 Kueue `Workload` 投影缓存监听作业完成/抢占事件，通过 24h TTL + 有界 FIFO `dedupRing` 去重累加 `workspace_compute_gpu_seconds_total`，并监听 `Workspace` 删除实时回收与防复活 |
| `WorkspaceReconciler` | 唯一租户核心控制器：基于 `dirtyStages` 位掩码与输入摘要短路分阶段执行 Namespace / Network / Quota / Queue / RBAC / 共享资源投影与到期冻结/吊销，零同步外部 HTTP 调用 |
| `WorkspaceRegistryReconciler`（可选） | 独立异步 Harbor 控制器（专属队列、4 并发、15s 超时、令牌桶限流与 5 次失败/30s 熔断）：通过控制器只读 `Workspace.Status.Registry` 管理项目、策略、双槽拉取 Robot 抖动轮换与删除清理，与主协调热路径完全解耦 |
| `ShardRebalancer` | 在 `global`（或 Shard 0）启动期一次性扫描并批量修正因变更 `--shard-count` 产生的过期 `workspace.scclabs.dev/shard` 标签（含终止中 Workspace 及独立 `access-enabled`/`sync-shared` Namespace） |
| `NamespaceSyncReconciler` | 严格仅服务**非 Workspace 托管**的独立 `sync-shared=true` / `access-enabled=true` Namespace，镜像 `sharedResources` 与 CSI 掩码 ConfigMap，并定时巡检独立命名空间过期 RoleBinding 与 SA 吊销（与 `WorkspaceReconciler` 零职责重叠） |
| `WorkspaceMutator` / `PodMutator` / `WorkloadMutator`（可选） | 启用 Webhook 时注册 `/mutate-workspace-scclabs-dev-v1alpha1-workspace`、`/mutate--v1-pod` 与 `/mutate-workload`，基于 SIEVE 缓存、`singleflight` 合并与纯本地投影缓存实现微秒级零 APIServer GET 准入 |

## 存量 Namespace 纳管、可配置豁免与解耦集成

### 存量 Namespace 非侵入纳管（`adoptExistingNamespace: true`）

- 将 `Workspace.spec.namespace` 指向已有业务 Namespace 并设置 `adoptExistingNamespace: true`（仅集群管理员可设置，且不可变）：
- **非侵入默认**：保留既有 `default` ServiceAccount，默认不开启 `syncSharedResources`（可通过 `spec.syncSharedResources` 显式开启）；普通新建 Workspace 的 `instanceTypePolicy` 缺省为 `Strict`（实例规格强制），而存量纳管 Namespace 在未显式声明 `spec.compute.instanceTypePolicy` 时为棕地兼容默认投影为 `Optional`（如需对纳管命名空间开启规格强制，须在 `Workspace` 上显式声明 `spec.compute.instanceTypePolicy: Strict`）；
- **纳管不是安全豁免**：`adoptExistingNamespace: true` 与托管 Namespace 投影同一套准入层 —— 未显式声明 `spec.enforceSecurityPolicy` 时同样打上 `workspace.scclabs.dev/security-policy=enforce`（绑定租户零信任准入策略族）与 `webhook-mutate=true`；PSA 三层按「只补齐未声明的键」投影（平台 `podSecurity` 默认 `enforce`/`audit`/`warn` 均为 `baseline`），Namespace 自身已声明的键一律不改写（哪怕显式声明更宽松的 `privileged`），因此纳管后 `enforce` 必然存在，除非显式 opt-out；前缀下与三层无关的键既不算声明也不被改写。纳管既有 Namespace 的默认例外只剩两条：未显式声明 `spec.compute.instanceTypePolicy` 时投影 `Optional`，以及 `syncSharedResources` 缺省关闭；棕地工作负载暂时无法满足租户准入门槛时，由集群管理员在 `Workspace` 上显式写 `spec.enforceSecurityPolicy: false` 退出（VAP `adopt-scope-policy` 只允许集群管理员设置，Tier 1 平台管理员不可）；
- **保留/系统 Namespace 防护**：拒绝纳管 `default`、`kube-*`、平台/身份 Namespace、`cert-manager`、`cilium-secrets` 及受信任控制器命名空间；
- **无损解绑**：删除已纳管的 `Workspace` 时仅剥离 `workspace.scclabs.dev/*` 标签与托管策略，绝不删除原有 Namespace。

### 零外部耦合与内部生态预设（`presets/scclabs-ecosystem-values.yaml`）

核心 Chart 默认不硬编码任何兄弟项目或第三方 CNI：

- `admissionPolicy.protectedManagedBy` 默认 `["workspace"]`；
- `admissionPolicy.reservedSecretNames` 默认 `[]`；
- `admissionPolicy.exemptNamespaceSuffixes` 默认 `[]`（不再硬编码 `-build` 后缀）；
- `admissionPolicy.imagePolicy.enabled` / `forbidLatestTag` 默认 `true`（标签规范默认生效，拒绝 `:latest` 与无 tag 镜像），`allowedRegistries` 默认 `[]` —— 仓库白名单依赖站点信息，不作默认值填充；
- `admissionPolicy.cniStatusServiceAccounts` 默认仅包含标准 Multus SA（`kube-system/multus`、`kube-system/kube-multus-ds`），`admissionPolicy.cniAnnotationPrefixes` 默认包含 5 个主流 CNI 前缀（`k8s.v1.cni.cncf.io/`、`v1.multus-cni.io/`、`cni.projectcalico.org/`、`whereabouts.cni.cncf.io/`、`k8s.ovn.org/`；开启 `integrations.multus.enabled=true` 时自动追加 `ipam.spidernet.io/`）；
- 当需要与 `scclabs/imgbuild`、`scclabs/observability`、`devbox`、`training`、`inference`、`overlay-nri`、`juicefs-mask` 及 Spiderpool 协同部署时，通过 `-f charts/workspace/presets/scclabs-ecosystem-values.yaml` 一键叠加全部配置。

### 解耦集成架构（`integrations.*`）

- **默认零耦合**：核心 Chart 默认将全部 13 个 `integrations.*` 开关设为 `false`（含 `cilium` 与 `multus`），仅安装核心 Kubernetes 工作负载规则、核心租户安全 VAP 与最小 RBAC，无任何第三方 CRD 依赖；
- **声明式按需开启**：每个集成开关同时联动 5 层：
  1. **聚合 RBAC**：通过 `workspace.resourceName` 安装带 `workspace.scclabs.dev/aggregate-to-{edit,view,external-runner,agent-runner,catalog-viewer}: "true"` 标签的独立 `ClusterRole`（`workspace-admin` 自动聚合 `admin`/`edit`/`view`，`workspace-edit` 自动聚合 `edit`/`view`）；
  2. **Webhook 与 `manager-role`**：仅在对应开关开启时为第三方 CRD 添加 Webhook 规则与只读 `get`/`list`/`watch` 权限；
  3. **Manager 参数**：自动注入 `--enabled-integrations=<csv>`，确保控制器与 Webhook 的集成信任边界与 Helm 渲染强绑定；
  4. **VAP 规则**：按需在稳定的底层资源面（`Pod`、`Secret`、`HTTPRoute`）启用 `DevBox` 定向最小放行、`overlay.nri.scclabs.dev/*`、`workspace-jfs-mask`、`httproute-policy` 保护，并自动将对应控制器命名空间加入 `trustedControllerNamespaces`；所有现有及未来 Kueue 工作负载统一由 `kueue-workload-policy`（`kueue.x-k8s.io/Workload`）与 `tenant-policy`（`v1/Pod`）兜底，无需为第三方 CRD 编写随 Schema 演进的专属 CEL 策略；
  5. **`workspace-platform` ConfigMap**：同步写入已启用的 `integrations.*`、`storage.csiConfigMasks` 与 `security.trustedControllerNamespaces`。
- **声明式零代码生态扩展（开源项目与兄弟项目统一接入）**：除上述可选预设开关外，Chart 原生暴露 `rbac.extraAggregatedRoles`（带渲染期防提权护栏）、`admissionPolicy.extraTrustedControllerNamespaces`、`admissionPolicy.protectedPVCSuffixes`、`admissionPolicy.protectedPodAnnotationPrefixes` 与 `admissionPolicy.controllerOwnedMetadataPrefixes`；任何新增开源算子（Spark/Argo/Volcano/KServe 等）或 SCCLabs 兄弟项目均按标准开源 Thin-Operator 风格专注自身控制循环，不内置租户 RBAC/NetworkPolicy/VAP，所有多租户 RBAC 聚合、网络边界与元数据/PVC 保护全部在 `workspace` 的 `values.yaml` 中声明式统一治理。

## 横向分片、Webhook 弹性分离与模板物化

- **三分控制面与原生水平分片（`topology.splitControlPlane` / `manager.sharding`）**：支持将控制面解耦为高可用 `global-controller` Deployment（`--mode=global --leader-elect`）、同构 `workspace-shard` StatefulSet（`--mode=workspace-shard`，1/S 全量服务端分片过滤且零 `Node`/`Pod` Watch，启动期由 `ShardRebalancer` 修正历史分片标签）与独立无状态只读 Webhook Deployment（`--mode=webhook`，专属最小权限 SA `<fullname>-webhook` + HPA）。开启多分片与 Webhook 时 Chart 渲染期强制要求 `webhook.deployment.dedicated=true`。
- **Webhook 独立无状态 Deployment + HPA（`webhook.deployment.dedicated`）**：开启 `webhook.deployment.dedicated=true` 后，Chart 将控制面拆分为 Controller（`--mode=controller`，零 `:9443` 暴露）与独立无状态 Webhook Deployment（`--mode=webhook`，挂载证书、Service、可选 `HorizontalPodAutoscaler` 与独立 `PodDisruptionBudget`），独立应对大规模并发提交洪峰。
- **`WorkspaceTemplate` 创建期物化**：`WorkspaceMutator` 在 `Workspace` CREATE 时直接将 `WorkspaceTemplate.spec.defaults` 合并写入 `Workspace.spec`（不写入易与 VAP 冲突的注解），由 `WorkspaceReconciler` 持久化至只读子资源 `Workspace.status.appliedTemplate`（无 Webhook 模式下由控制器兜底物化并监听 `WorkspaceTemplate` 事件重试），保证 Webhook、Cohort、ResourcePool、VAP 与 `kubectl-ws` 始终读取同一份权威 `Workspace.spec`。
- **不健康节点自动剔除**：通过平台配置 `resourcePool.unhealthyNodeConditions`（支持可选 `reason` 匹配）/ `unhealthyNodeLabels` 匹配硬件故障节点，`ResourcePoolReconciler` 将其从 `schedulableGPU` 剔除，并可触发 `WorkspaceResourcePoolUnhealthyNodes` 告警。

## 调度机制

### PriorityClass

4 个标准 `PriorityClass` 由 Helm Chart `priorityclasses.yaml` 作为唯一声明式真相源静态渲染（`priorityClasses.enabled=true`，不依赖 `resourcePool.enabled`）：

| PriorityClass | 值 | 抢占策略 | 用途 |
| --- | ---: | --- | --- |
| `ws-serving` | `10000` | `PreemptLowerPriority` | 在线推理与高优常驻服务 |
| `ws-interactive` | `5000` | `PreemptLowerPriority` | 交互式开发、Notebook 与调试环境 |
| `ws-batch` | `1000` | `PreemptLowerPriority` | `reserved` / `ondemand` 队列默认注入的通用训练与批处理 |
| `ws-spot` | `0` | `Never` | 机会主义 Spot（`spot` 队列强制且缺省注入，不抢占常规负载；非负值以兼容 JobSet `jobset.sigs.k8s.io/priority` 标签校验） |

同时，Kueue 队列级 `WorkloadPriorityClass`（`ws-reserved`: `10000`、`ws-ondemand`: `1000`、`ws-spot`: `-1000`）与 Pod `PriorityClass` 解耦：`ondemand` 的跨租户借用抢占阈值为 `-100`，确保按量借用仅抢占 `ws-spot (-1000)` 而绝不跨租户互抢 `ws-ondemand (1000)`。

### Kueue 三层正交队列、共享弹性队列、分级 Cohort 与 Fair Sharing

每个开启 `spec.compute` 的 `Workspace` 按需生成最多 3 条正交 `LocalQueue`，并在默认 `compute.sharedElasticClusterQueue: true` 下复用按 Cohort 共享的弹性 `ClusterQueue`（大幅减少大集群 `ClusterQueue` 对象数与 etcd/Kueue 压力；若租户配置了专属 `borrowLimitByFamily`、`fairSharingWeight`、`queueingStrategy` 或全局关闭 `sharedElasticClusterQueue`，则自动为其生成专属 `ClusterQueue`）：

| 队列 | LocalQueue 名 | 默认 ClusterQueue 名 | 计费与配额语义 |
| --- | --- | --- | --- |
| 预付费保底 | `reserved` | `<ns>-reserved` | `nominalQuota = reserved.quotas[].gpus`，`borrowingLimit = 0`（绝不超支），支持 `lendingLimitGPUs` 与 `queueingStrategy` |
| 后付费按量 | `ondemand` | `shared-<cohort>-ondemand`（或专属 `<ns>-ondemand`） | `nominalQuota = 0`，从 Cohort 借用弹性算力，支持 `borrowLimitByFamily`、`queueingStrategy` 与 `fairSharingWeight` |
| 后付费抢占 | `spot` | `shared-<cohort>-spot`（或专属 `<ns>-spot`） | `nominalQuota = 0`（平台默认 `spotEnabled: false`，按需开启），机会主义借用，缺省注入 `ws-spot`，准入层禁止混入高优先级 |

当 `spec.compute.defaultQueue` 未显式指定时，有效默认队列按 **`reserved -> ondemand -> spot`** 顺序自动回退至首个已启用的队列。

Flavor 统一按硬件族命名为 `<family>`（`naming.HardwareFamilyKey(gpuModel, rdma)`，如 `h800-rdma`、`5090-rdma`、`mi300x`，纯 CPU 为 `cpu`）；当同族下存在带自定义专有污点的 `ResourcePool` 时，按独立 Pool 风味隔离污点容忍度，防止跨池专有节点穿透。

- **分级部门 Cohort（`cohort`）**：未配置时 `ClusterQueue` 直接挂在根 Cohort `root-gpu-pool` 下；配置 `cohort: <dept>` 时，`CohortProjectionReconciler` 自动创建并维护中间部门 Cohort（`parentName: root-gpu-pool`），使同部门工作空间优先在部门内互相借用，空闲时再向上跨部门共享。
- **Fair Sharing（`fairSharingWeight`）**：支持在 `Workspace.spec.compute.fairSharingWeight` 或各队列级 `ondemand.fairSharingWeight` / `spot.fairSharingWeight`（范围 `1..10000`）配置，或通过平台配置 `compute.enableFairSharing: true` 全局启用默认权重。
- **排队策略（`queueingStrategy`）**：支持 `BestEffortFIFO`（默认）与 `StrictFIFO`，可在平台级（`compute.{reserved,ondemand,spot}QueueingStrategy`）或队列级（`spec.compute.{reserved,ondemand,spot}.queueingStrategy`）配置。
- **暂停与排空（`suspend` / `suspendPolicy`）**：`suspend: true`（或 `Workspace.spec.expiresAt` 到期触发自动暂停）时，共享弹性队列就地更新 `LocalQueue.spec.stopPolicy`，专属队列更新 `ClusterQueue.spec.stopPolicy` 为 `Hold`（默认，仅拦截新任务入队）或 `HoldAndDrain`（同时驱逐运行中工作负载）。
- **最大执行时长默认值与上限（`maxExecutionTime`）**：Webhook 直接从本地缓存中的物化 `Workspace.spec.compute` 读取队列级 `reserved.maxExecutionTime` / `ondemand.maxExecutionTime` / `spot.maxExecutionTime`（缺省回退 `compute.maxExecutionTime`），对 `spot` 队列全量负载以及 `reserved`/`ondemand` 中的批处理与独立 Pod 自动补齐默认值并在 `CREATE`/`UPDATE` 阶段强制校验上限，同时对 `reserved`/`ondemand` 中的常驻服务跳过默认超时注入；`tenant-policy` 在 Pod `UPDATE` 阶段锁定 `kueue.x-k8s.io/max-exec-time-seconds` 不可变。

### 拓扑感知调度（Kueue TAS）

- 在 `ResourcePool` 上声明 `spec.topologyLevels`（最多 8 个按从粗到细排列的节点标签键，如 `["nvidia.com/superpod-su", "kubernetes.io/hostname"]`），`CohortProjectionReconciler` 自动投影 Kueue `Topology`（命名为 `ws-topo-<pool>` 或显式 `spec.topologyName`）并在对应 `ResourceFlavor` 上绑定 `spec.topologyName`。
- 若仅填写 `spec.topologyName`（不填 `topologyLevels`），则直接引用集群中已由管理员预建的外部 Kueue `Topology`。
- 在平台配置 `compute.defaultTopologyLevels` 设置默认拓扑层级时，未单独配置拓扑的 GPU 池自动投影并复用默认拓扑 `ws-topo-default`；未单独配置拓扑的 CPU 池自动投影并复用仅包含 `kubernetes.io/hostname` 层级的 `ws-topo-cpu`，避免同一 `ClusterQueue` 内混合 TAS 与非 TAS `ResourceFlavor` 导致 Kueue 关闭隐式 TAS。

### N+1 热备

- 若集群存在至少一个声明了 `reserved.quotas[].gpus > 0` 的租户队列（或池级显式设置了 `spec.hotSpareNodes`），按节点级预留 N+1 热备（池级 `spec.hotSpareNodes` 优先，否则继承平台配置 `compute.defaultHotSpareNodes`，默认 `1`）；
- 若该硬件族无任何保底承诺（例如纯 `spot` 潮汐集群）且未显式指定 `spec.hotSpareNodes`，则热备自动归零（`hotSpareGPU = 0`），100% 释放上线节点算力；
- 三种状态：`Ready`（余量 ≥ 0）、`Degraded`（可调度 GPU 低于保底需求 + 热备，仅收窄借用额度）、`Oversubscribed`（可调度 GPU < 租户保底总和，触发 `WorkspaceCohortOversubscribed` 严重告警与 Kubernetes 事件）。
