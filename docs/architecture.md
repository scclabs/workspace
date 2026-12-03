# 架构与核心设计

`workspace` 是面向多租户 GPU/AI 集群的 Kubernetes Operator（API 组 `workspace.scclabs.dev/v1alpha1`）。本文档说明其第一性原理分层架构、控制器协作关系、核心调度与容量机制，以及集群内统一的标签/污点命名规范。

---

## 1. 第一性原理：职责正交拆分

传统多租户平台常在 Kubernetes `ResourceQuota`、`LimitRange` 与外部调度器之间重复限制 CPU / 内存 / GPU，导致弹性借用被命名空间硬上限锁死或产生双重维护负担。`workspace` 将集群算力与租户治理拆分为四个正交层：

| 层次 | 核心对象 | 职责边界 |
| :--- | :--- | :--- |
| **硬件规格目录** | `InstanceType`（`it`） | 定义可选算力切片（CPU、内存、GPU、RDMA、节点选择器与容忍度）；规格由 CEL 准入校验，并供 Webhook 做 Pod 默认注入。 |
| **纯物理供给** | `ResourcePool`（`rp`） | 管理物理节点归属、污点权属同步、昼夜潮汐（Tidal）排空状态机、N+1 热备预留与单节点离散槽位（`nodeSlots`），不耦合任何租户配额。 |
| **全局算力调度与借用** | **Kueue**（`Cohort` / `ResourceFlavor` / `ClusterQueue`） | 唯一负责 CPU / 内存 / GPU 配额、保底（Nominal）、跨租户借用（Borrowing）、保底夺回（Reclaim）与 Spot 瀑布流回退。 |
| **租户边界与环境** | `Workspace`（`ws`） | 维护租户 Namespace、PodSecurity、网络隔离（Cilium / 标准 NetworkPolicy）、**按需非算力 `ResourceQuota`**，并将租户算力意图投影为 Kueue 队列树（Volume 由独立存储接口管理）。 |

---

## 2. 控制器与数据流总览

Manager（`cmd/main.go`）注册四个核心控制器与一个可选 Pod 准入 Webhook（`--enable-webhook`）。CohortProjection 仅在集群提供 Kueue `v1beta2` 时注册：

```mermaid
flowchart TD
    Node["K8s Node (GPU / RDMA)"] -->|"1. 探测硬件 & 写入归一化标签"| Probe["NodeHardwareProbeReconciler"]
    Probe -->|"首次发现自动切片"| IT["InstanceType (规格目录)"]
    Probe -->|"未归属节点自动归组"| AutoRP["ResourcePool (elastic-*)"]
    Probe -->|"收敛 5 级优先级"| PC["PriorityClass (kp-*)"]

    AutoRP & CustomRP["自定义 ResourcePool (ondemand / tidal / iaas-spot)"] -->|"3. 污点同步 / 潮汐排空 / 槽位统计"| RPCtrl["ResourcePoolReconciler"]

    RPCtrl & WS["Workspace (租户声明)"] -->|"4. N+1 热备扣除 & 全局容量汇总"| CohortCtrl["CohortProjectionReconciler"]
    CohortCtrl -->|"单点投影"| KueueGlobal["Kueue ResourceFlavor + 根 Cohort (root-gpu-pool)"]

    WS -->|"5. 租户环境与队列调谐"| WSCtrl["WorkspaceReconciler"]
    WSCtrl --> NS["Namespace (PodSecurity 标签)"]
    WSCtrl --> Net["CiliumNetworkPolicy / NetworkPolicy"]
    WSCtrl --> Quota["按需非算力 ResourceQuota (无 LimitRange)"]
    WSCtrl --> Queues["Kueue LocalQueue & ClusterQueue (ondemand / spot / subQueues)"]
```

### 各组件职责

- **`NodeHardwareProbeReconciler`**：
  - Manager 启动时（Leader）一次性创建 5 个平台 `PriorityClass`（仅创建不存在的，不覆盖管理员修改）；
  - 为非 Control-Plane 计算节点写入互斥的 Kueue Flavor 归一化标签（`workspace.scclabs.dev/gpu-model`、`rdma`、`provisioning`）；
  - 为未打显式池标签/污点的常规计算节点自动合成 `elastic-<family>` 按需物理池；
  - 扣除节点系统预留（默认 `2C / 16Gi`）后，自动生成初始 `InstanceType` 切片（不覆盖管理员手工修改）；纯 CPU 多型号集群可开启平台配置 `instanceTypes.includeCPUModelInName: true`，自动生成 `cpu-<cpuSlug>-<c>c<mem>g` 并绑定 `nodeSelector`。
- **`InstanceType`**：纯静态目录，无控制器与 status；CPU/内存/GPU 等规格由 CRD 的 CEL 规则在准入时校验。
- **`ResourcePoolReconciler`**：基于 `nodeSelector` 匹配物理节点；通过节点注解 `workspace.scclabs.dev/managed-pool-taints` 与 Finalizer 实现安全污点权属管理；驱动昼夜潮汐状态机；计算每个 Ready 且未 Cordon 节点的离散剩余槽位（`status.nodeSlots`）及可抢占 Spot 卡数（`status.reclaimableSpotGPU`）。
- **`CohortProjectionReconciler`**：聚合全集群节点、`ResourcePool` 与 `Workspace.spec.compute.guarantees`，执行 N+1 热备容量核算，单点维护 Kueue `ResourceFlavor` 与唯一根 `Cohort`（`root-gpu-pool`），仅支持 Kueue `v1beta2`。
- **`WorkspaceReconciler`**：维护 1:1（或带 `namespacePrefix` 前缀）的租户命名空间、按需非算力 `ResourceQuota`、网络隔离策略，以及租户下的 Kueue `ClusterQueue` / `LocalQueue` 树。租户策略全部由控制面对象强制执行，不依赖 Webhook：
  - `spec.suspend`：ResourceQuota `pods=0`，ClusterQueue `stopPolicy: Hold`；
  - `spec.resourcePools`：ClusterQueue 只包含所列池提供的（硬件族, 供给方式）Flavor，Kueue 不会把负载放到其他池（保底所在的硬件族始终保留）；
  - `spec.storagePools`：ResourceQuota 把集群中其他 StorageClass 的 `persistentvolumeclaims` 置 0。
- **可选准入 Webhook（`--enable-webhook`）**：
  - `PodMutator`（`/mutate--v1-pod`）：自动补齐默认 `kueue.x-k8s.io/queue-name`（默认 `ondemand`），并根据 `workspace.scclabs.dev/instance-type` 注入容器资源请求/限制（含未声明资源的 InitContainer 的 CPU/内存）、`nodeSelector`、`tolerations` 与 NVIDIA GPU 的 `runtimeClassName`；`/dev/shm` 由工作负载自行声明。
  - Helm Chart 设 `webhook.enabled=true` 时渲染 Service 与 `MutatingWebhookConfiguration`（豁免 `devbox.scclabs.dev/workload-role=helper` 的辅助 Pod）；证书由 cert-manager 签发（`certManager.enabled=true`），或通过 `webhook.caBundle` 自备，两者都没有时 Chart 渲染失败。
- **DevBox 准入策略（Helm `admissionPolicy.requireDevBoxInstanceTypeAndQueue`，默认开启）**：`ValidatingAdmissionPolicy` 要求租户命名空间中的 `DevBox` 声明 `workspace.scclabs.dev/instance-type`（标签或注解）与 `kueue.x-k8s.io/queue-name`（标签）；`forbidDevBoxExplicitResources=true` 时还拒绝手填 `spec.resources`。UPDATE 只拦截“删掉已有声明”，策略上线前的存量对象仍可修改与删除。需要 Kubernetes 1.30+。

---

## 3. 五大核心机制

### 3.1 零 `LimitRange` 与按需非算力 `ResourceQuota`

- 控制器**完全不创建 `LimitRange`**。
- 控制器不在 `ResourceQuota` 中设置 `cpu`、`memory`、`nvidia.com/gpu`，所有计算资源额度完全交由 Kueue 管控。
- `workspace-quota` 仅在以下任一条件成立时按需创建（均不成立时自动清理）：
  1. `spec.suspend == true`：注入 `pods: "0"`，配合 Kueue ClusterQueue `stopPolicy: Hold` 冻结新负载而不销毁数据；
  2. `spec.quota.maxPods > 0`：注入 `pods` 上限；
  3. `spec.quota.maxStorage > 0`：注入 `requests.storage` 上限；
  4. `len(spec.quota.storageClasses) > 0`：按 StorageClass 注入 `<sc>.storageclass.storage.k8s.io/requests.storage` 与 `persistentvolumeclaims`。

### 3.2 N+1 热备安全不变量

每个按需（`ondemand`）硬件族按节点级预留 N+1 热备（池级 `spec.hotSpareNodes` 优先，未设置时继承平台配置 `defaultHotSpareNodes`）：

- **可用容量** = `总可调度 GPU` - `热备预留 GPU`；
- **弹性 Cohort 余量** = 扣除所有租户 `guaranteedGPUs` 与热备后的可借用额度；
- **三种健康状态**：
  - `Ready`：可调度 GPU $\ge$ 租户保底总和 + 热备预留；
  - `Degraded`：节点故障触发热备吸收（保底总和 $\le$ 可调度 GPU $<$ 保底总和 + 热备），租户保底不受影响，仅收窄公共弹性借用额度；
  - `Oversubscribed`：可调度 GPU $<$ 租户保底总和，触发容量不变量告警。

### 3.3 5 级平台 `PriorityClass` 与 `-100` 防踩踏红线

| PriorityClass | 优先级值 | 抢占策略 | 适用场景 |
| :--- | :---: | :--- | :--- |
| `kp-infer-high` | `10000` | `PreemptLowerPriority` | 在线推理服务 |
| `kp-devbox` | `5000` | `PreemptLowerPriority` | 交互式开发容器 / Sandbox |
| `kp-train` | `1000` | `PreemptLowerPriority` | 保底训练与常规批处理任务 |
| `kp-tidal-batch` | `-500` | `PreemptLowerPriority` | 夜间潮汐批处理（可抢占 Spot，向按需让路） |
| `kp-spot-opportunistic` | `-1000` | `Never` | 机会主义 Spot 任务（永不抢占他人，随时让路） |

所有按需类 `ClusterQueue` 均配置：
- `withinClusterQueue: LowerPriority`
- `reclaimWithinCohort: Any`（租户保底配额随时可抢占借用者夺回）
- `borrowWithinCohort.policy: LowerPriority` 且 **`maxPriorityThreshold: -100`**

该设计保证：租户借用公共池运行高优任务（优先级 $> -100$）时，不会因跨租户借用被平级高优任务互相踩踏；但原租户保底任务始终拥有夺回权，且高优借用任务可随时抢占 `-500` / `-1000` 的低优潮汐与 Spot 任务。

### 3.4 昼夜潮汐（Tidal）五态状态机

对于 `spec.availability.kind: Tidal` 的物理池，`ResourcePoolReconciler` 根据 IANA 时区 Cron（`onlineCron` / `drainStartCron` / `offlineCron`）或外部强控字段 `desiredState`（`Auto` / `Online` / `Drain` / `Offline`）驱动状态迁移：

```mermaid
stateDiagram-v2
    [*] --> Online : onlineCron 或 desiredState=Online
    Online --> PreDrain : drainStartCron 且 preDrainSeconds > 0
    PreDrain --> Draining : 预排空窗口结束 或 desiredState=Drain
    Online --> Draining : drainStartCron (preDrainSeconds=0) 或 desiredState=Drain
    Draining --> Drained : 节点无活跃负载 Pod 且无 VolumeAttachment
    Drained --> Offline : offlineCron 或 desiredState=Offline
    Offline --> Online : 下一周期 onlineCron
```

- **PreDrain**：为节点添加 `workspace.scclabs.dev/tidal-draining:NoSchedule` 污点，停止接收新任务，不驱逐在跑任务；
- **Draining**：对节点执行 Cordon（记录 `workspace.scclabs.dev/tidal-cordoned` 注解），持续统计未结束负载 Pod 与 `VolumeAttachment` 数量至 `status.drainingWorkloads` 归零；
- **Drained / Offline**：可安全交还给外部系统；节点归队后若带有 `workspace.scclabs.dev/node-warming` 污点，则在预热完成前不计入可调度容量。

### 3.5 Spot 三层瀑布流（Waterfall）

每个硬件族（如 `h800-rdma`）按供给层映射为互斥的 Kueue `ResourceFlavor`：
- `<family>-ondemand`
- `<family>-tidal`
- `<family>-iaas-spot`

Workspace 的 `spot` 队列按上述顺序编排 Flavor 瀑布流，并配置：
- `flavorFungibility.whenCanBorrow: MayStopSearch`
- `flavorFungibility.whenCanPreempt: TryNextFlavor`
- 队列自身不发起抢占（`WithinClusterQueue / ReclaimWithinCohort / BorrowWithinCohort: Never`）
- 当启用 `allowIaaSSpot` 且对应云池声明了 `admissionCheck` 时，自动挂载 Kueue `admissionChecksStrategy` 触发云上节点弹出。

---

## 4. 标准化标签、污点与固定对象名

所有常量集中定义在 [pkg/naming/naming.go](../pkg/naming/naming.go)：

### 关键标签

| Label Key | 含义与取值 |
| :--- | :--- |
| `app.kubernetes.io/managed-by` | 固定为 `workspace`，标识 Operator 托管对象 |
| `workspace.scclabs.dev/name` | Workspace 名称（标注在 Namespace 及所有派生资源上） |
| `workspace.scclabs.dev/instance-type` | Pod 上声明使用的 `InstanceType` 名称 |
| `workspace.scclabs.dev/gpu-model` | 归一化加速卡型号（如 `h800`、`5090`、`a100`、`cpu`） |
| `workspace.scclabs.dev/cpu-model` | 可选，多型号纯 CPU 集群上的节点 CPU 型号标签 |
| `workspace.scclabs.dev/rdma` | 节点或 Flavor 是否具备 RDMA 网络（`"true"` / `"false"`）；Pod 上设为 `"true"` 显式开启 RDMA 注入 |
| `workspace.scclabs.dev/rdma-mode` | 可选，节点级覆盖自动合成 RDMA 规格的模式（`HostNetwork` / `Multus` / `IB`） |
| `workspace.scclabs.dev/provisioning` | 互斥物理供给层（`ondemand` / `tidal` / `iaas-spot` / `shared-devbox`） |
| `workspace.scclabs.dev/pool` | 节点所属显式物理池名称 |
| `workspace.scclabs.dev/auto-pool` | 节点所属自动合成弹性池名称（如 `elastic-5090-rdma`） |
| `workspace.scclabs.dev/queue-class` | 队列类别（`OnDemand` / `Spot`） |

### 关键污点

| Taint Key | 用途 |
| :--- | :--- |
| `workspace.scclabs.dev/dedicated` | 隔离专属物理池节点 |
| `workspace.scclabs.dev/tidal` | 隔离潮汐池节点，避免非潮汐负载误调度 |
| `workspace.scclabs.dev/tidal-draining` | 潮汐池进入 `PreDrain`/`Draining` 时阻止新任务调度 |
| `workspace.scclabs.dev/iaas-spot` | 隔离云上竞价实例节点 |
| `workspace.scclabs.dev/shared-devbox` | 隔离共享交互开发节点 |
| `workspace.scclabs.dev/node-warming` | 节点归队预热隔离污点 |

### 固定资源名

| 固定名称 | 对象说明 |
| :--- | :--- |
| `root-gpu-pool` | 全局唯一根 Kueue `Cohort` |
| `ondemand` / `spot` | 每个 Workspace Namespace 内的默认 Kueue `LocalQueue`（对应 `<ns>-ondemand` / `<ns>-spot` `ClusterQueue`） |
| `workspace-quota` | 按需创建的非算力 `ResourceQuota` |
| `workspace-isolation` / `workspace-cilium-isolation` | 租户网络隔离策略（优先 Cilium，无 Cilium CRD 时自动回退标准 `NetworkPolicy`） |
