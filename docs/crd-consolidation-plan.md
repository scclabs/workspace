# `workspace` CRD 收敛（9 → 4）、三层队列正名与去 CRD 化访问管理落地方案

> **基线分支**：`main`（当前 9 个 CRD：`InstanceType`、`ResourcePool`、`WorkspaceTemplate`、`Workspace` + 5 个 `Namespace*`；双队列混合语义 `ondemand`/`spot`）
> **目标架构**：
> 1. **CRD 收敛（9 → 4）**：将 `NamespaceNetwork`、`NamespaceQuota`、`NamespaceQueue`、`NamespaceStorage` 按需指针化内聚并入 `Workspace` 单一入口；
> 2. **去 CRD 化访问管理**：彻底移除 `NamespaceAccess` CRD 与 `Workspace.spec.access`，统一由导出 Go SDK `pkg/access` + `kubectl-ws` / 平台 API 直管 Kubernetes 原生 `ServiceAccount` / `RoleBinding` / `TokenRequest`；
> 3. **三层正交队列与计费正名（`reserved` / `ondemand` / `spot`）**：拆分原语义混杂的 `ondemand`（保底+弹性混合），对齐公有云/AI 云标准重命名为 **`reserved`（预付费包保底）**、**`ondemand`（后付费全价按量弹性）**、**`spot`（后付费折扣抢占弹性）** 三层独立可开关队列，支持单 Namespace 内按任务粒度精准分流与独立计量拆账。

---

## 1. 背景、痛点审计与目标架构

### 1.1 现状架构痛点（代码级审计）

| 维度 | 现状实现与位置 | 实际工程代价 |
| --- | --- | --- |
| **API 重复包装** | `WorkspaceSpec`（`api/v1alpha1/workspace_types.go`）已包含 `network`/`quota`/`compute`/`access`/`storage`，5 个 `namespace*_types.go` 仅是对同构结构体的二层 `inline` 包装 | 用户面对两套重叠概念；每次新增字段需改两处 CRD、两处 CEL、两处模板与文档 |
| **etcd 对象放大与级联调谐** | 每创建 1 个 `Workspace`，`internal/controller/workspace_children.go`（782 行）额外派生 3~5 个集群级 `Namespace*` 子 CR | CR 数量与 Watch 事件放大 **4x~6x**；单次变更引发 `Workspace → 子 CR → 子 Controller → 子 Status → Workspace 聚合` 多跳协调风暴 |
| **所有权冲突与准入膨胀** | 为解决独立 `Namespace*` 与 `Workspace` 子 CR 冲突，维护了 `ChildConflict`、`ManagedByWorkspace`、`pre-existing` 状态机及 `modular-scope-policy` VAP | 近千行防御样板代码；开启 `workspace` 控制器时实际已强制开启 `network`/`quota`/`queue`/`storage`（`controllers.go:114`） |
| **身份双轨制与 RPC 错配** | 同时存在原生直管 `wsa-*`（`internal/cli/ws/access.go`）与 CRD 托管 `wsn-*`（`namespaceaccess_controller.go` 896 行 + `namespace_access.go` 543 行）两套体系 | Token 签发/吊销本质是同步 RPC 动作，做成 CRD 既拿不到 Token 又被迫引入 `revokeNonce` / `pendingRotateGen` 异步轮换状态机，且易与 GitOps 产生写冲突 |
| **队列语义与商业计费混杂** | 原 `ondemand` 队列同时承载“预付费保底（`guaranteedGPUs`）+ 按量借用（`borrowLimitGPUs`）”（`capacity.go:744`） | ① 与行业标准术语反直觉（`On-Demand` 应指按量后付费而非预付费预留）；② 同一队列内开启借用后无法按单任务约束“任务 A 只用包卡不花钱、任务 B 用高优后付费弹性”，计费指标也无法拆账 |

### 1.2 收敛后的目标全景（4 个核心 CRD + 三层队列 + 0 CRD 原生授权）

```text
┌───────────────────────────────────────────────────────────────────────────┐
│                         Tier 0 集群基础设施目录 (3 CRD)                     │
│  1. InstanceType (it)       —— 静态算力规格目录（多厂商 GPU / MIG / RDMA） │
│  2. ResourcePool (rp)       —— 物理节点池、污点、健康检查、TAS 与空闲分桶  │
│  3. WorkspaceTemplate (wst) —— 租户预设默认模板（Once / Continuous 合并）  │
└────────────────────────────────────┬──────────────────────────────────────┘
                                     │ templateRef (可选)
                                     ▼
┌───────────────────────────────────────────────────────────────────────────┐
│                      唯一租户与命名空间治理入口 (1 CRD)                      │
│  4. Workspace (ws)                                                        │
│     ├─ 生命周期模式：新建全托管 (默认) | 存量轻量附着 (adoptExistingNamespace)│
│     ├─ spec.network (*WorkspaceNetworkSpec, nil=不启用)  ──► NetPol/Cilium │
│     ├─ spec.quota   (*WorkspaceQuota, nil=不启用)        ──► Quota/Limit   │
│     ├─ spec.compute (*WorkspaceComputeSpec, nil=不启用)  ──► 三层 Kueue 队列│
│     │     ├─ reserved (预付费保底：nominal=gpus, borrow=0, 高优免抢占)      │
│     │     ├─ ondemand (后付费按量：nominal=0, borrow=limit, 高优免互抢)     │
│     │     └─ spot     (后付费抢占：nominal=0, borrow=limit, 低优可被抢占)   │
│     └─ spec.storage (*WorkspaceStorageSpec, nil=不启用)  ──► PVC/Datasets  │
└───────────────────────────────────────────────────────────────────────────┘

┌───────────────────────────────────────────────────────────────────────────┐
│                    人员与访问控制（0 CRD，原生 API 直管）                    │
│  kubectl-ws / 平台后端 ──► pkg/access SDK                                  │
│     ├─ ServiceAccount (workspace-accounts/wsa-<ns>-<subject>)             │
│     ├─ RoleBinding    (<target-ns>, 支持 SA / OIDC User / Group + TTL)    │
│     ├─ TokenRequest   (同步签发短期 Kubeconfig / RotateServiceAccountUID)  │
│     └─ VAP 安全护栏    (platform-rb-scope-policy 锁死命名空间与角色边界)    │
└───────────────────────────────────────────────────────────────────────────┘
```

**预期量化收益**：
- CRD 数量从 **9 个降至 4 个**（减少 55%）；
- 每租户集群级 CR 实例数从 **4~6 个降至 1 个**（etcd CRD 存储与关联 Informer 内存降低 **75%~83%**）；
- 净删减冗余控制器、双轨 CLI、重复 CRD 类型及配套测试约 **4,500~5,500 行代码**；
- Operator Manager 彻底移除对 `workspace-accounts` 下 `serviceaccounts` `delete` 与 `serviceaccounts/token` `create` 的高危权限；
- 单个 Namespace 内原生支持 **预付费包（`reserved`）/ 按量高优弹性（`ondemand`）/ 低价抢占弹性（`spot`）** 任务级选型与 `queue_class` 秒级精确拆账。

---

## 2. 模块一：`Workspace` 单一入口 API 与三层正交队列设计

### 2.1 `WorkspaceSpec` 指针化按需改造（`api/v1alpha1/workspace_types.go`）

将四大能力模块统一规范为**可选结构体指针**，并彻底移除 `spec.access`：

```go
type WorkspaceSpec struct {
    DisplayName            string                  `json:"displayName,omitempty"`
    Namespace              string                  `json:"namespace,omitempty"`
    // AdoptExistingNamespace 为 true 时进入“存量轻量附着模式”：
    // 不创建/不删除 Namespace，不覆写已有 PSA 标签与 default SA，仅按非 nil 模块按需投影资源。
    AdoptExistingNamespace bool                    `json:"adoptExistingNamespace,omitempty"`
    Suspend                bool                    `json:"suspend,omitempty"`
    SuspendPolicy          SuspendPolicy           `json:"suspendPolicy,omitempty"`
    ExpiresAt              *metav1.Time            `json:"expiresAt,omitempty"`
    NamespaceMetadata      *NamespaceMetadataSpec  `json:"namespaceMetadata,omitempty"`
    ResourcePools          []string                `json:"resourcePools,omitempty"`
    StoragePools           []string                `json:"storagePools,omitempty"`

    // 四大按需能力模块（统一指针化：nil = 不接管该能力；非 nil -> nil = 自动清理已投影的托管资源）
    Quota                  *WorkspaceQuota         `json:"quota,omitempty"`
    Compute                *WorkspaceComputeSpec   `json:"compute,omitempty"`
    Network                *WorkspaceNetworkSpec   `json:"network,omitempty"`
    Storage                *WorkspaceStorageSpec   `json:"storage,omitempty"`

    // SyncSharedResources 控制是否向该 Namespace 同步平台 sharedResources（nil 时：新建租户默认 true，adoptExistingNamespace 默认 false）
    SyncSharedResources    *bool                   `json:"syncSharedResources,omitempty"`
    // EnforceSecurityPolicy 控制是否写入 workspace.scclabs.dev/security-policy=enforce（nil 时：新建租户默认 true，adoptExistingNamespace 默认 false）
    EnforceSecurityPolicy  *bool                   `json:"enforceSecurityPolicy,omitempty"`

    TrashRetention         *metav1.Duration        `json:"trashRetention,omitempty"`
    DeletionPolicy         DeletionPolicy          `json:"deletionPolicy,omitempty"`
    TemplateRef            *WorkspaceTemplateRef   `json:"templateRef,omitempty"`
    DeletionProtection     *bool                   `json:"deletionProtection,omitempty"`
    Lifecycle              *WorkspaceLifecycleSpec `json:"lifecycle,omitempty"`
    Billing                *WorkspaceBillingSpec   `json:"billing,omitempty"`
}
```

### 2.2 三层正交队列（`reserved` / `ondemand` / `spot`）模型与 Schema 设计

将原 `WorkspaceComputeSpec` 中的 `ondemandEnabled` + `guarantees`（混杂 `borrowLimitGPUs`）+ `spot` 重构为三个职责完全正交的子块：

#### 1. 三层队列语义、Kueue 投影与计费对照表

| 队列名 (`LocalQueue`) | `ClusterQueue` | 计费标签 (`queue_class`) | 商业与使用语义 | Kueue 配额投影 | 抢占与优先级规则 |
| --- | --- | --- | --- | --- | --- |
| **`reserved`** | `<ns>-reserved` | `Reserved` | **预付费包 / 预留保底**<br>（只用包内卡，满额排队，绝不超借扣费） | 已购族：`nominalQuota = gpus`，**固定 `borrowingLimit = 0`**，`lendingLimit = lendingLimitGPUs`<br>未购族：`nominal = 0, borrow = 0` | 允许 `kp-infer-high`/`kp-devbox`/`kp-train`；<br>`withinClusterQueue: LowerPriority`<br>`reclaimWithinCohort: Any`<br>`borrowWithinCohort: Never` |
| **`ondemand`** | `<ns>-ondemand` | `OnDemand` | **后付费全价按量弹性**<br>（无保底，按需向 Cohort 借高优弹性卡） | 所有允许族：`nominalQuota = 0`，`borrowingLimit = borrowLimitByFamily[fam]`（省略=不限，`0`=禁借） | 允许 `kp-infer-high`/`kp-devbox`/`kp-train`；<br>`reclaimWithinCohort: Any`<br>`borrowWithinCohort: LowerPriority` + `maxPriorityThreshold: -100`（可抢 `spot`，不抢其他高优借用） |
| **`spot`** | `<ns>-spot` | `Spot` | **后付费折扣抢占弹性**<br>（低价/潮汐闲置卡，随时可被夺回） | 所有允许族：`nominalQuota = 0`，`borrowingLimit = borrowLimitByFamily[fam]` | 强制 `kp-spot-opportunistic`（`-1000`）；<br>所有抢占策略均为 `Never`，随时可被 `reserved` 和 `ondemand` 抢占 |

#### 2. `WorkspaceComputeSpec` 新 Schema 定义

```go
// WorkspaceReservedQuota 声明单个加速卡硬件族的预付费保底包额度（绝不向外借用弹性卡）。
type WorkspaceReservedQuota struct {
    // gpuModel 为加速卡型号 slug（如 "h800"、"5090"、"amd.com/gpu"、"cpu"）。
    GPUModel string `json:"gpuModel"`
    // rdma 区分带 RDMA 网络的硬件族。
    RDMA bool `json:"rdma,omitempty"`
    // gpus 为预付费保底卡数（投影为 Kueue nominalQuota，borrowingLimit 恒为 0）。
    // +kubebuilder:validation:Minimum=0
    GPUs int32 `json:"gpus"`
    // lendingLimitGPUs 限制空闲时允许借出给 Cohort 其他租户的最大卡数（nil = 允许全额借出，0 = 严格独占不出借）。
    // +kubebuilder:validation:Minimum=0
    LendingLimitGPUs *int32 `json:"lendingLimitGPUs,omitempty"`
}

// WorkspaceReservedQueueSpec 配置预付费保底队列 ("reserved")。
type WorkspaceReservedQueueSpec struct {
    // enabled 控制是否创建 "reserved" 队列。
    // nil 时：当配置了非空 quotas 或 schedules 时自动默认为 true，否则默认为 false。
    Enabled *bool `json:"enabled,omitempty"`
    // maxExecutionTime 设置 reserved 队列工作负载的默认与上限最大执行时长。
    MaxExecutionTime *metav1.Duration `json:"maxExecutionTime,omitempty"`
    // quotas 按 (gpuModel, rdma) 声明预付费保底卡数。
    // +listType=atomic
    // +kubebuilder:validation:MaxItems=32
    Quotas []WorkspaceReservedQuota `json:"quotas,omitempty"`
    // schedules 支持按时间窗动态调节预付费保底卡数（原 compute.schedules 内聚至此）。
    // +kubebuilder:validation:MaxItems=16
    Schedules []QuotaSchedule `json:"schedules,omitempty"`
}

// WorkspaceElasticQueueSpec 统一配置后付费弹性队列（供 "ondemand" 与 "spot" 共用结构体）。
type WorkspaceElasticQueueSpec struct {
    // enabled 控制是否创建该弹性队列（nil 时继承平台 compute.ondemandEnabled / compute.spotEnabled）。
    Enabled *bool `json:"enabled,omitempty"`
    // borrowLimitByFamily 按硬件族键（如 "h800-rdma": 16）限制同时借用的最大弹性 GPU 数（未列出的允许族默认不限，设 0 禁借）。
    BorrowLimitByFamily map[string]int32 `json:"borrowLimitByFamily,omitempty"`
    // maxExecutionTime 设置该队列工作负载的默认与上限最大执行时长。
    MaxExecutionTime *metav1.Duration `json:"maxExecutionTime,omitempty"`
}

type WorkspaceComputeSpec struct {
    // defaultQueue 选择省略 kueue.x-k8s.io/queue-name 时默认注入的队列：reserved | ondemand | spot。
    // 为空时按优先级回退：平台 compute.defaultQueue（若在本 WS 已启用）-> reserved（若启用）-> ondemand（若启用）-> spot。
    // +kubebuilder:validation:Enum=reserved;ondemand;spot
    DefaultQueue string `json:"defaultQueue,omitempty"`
    DefaultInstanceType string `json:"defaultInstanceType,omitempty"`
    InstanceTypePolicy InstanceTypePolicy `json:"instanceTypePolicy,omitempty"`
    FairSharingWeight *int32 `json:"fairSharingWeight,omitempty"`
    Cohort string `json:"cohort,omitempty"`
    // maxExecutionTime 作为三层队列未单独设置 maxExecutionTime 时的全局兜底上限。
    MaxExecutionTime *metav1.Duration `json:"maxExecutionTime,omitempty"`

    // 三层正交队列配置
    Reserved *WorkspaceReservedQueueSpec `json:"reserved,omitempty"`
    OnDemand *WorkspaceElasticQueueSpec  `json:"ondemand,omitempty"`
    Spot     *WorkspaceElasticQueueSpec  `json:"spot,omitempty"`

    DefaultJobTTLSecondsAfterFinished *int32          `json:"defaultJobTTLSecondsAfterFinished,omitempty"`
    IdlePolicy                        *IdlePolicySpec `json:"idlePolicy,omitempty"`
    AdmissionChecks                   []AdmissionCheckRule `json:"admissionChecks,omitempty"`
}
```

**CEL 准入不变量**：
1. 当 `spec.compute != nil` 时，`reserved`、`ondemand`、`spot` 不得全部显式设为 `enabled: false`（至少保留一个活跃队列）；
2. 若显式指定 `defaultQueue: <q>`，对应的 `<q>.enabled` 不得为 `false`（且当 `defaultQueue == "reserved"` 时，`reserved` 必须处于启用状态）；
3. 当 `reserved.enabled == false` 时，禁止同时配置非空的 `reserved.quotas` 或 `reserved.schedules`。

#### 3. 四类商业套餐开箱配置对照

- **套餐 A（纯预付费包，严禁产生任何后付费账单）**：配置 `reserved.quotas`，设 `ondemand: {enabled: false}`、`spot: {enabled: false}`；
- **套餐 B（混合客户：任务 A 只用包、任务 B 用高优按量、任务 C 用低价 Spot）**：`reserved`、`ondemand`、`spot` 全开，`defaultQueue: reserved`（默认防误扣费，用户按需给任务打 `queue-name: ondemand | spot`）；
- **套餐 C（纯按量后付费客户，无保底包）**：不配 `reserved`（自动不建 `reserved` 队列），开 `ondemand` + `spot`，`defaultQueue` 自动落入 `ondemand`；
- **套餐 D（潮汐纯闲置算力集群）**：平台全局设 `compute.reservedEnabled: false, compute.ondemandEnabled: false, compute.defaultQueue: spot`，全集群仅暴露 `spot` 队列。

### 2.3 新建托管 vs 存量附着两种姿势的语义矩阵

| 行为维度 | 姿势 1：新建标准租户（`adoptExistingNamespace: false`，默认） | 姿势 2：存量 Namespace 按需叠加（`adoptExistingNamespace: true`） |
| --- | --- | --- |
| **Namespace 生命周期** | 自动创建；删除 `Workspace` 时按 `deletionPolicy`（默认 `Retain`）处理 | 目标 NS 不存在时置 `Ready=False (NamespaceNotFound)`；删除 `Workspace` 时永不删 NS |
| **保留/系统 NS 防护** | 统一拒绝 `default`、`kube-*`、`*-build`、平台/身份/受信任控制器 NS（`ReservedNamespace`） | 同左，与原 5 个 `Namespace*` 护栏 100% 一致 |
| **PSA 与安全基线标签** | 默认写 `pod-security.kubernetes.io/*=baseline` 与 `security-policy=enforce` | 默认不改存量 PSA、不强开 `security-policy=enforce`（除非显式设 `enforceSecurityPolicy: true`） |
| **共享资源同步** | 默认打 `sync-shared=true` 同步平台 ConfigMap/Secret | 默认不打（除非显式设 `syncSharedResources: true`） |
| **规格策略默认值** | `spec.compute != nil` 时默认 `Strict`（跟随平台 `instanceTypes.defaultPolicy`） | `spec.compute != nil` 且未显式指定 `instanceTypePolicy` 时默认 `Optional`，避免阻断存量原生负载 |
| **`spec.{network,quota,compute,storage} == nil`** | 对应维度不创建底层资源；从非 `nil` 改为 `nil` 时自动回收托管资源与对应标签 | 同左（指哪打哪：例如只填 `spec.compute` 即等价于原独立 `NamespaceQueue`） |

### 2.4 API、平台配置与模板文件变更清单

1. **`api/v1alpha1/workspace_types.go`**：
   - 指针化 `Network`、`Quota`、`Compute`、`Storage`，移除 `Access`；
   - 升级 `WorkspaceComputeSpec` 为 `reserved` / `ondemand` / `spot` 三层结构；
   - 将原 `namespacestorage_types.go` 中的 `StorageVolumeSpec`、`SharedDatasetSpec`、`VolumeProjectionStatus` 内聚迁入 `workspace_types.go`。
2. **删除 5 个废弃 CRD 类型文件**：
   - 删除 `api/v1alpha1/namespace{network,quota,queue,access,storage}_types.go`。
3. **`pkg/naming/naming.go` & `pkg/platform/config.go`**：
   - `pkg/naming` 新增 `ReservedQueueName = "reserved"`、`QueueClassReserved = "Reserved"`、`LabelDefaultMaxExecTimeReserved = "workspace.scclabs.dev/max-exec-time-reserved"`；
   - `pkg/platform` 的 `ComputeConfig` 支持 `reservedEnabled`、`ondemandEnabled`、`spotEnabled` 与 `defaultQueue`（`reserved | ondemand | spot`）。
4. **`api/v1alpha1/workspacetemplate_types.go` & `pkg/template/merge.go`**：
   - 更新 `mergeCompute` 支持 `Reserved`、`OnDemand`、`Spot` 三块深度合并；将 `mergeNetwork`、`mergeQuota` 升级为指针合并并新增 `mergeStorage`。

---

## 3. 模块二：控制器内聚 Pipeline、容量引擎与 Webhook 重构

### 3.1 `WorkspaceReconciler` 单次协调内聚流水线

废除通过 API Server 创建中间子 CR 的 Composite 模式，改为进程内**无状态四阶段 Pipeline**：

```text
WorkspaceReconciler.Reconcile(ws)
  ├─ 1. 模板合并 (template.Merge) + 到期/宽限期计算 (evaluateWorkspaceTTL)
  ├─ 2. 目标 Namespace 校验（统一保留 NS 防护）与基础创建/纳管
  ├─ 3. 四大无状态子阶段（按指针是否为 nil 及 --controllers 开关执行或清理）：
  │     ├─ reconcileNetworkStage(ctx, ws, ns)  ──► 复用 network_shared.go，设 ConditionNetworkIsolated
  │     ├─ reconcileQuotaStage(ctx, ws, ns)    ──► 复用 quota_shared.go，设 ConditionQuotaApplied
  │     ├─ reconcileQueueStage(ctx, ws, ns)    ──► 按需投影 reserved/ondemand/spot LocalQueue+ClusterQueue
  │     └─ reconcileStorageStage(ctx, ws, ns)  ──► 投影 PVC / SharedDatasets，设 ConditionStorage
  ├─ 4. 授权生命周期轻量巡检（清理已过期的托管 RoleBinding；到期且 freezeAccessOnExpiry 时冻结租户 RoleBinding）
  ├─ 5. 单次原子 Patch 目标 Namespace 标签（合并 default-queue、max-exec-time-{reserved,ondemand,spot} 等全部标签）
  └─ 6. 单次更新 Workspace.Status 与按 Reserved/OnDemand/Spot 拆分的 GPU 秒级计量指标
```

### 3.2 `pkg/capacity`、`ClusterStateIndex` 与 `CohortProjection` 适配

1. **`pkg/capacity/capacity.go`**：
   - 容量核算 `aggregateQueueReservations` 改为从 `[]v1.Workspace`（筛选活跃且 `reserved` 队列启用的对象）汇总 `reserved.quotas[].gpus`（含活跃 `reserved.schedules` 时间窗覆写），校验 N+1 热备不变量；
   - `BuildWorkspaceQueues` 按启用状态生成 1~3 条 `QueueLane`：
     - `reserved`：`QueueClass = "Reserved"`，已购硬件族 `NominalGPU = gpus, BorrowLimitPtr = &0, LendingLimit = lendingLimitGPUs`，未购硬件族 `NominalGPU = 0, BorrowLimitPtr = &0`，`BorrowWithinCohortPolicy = "Never"`；
     - `ondemand`：`QueueClass = "OnDemand"`，`NominalGPU = 0`，`BorrowLimitPtr = lookupFamilyLimit(ondemand.BorrowLimitByFamily)`，`BorrowWithinCohortPolicy = "LowerPriority"`，`BorrowMaxPriorityThreshold = -100`；
     - `spot`：`QueueClass = "Spot"`，`NominalGPU = 0`，`BorrowLimitPtr = lookupFamilyLimit(spot.BorrowLimitByFamily)`，三项抢占策略均为 `"Never"`。
2. **`internal/controller/cluster_snapshot.go` & `cohort_controller.go`**：
   - 将原 `NamespaceQueue` 事件源直接切换为 `Workspace`，彻底消除中间 CR 跳数。

### 3.3 Webhook 与 VAP 三层队列准入联动

1. **`internal/webhook/pod_webhook.go` & `workload_webhook.go`**：
   - **默认队列与 `queue-class` 注入**：未填 `kueue.x-k8s.io/queue-name` 时读取 Namespace `workspace.scclabs.dev/default-queue` 注入；并根据有效队列名向 Workload / Pod 注入 `workspace.scclabs.dev/queue-class: Reserved | OnDemand | Spot`（使控制器与 Prometheus 精确按三档拆分 `workspace_compute_gpu_seconds_total` 与 `workspace_queue_allocated_gpus`）；
   - **三队列独立 `max-exec-time` 校验**：按目标队列（`reserved` / `ondemand` / `spot`）匹配 Namespace 上的 `workspace.scclabs.dev/max-exec-time-{reserved,ondemand,spot}` 标签，自动注入缺省值并在 `CREATE`/`UPDATE`（含在任意两个队列间切换队列）时强制校验不超过目标队列上限；
   - **优先级保护**：`spot` 队列强制对齐 `kp-spot-opportunistic` 并拒绝高优；`reserved` 与 `ondemand` 队列允许 `kp-infer-high` / `kp-devbox` / `kp-train`（并拒绝误配负优先级的 `kp-spot-opportunistic`，防止高价队列任务被当成 Spot 误杀）。
2. **VAP 策略（`tenant-policy.yaml` & `workload-queue-policy.yaml`）**：
   - 保持 `queue-name == 'spot'` 强制 `kp-spot-opportunistic` 的零信任兜底；非 `spot` 队列（`reserved` / `ondemand`）继续放行标准业务优先级。

### 3.4 保留 `--controllers` 模块裁剪与控制器文件清理清单

- `--controllers` 支持：`workspace,resourcepool,network,quota,queue,storage,sync`（移除 `access`；不再因 `workspace` 开启而强制打开子模块，未开启的子模块自动裁剪 Informer Cache 与 `manager-role.yaml` RBAC）。
- **删除文件**：
  - `internal/controller/workspace_children.go`
  - `internal/controller/namespacenetwork_controller.go`
  - `internal/controller/namespacequota_controller.go`
  - `internal/controller/namespacequeue_controller.go`（核心纯函数迁入 `workspace_queue.go`）
  - `internal/controller/namespacestorage_controller.go`（核心纯函数迁入 `workspace_storage.go`）
  - `internal/controller/namespaceaccess_controller.go`

---

## 4. 模块三：去 CRD 化的身份与授权体系（`pkg/access` + CLI + VAP）

### 4.1 抽取公共导出包 `pkg/access`（CLI 与外部平台后端共用 SDK）

将 `internal/identity` 与 `internal/cli/ws/access.go` 核心逻辑提炼为标准无状态客户端包 `pkg/access`：

```text
pkg/access/
  ├─ client.go      # Client{Kube kubernetes.Interface, AccountsNS, ManagersNS, PlatformNS string}
  ├─ grant.go       # Grant(ctx, GrantOptions) / SetRole / SetSuspended / Delete / List
  ├─ token.go       # IssueToken / BuildKubeconfig（0600 临时文件 + 原子 rename）
  └─ rotate.go      # 原 internal/identity/rotate.go（同步 RotateServiceAccountUID 换 UID 吊销 JWT）
```

- **统一原生数据模型（废除 `wsn-*`，统一 `wsa-*`）**：
  - `Kind == ServiceAccount`：在 `workspace-accounts` 创建 `wsa-<target-ns>-<subject>` SA，并在 `<target-ns>` 创建确定性命名的 `RoleBinding`；
  - `Kind == User | Group`：直接在 `<target-ns>` 创建确定性命名的 `RoleBinding`，注解记录原始主体名与可选 `workspace.scclabs.dev/expires-at: <RFC3339>`；
  - 每个主体独立一个 `RoleBinding` 对象，多客户端/平台并发增删不同成员零 `resourceVersion` 冲突。

### 4.2 `kubectl-ws` 访问命令统一与 VAP / TTL 闭环

1. **CLI 收敛**：删除 `internal/cli/ws/namespace_access.go`（543 行），`kubectl ws access` 统一支持 `-w/--workspace` 与 `-n/--namespace`，底层全部调用 `pkg/access.Client`。
2. **`platform-rb-scope-policy` VAP 升级（`charts/workspace/templates/rbac/workspace-platform-roles.yaml`）**：
   - 允许 Tier 1 在带 `workspace.scclabs.dev/name` 或 `workspace.scclabs.dev/access-enabled=true` 的非 `-build` Namespace 内管理 `RoleBinding`；
   - `subjects` 校验放行非 `system:*` / `kubeadm:*` 前缀的 OIDC `User` 与 `Group`；
   - 删除 `modular-scope-policy` VAP 及其 Binding；移除 `workspace-platform-client` 中的 5 个 `namespace*` CRD 规则。
3. **TTL 自动过期与 `freezeAccessOnExpiry` 控制器兜底（`workspace_lifecycle.go`）**：
   - `WorkspaceReconciler` 利用受限 `RoleBinding` 缓存自动清理目标 NS 下超过 `workspace.scclabs.dev/expires-at` 的受管 `RoleBinding`，并在 `Workspace` 到期且 `freezeAccessOnExpiry=true` 时移除租户 `RoleBinding`；
   - 从 `manager-role.yaml` 移除 Manager 对 `workspace-accounts` `serviceaccounts` 的 `delete` 与 `serviceaccounts/token` 的 `create` 权限。

---

## 5. 模块四：Helm Chart、指标告警、CLI 巡检与文档同步

1. **CRD 清单清理**：
   - 删除 `config/crd/bases/` 与 `charts/workspace/templates/crd/` 下的 5 个 `namespace*` YAML，运行 `make manifests generate` 与 `./hack/sync-chart-crds.sh` 保持 4 个 CRD 严格对齐。
2. **Prometheus 指标与告警同步**：
   - 移除 `workspace_modular_ready` 指标与 `WorkspaceModularResourceNotReady` 告警；
   - `workspace_compute_gpu_seconds_total` 与 `workspace_queue_allocated_gpus` 的 `queue_class` 标签正式输出 `Reserved` / `OnDemand` / `Spot` 三档，支撑财务系统直接按预付费包、按量后付费、Spot 后付费出账。
3. **`kubectl-ws` 其他子命令同步**：
   - `doctor.go`：预期 CRD 集合更新为 4 个；校验三层队列投影与 Namespace `max-exec-time-*` 标签一致性；
   - `status.go` / `capacity.go`：清晰展示 `reserved` / `ondemand` / `spot` 各队列状态与保底/可借容量；
   - `simulate.go`：读取 `WorkspaceList` 中的 `spec.compute.reserved.quotas` 进行 What-If 保底容量推演；
   - `audit.go`：汇总各 Workspace 的 `reserved` 保底、`ondemand`/`spot` 弹性上限，并通过 `pkg/access` 导出原生成员与 TTL 台账。
4. **全量文档同步**：
   - 更新 `README.md`、`docs/architecture.md`、`docs/crd.md`、`docs/deployment.md`、`docs/security.md`、`docs/operations.md`、`docs/development.md`。

---

## 6. 分阶段执行计划（5 Waves 原子推进）

| 阶段 | 核心交付物 | 关键改动文件 | 阶段验证门禁 |
| --- | --- | --- | --- |
| **Wave 1：抽取 `pkg/access` 公共 SDK** | 将身份轮换与原生 SA/RoleBinding/TokenRequest 管理提炼为独立导出包（支持 SA/User/Group 与 `expires-at` 注解） | 新增 `pkg/access/*.go`，迁移 `internal/identity/rotate.go` | `go test -race ./pkg/access/...` |
| **Wave 2：CRD 收敛（9 → 4）与三层队列 Schema** | `WorkspaceSpec` 四大模块指针化、重构 `WorkspaceComputeSpec` 为 `reserved`/`ondemand`/`spot` 三层模型、移除 `spec.access` 与 5 个 `namespace*_types.go`、升级 `pkg/naming`/`pkg/platform`/`pkg/template` 并重新生成 4 个 CRD | `api/v1alpha1/*.go`、`pkg/naming/*.go`、`pkg/platform/*.go`、`pkg/template/*.go`、`config/crd/bases/`、`charts/workspace/templates/crd/` | `make manifests generate fmt vet`、`go test ./pkg/naming/... ./pkg/platform/... ./pkg/template/...` |
| **Wave 3：容量引擎、Controller 内聚与 Webhook 三队列适配** | `pkg/capacity` & `pkg/kf` 支持三层队列投影；`WorkspaceReconciler` 内聚四阶段 Pipeline 与 RB TTL 巡检；`ClusterStateIndex`/`CohortProjection` 直连 `Workspace`；Webhook 适配 `reserved`/`ondemand`/`spot` 注入、`queue-class` 与超时校验；删除 `workspace_children.go` 与 5 个 `namespace*_controller.go` | `pkg/capacity/*.go`、`pkg/kf/*.go`、`internal/controller/*.go`、`internal/webhook/*.go`、`cmd/main.go`、`pkg/metrics/*.go` | `go test -race ./pkg/capacity/... ./pkg/kf/... ./internal/controller/... ./internal/webhook/...` |
| **Wave 4：CLI 收敛与 Helm Chart / VAP 升级** | `kubectl-ws` 接入 `pkg/access`、删除 `namespace_access.go`，适配 `doctor`/`status`/`simulate`/`audit` 三层队列展示；更新 Helm RBAC、`platform-rb-scope-policy`、告警与 Chart 单测 | `internal/cli/ws/*.go`、`charts/workspace/**`、`test/chart/**` | `go test -race ./internal/cli/... ./test/chart/...`、`make helm-lint` |
| **Wave 5：文档全量同步与一致性终验** | 更新 `README.md` 与 `docs/*.md`，增强 `hack/verify-consistency.sh`（校验 CRD 数量严格为 4、指标全覆盖、无遗留废弃 CRD 引用） | `README.md`、`docs/*.md`、`hack/verify-consistency.sh` | 全量门禁（见 §8）100% 绿灯 |

---

## 7. 存量集群平滑迁移指南（Runbook）

1. **转换存量 `Workspace` 队列字段与独立 `Namespace*` CR**：
   - 原 `compute.guarantees` 映射关系：
     - `guaranteedGPUs > 0` 的条目迁入 `compute.reserved.quotas[]`（`gpus: guaranteedGPUs`）；
     - 原先若依赖 `ondemand` 队列借用弹性卡（原 `borrowLimitGPUs == nil` 或 `> 0`），保持 `compute.ondemand.enabled: true`（若有借用上限则填入 `compute.ondemand.borrowLimitByFamily`）；原先若设了 `borrowLimitGPUs: 0`（纯包卡不借弹性），则设 `compute.ondemand.enabled: false`；
   - 无 `ownerReferences` 的独立 `NamespaceNetwork`/`NamespaceQuota`/`NamespaceQueue`/`NamespaceStorage` 转换为 `adoptExistingNamespace: true` 的同名 `Workspace`（仅填对应非空模块）。
2. **转换存量工作负载队列标签提示**：
   - 未写 `kueue.x-k8s.io/queue-name`（走 `defaultQueue`）的工作负载：升级后自动路由至 `reserved`（若已购包）或 `ondemand`（纯按量租户），**无需修改业务 YAML**；
   - 曾在业务 YAML 硬编码 `kueue.x-k8s.io/queue-name: ondemand` 且预期仅消耗预付费包卡的任务，将标签更新为 `reserved`（保留 `ondemand` 则走后付费按量弹性队列）。
3. **转换 `NamespaceAccess` 授权记录（若有）**：
   - 通过 `kubectl ws access create` 重新绑定 OIDC `User`/`Group` 或为既有 SA 补打 `workspace.scclabs.dev/namespace=<ns>` 标签并移除 `NamespaceAccess` `OwnerReference`。
4. **应用新版 Chart 并清理废弃的 5 个 `Namespace*` CRD**：
   ```bash
   kubectl apply -f charts/workspace/templates/crd/
   helm upgrade workspace ./charts/workspace -n workspace-system --reuse-values
   kubectl delete crd \
     namespacenetworks.workspace.scclabs.dev \
     namespacequotas.workspace.scclabs.dev \
     namespacequeues.workspace.scclabs.dev \
     namespaceaccesses.workspace.scclabs.dev \
     namespacestorages.workspace.scclabs.dev
   kubectl ws doctor
   ```

---

## 8. 验收标准与自动化校验命令（Definition of Done）

全部 Wave 完成后，必须满足以下硬性验收标准（遵循 `AGENTS.md` 开发红线）：

- [ ] `config/crd/bases/` 与 `charts/workspace/templates/crd/` 严格只包含 **4 个 CRD**（`instancetypes`、`resourcepools`、`workspaces`、`workspacetemplates`）。
- [ ] 三层队列单元测试与 envtest 全覆盖：
  - `reserved` 队列严格 `borrowingLimit=0`（包卡满额即排队，绝不溢出借卡），`ondemand` 队列 `nominalQuota=0` 且高优按量借卡，`spot` 队列强制 `kp-spot-opportunistic` 低优借卡；
  - 任意单开/双开/三开组合、`defaultQueue` 自动回退、跨三队列切换时的 `max-exec-time-{reserved,ondemand,spot}` 注入与越界拒绝、`queue_class`（`Reserved`/`OnDemand`/`Spot`）秒级计量全部验证通过。
- [ ] 新建全托管 `Workspace` 与存量附着 `Workspace`（`adoptExistingNamespace: true`）各模块按需启停及置 `nil` 自动回收测试通过。
- [ ] `pkg/access` 与 `kubectl ws access` 覆盖 `ServiceAccount` / `User` / `Group` 授权、Token 签发、UID 轮换吊销、冻结恢复、TTL 过期清理及 `platform-rb-scope-policy` VAP 正负向测试。
- [ ] 以下全部校验命令零警告、零失败退出：

```bash
make manifests generate fmt vet
./hack/sync-chart-crds.sh
./hack/verify-consistency.sh
make lint
go test -race ./pkg/... ./internal/... ./test/chart/...
make test
make helm-lint
make build-cli
```
