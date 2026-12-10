# `workspace` 常见增强功能实施方案

> 基线版本：`v0.24.0`（API 组 `workspace.scclabs.dev/v1alpha1`）
> 目标受众：平台架构师、Operator 维护者、集群管理员

---

## 1. 现状基线与规划原则

### 1.1 `v0.24.0` 能力基线

`workspace` 已完成多租户 GPU/AI 集群的核心治理闭环：

- **硬件与调度层**：`InstanceType`（多厂商 GPU / 受控 MIG / RDMA）、`ResourcePool`（物理归属、N+1 热备、TAS 拓扑、`freeGPUBuckets`）、`CohortProjectionReconciler`（根 Cohort 与部门中间 Cohort、Fair Sharing）与 `NamespaceQueue`（`ondemand`/`spot`、潮汐纯 Spot、`Hold`/`HoldAndDrain`、`maxExecutionTime`）。
- **模块化租户层**：`Workspace`（Composite，含 `<ns>-build` 隔离、`expiresAt`、`namespaceMetadata`、`sharedResources`）与 6 个原子 `Namespace*` CRD（`NamespaceNetwork` / `NamespaceQuota` / `NamespaceQueue` / `NamespaceAccess` / `NamespaceRegistry` / `NamespaceObservability`）。
- **零信任与解耦层**：全部 9 个外部/兄弟集成通过 `integrations.*` 按需启用；聚合 RBAC + Tier 0/1/2 分级身份；零 CRD 查询 Webhook（带 CEL `matchConditions`）与全套 VAP（含 `image-policy`、`config-env-policy`、`secret-policy`、`gateway.scclabs.dev/*` 与 `trusted-workload` 锁）。
- **可观测与运维层**：Prometheus 指标（支持 `compact` 基数模式）、7 条内置 `PrometheusRule`、Kubernetes Events 与 `kubectl-ws`（`capacity`/`status`/`doctor`/`suspend`/`resume`/`access`/`platform`/`version`/`completion`）。

### 1.2 演进设计原则（硬性约束）

后续所有新增功能必须严格遵循既有架构红线：

1. **核心零外部耦合**：任何依赖外部组件（如 Prometheus/DCGM 查询、Gateway API、云厂商镜像仓库、Kueue Provisioning）的能力，必须挂在 `integrations.<name>.enabled`（默认 `false`）下，并在 `profile=basic` 时强制关闭。
2. **Webhook 零 CRD 查询**：Mutating Webhook 仅通过目标 Namespace 标签/注解与内存缓存决策，绝不在准入热路径引入额外 CRD API 调用。
3. **物理供给与逻辑配额分离**：`ResourcePool` 继续只做物理供给观测与污点权属，不接管节点 Drain/上下线；逻辑配额与调度策略下沉到 `NamespaceQueue` / Kueue。
4. **Tier 0 / Tier 1 / Tier 2 权限边界不退化**：目录类/模板类/平台网络出口白名单等集群级策略仅 Tier 0 可写；Tier 1 只能引用不可提权。
5. **向后兼容与大规模性能**：所有新增 CRD 字段提供安全默认值并附带 CEL `XValidation`；Helm Chart 新增嵌套配置必须保证 `helm upgrade --reuse-values` 安全；控制器遵循 100x 规模约束（无无界状态列表、控制 Prometheus 指标基数）。

---

## 2. 建议功能全景矩阵

按多租户 GPU/AI 平台的通用刚需程度、架构契合度与投入产出比，建议分三个阶段推进以下 10 项常见功能：

| 编号 | 功能名称 | 优先级 | 建议版本 | 所属层级 | 外部依赖 | 核心价值 |
| --- | --- | --- | --- | --- | --- | --- |
| F1 | `WorkspaceTemplate` 模板与档位预设 | P0 | `v0.25.0` | 租户编排 | 无 | 消除开户样板 YAML，标准化租户档位 |
| F2 | `Workspace` 软删除保护与到期宽限期 | P0 | `v0.25.0` | 租户生命周期 | 无 | 防止误删租户导致 PVC/模型/镜像不可逆丢失 |
| F3 | `NamespaceNetwork` 命名出口白名单组与代理模板 | P0 | `v0.25.0` | 网络隔离 | 可选 Cilium | 复用 PyPI/HF/GitHub 出口策略，统一代理治理 |
| F4 | `kubectl-ws` 运维增强（容量仿真 / Dry-Run / 合规审计） | P0 | `v0.25.0` | CLI / 运维 | 无 | 变更前 What-If 评估、快速定位准入拒绝、一键合规导出 |
| F5 | 租户计费元数据、GPU-Hours 计量与预算熔断 | P1 | `v0.26.0` | 配额与成本 | 无（可选对接 Prometheus） | 补齐成本分摊（Chargeback）与超预算自动暂停闭环 |
| F6 | 僵尸/空闲负载治理（Job TTL 默认值 + 空闲 GPU 回收） | P1 | `v0.26.0` | 调度与治理 | 第一阶段无；第二阶段可选 DCGM | 清理 Completed 孤儿对象，回收 0% 利用率闲置卡 |
| F7 | `NamespaceStorage` 声明式持久卷与只读公共数据集分发 | P1 | `v0.26.0` | 存储与数据 | 无 | 自动预置租户数据盘，安全分发只读模型/数据集 |
| F8 | 节点硬件健康感知（Xid/ECC 异常容量剔除与可选自动隔离） | P1 | `v0.26.0` | 物理供给 | 无（消费标准 Node Condition/Label） | 坏卡节点自动从 Cohort 可售容量剔除，避免任务黑洞 |
| F9 | 定时潮汐配额窗口（`QuotaSchedule`）与 Kueue AdmissionCheck | P2 | `v0.27.0` | 逻辑调度 | Kueue `v1beta2` | 支持“白天推理保底、夜间训练借用”与云上弹性拉起 |
| F10 | 多镜像仓库 Provider 扩展与 Gateway API 域名隔离 | P2 | `v0.27.0` | 外部生态 | 按需 `integrations.*` | 解耦 Harbor 单一绑定，补齐多租户 `HTTPRoute` 防抢注 |

---

## 3. 分功能详细实施方案

### F1：`WorkspaceTemplate` 模板与档位预设（P0）

#### 背景与痛点
当前每个 `Workspace` 需完整声明 `network`、`quota`、`compute`、`limitRange`、`storageClasses` 等字段。多租户平台通常按角色划分为固定档位（如 `student-spot`、`research-gpu`、`prod-inference`），手工拷贝容易漂移且难以统一治理默认策略。

#### API 与配置设计
新增 Cluster-scoped CRD `WorkspaceTemplate`（简称 `wst`，`api/v1alpha1/workspacetemplate_types.go`）：

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: WorkspaceTemplate
metadata:
  name: research-gpu-standard
spec:
  displayName: "科研 GPU 标准档位"
  description: "默认开启东西向隔离、Spot 队列与 24h 最大执行时长"
  defaults:
    network:
      egressMode: Restricted
      egressProfiles: ["pypi", "huggingface"]
    quota:
      maxPods: 200
      maxStorage: 2Ti
      limitRange:
        defaultRequestCPU: "500m"
        defaultRequestMemory: "1Gi"
    compute:
      defaultQueue: ondemand
      instanceTypePolicy: Strict
      maxExecutionTime: 72h
      spot:
        enabled: true
        maxExecutionTime: 24h
    deletionProtection: true
```

在 `Workspace.spec` 新增：
- `templateRef`：`{ name: string, syncPolicy: "Once" | "Continuous" }`（默认 `Once`，避免修改模板意外冲击存量生产租户；显式 `Continuous` 时模板变更触发关联 `Workspace` 重协调）。
- `Workspace.status.appliedTemplate`：记录 `{ name, generation, appliedAt }`。

#### 实现要点
- **合并引擎**：新增 `pkg/template/merge.go`，采用结构化深合并策略——`Workspace.spec` 显式非零/非 nil 字段优先覆盖模板默认值，避免使用 `reflect` 魔法；合并结果仅在内存中用于投影子 CR（`NamespaceNetwork`/`NamespaceQuota`/`NamespaceQueue`），不回写污染 `Workspace.spec`。
- **控制器联动**：在 `internal/controller/workspace_controller.go` 增加对 `WorkspaceTemplate` 的 `Watches`（通过 field index `spec.templateRef.name` 精准反查仅设置了 `syncPolicy: Continuous` 的 `Workspace`，避免全量风暴）。
- **RBAC 与 VAP**：
  - `WorkspaceTemplate` 仅 Tier 0 可写；Tier 1（`workspace-platform-client`）与 `workspace-catalog-viewer` 授予只读 `get`/`list`/`watch`。
  - 模板引用不存在时置 `Ready=False (TemplateNotFound)`，不阻断既有资源（保留上次有效配置或阻止首次初始化）。

#### 验收标准
- 单元测试覆盖 `Once` vs `Continuous`、字段级覆盖优先级、模板缺失与删除保护。
- `make manifests generate` 同步 CRD 至 `charts/workspace/templates/crd/`。

---

### F2：`Workspace` 软删除保护与到期宽限期（P0）

#### 背景与痛点
当前删除 `Workspace` 会直接级联清理 Namespace 及 PVC、Harbor 项目等资产。虽然已有 `spec.expiresAt` 到期自动暂停，但缺乏“防误删锁”与“到期暂停 → 宽限期保留 → 确认清理”的两阶段生命周期。

#### API 与配置设计
在 `Workspace.spec` 新增：
- `deletionProtection`（`*bool`，默认 `false`，可通过 `WorkspaceTemplate` 或 `workspace-platform` 的 `lifecycle.defaultDeletionProtection` 设为默认 `true`）。
- `lifecycle`（可选结构体）：
  - `freezeAccessOnExpiry`（`bool`，默认 `false`）：`expiresAt` 到期时除暂停队列外，同步将托管 `NamespaceAccess` 置为冻结态（撤销外部 kubeconfig 访问）。
  - `gracePeriodAfterExpiry`（`*metav1.Duration`）：到期后宽限期，期间发 `ExpiringGracePeriod` 事件与告警，超期后置 `Condition: RetentionExpired=True`（**默认不自动删 Namespace**，由外部运维或显式策略决定，避免数据灾难）。

#### 实现要点
- **VAP 拦截删除**：在 `charts/workspace/templates/admission-policy/` 新增 `<fullname>-workspace-deletion-guard` VAP，匹配 `DELETE workspaces.workspace.scclabs.dev`，当 `oldObject.spec.deletionProtection == true` 时直接拒绝（即使 Tier 1 或管理员也必须先 `patch deletionProtection=false` 才能删除，防止手滑）。
- **控制器联动**：`WorkspaceReconciler` 在 `expiresAt` 到期逻辑中，根据 `freezeAccessOnExpiry` 透传冻结标记到托管 `NamespaceAccess` 子 CR，并计算 `gracePeriodAfterExpiry` 下次 Requeue 时间。
- **指标与告警**：新增 `workspace_expired` Gauge（标签 `workspace`, `stage="suspended"|"retention_expired"`），并纳入可选 `PrometheusRule`。

#### 验收标准
- envtest 验证开启 `deletionProtection: true` 时 `DELETE` 被 VAP 拒绝，置 `false` 后正常清理。
- 验证 `expiresAt` 到期后队列暂停与 `NamespaceAccess` 冻结联动，延长 `expiresAt` 后自动恢复。

---

### F3：`NamespaceNetwork` 命名出口白名单组与代理模板（P0）

#### 背景与痛点
AI 租户常需访问 PyPI、HuggingFace、GitHub、conda、内部镜像源等固定域名集合。当前需在每个 `Workspace`/`NamespaceNetwork` 重复填写长列表 `egressAllowDomains` 或 CIDR，维护成本高且易拼错；同时企业内网常需为受限出口租户统一注入公司 HTTP 代理。

#### API 与配置设计
1. **平台配置（`pkg/platform/config.go` -> `network.egressProfiles`）**：
   ```yaml
   network:
     egressProfiles:
       pypi:
         domains: ["pypi.org", "files.pythonhosted.org"]
       huggingface:
         domains: ["huggingface.co", "cdn-lfs.huggingface.co", "*.hf.co"]
       corp-proxy:
         cidrs: ["10.20.30.40/32"]
         ports: [3128]
         httpProxy: "http://10.20.30.40:3128"
         noProxy: ".svc,.cluster.local,10.0.0.0/8"
   ```
2. **`NamespaceNetwork.spec` / `Workspace.spec.network` 新增**：
   - `egressProfiles`（`[]string`，最多 16 项）：按名称引用平台预定义的出口白名单组。
   - `injectProxy`（`*bool`，默认 `false`）：当引用的 profile 配置了 `httpProxy` 时，授权 Webhook 自动为该 Namespace Pod 注入代理环境变量。

#### 实现要点
- **网络渲染合并**：在 `internal/controller/network_shared.go` 展开 `egressProfiles` 中的 `domains` 与 `cidrs`/`ports`，与租户显式声明的 `egressAllowDomains`/`egressAllowCIDRs` 去重合并（使用标准库 `slices.Sort` + `slices.Compact`），分别写入标准 `NetworkPolicy`（CIDR/Port）与 `CiliumNetworkPolicy`（FQDN）。
- **零 CRD 查询代理注入**：若开启 `injectProxy`，`NamespaceNetworkReconciler` 将目标 profile 名称写入 Namespace 标签 `workspace.scclabs.dev/egress-proxy-profile: <name>`；`PodMutator` 读取内存缓存的 `platform.Config` 完成 `HTTP_PROXY`/`HTTPS_PROXY`/`NO_PROXY` 缺省注入（不覆盖容器显式声明的值）。
- **安全边界**：`egressProfiles` 定义权仅归 Tier 0（`workspace-platform` ConfigMap）；租户引用不存在的 profile 名时置 `NetworkIsolationReady=False (UnknownEgressProfile)`，不静默放宽网络。

#### 验收标准
- 单元测试覆盖多 profile 合并去重、缺失 Cilium 时的 `DegradedNoCilium` 降级、未知 profile 报错、Webhook 代理注入与既有环境变量保留。

---

### F4：`kubectl-ws` 运维增强：容量仿真 / Dry-Run 诊断 / 合规审计（P0）

#### 背景与痛点
平台管理员在审批租户新保底配额前，无法直观预判是否会触发 Cohort 降级或超卖；租户遇到 Pod 被准入拦截时，定位是哪个 VAP 或 Webhook 规则耗时较长；安全合规团队需要定期导出多租户权限与隔离台账。

#### 命令设计（`internal/cli/ws/`）
1. **`kubectl ws simulate`（只读容量 What-If 仿真）**：
   - 示例：`kubectl ws simulate --workspace team-a --gpu-model h800 --rdma --guaranteed 16`
   - 实现：复用 `pkg/capacity` 与 `internal/controller/cohort_controller.go` 中抽离出的纯函数评估器，拉取当前 `ResourcePool` 与 `NamespaceQueue` 快照，在本地模拟变更前后的 `SchedulableGPUs`、`ReservedGPUs`、`HotSpareGPUs`、`SellableGuaranteeGPUs` 与 `CohortPhase`（`Ready` / `Degraded` / `Oversubscribed`），零集群写操作。
2. **`kubectl ws dry-run -f <manifest.yaml> [-n <ns>]`（准入预演与排障）**：
   - 调用 Kubernetes API Server `DryRun=All` 提交目标工作负载，捕获 Mutating Webhook 注入前后的 diff（高亮展示注入的 `queue-name`、`InstanceType` 资源、`runtimeClassName`、`max-exec-time-seconds`、`rdma`）以及 VAP 拒绝原因与修复建议。
3. **`kubectl ws audit [--format table|json|csv]`（合规台账导出）**：
   - 汇总输出所有 `Workspace` 及独立 `Namespace*` CR 的：隔离状态、PSA 级别、保底/Spot 配额、到期时间、外部 `NamespaceAccess` 主体与 TTL、Harbor Robot 剩余有效期、异常 Condition。

#### 验收标准
- 在 `internal/cli/ws/ws_test.go` 使用 fake client 覆盖 `simulate`（正常/降级/超卖三种场景）与 `audit`（table/json/csv 输出格式）。

---

### F5：租户计费元数据、GPU-Hours 计量与预算熔断（P1）

#### 背景与痛点
当前指标仅提供瞬时占卡数（`workspace_queue_allocated_gpus`），缺少成本中心维度标签与累计 GPU-Hours 统计，也无法针对科研经费/项目预算设置“80% 预警、100% 自动暂停”的硬护栏。

#### API 与配置设计
在 `Workspace.spec` 新增 `billing`（可选）：
```yaml
spec:
  billing:
    costCenter: "dept-nlp-2026"
    owner: "alice@example.com"
    budget:
      # 周期预算（可选）：Monthly / Total
      period: Monthly
      limitGPUHours: 10000
      warningThresholdPercent: 80
      exceededAction: SuspendHold   # Warn | SuspendHold | SuspendHoldAndDrain
```

#### 实现要点
- **指标与计量（无外部依赖基线）**：
  - 在 `NamespaceQueueReconciler` / 独立轻量 `AccountingReconciler` 中按固定周期（如 60s）基于当前活跃已分配 GPU 累加 `workspace_compute_gpu_seconds_total{workspace, family, queue_class, cost_center}` Counter（同时支持 `metricsCardinality=compact` 折叠细粒度标签）。
  - 在 `Workspace.status.billing` 记录当前周期累计 `consumedGPUHours`、`periodStart`、`budgetState`（`WithinBudget` / `Warning` / `Exceeded`）；对于需要精确跨重启账单的场景，支持通过 `integrations.billing.prometheusURL` 可选从 Prometheus 周期拉取权威 `sum_over_time` 校准，避免单靠内存累加在 Manager 长期宕机时丢失精度。
- **预算熔断联动**：
  - 达到 `warningThresholdPercent` 时写入 `Condition: BudgetWarning=True` 与 Warning Event；
  - 达到 100% 且 `exceededAction` 为 `SuspendHold`/`SuspendHoldAndDrain` 时，通过子 CR `NamespaceQueue` 触发暂停（并在 `status` 标明原因 `BudgetExceeded`，区别于人工 `spec.compute.suspend`）。

#### 安全与性能边界
- `billing.costCenter`、`budget.limitGPUHours` 与 `exceededAction` 在 `adopt-scope-policy` / `modular-scope-policy` 中限制仅 Tier 0 / 平台管理员可修改，防止租户自行调高预算。
- 仅在 `spec.billing.budget` 非空时激活预算评估，零配置租户无额外开销。

---

### F6：僵尸与空闲工作负载治理（P1）

#### 背景与痛点
GPU 集群中两类典型浪费长期存在：
1. 大量已结束（`Succeeded`/`Failed`）的 `Job` 与孤儿 `Pod` 堆积，拖慢 API Server List 与 `ResourcePoolReconciler` 节点槽位计算；
2. 交互式开发容器或卡死的训练任务长期占用 GPU 但利用率接近 0%。

#### 分两阶段实施
- **阶段一（核心零耦合，默认可用）**：
  - 在 `NamespaceQueue.spec` / `Workspace.spec.compute` 增加 `defaultJobTTLSecondsAfterFinished`（`*int32`，`>= 60`）；
  - 投影至 Namespace 标签 `workspace.scclabs.dev/default-job-ttl`；
  - `WorkloadMutator` 在 `batch/v1 Job` `CREATE` 且未显式设置 `spec.ttlSecondsAfterFinished` 时自动注入该默认值（零 CRD 查询）。
- **阶段二（可选 `integrations.idleReaper.enabled=true`）**：
  - 平台配置指定 Prometheus/DCGM 查询端点与指标名（默认 `DCGM_FI_DEV_GPU_UTIL`）；
  - 在 `Workspace.spec.compute.idlePolicy`（或 `NamespaceQueue.spec.idlePolicy`）配置：
    - `enabled: bool`
    - `gpuUtilizationThreshold: int32`（默认 `5`，单位 `%`）
    - `idleDuration: Duration`（最小 `30m`，如 `4h`）
    - `gracePeriod: Duration`（预警后宽限时间，如 `30m`）
    - `action: Warn | Evict`（默认 `Warn`，安全保守）
    - `exemptLabelSelector`: 豁免特定生产在线推理标签
  - 独立低频控制器（`--controllers` 新增 `idlereaper` 模块，默认关闭）仅对标记了 `idle-policy` 的 Namespace 执行采样，先写入 Pod 注解 `workspace.scclabs.dev/idle-since` 与 Warning Event，超过 `idleDuration + gracePeriod` 后按 `action` 执行 Eviction API 优雅驱逐（遵循 PDB），并上报 `workspace_idle_reaper_actions_total` 指标。

#### 验收标准
- 阶段一：Webhook 单测验证 `Job` 缺省注入 TTL、显式 TTL 不被覆盖、非 `Job` 对象不受影响。
- 阶段二：使用 mock Prometheus HTTP server 覆盖持续低利用率预警 → 恢复清零 → 超宽限期驱逐全流程。

---

### F7：`NamespaceStorage` 声明式持久卷与只读公共数据集分发（P1）

#### 背景与痛点
每个新建 `Workspace` 通常都需要：1）一块默认的团队持久化数据盘；2）挂载平台公共只读模型权重/数据集（如 NFS/JuiceFS/Lustre/对象存储 CSI）。目前缺少统一的声明式分发与权限防护，容易导致租户误删共享数据或以读写模式挂载公共卷。

#### API 与配置设计
1. **平台共享数据集目录（`workspace-platform` 的 `storage.sharedDatasets`）**：
   ```yaml
   storage:
     sharedDatasets:
       - name: hf-models-ro
         storageClassName: juicefs-shared
         volumeHandle: "jfs-public-models"   # 或指向模板 PV/CSI 参数
         size: 10Ti
         accessMode: ReadOnlyMany
   ```
2. **新增模块化 CRD `NamespaceStorage`（Cluster-scoped，简称 `nsstorage`）**，同步作为 `Workspace.spec.storage` 可选子能力：
   ```yaml
   apiVersion: workspace.scclabs.dev/v1alpha1
   kind: NamespaceStorage
   metadata:
     name: team-llm
   spec:
     volumes:
       - name: team-data
         storageClassName: fast-nvme
         size: 500Gi
         accessMode: ReadWriteMany
         reclaimPolicy: Retain   # Retain | Delete
     sharedDatasets:
       - name: hf-models-ro
         pvcName: dataset-hf-models   # 投影到租户 NS 内的 ReadOnlyMany PVC
   ```

#### 实现要点
- **控制器**：新增 `internal/controller/namespacestorage_controller.go`（纳入 `--controllers` 模块化开关 `storage`），遵循全套 6 个模块化控制器的保留 Namespace 防护与 `Workspace` Composite 所有权/无损解绑语义。
- **配额协同**：创建的租户 `volumes` 必须命中 `storagePools` 白名单；`sharedDatasets` 投影的静态 PV/PVC 强制 `ReadOnlyMany` 并打标 `workspace.scclabs.dev/managed-dataset: "true"`。
- **VAP 保护**：扩展 `secret-policy` 或新增 `storage-policy` 条款，禁止租户修改/删除托管 `ReadOnlyMany` 数据集 PVC，防止绕过只读边界。

---

### F8：节点硬件健康感知（Xid/ECC 异常容量剔除与可选自动隔离）（P1）

#### 背景与痛点
在大规模 GPU 集群中，节点经常处于 Kubernetes `Ready=True`，但单卡已发生 NVIDIA Xid / ECC 不可纠正错误或 NVLink/RDMA 链路降级（由 Node Problem Detector、NVIDIA GPU Feature Discovery 或外部巡检脚本写入 Node Condition/Label）。此时节点仍被计入 `ResourcePool.status.freeGPU` 与 Cohort 可售容量，导致保底计算虚高、新训练任务反复调度到故障节点失败。

#### API 与配置设计
在 `workspace-platform` 的 `resourcePool`（及单池 `ResourcePool.spec.healthCheck`）新增：
```yaml
resourcePool:
  unhealthyNodeConditions:
    - type: GpuXidError
      status: "True"
    - type: RdmaLinkDown
      status: "True"
  unhealthyNodeLabels:
    node.kubernetes.io/gpu-unhealthy: "true"
  # 默认 false（零侵入，仅做容量剔除与告警）；开启后自动添加 NoSchedule 污点
  autoTaintUnhealthy: false
```

#### 实现要点
- **容量核算增强**：修改 `internal/controller/node_accounting.go` 中的节点可调度判定函数，除 `Ready`、未 `Unschedulable`、无 `node-warming` 污点外，额外校验 `unhealthyNodeConditions` 与 `unhealthyNodeLabels`。
- **状态与指标**：
  - `ResourcePool.status` 新增 `unhealthyNodes`（`int32`）与有界 `unhealthyNodeNames`（最多记录 20 个，防 etcd 膨胀）；
  - 新增 Prometheus 指标 `workspace_resourcepool_unhealthy_nodes{pool}` 及告警 `WorkspaceResourcePoolUnhealthyNodes`；
  - 若开启 `autoTaintUnhealthy`，复用 `ResourcePoolReconciler` 既有的 `managed-pool-taints` 权属机制追加/清理 `workspace.scclabs.dev/hardware-unhealthy:NoSchedule` 污点，绝不覆盖外部人工污点。

---

### F9：定时潮汐配额窗口（`QuotaSchedule`）与 Kueue AdmissionCheck（P2）

#### 背景与痛点
推理与训练混部集群常见规律是“工作日白天推理保底优先，夜间及周末将闲置保底释放给离线训练”；此外，云上集群常需对接 Kueue `ProvisioningRequest`（Cluster Autoscaler）实现节点池按需扩容。

#### API 与配置设计
1. **定时配额窗口（`NamespaceQueue.spec.schedules`）**：
   ```yaml
   schedules:
     - name: daytime-inference-boost
       cron: "0 9 * * 1-5"
       duration: 12h
       timezone: "Asia/Shanghai"
       guarantees:
         - gpuModel: h800
           rdma: true
           guaranteedGPUs: 16
   ```
   - 控制器在纯 Go 侧解析 Cron + IANA 时区（使用轻量无反射 cron 解析库），窗口生效时以窗口配额投影 `ClusterQueue`，窗口结束后自动切回基线 `guarantees`，并精确计算下一次窗口切换的 `RequeueAfter`；
   - `CohortProjectionReconciler` 同样感知当前生效窗口，确保 N+1 不变量实时准确。
2. **Kueue `AdmissionCheck` 透传（`integrations.kueueProvisioning`）**：
   - 在 `NamespaceQueue.spec` / 平台默认配置支持 `admissionChecks: []string`，由 `NamespaceQueueReconciler` 投影至 `ClusterQueue.spec.admissionChecks`，并在 `profile=ai` + 对应集成开启时开放只读校验。

---

### F10：多镜像仓库 Provider 扩展与 Gateway API 域名隔离（P2）

#### 背景与痛点
1. 当前 `NamespaceRegistry` 与 `Workspace.spec.registry` 仅内置 Harbor 客户端，云上用户（ACR / ECR / GAR / Zot）无法复用统一凭据分发与自动轮换体验。
2. 多租户通过 Gateway API 暴露服务时，缺乏自动化的 `ReferenceGrant` 投影与 `HTTPRoute` 主机名防抢注护栏。

#### 实现要点
1. **多镜像仓库 Provider（`pkg/registry/`）**：
   - 保持现有 `pkg/registry.Provider` 接口与 `harbor.*` 配置 100% 兼容；
   - 新增 `generic`（从平台只读 Secret 或 Workload Identity 同步凭据到租户 `imagePullSecrets`）与 `zot`/`acr`/`ecr` 适配器，通过 Helm `registry.provider` 选择实现。
2. **Gateway API 多租户护栏（`integrations.gatewayAPI.enabled=true`）**：
   - 新增按需聚合 RBAC（允许租户在自有 NS 内管理 `HTTPRoute`/`GRPCRoute`）；
   - `WorkspaceReconciler` / `NamespaceNetworkReconciler` 在启用 Gateway 且目标 NS 开启入口时，按需管理与平台 Gateway 匹配的 `ReferenceGrant`；
   - 新增 VAP `<fullname>-httproute-policy`：强制租户 `HTTPRoute.spec.hostnames` 必须命中允许的租户域名后缀（如 `*.<ns>.<ingress.domain>`），并仅允许引用平台配置的 `parentRefs` Gateway，防止跨租户域名劫持。

---

## 4. 分阶段实施路线图

### Phase 1：`v0.25.0` — 租户体验与日常治理（P0，预计 2~3 周）
- **交付项**：F1（`WorkspaceTemplate`）、F2（软删除保护与到期宽限期）、F3（命名出口白名单组与代理模板）、F4（`kubectl ws simulate` / `dry-run` / `audit`）。
- **依赖关系**：F1 建议先于 F2/F3 合并 schema，使 `WorkspaceTemplate` 原生支持预设 `deletionProtection` 与 `egressProfiles`。
- **升级影响**：纯增量字段与新增可选 CRD，现有 `Workspace`/`Namespace*` 零破坏性变更。

### Phase 2：`v0.26.0` — 成本、数据与硬件可靠性闭环（P1，预计 3~4 周）
- **交付项**：F5（计费元数据与预算熔断）、F6（Job TTL 注入 + 可选空闲 GPU 回收）、F7（`NamespaceStorage` 与只读数据集分发）、F8（节点硬件健康感知）。
- **灰度策略**：
  - F5 的 `exceededAction` 默认 `Warn`；
  - F6 阶段二 `integrations.idleReaper.enabled` 默认 `false`，`action` 默认 `Warn`；
  - F8 的 `autoTaintUnhealthy` 默认 `false`，先在生产集群通过指标观测准确度后再按需开启。

### Phase 3：`v0.27.0` — 高级潮汐调度与云原生生态解耦（P2，预计 3~4 周）
- **交付项**：F9（定时潮汐配额 `QuotaSchedule` + Kueue `AdmissionCheck`）、F10（多镜像仓库 Provider + `integrations.gatewayAPI`）。
- **升级影响**：所有外部集成默认关闭，保持核心零耦合与 `profile=basic` 纯净度。

---

## 5. 工程规范与验收清单

每个功能 PR 合并前必须完成以下检查：

1. **CRD 与 RBAC 同步**：
   - 仅修改 `api/v1alpha1/*_types.go` 及控制器 RBAC 注解，**严禁手改** `config/crd/bases/*.yaml`、`config/rbac/role.yaml` 与 `**/zz_generated.*.go`；
   - 运行 `make manifests generate fmt vet`，并将 `config/crd/bases/` 同步到 `charts/workspace/templates/crd/`。
2. **代码与日志红线**：
   - 禁止导入 `sort`，统一使用标准库 `slices`（`depguard` 校验）；
   - 所有日志遵循 `logcheck`（首字母大写、结尾不加句号、指明对象类型、键值对成对平衡）。
3. **测试与安全回归**：
   - 新增 CRD 字段必须附带 CEL `XValidation` 并在 `internal/controller/crd_validation_test.go` 补充正向/负向用例；
   - 新增 VAP 规则必须在 `internal/controller/vap_admission_test.go` 覆盖 Tier 0/1/2 与绕过路径；
   - 新增 Webhook 逻辑必须附带基准测试（`internal/webhook/webhook_bench_test.go`）确认零额外 API 调用与低分配开销。
4. **Helm 与升级兼容性**：
   - 新增嵌套 `values.yaml` 配置键必须在模板中做好空值保护，确保 `helm upgrade --reuse-values` 平滑升级；
   - 全量执行：
     ```bash
     make manifests generate fmt vet
     make lint
     make test
     make helm-lint
     ```
