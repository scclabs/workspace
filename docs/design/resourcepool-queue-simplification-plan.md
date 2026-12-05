# 资源池极简化、`NamespaceQueue` 与组合式 `Workspace` 架构方案

> **状态**：已落地并完成本地全量测试与 `bz1-dev1` 实测验证（镜像 `cr.dev1.bz1.paratera.com:7443/library/workspace:0.22.0`） · **目标版本**：0.22.0 · **关联文档**：[namespace-modular-plan.md](./namespace-modular-plan.md)、[devbox-security-psa-plan.md](./devbox-security-psa-plan.md)

## 0. 摘要

结合真实生产形态（**无云上 Spot 池场景**、**潮汐集群以整集群 GPU 节点为单位且由外部系统控制节点上下线**）以及 `0.21.0` 已落地的 `Namespace*` 模块化架构，本方案将物理供给、队列配额与多控制器架构一次性收敛到位：

1. **物理层极简化**：移除 `ResourcePool.spec.provisioning`（`ondemand | tidal | iaas-spot`）、内置潮汐五态状态机与三级 `ResourceFlavor` 瀑布流；每种 `(gpuModel, rdma)` 硬件族仅投影唯一 `ResourceFlavor`（如 `h800-rdma`、`cpu`），节点上下线交由外部系统通过标准 `Ready` / `Unschedulable`（Cordon）自然联动。
2. **队列层收口与潮汐开箱即用**：修补“未配 `guarantees` 时 `ondemand` 队列默认无限借用”的配额漏洞；砍掉冗余 `subQueues`，聚焦 `ondemand` + `spot` 标准双队列；支持关闭 `ondemand` 队列、新增平台级默认队列 `compute.defaultQueue: spot`，并在 Webhook 自动对齐 `spot` 负载的低优 `PriorityClass` 与可回收标签。
3. **补齐 `NamespaceQueue` 并将 `Workspace` 收敛为纯组合控制器（Composite Controller）**：
   - 新增集群级 1:1 `NamespaceQueue`（`nsqueue`），使存量或轻量 Namespace 无需创建 `Workspace` 即可独立接入 Kueue 队列（潮汐集群仅需空 `spec: {}`）。
   - 保留 `Workspace` 作为新建全托管租户的一键入口（不下沉至 `kubectl-ws`，守住 `namespace-label-guard` 与 Tier 1 权限边界），但**将 `WorkspaceReconciler` 彻底演进为纯组合控制器**：不再直接创建底层 `NetworkPolicy`、`ResourceQuota`、`ClusterQueue`，而是通过 `OwnerReference` 声明式下发同名的 `NamespaceNetwork`、`NamespaceQuota`、`NamespaceQueue` 并聚合其状态，彻底消灭双轨控制器维护成本。

```text
                    ┌──────────────────────────────────────────────────────────┐
   新建全托管租户 ──► │ WorkspaceReconciler (纯组合控制器：NS 基线 + Harbor + 聚合) │
                    └────────────┬──────────────────┬──────────────────┬───────┘
                                 │ OwnerRef (SSA)   │ OwnerRef (SSA)   │ OwnerRef (SSA)
                                 ▼                  ▼                  ▼
   存量/轻量 NS  ──► ┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐
   按需独立挂载      │NamespaceNetwork │ │ NamespaceQuota  │ │ NamespaceQueue  │
                    └────────┬────────┘ └────────┬────────┘ └────────┬────────┘
                             │ 唯一实现            │ 唯一实现            │ 唯一实现 (单一真源)
                             ▼                   ▼                   ▼
                      NetworkPolicy(+CNP)   ResourceQuota     ClusterQueue+LocalQueue
                                                                     │
                                                         CohortProjectionReconciler
```

| 层次 / 对象 | 职责边界 | 谁来管理 |
| --- | --- | --- |
| `InstanceType`（`it`） | 静态算力切片目录（CPU、内存、GPU、RDMA） | 自动探测 / 平台管理员 |
| `ResourcePool`（`rp`） | 纯物理硬件节点归组、自定义污点同步、N+1 热备与 `nodeSlots` 槽位统计（无供给层级区分） | 自动合成 / 平台管理员 |
| `NamespaceQueue`（`nsqueue`，**新增**） | **集群唯一 Kueue 队列控制器**：管理 `<ns>` 的 `ClusterQueue` / `LocalQueue`、池白名单与默认队列标签 | 集群管理员 / Tier 1 / `Workspace` 组合下发 |
| `NamespaceNetwork` / `NamespaceQuota` | **集群唯一网络 / 配额控制器**：管理 `<ns>` 的网络隔离策略与原生 `ResourceQuota` | 集群管理员 / Tier 1 / `Workspace` 组合下发 |
| `NamespaceAccess` / `NamespaceRegistry` / `NamespaceObservability` | Tier 2 声明式账号吊销、租户自助 Harbor 与监控地址发现（保持 `0.21.0` 设计） | 管理员 / 租户 Admin |
| `Workspace`（`ws`，**纯组合壳**） | 新建全托管租户的一键入口：NS 生死与安全基线、Harbor `<ns>-build`、组合下发 `nsnet`/`nsquota`/`nsqueue` 并汇总状态 | 集群管理员 / Tier 1 |
| `kubectl-ws` | 无状态客户端辅助工具（`TokenRequest` 短期凭据签发、状态聚合查看，**不做服务端资源编排**） | 管理员 / 运维 CLI |

---

## 1. 现状问题与核心架构决策

### 1.1 现状问题

| # | 问题 | 代码位置 |
| --- | --- | --- |
| **P1** | **供给层过度设计**：`provisioning: ondemand \| tidal \| iaas-spot` 使每类硬件族膨胀出 3 个 `ResourceFlavor` 及 `spot` 瀑布流（`flavorFungibility` + `AdmissionCheck`），但实际无云 Spot，且潮汐节点上下线由外部系统统一控制 | `api/v1alpha1/resourcepool_types.go:39-154`、`pkg/resourcepool/tidal.go:1-308`、`pkg/capacity/capacity.go:685-793` |
| **P2** | **`ondemand` 队列存在无限借用绕过漏洞**：`guarantees` 未声明某 GPU 族时，`buildOnDemandFlavors` 生成 `NominalGPU: 0, BorrowLimitPtr: nil`（Kueue 语义为**不限额借用**），且 `ondemand` 硬编码必建无法关闭；租户手写 `queue-name: ondemand` 即可绕过 `spot` 限额并抢占他人 Spot 任务 | `pkg/capacity/capacity.go:421-428, 709-730`、`pkg/kf/kueue.go:137-139` |
| **P3** | **潮汐集群缺少全局默认 `spot` 与优先级自动对齐**：平台配置无全局 `defaultQueue`；且用户无感落入缺省 `spot` 队列时，若未填 `priorityClassName`（默认 `0 > -100`）或填了 `kp-train (1000)`，混部借用任务无法抢占它，`reclaimableSpotGPU` / `allocatedGPUs` 也会将其误判为按需负载 | `pkg/platform/config.go:239-254`、`pkg/resourcepool/resourcepool.go:176-191`、`internal/controller/workspace_queues.go:283-285` |
| **P4** | **Kueue 队列与 Webhook 仍强耦合 `Workspace`**：`ClusterQueue.spec.namespaceSelector` 写死匹配 `workspace.scclabs.dev/name`；`PodMutator` / `WorkloadMutator` 在 Namespace 无 `workspace.scclabs.dev/name` 时直接 `skip=true`；关闭 `workspace` 控制器会强制关闭 Webhook | `pkg/kf/kueue.go:282-284`、`internal/webhook/pod_webhook.go:1058-1075`、`cmd/main.go:176-179` |
| **P5** | **纯潮汐集群白扣热备**：平台默认 `defaultHotSpareNodes: 1` 在全集群 `reservedGPUs == 0`（无任何保底承诺）时仍从根 Cohort 扣除 1 台整机卡数 | `pkg/capacity/capacity.go:279-290` |
| **P6** | **`Workspace` 与 `Namespace*` 双轨写底层对象**：`Workspace` 直接创建 `workspace-isolation` / `workspace-quota`，`NamespaceNetwork` / `Quota` 又创建 `namespace-network` / `namespace-quota` 并靠 `ManagedByWorkspace` 互斥，两套控制器维护相同能力 | `internal/controller/workspace_controller.go:574-640`、`namespacenetwork_controller.go:141-148`、`namespacequota_controller.go:127-134` |

### 1.2 核心架构决策

1. **为什么物理层不区分潮汐池？**
   外部系统控制潮汐节点的日夜 Cordon / Drain / 开关机后，集群内所有可用 GPU 在调度视角下完全同质——“常态集群”与“潮汐集群”的唯一区别在于**队列层是否给租户承诺保底（`ondemand`）还是仅开放机会主义借用（`spot`）**。`ComputeClusterCapacity` 本身仅统计 `Ready && !Spec.Unschedulable` 节点（`pkg/capacity/capacity.go:828-839`），外部 Cordon 节点后根 Cohort `root-gpu-pool` 容量自动归零，无需内置 Cron 状态机或独立 `*-tidal` Flavor。
2. **为什么保留 `Workspace` CRD 做一键开户，而不是移除它放到 `kubectl-ws`？**
   - **安全与 RBAC 硬边界**：Tier 1 平台身份（`workspace-platform-client`，如 `kubeport`）没有 `namespaces` 写权限（`workspace-platform-roles.yaml:80-87`），且 `namespace-label-guard` VAP 严禁非 Manager SA / 非 `cluster-admin` 修改 Namespace 上的 `workspace.scclabs.dev/*` 标签（`namespace-label-guard.yaml:31-55`）。若移入 `kubectl-ws`，要么仅 `cluster-admin` 能开户（阻断上层平台 API 自动化），要么放开权限击穿防提权边界。
   - **持续收敛 vs 静态快照**：平台 ConfigMap 热更新（PSA、内网封禁 CIDR、观测地址）、`workspace-managers` 平台运维账号动态增删同步、`default` SA 禁挂 Token、`workspace-jfs-mask` 自愈、Harbor Robot 轮换均依赖控制器持续 Reconcile（`workspace_controller.go:427-572`），一次性 CLI 无法自愈。
   - **原子冻结与级联回收**：`Workspace` Finalizer 保障了子资源、`workspace-accounts` 租户 SA、Harbor 项目的有序清理（`workspace_controller.go:653-692`）；仅删 Namespace 无法自动回收集群级 `Namespace*` CR 与外部身份。
   - **GitOps 与多端一致**：ArgoCD / Terraform / 平台后端只需声明 1 个 `Workspace` 对象并观测单一 `Ready` 状态。
3. **为什么将 `Workspace` 彻底改为组合控制器（Composite Controller）？**
   像 Kubernetes 中 `Deployment → ReplicaSet` 一样，让 `Workspace` 只管 Namespace 底座并声明式下发 `NamespaceNetwork` / `NamespaceQuota` / `NamespaceQueue`：既保留了一键开户体验，又让每项底层能力在全集群**只有唯一控制器实现**（例如 `CohortProjectionReconciler` 只需监听 `NamespaceQueue` 单一真源，无需同时聚合 `Workspace` 与 `NamespaceQueue`）。

---

## 2. 资源池（`ResourcePool`）极简化设计

### 2.1 CRD 与代码删减

精简后的 `ResourcePoolSpec` 仅保留纯物理硬件归组与热备属性：

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: ResourcePool
metadata:
  name: h800-rdma
spec:
  displayName: H800 RDMA Pool
  gpuModel: h800
  rdma: true
  nodeSelector:
    workspace.scclabs.dev/gpu-model: h800
    workspace.scclabs.dev/rdma: "true"
  taints: []                        # 可选自定义池污点，同步至成员节点与对应 Flavor
  hotSpareNodes: 1                  # 可选 N+1 热备节点数；未设时继承平台 defaultHotSpareNodes
```

移除清单：
- **CRD 字段**：删除 `spec.provisioning`、`spec.tidal`、`spec.iaasSpot` 及关联 CEL 判别规则；删除 `status.availabilityState`、`status.drainingWorkloads`、`status.nextTransitionAt` 及 `TidalWindowOpen` / `PoolDrained` 条件。
- **控制器与包**：删除 `pkg/resourcepool/tidal.go`、`pkg/resourcepool/cron.go`；删除 `ResourcePoolReconciler` 中的潮汐 Cordon、`tidal-draining` 污点注入与 `VolumeAttachment` 统计（保留 `workspace.scclabs.dev/node-warming` 预热污点识别，供外部系统归队预热期间暂缓计入容量）；删除 `NodeHardwareProbeReconciler` 中的 `workspace.scclabs.dev/provisioning` 节点标签打标逻辑。
- **Manager RBAC 瘦身**：移除仅潮汐排空检查使用的 `storage.k8s.io/volumeattachments` `get/list/watch` 权限（`internal/controller/resourcepool_controller.go:77`）。

### 2.2 单一硬件族 `ResourceFlavor` 与 N+1 热备优化

1. **Flavor 命名直接对齐硬件族**：
   - `naming.FlavorName` 简化为直接返回 `naming.HardwareFamilyKey(gpuModel, rdma)`（例如 `h800-rdma`、`5090`、`cpu`），不再拼接 `-ondemand` / `-tidal` / `-iaas-spot`。
   - `ondemand` 队列与 `spot` 队列引用同一组硬件族 `ResourceFlavor`，彻底删除 `Spot` 瀑布流 `flavorFungibility` 与 `admissionChecksStrategy`。
2. **无保底时不空扣热备**：
   - 在 `resolveHotSpareNodes`（`pkg/capacity/capacity.go:818-826`）中：若某硬件族全集群 `reservedGPUs == 0`（没有任何租户声明 `guaranteedGPUs > 0`）且 `ResourcePool.spec.hotSpareNodes` 未显式设置，则热备节点数按 `0` 计算。纯潮汐/纯 Spot 集群即使不改 `defaultHotSpareNodes` 也不会白白损失 1 台整机容量。

---

## 3. 队列配额收敛与潮汐默认 `spot` 设计

### 3.1 扁平化双通道队列模型（`ondemand` + `spot`，移除 `subQueues`）

1. **砍掉 `subQueues`，聚焦标准双队列**：
   - 移除 `WorkspaceSubQueue`（`subQueues[]`）动态子队列设计，每个开启队列的 Namespace 仅按需投影标准 **`ondemand`**（保底高优）与 **`spot`**（机会主义低优可抢占）两个队列，消除动态子队列增删清理与命名冲突 CEL 规则。
   - 新增 `ondemandEnabled: *bool`（未设时继承平台配置 `compute.ondemandEnabled`，平台默认为 `true`，潮汐集群设为 `false`）。
   - 保留 `spot.enabled: *bool`（默认 `true`），移除已废弃的 `spot.allowTidal` 与 `spot.allowIaaSSpot`。
   - CEL 保证 `ondemand` 与 `spot` 至少启用一个队列。
2. **修复 `ondemand` 未声明硬件族的无限借用漏洞**：
   - 修改 `buildOnDemandFlavors`（`pkg/capacity/capacity.go:709-738`）：对于未在 `guarantees` 中显式声明的 GPU 硬件族（`cpu` 除外），默认设置 **`BorrowLimitPtr = ptr(int32(0))`**（即 `borrowingLimit: 0`）。
   - **明确语义**：租户若要使用某型号 GPU 的 `ondemand` 队列，管理员必须在 `guarantees` 中声明该硬件族条目（哪怕 `guaranteedGPUs: 0`，此时显式通过 `borrowLimitGPUs` 控制按需借用额度）；未声明的 GPU 型号一律只能走低优可抢占的 `spot` 队列。

### 3.2 平台级 `defaultQueue` 与自动推导

在 `workspace-platform` ConfigMap（`pkg/platform/config.go`）新增 `compute` 配置段：

```yaml
compute:
  ondemandEnabled: false            # 默认 true；潮汐集群设为 false，全集群默认只开 spot 队列
  defaultQueue: spot                # 默认 ondemand；ondemandEnabled=false 时自动默认为 spot
```

有效默认队列优先级（`effectiveDefaultQueue`）：
1. CR 显式指定的 `defaultQueue`（且该队列处于启用状态）；
2. 平台配置 `compute.defaultQueue`（且该队列处于启用状态）；
3. 若 `ondemand` 启用则为 `ondemand`，否则自动回退为 `spot`。

### 3.3 收敛 4 档 `PriorityClass` 与 Webhook 自动补齐

1. **收敛 `PriorityClass` 档位**：
   - 取消潮汐池后，新文档与自动注入统一收敛为 **4 档**：`kp-infer-high (10000)`、`kp-devbox (5000)`、`kp-train (1000)`、`kp-spot-opportunistic (-1000)`（历史 `kp-tidal-batch (-500)` 仅保留在准入白名单防断存量负载，不再推荐使用）。
2. **Webhook 按目标队列自动对齐标签与默认优先级**（用户 YAML 可完全省略 `priorityClassName`）：
   - **目标队列为 `spot`**：
     - 自动注入 Pod 标签 `workspace.scclabs.dev/queue-class: Spot`，确保 `IsReclaimableSpotPod`（`pkg/resourcepool/resourcepool.go:176-191`）100% 准确识别可回收 Spot 负载；
     - 未指定 `priorityClassName` 时自动注入 `kp-spot-opportunistic (-1000)`；非授信调用者若显式填入高于 `-100` 的高优类（如 `kp-train`），直接拒绝并提示切换队列或改用低优类，防止逃逸 `maxPriorityThreshold: -100` 抢占。
   - **目标队列为 `ondemand`**：
     - 未指定 `priorityClassName` 时自动注入默认 `kp-train (1000)`。

---

## 4. `NamespaceQueue` 模块化设计与 Webhook“零 CRD 查询”

### 4.1 CRD 定义

- **作用域与命名**：`Cluster` 级，简称 `nsqueue`；`metadata.name` 必须等于目标 Namespace 名称（1:1 绑定）。
- **权限**：加入 `ClusterRole/workspace-platform-client`（集群管理员与 Tier 1 可读写）；租户无需读集群级 `NamespaceQueue`，直接在本 Namespace 内 `kubectl -n <ns> get localqueue` 即可查看可用队列与配额水位。

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: NamespaceQueue
metadata:
  name: team-alpha
spec:
  suspend: false                    # true 时本 NS 所有 ClusterQueue 设 stopPolicy: Hold
  resourcePools: []                 # 物理 ResourcePool 白名单，空表示不限
  defaultQueue: ""                  # ondemand | spot；空则继承平台 compute.defaultQueue
  defaultInstanceType: ""           # 可选兜底 InstanceType（投影至 NS 注解供 Webhook 读取）
  ondemandEnabled: false            # 空则继承平台 compute.ondemandEnabled
  guarantees:                       # 按 (gpuModel, rdma) 声明保底、借用上限、出借上限
    - gpuModel: h800
      rdma: true
      guaranteedGPUs: 8
      borrowLimitGPUs: 8
  spot:
    enabled: true
    borrowLimitByFamily:
      h800-rdma: 16
status:
  observedGeneration: 1
  localQueue: spot
  clusterQueue: team-alpha-spot
  queues:
    - name: spot
      queueClass: Spot
      clusterQueue: team-alpha-spot
      state: Open
  allocatedGPUs: {}
  conditions:
    - type: Ready
      status: "True"
      reason: Applied
```

> **潮汐集群极简开户示例**：平台 ConfigMap 设 `compute.ondemandEnabled: false` 后，给已有 `team-alpha` 开通潮汐算力仅需声明空 `spec: {}` 的 `NamespaceQueue/team-alpha`。

### 4.2 单一队列控制器与三项解耦设计

1. **`ClusterQueue.spec.namespaceSelector` 改用标准 K8s 标签**：
   - `pkg/kf/kueue.go:282-284` 由匹配 `workspace.scclabs.dev/name` 改为匹配 Kubernetes 内置标签 **`kubernetes.io/metadata.name: <ns>`**，对全托管 `Workspace` NS 与独立 NS 统一生效。
2. **`allocatedGPUs` 直接读取 Kueue 状态（免全量 Pod 扫描）**：
   - Flavor 与硬件族 1:1 对齐后，`NamespaceQueueReconciler` 在 Kueue 启用时直接从 `ClusterQueue.status.flavorsUsage` 提取按需 GPU 占用，不再每次 Reconcile 全量 List 命名空间内 Pod 做启发式猜测（`workspace_queues.go:256-323`）。
3. **Webhook“零 CRD 查询”——下沉至受保护的 `Namespace` 元数据**：
   - `NamespaceQueueReconciler`（以及 `WorkspaceReconciler`）在收敛时，将计算后的有效 `workspace.scclabs.dev/default-queue`、`workspace.scclabs.dev/kueue-managed: "true"` 与可选注解 `workspace.scclabs.dev/default-instance-type` 同步写到目标 `Namespace` 上（删除 `NamespaceQueue` 时通过 Finalizer 摘除；所有 `workspace.scclabs.dev/*` 标签均受 `namespace-label-guard` 保护防篡改）。
   - `PodMutator` 与 `WorkloadMutator` **只需读取一次已缓存的 `Namespace` 对象**即可拿到 `instance-type-policy`、`default-queue`、`default-instance-type`，彻底解耦对 `Workspace` 和 `NamespaceQueue` CRD 的查询依赖（`internal/webhook/pod_webhook.go:1058-1075`）；`cmd/main.go:176` 同步放宽为启用 `workspace` 或 `queue` 任一控制器均可开启 Webhook。

---

## 5. `Workspace` 演进为纯组合控制器（Composite Controller）执行方案

### 5.1 组合职责切分

演进后，`WorkspaceReconciler` 移除所有直接操作 `NetworkPolicy`、`CiliumNetworkPolicy`、`ResourceQuota`、`ClusterQueue`、`LocalQueue` 的代码与 RBAC，仅负责 **3 件事**：

1. **Namespace 基线与身份底座**：
   - 创建或纳管（`adoptExistingNamespace`）目标 `Namespace`，写入安全基线标签（`workspace.scclabs.dev/name`、`security-policy=enforce`、`webhook-mutate=true`、`instance-type-policy`、非纳管 NS 的 PSA 标签）与 `trash-retention` 注解；
   - 维护 `default` SA（`automountServiceAccountToken: false`）、`workspace-jfs-mask` 不可变 ConfigMap、`RoleBinding/workspace-platform-managers`；
   - 维护 Harbor 私有项目、双槽位拉取凭据与伴生 `<ns>-build` 推送凭据（保留管理员级 `project` / `allowAdopt` / `storageQuota` / `oidcAdminGroup` 能力），以及 `status.observability`。
2. **声明式组合下发 3 个同名子 CR（SSA + Controller `OwnerReference`）**：
   - **`NamespaceNetwork/<ns>`**：映射 `ws.Spec.Network`；
   - **`NamespaceQuota/<ns>`**：映射 `ws.Spec.Suspend`、`ws.Spec.StoragePools`、`ws.Spec.Quota`；
   - **`NamespaceQueue/<ns>`**：映射 `ws.Spec.Suspend`、`ws.Spec.ResourcePools`、`ws.Spec.Compute`。
   - 三个子 CR 统一携带指向 `Workspace` 的 `controller: true` `OwnerReference` 与标签 `workspace.scclabs.dev/name: <ws.Name>`。
3. **状态镜像与聚合**：
   - `WorkspaceReconciler` 通过 `Owns(&v1.NamespaceNetwork{})`、`Owns(&v1.NamespaceQuota{})`、`Owns(&v1.NamespaceQueue{})` 监听子 CR 状态变化；
   - 将子 CR 的 `Ready` Condition 分别映射为 `Workspace.status.conditions` 中的 `NetworkIsolationReady`、`QuotaReady`、`QueuesProjected`，并将 `NamespaceQueue.status.{localQueue, clusterQueue, queues, allocatedGPUs}` 直接同步至 `Workspace.status`，对上层调用方保持 **100% 状态兼容**。
4. **`CohortProjectionReconciler` 单一真源**：
   - 因为所有 `Workspace` 的算力保底都已下沉投影为同名 `NamespaceQueue`，`CohortProjectionReconciler` **只需 Watch 并汇总 `NamespaceQueueList`** 即可计算全集群 `root-gpu-pool` 余量，无需再读 `WorkspaceList`。

### 5.2 所有权握手（替换旧 `ManagedByWorkspace` 一刀切互斥）

修改 `NamespaceNetwork`、`NamespaceQuota`、`NamespaceQueue` 三个子控制器的归属判定函数 `checkWorkspaceOwnership(curNS, childCR)`：
- 若目标 Namespace **不带** `workspace.scclabs.dev/name` 标签 → 独立模式，正常调谐；
- 若目标 Namespace 带 `workspace.scclabs.dev/name: <wsName>`：
  - **且 `metav1.GetControllerOf(childCR)` 指向 `Workspace/<wsName>`** → **组合托管模式，正常放行调谐**；
  - **否则**（例如未关联 OwnerRef 的手工孤儿 CR，或属于其他同名冲突对象）→ 清理子对象并置 `Ready=False (ManagedByWorkspace)`（而当 `Workspace` 启用 `adoptExistingNamespace: true` 纳管已有 NS 时，`WorkspaceReconciler` 通过 SSA `ForceOwnership` 自动为已存在的同名子 CR 补挂 `OwnerReference` 平滑收编）。

### 5.3 三项细微语义对齐（确保与原 `Workspace` 100% 等价）

在合并到底层单一控制器时，对齐 `0.21.0` 中 `Workspace` 与独立 `Namespace*` 的 3 处细微差异：

1. **平台默认对象计数配额 `cfg.DefaultQuota`**（`internal/controller/quota_shared.go:36-43`）：
   - `NamespaceQuotaSpec` 新增可选布尔字段 `applyPlatformDefaults: bool`（默认 `false`）。
   - 存量 NS 独立创建 `NamespaceQuota` 时保持 `false`（不意外注入 `count/secrets`、`count/services` 等平台默认上限）；非 `adopted` 的 `Workspace` 投影 `NamespaceQuota` 时设为 `true`，完整保留 `#46` 安全加固语义。
2. **`Dedicated` 专属网关模式与入口策略**（`api/v1alpha1/namespacenetwork_types.go:26`、`network_shared.go:155-170`）：
   - 放宽 `NamespaceNetworkSpec` 的 CEL 校验，允许 `gatewayAccessMode: Dedicated`：当目标 NS 带 `workspace.scclabs.dev/name=<wsName>` 时匹配网关 Pod 标签 `gateway.scclabs.dev/workspace: <wsName>`，独立 NS 时匹配 `gateway.scclabs.dev/namespace: <ns>`；
   - 当 `NamespaceNetwork` 由 `Workspace` 控制器持有时，`tightenOnly` 按 `false` 处理，保持与原 `Workspace` 完全一致的 `NetworkPolicy` 渲染结果。
3. **控制器模块开关联动与 RBAC 裁剪**（`internal/controller/controllers.go`、`charts/workspace/`）：
   - `--controllers` 与 Helm `values.yaml` 新增 `queue` 模块（默认 `true`）；
   - 当 `controllers.workspace=true` 时，自动激活 `network`、`quota` 及（`kueue.enabled` 时的）`queue` 控制器；
   - `WorkspaceReconciler` 自身的 kubebuilder RBAC 与 Informer 缓存移除 `NetworkPolicy`、`CiliumNetworkPolicy`、`ResourceQuota`、`ClusterQueue`、`LocalQueue` 与 `Pod` List，职责彻底收敛。

### 5.4 存量集群零空窗升级与清理路径

1. **升级零撤防空窗（先立后破）**：
   - 旧版 `0.21.x` 的 `Workspace` 创建的对象名为 `NetworkPolicy/workspace-isolation`、`CiliumNetworkPolicy/workspace-cilium-isolation`、`ResourceQuota/workspace-quota`；而子 CR 创建的对象名为 `namespace-network`、`namespace-network-egress`、`namespace-quota`。
   - 升级到 `0.22.0` 后，`WorkspaceReconciler` **第一步先下发 `NamespaceNetwork/<ns>` 与 `NamespaceQuota/<ns>`**；**仅当观测到对应子 CR 达到 `Ready=True`（新策略已在集群内生效）后**，才幂等删除旧名的 `workspace-isolation`、`workspace-cilium-isolation`、`workspace-quota`。过渡瞬间新旧 `NetworkPolicy` / `ResourceQuota` 在 K8s 中叠加取交集，**全程零安全空窗**。
   - Kueue 队列名（`<ns>-ondemand`、`<ns>-spot` 与 `LocalQueue` `ondemand`、`spot`）保持完全不变，由 `NamespaceQueueReconciler` 通过 SSA 直接原位接管并切换 `ownerReferences`，运行中和排队中的任务零中断。
2. **删除与 `Retain` / `Adopted` 回收顺序**：
   - 删除 `Workspace` 时，其 `finalize()` 先显式删除归属自身的 `NamespaceQueue/<ns>`、`NamespaceQuota/<ns>`、`NamespaceNetwork/<ns>` 并等待三者 Finalizer 清空各自的队列、配额与网络策略，再清理 Harbor、外部租户 SA，最后按 `deletionPolicy`（及 `adopted` 标记）决定删除或保留 `Namespace`。这样无论 `Delete`、`Retain` 还是 `adopted`，都不会在集群级残留孤儿子 CR。

---

## 6. 工作分解与代码修改清单

遵守 `AGENTS.md` 红线：不手改生成物，修改 `api/v1alpha1/*_types.go` 或 RBAC 注解后执行 `make manifests generate` 并同步 `charts/workspace/templates/crd/`，不使用 `sort` 包，日志遵循 `logcheck`。

| PR | 内容 | 主要涉及文件 |
| --- | --- | --- |
| **PR1 资源池极简化与单层 Flavor** | 移除 `provisioning`/`tidal`/`iaasSpot` 与 `tidal.go`/`cron.go`；移除 `volumeattachments` RBAC；Flavor 名直接对齐硬件族 `<family>`；无保底不空扣 N+1 热备；升级清理旧 `*-{ondemand,tidal,iaas-spot}` 残留 Flavor | `api/v1alpha1/resourcepool_types.go`、`pkg/resourcepool/`、`pkg/naming/naming.go`、`pkg/capacity/capacity.go`、`internal/controller/{resourcepool,hardware_probe,cohort}_controller.go`、`charts/workspace/` |
| **PR2 队列收口、潮汐默认 `spot` 与优先级对齐** | 移除 `subQueues`；新增 `ondemandEnabled` 与平台 `compute.{ondemandEnabled,defaultQueue}`；`ondemand` 未声明 GPU 族默认 `borrowingLimit=0`；Webhook 自动补 `queue-class: Spot` 与 4 档默认 `PriorityClass` | `api/v1alpha1/workspace_types.go`、`pkg/platform/config.go`、`pkg/capacity/capacity.go`、`internal/webhook/{pod,workload}_webhook.go` |
| **PR3 `NamespaceQueue` 控制器与 Webhook 零 CRD 查询** | 新增 `NamespaceQueue` CRD 与控制器；`ClusterQueue` 改用 `kubernetes.io/metadata.name`；`allocatedGPUs` 直读 `ClusterQueue` 状态；NS 标签投影解耦 Webhook；Chart 新增 `controllers.queue` 与 RBAC | `api/v1alpha1/namespacequeue_types.go`、`internal/controller/{namespacequeue,controllers}.go`、`pkg/kf/kueue.go`、`internal/webhook/`、`cmd/main.go`、`charts/workspace/` |
| **PR4 `Workspace` 纯组合控制器演进与文档收口** | `NamespaceQuota.applyPlatformDefaults` 与 `NamespaceNetwork` 支持 `Dedicated` 网关；更新子控制器所有权握手；`WorkspaceReconciler` 改为下发 `nsnet`/`nsquota`/`nsqueue` + 先立后破清理旧策略 + 状态聚合；`CohortProjection` 切换至 `NamespaceQueue` 单一真源；更新 `README.md` | `api/v1alpha1/namespace{quota,network}_types.go`、`internal/controller/{workspace,namespacenetwork,namespacequota,namespacequeue,cohort}_controller.go`、`README.md` |

依赖关系：PR1 → PR2 → PR3 → PR4 顺序推进，每个 PR 独立保持 `make manifests generate fmt vet && make lint && make test && make helm-lint` 全绿。

---

## 7. 验收标准

| 编号 | 场景 | 预期结果 |
| --- | --- | --- |
| **AC-1** | 单层硬件族 Flavor 与外部上下线 | 节点上线后仅生成 `<family>` 命名的 `ResourceFlavor`（如 `h800-rdma`、`cpu`）；外部执行 `kubectl cordon <node>` 后根 Cohort `root-gpu-pool` 对应配额自动扣减，`uncordon` 后自动恢复 |
| **AC-2** | `ondemand` 配额防绕过 | `guarantees` 为空或未包含 `h800-rdma` 时，`ondemand` `ClusterQueue` 中 `h800-rdma` 的 `borrowingLimit` 为 `0`；提交 GPU 任务到 `ondemand` 无法借用集群卡 |
| **AC-3** | 潮汐集群纯 `spot` 开箱即用 | 平台配置 `compute.ondemandEnabled: false`、`compute.defaultQueue: spot` 后，新建 `Workspace` 或空 `NamespaceQueue/<ns>` 仅生成 `spot` 队列，无保底时热备扣减为 `0` |
| **AC-4** | 缺省 `spot` 注入与优先级免填 | 租户提交不带 `queue-name` 和 `priorityClassName` 的 `Job` / `PyTorchJob` / `DevBox` / `Pod`，自动注入 `kueue.x-k8s.io/queue-name: spot`、`workspace.scclabs.dev/queue-class: Spot` 与 `priorityClassName: kp-spot-opportunistic` |
| **AC-5** | 独立 `NamespaceQueue` 与零 CRD 查询 Webhook | 存量 NS 创建 `NamespaceQueue` 后自动打上 `kueue-managed` 与 `default-queue` 标签，队列与 Webhook 正常生效，不改 `default` SA 与 PSA；删除 `NamespaceQueue` 后队列与 NS 标签清理干净 |
| **AC-6** | 模块化最小裁剪 | 仅开启 `controllers.resourcePool=true` + `controllers.queue=true`（关闭 `controllers.workspace=false`）时，Manager 与 Webhook 正常启动并完成 `NamespaceQueue` 调度闭环 |
| **AC-7** | 组合式 `Workspace` 闭环与状态等价 | 创建 `Workspace` 自动生成带 `OwnerReference` 的 `NamespaceNetwork` / `NamespaceQuota` / `NamespaceQueue`，`Workspace.status` 准确汇总三者状态；删除 `Workspace`（含 `Delete`、`Retain`、`adoptExistingNamespace` 三种模式）均干净回收全部子 CR 无残留 |
| **AC-8** | 存量 `Workspace` 先立后破无缝升级 | 从 `0.21.x` 升级至 `0.22.0` 过程中，新 `namespace-network` / `namespace-quota` 就绪后旧 `workspace-isolation` / `workspace-quota` 自动删除，期间网络隔离与配额无空窗，已有 Kueue 队列与运行中负载零中断 |
