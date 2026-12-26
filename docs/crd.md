# CRD 参考（`workspace.scclabs.dev/v1alpha1`）

| CRD | 简称 | 作用域 | 是否有控制器 | 说明 |
| --- | --- | --- | --- | --- |
| `InstanceType` | `it` | Cluster | 无（静态目录，CEL 准入校验） | 可选算力切片：CPU、内存、多厂商 GPU / 受控 MIG、RDMA（受限 CNI 注解白名单）、nodeSelector、容忍度（Tier 0 可写） |
| `ResourcePool` | `rp` | Cluster | 有 | 物理硬件池归组、污点权属、N+1 热备、Kueue TAS 拓扑声明、动态容量与 `freeGPUBuckets`/有界 `nodeSlots` 统计（Tier 0 可写） |
| `Workspace` | `ws` | Cluster | 有 | 唯一租户治理边界：Namespace（`spec.namespace` 不可变，支持 `adoptExistingNamespace`、`namespaceMetadata`、`expiresAt`）+ 按需进程内投影 `network` / `quota` / `compute`（`reserved`/`ondemand`/`spot` 三层队列） / `storagePools` 白名单 + 可选异步 Harbor 镜像仓 `registry` + 共享资源同步 + 托管 RoleBinding 过期清理与无损冻结/恢复 |
| `WorkspaceTemplate` | `wst` | Cluster | 无（Tier 0 模板目录，CEL 准入校验） | Tier 0 预置模板：`spec.defaults.{network,quota,compute,registry,storagePools,resourcePools,agentAccess,deletionProtection,lifecycle}`，在 `Workspace` 创建期一次性物化至 `Workspace.spec`（Tier 1 只读） |

---

## InstanceType

集群级静态目录对象，无控制器、无 `status`；仅 Tier 0 集群管理员可写（Tier 1 `workspace-platform-client` 为只读 `get`/`list`/`watch`）。规格由 CEL 规则在准入时校验：

- `cpu`/`memory` 必须大于 0；
- `gpuModel` 与 `gpu > 0` 必须成对出现（`gpu > 0` 时必填 `gpuModel`，填写 `gpuModel` 时必须 `gpu > 0`）；
- **多厂商 GPU 与 RDMA 资源校验**：`gpuModel` 可为型号短名（如 `h800`）或含 `/` 的多厂商/受控 MIG 扩展资源名（如 `amd.com/gpu`、`huawei.com/Ascend910`、`nvidia.com/mig-1g.5gb`）；`rdma.resources` 必须至少包含一个正的扩展资源，且 CEL 与平台校验禁止覆盖 `cpu`/`memory`/`ephemeral-storage` 或任何加速卡资源名；
- **RDMA 模式与注解**：`rdma.mode` 默认为 `IB`（若 `rdma.annotations` 非空则自动切换为 `Multus`）；当使用 `mode: Multus` 时 `rdma.annotations` 必填且必须遵守平台允许的 CNI/IPAM 注解前缀与静态 IP 禁用清单。`rdma.resources` 同时禁止 `hugepages-*` 与非内置 `*/gpu`。

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: InstanceType
metadata:
  name: h800-rdma-4gpu
spec:
  displayName: "4×H800 RDMA (56C / 480Gi)"
  cpu: "56"
  memory: 480Gi
  gpu: 4
  gpuModel: h800                   # 多厂商或受控 MIG 可直接写扩展资源名，如 amd.com/gpu、nvidia.com/mig-1g.5gb
  ephemeralStorage: 1Ti
  rdma:
    mode: Multus                   # IB（默认）| Multus
    resources:
      rdma/hca: "1"
    annotations:
      k8s.v1.cni.cncf.io/networks: kube-system/roce-net
  nodeSelector:
    workspace.scclabs.dev/gpu-model: h800
    workspace.scclabs.dev/rdma: "true"
  tolerations:
    - key: nvidia.com/gpu
      operator: Exists
      effect: NoSchedule
```

**自动生成规则**：`NodeHardwareProbeReconciler` 发现计算节点后按 `cpu`/`memory` 扣除 `instanceTypes.reserved` 确定性切片：

- GPU 节点：`gpu-<slug>-<n>x`，`n` 取 1、2、4…直到整机卡数；同组异构节点按保守最小可调度值聚合确保确定性；**RDMA 只挂在满卡规格上**，避免子切片独占整机 RDMA 设备；
- **受控 MIG 规格**：由集群管理员手工声明 `spec.gpuModel: nvidia.com/mig-<profile>` 的 `InstanceType`，并在平台配置开启 `gpu.allowMIGInstanceTypes: true` 与 Webhook 后生效；
- 纯 CPU 节点：`cpu-<c>c<mem>g`，CPU 取 2/4/8/16/32/64 与整机可用值。

---

## ResourcePool

集群级对象，表示一组物理节点的硬件供给池（节点上下线/排空由外部系统控制；仅 Tier 0 集群管理员可写，Tier 1 为只读）。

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
  hotSpareNodes: 1                # 可选（0..10000）；有保底承诺时默认继承 compute.defaultHotSpareNodes (1)，无保底时自动为 0
  # topologyName: custom-topo     # 可选；引用已有外部 Kueue Topology，或覆盖 topologyLevels 投影出的 Topology 名称
  topologyLevels:                 # 可选；按从粗到细排列的节点拓扑标签键（最多 8 项），投影 Kueue Topology 用于 TAS
    - nvidia.com/superpod-su
    - kubernetes.io/hostname
  taints:                         # 可选；由控制器以乐观锁施加到成员节点并按专有池风味同步至 Kueue ResourceFlavor
    - key: workspace.scclabs.dev/pool
      value: h800-rdma
      effect: NoSchedule          # NoSchedule（默认）| PreferNoSchedule | NoExecute
  healthCheck:                    # 可选；识别硬件降级节点并从可售容量中剔除
    unhealthyNodeConditions:
      - type: GpuXidError
        status: "True"
        # reason: XidFatal        # 可选；精确匹配 NodeCondition.Reason
    unhealthyNodeLabels:
      node.kubernetes.io/hardware-unhealthy: "true"
    autoTaintUnhealthy: false     # true 时自动打上 workspace.scclabs.dev/hardware-unhealthy:NoSchedule 污点
```

`status` 字段：

| 字段 | 含义 |
| --- | --- |
| `status.phase` | `Pending` / `Running` / `Degraded` |
| `status.totalGPU` / `allocatedGPU` / `freeGPU` | 池内总卡、已分配卡、未请求卡 |
| `status.healthyNodes` / `totalNodes` | Ready 节点数与匹配节点数 |
| `status.unhealthyNodes` / `unhealthyNodeNames` | 被 `healthCheck` 判定为硬件不健康的节点数与节点名列表 |
| `status.schedulableNodes` / `schedulableGPU` | 排除 Cordon、不健康节点与 `workspace.scclabs.dev/node-warming` 预热污点后的动态可用容量 |
| `status.hotSpareGPU` | 预留的 N+1 热备卡数 |
| `status.reclaimableSpotGPU` | 被低优 `spot` Pod 占用、可随时回收的卡数 |
| `status.freeGPUBuckets` | 按节点空闲 GPU 档位（如 1/2/4/8 卡）聚合的离散可启动槽位分布统计 |
| `status.nodeSlots[]` / `status.nodeSlotsTruncated` | 逐节点的空闲资源明细与截断保护标记 |

---

## Workspace

唯一租户治理边界。名称必须是 DNS label 且不超过 40 字符。

- **`spec.namespace` 不可变**：创建时可选指定目标 Namespace（默认 `<namespacePrefix><name>`），创建后固化并由 CEL 强制不可变。
- **`spec.adoptExistingNamespace` 不可变**：设为 `true` 时非侵入式纳管存量 Namespace（保留既有 `default` SA 与 Namespace 自身已声明的 PSA 级别，删除 `Workspace` 时不删除 Namespace；仅集群管理员可设置）。纳管不降低准入层：未显式声明 `spec.enforceSecurityPolicy` 时同样投影 `security-policy=enforce` 与 `webhook-mutate=true`；PSA 三层只补齐未声明的键（平台 `podSecurity` 默认 `baseline`），Namespace 自身已声明的键不改写，故纳管后 `enforce` 必然存在。
- **按需模块化投影**：`spec.quota`、`spec.compute` 为 `nil` 时不投影对应资源（从非空改为 `nil` 时自动清理对应托管资源）。
  - **`spec.network` 缺省即平台默认隔离**：整个 `spec.network` 缺省时按空 `network{}` 处理——仍生成 NetworkPolicy/CiliumNetworkPolicy、打上 `network-isolated` 标签，并封禁平台 `network.defaultEgressDenyCIDRs`（含云主机 IMDS `169.254.169.254/32`、`fd00:ec2::254/128` 等）。**清空 `spec.network` 不会关闭隔离**，要关闭必须显式写 `isolateCrossWorkspace: false`（或 `egressMode: DenyAll` 等策略）——且该字段是平台管理员的单向棘轮：`adopt-scope-policy` VAP 拒绝非集群管理员把已有 Workspace 的隔离态改为非隔离态（`true`/缺省 → `false`，含缺省 `spec.network` → 显式 `false`）；创建时仍可选择退出（可见于 `network-isolated` 标签与 `kubectl-ws audit`）。
  - 仅当平台配置显式设置 `network.omitSpecPolicy: disabled`（遗留行为，不推荐）时，才退回“`spec.network` 缺省 → 不投影任何网络资源”。该开关对集群内所有 Workspace 生效，且会一并移除云主机 IMDS 封禁。

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: Workspace
metadata:
  name: team-llm
spec:
  displayName: "LLM 研发团队"
  # namespace: custom-ns            # 不可变（CEL 强制）；默认 <namespacePrefix><name>
  # adoptExistingNamespace: false   # 不可变；true 时无损纳管已有非保留 Namespace（仅集群管理员可设置）
  suspend: false                    # true：ResourceQuota (pods=0) + 共享弹性队列就地更新 LocalQueue.spec.stopPolicy（专属队列更新 ClusterQueue.spec.stopPolicy）
  suspendPolicy: Hold               # Hold（默认，仅拦截新任务）| HoldAndDrain（同时驱逐运行中工作负载）
  # expiresAt: "2027-01-01T00:00:00Z" # 可选到期时间；到期后自动暂停并置 Condition Expired=True
  namespaceMetadata:                # 可选；向托管 Namespace 合并自定义标签/注解（各最多 32 项，CEL 禁止保留前缀）
    labels:
      cost-center: ai-platform
    annotations:
      owner: llm-team

  resourcePools: []                 # 空表示允许所有共享（无自定义污点）池；非空时队列仅包含所列池（含带污点隔离池，最多 64 项）
  storagePools: [shared-vast-cs]    # 空表示不限；非空时其余 StorageClass 的 PVC 配额置 0（最多 64 项，新增 StorageClass 自动刷新）

  compute:
    defaultQueue: ondemand          # 可选默认注入队列：reserved | ondemand | spot（省略时按 reserved -> ondemand -> spot 自动回退；自动注入需启用 webhook.enabled=true）
    # defaultInstanceType: ""       # 可选兜底规格；由 Webhook 直接从本地缓存中的物化 Workspace 读取
    # allowedPriorityClasses: []    # 可选；限定租户可选 Pod PriorityClass 子集（ws-serving/ws-interactive/ws-batch/ws-spot），空表示允许全部 4 档
    instanceTypePolicy: Strict      # Strict（默认）| Optional（显式退出，允许原生负载）
    cohort: dept-llm                # 可选；挂入部门中间 Kueue Cohort（父级为 root-gpu-pool）
    fairSharingWeight: 2            # 可选（1..10000）；Kueue Cohort 内 Workspace 级 Fair Sharing 权重
    maxExecutionTime: 72h           # 可选（≥1s）；未单设队列上限时的兜底默认与上限最大执行时长
    defaultJobTTLSecondsAfterFinished: 86400  # 可选（60..2592000）；托管 Job 的 TTL 清理秒数
    reserved:                       # 预付费保底队列（borrowingLimit=0 绝不超支）
      # enabled: true               # 省略时 quotas 非空则默认 true
      queueingStrategy: BestEffortFIFO # 可选：BestEffortFIFO（默认）| StrictFIFO
      maxExecutionTime: 168h
      quotas:                       # 归一化 (gpuModel, rdma) 必须唯一
        - gpuModel: h800
          rdma: true
          gpus: 8                   # NominalQuota，随时可夺回
          # lendingLimitGPUs: 0     # 省略=全额出借，0=独占
    ondemand:                       # 后付费全价弹性队列（nominalQuota=0）
      enabled: true                 # 潮汐纯 Spot 集群可设为 false
      queueingStrategy: BestEffortFIFO # 可选：BestEffortFIFO（默认）| StrictFIFO
      fairSharingWeight: 2          # 可选（1..10000）；覆盖该队列的 Fair Sharing 权重
      maxExecutionTime: 72h
      borrowLimitByFamily:          # Key 为硬件族名（kubectl ws capacity / kubectl get resourceflavors 查看）
        h800-rdma: 16
    spot:                           # 后付费抢占式队列（nominalQuota=0，缺省 ws-spot，平台默认 spotEnabled=false）
      enabled: true
      queueingStrategy: BestEffortFIFO # 可选：BestEffortFIFO（默认）| StrictFIFO
      fairSharingWeight: 1          # 可选（1..10000）；覆盖该队列的 Fair Sharing 权重
      maxExecutionTime: 12h
      borrowLimitByFamily:
        h800-rdma: 32

  quota:                            # 可选；全空且未 suspend/无 storagePools 时省略内部 ResourceQuota
    maxPods: 128
    maxStorage: 4Ti
    # maxCPU: "64"                  # 可选；无 Kueue 或 Optional 模式下在 ResourceQuota 中强制限制 CPU 总量
    # maxMemory: 512Gi              # 可选；无 Kueue 或 Optional 模式下在 ResourceQuota 中强制限制内存总量
    # maxGPUs: 8                    # 可选；无 Kueue 或 Optional 模式下在 ResourceQuota 中强制限制全部配置 gpu.resourceNames 的 GPU 总量
    storageClasses:
      - storageClassName: shared-vast-cs
        storage: 2Ti
        volumes: 10
    limitRange:                     # 可选；向 Namespace 投影 LimitRange/namespace-limits
      defaultRequestCPU: 500m
      defaultRequestMemory: 1Gi
      defaultCPU: "4"
      defaultMemory: 16Gi
      maxCPU: "64"
      maxMemory: 512Gi

  network:
    isolateCrossWorkspace: true     # 字段缺省（nil）时视为 true；整个 spec.network 缺省时同样按 true 处理（除非平台设置 network.omitSpecPolicy=disabled）。已有 Workspace 由 true/缺省改为 false 仅集群管理员可为
    ingressAllowNamespaces: [monitoring] # 系统保留命名空间（如 default/kube-*/workspace-system/workspace-accounts/workspace-managers/kueue-system）禁止填入
    egressAllowNamespaces: [shared-datasets] # 同样禁止填入系统保留命名空间
    egressMode: Allowlist           # AllowAll（默认）| Allowlist | DenyAll
    egressAllowDomains: ["*.huggingface.co", "pypi.org"]
    egressAllowCIDRs: ["198.51.100.0/24", "2001:db8:10::/48"]
    egressDenyCIDRs: []
    allowKubeAPIServer: false       # 可选 *bool；默认继承平台 network.defaultAllowKubeAPIServer（false），DenyAll 模式下禁止为 true
    egressProfiles: [pypi]          # 引用 workspace-platform 中定义的具名出口配置（DenyAll 模式下禁止设置）
    injectProxy: false
    gatewayAccessMode: Shared       # Shared（默认，合并模板后在控制器侧取默认）| Dedicated

  registry:                         # 可选（需 Helm 开启 registry.enabled=true）；由独立异步 WorkspaceRegistryReconciler 编排；启用后禁止置 nil（停用须设 enabled: false）
    enabled: true                   # *bool：支持 WorkspaceTemplate 精确继承与租户显式开关
    # project: ""                   # 可选覆盖 Harbor 项目名（默认 <projectPrefix><namespace>；配好后不可变）
    # allowAdopt: false             # *bool：允许纳管已有 Harbor 项目（仅集群管理员可设为 true）
    storageQuota: 50Gi              # 可选（CEL 要求 > 0）；留空继承平台默认 --harbor-storage-quota-bytes
    autoScan: true                  # 推送镜像自动漏洞扫描
    attachToDefaultSA: true         # 可选（默认 true）：是否将拉取 Secret 绑定到命名空间 default ServiceAccount
    deletionPolicy: Retain          # Retain（默认，仅吊销拉取 Robot）| Delete（删除项目，仅集群管理员可设置）
    # tagRetention:                 # 可选 Harbor 标签保留策略（至少配置 keepLastCount 或 keepDays 之一；清空后自动删除受管规则）
    #   keepLastCount: 20           # 保留每个仓库最近推送的 N 个标签（1..1000）
    #   keepDays: 90                # 保留最近 N 天内推送的标签（1..3650）
    #   excludeTagPattern: "v*"     # 永久保留（always-retain）受保护发布标签匹配模式
    #   schedule: "0 0 2 * * 0"     # Harbor 6 段 cron（秒 分 时 日 月 周）
    # immutableTagPatterns: []      # 可选不可变标签模式（最多 16 条，清空后自动删除受管规则）

  # syncSharedResources: true       # 默认新建 NS=true，纳管 NS=false
  # enforceSecurityPolicy: true     # 默认一律 true（新建/纳管亦然）；false 是棕地 Namespace 的显式退出（仅集群管理员可设为 false），同时不再向纳管 NS 投影平台 PSA 级别（托管 NS 始终投影）

  templateRef:                      # 可选；创建期一次性物化 WorkspaceTemplate 默认值到 Workspace.spec（UPDATE 时不可变）
    name: tier-llm

  lifecycle:                        # 可选；到期生命周期策略
    freezeAccessOnExpiry: true      # 到期后无损冻结托管 Tier 2 RoleBinding，延期后自动恢复
    gracePeriodAfterExpiry: 24h     # 到期后宽限期（≥1h）

  agentAccess:                      # 可选；向租户 Namespace 按需注入内置 Agent ServiceAccount 与每 Pod 网络放通
    mode: Disabled                  # Disabled（默认）| ReadOnly（ws-agent-view -> workspace-view）| Runner（额外提供 ws-agent-runner -> workspace-agent-runner，含防爆破 VAP 与 APF 限流）

  deletionProtection: true          # 可选；防删锁，Tier 1 可开启但不可关闭/移除
  deletionPolicy: Retain            # Retain（默认）| Delete
```

> **已废弃字段说明**：`spec.trashRetention` 已废弃（建议改用 `namespaceMetadata.annotations`，计划于 `v1alpha2` 移除），`v1alpha1` 周期内仍保留解析与透传兼容。

**`Workspace` Condition 类型**：`Ready`、`NamespaceReady`、`QuotaReady`、`NetworkIsolationReady`、`QueuesProjected`、`RegistryReady`、`TemplateResolved`、`Expired`、`RetentionExpired`。

**`Workspace.status.registry` 字段**（控制器只读权威状态）：`phase`（`Ready` / `Pending` / `Conflict` / `Disabled` / `Error`）、`project`、`provisionedProject`、`projectID`、`ociPrefix`、`publicOciPrefix`、`consoleURL`、`pullSecret`、`storageQuotaBytes`、`storageUsedBytes`、`activeRobotID`、`activeRobotName`、`activeRobotSlot`、`activeRobotExpiresAt`、`prevRobotID`、`prevRobotName`、`prevRobotRetireAt`、`policySpecHash`、`lastRotatedNonce`、`message`。手动触发密钥轮换可向 `Workspace` 写入注解 `workspace.scclabs.dev/rotate-registry-at: "<timestamp>"`。

**`Workspace.spec.namespaceMetadata` 校验**：CRD CEL 内置禁止 `workspace.scclabs.dev/*`、`*.workspace.scclabs.dev/*`、`pod-security.kubernetes.io/*`、`kubernetes.io/*`、`*.kubernetes.io/*`、`k8s.io/*`、`*.k8s.io/*`、`kueue.x-k8s.io/*` 等核心保留前缀；控制器同时叠加校验 `workspace-platform` 中可配置的 `security.protectedMetadataPrefixes`（如内部生态预设中的 `gateway.scclabs.dev/`、`imgbuild.scclabs.dev/`、`obs.scclabs.dev/`）。

---

## WorkspaceTemplate

集群级 Tier 0 模板目录（无控制器、无 `status` 子资源；Tier 1 `workspace-platform-client` 只读）。模板本身不创建任何资源，仅作为 `Workspace.spec.templateRef` 创建期一次性物化继承的默认值来源：

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: WorkspaceTemplate
metadata:
  name: tier-llm
spec:
  displayName: "LLM 团队标准模板"
  description: "研发团队默认网络/配额/计算与到期策略"
  defaults:
    network:
      isolateCrossWorkspace: true
      egressMode: Allowlist
      egressAllowDomains: ["*.huggingface.co", "pypi.org"]
    quota:
      maxPods: 128
      maxStorage: 4Ti
      limitRange:
        defaultRequestCPU: 500m
        defaultRequestMemory: 1Gi
    compute:
      defaultQueue: ondemand
      instanceTypePolicy: Strict
      defaultJobTTLSecondsAfterFinished: 86400
      ondemand:
        enabled: true
        queueingStrategy: BestEffortFIFO
      spot:
        enabled: true
        maxExecutionTime: 12h
    storagePools: [shared-vast-cs]
    resourcePools: [h800-rdma, 5090-rdma]
    registry:                       # 可选：为基于模板创建的 Workspace 提供默认 Harbor 镜像仓配置
      enabled: true
      storageQuota: 50Gi
      autoScan: true
    agentAccess:                    # 可选：为基于模板创建的 Workspace 提供默认 Agent 命名空间内访问模式
      mode: ReadOnly
    deletionProtection: true
    lifecycle:
      freezeAccessOnExpiry: true
      gracePeriodAfterExpiry: 24h
```

**物化合并语义**：创建携带 `spec.templateRef` 的 `Workspace` 时，`WorkspaceMutator` 仅将模板 `defaults` 一次性物化合并至 `Workspace.spec`（不写入租户可控注解），随后由 `WorkspaceReconciler`（在无 Webhook 时亦负责兜底合并）在只读子资源 `Workspace.status.appliedTemplate` 中持久化已物化模板名与代际。合并逻辑始终保证不覆盖租户已显式设置的字段、并规避跨字段冲突（如 `DenyAll` 不继承允许列表、`reserved.enabled=false` 不继承配额），保证 Webhook、Cohort、ResourcePool、防删 VAP 与 `kubectl-ws` 始终读取同一份完整 `Workspace.spec`。`spec.templateRef` 与 `workspace.scclabs.dev/shard` 标签均受 `adopt-scope-policy` 保护（Tier 1 不可篡改）。

> **说明**：多租户访问控制采用纯 `client-go` 零 CRD 原生方案（`pkg/access` + `kubectl ws access`），监控、镜像构建与数据资产管理分别由独立项目承接。
