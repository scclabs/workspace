# CRD 参考（`workspace.scclabs.dev/v1alpha1`）

| CRD | 简称 | 作用域 | 是否有控制器 | 说明 |
| --- | --- | --- | --- | --- |
| `InstanceType` | `it` | Cluster | 无（静态目录，CEL 准入校验） | 可选算力切片：CPU、内存、多厂商 GPU / 受控 MIG、RDMA（受限 CNI 注解白名单）、nodeSelector、容忍度（Tier 0 可写） |
| `ResourcePool` | `rp` | Cluster | 有 | 物理硬件池归组、污点权属、N+1 热备、Kueue TAS 拓扑声明、动态容量与 `freeGPUBuckets`/有界 `nodeSlots` 统计（Tier 0 可写） |
| `Workspace` | `ws` | Cluster | 有（Composite） | 全家桶租户边界：Namespace（`spec.namespace` 不可变，支持 `adoptExistingNamespace`、`namespaceMetadata`、`expiresAt`、隔离 `<ns>-build`）+ 编排 `NamespaceNetwork`/`NamespaceQuota`/`NamespaceQueue`/`NamespaceAccess` + 共享资源同步 + Harbor 项目 |
| `NamespaceNetwork` | `nsnet` | Cluster | 有 | 面向 Namespace（同名 1:1）的独立网络隔离、双栈 IPv6、Dedicated 网关隔离与入/出站白名单 |
| `NamespaceQuota` | `nsquota` | Cluster | 有 | 面向 Namespace（同名 1:1）的独立 `ResourceQuota`（全空时省略内部 `ResourceQuota`）、`LimitRange` 与存储池白名单 |
| `NamespaceQueue` | `nsqueue` | Cluster | 有 | 面向 Namespace（同名 1:1）的独立 Kueue 队列树（嵌入 `WorkspaceComputeSpec`、同步 `instanceTypePolicy`）、分级 Cohort、Fair Sharing、`suspendPolicy`、`maxExecutionTime` 与纯 `spot` 潮汐配置 |
| `NamespaceAccess` | `nsacc` | Cluster | 有 | 面向已开放 Namespace（`access-enabled=true` 或 Workspace NS）的声明式 Tier 2 授权（SA / OIDC `User` / `Group`，禁止 `system:*` 与 `kubeadm:*`、`expiresAt` TTL 与吊销） |
| `NamespaceRegistry` | `nsreg` | Namespaced | 有 | 每 Namespace 单例（`name: default`，拒绝保留/系统命名空间），租户自助开通同名 Harbor 项目与拉取凭据 |
| `NamespaceObservability` | `nsobs` | Namespaced | 有 | 每 Namespace 单例（`name: default`，拒绝保留/系统命名空间），发布本 Namespace 专属端点，并在开启 `integrations.metricsTenant` 时投影 `MetricsTenant` |
| `NamespaceStorage` | `nsstorage` | Cluster | 有 | 面向 Namespace（同名 1:1）的存储：`storagePools` 白名单、`volumes[]` PVC 与 `sharedDatasets[]` 只读共享数据集 |
| `WorkspaceTemplate` | `wst` | Cluster | 无（Tier 0 模板目录，CEL 准入校验） | Tier 0 预置模板：`spec.defaults.{network,quota,compute,storagePools,resourcePools,deletionProtection,lifecycle}`，供 `Workspace.spec.templateRef` 以 `Once`/`Continuous` 合并（Tier 1 只读） |

---

## InstanceType

集群级静态目录对象，无控制器、无 `status`；仅 Tier 0 集群管理员可写（Tier 1 `workspace-platform-client` 为只读 `get`/`list`/`watch`）。规格由 CEL 规则在准入时校验：

- `cpu`/`memory` 必须大于 0；
- `gpuModel` 与 `gpu` 必须成对出现；
- **多厂商 GPU 防护**：`gpuModel` 含 `/` 时作为多厂商扩展资源名（如 `amd.com/gpu`、`huawei.com/Ascend910`、`nvidia.com/mig-1g.5gb`），禁止与基础计算资源或保留前缀冲突；`rdma.resources` 必须至少包含一个正的扩展资源，且不能覆盖 `cpu`/`memory`/`ephemeral-storage`/`nvidia.com/gpu` 或多厂商 GPU 扩展资源；
- **RDMA 注解白名单**：`rdma.annotations` 仅在 `mode: Multus` 时允许且必填，且仅放行精确键 `k8s.v1.cni.cncf.io/networks` 及非静态 IP 的 `ipam.spidernet.io/*`（禁止 `ipam.spidernet.io/ip` 与 `ipam.spidernet.io/ips`），防止通过规格目录向租户 Pod 注入非 CNI 平台注解或伪造静态 IP。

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
  gpuModel: h800                   # 多厂商或受控 MIG 可直接写扩展资源名，如 amd.com/gpu、huawei.com/Ascend910、nvidia.com/mig-1g.5gb
  ephemeralStorage: 1Ti
  rdma:
    mode: Multus                   # CRD 默认 Multus（RoCE + Spiderpool）| IB；平台 config 未填 annotations 时默认 IB
    resources:
      rdma/hca: "1"
    annotations:
      k8s.v1.cni.cncf.io/networks: spiderpool/hca
  nodeSelector:
    workspace.scclabs.dev/gpu-model: h800
    workspace.scclabs.dev/rdma: "true"
  tolerations:
    - key: nvidia.com/gpu
      operator: Exists
      effect: NoSchedule
```

| 字段 | 必填 | 说明 |
| --- | --- | --- |
| `cpu` / `memory` | 是 | Kubernetes Quantity，必须大于 0 |
| `gpu` | 否 | 卡数；`0` 或省略表示纯 CPU |
| `gpuModel` | 与 `gpu` 成对 | 加速卡型号 slug（`h800`、`5090`、`a100`…）；含 `/` 时直接作为扩展资源名（如 `amd.com/gpu`、`huawei.com/Ascend910`、`nvidia.com/mig-1g.5gb`） |
| `ephemeralStorage` | 否 | 本地临时盘上限 |
| `rdma.mode` | 否 | `Multus`（权威覆写白名单内 Multus/Spiderpool CNI 注解并签发防伪门票）、`IB`（只注入资源）；禁止 `HostNetwork` |
| `rdma.resources` | `rdma` 存在时必填 | 至少一个正的扩展资源，最多 8 个；禁止覆盖基础计算与 GPU 扩展资源 |
| `rdma.annotations` | `mode: Multus` 时必填 | 最多 32 个，仅允许白名单 CNI/IPAM 注解前缀；`mode: IB` 时禁止填写 |
| `nodeSelector` / `tolerations` | 否 | 由 Webhook 注入到 Pod（`nodeSelector` 权威覆写冲突键，防止租户伪造 GPU/池选型；`tolerations` 去重合并） |

**自动生成规则**：`NodeHardwareProbeReconciler` 发现计算节点后按 `cpu`/`memory` 扣除 `instanceTypes.reserved` 切片：

- GPU 节点：`gpu-<slug>-<n>x`，`n` 取 1、2、4…直到整机卡数；NVIDIA 节点 `gpuModel` 记录节点型号标签，非 NVIDIA 多厂商 GPU（通过 `gpu.resourceNames` 或通用 `*/gpu`、`huawei.com/Ascend*` 探测）将扩展资源名原样写入 `spec.gpuModel`。
- **RDMA 只挂在满卡规格上**：只有 `n == 整机卡数` 的规格写入 `spec.rdma`，半卡规格不声明 RDMA，避免子切片独占整机 RDMA 设备。
- **受控 MIG 规格**：由集群管理员手工声明 `spec.gpuModel: nvidia.com/mig-<profile>` 的 `InstanceType`，并在平台配置开启 `gpu.allowMIGInstanceTypes: true` 与 Webhook 后生效（详见 [工作负载接入与安全](./security.md)）。
- 纯 CPU 节点：`cpu-<c>c<mem>g`，CPU 取 2/4/8/16/32/64 与整机可用值；`includeCPUModelInName=true` 且节点带 CPU 型号标签时生成 `cpu-<model>-<c>c<mem>g` 并绑定 `nodeSelector`。
- 自动生成的规格带注解 `workspace.scclabs.dev/auto-managed: "true"`；已存在的规格不会被覆盖（仅当自动生成的满卡规格 RDMA 配置变化时同步 `spec.rdma`）。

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
  hotSpareNodes: 1                # 可选；未设置时有保底承诺继承 compute.defaultHotSpareNodes (1)，纯 spot 无保底时自动为 0
  # topologyName: custom-topo     # 可选；引用已有外部 Kueue Topology，或覆盖 topologyLevels 投影出的 Topology 名称
  topologyLevels:                 # 可选；按从粗到细排列的节点拓扑标签键（最多 8 项），投影 Kueue Topology 用于 TAS
    - nvidia.com/superpod-su
    - kubernetes.io/hostname
  healthCheck:                    # 可选；节点健康探测，不健康节点从可调度容量剔除
    enabled: true
    intervalSeconds: 60
    timeoutSeconds: 10
    failureThreshold: 3
```

| 字段 | 说明 |
| --- | --- |
| `gpuModel` / `rdma` | 硬件族标识，决定 Flavor 名（如 `h800-rdma`、`mi300x`；纯 CPU 为 `cpu`） |
| `nodeSelector` | 节点归属选择器 |
| `taints` | 同步到成员节点并投影到 `ResourceFlavor` 的容忍度；`effect` 默认 `NoSchedule`；污点权属记录在节点注解 `workspace.scclabs.dev/managed-pool-taints`，由 Finalizer `workspace.scclabs.dev/resourcepool` 负责清理 |
| `hotSpareNodes` | 可选节点级 N+1 热备数 |
| `topologyName` | 可选（DNS-1123 Label，≤63 字符）；配合 `topologyLevels` 覆盖生成名（默认 `ws-topo-<pool>`），或单独指定以引用外部已存在的 Kueue `Topology` |
| `topologyLevels` | 可选（最多 8 个唯一非空白节点标签键）；由 `CohortProjectionReconciler` 投影为 Kueue `Topology` 并绑定到对应 `ResourceFlavor` |
| `healthCheck` | 可选；节点健康探测参数（`intervalSeconds`/`timeoutSeconds`/`failureThreshold`），不健康节点不计入 `schedulableGPU` 并触发 `WorkspaceResourcePoolUnhealthyNodes` 告警 |

`status` 字段：

| 字段 | 含义 |
| --- | --- |
| `status.phase` | `Pending` / `Running` / `Degraded` |
| `status.totalGPU` / `allocatedGPU` / `freeGPU` | 池内总卡、已分配卡、未请求卡 |
| `status.healthyNodes` / `totalNodes` | Ready 节点数与匹配节点数 |
| `status.schedulableNodes` / `schedulableGPU` | 排除 Cordon 与 `workspace.scclabs.dev/node-warming` 预热污点后的动态可用容量 |
| `status.hotSpareGPU` | 预留的 N+1 热备卡数 |
| `status.reclaimableSpotGPU` | 被低优 `spot` Pod 占用、可随时回收的卡数 |
| `status.freeGPUBuckets` | 按节点空闲 GPU 档位（如 1/2/4/8 卡）聚合的离散可启动槽位分布统计，在大规模集群下始终保持准确且固定小体积 |
| `status.nodeSlots[]` | 逐节点的 `freeCPU` / `freeMemoryGiB` / `freeGPU` 与可回收资源明细（超大节点池下按上限截断以防止 etcd 对象过大） |
| `status.nodeSlotsTruncated` | 布尔标记：`true` 表示池内节点数超过 `nodeSlots` 上限已截断（前端/调用方应以 `freeGPUBuckets` 为准计算可启动规格槽位） |

---

## Workspace

集群级全家桶租户边界（Composite 控制器）。维护对应 Namespace（及携带 `workspace.scclabs.dev/build-for: <ws>` 的隔离伴生 `<ns>-build`）、平台共享资源镜像、Harbor 项目，并通过 `OwnerReference` 始终下发并汇聚同名 `NamespaceNetwork`、`NamespaceQuota`、`NamespaceQueue`（及配置 `spec.access` 时的 `NamespaceAccess`）子 CR。名称必须是 DNS label 且不超过 40 字符（且不能以 `-build` 结尾）。

- **`spec.namespace` 不可变**：创建时可选指定目标 Namespace（默认 `<namespacePrefix><name>`），创建后通过 CEL 强制不可变，防止漂移或劫持其他 Namespace。
- **`NamespaceQuota` 子 CR 语义**：`Workspace` 控制器**始终创建并维护**同名 `NamespaceQuota` 子 CR（通过 `OwnerReference` 绑定）；当有效配额字段、`storagePools`、`suspend` 与平台 `defaultQuota` 均为空时，`NamespaceQuotaReconciler` 会省略/清理内部的 Kubernetes `ResourceQuota` 对象而保持 `NamespaceQuota` CR 为 `Ready=True`。

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: Workspace
metadata:
  name: team-llm
spec:
  displayName: "LLM 研发团队"
  # namespace: custom-ns          # 不可变（CEL 强制）；默认 <namespacePrefix><name>
  # adoptExistingNamespace: false # 不可变；true 时无损纳管已有非保留 Namespace（仅集群管理员可设置）
  suspend: false                  # true：下发到 NamespaceQuota (pods=0) + NamespaceQueue (ClusterQueue stopPolicy)
  suspendPolicy: Hold             # Hold（默认，仅拦截新任务）| HoldAndDrain（同时驱逐运行中工作负载）
  # expiresAt: "2027-01-01T00:00:00Z" # 可选到期时间；到期后自动暂停并置 Condition Expired=True
  namespaceMetadata:              # 可选；向托管 Namespace 合并自定义标签/注解（各最多 32 项，CEL 禁止保留前缀）
    labels:
      cost-center: ai-platform
    annotations:
      owner: llm-team

  resourcePools: []               # 空表示不限；非空时队列只包含这些池提供的 Flavor
  storagePools: [shared-vast-cs]  # 空表示不限；非空时其他 StorageClass 的 PVC 数置 0

  compute:
    ondemandEnabled: true         # 潮汐集群可设 false（仅开放 spot 队列；空指针时跟随平台 compute.ondemandEnabled）
    defaultQueue: ondemand        # 默认注入队列：ondemand | spot（空时跟随平台 compute.defaultQueue）
    # defaultInstanceType: ""     # 可选兜底规格；同步到 Namespace 标签供 Webhook 读取
    instanceTypePolicy: Strict    # Strict（默认）| Optional（同步至子 NamespaceQueue 与 Namespace 标签）
    cohort: dept-llm              # 可选；挂入部门中间 Kueue Cohort（父级为 root-gpu-pool，禁止填 root-gpu-pool）
    fairSharingWeight: 2          # 可选（1..10000）；Kueue Cohort 内 Fair Sharing 权重
    maxExecutionTime: 72h         # 可选（≥1s）；ondemand 默认与上限最大执行时长（spot 未单设时同时兜底）
    defaultJobTTLSecondsAfterFinished: 86400  # 可选（60..2592000）；托管 Job 的 TTL 清理秒数
    idlePolicy:                   # 可选；配合 --enable-idle-reaper 回收闲置工作负载
      enabled: true
      idleTimeoutMinutes: 120     # 判定闲置的连续空闲分钟数
      action: Suspend             # Suspend（默认）| HoldAndDrain
    schedules:                    # 可选（≤16）；按时间窗调节保底额度
      - name: workhours
        days: [Mon, Tue, Wed, Thu, Fri]
        startHour: 8
        endHour: 20
        timezone: Asia/Shanghai
        guaranteedGPUs: 8
    admissionChecks:              # 可选（≤8）；租户侧提交前 CEL 自检
      - expression: "!has(object.spec.hostNetwork) || object.spec.hostNetwork == false"
        message: "hostNetwork is not allowed"
    guarantees:                   # CEL 约束：ondemandEnabled=false 时禁止配置 guarantees
      - gpuModel: 5090
        rdma: true
        guaranteedGPUs: 8         # NominalQuota，随时可夺回
        borrowLimitGPUs: 8        # 省略=不限，0=禁止借用
        # lendingLimitGPUs: 0     # 省略=全额出借，0=独占
    spot:
      enabled: true               # 默认 true
      maxExecutionTime: 12h       # 可选（≥1s）；spot 队列默认与上限最大执行时长
      borrowLimitByFamily:
        5090-rdma: 16

  quota:                          # Workspace 始终下发 NamespaceQuota；全空且未 suspend 时省略内部 ResourceQuota
    maxPods: 128
    maxStorage: 4Ti
    storageClasses:
      - storageClassName: shared-vast-cs
        storage: 2Ti
        volumes: 10
    limitRange:                   # 可选；向 Namespace 投影 LimitRange/namespace-limits
      defaultRequestCPU: 500m
      defaultRequestMemory: 1Gi
      defaultCPU: "4"
      defaultMemory: 16Gi
      maxCPU: "64"
      maxMemory: 512Gi

  network:
    isolateCrossWorkspace: true   # 默认 true
    ingressAllowNamespaces: [monitoring]       # 最多 64 项：放行指定 NS 主动入站访问
    egressAllowNamespaces: [shared-datasets]   # 最多 64 项：放行向指定 NS 主动出站访问
    egressMode: Allowlist         # AllowAll（默认）| Allowlist | DenyAll
    egressAllowDomains: ["*.huggingface.co", "pypi.org"]
    egressAllowCIDRs: ["10.20.0.0/16", "fd00:10::/48"]  # 支持 IPv4 与双栈 IPv6 CIDR
    egressDenyCIDRs: []
    egressProfiles:               # 可选（≤16）；命名化出口策略，供工作负载按名引用
      - name: pypi
        allowDomains: ["pypi.org", "*.pythonhosted.org"]
        allowCIDRs: ["151.101.0.0/16"]
    injectProxy:                  # 可选；向匹配工作负载注入 HTTP(S)_PROXY 环境变量
      enabled: true
      proxyURL: http://egress-proxy.network-system:3128
      noProxy: ["10.0.0.0/8", ".svc"]
    gatewayAccessMode: Shared     # Shared（默认）| Dedicated（严格匹配 gateway NamespaceSelector）

  access:                         # 可选；通过 OwnerReference 投影为同名 NamespaceAccess（状态汇总到 Condition AccessReady）
    delegateIssuance: false
    subjects:
      - kind: ServiceAccount      # ServiceAccount（默认）| User | Group（禁止 system:* 与 kubeadm:*）
        name: ci-bot
        role: runner              # runner（默认）| admin | view
      - kind: User
        name: alice@example.com
        role: admin
      - kind: Group
        name: oidc:llm-team
        role: view
        # expiresAt: "2027-01-01T00:00:00Z"

  registry:
    storageQuota: 200Gi           # spec.registry.project 与 spec.registry.allowAdopt 仅集群管理员可设置

  templateRef:                    # 可选；引用 WorkspaceTemplate 合并默认值（UPDATE 时不可变）
    name: tier-llm
    syncPolicy: Continuous        # Once（仅创建时合并）| Continuous（模板变更时持续回填）

  storage:                        # 可选；投影为同名 NamespaceStorage
    storagePools: [shared-vast-cs]
    volumes:
      - name: scratch
        size: 200Gi
        storageClassName: shared-vast-cs
    sharedDatasets:
      - name: common-weights
        claimName: shared-weights-pvc
        mountPath: /datasets/weights

  lifecycle:                      # 可选；到期生命周期策略
    freezeAccessOnExpiry: true    # 到期后冻结 NamespaceAccess
    gracePeriodAfterExpiry: 24h   # 到期后宽限期（≥1h）

  billing:                        # 可选；仅集群管理员可设置/修改（adopt-scope-policy 保护）
    costCenter: ai-platform
    owner: llm-team
    budget:
      period: Monthly             # Monthly | Total
      limitGPUHours: 5000         # ≥1
      warningThresholdPercent: 80 # 1..100（默认 80）
      exceededAction: SuspendHold # Warn | SuspendHold | SuspendHoldAndDrain

  deletionProtection: true        # 可选；防删锁，Tier 1 可开启但不可关闭/移除
  trashRetention: 168h
  deletionPolicy: Retain          # Retain（默认）| Delete
```

**`Workspace` Condition 类型**：`Ready`、`NamespaceReady`、`QuotaReady`、`NetworkIsolationReady`、`QueuesProjected`、`RegistryReady`、`AccessReady`、`TemplateReady`、`StorageReady`、`Expired`。

**`Workspace.spec.namespaceMetadata` 校验**：CEL 与控制器严格禁止键包含保留前缀或域名（`workspace.scclabs.dev/*`、`*.workspace.scclabs.dev/*`、`gateway.scclabs.dev/*`、`pod-security.kubernetes.io/*`、`kubernetes.io/*`、`*.kubernetes.io/*`、`k8s.io/*`、`*.k8s.io/*`、`kueue.x-k8s.io/*` 与 `obs.scclabs.dev/*`）。

**`maxExecutionTime` 上限约束**：除在省略 `kueue.x-k8s.io/max-exec-time-seconds` 时由 Webhook 自动补齐默认值外，显式指定超过目标队列上限（或格式非法/`<= 0`）的值会在 `CREATE`/`UPDATE` 时被拒绝；工作负载切换队列时按目标队列上限重新校验，无法借切换队列绕过上限；在 `tenant-policy` 保护下，独立 Pod 上的 `kueue.x-k8s.io/max-exec-time-seconds` 在 `UPDATE` 时不可变（仅 `kueue-system` 与受信任控制器可修改）。

**`Workspace.status.observability`**：除 `metricsURL`、`credentialsSecret`、`grafanaURL`、`grafanaOrgID`、`grafanaLoginSecret` 外，平台配置 `observability.logsGatewayURL` 后自动补充 `logsURL`。

---

## WorkspaceTemplate

集群级 Tier 0 模板目录（无控制器，`status` 仅记录 `observedGeneration` 与 `conditions`；Tier 1 `workspace-platform-client` 只读）。模板本身不创建任何资源，只作为 `Workspace.spec.templateRef` 的默认值来源：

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
      ondemandEnabled: true
      defaultQueue: ondemand
      instanceTypePolicy: Strict
      maxExecutionTime: 72h
      defaultJobTTLSecondsAfterFinished: 86400
    storagePools: [shared-vast-cs]
    resourcePools: [h800-rdma, 5090-rdma]
    deletionProtection: true
    lifecycle:
      freezeAccessOnExpiry: true
      gracePeriodAfterExpiry: 24h
```

| 字段 | 说明 |
| --- | --- |
| `displayName` / `description` | 展示信息 |
| `defaults.network` / `defaults.quota` / `defaults.compute` | 与 `Workspace` 同构的默认网络/配额/计算策略 |
| `defaults.storagePools` / `defaults.resourcePools` | 默认存储池与资源池白名单 |
| `defaults.deletionProtection` | 默认防删锁（`Workspace` 已显式设置时以显式值为准） |
| `defaults.lifecycle` | 默认到期生命周期（`freezeAccessOnExpiry`、`gracePeriodAfterExpiry ≥1h`） |

**合并语义**：`Workspace.spec.templateRef.syncPolicy=Once` 仅在创建时合并一次；`Continuous` 在模板变更时持续回填，但从不覆盖租户已显式设置的字段。`spec.templateRef` 在 `UPDATE` 阶段受 `adopt-scope-policy` 保护（Tier 1 不得改指向）。

---

## 存量 Namespace 模块化 CRD

面向已有业务 Namespace（运行 Ray / Kubeflow / Argo / vLLM 等负载），无需创建 `Workspace` 即可按需独立挂载以下能力。全部 6 个控制器均执行一致的保留/系统 Namespace 拒绝校验（命中置 `Ready=False (ReservedNamespace)`）：

### NamespaceQueue（`nsqueue`，Cluster）

与目标 Namespace 同名（1:1）。**内联嵌入 `WorkspaceComputeSpec`**，确保 `Workspace.spec.compute` 与 `NamespaceQueue.spec` 字段 100% 同步（含 `instanceTypePolicy`、`defaultQueue`、`defaultInstanceType`、`ondemandEnabled`、`cohort`、`fairSharingWeight`、`maxExecutionTime`、`guarantees`、`spot`），并同步投影到目标 Namespace 标签（独立使用时若目标 Namespace 与 `spec.instanceTypePolicy` 均未显式设置，默认补 `Optional` 以兼容存量原生工作负载；由 `Workspace` 下发时同步继承 `Workspace` 的 `instanceTypePolicy`）。

```yaml
# 潮汐 GPU 集群示例：不给租户配置保底/按需资源，仅开 spot 队列且缺省落入 spot
apiVersion: workspace.scclabs.dev/v1alpha1
kind: NamespaceQueue
metadata:
  name: team-tidal
spec:
  suspend: false
  suspendPolicy: Hold               # Hold（默认）| HoldAndDrain
  cohort: dept-research             # 可选：中间部门 Cohort（禁止填 root-gpu-pool）
  fairSharingWeight: 1              # 可选（1..10000）
  ondemandEnabled: false            # 不创建 ondemand 队列（CEL 禁止同时声明 guarantees）
  defaultQueue: spot                # 用户不填 queue-name 时自动路由至 spot 并注入 kp-spot-opportunistic
  # maxExecutionTime: 24h           # ondemand 默认与上限最大执行时长（spot 未单设时兜底）
  # instanceTypePolicy: Optional    # 嵌入 WorkspaceComputeSpec：独立使用默认 Optional，可显式设 Strict
  # defaultInstanceType: gpu-5090-1x
  spot:
    enabled: true
    maxExecutionTime: 6h            # spot 队列默认与上限最大执行时长（投影为 kueue.x-k8s.io/max-exec-time-seconds 并强制上限校验）
    borrowLimitByFamily:
      5090-rdma: 16
  schedules:                        # 可选（≤16）；按时间窗调节保底
    - name: night
      days: [Mon, Tue, Wed, Thu, Fri]
      startHour: 20
      endHour: 8
      timezone: Asia/Shanghai
      guaranteedGPUs: 0
  admissionChecks:                  # 可选（≤8）；提交前 CEL 自检
    - expression: "object.spec.template.spec.hostNetwork == false"
      message: "hostNetwork is not allowed"
```

`status` 字段包含 `observedGeneration`、`clusterQueue`、`localQueue`、`queues[]`、`allocatedGPUs`、`activeSchedule`（当前生效的 `schedules` 名称）与 `conditions`（`Ready`、`QueuesProjected`）。

### NamespaceNetwork（`nsnet`，Cluster）

与目标 Namespace 同名（1:1）。复用 `WorkspaceNetworkSpec`（独立创建时 `gatewayAccessMode` 设为 `Shared`；由 `Workspace` Composite 下发时支持 `Dedicated`，通过 `gateway.dedicatedNamespaceLabel`/`dedicatedWorkspaceLabel` 实施严格 `NamespaceSelector` 隔离），支持 `ingressAllowNamespaces` 与 `egressAllowNamespaces`（各最多 64 项）以及双栈 IPv4/IPv6 CIDR 规则。当集群安装 `k8s.cni.cncf.io/v1beta1` `MultiNetworkPolicy` 且解析出 RoCE NAD（`network.rocePolicyFor` 或 `instanceTypes.rdma.annotations`）时，在 `isolateCrossWorkspace: true` 下同步投影 `MultiNetworkPolicy/namespace-roce-isolation` 隔离辅网卡 RoCE IP；若独立存量 Namespace 缺失 `workspace.scclabs.dev/security-policy=enforce`，状态条件会上报 `DegradedUnprotectedPodNetns` 提醒补齐安全护栏。

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: NamespaceNetwork
metadata:
  name: team-alpha
spec:
  isolateCrossWorkspace: true       # 与其他隔离 Namespace 互不可达
  ingressAllowNamespaces: [monitoring, ingress-nginx]
  egressAllowNamespaces: [shared-datasets]
  egressMode: Allowlist             # AllowAll | Allowlist | DenyAll
  egressAllowDomains: ["*.huggingface.co", "pypi.org"]
  egressAllowCIDRs: ["10.20.0.0/16", "fd00:20::/48"]
  egressDenyCIDRs: []
  gatewayAccessMode: Shared
```

### NamespaceQuota（`nsquota`，Cluster）

与目标 Namespace 同名（1:1），渲染独立 `ResourceQuota/namespace-quota`（独立使用时默认 `applyPlatformDefaults: false`，可与用户自有 `ResourceQuota` 叠加生效；当所有配额上限、`storagePools`、`suspend` 与平台 `defaultQuota` 均为空时省略或清理内部 `ResourceQuota`），并在配置 `spec.quota.limitRange` 时投影 `LimitRange/namespace-limits`。`Workspace` 控制器始终为其托管 Namespace 创建同名 `NamespaceQuota` 子 CR。

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: NamespaceQuota
metadata:
  name: team-alpha
spec:
  suspend: false                    # true 时 ResourceQuota 写 pods: "0"（阻止新建，不驱逐运行中 Pod）
  storagePools: [shared-vast-cs]    # 空 = 不限；非空时其余 StorageClass 的 PVC 配额置 0
  quota:
    maxPods: 128
    maxCPU: "64"
    maxMemory: 512Gi
    maxGPUs: 8
    maxStorage: 4Ti
    storageClasses:
      - storageClassName: shared-vast-cs
        storage: 2Ti
        volumes: 64
    limitRange:                     # 可选；CEL 校验 defaultRequest <= default <= max 且均 > 0
      defaultRequestCPU: 500m
      defaultRequestMemory: 1Gi
      defaultCPU: "4"
      defaultMemory: 16Gi
      maxCPU: "32"
      maxMemory: 256Gi
```

### NamespaceAccess（`nsacc`，Cluster）

与目标 Namespace 同名（1:1），声明式管理该 Namespace 的 Tier 2 租户主体绑定（支持托管 `ServiceAccount`、OIDC `User` 与 `Group`，最多 128 项）。要求目标 Namespace 带有 `workspace.scclabs.dev/name` 或集群管理员显式打标的 `workspace.scclabs.dev/access-enabled=true`，否则置 `Ready=False (AccessNotEnabled)`。

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: NamespaceAccess
metadata:
  name: team-alpha
spec:
  delegateIssuance: false           # true 时允许本 NS 活跃 admin 账号仅对本 NS 的 wsn-* SA 签发 TokenRequest
  subjects:
    - kind: ServiceAccount          # 默认；在 workspace-accounts 托管 wsn-<ns>-<name> SA
      name: ci-bot
      role: runner                  # runner（默认）| admin | view
      suspended: false
      revokeNonce: 0                # 单调非递减；递增触发 SA UID 轮换吊销旧 JWT（仅 ServiceAccount 支持）
    - kind: User                    # 直接绑定外部/OIDC Kubernetes User（不创建 SA）
      name: alice@example.com
      role: admin
      expiresAt: "2027-01-01T00:00:00Z"  # 可选 TTL；到期后撤销 RoleBinding，status.accounts[].state 变为 Expired
    - kind: Group                   # 直接绑定外部/OIDC Kubernetes Group（不创建 SA）
      name: oidc:ml-team
      role: view
```

`status.accounts[]` 逐条回报 `name`、`kind`、`serviceAccount`（仅 `kind=ServiceAccount` 填充）、`role`、`state`（`Active` | `Suspended` | `Expired`）、`observedRevokeNonce` 与 `expiresAt`。

**主体校验约束**：`NamespaceAccess` 与 `Workspace.spec.access` 严格禁止绑定 `system:*` 与 `kubeadm:*` 保留系统主体（如 `system:masters`、`system:authenticated`、`system:serviceaccounts:*`、`kubeadm:cluster-admins` 等），在 CRD CEL 与 `adopt-scope-policy`/`modular-scope-policy` VAP 双层拦截。

### NamespaceStorage（`nsstorage`，Cluster）

与目标 Namespace 同名（1:1），声明式管理该 Namespace 的存储资源：`storagePools` 白名单、`volumes[]`（受管 PVC）与 `sharedDatasets[]`（只读共享数据集）。控制器拒绝保留/系统 Namespace（`Ready=False (ReservedNamespace)`），从不接管 Namespace 生命周期。

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: NamespaceStorage
metadata:
  name: team-alpha
spec:
  storagePools: [shared-vast-cs]    # 空 = 不限；非空时仅允许这些 StorageClass
  volumes:
    - name: scratch
      storageClassName: shared-vast-cs
      size: 200Gi
      accessMode: ReadWriteMany    # ReadWriteOnce（默认）| ReadWriteMany | ReadOnlyMany
      reclaimPolicy: Retain        # Retain（默认）| Delete
  sharedDatasets:
    - name: common-weights
      pvcName: shared-weights-pvc  # 可选：引用既有 PVC
      # volumeName: pv-weights     # 与 pvcName 二选一：引用既有 PV
      # storageClassName: shared-vast-cs
      # size: 500Gi                # 新建数据集时填写
```

`status` 字段：`observedGeneration`、`volumes[]`（`name`、`kind`、`pvcName`、`accessMode`、`phase`）与 `conditions`（`Ready`）。

### NamespaceRegistry（`nsreg`，Namespaced 单例）


每 Namespace 单例，CEL 强制 `metadata.name == "default"`，并对目标 `metadata.namespace` 执行保留/系统命名空间校验（拒绝 `default`、`kube-*`、`*-build` 与平台/身份命名空间）。控制器按 `metadata.namespace` 自动计算项目名（`<harborProjectPrefix><namespace>`）和归属标签（`<clusterName>/<namespaceUID>`），仅在本 Namespace 内写 Secret（`namespace-registry-pull` / `namespace-registry-push`，从不写入 `<ns>-build`）。

### NamespaceObservability（`nsobs`，Namespaced 单例）

每 Namespace 单例，CEL 强制 `metadata.name == "default"`，并执行保留/系统命名空间校验（命中置 `Ready=False (ReservedNamespace)`）。从平台配置读取 `observability.metricsGatewayURL`、`logsGatewayURL` 与 `grafanaURL` 返回本 Namespace 专属端点；**仅当开启 `integrations.metricsTenant.enabled=true`（即 `platform.config.integrations.metricsTenant: true`）且集群安装了 `obs.scclabs.dev/v1alpha1` `MetricsTenant` CRD 时**，才同步在目标 Namespace 投影 `MetricsTenant`（并结合 `obs.scclabs.dev/enabled=true` 标签）以签发监控凭据与独立 Grafana Organization；未开启时仅发布平台 URL 端点，不要求 `obs.scclabs.dev` RBAC 或 CRD。

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: NamespaceObservability
metadata:
  name: default
  namespace: team-alpha
spec:
  grafanaRole: Viewer               # 可选：Viewer | Editor，转发至 MetricsTenant（开启 integrations.metricsTenant 时生效）
  rotateID: "2026-q4"               # 可选（≤128 字符）；变更时触发底层 MetricsTenant 凭据轮换
```

`status` 字段：

| 字段 | 说明 |
| --- | --- |
| `status.phase` | `Ready` 或 `Disabled` |
| `status.metricsURL` | 本 Namespace 专属 Prometheus 查询地址（`<metricsGatewayURL>/ns/<ns>/prometheus`） |
| `status.logsURL` | 本 Namespace 专属日志查询地址（平台配置 `observability.logsGatewayURL` 时发布） |
| `status.credentialsSecret` | 监控操作员在本 Namespace 签发的 Basic Auth / Bearer 凭据 Secret 名（开启 `metricsTenant` 集成时填充） |
| `status.grafanaURL` | 共享 Grafana 控制台地址（已配置独立 Org 时自动带 `?orgId=`） |
| `status.grafanaOrgID` | 本 Namespace 专属 Grafana Organization ID |
| `status.grafanaLoginSecret` | 启用本地 Grafana 用户时签发的登录凭据 Secret 名 |
