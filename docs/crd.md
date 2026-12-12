# CRD 参考（`workspace.scclabs.dev/v1alpha1`）

| CRD | 简称 | 作用域 | 是否有控制器 | 说明 |
| --- | --- | --- | --- | --- |
| `InstanceType` | `it` | Cluster | 无（静态目录，CEL 准入校验） | 可选算力切片：CPU、内存、多厂商 GPU / 受控 MIG、RDMA（受限 CNI 注解白名单）、nodeSelector、容忍度（Tier 0 可写） |
| `ResourcePool` | `rp` | Cluster | 有 | 物理硬件池归组、污点权属、N+1 热备、Kueue TAS 拓扑声明、动态容量与 `freeGPUBuckets`/有界 `nodeSlots` 统计（Tier 0 可写） |
| `Workspace` | `ws` | Cluster | 有 | 唯一租户治理边界：Namespace（`spec.namespace` 不可变，支持 `adoptExistingNamespace`、`namespaceMetadata`、`expiresAt`）+ 按需进程内投影 `network` / `quota` / `compute`（`reserved`/`ondemand`/`spot` 三层队列） / `storagePools` 白名单 + 共享资源同步 + 托管 RoleBinding 过期清理与冻结 |
| `WorkspaceTemplate` | `wst` | Cluster | 无（Tier 0 模板目录，CEL 准入校验） | Tier 0 预置模板：`spec.defaults.{network,quota,compute,storagePools,resourcePools,deletionProtection,lifecycle}`，供 `Workspace.spec.templateRef` 创建时 `Once` 合并（Tier 1 只读） |

---

## InstanceType

集群级静态目录对象，无控制器、无 `status`；仅 Tier 0 集群管理员可写（Tier 1 `workspace-platform-client` 为只读 `get`/`list`/`watch`）。规格由 CEL 规则在准入时校验：

- `cpu`/`memory` 必须大于 0；
- `gpuModel` 与 `gpu > 0` 必须成对出现（`gpu > 0` 时必填 `gpuModel`，填写 `gpuModel` 时必须 `gpu > 0`）；
- **多厂商 GPU 与 RDMA 资源校验**：`gpuModel` 可为型号短名（如 `h800`）或含 `/` 的多厂商/受控 MIG 扩展资源名（如 `amd.com/gpu`、`huawei.com/Ascend910`、`nvidia.com/mig-1g.5gb`）；`rdma.resources` 必须至少包含一个正的扩展资源，且 CEL 禁止覆盖 `cpu`/`memory`/`ephemeral-storage`/`nvidia.com/gpu`/`amd.com/gpu`/`huawei.com/Ascend*` 或 `nvidia.com/mig-*`；
- **RDMA 注解白名单**：`rdma.annotations` 仅在 `mode: Multus` 时允许且必填，且仅放行精确键 `k8s.v1.cni.cncf.io/networks` 及非静态 IP 的 `ipam.spidernet.io/*`（禁止 `ipam.spidernet.io/ip` 与 `ipam.spidernet.io/ips`）。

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
    mode: Multus                   # Multus（RoCE + Spiderpool）| IB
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

**自动生成规则**：`NodeHardwareProbeReconciler` 发现计算节点后按 `cpu`/`memory` 扣除 `instanceTypes.reserved` 切片：

- GPU 节点：`gpu-<slug>-<n>x`，`n` 取 1、2、4…直到整机卡数；**RDMA 只挂在满卡规格上**，避免子切片独占整机 RDMA 设备；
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
  hotSpareNodes: 1                # 可选；有保底承诺时默认继承 compute.defaultHotSpareNodes (1)，无保底时自动为 0
  # topologyName: custom-topo     # 可选；引用已有外部 Kueue Topology，或覆盖 topologyLevels 投影出的 Topology 名称
  topologyLevels:                 # 可选；按从粗到细排列的节点拓扑标签键（最多 8 项），投影 Kueue Topology 用于 TAS
    - nvidia.com/superpod-su
    - kubernetes.io/hostname
  taints:                         # 可选；由控制器施加到成员节点并同步至 Kueue ResourceFlavor 的污点列表
    - key: workspace.scclabs.dev/pool
      value: h800-rdma
      effect: NoSchedule          # NoSchedule（默认）| PreferNoSchedule | NoExecute
  healthCheck:                    # 可选；识别硬件降级节点并从可售容量中剔除
    unhealthyNodeConditions:
      - type: GpuXidError
        status: "True"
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

唯一租户治理边界。名称必须是 DNS label 且不超过 40 字符（且不能以 `-build` 结尾）。

- **`spec.namespace` 不可变**：创建时可选指定目标 Namespace（默认 `<namespacePrefix><name>`），创建后通过 CEL 强制不可变。
- **`spec.adoptExistingNamespace` 不可变**：设为 `true` 时非侵入式纳管存量 Namespace（保留既有 `default` SA 与 PSA 标签，删除 `Workspace` 时不删除 Namespace；仅集群管理员可设置）。
- **按需模块化投影**：`spec.network`、`spec.quota`、`spec.compute` 为 `nil` 时不投影对应资源（从非空改为 `nil` 时自动清理对应托管资源）。

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: Workspace
metadata:
  name: team-llm
spec:
  displayName: "LLM 研发团队"
  # namespace: custom-ns            # 不可变（CEL 强制）；默认 <namespacePrefix><name>
  # adoptExistingNamespace: false   # 不可变；true 时无损纳管已有非保留 Namespace（仅集群管理员可设置）
  suspend: false                    # true：ResourceQuota (pods=0) + Kueue ClusterQueue stopPolicy
  suspendPolicy: Hold               # Hold（默认，仅拦截新任务）| HoldAndDrain（同时驱逐运行中工作负载）
  # expiresAt: "2027-01-01T00:00:00Z" # 可选到期时间；到期后自动暂停并置 Condition Expired=True
  namespaceMetadata:                # 可选；向托管 Namespace 合并自定义标签/注解（各最多 32 项，CEL 禁止保留前缀）
    labels:
      cost-center: ai-platform
    annotations:
      owner: llm-team

  resourcePools: []                 # 空表示不限；非空时队列只包含这些池提供的 Flavor
  storagePools: [shared-vast-cs]    # 空表示不限；非空时其余 StorageClass 的 PVC 配额置 0

  compute:
    defaultQueue: ondemand          # 默认注入队列：reserved | ondemand | spot
    # defaultInstanceType: ""       # 可选兜底规格；同步到 Namespace 标签供 Webhook 读取
    instanceTypePolicy: Strict      # Strict（默认）| Optional（纳管存量 NS 默认 Optional）
    cohort: dept-llm                # 可选；挂入部门中间 Kueue Cohort（父级为 root-gpu-pool）
    fairSharingWeight: 2            # 可选（1..10000）；Kueue Cohort 内 Fair Sharing 权重
    maxExecutionTime: 72h           # 可选（≥1s）；未单设队列上限时的兜底默认与上限最大执行时长
    defaultJobTTLSecondsAfterFinished: 86400  # 可选（60..2592000）；托管 Job 的 TTL 清理秒数
    reserved:                       # 预付费保底队列（borrowingLimit=0 绝不超支）
      # enabled: true               # 省略时 quotas 非空则默认 true
      maxExecutionTime: 168h
      quotas:
        - gpuModel: h800
          rdma: true
          gpus: 8                   # NominalQuota，随时可夺回
          # lendingLimitGPUs: 0     # 省略=全额出借，0=独占
    ondemand:                       # 后付费全价弹性队列（nominalQuota=0）
      enabled: true                 # 潮汐纯 Spot 集群可设为 false
      maxExecutionTime: 72h
      borrowLimitByFamily:          # Key 为硬件族名（kubectl ws capacity / kubectl get resourceflavors 查看）
        h800-rdma: 16
    spot:                           # 后付费抢占式队列（nominalQuota=0，缺省 kp-spot-opportunistic）
      enabled: true
      maxExecutionTime: 12h
      borrowLimitByFamily:
        h800-rdma: 32

  quota:                            # 可选；全空且未 suspend/无 storagePools 时省略内部 ResourceQuota
    maxPods: 128
    maxStorage: 4Ti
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
    isolateCrossWorkspace: true     # 默认 true
    ingressAllowNamespaces: [monitoring]
    egressAllowNamespaces: [shared-datasets]
    egressMode: Allowlist           # AllowAll（默认）| Allowlist | DenyAll
    egressAllowDomains: ["*.huggingface.co", "pypi.org"]
    egressAllowCIDRs: ["10.20.0.0/16", "fd00:10::/48"]
    egressDenyCIDRs: []
    egressProfiles: [pypi]          # 引用 workspace-platform 中定义的具名出口配置
    injectProxy: false
    gatewayAccessMode: Shared       # Shared（默认）| Dedicated

  # syncSharedResources: true       # 默认新建 NS=true，纳管 NS=false
  # enforceSecurityPolicy: true     # 默认新建 NS=true，纳管 NS=false

  templateRef:                      # 可选；引用 WorkspaceTemplate 一次性合并默认值（UPDATE 时不可变）
    name: tier-llm
    syncPolicy: Once

  lifecycle:                        # 可选；到期生命周期策略
    freezeAccessOnExpiry: true      # 到期后冻结托管 Tier 2 RoleBinding
    gracePeriodAfterExpiry: 24h     # 到期后宽限期（≥1h）

  deletionProtection: true          # 可选；防删锁，Tier 1 可开启但不可关闭/移除
  trashRetention: 168h              # 透传至 Namespace 注解，供外部回收站（如 voltrash）读取
  deletionPolicy: Retain            # Retain（默认）| Delete
```

**`Workspace` Condition 类型**：`Ready`、`NamespaceReady`、`QuotaReady`、`NetworkIsolationReady`、`QueuesProjected`、`TemplateResolved`、`Expired`、`RetentionExpired`。

**`Workspace.spec.namespaceMetadata` 校验**：CEL 与控制器严格禁止键包含保留前缀或域名（`workspace.scclabs.dev/*`、`*.workspace.scclabs.dev/*`、`gateway.scclabs.dev/*`、`pod-security.kubernetes.io/*`、`kubernetes.io/*`、`*.kubernetes.io/*`、`k8s.io/*`、`*.k8s.io/*`、`kueue.x-k8s.io/*`、`obs.scclabs.dev/*` 与 `imgbuild.scclabs.dev/*`）。

---

## WorkspaceTemplate

集群级 Tier 0 模板目录（无控制器；Tier 1 `workspace-platform-client` 只读）。模板本身不创建任何资源，仅作为 `Workspace.spec.templateRef` 创建时的默认值来源：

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
      maxExecutionTime: 72h
      defaultJobTTLSecondsAfterFinished: 86400
      ondemand:
        enabled: true
      spot:
        enabled: true
    storagePools: [shared-vast-cs]
    resourcePools: [h800-rdma, 5090-rdma]
    deletionProtection: true
    lifecycle:
      freezeAccessOnExpiry: true
      gracePeriodAfterExpiry: 24h
```

**合并语义**：`Workspace.spec.templateRef.syncPolicy: Once` 仅在创建时合并一次，从不覆盖租户已显式设置的字段。`spec.templateRef` 在 `UPDATE` 阶段受 `adopt-scope-policy` 保护（Tier 1 不可改指向）。

> **说明**：多租户访问控制采用零 CRD 原生方案（`pkg/access` + `kubectl ws access`），监控、镜像构建（`<ns>-build`）与数据资产管理分别由独立项目承接。
