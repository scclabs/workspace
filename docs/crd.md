# CRD 参考（`workspace.scclabs.dev/v1alpha1`）

| CRD | 简称 | 作用域 | 是否有控制器 | 说明 |
| --- | --- | --- | --- | --- |
| `InstanceType` | `it` | Cluster | 无（静态目录，CEL 准入校验） | 可选算力切片：CPU、内存、GPU、RDMA、nodeSelector、容忍度 |
| `ResourcePool` | `rp` | Cluster | 有 | 物理硬件池归组、污点权属、N+1 热备与动态容量/槽位统计 |
| `Workspace` | `ws` | Cluster | 有（Composite） | 全家桶租户边界：Namespace（支持 `adoptExistingNamespace`）+ 编排 `NamespaceNetwork`/`NamespaceQuota`/`NamespaceQueue` + Harbor 项目 |
| `NamespaceNetwork` | `nsnet` | Cluster | 有 | 面向 Namespace（同名 1:1）的独立网络隔离与出口控制 |
| `NamespaceQuota` | `nsquota` | Cluster | 有 | 面向 Namespace（同名 1:1）的独立 `ResourceQuota` 与存储池白名单 |
| `NamespaceQueue` | `nsqueue` | Cluster | 有 | 面向 Namespace（同名 1:1）的独立 Kueue 队列树、保底与纯 `spot` 潮汐配置 |
| `NamespaceAccess` | `nsacc` | Cluster | 有 | 面向已开放 Namespace（`access-enabled=true` 或 Workspace NS）的声明式 Tier 2 账号与吊销 |
| `NamespaceRegistry` | `nsreg` | Namespaced | 有 | 每 Namespace 单例（`name: default`），租户自助开通同名 Harbor 项目与拉取凭据 |
| `NamespaceObservability` | `nsobs` | Namespaced | 有 | 每 Namespace 单例（`name: default`），向租户暴露本 Namespace 专属 Prometheus/Grafana 连接地址 |

---

## InstanceType

集群级静态目录对象，无控制器、无 `status`。规格由 CEL 规则在准入时校验：`cpu`/`memory` 必须大于 0，`gpuModel` 与 `gpu` 必须成对出现，`rdma.resources` 必须至少包含一个正的扩展资源且不能覆盖 `cpu`/`memory`/`ephemeral-storage`/`nvidia.com/gpu`。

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
  gpuModel: h800
  ephemeralStorage: 1Ti
  rdma:
    mode: Multus                 # Multus（默认，RoCE + Spiderpool）| IB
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
| `gpuModel` | 与 `gpu` 成对 | 加速卡型号 slug（`h800`、`5090`、`a100`…）；含 `/` 时直接作为扩展资源名 |
| `ephemeralStorage` | 否 | 本地临时盘上限 |
| `rdma.mode` | 否 | `Multus`（默认，权威覆写 Multus/Spiderpool CNI 注解并签发防伪门票）、`IB`（只注入资源）；禁止 `HostNetwork` |
| `rdma.resources` | `rdma` 存在时必填 | 至少一个正的扩展资源，最多 8 个 |
| `rdma.annotations` | `mode: Multus` 时必填 | 最多 32 个，其他模式禁止 |
| `nodeSelector` / `tolerations` | 否 | 由 Webhook 合并到 Pod（不覆盖 Pod 已有值） |

**自动生成规则**：`NodeHardwareProbeReconciler` 发现计算节点后按 `cpu`/`memory` 扣除 `instanceTypes.reserved` 切片：

- GPU 节点：`gpu-<slug>-<n>x`，`n` 取 1、2、4…直到整机卡数；`gpuModel` 记录节点原始型号标签。
- **RDMA 只挂在满卡规格上**：只有 `n == 整机卡数` 的规格写入 `spec.rdma`，半卡规格不声明 RDMA，避免子切片独占整机 RDMA 设备。
- 纯 CPU 节点：`cpu-<c>c<mem>g`，CPU 取 2/4/8/16/32/64 与整机可用值；`includeCPUModelInName=true` 且节点带 CPU 型号标签时生成 `cpu-<model>-<c>c<mem>g` 并绑定 `nodeSelector`。
- 自动生成的规格带注解 `workspace.scclabs.dev/auto-managed: "true"`；已存在的规格不会被覆盖（仅当自动生成的满卡规格 RDMA 配置变化时同步 `spec.rdma`）。

---

## ResourcePool

集群级对象，表示一组物理节点的硬件供给池（节点上下线/排空由外部系统控制）。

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
  hotSpareNodes: 1                # 可选；未设置时有保底承诺继承 defaultHotSpareNodes，纯 spot 无保底时自动为 0
```

| 字段 | 说明 |
| --- | --- |
| `gpuModel` / `rdma` | 硬件族标识，决定 Flavor 名（如 `h800-rdma`；纯 CPU 为 `cpu`） |
| `nodeSelector` | 节点归属选择器 |
| `taints` | 同步到成员节点并投影到 `ResourceFlavor` 的容忍度；`effect` 默认 `NoSchedule`；污点权属记录在节点注解 `workspace.scclabs.dev/managed-pool-taints`，由 Finalizer `workspace.scclabs.dev/resourcepool` 负责清理 |
| `hotSpareNodes` | 可选节点级 N+1 热备数 |

`status` 字段：

| 字段 | 含义 |
| --- | --- |
| `status.phase` | `Pending` / `Running` / `Degraded` / `Invalid` |
| `status.totalGPU` / `allocatedGPU` / `freeGPU` | 池内总卡、已分配卡、未请求卡 |
| `status.healthyNodes` / `totalNodes` | Ready 节点数与匹配节点数 |
| `status.schedulableNodes` / `schedulableGPU` | 排除 Cordon 与 `workspace.scclabs.dev/node-warming` 预热污点后的动态可用容量 |
| `status.hotSpareGPU` | 预留的 N+1 热备卡数 |
| `status.reclaimableSpotGPU` | 被低优 `spot` Pod 占用、可随时回收的卡数 |
| `status.nodeSlots[]` | 逐节点的 `freeCPU` / `freeMemoryGiB` / `freeGPU` 与可回收资源 |

---

## Workspace

集群级全家桶租户边界（Composite 控制器）。维护对应 Namespace（及伴生 `<ns>-build`）、Harbor 项目，并通过 `OwnerReference` 自动下发并汇聚同名 `NamespaceNetwork`、`NamespaceQuota`、`NamespaceQueue` 子 CR。名称必须是 DNS label 且不超过 40 字符。

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: Workspace
metadata:
  name: team-llm
spec:
  displayName: "LLM 研发团队"
  # namespace: custom-ns          # 不可变；默认 <namespacePrefix><name>
  # adoptExistingNamespace: false # 不可变；true 时无损纳管已有非保留 Namespace（仅集群管理员可设置）
  suspend: false                  # true：下发到 NamespaceQuota (pods=0) + NamespaceQueue (ClusterQueue Hold)

  resourcePools: []               # 空表示不限；非空时队列只包含这些池提供的 Flavor
  storagePools: [shared-vast-cs]  # 空表示不限；非空时其他 StorageClass 的 PVC 数置 0

  compute:
    ondemandEnabled: true         # 潮汐集群可设 false（仅开放 spot 队列；空指针时跟随平台 defaultOndemandEnabled）
    defaultQueue: ondemand        # 默认注入队列：ondemand | spot | <subQueue>（空时跟随平台 defaultQueue）
    # defaultInstanceType: ""     # 可选兜底规格；同步到 Namespace 标签供 Webhook 零 CRD 查询读取
    instanceTypePolicy: Strict    # Strict（默认）| Optional（外部原生 resources + 护栏）
    guarantees:                   # CEL 约束：ondemandEnabled=false 时禁止配置 guarantees
      - gpuModel: 5090
        rdma: true
        guaranteedGPUs: 8         # NominalQuota，随时可夺回
        borrowLimitGPUs: 8        # 省略=不限，0=禁止借用
        # lendingLimitGPUs: 0     # 省略=全额出借，0=独占
    spot:
      enabled: true               # 默认 true
      borrowLimitByFamily:
        5090-rdma: 16
    subQueues:
      - name: eval                # 不能为 ondemand / spot
        queueClass: OnDemand      # OnDemand（默认）| Spot
        borrowLimitByFamily:
          5090-rdma: 4

  quota:                          # 任一项、storagePools 非空、defaultQuota 非零或 suspend=true 时下发 NamespaceQuota
    maxPods: 128
    maxStorage: 4Ti
    storageClasses:
      - storageClassName: shared-vast-cs
        storage: 2Ti
        volumes: 10

  network:
    isolateCrossWorkspace: true   # 默认 true
    egressMode: Allowlist         # AllowAll（默认）| Allowlist | DenyAll
    egressAllowDomains: ["*.huggingface.co", "pypi.org"]
    egressAllowCIDRs: ["10.20.0.0/16"]
    egressDenyCIDRs: []
    gatewayAccessMode: Shared     # Shared（默认）| Dedicated

  registry:
    storageQuota: 200Gi
  trashRetention: 168h
  deletionPolicy: Retain          # Retain（默认）| Delete
```

---

## 存量 Namespace 模块化 CRD

面向已有业务 Namespace（运行 Ray / Kubeflow / Argo / vLLM 等负载），无需创建 `Workspace` 即可按需独立挂载以下能力：

### NamespaceQueue（`nsqueue`，Cluster）

与目标 Namespace 同名（1:1），独立投影 Kueue `LocalQueue` / `ClusterQueue`，并将 `default-queue`、`default-instance-type`、`webhook-mutate=true`、`kueue-managed=true` 同步到目标 Namespace 标签（若目标 Namespace 未显式设置 `instance-type-policy`，默认补 `Optional` 以兼容存量原生工作负载）。

```yaml
# 潮汐 GPU 集群示例：不给租户配置保底/按需资源，仅开 spot 队列且缺省落入 spot
apiVersion: workspace.scclabs.dev/v1alpha1
kind: NamespaceQueue
metadata:
  name: team-tidal
spec:
  ondemandEnabled: false            # 不创建 ondemand 队列（CEL 禁止同时声明 guarantees 或 OnDemand subQueues）
  defaultQueue: spot                # 用户不填 queue-name 时自动路由至 spot 并注入 kp-spot-opportunistic
  # instanceTypePolicy: Optional    # 独立使用时未配置默认补 Optional；也可显式设为 Strict
  # defaultInstanceType: gpu-5090-1x
  spot:
    enabled: true
    borrowLimitByFamily:
      5090-rdma: 16
```

`status` 字段包含 `phase`（`Ready` / `Suspended` / `Invalid` / `Disabled`）、`clusterQueue`、`localQueue`、`queues[]`、`allocatedGPUs`、`observedGeneration` 与 `conditions`（`Ready`、`QueuesProjected`）。

### NamespaceNetwork（`nsnet`，Cluster）

与目标 Namespace 同名（1:1）。复用 `WorkspaceNetworkSpec`（独立创建时 `gatewayAccessMode` 设为 `Shared`；由 `Workspace` Composite 下发时支持 `Dedicated`），并支持 `ingressAllowNamespaces`（最多 64 项）放行指定业务 Namespace 主动入站访问。当集群安装 `k8s.cni.cncf.io/v1beta1` `MultiNetworkPolicy` 且解析出 RoCE NAD（`network.rocePolicyFor` 或 `instanceTypes.rdma.annotations`）时，在 `isolateCrossWorkspace: true` 下同步投影 `MultiNetworkPolicy/namespace-roce-isolation` 隔离辅网卡 RoCE IP；若独立存量 Namespace 缺失 `workspace.scclabs.dev/security-policy=enforce`，状态条件会上报 `DegradedUnprotectedPodNetns` 提醒补齐安全护栏。

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: NamespaceNetwork
metadata:
  name: team-alpha
spec:
  isolateCrossWorkspace: true       # 与其他隔离 Namespace 互不可达
  egressMode: Allowlist             # AllowAll | Allowlist | DenyAll
  egressAllowDomains: ["*.huggingface.co", "pypi.org"]
  egressAllowCIDRs: ["10.20.0.0/16"]
  egressDenyCIDRs: []
  gatewayAccessMode: Shared
  ingressAllowNamespaces: [monitoring, ingress-nginx]
```

### NamespaceQuota（`nsquota`，Cluster）

与目标 Namespace 同名（1:1），渲染独立 `ResourceQuota/namespace-quota`（独立使用时可与用户自有 `ResourceQuota` 叠加生效，不注入平台 `defaultQuota` 对象计数限制）。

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
```

### NamespaceAccess（`nsacc`，Cluster）

与目标 Namespace 同名（1:1），声明式管理该 Namespace 的 Tier 2 租户账号（SA 命名为 `wsn-<ns>-<subject>`，位于 `workspace-accounts` 命名空间）。要求目标 Namespace 带有 `workspace.scclabs.dev/name` 或集群管理员显式打标的 `workspace.scclabs.dev/access-enabled=true`，否则置 `Ready=False (AccessNotEnabled)`。

### NamespaceRegistry（`nsreg`，Namespaced 单例）

每 Namespace 单例，CEL 强制 `metadata.name == "default"`。控制器按 `metadata.namespace` 自动计算项目名（`<harborProjectPrefix><namespace>`）和归属标签（`<clusterName>/<namespaceUID>`），仅在本 Namespace 内写 Secret（从不写入 `<ns>-build`）。

### NamespaceObservability（`nsobs`，Namespaced 单例）

每 Namespace 单例，CEL 强制 `metadata.name == "default"`，`spec: {}`。从平台配置读取 `observability.metricsGatewayURL` 与 `grafanaURL`，返回本 Namespace 专属连接地址（`metricsURL: <metricsGatewayURL>/ns/<ns>/prometheus`）。
