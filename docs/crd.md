# CRD 参考（`workspace.scclabs.dev/v1alpha1`）

| CRD | 简称 | 作用域 | 是否有控制器 | 说明 |
| --- | --- | --- | --- | --- |
| `InstanceType` | `it` | Cluster | 无（静态目录，CEL 准入校验） | 可选算力切片：CPU、内存、GPU、RDMA、nodeSelector、容忍度 |
| `ResourcePool` | `rp` | Cluster | 有 | 物理节点归组、污点权属、潮汐窗口、N+1 热备与槽位统计 |
| `Workspace` | `ws` | Cluster | 有 | 全家桶租户边界：Namespace（支持 `adoptExistingNamespace`）、配额、网络隔离、Kueue 队列、Harbor 项目 |
| `NamespaceNetwork` | `nsnet` | Cluster | 有 | 面向存量 Namespace（同名 1:1）的独立网络隔离与出口控制 |
| `NamespaceQuota` | `nsquota` | Cluster | 有 | 面向存量 Namespace（同名 1:1）的独立 `ResourceQuota` 与存储池白名单 |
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
- 自动生成的规格带注解 `workspace.scclabs.dev/auto-managed: "true"`；已存在的规格不会被覆盖（仅当自动生成的满卡规格 RDMA 配置变化时同步 `spec.rdma`）。管理员可安全修改或新建规格。

```bash
kubectl get it
kubectl get it -o custom-columns=NAME:.metadata.name,CPU:.spec.cpu,MEM:.spec.memory,GPU:.spec.gpu,RDMA:.spec.rdma.mode
```

---

## ResourcePool

集群级对象，表示一组物理节点的供给层。`spec.provisioning` 是唯一判别键，每个层级拥有独占子块，CEL 会拒绝跨层级的字段。

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: ResourcePool
metadata:
  name: h800-rdma-ondemand
spec:
  displayName: H800 RDMA On-Demand Pool
  provisioning: ondemand          # ondemand（默认）| tidal | iaas-spot
  gpuModel: h800
  rdma: true
  nodeSelector:
    workspace.scclabs.dev/gpu-model: h800
    workspace.scclabs.dev/rdma: "true"
  hotSpareNodes: 1                # 仅 ondemand
```

潮汐池：

```yaml
spec:
  provisioning: tidal
  gpuModel: h800
  nodeSelector:
    workload-tier: night-tidal    # tidal 必填且不能为空
  tidal:                          # tidal 时必填
    desiredState: Auto            # Auto | Online | Drain | Offline
    timezone: Asia/Shanghai       # 默认 Asia/Shanghai
    onlineCron: "0 21 * * *"
    drainStartCron: "30 7 * * *"
    offlineCron: "0 8 * * *"
    preDrainSeconds: 900
```

云上 Spot 池：

```yaml
spec:
  provisioning: iaas-spot
  gpuModel: h800
  rdma: true
  iaasSpot:                       # iaas-spot 时必填
    capGPUs: 64
    admissionCheck: kueue-provisioning
```

| 字段 | 说明 |
| --- | --- |
| `provisioning` | `ondemand`（默认）/ `tidal` / `iaas-spot` |
| `gpuModel` / `rdma` | 硬件族标识，决定 Flavor 名（如 `h800-rdma-ondemand`） |
| `nodeSelector` | 节点归属；`tidal` 池必填 |
| `taints` | 同步到成员节点并投影到 `ResourceFlavor` 的容忍度；`effect` 默认 `NoSchedule` |
| `hotSpareNodes` | 仅 `ondemand`；未设置时继承平台配置 `defaultHotSpareNodes` |
| `tidal` | 仅 `tidal`；Cron 驱动或 `desiredState` 强控 |
| `iaasSpot` | 仅 `iaas-spot`；`capGPUs` 上限，`admissionCheck` 挂到消费该 Flavor 的队列 |

控制器会在配置了 `nodeSelector` 的池上补隐式污点：潮汐池 `workspace.scclabs.dev/tidal=<pool name>`，云上 Spot 池 `workspace.scclabs.dev/iaas-spot=true`。污点权属记录在节点注解 `workspace.scclabs.dev/managed-pool-taints`，由 Finalizer `workspace.scclabs.dev/resourcepool` 负责清理。

`status` 字段：

| 字段 | 含义 |
| --- | --- |
| `status.phase` | `Pending` / `Running` / `Degraded` / `Draining` / `Offline` / `Invalid` |
| `status.totalGPU` / `allocatedGPU` / `freeGPU` | 池内总卡、已分配卡、未请求卡 |
| `status.healthyNodes` / `totalNodes` | Ready 节点数与匹配节点数 |
| `status.schedulableNodes` / `schedulableGPU` | 排除 Cordon、潮汐排空与预热污点后的容量 |
| `status.hotSpareGPU` | 预留的 N+1 热备卡数 |
| `status.reclaimableSpotGPU` | 被低优 Spot/潮汐 Pod 占用、可回收的卡数 |
| `status.nodeSlots[]` | 逐节点的 `freeCPU` / `freeMemoryGiB` / `freeGPU` 与可回收资源 |
| `status.availabilityState` / `drainingWorkloads` / `nextTransitionAt` | 潮汐窗口状态、阻塞交还的 Pod 与 `VolumeAttachment` 数、下次切换时间 |

---

## Workspace

集群级租户边界。控制器维护对应 Namespace、按需 `ResourceQuota`、网络策略、Kueue 队列与 Harbor 项目。名称必须是 DNS label 且不超过 40 字符。

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: Workspace
metadata:
  name: team-llm
spec:
  displayName: "LLM 研发团队"
  # namespace: custom-ns          # 不可变；默认 <namespacePrefix><name>
  # adoptExistingNamespace: false # 不可变；true 时无损纳管已有非保留 Namespace（仅集群管理员可设置）
  suspend: false                  # true：ResourceQuota pods=0 + ClusterQueue Hold

  resourcePools: []               # 空表示不限；非空时队列只包含这些池提供的 Flavor
  storagePools: [shared-vast-cs]  # 空表示不限；非空时其他 StorageClass 的 PVC 数置 0

  compute:
    defaultQueue: ondemand        # 默认注入队列：ondemand（默认）| spot | <subQueue>
    # defaultInstanceType: ""     # 可选兜底规格；Strict 模式下为空表示必须显式指定 workspace.scclabs.dev/instance-type
    instanceTypePolicy: Strict    # Strict（默认，内部平台强制规格）| Optional（外部客户原生 resources + 护栏）
    guarantees:
      - gpuModel: 5090
        rdma: true
        guaranteedGPUs: 8         # NominalQuota，随时可夺回
        borrowLimitGPUs: 8        # 省略=不限，0=禁止借用
        # lendingLimitGPUs: 0     # 省略=全额出借，0=独占
    spot:
      enabled: true               # 默认 true
      allowTidal: true            # 默认 true
      allowIaaSSpot: false        # 默认 false
      borrowLimitByFamily:
        5090-rdma: 16
    subQueues:
      - name: eval                # 不能为 ondemand / spot
        queueClass: OnDemand      # OnDemand（默认）| Spot
        borrowLimitByFamily:
          5090-rdma: 4

  quota:                          # 任一项或 suspend=true 时才创建 ResourceQuota
    maxPods: 128
    # maxCPU: "64"                # 可选，Optional 模式下建议设置，限制 Namespace 总 CPU requests
    # maxMemory: 512Gi            # 可选，Optional 模式下建议设置，限制 Namespace 总内存 requests
    # maxGPUs: 8                  # 可选，无 Kueue 时用原生 ResourceQuota 限制 requests.nvidia.com/gpu（0 表示禁卡）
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

`spec` 字段：

| 字段 | 默认 | 说明 |
| --- | --- | --- |
| `namespace` | `<namespacePrefix><name>` | 不可变；目标 Namespace 已存在且 `workspace.scclabs.dev/name` 标签不匹配时默认进入 `NamespaceConflict` |
| `adoptExistingNamespace` | `false` | 不可变；显式设为 `true` 时可无损纳管已有非保留 Namespace（写 `workspace.scclabs.dev/adopted: "true"` 注解，保留原 `default` SA 与 PSA 标签；未显式指定 `compute.instanceTypePolicy` 时写 `Optional` 以免拦截存量负载；删除 `Workspace` 时无论 `deletionPolicy` 均保留该 Namespace 且清理 `LocalQueue`）。仅集群管理员可设置，Tier 1 平台管理员会被 `workspace-adopt-scope-policy` 拒绝 |
| `suspend` | `false` | `ResourceQuota` 写 `pods: "0"`，所有 `ClusterQueue` 设 `stopPolicy: Hold`，不删除存储 |
| `resourcePools` | 空 | 非空时校验池存在（否则 `Ready=False`），并把 `ClusterQueue` 收窄到这些池的 Flavor |
| `storagePools` | 空 | 非空时通过 `ResourceQuota` 把其他 StorageClass 的 PVC 数置 0 |
| `quota.maxPods` | `0` | `0` 表示不限 |
| `quota.maxCPU` / `maxMemory` | 空 | 可选，写入原生 `ResourceQuota`；`Optional` 模式下建议设置 |
| `quota.maxGPUs` | 空 | 可选，非空时写入原生 `ResourceQuota` 的 `requests.nvidia.com/gpu`（`0` 禁卡；Kueue 模式下保持留空） |
| `quota.maxStorage` | 空 | 写入 `requests.storage` |
| `quota.storageClasses[]` | 空 | 按 StorageClass 限制 `requests.storage` 与 `persistentvolumeclaims` |
| `compute.guarantees[]` | 空 | 按 (`gpuModel`,`rdma`) 声明保底、借用上限、出借上限 |
| `compute.spot` | 默认启用 | 潮汐/云上 Spot 溢出与按族借用上限 |
| `compute.subQueues[]` | 空 | 额外的 `LocalQueue`/`ClusterQueue` 通道 |
| `network.isolateCrossWorkspace` | `true` | 阻断跨 Workspace / 跨隔离 Namespace 东西向流量 |
| `network.egressMode` | `AllowAll` | `DenyAll` 时 `egressAllowCIDRs`/`egressAllowDomains` 必须为空 |
| `network.egressAllowDomains` | 空 | 仅 Cilium 环境生效（FQDN 策略） |
| `network.egressDenyCIDRs` | 空 | 优先级高于放行 |
| `network.gatewayAccessMode` | `Shared` | `Dedicated` 时只接受带 `gateway.scclabs.dev/workspace=<name>` 的网关 Pod |
| `registry.*` | 见 [部署指南](./deployment.md) | Harbor 项目、配额、所有权与 OIDC 管理组 |
| `trashRetention` | 平台配置 | 写入 Namespace 注解，供存储接口读取 |
| `deletionPolicy` | `Retain` | `Delete` 时连同 Namespace 销毁（被纳管的存量 Namespace 除外） |

`status` 字段：

| 字段 | 含义 |
| --- | --- |
| `phase` | `Running` / `Suspended` / `Failed` |
| `namespace` / `clusterQueue` / `localQueue` | 实际 Namespace 与默认队列（`<ns>-ondemand` / `ondemand`） |
| `queues[]` | 每个 LocalQueue 的 `name`、`queueClass`、`clusterQueue`、`state`（`Open` / `Suspended`） |
| `allocatedGPUs` | 运行中非 Spot 负载按硬件族的卡数 |
| `registry` | 非敏感连接信息（`phase`、`project`、`projectID`、`ociPrefix`、`publicOciPrefix`、`consoleURL`、`apiURL`、`pullSecret`、`pushSecret`、`storageQuotaBytes`） |
| `observability` | `metricsURL`（`<gateway>/ns/<ns>/prometheus`）与 `grafanaURL` |
| `conditions` | `Ready`、`NamespaceReady`、`QuotaReady`、`NetworkIsolationReady`、`QueuesProjected`、`RegistryReady` |

---

## 存量 Namespace 模块化 CRD

面向已有业务 Namespace（运行 Ray / Kubeflow / Argo / vLLM 等负载），无需创建 `Workspace` 即可按需独立挂载以下能力：

### NamespaceNetwork（`nsnet`，Cluster）

与目标 Namespace 同名（1:1）。复用 `WorkspaceNetworkSpec`（`gatewayAccessMode` 由 CEL 限定仅支持 `Shared`），并新增 `ingressAllowNamespaces`（最多 64 项）放行指定业务 Namespace 主动入站访问。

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
  gatewayAccessMode: Shared         # 仅支持 Shared
  ingressAllowNamespaces: [monitoring, ingress-nginx]
```

- **灰度建议**：开启隔离后入口变为白名单（同 NS + `systemNamespaces` + 沙箱 + 网关 + `ingressAllowNamespaces`）。建议先设 `isolateCrossWorkspace: false` 收紧出口 → 梳理入口依赖写入 `ingressAllowNamespaces` → 再将 `isolateCrossWorkspace` 改为 `true`。
- **写入物**：`NetworkPolicy/namespace-network`、（存在 Cilium 时）`CiliumNetworkPolicy/namespace-network-egress`、Namespace 标签 `workspace.scclabs.dev/network-isolated: "true"`。同样受平台 `network.intranetCIDRs` / `nodeCIDRs` / `deniedNodePorts` 等全局出口护栏约束。

### NamespaceQuota（`nsquota`，Cluster）

与目标 Namespace 同名（1:1），渲染独立 `ResourceQuota/namespace-quota`（可与用户自有 `ResourceQuota` 叠加生效；不注入平台 `defaultQuota` 的对象计数限制，避免对存量 Namespace 产生意外限制）。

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

与目标 Namespace 同名（1:1），声明式管理该 Namespace 的 Tier 2 租户账号（SA 命名为 `wsn-<ns>-<subject>`，位于 `workspace-accounts` 命名空间）。要求目标 Namespace 带有 `workspace.scclabs.dev/name` 或集群管理员显式打标的 `workspace.scclabs.dev/access-enabled=true`，否则置 `Ready=False (AccessNotEnabled)`；撤销该标签时控制器主动吊销全部已发放的 `wsn-*` 账号。

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: NamespaceAccess
metadata:
  name: team-alpha
spec:
  delegateIssuance: false           # true 时允许本 NS role=admin 账号在 workspace-accounts 仅对本 NS 的 wsn-* SA 签发 Token
  subjects:
    - name: alice
      role: runner                  # runner（默认）| admin | view
      suspended: false              # true 时删除 RoleBinding（立即 403）
      revokeNonce: 0                # 单调非递减（CEL 校验）；递增触发删建 SA 轮换 UID 吊销旧 JWT
    - name: ci-bot
      role: runner
```

`status.accounts[]` 返回每个主体的 `name`、`serviceAccount`（`wsn-<ns>-<subject>`）、`role`、`state`（`Active` / `Suspended`）、`observedRevokeNonce`。

### NamespaceRegistry（`nsreg`，Namespaced 单例）

每 Namespace 单例，CEL 强制 `metadata.name == "default"`。控制器按 `metadata.namespace` 自动计算项目名（`<harborProjectPrefix><namespace>`）和归属标签（`<clusterName>/<namespaceUID>`），仅在本 Namespace 内写 Secret（从不写入 `<ns>-build`）。Chart 已通过聚合 ClusterRole 授予 K8s 内置 `admin` / `view` 角色相应读写能力。

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: NamespaceRegistry
metadata:
  name: default
  namespace: team-alpha
spec:
  attachToDefaultSA: true           # 将 pull Secret 乐观锁追加到 default SA 的 imagePullSecrets（保留用户已有项）
  pushSecret: None                  # None（默认）| SameNamespace（写入本 NS，NS 内可读 Secret 者均可用）
  deletionPolicy: Retain            # Retain（默认）| Delete（仅删除空且归属本 NS 的项目）
```

`status` 复用 `WorkspaceRegistryStatus`（`phase` 为 `Ready` / `Conflict` / `Error` / `Disabled`）并含 `observedGeneration` 与 `conditions`。

### NamespaceObservability（`nsobs`，Namespaced 单例）

每 Namespace 单例，CEL 强制 `metadata.name == "default"`，`spec: {}`。从平台配置读取 `observability.metricsGatewayURL` 与 `grafanaURL`，返回本 Namespace 专属连接地址（`metricsURL: <metricsGatewayURL>/ns/<ns>/prometheus`）；未配置时 `status.phase: Disabled`。隔离由网关侧校验请求凭据完成。
