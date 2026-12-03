# CRD 与工作负载使用指南

本文档提供三个集群级 CRD（`InstanceType`、`ResourcePool`、`Workspace`）、租户工作负载接入方式以及可选全局平台配置 `ConfigMap` 的完整示例与字段说明。

- 架构原理与调度机制详见 [架构与核心设计](./architecture.md)。
- CRD Go 定义位于 [api/v1alpha1/](../api/v1alpha1/)，示例清单位于 [config/samples/](../config/samples/)。

---

## 1. `InstanceType`（简称 `it`，集群级）

`InstanceType` 定义平台对外暴露的硬件规格目录（CPU、内存、GPU、RDMA、节点选择器与容忍度）。它是纯静态目录：没有控制器、没有 status，规格校验由 CRD 的 CEL 规则在准入时完成。

### 自动生成与手动定制

- `NodeHardwareProbeReconciler` 发现新计算节点后，会扣除系统预留（默认 `2C / 16Gi`）并按整机卡数自动创建初始 `InstanceType`（例如 `gpu-5090-1x/2x/4x/8x` 及 `cpu-8c32g` 等 CPU 阶梯规格）。
- **RDMA 只挂在满卡规格上**：只有整机满卡规格（如 `gpu-h800-8x`）会在 RDMA 节点上写入 `spec.rdma`，子切片规格（`1x/2x/4x`）不声明 RDMA，避免半卡负载占用整机 RDMA 设备。
- **多型号纯 CPU 集群开关**：在平台配置 `workspace-platform` 中设置 `instanceTypes.includeCPUModelInName: true` 时，若纯 CPU 节点带有 `workspace.scclabs.dev/cpu-model`、`node.kubernetes.io/cpu` 或 `scclabs.dev/cpu` 标签，自动生成的名称将包含归一化 CPU 型号（例如 `cpu-xeon-6530-8c32g`），并自动绑定对应 `spec.nodeSelector`。
- **不覆盖原则**：控制器仅创建尚不存在的 `InstanceType`，管理员可以安全修改已生成的规格或创建自定义规格。

> **从 0.10.x 升级**：`spec.rdma` 已从 bool 变为对象，自动生成的名称也不再带 `-rdma` 后缀。升级前（或升级后立即）请删除带 `rdma: true` 的存量 `InstanceType`（尤其是 `workspace.scclabs.dev/auto-managed: "true"` 的 `gpu-<型号>-rdma-*`）：旧的 bool 值无法解码进新的对象类型，会阻塞控制器的 `InstanceType` informer 缓存同步（Webhook 直接读 API，会对这些旧对象报错拒绝）；删除旧对象后，探测控制器会在启动（全量重放节点）或节点重调谐时自动按新规则重建。

### 示例 YAML

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: InstanceType
metadata:
  name: h800-rdma-4gpu
spec:
  displayName: "4×H800 RDMA (56C / 480Gi)"
  cpu: "56"                       # 必填，Kubernetes Quantity，必须大于 0
  memory: 480Gi                   # 必填，Kubernetes Quantity，必须大于 0
  gpu: 4                          # 可选，GPU 卡数（0 或省略表示纯 CPU）
  gpuModel: h800                  # 可选；gpu > 0 时必填，gpu == 0 时禁止填写
  ephemeralStorage: 1Ti           # 可选，本地临时盘上限
  rdma:                           # 可选，声明后 Pod 需显式设置 workspace.scclabs.dev/rdma=true 才注入
    mode: HostNetwork             # HostNetwork（缺省，RoCE 主机网络）| Multus（RoCE 二级 CNI）| IB
    resources:                    # 必填，至少一个正的扩展资源，禁止覆盖 cpu/memory/ephemeral-storage/nvidia.com/gpu
      rdma/hca: "1"
    # mode: Multus 时 annotations 必填；其他模式禁止填写
    # annotations:
    #   k8s.v1.cni.cncf.io/networks: kube-system/roce-net
  nodeSelector:
    workspace.scclabs.dev/gpu-model: h800
    workspace.scclabs.dev/rdma: "true"
  tolerations:
  - key: nvidia.com/gpu
    operator: Exists              # Equal | Exists
    effect: NoSchedule            # NoSchedule | PreferNoSchedule | NoExecute
```

### 查看目录

```bash
kubectl get it
# NAME           DISPLAY                                    CPU   MEMORY   GPU   GPUMODEL                 RDMA
# gpu-5090-1x    1×NVIDIA-GeForce-RTX-5090 (15C / 123Gi)    15    123Gi    1     NVIDIA-GeForce-RTX-5090
# gpu-h800-8x    8×NVIDIA-GeForce-RTX-5090 (125C / 990Gi)   125   990Gi    8     NVIDIA-GeForce-RTX-5090  HostNetwork
```

`cpu`/`memory` 必须为大于 0 的 Quantity；`gpuModel` 与 `gpu` 必须成对出现；`rdma.resources` 必须至少包含一个正的扩展资源。违反上述 CEL 规则的对象会在准入阶段被直接拒绝。

---

## 2. `ResourcePool`（简称 `rp`，集群级）

`ResourcePool` 是纯物理供给模型，管理一组物理节点的供给层级、污点、潮汐窗口、N+1 热备预留和单节点剩余槽位。

- 未声明归属的常规计算节点会由 `NodeHardwareProbeReconciler` 自动归组到 `elastic-<family>` 按需池；
- 需要**配置 N+1 热备、划分专属节点池、启用昼夜潮汐或接入云上 IaaS Spot** 时，可显式创建 `ResourcePool`。

### 场景 A：常驻按需池（带 N+1 整机热备）

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: ResourcePool
metadata:
  name: h800-rdma-ondemand
spec:
  displayName: H800 RDMA On-Demand Pool
  nodeSelector:
    workspace.scclabs.dev/gpu-model: h800
    workspace.scclabs.dev/rdma: "true"
  gpuModel: h800
  rdma: true
  provisioning: ondemand          # ondemand (默认) | tidal | iaas-spot
  hotSpareNodes: 1                # 预留 1 台整机热备，从可售弹性余量中扣除（仅 ondemand 允许）
```

### 场景 B：昼夜潮汐池（Tidal）

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: ResourcePool
metadata:
  name: night-tidal-h800
spec:
  displayName: Night Tidal H800 Pool
  nodeSelector:
    workload-tier: night-tidal
  gpuModel: h800
  rdma: true
  provisioning: tidal
  taints:
    - key: workspace.scclabs.dev/tidal
      value: "true"
      effect: NoSchedule
  tidal:                          # provisioning=tidal 时必填；其他层级禁止填写
    desiredState: Auto            # Auto（Cron 驱动）| Online | Drain | Offline（外部强控覆盖）
    timezone: Asia/Shanghai
    onlineCron: "0 21 * * *"      # 每晚 21:00 上线
    drainStartCron: "30 7 * * *"  # 次日 07:30 进入排空
    offlineCron: "0 8 * * *"      # 次日 08:00 交还下线
    preDrainSeconds: 900          # 前 15 分钟仅停收新任务、不驱逐在跑任务
```

### 场景 C：云上 IaaS Spot 扩容池

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: ResourcePool
metadata:
  name: cloud-iaas-h800
spec:
  displayName: Cloud Spot H800 Pool
  gpuModel: h800
  rdma: true
  provisioning: iaas-spot
  iaasSpot:                       # provisioning=iaas-spot 时必填；其他层级禁止填写
    capGPUs: 64                   # 向 Kueue 声明的最大云上弹性 Spot 卡数上限
    admissionCheck: kueue-provisioning
```

### 状态观测

```bash
kubectl get rp
# NAME                PROVISIONING   PHASE     NODES   HEALTHY   GPU   FREE   AGE
# elastic-5090-rdma   ondemand       Running   2       2         16    11     10m

# 查看 N+1 热备、可抢占 Spot 卡数、潮汐状态与单节点离散槽位
kubectl get rp elastic-5090-rdma -o yaml
```

关键状态字段：
- `status.totalGPU` / `allocatedGPU` / `freeGPU`：物理池总卡数、已分配卡数与可调度空闲卡数；
- `status.hotSpareGPU`：扣留的 N+1 热备 GPU 数；
- `status.reclaimableSpotGPU`：当前被低优 Spot/Tidal Pod 占用、可随时回收的 GPU 数；
- `status.nodeSlots`：逐节点汇报 `freeCPU` / `freeMemoryGiB` / `freeGPU` 及可回收 Spot 资源，避免多卡碎片导致前端虚报可启动实例数；
- `status.availabilityState` / `drainingWorkloads` / `nextTransitionAt`：潮汐池当前窗口状态、阻塞交还的活跃任务/卷挂载数与下次切换时间。

---

## 3. `Workspace`（简称 `ws`，集群级）

`Workspace` 是平台唯一租户边界，控制器自动创建并维护对应 Namespace、网络隔离、按需非算力配额与 Kueue 队列树（数据卷由独立存储接口管理）。

### 完整示例 YAML

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: Workspace
metadata:
  name: team-llm
spec:
  displayName: "LLM 研发团队"
  # namespace: custom-ns          # 可选；默认使用 <namespacePrefix> + metadata.name（默认 1:1）
  suspend: false                  # true 时：ResourceQuota 写 pods=0，Kueue ClusterQueue 设为 Hold

  # 允许使用的物理池与 StorageClass 白名单（留空表示不限制）
  # resourcePools：ClusterQueue 只保留所列池提供的 Flavor（保底硬件族始终保留）
  # storagePools：ResourceQuota 将其余 StorageClass 的 PVC 数置 0
  resourcePools: []
  storagePools:
    - shared-vast-cs

  # 1) Kueue 队列配置（可用 skip: compute: {} 全部省略）
  compute:
    # 1.1) 按需保底与弹性借用配额（投影为 Kueue ClusterQueue "<ns>-ondemand"）
    guarantees:
      - gpuModel: 5090
        rdma: true
        guaranteedGPUs: 8         # 保底卡数（NominalQuota），随时可夺回
        borrowLimitGPUs: 8        # 额外借用上限；省略(nil)=不限，0=禁止借用
        # lendingLimitGPUs: 0     # 可选；省略(nil)=空闲保底全额出借，0=独占绝不出借

    # 1.2) Spot 三层瀑布流队列（投影为 "<ns>-spot"）
    spot:
      enabled: true               # 默认 true
      allowTidal: true            # 默认 true，允许使用 *-tidal 潮汐池
      allowIaaSSpot: false        # 默认 false，开启后允许溢出至 *-iaas-spot 云池
      borrowLimitByFamily:
        5090-rdma: 16             # 限制 Spot 队列同时借用的最大卡数（按硬件族 key）

    # 1.3) 可选自定义子队列（除 ondemand / spot 外的额外隔离通道）
    subQueues:
      - name: eval                # 不能为 ondemand 或 spot
        queueClass: OnDemand      # OnDemand | Spot
        borrowLimitByFamily:
          5090-rdma: 4

  # 2) 非算力命名空间配额（仅设置任意一项或 suspend=true 时才会创建 ResourceQuota）
  quota:
    maxPods: 128
    maxStorage: 4Ti
    storageClasses:
      - storageClassName: shared-vast-cs
        storage: 2Ti
        volumes: 10

  # 3) 网络隔离策略（集群有 Cilium 时优先渲染 CiliumNetworkPolicy，否则自动回退 NetworkPolicy）
  network:
    isolateCrossWorkspace: true   # 默认 true，阻断跨 Workspace 东西向访问
    egressMode: Allowlist         # AllowAll (默认) | Allowlist | DenyAll
    egressAllowDomains:
      - "*.huggingface.co"
      - "pypi.org"
    egressAllowCIDRs:
      - "10.20.0.0/16"
    egressDenyCIDRs: []           # 即使 AllowAll 也可配置阻断网段
    gatewayAccessMode: Shared     # Shared (默认) | Dedicated

  trashRetention: 168h            # 传播到 Namespace 的回收站保留期注解
  deletionPolicy: Retain          # Retain（默认，删除 WS 时保留 Namespace）| Delete（连同 Namespace 销毁）
```

### 查看租户与队列状态

```bash
kubectl get ws team-llm
kubectl get ws team-llm -o jsonpath='{.status.queues}' | jq .
# 输出每个队列（ondemand / spot / eval）的 name、queueClass、clusterQueue 与 state（Open / Suspended）
# 运行中/排队的作业数请直接查看 Kueue：kubectl get clusterqueue <ns>-ondemand -o wide
```

### Harbor 镜像仓库（`spec.registry` / `status.registry`）

控制器配置了 `--harbor-url`（Helm `harbor.url`）后，每个 Workspace 自动对应一个 Harbor 私有 Project：

- **命名**：默认取 `status.namespace`（1:1，不加前缀）。`--harbor-project-prefix` 只用于兼容旧集群（例如 `ws-`）。`spec.registry.project` 可以在创建时显式指定，之后不可修改（包括从未设置改为设置、修改和删除）。`library`、`default`、`kube-*`、`kubeport-system` 以及平台公共项目（`--harbor-public-project`）为保留名，命中时进入 `Conflict`。
- **所有权**：创建 Project 时写入项目级标签 `scclabs.dev/owner=<clusterName>/<workspaceUID>`（`--harbor-cluster-name`）。如果同名 Project 已存在且标签不属于本 Workspace，默认**拒绝接管**：`status.registry.phase=Conflict`，`RegistryReady=False (RegistryConflict)`，不同步配额也不签发凭据，每 5 分钟重试一次。只有两种情况会自动认领无标签的 Project：本 Workspace 已持有该 Project 的托管 robot（从旧版本升级），或 `status.registry.projectID` 与之匹配（标签丢失）。
- **显式接管/共享**：`spec.registry.allowAdopt: true` 时，无标签的 Project 会被认领；属于其他 Workspace/集群的 Project 则只共享、不改标签，配额和删除仍由原所有者控制。
- **集群内凭据**：控制器使用双槽位 robot（`<project>-<cluster>-{pull,push}-{a,b}`）自动轮换。拉取凭据写入 `<ns>/workspace-registry-pull` 并挂到 `default` ServiceAccount；推送凭据写入 `<ns>-build/workspace-registry`，供 ImageBuild 使用。`spec.registry.enabled: false` 会吊销 robot 并删除这两个 Secret。
- **外部访问**：`status.registry` 只包含非敏感连接信息（`ociPrefix`、`consoleURL`、`apiURL`）。用户登录 Harbor 控制台后自行签发 Project robot，用于对接自有平台。
- **删除**：`spec.registry.deletionPolicy: Delete` 只删除本 Workspace 拥有的**空** Project。非空或共享的 Project 一律保留，不会阻塞 Workspace 删除。

```yaml
spec:
  registry:
    storageQuota: 200Gi        # 同步为 Harbor Project 存储配额（仅所有者同步）
    # project: legacy-team-llm # 可选：创建时指定，之后不可变
    # allowAdopt: true         # 可选：显式接管/共享已存在的 Project
```

> **升级提示（0.14.0）**：Chart 默认 `harbor.projectPrefix` 从 `ws-` 改为空。已有集群如果要继续使用 `ws-<ns>` 项目，需要显式设置 `harbor.projectPrefix: ws-`，imgbuild 的 `config.registryProjectPrefix` 也要设成同样的值。已经持有托管 robot 的旧项目会被自动认领。如果改为 1:1 命名，会新建 `<ns>` 项目，旧 `ws-<ns>` 中的镜像需要自行迁移。

**控制器凭据（推荐使用 system robot，而不是 Harbor admin）**：`harbor.existingSecret` 中的 `username`/`password` 可以是一个 system 级 robot（`robot$<name>`）。Harbor 要求父 robot 自身持有它签发出去的全部权限，因此至少需要：

| 范围 | 权限 |
| --- | --- |
| system（`namespace: /`） | `project:create,list`；`robot:create,delete,list,read`；`quota:read,update,list`；`label:create,read` |
| 全部 project（`namespace: *`） | `project:read,update,delete`；`label:create,list,read`；`robot:create,delete,list,read`；`repository:pull,push,list,read`；`member:create`（仅 OIDC 组绑定需要）；`quota:read` |

Harbor 对 robot 读取不存在的 Project 返回 `403` 而不是 `404`，控制器会用 `HEAD /projects?project_name=` 区分两种情况（0.14.1 起）。robot 过期后控制器会失去 Harbor 访问权限，请为它设置较长有效期或定期轮换。

---

## 4. 在 Workspace 内提交工作负载

在租户命名空间（例如 `team-llm`）提交 Pod / Job / PyTorchJob 时：

1. **指定队列**：添加标签 `kueue.x-k8s.io/queue-name: ondemand | spot | <subQueue>`。
   - 若部署启用了 `--enable-webhook`，未声明队列标签的 Pod 会自动注入该 Workspace 的默认队列（`ondemand`）。
2. **指定硬件规格（可选，配合 `--enable-webhook`）**：添加标签或注解 `workspace.scclabs.dev/instance-type: <it-name>`。
   - `PodMutator` 会自动补齐首容器缺失的 `requests`/`limits`（含 `nvidia.com/gpu`）、未声明资源的 InitContainer 的 CPU/内存（保持 `Guaranteed` QoS，不增加有效请求）、`nodeSelector`、`tolerations`，以及 NVIDIA GPU 规格下缺省的 `runtimeClassName: nvidia`。规格读取顺序为 Pod 标签优先、注解兜底。
   - Webhook 不挂载 `/dev/shm`：共享内存是工作负载的运行时偏好（按内存上限比例设置，如 DevBox `spec.shmSizePercent`，默认 50%），不属于硬件规格。
   - **RDMA 需要显式开启**：在满卡 RDMA 规格（`spec.rdma` 非空）上添加标签（或注解）`workspace.scclabs.dev/rdma: "true"`，Webhook 才会注入 `spec.rdma.resources`、`nodeSelector["workspace.scclabs.dev/rdma"]="true"`，并按模式追加网络设置：
     - `HostNetwork`（缺省）：开启 `hostNetwork: true`，并在未显式设置时把 `dnsPolicy` 设为 `ClusterFirstWithHostNet`；
     - `Multus`：合并 `spec.rdma.annotations`（如 `k8s.v1.cni.cncf.io/networks`），不开启 `hostNetwork`；
     - `IB`：只注入扩展资源与 `nodeSelector`。
   - 未设置或设为 `"false"` 时不注入任何 RDMA 配置；在无 `spec.rdma` 的子切片规格上设为 `"true"` 会被准入拒绝。
   - **DevBox 必填**：Helm 默认开启的 `ValidatingAdmissionPolicy` 要求租户命名空间中的 `DevBox` 同时声明 `workspace.scclabs.dev/instance-type` 与 `kueue.x-k8s.io/queue-name` 标签，缺任一项会被拒绝（`admissionPolicy.requireDevBoxInstanceTypeAndQueue=false` 可关闭）。
3. **选择优先级**：按业务等级指定 `priorityClassName`（`kp-infer-high` / `kp-devbox` / `kp-train` / `kp-tidal-batch` / `kp-spot-opportunistic`）。

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: train-demo
  namespace: team-llm
spec:
  template:
    metadata:
      labels:
        kueue.x-k8s.io/queue-name: ondemand
        workspace.scclabs.dev/instance-type: gpu-h800-8x
        workspace.scclabs.dev/rdma: "true"   # 可选，显式开启该规格的 RDMA 注入
    spec:
      priorityClassName: kp-train
      restartPolicy: Never
      containers:
        - name: trainer
          image: nvcr.io/nvidia/pytorch:24.07-py3
          command: ["torchrun", "train.py"]
```

---

## 5. 可选全局平台配置（`ConfigMap: workspace-platform`）

控制器从环境变量 `WORKSPACE_NAMESPACE`（默认 `workspace-system`）中读取名为 `workspace-platform` 的 ConfigMap（`data["config.yaml"]`）。**该 ConfigMap 完全可选**，不存在时自动使用内置默认值（定义见 [pkg/platform/config.go](../pkg/platform/config.go)）。

在 Helm Chart 中可通过 `platform.config` 字段渲染：

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: workspace-platform
  namespace: workspace-system
data:
  config.yaml: |
    namespacePrefix: ""               # 为空时 Workspace 与 Namespace 1:1 同名
    defaultHotSpareNodes: 1           # 按需物理池默认 N+1 热备节点数
    instanceTypes:
      reserved:
        cpu: "2"                      # 自动切片 InstanceType 时每节点预留系统 CPU
        memory: 16Gi                  # 自动切片 InstanceType 时每节点预留系统内存
      includeCPUModelInName: false    # 纯 CPU 多型号集群设为 true，名称将包含 CPU 型号并绑定 nodeSelector
      rdma:                           # 可选：自动合成满卡 RDMA 规格的默认设置
        mode: HostNetwork             # HostNetwork（缺省，RoCE）| Multus（RoCE 二级 CNI，annotations 必填）| IB
        resources: {}                 # 留空时从节点 Allocatable 自动探测 rdma/* 资源，兜底 rdma/hca: 1
        # annotations:                # mode: Multus 时必填，例如
        #   k8s.v1.cni.cncf.io/networks: kube-system/roce-net
    storage:
      defaultTrashRetention: 168h
    network:
      dnsNamespace: kube-system
      sandboxNamespace: agent-sandbox-system
      systemNamespaces:
        - ingress-nginx
        - kubeport-system
      allowedEgressNamespaces:
        - harbor
        - kubeport-system
      allowedEgressCIDRs:
        - "10.96.0.0/12"
    podSecurity:
      enforce: privileged
      audit: baseline
      warn: baseline
```

---

## 6. 常用运维检查命令

```bash
# 查看硬件规格、物理池与租户状态
kubectl get it,rp,ws

# 查看控制器自动维护的 5 级 PriorityClass
kubectl get priorityclass | grep kp-

# 查看控制器投影的 Kueue ResourceFlavor 与根 Cohort
kubectl get resourceflavors.kueue.x-k8s.io,cohorts.kueue.x-k8s.io

# 查看节点上的归一化硬件标签与自动池归属
kubectl get nodes -o custom-columns=\
NAME:.metadata.name,\
GPU:.metadata.labels.workspace\\.scclabs\\.dev/gpu-model,\
RDMA:.metadata.labels.workspace\\.scclabs\\.dev/rdma,\
PROV:.metadata.labels.workspace\\.scclabs\\.dev/provisioning,\
AUTOPOOL:.metadata.labels.workspace\\.scclabs\\.dev/auto-pool
```
