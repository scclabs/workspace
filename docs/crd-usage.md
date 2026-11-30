# CRD 与工作负载使用指南

本文档提供三个集群级 CRD（`InstanceType`、`ResourcePool`、`Workspace`）、租户工作负载接入方式以及可选全局平台配置 `ConfigMap` 的完整示例与字段说明。

- 架构原理与调度机制详见 [架构与核心设计](./architecture.md)。
- CRD Go 定义位于 [api/v1alpha1/](../api/v1alpha1/)，示例清单位于 [config/samples/](../config/samples/)。

---

## 1. `InstanceType`（简称 `it`，集群级）

`InstanceType` 定义平台对外暴露的硬件规格目录（CPU、内存、GPU、RDMA、`/dev/shm`、节点选择器与容忍度）。

### 自动生成与手动定制

- `NodeHardwareProbeReconciler` 发现新计算节点后，会扣除系统预留（默认 `2C / 16Gi`）并按整机卡数自动创建初始 `InstanceType`（例如 `gpu-5090-rdma-1x/2x/4x/8x` 及 CPU 阶梯规格）。
- **不覆盖原则**：控制器仅创建尚不存在的 `InstanceType`，管理员可以安全修改已生成的规格或创建自定义规格。

### 示例 YAML

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: InstanceType
metadata:
  name: h800-rdma-4gpu
spec:
  displayName: "4×H800 RDMA (56C / 480Gi)"
  cpu: 56                         # 必填，整数核心数（>= 1）
  memory: 480Gi                   # 必填，Kubernetes Quantity 或字节数
  gpu: 4                          # 可选，GPU 卡数（0 或省略表示纯 CPU）
  gpuType: H800                   # 可选，GPU 卡数 > 0 时指定卡型号
  gpuMemoryGiB: 80                # 可选，单卡显存（GiB）
  ephemeralStorage: 1Ti           # 可选，本地临时盘上限
  systemDiskGiB: 100              # 可选，交互式开发容器系统盘建议大小（GiB）
  sharedMemory: 256Gi             # 可选，Webhook 自动挂载的 /dev/shm 内存盘大小
  rdma: true                      # 可选，为 true 时请求 rdma/hca: 1
  nodeSelector:
    workspace.scclabs.dev/gpu-model: h800
    workspace.scclabs.dev/rdma: "true"
  toleration:
    key: nvidia.com/gpu
    operator: Exists              # Equal | Exists
    effect: NoSchedule            # NoSchedule | PreferNoSchedule | NoExecute
```

### 状态查看

```bash
kubectl get it
# NAME               DISPLAY                                        CPU   MEMORY   GPU   GPUTYPE                   PHASE
# gpu-5090-rdma-1x   1×NVIDIA-GeForce-RTX-5090 RDMA (15C / 123Gi)   15    123Gi    1     NVIDIA-GeForce-RTX-5090   Ready
```

`status.phase` 为 `Ready` 表示规格合法；若内存/临时盘/`sharedMemory` 格式非法，或 `gpu == 0` 却填写了 `gpuType`，状态会标记为 `Invalid` 并在 `Valid` Condition 中给出原因。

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
  rdmaEnabled: true
  provisioning: ondemand          # ondemand | tidal | iaas-spot | shared-devbox
  hotSpareNodes: 1                # 预留 1 台整机热备，从可售弹性余量中扣除
  instanceTypes:
    - h800-rdma-1gpu
    - h800-rdma-4gpu
    - h800-rdma-8gpu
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
  rdmaEnabled: true
  provisioning: tidal
  taints:
    - key: workspace.scclabs.dev/tidal
      value: "true"
      effect: NoSchedule
  availability:
    kind: Tidal                   # AlwaysOn (默认) | Tidal
    desiredState: Auto            # Auto（Cron 驱动）| Online | Drain | Offline（外部强控覆盖）
    timezone: Asia/Shanghai
    onlineCron: "0 21 * * *"      # 每晚 21:00 上线
    drainStartCron: "30 7 * * *"  # 次日 07:30 进入排空
    offlineCron: "0 8 * * *"      # 次日 08:00 交还下线
    preDrainSeconds: 900          # 前 15 分钟仅停收新任务、不驱逐在跑任务
    gracePeriodSeconds: 900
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
  rdmaEnabled: true
  provisioning: iaas-spot
  iaasCapGPUs: 64                 # 向 Kueue 声明的最大云上弹性 Spot 卡数上限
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

`Workspace` 是平台唯一租户边界，控制器自动创建并维护对应 Namespace、网络隔离、按需非算力配额、共享存储卷与 Kueue 队列树。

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
  resourcePools: []
  storagePools:
    - shared-vast-cs

  # 1) 按需保底与弹性借用配额（投影为 Kueue ClusterQueue "<ns>-ondemand"）
  computeQuotas:
    - gpuModel: 5090
      rdma: true
      guaranteedGPUs: 8           # 保底卡数（NominalQuota），随时可夺回
      borrowLimitGPUs: 8          # 额外借用上限；省略(nil)=不限，0=禁止借用
      # lendingLimitGPUs: 0       # 可选；省略(nil)=空闲保底全额出借，0=独占绝不出借

  # 2) Spot 三层瀑布流队列（投影为 "<ns>-spot"）
  spotQuota:
    enabled: true                 # 默认 true
    allowTidal: true              # 默认 true，允许使用 *-tidal 潮汐池
    allowIaaSSpot: false          # 默认 false，开启后允许溢出至 *-iaas-spot 云池
    borrowLimitByFlavor:
      5090-rdma: 16               # 限制 Spot 队列同时借用的最大卡数（按硬件族 key）

  # 3) 可选自定义子队列（除 ondemand / spot 外的额外隔离通道）
  subQueues:
    - name: eval
      displayName: "模型评测队列"
      queueClass: OnDemand        # OnDemand | Spot
      borrowLimitByFlavor:
        5090-rdma: 4

  # 4) 非算力命名空间配额（仅设置任意一项或 suspend=true 时才会创建 ResourceQuota）
  quota:
    maxPods: 128
    maxStorageGiB: 4096
    maxDedicatedGateways: 2       # 0=不限，-1=禁止创建独立网关
    storageClasses:
      - storageClassName: shared-vast-cs
        storage: 2Ti
        volumes: 10

  # 5) 命名空间内自动创建的 RWX 共享盘（PVC 名固定为 workspace-shared）
  sharedVolume:
    enabled: true
    size: 500Gi
    storageClassName: shared-vast-cs

  # 6) 网络隔离策略（集群有 Cilium 时优先渲染 CiliumNetworkPolicy，否则自动回退 NetworkPolicy）
  network:
    isolateCrossWorkspace: true   # 默认 true，阻断跨 Workspace 东西向访问
    egressMode: Allowlist         # AllowAll (默认) | Allowlist | Blocklist | DenyAll
    egressAllowDomains:
      - "*.huggingface.co"
      - "pypi.org"
    egressAllowCIDRs:
      - "10.20.0.0/16"
    egressDenyCIDRs: []
    gatewayAccessMode: Shared     # Shared (默认) | Dedicated

  trashRetention: 168h            # 传播到 Namespace 与共享 PVC 的回收站保留期注解
  deletionPolicy: Retain          # Retain（默认，删除 WS 时保留 Namespace）| Delete（连同 Namespace 销毁）
```

### 查看租户与队列状态

```bash
kubectl get ws team-llm
kubectl get ws team-llm -o jsonpath='{.status.queues}' | jq .
# 输出每个队列（ondemand / spot / eval）的 state、runningJobs、pendingJobs、admittedGPU、admittedByFlavor
```

---

## 4. 在 Workspace 内提交工作负载

在租户命名空间（例如 `team-llm`）提交 Pod / Job / PyTorchJob 时：

1. **指定队列**：添加标签 `kueue.x-k8s.io/queue-name: ondemand | spot | <subQueue>`。
   - 若部署启用了 `--enable-webhook`，未声明队列标签的 Pod 会自动注入该 Workspace 的默认队列（`ondemand`）。
2. **指定硬件规格（可选，配合 `--enable-webhook`）**：添加标签或注解 `workspace.scclabs.dev/instance-type: <it-name>`。
   - `PodMutator` 会自动补齐首容器缺失的 `requests`/`limits`（含 `nvidia.com/gpu` 与 `rdma/hca`）、`nodeSelector`、`tolerations` 以及基于内存的 `/dev/shm` 空目录挂载。
   - `QuotaGuardValidator` 会在准入阶段拦截 `suspend: true` 的 Workspace、未授权的 `resourcePools` 与未授权的 `storagePools`。
3. **选择优先级**：按业务等级指定 `priorityClassName`（`kp-infer-high` / `kp-devbox` / `kp-train` / `kp-tidal-batch` / `kp-spot-opportunistic`）。
4. **挂载团队共享盘**：若开启了 `sharedVolume`，直接挂载 PVC `workspace-shared`。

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
        workspace.scclabs.dev/instance-type: gpu-5090-rdma-4x
    spec:
      priorityClassName: kp-train
      restartPolicy: Never
      containers:
        - name: trainer
          image: nvcr.io/nvidia/pytorch:24.07-py3
          command: ["torchrun", "train.py"]
          volumeMounts:
            - name: shared
              mountPath: /workspace/shared
      volumes:
        - name: shared
          persistentVolumeClaim:
            claimName: workspace-shared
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
      sharedMemoryPerGPU: 64Gi        # 每张 GPU 默认推荐的 /dev/shm 大小
    storage:
      defaultTrashRetention: 168h
      sharedVolume:
        enabled: false
        storageClassName: shared-vast-cs
        defaultSize: 100Gi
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
