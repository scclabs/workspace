# workspace

`workspace` 是面向多租户 GPU/AI 集群的 Kubernetes Operator（`workspace.scclabs.dev/v1alpha1`），遵循“物理供给（`ResourcePool`）与逻辑配额（Kueue `ClusterQueue` / `Cohort`）彻底解耦”的第一性原理设计：以 `Workspace` 为唯一租户隔离边界，自动维护 1:1（或带前缀的）命名空间、按需非计算型 `ResourceQuota`（仅管理存储配额与 `suspend` 冻结，不创建 `LimitRange`）、`CiliumNetworkPolicy` / `NetworkPolicy` 网络隔离与 Kueue 队列瀑布流。

## 文档导航

- [架构与核心设计](docs/architecture.md)：正交分层模型、4 个控制器协作数据流、N+1 热备不变量、5 级 `PriorityClass` 与 `-100` 防踩踏红线、昼夜潮汐状态机、Spot 三层瀑布流与标签/污点规范。
- [CRD 与工作负载使用指南](docs/crd-usage.md)：`InstanceType`（`it`）、`ResourcePool`（`rp`）、`Workspace`（`ws`）完整示例、Pod/Job 接入方式、可选全局平台配置 `workspace-platform` 及运维检查命令。
- 示例清单：[config/samples/](config/samples/) | Helm Chart：[charts/workspace/](charts/workspace/)

## 控制器与 Webhook

- **WorkspaceReconciler**：调谐集群作用域的 `Workspace`（简称 `ws`），负责维护租户命名空间（含 `PodSecurity` 标签）、按需非算力 `ResourceQuota`（不限制 CPU/内存/GPU，不创建 `LimitRange`）、网络隔离（优先 `CiliumNetworkPolicy`，缺失时自动回退标准 `NetworkPolicy`）以及 Kueue 队列树（`ondemand`、`spot` 瀑布流与自定义 `subQueues`，仅支持 Kueue `v1beta2`）。`spec.resourcePools` 通过收窄 ClusterQueue 的 Flavor 生效，`spec.storagePools` 通过 ResourceQuota 把其他 StorageClass 的 PVC 数置 0 生效，均不依赖 Webhook。
- **ResourcePoolReconciler**：将物理节点划分至不同供给层（`ondemand`、`tidal`、`iaas-spot`，简称 `rp`），执行基于权属注解与 Finalizer 的安全污点同步、昼夜潮汐排空状态机（`Online -> PreDrain -> Draining -> Drained -> Offline`）、N+1 热备扣减（`status.hotSpareGPU`）、可抢占 Spot 卡数统计（`status.reclaimableSpotGPU`）与单节点离散槽位（`status.nodeSlots`）。
- **CohortProjectionReconciler**：聚合全集群节点、`ResourcePool` 与 `Workspace` 保底配额，校验 N+1 热备安全不变量并单点投影 Kueue `ResourceFlavor` 与统一根 `Cohort`（`root-gpu-pool`）。
- **NodeHardwareProbeReconciler**：探测工作节点硬件规格并打上标准化标签（`workspace.scclabs.dev/gpu-model`、`rdma`、`provisioning`），在 Manager 启动时创建 5 级标准 `PriorityClass`（`kp-infer-high`、`kp-devbox`、`kp-train`、`kp-tidal-batch`、`kp-spot-opportunistic`），为未纳管节点合成 `elastic-*` 资源池，并按需创建初始切片 `InstanceType`（不覆盖管理员手工修改）。
- **InstanceType**：`InstanceType`（简称 `it`）是纯静态目录，无控制器与 status，规格由 CRD 的 CEL 规则在准入时校验。
- **可选准入 Webhook**（`--enable-webhook`）：依据 `workspace.scclabs.dev/instance-type` 自动填充 Pod 资源请求、节点选择器、容忍度、GPU `runtimeClassName` 与默认队列标签。`/dev/shm` 由工作负载自行声明（如 DevBox `spec.shmSizePercent`），不属于规格。Workspace 策略不依赖准入校验。
- **DevBox 准入策略**（Helm，默认开启）：`ValidatingAdmissionPolicy` 要求租户命名空间中的 `DevBox` 声明 InstanceType 与 Kueue 队列。

## 开发与校验

```bash
make manifests generate fmt vet
make lint
make test
make helm-lint
```
