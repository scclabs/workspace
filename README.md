# workspace

`workspace` 是面向多租户 GPU/AI 集群的 Kubernetes Operator（API 组 `workspace.scclabs.dev/v1alpha1`，目标版本 `0.23.0`）。它遵循“物理供给与逻辑配额分离”与“模块化原子 CRD + 全家桶 Composite 控制器”的设计：`ResourcePool` 纯粹做物理硬件池划分与容量观测（节点上下线/排空交由外部系统），`Workspace` 提供全家桶租户边界（内部编排 `NamespaceNetwork` / `NamespaceQuota` / `NamespaceQueue` 等子资源），Kueue 负责 CPU / 内存 / GPU 配额与借用，`InstanceType` 提供硬件规格目录；同时提供 6 个模块化 `Namespace*` CRD，支持对存量 Namespace 按需叠加网络隔离、配额、Kueue 队列（含潮汐纯 `spot` 队列）、账号授权、Harbor 与监控发现。

## 核心能力与 CRD

| CRD | 简称 | 作用域 | 说明 |
| --- | --- | --- | --- |
| `InstanceType` | `it` | Cluster | 静态算力规格目录（CPU、内存、GPU、RDMA、nodeSelector、容忍度），支持按节点硬件自动切片 |
| `ResourcePool` | `rp` | Cluster | 物理硬件供给池、自定义污点权属、N+1 热备与动态容量/可回收 Spot 观测（节点上下线由外部控制） |
| `Workspace` | `ws` | Cluster | 全家桶租户边界（Composite）：Namespace（支持 `adoptExistingNamespace`）+ 自动下发 `NamespaceNetwork`/`NamespaceQuota`/`NamespaceQueue` + Harbor 项目 |
| `NamespaceNetwork` | `nsnet` | Cluster | 面向 Namespace（1:1 同名）的独立网络隔离与出口白名单 |
| `NamespaceQuota` | `nsquota` | Cluster | 面向 Namespace（1:1 同名）的独立 `ResourceQuota` 与存储池白名单 |
| `NamespaceQueue` | `nsqueue` | Cluster | 面向 Namespace（1:1 同名）的独立 Kueue 队列树（`ondemand`/`spot`/`subQueues`，支持潮汐集群纯 `spot` 默认队列） |
| `NamespaceAccess` | `nsacc` | Cluster | 面向已开放 Namespace 的声明式 Tier 2 账号授权、冻结与 `revokeNonce` 吊销 |
| `NamespaceRegistry` | `nsreg` | Namespaced | 每 Namespace 单例（`name: default`），租户自助开通同名 Harbor 项目与拉取凭据 |
| `NamespaceObservability` | `nsobs` | Namespaced | 每 Namespace 单例（`name: default`），暴露本 Namespace 专属 Prometheus / Grafana 查询地址 |

设计原则：

- **计算配额由 Kueue 托管**（`profile=ai`）；`profile=basic` 支持无 Kueue / 无 `ResourcePool` 的通用 Kubernetes 与开源 AI 训练/推理场景。
- **潮汐集群零感知分层**：不区分 `tidal` / `iaas-spot` 池类型；通过 `NamespaceQueue`（或平台全局 `compute.defaultOndemandEnabled=false`、`defaultQueue=spot`）实现“零保底、仅开 `spot` 队列、用户缺省提交落入 `spot`”，节点上下线由外部潮汐系统控制，Cohort 容量按 Ready 且未 Cordon 节点自动收敛。
- **租户强约束不依赖 Webhook，且 Webhook 零 CRD 查询**：`suspend`、存储池白名单、队列与零信任安全基线由 `ResourceQuota`、Kueue 与 `ValidatingAdmissionPolicy` 强制执行；Webhook 仅读取目标 Namespace 标签（`default-queue` / `default-instance-type` / `instance-type-policy`）完成注入，同时兼容 `Workspace` 与独立 `NamespaceQueue`。
- **模块化可裁剪**：支持通过 `--controllers` / `controllers.*` 仅启用所需控制器（共 8 个模块）并自动裁剪为最小 RBAC。

## 快速开始

前置条件：Kubernetes 1.30+；`profile=ai` 需 Kueue `v1beta2`（缺失时自动跳过队列投影），启用 Webhook 需 `cert-manager` 或提供 `webhook.caBundle`，可选 Cilium 与 Harbor。

```bash
# AI 平台全功能模式（默认 profile=ai）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --version 0.23.0 \
  --namespace workspace-system --create-namespace \
  --set harbor.url=https://harbor.example.com \
  --set harbor.clusterName=bz1-dev1 \
  --set harbor.existingSecret=workspace-harbor \
  --set webhook.enabled=true --set certManager.enabled=true

# 通用 K8s + 开源训练/推理模式（profile=basic：无 Kueue/ResourcePool/DevBox 依赖）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --version 0.23.0 \
  --namespace workspace-system --create-namespace \
  --set profile=basic --set webhook.enabled=true --set certManager.enabled=true
```

验证安装：

```bash
kubectl -n workspace-system get deploy,pod
kubectl get crd | grep workspace.scclabs.dev
kubectl get it,rp,ws
kubectl get nsnet,nsquota,nsqueue,nsacc
```

## 文档索引

| 文档 | 内容 |
| --- | --- |
| [架构与调度](./docs/architecture.md) | 四层职责、Composite 控制器数据流、存量 Namespace 模块化架构、PriorityClass、Kueue 队列与潮汐纯 Spot 调度 |
| [CRD 参考](./docs/crd.md) | `InstanceType`、`ResourcePool`、`Workspace` 及 6 个 `Namespace*` CRD 字段、示例与状态说明 |
| [部署与配置](./docs/deployment.md) | 前置条件、Helm 参数、Manager 启动参数、`workspace-platform` 配置、Harbor 集成与本地部署 |
| [工作负载接入与安全](./docs/security.md) | 规格/队列/RDMA 接入、Namespace 标签模型、零信任 VAP、`kubectl-ws` 与 Tier 1/2 身份管理 |
| [观测、运维与排查](./docs/operations.md) | Prometheus 指标、常用巡检命令、0.21.0 → 0.23.0 升级说明与常见故障排查 |
| [开发、校验与发布](./docs/development.md) | 仓库目录结构、开发红线、本地单测/Lint/Helm 校验与 CI 发布流程 |
| [0.23.0 简化与模块化设计方案](./docs/design/resourcepool-queue-simplification-plan.md) | `ResourcePool` 极简收敛、`NamespaceQueue` 拆分与 `Workspace` Composite 重构设计记录 |
