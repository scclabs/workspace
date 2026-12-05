# workspace

`workspace` 是面向多租户 GPU/AI 集群的 Kubernetes Operator（API 组 `workspace.scclabs.dev/v1alpha1`，目标版本 `0.21.0`）。它遵循“物理供给与逻辑配额分离”的设计：`ResourcePool` 管理物理节点，`Workspace` 提供全家桶租户边界，Kueue 负责 CPU / 内存 / GPU 配额与借用，`InstanceType` 提供硬件规格目录；同时提供 5 个模块化 `Namespace*` CRD，支持对存量 Namespace 按需叠加网络隔离、配额、账号授权、Harbor 与监控发现。

## 核心能力与 CRD

| CRD | 简称 | 作用域 | 说明 |
| --- | --- | --- | --- |
| `InstanceType` | `it` | Cluster | 静态算力规格目录（CPU、内存、GPU、RDMA、nodeSelector、容忍度），支持按节点硬件自动切片 |
| `ResourcePool` | `rp` | Cluster | 物理节点供给池（`ondemand` / `tidal` / `iaas-spot`）、污点管理、潮汐状态机与 N+1 热备 |
| `Workspace` | `ws` | Cluster | 全家桶租户边界：Namespace（支持 `adoptExistingNamespace`）、配额、网络隔离、Kueue 队列、Harbor 项目 |
| `NamespaceNetwork` | `nsnet` | Cluster | 面向存量 Namespace（1:1 同名）的独立网络隔离与出口白名单 |
| `NamespaceQuota` | `nsquota` | Cluster | 面向存量 Namespace（1:1 同名）的独立 `ResourceQuota` 与存储池白名单 |
| `NamespaceAccess` | `nsacc` | Cluster | 面向已开放 Namespace 的声明式 Tier 2 账号授权、冻结与 `revokeNonce` 吊销 |
| `NamespaceRegistry` | `nsreg` | Namespaced | 每 Namespace 单例（`name: default`），租户自助开通同名 Harbor 项目与拉取凭据 |
| `NamespaceObservability` | `nsobs` | Namespaced | 每 Namespace 单例（`name: default`），暴露本 Namespace 专属 Prometheus / Grafana 查询地址 |

设计原则：

- **计算配额由 Kueue 托管**（`profile=ai`）；`profile=basic` 支持无 Kueue / 无 `ResourcePool` 的通用 Kubernetes 与开源 AI 训练/推理场景。
- **租户强约束不依赖 Webhook**：`suspend`、存储池白名单、队列与零信任安全基线由 `ResourceQuota`、Kueue 与 `ValidatingAdmissionPolicy` 强制执行。
- **模块化可裁剪**：支持通过 `--controllers` / `controllers.*` 仅启用所需控制器并自动裁剪为最小 RBAC。

## 快速开始

前置条件：Kubernetes 1.30+；`profile=ai` 需 Kueue `v1beta2`（缺失时自动跳过队列投影），启用 Webhook 需 `cert-manager` 或提供 `webhook.caBundle`，可选 Cilium 与 Harbor。

```bash
# AI 平台全功能模式（默认 profile=ai）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --version 0.22.0 \
  --namespace workspace-system --create-namespace \
  --set harbor.url=https://harbor.example.com \
  --set harbor.clusterName=bz1-dev1 \
  --set harbor.existingSecret=workspace-harbor \
  --set webhook.enabled=true --set certManager.enabled=true

# 通用 K8s + 开源训练/推理模式（profile=basic：无 Kueue/ResourcePool/DevBox 依赖）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --version 0.22.0 \
  --namespace workspace-system --create-namespace \
  --set profile=basic --set webhook.enabled=true --set certManager.enabled=true
```

验证安装：

```bash
kubectl -n workspace-system get deploy,pod
kubectl get crd | grep workspace.scclabs.dev
kubectl get it,rp,ws
kubectl get nsnet,nsquota,nsacc
```

## 文档索引

| 文档 | 内容 |
| --- | --- |
| [架构与调度](./docs/architecture.md) | 四层职责、控制器数据流、存量 Namespace 模块化架构、PriorityClass、Kueue 队列与潮汐/Spot 调度 |
| [CRD 参考](./docs/crd.md) | `InstanceType`、`ResourcePool`、`Workspace` 及 5 个 `Namespace*` CRD 字段、示例与状态说明 |
| [部署与配置](./docs/deployment.md) | 前置条件、Helm 参数、Manager 启动参数、`workspace-platform` 配置、Harbor 集成与本地部署 |
| [工作负载接入与安全](./docs/security.md) | 规格/队列/RDMA 接入、存量 Namespace 护栏标签、零信任 VAP、`kubectl-ws` 与 Tier 1/2 身份管理 |
| [观测、运维与排查](./docs/operations.md) | Prometheus 指标、常用巡检命令、0.20.x → 0.21.0 升级说明与常见故障排查 |
| [开发、校验与发布](./docs/development.md) | 仓库目录结构、开发红线、本地单测/Lint/Helm 校验与 CI 发布流程 |
