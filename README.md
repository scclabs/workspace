# workspace

`workspace` 是面向多租户 GPU/AI 集群的 Kubernetes Operator（API 组 `workspace.scclabs.dev/v1alpha1`）。它遵循“物理供给与逻辑配额分离”、“核心零外部耦合 + 按需解耦集成（`integrations.*`）”以及“4 个核心 CRD + 单一 `Workspace` 按需模块化编排”的设计：`ResourcePool` 纯粹做物理硬件池划分、拓扑声明（TAS）与容量/分桶槽位观测（节点上下线/排空交由外部系统）；`Workspace` 是唯一的租户治理入口，按需启用 `spec.network`、`spec.quota`、`spec.compute`（三层正交队列：`reserved` 预付费包 / `ondemand` 后付费按量 / `spot` 抢占式）、`spec.storagePools`（StorageClass 白名单）、`spec.syncSharedResources` 与 `spec.enforceSecurityPolicy`，同时支持新建托管 Namespace 与非侵入式纳管存量 Namespace（`adoptExistingNamespace: true`）；`InstanceType` 提供多厂商 GPU 与受控 MIG 规格目录；`WorkspaceTemplate` 作为 Tier 0 预置模板在创建期一次性物化到 `Workspace.spec`。租户访问控制采用**纯 `client-go` 零 CRD 原生方案**（`pkg/access` Go SDK 与 `kubectl-ws` 零 `controller-runtime` 依赖，直接编排标准 `ServiceAccount` / `RoleBinding` / `TokenRequest`，支持 SA 与 OIDC `User`/`Group` 及 TTL）。

## 核心能力与 CRD

| CRD | 简称 | 作用域 | 说明 |
| --- | --- | --- | --- |
| `InstanceType` | `it` | Cluster | 静态算力规格目录（CPU、内存、多厂商 GPU / 受控 MIG、受限白名单 RDMA 注解、nodeSelector、容忍度；Tier 0 可写） |
| `ResourcePool` | `rp` | Cluster | 物理硬件供给池、自定义污点权属、N+1 热备、Kueue TAS 拓扑声明（`topologyLevels`/`topologyName`）与动态容量/`freeGPUBuckets` 观测（Tier 0 可写） |
| `Workspace` | `ws` | Cluster | 统一租户治理边界：Namespace（`spec.namespace` 不可变，支持 `adoptExistingNamespace`、`namespaceMetadata`、`expiresAt`）+ 按需模块 `network` / `quota` / `compute`（`reserved`/`ondemand`/`spot` 三层队列） / `storagePools` 白名单 + 共享资源同步 + 原生 Tier 2 RBAC 过期清理与冻结 |
| `WorkspaceTemplate` | `wst` | Cluster | Tier 0 预置模板（`spec.defaults.{network,quota,compute,registry,storagePools,resourcePools,agentAccess,deletionProtection,lifecycle}`），由 `WorkspaceMutator`（及控制器兜底）在创建期一次性物化至 `Workspace.spec`（Tier 1 只读） |

设计原则：

- **核心零外部耦合，外部与兄弟集成按需启用（`integrations.*`）**：默认 `helm template` 渲染 **0 硬编码**任何兄弟项目（`imgbuild`、`observability`、`devbox`、`training`、`inference`、`overlayNRI`、`juicefsMask`、`gatewayAPI`）或第三方 AI 算子/CNI（`spiderpool`、`cilium`、`multus`、`kubeflow`、`ray`、`jobset`、`lws`、`agents`）；所有租户角色均采用 Kubernetes `ClusterRole` `aggregationRule` 架构；`pkg/` 公开契约层零反向导入 `internal/`。可选 Harbor 镜像仓采用独立异步 `WorkspaceRegistryReconciler`（默认关闭）。内部全栈生态部署可通过 `-f charts/workspace/presets/scclabs-ecosystem-values.yaml` 一键叠加完整保护前缀、保留 Secret 与集成开关。
- **计算配额由 Kueue 托管**（`kueue.enabled=true`，集群缺失 Kueue `v1beta2` 时运行时自动跳过），支持共享弹性队列（默认 `sharedElasticClusterQueue: true`）、分级部门 Cohort、Fair Sharing、`Hold`/`HoldAndDrain` 暂停、工作负载最大执行时长与拓扑感知调度（TAS）；4 个标准 `PriorityClass`（`ws-serving`/`ws-interactive`/`ws-batch`/`ws-spot`）由 Helm 静态渲染（`priorityClasses.enabled=true`），不依赖 `resourcePool` 控制器开关；无 Kueue / 无 `ResourcePool` 的通用 Kubernetes 场景可直接设置 `kueue.enabled=false`、`resourcePool.enabled=false`。
- **三层正交队列与潮汐集群零感知分层**：`Workspace.spec.compute` 提供 `reserved`（预付费包，`borrowingLimit=0` 绝不超支）、`ondemand`（后付费按量弹性，`nominalQuota=0`）与 `spot`（后付费抢占式，平台默认关闭按需开启）三层独立队列；`defaultQueue` 未显式指定时按 `reserved -> ondemand -> spot` 自动回退。
- **纵深零信任准入与万级规模三分架构**：Webhook 基于本地投影缓存 + SIEVE/`singleflight` 实现微秒级零 APIServer GET 准入，全部 VAP 与 Webhook 均加固删除中对象保护（仅放行纯 Finalizer 无变更清理）；支持 `global` / `workspace-shard` / `webhook`（专属最小权限只读 SA + HPA）三分控制面、1/S 服务端分片缓存、`ClusterTopologyIndex` 零 DeepCopy 索引与 `compact`/`summary`/`full` 三档 Prometheus 指标基数。租户镜像标签规范（`admissionPolicy.imagePolicy`）默认开启：缺省拒绝 `:latest` 与无 tag 镜像，`allowedRegistries` 留空由站点按需填充仓库白名单（`enabled=false` 可整体关闭，灰度期可设 `actions={Warn,Audit}`）。
- **最小权限 RBAC**：默认关闭跨命名空间 Secret 同步与 Harbor 镜像仓（`sync.secrets.enabled` 未配置、无 `sharedResources.secrets` 且 `registry.enabled=false` 时零集群级 `secrets` 写权限，独立 Webhook SA 仅获 `secrets: [get]` 且无 `list`/`watch`）；`leader-election-role` 仅保留 `coordination.k8s.io/leases` 与 `events`；`workspace-external-runner` 交互式 `pods/exec`/`attach`/`portforward` 默认关闭（受 `rbac.allowRunnerPodExec` 管控，缺省继承 `rbac.allowMemberPodExec`，两者均需显式开启）。
- **多厂商加速卡与受控 MIG**：除 `nvidia.com/gpu` 外支持配置 `gpu.resourceNames`（如 `amd.com/gpu`、`huawei.com/Ascend910`），并支持通过 `gpu.allowMIGInstanceTypes` + Webhook 防伪印章安全放行管理员预置 MIG 规格。
- **全链路可观测与一致门禁**：提供全量 Prometheus 指标（含 `workspace_compute_gpu_seconds_total` 与 `workspace_platform_config_valid`）、可选 `PrometheusRule` 告警、Kubernetes `Event` 与纯 `client-go` 的 `kubectl-ws`（`capacity`/`status`/`doctor`/`simulate`/`dry-run`/`audit`/`suspend`/`resume`/`access`/`platform`/`version`/`completion`）。

## 快速开始

前置条件：Kubernetes 1.30+；启用队列调度需 Kueue v0.15+（推荐 v0.16+，验证基线 v0.18.1，仅支持 `kueue.x-k8s.io/v1beta2`，缺失时自动跳过队列投影），启用 Webhook 需 `cert-manager` 或提供 `webhook.caBundle`，可选 Cilium 与 Prometheus Operator。

```bash
# 核心多租户 GPU/AI 部署（外部/兄弟集成全部默认关闭，零外部耦合）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --namespace workspace-system --create-namespace \
  --set webhook.enabled=true --set certManager.enabled=true

# 内部 SCCLabs 全栈生态部署（叠加 sibling preset：imgbuild / observability / devbox / training / inference / spiderpool）
helm upgrade --install workspace ./charts/workspace \
  --namespace workspace-system --create-namespace \
  -f charts/workspace/presets/scclabs-ecosystem-values.yaml \
  --set webhook.enabled=true --set certManager.enabled=true

# 通用 K8s 模式（关闭 Kueue 与 ResourcePool 控制器）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --namespace workspace-system --create-namespace \
  --set kueue.enabled=false --set resourcePool.enabled=false \
  --set webhook.enabled=true --set certManager.enabled=true
```

验证安装：

```bash
kubectl -n workspace-system get deploy,sts,pod
kubectl get crd | grep workspace.scclabs.dev
kubectl get it,rp,ws,wst
kubectl ws doctor
kubectl ws capacity
kubectl ws audit
```

## 文档索引

| 文档 | 内容 |
| --- | --- |
| [架构与调度](./docs/architecture.md) | 四层职责、解耦 `integrations.*` 架构、控制器拓扑、模板物化、共享弹性队列、分级 Cohort、Fair Sharing、TAS、StatefulSet 分片与 Webhook 弹性分离 |
| [CRD 参考](./docs/crd.md) | `InstanceType`、`ResourcePool`、`Workspace`、`WorkspaceTemplate` 4 个 CRD 字段、示例与状态说明 |
| [部署与配置](./docs/deployment.md) | 前置条件、Helm 参数（含 `integrations.*`、`presets/`、最小 RBAC、`priorityClasses`、`manager.sharding`、`webhook.deployment.dedicated`）、聚合 RBAC、Manager 参数与 `workspace-platform` 配置 |
| [工作负载接入与安全](./docs/security.md) | 规格/队列/RDMA/MIG/多厂商 GPU 接入、Namespace 标签模型、零信任 VAP、`kubectl-ws` 与 Tier 0/1/2 身份管理 |
| [观测、运维与排查](./docs/operations.md) | 全量 Prometheus 指标、`PrometheusRule` 告警、大规模调优与分片、Kubernetes Events、`kubectl-ws` 运维巡检/`simulate`/`dry-run`/`audit`、升级说明与故障排查 |
| [开发、校验与发布](./docs/development.md) | 仓库目录结构、开发红线、本地单测/Lint/Helm/一致性门禁校验与 CI 发布流程 |
