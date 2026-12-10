# workspace

`workspace` 是面向多租户 GPU/AI 集群的 Kubernetes Operator（API 组 `workspace.scclabs.dev/v1alpha1`，目标版本 `0.25.0`）。它遵循“物理供给与逻辑配额分离”、“核心零耦合 + 按需解耦集成（`integrations.*`）”以及“模块化原子 CRD + 全家桶 Composite 控制器”的设计：`ResourcePool` 纯粹做物理硬件池划分、拓扑声明（TAS）与容量/分桶槽位观测（节点上下线/排空交由外部系统），`Workspace` 提供全家桶租户边界（内部编排隔离的 `<ns>-build` 与 `NamespaceNetwork` / `NamespaceQuota` / `NamespaceQueue` / `NamespaceAccess` 子资源，支持生命周期 `expiresAt`、`namespaceMetadata` 与平台共享资源同步），Kueue 负责 CPU / 内存 / GPU 配额、分级 Cohort、Fair Sharing 与借用，`InstanceType` 提供多厂商 GPU 与受控 MIG 规格目录；同时提供 8 个模块化 `Namespace*` CRD，支持对存量 Namespace 按需叠加网络隔离（含出口白名单 `egressProfiles` / `injectProxy`）、配额（含 `LimitRange`）、Kueue 队列（含潮汐纯 `spot` 队列、最大执行时长、定时 `schedules` 与 `admissionChecks`）、账号授权（SA / OIDC `User` / `Group` 与 TTL）、Harbor、监控发现与 `NamespaceStorage` 存储声明（共享数据集 / 卷）。此外 `WorkspaceTemplate` 作为 Tier 0 预置模板统一收敛租户默认网络/配额/计算/存储与 `deletionProtection`/`lifecycle`。

## 核心能力与 CRD

| CRD | 简称 | 作用域 | 说明 |
| --- | --- | --- | --- |
| `InstanceType` | `it` | Cluster | 静态算力规格目录（CPU、内存、多厂商 GPU / 受控 MIG、受限白名单 RDMA 注解、nodeSelector、容忍度；Tier 0 可写） |
| `ResourcePool` | `rp` | Cluster | 物理硬件供给池、自定义污点权属、N+1 热备、Kueue TAS 拓扑声明（`topologyLevels`/`topologyName`）与动态容量/`freeGPUBuckets` 观测（Tier 0 可写） |
| `Workspace` | `ws` | Cluster | 全家桶租户边界（Composite）：Namespace（`spec.namespace` 不可变，支持 `adoptExistingNamespace`、`namespaceMetadata`、`expiresAt`、独立 `build-for` 构建命名空间）+ 自动下发 `NamespaceNetwork`/`NamespaceQuota`/`NamespaceQueue`/`NamespaceAccess` + 共享资源同步 + Harbor 项目 |
| `NamespaceNetwork` | `nsnet` | Cluster | 面向 Namespace（1:1 同名）的独立东西向隔离、跨 NS 入站/出站白名单（`ingressAllowNamespaces`/`egressAllowNamespaces`）、Dedicated 网关隔离、双栈 IPv6 与出口控制 |
| `NamespaceQuota` | `nsquota` | Cluster | 面向 Namespace（1:1 同名）的独立 `ResourceQuota`（全空时省略内部 `ResourceQuota`）、`LimitRange`（`quota.limitRange`）与存储池白名单 |
| `NamespaceQueue` | `nsqueue` | Cluster | 面向 Namespace（1:1 同名）的独立 Kueue 队列树（嵌入 `WorkspaceComputeSpec`、同步 `instanceTypePolicy`）、分级 Cohort、Fair Sharing、`suspendPolicy`（`Hold`/`HoldAndDrain`）与 `maxExecutionTime` |
| `NamespaceAccess` | `nsacc` | Cluster | 面向已开放 Namespace 的声明式 Tier 2 授权，支持托管 `ServiceAccount`、OIDC `User`/`Group`（禁止 `system:*`/`kubeadm:*`）、`expiresAt` 自动过期、冻结与 `revokeNonce` 吊销 |
| `NamespaceRegistry` | `nsreg` | Namespaced | 每 Namespace 单例（`name: default`），租户自助开通同名 Harbor 项目与拉取凭据 |
| `NamespaceObservability` | `nsobs` | Namespaced | 每 Namespace 单例（`name: default`），发布本 Namespace 专属 Prometheus / Logs / Grafana 查询地址，并在启用 `integrations.metricsTenant` 时投影 `MetricsTenant` |
| `NamespaceStorage` | `nsstorage` | Cluster | 面向 Namespace（同名 1:1）的声明式存储：`storagePools` 白名单、`volumes[]`（PVC）与 `sharedDatasets[]`（只读共享数据集），由 storage 控制器投影并观测容量 |
| `WorkspaceTemplate` | `wst` | Cluster | Tier 0 预置模板（`spec.defaults.{network,quota,compute,storagePools,resourcePools,deletionProtection,lifecycle}`），供 `Workspace.spec.templateRef` 一次性/持续合并（Tier 1 只读） |

设计原则：

- **核心零外部耦合，外部与兄弟集成按需启用（`integrations.*`）**：默认开箱不耦合任何兄弟项目（`devbox`、`overlayNRI`、`juicefsMask`、`metricsTenant`）或第三方 AI 算子（`kubeflow`、`ray`、`jobset`、`lws`、`agents`）；所有租户角色均采用 Kubernetes `ClusterRole` `aggregationRule` 架构，按需启用对应开关即可同步挂载聚合 RBAC、Webhook、VAP 与 `workspace-platform` 配置；`profile=basic` 强制关闭所有可选/AI 集成。
- **计算配额由 Kueue 托管**（`profile=ai`），支持分级部门 Cohort、Fair Sharing、`Hold`/`HoldAndDrain` 暂停、工作负载最大执行时长与拓扑感知调度（TAS）；`profile=basic` 支持无 Kueue / 无 `ResourcePool` 的通用 Kubernetes 场景。
- **潮汐集群零感知分层**：通过 `NamespaceQueue`（或平台全局 `compute.ondemandEnabled=false`、`defaultQueue=spot`）实现“零保底、仅开 `spot` 队列、用户缺省提交落入 `spot`”，Cohort 容量按 Ready 且未 Cordon 节点自动收敛。
- **纵深零信任准入与 100x 大规模默认调优**：Webhook 零 CRD 查询并通过 CEL `matchConditions` 跳过删除与无变化更新（`PodMutator` 同步覆盖 `pods/ephemeralcontainers` `UPDATE`）；VAP 覆盖 PSS Baseline、`gateway.scclabs.dev/*` 保护、`trusted-workload`/`helper` 模板不可变锁、`ConfigMap`/`Secret` `NVIDIA_VISIBLE_DEVICES` TOCTOU 拦截、保留 Harbor Secret 名称保护、显式 `trustedControllerNamespaces` 白名单与严格 CEL 参数净化；默认启用 `--kube-api-qps=100`、`--kube-api-burst=200`、`--max-concurrent-reconciles=8`、`--enable-http2=true`、`GOMEMLIMIT=440MiB`（`512Mi` 内存上限）与可选 `--metrics-cardinality=compact`。
- **多厂商加速卡与受控 MIG**：除 `nvidia.com/gpu` 外支持配置 `gpu.resourceNames`（如 `amd.com/gpu`、`huawei.com/Ascend910`），并支持通过 `gpu.allowMIGInstanceTypes` + Webhook 防伪印章安全放行管理员预置 MIG 规格。
- **模板化租户预设与计量预算**：`WorkspaceTemplate` 提供 Tier 0 预置（网络/配额/计算/存储/`deletionProtection`/`lifecycle`），`Workspace.spec.templateRef` 支持 `Once`/`Continuous` 合并；`Workspace.spec.billing` 记录 `costCenter`/`owner` 与 GPU-hour 预算（`period`/`limitGPUHours`/`warningThresholdPercent`/`exceededAction`），越限可按 `Warn`/`SuspendHold`/`SuspendHoldAndDrain` 熔断；`spec.deletionProtection` 作为防删锁由 Tier 1 `adopt-scope-policy` 保护不可关闭。
- **闲置回收、定时窗口与准入自检**：`--enable-idle-reaper` 依据 `compute.idlePolicy` 回收闲置工作空间；`compute.schedules`（≤16 个 `QuotaScheduleWindow`）按时间窗调节保底，`compute.admissionChecks`（≤8 条 CEL）在租户侧做提交前自检；`ResourcePool.spec.healthCheck` 定期探测节点健康；`compute.defaultJobTTLSecondsAfterFinished`（60–2592000s）统一 Job 清理。
- **模块化可裁剪与全链路可观测**：支持通过 `--controllers` / `controllers.*` 仅启用所需控制器（共 9 个模块，含 `storage`）并自动裁剪为最小 RBAC；提供完整 Prometheus 指标（含 `workspace_registry_robot_expiry_timestamp_seconds`）、可选 `PrometheusRule` 告警、Kubernetes `Event` 与 `kubectl-ws`（`capacity`/`status`/`doctor`/`simulate`/`dry-run`/`audit`/`suspend`/`resume`/`access`/`platform`/`version`/`completion`）。

## 快速开始

前置条件：Kubernetes 1.30+；`profile=ai` 需 Kueue `v1beta2`（缺失时自动跳过队列投影），启用 Webhook 需 `cert-manager` 或提供 `webhook.caBundle`，可选 Cilium、Harbor 与 Prometheus Operator。

```bash
# 核心多租户 GPU/AI 模式（默认 profile=ai，外部/兄弟集成全部默认关闭）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --version 0.25.0 \
  --namespace workspace-system --create-namespace \
  --set harbor.url=https://harbor.example.com \
  --set harbor.clusterName=bz1-dev1 \
  --set harbor.existingSecret=workspace-harbor \
  --set webhook.enabled=true --set certManager.enabled=true

# 按需启用第三方 AI 算子或兄弟项目集成（如 Kubeflow + Ray + JobSet + DevBox）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --version 0.25.0 \
  --namespace workspace-system --create-namespace \
  --set webhook.enabled=true --set certManager.enabled=true \
  --set integrations.kubeflow.enabled=true \
  --set integrations.ray.enabled=true \
  --set integrations.jobset.enabled=true \
  --set integrations.devbox.enabled=true

# 通用 K8s 模式（profile=basic：无 Kueue/ResourcePool 且强制关闭所有可选集成）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --version 0.25.0 \
  --namespace workspace-system --create-namespace \
  --set profile=basic --set webhook.enabled=true --set certManager.enabled=true
```

验证安装：

```bash
kubectl -n workspace-system get deploy,pod
kubectl get crd | grep workspace.scclabs.dev
kubectl get it,rp,ws
kubectl get nsnet,nsquota,nsqueue,nsacc,nsstorage,wst
kubectl ws doctor
kubectl ws capacity
kubectl ws audit
```

## 文档索引

| 文档 | 内容 |
| --- | --- |
| [架构与调度](./docs/architecture.md) | 四层职责、解耦 `integrations.*` 架构、`<ns>-build` 隔离、Composite 数据流、存量 Namespace 模块化、分级 Cohort、Fair Sharing、TAS 与潮汐纯 Spot |
| [CRD 参考](./docs/crd.md) | `InstanceType`、`ResourcePool`、`Workspace`、`WorkspaceTemplate` 及 7 个 `Namespace*` CRD 字段、示例与状态说明 |
| [部署与配置](./docs/deployment.md) | 前置条件、Helm 参数（含 `integrations.*`、100x 调优、`imagePolicy`、`prometheus.rules`、`manager.sharding`）、聚合 RBAC、Manager 参数、`workspace-platform` 与 Harbor 集成 |
| [工作负载接入与安全](./docs/security.md) | 规格/队列/RDMA/MIG/多厂商 GPU 接入、Namespace 标签模型、零信任 VAP（含 `gateway.scclabs.dev/`、`config-env-policy`、`trusted-workload` 锁）、`kubectl-ws` 与 Tier 0/1/2 身份管理 |
| [观测、运维与排查](./docs/operations.md) | 全量 Prometheus 指标、10 条 `PrometheusRule` 告警、大规模调优与分片、Kubernetes Events、`kubectl-ws` 运维巡检/`simulate`/`dry-run`/`audit`、升级说明与故障排查 |
| [开发、校验与发布](./docs/development.md) | 仓库目录结构、开发红线、本地单测/Lint/Helm 校验与 CI 发布流程 |
