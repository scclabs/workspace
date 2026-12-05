# workspace

`workspace` 是面向多租户 GPU/AI 集群的 Kubernetes Operator（API 组 `workspace.scclabs.dev/v1alpha1`）。它遵循“物理供给与逻辑配额分离”的设计：`ResourcePool` 管理物理节点，`Workspace` 是唯一租户边界，Kueue 负责所有 CPU / 内存 / GPU 配额与借用，`InstanceType` 是静态硬件规格目录。

本文件是唯一的文档来源：安装、配置、CRD 字段、调度机制、运维与开发流程都在这里。

## 目录

- [1. 概览](#1-概览)
- [2. 架构](#2-架构)
  - [2.1 四层职责](#21-四层职责)
  - [2.2 控制器与数据流](#22-控制器与数据流)
  - [2.3 组件职责](#23-组件职责)
- [3. 安装与升级](#3-安装与升级)
  - [3.1 前置条件](#31-前置条件)
  - [3.2 Helm 安装](#32-helm-安装)
  - [3.3 Chart 参数](#33-chart-参数)
  - [3.4 本地开发部署](#34-本地开发部署)
- [4. 平台配置](#4-平台配置)
- [5. CRD 参考](#5-crd-参考)
  - [5.1 InstanceType](#51-instancetype)
  - [5.2 ResourcePool](#52-resourcepool)
  - [5.3 Workspace](#53-workspace)
- [6. 调度机制](#6-调度机制)
  - [6.1 PriorityClass](#61-priorityclass)
  - [6.2 Kueue 队列投影](#62-kueue-队列投影)
  - [6.3 N+1 热备](#63-n1-热备)
  - [6.4 潮汐池状态机](#64-潮汐池状态机)
  - [6.5 Spot 瀑布流](#65-spot-瀑布流)
- [7. 工作负载接入](#7-工作负载接入)
- [8. Harbor 集成](#8-harbor-集成)
- [9. 观测与运维](#9-观测与运维)
- [10. 开发](#10-开发)

---

## 1. 概览

| CRD | 简称 | 作用域 | 是否有控制器 | 说明 |
| --- | --- | --- | --- | --- |
| `InstanceType` | `it` | Cluster | 无（静态目录，CEL 准入校验） | 可选算力切片：CPU、内存、GPU、RDMA、nodeSelector、容忍度 |
| `ResourcePool` | `rp` | Cluster | 有 | 物理节点归组、污点权属、潮汐窗口、N+1 热备与槽位统计 |
| `Workspace` | `ws` | Cluster | 有 | 全家桶租户边界：Namespace（支持 `adoptExistingNamespace`）、配额、网络隔离、Kueue 队列、Harbor 项目 |
| `NamespaceNetwork` | `nsnet` | Cluster | 有 | 面向存量 Namespace（同名 1:1）的独立网络隔离与出口控制 |
| `NamespaceQuota` | `nsquota` | Cluster | 有 | 面向存量 Namespace（同名 1:1）的独立 ResourceQuota 与存储池白名单 |
| `NamespaceAccess` | `nsacc` | Cluster | 有 | 面向已开放 Namespace（`access-enabled=true` 或 Workspace NS）的声明式 Tier 2 账号与吊销 |
| `NamespaceRegistry` | `nsreg` | Namespaced | 有 | 每 Namespace 单例（`name: default`），租户自助开通同名 Harbor 项目与拉取凭据 |
| `NamespaceObservability` | `nsobs` | Namespaced | 有 | 每 Namespace 单例（`name: default`），向租户暴露本 Namespace 专属 Prometheus/Grafana 连接地址 |

设计原则：

- **计算配额只由 Kueue 管**。Operator 不创建 `LimitRange`，`ResourceQuota` 中不出现 `cpu` / `memory` / `nvidia.com/gpu`。
- **租户策略不依赖 Webhook**。`suspend`、`resourcePools`、`storagePools` 全部由 ResourceQuota 与 Kueue 对象强制执行；Webhook 只做 InstanceType 默认注入。
- **仅支持 Kueue `v1beta2`**。集群没有该 API 时，队列、Cohort 与 ResourceFlavor 相关逻辑自动跳过。
- **Cilium 可选**。网络隔离始终渲染标准 `NetworkPolicy`；集群存在 `CiliumNetworkPolicy` CRD 时额外渲染 Cilium 策略以获得 FQDN 级别的出口控制。

## 2. 架构

### 2.1 四层职责

| 层 | 对象 | 职责 |
| --- | --- | --- |
| 硬件规格 | `InstanceType` | 定义可选切片（CPU、内存、GPU、RDMA、节点选择器、容忍度），供 Webhook 注入与前端展示 |
| 物理供给 | `ResourcePool` | 节点归属、污点同步、潮汐排空、N+1 热备、槽位统计；不涉及任何租户配额 |
| 逻辑调度 | Kueue（`ResourceFlavor` / `Cohort` / `ClusterQueue`） | CPU / 内存 / GPU 配额、保底、跨租户借用与夺回、Spot 回退 |
| 租户边界 | `Workspace` | Namespace、PodSecurity 标签、按需非算力配额、网络隔离、队列树 |

### 2.2 控制器与数据流

```text
Node ──► NodeHardwareProbeReconciler ──► 节点标签 / elastic-* ResourcePool / InstanceType / PriorityClass
                                              │
ResourcePool (ondemand|tidal|iaas-spot) ──► ResourcePoolReconciler ──► 污点、潮汐状态、status 容量
                                              │
Workspace ──► CohortProjectionReconciler ──► Kueue ResourceFlavor + 根 Cohort (root-gpu-pool)
     │
     └──────► WorkspaceReconciler ──► Namespace / ResourceQuota / NetworkPolicy(+Cilium) / LocalQueue+ClusterQueue / Harbor Project
```

`CohortProjectionReconciler` 仅在同时启用 `--enable-resourcepool-controller` 且集群提供 Kueue `v1beta2` 时注册。

### 2.3 组件职责

| 组件 | 行为 |
| --- | --- |
| `NodeHardwareProbeReconciler` | 为计算节点写入归一化标签（`gpu-model`、`rdma`、`provisioning`）；为未显式归池的节点合成 `elastic-<family>` 按需池；扣除系统预留后自动生成切片 `InstanceType`；Leader 启动时创建 5 个平台 `PriorityClass`（只创建不存在的） |
| `ResourcePoolReconciler` | 按 `spec.nodeSelector` 匹配节点；通过节点注解 `workspace.scclabs.dev/managed-pool-taints` 与 Finalizer 管理污点权属；驱动潮汐状态机；统计 `nodeSlots`、`hotSpareGPU`、`reclaimableSpotGPU` |
| `CohortProjectionReconciler` | 聚合节点、池与租户保底，校验 N+1 不变量，投影 `ResourceFlavor` 与唯一根 Cohort `root-gpu-pool` |
| `WorkspaceReconciler` | 维护 Namespace、按需 `ResourceQuota`、网络策略、Kueue 队列树、Harbor 项目与凭据，最后写 `status` |
| `PodMutator`（可选） | `--enable-webhook` 时注册 `/mutate--v1-pod`：按 InstanceType 补齐资源、nodeSelector、容忍度、`runtimeClassName`、默认队列与 RDMA 设置 |

## 3. 安装与升级

### 3.1 前置条件

| 依赖 | 要求 | 缺失时 |
| --- | --- | --- |
| Kubernetes | 1.30+（`ValidatingAdmissionPolicy` 用于 DevBox 策略） | DevBox 策略无法渲染 |
| Kueue | `v1beta2` API | 跳过队列/Flavor/Cohort，`QueuesProjected=False (KueueNotInstalled)` |
| Cilium | 可选，安装 `CiliumNetworkPolicy` CRD | 只渲染 L3/L4 `NetworkPolicy`；`egressAllowDomains` 不生效，条件降级为 `DegradedNoCilium` |
| cert-manager | 可选，`webhook.enabled=true` 时需要（或自备 `webhook.caBundle`） | Chart 渲染失败并给出提示 |
| Harbor | 可选，`harbor.url` 非空时启用 | 不做镜像仓库项目编排 |

### 3.2 Helm 安装

Chart 位于 `charts/workspace`，发布到 `oci://ghcr.io/scclabs/charts`：

```bash
# 自研 AI 平台增强模式（默认 profile=ai）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --namespace workspace-system --create-namespace \
  --set harbor.url=https://harbor.example.com \
  --set harbor.clusterName=bz1-dev1 \
  --set harbor.existingSecret=workspace-harbor \
  --set webhook.enabled=true --set certManager.enabled=true

# 通用 K8s + 开源训练/推理模式（profile=basic：无 Kueue/ResourcePool/DevBox 依赖，原生 ResourceQuota + Optional 规格）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --namespace workspace-system --create-namespace \
  --set profile=basic --set webhook.enabled=true --set certManager.enabled=true
```

默认安装内容：CRD（`crd.enabled=true`，卸载保留）、Deployment（1 副本，`--leader-elect`）、ServiceAccount、ClusterRole/ClusterRoleBinding、metrics Service（`:8443`，TLS + 鉴权）、DevBox `ValidatingAdmissionPolicy`。

验证：

```bash
kubectl -n workspace-system get deploy,pod
kubectl get crd | grep workspace.scclabs.dev
kubectl get priorityclass | grep kp-
kubectl get it,rp,ws
```

**必须是 linux/amd64 镜像**；Apple Silicon 上 `docker build` 默认产出 arm64，Pod 会以 `exec format error` 崩溃：

```bash
docker buildx build --platform linux/amd64 -t ghcr.io/scclabs/workspace:v0.14.2 --push .
```

### 3.3 Chart 参数

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `profile` | `ai` | 部署模式：`ai`（全栈自研 AI 平台增强）或 `basic`（通用 K8s + 开源训练/推理：关闭 Kueue 与 ResourcePool 控制器、移除 `DevBox`/`kubeport` 特权耦合、默认 `instanceTypes.defaultPolicy: Optional`） |
| `controllers.*` | 全 `true`（`resourcePool: null`） | 模块化控制器与最小 RBAC 开关（`workspace`/`resourcePool`/`network`/`quota`/`access`/`registry`/`observability`）；例如仅启用 `controllers.network=true` 时 Manager 只申请网络权限且不渲染 Webhook |
| `admissionPolicy.legacyWorkspaceLabelBinding` | `true` | 0.20.x → 0.21.0 升级过渡期同时渲染匹配旧 `workspace.scclabs.dev/name` 标签的 VAP/Webhook 副本 |
| `admissionPolicy.enforceNamespaceLabelGuard` / `clusterAdminGroups` | `true` / `[system:masters, kubeadm:cluster-admins]` | 启用 `namespace-label-guard` VAP，防止非 Manager SA / 非集群管理员篡改 Namespace 上的 `workspace.scclabs.dev/*` 标签 |
| `admissionPolicy.clusterAdminUsers` | `[]` | 额外豁免 `namespace-label-guard` 的用户名（含 SA，如 ArgoCD `system:serviceaccount:argocd:argocd-application-controller`、经 OIDC 组绑定 `cluster-admin` 的管理员）；信息性标签 `workspace.scclabs.dev/identity` 不受保护 |
| `kueue.enabled` | `null`（跟随 `profile`） | `ai` 默认 `true`，`basic` 默认 `false`；同时联动 `tenant-policy` 队列门控与 `workload-queue-policy` |
| `resourcePool.enabled` | `null`（跟随 `profile`） | `ai` 默认 `true`，`basic` 默认 `false`；关闭后不运行节点池/硬件探测/Cohort 控制器 |
| `manager.enabled` | `true` | 为 `false` 时只装 CRD 与 RBAC |
| `manager.replicas` | `1` | 多副本需保持 `--leader-elect` |
| `manager.image.repository` / `tag` | `ghcr.io/scclabs/workspace` / Chart `appVersion` | |
| `manager.args` | `[--leader-elect]` | 追加的 manager 参数，见下表 |
| `manager.healthProbe.port` | `8081` | `/healthz` 与 `/readyz` |
| `manager.resources` | 10m/64Mi 请求，500m/128Mi 限制 | |
| `manager.nodeSelector` / `tolerations` / `affinity` / `priorityClassName` / `topologySpreadConstraints` / `strategy` / `pod` / `labels` / `annotations` | 空 | 常规 Pod 调度字段 |
| `rbac.namespaced` | `false` | `true` 时改为命名空间级 Role |
| `rbac.helpers.enabled` | `false` | 额外安装 CRD 的 admin/editor/viewer 便捷角色 |
| `rbac.allowMemberPodExec` | `true` | 控制 `project-member-edit` 是否授予 `pods/exec` 与 `pods/attach`（`pods/portforward` 始终保留）；多成员共享命名空间若需统一走 DevBox SSH 可设为 `false` |
| `rbac.externalAccessRoles.enabled` / `allowSecrets` | `true` / `false` | 安装外部 kubeconfig 角色 `workspace-external-runner`（支持裸 Pod、`exec`/`portforward`、DevBox/Commit/Operation 与全系训练/服务负载；默认不含 `secrets` 读写以隔离 `<devbox>-hostkey` 与临时 `<commit>-registry`）与公共目录只读角色 `workspace-catalog-viewer` |
| `rbac.platformClient.enabled` / `name` | `false` / `workspace-platform-client` | 为内部平台预创建静态 ServiceAccount 与 ClusterRoleBinding（旧 `accountsNamespace` 已弃用，请改用 `identity.accountsNamespace`） |
| `identity.enabled` / `createNamespaces` | `true` / `true` | 安装分层身份基础设施（`workspace-accounts` / `workspace-managers` 命名空间与 Deny-All NetworkPolicy、静态平台角色与 `workspace-platform-rb-scope-policy` VAP）；若需预置命名空间并在卸载时保留，设 `createNamespaces=false` |
| `identity.accountsNamespace` / `managersNamespace` | `workspace-accounts` / `workspace-managers` | 租户与平台管理 ServiceAccount 所在命名空间；两者必须互异且不得为保留/release 命名空间 |
| `serviceAccount.enabled` / `name` | `true` / 生成名 | `enabled=false` 时必须给 `name` |
| `crd.enabled` / `keep` | `true` / `true` | `keep` 卸载时保留 CRD |
| `metrics.enabled` / `port` / `secure` | `true` / `8443` / `true` | `secure=false` 走明文 HTTP |
| `certManager.enabled` / `issuerRef` | `false` / Issuer/空 | 空名称时生成 chart 内自签 Issuer |
| `webhook.enabled` / `port` / `secretName` / `caBundle` / `failurePolicy` | `false` / `9443` / 生成名 / 空 / `Fail` | `enabled=true` 时要求 cert-manager 或 `caBundle` |
| `admissionPolicy.requireDevBoxInstanceTypeAndQueue` | `null`（`ai: true`，`basic: false`） | 要求租户命名空间内的 DevBox 声明 InstanceType 与队列 |
| `admissionPolicy.forbidDevBoxExplicitResources` | `true` | 在 `Strict` 模式下拒绝新建 DevBox 手填 `spec.resources` |
| `admissionPolicy.enforceTenantSecurityPolicy` | `true` | 启用租户零信任安全策略：全面禁止 `hostNetwork`/特权容器/任意 `capabilities.add`（含 `IPC_LOCK`，RDMA 锁页内存由节点 `RLIMIT_MEMLOCK=-1` 提供）/`hostPath`/`hostPID`/`spec.nodeName`/0 卡 `nvidia` RuntimeClass/`NVIDIA_VISIBLE_DEVICES`/`emptyDir: Memory` 无 `sizeLimit`/`workspace.scclabs.dev/*` 污点容忍/Service `externalIPs`；同步启用 `overlay.nri.scclabs.dev/*` 与平台 Secret 保护；`kueue.enabled=true` 时同步启用根工作负载 `workload-queue-policy` |
| `admissionPolicy.requireKueueOnStandalonePods` | `null`（跟随 `kueue.enabled`） | 要求非父级挂起型 Pod 创建时携带 Kueue `managed` 与 `schedulingGates`，防止绕过配额 |
| `admissionPolicy.trustedServiceAccountPrefixes` | `null`（`ai`: `[workspace-system, devbox-system, kubeport-system]`，`basic`: `[]`） | 豁免租户策略的受信任平台控制器 ServiceAccount 前缀（自动追加 release 命名空间；显式设为 `[]` 可清空额外前缀） |
| `admissionPolicy.tenantPolicyActions` | `[Deny]` | 既有租户策略动作（`tenant-policy`、`job-helper-policy`、`workload-queue-policy`、`service-policy`）；请勿为新规则灰度将其调低 |
| `admissionPolicy.devboxHardeningActions` | `[Deny]` | 新增加固策略动作（`pod-hardening-policy`、`workload-hardening-policy`、`devbox-hardening-policy`、`secret-policy`）；灰度期可设为 `[Warn, Audit]` |
| `admissionPolicy.failurePolicy` | `Fail` | |
| `prometheus.enabled` | `false` | 渲染 ServiceMonitor（需 prometheus-operator） |
| `networkPolicy.enabled` | `false` | 限制访问 manager 的入站流量 |
| `platform.config` | `{}` | 非空时渲染 `workspace-platform` ConfigMap |
| `harbor.url` | `""` | 空表示关闭 Harbor 集成 |
| `harbor.insecure` | `false` | 跳过 TLS 校验 |
| `harbor.clusterName` | `""` | 写入项目归属标签与 robot 名；多集群共用 Harbor 时必须唯一 |
| `harbor.projectPrefix` | `""` | 空表示项目名与 Namespace 1:1 |
| `harbor.publicProject` | `public` | 拉取凭据额外覆盖的公共项目 |
| `harbor.storageQuotaBytes` | `-1` | 项目存储配额，`-1` 不限 |
| `harbor.robotTTL` / `harbor.rotationGracePeriod` | `720h` / `10m` | robot 有效期与旧槽位退役宽限期 |
| `harbor.existingSecret` | `""` | 含 `username` / `password` 的 Secret；推荐 system robot |
| `harbor.usernameKey` / `passwordKey` | `username` / `password` | Secret 键名 |

Manager 参数（`manager.args` 可覆盖；Helm 已按 values 生成部分参数）：

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `--metrics-bind-address` | `0` | `:8443` HTTPS 或 `0` 关闭 |
| `--health-probe-bind-address` | `:8081` | |
| `--leader-elect` | `false` | 生产建议开启 |
| `--metrics-secure` | `true` | |
| `--enable-http2` | `false` | |
| `--enable-kueue` | `true` | 关闭后不维护任何 Kueue 对象 |
| `--enable-resourcepool-controller` | `true` | 同时控制 ResourcePool / CohortProjection / NodeHardwareProbe |
| `--controllers` | 全部 7 个模块 | 逗号分隔启用的控制器列表：`workspace,resourcepool,network,quota,access,registry,observability` |
| `--enable-webhook` / `--webhook-port` | `false` / `9443` | Pod 准入 |
| `--webhook-cert-path` / `-name` / `-key` | 空 / `tls.crt` / `tls.key` | |
| `--metrics-cert-path` / `-name` / `-key` | 空 / `tls.crt` / `tls.key` | |
| `--harbor-url` / `--harbor-username` / `--harbor-password` / `--harbor-cluster-name` | 环境变量 `HARBOR_URL` / `HARBOR_USERNAME` / `HARBOR_PASSWORD` / `HARBOR_CLUSTER_NAME` | |
| `--harbor-insecure` | `false` | |
| `--harbor-project-prefix` | `""` | |
| `--harbor-public-project` | `public` | |
| `--harbor-storage-quota-bytes` | `-1` | |
| `--harbor-robot-ttl` | `720h` | |
| `--harbor-rotation-grace-period` | `10m` | |
| `--accounts-namespace` / `--managers-namespace` | `workspace-accounts` / `workspace-managers` | 身份命名空间；同时用于准入 `isSystemController` 排除与 Workspace 清理/聚合绑定 |

环境变量 `WORKSPACE_NAMESPACE` 指定平台 ConfigMap 与 Operator 所在命名空间，默认 `workspace-system`；Chart 自动设为 release 命名空间。

### 3.4 本地开发部署

```bash
make install          # 安装 CRD
make run              # 本机运行 manager（读 ~/.kube/config）
make deploy IMG=...   # kustomize 部署到集群
make helm-deploy IMG=ghcr.io/scclabs/workspace:dev
make undeploy && make uninstall
```

`make helm-deploy` 会执行 `helm upgrade --install workspace charts/workspace -n workspace-system --create-namespace` 并传入镜像；需要额外参数时用 `HELM_EXTRA_ARGS`。

## 4. 平台配置

平台配置是可选 ConfigMap `workspace-platform`（命名空间由 `WORKSPACE_NAMESPACE` 决定），数据键为 `config.yaml`。ConfigMap 不存在时使用内置默认值；Helm 通过 `platform.config` 渲染。修改后控制器在 15 秒内（或 ConfigMap 事件触发时立即）重新加载。

```yaml
namespacePrefix: ""               # Workspace 与 Namespace 名前缀，空表示 1:1
defaultHotSpareNodes: 1           # 按需池默认 N+1 热备节点数
ingress:
  className: nginx
  domain: dev1.example.com        # 出口受限时放行 Ingress 的 443
  port: 443
  tlsSecret: ""                   # 空表示使用 Ingress 控制器默认证书
gateway:
  name: ""                        # 空表示未使用 Gateway API
  namespace: ""
instanceTypes:
  defaultPolicy: Strict           # Strict（默认）| Optional（profile=basic 时自动默认为 Optional）
  reserved:
    cpu: "2"                      # 自动切片时每节点预留
    memory: 16Gi
  includeCPUModelInName: false    # 多型号纯 CPU 集群设为 true
  rdma:
    mode: Multus                  # Multus（RoCE + Spiderpool）| IB（全面禁用 HostNetwork）
    resources: {}                 # 空时从节点 Allocatable 探测 rdma/*，兜底 rdma/hca: 1
    annotations:                  # mode 为 Multus 时必填
      k8s.v1.cni.cncf.io/networks: spiderpool/hca
  optionalGuardrails:             # instanceTypePolicy=Optional 且未指定 InstanceType 时的护栏
    maxCPUPerGPU: "24"
    maxMemoryPerGPU: 192Gi
    maxCPUOnlyPodCPU: "32"
    maxCPUOnlyPodMemory: 128Gi
    defaultCPU: 500m
    defaultMemory: 1Gi
network:
  dnsNamespace: kube-system
  sandboxNamespace: agent-sandbox-system   # 显式设 "" 可关闭（profile=basic 默认关闭）
  systemNamespaces: [ingress-nginx, kubeport-system]
  allowedEgressNamespaces: [harbor, kubeport-system]
  allowedEgressCIDRs: ["10.96.0.0/12"]
  defaultEgressDenyCIDRs: ["169.254.169.254/32"]   # 默认封禁云主机 IMDS；显式设 [] 关闭
storage:
  defaultTrashRetention: 168h
podSecurity:
  enforce: baseline               # 默认 baseline；DevBox 由宿主机 overlay-nri 组装根盘，RDMA 节点需在 containerd base_runtime_spec 配置 RLIMIT_MEMLOCK=-1
  audit: baseline
  warn: baseline
observability:
  metricsGatewayURL: ""           # 非空时写入 status.observability.metricsURL
  grafanaURL: ""
```

| 字段 | 默认 | 作用 |
| --- | --- | --- |
| `namespacePrefix` | `""` | `Workspace.spec.namespace` 为空时的 Namespace 名前缀 |
| `defaultHotSpareNodes` | 未设置（按 0 处理） | 未声明 `spec.hotSpareNodes` 的按需池的 N+1 热备 |
| `ingress.domain` / `port` | 空 / `443` | 出口为 `Allowlist`/`DenyAll` 时放行 Ingress 端口到 host/remote-node/cluster 实体 |
| `gateway.name` / `namespace` | 空 | 非空时视为启用 Gateway API，把网关命名空间加入入站/出站白名单 |
| `instanceTypes.defaultPolicy` | `Strict` | `Workspace` 未显式设置 `spec.compute.instanceTypePolicy` 时的集群级兜底策略（`Strict` / `Optional`）；已有 CR 内已落库的 `Strict` 需显式改为 `Optional` |
| `instanceTypes.reserved` | `2C` / `16Gi` | 自动切片前扣除的系统预留 |
| `instanceTypes.includeCPUModelInName` | `false` | CPU 规格名包含型号并绑定 `nodeSelector` |
| `instanceTypes.rdma` | `IB`（配 `annotations` 时为 `Multus`） | 自动生成满卡 RDMA 规格时的默认设置 |
| `network.*` | 见上 | 隔离策略的系统命名空间、DNS 与固定出口白名单 |
| `storage.defaultTrashRetention` | `168h` | 写入 Namespace 注解 `workspace.scclabs.dev/trash-retention` 的默认值 |
| `podSecurity.*` | `baseline` / `baseline` / `baseline` | 写入租户 Namespace 的 PSA 标签（RDMA 节点需配置 containerd `RLIMIT_MEMLOCK=-1` 取代 `CAP_IPC_LOCK`） |
| `observability.metricsGatewayURL` / `grafanaURL` | 空 | 写入 `Workspace.status.observability`；URL 必须是绝对 http(s)，不带 query/fragment/userinfo |

## 5. CRD 参考

### 5.1 InstanceType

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

**自动生成**：`NodeHardwareProbeReconciler` 发现计算节点后按 `cpu`/`memory` 扣除 `instanceTypes.reserved` 切片：

- GPU 节点：`gpu-<slug>-<n>x`，`n` 取 1、2、4…直到整机卡数；`gpuModel` 记录节点原始型号标签。
- **RDMA 只挂在满卡规格上**：只有 `n == 整机卡数` 的规格写入 `spec.rdma`，半卡规格不声明 RDMA，避免子切片独占整机 RDMA 设备。
- 纯 CPU 节点：`cpu-<c>c<mem>g`，CPU 取 2/4/8/16/32/64 与整机可用值；`includeCPUModelInName=true` 且节点带 CPU 型号标签时生成 `cpu-<model>-<c>c<mem>g` 并绑定 `nodeSelector`。
- 自动生成的规格带注解 `workspace.scclabs.dev/auto-managed: "true"`；已存在的规格不会被覆盖（仅当自动生成的满卡规格 RDMA 配置变化时同步 `spec.rdma`）。管理员可安全修改或新建规格。

查看目录：

```bash
kubectl get it
kubectl get it -o custom-columns=NAME:.metadata.name,CPU:.spec.cpu,MEM:.spec.memory,GPU:.spec.gpu,RDMA:.spec.rdma.mode
```

### 5.2 ResourcePool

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
| `nodeSelector` | 节点归属；tidal 池必填 |
| `taints` | 同步到成员节点并投影到 `ResourceFlavor` 的容忍度；`effect` 默认 `NoSchedule` |
| `hotSpareNodes` | 仅 `ondemand`；未设置时继承 `defaultHotSpareNodes` |
| `tidal` | 仅 `tidal`；Cron 驱动或 `desiredState` 强控 |
| `iaasSpot` | 仅 `iaas-spot`；`capGPUs` 上限，`admissionCheck` 挂到消费该 Flavor 的队列 |

控制器会在配置了 `nodeSelector` 的池上补隐式污点：潮汐池 `workspace.scclabs.dev/tidal=<pool name>`，云上 Spot 池 `workspace.scclabs.dev/iaas-spot=true`。污点权属记录在节点注解 `workspace.scclabs.dev/managed-pool-taints`，由 Finalizer `workspace.scclabs.dev/resourcepool` 负责清理。

状态字段：

| 字段 | 含义 |
| --- | --- |
| `status.phase` | `Pending` / `Running` / `Degraded` / `Draining` / `Offline` / `Invalid` |
| `status.totalGPU` / `allocatedGPU` / `freeGPU` | 池内总卡、已分配卡、未请求卡 |
| `status.healthyNodes` / `totalNodes` | Ready 节点数与匹配节点数 |
| `status.schedulableNodes` / `schedulableGPU` | 排除 Cordon、潮汐排空与预热污点后的容量 |
| `status.hotSpareGPU` | 预留的 N+1 热备卡数 |
| `status.reclaimableSpotGPU` | 被低优 Spot/潮汐 Pod 占用、可回收的卡数 |
| `status.nodeSlots[]` | 逐节点的 `freeCPU` / `freeMemoryGiB` / `freeGPU` 与可回收资源 |
| `status.availabilityState` / `drainingWorkloads` / `nextTransitionAt` | 潮汐窗口状态、阻塞交还的 Pod 与 VolumeAttachment 数、下次切换时间 |

### 5.3 Workspace

集群级租户边界。控制器维护对应 Namespace、按需 `ResourceQuota`、网络策略、Kueue 队列与 Harbor 项目。名称必须是 DNS label 且不超过 40 字符。

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: Workspace
metadata:
  name: team-llm
spec:
  displayName: "LLM 研发团队"
  # namespace: custom-ns          # 不可变；默认 <namespacePrefix><name>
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

字段说明：

| 字段 | 默认 | 说明 |
| --- | --- | --- |
| `namespace` | `<namespacePrefix><name>` | 不可变；目标 Namespace 已存在且 `workspace.scclabs.dev/name` 标签不匹配时默认进入 `NamespaceConflict`；显式设置不可变字段 `adoptExistingNamespace: true` 可无损纳管已有非保留 Namespace（保留原 `default` SA 与 PSA；未显式指定 `compute.instanceTypePolicy` 时写 `Optional` 以免拦截存量负载；删除 `Workspace` 时无论 `deletionPolicy` 均保留该 Namespace）。该字段仅集群管理员可设置，Tier 1 平台管理员会被 `workspace-adopt-scope-policy` 拒绝 |
| `suspend` | `false` | `ResourceQuota` 写 `pods: "0"`，所有 `ClusterQueue` 设 `stopPolicy: Hold`，不删除存储 |
| `resourcePools` | 空 | 非空时校验池存在（否则 `Ready=False`），并把 `ClusterQueue` 收窄到这些池的 Flavor |
| `storagePools` | 空 | 非空时通过 `ResourceQuota` 把其他 StorageClass 的 PVC 数置 0 |
| `quota.maxPods` | `0` | `0` 表示不限 |
| `quota.maxGPUs` | 空 | 可选，非空时写入原生 `ResourceQuota` 的 `requests.nvidia.com/gpu`（`0` 禁卡；Kueue 模式下保持留空） |
| `quota.maxStorage` | 空 | 写入 `requests.storage` |
| `quota.storageClasses[]` | 空 | 按 StorageClass 限制 `requests.storage` 与 `persistentvolumeclaims` |
| `compute.guarantees[]` | 空 | 按 (`gpuModel`,`rdma`) 声明保底、借用上限、出借上限 |
| `compute.spot` | 默认启用 | 潮汐/云上 Spot 溢出与按族借用上限 |
| `compute.subQueues[]` | 空 | 额外的 LocalQueue/ClusterQueue 通道 |
| `network.isolateCrossWorkspace` | `true` | 阻断跨 Workspace 东西向流量 |
| `network.egressMode` | `AllowAll` | `DenyAll` 时 `egressAllowCIDRs`/`egressAllowDomains` 必须为空 |
| `network.egressAllowDomains` | 空 | 仅 Cilium 环境生效（FQDN 策略） |
| `network.egressDenyCIDRs` | 空 | 优先级高于放行 |
| `network.gatewayAccessMode` | `Shared` | `Dedicated` 时只接受带 `gateway.scclabs.dev/workspace=<name>` 的网关 Pod |
| `registry.*` | 见第 8 节 | Harbor 项目、配额、所有权与 OIDC 管理组 |
| `trashRetention` | 平台配置 | 写入 Namespace 注解，供存储接口读取 |
| `deletionPolicy` | `Retain` | `Delete` 时连同 Namespace 销毁 |

`status` 字段：

| 字段 | 含义 |
| --- | --- |
| `phase` | `Running` / `Suspended` / `Failed` |
| `namespace` / `clusterQueue` / `localQueue` | 实际 Namespace 与默认队列（`<ns>-ondemand` / `ondemand`） |
| `queues[]` | 每个 LocalQueue 的 `name`、`queueClass`、`clusterQueue`、`state`（`Open` / `Suspended`） |
| `allocatedGPUs` | 运行中非 Spot 负载按硬件族的卡数 |
| `registry` | 非敏感连接信息（`phase`、`project`、`ociPrefix`、`consoleURL`、`apiURL`、`pullSecret`、`pushSecret`…） |
| `observability` | `metricsURL`（`<gateway>/ns/<ns>/prometheus`）与 `grafanaURL` |
| `conditions` | `Ready`、`NamespaceReady`、`QuotaReady`、`NetworkIsolationReady`、`QueuesProjected`、`RegistryReady` |

### 5.4 存量 Namespace 模块化能力（`Namespace*` CRD 与独立标签）

对于已有业务 Namespace（运行 Ray / Kubeflow / Argo / vLLM / 自定义 CRD），无需创建 `Workspace` 即可按需独立挂载以下能力（完整架构见 [docs/design/namespace-modular-plan.md](./docs/design/namespace-modular-plan.md)）：

1. **仅部署网络隔离最小裁剪示例**：
   ```bash
   helm upgrade --install workspace charts/workspace -n workspace-system --create-namespace \
     --set profile=basic --set controllers.workspace=false --set controllers.resourcePool=false \
     --set controllers.quota=false --set controllers.access=false \
     --set controllers.registry=false --set controllers.observability=false \
     --set controllers.network=true
   ```
2. **存量 Namespace 渐进开启网络隔离（`NamespaceNetwork`，简称 `nsnet`）**：
   - 推荐灰度顺序：先 `isolateCrossWorkspace: false` 只收紧出口（`NamespaceNetwork` 只收紧不放宽，不会生成允许所有入口的策略）→ 梳理入口依赖写入 `ingressAllowNamespaces` → 再将 `isolateCrossWorkspace` 改为 `true`。
   ```yaml
   apiVersion: workspace.scclabs.dev/v1alpha1
   kind: NamespaceNetwork
   metadata:
     name: team-alpha
   spec:
     isolateCrossWorkspace: true
     egressMode: Allowlist
     egressAllowDomains: ["*.huggingface.co", "pypi.org"]
     ingressAllowNamespaces: [monitoring, ingress-nginx]
   ```
3. **存量 Namespace 独立配额（`NamespaceQuota`，简称 `nsquota`）**：
   ```yaml
   apiVersion: workspace.scclabs.dev/v1alpha1
   kind: NamespaceQuota
   metadata:
     name: team-alpha
   spec:
     suspend: false
     storagePools: [shared-vast-cs]
     quota:
       maxPods: 128
       maxCPU: "64"
       maxMemory: 512Gi
       maxGPUs: 8
   ```
4. **声明式 Tier 2 账号与原生 Token 签发（`NamespaceAccess`，简称 `nsacc`）**：
   - 集群管理员先对存量 Namespace 显式打标开放授权：`kubectl label ns team-alpha workspace.scclabs.dev/access-enabled=true`。
   - 创建 `NamespaceAccess/team-alpha`（`subjects[].revokeNonce` 单调递增触发 SA UID 轮换吊销，可选 `delegateIssuance: true` 允许本 NS `admin` 给本 NS 成员签发 Token）：
   ```bash
   SA=$(kubectl get nsacc team-alpha -o jsonpath='{.status.accounts[?(@.name=="alice")].serviceAccount}')
   kubectl -n workspace-accounts create token "$SA" --duration=24h
   # 也可配合 kubectl-ws 直接生成 kubeconfig：
   kubectl ws access kubeconfig alice -n team-alpha --duration 24h -o alice.kubeconfig
   ```
   - Tier 1 平台管理员保持原生声明式管理（无需 CRD）：在 `workspace-managers` 下声明带 `workspace.scclabs.dev/identity-tier: platform` 的 `ServiceAccount`，并分别绑定 `ClusterRole/workspace-platform-client` 与 `workspace-accounts` 中的 `Role/workspace-accounts-issuer`。
5. **租户自助 Harbor 与监控端点（Namespaced 单例 `name: default`）**：
   - Chart 已提供聚合至 K8s 内置 `admin`/`edit`/`view` 的 ClusterRole，已有 Namespace 的管理员可直接创建 `NamespaceRegistry/default`（`nsreg`）与 `NamespaceObservability/default`（`nsobs`），并在本 Namespace 内直接查看 `status.ociPrefix`、`status.consoleURL`、`status.metricsURL`、`status.grafanaURL`。
6. **存量 Namespace 按需开启安全护栏（成对打标）**：
   ```bash
   kubectl label ns team-alpha \
     workspace.scclabs.dev/security-policy=enforce \
     workspace.scclabs.dev/instance-type-policy=Optional
   ```
   > 必须同时设置 `instance-type-policy=Optional`，否则 `tenant-policy` 会按 `Strict` 要求所有 Pod 声明 InstanceType。需要 Webhook 注入或 Kueue 队列校验时，分别追加 `workspace.scclabs.dev/webhook-mutate=true` 或 `workspace.scclabs.dev/kueue-managed=true`。

## 6. 调度机制

### 6.1 PriorityClass

Manager 启动时创建（只创建不存在的，不覆盖管理员修改）：

| PriorityClass | 值 | 抢占策略 | 用途 |
| --- | ---: | --- | --- |
| `kp-infer-high` | `10000` | `PreemptLowerPriority` | 在线推理 |
| `kp-devbox` | `5000` | `PreemptLowerPriority` | 交互式开发环境 |
| `kp-train` | `1000` | `PreemptLowerPriority` | 保底训练与批处理 |
| `kp-tidal-batch` | `-500` | `PreemptLowerPriority` | 夜间潮汐批处理 |
| `kp-spot-opportunistic` | `-1000` | `Never` | 机会主义 Spot |

按需类 `ClusterQueue` 统一配置 `withinClusterQueue: LowerPriority`、`reclaimWithinCohort: Any`、`borrowWithinCohort.policy: LowerPriority` 且 `maxPriorityThreshold: -100`：借用方之间不会互相踩踏，原租户保底始终可夺回，高优借用任务仍可抢占 `-500` / `-1000` 的低优负载。

### 6.2 Kueue 队列投影

每个 Workspace 生成：

| 队列 | 名称 | 说明 |
| --- | --- | --- |
| 默认 LocalQueue | `ondemand` | 指向 `<ns>-ondemand` ClusterQueue |
| Spot LocalQueue | `spot` | 指向 `<ns>-spot`，`spec.compute.spot.enabled=false` 时移除 |
| 子队列 | `<subQueue.name>` | 指向 `<ns>-<name>` |

Flavor 命名为 `<family>-<provisioning>`：`<family>` 是 `HardwareFamilyKey(gpuModel, rdma)`（如 `h800-rdma`，纯 CPU 为 `cpu`），`<provisioning>` 为 `ondemand` / `tidal` / `iaas-spot`。

`spec.suspend=true` 时所有 `ClusterQueue` 的 `stopPolicy` 设为 `Hold`，`status.queues[].state` 显示 `Suspended`。被移除的队列（例如删掉 `subQueues` 条目）会被清理。

### 6.3 N+1 热备

每个硬件族的按需容量按节点级预留 N+1 热备（池级 `spec.hotSpareNodes` 优先，否则继承 `defaultHotSpareNodes`）：

- 可用容量 = 可调度 GPU − 热备 GPU；
- 弹性 Cohort 余量 = 可用容量 − 所有租户 `guaranteedGPUs`；
- 三种状态：`Ready`（余量 ≥ 0）、`Degraded`（可调度 GPU 低于保底需求 + 热备，保底不受影响，仅收窄借用额度）、`Oversubscribed`（可调度 GPU < 租户保底总和，触发不变量告警）。

结果写入 `CohortProjectionReconciler` 维护的 `ResourceFlavor` 与根 Cohort `root-gpu-pool`。

### 6.4 潮汐池状态机

```text
Online ──drainStartCron──► PreDrain ──窗口结束──► Draining ──负载归零──► Drained ──offlineCron──► Offline
   ▲                                                                                               │
   └──────────────────────────── onlineCron / desiredState=Online ───────────────────────────────────┘
```

| 状态 | 行为 |
| --- | --- |
| `Online` | 正常可调度 |
| `PreDrain` | 加 `workspace.scclabs.dev/tidal-draining:NoSchedule` 污点，停止接收新任务但不驱逐 |
| `Draining` | Cordon 节点并写 `workspace.scclabs.dev/tidal-cordoned` 注解，`status.drainingWorkloads` 统计未结束 Pod 与 VolumeAttachment |
| `Drained` | 负载与卷挂载均已清空，可安全交还 |
| `Offline` | 池下线，`schedulableNodes=0` |

`tidal.desiredState` 非 `Auto` 时手动强控，覆盖 Cron；`status.nextTransitionAt` 给出下一次切换时间。节点归队后若仍带 `workspace.scclabs.dev/node-warming` 污点，在预热完成前不计入可调度容量。

### 6.5 Spot 瀑布流

`spot` 队列按硬件族依次排列 `ondemand → tidal → iaas-spot` 三个 Flavor：

- `flavorFungibility.whenCanBorrow: MayStopSearch`，`whenCanPreempt: TryNextFlavor`；
- 队列自身不发起抢占（`withinClusterQueue` / `reclaimWithinCohort` / `borrowWithinCohort` 均为 `Never`）；
- `spec.compute.spot.borrowLimitByFamily` 限制每个族同时借用的卡数；
- `allowIaaSSpot=true` 且云池声明了 `admissionCheck` 时，自动挂载 `admissionChecksStrategy` 触发云上节点弹出。

## 7. 工作负载接入

在租户 Namespace 内提交 Pod / Job / PyTorchJob / DevBox：

1. **队列**：加标签 `kueue.x-k8s.io/queue-name: ondemand | spot | <subQueue>`。启用 Webhook 时，未声明队列的根工作负载（`Job`/`JobSet`/`MPIJob`/`PyTorchJob`/`TrainJob`/`DevBox`）与独立 `Pod` 会自动注入 `Workspace.spec.compute.defaultQueue`（默认 `ondemand`）。
2. **规格**：加标签或注解 `workspace.scclabs.dev/instance-type: <it-name>`（标签优先；若 Workspace 配置了 `spec.compute.defaultInstanceType` 则可省略，否则必须显式指定）。Webhook（`/mutate-workload` 与 `/mutate--v1-pod`）会自动：
   - **权威覆写**首个容器的 `requests`/`limits`（含 `cpu`/`memory`/`nvidia.com/gpu`/`ephemeral-storage`），第三方 CRD 无需手填 `resources`，也防止资源不对齐造成碎片；
   - 为未声明资源的非 sidecar InitContainer 补齐 CPU/内存，保持 `Guaranteed` QoS；
   - 合并 `nodeSelector` 与 `tolerations`（不覆盖已有值）；
   - NVIDIA 规格（`nvidia.com/gpu`）缺省时设置 `runtimeClassName: nvidia`。
3. **RDMA**：在带 `spec.rdma` 的满卡规格且副本数 `>= 2` 的跨节点分布式负载上显式加 `workspace.scclabs.dev/rdma: "true"`，Webhook 才权威覆写注入扩展资源、`nodeSelector` 与 Multus/Spiderpool CNI 注解；全面禁止 `spec.hostNetwork: true` 与手写 CNI/Spiderpool 注解，单副本或非 RDMA 规格声明 `rdma=true` 会被拒绝。
4. **优先级**：`profile=ai`（开启 Kueue）下按业务等级选择 `kp-*` PriorityClass；`profile=basic`（关闭 Kueue）允许使用集群自定义 PriorityClass（禁止 `system-*`）。
   - **开源原生接入（`profile=basic` 或单 Workspace 设 `instanceTypePolicy: Optional`）**：租户可直接提交原生 `Deployment`/`Job` 与开源 `PyTorchJob`/`MPIJob`/`RayJob`/`JobSet`/`LeaderWorkerSet`/vLLM 并手写 `resources`（建议在 `Workspace.spec.quota` 中配置 `maxCPU`/`maxMemory`/`maxGPUs`）；若存量 `Workspace` 已落库 `instanceTypePolicy: Strict`，切换时需在 CR 上显式改为 `Optional`。`kueue.enabled=true` 时，`workload-queue-policy` 会在无 Webhook 时兜底校验根工作负载（含 `CronJob.spec.jobTemplate`）的 `kueue.x-k8s.io/queue-name` 标签。
5. **分级 Kubeconfig 签发与吊销（`kubectl-ws`，基于 `ServiceAccount + TokenRequest`）**：
   编译 CLI：`make build-cli` 生成 `bin/kubectl-ws`（放入 `$PATH` 后作为 `kubectl ws` 插件调用；安装前可用 `kubectl plugin list` 检查是否与社区同名插件冲突）：
   - **全局平台 / 所有 Workspace 管理员（Tier 1，仅集群管理员执行）**：
     ```bash
     # 创建平台管理员 SA（位于 workspace-managers）并签发 kubeconfig（默认 24h）
     kubectl ws platform create kubeport --issue --duration 720h -o platform.kubeconfig
     kubectl ws platform list
     kubectl ws platform revoke kubeport    # 删除重建 SA 换 UID，旧 Token 秒级 401 失效
     kubectl ws platform suspend kubeport   # 仅移除 RBAC 绑定（不使 JWT 失效，泄漏请用 revoke）
     kubectl ws platform resume kubeport
     kubectl ws platform delete kubeport
     ```
   - **单 Workspace 使用者（Tier 2，集群管理员或 Tier 1 平台管理员均可执行）**：
     ```bash
     # 角色可选 runner（默认，workspace-external-runner）| admin（workspace-admin）| view（workspace-view）
     kubectl ws access create alice -w team-llm --role runner --issue --duration 720h -o alice.kubeconfig
     kubectl ws access list -w team-llm
     kubectl ws access set-role alice -w team-llm --role view
     kubectl ws access exec alice -w team-llm -- kubectl get pods   # 15m 短期免落盘会话
     kubectl ws access revoke alice -w team-llm                     # 换 UID 秒级吊销
     kubectl ws access suspend alice -w team-llm                    # 移除 RoleBinding（冻结 ≠ 吊销）
     kubectl ws access resume alice -w team-llm
     kubectl ws access delete alice -w team-llm
     kubectl ws access adopt-legacy --dry-run                       # 纳管存量 tenant-<ws> 账号
     ```
   - **安全注意**：
     - `runner` 与 `admin` 在所属 Workspace 命名空间内均拥有 `Secret` 读写权限（包含 Harbor 拉取凭据）；只读排障人员请分配 `view` 角色。
     - `suspend` 仅移除 RBAC 绑定（立即可返回 `403 Forbidden`），不吊销已签发 JWT；凭据疑似泄漏时必须执行 `revoke` 轮换 SA UID（受 `kube-apiserver` 内置约 10s JWT 认证缓存影响，已用过的旧 Token 最多 ~10s 后彻底返回 `401 Unauthorized`；如需立即断权再吊销，可先 `suspend` 或直接 `delete`）。
     - CLI 创建的所有租户 `RoleBinding` 均携带 `app.kubernetes.io/managed-by=workspace` 与 `workspace.scclabs.dev/name=<ws>` 标签，以配合控制器缓存过滤与删除 `Workspace` 时的级联清理（包括 `deletionPolicy: Retain` 模式）。
     - 当 `identity.enabled`、`rbac.externalAccessRoles.enabled`、`rbac.platformClient.enabled` 全部关闭，或 `helm uninstall` 时，Helm 托管的身份命名空间及其中的全部 SA 会被删除（等价于吊销所有外部凭据）；如需跨卸载保留，请预建命名空间并设置 `identity.createNamespaces=false`。
     - 升级前由旧脚本创建的 `tenant-<ws>` SA 可原样纳管：`kubectl ws access adopt-legacy`（不轮换 UID，零中断）。
     - 旧脚本 `hack/issue-kubeconfig.sh` 已改为兼容转发至 `kubectl-ws`。

`/dev/shm` 不属于硬件规格，由工作负载自行声明（例如 DevBox 的 `spec.shmSizePercent`）。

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
        workspace.scclabs.dev/rdma: "true"
    spec:
      priorityClassName: kp-train
      restartPolicy: Never
      containers:
        - name: trainer
          image: nvcr.io/nvidia/pytorch:24.07-py3
          command: ["torchrun", "train.py"]
```

**DevBox 准入策略**（Helm 默认开启）：租户命名空间中的 `DevBox` 必须声明 `workspace.scclabs.dev/instance-type`（标签或注解）与 `kueue.x-k8s.io/queue-name`（标签），且 `forbidDevBoxExplicitResources` 默认为 `true`（`Strict` 模式下拒绝新建 `DevBox` 手填 `spec.resources`；存量已有资源的对象仍可修改与删除）。同时通过独立绑定的 `devbox-hardening-policy`（及 `WorkloadMutator`）限制 `kueue.x-k8s.io/*` 仅放行 `queue-name`/`priority-class`、拦截池/系统污点容忍、拒绝 MIG/RDMA 设备资源与 `overlay.nri.scclabs.dev/*` 注解。

**Webhook 豁免**：`devbox.scclabs.dev/workload-role=helper` 的辅助 Pod、以及 Workspace 的伴生构建命名空间 `<ns>-build` 不在注入范围内。

## 8. Harbor 集成

配置 `harbor.url`（或 `--harbor-url`）后，每个 Workspace 对应一个 Harbor 私有项目。

| 行为 | 说明 |
| --- | --- |
| 项目命名 | 默认取 `status.namespace`；`harbor.projectPrefix` 仅用于兼容旧集群（如 `ws-`） |
| 项目覆盖 | `spec.registry.project` 创建时可指定，之后不可变；`library`、`default`、`kube-*`、`kubeport-system` 与公共项目名为保留名，命中进入 `Conflict` |
| 所有权 | 项目标签 `scclabs.dev/owner=<clusterName>/<workspaceUID>`；同名项目标签不符时拒绝接管（`RegistryConflict`，每 5 分钟重试） |
| 接管 | `spec.registry.allowAdopt: true` 时认领无标签项目；属于其他 Workspace/集群的项目只共享不重新打标签 |
| 凭据 | 双槽位 robot `<project>-<cluster>-{pull,push}-{a,b}` 自动轮换；拉取凭据写入 `<ns>/workspace-registry-pull` 并挂到 `default` ServiceAccount，推送凭据写入 `<ns>-build/workspace-registry` |
| 关闭 | `spec.registry.enabled: false` 吊销 robot 并删除上述 Secret |
| 配额 | `spec.registry.storageQuota` 由项目所有者同步；`harbor.storageQuotaBytes` 为默认值 |
| 删除 | `spec.registry.deletionPolicy: Delete` 只删除本 Workspace 拥有的空项目，非空或共享项目一律保留 |

`status.registry` 只暴露非敏感信息（`ociPrefix`、`publicOciPrefix`、`consoleURL`、`apiURL`、`pullSecret`、`pushSecret`、`phase`、`message`）。

**控制器凭据**：`harbor.existingSecret` 中的用户名/密码建议使用 system 级 robot（`robot$<name>`），而非 Harbor admin。Harbor 要求父 robot 自身持有其签发出去的全部权限，至少需要：

| 范围 | 权限 |
| --- | --- |
| system（`namespace: /`） | `project:create,list`；`robot:create,delete,list,read`；`quota:read,update,list`；`label:create,read` |
| 全部 project（`namespace: *`） | `project:read,update,delete`；`label:create,list,read`；`robot:create,delete,list,read`；`repository:pull,push,list,read`；`member:create`（仅 OIDC 组绑定需要）；`quota:read` |

Robot 过期后控制器将失去 Harbor 访问权限，请设置较长有效期或定期轮换。多集群共用一个 Harbor 时，`harbor.clusterName` 必须唯一，否则各集群会互相轮换对方的 robot。

## 9. 观测与运维

### 9.1 指标

metrics 服务默认 `:8443` HTTPS 并要求鉴权（`--metrics-secure`）。暴露的指标：

| 指标 | 说明 |
| --- | --- |
| `workspace_resourcepool_gpu_total` / `_allocated` / `_free` | 池容量 |
| `workspace_resourcepool_gpu_reclaimable_spot` | 可回收 Spot 卡数 |
| `workspace_resourcepool_gpu_hot_spare` | N+1 热备卡数 |
| `workspace_compute_guaranteed_gpus` | 租户保底卡数 |
| `workspace_ready` | Workspace 就绪状态 |

### 9.2 常用检查

```bash
kubectl get it,rp,ws
kubectl get priorityclass | grep kp-
kubectl get resourceflavors.kueue.x-k8s.io,cohorts.kueue.x-k8s.io
kubectl get clusterqueue,localqueue -A
kubectl get ws team-llm -o jsonpath='{.status}' | jq .
kubectl get rp elastic-5090-rdma -o yaml
kubectl get nodes -o custom-columns=\
NAME:.metadata.name,\
GPU:.metadata.labels.workspace\\.scclabs\\.dev/gpu-model,\
RDMA:.metadata.labels.workspace\\.scclabs\\.dev/rdma,\
PROV:.metadata.labels.workspace\\.scclabs\\.dev/provisioning,\
AUTOPOOL:.metadata.labels.workspace\\.scclabs\\.dev/auto-pool
```

### 9.3 排查

| 现象 | 检查 |
| --- | --- |
| `Ready=False (NamespaceConflict)` | 目标 Namespace 已存在且 `workspace.scclabs.dev/name` 不是该 Workspace |
| `Ready=False` 且提示 `resource pool ... does not exist` | `spec.resourcePools` 引用了不存在的池 |
| `QueuesProjected=False (KueueNotInstalled` / `Disabled)` | 集群缺少 Kueue `v1beta2`，或关闭了 Kueue / ResourcePool（如 `profile=basic` 或 `--enable-kueue=false`） |
| `NetworkIsolationReady` 为 `DegradedNoCilium` | 配置了 `egressAllowDomains` 但没有 Cilium |
| Pod 被 Webhook 拒绝 | InstanceType 不存在，或在非 RDMA 规格上声明 `rdma=true` |
| DevBox 创建被拒 | 缺少 instance-type 或 queue 标签（见第 7 节） |
| `RegistryConflict` | Harbor 同名项目归属其他 Workspace/集群；按第 8 节接管或改名 |
| Pod 因 `exec format error` 崩溃 | 镜像架构不对，需 linux/amd64 |
| 潮汐池不交还 | `status.drainingWorkloads > 0`，检查残留 Pod 与 VolumeAttachment |

## 10. 开发

### 10.1 目录结构

```text
cmd/main.go                    Manager 入口：flag、缓存、控制器与可选 Webhook 注册
api/v1alpha1/*_types.go        CRD Schema（Workspace、ResourcePool、InstanceType）
internal/controller/           四个控制器与 envtest 测试
internal/webhook/              可选 InstanceType PodMutator
pkg/platform/                  平台 ConfigMap 解析与缓存
pkg/naming/                    Workspace、队列、标签、污点与 Flavor 命名
pkg/instancetype/              节点硬件识别、切片推导与规格校验
pkg/resourcepool/              Cron 解析与潮汐状态机
pkg/capacity/                  N+1 不变量、根 Cohort 与队列瀑布流推导
pkg/kf/                        Kueue（v1beta2）与 Cilium unstructured 构造
pkg/harbor/                    Harbor v2 API 客户端
pkg/metrics/                   Prometheus 指标
config/                        kustomize 清单（CRD、RBAC、manager）
charts/workspace/              Helm Chart（CRD 为生成物副本）
```

### 10.2 规则

- 禁止手工编辑生成物：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`**/zz_generated.*.go`。
- 修改 `*_types.go` 或 RBAC 标记后执行 `make manifests generate`，并把 `config/crd/bases/` 同步到 `charts/workspace/templates/crd/`。
- 日志遵循 `logcheck`：首字母大写、结尾无句号、指明对象类型、键值对成对。
- `depguard` 禁止导入 `sort`，用标准库 `slices`。

### 10.3 校验

```bash
make manifests generate
make fmt vet
make lint
make test          # envtest；离线时设置 KUBEBUILDER_ASSETS 或直接 go test ./...
make helm-lint
```

`make test` 需要 `setup-envtest` 下载与 `k8s.io/api` 版本匹配的二进制；无法联网时用 `go test ./...` 跳过 envtest 套件。

### 10.4 发布

推送 `v*` tag 触发 `.github/workflows/release.yml`：用 ko 构建 linux/amd64/arm64 镜像并发布 Chart 到 `oci://ghcr.io/scclabs/charts`。Chart 版本与应用版本保持一致，升级时更新 `charts/workspace/Chart.yaml`。
