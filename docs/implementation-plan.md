# `workspace` 架构重构、解耦简化、极致性能规模化与安全零缺陷实施方案

> **基线版本**：`v0.25.0`（commit `944de32`）  
> **适用范围**：`api/v1alpha1`、`cmd/`、`internal/controller/`、`internal/webhook/`、`internal/cli/ws/`、`pkg/`、`charts/workspace/`、`config/`、`docs/`、`hack/`、`Makefile`  
> **文档性质**：基于全仓代码逐文件审计与基准测试生成的工程实施方案

---

## 1. 目标与现状基线

### 1.1 核心目标矩阵

| 维度 | 目标 | 工程化落地口径 |
|---|---|---|
| **安全与权限** | 零安全漏洞、零权限泄露 | 清零已审计出的 2 个 Critical、5 个 High、5 个 Medium 安全缺陷，收紧控制器与租户 RBAC 最小权限边界 |
| **程序正确性** | 零 Bug、零数据竞争 | 修复已审计出的 4 个 Critical、15 个 Moderate 逻辑/并发/边界缺陷，建立 `-race` + envtest（含真实 Cache Transform）+ Fuzz + 幂等性属性测试门禁 |
| **外部解耦** | 尽可能不耦合其他项目 | 确立「Core 内核零外部耦合 + Integration 可插拔适配层」边界，剥离对 Kueue/Cilium/Multus/Gateway API/DevBox/TrainJob/`imgbuild`/`obs` 的硬编码耦合 |
| **设计简化与清理** | 简化设计与实现、清理历史遗留 | 删除死代码与写而不读的子系统（如 `ClusterStateIndex` 682 行）、消除 ~450 行重复同步逻辑、清理所有 `Namespace*`/`project-member-*`/`issue-kubeconfig.sh` 历史残留 |
| **一致性治理** | 实现、文档、接口、Chart 强一致 | 修复 `docs/`、`charts/`、`config/rbac/`、`config/samples/`、`Makefile`、`kubectl-ws` 全部漂移项，并将 `hack/verify-consistency.sh` 升级为 CI 强门禁 |
| **性能 / 资源 / 规模** | 性能、资源效率、支撑规模向 **10,000x** 级跃迁 | 消除全部 $O(N^2)$ 扫描、热路径同步 APIServer RTT、无缓冲读取与无效内存拷贝；修复水平分片并设计 Cell 级多集群联邦架构（详见 §1.3 物理边界说明） |

### 1.2 当前基线测量（Apple M1 Pro, Go Benchmark）

在 commit `944de32` 上实测基线数据（`go test -bench=. -benchmem -benchtime=200ms`）：

| 基准项 | 基线耗时 | 内存分配 | 分配次数 | 关键问题 |
|---|---:|---:|---:|---|
| `BenchmarkApplyIfChanged_SteadyStateNoOp` | `74,429 ns/op` | `40,879 B/op` | `515 allocs/op` | 稳态无变更仍走完整 DeepCopy + Diff |
| `BenchmarkClusterStateIndex_NodeUpsert` | `6,808 ns/op` | `25,296 B/op` | `15 allocs/op` | **写而不读的死子系统**，每次 Node 事件白白克隆 |
| `BenchmarkBuildNamespaceQueues_10000` | `5,074,763 ns/op` | `12.8 MB/op` | `20,000 allocs/op` | 大规模队列投影分配过高 |
| `BenchmarkComputeClusterCapacity_1000Nodes_50Pools_10000Queues` | `835,882 ns/op` | `9,986 B/op` | `31 allocs/op` | 非 0 分片每次 Workspace Reconcile 退化触发全量重算 |
| `BenchmarkPodMutator_Handle_Create` | `23,494 ns/op` | `14,490 B/op` | `153 allocs/op` | 生产环境还额外叠加 **1–5 ms 同步 APIServer GET**（`verifyPodControllerOwner`） |
| `BenchmarkWorkloadMutator_Handle_Update_JobSet` | `30,875 ns/op` | `17,321 B/op` | `111 allocs/op` | 与 VAP 重复执行大量安全校验 |
| `BenchmarkNodeTransform_10kNodes` | `288.5 ns/op` | `448 B/op` | `3 allocs/op` | 误删非 `Ready` Condition 导致健康检查失效 |

### 1.3 关于「10,000 倍」目标的严谨工程边界

为避免空洞口号，本方案将「性能 / 资源消耗 / 支撑规模 10,000x」明确拆解为 **可验证的算法/架构级收益** 与 **Kubernetes/Go 运行时物理下界**：

1. **可真实达成 $10^3\times \sim 10^5\times$ 提升的关键路径**：
   - **队列清理扫描**：`pruneStaleWorkspaceQueues` 从 $O(W \times 3W)$ 全集群标签扫描（$W=10,000$ 时 3 亿次标签比对）→ $O(1)$ Field Index 精确查询（`IndexQueueNamespace`），CPU 与内存分配降低 **$>10,000\times$**。
   - **非 0 分片硬件目录读取**：从每次 Reconcile 退化全量 `List(Nodes)+List(Pools)+ComputeClusterCapacity`（10–100 ms）→ 原子指针读取预计算快照（~50 ns），延迟降低 **$>100,000\times$**。
   - **Webhook 属主验证**：`verifyPodControllerOwner` 从同步直连 APIServer GET（2–5 ms RTT）→ 本地缓存/Informer 命中（~50 ns），热路径延迟降低 **$40,000\times \sim 100,000\times$**。
   - **共享资源同步扇出**：`NamespaceSyncReconciler` 1 个共享 Secret 变更从 $12W$ 次无缓存 APIServer 直连请求（$W=10,000$ 时 12 万次）→ **0 次无缓存读**（全走 Informer 缓存 + 内容哈希短路），APIServer 读负载降低 **$>10,000\times$**。
   - **稳态 Reconcile 开销**：`ApplyIfChanged`（74.4 µs/子资源 × 8–10 子资源 ≈ 700 µs）→ Generation/ConfigHash 短路（~50 ns, 0 alloc），单 Workspace 稳态 CPU 与分配降低 **$>10,000\times$**。
2. **物理边界与多集群扩展**：
   - 单个 Go 进程存在运行时常驻内存底噪（~25–40 MiB），因此「资源消耗降低 10,000 倍」的目标度量口径为 **单租户/单节点边际内存与稳态 CPU 消耗**（从每租户数百 KB 缓存 + 周期性全量扫描降至 <1 KB 边际内存与近零稳态 CPU），以及消除所有冗余 Informer 与死内存结构。
   - 单个 Kubernetes 集群受限于 etcd 8 GB 容量与 kube-apiserver 吞吐（通常上限约 5,000–15,000 节点、~10,000 Namespace）。本方案通过 **修复并完善单集群水平分片（支持 10,000+ Workspaces/集群）+ Cell 化多集群联邦控制面（支持 100,000+ ~ 1,000,000+ Workspaces 跨集群线性扩展）** 实现规模级跃迁。

---

## 2. P0：安全漏洞、权限泄露与高危 Bug 清零

本章节所有条目均须在 **Wave 0** 优先修复并补充不可回退的自动化测试。

### 2.1 安全漏洞与权限泄露修复清单（S1–S14）

| 编号 | 级别 | 位置 | 缺陷与攻击面 | 修复方案 |
|---|---|---|---|---|
| **S1** | **CRITICAL** | `charts/workspace/templates/admission/httproute-policy.yaml:42-48`<br>`charts/workspace/templates/rbac/integration-gateway-api-roles.yaml:18-30` | `workspace-edit`/`workspace-admin` 授予了 `grpcroutes` 的完整 CRUD，但 `httproute-policy` VAP 仅匹配 `httproutes`，完全漏掉 `grpcroutes`；租户可创建任意 `spec.hostnames`/`parentRefs` 的 `GRPCRoute` 劫持跨租户流量或挂载未授权 Gateway | 在 `httproute-policy.yaml` 的 `matchConstraints.resourceRules` 中加入 `"grpcroutes"`，并补充 `GRPCRoute` CEL 拦截测试 |
| **S2** | **CRITICAL** | `charts/workspace/templates/rbac/workspace-platform-client.yaml:10-14`<br>`charts/workspace/templates/_helpers.tpl:250-255`<br>`cmd/main.go:392`<br>`internal/webhook/security_guards.go:56-79` | Tier 1 账号 `workspace-platform-client` 创建在 `.Release.Namespace`，而所有 VAP 和 Webhook 均无条件豁免整个 `system:serviceaccount:<Release.Namespace>:` 前缀，导致 Tier 1 账号获得 Tier 0 超级豁免，绕过所有租户安全策略 | 1) 将受信任前缀收窄为精确的控制器 SA：`system:serviceaccount:<Release.Namespace>:<manager-sa-name>`；<br>2) 将 `workspace-platform-client` 迁移至 `managersNamespace`（独立于控制器命名空间） |
| **S3** | **HIGH** | `internal/webhook/caches.go:60-64,105-125`<br>`internal/webhook/security_guards.go:595-643` | `pvcMaskCache` 键仅含 `{namespace, claimName, rulesKey}`（无 UID/TTL），Bound 的非掩码 PVC 会永久缓存 `matched: false`；租户删除并重建同名 PVC 为敏感 CSI（如 JuiceFS）即可绕过 CSI 凭证掩码 | 1) 取消永久负缓存，为 `pvcMaskCache` 增加短 TTL（如 5–10s）并在键中纳入 PVC UID（从缓存读取 PVC 元数据）或通过轻量 PVC Informer 监听 Delete/Update 主动失效；<br>2) 仅对不可变属性（Bound PVC + UID 匹配）做正/负缓存 |
| **S4** | **HIGH** | `charts/workspace/templates/rbac/workspace-admin.yaml:29-42`<br>`charts/workspace/templates/rbac/workspace-edit.yaml:63-80`<br>`charts/workspace/templates/rbac/workspace-external-runner.yaml:42-63` | 1) `workspace-admin`（及 `allowSecrets=true` 的 runner）对本命名空间所有 Secret 拥有 `get/list/watch`，VAP 无法拦截读操作，可直接读取平台同步的敏感凭证；<br>2) `workspace-edit` 对所有 Pod 拥有 `pods/exec`/`attach`/`portforward`，无隔离地 exec 进入平台 helper Pod 或 `trusted-workload` Pod | 1) 架构原则：禁止将高敏平台凭证直接下发到租户可 `get` 的命名空间 Secret（改用短期投影 Token / CSI / 独立平台命名空间）；文档与 `doctor` 明确告警；<br>2) 将平台 helper Pod 隔离至专用非租户命名空间，或增加对 `pods/exec` 的 ValidatingWebhook 校验（拒绝非受信任调用者 exec 到带 `trusted-workload=true` / `workload-role=helper` 标签的 Pod） |
| **S5** | **HIGH** | `charts/workspace/templates/rbac/manager-role.yaml:126-147`<br>`config/rbac/role.yaml:7-22,125-135,170` | 控制器 `manager-role` 拥有集群级 `secrets` 与 `configmaps` 的全量 CRUD（一旦控制器被攻陷等同 cluster-admin）；且 `config/rbac/role.yaml` 与 Helm Chart 严重漂移 | 1) 将源 Secret/ConfigMap 读权限下沉为 `workspace-system`（及配置源命名空间）内的 `Role`；<br>2) 对租户命名空间的 Secret/ConfigMap 写权限通过独立 `workspace-sync` 模块开关按需授予，禁用共享 Secret 同步时不授予集群级 `secrets` 权限；<br>3) 彻底消除 `config/rbac/role.yaml` 与 Helm `manager-role.yaml` 漂移 |
| **S6** | **HIGH** | `internal/webhook/optional_guardrails.go:82-89`<br>`charts/workspace/templates/admission/tenant-policy.yaml:275-285`<br>`charts/workspace/templates/admission/config-env-policy.yaml:36-39` | `envFrom` + `ConfigMap` TOCTOU 绕过：租户创建空 ConfigMap，Pod 设 `envFrom.prefix: "N"` 通过准入，随后向 ConfigMap 写入 `VIDIA_VISIBLE_DEVICES: "all"` 绕过检查，容器启动时注入 `NVIDIA_VISIBLE_DEVICES=all` | 在 VAP 与 Go Webhook 中统一禁止任何可能拼出 `NVIDIA_VISIBLE_DEVICES` / `NVIDIA_MOUNT_DEVICES` 的 `envFrom.prefix`（即 `prefix` 为目标变量名的任意非空真前缀或以 `NVIDIA` 开头），并对齐 `optional_guardrails.go` 与 `tenant-policy.yaml` |
| **S7** | **HIGH** | `pkg/platform/config.go:70-95`<br>`charts/workspace/templates/admission/{tenant,hardening,job-helper}-policy.yaml`<br>`charts/workspace/templates/webhook/mutating-webhook-configuration.yaml:244-262` | 配置自定义 `gateway.dedicatedWorkspaceLabel` / `dedicatedNamespaceLabel`（非 `gateway.scclabs.dev/` 前缀）时，VAP 硬编码前缀且 `PodMutator` 不拦截 Pod `UPDATE`，租户可在 Pod `UPDATE` 时伪造标签绕过 NetworkPolicy | 1) 限制自定义 gateway 标签必须位于受控命名空间前缀下，或由 Helm 模板将配置的标签名动态注入 VAP；<br>2) 在 VAP 中保护 Pod `UPDATE` 不得新增/篡改受控标签 |
| **S8** | **MED-HIGH** | `internal/webhook/workload_webhook.go:365-370,507`<br>`charts/workspace/templates/webhook/mutating-webhook-configuration.yaml:49-55` | `WorkloadMutator` 仅在 `CREATE` 检查伪造的 `controller: true` `ownerReferences`，且 `skip-noop-update` 未比较 `ownerReferences`；租户可在 `UPDATE` 注入伪造 `ownerReference` 跳过 `max-exec-time-seconds` 与多机 RDMA 校验 | 1) 在 `skip-noop-update` CEL 中增加 `object.metadata.?ownerReferences.orValue([]) != oldObject.metadata.?ownerReferences.orValue([])`；<br>2) 在 `WorkloadMutator` 的 `UPDATE` 路径强制校验非受信任调用者不得新增或篡改 `ownerReferences` |
| **S9** | **MED-HIGH** | `internal/webhook/pod_webhook.go:341-420`<br>`internal/webhook/workload_webhook.go:1631-1644` | `pods/ephemeralcontainers` 更新跳过 `NET_RAW` capability 剔除与 egress proxy 环境变量注入；`validateTenantEphemeralContainers` 遗漏 `Ports` 校验 | 在 `handleEphemeralContainersUpdate` 中补齐 `ensureContainerDropNetRaw` 与 `applyEgressProxyEnv`，并在校验构造中保留 `Ports` 字段 |
| **S10** | **MEDIUM** | `internal/webhook/security_guards.go:81-84`<br>`charts/workspace/templates/admission/{tenant,hardening,image}-policy.yaml` | 无条件信任 `system:node:*`，即便 kubelet 正常不应对租户 Workload/Pod 执行 `CREATE`/`UPDATE`（仅更新 `pods/status`） | 移除 `system:node:*` 在租户 Workload/Pod 创建更新准入中的无条件豁免（保留对 `pods/status` 等非拦截子资源的天然放行） |
| **S11** | **MEDIUM** | `charts/workspace/templates/admission/workload-queue-policy.yaml:120-128`<br>`charts/workspace/templates/admission/devbox-policy.yaml:78-86` | `workload-queue-policy` 的 Spot `priorityClassName` 仅覆盖 `Job`/`CronJob`，漏掉 `JobSet`/`TrainJob`/`RayJob`/`LWS` 等；`devbox-policy` 未保护 `labels` 中的敏感键及 hostNamespace/privileged | 补全 VAP 对全部支持工作负载的 Spot PriorityClass 校验与 `devbox-policy` 标签/安全上下文校验，避免 Webhook 关闭时出现防线缺口 |
| **S12** | **MEDIUM** | `pkg/access/token.go:31-48`<br>`pkg/access/grant.go:115-131,207-231`<br>`pkg/access/client.go:170-175` | 1) `CreateToken` 无最大 TTL 上限，且不检查 SA 是否已 `suspended` 或已 `expires-at`；<br>2) `Grant()` 未调用 `ValidateTargetNamespace`；<br>3) `wsName == ""` 时 `grantServiceAccount` 会静默覆写已有 SA 的 `LabelAccessNamespace` 造成单 SA 跨命名空间提权；<br>4) `ParseExpiration` 接受过去时间 | 1) `CreateToken` 校验 SA 未挂起/未过期并强制最大 TTL 上限（默认如 30d，可配置）；<br>2) `Grant()` 强制调用 `ValidateTargetNamespace`；<br>3) `grantServiceAccount` 发现已有 SA 绑定到其他命名空间时立即拒绝报错；<br>4) `ParseExpiration` 拒绝过去时间 |
| **S13** | **MEDIUM** | `pkg/platform/validate.go:281-335,374-428`<br>`pkg/platform/loader.go:160-163` | 1) `EgressProfile.HTTPProxy` 允许带明文账密（`http://user:pass@proxy`）注入所有租户容器环境变量，`NoProxy` 未校验控制字符/换行；<br>2) 多个平台配置字段（`Ingress.Domain`、`Gateway.*`、`PodSecurity.*` 等）缺乏格式校验；<br>3) `Loader.Get` 遇非法 YAML 无 LKG（Last-Known-Good）回退，导致全集群 Webhook 500 阻断 | 1) `validate.go` 拒绝 `HTTPProxy` 中的 `User` 信息，校验 `NoProxy` 仅允许合法主机/CIDR 字符，并补齐其余字段格式校验；<br>2) `Loader` 引入原子 LKG 快照回退 + Prometheus 告警指标 `workspace_platform_config_invalid` |
| **S14** | **LOW** | `charts/workspace/templates/rbac/workspace-admin-role.yaml:24`<br>`config/rbac/{workspace,resourcepool}_admin_role.yaml:21` | 辅助管理员角色使用 `verbs: ['*']` | 替换为显式枚举动词列表 `["get", "list", "watch", "create", "update", "patch", "delete"]` |

### 2.2 高危与中危程序 Bug 修复清单（B1–B19）

#### A. 控制器层（Critical / Moderate）

| 编号 | 级别 | 位置 | 缺陷描述 | 修复方案 |
|---|---|---|---|---|
| **B1** | **CRITICAL** | `internal/controller/scale_helpers.go:279-288` | `StripNodeCacheTransform` 丢弃了除 `NodeReady` 外的所有 `node.Status.Conditions`，导致 `ResourcePool.spec.healthCheck.unhealthyNodeConditions` 与 `autoTaintUnhealthy` 在生产环境 **完全失效**（单元测试因 fake client 不执行 Transform 而漏检） | 在 `StripNodeCacheTransform` 中保留所有 `Condition.Status != False` 的异常条件，或按配置白名单保留健康检查相关 Condition（仅裁剪 `Message` 长度以控内存），并补充带真实 Transform 的集成测试 |
| **B2** | **CRITICAL** | `internal/controller/workspace_controller.go:529-558` | `WorkspaceReconciler` 缺失对 `ClusterQueue`、`RoleBinding`、`NetworkPolicy`/`CiliumNetworkPolicy`/`MultiNetworkPolicy`、`ResourceQuota`、`LimitRange`、`LocalQueue`、`ReferenceGrant`、`StorageClass` 的 Watch：导致 GPU 计量/Showback（`accrueWorkspaceGPUSeconds`）长时间不更新且误差极大、临时 `RoleBinding` 过期不触发回收、被手动篡改/删除的子资源无法自愈 | 按已启用的模块按需注册轻量 Predicate Watch（仅对 `managed-by=workspace` + `Generation`/关键状态变更触发，避免回声风暴），并确保 `ClusterQueue` 用量变更以防抖方式驱动 GPU 计量更新 |
| **B3** | **CRITICAL** | `internal/controller/resourcepool_controller.go:197-210,237-240`<br>`internal/controller/node_accounting.go:120-128` | `NodeAccountingStore` 在 `SetupWithManager` 初始 List 时 `extraGPUs == nil`，`syncAccountingExtraGPUs` 直到后续 Reconcile 才执行且仅影响新事件，导致启动前已存在的非 NVIDIA GPU（Ascend/AMD/MIG）Pod 永久计为 0 GPU | 启动前先从 `PlatformLoader` 预加载 `cfg.GPU.ResourceNames` 初始化 `NodeAccountingStore`；当 `extraGPUs` 变更时触发一次性基于本地缓存的增量重算 |
| **B4** | **CRITICAL** | `internal/controller/workspace_lifecycle.go:134-178` | `WorkspaceTemplate` 的 `TemplateSyncOnce` 契约要求「仅在创建时应用一次默认配置」，但 `resolveTemplateDefaults` 每次 Reconcile 都拉取最新模板并重合并，静默篡改生产租户配置 | 当 `ws.Status.AppliedTemplate != nil` 且 `syncPolicy == Once` 时，跳过模板重新拉取与合并（或将初次合并结果持久化至不可变快照/注解），严格遵守 `Once` 契约 |
| **B5** | **HIGH** | `internal/controller/resourcepool_controller.go:157-161` | `checkAndConsumeDebounce` 在 `pool == nil` 分支内解引用 `pool.Name`，触发 nil pointer panic | 拆分 `if pool == nil { return true }` 守卫置于 `pool.Name` 访问之前 |
| **B6** | **MEDIUM** | `internal/controller/workspace_lifecycle.go:532-564` | Namespace SSA 创建/更新后立即用本地缓存 `r.Get` 回读，缓存未同步导致新 Workspace 瞬态 `Phase=Failed` 或误报 `DegradedUnprotectedPodNetns` | 直接使用 SSA 返回的最新 `Namespace` 对象（`ensureNamespaceWithAdopted` 返回 `*corev1.Namespace`），消除二次读与缓存竞争 |
| **B7** | **MEDIUM** | `internal/controller/workspace_lifecycle.go:556` | `reconcileSharedResources` 返回的 `requeue`（如新建命名空间等待 `default` SA 创建的 2s 重试）被 `_` 丢弃，导致 `imagePullSecrets` 漏挂载 | 保留并合并 `requeue` 至 `WorkspaceReconciler` 返回的 `ctrl.Result` |
| **B8** | **MEDIUM** | `internal/controller/workspace_network.go:201-204,241` | 平台关闭 `GatewayAPI` 后，`reconcileReferenceGrant` 与 `cleanupNetworkStage` 均直接早退，导致所有租户命名空间残留孤儿 `workspace-gateway-access` `ReferenceGrant` | 当 Gateway 集成关闭时执行主动清理（若 CRD 存在则删除由本控制器管理的 `ReferenceGrant`） |
| **B9** | **MEDIUM** | `internal/controller/workspace_controller.go:307-308` | 同时返回非零 `RequeueAfter` 与非 nil `err`（controller-runtime 反模式，会忽略 `RequeueAfter` 并产生告警） | 有错时仅返回 `ctrl.Result{}, err`；仅在无错且未完成时返回 `ctrl.Result{RequeueAfter: ...}, nil` |
| **B10** | **MEDIUM** | `internal/controller/resourcepool_controller.go:280-282` | `isPlatformConfig` 仅校验名称未校验命名空间 | 补充 `o.GetNamespace() == r.platformNamespace()` 校验 |
| **B11** | **MEDIUM** | `internal/controller/cohort_controller.go:157-163` | 未 Watch `Cohort`/`ResourceFlavor`/`Topology`，手工误删 `root-gpu-pool` 或受管 `ResourceFlavor` 无法自愈 | 对受管 `Cohort`/`ResourceFlavor`/`Topology`（带 `managed-by=workspace` 标签）增加轻量 Watch |
| **B12** | **MEDIUM** | `internal/controller/quota_shared.go:78-87` | 多厂商 GPU 场景下 `WorkspaceQuota.MaxGPUs` 对每种 GPU 资源名独立设置上限，允许总 GPU 达到 $K \times \text{MaxGPUs}$ | 在 API 与配额说明中明确按单资源族/多资源名语义，或在 Webhook 层汇总校验跨资源名总 GPU 上限不超过 `MaxGPUs` |

#### B. Webhook、CLI、Pkg 与脚本层

| 编号 | 级别 | 位置 | 缺陷描述 | 修复方案 |
|---|---|---|---|---|
| **B13** | **HIGH** | `internal/cli/ws/access.go:319-321` | `ServiceAccounts().Update` 失败返回 `(nil, err)` 覆盖 `sa`，随后 `fmt.Errorf(..., sa.Name, err)` 必然 nil pointer panic | 错误日志改为引用 `updated.Name` |
| **B14** | **HIGH** | `internal/webhook/adapter_trainjob.go:216-542` | `podTemplateOverrides` 与 `runtimePatches` 校验遗漏 `resources` 字段，允许未授权的 MIG/RDMA/超额 GPU 请求绕过 TrainJob 准入导致 Kueue 配额账目失真 | 在 `validateTrainJobRuntimePatchesSlice` 与 `validateTrainJobOverridesAndPatches` 中接入统一的容器 `resources` 校验器 |
| **B15** | **HIGH** | `internal/webhook/adapter_devbox.go:107-116` | `applyDevBoxAdapter` 吞掉 `InstanceType` `NotFound` 错误，放行不存在的 InstanceType | 与 `PodMutator`/`WorkloadMutator` 对齐，明确拒绝不存在的 `InstanceType` |
| **B16** | **MEDIUM** | `pkg/platform/validate.go:282,324-330` | `validateEgressProfiles` 错误地将「单命名空间最多 1 个带 `httpProxy` 的 profile」实现为「全局配置最多 1 个」，且 map 遍历导致报错非确定性 | 移除全局单代理错误限制（仅在命名空间生效 profile 聚合时校验唯一性），并对 profile 名称排序保证报错确定性 |
| **B17** | **MEDIUM** | `pkg/access/rotate.go:151-170,198-200`<br>`pkg/access/grant.go:338-344` | 1) 并发 `Rotate` 同一 SA 时，`waitServiceAccountGone` 看到 `cur.UID != origUID` 返回 nil，导致第二个调用者误删刚轮换的新 SA；<br>2) `RoleBinding` `RoleRef` 变更采用先删后建，若 `Create` 失败会令租户权限清零 | 1) `waitServiceAccountGone` 在检测到新 UID 时直接返回并发冲突错误由调用方重试/放弃；<br>2) `RoleRef` 变更时采用「先建临时或基于 ResourceVersion 校验 + 失败回滚/重试」策略 |
| **B18** | **MEDIUM** | `internal/cli/ws/service.go:234`<br>`internal/cli/ws/kube.go:239-246`<br>`internal/cli/ws/dryrun.go:210-212`<br>`pkg/kf/kueue.go:519-538`<br>`pkg/instancetype/instancetype.go:670-692` | 1) `ResolveWorkspaceNamespace` 用 `s.PlatformNS` 而非 `s.platformNS()`，空值时绕过 `workspace-system` 保留检查；<br>2) `LoadClients` 强制解析 `current-context`，导致 in-cluster 或无 context 时只读命令全部失败；<br>3) `dry-run -n` 误给集群级对象打上 `metadata.namespace`；<br>4) `parseUnstructuredGPUQty` 未防 `int32` 溢出；<br>5) `GPUSliceCounts(<=0)` 返回 `[0]`/`[-1]` | 逐项修复：`s.platformNS()`、延迟解析 kubeconfig endpoint（仅签发 kubeconfig 命令调用）、通过 RESTMapper 判断 Scope 后再设置 namespace、`int32` 饱和钳位、切片函数 `<=0` 返回 `nil` |
| **B19** | **MEDIUM** | `internal/webhook/patch.go:451`<br>`charts/workspace/templates/rbac/workspace-platform-roles.yaml:267-268`<br>`hack/sync-chart-crds.sh:6-26`<br>`Makefile:147,273,281-282` | 1) `patch.go:451` 对 Pod 级 `spec.resources` 硬编码 `hasClaims=false` 覆盖 DRA claims；<br>2) `adopt-scope-policy` CEL 未用 `.?syncPolicy.orValue('Once')`；<br>3) `sync-chart-crds.sh` 未切到仓库根目录且脆弱依赖第 1 行为 `---`；<br>4) `Makefile` 使用 `curl \| bash` 安装 Helm、BSD `sed` 不兼容、带端口镜像 `IMG` 切割出错 | 逐项加固：读取真实 `Claims`、补全 CEL 可选链、`sync-chart-crds.sh` 固定仓库根路径并改用稳健模板封装、`Makefile` 校验 Helm 版本/checksum 并用 POSIX 兼容方式解析镜像与 Dockerfile |

---

## 3. 架构解耦方案（尽可能不耦合其他项目）

### 3.1 目标分层架构：Core 内核 vs 可插拔 Integration 适配层

```mermaid
flowchart TD
    subgraph Core["workspace Core（零外部项目耦合）"]
        API["Core API: Workspace / WorkspaceTemplate / ResourcePool / InstanceType"]
        CtrlCore["Core Controllers: Namespace / Quota / LimitRange / K8s NetworkPolicy / Identity"]
        WebCore["Core Admission: PSS / Resource Guard / Label Guard / VAP"]
        CLI["kubectl-ws（纯 client-go，零 controller-runtime 依赖）"]
    end

    subgraph Ports["抽象接口与声明式配置（Extension Points）"]
        P1["QueueProvider Interface"]
        P2["NetworkEngine Interface"]
        P3["WorkloadAdapter Registry（配置驱动）"]
        P4["HardwareDescriptor Schema（配置驱动）"]
    end

    subgraph Plugins["可选外围集成（独立目录 / 按需启用 / 零侵入）"]
        I1["integrations/kueue（Kueue v1beta2）"]
        I2["integrations/cilium（CiliumNetworkPolicy）"]
        I3["integrations/multus（MultiNetworkPolicy / RDMA）"]
        I4["integrations/gateway（Gateway API ReferenceGrant）"]
        I5["integrations/workloads（DevBox / TrainJob / Ray / JobSet / LWS）"]
    end

    Core --> Ports
    Ports --> Plugins
```

### 3.2 六大解耦改造项

1. **剥离 `pkg/kf` 大杂烩，按领域拆分可选适配包**
   - **现状**：`pkg/kf/types.go` 将 Kueue、Cilium、Multus、Gateway API 四个完全无关的第三方 API 杂糅在同一个包中。
   - **方案**：拆分为 `internal/integration/{kueue,cilium,multus,gateway}`（仅内部使用，不再作为公共 `pkg/kf` 暴露给下游形成反向依赖），Core 控制器通过窄接口（`QueueReconciler`、`NetworkPolicyBackend`、`GatewayGrantBackend`）调用；未启用集成时不注册对应 Informer、不申请对应 RBAC、不渲染对应 VAP。
2. **解耦兄弟项目（`obs` / `imgbuild` / `gateway` / `juicefs-mask` / `overlay-nri`）**
   - **现状**：`pkg/naming/naming.go`、`security_guards.go`、`workspace_lifecycle.go`、`charts/workspace/templates/_helpers.tpl` 中硬编码了 `obs.scclabs.dev/`、`imgbuild.scclabs.dev/`、`gateway.scclabs.dev/`、`-build` 命名空间后缀、`workspace-jfs-mask`、`imgbuild-registry-pull`、`observability-credentials`、`overlay.nri.scclabs.dev/*`、`spec.trashRetention`。
   - **方案**：
     - 将「受保护标签/注解前缀列表」「受保护 Secret 名称模式」「保留命名空间后缀/列表」「CSI 配置掩码规则」全部统一收敛为 `workspace-platform` ConfigMap 的 **通用声明式策略字段**（如 `security.protectedAnnotationPrefixes`、`security.protectedSecretPatterns`、`naming.reservedNamespaceSuffixes`），Core 代码中 **零出现任何第三方/兄弟项目字面量**。
     - 将 `pkg/naming/naming.go` 中的 `PriorityDevBox` / `PriorityTrain` / `PriorityInferHigh` / `PriorityTidalBatch` 抽离为平台配置项（`compute.priorityClasses`），不再由 Core 写死特定业务线名称。
     - `spec.trashRetention` 与 `CSIConfigMasks`：将通用注解透传机制抽象为 `metadata.annotations` 白名单，不在 Core CRD 中为外部存储清理器维护专用字段（下一 API 版本标记 deprecated 并在迁移期保持向后兼容）。
3. **工作负载适配器配置化（解耦 DevBox / TrainJob / Ray / JobSet / LWS / Agents）**
   - **现状**：15+ 第三方 CRD 散落在 `pod_webhook.go`、`workload_webhook.go`、`workload_adapters.go`、`adapter_devbox.go`、`adapter_trainjob.go` 与 5 个 VAP 模板中。
   - **方案**：
     - 保留标准 K8s 原生工作负载（`Pod`、`Deployment`、`ReplicaSet`、`StatefulSet`、`DaemonSet`、`Job`、`CronJob`）在 Core Webhook 中。
     - 所有第三方 CRD 通过统一的 `WorkloadAdapter` 接口注册到 `internal/integration/workloads/`，由平台配置 `integrations.<name>.enabled` 控制注册；未启用时既不挂载 Webhook 规则、也不渲染对应集成 RBAC/VAP。
     - 将 `config/rbac/workspace_roles.yaml` 与 Helm `integration-roles.yaml` 统一，Core 租户角色不再无条件硬编码第三方 CRD 权限。
4. **GPU 与硬件厂商解耦（数据驱动）**
   - **现状**：`api/v1alpha1/instancetype_types.go:41` CEL、`pkg/instancetype/instancetype.go:183-217`、`pkg/capacity/capacity.go:1060-1065`、`internal/cli/ws/dryrun.go:59-67` 硬编码了 `nvidia.com/gpu`、`amd.com/gpu`、`huawei.com/Ascend`、`scclabs.dev/cpu` 等厂商标签。
   - **方案**：
     - 在 `pkg/platform` 中定义通用的 `HardwareVendorRule`（资源名、节点型号标签键、拓扑标签键、MIG 前缀），内置默认规则但完全可配置覆盖；
     - `dryrun.go` 与 `instancetype.go` 从配置驱动读取资源名，消除硬编码。
5. **解除 `kubectl-ws` CLI 对 `controller-runtime` 的重型依赖**
   - **现状**：`cmd/kubectl-ws` 仅因 `internal/cli/ws/kube.go:37` 使用 `ctrlclient.New`，拖入了 `sigs.k8s.io/controller-runtime` 及其 OpenTelemetry/Prometheus/gRPC 传递依赖，且同时维护了 `Kube`、`WS`、`Ctrl` 三个客户端。
   - **方案**：`kubectl-ws` 统一使用轻量 `client-go`（`kubernetes.Interface` + `dynamic.Interface` 或基于 `rest.RESTClient` 的强类型小包装），彻底移除 CLI 对 `controller-runtime` 的依赖，预计可显著缩减 CLI 二进制体积与冷启动耗时。
6. **解耦 `kubectl ws doctor` 对可选组件的强假设**
   - **现状**：`doctor.go` 无条件探测 Kueue、Cilium、Multus 并假设使用 cert-manager。
   - **方案**：`doctor` 先读取 `workspace-platform` ConfigMap（或 Helm/Deployment 探测已启用模块），仅对已启用的集成做健康检查；未启用的集成标记为 `SKIP (not enabled)` 而非 `WARN`。

---

## 4. 设计简化与历史遗留清理

### 4.1 删除死代码与写而不读的子系统

| 目标 | 位置 | 规模 | 清理说明 |
|---|---|---|---|
| `ClusterStateIndex` | `internal/controller/cluster_snapshot.go` + `cmd/main.go:360` + `resourcepool_controller.go` 写路径 | **~682 行** + 测试 | 生产环境 **0 处读取**，却在每次 Node 事件克隆全部 Node 标签和 bucket map。直接删除（若后续分片优化需要只读快照，直接复用 `ClusterHardwareCatalog`） |
| `WorkspaceReconciler` 死状态跟踪 | `internal/controller/workspace_controller.go:86-94,224-274` | ~80 行 | `syncState`、`configGen`、`markNeedsFull`、`recordFullSync` 只写不读，直接删除（或在 §5.1 中重构为真正生效的稳态短路器） |
| 8 个未使用的 Cache Field Index | `internal/controller/scale_helpers.go:48-136` | ~70 行 | 除 `IndexIdentityTier`、`IndexQueueGuaranteeFamily` 与即将启用的 `IndexQueueNamespace` 外，删除其余 7 个未查询索引，避免拉起无用 Informer 与索引内存 |
| 仅测试调用的生产死函数 | `workload_webhook.go:934-989`、`namespace_common.go:53-59,235-345`、`scale_helpers.go:605-609`、`hardware_probe_controller.go:541-578`、`resourcepool_controller.go:718-724` | ~260 行 | 删除或移入对应 `*_test.go` |
| 10 个冗余单层转发包装函数 | `pkg/kf/kueue.go:233,334,542`、`pkg/instancetype/instancetype.go:156,381,402,653,855,874`、`pkg/resourcepool/resourcepool.go:205` | ~180 行 | 统一调用主函数，清理无生产调用者的历史兼容包装 |
| 死编译守卫与无效分支 | `internal/cli/ws/dryrun.go:400-412,511-516`、`internal/cli/ws/doctor.go:1022-1023`、`Makefile:184,190,203-206`（`kustomize`） | ~40 行 | 直接删除 |

### 4.2 消除大规模代码与策略重复

1. **合并 `workspace_shared.go` 与 `namespacesync_controller.go`（消除 ~450 行重复）**
   - 抽取共享组件 `internal/controller/shared_sync_engine.go`，统一实现 ConfigMap/Secret 同步、修剪与 `default` SA `imagePullSecrets` 挂载；`NamespaceSyncReconciler` 与 `WorkspaceReconciler`（当 `SyncDisabled=true` 时）共用同一套引擎。
2. **消除 VAP 与 Go Webhook 的双重校验重复**
   - **原则：纯声明式静态策略归 VAP（零网络跳转、apiserver 原生 CEL 纳秒级求值）；需要跨对象查表或执行 Mutation 的逻辑归 Go Webhook**。
   - 立即删除 `hardening-policy.yaml` 中与 `tenant-policy.yaml` / `job-helper-policy.yaml` 完全重复的 `gateway.scclabs.dev/*` 规则（每次 Pod/Workload 准入少算 ~40 行 CEL）。
   - 对已在 VAP 完整拦截的纯静态 PSS/标签校验，Webhook 中仅保留「当配置 `admissionPolicy.enabled=false` 时才启用」的开关或轻量兜底，避免双份维护漂移。
3. **简化 `WorkspaceReconciler.finalize()` 与 `WorkspaceTemplateStatus`**
   - `finalize()` 签名从 `(bool, error)` 简化为 `error`（因为 `bool` 恒等于 `err == nil`）。
   - `WorkspaceTemplate` 若不需要控制器写状态，移除空的 `WorkspaceTemplateStatus` 与 `+kubebuilder:subresource:status`（避免误导用户以为有状态汇报）。
4. **统一 CLI 客户端与 Access 逻辑**
   - 删除 `internal/cli/ws/kube.go` 中冗余的 `WS` / `restWorkspaceReader` / `ctrlWorkspaceReader` 抽象；
   - `internal/cli/ws/access.go` 与 `service.go` 直接复用 `pkg/access/grant.go` 的标签与 RoleBinding 逻辑，删除重复实现。

### 4.3 彻底清理历史遗留设计

| 遗留项 | 涉及位置 | 清理动作 |
|---|---|---|
| 已删除的 `Namespace*` 独立 CRD 残留 | `pkg/naming/naming.go:133-136,211,214,223-230,470-477,573-574`、`pkg/kf/kueue.go:417,484`、`internal/controller/resourcepool_controller.go:103`、`config/rbac/role.yaml:170`、`internal/cli/ws/{audit,capacity,doctor}.go` | 删除所有 0 引用的 `FinalizerNamespace*`、`OwnerKindNamespace*`、`AnnotationPreExistingChild`、`NamespaceIssuerRoleName` 等常量；`ClusterQueue`/`LocalQueue` 的 `LabelOwnerKind` 统一改为 `OwnerKindWorkspace`；删除 `resourcepool_controller.go:103` 的过期 RBAC 注解并重新 `make manifests` |
| 废弃脚本 `hack/issue-kubeconfig.sh` 与 `adopt-legacy` | `hack/issue-kubeconfig.sh`、`internal/cli/ws/cmd.go:762-780`、`internal/cli/ws/access.go:653-719`、`pkg/naming/naming.go:494-502` | 移除已废弃的 `hack/issue-kubeconfig.sh`（已在前序版本标记 deprecated）；在发版说明中宣告 `adopt-legacy` 退场窗口并移除历史 `tenant-<ws>` 兼容代码 |
| Pre-v0.22 遗留常量 | `pkg/naming/naming.go:146,165,425`（`LegacyLabelProvisioning`、`TaintTidalDraining`、`LegacyFlavorSuffixes`）、`pkg/resourcepool/resourcepool.go:184-185`（`PriorityTidalBatch`） | 确认无存量集群依赖后清理 |
| `project-member-*` 旧 RBAC 命名与注释 | `charts/workspace/templates/rbac/workspace-{admin,edit,view}.yaml`、`config/rbac/workspace_roles.yaml` | 统一为 `workspace-*` 命名体系，清理历史 `Project members` 注释与多余兼容绑定 |
| 残留的 `billing.costCenter` 指标标签 | `pkg/metrics/metrics.go:27-30,43,286` | `spec.billing` 已移除，`cost_center` 恒为空串，移除无效标签以降低指标基数并保持与 API 一致 |

---

## 5. 极致性能、资源消耗与规模化架构优化

### 5.1 关键瓶颈与优化收益量化表

| 优化点 | 当前实现复杂度/开销 | 优化后实现 | 预期收益倍数 |
|---|---|---|---|
| **1. `pruneStaleWorkspaceQueues`** | $O(W \times 3W)$ 全集群标签扫描（$W=10\text{k}$ 时 $3\times 10^8$ 次比对） | `client.MatchingFields{IndexQueueNamespace: ns}` $O(1)$ 索引查询 | **$>10,000\times$**（CPU & 分配） |
| **2. 非 0 分片 `HardwareCatalog`** | `Catalog.Load()==nil` → 每次 Reconcile $O(N+P)$ 全集群重算（~10–100 ms） | 跨分片共享目录快照（Leader 写入压缩 ConfigMap/Lease 或每分片轻量目录同步），原子指针读取（~50 ns） | **$>100,000\times$**（热路径延迟） |
| **3. `NamespaceSync` 共享资源同步** | 全量 `apiReader()` 直连 APIServer，1 个 Secret 变更触发 $12W$ 次无缓存请求 | 100% 走已过滤 Informer 缓存 + 源对象 `ResourceVersion`/SHA256 哈希短路 | **$>10,000\times$**（APIServer 读 QPS） |
| **4. 稳态 `WorkspaceReconcile` (`ApplyIfChanged`)** | 每次 74.4 µs/子资源 × 8–10 子资源 ≈ 700 µs, 400 KB, 5,000 allocs | 启用 `ObservedGeneration + PlatformConfigHash + ChildHash` 稳态短路（~50 ns, 0 alloc） | **$>10,000\times$**（稳态 CPU & 分配） |
| **5. `PodMutator` 属主校验** | 每次受控 Pod CREATE 同步直连 APIServer GET（2–5 ms RTT） | 本地元数据缓存 / 带 TTL 的 Sharded LRU Owner Cache（~50 ns） | **$40,000\times \sim 100,000\times$** |
| **6. `ClusterStateIndex` 死子系统** | 每次 Node 事件 6.8 µs + 25 KB + 全集群 Node 标签双份驻留内存 | 直接删除 | **100% 消除** |
| **7. `ResourcePool` Pod/Node 映射** | 每次 Pod 事件 `Get(Node)` + `List(All Pools)`；每次 Pool Reconcile 遍历全集群 Node | 维护 `Node -> PoolName` 增量倒排表（O(1) 查表，仅扫描受影响 Pool 节点子集） | **$100\times \sim 1,000\times$** |
| **8. `kubectl ws audit` / `doctor` / `platform`** | `audit` $2W+2$ 次 N+1 API 调用；`doctor` 重复 List 2 次；`platform` 150ms 轮询 N×GET | 批量 2 次带标签 List + 本地内存 Join；`doctor` 单次快照复用；Watch 替代轮询 | **$100\times \sim 2,000\times$** |

### 5.2 Track 5.1：热路径算法与零分配优化

1. **启用 `IndexQueueNamespace` 索引查询**（`internal/controller/workspace_queue.go:359-366`）
   - 将 `pruneStaleWorkspaceQueues` 中的 `MatchingLabels{LabelManagedBy: ..., LabelQueueNamespace: ns}` 改为 `MatchingFields{IndexQueueNamespace: ns}`，彻底消除 $O(W^2)$ 扫描。
2. **稳态 Reconcile 哈希短路（消除 99.9% 无效 `ApplyIfChanged`）**
   - 对 `WorkspaceReconciler` 每个子阶段（`Namespace`、`Identity`、`Network`、`Quota`、`Queue`、`SharedSync`）计算输入指纹 `stageDigest = hash(ws.Generation, platformConfigVersion, catalogHash, templateDigest)`。
   - 在内存中（及按需在 Status/Annotation）记录最近一次成功对齐的 `stageDigest`；当且仅当输入指纹变化或对应子资源 Watch 上报漂移事件时，才进入 `ApplyIfChanged`，稳态下直接 `O(1)` 返回。
   - 对 `Workspace` Finalizer 更新改用 `client.MergeFrom` Patch 替代全对象 `r.Update`（消除 409 冲突风暴）。
3. **消除控制器内的所有非必要 `apiReader()` 直连调用**
   - `namespacesync_controller.go` / `workspace_shared.go`：源 ConfigMap（已在 `platformNamespace` 缓存）、源 Secret（已在 `SharedSecretCache` 缓存）、受管目标 ConfigMap/Secret（已带 `managed-by=workspace` 标签缓存）全部切回缓存读。
   - `workspace_identity.go:44`（`default` SA）与 `workspace_quota.go:59`（`StorageClassList`）：通过元数据轻量 Informer 缓存替代每次 Reconcile 直连 APIServer。
4. **Webhook 热路径零 APIServer RTT 与缓存重构**
   - `pod_webhook.go:810`（`verifyPodControllerOwner`）与 `workload_webhook.go:816`（`isVerifiedTrustedReplicaSet`）：使用元数据轻量 Informer（`metav1.PartialObjectMetadata`）或带短 TTL 的 Sharded LRU 缓存，消除 1000-Pod 滚动发布时的 1000 次同步 APIServer GET。
   - `internal/webhook/caches.go`：将满 256 条即 `clear()` 全分片的粗暴淘汰改为 **Sharded LRU + TTL**，避免缓存雪崩；将 `csiRulesFingerprint` 预计算并缓存在 `platform.Config` 上，消除每次 Pod 准入的字符串拼接与哈希计算。
5. **消除 `pkg/template/merge.go` 的 2x–3x 冗余 DeepCopy**
   - 顶层 `Merge` 已对 `spec` 做过一次 `DeepCopy()`，各子合并函数改为就地合并（in-place merge），仅在拷贝切片/map 叶节点时按需克隆。
6. **CLI 批量化与流式读取**
   - `kubectl ws audit`：改为 1 次带标签 `ServiceAccountList` + 1 次带标签 `RoleBindingList`（或按页分页 `Limit=500`）在内存中按 namespace 聚合，API 调用从 $2W+2$ 降至常数 3 次。
   - `kubectl ws doctor`：复用同一次 `Nodes`/`ResourcePools`/`Workspaces`/`ConfigMap` 快照。
   - `kubectl ws platform`：使用 `Watch` 替代 150ms 轮询。
   - `kubectl ws dry-run`：使用 `io.LimitReader` + `yaml.NewYAMLOrJSONDecoder` 流式解码，防止大文件 OOM。

### 5.3 Track 5.2：内存占用与 Watch/指标收敛

1. **收紧未过滤的集群级 Informer**
   - 在 `BuildManagerCacheOptions`（`internal/controller/controllers.go:137-203`）中为 `CohortGVK`、`TopologyGVK`、`ResourceFlavorGVK`、`ReferenceGrantGVK` 显式配置 `LabelSelector: managed-by=workspace`（仅在对应集成启用时注册），避免拉取全集群无关租户的 `ReferenceGrant`。
   - 对只需要元数据的资源（如 `StorageClass`、Webhook 属主对象）使用 `PartialObjectMetadata` 缓存，单对象内存从数 KB 降至 ~200 B。
2. **修复 `StripNodeCacheTransform` 并维持极限低内存**
   - 保留 `Ready` 及白名单/非 `False` 健康检查 `Conditions`（截断 `Message` 至 128B），仍可保持单 Node ~900 B（较原始 4.3 KB 压缩 ~80%），10,000 节点仅占 ~9 MB RAM。
3. **Prometheus 指标基数治理与泄漏修复**
   - `deleteWorkspaceMetrics`（`workspace_controller.go:446-450`）补齐 `metrics.DeleteNamespaceQueue(ns)`，杜绝删除 Workspace 后 `workspace_queue_*` 时间序列永久泄漏。
   - `workspace_expired` 仅对配置了 `spec.expiresAt != nil` 的 Workspace 输出（或压缩为 1 个状态枚举值），避免为未设过期时间的租户产生 $2W$ 条无意义序列。
   - 移除已失效的 `cost_center` 标签，将满载 2,000 Workspace 场景下的活跃时间序列进一步压降 ~40%–60%。

### 5.4 Track 5.3：真正的水平分片与十万级多集群规模化架构

1. **修复单集群水平分片（支撑 10,000+ Workspaces / 集群）**
   - **接线 `ShardPredicate`**：将 `ShardID`、`ShardCount` 注入 `WorkspaceReconciler` 与 `NamespaceSyncReconciler`，在 `SetupWithManager` 中挂接 `ShardPredicate(shardID, shardCount)`（按 `fnv32a(namespace) % shardCount` 分片）。
   - **独立 LeaderElectionID**：`cmd/main.go:257` 将 `LeaderElectionID` 改为 `fmt.Sprintf("workspace-shard-%d.scclabs.dev", shardID)`（单分片默认保持兼容），允许 $S$ 个分片组同时主备高可用运行（每分片 2 副本，共 $S$ 个 Active Leader 并行处理）。
   - **跨分片 `HardwareCatalog` 分发**：Shard 0 的 `CohortProjectionReconciler` 将轻量化 `HardwareCatalog` 摘要写入专用只读 ConfigMap（或按需由各分片基于元数据轻量 Node/Pool 缓存本地 O(1) 构建），彻底解决 `shardID > 0` 时 `Catalog.Load() == nil` 导致的退化扫描。
   - **动态调优 QPS/Burst 与并发度**：在 Helm `values.yaml` 中暴露 `manager.clientQPS`、`manager.clientBurst`、`manager.maxConcurrentReconciles`、`manager.pdb` 与 `manager.hpa`（Webhook 独立部署时支持按请求量自动扩缩容）。
2. **控制面与 Webhook 解耦部署（推荐大规模拓扑）**
   - 支持通过 `--mode=controller|webhook|all` 将无状态的 `PodMutator`/`WorkloadMutator` 与有状态的 Reconciler 拆分为独立 Deployment：Webhook 侧按 CPU/延迟 HPA 水平扩展（零 LeaderElection 瓶颈），Controller 侧按 `shardCount` 固定分片扩展。
3. **Cell 化多集群联邦扩展（支撑 100,000+ ~ 1,000,000+ 租户规模）**
   - 保持 `workspace` 控制面完全无外部中心强耦合（每集群自治 Cell，单 Cell 承载 1,000–10,000 Workspaces），上层多集群调度/门户仅通过标准 Kubernetes API 与 `Workspace`/`WorkspaceTemplate` CRD 声明式下发，避免跨集群共享 etcd 或单点控制面瓶颈，实现近乎线性的横向规模扩展。

---

## 6. 实现、文档与接口一致性治理

### 6.1 已审计漂移项一次性对齐清单

| 文件 | 漂移项 | 对齐目标 |
|---|---|---|
| `docs/deployment.md:85-87,163,174-175,183-274,290-292,300-302` | 8 个控制器（实际 6 个）、已删除的 `profile` 抽象、`syncPolicy: Continuous`、已删除的 `idleReaper`、`make deploy/undeploy`、缺失 `gateway.name`/`compute.{reserved,spot}Enabled`/`network.{clusterCIDRs,egressProfiles}`/`resourcePool.*`/`lifecycle.*` | 全部按 `internal/controller/controllers.go`、`cmd/main.go`、`pkg/platform/config.go`、`Makefile` 实况重写 |
| `docs/operations.md:15-19,60,78,109-121` | 已删除指标 `workspace_budget_utilization_ratio`/`workspace_idle_reaper_actions_total`、告警数写 10 条（实际 6 条）、旧 `integrations.metricsTenant`/`harbor.allowInsecureHTTP`/`modular-scope-policy`/`metricstenants`/「子 CR」 | 清理全部废弃条目，与 `pkg/metrics/metrics.go` 及 `prometheus-rules.yaml` 100% 一致 |
| `docs/development.md:8-10,40` | 仍写「5 个 `Namespace*` CRD」与 `internal/identity/` 目录；`kubectl-ws` 漏掉 `simulate`/`dry-run`/`audit` | 更新为 4 CRD、`pkg/access/`、`pkg/template/` 与完整 CLI 子命令列表 |
| `docs/crd.md:18,56-90` | 虚构 `InstanceType.gpuModel` CEL 限制；遗漏 `ResourcePool` 的 `spec.taints`、`spec.healthCheck`、`status.unhealthyNodes`/`unhealthyNodeNames` | 与 `api/v1alpha1/*_types.go` 逐字段对齐 |
| `docs/security.md:7,49-62,91-99,156,176` | 漏掉 `reserved` 队列、误称 `build-for` 由 Workspace 控制器写入、漏掉 `default-job-ttl` 与 `workspace-deletion-guard` VAP、`kubectl ws access` 漏掉 `edit` 角色与 `--ttl`/`-n`/`kubeconfig` | 与真实源码、VAP 列表与 CLI 参数 100% 对齐 |
| `charts/workspace/Chart.yaml:3` & `values.yaml:105,369` | Chart 描述残留「共享存储编排」；`sharding` 注释残留 `Namespace*, IdleReaper`；`extraVolumeMounts`/`extraVolumes` 未写入 `values.yaml`；`legacyWorkspaceLabelBinding` 兜底行为未文档化 | 清理历史描述，补全 `values.yaml` 键与注释 |
| `charts/workspace/templates/prometheus/controller-manager-metrics-monitor.yaml` & `manager/manager.yaml` | `ServiceMonitor` 引用不存在的 `metrics-server-cert` Secret；`manager.yaml` 缺失 `metrics` `containerPort` 且未挂载 metrics TLS 证书 | 当 `certManager.enabled && metrics.enabled` 时生成 `metrics-server-cert` `Certificate`、在 `manager.yaml` 挂载并传 `--metrics-cert-path`，补齐 `metrics` `containerPort` |
| `config/rbac/` vs `charts/workspace/templates/rbac/` | `role.yaml` 含过期 `namespacequeues` 且缺失 `bind`/webhook 读权限；`workspace_roles.yaml` 与 Chart 脱节 | 以 `make manifests` + 自动化同步脚本为单一真相源，消除双份手工维护 |
| `config/samples/` | 缺失 `InstanceType` 与 `WorkspaceTemplate` 示例 | 补充完整 4 个 CRD 的可验证示例并纳入 `kustomization.yaml` |
| `internal/cli/ws/version.go:32` & `doctor.go:447` & `Makefile:116-118` | CLI 默认版本滞后为 `0.24.0`，`build-cli` 未注入 `-ldflags` | `Makefile` `build-cli` 自动注入 `Chart.yaml` 版本号、`git rev-parse` commit 与构建时间 |

### 6.2 将 `hack/verify-consistency.sh` 升级为强一致性 CI 门禁

在现有 4 项检查基础上，扩展为 **10 项自动化门禁**（合入 `.github/workflows` 必过项）：

1. **CRD 内容逐字节比对**：去掉 Helm wrapper 后 `diff` `config/crd/bases/` 与 `charts/workspace/templates/crd/`，杜绝 Schema 漂移。
2. **指标双向一致 + 标签一致 + 告警引用校验**：`pkg/metrics/metrics.go` ⇄ `docs/operations.md` ⇄ `charts/workspace/templates/prometheus/prometheus-rules.yaml`。
3. **RBAC 一致性校验**：对比 `config/rbac/role.yaml` 与 `charts/workspace/templates/rbac/manager-role.yaml` 的核心规则集合。
4. **控制器模块与 Flag 一致性校验**：提取 `cmd/main.go` flags 与 `DefaultControllersCSV()`，校验 `docs/deployment.md` 与 `manager.yaml` 中不存在已删除 flag/控制器名。
5. **Platform ConfigMap Schema 一致性校验**：反射/AST 提取 `pkg/platform/config.go` JSON tag，确保 `docs/deployment.md` 覆盖全部公开配置键。
6. **Helm 模板完整性校验**：`helm template` 在多种组合（全开、纯 Core、启用 Prometheus+certManager、多副本分片）下渲染成功，且所有引用的 Secret/ConfigMap 名称在渲染产物中存在。
7. **CRD Sample Schema 校验**：使用 `kubectl --dry-run=client` 或 OpenAPI 校验器验证 `config/samples/*.yaml` 覆盖全部 4 个 CRD 且合法。
8. **历史废弃词守卫**：扫描 `docs/`、`charts/`、`pkg/`，禁止重新引入已清理的废弃概念（`NamespaceQueue`、`NamespaceNetwork`、`NamespaceQuota`、`NamespaceAccess`、`IdleReaper`、`spec.billing`、`spec.storage`、`modular-scope-policy`、`metricsTenant`、`harbor.allowInsecureHTTP`）。
9. **依赖与导入红线校验**：禁止导入 `"sort"`（排除 `bin/`、`.git/`）；校验 `cmd/kubectl-ws` 的 `go list -deps` 不含 `sigs.k8s.io/controller-runtime`。
10. **版本一致性校验**：`Chart.yaml` `version == appVersion`，且 CLI 构建版本与之一致。

---

## 7. 零缺陷质量保障体系（Zero-Bug Engineering）

| 层级 | 验证手段 | 覆盖重点与门禁标准 |
|---|---|---|
| **L1 静态分析与代码规范** | `make manifests generate fmt vet lint`（含 `logcheck`、`depguard`、`govet`、`nilerr`、`errcheck`） | 0 warning / 0 error；禁止手工编辑生成物 |
| **L2 并发与单元测试** | `go test -race -count=1 ./...` | 强制开启 `-race` 竞态检测；核心包（`pkg/*`、`internal/webhook`、`internal/controller`）语句覆盖率 $\ge 85\%$ |
| **L3 真实 Cache Transform 集成测试** | envtest（启用生产同款 `BuildManagerCacheOptions`、`StripNodeCacheTransform`、`ShardPredicate`、`FieldIndex`） | 专门消灭「fake client 过但真实 informer/transform 挂」的盲区（如 B1、B2、B3、B6） |
| **L4 安全与准入对抗测试** | 1) VAP CEL 原生评估测试（覆盖 S1–S11 全部绕过向量，含 `GRPCRoute`、`envFrom` 前缀拼接、Pod/Workload `UPDATE` 伪造 `ownerReferences`/标签、`ephemeralcontainers`）；<br>2) RBAC 最小权限自动化断言（解析渲染后的 ClusterRole，断言非授权资源零泄露） | 每一个安全漏洞（S1–S14）必须有对应的「未修复时失败、修复后通过」回归测试 |
| **L5 Fuzz 与属性测试** | 1) Go 原生 `Fuzz*`：`internal/webhook/patch.go`（JSON Patch 生成与路径转义）、`pkg/platform/Parse`（任意畸形 YAML/URL）、`pkg/template/Merge`；<br>2) Reconcile 幂等性属性测试：连续 Reconcile 2 次产生 0 次 APIServer 写操作 | 消除 nil deref、slice 越界、int32 溢出与 Reconcile 死循环 |
| **L6 性能与规模回归门禁** | `go test -bench=. -benchmem` + `benchstat` 基线对比（1k/10k 节点与队列压测） | 稳态 NoOp Reconcile 0 alloc/0 写操作；Webhook 本地处理 P99 < 50 µs；无 $O(W^2)$ 回归 |

---

## 8. 分阶段实施路线图与验收标准

### Wave 0：P0 安全加固与高危 Bug 清零（第 1 周）
- **范围**：修复全部 S1–S14 与 B1–B19（优先 S1 `GRPCRoute`、S2 `trustedSAPrefixes`、S3 `pvcMaskCache`、S6 `envFrom`、B1 `StripNodeCacheTransform`、B2 缺失 Watch、B3 `NodeAccountingStore` 启动顺序、B4 `TemplateSyncOnce`、B5/B13 nil panic、B14/B15 适配器校验）。
- **验收标准**：所有新增安全对抗测试与 Bug 回归测试在 `go test -race` + 真实 Cache Transform envtest 下 100% 通过。

### Wave 1：核心性能、资源消耗与水平分片落地（第 2–3 周）
- **范围**：
  - `pruneStaleWorkspaceQueues` 切 Field Index；
  - `WorkspaceReconciler` 稳态指纹短路与 Patch 化 Finalizer；
  - 消除 `NamespaceSync` / `Workspace` 全部非必要 `apiReader()` 直连；
  - `PodMutator` / `WorkloadMutator` 属主与 ConfigMap/Secret 缓存化 + Sharded LRU/TTL；
  - 修复 `--shard-id`/`--shard-count`（接线 `ShardPredicate`、分片 `LeaderElectionID`、跨分片 `HardwareCatalog`）；
  - 删除 `ClusterStateIndex`、收敛未过滤 Informer、修复指标泄漏与基数；
  - CLI `audit`/`doctor`/`platform`/`dry-run` 批量与流式优化。
- **验收标准**：
  - 10k 队列 `pruneStaleWorkspaceQueues` 达 $O(1)$；
  - 稳态 Reconcile 0 APIServer 写操作、内存分配降低 $>99\%$；
  - 3 分片集群压测下无跨分片 409 冲突、单集群稳定承载 10,000 Workspace 模拟负载。

### Wave 2：架构简化与历史遗留彻底清理（第 4 周）
- **范围**：合并 `workspace_shared.go` 与 `namespacesync_controller.go`；消除 VAP 与 Webhook 重复校验；清理全部 `Namespace*` 残留常量/RBAC、`hack/issue-kubeconfig.sh`、`adopt-legacy`、10 个冗余包装函数、`project-member-*` 旧命名、`Makefile` 无用 `kustomize`。
- **验收标准**：代码净减少 $\ge 1,500$ 行，全仓无死常量/死函数/过期 RBAC 注解。

### Wave 3：外部项目解耦（第 5–6 周）
- **范围**：拆分 `pkg/kf` 为内部可选集成包；将兄弟项目前缀/Secret 名/PriorityClass/GPU 厂商规则全部配置驱动化；工作负载适配器注册表化；解除 `kubectl-ws` 对 `controller-runtime` 的依赖；`doctor` 按需探测集成；支持 `--mode=controller|webhook|all` 拆分部署。
- **验收标准**：
  - 纯 Core 模式（关闭全部 `integrations.*` 与 `kueue.enabled=false`）在零第三方 CRD 的原生 K8s 集群上 100% 正常部署与运行；
  - `go list -deps ./cmd/kubectl-ws` 不含 `controller-runtime`。

### Wave 4：文档、Chart、配置一致性与 CI 强门禁（第 7 周）
- **范围**：修复 §6.1 全部文档/Helm/RBAC/Sample/Version 漂移；修复 `ServiceMonitor` `metrics-server-cert` 与 `manager.yaml` 端口；上线 10 项 `hack/verify-consistency.sh` CI 门禁与 Fuzz/Bench 回归工作流。
- **验收标准**：`make manifests generate fmt vet lint test helm-lint verify-consistency` 全绿，零漂移项。

---

## 9. 风险控制与平滑升级策略

1. **安全收紧兼容（S2 / S10 / S12）**：
   - 在 Helm `values.yaml` 为 `S2`（精确控制器 SA 信任）与 `S12`（Token 最大 TTL）提供明确升级说明；对存量部署在 Release Notes 中给出 `kubectl ws doctor` 预检命令，升级前一键发现受影响账号。
2. **分片升级（`LeaderElectionID` 变更）**：
   - 单分片（`shardCount == 1`）默认保留原 `LeaderElectionID: "workspace.scclabs.dev"`，保证现有单实例升级零中断；仅在 `shardCount > 1` 时启用 `workspace-shard-<id>.scclabs.dev`。
3. **API 与字段退场策略**：
   - 任何公开 CRD 字段变更（如 `spec.trashRetention` 或 `WorkspaceTemplateStatus`）均遵循 Kubernetes API 兼容规范：先标记 `Deprecated` 并在 `v1alpha1` 保留兼容期，不破坏现有租户 YAML Apply。
4. **灰度与回滚**：
   - 每个 Wave 独立 PR、独立验证；Webhook 与 Controller 行为变更均支持通过 `workspace-platform` ConfigMap 或 Helm values 灰度开关与一键回滚。
