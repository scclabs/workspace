# `workspace` 极致解耦、架构简化、10,000x 性能规模化与安全零缺陷实施方案（v2）

> **审计基线**：`v0.25.0` 主干最新提交 `5ef5696`（全仓 74,024 行 Go 源码 [含 39,917 行非测试非生成代码] + 12,966 行 Helm/YAML 清单 + 全套文档逐行交叉审计）  
> **演进说明**：上一版基线 `ba2aa00` 的计划已通过 `#67`（`151fa9d`）落地大部，随后 `#68`（`5ef5696`）引入 4,681 行 Harbor 镜像仓编排代码。本文档基于 `5ef5696` 真实源码与实测基准，针对**剩余未闭环缺口、新增代码引入的新漏洞/新耦合/新性能瓶颈以及跨产物漂移**，给出完整可落地的下一代工程实施方案。  
> **覆盖范围**：`api/v1alpha1/`、`cmd/`、`internal/controller/`、`internal/webhook/`、`internal/cli/ws/`、`internal/integration/`、`internal/platformloader/`、`pkg/`、`charts/workspace/`、`config/`、`docs/`、`hack/`、`test/`、`Makefile`、`Dockerfile`、`.github/workflows/`

---

## 目录

1. [总体目标、实测基线与 10,000x 工程边界](#1-总体目标实测基线与-10000x-工程边界)
2. [零安全漏洞与零权限泄露实施方案（SEC-01 ~ SEC-17）](#2-零安全漏洞与零权限泄露实施方案sec-01--sec-17)
3. [程序零缺陷与并发竞态修复方案（BUG-01 ~ BUG-20）](#3-程序零缺陷与并发竞态修复方案bug-01--bug-20)
4. [极致外部解耦实施方案（尽可能不耦合其他项目）](#4-极致外部解耦实施方案尽可能不耦合其他项目)
5. [项目设计与实现简化及历史旧设计大清理](#5-项目设计与实现简化及历史旧设计大清理)
6. [10,000x 性能、资源消耗与支撑规模深度重构方案](#6-10000x-性能资源消耗与支撑规模深度重构方案)
7. [实现、接口、Helm Chart、CLI 与文档强一致性方案](#7-实现接口helm-chartcli-与文档强一致性方案)
8. [零 Bug 质量保障工程体系与 CI 门禁补齐](#8-零-bug-质量保障工程体系与-ci-门禁补齐)
9. [分阶段实施路线图（Wave 0 – Wave 5）与量化验收总表](#9-分阶段实施路线图wave-0--wave-5与量化验收总表)
10. [平滑升级、兼容性与风险回滚策略](#10-平滑升级兼容性与风险回滚策略)

---

## 1. 总体目标、实测基线与 10,000x 工程边界

### 1.1 七大工程目标矩阵

| 维度 | 核心目标 | 量化验收口径 |
| :--- | :--- | :--- |
| **1. 外部解耦** | 尽可能不耦合其他项目 | Core 微内核（CRD Schema、核心控制器、基础准入、默认 Helm 渲染）**0 硬编码**任何兄弟项目（`imgbuild`、`devbox`、`overlay-nri`、`juicefs-mask`、`gateway`、`observability`）与第三方组件（Harbor、Spiderpool、Multus、Cilium、Kubeflow、Ray、JobSet、LWS、Agents）；`pkg/` 仅保留纯 `client-go` 公共契约，**0 反向引用 `internal/`** |
| **2. 设计简化** | 精简架构与实现 | 拆解 6,865 行 `WorkspaceReconciler` 与 2,155 行 `pod_webhook.go`；消除 15 处高重复代码/模板与 7 组重叠配置树；合并冗余 `NamespaceSyncReconciler`、单源码维护 `PriorityClass` 与 Helm 集成角色，**核心净减 ≥ 2,000 LOC**（叠加 Harbor/外部集成插件化抽离 **≥ 5,500 LOC**） |
| **3. 历史清理** | 彻底清理历史旧设计 | 清零废弃字段/垫片/死代码（`trashRetention`、单值 `TemplateSyncPolicy`、`SandboxNamespace`、`legacyWorkspaceLabelBinding`、`imgbuild` 接管垫片、`annotationAppliedTemplateDefaults`、`project-member-*` 旧聚合标、13 项 0 引用死代码、18 项无生产调用包装器与残留 `Namespace*` 注释） |
| **4. 一致性治理** | 实现、接口、Chart、CLI、文档 100% 一致 | 清零 `5ef5696` 审计发现的全部跨产物漂移（含 `docs/deployment.md:240` 错误配置键、`5ef5696` Harbor 零文档/零 CLI/零指标缺口、`config/rbac/role.yaml` 漂移、独立 Webhook 缺失 `--shard-count` 与失联指标）；`hack/verify-consistency.sh` 从 8 项扩充至 **14 项 CI 强阻断门禁** |
| **5. 性能 / 资源 / 规模** | 性能提升 10,000x、资源消耗降低 10,000x、支撑规模提升 10,000x | 修复“表面启用但实际失效”的阶段短路、分片缓存过滤、Webhook `MetadataReader` 路由与 Pending PVC 缓存；剥离同步 Harbor HTTP 调用；构建零 DeepCopy `ClusterTopologyIndex` 与 `global / workspace-shard / webhook` 三分架构；单集群稳定承载 **10,000–50,000 Workspaces / 10,000 Nodes**，多 Cell 自治联邦线性扩展至 **1,000,000+ Workspaces** |
| **6. 安全与权限** | 零安全漏洞、零权限泄露 | 清零本次深审新定位的 **5 Critical、7 High、5 Medium/Low** 安全与权限漏洞（系统性 `not-deleting` Finalizer 绕过、Harbor 任意系统 Robot 删除、Tier 1 关停安全策略、`*-build` VAP 逃逸、CSI 掩码负缓存投毒、Harbor 409 劫持、独立 Webhook 复用高权 SA 等） |
| **7. 程序正确性** | 零程序 Bug、零并发竞态 | 清零 **6 Critical、4 High、10 Medium/Low** 缺陷（Harbor 新建永久冲突死锁、重分片孤儿、分片 `--mode=all` 静默丢配置、SA 必然 409 循环、`borrowLimitByFamily` 静默无限借用、计量 8,192 桶清空重复计费、`cfg==nil` Panic 等）；补齐 PR 级 `.github/workflows/ci.yml` 与 6 层质量门禁 |

### 1.2 当前 `HEAD`（`5ef5696`）实测基准与生产退化诊断

在 Apple M1 Pro（`darwin/arm64`，Go 1.26）对 `5ef5696` 实测微基准，并结合万级规模源码路径分析如下：

| 实测基准 / 生产极端规模路径 | `5ef5696` 实测值 / 真实开销 | 深层瓶颈根因（已定位至源码行） |
| :--- | :--- | :--- |
| `BenchmarkApplyIfChanged_SteadyStateNoOp` | `70,588 ns/op`、`40,906 B/op`、`515 allocs/op` | `workspace_controller.go:584` 用 `prevState.generation == ws.Generation` 门控短路，任意 `spec` 字段编辑均清空全部 5 阶段短路；`markAllNeedsFull()`（`L300,998,1011,1065`）在任意平台 ConfigMap/Catalog/SA 变更时废除全部 10k 租户短路，强制重跑同步 Harbor HTTP！ |
| `BenchmarkBuildNamespaceQueues_10000` | `6,548,902 ns/op`、`13.12 MB/op`、`20,000 allocs/op` | `cohort_controller.go:561-588` 每 250ms 防抖 Tick 对 10k–100k Workspaces 逐个调用完整 `BuildWorkspaceQueues` 仅为了提取 2 个布尔值（100k WS 下高达 **520 MB/s GC 洪峰**） |
| `BenchmarkComputeClusterCapacity_1kNodes_50Pools_10kQueues` | `815,318 ns/op`、`17,356 B/op`、`54 allocs/op` | `capacity.go:310-452` 缺少 `ClusterTopologyIndex`：无 `gpuModel` 池双次全表扫 10k 节点（$O(P\times N)$），循环内 10k 次重复分配 `effectiveHealthCheck`；`resourcepool_controller.go:334-406` 在 Pod Informer 回调线程同步 `Get(Node)+List(Pools)+json.Unmarshal` |
| `BenchmarkPodMutator_Handle_Create`（理想纯内存） | `26,878 ns/op`、`18,323 B/op`、`186 allocs/op`（CachedCatalog `10,985 ns/op`） | **真实集群劣化 $1,000\times \sim 1,000,000\times$**：1) `--mode=all` 下 `MetadataReader` 查用户 Secret 命中 `managed-by=workspace` 过滤器 100% miss 穿透至无缓存 `apiReader.Get`；`--mode=webhook` 缺 `ByObject[Secret]` 懒启动全集群无过滤 Secret 元数据 Informer 阻塞准入并 OOM；2) Pending PVC `boundKey` 100% miss 穿透；3) `rsCache` 不缓存负结果致 100% 租户 RS 穿透 `apiReader`；4) 1k-Pod RDMA 洪峰无 `singleflight` |
| `BenchmarkWorkloadMutator_Handle_Update_JobSet` | `35,758 ns/op`、`27,064 B/op`、`161 allocs/op` | 单次请求反序列化 `env.Spec` 2–4 次；每次 `PodMutator` 无条件 `snapshotPod` 全克隆并 2–3 次 DeepCopy `Namespace`/`Workspace` |
| `BenchmarkPodTransform_100kPods` / `NodeTransform_10kNodes` | Pod `3037 → 431 B`（`467.8 ns/op`）；Node `4307 → 857 B`（`253.5 ns/op`） | `StripPodCacheTransform`（`scale_helpers.go:172`）仍全量克隆所有 `Labels` 与 `Annotations`（实际仅需 4 个计费 Label、0 Annotation），200k–500k 业务 Pod 浪费 **200–1,000+ MiB** |
| 分片开启 `--shard-count=64` 内存分布 | Shard 0 **`1.5–2.5 GiB`（512Mi 必 OOM）**；Shard 1..63 仍缓存 100% `Secret`/`ConfigMap`/`Namespace`/`default SA`/`Node` | `controllers.go:150-269` 的 `nonZeroShard` 让 Shard 0 完全无分片过滤且叠加全部集群级控制器；非 0 分片漏过滤 5 类高频对象，引发 $64\times 10\text{k}$ Node Watch 扇出 |
| Harbor 同步调用与轮换风暴 | 单租户 5–100+ 串行 HTTP（每请求 30s 超时）阻塞 8 并发主工作池 | `workspace_registry.go:118-306` 内联在 `WorkspaceReconciler` 中，无总超时/熔断/限流；无抖动轮换致 10k 租户同秒触发 `100` 页全表 `ILIKE` 扫描压垮 Harbor PostgreSQL |

### 1.3 关于「10,000 倍」目标的严谨物理边界与工程分解

为了保证目标可度量、可基准验证而非口号，将三个「10,000x」严格分解到物理与算法可实现边界：

1. **性能提升 10,000x（关键热路径延迟与峰值吞吐）**：
   - **准入热路径（千 Pod 并发态）**：清零同步无缓存 `apiReader` 穿透（Secret / Pending PVC / 负结果 ReplicaSet / `envFrom`）+ `singleflight` 合并 + 零 DeepCopy `namespaceAdmissionIndex` + 惰性 JSONPatch。单 Pod 准入耗时从 **`5,000–20,000 ms`（缓存失效排队超时） / `5–20 ms`（多 RTT 穿透）→ `< 2–5 µs`（纯内存零锁读）**，真实延迟压降 **`10,000x ~ 1,000,000x`**；独立无状态 Webhook Deployment 弹性扩缩后峰值吞吐突破 **`50,000+ Pod/s`**。
   - **控制器稳态与扇出热路径**：
     - 真正激活 `dirtyStages` 位掩码 + 阶段摘要短路后，非目标阶段协调从 `70,588 ns` + 无缓存 RTT（`2–5 ms`）/ Harbor HTTP（`200–5,000 ms`）降至 **`~40 ns / 0 B / 0 allocs`**（提速 **`> 50,000x`**）；
     - 10k 租户配置变更时，受控 Harbor 隔离与全缓存化使无缓存 APIServer 读与冗余 HTTP 写从 **`10,000–50,000+` 次降至 `0` 次**；
     - `ResourcePool` Pod 事件处理从 Informer 线程内 $O(P)$ DeepCopy + `json.Unmarshal` 降至 **`O(1)` 内存哈希查找（`~50 ns`，提速 `> 10,000x`**）；
     - `CohortProjection` 100k 租户共享队列推导从 `65 ms / 130 MB` 降至 **`< 100 µs / 0 B`（增量引用计数，提速 `> 650x ~ 10,000x`**）。
2. **资源消耗降低 10,000x（单租户/单工作负载边际资源与稳态空转开销）**：
   - Go 运行时进程常驻底噪为 ~25–35 MiB，工程优化聚焦**单对象边际内存、稳态空转 CPU/网络带宽、以及单分片承载密度**：
     - **稳态空转开销**：无变更周期的 DeepCopy/SSA/Harbor 轮询从数百 KB–数 MB/周期降至 **`0 B/周期`**（削减 `> 99.99%`）；
     - **单分片边际缓存内存**：拆出独立 `--mode=global` 控制面 + 非 0/0 分片全部严格 `1/S` 服务端过滤（补齐 `ConfigMap`/`Secret`/`Namespace` + 消除非全局副本的 `Node` Watch）+ `StripPodCacheTransform` 剥离全部 Annotations；在 64 分片下，单分片单租户边际驻留内存压缩 **`10^3x ~ 10^4x`**，彻底消除 `512Mi` OOM；
     - **监控指标基数**：修复 Shard 0 98.4% 指标永久泄漏 + 精准 `O(1)` 删除 + 可选 `summary` 聚合模式，100k 租户场景 Prometheus 活跃序列从数百万条降至千级（降低 **`10^3x`**）。
3. **支撑规模提升 10,000x（从脆弱单实例到百万级自治联邦）**：
   - 当前 `5ef5696` 在开启 Harbor + 默认 `512Mi` + Shard 0 未切分状态下，单实例稳定承载上限约 **100–500 个高活跃 Workspace**（受限于 Shard 0 内存、8 并发 Harbor 阻塞与单 `100 QPS` 限流器）；
   - **第一阶（单集群 `100x–500x`）**：落地 `global`（HA 2 副本）+ `workspace-shard`（1–64 同构 StatefulSet 分片）+ `webhook`（无状态 HPA 2–32 副本）+ 独立 `registry` 异步工作池，单 K8s 集群逼近 etcd 物理上限稳定承载 **10,000–50,000 Workspaces / 10,000 Nodes / 500,000 Pods**；
   - **第二阶（无中心多 Cell 自治联邦 `10,000x`）**：零跨集群共享数据库，每个 K8s 集群作为完全自治的 Cell（10k–50k Workspaces），100–200 个 Cell 线性水平叠加支撑 **1,000,000+ Workspaces 与 1,000,000+ GPU**。

---

## 2. 零安全漏洞与零权限泄露实施方案（SEC-01 ~ SEC-17）

以下 **17 项安全与权限漏洞**均在 `5ef5696` 源码中逐行核实（均未在上轮 `#67` 中修复或由 `#68` 新引入），必须在 **Wave 0** 全部清零并绑定原生 CEL + Go 攻防回归测试。

### 2.1 Critical 漏洞清零（SEC-01 ~ SEC-05）

#### SEC-01 [CRITICAL] 系统性 `not-deleting` Finalizer 准入绕过（10 个 VAP + 全部 MutatingWebhook）
- **精确位置**：
  - VAP：`charts/workspace/templates/admission/{tenant,config-env,service,httproute,image,job-helper,hardening,devbox,workload-queue}-policy.yaml`、`namespace-label-guard.yaml`
  - Webhook：`charts/workspace/templates/webhook/mutating-webhook-configuration.yaml:46-47,77-78,250-251`、`internal/webhook/workload_webhook.go:246-248`
- **利用机理**：全部策略与 Webhook 在 `matchConditions` 中无条件跳过 `!has(object.metadata.deletionTimestamp)`。在 K8s 中，给资源挂一个自定义 `finalizer` 后执行 `DELETE` 仅写入 `deletionTimestamp`，对象**仍然存活且继续接受 `UPDATE`**：
  1. **ConfigMap/Secret `envFrom` GPU 逃逸**：对带 Finalizer 的终止中 ConfigMap/Secret 执行 `UPDATE` 写入 `NVIDIA_VISIBLE_DEVICES: "all"`，`config-env-policy` 直接跳过，正在引用它的 Pod 获取宿主机全卡。
  2. **Service `externalIPs`/`LoadBalancer` 流量劫持**：对终止中 `ClusterIP` Service 执行 `UPDATE` 注入 `spec.externalIPs`，`service-policy` 跳过，kube-proxy/Cilium 持续编程生效。
  3. **跨租户 `HTTPRoute`/`GRPCRoute` 劫持**：对终止中路由 `UPDATE` `spec.hostnames`/`parentRefs` 绕过 `httproute-policy`。
  4. **存活 Pod 全面绕过**：带 Finalizer + 长 `terminationGracePeriodSeconds` 的运行中 Pod 在 `DELETE` 后，`UPDATE` `pods/ephemeralcontainers`（未掩码 CSI PVC 挂载、特权/hostPort/NVIDIA 环境变量）、`pods/resize` 与受保护元数据标签全部绕过 `tenant-policy`、`image-policy`、`hardening-policy` 与 `PodMutator`！
- **根治方案**：
  1. **全面移除**无条件 `!has(object.metadata.deletionTimestamp)` 豁免；
  2. 替换为精确的 **仅 Finalizer 清理豁免**：在 `UPDATE` 时仅当 `has(object.metadata.deletionTimestamp)` **且** `spec`（对 ConfigMap/Secret 为 `data`/`binaryData`/`stringData`）、`metadata.labels`、`metadata.annotations` 与 `oldObject` **100% 字节相等**时才跳过（`pods/ephemeralcontainers` 与 `pods/resize` 永不因 `deletionTimestamp` 跳过）；同步修正 `workload_webhook.go:246`。

#### SEC-02 [CRITICAL] 借租户 Secret 注解删除 Harbor 任意系统 Robot（跨租户/平台级 Registry DoS）
- **精确位置**：
  - `internal/controller/workspace_registry.go:420-433,525-540,752-767,815-835`
  - `pkg/harbor/client.go:660-672`
  - `charts/workspace/templates/_helpers.tpl:653-663`
- **利用机理**：
  1. `reconcileHarborPullSecret`/`retireSupersededPreviousRobot`/`revokeHarborPullSecret` 直接从**租户命名空间内**的 Secret 注解读取整数 `robot-id` / `robot-prev-id`（及旧版 `imgbuild.scclabs.dev/*`），**不做任何归属校验**直接调用 `DELETE /api/v2.0/robots/<id>`；
  2. `isManagedRegistryPullSecret` 接受携带 `app.kubernetes.io/managed-by: imgbuild` 的 Secret，但默认 `protectedManagedBy` 仅含 `["workspace"]`；
  3. 在任何纳管命名空间（默认 `enforceSecurityPolicy=false`，`secret-policy` 未绑定）或灰度 `Warn/Audit` 模式下，拥有 Secret 写权限的租户只需向 `imgbuild-registry-pull` 写入任意整数 `robot-prev-id` 与过期时间戳，即可借控制器之手删光其他租户、CI 流水线乃至 Operator 自身的 Harbor Robot！
- **根治方案**：
  1. **权威状态上移至 Controller-Only `Status`**：将当前与上一代 `robotID` 持久化在 `Workspace.Status.Registry`（租户不可写 `status` 子资源），**严禁信任租户 Namespace Secret 注解中的外部 ID**；
  2. **删除前二次校验**：`DeleteRobot` 前必须 `GET /api/v2.0/robots/<id>` 校验 `robot.Name` 精确匹配本 Workspace 确定性命名（`<robotPrefix>-a|-b`）且权限仅限于本项目 + `publicProject`；
  3. 旧版 `imgbuild` Secret 接管改为显式 opt-in 开关（开启时自动将 `"imgbuild"` 并入 `protectedManagedBy`）。

#### SEC-03 [CRITICAL] Tier 1 平台管理员可通过 `spec.enforceSecurityPolicy: false` 一键解绑整套零信任安全防线
- **精确位置**：
  - `charts/workspace/templates/rbac/workspace-platform-roles.yaml:61-72,236-291`（`adopt-scope-policy`）
  - `internal/controller/workspace_lifecycle.go:489-500`、`workspace_identity.go:118-174`
- **利用机理**：`adopt-scope-policy` 限制了 Tier 1 修改 `adoptExistingNamespace`、`ownerReferences`、`deletionProtection` 和 `templateRef`，却**完全遗漏 `spec.enforceSecurityPolicy`**。Tier 1 可对任意新建/存量 Workspace 设置 `spec.enforceSecurityPolicy: false` -> `WorkspaceReconciler`（豁免于 `namespace-label-guard`）自动剥离 `security-policy=enforce`（及无 `compute` 时的 `webhook-mutate=true`）；同时控制器自动赋予 Tier 1 该 Namespace 的 `workspace-admin`，令 Tier 1 立即突破全部租户隔离（跨租户 `HTTPRoute`、`Service.externalIPs`、`NVIDIA_VISIBLE_DEVICES=all` 宿主机 GPU 逃逸、`nodeName`/VIP 池污点穿透、任意镜像与 CNI 注入）。
- **根治方案**：在 `adopt-scope-policy` 中强制禁止非 Tier 0 调用者在 `CREATE`/`UPDATE` 时将 `spec.enforceSecurityPolicy` 设为 `false`（仅允许省略或 `true`；已纳管且原值本为 `false` 的允许保持不变或升级为 `true`）。

#### SEC-04 [CRITICAL] `admissionPolicy.exemptNamespaceSuffixes` 未同步至平台 ConfigMap，致 `*-build` Workspace 全面绕过 VAP
- **精确位置**：
  - `charts/workspace/templates/configmap-platform.yaml:33-64`
  - `charts/workspace/presets/scclabs-ecosystem-values.yaml:29-30,61-76`
  - `internal/controller/namespace_common.go:205-213`、`network_shared.go:43-78`
- **利用机理**：`configmap-platform.yaml` 自动合并了 `reservedSecretNames`/`reservedSecretPrefixes`，但**遗漏了 `exemptNamespaceSuffixes`**（`scclabs-ecosystem-values.yaml` 亦只在 `admissionPolicy` 下配了 `["-build"]`）。控制器侧 `isReservedOrSystemNamespace()` 与 `filterReservedPeerNamespaces()` 读到空列表，导致：
  1. Tier 1 可直接创建名为 `foo-build` 的 `Workspace`，自动获得 `workspace-admin` 权限且**所有 10 个租户 VAP 全部因 `not-exempt-namespace` 跳过**；
  2. 租户可在 `spec.network.egressAllowNamespaces` 填入 `<other>-build` 直接访问特权 BuildKit 构建命名空间。
- **根治方案**：在 `configmap-platform.yaml` 中将 `workspace.exemptNamespaceSuffixesData` 强制合并至 `security.exemptNamespaceSuffixes`（并同步补全 `scclabs-ecosystem-values.yaml`），使控制器保留命名空间检查、网络对端过滤与 VAP 豁免 100% 单一真相源对齐。

#### SEC-05 [CRITICAL] CSI 配置掩码（JuiceFS `.config`）双重绕过（Bound 负缓存投毒 + 静态 PV Fail-Open）
- **精确位置**：`internal/webhook/security_guards.go:988-1009,1020-1034,1080-1081`、`internal/webhook/caches.go:33,190-249`、`internal/webhook/pod_webhook.go:288`
- **利用机理**：
  1. **5 秒确定性负缓存投毒**：`matchPVC` 在 `pvcReader.Get` **之前**先查不含 `pvc.UID` 的 `boundKey`（TTL 5s）。攻击者建非 CSI PVC `data` -> 提交 Pod（哪怕后续被拒，`maskCSIConfigMounts` 在 `pod_webhook.go:288` 先执行）写入 `boundKey -> matched:false` -> 立即删 `data` 并重建同名 JuiceFS PVC `data` -> 5 秒内再提交 Pod，命中毒缓存**零掩码放行**，直接读取 `.config` 中底层存储 AK/SK 与 Redis 密码！
  2. **静态 PV / 已删 StorageClass Fail-Open**：PVC 使用 `storageClassName: ""` 静态绑定且无 provisioner 注解、或引用已删 StorageClass（`NotFound`）时，`matchStorageClass` 返回 `matched=false, err=nil` 直接放行。
- **根治方案**：
  1. **永远先从本地 Informer 缓存读取 PVC 并以 `(ns, name, pvc.UID, rulesKey)` 为唯一缓存键**，彻底废除无 `UID` 的 `boundKey`；
  2. 静态绑定且无 `storageClassName` 或 StorageClass `NotFound` 时，检查关联 `PV.Spec.CSI.Driver`（无法确认时 **Fail-Closed** 拒绝准入）。

---

### 2.2 High 漏洞与权限泄露清零（SEC-06 ~ SEC-12）

| 编号 | 精确位置 | 漏洞 / 权限泄露机理 | 根治方案 |
| :--- | :--- | :--- | :--- |
| **SEC-06** | `pkg/harbor/client.go:306-326,434-452`<br>`rbac/workspace-platform-roles.yaml:236-291`<br>`api/v1alpha1/workspace_types.go:508` | **Harbor 项目劫持三重缺口**：1) `setProjectOwnerLabel` 把 `409 Conflict` 当成功返回 `nil`，并发抢注/空 description 标签的败者静默宣称归属，读取并改写他人项目；2) `adopt-scope-policy` 未禁止 Tier 1 设 `spec.registry.allowAdopt: true` 与 `deletionPolicy: Delete`；3) `workspace_types.go:508` 允许两步清空 `spec.registry: nil` 再重建切换 `project` 绕过 CEL 不可变性 | 1) `409` 时必须重读 `getProjectOwnerLabel` 严格校验 `actualOwner == owner`（区分缺失与空值），不匹配立即返回 `ErrProjectConflict`；<br>2) `adopt-scope-policy` 禁止 Tier 1 设置 `spec.registry.allowAdopt == true` 或启用项目删除；<br>3) 控制器以 `ws.Status.Registry.Project` 为准校验不可变并加固 CEL 禁止已配置后换绑项目 |
| **SEC-07** | `rbac/manager-role.yaml:127-141`<br>`webhook/deployment.yaml:171`<br>`configmap-platform.yaml:36-45`<br>`workspace_lifecycle.go:489-500`<br>`workspace_registry.go:219` | **RBAC 权限膨胀与高敏凭证暴露**：1) 开启 `registry.enabled=true` 时重开全集群 `secrets` CRUD，回退 S16 最小权限成果；2) 独立 Webhook Deployment 复用 controller-manager 的高权 SA，将全集群 `namespaces/delete`、`rolebindings`、`nodes/patch`、`secrets` CRUD 暴露给高并发对外准入面；3) `configmap-platform.yaml` 漏把 Harbor 管理员密钥 `registry.harbor.existingSecret` 加入 `blockedSharedSecretNames`；4) 纳管 NS 开 `spec.registry` 但无 `compute` 时漏打 `webhook-mutate=true` 且 Secret 缺 `platform-secret=true` 标 | 1) 为独立 Webhook 渲染**专属只读最小权限 `ServiceAccount` + `ClusterRole`**（零写动词、零 Secret 读正文权限）；<br>2) `registry.harbor.existingSecret` 强制自动注入 `blockedSharedSecretNames` 与 `platformCertSecretNamesCEL`；<br>3) 为拉取 Secret 补打 `workspace.scclabs.dev/platform-secret=true`；启用 `spec.registry` 时强制开启 `webhook-mutate=true` 并要求启用 `security-policy=enforce`；长远解耦 Harbor 后核心 `manager-role` 彻底零集群级 Secret 写权限 |
| **SEC-08** | `internal/webhook/workspace_webhook.go:72-98`<br>`workspace_lifecycle.go:219-246`<br>`rbac/workspace-platform-roles.yaml:236-291` | **伪造注解绕过 `WorkspaceTemplate` 与防删锁**：Tier 1 创建 `Workspace` 时预填用户可写注解 `workspace.scclabs.dev/template-applied: "tier@1"` 或构造假 `applied-template-defaults` JSON，直接让 `WorkspaceMutator` 和 `WorkspaceReconciler` 跳过模板合并与 `defaultDeletionProtection`，且仍报告 `TemplateResolved=True` | `WorkspaceMutator` 与 `adopt-scope-policy` 在 `CREATE`/`UPDATE` 时严禁非控制器调用方写入/篡改 `workspace.scclabs.dev/template-applied`；控制器改以只读子资源 `ws.Status.AppliedTemplate` 作为是否已物化的唯一权威依据，并彻底移除 `applied-template-defaults` 旧迁移垫片 |
| **SEC-09** | `admission/tenant-policy.yaml:138-152,283-293,425-451`<br>`admission/job-helper-policy.yaml:30-38`<br>`admission/devbox-policy.yaml:189-196`<br>`admission/workload-queue-policy.yaml:174-180`<br>`admission/config-env-policy.yaml:39-43` | **默认 `webhook.enabled=false` 下 VAP 纵深防御 4 项缺口**：1) `job-helper-policy` 漏覆盖 Kubeflow/Ray 等第三方 CRD，允许嵌入 VIP 池污点容忍度穿透 `tenant-policy`；2) `devbox-hardening-policy` 仅检查 `extraVolumes`，遗漏 `volumes`/`env`/`envFrom`/`hostNetwork`/`privileged`/`nodeName`/`ports` 等全字段（混淆代理人漏洞）；3) `workload-queue-policy:175` 将 `xgboostReplicaSpecs` 错拼为 **`xgbReplicaSpecs`**，致 `XGBoostJob` 绕过 Spot 优先级限制；4) `tenant-policy` 缺少 S1 0-GPU 容器 `NVIDIA_VISIBLE_DEVICES=='void'` 断言，且 `tenant-policy`/`config-env-policy` 漏拦截 AMD/昇腾环境变量（`ROCR_*`/`HIP_*`/`ASCEND_*`） | 1) 将 `job-helper-policy`/`workload-hardening-policy`/`workload-image-policy` 扩展覆盖全部已启用的第三方负载 CRD；<br>2) 补齐 `devbox-hardening-policy` 全字段校验并与 `adapter_devbox.go` 同步补齐 `imagePullSecrets` 检查；<br>3) 修正 `xgbReplicaSpecs` → `xgboostReplicaSpecs`；<br>4) 在 `tenant-policy` 补齐 0-GPU 容器 `void` 断言与多厂商加速卡禁写环境变量表 |
| **SEC-10** | `internal/controller/network_shared.go:107-123,275-297,388-412,555-584,814-817,934-958` | **网络隔离 3 项绕过**：1) `platformAllowedNamespaces` 把监控/网关/Ingress/Sandbox 等**入站**命名空间塞进了**出站**规则，且在 `egressMode: DenyAll` 下依然放行全端口出站；2) 原生 `NetworkPolicy` 的 `Allowlist` 与 Profile 端口规则未扣除 `IntranetCIDRs`/`PodCIDRs`/`ClusterCIDRs`/`ServiceCIDRs`/`NodeCIDRs`，写 `egressAllowCIDRs: ["10.0.0.0/8"]` 直接打穿全集群东西向与宿主机管理端口；3) Cilium `egressDeny` 对宿主机高危端口仅封 TCP，漏封 UDP（`30000-32767` NodePort 等） | 1) 严格拆分 `ingressOnlyPlatformNamespaces` 与 `egressAllowedPlatformNamespaces`；`DenyAll` 模式下默认禁止主动访问平台/Ingress/CIDR 出站；<br>2) 原生 `NetworkPolicy` `Allowlist` 与 Profile 端口规则统一扣除 `AllowAllExceptCIDRs`（私网/Pod/Service/Node CIDR）；<br>3) Cilium 宿主机高危端口 `egressDeny` 同时覆盖 TCP 与 UDP |
| **SEC-11** | `internal/controller/workspace_controller.go:194` (`config/rbac/role.yaml:133-150`)<br>`rbac/workspace-platform-roles.yaml:165-170,255-260` | **RBAC 提权与 Tier 1 范围 VAP 绕过**：1) Kustomize `config/rbac/role.yaml` 的 `clusterroles: bind` 缺少 `resourceNames`（理论上可绑定 `cluster-admin`）；2) `platform-rb-scope-policy` 与 `adopt-scope-policy` 仅匹配 `system:serviceaccount:<managersNS>:`，若管理员将 `workspace-platform-client` 绑给 OIDC User/Group 或 ArgoCD/CI SA，两条 VAP 直接失效，可在 `kube-system` 创建 `workspace-admin` 绑定！ | 1) 在 `workspace_controller.go:194` 注解补齐 `resourceNames=workspace-admin;workspace-edit;workspace-view;workspace-external-runner` 并重新生成 `config/rbac/role.yaml`；<br>2) 将 `platform-rb-scope-policy` 与 `adopt-scope-policy` 的 `matchConditions` 反转改为**拦截除 `managerSA`、`clusterAdminGroups`、`clusterAdminUsers` 外的所有调用方**（与 `namespace-label-guard` 对齐） |
| **SEC-12** | `internal/controller/workspace_identity.go:190-271`<br>`pkg/access/grant.go:118-137,426`<br>`internal/cli/ws/access.go:349-356`<br>`rbac/workspace-catalog-viewer.yaml:59-75` | **过期凭据残余权限与冻结绕过**：1) 独立 `access-enabled=true` Namespace 上的 `--ttl`/`--expires-at` 授权无控制器巡检，**永不过期**；2) 过期清理仅删 RoleBinding 而保留 SA，因 `workspace-external-catalog` 绑定了整个 `system:serviceaccounts:workspace-accounts` 组，过期/挂起 SA 凭有效 JWT 仍可枚举全集群规格/资源池目录；3) `Grant`/`SetAccessRole` 未检查 `AnnotationAccessFrozen`，可在冻结期短暂重开权限 | 1) 增加轻量独立的身份过期巡检（覆盖 `access-enabled=true` NS），到期自动清理 RoleBinding **并轮换/删除过期 SA 立即吊销 JWT**；<br>2) `Grant` 与 `SetAccessRole` 严格校验并拒绝修改 `AnnotationAccessFrozen=="true"` 的冻结主体，并在 `platform-rb-scope-policy` 禁止 Tier 1 篡改冻结注解 |

### 2.3 Medium / Low 安全加固清单（SEC-13 ~ SEC-17）

| 编号 | 级别 | 位置 | 隐患详情 | 加固措施 |
| :--- | :---: | :--- | :--- | :--- |
| **SEC-13** | MED | `workspace_registry.go:379-385,584-590,78-87,329-333`<br>`pkg/harbor/client.go:171-184,582-657` | 1) `harborRobotBaseName` 未哈希分隔，`("app","prod-1")` 与 `("app-prod","1")` 碰撞且 `409` 会互删对方 Robot，且超 255 字符失败；<br>2) `--harbor-url` 未拒绝内嵌 `user:pass@`、`?query`、`#fragment`，会泄露进 `Status.ConsoleURL` 与日志；<br>3) Namespace 先于 Workspace 被删时跳过 Robot 吊销，凭据最长孤立存活 30 天 | 1) 采用 `<trunc-proj>-<trunc-cluster>-<hash8>-pull-<slot>` 确定性定长防碰撞命名；<br>2) `NewClient` 严格拒绝含 `User`/`RawQuery`/`Fragment` 的 URL；<br>3) `Workspace.Status.Registry` 记录受管 Robot ID，NS 已删时仍可精确吊销 |
| **SEC-14** | MED | `admission/secret-policy.yaml:60-84`<br>`internal/webhook/security_guards.go:253-254`<br>`charts/workspace/templates/_helpers.tpl:671-673` | `secret-policy` 漏检查 `*-webhook-server-cert`/`*-metrics-server-cert` 后缀；Webhook 拦截 `*-hostkey`/`*-credentials` 但 VAP 未对齐；拆分部署时 `imgbuild-registry-pull` 可能漏保护 | 统一证书与敏感后缀列表到单一 Helm 辅助函数并同时渲染至 `secret-policy`、`tenant-policy` 与 `workspace-platform` |
| **SEC-15** | MED | `rbac/workspace-external-runner.yaml:30-73`<br>`rbac/workspace-edit.yaml:31-80`<br>`rbac/workspace-platform-roles.yaml:24,54` | `runner`（CLI 默认角色）仍比 `edit` 权限高（全套工作负载/Service/ConfigMap CRUD vs `edit` 仅 Pod/PVC），且 `workspace-edit` 无视 `allowMemberPodExec=false` 开放 `pods/portforward`；多处静态无前缀 RBAC/ConfigMap 名在多 Release 并存时冲突 | 理顺 `view < edit <= runner < admin` 权限梯度；`pods/portforward` 受 `allowMemberPodExec` 统一管控；非契约型 RBAC 对象全面使用 `workspace.resourceName` |
| **SEC-16** | MED | `workspace_lifecycle.go:481-518,701`<br>`workspace_shared.go:384-414`<br>`pkg/platform/validate.go:222-254` | 纳管 NS 默认零安全策略却报 `Ready=True`；`SharedSecretCache` 仅 Watch `platformNS`，跨 NS 共享源 Secret 撤销 `shareable=true` 永不触发回收；`ValidateSharedSecretSource` 传 `nil` 漏检 `reservedPrefixes` | `doctor`/`audit` 显式标黄无安全策略的纳管 NS；限制共享 Secret 源仅在 `platformNS`（或动态 Watch 配置的源 NS）并传入 `ReservedSecretPrefixes` |
| **SEC-17** | MED/LOW | `workload_adapters.go:707-734`<br>`workload_webhook.go:584-605`<br>`pod_webhook.go:948-973`<br>`admission/httproute-policy.yaml:48-51`<br>`prometheus/controller-manager-metrics-monitor.yaml:43`<br>`internal/cli/ws/access.go:393-444` | `rayClusterRDMAPods` 忽略 `suspend:true` 的 workerGroup；`trusted-workload` 允许租户 `UPDATE` 改 `spec.replicas` 绕过 Kueue 扩容；`ownerCache` 30s TTL 存在挂起时间窗；`httproute-policy` 未限制 `sectionName`；`ServiceMonitor` 非 cert-manager 模式用 `insecureSkipVerify:true` 传 BearerToken；`access exec` 未限制临时 kubeconfig 上限 | 忽略已挂起 workerGroup；禁止非受信任调用方改 `trusted-workload` `replicas`；缩减或按 suspend 失效 `ownerCache`；支持 `httproute` 可选 `sectionName` 约束与自定义 Metrics CA；`access exec` 默认上限收紧至 `4h` |

---

## 3. 程序零缺陷与并发竞态修复方案（BUG-01 ~ BUG-20）

### 3.1 Critical & High 缺陷清零（BUG-01 ~ BUG-10）

| 编号 | 级别 | 精确位置 | 缺陷根因 | 修复方案 |
| :--- | :---: | :--- | :--- | :--- |
| **BUG-01** | **CRITICAL** | `pkg/harbor/client.go:342-367,283-326`<br>`workspace_registry.go:169-200` | **Harbor 新建项目后永久 `ProjectConflict` 死锁**：`POST /projects` 201 成功后若 `setProjectOwnerLabel` 3 次短暂 5xx 失败，不写回 `Status.Registry.ProjectID` 直接报错；下次协调发现已存在无标项目且 `KnownProjectID==0 && !AllowAdopt` → 永久卡死 `Phase: Conflict` | 创建项目成功后若后续打标失败，仍返回已创建 `projectID` 并持久化写入 `ws.Status.Registry.ProjectID`（置 `Phase: Error`），重试时携带 `KnownProjectID` 幂等补标 |
| **BUG-02** | **CRITICAL** | `workspace_controller.go:428-444,908-918`<br>`controllers.go:176-182` | **修改 `--shard-count` 重分片导致存量 Workspace 永久孤儿**：如 `2 → 4` 扩容时，旧标 `shard=1` 新哈希为 `3` 的 Workspace：Shard 0 谓词拒绝、Shard 1 谓词拒绝、Shard 3 服务端 Cache 看不到 → 全体分片永远遗弃 | 在独立 `--mode=global`（或 Shard 0）启动期增加一次性 `ShardRebalancer` 扫描无过滤 `Workspace` 元数据，批量修正过期的 `workspace.scclabs.dev/shard` 标签（及子资源标签） |
| **BUG-03** | **CRITICAL** | `cmd/main.go:313-321,585,600`<br>`controllers.go:176-182`<br>`pod_webhook.go:1847-1860`<br>`charts/workspace/templates/webhook/service.yaml:20-27` | **分片 `--mode=all` 静默丢失 `(N-1)/N` 准入配置**：开启 `sharding.enabled=true` + `webhook.enabled=true` + `dedicated=false` 时，非 0 分片的 `CatalogReader` 按 `shard=<id>` 过滤了 `Workspace`，而 `PodMutator` 遇到 `NotFound` 静默忽略，导致大部分 Pod 丢失 `defaultQueue`/`defaultInstanceType`/`maxExecutionTime`/`defaultJobTTL` | **Helm 渲染期强制门禁**：`manager.sharding.enabled=true`（`shardCount > 1`）且 `webhook.enabled=true` 时，强制要求 `webhook.deployment.dedicated=true`（否则 `fail` 报错），从架构上彻底消除分片缓存与全量准入的冲突 |
| **BUG-04** | **CRITICAL** | `charts/workspace/templates/webhook/deployment.yaml:57,80-108`<br>`metrics/controller-manager-metrics-service.yaml:23-25`<br>`prometheus/controller-manager-metrics-monitor.yaml:46-49`<br>`network-policy/allow-{metrics,webhook}-traffic.yaml` | **独立 Webhook 部署双重失能**：1) 漏传 `--shard-count`（`WorkspaceMutator` 恒见 `1` 永不打分片标）及 `--webhook-kube-api-qps/burst`/`--metrics-cardinality`；2) Webhook Pod 标签为 `control-plane: webhook-server`，指标 Service / `ServiceMonitor` / `allow-metrics-traffic` 只选 `controller-manager`，全部 `workspace_webhook_admissions_total` 指标与 `WorkspaceWebhookDenialSpike` 告警完全失明 | 在 `webhook/deployment.yaml` 补齐 `--shard-count`、`--webhook-kube-api-qps/burst`、`--metrics-cardinality`；为独立 Webhook 渲染专用 Metrics Service、`ServiceMonitor` Endpoint 与 `:8443` NetworkPolicy 放行规则 |
| **BUG-05** | **CRITICAL** | `workspace_shared.go:478,484,546`<br>`namespace_common.go:739-782` | **`sharedResourceSyncer` 操作 `ServiceAccount/default` 必然 `409 Conflict` 循环**：使用 Informer 缓存 `s.client` 作为 reader 执行 `MergeFromWithOptimisticLock`，当 ≥2 个共享 Secret 需挂载 `imagePullSecrets` 时，第二次迭代读到旧 `ResourceVersion` 必然冲突，并与 Harbor 阶段并发冲突 | 将同一 Namespace 内需要增删的 `imagePullSecrets` 合并为**单次原子重试 Patch**（使用 `retry.RetryOnConflict` + 统一读源），彻底消除多 Secret 与多阶段互撞 |
| **BUG-06** | **CRITICAL** | `workload_accounting_controller.go:44,94-97`<br>`pkg/metrics/metrics.go:344,365`<br>`workspace_controller.go:525` | **GPU 计量重复计费 + Shard-0 98.4% 永久指标泄漏**：单小时完成 >8,192 作业时 `dedupRing` 整桶清零引发重复累加；`DeleteComputeGPUSeconds` 在分片 `K` 调用而数据只在 Shard 0 内存，分片 `1..63` 删除的租户指标永久泄漏 | 换用 1 分钟粒度环形分桶（无整桶清零上限，超限仅按 FIFO 淘汰最老条目）；由运行 `WorkloadAccounting` 的 `global` 进程直接监听 `Workspace` Delete 事件回收 `computeGPUSecondsTotal` |
| **BUG-07** | **HIGH** | `pkg/template/merge.go:189-213`<br>`api/v1alpha1/workspace_types.go:427` | **`WorkspaceTemplate` 合并静默关闭 `spec.registry.enabled`**：`Enabled` 与 `AllowAdopt` 均为 `bool` 而非 `*bool`，租户只覆盖 `storageQuota` 就会让 `dst.Enabled==false` 覆盖模板的 `true`，而 `allowAdopt:true` 则无法被覆盖为 `false` | 将 `Enabled`/`AllowAdopt` 改为 `*bool`（或在 `mergeRegistry` 保持明确三态语义并同步更新 CEL 与单测） |
| **BUG-08** | **HIGH** | `workspace_registry.go:215-259,614-621` | **Harbor `forceRotate` 时 SA 冲突致提前销毁旧 Robot 中断拉取**：`retireSupersededPreviousRobot` 在 `syncManagedPullSecret` 与 `ensureDefaultSAPullSecret` 成功之前就删掉了旧 Robot；一旦后续步骤失败重试，`LastRotatedNonce` 未更新会再次触发轮换并立即击杀在用凭据 | 重排时序：1) 先写 Secret + 更新 `LastRotatedNonce` 落盘（或记录在 Secret 注解的 `rotated-nonce`）；2) 确认 Secret 提交成功后再按宽限期异步退役旧 Robot；3) 将 SA 挂载失败与 Robot 轮换解耦 |
| **BUG-09** | **HIGH** | `pkg/capacity/capacity.go:987-996,1256-1269` | **`borrowLimitByFamily` 大小写/别称未归一化致静默无限借用**：`addElasticFamilies` 归一化键名，但 `lookupFamilyLimit` 做原始 map 精确查找，导致 `"H800-RDMA"`/`"NVIDIA-H800"` 查不到直接退化为 `nil`（无限借用）；且非 RDMA 的 `"h800": 4` 误回退限死 `h800-rdma` | 入口处先将 `BorrowLimitByFamily` 归一化为规范 `familyKey` map；查找仅做精确归一化 `familyKey` 匹配，不再拿纯非 RDMA 键去误匹配 RDMA 族 |
| **BUG-10** | **HIGH** | `workspace_controller.go:372-403,599`<br>`workspace_lifecycle.go:627-641` | **Nil 解引用 Panic + 阶段短路永久丢失共享拉取密钥**：1) `computeWorkspaceStageDigests` 在 `L375` 判空 `cfg` 后却在 `L402` 无条件访问 `cfg.Compute`；2) `SyncDisabled=true` 且 `SA/default` 尚未就绪返回 `RequeueAfter: 2s` 后被 `recordFullSync` 标记已同步，2s 重试被短路直接跳过 | 1) 将 `cfg.Compute` 移入 `if cfg != nil` 块内；2) 在 `stageRes` 中增加 `sharedReady bool`（未完成 SA 挂载时置 `false`），`prev.lastSharedReady == false` 禁止短路 |

### 3.2 Medium / Low 缺陷清零清单（BUG-11 ~ BUG-20）

| 编号 | 位置 | 缺陷详情 | 修复方案 |
| :--- | :--- | :--- | :--- |
| **BUG-11** | `api/v1alpha1/workspace_types.go:439`<br>`workspace_registry.go:78-86,154-157,239-276,480-490,561-564` | `spec.registry.storageQuota` 缺 CEL 校验（`"0"` 静默跳过配额但状态谎报 `0`，`"-1"` 变无限）；`spec.registry: nil` 在未落盘状态前漏删已建 Secret/Robot；`SA/default` 不存在时提前置 `RegistryReady=True`；Harbor 服务端 TTL 上限低于 `RobotTTL*Threshold` 时每分钟无限轮换 | 加 CEL 要求 `storageQuota > 0`；无条件幂等清理 `spec.registry: nil`；`SA/default` 未挂载完保持 `RegistryReady=False (WaitingForDefaultSA)`；轮换窗口按 `min(configured, actualTTL*threshold)` 动态计算防止无限轮换 |
| **BUG-12** | `pkg/harbor/policies.go:112-324`<br>`pkg/harbor/client.go:342-367` | 清空 `tagRetention` 永不删除已有 Harbor 保留策略；`syncImmutableTags` 忽略 `Decoration`/`ScopeSelectors` 易误删管理员规则；`listImmutableTagRules` 满 100 页静默截断；新建项目后首次 `StorageUsedBytes` 恒为 `nil` | `tagRetention==nil` 时调用 `DELETE` 清理受管保留策略；精确匹配受管规则标识；超页数显式返回错误；新建项目后读取一次配额回填 `StorageUsedBytes` |
| **BUG-13** | `workspace_registry.go:851-873`<br>`workspace_controller.go:1040` | `registryPullSecretWatchPredicate` 忽略 `Annotations`/`Type` 篡改；未 Watch `SA/default`，手工移除 `imagePullSecrets` 不会自愈 | 谓词补齐 `Type` 与受管注解比对；在受管 Namespace 监听 `SA/default` 的 `imagePullSecrets` 漂移 |
| **BUG-14** | `resourcepool_controller.go:128-150` | `markPoolPodDriven` 用 `lastStatusSync` 是否存在代替显式 `urgent` 标志，导致紧急节点健康/污点同步被并发 Pod 事件降级延迟 | 维护独立 `urgent map[string]bool` 集合，`markPoolPodDriven` 在 `urgent[name]==true` 时绝不降级 |
| **BUG-15** | `cohort_controller.go:134-139,179-189,474,573`<br>`hardware_probe_controller.go:209-217` | 1) `CohortProjection` 未 Watch `ClusterQueue`，共享弹性 CQ 被删不自愈；2) `reconcileSharedElasticClusterQueues` 未用 `IsInactiveWorkspaceForReservations` 过滤冲突租户，生成指向已删部门 Cohort 的悬空 CQ；3) `cohort_controller:138` 错用 `DefaultNamespace` 忽略 `WORKSPACE_NAMESPACE`，`hardware_probe:209` 在 `Config==nil` 时匹配任意 NS ConfigMap | 补齐 `ClusterQueue` Watch；统一使用 `IsInactiveWorkspaceForReservations`；抽取公共 `resolvePlatformNamespace()` 统一读取 `platform.Namespace()` |
| **BUG-16** | `pkg/platform/config.go:1192-1196`<br>`pkg/platform/validate.go:614-617`<br>`pkg/access/client.go:74,96` | `Config.NetworkHash()` 漏纳入 `Integrations.GatewayAPI`；`DeniedNodePorts` 注释与实现不一致；`validateAllConfigSections` 漏验 `NamespacePrefix`/`PodSecurity`/`DefaultTrashRetention`/`VendorRules`；`pkg/access` 硬编码 `"workspace-system"` | 将 `Integrations.GatewayAPI` 加入 `NetworkHash()`；补齐 `validateAllConfigSections` 校验与注释一致；`pkg/access` 默认读 `platform.Namespace()` |
| **BUG-17** | `workload_webhook.go:1441-1446`<br>`admission/job-helper-policy.yaml:62-68`<br>`admission/hardening-policy.yaml:129-158`<br>`admission/devbox-policy.yaml:198-201` | `CronJob.spec.jobTemplate.metadata` 在 Webhook 和两条 VAP 中均被漏检；`devbox-hardening-policy` 阻断携带既有 `overlay.nri.scclabs.dev/*` 注解的正常 `UPDATE` | 补齐 `spec.jobTemplate.metadata` 校验；`devbox-hardening-policy` 在 `UPDATE` 时放行与 `oldObject` 一致的既有注解 |
| **BUG-18** | `admission/tenant-policy.yaml:237-282,433-434`<br>`rbac/manager-role.yaml:1-16` | `tenant-policy` 硬编码 `runtimeClassName` 与 `nvidia.com/gpu`，拒绝 `gpu.vendorRules` 合法注入；`manager-role` 在 `manager.mode=webhook` 时仍授予全套控制器写权限 | 由 Helm 将 `gpu.vendorRules` 的 `runtimeClassName` 与资源前缀动态渲染至 `tenant-policy`；`manager-role` 感知 `mode=webhook` 严格收窄为只读 |
| **BUG-19** | `pkg/metrics/metrics.go:340-345` | `DeleteComputeGPUSeconds` 释放 `gpuSecMu` 后在锁外调用 `DeletePartialMatch`，与并发 `AddComputeGPUSeconds` 存在竞态 | 保持持锁执行精准 `DeleteLabelValues` 后再解锁 |
| **BUG-20** | `internal/cli/ws/{cmd,simulate,dryrun,platform,access,doctor,status,audit}.go` | 7 项 CLI Bug：`simulate --json` 覆盖 `-o`（与帮助文案相反）、`pools[0]` 为 CPU 时 `simulate` GPU 推断恒返回 `cpu`、`dry-run` 省 `-n` 对命名空间对象发集群 URL 报 405、`platform list` 忽略冻结/过期、`access -n` 漏 Workspace 暂停告警、`doctor`/`simulate` 回退 NS 漏 `namespacePrefix`、`doctor` 漏检 `WorkspaceMutator`；且 `status`/`doctor`/`audit` 完全缺少 Harbor Registry 视图 | 逐项修复 7 处 CLI 缺陷，并同步对齐 `status`/`doctor`/`audit` 展示项（若 Harbor 抽离为扩展则按探测结果按需展示） |

---

## 4. 极致外部解耦实施方案（尽可能不耦合其他项目）

> **现状核查**：`charts/workspace/templates/NOTES.txt:17` 虽宣称“默认零外部耦合”，但实测 `5ef5696` 在 Core Go 代码与默认 Chart 渲染中仍**无条件硬编码**了 `imgbuild`（`imgbuild-registry-pull`、`workspace.scclabs.dev/build-for`）、`gateway.scclabs.dev/*`、`devbox-commit-`、`workspace-jfs-mask`、Spiderpool/Calico/Whereabouts/OVN 注解前缀与 `cilium.io`/`k8s.cni.cncf.io` RBAC，并新增了 ~2,500 行强绑定 Harbor v2 的编排逻辑。

### 4.1 目标微内核与外围零耦合架构

```mermaid
flowchart TB
    subgraph Core["workspace 极简微内核 (零兄弟项目 / 零第三方 CRD 强依赖)"]
        CRDs["4 个纯净 Core CRDs<br/>Workspace / WorkspaceTemplate / ResourcePool / InstanceType"]
        CoreCtrl["核心控制器<br/>Global (Node/RP/Cohort) + WorkspaceShard (NS/NetPol/Quota/RBAC/Shared)"]
        CoreAdm["核心准入<br/>原生 K8s 7 类负载 Mutator + 纯核心安全 VAP"]
        SDK["纯 client-go SDK & CLI<br/>api/v1alpha1 + pkg/access + cmd/kubectl-ws"]
    end

    subgraph Ports["声明式配置与窄接口端口 (internal/port/*)"]
        P1["QueueProvider 端口"]
        P2["NetworkEngine 端口"]
        P3["WorkloadDescriptor 表驱动注册表"]
        P4["AcceleratorVendorRule 加速卡表"]
        P5["通用安全原语 (protectedPrefixes / reservedSecrets / exemptLabelSelector / csiMasks)"]
    end

    subgraph Optional["外置/按需解耦集成 (默认零加载 / 零 RBAC / 零 VAP / 零代码泄露)"]
        O1["Kueue v1beta2 (internal/integration/kueue)"]
        O2["Cilium / Multus (按 engine/flag 按需授 RBAC)"]
        O3["Gateway API (显式开关，默认零 gateway.scclabs.dev 耦合)"]
        O4["第三方 AI 算子扩展包 (Kubeflow / Ray / JobSet / LWS / Agents)"]
        O5["外部独立控制器/扩展 Chart (Harbor Registry / DevBox / OverlayNRI / JuiceFS Mask)"]
    end

    Core --> Ports
    Ports -.->|按需启用| Optional
```

### 4.2 六大彻底解耦工程措施

#### 1. Harbor 镜像仓与 `imgbuild` 彻底解耦（释放 ~2,500 LOC 并守住零 Secret 写 RBAC 红线）
- **问题本质**：`workspace` 的定位是 Kubernetes 租户治理与算力调度边界，直接内置 Harbor v2 HTTP 客户端（`pkg/harbor/` 1,343 LOC）、11 个 `--harbor-*` 启动参数、873 行 `workspace_registry.go`、默认名 `"imgbuild-registry-pull"` 及 7 个 `imgbuild.scclabs.dev/*` 迁移常量，不仅破坏了“核心零外部系统耦合”原则，还迫使 `manager-role` 重开全集群 `secrets` 写权限，并将外部 Harbor 网络抖动直接耦合进核心控制器工作池。
- **推荐演进架构（两步平滑解耦）**：
  - **第一步（立即隔离解耦）**：
    1. 将 `pkg/harbor` 迁入 `internal/integration/harbor`；将 `workspace_registry.go` 拆分为完全独立的异步 `WorkspaceRegistryReconciler`（仅当 `--harbor-url` 显式配置时注册，独立 worker 池/限流器/熔断器，不碰 `WorkspaceReconciler` 任何状态）；
    2. 彻底去除 `"imgbuild-registry-pull"` 与 `imgbuild.scclabs.dev/*` 默认硬编码：通用默认拉取 Secret 名改为 `workspace-registry-pull`（仅通过 `registry.pullSecretName` 兼容自定义为 `imgbuild-registry-pull`），历史 `imgbuild` 接管代码收口到显式迁移开关 `--harbor-adopt-legacy-secret` 并在下个 minor 版本移除；
    3. 当 `registry.enabled=false` 时，默认渲染产物与 `WorkspaceReconciler` **零 Harbor/imgbuild 引用、零集群级 Secret 写 RBAC**。
  - **第二步（最终架构，v0.26+/v1alpha2）**：将 Harbor 编排抽离为独立仓库/二进制 `workspace-harbor-addon`（监听标准 `Workspace` CR + 独立最小权限 SA），Core `workspace` 彻底回归 100% 纯 K8s 控制面。

#### 2. 清零全部兄弟项目硬编码（真正兑现 `NOTES.txt` 零耦合承诺）
- **`imgbuild`**：
  - 将写死在 10 个 VAP Binding、2 个 Webhook 与平台 RBAC 中的 `workspace.scclabs.dev/build-for DoesNotExist` 替换为**通用可配置排除标签** `admissionPolicy.exemptNamespaceLabelKeys: []`（默认空；生态预设 `scclabs-ecosystem-values.yaml` 中配 `["workspace.scclabs.dev/build-for"]`）。
  - 从 `configmap-platform.yaml:44` 与 `_helpers.tpl:672` 中删除硬编码的 `"imgbuild-registry-pull"`。
- **`devbox`（清理 224 处分散耦合）**：
  - 删除 `internal/webhook/security_guards.go:276` 无条件硬编码的 `"devbox-commit-"` 前缀，完全改由 `cfg.Security.ReservedSecretPrefixes` 配置驱动；
  - 将 `devbox.scclabs.dev/workload-role=helper` 统一收敛为通用 `workspace.scclabs.dev/workload-role=helper`；
  - 将 `adapter_devbox.go`（400 LOC）、`devbox-policy.yaml`（205 LOC）与 `integration-roles.yaml` 中的 `devboxcommits`/`devboxoperations` 迁入独立扩展目录 `internal/integration/devbox` 与独立可选子 Chart / `integrations/devbox/`，**核心代码零 `devbox` 标识符**。
- **`overlay-nri` & `juicefs-mask`**：
  - `pod_webhook.go:1059-1133` 的 `overlay.nri.scclabs.dev/*` `/dev/shm` 回填迁出至 `internal/integration/overlaynri`（且不再依赖 `isDevBoxEnabled`）；
  - `_helpers.tpl:493` 不再为通用 `csiConfigMasks` 强行默认 `configMapName: "workspace-jfs-mask"`（改为通用 `"workspace-csi-mask"` 或必填）；`security_guards.go:910-1413` 拆分为独立的 `internal/webhook/csi_mask.go`。
- **`gateway.scclabs.dev/*`**：
  - 仅在 `integrations.gatewayAPI.enabled=true` 时才渲染 `tenant-policy` / `job-helper-policy` 中的 `gateway.*` 保护规则与 Webhook 检查；默认关闭时核心模板与 Go 代码不硬编码 `gateway.scclabs.dev/*`（改由通用 `security.protectedMetadataPrefixes` 驱动）。

#### 3. 第三方 CNI / IPAM 与网络后端按需解耦
- **解除 Spiderpool / Calico / Whereabouts / OVN 硬编码**：
  - `api/v1alpha1/instancetype_types.go:32,44` 的 CRD CEL 仅校验标准 K8s 注解语法与非空，移除写死的 `ipam.spidernet.io/ip(s)` 与特定 CNI 前缀，统一交由平台配置 `instanceTypes.rdma.{allowedAnnotationPrefixes,forbiddenAnnotationKeys}` 校验；
  - `pkg/platform/config.go:1009-1027` 默认仅包含标准 `k8s.v1.cni.cncf.io/networks`，特定 IPAM 前缀迁至生态预设；
  - `internal/webhook/workload_webhook.go:1571,1691` 错误提示移除 `"Spiderpool"` 字样。
- **Cilium / Multus RBAC 按需授权**：
  - `charts/workspace/templates/rbac/manager-role.yaml:258-281` 不再无条件授予 `cilium.io/ciliumnetworkpolicies` 与 `k8s.cni.cncf.io/multi-networkpolicies` 权限，改为分别受 `integrations.cilium.enabled`（或 `network.engine != kubernetes`）与 `integrations.multus.enabled` 控制；
  - `pkg/naming/naming.go:250,556` 中硬编码的 `"cilium-secrets"` 迁至 `platform.config.network.reservedNamespaces` 默认可配置项。

#### 4. 第三方 AI CRD（Kubeflow / Ray / JobSet / LWS / Agents）从核心解耦
- **清除半成品 `MXJob` 漂移**：从 `workload_adapters.go:176` 与 `pod_webhook.go:71` 移除（或统一补全全链路，推荐移除因 Kubeflow Training Operator v1.9+ 已废弃 MXNet）；
- **统一元数据描述符**：消除 `pod_webhook.go` 中 5 处重复的第三方 Kind `switch` 与 `workload_webhook.go` 中 `TrainJob`/`JobSet`/`LWS` 特判，全部由 `internal/integration/workloads` 注册表按 `--enabled-integrations` 动态装载（未启用时 **0 匹配、0 注册**）；
- **`integration-roles.yaml` 数据驱动化**：从 567 行手写 YAML 收敛为 ~180 行表驱动渲染模板。

#### 5. 收窄 `pkg/` 公共导出边界（修复非法公共依赖）
当前 `pkg/` 占非测试 Go 代码 22.3%（8,885 LOC），其中 `pkg/capacity` 甚至**导出内部类型 `internal/integration/kueue.FlavorQuota`**（`pkg/capacity/capacity.go:19,130`），外部 Go 模块根本无法编译引用；`pkg/metrics` 通过 `init()` 污染全局 Prometheus Registry。

| 当前包 | LOC | 重构目标位置 | 理由 |
| :--- | ---: | :--- | :--- |
| `pkg/capacity` | 1,501 | **`internal/capacity`** | 依赖 `internal/integration/kueue`，非对外 SDK |
| `pkg/harbor` | 1,343 | **`internal/integration/harbor`**（后续可独立仓库） | 强耦合 SCCLabs 标签契约的内部客户端 |
| `pkg/metrics` | 516 | **`internal/metrics`** | 带全局 `init()` 注册副作用，属内部观测实现 |
| `pkg/template` | 259 | **`internal/template`** | 纯内部模板合并算法 |
| `pkg/resourcepool` | 323 | **`internal/resourcepool`** | 仅内部控制器与 `capacity` 消费 |
| `pkg/instancetype` | 992 | 核心校验留 `internal/instancetype` | 6 个导出函数 0 生产调用，属内部切片推导 |
| `pkg/access` | 1,272 | **保留 `pkg/access`**（纯 `client-go` 零 `controller-runtime` SDK） | 对外公共访问控制 Go SDK |
| `pkg/platform` / `pkg/naming` | 2,685 | 精简保留公共契约子集，内部默认值与兼容垫片下沉 `internal/` | 保持外部工具解析 `workspace-platform` 与标签常量能力 |

---

## 5. 项目设计与实现简化及历史旧设计大清理

### 5.1 拆解 God-Reconciler 与超大单文件

| 现状膨胀文件 | 当前行数 | 简化拆分方案 |
| :--- | ---: | :--- |
| `WorkspaceReconciler` (`workspace_*.go` + `network_shared` + `namespace_common` + `quota_shared`) | 6,865 | 1) Harbor 拆为独立 `WorkspaceRegistryReconciler`；2) 合并消除 `NamespaceSyncReconciler` 重复代码；3) 网络策略拆为 `network_k8s.go` + `internal/integration/{cilium,multus,gateway}` |
| `internal/webhook/pod_webhook.go` | 2,155 | 按单一职责拆为 `pod_mutator.go`（主入口）、`pod_instancetype.go`（规格/GPU/MIG）、`pod_rdma.go`（RDMA/属主链）、`pod_admission_index.go`（零分配索引） |
| `internal/webhook/workload_webhook.go` | 1,961 | 剥离第三方负载特判至 `internal/integration/workloads/`，核心文件压至 `< 800` 行 |
| `internal/webhook/security_guards.go` | 1,413 | 将 L910–1413 独立为 `csi_mask.go`，核心安全守卫压至 `< 600` 行 |
| `pkg/platform/config.go` + `validate.go` | 2,063 | 按域拆分 `core_config.go`、`network_config.go`、`compute_config.go`、`security_config.go` 并删除全部旧版双字段垫片 |
| `internal/cli/ws/doctor.go` | 1,302 | 拆为 `doctor_cluster.go`、`doctor_workspace.go`、`doctor_render.go` |
| `charts/workspace/templates/_helpers.tpl` | 838 | 按职责拆为 `_names.tpl`、`_cel.tpl`、`_security.tpl`、`_integrations.tpl` |

### 5.2 15 项精确重复代码/模板合并与 7 组重叠配置收口

**高收益去重清单（预计净减 ~2,000+ LOC）**：
1. **消除双份共享资源同步器**（~280 LOC）：移除 `WorkspaceReconciler` 内 `if r.SyncDisabled` 重复分支或彻底将独立 `NamespaceSyncReconciler` 合并进单一同步入口（只服务非 Workspace 的 `sync-shared=true` NS，避免同一租户 NS 被两个控制器双写冲突）。
2. **`integration-roles.yaml` 表驱动循环**（~360 LOC）：用单一 Helm `range` 模板生成全部集成的 `edit`/`view`/`runner` ClusterRole。
3. **VAP 公共 CEL 片段提取**（~255 LOC）：`image-policy.yaml`（3 份重复校验）与 `tenant-policy.yaml`（`containers + initContainers + ephemeralContainers` 重复 3–8 次）抽取 Helm partial 宏。
4. **控制面 Deployment PodSpec 复用**（~165 LOC）：合并 `manager.yaml`、`webhook/deployment.yaml`（及新增 `global-deployment.yaml`）公共探针/安全上下文/指标模板，合并 `mutating-webhook-configuration.yaml` 重复 `matchConditions`。
5. **`PriorityClass` 单一真相源**（~75 LOC）：以 Helm 静态模板 `priorityclasses.yaml` 为唯一声明源，精简/移除 `PriorityClassInstaller` 及其未使用的 `Config` 字段（`hardware_probe_controller.go:386`、`cmd/main.go:535`）。
6. **Watch Predicates 与公共辅助工厂化**（~220 LOC）：合并完全相同的 `clusterQueueWatchPredicate`/`localQueueWatchPredicate`、`networkPolicy`/`resourceQuota`/`limitRange` predicates、`sharedSourceSecret*Predicate`、`NamespaceShardPredicate`/`ShardPredicate`，以及 5 个控制器中重复的 `platformNamespace()`/`isPlatformConfig()`。
7. **工具函数去重**（~200 LOC）：3 份手写 FNV-32a（`scale_helpers.go:472`、`workspace_webhook.go:129`、`caches.go:43`）统一用标准库 `hash/fnv`；`rdmaOwnerCache`/`ownerVerifyCache` 合并为统一 `boolTTLCache`；`pkg/template/merge.go:233-259` 4 个指针选择函数合并为 1 个泛型 `ptrOr[T]`；`pkg/platform/validate.go:86-120` 5 个切片校验合并；`capacity`/`kueue`/`instancetype`/`resourcepool` 重复的 `saturatingAddInt32`、`effectiveHealthCheck`、GPU 标签列表、`normalizeGPUModel`、`asString` 全部归口唯一实现。
8. **CLI 薄壳化彻底委托 `pkg/access`**（~175 LOC）：`audit.go` 复用 `pkg/access` 主体提取，`platform.go` 复用 `pkg/access/token.go` 与通用绑定函数，`service.go` 复用 `pkg/access` DNS 校验，`cmd.go` 抽象 `newPlatformActionCmd`。
9. **Webhook 内部去重**（~140 LOC）：合并 `coreProtectedMetadataPrefixes` 与 `cniAnnotationPrefixes`、`appendEphemeralSecCtxPatch` 与 `patch.go`、4 处空切片/追加 JSONPatch、以及 `isServingOwnerKind`/`isPlatformServingControllerPod`/`isMultiNodeCapableKind`。

**7 组重叠配置与参数收口**：
1. 废弃 `--enable-resourcepool-controller`（与 `--controllers` 重叠），统一通过 `--mode=global | workspace-shard | webhook | all` + 精简特性开关控制；
2. `--controllers` 移除伪独立控制器名 `network,quota,queue`（改为 `WorkspaceReconciler` 明确的子功能开关 `--enable-network`/`--enable-quota`/`--enable-kueue`）；
3. 合并双安全配置树（`admissionPolicy.*` vs `platform.config.security.*`），Helm 中只保留唯一真相源 `security.*` 并同时注入 VAP 与 `workspace-platform` ConfigMap；
4. 移除顶层 `Config.DefaultHotSpareNodes` 镜像字段及 `rawComputeConfig` 反序列化垫片，统一读取 `Config.Compute.DefaultHotSpareNodes`；
5. 统一 `workspace.scclabs.dev/kueue-managed` 与 `workspace.scclabs.dev/queue-managed` 双标签为唯一权威标签 `workspace.scclabs.dev/queue-managed`（消除双写与 `workload-queue-policy` 不对齐）；
6. 删除与 `-o json` 重复且优先级反转的 `kubectl ws simulate --json`；
7. 清理 `internal/cli/ws/kube.go:114-115,173-179` 零调用的 `InstanceTypes()`/`WorkspaceTemplates()` 及多余写方法。

### 5.3 历史旧设计与死代码精确清理清单

| 清理类别 | 精确位置（`5ef5696` 核实） | 清理动作 |
| :--- | :--- | :--- |
| **1. 废弃 CRD 字段与平台配置** | `api/v1alpha1/workspace_types.go:577-582`（`trashRetention`，含 `config/samples/workspace_v1alpha1_workspace.yaml:54`、`workspace_lifecycle.go:284-289,797`、`config.go:381`）；<br>`api/v1alpha1/workspacetemplate_types.go:24-32,43-46`（单值 `TemplateSyncPolicy=Once`）；<br>`pkg/platform/config.go:276-280,385-386,733-734`（`SandboxNamespace`、`type Storage = StorageConfig`、顶层 `DefaultHotSpareNodes`） | `v1alpha1` 周期内停止文档/Sample 推广并在 `v1alpha2` 移除 `trashRetention` 与 `TemplateSyncPolicy`；立即删除 0 引用的 `type Storage = StorageConfig`、弃用 `SandboxNamespace` 与双热备字段垫片 |
| **2. 过期版本迁移垫片与旧别名** | `workspace_lifecycle.go:128-130,154-157,237-246`（`annotationAppliedTemplateDefaults`）；<br>`values.yaml:406-410` & `_helpers.tpl:593-600,811-837`（`legacyWorkspaceLabelBinding`）；<br>`values.yaml:391-392`（`devboxHardeningActions`）；<br>`values.yaml:257-258` & `workspace-platform-roles.yaml:9-10`（`rbac.platformClient.accountsNamespace` & `$legacySA`）；<br>`rbac/workspace-{admin,edit,view}.yaml`（旧 `project-member-*` 名称与 `aggregate-to-member` 标签）；<br>`cmd/main.go:223`（`controllers` 别名）、`controllers.go:77`（`low` 别名）；<br>`pkg/instancetype/instancetype.go:199` & `capacity.go:1408,1413`（旧 `gpu-type`/`elastic-` 回退）；<br>`pkg/naming/naming.go:223-230,468-469`（`imgbuild` 迁移注解、`NamespaceAccountName`） | 按版本窗口集中清理：立即删除无外部依赖的别名/垫片（`low`、`devboxHardeningActions`、`annotationAppliedTemplateDefaults`、`type Storage`），并在升级说明标注 `legacyWorkspaceLabelBinding`/`project-member-*`/`imgbuild` 迁移开关的废弃移除版本 |
| **3. 13 处 100% 死代码（0 生产且 0 测试调用）** | `pkg/naming/naming.go:245-247`（`NetworkPolicyName`/`CiliumNetworkPolicyName`/`ResourceQuotaName`）；<br>`pkg/instancetype/instancetype.go:24`（`var GVK`）；<br>`scale_helpers.go:348-352,611`（`StripClusterQueueCacheTransform`、`ownerRefsChangedPredicate`）；<br>`internal/integration/kueue/kueue.go:545-550`（`LocalQueue`）；<br>`namespace_common.go:52-58,128-133,448,462-464,509-511`（7 个 `Namespace*` 旧 `reason*` 常量、`now()`、空存根 `managedWorkspacePayloadMatches`、死分支 `case *rbacv1.Role`）；<br>`network_shared.go:851-852,920-921,937-939`（永假重言式 + 写而不读的 `HTTPProxy`/`NoProxy` 字段）；<br>`pkg/access/grant.go:266`（无用 `_ string` 形参） | 全部立即删除 |
| **4. 18 个零生产调用的测试遗留包装器 & 残留注释** | `kueue.go:261,362,585,641`（4 个包装器）；`instancetype.go:166,406,660,870,881,987`（6 个导出函数）；`resourcepool_controller.go:701`、`node_accounting.go:327`、`scale_helpers.go:761`、`network_shared.go:87`、`access/client.go:224`、`metrics.go:272`、`dryrun.go:279`、`kube.go:129`；<br>残留 `NamespaceNetwork`/`NamespaceQuota`/`NamespaceQueue` 注释：`network_shared.go:841,858`、`quota_shared.go:37`、`hardware_catalog.go:51,73,218`、`namespace_common.go:76-79,232`、`ws/capacity.go:105`、`metrics.go:455-511` | 将对应测试直接改调主函数后全部删除包装器，清理全部残留 `Namespace*` 注释与错位 doc comment |

---

## 6. 10,000x 性能、资源消耗与支撑规模深度重构方案

### 6.1 性能提升 10,000x（PERF-01 ~ PERF-05）

#### PERF-01. 修复失效的分阶段摘要短路引擎（消灭 99.99% 稳态与跨阶段冗余协调）
- **根因**：`workspace_controller.go:584` 的 `prevState.generation == ws.Generation` 使任何 `Spec` 字段改动都令全部 5 个阶段短路失效；`markAllNeedsFull()`（`L300,998,1011,1065`）与 `byWorkspaceChild`（`L986`）动辄把所有 10k 租户全阶段打脏；每次协调还做 2 次无条件 `DeepCopy`（`L553`、`workspace_lifecycle.go:147`）、7 次 `json.Marshal`（含反复序列化静态 `cfg.DefaultQuota`/`cfg.Compute`）和每次加锁重构 `sharedWatchSets`（`L247`）。
- **重构设计**：
  1. 用 **`dirtyStages uint8` 位掩码**（`stageNamespace | stageNetwork | stageQuota | stageQueue | stageShared | stageRegistry | stageIdentity`）替换 `needsFull bool`；
  2. 移除 `prevState.generation == ws.Generation` 限制，增补 `namespaceDigest` 与 `identityDigest`，使修改 `spec.network` **仅执行 Network 阶段**（Quota/Queue/Shared/Registry/Identity 全部 `~40 ns / 0 allocs` 短路！）；
  3. 废弃 `markAllNeedsFull()`：平台配置热更新时仅唤醒协调，由各阶段指纹对比预计算好的 `cfg.NetworkHash()`/`cfg.QuotaHash()`/`cfg.ComputeHash()`/`cfg.SharedResourcesHash()` 精准决定哪些阶段重跑（改一个网络 Profile 触发 **0 次 Harbor 调用、0 次 Quota 写入**）；
  4. Watch Handler 精准置位：如 `NetworkPolicy` 漂移仅置 `stageNetwork`，`StorageClass` 增删仅置 `stageQuota`；
  5. `updateSharedSourceWatchSets` 仅在 `cfg.ConfigHash()` 变化时更新；`resolveTemplateDefaults`、`patchNamespaceLabelsAndAnnotations` 与 `canRunUsageFastPath` 之前严禁无条件 `DeepCopy`。

#### PERF-02. 清零控制器剩余 7 处无缓存 `APIReader` 穿透 + 合并 `SharedSecretCache` + 用量状态写防抖
1. **7 处 `apiReader` 全量切缓存**：
   - `network_shared.go:1026`（`deleteReferenceGrant`）、`workspace_registry.go:221,511,571,618,677,803`（受管 pull Secret）、`namespace_common.go:744,767`（`SA/default`）、`workspace_identity.go:277-330`（`Namespace`/`RoleBinding`）全部切为缓存 `r.Client`；
   - `mergedAppliedNamespace` 直接保留 Server 返回的 `curNS.UID`，消除 `workspace_registry.go:148` 新建租户的额外 `Get(Namespace)`；
   - `workspace_shared.go:290,305` 对缺失/未打标的共享源对象加 30s `singleflight` 负缓存，杜绝 1 个错配引发 10k 次穿透读；
2. **撤销独立 `SharedSecretCache`（`cmd/main.go:393-417`）**：直接合并进 `ByObject[&corev1.Secret{}]` 多命名空间选择器（`platformNamespace: shareable=true`, `AllNamespaces: tenantManagedSelector`），少维护整套 Informer 管线并自动继承 `StripManagerObjectTransform`；
3. **Queue 用量状态写防抖（`workspace_controller.go:823-835`）**：对 `statusOnly` 队列用量更新引入 `5s–15s` 合并窗口（实时精确用量仍走 Prometheus 指标秒级输出），将 1,000 Pod/s 下的 `Workspace/status` etcd 写风暴压降 **10x–50x**。

#### PERF-03. Harbor 异步隔离、熔断限流与 O(1) 化（消灭主工作池饿死与 100 页全表扫描）
1. **彻底解耦工作池**：将 Harbor 阶段独立为 `WorkspaceRegistryReconciler`（独立工作队列、`MaxConcurrentReconciles=4`），Harbor 宕机或慢查询 **0 阻塞** Network/Quota/Queue/Identity；
2. **稳定性三件套**：为 `harbor.Client` 增加单次协调 `15s` 总 Deadline、按 `1/shardCount` 缩放的令牌桶限流（如集群总上限 `40 QPS`）、半开熔断器（连续 5xx/超时后快速失败并带抖动 `RequeueAfter: 30s`），以及基于 `fnv32a(ws.Name)` 的**确定性 Robot 轮换抖动**消除万租户同秒轮换惊群；
3. **O(1) 化与零冗余写**：
   - `EnsureProject` 将 `metadata.auto_scan` 与 `metadata.retention_id` 直接透传给 `SyncProjectPolicies`（消除重复 `GET /projects/{name}`）；
   - `syncAutoScan`/`syncTagRetention` 改为读后对比 diff（稳态 **0 次 `PUT`**）；
   - 将受管 `robotID` 落盘至 `Workspace.Status.Registry`，轮换/吊销直连 `DELETE /api/v2.0/robots/{id}`（**1 次 O(1) 请求替代 100 页 PostgreSQL `ILIKE` 扫描**），兜底查询改用精确匹配 `q=name=<exact>`；
   - 记录 `policySpecHash`，重启或无变更时完全跳过 Harbor HTTP 探测（仅按 24h 带抖动低频对账）。

#### PERF-04. 构建零 DeepCopy `ClusterTopologyIndex` 与 64 分片 `NodeAccountingStore`
- **根因**：`ResourcePoolReconciler`（`podWatchHandler` Informer 线程同步 `Get(Node)+List(Pools)+json.Unmarshal`、`Reconcile` $O(P\times N)$ 全量 `List(NodeList)` + 百万次 `json.Unmarshal`）、`CohortProjectionReconciler`（每 250ms 对 10k–100k WS 全量 DeepCopy + `BuildWorkspaceQueues` 130 MB 分配）、`NodeHardwareProbeReconciler`（事件线程全量 `List(NodeList)`）和 `capacity.go`（双次 $O(P\times N)$ 扫节点 + 循环内分配 `effectiveHealthCheck`）构成严重 CPU/GC 瓶颈；且 `workspaceReservationPredicate` 含 `GenerationChangedPredicate`，改 `spec.network` 也会唤醒全部 ResourcePool 与 Cohort！
- **架构重构**：
  1. **事件驱动不可变内存索引 `ClusterTopologyIndex`**（仅驻留于 `global` 控制面）：
     - 节点变更时增量解析一次（含预解析 `managedPoolTaints`、GPU/RDMA/健康状态与匹配池集合）存入不可变 `*ImmutableNodeView`；
     - 预编译每个 `ResourcePool` 的 `labels.Selector` 并维护反向索引 `nodeToPools` / `poolToNodes`；
     - 维护紧凑 `wsComputeSummary`（仅存 `cohort`、`reserved` map、`onDemand/spot/sharedElastic` 标志与活跃状态）及 `reservedCountByFamily` 引用计数；
     - 效果：`podWatchHandler` 退化为 **O(1) 零分配查表（`~50 ns`）**；`ResourcePoolReconciler` 仅遍历本池节点（$O(N_{\text{pool}})$，零 `List(NodeList)`、零重复 `json.Unmarshal`）；`familyHasGuaranteedGPUs` 变为 **O(1) 整数判断**；`CohortProjection` 直接从内存不可变快照计算容量，并将 `reconcileSharedElasticClusterQueues` 替换为 O(1) 标志汇总（消除 `6.55 ms / 13.12 MB` → `< 50 µs / 0 B`）！
  2. **精准谓词**：修正 `workspaceReservationPredicate` 仅对比 `Spec.Compute`、`Spec.ResourcePools`、`Spec.Suspend*`、`TemplateRef` 与不活跃状态，修改 `Network`/`Quota`/`Registry` 触发 **0 次 Pool/Cohort 协调**；
  3. **64 分片 `NodeAccountingStore`**：按 `fnv32a(nodeName) & 63` 分桶锁，消除 100k–500k Pod 更新与 Pool 快照间的全局锁争用；Pod `OnUpdate` 仅在 `NodeName`/`Phase`/请求量/4 计费标签变化时入锁；
  4. **优化 `capacity.go`**：将 `effectiveHealthCheck(nil, rpCfg)` 提到节点循环外，复用 `indexPools` 已解析的 `poolFamily` 消除双次 $O(P\times N)$ 扫描。

#### PERF-05. 根治 Webhook `MetadataReader` 路由灾难与全热路径零 RTT / 零分配优化
1. **彻底修复 `MetadataReader` Secret 缓存灾难与就绪门禁**：
   - `BuildWebhookCacheOptions` 显式开启 **`ReaderFailOnMissingInformer: true`**，严禁在实时准入热路径上懒创建全集群无过滤 `Secret`/`ReplicaSet`/`StatefulSet` Informer；
   - `/readyz` 注册真实 `mgr.GetCache().WaitForCacheSync` 探针，滚动发布零超时；
   - `BuildWebhookCacheOptions` 显式配置并预热：`Namespace`、`Workspace`、`WorkspaceTemplate`、`InstanceType`、`PriorityClass`、`StorageClass`、`platformNamespace ConfigMap`、`managed ResourceQuota`（补齐 `QuotaCacheEnabled=true`）以及仅限租户命名空间的轻量 `PVC` 元数据缓存；
2. **清零全部 6 类 Webhook `apiReader` 穿透与惊群**：
   - 修正 `security_guards.go:1020-1059`：直接读本地缓存 PVC 并以 `(ns, name, pvc.UID, rulesKey)` 缓存结果（同时彻底消除 Pending PVC 100% 穿透与 SEC-05 毒缓存）；
   - 修正 `workload_webhook.go:993-1028`：`rsCache` 同时缓存 `trusted=false` 负结果（按 `(ns, deployName, deployUID)` 缓存 5m），消除 100% 租户 RS 穿透；
   - 对租户 `Secret` / `envFrom.configMapRef` 引入有界 LRU 摘要缓存（只存 `{managedBy, hasForbiddenKey bool}`，**0 字节业务明文**，30s 正缓存 / 5s 负缓存）+ **`singleflight.Group`**；
   - `rdmaCache` / `ownerCache` 全部包裹 `singleflight.Group`（千 Pod LWS/JobSet 并发洪峰从 1,000 次并发 GET 合并为 **1 次**），`rdmaOwnerCacheTTL` 提至 `15s`；
   - 缓存 `defaultStorageClass` 与 `rdmaInstanceTypes` 原子快照，消除每次回退 `List` DeepCopy；
3. **无锁并发缓存与热路径零分配**：
   - `caches.go` 将 `defaultWebhookCacheMaxEntries` 提升至 `65536`（可配置），`sync.Mutex` 换为 **`sync.RWMutex` + 原子访问位懒晋升（SIEVE/Clock）**，消除热键写锁串行；
   - 新增事件驱动无锁 **`namespaceAdmissionIndex`**（`nsName -> *immutableNamespaceAdmission`），单 Pod 准入零 `Namespace`/`Workspace` DeepCopy；
   - `PodMutator` 改为写时拷贝（COW）局部快照、`WorkloadMutator` 单次解析 `env.Spec`、`WorkspaceMutator` 改发直接 `jsonpatch.Operation`（替代全量 `json.Marshal` + diff）；`platform.Parse` 预排序 `voidEnvKeys`。

---

### 6.2 资源消耗降低 10,000x（RES-01 ~ RES-03）

#### RES-01. 彻底实现全量 1/S 内存分片与 Pod/Namespace 缓存极限裁剪
- **现状破口**：非 0 分片漏过滤 `ConfigMap`、`Secret`、`Namespace`、`default SA`、`Node` 5 类高频对象；Shard 0 更是 100% 缓存全集群所有对象；`StripPodCacheTransform` 全量保留业务 Annotations/Labels。
- **彻底瘦身方案**：
  1. **补齐分片服务端过滤**：在 `BuildManagerCacheOptions` 中将 `ConfigMap`（`controllers.go:167`）、`Secret`（`L209`）切为 `tenantManagedSelector`；为 `Namespace` 增设 `StripNamespaceCacheTransform()`（只留 `Name`/`UID`/`DeletionTimestamp`/`Labels`/`Finalizers`/`Phase` 及 `workspace.scclabs.dev/*` 注解）并在分片上按 `LabelShard=<id>` 过滤；
  2. **消灭 `(S-1) × 10k` Node Watch 扇出**：`global` 控制面将算好的紧凑 `ClusterHardwareCatalog`（`< 20 KB`）写入 `platformNamespace` 内的 `ConfigMap/workspace-hardware-catalog`，全部 `workspace-shard` 分片仅 Watch 该单 ConfigMap 即可 O(1) 热更新目录，**彻底拔掉所有租户分片的 `Node` Informer**（同时根治非 0 分片 `CatalogHash` 与 Shard 0 漂移 Bug）；
  3. **极限精简 `StripPodCacheTransform`（`scale_helpers.go:172`）**：`Annotations` 直接置 `nil`，`Labels` 仅保留 4 个计费键，单 Pod 内存再降 **3–10×**（500k Pod 节省 **500 MiB–1.5 GiB**）；
  4. **按需削减 `ResourcePool.status.nodeSlots` etcd 写入**：默认 `PodStatusDebounce` 调优至 `5s`（可配置），超大规模提供 `resourcePool.omitNodeSlotsInStatus: true` 开关（仅保留紧凑 `freeGPUBuckets` 分桶统计，单 Pool Status 从 ~40 KB 降至 **< 2 KB**，etcd 写入降 **20×**）。

#### RES-02. 控制面职责三分（彻底消除 Shard 0 OOM 悬崖与无效 Lease 写入）
- 将控制面拆分为 **3 个独立可缩放角色**，各自享有独立内存配额与高可用策略：
  1. **`workspace-global`（`--mode=global`，Deployment 2 副本 + `--leader-elect`）**：唯一运行集群级控制器（`ResourcePool`、`CohortProjection`、`NodeHardwareProbe`、`WorkloadAccounting`、`ShardRebalancer`），独立配置大内存（如 `2Gi`），缓存仅含 `Node`/`Pod`(极简)/`ResourcePool`/`InstanceType`/`Workload`(极简)/`Workspace`(计算摘要裁剪)/`Cohort`/`Flavor`/`Topology`；
  2. **`workspace-shard`（`--mode=workspace-shard`，Parallel StatefulSet `1..64` 副本，**关闭无意义的单副本 `--leader-elect`** 消除 64 分片每秒 32 次 Lease 写，通过 `POD_INDEX` 自动绑定 `--shard-id`）**：100% 同构，**包括 Shard 0 在内的所有分片均严格只缓存 `1/S` 租户对象**，每分片仅需 `128–256 MiB` 即可轻松管理 1,000+ 租户；
  3. **`workspace-webhook`（`--mode=webhook`，无状态 Deployment + HPA `2..32` 副本 + 专属只读 SA）**：独立吸收准入突发洪峰。
  *(注：小规模默认安装仍保持单 Deployment `--mode=all` 零学习成本开箱即用，大规模一键开启 `topology.splitControlPlane=true`。)*

#### RES-03. Prometheus 指标零泄漏、O(1) 清理与 100k 规模低基数模式
1. **根治 Shard 0 指标永久泄漏**：`workspace-global` 监听 `Workspace` Delete 事件直接调用 `DeleteComputeGPUSeconds`；
2. **O(M) → O(1) 删除**：`DeleteComputeGPUSeconds`（`metrics.go:344`）改用已维护的 `gpuSecKeys` 逐项 `DeleteLabelValues`（消除 50,000,000 次全表扫描）；`DeleteExpired`（`L365`）改为 2 次固定 `DeleteLabelValues`；
3. **无锁快速返回**：`ObserveWorkspace`/`ObserveNamespaceQueue` 先原子读 `compactCardinality.Load()` 再决定是否加锁；
4. **新增 `summary` 聚合基数模式（面向 50k–100k 租户）**：保留集群级 `workspace_count{phase}`、`workspace_expired_total{stage}` 与异常租户（`ready==0` / `expired==1`）精确点名，常态健康 100k 租户活跃时间序列压降至 **< 5,000 条**（较 `full` 模式 750k–7.5M 条压缩 **`150x–1,500x`**）。

---

### 6.3 支撑规模提升 10,000x：三分单集群（50k）+ 无中心 Cell 自治联邦（1,000,000+）

```mermaid
flowchart LR
    subgraph Fed["无中心多 Cell 自治联邦 (100 ~ 200+ Cells · 1,000,000+ Workspaces)"]
        Router["无状态租户路由 / GitOps 分发层<br/>(零跨集群共享数据库 · 零中心全局锁)"]
    end

    subgraph Cell["单个自治 K8s Cell (10,000 ~ 50,000 Workspaces / 10,000 Nodes / 500,000 Pods)"]
        WH["workspace-webhook Deployment<br/>(--mode=webhook · 只读 SA · HPA 2~32)<br/>50,000+ Pod/s · <5µs 纯内存准入"]
        GL["workspace-global Deployment<br/>(--mode=global · 2 副本 HA LeaderElect)<br/>ClusterTopologyIndex + 64分片 Accounting<br/>发布 <20KB HardwareCatalog CM"]
        SH["workspace-shard StatefulSet<br/>(--mode=workspace-shard · 1~64 同构分片)<br/>每片严格 1/S 缓存 · 0 Node Watch · 无 Lease 抖动"]
        REG["workspace-registry (可选异步工作池)<br/>限流 + 熔断 + 抖动轮换 · 0 阻塞核心协调"]
        GL -.->|"<20KB Catalog CM"| SH
    end

    Router --> Cell
```

### 6.4 优化前后量化对比总表（以 `5ef5696` 实测值为基线）

| 核心性能 / 资源 / 规模指标 | `5ef5696` 实测现状 | 优化后目标值 | 改善倍数 |
| :--- | ---: | ---: | ---: |
| **千 Pod 并发（含 Secret/Pending PVC/RDMA）准入 P99 延迟** | `5,000–20,000 ms`（`MetadataReader`/PVC/RS 穿透 + 锁竞争） | **`< 0.5 ms`**（本地核心 `< 5 µs`，`singleflight` 合并） | **`> 10,000x – 40,000x`** |
| **峰值 Pod 准入吞吐量** | `~50–200 Pod/s`（受穿透 RTT 与单分片互斥锁制约） | **`50,000+ Pod/s`**（独立 Webhook HPA + 无锁读缓存） | **`> 250x – 1,000x`** |
| **单 Workspace 稳态/单字段改动非目标阶段协调耗时** | `70.6 µs` + 无缓存 RTT（`2–5 ms`）/ Harbor（`200–5,000 ms`） | **`~40 ns`、`0 B`、`0 allocs`**（`dirtyStages` + 摘要短路） | **`> 14,000x – 50,000x`** |
| **`ResourcePool` Pod 事件处理 & 10k 节点协调开销** | Informer 线程同步 `Get+List(P)+Unmarshal`；$O(P\times N)$ DeepCopy | **O(1) 内存查找 `~50 ns`**；$O(N_{\text{pool}})$ 零 DeepCopy | **`> 10,000x`** |
| **`CohortProjection` 10k–100k 租户共享队列推导** | `6.55 ms / 13.12 MB`（10k）；`65 ms / 130 MB`（100k） | **`< 50 µs / 0 B`**（增量索引与引用计数） | **`> 130x – 1,300x`** |
| **Harbor 409 Robot 查找与稳态策略同步开销** | 最多 `100` 页全表 `ILIKE` 扫描 + 每次 3 GET + 2 无条件 PUT | **`1` 次 O(1) ID 删除 + 稳态 `0` HTTP 请求** | **`> 100x – ∞`** |
| **64 分片下 Shard 0 内存占用（50k WS / 10k Nodes / 200k Pods）** | `~1.5–2.5 GiB`（`512Mi` 必 OOM） | **`workspace-shard-0` `< 150 MiB`**（全同构 1/S + 0 Node Watch） | **单分片租户边际降 `> 1,000x`** |
| **50k–100k 租户活跃 Prometheus 时间序列数** | `~200k–750k` 条 + Shard 0 永久泄漏 98.4% 已删序列 | **`< 5,000` 条（`summary`）/ `< 25,000`（`compact`）且 0 泄漏** | **`> 30x – 150x`（高基数降 `10^3x`）** |
| **可靠支撑活跃 Workspace 规模** | 单实例 `~100–500`（受 Harbor 阻塞 & Shard 0 内存限制） | **单集群 `10,000–50,000`；多 Cell 联邦 `1,000,000+`** | **单集群 `100x`；体系 `10,000x`** |

---

## 7. 实现、接口、Helm Chart、CLI 与文档强一致性方案

### 7.1 `5ef5696` 全仓一致性漂移一次性拉齐表

| # | 漂移领域 | 精确位置 | 当前矛盾 / 缺失事实 | 统一对齐动作 |
| :---: | :--- | :--- | :--- | :--- |
| 1 | **配置键错误（会导致 `ParseStrict` 失败）** | `docs/deployment.md:240` vs `pkg/platform/config.go:277` | 文档写 `network.globalEgressAllowNamespaces: []`，实际代码为 `network.globalIngressAllowNamespaces`，复制示例直接触发 `workspace_platform_config_valid=0`！ | 立即修正文档键名，并接入自动化 JSON 键对比门禁 |
| 2 | **Harbor 集成全链路文档/Sample/CLI/指标空白** | `README.md`、`docs/{architecture,crd,deployment,operations,development}.md`、`config/samples/`、`internal/cli/ws/`、`pkg/metrics/` | `5ef5696` 新增的 `spec.registry`、`status.registry`、`ConditionRegistry (RegistryReady)`、11 个 `--harbor-*` 参数、`registry.*` Helm Values 在全部 7 篇文档、2 份 Sample、3 个 CLI 命令与 Prometheus 指标中完全空白，`docs/deployment.md:297` 仍声称镜像仓完全归 `imgbuild` | 随 Harbor 解耦方案同步补齐（或剥离后在独立扩展文档完整记录）所有 CRD 字段、Condition、Helm Values、Metrics/Alerts、Samples 与 `kubectl ws` 展示 |
| 3 | **`--harbor-allow-insecure-http` 契约矛盾** | `cmd/main.go:171` vs `values.yaml:504-535` & `hack/verify-consistency.sh:199` | `cmd/main.go` 定义了该 flag，Helm 未暴露，一致性脚本却把 `harbor.allowInsecureHTTP` 列为禁止遗留词 | 移除生产二进制的 `--harbor-allow-insecure-http`（单测内部用 `NewClientWithOptions` 注入） |
| 4 | **`config/rbac/role.yaml` 缺失 Webhook 权限** | `config/rbac/role.yaml:1-205` vs `charts/workspace/templates/rbac/manager-role.yaml:75-256,365` | 生成的 `role.yaml` 缺 `persistentvolumeclaims`、`apps/*`、`batch/jobs`、全部第三方 AI CRD 读权限及 `priorityclasses` `patch`，且 `clusterroles: bind` 缺 `resourceNames` | 补全 `internal/webhook/` 与 `workspace_controller.go` 的 `+kubebuilder:rbac` markers 后跑 `make manifests` 重新生成 |
| 5 | **`QueuesProjected` Condition 状态写反** | `docs/deployment.md:8`、`docs/operations.md:135` vs `workspace_queue.go:94,143` | 文档写 `QueuesProjected=False (KueueNotInstalled/Disabled)`，代码实际置 `ConditionTrue` | 统一对齐文档与代码语义 |
| 6 | **`reservedSecretNames` 与 `imagePullSecrets` 描述矛盾** | `docs/deployment.md:131`、`docs/security.md:85`、`docs/operations.md:131` vs `values.yaml:443-444`、`tenant-policy.yaml:300`、`security_guards.go:420` | 文档声称 `reservedSecretNames` 阻断 `imagePullSecrets`，代码刻意放行 `imagePullSecrets` 以支持拉取密钥 | 精确区分并文档化：`volumes`/`projected`/`env`/`envFrom` 禁止引用，而受控拉取密钥允许通过 `imagePullSecrets` 使用 |
| 7 | **平台配置漏文档字段** | `docs/deployment.md:183-287` vs `pkg/platform/config.go` | 漏写 `security.{reservedSecretPrefixes,exemptNamespaceSuffixes}`、`gpu.vendorRules`、`instanceTypes.rdma.{allowedAnnotationPrefixes,forbiddenAnnotationKeys}`、`integrations.*` | 逐项补齐并由自动门禁长期锁定 |
| 8 | **独立 Webhook 分片/指标配置缺失** | `charts/workspace/templates/webhook/deployment.yaml`、`docs/deployment.md:31-36` | 文档推荐的分片 + 独立 Webhook 拓扑缺少 `--shard-count`、`--webhook-kube-api-qps/burst`、Metrics Service 与 NetworkPolicy | 修复 Chart 模板并新增组合矩阵渲染单测 |
| 9 | **`MXJob` 半成品残留 & `NOTES.txt` 虚假零耦合宣称** | `internal/webhook/{pod_webhook,workload_adapters}.go`、`charts/workspace/templates/NOTES.txt:17` | Go 中仍处理 `MXJob` 但 Chart 已全删；默认渲染仍含兄弟/第三方耦合项 | 移除 `MXJob`；完成 §4 彻底解耦后实至名归 |

### 7.2 升级 `hack/verify-consistency.sh` 为 14 项 CI 强阻断门禁

在现有 8 项检查基础上新增 **6 项深度一致性门禁**（共计 14 项）：

1–8. 保留现有 8 项（CRD 镜像、Chart/CLI 版本、Prometheus 指标三方对齐、禁止遗留词、禁 `sort`、CLI/`pkg/access` 零 `controller-runtime`、4 份 Samples、默认渲染零耦合）；
9. **【新增】Go 源码与 `pkg/` 边界门禁**：全仓 `*.go` 扫描禁止遗留 CRD 术语；强制校验 **`pkg/...` 任何公开包严禁 import `internal/...`**（杜绝 `pkg/capacity` 问题重演）；
10. **【新增】Manager Flags ⇄ Chart Templates ⇄ `docs/deployment.md` 双向一致**：提取 `cmd/main.go` 全部 `flag.*` 校验 `manager.yaml`、`webhook/deployment.yaml`、`global.yaml` 与文档零漂移、零非法参数；
11. **【新增】`workspace-platform` ConfigMap Schema ⇄ `docs/deployment.md` 100% 键对齐**：反射/AST 提取 `platform.Config` 全部 JSON/YAML 键，双向核对文档无错误键（直接捕获 `globalEgressAllowNamespaces` 这类致命拼写错！）且无漏写字段；
12. **【新增】CRD Spec/Status/Condition ⇄ `docs/crd.md` 覆盖门禁**：从 `api/v1alpha1/*_types.go` 提取全部顶层字段与 `Condition*` 常量，确保 `docs/crd.md` 与 `config/samples/` 100% 同步；
13. **【新增】RBAC 双源对齐门禁**：对比 `config/rbac/role.yaml` 与 Helm 全量模式 `manager-role.yaml` 的资源/动词/resourceNames 集合，同时断言默认模式与 `mode=webhook` 模式下**零集群级 `secrets` 写权限**；
14. **【新增】极端部署矩阵 Helm 闭合校验**：自动渲染 14 种组合（默认零耦合、无 Kueue、`topology.splitControlPlane=true`（`global` + 4 分片 `StatefulSet` + 独立 `webhook` + HPA + Metrics + NetworkPolicy）、`registry.enabled=true`、`gatewayAPI` 缺域名必 `fail`、分片 + 非独立 Webhook 必 `fail` 等），验证所有 Service/Port/Secret/ServiceAccount/NetworkPolicy 引用 100% 闭合，且 `make manifests generate` 后 `git diff --exit-code` 洁净。

---

## 8. 零 Bug 质量保障工程体系与 CI 门禁补齐

> **关键发现**：当前仓库 `.github/workflows/` 仅有 `release.yml`，**缺失 PR 级 `ci.yml`**，且 `release.yml` 在发布容器镜像前既不运行 `go test -race` 也不运行 `golangci-lint`！

### 8.1 新增 `.github/workflows/ci.yml` 与加固 `release.yml`
- **`ci.yml`（PR & `main` 必过门禁）**：并行执行 `lint + verify-consistency + helm-lint`、`go test -race`（全量含 envtest 与 `test/chart`）、`fuzz-smoke`（每个 Fuzz 目标 15s）与 `bench-sanity`；
- **加固 `release.yml`**：新增前置 `verify` job（跑完 `lint` + `go test -race` + `verify-consistency` + `helm-lint` + `test/chart`），`image`/`chart`/`cli` 全部 `needs: verify`，杜绝带 Bug 镜像提前发布。

### 8.2 六层零缺陷防线

| 防线层级 | 工具与测试矩阵 | 强制准出红线 |
| :--- | :--- | :--- |
| **L1 静态与一致性门禁** | `make manifests generate fmt vet lint helm-lint verify-consistency` | `golangci-lint`（`logcheck`、`depguard` 禁 `sort`、`errcheck`、`staticcheck`、`gosec`）**0 warning**；14 项一致性门禁全绿 |
| **L2 并发竞态与边界单测** | `go test -race -count=1 ./...` | 100% 开启 `-race`；覆盖 Harbor 409/瞬断/轮换并发、SA 多 Secret 并发 Patch、`borrowLimitByFamily` 大小写、`cfg==nil`、`dedupRing` >10k/h 并发、`Metrics` 并发增删 |
| **L3 生产同构 Cache / Sharding / Resharding envtest** | 在 envtest 挂载生产同款 `BuildManagerCacheOptions`、`BuildWebhookCacheOptions`（含 `ReaderFailOnMissingInformer: true`）、全部 Cache Transform 与多实例分片 | 回归验证：`2→4` 重分片零孤儿、分片 `ConfigMap`/`Secret`/`Namespace` 精确 1/S 隔离、`global` Catalog CM 同步、Webhook 零缓存缺失 Panic |
| **L4 原生 CEL VAP & Webhook 攻防测试矩阵** | 使用 `k8s.io/apiserver/pkg/admission/plugin/policy/validating` 原生引擎评估全部渲染后 VAP | **SEC-01 ~ SEC-17 每项漏洞 100% 绑定攻防复现用例**（Finalizer+DELETE+UPDATE 绕过、伪造 `robot-prev-id`、Tier 1 关 `enforceSecurityPolicy`、`*-build` Workspace、5s PVC 负缓存投毒、伪造 `template-applied`、`XGBoostJob` Spot 提权、`DenyAll` 监控/网关探测、`OIDC` Tier 1 绕过等） |
| **L5 Fuzz 模糊测试 + 零写/零 RTT 属性测试** | 1) Go Native Fuzzing：`FuzzJSONPatch`、`FuzzPlatformConfigParse`、`FuzzTemplateMerge`、`FuzzCSIMaskMountOrder`、`FuzzHarborRobotNaming`、`FuzzBorrowLimitLookup`；<br>2) Counting Client 拦截器验证二次稳态 `Reconcile` 与 Webhook 准入 | 1) 各 Fuzz 目标 ≥ $10^6$ 次变异 **0 panic**；<br>2) 二次稳态 `Reconcile` APIServer 写请求 **`== 0`**、无缓存 `apiReader` 读请求 **`== 0`**；常规 Pod 准入无缓存 `apiReader` 读请求 **`== 0`** |
| **L6 10,000x 基准门禁与 `bz1-dev1` 集群 E2E** | 1) `benchstat` 对比（10k Nodes / 50k Workspaces / 200k Pods / 50k Workloads 模拟基准）；<br>2) 在开发集群 **`bz1-dev1`** 跑通全套 `make test-e2e`（含默认单实例、分片 + 独立 Webhook、Harbor 集成与升级回滚） | 阶段短路 `< 100 ns/op & 0 allocs`；Webhook 核心 `< 10 µs/op`；50k Workload 缓存 `< 25 MiB`；`bz1-dev1` E2E 100% 绿灯 |

---

## 9. 分阶段实施路线图（Wave 0 – Wave 5）与量化验收总表

```mermaid
flowchart LR
    W0["Wave 0<br/>安全漏洞清零<br/>SEC-01 ~ SEC-17"]
    W1["Wave 1<br/>高危缺陷与竞态清零<br/>BUG-01 ~ BUG-20"]
    W2["Wave 2<br/>极致外部解耦<br/>Harbor/兄弟/CNI/pkg收敛"]
    W3["Wave 3<br/>架构简化 & 历史大清理<br/>净减 ≥2,000~5,500 LOC"]
    W4["Wave 4<br/>10,000x 性能/资源/规模<br/>三分拓扑 + 零RTT + 增量索引"]
    W5["Wave 5<br/>文档/Chart/CLI 全对齐<br/>14项门禁 + ci.yml + E2E"]

    W0 --> W1 --> W2 --> W3 --> W4 --> W5
```

| 波次 | 核心交付内容 | 量化准出标准（Exit Criteria） |
| :--- | :--- | :--- |
| **Wave 0：安全与权限漏洞清零** | 修复 **SEC-01 ~ SEC-17** 全部漏洞：移除 10 个 VAP + 3 个 Webhook 的盲目 `not-deleting` 豁免改为仅 Finalizer 无变更豁免；Harbor Robot ID 上移 `Status` + 删除前 `GET` 归属核验 + 409 重读防劫持；`adopt-scope-policy` 锁死 `enforceSecurityPolicy`/`allowAdopt`/`template-applied` 且主体范围反转覆盖 OIDC/CI；`exemptNamespaceSuffixes` 透传 ConfigMap；废除 CSI 掩码无 UID `boundKey` + 静态 PV Fail-Closed；独立 Webhook 专属只读 SA；补齐 `XGBoostJob` 拼写/第三方负载/DevBox/S1/AMD+昇腾 VAP；修复 `DenyAll` 出站与原生 NetPol `Allowlist` 私网扣除；补齐 `config/rbac/role.yaml` `resourceNames` 与独立 NS 过期巡检 | 17 项攻防用例 + 原生 CEL 评估 100% 通过；独立 Webhook SA 零写权限；默认模式零集群级 Secret 写权限 |
| **Wave 1：程序 Bug 与并发竞态清零** | 修复 **BUG-01 ~ BUG-20**：Harbor 新建打标失败落盘 `ProjectID`、轮换时序重排、`storageQuota` CEL、`tagRetention` 删除与精确匹配；`ShardRebalancer` 解决重分片孤儿；Helm 强制分片 Webhook 独立化并补齐 `--shard-count`/Metrics/NetworkPolicy；`SA/default` 合并单次原子重试 Patch；`WorkloadAccounting` 1 分钟分桶 + `global` 回收指标；`mergeRegistry` 三态修复；`borrowLimitByFamily` 归一化；修复 `cfg==nil` Panic、共享阶段短路、Pod 防抖、`Cohort` `ClusterQueue` Watch、`CronJob` `jobTemplate.metadata` 与 7 项 CLI Bug | `go test -race ./...` 100% 绿灯；6 个 Fuzz 目标各 $10^6$ 次 0 panic；`kubectl ws` 全部子命令单测通过 |
| **Wave 2：极致外部解耦** | 抽离 Harbor 为独立异步 `WorkspaceRegistryReconciler`（去 `imgbuild-registry-pull` 默认硬编码、核心零 Secret 写权限）；清零 `build-for`/`devbox-commit-`/`workspace-jfs-mask`/`gateway.scclabs.dev/*`/Spiderpool CRD CEL 硬编码；Cilium/Multus RBAC 按需授权；移除 `MXJob` 并表驱动收敛第三方 AI 负载适配器；将 `pkg/{capacity,harbor,metrics,template,resourcepool}` 迁入 `internal/` | 默认 `helm template` 与核心 Go 源码 **0 兄弟项目与第三方字面量**；`pkg/...` **0 导入 `internal/...`**；`kubectl-ws`/`pkg/access` **0 `controller-runtime`** |
| **Wave 3：设计简化与历史旧设计清理** | 拆解 `WorkspaceReconciler`/`pod_webhook`/`workload_webhook`/`security_guards`/`config`/`doctor`/`_helpers.tpl`；落地 §5.2 全部 15 项重复合并与 7 组重叠配置收口（单源 `PriorityClass`、合并 `NamespaceSync`、`integration-roles` 循环渲染、统一 `queue-managed`、CLI 100% 委托 `pkg/access`）；删除 §5.3 全部废弃字段/垫片/13 处死代码/18 处测试遗留包装器与陈旧 `Namespace*` 注释 | 核心净减冗余代码 **≥ 2,000 LOC**（含集成抽离 **≥ 5,500 LOC**）；`golangci-lint` 0 issues；全仓无残留死代码与旧术语 |
| **Wave 4：10,000x 性能、资源与规模落地** | 落地 **PERF-01~05**（`dirtyStages` 位掩码与真短路、清零控制器 7 处 `apiReader` + 合并 `SharedSecretCache` + Status 写防抖、Harbor 限流熔断抖动 O(1)、`ClusterTopologyIndex` 零 DeepCopy + 64 分片 `NodeAccountingStore`、Webhook `ReaderFailOnMissingInformer` + `/readyz` 同步门禁 + `singleflight` + `RWMutex`/SIEVE 缓存 + 零分配 `namespaceAdmissionIndex`）；落地 **RES-01~03**（`global` + 同构 `workspace-shard` + `webhook` 三分拓扑、全量 1/S 过滤、`workspace-hardware-catalog` CM 消除 Node Watch、极简 Pod Transform、`summary` 低基数与 O(1) 指标回收） | 稳态短路 `< 100 ns/op & 0 allocs`；二次 Reconcile 0 写 0 `apiReader` 读；Webhook 本地 `< 10 µs`；同构分片内存 `< 200 MiB`；单集群仿真验证 **50k Workspaces / 10k Nodes** 稳定收敛 |
| **Wave 5：强一致性文档、CI 与 E2E 闭环** | 修正 `docs/deployment.md:240` 错键等全部 §7.1 一致性漂移，补齐所有文档/Samples/CLI；升级 `hack/verify-consistency.sh` 至 **14 项强阻断门禁**；新增 `.github/workflows/ci.yml` 并加固 `release.yml`；在 **`bz1-dev1`** 集群完成端到端升级/全场景/回滚验收 | 14 项一致性门禁全绿；`ci.yml` 绿灯；`bz1-dev1` `make test-e2e`（含单实例、三分分片、安全攻防与回滚）100% 通过 |

---

## 10. 平滑升级、兼容性与风险回滚策略

1. **CRD `v1alpha1` 存储向后兼容**：
   - `Workspace`、`WorkspaceTemplate`、`ResourcePool`、`InstanceType` 均保持 `v1alpha1` 存储版本；`trashRetention` 与 `TemplateSyncPolicy` 在 `v1alpha1` 周期保留 Schema 反序列化兼容（停止在示例与文档中使用），避免存量 GitOps 清单 `kubectl apply` 失败。
   - `spec.registry.enabled` 转为 `*bool` 在 JSON 序列化层与 `bool` 100% 线缆兼容（`true`/`false`/省略均无缝解析）。
2. **`not-deleting` 安全修复零误伤过渡**：
   - 仅放行 Finalizer-only（`spec`/`data`/`labels`/`annotations` 未变）的终止期 `UPDATE`，保证 Kubernetes GC、Helm Uninstall、ArgoCD/Flux 清理 Finalizer **100% 不受影响**，仅精准阻断恶意在终止期篡改负载/路由/配置的行为。
3. **默认单实例 → 三分控制面平滑演进与回滚**：
   - 默认 Helm 参数 `topology.splitControlPlane=false`、`manager.sharding.enabled=false` 保持单 `Deployment`（`--mode=all`），存量集群 `helm upgrade` 零中断；
   - 扩容分片或修改 `--shard-count`（如 `1 → 4 → 16`）时，由 `ShardRebalancer` 自动重标存量 Workspace 及子资源，消除孤儿与人工介入；若需回滚，直接切回 `sharding.enabled=false` 即可秒级恢复单主模式（所有 `shard` 标签透明无害）。
4. **Harbor 与内部生态平滑衔接**：
   - 使用旧版 `"imgbuild-registry-pull"` 的存量集群可通过 Helm 显式保持 `registry.pullSecretName=imgbuild-registry-pull` 与 `--harbor-adopt-legacy-secret=true` 无感过渡；
   - 内部全栈 SCCLabs 集群继续通过 `-f charts/workspace/presets/scclabs-ecosystem-values.yaml` 一键叠加全部兄弟集成、保护前缀、`exemptNamespaceLabelKeys: ["workspace.scclabs.dev/build-for"]` 与 `exemptNamespaceSuffixes: ["-build"]`，并由 `kubectl ws doctor` 自动检测并提示缺失项。
5. **独立 Webhook 安全灰度与指标无损切换**：
   - 新增独立只读 Webhook ServiceAccount 后，在 `workspace-platform` 与所有 VAP `trustedServiceAccountPrefixes` 中自动纳入 Webhook SA（如需要）；
   - 开启 `webhook.deployment.dedicated=true` 时同步渲染独立 Webhook Metrics Service 与 `ServiceMonitor`，确保升级瞬间 `workspace_webhook_admissions_total` 与 `WorkspaceWebhookDenialSpike` 监控不断流。
