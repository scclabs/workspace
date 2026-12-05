# 最新 DevBox 架构下 Workspace 安全权限与 PSA 落地方案

> **状态**：已完成。workspace 0.20.1 + devbox 0.8.0 已在 bz1-dev1 落地，租户命名空间 `enforce/audit/warn: baseline` 全量生效：存量 DevBox Pod 已重建为无 `SYS_ADMIN`/`MKNOD`、`RuntimeDefault`、带 `overlay.nri.*` 注解的规格；DevBoxCommit 构建 Pod 在 baseline 下正常准入（`DAC_OVERRIDE`）；AC-2～AC-6 全部通过。跨仓两项（`DAC_READ_SEARCH → DAC_OVERRIDE`、凭据 Secret 抢注归属校验）已随 devbox v0.8.0 发布（`scclabs/devbox#83`）。
> **背景**：`scclabs/devbox` #82 将持久化根盘 OverlayFS 组装下沉到宿主机 `scclabs/overlay-nri`，DevBox 主容器不再需要 `CAP_SYS_ADMIN`/`CAP_MKNOD`/`Unconfined` Seccomp，全部运行于 `RuntimeDefault`。
> **前提**：租户命名空间 PSA **统一以 `baseline` 为基线**（`enforce/audit/warn` 均为 `baseline`），不再保留 `privileged` 回退路径。
> **目标**：在 baseline 前提下，封堵 `overlay.nri.scclabs.dev/*` 宿主机钩子注解与 `devbox-system` 授信豁免带来的越权路径，并收敛租户 RBAC 与平台凭据暴露面。

---

## 1. 核心决策

| 决策项 | 定稿方案 | 依据 |
| --- | --- | --- |
| 租户 Namespace PSA | `enforce/audit/warn: baseline`，作为硬前提 | DevBox 主容器能力集（`CHOWN, DAC_OVERRIDE, FOWNER, FSETID, KILL, NET_BIND_SERVICE, SETGID, SETUID, SYS_CHROOT`）、`RuntimeDefault` Seccomp、Pod 级安全 sysctl `net.ipv4.ping_group_range` 均在 baseline 允许范围内；prepull/预热 helper Pod 满足 restricted |
| `DevBoxCommit` 能力 | devbox 仓 `devboxcommit_controller.go:532` 将 `DAC_READ_SEARCH` 改为 `DAC_OVERRIDE` | commit Job 必须与源 PVC 同处项目 ns，受 baseline 约束；baseline 允许 `DAC_OVERRIDE`、禁止 `DAC_READ_SEARCH`。源卷 `ReadOnly` + 容器 `ReadOnlyRootFilesystem`，写边界不变 |
| RDMA 与 `IPC_LOCK` | **取消 `IPC_LOCK` 放行**；RDMA 节点 containerd `base_runtime_spec` 统一配置 `RLIMIT_MEMLOCK=-1` 为硬前提 | baseline 不允许添加 `IPC_LOCK`，PSA 会直接拒绝；VAP/Webhook 同步改为禁止任何 `capabilities.add`，保证报错口径一致 |
| `overlay.nri.scclabs.dev/*` | 平台受保护前缀：租户不可创建，Pod `UPDATE` 不可变 | 防止伪造 `reset=true`（宿主机 root 清盘）、`mount.*`、`shm-size-percent` 突破内存盘限额 |
| DevBox 传播元数据 | devbox 会把 DevBox 上 `kueue.x-k8s.io/*`、`workspace.scclabs.dev/*`、`devbox.scclabs.dev/*` 复制到由授信 SA 创建的 Pod，需在 DevBox 入口收口 | `devbox_lifecycle.go:262 propagatedMetadataPrefixes`；`overlay.nri.*` 不在传播列表中 |
| 租户 RBAC | DevBox 类资源权限以 devbox chart 聚合角色为唯一来源；仅非聚合的 `workspace-external-runner` 需补齐；`runner` 默认不读 Secret | devbox chart `member-roles.yaml` 已通过 `workspace.scclabs.dev/aggregate-to-member: edit/view` 聚合到 `workspace-edit/view/admin` |

---

## 2. 分模块改造

### M1：PSA 基线切换为 baseline

1. `pkg/platform/config.go`：`PodSecurity.Enforce` 默认值由 `"privileged"` 改为 `"baseline"`；更新 `PodSecurityConfig` 注释（删除"DevBox OverlayFS pivot_root 需要 privileged"）。
2. `README.md:259-262, 280`：默认值改为 `baseline`，删除"DevBox OverlayFS 与 RDMA IPC_LOCK 需要 privileged"的说明，补充节点 `RLIMIT_MEMLOCK=-1` 前提。
3. （可选，低优先级）`internal/controller/workspace_registry.go` `ensureBuildNamespace` 补齐 `audit/warn: baseline`。`<ns>-build` 只存放 Secret、不运行 Pod，仅为标签一致性。

### M2：`overlay.nri.scclabs.dev/*` 保护与 `/dev/shm` 回填

1. **Webhook**（`internal/webhook/pod_webhook.go`、`workload_webhook.go`）：
   - `protectedMetadataPrefixes` 新增 `"overlay.nri.scclabs.dev/"`（`isProtectedKey` 自动覆盖 Workload 拒绝路径）。
   - 新增独立列表 `platformStripPrefixes`（含 `overlay.nri.scclabs.dev/`），非授信 Pod `CREATE` 时剥离；**不要**混入 `cniAnnotationPrefixes`。
2. **`/dev/shm` sizeLimit 回填**（仅 `PodMutator` 的 Pod 路径，即 `applyInstanceTypeToPod` 之后；不放进 Workload 模板也共用的 `applyInstanceTypeToPodSpec`）：
   - 对注解 `overlay.nri.scclabs.dev/shm-size-percent.<container>`（取值 `1..100`），按 `<container>` **名称**匹配容器，找到其挂载 `/dev/shm` 的 `emptyDir{medium: Memory}` 卷。
   - 仅当 `sizeLimit == nil` 时写入 `容器 memory limit × pct / 100`（以注入后的该容器 limit 为基数，已扣除 sidecar），已有 `sizeLimit` 不覆盖。
3. **VAP**（`charts/workspace/templates/admission/tenant-policy.yaml`）：
   - `CREATE`：非授信调用者不得携带 `overlay.nri.scclabs.dev/*` 注解（ai/basic 均生效）。
   - `UPDATE`：非授信调用者不得增删改 `overlay.nri.scclabs.dev/*`；`profile=ai` 下同样锁定 `devbox.scclabs.dev/*` 注解与标签（basic 不引入 `devbox.scclabs.dev` 字符串）。
   - `job-helper-policy`：Job/apps/v1 对象及 `spec.template.metadata.annotations` 禁止 `overlay.nri.scclabs.dev/*`。

### M3：DevBox 入口收口（`devbox-system` 授信豁免）

DevBox Pod 由授信的 `devbox-system` 创建，会跳过 tenant-policy 与 PodMutator 的租户检查，因此必须在 DevBox CR 入口校验。

1. **`devbox-policy.yaml`**（ai only）：
   - **传播元数据**：`kueue.x-k8s.io/*` 整个前缀默认禁止，只放行 `kueue.x-k8s.io/queue-name`（和确有需要的 `priority-class`）；`UPDATE` 时其余 key 必须与 `oldObject` 一致（允许 `kueue-system` 控制器修改）。
   - **污点容忍**：`spec.tolerations` 禁止空 key `Exists`、`node-role.kubernetes.io/{control-plane,master}`、`CriticalAddonsOnly`、任何 `workspace.scclabs.dev/*`（与 tenant-policy Pod 规则对齐；池污点只能由 PodMutator/Kueue 注入）。
   - **扩展资源**：`spec.resources` 禁止 `nvidia.com/mig-*`、`rdma/*`、`mellanox.com/*`、`nvidia.com/roce`。
   - **纵深防御**：非授信调用者不得设置 `overlay.nri.scclabs.dev/*`（devbox 不会传播该前缀，此条仅作兜底）。
   - **Strict 资源**：复用已有开关 `admissionPolicy.forbidDevBoxExplicitResources`，**默认值改为 `true`**，不新增规则。
2. **`WorkloadMutator`**（`internal/webhook/workload_webhook.go`）：`Kind == DevBox && !trusted` 时执行 `validateDevBoxWorkload`，校验 `spec.tolerations`（复用 `validateTenantTolerations`）、`spec.resources`（禁设备；Optional 模式下按 `OptionalGuardrails` 校核）、`kueue.x-k8s.io/*` 前缀白名单。
3. **取消 `IPC_LOCK`**：
   - `tenant-policy.yaml`（容器、initContainer、ephemeralContainer 三处）：`capabilities.add` 必须为空。
   - `internal/webhook/workload_webhook.go` 校验同步：任何 `capabilities.add` 均拒绝，报错提示"节点通过 RLIMIT_MEMLOCK 提供锁页内存"。

### M4：RBAC 与平台凭据保护

1. **DevBox 资源权限**：
   - 不改 `project-member-edit/view` 与 `config/rbac/workspace_roles.yaml` 中的成员角色（由 devbox 聚合角色负责）；`imageprewarms` 只读沿用 devbox chart 现状。
   - 仅 `workspace-external-runner`（ai only）补齐 `devboxcommits`、`devboxoperations` 读写，以及 `devboxes|devboxcommits|devboxoperations/status` 的 `get`。
2. **`runner` Secret 权限**：`values.yaml` 新增 `rbac.externalAccessRoles.allowSecrets: false`，默认移除 `workspace-external-runner` 的 `secrets`。需要管理业务 Secret 的主体用 `kubectl ws access create --role admin`。
3. **成员 exec 开关**：`values.yaml` 新增 `rbac.allowMemberPodExec`，控制 `project-member-edit` 的 `pods/exec`/`pods/attach`（`pods/portforward` 保留）。**默认 `true` 保持现状**；如需默认 false，须作为破坏性变更在 Chart 版本说明标注，并先确认控制台、kubectl-ws 不依赖 exec。
4. **平台托管 Secret 保护 VAP**（`service-policy.yaml` 新增或独立 `secret-policy`，非授信调用者，带 `workspace.scclabs.dev/name` 的 ns）：
   - **防篡改**：`UPDATE` 时 `oldObject` **或** `object` 带 `app.kubernetes.io/managed-by in ['workspace','devbox']` 即拒绝（防先摘标签再改）。
   - **防删除**：`DELETE` 基于 `oldObject.metadata.labels` 判断（DELETE 时 `object` 为 null）。
   - **防标签伪造**：`CREATE` 不得携带上述 `managed-by` 值。
   - **防抢注（主防线在 devbox 仓）**：抢注者不会打平台标签，VAP 靠标签挡不住；按名字后缀（`*-hostkey`/`*-registry`）拦截会误伤租户同名业务 Secret。因此由 devbox 在 upsert 凭据前校验已有 Secret 的 ownerRef 与标签，不属于自己时报错而不是复用或覆盖。

---

## 3. 代码修改清单

> 遵守 `AGENTS.md`：不手改 `config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`**/zz_generated.*.go`；运行 `make manifests generate`。

| 文件 | 改动 |
| --- | --- |
| `pkg/platform/config.go`、`config_test.go`、`loader_test.go` | Enforce 默认 `baseline`，同步断言（目前断言 `privileged`） |
| `README.md` | PSA 默认值、RLIMIT_MEMLOCK 前提、新增 values 参数 |
| `internal/webhook/pod_webhook.go` | 保护与剥离 `overlay.nri.*`；Pod 路径 `/dev/shm` sizeLimit 回填 |
| `internal/webhook/workload_webhook.go` | `validateDevBoxWorkload`；禁止所有 `capabilities.add` |
| `internal/webhook/*_test.go` | 覆盖上述逻辑 |
| `charts/workspace/templates/admission/tenant-policy.yaml` | `overlay.nri.*` CREATE/UPDATE；ai 下锁 `devbox.scclabs.dev/*`；`capabilities.add` 为空 |
| `charts/workspace/templates/admission/devbox-policy.yaml` | `kueue.x-k8s.io/*` 白名单、tolerations、扩展资源、`overlay.nri.*` |
| `charts/workspace/templates/admission/service-policy.yaml`（或新 `secret-policy.yaml`） | 平台 Secret 防标签伪造/篡改/删除 |
| `charts/workspace/templates/rbac/workspace-external-runner.yaml` | 补 DevBox 子资源；`allowSecrets` 条件渲染 |
| `charts/workspace/templates/rbac/workspace-edit.yaml` | `allowMemberPodExec` 条件渲染 |
| `charts/workspace/values.yaml` | `forbidDevBoxExplicitResources: true`；`rbac.externalAccessRoles.allowSecrets`；`rbac.allowMemberPodExec`；新策略的 actions 开关 |
| `test/chart/render_test.go` | ai/basic 渲染隔离、新规则与开关 |
| devbox 仓（跨仓） | `DAC_READ_SEARCH → DAC_OVERRIDE`；凭据 upsert 归属校验 |

---

## 4. 实施顺序与上线

1. **前置条件（全部满足才能切 enforce）**：
   - devbox 已发布含 #82 和 `DAC_OVERRIDE` 调整的版本，节点已部署 `overlay-nri`。
   - **存量 DevBox Pod 已全部重建**：v0.7.x 旧 Pod 带 `SYS_ADMIN`/`Unconfined`，PSA 不驱逐运行中 Pod，但重建时会被拒绝。
   - RDMA 节点已配置 `RLIMIT_MEMLOCK=-1`；盘点并改造现有声明 `IPC_LOCK` 的工作负载（如 `llm-deploy/qwen3.8-27b/03-sglang.yaml`）。
2. **PSA 预检**（现有 audit/warn 已是 baseline，无需 VAP 灰度）：
   - 查 API server audit 日志中的 `pod-security.kubernetes.io/audit-violations`。
   - 对每个租户 ns 执行 `kubectl label --dry-run=server --overwrite ns <ns> pod-security.kubernetes.io/enforce=baseline`，返回 warning 即为不合规的存量 Pod。
3. **本地门禁**：`make manifests generate fmt vet && make lint && make test && make helm-lint`。
4. **新增 VAP 灰度**：新规则放入独立 policy/binding，使用独立 actions 开关（如 `admissionPolicy.devboxHardeningActions`，默认 `[Deny]`），灰度期设 `[Warn, Audit]`。
   - **不要**改 `tenantPolicyActions`：它控制现有全部租户防护，切到 Warn 等于临时撤防。
   - `devbox-policy` binding 目前写死 `["Deny"]`，新增规则同样走独立 binding。
5. **开发集群 bz1-dev1 验证** AC-1～AC-6 后，切 `[Deny]` 并发布。

---

## 5. 验收矩阵

| 编号 | 验收项 | 预期结果 |
| --- | --- | --- |
| AC-1 | baseline 生效 | 新建/存量 Workspace ns 均为 `enforce/audit/warn: baseline`；DevBox 启动、prepull、ImagePrewarm、DevBoxCommit 全流程无 PSA 拒绝与告警 |
| AC-2 | `overlay.nri.*` 防伪造/篡改 | 租户创建带 `overlay.nri.scclabs.dev/mount.app` 的 Pod 被剥离（webhook 开启）或拒绝，Job/Deployment 被拒绝；租户 `kubectl annotate pod <devbox>` 修改 `reset.devbox`、`shm-size-percent.devbox` 被拒绝 |
| AC-3 | `/dev/shm` 对齐 | `devbox-system` 创建带 instance-type 与 `shm-size-percent.devbox=50` 的 Pod，`devbox` 容器挂载的 shm 卷 `sizeLimit` = 该容器 memory limit × 50%；已有 sizeLimit 不被覆盖 |
| AC-4 | DevBox 入口收口 | 含 `workspace.scclabs.dev/*` 容忍、`kueue.x-k8s.io/managed` 等非白名单 kueue 标签、RDMA/MIG 资源的 DevBox 被拒绝；`kueue-system` 正常管理不受影响 |
| AC-5 | 禁止 capabilities | 任意租户 Pod/Workload 声明 `capabilities.add`（含 `IPC_LOCK`）被拒绝；RDMA 多机任务在 `RLIMIT_MEMLOCK=-1` 节点上正常运行 |
| AC-6 | RBAC 与凭据 | `runner` 可完整操作 DevBox/DevBoxCommit/DevBoxOperation，但无法读取 Secret；租户无法创建、修改或删除带 `managed-by=devbox|workspace` 的 Secret；租户预建同名 `<devbox>-hostkey`/`<commit>-registry` 时，devbox 报错且不使用该 Secret；basic 渲染不含 `devbox.scclabs.dev` |
