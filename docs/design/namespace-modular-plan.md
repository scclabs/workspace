# 面向存量 Namespace 的模块化能力方案

> **状态**：已实施并通过验收（PR1–PR7 全部完成，单测 / envtest / Chart 渲染 / `make lint` / `make helm-lint` 全绿；`bz1-dev1` 2026-12-05 部署 `cr.dev1.bz1.paratera.com:7443/library/workspace:0.21.0` 实测 **AC-1～AC-10 全部通过**） · **目标版本**：0.21.0 · **关联文档**：[devbox-security-psa-plan.md](./devbox-security-psa-plan.md)

## 0. 摘要

项目定位从“`Workspace` 一键创建并全量托管 Namespace”调整为“**以原生 Namespace 为租户边界，按需叠加单项能力**”。用户已有的 Namespace（跑着 Ray、Kubeflow、Argo、vLLM 或自定义 CRD）可以只加网络隔离、只加配额、只开 Harbor，互不依赖，也不被接管。

实现方式：在同一 API 组 `workspace.scclabs.dev/v1alpha1` 下新增 **5 个 `Namespace*` CRD**，并把准入护栏从单一标签拆成 **4 个独立 Namespace 标签**（另加 1 个账号开放标签）；`Workspace` 保留为“全家桶”，内部复用同一套渲染逻辑。

| 能力 | 载体 | 作用域 / 命名 | 谁来创建 |
| --- | --- | --- | --- |
| 网络隔离与出口控制 | `NamespaceNetwork`（`nsnet`） | Cluster，`name == <ns>` | 平台管理员 |
| 资源与存储配额 | `NamespaceQuota`（`nsquota`） | Cluster，`name == <ns>` | 平台管理员 |
| Tier 2 账号授权 / 冻结 / 吊销 | `NamespaceAccess`（`nsacc`） | Cluster，`name == <ns>` | 集群管理员 / Tier 1 |
| Harbor 项目与拉取凭据 | `NamespaceRegistry`（`nsreg`） | Namespaced，`name: default` | 租户 Admin |
| 监控查询地址发现 | `NamespaceObservability`（`nsobs`） | Namespaced，`name: default` | 租户 Admin |
| 安全护栏 / 规格注入 / 队列校验 | Namespace 标签（见 §3.1） | — | 平台管理员 |
| 全量托管（含 Kueue 队列、伴生 build NS） | `Workspace`（现有） | Cluster | 平台管理员 |
| GPU 池化与规格目录 | `ResourcePool` / `InstanceType`（现有） | Cluster | 平台管理员 |

---

## 1. 目标与非目标

**目标**
1. 存量 Namespace 零侵入接入：不改 `default` SA、不改 PSA、不触发任何准入拦截，除非显式开启。
2. 单项能力可独立启用、独立删除，删除后清理干净。
3. 授权与连接信息可通过标准 `kubectl` / GitOps 声明式管理，不依赖 `kubectl-ws`。
4. 租户能在自己的 Namespace 内自助开通 Harbor、查看镜像与监控地址。
5. 部署可裁剪：只启用需要的控制器，Manager 只持有对应的最小 RBAC。

**非目标**
- 不拆仓库、不拆镜像、不拆 Chart、不新建 API 组。
- 不引入 `namespaceSelector` 扇出（一份策略作用多个 NS），一律 1:1。
- 不在 CRD / Secret 中签发或存储 JWT、kubeconfig。
- 不为裸 Namespace 提供 Kueue 队列编排（仍由 `Workspace` 提供）。
- 不做 Harbor 项目的自动迁移 / 接管（冲突交由管理员处理）。

---

## 2. 现状与问题

| # | 问题 | 位置 |
| --- | --- | --- |
| P1 | 存量 Namespace 被直接拒绝：标签不等于本 `Workspace` 名时报 `NamespaceConflict` | `internal/controller/workspace_controller.go:376-379` |
| P2 | 接管副作用：SSA 覆写 PSA 标签，强制 `default` SA `automountServiceAccountToken: false` | `workspace_controller.go:384-393`、`407-414` |
| P3 | `workspace.scclabs.dev/name` 一个标签同时驱动：2 个 Mutating webhook、9 个 VAP Binding、平台管理员 RoleBinding 护栏、NetworkPolicy 出口的“非 Workspace NS”判定 | `webhook/mutating-webhook-configuration.yaml:35,170`；`admission/*.yaml`；`rbac/workspace-platform-roles.yaml:149`；`workspace_controller.go:789-795` |
| P4 | Harbor / 监控地址只在集群级 `Workspace.status` 上，不建 `Workspace` 就无法开通，持单 NS 权限的租户也读不到 | `api/v1alpha1/workspace_types.go`（`WorkspaceStatus.Registry/Observability`） |
| P5 | 账号授权只能走 `kubectl-ws` 命令式操作，无法 GitOps | `internal/cli/ws/access.go` |

9 个 VAP Binding：`tenant`、`job-helper`、`pod-hardening`、`workload-hardening`（`tenant-policy.yaml`），`devbox`、`devbox-hardening`（`devbox-policy.yaml`），`service`、`secret`、`workload-queue`。

---

## 3. 总体设计

### 3.1 准入标签拆分

| 标签 | 值 | 控制对象 | 写入方 |
| --- | --- | --- | --- |
| `workspace.scclabs.dev/network-isolated` | `"true"` | 参与东西向隔离；替换 NetworkPolicy 出口规则里的 `LabelWorkspace DoesNotExist` | `Workspace` / `NamespaceNetwork` 控制器 |
| `workspace.scclabs.dev/webhook-mutate` | `"true"` | 2 个 Mutating webhook（规格与默认队列注入） | `Workspace` 控制器 / 管理员 |
| `workspace.scclabs.dev/security-policy` | `"enforce"` | 除 `workload-queue` 外的 8 个 VAP Binding | `Workspace` 控制器 / 管理员 |
| `workspace.scclabs.dev/kueue-managed` | `"true"` | `workload-queue-policy` Binding | `Workspace` 控制器 / 管理员 |
| `workspace.scclabs.dev/access-enabled` | `"true"` | 允许 `NamespaceAccess` 对该存量 NS 生效（§4.3.2） | 集群管理员 |

- **`workspace.scclabs.dev/name` 收窄为一个含义**：该 NS 由某个 `Workspace` 全量托管。仍用于 `Workspace` 归属、与原子 CRD 的互斥（§3.4）、平台管理员 RoleBinding 护栏。
- **`Workspace` 托管的 NS 始终写全 4 个新标签**，行为与现在一致。
- **存量 NS 开启 `security-policy` 的前提**：现有 VAP 在缺少 `workspace.scclabs.dev/instance-type-policy` 标签时按 `Strict` 处理（`tenant-policy.yaml:107-108`），会要求所有 Pod 声明 InstanceType，直接打断第三方负载；且以 `-build` 结尾、无该标签的 NS 会被 `not-build-namespace` 条件整体跳过。因此管理员对存量 NS 开启护栏时必须同时打 `instance-type-policy=Optional`，README 给出成对的 `kubectl label` 命令；建议先在开发集群验证该 NS 的负载能通过护栏。
- **标签防篡改**：新增 VAP `namespace-label-guard`，`namespaces` 上 `workspace.scclabs.dev/*` 标签的变更只允许 Manager SA 与集群管理员组，防止有 Namespace patch 权限的主体摘掉 `security-policy` 绕过护栏。

### 3.2 平台约束层公共约定（`NamespaceNetwork` / `NamespaceQuota` / `NamespaceAccess`）

1. **1:1 同名**：`metadata.name` 就是目标 Namespace 名，APIServer 天然保证一个 NS 只有一份；CEL 限定为 DNS-1123 Label（≤ 63）。
2. **保留 NS 拒绝**：复用 `naming.IsReservedNamespace`，对 `default`、`kube-*`、平台 / `workspace-accounts` / `workspace-managers` 置 `Ready=False, reason=ReservedNamespace`，不写入任何对象。
3. **不管 NS 生命周期**：目标 NS 不存在或 `Terminating` 时置 `Ready=False, reason=NamespaceNotFound`，Watch `Namespace` 自动收敛；从不创建、删除 NS。
4. **可清理**：finalizer 保证删除 CR 时移除本模块写入的对象与标签。
5. **归属标签**：写入的对象带 `app.kubernetes.io/managed-by: workspace` 与 `workspace.scclabs.dev/owner-kind=<Kind>`，Watch 按 `owner-kind` + NS 名回溯，不依赖 `workspace.scclabs.dev/name`。
6. **对象名独立**：与 `Workspace` 写入的同类对象使用不同名称，切换归属时不争抢同名对象或 SSA FieldOwner。

### 3.3 租户自助层公共约定（`NamespaceRegistry` / `NamespaceObservability`）

1. **单例**：根级 CEL `self.metadata.name == 'default'`，每个 NS 至多一个。
2. **spec 不接受跨 NS 输入**：项目名、URL 等一律由控制器按 `metadata.namespace` 计算。
3. **status 只放非敏感信息**：凭据只以 Secret 形式存在于本 NS。
4. **RBAC**：`workspace-admin` 可增删改，`workspace-edit` / `workspace-view` / `workspace-external-runner` 只读；另提供带 `aggregate-to-admin` / `aggregate-to-view` 标签的聚合 ClusterRole，让只绑定了 K8s 内置 `admin` / `view` 的存量租户也能直接使用。
5. **不越界**：只写本 NS，绝不创建或写入其他 NS（包括 `<ns>-build`）。

### 3.4 与 `Workspace` 的关系

- **共用渲染逻辑**：网络、配额、Harbor、账号逻辑抽成共享函数，`Workspace` 与原子 CRD 调同一套代码。
- **互斥**：目标 NS 带 `workspace.scclabs.dev/name` 时，`NamespaceNetwork` / `NamespaceQuota` / `NamespaceRegistry`（该 `Workspace` 启用了 registry 时）置 `Ready=False, reason=ManagedByWorkspace`，并删除自己先前写入的对象，由 `Workspace` 接管。`NamespaceAccess`（SA 前缀独立）与 `NamespaceObservability`（只读）不需要互斥。
- **显式纳管存量 NS**：新增 `WorkspaceSpec.adoptExistingNamespace`（默认 `false`，不可变）。只有为 `true`、NS 无 `workspace.scclabs.dev/name`、且非保留 NS 时才纳管；否则仍报 `NamespaceConflict`。纳管时：
  - 打 `workspace.scclabs.dev/adopted: "true"` 注解；
  - 跳过 `ensureDefaultServiceAccount` 与 PSA 标签覆写；
  - 删除 `Workspace` 时无视 `deletionPolicy: Delete`，**保留 NS**，只清理本控制器写入的对象与标签。
- **`WorkspaceSpec.Network` 保持值类型**：改成指针会让省略 `network` 的存量对象变成 `nil`，有静默失去隔离的风险，且是 Go API 破坏性变更。

---

## 4. 模块设计

### 4.1 `NamespaceNetwork`（网络隔离）

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: NamespaceNetwork
metadata:
  name: team-alpha
spec:
  # inline 复用 WorkspaceNetworkSpec
  isolateCrossWorkspace: true       # 字段名沿用，语义为“与其他隔离 NS 互不可达”
  egressMode: Allowlist             # AllowAll | Allowlist | DenyAll
  egressAllowDomains: ["*.huggingface.co", "pypi.org"]
  egressAllowCIDRs: ["10.20.0.0/16"]
  egressDenyCIDRs: ["169.254.169.254/32"]
  gatewayAccessMode: Shared         # 仅支持 Shared（CEL 限定）
  # NamespaceNetwork 独有
  ingressAllowNamespaces: [monitoring, ingress-nginx]
status:
  conditions: [{type: Ready, status: "True"}]
```

- **复用**：`networkPolicy()` / `ciliumNetworkPolicy()` 入参由 `*v1.Workspace` 改为 `(spec, ns, labels, extraIngressNamespaces)`。`Dedicated` 网关按 `gateway.scclabs.dev/workspace=<ws.Name>` 匹配，对裸 NS 没有意义，故限定 `Shared`。
- **存量流量（必读）**：开启隔离后入口变为白名单（同 NS + `systemNamespaces` + 沙箱 + 网关），原有的跨 NS 访问会被立刻阻断。用 `ingressAllowNamespaces` 显式放行；推荐灰度顺序为：先 `isolateCrossWorkspace: false` 只收紧出口 → 梳理入口依赖 → 再开启隔离。
- **写入物**：NetworkPolicy `namespace-network`、（有 Cilium 时）CiliumNetworkPolicy `namespace-network-egress`、NS 标签 `network-isolated=true`。

### 4.2 `NamespaceQuota`（配额与存储池）

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: NamespaceQuota
metadata:
  name: team-alpha
spec:
  suspend: false                    # 同 WorkspaceSpec.Suspend
  storagePools: [shared-vast-cs]    # 同 WorkspaceSpec.StoragePools，空 = 不限制
  quota:                            # 复用 WorkspaceQuota
    maxPods: 128
    maxCPU: "64"
    maxMemory: 512Gi
    maxGPUs: 8
    maxStorage: 4Ti
    storageClasses:
      - storageClassName: shared-vast-cs
        storage: 2Ti
        volumes: 64
```

- **复用**：`resourceQuota()` 入参改为 `(quota, suspend, storagePools, ns, storageClasses)`。
- **`storagePools`**：把非白名单 StorageClass 的 PVC 数置 0，需要 `storageclasses` `list/watch`，StorageClass 增删时重新收敛。
- **`suspend`**：只把 `pods` 配额置 0，**阻止新建 Pod、不驱逐运行中 Pod**；裸 NS 没有 Kueue 队列可 Hold。
- **写入物**：ResourceQuota `namespace-quota`。与用户自有 ResourceQuota 叠加生效（取交集），对任意 CRD 透明。

### 4.3 `NamespaceAccess`（账号分级与 Token 管理）

#### 4.3.1 现有两级身份模型

| | Tier 1 平台管理员 | Tier 2 租户账号 |
| --- | --- | --- |
| 用途 | kubeport 等平台系统 / 平台运维，跨 Workspace 管理 | 单个 Namespace 内的人或 CI |
| SA | `workspace-managers/wsm-<subject>`，标签 `identity-tier=platform` | `workspace-accounts/wsa-<workspace>-<subject>`，标签 `identity-tier=tenant` |
| 权限 | ① ClusterRoleBinding `<sa>-platform` → `workspace-platform-client`：管理 `Workspace` / `ResourcePool` / `InstanceType`，写 RoleBinding，`bind` `workspace-*` 角色<br>② RoleBinding `workspace-accounts/<sa>-issuer` → `workspace-accounts-issuer`：在 `workspace-accounts` 建 SA、签发 Token<br>③ 被 `Workspace` 控制器加入每个 Workspace NS 的 `workspace-platform-managers`（`workspace-admin`） | 目标 NS 内 RoleBinding → `runner`（`workspace-external-runner`）/ `admin` / `view` |
| 护栏 | VAP `workspace-platform-rb-scope-policy`：Tier 1 写 RoleBinding 只能在带 `workspace.scclabs.dev/name` 的 NS，subjects 只能是身份 NS 的 SA | — |
| 谁来管理 | 集群管理员（`kubectl ws platform`） | 集群管理员或 Tier 1（`kubectl ws access`） |

#### 4.3.2 设计决策

1. **`NamespaceAccess` 只管理 Tier 2，Tier 1 不做 CRD。**
   - Tier 1 是集群级特权身份，数量少（个位数）。做成 CRD 意味着控制器要持有 `bind workspace-platform-client` 与签发权限，**谁能写这个 CR 谁就能造出平台管理员**，把集群管理员权限降级成了一个 CR 的写权限。
   - Tier 1 本质只是 3 个原生对象，直接用 YAML 即可 GitOps 声明（见 §4.3.5），不需要控制器；`kubectl ws platform` 保留为便捷工具。
2. **Tier 1 可以管理平台约束层 CRD**：`workspace-platform-client` 增加 `namespacenetworks` / `namespacequotas` / `namespaceaccesses` 的读写权限；租户自助层 CRD 不授予（属于租户自己的事）。
3. **防止 Tier 1 借控制器越权（关键）**：今天 Tier 1 只能在 Workspace NS 内授权。`NamespaceAccess` 由 Manager SA 写 RoleBinding，会绕过上述 VAP——Tier 1 可以对任意存量 NS（例如生产数据库 NS）创建 `NamespaceAccess` 给自己能签 Token 的账号授 `admin`，形成提权。VAP 对集群级 CR 拿不到目标 NS 的标签（`namespaceObject` 为空），因此由**控制器校验授权范围**：
   - 目标 NS 带 `workspace.scclabs.dev/name`（Workspace 托管），或带 `workspace.scclabs.dev/access-enabled: "true"`（集群管理员显式开放）时才生效；
   - 否则 `Ready=False, reason=AccessNotEnabled`，不写任何对象；
   - `access-enabled` 受 `namespace-label-guard` 保护，Tier 1 无法自行打标签。
   这也是存量 NS 的“同意接入”信号：集群管理员打一次标签，之后 Tier 1 或 GitOps 即可自助管理该 NS 的账号。
4. **Tier 1 在存量 NS 没有数据面权限**：`workspace-platform-managers` 只由 `Workspace` 控制器在 Workspace NS 内创建，`NamespaceAccess` 不会为 Tier 1 建绑定。Tier 1 对存量 NS 只能“管账号”，不能直接操作其中的负载，保持最小权限。

#### 4.3.3 CRD 定义

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: NamespaceAccess
metadata:
  name: team-alpha                  # 目标 NS 需带 access-enabled=true 或为 Workspace NS
spec:
  subjects:                         # listType=map, listMapKey=name
    - name: alice
      role: runner                  # runner | admin | view
      suspended: false              # true：删除 RoleBinding，秒级 403
      revokeNonce: 0                # 只增不减（CEL self >= oldSelf）；递增即删建 SA 换 UID
    - name: ci-bot
      role: runner
status:
  conditions: [{type: Ready, status: "True"}]
  accounts:
    - name: alice
      serviceAccount: wsn-team-alpha-alice
      role: runner
      state: Active                 # Active | Suspended
      observedRevokeNonce: 0
```

- **SA 命名**：`wsn-<ns>-<subject>`（新增 `naming.NamespaceAccountName`），标签 `identity-tier=tenant`、`access-role=<role>`、`access-namespace=<ns>`、`owner-kind=NamespaceAccess`。不沿用 `wsa-<workspace>-<subject>`：它以 Workspace 名为键，Workspace `team`（NS `ws-team`）与 NS `team` 会撞名。
- **只管自己的账号**：仅增删带 `owner-kind=NamespaceAccess` 且 `access-namespace=<ns>` 的 SA / RoleBinding；`kubectl ws access` 创建的 `wsa-*` 不受影响。从 `subjects` 删除一项即删除对应 SA 与 RoleBinding。
- **角色变更**：`RoleBinding.roleRef` 不可变，改 `role` 时删建 RoleBinding（复用 `SetAccessRole` 逻辑）。
- **吊销**：`rotateServiceAccountUID` 从 CLI 抽到 `internal/identity`；`revokeNonce > observedRevokeNonce` 时执行，并沿用 `workspace.scclabs.dev/revocation-generation` 注解记录代数。
- **RoleBinding subjects** 只允许 `workspace-accounts` 下的 `wsn-*` SA，由 Reconciler 保证。

#### 4.3.4 Token 管理

**原则**：控制器只管理“账号存在与否、有什么权限”，**从不签发、存储或轮换 Token**；Token 一律由原生 `TokenRequest` 按需签发，不落 etcd，`status` 中不含任何凭据。

| 动作 | 方式 | 效果 |
| --- | --- | --- |
| 签发 | `kubectl -n workspace-accounts create token wsn-<ns>-<subject> --duration=<d>` | 返回短期 JWT；可签发者为集群管理员与 Tier 1（`workspace-accounts-issuer`） |
| 冻结 | `suspended: true` | 删除 RoleBinding，已签发 Token 仍能认证但所有请求 403；恢复后原 Token 继续可用 |
| 吊销 | `revokeNonce` 加 1 | 删建 SA 换 UID，旧 Token 在 APIServer 约 10s 认证缓存后 401；新 Token 需重新签发 |
| 删除 | 从 `subjects` 移除 | SA 与 RoleBinding 一并删除，Token 立即失效 |
| 泄漏处置 | 同时 `suspended: true` + `revokeNonce` 加 1 | 先秒级断权，再彻底作废 |

```bash
TOKEN=$(kubectl -n workspace-accounts create token wsn-team-alpha-alice --duration=24h)
kubectl config set-credentials alice@team-alpha --token="$TOKEN"
kubectl config set-context alice@team-alpha --cluster=<cluster> --user=alice@team-alpha --namespace=team-alpha
```

- **有效期**：受 APIServer `--service-account-max-token-expiration` 限制。建议人员 ≤ 24h、按需重签；CI 使用较长有效期并配合定期 `revokeNonce` 轮换。`kubectl ws access exec` 的 15 分钟免落盘会话继续可用。
- **审计**：签发记录依赖 APIServer 审计日志中的 `serviceaccounts/token` 请求；`last-issued-*` 注解只有 `kubectl-ws` 会写，原生路径不写。
- **可选：租户自助签发**（`spec.delegateIssuance: true`，默认关闭）。控制器在 `workspace-accounts` 中维护 Role `wsn-<ns>-issuer`（`serviceaccounts/token` `create`，`resourceNames` 限定为本 NS 的 `wsn-*` SA）并绑定给本 NS 中 `role: admin` 的账号，租户管理员即可为本 NS 成员签发 Token，无需找平台。边界：只能签本 NS 的账号、不能建账号；代价是租户管理员可以以其他成员身份操作，审计日志中的操作者会显示为被签发的账号。

#### 4.3.5 Tier 1 的声明式写法（无需控制器）

Tier 1 账号只需 3 个原生对象，由集群管理员通过 GitOps 管理：

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: wsm-kubeport
  namespace: workspace-managers
  labels:
    app.kubernetes.io/managed-by: workspace
    workspace.scclabs.dev/identity-tier: platform   # Workspace 控制器据此加入 workspace-platform-managers
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: wsm-kubeport-platform
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: workspace-platform-client}
subjects: [{kind: ServiceAccount, name: wsm-kubeport, namespace: workspace-managers}]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: wsm-kubeport-issuer
  namespace: workspace-accounts
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: workspace-accounts-issuer}
subjects: [{kind: ServiceAccount, name: wsm-kubeport, namespace: workspace-managers}]
```

- 签发：`kubectl -n workspace-managers create token wsm-kubeport --duration=720h`（仅集群管理员）。
- 冻结：删除两个绑定，并给 SA 加 `workspace.scclabs.dev/suspended: "true"` 注解（`Workspace` 控制器据此从 `workspace-platform-managers` 中移除）。
- 吊销：`kubectl delete sa` 后由 GitOps 重新创建（UID 改变，旧 Token 401）。

#### 4.3.6 Tier 2 两种管理方式的关系

| | `kubectl ws access`（现有） | `NamespaceAccess`（新增） |
| --- | --- | --- |
| 键 | Workspace 名 | Namespace 名 |
| SA | `wsa-<workspace>-<subject>` | `wsn-<ns>-<subject>` |
| 适用 | Workspace NS | Workspace NS 与已开放的存量 NS |
| 方式 | 命令式 | 声明式 / GitOps |

两者可共存。新接入建议统一使用 `NamespaceAccess`；后续可让 `kubectl ws access --namespace` 改为编辑 `NamespaceAccess` 的薄客户端，最终收敛为一套机制（不在本期范围）。

### 4.4 `NamespaceRegistry`（Harbor 自助开通）

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: NamespaceRegistry
metadata:
  name: default
  namespace: team-alpha
spec:
  attachToDefaultSA: true           # 把 pull Secret 追加到 default SA 的 imagePullSecrets
  pushSecret: None                  # None（默认）| SameNamespace
  deletionPolicy: Retain            # Retain | Delete（仅删除空且归属本 NS 的项目）
status:                             # 复用 WorkspaceRegistryStatus
  phase: Ready                      # Ready | Conflict | Error | Disabled
  project: team-alpha
  projectID: 42
  ociPrefix: harbor.example.com/team-alpha
  publicOciPrefix: harbor.example.com/library
  consoleURL: https://harbor.example.com/harbor/projects/42
  apiURL: https://harbor.example.com/api/v2.0/projects/team-alpha
  pullSecret: workspace-registry-pull
  pushSecret: ""
  storageQuotaBytes: 214748364800
```

- **项目名与归属锁死**：不开放 `project`、`allowAdopt`、`storageQuota`、`oidcAdminGroup`。项目名 = `<harborProjectPrefix><namespace>`，复用 `validateHarborProjectName`；owner = `<clusterName>/<namespaceUID>`，`AllowAdopt=false`、`ClaimUnlabeled=false`。
- **冲突**：同名项目已被 `Workspace` 或旧的同名 NS（UID 不同）持有时 `phase: Conflict`，由管理员处理。
- **配额**：统一取 `--harbor-storage-quota-bytes`，租户不可调整。
- **push 凭据**：不使用 `Workspace` 的 `<ns>-build` 方案，否则租户的一个 Namespaced CR 会触发创建集群级 NS，且可能写进他人已有的同名 `<ns>-build`。默认不下发；`SameNamespace` 时写入本 NS，本 NS 内有 Secret 读权限者均可读取。
- **default SA**：沿用 `workspace_registry.go:558-586` 的“乐观锁 merge patch 追加/移除单项”，不用 SSA（`imagePullSecrets` 无 merge key，会抹掉用户已有凭据）。
- **防篡改边界**：Secret 带 `managed-by: workspace`，但 `secret-policy` 只在 `security-policy=enforce` 的 NS 生效；其余 NS 依靠控制器 Watch 自愈，不宣称为安全边界。

### 4.5 `NamespaceObservability`（监控地址发现）

```yaml
apiVersion: workspace.scclabs.dev/v1alpha1
kind: NamespaceObservability
metadata:
  name: default
  namespace: team-alpha
spec: {}
status:                             # 复用 WorkspaceObservabilityStatus + phase
  phase: Ready                      # Ready | Disabled
  metricsURL: https://metrics.example.com/ns/team-alpha/prometheus
  grafanaURL: https://grafana.example.com
```

- 读取平台配置 `observability.metricsGatewayURL` / `grafanaURL`（`pkg/platform/config.go:152`），拼出 `<metricsGatewayURL>/ns/<ns>/prometheus`；未配置时 `Disabled`。
- **隔离靠网关，不靠 URL**：请求需携带 `metrics:read` API Key 或 audience 为 `metrics` 的 kubeport STS Token，由网关校验对 `<ns>` 的授权。
- **本期只做发现，不做开关**。若以后需要“未启用则网关拒绝”，再由控制器给 NS 打 `workspace.scclabs.dev/observability=enabled` 供网关判定。

---

## 5. 部署与模块裁剪

- **`--controllers`**：取值 `workspace,resourcepool,network,quota,access,registry,observability`，默认全部。
- **Chart 单一来源**：`values.yaml` 新增 `controllers.<module>` 开关，由 Chart 渲染 `--controllers` 参数与 `manager-role.yaml` 中对应的权限，避免两者不一致。公共权限（`namespaces` get/list/watch、`events`、`leases`）始终保留。
- **Webhook**：未启用 `workspace` 时不注册 Workspace / InstanceType 相关 webhook，Chart 不渲染 `MutatingWebhookConfiguration`。
- **`registry`**：未配置 `--harbor-url` 时仍注册 Reconciler，统一返回 `phase: Disabled`。
- **CRD**：5 个新 CRD 始终安装（无控制器时只是不收敛），便于 GitOps 提前声明。

---

## 6. 升级与兼容

| 场景 | 处理 |
| --- | --- |
| 准入 selector 从旧标签切到新标签 | VAP Binding 与 webhook 的 `namespaceSelector` 不支持 OR，过渡期为每个 Binding / webhook **额外渲染一份匹配 `workspace.scclabs.dev/name` 的副本**（`admissionPolicy.legacyWorkspaceLabelBinding`，默认 `true`）。控制器补齐新标签后新旧副本同时命中、结果一致（Mutating webhook 幂等）。下一个 minor 版本删除旧副本 |
| NetworkPolicy 出口判定 | `Workspace` 控制器先给所有托管 NS 写 `network-isolated`，再把出口规则改为 `network-isolated DoesNotExist`；同一次 Reconcile 内完成 |
| 存量 `Workspace` 对象 | API 只新增可选字段，无需迁移；行为不变 |
| `kubectl-ws` 账号 | `wsa-*` 账号继续由 CLI 管理，与 `wsn-*` 共存 |
| 回滚到 0.20.x | 新标签与新 CRD 对旧版本无影响；旧标签 Binding 一直存在，护栏不失效 |

---

## 7. 工作分解

按可独立合并的 PR 拆分，每个 PR 都需通过 `make manifests generate fmt vet && make lint && make test && make helm-lint`，并遵守 `AGENTS.md`：不手改生成物，CRD 同步到 `charts/workspace/templates/crd/`，不导入 `sort`，日志符合 `logcheck`。

| PR | 内容 | 主要文件 | 测试 |
| --- | --- | --- | --- |
| **PR1 标签拆分与升级兜底** | 新增 4 个标签常量；`Workspace` 写全新标签；出口规则改用 `network-isolated`；VAP / webhook 切新 selector + 旧标签副本；`namespace-label-guard` VAP | `pkg/naming/naming.go`、`workspace_controller.go`、`charts/workspace/templates/{admission,webhook}/`、`values.yaml` | `vap_admission_test.go` 新旧标签两组用例；Helm 渲染断言；现有单测全绿 |
| **PR2 共享逻辑抽离（无行为变化）** | `networkPolicy`/`ciliumNetworkPolicy`/`resourceQuota` 改为按 spec 入参；Harbor 项目 / Robot / default SA 逻辑抽出；`rotateServiceAccountUID` 等账号逻辑抽到 `internal/identity` | `internal/controller/{network,quota,registry}_shared.go`、`internal/identity/`、`internal/cli/ws/access.go` | 现有 `workspace_*_test.go` 与 CLI 测试不改断言、全绿 |
| **PR3 `NamespaceNetwork` + `NamespaceQuota`** | 2 个 Cluster CRD 与 Reconciler；保留 NS、NotFound、finalizer、`ManagedByWorkspace` 互斥 | `api/v1alpha1/namespace{network,quota}_types.go`、`internal/controller/namespace{network,quota}_controller.go` | envtest：创建/更新/删除清理、保留 NS、互斥切换；`crd_validation_test.go` CEL 用例 |
| **PR4 `NamespaceAccess`** | Cluster CRD 与 Reconciler；`wsn-` 命名；冻结、`revokeNonce` 吊销；只管自有账号；`access-enabled` 授权范围校验；`workspace-platform-client` 增加平台约束层 CRD 权限；README 补 Tier 1 YAML 写法 | `api/v1alpha1/namespaceaccess_types.go`、`internal/controller/namespaceaccess_controller.go`、`pkg/naming` | envtest：增删 subject、改角色、冻结、换 UID；与 `wsa-*` 共存；未开放 NS 为 `AccessNotEnabled`；CEL 单调递增 |
| **PR5 `NamespaceRegistry` + `NamespaceObservability`** | 2 个 Namespaced 单例 CRD 与 Reconciler；租户角色与聚合 ClusterRole | `api/v1alpha1/namespace{registry,observability}_types.go`、对应 controller、`charts/workspace/templates/rbac/` | Harbor fake client：创建、Conflict、Delete 策略、不写 `<ns>-build`、default SA 保留原有条目；URL 拼接与 Disabled |
| **PR6 `Workspace` 显式纳管 + 模块裁剪** | `adoptExistingNamespace`；`--controllers` 与 Chart `controllers.*`；Manager RBAC 条件渲染 | `api/v1alpha1/workspace_types.go`、`workspace_controller.go`、`cmd/main.go`、`charts/workspace/` | envtest：纳管 / 拒绝 / 保留 NS；Helm 各开关组合渲染；仅启用单模块时 Manager 启动 |
| **PR7 文档、CLI 与发版** | README 模块化用法、网络隔离灰度、存量 NS 开护栏步骤；`kubectl-ws` 识别 `wsn-*` 账号并支持 `--namespace` 生成 kubeconfig（可选）；版本 0.21.0 | `README.md`、`internal/cli/ws/`、`charts/workspace/Chart.yaml` | 发布到 `bz1-dev1` 逐项跑 §8 验收 |

依赖关系：PR1、PR2 可并行；PR3/4/5 依赖 PR2，彼此可并行；PR6 依赖 PR3–5；PR7 最后。

---

## 8. 验收标准（`bz1-dev1`）

| 编号 | 场景 | 预期 |
| --- | --- | --- |
| AC-1 | 存量 NS 只加网络 / 配额 | 对已有 `team-alpha` 创建 `NamespaceNetwork` / `NamespaceQuota` 后策略生效；`default` SA、PSA、第三方 CRD 无变化，无 webhook 拦截；`ingressAllowNamespaces` 中的 NS 可访问；删除 CR 后对象与标签清理干净，NS 保留 |
| AC-2 | 保留 NS | `NamespaceNetwork/kube-system`、`NamespaceQuota/default` 为 `ReservedNamespace`，无任何写入 |
| AC-3 | 声明式授权与吊销 | 未打 `access-enabled` 的存量 NS 为 `AccessNotEnabled` 且无任何写入；打标签后 `NamespaceAccess/team-alpha` 就绪 `wsn-team-alpha-alice` 与 RoleBinding；原生 `create token` 签发的 Token 可访问；`suspended: true` 后秒级 403；递增 `revokeNonce` 后旧 Token 秒级 401；`wsa-*` 账号不受影响 |
| AC-4 | 租户自助 Harbor | 仅绑定内置 `admin` 的租户创建 `NamespaceRegistry/default`，生成 `team-alpha` 项目与 pull Secret，default SA 原有 `imagePullSecrets` 保留；`kubectl -n team-alpha get nsreg default` 可见 `ociPrefix`、`consoleURL`；不存在 `team-alpha-build` 的写入；同名项目被他人持有时 `Conflict` |
| AC-5 | 租户自助监控地址 | `NamespaceObservability/default` 返回 `<metricsGatewayURL>/ns/team-alpha/prometheus`；未配置时 `Disabled` |
| AC-6 | `Workspace` 显式纳管 | `adoptExistingNamespace: true` 纳管成功并保留 `default` SA 与 PSA；未设置时仍 `NamespaceConflict`；删除 `Workspace`（即使 `Delete`）NS 保留 |
| AC-7 | 升级无空窗 | 0.20.x → 0.21.0 过程中存量 `Workspace` NS 的 9 个 Binding 与 webhook 持续生效 |
| AC-8 | 标签防篡改 | 非 Manager / 非集群管理员修改 `workspace.scclabs.dev/*` 标签被拒绝 |
| AC-9 | 存量 NS 开护栏 | 同时打 `security-policy=enforce` 与 `instance-type-policy=Optional` 后，未声明 InstanceType 的普通负载可运行，违反加固规则的 Pod 被拒绝 |
| AC-10 | 最小裁剪 | 仅 `controllers.network=true` 时 Manager 正常启动，`ClusterRole` 不含 Harbor / Kueue / `serviceaccounts/token` 等权限，不渲染 `MutatingWebhookConfiguration` |

---

## 9. 待决事项

| 事项 | 当前默认 | 备选 |
| --- | --- | --- |
| `pushSecret: SameNamespace` 的风险（本 NS 内可读 Secret 者均可推镜像） | 允许，默认 `None` | 完全不提供 push 凭据 |
| `NamespaceObservability` 是否控制访问 | 只做发现 | 网关按 NS 标签拒绝未启用者 |
| Harbor 配额按 NS 差异化 | 全局统一 | 在 `NamespaceQuota` 增加 `registryStorage`（管理员侧） |
| 租户自助签发（`delegateIssuance`） | 提供，默认关闭 | 不提供，签发只由集群管理员 / Tier 1 执行 |
| Tier 1 是否做成 CRD | 不做，原生 YAML + `kubectl ws platform` | 做成集群级 CRD（需接受“CR 写权限 = 造平台管理员”） |
| 旧标签 Binding 何时删除 | 0.22.0 | 视存量集群升级进度延后 |

---

## 附录：评审修订记录

| # | 初版问题 | 处理 |
| --- | --- | --- |
| 1 | VAP Binding 数量写为 8 个（实为 9 个），遗漏 RoleBinding 护栏与 NetworkPolicy 出口对旧标签的依赖 | §2、§3.1 补全 |
| 2 | 标签切换无升级过渡、新标签无防篡改 | §6 旧标签副本、§3.1 `namespace-label-guard` |
| 3 | 可对 `kube-system` 等保留 NS 施加策略 | §3.2 保留 NS 拒绝 |
| 4 | 存量 NS 开隔离会切断原有入口流量；`Dedicated` 依赖 Workspace 名 | §4.1 `ingressAllowNamespaces`、限定 `Shared`、灰度顺序 |
| 5 | `suspend` / `storagePools` 不在 `WorkspaceQuota` 内，`suspend` 语义不清 | §4.2 |
| 6 | SA 名与现有规则不符且会与 `wsa-*` 撞名；签发权限未说明 | §4.3 `wsn-` 前缀、所有权标签、签发者说明 |
| 7 | 沿用 `<ns>-build` 写 push 凭据存在越界与泄漏 | §4.4 `pushSecret: None \| SameNamespace` |
| 8 | 夸大 `secret-policy` 与监控 URL 的安全作用 | §4.4、§4.5 如实描述边界 |
| 9 | 存量 NS 租户多绑定内置 `admin/view` | §3.3 聚合 ClusterRole |
| 10 | `WorkspaceSpec.Network` 改指针有静默失去隔离风险 | §3.4 撤销 |
| 11 | 同名即纳管、`Delete` 可能删除存量 NS | §3.4 `adoptExistingNamespace`、强制保留 |
| 12 | `--controllers` 与 RBAC 开关分离 | §5 Chart 单一来源 |
| 13 | `Tenant*` 前缀与“Namespace 即租户边界”矛盾，且与 Capsule `Tenant` 混淆 | 统一 `Namespace*` 前缀 |
| 14 | 存量 NS 开启护栏时缺 `instance-type-policy` 会按 `Strict` 拦截所有负载 | §3.1 成对打标签，AC-9 |
| 15 | 未区分 Tier 1 / Tier 2；Tier 1 可借 `NamespaceAccess` 绕过 RoleBinding 范围护栏，在任意存量 NS 授权 | §4.3：只管 Tier 2，`access-enabled` 范围校验，Tier 1 原生 YAML 声明 |
| 16 | `adoptExistingNamespace` 未设权限边界：Tier 1 会用 Workspace 纳管任意存量 NS，从而经 `workspace-platform-managers` 在该 NS 获得 `workspace-admin`，绕过 §4.3.2 的 `access-enabled` 同意机制 | VAP `workspace-adopt-scope-policy`：只有集群管理员可设置该字段；Tier 1 创建普通 `Workspace` 不受影响 |
| 17 | 纳管（adopted）NS 未覆盖 `instance-type-policy`，在 `security-policy=enforce` 下按 `Strict` 拦截存量第三方负载 | 纳管且未显式指定 `compute.instanceTypePolicy` 时默认写 `Optional`；显式 `Strict` 仍可覆盖 |
| 18 | `NamespaceAccess` 撤销 `access-enabled` 标签后仅停止收敛，已发放的 SA / RoleBinding 继续有效；SA 被手工删除后无 Watch 自愈 | 失去资格时主动吊销全部账号；新增 `ServiceAccount` Watch（仅缓存 `workspace-accounts`），并校验 RoleBinding 归属后再改写/删除 |
| 19 | 纳管 NS 在删除 `Workspace` 时残留 Kueue `LocalQueue`（NS 保留，无法随 NS 级联删除） | `cleanupAdoptedNamespace` 按 `workspace.scclabs.dev/name` 标签清理 `LocalQueue` |
| 20 | 关闭 workspace、开启 resourcepool+Kueue 时 manager-role 缺 `workspaces` 读权限，Cohort 投影控制器缓存无法同步导致 CrashLoop | `$rp && $kueue && !$ws` 时渲染 `workspaces` get/list/watch |
| 21 | `namespace-label-guard` 仅能按组豁免：GitOps SA / OIDC 管理员无法创建 Chart 自带的身份 NS | 新增 `admissionPolicy.clusterAdminUsers`；信息性 `workspace.scclabs.dev/identity` 标签不受保护 |
| 22 | 仅启用 access（关闭 identity 等开关）时不渲染 accounts NS 的 Role/Namespace，NamespaceAccess 无法签发 SA | `$acc` 独立触发 `accounts-cleaner` Role 与身份 NS 渲染 |
| 23 | `allow-webhook-traffic` NetworkPolicy 与 tenant-policy RDMA 分支仍按 `webhook.enabled` 判断 | 统一改用 `workspace.webhookEnabled`（需 workspace 控制器开启） |
| 24 | `managersNamespace` 与 release NS 相同时 Manager SA 会命中 Tier 1 RB/adopt 作用域策略 | `is-platform-manager` 显式排除 Manager SA；移除未文档化的 `admission.*` 别名 |
| 25 | 与 #46 安全整改合并：网络/配额构建逻辑已下沉到 `network_shared.go` / `quota_shared.go` | 共享构建器同步 #46 语义：`hasPlatformEgressRestrictions`（intranetCIDRs / nodeCIDRs / deniedNodePorts / pod/service CIDR）、CNP `egressDeny` 的 `toCIDRSet` 与节点端口拒绝、AllowAll 改为 `world`(+`cluster`) 与端口受限的 `kube-apiserver`、NP 仅放行平台命名空间并补充节点访问规则；NamespaceNetwork 同样受平台内网限制。平台 `defaultQuota` 对象计数仅应用于 Workspace，独立 NamespaceQuota 不注入，避免给已有 NS 意外加限 |
