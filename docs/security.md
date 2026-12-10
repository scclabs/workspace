# 工作负载接入、安全策略与身份管理

## 工作负载接入

在租户 Namespace 内提交 `Pod` / `Job` / `Deployment` / `StatefulSet`（以及按需启用的第三方 AI / DevBox 工作负载）：

1. **队列与最大执行时长**：加标签 `kueue.x-k8s.io/queue-name: ondemand | spot`。启用 Webhook 时，未声明队列的根工作负载与独立 `Pod` 会自动注入 `Workspace.spec.compute.defaultQueue`（默认 `ondemand`）；若目标 Namespace 带有 `workspace.scclabs.dev/max-exec-time-ondemand` 或 `max-exec-time-spot` 标签，Webhook 不仅在工作负载省略 `kueue.x-k8s.io/max-exec-time-seconds` 时自动补齐默认值，还强制校验上限——显式填写超出队列上限或非法（非整数 / `<= 0`）的值会在 `CREATE`/`UPDATE` 时被拒绝，切换队列时按目标队列上限重新校验，无法通过切换队列绕过上限；同时 `tenant-policy` 在 Pod `UPDATE` 阶段锁定 `kueue.x-k8s.io/max-exec-time-seconds` 不可变（仅 `kueue-system` 与受信任控制器可修改），防止租户对已排队 Pod 篡改或剥离超时限制。`kueue.enabled=true` 时，`workload-queue-policy` 会在无 Webhook 时兜底校验根工作负载（含 `CronJob.spec.jobTemplate` 及已启用的 `integrations.*` 第三方工作负载）。
2. **规格、多厂商 GPU 与受控 MIG**：加标签或注解 `workspace.scclabs.dev/instance-type: <it-name>`（标签优先；若 `Workspace` 配置了 `spec.compute.defaultInstanceType` 则可省略，否则 `Strict` 模式下必须显式指定）。Webhook（`/mutate-workload` 与 `/mutate--v1-pod`，前者自带 `not-deleting` 与 `skip-noop-update` CEL `matchConditions`，后者同时覆盖 `pods` `CREATE` 与 `pods/ephemeralcontainers` `UPDATE`）会自动：
   - **权威覆写**首个容器的 `requests`/`limits`（含 `cpu`/`memory`/GPU 扩展资源/`ephemeral-storage`），第三方 CRD 无需手填 `resources`，防止资源碎片；
   - 为未声明资源的非 sidecar InitContainer 补齐 CPU/内存，保持 `Guaranteed` QoS；
   - 权威覆写 `nodeSelector` 冲突键（防止租户绕过规格硬件/资源池选型）并去重合并 `tolerations`；
   - **NVIDIA 与多厂商 RuntimeClass 区分**：仅当规格使用 `nvidia.com/gpu` 或受控 `nvidia.com/mig-*` 时在缺省时设置 `runtimeClassName: nvidia`；非 NVIDIA GPU（`amd.com/gpu`、`huawei.com/Ascend*` 等）使用默认空 `runtimeClassName`，且 `tenant-policy` 严格禁止非 NVIDIA 负载申请 `runtimeClassName: nvidia`；
   - **受控 MIG 流程**：仅当平台配置 `gpu.allowMIGInstanceTypes: true` 且 `webhook.enabled=true` 时，管理员预置的 MIG `InstanceType`（如 `spec.gpuModel: nvidia.com/mig-1g.5gb`）才会由 `PodMutator` 剥离用户伪造的 `security.workspace.scclabs.dev/*` 注解后权威注入 `nvidia.com/mig-*` 并签发 `security.workspace.scclabs.dev/mig-granted: "true"` 印章，`tenant-policy` 仅放行带该印章的 MIG Pod 使用 MIG 资源与 `runtimeClassName: nvidia`；Webhook 未开启时 `nvidia.com/mig-*` 一律无条件拒绝；
   - **可选 `overlay-nri` `/dev/shm` 回填**：当开启 `integrations.overlayNRI.enabled=true` 时，Pod 路径按容器名读取 `overlay.nri.scclabs.dev/shm-size-percent.<container>`，在 `/dev/shm` `emptyDir{medium: Memory}` 的 `sizeLimit` 为空时按注入后的 memory limit 百分比自动回填；
   - **可选 CSI 配置掩码**：当开启 `integrations.juicefsMask.enabled=true` 或配置 `platform.config.storage.csiConfigMasks` 时，`PodMutator` 自动向挂载对应 CSI PVC/临时卷的容器（含 `ephemeralContainers`）注入只读空文件掩码并禁止 `subPathExpr` 绕过。
3. **RDMA**：在带 `spec.rdma` 的满卡规格且副本数 `>= 2` 的跨节点分布式负载上显式加 `workspace.scclabs.dev/rdma: "true"`，Webhook 才权威覆写注入扩展资源、`nodeSelector` 与白名单 Multus/Spiderpool CNI 注解并签发 `security.workspace.scclabs.dev/cni-granted: "true"`；全面禁止 `spec.hostNetwork: true` 与手写 CNI/Spiderpool 注解，单副本或非 RDMA 规格声明 `rdma=true` 会被拒绝。
4. **优先级与开源原生接入**：`profile=ai`（开启 Kueue）下按业务等级选择 `kp-*` PriorityClass；`profile=basic` 或 `instanceTypePolicy: Optional` 允许原生 `Deployment`/`Job` 与按需开启集成的 `PyTorchJob`/`MPIJob`/`RayJob`/`JobSet`/`LeaderWorkerSet`/vLLM 手写 `resources`（受 `optionalGuardrails` 校验，建议配合 `Workspace.spec.quota` 与 `quota.limitRange` 限制资源；若存量 `Workspace` 已落库 `Strict`，切换时需在 CR 上显式改为 `Optional`）。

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

**Webhook 与 VAP 豁免**：伴生构建命名空间 `<ns>-build`（携带 `workspace.scclabs.dev/build-for: <ws>` 标签，由 `namespaceSelector` 与 `not-build-namespace` 双层排除）以及开启 `integrations.devbox.enabled=true` 时受信任控制器创建的 `devbox.scclabs.dev/workload-role=helper` 辅助 Pod 不在租户规格注入范围内。

---

## Namespace 标签模型与存量 Namespace 护栏

`Workspace` 管理的租户 Namespace 会自动写入以下能力标签，伴生 `<ns>-build` 仅写入 `workspace.scclabs.dev/build-for: <ws>`（绝不写入 `workspace.scclabs.dev/name`）：

| 标签 | 值 | 控制对象 | 写入方 |
| --- | --- | --- | --- |
| `workspace.scclabs.dev/name` | `<ws>` | 表示该租户 NS 由 `Workspace` 全量托管，用于归属与互斥 | `Workspace` 控制器 |
| `workspace.scclabs.dev/build-for` | `<ws>` | 标识伴生 `<ns>-build` 构建命名空间；原生排除在租户 VAP/Webhook 与 Tier 1 RoleBinding 作用域外 | `Workspace` 控制器 |
| `workspace.scclabs.dev/network-isolated` | `"true"` | 参与东西向隔离判定 | `NamespaceNetwork` 控制器 |
| `workspace.scclabs.dev/webhook-mutate` | `"true"` | 启用 2 个 Mutating Webhook（规格、默认队列与执行时长注入） | `Workspace` / `NamespaceQueue` 控制器 / 管理员 |
| `workspace.scclabs.dev/security-policy` | `"enforce"` | 启用租户零信任 VAP（除 `workload-queue` 外的全部策略，含可选 `image-policy`） | `Workspace` 控制器 / 管理员 |
| `workspace.scclabs.dev/kueue-managed` | `"true"` | 启用 `workload-queue-policy` VAP | `Workspace` / `NamespaceQueue` 控制器 / 管理员 |
| `workspace.scclabs.dev/default-queue` | `<queue>` | Webhook 零 CRD 查询读取的默认队列（如 `ondemand` / `spot`） | `Workspace` / `NamespaceQueue` 控制器 |
| `workspace.scclabs.dev/default-instance-type` | `<it>` | Webhook 零 CRD 查询读取的兜底规格（配置非空时写入） | `Workspace` / `NamespaceQueue` 控制器 |
| `workspace.scclabs.dev/max-exec-time-ondemand` | `<seconds>` | Webhook 零 CRD 查询读取的 `ondemand` 默认与上限最大执行时长（秒） | `Workspace` / `NamespaceQueue` 控制器 |
| `workspace.scclabs.dev/max-exec-time-spot` | `<seconds>` | Webhook 零 CRD 查询读取的 `spot` 默认与上限最大执行时长（秒） | `Workspace` / `NamespaceQueue` 控制器 |
| `workspace.scclabs.dev/instance-type-policy` | `Strict` / `Optional` | 规格强制策略（独立 `NamespaceQueue` 缺省补 `Optional`） | `Workspace` / `NamespaceQueue` 控制器 / 管理员 |
| `workspace.scclabs.dev/access-enabled` | `"true"` | 允许 `NamespaceAccess` 对该存量 NS 生效 | 集群管理员 |

为存量 Namespace 按需开启安全护栏时，**必须成对打标**（否则缺失 `instance-type-policy` 将按 `Strict` 要求所有 Pod 声明 `InstanceType`）：

```bash
kubectl label ns team-alpha \
  workspace.scclabs.dev/security-policy=enforce \
  workspace.scclabs.dev/instance-type-policy=Optional
```

需要 Webhook 注入或 Kueue 队列校验时，再分别追加 `workspace.scclabs.dev/webhook-mutate=true` 或 `workspace.scclabs.dev/kueue-managed=true`。

`Workspace.spec.namespaceMetadata` 支持向托管 Namespace 合并业务自定义标签/注解（各最多 32 项），CEL 与控制器拒绝任何保留键（`workspace.scclabs.dev/*`、`*.workspace.scclabs.dev/*`、`gateway.scclabs.dev/*`、`pod-security.kubernetes.io/*`、`kubernetes.io/*`、`*.kubernetes.io/*`、`k8s.io/*`、`*.k8s.io/*`、`kueue.x-k8s.io/*` 与 `obs.scclabs.dev/*`），防止绕过安全边界。

---

## 安全与准入边界

- **PSA 基线（`baseline`）**：租户 Namespace 的 `pod-security.kubernetes.io/{enforce,audit,warn}` 默认均为 `baseline`。RDMA 节点须在 containerd `base_runtime_spec` 配置 `RLIMIT_MEMLOCK=-1` 取代 `CAP_IPC_LOCK`。
- **Tier 0 / Tier 1 / Tier 2 严格权限分离**：
  - `InstanceType` 与 `ResourcePool` 为 Tier 0（集群管理员）独占可写的硬件目录，`ClusterRole/workspace-platform-client`（Tier 1）仅授予 `get`/`list`/`watch` 只读权限，防止 Tier 1 通过修改规格目录或节点池污点横向提权；
  - `workspace-external-runner` 默认不含 `secrets` 读写（`rbac.externalAccessRoles.allowSecrets: false`）；`workspace-view`（`project-member-view`）提供 `deployments`/`statefulsets`/`replicasets`/`services`/`configmaps` 等完整只读排障能力而不含 `secrets`；第三方 AI / DevBox CRD 权限全部通过 opt-in 聚合 `ClusterRole`（`workspace.scclabs.dev/aggregate-to-{admin,edit,view,external-runner,catalog-viewer}: "true"`）按需启用。
- **Helm 严格 CEL 字符串净化（列表 + 单值）**：Chart `_helpers.tpl` 使用共享 `workspace.celStringList` 校验器，对全部 6 个插入 CEL 的列表参数（`trustedServiceAccountPrefixes`、`trustedControllerNamespaces`、`clusterAdminGroups`、`clusterAdminUsers`、`cniStatusServiceAccounts`、`imagePolicy.allowedRegistries`）**以及**`httproute-policy` 的 `platform.config.gateway.name` / `gateway.namespace` / `ingress.domain` 三个单值参数，在渲染期拒绝非字符串、空字符串 `""`、单引号 `'`、双引号 `"`、反斜杠 `\`、控制字符与空白字符；同时强制 `trustedServiceAccountPrefixes` 每项必须采用完整的 `system:serviceaccount:<namespace>:` 格式（默认仅包含 release 命名空间，不再硬编码 `kubeport-system`，仅在 `integrations.devbox.enabled=true` 时加入 `devbox-system`）。
- **显式 `trustedControllerNamespaces` 控制器白名单**：`tenant-policy`、`job-helper-policy` 与 `workload-queue-policy` 全面废弃旧版负向黑名单 `isSystemController`，改为显式可配置的 `admissionPolicy.trustedControllerNamespaces` 白名单（默认 `["kube-system", "kueue-system"]` + 已启用集成的控制器命名空间，并同步至 `workspace-platform` 的 `security.trustedControllerNamespaces`），同时叠加租户与身份命名空间纵深防御排除，彻底杜绝跨租户 SA 冒充系统控制器。
- **Dedicated 网关 `NamespaceSelector` 与 `gateway.scclabs.dev/` 元数据保护**：`gatewayAccessMode: Dedicated` 通过 `gateway.dedicatedNamespaceLabel`/`dedicatedWorkspaceLabel` 实施严格命名空间级网络隔离；同时 `tenant-policy`、`job-helper-policy`、`pod-hardening-policy`、`workload-hardening-policy`（及启用 DevBox 时的 `devbox-policy`）无条件禁止非授信租户创建、修改或删除 `gateway.scclabs.dev/*` 标签与注解。
- **`trusted-workload` 与 `helper` `UPDATE` 锁定**：`tenant-policy` 与 `job-helper-policy` 禁止非授信租户在 `UPDATE` 阶段篡改携带 `security.workspace.scclabs.dev/trusted-workload=true`（或启用 DevBox 时 `devbox.scclabs.dev/workload-role=helper`）的 Pod / `Job` / `Deployment` / `StatefulSet` / `DaemonSet` / `ReplicaSet` 的 `spec` 或 `spec.template`（仅允许 `trustedControllerNamespaces` 中的系统控制器如 Kueue/HPA 变更 `suspend`/`replicas` 且 `spec.template` 保持严格不变），彻底封堵租户通过修改平台托管工作负载模板实现特权逃逸的路径。
- **`envFrom` TOCTOU GPU 逃逸防护（`config-env-policy` + `pods/ephemeralcontainers`）**：除 `tenant-policy` 在 Pod 上拦截 `NVIDIA_VISIBLE_DEVICES`/`NVIDIA_MOUNT_DEVICES` 及 `NVIDIA*` 前缀 `envFrom` 外，新增 `config-env-policy` VAP 直接禁止租户在 `ConfigMap` 与 `Secret`（`data`/`stringData`/`binaryData`）中写入 `NVIDIA_VISIBLE_DEVICES` 或 `NVIDIA_MOUNT_DEVICES` 键，阻断先建空对象挂载 `envFrom` 再回填环境变量的 TOCTOU 绕过；同时 `PodMutator` 额外拦截 `pods/ephemeralcontainers` `UPDATE`。
- **平台与保留镜像仓库 Secret 保护（`secret-policy`）**：保护带 `app.kubernetes.io/managed-by`（默认 `'workspace'`，启用 DevBox 时含 `'devbox'`）或 `workspace.scclabs.dev/platform-secret=true` 标签的平台对象，**并按名称无条件保护全部保留 Harbor 凭据 Secret**（`workspace-registry-pull`、`workspace-registry-push`、`workspace-registry`、`namespace-registry-pull`、`namespace-registry-push`），即使缺少 `managed-by` 标签也禁止租户抢注、篡改或删除；CSI 掩码 ConfigMap（如 `workspace-jfs-mask` 或 `storage.csiConfigMasks[].configMapName`）在启用对应配置时自动纳入保护。
- **共享 Secret 显式 opt-in 与自动黑名单**：`platform.config.sharedResources.secrets` 要求**所有被镜像同步的源 Secret**均携带 `workspace.scclabs.dev/shareable: "true"` 标签；Chart 自动将 `harbor.existingSecret` 与 Webhook 服务端证书 Secret 写入 `security.blockedSharedSecretNames` 永久禁止同步。
- **零信任 VAP 总览（均按 `workspace.resourceName` 命名，支持多 Release 安装）**：
  - `tenant-policy` / `job-helper-policy` / `config-env-policy` / `pod-hardening-policy` / `workload-hardening-policy` / `service-policy`：覆盖 PSS Baseline、无条件 `hostNetwork` 禁用、全部 `capabilities.add` 禁用、`pods/resize` 禁用、0 卡/非 NVIDIA `runtimeClassName: nvidia` 禁用、受控 MIG/RDMA 印章（绑定 `nsWebhookMutated`）、`gateway.scclabs.dev/*` 与 `trusted-workload` 锁定、`ConfigMap`/`Secret` `NVIDIA_*` 键拦截、Multus `network-status` 精确 SA 白名单、`Service` 禁 `externalIPs`/仅 `ClusterIP`，以及按需启用的 `overlay.nri.scclabs.dev/*`（`integrations.overlayNRI.enabled`）与 `devbox.scclabs.dev/*`（`integrations.devbox.enabled`）。核心 `pod-hardening-policy` 与 `workload-hardening-policy` 始终无条件启用，通过 `admissionPolicy.hardeningPolicyActions`（兼容旧键 `devboxHardeningActions`）独立控制灰度动作。
  - `devbox-policy` / `devbox-hardening-policy`（仅当 `integrations.devbox.enabled=true` 时渲染）：要求 `instance-type` 与 `queue-name`、禁手填 `spec.resources`、白名单约束 `kueue.x-k8s.io/*`、拦截池/系统容忍度、MIG/RDMA 设备资源与 `gateway.scclabs.dev/*`（以及启用 `overlayNRI` 时的 `overlay.nri.scclabs.dev/*`）。
  - `image-policy` / `workload-image-policy` / `devbox-image-policy`（可选，默认关闭，`devbox-image-policy` 仅在 `integrations.devbox.enabled=true` 时渲染）：支持 `allowedRegistries` 前缀白名单与 `forbidLatestTag`（强制严格摘要正则 `^.+@sha256:[0-9a-f]{64}$` 拒绝畸形 `@sha256:bad`，且 `devbox-image-policy` 拒绝空 `spec.image`）。
  - `namespace-label-guard`：限制仅 Manager SA、`clusterAdminGroups` 与 `clusterAdminUsers` 可变更 Namespace 上的 `workspace.scclabs.dev/*` 标签（含 `build-for`；仅豁免信息性标签 `workspace.scclabs.dev/identity`）。
  - `<fullname>-platform-rb-scope-policy`：限制 Tier 1 仅能在租户 `Workspace` 托管的 Namespace 内（**明确排除 `endsWith('-build')` 及携带 `workspace.scclabs.dev/build-for` 的构建命名空间**）绑定身份命名空间 SA 到白名单 ClusterRole，并将 `UPDATE`/`DELETE` 严格限制在 Tier 1 自身管理的 RoleBinding（禁止修改或删除 `workspace-platform-managers`、`NamespaceAccess` 控制器托管或集群管理员创建的 RoleBinding）。
  - `<fullname>-adopt-scope-policy`：禁止 Tier 1 设置 `spec.adoptExistingNamespace=true`、`spec.registry.allowAdopt=true`、非空 `spec.registry.project`，并拦截 `Workspace.spec.access.subjects` 中的 `system:*` 与 `kubeadm:*` 主体；同时新增三条越权保护：① 非集群管理员不得在 `CREATE` 时设置或 `UPDATE` 时修改 `spec.billing`（`costCenter`/`owner`/`budget.limitGPUHours`/`period`/`exceededAction`/`warningThresholdPercent`），防止绕过 GPU-hour 预算熔断；② `spec.deletionProtection` 由 `true` 改为 `false` 或被移除时拒绝，防删锁不可被 Tier 1 关闭；③ `UPDATE` 阶段不得变更 `spec.templateRef`（`name`/`syncPolicy`），Tier 1 可在创建时选择模板但不可改指向。
  - `<fullname>-modular-scope-policy`：禁止 Tier 1 将 `Namespace*` 挂载到系统/保留/`*-build` 命名空间、直接篡改/删除 `Workspace` 子 CR，或向 `NamespaceAccess` 注入 `system:*`/`kubeadm:*` 主体。
  - `<fullname>-httproute-policy`（启用 `integrations.gatewayAPI` 且配置网关与域名时渲染）：要求租户 `HTTPRoute.spec.hostnames` 至少一项且必须位于 `*.<ns>.<ingress.domain>` 之下，`parentRefs` 必须指向平台 Gateway；所有插值参数经 `workspace.celStringList` 严格净化后以单引号 CEL 字面量拼接，渲染期拒绝引号/反斜杠/空白/控制字符，杜绝 CEL 模板注入。
  - `spot` 队列优先级双保险：`PodMutator`/`WorkloadMutator` 与 `tenant-policy`/`workload-queue-policy` VAP 均禁止在 `spot` 队列声明高优先级（`kp-infer-high`/`kp-devbox`/`kp-train`），缺省自动对齐 `kp-spot-opportunistic`。

---

## 分级身份与访问管理

### Tier 1：全局平台 / 跨 Workspace 管理员（仅集群管理员执行）

SA 位于 `workspace-managers`（`wsm-<subject>`，标签 `workspace.scclabs.dev/identity-tier: platform`），持有 `ClusterRole/workspace-platform-client`（对 `InstanceType`/`ResourcePool` 为只读）与 `workspace-accounts` 中的 `Role/workspace-accounts-issuer`，并由 `Workspace` 控制器自动加入每个 Workspace NS 的 `workspace-platform-managers` 绑定。

可通过声明式原生 YAML（GitOps）或 `kubectl-ws` CLI 管理（`make build-cli` 生成 `bin/kubectl-ws`；写出 kubeconfig 时采用 `0600` 临时文件 + 原子 `rename` 落盘，杜绝半截文件或宽权限凭据暴露）：

```bash
# CLI 方式
kubectl ws platform create platform-ops --issue --duration 720h -o platform.kubeconfig
kubectl ws platform list
kubectl ws platform revoke platform-ops    # 删除重建 SA 换 UID，旧 Token 失效
kubectl ws platform suspend platform-ops   # 移除 RBAC 绑定（立即 403，不使 JWT 失效）
kubectl ws platform resume platform-ops
kubectl ws platform delete platform-ops
```

声明式 YAML 示例：

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: wsm-platform-ops
  namespace: workspace-managers
  labels:
    app.kubernetes.io/managed-by: workspace
    workspace.scclabs.dev/identity-tier: platform
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: wsm-platform-ops-platform
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: workspace-platform-client}
subjects: [{kind: ServiceAccount, name: wsm-platform-ops, namespace: workspace-managers}]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: wsm-platform-ops-issuer
  namespace: workspace-accounts
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: workspace-accounts-issuer}
subjects: [{kind: ServiceAccount, name: wsm-platform-ops, namespace: workspace-managers}]
```

签发：`kubectl -n workspace-managers create token wsm-platform-ops --duration=720h`。

### Tier 2：单 Workspace / 存量 Namespace 使用者

支持两种管理方式（可共存，互不冲突）：

1. **声明式 `NamespaceAccess` / `Workspace.spec.access`（推荐，适用 Workspace NS 与 `access-enabled=true` 存量 NS）**：
   - 支持 `kind: ServiceAccount`（托管 `workspace-accounts/wsn-<ns>-<subject>`）、OIDC `kind: User` 与 `kind: Group`（严格禁止 `system:*` 与 `kubeadm:*` 保留系统主体），并支持 `expiresAt` TTL 到期自动撤销 RoleBinding；
   - 可通过 `kubectl ws access ... -n <namespace>` 直接声明式操作 `NamespaceAccess` 并签发短期 kubeconfig：
   ```bash
   kubectl label ns team-alpha workspace.scclabs.dev/access-enabled=true
   # 声明式管理 NamespaceAccess（支持 --kind ServiceAccount|User|Group 与 --expires-at）
   kubectl ws access create alice -n team-alpha --role runner --issue --duration 24h -o alice.kubeconfig
   kubectl ws access create alice@example.com -n team-alpha --kind User --role admin --expires-at 2027-01-01T00:00:00Z
   kubectl ws access list -n team-alpha
   kubectl ws access kubeconfig alice -n team-alpha --duration 24h -o alice.kubeconfig
   kubectl ws access revoke alice -n team-alpha
   kubectl ws access delete alice -n team-alpha
   ```
2. **命令式 `kubectl ws access -w <workspace>`（管理 `workspace-accounts/wsa-<ws>-<subject>`）**：
   ```bash
   # 角色可选 runner（默认，workspace-external-runner）| admin（workspace-admin）| view（workspace-view）
   kubectl ws access create alice -w team-llm --role runner --issue --duration 720h -o alice.kubeconfig
   kubectl ws access list -w team-llm
   kubectl ws access set-role alice -w team-llm --role view
   kubectl ws access exec alice -w team-llm -- kubectl get pods   # 15m 短期免落盘会话
   kubectl ws access revoke alice -w team-llm                     # 换 UID 吊销
   kubectl ws access suspend alice -w team-llm                    # 移除 RoleBinding（冻结 ≠ 吊销）
   kubectl ws access resume alice -w team-llm
   kubectl ws access delete alice -w team-llm
   kubectl ws access adopt-legacy --dry-run                       # 纳管存量 tenant-<ws> 账号
   ```

### `kubectl-ws` 运维与诊断命令

`kubectl-ws` 提供集群运维、状态总览、只读诊断与自动补全子命令：

```bash
kubectl ws capacity                              # 查看集群各 ResourcePool 与硬件族 GPU 总量/已分配/空闲/热备/可回收 Spot
kubectl ws status [team-llm]                     # 查看单个 Workspace 的阶段、暂停/过期、Cohort、队列、已分配 GPU、Harbor、观测与 Conditions（省略参数时表格汇总全部 Workspace）
kubectl ws doctor [team-llm | -n <ns>]           # 集群级只读诊断（Manager Pod、CRD、Kueue/Cilium/MultiNetworkPolicy API、workspace-platform、Cohort 容量、Workspace 与 ResourcePool 健康）；指定对象时检查目标 Namespace、治理标签、子 CR 条件、Kueue 队列与 Harbor 拉取凭据
kubectl ws simulate --workspace team-llm --gpu-model 5090 --guaranteed 16
                                                 # 只读 What-If：对比调整保底前后的可调度/预留/热备/可售保底与 Shortfall（零写入）
kubectl ws dry-run -f job.yaml -n team-llm       # Server-Side DryRun 走完 Webhook + VAP，打印注入字段 diff 或拒绝原因（零持久化）
kubectl ws audit [--format table|json|csv]       # 导出合规台账：隔离模式、PSA、保底/Spot 配额、到期、NamespaceAccess 主体/TTL、Harbor robot 到期
kubectl ws suspend team-llm                      # 暂停 Workspace（Hold）；追加 --drain 使用 HoldAndDrain 排空运行中负载
kubectl ws resume team-llm                       # 恢复已暂停的 Workspace
kubectl ws version                               # 打印 kubectl-ws 版本与构建信息
kubectl ws completion zsh                        # 生成 bash / zsh / fish / powershell 自动补全脚本
```

**安全注意事项**：

- `workspace-external-runner` 默认不含 `secrets` 读写（`rbac.externalAccessRoles.allowSecrets: false`），隔离平台与敏感凭据；需要管理业务 Secret 的主体请分配 `admin`，只读排障请分配 `view`。
- `kubectl-ws` 导出 kubeconfig 文件时通过同目录 `0600` 临时文件写入并原子替换目标路径，避免并发读写或残留明文凭据。
- `kubectl ws dry-run` 使用 Kubernetes Server-Side DryRun：完整经过 Mutating/Validating Webhook 与 VAP，但不会持久化任何对象；`kubectl ws simulate` 与 `kubectl ws audit` 均为只读，可放心在生产集群执行。
- `suspend` 仅移除 RBAC 绑定（立即可返回 `403 Forbidden`），不吊销已签发 JWT；凭据疑似泄漏时必须执行 `revoke`（或递增 `NamespaceAccess` 的 `revokeNonce`）轮换 SA UID（受 `kube-apiserver` 约 10s JWT 认证缓存影响，已用过的旧 Token 约 10s 后彻底返回 `401 Unauthorized`；如需立即断权，先 `suspend` 或直接 `delete`）。
- CLI 创建的所有租户 `RoleBinding` 均携带 `app.kubernetes.io/managed-by=workspace` 与 `workspace.scclabs.dev/name=<ws>` 标签，以配合删除 `Workspace` 时的级联清理。
- 卸载 Helm Release（或同时关闭 `identity.enabled`、`rbac.externalAccessRoles.enabled`、`rbac.platformClient.enabled`）会删除 Helm 托管的身份命名空间及其中的全部 SA；如需跨卸载保留，请预建命名空间并设置 `identity.createNamespaces=false`。
