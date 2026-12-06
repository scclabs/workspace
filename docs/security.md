# 工作负载接入、安全策略与身份管理

## 工作负载接入

在租户 Namespace 内提交 `Pod` / `Job` / `PyTorchJob` / `DevBox`：

1. **队列**：加标签 `kueue.x-k8s.io/queue-name: ondemand | spot | <subQueue>`。启用 Webhook 时，未声明队列的根工作负载（`Job`/`JobSet`/`MPIJob`/`PyTorchJob`/`TrainJob`/`DevBox`）与独立 `Pod` 会自动注入 `Workspace.spec.compute.defaultQueue`（默认 `ondemand`）。`kueue.enabled=true` 时，`workload-queue-policy` 会在无 Webhook 时兜底校验根工作负载（含 `CronJob.spec.jobTemplate`）。
2. **规格**：加标签或注解 `workspace.scclabs.dev/instance-type: <it-name>`（标签优先；若 `Workspace` 配置了 `spec.compute.defaultInstanceType` 则可省略，否则 `Strict` 模式下必须显式指定）。Webhook（`/mutate-workload` 与 `/mutate--v1-pod`）会自动：
   - **权威覆写**首个容器的 `requests`/`limits`（含 `cpu`/`memory`/`nvidia.com/gpu`/`ephemeral-storage`），第三方 CRD 无需手填 `resources`，防止资源碎片；
   - 为未声明资源的非 sidecar InitContainer 补齐 CPU/内存，保持 `Guaranteed` QoS；
   - 合并 `nodeSelector` 与 `tolerations`（不覆盖已有值）；
   - NVIDIA 规格（`nvidia.com/gpu`）缺省时设置 `runtimeClassName: nvidia`；
   - Pod 路径按容器名读取 `overlay.nri.scclabs.dev/shm-size-percent.<container>`，当 `/dev/shm` `emptyDir{medium: Memory}` 的 `sizeLimit` 为空时按该容器注入后的 memory limit 百分比自动回填。
3. **RDMA**：在带 `spec.rdma` 的满卡规格且副本数 `>= 2` 的跨节点分布式负载上显式加 `workspace.scclabs.dev/rdma: "true"`，Webhook 才权威覆写注入扩展资源、`nodeSelector` 与 Multus/Spiderpool CNI 注解；全面禁止 `spec.hostNetwork: true` 与手写 CNI/Spiderpool 注解，单副本或非 RDMA 规格声明 `rdma=true` 会被拒绝。
4. **优先级与开源原生接入**：`profile=ai`（开启 Kueue）下按业务等级选择 `kp-*` PriorityClass；`profile=basic` 或 `instanceTypePolicy: Optional` 允许原生 `Deployment`/`Job` 与开源 `PyTorchJob`/`MPIJob`/`RayJob`/`JobSet`/`LeaderWorkerSet`/vLLM 手写 `resources`（受 `optionalGuardrails` 校验，建议配合 `Workspace.spec.quota` 限制资源；若存量 `Workspace` 已落库 `Strict`，切换时需在 CR 上显式改为 `Optional`）。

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

**Webhook 豁免**：`devbox.scclabs.dev/workload-role=helper` 的辅助 Pod 以及 `<ns>-build` 伴生构建命名空间不在注入范围内。

---

## Namespace 标签模型与存量 Namespace 护栏

`Workspace` 管理的 Namespace 会自动写入以下全部能力标签，存量 Namespace 也可独立按需启用：

| 标签 | 值 | 控制对象 | 写入方 |
| --- | --- | --- | --- |
| `workspace.scclabs.dev/name` | `<ws>` | 表示该 NS 由 `Workspace` 全量托管，用于归属与互斥 | `Workspace` 控制器 |
| `workspace.scclabs.dev/network-isolated` | `"true"` | 参与东西向隔离判定 | `NamespaceNetwork` 控制器 |
| `workspace.scclabs.dev/webhook-mutate` | `"true"` | 启用 2 个 Mutating Webhook（规格与默认队列注入） | `Workspace` / `NamespaceQueue` 控制器 / 管理员 |
| `workspace.scclabs.dev/security-policy` | `"enforce"` | 启用租户零信任 VAP（除 `workload-queue` 外的全部策略） | `Workspace` 控制器 / 管理员 |
| `workspace.scclabs.dev/kueue-managed` | `"true"` | 启用 `workload-queue-policy` VAP | `Workspace` / `NamespaceQueue` 控制器 / 管理员 |
| `workspace.scclabs.dev/default-queue` | `<queue>` | Webhook 零 CRD 查询读取的默认队列（如 `ondemand` / `spot`） | `Workspace` / `NamespaceQueue` 控制器 |
| `workspace.scclabs.dev/default-instance-type` | `<it>` | Webhook 零 CRD 查询读取的兜底规格（配置非空时写入） | `Workspace` / `NamespaceQueue` 控制器 |
| `workspace.scclabs.dev/instance-type-policy` | `Strict` / `Optional` | 规格强制策略（独立 `NamespaceQueue` 缺省补 `Optional`） | `Workspace` / `NamespaceQueue` 控制器 / 管理员 |
| `workspace.scclabs.dev/access-enabled` | `"true"` | 允许 `NamespaceAccess` 对该存量 NS 生效 | 集群管理员 |

为存量 Namespace 按需开启安全护栏时，**必须成对打标**（否则缺失 `instance-type-policy` 将按 `Strict` 要求所有 Pod 声明 `InstanceType`）：

```bash
kubectl label ns team-alpha \
  workspace.scclabs.dev/security-policy=enforce \
  workspace.scclabs.dev/instance-type-policy=Optional
```

需要 Webhook 注入或 Kueue 队列校验时，再分别追加 `workspace.scclabs.dev/webhook-mutate=true` 或 `workspace.scclabs.dev/kueue-managed=true`。

---

## 安全与准入边界

- **PSA 基线（`baseline`）**：租户 Namespace 的 `pod-security.kubernetes.io/{enforce,audit,warn}` 默认均为 `baseline`。DevBox 由宿主机 `overlay-nri` 完成无特权根盘组装，RDMA 节点须在 containerd `base_runtime_spec` 配置 `RLIMIT_MEMLOCK=-1` 取代 `CAP_IPC_LOCK`。
- **零信任 VAP（`enforceTenantSecurityPolicy`）**：
  - `tenant-policy` / `pod-hardening-policy` / `workload-hardening-policy` / `job-helper-policy` / `service-policy`：禁止 `hostNetwork`、特权容器、任意 `capabilities.add`（含 `IPC_LOCK`/`NET_ADMIN`）、`hostPath`、`hostPID`、`spec.nodeName`、0 卡 `nvidia` RuntimeClass、`NVIDIA_VISIBLE_DEVICES`、`emptyDir: Memory` 无 `sizeLimit`、`workspace.scclabs.dev/*` 污点容忍、Service `externalIPs`；同步保护 `overlay.nri.scclabs.dev/*`（非授信调用者不可创建或篡改），并将 `k8s.v1.cni.cncf.io/network-status` / `networks-status` 的 `UPDATE` 写入严格限定在 `admissionPolicy.cniStatusServiceAccounts` 白名单（禁止 `CREATE` 预填与租户篡改）。
  - `devbox-policy` / `devbox-hardening-policy`（`ai` 模式）：要求租户 NS 内的 `DevBox` 声明 `instance-type` 与 `queue-name`，`forbidDevBoxExplicitResources=true` 时拒绝手填 `spec.resources`，限制 `kueue.x-k8s.io/*` 仅放行 `queue-name`/`priority-class`，拦截池/系统污点容忍、MIG/RDMA 扩展资源与 `overlay.nri.scclabs.dev/*`。
  - `secret-policy`：防止非授信主体创建、篡改或删除带 `app.kubernetes.io/managed-by in ['workspace','devbox']` 标签的平台托管 Secret。
  - `namespace-label-guard`：限制仅 Manager SA、`clusterAdminGroups` 与 `clusterAdminUsers` 可变更 Namespace 上的 `workspace.scclabs.dev/*` 标签（信息性标签 `workspace.scclabs.dev/identity` 除外）。
  - `workspace-adopt-scope-policy`：仅集群管理员可设置 `Workspace.spec.adoptExistingNamespace=true`，阻止 Tier 1 平台管理员借此纳管非授权 Namespace。
  - `workspace-modular-scope-policy`：阻止 Tier 1 平台管理员将 `NamespaceNetwork`/`NamespaceQuota`/`NamespaceQueue`/`NamespaceAccess` 挂载到系统/保留/`*-build` 命名空间，或直接篡改/删除 `Workspace` Composite 托管的子 CR。
  - `workspace-platform-rb-scope-policy`：限制 Tier 1 平台管理员仅能在 `Workspace` 托管的 Namespace 内绑定身份命名空间的 SA。
  - `spot` 队列优先级双保险：`PodMutator`/`WorkloadMutator` 与 `tenant-policy`/`workload-queue-policy` VAP 均禁止在 `spot` 队列声明高优先级（`kp-infer-high`/`kp-devbox`/`kp-train`），缺省自动对齐 `kp-spot-opportunistic`。

---

## 分级身份与访问管理

### Tier 1：全局平台 / 跨 Workspace 管理员（仅集群管理员执行）

SA 位于 `workspace-managers`（`wsm-<subject>`，标签 `workspace.scclabs.dev/identity-tier: platform`），持有 `ClusterRole/workspace-platform-client` 与 `workspace-accounts` 中的 `Role/workspace-accounts-issuer`，并由 `Workspace` 控制器自动加入每个 Workspace NS 的 `workspace-platform-managers` 绑定。

可通过声明式原生 YAML（GitOps）或 `kubectl-ws` CLI 管理（`make build-cli` 生成 `bin/kubectl-ws`）：

```bash
# CLI 方式
kubectl ws platform create kubeport --issue --duration 720h -o platform.kubeconfig
kubectl ws platform list
kubectl ws platform revoke kubeport    # 删除重建 SA 换 UID，旧 Token 失效
kubectl ws platform suspend kubeport   # 移除 RBAC 绑定（立即 403，不使 JWT 失效）
kubectl ws platform resume kubeport
kubectl ws platform delete kubeport
```

声明式 YAML 示例：

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: wsm-kubeport
  namespace: workspace-managers
  labels:
    app.kubernetes.io/managed-by: workspace
    workspace.scclabs.dev/identity-tier: platform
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

签发：`kubectl -n workspace-managers create token wsm-kubeport --duration=720h`。

### Tier 2：单 Workspace / 存量 Namespace 使用者

支持两种管理方式（可共存，互不冲突）：

1. **声明式 `NamespaceAccess`（推荐，适用 Workspace NS 与 `access-enabled=true` 存量 NS）**：管理 `workspace-accounts/wsn-<ns>-<subject>`，配合原生 `TokenRequest` 签发短期凭据或 `kubectl ws access kubeconfig` 生成 kubeconfig：
   ```bash
   kubectl label ns team-alpha workspace.scclabs.dev/access-enabled=true
   SA=$(kubectl get nsacc team-alpha -o jsonpath='{.status.accounts[?(@.name=="alice")].serviceAccount}')
   kubectl -n workspace-accounts create token "$SA" --duration=24h
   kubectl ws access kubeconfig alice -n team-alpha --duration 24h -o alice.kubeconfig
   ```
2. **命令式 `kubectl ws access`（管理 `workspace-accounts/wsa-<ws>-<subject>`）**：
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

**安全注意事项**：

- `workspace-external-runner` 默认不含 `secrets` 读写（`rbac.externalAccessRoles.allowSecrets: false`），隔离 `<devbox>-hostkey` 与临时 `<commit>-registry` 凭据；需要管理业务 Secret 的主体请分配 `admin`，只读排障请分配 `view`。
- `suspend` 仅移除 RBAC 绑定（立即可返回 `403 Forbidden`），不吊销已签发 JWT；凭据疑似泄漏时必须执行 `revoke`（或递增 `NamespaceAccess` 的 `revokeNonce`）轮换 SA UID（受 `kube-apiserver` 约 10s JWT 认证缓存影响，已用过的旧 Token 约 10s 后彻底返回 `401 Unauthorized`；如需立即断权，先 `suspend` 或直接 `delete`）。
- CLI 创建的所有租户 `RoleBinding` 均携带 `app.kubernetes.io/managed-by=workspace` 与 `workspace.scclabs.dev/name=<ws>` 标签，以配合删除 `Workspace` 时的级联清理。
- 卸载 Helm Release（或同时关闭 `identity.enabled`、`rbac.externalAccessRoles.enabled`、`rbac.platformClient.enabled`）会删除 Helm 托管的身份命名空间及其中的全部 SA；如需跨卸载保留，请预建命名空间并设置 `identity.createNamespaces=false`。
