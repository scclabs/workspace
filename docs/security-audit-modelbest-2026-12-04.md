# Workspace 租户kubeconfig 安全与权限审计报告

| 项目 | 内容 |
| --- | --- |
| 审计日期 | 2026-12-04 |
| 集群 | `modelbest.kubeconfig` 指向的生产集群（Kubernetes v1.32.5） |
| 被审计身份 | `system:serviceaccount:workspace-accounts:wsa-modelbest-modelbest` |
| 默认命名空间 | `modelbest` |
| 授权范围 | 仅验证“租户 kubeconfig 能否越权访问其他资源 / 宿主机”，不进行任何持久化利用 |
| 审计方式 | RBAC 静态分析 + API 实测（SelfSubjectAccessReview / server dry-run / 最小化真实创建）+ 容器内只读探测 + 源码对照 |
| 视角说明 | 单租户视角（仅使用该租户 kubeconfig）。平台控制面、节点、其他 namespace 的配置未审计 |

## 1. 结论摘要

| 目标 | 结论 |
| --- | --- |
| 能否越权访问其他命名空间 / 集群级资源 | **否**。除 4 类只读目录资源外，所有跨 ns / 集群级敏感请求全部被拒绝 |
| 能否提权到集群管理员 | **否**。SA token 签发、Role/RoleBinding、`bind`/`escalate`、impersonation 全部拒绝 |
| 能否到达宿主机 | **当前被阻断**（device cgroup 挡住了块设备访问），但**纵深防御已接近失效**，容器内具备 root + SYS_ADMIN + 无 seccomp + 无 LSM 的逃逸前置条件 |

共 **7 个发现**：1 严重、1 高、3 中、1 待确认、1 信息项。其中 3.2 只验证到机制成立，未做端到端实证。

### 需要你确认的一件事

审计时在该 namespace 的 `jupyter-dev` 容器内发现**宿主机逃逸尝试的痕迹**（`mknod` 宿主机根盘节点 + 挂载点，详见 3.3）。这些痕迹**不是本次审计产生的**。同一时间段该 namespace 里还有另一轮命名为 `audit-tol` / `audit-tol2` 的测试（同样不是我创建的），时间与痕迹吻合，**大概率是团队内部的授权测试**。请确认；如果不是，按 3.3 的处置建议处理。

## 2. 有效权限清单

来源：`SelfSubjectRulesReview`（`modelbest` 与其他 ns 对比）。

### 2.1 本命名空间（`modelbest`）

| 类别 | 资源 | 权限 |
| --- | --- | --- |
| 工作负载 | pods / deployments / statefulsets / replicasets / jobs / cronjobs | 全部动词 |
| 交互 | `pods/exec`、`pods/attach`、`pods/portforward` | get / create |
| 凭据 | **secrets** | **全部动词（含读取）** |
| 存储 | pvc、configmaps、services | 全部动词 |
| 平台 CRD | devboxes、imgbuilds、sandboxes、sandboxclaims/templates/warmpools、rayjobs、mpijobs、pytorchjobs、trainjobs、jobsets、leaderworkersets | 全部动词 |

### 2.2 跨命名空间（集群级）

仅有 4 类**只读目录资源**，由 `workspace-external-catalog` ClusterRoleBinding 授予：

- `storage.k8s.io/storageclasses`
- `scheduling.k8s.io/priorityclasses`
- `trainer.kubeflow.org/clustertrainingruntimes`
- `workspace.scclabs.dev/instancetypes`

### 2.3 被明确拒绝的项（实测）

- 集群级：nodes、namespaces、pv、clusterroles、clusterrolebindings、crd、webhook 配置、apiservices、csr、`events -A` 等
- 其他 ns（kube-system / default / kube-public / workspace-accounts）：secrets、pods、sa、deployments 等
- 提权路径：`serviceaccounts/token`、roles、rolebindings、`bind`/`escalate`、impersonate、`pods/eviction`、`pods/binding`、`pods/ephemeralcontainers`
- 准入层（webhook `01-mpod` + ValidatingAdmissionPolicy `kp-workspace-tenant-policy`）：privileged、hostPID/hostIPC/hostNetwork、hostPath 及其他非白名单卷、hostPort、非 `IPC_LOCK` capability、seccomp/appArmor Unconfined、sysctl、`procMount=Unmasked`、`nodeName`、control-plane / 通配 / 平台池 toleration、`system-*` priorityClass

Pod 的 UPDATE 路径同样安全：不可变字段由 API server 拒绝，可变的 `tolerations` 由 VAP 兜底（实测仅能追加普通 toleration）。

## 3. 漏洞点汇总

### 3.1 【严重】DevBox 生成的 Pod 以 root + SYS_ADMIN + 无 seccomp 运行，租户可间接获得近特权容器

**现状**（`jupyter-dev` 实测）

| 项 | 实测值 | 含义 |
| --- | --- | --- |
| 运行用户 | `uid=0(root)`，`uid_map` 为单行 identity 映射 | 无 user namespace，容器 root 即宿主机 root UID |
| 有效 capability（`CapEff=0x82404fb` 解码） | `SYS_ADMIN`、`SYS_CHROOT`、`MKNOD`、`SETUID`、`SETGID`、`DAC_OVERRIDE`、`KILL`、`CHOWN`、`FOWNER`、`FSETID`、`NET_BIND_SERVICE`（`NET_RAW` 已被 drop） | `SYS_ADMIN` 被广泛视为“等价于 root 的宿主机访问” |
| seccomp | `Seccomp: 0`（Pod 级 `seccompProfile: Unconfined`） | 无任何系统调用过滤，内核漏洞利用面全开 |
| LSM | AppArmor 未生效（`/proc/self/attr/current` 返回 `Invalid argument`），无 SELinux | 无强制访问控制兜底 |
| 内核 | `5.15.0-94-generic`（2024-01） | 存在大量已知本地提权漏洞可利用 |
| 其他 | `/dev` 为可写 tmpfs，`mknod` 可用；`tracefs`/`debugfs` 可挂载且 `tracing_on=1`；宿主机 `dmesg` 可读；`unprivileged_userns_clone=1` | 攻击预备条件齐备，并可泄露宿主机内核日志 |

**当前阻断逃逸的两道防线**：cgroup v2 devices 控制器（块设备不可打开）、未共享宿主机命名空间与文件系统（无 hostPID / hostPath / 容器运行时 socket）。其中只有前者在本次探测中被实测。实测 `mknod` 创建的 `/tmp/sda2`（宿主机根盘 8:2）节点打开时返回 `Operation not permitted`，而 `/dev/nvidiactl` 可正常打开。

**为什么是问题**：webhook 明确禁止租户提交 `privileged` / `SYS_ADMIN` / `Unconfined seccomp`，但这些限制对 trusted controller（`devbox-system`）完全豁免，而 DevBox 的 `image` / `command` / `args` / `env` 完全由租户控制。结果是**租户通过 DevBox 间接得到了这些字段本要禁止的能力**，准入层的这条规则在 DevBox 路径上实际不生效。

本次**没有**实现逃逸：块设备被 device cgroup 挡住，也没有直接的宿主机入口。剩余风险是间接的：
- 内核本地提权。容器内无 seccomp、无 LSM、可挂载 `tracefs`/`debugfs`、持有 `SYS_ADMIN`，这些都会显著扩大可用漏洞的范围。节点内核版本的已知漏洞未在本次审计中评估。
- GPU 设备节点（`/dev/nvidia*`）按设计对容器可见，驱动漏洞会直接暴露宿主机。NVIDIA 容器运行时的配置本次无权限查看。
- device cgroup 的限制是容器运行时的默认行为，不是平台显式配置的防线；平台没有任何文档或配置把它当作安全边界。

**涉及代码**

- `charts/workspace/templates/admission/tenant-policy.yaml`：`not-trusted-controller`matchCondition 对 `devbox-system:` 整体豁免
- `internal/webhook/pod_webhook.go:144`：`isTrustedCallerWithPrefixes` 使 trusted 调用者跳过 `validateIncomingPod`
- DevBox controller 拼装 Pod spec 的代码（不在本仓库）

**修复建议**

1. DevBox controller 生成的 Pod 去掉 `SYS_ADMIN`（按实际需要逐项评估；`CHOWN`/`DAC_OVERRIDE`/`SETUID` 等可以保留），并使用 `RuntimeDefault` seccomp。
2. 如果 DevBox 确实需要部分特权，启用 **user namespace（`hostUsers: false`）+ AppArmor**，使容器 root 映射为宿主机非特权 UID。
3. 把“Pod 安全基线”从“调用者是否 trusted”改为“**Pod 实际字段**是否合规”：对 `devbox-system` 创建的 Pod 只豁免它必须修改的字段（`AnnotationTrustedWorkload` 已经有类似的 `isVerifiedPlatformServingPod` 精细化豁免机制，可以复用），而不是整体跳过校验。
4. 节点侧加固：启用 AppArmor，升级节点内核，关闭 `unprivileged_userns_clone`。

### 3.2 【高】DevBox 的 `spec.tolerations` 未受任何约束，可绕过 Pod 级 toleration 限制

**现状**

- `devbox-policy`（`charts/workspace/templates/admission/devbox-policy.yaml`）只校验 InstanceType、queue label、RDMA、元数据伪造、`spec.resources`，**对 `spec.tolerations` 没有任何规则**。
- 实测：带 `tolerations: [{key: node-role.kubernetes.io/control-plane, operator: Exists}]` 和通配 `{operator: Exists}` 的 DevBox 均被 API 接受（server dry-run）。
- 同样的 toleration 直接提交 Pod 会被 webhook 以 `toleration for "node-role.kubernetes.io/control-plane" is forbidden` 拒绝。
- `jupyter-dev` 证明 controller 会把 DevBox CR 的 `spec.tolerations` **原样复制**到 Pod。

**攻击路径**

租户 DevBox CR（含 control-plane toleration）→ `devbox-policy` 放行 → trusted controller 复制进 Pod → `tenant-policy` 对 trusted 调用者豁免 → Pod 可被调度到 control-plane / 系统节点池。

**验证状态**

- 已验证：CR 被接受；现有 DevBox → Pod 的 toleration 原样透传；`devbox-policy` 源码无 toleration 规则；`tenant-policy` 对 `devbox-system` 豁免。
- **未验证**：真实创建的 DevBox Pod 最终是否调度到 control-plane 节点。两次真实创建尝试都因 controller 无法拉取 `docker.io/library/busybox`（`ImageResolutionFailed`，出口网络超时）而没有生成 Pod，与安全控制无关。需用可达镜像再确认一次。
- 另：`spec.scheduling.affinity` 同样未受约束，可配合 toleration 强制调度。

**修复建议**

在 `devbox-policy.yaml` 中新增 validation，对非 trusted 调用者复用 `tenant-policy.yaml` 第 290–300 行的 toleration CEL 规则（禁止通配、control-plane、`workspace.scclabs.dev/*` 池、`CriticalAddonsOnly`）。

### 3.3 【待确认】`jupyter-dev` 容器内存在宿主机逃逸尝试痕迹

**证据**（只读取证，均在 `modelbest/jupyter-dev` 容器内）

| 路径 | 类型 / 属主 | 时间（UTC） | 含义 |
| --- | --- | --- | --- |
| `/tmp/sda2` | `brw-r--r-- root 8,2` | 2026-12-04 10:14:01 | 用 `mknod` 创建的宿主机根盘（sda2）设备节点 |
| `/tmp/hostmnt` | 空目录 | 2026-12-04 10:13:58 | 预建的宿主机根分区挂载点 |
| `/tmp/h`、`/tmp/t` | 空目录 / 已挂载 tmpfs | 2026-12-04 10:14:01 | 备用挂载点 |
| `/tmp/proc2` | 已挂载的 `proc` | 2026-12-04 10:14:35 | 二次挂载 proc（典型的 mount namespace 探测步骤） |
| `/tmp/dbg` + `/tmp/dbg/tracing` | 已挂载的 `debugfs` + `tracefs` | 2026-11-17 13:39（镜像/层时间戳，创建时间不可靠） | 内核调试接口 |

同 namespace 的 events 显示，同一窗口内（10:19–10:20 UTC）还有两个名为 `audit-tol` / `audit-tol2` 的 rootdisk PVC 被供应、一个 Pod `audit-tol2` 被 Kueue 准入。这些资源不是本次审计创建的，当前已不存在。

**评估**

- 操作者具备并使用了 `mknod` + `mount` 能力（tmpfs、proc、debugfs、tracefs 挂载均成功）。
- **宿主机根盘挂载没有成功的证据**：当前打开 `/tmp/sda2` 返回 `Operation not permitted`（device cgroup 阻断），`dmesg` 中没有 `sda2` 的挂载记录，`/tmp/hostmnt` 为空。注意这只能说明“现在不成功”，不能排除 10:14 当时的内核状态不同。
- 最可能的解释是同期的另一轮内部测试（命名同为 `audit-*`）。但也无法从容器内排除其他来源，因此列为待确认。

**处置建议**

1. 先确认这批痕迹和 `audit-tol*` 资源是否来自团队内部测试。
2. 如果是：无需按事件处理，直接做第 4 条。
3. 如果不是：删除并重建该 DevBox，轮换 `jupyter-dev-hostkey` 和 `workspace-registry-pull`，并检查该节点的主机审计日志。
4. 无论哪种情况，都应按 3.1 加固，使该类尝试在能力层面不可行。

### 3.4 【中】长效 Token（365 天）且只能 workspace 级吊销

**现状**

- kubeconfig 内嵌 JWT，`iat` 2026-12-04 09:38:13Z，`exp` 2027-12-04 09:38:13Z，有效期 **365 天**。
- 吊销粒度是 workspace 级：`kubectl-ws revoke` 通过删除并重建 SA、轮换 SA UID 使该 workspace 已签发的**全部** token 失效（见 `internal/cli/ws/cmd.go:407`）。无法只吊销泄露的那一个 token，只能让该 workspace 的所有成员凭据一起失效。
- `kubectl-ws` 目前没有自动轮换 / 刷新机制（按源码 grep `rotat|refresh` 的结果），token 一旦签发就在有效期内一直可用。
- 该 token 具备 `secrets` 读权限、`pods/exec`、以及创建任意 Pod / Job 的能力。

**修复建议**

- 缩短默认有效期（建议 ≤ 24h）。
- 在 `internal/cli/ws/service.go` 的 `ValidateDuration` 增加上限。
- 集群侧在 API server 配置 `--service-account-max-token-expiration` 设置硬上限（本次在仓库内未找到该参数的任何配置）。

### 3.5 【中】Pod 校验未覆盖的字段

以下字段 server dry-run 被准入，源码（`validateTenantPodTemplateSpec`，`internal/webhook/workload_webhook.go:802`）中均无对应规则：

| 字段 | 实测 | 风险 |
| --- | --- | --- |
| `securityContext.runAsUser: 0` | 准入 | 允许以 root 运行（本身是 baseline 允许项，但在无 user namespace 时等同宿主机 root UID） |
| `volumes[].projected.sources[].serviceAccountToken.expirationSeconds: 315360000` | 准入 | 可在容器内落盘一个 10 年期的 SA token；虽然只代表本 ns 的 SA，但会延长凭据泄露窗口 |
| `volumes[].ephemeral.volumeClaimTemplate` | 准入，且 `isAllowedVolume` 不递归校验 | generic ephemeral volume 可指定任意 StorageClass |
| `spec.hostAliases` | 准入 | 可篡改容器内域名解析（例如把 `metadata` 指向任意 IP），辅助 SSRF / 凭据诱导 |
| `spec.dnsPolicy: ClusterFirstWithHostNet` | 准入 | 低风险，信息项 |
| PVC `spec.volumeName` 任意指定 | server dry-run 准入 | 需确认能否绑定到不属于本 ns 的 PV（见 4. 待确认项） |

**修复建议**

- 对 `serviceAccountToken.expirationSeconds` 设上限（如 ≤ 1h）。
- `hostAliases` 禁止或限制目标网段。
- 评估是否要求 `runAsNonRoot: true`（PSA baseline 之上）。

### 3.6 【中】PVC 可使用任意 StorageClass（含 3 个 `local-path`）

**现状**：10 个 StorageClass 全部可在 PVC 中指定，包括 `local-nvme`、`local-path`、`shared-fs`（provisioner 均为 `rancher.io/local-path`）。`shared-fs` 的 `volumeBindingMode: Immediate`，意味着卷会被固定在 provisioner 当时所在的节点。

**风险**：local-path 卷的数据以普通目录形式存在于节点上的 provisioner 数据路径下（本集群的路径未验证，需管理员确认 `local-path` ConfigMap 中的 `nodePathMap`）。租户虽然无法通过 Pod 直接挂 hostPath，但可以通过 **真实创建 PVC + 写入大量数据** 做节点磁盘耗尽（DoS），或者借 3.1 的条件（若逃逸成功）直接访问同目录下其他租户的卷。建议为 workspace ns 增加 ResourceQuota 限制 `requests.storage`（当前 **没有 ResourceQuota 和 LimitRange**）。

### 3.7 【信息】信息泄露面

- Pod 的 `spec.nodeName` 可读（节点名内嵌节点 IP），即使没有 `nodes` 读权限也能得知节点命名规则和 IP 网段。
- 容器内可读宿主机 `dmesg`（含其他节点的 RBD 卷挂载记录，泄露存储拓扑），见 3.1。
- `kubectl api-versions` 可发现 91 个 API 组（cilium、spiderpool、cert-manager、victoriametrics 等），便于绘制攻击面。
- Workspace 默认 InstanceType 会给**未申请 GPU 的普通 Pod** 注入 `gpu-model=5090` + `rdma=true` 的 nodeSelector（实测 busybox Pod 被注入），非安全问题但会造成 GPU 节点资源占用与调度偏差。

## 4. 待确认项（本次未完成验证）

| 项 | 原因 | 建议验证方式 |
| --- | --- | --- |
| DevBox control-plane toleration 是否导致真实调度到 control-plane | controller 拉取 docker.io 超时 | 用内网可达镜像重新创建 DevBox 观察 `spec.nodeName` |
| PVC `spec.volumeName` 能否绑定其他 ns 的 PV | 需真实创建 PVC，会产生存储分配 | 创建指向已知 PV 名的 PVC，观察是否 Bound |
| `nvidia` RuntimeClass 是否带 user namespace / 是否特权运行时 | 无 `runtimeclasses` 读权限 | 集群管理员检查 `kubectl get runtimeclass nvidia -o yaml` |

## 5. 加固优先级

| 优先级 | 动作 | 对应问题 |
| --- | --- | --- |
| P0 | 确认 `jupyter-dev` 逃逸痕迹与 `audit-tol*` 资源是否为内部测试（如否则走 3.3 第 3 条） | 3.3 |
| P0 | DevBox Pod 去除 `SYS_ADMIN` + 启用 seccomp `RuntimeDefault` | 3.1 |
| P1 | `devbox-policy` 增加 toleration / affinity 约束 | 3.2 |
| P2 | Token 有效期缩短至 ≤ 24h | 3.4 |
| P2 | 补齐 `serviceAccountToken.expirationSeconds` 上限、`hostAliases` 限制 | 3.5 |
| P2 | workspace ns 增加 ResourceQuota / LimitRange | 3.6 |
| P3 | 节点侧：AppArmor、内核升级、关闭非特权 userns | 3.1 |
| P3 | 普通工作负载默认不落在 GPU 节点池（按需评估） | 3.7 |

## 6. 审计过程中产生的副作用与清理

所有操作均在 `modelbest` 命名空间内，清理后已核对无残留：

- server dry-run 探测（约 50 个 Pod / PVC / DevBox / Sandbox 清单）：无持久化。
- 真实创建 `pod/audit-upd`（带 `schedulingGate`，未调度到节点、未运行容器）共 3 次，用于 UPDATE 路径测试：已删除。Kueue 会为每次创建生成一个临时 Workload 对象，events 显示它们在 Pod 删除时已一并清理。
- 真实创建 `devbox/audit-dry-cptol` 两次（各供应过一个 RBD rootdisk PVC，均因镜像拉取失败未生成 Pod）：CR 已删除，PVC 已随 CR 回收。
- `jupyter-dev` 容器内一次 tmpfs 挂载探测（`/tmp/audit-mnt`）：已立即卸载，仅留下空目录 `/tmp/audit-mnt`。
- **未执行**：任何宿主机分区挂载、任何内核漏洞利用、任何跨 ns 写操作、任何凭据导出。
- 本地临时文件：`/tmp/k8s-audit-scripts/`、`/tmp/k8s-audit-pods/`（可删除）。

不属于本次审计、但在审计期间出现的资源：`audit-plain`（Pod，创建于约 10:16，审计开始时已存在，现已自行结束并被清理）、`audit-tol` / `audit-tol2`（DevBox + PVC）。
