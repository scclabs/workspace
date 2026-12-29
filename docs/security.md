# 工作负载接入、安全策略与身份管理

## 工作负载接入

在租户 Namespace 内提交 `Pod` / `Job` / `Deployment` / `StatefulSet`（以及按需启用的第三方 AI / DevBox 工作负载）：

1. **队列、优先级绑定与最大执行时长**：加标签 `kueue.x-k8s.io/queue-name: reserved | ondemand | spot`。启用 Webhook（`webhook.enabled=true`）时，`Workspace.spec.compute` 直接从**本地内存投影缓存**读取（零 APIServer GET；Kueue 准入核验、Secret 元数据校验与 CSI Mask PVC/PV 校验则按需通过带界 SIEVE / singleflight 缓存执行单对象 GET）：
   - 未声明队列的根工作负载与独立 `Pod` 自动注入有效默认队列（显式 `defaultQueue`，否则按 `reserved -> ondemand -> spot` 自动回退至首个已启用队列）；显式指定本 Workspace 未启用的 `kueue.x-k8s.io/queue-name`（含 `TrainJob.spec.podTemplateOverrides` 与模板级标签）将在 Webhook 准入阶段立即被拒绝；若关闭 Webhook（仅启用 VAP），则不会自动注入缺省队列，租户必须显式标注 `kueue.x-k8s.io/queue-name`；
   - 自动注入并**强制校验** `kueue.x-k8s.io/priority-class` 与队列严格绑定（`reserved -> ws-reserved`、`ondemand -> ws-ondemand`、`spot -> ws-spot`），Webhook 与 VAP（`tenant-policy` / `workload-queue-policy` / `kueue-workload-policy`）在 `CREATE`/`UPDATE` 双层拒绝跨队列冒用、篡改及改队列时清空该标签，且对 `Deployment`/`StatefulSet`/`DaemonSet` 同步写入 PodTemplate；
   - 按 `Workspace.spec.compute.{reserved,ondemand,spot}.maxExecutionTime`（回退 `compute.maxExecutionTime`）在省略 `kueue.x-k8s.io/max-exec-time-seconds` 时自动补齐默认值，并在 `CREATE`/`UPDATE` 时强制校验上限（禁止超出队列上限或非法值）；`tenant-policy` 在 Pod `UPDATE` 阶段锁定该标签与 `kueue.x-k8s.io/priority-class` 不可变；
   - `kueue.enabled=true` 时，队列准入采用两层与 CRD Schema 解耦的治理：核心 `batch/v1` 根 `Job`/`CronJob` 由 `workload-queue-policy` 在提交期快速校验；全部第三方与未来新增的 Kueue 工作负载（`JobSet`、Kubeflow Training/Trainer、`RayJob`/`RayCluster`、`LeaderWorkerSet` 及任意未来接入 Kueue 的 CRD）由通用 **`kueue-workload-policy`** 在 Kueue 标准化的 `kueue.x-k8s.io/Workload` 中间表示层统一校验 `spec.queueName`、`WorkloadPriorityClass` 匹配、`podSets[].template.spec.priorityClassName`（`spot -> ws-spot`、非 `spot` 禁用 `ws-spot`/`system-*`）、禁止预准入 VIP 池污点容忍度与受保护元数据伪造。同时，开启 `webhook.enabled=true` 时 `PodMutator` 在子 Pod 创建阶段实时核验同命名空间已 `Admitted` 的真实 `kueue.x-k8s.io/Workload` 及其属主 UID 链与分配的 `ResourceFlavor` 池容忍度并签发 `security.workspace.scclabs.dev/kueue-admitted: "true"` 印章（无需硬编码第三方 CRD 类型）；纯 VAP 模式（`webhook.enabled=false`）建议在 Kueue 侧按租户命名空间选择器开启 `manageJobsWithoutQueueName: true` 以防止无队列标签的第三方 CRD 绕过 Kueue。
2. **规格、多厂商 GPU、0-GPU 容器隔离与受控 MIG**：加标签 `workspace.scclabs.dev/instance-type: <it-name>`（仅支持 label；若物化后的 `Workspace.spec.compute.defaultInstanceType` 非空则可省略，否则 `Strict` 模式下必须显式指定）。Webhook（`/mutate-workspace-scclabs-dev-v1alpha1-workspace`、`/mutate-workload`（含 `deployments/scale`、`replicasets/scale`、`statefulsets/scale` 与 `leaderworkersets/scale`）与 `/mutate--v1-pod`（覆盖 `pods` `CREATE` 与 `pods/ephemeralcontainers` `UPDATE`））会自动：
   - **权威覆写**首个容器的 `requests`/`limits`（含 `cpu`/`memory`/GPU 扩展资源/`ephemeral-storage`），为非 sidecar InitContainer 补齐 CPU/内存，权威覆写 `nodeSelector` 冲突键并去重合并 `tolerations`；
   - **全容器 0-GPU 宿主机 GPU 逃逸隔离（S1）**：在所有模式（Strict / Optional / Adapter）下，对 Pod 内任意未声明正向 GPU 或受控 MIG 的 `Containers`、`InitContainers` 与 `EphemeralContainers` 无条件强制注入 `NVIDIA_VISIBLE_DEVICES=void`（并按多厂商加速卡表同步覆盖对应可见性变量），彻底杜绝副容器/临时容器读取镜像默认 `NVIDIA_VISIBLE_DEVICES=all` 窃取宿主机全卡；`tenant-policy` 允许显式 `NVIDIA_VISIBLE_DEVICES=void` 并封禁一切其他值与 `NVIDIA_MOUNT_DEVICES`；
   - **NVIDIA 与多厂商 RuntimeClass 区分**：仅当规格使用 `nvidia.com/gpu` 或受控 `nvidia.com/mig-*` 时在缺省时设置 `runtimeClassName: nvidia`；非 NVIDIA GPU（`amd.com/gpu`、`huawei.com/Ascend*` 等）使用默认空 `runtimeClassName`；
   - **受控 MIG 流程**：仅当 `gpu.allowMIGInstanceTypes: true` 且 `webhook.enabled=true` 时，管理员预置的 MIG `InstanceType` 才由 `PodMutator` 权威注入 `nvidia.com/mig-*` 并签发 `security.workspace.scclabs.dev/mig-granted: "true"` 印章；
   - **可选 `overlay-nri` `/dev/shm` 回填**：仅在 `integrations.overlayNRI.enabled=true` 时介入；
   - **可选 CSI 配置掩码（S4 加固）**：当开启 `integrations.juicefsMask.enabled=true` 或配置 `storage.csiConfigMasks` 时，`PodMutator` 剔除用户在掩码目标路径上的非平台卷挂载，并强制将只读掩码 `VolumeMount` 追加至 CSI PVC 挂载之后，防止挂载顺序覆盖绕过。
3. **RDMA（S7 加固）**：在带 `spec.rdma` 的满卡规格且副本数 `>= 2` 的跨节点分布式负载上显式加 `workspace.scclabs.dev/rdma: "true"`，Webhook 才权威覆写注入扩展资源、`nodeSelector` 与白名单 CNI 注解并签发 `security.workspace.scclabs.dev/cni-granted: "true"`；全面禁止 `spec.hostNetwork: true` 与手写 CNI 注解；`WorkloadMutator` 同步拦截 `deployments/scale`、`replicasets/scale`、`statefulsets/scale`（及 `leaderworkersets/scale`）防止准入后缩容至 1 副本绕过策略，属主链回溯每跳强制校验 `ownerRef.UID == obj.UID`。
4. **优先级与开源原生接入**：开启 Kueue 下按业务等级选择 `ws-*` PriorityClass（`ws-serving` / `ws-interactive` / `ws-batch` / `ws-spot`，由 Helm 静态渲染），并可通过 `Workspace.spec.compute.allowedPriorityClasses` 按需收窄单个 Workspace 允许选用的 `PriorityClass` 子集（由 Webhook 实时强制执行，需开启 `webhook.enabled=true`）；仅当显式选择 `instanceTypePolicy: Optional`（平台 `instanceTypes.defaultPolicy`、Namespace 标签或 `Workspace.spec.compute.instanceTypePolicy` 三处显式声明之一）才允许原生工作负载手写 `resources`（受 `optionalGuardrails` 与 `Workspace.spec.quota` 约束）；缺省即 `Strict`，必须在 `workspace.scclabs.dev/instance-type` 上选择目录中的实例规格。
5. **辅助服务与 `trusted-workload` 保护（S6）**：仅在 `CREATE` 且调用方位于 `trustedServiceAccountPrefixes` 时自动签发 `security.workspace.scclabs.dev/trusted-workload: "true"`，`UPDATE` 阶段严禁对存量租户工作负载隐式提权。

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
      priorityClassName: ws-batch
      restartPolicy: Never
      containers:
        - name: trainer
          image: nvcr.io/nvidia/pytorch:24.07-py3
          command: ["torchrun", "train.py"]
```

---

## Namespace 标签模型与存量 Namespace 护栏

`Workspace` 管理的租户 Namespace 会自动写入以下治理标签（不再通过 6 个已废弃的中继标签向 Webhook 传递队列/规格/超时参数——Webhook 直接读取本地内存投影缓存中的物化 `Workspace` CR）：

| 标签 | 值 | 控制对象 | 写入方 |
| --- | --- | --- | --- |
| `workspace.scclabs.dev/name` | `<ws>` | 表示该租户 NS 由 `Workspace` 全量托管，用于归属、互斥与本地缓存索引 | `Workspace` 控制器 |
| `workspace.scclabs.dev/shard` | `"0".."N-1"` | 水平分片确定性分片序号，驱动多副本 StatefulSet 服务端 `LabelSelector` 缓存切分 | `WorkspaceMutator` / `Workspace` 控制器 |
| `workspace.scclabs.dev/network-isolated` | `"true"` | 参与东西向隔离判定 | `Workspace` 控制器 |
| `workspace.scclabs.dev/webhook-mutate` | `"true"` | 启用 Mutating Webhook（只要 `enforceSecurityPolicy=true`、`spec.compute != nil` 或启用 Egress Proxy / CSI Mask 即自动打标，防止无 `compute` 租户绕过安全准入） | `Workspace` 控制器 / 管理员 |
| `workspace.scclabs.dev/security-policy` | `"enforce"` | 启用租户零信任 VAP（除 `workload-queue` 外的全部策略，含默认开启的 `image-policy`，可用 `admissionPolicy.imagePolicy.enabled=false` 单独关闭） | `Workspace` 控制器 / 管理员 |
| `workspace.scclabs.dev/queue-managed` | `"true"` | 标识该 Namespace 启用了 `spec.compute` 队列治理，`tenant-policy` 据此精确启用 `kueue.x-k8s.io/queue-name` 门控（解耦无 `compute` 租户安全准入） | `Workspace` 控制器 |
| `workspace.scclabs.dev/kueue-managed` | `"true"` | 启用 `workload-queue-policy` / `kueue-workload-policy` VAP 与 Kueue 命名空间选择器 | `Workspace` 控制器 / 管理员 |
| `workspace.scclabs.dev/instance-type-policy` | `Strict` / `Optional` | 规格强制策略（缺省 `Strict`，只有显式写 `Optional` 才关闭规格强制） | `Workspace` 控制器 / 管理员 |
| `workspace.scclabs.dev/egress-proxy-profile` | `<profile>` | 当 Workspace 启用 `injectProxy: true` 的 Egress Profile 时标记生效配置，驱动 `PodMutator` 注入代理环境变量 | `Workspace` 控制器 |
| `workspace.scclabs.dev/sync-shared` | `"true"` | 为独立 Namespace 开启共享资源与 CSI 掩码镜像同步 | `Workspace` 控制器 / 管理员 |
| `workspace.scclabs.dev/access-enabled` | `"true"` | 允许 Tier 1 对独立非 Workspace 命名空间管理原生 Tier 2 RoleBinding | 集群管理员 |

为存量 Namespace 按需开启安全护栏时，建议显式成对打标：

```bash
kubectl label ns team-alpha \
  workspace.scclabs.dev/security-policy=enforce \
  workspace.scclabs.dev/instance-type-policy=Strict
```

`instance-type-policy` 缺省即为 `Strict`：仅当存量原生工作负载确实无法改用实例规格时，才显式写 `=Optional`（此时 `optionalGuardrails` 成为唯一资源护栏），并在发布记录中登记这一显式退出。

需要 Webhook 注入或 Kueue 队列校验时，再分别追加 `workspace.scclabs.dev/webhook-mutate=true` 或 `workspace.scclabs.dev/queue-managed=true` / `workspace.scclabs.dev/kueue-managed=true`。

**已知限制（`Strict` 只挡「未声明规格」，不挡伪造规格）**：`tenant-policy` 的 Strict 分支只校验 `workspace.scclabs.dev/instance-type` 标签**存在且非空**，并禁止 Pod 级 `spec.resources`；标签**取值**是否真实存在于 `InstanceType` 目录，以及**容器级** GPU/加速卡资源是否与该规格一致，仅由 `webhook.enabled=true` 时的 `PodMutator` / `WorkloadMutator` 权威校验并覆写。因此默认 `webhook.enabled=false` 的部署下，租户仍可用任意标签值 + 容器级 `nvidia.com/gpu` 请求绕过目录与 GPU 计量。要求「目录是唯一入口」的部署必须开启 `webhook.enabled=true`，并保持 `admissionPolicy.enforceTenantSecurityPolicy=true` 与 `failurePolicy=Fail`（否则准入可被绕过）。纳管既有 Namespace（`adoptExistingNamespace: true`）而未显式声明 `spec.compute.instanceTypePolicy` 时，控制器仍投影 `instance-type-policy=Optional`（棕地兼容），需要规格强制必须在 `Workspace` 上显式写 `Strict`。

**纳管既有 Namespace 的准入层（`adoptExistingNamespace: true`）**：纳管**不是**安全豁免。未显式声明 `spec.enforceSecurityPolicy` 时，纳管 Namespace 与托管 Namespace 一样投影 `workspace.scclabs.dev/security-policy=enforce`（据此绑定 `tenant-policy`、`config-env-policy`、`job-helper-policy`、`pod-hardening-policy`、`secret-policy`、`httproute-policy` 等租户零信任策略族）与 `webhook-mutate=true`；PSA 三层按「**只补齐未声明的键**」投影（平台 `podSecurity` 默认 `enforce`/`audit`/`warn` 均为 `baseline`）——Namespace 自身已声明的键原样保留（含显式 `enforce: privileged`，这是 Namespace 创建方自己的宣告，纳管不改写），未声明的键一律补上，因此**纳管后 `enforce` 必然存在**（`enforce` 才是拒收开关，只有 `audit`/`warn` 这类纯提示级别不构成「已自行声明」，前缀下与三层无关的键同样既不算声明也不被改写）。纳管保留的例外只有两条：`instanceTypePolicy` 在未显式声明时投影 `Optional`（见上条已知限制），`syncSharedResources` 缺省关闭。棕地工作负载暂时无法满足租户准入门槛时，由集群管理员在该 `Workspace` 上显式写 `spec.enforceSecurityPolicy: false` 退出（`adopt-scope-policy` VAP 拦截非集群管理员设置为 `false`）；此时同时停止投影 PSA 三层——命名空间自身声明过的键原样保留，而当初只由控制器投影过的键会随字段所有权释放回到集群默认 PSA 级别（即纳管前状态，不会残留一个「谁都没在维护」的 `baseline` 标签）。**已知限制（PSA 所有权）**：能更新该 Namespace 的主体始终可以自行声明（或改写）PSA 级别，控制器的策略是「不改写已声明的键」，因此纳管 Namespace 的 PSA 级别最终由能写该 Namespace 的实体与控制器共同决定——平台若要无条件强制，应对该 Namespace 收回标签写权限，或改用集群级 PSA 配置等不依赖 Namespace 标签的强制手段。**升级影响**：投影标签在下一次完整 reconcile（升级重启控制器即触发，不依赖任何 spec 变更）时校正，因此存量纳管 `Workspace` 会在升级后首次 reconcile 即被收紧，无法满足准入的工作负载可能在下一次滚动/重启时被拒绝（`403`）。注意阶段短路（`stageShortCircuit`）开启时，若控制器未重启且 digest 未变，Namespace 阶段可能被跳过，此时仅标签被带外改动（例如有人手工删掉投影的 `enforce`）不会立刻被补回，需等下一次完整 reconcile。

**已知限制（成员管理员仍可读到命名空间内的全部 Secret）**：`project-member-admin` 需要 `secrets` 全动词以管理租户自有凭据，而 Kubernetes RBAC 只能按**精确** `resourceNames` 白名单授权，无法表达「仅限本租户创建的 Secret」；VAP 的 `operations` 也不支持 `GET`/`LIST`，且无法过滤 `list` 响应内容。因此 `secret-policy` 只能阻断对平台 Secret 的**写入/删改**（`app.kubernetes.io/managed-by` 命中 `admissionPolicy.protectedManagedBy`、`workspace.scclabs.dev/platform-secret: "true"`、保留名/前缀/后缀），**读权限没有任何准入护栏**。在开启 `platform.config.sharedResources.secrets`（共享 Secret 镜像）或 `registry.enabled=true`（Harbor 拉取密钥）的部署中，命名空间内具备 `secrets` 读权的成员管理员——以及显式开启 `rbac.externalAccessRoles.allowSecrets=true` 时的 Tier 2 runner——可以读到平台下发到该命名空间的凭据。要求凭据不外泄的部署应避免向租户命名空间投放长期凭据（改为平台侧引用或外部密钥管理），或对成员角色剥离 `secrets` 读权并改用最小权限角色。

**已知限制（交互式访问的粒度）**：`rbac.allowMemberPodExec` / `rbac.allowRunnerPodExec` 是命名空间级开关，开启后即可进入该命名空间内**任意** Pod（含平台注入的 sidecar、共享资源同步容器与其他租户的进程），无法按 Pod 或容器白名单收窄。默认值已为 `false`；只在单租户命名空间按需开启，共享多租户命名空间请改用 SSH 等受控通道。

`Workspace.spec.namespaceMetadata` 支持向托管 Namespace 合并业务自定义标签/注解（各最多 32 项），CRD CEL 拒绝核心保留前缀（`workspace.scclabs.dev/*`、`*.workspace.scclabs.dev/*`、`pod-security.kubernetes.io/*`、`kubernetes.io/*`、`*.kubernetes.io/*`、`k8s.io/*`、`*.k8s.io/*`、`kueue.x-k8s.io/*`），控制器并叠加校验 `workspace-platform` 中配置的 `security.protectedMetadataPrefixes`。

---

## 安全与准入边界

- **PSA 基线（`baseline`）**：租户 Namespace 的 `pod-security.kubernetes.io/{enforce,audit,warn}` 默认均为 `baseline`。RDMA 节点须在 containerd `base_runtime_spec` 配置 `RLIMIT_MEMLOCK=-1` 取代 `CAP_IPC_LOCK`。
- **Tier 0 / Tier 1 / Tier 2 严格权限分离**：
  - `InstanceType`、`ResourcePool` 与 `WorkspaceTemplate` 为 Tier 0（集群管理员）独占可写目录，`ClusterRole/workspace-platform-client`（Tier 1）仅授予 `get`/`list`/`watch` 只读权限；
  - `workspace-edit` 与 `workspace-external-runner` 的 `pods/exec`/`attach`/`portforward` **默认全部关闭**（`rbac.allowMemberPodExec: false`，`rbac.allowRunnerPodExec` 缺省继承前者），需要交互式 shell/隧道时必须逐集群显式开启（`--set rbac.allowMemberPodExec=true` / `--set rbac.allowRunnerPodExec=true`）。原因是该权限可进入命名空间内**任一** Pod（含平台注入的 sidecar 与其他租户进程），不能作为默认值；
  - `manager-role` 默认关闭跨命名空间 `secrets` 写权限，按需裁剪 `cilium.io` 与 `k8s.cni.cncf.io` RBAC；独立 Webhook Deployment 使用专属只读 `ServiceAccount`（`<fullname>-webhook`）与零写动词 `ClusterRole`，绝不复用控制器高权 SA。
- **Helm 全标量 + 列表严格 CEL 净化（S9）**：`_helpers.tpl` 通过 `workspace.celQuote`、`workspace.validateDNS1123Label`/`Subdomain` 与 `workspace.celStringList`，对所有插入 CEL 的列表参数及标量参数执行渲染期白名单校验，杜绝 CEL 模板注入。
- **VAP 纵深防御保留/证书 Secret 保护（S3）**：即便 `webhook.enabled=false`，`tenant-policy` 在 Pod 准入层直接阻断包括 `devbox-system` 在内的一切非全局受信任调用方通过 `volumes[].secret`、`volumes[].projected`、`env[].valueFrom.secretKeyRef` 与 `envFrom[].secretRef` 引用 `admissionPolicy.reservedSecretNames`（托管拉取密钥仍允许通过 `imagePullSecrets` 使用），并全路径（含 `imagePullSecrets`）拦截 `workspace-platform`、`reservedSecretPrefixes`、Harbor 管理员 Secret 以及 `*-{webhook-server-cert,metrics-server-cert,hostkey,credentials,registry}` 后缀 Secret（`DevBox` 控制器仅允许在归属自身的 `DevBox` Pod 上以 Secret Volume 挂载自身 `<devbox>-hostkey`）。
- **删除中对象 Finalizer 绕过封堵（SEC-01）**：全部 VAP 与 `MutatingWebhookConfiguration` 严禁无条件跳过 `has(object.metadata.deletionTimestamp)`，仅对主资源上 `spec`/`data`/`labels`/`annotations` 100% 未变更的纯 Finalizer 清理 UPDATE 豁免（`pods/ephemeralcontainers` 与 `pods/resize` 永不跳过）。
- **防删锁、安全策略与模板防篡改（S5 / SEC-01 / SEC-03 / SEC-06 / SEC-08 / SEC-11 / SEC-17）**：`<fullname>-workspace-deletion-guard` 禁止含 GC 在内的非 Manager 删除；`<fullname>-platform-rb-scope-policy` 与 `<fullname>-adopt-scope-policy` 拦截除 `managerSA`、`clusterAdminGroups` 与 `clusterAdminUsers` 外的一切非 Tier 0 调用方，禁止设置 `spec.adoptExistingNamespace=true`、`spec.enforceSecurityPolicy=false`、`spec.registry.allowAdopt=true`、`spec.registry.deletionPolicy=Delete`、篡改 `metadata.ownerReferences` / `workspace.scclabs.dev/shard` / `template-applied` / `frozen-role-ref` / `workspace.scclabs.dev/name` 归属标签、削弱 `deletionProtection` 或解除已有 Workspace 的东西向隔离（`spec.network.isolateCrossWorkspace` 由 `true`/缺省改为 `false`，含把缺省 `spec.network` 改为显式退出——隔离只可由平台管理员开启，解除需集群管理员）。
- **东西向隔离棘轮的范围（残余风险）**：上述棘轮只看 `spec`，且按平台默认语义（缺省 `spec.network` 即投影默认隔离）判定，因此它封堵的是“把 `isolateCrossWorkspace` 写成 `false`”这类显式降级。两处不在其覆盖范围内，需在选型与审计时知情：
  - 部署显式恢复遗留的 `network.omitSpecPolicy: disabled`（见 [crd.md](./crd.md)，不推荐）时，缺省 `spec.network` 本身即“不投影任何网络资源”，平台管理员**删除整个 `spec.network` 块**即可使已有 Workspace 失去隔离且不触发 VAP——该模式下集群范围的东西向隔离保障已由平台配置放弃，VAP 无法感知运行时配置，故不在此棘轮内；
  - `spec.network.ingressAllowNamespaces` / `egressAllowNamespaces` 仍可由平台管理员按需增删，逐对放开受控访问是设计用途（非“整体解除隔离”），同样不被棘轮拦截。
- **零信任 VAP 总览（均按 `workspace.resourceName` 命名，支持多 Release 安装；按四层与第三方 CRD Schema 解耦设计）**：
  - `tenant-policy` / `job-helper-policy`（核心 `batch/v1` 与 `apps/v1`，含 `cronjobs` `spec.jobTemplate.metadata`、Kueue 准入追踪标签与 CNI 前缀拦截） / `config-env-policy`（按多厂商规则动态封禁 NVIDIA/AMD/昇腾加速卡设备环境变量） / `pod-hardening-policy` / `workload-hardening-policy` / `service-policy`：覆盖 PSS Baseline、无条件 `hostNetwork` 禁用、`runtimeClassName: nvidia` 下全容器（含 `ephemeralContainers`）0-GPU 强制隔离、动态 `gpu.vendorRules`（`resourcePrefix`/`voidIsolationEnvs`）映射、保留/证书 Secret 拦截、`pods/resize` 禁用、`ephemeralContainers` `hostPort` 禁用与受控 MIG/RDMA/Kueue（`security.workspace.scclabs.dev/kueue-admitted`）印章。启用 `integrations.devbox.enabled=true` 时，**不再**将 `devbox-system` 加入全局 `trustedServiceAccountPrefixes`（消除 confused-deputy 风险），而是由 `tenant-policy`、`pod-hardening-policy`、`secret-policy`、`httproute-policy` 与 `PodMutator` 直接在 Pod/Secret/HTTPRoute 层对 `DevBox` 属主资源施加最小定向放行（自身 `<box>-rootdisk`/`-docker`/`-hostkey`、9 个 PSS Baseline POSIX capabilities、`net.ipv4.ping_group_range`、`devbox-init` 平台初始化容器、NRI 注解与 `DevBoxCommit` helper Job），从而无需维护与 DevBox CRD 字段紧耦合的专属 CR VAP。
  - `workload-queue-policy` 与 **`kueue-workload-policy`**：`workload-queue-policy` 对核心 `batch/v1` 根 `Job`/`CronJob` 做提交期快速校验；`kueue-workload-policy` 作用于 Kueue 标准化中间表示 `kueue.x-k8s.io/Workload`（覆盖全部现有及未来接入 Kueue 的第三方工作负载 CRD），统一校验非空 `spec.queueName`、`WorkloadPriorityClass` 绑定、`podSets[].template.spec.priorityClassName`、禁止预准入 VIP 池容忍度与受保护元数据伪造。
  - `image-policy` / `workload-image-policy`（`admissionPolicy.imagePolicy.enabled` 默认 `true`）：直接覆盖所有租户 Pod（含 `DevBox`、Training、Inference 及任意未来 CRD 控制器创建的 Pod，启用 DevBox 时仅对 `DevBox` Pod 的 `devbox-init` 平台 initContainer 豁免租户 `allowedRegistries`，主容器与所有容器标签规范照常强制）与核心 `apps/v1`/`batch/v1` 工作负载；无尾斜杠仓库主机名强制 `/` 边界防止端口拼接绕过，强制合法非 `:latest` 标签（拒绝空仓库名 `:v1`）或严格 `@sha256:[0-9a-f]{64}` 摘要。**默认只保证标签规范，不保证仓库来源**：`allowedRegistries` 缺省为空（仓库白名单只能由站点按需填充，占位默认值要么过宽成为虚假保障、要么过窄导致升级即全量拦截），因此默认配置下仍可拉取任意仓库中带明确 tag 的镜像；需要来源约束的部署必须显式填充该列表。标签规范是唯一无需站点配置即可生效的镜像控制，故翻转为默认开启（`enabled=false` 可整体关闭，灰度期可用 `actions={Warn,Audit}` 先只告警）；该姿态可由 `kubectl-ws doctor` 从集群实况识别，且识别的是集群**实际执行**的姿态而非策略对象内容：策略带标签校验但 binding 仅 `{Warn,Audit}`、binding 缺失、只渲染了仓库白名单、以及完全未部署镜像策略，均判为 WARN 并指名策略，只有校验存在且 binding 含 `Deny` 才判为 PASS。
  - `<fullname>-httproute-policy`（`integrations.gatewayAPI.enabled=true` 时必填网关与域名，覆盖全部 `apiVersions: ["*"]` 并支持可选 `httprouteSectionNames` 白名单）：校验租户 `spec.hostnames` 严格匹配 `*.<ns>.<domain>` 或单级合法 DNS 标签 `<label>.<ns>.<domain>` 并限定 `parentRefs` 指向平台 Gateway；对全部非全局受信任调用方（含 `devbox-system`）校验 `auth.scclabs.dev/secret` 注解不得引用保留/平台 Secret；启用 `integrations.devbox.enabled=true` 时定向放行 `devbox-system` 发布的单级 `<port>-<box>-<ns>-<hash>.<domain>` 域名格式（仍须绑定命名空间与平台 Gateway）。
  - `namespace-label-guard`：限制仅 Manager SA、`clusterAdminGroups` 与 `clusterAdminUsers` 可变更 Namespace 上的 `workspace.scclabs.dev/*`、`pod-security.kubernetes.io/*` 及配置的 `exemptNamespaceLabelKeys` 标签。
  - `agent-guard-policy` 与 `agent-apf`：配合 `Workspace.spec.agentAccess`（`Disabled` / `ReadOnly` / `Runner`）为交互式开发机/AI Agent 提供命名空间内受控访问。控制器按需托管 `ws-agent-view`（绑定 `workspace-view`）与 `ws-agent-runner`（绑定 `workspace-agent-runner`，零 `secrets`、零 `pods/exec`、零 PVC 写删、零 `deletecollection`，且在集成角色中仅聚合只读权限），`PodMutator` 仅对受信任控制器挂载了允许 Agent SA 的 Pod（以及启用 `integrations.inference.enabled=true` 时经校验的纯 CPU Dedicated EPP Pod）签发 `security.workspace.scclabs.dev/agent-kubeapi=true` 标签并由伴生网络策略 `namespace-agent-kubeapi` 仅向该 Pod 放通 `kube-apiserver`（443/6443）；`WorkloadMutator`/`PodMutator` 对 `ws-agent-runner` 创建的对象自动注入 `workspace.scclabs.dev/agent-owner-pod=<callerPod>` 并优先路由至非 `reserved` 弹性队列；`agent-guard-policy` 阻断 `ws-agent-runner` 修改/删除平台托管对象与 `*-rootdisk`/`*-docker` PVC、禁止 `StatefulSet.spec.volumeClaimTemplates` 及 PVC 克隆受管磁盘、限制跨 Pod 篡改（含 `Service`/`ConfigMap` 与 PodTemplate 标签一致性）、封死子 Pod SA/Token 传播并限制单对象副本/并发上限；所有命名空间内 Agent SA 默认受 Kubernetes 内置 `service-accounts` `FlowSchema`（`ByUser` / `workload-low`）按用户隔离，高负载命名空间还可按需开启 `admissionPolicy.agentAPF.enabled=true` + `namespaces` 施加更严格的专属 `PriorityLevelConfiguration`。同时 `reservedSecretSuffixesCEL` 覆盖 `-registry` 后缀（叠加 `protectedManagedBy` 保护 DevBox 托管的 `*-port-*-auth` 及 `devbox-commit-*` Secret），`tenant-policy`/`job-helper-policy`/`secret-policy` 禁止非受信任调用方引用 `ws-agent-*` SA 或挂载/克隆受管 PVC（默认 `*-rootdisk`/`*-docker`，可通过 `admissionPolicy.protectedPVCSuffixes` 声明式扩展）。

### 外部与兄弟项目零代码接入指南（Thin-Operator 契约）

SCCLabs 兄弟项目与第三方开源算子（Spark Operator、Argo Workflows、KServe、Volcano 等）遵循统一的**标准开源 Thin-Operator 风格**接入 `workspace`：

1. **外部 / 兄弟项目自身不内置租户安全面**：
   - 不维护租户聚合 `ClusterRole`、租户 `NetworkPolicy`/`CiliumNetworkPolicy`、租户安全 `ValidatingAdmissionPolicy` 或镜像仓库白名单校验（全部由 `workspace` 单一真相源统一兜底，避免双策略冲突或原生 `0.0.0.0/0` NetworkPolicy 绕过 Cilium 出口封禁）；
   - 仅保留自身控制器最小权限 SA 与业务正确性校验；创建的子 Pod / 工作负载保持标准 PSS Baseline（禁止 `hostNetwork` / `privileged` / 未隔离的 0-GPU 容器），并将用户在 CR 上声明的 `workspace.scclabs.dev/instance-type`、`kueue.x-k8s.io/queue-name` 等标签透明传递到下游 PodTemplate。
2. **在 `workspace` 的 `values.yaml` 声明式三步接入（零代码改动）**：
   - **RBAC 聚合**：在 `rbac.extraAggregatedRoles` 中按项目分组声明 `editRules`/`viewRules`/`catalogRules`（`runnerRules` 默认继承 `editRules` 并自动剔除 `deletecollection`，`agentViewRules` 默认继承 `viewRules`）；Helm 渲染期强制拒绝 `*` 通配符、`rbac`/`crd`/`admission`/`cilium`/`cni` 组、核心敏感资源（`secrets`/`nodes`/`namespaces`/`serviceaccounts`/`pods/exec` 等）、`networkpolicies`、`workspace.scclabs.dev` 写权限与 `kueue.x-k8s.io` 写权限；
   - **控制器信任与元数据/PVC 保护**：按需配置 `admissionPolicy.extraTrustedControllerNamespaces`（允许外部控制器为下级资源设置 `ownerReferences` 与传播标签，但不加入全局 `trustedServiceAccountPrefixes`，确保子 Pod 仍 100% 经过 `tenant-policy` 与 `image-policy`）、`admissionPolicy.controllerOwnedMetadataPrefixes`、`admissionPolicy.protectedPodAnnotationPrefixes`、`admissionPolicy.protectedPVCSuffixes`、`admissionPolicy.protectedManagedBy` 与 `admissionPolicy.reservedSecretNames`/`reservedSecretPrefixes`；
   - **网络边界**：按需在 `platform.config.network.globalIngressAllowNamespaces` / `allowedEgressNamespaces` 放行控制器与租户 Pod 的受控通信路径。

---

## 分级身份与访问管理

### Tier 1：全局平台 / 跨 Workspace 管理员（仅集群管理员执行）

SA 位于 `workspace-managers`（`wsm-<subject>`，标签 `workspace.scclabs.dev/identity-tier: platform` 与 `app.kubernetes.io/managed-by: workspace`），持有 `ClusterRole/workspace-platform-client`（对 `InstanceType`/`ResourcePool`/`WorkspaceTemplate` 为只读）与 `workspace-accounts` 中的 `Role/workspace-accounts-issuer`，并由 `Workspace` 控制器自动加入每个 Workspace NS 的 `workspace-platform-managers` 绑定。

```bash
# CLI 方式（纯 client-go，零 controller-runtime 依赖）
kubectl ws platform create platform-ops --issue --duration 720h -o platform.kubeconfig
kubectl ws platform kubeconfig platform-ops --duration 24h -o platform.kubeconfig
kubectl ws platform list
kubectl ws platform revoke platform-ops    # 吊销旧 Token（轮换 UID，旧 JWT 立即失效）
kubectl ws platform suspend platform-ops   # 暂停：移除 RBAC 绑定 + 轮换 UID（旧 JWT 立即失效）
kubectl ws platform resume platform-ops    # 恢复绑定（不恢复已吊销的旧令牌）
kubectl ws platform delete platform-ops
```

### Tier 2：单 Workspace 使用者（零 CRD 原生方案）

通过纯 `client-go` 的 `pkg/access` Go SDK 与 `kubectl ws access -w <workspace>`（或 `-n <namespace>`）直接编排 `workspace-accounts/wsa-<ws>-<subject>` `ServiceAccount`、OIDC `User`/`Group` `RoleBinding`（自动打标 `workspace.scclabs.dev/granted-by-tier: platform`）与 `TokenRequest`（所有签发入口统一调用 `pkg/access.Client.CreateToken` 强制执行到期时间钳位与 `managed-by=workspace` 归属校验）：

```bash
# 角色可选 runner（默认，workspace-external-runner）| admin（workspace-admin）| edit（workspace-edit）| view（workspace-view）
kubectl ws access create alice -w team-llm --role runner --issue --duration 720h -o alice.kubeconfig
kubectl ws access create bob -n team-llm --role edit --ttl 24h
kubectl ws access create alice@example.com -w team-llm --kind User --role admin --expires-at 2027-01-01T00:00:00Z
kubectl ws access kubeconfig alice -w team-llm --duration 24h -o alice.kubeconfig
kubectl ws access list -w team-llm
kubectl ws access set-role alice -w team-llm --role view
kubectl ws access exec alice -w team-llm -- kubectl get pods   # 15m 短期临时 kubeconfig 会话（0700/0600，退出即销毁；上限 4h）
kubectl ws access revoke alice -w team-llm                     # 吊销 Token（轮换 UID，旧 JWT 立即失效）
kubectl ws access suspend alice -w team-llm                    # 暂停：移除 RoleBinding + 轮换 UID（旧 JWT 立即失效）
kubectl ws access resume alice -w team-llm                     # 恢复 RoleBinding（冻结状态仍为冻结；需重新签发凭据）
kubectl ws access delete alice -w team-llm
```

### `kubectl-ws` 运维与诊断命令

```bash
kubectl ws capacity                              # 查看集群各 ResourcePool 与硬件族 GPU 总量/已分配/空闲/热备/可回收 Spot
kubectl ws status                                # 汇总列出全部 Workspace 阶段、队列、GPU 与到期状态
kubectl ws status team-llm                       # 查看单个 Workspace 的阶段、暂停/过期、Cohort、队列、已分配 GPU 与 Conditions
kubectl ws doctor [team-llm | -n <ns>]           # 按需能力感知的只读诊断（未启用组件显示 SKIP）
kubectl ws simulate --workspace team-llm --gpu-model 5090 --guaranteed 16
                                                 # 只读 What-If 容量模拟（零写入）
kubectl ws dry-run -f job.yaml -n team-llm       # Server-Side DryRun 走完 Webhook + VAP，打印归一化注入 diff 或拒绝原因
kubectl ws audit [--format table|json|yaml|csv]  # 导出合规台账（权限不足/API 错误显式返回非零退出码）
kubectl ws suspend [team-llm | -n <ns>]          # 暂停 Workspace（Hold）；追加 --drain 使用 HoldAndDrain
kubectl ws resume [team-llm | -n <ns>]           # 恢复已暂停的 Workspace
kubectl ws version                               # 打印 kubectl-ws 版本与构建信息
kubectl ws completion zsh                        # 生成 bash / zsh / fish / powershell 自动补全脚本
```

**安全注意事项**：

- `workspace-external-runner` 默认不含 `secrets` 读写（`rbac.externalAccessRoles.allowSecrets: false`），且其 `pods/exec`/`attach`/`portforward` 默认关闭，可通过 `rbac.allowRunnerPodExec` 独立收口。
- `pkg/access.Client.CreateToken` 严格校验目标 SA 归属（拒绝 `default` 或非受管 SA），并将签发 TTL 自动钳位至 `min(requestedTTL, maxTokenTTL, accountExpiresAt - now)`，已过期或已冻结账户一律拒绝签发。
- `kubectl-ws` 导出 kubeconfig 文件时通过同目录 `0600` 临时文件写入并原子替换目标路径，避免并发读写或残留明文凭据。签发类命令（`platform create/kubeconfig`、`access create/kubeconfig`）不再默认把 kubeconfig 打到标准输出：必须显式给出 `--output/-o <path>`（`0600` 落盘）或显式 `--stdout`（打印并在 stderr 告警），否则在任何写入、打印、创建账户或签发 token 之前就以非零退出码拒绝。选择 `--stdout` 时会在 stderr 打印醒目告警——终端回滚、shell history、屏幕共享与 CI 日志都可能留存其中的 bearer token。
- 签发的 kubeconfig 不继承源 kubeconfig 的 `insecure-skip-tls-verify`。若当前 `--kubeconfig` 声明了 `insecure-skip-tls-verify: true`，签发会被拒绝（错误提示给出两条出路），因为产物里的 bearer token 会经一条客户端不认证服务端的连接传输，可被网络中间人截获；确需如此时用显式开关 `--insecure-skip-tls-verify`（`platform create/kubeconfig`、`access create/kubeconfig`、`access exec` 均支持），产物才写入该字段，同时在 stderr 告警。源 kubeconfig 带 CA 数据（默认）时产物照常校验证书；源无 CA 但不关闭校验（托管集群前置公信 CA）时行为不变，仍视为可校验。
- 上述拒绝都是前置校验：在创建账户与签发 `TokenRequest` 之前执行，因此被拒的那次调用不会留下 ServiceAccount、RoleBinding 或任何有效 token。除「两者都未给」外，`--stdout` 与 `--output/-o` 同时给出、以及 `-o` 指向已有目录或不可写路径，也在这一步就被拒绝——目标可行性会真去探测（父目录可否创建、临时文件可否落盘、目标是否为目录），以免 token 签发出去之后才发现产物写不出来。
- 暂停即吊销：`kubectl ws access suspend` 与 `kubectl ws platform suspend` 在标记 `suspended=true` 并移除 RBAC 绑定之后，还会删除并重建该 ServiceAccount（轮换 UID）。TokenRequest 签发的 JWT 在 JWT 里携带被签发时的 SA UID，API server 校验时 UID 不匹配即拒绝，因此轮换就是即时吊销。代价是暂停变成不可逆的**凭据**操作：`resume` 会恢复 RBAC 绑定，但暂停期间被吊销的旧令牌不会复活，必须重新签发（`access kubeconfig` / `platform kubeconfig`）。轮换失败时命令以非零退出码结束，并明确说明「账户已暂停、绑定已移除，但旧令牌可能仍可认证」以及重试方式（`access revoke` / `platform revoke`）。
- 签发默认寿命为 8h（`DefaultTokenDuration`），单次签发上限仍为 30d（`DefaultMaxTokenTTL`）。在「已签发的 JWT 只能靠轮换 UID 主动收回」的前提下，TTL 就是一次未被察觉的泄露的暴露时长上界，所以默认取一个工作日的长度；需要更长会话时显式传 `--duration`（并接受相应暴露窗口；`access create` 的 `--ttl` 是账户有效期，不是令牌寿命）。
- 轮换会保留 `subject`、`description`、`suspended`、`access-frozen`、`expires-at` 与审计注解 `last-issued-at`/`last-issued-by`/`last-expires-at`：吊销不得抹掉「上一枚凭据何时、由谁签发、原本有效到何时」这条定损证据（`access list`/`platform list` 的 `LAST-ISSUED` 列在吊销后仍可见）。
- 已知残余：撤销只覆盖上述路径。① **冻结**（Workspace 到期/暂停触发的 `access-frozen`）刻意不含轮换：冻结必须可逆（延长 `expiresAt` 即恢复原样），而轮换是破坏性的，两者语义冲突。冻结期间旧 token 仍能通过认证，但已无 RBAC 授权（RoleBinding 的 `subjects` 被清空），直到自身 TTL 到期——默认 8h 是该窗口的上界。② 签发时既不带 `BoundObjectRef` 也不带 `Audiences`：把 token 绑定到该 SA 自身与轮换 UID 等价（不增加任何能力），而写入 apiserver 未启用的 audience 会让认证直接失败，故不采用。③ 到期回收路径（`revokeExpiredTier2ServiceAccounts`）直接删除 ServiceAccount，UID 随之消失，等效即时吊销。④ 租户 SA 的事件不进平台 SA 事件过滤器（`platformSAPredicate` 仅匹配 `workspace-managers` 下的 platform SA），因此租户侧的暂停/恢复不触发控制器收敛，重授权一律由 `pkg/access` 在 `Grant`/`CreateToken` 处拒绝。
- 卸载 Helm Release（或同时关闭 `identity.enabled`、`rbac.externalAccessRoles.enabled`、`rbac.platformClient.enabled`）会删除 Helm 托管的身份命名空间及其中的全部 SA；如需跨卸载保留，请预建命名空间并设置 `identity.createNamespaces=false`。
