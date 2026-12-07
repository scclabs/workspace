# 部署与配置

## 前置条件

| 依赖 | 要求 | 缺失时 |
| --- | --- | --- |
| Kubernetes | 1.30+（`ValidatingAdmissionPolicy` 用于租户/DevBox/镜像/标签保护策略） | VAP 无法渲染 |
| Kueue | `v1beta2` API（支持 `Topology`、`Cohort`、Fair Sharing、`max-exec-time-seconds`） | 跳过队列/Flavor/Cohort/Topology，`QueuesProjected=False (KueueNotInstalled)` |
| Cilium | 可选，安装 `CiliumNetworkPolicy` CRD | 只渲染双栈 L3/L4 `NetworkPolicy`；`egressAllowDomains` 不生效，条件降级为 `DegradedNoCilium` |
| MultiNetworkPolicy | 可选，安装 `k8s.cni.cncf.io/v1beta1` `MultiNetworkPolicy` CRD 与 `multi-networkpolicy-nftables` | 跳过 RoCE 辅网卡软隔离投影，仅生效主网卡隔离 |
| cert-manager | 可选，`webhook.enabled=true` 时需要（或自备 `webhook.caBundle`） | Chart 渲染失败并给出提示 |
| Harbor | 可选，`harbor.url` 非空时启用 | 不做镜像仓库项目编排 |
| Prometheus Operator | 可选，`prometheus.enabled=true` 或 `prometheus.rules.enabled=true` 时需要 | 跳过 `ServiceMonitor` / `PrometheusRule` |

## Helm 安装

Chart 位于 `charts/workspace`，发布到 `oci://ghcr.io/scclabs/charts`：

```bash
# 自研 AI 平台增强模式（默认 profile=ai）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --version 0.24.0 \
  --namespace workspace-system --create-namespace \
  --set harbor.url=https://harbor.example.com \
  --set harbor.clusterName=bz1-dev1 \
  --set harbor.existingSecret=workspace-harbor \
  --set webhook.enabled=true --set certManager.enabled=true \
  --set prometheus.enabled=true --set prometheus.rules.enabled=true

# 通用 K8s + 开源训练/推理模式（profile=basic：无 Kueue/ResourcePool/DevBox 依赖）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --version 0.24.0 \
  --namespace workspace-system --create-namespace \
  --set profile=basic --set webhook.enabled=true --set certManager.enabled=true

# 可选开启租户镜像仓库白名单（灰度可先设 actions={Warn,Audit}）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --version 0.24.0 \
  --namespace workspace-system --create-namespace \
  --set admissionPolicy.imagePolicy.enabled=true \
  --set 'admissionPolicy.imagePolicy.allowedRegistries={harbor.example.com/,nvcr.io/}' \
  --set admissionPolicy.imagePolicy.forbidLatestTag=true

# 最小裁剪示例：仅部署存量 Namespace 网络隔离控制器（自动裁剪为最小 RBAC 且不渲染 Webhook）
helm upgrade --install workspace oci://ghcr.io/scclabs/charts/workspace \
  --version 0.24.0 \
  --namespace workspace-system --create-namespace \
  --set profile=basic --set controllers.workspace=false --set controllers.resourcePool=false \
  --set controllers.quota=false --set controllers.queue=false --set controllers.access=false \
  --set controllers.registry=false --set controllers.observability=false \
  --set controllers.network=true
```

默认安装内容：CRD（`crd.enabled=true`，卸载保留）、Deployment（1 副本，`--leader-elect`）、ServiceAccount、按模块最小裁剪的 ClusterRole/ClusterRoleBinding、metrics Service（`:8443`，TLS + 鉴权）、身份基础设施及 `ValidatingAdmissionPolicy`。

**必须是 linux/amd64 镜像**（或与节点一致的多架构镜像）；Apple Silicon 上 `docker build` 默认产出 arm64，Pod 会以 `exec format error` 崩溃：

```bash
docker buildx build --platform linux/amd64 -t ghcr.io/scclabs/workspace:0.24.0 --push .
```

## Chart 参数

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `profile` | `ai` | 部署模式：`ai`（全栈自研 AI 平台增强）或 `basic`（通用 K8s + 开源训练/推理：关闭 Kueue 与 ResourcePool 控制器、移除 `DevBox`/`kubeport` 特权耦合、默认 `instanceTypes.defaultPolicy: Optional`） |
| `controllers.*` | 全 `true`（`resourcePool: null`） | 模块化控制器与最小 RBAC 开关（`workspace`、`resourcePool`、`network`、`quota`、`queue`、`access`、`registry`、`observability`）；同时关闭 `workspace` 与 `queue` 时不渲染 `MutatingWebhookConfiguration`；`manager-role` 自动按模块裁剪 `limitranges`、`topologies`、`namespaceaccesses` 等权限（始终保留 `""` 与 `events.k8s.io` `events` 上报权限；仅开 `queue` + `webhook.enabled=true` 时自动授予最小只读 `secrets` 与 `resourcequotas` `get` 供准入安全校验） |
| `kueue.enabled` | `null`（跟随 `profile`） | `ai` 默认 `true`，`basic` 默认 `false`；同时联动 `tenant-policy` 队列门控、`workload-queue-policy` 与 Kueue RBAC（含 `topologies`） |
| `resourcePool.enabled` | `null`（跟随 `profile`） | `ai` 默认 `true`，`basic` 默认 `false`；关闭后不运行节点池/硬件探测/Cohort 控制器 |
| `manager.enabled` | `true` | 为 `false` 时只装 CRD 与 RBAC |
| `manager.replicas` | `1` | 多副本需保持 `--leader-elect` |
| `manager.image.repository` / `tag` | `ghcr.io/scclabs/workspace` / Chart `appVersion` | |
| `manager.args` | `[--leader-elect]` | 追加的 manager 参数 |
| `manager.healthProbe.port` | `8081` | `/healthz` 与 `/readyz` |
| `manager.resources` | 10m/64Mi 请求，500m/128Mi 限制 | |
| `manager.nodeSelector` / `tolerations` / `affinity` / `priorityClassName` / `topologySpreadConstraints` / `strategy` / `pod` / `labels` / `annotations` | 空 | 常规 Pod 调度与标签字段 |
| `rbac.namespaced` | `false` | `true` 时改为命名空间级 Role |
| `rbac.helpers.enabled` | `false` | 额外安装 CRD 的 admin/editor/viewer 便捷角色 |
| `rbac.allowMemberPodExec` | `true` | 控制 `project-member-edit` 是否授予 `pods/exec` 与 `pods/attach`（`pods/portforward` 始终保留） |
| `rbac.externalAccessRoles.enabled` / `allowSecrets` | `true` / `false` | 安装外部 kubeconfig 角色 `workspace-external-runner`（默认不含 `secrets` 读写，需 Secret 权限请使用 `--role admin`）与只读角色 `workspace-catalog-viewer` |
| `rbac.platformClient.enabled` / `name` | `false` / `workspace-platform-client` | 为内部平台预创建静态 ServiceAccount 与 ClusterRoleBinding（旧 `accountsNamespace` 已弃用，请改用 `identity.accountsNamespace`） |
| `identity.enabled` / `createNamespaces` | `true` / `true` | 安装分层身份基础设施（`workspace-accounts` / `workspace-managers` 命名空间与 Deny-All NetworkPolicy、静态平台角色与 `workspace-platform-rb-scope-policy` VAP）；需卸载保留命名空间时设 `createNamespaces=false` |
| `identity.accountsNamespace` / `managersNamespace` | `workspace-accounts` / `workspace-managers` | 租户与平台管理 SA 所在命名空间；两者必须互异且不得为保留/release 命名空间 |
| `serviceAccount.enabled` / `name` | `true` / 生成名 | `enabled=false` 时必须给 `name` |
| `crd.enabled` / `keep` | `true` / `true` | `keep` 卸载时保留 CRD |
| `metrics.enabled` / `port` / `secure` | `true` / `8443` / `true` | `secure=false` 走明文 HTTP |
| `certManager.enabled` / `issuerRef` | `false` / `Issuer`/空 | 空名称时生成 chart 内自签 Issuer |
| `webhook.enabled` / `port` / `secretName` / `caBundle` / `failurePolicy` | `false` / `9443` / 生成名 / 空 / `Fail` | `enabled=true` 时要求 cert-manager 或 `caBundle`；开启后联动 `tenant-policy` 认可 `cni-granted` 与 `mig-granted` 防伪印章 |
| `admissionPolicy.legacyWorkspaceLabelBinding` | `true` | 0.20.x → 0.21.0 升级过渡期同时渲染匹配旧 `workspace.scclabs.dev/name` 标签的 VAP/Webhook 副本 |
| `admissionPolicy.enforceNamespaceLabelGuard` / `clusterAdminGroups` | `true` / `[system:masters, kubeadm:cluster-admins]` | 启用 `namespace-label-guard` VAP，防止非 Manager SA / 非集群管理员篡改 Namespace 上的 `workspace.scclabs.dev/*` 标签 |
| `admissionPolicy.clusterAdminUsers` | `[]` | 额外豁免 `namespace-label-guard` 的用户名（如 GitOps Controller SA 或 OIDC 绑定 `cluster-admin` 管理员）；信息性标签 `workspace.scclabs.dev/identity` 不受保护 |
| `admissionPolicy.cniStatusServiceAccounts` | `[system:serviceaccount:spiderpool:spiderpool-agent, system:serviceaccount:kube-system:spiderpool-agent, system:serviceaccount:kube-system:multus, system:serviceaccount:kube-system:kube-multus-ds, system:serviceaccount:spiderpool:multus]` | 允许在 Pod `UPDATE` 阶段写入 `k8s.v1.cni.cncf.io/network-status` 的 Multus ServiceAccount 精确白名单，防止租户伪造 RoCE IP 欺骗 `MultiNetworkPolicy` |
| `admissionPolicy.requireDevBoxInstanceTypeAndQueue` | `null`（`ai: true`，`basic: false`） | 要求租户命名空间内的 DevBox 声明 InstanceType 与队列 |
| `admissionPolicy.forbidDevBoxExplicitResources` | `true` | 在 `Strict` 模式下拒绝新建 DevBox 手填 `spec.resources` |
| `admissionPolicy.enforceTenantSecurityPolicy` | `true` | 启用租户零信任安全策略、受控 MIG 门控、`overlay.nri.scclabs.dev/*` 与平台 Secret 保护；`kueue.enabled=true` 时同步启用 `workload-queue-policy` |
| `admissionPolicy.requireKueueOnStandalonePods` | `null`（跟随 `kueue.enabled`） | 要求独立 Pod 创建时携带 Kueue `managed` 与 `schedulingGates` |
| `admissionPolicy.trustedServiceAccountPrefixes` | `null`（`ai`: `[workspace-system, devbox-system, kubeport-system]`，`basic`: `[]`） | 豁免租户策略的受信任平台控制器 ServiceAccount 前缀（自动追加 release 命名空间；显式设为 `[]` 可清空额外前缀） |
| `admissionPolicy.tenantPolicyActions` | `[Deny]` | 既有租户策略动作（`tenant-policy`、`job-helper-policy`、`workload-queue-policy`、`service-policy`） |
| `admissionPolicy.devboxHardeningActions` | `[Deny]` | 加固策略动作（`pod-hardening-policy`、`workload-hardening-policy`、`devbox-hardening-policy`、`secret-policy`）；灰度期可设为 `[Warn, Audit]` |
| `admissionPolicy.failurePolicy` | `Fail` | VAP 失败策略 |
| `admissionPolicy.imagePolicy.enabled` | `false` | 可选开启租户镜像白名单与标签规范 VAP（`image-policy` + `workload-image-policy`，`profile=ai` 下同步渲染 `devbox-image-policy`）；启用时要求 `allowedRegistries` 非空或 `forbidLatestTag=true`，否则 `helm template` 快速失败 |
| `admissionPolicy.imagePolicy.allowedRegistries` | `[]` | 允许的镜像仓库/前缀列表（推荐带尾斜杠，如 `["harbor.example.com/", "nvcr.io/"]`；禁止包含单引号、反斜杠与空白字符）；非空时所有容器、`initContainers`、`ephemeralContainers` 及 `profile=ai` 下的 `DevBox` `spec.image` 必须命中 |
| `admissionPolicy.imagePolicy.forbidLatestTag` | `false` | 为 `true` 时拒绝 `:latest`、无显式 tag（含仅带仓库端口 `host:5000/repo`）且无 `@sha256:` 摘要的镜像 |
| `admissionPolicy.imagePolicy.actions` | `[Deny]` | `image-policy`、`workload-image-policy` 与 `devbox-image-policy` 的校验动作，灰度可设为 `[Warn, Audit]` |
| `prometheus.enabled` | `false` | 渲染 `ServiceMonitor`（需 prometheus-operator） |
| `prometheus.rules.enabled` | `false` | 渲染 `monitoring.coreos.com/v1` `PrometheusRule` 内置告警规则（共 7 条，独立于 `prometheus.enabled`） |
| `prometheus.rules.labels` / `annotations` | `{}` / `{}` | 附加到 `PrometheusRule` 的自定义标签与注解（如 `release: kube-prometheus`） |
| `prometheus.rules.robotExpiryWarningSeconds` | `172800`（48h） | `WorkspaceHarborRobotExpiringSoon` 告警的剩余有效期阈值（秒） |
| `networkPolicy.enabled` | `false` | 限制访问 manager 的入站流量 |
| `platform.config` | `{}` | 非空时渲染 `workspace-platform` ConfigMap |
| `harbor.url` / `insecure` / `clusterName` | `""` / `false` / `""` | Harbor 地址、TLS 校验、多集群唯一标识 |
| `harbor.projectPrefix` / `publicProject` / `storageQuotaBytes` | `""` / `public` / `-1` | 项目前缀（空为 1:1）、公共项目名、默认存储配额 |
| `harbor.robotTTL` / `rotationGracePeriod` | `720h` / `10m` | robot 有效期与旧槽位退役宽限期 |
| `harbor.existingSecret` / `usernameKey` / `passwordKey` | `""` / `username` / `password` | 控制器 Harbor 凭据 Secret |

## Manager 参数

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `--metrics-bind-address` | `0` | `:8443` HTTPS 或 `0` 关闭 |
| `--health-probe-bind-address` | `:8081` | |
| `--leader-elect` | `false` | 生产建议开启 |
| `--metrics-secure` | `true` | |
| `--enable-http2` | `false` | |
| `--enable-kueue` | `true` | 关闭后不维护任何 Kueue 对象 |
| `--enable-resourcepool-controller` | `true` | 同时控制 `ResourcePool` / `CohortProjection` / `NodeHardwareProbe` |
| `--controllers` | 全部 8 个模块 | 逗号分隔启用的控制器列表：`workspace,resourcepool,network,quota,queue,access,registry,observability` |
| `--enable-webhook` / `--webhook-port` | `false` / `9443` | Pod 与 Workload 准入突变 |
| `--webhook-cert-path` / `-name` / `-key` | 空 / `tls.crt` / `tls.key` | |
| `--metrics-cert-path` / `-name` / `-key` | 空 / `tls.crt` / `tls.key` | |
| `--harbor-url` / `--harbor-username` / `--harbor-password` / `--harbor-cluster-name` | 环境变量 `HARBOR_URL` / `HARBOR_USERNAME` / `HARBOR_PASSWORD` / `HARBOR_CLUSTER_NAME` | |
| `--harbor-insecure` / `--harbor-project-prefix` / `--harbor-public-project` | `false` / `""` / `public` | |
| `--harbor-storage-quota-bytes` / `--harbor-robot-ttl` / `--harbor-rotation-grace-period` | `-1` / `720h` / `10m` | |
| `--trusted-sa-prefixes` | `""` | 额外豁免租户准入的 SA 前缀（逗号分隔） |
| `--platform-client-sa` | `""` | 可选内部平台客户端 SA 名 |
| `--accounts-namespace` / `--managers-namespace` | `workspace-accounts` / `workspace-managers` | 身份命名空间；同时用于准入排除与 Workspace 清理/聚合绑定 |
| `--kube-api-qps` | `50` | 控制器客户端访问 Kubernetes API Server 的最大 QPS |
| `--kube-api-burst` | `100` | 控制器客户端访问 Kubernetes API Server 的突发请求上限 |
| `--max-concurrent-reconciles` | `4` | 按 Namespace 维度控制器的最大并发协调数 |

环境变量 `WORKSPACE_NAMESPACE` 指定平台 ConfigMap 与 Operator 所在命名空间，默认 `workspace-system`；Chart 自动设为 release 命名空间。

## 平台配置（`workspace-platform`）

平台配置是可选 ConfigMap `workspace-platform`（数据键 `config.yaml`）。ConfigMap 不存在时使用内置默认值；修改后控制器在 15 秒内（或 ConfigMap 事件触发时立即）重新加载。

```yaml
namespacePrefix: ""               # Workspace 与 Namespace 名前缀，空表示 1:1
defaultHotSpareNodes: 1           # 有保底承诺时默认预留的 N+1 热备节点数（纯 spot 无保底时自动为 0）
compute:
  ondemandEnabled: true           # 潮汐 GPU 集群可全局设为 false（仅开放 spot 队列）
  defaultQueue: ondemand          # 潮汐 GPU 集群可全局设为 spot（用户缺省提交落入 spot）
  enableFairSharing: false        # 可选：为 Cohort 全局启用默认 Fair Sharing 权重
  defaultTopologyLevels: []       # 可选（最多 8 个唯一节点标签键，从粗到细），如 ["nvidia.com/superpod-su", "kubernetes.io/hostname"]
ingress:
  className: nginx
  domain: dev1.example.com        # 出口受限时放行 Ingress 的 443
  port: 443
  tlsSecret: ""                   # 空表示使用 Ingress 控制器默认证书
gateway:
  name: ""                        # 空表示未使用 Gateway API
  namespace: ""
gpu:
  resourceNames: []               # 可选：额外识别的多厂商 GPU 扩展资源名，如 ["amd.com/gpu", "huawei.com/Ascend910"]
  allowMIGInstanceTypes: false    # 可选：允许 Webhook 依据管理员预置 MIG InstanceType 注入 nvidia.com/mig-* 并签发 mig-granted 印章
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
  allowedEgressCIDRs: ["10.96.0.0/12"]     # 支持 IPv4 与 IPv6 CIDR
  defaultEgressDenyCIDRs: ["169.254.169.254/32"]   # 默认封禁云主机 IMDS；显式设 [] 关闭
  intranetCIDRs: []               # 可选：全局封禁的私网 CIDR（{cidr, except}，支持 IPv4/IPv6）
  nodeCIDRs: []                   # 可选：集群节点 CIDR，配合 deniedNodePorts 封禁管理端口（支持 IPv4/IPv6）
  nodeIPs: []                     # 可选：原生 NetworkPolicy 兜底放行的节点 IP（API/Ingress 端口）
  deniedNodePorts: []             # 空且配置 nodeCIDRs 时默认封禁 22,8080,2379,2380,9100,10250,10255,10257,10259,30000-32767
  podCIDRs: []                    # 可选：从原生 NetworkPolicy 0.0.0.0/0（及 ::/0）放行中排除的 Pod CIDR
  serviceCIDRs: []                # 可选：从原生 NetworkPolicy 0.0.0.0/0（及 ::/0）放行中排除的 Service CIDR
  rocePolicyFor: []               # 可选：MultiNetworkPolicy 绑定的跨 NS 限定 NAD 列表（如 [spiderpool/hca]）；空时自动从 instanceTypes.rdma.annotations 推导
defaultQuota:                     # 可选：仅合并到 Workspace ResourceQuota 的全局默认对象计数（不应用于独立 NamespaceQuota）
  persistentVolumeClaims: 0
  services: 0
  secrets: 0
  configMaps: 0
  nodePorts: 0
  loadBalancers: 0
sharedResources:                  # 可选：自动镜像到每个 Workspace Namespace 的平台 ConfigMap / Secret（携带 workspace.scclabs.dev/shared-resource 标签）
  configMaps:
    - name: corp-ca-bundle
      # namespace: workspace-system # 默认 operator 所在命名空间
      # targetName: corp-ca-bundle  # 默认同 name；禁止与平台保留名冲突
  secrets:
    - name: shared-pip-creds
      # targetName: shared-pip-creds
      attachImagePullSecret: false  # 仅 Secret 支持；true 时自动追加到 Workspace default SA imagePullSecrets
storage:
  defaultTrashRetention: 168h
podSecurity:
  enforce: baseline               # 默认 baseline；RDMA 节点需在 containerd base_runtime_spec 配置 RLIMIT_MEMLOCK=-1
  audit: baseline
  warn: baseline
observability:
  metricsGatewayURL: ""           # 非空时写入 status.observability.metricsURL
  logsGatewayURL: ""              # 非空时写入 status.observability.logsURL 与 NamespaceObservability.status.logsURL
  grafanaURL: ""
```

**平台配置补充说明**：

- **双栈原生 `NetworkPolicy` IPv6 兜底激活**：仅当网络配置中存在任意 IPv6 CIDR 时，原生 `NetworkPolicy` 的 `AllowAll` 出口规则才会额外渲染 `::/0` IPv6 兜底放行（纯 IPv4 集群不会下发 `::/0`）。在双栈集群上，请在 `workspace-platform` 中配置 IPv6 `network.podCIDRs` / `network.serviceCIDRs` 或 IPv6 拒绝 CIDR（如 `defaultEgressDenyCIDRs` / `intranetCIDRs`），以激活 IPv6 `::/0` 兜底规则。
- **`sharedResources.secrets` 源 Secret 安全校验**：
  - 敏感类型（`kubernetes.io/service-account-token`、`helm.sh/release.v1`、`bootstrap.kubernetes.io/token`）、带 `workspace.scclabs.dev/platform-secret=true` 标签的平台密钥，以及 Webhook/Metrics 服务端证书 Secret **始终禁止被镜像同步**；
  - `kubernetes.io/tls` 类型 Secret 与跨命名空间源 Secret（`namespace` 不同于 Operator 所在命名空间）必须显式携带 opt-in 标签 `workspace.scclabs.dev/shareable: "true"` 才允许同步。

## Harbor 集成

配置 `harbor.url`（或 `--harbor-url`）后，控制器为启用的 `Workspace`（及 `NamespaceRegistry`）编排 Harbor 私有项目：

| 行为 | 说明 |
| --- | --- |
| 项目命名 | `Workspace` 默认取 `status.namespace`（`harbor.projectPrefix` 仅用于兼容旧集群）；`NamespaceRegistry` 固定 `<projectPrefix><namespace>` |
| 项目覆盖 | `Workspace.spec.registry.project` 创建时可指定，之后不可变；`library`、`default`、`kube-*`、`kubeport-system` 与公共项目名为保留名，命中进入 `Conflict` |
| 所有权 | 项目标签 `scclabs.dev/owner=<clusterName>/<UID>`；同名项目标签不符时拒绝接管（`RegistryConflict` / `Conflict`） |
| 接管 | `Workspace` 设置 `spec.registry.allowAdopt: true` 可认领无标签项目；`NamespaceRegistry` 始终不允许接管 |
| 凭据 | 双槽位 robot `<project>-<cluster>-{pull,push}-{a,b}` 自动轮换；`Workspace` 将拉取凭据写入 `<ns>/workspace-registry-pull` 挂到 `default` SA，推送凭据写入 `<ns>-build/workspace-registry`；`NamespaceRegistry` 只写本 Namespace |
| 关闭 | `Workspace.spec.registry.enabled: false` 吊销 robot 并删除 Secret |
| 配额 | `Workspace` 取 `spec.registry.storageQuota` 或 `harbor.storageQuotaBytes`；`NamespaceRegistry` 固定使用全局默认值 |
| 删除 | `deletionPolicy: Delete` 只删除本归属的空项目，非空或共享项目一律保留 |

**控制器凭据最小权限**：`harbor.existingSecret` 建议使用 system 级 robot（`robot$<name>`）：

| 范围 | 权限 |
| --- | --- |
| system（`namespace: /`） | `project:create,list`；`robot:create,delete,list,read`；`quota:read,update,list`；`label:create,read` |
| 全部 project（`namespace: *`） | `project:read,update,delete`；`label:create,list,read`；`robot:create,delete,list,read`；`repository:pull,push,list,read`；`member:create`（仅 OIDC 组绑定需要）；`quota:read` |

多集群共用一个 Harbor 时，`harbor.clusterName` 必须唯一，否则各集群会互相轮换对方的 robot。

## 本地开发部署

```bash
make install          # 安装 CRD
make run              # 本机运行 manager（读 ~/.kube/config）
make deploy IMG=...   # kustomize 部署到集群
make helm-deploy IMG=ghcr.io/scclabs/workspace:dev
make undeploy && make uninstall
```
