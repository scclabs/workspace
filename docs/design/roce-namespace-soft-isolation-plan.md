# Spiderpool Macvlan 模式下 RoCE 网络按 Namespace 软隔离实施方案

> **状态**：已完成代码落地、本地全量测试与 `bz1-dev1` 集群端到端实测验证（镜像 `ghcr.io/scclabs/workspace:0.23.0-roce-iso`） · **目标分支**：`t3/spiderpool-macvlan-roce-ns-isolation` · **关联文档**：[architecture.md](../architecture.md)、[security.md](../security.md)、[resourcepool-queue-simplification-plan.md](./resourcepool-queue-simplification-plan.md)

## 0. 摘要与方案简化说明

在 Kubernetes + Multus + Spiderpool **Macvlan（RDMA Shared）** 架构下，原生 `NetworkPolicy` / `CiliumNetworkPolicy` 仅作用于主网卡（`eth0` Pod IP），无法拦截辅网卡（`net1..N` RoCE IP）上的跨 Namespace 访问。

在不改动物理交换机 VLAN/VRF、不拆分 Underlay 子网的前提下，本方案通过在 **Pod 自身 Network Namespace（`netns`）内对 Macvlan 辅网卡下发 `nftables` 白名单**（基于 CNCF 标准 `MultiNetworkPolicy`），实现**主网 Pod IP + 辅网 RoCE IP 双平面按 Namespace 软隔离**，且对已建链的 RoCEv2 硬件数据面**零性能损耗**。

### 相比初始设想的核心简化与优化

| 维度 | 初始复杂方案 | 优化简化后的落地设计 | 收益 |
| --- | --- | --- | --- |
| **IP 池管理** | 按 Namespace 切分专属 `SpiderIPPool` 子段 | **维持全集群共享 `SpiderIPPool`**（不拆子网、不绑 NS 池） | 消除多轨（4/8 网卡）下的 Underlay IP 碎片浪费与池生命周期编排 |
| **节点侧组件** | 自研长驻节点 Agent 维护 `nftables` + ARP 表 | **直接复用社区标准 `multi-networkpolicy-nftables`**（可选串联极简 CNI 默认 DROP 钩子），仅调度至 `workspace.scclabs.dev/rdma=true` 节点 | 免自研控制面守护进程；非 RDMA 节点零 DaemonSet 开销 |
| **CRD 与配置** | 在 `Workspace` / `NamespaceNetwork` 新增 RoCE 隔离字段 | **零新增 CRD 字段**，直接复用 `isolateCrossWorkspace`；自动从 `instanceTypes.rdma.annotations` 推导 RoCE NAD | 存量 YAML 100% 兼容，管理员零额外必填配置 |
| **多轨策略对象** | 每张 RoCE 网卡生成一个策略对象 | 利用 `policy-for` 逗号分隔语法，**每 Namespace 固定仅生成 1 个 `MultiNetworkPolicy`** | 对象数降低 `8x`（8 轨场景），控制器对账简单 |
| **辅网规则模型** | 照搬主网复杂的 DNS / 外网 / 系统 NS 规则 | **双向纯闭环**：`Ingress` 与 `Egress` 均仅放行同 NS（及显式互通 NS）的 Pod，禁跨 NS ICMP | 单个 Pod 内仅维护本 NS 活跃 RDMA Pod 的少量 IP，其他 NS 扩缩容零刷表抖动 |
| **防投毒加固** | 信任客户端提交或放宽所有系统 SA 修改 `network-status` | 在 [tenant-policy.yaml](../../charts/workspace/templates/admission/tenant-policy.yaml) 定义精确的 **`isMultusController` 白名单**收口 `network-status` 写权限，并对未开安全护栏的存量 NS 告警 | 仅几行 CEL 与 Webhook 剥离改动，彻底堵死注解投毒与跨 NS 误授权 |

---

## 1. 隔离原理、拦截能力边界与风险审计

### 1.1 双平面数据流与拦截点

```text
┌─────────────────────────────────── Pod netns (强制禁用 CAP_NET_ADMIN / CAP_NET_RAW) ──────────────────────────┐
│                                                                                                              │
│  [训练/业务进程 (PyTorch / NCCL / MPI / vLLM / SSH)]                                                          │
│     │                                     │                                           │                      │
│     │ 1. 主网控制面/业务流量               │ 2. 辅网协议栈流量 (TCP/UDP/ICMP)           │ 3. RDMA Verbs 数据面  │
│     │    (Pod IP: 10.244.x.x)             │    (RoCE IP: 172.20.x.x, 如 OOB/SSH)      │    (UDP 4791 QP 队列) │
│     ▼                                     ▼                                           │                      │
│  [eth0]                                [Pod 内核 nftables (multi-networkpolicy)]       │ Kernel Bypass        │
│     │                                     │ 仅放行同 NS RoCE IP，跨 NS 直接 DROP        │ (不经过 netfilter /   │
│     │                                     ▼                                           │  不进 nf_conntrack)  │
│     │                                  [net1..netN (Macvlan)]                         ▼                      │
└─────┼─────────────────────────────────────┼───────────────────────────────────────────┼──────────────────────┘
      ▼                                     ▼                                           ▼
[宿主机 Cilium / NetworkPolicy]      [宿主机物理 RoCE 口 / Bond] ◄──── [物理 HCA (rdma netns shared 过滤 GID 表)]
```

1. **为什么管得住 RoCE IP？**
   虽然 Macvlan 绕过了**宿主机**的 `iptables`/eBPF 钩子，但任何通过 RoCE IP 发起的内核协议栈通信（如 `ssh`、`curl`、设置 `NCCL_SOCKET_IFNAME=net1` 的带外 TCP 握手、Ray/PyTorch `TCPStore`、ICMP 探测）都必须穿过 **Pod 自身 `netns` 的内核协议栈**，在 `net1..N` 出入站时被 Pod 内的 `nftables` 双向（源 `Egress` + 目的 `Ingress`）拦截。
2. **为什么不伤 RoCEv2 训练性能？**
   同 Namespace 内 Pod 的 RoCE IP 在白名单中，带外握手正常通过；建链完成后，NCCL/UCX 通过 `libibverbs` 直接读写 HCA 硬件队列收发 UDP 4791 报文（Kernel Bypass），完全绕过内核协议栈与 `nf_conntrack`。跨 Namespace 因无法完成带外 TCP 握手交换 `{GID, QPN, 24-bit PSN, RKey}`，硬件 QP 永远停留在 `INIT` 状态，无法进入可收发的 `RTR/RTS` 状态。

### 1.2 拦截能力矩阵（能拦什么 vs 拦不住什么）

| 流量 / 攻击类型 | 是否拦截 | 拦截层级与原因说明 |
| --- | --- | --- |
| **跨 NS 通过 RoCE IP 发起 TCP 连接**（`ssh`、HTTP、RPC、端口扫描） | **100% 拦截** | Pod `netns` `nftables` 双向（`Egress` + `Ingress`）直接丢弃 |
| **跨 NS 通过 RoCE IP 发起常规 Socket UDP**（含 SoftRoCE `rdma_rxe`） | **100% 拦截** | 经过 Pod 内核协议栈，被 `nftables` 双向丢弃 |
| **跨 NS 对 RoCE IP 执行 `ping`（ICMP / ICMPv6）存活扫描** | **100% 拦截** | DaemonSet 不开启 `--accept-icmp`，跨 NS ICMP 报文直接丢弃 |
| **跨 NS 运行主流 AI/HPC 框架建链**（NCCL、MPI、PyTorch `c10d`/Gloo、DeepSpeed、Megatron、vLLM、Ray、默认 UCX） | **100% 拦截** | 无论 `NCCL_SOCKET_IFNAME` 指向 `eth0` 还是 `net1`，带外 TCP 握手均被阻断，无法交换 QPN/PSN/RKey |
| **借道 Macvlan 口访问宿主机管理口 / BMC / 存储管理网** | **100% 拦截** | `MultiNetworkPolicy` 的 `Egress` 仅放行同 NS Pod RoCE IP，默认阻断其他网段 |
| **容器内伪造他租户源 RoCE IP / GID 发包** | **100% 拦截** | 宿主机 `rdma system set netns shared` 按 Pod `netns` 隔离 GID 表，且无 `CAP_NET_ADMIN` 无法改 IP |
| **跨 NS 单向盲读写他租户 GPU 显存 / 内存（RDMA Read/Write over RC）** | **硬件拒绝** | RC（Reliable Connection）需双端互相配置对端 QPN 与 24-bit PSN 才进入 `RTR`，单向包被对端网卡硬件直接丢弃 |
| **二层 ARP / GARP 邻居信息暴露**（读取 `/proc/net/arp`） | **不拦截（盲区 1）** | `ip`/`ip6` 表不拦截二层 ARP（`0x0806`），Spiderpool Coordinator 启动发送 GARP，容器内可能看到同二层其他 Pod 的 `<RoCE IP, MAC>` |
| **双端主动使用裸 `librdmacm`（硬件 QP1 GSI MAD）合谋或探测** | **不拦截（盲区 2）** | `rping`/`ucmatose`/`ib_write_bw -R` 等不走 TCP，通过 ARP 解析 MAC 后经网卡硬件 QP1（UDP 4791 GSI MAD）绕过内核 `nftables` 建链（仅当目的端也在调 `rdma_listen()` 时可达；NCCL/PyTorch 默认不监听 `rdma_cm`） |
| **容器内写 C 代码裸调 `libibverbs` 盲发硬件 UDP 4791 洪泛（带宽/PFC DoS）** | **不拦截（盲区 3）** | 容器持有 `/dev/infiniband/uverbs*`，可构造 UD QP 向同二层他租户 MAC/IP 线速发无效包；虽被对端 HCA 丢弃无法窃取数据，但会抢占下行带宽或诱发交换机 PFC 反压 |

### 1.3 工程安全漏洞审计与闭环对策

除上述软隔离固有物理边界外，实施过程中存在 **4 个真实工程风险点**，本方案均已内置对应修补措施：

| 级别 | 风险 / 漏洞描述 | 本方案内置修补措施 |
| --- | --- | --- |
| **高危** | **存量 Namespace 漏开安全基线导致规则被容器清空**：全托管 `Workspace` 自动强制 `security-policy=enforce` 与 PSA `baseline`（禁 `CAP_NET_ADMIN`），但独立创建 `NamespaceNetwork` 仅写 `network-isolated=true`（[namespacenetwork_controller.go:182-188](../../internal/controller/namespacenetwork_controller.go#L182-L188)）。若存量 NS 未开安全护栏，容器可申请 `CAP_NET_ADMIN` 执行 `nft flush ruleset` 一键拆墙 | 1. 存量 NS 启用 RoCE 隔离强制要求成对打标 `security-policy=enforce` 与 PSA `baseline`（见 2.5 节）；<br>2. `NamespaceNetworkReconciler` 自动巡检目标 NS 标签，缺失时上报 `Reason=DegradedUnprotectedPodNetns` 告警 Condition（见 3.2 节） |
| **中危** | **新 Pod 启动异步下发空窗与 DaemonSet 故障静默失防（Fail-Open）**：`multi-networkpolicy-nftables` 在容器启动后异步感知 API Server 写表，存在约 `200ms~2s` 启动裸奔窗口；若节点 DaemonSet 挂死，新 Pod 会静默处于无隔离状态 | 1. **必选**：配置 DaemonSet `unavailable > 0` 高优 Prometheus 告警（见 2.3 节）；<br>2. **高合规可选（彻底 Fail-Closed）**：在 CNI 链末尾串联极简默认 DROP 脚本，在 `CNI ADD` 返回前同步锁死 `net*`，待 DaemonSet 同步后再原子替换为白名单（见 2.4 节） |
| **中低危** | **共享大池 RoCE IP 极速回收复用（IP Churn）竞态**：`ws-a` 释放的 IP 下一秒分给 `ws-b` 新 Pod 时，在百毫秒 Informer 延迟内 `ws-a` 存量 Pod `Egress` 尚未剔除该 IP，叠加新 Pod 启动空窗可能产生瞬时单向可达 | 启用 2.4 节 **CNI 同步预置默认 DROP** 后，新 Pod 在容器启动前 `Ingress` 已处于默认丢弃状态，直接切断该竞态链路 |
| **低危** | **`network-status` 写豁免范围过宽**：若复用 [tenant-policy.yaml:62-68](../../charts/workspace/templates/admission/tenant-policy.yaml#L62-L68) 的 `isSystemController`，集群内其他非托管 NS 的 SA 在误配 RBAC 时可篡改 `network-status` | 新增专用 `isMultusController` 变量，严格按精确 ServiceAccount 列表（默认 `kube-system` / `spiderpool` 下的 Multus SA）放行 `network-status` 的 `UPDATE`（见 3.3 节） |

### 1.4 场景选型建议

- **企业内部多研发团队 / 高校科研平台**（防配错 IP 串扰、防常规 SSH/TCP 横向越权扫描）：采用 **基础版（2.1~2.3 + 第 3 节）** 即可闭环。
- **高合规政企 / 金融多部门隔离**（零容忍亚秒级启动空窗或 DaemonSet 挂死失防）：采用 **基础版 + 2.4 节 CNI 同步预置 Fail-Closed**。
- **公有云算力零售 / 不可信外部散户混跑**（需防御恶意裸 `uverbs` UDP 4791 带宽洪泛与 `rdma_cm` QP1 建链）：软隔离无法覆盖物理盲区 2/3，**必须升级为物理交换机按 NS 划 VLAN + VRF/ACL 或 DPU 硬件流表卸载**。

---

## 2. 基础设施层执行步骤（运维侧）

### 2.1 节点内核与 RDMA 底座基线

在所有带 RoCE 网卡的 GPU 节点（带标签 `workspace.scclabs.dev/rdma=true`）执行一次性基线配置：

```bash
# 1. 开启 RDMA 子系统网络命名空间共享模式（必须：使内核按 Pod netns 隔离 GID 表）
cat >/etc/modules-load.d/rdma-netns.conf <<'EOF'
ib_core
mlx5_ib
EOF

cat >/etc/systemd/system/rdma-netns-shared.service <<'EOF'
[Unit]
Description=Set RDMA subsystem netns mode to shared
After=network-pre.target systemd-modules-load.service
Before=kubelet.service containerd.service

[Service]
Type=oneshot
ExecStart=/usr/sbin/rdma system set netns shared
RemainAfterExit=yes

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload && systemctl enable --now rdma-netns-shared.service
rdma system show   # 验证输出包含 "netns shared"

# 2. 加载 nf_tables 模块，关闭物理口 proxy_arp 防二层串流
modprobe nf_tables
cat >/etc/sysctl.d/90-roce-macvlan.conf <<'EOF'
net.ipv4.conf.all.proxy_arp = 0
net.ipv4.conf.default.proxy_arp = 0
EOF
sysctl --system
```

同时确认节点 `containerd` 已按 [docs/security.md](../security.md#L75) 配置 `RLIMIT_MEMLOCK=-1`（使租户容器无需 `CAP_IPC_LOCK` 即可注册 RDMA 内存）。

### 2.2 Spiderpool 与 Multus 配置核查

确认现有的 `SpiderMultusConfig`（或 `NetworkAttachmentDefinition`）已开启 `coordinator` 插件以保障多网卡策略路由对称（源进源出，不与 `eth0` 串流）：

```yaml
apiVersion: spiderpool.spidernet.io/v2beta1
kind: SpiderMultusConfig
metadata:
  name: hca
  namespace: spiderpool
spec:
  cniType: macvlan
  macvlan:
    master: ["bond0"]          # 替换为节点实际物理 RoCE 口或多轨接口
  enableCoordinator: true
  coordinator:
    tunePodRoutes: true
    detectGateway: true
```

### 2.3 部署 `multi-networkpolicy-nftables` 与防失防告警

安装官方 `MultiNetworkPolicy` CRD 并将执行 DaemonSet **仅定向调度至 RDMA 节点**：

- **关键参数约束**：
  - **禁止开启 `--accept-icmp` / `--accept-icmpv6`**：确保跨 Namespace 的 `ping <roce-ip>` 存活探测同样被阻断；
  - 设置 `priorityClassName: system-node-critical`：压窄新 Pod 启动时的规则下发延迟窗口；
  - 设置 `nodeSelector: { workspace.scclabs.dev/rdma: "true" }`：非 RDMA 节点零 DaemonSet 开销。

```bash
kubectl apply -f https://raw.githubusercontent.com/k8snetworkplumbingwg/multi-networkpolicy/master/scheme.yml
```

DaemonSet 关键配置片段（部署于 `kube-system`，镜像同步至内部 Harbor 仓库）：

```yaml
apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: multi-networkpolicy-nftables
  namespace: kube-system
spec:
  selector:
    matchLabels:
      app: multi-networkpolicy-nftables
  template:
    metadata:
      labels:
        app: multi-networkpolicy-nftables
    spec:
      hostNetwork: true
      hostPID: true
      priorityClassName: system-node-critical
      serviceAccountName: multi-networkpolicy
      nodeSelector:
        workspace.scclabs.dev/rdma: "true"
      tolerations:
        - operator: Exists
      containers:
        - name: multi-networkpolicy
          image: ghcr.io/telekom/multi-networkpolicy-nftables:v0.4.1
          command: ["/usr/bin/multi-networkpolicy-nftables"]
          args:
            - "--host-prefix=/host"
            - "--container-runtime-endpoint=/run/containerd/containerd.sock"
            - "--network-plugins=macvlan"
            - "-v=0"
          securityContext:
            capabilities:
              add: ["SYS_ADMIN", "NET_ADMIN"]
          resources:
            requests:
              cpu: 100m
              memory: 128Mi
            limits:
              cpu: "1"
              memory: 512Mi
          volumeMounts:
            - name: host
              mountPath: /host
              readOnly: true
            - name: containerd-sock
              mountPath: /run/containerd/containerd.sock
      volumes:
        - name: host
          hostPath:
            path: /
        - name: containerd-sock
          hostPath:
            path: /run/containerd/containerd.sock
```

**必配 Prometheus 存活告警**（防止节点 DaemonSet 异常导致静默 Fail-Open）：

```yaml
- alert: RoCEMultiNetworkPolicyDaemonUnavailable
  expr: kube_daemonset_status_number_unavailable{namespace="kube-system", daemonset="multi-networkpolicy-nftables"} > 0
  for: 2m
  labels:
    severity: critical
  annotations:
    summary: "RDMA 节点辅网卡隔离组件不可用，新启动 RDMA Pod 可能失去 RoCE IP 软隔离保护"
```

### 2.4 （高合规可选）CNI 同步预置默认 DROP（彻底消除启动空窗与 IP 复用竞态）

若安全合规要求 **100% Fail-Closed**（零启动空窗、DaemonSet 挂死时默认阻断而非放通、阻断共享池 IP 秒级复用竞态），可在节点 `/opt/cni/bin/roce-default-drop` 部署一个极简 Chaining 插件，串联在 Macvlan + Coordinator 之后：

- **关键机制**：预置规则必须写入**与所选 `multi-networkpolicy-nftables` 镜像版本管理的同名 `nftables` 表**（灰度时先通过 `nsenter -t <pid> -n nft list tables` 核实表名，通常为 `ip filter` / `ip6 filter`；**切勿新建独立表名**，否则 Netfilter 多表挂载同一 Hook 时初始表的 `drop` 判决会覆盖后续 `multi-networkpolicy` 表的 `accept` 判决）。
- **执行时序**：
  1. `CNI ADD` 阶段（容器业务进程启动前）：在 `coordinator` 完成路由与网关探测后，`roce-default-drop` 同步在目标 `CNI_NETNS` 的同名表中写入针对 `$CNI_IFNAME`（如 `net1`）的 `input/output drop`，原样透传上游 CNI `prevResult` JSON；
  2. 容器启动后：`multi-networkpolicy-nftables` 感知到 Pod 就绪，调用 `FlushTable` 原子清空该表中的初始 `drop` 规则，并替换为同 Namespace 白名单规则；若 DaemonSet 故障未同步，该网卡保持安全阻断（Fail-Closed）。

### 2.5 存量 Namespace 独立启用 `NamespaceNetwork` 的强制前置操作

全托管 `Workspace` 会自动补齐安全标签；若对**非 `Workspace` 托管的存量 Namespace** 单独创建 `NamespaceNetwork` 以隔离 RoCE 网络，**必须同步打上安全护栏与 PSA 基线标签**（否则容器可申请 `CAP_NET_ADMIN` 清空自身 `netns` 防火墙）：

```bash
kubectl label ns <existing-ns> \
  workspace.scclabs.dev/security-policy=enforce \
  workspace.scclabs.dev/instance-type-policy=Optional \
  pod-security.kubernetes.io/enforce=baseline
```

---

## 3. `workspace` Operator 改造方案（研发侧）

全部代码改动集中在 **平台配置推导 + `NamespaceNetwork` 投影与安全巡检 + 准入精确防投毒** 三处，不修改任何 CRD Schema。

### 3.1 自动推导与可选配置 `network.rocePolicyFor`

在 [pkg/platform/config.go](../../pkg/platform/config.go#L164-L199) 的 `Network` 结构体新增可选字段：

```go
// RoCEPolicyFor optionally lists namespace-qualified NetworkAttachmentDefinition
// names (e.g. ["spiderpool/hca"] or ["kube-system/roce-0", "kube-system/roce-1"])
// targeted by MultiNetworkPolicy for east-west RoCE IP isolation.
// When empty, it is automatically derived from instanceTypes.rdma.annotations["k8s.v1.cni.cncf.io/networks"].
RoCEPolicyFor []string `json:"rocePolicyFor,omitempty"`
```

推导逻辑 `EffectiveRoCEPolicyFor(cfg *platform.Config) string`：
1. 若 `cfg.Network.RoCEPolicyFor` 非空，去重裁剪后以 `,` 拼接返回；
2. 否则读取 `cfg.InstanceTypes.RDMA.Annotations["k8s.v1.cni.cncf.io/networks"]`：
   - 支持逗号分隔格式（如 `spiderpool/hca, spiderpool/hca2@net2`，自动剥离 `@<ifname>` 后缀）与 JSON 数组格式（提取 `namespace + "/" + name`）；
   - 仅保留包含 `<ns>/<name>` 跨命名空间限定前缀的条目（若集群存在异构手建 `InstanceType` 引用不同 NAD，可通过 `network.rocePolicyFor` 显式列出并集）；
3. 结果为空时不生成 `MultiNetworkPolicy`。

### 3.2 `NamespaceNetwork` 软依赖投影 `MultiNetworkPolicy` 与护栏巡检

1. **GVK 探测（[pkg/kf/types.go](../../pkg/kf/types.go#L10-L42)）**：
   参照 `CiliumInstalled` 模式新增：
   ```go
   MultiNetworkPolicyGVK = schema.GroupVersionKind{
       Group:   "k8s.cni.cncf.io",
       Version: "v1beta1",
       Kind:    "MultiNetworkPolicy",
   }
   func MultiNetworkPolicyInstalled(mapper meta.RESTMapper) bool {
       return gvkServed(mapper, MultiNetworkPolicyGVK)
   }
   ```
2. **命名常量（[pkg/naming/naming.go](../../pkg/naming/naming.go#L193-L198)）**：
   新增固定策略名 `NamespaceRoCENetworkPolicyName = "namespace-roce-isolation"`。
3. **极简策略构建（[internal/controller/network_shared.go](../../internal/controller/network_shared.go)）**：
   当 `isolateEastWest == true` 且 `MultiNetworkPolicyInstalled(mapper)` 且 `policyFor != ""` 时，构造 `unstructured.Unstructured`：
   - `metadata.annotations["k8s.v1.cni.cncf.io/policy-for"] = policyFor`
   - `spec.podSelector = {}`
   - `spec.policyTypes = ["Ingress", "Egress"]`
   - `spec.ingress` / `spec.egress`：使用**单条显式 `namespaceSelector.matchExpressions`（`kubernetes.io/metadata.name In [<ns>, ...ingressAllowNamespaces]`）**，不放行 `SystemNamespaces` / `Gateway`（监控与网关不挂载 RoCE 网卡）。
     - **关键实测避坑**：上游 `telekom/multi-networkpolicy-nftables:v0.4.1` 存在两处实现细节：① 省略 `namespaceSelector` 的裸 `podSelector: {}` 会扫描全集群所有 Namespace 导致隔离失效；② 多个纯 `namespaceSelector` peer 在同一规则中会因共享 `<all>` 注释哈希碰撞导致后者覆盖前者。采用单条 `matchExpressions`（`In` 列表）可同时彻底规避两处问题，且每个方向只生成一个 `nft` IP 集合。
   渲染产物示例：
   ```yaml
   apiVersion: k8s.cni.cncf.io/v1beta1
   kind: MultiNetworkPolicy
   metadata:
     name: namespace-roce-isolation
     namespace: team-alpha
     labels:
       app.kubernetes.io/managed-by: workspace
       workspace.scclabs.dev/owner-kind: NamespaceNetwork
     annotations:
       k8s.v1.cni.cncf.io/policy-for: spiderpool/hca
   spec:
     podSelector: {}
     policyTypes: [Ingress, Egress]
     ingress:
       - from:
           - namespaceSelector:
               matchExpressions:
                 - key: kubernetes.io/metadata.name
                   operator: In
                   values: [team-alpha]
     egress:
       - to:
           - namespaceSelector:
               matchExpressions:
                 - key: kubernetes.io/metadata.name
                   operator: In
                   values: [team-alpha]
   ```
4. **生命周期同步、清理与安全基线告警（[internal/controller/namespacenetwork_controller.go](../../internal/controller/namespacenetwork_controller.go#L174-L298)）**：
   - 在 `reconcilePolicies` 中：满足条件时 SSA `apply` 该对象；当 `isolateCrossWorkspace: false` 或 `policyFor == ""` 时，幂等删除 `namespace-roce-isolation`；
   - **安全基线联动检查（防漏洞 1）**：当已下发 `MultiNetworkPolicy` 但检测到 `curNS.Labels["workspace.scclabs.dev/security-policy"] != "enforce"` 时，将 `Ready` Condition 的 `Reason` 置为 `DegradedUnprotectedPodNetns`（Message 提示目标 Namespace 未开启 `security-policy=enforce`，容器可能通过 `CAP_NET_ADMIN` 绕过 Pod 内 RoCE 防火墙）；
   - 在 `deletePolicies` 中：当 `MultiNetworkPolicyInstalled` 为真时一并删除 `namespace-roce-isolation`；
   - 在 `SetupWithManager` 中：若 `MultiNetworkPolicyInstalled` 为真，添加 `Watches` 监听带 `owner-kind=NamespaceNetwork` 标签的 `MultiNetworkPolicy`，防止误删后失步。

### 3.3 准入控制精确收口 `network-status` 防伪造投毒

由于租户在自身 Namespace 内拥有 `pods` 的 `update`/`patch` 权限（见 [workspace-edit.yaml](../../charts/workspace/templates/rbac/workspace-edit.yaml#L36-L44)、[workspace-external-runner.yaml](../../charts/workspace/templates/rbac/workspace-external-runner.yaml#L27-L35)），必须防止恶意租户或误授权的其他 NS SA 篡改 Pod 的 `k8s.v1.cni.cncf.io/network-status` 写入他人 RoCE IP 欺骗 `multi-networkpolicy-nftables`：

1. **Webhook 剥离（[internal/webhook/pod_webhook.go](../../internal/webhook/pod_webhook.go#L119-L122) 与 [#L415-L417](../../internal/webhook/pod_webhook.go#L415-L417)、[internal/webhook/workload_webhook.go](../../internal/webhook/workload_webhook.go#L412-L414)）**：
   - 移除 `multusStatusAnnotations` 豁免：非授信调用者 `CREATE` Pod 时，`stripProtectedCNIAnnotations` 直接剥离所有 `k8s.v1.cni.cncf.io/*`（含预填的伪造 `network-status`）；Workload 模板提交任何 `k8s.v1.cni.cncf.io/*` 注解一律拒绝。
2. **Helm 配置与 VAP `tenant-policy` 精确限定 Multus SA（防漏洞 4，见 [charts/workspace/values.yaml](../../charts/workspace/values.yaml) 与 [tenant-policy.yaml](../../charts/workspace/templates/admission/tenant-policy.yaml#L140-L145)、[#L339-L346](../../charts/workspace/templates/admission/tenant-policy.yaml#L339-L346)）**：
   - 在 `values.yaml` 的 `admissionPolicy` 下增加可配置的 Multus 状态写入账号白名单 `cniStatusServiceAccounts`，默认值为：
     ```yaml
     admissionPolicy:
       cniStatusServiceAccounts:
         - system:serviceaccount:spiderpool:spiderpool-agent
         - system:serviceaccount:kube-system:spiderpool-agent
         - system:serviceaccount:kube-system:multus
         - system:serviceaccount:kube-system:kube-multus-ds
         - system:serviceaccount:spiderpool:multus
     ```
   - 在 `tenant-policy.yaml` 新增专用变量 `isMultusController`（替代范围偏宽的 `isSystemController`）：
     ```cel
     - name: isMultusController
       expression: "request.userInfo.username in [{{ $cniStatusCEL }}]"
     ```
   - `hasCNIAnnotation`（用于 `CREATE` 校验）：移除 `!(k in ['k8s.v1.cni.cncf.io/network-status', 'k8s.v1.cni.cncf.io/networks-status'])` 豁免，禁止 `CREATE` 阶段携带 `network-status`；
   - `UPDATE` 不可变校验（第 340、344 行）：将无条件豁免改为**仅 `isMultusController` 可新增/变更 `network-status`**：
     ```cel
     (variables.isMultusController && k in ['k8s.v1.cni.cncf.io/network-status', 'k8s.v1.cni.cncf.io/networks-status'])
     ```
     注：租户账号或其他控制器（`isMultusController == false`）在 `UPDATE` Pod 其他字段时，只要未改动已有的 `network-status` 值，仍由后续 `oldObject.metadata.annotations[k] == object.metadata.annotations[k]` 分支正常放行；一旦试图新增、篡改或删除 `network-status` 立即被 VAP 拒绝。

### 3.4 Manager RBAC 对齐

1. 在 [internal/controller/namespacenetwork_controller.go](../../internal/controller/namespacenetwork_controller.go#L56-L58) 补充 kubebuilder 注解：
   ```go
   // +kubebuilder:rbac:groups=k8s.cni.cncf.io,resources=multi-networkpolicies,verbs=get;list;watch;create;update;patch;delete
   ```
   执行 `make manifests` 自动更新 `config/rbac/role.yaml`。
2. 在 [charts/workspace/templates/rbac/manager-role.yaml](../../charts/workspace/templates/rbac/manager-role.yaml#L183-L208) 的 `{{- if or $ws $net }}` 块内同步追加 `k8s.cni.cncf.io` `multi-networkpolicies` 的读写权限。租户侧 `ClusterRole`（`workspace-admin`/`edit`/`external-runner`）保持不包含 `k8s.cni.cncf.io` 权限，租户无法删改策略对象。

---

## 4. 研发改动清单与校验命令

遵守 [AGENTS.md](../../AGENTS.md) 开发红线（不手改生成物、不使用 `sort`、日志满足 `logcheck`）：

| 模块 | 涉及文件 | 改动摘要 |
| --- | --- | --- |
| 平台配置 | `pkg/platform/config.go`、`pkg/platform/config_test.go` | 新增 `Network.RoCEPolicyFor` 及从 `InstanceTypes.RDMA.Annotations` 自动提取 NAD 的函数与单测 |
| API 探测与命名 | `pkg/kf/types.go`、`pkg/naming/naming.go` | 新增 `MultiNetworkPolicyGVK`、`MultiNetworkPolicyInstalled` 与 `NamespaceRoCENetworkPolicyName` |
| 网络控制器 | `internal/controller/network_shared.go`、`internal/controller/namespacenetwork_controller.go`、`internal/controller/namespace_modular_test.go` | 构建/对账/清理 `MultiNetworkPolicy`、存量 NS 缺失 `security-policy=enforce` 告警、可选 `Watches`、kubebuilder RBAC 与 envtest 用例 |
| Webhook 与 VAP | `internal/webhook/{pod,workload}_webhook.go`、`charts/workspace/{values.yaml,templates/_helpers.tpl,templates/admission/tenant-policy.yaml}`、`internal/webhook/pod_webhook_test.go`、`internal/controller/vap_admission_test.go` | 新增 `cniStatusServiceAccounts` 与 `isMultusController` 精确收口 `network-status` 写权限，补充防伪造回归测试 |
| Helm 与文档 | `charts/workspace/templates/rbac/manager-role.yaml`、`docs/{crd,deployment,security}.md` | 同步 Manager RBAC 与配置说明 |

本地完整校验命令：

```bash
make manifests generate fmt vet
make lint
make test
make helm-lint
```

---

## 5. 生产灰度上线步骤（零中断）

按以下顺序推进，全程不影响运行中的训练任务：

1. **节点底座与 Multus SA 核查**：
   - 在各 RDMA 节点确认 `rdma system show` 为 `netns shared`、`nf_tables` 模块已加载；
   - 执行 `kubectl get ds -A -o wide | grep multus` 核实集群实际运行的 Multus DaemonSet 所用 `namespace` 与 `serviceAccountName`，确保包含在 Helm `admissionPolicy.cniStatusServiceAccounts` 列表中。
2. **安装 CRD（无副作用）**：`kubectl apply` 安装 `multi-networkpolicies.k8s.cni.cncf.io` CRD，此时无策略对象，数据面零变化。
3. **升级 `workspace` Helm Release**：升级 Operator 与 VAP；`NamespaceNetworkReconciler` 探测到新 CRD 后自动在各隔离 Namespace 生成 `MultiNetworkPolicy/namespace-roce-isolation`（同时检查是否有独立存量 NS 触发 `DegradedUnprotectedPodNetns` 告警并补齐标签）。
4. **单节点灰度 DaemonSet（及可选 Fail-Closed 插件）**：先给 1~2 台空闲或测试 RDMA 节点打灰度标签启动 `multi-networkpolicy-nftables` 并配置 Prometheus 不可用告警，跑通第 6 节验收用例后，放开至全部 `workspace.scclabs.dev/rdma=true` 节点。

---

## 6. 验收测试标准（Checklist）

准备两个隔离的 Workspace / Namespace（`ws-a` 与 `ws-b`，均开启 `isolateCrossWorkspace: true`），各启动一个 2 节点满卡 `rdma=true` 测试任务（获取 `ws-a` Pod 的 RoCE IP `$IP_A1`、`$IP_A2`，以及 `ws-b` Pod 的 RoCE IP `$IP_B1`）：

| 编号 | 验收项 | 执行命令 / 验证方法 | 预期结果 |
| --- | --- | --- | --- |
| **AC-1** | 策略自动投影与清理 | `kubectl -n ws-a get multi-networkpolicy namespace-roce-isolation -o yaml` | 自动生成策略，`policy-for` 准确指向集群 RoCE NAD；将 `isolateCrossWorkspace` 改为 `false` 后策略自动删除 |
| **AC-2** | 同 NS RoCE IP 控制面与训练互通 | 在 `ws-a` Pod1 内执行 `ping -c 2 $IP_A2`、指定 `NCCL_SOCKET_IFNAME=net1` 及 `eth0` 分别跑 `all_reduce_perf` / `ib_write_bw` | Ping 通，两种 `NCCL_SOCKET_IFNAME` 下 RDMA 建链与带宽均达到线速基线 |
| **AC-3** | 跨 NS RoCE IP TCP/UDP/ICMP 阻断 | 在 `ws-a` Pod1 内对 `ws-b` 的 `$IP_B1` 执行 `ping -c 2 -W 2 $IP_B1`、`nc -zv -w 2 $IP_B1 22` 及 `ib_write_bw $IP_B1` | 全部超时丢包（100% packet loss / Connection timed out），无法跨 NS 建链 |
| **AC-4** | 容器内自清空防火墙防逃逸 | 在 `ws-a` Pod1 容器内（root 身份）执行 `nft flush ruleset` 或 `iptables -F` | 返回 `Operation not permitted`（无 `CAP_NET_ADMIN`） |
| **AC-5** | `network-status` 精确白名单防投毒 | 分别用 `ws-a` 租户 kubeconfig 与非 Multus 系统 SA 执行 `kubectl -n ws-a annotate pod <pod> k8s.v1.cni.cncf.io/network-status='[...]' --overwrite` | 均被 `tenant-policy` VAP 拒绝（`Forbidden`）；仅 Multus SA 可正常回写 |
| **AC-6** | 存量 NS 缺失安全护栏检测 | 在未打 `security-policy=enforce` 的测试存量 NS 创建 `NamespaceNetwork` | `kubectl get nsnet <ns>` 显示 `Reason=DegradedUnprotectedPodNetns` 告警；补打标签后恢复正常 `Ready` |
| **AC-7** | `ingressAllowNamespaces` 白名单联动 | 在 `ws-b` 的 `NamespaceNetwork` 配置 `ingressAllowNamespaces: [ws-a]` 且对称放行后重试 | 按预期打通授权方向，移除后立即恢复阻断 |

---

## 7. 应急回滚预案

若上线后发现异常阻断，可在 **10 秒内无损回滚**，不影响已建立的 RDMA 训练连接：

```bash
# 删除 DaemonSet（停止下发新规则；若启用了 2.4 节 CNI 预置钩子，需同步从 SpiderMultusConfig 移除该钩子）
kubectl -n kube-system delete ds multi-networkpolicy-nftables
```

若某个别存量运行中 Pod 残留 `nftables` 过滤规则（由于租户容器本身不维护任何自定义 `nftables` 表），可在对应宿主机按容器 PID 直接查看并清空 Pod `netns` 内的过滤规则，无需重启训练 Pod：

```bash
nsenter -t <container-pid> -n nft list tables
nsenter -t <container-pid> -n nft flush ruleset
```
