# EasyTier · P2P 连接改进实施计划

**待确认，尚未实施**　2026-12-26　[实验分支](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/tree/experimental/p2p-connectivity)　[基线 4f2a673](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/tree/4f2a67346b1c6312324ff330f71ff5f497feb843)

[十项决定与现版验证](research/p2p-experiments.md) · [双对称 NAT 的 54 轮隔离实验](research/dual-nat-observations.md)

## 你会在哪儿看到什么

8 个已选功能共用 4 个位置。桌面 GUI 和 Web 用相同的名称和逻辑。下面是交互草图，数据只作示意。

| 页面 | 位置 | 一次操作能做的事 | 合并项 |
| --- | --- | --- | --- |
| 运行状态 | NAT 信息 | 对照 UDP、TCP 的类型、测量时间和这次有没有测到 | 01＋07 |
| 运行状态 | 对端列表 | 点开一台设备，同时看每条连接的流量和各协议的打洞原因 | 02＋03 |
| 网络设置 | 设备对的直连协议 | 选一次，决定怎样找直连，以及新流怎样选直连 | 04＋05 |
| 网络设置 | 高级设置 | 一个「增强 UDP 打洞」开关，默认开，关闭恢复现有 UDP 流程 | 08＋09 |

```text
运行状态
  UDP    端口受限    上次成功 20:31    本次成功
  TCP    端口保留    上次成功 20:20    本次超时，显示历史结果

  ▸ 设备 C    中继
  ▾ 设备 B    直连    2 条连接
      连接               本次发送    本次接收      RTT     心跳探测失败率
      UDP · IPv4          24 KB        5 KB       26 ms        0%
      FakeTCP · IPv4  默认  200 B      160 B        2 ms        0%
      自动打洞    UDP 已建立    FakeTCP 已建立    TCP 本机已禁用

网络设置
  设备 A ↔ 设备 B    直连协议  [ FakeTCP 优先 ▾ ]
  设备 A ↔ 设备 C    直连协议  [ 自动         ▾ ]
  高级设置           增强 UDP 打洞  [ 开 ]
```

**读图要点**　默认标记表示本机为新流选择的缓存连接。图中旧流仍可能通过 UDP 发送。调成「仅 FakeTCP」后，符合新规则的直连才能承载新业务，正在使用的连接不被强制拆掉。中继能否使用取决于既有路由和限制。没有进入 EasyTier 的游戏流量不受此设置影响。

**范围**　06 活跃流提前切换已排除。10 双对称 NAT 只交付研究。18 轮双端 TCP 对称、仅开 FakeTCP 自动打洞的基线中，双方都没有发起直连。不能以调高优先级、打开增强 UDP 或延长等待承诺解决这个限制。

## 状态页 A · NAT 类型和探测时间（01＋07）

### 用户能区分哪些情况

| 最近一次结果 | 类型栏 | 时间与状态 |
| --- | --- | --- |
| 刚启动，尚未完成 | 未测得 | 等待首次结果 |
| 得到已知分类 | 显示本协议类型 | 更新本协议的成功时间，显示成功 |
| 探测返回 Unknown | 本次未知 | 如有历史，另标上次有效类型与时间，不刷新成功时间 |
| 探测出错 | 无历史则未测得，有历史则标明历史 | 区分明确超时与一般失败，保留上次成功时间 |
| 旧节点只提供类型 | 有什么就显示什么 | 分协议时间或状态未提供 |
| 其他节点的路由通告 | 显示对端通告的类型 | 不将路由刷新时间当成对端探测时间 |

FakeTCP 参考 TCP 的探测结果。NoPAT 译为「端口保留」，FullCone 保留原类型名称及解释。只说明检测时的映射表现，不据此断定有独立公网地址或能接受任意入站连接。未知枚举保留可辨认的值，支持数字和字符串两种表示。

### 数据从哪里来

1. 在 [STUN 采集器](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/stun/collector.rs#L288-L380) 的两个既有任务各自完成时，单独记录本次结果、观测时刻、上次有效类型和成功时刻。结果与时间按同一次采样读取。第一次就报错也应可见，不能被当前空结果的提前返回吞掉。历史记录只用于显示，不回填打洞判定，不加探测、不改重试节奏。
2. 保留 [StunInfo](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-proto/proto/common.proto#L246-L253) 原来的类型和合并时间。拟在本机管理快照中用可选字段提供分协议观测。沿用 [GUI 和设备管理的运行快照](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/management/full/instance_info.rs#L38-L78)，由 [Status.vue](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/frontend-lib/src/components/Status.vue#L228-L241) 同一个展示组件渲染本机与对端。对端当前只通告类型，不扩大路由通告的时间数据。
3. 中央 Web 的成员抽屉走 [list_route 和 list_peer](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/frontend/src/modules/api.ts#L410-L425)。[当前 list_peer](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/management/instance_rpc/mod.rs#L439-L464) 只填 peer_infos。拟在同一回复带回必要的本机观测摘要，前端保留可选字段与原数组兼容。只读所需字段，避免把完整节点配置送到前端。部分请求失败时分别降级，不能把其他设备的旧值填进来。

**验收**　同一 UDP 类型搭配两种 TCP 类型、UDP 成功而 TCP 超时、首次双失败、明确未知、换网后结果恢复、只返回旧时间戳，逐项核对。用 R02、R03 验证两行独立，用 X02、X03 验证未测得与旧结果。显示历次成功时间时采用用户所在地时间，跨日显示日期。

## 状态页 B · 点开一个对端看连接和原因（02＋03）

**一个展开面板，上半看现在，下半看最近一次尝试。** 各行默认收起，点击或按回车展开。刷新时保持展开，切换实例或目标成员时清掉旧状态。只有中继、没有直连记录的对端同样能展开。界面示例中的「设备 B」和「设备 C」均可点。

### 上半 · 每条连接各算各的

- 从 [PeerInfo、PeerConnInfo 和 Route](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-proto/proto/api_instance.proto#L23-L93) 获取直连、默认连接与路由。按实例、当前被管理设备、当前对端 ID、连接 ID 归组，兼容 UUID 结构与字符串。相同协议的两条连接仍分两行。识别真实隧道类型及外层地址族，缺失时显示「未提供」。中继的下一跳与目的设备分开，不能把到中继的 RTT 写成到目的设备的直连 RTT。
- 摘要若有有效默认连接，延迟与心跳失败率只取该连接。只有一条有效连接时可显示其读数，但不补造默认标记。多条且无有效默认时显示「多连接，展开查看」。[现有汇总函数](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/frontend-lib/src/modules/statusDisplay.ts#L50-L136) 的反例是把一条的 17 ms 和另一条的 35% 拼在一起。调整返回顺序后也必须显示一致。
- 对连续两次有效快照分别做发送和接收累计字节差，标明实际采样间隔。保留 Web 已有累计数。新连接、重建、掉线、缺帧、计数减小或时间异常时重新建立基准，先显示「—」。旧快照被本地计时器重复读取时不生成假零。用能精确处理 64 位计数的方式相减，避免大流量后出现跳变。
- [心跳探测](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/peers/conn/peer_conn_ping.rs#L290-L390) 的窗口最多 100 个结果，间隔会变化，部分重试能通过业务回显确认存活。保留已有算法，标「心跳探测失败率」。无法区分无样本和零失败时，拟补可选的样本有效性信息。无样本、不完整旧值和真正的 0% 要能区分。增量含控制包，不能直接认作某款游戏的码率或丢帧率。

### 下半 · 为什么还没连上

| 当前事实 | 诊断示例 | 核对样本 |
| --- | --- | --- |
| 尚无合法尝试 | 本机已禁用、设备对规则排除、等对端发起、已有直连、分类未知、双方对称 | R01、X02 |
| 协调未完成 | 对端未提供服务、请求超时、等待下次尝试 | X01 |
| 已尝试，没建立 | 已开始但未确认双向连接，或已明确知道的失败阶段 | R04、R05、X03 |
| 路径可用或已断开 | 当前 UDP 直连，最近一次 FakeTCP 跳过。也可同时有多种直连 | X00、X04、X05 |

按实例、对端、协议在内存保留最近的结构化判断、发生时间、发起角色和已有的退避期限。记录 [TCP 与 FakeTCP](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/tcp.rs#L823-L887) 及 [UDP](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/udp/task.rs#L42-L82) 的实际分支和异步完成结果。不要解析日志文案。Unknown 和 Symmetric 会共用一条跳过日志，服务不存在也无法区分旧版或手动关闭。回退监听已成功时，迟到的超时、取消事件不能覆盖该轮成功。当前可用路径以连接与路由快照为准。

把诊断放进管理回复中可独立于直连列表读取的部分，按对端 ID 关联，覆盖只有路由的节点。对端移除或实例终止后释放。不保存长期历史、不上传遥测。GUI 和 Web 设备管理复用状态组件，中央 Web 复用 [现有抽屉连接表](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/frontend/src/components/NetworkDetail.vue#L1511-L1533)。沿用现有采样和刷新周期，抽屉切换成员或关闭后丢弃迟到请求。旧节点不提供的原因直接标缺失。

**验收**　重放两条不等延迟的连接并调换顺序、默认项消失、同协议双连接、无直连、零失败与缺失、字节回退、连续切换成员、只返回一半结果。确认折叠状态独立、同一读数可追溯到对应连接，失败原因不会覆盖实际连接状态。

## 设置页 C · 一对设备共用一个协议菜单（04＋05）

### 一次选择，同时影响两个环节

选定对端后，一个下拉菜单列出全部七种模式。恢复「自动」就移除本对设备的覆盖。其他设备不跟着改。

| 下拉菜单 | 自动打洞 | 新业务流选择直连 |
| --- | --- | --- |
| 自动 | 完全沿用现有调度 | 沿用当前选路 |
| FakeTCP 优先 | 先找 FakeTCP，其他可用协议可兜底 | 有可用 FakeTCP 就优先，否则按现有规则 |
| UDP 优先 | 先找 UDP，其他可用协议可兜底 | 有可用 UDP 就优先，否则按现有规则 |
| TCP 优先 | 先找普通 TCP，其他可用协议可兜底 | 有可用普通 TCP 就优先，否则按现有规则 |
| 仅 FakeTCP | 只允许 FakeTCP 自动打洞 | 直连只用 FakeTCP |
| 仅 UDP | 只允许 UDP 自动打洞 | 直连只用 UDP |
| 仅 TCP | 只允许普通 TCP 自动打洞 | 直连只用普通 TCP |

**具体例子**　A ↔ B 设「仅 FakeTCP」，A ↔ C 设「UDP 优先」，B ↔ C 不配置。假如 A 与 B 只剩一条手动 TCP 直连，A 到 B 的新业务不能借它直发。若允许中继并有另一条实际可用的中继路径，可走中继，否则显示无符合条件的路径。A 与 C 可用其他已允许的直连兜底。B 与 C 继续沿用本来设置。保留初始节点、管理通信和既有 ACL，中继各跳不保证是所选协议。

### 先把规则对应到正确的成员

- **中央 Web**　拟用网络 ID 和排序后的两名成员 ID 表示一对。无论从 A 还是 B 编辑，都显示同一规则。沿用[网络成员模型](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/src/central_network/model.rs#L105-L116)和[成员变更入口](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/src/central_network/service.rs#L692-L732)。在现有变更锁内一次校验、一次保存两端对应设置，再分别下发，任一端无法编译就不写入半条规则。普通成员设置的覆盖、重置、旧表单回写不得意外擦掉另一端规则。删除成员时清理引用，重加即便同名也不继承。
- **运行时**　[配置编译器](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/src/central_network/compiler.rs#L79-L97)给同一网络各成员相同的实例 ID，故不能用它区分中央成员。运行期 Peer ID、主机名和虚拟 IP 也不能作为永久键。[已有成员组](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/src/central_network/compiler.rs#L659-L682)依赖 ACL，不能假设一定存在。建议通过已有路由元数据附带一个可选的、只在该网络内有效的成员标识，供规则与当前 Peer ID 关联。该字段只用于偏好匹配，不发布机器 ID、密钥或其他设备对的规则，不改变身份验证和访问权限。
- **桌面 GUI 与独立设备管理**　沿用现有可编辑范围，只改当前节点的出站和打洞行为。对独立配置，仅在实例标识可持久、唯一且与目标网络对应时使用它。中央托管设备遵循中央设置与原有只读权限。临时标识、重复值或旧端缺失时不猜目标，显示「尚未匹配」及原因，不宣称已强制生效。
- **生效状态**　中央保存成功、A 已应用、B 已应用分别核对。单端离线时显示待同步。双方强制模式互斥时报告冲突，不能偷换成自动。单端规则只能保证该端可判断的方向，不能承诺旧对端的回包协议。

### 让菜单确实生效

1. **建立候选**　把同一套判断用于 [UDP 任务](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/udp/task.rs#L42-L82)、[TCP 与 FakeTCP 的发起和接收](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/tcp.rs#L553-L590)。先执行现有 P2P、延迟打洞、对称型限制、协议开关与主被动资格，再应用设备对选择。首选没有尝试资格时直接显示原因。优先模式在首选不能成立时允许兜底。非首选先连上时，仅对设置了规则且仍缺少目标协议的设备放宽「已有直连」判断。保持退避、去重及取消，不让双方重复建同一条连接。
2. **区分连接来源**　[对方公开的监听地址](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/direct/mod.rs#L421-L475)、手工初始节点和 NAT 自动打洞是三条不同路径。保留手工配置。自动连接监听地址时也核对目标协议和重复连接判断，不能因另一条已连而永远找不到首选。「禁用 TCP 打洞」仍阻止 TCP 自动打洞，不能当成关闭所有手动 TCP 通道。普通 TCP 和 FakeTCP 严格区分。按实际隧道类型识别平台后缀与 IPv4、IPv6，不把 QUIC、WireGuard、WebSocket 当成普通 UDP 或 TCP。
3. **发送新流**　在[发送入口](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/peers/peer_manager.rs#L3575-L3647)保留现有中继限制及延迟优先对下一跳的选择。直连候选先按规则过滤或优先，再用[现有排序](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/peers/conn/peer.rs#L39-L53)同类择优。限定范围为匹配设备对的业务数据，不能误伤管理 RPC、保活、组网与其他设备的转发。规则变化、连接新增或关闭时，重算受影响的新流默认项。
4. **保护旧流**　[当前 4,096 个绑定桶](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/peers/conn/peer_flow.rs#L16-L29)允许碰撞复用。用例先构造同桶的两个不同流。拟在已有容量和空闲回收机制内辨认原流，核对协议、源和目的地址及端口这五项信息，不能仅靠桶号、连接 ID 或规则年代。活跃的旧绑定保持，空闲 120 秒或原连接失效后重新选择。不确定是否为原流时不得借用与当前强制规则冲突的连接。分片或没有可用流标识的数据也必须过直连过滤。验证自动模式的原行为与内存边界。
5. **验证真中继**　[最少跳数查询](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/peers/conn/peer_map.rs#L210-L234)可能仅因有在线连接就再次返回目的设备。走[中继发送](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/peers/relay_peer_map.rs#L130-L155)前必须拥有符合现有规则的其他下一跳，排除自环和错误直发。仅 P2P、禁止中继或无此路径时报告不可用，不临时放开限制。

**验收**　七种模式各测 A→B、B→A，第三台 C 作无关设备对照。交叉覆盖较慢首选、晚到首选、首选失败、已有手动或 IPv6 连接、对端禁用、允许或禁止中继、双方冲突、规则撤销、重启改名与 IP 变化。旧流先发、切规则后再另开新流，两端按流序号、独立通道计数与收包共同核对。不能仅凭列表顺序、默认标记或 ping 通判定成功。

## 设置页 D · 一个「增强 UDP 打洞」开关（08＋09）

放在原有 UDP 打洞设置附近。开关控制本节点，两项各按适用条件运行，互不要求另一项先命中。保留已有「禁用 UDP 打洞」，不给 08 和 09 分别添加选项。

| 保存值或限制 | 面板显示与生效行为 |
| --- | --- |
| 新内核未设置，或明确开启 | 显示开。只有原有 UDP 自动打洞允许时才运行符合条件的增强 |
| 明确关闭 | 两项都关，完整保留 KDU 原有 UDP 流程、重试和其他协议 |
| 节点禁用 UDP 打洞、现有 P2P 规则不允许 | 保留保存值，显示当前不生效及原因，不发起增强尝试 |
| 设备对为「仅 TCP」或「仅 FakeTCP」 | 对这对设备不生效，其他允许 UDP 的设备对不受牵连 |
| 旧节点不支持 | 标明未支持或无法确认。不能把新表单默认开写成旧内核已启用 |

### 08 · 让有用的出口样本先发挥作用

参照 [EasyTier #2916](https://github.com/EasyTier/EasyTier/pull/2916) 核对过的版本 `953173a`，只评估适用的 UDP 改动。补丁能匹配目前的代码，仍需单独验证行为和许可。保留[既有资格矩阵](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/udp/common.rs#L81-L151)与[现有直接尝试](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/udp/client.rs#L350-L384)。在本端为难预测对称型、对端满足原有条件且有 IPv4 监听地址时，按观测到的外部 IPv4 地址分组评估本轮样本。不同外部地址的样本不能混用，同一个地址也不保证路径一致。

拟沿用参考补丁为这个额外阶段设置的 **5 秒总上限**，包含采样与连接确认，不能按候选数量累加。无合适样本、覆盖不到目标出口、失败或超时就结束这一阶段并继续原有回退。用户取消、规则已禁用或实例停止则终止，不再启动回退。保留已有 STUN 配置，不引入额外公网服务。该项不改变两端 UDP 映射都难以预测时的判定，也不改变 TCP、FakeTCP 或 IPv6 的打洞方法。

### 09 · 首个候选只有单向回包时保留其他候选

先用可重复的单向故障验证 [UDP 候选收集](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/udp/socket_array.rs#L93-L120)、[客户端选择](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/udp/client.rs#L525-L586)、[监听侧处理](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/udp/server.rs#L957-L1008)和[会话确认](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/socket/udp/layer.rs#L908-L982)。收到一次打洞反馈只能说明看到了候选。当前代码已经处理了一部分来源地址变化，先写能证明缺口的用例，已能通过的情形保留并做回归。

在原尝试的时间和并发范围内，让其余有效候选等到有一条通过现有会话与对端校验。实际来源与预估地址不同，必须关联本轮事务和预期会话。迟到、错配或重复反馈不能替代合法确认。首条完成后只接纳一次，释放其余等待任务、套接字与登记。没有成功路径时沿用原有失败处理。只改建链期，不为旧流复制数据或切换通道。

**验收**　同一组条件分别测试开、关、缺省和不允许 UDP。覆盖同出口与多出口、无样本、首选失效、首个候选单向而第二个双向、预估地址变化、两个候选同时成功、迟到反馈、旧端配新端、中途取消和连续重试。记录首个可用时间、回退时间、双向收包、额外流量、CPU、内存及任务和套接字回收。证明没有降低旧路径成功率前，不将增加的尝试数当成改善。

## 跨面板的配置与交付顺序

### 配置如何保存、下发和回读

- **配置字段**　一个可区分缺省与显式关闭的布尔值，一份每对设备只有一个模式的规则。沿用现有配置与管理接口，规则列表区分「未传，不改」和「明确清空」。字段名和编号在编码时与完整协议表核对。沿 [Flags](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-proto/proto/common.proto#L8-L21)、[NetworkConfig](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-proto/proto/api_manage.proto#L23-L45)、内核 `config/api_input.rs`、`config/toml.rs`、`instance/config.rs` 到前端 [network.ts](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/frontend-lib/src/types/network.ts#L378-L428) 逐级验证。用仓库已有代码生成流程更新类型，保留现有字段及 CLI 用法。
- **两个入口**　[桌面 GUI](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-gui/src/pages/index.vue#L590-L600) 与 [Web 设备管理](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/frontend/src/components/DeviceManagement.vue#L45-L56) 通过 RemoteManagement 复用 Status 与 Config。另接入中央 Web 的[成员编辑](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/frontend/src/components/NetworkDetail.vue#L1318-L1336)和[节点抽屉](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/frontend/src/components/NetworkDetail.vue#L557-L591)。相同数据沿用共享组件和文案。只读设备保持只读。检查中文、英文、桌面宽屏与 390 像素窄屏，不只靠颜色显示状态。
- **运行时生效**　[当前增量更新](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-proto/proto/api_config.proto#L17-L40)只覆盖部分设置。[配置协调](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/src/client_manager/runtime_reconcile.rs#L628-L656)遇到不能增量更新的字段可能要求重新运行。拟沿用[已有能力声明](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-proto/proto/web.proto#L24-L33)，支持新字段的节点按差异更新，回读有效值。只改这两项时不得靠重启来刷新选路。旧端不识别、缺少回读或需要重启时标明未应用，不静默重启或谎报成功。
- **兼容性**　本地模拟已发现旧表单会丢弃未知字段。新管理端须保留旧请求没提及的新值，更新规则时也保留原有其他设置。验证新旧 GUI、Web、内核混用与缺省配置导入。未经修改的整套旧版编辑器和旧后台无法保证认识新字段，回退前保留原配置副本。

### 实施与验收顺序

| 顺序 | 同一批完成的内容 | 可交给你验收的依据 |
| --- | --- | --- |
| 1 | 状态 A 的分协议快照、缺值处理和两个前端入口 | 同一设备的 TCP 失败、UDP 成功、换网恢复三组截图及字段对照 |
| 2 | 状态 B 的连接统计、折叠交互与诊断记录 | 原来会拼错的 17 ms / 35% 反例、X01 至 X05 诊断重放、两次采样收发差 |
| 3 | 设置 C 的身份、配置往返、七模式、建链与新流选择 | 三台隔离设备的双向矩阵，重启、冲突、真中继与新旧流结果 |
| 4 | 设置 D 的单开关、出口观测、候选确认与回退 | 开关对照、故障注入、失败耗时与资源释放结果 |
| 5 | 四个区域一起复核 | Windows 和 Linux 构建结果、桌面与 Web 操作记录、旧配置往返、回退演练和未覆盖项 |

**实施前基线**　已验证 54 轮 NAT 隔离实验、5 轮既有流量实验、69 个 Windows 核心用例、71 个共享前端用例、42 个本地 Web 面板用例。浏览器用例使用已有的 Chromium Headless Shell 1223 代替工具预期的 1228。以上是现版本的对照，尚无任何新增功能的实测成绩。

**回退与验收边界**　功能层先把设备对恢复「自动」，将「增强 UDP 打洞」明确关掉，复测旧行为。版本层在隔离环境用之前的程序和配套配置副本恢复，核对原配置、可达性及规则清理。实验分支不修改默认分支。获准实施后先给出本地测试结果供人工验收，不自动提交、推送、发版或替换现网。

## 请确认的实施范围

是否按上述四个区域实施 8 项功能？本稿建议中央 Web 一次编辑一对设备并分别确认下发，独立 GUI 只改本端。「仅」限制新业务的直连，允许按原策略走实际存在的中继，已有可用流不主动迁移。第 06 项继续排除，第 10 项保留为研究。
