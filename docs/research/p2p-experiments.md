# EasyTier 实验分支 · P2P 连接功能选择清单

用户选择记录 · 2026-12-26 · 分支 [experimental/p2p-connectivity](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/tree/experimental/p2p-connectivity) · 基线 [KDU 4f2a673](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/tree/4f2a67346b1c6312324ff330f71ff5f497feb843/) · 对照 [FastP2P 2.0.233](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/README.md) 和 [EasyTier 上游 f7186de](https://github.com/EasyTier/EasyTier/blob/f7186de73ef4fbd63f1c0b778fbd56919977058a/README.md)

[按面板阅读实施计划](../p2p-connectivity-plan.md) · [查看第 10 项隔离实验](dual-nat-observations.md)

这轮先解决两个问题。怎样看出每条隧道正在传多少数据？怎样让指定的两台设备优先或只用某一种协议直连？双对称 NAT 研究关注能否建立新连接，不能直接解释已建立的串流为什么卡住。

第 01 至 05、07 至 09 项选入，共 8 项。第 06 项不加入。第 10 项只做隔离研究。已选功能处于待实现阶段。没有修改产品、生成发布版或更改已部署的服务。实验中的地址、速率和延迟均为隔离环境样本，不对应任何用户设备。下文提到的默认连接指本机发往一个对端时用于选择新流的缓存。

## 按界面归并的选择清单

编号沿用讨论顺序。桌面 GUI 和 Web 共用相同含义，下列八项合在两个页面的四个区域，避免重复配置。

| 区域 | 编号 | 确认的内容 | 涉及范围 | 决定 |
| --- | --- | --- | --- | --- |
| 状态页 · NAT 区 | 01 | 分别看 UDP 与 TCP 的 NAT 判定 | 桌面 GUI 和 Web 设备管理 | **已选，待实现** |
| 状态页 · NAT 区 | 07 | 分别显示 TCP、UDP 的探测时间与状态 | 第 01 项的 NAT 显示区与内核状态 | **已选，待实现** |
| 状态页 · 节点展开区 | 02 | 逐条隧道显示收发、默认连接和探测失败率，默认折叠，点击展开 | 桌面 GUI 和 Web | **已选，待实现** |
| 状态页 · 节点展开区 | 03 | 查看各协议打洞状态及原因，整合进第 02 项展开面板 | 内核、管理接口、桌面 GUI 和 Web | **已选，待实现** |
| 设置页 · 设备对策略 | 04 | 按设备对设置自动、优先或强制打洞协议 | 桌面 GUI、Web、配置和打洞调度 | **已选，待实现** |
| 设置页 · 设备对策略 | 05 | 按第 04 项的同一规则为新业务流选路 | 发送端、桌面 GUI 和 Web | **已选，待实现** |
| 设置页 · 增强 UDP 开关 | 08 | 增强 UDP 打洞，保留原有回退机制 | UDP 连接器、桌面 GUI 与 Web 的独立开关 | **已选，待实现** |
| 设置页 · 增强 UDP 开关 | 09 | 保留候选路径并验证双向可达性 | UDP 会话建立、桌面 GUI 与 Web 共用第 08 项开关 | **已选，待实现** |
| 不进入产品 | 06 | 活跃流提前切换到备用连接 | 保留现有恢复行为 | **不加入** |
| 不进入产品 | 10 | 双对称 NAT 的 TCP 与 FakeTCP 能力验证 | 仅离线实验 | **同意研究，不进入产品** |

## 状态页 · NAT 区

### 01 · 在状态页分开显示 UDP 和 TCP 的 NAT 判定

**已选，待实现**　用户确认「加入，GUI和Web都加，接着讲第二个」。

**用户看到的变化**　同一条设备记录可以展开看到两行，例如“UDP · 端口受限”“TCP · 端口保留（NoPAT）”。FakeTCP 打洞参考 TCP 行。未知、对端未提供、类型无法识别时给出缺失说明，不强行套用 NAT1 到 NAT4 编号。

**实际收益**　节点列表里同为 PortRestricted 的两个节点，其 TCP 检测结果可能不同。NoPAT 指检测中看到了端口保留，FullCone 在此处也只表示客户端基于映射观测作出的分类。两者都不足以证明陌生来源可入站，也不保证 FakeTCP 一定能打通。

**工作量和边界**　先覆盖桌面 GUI 与 Web 设备管理共用的状态页。中央网络成员抽屉是另一套组件，若要同步显示，先核对代理 RPC 的返回值。保留 CLI 表格列与 JSON 字段，沿用已有数据，不增加探测流量，不修改存储、打洞或路由。

**验收**　同样的 UDP 分类配上两种不同 TCP 分类时能看出差别。旧节点缺值、数字枚举、字符串枚举、未知枚举和窄屏均有合理显示。新增显示不暴露网络密码和配置全文。

证据见 [GUI 入口](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-gui/src/pages/index.vue#L590-L600)、[Web 入口](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/frontend/src/components/DeviceManagement.vue#L45-L56)、[当前只读 UDP 的状态组件](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/frontend-lib/src/components/Status.vue#L228-L241)、[两种字段均已存在](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/frontend-lib/src/types/network.ts#L518-L532)和 [TCP 判型](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/stun/client.rs#L502-L517)。

### 07 · TCP 和 UDP 分别显示探测时间和失败

**已选，待实现**　用户确认「好」。整合到第 01 项的 NAT 显示区，分别显示两类协议最近成功探测的时间与最新探测状态，保留现有探测频率。

**用户看到的变化**　例子是“UDP 本次成功，TCP 最近一次测量失败，正在展示上次结果”。区别于 01，本项需要内核分别维护观测时间、最近探测是否成功。先考虑本机或当前被管理的设备。没有来自对端的时间戳时不以本地读取时间替代。

**为什么有用**　同一实例的两个探测任务各自测量，却写入同一更新时间。一个协议成功刷新时，另一个可能仍是老结果。若后者返回错误，可保留历史记录。若成功返回 Unknown，语义又不同。已知结果受定时重测和重测通知影响。

**边界及验收**　首版只展示，不修改探测频率、探测服务器或打洞判断。模拟一个协议成功、另一个超时、随后换网再恢复。时间不能交叉刷新。远端传播新字段和据此自动重试均需另选。

证据见 [两个采集任务](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/stun/collector.rs#L288-L380)、[汇总记录](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/stun/collector.rs#L432-L473)、[远端路由通告](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/peers/route/peer_ospf_route.rs#L834-L850)。[RFC 5780](https://www.rfc-editor.org/rfc/rfc5780#section-2) 讨论了 NAT 行为随负载和时间变化的限制。

## 状态页 · 节点展开区

### 02 · 让每条隧道的统计各归各位

**已选，待实现**　桌面 GUI 和 Web 都加。节点的隧道详情默认折叠，点击展开。用户确认「加入，GUI和Web都加，默认折叠，点击展开，接着讲第三个」。

**用户看到的变化**　展开同一对端，可按连接查看协议、IPv4 或 IPv6、默认标记、最近一次刷新期间的上下行增量、往返延迟和心跳探测失败率。同协议有多条连接时各占一行。下例为演示数据。

| 隧道 | 默认标记 | 本次发送增量 | RTT | 心跳探测失败 |
| --- | --- | ---: | ---: | ---: |
| UDP | 暂无 | 24,000 B | 26 ms | 0% |
| FakeTCP | 暂无 | 200 B | 2 ms | 0% |

**实际收益**　识别“隧道已连接，但主要流量仍走另一条”。现有 Web 网络详情已经能查看每条连接的累计字节，不必重做一套表。关键是明确统计归属，并让两个采样间同一连接的增量可见。收发增量包括控制包，无法据此把每个包归到某款游戏。

**重要细节**　现有摘要在找不到默认连接时，延迟和丢包可能取自不同隧道。建议总览使用同一条有明确身份的连接，无法选择时标为多连接并引导展开。没有可用延迟样本时不把 0 ms 当成真实数据。现有 API 不提供完整探测样本数，不能凭空生成最近十秒的真实丢包率。

**验收**　调换连接返回顺序不应拼出一条不存在的链路。新连接第一帧、断线重建、计数回退和无默认连接时不显示虚假速率。无需新探测或后台上传。

证据见 [实际展示逻辑](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/frontend-lib/src/modules/statusDisplay.ts#L50-L136)、[现有 Web 连接表](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/frontend/src/components/NetworkDetail.vue#L1511-L1533)、[CLI 读数](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-proto/src/api.rs#L205-L281)、[每连接提供的字段](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-proto/proto/api_instance.proto#L23-L57)。

### 03 · 为没连上的协议给出原因

**已选，待实现**　桌面 GUI 和 Web 都加，复用第 02 项默认折叠的节点详情面板，点击后同时看到隧道统计与打洞诊断。用户确认「加入，GUI和Web都加，整合到第二个功能的展开面板里，接着讲第四个」。

**用户看到的变化**　点开对端能看到最近一次判断，例如“已有 UDP 直连，跳过自动 FakeTCP”“本机 TCP 分类未知，尚未尝试”“对端未提供 FakeTCP 打洞服务”“建立后验证失败”。显示本机观察时间和当前实际路径。

**代价**　原来的连接列表不足以还原失败经过。需要内核记录按对端和协议区分的最近状态，经管理接口展示。建议首版只用内存，不保留永久历史，不上传遥测。旧节点没有原因时显示“未提供”。

**验收**　能区分未调度、RPC 不可用、建链失败、建立后断开和已恢复。不能从一次超时推断运营商限速，也不能从缺少 RPC 判死为版本过旧。回退监听曾成功接纳连接时，后续任务取消不得覆盖成功事实。

证据见 [TCP 和 FakeTCP 调度](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/tcp.rs#L823-L887)、[回退监听](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/tcp.rs#L378-L413)、[UDP 调度](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/udp/task.rs#L42-L82)、[FastP2P 的失败分段](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L32313-L32361)。

## 设置页 · 设备对策略

### 04 · 按设备对设置优先或强制打洞协议

**已选，待实现**　用户确认「加入，GUI和Web都加，三种强制模式也加上，接着讲第五个」。桌面 GUI 与 Web 均支持七种模式。Web 可为两个成员统一配置双向偏好。

| 模式 | 自动打洞的行为 |
| --- | --- |
| 自动 | 沿用原规则，未指定的设备保持现状。 |
| FakeTCP 优先、UDP 优先、TCP 优先 | 优先尝试所选协议，允许其他已启用的协议兜底。其他协议先连上时，仍可继续尝试首选协议。 |
| 仅 FakeTCP、仅 UDP、仅 TCP | 这对设备只允许指定协议自动打洞。失败时不自动改用另一种打洞协议。允许中继且存在可用路径时可以中继，否则可能无法连接。 |

**用户看到的变化**　例如 A ↔ B 仅 FakeTCP，A ↔ C 优先 UDP，B ↔ C 仍为自动。第 04 项管自动打洞，第 05 项决定新流在已有隧道中的选择。已有连接、直接连接和手工初始节点可能与打洞策略不同，不能只靠打洞开关承诺所有业务都走指定协议。中继每一跳的外层协议另算。

**为什么现有设置不够**　节点级“禁用 TCP 打洞”影响多个对端。现有 default_protocol 影响对方已公布监听器的尝试顺序，和 NAT 自动打洞、已有多条连接时的选路分开处理。UDP 先成功时，后续自动 FakeTCP 任务可能被已有直连条件挡住。

**建议边界**　规则只影响选中的设备对，使用能跨重启识别设备的成员身份，避免用会变化的 Peer ID 或单独按主机名匹配。双方均支持且允许时才继续寻找首选连接，不拆现有可用连接，不覆盖手工指定的初始节点，不重新启用已禁用协议。新增一条隧道会带来握手、保活和 NAT 状态开销。旧设备不承诺双端一致。

**验收**　考察首选先到、首选晚到、任一端关闭首选、旧版对端、已有 IPv6 直连和删除规则。逐一验证三种强制模式，包含指定协议失败、有无可用中继和两端规则冲突，检查是否误启用其他协议。若保持现有的节点级 TCP 禁用，其他对端的 TCP 自动打洞不会因新规则而自行恢复。中心下发与两端版本兼容需要单独验证。此项只负责建立候选，默认发数据选哪条由 05 决定。

证据见 [监听器排序](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/direct/mod.rs#L421-L475)、[UDP 调度](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/udp/task.rs#L42-L82)、[TCP 与 FakeTCP 资格](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/tcp.rs#L823-L887)、[按协议启用](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/tcp.rs#L961-L978)、[FastP2P 条件式 TCP 回退](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L31672-L31708)。

### 05 · 多条连接都在时，按第 04 项的规则为新业务流选路

**已选，待实现**　用户确认「加入，GUI和Web都加，和第四个功能共用同一个下拉菜单」。桌面 GUI 和 Web 均沿用第 04 项的七模式下拉菜单。每个设备对只配置一次，同时约束自动打洞和新业务流的直连选择。

| 共用设置 | 新业务流选路 |
| --- | --- |
| 自动 | 沿用原有选择方式。 |
| FakeTCP 优先、UDP 优先、TCP 优先 | 首选直连可用时优先使用，缺失时允许其他可用路径兜底。 |
| 仅 FakeTCP、仅 UDP、仅 TCP | 只允许所选协议承载新业务流的直连，即使其他协议的直连仍在线。没有符合条件的直连时，按现有中继策略判断能否中继，不能中继时可能无法通信。 |

**活跃流**　新增首选隧道时，保留已有活跃流原来的可用连接。旧路中断时沿用现有恢复行为，不提前迁移活跃流。

**限制**　发包方向分别由两端选择。没有进入虚拟网络的 Steam 会话不受此策略影响。一次游戏可能有多个 TCP 或 UDP 流，也可能混用不同隧道。现有实现用有限数量的桶保存流绑定，哈希冲突会复用原绑定，不能把每个新五元组都保证为独立的一条。分片等缺少流标识的包另走默认选择。

**验收**　让较慢的首选和更快的非首选同时在线，检查规则生效前后的新旧流、反向流和没有首选时的行为。检查两端菜单和策略一致，强制模式下不能因已有其他协议、流绑定桶冲突或连接重选而让新流绕过限制。已有正常活跃流不因新隧道上线而断开。恢复自动后沿用原选择方式，不改变中继路由偏好。

证据见 [连接排序](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/peers/conn/peer.rs#L39-L53)、[默认缓存](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/peers/conn/peer.rs#L159-L174)、[流绑定与发包](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/peers/conn/peer.rs#L251-L340)、[流标识边界](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/packet/flow.rs#L14-L55)、[桶及空闲期](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/peers/conn/peer_flow.rs#L16-L29)。本版每 5 秒在多连接时清空一次默认缓存。120 秒是绑定的空闲期，活跃流会刷新时间，绝非每两分钟强制换一次路径。

## 设置页 · 增强 UDP 开关

### 08 · 增强 UDP 打洞（EasyTier 上游 #2916）

**已选，待实现**　用户确认「加入，GUI和Web都加这个开关，接着讲第九个」。在桌面 GUI 和 Web 均提供独立的「增强 UDP 打洞」开关，**默认开启**。用户确认「默认开启，仍尊重禁用 UDP 打洞和协议限制」。关闭时沿用原流程，开启后若预测未命中或超时，恢复原有回退流程。不得绕过禁用 UDP 打洞或第 04 项对协议的限制。

**用户看到的变化**　当一端 UDP 为难预测对称型，另一端是现有规则允许的对端时，先利用本轮出口观测来判断是否有更合适的候选，失败再走原流程。可能减少一直经中继的情况，也可能让失败多花一次等待。

**证据边界**　[上游提案 #2915](https://github.com/EasyTier/EasyTier/issues/2915) 与 [补丁 #2916](https://github.com/EasyTier/EasyTier/pull/2916)针对一个校园网和家庭网络的组合。作者报告两个冷启动约 18 秒看到 UDP 直连，且当时增加了覆盖目标出口的 STUN 服务。不是所有网络的通用测试。现有补丁针对 IPv4 UDP，关闭 UDP 打洞的节点不能指望它改变 FakeTCP。它也没有修改双对称型的资格矩阵。

**代价与验收**　有额外映射采样、等待和失败回退成本。仅在隔离环境先核实旧版兼容、采样不可用、目的出口不同、对端繁忙、重试能退出和回退保持可用。本次只检查补丁能否匹配当前代码，没有合并、构建或实测此补丁。

证据见 [现有策略矩阵](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/udp/common.rs#L81-L151)、[已有打洞流程](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/udp/client.rs#L350-L429)和 [PR 的文件差异](https://github.com/EasyTier/EasyTier/pull/2916/files)。

### 09 · 首个候选只能单向到达时，保留其他路径直到双向确认成功

**已选，待实现**　用户确认「加入，GUI和Web都加，和第八个功能共用同一个开关，接着讲第十个」。桌面 GUI 和 Web 均与第 08 项共用「增强 UDP 打洞」开关，不另加开关，默认开启且服从节点禁用与设备对协议限制。关闭时沿用现有 UDP 建链流程，开启时同时启用第 08、09 项各自适用的改进，不要求两项同时满足触发条件。仅在建立连接期间生效，不迁移活跃流。

**用户看到的变化**　少数环境里，两端都能看到连接尝试，却始终没有完整双向通信。可以比较“第一条可见路径”和“第一条完成可靠验证的路径”在此类网络中的差别。

**现版边界**　KDU 已有多套接字收包、失败重试和接收端保留多个监听器。值得先验证发起方收到实际来源后，继续向预估地址建立会话是否会拖慢其他可用候选。普通探测反馈只会投递给预期地址相同的待连接项。匹配的会话确认又能采用实际地址。不能凭这一处代码就判定必然失败。

**风险与验收**　增加候选会占资源，应保留会话身份与合法性校验。先在隔离环境测“一个候选只有去程、另一条稍后双向可达”和“预估地址与观察到的地址不同”。若现有逻辑已经覆盖某个场景，保留行为并补充回归测试，避免重复实现。此项用于 UDP 建链，和 06 的活跃流切换无关。

证据见 [FastP2P #2 的两组观察](https://github.com/windows0041/fastp2p/pull/2)、[2.0.233 触发条件](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L26217-L26226)、[KDU 记录实际地址](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/udp/socket_array.rs#L93-L120)、[发起方](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/udp/client.rs#L525-L586)、[接收方](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/udp/server.rs#L957-L1008)、[反馈和会话确认](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/socket/udp/layer.rs#L908-L982)。

## 不进入产品

### 06 · 旧路持续不通时，尝试提前切到已验证的备用直连

**不加入**　用户确认「不用」。不增设切换开关，不改变活跃流绑定和故障恢复机制。下文只保留研究记录，不列入实现范围。

**用户看到的变化**　例如串流已经开始，原路径持续无法双向通信，而另一条直连可以稳定收发，允许受影响的旧流提前换路。当前版本对已经关闭的连接有重新选择逻辑，这一项只讨论“连接尚在但实际通信中断”的时间段。

**代价**　切换时可能有乱序、短暂停顿、延迟振荡。只依据历史丢包率会误切。短抖动、没有可验证备用、两条都差时保持原行为。自动改走付费中继、主动复制游戏流量和强制抢回首选均不在这项之内。

**验收**　比较正常、单次短抖动、持续中断、只有回程中断、备用也不可用。看最长无数据时间、缺包、乱序、误切次数和恢复耗时。不能用“切过去了”代替业务可用。未实现该功能，文末数据仅反映原版 KDU 的基线。

证据见 [活跃流保持测试](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/peers/conn/peer.rs#L662-L707)、[探测与连续失败处理](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/peers/conn/peer_conn_ping.rs#L328-L390)和 [上游对丢包率选路的讨论](https://github.com/EasyTier/EasyTier/issues/1687)。当前心跳窗口至多 100 个探测结果，探测间隔可变，业务回显在特定条件下可以证明存活。这个数不等于丢失的游戏包或视频帧比例。

### 10 · 双对称 NAT 专项实验

**已完成基线研究，不进入产品**　用户确认「可以可以，」。在自有隔离环境核对当前版本行为，独立记录实验结果。暂不加入正式运行逻辑，不新增 GUI 或 Web 开关。

**想回答的问题**　两端 TCP 类型都被判为对称时，KDU 当前不会选出主动方。哪些情况下值得增加新的协调方式，哪些情况应直接接受中继？这与 FastP2P 的普通 TCP 和 UDP/QUIC 支持不能直接划等号。单独移除条件并不能提供可靠的双端协作。

**实测结果**　[42 轮主实验、12 轮对照及方法](dual-nat-observations.md)已复核。只启用 FakeTCP 自动打洞且两端 TCP 都被判为对称型的 18 轮里，调度均跳过，直连方向的发包数为 0。两端 TCP 均保留端口的 6 轮 FakeTCP 对照均能脱离中继。两组单侧对称的 6 轮已经发包，却都未通过撤掉中继后的双向验证。不能只看虚拟地址能否 ping 通。

**判定条件**　只有对相同条件的多轮对照能确实改善双向可用率，并说明代价，才值得提交下一轮产品提案。已有记录只验证了当前调度与连通性。没有实现双对称的新方法，也没有比较新算法的成功率。

证据见 [KDU TCP 资格限制](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/tcp.rs#L823-L887)、[FastP2P 传输枚举](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/include/fastp2p.h#L39)、[分类器](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/tcp_nat.c#L1186-L1449)、[TCP 策略选择](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L20105-L20135)、[单边和双边困难映射的区别](https://tailscale.com/blog/how-nat-traversal-works)。[FastP2P 许可](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/LICENSE)与 [KDU 许可](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/LICENSE)不同，当前仅比较行为。

## 本轮验证记录

### 代码对照

检查时，实验分支与 KDU 默认分支都指向 4f2a673。对照上游 f7186de 的源码快照，按归档内的 1,325 个普通文件逐个核对提取内容，4 个符号链接不参与。当前重点文件中，UDP 打洞策略、STUN 分类、默认连接选择和状态显示这些实现与该上游快照相同。上游 Windows FakeTCP 已有 [Npcap 可用性检查](https://github.com/EasyTier/EasyTier/blob/f7186de73ef4fbd63f1c0b778fbd56919977058a/easytier/src/socket/fake_tcp/mod.rs#L34-L47)，KDU 使用 [WinDivert](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier/src/socket/fake_tcp/netfilter/windivert.rs)。不能假设最新上游的驱动要求和本分支一样。

上游 [#2243](https://github.com/EasyTier/EasyTier/pull/2243)、[#2256](https://github.com/EasyTier/EasyTier/pull/2256)、[#2973](https://github.com/EasyTier/EasyTier/pull/2973) 和 [#2916](https://github.com/EasyTier/EasyTier/pull/2916) 核查时均未合并。前三项在 KDU 分支已有移植。对 #2916 的 12 文件补丁执行全量及仅内核的 git apply --check --cached 均通过，未实际应用。匹配上下文不等于编译、许可证审查和功能验证已经通过。

### 现有版本的两组离线实验

**控制条件。** 使用本机既有的 KDU Linux x86_64 构建，EasyTier Core 程序的 SHA-256 为 `a45c387d8d28d4a8b52f5bd70a28b48c39754ce30580c02b84a5010ead7aa699`。QEMU 无外部网卡，内部两个 Linux 网络命名空间用虚拟网线连接。禁用自动打洞与 IPv6，通过手动连接建立两条隧道，避免把首次建链和已有路径选择混在一起。第一条 UDP 路径由虚拟机中的测试程序额外延迟约 15.5 ms，随后加入无此延迟的 FakeTCP。每 100 ms 发一个有序号的应用 UDP 包，旧流共 350 个，每个 384 字节。另一源端口的新流共 80 个，每个 960 字节。链路增量取自 verbose peer，包含控制报文和封装。未进行公网测速、没有运行 Moonlight，不据此比较两种协议本身谁更快。

| 轮次 | default_protocol | 原来 UDP 路径 | 旧流收到 | 新流收到 | 缺失的旧流序号（从 0 起） |
| --- | --- | --- | ---: | ---: | --- |
| 1 | faketcp | 可用 | 350/350 | 80/80 | 无 |
| 2 | udp | 可用 | 350/350 | 80/80 | 无 |
| 3 | faketcp | 中断约 19 秒 | 243/350 | 80/80 | 140–246 |
| 4 | faketcp | 晚 1 秒开始中断 | 243/350 | 80/80 | 150–256 |
| 5 | faketcp | 晚 2 秒开始中断 | 243/350 | 80/80 | 160–266 |

1. **两条都通。** 前两轮中，较低延迟的 FakeTCP 后来都成为默认连接。此后一个约 5 秒的观察区间里，旧流仍在发包，UDP 增加 24,000 B，FakeTCP 只增加 200 B。再开始新流，两轮中 FakeTCP 在约 9 秒的重叠区间均增加约 84.9 kB。结合 [核心的绑定测试](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/peers/conn/peer.rs#L662-L707)，可以解释为何更改默认协议或看到新隧道，不代表原来的游戏流量已经切换。
2. **旧路单向中断。** 后三轮中，夹具在 UDP 外层丢弃 A 发往 B 的报文，不关闭套接字，FakeTCP 保持在线。旧流连续缺失 107 个包，按发送节奏约 10.7 秒。三次都在解除人为故障前恢复收包，中断期间创建的新流无缺包。这是当前版本、负载和故障时序下的观察值。不是固定切换时长，也不能用它推断历史真实网络卡顿的原因。

### 核心与显示层复核

复跑本机同批次 Windows 核心测试程序的两批既有用例，38 + 31 共 69 项，无重名，全部通过。覆盖流绑定、旧连接关闭、任务选择、UDP 候选、心跳、延迟采样、配置往返与 RPC 兼容。未重新构建整个仓库，也未跑完整上游测试集。

直接调用实验分支的 [statusDisplay.ts](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-web/frontend-lib/src/modules/statusDisplay.ts#L64-L136)，由 [协议枚举](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-proto/proto/common.proto#L182-L194)提供类型，11 项离线断言通过。这些断言验证现有行为，包括下面的反例，并非新功能已完成。

| 模拟输入 | 当前状态摘要 |
| --- | --- |
| A 为 55 ms、35%，B 为 17 ms、0%，默认 A | 55 ms、35% |
| 同样的两条连接，默认 B | 17 ms、0% |
| 默认项为空，返回顺序 A、B | **17 ms、35%（两条连接各取一个值）** |
| 默认项为空，返回顺序 B、A | 17 ms、0% |

多连接时清空默认缓存的窗口真实存在。以上复现说明显示层有可能产生歧义，不代表历史每次高丢包都是误报。若只有一条连接，这个跨连接问题解释不了它的丢包。

### 现有 GUI 和 Web 的兼容性基线

在已核对相关源文件的本地构建环境里，前端共享库 11 个测试文件的 71 项用例和 Web 面板的 42 项浏览器用例通过。浏览器工具所需的 Chromium Headless Shell 1228 未安装，本次临时指定了已有的 1223。使用本地 Vite 与模拟数据，未连接生产控制台。没有运行新版安装包或做真实设备验收。

另外用 3 组模拟输入检查表单读写。已声明的布尔字段分别为未设置、false、true 时均可按原样保存，模拟的未知字段在往返后丢失。因此不能仅在内核加入字段就让旧 Web 安全地编辑新版设置。实施时要一起验证表单、管理端、配置编译与内核回读。复核包的 baseline 目录保存以上用例清单、显示反例和往返结果。
