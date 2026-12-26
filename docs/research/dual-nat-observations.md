# 双对称 NAT 专项 · 隔离研究记录

[返回选择清单](p2p-experiments.md) · [实验分支基线](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/tree/4f2a67346b1c6312324ff330f71ff5f497feb843) · 2026-12-26

本项只研究现有软件。没有在产品中打开双对称 NAT 打洞，没有新开关、网关服务或线上部署。下文的“对称”限定为该协议下客户端把外部映射判定为随目的端变化。CGNAT、用了多台路由器和被判为对称是不同概念。

## 主要结果

**42 轮单协议冷启动，另加 12 轮诊断对照。** 在 18 轮双 TCP 对称且只允许 FakeTCP 自动打洞的测试中，两端都记录了跳过，发往对端网段的包数为 0。相同版本在 TCP 保留映射的 6 轮 FakeTCP 对照中均能脱离中继。由此能判定的是现有调度没有发起这类双对称连接，尚不能知道另一种方法能否打通。

下表左侧为网关配置，中间两列依次为 A / B 两端约 20 秒时的判型。S 表示 Symmetric，P 表示 NoPAT，R 表示 PortRestricted。网关对端包计数为两侧之和，只计直连方向，不含经过协调节点的包。各轮计数按先后顺序列出。通过列是撤掉中继后的双向验证。

| 编号 | A ↔ B 网关 | 唯一自动协议 | UDP 判型 | TCP 判型 | 停中继前的对端包数 | 通过 |
| --- | --- | --- | --- | --- | --- | --- |
| R00 | 保留 ↔ 保留 | FakeTCP | R / R | P / P | 320 / 300 / 304 | 3/3 |
| R01 | 分离区间 ↔ 分离区间 | FakeTCP | S / S | S / S | 0 / 0 / 0 | 0/3 |
| R02 | 仅 TCP 变化 ↔ 仅 TCP 变化 | FakeTCP | R / R | S / S | 0 / 0 / 0 | 0/3 |
| R03 | 仅 UDP 变化 ↔ 仅 UDP 变化 | FakeTCP | S / S | P / P | 336 / 320 / 320 | 3/3 |
| R04 | 保留 ↔ 分离区间 | FakeTCP | R / S | P / S | 17 / 17 / 17 | 0/3 |
| R05 | 分离区间 ↔ 保留 | FakeTCP | S / R | S / P | 17 / 17 / 17 | 0/3 |
| R06 | 保留 ↔ 保留 | TCP | R / R | P / P | 262 / 264 / 263 | 3/3 |
| R07 | 分离区间 ↔ 分离区间 | TCP | S / S | S / S | 0 / 0 / 0 | 0/3 |
| R08 | 保留 ↔ 保留 | UDP | R / R | P / P | 104 / 118 / 110 | 3/3 |
| R09 | 分离区间 ↔ 分离区间 | UDP | S / S | S / S | 0 / 0 / 0 | 0/3 |
| R10 | 多出口 ↔ 多出口 | FakeTCP | S / S | S / S | 0 / 0 / 0 | 0/3 |
| R11 | 块内随机 ↔ 块内随机 | FakeTCP | S / S | S / S | 0 / 0 / 0 | 0/3 |
| R12 | 宽范围随机 ↔ 宽范围随机 | FakeTCP | S / S | S / S | 0 / 0 / 0 | 0/3 |
| R13 | 固定间距 ↔ 固定间距 | FakeTCP | S / S | S / S | 0 / 0 / 0 | 0/3 |

### 哪些观察值得用于产品决策

- **协议交叉对照。** R02 只有 TCP 对称，三轮未启动 FakeTCP。R03 只有 UDP 对称，三轮 FakeTCP 都通。UDP 面板上的 NAT 不能预测另一种协议的结果。
- **单侧对称。** R04、R05 互换设备方向，发起任务均出现在保留映射的一端。网关有包，但撤下中继后都无法通信。这两组故意让 STUN 与实际目标使用不同的映射区间，不能推广成“所有单边对称都不行”。
- **中继能掩盖直连失败。** 主表中停中继前共 168/168 个请求收到回复。移除它以后只有 12 轮完全通过，其余轮次两向都无响应。这是人为分配的对照覆盖，不能用通过轮次除以总轮次估算一般网络成功率。
- **时间对照。** 成功轮次中，A 首次采样到 P2P 的时间落在启动后 10.31–10.45 秒，采样间隔约 5 秒。第三轮有 3 个负例延长至启动后 66.59–66.75 秒才停中继，对端方向仍无包。另有 4 个成功对照在停中继后追加约 60 秒双向验证，共收到 488/488 个回复。
- **缺失与未测。** R13 的 UDP 额外探测会受固定端口占用影响，早期可能没有 UDP 字段。上述判型按统一的约 20 秒快照，不用其他时点补齐。R13 的目标是核对 TCP 的资格，不能据此断言真正的递增型 UDP 如何表现。

### 两个 Core 进程合计的资源观察

用约第 5 至 20 秒的进程 CPU 计数之差，以及第 20 秒的 RSS 和累计发送量。表内为每组中位数。CPU 使用 Linux 进程计数单位，未换算成宿主机 CPU 百分比。RSS 直接相加可能重复计算共享内存。

| 组别 | 轮次 | RSS 合计 MiB | CPU 计数差 | 至对端 KiB | 至中继与探测网络 KiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| 双 TCP 对称的 FakeTCP | 18 | 53.44 | 16.5 | 0.00 | 17.63 |
| 单端 TCP 对称的 FakeTCP | 6 | 54.08 | 26.0 | 1.00 | 18.67 |
| 两端 TCP 保留的 FakeTCP | 6 | 54.38 | 45.5 | 23.36 | 15.73 |

停止在调度阶段的组没有相应的建链活动，不能据此声称节约了某种新算法的成本。这里只测了当前版本。所有正式轮次与前期调试分开记录。

## 补充实验 · 为什么同样的中继状态会有不同原因

在主表之外再做 6 种对照，每种 2 次。两轮结果在连接种类和是否独立于中继方面一致，不据此估计普遍成功概率。

| 组别 | 条件 | 结果 | 诊断应该怎样解释 |
| --- | --- | --- | --- |
| X00 | TCP 双对称，UDP 保留端口，三种自动打洞全开 | 2/2 仅 UDP 直连 | 本次连接成功不代表 FakeTCP 成功 |
| X01 | A 只开 FakeTCP，B 关闭该服务，两端均测为 NoPAT | 2/2 未直连。每轮 A 启动一次，随后进入暂缓状态，往对端的包为 0 | 应区分服务不可用与 NAT 类型不合格。无法从缺少服务判定是旧版还是手动关闭 |
| X02 | 只有 FakeTCP 可用，但 TCP STUN 不返回结果 | 2/2 均未启动，往对端的包为 0 | 同一句日志中，类型是 Unknown，文本却写着 symmetric。应给出未知或缺失，不归到双对称 |
| X03 | 初测两端均为 NoPAT，随后改变双方 TCP 新连接映射 | 2/2 显示仍为 NoPAT，停中继前各有 30 个对端方向包，实验结束时各有 53 个，均未直连 | 任务已发起，历史分类与当前映射可能不同。不能根据旧值宣称可直连 |
| X04 | 只有 UDP 双对称，三种自动打洞全开 | 2/2 普通 TCP 和 FakeTCP 同时出现 | 同一对端会有多条隧道，协议列表的顺序不能代替选路证据 |
| X05 | 双方保留端口，三种自动打洞全开 | 2/2 同时出现 UDP、TCP、FakeTCP | 同时启动的任务有机会并行成功。已有直连会抑制后续调度，不代表只能存在一条隧道 |

多协议组只检验可见连接集合和整体连通性，未逐条隔离证明哪一条承载了应用包。每一轮中继停用前均为 4/4。停用后 X00、X04、X05 双向均为 10/10，X01、X02、X03 双向均为 0/10。由此可以把第 03 项的“本机跳过、协调受阻、尝试未通、已可用”做成四组独立验收样本。

### 对已选功能的影响

- 01、07 分协议展示。没有 TCP 观测时不借用 UDP 类型或更新时间。上次成功时间只说明当时测过，不保证现在仍然成立。
- 02、03 统计按连接分开，诊断按对端和协议分开。允许“当前通过 UDP 直连”和“FakeTCP 最近一次未尝试”同时成立。
- 04、05 优先级与强制限制必须分别应用于建立候选和发送新业务流。即便初始首选不可用，也不能偷偷重启已经禁用的协议。
- 08、09 按各自的适用条件协同。没有 UDP 自动打洞资格时，开启增强功能不应改变 TCP 或 FakeTCP 的资格。
- 06 保持不加入。10 只交付研究，没有公开网试验、第三方协调服务、运行时开关或新打洞实现。

## 研究问题

1. 现版看到两个 TCP 对称端时，TCP 与 FakeTCP 是否有任何主动方？
2. 改变 UDP 判型能否单独影响 FakeTCP？双端都开多种协议时，最终连通靠的是哪一种？
3. 同样的中继图标，如何区分调度跳过、对端没提供服务、映射变化和尝试过却没有打通？
4. 有中继时虚拟 IP 可以互通，撤去中继后是否还能双向传输？

## 试验设计与证据等级

- 运行 KDU 已有 Linux x86_64 发布程序，两个测试端都不改代码。Core 的 SHA-256 为 `a45c387d8d28d4a8b52f5bd70a28b48c39754ce30580c02b84a5010ead7aa699`。CLI 的 SHA-256 为 `fea537a2453104f2fd86f2b0f3ebbce5105cdec5b2428358b3dec2aadfbf8acc`。每轮单独冷启动无外接网卡的 QEMU，2 个虚拟 CPU、512 MiB 内存，内部使用 Linux 网络命名空间。虚拟机不接入用户局域网或公网。
- 两个端点各位于独立 Linux 转换网关后，另设一台逻辑上的协调/中继节点。关闭 IPv6、UPnP 及端点的静态监听，只预置至协调节点的连接，不预置双方直连地址。仅在虚拟机里使用三个独立 IPv4 观测地址，TCP 与 UDP STUN 均返回真实观测到的源端点。三个观测地址位于同一个测试进程，未模拟三家运营商。其响应来自原地址，UDP 的 PortRestricted 是本试验的回包条件和客户端判型结果，不能当作完整的过滤行为认证。
- 已有的 [双 NAT 集成测试](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier/src/tests/faketcp_hole_punch.rs#L96-L125)提供固定的 PortRestricted 判型。这轮改由真实客户端做分类。先导调试阶段修正了虚拟机监听地址和内核模块缺失，试装与排障日志不计入主表。
- 每个主场景有三次独立冷启动。比较约第 20 秒的判型和网关实际送往对端网段的 IP 包计数。部分场景第三轮延长 45 秒后再停中继。样本来自离散时刻，不把首次观察到直连的时间当作准确的握手完成时间。
- 停中继前 A 向 B 发 4 个小包，用于排除组网本身未启动。停止虚拟机里的唯一中继后，先 A 到 B、再 B 到 A，各发 10 个 ICMP Echo Request。主表的直连通过要求停中继之后两端仍显示预期协议的 P2P，两向各 10 个都有回复。额外稳态组再双向同时各发 61 个，发送间隔约 1 秒。长观察只证明该时段的小包可用性。
- 将是否调度、是否出现发往对端的包、是否建立指定隧道、虚拟网络能否双向传输分开记录。TCP 调度证据来自任务日志，网关计数独立核对。UDP 单独依据策略代码与网关计数，不能用 TCP 日志判 UDP 是否发起。未取得单独的握手阶段证据时不臆断失败位置。
- 计算资源取实例进程的 CPU 时间计数和 RSS 快照。网关字节为两侧向外发送的 IP 字节，另计至协调节点与 STUN 网络的字节，含协议维护开销。开启详细日志会影响开销，所有值只适用于本实验，不能代表宿主机负载或真实带宽。

## 网关模型

| 代号 | 观测条件 | 不能推断的事 |
| --- | --- | --- |
| keep | 一般保留本地端口的映射，作为可达性对照 | 不是无防火墙的全开放公网 |
| spaced | 不同目的地址被分到相距较远的端口区间 | 不能代表所有 NAT4 |
| tcpdep / udpdep | 只有指定协议使用 spaced，另一协议维持 keep | 不能把两种探测结果混为一谈 |
| multi | 同一网关的不同观测会见到多个外部 IPv4 地址 | 模拟出口地址变化，没有真实跨运营商路径 |
| block / wide | 在局部区间或宽区间内由 Linux 随机分配 | 未证明独立均匀，也不代表真实运营商分布 |
| seq | 不同目的地址映射到间距固定的少数端口 | 不是按时间真正递增的分配器。额外绑定可能暂时无结果，早期缺失单列 |
| change | 初测后只改变虚拟机内的 TCP 新映射 | 专门验证历史分类可能过时，和冷启动的双对称组分开 |

## 结论与代码依据

**不同阶段要分开。** 有些组合没有合格的主动方。有些组合发起了协调，双方也有发送记录，最后仍未完成可独立工作的隧道。还有一些组合能通过其他协议直连。这三种情况不能合并成一句“打洞失败”。本次不对运营商策略、一般家庭网络成功率或游戏码率下结论。

| 要验证的判断 | 对照来源 |
| --- | --- |
| UDP 与 TCP 分类不同，单一 NAT 编号会掩盖关键信息 | [UDP 判型](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/stun/client.rs#L454-L500) · [TCP 判型](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/stun/client.rs#L502-L517) |
| TCP 与 FakeTCP 共用候选筛选，RPC 和开关独立 | [发起判断](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/tcp.rs#L699-L744) · [候选收集](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/tcp.rs#L823-L887) · [两类传输注册](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/tcp.rs#L957-L984) |
| 未提供服务和未知分类是不同事件 | [返回状态与暂缓](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/tcp.rs#L434-L476) · [接收方检查](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/tcp.rs#L553-L590) |
| 现有 UDP 的双易预测路径不能代表双难预测 | [UDP 策略矩阵](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/udp/common.rs#L81-L151) · [任务收集](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/hole_punch/udp/task.rs#L42-L82) |
| 存在一个协议已成功、另一个协议保留旧结果的可能 | [两路后台测量及更新时间](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/stun/collector.rs#L288-L380) · [状态汇总](https://github.com/KittyDoggyUnion/EasyTierFakeTCP/blob/4f2a67346b1c6312324ff330f71ff5f497feb843/easytier-core/src/connectivity/stun/collector.rs#L432-L473) |
| FastP2P 可供比较的是两端观测、回程与选择机制 | [客户端传输类型](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/include/fastp2p.h#L39) · [条件式回退](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L31672-L31706) · [多路径前提](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L26217-L26226) |

### 从 FastP2P 借鉴什么

| 参考项目中的行为 | 对照本次 KDU 结果 | 采取的决定 |
| --- | --- | --- |
| [有条件地回退到普通 TCP](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L31672-L31706)，[中继期间继续尝试直连](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L31794-L31838) | X00 仅 UDP 通，X04、X05 可同时出现多条隧道 | 02、03 提供证据，04、05 让用户自己指定偏好和强制范围。普通 TCP 成功不计为 FakeTCP 成功 |
| [TCP 的实际发起条件](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L20210-L20245)与[UDP 的特定候选条件](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L24413-L24430)不同 | R02、R03 即便只改一种协议的映射，结果也会反转 | 01、07 分协议记录。任何一类观测都不能单独证明真实路径可用 |
| [多候选路径有触发条件](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L26217-L26226)，[项目讨论有单向可达的案例](https://github.com/windows0041/fastp2p/pull/2) | R04、R05 已有对端方向包，缺少直接可用的双向隧道。这里没有证据证明单向候选就是失败原因 | 09 先以受控单向故障复现，只改需要修复的候选选择环节。08 参考 EasyTier 自己的 [#2916](https://github.com/EasyTier/EasyTier/pull/2916) |

**对第 10 项的建议**　当前不把双对称型支持列入这八项。R01、R02、R10 至 R13 的共同点是先被本版 TCP 调度跳过。随机范围、出口数量与端口规律在这些轮次里没有机会影响握手，因而不能比较哪种分配最容易成功。若以后另立实验，应当在相同网关、相同观察时间和资源口径下与这些基线对比，以撤掉中继后仍双向可用为判断依据。同时报告失败等待时间和额外开销。

### 可复核范围

- 结果包中的 `trials.csv` 与 `additional-trials.csv` 每行一个冷启动。主要字段是两种分类、首个直连采样时间、中继停用前后收包数、临时网关计数、CPU 计数、RSS 及原始记录 SHA-256。
- `snapshots.csv` 与 `additional-snapshots.csv` 按两端分别记录约 5 秒、20 秒、实验末尾及特殊观测点的状态。`path-timeline.csv` 与 `additional-path-timeline.csv` 为 A 端每次观察对端的路由。列中的时间是启动步骤或采样批次开始时刻，两端采样依序执行，不能作毫秒级事件排序。
- `not_reported` 是原始 JSON 未提供字段，不能擅自推断具体 NAT 类型。空白的首次直连时间是观察期内没有看到。多条协议的显示顺序不等于实际发送优先级。
- 本次运行的是现有 KDU，FastP2P 仅作源码对照，没有对 FastP2P 实网、ISP、Windows 驱动和长时串流做比较试验。局部随机和宽范围随机的端口选择由隔离内核完成，不能替代真实多层运营商网络。即使主表中某一组合全未启动，也不能由此推断别的实现不可行。
