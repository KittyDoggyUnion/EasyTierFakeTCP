# FastP2P 2.0.233 的打洞策略与 EasyTier 第二阶段取舍

[返回六场景计划](../p2p-nat-phase2-plan.md) · [第一阶段证据](../p2p-implementation-evidence.md) · [双对称隔离研究](dual-nat-observations.md)

**结论**　值得先学的是如何辨别哪些观测仍然有效，再决定下一次尝试。我们已经能同时保留多个候选，也能在部分情况下使用实际回包端口。最值得先试的是分清出口、样本先后和分配方向，验证它们能否让同样数量的候选覆盖更多有效映射。双端难预测和双端 TCP 要另做可行性实验。

本次用 `git ls-remote` 核对远端 HEAD 为 [de8889c6](https://github.com/windows0041/fastp2p/tree/de8889c62ca34c222b6c6432758329237d791335)，[构建版本](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/CMakeLists.txt) 为 2.0.233。下列链接固定到这个版本。KDU 对照为本地实验分支含第一阶段八项改动的工作区。研究范围是公开客户端和离线分类函数，不包含线上协调服务的实际决策或真实运营商成功率。无源码移植。

## 1 · 先从观测追到实际发起

1. **端口序列只有在顺序可信时才有意义。** [分类函数](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/tcp_nat.c#L1186-L1449)使用相邻差值识别稳定、等差和漂移，也可能只给出一段端口范围或无法预测。[UDP 估计端口块](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L13486-L13538)也会使用这个名字带 TCP 的函数，但还检查当轮映射，限制过旧或不同出口的启动样本。不能把某个分类分数解释成直连概率。
2. **传给对端的内容受更多条件影响。** [UDP 通知](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L13669-L13778)检查传输、局域网、本地映射和出口特征。[背景变化估计](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L13818-L13865)考虑过去观测、时间和本机自身流量。对端[解析窗口](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L3216-L3229)时，分段或策略升级都可能标成同一类。因此代码里的 kind 2 不能翻译成“已证明端口完全随机”。
3. **实际调度有先后和排除条件。** [调度入口](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L27012-L27072)在同一轮判断多路径、双端端口块、多序列以及准备信号。[收发角色分支](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L27214-L27299)继续排除不适用情形。只看函数名会高估覆盖面。
4. **可达、建链、恢复是三个结果。** [回程观测](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L26302-L26356)记录本地套接字、实际来源并反馈命中信息。同一个会话还可能[改用普通 TCP](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L31672-L31706)或[中继期间继续尝试](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L31794-L31838)。实验必须记录最初协议、实际承载协议和中继状态。

## 2 · 六个问题逐项对照

| 场景 | FastP2P 的实际入口和限制 | KDU 的差距与建议 |
| --- | --- | --- |
| ① NAT3 对难预测 NAT4 | [发送与接收分工](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L27217-L27231)先排除部分有更具体特征的分支。可按[端口块与漂移](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L24179-L24244)改变候选。单边条件下稳定一端能充当固定目标。 | [现有单端流程](../../easytier-core/src/connectivity/hole_punch/udp/client.rs#L578-L719)已有直试、预测和随机回退。优先检验反向分配和无信号时更早回退。不能保证单边随机都能连。 |
| ② 规律对规律 | [普通交叉尝试](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L24107-L24177)按方向、角色和轮次调整。[双序列入口](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L26760-L26782)还要求一端具有多序列特征，并排除部分小区间和多出口情况。 | [现有双端路径](../../easytier-core/src/connectivity/hole_punch/udp/client.rs#L774-L848)用固定正负偏移。先测固定偏移失效的原因，分开检验步长变化、时间漂移及两条独立序列。 |
| ③ 规律对难预测 | [接收分支](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L27244-L27282)区分可用的对端规律窗口、分段、目的相关分配及多出口。[混合条件](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L27033-L27056)还可能要求特定同步信息。 | [当前组合](../../easytier-core/src/connectivity/hole_punch/udp/common.rs#L81-L151)双向均会跳过。先区分“一端可靠，另一端有局部范围”和“一端可靠，另一端没有已知范围”。前者成功不能推及后者。 |
| ④ 难预测对难预测 | [双方有端口块](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L24413-L24431)且满足额外限制时才走[网格分支](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L27112-L27134)。另有[双端分段接收](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L27832-L27888)，不能由一个分支没触发推断整个客户端放弃。 | 双方都无法预测时目前跳过。要独立检验局部范围、交错序列、全范围随机。发送很多候选不能证明两边的映射与过滤同时匹配。 |
| ⑤ 多公网出口 | [出口子池](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L24880-L24980)与[回程检查](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L26217-L26226)各有适用条件。后者要求双方都有出口组记录。双端端口块分支则要求两边都没有这类记录。**同一份不变输入无法同时满足两者。** | [现有分组](../../easytier-core/src/connectivity/hole_punch/udp/prediction.rs#L1-L49)先让每个出口得到机会。比较每出口独立估计与跨出口共享统计假设，始终保留实际地址归属。单出口多个区间也要单列。 |
| ⑥ 双端 TCP 对称 | [对端条件](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L14704-L14724)检查映射依赖、步长和出口。[实际发起](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L20210-L20247)还看 IPv4、角色和地址范围，并协调主动连接与监听。另有[双端小区间路径](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/src/client.c#L16493-L16506)。[传输枚举](https://github.com/windows0041/fastp2p/blob/de8889c62ca34c222b6c6432758329237d791335/include/fastp2p.h#L39)仅列 TCP、QUIC。 | [任务收集](../../easytier-core/src/connectivity/hole_punch/tcp.rs#L939-L978)和[发起端](../../easytier-core/src/connectivity/hole_punch/tcp.rs#L782-L794)都有限制。先验证普通 TCP 的角色协调。FakeTCP 需要独立验证接收就绪、首包与实际传输。FastP2P 没有相应的 FakeTCP 成绩可移用。 |

## 3 · 已完成的离线复测

使用 Python 3.14 与本机 MSVC，复用此前研究的离线驱动，重新编译固定版本的分类函数和所需定义。只向本地子进程传入数字，不启动网络客户端。下列结果只评价函数输入输出，不是整套调度或 NAT 打洞成功率。

### 新实验 · 六个值的全部排列

对每个集合遍历全部 720 种顺序，每次调用 `fp_tcp_classify_ports`，地址依赖参数设为 0。记录分类和步长。相邻交换对照每次只交换原序列中的一对邻项。

| 输入顺序 | 原序列 | 5 种单次相邻交换 | 720 种全排列 |
| --- | --- | --- | --- |
| 32000、32002、32004、32006、32008、32010 | 递增，步长 2 | 5 次判为漂移 | 递增 1、递减 1、漂移 718 |
| 32000、32002、32005、32007、32010、32012 | 漂移 | 5 次判为端口块 | 漂移 2、端口块 718 |

排列等权是人为的压力条件，真实网络并不一定等概率乱序。结论仅限于输入顺序会改变分类。KDU [并发请求](../../easytier-core/src/connectivity/stun/client.rs#L701-L719)只返回地址，[多套接字收集](../../easytier-core/src/connectivity/hole_punch/udp/client.rs#L345-L365)再合并。[预测器](../../easytier-core/src/connectivity/hole_punch/udp/prediction.rs#L14-L34)按端口值排序去重。三者均不能证明 NAT 的分配先后。请求顺序、回包顺序和端口数值顺序应分别对照。

### 复核旧实验 · 留出覆盖与区间宽度

[单出口原始汇总](fastp2p-phase2/offline-validation.csv) · [双出口原始汇总](fastp2p-phase2/paired.csv)。两份 CSV 与此前使用 Zig 的输出逐字节一致。每个条件用种子 2973、2243、2256、2026、272，每个种子 2,000 组。生成 9 个不重复的端口，选前 4、6、8 个作观测，始终检验第 9 个。覆盖率分母含未输出端口块的组。平均宽度只计输出块的组。

| 每组 6 个观测 | 10,000 组中留出值被覆盖 | 平均预测宽度 |
| --- | ---: | ---: |
| 起点 32000，宽 256 | 9,795 | 251.31 |
| 起点 32110，宽 256 | 9,716 | 491.62 |
| 组内固定，起点随机，宽 256 | 9,282 | 564.47 |
| 同首行，留出值移到相隔 8192 的区间 | 0 | 251.31 |
| 全范围无放回抽样 | 0 | 无输出 |

两组接近 97% 的覆盖背后，预测区间宽度相差近一倍。全范围这一行没有输出块，只说明块模型不适用。无放回抽样与双方独立随机映射的网络实验也要分开。

双出口实验每组每路抽 5 个值，比较混合前 8 个和单路前 4 个对 A 路第 5 个的覆盖。两路区间重合时混合 98.52%，单路 87.27%。两路相隔 13056 时，混合 0%，单路 87.27%。混合组使用了更多样本，不能据此判定跨出口共享本身有益。正式对照应固定总样本数量、给算法相同信息，下一出口对算法保密。

## 4 · 对本次方案的直接影响

- **先验证信息缺口。** 对现有单边预测，[发送方固定传递递增方向](../../easytier-core/src/connectivity/hole_punch/udp/client.rs#L399-L411)，[响应方已经理解正反方向](../../easytier-core/src/connectivity/hole_punch/udp/server.rs#L164-L189)。先在同一开销下验证方向信息是否可靠。现有字段能表达的内容无需另开协议。
- **不要重复实现首包确认。** [增强候选确认](../../easytier-core/src/connectivity/hole_punch/udp/client.rs#L207-L269)已能采用同 IP 的有效回包端口。不同 IP 时仍用原端点确认。要分别复现这两种情形，不能为了成功率接受未经会话与对端身份确认的地址。
- **把成本放进结果。** 先报实际候选数固定时的命中、等待和字节，再报端口块覆盖。按“观察错误、调度未启动、回程单向、会话失败、身份不符、撤中继失败”归因。每阶段先确定比较规则，再看盲测结果。
- **比较有边界。** 这里没有运行 FastP2P 端到端对照，也未验证其线上服务对任何 NAT 组合会分配哪个角色。六种情况都不能用这份研究替代实网结果。
