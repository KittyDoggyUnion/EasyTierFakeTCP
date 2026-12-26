# EasyTier 2.7.2 · P2P 连接改进验收记录

**待人工验收。** 实验分支 `experimental/p2p-connectivity`，基线 `4f2a67346b1c6312324ff330f71ff5f497feb843`。本地实现 01、02、03、04、05、07、08、09。未提交、未推送、未发布、未安装或升级现网设备。

[打开离线验收页](../../p2p-evidence/index.html) · [八项实施计划](p2p-connectivity-plan.md) · [工程和需求复核](../../p2p-evidence/E/review.md) · [源码文件指纹](../../p2p-evidence/E/source-sha256.txt)

## 先看结论

- 在模拟网关里，多出口的相邻区间能从样本推测到。最终构建开启和缺省都打通了，停止中继后 A→B、B→A 分别收齐 32/32。关闭组走原流程，限定观察期内两个方向都是 0/32。端口保留的环境开和关均收齐。
- 专门让预测失效，分 12 对冷启动交替开关。延长观察并撤掉中继后，开启、关闭各有 9/12 轮双向收齐。多出来的采样和重试有时间和流量代价。这些结果不能证明真实网络一定更快或无退化。
- **双端 TCP 对称 NAT 仍然跳过。** 最终 R01 仅允许 FakeTCP 自动打洞，双方没有发起，移除中继后各 0/10。归类为已知限制，未计为直连通过。第 10 项只保留研究，未改变该资格条件。第 06 项活跃流提前迁移也未引入。
- 没有在公网、校园网或用户 LAN 发起试验。真实服务联调指 Linux 虚拟机中运行实际 Web、Core 和收发进程。网络与设备为合成环境，未测试 Moonlight、游戏或运营商 QoS。

## 每阶段交付

| 阶段 | GUI 与 Web 共同实现 | 核对依据 |
| --- | --- | --- |
| A · 01＋07 | 运行状态分列 UDP、TCP 的类型、本次结果、观测和上次成功时间。失败时标历史值，旧端与路由不补造时间 | [初始、失效、恢复截图](../../p2p-evidence/A/README.md)和[采集器启动](../../p2p-evidence/A/10-native.txt) |
| B · 02＋03 | 默认收起，点开或按回车同时查看连接、默认标记、收发差、心跳探测失败率和最近打洞原因。单条 RTT 和失败率取同一连接 | [17 ms / 0% 与 55 ms / 35%](../../p2p-evidence/E/peer-links.png)、[7 个场景](../../p2p-evidence/B/rpc-reviewed.csv)、[R01 原始记录](../../p2p-evidence/B/qemu/B-final-R01-limitation.txt) |
| C · 04＋05 | 单个设备对菜单同时控制自动建链和新流。自动、三种优先和三种仅限。中央双向编辑，独立管理只改本端，不能保证旧端回包协议 | [双向矩阵](../../p2p-evidence/E/reviewed-modes.csv)、[旧流与新流](../../p2p-evidence/C/qemu/C-current-rebind.txt)、[互斥与中继](../../p2p-evidence/C/README.md) |
| D · 08＋09 | 一个默认开启的增强 UDP 开关。适用时按 IPv4 出口和端口区间采样，在原资格条件内保留候选直到会话和对端均确认。禁用及协议限制优先 | [103 轮阶段记录](../../p2p-evidence/D/udp-matrix.csv)、[另 24 轮延长观察](../../p2p-evidence/D/udp-retries.csv)、[资源与失败记录](../../p2p-evidence/D/README.md) |
| E · 联调 | 验证三轮中央 Web 配置同步，旧表单保留未传字段、显式清空配对、热切换、改名改 IP、旧版本还原 | [逐端回读](../../p2p-evidence/E/central-apply.csv)、[程序回退](../../p2p-evidence/E/qemu/E-identity-original-auto-version.txt)、[构建和环境详情](../../p2p-evidence/E/README.md) |

## 可以怎样验收

1. **状态页。** 先看 [NAT 观测](../../p2p-evidence/E/gui-cn-nat.png)，再看[窄屏下的两条连接](../../p2p-evidence/E/gui-en-links.png)。切换实例时旧数据立即清除，下一次有效采样才计算差值。心跳失败率不能直接解释为游戏丢包或串流丢帧。
2. **设备对规则。** [最终七模式结果](../../p2p-evidence/E/88-final-matrix.txt)中各模式每方向发 40 个应用包，各收齐 40/40。移除中继后各 10/10 次回显。指定协议的六种模式各一条目标直连，自动保留原多连接调度。热切换后原流 570/570，新开的两个方向各 48/48。仅限模式没有可用目标时，允许中继且确有其他下一跳才交给中继。强制冲突、目标禁用的两轮撤中继后各 0/10。
3. **增强开关。** 对照[明确开启](../../p2p-evidence/D/qemu/D-product-00-nearby-on-new.txt)、[关闭](../../p2p-evidence/D/qemu/D-product-01-nearby-off-new.txt)、[未配置](../../p2p-evidence/D/qemu/D-product-02-nearby-unset-new.txt)。明确关闭保留原 UDP 流程。禁用 UDP 打洞和设备对排除 UDP 两轮都没有向对端发出 UDP 探测。忙碌回复、候选失效、身份不符、窗口超时和中途取消均有单独检查。
4. **旧节点。** 同一新版发起端对接[旧 KDU](../../p2p-evidence/D/qemu/D-product-13-nearby-on-kdu.txt)、[官方 2.7.2](../../p2p-evidence/D/qemu/D-product-14-nearby-on-stock.txt)，停止中继后各方向 32/32。控制台[新旧混合联调](../../p2p-evidence/E/qemu/E-mixed-two-managed-cores.txt)保留旧端的未知值。只有旧端与新端的实际组网兼容得到验证，旧版编辑器配旧后台无法保证保存未知字段。
5. **回退。** 功能层先将配对改回自动，显式关闭增强。版本层使用原程序和对应配置副本。隔离机两端原始文件恢复后与备份逐字节一致，旧程序重启后再次匹配，撤中继后每方向 24/24。[最终中央联调](../../p2p-evidence/E/qemu/E-final-two-managed-cores.txt)中进程号、运行时 Peer ID、虚拟网卡编号均保持不变，三步回读分别约 31.60、33.65、36.02 秒。

## 构建与限制

- 本地已构建 Windows x86-64 的 Core、CLI、Web、GUI 和 Linux x86-64 musl 的 Core、CLI、Web。最后三组 C-product、D-product、E-final 使用相同 Linux Core，SHA-256 为 `a504e105b47eceabef9fce47fbf9fe51806a0403f59a1879e0280c375b64940d`。[七个构建文件指纹](../../p2p-evidence/E/build-sha256.txt)
- [Core](../../p2p-evidence/E/68-final-core.txt) 1,138 通过、1 忽略。[共享界面](../../p2p-evidence/E/69-final-ui.txt) 80/80，[浏览器](../../p2p-evidence/E/70-final-browser.txt) 47/47。桌面使用真实共享组件和模拟 API 渲染，中文 1,220 像素、英文 390 像素，未启动原生 GUI 接管现网。[Linux Web](../../p2p-evidence/E/qemu/E-websuite-loopback.txt) 292 通过、2 忽略。
- [Windows Web](../../p2p-evidence/E/76-final-web-win.txt) 291 通过、2 忽略、1 失败。Webhook 等待回环拒绝连接限时 1 秒，本机三次约 2 秒，[未修改基线](../../p2p-evidence/E/66-base-web-isolated.txt)同样失败。仅启用 browser-config 且关闭默认功能的 Windows 单元测试构建仍有 [4 个错误](../../p2p-evidence/E/30-browser-config.txt)，与[独立基线](../../p2p-evidence/E/67-base-browser-isolated.txt)相同。对应的 [WASM 库编译检查](../../p2p-evidence/E/86-wasm-verified.txt)通过。
- 未执行 Docker 套件、Windows 需要提权的网络驱动测试和用户真实设备测试。Linux 网络试验用 QEMU TCG 和隔离命名空间。测试结果仅覆盖相应构建和条件，忽略项、限制、故障负例及初期失败均单独记录。

本次验收只需查看本地记录。未授权后续提交、发布或升级。
