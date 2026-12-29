# EasyTier 打洞诊断

## 读取

在需要诊断的一端读取当前实例。下面的端口是本机 GUI 服务示例。独立 Core 默认使用 15888。

```powershell
easytier-cli -p 127.0.0.1:15999 peer diagnostics
```

命令输出 JSON。多实例保留既有实例选择和结果包装。可用 `-v -o json peer` 中的 `route.peer_id` 对照主机名。节点重启后 ID 可能变化。

手机等托管节点沿用现有已认证的管理调用 `POST /api/v1/machines/{machine_id}/proxy-rpc`，调用 `api.instance.PeerManageRpcService` 的 `list_peer`，按原格式传入 `payload.instance.id`。从结果中取 `punch_diagnostics`。发起端和解析快照的管理端需支持新字段。没有新增监听端口、对端消息或 Web 展示项。

## 判读

先看 `peer_id`、`protocol`、`role` 和 `outcome`，再读可选的 `trace`。缺失值表示没有该证据，旧节点也可能不返回。时间戳使用 Unix 毫秒，持续时间使用单调时钟。

- `strategies` 按本次尝试内的进入顺序列出策略。只有 `outcome=admitted`、`connection_id` 对应目标连接且 `admitted_strategy` 非空，才能将连接归因给该路径。历史连接关闭后仍可保留上次记录。仅收到入站连接的 UDP 端不知道对方的选端口算法，应读取发起端。接纳说明走了该策略，无法证明关闭增强后一定失败。
- `udp_cone` 为普通尝试，`udp_sym_to_cone` 是对称端发起的流程，`udp_direct_probe` 为直接尝试，`udp_predicted_window` 为增强预测窗口，`udp_random` 为随机阶段。若策略包含预测窗口而接纳策略是随机，说明预测后回退成功。普通规律预测与随后随机探测共享事务时，保守标记 `udp_regular_or_random`。
- `udp_both_regular`、`udp_paired_mixed`、`udp_paired_interleaved` 分别表示双规律、混合和交错映射。TCP、FakeTCP 由 `protocol` 区分，`tcp_simultaneous`、`tcp_fallback_listener`、`tcp_symmetric` 表示同时连接、回退监听和双端对称策略。增强 TCP 的 `winning_slot` 从 0 开始，表示选中的候选，不单独证明接纳。
- `stage` 为本轮最近的本地步骤。`listener_ms` 是选择 UDP 监听端口的 RPC 耗时，包含往返和对端准备时间。`predicted_windows` 为生成的窗口数，`candidate_hits` 为从候选数组取出的命中次数，不是端口数、发包数或丢包率。
- `attempt` 从 1 开始，按对端和协议计数，一次普通试探和一次对称尝试可以分别计数。`round` 是具体算法提供的轮次，未提供时为 0 或省略。`elapsed_ms` 为本次尝试时长，`series_elapsed_ms` 从本系列首次尝试起算，包含退避时间。每条记录只保留当前或最近一次尝试，重启、移除对端都会清除，未持久化。

## 启动和限制

启动先注册启用的 UDP、TCP、FakeTCP 响应服务，再启动监听和路由，主动打洞仍按原顺序调度。该修复减少刚上线时被识别为服务不存在的机会，不改变原有暂缓时长，也不会清除旧对端已缓存的暂缓。
