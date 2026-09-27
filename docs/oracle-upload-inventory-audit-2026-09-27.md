# Oracle rb → Debian qB 上传库存排查（2026-09-27）

目标 `82d0ca2345a9676c33125ea3e1e995df64c72b8d`。只读查询两端 API，另从 Debian 发起一次有界 TCP 控制握手；未请求 payload、未修改配置/任务、未重启或部署。

## 现场证据

- Oracle 任务 running，verifiedPieces=839/839、leftBytes=0；任务历史 uploadedBytes=2972925952，不能据此认定当前 qB 会话能上传。
- Debian qB 目标约 81.9%，687/839 片；其他两个 peer 正在供数。Oracle `203.0.113.10:6881` 是 μTP，qB 记录 progress=0、relevance=0、downloaded=0、flags="X P"；uploaded=50788352 是 qB 发给 rb 的方向。
- Oracle 对应 qB 5.2.1 入站 μTP 会话 sessionId=1983，远端库存687/839，peerInterested=false、amChoking=true、uploadedBytes=0、pendingRequests=0。该 pendingRequests 是下载侧遥测，不当作上传队列计数。
- 独立新 TCP 握手带 Fast 位，返回 hash 正确；首条 wire 消息长度1、ID15（HaveNone）。没有请求或保存任何文件内容。这直接验证新入站连接收到空库存；未对生产 μTP 会话抓包。

## 代码原因

`src/peer/session.rs` 的 `run_peer_service_with_routed_inbound` 在进入接受循环前仅调用一次 `state.advertised_pieces()`，把固定 Vec 的切片传入 `accept_routed_peer_sessions_until_shutdown`。该循环对后续每个连接复用该库存，不再读取下载后的共享状态。非路由 TCP 入口存在同样结构。Fast 对端在空库存时由 `send_initial_piece_availability` 收到 HaveNone；生产服务没有启用 super-seed 的调用，不能用超级做种掩藏库存解释此现象。

另外，共享下载循环完成 piece 后只向取得该 piece 的当前会话发送 Have；`schedule_after_external_completion` 调整兴趣和请求调度，不向其他会话补发已新增库存。这意味着只刷新新连接快照仍不足以修复已有连接的库存更新。

结论：rb 上传链路的库存公告有缺陷，已足以解释本次 qB 不发起下载。尚无证据把本次故障归因于 payload 读取或 Piece 写出；此次没有强制 Request 验证这些下游步骤。

建议修复：每次新连接握手前读取最新已验证库存；现有会话同步新增 Have（避免重复，保持 super-seed 的受控公告）；覆盖普通 TCP、共享 uTP、WebTorrent 及 v1/hybrid/v2 相应入口。增加从空库存启动、随后完成片、再接受新连接与旧连接获知新片的回归，然后以真实 qB 会话验证 received/piece 进度。
