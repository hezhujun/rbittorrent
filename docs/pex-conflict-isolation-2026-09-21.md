# PEX 联系人冲突隔离与请求窗口调研

## 本步范围

用户批准 PEX 不立即中断下载；请求窗口本步只比较开源实现，不调整生产调度。此前独立 TCP probe 已确认 213bb2… 的 FDM supplier 发送 added=2、dropped=2、交集=1 的 PEX。

PEX compact IPv4 每联系人 6 字节、IPv6 每联系人 18 字节，added.f 与原始联系人逐项对应。原有长度、字段类型、数量、过滤、private 约束不变。发送端和解码器继续拒绝 added/dropped 相交；新增具体错误类型供下载 session 识别，避免字符串匹配错误。

每会话前两条冲突 PEX 整条丢弃，包括其中不冲突的候选；第三条返回错误并由会话运行器收尾。合法 PEX 不重置累计次数；丢弃首条也消费 initial 数量豁免。只输出两次带会话上下文的警告，不记录消息 payload。容错分支不提前返回 receive_next，保留后续 wire 处理；不改变 Request 账本、Piece 提交与 Fast 边界。Rust 知识点是 Box<dyn Error> 的具体错误类型识别及会话内有界计数。

回归新增两项：IPv4/IPv6 冲突后仍完成已请求 Piece、所有候选丢弃、第三条拒绝且合法消息不重置预算；以及丢弃初始消息后的 51 项数量拒绝与畸形 compact 长度拒绝。两项在修改前均以原冲突错误失败。`cargo test --locked --lib pex` 23 passed；完整 `cargo test --locked` 1667 passed / 9 ignored；`cargo clippy --locked --all-targets -- -D warnings`、本步 Rust 文件 rustfmt 与 diff 检查通过。尚未部署，生产下载变化不能归功于本步。

## 开源窗口策略（本次读取源码）

- libtorrent RC_2_0：启动期每收到 Piece 增加窗口；每秒检查下载量，增长趋缓后退出 slow start，使用 `request_queue_time * download_payload_rate / block_size`。默认 queue_time=3 秒，正常最小 2、最大默认 500，受 peer 协商上限影响。snubbed 时窗口降到 1，释放未发请求并将部分已发请求标记超时供重新调度，不是直接因一次请求超时关闭连接。实际 request_timeout 还参考请求耗时均值/偏差，默认上限 60 秒。这些默认值不代表用户 qB 当前设置。
- rqbit main，固定提交 c8f21aebe29d4ba2d0af2e3a9648a961efff4972：`DEFAULT_PEER_REQUEST_WINDOW=128`，收到合法 reqq 后取 min(reqq,128)，在途数量未达窗口才发请求，slot Notify 唤醒。这里没有按下载速率计算窗口。读写默认 10 秒，read_message 的等待包裹底层 read_vectored，持续收到字节会继续下一次读；不是 rb 的每个 Request 60 秒年龄上限。另有整片预约/抢占策略，不能仅凭 128 推断吞吐优劣。

源码：
- https://github.com/arvidn/libtorrent/blob/RC_2_0/src/peer_connection.cpp （update_desired_queue_size、second_tick、snub_peer、request_timeout）
- https://github.com/arvidn/libtorrent/blob/RC_2_0/src/settings_pack.cpp （默认值）
- https://github.com/ikatson/rqbit/blob/c8f21aebe29d4ba2d0af2e3a9648a961efff4972/crates/librqbit/src/torrent_state/live/mod.rs （PeerFlowControl、on_extended_handshake、can_send_request）
- https://github.com/ikatson/rqbit/blob/c8f21aebe29d4ba2d0af2e3a9648a961efff4972/crates/librqbit/src/read_buf.rs （read_message）

对 rb 的建议：先借鉴 libtorrent 的有限启动增长与稳态速率窗口，保留现有 128/reqq 边界；3 秒可作测试起点，之前提出的 10 秒只是实验候选，没有证据支持为最优值。超时释放 block 的策略涉及 Fast 迟到响应/Cancel 账本及 claims，必须作为后续独立步骤测试，不能一次照搬。此步尚未部署。

2026-09-22 更新：已随 ab79fcd 窗口修复部署 Debian，运行 SHA fe62d5a6…；本轮未再次遇到冲突 PEX，不能宣称生产容错已触发验证。部署与供数证据见 [窗口报告](adaptive-request-window-2026-09-22.md)。
