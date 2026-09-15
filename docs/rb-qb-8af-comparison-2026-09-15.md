# 8af620 任务连接与收数对照

目标 `8af620c21cfee06bec32f4b72ec68d92e2125098`，Debian 两个既有客户端，2026-09-15 北京时间。总大小 5,768,589,009 bytes，344 片，标准片长 16 MiB。只观察既有任务；经用户追加许可，qB 目标任务短暂停止约 60 秒并恢复，其他 qB 任务未改动。生产代码未修改。

## 结论

复现了 rb 在双方并行时长时间没有有效供数，而 qB 能高速下载的差异。但后续 rb 从同一主要供数者持续收数并完成分片，5 片磁盘内容的独立 SHA-1 校验通过。因此本轮没有证明 rb 的 block 组装、整片校验或写盘实现损坏；主要异常发生在连接建立后的存活与供数阶段。

暂停 qB 后，rb 原先立即结束的连接能够保持，另一个 peer 开始发送有效 block。这支持同一公网出口的重复连接限制、连接争用或远端上传调度是影响因素；没有远端配置、抓包或重复随机化对照，不能断言具体限制就是每 IP 一个连接，也不能归因于 rb peer ID 被屏蔽。暂停后并非立即恢复持续高速，qB 恢复后也出现停滞，不能作为严格吞吐基准。

## 同期采样

首段为北京时间 00:52:43 至 00:56:43，共 240 秒，每 10 秒读取一次。

| 指标 | rbittorrent | qBittorrent |
| --- | ---: | ---: |
| 开始完整片 | 0 | 3 |
| 结束完整片 | 0 | 23 |
| 新增完整片内容 | 0 | 320 MiB |
| 累计 downloaded 增量 | 0 | 338,445,767 bytes |
| 采样峰值下载速度 | 未通过 rb API 采样 | 5,230,723 bytes/s |
| 采样峰值连接数 | 未通过 rb API 采样 | 10 |

rb 全进程该段 debug 中没有 `received piece block`，不仅是完整片进度未刷新。qB `completed`/`downloaded` 可能包含未完成片或不同刷新时刻的数据，不能作为独立整片校验量；320 MiB 来自完整片数增量。qB 无下载限速、proxy_type=None、proxy_peer_connections=false，DHT/PEX/LSD 开启；现场返回配置，不沿用历史假设。

## 关键连接

- `203.0.113.32:16881`，qB 显示 Transmission 4.0.5、TCP，是首段主要供数者。rb 已有此候选，反复成功建立 TCP 后会话约 1 ms 结束，`received_messages=0`、`accepted_bytes=0`；因此不能归因于完全没有发现有效 peer。该会话计时不含前面的 TCP/握手阶段。
- 北京时间 00:57:03 左右停止 qB 目标，00:57:13 确认 stoppedDL、连接数 0；约 60 秒后发出 start，随后确认恢复 downloading。API start/stop 是异步的，即时响应后的快照可能仍显示旧状态。
- 暂停期间，rb 在 00:57:12 至 00:57:23 从 `203.0.113.28:28014` 的 TCP 会话获得 3,145,728 有效 bytes（3 MiB），分片 index=341，随后 `Connection reset by peer`。这不是完整片，`committed_bytes=0`，checkpoint 保持 0 片是预期行为。
- rb 在 00:57:39 与主供数者建立连接，保持约 180 秒仍没有有效 payload，01:00:40 按 `peer download stalled; freeing connection slot` 释放。符合当前 180 秒无有效 block 的回收规则。
- 01:01:11 再连同一主供数者后，rb 开始完成分片。01:01:50 已有 1 片；01:03:49 的独立校验快照已有 7 片（112 MiB）。其后 `ss -tinp` 确认 rb PID 1669225 到该 endpoint 的连接累计 `bytes_received=313827448`；这是 TCP 接收计数，包含协议字节，不等同于 verified 内容。
- 恢复后另取 00:59:50 至 01:01:50 的 120 秒窗口：rb 新增 1 个完整片（16 MiB），qB 新增完整片 0、downloaded 增加 72,928 bytes。两段结果说明供数时机不同，不能只选首段或末段宣称客户端速度胜负。
- 01:07:21 最终快照：rb 为 Downloading、37 片、620,756,992 bytes（592 MiB）；qB 为 downloading、29 片。两者都保留运行状态。此项是后续状态快照，不替代上面的固定时间窗口。

## 数据正确性与边界

从 rb checkpoint 的不可变 metadata blob 取得文件布局和期望 SHA-1，先校验 blob SHA-256，再只读实际 payload。独立检查分片 1、2、3、4、7，共 80 MiB，全部匹配 rb metadata 和 qB 同任务 `pieceHashes` API 返回值。没有停止 rb 做全量重验，校验仅覆盖所列 5 个已经提交的完整片。

本次 debug 观测未见 `assembled piece hash does not match metainfo`。采样结束附近其他任务也可能产生日志，后段全进程 block 数不能全部归到目标；目标归属采用其 checkpoint、独占缓存 endpoint 的会话汇总、以及主供数 TCP 的进程归属交叉确认。

另一个目标缓存 endpoint `203.0.113.29:50934` 重复出现 `uTP FIN packet is outside the 1024-packet receive window`。这是需要单独抓取 FIN/DATA 序号并做回归的兼容性线索，现有日志无法区分远端异常序号和本地状态处理缺陷；该 endpoint 未被本轮证明是稳定供数者，不能用它解释主供数 TCP 的全部差异。

日志里的 `request_count=1024` 是 16 MiB 分片的全部 16 KiB block 数，不是同时发出 1024 个请求；`src/peer/session.rs` 的 `fill_download_request_window` 仍受本地动态窗口和远端 reqq 限制。180 秒空闲回收发生于 `download_stalled_at`。下一步若继续定位，应给 Choke/Unchoke、Request、Piece 和正常 EOF 日志增加 info_hash、endpoint 和会话标识；目前这些逐消息 debug 缺少关联字段，无法准确复原每个 peer 的完整时序。

## 日志与恢复状态

原运行配置只对 lifecycle、transport、uTP 开 debug，默认 rbittorrent=info。本次按用户要求切为 `RUST_LOG=rbittorrent=debug,rbittorrent_service=debug`，重启 rb 并重新启动依赖它的 Web。已核对实际 PID 环境、API health=ok、Web HTTP 200、两个 user unit active，手动停止记录在重启前后保持一致。

新增 runtime drop-in `/run/user/1000/systemd/user/rbittorrent.service.d/99-target-debug.conf`，读取 `/home/user/rb-8af-debug-gqb7ae7i/debug.env`。debug 保持开启，服务重启仍生效；机器重启后 runtime drop-in 不保留。

rb API 的配置密码登录返回 401，本次没有修改认证；rb 数据来自磁盘 checkpoint、debug 和 socket 统计。qB 使用容器内原本允许的 localhost API，未更改其认证设置。没有可用的宿主 tcpdump/strace，本轮未抓包，远端关闭连接的具体理由仍未证实。

远端证据目录 `/home/user/rb-8af-debug-gqb7ae7i/`：`restart.json`、`samples.json`、`summary.json`、`pause-qb.json`、`post-resume-samples.json`、`post-resume-summary.json`、`independent-hashes.json`、`target-logs.txt`、`target-summary.json`。注意 `pause-qb.json` 的 after_state 是 start 请求后的即时旧状态；之后的 qB API 采样已确认恢复运行。

最终服务、任务和主供数 socket 快照见同目录 `final-state.json` 与 `final-supplier-socket.txt`。

## 二次下钻：突然提速与 FIN 窗口错误

用户观察到 rb 曾突然变快。本次进一步核对原 PID 日志并用独立探针检查 FIN，未重启正式服务或再次暂停 qB。

### 提速时间线

北京时间 01:00:40，主供数者 `203.0.113.32:16881` 的空闲 TCP 会话被 180 秒停滞规则回收；01:01:10.862 再次调度，01:01:11.594 TCP 建立。随后 16 MiB 分片连续开始：01:01:44.147 index=1，01:01:50.532 index=2，01:01:57.281 index=3，01:02:03.286 index=4，01:02:09.327 index=5，01:02:13.578 index=6。结合此前 checkpoint 和磁盘校验，确认是实际接收/提交进展，不只是界面显示变化。逐消息日志没有 endpoint，不能给每条 Unchoke 标上该供数者；socket 进程归属和其大量 TCP 接收计数则已经证实。

01:02:20.739，另一端点 `203.0.113.28:28014` 仍触发 uTP FIN 窗口错误。因此提速不是这个 FIN 错误消失或被修复的结果。可确认的直接变化是 rb 重连后获得了持续供数的 TCP 会话；远端为何在这一轮供数、是否依赖重复 IP 限制，尚无直接证据。

### 独立 wire 探针

以相同提交的生产 uTP/peer 库编译独立 binary，使用用户态 UDP 中继记录 type、connection ID、seq、ack、payload 长度；不改变包内容，不需要宿主抓包权限。只进行 BitTorrent 握手和接收控制消息，不发送文件 block Request。每次 15 秒总预算，两个既有出错 endpoint 共 10 次。探针使用独立 peer ID/源端口，未完全复刻正式会话的 metadata_size、监听端口与供数状态，故探针成功不等价于现场问题已排除。

观察结果：1 次正常乱序 FIN 收尾，4 次远端在 BitTorrent 握手前关闭产生 early EOF，2 次 BitTorrent 握手超时，2 次达到观测预算（其中一次已能接收多条控制消息），1 次远端直接用 FIN 回应 SYN。10 次均未出现窗口越界错误。

正常乱序样本来自 `203.0.113.29:50934`：

| 方向 | 类型 | seq | ack | payload bytes |
| --- | --- | ---: | ---: | ---: |
| 远端到 rb | SYN 的 STATE 应答 | 13039 | 1 | 0 |
| rb 到远端 | DATA（BT handshake） | 2 | 13038 | 68 |
| 远端到 rb | FIN（先到） | 13040 | 2 | 0 |
| rb 到远端 | STATE（等待缺失 DATA） | 3 | 13038 | 0 |
| 远端到 rb | DATA（后到） | 13039 | 2 | 318 |
| rb 到远端 | STATE（缺口补齐） | 3 | 13040 | 0 |

rb 成功交付后到的 318 bytes，其中包括可解析的 `-qB4620-` 握手和控制消息，最后正常 EOF。没有把 FIN 前尚缺失的 DATA 丢掉。

证据目录：`/home/user/rb-utp-fin-probes-127r6ew5/`（4 次）和 `/home/user/rb-utp-fin-probes-tm1icsbe/`（6 次），各保存每次 JSONL 协议头记录。探针源码位于独立构建目录 `/home/user/rbittorrent-build-9c0a21a/src/bin/utp-fin-diagnostic.rs`，未安装为正式服务。

### 已确认的代码差异及未决问题

`src/utp.rs:777` 将 Equal、Behind、半序号空间歧义、超过前向 1025 包等情况统一报为“outside the 1024-packet receive window”。单看这条日志，并不能断定包真的比期望 seq 超前 1024 以上。`process_session_packet` 在 2965 行用 `?` 向上传播，driver 也向外传播，从而停止该 uTP 会话。

[libtorrent RC_2_0 的接收路径](https://github.com/arvidn/libtorrent/blob/RC_2_0/src/utp_stream.cpp#L2471-L2486) 对超出乱序缓冲区的包采用丢弃、保留连接的处理。相比之下，rb 对异常序号的处置更容易终止会话，这是明确的鲁棒性风险/行为差异；尚不能证明现场是合法 FIN 被误判，也不能把所有原本应拒绝的 FIN 改成成功关闭。正常 FIN 等待缺失包的行为与 [BEP 29](https://www.bittorrent.org/beps/bep_0029.html) 一致。

运行 `cargo test --lib bep29_fin`（13 项）与 `cargo test --lib bep29_out_of_order_fin`（1 项）全部通过。首次沙箱运行有 5 项因 UDP socket PermissionDenied 失败，允许本机 fixture 网络后通过；并非协议回归失败。既有测试覆盖乱序、回绕、重复 FIN/ACK 与 payload，但没有捕获本次现场错误的原始序号，所以测试通过不能排除该现场缺陷。

结论：突然提速已确认来自真实 TCP 供数恢复；窗口外 FIN 的本地鲁棒性风险已定位，但现场根因仍未确认。最小的下一步诊断应在拒绝 FIN 时记录 endpoint、phase、当前 ack、入站 seq/ack、eof seq 和前向距离，取得失败样本后再做确定性回放；不能凭错误文字修改序号窗口或宣称问题已修复。二次下钻结束时 rb 仍为原 PID 1669225，API/Web active、health=ok，debug 保持开启。
