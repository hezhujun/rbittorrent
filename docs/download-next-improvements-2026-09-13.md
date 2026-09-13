# 下载路径下一轮改进分析（2026-09-13）

## 结论与证据边界

建议优先拆掉 torrent 共享锁内的网络等待，再拆 payload I/O，随后实现有界跨 piece 流水。继续增加 Tracker 或单纯把请求上限从 128 调大，不是当前最有依据的第一步。

分析基于 `codex/dht-discovery` 的 `8f50ff7` 加尚未提交的 checkpoint 合并优化，保留现有全部工作树修改。本轮只读复核代码及 Debian 上一轮日志，没有修改运行代码、停止服务或重新部署。此前串行测试为 rbittorrent 470 MiB/180 秒，qBittorrent 1269.75 MiB/180 秒；它说明差距仍存在，不足以单独定位全部原因。

## 1. 共享锁跨越网络写入：先修的结构性问题

生产入口 `src/peer/session.rs` 的共享 v1/hybrid loop 在约 3226 行取得 `shared.lock()`，随后持锁 await `process_received_with_claims_and_v2`（约 3289 行）。后者不仅改 claims/availability，还执行：

- `fill_download_request_window`：向当前 peer 发送 Request。
- `Have`、interest 更新和下一片请求发送。
- `send_next_upload`：读取 payload，并向当前 peer 写 Piece。

因此慢 peer 的 socket 写入背压可以拖住同 torrent 其他 session 获取调度状态，也可能延迟依赖该锁的状态读取和收尾。这是代码确认的锁范围问题；上一轮没有锁等待直方图，尚不能给出其耗时占比。

建议首先拆分“锁内制定动作/更新共享状态”和“锁外执行当前 session 的网络动作”。发送失败要释放 claim，发送中的取消不能让 Fast Request 账本与实际 wire 偏离。不要简单在原函数中随意 unlock/relock。

第一项回归：人为阻塞 peer A 的发送端，确认 peer B 仍能更新 availability、领取 piece、接收有效 block，且停止流程可推进。这里不需要公网。

## 2. Payload I/O 仍持同一共享锁：与 JSON checkpoint 是两回事

同一函数还 await `persist_completed_piece`。它执行哈希检查，进入 `FileManager::write_piece_to_file`，包含 open、seek、write_all、flush、sync_data（`src/file_manager.rs` 约 2076–2113 行）。这些都发生在 torrent 共享锁内。

上一轮合并优化仅针对锁外的 JSON checkpoint，**没有把 payload 落盘移出共享锁**。所以某片较慢的 sync_data 仍会阻塞其他 peer 的共享状态处理。单文件路径还在每片重新打开文件；是否值得做有界句柄缓存应通过 open/seek/write/sync 分项测量决定。

建议后续采用明确的提交阶段：锁内取得 piece 提交资格和不可变写入描述 → 锁外哈希/写盘/sync → 锁内确认 verified、left、claims 和完成广播 → 锁外可靠 checkpoint。必须防止 endgame 双写、取消丢失提交资格、Stop/Remove 越过在途写入，以及破坏路径 reservation/symlink 检查。不能通过删除 sync_data 换吞吐。

回归应阻塞某个 payload 写入，检查其他 peer 的调度仍可推进；另测两个 endgame 完成者只能提交一次、写入失败不置 verified、Stop 等待必要收尾。

## 3. 单 active_download 限制跨 piece 流水

`PeerSession` 只有一个 `active_download: Option<PieceDownloadPlan>`（约 381 行）；`start_piece_download` 在已有计划时拒绝第二个计划（约 2173 行）。此次 Ubuntu 每片 256 KiB，每个标准 block 16 KiB，所以一个 session 实际最多拥有这片的 16 个请求，窗口配置增长到 128 也填不满。

完成当前 piece 后先持久化 payload，然后才能请求下一片；下一片请求发出后，session 又在约 3339 行等待 JSON checkpoint 才回到下一次消息读取。因而不能笼统说“checkpoint 前完全没有下一片请求”，但读取仍有持久化造成的间隙。

建议先做一个小范围的“两片流水”：当前片与至多一个预取片，共用同一个 reqq/在途请求总上限，并设置 piece 数和总字节双重界限。不要一次引入无界多片 assembler。测量延迟 peer 的请求空窗比例，以及 256 KiB 与 2 MiB 两种 piece 大小的吞吐差异。

Fast 的 Choke/Reject/Cancel、乱序 Piece、endgame 败者、private scope 切换及退出时的所有 claims 都需要覆盖。仅提高请求上限不能代替跨片流水。

## 4. 未完成 piece 的恢复仍较粗

当前请求时间保存在 `sent_download_requests`，但主要依赖 session snub/no-progress 退出；没有完整的跨 session 部分 block 共享与缺失 block 转移。一个 piece 最后少量 block 很慢时，同一 session 无法推进下一片，断线后该片的未完成内存数据也不能直接让别的 peer 接着使用。

这是中期改进，不建议与共享锁拆分同时重写。先测量部分 piece 丢弃字节、尾部 block 等待时间，再决定 block 级超时重调度。Fast 迟到 Piece 必须仍能与原有账本正确对应，不能因超时直接忘掉所有在途项。

## 5. 静态元数据分离仍有收益空间

每次真正提交 checkpoint 仍重写 manifest 与 sidecar 中的完整 metainfo，两份合计约 2.35 MB。并发合并减少提交次数，单 session 没有并发请求时仍承担完整成本；多 torrent 共享 manifest 时还会读取、序列化其他任务条目。

下一阶段可把不可变 metainfo 与小型动态进度分开，或采用可压缩的进度日志。但要先定义旧格式读取、元数据身份校验、精确恢复清位、崩溃一致性及 Remove 清理。它属于存储格式演进，风险高于先拆锁，不应顺手混在网络调度改动里。

## 6. 先补足连接流失和等待指标

本次重新统计 Debian `serial-batch-ybqqzquw/rb/service.log`：

| 已观察的错误文本 | 日志次数 |
| --- | ---: |
| peer transports timed out | 184 |
| early eof | 34 |
| uTP byte stream driver stopped | 22 |
| Connection reset by peer | 13 |

这些是日志事件数，可能重复，不是独立 peer 数，更不是有效下载连接的退出率。混合日志中的 Tracker 请求超时也不能算作 peer 失败。

`src/utp.rs` 约 3383 行把一般 driver 终止映射为固定错误；约 3510 行只在 debug 记录实际原因。上一轮日志开启了 transport debug，但没有开启整个 utp 模块的 debug，所以这 22 次无法从现有记录可靠归因。qBittorrent 最后 20 个连接中 19 个是 uTP、17 个正在传数据，并不能证明 rbittorrent 的 uTP 必然存在某个特定拥塞算法错误。

建议有界记录：session ID、transport、握手成功、首 block 时间、有效字节、存活时长、退出阶段和原因分类；再增加共享锁等待/持有时间、payload sync、checkpoint 等待、实际合并批次大小及在途请求数。使用聚合计数/直方图或限频日志，禁止按 block 永久保存明细，不记录认证信息和原始 Tracker URL。

## 与 libtorrent 2.0.12 的具体差异

已核对 [v2.0.12 peer_connection.cpp](https://github.com/arvidn/libtorrent/blob/v2.0.12/src/peer_connection.cpp)：它通过异步磁盘写入及完成回调衔接下载，磁盘队列背压控制读取；请求队列在慢启动后依据下载速率与目标排队时间调整，并受上限约束。rbittorrent 当前按有效 block 逐步增长到 128，且只有一个 piece 的候选请求。这些是控制流差异，不是性能倍数的直接证明。

[官方设置说明](https://www.libtorrent.org/reference-Settings.html#request_queue_time)说明 request_queue_time、max_out_request_queue 与 max_queued_disk_bytes 分别约束请求时长、请求数量和磁盘待写队列。文档是当前版本，不能把其中所有默认值当作 Debian qBittorrent 的实际运行配置；磁盘实现也不能引用旧 1.2 tuning 文档的缓存细节来代替 2.0.12。

## 建议顺序与验收

1. 有界阶段计时 + 慢 peer 本地 fixture，复现共享锁被网络等待占用。
2. 只将网络写操作移出共享锁，保持既有 piece/磁盘模型，跑针对性测试及相同隔离对照。
3. 单独拆 payload I/O 提交阶段，验证 endgame、失败和停止的一致性。
4. 实现有界两片流水，再按测量结果选择静态 metadata 分离或 block 级重调度。

本轮没有足够证据支持优先增加 Tracker 数、盲目放大连接上限、关闭持久化保证，或把剩余差距全部归咎于代理/哈希速度。
