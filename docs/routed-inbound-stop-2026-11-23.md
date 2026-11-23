# Oracle 停止等待：候选队列唤醒与握手修复

结论：此次 Oracle 卡在候选队列的关闭排空。容量预留取消存在“归还容量但不唤醒接收端”的时序，BEP03 父协程又把 sender 留到 connector join 后才释放，形成长期等待。已修复生产者所有权/释放顺序及独立发现的入站握手停止缺陷；最终 Rust 2091 passed / 10 ignored、严格 Clippy 通过。仅本地源码修复，未部署或重启 Oracle。

## 现场事实与结论边界

2026-11-23 通过 Oracle 的 systemd、loopback API、只读文件/SQLite 查询与现有 Web 会话检查：

- API 为 v0.4.4 / `19f310f9743b8bd3e65dae0df96d1851d606f770` / dirty=false；PID 1082430，active/running、NRestarts=0。
- `PPPD-728-LTX`（`45c46812029fc043e269b2f050e5031778d07ed7`）状态为 stopping、user_stopped，871/871 片、剩余 0、已连接 peer 为 0。
- 历史日志在 2026-11-21 07:44:32 UTC（北京时间 15:44:32）已有该任务的会话集中退出及 DHT candidate verification ended；07:44:37 出现 Tracker 5 秒关闭宽限耗尽。不是此次查看 UI 后才开始收尾。
- `task-stop-reasons.json` 只保存原因，不保存每个任务的停止时间；其 2026-11-22 16:32:21 UTC 修改时间**不能证明**这个任务在该时刻才停止。这纠正了最初根据文件 mtime 作出的时间推断。
- `/proc/1082430/fd` 仍包含该任务的候选 SQLite 与锁文件。只读查询有 6703 个非 busy 行、6 个 busy/recorded=0 行、4 个 busy/recorded=1 行；这说明仍有候选资源/清理账本未释放，不能仅据 FD 断言具体哪一个协程在等。
- 磁盘余量约 52 GiB；一次线程 CPU 增量采样未见占满核心的忙循环。API 列表、详情和其他任务的上传仍正常。

最初通过真实 TCP 复现并修复了“共享入站握手不监听 shutdown、网络写入无整体期限”的独立缺陷，但没有把它直接认定为此次现场根因。后续只读内存元数据与线上 ELF 符号分析明确定位了**此次实际等待点：Tracker/BEP03 路径的连接协程，停在 shutdown 后的候选队列排空接收**。不是仍在等待 Tracker 网络公告、payload 或 checkpoint。

## 实际等待点与所有权问题

2026-11-23 02:05:16/17 UTC 两次只读快照一致，见 [脱敏回执](validation/stop-2026-11-23/runtime-evidence.json)。没有附加调试器、暂停进程或写进程内存，也没有保存内存转储。线上 ELF 的 SHA-256 与下载到临时目录用于离线分析的副本一致。

- 任务哈希及相邻本端 peer ID 前缀同时匹配 `connect_peer_batches` future 的输入布局；外层状态为 3、内部状态为 19。
- ELF 内部状态分派表将 19 映射到 `Rx::recv` 调用；其前序调用已经执行了 `DurableCandidates::cancel_connecting`，确认是停止后的排空循环，而不是正常运行的 select 接收分支。
- 队列 `rx_closed=1`，semaphore 原始值为 3，容量上限 1；线上 `is_idle` 的汇编是 `(raw >> 1) == bound`，因此全部容量已经归还。
- 接收端保存的 waker 指向仍存活的 Tokio task，状态 `0x118` 没有 Running、Complete、Notified 标志；不是仅凭堆中残留哈希误认一个已经销毁的 future。
- task vtable 的实际 poll 链为 `0xc3e730 → 0x7d0570 → 0x9d4f10 → 0x948590`，最后直接调用 BEP03 连接 worker，确认路径。初步只看 dealloc 曾误判为 static 路径；两个 dealloc 符号共用同一地址，析构代码已被编译器合并，不能依据其名称识别实际泛型类型。回执保留这一修正。

同版本 Tokio 1.52.3 的最小独立用例复现了该状态：先填满通道，排队 `reserve()`；接收一个元素，使容量分配给尚未再次 poll 的 reserve future；随后 close 接收端并让它进入 Pending；取消 reserve 时容量归还，但没有唤醒接收端。手动重新 poll 接收端会立刻得到 `Ready(None)`。历史日志未记录最初的调度交错，不能逐条重放当时的 reservation，但当前等待状态与同条件复现一致。

rbittorrent 自身还有一个使这个等待无法恢复的所有权问题：BEP03/Tracker 路径的已完成 future 可能继续持有 sender，并且 tracker future 借用了函数局部的 `tracker_peer_batches`；父函数要等 `connector.await` 后才释放它们，因此没有最后一个 sender 的 drop 来补上通道关闭唤醒。代码复查还发现 `run_static_peer_lifecycle` 的共享入站分支交付 `pex_peer_batches.clone()`，却将原件留到 connector join 之后，也有同类等待环。

修复：

- static peer 两个分支统一传副本，在 peer 服务收尾后、连接 join 前显式释放原件。
- Tracker 与 peer future 显式拥有其发送端，`finish_lifecycle_workers` 在两个 worker 都完成后先销毁 future，再执行 forwarder/reducer/connector 的既有清理链。
- 不修改 Tokio 版本，不引入轮询或强制任务终止，不跳过候选入队持久化。最后一个 sender drop 会推入关闭事件并唤醒排空接收端，原有排空与最终候选 reap 正常完成。
- 保持首个 worker 完成后通知 shutdown、继续等待另一 worker、已有错误优先级与 Tracker Stopped 预算。

新增 `completed_workers_release_candidate_senders_before_connector_drain` 覆盖容量分配后取消、接收端已 Pending、完成 future 持有 sender、Tracker/peer 分别先完成及错误保留。提取但保留原持有顺序时 1 秒期限失败；调整释放顺序后 0.01 秒通过。

第一次所有权修复的完整回归在 `public_bootstrap_downloads_before_slow_tracker_finishes_and_cleans_up` 暴露组合 future 默认测试栈溢出，原日志保留。将 Tracker 与 peer future 放入 `Box::pin`，控制组合 future 的栈占用后，原样复验 0.06 秒通过；未扩大测试栈或削减用例。

## 另外确认的握手缺陷与修改

共享路由已读取远端握手头后，`accept_routed_peer_sessions_until_shutdown` 先取得连接名额和交付队列 permit，再直接等待库存快照和 `accept_routed_peer_session`。后者会通过原始流写本端握手、bitfield、扩展消息；此时还没有进入带写入期限的 `PeerWire` 会话。

原实现仅在等名额、队列和路由输入时监听停止，取出 routed peer 后的写入没有停止分支。对端保持连接却不读数据时，接入协程可以无限等待。`run_peer_service_with_routed_inbound` 需要 join 接入、调度和进度三个协程，因而即使活动 peer 已归零也不能完成；Manager 要等运行协程及可靠 checkpoint 完成才会发布 Stopped。

修复将“库存快照 → 握手回复 → allowed-fast 初始化”放入同一可取消、带期限的等待中：

- 明确 true 或 shutdown sender 关闭时，中断尚未交付的连接，释放连接名额和交付 permit。
- false 通知继续等待同一个握手 future，不重置整体期限、不重新发握手。
- 整体期限复用调用者的 `message_timeout`（正式 v1 runner 当前传入 60 秒）；超时沿用入站握手失败处理，丢弃该连接后继续接收后续 peer。
- 不取消已运行会话的 payload/checkpoint 写入，不提前发布任务终态，不改变 Tracker Stopped 的既有 5 秒预算。

## 验证

新增真实 loopback TCP 回归：小接收窗口与发送缓冲、1 MiB bitfield，让远端读完 68 字节头后保持不读数据。

1. `routed_inbound_stop_interrupts_blocked_handshake_reply`：原实现收到 Stop 后仍在等待，1 秒验收期限失败；修复后返回 0 个接入会话、名额恢复，未交付不完整会话。
2. `routed_inbound_handshake_deadline_releases_slot_for_next_peer`：第一个 peer 保持不读；期限后释放它，第二个正常 peer 收到完整 bitfield 并成功交付，再停止。

两项定向回归通过。完整库回归 1850 passed / 4 ignored。首轮全套回归在 service 的既有 `torrent_details_return_running_task_snapshot` 失败：HEAD 中预期文件对象漏掉 v0.4.4 已有的 `completedBytes` 字段；仅补上预期的 0，不改生产 DTO。

握手修复阶段验收（候选 sender 所有权修复的最终回归另补）：

- `cargo test --locked --offline -- --test-threads=4`：36 个测试套件，2090 passed、0 failed、10 ignored，含真实 TCP/uTP、共享 UDP 端口与服务进程集成。
- `cargo clippy --locked --offline --all-targets -- -D warnings`：通过。
- 三个改动 Rust 文件的 `rustfmt --check` 与 `git diff --check`：通过。
- `cargo fmt --all -- --check` 仍发现既有 `src/discovery/store.rs` 两处差异，本轮不格式化该无关文件。
- 编译器保留 Darwin 大型测试二进制的 `__eh_frame` 链接警告，测试全部通过。首轮失败与最终结果分别保留于本机 `/private/tmp/rb-stop-tests-20261123.log`、`/private/tmp/rb-stop-tests-final-20261123.log`；Clippy 回执为 `/private/tmp/rb-stop-clippy-20261123.log`。

候选 sender 所有权修复最终验收：

- `cargo test --locked --offline -- --test-threads=4`：36 个套件，2091 passed、0 failed、10 ignored。回执 `/private/tmp/rb-stop-verified-all-20261123.log`。
- `cargo clippy --locked --offline --all-targets -- -D warnings`：通过。回执 `/private/tmp/rb-stop-verified-clippy-20261123.log`。
- 五个改动 Rust 文件的定向 rustfmt 与 `git diff --check`：通过。全仓格式差异仍仅为原 `discovery/store.rs` 两处，保留在 `/private/tmp/rb-stop-verified-fmt-20261123.log`。
- 原持有顺序失败、释放顺序修复通过分别为 `/private/tmp/rb-stop-owner-red-20261123.log`、`/private/tmp/rb-stop-owner-green-20261123.log`；首轮组合栈失败与修复复验分别为 `/private/tmp/rb-stop-final-all-20261123.log`、`/private/tmp/rb-stop-stack-fixed-20261123.log`，未覆盖失败证据。
- 原服务最终仍为 PID 1082430、active/running、NRestarts=0、v0.4.4/19f310f/dirty=false。未对既有挂起协程执行强制唤醒或终止。

## 交付状态

本轮仅修改源码、回归与记录。没有向 Oracle 部署、重启服务、终止任务、修改认证或覆盖任务/候选/payload 数据。旧进程中已经挂起的 future 不会因本地源码修改而恢复；线上恢复和升级需要单独安排。

2026-11-23 后续：用户授权后已将上述修复作为 v0.4.5 发布 Oracle，原任务恢复 stopped/user_stopped；9/9 自动恢复、零失败及元数据保全通过。首轮停止超时、工具自动回滚和第二轮成功记录见[发布回执](deployment-0.4.5-2026-11-23.md)。
