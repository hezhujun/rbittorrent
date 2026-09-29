# 任务控制边界收尾（2026-09-29）

这一步接续已完成的 pending magnet 手动 peer 保存迁移，完成架构分析阶段 4 的剩余控制路径。修改直接位于源码目录 `codex/extract-transfer-rate` 分支，保留此前未提交的上传、手动 peer 优化。

## 控制路径与边界

| 路径 | 准入与发布 | 慢操作所有者 |
| --- | --- | --- |
| metadata → WaitingForRetry / ResolvingMetadata / Failed | 核对任务代际和期望状态，登记当前任务控制通知；完成后重新核对 | 已独立运行的 metadata worker 在控制结果分支持有操作，磁盘写入期间释放 tasks |
| 用户 Stop | 在当前任务登记控制通知，持久化完成后才发布暂停和取消 | 独立 Stop worker 拥有 pending 状态、暂停原因及 checkpoint，请求取消不丢弃已准入操作 |
| Remove / deleteFiles | 终态检查后登记控制通知；全部操作成功后删除注册表记录 | 独立 Remove worker 拥有 payload 删除、pending/reason 删除、v2 reservation 释放；错误保留可见记录 |
| 手动 peer、Restart、运行注册、metadata cleanup | 等待同一任务的控制或 source 通知，然后重新读取状态 | 等待通知时释放 tasks；多个任务互不因为注册表锁串行等待存储 |
| 服务 Shutdown | 同步设置准入屏障并通知全部 active worker，再 drain | 聚合 source/control/checkpoint/注册操作完成与错误，包含终态任务正在执行的 Remove |
| get / list / shared_state / discovered_tracker_urls | 只在 tasks 锁下复制快照所需值或共享状态句柄 | shared state/telemetry 的后续读取不占用 tasks |

新增 `src/task_manager/control.rs` 负责每任务控制准入、完成通知、持久状态转换、用户暂停和删除。没有改成全量 actor 系统，也没有引入新的线程池、全局控制锁或磁盘格式。

## 顺序与取消保证

- source 保存与控制操作使用同一准入等待入口；当前每任务只准入一个相关操作。完成必须同时匹配 shutdown channel 的任务代际与当前操作通知，旧 worker 无法修改新任务。
- Stop/Remove 请求一旦准入，由后台任务持有到完成。HTTP 请求 future 被丢弃只停止等待结果。错误通过结果/完成通知返回，并记录日志；进程退出依旧需要调用并等待服务关闭流程。
- Stop 的 checkpoint 在后台拥有，普通 Stop 等待其结果；批量 Stop 可先通知所有任务，然后汇总 checkpoint。终态 worker 等 checkpoint 后才发布终态，Remove 不会越过未完成 checkpoint。
- 服务关闭不等待磁盘或共享状态就批量通知取消。之后等待先前准入的用户暂停，最后仅给仍标记为 ServiceShutdown 的任务批量保存原因，避免并发用户暂停在磁盘上被改写成可自动恢复的 ServiceShutdown。
- metadata 状态转换由已经 spawn 的 worker 在结果处理分支持有，不处于解析 future 的取消 select 内。关闭时允许已准入写入完成，但不会把已停止任务重新发布为 ResolvingMetadata 或 WaitingForRetry。
- 同任务 pending 存储仍需序列化；同一个 JSON store 的内部写锁仍可能串行磁盘写入。本次消除的是任务注册表占锁引起的其它任务快照和控制阻塞，没有宣称吞吐提升。

## 验证

新增七项确定性回归，直接使用存储写锁、共享状态锁或 Notify gate，无外网依赖：

1. retry 状态落盘阻塞时注册表可读，随后手动 peer 保存保留新状态和 source。
2. 用户 Stop 分别阻塞在 pending 状态与暂停原因两种写入阶段；请求取消后服务关闭仍立即 cancel，最终内存和磁盘均为 UserStopped。
3. 请求取消后的 Remove 被关闭流程等待，排队手动 peer 不会复活记录。
4. Remove 存储失败被关闭流程聚合，任务记录保留并释放控制通知。
5. v2 Remove 等待共享状态时，其它任务快照仍可读。
6. 旧运行 worker 的完成结果不能覆盖替换后的任务代际。
7. pending 到运行注册拒绝不匹配的旧代际。

原“runner 已结束但 checkpoint 未完成仍拒绝 Remove”测试保留全部行为断言；改用真实共享状态锁阻塞自动拥有的后台 checkpoint，适配新的取消安全所有权。

主 agent 集中验收结果：

- `cargo check --offline --all-targets`：通过，零警告（`/tmp/rbittorrent-architecture-check-3.log`）。
- `cargo test --offline --lib -- task_manager::tests pending_task_store::tests file_manager::tests`：203 项通过，包含上述七项控制回归（`/tmp/rbittorrent-architecture-core-1.log`）。
- 默认 feature 全套串行 `cargo test`：1781 项通过、0 失败、9 项忽略，其中 lib 1588、CLI 26、service 98，其余为集成用例；包含进程恢复、控制并发与后续 metadata shutdown 取消/并发回归（`/tmp/rbittorrent-architecture-full-test.log`）。
- 严格全目标 Clippy 已由主 agent 验收通过；最终状态见[集中进度与验收记录](architecture-optimization-progress-2026-09-29.md)。

本机 lib test 链接仍报告既有 macOS `__eh_frame` 大于 16 MB 警告，测试实际执行成功。
