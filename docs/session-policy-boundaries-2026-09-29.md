# 会话上传策略与片提交边界

日期：2026-09-29。工作目录 `/home/user/rbittorrent`，分支 `codex/extract-transfer-rate`。本项对应架构优化阶段 7，与其它阶段未提交工作共存。

## 实现

新增私有 `peer/upload.rs`，拥有 v1/v2 上传文件布局适配、v1 请求块读取和共享上传准入策略。准入先检查 super-seed 分片分配，再考虑 choking / AllowedFast；AllowedFast 不能绕过超级做种分配。协议拒绝、队列弹出、带背压的实际 wire 写入、成功后上传计数仍由 `PeerSession` 持有，因此短写/写失败不会提前消费队列或登记成功。

`piece_response_for_request` 从 session 移到 upload，并由 `peer::session` 原路径公开 re-export。原 v1 完整分片读取、verified 检查及范围错误、v2 跨文件块读取均保持现有函数实现和错误文本。

新增私有 `peer/piece_commit.rs`，将 v1/v2 的 payload 提交抽成同一个窄职责边界：

1. `PieceCommitLocks` 保留原八条 lane；相同索引仍竞争同一 lane，不同 lane 可以并发落盘。共享态在等待 lane 或写盘期间保持可读取。
2. `persist_v1` / `persist_v2` 接收组装完成的片，调用原文件层的 hash 校验、写入与同步；失败恢复原 completed piece 供原有错误/重试路径使用。
3. 成功返回字段私有、不能由 session 伪造的 `PayloadCommit`，携带 index、实际网络下载增量、完成字节数及原始 owned 完成片字节。v1 padding/恢复块导致的 downloaded 与 left 差异保留。
4. receipt 借用式 `publish_v1` / `publish_v2` 共享 checked counter 合并：先验证 downloaded 加法与 left 减法都成功，再修改 finished/verified/status。不同片并发完成时基于最新共享态合并增量，不覆盖其它片进度。
5. session 仍持有原最终布局检查、claims 完成、partial 删除及 completed 广播顺序。v1 `finish_payload_layout`、v2 空文件物化都在发布共享 verified 之前；失败不会跳过这些检查直接发布。

`PayloadCommit` 的含义仅限原 payload writer 成功，不是 checkpoint durable 的凭证，也不承诺完成了 caller 后续的最终布局检查。共享循环原有 checkpoint 保存继续独立执行。公开 `persist_completed_v2_piece` 仍使用包含 checkpoint 的 v2 原写入方法，checkpoint 失败仍返回失败。

## 保持的边界

v1/hybrid 与纯 v2 的 wire 循环没有统一，Fast/Reject、endgame、AllowedFast、partial、super-seed、背压及库存广播时序保持原有调用点。`announce_inventory` 本来已经在两版本复用且足够短，没有为了拆文件再引入库存框架。没有修改协议容忍度、磁盘格式或公开 API 返回值。

## 验证设计与记录

新增回归覆盖：两版本 hash 失败保留重试字节、不提前标记 verified；v2 payload receipt 不代表 checkpoint；公开 v2 操作仍要求 checkpoint 成功；v2 lane 等待不锁住共享态、重复完成不重复计数；共享 checked counter 发布失败不修改部分状态；AllowedFast 不绕过 super-seed。

同时保留并由总验收运行现有 `payload_commit_wait_is_unlocked_and_duplicate_completion_is_idempotent`、`distinct_piece_commits_do_not_queue_behind_a_blocked_piece`、`real_utp_upload_v1_and_v2_survive_pipelined_requests_and_backpressure`、两版本 checkpoint 等待及 inventory/Fast/partial 等回归。

主 agent 已执行 `cargo test --offline --lib -- peer::session::tests peer::piece_commit::tests peer::upload::tests`，232 项通过、1 项沿用 ignored、0 失败；日志 `/tmp/rbittorrent-architecture-session-1.log` 已核对。新增 6 项回归与上述真实 uTP/库存/锁等待用例均在通过列表中。上述为中间验收；后续完整默认 Rust 回归结果见下文。严格 Clippy 由最终整合验收另行记录。没有公网实战或部署。本项不宣称下载提速，收益是布局与提交职责的边界清楚、两版本共享同一准入与合并规则。


## 验收发现与修复：最终布局失败保留重试字节

独立审查发现基线已有的失败边界：payload 已写入且产生 receipt 后，session 最终布局验证仍可能失败；此前 `completed_piece` 已被取走，shared verified 尚未发布却丢失了原重试字节。使用预置超长单文件确定性复现：写入 `hello` 后文件为 `helloxxxxx`，最终布局拒绝超长，当前共享状态保持未完成但 completed 为 None。

主 agent 已运行失败基线 `/tmp/rbittorrent-piece-layout-red.log`：v1 在 None 与原 owned bytes 的断言处按预期失败；v2 内层布局失败场景通过。此证据说明先前 232 项通过没有覆盖后层布局失败，不以结构等价替代验收。

修复让 PayloadCommit 持有原完成片 Vec 到最终布局及共享状态发布成功，全程移动 owned bytes、不复制片。最终布局或 checked counter 发布失败时，session 从 receipt 取回完整片；公开 v2 含 checkpoint 的 API 仍在 checkpoint 失败时返回原错误并保留其原有已验证 payload 语义。v2 成功计账延后到共享发布成功，失败后重试不会重复累加 committed bytes。

`finish_shared_v2_commit` 收拢 v2 的最终布局与共享发布阶段，调用者始终持原 piece lane。新增后层 v2 fixture 用真实 payload 写入产生 receipt，再模拟另一 lane 已完成剩余片的状态；持该 piece lane 让零字节文件目标被目录占用，验证后层布局拒绝且归还原 bytes。解除障碍后走正常 shared 入口重试，验证 verified/完成广播、累计 bytes 和重复片幂等。

最终修复新增三项布局失败、解除障碍重试及重复计账回归，counter 拒绝测试追加 receipt 可归还 bytes 断言。定向 rustfmt 与 diff 检查通过。主 agent 完整默认 Rust 测试串行验收共 1781 项通过、0 失败、9 项沿用 ignored；其中 lib 1588 项通过。已在 `/tmp/rbittorrent-architecture-full-test.log` 核对三项 `payload_shared_*layout*` 回归（含 v2 晚期布局）、公开 v2 checkpoint、counter receipt 与其余会话回归均通过。晚期 v2 fixture 的模拟前置已按真实协议先 claim 再 complete；布局失败与恢复的断言保持完整。严格全目标 Clippy 已通过；最终汇总见 [集中执行与验收进度](architecture-optimization-progress-2026-09-29.md)。
