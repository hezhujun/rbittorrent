# Peer 会话职责拆分（2026-10-04）

本轮基于 `da10a0b`，在 `codex/extract-transfer-rate` 完成四项架构整理。目标是明确状态与编排归属，保持协议行为及旧公开入口；未以此宣称下载吞吐提升。

## 请求状态

`peer/request_state.rs` 的 `DownloadRequestState` 持有 queued/sent/Fast 账本、请求窗口、远端上限、snub 与拒绝重试时间；`PeerSession` 在原有 I/O 成功点提交状态变化。

网络写入仍由会话负责，成功后才登记已发送请求；排队请求不进入超时/Fast账本，也不会产生 Cancel。Fast 取消保留迟到响应账本，非 Fast Unchoke 重发才刷新请求时间。请求窗口沿用既有采样器及远端 reqq 限制。

## 选片与预取

`peer/piece_selection.rs` 通过借用的 `PieceInventory` / `PieceSelection` 集中纯同步决策；active/prefetched 计划、claims 所有权、partial 恢复和提交仍在会话层。策略模块不依赖 Session 或 FileManager。

保留建议片、正常选择、endgame 的先后关系和已持 claim 排除，三种文件布局分别构造下载计划，构造失败返还 claim。预取维持最多一个额外计划和两片合计 4 MiB 上限，保留原有首个有效 block/供数 peer 数量门禁。锁外恢复 partial、网络写入和持久化顺序不变。

## 会话调度

`peer/session/scheduler.rs` 持有两种会话调度循环、四个 service 装配入口及结果/退出辅助函数。它是依赖父会话能力的内部编排模块，不开放原私有字段；旧 `session` 路径通过重导出保持。移动后的生产日志 target 显式保留原值。

保留 JoinSet 并发上限、满载时上传槽定时维护、active_sessions 更新、结果数量上限和退出后 partial 持久化顺序。v1/v2 各自的清理阶段保留。

## 元数据获取

`peer/session/metadata_fetch.rs` 集中单 peer 获取、v1/hybrid/v2 候选竞争、`V2MetadataDownload` 与有界错误摘要；BEP 9/BEP 52 会话协议方法及握手能力保留在核心层。它也是内部编排模块，旧公开 API 重导出保持。

候选竞争继续最多八个下载，首个验证成功的结果获胜，剩余工作由 abort_all 与 JoinSet 释放取消；不新增“返回前全部任务已排空”的保证。连接器、哈希校验、错误汇总上限及旧公开入口保持。

## 验收

| 检查 | 结果 |
| --- | --- |
| Peer 定向测试 | 463 passed / 1 ignored |
| 完整离线 Rust 测试 | 1993 passed / 10 ignored / 0 failed |
| 全目标严格 Clippy | 通过 |
| 10 个改动 Rust 文件格式 | 通过 |
| 146 个原公开/包内函数声明 | 跨核心与重导出模块保持 |

新增 12 项测试：请求状态 5、选片 3、调度/元数据 4；9 项原私有测试随所属模块迁移。独立复核核对写后记账、失败时部分状态顺序、claims 归还、预取预算、退出阶段、候选取消及日志 target。首次编译发现一个移动后未使用的导入，完整测试后仅移除该导入，再通过最终全目标严格检查；未重复运行无行为变更的测试。全仓格式仍仅存在既有 discovery/store.rs 两处差异。

完整测试针对保留既有诊断改动的工作区；四项提交只包含本轮架构、测试及说明。原有恢复性能调查内容保留，未推送或部署 Debian/Oracle。
