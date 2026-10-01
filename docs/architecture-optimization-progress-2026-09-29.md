# 架构优化执行与验收结果

2026-09-29 用户授权使用子 agent 实现全部优化，由主 agent 审查和验收。范围对应 [架构报告第 6 节](architecture-analysis-2026-09-28.md)的九个迁移阶段，现已全部完成本轮实施及本地验收。原报告中的数据库迁移、统一全部 v1/v2 wire 循环、拆 crate、push telemetry 属于另行评估方向，没有将这些设想冒充本轮成果。

工作目录 `/home/user/rbittorrent`，分支 `codex/extract-transfer-rate`，实施起点 HEAD `8698e08`。原第四至六切片与后续优化、测试及文档由本次提交一起收录。提交前已核对代码仍处于验收范围；没有创建新 worktree、推送或部署。

本文保留2026-09-29九阶段架构验收快照。随后本地下载性能基线、checkpoint资源锁、目录解析及原子写相关窄优化的当前进度见[Checkpoint收尾记录](checkpoint-optimization-closeout-2026-10-01.md)；后续测试总数和测量结果不替换本文历史验收数字。

| 阶段 | 完成内容 | 实施记录 |
|---|---|---|
| 1 速度采样器 | 独立共享算法，保持五秒权重和采样时机；已有提交 0eacd28 | [记录](transfer-rate-extraction-2026-09-28.md) |
| 2 小领域/策略 | 独立 SourceType 和 Tracker 脱敏，保留旧公开路径；已有提交 8166fb9、8698e08 | [来源](task-source-type-extraction-2026-09-28.md)、[脱敏](tracker-redaction-extraction-2026-09-29.md) |
| 3 应用用例 | 上传、恢复、删除由 application 编排，保留补偿与来源清理顺序 | [记录](application-usecases-completion-2026-09-29.md) |
| 4 每任务控制 | peer 保存、重试转换、Stop、Remove 的慢 I/O 移出全局 tasks 锁，代际及已接受操作完成通知隔离 | [记录](task-control-completion-2026-09-29.md) |
| 5 准备流程 | PreparationContext 与 typed continuation/outcome；metadata worker 独立登记，取消安全的共享停机完成通知 | [记录](typed-preparation-2026-09-29.md) |
| 6 网络资源 | NetworkServices 持共享服务及租约，Collector 使用窄 DiscoveryPolicySnapshot，避免展示遥测采样 | [记录](network-services-boundary-2026-09-29.md) |
| 7 会话策略 | 共享上传准入与 PayloadCommit；片布局/发布失败归还重试字节，成功后计账 | [记录](session-policy-boundaries-2026-09-29.md) |
| 8 存储职责 | CheckpointStore/CacheStore 拥有各自 writer 与锁；原 FileManager 保留 payload I/O，提取 PayloadPolicy | [记录](storage-boundaries-2026-09-29.md) |
| 9 Web 生命周期 | 请求取消/轮询 helper、集中 DTO 契约及后端/认证响应隔离 | [记录](web-lifecycle-extraction-2026-09-29.md) |

## 独立审查发现并修复

- 片 payload 写入后最终布局失败，会在 shared verified 尚未发布时丢失重试字节。先用真实文件系统阻塞复现，再让 receipt 持有原 Vec 至发布成功；v1、v2 早期/后期布局、解除障碍重试及重复计账全部通过。
- metadata worker 的首次 drain 将 JoinHandle 移入关闭请求，会让并发关闭提前返回，取消请求还会遗失 join 所有权。两项测试先失败，再使用独立 drainer 和共享 watch 完成通知修复；所有调用者等待同一 metadata 收尾结果。
- 旧 prepare wrapper 继续保留早期解析错误类型及后续 io::Error downcast；新 Context 内部只有真实 MetadataContinuation 能跳过退避，同文案普通错误不会触发续扫。

## 最终验收

- `cargo test --offline -- --test-threads=1`：**1781 passed / 0 failed / 9 ignored**，32 个测试结果块。lib 1588、CLI 26、service 98、集成测试合计 69。包含 6 项服务进程恢复及 6 项 IPv4/IPv6 DHT/uTP 端口共享测试。日志 `/tmp/rbittorrent-architecture-full-test.log`。
- `cargo clippy --offline --all-targets -- -D warnings`：通过。首轮发现一处新增测试的多余 Vec，改为切片后严格复验通过。日志 `/tmp/rbittorrent-architecture-clippy-final.log`。 最后仅修改 fixture 的 Vec 为切片后，该慢 Tracker cleanup 回归单项再次通过，日志 `/tmp/rbittorrent-architecture-final-fixture.log`。
- Web：**168 单测通过**；lint、typecheck、build 通过；production proxy **1 项通过**。日志 `/tmp/rb-web-stage9-*.log`。
- 真实隔离 Chrome + production vinext + mock API：详情点击、断连快照/表单保留、恢复连接、Discovery 回车/按钮搜索及空结果、多语言与 Settings 导航通过，共 23 次请求。日志 `/tmp/rb-architecture-browser.log`；这是页面交互验收，不代表公网实际下载。
- `git diff --check` 通过；全库 fmt 输出与起始日志逐字相同，仅 `src/discovery/store.rs:342`、`:485` 两处原有差异，未混入本轮修改。最终 `/tmp/rbittorrent-architecture-fmt-final.log` 与基线 `/tmp/rbittorrent-peer-control-fmt-final.log` 已比较。
- lib test 仍有 macOS 链接器既有 compact-unwind 大小警告；不是 Rust 编译/Clippy 新警告。9 项依赖外部环境的 ignored 测试未执行，没有把忽略当作通过。

## 兼容与范围

磁盘 codec、路径、HTTP DTO/状态码、原 prepare 方法签名和展示速率算法保持。新增公开 Rust 枚举分支 `TorrentTaskStopError::WorkerFailed(String)`，下游 exhaustive match 需要更新；HTTP 仍映射已有 500 / task_stop_failed。用户 Stop 的接受语义保留，服务停机则明确等待 metadata worker cleanup。

未迁移数据库或全面合并协议循环；未改变下载调度参数，也没有测得或宣称公网吞吐改善。当前结论为源码结构和失败/取消边界的本地验收完成，不能替代部署验收。
