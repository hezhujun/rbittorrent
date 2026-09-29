# 类型化准备与 metadata worker 收尾（2026-09-29）

本阶段完成架构分析阶段 5，并补齐 F11 的 metadata worker 生命周期凭证；继续保留原公开 prepare wrapper、HTTP DTO 和磁盘格式。

## 真正的 continuation 不再依赖错误文本

`magnet_bootstrap::MetadataContinuation` 在三个真实有界遍历出口产生，区分 unfinished candidates、active peers、active tracker。其 Display 文案保留原来的三条字符串。

`PreparationContext::prepare` 同步消费底层 `Box<dyn Error>`，只有 downcast 到该类型才产生 `PrepareOutcome::ContinueMetadata`；普通 I/O、peer 或 Tracker 错误即便文案逐字相同，也仍然是 `PreparationFailure`。分类之后持有的结果是 Send 的 owned 值，再执行 Tracker cleanup，避免把非 Send 的 boxed error 留在异步清理等待中。

Manager 的生产 magnet worker 直接消费 `PrepareOutcome<String>`：

- `Ready(id)` 执行原来的持久化 handoff。
- `ContinueMetadata` 保持 ResolvingMetadata 和当前 attempt，只让出执行器后继续持久 sweep。
- 普通失败执行 WaitingForRetry 和原退避；遍历全部耗尽仍然增加 attempt。

原来供普通文件和测试使用的 `Result<String, String>` pending 入口保留薄适配，只把成功映射为 Ready，绝不把失败字符串升级为 continuation。

## 共享准备上下文与兼容入口

`src/torrent_runner/preparation.rs` 集中 tracker、peer id、DHT direct/shared、共享 TCP/LSD/uTP、Tracker source IP、MSE 与 metadata public tracker 选项。

CLI v1/hybrid 与 Manager 的 v1/hybrid 直接构建该上下文并准备；CLI v2 和 Manager v2 文件也通过其 v2 方法进入既有准备实现。v2 仍使用自己的协议路径和既有 timeout，并未合并 wire loop 或扩展 Manager 的协议支持。

原公开 `prepare_torrent*` wrapper 的参数、返回类型及错误 Display 保持：for_source 的早期解析错误直接返回，真正 preparation 失败（包括 continuation）继续包装为 `io::Error::other`，保留旧 downcast 边界；内部统一委托上下文再适配回 Result。CLI 的 Ctrl-C 外层和 Tracker Stopped cleanup 保留；CLI 对本轮 continuation 的退出行为保持原样，自动延续属于 Manager 已有的 pending 重试流程。

## 生命周期凭证与停机汇合

Manager 新增独立 `MetadataWorkers` 登记表保存 task id 与真实 JoinHandle，登记发生在现有 registration 屏障内。它独立于 `TorrentTaskEntry`，所以用户 Stop、Remove、Restart 或任务代际替换不会遗失旧 metadata worker 的网络收尾。

- 用户 Stop 仍在持久化接受后返回，不强制等待所有网络 cleanup。
- 服务停机先批量通知所有 active worker，再等待控制/source/checkpoint/注册边界。
- 显式释放 registration guard 后，首次 drain 在登记锁内无 await 地移交句柄、安装共享 watch 结果并 spawn 独立 drainer。所有调用者在锁外等待同一最终结果，避免关闭流程占着注册锁等待反向进入注册的迟到 worker。
- 独立 drainer 持有句柄直到所有 metadata worker 退出；任何一次 shutdown 调用取消都不会丢 owner，并发或重复 shutdown 也不会因登记表已取空而提前成功。共享结果在 sender 退出后仍可读取。
- 新登记时回收已完成的句柄。已回收 worker 的 panic/cancellation 记录保留到停机汇总；当前 worker 的 join 错误也记录 task id 和日志。
- 控制完成通知证明持久化操作完成，JoinHandle 才证明 metadata worker 和其 awaited cleanup 已退出。`wait_for_all_terminal` 的旧快照语义不被误称为后台清理完成。

新增公开 Rust 错误枚举 variant `TorrentTaskStopError::WorkerFailed(String)`，下游 exhaustive match 需要更新。HTTP 仍使用现有 500 / `task_stop_failed`；不能宣称本阶段完全没有 Rust API 表面变化。

## 验收

新增分类/Send 测试、同文案普通错误必须退避、删除任务后服务仍等待慢 Tracker Stopped 清理而其它任务立即收到 cancel、已回收 worker panic 可在停机观察的回归。原 typed continuation 的三种原因不增加 attempt、完整耗尽退避和可取消测试继续保留；service 错误映射测试扩展 WorkerFailed。

第二轮审查先加入两项 shutdown 回归：并发调用必须等同一个 worker 并看到相同错误；取消首个调用后后续调用仍须等待。主 agent 确认旧 drainer 两项均准确失败（`/tmp/rbittorrent-architecture-boundary-red.log`），之后才应用独立 owned drainer 修复。另新增旧 wrapper 的普通失败 `io::Error` downcast、早期 magnet 解析错误不包装测试。

主 agent 已完成默认 feature 全套串行 `cargo test`：1781 项通过、0 失败、9 项忽略，其中 lib 1588、CLI 26、service 98，其余为集成用例，日志为 `/tmp/rbittorrent-architecture-full-test.log`。

两条 shutdown 红测试均已转绿：`concurrent_shutdown_waits_for_same_metadata_worker_completion` 与 `cancelled_shutdown_cannot_detach_metadata_worker_completion`；旧 wrapper 的普通失败 downcast 和早期解析不包装测试也均通过。typed continuation、普通同文案错误退避、慢 Tracker cleanup 汇合与 panic 诊断包含在同次完整回归中。

严格全目标 Clippy 已由主 agent 验收通过；最终状态见[集中进度与验收记录](architecture-optimization-progress-2026-09-29.md)。
