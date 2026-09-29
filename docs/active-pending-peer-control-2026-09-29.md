# 第六项架构优化：活跃 pending peer 保存释放全局任务锁

源码目录 `/home/user/rbittorrent`，分支 `codex/extract-transfer-rate`。本步在[第五步](terminal-pending-peer-control-2026-09-29.md)基础上，把 ResolvingMetadata / WaitingForRetry 磁力任务的手动 peer 保存接入同一持久化 worker。第四、第五步的未提交改动保持。

## 保存与控制顺序

`TorrentTaskManager::add_manual_peer` 在短暂持有任务表锁时完成规范化、去重、4096 上限检查，并登记本任务的保存通知。随后 worker 在全局锁外更新 pending JSON；成功后才发布内存 source 和 Queued 诊断。保存失败不会发布新增 peer；调用方取消不取消已接收的保存。没有 pending store 的内存管理器保持原有行为。

活跃 worker 每轮读取 source、继续未完成的 metadata 遍历、进入重试等待、重试到期和发布失败之前，都通过 `lock_after_pending_source_write` 等待同任务保存。等待期间不持有全局任务锁，返回后重新验证 shutdown 通道代际、取消标记和预期状态。这样重试持久化不会用旧来源覆盖刚保存的 peer，旧 worker 也不能改写同 ID 新一代的状态。

用户 Stop 在构造 Stopped 持久化快照之前等待来源保存，因此暂停记录包含新 peer。服务 shutdown 沿用第五步的顺序：先关闭准入并通知全部活动任务，再排空已接收保存；来源 worker 仅更新 source，不会把内存 Stopped 恢复成 ResolvingMetadata。磁盘保留解析/重试意图，配合 service_shutdown 原因供恢复流程使用。首次解析在保存后重新检查取消，不会在停机屏障后启动。

metadata 交接继续使用第五步的运行登记和清理通知，等待保存完成后再替换任务、删除 pending 记录。成功交接后不保留 pending JSON；本步没有改变运行态来源和 peer cache 的持久化契约。

## 验证场景

修复前，新增 `active_manual_peer_slow_save_leaves_registry_available` 回归实际失败：占用 pending store 写锁后，活跃 peer 保存也占用了全局 tasks 锁。修复后通过。

新增七项测试覆盖：

1. 活跃保存受慢存储阻塞时，全局任务锁仍可获得。
2. 解析失败与保存交错时先完成保存再写重试状态；重试计时到期遇到第二次保存时在锁外等待，下一轮使用两个新 peer。
3. 用户 Stop 等待保存，磁盘保留最新来源和 Stopped，内存保留 UserStopped。
4. 请求取消后服务停机仍排空保存，且尚未开始的解析 worker 不会迟到启动。
5. metadata 成功交接等待保存，随后进入 Running 并清除 pending 记录。
6. 损坏存储导致保存失败，不更新内存来源或成功诊断；恢复存储后的重试继续使用原来源。
7. 旧解析 worker 返回失败时，即使同 ID 新一代也是 ResolvingMetadata，也不能覆盖新记录或改变新状态。

测试使用存储锁、通知和虚拟时钟控制交错，不依赖公网下载或真实退避等待。

验证命令：

```sh
cargo test --offline --lib -- task_manager::tests pending_task_store::tests
cargo test --offline --test service_restart_recovery_test -- --test-threads=1
cargo test --offline --bin rbittorrent-service -- upload_torrent managed_sources::tests
cargo clippy --offline --all-targets -- -D warnings
```

实际结果：104 项任务/存储测试、6 项串行服务进程恢复测试、16 项上传/来源管理测试全部通过，严格全目标 Clippy 通过。修改文件的 rustfmt 与 `git diff --check` 通过；全库 fmt 仍为原有 `src/discovery/store.rs` 两处差异，与第五步日志一致。lib test 链接仍提示既有 macOS compact unwind 大小 warning，测试正常执行。本步没有运行全库完整测试或公网下载验证。

## 范围边界

本步只移出手动 peer 保存的 I/O。重试状态持久化、用户 Stop 的状态/原因持久化及其他控制路径仍有全局锁内 I/O；共享 pending JSON 仍串行写入，不能据此声称所有控制操作都不会阻塞列表，也没有吞吐改善结论。下一独立切片可继续迁移重试状态写入，并统一其持久化完成凭证。

本步未提交、未部署。
