# 第五项架构优化：终态 pending peer 保存释放全局任务锁

## 范围

源码目录 `/home/user/rbittorrent`，分支 `codex/extract-transfer-rate`。上一步上传用例尚未提交，本步保留其改动，继续[架构迁移阶段 4](architecture-analysis-2026-09-28.md)中的一个独立切片。

本步仅把 **Stopped / Failed 的 pending magnet** 手动 peer 保存移出全局 `tasks` 锁。ResolvingMetadata / WaitingForRetry 的原有保存路径继续保留锁内 I/O，因为它们还与重试状态持久化共享序列；本步不迁移完整 TaskHandle，也不宣称消除了所有全局锁 I/O 或全服务阻塞。

## 设计与顺序

[task_manager.rs](../src/task_manager.rs) 的每个 entry 新增可选的 `pending_source_write` 完成通知。读取快照仍只需短暂访问任务表，不等待该通知。同任务的后续添加、Restart、Remove 与运行态替换在全局锁外等待，再重新查找当前 entry；等待后比对通知通道，不能清掉后来操作的通知。

终态保存步骤：

1. 锁内核对状态、解析规范化 endpoint、去重并检查 4096 上限，构造新的 raw magnet source。
2. 在 entry 登记完成通知并启动持久化 worker，释放全局锁。worker 继续使用原 pending store 原子写及 owner-only 规则。
3. 落盘成功后重新短暂获取任务表锁，校验任务 shutdown 通道和操作通知身份，更新 source 与 Queued 诊断，再发布完成结果。失败不改 source，不增加成功诊断。
4. 调用方等待结果；请求取消不会取消已接收的保存，避免磁盘和内存交接被中断。

交接清理在准入时同样核对 worker shutdown 通道；迟到的旧 worker 不得删除新代际的 pending 记录。

新通知仅表示本任务正在保存或进行 metadata 交接清理，不复制任务状态，不新增任务 ID 或磁盘字段。metadata 成功交接的 pending 删除也使用同一通知来串行化，但删除 I/O 仍在任务表锁外，以防已停止解析任务的迟到清理与手动保存交错。

停机先在短锁内关闭准入并通知所有活动下载，再与原检查点/运行意图收尾一起等待已接收的来源保存；保存失败纳入停止错误。新增 pending peer 请求在停机屏障后拒绝。终态任务的暂停原因与状态保持，不自动 Restart。

## 验证

旧实现先运行慢存储回归：占用 pending store 写锁后，保存 peer 会占用全局任务锁，新测试按预期失败；原有持久化去重及关闭队列测试通过。

定向场景覆盖：慢保存时任务表可用、列表和其他任务读取可完成；两个添加串行合并；请求取消后停机仍完成落盘/内存交接；损坏存储不发布来源或成功诊断；Remove 等待后无记录复活；Restart 使用最新 peer；旧完成通知不清掉新通知及通道关闭后能释放等待。

- 修复前新阻塞回归按预期失败，原有两项 peer 测试通过。
- 修复后先验证 9 项 peer/通知定向测试，再补迟到 metadata 交接的任务代际测试；最终任务管理与 pending store 共 97 项全部通过。
- 迟到交接测试模拟同 ID 已进入新一代，等待旧 worker 实际退出后核对新磁盘记录和内存来源均保持。
- 进程回归首次并行运行 5 项通过，关闭自动恢复用例在首次等待 resolving_metadata 时超时，尚未进入停止；同一用例单独复跑通过。当前未确认初次超时根因，不能归因于端口或本次锁改动。随后六项进程测试串行运行全部通过。

- `cargo clippy --offline --all-targets -- -D warnings` 通过。
- 上一项上传用例的 16 项服务测试复跑通过。定向格式与 diff 检查通过，全库 fmt 仍为原有 discovery/store.rs 两处差异，报告与基线完全一致。

测试用存储锁与 watch 确定性交错，不靠公网吞吐或随意 sleep 推断正确性。macOS lib test 编译有既有 compact unwind 表大小 warning，测试二进制正常运行。

验证命令：

```sh
cargo test --offline --lib -- task_manager::tests pending_task_store::tests
cargo test --offline --test service_restart_recovery_test -- --test-threads=1
cargo test --offline --bin rbittorrent-service -- upload_torrent managed_sources::tests
cargo clippy --offline --all-targets -- -D warnings
```

## 限制

共享 pending JSON 的存储锁仍会串行化文件写入；活跃 pending 的旧路径、其他任务控制路径仍可能持有全局锁等待 I/O。本步只保证这条终态保存路径本身释放全局任务锁，未做性能基准。正常服务停机等待已接收保存；进程被强杀或掉电仍不承诺内存交接完成。

未提交、未部署。完整分支收尾回归另行进行。
