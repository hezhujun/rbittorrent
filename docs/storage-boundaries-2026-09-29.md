# 持久化仓储边界

日期：2026-09-29。分支：`codex/extract-transfer-rate`。本轮由子 agent 实施，主 agent 统一验收，未提交或部署。

## 当前分工

- `CheckpointStore` 是 v1/hybrid checkpoint 的具体 owner：持有 codec、64 个等待槽位、weak pending queue 和单 writer。`CheckpointAccess` 借用当前 manifest 路径，执行 manifest/sidecar 编解码、原子写、完成并集、恢复精确替换以及删除。既有全局 TASK_STATE_WRITE_LOCK 原身份移入该仓储，跨 manager 串行性保留。
- `CacheStore` 专门处理 raw metadata、peer cache、IPv4/IPv6 DHT routing snapshot。缓存操作借用当前路径；peer evidence 的独立保存任务自己持有路径字符串。peer hash 锁表和 DHT 全局写锁仍是共享静态 owner，不因 facade 每次创建短期访问对象而重新创建锁。
- `FileManager` / `V2FileManager` 继续负责实际 payload 读写与 v1/v2 布局/校验。`RuntimeDataManager` 的 add/restore/delete 保留现有 reservation 与文件系统安全校验顺序，并协调新的 checkpoint 仓储；没有引入独立 PayloadStore，也没有移动共享 v1/v2 reservation 表。
- `PayloadPolicy` 的小切片仅提取 identity、selection、词法路径归一化三个无异步 I/O 策略，实际文件系统验证仍由原 owner 执行。

这是具体 owner 和访问边界的分离，不是把巨型 impl 分放多个文件。checkpoint queue/codec 只属于 CheckpointStore，cache I/O 和锁只属于 CacheStore，公开 facade 继续兼容已有调用者。payload 高风险的 admission/reservation 协调保留在 facade 有利于维持原时序，不把它描述为已经全面迁移到新仓储。

## 兼容与顺序

公开 `RuntimeDataManager::data_path`、`files` 与全部方法签名保留。仓储每次借用当前路径，调用者修改 public data_path 后不会继续写入旧路径。`load_data` 只有完整成功后才替换内存 map，文件不存在仍清空，损坏文件仍保留旧内存并报错。

完成保存继续合并 verified pieces 的并集；恢复重验则精确替换，能够清除损坏/丢失片的完成位。取消调用者仍通过 weak queue 消失；不存在新增 detached checkpoint writer。删除仍在既有全局锁下更新 manifest 后，再按 owner 释放 reservation。v2 checkpoint owner及其独立写锁保持原状。

文件路径、JSON/旧 sidecar/拆分 codec 格式、敏感文件权限、legacy temporary/symlink 防护、原子 rename 和 fsync 策略不变，没有数据迁移或双写。

## 验证记录

阶段中间验收（CacheStore 和 CheckpointStore 完成时）：`cargo check --offline --all-targets` 零警告；主 agent 运行 task_manager + pending_task_store + file_manager 共 203 项库测试通过。

新增兼容测试 `repository_facade_follows_mutated_public_path_and_preserves_inventory_on_error`，覆盖公开 path 变化后 checkpoint/metadata/peer cache 的写入位置、旧文件保留和坏 manifest 不清空内存。最终验收已完成：完整默认 Rust 测试串行运行，共 1781 项通过、0 失败、9 项沿用 ignored；其中 lib 1588 项通过。已核对 `/tmp/rbittorrent-architecture-full-test.log`，新增公开路径兼容回归、PayloadPolicy 调用路径与既有 file_manager 恢复/存储测试均通过。严格全目标 Clippy 已通过；最终汇总见 [集中执行与验收进度](architecture-optimization-progress-2026-09-29.md)。

既有测试继续覆盖 checkpoint round-trip、split codec、恢复重验清位、并发完成并集、取消 leader/follower、队列有界、保存失败重试、remove 竞态、跨 v1/v2 payload reservation、symlink与peer缓存并发合并。

## 审查与回退

自动审批拒绝过一次批量三仓储重写和一次大范围 payload 改写。没有执行被拒脚本；实际实现改为 cache、checkpoint 两个独立步骤并分别完成类型检查，再采用主 agent 审阅的纯策略精确 patch。备份保存在 `/tmp/rbittorrent-file-manager-before-boundaries.rs` 与逐步 checkpoint 备份，供本次 diff 校对，不属于持久化数据备份。
