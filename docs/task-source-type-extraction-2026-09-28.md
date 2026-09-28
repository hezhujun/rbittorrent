# 第二项架构优化：独立任务来源类型

## 范围与依赖

第一步速度采样器及架构文档已提交为 `0eacd28`。本步继续在 `codex/extract-transfer-rate`，实施[架构分析](architecture-analysis-2026-09-28.md)第 2 阶段中的一个小切片：把 `TorrentTaskSourceType` 从 Manager 提取到私有 [task_source.rs](../src/task_source.rs)。

此前 Manager 使用 pending store，而 pending store 又为了来源枚举导入 Manager。现在二者共同依赖只包含类型定义的模块；存储层不再反向依赖编排层。类型定义及其 derive、Serde 属性保持原样，既有来源分类函数继续由 Manager 使用。

调用关系：Manager 分类来源并构造任务 → `SavedPendingTask.source_type` → pending store 序列化保存；恢复时按同一枚举读取。此次只改变类型定义位置，分类、状态流转、磁盘写入和恢复代码没有变化。

## 兼容边界

- `task_manager` 使用 `pub use` 重导出同一类型，原公开路径 `rbittorrent::task_manager::TorrentTaskSourceType` 继续有效。服务 DTO 和既有外部调用方无需修改。
- `task_source` 为私有 library 模块，未添加第二个公开模块入口。
- JSON 名称保持 `magnet`、`http`、`torrent_file`、`unknown`；`Unknown` 仍为显式值，不能把未知字符串静默转换为它。
- pending 文件的位置、字段、时间戳、重试信息与状态标签均不变，不需要迁移已有数据。
- 本步未提取任务状态、错误或停止原因，也未修改任务锁、网络行为或生命周期。

## 验证设计

先在旧实现上增加并运行 [外部兼容测试](../tests/task_source_type_compat_test.rs)，再移动定义并复跑：

1. 从旧公开路径构造四个枚举值，验证固定 JSON 名称的双向转换。
2. 验证未知字符串、大小写错误及非字符串 JSON 仍拒绝解析。
3. 将固定 [pending JSON 样本](../tests/resources/pending-task-source-types.json) 写入临时目录，经真实 `PendingTaskStore` 读取并逐条保存，比较全部 JSON 字段。样本是按既有格式构造的测试数据，覆盖四种来源及 stopped/waiting_for_retry/resolving_metadata/failed 状态，不是生产数据副本。

同时运行既有 7 项 pending store 测试及 1 项来源分类测试，保留损坏文件、权限、symlink 和并发写保护的回归覆盖。

```sh
cargo test --offline --test task_source_type_compat_test
cargo test --offline --lib -- pending_task_store::tests classifies_user_facing_torrent_sources
cargo clippy --offline --all-targets -- -D warnings
rustfmt --edition 2024 --check --config skip_children=true src/lib.rs src/task_manager.rs src/pending_task_store.rs src/task_source.rs tests/task_source_type_compat_test.rs
```

源码逐段比对确认枚举定义原样移动，Manager 除移除定义和调整导入外与 `0eacd28` 一致；pending store 不再引用 Manager。

## 验证结果

- 迁移前后均为 3 项兼容测试、8 项既有测试全部通过。
- `cargo clippy --offline --all-targets -- -D warnings` 通过。
- 五个本步 Rust 文件的定向格式检查和 `git diff --check` 通过。全库 `cargo fmt --check` 仍仅报告原有 `src/discovery/store.rs` 两处差异，报告与第一步修改前逐字一致。
- macOS debug lib test 链接仍有既有 `__eh_frame` 超过 compact unwind 表编码范围的 warning，迁移前后均出现；测试成功生成并运行。

第二步代码与验证文档已提交为 `8166fb9`，未部署；没有运行完整 Rust/Web 回归、性能基准或公网试验。该切片改善依赖方向，不声明吞吐或运行性能提升。
