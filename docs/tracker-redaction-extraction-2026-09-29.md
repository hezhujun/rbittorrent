# 第三项架构优化：独立 Tracker 脱敏策略

## 目录与分支

第二步任务来源类型已提交为 `8166fb9`。按用户要求，开发分支 `codex/extract-transfer-rate` 已从独立 worktree 切到 `/home/user/rbittorrent`，本步直接在该源码目录修改。第一步提交 `0eacd28` 同时保留在此分支中；原 `codex/dht-discovery` 引用保持原基线。

## 范围与依赖

本步继续实施[架构分析](architecture-analysis-2026-09-28.md)第 2 阶段中的单组提取：将 Tracker URL 和错误文本的脱敏函数、私有辅助函数及常量移到私有 [tracker/redaction.rs](../src/tracker/redaction.rs)。

原来 TrackerManager 使用 registry，而 registry 为了日志脱敏又导入 Manager。现在 Manager 和 registry 共同依赖独立策略模块。Manager 的旧公开路径通过 `pub use` 保留；CLI、runner、生命周期和任务快照的调用方保持原样。

Rust 知识点是模块职责与重导出：`pub use` 提供同一函数的兼容入口，不复制实现，也没有额外包装调用。网络请求仍使用原始 URL，脱敏结果只用于已有展示、错误与日志调用点；不改变协议字段或请求字节。

## 保持的规则

- URL 标签仅保留 scheme、host 与非默认端口；IPv6 方括号、无效 URL 及缺失 host 的既有文案不变。
- 错误文本先替换完整 URL，再替换 credentials、query/fragment 值及路径密钥的编码和解码形式。替换顺序、短值规则及常用路由词处理均原样保留。
- 仍保留错误原因中的普通诊断文字，不改变 Tracker 状态、重试、注册表持久化、并发或超时。
- 这是职责提取，不扩大原有脱敏保证，也不修改其他 URL 策略。

## 验证

五项纯脱敏测试随实现迁入独立模块；三项 Manager mock 集成测试保持原位置，继续核对实际返回错误和日志。新增[外部兼容测试](../tests/tracker_redaction_compat_test.rs)使用旧公开路径，固定 URL 边界输出及编码密钥脱敏后的完整错误文本。

命令均在源码目录运行。复用本任务的独立构建缓存，仅构建产物位于原 worktree 的 `target`，源码没有在那里修改：

```sh
cargo test --offline --target-dir /home/user/.codex/worktrees/dca0/rbittorrent/target --lib -- tracker_log_label tracker_error_redaction tracker_rejection_redacts tracker_transport_error_redacts
cargo test --offline --target-dir /home/user/.codex/worktrees/dca0/rbittorrent/target --test tracker_redaction_compat_test
cargo clippy --offline --target-dir /home/user/.codex/worktrees/dca0/rbittorrent/target --all-targets -- -D warnings
rustfmt --edition 2024 --check --config skip_children=true src/tracker/mod.rs src/tracker/redaction.rs src/tracker/registry.rs src/tracker/tracker_manager.rs tests/tracker_redaction_compat_test.rs
```

- 迁移前后各 10 项定向测试全部通过：5 项纯策略、3 项 Manager 错误/日志回归、2 项外部兼容测试。
- 严格全目标 Clippy 通过。
- 实现、常量和五项迁移测试逐段比对 `8166fb9` 原样一致；Manager 仅移除这些定义并增加重导出，所有生产调用点保持。
- 定向格式检查与 `git diff --check` 通过。全库 `cargo fmt --check` 仍报告 `discovery/store.rs` 两处历史差异，迁移前后报告逐字一致。
- macOS debug lib test 链接器仍有既有 `__eh_frame` compact unwind 表大小 warning；迁移前后测试二进制均成功运行。

第三步已提交为 `8698e08`，未部署；未运行完整 Rust/Web 回归、性能基准或公网试验。后续分支收尾仍需完整验证。
