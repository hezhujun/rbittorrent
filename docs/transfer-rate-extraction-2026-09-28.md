# 第一项架构优化：独立速度采样器

## 范围与分支

源目录分支是 `codex/dht-discovery`，分析 worktree 当时处于 detached HEAD，两者均指向 `e560477421cdd999c184bd9f5570732ae295ba5e`，因此此前架构分析无需重做。本步从该分支创建 `codex/extract-transfer-rate`，保留上轮未提交的分析文档。

本步只实施[架构分析](architecture-analysis-2026-09-28.md)第 7 节的采样器提取，不改变运行策略、协议字节、API、持久化格式或部署。

## 改动与调用路径

- 新增私有模块 [peer/transfer_rate.rs](../src/peer/transfer_rate.rs)，原样迁入 `RATE_WINDOW_COUNT`、`TransferRateSampler` 和 5 项既有算法测试。
- [session.rs](../src/peer/session.rs) 与 [telemetry.rs](../src/peer/telemetry.rs) 分别导入该采样器，消除 `telemetry → session` 的反向依赖。
- [peer/mod.rs](../src/peer/mod.rs) 使用 `mod transfer_rate`，不新增公开 library 模块；类型和三个调用方法继续使用 `pub(super)`，其余字段与内部方法保持私有。

原来 session 定义采样器，telemetry 为了显示速度需要依赖 session；现在两者都依赖只负责采样的小模块。模块移动不搬走运行中的状态：每个 torrent 和每个 peer 仍拥有各自的采样器，未增加共享锁或后台计时任务。

会话接收有效 payload / 成功写出上传 payload → 原调用点 `record_payload`；快照读取 → 原调用点 `sample`。v1/hybrid/v2、peer 详情、停止态速度抑制与进程累计流量的调用时点均保持原样。

## 行为不变量

显示速率仍为最近五个完整一秒窗口：`(B1 + 2*B2 + 3*B3 + 4*B4 + 5*B5) / 15`，B1 最旧、B5 最新。当前未完成秒不参与、缺失秒按零、首秒保留初始值；无新 payload 最迟六秒归零。

payload 计速与整片提交分开，后续 checkpoint/累计计数更新不重复计速；没有 wire 计数时仍使用累计差额 fallback。重复读取不会重复计数，下载和上传独立处理。算法代码本体与迁入的五项测试逐段比对基线，内容未改变。

这一步的收益是明确依赖方向和降低阅读范围，不是提高下载吞吐。

## 验证记录

- 修改前：采样器 5 项、peer telemetry 1 项、停止态速度抑制 1 项，共 7 项定向测试通过。
- 修改后：同一组 7 项定向测试全部通过；其中 5 项测试已迁入 `peer::transfer_rate::tests`。
- `cargo clippy --offline --all-targets -- -D warnings` 通过。
- 修改前首次用宽泛 `rate` 筛选匹配了 18 项测试，17 passed；额外匹配的 DHT UDP 用例因沙箱 socket 绑定 `PermissionDenied / Operation not permitted` 失败。随后使用下方明确筛选，7 项均通过。该失败不是采样器回归证据。
- 修改前 `cargo fmt --check` 已在 `src/discovery/store.rs` 的两处报告格式差异；本步不改该文件。四个本步 Rust 文件的定向格式检查通过，修改前后全库格式报告逐字相同。
- macOS debug test 链接器报告 `__eh_frame` 超过 compact unwind 表编码范围的既有 warning；测试二进制成功生成，此提示并非采样算法错误。

定向测试命令：

```sh
cargo test --offline --lib -- payload_rate transfer_rate_sampler peer_rates stopped_task_does_not_display_residual_smoothed_rates
```

格式检查命令：

```sh
rustfmt --edition 2024 --check --config skip_children=true src/peer/mod.rs src/peer/session.rs src/peer/telemetry.rs src/peer/transfer_rate.rs
```

另外用一次性源码比对确认：session 除移除采样器/五项测试并添加 import 外与基线一致，telemetry 只改 import，peer/mod 只新增私有模块声明。没有修改生产调用点，也没有放宽可见性来迁就测试。

`git diff --check` 通过；协作指南和路线图已同步。源码重构只涉及上述四个 Rust 文件，既有架构分析文档保留并补充了源分支说明与本步链接。

本次提交收录第一步代码及架构/验证文档。未运行完整 Rust/Web 回归、性能基准或公网试验，未部署。完整分支收尾仍按 AGENTS.md 要求另行验证；本步没有网络行为变化。
