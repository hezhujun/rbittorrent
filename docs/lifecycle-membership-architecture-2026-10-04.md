# 任务生命周期与 peer 登记边界（2026-10-04）

基于 `a4abde7`，本轮完成两个架构步骤：集中任务停止和终态的状态规则；集中 v1/v2 共用的 peer 登记状态。协议、公开状态/API、持久化格式及原有恢复诊断保持。

## 任务生命周期

`task_manager/lifecycle.rs` 在任务记录上提供同步规则方法，集中停止资格、checkpoint 选择/复用、排队与准备中恢复的停止发布，以及运行、恢复准备和恢复元数据 worker 各自的终态规则。控制 worker 与 service shutdown 保留副作用编排和任务所有权。普通 StopAll 复用停止资格；终态等待继续使用独立的活动判定。

用户停止先可靠保存暂停意图，再发布停止状态并取消；服务退出先通知所有活动任务，再等待已有控制操作、checkpoint、来源写入和 worker 收尾。两种入口共用状态决策，执行顺序仍由各自原有编排决定。

保留 generation 与 control operation 双身份验证、已接受操作不随调用者取消丢失、已有 checkpoint 复用、Preparing 尚未收尾时保持活动状态、服务退出不覆盖 UserStopped，以及 checkpoint/partial 失败优先级。磁盘操作继续在任务表锁外执行。

## Peer 登记与注销

`peer/membership.rs` 的 `PeerMembership` 持有分片可用性、peer ID 分配、上传槽、super-seed、TEX 和活跃 peer。两个共享下载状态保留原公开方法并委托到该模块。下载登记和发现/遥测登记有独立结束阶段：v1 helper 保留 availability → super-seed → upload 三次锁获取，v2 保留原会话持锁清理；TEX 与 active peer 仍在各自原位置移除。TEX ensure 与显式替换、super-seed 重配置及两版 ID 耗尽错误保持。

```mermaid
flowchart LR
  V1[SharedDownloadState] --> Membership[PeerMembership]
  V2[SharedV2DownloadState] --> Membership
  Membership --> Availability[分片可用性与 peer ID]
  Membership --> Upload[上传槽与 super-seed]
  Membership --> Discovery[TEX 来源与活跃 peer]
```

active_sessions 的 watch 继续反映调度器 JoinSet 中的任务数量。v1/hybrid 与纯 v2 各自的 claims、partial cache、payload commit 和 FileManager 保持独立。登记状态模块是独立叶模块，不使用异步 Drop，不承诺强制 abort 或 panic 自动清理。

## 验收与范围

| 检查 | 结果 |
| --- | --- |
| TaskManager 定向回归 | 138 passed / 0 ignored |
| Peer 定向回归 | 451 passed / 1 ignored |
| 完整 `cargo test --offline -- --test-threads=4` | 1981 passed / 10 ignored / 0 failed |
| `cargo clippy --offline --all-targets -- -D warnings` | 通过 |
| 10 个改动 Rust 文件 scoped rustfmt | 通过 |
| 全仓格式 | 仅既有 `discovery/store.rs` 两处差异 |

新增 11 项边界测试：生命周期 6、PeerMembership 及真实会话退出 5；另加强既有用户停止的先落盘再取消断言。真实 duplex 测试区分 EOF、截断帧与协作取消，并核对另一 peer 的资源保留。

独立复核已核对两种停止顺序、SettingsReload 与 UserStopped 的不同合并规则、旧代际/checkpoint 拦截、metadata 交接和两版 peer 清理阶段。复核中保留恢复终态与完成回执使用同一取消快照，并补充回归；不把 v2 EOF 返回错误改成 v1 的正常结束。公开函数声明对照保持兼容。

上述测试针对含既有诊断改动的当前工作区；本轮仅提交两项架构内容，原有诊断代码和报告完整保留。未推送、部署或运行新的 Debian/Oracle 性能矩阵。
