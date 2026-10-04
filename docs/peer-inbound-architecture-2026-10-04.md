# Peer 入站基础设施拆分（2026-10-04）

本轮按用户要求回到架构优化。此前恢复性能实验与失败样本保留，暂不作为本次架构提取的阻塞项；不据此宣称性能问题已解决。

## 职责与依赖

原先 `peer/session.rs` 同时承担共享 TCP 监听、MSE/明文检测、按原始 info hash 分发和 torrent 会话。网络服务和 uTP 接入因此需要引用会话实现。现将连接入口与会话处理分开：

- `peer/stream.rs`：TCP、MSE TCP、uTP、WebTorrent 的字节流与 I/O 委托。
- `peer/inbound.rs`：监听端口选择、共享 TCP listener 生命周期、明文/MSE 识别、入站握手和路由表。
- `peer/handshake.rs`：握手编码、解码、读写及共用超时读取。
- `peer/transport.rs`：出站连接策略和共享 uTP 服务，通过 inbound 路由已建立的连接。
- `peer/session.rs`：接管连接后的会话、扩展协商、库存及传输处理。

```mermaid
graph TD
    NetworkServices --> Inbound
    NetworkServices --> Transport
    Transport --> Inbound
    Transport --> Stream
    Inbound --> Stream
    Inbound --> Handshake
    Session --> Transport
    Session --> Inbound
    Session --> Handshake
```

`inbound` 不引用 `session` 或连接编排模块 `transport`；stream 不反向依赖它们。生产消费者使用新路径，旧 `session` 入站 API 与 `transport` 字节流 API 继续公开重导出，既有外部调用与集成测试保持兼容。

## 保持的行为

路由仍先克隆发送端、释放路由表读锁，再等待有界队列；注销不撤回已经取得发送端的投递。监听任务不持有 `SharedPeerListenerInner`，最后一个 listener handle 释放后通过原 watch 关闭接收循环。明文检测继续 peek、不消费字节，MSE 匹配 hash 与解密后的 BT 握手 hash 继续校验。各阶段超时、错误文本、原两条 warning 的 tracing target 保持。

本轮不改变下载调度、Tracker 策略或持久化。原有后台握手任务仍按既有方式运行；监听器退出不新增对这些任务的统一 join，路由队列等待也未新增总超时。

## 验收

独立代码复核确认四个迁移块与原实现等价（除导入、可见性、保留日志 target 及格式变化）；无阻塞发现。Peer 定向回归 432 passed / 1 ignored；五组端口与协议集成测试 13 passed / 0 ignored；完整 Rust 回归 1943 passed / 10 ignored；严格 `cargo clippy --offline --all-targets -- -D warnings` 通过。13 个本次 Rust 文件的格式检查通过，全仓 `cargo fmt --all -- --check` 仍仅报告既有 `src/discovery/store.rs` 两处格式差异。初轮编译遗留的 HashMap import 已移除，完整回归及 Clippy 使用修正后的源码。新增边界测试覆盖满队列时路由表仍可操作、非最后一个 listener clone 释放后仍能接收，以及最后一个 clone 释放端口。原私有明文检测测试迁到 inbound，既有 TCP/uTP/MSE、预读握手续接和外部 API 路径测试保留。

本次提交仅包含这项提取、边界测试及对应文档。先前未提交的恢复诊断源码、工具和报告保留在工作区。本轮不推送、不部署。

本轮验证基于保留既有未提交改动的当前工作区；日志保存在 `/tmp/rb-architecture-inbound-20261004/`，计数不包含历史性能实验。
