# 四项架构优化（2026-10-04）

本轮基于 `950dec4`，在 `codex/extract-transfer-rate` 完成任务运行管理、流水线交付、Peer 帧收发和 DHT 缓存四项拆分。目标是明确职责与资源生命周期，未改变下载算法或承诺公网吞吐提升。既有恢复性能诊断及失败证据保留，按用户要求延后。

## 调整后的边界

```mermaid
flowchart TD
  Manager[TorrentTaskManager] --> Owner[RunningTasks：持有并等待 v1/v2 worker]
  Manager --> Registry[TaskRegistry：状态与完成通知]
  Discovery[Tracker / DHT / LSD / PEX] --> Delivery[delivery：有界交付策略]
  Delivery --> Session[PeerSession：协议状态与下载调度]
  Session --> Admission[SessionAdmission：连接许可与候选租约]
  Session --> Wire[PeerWire：完整帧读取与写入]
  Wire --> Stream[PeerTransport / 字节流]
  DHT[共享 DHT 缓存循环] --> Cache[DhtRoutingCache]
  Cache --> Snapshot[中立路由快照类型]
  Cache --> Atomic[atomic_file：原子文件操作]
  FM[RuntimeDataManager 兼容 API] --> Cache
  FM --> Atomic
```

## 1. 运行任务由明确的 owner 持有

`task_manager/running_tasks.rs` 持有普通下载的 JoinHandle，v1/v2 共用终态发布逻辑；元数据和恢复 worker 继续由各自既有 owner 管理。注册在原 admission barrier 内先登记 owner，再发布任务记录。

`TaskRegistry` 在可变访问的 guard 释放时通知观察者。终态等待先订阅、后检查状态，替换原 10 ms 轮询；取消一个等待者不丢失句柄，其他等待者仍可 join。普通等待不封闭后续注册；服务关闭沿用永久准入屏障并等待已接纳的操作完成后收尾。

新增行为：任务工厂或运行 future panic 会发布固定 `download worker panicked` 失败，避免状态永久停在 Running。旧代际不得覆盖替换后的任务；停止时已记录的 checkpoint/partial 持久化错误仍有更高优先级，普通取消结果保持原行为。

## 2. 流水线交付与资源交接

`peer/delivery.rs` 将交付结果明确为 Sent、Shutdown、Full、Closed。调用者选择等待容量、可取消等待或同步尝试，并继续决定原错误和日志。Sent 只表示进入通道，不表示消费者已处理或持久化。

v1 PEX 仍等待容量，v2 PEX 在共享状态路径中仍同步 `try_send`、队列满时丢弃。v2 discovery 保留原等待与外层取消；Tracker 选择、128 项分批、私有任务代际检查保持。

`SessionAdmission` 将 semaphore permit 和 endpoint lease 随 Session 一起交接；排队和活动期间持有，发送失败或 Session 释放时归还。v1 仍先预留 ready 队列容量再连接，握手成功后的缓存保存仍在交付前按原预算完成。v2 保持原来的握手后交付顺序；未强行统一两个版本的时序策略。旧公开 setter 保持兼容。

## 3. PeerWire 负责帧，PeerSession 负责协议

`peer/wire.rs` 持有流、接收缓冲、帧 deadline、最大帧长和 I/O 超时；提供完整帧读取和消息写入。`PeerSession` 保留 KeepAlive 探测策略、协议状态更新、扩展消息、请求窗口和上传统计。

取消帧读取会保留半帧与原 deadline。写入时反向读取的上限仍为 4 MiB，只缓存、不提前应用协议状态；写超时仍至多 10 秒，成功 Piece 写入后才统计上传。空闲探测不用于半帧超时。首次编译发现提取后非 Send 错误跨 await，已通过缩短错误值作用域修复，未改变公开错误类型。

## 4. DHT 缓存独立于下载状态管理

`dht/snapshot.rs` 保存中立的路由快照 DTO，旧 `dht::runtime` 路径继续重导出。`DhtRoutingCache` 直接服务共享 DHT 缓存循环，生产路径不再反向依赖 `RuntimeDataManager`。

旧 RuntimeDataManager API 每次根据当前 `data_path` 委托新缓存；文件名、JSON、去重/排序/校验、双地址族共享写锁及空活动路由表不覆盖旧缓存的行为保持。原子文件操作下沉到 `atomic_file`，FileManager 保留自己的诊断计时和测试注入层。仍使用同目录唯一临时文件、create_new、0600、flush/sync_data、关闭文件再 rename；错误清理和原取消语义保持，不新增目录 fsync 保证。

## 验收

| 检查 | 结果 |
| --- | --- |
| `cargo test --offline -- --test-threads=4`（含全部默认集成） | 1970 passed / 10 ignored / 0 failed |
| 默认 `cargo clippy --offline --all-targets -- -D warnings` | 通过 |
| `checkpoint-blocking-diagnostics` + `tokio_unstable` 存储回归 | 163 passed |
| 同配置 `download_baseline` trace 例程测试 | 8 passed |
| 同配置严格 all-targets Clippy | 通过 |
| 22 个改动 Rust 文件的 scoped rustfmt | 通过 |
| 全仓 `cargo fmt --all -- --check` | 仅既有 `discovery/store.rs` 两处差异 |

默认测试链接器报告 macOS 大型 debug 测试二进制的 `__eh_frame` 容量警告；测试实际执行通过，未据此声明 release 或线上性能结果。诊断配置仅做功能验收，没有运行新的性能实验。

新增 27 项边界测试：运行 owner 8、交付和资源生命周期 8、PeerWire 6、独立 DHT/原子文件 5；另扩展空活动缓存保护到 IPv6。独立审查分别覆盖 owner 收尾、流水线时序、帧 deadline/预读与持久化兼容性。

本轮未运行公网吞吐或 Debian/Oracle 性能矩阵，未推送或部署。当前工作区原有诊断代码及报告保留，四项架构提交排除这些历史未提交内容。
