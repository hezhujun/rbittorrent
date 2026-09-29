# 网络服务所有权与 Discovery 只读策略

日期：2026-09-29。工作目录 `/home/user/rbittorrent`，分支 `codex/extract-transfer-rate`。本项对应架构路线阶段 6，不改变网络协议或配置。

## NetworkServices

新增 `src/network_services.rs`，将 Manager 原有直接 DHT handle、惰性 DHT pool、共享 TCP listener、维持 pool generation 的 DHT lease、LSD weak slots 和共享 uTP 服务归入同一个可克隆 owner。构造、惰性获取和错误路径按原函数等价迁移；Manager 的公开构造器、`configure_shared_dht`、`using_dht_runtime`、`acquire_lsd` 路径保留兼容 wrapper。

- clone 继续共享原 listener/uTP 与 pool 的 owner，不复制 bind 新端口。
- 有 DHT 时 TCP 必须绑定同端口；固定 TCP 端口冲突不回退到其它端口，也不发布半初始化的 listener/uTP/lease。
- shared DHT UDP endpoint 继续由一个 receive owner 分发 KRPC/uTP，复用原 IPv4/IPv6 行为。
- 惰性 DHT generation 在 peer 服务存在时保持存活；最后一个相关 owner 释放后才允许 pool 等待空闲及重新 bind。
- LSD 保持按地址族分槽的 weak 引用；采集观察者传 port 0 不覆盖已有 peer listener 端口。
- service 的手动 DHT owner、Collector 的 pool lease 和任务使用的 peer 服务仍有各自生命期。Collector stop 不主动关闭其它调用者的 DHT/uTP。

此步骤只归拢现有 owner 和 lease，没有引入第二套 listener、后台维护循环或强制关闭期限。

## DiscoveryPolicy

新增 `src/task_manager/discovery_policy.rs`。只读 `DiscoveryPolicy` 持任务注册表和公共 Tracker 设置的 Arc，提供 `snapshot()`，不能执行 Manager 控制操作，也不拥有 Manager 的网络服务。`DiscoveryPolicySnapshot` 只包含采集需要的三项：private wire hash 集合、public v1 hash 到 total bytes 的映射、配置的 public Trackers。

快照先短暂锁注册表克隆 ID/状态引用，再逐任务读取 metainfo 的 private/total_size；不调用 `Manager::list()`，不构造文件清单/peer 详情/Tracker DTO，不采样速度。

保持原身份规则：

- 未解析 metadata 的 pending 磁力任务不进入公开集合。
- public 只收 v1/hybrid，保留 task ID 的前 20 字节 hash 和 total_size；纯 v2 不进入 public v1 map。
- private hybrid 同时排除两个 hash，纯 v2 以其 SHA-256 前 20 字节 wire key 排除。
- 快照仍按 task ID 排序后合并，保持相同 v1 前缀碰撞时原 list 路径的顺序。

Collector 的运行状态改持 `NetworkServices + DiscoveryPolicy`；Discovery worker 每秒只刷新窄策略，LSD 从网络 owner 获取。HTTP 添加下载路径仍经 AppState 的 Manager，目录采集并不因策略提取而获得写任务的能力。

## 验证

接线时增加三项 Manager 回归：public/private/pending 身份矩阵；持 Tracker telemetry 写锁时策略仍可读取，并验证策略读取不提前消耗速度 fallback 的累计字节；单任务状态锁阻塞时全局 registry 仍可读取。

原真实 loopback 网络回归保留并通过 Manager 的旧方法调用新 owner：共享 peer listener/uTP、LSD weak 复用、固定 TCP 冲突及重试、Collector 和下载共享 node、保活租约、最后 owner 释放端口、IPv4/IPv6 KRPC/uTP 同端口路由，以及 Collector stop/restart 与手动 DHT 保活。

主 agent 串行执行的 Rust 接线编译检查已通过：`/tmp/rbittorrent-architecture-check-4.log` 记录 `Finished dev profile`，耗时 26.05 秒。四个网络边界文件已定向执行 `rustfmt --edition 2024 --config skip_children=true`，差异空白检查通过。

最终默认完整 `cargo test` 串行验收通过，日志 `/tmp/rbittorrent-architecture-full-test.log`：**1781 passed、0 failed、9 ignored**，其中 lib 1588、CLI 26、service 98，其余为集成测试。以下本项关键行为均有通过记录：

- 三项新增 `discovery_policy_*` 回归：身份矩阵、无 telemetry/速率采样副作用、等待任务状态时不持全局注册锁。
- `udp_port_sharing_test` 的 6 项真实 loopback 测试：IPv4/IPv6 同端口与分端口 KRPC/uTP、惰性 pool 默认端口及显式 IPv6 peer 端口、Collector stop 后下载租约保持存活。
- Manager 与 Collector 原有 listener/uTP 复用、固定 TCP 冲突、LSD weak 生命周期及 start/stop/restart 释放端口测试。

集中验收和后续检查状态见 [架构优化进度](architecture-optimization-progress-2026-09-29.md)。严格全目标 Clippy 已通过。此次网络验收使用本地隔离 loopback；没有公网探针、提交或部署。
