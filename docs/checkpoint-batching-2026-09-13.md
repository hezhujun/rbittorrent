# 并发 checkpoint 合并（2026-09-13）

## 问题与范围

前一阶段把每次保存的两份 JSON 从约 9.57 MB 缩小到约 2.35 MB，但多个 peer 几乎同时完成分片时，仍逐次读取、合并并重写相同静态元数据。本步只合并已经排队的完成快照，不改变 JSON schema，不引入 debounce 或后台写入器。

此前全部工作已提交为 `8f50ff7`（`codex/dht-discovery`）。本报告所述后续优化单独保留在工作树中。

## 实现与持久化语义

`RuntimeDataManager` 最多接纳 64 个 checkpoint 快照；信号量在复制快照前取得。待处理队列保存弱引用，取消的调用不保留其大块元数据，入队时清理失效项。超过容量的调用等待空位，不丢弃完成状态。

调用者依次取得管理器写锁和原有全局状态写锁，再收集存活请求。相同 torrent 的快照按现有规则合并：完成位取并集，累计 downloaded/uploaded 取最大值，identity/selection 不匹配则报错。不同 torrent 独立保存，一个请求校验或写入失败不使其他组失去结果。先与磁盘状态再次合并，再完成 manifest 和 sidecar 的 owner-only 原子保存，最后才向所有相关调用者确认成功。

全局锁覆盖整个批次，避免与精确恢复写回、Remove 交错。取消的 leader 不留下后台任务；尚未收到结果的 follower 保留自己的快照，在取得写锁后可重新发起保存。HTTP Seed、WebSeed 与 peer 原有逐片等待 checkpoint 的顺序继续保持。v2 格式和保存路径没有改变。

本次优化减少的是并发情况下的保存次数；每次实际保存仍包含完整元数据。单 session、单片串行保存没有可合并请求，因此不会获得相同收益。按请求数量有界并不等于固定字节上限：额外快照内存取决于 torrent 元数据大小，最高 64 份。

## 测试与测量

先补测试，覆盖：不同旧快照的完成位合并及 sidecar 一致、所有调用者等待可靠保存、已确认的 follower 不再重复写磁盘、leader 取消后 follower 继续、整个批次错误传播和后续恢复、64 请求容量以及取消快照不写入。

基准工具增加 `concurrent` 模式：同一只读 fixture、专属临时目录、预热一次，然后同时提交 20 个 uploaded 递增快照。每个调用均等待保存，结束后验证累计计数没有丢失。`wall_ms` 是整批实际经过时间，`total_ms` 是各请求延迟之和，两者不可混用。

Debian release、同一 fixture 的测量结果：

| 指标 | 原紧凑 JSON | 合并并发请求 |
| --- | ---: | ---: |
| 20 并发请求全部完成 wall time | 1895.3 ms | 180.8 ms |
| 并发请求响应中位数 | 1092.4 ms | 177.1 ms |
| 单请求串行响应中位数 | 89.5 ms（前轮） | 91.5 ms |
| 串行 20 次累计时间 | 1858.2 ms（前轮） | 2009.2 ms |

整批并发等待减少约 90.5%（约 10.5 倍），串行没有同样收益；单次串行测量的极值 272 ms 也说明文件系统调度存在波动。这是同机、同 fixture 的合成并发负载，不保证实际下载速度同比变化。实际保存文件体积仍分别为 1,173,716 与 1,173,671 字节。

checkpoint 定向 13 passed，文件管理 83 passed，完整 lib 1379 passed / 3 ignored，service 78 passed，严格 Clippy、fmt、diff 检查通过。初次沙箱运行中两项 socket fixture 被 `Operation not permitted` 阻止，放开本地 socket 权限后全部通过。

Debian 原生 release 使用 locked/offline 构建，96 个 Rust 源文件与 Cargo 文件 SHA-256 与本地一致。证据位于 `/home/user/rbittorrent-publicfix.mZPziT/checkpoint-batch-{before,after,sequential,build}.log`，源码清单为 `checkpoint-batch-source-sha.json`。

## 公网复测

沿用官方 Ubuntu 24.04.4 Server torrent，hash `62a4d9e139f3315f8716bcccca0cc984a9809da1`，每片 256 KiB，34 个相同 Tracker。每轮目录和缓存全新，rbittorrent 与临时 qBittorrent 不同时下载此 hash；临时 qBittorrent 排除局域网、loopback 和自身公网地址以免同机互传。原 qBittorrent 用户任务及配置未修改。每轮结束恢复正式 rbittorrent 服务。

本轮 rbittorrent 180.08 秒完成 1880 片、470 MiB，含启动平均 2.61 MiB/s，最后 API 瞬时速度约 3.15 MiB/s。此前紧凑 JSON 版 180 秒为 1428 片、357 MiB、1.98 MiB/s；本轮完成量高约 31.7%。公网 peer 组合变化，不能把这个差值解释成纯粹由代码带来的固定增益。

结束后独立读取 ISO：1884 个分片 SHA-1 匹配，共 493,879,296 字节；另按 checkpoint 的每个 verified 位逐个读取校验，1884 个声明全部正确，无坏标记。两次计数的 4 片差异来自停止收尾，不能计入 180 秒成绩。日志没有 PEX/checkpoint/panic/hash mismatch 关键字。

最后 Tracker 快照无 updating；中途 64 条连接历史按 endpoint 取最新事件后，剩余 connecting 的年龄为 0–8 秒，没有证据表明它们是超时残留。连接事件是有界历史而非全量当前会话表，不应把历史 connecting 条数当成卡住的连接数。真实 session 峰值 33；rbittorrent 的 outbound 与 inbound 分别受限，不能把它称作与 qBittorrent 相同的全局 20 连接限制。

证据目录 `/home/user/rbittorrent-publicfix.mZPziT/serial-batch-ybqqzquw`，包含采样、日志、payload、恢复状态、独立哈希结果和 `batch-validation.json`。中途诊断快照在父目录 `batch-mid-diagnostics.json`。


### 同期 qBittorrent 串行对照

rbittorrent 结束后，临时 qBittorrent 用另一个全新目录运行相同 torrent。180.01 秒完成 5079 片、1269.75 MiB，平均 7.05 MiB/s；收尾后独立 SHA-1 匹配 5106 片、1,338,507,264 字节。180 秒成绩约为本轮 rbittorrent 的 2.70 倍，差距仍然明显。

qBittorrent API 最后一次 peer 快照显示 20 个连接：19 个 μTP、1 个 BT，19 个有累计下载数据，17 个当时正在传输。这证明该对照的吞吐来自真实 peer payload。rbittorrent 日志有 155 次 uTP 和 142 次 TCP 出站传输成功事件，说明 uTP 并非完全不可达；这些是整轮事件计数，含重复尝试且未必完成 BitTorrent 握手，不能与 qBittorrent 最后一刻的 20 个连接直接相除。

qBittorrent 证据目录 `/home/user/rbittorrent-publicfix.mZPziT/serial-qb-nmvyy4pa`，包括 `comparison-details.json` 与独立哈希结果。父目录 `serial-qb-batch-comparison.log` 为过程记录。qBittorrent 轮早期另有一次约 4.8 秒的上一轮 rb payload 校验读取；没有同时进行两个客户端的目标下载或 release 编译。原用户后台任务保持原状，因此这仍是现场串行对照，不是完全隔离的实验室基准。

仍需单独测量：每 session 只有一个 `active_download`，小 piece 即便允许 128 请求也只有自身的少量 block 可发；跨 piece 预取、partial piece 共享及磁盘等待对 peer 读取的影响尚未改变。本次没有足够 profile 将剩余 2.7 倍差距全部归因于某一项，更不能宣称已经追平 libtorrent。

## 部署结果

Debian 本机构建、安装路径和 `/proc/<pid>/exe` 三份 SHA-256 一致：`3fde7d21e181a9ecbf4ab216ac810526a4378489aa926b93e4cf6c59d519d4b0`。`rbittorrent.service` 为 active，`/api/v1/health` 返回 `{"status":"ok"}`。

回滚备份 `/home/user/.local/opt/rbittorrent/backup-batchcheck.sqlmmf4r`，旧 SHA-256 为 `875f7506c28f0a32ed3fb4fa434329599fccb10cd3e688fe6c9d858a08e7f9dd`。部署审计文件在 Debian 构建目录 `checkpoint-batch-deployment.json`。两个临时测试实例均已退出，正式服务已恢复。此轮新优化尚未再次提交 Git。
