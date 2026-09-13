# Checkpoint 写入放大：第一步优化（2026-09-13）

## 测量与选择

前轮发现每完成一个 256 KiB 分片，v1/hybrid checkpoint 会读取、合并并原子重写 manifest 和 sidecar。两份 pretty JSON 合计约 9.57 MB。此次先测生产路径，再选择不改变存储 schema 和恢复规则的最小优化：去掉排版空白。

新增 `checkpoint-bench` 工具读取一份实际 `FileItem` fixture，把下载目录替换为专属临时目录，再调用真实 `RuntimeDataManager::save_file_state`。预热一次，随后 20 次保存，每次递增 uploaded 计数以避免空更新；统计整个保存调用（含读取、合并、序列化、flush/sync_data、rename）。工具不读取 payload，也不会修改原 fixture；正常结束删除自己的临时输出。

Debian release 模式、同一个 Ubuntu 状态 fixture：

| 指标 | 优化前 | 紧凑 JSON |
| --- | ---: | ---: |
| manifest 字节 | 5,110,339 | 1,173,716 |
| sidecar 字节 | 4,460,651 | 1,173,671 |
| 合计字节 | 9,570,990 | 2,347,387 |
| checkpoint 中位耗时（近似） | 175.6 ms | 89.5 ms |
| 20 次累计耗时 | 3899.4 ms | 1858.2 ms |
| 最小/最大耗时 | 163.4 / 457.2 ms | 70.4 / 127.0 ms |

体积减少约 75.5%，中位耗时减少约 49%。原串行 checkpoint 阶段约每秒 5–6 次，确实足以限制 256 KiB piece 的完成节奏；这证明该路径成本显著，但不是整个下载器的完整 CPU/I/O profile。

## 实现与正确性边界

`src/file_manager.rs` 中 v1/hybrid manifest、sidecar 的保存、精确恢复写回及移除后的 manifest 改用 `serde_json::to_vec`，不再 `to_vec_pretty`。字段、类型、JSON schema 不变，新旧程序均能解析。没有批量延迟 checkpoint，没有减少每片持久化次数，没有引入追加日志或独立状态索引。

哈希校验 → payload flush/sync_data → 内存 verified → checkpoint 的顺序、并发快照单调合并、恢复重验精确清位、owner-only 原子文件保存继续保持。pure-v2 和 peer cache 的序列化未在此步顺手修改。

先写回归测试并在旧实现上观察“体积未减少”失败，再实现。测试覆盖旧 pretty JSON 读取、新 manifest/sidecar 与原 FileItem 完全等价、重新加载，以及体积减少；已有恢复损坏清位、并发保存、原子文件和 symlink 测试继续通过。

- 文件管理定向：79 passed。
- 完整 lib：1375 passed / 3 ignored。
- service：78 passed。
- `cargo clippy --all-targets -- -D warnings`、fmt、diff 检查通过。
- Debian src/tools/Cargo 共 97 个文件 SHA-256 与当前工作树一致，原生 release / locked / offline 构建。

## 尚未完成的优化

这一步消除了大量格式空白，但**仍在每片重写完整元数据**：输出仍约为 256 KiB piece 的 9 倍，仍有全局 checkpoint 写锁。后续可以设计静态元数据与动态进度分离，或将并发保存合并为一次可靠提交；必须单独解决冷启动、旧格式兼容、失效快照、停止/移除以及崩溃时的一致性，不能简单删除 sync_data 或延后所有 checkpoint。

每 session 单 active_download 的请求流水限制仍未改变，不能用本次优化宣称已经追平 libtorrent。

基准证据在 Debian `/home/user/rbittorrent-publicfix.mZPziT/checkpoint-before.log`、`checkpoint-after.log`、`checkpoint-build.log`。运行方式：`cargo run --release --bin checkpoint-bench -- <只读状态文件> <临时目录父路径>`。

## 独立公网复测

沿用前轮串行工具、同一 Ubuntu hash、34 个 Tracker、全新目录，只有 rbittorrent 运行该 hash。qBittorrent 测试任务保持 stopped；测试结束恢复正式服务。优化版 release 的构建完成后才开始计时，下载期间未同时进行编译。

| 180 秒口径 | 前轮 PEX 修复版 | 本轮 checkpoint 优化版 |
| --- | ---: | ---: |
| 有效完成片数 | 781 | 1428 |
| 有效完成量 | 195.25 MiB | 357.00 MiB |
| 含启动平均有效速度 | 1.085 MiB/s | 1.983 MiB/s |
| 最后一次瞬时 API 速度 | 约 1.2 MiB/s | 约 2.51 MiB/s |

本轮完成量比前轮增加约 83%。这是先后公网试验，peer 组合与 swarm 会变化，不将该百分比当作可重复的净性能保证；同机 fixture 的 checkpoint 中位耗时减半是更直接的改动成本证据。此前 qBittorrent 单独运行 180 秒为 1610.75 MiB，仍明显更快，不能宣称已经追平。

结束后独立读取 ISO 并逐片计算 SHA-1，1457 个分片匹配，共 381,943,808 字节；收尾仍有分片完成，所以此数不替代 180 秒成绩。运行未观察到 PEX/checkpoint 错误。证据目录为 Debian `/home/user/rbittorrent-publicfix.mZPziT/serial-checkpoint-99g7_4ke`，保留日志、采样、状态、payload 和独立校验；父目录 `serial-summary.json` 包含各轮统一汇总。

## 部署

优化版已部署。`rbittorrent.service` active，health 为 `{"status":"ok"}`；构建、安装、`/proc/<pid>/exe` 三份 SHA-256 一致：`875f7506c28f0a32ed3fb4fa434329599fccb10cd3e688fe6c9d858a08e7f9dd`。

回滚备份 `/home/user/.local/opt/rbittorrent/backup-checkpoint.oxg90gra`，旧版本 SHA-256 `2d689dc8f059c064a7340b37ca08a6e971854fe7bf802b941c0b032de4dc2dc3`。审计文件在 Debian 构建目录 `checkpoint-deployment.json`。原 qBittorrent 任务/配置未修改，临时测试实例已退出，未提交 Git。
