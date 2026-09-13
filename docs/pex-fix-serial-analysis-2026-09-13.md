# PEX 修复与串行公网对照（2026-09-13）

后续 checkpoint 成本已测量并完成第一步优化，见 [Checkpoint 性能报告](checkpoint-performance-2026-09-13.md)。下文的 9.57 MB 为优化前证据。

## 修复范围

上一轮真实 Ubuntu swarm 中，空 PEX、零端口 PEX 导致整个 peer 退出，包含 qBittorrent 已证明可供数的 seed。本轮先修复这类严重兼容性问题，不同时重写 piece picker。

- 接收合法空 dictionary / 空联系人列表视为无变化，不进入发现队列。
- IPv4 6 字节、IPv6 18 字节布局和 flags 原始长度仍严格检查；先配对 flags，再过滤零端口、未指定、广播及多播地址。
- 实战中追加发现重复联系人也会断线，因此接收端按 endpoint 幂等去重，保留首次 flags；发送端仍严格禁止重复。
- 非首次消息的 50 条原始数量限制在过滤与去重之前执行，不能用无效或重复地址绕过容量约束。
- 畸形 bencode、错误字段类型、非法长度、数量超限等既有错误没有一概吞掉。Private scope、网络并发和磁盘缓存约束保持既有行为。

测试先复现空 PEX 和重复联系人失败，再实现。新增用例覆盖 IPv4/IPv6 flags 对齐、空结果、重复联系人不绕过数量限制，以及真实 duplex 字节流在接收空/零端口 PEX 后继续完成 Piece。当前 lib 1374 passed / 3 ignored，service 78 passed，严格 Clippy、fmt、diff 检查通过。

测试环境记录：最初无网络沙箱使监听 socket 报 Operation not permitted，随后在允许本地 socket 环境通过完整回归。一个已有 metadata/PEX fixture 在定向并行执行时出现一次 metadata unavailable；完整回归与单独复跑通过，未据此宣称不存在时序敏感性。

## 串行方法

仍使用官方 Ubuntu 24.04.4 server torrent，raw info hash `62a4d9e139f3315f8716bcccca0cc984a9809da1`，256 KiB piece。每轮全新目录和任务缓存，34 个相同 Tracker URL，180 秒采样；同一时间仅一个下载器运行该 hash。顺序为旧部署版、仅空/零端口修复的中间版、qBittorrent、包含去重的最终版。

原 qBittorrent 任务与配置不修改；临时 qBittorrent 使用原镜像（5.2.1 / libtorrent 2.0.12.0），不限速，20 个总连接上限，DHT/PEX 开启。rbittorrent 使用其原生配置，出站与入站各自有名额，实际活跃总量可超过 20。**修正上一报告“双方总连接上限相同”的不准确表述**；本轮是旧版与新版实现不变参数的对照，同时列出 qBittorrent 参考值，不是完全相同调度器参数的实验。

各轮均停止正式 rbittorrent，结束后 finally 恢复。空闲的另一测试服务不注册/启动该 hash； qBittorrent IP filter 继续阻止同机 payload 互传。其他原有 qBittorrent 任务仍保持用户原状态，因此同一出口并非完全无背景流量。串行测试消除了双方该 hash 直接竞争，但不能消除 swarm 随时间变化和远端对同 IP 历史连接的影响。

## 待继续处理的问题

| 优先级 | 问题 | 当前证据与状态 |
| --- | --- | --- |
| P1 | PEX 发现提示终止整个供数 session | 本轮修复空提示、无效 endpoint 和重复地址；运行对照见下文 |
| P1 | 每片完整 checkpoint 的写入放大 | `save_completed_file_state` 持有全局状态写锁，读取完整 manifest，再序列化并原子重写 manifest 与 sidecar；两份文件合计数 MiB，而有效 piece 只有 256 KiB。需独立测量 CPU、I/O 和等待时间，不能用移除持久化保证来掩盖问题 |
| P1 | 每 session 单 active_download | 本 torrent 每片仅 16 个 block，128 请求窗口无法填满；后续有界跨 piece 预取需独立测试 |
| P2 | 连接/握手后的分阶段诊断不足 | transport connected 不等于握手或收到有效 block；需区分 choke、请求、有效数据和退出原因 |
| P2 | 入站与出站名额含义 | rbittorrent 总活跃数可以超过默认出站 20，产品和报告需避免将其称为总连接上限 |
| P2 | 固定公共 Tracker 子集覆盖 | 之前 32/289 实验表明发现机会会变化；轮转策略仍待独立验证 |
| P2 | 其他网络及 PEX 错误 | 超时、EOF、uTP driver 停止等不统一归因；未观察到的复杂 PEX 冲突仍保留现有规则，不伪称全部兼容性已解决 |

未提交 Git；既有未提交改动全部保留。

## 180 秒串行结果

| 版本 | 完成片数 | 有效完成量 | 含启动的平均有效速度 |
| --- | ---: | ---: | ---: |
| rbittorrent 旧部署版 | 679 | 169.75 MiB | 0.943 MiB/s |
| 中间版（空/零端口修复） | 857 | 214.25 MiB | 1.190 MiB/s |
| qBittorrent 单独运行 | 6443 | 1610.75 MiB | 8.948 MiB/s |
| rbittorrent 最终版（含去重） | 781 | 195.25 MiB | 1.085 MiB/s |

最终版本轮有效完成量比旧版多约 **15%**，但中间版本轮高于最终版，说明顺序运行中的 swarm/peer 波动不可忽略；不能将 15% 当作可重复的净性能收益。qBittorrent 仍约为最终版 **8.25 倍**。此次成功标准是严重兼容性错误被消除并保持正确落盘，不是已追平吞吐。

旧版 PEX 致命错误 35 次；最终版完整实验未出现 PEX 致命错误。新版仍有网络失败，不将它们自动归为 PEX。checkpoint 文件现场合计 9,571,616 字节，相对每片 262,144 字节约 36.5 倍（仅文件大小比，未计读放大、CPU 序列化或实际 I/O 时间），需要作为下一步独立测量。

Debian 证据根目录 `/home/user/rbittorrent-publicfix.mZPziT`：旧版 `serial-old-vqnsmgu8`，中间版 `serial-new-ym2gywki`，qBittorrent `serial-qb-rw8_8j2s`，最终版 `serial-final-ugvqmj3v`。各目录保存独立采样、peer 快照、payload 与 SHA-1 校验；父目录 `serial-summary.json` 汇总。

独立磁盘重验（含 stop 请求后的收尾分片）：旧版 699 片、中间版 893 片、qBittorrent 6476 片、最终版 817 片全部按实际 payload SHA-1 匹配。此处计数不替代 180 秒采样成绩。最终版峰值 39 个存活 session，旧版 27，qBittorrent 20；更多连接并未消除吞吐差距。

源码核验：当前工作树 95 个 Rust/Cargo 文件与 Debian 构建副本 SHA-256 全部一致。构建使用 Debian 本地 Cargo release、locked、offline；未使用另一个干净 worktree。

## 正式部署

已备份并部署最终版；user systemd `rbittorrent.service` active，health 返回 `{"status":"ok"}`。构建产物、安装文件和 `/proc/<pid>/exe` 的 SHA-256 三者一致：`2d689dc8f059c064a7340b37ca08a6e971854fe7bf802b941c0b032de4dc2dc3`。

回滚备份：`/home/user/.local/opt/rbittorrent/backup-pexfix.ipw_ow2n`；旧 SHA-256 为 `f3ed9b4b7a0b4845e718de69d4a26301705e78d0b6117d1ee4bf4bd790848b49`。审计文件位于 Debian 证据根目录 `pex-deployment.json`。原 qBittorrent 配置/任务保持原状，临时测试实例均已退出；正式公共 Tracker 上限未改动。
