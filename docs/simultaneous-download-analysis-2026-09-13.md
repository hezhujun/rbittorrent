# 新 torrent 同时下载对照（2026-09-13）

后续已修复并完成串行复测，见 [PEX 修复与串行报告](pex-fix-serial-analysis-2026-09-13.md)。下文保留修复前的同期证据。

结论：同一 Debian、同一新 torrent、180 秒同步下载中，qBittorrent 的有效完成量约为 rbittorrent 的 **8.66 倍**。已找到有真实 peer 对应的直接缺陷：rbittorrent 将空 PEX 或带零端口候选的 PEX 当作整个连接的致命错误，主动丢失可下载的 seed。单 session 仅一片在途则是另一个明确的吞吐限制。本次是诊断，未修改 Rust 实现或部署二进制。

## 方法与边界

- 输入：[Ubuntu 官方 torrent](https://releases.ubuntu.com/24.04.4/ubuntu-24.04.4-live-server-amd64.iso.torrent)，内部名称 `ubuntu-24.04.4-live-server-amd64.iso`；按 torrent 内部名称记录版本，未使用网页标题推断。
- raw info SHA-1：`62a4d9e139f3315f8716bcccca0cc984a9809da1`；3,405,469,696 字节，12,991 片，每片 262,144 字节（256 KiB，最后一片例外）。无 HTTP Seed/WebSeed。
- qBittorrent 使用原实例同一个本地镜像启动临时独立实例：v5.2.1 / libtorrent 2.0.12.0。rbittorrent 使用正式部署二进制。双方都使用 Debian 宿主网络、空下载目录、空任务和发现缓存。
- qBittorrent 总连接上限设为 20；rbittorrent 保持默认出站名额 20，入站另有独立名额（后续串行实验观测总量超过 20，因此此前“双方总上限均为 20”的表述不准确）。两端不限下载/上传；DHT、PEX 开启；qBittorrent 禁用 LSD，rbittorrent 未显式开启。TCP/uTP 均可用，保留各自原生选择策略。
- 相同 34 个 Tracker URL：原始 2 个与同一公共列表筛选后的 32 个。rbittorrent 使用现有公共聚合流程；qBittorrent 将公共 endpoint 分为独立 tier 并启用跨 tier announce。因此这是相同候选集合下的实现对照，不是强行统一调度算法。
- 为防止同机互传，临时 qBittorrent 使用已成功加载的 6 条 IP filter 规则，屏蔽本地范围与本机公网 IPv4，并绑定 IPv4。peer API 每 5 秒检查本机/RB 客户端数据，未检出。rbittorrent 仍会尝试 IPv6，现场无可用 IPv6 路由；这是连接准备成本上的残余差异。
- 双方启动请求由同一线程池并行发送；计时包含冷启动后的发现和连接。每 5 秒采样，故首片时间是观察上界，不是毫秒级事件时间。qBittorrent 短暂的 `stoppedDL` API 快照也保留在原始采样中。
- 原 qBittorrent 的配置与任务不变，新 hash 没有添加到原实例。正式 rbittorrent 在实验期间停止，finally 恢复。两边争用同一出口；远端可能按公网 IP 限制第二个连接，故这不是彼此完全独立的最大吞吐测量。

## 同时段结果

完成量统一按已校验 piece 数计算，不用包含在途 block 的 qBittorrent `completed` 与 rbittorrent 累计流量直接混比。

| 指标 | qBittorrent | rbittorrent |
| --- | ---: | ---: |
| 首次采到有效 piece | 5 秒 | 20 秒 |
| 30 秒完成片数 | 734 | 5 |
| 60 秒完成片数 | 1,723 | 116 |
| 120 秒完成片数 | 3,688 | 377 |
| 180 秒完成片数 | 5,710 | 659 |
| 180 秒有效完成量 | 1,427.50 MiB | 164.75 MiB |
| 含启动的平均有效吞吐 | 7.93 MiB/s | 0.915 MiB/s |
| 60–180 秒增量有效吞吐 | 8.31 MiB/s | 1.13 MiB/s |
| 180 秒瞬时 API 速度 | 8.76 MiB/s | 1.15 MiB/s |

末次 qBittorrent 20 个连接均有客户端身份，其中 17 个 seed；rbittorrent 有 19 个活跃握手 session。两端最后一轮活跃 endpoint 无交集。qBittorrent 的连接计数在早期包含尚未确认客户端身份的条目，不应直接与 rbittorrent 活跃 session 数等同。

停止请求到进程完全退出期间还有少量分片落盘。停止后独立扫描真实 ISO，逐片 SHA-1 复核：qBittorrent **5,765 片 / 1,511,260,160 字节**；rbittorrent **672 片 / 176,160,768 字节**。这些是收尾后的磁盘证据，不拿它们替换 180 秒成绩。校验脚本最初误选 `.iso.rbittorrent` sidecar，已改为精确 ISO 路径并重跑，报告使用修正结果。

## 已定位的直接问题：PEX 导致好 peer 断线

rbittorrent 日志出现：

- 19 次 `PEX message must contain added or dropped contacts`。
- 25 次 IPv4 `PEX added contact port must be positive`，另有 1 次 IPv6 同类错误。
- 这些错误记录为 `peer session failed`，并非仅丢弃无效发现候选。

最有辨识力的 endpoint 是 **203.0.113.24:51413**：qBittorrent peer API 保留的单连接累计下载达到 **479,279,856 字节（约 457 MiB）**；rbittorrent 在 UTC 06:47:39 与 06:48:15 两次因空 PEX 断开它。此处不仅是“某个 Tracker 不同”或“也许 seed 不可用”，同一地址已经证明能提供该 torrent 数据。

本地路径：`src/peer/pex.rs::PexMessage::decode` 对空 added/dropped 返回错误；compact endpoint 解码遇到零端口也返回错误。`src/peer/session.rs` 接收 UT_PEX 时使用 `PexMessage::decode(...)?`，将该错误传播到 session 退出。

实际版本的 [libtorrent 2.0.12 ut_pex.cpp](https://github.com/arvidn/libtorrent/blob/v2.0.12/src/ut_pex.cpp) 对合法 dictionary 中没有新增/移除项的情况走空循环并正常返回；没有对应的“无联系人必须断线”条件。其 malformed bencode / 非字典仍会断开，不能把这个差异理解为应吞掉所有协议错误。零端口的最终处理还要沿 `torrent.add_peer` 继续对照，不能仅凭 PEX 文件就声称已经核实全部下游过滤。

优先修复方向：空 PEX 作为无变化处理；无效 endpoint 不入队、不入缓存，独立过滤候选而不因它杀掉供数 session。必须保持 flags 与原始 contact 位置对应，并保留报文长度、频率和队列上限。先写空 PEX 后继续下载、混合有效/零端口地址、IPv4/IPv6 flags 对齐的真实会话回归，再复跑同一对照。

## 第二个限制：256 KiB piece 用不满请求窗口

`PeerSession` 只有一个 `active_download`；`fill_download_request_window` 的队列来自该 piece 的 `pending_requests`。下一片要等当前片完成并进入后续调度。

本 torrent 每片只有 16 个 16 KiB block，因此每个 session 的实际在途最多 256 KiB，即使 `request_window` 已增长到 128 也没有更多 block 可发送。在高 RTT 路径上，片与片之间会出现请求等待；以 200 ms 为示例，仅 256 KiB 在途的带宽延迟积约为 1.25 MiB/s。这只是量级解释，本次未测得各 peer RTT，不能把它当作实测上限。

[libtorrent 2.0.12 peer_connection.cpp](https://github.com/arvidn/libtorrent/blob/v2.0.12/src/peer_connection.cpp) 的目标请求队列由下载速率、`request_queue_time` 与 block 大小计算，并受最大请求数约束。本地后续需要跨 piece 的有界预取才能充分利用窗口；只把 128 改为更大数值无法解除单片限制。此项应排在 PEX 兼容性修复之后，避免同时改变多个变量。

## 仍不能归因的部分

- `203.0.113.21:55555` 曾在 qBittorrent 达到约 5.5 MiB/s。rbittorrent 首次 TCP 建立后握手 EOF，随后有 uTP 传输成功记录，但没有贡献完整 piece。它不是“未发现”；需要分阶段记录 handshake、bitfield、choke、request、有效 block 才能归因。不能排除同 NAT 并发连接竞争。
- rbittorrent 使用了 TCP 和 uTP，不能解释为“没有 uTP”。qBittorrent 末次已识别连接是 16 个 uTP、4 个 TCP；rbittorrent transport 成功日志包括握手失败的尝试，不能与这个活跃连接比例直接比较。
- 日志另有网络超时、early EOF、uTP driver stopped、少量 frame 截断及 peer cache 保存超时。没有证据把所有错误归为同一个问题。
- 同列表不保证相同 Tracker 返回、DHT 路由与 peer 选择。该实验已经排除了“只因原 torrent 冷门”和“只因连接上限 100 对 20”，但不能精确量化 PEX、请求流水和远端选择各贡献多少倍差距。

## 证据与恢复

Debian 目录：`/home/user/rbittorrent-publicfix.mZPziT/simultaneous-dz_q4osm`。

保存 `input.torrent`、`samples.json`、`peer-samples.json`、`independent-hashes.json`、qB piece 状态、隔离配置、双方 payload 和 rb 日志。测试及分析脚本位于父目录的 `simultaneous.py`、`simultaneous-analyze.py`。前两次只在预备阶段因 API 新响应格式和 checkingResumeData 等待退出，没有启动双方基准下载，不纳入统计。

最终正式 `rbittorrent.service` 为 active，`/api/v1/health` 返回 `{"status":"ok"}`；临时 qBittorrent 已停止并移除，原实例未新增该 hash。未修改下载实现、未重新部署、未提交 Git。
