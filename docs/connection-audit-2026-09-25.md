# Debian Tracker / peer 连接日志审计（2026-09-25）

本文保留修复前现场快照；后续实现、回归与授权探针结果见 [连接修复记录](connection-repair-2026-09-25.md)。

## 范围与证据

只读采集 journal 当前保留的全部 rbittorrent.service 日志，未重启服务、启动/停止任务、修改配置或部署协议修复。日志窗口为 UTC 2026-09-23 22:48:21 至 2026-09-25 06:26:31（北京时间 9 月 24 日 06:48 至 25 日 14:26），共 1,776,684 条带时间戳记录，约 31 小时 38 分钟。早于窗口的日志已不可见，不能视为从任务创建开始的完整历史。

线上 PID 27594，从北京时间 9 月 23 日 23:05 持续运行；二进制 SHA-256 `9c3a8bac827cf03d11815824aaa78ffb6b057b5dd562488ebaf7d85d3cb4a716`，与已部署 1567e31 记录一致。当前连接相关代码与该版本的差异仅后续上传功能，所分析 Reject/Tracker 路径未变。读取时 FD 21，soft limit 1024；窗口未找到 Too many open files、panic 或 piece hash mismatch，不能据此排除未记录的历史瞬时资源压力。

原始日志及分析脚本只在 `/tmp/rb-connection-audit-20260925/`，目录权限 0700，未进入 Git：service.log.gz、connections.log、target.log、summary.json、target-sessions.json、analyze.py、details.py、reject-probe.rs 与 reject-probe.log。原始日志可能包含公网端点/任务身份，应按诊断材料保管。

## 已结束下载会话汇总

| task_id 前缀 | 会话汇总数 | 零有效供数会话 | accepted MiB | committed MiB |
|---|---:|---:|---:|---:|
| 6394a8c | 9,266 | 9,152 | 1,121.89 | 1,112 |
| cd55061 | 509 | 182 | 360.84 | 48 |
| 213bb2d | 240 | 240 | 0 | 0 |

统计仅来自有 task_id 的 peer session summary，不包含尚未结束会话；不等于整个任务历史流量/当前进度。accepted 是会话接受的新 block，跨会话重复下载可重复计入；committed 是该会话提交的完整片，可能包含之前会话缓存，不应直接当作传输效率基准。

## 发现一：Reject Request 丢弃部分片，确定的实现缺陷

`src/peer/session.rs` 接收 RejectRequest 后，调用 remove_download_plan 删除对应计划，并通过 mark_piece_unusable 清除本会话中的该片可用性。该路径没有把已收到的 block 转入 PartialPieceCache；会话最终 cache_and_release 仅能缓存仍存在的 active/prefetched 计划。因而这些数据仍计入 accepted，但无法继续组片。

本地 tokio duplex 诊断：一个 32 KiB piece，发送两个 16 KiB Request，收齐第一个 block，然后 Choke + 拒绝第二个 Request。断言证实 accepted=16384，而 active/prefetched/completed 均无该片，peer 的该片被标不可用。测试 `diagnostic_reject_discards_received_partial_block`：1 passed，验证的是当前缺陷行为，不是修复。临时测试已从源码移除，复现代码与输出保留在诊断目录；首次使用 --exact 未含模块路径匹配到零项，已修正后实际执行一项。编译有 macOS linker unwind 大小告警，未阻止测试。

[BEP 6](https://www.bittorrent.org/beps/bep_0006.html) 中 Reject 是拒绝一条 block 请求，可由 Choke/资源限制引发，不代表永久失去该 piece。修复应保留已接收 block，正确结算每条在途请求，允许后续恢复，不把临时拒绝直接等同无库存。

cd55061 的日志与该缺陷一致，但没有逐 Reject 日志，不能统计线上 Reject 次数或把全部重传归于此缺陷：

- 23,373 条 received piece block，只有 5,431 个不同的 `(piece, begin, length)`，17,942 条重复范围；这说明大量重复接收，不证明重复 payload 字节内容完全相同。
- session 204 收到 1,884,160 字节却提交 0，片计划依次从 0→1→2→3→4→5→6→7→9→11；session 209 也反复换片而未提交。每片 8 MiB，不会触发两片总计不超过 4 MiB 的预取。
- 普通断线缓存本身有 32 MiB 上限，8 MiB 的片最多容纳四个缓存计划；多片切换还可能造成淘汰。日志未记录缓存淘汰，不能量化其贡献。

## 发现二：uTP FIN 异常集中于主要供数者，根因未定

cd55061 有 160 次会话级 FIN 窗口错误，全部为 `203.0.113.44:60212`；不要把低层 driver 和高层 session 重复日志加总。该端点同时贡献 337.23 MiB accepted 与 32 MiB committed，不能简单视为无效 peer。

160 次 FIN 的 fin_ack 全为 1；fin_seq 相对 receive_ack 的模 65536 距离，77 次在 Ahead 半区、83 次在 Behind 半区，均触发既有 1024 包窗口拒绝。83 个相关结束会话已收到有效 payload。日志说明 FIN 与当前接收状态严重不匹配，但不能区别远端实现、迟到旧包/ID 复用或本地状态推进问题；没有原始报文，不能证明 ACK 根因，也不应直接放宽窗口。后续宜对单 endpoint 做有界报文头取证，关联 SYN/STATE/DATA/FIN、connection_id 和 seq/ack，不需要记录 payload。

另有 125 次 stalled、70 次 DATA 重试/进展超时、16 次 RESET、3 次读超时、2 次 Piece 半帧结束。Choke/Unchoke 频繁，多个独立因素限制供数。

## 发现三：Tracker 候选质量差，服务未接入健康退避

全窗口 761,954 次 candidate request failed + 4,012 次 rejected announce，共 765,966 次失败日志，涉及 239 个 hostname（非唯一 URL 数）。主要 request 错误：

| 错误 | 次数 |
|---|---:|
| 3 秒请求超时 | 495,813 |
| HTTP 502 | 83,451 |
| 两类 DNS 解析失败合计 | 56,537 |
| error sending request | 28,680 |
| HTTP 403 | 18,530 |
| bencode 尾随数据 | 16,975 |
| peers 字段类型错误 | 16,114 |
| 字典 key 未排序 | 14,422 |
| UDP announce 响应不足 20 字节 | 6,889 |
| peers6 类型错误 | 5,692 |

同时出现 156,686 次 IPv4 compact peer list 和 24,859 次 IPv6 list 日志，因此不是所有 Tracker 都不可用。list 日志没有完整 task_id/Tracker 上下文，IPv4/IPv6 还可能来自同一次响应，不能计算精确成功率或把这些错误全部归给 cd55061。HTTP 502 也不能仅凭状态码断言由代理还是上游造成。

确定的接入缺口：task_manager 的服务创建路径使用 TrackerManager::new，未 attach_successful_tracker_registry；实际 attach 调用只有 CLI。tracker_is_retryable 在无 registry 时直接 true，record_failed_tracker 直接返回，因此服务模式连运行时健康退避也不生效。原有周期、单请求预算和遍历机制仍存在，不代表无界并发。建议将内存健康退避与可选持久化 registry 解耦，并对拒绝、永久 DNS/格式失败采用明确策略，避免持续无效访问和日志挤占。不能直接放宽所有 bencode 校验来消除告警。

## 其他 peer 与诊断缺口

- 6394a8c 有 8,654 次 TCP Connection reset，会话寿命中位数 113 ms；很多候选连接后立即关闭。已结束会话涉及 1,785 个 endpoint，只有 114 个会话收到有效 block。不能将握手成功当作可用供应者。
- 213bb2d 的 240 个结束会话仅涉及两个 endpoint，全部零供数，其中 163 次 RESET、3 次 DATA 进展超时；当前不能认定这个任务已恢复。
- 全局 76,183 次持久化候选派发与 76,183 次结果写入，65,019 次无供数结果退避 600 秒；peer 失败退避确实在执行，不能与 Tracker 退避缺失混淆。
- 全局 transport connected：TCP 13,684、uTP 970；连接成功仍不等于有效下载。
- cd55061 的 DHT 反复返回三个主要 endpoint；窗口中这三个端点的已结束会话均无有效供数。DHT 发现数量不等于可下载 peer 数。
- 49 次成功 peer cache 保存超过一秒，48 次 DHT IPv4 cache 保存失败。后者没有底层错误日志，无法判断磁盘、原子替换或并发争用。属于次级问题，不能直接认定是下载停滞根因。
- Tracker、候选派发、握手前失败缺少 task_id，uTP driver 缺少完整 session 上下文，阻碍全链路归因；需要补关联字段及有限的 Reject/cache 处置日志。

## 结论与后续顺序

不是“等待其他 torrent 完成才轮到下载”的证据。当前每任务 peer 配额与任务调度独立，且目标已持续建连供数。此前六小时窗口没有整片提交的结论只适用于短窗口；完整保留窗口明确有六片、48 MiB 新提交：uTP 四片，另一个 TCP peer 两片。

优先处理：1. Reject 保留部分片与库存语义，并补真实会话回归；2. 服务 Tracker 健康退避及上下文；3. 针对主要供应者取证 FIN，不先放宽校验；4. 分别追查缓存失败。此次完成日志审计与本地诊断复现，尚未修复/部署，不改变运行任务。
