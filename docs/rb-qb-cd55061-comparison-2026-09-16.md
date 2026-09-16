# cd55061 Debian 下载对照（2026-09-16）

目标：`cd55061a21e3ded54a0fbd1fa803e9e21a1bac70`。本次观察既有任务，没有暂停、重启、添加 peer、修改配置或部署。另做两次各 5 秒的 TCP 建连探针，均未建立连接，没有发送 BT 握手或下载请求。

## 同时采样

北京时间 23:01:06.744 至 23:04:09.694，约 182.95 秒，19 次采样。qB 通过容器 localhost API；rb 通过生产 checkpoint 与 journal。rb API 返回需要登录，未修改认证。checkpoint 中 `status=Init` 不是实时任务状态；实际持续 DHT 查询、连接尝试及进度日志证明 runner 在工作。

| 指标 | qB | rb |
| --- | ---: | ---: |
| 完整片数 | 7 → 10 | 0 → 0 |
| downloaded | 64,412,523 → 80,564,051 bytes | checkpoint 0 → 0 |
| downloaded 增量 | 15.40 MiB，平均 86.21 KiB/s | 0 个新提交完整片 |
| 采样显示速度 | 42.1–197.0 KiB/s | 目标进度日志 0/s |
| wasted | 0 → 0 | 未取得可比实时指标 |

qB downloaded 含在途数据，与 rb checkpoint 的累计提交数据不是相同口径。完整片数增量来自客户端声明，本次没有读取双方 payload 独立哈希。片长 8 MiB，最后一片较短；缺少窗口起点的 piece bitmap，因此不把新增 3 片直接换算成 24 MiB。两客户端共享出口，已有连接和起始进度不同，这不是严格吞吐基准。

## 直接证据

- qB 的持续供数者为 `203.0.113.40:4632`，qBittorrent/4.6.5、TCP、progress=1、flags `D H`，该 peer 的累计接收从 63,366,960 增至 79,989,704 bytes。其他采样 peer 没有下载贡献。任务不限速，proxy_type=None、proxy_peer_connections=false；当前 libtorrent 为 2.0.12.0。
- rb 目标缓存有 827 个 endpoint，包含同一供数者，`last_successful_at=null`。22:52:10 有该 endpoint 的 `peer transports timed out`。观察期间 `ss` 又看到 rb PID 777 到该地址处于 SYN-SENT；两次独立 TCP connect 也各在 5 秒超时。因此主要可观测差距在新连接建立之前，不能归因于请求窗口、整片哈希或磁盘提交性能。
- 目标 DHT 每轮仍返回候选，后期常为 1 个；有候选不等于存在可供数连接。目标缓存与其他缓存去交集后有 791 个 endpoint，其可关联的两条会话汇总均为 0 accepted bytes；其中 `203.0.113.33:13154` 一次存活 180 秒后因无下载进展退出，qB 采样中它也未供数。共享 endpoint 的日志不能可靠归到此目标，不强行计入。
- 部署二进制 SHA-256 为 `8bcf95224d503a9c7c1e4a520305666c88804762f80c5a8bda359b8ae2678b3d`，仍是先前诊断版，并非本地最新 `87611f0` 的部分片正常停机持久化版本。当前进程没有 RUST_LOG，实际仅 INFO；旧文档所述 debug 状态已不适用。未部署的正常停机缓存功能也无法解释本轮供数者 TCP 建连超时。

## 可优化处与优先顺序

1. **先补任务级连接诊断。** 会话及候选事件增加 info hash、endpoint、阶段和关联 ID；按任务有界汇总等待候选、连接超时、握手失败、choked、有效 block 等计数。`record_outbound_batch_failures` 把重复失败降为 DEBUG，目前无法从 INFO 判断重试次数与等待时长。应使关键汇总在 INFO/API 可见，避免长期全局逐消息 debug。此步骤可独立测试且最有助于确定下一项修改。
2. **区分握手成功与供数成功。** `src/lifecycle.rs` 的 `spawn_outbound_connect` 在会话开始前记录 successful peer，`PeerCandidatePool::succeeded` 此时清零失败次数；后续零字节断线只按普通重连处理。建议分别记录握手、有效 block、完整校验片，避免不断握手后 reset 的 endpoint 被反复提升优先级。零数据本身不应直接封禁，需保留探索机会与有界退避。此项为代码证实的改进空间，不代表已证明它阻塞本次唯一供数者。
3. **避免新候选持续挤压到期重试。** `src/peer/candidates.rs:116` 按 `(attempted, due, sequence)` 排序，所有未试地址始终优先于到期重试。在大量无效地址进入时可能延后曾供数 peer 的重连。可在保持新地址优先、冷却、endpoint lease 和 private 隔离的前提下，增加有界公平配额。当前缺少 DEBUG 调度轨迹，不能宣称本次已经发生饥饿；SYN-SENT 证明 rb 至少仍有尝试该供数者。

候选池与 lifecycle 相关代码相对部署基线 `2e44d73` 无差异，以上结论适用于所观测部署。没有实施优化或运行无关测试。

## 尚未确定

qB 的老连接可下载、rb 新连接超时，并不能确定远端原因。可能包含监听端口临时不可达、网络过滤、连接额度或同出口竞争。[libtorrent 设置文档](https://www.libtorrent.org/reference-Settings.html#allow_multiple_connections_per_ip)确实提供同 IP 连接限制，但没有取得远端配置；尤其 SYN 超时本身不能证明由该应用层设置引起。

更直接的后续实验是经授权短暂停止 qB 的这个任务，再观察 rb 对同一 endpoint 的建连变化，并恢复 qB。它会影响当前正在下载的连接，本次没有执行。只有在建连成功后仍然不供数，才进入握手、choke/request 与传输阶段的进一步定位。
