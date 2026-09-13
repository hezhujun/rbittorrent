rbittorrent 与 libtorrent 公网下载差异分析

调查时间：2026-09-13 02:12（Asia/Shanghai）。本报告基于指定工作树的未提交代码、Debian 只读检查，以及 libtorrent 官方 RC_2_0 源码。上游分支是调查时参考实现，不代表已确认 Debian 内嵌 libtorrent 的精确版本。

**API 实时补充：已确认原实例 libtorrent 为 2.0.12.0、peer proxy 关闭；目标任务 stoppedUP；双方 289 条 Tracker 相同，但 rbittorrent 公共层只注入 32 条。详见末尾 API 下钻分析。**

**实施更新（用户授权“修复所有问题”后）**

下文第 1–6 节保留调查时的代码快照，描述的缺陷不再代表最终工作树。现已修复候选永久去重、成功后断线无法重连、失败/缓存状态无界、无数据时发现受阻、纯 v2 串行出站和 PEX 回流缺失、`reqq`/请求窗口以及过短 uTP 回退。private v2 增加 generation 隔离，补充请求移出可取消的读取 select，避免发送取消竞态。

退避固定为 30/60/120/240/480/600 秒；候选及相关历史/peer cache 均最多 4096 项，peer cache 读取最多 8 MiB。成功 session 的 lease 退出后释放，普通 endpoint 30 秒后可重连。Request 从 16 起步，按有效 block 增长至最多 128 并服从 `reqq`；这是一种保守窗口，不冒充 libtorrent 基于速率/RTT 的算法。uTP 先发 500 毫秒，然后与 TCP 同时等待；uTP 最多 3 秒且整体受连接预算约束。

最终测试、Debian 实战、部署证据见本报告末尾验收段。未新增 SOCKS/HTTP peer proxy、holepunch 或跨 session 的部分 piece 共享；现场没有证据证明代理是主因，这些属于额外能力，仍需各自的协议设计与验证。

**调查时结论**

最值得优先修复的是 peer 候选生命周期：连接失败、连接成功后断线、无数据连接退出，都需要回到可控的调度状态。其次是 block 请求窗口、超时重调度和纯 v2 的独立发现路径。当前证据不支持把 qBittorrent 的优势主要归因于代理，也不支持优先优化 SHA 哈希速度。

**证据与实施边界**

- 指定目录为 `/home/user/rbittorrent`，当前分支 `codex/dht-discovery`，HEAD 为 `935ba62`。调查开始时已有 17 个未提交文件；另有 `760c` detached worktree，未使用它。
- 检查期间，本任务尚未写代码，`src/lifecycle.rs` 已继续增加重试测试和实现；`src/peer/session.rs` 也出现 180 秒无下载进展退出逻辑。因此这是正在变化的工作树，报告描述的是观察快照，不能当成最终验收。
- 本任务只增加本报告，没有修改协议代码、运行完整回归、停止服务或部署，也没有 Git 提交。用户提供的 1361 个 lib 测试通过和 6 MiB loopback 下载结果属于前次验证，本次没有重复验证。
- Debian 本次检查结果：`rbittorrent.service` active；`/api/v1/health` HTTP 200，`status=ok`。

**1. peer 退避重试：已经有雏形，但尚未闭环（高置信度）**

本地入口：[connect_peer_batches](../src/lifecycle.rs)。当前未提交实现增加了最多 4096 项的 `PeerRetryQueue`，公开非 manual endpoint 在连接/握手任务返回错误后，按 30、60、120、240、480、600 秒退避，之后 600 秒封顶；待连接队列及输入通道为空时才领取到期项，优先处理已有新候选。

libtorrent 的 `peer_list` 按失败次数、局域网属性、上次连接时间和来源等选择候选，并依据上次连接时间和失败计数控制重连；接近 peerlist 容量时淘汰适合移除的记录。它还有限制失败次数的资格判定，不是无条件永久重试。[官方 peer_list.cpp](https://github.com/arvidn/libtorrent/blob/RC_2_0/src/peer_list.cpp)

当前补丁还需解决：

- `attempted` 仍保留成功 endpoint；`retries.succeeded()` 只清除失败历史。连接交付给 session 后，其后续退出没有返回这个调度器的 endpoint 生命周期通知。因此普通成功 peer 断线后仍可能永久无法再次尝试。
- `failures` 和 `failure_indices` 对不同 endpoint 持续积累；`attempted` 中的成功、非法及 private endpoint 也没有总容量约束。失败队列有限，不等于整个调度器的状态有限。
- peer cache 的 `normalize_cached_peers` 只去重；load/merge/save 全量物化列表，尚未看到容量截断或流式有界读取。这与采集目录是否不限量是两个问题，不能限制采集 hash 入库来补救 peer 缓存。
- private scope 存在时当前不进入自动失败重试。这避免了定时器直接复活旧 scope peer，但同一有效 scope 内的临时失败也失去重试机会。后续需携带 generation，在排队、连接和交付三处校验。
- “新 endpoint 优先”当前更接近“新批次优先”。大量只含旧地址的发现批次也可能推迟到期重试，需要公平性测试。

建议先把 endpoint 状态明确为 queued / connecting / connected / backoff，并让 session 的退出释放 endpoint 占用。失败历史可以有界淘汰，正在连接和已连接的去重状态应由活跃资源持有，不能因历史淘汰而丢失。选择 10 分钟或 15 分钟封顶都可以，关键是测试可观察、上限明确、失败不会变成永久禁用。

**2. 有连接却不下载：补充发现与释放连接位必须配合（高置信度）**

`request_tracker_peers_if_below_target_with_mode` 在 `active_sessions >= target_sessions` 时直接返回，没有有效 block 或下载进展输入。旧 snub 状态主要影响上传 slot，不能自动解决下载连接位被占满的问题。

正在变化的 `PeerSession` 已增加：未完成且连续 180 秒无新增有效 block 时释放 claim 并退出，v1/hybrid 与 v2 session 都有接入。这比只依赖 keepalive/message timeout 更接近真实下载活性，但应补测：

- keepalive、Have、重复 Piece 不刷新进展；合法首次 block 才刷新。
- 完成做种不受影响；稀缺但暂时 choke 的 peer 不应被所有连接同步淘汰。
- 退出后释放 session slot，并触发新候选尝试或发现。
- 被退出 endpoint 仍能按退避恢复，不能再次落入永久 `attempted`。

libtorrent 会在接近连接上限且存在替代候选时周期性换出部分连接，按传输贡献、choke 等条件比较；其 request 超时还会调整 block 请求状态。固定 180 秒退出是一个可独立交付的小步骤，尚不等价于完整 peer turnover。[session_impl.cpp](https://github.com/arvidn/libtorrent/blob/RC_2_0/src/session_impl.cpp)、[torrent.cpp](https://github.com/arvidn/libtorrent/blob/RC_2_0/src/torrent.cpp)

**3. 请求窗口与 piece 调度：会影响已连上之后的吞吐和卡顿（高置信度，性能幅度待测）**

`PeerSession::start_piece_download` 一次写出当前 piece 全部未完成 Request；每个 session 只有一个 `active_download`。2 MiB piece 对应最多 128 个 16 KiB 请求，8 MiB 对应 512 个。窗口由 piece 大小决定，未随吞吐和 RTT 调整；本地 `ExtendedHandshake` 未解析 `reqq`。

libtorrent 根据下载速率和目标排队时间调整 block 窗口，并接收远端 `reqq` 作为请求上限；snubbed peer 的目标窗口会缩小，超时请求可释放给 picker。`reqq` 表示对方支持的在途请求数量，忽略它不意味着所有连接都会失败，但大 piece 更容易超过某些 peer 的接收队列。[peer_connection.cpp](https://github.com/arvidn/libtorrent/blob/RC_2_0/src/peer_connection.cpp)、[bt_peer_connection.cpp](https://github.com/arvidn/libtorrent/blob/RC_2_0/src/bt_peer_connection.cpp)、[扩展协议字段](https://www.libtorrent.org/extension_protocol.html)

本地 rarest-first/endgame 已存在，问题不是缺少这些算法名称，而是领取粒度仍是整个 piece：某 peer 卡住最后一个 block 时，其他 peer 通常不能直接接手这个缺失 block；endgame 的额外 claim 也是另一份 piece 下载。跨 session 没有共享该 piece 的部分 assembler，失败时可能丢失尚未完成 piece 的内存进展。

建议顺序：先实现保守有界 block 窗口和 `reqq`，通过接收 block 滚动补请求；再设计 block 超时重调度；最后考虑跨 piece 管线和共享部分 piece。不要一次重写 picker，也不要为加速跳过哈希验证或降低既有落盘保证。

**4. 纯 v2 尚有独立连接/发现缺口（高置信度）**

`run_prepared_v2_torrent_with_shared_state` 所在的 `src/torrent_runner.rs` 有独立 feed loop：

- `seen_peers` 在发现阶段插入，补充批次再次用它永久去重。
- feed loop 对出站候选逐个等待连接结果；已经建立的 session 可并发下载，不代表候选连接尝试也并发。
- 候选耗尽但活跃 session 大于零时，等待活跃数变化或入站连接，不走后部 Tracker/DHT refill。

所以 `lifecycle.rs` 的退避补丁不能宣称覆盖 pure-v2。应单独补真实双 peer 连接测试：首个地址超时，第二个立即可连；另测一个保持握手但不给数据的 session 不阻断发现。该问题是一般能力差距，尚不能据此断言用户当前任务是 pure-v2。

**5. qBittorrent 代理与网络现场（事实明确，归因仍有限）**

本次只读检查 `/config/qBittorrent/qBittorrent.conf`，所有非白名单代理值均在远端隐藏。观察如下：

| 项目 | 本次结果 | 能说明什么 |
| --- | --- | --- |
| qBittorrent 日志版本 | v5.2.1 | 未获得内嵌 libtorrent 精确版本 |
| `Proxy\Profiles\BitTorrent` | true | 用途开关，单独不能证明启用代理 |
| `Proxy\HostnameLookupEnabled` | false | 不代表 peer 连接经过代理 |
| Proxy Type / IP / Port | 配置文件中未找到 | 不能给出实际启用代理的 host/port |
| 容器网络 | `qbittorrent_default` bridge | 经容器网络栈和 NAT |
| 监听映射 | 6881 TCP/UDP、8080 TCP | 与 rbittorrent 6882 不同 |
| 全局连接设置 | `Session\MaxConnections=5000` | 是上限，不能当成当前连接数或单任务上限 |
| TCP 快照 | 10 条 ESTABLISHED，多条远端为公网 IP:peer-port | 存在直连公网 endpoint 的 socket |
| qBittorrent API | 本机访问 403；容器内访问也未取得结果 | 未读到运行时代理配置与任务 peer 列表 |
| Debian IPv6 | 当前存在默认路由 | 历史 No route 错误不能简化为当前完全没有 IPv6 |

qBittorrent 官方当前源码中，未设置代理类型时默认 `None`。结合配置缺失和多个直连 socket，**应用层代理是主要差异的说法缺少支持**。但这不是运行时代理状态的最终证明：未排除宿主机透明代理/VPN、策略路由，也未证明这批 socket 属于指定 torrent，更不能证明现在全部正在下载 payload。[ProxyConfigurationManager](https://github.com/qbittorrent/qBittorrent/blob/master/src/base/net/proxyconfigurationmanager.cpp)

因此暂不应把新增 SOCKS/HTTP peer proxy 作为第一修复项。应优先做同一时段、同一任务、同一组 endpoint 的 TCP/uTP 对照。qBittorrent 已经完成下载与 rbittorrent 新启动，也会有不同的历史 peer 集、连接存活时间和 swarm 状态。

**6. 传输可达性与现有实战的解释边界**

rbittorrent 默认 uTP 探测预算为 500 ms，然后 TCP 回退。libtorrent 有可配置 uTP SYN 超时和重发机制；高 RTT 或首包丢失时，较短探测可能错过 uTP-only peer。它是需要注入延迟/丢包测试的假设，不能直接把所有公网 TCP 超时归于这个参数。[libtorrent settings](https://www.libtorrent.org/reference-Settings.html)

源码未找到 `ut_holepunch`；上游支持相关信令。它可能影响部分 NAT 场景，但依赖对方及中介支持，不是通用的连接成功保证。IPv6 应分别验证实际远端路由、TCP、uTP socket 地址族；STUN 的 IPv4 结果不能证明 IPv6 可达或公网入站端口已映射。

`203.0.113.42:6882` 是用户前次确认的自身 endpoint，而同 IP 的 `:6881` 是另一个客户端，必须按 endpoint/peer ID 识别自身。前次从 `127.0.0.1:6881` 连续完成 3 个验证 piece，证明了该本地路径的互操作修复有效；它没有测到公网 NAT、丢包和远端 choke，不能等价为公网下载能力已追平。

**建议的交付与验收顺序**

1. 完成 v1/hybrid 有界退避及 session 退出反馈：测试新 endpoint 优先、30 秒前不重试、到期无需新发现即可重试、成功清零、无双连接、超过容量不增长、private generation 切换无旧 peer 复活。
2. 完成无数据连接释放：真实 peer 持续 keepalive 超过期限，确认有效 block 不增长、连接位释放、替代 peer 完成多个哈希验证 piece。测试成功后的断线重连，防止与永久去重形成新死路。
3. 独立修复 pure-v2 feed loop 的重试、连接并发和发现门槛。
4. 独立实现 `reqq` 和有界请求窗口；用延迟、丢 block、Reject/Cancel 竞态及大 piece fixture 验证。
5. Debian 隔离目录实战分为 loopback 互操作与真正公网两组，记录发现数、实际尝试数、握手成功数、首个有效 block 时间、verified pieces、断线原因和退避时间。仅 connecting/working 状态改善不能作为下载成功指标。
6. 对最终固定 diff 运行定向 lifecycle/peer 测试、完整 lib、service 与严格 Clippy，再构建 Debian release、备份、部署、核对校验和及 health。测试和部署必须由同一个明确负责的任务完成，避免同时覆盖二进制。

以上优先级由具体控制流与只读现场支持；吞吐改善幅度、代理最终运行状态和公网成功率仍需对照实战，报告不把它们表述为已完成验证。


**最终验收与部署（2026-09-13 12:38，Asia/Shanghai）**

| 项目 | 结果 |
| --- | --- |
| 工作树 | `/home/user/rbittorrent`，`codex/dht-discovery`，保留原有未提交修改，未提交 Git |
| 完整 lib | 1371 passed，3 ignored |
| service | 78 passed |
| 全部默认 Cargo 测试与集成测试 | 合计 1533 passed，0 failed，8 ignored |
| 格式与静态检查 | `cargo fmt --all -- --check`、`git diff --check`、`cargo clippy --all-targets -- -D warnings` 通过 |
| Debian 构建 | 本机 `cargo build --release --locked --offline --bin rbittorrent-service --bin rbittorrent` 成功；126 个 Rust/Cargo 文件 SHA-256 与当前工作树一致 |
| 真实退避 | 观察到 30/60/120/240 秒冷却；实际派发允许约 1 秒轮询开销，重复 Tracker 返回没有绕过冷却 |
| 新候选与 private | 暂停时间测试覆盖首次 endpoint 优先、成功清零、活跃 lease 去重、容量和 scope 撤销；v2 真正并发握手与 private generation 退出 fixture 通过 |
| 连续下载 | 临时同版本 qBittorrent 单个存活连接，90 秒完成 1663 个 2 MiB 分片，即 3,487,563,776 字节（约 3.25 GiB） |
| 独立落盘校验 | 从实际 payload 重新读取分片 0–9，逐片 SHA-1 全部匹配原始 metainfo |
| 状态收尾 | 两轮采样均无超过 20 秒的 connecting；采样中无遗留 updating；无 Fast 未请求响应或磁盘写满错误 |
| 正式部署 | `rbittorrent.service` active，health HTTP 200 / `{"status":"ok"}`；构建、安装与 `/proc/<pid>/exe` 三份 SHA-256 一致 |

实战还发现了一个重要现场变化：原 qBittorrent 的指定任务当前是 `paused=1`、`auto_managed=0`，虽然全部 5337 个分片都在，但并未处于可供本次对照下载的做种状态。首次本机 uTP 可以连接传输，随后握手立即 EOF；不能把这个结果归因于 Request 窗口，因为此时尚未进入请求阶段。

为避免改变原任务，第二轮使用相同本地镜像启动临时 qBittorrent，复制该任务的 metadata/resume 到独立配置目录，只读挂载原数据；原实例和原配置未改动。验证后临时容器已退出，原任务仍为 paused=1，正式 rbittorrent 已恢复。1663 个分片的结果来自这个**同机隔离对照**，不代表公网吞吐；传输族未独立记录，不将其冒报为仅 uTP 的结果。大体积临时 payload 已在独立校验后清理，日志、恢复记录和验收摘要保留。

公网方面：原 Tracker 集合的 100 秒试验得到候选，但没有完成握手或有效分片，所有 5 次采样的 stale connecting 为零。额外取得 qBittorrent 现有出站 TCP socket 的 9 个公网地址，宿主机可直连其中 7 个；这些是 socket 快照，可能包含 Tracker 或其他 torrent 的连接，不能视为本任务 peer 清单。将可达地址加入后续隔离任务后，观察到 early EOF/连接重置，未证明它们属于本任务。**本轮已修复确定的代码缺陷，没有证据宣称该公网 swarm 已恢复下载或性能追平 libtorrent。** 原配置缺少代理 Type/host/port，加上多个宿主机可直连 endpoint，仍不支持“缺少 SOCKS/HTTP peer proxy 是主因”的结论。

部署证据：

- Debian 源码与验收目录：`/home/user/rbittorrent-publicfix.mZPziT`，包含 `source-sha256.json`、`build.log`、`trial.log`、`seed-trial.log`、`validation-summary.json`、`deployment.json`。
- 首轮隔离目录：`/tmp/rbittorrent-publicfix-trial-2trxrbk2`；连续分片对照：`/tmp/rbittorrent-publicfix-trial-gg10vu0o`。
- 新回滚备份：`/home/user/.local/opt/rbittorrent/backup-publicfix.rhypv7du`；原有 backup-peerfix / backup-retry 仍保留。
- 部署 SHA-256：`f3ed9b4b7a0b4845e718de69d4a26301705e78d0b6117d1ee4bf4bd790848b49`。
- 被替换二进制 SHA-256：`d3e8a69c8181c26262a84157598c4048ecf346916c4362b036ea335218a70255`。

与 libtorrent 仍有的能力差异包括按速率/RTT 调节窗口、跨 session 共享部分 piece 和 block 级再调度、`ut_holepunch`、显式 peer proxy。本轮通过有界窗口、无进展释放与重新领取恢复下载活性，没有重写 picker 或伪称这些额外能力已经实现。


**原 qBittorrent API 下钻分析**

查询时间：2026-09-13T14:25:38+08:00。用户设置局域网免验证后，通过原实例 `192.0.2.214:8080` 的只读 API 获取；没有启动、停止或修改任何 qBittorrent 任务。本节更新此前“未取得运行时配置”的调查限制。

| 项目 | API 结果 | 对诊断的意义 |
| --- | --- | --- |
| 版本 | qBittorrent v5.2.1，WebAPI 2.15.1，libtorrent 2.0.12.0 | 后续源码对照可固定到实际 libtorrent 版本 |
| torrent 类型 | 公开 v1；v2 hash 为空 | 纯 v2 修复是其他任务的能力改进，不能作为本任务停滞的解释 |
| 当前状态 | `stoppedUP`，进度 100%，5337/5337 片；3 个文件均完成 | 已完成且停止；当前不构成活动下载或做种对照 |
| 当前传输 | 0 个连接、peer API 空列表、下载/上传均 0 | 现在不能从该任务 API 取得可验证的公网 peer 样本 |
| 任务大小 | 11,192,258,609 字节，约 10.42 GiB | 与隔离试验的原始 info hash、5337 片一致 |
| 历史下载 | 00:30:28 添加，01:11:16 完成，间隔 40 分 48 秒；API 平均 4,574,494 B/s（4.36 MiB/s） | 确实有历史完成和速度记录，但这不是当前同时间段对照，也不能单凭统计确定数据来源 |
| 代理 | `proxy_type=None`、host 为空、`proxy_peer_connections=false` | 当前没有启用 qBittorrent 的应用层 peer proxy；`proxy_bittorrent=true` 只是用途开关。返回的 port=8080 没有对应启用的代理主机 |
| 网络发现 | DHT/PEX/LSD 开启，DHT 节点 363；连接状态 connected | 全局 DHT 存活不表示目标 swarm 已发现可下载 peer |
| Tracker | 289 条真实 Tracker；当前均为 status=1，另有 DHT/PEX/LSD 三个虚拟条目 | status=1 表示未联系状态，不能在已停止任务上据此判定 289 条全部不可用或历史上均未成功 |
| swarm 计数 | `seeds_total=52`、`peers_total=20`，当前实际连接均为 0 | 这些汇总值不能替代实时可达 endpoint，尤其任务已经停止 |

Tracker 状态和未知值语义按 [qBittorrent 官方 WebAPI 文档](https://github.com/qbittorrent/qBittorrent/wiki/WebUI-API-%28qBittorrent-5.0%29#get-torrent-trackers) 解释；`-1` 表示未知，不作为零处理。

两端配置和本地代码的直接对照：

| 维度 | qBittorrent 实际设置 | rbittorrent 当前行为 |
| --- | --- | --- |
| 保存的公共 Tracker 集合 | 289 条 | 289 条，规范化比较交集也是 289，无额外或缺失条目 |
| Tracker 调度范围 | `announce_to_all_tiers=true`，`announce_to_all_trackers=false` | `max_working_trackers=32`；`prepend_public_tracker_tier` 使用 `.take(max_working_trackers)`，只注入 32 条额外公共 endpoint，原始 tiers 另行保留 |
| 单 torrent 连接上限 | 100；全局 5000 | 生产默认 20 个 session |
| 请求队列设置 | `request_queue_size=500` | 初始窗口 16，最大 128，且服从远端 `reqq` |
| 新连接速率 | `connection_speed=30` | 有界并发连接任务与 endpoint 冷却，不等价于同一个每秒速率参数 |
| 连接轮换 | `peer_turnover=4`、cutoff=90、interval=300 | 通过 60 秒 snub / 180 秒无有效 block 退出，并补充候选 |
| 全局限速 | 下载不限，上传 102400 B/s；LAN 和 uTP 也受限 | 不能用此前未限速的临时 qBittorrent 实例吞吐直接比较原实例公网吞吐 |

由此可以收敛诊断顺序：

1. **当前应用层 proxy 缺失不是可支持的主因。** API 已给出 None 和 peer_connections=false；不再停留于配置文件缺少字段的推测。宿主机透明代理/路由仍是另一个问题，不能由此 API 排除。
2. **优先验证 Tracker 运行覆盖范围。** 相同列表并不代表相同实际查询集合。rbittorrent 只注入 32 条公共 Tracker，随后对固定 tiers 补充；没有连接就收不到 TEX/PEX 来扩展。qBittorrent 允许跨所有 tiers announce，可能接触额外可用候选。这是有代码证据的候选原因，还不是已证明的公网失败主因。
3. **连接数和请求窗口主要影响接通后的机会和吞吐。** 100 对 20、队列 500 对窗口 128 可以影响下载，但不能单独解释零握手或立即 EOF；先增加这些值不能替代可用 peer 发现。
4. **需要同时间段、同 hash 的运行态对照才能继续归因。** 目标目前停止，现有 52/20 汇总不是可用 peer 清单。下一步应记录 qBittorrent 实际成功的 Tracker 与 peer，再让 rbittorrent 对同一批 endpoint 尝试，分开统计传输成功、握手、unchoke、首个有效 block 与 verified piece。当前只读查询没有擅自恢复目标任务。

附带核实：实例有 152 个任务，其中 135 个 stoppedUP；其余包括 stalledDL、stalledUP、metadata 下载等。查询时其他任务共有 2 个已连 seed 和 40 个已连 leecher，合计下载仅 73 B/s。之前抓到的 qBittorrent 全局 socket 不能归到目标 torrent，更不能证明目标当时正在高速下载。


**同 hash 运行态对照：公网分片验证成功（2026-09-13 14:38 +08:00）**

通过局域网 API 将原 qBittorrent 目标任务临时启动 90 秒，结束后恢复 `stoppedUP`。每 15 秒读取该 hash 的 Tracker 和 peer API。累计观察到 143 个 working Tracker origin；endpoint 去重后保存 109 条最近观测。该列表包含未完成握手的连接尝试，不能称为 109 个成功 peer。保留的最近观测中，唯一带客户端身份且有上传记录的是 `198.51.100.101:6882`、`RB 0.0.0.1`，即同机正式 rbittorrent；本轮约 100 KiB/s 上传因此不能充当公网成功证据。采样不是逐事件历史，不能排除采样间短暂出现后消失的其他连接；qBittorrent 本身处于做种态，也不是同时进行的下载吞吐基准。

随后停止原 qBittorrent 目标，使用原始 torrent、已部署 release 和两个全新隔离目录进行对照。两轮均额外补入相同的 106 个公网候选；仅在实验注入列表中排除非公网与本机公网地址，生产 endpoint 过滤逻辑没有改变。正式 rbittorrent 在每轮前优雅停止、finally 恢复；原 qBittorrent 保持停止，避免同机 payload 污染结果。

| 实验 | 公共 Tracker 注入上限 | 结果 |
| --- | --- | --- |
| 原设置 | 32 | 90 秒，0 个存活 session、0 个有效分片；末次 5 working、2 empty；所有采样 stale connecting=0 |
| 扩大覆盖 | 289 | 第 15 秒采样达到 3 个存活 session；第 25 秒采样已有 6 个 verified piece、12,582,912 字节；末次 68 working、5 empty；所有采样 stale connecting=0 |

第二轮日志明确记录公网 `203.0.113.25:51413` 通过 **TCP** 接入；该 session 收到 843 条消息并完成 6 个 piece，另外两个 session 完成数均为零。停止后重新读取实际 payload，piece **2、3、4、5、6、7** 的 SHA-1 均与原 metainfo 一致，每片 2 MiB。这是原 torrent 的真实公网连续分片证据，更新此前“尚未取得公网有效分片”的限制；它不是 qBittorrent 同机喂数，也不证明已经追平 libtorrent 的吞吐。

成功 endpoint 不在 qBittorrent 本轮保存的 109 条候选中。扩大覆盖后新增 session 和有效数据，支持固定 32 条公共候选会缩小发现机会的判断。不过这两轮是先后运行，且均保留正常发现入口，日志未建立 Tracker 响应到该 endpoint 的完整来源链；不能声称已精确锁定某一 Tracker，或以单次 A/B 证明唯一根因。289 条已配置也不等于预算内全部已查询：第二轮结束仍有 73 条 not_contacted，19 秒预算与固定排序仍值得后续检查。

正式 `max_working_trackers` 仍为 32；本次没有修改生产配置、Rust 代码或二进制，因此没有重跑编译测试或重新部署。长期修复应在独立步骤中测试固定窗口之外候选的覆盖策略，并维持网络并发、时间预算、内存上限与 private 隔离，而不能仅把一次 289 条实验当作调度问题已经完全解决。

证据目录（Debian）：

- qBittorrent 脱敏采样：`/home/user/rbittorrent-publicfix.mZPziT/qb-runtime.json`。
- 32 条实验：`/home/user/rbittorrent-publicfix.mZPziT/runtime-peer-trial-jpsfw7pg`。
- 289 条实验及已验证 payload：`/home/user/rbittorrent-publicfix.mZPziT/runtime-peer-trial-c4i3dgzr`。
- 每个实验保留 `summary.json` 和 `download/service.log`。日志中的 peerDiagnostics connected 仅代表 transport 建立，不能替代 connectedPeers 的活跃握手 session 计数。

结束核验：正式 user service 为 active，health 为 `{"status":"ok"}`，安装二进制 SHA-256 仍为 `f3ed9b4b7a0b4845e718de69d4a26301705e78d0b6117d1ee4bf4bd790848b49`。未提交 Git，原有未提交修改保留。
