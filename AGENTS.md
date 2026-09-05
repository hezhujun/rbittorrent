# rbittorrent 协作指南

## 项目目标

这是一个面向 Rust 初学者的 BitTorrent 下载器练习项目。

- 按 BEP 逐个学习和实现协议，本地计划内 BEP 03、BEP 20、BEP 23、BEP 12、BEP 15、BEP 10、BEP 9、BEP 11、BEP 53、BEP 5、BEP 32、BEP 7、BEP 14、BEP 47、BEP 29、BEP 28、BEP 24、BEP 21、BEP 22 和 BEP 25 已完成；多 torrent 并发下载也已完成。
- 协议正确性和可理解性优先于代码抽象、性能和功能数量。
- 所有计划内 BEP 完成后，再集中进行代码重构与性能优化。

## 协作方式

1. 每次只推进一个范围清晰、可以独立测试的小步骤。
2. 开始编码前，先说明该步骤解决什么问题、对应的协议字段/字节布局和 Rust 知识点。
3. 默认由学习者编写核心代码；agent 提供文件定位、数据结构建议、伪代码、测试案例和 review。只有用户明确要求代为实现时，agent 才直接完成实现。
4. 每一步都先写或补充测试，再只运行与本次改动直接相关的定向测试；当前 BEP 分支开发结束、准备收尾时才运行完整 `cargo test` 和全部集成测试。网络交互优先使用本地 fixture 或本地 mock，避免测试依赖公网 tracker/peer。
5. 不提前引入复杂架构、泛型抽象或性能优化。若发现优化机会，记录下来，暂不打断当前协议实现。
6. 保留用户尚未提交的改动，不覆盖、不回滚、不顺手重构无关代码。
7. 协议字段必须区分“原始字节”和“文本”；哈希、peer id、pieces、wire payload 不得经过 UTF-8 或 URL 文本往返。
8. 每个新 BEP 开始实现前，先从合适的已验证基线新建独立分支；分支使用 `bepNN` 命名（例如 `bep03`、`bep20`），不要直接在其他 BEP 的分支上混入实现。

## 协议资料

- 本地资料目录：`/home/user/Documents/obsidian/BitTorrent/BEPs`
- 实现时以英文原文（如 `bep_0003.md`）为准，中文翻译（如 `bep_0003.zh.md`）用于辅助理解。
- 若本地资料与测试或现有代码冲突，先指出冲突并解释，再决定修改方式。

## 当前阶段

详细状态和路线见 `docs/learning-roadmap.md`。本地计划内 16 个 BEP 已全部完成并提交；首轮集中 Clippy 重构及 BEP 29 生产下载接入已完成。TCP/uTP 通过 `PeerTransport` 复用同一 peer lifecycle，出站策略为 uTP 优先、TCP 回退；`TorrentTaskManager` 内所有 torrent 共用一个 UDP socket/listener actor，该 UDP listener 与共享 TCP listener 使用同一端口，并在入站 uTP handshake 后按 raw info hash 路由到 torrent。取消中的 SYN route、peer keep-alive、未知入站 torrent、listener 释放、完成/停止 announce 与多 torrent 状态落盘竞态均有回归测试。严格 `cargo clippy --all-targets -- -D warnings` 已零 warning。离线 uTP stream soak 覆盖双向 1 MiB 传输、DATA/ACK/FIN/FIN-ACK 丢失，以及 shutdown 后立即 drop 与 drop-only 的可靠关闭；六项均通过。第一阶段路线图已经闭环；第二阶段公网 DHT bootstrap、BEP 52 v2/hybrid、UPnP IGD/NAT-PMP/PCP 与 MSE/PE 已全部完成。MSE 支持 TCP initiator/responder、RC4 全流加密、共享 inbound/outbound peer lifecycle、CLI `--mse` 加密优先/明文回退，以及 v1/v2 raw 20-byte wire info hash 路由；真实 TCP peer 与 WebTorrent `bittorrent-protocol` 互操作均已验证。第三阶段入口重构已完成，`main.rs` 仅剩 17 行；本轮性能分析也已闭环。MSE 16 KiB 写吞吐由约 451.62 提升至 948.42 MiB/s；Piece codec 达 31+ GiB/s，不是热点；v2 SHA-256/Merkle 启用 arm64 后端后由约 318 MiB/s 提升至约 1.99 GiB/s，不再需要并行哈希；1 MiB piece 组装由约 59.62 降至 34.64 µs，peer 读缓冲现预留一个 16,397-byte 标准 Piece 帧。完整默认回归现有 1044 个通过、8 个外部实战 ignored。多 peer 调度、rarest-first 和 endgame 会改变下载策略，属于后续功能阶段，不作为本轮等价性能优化。

第四阶段的 rarest-first 已在 `codex/rarest-first` 完成。现有多 peer 会话并发与 claim 排他机制无需重做；`PieceAvailabilityCounts` 以 session ID 保存每个 peer 的完整快照，从握手阶段预读 bitfield 及后续 bitfield/have 幂等更新副本数，并在正常断线、错误、shutdown 或 private tracker 切换时撤销贡献。`PieceClaims::claim_rarest_selected` 在用户选中、当前 peer 拥有、未完成且未领取的 pieces 中选副本数最少者，同值按索引排序。v1 与 hybrid 的共享多 peer 生产路径已启用；纯 v2 runner 仍是单 peer 串行，没有同时在线的可比 peer 集合，待其独立完成多 peer 并发后才能应用同一策略。完整默认回归现有 1052 个通过、8 个外部实战 ignored。

BEP 11 PEX 已完成：支持 IPv4/IPv6 wire 编解码、接收候选调度与安全过滤、按分钟限频的发送生命周期、可靠 added/dropped 状态，以及基于 BEP 10 `p` 的可连接入站地址；本地实战探针已验证远端扩展 ID 和监听端口。

Endgame 已在独立分支 `codex/endgame` 完成。只有所有选中且未完成的 piece 都已在途时，`PieceClaims` 才允许同一 piece 的一个额外 claim；候选仍按稀有度及索引排序，每块最多两个并行 claim。v1/hybrid 共享多 peer session 在普通 claim 耗尽后会发送重复 Request；首个通过哈希校验并成功落盘的 session 原子完成该 piece，并通过共享完成事件通知其他 session。败者只为尚未收到的 block 发送 wire Cancel，忽略已经抵达的重复数据，并立即继续调度下一块；事件积压时以共享完成 bitmap 兜底。纯 v2 runner 仍是单 peer 串行，因此暂不存在可触发 endgame 的并发下载。完整默认回归现有 1058 个通过、8 个外部实战 ignored。

第五阶段纯 v2 多 peer 调度已在 `codex/v2-multi-peer` 完成。`SharedV2DownloadState` 统一持有 `V2FileManager`、claims、按 session ID 维护的 availability 计数和完成 broadcast；`run_v2_peer_sessions` 管理并发上限、task 生命周期、活动数和结果汇总。生产 `run_prepared_v2_torrent` 会并行接纳 outbound TCP/uTP 与 routed inbound ready sessions，并复用 rarest-first 和 endgame：首个有效 piece 落盘后广播完成，败者发送缺失 block 的 Cancel，忽略迟到 Piece。双真实 TCP peer 通过 barrier 证明生产连接并发且分别领取不同 piece；完整默认回归现有 1066 个通过、8 个外部实战 ignored。

第六阶段上传 choking 已在 `codex/upload-choking` 完成。torrent 级 `UploadSlotRegistry` 记录每个 session 的 interest、最近 10 秒 Piece payload 贡献和独立 `watch<bool>` 目标；4 个 regular slots 按贡献降序选择，同值按 session ID，regular 集合外另有一个每 30 秒轮换的 optimistic slot。v1/hybrid 与纯 v2 共享 scheduler 驱动重选，session 在不持有 registry mutex 时发送 Choke/Unchoke；断线、错误、shutdown 和 private tracker 切换都会撤销注册。三 peer duplex wire 已验证 optimistic rotation；完整默认回归现有 1074 个通过、8 个外部实战 ignored。

第七阶段做种态 choking 已在 `codex/seeding-choking` 完成。`UploadSlotSelector` 显式区分 Downloading 与 Seeding：下载态保持最近贡献排序；做种态在 interested session ID 圆环上按 regular slot 数量逐轮前进。共享 registry 在 `left == 0` 时切换做种态，清空旧贡献和轮换状态，并由 v1/hybrid/v2 scheduler 每 10 秒推进 regular 轮次、每 30 秒轮换 optimistic；Interest/退出只填补空位，不意外推进轮次。三 peer duplex wire 已验证 Choke/Unchoke 公平切换及退出清理；完整默认回归现有 1079 个通过、8 个外部实战 ignored。

第八阶段 peer snubbing 已在 `codex/peer-snubbing` 完成。`PeerSession` 对首次发送的逻辑 Request 计数，unchoke 重发只重启 60 秒等待窗口；只有 assembler 接受的匹配且此前缺失 Piece block 才消耗请求并刷新进展，错误、其他 piece 和重复 block 不会解除 snub，endgame Cancel 会撤销对应在途项。v1/hybrid/v2 session 每秒向共享 upload registry 发布状态，有效 block 立即恢复；下载态 regular slots 排除 snubbed peer，但 optimistic slot 仍允许其恢复，做种公平轮换不受影响。相同状态和相同 slot target 不产生无效 watch 唤醒。完整默认回归现有 1088 个通过、8 个外部实战 ignored。

第九阶段 BEP 6 Fast Extension 已在 `bep06` 完成。所有 TCP/uTP、v1/hybrid/v2 出入站 session 均协商 `reserved[7] & 0x04`，使用 Bitfield/Have All/Have None 唯一初始 availability 声明；fast Request 账本保证 Piece/Reject 对应并容纳 Cancel 竞态，Choke 会在保留 Allowed Fast 请求的同时显式拒绝其他排队请求。Allowed Fast 按远端 IPv4 `/24` 与 raw wire info hash 的规范 SHA-1 算法生成默认 10 项，IPv6 不生成；Suggest Piece 会优先调度但仍服从选择、完成、availability 和 claim 约束。真实 TCP loopback 已验证协商、Have None 和官方向量一致的 Allowed Fast 集合。完整默认回归现有 1101 个通过、8 个外部/公网实战 ignored，严格 Clippy 零 warning。

第十阶段 BEP 16 Superseeding 已在 `bep16` 完成。显式 `--super-seed` 仅接受 `left == 0` 的完整 torrent；v1、hybrid 与纯 v2 在握手阶段伪装为无库存，Fast peer 收到 Have None，随后每个 session 只通过 Have 和可选 Suggest Piece 暴露一个 assignment。torrent 级 registry 复用 peer availability 快照，只有接收者拥有且另一在线 peer 也出现同一 piece 才推进；未暴露 piece 不可上传，切换和退出都会清理旧请求、快照与通知。真实 TCP loopback 已验证 Have None、Have、Suggest Piece 顺序，完整默认回归现有 1116 个通过、8 个外部/公网实战 ignored，严格 Clippy 零 warning。

第十一阶段 BEP 17 HTTP Seeding 已在 `bep17` 完成。v1/hybrid `.torrent` 顶层 `httpseeds` 解析为经校验的 HTTP(S) URL；请求携带 raw 20-byte info hash 和 piece index，200 body 有严格长度上限，503 正整数秒数最多重试三次。HTTP seed 在 peer session 前预填 selected/unfinished 完整 pieces，v1 走 SHA-1，hybrid 走 SHA-1/SHA-256 双校验，验证成功后才由 `FileManager` 落盘；失败 piece 保留给常规 peer。真实 loopback HTTP server 已贯通元数据、请求、哈希和落盘，完整默认回归现有 1123 个通过、8 个外部/公网实战 ignored，严格 Clippy 零 warning。可选 `ranges` 未使用，客户端始终请求完整 piece。

第十二阶段 BEP 19 WebSeed 已在 `bep19` 完成。顶层 `url-list` 兼容单 URL/列表，当前按规范忽略未支持的 FTP；HTTP(S) 单文件目录补 name，多文件逐段追加 name/path。Range 请求只接受起止、声明长度和实际 body 全部匹配的 206；跨文件 piece 按既有映射分段请求，padding 补零，v1/hybrid 哈希成功后才落盘，哈希失败弃用镜像，其他失败保留给 seed/peer 回退。真实 loopback 已验证生产单文件和跨两文件 piece，完整默认回归现有 1131 个通过、8 个外部/公网实战 ignored，严格 Clippy 零 warning。FTP 与长 gap 批量 Range 未实现，当前按 piece/file chunk 请求。

非 BEP 的公共 Tracker 列表发现已完成。CLI `--public-tracker-list <HTTPS-URL>` 使用 15 秒超时和 256 KiB 流式上限获取纯文本列表，只保留 HTTP(S) 与带端口 UDP tracker，去除非法、含凭据、fragment、超长及重复 URL，最多 256 项。公共条目作为单个最低优先级 fallback tier 接入 v1、hybrid 与纯 v2 torrent/magnet，不改写元数据；magnet 仅在 metadata 到手并确认公开后合并，BEP 27 private torrent 完全禁用。列表失败只记录 warning。6 个模块测试、13 个 CLI 定向测试、严格全目标 Clippy、格式与 diff 检查通过；完整回归中的 1070 个 lib 与 20 个 CLI 测试通过，两个既有 magnet 二次启动用例曾在整套运行中超时，单独复跑通过。

可用 Tracker 注册表已在 `codex/tracker-registry` 完成。公开 torrent 运行中实际 announce 成功的 URL 及最近成功时间会并发安全、原子地写入 `.rbittorrent/trackers.json`，后续启动将历史已验证地址与本次外部静态公共列表合并为 fallback 候选；静态候选只有成功后才持久化。首次、周期、completed、stopped 共享 tracker manager 成功观察点，magnet bootstrap 成功项在 metadata 确认公开后补登记。BEP 27 private torrent 不加载候选、不挂观察器、不写全局注册表。注册表最多保留最近 4096 项。

Tracker 健康管理已在 `codex/tracker-health` 完成。注册表用向前兼容字段保存连续传输失败次数与下次重试时间，按 1/5/15/60 分钟退避；成功清零，冷却期跳过，连续失败至少 5 次且超过 30 天未成功才淘汰。本次运行另有内存冷却覆盖尚未入库或刚淘汰的静态候选。明确 `failure reason` 不惩罚端点全局健康，`stopped` 失败也不计入；private torrent 仍完全隔离。

BEP 28 Tracker Exchange 已在 `bep28` 完成。公开 v1、hybrid 与纯 v2 peer 通过 BEP 10 `lt_tex` 交换 verified tracker；binary `tr` 按规范化、排序、拼接后的 SHA-1 计算，相同摘要省略首个全量消息，后续 `added` 至少间隔 120 秒。会话独立检查共享 verified 快照，所以后台 announce 晋升在连接空闲时也会传播。远端 URL 按 session 维护为未验证候选，torrent 级最多保留 4096 个不同候选；每个来源存活期只探测一次，announce 成功后才晋升、传播并写入全局 Tracker 注册表，退出撤销来源。外部公共列表和全局历史地址只是本地 fallback，不会在当前 swarm announce 成功前进入 TEX。仅靠 DHT/LSD/显式 peer 启动的 trackerless v1/hybrid 静态生命周期也运行同一候选探测，并将成功响应的 peers 回流连接调度。private torrent 完全禁用 TEX。完整默认回归现有 1163 个通过、8 个外部/公网实战 ignored，严格 Clippy 零 warning。

BEP 24 Tracker Returns External IP 已在 `bep24` 完成。HTTP Tracker 成功响应中的可选 `external ip` 以 4 字节 IPv4 或 16 字节 IPv6 packed binary 严格解析并保存在 `TrackerResponseSuccessInfo::external_ip`；缺失字段兼容，错误类型或长度拒绝。TrackerManager 会记录每次成功观察，多 source 合并仅保留无冲突地址；观察值不会直接改写监听、NAT 映射或对外通告。UDP Tracker wire 不含该字段，因此转换结果为 `None`。完整默认回归现有 1166 个通过、8 个外部/公网实战 ignored，严格 Clippy 零 warning。

BEP 21 Extension for partial seeds 已在 `bep21` 完成。v1/hybrid 与纯 v2 在 `left == 0` 且选择集合同时包含选中和未选中 piece 时进入 partial-seed 状态；远端确认 BEP 10 后发送 `upload_only=1` 扩展握手更新。HTTP Tracker 的初始、fallback、周期与完成 announce 持续使用 `event=paused`，显式 stopped 优先；BEP 15 UDP 没有 paused 事件码，因此兼容映射为 0。当前没有 scrape 客户端，`downloaders` 字段暂不适用。完整默认回归现有 1171 个通过、8 个外部/公网实战 ignored，严格 Clippy 零 warning。

BEP 22 Local Tracker Discovery 已在 `bep22` 完成。显式 `--local-tracker-discovery` 仅对公开 v1、hybrid 和纯 v2 生效；BEP 24 公网地址经严格公网单播过滤后执行 PTR，并从具体主机域名逐级查询 `_bittorrent-tracker._tcp` SRV。发现的 HTTP Tracker参与完整 announce 生命周期和 peer 合并，但只保存在 torrent 当前内存，不写全局注册表、不通过 TEX 传播、不改 metainfo；失败不阻断原发现路径，private torrent 在 Manager 层强制禁用。完整默认回归现有 1179 个通过、8 个外部/公网实战 ignored，严格 Clippy 零 warning。

BEP 25 Alternate Cache Discovery 已在 `bep25` 完成。启用本地 Tracker发现时，只有 BEP 22 的 SRV 路径全部无结果才逐级查询 `bittorrent-tracker.<domain>` A/AAAA；首个命中主机名转为普通 HTTP Tracker并复用相同 announce 生命周期。客户端外部地址仍要求公网单播，ISP 缓存地址允许位于内网；private、全局注册表、TEX 和 metainfo 隔离规则保持不变。完整默认回归现有 1181 个通过、8 个外部/公网实战 ignored，严格 Clippy 零 warning。

统一调度 inbound 和 outbound session 的入口及结果类型分别命名为 `run_peer_service`、`PeerServiceResult`；`run_inbound_peer_service` 仅保留为面向 inbound/initial sessions 的便捷包装。

## 完成一个小步骤的标准

- 对应协议行为和边界条件已经解释清楚。
- 正常输入和至少一个错误/边界输入有测试覆盖。
- `cargo fmt --check` 和本步骤直接相关的定向测试通过；分支收尾阶段再要求完整 `cargo test` 和全部集成测试通过。
- 路线文档中的状态得到更新。
