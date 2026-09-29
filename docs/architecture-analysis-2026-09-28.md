# rbittorrent 架构分析与渐进演进设计

日期：2026-09-28。分析基线：`e560477421cdd999c184bd9f5570732ae295ba5e`。源目录 `/home/user/rbittorrent` 的分支为 `codex/dht-discovery`；分析所用独立 worktree 初始为 detached HEAD，但两者指向同一提交，源码基线一致。后续第一项优化在从该分支新建的 `codex/extract-transfer-rate` 上进行。

本轮仅核对源码、分析和设计；没有修改运行代码、持久化格式、API、部署或网络配置。下文的目标模块、接口和迁移步骤均为建议，不能视为已实现。历史文档中的测试数量、吞吐和部署状态也不代表本轮重新验证。

后续实施记录（2026-09-29 更新）：九个迁移阶段的本轮实施和验收已完成，见[集中结果](architecture-optimization-progress-2026-09-29.md)。前三个独立切片已提交为 `0eacd28`、`8166fb9`、`8698e08`；后续改动由源码目录 `codex/extract-transfer-rate` 的本次架构优化提交收录，未推送或部署。本文其余内容保留分析时的事实快照、建议与基线行号；当前实现和边界以集中结果及专题记录为准。数据库迁移、全面合并协议循环等远期设想不属于已完成范围。

## 1. 结论与判断边界

推荐继续采用**单 Rust library、CLI/service 两个入口、独立 Web 进程的模块化单体**。现有协议实现与测试已经形成可复用基础，主要问题是职责在少数编排文件集中，以及控制状态、网络租约、持久化和展示状态交叉引用。全面重写、拆微服务或先拆很多 Cargo crates 都会增加交接与兼容成本。

目标是让“谁决定任务状态、谁拥有连接、谁保证数据落盘、谁提供只读快照”各有明确答案。保留 `PeerTransport`、DHT/uTP actor、候选持久化、片级提交锁等已有设计；优先收窄依赖和所有权，最后才决定是否统一 v1/v2 的更多循环。

建议先做一个小切片：将共享速度采样器从会话文件移到独立遥测模块，保持五秒加权算法及全部调用时机。这一步能消除一条真实反向依赖，改动容易解释、验证和回滚。它只改善结构，不承诺下载提速，也不解决全局锁问题。随后进入更有收益但风险更高的任务控制和恢复用例迁移。

本报告使用三类证据：

- **源码事实 F**：本轮读取当前文件和相关调用路径确认；不等于已经执行该路径。
- **设计判断 D**：由事实推导的维护成本、风险和目标方案；需要后续实现与测试证明。
- **历史验收 H**：`AGENTS.md`、路线图及专题报告记录的结果；本轮没有重跑或连接生产主机。

Codegraph 的 `orient --root . --budget small --cache memory` 覆盖 308 个文件，将 `peer/session.rs` 排为结构热点；`cycles` 给出 7 个文件依赖环候选。图中包含测试、`mod` 与 glob import，且可能混淆 binary/library 的同名模块，因此不把环数量当作生产耦合指标；以下结论只采用人工核实的源码边。

## 2. 当前架构与关键数据流

### 2.1 模块地图

| 边界 | 当前文件与符号 | 当前职责、调用方向和限制 |
|---|---|---|
| 入口与构建 | [Cargo.toml](../Cargo.toml)、[lib.rs](../src/lib.rs) | 一个包导出协议、存储、runner、Manager 等模块；CLI 与 service 为独立 binary；Axum、SQLite、WebRTC 同处当前包依赖。暂未形成编译级分层。 |
| CLI | [app::run_download](../src/bin/rbittorrent/app.rs#L132)、[run_v1_cli](../src/bin/rbittorrent/v1_cli.rs#L58)、[run_v2_cli](../src/bin/rbittorrent/v2_cli.rs#L24) | 参数/来源分类、日志和输出，直接 prepare→runner；自己处理取消、Tracker 准备清理、DHT 与可选 NAT mapping，不经过 `TorrentTaskManager`。 |
| 服务装配 | [main](../src/bin/rbittorrent-service/main.rs#L14)、[AppState](../src/bin/rbittorrent-service/state.rs#L16) | 组装 Manager、惰性共享 DHT、Collector、认证、设置、恢复、自动续跑、HTTP 和关闭流程。AppState 还执行恢复、删除清理、设置保存与重启任务。 |
| HTTP/API | [router](../src/bin/rbittorrent-service/app.rs#L45)、[upload_torrent](../src/bin/rbittorrent-service/torrents.rs#L191) | 路由、Host/认证/body 限制、DTO；上传 handler 还保存文件、登记 managed source、调用 Manager 并补偿回滚。大部分任务写接口使用 `managed_task_lock`；手动 peer 路径直接调用 Manager。 |
| Web | [生产代理](../web/app/api/%5B...path%5D/route.ts)、[backendFetch](../web/app/lib/backends.ts#L6)、[TorrentList](../web/app/components/torrent-list.tsx) | React/Vinext 页面，经 Node route handler 访问选定后台。白名单由环境配置和受控本地后台目录合成；浏览器不传任意上游 URL。Bearer 按后台隔离，代理移除 Cookie/Set-Cookie、限制 4 MiB 请求体、上游 fetch 30 秒超时及 no-store。 |
| 任务控制 | [TorrentTaskManager](../src/task_manager.rs#L319)、[TorrentTaskEntry](../src/task_manager.rs#L265) | 管理 pending/v1/v2、source、状态、暂停原因、停止 checkpoint、监听器租约、Tracker 设置/遥测、重试、恢复、手动 peer、快照。既是控制入口，也承担资源装配和投影。 |
| 准备和执行 | [TorrentTaskInput](../src/torrent_runner.rs#L120)、[PreparedTorrent / PreparedV2Torrent](../src/torrent_runner.rs#L294)、[run_torrent_task](../src/torrent_runner.rs#L3669) | 来源读取、metainfo/磁力分派、缓存与恢复、发现服务和 route 装配；v1/hybrid 交给 lifecycle，纯 v2 的大段调度仍在 runner。两个 Prepared 类型目前不对称。 |
| metadata | [bootstrap_metadata_sweep](../src/magnet_bootstrap.rs#L551)、[sweep](../src/magnet_bootstrap/sweep.rs)、[prepare_v2_magnet_with_connector](../src/torrent_runner.rs#L1995) | v1/hybrid 用 SQLite 保存完整 Tracker/peer 遍历；60 秒切片续接与整遍失败分开。纯 v2 有独立 metadata/piece-layer 准备路径；不能直接继承 v1 sweep 的全部语义。 |
| 下载/连接编排 | [run_bep03_lifecycle](../src/lifecycle.rs#L1500)、[run_static_peer_lifecycle](../src/lifecycle.rs#L1939)、[纯 v2 runner](../src/torrent_runner.rs#L587) | 发现批次、候选队列、Tracker、出入站会话、并发槽位、private generation、终止汇合。共享若干底层工具，但总体编排存在两套。 |
| peer 与 torrent 共享状态 | [PeerSession](../src/peer/session.rs#L458)、[SharedDownloadState / SharedV2DownloadState](../src/peer/session.rs#L643) | wire/扩展处理、请求窗口、上传、片组装、claims、availability、choking、超级做种、TEX、完成广播、片提交、partial、遥测和 scheduler 都在同一文件组织。 |
| 传输 | [PeerTransport](../src/peer/transport.rs#L508)、[UtpStream](../src/utp.rs#L3567)、[WebTorrentStream](../src/peer/webtorrent_stream.rs#L16) | TCP、MSE TCP、uTP、WebRTC DataChannel 对齐 AsyncRead/AsyncWrite；uTP driver 推进收发与重传；WS Tracker 负责 WebRTC 信令。字节流接口已共享，资源关闭机制仍不同。 |
| 发现网络 | [SharedDhtPool](../src/dht/shared.rs#L33)、[DhtRuntime](../src/dht/runtime.rs)、[SharedUdp](../src/shared_udp.rs#L19)、[TrackerManager](../src/tracker/tracker_manager.rs#L736)、[LSD](../src/lsd.rs) | DHT actor 管路由/事务；DHT/uTP 同端口时共享单个 UDP receive owner；Tracker 有 Started registry、健康、周期公告及 WebTorrent；LSD 共用服务但按已登记 hash 路由。 |
| 目录采集 | [CollectorManager](../src/bin/rbittorrent-service/collector.rs#L9)、[RunningDht](../src/bin/rbittorrent-service/discovery.rs#L54)、[worker](../src/discovery/worker.rs)、[DiscoveryStore](../src/discovery/store.rs#L22) | 服务侧管理采集开关与 worker 生命周期，库侧做观察、metadata 收集和 SQLite。只读目录与下载任务独立，采集不创建 payload；用户选择 Add download 后才走标准添加入口和 Manager。 |
| 存储与恢复 | [FileManager / RuntimeDataManager](../src/file_manager.rs#L786)、[CheckpointCodec](../src/file_manager/checkpoint_codec.rs#L12)、[PendingTaskStore](../src/pending_task_store.rs)、[TaskStopReasonStore](../src/task_stop_store.rs#L17) | payload、checkpoint、metadata、peer cache、DHT 路由提示等集中在 file_manager；pending、暂停原因、受管 source 又分别存储。原子单文件写与跨文件补偿并存，不是一个全局事务。 |
| 遥测 | [PeerTelemetry](../src/peer/telemetry.rs#L32)、[TransferRateSampler](../src/peer/session.rs#L688)、[task_snapshot](../src/task_manager.rs#L2582)、[traffic](../src/traffic.rs) | peer 快照、task 快照、Tracker/发现统计和进程 payload 总量不同生命周期。显示速度五个完整秒加权；累计 payload 与 verified/left 分开。 |

当前规模仅用于定位阅读成本：`peer/session.rs` 19,061 行（测试模块从 7,824 行开始）、`torrent_runner.rs` 8,915 行（测试从 4,112 行开始）、`task_manager.rs` 6,862 行（测试从 3,139 行开始）、`file_manager.rs` 6,171 行。不能把这些总行数全算成生产实现，或仅凭文件大就认定必须重写。

### 2.2 当前运行关系

图中的箭头表示调用或数据交付，并非所有权或完整 import 图。

```mermaid
flowchart TD
  UI[Web 页面] --> Proxy[Node API 代理 / 后台目录]
  Proxy --> API[Axum / Auth / DTO]
  API --> State[AppState / 上传与恢复]
  State --> Manager[TorrentTaskManager]
  CLI[CLI v1/v2 编排] --> Prepare[prepare / metadata bootstrap]
  Manager --> Prepare
  Prepare --> Runner[torrent_runner]
  Runner --> Life[lifecycle v1/hybrid]
  Runner --> V2[runner 内纯 v2 调度]
  Life --> Session[PeerSession / 共享下载状态]
  V2 --> Session
  Session --> Transport[PeerTransport / TCP / MSE / uTP / WebRTC]
  Life --> Sources[Tracker / DHT / LSD / PEX / TEX]
  V2 --> Sources
  Session --> Files[FileManager / checkpoint / partial]
  Manager --> Stores[pending / stop reasons]
  State --> Managed[managed sources / 恢复清理]
  API --> Collector[CollectorManager / workers]
  Collector --> Pool[SharedDhtPool]
  Manager --> Pool
  Pool --> UDP[SharedUdp receive owner]
  Transport --> UDP
  Collector --> Catalogue[DiscoveryStore SQLite]
  Collector --> Session
```

**F：添加磁力任务。** Web 的 pending action 只防重复交互；真实 pending 行来自服务。`add_torrent` → `add_pending_with` 先持久化 pending 和运行意图，再启动 worker；来源没有最终身份时使用临时 ID，prepare 成功后交接真实任务，删除 pending 记录。失败磁力按 15/60/300/900/1800 秒退避；未完成整遍 sweep 的切片用立即续接，不增加 attempt。原始 source 保留在内部，不能进入 DTO/日志。[注册与重试](../src/task_manager.rs#L1233)

**F：接收一个 piece。** 会话只接受匹配且缺失的 block，组装后校验；片级提交锁避免 endgame 重复提交。锁内取文件快照，锁外写 payload，同步后再短锁合并 verified、left、claims 并广播完成；随后在共享状态锁外保存 checkpoint，成功后才奖励 verified supplier。完成广播是已验证且已同步的 payload 证据，不代表当时 checkpoint 已成功；不能让重构把这两个时点混为一谈。[v1/v2 提交](../src/peer/session.rs#L3474)、[checkpoint 与供应者证据](../src/peer/session.rs#L4295)

**F：peer 候选到会话。** Tracker/DHT/LSD/PEX/手动输入进入候选队列，endpoint 去重和 scope 过滤后取得 lease；连接/握手成功不同于有效供数，更不同于整片验证成功。下载 sweep 保存遍历/退避/优先级，4096 约束内存活跃 lease 而非持久化候选总数。private 重启先禁用历史候选，等待当前 Tracker 确认。[DurableCandidates::open](../src/peer/durable_candidates.rs#L448)、[连接编排](../src/lifecycle.rs#L889)

**F：目录采集。** DHT 有界观察或 LSD 订阅 → worker → metadata-only 会话 → hash/private 检查 → DiscoveryStore；ready 只是元数据已验证，不是本机拥有内容。下载不依赖目录，目录读取不启动网络。当前 Collector 的 metadata connector 在启用获取时另绑临时 uTP socket，不能把“下载 listener 共享 DHT 端口”推广到所有采集连接。Add download 对 v1 构造 torrent 复用上传；对包含 v2 身份的条目构造 magnet 复用正常 metadata/piece-layer 准备，而非直接拿目录 raw info 当作完整 v2 torrent。[start_workers](../src/bin/rbittorrent-service/discovery.rs#L130)、[download](../src/bin/rbittorrent-service/discovery.rs#L430)

**F：停止与恢复。** 用户 Stop 先可靠保存暂停意图；服务 SIGINT/SIGTERM 则先关闭准入、通知所有任务，再并行保存原因与最多八路 checkpoint。HTTP drain 最多五秒，下载 payload/partial/checkpoint 独立等待。冷启动先恢复 managed sources 对应任务与 v1/hybrid manifest 遗留任务，再恢复 pending；开启 autoResumeInterrupted 后尝试恢复 stopped/failed 中非 `UserStopped` 任务，不能套用早期“缺少 service_shutdown 不恢复”的历史规则。[shutdown_components](../src/bin/rbittorrent-service/main.rs#L161)、[restore_managed_tasks](../src/bin/rbittorrent-service/state.rs#L216)、[restart_interrupted](../src/task_manager.rs#L2308)

### 2.3 必须保留的版本差异

| 维度 | v1 / hybrid | 纯 v2 | 设计含义 |
|---|---|---|---|
| 身份 | v1 raw info 的 SHA-1；hybrid 同时保留 v1/v2 身份 | 32-byte v2 身份，wire key 为其规定的 20-byte 形式 | 使用已有 `TorrentIdentity` 作为基础，持久化 ID、wire key、目录发现 alias 分型；禁止截字符串作为长期通用接口。 |
| 布局与校验 | 跨文件 piece；hybrid 还需 v2 校验语义 | 文件级 piece/Merkle 与 piece layer | 共用提交协议，保留不同 Layout/Verifier 实现；不能仅用一个 hash 算法参数抹平。 |
| 准备 | magnet bootstrap/sweep，原始 info 缓存与供应者交接 | 独立 metadata/piece-layer 缓存与 prepare | 先统一“准备结果与资源交接契约”，不强制统一所有发现算法。 |
| 调度 | `run_bep03_lifecycle` / static lifecycle | `run_prepared_v2_torrent_with_shared_state` | 两者已有多 peer、rarest-first/endgame；不是“v2 仍单 peer”的早期状态。 |
| 服务能力 | 扩展 metadata 供应、HTTP Seed/WebSeed 等各有既有入口 | 普通完成退出及 metadata/hash-tree 供应有既有边界 | 重构不能顺便增加做种或元数据供应能力；每种能力独立回归。 |

身份依据：[MetainfoDocument / TorrentIdentity](../src/metainfo.rs#L457)；会话依据：[v1 shared loop](../src/peer/session.rs#L3984)、[v2 shared loop](../src/peer/session.rs#L4437)。

## 3. 主要耦合与状态所有权问题

| 证据 | 已核实事实 F | 影响判断 D 与验证缺口 |
|---|---|---|
| F1 全局控制锁混入 I/O | Manager `tasks` 为全局 Mutex。`add_pending_with` 的部分重试状态落盘、`begin_stop` 的暂停原因保存、pending `add_manual_peer` 的 source 保存、`remove_with_files` 的文件删除仍在该锁作用域内。[重试](../src/task_manager.rs#L1429)、[Stop](../src/task_manager.rs#L1883)、[Remove](../src/task_manager.rs#L2155)、[手动 peer](../src/task_manager.rs#L2338) | 慢任务的磁盘操作可阻塞其他任务控制/读快照；本轮没有测锁等待，也没有证明死锁。注册和服务停机路径已主动移出大量 I/O，不能说“所有操作均锁内”。 |
| F2 用例跨 HTTP/Manager/存储 | 上传 handler 写 torrent、更新 source registry，再调用 Manager 并回滚；Remove 和冷恢复由 AppState 补完；`save_settings` 负责停止并重启活动任务。[上传](../src/bin/rbittorrent-service/torrents.rs#L191)、[AppState](../src/bin/rbittorrent-service/state.rs#L63) | 完整一致性边界藏在调用顺序中，库调用者与 API 容易得到不同语义。应移动整个用例而非只把文件换目录；现有补偿逻辑是需要保留的能力。 |
| F3 入口编排不对称 | CLI 直接 prepare/run；Manager 自行创建监听器、route、Tracker cleanup 和状态。v2 CLI 先 bind TCP 再 bind UDP，Manager 的惰性 DHT 路径使用固定共享端口与 lease。[v2 CLI](../src/bin/rbittorrent/v2_cli.rs#L41)、[Manager peer services](../src/task_manager.rs#L1580) | 相同“运行任务”在不同入口容易漂移。不能直接把 CLI 改成 service 模式，因为退出策略、日志、NAT 和持久化选项并不相同；端口差异也是待单独验证的行为差异，不是本轮已复现缺陷。 |
| F4 peer 文件承载过多状态 | `SharedDownloadState` / `SharedV2DownloadState` 含 storage、claims、库存、上传槽位、TEX、遥测与 partial；`PeerSession` 同时承担 wire 和片提交。Manager 公开 `shared_state` / `v2_shared_state` 返回可写锁。[状态](../src/peer/session.rs#L643)、[外部访问](../src/task_manager.rs#L2483) | 调用者可越过任务控制边界；修改一个共享字段要检查很多阶段。先封装窄操作，保留兼容入口，不立即删除公开 API。 |
| F5 版本循环重复 | `run_with_shared_state_and_pex` 与 `run_with_shared_v2_state` 均处理库存补发、上传目标、snub、claims、上传、计速和完成事件，但分支及收尾不同。[v1](../src/peer/session.rs#L4016)、[v2](../src/peer/session.rs#L4437) | 同一规则可能漏改某一版本。复用小策略/辅助操作比一次泛型化整个 select 循环更安全；不能用重复行比例证明语义等价。 |
| F6 下层反向依赖 | `peer/telemetry.rs` 从 `session` 导入采样器，而 session 使用 PeerTelemetry；`pending_task_store` 导入 Manager 定义的 SourceType；Tracker registry 导入 manager 的 URL 脱敏 helper；transport 导入 session 的路由/监听器。[telemetry](../src/peer/telemetry.rs#L2)、[pending](../src/pending_task_store.rs#L9)、[transport](../src/peer/transport.rs#L11)、[registry](../src/tracker/registry.rs) | 通用类型和小工具附着在高层文件，扩大修改面。先把确实独立的类型/算法下沉，不按图工具的任意“断边建议”操作。 |
| F7 错误文本参与控制 | `METADATA_ROUND_CONTINUATIONS` 的三个固定字符串由 `metadata_traversal_needs_continuation` 精确匹配，Manager 据此跳过退避。[定义](../src/magnet_bootstrap.rs#L18)、[判断](../src/task_manager.rs#L1412) | 精确匹配已避免宽泛错误触发热循环，但文案变更仍可能改变调度。中期应使用 typed `ContinueTraversal`；必须贯通目前转 String 的 prepare/worker 边界，不能只改 helper 返回值。 |
| F8 存储责任过宽且跨记录 | RuntimeDataManager 同时提供 task checkpoint、peer cache、metadata cache 和 DHT routing snapshot；pending、stop reasons、managed sources、v2 checkpoint 分开。[RuntimeDataManager](../src/file_manager.rs#L786) | 单文件原子不能推出任务级原子；恢复必须理解记录优先级。拆仓储责任可以提升可测试性，不意味着必须把全部状态改成一张 SQLite 表。 |
| F9 采集依赖展示快照 | `DiscoveryState::sync_private` 每秒用 `manager.list()` 再切割字符串 ID 得到 public/private wire hashes。[实现](../src/bin/rbittorrent-service/discovery.rs#L214) | 业务隐私策略依赖 UI 投影形状，且 list 会读取详细状态；建议独立 `DiscoveryPolicySnapshot`。尚未测得该路径的耗时，不能据此承诺优化幅度。 |
| F10 轮询生命周期分散 | Web 列表、详情、流量、认证、Discovery 各自持有 timer 和取消机制；详情 helper 抑制迟到结果，Discovery helper 还取消 request。[详情](../web/app/lib/poll-torrent-detail.ts#L1)、[Discovery](../web/app/lib/watch-discovery.ts#L1) | 可共享请求生命周期基础设施，但查询频率、失败保留状态和搜索语义必须保持；不需要引入 SSE/WebSocket 才能改善。 |
| F11 状态终结与 worker 汇合不完全同一边界 | `add_pending_with` 启动 worker 后未在 TorrentTaskEntry 中保留 JoinHandle；服务关机将 pending 标成 Stopped，`wait_for_all_terminal` 只轮询 Running/Stopping。[worker](../src/task_manager.rs#L1350)、[等待](../src/task_manager.rs#L2133) | 状态终态本身不能证明所有 metadata cleanup future 已返回；目标应单独记录运行完成凭证并汇合。本轮未复现清理泄漏或退出错误，不能把该结构观察当作生产故障结论。 |

值得保留的现有边界：wire codec 独立模块、`PeerTransport` 字节流抽象、DHT/uTP 单 owner 驱动、SQLite `spawn_blocking` 包装、有界通道/lease、片级提交与锁外 checkpoint、Started registry、隐私隔离、部分片落盘和 Web 后台身份隔离。这些是演进起点，不是应丢弃的历史包袱。

## 4. 目标架构

### 4.1 分层与依赖规则

先在现有 crate 内建立模块边界，旧路径可 re-export 兼容；只有依赖方向稳定、测试可独立运行且出现独立消费需求时才评估拆 crate。

```mermaid
flowchart TD
  CLI[CLI adapter] --> App[Application 用例 / TaskSupervisor]
  HTTP[HTTP adapter / DTO / Auth] --> App
  Web[Web / API proxy] --> HTTP
  App --> Runtime[TorrentRuntime / MetadataResolver / CollectorRuntime]
  App --> Ports[窄存储与网络接口]
  Runtime --> Core[Domain / Protocol / Scheduling]
  Runtime --> Ports
  IO[Filesystem / SQLite adapters] -.实现.-> Ports
  Net[NetworkServices / TCP uTP WebRTC DHT Tracker] -.实现.-> Ports
  IO --> Core
  Net --> Core
  Root[CLI 与 Service 装配入口] --> App
  Root --> IO
  Root --> Net
  Runtime --> Metrics[Telemetry / Read models]
  App --> Metrics
```

接口归调用者的窄需求所有；具体 adapter 在入口装配。无需给每个 struct 加 trait，也不建立万能 Repository 或全局事件总线。模块内部优先具体类型和 enum；真实存在两种实现、需要故障注入或跨依赖边界时再使用 trait。

建议职责：

| 目标模块 | 负责 | 不应拥有的状态 |
|---|---|---|
| `domain` | TaskId/TorrentIdentity/WireInfoHash、来源类型、任务状态、停止原因、布局/校验输入、隐私策略 | socket、HTTP DTO、文件句柄、运行时任务 |
| `application` | Add/Upload/Stop/Restart/Remove/Restore/Settings 用例，TaskSupervisor、幂等和补偿顺序 | peer wire 字节、block 队列、DHT 路由表 |
| `runtime/prepare` | source 分类、metadata 获取、恢复重验，返回 PreparedTask 与资源交接结果 | HTTP status、用户交互状态 |
| `runtime/torrent` | 每任务生命周期；发现、peer scheduler、seeding/完成策略、退出汇合 | 全服务任务注册表、Web 后台目录 |
| `peer` | 单连接 wire 状态、会话 ledger；独立 scheduling 模块管理 claims/availability/upload slots | 全局 source registry、服务恢复规则 |
| `network` | 监听器、raw wire route、DHT pool/lease、传输 connector、WebRTC 信令/关闭 | task checkpoint 与 UI 状态 |
| `storage` | 安全路径 reservation、payload layout、checkpoint codec、task/cache/目录各自仓储 | 网络重试策略、会话成功分类 |
| `discovery` | 目录观察、获取、去重、保留策略；只接收窄隐私策略快照和网络 lease | Manager 的可写共享下载状态 |
| `telemetry` | peer/task/read snapshot、速率算法、发现统计、进程累计；明确数据含义 | 调度权威、恢复来源、控制状态写权限 |

`domain` 不等于把全部算法堆进一个文件。已有 bencode/metainfo/wire codec 可继续在原路径；第一阶段重点是阻止反向依赖，目录命名本身不是验收目标。

### 4.2 接口设计草案

以下是设计契约，不是可直接编译的 API；错误类型、同步/异步形式在各切片设计时收敛。

```text
TaskService.add_source(source, options) -> AcceptedTask
TaskService.add_upload(validated_bytes, options) -> AcceptedTask
TaskHandle.stop(UserStopped) -> StopReceipt
TaskHandle.restart(options) -> RunGeneration
TaskHandle.subscribe_snapshot() -> read-only snapshot stream
TaskService.remove(id, DeletePolicy) -> RemovalReceipt
TaskService.restore() -> RestoreReport

MetadataResolver.prepare(source, policy, resources, cancel)
    -> Ready(PreparedTask) | ContinueTraversal(Cursor) | Retryable(Error) | Failed(Error)
PreparedTask::V1OrHybrid(...) | PreparedTask::V2(...)
TorrentRuntime.run(prepared, RunGeneration, cancel) -> TaskOutcome

NetworkServices.acquire_peer_routes(identity) -> RouteLease
NetworkServices.acquire_dht() -> DhtLease
TaskCatalog.discovery_policy_snapshot() -> DiscoveryPolicySnapshot

PieceCommitter.commit(VerifiedPiece, PieceClaim) -> CommitReceipt
CheckpointStore.save_progress(snapshot, MergeCompleted) -> DurableAck
CheckpointStore.save_revalidated(snapshot, ReplaceExact) -> DurableAck
```

关键语义：

1. `AcceptedTask` 表示来源/运行意图已按当前规则被可靠接受，不表示 metadata 或下载成功；保留“落盘后遇到停机仍接受为 stopped”及“补偿失败保留可见 Failed”的现有行为。
2. `StopReceipt` 区分“持久化暂停并发出取消”与“worker/partial/checkpoint 全部完成”；HTTP 现有状态码与时序先由 adapter 兼容，不能悄悄把所有 Stop 改成等待完整终态。
3. `PreparedTask` 持有明确的 route、Tracker cleanup、文件 reservation 等交接责任。交接只有一个消费方；失败/取消路径仍执行有界 Tracker Stopped。Drop 只能触发清理请求，异步完成须由 owner 等待。
4. `CommitReceipt` 区分 payload 已验证同步、运行态已合并、checkpoint 已确认。不能把“广播完成”和“恢复记录可靠落盘”压成不透明 bool。
5. 纯 v2 / hybrid 布局使用 enum 或窄 Layout/Verifier 接口；第一阶段不建立覆盖所有扩展的巨大 `TorrentBackend` trait。
6. DTO 由 HTTP adapter 映射；底层错误保留类别、阶段、task/generation 与 source，展示时脱敏。typed continuation 与用户可见错误文案分离。

### 4.3 状态所有权与并发生命周期

| 状态 | 目标权威 owner | 并发规则 |
|---|---|---|
| 任务集合、关机准入 | TaskSupervisor | 全局锁只做查找/登记/替换，取出每任务 handle 后立即释放；不得跨磁盘、网络、worker join。 |
| source、运行意图、状态转换、generation | 每任务 TaskControl | 同任务命令串行；初期可用每任务 mutex，无需立即引入 actor。异步 I/O 完成后验证 generation/操作身份，再发布结果。 |
| 网络执行及退出 | 每次运行 TorrentRuntime | 持有 worker JoinSet/关闭结果；所有生产子任务有可追踪 owner。控制命令不能被长网络操作永久阻塞。 |
| claims、availability、已验证库存、上传策略 | TorrentSharedState | 短锁做同步决策；network/disk I/O 在锁外；保持每 piece 独立提交锁。不会把每个 block 都送入一个全局串行 actor。 |
| outstanding requests、choke、Fast ledger、已公告库存 | PeerSession | 单连接拥有；完成/lagged 通知触发从权威库存按差异补 Have，写成功才记账，超级做种仍受控。 |
| TCP/uTP 路由、DHT 节点、LSD socket | NetworkServices 与 lease | 任务/采集器/手动 DHT 独立持租约；停止采集不能停止其他使用者；route 释放必须校验 owner/generation。 |
| uTP 协议状态 / WebRTC close | 各传输 driver/关闭 worker | 保留双向 I/O 与固定重传期限；WebRTC 32 个连接全生命周期配额、30 秒协商期限，关闭完成后释放配额。 |
| SQLite connection / checkpoint writer | 各仓储 writer | 沿用 blocking worker 和事务边界；同任务写串行，跨任务共享文件仍须文件级锁。任务 actor 不能替代全局 manifest 的写锁。 |
| task/peer 快照 | 控制与数据 owner 发布只读投影 | 初期保持当前按请求取样，随后可逐步 watch 化；迟到快照携带 generation 丢弃。多任务列表是采样集合，不承诺全局同一时刻事务快照。 |

推荐锁顺序不是给现有代码直接重排：先确认 global registry 只返回 handle，再统一 per-task control → 局部同步状态；禁止拿着 torrent shared lock 等 control、仓储或 session。文件 reservation/manifest writer 属于独立存储协议，先取不可变操作快照再执行。拆锁后必须用代际检查弥补原全局锁所提供的串行性，不能简单提前 `drop(tasks)`。

队列策略必须逐条保留：控制命令有界且必须回应成功/失败；peer/DHT 候选有界且去重；DHT 观察可丢弃并计数；UDP 每协议 256 项队列满则丢该协议包，不能反压另一协议；完整库存通知可丢增量，但必须有 snapshot 兜底。强一致的取消和持久化完成不应复用可丢失 telemetry 通道。

```mermaid
sequenceDiagram
  participant API as HTTP/CLI
  participant S as TaskSupervisor
  participant C as TaskControl
  participant Store as Intent/Checkpoint Store
  participant R as TorrentRuntime
  API->>S: stop(id, UserStopped)
  S->>C: 取 handle 后释放全局锁
  C->>Store: 保存暂停意图
  Store-->>C: DurableAck 或错误
  C->>R: 取消本 generation
  C-->>API: StopReceipt
  R->>R: 结束会话 / 收回 partial / 注销 route
  R->>Store: 保存必要 partial 与 checkpoint
  Store-->>R: 最终结果
  R-->>C: RunFinished(generation, result)
  C->>C: 核验代际后发布终态
```

服务整体关闭有不同的优先级：先准入屏障和全部 cancel，再等待慢存储。保持当前 `stop_all_for_service_shutdown` 的批量语义；不能把上图用户 Stop 顺序逐项串行套到关机。

## 5. 持久化一致性与已有数据

### 5.1 现有记录的权威性

| 数据 | 位置/实现 | 恢复作用与迁移要求 |
|---|---|---|
| pending source、retry 状态 | `.rbittorrent/pending-tasks.json` / PendingTaskStore | metadata 前权威任务记录；保存原始 source 与 x.pe，可能含凭据；损坏须报错，不静默清空。 |
| 用户暂停意图 | `.rbittorrent/task-stop-reasons.json` | `user_stopped` 优先于自动恢复；缺失不再自动视作手动暂停。 |
| 受管上传来源 | `.rbittorrent/managed-sources.json` 与 `uploads/` | 相对路径登记、严格身份核验；登记回滚必须 compare-and-restore，启动孤儿清理不得误删 pending 引用文件。 |
| v1/hybrid 进度 | `files.json`、任务 sidecar、可选 split checkpoint 的 metadata blob | 即使不在 managed sources 中也可能是合法已解析任务；旧格式必须继续可读。 |
| 纯 v2 进度 | `.rbittorrent/<id>.v2.json` | 独立布局和恢复重验；完整恢复来源规则按当前入口建立 fixture，不能假设与 v1 manifest 枚举完全相同。 |
| payload 与 partial | 实际下载布局；`partial-pieces/<SHA256(task-id)>/` | payload 才是重验依据；partial 只含可验证完整 block，不标记 verified，需最终整片校验。 |
| metadata 与 peer cache | RuntimeDataManager 的 metadata/peers 路径、v2 metadata/piece-layer cache | 恢复提示或准备输入，不是任务存在性的唯一证据；握手成功时间与 verified supplier 时间分开。 |
| metadata/download sweep | `<hash>.metadata-sweep.sqlite` / `<id>.download-sweep.sqlite` | 保存遍历顺序、失败历史、scope；不以 4096 淘汰磁盘候选。重启释放在途标记而非重置遍历。 |
| DHT / Tracker 提示 | routing snapshot、`trackers.json`、公共列表设置 | 路由提示须重验；private 与公共候选隔离；不能从缓存扫描“复活任务”。 |
| Discovery 目录 | `.rbittorrent/discovery.sqlite` | SQLite 自身事务；ready、private excluded 与未解析过期策略分开。与下载 payload/任务记录不是一个事务域。 |
| 认证 / Web 后台目录 | Rust AuthState 的持久化凭据；Web `RBITTORRENT_BACKENDS_FILE` | 生命周期分别归 service 与 Web；部署/回滚不得用下载状态或目录数据库替换它们。 |

表中路径相对下载根目录（Web 后台目录除外）；具体文件名/格式应由当前仓储路径函数决定，不在新上层模块重复拼接。

### 5.2 分阶段建立一致性协议

**第一阶段保持格式不变。** 把现有 Add/Upload/Remove/Restore 的完整顺序收拢为 Application 用例，仓储封装仍调用现有代码。明确每步的 durable acknowledgement 与补偿，优先建立故障注入测试，而不是先换数据库。

| 操作 | 必须明确的提交点 | 失败/崩溃后的要求 |
|---|---|---|
| 注册 | pending 保存与运行意图持久化 | 成功前不启动 worker；恢复旧 pending 或保留可见 Failed，不能失去上传来源。 |
| metadata→下载交接 | 身份/private 验证、供应者保留、metadata 保存、真实任务接管、pending 删除 | 保留同一取消意图；旧 worker 不能复活已停任务；重复接管须幂等。 |
| 片提交 | hash → payload flush/sync → verified → checkpoint | checkpoint 失败不伪造 durable success；重启重验 payload。运行期完成位并集/计数最大值合并与恢复精确清位必须分开。 |
| 用户暂停 | `user_stopped` 已可靠保存 | 未成功保存不能报告暂停已可靠接受；成功后不得被迟到 restart 清除。 |
| 删除 | payload 删除策略、来源和 checkpoint 清理、内存移除 | 中途失败保留可见可重试结果；旧 checkpoint writer 不得复活被删记录；默认保留 payload。 |

单个原子 rename 不等于多文件事务，也不自动意味着每种断电场景都满足一致性。现有 writer 的目录同步与权限规则并不应靠名字推断；抽取通用 atomic-write helper 前，要逐一对照 pending/stop/checkpoint/registry 的实际 durability 要求，避免统一时降低保证。

**只有跨记录故障测试仍暴露无法解释的中间态时，再考虑第二阶段任务目录/journal。** 可新增带版本的 intent/handoff/removal 记录，让旧文件先继续承担 payload checkpoint 权威；启动按可重复恢复流程完成或补偿。再往后才评估把 task source、run intent、stop reason 合到同一 SQLite 事务。payload 文件与数据库仍不是跨介质原子事务，不能宣称换 SQLite 后问题自然消失。

迁移方案不得双写后就宣称两份都权威。新增格式必须规定唯一权威、幂等迁移版本、校验、损坏处理和旧版本可读性。若旧二进制无法读取新状态，回滚必须使用停写时保存的完整一致备份；回退备份可能丢失迁移后的任务操作，payload 要重验。结构性切片应尽量避免走到这一高成本阶段。

## 6. 现状到目标的迁移路线

相对工作量是设计估计，不是已承诺排期：S≈1–2 个工程日，M≈3–5 日，L≈1–2 周，XL 应继续拆分；含定向测试与 review，不含生产观察和完整协议实战。每行是一个阶段，M/L 阶段还必须分成独立提交，不能一次合并全表。

| 顺序 | 现状 → 目标、主要收益 | 成本与风险 | 兼容/验证门槛 | 回滚 |
|---|---|---|---|---|
| 1 | session 内采样器 → `peer/transfer_rate.rs`；telemetry 不再反向依赖会话大文件 | S / 低；边界清晰、收益有限 | 原算法和 visibility 保持；既有加权/衰减/防重复计数与 peer telemetry 用例全通过 | 单独撤销结构提交，无数据迁移 |
| 2 | SourceType/共享身份、URL 脱敏等高层通用定义 → 小领域/策略模块；一次只移一组 | S/组 / 低；注意 pub 路径和 serde | re-export 保持外部路径；序列化 golden fixture、脱敏边界；不改变 ID 或错误文案 | 单组撤回，旧路径兼容 |
| 3 | 上传/恢复/删除协调散在 HTTP 与 AppState → Application 用例，先只迁移上传注册 | M/用例 / 中；保留补偿及锁顺序 | API 状态码/DTO、上传限制、并发重复来源、pending 保存失败与补偿失败、冷恢复 fixture | handler 切回旧用例；同一 writer，禁止同时运行两实现 |
| 4 | 全局 tasks 锁覆盖慢 I/O → TaskHandle 与每任务控制，先迁移 pending 手动 peer 保存 | M/路径，整体 L+ / 高；代际与取消竞态 | 暂停/restart/add-peer 交错、慢存储不阻塞其他任务、旧完成结果拒绝、停机屏障、进程恢复测试 | 按路径切回旧串行控制；保持磁盘格式 |
| 5 | prepare 的 String 控制错误及两入口装配 → typed PrepareOutcome / 共享准备服务 | M–L / 中高；cleanup 与交接复杂 | continuation 不增加 attempt，真实整遍失败退避，private 确认、Tracker Stopped、CLI Ctrl-C，v1/hybrid/v2 分别验证 | 保留旧公开 wrapper；内部一条路径逐步替换 |
| 6 | Manager/listener 与 Collector 直接依赖 → NetworkServices 租约、窄 DiscoveryPolicySnapshot | M / 中高；端口与 owner 生命周期 | 同端口 IPv4/IPv6 KRPC/uTP、TCP 冲突不回退、采集 stop/restart、手动 DHT 保活、端口释放 | 保留原服务装配选项；不能同时 bind 两套 listener |
| 7 | v1/v2 session 重复 → 共享窄策略与 PieceCommitter；先统一单项上传或库存辅助操作 | L，按功能继续拆 / 高；时序最敏感 | wire trace、Fast/Reject、endgame/lagged、超级做种、partial、背压、短写/哈希失败，版本矩阵覆盖 | 单功能撤回；不用长期双循环 feature flag 形成四套逻辑 |
| 8 | RuntimeDataManager 多种仓储 → Payload/Checkpoint/Cache 仓储边界 | L / 高；跨文件与路径安全 | 旧 checkpoint round-trip、重验清位、并发合并、Remove 竞态、symlink/reservation、故障注入 | 先保持原 codec/路径，逐仓储撤回；格式变更另立项目 |
| 9 | Web 分散轮询 → 小请求生命周期 helper 与集中 DTO 契约 | M / 中；交互状态易回归 | 现有前端测试、生产代理测试、真实点击/回车、切后台/401/断连/迟到响应、保留表单和详情 | 独立 Web 构建回滚，不要求 API 同步升级 |

收益优先级：F1/F2/F4 的长期收益最高；先用第 1 步建立“等价结构变化”的交付范式，再切入第 3–4 步的控制边界。第 2 步不必清空所有小耦合才允许第 3 步。第 7–8 步只能在故障测试具备后推进。任务数据库统一、统一全部 v1/v2 循环、拆 crate 和 push telemetry 均非当前必要前置。

## 7. 第一个最小切片的具体验收设计

**目标：** 把 `RATE_WINDOW_COUNT`、`TransferRateSampler` 及其纯算法测试移到 `src/peer/transfer_rate.rs`，`session.rs` 与 `telemetry.rs` 改为引用该模块，`peer/mod.rs` 增加私有声明。不移动 task 状态、wire loop、进程计数或 snapshot 采样调用点，不新增公开 API，不增加后台 timer。

为什么这一边界成立：算法只依赖时间、累计计数和有限秒桶；会话与展示都消费它，却不应让展示模块导入整个会话实现。保持 `pub(super)` 等最小可见性，测试迁入新模块后仍可直接检验时间桶边界，无需为了测试公开字段。

推荐测试顺序：

1. 先运行现有 `transfer_rate_sampler_uses_rolling_window_and_does_not_double_count_reads`、四个 `payload_rate*` 用例以及 `peer_rates_are_payload_only_poll_independent_and_expire`，确认当前基线；本报告没有执行这些测试。
2. 移动类型、常量与算法测试；保留实际会话接收 payload/上传成功后记账的集成测试位置。对输入事件序列 `(time, downloaded, uploaded)`，逐步比较迁移前后输出，而非只看最终速度。
3. 必须保留五个**完整**一秒桶，旧到新权重 1/2/3/4/5，固定除以 15，缺失按零、首秒初始值、当前未完成秒不参与；静默最迟六秒归零，piece commit 不重复计速，轮询不改变时间与累计量。
4. 用非均匀五秒流量、burst 后静默、同一时刻重复读取、没有 wire 计数的累计 fallback、上下行独立和大计数边界覆盖算法。优先复用已有断言，不写只证明 import 改名成功的测试。
5. `cargo fmt --check`、定向 `cargo test --lib payload_rate` / `cargo test --lib transfer_rate_sampler` / `cargo test --lib peer_rates`，再做严格 Clippy；准备分支收尾时才跑完整默认回归与集成测试。若全库既有格式问题出现，单列并保持本步范围。

验收成果应是“一项依赖方向被修正、所有可观察速度相同”，而不是“更快”。无需公网下载或生产部署证明这个纯结构切片；若出现 wire、checkpoint、DTO 差异就说明切片越界，应缩回。

## 8. 后续高风险步骤如何证明正确

| 变化面 | 现有测试锚点 | 必须补足/保留的证据 |
|---|---|---|
| task control 与恢复 | [service_restart_recovery_test](../tests/service_restart_recovery_test.rs)、[Manager checkpoint 等待测试](../src/task_manager.rs#L3144) | 取消前/后落盘、完成后关闭 watch、旧 generation 迟到、登记期间 SIGTERM、SIGKILL 后手动暂停保留；注入存储阻塞证明其他任务还能读写。 |
| 多任务与路由 | [multi_torrent_download_test](../tests/multi_torrent_download_test.rs)、[peer_port_binding_test](../tests/peer_port_binding_test.rs)、[udp_port_sharing_test](../tests/udp_port_sharing_test.rs) | 相同/不同端口、v4/v6、route 注册失败释放、Collector 与下载独立关闭；不能只以 health 200 证明 owner 正确。 |
| transport/session | [peer_transport_test](../tests/peer_transport_test.rs)、[bep29_stream_soak_test](../tests/bep29_stream_soak_test.rs)、[库存回归](../src/peer/session.rs#L18817) | 双向背压、丢 DATA/ACK/FIN、partial write、shutdown/drop、握手时库存变化与 lagged；保护所有 Fast/超级做种限制。 |
| 版本与布局 | [bep03_end_to_end_test](../tests/bep03_end_to_end_test.rs)、[multi_file_test](../tests/multi_file_test.rs)、[bep47_end_to_end_test](../tests/bep47_end_to_end_test.rs)、runner/session v2 本地 fixtures | v1/hybrid/纯 v2 的多文件、末片、padding、空文件、双哈希/Merkle、恢复失败，入站/出站分别验证。公网 v2 ignored 测试不能替代确定性 fixture。 |
| 存储一致性 | file_manager、pending_task_store、task_stop_store、partial_store、durable_candidates 的模块测试 | 每个提交点前后失败；损坏 JSON/SQLite 不覆盖；旧格式可读；payload 与 checkpoint 独立核对；并发 Remove 不复活。 |
| Web/API | [Web package scripts](../web/package.json)、[生产代理测试](../web/scripts/test-production.mjs)、[smoke](../tools/web-service-smoke.sh) | 单测、lint/typecheck/build、实际生产代理和用户点击路径；后台隔离、未知后台拒绝、401/断连、4 MiB、失败保留快照与 mutation pending。 |

每个有运行行为的迁移都采用“固定输入与错误注入 → 旧实现记录期望 → 新实现同场景比较”的方法；有 socket 的测试用隔离 loopback 和临时下载目录，端口占用就退出，不能终止已有服务。若 sandbox 禁止 socket，应明确区分权限失败与代码失败。

性能判断另行采样：记录每任务控制延迟、全局锁等待、checkpoint 等待、peer 活跃/供数/verified、停机各阶段时长。用同一 fixture 和负载比较 p50/p95 与内存上界；没有基线前不设虚构改善百分比。公网第三方互操作只用于传输或协议相关步骤的后续验收，需要当次授权与有界实验，不能用“连上了”代表有效供数或校验完成。

## 9. 协议、安全与部署不可退让的约束

1. **身份与协议：** hash、peer ID、wire payload 保持原始字节；保留原始 info 用于哈希。private 禁用公开 DHT/PEX/LSD/TEX/公共 Tracker 的既有策略、未知 metadata 的来源隐私门槛和 Tracker generation 身份范围不能放松。不能为了接口统一修改 ACK/FIN/RESET 或 Fast 严格性与既有有界容错。
2. **任务与数据：** 手动暂停优先、autoResumeInterrupted 总开关、缺失旧停止标记的兼容、pending 手动 x.pe 保存、真实 task ID、停止/重启的代际隔离必须保留。checkpoint 不是免校验承诺；不能扫描 cache 创造任务。
3. **文件：** 路径 reservation 跨 v1/hybrid/v2 共享；拒绝路径逃逸与非授权 symlink，保留 BEP 47 特殊布局。默认 Remove 不删文件，显式删除只作用于本任务安全路径，失败可重试；保留原子写、owner-only 和损坏报错规则。
4. **生命周期：** 暂停/服务停机/采集停止不是同一取消语义；任务必要落盘不新增内部强杀期限，HTTP/Collector 的五秒预算不能扩展为“整个服务五秒退出保证”。WebRTC 异步 close、uTP actor、DHT lease 与 Tracker Stopped 清理均需明确 owner。
5. **观测：** 握手、有效新 block、整片 verified 是不同证据；process traffic 不从 checkpoint 恢复、删除任务不清零、重启清零。保留既定五秒速度公式，未知客户端/库存保持未知，自报客户端不是身份验证。
6. **API 与 Web：** 保留 Host/认证、Content-Type、上传上限、脱敏、后端白名单、Bearer 隔离、no-store、导航和中英文行为。对 library 公开路径优先 re-export，对 API 字段采用兼容演进；本轮不设计新的用户交互。
7. **部署：** 沿用直接主机进程与 user-systemd、nvm/生产 Web 构建的既有运维方式。每次未来部署仍需核对实时服务、端口、任务 ID/进度/暂停、认证、ready 哈希和备份；源文档中的主机 PID/版本不能当作当前事实。API 停止可能联动 Web，切换/回滚后要核对双方状态。不得覆盖下载目录、认证、Web 后台目录或 Discovery 目录数据；同步目录库也不能替代任务备份。

## 10. 本轮交付与未解决问题

本轮已完成当前模块/数据流核查、依赖与锁作用域的具体定位、目标责任与接口设计、状态/存储一致性方案、迁移阶段与首个切片验收设计，并在协作指南和路线图中登记分析入口。仅做文档一致性、链接和 Git diff 检查；没有执行 Rust/Web 回归、bench、公网探针或部署。

尚需未来专项验证：全局锁实际等待比例；高并发 snapshot 成本；纯 v2 各种来源冷恢复矩阵；跨文件操作中断后的所有中间态；把重复会话操作抽取后是否保持相同时序。它们是设计决策的验证任务，不是本轮已确认的故障。

建议下一轮仅选择第 7 节的速度采样器结构切片，并按“先现有测试 → 等价移动 → 解释调用与所有权 → 定向验证”交付。完成之后再单独讨论上传用例或每任务控制迁移，不把本报告视为一次性实施授权。
