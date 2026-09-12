# DHT 发现与种子目录

Web service 的采集功能默认关闭；没有下载任务且没有启用采集时，不创建 DHT/LSD 网络服务。下载任务可以按自身发现规则惰性启动这些基础服务，采集器开启后复用同一服务。已有目录仍可读取；成功取得并验证 metadata 后才显示名称、大小和文件目录。只有点击 **Add download** 才注册下载任务。

## 采集开关

Web 配置 Collection sources 后，点击 Start collector。五个来源开关首次全部 false，保存在 SQLite 的独立设置表中；旧数据库 enabled=true 不会触发冷启动嗅探。只有显式 `--enable-discovery` 才随 service 启动采集器。`--dht-listen` 和 bootstrap 参数仅配置地址，不隐式启用。

| 开关 | 行为 |
|---|---|
| `dhtSniff` | 记录 DHT 观察，允许 metadata job 查询 DHT peers |
| `metadataFetch` | 领取有界任务，通过 peer 获取并校验 metadata |
| `lsd` | 订阅共享 IPv4 LSD 服务的公告；使用来源 IP 和公告 Port，不将观察到的 hash 加入下载公告集合 |
| `pex` | 接收当前 hash 的 PEX 候选，最多两轮、每阶段累计 32 个 endpoint |
| `publicTracker` | 仅 Manager 已解析为公开 v1/hybrid 的 hash 可回退当前公共 Tracker 设置；未知、pending 和 private 禁止 |

公共 Tracker 使用有界普通 announce（不发送 Started/Completed）：最多 16 个 endpoint、4 并发、单 endpoint 3 秒、整体 5 秒。首个包含有效 peer 的响应获胜；所有来源仍受每 hash 30 秒预算约束。域名由统一 connector 解析。Tracker 不扩大未知 hash 的发现范围，LSD 只适用于可达组播网络。

来源变更只停止并重启采集 worker，保留共享 DHT 节点、node ID 和路由表；保留已验证目录，重排 fetching。Stop collector 释放采集订阅和服务句柄，下载任务仍使用时不停止 DHT/LSD。最后一个使用者退出后关闭基础服务。目录仍提供搜索、详情和 Add download。

共享入口使用弱引用缓存，不因为 Manager 常驻而空占 DHT/LSD socket。DHT bootstrap 属于共享节点，不属于采集 worker；LSD 每个地址族只解析一份数据报，分别交给按 hash 注册的下载 router 和有界采集广播。采集订阅不会触发公告。下载端口由实际 peer listener 提供，采集先启动时也不会伪造 peer 监听端口。固定 DHT 端口从普通 peer TCP/uTP 的候选端口中排除；显式传入共享 UDP runtime 的原有路径仍保留。

开启 master 但关闭全部来源时，只持有 DHT 节点，不记录 hash、不连接 metadata peer。Stop collector 解除这份持有；实际端口是否关闭取决于是否还有其他使用者。状态 API 中 enabled 和 udpAddress 描述采集器的挂接状态，不代表下载服务整体是否联网。

## 启动

```sh
cargo run --bin rbittorrent-service -- \
  --download-directory ./download \
  --dht-listen 0.0.0.0:6881
```

HTTP 继续默认监听 `127.0.0.1:3000`，开发 Web 使用 `127.0.0.1:5173`。`--dht-listen` 控制独立的 IPv4 UDP 地址；默认 `0.0.0.0:0`，由系统分配端口。服务同时尝试在同端口启动 IPv6-only UDP socket；IPv6 不可用时继续 IPv4，页面显示实际启动的地址。指定 IPv4 loopback 时，IPv6 也只监听 loopback。

需要稳定入站端口时显式指定 `6881`，并让路由器/防火墙允许该 UDP 端口入站。此功能不会自动配置 NAT 映射。不能收到公网入站查询时，空目录是可能的正常结果，不能由此推断网络上没有种子。

默认复用项目已有的三项公网 bootstrap 地址。可以重复传入 `--dht-bootstrap host:port` 替换默认列表；本地 fixture 使用 `--dht-bootstrap 127.0.0.1:9000`。Bootstrap 在后台有界运行，失败五分钟后重试，HTTP 启动不等待公网。

## 运行中添加节点

在 Web **Discovery → Add DHT node** 输入 `IP:UDP端口`、`[IPv6]:UDP端口` 或 `hostname:UDP端口`，点击 **Add node**。无需重启，也无需填写 node ID；服务器发送 `find_node` 获取其真实 ID，并确认节点已被路由表保留后显示成功。暂停 metadata 采集时也可以添加节点。

此操作只作用于当前运行的 DHT 路由表，不保存为启动 bootstrap 配置。重启后需要重新添加，或使用 `--dht-bootstrap` 配置启动候选。

API：`POST /api/v1/discovery/nodes`，要求 JSON `{"address":"host.example:6881"}`；成功返回 200 和 `{"address":"实际IP:端口","nodeId":"40位hex"}`。节点已存在时验证并更新，不重复插入。不响应、无法解析、未被路由表接纳或 DHT 停止时返回结构化错误。健康 bucket 已满或输入本机节点时不会虚报添加成功。

DNS 与协议验证合计最多 8 秒，每个域名至多尝试 4 个去重后的可用地址，全服务至多并发 4 次手动添加，超过返回 429。IPv6 runtime 不可用时跳过 IPv6 结果；零端口、未指定地址、广播、多播以及 URL/凭据输入会被拒绝。节点响应中的其他未验证地址不会被本入口直接加入路由表。

## 数据流和协议边界

1. `src/dht/runtime.rs` 在生产 IPv4/IPv6 收包路径发布有界观察事件。
2. `get_peers` 的 `info_hash` 只是 20 个原始字节，不代表查询者有文件。其 UDP 来源地址不会作为 metadata peer。
3. `announce_peer` 必须通过 token 校验；`implied_port=true` 使用 UDP 来源端口，否则使用公告中的 `port`。
4. `src/discovery/worker.rs` 先尝试有效公告 peer，失败后执行 DHT 查询。复用 `OutboundPeerConnector` 的 uTP 优先/TCP 回退及现有 BEP 9 下载逻辑。采集器不会调用 DHT announce，也不会创建 payload 文件。
5. `src/discovery/store.rs` 通过 SQLite 事务去重、保存重试状态和已验证 metadata。原始 `info` 完整保存，不重新编码后计算 hash。
6. 点击 Add download 时，v1 以原始 `info` 和空 `nodes` 构造 trackerless metainfo，复用 service 受管上传源及 Manager 入口；v2/hybrid 以完整身份构造 magnet，交由相同 Manager 下载流程补齐并验证 piece layers。目录中的 `info` 不是原始 `.torrent` 文件的完整副本，原始 Tracker、注释等外层字段无法由 BEP 9 恢复。

支持 v1、v2 和 hybrid 的 info 元数据采集。DHT/LSD 的 20 字节标识保持 `unknown`，取得原始 info 后按实际版本验证 SHA-1 或 SHA-256 前缀；完整 v2 标识必须匹配全部 32 字节。v2 文件目录使用既有 skeleton 解析，hybrid 还验证 v1/v2 文件布局一致。纯 v2 以 64 位 hex 的完整 SHA-256 为目录身份，hybrid 以 v1 SHA-1 为目录身份并关联完整 v2 SHA-256；两个 wire 标识通过事务合并，旧标识可继续查询，避免重复展示和再次采集。旧 v1 数据库自动升级，保留目录与设置。

`ready` 表示 info 字节哈希及文件目录已经验证，不表示取得完整 v2 `.torrent`：piece layers 不属于 `ut_metadata`，只在显式下载时由既有 magnet 流程继续获取与验证。观察次数仅为本节点收到的事件数，不是全网下载量或做种数。

已知 private 任务的 hash 不进入采集；获取 metadata 后发现 `private=1` 会清除该目录条目的名称、文件和原始数据，并从 API 列表排除。未知 hash 在取得 metadata 前无法判断是否 private；此功能不改变现有下载任务的 private/DHT 隔离规则。

## 持久化与限制

数据库位于 `<download-directory>/.rbittorrent/discovery.sqlite`，与任务恢复文件独立。数据库文件为 owner-only，拒绝数据库 symlink，损坏数据库明确报错，不静默覆盖。使用单连接、阻塞线程和事务；不在 DHT actor 内执行 SQL。

- 观察事件环形队列：1024；消费者落后时计入 dropped。
- 目录：不限制记录条数或持久化待处理队列数量。内存中的公告 peer 缓存独立限制为 10,000 个 hash，不限制数据库接收新 hash。
- metadata：`maxMetadataBytes` 默认 4 MiB，可配置为 1 byte 至 256 MiB；这是单份不可信网络输入的安全限制，不是记录数上限。网络接收和存储验证使用同一个配置。
- `metadataStorageBytes` 默认 `null`（不设应用层总量配额），可选正整数，统计原始 info 字节总量，不代表整个数据库占用。取消旧 64 MiB 总量及 128 MiB SQLite 应用限制，实际容量仍受文件系统和 SQLite 本身限制。
- 显式配额不足时保留既有记录并暂停 metadata 领取，API/Web 显示错误；暂停原因持久化，重启不会反复拉取同一批数据。调大或取消配额并保存设置后继续；仍不足则再次暂停。不自动删除已完成元数据。磁盘 I/O 错误同样停止本轮 worker 领取，修复后显式重启采集或保存设置恢复。
- `failedRetentionDays` 默认 `null`（保留失败记录），可选正整数天数。每小时仅删除最后观察时间已超过保留期的 `retry_wait` 条目，不删除 pending、fetching、ready 或 private 排除记录。
- 4 个 hash job，每个最多 2 个 metadata 连接，全局最多 8 个；每个 hash 总预算 30 秒。
- 公告 peer 提示仅在内存保留，10 分钟过期，每个 hash 最多 8 项。查询结果去重/过滤后最多尝试 32 项。
- DHT peer store 每个 hash 最多 64 个 peer、最多 4096 个 hash、最多 65,536 个公告地址；过期公告定期清理。
- 失败重试间隔 60/120/240/480/960/1920/3600 秒，随后每小时重试。重启时遗留 fetching 回到 pending。

Stop collector 停止采集并释放自己的订阅；共享网络资源按剩余使用者决定是否关闭。Ctrl-C 先停止采集，再按既有 service shutdown 流程结束下载任务，最终释放共享节点。

## API

| 方法 | 路径 | 用途 |
|---|---|---|
| GET | `/api/v1/discovery?q=...&offset=0` | 搜索、分页，每页 50 项 |
| GET | `/api/v1/discovery/{hash}?file_offset=0` | 条目及每页 100 个文件 |
| GET | `/api/v1/discovery/status` | 开关、UDP 地址、活动 job、丢弃数、错误 |
| PUT | `/api/v1/discovery/status` | JSON `{"enabled":false}` 完整停止/启动，兼容旧入口 |
| GET | `/api/v1/collector/status` | 与 discovery/status 相同 |
| GET/PUT | `/api/v1/settings/collector` | 读取/替换来源开关、单份上限、可选存储配额和失败保留期 |
| POST | `/api/v1/collector/start` | JSON `{}`，幂等启动 |
| POST | `/api/v1/collector/stop` | JSON `{}`，幂等停止采集并释放其订阅 |
| POST | `/api/v1/discovery/nodes` | 运行时验证并添加 DHT 节点 |
| POST | `/api/v1/discovery/{hash}/download` | JSON `{}`，注册真实下载任务 |

API 保留 loopback Host 校验，修改请求必须为 JSON。前端验证响应形状；每轮读取完成后五秒再刷新，失败保留最后一次快照并禁用 mutation，恢复后自动替换。文件详情按需读取，不随每轮列表轮询展开请求。

目录条目新增 `version`（unknown/v1/v2/hybrid）、可空 `v1Hash` 和 `v2Hash`。ID 接受 40/64 位小写 hex；别名详情返回 canonical ID。设置 PUT 替换完整配置，省略字段使用默认值；无效设置拒绝且不覆盖原配置。Web 的 Collection storage 提供数值输入、无限存储和失败记录保留开关。

## 验证

容量与 v2 适配收尾：完整串行 Rust 回归 1490 通过、0 失败、8 ignored；全目标严格 Clippy 通过。新增本地测试覆盖旧库迁移、超过旧容量、配额暂停/恢复、保留期、完整 v2 身份与 hybrid 合并，以及真实 TCP 元数据获取。Web 82 项测试、lint、typecheck、生产 build 通过，本地代理确认采集关闭、默认不限存储。未部署 VPS，未运行公网覆盖率测试。

定向测试覆盖 token/端口语义、IPv4/IPv6 生产观察、真实 TCP metadata、哈希/大小限制、private 排除、去重/搜索、数据库权限/损坏/容量、重试恢复、暂停、关闭端口释放和 Manager 添加。

`tools/web-service-smoke.sh` 增加发现页面锚点、真实代理列表、暂停及重启后设置保留检查。该脚本仍固定使用 3000/5173，端口已占用时明确拒绝运行。

初版历史验证：完整串行 Rust 回归 1440 通过、8 个外部/公网用例 ignored；严格全目标 Clippy 通过。Web 测试、lint、TypeScript 检查与生产构建通过。标准代理 smoke 因既有 5173 listener 安全退出，随后在临时前端副本及 3187/5187 独立端口执行同样脚本通过，没有停止或复用既有开发服务。没有进行公网收录量/覆盖率评估。
