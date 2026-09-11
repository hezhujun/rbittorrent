# DHT 发现与种子目录

Web service 现在拥有独立于下载任务的常驻 DHT 节点。浏览器的 **Discovery** 区域展示本节点观察到的 hash；成功取得并验证 metadata 后才显示名称、大小和文件目录。只有点击 **Add download** 才注册下载任务。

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
6. 点击 Add download 时，以原始 `info` 和空 `nodes` 构造 trackerless metainfo，复用 service 受管上传源及 Manager 入口。它不是原始 `.torrent` 文件的完整副本，原始 Tracker、注释等外层字段无法由 BEP 9 恢复。

第一版仅补齐 v1。DHT 的 20 字节 key 也可能是 v2 的截断 SHA-256，不能直接标记为 v1；未解析记录只显示 hash。v2/hybrid metadata 补齐尚未提供。观察次数仅为本节点收到的事件数，不是全网下载量或做种数。

已知 private 任务的 hash 不进入采集；获取 metadata 后发现 `private=1` 会清除该目录条目的名称、文件和原始数据，并从 API 列表排除。未知 hash 在取得 metadata 前无法判断是否 private；此功能不改变现有下载任务的 private/DHT 隔离规则。

## 持久化与限制

数据库位于 `<download-directory>/.rbittorrent/discovery.sqlite`，与任务恢复文件独立。数据库文件为 owner-only，拒绝数据库 symlink，损坏数据库明确报错，不静默覆盖。使用单连接、阻塞线程和事务；不在 DHT actor 内执行 SQL。

- 观察事件环形队列：1024；消费者落后时计入 dropped。
- 目录：最多 10,000 条，达到上限拒绝新 hash，但已有条目仍可更新。第一版不自动淘汰已收录条目。
- metadata：单个最多 4 MiB，原始 metadata 合计最多 64 MiB；SQLite 另有 32,768-page 上限，默认 4 KiB page 对应 128 MiB 数据库。
- 4 个 hash job，每个最多 2 个 metadata 连接，全局最多 8 个；每个 hash 总预算 30 秒。
- 公告 peer 提示仅在内存保留，10 分钟过期，每个 hash 最多 8 项。查询结果去重/过滤后最多尝试 32 项。
- DHT peer store 每个 hash 最多 64 个 peer、最多 4096 个 hash、最多 65,536 个公告地址；过期公告定期清理。
- 失败重试间隔 60/120/240/480/960/1920/3600 秒，随后每小时重试。重启时遗留 fetching 回到 pending。

Pause collection 持久化设置，并在下一次调度检查（最多约一秒）停止采集。DHT 仍处理协议请求和维护路由；暂停后新观察不写目录。Ctrl-C 取消采集并保存状态，下载任务继续按既有 service shutdown 流程收尾，最后停止 DHT。

## API

| 方法 | 路径 | 用途 |
|---|---|---|
| GET | `/api/v1/discovery?q=...&offset=0` | 搜索、分页，每页 50 项 |
| GET | `/api/v1/discovery/{hash}?file_offset=0` | 条目及每页 100 个文件 |
| GET | `/api/v1/discovery/status` | 开关、UDP 地址、活动 job、丢弃数、错误 |
| PUT | `/api/v1/discovery/status` | JSON `{"enabled":false}` 暂停/恢复 |
| POST | `/api/v1/discovery/nodes` | 运行时验证并添加 DHT 节点 |
| POST | `/api/v1/discovery/{hash}/download` | JSON `{}`，注册真实下载任务 |

API 保留 loopback Host 校验，修改请求必须为 JSON。前端验证响应形状；每轮读取完成后五秒再刷新，失败保留最后一次快照并禁用 mutation，恢复后自动替换。文件详情按需读取，不随每轮列表轮询展开请求。

## 验证

定向测试覆盖 token/端口语义、IPv4/IPv6 生产观察、真实 TCP metadata、哈希/大小限制、private 排除、去重/搜索、数据库权限/损坏/容量、重试恢复、暂停、关闭端口释放和 Manager 添加。

`tools/web-service-smoke.sh` 增加发现页面锚点、真实代理列表、暂停及重启后设置保留检查。该脚本仍固定使用 3000/5173，端口已占用时明确拒绝运行。

本轮完整串行 Rust 回归：1440 通过、8 个外部/公网用例 ignored；严格全目标 Clippy 通过。Web 测试、lint、TypeScript 检查与生产构建通过。标准代理 smoke 因既有 5173 listener 安全退出，随后在临时前端副本及 3187/5187 独立端口执行同样脚本通过，没有停止或复用既有开发服务。没有进行公网收录量/覆盖率评估。
