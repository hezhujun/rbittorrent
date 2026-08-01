# rbittorrent 学习路线与当前状态

更新时间：2026-07-19

## 分支约定

- BEP 03 的完成基线保存在 `bep03` 分支，提交为 `88ec495`。
- 后续每个新 BEP 都先从合适的已验证基线创建独立分支，再开始写测试和实现。
- BEP 分支统一使用 `bepNN` 命名，例如 `bep20`、`bep23`；不同 BEP 的代码不混在同一开发分支中。

## 当前代码盘点

### 已有实现

- bencode：整数、字节串、列表、字典的编码/解码，以及定位顶层字典 value 原始区间。
- metainfo：单文件/多文件 torrent 的解析和生成、piece SHA-1 计算。
- HTTP tracker：请求参数模型、请求发送、非紧凑 peer 列表响应的部分解析。
- 文件管理：下载任务持久化、piece 到文件区间映射、piece 的读写骨架。
- 测试基线：`cargo test` 当前为 463 个测试通过。
- 格式基线：`cargo fmt --check` 当前通过。

### BEP 03 尚未完成

- metainfo 对原始字节和文本的处理需要校正；torrent 内 UTF-8 文本不是 URL 编码文本。
- HTTP tracker 查询的二进制参数可能发生重复 percent-encoding，需要用测试确认并修正。
- tracker 失败字段应为 `failure reason`；响应还缺少必要的健壮性校验。
- peer wire protocol 尚未实现：握手、长度前缀消息、消息编解码、连接状态。
- 下载流程尚未实现：peer 连接、bitfield/have、interest/choke、block request、piece 组装与 SHA-1 校验。
- 上传、cancel、keepalive、超时和基础 choking 行为尚未实现。
- 文件管理代码尚需在接入下载流程前做正确性测试，尤其是跨文件 piece、目录创建、完整写入。

## BEP 03 实现顺序

每项只在测试通过且学习者能解释数据流后标记完成。

- [x] 1. 收紧 bencode 解码规则，建立可信的协议解析基础。
  - [x] 拒绝整数前导零和负零。
  - [x] 拒绝顶层 bencode 值之后的尾随数据。
  - [x] 公开解析入口安全拒绝空输入。
  - [x] 拒绝未闭合列表和字典，且不发生越界 panic。
  - [x] 校验字典 key 的原始字节升序排列。
  - [x] 拒绝重复的字典 key，避免后值静默覆盖前值。
  - [x] 校验字符串长度格式、前导零和长度溢出。
  - [x] 校验整数只能包含可选负号和十进制数字。
  - [x] `location_value` 先严格验证完整输入，再定位原始 value 字节。
- [x] 2. 修正 metainfo 的字节/UTF-8 边界，并实现原始 info hash 计算。
  - [x] 从完整 torrent 的原始 `info` bencode 字节计算 SHA-1。
  - [x] 将 `name` 按严格 UTF-8 文本处理，不进行 URL 编解码。
  - [x] 将多文件 `path` 组件按严格 UTF-8 文本处理。
  - [x] 校验 `piece length` 必须为正整数。
  - [x] 校验单文件和多文件条目的长度不能为负数。
  - [x] 要求 `length` 与 `files` 恰好存在一个。
  - [x] 校验单文件和多文件的 piece 数量与总长度一致。
  - [x] 拒绝可能逃出下载目录的多文件 `path` 组件。
  - [x] 拒绝不安全的单文件名或多文件根目录 `name`。
  - [x] 移除 metainfo 协议解析路径中的 `unwrap`/`assert`。
  - [x] 将 `announce` 按严格 UTF-8 处理。
- [x] 3. 完成 HTTP tracker announce URL 构造与普通 peer 列表解析。
  - [x] `info_hash` 和 `peer_id` 只进行一次字节级 percent-encoding。
  - [x] 拒绝值为 0 的监听端口。
  - [x] 正确编码 started/completed/stopped，并在无事件时省略参数。
  - [x] 空 `ip` 不输出，非空 IP/DNS 文本由 URL 库编码。
  - [x] uploaded/downloaded/left 使用非负十进制 `u64` 输出。
  - [x] 使用 BEP 03 标准失败字段 `failure reason`。
  - [x] 使用严格 UTF-8 解析 tracker 失败文本。
  - [x] 要求成功响应的 `interval` 为正整数。
  - [x] 将普通 peer 字典的 `peer id` 按原始 20 字节解析和生成，不进行 URL 编解码。
  - [x] 使用严格 UTF-8 解析普通 peer 字典的 `ip` 文本。
  - [x] 要求普通 peer 字典的 `port` 在 1–65535 范围内。
  - [x] 严格解析普通 peer 字典列表，任一非字典或无效 peer 都拒绝整个响应。
  - [x] 将 HTTP GET 抽象为可注入的 `TrackerHttpClient`，为 mock 集成测试建立边界。
  - [x] 使用 mock HTTP 客户端覆盖 announce URL 构造与普通 peer 成功响应的完整集成场景。
- [x] 4. 实现 peer handshake 的纯编解码（暂不联网）。
  - [x] 按 BEP 03 固定 68 字节布局编码 handshake。
  - [x] 严格解码并校验 handshake 长度和协议标识。
- [x] 5. 实现 keepalive 和 0–8 号 peer 消息的纯编解码。
  - [x] 实现长度前缀为 0、无消息 ID 和 payload 的 keepalive 编解码。
  - [x] 实现 0–3 号无 payload 状态消息编解码。
  - [x] 实现 4 号 `have` 消息编解码。
  - [x] 实现 5 号 `bitfield` 原始字节编解码；未使用 bit 待结合 piece 总数校验。
  - [x] 实现 6 号 `request` 消息编解码。
  - [x] 实现 7 号 `piece` 消息编解码，block 保持原始字节。
  - [x] 实现 8 号 `cancel` 消息编解码。
- [x] 6. 建立单个 peer 连接的 choke/interested 状态机。
  - [x] 定义双方 choke/interested 状态及 BEP 03 初始值。
  - [x] 使用收到的 0–3 号消息更新远端 peer 状态。
  - [x] 使用本地发送的 0–3 号消息更新本客户端状态。
- [x] 7. 实现 bitfield/have 处理与最简单的顺序 piece 选择。
  - [x] 严格校验 bitfield 长度、bit 顺序和末尾未使用 bit，并建立远端 piece 状态。
  - [x] 使用 `have` 增量更新远端 piece 状态，并拒绝越界索引。
  - [x] 从远端拥有而本地缺少的 piece 中选择最小索引。
- [x] 8. 将 piece 切成 16 KiB block，完成 request/piece 的请求与组装。
  - [x] 将正长度 piece 切成连续的 16 KiB block，并正确缩短最后一块。
  - [x] 根据 piece 索引和实际 piece 长度生成连续的 `request` 消息。
  - [x] 按 `(piece_index, begin)` 接收并乱序组装 `piece` block，拒绝未请求、错误长度和重复 block。
- [x] 9. 校验 piece SHA-1，并正确写入单文件和跨文件存储。
  - [x] 计算完整 piece 的 SHA-1 并与 metainfo 的 20 字节 hash 比较。
  - [x] 提供验证后写入入口，hash 不匹配时不触碰磁盘。
  - [x] 验证单文件多 piece 按索引偏移乱序写入，并能完整读回。
  - [x] 创建多文件父目录，并验证跨文件 piece 的完整写入与读回。
  - [x] 使用 `read_exact` 读取完整 piece/chunk，截断文件返回 `UnexpectedEof`。
  - [x] 单文件和跨文件写入均使用 `write_all`，避免静默短写。
- [x] 10. 串起最小可用下载流程：torrent → tracker → peer → 文件。
  - [x] 根据 torrent 总长度、标准 piece 长度和索引计算实际 piece 长度。
  - [x] 根据 metainfo 和选中索引创建实际长度、预期 hash、request 列表与组装器。
  - [x] 下载计划仅在所有 block 收齐且 SHA-1 匹配后产出完整 piece。
  - [x] 验证写入成功后原子更新 piece 标记、downloaded、left 和下载状态，拒绝重复提交。
  - [x] 使用异步流完整收发 68 字节握手，支持 TCP 分段到达并拒绝截断握手。
  - [x] 按 4 字节长度前缀异步读取完整 peer 消息，支持分段到达、截断检测和可配置长度上限。
  - [x] 使用异步流完整写出 peer 消息 frame，在短写/背压下继续发送并传递连接错误。
  - [x] 用本地 mock peer 串联握手、info hash 校验、interested 和 unchoke 状态交换。
  - [x] 向本地 mock peer 发送单个 piece 的 block requests，乱序接收、组装并校验 piece 数据。
  - [x] 用本地 mock peer 串联握手、消息、piece 下载与文件写入，并验证完成状态。
  - [x] 将 tracker 的 `PeerInfo` 地址接入异步 TCP 连接，并覆盖本地连接成功和拒绝连接。
  - [x] 将 mock tracker 实际解析出的 `PeerInfo` 直接传入 TCP 连接入口并连接本地 peer。
- [ ] 11. 补齐上传、cancel、keepalive、超时、基础 choking 与统一 peer 会话。
  - [x] 等待 unchoke 和 piece block 时忽略 keepalive，并在 keepalive 后连接关闭时返回 EOF。
  - [x] 为 peer TCP 建连增加调用方可配置的超时，并返回标准 `TimedOut` I/O 错误。
  - [x] 为远端握手和 peer 消息读取增加可配置超时，keepalive 会刷新消息等待期限。
  - [x] 从已验证的本地 piece 读取 request 指定区间并生成 piece 上传响应，拒绝未验证和越界请求。
  - [x] 单次上传处理在 choking 时忽略 request，unchoke 后发送 piece 并更新 uploaded。
  - [x] 用待上传 FIFO 队列记录 request，并按完全匹配的 `(index, begin, length)` cancel 尚未发送的请求。
  - [x] 从 peer 流读取上传相关消息，更新状态并把 request/cancel 路由到待上传队列。
  - [x] unchoke 后调度并发送 FIFO 队首，成功才出队；choking 或失败时保留请求。
  - [x] 将消息读取和队首发送组成持续上传循环，peer 断开时正常结束并返回发送 block 数。
  - [x] 建立拥有 stream、PeerState 和上传队列的 `PeerSession`，由唯一 `receive_next` 读取并分发状态/request/cancel。
  - [x] 将单个活动 `PieceDownloadPlan` 接入 `PeerSession`，统一发送 request、分发 piece 并产出校验后的完整数据。
  - [x] 将上传队首写出迁入 `PeerSession`，使用会话私有 stream；本地 choke 成功写出后丢弃尚未发送的上传请求。
  - [x] 提供完成 TCP 建连和握手后直接返回 `PeerSession<TcpStream>` 的顶层入口，并校验握手 peer id 与 tracker 响应一致。
  - [x] 让顶层会话单次调度读取并分发一条入站消息，再尝试发送一个待上传请求。
  - [x] 增加持续运行的顶层会话循环；peer 正常断开时返回收包和上传 block 统计，超时等错误继续向上传递。
  - [x] 明确区分消息边界上的正常关闭与消息 frame 中途截断，只有前者会让会话循环正常退出。
  - [x] 在顶层会话中保留完成 piece 的索引，经 `FileManager` 再次校验后写盘并更新下载状态；写入失败时保留 piece。
  - [x] 将完成并成功落盘的 piece 数加入顶层会话统计，写盘失败不计数。
  - [x] 让会话按索引顺序从 `finished_pieces` 选择第一个未完成 piece，构造计划并启动下载。
  - [x] 把 peer 的 bitfield/have 可用性接入会话，只选择“peer 有且本地未完成”的 piece。
  - [x] 在一个 piece 落盘后自动选择并请求同一 peer 可提供的下一个 piece，完成或无可用 piece 时停止续选。
  - [x] peer 在活动下载期间发送 choke 时停止新请求；再次 unchoke 后仅重发缺失 block，空闲时则启动下一个可用 piece。
  - [x] 对照 BEP 03 原文审计 peer 会话边界并列出剩余协议行为。
  - [x] 本地发送 choke 成功后清空尚未写出的上传 request；写出失败时保留队列和原状态。
  - [x] 限制收到的 request block 长度不超过 BEP 03 的 16 KiB，非法请求不进入上传队列。
  - [x] 在入队边界拒绝零长度 request，使上传 block 合法范围统一为 1–16 KiB。
  - [x] 在统一会话中强制 bitfield 只能是第一条非 keepalive peer 消息。
  - [x] 让初始握手交换接受合法的“bitfield 后再 unchoke”，暂存原始 bitfield 并在配置 piece 数时校验应用。
  - [x] 根据 peer 可用且本地缺少的 piece 实时切换 interested/not interested，状态不变时不重复发送。
  - [x] 在 piece 校验并成功落盘后向 peer 发送 have；写盘失败时不宣告。
  - [x] TCP 建连入口在握手完成后立即返回，不把 peer 保持 choking 当成连接失败。
  - [x] 握手后按本地已校验 piece 状态发送 bitfield，并在没有任何 piece 时按 BEP 03 省略该消息。
  - [x] tracker 给出预期 peer id 时，在发送 bitfield/interested 前校验远端握手，不匹配则立即断开。
  - [x] 安全忽略 choke/unchoke 竞态产生的无活动下载计划 `piece`，不写盘也不中断连接。
  - [x] 活动下载期间忽略属于其他 piece 的迟到 block，同时保留当前 piece 的下载计划。
  - [x] 将合法的重复 block 作为幂等消息忽略，保留首次数据，并继续拒绝错误偏移或长度。
  - [x] 顶层建连在尚未获知 peer 可用 piece 时保持 not interested，收到 bitfield/have 后再按实际需求切换。
  - [x] 增加单-peer基础 choking 策略：peer interested 时 unchoke，not interested 时重新 choke。
  - [x] 发送侧强制 bitfield 只能作为第一条非 keepalive 消息，并继承建连阶段已发送消息的状态。
  - [x] 为已接受的入站 TCP 流完成对称握手、info hash 校验和本地 bitfield 发送，并返回远端握手身份。
  - [x] 从 `TcpListener` 接受单个入站连接，保留远端 socket 地址并升级为统一 peer 会话。
  - [x] 按候选端口顺序绑定 peer 监听器，仅在端口占用时回退到下一个候选。
  - [x] 入站连接先读取并校验远端 info hash，匹配后才回复本地握手和 bitfield。
  - [x] 将 peer 监听器实际绑定的非零端口写入 tracker announce 参数，避免宣告预设或零端口。
  - [x] 出站和入站握手均拒绝与本地相同的 peer id，避免客户端连接到自己。
  - [x] 将 tracker 成功响应的正 `interval` 转换为下一次定期 announce 延迟，拒绝失败或非法响应。
  - [x] 注入可测试的异步等待器，按上次成功 interval 等待后执行一次定期 reannounce。
  - [x] 建立 tracker 事件生命周期：started、首次完成时一次 completed、停止时 stopped，并跳过初始已完成任务的 completed。
  - [x] 定期 reannounce 使用请求副本并清空 event，避免重复发送 started/completed/stopped。
  - [x] 事件 announce 使用请求副本覆盖 event，发送后不污染基础的定期请求参数。
  - [x] 持续使用最新 interval 定期 reannounce，并在等待期间响应停止信号且不多发请求。
  - [x] 持续接受并完成入站 peer 握手，将每个会话立即交给 channel；收到停止信号后不再 accept。
  - [x] 增加共享 piece 认领表，避免多个 peer 重复选择同一 piece，并支持失败释放和完成确认。
  - [x] 将认领表接入 peer 的下载启动入口；多个会话选择不同 piece，启动失败时自动释放认领。
  - [x] 在共享认领会话中仅于 piece 校验并成功落盘后确认完成，随后发送 have 并通过认领表续选。
  - [x] 共享认领会话在断开或处理失败时释放活动 piece，使其他 peer 可以重试。
  - [x] 将共享认领会话拆成独立网络接收与短暂共享状态处理，避免未来把共享锁跨网络等待持有。
  - [x] 建立包含文件与认领表的共享下载状态，并让会话仅在处理已收到消息时持锁。
  - [x] 将 channel 交付的 peer 会话放入独立 Tokio task 并发运行，汇总每个远端的会话结果。
  - [x] 为多 peer 调度器增加正数并发上限，槽位满时等待已有会话退出后再启动排队会话。
  - [x] 为调度器和活跃会话接入统一停止信号，停止时释放活动 piece 认领并汇总退出结果。
  - [x] 用内部 channel 串联持续入站 accept 与多 peer 调度器，并由同一停止信号结束两侧。
  - [x] 用同一停止广播并发运行 tracker 定期 announce 与 peer 服务，任一侧结束时主动停止另一侧。
  - [x] 主动连接初始 tracker 响应中的 peers，将成功会话送入统一调度器，并记录单 peer 连接失败。
  - [x] 使用独立正数并发上限连接初始 tracker peers；槽位释放后启动下一项，停止时取消待连接任务。
  - [x] outbound peer 连接成功后立即通过共享 channel 交给会话调度器，不等待整个连接批次结束。
  - [x] 将统一会话 channel 改为按会话上限设置容量的有界 channel，以 backpressure 限制等待调度的已连接 peers。
  - [x] inbound/outbound 在 accept/connect 前预留 channel permit，容量满时不额外创建应用层 socket。
  - [x] 用独立的 inbound/outbound session semaphore 从建连前持有到会话结束；上限参数统一命名为 `max_inbound_sessions` 和 `max_outbound_sessions`，调度容量为两边上限之和。
- [x] 12. 用本地 mock tracker、TCP peer 和小型 metainfo fixture 完成 BEP 03 端到端下载测试。
- [x] 13. 增加 `rbittorrent <torrent-file> <download-directory>` 真实运行入口，接入原始 info hash、HTTP tracker、peer 监听和 BEP 03 生命周期。
- [x] 用 `tracing`、双输出 subscriber 和 non-blocking file appender，将结构化运行日志持久化到下载目录的 `rbittorrent.log`。
  - [x] 将 non-blocking appender guard 持有到顶层错误完成记录之后，确保启动和 tracker 失败也能落盘。
- [x] 每秒显示下载百分比、字节数、已验证 piece、上下行速度和 ETA，并将快照以 DEBUG 结构化日志持久化。
- [ ] 14. 用公开小型 torrent 完成首次真实网络下载，记录 tracker/peer 兼容性问题；当前需用 Ctrl-C 停止。
  - [x] 本地真实 tracker 实测发现二进制随机 peer id 被部分 tracker 经 UTF-8 往返扩长；改用 `-RB0001-` 加 12 个十六进制 ASCII 字符的固定 20 字节 peer id。
  - [x] 本地 WebTorrent seeder 实测发现生产建连入口未初始化远端 piece availability；出站和入站会话现在按 torrent piece 数返回即就绪。
  - [x] 独立 HTTP tracker 与 WebTorrent TCP seeder 实战完成 1 MiB、64 pieces 下载；全部 piece 校验通过，下载文件与源文件 SHA-256 一致。

## 后续 BEP 顺序（BEP 03 完成后）

以依赖关系和学习难度安排，而非按编号机械排序：

1. BEP 20（peer id 约定）、BEP 23（紧凑 peer 列表）
2. BEP 12（多 tracker）、BEP 15（UDP tracker）
3. BEP 10（扩展协议）、BEP 9（metadata/magnet）、BEP 11（PEX）、BEP 53（选择文件）
4. BEP 5（DHT）、BEP 32（DHT IPv6）
5. BEP 7（tracker IPv6）、BEP 14（本地发现）
6. BEP 27（私有 torrent）、BEP 47（padding/属性）
7. BEP 29（uTP）

## BEP 20：Peer ID 约定

- [x] 本地生成固定 20 字节的 Azureus 风格 `-RB0001-xxxxxxxxxxxx` peer id。
- [x] 解析 Azureus 风格 `-XXdddd-` 前缀，保留两字节客户端代码和四字节版本字段，并拒绝错误分隔符或非数字版本。
- [x] 未知或历史 peer id 格式安全返回未识别，不影响握手和下载；暂不实现低收益的完整历史客户端格式表。

## BEP 23：Tracker 紧凑 Peer 列表

- [x] 按每项 6 字节、大端序解析 IPv4 地址和端口，拒绝非 6 倍数长度及零端口。
- [x] 用可选 peer id 统一 compact peers 与 BEP 03 普通字典列表；compact 出站连接使用真实远端握手 id，并继续拒绝连接到自己。
- [x] 在 announce 请求中声明 advisory 的 `compact=1`，并用 mock tracker 覆盖完整 compact 请求与响应流程，同时保留普通列表支持。
- [x] 用本地真实 `bittorrent-tracker` 和 WebTorrent seeder 完成 compact announce/response 实战：下载 1 MiB、64 pieces，输出文件与源文件 SHA-256 一致。
- [x] 将入站握手错误限制在单个 socket 内：错误 peer 被记录并丢弃，监听循环继续接受后续连接；解决本地 tracker 返回下载器自身时全局 fatal 的问题。
- [ ] 用公网 tracker 完成 BEP 23 实战；当前环境直连和本机代理访问 `torrent.ubuntu.com:443` 均在 TLS 握手阶段失败，独立 `curl` 复现 `SSL_ERROR_SYSCALL`，待在可访问网络中复测。

## BEP 12：多 Tracker 元数据扩展

- [x] 解析 `announce-list` 的 list-of-lists 字节布局，保留 tier 和 URL 顺序，并拒绝错误嵌套类型及非 UTF-8 URL。
- [x] 将可选 `announce-list` 接入 `Metainfo` 的解析与编码，字段缺失时保持 BEP 03 torrent 的兼容性。
- [x] 生成 tracker tiers：`announce-list` 存在时忽略顶层 `announce`，缺失时将 `announce` 包装为单 tracker、单 tier；下载入口暂取第一个候选。
- [x] 生成候选 tiers 时独立随机打乱每个 tier，并通过注入固定种子随机源稳定测试 tracker 不丢失、不跨 tier。
- [x] 首次 announce 按 tier 和 tier 内当前顺序依次尝试，网络错误或 failure response 后继续，首个成功响应停止 fallback。
- [x] 首次 announce 成功后将对应 tracker 移到所在 tier 首位，同时保持其他 tracker 和 tier 的相对顺序。
- [x] 将首次 announce 已提升的 tiers 移交周期循环；每次 reannounce 重新执行 fallback，并在后续周期优先使用最新成功 tracker。
- [x] 按 tracker URL 分别记录成功的 `started` 状态；周期 fallback 切换到新 tracker 时发送一次 `started`，以后不重复。
- [x] 关闭周期 tracker 服务时，仅向已成功 `started` 的 tracker 候选发送一次 `stopped` fallback；失败记录日志但不覆盖正常关闭结果。
- [x] 提供 `completed` announce 入口：仅使用已成功 `started` 的 tracker tiers，并强制发送 `event=completed&left=0`。
- [x] peer 在最后一个 piece 校验并持久化、`left` 变为 0 后通过 watch 信号即时唤醒 tracker；每个下载生命周期只发送一次 `completed`，初始完整文件跳过。
- [x] watch 状态携带真实 `downloaded/uploaded/left`，普通周期、`completed` 和 `stopped` announce 使用最新统计；不假设 `downloaded + left` 等于 torrent 总大小。
- [x] 用完整 bencode metainfo 和 mock HTTP 客户端集成覆盖跨 tier fallback、逐 URL `started`、compact 响应解析及成功 tracker 状态；同 tier 和提升细节由单元测试覆盖。
- [x] 用本地离线第一 tier、真实 `bittorrent-tracker` 第二 tier 和 WebTorrent seeder 完成故障转移实战；1 MiB/64 pieces 下载、SHA-256、`started → completed → stopped` 均通过。

## BEP 15：UDP Tracker 协议

- [x] 编码和解析 16 字节 connect request：校验 magic protocol ID、connect action 和大端 transaction ID，并允许未来扩展尾部。
- [x] 解析 connect response，校验最小长度、action 和 transaction ID，取得大端 connection ID，并允许未来扩展尾部。
- [x] 编码固定 98 字节的 IPv4 announce request，包括事件编号、`num_want=-1` 和全部大端字段。
- [x] 解析 IPv4 compact announce response：校验 action、transaction ID、20 字节头和 6 字节 peer 记录，并拒绝零端口。
- [x] 解析 action 为 3 的 error response：校验 8 字节头、transaction ID 和 UTF-8 错误消息。
- [x] 抽象 `UdpTrackerTransport` 并实现一次 IPv4 `send_to`/`recv_from` 数据报交换，校验响应来源；使用本机 mock UDP tracker 覆盖。
- [x] 使用可注入 transport 完成单次 connect 请求/响应流程，按 action 分派成功或 tracker error，并返回 connection ID。
- [x] 使用已有 connection ID 和可注入 transport 完成单次 announce 请求/响应流程，按 action 分派成功或 tracker error。
- [x] 实现 `15 × 2^n` 秒的纯重传等待时间计算，覆盖并限制 BEP 15 规定的 `n=0..8`。
- [x] 抽象可注入的 UDP 超时执行器；真实实现使用 `tokio::time::timeout`，mock 可立即完成或超时并记录等待时长。
- [x] connect 超时后以相同 transaction ID 和请求按 `n=0..8` 重传；收到响应或非超时错误时立即结束。
- [x] announce 超时后以相同 connection ID、transaction ID 和 98 字节请求按 `n=0..8` 重传。
- [x] 用取得时刻管理 connection ID 的一分钟客户端有效期；未满 60 秒可用，恰好 60 秒即过期，并拒绝倒退时间。
- [x] 抽象 `UdpTrackerClock`；真实实现读取单调时钟，测试可注入固定 `Instant` 模拟有效或过期。
- [x] `UdpTrackerClient` 保存可选 connection ID；announce 前返回未过期值，缺失或过期时返回 `None` 并清空缓存。
- [x] 客户端确保 connection ID 可用：有效缓存零网络请求复用，缺失或过期时执行带重传的 connect 并保存新值。
- [x] 客户端完整 announce 入口先确保 connection ID，再覆盖请求中的 ID 并执行带重传 announce；有效缓存跳过 connect。
- [x] 解析带显式端口的 `udp://IPv4:port/...` tracker URL；校验 scheme、用户信息、IPv4 和非零端口，路径不参与 socket 地址。
- [x] 抽象 DNS 解析，将 `udp://domain:port/...` 解析为首个 IPv4 socket 地址；字面量绕过 DNS，IPv6-only 结果拒绝。
- [x] 将 UDP announce 成功响应转换为统一 `TrackerResponse`：interval 和 peers 保留，compact peer ID 为 `None`。
- [x] tracker manager 纯函数将 `http/https` 识别为 HTTP、`udp` 识别为 UDP，并拒绝未知 scheme。
- [x] 将现有 HTTP URL 参数、GET、bencode 和响应解析提取为 `request_http()`；`request()` 暂时保持委托且行为不变。
- [x] 将通用 `TrackerRequestParam` 转为 UDP announce request；复制原始字节与统计，映射可选 IPv4，补充 connection/transaction/key/num_want。
- [x] 抽象 transaction ID/key 生成器；真实实现使用随机 `u32`，测试可注入两个独立 transaction ID 和固定 key。
- [x] 可注入 `request_udp()` 适配器完成地址解析、ID/key 生成、通用请求映射、客户端 announce 和统一响应转换。
- [x] `DefaultUdpTrackerClient` 组合真实 Tokio transport/timeout/DNS、系统时钟、随机 ID 及单 tracker connection ID 缓存。
- [x] tracker manager 按完整 tracker URL 缓存独立 UDP 客户端；同 URL 复用，不同 URL 隔离，网络期间不持有全局 map 锁。
- [x] 明确 tracker client 所有权：共享无协议状态的私有 `http_client`，每个完整 UDP tracker URL 独立维护 client 和 connection ID。
- [x] 将同时调度 inbound/outbound session 的内部入口命名为 `run_peer_service`，避免旧名误导为只处理 inbound。
- [x] 将统一 peer 服务返回类型命名为 `PeerServiceResult`，反映结果包含 inbound 和 outbound session。
- [x] tracker manager `request()` 按 URL scheme 分派 HTTP/HTTPS 或 UDP，并用本机 mock UDP tracker 验证真实 connect → announce 链。
- [x] BEP 12 混合 tier 从 HTTP 网络错误故障转移到本机 UDP tracker；UDP 收到 started，成功 URL 提升并记录 started 状态。
- [x] 用本机 UDP tracker 返回 IPv4 compact peer，串联 TCP 握手、piece 请求、哈希校验和文件落盘，完成真实下载集成测试；同时覆盖 UDP peer 不携带 peer id。
- [x] 将 `udp://` tracker 接入 BEP 12 tiers 与生命周期状态：本机 UDP tracker 精确收到 `started → completed → stopped`，后两个事件携带最新 downloaded/left/uploaded 统计。
- [x] 使用本地真实 `bittorrent-tracker` UDP 服务和 WebTorrent seeder 完成 1 MiB/64 pieces 下载实战；tracker 收到 `started → completed → stopped`，输出与源文件 SHA-256 均为 `40614ae33698d083e941b628ff1d436cbb32f8eadcde0d3fb9549471504ad14f`。

## BEP 10：扩展协议

- [x] 为标准握手提供扩展协议能力位 API：检查或设置 `reserved[5] & 0x10`，启用时不覆盖其他 reserved bits，并通过编码/解码往返保留。
- [x] 生产标准握手声明 BEP 10 支持；仅在远端也设置能力位时发送本地空 `m` 扩展握手，旧 peer 不接收 message id 20，并允许远端扩展握手先于 bitfield。
- [x] 编码和解析 message id 20 的 extended message 外层帧：长度包含 message id、extension id 和原始 payload，并拒绝缺少 extension id 的帧。
- [x] 编码和解析 extended message id 0 的 bencode 扩展握手核心 `m` 字典：名称保留原始字节、ID 限制为 `0..=255`，允许缺少 `m`、忽略未知顶层字段并拒绝错误类型。
- [x] 每个 `PeerSession` 独立保存远端扩展名称到消息 ID 的映射；重复握手增量新增/替换非零 ID、用零禁用，并保留未提及的已有映射。
- [x] 与本地真实 WebTorrent peer 完成 BEP 10 实战：解析含两个有效映射的远端扩展握手，随后完成 1 MiB/64 pieces 下载；输出与源文件 SHA-256 均为 `40614ae33698d083e941b628ff1d436cbb32f8eadcde0d3fb9549471504ad14f`。

## BEP 9：Peer Metadata 与 Magnet

- [x] 解析 v1 magnet 必填 exact topic：从可重复 `xt` 中查找 `urn:btih:`，将 40 位十六进制值解码为原始 20 字节 info hash，并拒绝错误 scheme、缺失、长度或字符。
- [x] 支持历史 magnet 使用的 32 字符 base32 btih：大小写不敏感，按 `A-Z,2-7` 将 160 bit 解码为原始 20 字节，并拒绝 padding 或非法字符。
- [x] 解析可选显示名 `dn`、按出现顺序保留重复 tracker `tr`，并将重复 `x.pe` 校验/拆分为 hostname、IPv4 或 `[IPv6]` 与非零端口。
- [x] 扩展 BEP 10 握手模型以编码/解析可选顶层 `metadata_size`；出现时必须是可表示为 bencode 整数的正 `u64`，缺省表示 peer 尚未提供 metadata 大小。
- [x] 生产扩展握手声明本地 `ut_metadata=1` 接收 ID；该 ID 只用于接收，对外发送 request 仍使用远端独立声明的映射。
- [x] 每个 peer session 保存远端 `metadata_size`；增量握手省略该字段时保留原值，并拒绝同一会话声明不同大小。
- [x] peer session 使用远端声明的 `ut_metadata` ID 发送指定 piece 的 request，并根据远端 `metadata_size` 拒绝越界索引。
- [x] peer session 按规划器依次发送全部 metadata requests；不预分配消息列表，并逐次等待异步写入形成 backpressure。
- [x] peer session 等待本地 `ut_metadata` ID 上的 data/reject，跳过交错的无关 peer 消息，并将 data 交给 metadata 收集器。
- [x] 组合批量 request、响应收集、原始字节拼装和 SHA-1 校验，形成完整的单 peer metadata 下载循环。
- [x] 将验证后的原始 info 字典解析为现有 `MetainfoContent`，并将 magnet `tr` 按出现顺序转换为 tracker tiers。
- [x] 将 magnet `x.pe` 与 tracker peers 合并为统一候选列表；显式 peers 优先，按 `(host, port)` 去重，并保留 tracker 提供的 peer id。
- [x] 使用 magnet info hash、peer id 和监听端口向 `tr` 发出 started announce；总大小未知时以 `left=1` 表示仍需下载，并保留 tracker lifecycle 状态。
- [x] 连接单个候选 peer，等待 `ut_metadata`/`metadata_size` 后下载并校验 metadata；在未知 piece 数阶段延迟处理提前到达的 Bitfield/Have。
- [x] 按候选顺序串行获取 metadata；单个 peer 失败后继续下一个，成功即返回，全部失败时汇总各地址的错误原因。
- [x] 在独立 `magnet_bootstrap` 模块组合 tracker announce、`x.pe`、peer failover、metadata 校验和 `Metainfo` 转换；tracker 失败时可回退显式 peer。
- [x] CLI 识别 `.torrent` 路径或 magnet URI，并将带 `tr` 的 magnet bootstrap 结果接入现有文件下载生命周期。
- [x] 新增无 tracker 的静态 peer 生命周期入口，复用 peer 服务和文件校验，同时不创建伪 tracker 响应或周期 announce。
- [x] CLI 根据 bootstrap 结果选择 tracker 生命周期或仅 `x.pe` 的静态 peer 生命周期，并统一后续进度和错误输出。
- [x] CLI 级本地集成测试验证仅 `x.pe` 的 magnet：真实进程先获取 metadata，再重连同一 mock peer 下载并校验文件。
- [x] magnet bootstrap 在校验 info hash 后保留原始 `info` 字典字节，不通过解析/重编码重建 metadata，为后续声明大小和上传 metadata 做准备。
- [x] 拥有且校验过完整 metadata 时，在 inbound/outbound 生产扩展握手中同时声明原始 `info` 字节长度；未持有 metadata 时省略 `metadata_size`。
- [x] 根据远端 metadata request 从已验证的原始 `info` 字节切出对应 16 KiB block；无 metadata、空 metadata 或 piece 越界时生成同 piece 的 reject。
- [x] PeerSession 处理发往本地 `ut_metadata` ID 的 request，并使用远端握手声明的独立 extension ID 发回 data/reject。
- [x] 将校验后的原始 metadata 以 `Arc<[u8]>` 只读共享给生产 peer sessions；主消息循环自动处理 metadata request，且握手大小与实际响应来自同一份字节。
- [x] 新增以 info hash 为文件名的原始 metadata 本地缓存；写入前和读取后均重新校验 SHA-1，并拒绝损坏或不匹配的缓存。

### 断点续传与 peer 恢复

- [x] 将 metadata 二进制缓存纳入 `FileManager` 的统一持久化接口；保留原始字节文件，避免 JSON 解码/重编码改变 info hash。
- [x] magnet 启动时先读取并校验 metadata 缓存；命中后跳过 metadata peer 下载，未命中时正常下载并立即写入缓存。
- [x] 定义按 info hash 隔离的 peer 缓存状态，保存 peer 地址、来源和最后成功时间；加载时拒绝非法地址并按 `(IP, port)` 去重。
- [x] `FileManager` 保存 peer 缓存前统一校验并去重，使用临时文件加 rename 原子替换 JSON；无效新数据不会覆盖已有缓存。
- [x] magnet bootstrap 将 tracker 与数值 IP `x.pe` 发现的 peers 合并进缓存；hostname 仍可用于当次 metadata 获取，但在生产连接器支持解析前不写恢复缓存。
- [x] `FileManager` 可原子记录成功连接，补齐已有 peer id、保留来源并只推进较新的成功时间；未知 peer 以 `successful_connection` 来源新增。
- [x] outbound 连接任务将握手确认的 peer 返回父调度器，由父循环串行持久化 peer id 与最后成功时间，避免并发读改写覆盖。
- [x] magnet 恢复时按“缓存 peer、当前 `x.pe`、tracker peer”排序并去重；tracker 暂时失败时可用缓存/显式 peer 继续，成功时也将合并候选交给首次下载生命周期。
- [x] peer session 调度器通过 watch channel 发布实时活跃任务数，在启动、结束和 shutdown 清理后更新；容量判断不使用缓存或候选 peer 数。
- [x] 订阅活跃 session 数；低于目标并发数时向 tracker 重新查询并补充候选 peers。
- [x] 单次 tracker 补充查询仅在活跃 session 数低于目标时执行；已启动 tracker 使用普通 announce，不重复发送 Started，并返回独立 peer 批次。
- [x] tracker 补充 watcher 订阅活跃 session 数变化，跌破目标时顺序执行查询并通过 channel 发布 peer 批次；同一 watcher 最多一个请求 in-flight。
- [x] outbound 批次消费者持续处理初始与 tracker 补充 peers，并维护本次运行已尝试地址集合，避免跨批次重复连接。
- [x] tracker 生命周期并行运行周期 announce、活跃数补充 watcher 和 outbound 批次消费者，错误或 shutdown 统一收敛。
- [x] 为补充查询增加 30 秒最小间隔和单次 in-flight 限制；活跃数下降与定时检查共享限流，初始 peers 全失败且计数保持 0 时也能补充查询。
- [x] CLI 启动时加载 `FileManager.files.json`（不存在视为空），按 info hash 恢复已有 `FileItem` 或登记新任务；任务表创建状态目录并使用临时文件原子替换。
- [x] 恢复已有 `FileItem` 时校验 info 内容、下载目录、总大小、piece 位图长度、finished/verified 一致性，并由 verified pieces 校验 `left`；不要求 tracker 统计 `downloaded + left = total_size`。
- [x] 每个 piece 通过 SHA-1、写入文件并更新内存状态后，原子持久化最新 `finished_pieces`、`verified_pieces`、`downloaded` 和 `left`；普通消息和上传不触发任务快照。
- [x] `FileManager::save_file_state` 可原子更新单个任务的全局 manifest 与任务旁状态文件，并保留 manifest 中其他任务。
- [x] 重启集成测试：第一次只完成部分 pieces 并保存 metadata/peer/下载状态，第二次不重复下载已验证 pieces，并可先用缓存 peer 继续。
- [x] 使用 `tools/bep03-lab` 的真实 HTTP tracker 与 WebTorrent seeder 完成两次启动实战：第一次在 1/64 pieces（16 KiB）时停止，第二次仅提供 `xt`，命中 metadata/peer 缓存并只下载剩余 63 pieces；最终 1 MiB 文件 SHA-256 为 `40614ae33698d083e941b628ff1d436cbb32f8eadcde0d3fb9549471504ad14f`，与源文件一致。
- [x] 编码和解析不带尾随数据的 metadata request/reject：使用 peer 分配的 extension ID，校验非负 `u32` piece，并按规范忽略未知 msg_type。
- [x] 编码和解析 metadata data：解析 bencode 字典前缀，并将其后字节原样保留为 metadata block；校验 `total_size` 为正整数。
- [x] 校验 metadata data 分块边界：每个普通块必须为 16 KiB，最后一块必须等于剩余长度，且 `piece` 不能超出 `total_size`。
- [x] 根据 `metadata_size` 计算 piece 数量并按序生成 request；规划器只保存下一个 piece 下标，不预先分配请求列表。
- [x] 按 piece 索引乱序收集 metadata data，忽略内容相同的重复块、拒绝冲突块，并在全部到齐后按序拼装原始字节。
- [x] 直接对拼装出的原始 info 字典字节计算 SHA-1，并与 magnet info hash 比较；不经过 bencode 解码/重编码。
- [x] 从 magnet tracker/peer 发现开始取得 metadata，再进入现有 torrent 下载生命周期。
- [x] 与局域网真实 peer `192.0.2.214:6881` 完成 magnet 实战：取得 124,117 字节 metadata，解析总大小 1,624,159,974 字节/6,196 pieces，并下载校验 3 个 256 KiB pieces（786,432 字节）；当前吞吐约 20–25 秒/piece，留待后续定位。
- [x] 为实战吞吐诊断增加 choke/unchoke、每个 block 到达、piece 请求启动及 hash 校验落盘的 debug 时间线。
- [x] CLI 级本地 HTTP tracker 集成测试验证 magnet `started` announce 使用 `left=1`、解析 compact peer，并完成 metadata 与文件下载。

## BEP 11：Peer Exchange

状态：已完成；单元、生命周期、本地 TCP mock 和 `tools/bep11-lab` wire 实战均已验证。

- [x] 编码和解析 `ut_pex` payload 的 IPv4 `added`、`added.f` 与 `dropped` 字段：联系人使用 6 字节 compact IPv4/大端端口布局，flags 与 added 联系人一一对应，并拒绝错误长度与零端口。
- [x] 扩展 `ut_pex` payload 支持 IPv6 `added6`、`added6.f` 与 `dropped6`：联系人使用 18 字节 compact IPv6/大端端口布局，解析后不保留 wire 中不存在的 flowinfo/scope id。
- [x] 编码前和解析后统一校验 PEX 消息约束：各地址族的 added/dropped 不得重复或相互重叠，非初始消息的 IPv4/IPv6 added 与 dropped 分别合计不超过 50 项。
- [x] inbound 与 outbound 生产扩展握手声明本地 `ut_pex=2` 接收 ID，同时保留 `ut_metadata=1`；发送 PEX 时仍使用远端独立声明的 ID。
- [x] `PeerSession` 解析本地 `ut_pex` ID 上的消息，按 session 独立记录首条/后续消息约束，并将已验证的 PEX 结果排队供上层取走；暂不连接其中的地址。
- [x] 共享 session 循环仅将 PEX added/added6 转换为无 peer id 的候选批次，忽略 dropped；tracker 生命周期将批次接入现有 outbound 消费者，复用运行期去重、并发限制和失败处理。
- [x] 静态 peer 生命周期改为持续消费初始与 PEX 候选批次；本地双 peer 测试验证无 tracker 场景可连接由首个 peer 引荐的第二个 peer。
- [x] 每个 PEX 来源 session 按 IP 去重候选：同一消息或后续消息中相同 IP 的不同端口仅保留首次出现项，避免单个恶意来源放大连接尝试。
- [x] outbound 批次入口排除下载器自身监听地址：具体绑定只排除完全相同地址，通配绑定额外排除同地址族、同端口的 loopback，不因远端复用常见端口而误删。
- [x] 实现待发送 PEX 事件队列：跟踪已公告、待 added 与待 dropped 联系人，抵消发送前的瞬时连接变化，并将非初始更新按 added/dropped 各 50 项分批。
- [x] PEX 事件队列使用 `prepare`/`commit` 两阶段发送：网络写入前只生成可重试快照，成功写出后才更新已公告状态，避免写失败丢失联系人变化。
- [x] `PeerSession` 使用远端声明的 `ut_pex` ID 发送事件队列，并用可注入时刻限制后续消息至少间隔 60 秒；无远端能力、频率未到或写入失败时均保留事件。
- [x] session 调度器广播已完成握手连接的 connected/disconnected 事件；各 session 排除自身、维护独立 PEX 队列，本地暂停时钟的双 session 测试验证后建立的连接进入 `added`，断开后第 59 秒不发送、第 60 秒进入 `dropped`。
- [x] 增加 `tools/bep11-lab/pex-probe.mjs` 实战探针；与真实运行的 rbittorrent 建立两个 TCP/BEP 10 连接，确认第一个连接在探针声明的 `ut_pex=9` 上收到第二个连接声明的监听端口，而非临时 TCP 源端口。
- [x] BEP 10 扩展握手支持可选 `p` 监听端口的编码、解析和 `1..=65535` 校验；`PeerSession` 保存远端声明，增量握手缺少 `p` 时保留原值。
- [x] 修正入站 peer 的 PEX 地址：torrent 级注册表仅在取得 BEP 10 `p` 后使用远端 IP 与监听端口注册并广播；没有 `p` 时不传播临时源端口。outbound peer 继续使用已验证的连接目标地址。
- [x] PEX 注册表保存并传播连接 flags：outbound 联系人在 `added.f` 设置 `0x10`，inbound 保持 `0`；实时 connected 事件和新 session 初始快照均保留该标志。
- [x] 同一 session 的增量扩展握手允许重复相同 `p`，但拒绝中途改变监听端口；错误退出仍使用原地址注销，避免注册表遗留幽灵联系人。
- [x] 生产 inbound 握手从已绑定 listener 读取实际端口，并在发给远端的 BEP 10 扩展握手中声明 `p`，使主动连接本客户端的 peer 能传播可连接地址。
- [x] 生产 outbound connector 同样将实际 `local_listener.port()` 写入 BEP 10 `p`；本地 mock peer 的 wire 测试同时验证 metadata_size、扩展映射与监听端口。

## BEP 53：Magnet 文件选择

状态：已完成；语法、piece 映射、调度统计、追加选择和 CLI 级两次启动集成测试均已验证。

- [x] 解析可选且不可重复的 `so` 参数：支持零基文件索引和闭区间（如 `0,2,4,6-8`），拒绝空项、非整数、倒序区间及多重连字符；解析阶段保留区间而不展开，避免超大范围造成不必要分配。
- [x] 在取得 metadata 后校验所选文件索引，并按文件在拼接字节流中的范围生成 piece 选择位图；文件边界落在 piece 内时下载所有相交 pieces，未提供 `so` 时选择全部 pieces。
- [x] 将 piece 选择位图持久化到任务状态并接入兴趣判断和 piece 领取，使未选择的 pieces 不会被请求；旧任务缺少该字段时兼容迁移为全选。
- [x] 按选中 pieces 的实际完整字节数计算 `left`、完成状态和进度；边界 piece 附带字节纳入任务量，已验证但未选择的 pieces 不计入选择进度。
- [x] 对已存在任务以逐 piece OR 合并新增选择，不取消旧选择；新增项直接进入当前唯一的普通下载队列，并原子更新 manifest 与任务旁状态文件。
- [x] 用本地多文件 magnet metadata 和 TCP peer 完成 CLI 级两次启动测试：首次 `so=0` 只请求并落盘 piece/file 0，第二次从缓存恢复并以 `so=1` 追加选择，只请求剩余 piece/file 1。

## 多 Torrent 并发下载

状态：已完成；该能力面向后续 Web 服务，CLI 保持一次只传一个 torrent。

- [x] 保持 CLI 的 `rbittorrent <source> <download-directory>` 单任务接口不变，多任务能力不通过一次传入多个 CLI 参数暴露。
- [x] 对共享任务 manifest 的原子读改写增加进程内串行化；两个独立 `RuntimeDataManager` 并发保存不同任务时，两条记录和任务旁状态均不会互相覆盖。
- [x] 将原 `FileManager` 的 manifest、任务状态、metadata cache 和 peer cache 职责改名为 `RuntimeDataManager`；`FileManager` 改为拥有单个 `FileItem` 的任务文件管理器。
- [x] `SharedDownloadState` 改为拥有 `FileManager` 而非裸 `FileItem`；`TorrentTaskManager` entry 与任务 runner 共享同一个 `SharedDownloadState`，避免为 manager 和 peer lifecycle 分别保存任务状态。
- [x] 提取接收既有 `SharedDownloadState` 的 `run_peer_service_with_shared_state`，允许未来 Web 任务把 manager 中的同一实例直接交给 peer service。
- [x] 提取 `run_torrent_task` 单 torrent lifecycle runner，统一初始 tracker announce、tracker/static peer lifecycle 分流和结果类型；CLI 已改为调用该入口。
- [x] 将 source 解析、magnet bootstrap、listener 初始化和任务恢复移入 `run_torrent`；CLI 只保留参数、日志、Ctrl-C 和结果展示。
- [x] 将完整 runner 再拆为 `prepare_torrent` 与 `run_prepared_torrent`；准备结果拥有 listener、恢复后的 `FileItem` 和 tracker/peer 上下文，只能按 Rust 所有权移动启动一次。
- [x] `TorrentTaskManager::start_prepared` 可直接启动准备结果；manager、runner 和 peer lifecycle 共享同一个 `Arc<Mutex<SharedDownloadState>>`，测试用 `Arc::ptr_eq` 验证没有复制任务状态。
- [x] 增加 `TorrentTaskManager::start_torrent(source, download_directory)`；准备成功后按 info hash 登记并启动，准备失败不会留下半初始化任务。
- [x] 用两个本地 magnet peer 完成服务层双 torrent 并发下载集成测试；验证两份内容落盘、manager 中两份任务独立完成校验和停止，共享 manifest 保留两条任务状态。
- [x] 增加进程内 `TorrentTaskManager`，每个任务持有独立 `Arc<Mutex<SharedDownloadState>>`（状态内含单任务 `FileManager`）；支持启动、查询、排序列出和停止，拒绝重复活动 ID，并保留 completed/stopped/failed 终态。
- [x] 用两个本地 peer 完成服务层双 torrent 同时下载测试，并验证共享 manifest 保留两个任务。

## BEP 5：DHT

状态：进行中；在独立 `bep05` 分支实现。核心 IPv4 DHT/KRPC、查询、announce、
actor runtime 和 magnet 接入已完成；完成度审查确认仍有下列 BEP 5 原文范围，
因此尚未收尾提交。

完成度审查：

- [x] KRPC query/response/error 主动携带顶层二进制客户端版本 `v = "RB01"`；解码不依赖该字段，并兼容缺失或未知二进制版本。
- [x] 为 BT 标准握手增加 DHT reserved bit API：检查或设置 `reserved[7] & 0x01`，开启时不覆盖 BEP 10 或其他 reserved bits，并通过 wire 往返保留。
- [x] 在统一 `PeerMessage` codec 中编解码 `PORT`：帧为四字节大端长度 `3`、消息 ID `0x09`、两字节大端 UDP 端口；拒绝错误长度和零端口。
- [x] 为 outbound session 握手入口增加可选本地 DHT UDP 端口：配置时声明 BEP 5 能力，且仅在远端也声明能力后发送 `PORT`；无配置或远端不支持时不发送，并保持 bitfield 仍先于其他 peer message。
- [x] `DhtRuntimeHandle` 在 actor 取得 socket 所有权前保存实际 IPv4 UDP 绑定地址，并通过 `local_address()` 向所有 clone 暴露同一地址；IPv6 socket 在 BEP 5 runtime 启动边界明确拒绝。
- [x] `TorrentTaskInput` 保存可选 `local_dht_port`：共享且长驻的 runtime 使用实际绑定端口；无 DHT 或 discovery 后退出的 Direct 临时 actor 保持 `None`，避免公布已关闭端口。
- [x] 将任务中的 DHT UDP 端口经 tracker/static lifecycle 传入生产 outbound connector；本地 mock peer 验证握手声明 DHT 能力并发送实际 `PORT`。
- [x] 将任务中的 DHT UDP 端口传入生产 inbound accept loop；本地 mock peer 验证服务端握手声明 DHT 能力，并只向声明能力的远端发送实际 `PORT`。
- [x] `PeerSession` 按 wire 顺序缓存 codec 已校验的远端 `PORT`，并通过 `take_received_dht_port()` 一次性取出，避免连续消息覆盖尚未消费的端口。
- [x] 生产 session loop 可将远端 TCP IP 与收到的 `PORT` 组合成 UDP `SocketAddr`，通过独立无界 channel 上报；channel 关闭不终止 BT 会话，且不误用 TCP 临时源端口。
- [x] `TorrentTaskInput` 保留共享 `DhtRuntimeHandle`；这类任务为 session loop 创建 DHT 候选 channel 并并发收集地址到 `TorrentTaskResult`，无共享 runtime 的任务不创建 collector。
- [x] 任务候选消费者按地址去重，使用共享 runtime ping IPv4 候选；只将合法 `PingResponse` 记录为已验证 `CompactNode`，KRPC/超时/runtime 错误不终止 BT 会话，IPv6 明确留给 BEP 32。
- [x] runtime 提供“记录已验证节点”actor 请求；`PORT` 候选 ping 成功后由 actor 调用 `record_response_from` 串行写入路由表，并可通过 `node_health()` 观察为 `Good`。
- [x] 解析并编码 trackerless torrent 顶层 `nodes = [[host, port], ...]`：host 接受 UTF-8 字节/文本，port 限定 `1..=65535`；有 `nodes` 时允许省略 `announce`，tracker tiers 为空。
- [x] `Metainfo::ipv4_node_addresses()` 将 `nodes` 中的 IPv4 字面 host 转为 `SocketAddrV4`，按首次出现顺序对完整 IP+port 去重；DNS host 与 IPv6 不误判且原值仍保留。
- [x] 可替换的异步 `MetainfoNodeResolver` 只解析 DNS host；IPv4 字面量直接使用、IPv6 字面量/解析结果暂时过滤，完整地址去重，单 host 失败单独返回而不丢弃其他结果；生产实现使用 Tokio DNS。
- [x] 共享 runtime 在 torrent 初始化时逐个 ping 已解析的顶层 `nodes` 地址；合法响应复用 `PORT` 候选验证函数，经 actor 记录为 `Good` 路由节点，单节点失败继续其他 seed，不触发 `get_peers`，也不自动加入公共 router。
- [x] 仅以已验证 torrent `nodes` 为起点对当前 info hash 执行迭代 `get_peers`；返回 IPv4 peers 转为 `PeerInfo`，与已有静态候选按 IP+port 去重合并，不使用公共 seeds，也不执行 `announce_peer`。
- [x] torrent-nodes discovery 保留响应 tokens，并只向对应响应节点发送 `announce_peer`，公布当前任务 TCP 监听端口；单节点 announce 失败不丢弃已发现 peers，magnet 路径继续复用默认 seeds 行为。
- [x] routing bucket 维护可选 `last_changed_at`：新增、替换坏节点和 split 时更新；同 node 地址、查询或响应健康状态刷新不改变成员集合时间。
- [x] `RoutingTable::stale_buckets(now)` 选择恰好或超过 15 分钟未变化的 bucket；健康/地址刷新不重置窗口，未来时间戳不下溢，未变化过的初始空 bucket 暂不选择。
- [x] `refresh_target_from_entropy` 用 bucket 固定前缀覆盖输入 target 的对应位，其余位保留调用方熵，确保 target 位于该 bucket 的 160-bit 范围且单元测试可确定。
- [x] `plan_stale_bucket_refreshes` 为每个 stale bucket 消费一次可注入熵并生成 `(range, target)`；无 stale bucket 不取熵，计划生成不修改 `last_changed_at`。
- [x] `DhtRuntimeHandle::plan_bucket_refreshes_at(now)` 通过 actor 在内部路由表上使用随机 160-bit 熵生成 plans；无 stale bucket 返回空，规划本身不重置变化时间，也不发送 UDP。
- [x] actor 支持单节点 `find_node_from(remote, target)` waiter：请求携带本地 ID/target，只接受来源和 transaction 匹配的 `FindNodeResponse` 或 KRPC error，超时清理 pending，合法响应者记为 `Good`。
- [x] `find_node_iterative(target, seeds)` 按 XOR shortlist 顺序查询未访问候选；合法响应者和返回 nodes 按 ID 去重加入候选，失败/超时跳过，最终返回距离排序且限制 K 个的节点与查询计数。
- [x] `refresh_bucket(plan)` 通过 actor 读取 target 附近的当前 `Good` 路由节点快照，并以其为显式 seeds 执行 `find_node_iterative`；无额外公共 seed，尚不重置 bucket 时间。
- [x] 为 `FindNodeResult` 增加 `successful_responses`，与 `queried_nodes` 分别统计合法响应和已尝试候选；KRPC error、超时或非法响应不计为成功。
- [x] `record_bucket_refresh(range, successful_responses, now)` 仅在至少收到一个合法响应且原 range 仍精确存在时更新对应 bucket 时间；`refresh_bucket` lookup 完成后经 actor 回写，旧 plan 不会误更新 split 后的新 bucket，暂不接入周期 timer。
- [x] DHT runtime 配置 seeds 非空时派生一次启动 lookup，复用 `find_node_iterative` 以自身 node ID 为 target；空 seeds 不发 UDP，合法响应继续经 actor 记录路由节点。
- [x] `routing_snapshot_at(now)` 通过 actor 导出当前所有 Good 路由节点；专用 `RoutingNodeSnapshot` 保留原始 20-byte node ID 和 IPv4 地址、支持 serde，并按 node ID/地址稳定排序，暂不写文件。
- [x] `RuntimeDataManager::save_dht_routing_snapshot` 将快照以 pretty JSON 保存到状态目录的 `dht-routing.json`；独立写锁串行化共享 runtime 写入，同目录临时文件经 rename 替换目标，暂不读取。
- [x] `RuntimeDataManager::load_dht_routing_snapshot` 在文件缺失时返回空；JSON 解码后复用边界校验，拒绝零端口、重复 node ID 和重复 endpoint，并稳定排序；保存入口也拒绝同类无效数据。
- [x] Direct runtime 启动前读取快照并与显式 seeds 合并；显式项优先，后续相同 node ID 或 endpoint 跳过，合并结果仅进入启动 self lookup，合法响应前不会成为 Good。
- [x] Direct runtime 完成 magnet discovery 后、关闭前通过 actor 导出并原子保存最终 Good 路由快照；即使保存失败也先 drop handle 并等待 actor 退出，再传播错误。
- [x] `refresh_stale_buckets_at(now)` 先快照当前 stale plans，再顺序复用 `refresh_bucket`；返回每个 `BucketRefreshPlan` 与 `FindNodeResult` 的关联结果，无 stale bucket 时不发 UDP。
- [x] 可配置周期 refresh 驱动在完整 interval 后开始 tick，顺序等待 `refresh_stale_buckets_at(now)`，不会与自身前一轮重叠；仅持有 request channel weak sender，不阻止 actor 在外部 handle 释放后退出，目前默认关闭。
- [x] 普通 `spawn_dht_runtime` 默认使用 `BucketRefreshConfig::bep5_default()`，按 routing stale window 的 15 分钟周期启用 refresh；options API 传 `None` 仍可显式关闭。
- [x] BEP 5 分支收尾审计与验证：`tools/bep05-lab` 正负实战通过；589 个 lib 测试与 `tests/` 下 10 个集成 target 全部通过；旧 mock 已按消息类型处理启动 self `find_node`，runner 集成显式停止任务以释放共享 runtime。
- [x] IPv6 compact peer/node 与 IPv6 DHT 交互属于后续 BEP 32，不计入 BEP 5 收尾。
- [x] 公网 bootstrap 是部署时提供初始 seed 的配置选择；当前继续暂缓，不作为本地 BEP 5 wire 实现的完成阻塞项。

- [x] 实现 KRPC envelope 与 `ping` query/response 的二进制编解码；transaction ID 保持原始字节，node ID 必须恰好 20 字节。
- [x] 实现 IPv4 compact peer（6 字节）和 compact node（26 字节）编解码。
- [x] 实现 160-bit XOR distance、节点健康分类和单个 K=8 bucket：15 分钟 good window、两次失败判定 bad、满桶仅替换 bad node。
- [x] 实现基于共享前缀的 `BucketRange`，可覆盖完整 160-bit ID 空间、判断 node 归属并按下一位二分范围。
- [x] 将 `BucketRange` 接入 `RoutingTable`：满桶时仅对包含本地 node ID 的范围分裂，并把已有 node 重新分配到两个子 bucket；远端满桶保持不分裂。
- [x] 为 `RoutingTable` 增加按完整 160-bit XOR distance 排序的查询：跨 bucket 过滤出 good node，并返回目标附近最多 K=8 个节点。
- [x] 实现 KRPC `find_node` query/response 编解码：`target` 严格保持 20 字节，`nodes` 使用连续 26 字节 compact node；response 可由路由表的最近 good node 查询生成。
- [x] 实现 KRPC `get_peers` query，以及包含原始字节 `token`、并以枚举保证 `values`/`nodes` 二选一的 response 编解码；`info_hash` 保持严格 20 字节。
- [x] 实现基于请求方 IP 与 SHA-1(`IP || secret`) 的 token 生成和校验；secret 每 5 分钟轮换，并接受当前与上一代 secret，跳过多个周期时不保留过期 secret。
- [x] 实现 `announce_peer` query 编解码：校验 20 字节 `info_hash`、原始 token、1–65535 端口及可选 0/1 `implied_port`；提供按来源地址解析最终 peer 地址的方法，并复用 wire 上不可区分的 ID-only 成功响应。
- [x] 将 token 校验与 `announce_peer` 处理连接到内存 `PeerStore`：无效 token 不写入；根据 `implied_port` 保存最终 IPv4 地址；按 info hash 隔离并去重。
- [x] 实现纯内存 `get_peers` 请求处理：签发绑定来源 IP 的 token；peer store 命中时返回 `values`，未命中时以 info hash 为 XOR 目标从路由表返回最近 good `nodes`。
- [x] 实现 KRPC error message 编解码：`e` 严格为 `[code, message]`，支持 201 Generic、202 Server、203 Protocol、204 Method Unknown，transaction ID 保持原始字节。
- [x] 实现纯内存 `DhtService` dispatcher：统一持有路由表、token manager 和 peer store，分发四类 query、回显 transaction ID，并把 bad token 映射为 203 Protocol Error。
- [x] 实现原始 KRPC datagram 处理边界：宽松预读原始 transaction ID 与 query 名，严格解码成功后交给 dispatcher；malformed packet 映射为 203，未知 query method 映射为 204，完全不可解析时使用空 transaction ID。
- [x] 实现只处理单个 IPv4 datagram 的本地 UDP DHT server：`recv_from → handle_query_datagram → send_to`；模块内测试验证真实来源地址、响应目标和原始 transaction ID。
- [x] 实现可由 `watch` shutdown signal 停止的长驻 UDP receive loop；逐个处理 query、统计数据报并在退出时归还服务状态，模块测试验证 malformed datagram 返回 error 后仍可继续响应 ping。
- [x] 实现纯状态 outbound KRPC `TransactionManager`：分配 2 字节大端 transaction ID，以 `(remote, transaction ID)` 登记截止时间；只允许 response/error 完成匹配，并支持单项超时和批量过期清理。
- [x] 实现单次 outbound UDP query：登记并写入 transaction ID、发送 query，忽略 malformed、来源/ID 不匹配及非 response 数据报；返回匹配 response/error，发送失败或 timeout 时取消 pending transaction。
- [x] 实现从显式 seed 开始的串行迭代 `find_node`：持续查询当前最近 K=8 中尚未访问的候选，合并响应节点并更新路由表；最近 shortlist 全部访问后收敛，单节点 timeout 不终止查找。
- [x] 实现串行迭代 `get_peers`：按 info hash 收敛最近 K 候选，`nodes` 扩展候选集，`values` 收集并去重 peer；保留每个响应节点地址及其原始 token，响应者写入路由表并标记 good。
- [x] 使用迭代 `get_peers` 保存的 `(node, token)` 逐个发送 `announce_peer`；token 仅发回签发节点，单节点失败不中止批次，并分别汇总成功、KRPC error、意外响应、I/O error 与 timeout。
- [x] 增加显式 seed 的本地端到端 BEP 5 集成测试：客户端 A 从节点 B 获取 token 并 announce，客户端 C 随后通过同一 seed 的 get_peers 获得 A 的 compact peer；验证三次 UDP 交互和服务端 peer store。
- [x] 实现本地 UDP DHT 服务、transaction 匹配和串行迭代查询。
- [x] 增加 trackerless magnet 的显式 DHT seed 发现接口：迭代查询 magnet info hash，将 compact peer 转为现有 metadata `PeerInfo` 候选，同时保留 lookup token/节点结果供后续 announce。
- [x] 将预先完成的 DHT discovery 作为可选输入注入 `bootstrap_magnet`：与 cached/explicit/tracker 候选按 `(IP, port)` 合并去重，以 `PeerSource::Dht` 缓存；无 tracker、无 `x.pe` 的 magnet 已通过本地 DHT metadata peer 完成 bootstrap。
- [x] 在 torrent runner 的 magnet 路径增加可选 `DhtRuntimeConfig`（已绑定 UDP socket、显式 seeds、query timeout）；bootstrap 前执行 discovery，结果进入现有 static peer 候选；原 `prepare_torrent`/CLI 默认传 `None`，行为不变。
- [x] 定义可克隆 `DhtRuntimeHandle` 与单 actor runtime：actor 独占一个 UDP socket、路由表和 transaction manager，多任务通过 channel 提交 `discover(info_hash)`，请求串行执行以避免并发 `recv_from` 抢响应；最后一个 handle 释放后归还 runtime 状态。
- [x] 让 `TorrentTaskManager` 可选持有共享 `DhtRuntimeHandle`；`start_torrent` 将 handle 克隆给 runner，magnet 通过 actor discovery 后注入 bootstrap。普通 torrent、`TorrentTaskManager::new()` 与 CLI 的无 handle 路径保持不变。
- [x] 让共享 DHT runtime 支持原子 `discover_and_announce(info_hash, peer_port)` 请求：discovery 保存的 token 仅发回签发节点；使用任务实际 TCP listener 端口且 `implied_port=false`，避免误公布 DHT UDP 端口；announce 部分失败仅记录，不丢弃发现结果。
- [x] 为共享 runtime 增加一次可请求的 maintenance tick：仅扫描 questionable node 并串行 ping；node ID 匹配的响应刷新为 good，timeout/KRPC error/异常响应记录失败，连续两次失败变为 bad。
- [x] 在 actor 中增加可选 maintenance interval：定时 tick 与 discovery 请求在同一 `tokio::select!` 循环串行使用 socket，missed tick 采用 Skip；最后 handle 释放后优先检测 channel 关闭并退出，返回维护次数。
- [x] 为 peer store 增加 `last_announced_at` 与参数化 TTL cleanup：重复 announce 刷新时间，年龄恰好等于 TTL 仍保留，超过后删除地址、时间戳及空 info-hash 分组；BEP 5 未规定固定 TTL，暂不写死策略。
- [x] 将 peer store cleanup 接入共享 actor 的可选 maintenance interval，并用 `MaintenanceConfig` 明确 interval 与 peer TTL；路由 ping 与 peer cleanup 在同一 tick 执行，结果分别统计。
- [x] 增加 actor 入站 KRPC 数据报的纯分类器：严格解码后区分 query、来源地址与 transaction ID 均匹配的 response/error，以及 malformed/未知响应；只有匹配响应会完成 pending transaction。
- [x] 将纯分类器接入 actor 的 `recv_from` 分支：actor 空闲时可在自有 socket 上响应 IPv4 `ping` query，回显原始 transaction ID 和本地 node ID，并统计成功响应数；迭代查询仍暂时自行等待响应。
- [x] 将 actor 入站 query 处理扩展到 `find_node`：复用 actor 持有的 routing table，按 target 的 XOR 距离返回最多 K=8 个 good nodes；本地 UDP 测试先经 discovery 验证 seed，再确认 compact node 响应。
- [x] 将 actor 入站 query 处理扩展到 `get_peers` miss：actor 独占 token manager，复用 peer store 与 routing table；以来源 IP 签发 token，并按 info hash 的 XOR 距离返回最近 good nodes。
- [x] 覆盖 actor 入站 `get_peers` 的 peer store hit：测试通过合法 token/announce handler 受控写入 peer，再以本地 UDP 验证响应切换为 compact `values`；KRPC 枚举保证不会同时携带 `nodes`。
- [x] 将 actor 入站 query 处理扩展到 `announce_peer`：用同一 actor 的 token manager 校验来源 IP 绑定 token，显式端口成功时写入 peer store 并返回 ID-only response；无效 token 不写入并返回 203 Protocol Error。
- [x] 覆盖 actor 入站 `announce_peer` 的 `implied_port=1` 路径：消息仍携带合法 port，但保存时改用 UDP 来源端口；随后通过同一 actor 的 `get_peers values` 验证 compact peer 地址。
- [x] 复用 `DhtService` 的宽松 envelope 预读，让 actor 对可提取 transaction ID 的 malformed query 返回 203，对未知 query method 返回 204；非 query 或完全不可解析的数据报继续静默忽略。
- [x] 收到合法入站 query 时，将请求方 node ID 与 UDP 来源地址写入 actor routing table：新节点仅记录曾查询本机，因此为 questionable；maintenance ping 收到匹配响应后变为 good，重复 query 更新地址且保留已有响应历史。
- [x] 从 `send_query` 拆出可复用的 `send_registered_query`：只登记 transaction、写入二进制 ID、编码并发送，立即返回 transaction ID；原同步查询复用该函数，测试用独立收包/分类阶段完成 ping transaction 并唤醒 oneshot 等待者。
- [x] 在共享 actor 中增加 pending response waiter 表和最小 `ping(remote)` 请求：发送后不阻塞事件循环，唯一 `recv_from` 按 `(source, transaction ID)` 完成 transaction 并唤醒 oneshot；等待期间仍可响应入站 ping。
- [x] 为 actor pending response waiter 增加 timeout event：UDP 响应分支优先于同轮 ready 的超时；到期时取消 transaction、移除 waiter并返回 timeout error，迟到响应因无法匹配而忽略；transaction 秒级截止边界仍由既有测试保证。
- [x] 将 maintenance ping 迁移到 actor waiter：tick 只调度尚未 pending 的 questionable node，不等待网络；匹配 ping response 后标记 good，异常响应或 timeout 记录失败，并防止短维护周期对同一节点重复并发 ping。
- [x] 覆盖非阻塞 maintenance 的两次 timeout：第一次失败后节点仍为 questionable，下一次 tick 可重新调度，第二次失败后变为 bad；两个 timeout 之间 actor 仍响应同节点的入站 ping，且不会重置失败计数。
- [x] 将单 seed outbound `get_peers` 迁移到 actor waiter：`get_peers_from(remote, info_hash)` 只发送并登记 Caller waiter，唯一收包分支返回匹配 KRPC response；等待 seed 时 actor 仍响应入站 query。
- [x] 为单 seed `get_peers_from` 增加专用 waiter 语义：仅 nodes/values response 成功并将响应 node ID/seed 地址标记 good；KRPC error 原样返回，ping/find_node 等意外响应转为明确错误且不写路由表。
- [x] 新增单响应到 `GetPeersResult` 的转换并接入 `get_peers_result_from`：values 排序去重，token 绑定响应 node ID/seed 地址，nodes 与响应者按 info hash 距离保留为候选，queried_nodes=1。
- [x] 用 actor waiter 实现固定两跳 `get_peers_two_hop`：seed 的 nodes response 中选择最近非响应者候选，再查询其 values；合并时 peers/token/node 去重，候选按 XOR 距离截断 K=8，queried_nodes 累加。
- [x] 把固定两跳扩展为 actor 外部 `get_peers_iterative` 串行收敛循环：共享 shortlist helper，维护 candidate/queried，持续查询最近 K=8 中未访问节点；timeout/KRPC error 跳过单节点，最终汇总成功结果并保留失败候选。
- [x] 用 waiter 版 `get_peers_iterative` 替换 `discover(info_hash)` 的旧 actor 内阻塞 lookup：handle 共享只读 seeds 并在 actor 外驱动循环，公开签名保持不变；等待 seed 时 actor 仍响应入站 ping。
- [x] 迁移 `discover_and_announce` 的 discovery 阶段：handle 先执行 waiter 版 discovery，再把 tokens 作为 `AnnounceToNodes` 请求提交 actor；token 仅发回签发节点，使用任务 peer port 和 `implied_port=false`，announce 仍串行汇总。
- [x] 将单节点 outbound `announce_peer` 迁移到专用 actor waiter：`announce_to_node` 只接受 node ID 匹配的 ID-only success；KRPC error、意外响应、timeout 和发送错误映射到现有 `AnnounceFailureKind`。
- [x] 用 `announce_to_node` 替换批量 `AnnounceToNodes` 的旧阻塞循环：handle 侧按 discovery tokens 串行 await，并汇总 successful_nodes/failures；测试确认等待单节点响应时 actor 仍可服务入站 query。
- [x] 补齐手动维护批次的完成回执：maintenance ping 原本已经使用非阻塞 waiter；现在 `maintain()` 会等该批次全部 waiter 完成，并返回真实 responded/failed 统计，等待期间 actor 仍可服务入站 query；定时维护继续使用无调用方回执的同类 waiter。
- [x] 为手动维护批次补多节点混合结果测试：一个节点成功、一个节点超时；批次在两者都完成后返回 `pinged=2/responded=1/failed=1`，成功节点标记 good，单次超时节点仍为 questionable。
- [x] 补 maintenance ping 的错误响应边界：transaction 匹配但响应 node ID 不匹配时计为 failed，目标节点保持 questionable，冒充 ID 不写入路由表；批次正常完成并清理 waiter/transaction。
- [x] 补空 maintenance 批次边界：路由表没有 questionable 节点时 `maintain()` 在 100ms 上限内返回全零统计，不创建 waiter，也不遗留 transaction。
- [x] 覆盖重叠手动维护请求：第一批已有节点 ping 在等待响应时，第二次 `maintain()` 跳过 pending 节点、立即返回全零且不重复发包；第一批未被提前完成或覆盖，仍由原响应返回 responded=1。
- [x] 补 maintenance 收到 KRPC error 的边界：匹配 transaction 的 error response 在 100ms 上限内立即把 ping 计为 failed 并完成批次，不等待 1s query timeout，节点保持 questionable，waiter/transaction 均清理。
- [x] 移除 runtime 模块中仅供旧测试使用的阻塞式 `maintenance_tick` helper：节点健康语义由 actor waiter 测试覆盖；peer TTL 测试迁移到真实 `get_peers → announce_peer → maintain()` actor 链路，验证 expired_peers 与 PeerStore 清理。
- [x] 删除 lookup 模块中已不再被 runtime 使用的阻塞式 `announce_to_nodes` helper：BEP 5 端到端测试改走两个真实 runtime，第一端 `discover_and_announce`、第二端 `discover`，继续验证公布 peer 可被后续客户端发现；错误/超时汇总由 actor waiter 测试覆盖。
- [x] 迁移 magnet bootstrap 的阻塞式 `iterative_get_peers` 调用：`discover_magnet_peers_from_dht` 只依赖 `DhtRuntimeHandle::discover`；Direct 配置按值启动临时 actor，Shared 配置复用共享 actor，compact peer 转换、token 保留及后续 tracker/显式 peer 合并语义不变。
- [x] 删除仅被 lookup 单元测试调用的阻塞式 `iterative_get_peers` helper、响应者记录函数和重复 mock；runtime waiter 测试继续覆盖两跳收敛、peer/token 去重、XOR 排序、timeout 后继续及 transaction 清理。
- [x] 删除仅被自身单元测试调用的阻塞式 `iterative_find_node`、专用结果类型和重复 UDP mock；保留 runtime 使用的纯 `next_get_peers_candidate` shortlist/XOR helper，收敛与 timeout 后继续由 actor 测试覆盖。
- [x] 在 `tools/bep05-lab` 增加本地实战探针：启动本地 DHT server 与两个 runtime，执行 `discover_and_announce → discover`，打印原始阶段结果并断言第二个节点发现公布 peer；不依赖公网 bootstrap。
- [x] 给 `tools/bep05-lab` 增加负向实战：使用错误 token 发送 `announce_peer`，确认 server 返回 KRPC protocol error，且 peer store 不记录该地址；合法 peer 仍保留。
- [x] 在真实 magnet + 局域网 `x.pe` 下载中修复恢复阻塞：当前显式端点清除同地址缓存旧 peer ID，避免动态 peer ID 被误当作 tracker 身份约束；静态 peer 会话结束且活跃数归零后按 1 秒退避重新入队，同时保留 tracker/PEX 候选的生命周期内去重。回归测试覆盖旧 ID 覆盖和同一 mock peer 二次连接；实战从 2 pieces 自动恢复的完整下载继续验证。
- [x] 修复 PEX session loop 的 wire 读取 cancellation-safety：原 1 秒 PEX tick 会取消已读入部分长度前缀/payload 的 `receive_next` future，导致下一轮从帧中间解析并随机报超长消息或错误 `PORT` 长度；现在由 `PeerSession` 跨 future 保存未完成帧字节和原始超时截止点，tick/PEX event 可以立即发送待处理 PEX，而后续读取仍从原半帧继续，且事件不会重置慢速 peer 的消息超时。回归测试覆盖分段 frame、即时 added/dropped、连续多帧缓冲和截断帧 EOF；真实 magnet 最终下载并校验 4,649,386,210/4,649,386,210 字节、4,435/4,435 pieces，中途一次静默会话由静态 peer 自动重连恢复，修复后未再出现 wire 帧错位。
- [x] 收紧静态生命周期的候选重试范围：仅启动时配置的 static/`x.pe` 端点可以在会话归零后重试，tracker/PEX 后续候选继续使用生命周期内地址去重；真实下载中 PEX 回传的本机实际网卡地址因此不会随每轮静态重连反复自连，本地 peer ID 握手保护仍保留。纯策略测试及真实 `connect_peer_batches` 四批输入测试均覆盖“static 尝试两次、PEX 只尝试一次”，3 个静态生命周期测试继续通过。
- [x] 修复重连握手宣告过期 bitfield：outbound batch connector 不再持有任务启动时的 `verified_pieces` 克隆，而是在每批 TCP 连接前从共享下载状态短暂加锁并复制最新 bitmap，网络 I/O 不持锁。动态快照测试覆盖同一来源从 `[false]` 更新为 `[true]`，connector/PEX cancellation-safety 与 3 个静态生命周期测试继续通过。
- [x] 限制静态重连失败状态与日志增长：outbound batch connector 按 `(IP, port)` 保留一条最新失败，首次失败记录 `error`，同端点后续失败只记录 `debug` 并原位替换；内存上限由重试次数改为生命周期内唯一端点数。四批输入测试确认 static 虽尝试两次但结果仅一条，PEX 仍保留自己的独立失败；2 个 direct connector 与 3 个静态生命周期测试通过。
- [x] 防止慢连接期间重复排入 static batch：connector 用共享 `AtomicBool` 覆盖整批 TCP connect/握手期，重连 watcher 仅在 active sessions 为 0 且没有连接进行中时补充候选；失败后下一次 tick 仍可重试，成功后由 active-session 状态接管。四种 active/connecting 组合边界测试、真实 tick/channel 测试（in-flight 期间不发送，清零后发送）与 3 个本地 TCP 静态生命周期测试通过。
- [x] 对照 BEP 5 原文和当前路线完成审查：发现 KRPC `v`、BT `PORT` 扩展、torrent `nodes`、bucket refresh、启动 self lookup 与路由持久化尚未覆盖；BEP 32 和公网 bootstrap 边界已明确，BEP 5 暂不提交。

测试速度优化（不缩短生产 timeout）：

- [x] `ReqwestTrackerHttpClient` 改为第一次真实 HTTP announce 时才构造 `reqwest::Client`；`start_prepared` 测试通过可控 runner 聚焦共享状态与停止状态机，耗时由约 11.26s 降为 0.00s。
- [x] 拆分 `manager_starts_torrent_from_source_and_does_not_register_invalid_source`：missing source 与“不注册任务”保留为模块单元测试；有效 source 迁到 `tests/task_manager_tools_test.rs`，测试内启动 `tools/bep03-lab/tracker.mjs`，使用工具已有的 BEP 15 UDP fixture 等待真实 `peer started` announce 后验证注册/共享状态。原 HTTP fixture 的约 13.5s 耗时来自 `reqwest::Client::new()` 读取系统代理而非测试行为；改用同一真实工具的 UDP 路径后约 0.39s，且不改变生产代理配置或 timeout。
- [x] 优化 lifecycle 的 PEX 集成式单元测试：初始 peer 不再固定保活 1s，而是通过共享 `Notify` 等待 introduced peer 完成握手；保持“初始连接在线直到 PEX peer 连通”的因果关系，不缩短生产 timeout。
- [x] 重新测量全部单元测试：550 个测试由约 10.8s 降至约 0.59s（约 94.5%）；剩余波动主要来自真实 DHT TTL 跨秒验证。为避免仅追求计时而引入测试时钟架构，速度专项到此结束，恢复 `tools/bep05-lab`。

本地资料目前收录上述 16 个 BEP。完成这些协议后，再盘点是否扩展到本地目录之外的 BEP；不会在基础下载链路尚未工作时扩大范围。

## 暂缓的优化清单

- 更大的读缓冲、并行哈希和内存预分配策略。
- 多 peer 并行调度、稀有优先、endgame 优化。
- 错误类型统一、模块重构和公共 API 美化。
- magnet CLI 的二次启动测试在完整并行运行中偶发看到第二项选择尚未落盘（已出现于 selection 与 cached-peer resume 两条案例），单独复跑通过；后续单独诊断共享的状态持久化等待条件。
- 清理严格 `cargo clippy --all-targets -- -D warnings` 报告的历史 lint；当前包含旧模块的类型复杂度、参数数量、可简化控制流和 API 风格提示，不在 BEP 9 收尾中穿插重构。
- 数据库/更复杂的任务持久化。

这些项目可以记录问题，但在协议功能完成前不作为当前任务。
