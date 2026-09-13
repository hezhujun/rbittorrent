# Peer 无数据现场分析（2026-09-13）

本次仅分析，未修改生产代码、重启或部署服务。保留上轮未提交修改。

## 结论

上轮补全的共享 DHT 正在运行，但持续供数能力没有恢复正常。候选发现、传输建立、BitTorrent 握手和有效 block 是不同阶段，不能以少量已完成 piece 或成功 peer cache 证明当前在线且持续下载。

现场 API/Web 均 active。开始检查时三个任务完成位为 1717、6、5；相比上轮最后的 1716、5、5，仅增加 1 个 2 MiB piece 和 1 个 256 KiB piece。DHT 最近每轮仍返回大任务 34–85、中任务 14–29、小任务 8–16 个候选，没有发现“DHT 又停止查询”的证据。

## 分层证据

近期约 15 分钟日志窗口中，有 586 次 peer transports timed out、88 次 TCP refused/uTP timeout、68 次 connection reset、27 次 handshake early EOF、16 次未读完 frame、11 次无进展退出，以及 8 次 uTP STATE phase 错误。这些是可重复的日志事件，不是独立 peer 数，也不能直接作为成功率分母。

稍后滚动 15 分钟窗口内，190 条结束会话中只有 14 条收到有效 block，累计 accepted bytes 为 8,044,544。统计不包含尚未结束的连接；0 block 会话也不必然都是坏 peer，但足以说明大量短连接没有转化为下载。TCP socket 快照仍有一个 ESTABLISHED 的远端连接，因此不能把现场一概描述为“从未连接成功”。

### 1. 大量候选不能建立或保持可用会话

连接超时只能确认预算内未建立传输，不能仅凭它区分离线 endpoint、NAT、过滤、网络丢包或本地 uTP 缺陷。一次短 TCP 探针对 `203.0.113.30:20058` 收到了 info hash 匹配的 BitTorrent handshake，随后远端 reset，复现了握手后被关闭的情况；它不是 DHT 没找到地址。

### 2. 确认一个扩展字典排序兼容性问题

`203.0.113.43:31943` 在日志中约每 31 秒重新连接，并反复因 `dict keys are not sorted` 被关闭。TCP 探针收到 hash 匹配的 handshake 和 BEP 10 extension handshake（message 20、extension 0）。顶层键 `m,p` 有序，但 `m` 内顺序为 `ut_pex,ut_metadata`，不符合字节字典序。

`src/peer/extension.rs` 使用 `BencodeValue::decode`；`src/bencode.rs` 对包括嵌套字典在内的键顺序强制检查并返回错误，随后 session 退出。这是从真实 wire 到代码的确定因果链。发送方格式非规范，当前严格拒绝符合 bencode 排序约束，但会牺牲这类客户端的互操作。

第二次探针允许解析该扩展顺序，发送空库存及 Interested。远端随后发回 Interested 和 bitfield，声明 5336/5337 片，但始终没有 Unchoke，随后主动关闭。因此只能确认“严格解析使连接提前退出”，不能声称“修复排序即可从此 peer 下载”。其自报客户端前缀也不能作为软件身份认证。

建议后续独立测试只放宽 peer 扩展字典的键顺序，同时拒绝重复 key、非法类型、越界与截断；不要放宽 torrent metainfo 的严格解析，也不要对所有协议错误直接吞掉。需要再验证该端点是否真实供数。

### 3. uTP 仍有疑点，但当前证据不能给出具体修复

日志有 STATE invalid phase 和少量 FIN payload 错误，需关联 connection ID、sequence/ack、连接/关闭阶段及 TCP 对照，才能区分实现状态机问题、乱序迟到包与畸形远端。不能把这些事件全部归因于公网质量，也不能据此直接调整拥塞窗口。

## 优先顺序

1. 用捕获的扩展握手做独立兼容性回归，限定解析范围；验证连接保持与真实供数，不能只看不再报错。
2. 给既有有界会话汇总补充 task hash、choke/interest、可用未完成片数、已发送/排队请求数和最老请求年龄，定位可连接 peer 为什么没有有效 block。
3. 选择已验证供数的同一远端，串行比较 TCP/uTP，再分析状态机错误。当前没有证据支持优先放大 Request 窗口或修改 checkpoint。

[BEP 10](https://www.bittorrent.org/beps/bep_0010.html)说明扩展握手的帧结构及 `m` 映射。[libtorrent 当前 bdecode 文档](https://www.libtorrent.org/reference-Bdecoding.html#has_soft_error)提供非致命 bencoding 错误机制，但本轮未成功取得 2.0.12 源码，也未安装现场 Python libtorrent，因此未将其泛化成该版本对当前报文的实测结果。

原始扩展 payload 保存在 Debian `/home/user/rbittorrent-peerdiag.7bUkCs/handshake-cc9c21754cb91395da3ae9ffeda58ae143639d10.bin`（0600）。本轮未读取服务密码或认证 token。
