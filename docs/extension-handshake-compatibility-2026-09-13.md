# BEP 10 扩展握手键顺序兼容（2026-09-13）

## 范围与证据

保留 `codex/dht-discovery` 上一轮 DHT 修复及全部未提交文档。本步只改变 BEP 10 扩展握手接收端的字典键顺序要求，没有改变 torrent/metainfo、DHT、PEX/TEX payload 或 metadata header 的解析规则，也没有放宽 peer 消息顺序。

现场 peer `203.0.113.43:31943` 的 45-byte payload 为 `d1:md6:ut_pexi1e11:ut_metadatai2ee1:pi31943ee`。顶层有序，嵌套 m 映射的 `ut_pex` 在 `ut_metadata` 前，违反规范字节字典序，旧 session 会报 `dict keys are not sorted` 并退出。这是对非规范发送者的有限接收兼容，不是修改 bencode 规范。

## 实现

`BencodeValue` 内部显式区分 Sorted/Any 字典键顺序。新增仅 crate 内可用的 `decode_peer_extension`，允许嵌套无序键但仍拒绝任意位置重复键；保留整数规范格式、字符串精确长度、完整结构、尾随数据等检查。BTreeMap 编码始终输出有序字典。

只有 ExtendedHandshake 的通用映射、listen port、reqq、upload_only、tracker hash 五个读取入口使用此模式，避免第一遍解码通过后被另一个字段读取器再次拒绝。公开 `decode`、`decode_prefix` 和 `location_value` 继续严格排序，原始 info hash 路径不变。

## 测试

先补测试再修改：两个新正向回归在旧生产代码上均因排序错误失败。修复后：

- 顶层/嵌套无序 handshake 的五个字段入口通过，同一 bytes 在严格 decode/prefix/location 接口仍拒绝。
- 顶层和嵌套非相邻重复 key 明确返回 duplicate dict key；非规范整数、截断、尾随垃圾、错误类型和越界 extension ID 继续拒绝。
- 本地 duplex wire 以现场原始 payload 开始，随后 Bitfield、Interested、Unchoke、Request、Piece；5-byte piece 哈希和落盘正确。
- 完整默认与集成测试 1558 passed / 0 failed / 8 ignored，30 个套件；lib 1396 passed / 3 ignored，service 78 passed。严格 Clippy、fmt、diff 检查通过。
- Debian 原生 release 构建通过，128 个 Rust/Cargo 文件与本地校验一致。

## 真实端点探针及限制

使用新生产库的 PeerSession 独立 TCP 探针（12 秒上限、不修改正式数据）成功解析现场握手，得到 ut_metadata=2、ut_pex=1。随后远端先发 Interested，再发 Bitfield，触发现有 `bitfield must be the first peer message` 检查。对端仍处于 choke，未观察到供数。

因此本步确认修复了第一处解析中断，并由本地 wire 证明后续有效协议可完成下载；不能声称这个真实端点已能下载。Bitfield 初始化顺序兼容需要单独定义允许前置的消息、重复库存与 Fast 初始声明约束，先补测试，再决定是否放宽。不能通过整体忽略协议错误解决。

Debian 探针代码和可执行文件位于 `/home/user/rbittorrent-peerdiag.7bUkCs/examples/extension_probe.rs`、`extension-probe`。它直接链接本次 release 库，不是自写 Python 宽松解析器的替代结果。

## Debian 公网验证与部署

使用官方 Ubuntu 24.04.4 server torrent 的原始 info（SHA-1 `62a4d9e139f3315f8716bcccca0cc984a9809da1`），去掉 Tracker 后进行 120 秒隔离 DHT 下载，使用独立目录与端口。约 80 秒采样首次出现在线 peer，峰值 4 个；最后一次运行态采样完成 9 片，停止收尾后 11 片（2.75 MiB），全部独立 SHA-1 校验通过，冷恢复仍为 11 片且 stopped。该短样本只验证发现、连接、供数与恢复链路，不能证明本次兼容提高吞吐；未进行新的 qBittorrent 串行性能对比。

证据目录：`/home/user/rbittorrent-peerdiag.7bUkCs/extension-dht/`，含 samples.json、final.json、validation.json、service.log。隔离服务已退出，正式数据没有用于此实验。

部署 SHA-256：`05d7ca7acf97f69d6e434a05656b7b1923b243bdc322aace830cf3540eeae7ff`。新建备份 `/home/user/.local/opt/rbittorrent/backup-extension-txxhyx9v`，包含替换前二进制和停止后恢复状态及引用 metadata。API 与 Web 均已显式启动并验证 active；API health 为 ok，Web HTTP 200，运行中 /proc/PID/exe 哈希与构建一致。部署前正式三个任务完成位计数为 1723、27、10，保留原内容、恢复状态与 qBittorrent。部署审计在 `deployment-extension.json`。

部署后短时观察正式完成位增至 1725、31、10。按当前 MainPID 过滤的 845 条日志没有排序或 Bitfield 首消息错误，但该 PID 尚未尝试上述目标 endpoint，因此不能以日志零计数推断其兼容已通过；该 endpoint 的结论仍以独立真实 PeerSession 探针为准。
