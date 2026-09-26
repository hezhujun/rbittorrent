# Web peer 连接明细（2026-09-26）

## 行为

任务 Details → Peers 从地址/Peer ID 两列升级为连接明细表，参考 qBittorrent 的 peer 列表字段：地址、客户端、连接协议/方向、对端进度、上下行速度、上下行累计、连接时长、状态标志。点击表头排序，地址/客户端/Peer ID 筛选，展开每行可看 Peer ID、会话 ID、可用分片、待完成请求及双方 choke/interest 状态。地址列固定，窄屏横向滚动。手动添加 peer、未解析 magnet 的持久化提示、近期连接诊断保持原流程。

参考：[qBittorrent PeerListWidget](https://github.com/qbittorrent/qBittorrent/blob/master/src/gui/properties/peerlistwidget.cpp)。不是完整复制 qB：没有 GeoIP 数据库、文件相关度或贡献评分，因而不填造这些字段。

## 数据口径与代码路径

- `PeerSession` 持有独立、有界的 `PeerTelemetry`，调度器在握手成功后把同一个计数对象注册到 active peers，退出沿用原清理路径。v1/hybrid/v2 共用接收及写出统计点。
- 下载只累计通过请求匹配、加入分片计划的新 block，不计协议字节或重复数据；这些字节尚不代表整片校验成功。上传只在整个 Piece 帧成功写出后累计，写入失败不增加。累计仅属于本次连接，不持久化，不等于任务总流量。
- 显示速度复用现有 `TransferRateSampler`：最近五个完整秒，旧到新权重 1/2/3/4/5，固定除以 15；没有新 payload 最迟六秒归零，轮询不重复计数。
- 进度来自对端 Bitfield/Have/Have All/Have None 声明，不是本机验证结果；尚无库存时返回 null。客户端来自扩展握手 `v`，移除控制字符并最多显示 128 字符；没有声明则未知，不把 Peer ID 当作可信身份。
- `TorrentPeerSnapshot` 输出 camelCase 字段，原 `address`/`peerId` 保留。Web 接受旧后台缺少新字段并显示横线，同时拒绝负数、非法状态或不一致的分片数量。
- 使用现有展开详情的一秒轮询，不新增后台轮询。D/d、U/u 表示对应 interest 与 choke 组合，不保证当前正在供数；I 为入站，E 仅表示 MSE TCP。
- 连接快照锁内只做小型内存操作，不持有此锁执行磁盘/网络 I/O。

## 验证

- Web 151 项测试通过，覆盖旧 API、无效字段、数值排序、库存进度、状态标志和服务端渲染转义；typecheck、lint、生产 build 和生产代理回归通过。
- 本地生产 Web + 独立合成数据后台，浏览器实际验证任务详情 → Peer、升降序、IPv6 筛选、展开状态、中英文切换及视觉布局。示例不代表真实公网传输。
- Rust 最终完整回归 1719 passed / 9 ignored，严格 Clippy 通过；新增暂停时钟速度衰减测试、真实 duplex 会话客户端/控制状态、库存与下载记账断言、成功上传和 v2 写超时不记账断言。macOS 链接器提示测试二进制 unwind section 较大，不影响测试结果。

本步尚未提交、尚未部署 Debian/Oracle。需要同时升级 API 和 Web 才能显示完整字段。
