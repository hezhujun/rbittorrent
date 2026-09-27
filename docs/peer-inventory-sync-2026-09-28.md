# Peer 库存同步修复（2026-09-28）

## 问题与范围

Oracle 目标 82d0ca2345a9676c33125ea3e1e995df64c72b8d 已验证 839/839 片，Debian qB 却看到其库存 0%，新 TCP 控制握手也收到 HaveNone。现场证据见 [排查](oracle-upload-inventory-audit-2026-09-27.md)。本次仅修复库存公告，不改变 peer 发现、上传槽、速率限制或用户任务状态。

## 实现

- 普通 TCP 和共享路由（TCP/MSE/uTP）的生产接受循环使用共享库存源，每接受一个连接重新读取 `advertised_pieces`；独立协议测试/调用者仍可传固定切片。
- v1/hybrid WebTorrent 转发不再保存启动时的 Vec，每个新会话使用既有 VerifiedPiecesSource 获取最新库存。纯 v2 的生产连接入口原已逐连接读取库存，保持该行为。
- PeerSession 保存已成功公告的库存，握手完成时按实际初始公告初始化；成功写出 Have 后才更新记录。
- 共享 v1/hybrid/v2 会话订阅已有片完成广播，然后对照当前库存补齐握手交接间隙；普通通知和 Lagged 都触发差异补发。重复通知不会重复 Have，不在中途发送 Bitfield/HaveAll。
- 网络写入发生在共享锁外，超级做种沿用受控分配，不泄露完整库存。所有新增库存均来自已验证共享状态，未校验 block/partial 不会公告。

## 验证

定向 5 项库存测试通过，完整 peer 会话 231 passed / 1 ignored，完整 Rust 回归 1723 passed / 9 ignored；`cargo clippy --offline --all-targets -- -D warnings` 通过。新增回归覆盖同一个监听器先空库存、后完成的新连接；已有连接收到片完成广播、广播积压和启动交接后补发 Have；随后 peer Interested → Unchoke → Request → Piece 实际上传；纯 v2 的外部片完成通知。

首轮会话回归有 7 项测试因新增 Have 而失败：这些测试直接构造会话，省略初始库存握手。已增加明确的 Have 断言，原 Unchoke/PEX/上传/并发断言继续保留，复跑全部通过。

本步尚未提交或部署，线上 qB 互供需部署后独立验收。
