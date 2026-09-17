# Peer 写阻塞诊断与现场验证

## 修改与测试

wire 写超时保留原 TimedOut、最多 10 秒期限及一次编码/完整写入语义，仅附加 message_id、frame_bytes、timeout_ms。uTP ACK 重传/发送窗口超时增加 DEBUG：endpoint、连接 ID、phase、远端窗口、本地拥塞窗口、在途包数、pending_receives 数、收发 ACK、下一发送序号、RTO 与连续超时数。不记录 payload，不修改 FIN/RESET/重试规则。

先扩展阻塞写测试并观察缺少 message_id 的失败，再实现；该测试通过。uTP 135 项全部通过（首次沙箱拒绝本地 UDP，允许网络后重跑通过）；cargo clippy --offline --lib -- -D warnings 通过。工作区有其他并行速度显示改动；部署以 562d8cd 为基线，仅叠加本次 session 写诊断和 utp 日志，不包含速度改动。

## 部署

2026-09-17 00:36:56 HKT，PID 56494。SHA-256 `e1032ae38146de803c06ce6e2043d5947f14bdf024fc816220170eb1465c2b09`。备份 `/home/user/.local/opt/rbittorrent/backup-wire-diag-t7lwd_at`；源码 `/home/user/rbittorrent-build-wire-diag`。API/Web、用户电脑经 LAN 的页面与 API health 均正常，手动停止记录不变。补丁未提交。

## 现场结果（00:37—00:38）

- 00:37:51，`203.0.113.48:31815` 再次发生写超时：message_id=7，frame_bytes=16397，timeout_ms=10000。这是上传一个 16 KiB Piece，不是 Request。此前会话 accepted/committed 均为 13631488（13 MiB），生命周期 39109ms；payload I/O 1727447us，checkpoint 8581521us。上传阻塞导致有效下载会话退出已确认，不能由此断言远端 ACK 丢失的原因。
- 同一 endpoint 的 uTP 驱动随后仍在等 ACK：00:37:57 远端窗口 1048576、本地拥塞窗口 23614、2 个在途包、43 个 pending receives、RTO=8000ms；00:38:28 为 1 个在途包、45 个 pending receives、RTO=16000ms。证明上层退出后驱动仍有待处理发送，尚不能仅凭这些记录断言永久泄漏。
- `203.0.113.31:35784` 反复进入 send_window 等待：远端窗口 1048576，本地 congestion_window=0，无在途包。00:37:28 pending_receives=2；00:38:06 达 1351；随后降至127/269/62。send_ack 从3推进至16，说明既有恢复分支能推进，但零窗口停顿反复出现。pending_receives 是事件数量，不是字节数。
- 本轮未再次捕获 FIN 越界或 Piece 半帧 EOF，因此这两项根因仍未确认。未取得被动抓包工具/免交互权限；本轮证据来自实际生产日志与本地协议回归。

后续优先验证：上传背压与下载读取是否互相阻塞，拥塞窗口为何反复降零，以及应用退出时 uTP 驱动收尾期限。不应直接增大 10 秒写入超时、放宽 FIN 窗口或把新增吞吐归功于日志补丁。
