# Peer 会话日志与剩余问题分析（2026-09-20）

## 本步改动

v1/hybrid/v2 已建立下载会话使用独立 tracing span：task_id、wire_info_hash、session_id、peer、transport。异步 future 用 Instrument 进入上下文，JoinSet 返回时携带同一个 span，收尾失败/成功日志不丢失归属。完整 v2 task ID 与 20 字节 wire hash 分开记录。JoinError 无法恢复具体会话时至少记录所属 task_id，不伪造会话编号。

v1 summary 移到部分分片缓存收尾之后，避免缓存失败时 summary 仍写 failed=false。不新增逐 block 日志，不记录 payload、Tracker URL 或凭据。

uTP DATA 校验拒绝时记录连接 ID、包序号/ACK、本地接收 ACK、序号关系、phase、FIN 序号、乱序队列数及 payload 长度。原错误及 1024 包窗口、FIN/RESET 规则保持。uTP actor 在会话分配前创建，这条低层日志仍需按 endpoint/时间关联，不能声称已经拥有 task_id。metadata 和握手前失败也尚未全面覆盖此下载会话 span。

## 历史证据与限制

分析本地保存的 Debian journal（2026-09-17T17:17:12Z 至 2026-09-19T16:00:14Z）：按 peer session failed 计数，45 次包含 1024-packet receive window 的错误全部来自 203.0.113.28:28014。43 次前置会话汇总有 accepted_bytes > 0；例如 2026-09-18T01:22:01Z 会话已接收 17,317,888 字节、提交 17,301,504 字节，再发生窗口错误。因此此端点确实供数，不能将这些会话归为仅握手的无效候选。

首次 FD 耗尽为 2026-09-17T23:07:30Z，窗口错误区间为次日 01:19:06Z 至 10:45:38Z。时间重叠不证明 FD 耗尽导致窗口错误。日志缺失包序号，无法区分丢包形成过大间隙、旧连接包或状态处理缺陷；不据此放宽协议窗口。旧日志没有任务 hash，不能把该端点的全部故障归于 6394…。

本轮只读复查 Debian：PID 1609121，FD 18，自 2026-09-20 23:33:23 HKT 的 WebRTC 修复部署起，未见 Too many open files、窗口越界、peer session failed 或 WebRTC close failed；后台 metadata 日志持续存在。目标下载任务未运行，不能据此宣称下载恢复或 rb/qB 速度改善。

代码下钻另发现一个待观测分支：共享 UDP dispatcher 的单会话通道满时静默丢弃包（src/utp.rs 的 TrySendError::Full 分支）；默认容量 1024。丢包本身应由重传恢复，不能仅由这段代码证明窗口异常根因。未来需要有界的丢包计数与序号证据，避免逐包日志加剧负载。

## 后续验证

- 将本步日志部署后，在明确运行的下载任务上采集同一会话的供数、终止原因与 uTP 序号，复现窗口问题。
- metadata 阶段、握手前以及低层 transport 的跨层关联仍可补全。
- 6394… 停滞与 qB 的公平同窗口速度对照、长期 FD 压测仍未完成。
- 不改变无法确认停止原因的任务状态，不自动恢复用户停止的大任务。

## 验证

新增日志捕获回归验证两个独立任务的 JoinSet 收尾上下文不串行污染；定向测试通过。完整 cargo test --locked：1659 passed / 9 ignored / 0 failed；cargo clippy --locked --all-targets -- -D warnings 通过，两个 Rust 改动文件 rustfmt 检查通过。本步已于 2026-09-21 部署，见下节。


## Debian 部署（2026-09-21）

- 代码提交：`f4aee59`。保留线上 4fe05fc 基线及已部署 WebRTC 生命周期修复，仅叠加 src/peer/session.rs 与 src/utp.rs。
- Debian 原生 release 构建成功，日志归属定向回归 1 passed；未在 Debian 重跑完整测试。
- 二进制 SHA-256：`77aa329b7eabdb81b5f455ff222b373a63e60eee7ec9b733d1c93557159c8fee`。
- 备份：`/home/user/.local/opt/rbittorrent/backup-diagnostics-h2imcefi`；部署记录在构建目录 deployment-diagnostics.json。
- 原 PID 1609121 正常停止，新 API PID 1621497，Web PID 1621550。FD 起始 24；soft/hard 1024/524288 未改。
- API health 正常、Web HTTP 200、匿名受保护 API 401；5 个恢复 ID、已有分片、下载计数、手动停止和认证哈希核对通过。
- 用户已授权仅运行 6394… 做受控观察；既有 service.env 启动密码登录返回 401，未重置认证。已请求用户通过 Web 启动，等待运行态后采样；尚无新下载验收结论。
- 只读 10 分钟采样脚本已准备在构建目录 observe-diagnostics.py，尚未启动。
