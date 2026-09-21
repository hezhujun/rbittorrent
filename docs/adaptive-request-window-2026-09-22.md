# 下载请求窗口按有效供数能力调整

## 行为

解决慢速 peer 持续供数时，旧窗口每 block 增长导致请求排队超过 60 秒的问题。普通 Request 字段 piece_index/begin/length 不变，每 block 通常 16 KiB。

独立 DownloadRequestWindow 从首个成功写出的 Request 开始计时；前三秒保持初始 16、每有效 block 加 1、上限 128 的启动增长。随后使用三个完整秒的有效 payload 总字节，按 `ceil(bytes / 16384)` 得到约三秒工作量，限制 2..128，再服从 peer reqq。采样仅固定四个桶（当前秒加三个完整秒），时间跳跃最多清四桶，不随 block 数分配内存。缩小窗口只停止补发，已发送请求保持原顺序和 Fast 账本；无完整新 block、重复/迟到无匹配请求的 Piece 不增加采样。

本次采用固定三秒启动期，不宣称完全复制 libtorrent 的速度趋稳判定。显示速度仍使用原五秒加权；单请求 60 秒、无进展规则、partial cache、checkpoint 与 claims 不变。Rust 知识点：会话私有状态、固定数组、Tokio 单调时钟与虚拟时间测试。

## 验证

真实 PeerSession + duplex 以 Tokio 虚拟时间模拟供数，4 MiB/256 block 经过原 PieceDownloadPlan 整片哈希。慢速回归先失败（旧窗口持续过大），修复后连续每秒 16 KiB 供数无提前停滞，30 秒后在途最多 4；快速 20ms/block 用例覆盖 128 上限和 reqq=8，完整分片成功。窗口单测验证启动期从 Request 而非会话创建计时、高速历史过期不重新进入增长期。已有漏块回归继续约束：其他 block 进展不能隐藏单请求过期。

定向 request_window 3 项、paced_supplier 2 项通过。完整 `cargo test --locked` 1671 passed / 9 ignored，严格 Clippy、本步 rustfmt 与 diff 检查通过。

## 部署

计划与已提交 PEX 冲突隔离 a10a476 一并部署。只读预检：运行 SHA abd0f59b805b8cfec0e9f3b28f1f33a1abdc9165df06de8f67284b3bbf753ce4，API/Web active，213bb2… 5 片、6394… 281 片，原 user_stopped 记录保留。自动审批要求具体源码上传授权，已向用户确认；此时未上传或切换。

## Debian 原生构建完成，切换待授权

用户明确授权四个 Rust 源文件发送到既有 Debian 构建目录后，已上传 session.rs、pex.rs、mod.rs、request_window.rs。原生 `cargo test --locked --offline --lib peer::` 398 passed / 1 ignored，离线 release 构建通过。候选二进制 SHA-256 `fe62d5a66d1a328c6abc6604af3a922739c4f2ecf9fbec5a88a9fbd8c84151c2`，位于 `/home/user/rbittorrent-build-212fbf6/target/release/rbittorrent-service`。

2026-09-22 00:16:34（Asia/Shanghai）切换前观察：213bb2… 6 片、25,165,824 bytes；6394… 285 片、1,195,376,640 bytes；最近五分钟日志出现 4 次 peer download stalled、0 次 PEX 相交错误、0 次 FD 耗尽。该计数是服务范围，不等于同一个 task 的计数。

自动审批认可四个文件授权，但因额外的 `/tmp/rb-deploy-window.py` 未单独列入授权，拒绝组合上传命令。随后仅上传已授权四个文件并构建，没有变通上传脚本；已向用户请求该脚本上传至同一目录 deploy-window.py 并执行的具体授权。构建结束时安装 SHA 仍为 abd0f59b…，API/Web active，未切换、未重启。本段替代前文“源码尚未上传”的阶段状态。

## 2026-09-22 00:26–00:30 正式部署与现场验证

用户明确授权上传并执行部署脚本后，已完成切换。备份 `/home/user/.local/opt/rbittorrent/backup-window-vl54h1k7` 保存旧二进制、停机前后 JSON 与 checkpoint metadata。旧 PID 17830 正常停止，新 API PID 41327、Web PID 41427；运行 SHA-256 `fe62d5a66d1a328c6abc6604af3a922739c4f2ecf9fbec5a88a9fbd8c84151c2`。包含 a10a476 PEX 隔离与 ab79fcd 自适应窗口。

五个任务 ID 恢复一致，分片/累计下载未回退，认证摘要与 user_stopped 记录不变；API health 正常、Web HTTP 200、匿名受保护接口 401。原活动任务自动恢复，Web 因 Requires 随 API 停止后已显式启动。FD 限额仍为 1024/524288，没有提高；启动 60，后续采样 44。

以正常停机后的 checkpoint 为准：213bb2… 8→9 片（33,554,432→37,748,736 bytes），6394… 289→290 片（1,212,153,856→1,216,348,160 bytes）。213 的同一 session 0 / 203.0.113.38:44037 TCP 从 16:27:20Z 收数，16:30:04Z 仍持续；已补齐 piece 1044 并开始 piece 34，超过原来的 79–85 秒退出点。本轮完整分片包含旧 partial 数据，不能把新增 4 MiB 当作纯本轮网络吞吐。

截至 16:30:36Z（00:30:36 本地），新 PID 日志中 stalled、PEX 冲突退出及 FD 耗尽均为零；也未再次遇到需要丢弃的冲突 PEX，因此其公网容错分支尚未触发验收，仅有离线回归证据。另一个供应者 203.0.113.23:58907 uTP 会话发生 wrong ACK 的零窗口更新错误并退出后重连供数，属于独立未解问题；不放宽 uTP 校验。本次证明部署和短窗口供数/整片恢复，不证明所有连接错误消失或优于 qB。

本段替代前述未部署/待授权阶段状态。
