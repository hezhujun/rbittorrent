# uTP 接收窗口恢复与 Oracle 任务诊断（2026-10-14）

## 问题与证据

Oracle 的供数连接出现明确的 `Ahead(1026)`：缺口后的 DATA 超出本地 1024 位 SACK 范围，旧实现将接收边界直接作为致命错误，结束双向连接。SACK 从 ack+2 开始，最后可表示 ack+1025，本身没有位序偏移。

独立本地复现使用 1 MiB 接收窗口和 528 字节 payload：缓存 1024 个乱序包后仍通告 507904 字节（496 KiB），下一包触发错误。保留状态后补齐缺包可以连续交付 541200 字节。该数字是复现结果，现场未记录实际 advertised window；不能据此断言网络原始丢包原因。乱序缓存未满也可能越过序号范围。

## 参考实现

- [libtorrent RC_2_0](https://github.com/arvidn/libtorrent/blob/3f5989b607bc0d7622e846afc06966a7533e693f/src/utp_stream.cpp)：超出 reorder horizon 时丢弃包并保留连接；超出字节接收容量时也丢弃。不是通过无限扩大缓存解决。
- [rqbit 的 librqbit-utp 接收器](https://github.com/ikatson/librqbit-utp/blob/06e1c53c8df6edb2830d6aab64a6d4bed8479908/src/stream_rx.rs)：重组窗口满或偏移越界返回 Unavailable，而非传输错误。
- [rqbit 调度器](https://github.com/ikatson/librqbit-utp/blob/06e1c53c8df6edb2830d6aab64a6d4bed8479908/src/stream_dispatch.rs)：忽略 Unavailable，不重启接收活跃计时；乱序队列存在时及时发送 ACK。
- [BEP 29](https://www.bittorrent.org/beps/bep_0029.html)：wnd_size 以字节计，ACK/SACK 以包序号计。

本项目采用窄化的容错边界：仅合法 Connected 且未进入 FIN 的明确超窗 DATA 丢弃 payload、回当前 ACK/SACK，不增加缓存、不推进接收 ACK、不将丢弃当作下载进展。合法反向 ACK 的处理仍独立保留。公共批次发送 helper 同时改为绝对重传期限：定时器优先于持续可读包队列，只有新确认上传数据才续期，避免非致命丢弃包洪流饿死重传；生产 stream actor 原有独立绝对期限保持。非法 ID/扩展、歧义序号及关闭边界保持严格。

## 909a4643fae33fd05652e5670a53f69be6dc701f

不能将这个任务归因于上述超窗缺陷。部署前后一小时的已结束 uTP 会话共 47 个：25 次 peer message timed out、9 次 download stalled、9 次对端 RESET、4 次正常结束；全部 accepted_bytes/committed_bytes 为 0。发生 Ahead(1026) 的供数 peer 属于另一个任务。

2026-10-14 14:48:27–15:08:27 UTC 的只读采样中，该任务 12 个已结束 uTP 会话仍无有效下载字节：7 次消息超时、5 次约 180 秒无下载进展释放连接。不能将同 endpoint 上其他 torrent 的底层错误归入此任务。

2026-10-14 15:11:45 UTC 的只读持久状态：536 片已验证 535，仅缺最后一片（零基索引 535），left=1,218,392，downloaded=1,121,976,320，total=1,123,194,712；历史累计 uploaded=1,363,120,174 字节，不能说从未上传。该累计值不证明最近失败的会话上传过。

旧失败摘要没有上传量和 choke/interest 状态，无法证明失败前是否上传，也不能确认对端没有最后一片。本轮补充结束摘要中的 uploaded_bytes、pending_requests 与双方 choke/interest，成功和失败路径都输出，复用原有遥测计数，不改变上传策略。现有 180 秒下载停滞策略未考虑上传进展；是否实际打断此任务上传仍待证据，未借此次修复放宽该策略。

## 验证与部署状态

- 新增 6 项回归：序号边界/回绕/非法包、满窗口恢复、稀疏越窗、双向 ACK 与计时、真实 UDP stream 恢复及不重复交付、公共批次发送的到期优先重传。
- `cargo test --locked --offline --lib utp:: -- --test-threads=1`：149 通过，0 失败。
- `cargo test --locked --offline -- --test-threads=1`：2076 通过，0 失败，10 项按原条件忽略；含真实 TCP/uTP/共享 UDP 端口和服务进程集成。
- `cargo clippy --locked --offline --all-targets -- -D warnings`：通过。
- 4 个改动 Rust 文件的 rustfmt 检查及 `git diff --check`：通过。

本地日志位于 `/tmp/rb-utp-window-fix/`。未修改服务器配置、未登录 API、未重启服务、未部署；不宣称公网吞吐改善或 909a 最后一片已经恢复。
