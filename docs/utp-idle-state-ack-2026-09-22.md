# uTP 空发送队列的迟到 STATE ACK 排查

## 现场证据与限制

部署后的 213bb2… session 1、203.0.113.23:58907/uTP 在 2026-09-21T16:28:58Z 退出，生存 43,225ms，接受 payload 409,600 bytes，错误 `uTP zero-window update has wrong ACK number`。同一事件在 driver/session 多层日志出现，不能按文本出现次数统计独立断线。之后 session 2 重连继续供数。

现有日志没有该 STATE 的 ack_nr、当前累计 ACK 或 wnd_size，不能确定现场是迟到旧 ACK、提前 ACK、半圈歧义序号，还是其他状态推进问题。远端没有现成 tcpdump/tshark，未安装软件、未抓取 payload，也未修改或重启生产服务。

## 已复现的本地问题

process_session_packet 对处于 Connected/FinSent/FinReceived/Closing 且没有在途 DATA 的一般 ST_STATE，调用 accept_zero_window_update。该路径并不要求 peer_wnd_size=0，因此错误名不能证明窗口真的为零。

有在途 DATA 时，accept_data_ack_at 使用 compare_utp_sequence，旧 ACK（Behind）不作为 fatal 错误；队列清空后，accept_zero_window_update 要求与 last_cumulative_data_ack_nr 完全相等，迟到旧 ACK 会使 driver/session 退出。STATE 是 UDP 报文，可以发生延迟、重复和重排，这种处理差异会把合法报文历史引起的迟到确认放大为断连。

本地临时 integration probe 使用公开 UtpConnection API：握手后连续发三包 DATA；先 ACK 第二包，再收到第一包的迟到 ACK，此时仍有第三包在途，正常接受；ACK 第三包清空队列后，再收到第二包的迟到 ACK，则抛出与现场相同错误。整个过程 peer_wnd_size=4096。`cargo test --locked --test utp_ack_reorder_diagnostic -- --nocapture`：1 passed，日志保存在本次工作临时文件 /tmp/rb-utp-ack-diagnostic.log。该 probe 断言的是现状，不应成为永久锁定缺陷的回归，因此运行后移除，源码在本文附录保留。

## 参考与下一步边界

[BEP 29](https://www.bittorrent.org/beps/bep_0029.html) 定义 STATE 为无 payload 的 ACK，ack_nr 是对端接收序号。[libutp](https://github.com/bittorrent/libutp/blob/master/utp_internal.cpp) 的 ACK 有效范围检查对越界包返回并丢弃；这里没有将该包直接升级为整个连接失败。只作实现比较，不表示 rb 应放宽所有序号校验。

建议先补 STATE 拒收上下文：peer、connection_id、packet ack、累计 send ack、next_send_seq、两者环形序号关系、phase、在途 DATA/FIN、原/新 window。仅有数值诊断，不记录 payload，不改变协议行为。

随后可单独修复已确证的迟到 ACK 路径：普通 Connected、空 DATA 队列、报文类型/连接 ID/扩展均合法、ACK 明确为 Behind 时丢弃整包，不回退 window，不刷新活跃/重传计时，不改变累计 ACK。Ahead、半圈 Ambiguous、畸形扩展继续拒绝；FIN/RESET 保持现有约束。测试需覆盖 65535→0 环绕、Ahead/半圈、旧 ACK 恶意 window、错误 ID/扩展及后续 DATA 继续收发。是否与本次公网事件相同仍须数值日志核对。本轮仅分析和本地复现，没有修改生产代码。

## 迟到 ACK 修复与 DEBUG 日志

用户要求对已确证问题修复后，本步在 accept_zero_window_update 中先执行报文类型、连接 ID 和扩展校验；仅 Connected、无在途 DATA/FIN、环形序号关系为 Behind 时直接丢弃，不更新连接任何字段。Equal 保持窗口更新原逻辑；Ahead/Ambiguous 及 FIN 各阶段仍拒绝。DATA 拒收边界及 RESET 路径没有修改。

实际会话的空发送队列 STATE 处理分支新增 DEBUG `uTP idle STATE ACK disposition`，action 区分 rejected/ignored_stale，包含 peer、预期/收到 connection_id、packet seq/ack、send_ack、next_send_seq、环形关系、phase、在途 DATA/FIN、已 ACK FIN、原/报文窗口与超时次数。只记录固定结构元数据和错误原因，不记录 payload 或扩展内容；报错不包装、不改变原错误文本。

新增三项回归：普通与 65535→0 环绕的迟到 ACK 被丢弃且整个 UtpConnection 前后完全相等，随后继续发包并获 ACK；未来/半圈 ACK、错误连接 ID、非空 STATE、错误 packet type、畸形 SACK、FIN 三阶段均拒绝且状态不变；通过真实 process_session_packet 路径接收迟到 STATE 后仍能交付后续 DATA。修复前 1 passed / 2 failed，失败均为原 wrong ACK 错误。最终 `cargo test --locked --lib utp::tests` 141 passed；完整 `cargo test --locked` 1674 passed / 9 ignored；严格 Clippy、rustfmt 与 diff 检查通过。

本步已部署 Debian 与 Oracle，见 [双机部署记录](deployment-idle-ack-2026-09-22.md)。已修复的是可重复触发的本地错误；原公网报文是否确为 Behind，仍需新日志证实。

## 临时复现源码

```rust
use rbittorrent::utp::{UtpConnection, UtpPacket};

#[test]
fn delayed_state_ack_changes_from_accepted_to_fatal_when_send_queue_drains() {
    let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
    let (_, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
    sender.complete_initiator_handshake(&state).unwrap();
    let first = sender.send_data(vec![1; 16], 20, 0, 4096).unwrap();
    let second = sender.send_data(vec![2; 16], 30, 0, 4096).unwrap();
    let third = sender.send_data(vec![3; 16], 40, 0, 4096).unwrap();
    let ack = |seq| UtpPacket { header: rbittorrent::utp::UtpHeader {
        ack_nr: seq, ..state.header
    }, ..state.clone() };
    sender.accept_data_ack(&ack(second.header.seq_nr)).unwrap();
    assert_eq!(sender.in_flight_data_packets(), 1);
    sender.accept_data_ack(&ack(first.header.seq_nr)).unwrap();
    println!("delayed ACK with one DATA in flight: accepted");
    sender.accept_data_ack(&ack(third.header.seq_nr)).unwrap();
    assert_eq!(sender.in_flight_data_packets(), 0);
    assert_eq!(sender.peer_wnd_size(), 4096);
    let error = sender.accept_zero_window_update(&ack(second.header.seq_nr), 50).unwrap_err();
    println!("delayed ACK after send queue drains, nonzero window: {error}");
    assert_eq!(error.to_string(), "uTP zero-window update has wrong ACK number");
}
```
