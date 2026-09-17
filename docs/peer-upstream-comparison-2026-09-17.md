# 对照 libtorrent / rqbit 的 peer 收发实现

2026-09-17 阅读官方源码。libtorrent 固定 v2.0.12（与先前 qB API 报告的库版本一致）；rqbit 与其 utp 库为当时 main 页面，不是版本固定的复现实验。本次只做源码对照，不更改线上策略。

## 拥塞窗口与计时

libtorrent `utp_stream.cpp` 的 LEDBAT 调整将 cwnd 下限钳制为1 MSS，并明确说明区别于允许降零的BEP29，用于避免等待超时恢复。其有效入站报文处理仍更新 m_timeout。因此 rb 固定恢复期限修复有本地失败/通过证据，但不能称为直接复制 libtorrent；不能脱离非零窗口下限而只照搬其入站刷新计时方式。

rb 当前按BEP29保留降零，固定期限是这一设计下的修复。采用1 MSS下限属于独立拥塞控制策略变更，应另外测试并说明与本地BEP文本的差异。

来源：https://github.com/arvidn/libtorrent/blob/v2.0.12/src/utp_stream.cpp （do_ledbat、incoming_packet、tick）

## Peer 收发

libtorrent peer_connection 分别驱动 setup_send/async_write_some 与 setup_receive/async_read_some，各有上传/下载通道状态。rqbit peer_connection 的 manage_peer 持有独立 reader/writer future，通过tokio::select并发推进；writer处理发送队列，reader读取并处理消息。其默认读写超时仍10秒，任一future退出会结束manage_peer，所以“分离收发”并不等于忽略真实写失败。该rqbit入口使用UnboundedReceiver，rb不应照搬无界队列。

rb当前会话处理上传时await write_wire，在这段期间不继续同一会话的读取；uTP驱动又在send_bytes/send_batch等待ACK期间把收到的数据放进pending_receives，待发送结束再交付应用。这两层都需独立验证；仅拆peer reader/writer不能保证下层ACK等待积压问题消失。

来源：https://github.com/arvidn/libtorrent/blob/v2.0.12/src/peer_connection.cpp
来源：https://github.com/ikatson/rqbit/blob/main/crates/librqbit/src/peer_connection.rs

## 重传和收尾

libtorrent tick检查总连续超时及单包num_transmissions，对DATA/SYN/FIN有重试上限，超过后进入error_wait并回调错误。rb目前send_batch循环按RTO重传，handle_timeout增加consecutive_timeouts并扩大RTO，但该路径缺少次数耗尽退出；UtpStream上层drop时，driver若仍在等待ACK，不能立即回到duplex读分支观察关闭。现场已见上层退出后继续ACK等待，与该代码结构一致；这不等于已证明永久资源泄漏。

建议分步：先补“停止ACK后重试耗尽、上层drop后driver/route有界退出”的回归并修复；再实现有字节上限的发送队列和独立收发，保持帧顺序、Fast账本、Cancel竞态和半帧写错误即断开；最后独立评估LEDBAT 1 MSS下限。不得用延长10秒写超时代替这些修复。

rqbit的librqbit-utp另有stream_rx/stream_tx/stream_dispatch，lib.rs仍标记LEDBAT TODO；本次未取得dispatcher正文，不对其重传/取消细节作结论。
来源：https://github.com/ikatson/librqbit-utp/blob/main/src/lib.rs
