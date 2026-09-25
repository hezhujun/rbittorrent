# uTP 异常 FIN 丢包容错（2026-09-25）

用户授权对齐 qB 的异常 FIN 容错。本步在生产 `process_session_packet` 的 FIN 分支、严格关闭状态转换前分类报文，不改 `accept_fin_and_build_ack` 的合法 FIN 接受规则。

## 范围

先验证 FIN 类型、接收 connection ID 和扩展结构。仅 Connected、没有本地在途 FIN、没有已记录 EOF 时：

- ACK 落后累计 DATA ACK 超过三个序号：丢弃整包。
- ACK 超前于实际最后发送序号：丢弃整包。
- FIN 序号 Equal/Behind，或 Ahead 距离超过原允许的 1025：丢弃整包。
- ACK 或接收序号恰好相距 32768（方向歧义）：不推断新旧，保留原路径。

返回 Pending，不发送 ACK、不交付 FIN payload、不更新接收/发送队列、累计 ACK、EOF、phase、窗口、RTT、活动时间或重传计数。DEBUG 记录丢弃原因与头字段。错误 ID/扩展仍拒绝；FinSent/FinReceived/Closing/Closed、重复 FIN、RESET、DATA、STATE 的处理保持原规则。

原窗口内 Ahead 1..1025 的 FIN 仍经过严格关闭逻辑，包含“FIN 早于已缓存 DATA”的冲突校验。容错不表示相信报文，也不扩大接收窗口。

## 参照及差异

[libtorrent 2.0 源码](https://github.com/arvidn/libtorrent/blob/RC_2_0/src/utp_stream.cpp) 在 FIN 转换前丢弃超前/过旧 ACK 和超过乱序容量的报文。本次借鉴丢包保留连接的原则，但只作用于 rb 的 Connected FIN，保留 rb 固定窗口、歧义边界与严格结构检查，不声称逐行复刻 qB。

线上历史异常的 ACK=1、约十秒集中出现等证据仅提示旧连接状态假设。本次解决“异常包直接中止会话”的可复现行为，不证明远端为什么发送这些 FIN，也未额外向公网发探针。

## 验证

新增普通/16 位环绕、空发送队列/有在途 DATA 的会话回归：连续注入五类异常 FIN（含 payload、零窗口），断言整个 UtpConnection 完全不变、无回包；随后合法 DATA 正常交付、ACK 结算，合法 FIN 正常 EOF。另覆盖 1/1025 窗口边界、三个旧 ACK 的容忍边界、歧义、错误 ID、非法 SACK 和关闭阶段。原错误上下文回归改为仍拒绝的歧义序号。

143 项 uTP 回归、完整 `cargo test --locked`（1713 passed / 9 ignored）、严格 `cargo clippy --locked --all-targets -- -D warnings` 均通过。修改文件 rustfmt 与 `git diff --check` 通过。macOS 测试链接仍有既有 __eh_frame 大小告警，不影响通过。测试输出保存在 `/tmp/rb-fin-tolerance-tests.log`、`/tmp/rb-fin-tolerance-full.log`、`/tmp/rb-fin-tolerance-clippy.log`。已提交 `ccaf390` 并部署 Debian，原生 143 项 uTP 通过，见 [部署验收](deployment-fin-tolerance-2026-09-25.md)。
