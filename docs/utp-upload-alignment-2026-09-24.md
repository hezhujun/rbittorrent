# uTP 上传与下载链路对齐

## 排查结论

上传并没有独立的旧 uTP 驱动。`SharedUtpService` 的入站 accept 和出站 connect
都进入 `registered_session_into_stream`，共用状态 actor。因此已有双向推进、
固定重传截止时间、迟到 STATE ACK、FIN/RESET 与路由释放修复同时作用于上传。
生产 v1/hybrid 的 Piece 发送已经使用 `PeerSession::write_wire`，写入时有界预读
对端原始帧，最多十秒（或更小配置时限），磁盘和网络 I/O 不持有共享任务锁。

纯 v2 的上层存在实际遗漏：`receive_next` 会将 Request 放入 `pending_uploads`，
但 `run_with_shared_v2_state` 没有消费队列。边下载边上传及超级做种均受影响，
与 TCP/uTP 选择无关。新增回归在旧实现中收到 KeepAlive 而不是预期 Piece，失败可复现。

## 修复

- v1/v2 共用上传准入、Choke/Allowed Fast、超级做种分片限制、Fast Reject、
  `write_wire` 与成功后出队/流量记账。仅根据文件布局选择 block 读取入口。
- v2 根据 `piece_location` 定位文件及文件内偏移，只读取请求的 block；拒绝
  未验证 piece、越界、零长度、超过 16 KiB、短读和父目录/叶子 symlink。
- v2 主循环在共享锁内取文件快照，锁外读取和发送，成功后短锁合并上传增量、
  显示速度采样与会话统计。发送失败或超时不出队、不增加上传量；沿原错误路径结束会话。
- 不放宽 uTP ACK、FIN、RESET 校验，不改变下载请求窗口或五秒显示速度算法。

## 验证

- 旧实现回归：合法 Request 未返回 Piece，收到 KeepAlive，1 failed。
- 新增八项回归覆盖：v2 边下载边上传和超级做种、文件边界/Fast 拒绝、发送超时、
  非法长度/短文件、symlink、同文件第二片偏移、Choke/Allowed Fast/超级做种限制、
  真实 loopback uTP 上传。
- 真实 uTP 场景分别从 v1/v2 上传 128 KiB，4096 字节接收窗口；对端先发送全部
  Request 和交错 KeepAlive，再接收 Piece，两个方向的数据都超过驱动缓冲容量。
  验证完整 payload、块顺序、累计上传量及共享锁可用。
- uTP 原有 141 项通过。首次受限运行的 64 项失败均为 socket 权限拒绝；允许本地
  UDP 后完整复跑通过。一次后续编译因磁盘空间不足失败，清理本项目编译缓存后继续。
- `cargo test --offline --lib peer::session::tests -- --test-threads=4`：224 passed / 1 ignored。
- `cargo clippy --offline --all-targets -- -D warnings`：通过。
- 两个修改的 Rust 文件 `rustfmt --check` 和 `git diff --check`：通过。
  全仓 `cargo fmt --check` 仍报告原有 `src/discovery/store.rs:336` 格式差异；该文件保持原样。
- `cargo test --offline --test bep29_stream_soak_test -- --test-threads=4`：6 passed，覆盖双向 1 MiB、DATA/ACK/FIN/FIN-ACK 丢包及关闭。
- 本次运行定向回归，未重跑全仓默认测试。

## 边界

本步补齐文件 payload 上传，不扩展 BEP 52 metadata/hash-tree 的供应能力。
普通 v2 下载完成后退出的 runner 策略保持；持续做种仍使用已有超级做种模式。
独立教学辅助函数 `run_upload_session` 不在生产 listener/runner 调用链中，
不能把它与生产 `PeerSession` 的超时和双向读写保障混为一谈。

尚未部署，也未进行公网第三方客户端上传验收；本地 UDP 通过不能证明公网吞吐提升。
