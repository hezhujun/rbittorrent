# Tracker / peer 连接修复与进一步取证（2026-09-25）

前置证据见 [连接审计](connection-audit-2026-09-25.md)。修复已提交为 `89d7677` 并部署 Debian；部署前分析未重启或修改任务，随后授权切换及验收见 [部署记录](deployment-connection-repair-2026-09-25.md)。不能用本地测试声称线上吞吐已经改善。

## 确定的实现修复

1. **Fast Reject 保留部分片。** Reject 只结算被拒绝的请求，保留 active/prefetched 计划、已收 block、claim 与 peer 库存。被拒 block 延迟一秒重新排队，继续遵守 Choke/Allowed Fast；v1/hybrid 与纯 v2 生产共享循环都有定时唤醒，不依赖对端再发消息。原单请求超时、停滞退出、坏片校验保持。回归覆盖先收 16 KiB 再拒绝后半片、仅重试缺失 block、完整组片，以及两个生产循环无新消息自动重试与停止后部分缓存保留。
2. **服务 Tracker 健康退避。** 无磁盘 registry 的 Manager 同样使用进程内失败计数与 Tokio 单调时钟，复用原递增退避规则；成功清零，最多 4096 个运行期记录。持久化 registry 可用时仍额外写入。Tracker 明确拒绝某个 hash 不等同端点故障，保持原语义。回归验证连续调用只发送一次网络请求、退避递增及成功恢复；虚拟时间周期测试同步检查恢复时机。
3. **UDP Tracker 源端口一致。** 每次生产 request 的 Connect、Announce 与重试共用一个 connected UDP socket，结束/取消释放；下次新 socket 重新获得 connection ID，不把旧流的凭据带到新端口。仅接受匹配事务 ID 的响应，最多跳过 128 个无关响应，原总时限保持。默认及 source-bound 客户端均覆盖。Started/Completed/Stopped 集成测试检查各次公告与其 Connect 的源端点一致。代价是每次独立公告增加一次 Connect；不长期保留大量 socket。能复现并修复端口绑定 Tracker 的兼容缺陷，但不能把历史全部 connection ID mismatch 都归于它。
4. **缓存隔离与快照规范化。** peer cache 从全进程单锁改为按 info-hash 共用锁，同 hash 的读取/合并/原子写仍串行，取消后在途写继续持锁至完成。不同任务不再互相阻塞。超时记录 lock_wait/write 阶段。DHT 路由快照按端点保留最新响应身份，避免同端点 node ID 更换后生成被严格持久化校验拒绝的快照；磁盘读取校验不放宽。新增 IPv4/IPv6 双身份回归，写失败日志记录实际 error 与节点数。

Tracker 请求与 peer 连接补充 wire_info_hash span；uTP 补充 SYN 重传、握手初始序号及 FIN 校验前报文头上下文，不记录 payload。

## NFS 与缓存超时

线上缓存根目录位于 `/data` 的 NFS，最大 peer cache 约 1.8 MiB；数据盘与系统盘均有剩余空间。专用临时目录内三次 1.8 MiB 写入、文件同步、原子重命名及目录同步耗时为 67.07 / 118.22 / 207.16 ms，探针目录已清理。这支持全局串行等待会放大延迟的判断，但不是历史 49 次 peer cache 超时的逐次因果证明。同任务的 NFS 抖动仍可能超过原一秒可选缓存期限，新增阶段日志用于区分。

旧 DHT 保存失败日志未包含错误原因，不能证明 48 次失败都是重复端点造成；本次消除可复现缺陷并补齐必要错误上下文。

## FIN 深入取证与边界

主要供数者 `203.0.113.44:60212` 的 160 次异常 FIN 会话均在建立后 7,051–10,949 ms 结束，中位 10,089.5 ms；异常 FIN 的 ACK 均为 1，序号关系 77 次 Ahead、83 次 Behind。约十秒集中出现、ACK 停留于 SYN，提示可能是重复 SYN 对应的旧半开连接或中间设备状态；原日志缺少握手重传及完整报文头，不能确认发送来源状态或根因。

用户明确授权一次最长 45 秒独立 uTP 探针后执行。实际 3.420 秒结束：SYN 重传两次，收到 STATE 后发送 68 字节 BitTorrent 握手；对端 ACK=2，再发 FIN（序号距接收 ACK 为 1，payload 长度 6）。该 FIN 合法；未收到对端 BitTorrent 握手，因此未发送 block 请求，也未复现异常。只保留头字段与长度，不输出 payload。

[BEP 29](https://www.bittorrent.org/beps/bep_0029.html) 描述重复 SYN 与 FIN 序号语义；[libutp 实现](https://raw.githubusercontent.com/bittorrent/libutp/master/utp_internal.cpp) 有无效 ACK 丢包处理。但这些不能证明历史异常 FIN 可被无条件忽略。本轮保留 FIN/RESET/ACK 与接收窗口严格校验，仅增加证据日志，未声称 FIN 已修复。需要部署诊断后捕获异常样本，才能验证半开连接假设并设计有针对性的兼容处理。

## 验证

完整 `cargo test --locked`：1711 passed / 9 ignored。本次修改 Rust 文件 rustfmt 检查及 `git diff --check` 通过；整体 `cargo fmt --check` 仍报告未修改的 `src/discovery/store.rs` 既有格式差异。严格 `cargo clippy --locked --all-targets -- -D warnings` 通过（首次发现可合并条件分支，等价调整后复查通过）。原始输出位于 `/tmp/rb-connection-audit-20260925/`，不进入 Git。首次受限环境 UDP 测试因 socket 权限失败，后续在允许本机网络的环境执行；早期全量运行暴露旧测试的退避时钟与跨公告 UDP cookie 假设，已修正后复跑。

公网 DNS 失败、HTTP 502/403、远端 reset 或不供数不能由本地客户端保证修复；健康退避减少无效重试，不将握手当成供数成功，也不以增大并发掩盖重复下载。
