# Metadata 阶段 Fast 提示兼容（2026-09-21）

## 现场与根因

目标 213bb2d74ba2ccd0424eb2a35436a1548c49176a：qB 已取得 metadata，现场约 80.7%，rb 仍 resolving_metadata。SQLite 快照有 349 Tracker（完成 18）、281 peer（完成 145），其中 240 个 endpoint 属于 203.0.113.20。缓存文件仅 2 条 DHT 来源；数据库多数 origin 为 NULL，不能把所有历史 NULL 直接等同本轮 DHT。

qB 正在供数的完整 seed 203.0.113.38:44037（FDM）已存在 rb 队列，却以 `peer piece availability is not configured` 失败。现场 TCP 探针确认：双方协商 Fast 与 BEP 10，远端按 Extended(0) → Have All(14) → 十个 Allowed Fast(17) 发送消息。独立探针忽略 Fast 下载提示，4.128 秒收到 28,815 字节 raw info，SHA-1 精确匹配目标。

receive_next 在 defer_piece_availability 的 metadata-only 模式已推迟 Bitfield/Have/Have All/Have None，但 Allowed Fast/Suggest Piece 仍要求已配置 piece_count。该数量必须从尚未取得的 metadata 得到，导致可供 metadata 的 peer 提前退出。

## 修复边界

metadata-only 会话跳过 Allowed Fast/Suggest Piece 的索引应用，不保存不可信索引。此会话在返回 raw info 后结束，没有后续下载状态迁移。Fast 协商、消息长度解码、正常下载阶段索引边界、metadata 大小和哈希校验保持；不修改请求账本和 private 发现规则。

BEP 6 定义这些消息为 advisory；Allowed Fast 为 ID 17 + 4 字节大端 piece index，Suggest Piece 为 ID 13 + 同样索引。参考 https://www.bittorrent.org/beps/bep_0006.html 。

## 验证

- 新增离线 fixture 在修复前复现同一错误；修复后覆盖扩展握手前及 metadata response 之间的 Fast 提示、没有 piece inventory、未协商 Fast 的拒绝与普通下载索引越界拒绝。
- metadata_ 定向 76 passed。首次沙箱运行的 22 项本机 socket fixture 因 PermissionDenied 失败，允许本机网络后全通过。
- 完整 cargo test --locked：1661 passed / 9 ignored；严格 Clippy、改动文件 rustfmt 通过。
- Debian 原生构建后，使用修复后的公开 Rust metadata 下载入口直连同一 seed，2.053 秒取得 28,815 字节，SHA-1 再次匹配。探针不写生产状态。
- 生产部署待完成后记录。

## 6394… 同期观察

2026-09-21 00:14:07 至 00:24:07 HKT，已验证分片 78→81 / 831，增加 12 MiB；FD 34～88，未见 FD 耗尽或 uTP DATA/window 拒收。piece 273 从磁盘独立读取 4 MiB 并核对 SHA-1 通过。该增量包含之前缓存的部分 block，不能直接视作本轮网络吞吐量。

唯一观察到的供数者是 TCP 203.0.113.51:48851；多次 peer download stalled 后重连。至少首个会话最近收到 block 距退出约 17 秒，结合会话总长不足 180 秒及代码分支，单个在途请求超过 60 秒是该次退出的解释，不能据此放宽超时。后续可补充 oldest request age、progress age、choke、窗口诊断来验证请求排队与慢 peer 的关系。qB 同 hash 已完成且 stalledUP，不能以其零下载速率作性能比较。
