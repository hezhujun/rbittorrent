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
- 已提交并部署 `12f0d8e`。Debian SHA-256 `d7e712b42f241953080051689c506916df38f8c981109dffb17494071d459470`，新 PID 1652231，Web PID 1652265；备份 `/home/user/.local/opt/rbittorrent/backup-metadata-fast-_hnkim_l`。
- 正常停机，5 个任务、已有进度、手动停止与认证核对通过。6394… 按原 auto_resume_interrupted=true 自动恢复。API/Web active。
- 生产 worker 正常遍历中由 203.0.113.38:44037 成功取得 metadata（sweep 标记 high_priority=1、failures=0）。01:30:28 HKT 目标初始化，pending 记录移除；metadata 缓存 28,815 字节，SHA-1 独立复核匹配。没有人工向生产写入 metadata 或改任务 source。
- 最后只读核对 02:29:54 HKT：213bb2… 为 0/1430 verified、downloaded=0；6394… 已 126/831，downloaded=528482304；FD 91。元数据解析恢复不等于文件供数恢复。

## 新发现：供应者在交接后缺失（尚未修复）

成功 metadata seed 未出现在 `.peers.json` 或下载期 SQLite 队列；后者检查时只有 5 个候选。metadata cache 存在，所以后续重试绕过 sweep，但只加载旧 peer cache。

代码顺序存在明确缺口：bootstrap_metadata_sweep 先标记 supplied 并保存 raw metadata，再等待 origin Tracker handoff，最后才保存 public supplier cache。handoff 的错误/预算退出会留下 metadata、却跳过 supplier cache；下一轮命中 metadata cache 后不再取得该 supplier。这与本轮“metadata 已保存、supplier 高优先级、随后从缓存初始化且下载队列缺失 seed”的证据一致，但 journal 没打印该轮具体 handoff 错误，不能断言是哪个 Tracker 错误。

下一小步应先补充 handoff 失败/取消的回归，再保证已验证公开 metadata 的 supplier 在此边界前持久化；private 仍须当前 Tracker 确认。现有任务的候选恢复也需单独验证。本步未改这段逻辑，未把 metadata 供给冒充已校验文件供数。

## 6394… 同期观察

2026-09-21 00:14:07 至 00:24:07 HKT，已验证分片 78→81 / 831，增加 12 MiB；FD 34～88，未见 FD 耗尽或 uTP DATA/window 拒收。piece 273 从磁盘独立读取 4 MiB 并核对 SHA-1 通过。该增量包含之前缓存的部分 block，不能直接视作本轮网络吞吐量。

唯一观察到的供数者是 TCP 203.0.113.51:48851；多次 peer download stalled 后重连。至少首个会话最近收到 block 距退出约 17 秒，结合会话总长不足 180 秒及代码分支，单个在途请求超过 60 秒是该次退出的解释，不能据此放宽超时。后续可补充 oldest request age、progress age、choke、窗口诊断来验证请求排队与慢 peer 的关系。qB 同 hash 已完成且 stalledUP，不能以其零下载速率作性能比较。
