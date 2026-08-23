# rbittorrent 协作指南

## 项目目标

这是一个面向 Rust 初学者的 BitTorrent 下载器练习项目。

- 按 BEP 逐个学习和实现协议，本地计划内 BEP 03、BEP 20、BEP 23、BEP 12、BEP 15、BEP 10、BEP 9、BEP 11、BEP 53、BEP 5、BEP 32、BEP 7、BEP 14、BEP 47 和 BEP 29 已完成；多 torrent 并发下载也已完成。
- 协议正确性和可理解性优先于代码抽象、性能和功能数量。
- 所有计划内 BEP 完成后，再集中进行代码重构与性能优化。

## 协作方式

1. 每次只推进一个范围清晰、可以独立测试的小步骤。
2. 开始编码前，先说明该步骤解决什么问题、对应的协议字段/字节布局和 Rust 知识点。
3. 默认由学习者编写核心代码；agent 提供文件定位、数据结构建议、伪代码、测试案例和 review。只有用户明确要求代为实现时，agent 才直接完成实现。
4. 每一步都先写或补充测试，再只运行与本次改动直接相关的定向测试；当前 BEP 分支开发结束、准备收尾时才运行完整 `cargo test` 和全部集成测试。网络交互优先使用本地 fixture 或本地 mock，避免测试依赖公网 tracker/peer。
5. 不提前引入复杂架构、泛型抽象或性能优化。若发现优化机会，记录下来，暂不打断当前协议实现。
6. 保留用户尚未提交的改动，不覆盖、不回滚、不顺手重构无关代码。
7. 协议字段必须区分“原始字节”和“文本”；哈希、peer id、pieces、wire payload 不得经过 UTF-8 或 URL 文本往返。
8. 每个新 BEP 开始实现前，先从合适的已验证基线新建独立分支；分支使用 `bepNN` 命名（例如 `bep03`、`bep20`），不要直接在其他 BEP 的分支上混入实现。

## 协议资料

- 本地资料目录：`/home/user/Documents/obsidian/BitTorrent/BEPs`
- 实现时以英文原文（如 `bep_0003.md`）为准，中文翻译（如 `bep_0003.zh.md`）用于辅助理解。
- 若本地资料与测试或现有代码冲突，先指出冲突并解释，再决定修改方式。

## 当前阶段

详细状态和路线见 `docs/learning-roadmap.md`。本地计划内 16 个 BEP 已全部完成并提交；首轮集中 Clippy 重构及 BEP 29 生产下载接入已完成。TCP/uTP 通过 `PeerTransport` 复用同一 peer lifecycle，出站策略为 uTP 优先、TCP 回退；`TorrentTaskManager` 内所有 torrent 共用一个 UDP socket/listener actor，该 UDP listener 与共享 TCP listener 使用同一端口，并在入站 uTP handshake 后按 raw info hash 路由到 torrent。取消中的 SYN route、peer keep-alive、未知入站 torrent、listener 释放、完成/停止 announce 与多 torrent 状态落盘竞态均有回归测试。严格 `cargo clippy --all-targets -- -D warnings` 已零 warning；默认 lib 测试现有 926 个。离线 uTP stream soak 覆盖双向 1 MiB 传输、DATA/ACK/FIN/FIN-ACK 丢失，以及 shutdown 后立即 drop 与 drop-only 的可靠关闭；六项均通过。完整默认回归与 ignored WebTorrent/`utp-native` 实战均已通过。Ubuntu 官方公网 tracker 实战已返回 compact IPv4 peer，并完成 2 个 pieces、524,288 字节的真实下载与 SHA-1 验证。第一阶段路线图已经闭环；第二阶段首项公网 DHT bootstrap 已完成，默认三 endpoint、显式覆盖/禁用、DNS/查询故障转移、K=8 iterative lookup、离线回归及公网 `find_node` 实战均已验证。BEP 52 纯 v2 torrent-file 与 `urn:btmh` magnet 生产路径已接通：v2 metainfo/file tree/piece layers、SHA-256 Merkle、在线 BEP 9 metadata 与 hash-tree proof、peer hash messages、tracker/DHT runner、TCP/uTP inbound、候选 refill、原子任务 sidecar、已验证 metadata/piece-layers 缓存和 CLI 自动分派均已完成；mock tracker、DHT UDP actor 与真实 TCP metadata/data peer 均有端到端验证，978 个默认测试和严格 Clippy 全部通过。下一步补充公网 v2 magnet 实战，之后进入 hybrid torrent。

BEP 11 PEX 已完成：支持 IPv4/IPv6 wire 编解码、接收候选调度与安全过滤、按分钟限频的发送生命周期、可靠 added/dropped 状态，以及基于 BEP 10 `p` 的可连接入站地址；本地实战探针已验证远端扩展 ID 和监听端口。

统一调度 inbound 和 outbound session 的入口及结果类型分别命名为 `run_peer_service`、`PeerServiceResult`；`run_inbound_peer_service` 仅保留为面向 inbound/initial sessions 的便捷包装。

## 完成一个小步骤的标准

- 对应协议行为和边界条件已经解释清楚。
- 正常输入和至少一个错误/边界输入有测试覆盖。
- `cargo fmt --check` 和本步骤直接相关的定向测试通过；分支收尾阶段再要求完整 `cargo test` 和全部集成测试通过。
- 路线文档中的状态得到更新。
