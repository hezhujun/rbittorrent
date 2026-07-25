# rbittorrent 协作指南

## 项目目标

这是一个面向 Rust 初学者的 BitTorrent 下载器练习项目。

- 按 BEP 逐个学习和实现协议，BEP 03、BEP 20、BEP 23、BEP 12、BEP 15、BEP 10、BEP 9、BEP 11 和 BEP 53 已完成；BEP 5 暂缓，当前实现多 torrent 并发下载。
- 协议正确性和可理解性优先于代码抽象、性能和功能数量。
- 所有计划内 BEP 完成后，再集中进行代码重构与性能优化。

## 协作方式

1. 每次只推进一个范围清晰、可以独立测试的小步骤。
2. 开始编码前，先说明该步骤解决什么问题、对应的协议字段/字节布局和 Rust 知识点。
3. 默认由学习者编写核心代码；agent 提供文件定位、数据结构建议、伪代码、测试案例和 review。只有用户明确要求代为实现时，agent 才直接完成实现。
4. 每一步都先写或补充测试，再运行 `cargo test`。网络交互优先使用本地 fixture 或本地 mock，避免测试依赖公网 tracker/peer。
5. 不提前引入复杂架构、泛型抽象或性能优化。若发现优化机会，记录下来，暂不打断当前协议实现。
6. 保留用户尚未提交的改动，不覆盖、不回滚、不顺手重构无关代码。
7. 协议字段必须区分“原始字节”和“文本”；哈希、peer id、pieces、wire payload 不得经过 UTF-8 或 URL 文本往返。
8. 每个新 BEP 开始实现前，先从合适的已验证基线新建独立分支；分支使用 `bepNN` 命名（例如 `bep03`、`bep20`），不要直接在其他 BEP 的分支上混入实现。

## 协议资料

- 本地资料目录：`/home/user/Documents/obsidian/BitTorrent/BEPs`
- 实现时以英文原文（如 `bep_0003.md`）为准，中文翻译（如 `bep_0003.zh.md`）用于辅助理解。
- 若本地资料与测试或现有代码冲突，先指出冲突并解释，再决定修改方式。

## 当前阶段

详细状态和路线见 `docs/learning-roadmap.md`。BEP 53 已在独立的 `bep53` 分支完成并提交；当前在 `codex/multi-torrent` 分支为后续 Web 服务实现进程内多任务下载。CLI 继续保持单 source 接口。运行级 manifest/cache 职责已命名为 `RuntimeDataManager`。完整单 torrent 入口已拆为 `prepare_torrent` 与 `run_prepared_torrent`；`TorrentTaskManager::start_prepared`、runner 和 peer lifecycle 共享 entry 中唯一的 `SharedDownloadState`/`FileManager`，`start_torrent` 可直接从 source 准备并启动。两个本地 magnet peer 的双 torrent 并发下载集成测试已通过；下一步收尾 review 并提交多任务实现。

BEP 11 PEX 已完成：支持 IPv4/IPv6 wire 编解码、接收候选调度与安全过滤、按分钟限频的发送生命周期、可靠 added/dropped 状态，以及基于 BEP 10 `p` 的可连接入站地址；本地实战探针已验证远端扩展 ID 和监听端口。

统一调度 inbound 和 outbound session 的入口及结果类型分别命名为 `run_peer_service`、`PeerServiceResult`；`run_inbound_peer_service` 仅保留为面向 inbound/initial sessions 的便捷包装。

## 完成一个小步骤的标准

- 对应协议行为和边界条件已经解释清楚。
- 正常输入和至少一个错误/边界输入有测试覆盖。
- `cargo fmt --check` 和 `cargo test` 通过。
- 路线文档中的状态得到更新。
