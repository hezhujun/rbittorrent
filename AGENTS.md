# rbittorrent 协作指南

## 项目目标

这是一个面向 Rust 初学者的 BitTorrent 下载器练习项目。

- 按 BEP 逐个学习和实现协议，当前优先完成 BEP 03。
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

## 协议资料

- 本地资料目录：`/home/user/Documents/obsidian/BitTorrent/BEPs`
- 实现时以英文原文（如 `bep_0003.md`）为准，中文翻译（如 `bep_0003.zh.md`）用于辅助理解。
- 若本地资料与测试或现有代码冲突，先指出冲突并解释，再决定修改方式。

## 当前阶段

详细状态和路线见 `docs/learning-roadmap.md`。在 BEP 03 完成前，不主动开始其他 BEP。

BEP 03 已通过独立 HTTP tracker 与 WebTorrent TCP seeder 完成 1 MiB、64 pieces 的真实互操作下载，文件 SHA-256 与源文件一致；实测修复了可打印 peer id 和生产会话 piece availability 初始化。程序目前仍需 Ctrl-C 停止，后续响应的新 peers、动态 announce 参数及完成后自动退出尚未接入。

## 完成一个小步骤的标准

- 对应协议行为和边界条件已经解释清楚。
- 正常输入和至少一个错误/边界输入有测试覆盖。
- `cargo fmt --check` 和 `cargo test` 通过。
- 路线文档中的状态得到更新。
