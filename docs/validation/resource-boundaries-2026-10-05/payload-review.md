# Payload 写入计划边界

本项 7 个源文件在 `files.json` 冻结，根代理集中执行 Cargo；作者只完成静态核对、scoped rustfmt 和 diff whitespace 检查。

- `PayloadWritePlan` 只拥有本片校验描述符、目标路径/偏移/范围、必要计数值、完成布局描述；不持有 `FileItem` / `V2FileItem`、进度位图、tracker 字段、OnceCell 或 checkpoint owner。
- v1 为 late-final 布局保留当前静态文件表的复制；这不是零 metadata 复制承诺。已有映射只借本片 entry；无映射时只计算当前片与文件的交集，不初始化整个 torrent 的映射。公开 legacy writer 仍保留原缓存初始化副作用。
- v2 单片校验描述符归 metainfo，旧 `verify_piece` 与新 plan 共用；长度检查、root/layer 断言与 hash 顺序不变。
- v1 计数检查仍在 payload 前；v2 计数检查仍在 payload/初始空文件布局之后。计划构造不写磁盘；receipt 不改变 runtime 进度，不代表 checkpoint ACK。
- `PieceCompletion` 消费 runtime 的锁、完成检查、发布、claim 清理、通知窄口；piece lane、late-final 校验、失败保留原完成字节、会话计数和 checkpoint 的既有顺序保持。
- 旧公开 FileManager/V2FileManager 写入方法及 `piece_commit::persist_v1` / `persist_v2` 保留；已有 completion 测试只把两个内部字段访问换为窄口。

新增 7 项测试：跨文件与 padding/空文件布局；v1/v2 overflow 的写前/写后区别；非法或坏片拒绝与错误顺序；失败布局保留同一计划重试且无 checkpoint；v2 独立单片层 hash/偏移捕获；多种片长度下本片 geometry 与 legacy 全映射等价且不初始化共享缓存；两版写入和布局 future 的编译期 Send 边界。

`file_manager.rs` 原有 2 处首读诊断原样保留；`clean/src/file_manager.rs` 仅剥离这两行用于分项提交，详见 `diagnostic-preservation.json`。没有修改 recovery_timing、其他 agent 文件、docs、AGENTS 或 Cargo.lock；没有运行性能实验。

根代理首轮集成 check 发现借用泛型 iterator 跨 await 的 Send 高阶约束问题；当前 helper 改具体路径引用切片，调用方同步收集后再 await。原版完整保留在 `prior-generic-iterator/`，作者未运行 Cargo，等待根代理复验。
