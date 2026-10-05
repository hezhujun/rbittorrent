# 准备资源、启动协调与写入边界（2026-10-05）

基于 a0c8d00，当前分支 codex/extract-transfer-rate。本轮完成四项架构优化；代码在实际项目目录实现，旧恢复诊断内容保留且不纳入本轮验收候选和提交。

## 准备资源交接

内部 OwnedPreparedTorrent 携带按准备尝试独立的 PreparationResources。LSD 观察、缓存候选交付和 Peer 合流任务随准备结果移交运行期；管理器主路径不再把这些任务交给 receiver 兼容 supervisor。准备失败和继续元数据遍历时显式清理；外层 metadata worker 持有同一尝试的清理 owner。

listener/LSD 内部注册返回弱 channel 身份，清理在路由锁内核对同一 channel 后删除。旧 in-flight sender 尚存时，迟到 token 也不能删除新的同 hash 注册。弱引用不推迟通道 EOF。

旧公开 PreparedTorrent/TorrentTaskInput 字段和 prepare/run/register/unregister 入口保持。公开 receiver 适配路径仍使用兼容 supervisor及原清理规则；任意调用者直接丢弃 public future 不等于异步资源已清理或任务已 join。DHT 查询、Tracker、缓存保存与 checkpoint 保持独立生命周期和预算。

## 启动协调

StartupAttempt 明确区分准备资源与已移交运行期资源。外层 metadata 取消真正 drop Box 中的准备 future 后再 await 清理，避免只丢弃 Pin 借用却保留准备锁。恢复准备沿用合作取消，等待当前 I/O 边界。

任务成功发布后，在下一处 await 前标记所有权移交，外层不再提前清理运行任务。运行期捕获 panic 后先完成资源清理，再恢复原 panic，由现有 RunningTasks 发布失败。注册锁、代际检查、Stop 意图落盘及 pending metadata 删除交接顺序保持，集中到 task_manager/startup；没有新增跨文件原子事务保证。

## 共享运行时窄接口

同步运行时接口集中绑定选片所需的库存、rarity、claims与版本元数据；partial 恢复及缓存/claims 释放保持原锁和 I/O 边界。PeerParticipation 只借用 Peer 登记、上传模式和最近进度，不暴露 payload/checkpoint。

完成发布、claims 清理和广播仍分步，因为会话计数及 held claims 清理穿插其中；它们均不代表 checkpoint ACK。没有新 actor、共享锁或锁内异步 I/O。旧公开 file_manager/claims 兼容保留，剩余快照读取与 scheduler partial 持久化接口未在本轮全部迁移。

## Payload 写入计划

共享分片写入通过 PayloadWritePlan 捕获单片 hash、路径、偏移、长度和计数证据，返回 payload receipt；不再克隆完整 FileItem/进度位图/Tracker 元数据用于每片写入。静态 v1 文件布局仍需拥有副本，以保持跨 await 和 late-final 布局一致性，不宣称零复制。

已有映射仅借用当前片；未初始化时计算本片与文件区间交集，不在共享锁内构建整 torrent 映射。原公开 writer 保留 lazy map 行为。v2 的单片校验描述符由 metainfo 与计划共用；原 hash/长度/错误顺序保持。v1 的计数检查在写前，v2 的原计数错误检查在 payload/layout 之后，两版区别保留。

完成布局、重复 endgame、claims、广播和 checkpoint ACK 保持各自原有顺序。写盘成功不等于持久化状态已确认。

## 验收

新增 17 项测试；完整 Rust 2035 通过 / 10 忽略，诊断存储 169 通过。全目标编译、默认和诊断配置严格 Clippy、22 个改动源码格式检查通过。

命令、完整测试日志及失败记录见 [验收证据](validation/resource-boundaries-2026-10-05/acceptance.json)。候选从基线提交构建，排除工作区原有恢复诊断代码。

完整测试代码生成暴露启动 future 类型嵌套过深，已在原运行 worker 内对 factory 返回的 future 装箱，每个任务启动增加一次分配，执行时机和取消顺序保持。随后构建遇到磁盘满；保留失败记录，仅清理无进程使用的增量编译缓存，最终以 CARGO_INCREMENTAL=0 重跑全部命令。

早期集成检查发现并修正旧测试参数、内部可见性与借用迭代器跨 await 的 Send 问题；首轮库测试 1816 通过、1 失败、4 忽略，失败源于新增测试先释放 claim 再完成的错误 fixture，已改为真实 endgame 双会话交错并保留断言。原失败记录保留。本轮不改 Web，不重复 Web 测试；没有执行性能基准，不宣称吞吐提升。未推送、未部署。
