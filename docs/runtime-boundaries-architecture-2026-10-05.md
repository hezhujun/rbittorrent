# 任务运行、查询、checkpoint 与发现入口边界（2026-10-04 至 2026-10-05）

基于 `8bfc8f6`，本轮完成四项架构优化。保留公开接口、持久化兼容和不同来源的运行语义，未以结构调整宣称吞吐提升。

## 任务运行接口

`task_manager/runtime.rs` 提供运行状态的发现身份、公开 Tracker、checkpoint、partial 错误、payload 删除/释放及手工 peer 交付能力；控制层不再重复展开两版共享状态。手工 peer 等待容量后若交付失败，诊断回写核对原任务代际，避免污染替换后的条目。

控制操作继续访问真实运行状态，用户停止先保存意图再取消、服务退出先全量通知再等待的顺序保持。旧公开 shared_state/v2_shared_state 与启动 callback 作为兼容入口保留，因此并未完全禁止所有调用者访问原共享状态。

## 查询快照

`RuntimeQuerySnapshot` 在一次共享锁内捕获必要计数、速率和文件/peer 描述，随后 `task_manager/query.rs` 在锁外组装 DTO、脱敏和合并 Tracker 遥测；不复制完整 FileItem 或分片 bitmap。速度采样和停止态归零规则保持。独立 telemetry map 与任务表沿用原读取顺序，不宣称跨两者的原子快照。

每次查询绑定捕获时的任务代际和状态引用，没有后台缓存、刷新任务或旧代快照写回。与重启并发的查询允许返回较早捕获的完整任务信息，但不能将旧代数据与新代头部拼接；操作完成后发起的新查询读取新代。列表逐任务捕获，不承诺全列表事务一致。控制与持久化不读取查询快照。

## Checkpoint 模型

`file_manager/checkpoint_model.rs` 明确 V1Checkpoint、借用编码视图与 V2ResumeState。队列、批分组、合并和磁盘解码使用持久化模型；旧 FileItem 公共入口负责适配。运行时 OnceCell 文件映射缓存不进入持久化快照；v2 保持原七字段。编码保留同一 HashMap 遍历次序及 split metadata 准备顺序。

当前与历史保存格式、split metadata、权限及目录检查、可靠 ACK、资源锁、取消边界和恢复重验保持。旧 v1 格式包含速度字段，为兼容继续保留这些历史字段；新的保存模型不意味着改变磁盘 schema。

## 发现入口

`peer/discovery_ingress.rs` 集中候选准入、来源策略、可取消交付和合流。v1 显式保留运行期先 scope/本机过滤再验证、关停排空先验证再读 scope 的不同顺序；v2 明确区分 RuntimeDiscovery 的静态标记与 PEX/ShutdownDrain 的普通标记。两种合流分别保留关闭后主动释放上游和等待上游活动的原规则。

发现来源继续区分可等待交付、拥塞丢弃、private scope、静态 peer 与普通来源。候选池容量、一次性优先标记、缓存与交付次序保持。合流仍沿用原有任务及各自关闭规则，没有引入统一可靠队列。

## 验收

| 检查 | 结果 |
| --- | --- |
| TaskManager 定向 | 143 passed / 0 ignored |
| 存储定向 | 166 passed / 0 ignored |
| Lifecycle 定向 | 56 passed / 0 ignored |
| 新发现入口 | 6 passed / 0 ignored |
| 完整默认 Rust 测试 | 2007 passed / 10 ignored / 0 failed |
| 诊断配置存储 / 下载诊断 example | 166 / 8 passed |
| 默认与诊断配置严格全目标 Clippy | 通过 |
| 20 个改动 Rust 文件格式 / 133 个原公开函数声明 | 通过 / 保持 |

新增 14 项边界测试：运行接口 2、查询快照 3、checkpoint 模型 3、发现入口 6；旧 codec 兼容矩阵另增加持久化快照编码断言。独立交叉复核完成。首次编译发现旧生命周期测试依赖父模块 Arc 导入，补充测试配置导入后重新执行验收；原失败日志保留。全仓格式仅既有 discovery/store.rs 两处差异。

所有测试针对保留既有诊断改动的工作区。本轮四个提交排除这些原有诊断内容，尤其 file_manager 的既有首读诊断调用；原性能调查继续保留记录。未推送、未部署 Debian/Oracle。

本地 macOS 完整测试链接器报告大型 unwind section 警告；测试结果与严格 Clippy 结果分别如上，未据此开展性能调整。
