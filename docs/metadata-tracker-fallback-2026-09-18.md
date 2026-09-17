# 元数据 Tracker 跨轮完整遍历

本步替换了先前仅在额外 60 秒内补查 Tracker 的方案。作用范围是未取得元数据的 v1/hybrid magnet；原有已缓存 metadata 的路径保持原调度。

## 遍历规则

每个 hash 的 `metadata-sweep.sqlite` 位于 metadata 文件旁。SQLite 保存 Tracker URL、peer endpoint、来源、peer ID 约束和 done 状态。Tracker 响应的合法 peer 与该 Tracker 完成位在同一事务提交，不因 peer cache 4096 项限制丢弃；网络操作不在事务内。数据库文件 0600，新目录 0700，拒绝数据库 leaf symlink，使用 FULL 同步模式，文件操作在 blocking pool。

每轮最多 60 秒，peer 最多 8 路且每个完整 metadata 尝试最多 20 秒。按一批 peer、一个 Tracker 交替推进，避免新增 peer 持续挡住 Tracker。Tracker 使用既有单端点超时；本步 Tracker 顺序推进，不并发竞速提前取消后续响应。所有合法响应都会写入队列。

失败结果逐个持久化。轮预算耗尽/用户取消/重启时，尚未得到结果的项保留为未完成，下一轮继续；允许这类在途项再次尝试，不宣称 exactly-once。已完成项不会因为重复发现重新进入本周期。只有所有已知 Tracker 和已返回 peer 完成都失败，才标记完整周期结束；下一次调用重新打开所有记录，重新查询 Tracker 并尝试全部已知 peer。新返回的端点追加。只新增来源时保留进度并追加；移除或替换来源时重建 scope，避免继续访问已移除的旧来源。

因此“所有”指配置中支持的 Tracker、显式/缓存/允许的 DHT 来源以及 Tracker 实际返回的合法端点，不包括不可获知的 swarm 成员。磁盘故障会显式报错，不能无条件承诺任意资源故障下也完成遍历。

## 协议与恢复

保留完整原始 tier，提升有效选中 Tracker，并合并当前调用的 Started 集合；跨调用收尾仍使用现有 registry/lifecycle。恢复的 peer 所属 Tracker 在成功交接前重新建立当前调用的公告生命周期。元数据通过 hash 与 metainfo 校验后先保存，避免后续公告失败导致再次下载。未知 private 时不扩大 DHT 回退；private 确认后仅使用当前 Tracker 候选。公网成功与速度改善仍需独立验收。

显式/Tracker peer ID 约束保存在队列；跨周期旧 Tracker 身份清除，避免把上轮观察身份当成新进程承诺。公开 peer 缓存仍有 4096 项上限，与无条数上限的遍历数据库分开；缓存保持 Explicit/DHT/Tracker 来源，不把 DHT 供数者标成 Tracker。

## 验证

18 项定向测试通过，包括重启续接、只有完整耗尽才重置周期、配置变化隔离、重复发现不重置 done、批量读取最多 8 项、5000 个 peer 不截断，以及首个 Tracker 返回死端点、后续返回可用 metadata peer。

第一次 CLI 集成回归发现 DHT 来源被误写成 Tracker，已修复。完整回归另出现一次不经过本入口的 private .torrent Completed 公告等待超时，单独复测通过。最终当前代码完整回归 1626 passed / 0 failed / 9 ignored（30 个结果组），五项 magnet CLI 集成均通过；严格 all-target Clippy 与 git diff --check 通过。当前尚未提交、尚未部署。纯 v2 元数据路径未接入此遍历数据库。
