# 元数据遍历无间隔续接

v1/hybrid 元数据发现使用 SQLite 保存 Tracker 与 peer 遍历游标，每次 worker 最多执行 60 秒。此前预算耗尽也进入 WaitingForRetry，导致尚未遍历的候选随轮次增加等待时间。

现在只对内部定义的三种完整错误文本识别续接：未完成候选、在途 peer、在途 Tracker。续接保留 ResolvingMetadata，复用持久化游标，不增加重试次数；主动 yield 允许取消。Tracker Started/Stopped 清理仍执行，因此无间隔指没有人为退避等待，并非省略网络清理和下一次发现开销。

完整遍历失败后按 15 秒、60 秒、5 分钟、15 分钟、30 分钟封顶等待，再开始新的一遍。其他 I/O、准备阶段错误沿用原退避；pure-v2 的独立发现流程未改变。暂不扩大现有 String 错误接口，仅集中维护精确匹配，避免任意外部错误触发无间隔重试。

验证：

- 新测试在修改前失败：调用次数为 1，预期为 4。
- 暂停时间测试覆盖三类立即续接、第一遍完整失败后的 15 秒等待、第二遍失败计数为 2。
- 连续立即续接可以 Stop，状态正常转为 Stopped。
- metadata 定向回归：72 passed。
- 完整回归：1644 passed / 0 failed / 9 ignored；严格 all-target Clippy 通过，格式及 diff 检查通过。

调度修改已提交 `39affe2`，包含此前详情统计修复 `173598a`，已部署 Debian。

部署验收：

- 运行二进制 SHA-256：`811c694f7721696db58c5b581f259349a4560f8e07a77b249ddadc3ddfa75ac2`。
- API PID 903230、Web PID 903231，均 active，NRestarts 为 0；API 与 Web 健康检查通过。
- 正常停止后保存状态，手动停止标记保持，DEBUG 日志仍开启，未认证接口仍返回 401。
- 回滚备份：`/home/user/.local/opt/rbittorrent/backup-continuous-metadata-39affe2-gldpc5uu`。


线上行为验证：2026-09-19 07:34:40 UTC，任务 `213bb2d74ba2ccd0424eb2a35436a1548c49176a` 出现 `continuing unfinished metadata traversal without retry delay`，`attempt=1`。这证明不完整轮次进入即时续接分支，不代表已获取元数据或恢复供数。
