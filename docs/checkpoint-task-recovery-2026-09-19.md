# 已解析磁力任务冷恢复

部署 39affe2 后用户发现列表只有 3 个任务。当前及部署备份中 files.json 均保留 4 条检查点，pending-tasks.json 保留 1 条，而 managed-sources 只有 2 条。启动只恢复 managed-sources 和 pending，因此解析成功且已经移除 pending 的磁力任务没有恢复到内存列表。

遗漏记录：2977312862496cd7e596e431f6b71de92ef0b150（4620/4620 片）与 6394a8c1804740e59134e48d5ac1ea01dfc691ba（49/831 片）。用户说明原本应有 4 个、曾删除一个但不记得身份，随后明确允许两个都恢复。本轮不删除 payload，也不修改原有手动停止原因。

修复从 files.json 恢复未登记源的 v1/hybrid 任务，保持累计进度与 stop reason。已有路径复用路径；磁力按持久化身份和 Tracker 构造重启链接，不重编码原始 info。private 没有 Tracker 或身份无效时只恢复可见停止记录，重启返回 SourceUnavailable。原始 x.pe 等未持久化参数无法恢复。纯 v2 原有恢复路径未扩展。

仅使用现有任务 manifest，不扫描缓存复活已删除任务。启动日志输出恢复任务 ID 集合；部署验收必须对照预期清单。恢复时仍先注册 Stopped，再按既有 auto_resume_interrupted 策略启动；实际启动继续做 payload 哈希重验。

验证：新增失败回归在修复前得到 0 条而非 1 条；定向 state 回归 9 项通过。完整回归 1647 passed / 0 failed / 9 ignored，严格 Clippy 通过。
