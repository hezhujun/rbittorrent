# 目录批量解析证据

详见[验收报告](../../v1-directory-batch-resolution-2026-10-01.md)。所有 JSON、JSONL、diff、检查 log 与临时来源逐字节复制，SHA256SUMS 覆盖本目录其余文件。

- main、long、diagnostic：固定 120 次的结果与配对；smoke-on/off：24 次烟雾结果。smoke-on 使用 run.py，只包含单版本结果，无 pairs.jsonl。
- plan.json、binding.json、before-provenance.json：测量前冻结的计划和源/二进制绑定。
- audit.py、independent-audit.json：当时运行的独立审计及全部输入/样本 SHA；审计会检查 live HEAD、生产 diff 和 /tmp 原始日志，当前提交后不能直接冒充同快照重跑。
- descriptive-summary.py/json、descriptive-table.md：全部配对和整进程 CPU/RSS 范围。脚本保存原始绝对临时路径，不作为通用工具。
- phase-current.json：复用 ../v1-single-task-review-2026-10-01/analyze_phase.py 的正式 on 事件分析。均值与真实事件分位数分开，阶段相互包含。
- checks：测试、构建与测量控制台日志；保留既有 fmt 差异和链接警告。

每个运行完整 stdout/stderr 与二进制保留在 /tmp/rb-v1-batch-*，未复制到 Git；payload 已在成功校验后随临时目录清理，不是保留的复核实物；临时数据清理后，仅凭本目录不能重新解析原始事件。此归档保留审计当时已完成的证据及其限制，不承诺临时路径永久可用。
