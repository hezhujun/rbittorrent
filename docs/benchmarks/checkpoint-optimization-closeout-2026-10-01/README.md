# Checkpoint 优化收尾证据

主报告见[优化收尾](../../checkpoint-optimization-closeout-2026-10-01.md)。本目录对应最终代码`e5c1b81`，开发位于源码目录`codex/extract-transfer-rate`，没有新开发worktree。

- `frozen-plan.md`及`plan-binding.json`：测量前固定的范围和保留条件。
- `build-manifest.json`：起点、历史global、A+B、候选C及最终普通/诊断构建的源码、二进制、fixture指纹与构建记录。指纹不独自证明编译关系。
- `ab/c/main/long-summary.json`及对应`decision.json`、`metrics.md`：固定矩阵的完整统计与预定决策。C未通过收益条件，已撤回。
- `independent-audit.json`和`independent-audit.py`：4矩阵、430次、1993项输入SHA的独立重算；审计时核验现场冻结源码及二进制。代码/二进制本身不进入本证据压缩包。
- `independent-review.md`：另一agent核对总量、源码撤回、长任务和两项最差配对的结论。
- `check-results.json`：完整回归及烟雾结果，详细命令与原始日志位于压缩包。
- `raw-runs.tar.gz`：1695份原始数据/文本证据，共9,476,934未压缩字节。`raw-files.sha256.json`记录逐项路径、大小和SHA，`evidence-selection.json`为显式输入清单。

压缩包SHA256：`f18dd451dfccdf31a5cb83bc4ebe77eff2af6e4800020f3fe131d9091c9a0b06`。

包内`runs/ab`、`runs/c`、`runs/main`、`runs/long`分别为80、80、240、30次运行，合计86次预热和344次正式，共70GiB。该总量包含预热及被否决C实验，不是最终版本单独的正式测试量。所有统计排除预热；每配置1预热对+4正式对，正式顺序两种各2对。

`smoke/`另含72次普通烟雾360MiB、18次feature烟雾45MiB；`system-sample/`含一次256MiB自身进程采样，不进入性能统计。`failures/`保留初次binary复制未带执行位、0成功样本的两个启动失败目录。修复执行位后完整执行原计划，未替换已完成样本。`candidate-c/`含候选补丁和开发时说明（其中“not applied or compiled”是候选产出时历史状态），不包含源码快照；`checks-and-provenance/`含成功/失败测试、构建、权限、序列化、独立审计和脚本；`prior-build/`保留起点复用构建记录。

A提交中曾单独存放的两份`checks/permissions-*.log`已逐字节核对后移入压缩包，内容不变。原始控制台日志中的合法ANSI SGR原样保留，不过滤证据。归档器拒绝源码/构建/payload树、二进制、链接和未知控制序列，写完重新读取每个成员验证SHA及完整集合。

可移植的归档核验（所有参数使用绝对路径）：

```sh
python3 /absolute/evidence/pack-evidence.py verify \
  --archive /absolute/evidence/raw-runs.tar.gz \
  --index /absolute/evidence/raw-files.sha256.json
```

`independent-audit.py`包含本次源码根路径及原冻结目录绑定；重新进行现场源码/二进制审计需要恢复这些快照和原构建，不应将只验证压缩包SHA称为重做全部现场审计。审计输入1993项还包括现场源码、fixture和二进制；归档1695项是明确选择的文本证据，两者不是同一集合。原fixture临时payload已清理，校验结果与生产session字节是保留证据；CPU/RSS来自保存的wait4观测，无独立第二份内核计量。
