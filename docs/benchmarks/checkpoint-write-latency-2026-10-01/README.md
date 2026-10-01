# Checkpoint 写入等待诊断证据

详见[完整报告](../../checkpoint-write-latency-2026-10-01.md)。生产代码未改，分析工具不执行下载。

- off/on：固定56次原始结果、metadata、pairs、summary、production diff，逐字节复制。
- plan.json / commands.sh：测量前冻结计划和实际命令；before为旧global、after为639739e批解析，两者复用已验证release，非本轮重建。
- compare_latency.py / test_compare_latency.py：复用 ../v1-single-task-review-2026-10-01/analyze_phase.py 及仓库tools/download-baseline/run.py；10项新回归。
- current-analysis.json.gz / previous-analysis.json.gz：完整12个新正式on配对/8个旧正式on配对，包括每run分布、16/32窗口、关联、SHA。gzip只是保存编码，解压字节与原JSON完全一致；compressed-artifacts.json记录双重SHA/大小。
- interpretation.json.gz：子 agent 对全部新配对的独立解读，含三个慢样本的极值位置、窗口与输入SHA。
- summary.json：较小的可读结果，含全部正式吞吐配对、CPU/RSS原记录统计及全部新on阶段差值。完整分布以压缩文件为准。
- independent-audit.py/json：测量当时独立审计。脚本带历史绝对路径和固定计划SHA，验证live HEAD、原始日志和二进制；提交后不能直接把当前源码冒充原快照重跑。
- previous-outlier-audit.py/json：历史−8.39%同次原始日志独立复核；这是一项回顾性选择，新实验的阈值在测量前冻结。
- source-notes.json、checks：本地源码计时边界、Python和测量日志。

在仓库根目录运行分析（输出路径必须尚不存在）：

```sh
python3 -B docs/benchmarks/checkpoint-write-latency-2026-10-01/test_compare_latency.py
python3 -B docs/benchmarks/checkpoint-write-latency-2026-10-01/compare_latency.py /tmp/rb-write-latency-on-20261001 --output /tmp/write-latency-new-review.json
```

用 `gzip -dc current-analysis.json.gz` 读取完整JSON；SHA256SUMS覆盖本目录其它文件。每次raw stdout/stderr和二进制为/tmp临时产物，未复制到Git；payload在成功校验后清理。临时数据缺失后，可检查归档结果，但无法重新执行原始日志解析与历史source审计。
