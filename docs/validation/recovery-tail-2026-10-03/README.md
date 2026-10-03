# 恢复哈希生命周期与慢尾诊断证据

本轮生产基线为 `22262b2`；原串行参考为 `b404bb9`。所有原始路径指向 `/tmp/rb-recovery-tail-20261003`（macOS规范路径可能是 `/private/tmp/...`）；原临时目录不保证永久存在。未推送、未部署。

- `plan.json`：初轮284比较 + 72烟雾的事先固定计划。发现系统休眠后完整保留该轮。
- `awake-plan.json`：第二轮开始前固定的明确环境补充计划，相同全部284比较、相同源码/binary/fixture/次数/门槛，不选择性复验，不替换或混合初轮样本。
- `awake-session.json`：持续唤醒确认约211.6秒、墙钟/单调时钟差−6.3ms、期间0休眠/唤醒事件；不是无其他系统负载的证明。
- `final-independent-audit.md`：独立脚本不导入生产runner/analyzer，核对两外部plan、AB/BA、640运行/1920阶段、646原始info身份、11448保留证据SHA、六取消与1.5GiB retained payload。完整脚本和JSON在压缩包内。
- `final-tail-analysis-summary.md`：严格工具分别重算两轮，保留每个样本、最慢三项和最差配对，未pool统计；每矩阵完整JSON/MD在压缩包内。
- `baseline-audit.md`、`final-source-validation-audit.md`、`current-binding.json`：基线/源码/构建/实际二进制指纹绑定；完整逐文件JSON在压缩包内。源码bundle按各manifest覆盖，非完整第三方依赖镜像，其他构建文件可由对应Git基线恢复。
- `test-totals.json`、`tools-source-sha256.json`：Rust1930/10忽略、存储151、example5、双Clippy及最终Python58的原始日志和命令另在压缩包内；fmt仅store.rs既有两处。
- `raw-evidence.tar.xz`：全部raw阶段、命令/退出/资源、完整配对、fixture/checkpoint与retention、六取消、source bundles、所有计划和编排/独立审计脚本、系统休眠/断续窗口证据、构建与验证日志。创建后逐member重新读取SHA核验。
- `archive-integrity.json`：归档SHA、逐文件字节数/mtime_ns/SHA与排除清单。可执行文件、重复baseline Git checkout和六个共1.5GiB payload不存入Git包；其指纹、来源及独立内容验收证据保留。成功测量整对payload已按原计划清理，不声称现在仍可重hash。

四组持续唤醒off中位数均过原5%门槛；52个正式on未触发预定slow标签，不代表所有单对无回退。保留off最差+36.54%/+16.59%、on最差+14.62%，以及初轮跨休眠323.326ms/+311.06%样本（command→resource墙钟976.221秒、process单调计时0.330878秒）。不将跨休眠样本当稳定调度原因，旧+79.22%也未证明消除。指标含异步/OS调度与观测成本，不外推冷盘、Debian/Oracle、公网或延迟上界。
