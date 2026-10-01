# 流水线优化最终归档独立审查

最终归档与文档审查通过，无提交前阻断。归档内最终审计报告的历史措辞已修正，重建后的870成员与全部SHA再次核验通过。以下保留首轮及最终核验记录。

- 初始 archive：870 个普通文件，964,907 bytes，SHA-256 `7ca8006ae6bbb3375662bf54121812a83401c4ee996ad9cb96465fe022c8a470`。成员名集合与 raw-file-sha256.json 完全一致，无重复、绝对路径、父目录跳转或链接；每个成员逐字节复算 SHA 匹配 manifest，也与 `/tmp/rb-pipeline-followup-20261001` 对应原始文件一致。summary 中 archive SHA 一致。
- 最终 source-final-sha256.json 全部 30 个文件与实际代码相同；归档最终 production.diff 已通过对当前代码的 `git apply --reverse --check` 只读检查，独立矩阵审计也已对完整 tracked+untracked diff 逐字节确认。最终 binary SHA `d1af554eacb34d2d59a0bd9df44cd8bf53b0fe00637217e1ad95d16f0f72fdcf`，before SHA `3c78980f10bd0ce39c98c65d18f0e3b8f6481608f152bbe79a9b333cdeb8877a`。
- full-rust-final.log 独立解析 33 组，共 1886 passed / 0 failed / 10 ignored。download-python/window-python/timing-python 分别 43/6/12，结尾均 OK；window example 日志为 5 passed / 0 failed。post-health Clippy 日志有完成标志且无 error；真实 health 绿测为 2 passed。fmt-post-health.log 与既有两处差异基线逐字节一致，不称 fmt 零差异。
- 最终集成日志 1 passed；pipeline-analysis-post-health.json 有 13 个 start/end 配对、7 个 milestone、无 incomplete，完整 first-process milestone 链顺序合法。配对中包含显式 abandoned，文档只称“13 对完整阶段事件”，没有把它们全部写成成功；abandoned 与 checkpoint ACK 成功边界表述准确。
- 最终 120 次 = 24 预热 + 96 正式，300 任务/9.375 GiB；48 个正式 pair、12 个 case 与独立 raw 审计一致。报告表格全部 12 行中位及最差配对的三位小数四舍五入准确。单任务中位 −1.466%..+0.260%、四任务 −0.454%..+1.456%，最差 −6.688% 保留；首轮另 120 次/9.375 GiB 及 −21.612% 最差明确标记为 health 修复前，不混入最终表格。
- 请求窗口模型 20 次的 nominal blocks 与 baseline-only TCP 3 次/24 MiB 明确区分。read-pause +33.5227% 导致候选淘汰，在途积分 −57.4465% 没有用于抵消回退；生产窗口未改，不继续正式 TCP 候选验收。没有将 loopback 性能外推公网。
- docs/pipeline-optimization-2026-10-01.md、AGENTS.md 顶部、learning-roadmap 新节的完成范围、测试数与统计边界一致。相同 hash 聚合是进程首次观测而非 Restart attempt、v2 Stop 只保留已入通道批次、预算覆盖在途出站操作而非所有活跃会话等限制均保留。报告链接均存在。
- 最终 build_evidence.py 已从真实 Rust/Python/example 日志解析数量，并 assert Clippy/pipeline/health/fmt；原 final review 沿用了首轮“写死数量”的历史提醒，已获授权只修正该 raw Markdown（并明确最终矩阵及最终二进制），首轮历史报告不变。归档不包含临时 binary 或 baseline source tar 的限制在报告及 summary 中明确说明；保存了 base commit、diff、SHA、原始日志和审计材料。

本次只读仓库、读取/解析归档及证据，未运行 Cargo、网络或压测，未改仓库。仅按主 agent 明确指示修正 `/tmp` 内最终审计 Markdown；此审查文件位于 raw 目录之外，避免归档自引用。

## 重建归档最终核验

重建后为 870 个文件、965,247 bytes，SHA-256 `a9b33204198b1a34354c452a23da0616be0bd736a91dea19705771a6ab129204`，与 summary 相同。重新核对全部成员名集合、唯一性、安全路径、manifest SHA 及原始文件字节，全部通过；修正后的 final review 已正确进入 archive。暂存后全部30项源码指纹仍与最终source manifest一致。未再修改任何raw输入或仓库文件，无归档自引用问题。可以提交。
