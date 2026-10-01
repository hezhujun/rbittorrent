# Checkpoint 写入与等待定位（2026-10-01）

后续已完成[可选Tokio blocking分段诊断与三模式开销验收](checkpoint-blocking-diagnostics-2026-10-01.md)。下文保留本阶段的历史测量边界。

本轮把偶发慢样本进一步定位到了**同次运行中的具体等待阶段**，未修改生产 Rust。一个新 hybrid 慢配对的吞吐下降 12.797%，sync 等待累计增加 501.057 ms，主要出现在前 48 组；资源锁等待仅 0→0.118 ms。另两个慢配对同时涉及 rename、write/flush、准备等阶段，不能一律归为 sync。

当前计时无法继续区分 blocking 线程池排队、系统调用和异步恢复，也不能证明批解析导致这些变化。**单任务回退尚不能标记解决；本轮没有新的提速修复。** 新低日志对照的 v1/hybrid 吞吐中位变化为 +0.35%/−1.13%，六对样本不足以证明不再回退。

子 agent 实现严格配对分析、独立复核源码与原始数据，主 agent 固定计划、统一测量和验收。56 次全部通过，共 3.5 GiB 内容校验；新增分析工具 10 项、既有运行器 23 项、阶段分析器 7 项 Python 测试通过。未推送、未部署。

## 同次计时能回答什么

沿用 [639739e 的批解析实现](v1-directory-batch-resolution-2026-10-01.md)，只新增日志后处理工具及证据。生产 Rust、Cargo、fixture、run.py、compare.py 均未修改，因此本轮没有重复 Rust/Clippy，也不把上一轮的 1815 项 Rust 测试计为本轮执行。

[原子写路径](../src/file_manager.rs)仍依次 create_new、权限设置、write_all、flush、sync_data、drop、rename；[completed 存储路径](../src/file_manager/checkpoint_store.rs)依次可靠保存 manifest 与 sidecar 后才 ACK。

| 计时 | 当前实际范围 |
|---|---|
| slot / writer wait | 快照容量、每 manager writer 排队 |
| write_lock_wait | gate 准入，加资源集合锁或全局回退锁等待 |
| lock_resolve | 身份规划与只读查询，含 blocking 提交/排队/恢复及注册 |
| read_decode / encode_prepare | 编解码及 metadata 文件检查/I/O，非纯 CPU |
| atomic_prepare | 随机临时文件创建及权限设置 |
| atomic_write_flush | write_all 和 flush 的 await 区间 |
| atomic_sync | sync_data 的 await 区间 |
| atomic_rename | 文件句柄释放和 rename 的 await 区间 |

本地 Tokio 1.52.3 源码确认，poll_write 可以在复制数据并提交 blocking 操作后就返回，flush 才等待未完成写；sync_data 在 complete_inflight 后经 asyncify 提交 std::fs::File::sync_data。仅在调用点加时间戳不能把线程池排队、文件系统调用、任务恢复分开。当前构建没有 tokio_unstable+tracing 的内部 blocking span，改建或替换真实 I/O 路径会增加测量变量，本轮未采用。

每条 storage 的 atomic 指标是 manifest+sidecar 两次写之和，不是单文件或单 syscall。caller、batch、storage、atomic、sync 相互包含，不能相加解释墙钟；资源锁等待很低也不排除其它队列或调度延迟。

## 旧慢样本的同次复核

回顾性选择上一轮 hybrid/shared/1/64 MiB/on 的 iteration 2，014-before→015-after，吞吐 −8.3899%。该历史比较是**原资源解析→批解析**，与下面新实验的 global→批解析不是同一组。

| 指标 | after−before |
|---|---:|
| 下载及 runner 收尾墙钟 | +430.423 ms |
| session checkpoint 等待 | +266.276 ms |
| session payload I/O 等待 | +143.410 ms |
| session payload admission 等待 | +0.038 ms |
| 墙钟减上述三个 session 累计值的算术剩余 | +20.699 ms |
| 目录身份解析 | −59.306 ms |
| storage | +325.252 ms |
| atomic 整体 | +315.276 ms |
| 其中 sync / rename | +265.637 / +41.628 ms |

这张表有嵌套指标，不能把所有行相加。该 pair 的 gate/资源锁等待仅 22→81 微秒，数据不支持“资源锁排队增加”的解释。前 16 组占 sync 同指标增量的 77.0%，第 11 组两次 sync 累计 61.065 ms；序号是事件发出顺序，不是 piece 编号。77% 不是整体变慢原因占比。

全部 20 个历史样本重解析通过，输出保留 8 个正式配对；这里的选例标签是回顾性的。不能由这个 on 样本推断更早 off 的 −24.51% 样本具体原因。[独立旧样本复核](benchmarks/checkpoint-write-latency-2026-10-01/previous-outlier.json)与完整历史配对压缩证据均已保留。

## 新固定实验

before 为原 v1/hybrid 全局锁（76d0718）；after 为当前批解析资源锁（639739e）。复用此前验证的两个 release 二进制，重新核对源代码、二进制、共同 fixture 与实际运行工具的指纹，没有本轮重建。两版 Cargo 与 fixture 相同，直接比较，不拼接历史百分比。

| 组 | 布局与参数 | 总运行 / 预热 / 正式 | 内容校验 |
|---|---|---:|---:|
| off | v1、hybrid / shared / 单任务 / 64 MiB / 256 KiB piece | 28 / 4 / 24 | 1.75 GiB |
| on | 同上，开启已有 checkpoint DEBUG | 28 / 4 / 24 | 1.75 GiB |

每 case 一对预热、六对正式。先 off 后 on，case 轮换、相邻版本 AB/BA 交替；保留全部样本，没有选择性重跑。测量前冻结 on 配对吞吐变化 ≤−5% 为描述性慢标签，不是显著性或通过门槛；无慢配对也不追加试跑。

测量环境为 Apple M1、8 逻辑核、8 GiB、macOS 26.5.2 arm64，Python 3.14.7；rustc 1.97.0-nightly (d3cd04068 2026-05-16)。每次新 payload，不清 OS 缓存，不控制温度/后台负载；测量期间没有 Cargo、其它压测或源码/工具修改。吞吐分母包含 checkpoint 观察与 runner shutdown/join；5 ms 轮询有误差。CPU/RSS 包含整个 fixture 的 seed、准备、验证和清理。

分组采集的 on/off **不能估计日志净开销**，更不能用一组的阶段数据解释另一组某次慢运行。这里只测本机短单任务，不外推长任务、多任务或公网。

## 全部吞吐结果

中位比为 after 中位数/before 中位数−1；配对中位是六个逐对变化的中位数。

| 组 / 格式 | before→after MiB/s 中位 | 中位比 | 配对中位 [最差,最好] | 负配对 | ≤−5% |
|---|---:|---:|---:|---:|---:|
| off / v1 | 13.751 → 13.799 | +0.348% | +1.251% [-4.232%, +23.487%] | 2/6 | 0 |
| off / hybrid | 13.619 → 13.465 | -1.132% | -1.505% [-4.633%, +29.605%] | 4/6 | 0 |
| on / v1 | 13.067 → 12.958 | -0.830% | -0.598% [-7.113%, +0.463%] | 5/6 | 1 |
| on / hybrid | 12.940 → 12.627 | -2.420% | -3.600% [-12.797%, -0.188%] | 6/6 | 2 |

on/hybrid 的 iteration 3 实际 −4.998066%，虽然按两位小数显示接近 −5.00%，未被阈值标签误计。off 中也有 +23.487%/+29.605% 的大正配对，未剔除或用来宣称稳定大幅提速。

| 组 / 格式 | 六次正式配对变化，iteration 0→5（%） |
|---|---|
| off / v1 | +0.893, +1.880, -4.232, +1.610, +23.487, -3.253 |
| off / hybrid | -4.633, -1.547, -2.606, +0.781, -1.463, +29.605 |
| on / v1 | -7.113, -0.689, -0.508, -0.258, +0.463, -1.839 |
| on / hybrid | -2.202, -0.188, -6.638, -4.998, -12.797, -1.613 |

第 0/2/4 轮 before 先运行，第 1/3/5 轮 after 先运行。完整源/结果/顺序审计通过；描述统计不是因果或统计显著性检验。

## 三个预定慢配对：差异并不相同

单位 ms，以下分别是每层累计的 after−before，不能跨层相加。目录解析在新 global→resource 比较中新增约 56–58 ms，与旧 resource→batch 样本的解析减少不冲突。

| 指标 | v1 iter0 −7.113% | hybrid iter2 −6.638% | hybrid iter4 −12.797% |
|---|---:|---:|---:|
| 下载墙钟 | +352.093 | +336.782 | +741.050 |
| session checkpoint | +224.299 | +235.771 | +495.183 |
| session payload I/O | +66.016 | +71.954 | +274.301 |
| 容量等待 | +0.000 | +0.000 | -0.004 |
| writer等待 | +0.000 | +0.000 | +0.000 |
| gate与资源锁等待 | +0.182 | +0.163 | +0.118 |
| 目录解析 | +57.572 | +56.797 | +55.616 |
| storage | +156.941 | +172.371 | +434.341 |
| atomic整体 | +116.278 | +161.013 | +443.452 |
| 其中 prepare | +11.326 | -6.495 | +25.683 |
| 其中 write+flush | +29.373 | +26.745 | -50.401 |
| 其中 sync | +26.833 | +72.490 | +501.057 |
| 其中 rename | +48.612 | +68.340 | -33.004 |

v1 iter0 的增量分散于目录解析、rename、write/flush 及非 atomic 准备等部分，sync 仅增约 26.8 ms；hybrid iter2 的 sync 与 rename 各增约 72.5/68.3 ms，sync 最大事件反而从 13.250 降至 12.411 ms，不能仅看总量就认定异常同步尖峰。该次 rename 最大事件为第 194 组 8.023 ms。

hybrid iter4 则有明确的早段 sync 等待增长。该 pair 的 gate/资源锁等待全程 0→0.118 ms；sync 每组真实事件 P99 从 12.200→24.666 ms、最大值从 12.873→35.972 ms（after 第 19 组）。每个事件仍为两个文件的 sync 之和。

| 事件顺序窗口 | before sync 累计 ms | after sync 累计 ms | 差值 ms |
|---|---:|---:|---:|
| 1–16 | 125.702 | 313.322 | +187.620 |
| 17–32 | 122.092 | 321.308 | +199.216 |
| 33–48 | 131.680 | 263.851 | +132.171 |
| 49–256 | 1716.361 | 1698.411 | -17.950 |

前 48 组同指标净增 519.007 ms，后 208 组反而抵消 17.950 ms，合计增 501.057 ms。早段现象与历史样本相似，但还不能归因为冷缓存、设备、线程池或批解析。此 pair 同时有 payload I/O +274.301 ms；session 计时与下载范围有差别，不能用相减后的 residual 命名一个真实耗时阶段。

全部 24 个新正式运行均可证明单 task、相邻 storage→batch→caller、requests/groups=1；因此可以在同次运行关联组次。跨运行相同序号仍只是发出顺序的窗口比较，不表示相同操作的因果实验。所有配对的 16/32 窗口和事件 P50/P95/P99/最大值均保留，没有只保存慢样本。

## 验证、证据与下一步

新增分析工具 10 项测试覆盖严格配对/顺序、漏行/漏整对/重复、非法模式、真实事件窗口、schema1 未知值、无法证明的关联、单组双写不能用另一组多写抵消、raw/记录不一致及禁止覆盖。既有运行器 23 项与阶段分析器 7 项测试均通过。

独立子 agent 重解析 56 次 stdout/stderr，并独立重算全部配对和单版聚合；固定计划、工具、源 HEAD、二进制、fixture、off 无细分、on global/resource 与两文件计数一致，193 个输入 SHA 索引通过。没有改变完整实验或丢弃不利样本。两份分析成功生成后的查看脚本一度误用 summary 的字段名，修正读取为 paired_cases 后继续；没有测量、分析产物或统计重跑。

[归档与复现说明](benchmarks/checkpoint-write-latency-2026-10-01/README.md)、[可读的全部配对/资源统计及慢样本阶段](benchmarks/checkpoint-write-latency-2026-10-01/summary.json)、[独立审计](benchmarks/checkpoint-write-latency-2026-10-01/independent-audit.json)、[分析工具](benchmarks/checkpoint-write-latency-2026-10-01/compare_latency.py)与[Python及测量日志](benchmarks/checkpoint-write-latency-2026-10-01/checks/)随提交保留。完整新旧分析 JSON 以可无损解压的 gzip 保存，原 JSON SHA 和大小见 [压缩索引](benchmarks/checkpoint-write-latency-2026-10-01/compressed-artifacts.json)；结果/元数据/配对与源码 diff 逐字节归档。

临时二进制与每次完整原始日志仍在 /tmp/rb-write-latency-*、/tmp/rb-v1-batch-* 和 /tmp/rb-v1-lock-*，不会永久保留；payload 在校验后清理。已归档的阶段 JSON 足以检查计算结果，原始日志被清理后则不能重新解析事件。历史审计会核对测量时 live HEAD/源码状态，当前提交后需恢复匹配快照才能再次执行同一来源审计。

下一步优先在独立诊断构建中考虑记录真实 blocking 提交、闭包开始/结束和 async 恢复的时间，以及 manifest/sidecar 角色，确认是否能捕获同一次慢运行且不混淆观测开销。仅添加每文件 await 事件仍不能分离队列与系统调用；在这个边界澄清前，不以此证据放松 sync/ACK、不继续缩小资源锁，也不宣称通过合并更多文件操作就一定提速。本轮交付是定位和可复核工具，不是消除偶发慢样本。
