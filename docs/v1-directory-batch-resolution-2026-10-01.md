# v1/hybrid 目录身份批量解析（2026-10-01）

后续[同次写入等待定位](checkpoint-write-latency-2026-10-01.md)已完成，证实部分慢样本的早期sync等待增长，也存在多阶段慢样本；未确定blocking队列与syscall根因，未新增生产修复。

验收结论：保留这项窄优化。诊断中的目录解析平均成本中位数下降约 **48.4% / 51.0%**，正确性与取消边界回归通过；**短单任务吞吐没有一致改善，上一轮单任务回退尚未解决**。256 MiB shared 单任务吞吐中位数小幅改善 **+1.86% / +1.38%**，四任务约持平。不得由局部成本下降推导全面下载提速。

子 agent 实现、独立代码复核及数据审计，主 agent 统一运行测试和固定实验并作保留决策。全部 120 次测量（24 预热、96 正式）成功，共 18.75 GiB 内容校验；另外 24 次烟雾共 60 MiB。完整 Rust **1815 passed / 0 failed / 9 ignored**、严格全目标 Clippy、Python 23 项与既有阶段分析器 7 项测试通过。未推送、未部署。

## 实现与生命周期

承接[单任务回退复核](v1-single-task-review-2026-10-01.md)。原实现为每个目录分别 await symlink_metadata、open 和句柄 metadata；现在将完整目录规划与 std::fs 只读查询放入一次 spawn_blocking。实现仅修改 [resource_lock.rs](../src/file_manager/checkpoint_store/resource_lock.rs)。

- 逐批复制待解析路径；manifest/sidecar 的父目录和现存 metadata 目录仍每次打开、核对 dev/ino、排序去重，并用真实 std::fs::File 句柄固定身份。不缓存目录身份，不创建目录或更改权限；metadata symlink、缺失目录或无法确认的身份仍回退全局锁。外部进程替换目录的既有边界不变。
- blocking 闭包只持复制路径和临时目录句柄，不持 gate、请求、资源锁或 Weak 注册表；存活的 async 调用者在 await 成功后登记资源，再按总序获取锁。取消立即释放调用者的 read gate；已开始的只读检查可以继续，其未接收结果由 Tokio 析构，不会登记资源或写 checkpoint。
- JoinError 或不完整身份集合沿用先释放 read gate、再获取 global write gate 的回退。每 manager writer、64 快照上限、Weak 请求取消、exact/Remove 独占、manifest+sidecar 都可靠完成才 ACK 均保持，纯 v2 不改。
- lock_resolve_us 仍覆盖解析准备、blocking 排队、系统调用、async 恢复和注册。一次 blocking 调度并非一次系统调用。std File 同时替代 Tokio File 包装，不能把观察到的全部收益只归于调度次数。

新增三个测试：真实 Admission.lock 下暂停已取得句柄的 blocking 闭包，取消调用者后在闭包尚未释放时获得独占 gate，再验证晚返回句柄实际析构、无资源注册或状态写入；注入 panic 验证 JoinError 回退及后续解析恢复；旧句柄存活时替换 metadata 为 symlink/新目录，验证重新检查而非复用身份。第一个测试直接证明 gate 和只读句柄边界，真实 Stop/Remove 由既有生命周期测试覆盖。hook 和析构通知仅在 cfg(test)，release 的 DirectoryPin 是 std::fs::File。

## 固定实验与统计口径

before 与 after **都已采用目录资源集合锁**，本轮是旧解析与批量解析的比较，没有历史 global-lock 第三组。不能把历史四任务收益乘本轮比值来声称仍达到某个 global 对照提升。

| 组 | 格式 / 布局 / 任务数 | MiB/任务 | 细分日志 | 总运行 / 预热 / 正式 | 校验量 |
|---|---|---:|---|---:|---:|
| main | v1、hybrid / isolated、shared / 1、4 | 64 | off（INFO） | 80 / 16 / 64 | 12.5 GiB |
| long | v1、hybrid / shared / 1 | 256 | off（INFO） | 20 / 4 / 16 | 5 GiB |
| diagnostic | v1、hybrid / shared / 1 | 64 | on | 20 / 4 / 16 | 1.25 GiB |

每片 256 KiB；每 case 一对预热、四对正式。测量前冻结计划与二进制/源码/工具绑定，按 main→long→diagnostic 顺序执行；版本相邻 AB/BA 交替，case 轮换。保留全部慢样本，不追加选择性重跑；测量期间没有 Cargo 或并行压测，源码与工具冻结。on/off 和容量分别报告，不合并成统一收益。

环境为 Apple M1、8 逻辑核、8 GiB、macOS 26.5.2 arm64；rustc 1.97.0-nightly (d3cd04068 2026-05-16)、Python 3.14.7。每次创建新 payload，不清 OS 缓存，不控制温度或后台系统负载。loopback 不代表公网吞吐，四个配对不提供统计显著性或无回退保证。

吞吐按完整已验证字节除以下载及 runner 收尾时间，包含 checkpoint 完成观察和 shutdown，不含后续 seed 退出与独立读取校验；5 ms checkpoint 轮询有观测开销。CPU/RSS 覆盖整个 fixture，包括同进程 seed、准备、验证、清理，平均核数分母为完整进程时长。CPU 总秒先逐样本求 user+system，再取中位数。

## 吞吐

以下均为四个正式配对；“中位比”为新版中位数/旧版中位数−1，“配对中位”为四个新版/旧版逐对变化的中位数，二者不混用。

| 组 / 格式 / 布局 / 任务数 | 旧→新 MiB/s 中位 | 中位比 | 配对中位 [最差,最好] | 改善配对 |
|---|---:|---:|---:|---:|
| main / v1 / isolated / 1 | 13.581 → 13.438 | -1.05% | -1.30% [-2.10%, +1.67%] | 1/4 |
| main / v1 / isolated / 4 | 20.530 → 20.540 | +0.05% | +0.71% [-1.98%, +1.42%] | 3/4 |
| main / v1 / shared / 1 | 13.383 → 13.163 | -1.64% | -0.71% [-2.13%, +0.87%] | 1/4 |
| main / v1 / shared / 4 | 14.325 → 14.394 | +0.48% | -0.04% [-0.51%, +1.93%] | 2/4 |
| main / hybrid / isolated / 1 | 13.678 → 13.577 | -0.74% | +0.66% [-0.78%, +17.79%] | 2/4 |
| main / hybrid / isolated / 4 | 20.531 → 20.631 | +0.49% | +0.49% [-2.24%, +1.84%] | 3/4 |
| main / hybrid / shared / 1 | 13.480 → 13.612 | +0.99% | +1.02% [-1.46%, +2.13%] | 3/4 |
| main / hybrid / shared / 4 | 14.223 → 14.224 | +0.01% | +0.02% [-1.62%, +2.25%] | 2/4 |
| long / v1 / shared / 1 | 12.116 → 12.342 | +1.86% | +2.54% [-3.54%, +3.73%] | 3/4 |
| long / hybrid / shared / 1 | 12.200 → 12.369 | +1.38% | +1.32% [+0.37%, +2.67%] | 4/4 |
| diagnostic / v1 / shared / 1 | 13.472 → 13.490 | +0.13% | +0.35% [-0.17%, +3.18%] | 3/4 |
| diagnostic / hybrid / shared / 1 | 13.349 → 13.402 | +0.40% | +1.29% [-8.39%, +2.95%] | 3/4 |

短单任务 v1 两种布局仍是负向中位变化，hybrid 方向混合；不能称回退修复。四任务中位数变化 +0.01%～+0.49%，只能描述为本组基本持平。long 的小幅改善保留 v1 −3.54% 配对；诊断 hybrid 仍有 −8.39% 配对。main hybrid isolated 单任务有 +17.79% 配对，既保留负慢样本，也不把这个大正样本当作稳定收益。

全部配对按 iteration 顺序如下，第 0/2 轮 before→after，第 1/3 轮 after→before；预热不参与统计。

| 组 / 格式 / 布局 / 任务数 | 四次配对吞吐变化 % |
|---|---|
| main / v1 / isolated / 1 | -0.824, -1.774, +1.674, -2.102 |
| main / v1 / isolated / 4 | +0.400, -1.981, +1.011, +1.422 |
| main / v1 / shared / 1 | -0.278, -2.135, +0.867, -1.142 |
| main / v1 / shared / 4 | +1.926, -0.507, +0.363, -0.444 |
| main / hybrid / isolated / 1 | +17.794, -0.784, +2.016, -0.695 |
| main / hybrid / isolated / 4 | -2.236, +0.643, +0.334, +1.841 |
| main / hybrid / shared / 1 | +2.132, +1.521, -1.457, +0.523 |
| main / hybrid / shared / 4 | +1.106, +2.254, -1.621, -1.067 |
| long / v1 / shared / 1 | +1.416, +3.662, +3.730, -3.544 |
| long / hybrid / shared / 1 | +1.517, +2.673, +1.119, +0.367 |
| diagnostic / v1 / shared / 1 | +3.176, +0.280, -0.168, +0.412 |
| diagnostic / hybrid / shared / 1 | +2.952, +1.788, -8.390, +0.786 |

[各版本吞吐范围与 CPU/RSS 简表](benchmarks/v1-directory-batch-resolution-2026-10-01/descriptive-table.md)、[所有样本值、范围和执行顺序分层](benchmarks/v1-directory-batch-resolution-2026-10-01/descriptive-summary.json)保留完整描述统计。main 四任务的整进程 CPU 总秒中位数分别下降约 1.88%～4.43%，单任务方向混合，不能宣称所有场景 CPU 更省；RSS 未作显著性判断。

## 诊断阶段

16 个正式 on 样本均为 schema2/resource；每次 256 caller、256 batch、256 storage、512 次成功状态写，没有减少 checkpoint 次数。每个 storage 的 atomic/sync 为 manifest+sidecar 两次写之和，不能除以二制造单文件分位数。

以下先对每次运行的真实事件计算均值/P50/P95，再分别对同版本四次运行取中位数，单位 ms。P50 为 median，P95 为排序后 floor(0.95×(N−1)) 位置；不是将 1024 个事件池化的分位数。

| 格式 / 阶段 | 旧均值→新均值 | 旧P50→新P50 | 旧P95→新P95 |
|---|---:|---:|---:|
| v1 / 目录解析 | 0.5433 → 0.2806 | 0.5323 → 0.2725 | 0.7275 → 0.3800 |
| v1 / caller | 12.1298 → 12.0351 | 11.9913 → 12.0117 | 14.1200 → 13.9225 |
| v1 / storage | 11.4251 → 11.5823 | 11.3180 → 11.5747 | 13.3920 → 13.3690 |
| v1 / atomic 两写 | 10.2090 → 10.3227 | 10.1438 → 10.3042 | 12.0790 → 11.8680 |
| v1 / sync 两写 | 7.4275 → 7.3918 | 7.3797 → 7.4290 | 8.9070 → 8.9140 |
| hybrid / 目录解析 | 0.5274 → 0.2582 | 0.5130 → 0.2592 | 0.6800 → 0.3700 |
| hybrid / caller | 12.0174 → 12.0007 | 11.9265 → 11.9615 | 14.1715 → 14.1830 |
| hybrid / storage | 11.3334 → 11.5892 | 11.3138 → 11.5653 | 13.4255 → 13.8720 |
| hybrid / atomic 两写 | 10.1512 → 10.4265 | 10.1442 → 10.4023 | 12.1205 → 12.4395 |
| hybrid / sync 两写 | 7.4426 → 7.6567 | 7.4130 → 7.5890 | 9.0800 → 9.6625 |

解析均值中位数约从 v1 0.5433→0.2806 ms、hybrid 0.5274→0.2582 ms，约减半；P50/P95 也下降。但 caller 均值仅 12.1298→12.0351 ms、12.0174→12.0007 ms，storage/atomic 中位值略升。观察到局部节省未等比例转成调用总耗时或吞吐，不能据此证明本修改导致了后续写入变慢。

caller、batch、storage、atomic、sync 相互包含，不能相加为总墙钟占比；sync 包含 blocking 排队和恢复，并非裸磁盘耗时。微秒取整下的近零锁等待不代表绝对没有等待。异次 on 样本不能解释上一轮某个 off 大慢样本，也不能用于计算纯日志开销。

[逐样本真实事件分布](benchmarks/v1-directory-batch-resolution-2026-10-01/phase-current.json)记录全部阶段、P99/最大值、顺序区段和输入 SHA；复用[既有阶段分析器](benchmarks/v1-single-task-review-2026-10-01/analyze_phase.py)，没有变更分析算法。

## 验证与边界

| 检查 | 本轮结果 |
|---|---|
| 修改前 checkpoint 定向 | 49 passed |
| 修改后 v1_resource，8 线程 | 13 passed，含三个新增回归 |
| file_manager 存储，8 线程 | 117 passed |
| 完整 Rust，串行 | 1815 passed / 0 failed / 9 ignored；32 个结果块 |
| Clippy，all-targets，-D warnings | 通过 |
| Python 运行器 / 既有阶段分析器 | 23 / 7 passed |
| release download_baseline 构建 | 通过 |
| smoke-on / smoke-off | 8 次 / 20 MiB；16 次 / 40 MiB，全部成功 |
| 固定 main/long/diagnostic | 120 次 / 18.75 GiB，全部成功，独立审计通过 |

cargo fmt --all --check 仍报告修改前已有的 src/discovery/store.rs 两处差异，与之前捕获的输出逐字节一致；本次 Rust 文件 rustfmt 和功能/文档 diff 空白检查通过。存档 .diff 中的上下文空行和原始 .log 末尾空行保持原字节，不将原始证据改写为通过全目录空白检查。链接器仍输出既有 __eh_frame compact unwind 容量警告，没有编译或测试失败。未修改 Web，因此没有重复 Web 验证。

一次烟雾结果查看脚本错误假定 run.py 记录有 status 字段，出现 KeyError 后按真实 schema 读取；烟雾命令本身已成功，不涉及测量失败或重跑。两个审计 agent 曾重复请求相同 phase 输出路径，第二次独占创建因文件已存在退出，未覆盖成功的阶段证据，也未修改测量数据。

[本轮原始检查日志](benchmarks/v1-directory-batch-resolution-2026-10-01/checks/)、[独立数据审计](benchmarks/v1-directory-batch-resolution-2026-10-01/independent-audit.json)覆盖计划、双源码/二进制与工具指纹、全部原始 stdout/stderr 重解析、事件与内容守恒、120 次执行顺序和聚合统计；无遗漏/孤立样本目录。CPU/RSS 的历史资源观测可核对聚合，无法由完成后的日志重新测量进程资源。

## 来源、证据与复现

测量基点 dd5bb2b3fbf0fce15c87dd08f828061c2daed2b4。before 复用此前验收的资源锁 release，已核对 0e1fa5a→基点的 src/Cargo/examples 无差异，并为指纹保留独立只读源码 snapshot；它不是开发 worktree。after 为同基点加归档生产 diff，release 构建后、测量前冻结指纹。

| 绑定项 | SHA-256 |
|---|---|
| before binary | `af5a401b2bd5d8359a31be88c18de61d289b48cec39e568e9eeddcea715dd5e7` |
| after binary | `1c2977c0ad95690ab62530f7858055c777e28a93f1f96e89f7e9eb532e286cc7` |
| after production diff | `4701d9eb2755cf1b61d9c4b0dad5a034fd5b13a56d7e0c0f4282b10f578091db` |
| 共同 fixture | `4004ef55e7c83a6215bfb60b73a0908b56325dfa40f9511748167f29fb70e89e` |
| 冻结计划 | `81de8893f8c29900902149ecba562018a95c4b59e589885eb873c4803d8a8a70` |

[证据目录说明](benchmarks/v1-directory-batch-resolution-2026-10-01/README.md)、[完整绑定](benchmarks/v1-directory-batch-resolution-2026-10-01/binding.json)、[实际测量命令](benchmarks/v1-directory-batch-resolution-2026-10-01/commands.sh)与[烟雾命令](benchmarks/v1-directory-batch-resolution-2026-10-01/smoke-commands.sh)随本次提交保留。每组 metadata/results/pairs/summary、源码 diff、审计脚本及输出、检查日志和阶段统计均归档；完整每次 stdout/stderr 与二进制留在 /tmp/rb-v1-batch-*，属于临时产物，不是仓库永久附件。审计 JSON 记录每个原始文件的 SHA。

复现应使用新的输出目录、相同的 release 配置及固定参数；在对应源码快照构建并核对 harness/工具指纹。历史 audit.py 会验证测量当时的 HEAD 和生产 diff，因此当前提交后直接对当前 HEAD 重跑该历史审计会失败；要复核其原始执行，需要恢复匹配快照及临时二进制/日志。归档 SHA256SUMS 可单独验证所保存文件未改动。

## 下一步

本轮只验收目录解析开销下降，既有吞吐回退与偶发慢样本仍是未完成的性能问题。下一步优先对可复现的慢运行取得同次 checkpoint 写入/排队分段，定位原子写准备、blocking 队列或 sync 恢复中的增量，再决定是否做下一项窄优化；不直接引入目录身份缓存，不放松双文件可靠 ACK，也不由跨运行阶段中位数推断因果。
