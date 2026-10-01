# Checkpoint Tokio blocking 分段诊断（2026-10-01）

本轮完成默认关闭的诊断能力与采集开销验收，没有修改持久化策略。当前版本的正式采集中，9次慢 sync 主要发生在 blocking poll/闭包观测区间，另1次慢 rename 主要发生在闭包结束到 await 返回之间。不能将全部慢等待称为磁盘耗时，也不能据此宣布修复此前 global→资源锁的单任务回退。

## 实现及可信边界

继续在源码目录 `/home/user/rbittorrent`、`codex/extract-transfer-rate` 开发，测量基点 `453ba7b3e2d31a98a4a0acd9eb492c264ef2e0e6`。子 agent 实现 Rust 采集与 Python 严格解析，主 agent 统一编译、测试和测量，另一子 agent 独立验收源码与全部数据。

Cargo feature `checkpoint-blocking-diagnostics` 开启 Tokio tracing，配合 `RUSTFLAGS='--cfg tokio_unstable'` 使用。生产库只给原有 `tokio::fs::File::sync_data()` 和 `tokio::fs::rename()` future 包裹 phase span；仍按 write/flush→sync→drop(file)→rename 执行，原错误清理、owner-only权限、目录身份重查、锁与 manifest+sidecar 可靠 ACK 保持。没有用直接 std::fs 调用替换被测操作。默认构建移除诊断上下文和 span；带 feature 但关闭采集时，enabled 检查失败后直接 await 原 future。

例程的 `--checkpoint-trace PATH` 才安装有界采集器：最多100,000条 phase+child记录，运行中不写逐条诊断日志，运行后独占创建 JSON，不覆盖既有证据。普通构建拒绝此选项；缺 tokio_unstable、空采集、溢出、错误/取消、缺失或不匹配子任务都不能成为成功诊断。诊断完整性不改变生产 checkpoint ACK；不完整采集使专用例程非零退出并尽可能保留 JSON。

记录每次原子写的 write_id、backend、task_id、manifest/sidecar/resume 角色及原始单调时间点。phase 的成功与 await 完成显式记录，span close 不冒充 await 完成。当前 Cargo.lock 的 Tokio1.52.3/tracing0.1.44 中，完成的 blocking future 出现执行及 Instrumented 销毁两对 enter/exit；只取第一对。取消前未开始的任务可能只有销毁一对，开始后取消也不得标成成功。解析器同时校验成功/关闭、一条匹配 filesystem 函数的子任务、两对回调、完整片数/角色、时间序和分段守恒，重新从原始时间点算四段。

| 分段 | 边界及限制 |
|---|---|
| pre_spawn | phase 创建→blocking span 创建，含前置准备与提交 |
| spawn_to_poll | blocking span 创建→首次 enter，含提交、排队、线程调度 |
| closure_poll | 首次 enter→exit，含 blocking poll/闭包、内核与观测成本 |
| closure_end_to_await | 首次 exit→显式 await 完成，含销毁、通知、异步恢复 |

采集器在取得自己的 Mutex 后读时钟；筛选器启用 Tokio blocking spans，无关任务虽不保留记录，仍有部分回调开销。纳秒为记录单位，不代表时钟精度；closure_poll 不是纯 syscall 或设备服务时间。rename 新 phase 从 drop(file)之后开始，与旧 atomic_rename_us 起点不同。父阶段与四段不能重复相加，跨任务总和不是墙钟占比。依赖升级必须重新验证内部 span 约定。

## 固定测量与采集开销

[测量前计划](benchmarks/checkpoint-blocking-diagnostics-2026-10-01/plan.json)固定42次（6预热、36正式）、2.625GiB：v1/hybrid × shared单任务 × 每任务64MiB、256KiB/片，原有 checkpoint DEBUG 关闭。三模式为普通 release、诊断 release关闭采集、同一诊断 release开启采集；每 case 六种排列各一次，每模式各位置两次，两两先后各三次。每次新 fixture，不驱逐 OS/APFS 缓存，不选择性重跑慢样本。测量期间无源码修改、Cargo或其它测试。

本机 Apple M1、8逻辑CPU/8GiB、macOS26.5.2，rustc1.97.0-nightly(d3cd04068 2026-05-16)、Python3.14.7。CPU/RSS包括seed、fixture生成、独立内容校验、清理和trace导出；导出不进入 download_seconds。全部结果是本机 private TCP loopback 的有限样本，不外推公网或长期吞吐。

| 格式 | normal吞吐中位 MiB/s | diagnostic_off | diagnostic_on | off/normal中位数之比变化 | on/off中位数之比变化 |
|---|---:|---:|---:|---:|---:|
| v1 | 13.832 | 13.917 | 13.513 | +0.615% | -2.906% |
| hybrid | 13.766 | 13.650 | 13.698 | -0.842% | +0.352% |

配对变化中位数是另一口径，不能与上表混称：

| 格式 | normal→off | off→on | normal→on | 开启采集整进程CPU中位增加 | RSS中位增加 |
|---|---:|---:|---:|---:|---:|
| v1 | -0.133% | -2.211% | -2.463% | +21.28% | +2.04MiB |
| hybrid | -0.363% | -0.269% | -0.972% | +12.31% | +2.07MiB |

开启采集的整进程时间中位增加 v1 10.05%、hybrid 6.90%，含事后JSON导出，不能全部归于下载路径。hybrid吞吐中位数之比略正而配对中位略负，也说明不能宣称无观察开销。此三模式实验衡量诊断构建/采集影响，不是优化前后对照；没有重新测旧global二进制。

## 同次原始时间点的结果

14次开启采集共14,336个phase：正式12,288，预热2,048。每次严格覆盖512次原子状态写、1,024个phase及同数blocking子任务。正式各格式有3,072次sync和3,072次rename。以下分位数池化各格式6次正式运行的单次事件，P50为median，P95/P99为sorted[floor(p×(N−1))]，不是下载耗时分位数：

| 格式 | phase | P50 ms | P95 ms | P99 ms | max ms |
|---|---|---:|---:|---:|---:|
| v1 | sync_data | 3.993 | 4.985 | 6.701 | 15.271 |
| v1 | rename | 0.752 | 1.074 | 1.513 | 5.745 |
| hybrid | sync_data | 3.977 | 4.840 | 6.505 | 14.645 |
| hybrid | rename | 0.713 | 1.030 | 1.355 | 11.681 |

预先定义 >=10ms 为描述性慢标签，全部10项列在下表；预热没有达到阈值的事件。四段单位均为ms，数值四舍五入，精确整数在原始trace及审计JSON。

| 原始样本 | 角色/phase | write_id | 总等待 | 前置 | 提交至poll | poll区间 | poll后至await |
|---|---|---:|---:|---:|---:|---:|---:|
| 013-diagnostic_on-hybrid | manifest/sync_data | 3 | 11.512625 | 0.001917 | 0.005750 | 11.496042 | 0.008916 |
| 013-diagnostic_on-hybrid | manifest/sync_data | 507 | 13.202084 | 0.005084 | 0.009000 | 13.147375 | 0.040625 |
| 020-diagnostic_on-v1 | sidecar/sync_data | 154 | 11.447917 | 0.003375 | 0.010750 | 11.372458 | 0.061334 |
| 023-diagnostic_on-hybrid | manifest/sync_data | 359 | 12.873042 | 0.008042 | 0.008708 | 12.795209 | 0.061083 |
| 025-diagnostic_on-hybrid | sidecar/sync_data | 276 | 10.031459 | 0.008209 | 0.006958 | 9.952583 | 0.063709 |
| 025-diagnostic_on-hybrid | manifest/sync_data | 333 | 12.427916 | 0.004583 | 0.009250 | 12.374833 | 0.039250 |
| 033-diagnostic_on-hybrid | manifest/sync_data | 87 | 12.784875 | 0.003917 | 0.008042 | 12.738041 | 0.034875 |
| 036-diagnostic_on-hybrid | sidecar/rename | 44 | 11.681084 | 0.334500 | 0.240625 | 0.240667 | 10.865292 |
| 036-diagnostic_on-hybrid | sidecar/sync_data | 274 | 14.645041 | 0.003208 | 0.008083 | 14.611584 | 0.022166 |
| 039-diagnostic_on-v1 | manifest/sync_data | 61 | 15.271084 | 0.005000 | 0.012625 | 15.206709 | 0.046750 |

9次sync的poll区间各占99.21%～99.86%，提交至首次poll只有约0.006～0.013ms，提示这些具体事件的主要等待已经进入blocking执行区间。不能进一步区分内核同步、文件系统、设备或观察器成本，也不能直接把它们映射为前一轮具体慢样本的根因。

`036-diagnostic_on-hybrid` 的 sidecar rename 总11.681084ms，poll仅0.240667ms，poll后至await为10.865292ms（93.02%），与sync尾事件的形态不同。阈值以下还保留 `030-diagnostic_on-v1` 的一次manifest rename：总5.745042ms、提交至poll4.894583ms。因此不能说排队从未变慢；固定阈值只是标签，全量分布与16/32事件窗口均保留。

## 验证、失败记录和独立审计

| 检查 | 结果 |
|---|---|
| 默认完整 Rust（串行） | 1815 passed / 9 ignored |
| feature+tokio_unstable release存储回归（8线程） | 117 passed |
| 真实blocking采集、排队、取消/错误、容量、独占输出回归 | 8 passed |
| 默认/feature严格全目标Clippy | 均通过 |
| Python运行器与严格trace校验 | 39 passed |
| 三格式 × 1/4任务 × 三模式烟雾 | 18次、45MiB全部校验通过 |
| 普通版拒绝trace / 缺cfg拒绝不完整采集 / 禁止覆盖 | 3项预期拒绝通过；缺cfg运行保留不完整JSON |
| 固定42次、2.625GiB | 全部成功；没有失败替补或选择性重跑 |

首次Python回归因测试mock覆盖了platform内部调用出现4个错误，修正测试mock后39项通过。诊断Rust首次6/8通过；详细复现确认两个失败均是测试with_default只装主线程，而tracing-subscriber递归关闭parent使用blocking线程的default dispatcher，导致parent closed未通知。测试helper为worker安装同一Dispatch，并在runtime收尾后撤销；生产例程本来使用全局subscriber，生产采集器/关闭断言未放松。修正后8/8通过，独立源码复核认可此测试范围。两轮失败及最终通过日志都已归档。

全库fmt检查输出与此前基线逐字节相同，仍仅有既有 discovery/store.rs 两处；新增Rust文件定向fmt通过。未修改Web，无重复Web测试。编译前只清理了可重建的旧编译缓存，未改源码、对照二进制或原始测量数据。

[独立审计](benchmarks/checkpoint-blocking-diagnostics-2026-10-01/independent-audit.json)核验173项输入SHA、42项计划/执行顺序、真实内容与会话日志、所有原始时间点、源码/工具/构建绑定，以及独立重算的吞吐/CPU/RSS统计；不调用运行器summary作为自证。wait4的原始资源数值只保存在results行中，审计能复核计算与汇总，不能事后从日志重新测量CPU/RSS。原始归档另外逐文件解压校验234个文件SHA。

## 证据与复现

- [运行说明和构建命令](../tools/download-baseline/README.md)；[冻结构建脚本](benchmarks/checkpoint-blocking-diagnostics-2026-10-01/build-final.sh)、[构建清单](benchmarks/checkpoint-blocking-diagnostics-2026-10-01/build-manifest.json)。源码到二进制的关联依靠保留的构建命令/日志及指纹，不仅凭可执行文件哈希。
- [完整summary](benchmarks/checkpoint-blocking-diagnostics-2026-10-01/summary.json)、[metadata](benchmarks/checkpoint-blocking-diagnostics-2026-10-01/metadata.json)、[全部原始数据压缩包](benchmarks/checkpoint-blocking-diagnostics-2026-10-01/raw-runs.tar.gz)、[逐文件SHA](benchmarks/checkpoint-blocking-diagnostics-2026-10-01/raw-file-sha256.json)、[检查日志](benchmarks/checkpoint-blocking-diagnostics-2026-10-01/checks/)。压缩包含main/smoke/negative，保留原stdout/stderr、命令、trace和逐次解析结果；不包含payload或可执行文件。
- [独立审计脚本](benchmarks/checkpoint-blocking-diagnostics-2026-10-01/independent-audit.py)用于测量时原路径及源码未提交状态的现场验收；提交后HEAD/diff与路径变化会使其来源检查拒绝，这是预期。离线解压仍可按raw-file-sha256.json校验每个原始文件并用blocking_trace.py重算分段；完整现场重放需恢复构建清单中的来源与路径，不应伪造当前HEAD作为旧来源。

| 绑定项 | SHA-256 |
|---|---|
| normal binary | `4e1b499b278b01cf7b23aa482f26046fd865f8a766cf36f2a843b6373824e152` |
| diagnostic binary | `245fc1ff4a82becc24f9d3e9812c06c235c26dfd3874a269fc792f6add628931` |
| 原始压缩包 | `2e9a2fb8ea4fc77acff28b9427dcadcd4f305ff8d94f1f6fd990ddc74b555fde` |
| 独立审计脚本 | `450a8afa2eda4de75e9e342ccd7bd41abb7b3f0127427218b7ec3a1ad043040c` |

本轮止于诊断能力及证据，不放松sync或ACK，不声称提升下载速度或解决历史回退。下一步优先进一步验证sync执行区间的文件系统/内核成本，必要时做系统级追踪；现有证据不支持把所有等待统一归因于Tokio队列后直接改调度。未推送、未部署。
