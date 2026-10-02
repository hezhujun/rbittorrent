# 有界恢复读取与哈希流水线验收（2026-10-02）

在当前源码目录的 `codex/extract-transfer-rate` 分支实现，由子 agent 分工实现与独立复核，主 agent 统一构建、测量和验收。对照基线为 `b404bb941e1f8070f63b07abe9b5e75afe2fc3c3`。未推送、未部署。

结论：保留候选。固定 396 次 release 对照（84 预热、312 正式）全部内容/状态校验通过；30 个默认关闭诊断的场景均通过预设中位数门槛。256 KiB 片、64 MiB payload 的六种完整恢复场景中位耗时下降 **21.58%–29.45%**，六种损坏恢复下降 **19.66%–25.48%**。这只是本机暖缓存恢复结果，不代表公网下载、冷磁盘或完整服务启动的收益。

## 行为与边界

- 一个扫描 owner，最多一个 blocking 哈希和一个后续异步读取；没有无界任务或队列。只有两项已发工作都完成后才推进下一片，结果按原索引处理。
- v1 仍重验全部历史 verified claim，包括已取消选择的片；纯 v2 仍检查全部片并复用原 Merkle 验证器。缺失、短读和损坏片清位，累计 downloaded 不回退。
- payload 路径、symlink、超长文件和 reservation 检查保持；checkpoint 仍在完整扫描成功后精确保存并等待可靠 ACK。Stop/SIGTERM 在检查点前协作取消时，先等待已发出的读和 hash，保留旧磁盘 checkpoint。
- 流水线准入为 `0 < piece_length <= 2 MiB`。v1 用 checked 运算确认总长度/末片几何，以及已有 chunk cache 的每片分配长度；不一致时沿用原串行行为，不引入新的拒绝语义。大于 2 MiB 的片也回退串行。
- 两个扫描器拥有的 `PieceBuffer` payload Vec 总容量最多 4 MiB（测试覆盖 16 KiB 和 2 MiB 边界）。恢复多文件读取移交原缓冲，避免结尾再复制整片；普通公开读取入口保留原行为。此限制**不包括** Tokio File 内部缓冲、Merkle 临时数据、metainfo、运行时和分配器；不是进程总内存或 RSS 上限。
- v2 每次扫描只复制一次不可变 metainfo 到 Arc，不按片复制。结果用 `Vec<bool>` 保持有界的每片状态成本。
- 任意外部调用方直接丢弃 future 不能同步 join 已启动的 Tokio blocking 工作；该 hash 只拥有字节和不可变 metadata，不能写 payload 或发布 checkpoint。协作 Stop/SIGTERM 才具有本次测试的排空保证。

```mermaid
flowchart LR
  A[读取第一片] --> B[哈希当前片并预读下一片]
  B --> C[等待已发工作结束并按序处理]
  C -->|继续| B
  C -->|全部成功| D[更新位图并等待 checkpoint ACK]
  C -->|取消或错误| E[排空后返回]
```

代码入口为 `src/file_manager.rs` 的恢复重验方法；调度和准入在 `src/file_manager/recovery_pipeline.rs`，确定性门控/真实缓冲生命周期测试在 `recovery_pipeline_tests.rs`。

## 计时口径

恢复诊断保持默认关闭，开与关运行同一算法。schema 2 增加整数 `pipeline=0|1` 和 `pipeline_ns`；十一项主阶段互斥相加等于 `elapsed_ns`。八项 `work_*_ns` 是嵌套且可能重叠的工作耗时，不能与主阶段相加，也不能用两类工作总和解释墙钟占比。read 工作时钟在其 future 返回前冻结，合并不继续计时。串行回退的 pipeline/worker 耗时为零。旧 schema 1 仍严格解析；off 的诊断为 null。

取消时允许一个已经读完但尚未分类的预取片；它不是 verified 或持久化完成。计数验证不替代内存所有权测试。

## 固定对照与结果

测量前已保存 `plan.json`、旧二进制构建证明、源码指纹和内存口径澄清。每个样本独立 prepare/run/verify，两个版本使用逐字节相同的 example/fixture。每对交替 AB/BA，case 顺序轮转；不丢弃慢尾、不提前停止、不按数据改阈值。此次所有原始门槛均通过，无复验或改变候选。

预设门槛：主矩阵六个完整恢复场景至少四个中位耗时改善 ≥5%；每个默认 off 场景中位耗时回退 ≤5%、整进程 CPU 增加 ≤15%，同时覆盖小片、上限片和串行回退。RSS 记录但不作为两缓冲证明。diagnostics 的 on/off 成本单独报告。下面百分数均为每对 after/before 比率的中位数减一，不是两个独立中位数之比。

| 矩阵 | 片大小 | 每场景预热/正式对数 | 场景数 | 执行次数 |
|---|---:|---:|---:|---:|
| main：完整/损坏 | 256 KiB | 1/6 | 12 | 168 |
| small：完整 | 16 KiB | 1/4 | 6 | 60 |
| cap：完整 | 2048 KiB | 1/4 | 6 | 60 |
| fallback：完整 | 4096 KiB | 1/2 | 6 | 36 |
| diagnostics：完整/损坏，当前 off→on | 256 KiB | 1/2 | 12 | 72 |

每场景 payload 为 64 MiB。single/multi 是一/两个实际文件；hybrid 的 v1 读取视图仍为目录，可含虚拟 padding。正式矩阵前另有 84 次 4 MiB 烟雾，全部通过，烟雾不用于性能判断。

| 矩阵 | 格式/布局 | 条件 | 恢复耗时 | 整进程 CPU | 峰值 RSS |
|---|---|---|---:|---:|---:|
| main | hybrid/multi | complete | -29.45% | -0.58% | +3.99% |
| main | hybrid/single | complete | -27.19% | +3.22% | +4.03% |
| main | v1/multi | complete | -28.16% | +2.89% | +6.33% |
| main | v1/single | complete | -27.35% | +3.74% | +3.98% |
| main | v2/multi | complete | -21.58% | +8.92% | +5.76% |
| main | v2/single | complete | -24.72% | +5.07% | +5.12% |
| main | hybrid/multi | corrupt | -20.39% | +3.19% | +4.72% |
| main | hybrid/single | corrupt | -19.66% | +2.99% | +4.36% |
| main | v1/multi | corrupt | -21.46% | +3.98% | +6.35% |
| main | v1/single | corrupt | -22.02% | +6.42% | +5.68% |
| main | v2/multi | corrupt | -22.86% | +6.66% | +3.94% |
| main | v2/single | corrupt | -25.48% | +5.72% | +4.36% |
| small | hybrid/multi | complete | -0.90% | +10.54% | +0.08% |
| small | hybrid/single | complete | +2.03% | +11.64% | +0.34% |
| small | v1/multi | complete | -0.02% | +9.47% | +0.86% |
| small | v1/single | complete | +2.93% | +13.92% | +1.12% |
| small | v2/multi | complete | +3.91% | +13.96% | +1.02% |
| small | v2/single | complete | +3.13% | +13.38% | +1.04% |
| cap | hybrid/multi | complete | -20.64% | -0.26% | +17.18% |
| cap | hybrid/single | complete | -19.86% | +0.60% | +17.97% |
| cap | v1/multi | complete | -19.55% | +2.73% | +18.57% |
| cap | v1/single | complete | -19.36% | +2.07% | +18.23% |
| cap | v2/multi | complete | -14.63% | +4.84% | +17.70% |
| cap | v2/single | complete | -17.13% | +2.95% | +17.84% |
| fallback | hybrid/multi | complete | +3.93% | +2.53% | -17.02% |
| fallback | hybrid/single | complete | -7.44% | -6.82% | -22.87% |
| fallback | v1/multi | complete | -5.60% | -1.30% | -22.56% |
| fallback | v1/single | complete | -0.13% | -0.24% | +0.18% |
| fallback | v2/multi | complete | -2.81% | -0.40% | -0.52% |
| fallback | v2/single | complete | +2.14% | +1.49% | -0.06% |
| diagnostics | hybrid/multi | complete | +1.01% | +1.91% | +0.98% |
| diagnostics | hybrid/single | complete | +3.99% | +0.80% | +0.45% |
| diagnostics | v1/multi | complete | +1.98% | +1.48% | +0.55% |
| diagnostics | v1/single | complete | +1.51% | -1.60% | +0.19% |
| diagnostics | v2/multi | complete | +3.88% | +2.14% | +2.13% |
| diagnostics | v2/single | complete | +0.41% | +0.52% | +0.37% |
| diagnostics | hybrid/multi | corrupt | +3.74% | -1.84% | -0.84% |
| diagnostics | hybrid/single | corrupt | -30.40% | +2.38% | +0.98% |
| diagnostics | v1/multi | corrupt | +0.10% | +0.80% | -0.36% |
| diagnostics | v1/single | corrupt | +2.85% | +1.73% | +0.36% |
| diagnostics | v2/multi | corrupt | +6.48% | +3.45% | +0.93% |
| diagnostics | v2/single | corrupt | +2.08% | +4.45% | +1.59% |

16 KiB 小片没有一致的速度收益：耗时中位 −0.90%～+3.91%，CPU +9.47%～+13.96%。2 MiB 片耗时改善 14.63%～20.64%，RSS 增加约 17.18%～18.57%；不能只报速度而忽略内存/CPU成本。4 MiB 回退场景耗时中位 −7.44%～+3.93%，多文件少一次整片复制也会影响其内存。

中位数通过不代表没有慢尾。main 的 hybrid/multi/corrupt 正式 pair 41 从 68.957 ms 到 123.585 ms，**耗时 +79.22%、CPU +20.82%**，全部保留。small 最差配对 +15.34%，fallback 最差 +6.75%。这些样本没有开启阶段计时，不能直接归因于 checkpoint、调度或硬件。

诊断开启的完整恢复中位开销 +0.41%～+3.99%；损坏 v2/multi 为 +6.48%。hybrid/single/corrupt 的 −30.40% 中位不是“开日志提速”的证据：其中 pair 28 的 off/on 为 145.672/51.132 ms，CPU 55.943/55.054 ms，只有两对正式样本，慢尾影响很大。保留原始观测，不作因果推断。

## 真实取消与校验

六个隔离服务进程，v1/hybrid/v2 × Stop/SIGTERM，256 MiB、256 KiB 片、观察到恢复后固定等待 50 ms。全部满足正在进行但未完成的扫描、零 checkpoint 尝试、原 payload 独立校验和持久暂停/关闭原因要求。

| 格式 | 操作 | 已读/已分类 | 取消到终态或退出 |
|---|---|---:|---:|
| v1 | stop | 477/476 | 30.655 ms |
| v1 | sigterm | 457/456 | 8.777 ms |
| hybrid | stop | 524/523 | 32.981 ms |
| hybrid | sigterm | 466/465 | 9.199 ms |
| v2 | stop | 573/572 | 32.793 ms |
| v2 | sigterm | 381/380 | 19.609 ms |

Stop 包括 HTTP、5 ms 轮询和调度；SIGTERM 包括等待线程观察退出的调度。这些是六次观测，不是响应上界。每次恰好多一个未分类预取片，已发工作在返回前排空。

checkpoint 未改由 probe 执行时对前后 SHA 的断言确认；工具只归档 `checkpoint_unchanged=true`，未保存原 before SHA 清单。独立审计可以重验当前 checkpoint 和 payload，但不能单靠归档重算历史前后 SHA。此证据限制保留，不补造历史值。

## 测试与异常记录

- 存储模块 146 项通过；完整 Rust 四线程回归 **1922 passed / 10 ignored**，example 5、Python 38、默认和 checkpoint-blocking-diagnostics 两种严格 Clippy 均通过。
- 新增九项 Rust 回归：七组真实读取/哈希重叠、两应用缓冲峰值、未选坏片、缺失/截断、hash/read 上取消、下一片真实目录错误及大于上限串行；另两项 checked 几何/缓存准入边界。门控证明实际重叠，不以睡眠或运行快慢推断。
- 首次测试编译的宏路径错误已改为既有 futures_util，未添加依赖；随后 v2 fixture 两例错误地使用首次 manager，现改为冷载入真实 checkpoint，生产未托管保护未放宽。首轮 Clippy 的四项测试辅助代码告警已修复。原日志保留。
- 首次默认并行完整回归中，一个 Tracker58 时序用例失败，另一 Tracker cleanup 用例长期挂起，主 agent 定点终止该测试子进程。两个原样单项复验分别 0.02 s/0.42 s 通过；完整四线程回归 93.09 s 通过。只读调用链审计未发现直接进入恢复 pipeline；发现测试未设界的 started oneshot 和共享 Tracker 准入竞争候选，**根因未确认**，不称首轮全绿。
- cargo fmt --check 仍仅报告既有 src/discovery/store.rs 两处差异，本次文件已格式化；没有混入该文件修改。

## 来源与证据

旧 example SHA256：`c87dad8af2799a8dc76bacd6f6924604df2df85e278f1292163af5ca7a8fb22f`。当前 example：`1f0daf877dc5db8765590c6769c9589c5258d7ff7fa504d9f8da7abc0be5bffb`。当前 service：`204feca79969f68bdcf2ce95ae9d85dc4ba53a2d5459589ab88af024df2ee1a3`。源码 150 项逐一冻结，独立复核一致。

可审阅资料在 [validation/recovery-pipeline-2026-10-02](validation/recovery-pipeline-2026-10-02/)。压缩原始证据包含固定计划、构建/测试失败与成功日志、源码快照及指纹、所有样本命令/资源/结果/metadata、每对比率、取消记录和独立审计；payload 与可执行文件不进入仓库，保留其校验值。

本轮测量显式启用 --discard-verified-payload，只有整对 prepare/run/独立 verify、来源和几何均通过才清理该对固定白名单上的临时 payload 文件，并保存逐文件路径、长度、SHA 和实际删除清单。所有矩阵均完整清理成功。取消 probe 的 payload 仍在本地临时目录，归档不包含。旧实验 payload 未触碰。故归档可重算统计及元数据一致性，不能重新对已清理的 payload 做字节校验；完整内容结论依赖运行时独立 verify 进程的成功记录。

后续如需改善小片 CPU 成本或慢尾，应另开固定对照的窄实验；本项不放宽完整重验、路径检查、停止排空或 checkpoint ACK。
