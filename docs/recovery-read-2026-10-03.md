# 小片恢复读取调度合并（2026-10-03）

恢复扫描只对声明片长 `0 < piece_length <= 16 KiB` 合并读取：每片的 open、seek、read_exact 由同一个 `spawn_blocking` 工作项完成。较大片（16 KiB 以上、2 MiB 以内）恢复原异步读路径；2 MiB 以上或不满足 v1 几何准入的输入继续走原串行恢复。普通公开读取入口保持原行为。

16 KiB 的 12 个场景配对中位数：elapsed -29.62%～-25.38%，CPU -20.93%～-18.32%；256 KiB 的 12 个保护场景：elapsed -2.21%～+1.90%，CPU -0.64%～+0.98%。最终 24 个场景均通过预先固定的数值门槛。

这些量化结论只覆盖同一台 macOS 机器 prepare 后的 warm-cache、16 KiB 与 256 KiB 场景。代码也覆盖更小的 v1 片长，但 1～16 KiB 中的其他尺寸没有独立性能证明。未推送、未部署。

## 行为与边界

- 阈值按 torrent 声明片长选择；16 KiB 以上且仍准入 pipeline 的 torrent 短末片继续使用 async_piece，2 MiB 以上仍使用 serial，不因实际尾片变小而换路径。
- 一个读工作项和一个哈希工作项可重叠；v1 的历史验证声明（含未选文件片）和 v2 完整片清单继续重验，仍由 owner 发布结果、处理 checkpoint 与 ACK。正常取消排空已发出的读和哈希。任意外部 future drop 不能保证 join，但留下的 worker 只持有独立数据并只读 payload。
- 多文件跨片、padding 与 v2 文件末片边界保持；不复制整份 FileItem/metainfo/map，不跨片缓存文件句柄。后续 chunk 的路径错误保留在原执行顺序，成功前缀计数保留；短读已拷贝但未完成的字节不计入 bytes_read。
- 准入 pipeline 最多两个 payload Vec、合计 4 MiB；这只是 scanner 应用层 payload 缓冲上限，不包含路径/chunk 元数据、Tokio 内部或进程总 RSS。路径/尺寸/身份校验保持，未新增消除 TOCTOU 的保证。
- 无新增依赖、运行时开关或环境配置。

## 计时解释

默认关闭的 DEBUG schema4 明确 `read_mode=blocking_piece|async_piece|serial`。blocking_piece 新增固定聚合 `read_jobs/read_prepare_ns/read_queue_ns/read_run_ns/read_observe_ns/read_lifecycle_ns`；async_piece 与 serial 的这六项全为 0。async_piece 的旧 work_* 仍包含 await 区间，blocking_piece 的 work_* 只覆盖 worker 内阶段，不能直接把字段下降称为阶段提速。

每个完整 join 的读工作项满足 queue + run + observe = lifecycle；prepare 在提交之前，prepare + lifecycle ≤ pipeline。worker 内非 hash 工作阶段合计 ≤ read_run。完整 join 的 I/O 错误仍计入读尝试；JoinError 不伪造缺失的时钟。hash 继续按提交、worker 入口、verify 返回、await 观察四点记录。观察时点在各自 await 返回时冻结，不会等待另一分支的预读完成后才取样。

read 与 hash 生命周期可能重叠，不能相加作为 wall time；queue 含提交开销，observe 含 worker 清理、返回与任务轮询，run 也是经过时间而非 CPU 使用量。这些分解不单独证明磁盘或调度器根因。关闭诊断时不采集新增时间点与生命周期聚合字段；原有片数/I/O计数保持，没有逐片日志/采样 Vec。

## 固定计划与未采纳范围

首轮全范围合并读候选共 400 次样本，256 KiB / v1 / single / corrupt 的 elapsed 配对中位数增加 5.514968%，超过预设 5% 门槛，因此未采纳该范围。这是验收门槛失败，不代表已定位到 I/O 算法根因。最终范围依据现有证据保守收窄。

窄候选另按预先固定计划独立执行 592 次；16 KiB 每个场景 elapsed 或 CPU 至少降低 10%，且任一指标不得增加超过 5%；256 KiB 每个场景两项均不得增加超过 5%。两轮数据不混合、不删除尾部、不以补测替换失败。400 + 592 = 992 次样本，每次均独立 prepare/run/verify，共 2976 个原始阶段进程。每轮另有 6 次真实取消探针，不计入上述 992 次样本，也不与主性能样本合并。

每次对照交替 AB/BA、轮转场景，并排除各自预热后计算正式配对比值的中位数；不是两组未配对中位数相除。主测 payload 为 64 MiB，2/4 MiB 片长冒烟为 8 MiB。

| 轮次 | 矩阵 | 样本 | 预热 | 正式 |
| --- | --- | --- | --- | --- |
| 广域（未采纳） | baseline-16 | 168 | 24 | 144 |
| 广域（未采纳） | timing-16 | 20 | 4 | 16 |
| 广域（未采纳） | baseline-256 | 120 | 24 | 96 |
| 广域（未采纳） | timing-256 | 20 | 4 | 16 |
| 广域（未采纳） | smoke-2048 | 36 | 0 | 36 |
| 广域（未采纳） | smoke-4096 | 36 | 0 | 36 |
| 窄域（最终） | baseline-16 | 168 | 24 | 144 |
| 窄域（最终） | timing-16 | 20 | 4 | 16 |
| 窄域（最终） | baseline-256 | 312 | 24 | 288 |
| 窄域（最终） | timing-256 | 20 | 4 | 16 |
| 窄域（最终） | smoke-2048 | 36 | 0 | 36 |
| 窄域（最终） | smoke-4096 | 36 | 0 | 36 |

## 最终 24 个场景

下表为 diagnostics-off 候选相对 cef6867 基线的正式配对中位数变化；负值为降低。

| 片长 KiB / 格式 / 布局 / 内容 | elapsed | CPU | 固定门槛 |
| --- | --- | --- | --- |
| 16 / hybrid / multi / complete | -29.62% | -19.95% | 通过 |
| 16 / hybrid / multi / corrupt | -26.50% | -18.69% | 通过 |
| 16 / hybrid / single / complete | -26.48% | -18.44% | 通过 |
| 16 / hybrid / single / corrupt | -27.90% | -20.93% | 通过 |
| 16 / v1 / multi / complete | -28.49% | -19.44% | 通过 |
| 16 / v1 / multi / corrupt | -26.19% | -20.12% | 通过 |
| 16 / v1 / single / complete | -27.31% | -19.24% | 通过 |
| 16 / v1 / single / corrupt | -25.38% | -19.21% | 通过 |
| 16 / v2 / multi / complete | -27.27% | -19.22% | 通过 |
| 16 / v2 / multi / corrupt | -27.63% | -18.99% | 通过 |
| 16 / v2 / single / complete | -26.85% | -18.32% | 通过 |
| 16 / v2 / single / corrupt | -26.78% | -19.13% | 通过 |
| 256 / hybrid / multi / complete | -0.96% | +0.16% | 通过 |
| 256 / hybrid / multi / corrupt | +1.62% | -0.64% | 通过 |
| 256 / hybrid / single / complete | -0.18% | -0.28% | 通过 |
| 256 / hybrid / single / corrupt | +1.90% | -0.09% | 通过 |
| 256 / v1 / multi / complete | -0.35% | -0.14% | 通过 |
| 256 / v1 / multi / corrupt | +0.16% | +0.25% | 通过 |
| 256 / v1 / single / complete | +0.27% | +0.98% | 通过 |
| 256 / v1 / single / corrupt | -2.21% | -0.29% | 通过 |
| 256 / v2 / multi / complete | +0.73% | -0.21% | 通过 |
| 256 / v2 / multi / corrupt | +0.93% | +0.01% | 通过 |
| 256 / v2 / single / complete | +0.74% | +0.93% | 通过 |
| 256 / v2 / single / corrupt | -0.79% | -0.03% | 通过 |

## 诊断开启开销

同一候选二进制的 on/off 对照；单列两轮，避免跨候选比较 worker 阶段。主性能验收始终使用 off。

| 轮次 | 片长 KiB / 格式 / 布局 / 内容 | 配对数 | elapsed on/off | CPU on/off |
| --- | --- | --- | --- | --- |
| 广域 | 16 / hybrid / multi / complete | 4 | +2.24% | +0.73% |
| 广域 | 16 / hybrid / multi / corrupt | 4 | -0.92% | +1.30% |
| 广域 | 256 / hybrid / multi / complete | 4 | +1.40% | +0.74% |
| 广域 | 256 / hybrid / multi / corrupt | 4 | +4.38% | +2.97% |
| 窄域 | 16 / hybrid / multi / complete | 4 | +0.73% | +0.83% |
| 窄域 | 16 / hybrid / multi / corrupt | 4 | -1.45% | +1.45% |
| 窄域 | 256 / hybrid / multi / complete | 4 | +1.72% | +0.96% |
| 窄域 | 256 / hybrid / multi / corrupt | 4 | +1.27% | +1.15% |

## 每组最差配对与慢样本标记

下表保留两轮所有矩阵（含冒烟）的最差 elapsed 正式配对。CPU 是同一配对的 CPU 变化，不是单独选择的 CPU 最大值；单次尾部不替代中位数门槛。路径为该矩阵 raw evidence 中目录名。slow 数仅针对该组 on 样本；off 样本没有分解，不能借用另一轮/on 样本解释其尾部。

slow 标签固定为：同时达到同组正式 on 中位数的 1.5 倍及中位数 + 10 ms。所有标签和未触发标签的每组前三慢样本均保留于独立审计 JSON/Markdown。

| 轮次 | 矩阵 | 场景 | pair | elapsed | 同 pair CPU | before → after | slow on 数 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 广域 | baseline-16 | 16 / hybrid / multi / complete | 73 | -25.52% | -19.35% | 0073-1-before → 0073-0-after | 0 |
| 广域 | baseline-16 | 16 / hybrid / multi / corrupt | 19 | -22.63% | -17.02% | 0019-0-before → 0019-1-after | 0 |
| 广域 | baseline-16 | 16 / hybrid / single / complete | 16 | -24.70% | -12.08% | 0016-0-before → 0016-1-after | 0 |
| 广域 | baseline-16 | 16 / hybrid / single / corrupt | 17 | -16.74% | -22.62% | 0017-0-before → 0017-1-after | 0 |
| 广域 | baseline-16 | 16 / v1 / multi / complete | 14 | -22.83% | -25.29% | 0014-0-before → 0014-1-after | 0 |
| 广域 | baseline-16 | 16 / v1 / multi / corrupt | 37 | -22.69% | -17.53% | 0037-0-before → 0037-1-after | 0 |
| 广域 | baseline-16 | 16 / v1 / single / complete | 79 | -23.52% | -13.57% | 0079-1-before → 0079-0-after | 0 |
| 广域 | baseline-16 | 16 / v1 / single / corrupt | 47 | -21.33% | -18.85% | 0047-0-before → 0047-1-after | 0 |
| 广域 | baseline-16 | 16 / v2 / multi / complete | 33 | -26.18% | -23.13% | 0033-1-before → 0033-0-after | 0 |
| 广域 | baseline-16 | 16 / v2 / multi / corrupt | 67 | -20.20% | -18.25% | 0067-0-before → 0067-1-after | 0 |
| 广域 | baseline-16 | 16 / v2 / single / complete | 75 | +7.04% | -20.08% | 0075-1-before → 0075-0-after | 0 |
| 广域 | baseline-16 | 16 / v2 / single / corrupt | 32 | -21.30% | -19.84% | 0032-1-before → 0032-0-after | 0 |
| 广域 | baseline-256 | 256 / hybrid / multi / complete | 29 | -0.04% | -3.66% | 0029-1-before → 0029-0-after | 0 |
| 广域 | baseline-256 | 256 / hybrid / multi / corrupt | 19 | +7.52% | -2.59% | 0019-0-before → 0019-1-after | 0 |
| 广域 | baseline-256 | 256 / hybrid / single / complete | 27 | -2.14% | -10.62% | 0027-1-before → 0027-0-after | 0 |
| 广域 | baseline-256 | 256 / hybrid / single / corrupt | 28 | -0.36% | -6.61% | 0028-1-before → 0028-0-after | 0 |
| 广域 | baseline-256 | 256 / v1 / multi / complete | 59 | -0.65% | -6.00% | 0059-1-before → 0059-0-after | 0 |
| 广域 | baseline-256 | 256 / v1 / multi / corrupt | 48 | +2.91% | -5.43% | 0048-1-before → 0048-0-after | 0 |
| 广域 | baseline-256 | 256 / v1 / single / complete | 57 | +3.28% | -6.10% | 0057-1-before → 0057-0-after | 0 |
| 广域 | baseline-256 | 256 / v1 / single / corrupt | 13 | +10.78% | -4.96% | 0013-0-before → 0013-1-after | 0 |
| 广域 | baseline-256 | 256 / v2 / multi / complete | 44 | -1.37% | -6.76% | 0044-0-before → 0044-1-after | 0 |
| 广域 | baseline-256 | 256 / v2 / multi / corrupt | 56 | +2.29% | -9.80% | 0056-1-before → 0056-0-after | 0 |
| 广域 | baseline-256 | 256 / v2 / single / complete | 42 | +1.69% | -6.02% | 0042-0-before → 0042-1-after | 0 |
| 广域 | baseline-256 | 256 / v2 / single / corrupt | 21 | +3.03% | -8.24% | 0021-0-before → 0021-1-after | 0 |
| 广域 | smoke-2048 | 2048 / hybrid / multi / complete | 9 | +11.31% | +5.06% | 0009-0-before → 0009-1-after | 0 |
| 广域 | smoke-2048 | 2048 / hybrid / multi / corrupt | 10 | +1.12% | +6.73% | 0010-0-before → 0010-1-after | 0 |
| 广域 | smoke-2048 | 2048 / hybrid / multi / missing | 11 | +28.89% | +13.19% | 0011-0-before → 0011-1-after | 0 |
| 广域 | smoke-2048 | 2048 / hybrid / single / complete | 6 | +17.10% | +9.31% | 0006-0-before → 0006-1-after | 0 |
| 广域 | smoke-2048 | 2048 / hybrid / single / corrupt | 7 | -7.62% | +7.90% | 0007-0-before → 0007-1-after | 0 |
| 广域 | smoke-2048 | 2048 / hybrid / single / missing | 8 | -4.10% | +20.30% | 0008-0-before → 0008-1-after | 0 |
| 广域 | smoke-2048 | 2048 / v1 / multi / complete | 3 | +16.10% | +5.50% | 0003-0-before → 0003-1-after | 0 |
| 广域 | smoke-2048 | 2048 / v1 / multi / corrupt | 4 | +8.47% | +8.63% | 0004-0-before → 0004-1-after | 0 |
| 广域 | smoke-2048 | 2048 / v1 / multi / missing | 5 | -0.29% | +13.88% | 0005-0-before → 0005-1-after | 0 |
| 广域 | smoke-2048 | 2048 / v1 / single / complete | 0 | -1.56% | -9.43% | 0000-0-before → 0000-1-after | 0 |
| 广域 | smoke-2048 | 2048 / v1 / single / corrupt | 1 | -3.01% | +10.37% | 0001-0-before → 0001-1-after | 0 |
| 广域 | smoke-2048 | 2048 / v1 / single / missing | 2 | -30.64% | +23.10% | 0002-0-before → 0002-1-after | 0 |
| 广域 | smoke-2048 | 2048 / v2 / multi / complete | 15 | +19.53% | +10.95% | 0015-0-before → 0015-1-after | 0 |
| 广域 | smoke-2048 | 2048 / v2 / multi / corrupt | 16 | +14.78% | +6.03% | 0016-0-before → 0016-1-after | 0 |
| 广域 | smoke-2048 | 2048 / v2 / multi / missing | 17 | +2.24% | +18.15% | 0017-0-before → 0017-1-after | 0 |
| 广域 | smoke-2048 | 2048 / v2 / single / complete | 12 | +10.74% | +9.45% | 0012-0-before → 0012-1-after | 0 |
| 广域 | smoke-2048 | 2048 / v2 / single / corrupt | 13 | +21.55% | +9.95% | 0013-0-before → 0013-1-after | 0 |
| 广域 | smoke-2048 | 2048 / v2 / single / missing | 14 | +45.06% | +18.57% | 0014-0-before → 0014-1-after | 0 |
| 广域 | smoke-4096 | 4096 / hybrid / multi / complete | 9 | +11.81% | +9.07% | 0009-0-before → 0009-1-after | 0 |
| 广域 | smoke-4096 | 4096 / hybrid / multi / corrupt | 10 | -0.31% | +7.49% | 0010-0-before → 0010-1-after | 0 |
| 广域 | smoke-4096 | 4096 / hybrid / multi / missing | 11 | -2.74% | +2.07% | 0011-0-before → 0011-1-after | 0 |
| 广域 | smoke-4096 | 4096 / hybrid / single / complete | 6 | +13.41% | +7.19% | 0006-0-before → 0006-1-after | 0 |
| 广域 | smoke-4096 | 4096 / hybrid / single / corrupt | 7 | +8.73% | +8.85% | 0007-0-before → 0007-1-after | 0 |
| 广域 | smoke-4096 | 4096 / hybrid / single / missing | 8 | +21.06% | +34.65% | 0008-0-before → 0008-1-after | 0 |
| 广域 | smoke-4096 | 4096 / v1 / multi / complete | 3 | +18.12% | +10.52% | 0003-0-before → 0003-1-after | 0 |
| 广域 | smoke-4096 | 4096 / v1 / multi / corrupt | 4 | +4.99% | +8.25% | 0004-0-before → 0004-1-after | 0 |
| 广域 | smoke-4096 | 4096 / v1 / multi / missing | 5 | +30.17% | +31.46% | 0005-0-before → 0005-1-after | 0 |
| 广域 | smoke-4096 | 4096 / v1 / single / complete | 0 | +19.46% | +14.63% | 0000-0-before → 0000-1-after | 0 |
| 广域 | smoke-4096 | 4096 / v1 / single / corrupt | 1 | +13.61% | +6.73% | 0001-0-before → 0001-1-after | 0 |
| 广域 | smoke-4096 | 4096 / v1 / single / missing | 2 | +11.26% | +13.92% | 0002-0-before → 0002-1-after | 0 |
| 广域 | smoke-4096 | 4096 / v2 / multi / complete | 15 | +17.69% | +12.99% | 0015-0-before → 0015-1-after | 0 |
| 广域 | smoke-4096 | 4096 / v2 / multi / corrupt | 16 | +18.56% | +16.56% | 0016-0-before → 0016-1-after | 0 |
| 广域 | smoke-4096 | 4096 / v2 / multi / missing | 17 | +15.17% | +6.19% | 0017-0-before → 0017-1-after | 0 |
| 广域 | smoke-4096 | 4096 / v2 / single / complete | 12 | -8.08% | +9.50% | 0012-0-before → 0012-1-after | 0 |
| 广域 | smoke-4096 | 4096 / v2 / single / corrupt | 13 | +17.41% | +3.85% | 0013-0-before → 0013-1-after | 0 |
| 广域 | smoke-4096 | 4096 / v2 / single / missing | 14 | +53.71% | +24.35% | 0014-0-before → 0014-1-after | 0 |
| 广域 | timing-16 | 16 / hybrid / multi / complete | 2 | +2.48% | +2.26% | 0002-0-before → 0002-1-after | 0 |
| 广域 | timing-16 | 16 / hybrid / multi / corrupt | 3 | +3.00% | +0.12% | 0003-0-before → 0003-1-after | 0 |
| 广域 | timing-256 | 256 / hybrid / multi / complete | 2 | +2.74% | +5.91% | 0002-0-before → 0002-1-after | 0 |
| 广域 | timing-256 | 256 / hybrid / multi / corrupt | 7 | +13.61% | +2.97% | 0007-0-before → 0007-1-after | 0 |
| 窄域 | baseline-16 | 16 / hybrid / multi / complete | 18 | -27.88% | -20.02% | 0018-0-before → 0018-1-after | 0 |
| 窄域 | baseline-16 | 16 / hybrid / multi / corrupt | 63 | -23.83% | -17.77% | 0063-0-before → 0063-1-after | 0 |
| 窄域 | baseline-16 | 16 / hybrid / single / complete | 83 | -19.91% | -16.41% | 0083-1-before → 0083-0-after | 0 |
| 窄域 | baseline-16 | 16 / hybrid / single / corrupt | 72 | -17.51% | -29.12% | 0072-1-before → 0072-0-after | 0 |
| 窄域 | baseline-16 | 16 / v1 / multi / complete | 25 | -22.63% | -8.33% | 0025-1-before → 0025-0-after | 0 |
| 窄域 | baseline-16 | 16 / v1 / multi / corrupt | 15 | -23.60% | -19.21% | 0015-0-before → 0015-1-after | 0 |
| 窄域 | baseline-16 | 16 / v1 / single / complete | 46 | -26.56% | -19.05% | 0046-0-before → 0046-1-after | 0 |
| 窄域 | baseline-16 | 16 / v1 / single / corrupt | 80 | -24.72% | -18.99% | 0080-1-before → 0080-0-after | 0 |
| 窄域 | baseline-16 | 16 / v2 / multi / complete | 55 | -25.09% | -18.66% | 0055-1-before → 0055-0-after | 0 |
| 窄域 | baseline-16 | 16 / v2 / multi / corrupt | 45 | -25.37% | -18.73% | 0045-0-before → 0045-1-after | 0 |
| 窄域 | baseline-16 | 16 / v2 / single / complete | 53 | -19.95% | -15.87% | 0053-1-before → 0053-0-after | 0 |
| 窄域 | baseline-16 | 16 / v2 / single / corrupt | 32 | -24.66% | -18.52% | 0032-1-before → 0032-0-after | 0 |
| 窄域 | baseline-256 | 256 / hybrid / multi / complete | 107 | +5.13% | +0.35% | 0107-1-before → 0107-0-after | 0 |
| 窄域 | baseline-256 | 256 / hybrid / multi / corrupt | 119 | +13.18% | +1.09% | 0119-0-before → 0119-1-after | 0 |
| 窄域 | baseline-256 | 256 / hybrid / single / complete | 83 | +1.76% | +2.74% | 0083-1-before → 0083-0-after | 0 |
| 窄域 | baseline-256 | 256 / hybrid / single / corrupt | 50 | +15.33% | -0.62% | 0050-1-before → 0050-0-after | 0 |
| 窄域 | baseline-256 | 256 / v1 / multi / complete | 81 | +20.39% | +17.72% | 0081-1-before → 0081-0-after | 0 |
| 窄域 | baseline-256 | 256 / v1 / multi / corrupt | 148 | +14.04% | +0.35% | 0148-1-before → 0148-0-after | 0 |
| 窄域 | baseline-256 | 256 / v1 / single / complete | 101 | +5.66% | +6.07% | 0101-1-before → 0101-0-after | 0 |
| 窄域 | baseline-256 | 256 / v1 / single / corrupt | 102 | +2.90% | -0.09% | 0102-1-before → 0102-0-after | 0 |
| 窄域 | baseline-256 | 256 / v2 / multi / complete | 66 | +11.70% | +6.16% | 0066-0-before → 0066-1-after | 0 |
| 窄域 | baseline-256 | 256 / v2 / multi / corrupt | 133 | +37.72% | +0.26% | 0133-0-before → 0133-1-after | 0 |
| 窄域 | baseline-256 | 256 / v2 / single / complete | 75 | +7.82% | +0.02% | 0075-1-before → 0075-0-after | 0 |
| 窄域 | baseline-256 | 256 / v2 / single / corrupt | 98 | +36.58% | -0.52% | 0098-1-before → 0098-0-after | 0 |
| 窄域 | smoke-2048 | 2048 / hybrid / multi / complete | 9 | +11.04% | +3.13% | 0009-0-before → 0009-1-after | 0 |
| 窄域 | smoke-2048 | 2048 / hybrid / multi / corrupt | 10 | +5.56% | +4.93% | 0010-0-before → 0010-1-after | 0 |
| 窄域 | smoke-2048 | 2048 / hybrid / multi / missing | 11 | +21.63% | +9.91% | 0011-0-before → 0011-1-after | 0 |
| 窄域 | smoke-2048 | 2048 / hybrid / single / complete | 6 | +15.25% | +4.80% | 0006-0-before → 0006-1-after | 0 |
| 窄域 | smoke-2048 | 2048 / hybrid / single / corrupt | 7 | +6.02% | +7.33% | 0007-0-before → 0007-1-after | 0 |
| 窄域 | smoke-2048 | 2048 / hybrid / single / missing | 8 | +11.58% | +25.45% | 0008-0-before → 0008-1-after | 0 |
| 窄域 | smoke-2048 | 2048 / v1 / multi / complete | 3 | +18.55% | +8.41% | 0003-0-before → 0003-1-after | 0 |
| 窄域 | smoke-2048 | 2048 / v1 / multi / corrupt | 4 | +8.21% | +7.15% | 0004-0-before → 0004-1-after | 0 |
| 窄域 | smoke-2048 | 2048 / v1 / multi / missing | 5 | +19.12% | +13.96% | 0005-0-before → 0005-1-after | 0 |
| 窄域 | smoke-2048 | 2048 / v1 / single / complete | 0 | +0.88% | -6.78% | 0000-0-before → 0000-1-after | 0 |
| 窄域 | smoke-2048 | 2048 / v1 / single / corrupt | 1 | +7.46% | +2.86% | 0001-0-before → 0001-1-after | 0 |
| 窄域 | smoke-2048 | 2048 / v1 / single / missing | 2 | +14.73% | +18.46% | 0002-0-before → 0002-1-after | 0 |
| 窄域 | smoke-2048 | 2048 / v2 / multi / complete | 15 | -3.03% | +7.33% | 0015-0-before → 0015-1-after | 0 |
| 窄域 | smoke-2048 | 2048 / v2 / multi / corrupt | 16 | +19.87% | +9.54% | 0016-0-before → 0016-1-after | 0 |
| 窄域 | smoke-2048 | 2048 / v2 / multi / missing | 17 | +9.33% | +11.66% | 0017-0-before → 0017-1-after | 0 |
| 窄域 | smoke-2048 | 2048 / v2 / single / complete | 12 | -7.01% | +7.12% | 0012-0-before → 0012-1-after | 0 |
| 窄域 | smoke-2048 | 2048 / v2 / single / corrupt | 13 | +0.99% | +11.21% | 0013-0-before → 0013-1-after | 0 |
| 窄域 | smoke-2048 | 2048 / v2 / single / missing | 14 | +30.10% | +22.01% | 0014-0-before → 0014-1-after | 0 |
| 窄域 | smoke-4096 | 4096 / hybrid / multi / complete | 9 | +11.31% | +5.57% | 0009-0-before → 0009-1-after | 0 |
| 窄域 | smoke-4096 | 4096 / hybrid / multi / corrupt | 10 | +18.64% | +5.93% | 0010-0-before → 0010-1-after | 0 |
| 窄域 | smoke-4096 | 4096 / hybrid / multi / missing | 11 | +12.82% | +10.05% | 0011-0-before → 0011-1-after | 0 |
| 窄域 | smoke-4096 | 4096 / hybrid / single / complete | 6 | +13.28% | +6.89% | 0006-0-before → 0006-1-after | 0 |
| 窄域 | smoke-4096 | 4096 / hybrid / single / corrupt | 7 | -1.88% | +4.52% | 0007-0-before → 0007-1-after | 0 |
| 窄域 | smoke-4096 | 4096 / hybrid / single / missing | 8 | +4.01% | +10.74% | 0008-0-before → 0008-1-after | 0 |
| 窄域 | smoke-4096 | 4096 / v1 / multi / complete | 3 | +14.61% | +7.13% | 0003-0-before → 0003-1-after | 0 |
| 窄域 | smoke-4096 | 4096 / v1 / multi / corrupt | 4 | -24.30% | +3.43% | 0004-0-before → 0004-1-after | 0 |
| 窄域 | smoke-4096 | 4096 / v1 / multi / missing | 5 | +7.82% | +21.87% | 0005-0-before → 0005-1-after | 0 |
| 窄域 | smoke-4096 | 4096 / v1 / single / complete | 0 | +12.73% | +5.62% | 0000-0-before → 0000-1-after | 0 |
| 窄域 | smoke-4096 | 4096 / v1 / single / corrupt | 1 | +5.64% | +2.25% | 0001-0-before → 0001-1-after | 0 |
| 窄域 | smoke-4096 | 4096 / v1 / single / missing | 2 | +2.98% | +14.01% | 0002-0-before → 0002-1-after | 0 |
| 窄域 | smoke-4096 | 4096 / v2 / multi / complete | 15 | +19.17% | +8.99% | 0015-0-before → 0015-1-after | 0 |
| 窄域 | smoke-4096 | 4096 / v2 / multi / corrupt | 16 | -0.49% | +9.60% | 0016-0-before → 0016-1-after | 0 |
| 窄域 | smoke-4096 | 4096 / v2 / multi / missing | 17 | +11.42% | +5.33% | 0017-0-before → 0017-1-after | 0 |
| 窄域 | smoke-4096 | 4096 / v2 / single / complete | 12 | -5.56% | +3.43% | 0012-0-before → 0012-1-after | 0 |
| 窄域 | smoke-4096 | 4096 / v2 / single / corrupt | 13 | +19.28% | +7.32% | 0013-0-before → 0013-1-after | 0 |
| 窄域 | smoke-4096 | 4096 / v2 / single / missing | 14 | +25.48% | +12.89% | 0014-0-before → 0014-1-after | 0 |
| 窄域 | timing-16 | 16 / hybrid / multi / complete | 9 | +3.05% | -0.16% | 0009-1-before → 0009-0-after | 0 |
| 窄域 | timing-16 | 16 / hybrid / multi / corrupt | 3 | +3.14% | +2.39% | 0003-0-before → 0003-1-after | 0 |
| 窄域 | timing-256 | 256 / hybrid / multi / complete | 5 | +3.00% | +3.80% | 0005-1-before → 0005-0-after | 0 |
| 窄域 | timing-256 | 256 / hybrid / multi / corrupt | 7 | +3.29% | +1.52% | 0007-0-before → 0007-1-after | 0 |

所有触发标签的同次 on 样本如下。read 与 hash 列仍是重叠区间，不能求和解释 elapsed。

两轮没有 on 样本触发固定 slow 条件；未触发不等于没有调度波动。

## 真实取消与持久化

分别保留两轮 v1/hybrid/v2 × Stop/SIGTERM 的 6 个探针。Stop 的 ACK 与进入 terminal 时间分开；SIGTERM 没有 HTTP ACK。terminal 包含 HTTP/poll 或退出等待调度，不能视为纯 I/O drain 延时。各项原始证据均核查 checkpoint 未变、零 checkpoint 写尝试及 payload SHA 独立重验。

| 轮次 | 格式 | 模式 | considered / total | hash jobs | ACK ms | terminal ms | checkpoint SHA / payload 重验 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 广域 | v1 | stop | 2043 / 16384 | 2042 | 19.165 | 31.670 | 通过 / 通过 |
| 广域 | v1 | sigterm | 1505 / 16384 | 1504 | — | 9.628 | 通过 / 通过 |
| 广域 | hybrid | stop | 1685 / 16384 | 1684 | 15.722 | 29.461 | 通过 / 通过 |
| 广域 | hybrid | sigterm | 1515 / 16384 | 1514 | — | 13.082 | 通过 / 通过 |
| 广域 | v2 | stop | 1646 / 16384 | 1645 | 18.067 | 30.829 | 通过 / 通过 |
| 广域 | v2 | sigterm | 2247 / 16384 | 2246 | — | 11.561 | 通过 / 通过 |
| 窄域 | v1 | stop | 1931 / 16384 | 1930 | 15.807 | 28.546 | 通过 / 通过 |
| 窄域 | v1 | sigterm | 1610 / 16384 | 1609 | — | 9.223 | 通过 / 通过 |
| 窄域 | hybrid | stop | 1838 / 16384 | 1837 | 18.307 | 31.098 | 通过 / 通过 |
| 窄域 | hybrid | sigterm | 1412 / 16384 | 1411 | — | 13.173 | 通过 / 通过 |
| 窄域 | v2 | stop | 2464 / 16384 | 2463 | 22.685 | 35.627 | 通过 / 通过 |
| 窄域 | v2 | sigterm | 1753 / 16384 | 1752 | — | 23.062 | 通过 / 通过 |

## 验证与保留的失败记录

| 最终验证 | passed | failed | ignored | target 数 |
| --- | --- | --- | --- | --- |
| recovery-tests | 158 | 0 | 0 | 1 |
| example-tests | 5 | 0 | 0 | 1 |
| full-rust | 1937 | 0 | 10 | 34 |

- 默认与 `checkpoint-blocking-diagnostics` 两次严格 Clippy 均退出 0（`-D warnings`）。
- Python 工具测试按实际日志分别列出，重复执行不累加为独立测试数量：
  - `tools-final-tests.log`：77 passed。
  - `python-tests.log`：77 passed。
  - `tools-green.log`：76 passed。
- 首次窄候选 storage 运行保留为 `recovery-tests-initial-failure.*`：157 passed / 1 failed。per-layer 过滤下 enabled! 意外为 true，触发 off 强断言。随后完整库运行的旧 hash 捕获也出现同类断言，保留为 1718 passed / 1 failed / 4 ignored 的首次记录。三个诊断捕获 helper 统一改为全局 LevelFilter，隔离整个 subscriber 的启停；保留 SILENT 及强断言。SILENT 之前已经存在，具体注册交错未捕获，不能将 SILENT 或某种交错认定为已证实根因。修复仅测试，最终通过结果见上表。
- Apple `__eh_frame` linker 警告出现在保留的首次测试构建；最终存储测试构建仍报告同类警告。该警告针对测试二进制，不将其归于最终 release 构建。
- 触及文件的 rustfmt 已检查；全仓 fmt 保留 `store.rs` 两处既有差异，不因本轮重排无关代码。

## 源码、二进制与归档绑定

基线来自固定计划 `cef68672a3d167bc7d94bc16c52391bf01981c6b`。最终验证与 release 构建使用相同的 153 项源码 SHA manifest；报告生成前逐项复核当前源码和工具 SHA。构建命令、退出码、测试日志、样本原始输出和审计 JSON 均归档。文档随后生成，不改变已验证的生产源码。

| 轮次 | 二进制 | SHA-256 |
| --- | --- | --- |
| 广域 | baseline | `4a6aa425f2d616a7c5ed5a6f04b6ea85b5106823cbb510f18d55c3f6e2419d3e` |
| 广域 | current | `7f9c822aaaa032200d51ed063852411e8be51bef50d268d8bcf1a9fafa803fec` |
| 广域 | current-service | `74f112a297cf24f490fbb4e6091fcc643fac1ccbec3689a357138b3202db76e7` |
| 窄域 | baseline | `4a6aa425f2d616a7c5ed5a6f04b6ea85b5106823cbb510f18d55c3f6e2419d3e` |
| 窄域 | current | `e3fd9f8d615f5f1a9ac65276b50a41eb4ca5548bdb337e2ba9fbab529451dc03` |
| 窄域 | current-service | `81bd14746e01e60beefa71f3d7050822e108887dd0730e8d218a6bb66adbea95` |

| 轮次 | 归档 | 成员验证 | 字节数 | SHA-256 |
| --- | --- | --- | --- | --- |
| 广域（未采纳） | [证据索引](validation/recovery-read-wide-2026-10-03/README.md) | 7871 / 7871 | 7912212 | `e9ea0f8f45318f429327406b8f50a4063ee0ecf90bdc26b9b49e94a93ceae219` |
| 窄域（最终） | [证据索引](validation/recovery-read-small-2026-10-03/README.md) | 11535 / 11535 | 8371404 | `ae3e58919f22aba66d8ddc2cb98848f6e81d21ba42eb70cdbfd5248f997579cf` |

- [广域独立审计](validation/recovery-read-wide-2026-10-03/final-independent-audit.md)
- [窄域独立审计](validation/recovery-read-small-2026-10-03/final-independent-audit.md)
- [广域完整性清单](validation/recovery-read-wide-2026-10-03/archive-integrity.json)
- [窄域完整性清单](validation/recovery-read-small-2026-10-03/archive-integrity.json)

## 结论适用范围

两个完整实验均通过各自的环境核查；休眠与 wall/monotonic 差值检查见 awake-session 原始记录。本机 warm-cache 的吞吐收益不能外推为冷盘、不同存储、网络下载吞吐或 Debian/Oracle 部署收益。32 KiB 与短尾片的路径选择有行为测试；2/4 MiB 为完整、损坏、缺失的 smoke 对照，不能替代大样本性能验收。

主比较 payload 在独立 verify 成功后按保留策略删除；现有日志、元数据及 SHA receipt 审计不是重新读取已删除字节。取消探针 payload 保留并独立重哈希。服务探针记录和持久化状态被核对，但没有另存逐次原始 HTTP 请求响应全文。

本轮未推送远端、未部署 Debian 或 Oracle；部署需另行按各主机状态与回滚流程执行。
