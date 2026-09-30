# Checkpoint 耗时拆分与共享目录对照（2026-09-30）

本步承接 [下载性能基线](download-performance-baseline-2026-09-30.md)，增加实际 completed checkpoint 路径的细分观测和共享目录对照。锁、完成位合并、持久化 ACK、文件权限及写入顺序保持不变；本步没有放宽同步或发布性能策略改动。

## 为什么先细分

上一轮发现多任务 checkpoint 累计等待增长，但这一指标同时含容量、每个 manager 的 writer、全局锁排队及实际读写。仅凭总等待无法决定应改锁还是改写盘路径。

v1/hybrid 的全局锁覆盖 manifest 读改写、每任务 sidecar 和 split metadata；不同 manifest 也可能指向同一 sidecar。v2 exact/completed 写入使用另一把全局锁，仍需区分精确覆盖和完成位并集合并。服务 Remove 的 sidecar/v2 文件删除依赖任务生命周期排空，不能单靠文件写锁来保证不复活已删除记录。

原始路径字符串、torrent ID、目标文件 inode 均不是充分的资源锁身份：路径存在相对/绝对、父目录 symlink 和大小写别名，原子 rename 也会更换 inode。因此本步维持原锁，只收集决策证据。

## 测量口径

caller、batch 和 storage 为不同统计集合，不能把它们的总耗时相加。caller 是调用方等待；batch 只由 leader 记录全局锁等待与分组，已合并的 follower 不重复算一次物理写；storage 只记录真实落盘分组。atomic 的 prepare/write+flush/sync_data/rename 是 atomic 总时间的子区间，不能再加到总数里。

codec 编解码含元数据读取、权限检查及可能的首次 blob 写入，不等于纯 CPU 序列化。主 checkpoint 的原子写保持既有 flush → sync_data → rename，不含新增父目录 fsync；首次 metadata blob 的目录同步仍包含在 codec 阶段。本步不增加断电持久性保证。

shared 模式下，v1/hybrid 共用下载根与 manifest，每任务仍使用独立 RuntimeDataManager/Tracker，与生产准备流程一致；v2 共用下载根、各任务仍有独立 resume 文件。所有 payload 路径互不重叠，下载后逐任务重新读完成位并验证全部字节；v1/hybrid 另核对共享 manifest 恰好保留全部任务。

只使用 loopback TCP、一个 seed/任务、256 KiB piece、32 MiB/任务。CPU/RSS 含 seed、准备、最终校验与清理；累计等待跨任务重叠，不是墙钟占比。每次新目录不等于冷缓存，短样本不代表公网或长期稳定吞吐。

## 正式结果

环境：Apple M1、8 逻辑 CPU、8 GiB 内存、macOS 26.5.2 arm64；rustc 1.97.0-nightly (d3cd04068 2026-05-16)、Python 3.14.7，release/offline 构建。正式矩阵不与 Cargo 编译并行。

12 组合各预热一次、正式三次，运行顺序按轮次轮换；48 次运行全部成功，含 36 正式样本，共 3.75 GiB 独立校验。所有样本均为每任务 128 次 caller/batch/storage，一调用一存储组，未出现合批；v1/hybrid 每组两次主状态写，v2 一次，全部计数守恒。

下表排除预热，吞吐为三次中位数（最小–最大）。所有耗时列为“每个样本累计量 / storage 组数”的三次中位数，单位 ms/组；本模型每 batch 恰好一个组。**同步包含在原子写总耗时中，不能把两列相加**。三组中位数来自各自分布，也不应加成总耗时。

| 格式 | 布局 | 任务 | MiB/s（最小–最大） | 全局锁等待 | 读取/解码 | 编码/准备 | 原子写总计 | 其中 sync_data |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| v1 | isolated | 1 | 13.70（13.68–16.38） | 0.000 | 0.452 | 0.707 | 10.544 | 7.966 |
| v1 | isolated | 4 | 14.74（14.12–15.09） | 40.451 | 0.773 | 0.817 | 14.892 | 9.399 |
| v1 | shared | 1 | 13.97（13.74–19.04） | 0.000 | 0.445 | 0.638 | 10.334 | 7.802 |
| v1 | shared | 4 | 14.31（14.28–14.41） | 45.506 | 1.075 | 1.606 | 14.408 | 10.087 |
| hybrid | isolated | 1 | 14.19（14.11–14.24） | 0.000 | 0.378 | 0.586 | 10.056 | 7.989 |
| hybrid | isolated | 4 | 16.22（15.44–17.10） | 36.161 | 0.612 | 0.718 | 13.590 | 9.164 |
| hybrid | shared | 1 | 11.30（9.46–13.67） | 0.000 | 0.375 | 0.607 | 12.351 | 9.930 |
| hybrid | shared | 4 | 14.42（14.24–15.82） | 43.456 | 1.065 | 1.399 | 14.277 | 9.479 |
| v2 | isolated | 1 | 20.56（20.30–21.00） | 0.000 | 0.106 | 0.014 | 5.502 | 4.064 |
| v2 | isolated | 4 | 24.78（23.52–26.47） | 20.057 | 0.144 | 0.018 | 8.955 | 5.556 |
| v2 | shared | 1 | 20.85（20.37–21.54） | 0.000 | 0.115 | 0.014 | 5.421 | 3.999 |
| v2 | shared | 4 | 26.35（26.16–26.56） | 18.653 | 0.147 | 0.017 | 8.374 | 5.200 |

单任务全局锁等待四舍五入为 0.000 ms，不是没有任何开销。每任务只一个 seed/会话，没有制造同一 manager 下的多 peer checkpoint 合批竞争；不能把没有合批解释为合批功能无效。caller/batch/storage 细分覆盖整个 fixture 内 completed-write API，包括经过此 API 的准备/停止调用，其他 exact/save_data/remove 路径不在统计范围。

## 关闭计时对照

同一二进制、源码和 fixture，v1/shared/四任务/256 KiB，再执行关闭细分计时的一次预热与三次正式测量，四次均通过内容校验。开启组为 14.31（14.28–14.41）MiB/s，关闭组为 14.71（13.18–14.82）MiB/s。区间重叠，样本少且先后运行，不能据此量化稳定记录开销或宣称零开销；两组不是代码优化前后对照。

关闭时细分指标全部为 `null`，不把缺测解释为零；会话统计和内容/完成位校验仍保持。[关闭组汇总](benchmarks/checkpoint-cost-2026-09-30/off-control/summary.json)、[四次原始记录](benchmarks/checkpoint-cost-2026-09-30/off-control/results.jsonl)。全部源码、harness、runner、binary 指纹与开启组一致。主矩阵加关闭对照共 52 次运行、4.25 GiB 有效内容通过独立校验。

## 决策与下一项

- **全局锁排队已被直接测出。** 四任务 v1/hybrid 每组等待 36.16–45.51 ms，v2 等待 18.65–20.06 ms；单任务基本没有竞争。这是缩小不相干状态文件之间串行范围的依据，尚不能保证放开后磁盘吞吐同比提高。
- **实际同步也是明显成本。** 单任务 v2 每组原子写约 5.4–5.5 ms，其中 sync_data 约 4 ms；四任务原子写约 8.4–9.0 ms，其中同步约 5.2–5.6 ms。不能用取消 sync 或提前 ACK 换取“加速”。
- **共享 manifest 有额外处理成本。** 四任务 v1 读取/解码约 0.77→1.08 ms，编码/准备约 0.82→1.61 ms；hybrid 同方向增加。该阶段含文件系统检查，不应据此断言是 JSON CPU 瓶颈。短样本存在明显波动，不宣称 v1/hybrid 优劣或精确增长比例。
- 下一项选择 **纯 v2 独立 checkpoint 资源的锁隔离实验**：exact/completed 必须使用同一个稳定资源身份，路径别名不能绕过互斥；Remove 与迟到保存仍遵守任务生命周期排空。增加相同/不同资源、路径别名、精确恢复、旧快照合并、取消/错误、删除交错回归，再用本矩阵比较。
- v1/hybrid 暂保留现有全局锁。跨 manifest 的 sidecar/metadata 共享尚需完整资源集合设计，不能直接按 task ID 或 manifest 字符串拆锁。

本步完成定位和可复用观测，没有修改生产性能策略，不构成优化前后提速结论。

## 数据与复现

- [正式汇总及环境/源码指纹](benchmarks/checkpoint-cost-2026-09-30/main/summary.json)
- [全部 48 次原始样本](benchmarks/checkpoint-cost-2026-09-30/main/results.jsonl)
- [测量时完整生产代码差异](benchmarks/checkpoint-cost-2026-09-30/main/production-diff.json)，包括当时未跟踪的计时模块；基点 `078e8509b94b1e37dfdc9e43bc68a77d91e1ce88`。
- binary SHA-256：`4f2419cddb16a9a6d8434d79d29070cfb55e31b67e0b40c65cbad2f35d8ff6c6`。原始 stdout/stderr 位于 `/tmp/rb-checkpoint-cost-main-20260930`。

```sh
cargo build --release --locked --offline --example download_baseline
python3 tools/download-baseline/run.py \
  --binary target/release/examples/download_baseline \
  --output /tmp/rb-checkpoint-cost-new \
  --storage-layouts isolated,shared --checkpoint-timing on \
  --mib 32 --tasks 1,4 --piece-kib 256 --warmups 1 --repetitions 3
```

更多字段及 on/off 控制说明见 [工具文档](../tools/download-baseline/README.md)。

## 验证记录

- 三项新增 Rust 真实存储回归通过：三个调用合并为一组/两次主状态写、sidecar 原子替换失败与取消排队不报成功、v2 一次真实 resume 写入。
- 运行器 11 项测试通过，覆盖严格 schema/任务/布局校验、缺失或失败事件拒绝、计数守恒、计时关闭时 null、包含未跟踪生产模块的源码快照、超时和子进程回收。
- 完整串行 Rust 复跑：1792 passed / 9 ignored；严格全目标 Clippy 通过。全库 fmt 输出与起始基线相同，仅既有 discovery/store.rs 两处差异。
- 首次全量测试的 `dht::runtime::tests::cloned_handles_share_one_socket_and_serialize_discovery_requests` 在 good 节点数断言失败（0 != 1），两个查询 token 均成功；该文件未修改。单独复跑及完整复跑通过。源码审查未发现调用本步计时路径，首次失败原因尚未确认，未用修改测试或跳过断言来规避。失败与复跑日志保留在 `/tmp/rb-checkpoint-cost-full-test.log`、`/tmp/rb-checkpoint-cost-dht-recheck.log`、`/tmp/rb-checkpoint-cost-full-test-recheck.log`。
- 24 个 1 MiB 烟雾组合通过：3 格式 × 2 布局 × 1/4 任务 × 256/1024 KiB piece，内容校验与细分计时守恒均通过。
- 未修改下载调度或持久化策略，未推送、未部署。既有 macOS linker compact-unwind 警告保持。
