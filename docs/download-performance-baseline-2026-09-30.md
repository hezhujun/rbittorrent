# 下载数据通路性能基线（2026-09-30）

本轮建立可重复的本地性能基线，为后续优化提供同口径对照。没有更改生产下载窗口、片大小、checkpoint 频率或持久化承诺；试跑发现的兼容性及停止竞态单独修复。

## 方法

Apple M1、8 个逻辑 CPU、8 GiB 内存，macOS 26.5.2 arm64，rustc 1.97.0-nightly (d3cd04068 2026-05-16)、Python 3.14.7，release/offline 构建。每次进程使用新临时目录、确定性数据、loopback TCP seed 与私有 HTTP Tracker。v1/hybrid 经过生产准备和 torrent runner，v2 经过生产 v2 准备和 runner。每任务独立 Tracker 与下载目录；单任务和四任务分别运行，四任务并发共享生产进程级 checkpoint 写锁。

正式矩阵：v1、hybrid、v2 × 1/4 任务 × 256/1024 KiB piece，每任务 32 MiB。每组合预热一次、正式三次，轮换运行顺序；运行正式矩阵时没有并行 cargo 编译。结果以中位数和最小—最大值呈现，三次样本不报告 p95。

有效吞吐量为校验成功的 payload 字节除以 runner 启动到完成并收尾的时间。准备、生成数据与下载后独立校验不进入这一分母。全部任务必须有完整持久化完成位，逐字节读取 payload 与原始数据比较，生产 session committed bytes 总量必须一致，任何失败会话都会拒绝整个样本。v2 另外通过生产 prepare 重新校验磁盘；v1/hybrid 不宣称完成了完整冷恢复。

## 结果

48 次运行全部成功（12 次预热、36 次正式样本），120 个 torrent 共 3840 MiB / 3.75 GiB 独立内容校验通过；正式样本 2880 MiB。以下全部排除预热，吞吐为所有任务合计。

| 格式 | 任务数 | piece KiB | MiB/s 中位数（最小–最大） | CPU 平均核数 | 峰值 RSS MiB | 收尾 ms |
|---|---:|---:|---:|---:|---:|---:|
| v1 | 1 | 256 | 14.15（11.39–15.34） | 0.387 | 84.0 | 1.44 |
| v1 | 1 | 1024 | 54.87（53.92–56.26） | 0.475 | 87.5 | 0.71 |
| v1 | 4 | 256 | 17.35（16.91–17.37） | 0.540 | 89.5 | 3.01 |
| v1 | 4 | 1024 | 76.40（54.46–77.51） | 0.580 | 107.2 | 1.51 |
| hybrid | 1 | 256 | 14.24（7.89–14.32） | 0.427 | 84.2 | 1.47 |
| hybrid | 1 | 1024 | 52.87（52.32–53.79） | 0.503 | 87.7 | 0.66 |
| hybrid | 4 | 256 | 17.38（17.33–17.44） | 0.565 | 89.8 | 2.71 |
| hybrid | 4 | 1024 | 79.15（78.46–81.79） | 0.649 | 105.6 | 1.54 |
| v2 | 1 | 256 | 22.13（21.76–23.08） | 0.422 | 82.9 | 2.64 |
| v2 | 1 | 1024 | 77.33（77.00–78.00） | 0.567 | 86.6 | 0.00 |
| v2 | 4 | 256 | 29.43（29.06–29.87） | 0.597 | 88.8 | 1.80 |
| v2 | 4 | 1024 | 125.02（123.10–126.12） | 0.778 | 103.6 | 0.06 |

CPU 核数、RSS、收尾列也是各组三次中位数。纯 v2 的 0.00 ms 表示 runner 可能在完成位观察前已自然退出，并非中途 Stop 无成本。48 次运行中收尾最大值为 4.23 ms。

累计等待按总有效 MiB 归一化（ms/MiB，中位数）：

| 格式 | 任务数 | piece KiB | payload I/O | checkpoint |
|---|---:|---:|---:|---:|
| v1 | 1 | 256 | 19.702 | 44.667 |
| v1 | 1 | 1024 | 5.129 | 9.107 |
| v1 | 4 | 256 | 30.648 | 192.937 |
| v1 | 4 | 1024 | 6.639 | 41.410 |
| hybrid | 1 | 256 | 19.814 | 43.468 |
| hybrid | 1 | 1024 | 5.100 | 9.305 |
| hybrid | 4 | 256 | 29.977 | 190.953 |
| hybrid | 4 | 1024 | 6.897 | 38.883 |
| v2 | 1 | 256 | 19.047 | 20.203 |
| v2 | 1 | 1024 | 5.120 | 4.317 |
| v2 | 4 | 256 | 29.374 | 100.329 |
| v2 | 4 | 1024 | 8.423 | 19.956 |

payload commit lane 等待在本模型中很小：v1/hybrid 各组中位数不足 0.003 ms/MiB，纯 v2 为 0；每任务只有一个 seed，因此这不能排除多 peer 下的同任务竞争。

## 下一项优化

优先拆解 **checkpoint 排队与持久化成本**，再评估缩小写锁范围：

1. 256 KiB piece 下，从一任务到四任务，总吞吐中位数仅增至 v1 1.23 倍、hybrid 1.22 倍、v2 1.33 倍；checkpoint 累计等待/MiB 分别从 44.67→192.94、43.47→190.95、20.20→100.33 ms。CPU 全进程平均核数不足 1，当前数据不支持先做 SIMD 或增加网络并发。
2. 源码佐证：v1/hybrid 的 `CheckpointStore::save_completed_file_state` 和 v2 的 `persist_completed_state` 分别受全进程写锁保护。四个独立下载目录也被同类写锁串行化，这是值得验证的候选原因；统计还包含磁盘/目录 sync，不能断言全部成本都来自锁。
3. 下一步先分别记录等待全局锁、读取/合并/序列化、原子替换与同步的耗时，并增加共享 manifest 场景。若确认为跨目录锁竞争，再将协调范围收敛到实际共享持久化资源，同一 manifest/path 仍必须串行；保留 Remove、精确恢复、完成位并集、选择/身份验证、取消和持久化 ACK 约束。
4. 1024 KiB piece 吞吐更高，但同时改变 checkpoint 次数、hash/write 批量和请求行为，不能仅归因于 checkpoint。hybrid 单任务 256 KiB 的 7.89–14.32 MiB/s、v1 四任务 1024 KiB 的 54.46–77.51 MiB/s 显示明显波动；三次样本且单次仅约 0.4–7.6 秒，用于建立基线，不据此声称长期稳定提速。

本轮只建立基线并修复阻碍真实验收的两个问题，尚未实施 checkpoint 性能改动。片大小由 torrent 元数据决定，不是下载器可以随意修改的性能参数。

## 原始数据与复现

- [汇总与环境/源码指纹](benchmarks/download-baseline-2026-09-30/summary.json)
- [全部 48 次逐样本数据](benchmarks/download-baseline-2026-09-30/results.jsonl)，保留 warmup 标志、CPU user/system、每任务校验结果及所有计时。
- [测量时的生产代码差异](benchmarks/download-baseline-2026-09-30/production-diff.json)：基点 `cb4a51a62cc99e10c85ea395fbf4c537aa8b13bf`，叠加 hybrid 与停机修复，测量期间源码冻结。
- release binary SHA-256：`27eebc17a9cee6c918b94721cce3c2c474f265951e30116a4f49cb92133935dd`。harness/runner/diff 的指纹在汇总 metadata 中。
- 完整临时日志位于 `/tmp/rb-download-baseline-20260930-main`；此前失败试跑的目录与最终成功目录分开，不混入本报告。

复现命令：

```sh
cargo build --release --locked --offline --example download_baseline
python3 tools/download-baseline/run.py \
  --binary target/release/examples/download_baseline \
  --output /tmp/rb-download-baseline-new \
  --mib 32 --tasks 1,4 --piece-kib 256,1024 --warmups 1 --repetitions 3
```

## 边界

- CPU/RSS 覆盖整个 fixture 子进程，包括 seed、准备、验证和清理；CPU 平均核数可能大于 1。
- payload/checkpoint 时间是会话累计等待，各会话可重叠，不能换算成墙钟占比。payload I/O 含 hash/write/sync；checkpoint 含排队，尚未拆分锁等待与实际写盘。
- 完成检查每 5 ms 读取 checkpoint，带来观察延迟与额外读 I/O。shutdown 指完成下载后通知停止至全部 runner 返回，不含随后 seed/tracker finish，也不代表下载中途 Stop。
- 新目录不等于冷 OS/APFS/SSD 缓存。一个 seed/任务且通过 loopback TCP，不覆盖公网发现、多 peer、uTP、上传和实际 swarm。
- 各任务独立 manifest，不覆盖服务中多个 torrent 共用大 manifest 的增长；v1/hybrid 仍受全进程 checkpoint 写锁约束。
- 这是一份当前版本基线，没有优化前后对照，不能据此宣称公网提速。

## 试跑中发现的问题

1. hybrid 的 piece layers 字典键是二进制 SHA-256。旧 v1 视图投影把它们按 UTF-8 转换，合法多片 hybrid 因此失败。只从临时 v1 投影移除此字段，v2 验证、原始 info bytes 与两种 info hash 保持。新增合法/非法 layer 两项回归，先复现再修复。
2. 私有 torrent 停止时，Tracker reducer 释放 generation 通道；session 随机先收到通道关闭，误报 Tracker 切换。修复只在已有停止信号时保留真实收尾结果，真实切换和未停止的异常关闭仍报错；判断在收尾前固定，稍后到达的 Stop 不会抹去先发生的真实切换。四项确定性回归在旧逻辑上全部失败，另外覆盖无 Stop 的通道关闭与迟到 Stop。
3. fixture 最初错误共享多任务 Tracker 状态，已改为与生产一致的每任务独立实例。单任务仍复现的停止误报不能归因于这项 fixture 修正。所有失败试跑均保留诊断且不进入正式结果。

运行方法与字段说明见 [工具说明](../tools/download-baseline/README.md)。

## 验证记录

- 完整串行 Rust：1789 passed / 9 ignored，0 failed；覆盖六项新增停止边界及两项 hybrid layer 回归。
- 压测运行器：6 项测试通过，包含子进程非零退出、超时、SIGTERM 回收、资源单位和无效统计拒绝。
- 旧停止逻辑的四项确定性测试全部失败；修复后通过。hybrid 合法二进制 layer 先复现 UTF-8 失败，修复后相关 107 项 metainfo 测试通过。
- 严格全目标 Clippy 通过；全库 fmt 输出与起始基线完全相同，仅既有 discovery/store.rs 两处差异，本轮修改格式通过。
- 12 个 1 MiB 烟雾组合全部通过（3 版本 × 1/4 任务 × 256/1024 KiB piece）。
- 本轮未改变 Web，也未执行部署。此前 linker compact-unwind 警告仍存在，不将其描述为新问题。
