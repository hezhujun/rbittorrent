# 纯 v2 单任务慢样本定位（2026-09-30）

本步承接 [资源锁隔离验收](v2-checkpoint-lock-isolation-2026-09-30.md)，调查此前单任务偶发下降，并评估目录身份缓存是否值得引入。旧版为全局 v2 写锁的 `9e3d4a3`，新版为资源锁的 `3cd6f8f`；使用此前保存、SHA-256 完全匹配的 release 二进制。生产 Rust 源码保持这两个已验收版本。

本轮保留现有资源锁，不增加目录身份缓存。较长的低日志配对中，单任务吞吐中位数变化为 +1.14% / −1.83%，最差配对 −5.80%；未复现此前约 −28% 的降幅，但不能据此宣称问题已消除。四任务两个布局均约 +21%。单独诊断中目录解析累计仅约占下载墙钟的 1.3%，无法解释此前的大幅下降；后续等待可复现证据再改生产路径。

## 方法与边界

主组采用 pure v2、单任务、256 MiB、256 KiB piece、isolated/shared，每组合预热一对、正式四对，版本先后顺序分别为旧→新、新→旧、旧→新、新→旧，组合位置轮换。每个单任务为 1024 片，是之前 32 MiB 样本的八倍；仍是十余秒级下载，不是小时级稳定性实验。单任务下 isolated/shared 只是目录布局不同，不能当成两组独立并发证据。

主组关闭 checkpoint 细分 DEBUG，保留 INFO 会话汇总，不称为无日志。四任务控制使用 64 MiB/任务，以限制同进程 seed/fixture 内存；其结果与单任务主组分别统计。开启细分日志的诊断组单独运行，不能拿其吞吐与 off 组直接当作锁改动收益。

在运行前固定组合、预热和四个正式配对，不因慢样本方向延长或删样；若出现失败或可确认的外部干扰，记录失败并单独报告重跑。所有原始成功样本保留。新比较工具复用既有 fixture 校验器，同时保存二进制、各自源码、实际执行工具的指纹；源码归属由调用者显式指定，本次另由上一报告已验证的二进制哈希核对。

同机 Apple M1 / 8逻辑CPU / 8GiB，macOS 26.5.2 arm64；release 二进制，测量期间不并行 Cargo 构建。每次新 payload 目录但不清 OS 缓存。CPU/RSS 包含本地 seed、生成、恢复校验与清理；256 MiB 先行试跑为 12.38 秒、RSS 529.6 MiB。数据均经过内容与 checkpoint 完成位校验。

## 成本解释的限制

单任务完成每片时依次等待 payload 提交和 checkpoint 保存。payload 的计时包含哈希、目录操作、打开/定位文件、写入/flush/sync；目前没有单独测出 payload sync 的贡献。checkpoint 的 sync_data 区间包含 Tokio 阻塞线程排队、系统调用和异步恢复，不能直接解释成物理磁盘服务时间。

caller/batch/storage 为嵌套或重叠统计集合；atomic 子阶段包含于总原子写时间，不能重复相加。原始单次 storage 事件可计算 checkpoint 操作的分位数，不能将其叫作下载完成延迟的分位数，也不能把会话累计量称作尾延迟。off 时缺失的细分字段保留 null。

## 配对结果

以下全部排除预热；每行四对。吞吐是全部已校验字节除以下载墙钟，单位 MiB/s；括号为该版四次最小–最大。中位数之比与逐对比率的中位数分别计算，不能互换。

| 组 / 布局 | 旧版吞吐中位（范围） | 新版吞吐中位（范围） | 中位数之比变化 | 配对变化中位（范围） |
|---|---:|---:|---:|---:|
| 单任务 off / isolated | 20.639（20.565–20.777） | 20.874（20.599–21.034） | +1.14% | +0.89%（+0.16% 至 +1.74%） |
| 单任务 off / shared | 20.800（20.587–21.056） | 20.419（19.835–20.660） | -1.83% | -1.83%（-5.80% 至 +0.35%） |
| 四任务 off / isolated | 28.089（27.450–28.291） | 33.980（33.612–34.279） | +20.97% | +20.31%（+20.13% 至 +24.88%） |
| 四任务 off / shared | 27.869（27.359–28.260） | 33.795（33.004–33.899） | +21.26% | +20.66%（+18.66% 至 +23.17%） |

四任务八对均为正收益，最低 +18.66%；单任务 shared 的最差配对为 21.056→19.835 MiB/s。每组仅四对，未做统计显著性或长时稳定性判断，不能外推公网、多 peer、其他硬件、v1/hybrid。较长样本和关闭 DEBUG 同时改变了条件，不能把此前波动归因于其中单一因素。

| 组 / 布局 | CPU 平均占用核数中位 旧→新 | 峰值 RSS 中位 MiB 旧→新 |
|---|---:|---:|
| 单任务 off / isolated | 0.457→0.459 | 529.9→528.5 |
| 单任务 off / shared | 0.456→0.465 | 530.4→530.2 |
| 四任务 off / isolated | 0.603→0.761 | 153.4→155.5 |
| 四任务 off / shared | 0.598→0.780 | 153.5→155.7 |

CPU/RSS 是整个 fixture 进程，不能当作实际下载客户端常驻内存；四任务吞吐增加同时平均 CPU 核数增加，不能据此声称 CPU 效率提高。

## 单独的阶段诊断

仅 shared、单任务、256 MiB、计时开启；预热一对、正式两对，每次 1024 个 storage 事件。该组旧/新吞吐中位为 20.436/19.900 MiB/s（中位数之比 −2.62%，配对中位 −2.56%），不与 off 组拼接。以下 sync 是每次 checkpoint 的 `atomic_sync_us` 事件，单位 ms。

| 样本（执行序号） | sync P50 | sync P95 | sync 最大值 | 目录解析累计 ms | 解析累计 / 下载墙钟 |
|---|---:|---:|---:|---:|---:|
| 旧 002 | 3.788 | 4.745 | 10.557 | 未记录 | 未知 |
| 新 003 | 3.853 | 4.736 | 11.920 | 164.412 | 1.270% |
| 新 004 | 3.774 | 4.782 | 11.140 | 163.507 | 1.279% |
| 旧 005 | 3.671 | 4.706 | 28.392 | 未记录 | 未知 |

P50 为中位数，P95 取排序后零基索引 `floor(0.95 × (N−1))`，不插值。新旧四个样本的 sync P50 为 3.671–3.853 ms，P95 为 4.706–4.782 ms。每版两次不足以根据最大值差异宣称尾延迟改善。

对旧报告的慢配对 `018-after-shared-t1` / `019-before-shared-t1` 重读原始日志：新版墙钟多约 550.5 ms，其中 checkpoint 累计多约 299.2 ms（其 sync 子阶段多约 248.4 ms），payload I/O 累计多约 243.3 ms；目录解析仅约 20.8 ms。旧慢样本新版开头每 16 事件的 sync 均值为 9.84、7.54、8.16、5.58 ms，后半逐渐回到约 3.7–3.9 ms。这个时序支持“当时持久化阶段一起变慢”的观察，不能确定 OS、设备或 Tokio 排队的根因。

本轮新版两次诊断用相同的 16 事件粒度检查开头 128 事件，块均值为 3.411–3.960 ms，没有重现上述高延迟平台。另存全样本八等分统计，但 1024 事件时每块 128 个，不能只用这个较粗粒度排除短暂开头问题。分析脚本及两个 JSON 同时保存这两种分组；最后不足 16 个事件的块用实际数量求均值，空块省略。

目录解析 1.27%–1.28% 是忽略计时重叠、假设可消除全部解析的粗略时间占比上界，不是已测得的吞吐增益。引入缓存还必须处理目录重建、symlink 改向、权限回退、路径别名与持有句柄的释放；重新验证实际身份也会保留部分成本。目前证据不足以承担这项复杂度。

## 工具与验收

子 agent 实现 `tools/download-baseline/compare.py`，主 agent 验收并统一运行实验。工具显式绑定两个源码根和二进制，校验相同 harness、运行前后指纹、逐片内容与恢复 checkpoint；固定交替配对和组合轮换，保留预热、慢样本与失败输出，失败后不生成完整成功汇总。工具测试覆盖轮换抵消奇偶的回归、源码漂移、不同 fixture、校验失败、超时/中断及参数预检。原 `run.py` 和生产源码未修改。

- Python 共 22 tests 通过（既有 13、新增 9）。首次测试中的五个错误由测试 mock 过宽、影响 `platform.platform()` 产生，收窄 mock 后全套通过；没有因此重跑或替换性能样本。
- 容量先行试跑 1 次、256 MiB；工具真实烟雾 8 次、8 MiB，均成功，单独归档，不混入下列正式分析。
- 主组 20 次（4 预热 + 16 正式）、5 GiB；四任务控制 20 次（4 + 16）、5 GiB；诊断 6 次（2 + 4）、1.5 GiB。合计 **46 次：10 预热、36 正式，11.5 GiB**，全部成功并独立校验内容。
- 子 agent 独立重解析全部 46 次 stdout/stderr，核对来源和工具指纹、配对顺序、计数守恒、warmup 排除及所有比率；与归档结果一致。off 无 checkpoint DEBUG，on 的 caller/batch/storage 请求与事件数守恒。
- 本轮无 Rust 生产或 fixture 修改，未重跑完整 Rust suite 或 Clippy；上一提交的 1801 passed / 9 ignored 等验收仅为历史证据。提交前检查 diff 范围和空白错误。

## 数据与复现

归档目录：[benchmarks/v2-single-latency-2026-09-30](benchmarks/v2-single-latency-2026-09-30/)。`main`、`control`、`diagnostic` 各含 metadata/results/pairs/summary 和双方空 production diff；`capacity-probe` 与 `compare-smoke` 单列。`phase-current.json` 与 `phase-legacy.json` 保存逐事件分析汇总、输入日志路径和 SHA-256，`analyze_phase.py` 保存分析算法，`python-tests.log` 保存本轮测试输出。

完整样本 stdout/stderr 留在 `/tmp/rb-v2-latency-{main,control,diagnostic}-20260930`，旧慢样本在 `/tmp/rb-v2-lock-balanced-20260930`；**原始日志及二进制未收录 Git，临时目录不保证长期保留**。归档汇总可复核配对统计；重新计算阶段分位需要仍保留的原始日志或重新实验。

| 来源 | Git HEAD | 二进制 SHA-256 |
|---|---|---|
| before | `9e3d4a3ff781748752dc8d9cd0fcaf854683e7ab` | `4f2419cddb16a9a6d8434d79d29070cfb55e31b67e0b40c65cbad2f35d8ff6c6` |
| after | `3cd6f8f473686ff9455912e1bb2c760661e2c76f` | `77ba39274be734530943d7b040202cb379a31375a0934dc541275db07d0e916e` |

双方 harness SHA-256 为 `4004ef55e7c83a6215bfb60b73a0908b56325dfa40f9511748167f29fb70e89e`。当前运行环境查询为 Python 3.14.7、rustc 1.97.0-nightly（d3cd04068，2026-05-16）；当前 rustc 查询本身不独立证明保留二进制的历史构建工具链。

以下使用本机保留来源，输出必须为尚不存在的新目录；迁移机器时应自行构建并核对源码与 release 二进制，而非只替换 metadata 中的路径。

```sh
python3 -B tools/download-baseline/compare.py \
  --before-binary /tmp/rb-v2-lock-before-binary \
  --before-source-root /tmp/rb-v2-lock-reference-20260930 \
  --after-binary /tmp/rb-v2-lock-after-binary \
  --after-source-root /home/user/rbittorrent \
  --output /tmp/rb-v2-latency-main-new \
  --kinds v2 --storage-layouts isolated,shared --tasks 1 \
  --mib 256 --piece-kib 256 --checkpoint-timing off \
  --warmups 1 --repetitions 4
```

控制组改为 `--tasks 4 --mib 64`；诊断组改为 `--storage-layouts shared --checkpoint-timing on --repetitions 2`，各自使用新的 output。阶段分析：

```sh
python3 -B docs/benchmarks/v2-single-latency-2026-09-30/analyze_phase.py \
  /tmp/rb-v2-latency-diagnostic-20260930 --output /tmp/rb-v2-phase-new.json
python3 -B -m unittest discover -s tools/download-baseline -p 'test_*.py' -v
```

本步完成较长低日志复核和缓存决策，未声称修复偶发慢样本。后续若再次复现，使用现有配对和事件分段先定位同时变慢的阶段，再决定是否增加区分 Tokio 排队与 syscall 的窄诊断。未复现前不引入目录缓存、不改 flush/sync/ACK 顺序；v1/hybrid 全局锁保持。本轮未推送、未部署。
