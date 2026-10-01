# 本地下载数据通路性能基线

使用 release 构建、真实 loopback TCP seed 与生产 torrent runner，测量 v1、hybrid、纯 v2 的单任务/多任务下载。生产协议、调度、写盘和 checkpoint 策略不因测量改变。仅测试本地合成 private torrent，不访问公网 peer 或 Tracker。

## 运行

在仓库根目录执行：

```sh
cargo build --release --locked --offline --example download_baseline
python3 tools/download-baseline/test_run.py
python3 tools/download-baseline/run.py \
  --binary target/release/examples/download_baseline \
  --output /tmp/rb-download-smoke \
  --mib 1 --tasks 1,4 --piece-kib 256 --storage-layouts isolated,shared \
  --checkpoint-timing on --warmups 0 --repetitions 1
python3 tools/download-baseline/run.py \
  --binary target/release/examples/download_baseline \
  --output /tmp/rb-download-baseline \
  --mib 32 --tasks 1,4 --piece-kib 256 --storage-layouts isolated,shared \
  --checkpoint-timing on --warmups 1 --repetitions 3
```

输出目录必须不存在，避免覆盖前次结果。指定 `--kinds v1,hybrid,v2` 可筛选版本；每次子进程最多运行 120 秒，可用 `--timeout` 调整。取消运行会回收本工具创建的 fixture 进程组。强制终止可能留下临时目录，正常执行则由 fixture 回收 payload；保留结果目录便于排查。

上面的本轮正式矩阵为 12 个组合（三格式 × 两布局 × 两任务数，256 KiB/片），各预热一次、测量三次，运行顺序按轮次轮换。`--storage-layouts` 默认 `isolated`，原有 `--piece-kib 256,1024` 参数仍支持。只生成当前组合的 payload，不将所有下载保留在磁盘。请保证 scratch 与输出目录有充足空间，并保持机器其它负载可比。

## 平衡的新旧版本配对

`compare.py` 直接复用同目录 `run.py` 的进程执行、资源计量、fixture/日志校验及单版汇总，不复制临时驱动，也不修改旧源码目录中的 runner。先分别保留两个 release binary 及各自实际构建时的源码 checkout，再运行：

```sh
python3 tools/download-baseline/test_compare.py
python3 tools/download-baseline/compare.py \
  --before-binary /tmp/download-before \
  --before-source-root /path/to/before-checkout \
  --after-binary /tmp/download-after \
  --after-source-root /path/to/after-checkout \
  --output /tmp/rb-download-comparison \
  --kinds v2 --tasks 1 --mib 256 --piece-kib 256 \
  --storage-layouts isolated,shared --checkpoint-timing off \
  --warmups 1 --repetitions 4 --timeout 300
```

这也是默认矩阵：两个布局、每任务256 MiB、单任务、256 KiB/片、关闭细分计时；每 case 每版预热一次，正式配对四次，共20次 fixture。四任务对照可另开输出目录使用 `--tasks 4 --mib 64`，避免同时把大单任务数据量扩成四倍。`--timeout` 是每次 fixture 的上限，不是整场实验时限。所有 binary 都须支持当前 fixture 参数和校验 JSON；遇到旧的不兼容结果会明确失败。启动前要求双方 harness 源码哈希相同，并预检任务数只能1/4、每任务不超过4096 MiB、片长为16至16384 KiB的2次幂。

formal 次数必须为正偶数。每个 case 的版本顺序严格按轮次交替：before→after、after→before、before→after、after→before。case 位置另行旋转，不参与版本顺序的奇偶计算；因此每个 case 都有同样多的 before-first 和 after-first 配对。一次 pair 的两次测量紧邻执行，只配对相同 case/iteration 的样本，warmup 完整保存但排除于统计。执行器会保留慢样本，不重试失败来替换它们。

来源记录必须准确：`--before-source-root` 和 `--after-source-root` 必须分别指向各 binary 的构建来源，不能把当前工作区用于描述旧 binary。工具会在首次测量前分别记录 Git HEAD、完整 production diff、binary/harness/source-runner SHA-256；`executed_runner_sha256` 与 `compare_sha256` 单列本次实际使用的测量工具。每个 sample 执行前后重新检查相应来源及工具是否变化，变化则拒收样本。**显式源码路径是调用者对构建来源的声明；这些哈希不能独自证明任意二进制确实由指定源码构建。** 应保留构建时的指纹并独立核对，勿在测量中替换 binary 或修改对应源码。指纹检查发生在 fixture 测量区间之外。

配对输出独立于单版 `run.py` 的目录格式：

- `metadata.json`：compare schema 1、双方 provenance、实际执行工具哈希、环境、timeout、完整计划顺序及构建来源限制。
- `before.production.diff`、`after.production.diff`：各自源码根的完整生产差异，包含未跟踪 `src` 文件。
- `results.jsonl`：全部成功/失败样本；包含 `variant`、`iteration`、`pair_index`、`order`、`warmup`、`status` 与原始目录。成功样本使用既有完整校验，失败样本只有上下文及错误，不能作为零值测量。
- `pairs.jsonl`：每个完整成功 pair 的两次吞吐、原始目录、吞吐 `after/before` 与变化百分比、下载时长 `after/before`。吞吐比大于1表示改善，时长比小于1表示改善。
- `summary.json`：仅全场成功时生成。每 case 记录正式 pair 数、顺序列表、两种先后次数、改善/回退次数、配对吞吐比的中位/最小/最大值，以及双方吞吐中位数和其中位数之比；两种比值口径不能混称。另附排除 warmup 的单版完整指标汇总。
- 每 sample 目录直接保存 `command.json`、`stdout.jsonl`、`stderr.log`。失败、中断或 timeout 会保留已有样本和原始输出、写 `failure.json` 并非零退出；不会生成伪完整成功汇总，也不会自动继续下一对。沿用 `run.py` 对当前 fixture 进程组的回收逻辑。

关闭 checkpoint timing 时，锁/原子写细分指标保持 `null`，只能观察整体耗时与会话累计等待；不能据此声称已定位某次慢样本的 `sync_data` 原因。少量 pair 的中位、最值不是统计显著性证明，也不能用整次下载吞吐估算片级 P95。保留全部轮次、检查顺序效应，并沿用上述缓存、CPU/RSS与本地 loopback 限制。

## 存储布局与计时对照

例程参数 `--storage-layout isolated|shared` 默认 `isolated`；Python 的 `--storage-layouts` 可选择一个布局或两个布局构成矩阵。每任务始终独立创建生产 RuntimeDataManager/TrackerManager，不人为共享队列或修改 checkpoint 合批策略。

- `isolated`：每个 torrent 独立下载根、manifest/resume，保留原基线的文件布局与 metainfo。
- `shared`：v1/hybrid 共用下载根及 `.rbittorrent/files.json`，payload 位于不同 torrent 名称子目录；恢复时核对 manifest 的任务 ID 集合与全部预期任务严格一致。
- `shared` 的纯 v2 共用下载根，payload 使用各自的 `baseline-N.bin`，仍然每任务独立 `<id>.v2.json` resume 文件。它不具有 v1/hybrid 的共享 manifest。

两种布局都逐任务校验 payload 字节、checkpoint 完成位，并对恢复得到的实际文件路径去重，防止同样的数据掩盖路径碰撞。

`--checkpoint-timing on|off` 在例程和 Python runner 均默认为 `on`。`on` 固定 `RUST_LOG=info,rbittorrent::checkpoint_timing=debug`；`off` 固定 `info`，仍保留会话指标和完整结果校验，细分 checkpoint 字段为 JSON `null`，不会伪装成零成本。评估日志开销时，在同一个 release binary 上使用相同 case 分别运行 on/off；这不构成下载优化后的提速结论。例如：

```sh
python3 tools/download-baseline/run.py \
  --binary target/release/examples/download_baseline \
  --output /tmp/rb-checkpoint-off-control \
  --kinds v1 --tasks 4 --mib 32 --piece-kib 256 --storage-layouts shared \
  --checkpoint-timing off --warmups 1 --repetitions 3
```

## 结果文件

- `metadata.json`：runner metadata schema 版本 3、机器/解释器、工具链、源码基点、binary/harness/runner SHA-256、布局、计时开关、精确日志级别、线程覆盖与命令参数。
- `production.diff`：相对源码基点的全部 `src`、`Cargo.toml`、`Cargo.lock` 跟踪差异，以及 `src` 下未跟踪文件的新增 diff；对应哈希也写入 metadata，避免漏掉未提交的新计时模块。
- `results.jsonl`：每次完整原始测量，包括预热标志。
- `summary.json`：排除预热后的每组合中位数、最小值和最大值。三次测量不报告看似精确的 p95。
- 每组合子目录的 `stdout.jsonl` 与 `stderr.log`：fixture 原始结果与生产日志。任一验证失败退出非零并写 `failure.txt`，不生成完整成功汇总。

JSON 例程结果也使用 `schema_version=2`，必须包含布局、计时模式和每任务 persistent ID；旧 binary 缺少这些字段时明确拒绝，不会默认解释为 isolated。例程 JSON schema 仍为 2；runner metadata schema 为 3。汇总按格式、布局、计时模式、实际计时事件 schema、锁作用域、任务数和片长分组，不把不同锁模型混成一个中位数。

## 测量口径

`verified_mib_per_second` 使用独立验证通过的 payload bytes 除以生产下载和 runner 收尾耗时。生成 torrent、准备、最终独立读取校验不进入这一时间；等待 checkpoint 完成及 runner 退出纳入其中。完成观察每 5 ms 读取 checkpoint，存在轮询误差与额外文件读取开销；`persisted_complete_observed_seconds` 是观测上界。三版本都在结束后重新读完成位并逐字节比较 payload；v2 还调用生产 prepare 恢复重验，v1/hybrid 不将其描述为完整冷启动恢复。`shutdown_ms` 单列完成后取消至全部 runner 返回的耗时，不含随后 seed/Tracker finish；这是已完成下载的收尾，不代表任意下载中途 Stop 延迟。

CPU 的 user/system 时间和峰值 RSS 由 `os.wait4` 获取，Darwin 的 RSS 单位为 bytes，Linux 为 KiB。**它们覆盖整个 fixture 进程，包括 seed、fixture 数据生成、校验与清理**，不能解读为下载器独占资源。`cpu_average_cores` 是 CPU 秒 / 整个 fixture 墙钟秒，多核时可超过 1；外层进程退出检测间隔为 20 ms。

现有 `peer session summary` 提供诊断累计量：

- `accepted_bytes`：请求内新接收 block 的字节，并非所有 TCP 字节。
- `committed_bytes`：共享状态发布成功的片字节，早于 checkpoint ACK。必须与本次独立校验的总有效 bytes 一致。
- `payload_wait_us`：piece commit lane 等待，不是全部共享锁等待。
- `payload_io_us`：成功 payload persist 的等待，含 hash/write/sync，不是纯磁盘服务时间。
- `checkpoint_wait_us`：成功 checkpoint 调用的累计等待，含排队。

时间跨会话相加时会重叠，不能除以墙钟当成“磁盘忙碌百分比”；逐片 DEBUG 日志与会话摘要重复，不作二次相加。运行器按明确的 on/off 模式固定日志过滤器，不继承外部 DEBUG/TRACE 等级。缺少摘要、缺失失败标志、失败会话、无效 timing 或未完成下载均拒绝计入干净样本。

每次使用新目录不等于冷缓存：本工具不清空 OS page cache，不控制 APFS/SSD 缓存、温度与系统负载。TCP 本地环回、一个 seed/任务和 private torrent 只用于可重复定位数据通路，不能推导公网 peer 发现、uTP、上传、多 peer 竞争或真实 swarm 速度。本报告不构成优化前后的提速结论；后续修改应使用同一矩阵比较。

fixture 的 v1/hybrid 准备流程沿用 loopback LSD/uTP socket，但 private torrent 不注册 LSD route，实际 connector 为 TCP-only；三版本都没有 DHT runtime。Tracker source IP 明确指定 loopback，使本地 Tracker 请求不受宿主代理环境重定向。整个 fixture 结束前等待 runner、seed 与 Tracker 收尾。

## Checkpoint 细分事件

启用细分时只解析 `rbittorrent::checkpoint_timing` target、schema 1 或 2 的以下 DEBUG 事件，未知事件/版本、缺字段、非法数值、`completed=false` 或 `success=false` 都拒绝作为干净样本。caller 和 storage 必须覆盖所有本次任务；每个事件都有 backend、task ID、完成与成功标志。

| 事件 | 记录粒度 | 汇总字段 |
| --- | --- | --- |
| `checkpoint caller timing` | 每次 completed-write API 调用 | `elapsed_us`、`slot_wait_us`、`writer_wait_us`；v2 后两个值为 0 |
| `checkpoint batch timing` | 每个实际 leader/写锁持有周期 | `write_lock_wait_us`、`lock_resolve_us`（schema 2）、`lock_scope`（schema 2）、`grouping_us`、`requests`、`groups`、`elapsed_us` |
| `checkpoint storage timing` | 每个真实存储组 | `read_decode_us`、`merge_us`、`encode_prepare_us`、`prepare_us`、`atomic_write_us`、原子写子阶段、`requests`、状态写次数及 `elapsed_us` |

schema 1 的 batch 输入字段 `global_lock_wait_us` 在 runner 中归一化为 `checkpoint_batch_write_lock_wait_us`，并明确标记 `checkpoint_event_schema=1`、`checkpoint_lock_scope="global"`。旧日志没有路径锁解析计时，`checkpoint_batch_lock_resolve_us` 输出 `null`，不是零。

schema 2 使用 `write_lock_wait_us`，并从 batch 的 `lock_scope` 记录真实作用域：`global` 表示进程级协调，`resource` 表示按实际资源身份协调。v1/hybrid completed-write 在 Unix 上使用 manifest、各 sidecar 父目录及其 `.checkpoint-meta` 目录的身份集合，任一父目录或其 `.checkpoint-meta` 缺失、不可读时回退 global；未建立 metadata 目录的 legacy 保存仍为 global，split 首次保存也通过 global 建立目录，后续满足完整身份集合的 completed-write 可使用 resource。exact/load/save/remove 仍通过全局 gate 协调。v2 的 resource 为父目录身份与规范文件名，非 Unix、兼容 ID 或不可读父目录可能回退 global。`lock_resolve_us` 是 mkdir/open/metadata 等锁定位准备，独立于等待锁的时间，不能合并后仍称作 global wait。每个结果保留实际 schema/scope；同一 fixture 中混用事件版本或出现未知作用域仍会拒绝；schema 2 可以在不同 batch 中合法出现 global/resource，此时 `checkpoint_lock_scope="mixed"`，单一作用域仍输出原值。off 模式二者与细分数值一同为 `null`。

每个结果另有扁平数值字段 `checkpoint_batch_global_{events,requests,groups,write_lock_wait_us,lock_resolve_us}` 和对应的 `checkpoint_batch_resource_*`，分别累计两种作用域的真实 batch，不按 requests/groups 再乘计时。两组计数、等待和已测解析总量分别对应整体 batch 总量；未出现的 scope 计数和 schema 2 耗时为 0，off 的所有细分字段为 `null`。schema 1 未测解析，两种 scope 的 `lock_resolve_us` 都保持 `null`；历史结果缺少新增 breakdown 字段时汇总为未知，不重建或填零。单版汇总仍按实际 scope 标签分组，`mixed` 与纯 global/resource 不混成同一个中位数。

v1/hybrid 的候选 `try_write` 快路径取得的也是 global gate；因此 global 可以表示无竞争快路径，也可以表示目录身份解析失败后的保守回退。**仅凭 scope 无法区分两者，`lock_resolve_us=0` 也不能作为确定原因**（微秒取整等情况同样可得到 0）。schema 2 接受混合 scope 仅扩展测量兼容性，不证明快路径已实现或带来收益；纯 v2 的锁策略不因此改变。

结果字段统一加 `checkpoint_caller_`、`checkpoint_batch_`、`checkpoint_storage_` 前缀，另记各类 `events` 次数。计时覆盖整个 fixture 中进入这些 completed-write API 的调用，包括经过该路径的 setup/shutdown；exact restore、save_data、remove 等未插桩 API 不在分母内，不能把它们解释为只有下载期间的计数或全部磁盘操作。

`encode_prepare_us` 包含 codec 内 metadata blob 检查/I/O/目录 sync，并非纯序列化 CPU。`atomic_write_us` 是整体写入区间；`atomic_prepare_us`、`atomic_write_flush_us`、`atomic_sync_us`、`atomic_rename_us` 是其细分，不能与整体重复相加。`state_write_attempts`/`state_writes` 仅计主要状态文件，v1/hybrid 正常每组 manifest+sidecar 为 2 次，v2 resume 为 1 次，不计 codec 内 metadata blob 写入。

为发现只漏部分日志而任务覆盖仍齐全的情况，干净样本还必须满足：caller 次数 = batch requests 总数 = storage requests 总数；storage 事件数 = batch groups 总数；state write attempts = state writes = storage 事件数 × 每组文件数（v1/hybrid 为 2，v2 为 1）。这些守恒不假设一次调用恰好对应一片，额外成功的 setup/stop 保存仍纳入计数。

caller elapsed 与会话 `checkpoint_wait_us` 描述重叠等待，batch/storage 及其阶段也相互包含；它们应分层比较，不相加成“总耗时”，也不能算墙钟占比。

## 可选 Tokio blocking 分段诊断

`checkpoint-blocking-diagnostics` 是默认关闭的 Cargo feature，仅观察原有 checkpoint `sync_data`、`rename` future。采集需要 Tokio 1.52.3 的内部 tracing spans 和 `--cfg tokio_unstable`；不替换文件操作、不调整 sync/锁/可靠 ACK。普通构建遇到 `--checkpoint-trace` 会拒绝；诊断构建未给此参数时不创建采集器。缺内部 spans、空数据、失败/取消、记录溢出或不匹配的子任务都不能作为完整成功诊断。

```sh
CARGO_INCREMENTAL=0 cargo build --release --locked --offline --example download_baseline
cp target/release/examples/download_baseline /tmp/rb-blocking-normal-binary
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/tmp/rb-checkpoint-blocking-target \
  RUSTFLAGS='--cfg tokio_unstable' cargo build --release --locked --offline \
  --features checkpoint-blocking-diagnostics --example download_baseline
cp /tmp/rb-checkpoint-blocking-target/release/examples/download_baseline /tmp/rb-blocking-diagnostic-binary
python3 -B -m unittest discover -s tools/download-baseline -p 'test_*.py'
python3 tools/download-baseline/blocking.py \
  --normal-binary /tmp/rb-blocking-normal-binary \
  --diagnostic-binary /tmp/rb-blocking-diagnostic-binary \
  --source-root "$PWD" --output /tmp/rb-blocking-comparison \
  --kinds v1,hybrid --mib 64 --piece-kib 256 \
  --checkpoint-timing off --warmups 1 --repetitions 6 --timeout 300
```

这是同源码的三模式采集开销对照，不是优化前后对照：normal 为普通 release，diagnostic_off/on 复用同一个带 feature/cfg 的 release。每 case 六种模式排列各一次，各模式在每个位置出现两次，两两先后各三次。默认共42次（6预热、36正式），只测单任务 shared v1/hybrid；不选择性重跑慢样本。例程可单独使用 `--kind v2` / `--tasks 4` 做兼容验证。

开启时 `--checkpoint-trace PATH` 在运行后独占创建 JSON；最多保留100,000条 phase+child记录，无逐事件文件输出。导出与独立内容校验不进入 `download_seconds`，但计入整进程 CPU/RSS/耗时。采集器的过滤器启用 Tokio blocking spans；只有 checkpoint phase 的直接子任务保留数据，无关任务仍承担部分回调成本。回调在取得采集器互斥锁后读时钟，因此区间包含观察开销。

每次原子写用 write_id 对齐 sync/rename，保留 backend、task_id 和 manifest/sidecar/resume 文件角色。每个 phase 保存原始单调时间点，`blocking_trace.py` 独立重算四段：

| 字段 | 观测区间 |
|---|---|
| `pre_spawn_ns` | phase 创建至 blocking span 创建，含前置提交准备 |
| `spawn_to_poll_ns` | blocking span 创建至第一次进入，含提交、排队和线程调度 |
| `closure_poll_ns` | 第一次 enter→exit，含 blocking poll/闭包及观测成本 |
| `closure_end_to_await_ns` | 第一次 exit 至显式 await 完成，含销毁、通知、恢复 |

Tokio/tracing 当前实现中，完成的 blocking future 有执行与 `Instrumented` 销毁两对 enter/exit；只取第一对。取消后仅销毁的一对不能解释为执行。解析器要求一条匹配函数名的子任务、两对回调、成功/关闭状态、完整任务/文件角色/片数、正确时间序和四段守恒；未知版本应重新核验，不能静默套用。纳秒是输出单位，不代表时钟精度。`rename` phase 从 `drop(file)` 之后开始，与旧 `atomic_rename_us` 起点不同。

输出保留全部计划、源码/工具/二进制 SHA、stdout/stderr、原始 blocking.json、严格校验后的分组分位数与16/32事件窗口；预热保留但不进入正式比较。来源绑定仍需同时保留实际构建命令和日志，工具不能由哈希证明任意二进制的编译来源。>=10ms 的单次 phase 仅是预定描述性慢标签，不是验收阈值。四段不能解释为纯队列、纯系统调用或磁盘设备耗时，也不能把跨任务累计值当墙钟占比。
