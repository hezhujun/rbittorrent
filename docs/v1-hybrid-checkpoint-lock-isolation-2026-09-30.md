# v1/hybrid checkpoint 目录资源集合锁（2026-09-30）

后续[2026-10-01单任务复核](v1-single-task-review-2026-10-01.md)已重现回退：64MiB两格式中位约−4%，新最差−24.51%；以下保留当时测量快照，不能据此宣称单任务无回退。

本地验收通过，保留本项实现：主组独立目录四任务的 v1/hybrid 吞吐中位数分别提高 **29.60% / 26.52%**，共八对均更快；共享目录四任务约 **+1.79% / +1.53%**。单任务不构成一致收益，最差一对 hybrid shared 为 **−14.85%**，不能称无回退。完整 Rust **1812 passed / 9 ignored**、严格 Clippy、23 项 Python 测试、44 次烟雾和104次固定计划测量通过。未推送、未部署。

本步承接 checkpoint 成本定位及纯 v2 资源锁验收，在 `codex/extract-transfer-rate` 的源码目录继续实施；基点 `76d07185c4cab568ee5e578a0d50290572aafa83`。子 agent 分别负责资源审计、实现、真实存储和 Stop 生命周期回归，主 agent 独立审查并统一编译、测试、压测。

## 资源边界

completed 保存同时读改写 manifest、当前任务 sidecar，并读写它们各自父目录下的 `.checkpoint-meta`。不同 manifest 可能共享 sidecar、元数据 blob 或旧临时文件；只有文件名或 manifest 路径的锁不能完整覆盖。encode_manifest 遍历已有任务的元数据，但所有这些 blob 均位于 manifest 自己的 metadata 目录。

Unix 热路径为批次的 manifest 与全部 sidecar 收集其实际父目录，以及每个父目录下现存 `.checkpoint-meta` 的 dev/ino。先完整解析、以打开的目录句柄保活，再按 `(dev, ino)` 排序去重、依次加锁，避免交叉集合反向获取的死锁。目录级锁有意保守：同目录不同 manifest 也串行，覆盖文件名大小写/Unicode别名、legacy 临时名碰撞和共享 blob。另一 manifest 若恰位于前者 metadata 目录内，也会命中同一个目录身份。叶子文件原子替换不改变父目录身份。

目录句柄和锁只保留到本次操作结束，注册表仅保存 Weak 并在解析时清除过期项。不缓存路径身份，不保护外部进程在操作中替换目录的行为。任一父目录或 metadata 目录缺失、不可读、非真实 metadata 目录或身份无法确认，以及非 Unix，均回退全局 gate；解析阶段不 mkdir/chmod，不提前改变原保存的创建、失败顺序。未建立 metadata 目录的 legacy 路径通常仍为全局；split 首次写仍可由全局路径创建目录，后续热写才使用资源集合。

原 exact、save_data、load_data、remove_file，以及 add_file 原有预检查临界区，改由同一 gate 的独占写锁覆盖。completed 在 gate 读锁下获取资源集合；回退前释放全部解析结果和读锁，再排队写锁，禁止原地升级。公开 read_file_state/decode_file 保持既有读边界，没有新增完整读取事务保证。

## 批次与持久化语义

每个 RuntimeDataManager 的 writer 和 64 槽容量限制保持。leader 取得 gate 读准入后冻结并取出当时队列的 Weak 候选，短暂升级只复制路径信息，跨异步解析/等待时不持有其他调用者的强引用。完整锁集合到手后才升级仍存活的候选，按原规则验证/分组；资源规划后新到的请求留到下一批。取消 leader 后，活 follower 仍可用自己持有的请求补回重试。回退的读/写锁间隙也不保留已取消 follower。

completed 仍对完成位求并集、累计计数取最大，并校验 identity/selection；exact 仍可清除磁盘重验失败的完成位。manifest 和 sidecar 按原顺序保存，两者都成功才向对应调用者 ACK；manifest 已写而 sidecar 失败仍返回失败。flush → sync_data → rename、blob 同步、owner-only 权限和格式均不变。

Remove 仍依赖既有服务任务管理锁、Stop checkpoint 及 worker 排空。CheckpointStore.remove_file 只更新 manifest；服务的 sidecar 删除由存储 owner 在排空后执行。资源锁不阻止任意旧 manager 在低层 API 中再次主动保存，也不新增删除墓碑。纯 v2 锁与数据路径未修改。

## 测量设计

旧版保留已验收的 release fixture，SHA-256 为 `77ba39274be734530943d7b040202cb379a31375a0934dc541275db07d0e916e`；其生产代码与 fixture 自 `3cd6f8f` 至当前基点 `76d0718` 无差异，单独保存只读来源快照。新版使用当前基点加归档 production diff；显式源码路径和指纹不独自证明任意二进制来源，本次另核对历史二进制和源码差异。

实验计划在结果出来前固定。主组 v1/hybrid × isolated/shared × 1/4 任务，每任务64 MiB、256 KiB piece、INFO（关闭细分DEBUG），每组合一对预热、四对正式，版本顺序交替且组合轮换。共80次、12.5GiB。另行诊断 v1/hybrid × 两布局 × 四任务，每任务32 MiB、计时开启，每组合一对预热、两对正式，共24次、3GiB。不按慢样本方向追加或删除轮次，失败保留并单列，不与重跑混合。

各组合分别比较吞吐中位数之比与逐对比率的中位数；两者不能互换。重点观察独立目录的并行收益，同时报告单任务解析成本和共享manifest控制。on 与 off 不拼成日志开销或优化效果。CPU/RSS 包含同进程 seed/fixture；累计时间跨任务重叠，不能当墙钟占比。结果仅对应本地 loopback，不是公网、长期稳定性或跨平台性能结论。

## 主组结果：关闭细分计时

Apple M1、8逻辑核、8GiB内存，macOS 26.5.2 arm64，rustc 1.97.0-nightly (d3cd04068 2026-05-16)、Python3.14.7、release。无 Tokio worker 数覆盖；每次新建 payload，不清空 OS 缓存。测量时不并行运行 Cargo 或其他压测。吞吐为独立校验的总 MiB / download wall time。分母从runner启动前到全部runner返回，包含完成观察和shutdown收尾；准备与独立校验不在分母，随后seed服务退出也不在分母。

下表各四个正式样本/版本；“中位变化”为新版/旧版吞吐中位数之比减一，“配对变化”为各相邻版本之比减一。范围保留全部正式样本，预热不参与统计。

| 格式 | 布局 | 任务 | 旧 MiB/s 中位 [范围] | 新 MiB/s 中位 [范围] | 中位变化 | 配对中位 [范围] | 改善对数 |
|---|---|---:|---:|---:|---:|---:|---:|
| v1 | isolated | 1 | 12.31 [10.86, 13.51] | 13.26 [12.92, 13.76] | +7.72% | +8.07% [+1.88%, +18.89%] | 4/4 |
| v1 | isolated | 4 | 15.89 [15.51, 16.20] | 20.59 [20.46, 21.01] | +29.60% | +30.39% [+27.04%, +33.09%] | 4/4 |
| v1 | shared | 1 | 13.62 [13.29, 13.68] | 13.42 [12.78, 13.66] | -1.51% | -1.83% [-3.85%, +0.46%] | 1/4 |
| v1 | shared | 4 | 13.98 [13.71, 14.60] | 14.23 [13.89, 14.79] | +1.79% | +1.90% [-3.61%, +6.28%] | 2/4 |
| hybrid | isolated | 1 | 12.85 [11.00, 13.45] | 12.89 [12.58, 13.40] | +0.30% | +0.33% [-6.49%, +21.77%] | 2/4 |
| hybrid | isolated | 4 | 15.95 [15.50, 16.03] | 20.18 [19.74, 20.40] | +26.52% | +27.29% [+23.92%, +29.17%] | 4/4 |
| hybrid | shared | 1 | 13.15 [12.98, 13.45] | 12.90 [11.45, 13.43] | -1.87% | -1.32% [-14.85%, +2.30%] | 1/4 |
| hybrid | shared | 4 | 14.05 [13.69, 14.34] | 14.27 [13.86, 14.60] | +1.53% | +2.22% [-2.08%, +3.77%] | 3/4 |

独立四任务的收益在本机四对中重复出现，符合减少无关任务串行的目标；shared 四任务仍受共享 manifest 约束。shared 单任务两格式中位略降，且各有3/4配对变慢；hybrid shared 最差配对为 iteration3 的 `071-before` 与先执行的 `070-after`；hybrid isolated 单任务也出现 −6.49%。固定计划没有剔除、选择性补跑或重试这些慢样本。四对不足以证明显著性、尾延迟上界或长期无回退，慢样本原因仍未确定。

### CPU 与内存

下表是整个 fixture 进程（含 seed、准备、校验和清理）的中位数；平均核数上升同时受运行时间缩短影响，不等于 CPU 总量同比上升。资源隔离允许更多 I/O 重叠，并不保证 CPU/RSS 降低。

| 格式 | 布局 | 任务 | CPU平均核数 旧→新 | 峰值RSS MiB 旧→新 |
|---|---|---:|---:|---:|
| v1 | isolated | 1 | 0.402 → 0.431 | 148.37 → 148.43 |
| v1 | isolated | 4 | 0.544 → 0.778 | 154.33 → 157.19 |
| v1 | shared | 1 | 0.435 → 0.452 | 148.30 → 148.48 |
| v1 | shared | 4 | 0.571 → 0.605 | 154.39 → 154.09 |
| hybrid | isolated | 1 | 0.430 → 0.460 | 148.51 → 148.56 |
| hybrid | isolated | 4 | 0.586 → 0.816 | 154.20 → 157.34 |
| hybrid | shared | 1 | 0.440 → 0.443 | 148.51 → 148.61 |
| hybrid | shared | 4 | 0.603 → 0.633 | 154.43 → 153.30 |

## 独立诊断组：开启细分计时

每组合两对正式样本，每次4任务×32MiB、共512个 completed storage group，每组两次 state write（manifest、sidecar）；所有日志旧版 `global`、新版 `resource`，schema2、后端 `v1`，协议格式 v1/hybrid 分开统计。初始化/最终 exact 保存不属于这些 completed 事件。

下表对每次运行用该阶段累计时长除以512，再取两次正式结果中位数，单位 **ms/组**；本组 batch/group/caller 数相同。锁等待包含 gate 准入及资源等待，不含目录解析。atomic列是两次 state 原子写之和，sync_data是其中子集；metadata blob不计入state_writes。阶段异步等待可能含Tokio调度，不是纯syscall时间；各任务累计会重叠，不能叠加成墙钟比例。

| 格式 | 布局 | 版本/锁 | 锁等待 | 目录解析 | 读解码 | 编码准备 | 原子写 | 其中sync_data |
|---|---|---|---:|---:|---:|---:|---:|---:|
| v1 | isolated | before/global | 35.6507 | 0.0000 | 0.5478 | 0.7474 | 13.4487 | 8.4886 |
| v1 | isolated | after/resource | 0.0002 | 0.5876 | 0.4302 | 0.7651 | 30.0055 | 14.3004 |
| v1 | shared | before/global | 45.2272 | 0.0000 | 0.9848 | 1.5199 | 14.5352 | 11.1300 |
| v1 | shared | after/resource | 42.7263 | 0.4994 | 0.9094 | 1.4655 | 13.9273 | 10.8366 |
| hybrid | isolated | before/global | 34.8708 | 0.0000 | 0.5133 | 0.7164 | 13.3647 | 9.4303 |
| hybrid | isolated | after/resource | 0.0002 | 0.6023 | 0.4388 | 0.7806 | 29.9698 | 14.8644 |
| hybrid | shared | before/global | 40.6174 | 0.0000 | 0.9647 | 1.5382 | 13.7176 | 9.3733 |
| hybrid | shared | after/resource | 39.6128 | 0.5510 | 0.9158 | 1.4767 | 13.6689 | 9.3485 |

独立目录等待由约35ms/组降至约0.0002ms/组，共享目录仍约40–43ms/组，符合资源互斥边界。解析增加约0.50–0.60ms/组；独立目录原子写反而从约13.4ms升至约30ms/组，其中sync_data也升高。这说明减少串行等待后 I/O/调度重叠成本变得明显，不能宣称持久化本身更快；本组不足以区分存储争用与Tokio排队。不会为这一步放松同步与ACK，也没有引入身份缓存。

## 正确性验收

- 改动前 checkpoint 相关38项通过；改动后8线程并行file_manager模块114项通过。
- 完整 `cargo test --locked --offline -- --test-threads=1`：1812 passed、0 failed、9 ignored。预先标记 ignored 的9项没有执行。
- 初次严格 Clippy 指出两处新增测试风格问题（可用from_ref及日志MutexGuard跨await的词法作用域）。修正仅涉及测试，最终 `cargo clippy --locked --offline --all-targets -- -D warnings` 通过，随后10项v1_resource测试通过；未把这次定向复跑当作第二次全量。
- Python `unittest` 23项通过；v1/hybrid schema2接受resource后，仍拒绝mixed/unknown scope、错误后端和计数不守恒。
- `cargo fmt --all --check` 仍仅为改动前已存在的 `src/discovery/store.rs` 两处差异，本次未混入格式清理；修改源码与说明文档的空白检查通过；原样归档的 `.diff` 上下文空行和 `.log` 末尾空行保留，不改写证据来消除归档文件的diff空白提示。
- release fixture构建成功。on烟雾覆盖v1/hybrid/v2×两布局×1/4任务，共12次30MiB；off前后比较v1/hybrid×两布局×1/4任务×两对，共32次80MiB。44次烟雾全部独立内容/检查点校验通过，不参与性能统计。
- 固定计划主组80次、诊断24次全部success，共24次预热、80次正式、15.5GiB独立内容校验。子agent在运行结束后重读全部104份stdout/stderr，重验日志守恒、完整计划、指纹、版本配对及聚合，与运行器一致，无补跑。

新增回归覆盖路径别名/叶子替换、逆序多目录排序、共享sidecar/metadata与嵌套metadata、独立资源可前进、冷写回退后热写、0300 legacy兼容、Weak取消/队列容量恢复、同manifest任务保留与完成位并集、exact清位，以及调用者取消Stop后Remove必须等到manifest/sidecar完成。测试中人工持有资源的并发证明共用一个真实gate准入token，避免与并行测试排队的公平全局writer形成测试自锁；生产路径仍按真实请求独立准入。

## 证据与复现

[固定计划](benchmarks/v1-hybrid-checkpoint-lock-2026-09-30/experiment-plan.json)、[主组结果](benchmarks/v1-hybrid-checkpoint-lock-2026-09-30/main/summary.json)、[诊断结果](benchmarks/v1-hybrid-checkpoint-lock-2026-09-30/diagnostic/summary.json)、[独立审计](benchmarks/v1-hybrid-checkpoint-lock-2026-09-30/independent-audit.json)及[检查日志](benchmarks/v1-hybrid-checkpoint-lock-2026-09-30/checks/full-test.log)随代码保存。各目录还有metadata、逐次results、pairs及生产diff；[命令脚本](benchmarks/v1-hybrid-checkpoint-lock-2026-09-30/run-measurements.sh)保留本次绝对路径。所有主/诊断样本的payload校验成功后由fixture清理；原始stdout/stderr仍在 `/tmp/rb-v1-lock-main-20260930` 和 `/tmp/rb-v1-lock-diagnostic-20260930` 的各编号样本子目录下，未放入Git，属于临时证据；重新运行需新建输出目录，不能覆盖原结果。

新版二进制SHA-256：`af5a401b2bd5d8359a31be88c18de61d289b48cec39e568e9eeddcea715dd5e7`；生产diff：`94bffe2674bd390b18fec87b02723dba095e23abdba477fcc99296e0a5e49a6f`；两版本fixture：`4004ef55e7c83a6215bfb60b73a0908b56325dfa40f9511748167f29fb70e89e`。元数据中after明确为基点加dirty生产diff，未把未提交改动标成基点原源码；最终只增加验收文档，不再改已测实现。[独立脚本](benchmarks/v1-hybrid-checkpoint-lock-2026-09-30/independent-audit.py)针对本次提交前状态及临时路径核验，提交后不能直接复用其live HEAD比较。

复现时分别从基点和本次实现构建release `download_baseline`，给每个二进制指定其真实 `--*-source-root`；使用工具README中的明确来源规则。主组参数为 `--kinds v1,hybrid --storage-layouts isolated,shared --tasks 1,4 --mib 64 --piece-kib 256 --checkpoint-timing off --warmups 1 --repetitions 4`；诊断改为 `--tasks 4 --mib 32 --checkpoint-timing on --warmups 1 --repetitions 2`。不要并行执行两组。

本次仅macOS Unix本地TCP fixture验收，未测Linux性能、非Unix回退或公网下载效果。后续若继续优化，应先定位并发时原子写/调度成本和单任务慢样本，再决定是否值得改数据路径；已有证据不支持放松同步、改变磁盘格式或直接缓存目录身份。
