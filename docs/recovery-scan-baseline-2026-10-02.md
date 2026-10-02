# 恢复扫描分阶段计时与基准

本轮以 `e53bcd4` 为生产基线，在原目录 `codex/extract-transfer-rate` 分支增加测量与验收工具。恢复算法、并发度、完整内容重验、取消边界和 checkpoint 可靠 ACK 顺序保持。尚未部署或推送；测量环境是本机 macOS，不代表 Debian/Oracle 的磁盘或生产冷启动。

## 诊断入口与计时边界

设置 `RUST_LOG=info,rbittorrent::recovery_timing=debug` 可使每次 v1/hybrid `add_file` 或纯 v2 `resume_v2` 输出一条聚合事件。schema=1，含任务 ID、后端、操作与 ok/error/cancelled/dropped 结果，不记录 payload 路径、来源 URL 或原始错误。默认关闭时不读时钟、不分配活动计时对象、不复制任务 ID、不输出事件，但仍经过计数与分支，不能称零开销。普通分片读取使用关闭的计时对象，不产生恢复事件。

`path/open/seek/allocate/read/hash/checkpoint/lock_wait/state/other` 十个互斥区间的纳秒和严格等于操作 elapsed。await 区间包含排队、调度与恢复，不能解释为 syscall 或 CPU 单项成本；侧车读入和解码计入 state，checkpoint 内部锁、编码及实际持久化一并计入 checkpoint。lock_wait 只覆盖显式标出的准备锁，回滚 reservation 的锁等待仍计入 state。外层恢复 elapsed 与整进程墙钟另有边界，不可相加。

v1/hybrid considered 仅统计原 verified 声明片，纯 v2 扫描全部片；成功返回时 considered=verified+invalid。read 片表示完整读出的片，即使 hash 不匹配也计入。bytes_read 只累计成功 read_exact 的实际 payload 字节，不含虚拟 padding，也不含失败读取的部分字节。checkpoint_attempts/writes 是逻辑 exact 保存尝试和成功 ACK 数量，不是原子文件写入次数；一部分物理写入成功后整体失败仍不计 ACK。

## 可重复对照

[工具说明](../tools/recovery-baseline/README.md) 提供全部命令。基准通过公开存储 API 生成合法 torrent、payload 和历史完成 checkpoint，然后将恢复和独立验收拆为两个新进程。只有 run 纳入 CPU/RSS；整进程指标包含运行时启动和元数据解析，内部 elapsed 仅涵盖状态加载、完整重验与必需持久化。verify 独立检查完整 payload SHA256、长度、缺失状态、manifest/sidecar 身份和元数据、选择位、进度位及累计计数；不是第二次恢复。BEP52 构造和验证复用已有生产 helper，独立 SHA 证明内容未被恢复改变，不是另一套 BEP52 协议实现。

预先固定两组对照：旧版 off 对新版 off；同一新版 off 对 on。每组覆盖 v1/hybrid/v2 × single/multi × complete/corrupt，64MiB payload、256KiB 片，每 case 一对预热和四对正式，AB/BA 各两次。每组120次、两组240次，全部日志、失败和慢尾保留，无按结果重跑或剔除。数据刚生成后即恢复，因此是暖缓存实验，没有清空系统缓存，也不是完整 service 冷启动。

single/multi 指一/两个物理 payload。v1/single 使用真实 info.length/File 分支，v1/multi 跨文件边界；hybrid 按现有生产解析规则始终采用 Directory，multi 包含 BEP47 padding；v2 按各文件 Merkle 验证。因此 64MiB multi 的 v1 为256片，hybrid/v2为257片，跨协议绝对耗时不能当作完全同工作量比较。每个配对内部的源 torrent SHA、身份、几何完全一致。源码、工具、二进制指纹在每次样本前后核对；保留构建日志证明其来源。

## 取消验收

独立服务探针使用三种格式、256MiB单 payload、16KiB片，观察 startup 当前任务后固定等待50ms，分别发送 Stop 与 SIGTERM。最终事件必须证明已经开始且未完成扫描，结果为 cancelled，无 checkpoint 尝试，原状态文件 SHA 保持；独立完整 payload 验收和持久停止原因均通过才收样本。

Stop 计时包含 HTTP 请求、5ms轮询及调度，SIGTERM 截止阻塞等待线程观察到进程退出，仍含等待线程调度。它们是观察延迟，不是纯分片取消 CPU 成本，不涵盖已进入 checkpoint 后的可靠保存等待。本工具测优雅取消，不模拟断电。

## 验收结果

两组主矩阵240次均成功（48预热、192正式），每次 run 后都有独立 verify。下表是逐对 after/before 比值的中位数，再减1；正数代表耗时或CPU增加，不是吞吐变化。

| 格式 / 布局 / 状态 | 旧off→新off 耗时 | CPU | 新off→on 耗时 | CPU |
| --- | ---: | ---: | ---: | ---: |
| hybrid / multi / complete | +1.95% | +0.26% | +1.06% | +2.46% |
| hybrid / multi / corrupt | +1.57% | +2.16% | -1.97% | +1.01% |
| hybrid / single / complete | -0.20% | -0.35% | +2.87% | +1.88% |
| hybrid / single / corrupt | +6.50% | +2.87% | +18.02% | +1.06% |
| v1 / multi / complete | -2.70% | -3.69% | +3.07% | +2.57% |
| v1 / multi / corrupt | +3.62% | +2.73% | +0.84% | -2.25% |
| v1 / single / complete | -0.48% | -2.24% | +2.05% | +3.83% |
| v1 / single / corrupt | +1.11% | +1.58% | +11.27% | +3.73% |
| v2 / multi / complete | +1.24% | -0.41% | +1.19% | +0.13% |
| v2 / multi / corrupt | -1.08% | +0.22% | +3.65% | +2.89% |
| v2 / single / complete | +2.80% | +0.81% | +3.06% | +2.51% |
| v2 / single / corrupt | +4.79% | +2.91% | -1.55% | -0.63% |

完整内容场景的逐次 hash/事件elapsed 占比中位数为 58.1%–69.0%；on 样本的 open/read 等阶段不能还原未采样 off 的同次慢区间。纯v2成功恢复按现有流程也保存 checkpoint，不能把它与v1完整内容的零写入情况直接作协议性能比较。

主矩阵 hybrid/single/corrupt 默认off耗时 +6.50%，超过预设5%调查门槛。随后先写入 followup-plan.json，再固定两个单文件损坏场景、每场景1对预热+8对正式、两种对照共72次，不替换主矩阵，也不继续按结果调整重跑：

| 固定复验 | 旧off→新off 耗时 | CPU | 新off→on 耗时 | CPU |
| --- | ---: | ---: | ---: | ---: |
| hybrid / single / corrupt | -1.28% | +0.09% | +6.82% | +2.12% |
| v1 / single / corrupt | +11.32% | +0.18% | -0.04% | +1.74% |

复验中 hybrid 默认off回退未复现，而 v1出现 +11.32%，CPU仅 +0.18%。on 样本的损坏恢复含显著 checkpoint 等待变化；off没有同次细分事件，不能把其差异归咎于某个 syscall、磁盘、计时代码或一概称为噪声。当前证据不足以宣称默认关闭完全无回退；全部尾部原样保留。本项提供可追溯基线，不声称恢复提速。

下一项候选是有界的“读取下一片→校验当前片”重叠实验：以少量预取减少现有读取与hash串行等待，继续完整校验每个候选片，取消时排空已发出的文件操作并保持checkpoint ACK边界。先做相同源码/夹具的固定对照；当前数据不能证明该候选有收益，也尚未实施。

六次真实服务取消全部通过：

| 格式 | Stop ACK / 观察终态 | SIGTERM→观察退出 | 已完成读取片数 Stop / SIGTERM |
| --- | ---: | ---: | ---: |
| v1 | 31.92 / 44.55 ms | 9.72 ms | 1130 / 1080 |
| hybrid | 17.14 / 56.21 ms | 12.32 ms | 1261 / 952 |
| v2 | 51.03 / 64.33 ms | 16.77 ms | 1771 / 1129 |

每次总片数16384，确认取消发生在实际扫描中途；原checkpoint SHA、完整payload SHA和持久原因全部保持。样本仅各1次，不宣称延迟上界。

最终72次4MiB烟雾覆盖 complete/corrupt/missing，5项示例测试含18个格式/布局/损坏组合及24种磁盘checkpoint篡改。早期共用target导致导出的旧/新示例SHA相同，on烟雾因无事件拒收；这两组原始烟雾不计入性能结论。显式清理本包release产物、重建并验证不同SHA后重新执行，新增源码不同但二进制相同的提前拒绝。所有早期失败证据保留。

- 完整 Rust：34组、1913 passed / 0 failed / 10 ignored；生产源码在完整回归与测量间指纹一致。
- 最终示例5项、Python28项、默认和 checkpoint-blocking-diagnostics 双配置全目标严格Clippy通过。
- Clippy发现的示例返回类型复杂度仅用私有FixtureParts别名修正，无执行语句变化；保留测量版两示例、前后patch及各自SHA。最终release示例另做36次4MiB烟雾通过，原312次性能样本仍属于保留的测量二进制，不冒称最终示例文本完全相同。
- 独立审计重算312样本、936次prepare/run/verify结果和78条on事件，原始行、配对、摘要及源torrent身份一致；191项旧源码与e53bcd4归档一致，测量harness一致、二进制不同。
- 修改文件格式与diff检查通过；全库fmt仍只有未修改的src/discovery/store.rs两处既有差异。未改Web，未重复Web构建，未部署、未推送。

最差正式配对耗时增长也保留：matrix-baseline +45.23%；matrix-timing +45.16%；followup-baseline +71.80%；followup-timing +46.78%。这些是单对尾部，不可拿中位数掩盖或直接归因计时代码。

[验证摘要](validation/recovery-scan-baseline-2026-10-02/summary.json)、[全部原始记录](validation/recovery-scan-baseline-2026-10-02/raw-evidence.tar.gz)、[归档文件SHA](validation/recovery-scan-baseline-2026-10-02/raw-file-sha256.json)。归档保留命令、日志、source torrent、fixture描述、源码/二进制指纹、独立审计和早期失败；省略生成的payload、服务运行数据、二进制、依赖与Git对象。完整临时测量目录为 /tmp/rb-recovery-baseline-20261002，payload未从该目录删除。
