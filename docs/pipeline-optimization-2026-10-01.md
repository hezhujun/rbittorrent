# 发现到下载的五项优化（2026-10-01）

起点为 `2c23a8e`，在源码目录的 `codex/extract-transfer-rate` 分支实施。用户授权全部五项、子 agent 实现、主 agent 验收后提交；不涉及部署。

## 范围与固定验收口径

| 项目 | 实现和验收要求 | 状态 |
| --- | --- | --- |
| metadata 流水线 | 一项 Tracker 与最多八项 peer 同时推进；逐槽补位；SQLite 未完成游标可继续；60 秒总预算；private 与 supplier-before-metadata 顺序保持 | 已完成 |
| 纯 v2 连续候选 | 未完成公开下载的 Tracker/DHT 独立完成即投递；不因首个坏 peer 丢弃其它源；初始与补充发现统一；普通 tiers、private 与 superseed 策略保持 | 已完成 |
| 阶段指标 | DEBUG 专用 target，分离 admission/connect/handshake/metadata/首块/校验片/checkpoint ACK；不将并发耗时求和当墙钟；解析器拒绝不完整格式 | 已完成 |
| 跨任务预算 | 进程级在途连接、握手、Tracker 配额；按 wire info hash 轮转；取消归还；控制公告独立；真实 TCP 混合任务验证与既有下载回归 | 已完成 |
| 请求窗口 | 固定模型及 TCP 对照，满足门槛后才能试生产 Session；不通过即保留实验和原因，撤回候选策略 | 已评估；候选淘汰，生产策略保留 |

已有请求窗口、两片预取、rarest-first、endgame、Fast/Reject 语义不重复实现。请求窗口候选的全部场景、参数、门槛预先固定于 `tools/request-window-baseline/README.md`；模型、协议帧 TCP 控制器与真实 PeerSession 是三个不同证据层。

## 资源和计时边界

新配额限制的是在途工作，不持有到已建立会话退出；每任务会话上限继续由原调度器控制。

| 类别 | 进程上限 | 每 wire info hash 上限 |
| --- | ---: | ---: |
| 出站连接尝试 | 128 | 40 |
| 出站 BitTorrent 握手 | 128 | 40 |
| 普通 Tracker 物理请求 | 64 | 16 |
| Completed/Stopped 控制请求 | 16 | 16 |

HTTP 每 source 与 UDP 每 source 分别收费，无嵌套重复占用。WebSocket 配额覆盖一次公告协商，不代表限制已建立的后台 WebRTC 信令会话。DHT 自身的有界 actor 不纳入 Tracker 配额；入站监听/握手不属于此出站预算。相同 wire hash 的多个调用者共享额度；等待队列由仍存活的调用者持有，取消移除，不宣称对任意数量任务的排队内存有固定上限。按任务轮转只约束后续准入，不抢占正在运行的工作。

连接准入独立受调用者 connection timeout 限制，原 MSE 到明文回退预算保留；hostname 路径的既有整体预算保持。握手准入和握手交换共用 handshake timeout。Tracker 准入最多等待三秒，外层轮次/停止预算仍覆盖排队并可更早取消。控制公告使用独立配额，不等待普通发现配额；仍可能等待既有 UDP client 锁或网络，不承诺无限 Started 数量在固定停止期限内都能成功联网。

计时 target 为 `rbittorrent::pipeline_timing`，通过 `RUST_LOG=info,rbittorrent::pipeline_timing=debug` 启用。禁用 DEBUG 时不采时、不创建 hash 字符串。CLI 既有文件日志默认 DEBUG 也会包含这些事件；service 默认 INFO 不包含。日志不添加 peer 地址、Tracker URL 或原始错误。仅记录 hash、阶段、序号、结果、时间及数量，无全局事件历史。

`abandoned` 表示未显式 finish 的作用域退出（含取消或提前错误），不能当作成功。`first_verified_piece` 是每连接第一个通过验证并发布的片，`checkpoint_ack` 必须持久化完成才记录；按 hash 聚合取进程首次观测，不冒充每次 Restart 的独立追踪。阶段耗时含本地调度，应用请求延迟不等同网络 RTT。

纯 v2 停止时只保证已成功进入通道的批次继续落入持久候选；未发送的源响应后缀随 owned future 取消，不承诺保存整条响应。正常运行以 257 个候选验证 128/128/1 分批和背压无丢失。

## 对照与回归

旧实现真实回归：metadata 三项均失败（每项约两秒内触发，慢握手十秒尚未到期）；v2 快 Tracker 返回坏 peer 后，后到的 DHT 可用 peer 无法到达下载，三秒超时。原日志保留在本次验证目录。首次整合编译发现 metadata 持久化临时错误跨 await 使 future 非 Send，通过窄作用域修复，不改变保存顺序。

预算审查发现并修正两项：控制 per-hash 上限四会缩小常用十六端点容量，改为十六；将整个 MSE/明文回退压到单个 connection timeout 会阻止静默 MSE 的明文回退，改为只限制新增准入等待。两者均保留相应测试。

收尾审查进一步修正 Tracker 本地等待误计健康失败：配额排队、UDP 端点客户端锁等待被外层 deadline 取消时，用作用域 RAII 保留等待中断证据，跳过远端失败计数及冷却。混合来源中若包含被中断的本地等待，保守不把模糊失败归因远端；已准入的真实网络失败仍冷却，显式拒绝和错误遥测保持原行为。scope 不跨新 spawn 传播，也不自动汇总嵌套 scope；当前三处生产调用点不依赖这些行为。

## 请求窗口实验结论

固定 20 次虚拟控制器运行的原始事件通过独立重算。16 个正常运行完成，4 个缺失响应负例均按预期在 60 秒超时；模型只做名义块计数，不物化或验证 payload。候选在 read-pause 场景从 15.84 秒增至 21.15 秒（+33.5227%），违反任何正常场景不得回退超过 2% 的预设门槛；尽管该场景在途块时间积分下降 57.4465%，仍淘汰候选，不继续正式 TCP 或生产 Session 验收。

生产 `src/peer/request_window.rs` 完整保持原实现。低延迟、中延迟及读暂停三个 baseline-only TCP 控制器烟雾运行各 512 块，共实际校验 24 MiB；这只验证实验工具，不能扭转候选淘汰或证明生产下载性能。请求到响应延迟包含供给队列和本地读取，不能称为纯网络 RTT。

## 最终下载对照

使用已核对上一轮验证二进制 SHA 和八项源文件 SHA 的 `2c23a8e` 基线，对照最终 release；临时基线 checkout 仅用于绑定测量源代码，开发仍全部在原目录。固定 v1/hybrid/v2 × 1/4 任务 × isolated/shared，共 12 组；32 MiB/任务、256 KiB piece、checkpoint timing off，每组一次预热配对、四次 ABBA 平衡正式配对，共 120 次下载、300 个任务、9.375 GiB 内容校验。原始全部结果和最差配对保留；检查内容/退出/持久化无失败，并审查各组中位变化，单任务超过 5% 回退需调查后再裁决。此对照只用于私有 loopback 回归，不能证明公网吞吐或高负载准入性能；公平性与并发上限由独立饱和回归验证。


## 最终验收结果

最终源码完整 Rust **1886 passed / 0 failed / 10 ignored**（33 组），严格全目标 Clippy 通过。请求窗口 example 5 项、Python 43+6+12 项通过；fmt 输出逐字节匹配既有两处差异，没有扩大格式改动。两项新增隔离进程回归覆盖四条 HTTP 入口、混合来源、默认及 source-bound UDP 的真实排队/解锁/网络失败，原预算、公平性、取消释放和 MSE 回退也由完整回归覆盖。

保留初次 HTTP 红测试：四路未发出 HTTP 请求却各自产生一次健康失败。初版 mixed 绿测试因内外三秒截止落在同 tick，内层超时先完成、合法合并首个成功响应，导致测试期望错误；仅把测试首个来源延迟 50ms 拉开两个截止，生产响应合并与超时不变。UDP 漏洞由独立代码审查发现，最终真实报文回归通过；不冒充另有 UDP 修复前红测试。

最终真实 HTTP/TCP 集成采集 13 对完整阶段事件，并核对候选、首块、已校验片、成功 checkpoint 及 ACK 的顺序，重新打开 manifest 和 sidecar 确认持久化。阶段日志的 units 按事件区分：候选数量、payload 字节、已校验 piece 索引（可为零）、ACK 数量；不得把索引当已完成片数。详细分位与里程碑见归档内 pipeline-analysis-post-health.json。

最终 release 固定 120 次（24 预热、96 正式）、300 任务、**9.375 GiB** 内容及 checkpoint 校验全部成功。单任务吞吐配对中位变化 -1.466%～+0.260%，四任务 -0.454%～+1.456%；没有触发预定单任务 5% 回退调查线。仍保留最差配对 -6.688%，不宣称消除波动，也不把 loopback 结果外推公网。

| 格式 | 存储 | 任务 | 配对吞吐中位变化 | 最差正式配对 |
| --- | --- | ---: | ---: | ---: |
| hybrid | isolated | 1 | -0.514% | -6.688% |
| hybrid | isolated | 4 | +0.571% | -2.306% |
| hybrid | shared | 1 | +0.260% | -3.724% |
| hybrid | shared | 4 | -0.306% | -1.395% |
| v1 | isolated | 1 | +0.250% | -1.194% |
| v1 | isolated | 4 | +1.456% | -0.297% |
| v1 | shared | 1 | +0.167% | -0.462% |
| v1 | shared | 4 | +0.130% | -3.349% |
| v2 | isolated | 1 | -0.093% | -4.609% |
| v2 | isolated | 4 | -0.454% | -1.752% |
| v2 | shared | 1 | -1.466% | -5.290% |
| v2 | shared | 4 | +0.915% | -0.980% |

修正 Tracker 健康计数前已完整执行过同一 120 次矩阵，其 9.375 GiB 结果原样保留在 release-comparison；其中 v1/shared/单任务最差配对 −21.612%。最终源码重新构建并执行全部同参数矩阵 release-comparison-final，没有按中间结果挑选或替换样本。两轮合计 240 次、600 任务、18.75 GiB，报告上表仅使用最终矩阵。候选窗口另外 20 次模型与三次 24 MiB TCP smoke 单列，不混入生产下载统计。

[验证摘要](validation/pipeline-optimization-2026-10-01/summary.json)、[原始证据](validation/pipeline-optimization-2026-10-01/raw-evidence.tar.gz)及[逐文件 SHA](validation/pipeline-optimization-2026-10-01/raw-file-sha256.json)保存源码指纹、基线 commit/diff、全部运行日志、独立复算脚本及审查记录；不内嵌临时二进制或 baseline source tar。子 agent 实现和独立复核，主 agent 统一测试、裁决与提交。开发位于原源码目录 codex/extract-transfer-rate，本轮未推送、未部署。
