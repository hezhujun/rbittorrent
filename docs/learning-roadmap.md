# rbittorrent 学习路线与当前状态

- [x] 2026-12-30 公开 v1、混合种子和纯 v2 共用 TEX 候选重试规则。请求失败或被拒绝后，依次等待 1、5、15、60 分钟，此后保持 60 分钟。按原有轮询节奏每轮选最早到期的一项。端点健康冷却和本地配额等待不增加失败次数。本地 Tracker 回退成功不能验证远端候选。最后一个来源离开即清除该候选，迟到的失败不影响重新加入的同一地址。Peer 仍用持久化候选队列，私有种子继续禁用 TEX。

- [x] 2026-12-28 可选低内存模式、进程资源日志、发现批量事务和压力下元数据准入，见[运行说明](low-memory.md)。

## v0.3.1 双机部署（2026-10-15，已完成）

2026-10-15 已将 v0.3.1（60e6bc7）部署 Debian API/Web 与 Oracle API，在线版本/提交/dirty=false 一致；两机候选各 65 项及最终 Web 双后台验收通过。Oracle ready 10/10、0 失败，Debian 唯一手动暂停任务保留（空持久恢复计划，非正式登录验收）。数据/配置/限速保留，按用户要求无备份。见[部署记录](deployment-0.3.1-2026-10-15.md)。

## 前端进度精度（2026-10-14，已完成本地验收）

- [x] 列表、详情、总览显示最多两位小数，未完成最多 99.99%，不再将 99.89% 四舍五入为 100%。
- [x] 任务行直接展示剩余字节；保留已验证分片及完成字节口径。
- [x] 真实最后分片与极小剩余边界回归；Web 326、生产模式 1、类型检查/lint/构建通过。已随 v0.3.1 部署。

## uTP 越窗恢复（2026-10-14，已完成本地验收）

- [x] 对照 libtorrent/rqbit，将合法 Connected 超窗 DATA 从断线改为有界丢弃及当前 ACK/SACK；保留 FIN/非法包严格校验。
- [x] 保留有效反向 ACK，丢弃不伪造进展；公共批次发送使用绝对重传期限。
- [x] 补充失败会话上传字节、请求数和双方 choke/interest 摘要，记录 Oracle 909a 最后一片停滞的证据边界。
- [x] 新增 6 项回归，uTP 149、完整 Rust 2076 通过/10 忽略，全目标严格 Clippy 与改动格式通过。

见[修复与诊断](utp-receive-window-recovery-2026-10-14.md)。已随 v0.3.1 部署，未宣称公网性能或 909a 任务恢复。

## v0.3.0 双机部署（2026-10-14，已完成）

2026-10-14 已按 v0.3.0（69d4612）部署 Debian API/Web 与 Oracle API，在线 version/commit/dirty=false 一致；两机候选各 65 项、最终健康/认证边界/Web 双后台通过。Oracle startup ready 10/10、0 失败；Debian 唯一手动暂停任务保留，以空持久恢复计划验收，未冒充正式登录验证。按用户要求不新增备份，保留数据/配置/端口，未运行 Oracle 性能探针。见[部署记录](deployment-0.3.0-2026-10-14.md)。

## 全局传输限速（2026-10-13，已完成）

2026-10-13 全局传输限速已完成（0.3.0）：进程级上下行独立额度，CLI KiB/s、API 持久整数 bytes/s 与 Web Settings 共用；0 不限速，旧文件默认 0、旧 PUT 省略字段保留当前值，成功保存后才应用。仅修改限速不停止/重启任务，Tracker 变更仍走原收尾流程。每方向共享 16 KiB 突发，在途数据及 HTTP/TCP 缓冲可造成瞬时超额，不承诺网卡精确整形；控制消息不计入 payload 限速。完整 Rust 2070 通过 / 10 忽略；Web 324 与生产回归 1 通过，全目标严格 Clippy、18 个改动 Rust 文件格式、Web 类型检查/静态检查/构建和版本一致性通过。未推送部署。见[用法与边界](transfer-limits.md)。

## 统一版本与部署追溯（2026-10-05）

2026-10-05 新增统一版本管理：VERSION 0.2.0 与 Rust/Web 清单同步，构建冻结 version/commit/dirty；CLI --version/--version-json、API /api/v1/version 和 Web /version.json 分别报告自身身份。后续部署使用不可移动的 vMAJOR.MINOR.PATCH 标签、发布源码包及产物 SHA-256，分别核对 API/Web 在线身份；旧部署不能据新仓库版本追认升级。发布工具提供 check/archive/compare，说明见[版本管理](versioning.md)。本轮不推送、不部署。

## 准备与写入边界四项优化（2026-10-05，已完成）

2026-10-05 准备与写入边界四项完成：PreparationResources 随 owned 准备结果交接，注册 token 防止迟到清理误删；StartupAttempt 集中启动、取消与运行交接；下载运行时使用同步窄接口；PayloadWritePlan 捕获单片写入信息，避免完整运行快照复制。旧公开 API、协议/ACK/持久化顺序保持，兼容 receiver 生命周期限制仍保留。新增 17 项测试；完整 Rust 2035 通过 / 10 忽略，诊断存储 169 通过。全目标编译、默认和诊断配置严格 Clippy、22 个改动源码格式检查通过。旧诊断内容保留，未推送部署。见[架构验收](resource-boundaries-architecture-2026-10-05.md)。

## 下载运行所有权四项优化（2026-10-05，已完成）

2026-10-05 下载运行所有权四项完成：共享状态迁至 download_runtime，PieceCompletion 集中 payload/checkpoint 协调，DiscoveryPipeline 持有转发与合流任务，TaskExecution/TaskOperations 封装任务状态与操作身份。旧公开路径、ACK与停止顺序保持；forwarder新增全组1秒合作退出+1秒取消回收预算，receiver兼容supervisor仍不能由调用者直接join。新增15测试；干净候选完整Rust2018/10忽略、诊断存储162及双配置严格Clippy通过；首轮端口冲突和最终串行复验记录保留。旧诊断内容保留，未推送部署。见[架构验收](download-ownership-architecture-2026-10-05.md)。

## 架构版本部署（2026-10-05，已完成）

- [x] 固定4110ba5部署Debian API/Web及Oracle API；Rust原生1912通过/5忽略、Web302及生产回归1、两机最终隔离各45检查通过。
- [x] 保留任务进度、手动暂停、认证与配置；Oracle恢复9/9完成、15985条原ready哈希保持，双机健康/匿名401/Web双后台通过。
- [x] 记录Debian缺正式登录验收的边界、两机备份、SSH与审批超时后验收，见[部署报告](architecture-deployment-2026-10-05.md)。旧未提交诊断改动保留且排除部署。

## 任务运行与持久化边界（2026-10-05，已完成）

- [x] 任务运行窄接口，保留控制顺序并隔离手工peer失败的旧代诊断。
- [x] 独立owned查询快照，锁外组装；无缓存、回写、重试或假404。
- [x] 专用checkpoint模型，保留旧格式与可靠保存确认。
- [x] 显式发现来源策略和候选交付边界。

新增14项测试；完整Rust 2007 passed / 10 ignored，诊断存储166/example8及双配置严格Clippy通过。原诊断改动保留，未推送部署；见[架构验收](runtime-boundaries-architecture-2026-10-05.md)。

## Peer 会话四项职责拆分（2026-10-04，已完成）

- [x] 独立请求状态，保持写后记账、Fast与超时规则。
- [x] 独立选片/预取策略，保持布局差异、claims和内存预算。
- [x] 独立会话调度与服务装配，保持并发/收尾及日志语义。
- [x] 独立元数据获取编排，保持候选竞争及旧公开入口。

新增12项测试；Peer 463、完整Rust 1993 passed / 10 ignored，严格Clippy及改动文件格式通过。既有恢复诊断保留，未推送部署；见[架构验收](peer-session-architecture-2026-10-04.md)。

## 任务生命周期与 peer 登记边界（2026-10-04，已完成）

- [x] 集中停止资格、checkpoint选择/复用和三类worker终态规则；保留不同入口的持久化/取消顺序、身份检查和失败优先级。
- [x] PeerMembership持有共同登记状态；两版保留原清理阶段、锁边界、配置语义和公开API。
- [x] 新增11项边界测试并加强既有入口断言；TaskManager 138、Peer 451、完整Rust 1981 passed / 10 ignored，严格Clippy与改动文件格式通过。

见[架构与验收](lifecycle-membership-architecture-2026-10-04.md)。原有诊断改动及证据保留，性能调查继续延后；全仓仍有既有两处格式差异，未推送部署。

## 四项架构优化（2026-10-04，已完成）

- [x] 统一持有普通 v1/v2 worker；通知式终态等待可取消，保留代际与持久化错误优先级。
- [x] 统一有界交付结果与 Session 资源交接；保持两个版本的背压、私有代际和缓存时序。
- [x] 提取 PeerWire 帧收发；保留半帧/deadline、空闲探测和有界反向预读。
- [x] DHT 路由缓存和快照独立，旧 API 与文件兼容；共用底层原子文件操作。
- [x] 新增27项测试；完整Rust 1970 passed / 10 ignored，诊断存储163和trace8通过，双配置严格Clippy与改动文件格式通过。

详见[架构与验收](architecture-four-optimizations-2026-10-04.md)。全仓仍有既有两处格式差异。旧性能诊断及未提交改动保留，优先级继续延后；未推送、部署或开展新性能矩阵。

## 架构主线：Peer 入站基础设施（2026-10-04，已完成）

- [x] 入站监听与路由独立，底层字节流为叶模块，共享握手读取不再依赖 session。
- [x] 生产入口改用新模块，保留旧公开路径、协议行为与错误边界。
- [x] 新增满队列锁释放与 listener 最后 owner 释放两项边界测试；完整 Rust 1943 passed / 10 ignored，端口/协议集成 13 项和严格 Clippy 通过。
- [x] 依用户调整优先级，旧性能诊断与失败记录保留，暂不作为架构优化的阻塞项；下方历史性能待办延后，不宣称性能问题解决。

详见[职责、依赖与验收](peer-inbound-architecture-2026-10-04.md)。全仓格式仍有既有两处差异；本次改动文件通过。旧诊断未提交改动保留，本轮不推送部署。

## Linux 恢复验证（2026-10-03，性能通过、取消覆盖未完成）

- [x] Debian：864 次固定冷/暖缓存基准、2,592 个原始阶段及 18 次服务启动独立数据验收通过；48/48 性能场景门槛通过，16 KiB CPU 配对中位下降约 16%–24%。
- [x] 保留最差单对耗时 +100.237% 和全部慢尾，不外推设备/NFS 服务端冷缓存或公网吞吐。
- [x] 最终工具三地各 116 测试、归档器各 17 测试、FD 异常分支红绿复现及额外 6 次服务工具资格验收通过；生产 Rust 和部署未改。
- [ ] Debian 活动扫描取消覆盖：v1 Stop 通过；v1 SIGTERM 在读片前取消，后续四项未执行。固定样本未替换，整体未通过。
- [ ] Oracle 正式恢复矩阵：已完成两个版本构建及工具兼容性验证，按 Debian 先验收的顺序尚未执行。

下一步先让取消探针等待可验证的读片信号，以新固定计划覆盖三种格式 Stop/SIGTERM，再继续 Oracle。详见[结果、限制与原始证据](recovery-linux-2026-10-03.md)。本轮未推送、未部署。


## 小片恢复读取调度合并（2026-10-03，已完成）

- [x] 仅≤16KiB声明片长合并open/seek/read；较大片恢复原异步/串行行为，完整校验与取消持久化边界保持。
- [x] schema4区分blocking_piece/async_piece/serial；read/hash重叠计时不能相加为wall time。
- [x] 独立固定592次最终验收通过；广域400次失败证据完整保留，不混合数据。16 KiB 的 12 个场景配对中位数：elapsed -29.62%～-25.38%，CPU -20.93%～-18.32%；256 KiB 的 12 个保护场景：elapsed -2.21%～+1.90%，CPU -0.64%～+0.98%。
- [x] 最终Rust、example、双严格Clippy与Python工具验证均有绑定证据；初次诊断测试失败和隔离修复保留。
- [ ] Debian/Oracle部署与目标机性能验证：本轮未执行。

详见[实现与验收报告](recovery-read-2026-10-03.md)。

## 恢复哈希生命周期与慢尾诊断（2026-10-03，诊断完成）

- [x] 默认关闭schema3四个时钟边界、固定聚合与严格工具验收；完整重验、两缓冲上限、取消排空及checkpoint ACK保持，恢复算法不变。
- [x] 初轮356有休眠完整保留，独立无休眠284确认；四组off耗时/CPU中位均通过5%门槛，on耗时增加1.03%–3.17%，原始单对回退不删。
- [x] 合计640运行/1920阶段、6次真实取消、Rust1930/10忽略、存储151、example5、Python58、双严格Clippy通过；fmt仅两处既有差异。

旧+79.22%未复现但未证明消除；初轮323ms样本跨休眠，不能认定单一调度根因。16KiB重复open/seek等待有进一步实验价值，下一步优先评估读取调度合并，尚未实现。详见[报告与证据](recovery-tail-2026-10-03.md)，未推送、未部署。

## Tracker并行测试稳定性（2026-10-03，已完成）

- [x] 独立子进程固定配额饱和红测，证明虚拟时钟共享预算和Started错误通知缺失；同输入绿测通过，保留原并发/时序断言。
- [x] 显式测试预算scope与真实限额/取消回归；正常cleanup仍真实global/HTTP，首轮结果可观察且失败先有界收尾，生产调度和预算保持。
- [x] 三轮默认库各1707通过/4忽略，Tracker线程1/4各319，完整默认Rust1925/10忽略、双配置严格Clippy通过；fmt仅原有两处。

本轮修复可复现测试缺陷，未证明旧缺失panic及502的唯一根因。下一项可继续独立定位恢复慢尾，小片CPU串行阈值仍未采纳。[完整报告及证据](tracker-test-stability-2026-10-03.md)，未推送、未部署。

## 小片恢复串行阈值（2026-10-02，评估完成、候选未采纳）

- [x] 固定五档片长、六种格式/布局，300次对照及24烟雾；独立审计重算全部原始证据和统计。
- [x] 16KiB CPU下降9.36%–14.26%，但hybrid单文件耗时+4.16%超3%门槛；更大片也未达标，生产候选完整撤回，保留原流水线策略。
- [x] 保留工具预期阈值校验与取消checkpoint前后SHA归档，Python43及6次原策略真实取消通过；生产Rust/harness未改，未重跑完整Rust，fmt仅原两处。

小片CPU成本仍待解决，不能将淘汰实验称为生产提速。最差单对+192.10%完整保留，未执行依赖成功选阈值的后续确认；[结果与全部证据](recovery-small-piece-threshold-2026-10-02.md)。下一优先项是Tracker并行测试失败/挂起定位，未推送、未部署。

## 有界恢复读取与哈希流水线（2026-10-02，已完成）

- [x] 单owner、一个hash worker与一个预读，实际应用缓冲峰值测试；v1异常几何/大于2MiB片串行回退，完整重验与可靠ACK保持。
- [x] schema2区分主墙钟与重叠worker计时；固定396对照、84烟雾、6真实取消及独立来源/原始数据审计通过。
- [x] 完整Rust四线程1922 passed/10 ignored、example5、Python38、双配置严格Clippy通过；fmt仅既有两处。首轮并行Tracker异常及原样复验完整保留，根因未确认。

256KiB完整恢复中位耗时下降21.58%–29.45%；小片CPU增加与单对+79.22%慢尾仍存在，不外推冷磁盘、公网或延迟上界。4MiB仅限制两个scanner payload Vec，不含Tokio内部缓冲与metadata。[完整验收及限制](recovery-pipeline-2026-10-02.md)。未部署、未推送。

## 恢复扫描分阶段基准（2026-10-02，已完成）

- [x] 默认关闭的恢复聚合计时：十阶段互斥守恒，真实v1/v2坏片、缺失、错误与取消验证，完整重验和可靠ACK不变。
- [x] 独立prepare/run/verify、真实单/多文件及hybrid padding，312次固定release对照、独立来源与统计审计、6次服务Stop/SIGTERM通过。
- [x] Rust1913 passed/10 ignored、example5、Python28、双配置严格Clippy及最终36次烟雾通过，fmt仅既有两处。

完整恢复hash占比中位58.1%–69.0%；损坏恢复仍有慢样本，固定复验v1默认off耗时+11.32%而CPU+0.18%，不能宣称无回退或已确认根因。下一候选是有界读片→哈希重叠实验，先固定对照，仍完整校验，不放宽取消/持久化。详见[测量报告](recovery-scan-baseline-2026-10-02.md)及全部证据；本项仅测量，未部署、未推送。

## 启动恢复与 HTTP 解耦（2026-10-02，已完成）

- [x] 服务拥有后台串行恢复计划；恢复期间可登录、读取、Stop/StopAll，冲突修改返回409，Web展示恢复进度。
- [x] 排队及准备中的暂停持久化、pending不同ID交接、取消请求和SIGTERM完整收尾；完整内容重验及checkpoint ACK保持。
- [x] 纯v2只读库存，HTTP/Web seed网络取消及30秒预算；已开始写入不丢弃。
- [x] 旧服务进程红测试、新服务绿测试、完整Rust1909 passed/10 ignored、双配置严格Clippy、Web302与生产/共享契约通过，fmt仅两处既有差异。

此项改善恢复期间的可操作性，尚未测量生产冷启动新耗时；上方恢复扫描基准已完成本机暖缓存测量，不能替代生产冷启动结论。验收与已知边界见[启动恢复报告](startup-recovery-2026-10-02.md)。本轮未部署、未推送。

## Debian / Oracle 部署（2026-10-01，已完成）

- [x] 将45c4d85部署到Debian API/Web及Oracle API，完整备份、任务/进度/手动暂停/认证配置保持。
- [x] Oracle原15976条ready哈希全部保留；最终两后台health/匿名401和Web三页面通过。
- [x] Linux原生及Web验证、双平台隔离认证/重启验收通过；保留首次恢复测试超时和Oracle冷启动HTTP超时，不用重试结果抹掉边界。

Debian正式登录清单不可用，改以磁盘和启动清单核对；Oracle正式登录清单通过。部署记录覆盖下方各实现阶段的历史“未部署”，详见[部署结果与备份](pipeline-deployment-2026-10-01.md)。

## 下载流水线后续五项（2026-10-01，已闭环）

- [x] metadata Tracker/peer 并发补位、持久游标可恢复、总预算/private/供应者保存顺序回归。
- [x] 公开未完成纯 v2 的 Tracker/DHT/TEX 连续候选通道、坏首peer后继续发现、128批次背压与停止收尾。
- [x] DEBUG分阶段计时、严格解析及真实HTTP/TCP候选到持久checkpoint ACK链路验证。
- [x] 进程连接/握手/Tracker公平预算、控制公告独立配额、取消归还；本地配额及UDP锁等待不误计远端健康失败。
- [x] 请求窗口预设20次模型评估：read-pause耗时+33.523%违反门槛，候选淘汰；生产窗口保持，另以24MiB baseline TCP smoke验证实验工具。
- [x] 最终Rust1886 passed/10 ignored、严格Clippy、Python61、example5；最终固定120次/300任务/9.375GiB及独立审计通过，fmt保留既有两处。旧源码第一轮120次另行保留，未推送、未部署。

五项范围全部处理，实验淘汰也是验收结论。此节替代下一历史节的metadata/v2待优化状态；具体收益、边界及证据见[流水线优化验收](pipeline-optimization-2026-10-01.md)。

## 公共 Tracker 流式发现（2026-10-01，已完成）

- [x] v1/hybrid 公共首次发现、运行期补充发现经有界128候选批次即时驱动连接和下载；整轮继续查询、过滤和去重。
- [x] 截止后仅补未发送后缀；满队列/接收端关闭/停止可收尾，初始失败策略与private边界保持。
- [x] 并行producer失败先停止再等待Stopped清理，TEX库存增量合并；大型future堆分配修复默认栈溢出。
- [x] 新增19项回归、完整Rust1864 passed/10 ignored、严格Clippy、12次30任务60MiB release下载通过；fmt保持既有两处。真实HTTP/TCP测试验证慢Tracker未返回即完成首片校验，未测公网提速。

范围、红绿对照及原始证据见[公共 Tracker 流式投递](public-tracker-pipeline-2026-10-01.md)。metadata sweep与纯v2 bootstrap保持原策略，作为后续独立优化；未推送、未部署。

## 框架后续四项优化（2026-10-01，已完成）

- [x] 设置更新应用用例：有界FIFO、取消独立所有权、关闭排空、保留暂停意图、rename后保存失败补偿及停止后checkpoint失败恢复。提交 `7642b9c`。
- [x] Rust/TypeScript自动契约核对：105组真实序列化样本、109项前端契约检查、默认只读及显式更新门槛。提交 `e3ec8b9`。
- [x] 跨文件恢复验证：上传/删除真实操作与同身份metadata持久化快照共10处SIGKILL，冷恢复/重试/手动暂停/payload边界。提交 `10a11bc`。
- [x] 纯v2准备与执行分离：保留旧入口、协议/清理顺序及日志target。提交 `4b9c64e`。
- [x] 完整Rust1845 passed/10 ignored、最终service116/1、Web277、默认及诊断构建严格Clippy、诊断8、12次loopback下载60MiB通过。fmt仅既有两处；本轮不宣称吞吐改善或断电原子恢复。实现、边界及原始证据见[四项优化验收](architecture-followup-2026-10-01.md)。列明范围全部完成，未推送、未部署。

## Checkpoint 优化收尾（2026-10-01，已完成）

- [x] A：当次权限匹配时跳过重复chmod，123项存储回归及独立复核通过；保留临时文件fchmod及全部完整性检查。
- [x] B：借用进度直接序列化，避免位图克隆及Value树；5项旧/新精确字节兼容与128项存储回归通过。
- [x] A+B固定80次对照与独立审计通过；C另80次对照未达预设收益门槛，已撤回快路径生产实现，保留独立双文件失败回归。
- [x] 四个固定性能矩阵430次（86预热/344正式）、70GiB与1993输入SHA独立审计通过。最终主矩阵单任务中位比−3.025%～+4.291%、四任务+6.776%～+31.356%；long三格式+0.600%～+3.838%。按预设门槛通过，仍保留主矩阵−20.192%、long−9.078%最差配对，不外推公网。
- [x] 最终完整Rust1827 passed/9 ignored、Python43、诊断8、双构建严格Clippy和90烟雾405MiB通过；fmt仅既有两处。代码分项提交，固定范围、取舍及原始证据见[收尾验收](checkpoint-optimization-closeout-2026-10-01.md)。九阶段架构迁移及本轮列明优化已闭环；未推送、未部署。

## Checkpoint 真实blocking分段诊断（2026-10-01）

- [x] 子agent实现、独立复核、主agent统一验收：可选feature和独占trace输出，只观测原sync/rename，区分首次poll与销毁、记录显式await完成，保持锁/I/O/可靠ACK。
- [x] 默认完整Rust1815 passed / 9 ignored、feature存储117、诊断8、Python39、两种构建严格Clippy、18烟雾45MiB与3拒绝检查通过。首次worker订阅器测试配置错误已修正，未放松关闭判定；fmt仅既有两处。
- [x] 同源码三模式固定42次2.625GiB与173输入SHA独立审计通过。正式12288phase有10项≥10ms：9sync主要在blocking poll，1rename主要在poll后恢复；阈值下也有排队慢记录。开启采集CPU中位增加21.28%/12.31%（含导出），保持默认关闭，见[完整报告及证据](checkpoint-blocking-diagnostics-2026-10-01.md)。未推送、未部署。
- 可选后续研究边界：sync执行区间的文件系统/内核成本尚未拆分；本轮系统采样确认Apple平台F_FULLFSYNC调用路径，见[收尾记录](checkpoint-optimization-closeout-2026-10-01.md)。诊断不是纯syscall计时，不证明此前具体回退均已定位或修复，不据此放松sync/ACK或统一改调度。

## Checkpoint 同次慢样本写入与等待定位（2026-10-01）

- [x] 子 agent 实现严格后处理分析并独立核验，生产 Rust/fixture/运行器未改；新增10项Python回归与既有23+7通过，本轮未重跑Rust/Clippy。
- [x] 原global→当前批解析固定56次（8预热、48正式）3.5GiB全部成功，193输入SHA审计通过。off中位比v1/hybrid +0.35%/−1.13%；on三对慢标签，最慢−12.797%。[完整定位与证据](checkpoint-write-latency-2026-10-01.md)。未推送、未部署。
- [x] 最慢对sync等待增501.057ms集中在前48组，gate/资源锁等待不到1ms；其它慢对包含rename/write/准备增量，不能全部归因sync。旧−8.39%对同次早段sync现象独立复核通过。
- [x] 后续已完成真实blocking分段诊断，观测首次poll前、poll内与await恢复区间及文件角色，见[诊断报告](checkpoint-blocking-diagnostics-2026-10-01.md)。这些区间含观测/调度开销，不是纯系统调用计时；历史回退和偶发慢样本不据此宣称全部解决，不放松sync或ACK。

## v1/hybrid 目录身份批量解析（2026-10-01）

- [x] 子 agent 实现与独立审查，主 agent 统一验收：完整只读目录解析合并为一次 blocking 调度；保持逐次身份验证、目录句柄、资源锁、取消/全局回退和可靠 ACK。
- [x] 完整 Rust1815 passed / 9 ignored、存储8线程117项、资源13项、严格Clippy、Python23+阶段分析器7项及24烟雾通过；fmt仅既有两处。
- [x] 固定120次（24预热、96正式）18.75GiB校验与独立审计通过。解析均值中位下降约48.4%/51.0%，保留此窄优化；短单任务吞吐无一致改善，long shared单任务中位+1.86%/+1.38%，四任务约持平，见[完整验收与全部配对](v1-directory-batch-resolution-2026-10-01.md)。未推送、未部署。
- [x] 此处预定的同次慢运行写入/等待分析与blocking分段诊断已完成，见[写入定位](checkpoint-write-latency-2026-10-01.md)及[诊断报告](checkpoint-blocking-diagnostics-2026-10-01.md)；后续窄优化见[收尾记录](checkpoint-optimization-closeout-2026-10-01.md)。本节两个版本都是资源锁，历史数值不作global性能对照，也不代表所有慢样本已解决。

## v1/hybrid 单任务慢样本复核（2026-10-01）

- [x] 固定76次（12预热、64正式）共8.5GiB内容校验、原始日志/来源/配对独立审计通过；运行器23项与新增分析器7项测试通过。生产Rust/fixture未改，不重复Rust/Clippy。
- [x] 回退复现：64MiB单任务v1/hybrid吞吐中位−4.75%/−4.15%，256MiB仍−3.98%/−1.31%，新最差−24.51%。原先独立四任务并行收益与本项单任务成本应同时保留，见[完整复核](v1-single-task-review-2026-10-01.md)。
- [x] 诊断确认目录解析约0.48–0.50ms/组固定成本；最差off样本检查点API等待增加1.18秒，但没有同次细分，具体根因未确认。未推送、未部署。
- [x] 后续减少解析异步调度的实验已由[目录身份批量解析](v1-directory-batch-resolution-2026-10-01.md)完成，保持逐次身份检查、取消和ACK；同次慢运行细分见[写入定位](checkpoint-write-latency-2026-10-01.md)。不缓存未经重验的目录身份，不据此替旧off慢样本断言具体根因。

## v1/hybrid checkpoint 资源集合锁（2026-09-30）

- [x] 子agent实现并审计，主agent统一验收：completed按完整目录资源集合加锁，exact/Remove保留全局独占，取消与双文件可靠ACK边界保持；覆盖共享sidecar、嵌套metadata及路径别名。
- [x] 完整Rust1812 passed / 9 ignored、存储并行114项、最终定向10项、Python23项、严格Clippy及44次烟雾通过，fmt仅既有两处。
- [x] 固定104次（24预热、80正式）共15.5GiB校验及独立原始日志/指纹/统计审计通过。独立四任务v1/hybrid吞吐中位+29.60%/+26.52%，八对均改善；shared四任务约+1.79%/+1.53%。单任务无一致收益，保留最差−14.85%配对，见[报告与证据](v1-hybrid-checkpoint-lock-isolation-2026-09-30.md)。未推送、未部署。
- 后续同次写入/等待定位与blocking诊断已完成，见[写入定位](checkpoint-write-latency-2026-10-01.md)及[诊断报告](checkpoint-blocking-diagnostics-2026-10-01.md)；不由本机loopback外推公网，不直接缓存目录身份或放松持久化。本项已替代以下历史记录中“v1/hybrid暂留全局锁”的状态。

## 纯 v2 单任务慢样本复核（2026-09-30）

- [x] 子 agent 实现显式双源码/二进制的平衡配对工具；保留失败与慢样本，主 agent 统一运行，子 agent 独立重解析验收。
- [x] 256 MiB 单任务低日志主组、64 MiB/任务四任务对照及独立 on 诊断，共 46 次（10 预热、36 正式）、11.5 GiB 校验通过；22 Python tests、1 容量试跑和 8 真实烟雾通过。生产 Rust 与 fixture 未修改，本轮不重跑 Rust/Clippy。
- [x] 单任务中位变化 +1.14% / −1.83%，最差配对 −5.80%；四任务约 +21% / +21%。未复现旧约 −28% 下降，不能宣称消除。目录解析约 1.3% 仅为粗略时间上界，本轮不引入身份缓存，见[报告与证据](v2-single-task-latency-analysis-2026-09-30.md)。未推送、未部署。
- 本节当时提出的阶段细分已由后续[blocking诊断](checkpoint-blocking-diagnostics-2026-10-01.md)及[收尾对照](checkpoint-optimization-closeout-2026-10-01.md)承接；这些结果不替历史v2慢样本确认具体根因。v1/hybrid资源锁迁移见后续独立验收，同步/ACK语义保持。

## 纯 v2 checkpoint 资源锁隔离（2026-09-30）

- [x] 子 agent 实现、主 agent 验收：按实际目录身份与文件名隔离独立 resume，exact/completed 同锁，保留全局 fallback 和 Stop/Remove 排空；修复0300权限兼容与测试并行边界。
- [x] 最终 Rust 1801 passed / 9 ignored、v2 并行 130、Python 13、严格全目标 Clippy 与 9 烟雾组合通过；fmt 仅既有两处。
- [x] 三轮 112 次运行、8.75 GiB 内容校验，全部样本及首次失败/修复证据保留。最终平衡组四任务吞吐中位数约 +21% / +17%；单任务无稳定收益且仍有慢样本，见[完整验收](v2-checkpoint-lock-isolation-2026-09-30.md)。未推送、未部署。
- [x] 后续较长、关闭细分日志的配对与独立阶段诊断已完成，见上方复核；未确认慢样本根因，目录缓存收益证据不足。本节当时的“v1/hybrid暂留全局锁”状态已由[资源集合锁](v1-hybrid-checkpoint-lock-isolation-2026-09-30.md)替代。

## Checkpoint 成本定位（2026-09-30）

- [x] 拆分容量/writer/全局锁等待、读取/合并/codec和原子写子阶段，保持合批、取消与ACK；新增合批守恒、真实失败及v2落盘测试。
- [x] 增加共享目录基线及on/off控制：24烟雾、48主矩阵、4关闭计时对照通过，主矩阵与关闭对照合计4.25GiB独立内容校验；完整Rust复跑1792 passed / 9 ignored、运行器11测试、严格Clippy通过，首次DHT断言失败和复跑边界见[报告](checkpoint-cost-analysis-2026-09-30.md)。
- [x] 纯 v2 资源锁隔离已完成，同资源 exact/completed 与生命周期保护保持；本节当时的“v1/hybrid暂留全局锁”状态已由[资源集合锁](v1-hybrid-checkpoint-lock-isolation-2026-09-30.md)替代。


## 下载性能基线（2026-09-30）

- [x] 子 agent 实现本地真实 TCP fixture，主 agent 审查并统一验收；v1/hybrid/v2、1/4 任务、256/1024 KiB piece，正式 36 样本与 12 预热全部通过，保存源码指纹和原始数据。
- [x] 修复压测发现的 hybrid 二进制 layer 解析与私有会话停止竞态；六项停止边界、两项 layer 回归及完整 Rust 1789 passed / 9 ignored、运行器 6 tests、严格 Clippy 通过。
- [x] 已完成 checkpoint 锁等待与实际持久化成本拆分及共享 manifest 对照，见上方成本定位记录；后续纯 v2 资源锁隔离见最新记录，尚无公网提速结论。
- 方法、12 组结果、波动、CPU/RSS 口径、复现命令与测试边界见 [基线报告](download-performance-baseline-2026-09-30.md)。未部署。

## 架构分析与渐进演进设计（2026-09-28）

- [x] 2026-09-29 按用户授权由子 agent 完成九个迁移阶段，主 agent 独立审查与验收：应用用例、每任务控制、typed preparation/worker 收尾、共享网络 owner/窄策略、上传与片提交、存储仓储、Web 请求与契约。完整 Rust 1781 passed / 9 ignored、严格全目标 Clippy、Web 168 单测与生产代理/真实 Chrome 交互通过。专题说明、先失败后通过的修复证据、Rust enum 兼容变化及未部署边界见[集中结果](architecture-optimization-progress-2026-09-29.md)。以下逐步状态保留为历史记录，不表示当前仍未迁移。

- [x] 核对 e560477 当前源码，梳理 CLI/service/Web、任务、metadata、peer/传输、发现、存储/恢复、停机与遥测；区分源码事实、设计判断和历史验收。
- [x] 给出目标边界、所有权、持久化契约、架构图、迁移风险与验证/回滚方案，见 [架构分析](architecture-analysis-2026-09-28.md)。
- [x] 后续授权实施首个独立切片：在 `codex/extract-transfer-rate` 提取共享速度采样器及 5 项算法测试，保持五个完整秒加权算法、可见性和调用时机。
- [x] 迁移前后 7 项定向测试与严格全目标 Clippy 通过，本步格式/diff 通过；全库 fmt 保留原有 `discovery/store.rs` 两处差异，见 [实施与验证](transfer-rate-extraction-2026-09-28.md)。第一步代码与文档已提交为 `0eacd28`，未部署。
- [x] 第二个独立切片：原样提取 `TorrentTaskSourceType` 到私有 `task_source` 模块，Manager 重导出保留公开路径，pending store 直接引用独立类型，移除其对 Manager 的反向依赖；分类规则与 JSON 格式保持，见 [实施与验证](task-source-type-extraction-2026-09-28.md)。第二步代码与验证文档已提交为 `8166fb9`，未部署。
- [x] 第二步迁移前后各 11 项兼容/存储/分类测试及严格全目标 Clippy 通过；定向格式/diff 通过，全库 fmt 与原有两处差异一致。

- [x] 第三个独立切片：在源码目录的 `codex/extract-transfer-rate` 提取 Tracker 脱敏策略，registry 不再依赖 Manager，旧公开路径和脱敏算法保持；前后各 10 项定向测试、严格全目标 Clippy 及定向格式/diff 通过。第三步已提交为 `8698e08`，未部署，见 [实施与验证](tracker-redaction-extraction-2026-09-29.md)。

- [x] 第四个独立切片：提取上传登记应用用例，HTTP 与用例分离，保留同一任务锁、来源替换/条件回滚及错误契约；迁移前 15、后 16 项定向测试、前后各 2 项进程重启测试和严格 Clippy 通过。旧 dca0 worktree 已删除，使用源码目录 target；本步未提交、未部署，见 [实施与验证](upload-registration-extraction-2026-09-29.md)。（历史切片状态；本步已随九阶段架构迁移收录，见[集中结果](architecture-optimization-progress-2026-09-29.md)，这里的“未提交”仅指本节当时。）

- [x] 第五个独立切片：终态 pending magnet 手动 peer 保存移出全局任务锁，使用每任务完成通知协调取消、重启/删除、停机与 metadata 交接代际；活跃解析/重试路径尚未迁移。97 项任务/存储、16 项上传、6 项串行进程回归与严格 Clippy 通过；首次并行进程超时及复跑边界见 [验证](terminal-pending-peer-control-2026-09-29.md)。本步与第四步均未提交、未部署。（历史切片状态；活跃解析/重试及每任务控制的后续迁移已完成，第四、第五步已随[集中结果](architecture-optimization-progress-2026-09-29.md)收录。）

- [x] 第六个独立切片：活跃解析/等待重试的 pending magnet 手动 peer 保存接入锁外 worker，重试、暂停和交接先等待同任务保存，重新核验取消与代际。104 项任务/存储、6 项串行服务进程、16 项上传/来源管理测试及严格全目标 Clippy 通过；重试状态和暂停状态本身的锁内 I/O 仍待迁移，见 [实施与验证](active-pending-peer-control-2026-09-29.md)。本步及第四、第五步尚未提交、未部署。（历史切片状态；重试/暂停等慢I/O后续已移出全局tasks锁，第四至六步已随[集中结果](architecture-optimization-progress-2026-09-29.md)收录。）

## Peer 库存同步（2026-09-28）

- [x] 新连接读取最新库存，已有 v1/hybrid/v2 会话补发 Have；通知积压与握手交接不漏片，保留超级做种规则。
- [x] 5 项库存回归、231 项会话（1 ignored），完整 1723 passed / 9 ignored 与严格 Clippy 通过；见 [验收](peer-inventory-sync-2026-09-28.md)。
- [x] e47efb0 已部署 Debian 与 Oracle；新连接公告完整 839 片，新版本窗口内 Debian qB 从 Oracle 新增接收 103,166 字节，任务/进度/认证及 ready 数据保留。

## 搜索加载反馈（2026-09-26）

- [x] 搜索按钮和结果区增加 loading，等待时防止相同查询重复提交，允许新关键词替换查询。
- [x] Web 156 tests、lint/typecheck/build 及本地生产浏览器点击/回车、空结果、失败验收通过。
- [x] a3515cb 已部署 Debian Web，健康与认证边界通过，后端 PID 不变。

## FIN 容错（2026-09-25）

- [x] Connected 异常 FIN 丢包保留连接，严格关闭转换不变；普通/环绕及后续 DATA/FIN 回归已补充。
- [x] 143 项 uTP、完整 1713 passed / 9 ignored、严格 Clippy 通过。
- [x] 提交 ccaf390 并部署 Debian，原生 143 项 uTP 通过，任务/进度/认证/手动暂停保留；见 [验收](deployment-fin-tolerance-2026-09-25.md)。
- [ ] 公网异常 FIN 来源与实际容错效果仍需新样本验证。

## 连接日志审计（2026-09-25）

- [x] 采集 Debian 当前保留的全部服务日志并按任务/会话分类，复现 Reject 导致部分片丢失。
- [x] 修复 Reject 部分片保留、服务 Tracker 健康退避、UDP 源端口一致、缓存锁隔离与 DHT 快照去重。
- [x] 完成一次授权 FIN 探针及历史时序分析，补充握手/FIN/缓存诊断。
- [x] 修复提交 89d7677 并部署 Debian，原生 1534 passed / 4 ignored，五任务与进度/暂停/认证核对通过；见 [部署记录](deployment-connection-repair-2026-09-25.md)。
- [ ] FIN 异常根因仍待新样本验证；见 [修复记录](connection-repair-2026-09-25.md)。
- [x] 本次只读分析，无协议修复或部署；见 [审计报告](connection-audit-2026-09-25.md)。

## Web 中英文（2026-09-25）

- [x] 统一翻译与语言上下文，覆盖登录、任务详情、发现和设置。
- [x] 顶部与设置页可切换 English/简体中文，保存浏览器偏好并跨标签同步。
- [x] 语言切换保留当前表单、后台、认证和详情状态，用户内容保持原文。
- [x] 145 项 Web 测试、lint/typecheck/build、生产接口回归及本地浏览器交互验证通过。
- [x] 已部署 Debian Web，API 进程未变，页面/健康/认证边界通过。
- [ ] 远端浏览器打开超时，部署后点击验收待完成；见 [验证记录](web-i18n-2026-09-25.md)。

## uTP 上传与纯 v2 对齐（2026-09-24）

- [x] 核对生产入站/出站共用同一 uTP 驱动，v1/hybrid 已继承下载侧传输修复。
- [x] 回归复现纯 v2 Request 入队后不发送 Piece；补齐边下载边上传和超级做种，统一准入、Fast、write_wire 与成功后记账。
- [x] v2 按文件/片偏移读取已验证 block；覆盖边界、短读、symlink、发送超时、Choke/Allowed Fast 与超级做种限制。
- [x] 真实 loopback uTP v1/v2 各上传 128 KiB，覆盖双向背压、完整内容、顺序、计数和共享锁可用。
- [x] 224 项 peer session（1 ignored）、141 项 uTP、6 项 stream soak、严格 Clippy 通过。细节与验证限制见 [记录](utp-upload-alignment-2026-09-24.md)。
- [ ] 尚未部署或进行公网第三方上传验收；本步不扩展 v2 metadata/hash-tree 供应能力或普通完成退出策略。

## 服务停止与重启恢复（2026-09-22）

- [x] 定位 Debian 上次停止 90 秒超时强杀，缺少 service_shutdown 导致旧自动恢复筛选跳过任务。
- [x] 按用户要求以明确 user_stopped 排除自动恢复，兼容旧缺失标记、Init 检查点与失败 pending；保持总开关。
- [x] 提前持久化运行意图，停止全部通知先于慢检查点，采集器与下载并行收尾，终态等待检查点，拒绝停机后迟到注册。
- [x] 独立服务进程 SIGKILL 恢复及手动暂停保留回归通过，见 [说明](restart-recovery-2026-09-22.md)。
- [x] 完整 1681 passed / 9 ignored、严格 Clippy 通过；Web 设置 9 tests、lint/typecheck/build 通过。
- [x] 快速停止：全部取消先于磁盘 I/O，原因批量保存，采集 workers 共用五秒预算，后台采集/DHT 并行停止；完整 1685 passed / 9 ignored、严格 Clippy 通过，本机临时服务退出 7–61 ms。
- [x] 第二轮 Review：v1/v2 运行意图写入移出 tasks 锁；停机期间已持久化新增任务以 stopped 接受，保留上传来源登记。
- [x] 第二轮修复完整 1690 passed / 9 ignored、严格 Clippy 通过；慢存储取消及上传来源冷启动/手动 Restart 回归通过。
- [x] 注册错误回滚：运行意图保存失败时撤销新 pending 或恢复旧值；回滚也失败时保留可见失败任务与来源登记。最终完整 1693 passed / 9 ignored、严格 Clippy 通过；初次两项服务启动超时的复跑情况见说明。
- [x] 停止检查点竞态：等待关闭前最终结果，保留成功和真实错误，仅无结果关闭判取消，并校验通道身份。两项定向、完整 1695 passed / 9 ignored 与严格 Clippy 通过。
- [ ] 尚未部署；现场停机具体阻塞栈仍未证实。
- [x] Review 修复：HTTP 收尾独立五秒期限；pending 注册落盘移出全局任务锁，停机先取消现有任务，再等待已准入注册完成且阻止迟到 worker。
- [x] Review 修复完整 1688 passed / 9 ignored、严格 Clippy 通过；真实半截 HTTP 请求保持连接时 SIGTERM 约 5.01 秒退出。


## 自适应请求窗口（2026-09-22）

- [x] 三秒有界启动增长与三个完整秒 payload 采样；慢速整片、快速窗口及 reqq 定向验证通过。
- [x] 完整回归 1671 passed / 9 ignored，严格 Clippy 通过。
- [x] Debian 已授权源码上传、398 passed / 1 ignored 原生测试及 release 构建通过。
- [x] 用户授权脚本后已部署，五个任务/进度/认证/手动停止保持；213 同一 TCP 会话供数超过 160 秒并 8→9 片，639 为 289→290。
- [x] 本地复现空 DATA 队列下迟到 STATE ACK 致命退出；错误名不代表实际零窗口，见 [ACK 排查](utp-idle-state-ack-2026-09-22.md)。
- [x] 增加空队列 STATE ACK DEBUG 上下文，修复 Connected 下明确 Behind 的迟到确认导致断线；保持 FIN/RESET 等边界。
- [x] uTP 141 项、完整 1674 passed / 9 ignored 及严格 Clippy 通过。
- [x] Debian 与 Oracle 部署完成，任务/进度及 7388 条 ready 元数据核对通过，见 [双机部署记录](deployment-idle-ack-2026-09-22.md)。
- [ ] 核对公网 ACK 数值；PEX 容错尚未在本轮现场触发，见 [部署报告](adaptive-request-window-2026-09-22.md)。

## PEX 冲突隔离（2026-09-21）

- [x] 专用错误分类、每会话前两次整条丢弃、第三次退出；23 项定向回归、完整 1667 passed / 9 ignored 及严格 Clippy 通过。
- [x] 核查 libtorrent RC_2_0 与 rqbit 固定提交窗口策略，见 [报告](pex-conflict-isolation-2026-09-21.md)。
- [x] 已随自适应窗口部署；本轮现场未遇冲突 PEX，容错分支仍仅有离线回归证据。

## Metadata Fast 提示（2026-09-21）

- [x] 真实 seed 定位 Allowed Fast 导致 metadata-only 会话提前失败。
- [x] 离线先失败后通过，保留协商/下载索引边界；完整 1661 passed / 9 ignored，严格 Clippy 通过。
- [x] 修复后 Rust 入口现场 2.053 秒取得匹配 hash 的 metadata。
- [x] 12f0d8e 已部署，生产正常取得 metadata 并移出 pending。
- [x] 修复 Tracker handoff 失败/取消时公开供应者候选未持久化的缺口；34 项定向回归、完整 1665 passed / 9 ignored 及严格 Clippy 通过。
- [x] Debian 部署供应者交接修复并补回已有 metadata 任务的候选，五个任务及进度/认证/手动停止记录核对通过。
- [x] 用户启动后确认补回供应者实际供数 1,392,640 字节。
- [x] 现场完成首片（1/1430，4 MiB）；时间线定位慢速供数与增长窗口触发单请求超时，独立 wire 复现远端 PEX added/dropped 交集。
- [ ] 按供数能力约束请求窗口，并设计单类冲突 PEX 的有界隔离策略；尚未修改。详见 [交接报告](metadata-supplier-handoff-2026-09-21.md)。
- 生产部署与恢复记录见 `docs/metadata-fast-hints-2026-09-21.md`。

## Peer 会话诊断（2026-09-20）

- [x] 下载会话与收尾日志保留任务身份，补充 uTP DATA 拒收序号上下文。
- [x] 历史错误按会话去重，确认窗口异常端点曾有效供数。
- [x] 2026-09-21 部署日志改动，5 个任务及进度/认证核对通过。
- [ ] 目标待 Web 认证启动；复现窗口错误并完成运行态下载对照。
- 证据与验证见 `docs/peer-session-diagnostics-2026-09-20.md`。

## WebRTC socket 生命周期（2026-09-20）

- [x] 真实本机 ICE fixture 复现 offer 丢弃后 socket 未释放。
- [x] 独占生命周期 owner、异步 close、构造取消清理与全进程 32 个连接上限。
- [x] 未应答协商期限、Tracker 子任务取消、离线 Stop 和 stream I/O task 清理。
- [x] 完整 Rust 回归 1658 passed / 9 ignored、严格 Clippy 通过；本步文件格式通过，全库既有格式差异见记录。
- [x] 用户授权后完成 Debian 原生构建、两组定向回归与部署；5 个任务、进度和手动停止标记保留。
- 证据与边界见 `docs/webrtc-resource-lifecycle-2026-09-20.md`。

## 已解析磁力任务冷恢复（2026-09-19）

- [x] 补全未进入 managed-sources 的 files.json 任务恢复，保留进度、停止原因及来源类型。
- [x] Tracker 参数编码、hybrid 身份和 private 无 Tracker 隔离；删除后冷启动不复活。
- [x] 启动记录恢复任务 ID 清单用于部署验收。
- [x] 1647 passed / 9 ignored，严格 Clippy 通过；`212fbf6` 已部署，5 个任务 ID 全部恢复。
- 验证及部署见 `docs/checkpoint-task-recovery-2026-09-19.md`。

## 元数据遍历无间隔续接（2026-09-19）

- [x] 轮次预算耗尽时续接未完成 Tracker/peer 游标，不进入等待、不增加退避次数。
- [x] 完整遍历失败后再递增重试间隔；保留普通错误退避及 Stop 取消。
- [x] 定向 metadata 测试 72 项通过；新回归已验证修改前失败、修改后通过。
- [x] 完整回归 1644 passed / 9 ignored，严格 Clippy 通过。
- [x] 提交 `39affe2` 并部署 Debian，API/Web 健康检查通过。
- 验证记录见 `docs/metadata-continuous-traversal-2026-09-19.md`。

## 元数据阶段 Tracker 详情（2026-09-19）

- [x] pending worker 启动前关联实时 telemetry，详情展示已注册 Tracker 与返回结果。
- [x] DHT、PeX、LSD、TEX 固定显示；不可用/private 来源明确禁用并隐藏历史数量。
- [x] 元数据公共 Tracker 注册完整列表，DHT 显示 updating/结果状态。
- [x] task_manager 65 项定向回归通过。
- [x] 全量 1642 passed / 9 ignored、严格 Clippy 通过；API 固定来源契约已更新。
- [x] 已提交 `173598a`；随 `39affe2` 部署 Debian。

## 元数据公共发现续查（2026-09-19）

- [x] v1/hybrid DHT 缓存保留原来源，后续重试继续查询新 peer。
- [x] 合适的 trackerless magnet 在 metadata 前使用 Manager 公共 Tracker，并保持原跨轮遍历。
- [x] private 身份确认后停止公共发现；显式 Tracker/x.pe 隔离不变。
- [x] 本地真实 UDP/TCP fixture 验证新查询和元数据成功返回。
- [x] 全量 1640 passed / 9 ignored、严格 Clippy、格式与 diff 检查通过。
- [x] Debian 部署 `f0004a9`；目标任务已启用 DHT 补查与 349 个公共 Tracker 遍历，尚未取得 metadata。

详细规则见 [元数据公共发现](metadata-public-discovery-2026-09-19.md)。

## Web 首次访问优化（2026-09-19）

- [x] 补齐生产 API 代理，并实测 GET、带认证头及 Cookie、POST 401、上传与 4 MiB 超限拒绝。
- [x] Debian Web 使用预编译产物与 NODE_ENV=production；下载服务 PID 不变。
- [x] 126 Web 单测、生产集成测试、lint/typecheck/build 通过。
- [ ] 浏览器冷缓存首次可交互时间定量复测。

详见 [生产启动验收](web-production-startup-2026-09-19.md)。

2026-09-19 部署更新：`5d2a1da` 已部署 Debian，API/Web 与 LAN 健康检查通过；登录后流量增长及公网供数观察仍待验证。停机异常与恢复过程见 [部署记录](deployment-priority-traffic-2026-09-19.md)。

## Web 本次服务运行流量（2026-09-19）

- [x] 将已有进程流量小字升级为独立统计区，分别展示所有任务总下载量、总上传量。
- [x] 明确包含已移除任务、重启清零、仅文件数据；保留每秒刷新及断线快照提示。
- [x] Web 126 tests、lint、typecheck、build 通过；复用已有后端计数，未修改 Rust。
- [ ] 部署后页面验收。

## 下载期 Peer 完整遍历（2026-09-19）

- [x] v1/hybrid/v2 接入不按记录数截断的 SQLite 候选队列；内存只保存有界活跃 lease。
- [x] 高低组独立遍历，遍历进度、失败降级和退避跨重启保存。
- [x] 正常停机会话反馈落盘、发现批次保存、private 重新确认与迟到反馈隔离。
- [x] 完整回归 1634 passed / 9 ignored，严格 Clippy、格式和 diff 检查通过。
- [ ] Debian 部署和公网观察。

详细语义与验证见 [完整遍历说明](peer-complete-traversal-2026-09-19.md)。

## Peer 双优先级调度（2026-09-18）

- [x] 有效供数提升，高/低组独立遍历，1:1 交替连接、空缺补位。
- [x] 连续五次失败降级，静态 peer 固定高，取消不扣分，同次失败不重复累计。
- [x] metadata 优先级与失败次数持久化、旧 schema 迁移；缓存/DHT 与静态来源分离。
- [x] 完整回归 1632 passed / 9 ignored，严格 Clippy 通过。
- [ ] Debian 部署与真实 swarm 观察；本步不声称公网下载速度提升。

实现与持久化边界见 [验证记录](peer-priority-pools-2026-09-18.md)。

## 元数据 Tracker 完整遍历（2026-09-18）

- [x] v1/hybrid 未解析任务的 Tracker/peer 队列持久化，单轮到期下轮续接，完整失败后重新遍历。
- [x] peer 最多 8 路，交替推进 Tracker，重复发现保留进度，超过 4096 项不丢弃。
- [x] 配置 scope 隔离、重启恢复、端点身份保留与来源缓存回归；完整 1626 passed / 9 ignored，严格 Clippy 通过。
- [ ] 纯 v2 对齐与 Debian 公网验收；本步不实现长期 Tracker 评分。


2026-09-17 metadata 手动 peer：未解析 magnet（resolving_metadata/waiting_for_retry/failed/stopped）的 Details → Peers 可添加地址；规范化去重后写入原始 magnet x.pe，并先持久化 pending store 再更新内存。自动重试逐轮读取最新 source，状态落盘保留新地址；failed/stopped 需 Restart，当前解析不中断。最多 4096 个 x.pe，保持 endpoint 过滤与 private metadata 规则。已解析任务的原有运行态 peer 投递行为不变。定向 task_manager 63 tests、Web add-peer 9 tests 通过。

## Peer/uTP 双向阻塞修复（2026-09-17）

- [x] 上传期间有界读取、uTP 未获发送 ACK 时继续交付接收数据。
- [x] 无 ACK 进展退出及应用 drop 后有界释放路由。
- [x] 完整回归 1619 passed / 9 ignored，双向 1 MiB 与五项丢包/关闭 soak 通过。
- [ ] Debian 部署：自动上传审批两次超时，待继续授权；FIN 非法序号仍保持拒绝，不宣称修复远端行为。

## uTP 零窗口恢复计时（2026-09-17）

- [x] 持续合法入站报文推迟零窗口恢复的本地 UDP 回归先失败后通过。
- [x] 改用固定恢复期限，保留 RESET 优先与既有拥塞控制。
- 上传背压导致下载会话退出仍需独立处理，不能把本步视为全部供数故障修复。

## Peer 写阻塞诊断（2026-09-17）

- [x] wire 写超时附加消息编号和帧长度，uTP 超时记录发送窗口与 ACK 上下文。
- [x] 写超时回归与 135 项 uTP 回归通过；FIN/RESET 真实根因仍需现场证据。

## 实时速度显示平滑（2026-09-17）

- [x] 2 秒硬截断替换为 5 个一秒窗口的 1/2/3/4/5 加权平均，减少间歇供数的显示跳零；不改变实际下载策略或累计流量。
- [x] 持续供数保持速率量级，重复查询不重复计速，空闲超时及终态归零。
- 验证与显示延迟取舍见 `docs/smoothed-transfer-rates-2026-09-17.md`；尚未部署本次修改。

## Tracker 公共库、流量和删除选项（2026-09-16）

- [x] 公开任务/TEX Tracker 周期收集、凭据过滤、持久化去重与重启加载。
- [x] Web 任务累计下载/上传量，以及服务运行期间 payload 总量；删除任务不减少运行总量。
- [x] 删除确认可勾选删除 payload，默认保留；路径/所有权预检与失败重试。
- 实现、统计口径及验证见 `docs/tracker-traffic-removal-2026-09-16.md`；未部署远端。

## Peer 握手与供数成功分级（2026-09-16）

- [x] 握手不再清零失败历史，零供数下载会话累计有界退避；有效 block、取消、做种、显式 peer 分别处理。
- [x] 公开 v1/hybrid 磁盘候选仅按 `last_verified_at` 排序；新字段兼容旧缓存，握手时间保留用于诊断。
- [x] Debian user service 持久启用应用 DEBUG，实际日志、API/Web 健康与停止记录已核对；仓库部署脚本同步配置。
- 代码验证与部署边界见 `docs/peer-supply-evidence-2026-09-16.md`。

## 未完成 Piece 停机持久化（2026-09-16）

- [x] v1/hybrid/v2 会话收尾后保存未完成计划，停机在途数据不受常规内存缓存淘汰限制。
- [x] 独立、owner-only、原子缓存文件；完整 block 布局和校验和验证，按需恢复，正式 payload/verified/checkpoint 顺序不变。
- [x] 服务 SIGINT/SIGTERM 等待写完，落盘失败不被任务停止状态掩盖。
- [x] 活动会话关闭、冷恢复、v2 scheduler、跨类型哈希验证、超过内存缓存限制、路径安全与失败状态回归。
- 具体限制及验证结果见 `docs/partial-piece-persistence-2026-09-16.md`；本功能尚未部署 Debian。

## 已建立 peer 故障排查（2026-09-16）

- [x] 对立即 RESET 端点做随机 hash 对照，区分握手成功与供数能力。
- [x] 被动抓包确认一例连续 DATA 后远端 FIN 截断 Piece，转成半帧 EOF 诊断回归。
- [x] FIN 分发错误补充连接与序号上下文，不改变接收窗口校验；半帧 EOF 不记录内容。
- [ ] FIN 窗口错误的真实序号根因仍需现场复现，不能以合法 FIN 探针通过宣称修复。
- 证据、测试与部署结果见 `docs/deployment-peer-session-cases-2026-09-16.md`。

## 扩展握手互操作修复（2026-09-16）

- [x] 公开下载首次同时公告 metadata/PEX/TEX；metadata 解析阶段与 private 保持原隐私边界。
- [x] TEX 摘要、upload_only 复用完整本地公告状态，保留扩展 ID、metadata_size、监听端口及已公告摘要；接收端增量语义不变。
- 验证结果和 Debian 是否更新以 `docs/qb-lan-discovery-disconnect-2026-09-16.md` 为准，不把本地修复视为正式部署。

## 下载流水与恢复存储改进（2026-09-13）

- [x] 共享锁内仅制定计划、更新 claims/availability；网络背压、上传读取与 payload write/sync 移到锁外。8 路索引分组提交锁避免同片 endgame 重复落盘，并让不同片有界并行，private 切换等待提交和 checkpoint。
- [x] active + 一个预取 piece，共享 reqq/128 请求上限，预取总容量上限 4 MiB；多 peer 首次领取公平，Fast Cancel/Reject 按 piece 撤销。
- [x] 断线缓存最多 64 片、32 MiB，后继 peer 只请求缺失 block；完整坏片丢弃。单请求 60 秒超时不会被其他分片进展覆盖。
- [x] v1/hybrid 静态 metainfo 分离为 SHA-256 引用，动态进度保留每片可靠 checkpoint；兼容旧 JSON、冷读摘要验证和路径/权限检查。
- [x] 有界 wire 写时限、会话阶段汇总、uTP 实际终止原因和 checkpoint 合并计时。
- [x] 公网 Stop 暴露的辅助 DHT 验证 backlog：队列 256、结果 4096，取消在途 ping，保留共享 DHT 生命周期。
- [x] 全 Tracker 生命周期共用取消状态保护，Stopped 预算取消也不会留下 updating。
- 本地 lib 1391 passed / 3 ignored，service 78；全部默认与集成测试 1553 passed / 8 ignored，严格 Clippy 通过。Debian 实战与部署结果见 `docs/download-pipeline-results-2026-09-13.md`。
- Debian：180 秒 4990 片 / 1247.5 MiB；收尾 4998 片全量哈希与冷恢复通过。追加诊断修复的部署版本 60 秒 788 片、收尾 803 片，stopped 后 connecting/updating 为零。
- 已在 Debian 原机构建、备份并部署；active/health/三份 SHA-256 一致（`8fa06704d0800a98b6b7b85fcb6ed52360d584c7176bbde9ece981626776d9b9`）。部署时的回滚 `backup-downloadio._fo67e2g` 包含旧二进制与 4 个旧格式恢复文件；随后按用户要求清理旧测试缓存和备份，该备份不再保留。
- 这里的 block 恢复是断线后移交缓存，不是多个在线 session 共同写同一 assembler；两片流水也不等于 libtorrent 的速率/RTT 自适应队列。旧版回滚需二进制和旧格式恢复文件一起恢复。

## Checkpoint 第一阶段优化（2026-09-13）

- [x] 先测实际 Ubuntu fixture 的生产保存路径：20 次 checkpoint 中位约 176 ms；输出两份 JSON 合计 9.57 MB。
- [x] v1/hybrid manifest 与 sidecar 改为紧凑 JSON，旧格式兼容、每片可靠保存及并发完成位合并保持；输出降到 2.35 MB，中位约 89 ms。
- [x] 旧格式/体积/语义回归先失败后通过；文件管理 79、完整 lib 1375、service 78 通过，严格 Clippy 通过。
- 独立公网 180 秒 1428 片 / 357 MiB，前轮为 781 片 / 195.25 MiB；收尾后独立 SHA-1 校验 1457 片通过。性能比例含公网波动，不视为固定收益。
- 优化版已在 Debian 原机构建并部署，active/health/三份二进制校验和一致；回滚备份 `backup-checkpoint.oxg90gra`。
- 独立公网复测与边界见 `docs/checkpoint-performance-2026-09-13.md`。当时静态元数据分离及跨 piece 请求预取尚未实现；已由本页最新阶段补齐。

## PEX 兼容性与串行公网复测（2026-09-13）

- [x] 空 PEX 为 no-op；零端口/未指定/广播/多播联系人按原始 flags 位置配对后过滤，不因无效发现提示终止 session。
- [x] 接收重复联系人幂等去重，发送端继续严格校验；非首次消息数量上限在过滤和去重前执行。
- [x] 测试先复现后修复，真实 duplex 流在 PEX no-op 后继续完成 Piece；lib 1374 passed / 3 ignored，service 78 passed，严格 Clippy 通过。
- Debian 最终版已部署，health/active/三份二进制 SHA-256 一致；回滚 `backup-pexfix.ipw_ow2n`。180 秒旧版 679 片、最终版 781 片、qBittorrent 6443 片；最终版 PEX 致命错误为零，收尾后独立校验 817 片。
- 串行对照及发现问题清单见 `docs/pex-fix-serial-analysis-2026-09-13.md`；每 session 单 piece 在途及完整 checkpoint 写入放大仍待独立测量/实现，不视为已解决。

## 公开 peer 恢复与 libtorrent 对照修复（2026-09-13）

- [x] v1/hybrid 与纯 v2 使用统一有界候选池，消除永久 attempted/seen 去重；首次 endpoint 优先，失败按 30/60/120/240/480/600 秒退避。
- [x] endpoint lease 随连接任务移交给 session；成功清零失败次数，退出后可重新调度，存活期间不可双重连接。static/manual 既有快速恢复语义保留。
- [x] 候选、失败记录、session 结果和持久化 peer 缓存最多 4096 项；缓存文件读取最多 8 MiB。private scope 切换撤销旧 generation，空刷新不误删同 scope 候选。
- [x] v1/hybrid 在 60 秒无有效 block 时继续补充发现；纯 v2 连接最多 16 并发，活跃 session 不再挡住 Tracker/DHT/PEX refill。
- [x] 下载 session 的 60 秒 snub / 180 秒无有效 block 退出释放连接和 claims，做种不受影响。
- [x] BEP 10 `reqq` 与滑动 Request 窗口：初始 16、最多 128；只对真正发出的请求计账和 Cancel，保留 Fast 迟到响应语义。
- [x] uTP/TCP 错时竞速：500 毫秒后启动 TCP，不立即放弃 uTP；uTP 最多 3 秒，连接总预算独立约束。
- 验证：完整 lib 1371 passed / 3 ignored，service 78 passed；全部默认 Cargo 与集成测试合计 1533 passed / 8 ignored，严格 Clippy、fmt 和 diff 检查通过。126 个 Rust/Cargo 文件与 Debian 构建副本校验一致。
- Debian 实战：真实 30/60/120/240 秒退避可观察，采样无 stale connecting/updating。临时同版本 qBittorrent 90 秒连续完成 1663 个 2 MiB 分片，独立重读前 10 片 SHA-1 全部匹配；无 Fast 账本错误。原 qBittorrent 任务实际处于 paused，克隆实例只读挂载数据，验证后删除临时容器并保留原暂停状态。
- 公网边界：原 Tracker 集合 100 秒仍无有效分片；宿主机可直连 7/9 个 qBittorrent 出站 socket 的公网地址，但不能证明它们属于当前 swarm。不得把同机 3.25 GiB 对照当成公网下载成功。
- Debian 原机构建并部署完成：systemd active、health ok，构建/安装/运行进程 SHA-256 一致（`f3ed9b4b7a0b4845e718de69d4a26301705e78d0b6117d1ee4bf4bd790848b49`）。备份 `/home/user/.local/opt/rbittorrent/backup-publicfix.rhypv7du`；详细证据见 `docs/public-download-libtorrent-analysis-2026-09-13.md`。未提交 Git。
- 边界：保守窗口尚不等于 libtorrent 的速率/RTT 调节；piece 领取仍为整片，未新增共享部分 piece、SOCKS/HTTP peer proxy 或 `ut_holepunch`。这些是后续能力设计，不能用本轮互操作通过来宣称公网性能完全等价。

## 可选采集器（2026-09-12）

- [x] 取消目录记录数与持久化待处理队列的 10,000 条上限；公告 peer 内存缓存保持独立有界，缓存满后已有 hash 仍可更新。
- [x] metadata 总量默认不限，移除旧 64 MiB/SQLite 128 MiB 应用上限；单份网络上限、可选总量配额与失败保留天数通过统一 API/Web 配置。配额不足持久化暂停，修改配置可恢复，失败清理仅作用于过期 retry_wait。
- [x] v1/v2/hybrid info 校验与目录身份适配：纯 v2 保存完整 SHA-256，hybrid 验证两种布局并合并 wire 别名；旧 v1 数据库保留并迁移，详情和下载接受完整 v2 身份。真实 TCP fixture 覆盖 v2/hybrid metadata；piece layers 继续由显式下载的既有 magnet 流程获取。
- 本轮验证：完整串行 Rust 回归 1490 通过、0 失败、8 ignored；全目标严格 Clippy 通过。Web 82 项测试、lint、typecheck、生产 build 通过；本地 HTTP 代理确认总量配额为 null、全部来源关闭且采集未启动。未部署 VPS。

- [x] 默认不启动采集 DHT；旧 enabled 设置不自动恢复嗅探，显式 CLI/API 才启动。来源设置首次全部关闭。
- [x] CollectorManager 串行启停与来源更新，停止只释放采集使用权；下载与采集共用惰性 DHT 池和按地址族缓存的 LSD 服务，最后一个使用者退出后关闭。来源更新不重置 DHT 路由。
- 共享服务收尾验证：完整串行 `cargo test --no-fail-fast -- --test-threads=1` 共 1478 项通过、0 失败、8 ignored；全目标严格 Clippy 通过。本地回归覆盖两类使用者复用同一 DHT 节点、停止采集不影响其他使用者、最后使用者释放端口，以及 LSD 公告同时分发但不将观察到的未知 hash 加入对外公告集合。本轮未部署 VPS。
- [x] DHT/metadata 独立开关，保留有界队列、重试与原始字节哈希校验；接入同 hash PEX 候选、IPv4 LSD 公告及已确认公开 hash 的公共 Tracker 回退。
- [x] Web 来源复选框与完整 Start/Stop；增加 collector status/start/stop 和 settings API。协议与预算见 `docs/dht-discovery.md`。
- [x] Web/service 增加可选登录保护：`--auth-password` 或 `RBITTORRENT_SERVICE_PASSWORD` 启用进程内 Bearer token 登录；health 与 auth status/login 保持开放，其余 API 自动要求 token。未配置密码时保持 loopback 开发兼容；非 loopback 监听必须配置认证。
- 验证：完整串行 `cargo test --no-fail-fast` 1473 通过、8 ignored；最终预算调整和补充 API 用例后，采集相关 16 项、Manager/API 3 项定向通过。Web 81 项、lint、typecheck、生产 build 通过，桌面和 390px 视口人工核对通过。独立预览实测仅 HTTP 监听，全部来源关闭；没有部署 VPS 或启动公网采集。

更新时间：2026-07-19

## Web DHT 发现（2026-09-11）

在 `codex/dht-discovery` 实现四步，操作和边界见 [DHT 发现说明](dht-discovery.md)。

- [x] service 常驻 DHT：向 Manager 注入同一 runtime，后台 bootstrap、IPv4/IPv6 收包、路由维护与有界关闭。
- [x] 独立 SQLite 目录：有界观察队列、hash 去重、查询/分页、owner-only 数据库、重试状态恢复及容量限制。
- [x] 后台 v1 metadata 采集：4 个 hash/8 个连接上限、uTP 优先/TCP 回退、30 秒预算、原始 info SHA-1 校验、private 排除，无 payload 下载。
- [x] Web Discovery：搜索、分页、文件详情、持久化暂停/恢复、离线保留快照、通过已有受管 source/Manager 添加下载。

- [x] 运行时添加 DHT node：Web 输入 IPv4/IPv6/域名及 UDP 端口，JSON API 复用现有 runtime 的 find_node 验证并确认路由表接纳；8 秒整体预算、4 次并发上限，不重启、不改启动配置。

v2/hybrid 补齐、全网枚举和自动 NAT 配置不在本轮范围。条目观察次数不代表全网热度；目录与下载任务恢复状态相互独立。

## 分支约定

- BEP 03 的完成基线保存在 `bep03` 分支，提交为 `88ec495`。
- 后续每个新 BEP 都先从合适的已验证基线创建独立分支，再开始写测试和实现。
- BEP 分支统一使用 `bepNN` 命名，例如 `bep20`、`bep23`；不同 BEP 的代码不混在同一开发分支中。

## 当前代码盘点

### 已有实现

- bencode：整数、字节串、列表、字典的编码/解码，以及定位顶层字典 value 原始区间。
- metainfo：单文件/多文件 torrent 的解析和生成、piece SHA-1 计算。
- HTTP tracker：请求参数模型、请求发送、非紧凑 peer 列表响应的部分解析。
- 文件管理：下载任务持久化、piece 到文件区间映射、piece 的读写骨架。
- 测试基线：`cargo test` 当前为 463 个测试通过。
- 格式基线：`cargo fmt --check` 当前通过。

### BEP 03 尚未完成

- metainfo 对原始字节和文本的处理需要校正；torrent 内 UTF-8 文本不是 URL 编码文本。
- HTTP tracker 查询的二进制参数可能发生重复 percent-encoding，需要用测试确认并修正。
- tracker 失败字段应为 `failure reason`；响应还缺少必要的健壮性校验。
- peer wire protocol 尚未实现：握手、长度前缀消息、消息编解码、连接状态。
- 下载流程尚未实现：peer 连接、bitfield/have、interest/choke、block request、piece 组装与 SHA-1 校验。
- 上传、cancel、keepalive、超时和基础 choking 行为尚未实现。
- 文件管理代码尚需在接入下载流程前做正确性测试，尤其是跨文件 piece、目录创建、完整写入。

## BEP 03 实现顺序

每项只在测试通过且学习者能解释数据流后标记完成。

- [x] 1. 收紧 bencode 解码规则，建立可信的协议解析基础。
  - [x] 拒绝整数前导零和负零。
  - [x] 拒绝顶层 bencode 值之后的尾随数据。
  - [x] 公开解析入口安全拒绝空输入。
  - [x] 拒绝未闭合列表和字典，且不发生越界 panic。
  - [x] 校验字典 key 的原始字节升序排列。
  - [x] 拒绝重复的字典 key，避免后值静默覆盖前值。
  - [x] 校验字符串长度格式、前导零和长度溢出。
  - [x] 校验整数只能包含可选负号和十进制数字。
  - [x] `location_value` 先严格验证完整输入，再定位原始 value 字节。
- [x] 2. 修正 metainfo 的字节/UTF-8 边界，并实现原始 info hash 计算。
  - [x] 从完整 torrent 的原始 `info` bencode 字节计算 SHA-1。
  - [x] 将 `name` 按严格 UTF-8 文本处理，不进行 URL 编解码。
  - [x] 将多文件 `path` 组件按严格 UTF-8 文本处理。
  - [x] 校验 `piece length` 必须为正整数。
  - [x] 校验单文件和多文件条目的长度不能为负数。
  - [x] 要求 `length` 与 `files` 恰好存在一个。
  - [x] 校验单文件和多文件的 piece 数量与总长度一致。
  - [x] 拒绝可能逃出下载目录的多文件 `path` 组件。
  - [x] 拒绝不安全的单文件名或多文件根目录 `name`。
  - [x] 移除 metainfo 协议解析路径中的 `unwrap`/`assert`。
  - [x] 将 `announce` 按严格 UTF-8 处理。
- [x] 3. 完成 HTTP tracker announce URL 构造与普通 peer 列表解析。
  - [x] `info_hash` 和 `peer_id` 只进行一次字节级 percent-encoding。
  - [x] 拒绝值为 0 的监听端口。
  - [x] 正确编码 started/completed/stopped，并在无事件时省略参数。
  - [x] 空 `ip` 不输出，非空 IP/DNS 文本由 URL 库编码。
  - [x] uploaded/downloaded/left 使用非负十进制 `u64` 输出。
  - [x] 使用 BEP 03 标准失败字段 `failure reason`。
  - [x] 使用严格 UTF-8 解析 tracker 失败文本。
  - [x] 要求成功响应的 `interval` 为正整数。
  - [x] 将普通 peer 字典的 `peer id` 按原始 20 字节解析和生成，不进行 URL 编解码。
  - [x] 使用严格 UTF-8 解析普通 peer 字典的 `ip` 文本。
  - [x] 要求普通 peer 字典的 `port` 在 1–65535 范围内。
  - [x] 严格解析普通 peer 字典列表，任一非字典或无效 peer 都拒绝整个响应。
  - [x] 将 HTTP GET 抽象为可注入的 `TrackerHttpClient`，为 mock 集成测试建立边界。
  - [x] 使用 mock HTTP 客户端覆盖 announce URL 构造与普通 peer 成功响应的完整集成场景。
- [x] 4. 实现 peer handshake 的纯编解码（暂不联网）。
  - [x] 按 BEP 03 固定 68 字节布局编码 handshake。
  - [x] 严格解码并校验 handshake 长度和协议标识。
- [x] 5. 实现 keepalive 和 0–8 号 peer 消息的纯编解码。
  - [x] 实现长度前缀为 0、无消息 ID 和 payload 的 keepalive 编解码。
  - [x] 实现 0–3 号无 payload 状态消息编解码。
  - [x] 实现 4 号 `have` 消息编解码。
  - [x] 实现 5 号 `bitfield` 原始字节编解码；未使用 bit 待结合 piece 总数校验。
  - [x] 实现 6 号 `request` 消息编解码。
  - [x] 实现 7 号 `piece` 消息编解码，block 保持原始字节。
  - [x] 实现 8 号 `cancel` 消息编解码。
- [x] 6. 建立单个 peer 连接的 choke/interested 状态机。
  - [x] 定义双方 choke/interested 状态及 BEP 03 初始值。
  - [x] 使用收到的 0–3 号消息更新远端 peer 状态。
  - [x] 使用本地发送的 0–3 号消息更新本客户端状态。
- [x] 7. 实现 bitfield/have 处理与最简单的顺序 piece 选择。
  - [x] 严格校验 bitfield 长度、bit 顺序和末尾未使用 bit，并建立远端 piece 状态。
  - [x] 使用 `have` 增量更新远端 piece 状态，并拒绝越界索引。
  - [x] 从远端拥有而本地缺少的 piece 中选择最小索引。
- [x] 8. 将 piece 切成 16 KiB block，完成 request/piece 的请求与组装。
  - [x] 将正长度 piece 切成连续的 16 KiB block，并正确缩短最后一块。
  - [x] 根据 piece 索引和实际 piece 长度生成连续的 `request` 消息。
  - [x] 按 `(piece_index, begin)` 接收并乱序组装 `piece` block，拒绝未请求、错误长度和重复 block。
- [x] 9. 校验 piece SHA-1，并正确写入单文件和跨文件存储。
  - [x] 计算完整 piece 的 SHA-1 并与 metainfo 的 20 字节 hash 比较。
  - [x] 提供验证后写入入口，hash 不匹配时不触碰磁盘。
  - [x] 验证单文件多 piece 按索引偏移乱序写入，并能完整读回。
  - [x] 创建多文件父目录，并验证跨文件 piece 的完整写入与读回。
  - [x] 使用 `read_exact` 读取完整 piece/chunk，截断文件返回 `UnexpectedEof`。
  - [x] 单文件和跨文件写入均使用 `write_all`，避免静默短写。
- [x] 10. 串起最小可用下载流程：torrent → tracker → peer → 文件。
  - [x] 根据 torrent 总长度、标准 piece 长度和索引计算实际 piece 长度。
  - [x] 根据 metainfo 和选中索引创建实际长度、预期 hash、request 列表与组装器。
  - [x] 下载计划仅在所有 block 收齐且 SHA-1 匹配后产出完整 piece。
  - [x] 验证写入成功后原子更新 piece 标记、downloaded、left 和下载状态，拒绝重复提交。
  - [x] 使用异步流完整收发 68 字节握手，支持 TCP 分段到达并拒绝截断握手。
  - [x] 按 4 字节长度前缀异步读取完整 peer 消息，支持分段到达、截断检测和可配置长度上限。
  - [x] 使用异步流完整写出 peer 消息 frame，在短写/背压下继续发送并传递连接错误。
  - [x] 用本地 mock peer 串联握手、info hash 校验、interested 和 unchoke 状态交换。
  - [x] 向本地 mock peer 发送单个 piece 的 block requests，乱序接收、组装并校验 piece 数据。
  - [x] 用本地 mock peer 串联握手、消息、piece 下载与文件写入，并验证完成状态。
  - [x] 将 tracker 的 `PeerInfo` 地址接入异步 TCP 连接，并覆盖本地连接成功和拒绝连接。
  - [x] 将 mock tracker 实际解析出的 `PeerInfo` 直接传入 TCP 连接入口并连接本地 peer。
- [x] 11. 补齐上传、cancel、keepalive、超时、基础 choking 与统一 peer 会话。
  - [x] 等待 unchoke 和 piece block 时忽略 keepalive，并在 keepalive 后连接关闭时返回 EOF。
  - [x] 为 peer TCP 建连增加调用方可配置的超时，并返回标准 `TimedOut` I/O 错误。
  - [x] 为远端握手和 peer 消息读取增加可配置超时，keepalive 会刷新消息等待期限。
  - [x] 从已验证的本地 piece 读取 request 指定区间并生成 piece 上传响应，拒绝未验证和越界请求。
  - [x] 单次上传处理在 choking 时忽略 request，unchoke 后发送 piece 并更新 uploaded。
  - [x] 用待上传 FIFO 队列记录 request，并按完全匹配的 `(index, begin, length)` cancel 尚未发送的请求。
  - [x] 从 peer 流读取上传相关消息，更新状态并把 request/cancel 路由到待上传队列。
  - [x] unchoke 后调度并发送 FIFO 队首，成功才出队；choking 或失败时保留请求。
  - [x] 将消息读取和队首发送组成持续上传循环，peer 断开时正常结束并返回发送 block 数。
  - [x] 建立拥有 stream、PeerState 和上传队列的 `PeerSession`，由唯一 `receive_next` 读取并分发状态/request/cancel。
  - [x] 将单个活动 `PieceDownloadPlan` 接入 `PeerSession`，统一发送 request、分发 piece 并产出校验后的完整数据。
  - [x] 将上传队首写出迁入 `PeerSession`，使用会话私有 stream；本地 choke 成功写出后丢弃尚未发送的上传请求。
  - [x] 提供完成 TCP 建连和握手后直接返回 `PeerSession<TcpStream>` 的顶层入口，并校验握手 peer id 与 tracker 响应一致。
  - [x] 让顶层会话单次调度读取并分发一条入站消息，再尝试发送一个待上传请求。
  - [x] 增加持续运行的顶层会话循环；peer 正常断开时返回收包和上传 block 统计，超时等错误继续向上传递。
  - [x] 明确区分消息边界上的正常关闭与消息 frame 中途截断，只有前者会让会话循环正常退出。
  - [x] 在顶层会话中保留完成 piece 的索引，经 `FileManager` 再次校验后写盘并更新下载状态；写入失败时保留 piece。
  - [x] 将完成并成功落盘的 piece 数加入顶层会话统计，写盘失败不计数。
  - [x] 让会话按索引顺序从 `finished_pieces` 选择第一个未完成 piece，构造计划并启动下载。
  - [x] 把 peer 的 bitfield/have 可用性接入会话，只选择“peer 有且本地未完成”的 piece。
  - [x] 在一个 piece 落盘后自动选择并请求同一 peer 可提供的下一个 piece，完成或无可用 piece 时停止续选。
  - [x] peer 在活动下载期间发送 choke 时停止新请求；再次 unchoke 后仅重发缺失 block，空闲时则启动下一个可用 piece。
  - [x] 对照 BEP 03 原文审计 peer 会话边界并列出剩余协议行为。
  - [x] 本地发送 choke 成功后清空尚未写出的上传 request；写出失败时保留队列和原状态。
  - [x] 限制收到的 request block 长度不超过 BEP 03 的 16 KiB，非法请求不进入上传队列。
  - [x] 在入队边界拒绝零长度 request，使上传 block 合法范围统一为 1–16 KiB。
  - [x] 在统一会话中强制 bitfield 只能是第一条非 keepalive peer 消息。
  - [x] 让初始握手交换接受合法的“bitfield 后再 unchoke”，暂存原始 bitfield 并在配置 piece 数时校验应用。
  - [x] 根据 peer 可用且本地缺少的 piece 实时切换 interested/not interested，状态不变时不重复发送。
  - [x] 在 piece 校验并成功落盘后向 peer 发送 have；写盘失败时不宣告。
  - [x] TCP 建连入口在握手完成后立即返回，不把 peer 保持 choking 当成连接失败。
  - [x] 握手后按本地已校验 piece 状态发送 bitfield，并在没有任何 piece 时按 BEP 03 省略该消息。
  - [x] tracker 给出预期 peer id 时，在发送 bitfield/interested 前校验远端握手，不匹配则立即断开。
  - [x] 安全忽略 choke/unchoke 竞态产生的无活动下载计划 `piece`，不写盘也不中断连接。
  - [x] 活动下载期间忽略属于其他 piece 的迟到 block，同时保留当前 piece 的下载计划。
  - [x] 将合法的重复 block 作为幂等消息忽略，保留首次数据，并继续拒绝错误偏移或长度。
  - [x] 顶层建连在尚未获知 peer 可用 piece 时保持 not interested，收到 bitfield/have 后再按实际需求切换。
  - [x] 增加单-peer基础 choking 策略：peer interested 时 unchoke，not interested 时重新 choke。
  - [x] 发送侧强制 bitfield 只能作为第一条非 keepalive 消息，并继承建连阶段已发送消息的状态。
  - [x] 为已接受的入站 TCP 流完成对称握手、info hash 校验和本地 bitfield 发送，并返回远端握手身份。
  - [x] 从 `TcpListener` 接受单个入站连接，保留远端 socket 地址并升级为统一 peer 会话。
  - [x] 按候选端口顺序绑定 peer 监听器，仅在端口占用时回退到下一个候选。
  - [x] 入站连接先读取并校验远端 info hash，匹配后才回复本地握手和 bitfield。
  - [x] 将 peer 监听器实际绑定的非零端口写入 tracker announce 参数，避免宣告预设或零端口。
  - [x] 出站和入站握手均拒绝与本地相同的 peer id，避免客户端连接到自己。
  - [x] 将 tracker 成功响应的正 `interval` 转换为下一次定期 announce 延迟，拒绝失败或非法响应。
  - [x] 注入可测试的异步等待器，按上次成功 interval 等待后执行一次定期 reannounce。
  - [x] 建立 tracker 事件生命周期：started、首次完成时一次 completed、停止时 stopped，并跳过初始已完成任务的 completed。
  - [x] 定期 reannounce 使用请求副本并清空 event，避免重复发送 started/completed/stopped。
  - [x] 事件 announce 使用请求副本覆盖 event，发送后不污染基础的定期请求参数。
  - [x] 持续使用最新 interval 定期 reannounce，并在等待期间响应停止信号且不多发请求。
  - [x] 持续接受并完成入站 peer 握手，将每个会话立即交给 channel；收到停止信号后不再 accept。
  - [x] 增加共享 piece 认领表，避免多个 peer 重复选择同一 piece，并支持失败释放和完成确认。
  - [x] 将认领表接入 peer 的下载启动入口；多个会话选择不同 piece，启动失败时自动释放认领。
  - [x] 在共享认领会话中仅于 piece 校验并成功落盘后确认完成，随后发送 have 并通过认领表续选。
  - [x] 共享认领会话在断开或处理失败时释放活动 piece，使其他 peer 可以重试。
  - [x] 将共享认领会话拆成独立网络接收与短暂共享状态处理，避免未来把共享锁跨网络等待持有。
  - [x] 建立包含文件与认领表的共享下载状态，并让会话仅在处理已收到消息时持锁。
  - [x] 将 channel 交付的 peer 会话放入独立 Tokio task 并发运行，汇总每个远端的会话结果。
  - [x] 为多 peer 调度器增加正数并发上限，槽位满时等待已有会话退出后再启动排队会话。
  - [x] 为调度器和活跃会话接入统一停止信号，停止时释放活动 piece 认领并汇总退出结果。
  - [x] 用内部 channel 串联持续入站 accept 与多 peer 调度器，并由同一停止信号结束两侧。
  - [x] 用同一停止广播并发运行 tracker 定期 announce 与 peer 服务，任一侧结束时主动停止另一侧。
  - [x] 主动连接初始 tracker 响应中的 peers，将成功会话送入统一调度器，并记录单 peer 连接失败。
  - [x] 使用独立正数并发上限连接初始 tracker peers；槽位释放后启动下一项，停止时取消待连接任务。
  - [x] outbound peer 连接成功后立即通过共享 channel 交给会话调度器，不等待整个连接批次结束。
  - [x] 将统一会话 channel 改为按会话上限设置容量的有界 channel，以 backpressure 限制等待调度的已连接 peers。
  - [x] inbound/outbound 在 accept/connect 前预留 channel permit，容量满时不额外创建应用层 socket。
  - [x] 用独立的 inbound/outbound session semaphore 从建连前持有到会话结束；上限参数统一命名为 `max_inbound_sessions` 和 `max_outbound_sessions`，调度容量为两边上限之和。
- [x] 12. 用本地 mock tracker、TCP peer 和小型 metainfo fixture 完成 BEP 03 端到端下载测试。
- [x] 13. 增加 `rbittorrent <torrent-file> <download-directory>` 真实运行入口，接入原始 info hash、HTTP tracker、peer 监听和 BEP 03 生命周期。
- [x] 用 `tracing`、双输出 subscriber 和 non-blocking file appender，将结构化运行日志持久化到下载目录的 `rbittorrent.log`。
  - [x] 将 non-blocking appender guard 持有到顶层错误完成记录之后，确保启动和 tracker 失败也能落盘。
- [x] 每秒显示下载百分比、字节数、已验证 piece、上下行速度和 ETA，并将快照以 DEBUG 结构化日志持久化。
- [x] 14. 用真实 torrent 完成首次网络下载并记录 tracker/peer 兼容性问题；本地 WebTorrent fixture 已完整下载，后续生命周期已支持 completed/stopped 与恢复，公网兼容性由 BEP 23 当前 Ubuntu 实战复验。
  - [x] 本地真实 tracker 实测发现二进制随机 peer id 被部分 tracker 经 UTF-8 往返扩长；改用 `-RB0001-` 加 12 个十六进制 ASCII 字符的固定 20 字节 peer id。
  - [x] 本地 WebTorrent seeder 实测发现生产建连入口未初始化远端 piece availability；出站和入站会话现在按 torrent piece 数返回即就绪。
  - [x] 独立 HTTP tracker 与 WebTorrent TCP seeder 实战完成 1 MiB、64 pieces 下载；全部 piece 校验通过，下载文件与源文件 SHA-256 一致。

## 后续 BEP 顺序（BEP 03 完成后）

以依赖关系和学习难度安排，而非按编号机械排序：

1. BEP 20（peer id 约定）、BEP 23（紧凑 peer 列表）
2. BEP 12（多 tracker）、BEP 15（UDP tracker）
3. BEP 10（扩展协议）、BEP 9（metadata/magnet）、BEP 11（PEX）、BEP 53（选择文件）
4. BEP 5（DHT）、BEP 32（DHT IPv6）
5. BEP 7（tracker IPv6）、BEP 14（本地发现）
6. BEP 27（私有 torrent）、BEP 47（padding/属性）
7. BEP 29（uTP）

## BEP 20：Peer ID 约定

- [x] 本地生成固定 20 字节的 Azureus 风格 `-RB0001-xxxxxxxxxxxx` peer id。
- [x] 解析 Azureus 风格 `-XXdddd-` 前缀，保留两字节客户端代码和四字节版本字段，并拒绝错误分隔符或非数字版本。
- [x] 未知或历史 peer id 格式安全返回未识别，不影响握手和下载；暂不实现低收益的完整历史客户端格式表。

## BEP 23：Tracker 紧凑 Peer 列表

- [x] 按每项 6 字节、大端序解析 IPv4 地址和端口，拒绝非 6 倍数长度及零端口。
- [x] 用可选 peer id 统一 compact peers 与 BEP 03 普通字典列表；compact 出站连接使用真实远端握手 id，并继续拒绝连接到自己。
- [x] 在 announce 请求中声明 advisory 的 `compact=1`，并用 mock tracker 覆盖完整 compact 请求与响应流程，同时保留普通列表支持。
- [x] 用本地真实 `bittorrent-tracker` 和 WebTorrent seeder 完成 compact announce/response 实战：下载 1 MiB、64 pieces，输出文件与源文件 SHA-256 一致。
- [x] 将入站握手错误限制在单个 socket 内：错误 peer 被记录并丢弃，监听循环继续接受后续连接；解决本地 tracker 返回下载器自身时全局 fatal 的问题。
- [x] 用公网 tracker 完成 BEP 23 实战：2026-08-23 重新验证 Ubuntu 官方 HTTPS tracker，TLS 已恢复；过期的 24.04 beta torrent被 tracker 正确拒绝，改用官方当前 `ubuntu-24.04.4-desktop-amd64.iso.torrent` 后，`https://torrent.ubuntu.com/announce` 返回 1 个 compact IPv4 peer。正式 CLI 连接 `203.0.113.35:6900`，处理 35 条 peer 消息并下载、SHA-1 验证 2 个 256 KiB pieces，共 524,288 字节；Ctrl-C 后停止状态正确落盘。测试产物位于独立临时目录，验证后已删除。

## BEP 12：多 Tracker 元数据扩展

- [x] 解析 `announce-list` 的 list-of-lists 字节布局，保留 tier 和 URL 顺序，并拒绝错误嵌套类型及非 UTF-8 URL。
- [x] 将可选 `announce-list` 接入 `Metainfo` 的解析与编码，字段缺失时保持 BEP 03 torrent 的兼容性。
- [x] 生成 tracker tiers：`announce-list` 存在时忽略顶层 `announce`，缺失时将 `announce` 包装为单 tracker、单 tier；下载入口暂取第一个候选。
- [x] 生成候选 tiers 时独立随机打乱每个 tier，并通过注入固定种子随机源稳定测试 tracker 不丢失、不跨 tier。
- [x] 首次 announce 按 tier 和 tier 内当前顺序依次尝试，网络错误或 failure response 后继续，首个成功响应停止 fallback。
- [x] 首次 announce 成功后将对应 tracker 移到所在 tier 首位，同时保持其他 tracker 和 tier 的相对顺序。
- [x] 将首次 announce 已提升的 tiers 移交周期循环；每次 reannounce 重新执行 fallback，并在后续周期优先使用最新成功 tracker。
- [x] 按 tracker URL 分别记录成功的 `started` 状态；周期 fallback 切换到新 tracker 时发送一次 `started`，以后不重复。
- [x] 关闭周期 tracker 服务时，仅向已成功 `started` 的 tracker 候选发送一次 `stopped` fallback；失败记录日志但不覆盖正常关闭结果。
- [x] 提供 `completed` announce 入口：仅使用已成功 `started` 的 tracker tiers，并强制发送 `event=completed&left=0`。
- [x] peer 在最后一个 piece 校验并持久化、`left` 变为 0 后通过 watch 信号即时唤醒 tracker；每个下载生命周期只发送一次 `completed`，初始完整文件跳过。
- [x] watch 状态携带真实 `downloaded/uploaded/left`，普通周期、`completed` 和 `stopped` announce 使用最新统计；不假设 `downloaded + left` 等于 torrent 总大小。
- [x] 用完整 bencode metainfo 和 mock HTTP 客户端集成覆盖跨 tier fallback、逐 URL `started`、compact 响应解析及成功 tracker 状态；同 tier 和提升细节由单元测试覆盖。
- [x] 用本地离线第一 tier、真实 `bittorrent-tracker` 第二 tier 和 WebTorrent seeder 完成故障转移实战；1 MiB/64 pieces 下载、SHA-256、`started → completed → stopped` 均通过。

## BEP 15：UDP Tracker 协议

- [x] 编码和解析 16 字节 connect request：校验 magic protocol ID、connect action 和大端 transaction ID，并允许未来扩展尾部。
- [x] 解析 connect response，校验最小长度、action 和 transaction ID，取得大端 connection ID，并允许未来扩展尾部。
- [x] 编码固定 98 字节的 IPv4 announce request，包括事件编号、`num_want=-1` 和全部大端字段。
- [x] 解析 IPv4 compact announce response：校验 action、transaction ID、20 字节头和 6 字节 peer 记录，并拒绝零端口。
- [x] 解析 action 为 3 的 error response：校验 8 字节头、transaction ID 和 UTF-8 错误消息。
- [x] 抽象 `UdpTrackerTransport` 并实现一次 IPv4 `send_to`/`recv_from` 数据报交换，校验响应来源；使用本机 mock UDP tracker 覆盖。
- [x] 使用可注入 transport 完成单次 connect 请求/响应流程，按 action 分派成功或 tracker error，并返回 connection ID。
- [x] 使用已有 connection ID 和可注入 transport 完成单次 announce 请求/响应流程，按 action 分派成功或 tracker error。
- [x] 实现 `15 × 2^n` 秒的纯重传等待时间计算，覆盖并限制 BEP 15 规定的 `n=0..8`。
- [x] 抽象可注入的 UDP 超时执行器；真实实现使用 `tokio::time::timeout`，mock 可立即完成或超时并记录等待时长。
- [x] connect 超时后以相同 transaction ID 和请求按 `n=0..8` 重传；收到响应或非超时错误时立即结束。
- [x] announce 超时后以相同 connection ID、transaction ID 和 98 字节请求按 `n=0..8` 重传。
- [x] 用取得时刻管理 connection ID 的一分钟客户端有效期；未满 60 秒可用，恰好 60 秒即过期，并拒绝倒退时间。
- [x] 抽象 `UdpTrackerClock`；真实实现读取单调时钟，测试可注入固定 `Instant` 模拟有效或过期。
- [x] `UdpTrackerClient` 保存可选 connection ID；announce 前返回未过期值，缺失或过期时返回 `None` 并清空缓存。
- [x] 客户端确保 connection ID 可用：有效缓存零网络请求复用，缺失或过期时执行带重传的 connect 并保存新值。
- [x] 客户端完整 announce 入口先确保 connection ID，再覆盖请求中的 ID 并执行带重传 announce；有效缓存跳过 connect。
- [x] 解析带显式端口的 `udp://IPv4:port/...` tracker URL；校验 scheme、用户信息、IPv4 和非零端口，路径不参与 socket 地址。
- [x] 抽象 DNS 解析，将 `udp://domain:port/...` 解析为首个 IPv4 socket 地址；字面量绕过 DNS，IPv6-only 结果拒绝。
- [x] 将 UDP announce 成功响应转换为统一 `TrackerResponse`：interval 和 peers 保留，compact peer ID 为 `None`。
- [x] tracker manager 纯函数将 `http/https` 识别为 HTTP、`udp` 识别为 UDP，并拒绝未知 scheme。
- [x] 将现有 HTTP URL 参数、GET、bencode 和响应解析提取为 `request_http()`；`request()` 暂时保持委托且行为不变。
- [x] 将通用 `TrackerRequestParam` 转为 UDP announce request；复制原始字节与统计，映射可选 IPv4，补充 connection/transaction/key/num_want。
- [x] 抽象 transaction ID/key 生成器；真实实现使用随机 `u32`，测试可注入两个独立 transaction ID 和固定 key。
- [x] 可注入 `request_udp()` 适配器完成地址解析、ID/key 生成、通用请求映射、客户端 announce 和统一响应转换。
- [x] `DefaultUdpTrackerClient` 组合真实 Tokio transport/timeout/DNS、系统时钟、随机 ID 及单 tracker connection ID 缓存。
- [x] tracker manager 按完整 tracker URL 缓存独立 UDP 客户端；同 URL 复用，不同 URL 隔离，网络期间不持有全局 map 锁。
- [x] 明确 tracker client 所有权：共享无协议状态的私有 `http_client`，每个完整 UDP tracker URL 独立维护 client 和 connection ID。
- [x] 将同时调度 inbound/outbound session 的内部入口命名为 `run_peer_service`，避免旧名误导为只处理 inbound。
- [x] 将统一 peer 服务返回类型命名为 `PeerServiceResult`，反映结果包含 inbound 和 outbound session。
- [x] tracker manager `request()` 按 URL scheme 分派 HTTP/HTTPS 或 UDP，并用本机 mock UDP tracker 验证真实 connect → announce 链。
- [x] BEP 12 混合 tier 从 HTTP 网络错误故障转移到本机 UDP tracker；UDP 收到 started，成功 URL 提升并记录 started 状态。
- [x] 用本机 UDP tracker 返回 IPv4 compact peer，串联 TCP 握手、piece 请求、哈希校验和文件落盘，完成真实下载集成测试；同时覆盖 UDP peer 不携带 peer id。
- [x] 将 `udp://` tracker 接入 BEP 12 tiers 与生命周期状态：本机 UDP tracker 精确收到 `started → completed → stopped`，后两个事件携带最新 downloaded/left/uploaded 统计。
- [x] 使用本地真实 `bittorrent-tracker` UDP 服务和 WebTorrent seeder 完成 1 MiB/64 pieces 下载实战；tracker 收到 `started → completed → stopped`，输出与源文件 SHA-256 均为 `40614ae33698d083e941b628ff1d436cbb32f8eadcde0d3fb9549471504ad14f`。

## BEP 10：扩展协议

- [x] 为标准握手提供扩展协议能力位 API：检查或设置 `reserved[5] & 0x10`，启用时不覆盖其他 reserved bits，并通过编码/解码往返保留。
- [x] 生产标准握手声明 BEP 10 支持；仅在远端也设置能力位时发送本地空 `m` 扩展握手，旧 peer 不接收 message id 20，并允许远端扩展握手先于 bitfield。
- [x] 编码和解析 message id 20 的 extended message 外层帧：长度包含 message id、extension id 和原始 payload，并拒绝缺少 extension id 的帧。
- [x] 编码和解析 extended message id 0 的 bencode 扩展握手核心 `m` 字典：名称保留原始字节、ID 限制为 `0..=255`，允许缺少 `m`、忽略未知顶层字段并拒绝错误类型。
- [x] 每个 `PeerSession` 独立保存远端扩展名称到消息 ID 的映射；重复握手增量新增/替换非零 ID、用零禁用，并保留未提及的已有映射。
- [x] 与本地真实 WebTorrent peer 完成 BEP 10 实战：解析含两个有效映射的远端扩展握手，随后完成 1 MiB/64 pieces 下载；输出与源文件 SHA-256 均为 `40614ae33698d083e941b628ff1d436cbb32f8eadcde0d3fb9549471504ad14f`。

## BEP 9：Peer Metadata 与 Magnet

- [x] 解析 v1 magnet 必填 exact topic：从可重复 `xt` 中查找 `urn:btih:`，将 40 位十六进制值解码为原始 20 字节 info hash，并拒绝错误 scheme、缺失、长度或字符。
- [x] 支持历史 magnet 使用的 32 字符 base32 btih：大小写不敏感，按 `A-Z,2-7` 将 160 bit 解码为原始 20 字节，并拒绝 padding 或非法字符。
- [x] 解析可选显示名 `dn`、按出现顺序保留重复 tracker `tr`，并将重复 `x.pe` 校验/拆分为 hostname、IPv4 或 `[IPv6]` 与非零端口。
- [x] 扩展 BEP 10 握手模型以编码/解析可选顶层 `metadata_size`；出现时必须是可表示为 bencode 整数的正 `u64`，缺省表示 peer 尚未提供 metadata 大小。
- [x] 生产扩展握手声明本地 `ut_metadata=1` 接收 ID；该 ID 只用于接收，对外发送 request 仍使用远端独立声明的映射。
- [x] 每个 peer session 保存远端 `metadata_size`；增量握手省略该字段时保留原值，并拒绝同一会话声明不同大小。
- [x] peer session 使用远端声明的 `ut_metadata` ID 发送指定 piece 的 request，并根据远端 `metadata_size` 拒绝越界索引。
- [x] peer session 按规划器依次发送全部 metadata requests；不预分配消息列表，并逐次等待异步写入形成 backpressure。
- [x] peer session 等待本地 `ut_metadata` ID 上的 data/reject，跳过交错的无关 peer 消息，并将 data 交给 metadata 收集器。
- [x] 组合批量 request、响应收集、原始字节拼装和 SHA-1 校验，形成完整的单 peer metadata 下载循环。
- [x] 将验证后的原始 info 字典解析为现有 `MetainfoContent`，并将 magnet `tr` 按出现顺序转换为 tracker tiers。
- [x] 将 magnet `x.pe` 与 tracker peers 合并为统一候选列表；显式 peers 优先，按 `(host, port)` 去重，并保留 tracker 提供的 peer id。
- [x] 使用 magnet info hash、peer id 和监听端口向 `tr` 发出 started announce；总大小未知时以 `left=1` 表示仍需下载，并保留 tracker lifecycle 状态。
- [x] 连接单个候选 peer，等待 `ut_metadata`/`metadata_size` 后下载并校验 metadata；在未知 piece 数阶段延迟处理提前到达的 Bitfield/Have。
- [x] 按候选顺序串行获取 metadata；单个 peer 失败后继续下一个，成功即返回，全部失败时汇总各地址的错误原因。
- [x] 在独立 `magnet_bootstrap` 模块组合 tracker announce、`x.pe`、peer failover、metadata 校验和 `Metainfo` 转换；tracker 失败时可回退显式 peer。
- [x] CLI 识别 `.torrent` 路径或 magnet URI，并将带 `tr` 的 magnet bootstrap 结果接入现有文件下载生命周期。
- [x] 新增无 tracker 的静态 peer 生命周期入口，复用 peer 服务和文件校验，同时不创建伪 tracker 响应或周期 announce。
- [x] CLI 根据 bootstrap 结果选择 tracker 生命周期或仅 `x.pe` 的静态 peer 生命周期，并统一后续进度和错误输出。
- [x] CLI 级本地集成测试验证仅 `x.pe` 的 magnet：真实进程先获取 metadata，再重连同一 mock peer 下载并校验文件。
- [x] magnet bootstrap 在校验 info hash 后保留原始 `info` 字典字节，不通过解析/重编码重建 metadata，为后续声明大小和上传 metadata 做准备。
- [x] 拥有且校验过完整 metadata 时，在 inbound/outbound 生产扩展握手中同时声明原始 `info` 字节长度；未持有 metadata 时省略 `metadata_size`。
- [x] 根据远端 metadata request 从已验证的原始 `info` 字节切出对应 16 KiB block；无 metadata、空 metadata 或 piece 越界时生成同 piece 的 reject。
- [x] PeerSession 处理发往本地 `ut_metadata` ID 的 request，并使用远端握手声明的独立 extension ID 发回 data/reject。
- [x] 将校验后的原始 metadata 以 `Arc<[u8]>` 只读共享给生产 peer sessions；主消息循环自动处理 metadata request，且握手大小与实际响应来自同一份字节。
- [x] 新增以 info hash 为文件名的原始 metadata 本地缓存；写入前和读取后均重新校验 SHA-1，并拒绝损坏或不匹配的缓存。

### 断点续传与 peer 恢复

- [x] 将 metadata 二进制缓存纳入 `FileManager` 的统一持久化接口；保留原始字节文件，避免 JSON 解码/重编码改变 info hash。
- [x] magnet 启动时先读取并校验 metadata 缓存；命中后跳过 metadata peer 下载，未命中时正常下载并立即写入缓存。
- [x] 定义按 info hash 隔离的 peer 缓存状态，保存 peer 地址、来源和最后成功时间；加载时拒绝非法地址并按 `(IP, port)` 去重。
- [x] `FileManager` 保存 peer 缓存前统一校验并去重，使用临时文件加 rename 原子替换 JSON；无效新数据不会覆盖已有缓存。
- [x] magnet bootstrap 将 tracker 与数值 IP `x.pe` 发现的 peers 合并进缓存；hostname 仍可用于当次 metadata 获取，但在生产连接器支持解析前不写恢复缓存。
- [x] `FileManager` 可原子记录成功连接，补齐已有 peer id、保留来源并只推进较新的成功时间；未知 peer 以 `successful_connection` 来源新增。
- [x] outbound 连接任务将握手确认的 peer 返回父调度器，由父循环串行持久化 peer id 与最后成功时间，避免并发读改写覆盖。
- [x] magnet 恢复时按“缓存 peer、当前 `x.pe`、tracker peer”排序并去重；tracker 暂时失败时可用缓存/显式 peer 继续，成功时也将合并候选交给首次下载生命周期。
- [x] peer session 调度器通过 watch channel 发布实时活跃任务数，在启动、结束和 shutdown 清理后更新；容量判断不使用缓存或候选 peer 数。
- [x] 订阅活跃 session 数；低于目标并发数时向 tracker 重新查询并补充候选 peers。
- [x] 单次 tracker 补充查询仅在活跃 session 数低于目标时执行；已启动 tracker 使用普通 announce，不重复发送 Started，并返回独立 peer 批次。
- [x] tracker 补充 watcher 订阅活跃 session 数变化，跌破目标时顺序执行查询并通过 channel 发布 peer 批次；同一 watcher 最多一个请求 in-flight。
- [x] outbound 批次消费者持续处理初始与 tracker 补充 peers，并维护本次运行已尝试地址集合，避免跨批次重复连接。
- [x] tracker 生命周期并行运行周期 announce、活跃数补充 watcher 和 outbound 批次消费者，错误或 shutdown 统一收敛。
- [x] 为补充查询增加 30 秒最小间隔和单次 in-flight 限制；活跃数下降与定时检查共享限流，初始 peers 全失败且计数保持 0 时也能补充查询。
- [x] CLI 启动时加载 `FileManager.files.json`（不存在视为空），按 info hash 恢复已有 `FileItem` 或登记新任务；任务表创建状态目录并使用临时文件原子替换。
- [x] 恢复已有 `FileItem` 时校验 info 内容、下载目录、总大小、piece 位图长度、finished/verified 一致性，并由 verified pieces 校验 `left`；不要求 tracker 统计 `downloaded + left = total_size`。
- [x] 每个 piece 通过 SHA-1、写入文件并更新内存状态后，原子持久化最新 `finished_pieces`、`verified_pieces`、`downloaded` 和 `left`；普通消息和上传不触发任务快照。
- [x] `FileManager::save_file_state` 可原子更新单个任务的全局 manifest 与任务旁状态文件，并保留 manifest 中其他任务。
- [x] 重启集成测试：第一次只完成部分 pieces 并保存 metadata/peer/下载状态，第二次不重复下载已验证 pieces，并可先用缓存 peer 继续。
- [x] 使用 `tools/bep03-lab` 的真实 HTTP tracker 与 WebTorrent seeder 完成两次启动实战：第一次在 1/64 pieces（16 KiB）时停止，第二次仅提供 `xt`，命中 metadata/peer 缓存并只下载剩余 63 pieces；最终 1 MiB 文件 SHA-256 为 `40614ae33698d083e941b628ff1d436cbb32f8eadcde0d3fb9549471504ad14f`，与源文件一致。
- [x] 编码和解析不带尾随数据的 metadata request/reject：使用 peer 分配的 extension ID，校验非负 `u32` piece，并按规范忽略未知 msg_type。
- [x] 编码和解析 metadata data：解析 bencode 字典前缀，并将其后字节原样保留为 metadata block；校验 `total_size` 为正整数。
- [x] 校验 metadata data 分块边界：每个普通块必须为 16 KiB，最后一块必须等于剩余长度，且 `piece` 不能超出 `total_size`。
- [x] 根据 `metadata_size` 计算 piece 数量并按序生成 request；规划器只保存下一个 piece 下标，不预先分配请求列表。
- [x] 按 piece 索引乱序收集 metadata data，忽略内容相同的重复块、拒绝冲突块，并在全部到齐后按序拼装原始字节。
- [x] 直接对拼装出的原始 info 字典字节计算 SHA-1，并与 magnet info hash 比较；不经过 bencode 解码/重编码。
- [x] 从 magnet tracker/peer 发现开始取得 metadata，再进入现有 torrent 下载生命周期。
- [x] 与局域网真实 peer `192.0.2.214:6881` 完成 magnet 实战：取得 124,117 字节 metadata，解析总大小 1,624,159,974 字节/6,196 pieces，并下载校验 3 个 256 KiB pieces（786,432 字节）；当前吞吐约 20–25 秒/piece，留待后续定位。
- [x] 为实战吞吐诊断增加 choke/unchoke、每个 block 到达、piece 请求启动及 hash 校验落盘的 debug 时间线。
- [x] CLI 级本地 HTTP tracker 集成测试验证 magnet `started` announce 使用 `left=1`、解析 compact peer，并完成 metadata 与文件下载。

## BEP 11：Peer Exchange

状态：已完成；单元、生命周期、本地 TCP mock 和 `tools/bep11-lab` wire 实战均已验证。

- [x] 编码和解析 `ut_pex` payload 的 IPv4 `added`、`added.f` 与 `dropped` 字段：联系人使用 6 字节 compact IPv4/大端端口布局，flags 与 added 联系人一一对应，并拒绝错误长度与零端口。
- [x] 扩展 `ut_pex` payload 支持 IPv6 `added6`、`added6.f` 与 `dropped6`：联系人使用 18 字节 compact IPv6/大端端口布局，解析后不保留 wire 中不存在的 flowinfo/scope id。
- [x] 编码前和解析后统一校验 PEX 消息约束：各地址族的 added/dropped 不得重复或相互重叠，非初始消息的 IPv4/IPv6 added 与 dropped 分别合计不超过 50 项。
- [x] inbound 与 outbound 生产扩展握手声明本地 `ut_pex=2` 接收 ID，同时保留 `ut_metadata=1`；发送 PEX 时仍使用远端独立声明的 ID。
- [x] `PeerSession` 解析本地 `ut_pex` ID 上的消息，按 session 独立记录首条/后续消息约束，并将已验证的 PEX 结果排队供上层取走；暂不连接其中的地址。
- [x] 共享 session 循环仅将 PEX added/added6 转换为无 peer id 的候选批次，忽略 dropped；tracker 生命周期将批次接入现有 outbound 消费者，复用运行期去重、并发限制和失败处理。
- [x] 静态 peer 生命周期改为持续消费初始与 PEX 候选批次；本地双 peer 测试验证无 tracker 场景可连接由首个 peer 引荐的第二个 peer。
- [x] 每个 PEX 来源 session 按 IP 去重候选：同一消息或后续消息中相同 IP 的不同端口仅保留首次出现项，避免单个恶意来源放大连接尝试。
- [x] outbound 批次入口排除下载器自身监听地址：具体绑定只排除完全相同地址，通配绑定额外排除同地址族、同端口的 loopback，不因远端复用常见端口而误删。
- [x] 实现待发送 PEX 事件队列：跟踪已公告、待 added 与待 dropped 联系人，抵消发送前的瞬时连接变化，并将非初始更新按 added/dropped 各 50 项分批。
- [x] PEX 事件队列使用 `prepare`/`commit` 两阶段发送：网络写入前只生成可重试快照，成功写出后才更新已公告状态，避免写失败丢失联系人变化。
- [x] `PeerSession` 使用远端声明的 `ut_pex` ID 发送事件队列，并用可注入时刻限制后续消息至少间隔 60 秒；无远端能力、频率未到或写入失败时均保留事件。
- [x] session 调度器广播已完成握手连接的 connected/disconnected 事件；各 session 排除自身、维护独立 PEX 队列，本地暂停时钟的双 session 测试验证后建立的连接进入 `added`，断开后第 59 秒不发送、第 60 秒进入 `dropped`。
- [x] 增加 `tools/bep11-lab/pex-probe.mjs` 实战探针；与真实运行的 rbittorrent 建立两个 TCP/BEP 10 连接，确认第一个连接在探针声明的 `ut_pex=9` 上收到第二个连接声明的监听端口，而非临时 TCP 源端口。
- [x] BEP 10 扩展握手支持可选 `p` 监听端口的编码、解析和 `1..=65535` 校验；`PeerSession` 保存远端声明，增量握手缺少 `p` 时保留原值。
- [x] 修正入站 peer 的 PEX 地址：torrent 级注册表仅在取得 BEP 10 `p` 后使用远端 IP 与监听端口注册并广播；没有 `p` 时不传播临时源端口。outbound peer 继续使用已验证的连接目标地址。
- [x] PEX 注册表保存并传播连接 flags：outbound 联系人在 `added.f` 设置 `0x10`，inbound 保持 `0`；实时 connected 事件和新 session 初始快照均保留该标志。
- [x] 同一 session 的增量扩展握手允许重复相同 `p`，但拒绝中途改变监听端口；错误退出仍使用原地址注销，避免注册表遗留幽灵联系人。
- [x] 生产 inbound 握手从已绑定 listener 读取实际端口，并在发给远端的 BEP 10 扩展握手中声明 `p`，使主动连接本客户端的 peer 能传播可连接地址。
- [x] 生产 outbound connector 同样将实际 `local_listener.port()` 写入 BEP 10 `p`；本地 mock peer 的 wire 测试同时验证 metadata_size、扩展映射与监听端口。

## BEP 53：Magnet 文件选择

状态：已完成；语法、piece 映射、调度统计、追加选择和 CLI 级两次启动集成测试均已验证。

- [x] 解析可选且不可重复的 `so` 参数：支持零基文件索引和闭区间（如 `0,2,4,6-8`），拒绝空项、非整数、倒序区间及多重连字符；解析阶段保留区间而不展开，避免超大范围造成不必要分配。
- [x] 在取得 metadata 后校验所选文件索引，并按文件在拼接字节流中的范围生成 piece 选择位图；文件边界落在 piece 内时下载所有相交 pieces，未提供 `so` 时选择全部 pieces。
- [x] 将 piece 选择位图持久化到任务状态并接入兴趣判断和 piece 领取，使未选择的 pieces 不会被请求；旧任务缺少该字段时兼容迁移为全选。
- [x] 按选中 pieces 的实际完整字节数计算 `left`、完成状态和进度；边界 piece 附带字节纳入任务量，已验证但未选择的 pieces 不计入选择进度。
- [x] 对已存在任务以逐 piece OR 合并新增选择，不取消旧选择；新增项直接进入当前唯一的普通下载队列，并原子更新 manifest 与任务旁状态文件。
- [x] 用本地多文件 magnet metadata 和 TCP peer 完成 CLI 级两次启动测试：首次 `so=0` 只请求并落盘 piece/file 0，第二次从缓存恢复并以 `so=1` 追加选择，只请求剩余 piece/file 1。

## 多 Torrent 并发下载

状态：已完成；该能力面向后续 Web 服务，CLI 保持一次只传一个 torrent。

- [x] 建立 `web/` React/TypeScript 前端最小闭环：产品化 Overview 页面调用 `/api/v1/health` 并展示 checking/online/offline，提供手动重试和 `aria-live` 状态通知；health client 只有在 2xx 且 JSON 严格为 `status: "ok"` 时判定在线，请求失败与错误 payload 均降级为离线。Vite/Vinext 开发端固定使用 `127.0.0.1:5173` 并代理 `/api` 到 service 的 3000 端口，避免 CORS；Vitest 独立配置覆盖在线、错误 payload 和连接失败。
- [x] 增加 Web Torrent 列表：`GET /api/v1/torrents` 响应先通过运行时字段、状态和非负数值校验，再展示任务名、状态、进度及上下行速度；loading、空列表、请求/响应错误均有独立可访问状态和手动刷新。进度只由 `totalBytes/leftBytes` 推导并夹紧异常 left，零字节 completed 任务显示 100%；Vitest 覆盖正常列表、错误 HTTP、畸形 payload、累计下载超总量和零字节边界。
- [x] 增加 Web 添加任务表单：接受 magnet、HTTP URL 或 service 可读的 `.torrent` 路径，前端 trim 后只向 `POST /api/v1/torrents` 发送 `{source}`，不开放服务端下载目录；201 响应严格校验非空任务 ID，结构化服务错误优先展示，异常错误响应使用稳定回退文案。成功后清空输入并重新加载 Torrent 列表；Vitest 覆盖正常请求、空白本地拦截、422 错误与畸形成功响应。
- [x] 增加 Web 任务状态自动刷新：列表存在 running/stopping 任务时，在每次请求完成后等待 2 秒再读取下一份快照，避免 `setInterval` 在慢请求下产生重叠；短暂请求错误进入错误态但继续恢复轮询，组件卸载会清理 timer。空列表及 stopped/completed/failed 全终态列表不轮询，手动刷新可重新启动检测；界面用 `Live · 2s` 明示活动状态，Vitest 覆盖活动与全终态判定边界。
- [x] 增加 Web 按需任务详情：点击列表行的 Details 才调用 `GET /api/v1/torrents/{id}`，task ID 按单个 URL segment 编码，并复用列表的 `TorrentSummary` 运行时校验；展开区显示精确总大小、剩余量及累计下载/上传流量，明确区分累计流量与完成进度。详情 loading、关闭和错误均保持在对应任务行内，不随列表轮询产生 N+1 请求；Vitest 覆盖 ID 编码、正常详情、404、畸形响应和字节格式化。
- [x] 扩展任务详情的开始时间：`TorrentTaskManager` 在任务成功登记进内存表时记录 Unix 秒 `started_at`，`get/list` 复制该标量后释放任务表锁，再等待共享下载状态；列表 DTO 保持紧凑，只有 `GET /api/v1/torrents/{id}` 的 `TorrentDetail` 通过 camelCase `startedAt` 返回。Web 详情严格校验安全整数并按浏览器本地时区展示；manager、service 与前端测试分别覆盖记录范围、JSON 字段和字段缺失拒绝。
- [x] 扩展任务详情的实际下载位置：manager 快照在持有单任务共享状态锁时，用既有 `FileItem.dir_path` 与经过元数据校验的 torrent name 组合 `download_path`；高频列表 DTO 继续忽略它，详情 DTO 以只读 `downloadPath` 返回，Web 要求非空字符串并在独立整行中安全换行展示。单文件路径指向目标文件，多文件路径指向 torrent 根目录；该功能不允许请求覆盖 service 统一下载目录。manager、service 和前端测试覆盖路径组合、JSON 输出及缺失字段拒绝。
- [x] 扩展任务详情的来源类型：`TorrentTaskSourceType` 以稳定 snake_case 枚举表示 magnet/http/torrent_file/unknown；`start_torrent` 在 source 移入异步准备流程前按解析后的 URL scheme 分类，低层 `start` 和缺失原始 source 的 `start_prepared` 保持 unknown。该 Copy 标量随 started_at 一起存入任务表和快照，只由详情 DTO 暴露；Web 严格拒绝枚举外值并显示友好名称。纯分类、低层 unknown、service 本地 torrent 生产路径及前端非法值均有测试。
- [x] 扩展任务详情的 piece 校验进度：manager 在单任务共享状态锁内，对 `selected_pieces` 计数，并只统计同时 selected 且 verified 的项，输出 `verifiedPieces/selectedPieces`；未选择但已验证的 piece 不计入用户下载进度。Web 详情校验两个值均为非负安全整数且 verified 不超过 selected，再显示 `x / y`。现有 peer 活跃计数仅由 v1/v2 runner 的局部 watch 通道维护，本步不复制第二套计数器，待未来建立统一共享会话快照后再暴露。
- [x] 增加 Web ETA：使用每次列表快照的 `leftBytes` 除以 `downloadBytesPerSecond` 并向上取整，随既有 2 秒轮询更新；剩余为零显示 Done，仍有数据但速度为零显示 `—`，不产生 Infinity/NaN。格式按秒、分秒、时分、天时使用最多两个单位，避免高频变化造成长文案抖动；Vitest 覆盖完成、除零、向上取整和跨天格式。
- [x] 增加 Web 全局传输汇总：从已校验的同一列表快照派生 All tasks、Active、Total down 和 Total up，不新增 endpoint 或请求。总任务数包含终态历史项；active 及上下行合计只累计 running/stopping，忽略终态任务可能残留的最后一次速度。空列表稳定显示四个零值，随既有轮询同步更新；Vitest 覆盖空列表、混合状态和终态速度排除。
- [x] 增加 Web 任务状态筛选：All 保留完整顺序，Active 合并 running/stopping，Stopped、Completed 与 Failed 独立匹配。筛选只作用于渲染数组，全局汇总和 `hasLiveTorrents` 继续基于完整快照，因此查看终态分类时不会意外停止后台活动任务轮询。无匹配结果显示独立空状态，按钮使用 `aria-pressed` 表达当前选择；Vitest 覆盖全部五类归组。
- [x] 增加 Web 本地任务搜索：查询先 trim 并统一小写，再对任务 name 或完整 ID 做包含匹配；文本条件与 All/Active/Completed/Failed 状态条件组合，但不修改源数组、全局统计或轮询判定，也不新增网络请求。搜索框具有可访问 label，移动端占满可用宽度；Vitest 覆盖空白规范化、名称大小写、ID 和状态组合无结果。
- [x] 增加 Web 可见任务排序：Service order 保留 API 顺序但仍复制数组，Name 按名称升序，Progress 与 Download speed 按数值降序，同值均以任务 ID 打破平局，保证轮询后顺序确定。排序位于状态筛选和文本搜索之后，只作用于最终可见集合，不修改 React 状态、全局汇总或轮询源数据；原数组不变及四种顺序均有 Vitest 覆盖。
- [x] 增加 Web 停止任务操作：只有 running 任务显示可用 Stop 按钮，task ID 经 `encodeURIComponent` 后作为单个 path segment 调用 `POST /api/v1/torrents/{id}/stop`；请求中按钮进入 stopping 状态以阻止重复提交，204 后重新加载列表，404/409/500 结构化消息在任务行内展示，非 JSON 错误使用稳定回退文案。Vitest 覆盖 URL 编码、204、409、500 非 JSON 与空 ID 本地拦截。
- [x] 增加终态任务记录移除：`DELETE /api/v1/torrents/{id}` 只删除 `TorrentTaskManager` 中 stopped/completed/failed 的内存记录，不删除下载文件或恢复数据；running/stopping 在同一任务表锁内被拒绝并返回结构化 409 `task_active`，未知 ID 返回既有 404。Web 只为终态行显示 Remove，第一次点击进入 Confirm，第二次才发送请求，成功后刷新列表；manager、路由、错误映射及 Web client 测试覆盖成功与活动任务冲突。
- [x] 增加进程内终态任务重启：manager 为 service 创建的任务私下保留原始 source，`POST /api/v1/torrents/{id}/restart` 对 stopped/completed/failed 重新执行统一 prepare/start 流程并复用既有恢复清单；source 不进入快照或 API。running/stopping 返回 409 `task_active`，低层无 source 任务返回 409 `task_source_unavailable`，重新准备失败返回 422。Web 终态行显示 Restart，请求期间阻止重复提交并在成功后刷新列表。
- [x] 增加 service 优雅退出：Ctrl-C 后先让 `TorrentTaskManager::stop_all` 对全部 running 任务逐个执行与单任务 Stop 相同的 checkpoint 和 shutdown 流程，再等待 running/stopping 全部进入终态后关闭 HTTP server；任务自然完成造成的 `NotRunning` 竞态视为成功。等待使用 10 ms 异步休眠且由入口设置 15 秒上限，避免忙等或永久阻塞退出；超时及真实停止错误写入标准错误流。
- [x] 提取 service 启动配置：`rbittorrent-service [--listen <loopback-IP:port>] [--download-directory <PATH>]`，默认保持 `127.0.0.1:3000` 与当前目录的 `download/`。监听值使用 `SocketAddr` 类型解析，并在尚无认证时拒绝所有非 loopback 地址；IPv4/IPv6 loopback 均可显式配置。缺失值、空下载目录、重复选项和未知参数在 bind 前返回非零退出，解析测试覆盖默认、覆盖与安全错误边界。
- [x] 在 service bind 前准备统一下载目录：不存在时递归创建，再通过 `canonicalize` 转为绝对路径后注入 `AppState`，使详情中的下载位置保持稳定且不依赖后续工作目录。创建、权限或路径类型错误会让进程立即非零退出，不延迟到首次添加任务；测试覆盖嵌套目录创建和普通文件冲突。
- [x] 增加只读 service 设置查询：`GET /api/v1/settings` 从 `AppState` 返回规范化后的 `downloadDirectory`，不接受写入也不暴露其他进程配置。Web 在 health 确认 online 后读取并显示下载根目录；设置请求失败不把健康的 service 误判为 offline。Service 路由测试覆盖 JSON，前端运行时校验覆盖正常、空路径和错误 HTTP。
- [x] 增加浏览器 torrent 文件上传后端：`POST /api/v1/torrents/upload` 接收最大 4 MiB 的原始 metainfo body，不引入 multipart；空内容或不能严格解析的 torrent 返回 400 `invalid_torrent_file`。合法内容按完整文件 SHA-256 命名并保存到统一下载根下的 `.rbittorrent/uploads/`，再把该受管路径交给既有 `TorrentTaskManager::start_torrent`，因此恢复、并发和错误生命周期不复制。路由测试覆盖拒绝空 body，以及真实 v1 metainfo 的解析、隐藏落盘和任务登记；前端文件选择器作为下一独立步骤。
- [x] 接入 Web `.torrent` 文件选择器：保留 magnet/URL/service 路径输入，另以原始 `application/x-bittorrent` body 调用上传 API；扩展名、空文件和 4 MiB 上限在发请求前校验，所选文件名在控件中显示。上传期间禁用两种添加操作以防重复提交，成功后清空选择并复用列表刷新，结构化 service 错误显示在表单内；Vitest 覆盖 raw File 请求、三种本地拒绝和服务端错误，ESLint 与生产构建通过。
- [x] 强制上传媒体类型：`POST /api/v1/torrents/upload` 只接受大小写不敏感的 `application/x-bittorrent`（允许分号后的媒体参数）；缺失或其他 Content-Type 在读取 metainfo、落盘和启动任务前返回结构化 415 `unsupported_media_type`。该非 CORS-safelisted 类型会让第三方页面先触发预检，而 loopback service 未开放 CORS；路由测试覆盖缺失类型、简单 `text/plain`、正确类型下的空文件错误和正常上传。
- [x] 防止简单跨站 POST 操作本机任务：Stop 与 Restart handler 现在都要求大小写不敏感的 `application/json` Content-Type，缺失或表单可发送的简单类型在任务查找和状态改变前返回 415 `unsupported_media_type`；Web clients 同步声明 JSON。结合未开放 CORS，第三方网页必须通过失败的预检才能发送实际请求；Add 本身使用 JSON、Upload 使用 `application/x-bittorrent`、DELETE 方法也需预检，因此当前所有写接口均不再接受 CORS simple request。Service 路由测试同时覆盖 Stop/Restart 拒绝，前端测试固定请求头契约。
- [x] 增加 loopback Host guard 防御 DNS rebinding：全路由 middleware 在任何 handler 前解析可选 Host authority，只接受 `localhost` 或 `IpAddr::is_loopback()` 为真的 IPv4/IPv6 地址，端口不受限以兼容 Vite 代理；外部域名、非法 authority 或非法 header 返回结构化 421 `invalid_host`。真实 HTTP 请求必有 Host，缺失仅为兼容内部 Tower 调用；路由测试覆盖攻击域名拒绝及 localhost、127.0.0.1、::1 接受。
- [x] 建立受管上传源注册表：`.rbittorrent/managed-sources.json` 只保存 torrent persistent ID 到 `uploads/<content-sha256>.torrent` 相对路径的有序映射，不保存用户输入的 magnet/HTTP URL。缺失文件视为空表；同一 `AppState` 的 clone 共享异步写锁，每次在锁内读取、合并并通过同目录临时文件 rename 原子替换，避免并发上传互相覆盖。上传完成 metainfo 校验和受管文件写入后先登记来源，再调用既有 manager；service 启动时读取并校验文件，损坏 JSON 会明确启动失败。单元测试覆盖缺失与并发双记录，路由测试覆盖任务 ID 对应的受管相对路径。
- [x] 在 service 启动时恢复受管 v1/hybrid 任务列表：组合 `managed-sources.json`、现有 `files.json` checkpoint 与实际受管 `.torrent` 文件，三者 ID/存在性一致才通过 `TorrentTaskManager::restore_stopped` 建立共享状态；孤立映射或缺失文件跳过。相对路径严格限制为单层 `uploads/*.torrent`，拒绝绝对路径、父目录和其他目录。恢复状态固定为 stopped，保留受管 source 供用户显式 Restart，不运行 prepare、tracker、listener 或 peer 网络；manager 与 service 集成测试覆盖快照、路径逃逸、有效恢复和孤立项。纯 v2 使用独立 `.v2.json`，尚未纳入本步基于 `FileItem/files.json` 的恢复。
- [x] 明确阻止 service 当前不支持的纯 v2 上传：严格 `MetainfoDocument` 解析后若为 V2，在创建 `.rbittorrent/uploads`、写文件、登记受管来源和启动 Manager 前返回 422 `unsupported_torrent_version`；v1 与 hybrid 保持原流程。真实单文件 v2 metainfo 路由测试同时断言错误 code 和下载根下未产生 `.rbittorrent`，避免此前“先登记再由 v1 prepare 拒绝”留下孤立记录。后续纯 v2 Web 支持必须先让 `TorrentTaskManager` 统一持有 v1 `SharedDownloadState` 与 v2 `V2FileManager` 快照，不能伪造 v1 piece 状态。
- [x] 增加 `GET /api/v1/torrents/{id}`，复用列表的 `TorrentSummary` 返回单任务完整统计；未知 ID 使用与停止接口相同的结构化 404 `task_not_found`。路由级测试用内存运行任务覆盖 200 JSON，并覆盖未知 ID 的错误 body，不读取或暴露 `SharedDownloadState`。
- [x] 增加 `POST /api/v1/torrents/{id}/stop`：成功返回 204；未知任务映射为结构化 404 `task_not_found`，非运行态映射为 409 `task_not_running`，checkpoint/shutdown 内部失败映射为 500 `task_stop_failed`。`TorrentTaskManager::stop` 改用 `TorrentTaskStopError`，Web 层按 enum 而非英文错误字符串判断语义；manager 测试覆盖 NotFound/NotRunning，API 测试覆盖未知 ID，错误映射测试覆盖三类 HTTP 状态。
- [x] 增加 `POST /api/v1/torrents`：请求只接受 `source`，使用 service 统一的 `download/` 根目录并调用 `TorrentTaskManager::start_torrent`，成功返回 201 和任务 ID；空白 source 返回结构化 400，准备失败返回结构化 422 且不登记任务。为满足 Axum handler Future 的 `Send` 约束，将 HTTP seed 重试、magnet metadata cache 和 DHT snapshot 暂存的非 `Send` boxed error 在跨后续 `.await` 前转换为 `String`/`io::Error`，保持原有成功路径和 DHT 双栈持久化/actor 收尾顺序。离线零长度 torrent、空白输入与缺失文件覆盖正常及错误路径。
- [x] 扩展 `TorrentTaskSnapshot` 与 Web `TorrentSummary`，列表现返回名称、总字节、累计下载/上传量、剩余字节及上下行瞬时速度。`get/list` 先在任务表锁内复制 status 和共享状态句柄，释放任务表锁后再等待单 torrent 状态锁，避免跨 `.await` 长时间占用 manager 全局锁；manager 测试覆盖统计快照，DTO 测试覆盖 camelCase JSON。进度后续由 `left/total` 推导，不把可能超过总大小的累计 `downloaded` 当作完成量。
- [x] 将 `TorrentTaskManager` 作为可克隆句柄注入 Axum `AppState`，增加只读 `GET /api/v1/torrents`；空 manager 返回 JSON 空数组。Web 层使用独立 `TorrentSummary` DTO，将失败状态稳定表示为 `status: "failed"` 与可选 `error`，不直接暴露内部 enum 的 Serde 形状。路由测试覆盖空列表，DTO 测试覆盖失败边界。
- [x] 建立 `rbittorrent-service` 最小 Axum 入口：默认只监听 `127.0.0.1:3000`，`GET /api/v1/health` 返回 `{"status":"ok"}`，Ctrl-C 触发 graceful shutdown，未知路由保持 404。路由级测试覆盖正常 JSON 响应及未知路径；该步骤当时尚未接入 `TorrentTaskManager`、配置系统或前端。
- [x] 为 CLI/service 双入口整理仓库结构：将现有 CLI 的入口、参数解析、v1/v2 编排及 CLI 网络配置机械迁移到 `src/bin/rbittorrent/`；协议实现、torrent runner、`TorrentTaskManager` 与持久化继续位于 library crate。Cargo 仍生成名为 `rbittorrent` 的现有二进制，命令行行为和 library API 均不改变，并为后续并列的 `src/bin/rbittorrent-service/` 留出边界。

- [x] 保持 CLI 的 `rbittorrent <source> <download-directory>` 单任务接口不变，多任务能力不通过一次传入多个 CLI 参数暴露。
- [x] 对共享任务 manifest 的原子读改写增加进程内串行化；两个独立 `RuntimeDataManager` 并发保存不同任务时，两条记录和任务旁状态均不会互相覆盖。
- [x] 将原 `FileManager` 的 manifest、任务状态、metadata cache 和 peer cache 职责改名为 `RuntimeDataManager`；`FileManager` 改为拥有单个 `FileItem` 的任务文件管理器。
- [x] `SharedDownloadState` 改为拥有 `FileManager` 而非裸 `FileItem`；`TorrentTaskManager` entry 与任务 runner 共享同一个 `SharedDownloadState`，避免为 manager 和 peer lifecycle 分别保存任务状态。
- [x] 提取接收既有 `SharedDownloadState` 的 `run_peer_service_with_shared_state`，允许未来 Web 任务把 manager 中的同一实例直接交给 peer service。
- [x] 提取 `run_torrent_task` 单 torrent lifecycle runner，统一初始 tracker announce、tracker/static peer lifecycle 分流和结果类型；CLI 已改为调用该入口。
- [x] 将 source 解析、magnet bootstrap、listener 初始化和任务恢复移入 `run_torrent`；CLI 只保留参数、日志、Ctrl-C 和结果展示。
- [x] 将完整 runner 再拆为 `prepare_torrent` 与 `run_prepared_torrent`；准备结果拥有 listener、恢复后的 `FileItem` 和 tracker/peer 上下文，只能按 Rust 所有权移动启动一次。
- [x] `TorrentTaskManager::start_prepared` 可直接启动准备结果；manager、runner 和 peer lifecycle 共享同一个 `Arc<Mutex<SharedDownloadState>>`，测试用 `Arc::ptr_eq` 验证没有复制任务状态。
- [x] 增加 `TorrentTaskManager::start_torrent(source, download_directory)`；准备成功后按 info hash 登记并启动，准备失败不会留下半初始化任务。
- [x] 用两个本地 magnet peer 完成服务层双 torrent 并发下载集成测试；验证两份内容落盘、manager 中两份任务独立完成校验和停止，共享 manifest 保留两条任务状态。
- [x] 增加进程内 `TorrentTaskManager`，每个任务持有独立 `Arc<Mutex<SharedDownloadState>>`（状态内含单任务 `FileManager`）；支持启动、查询、排序列出和停止，拒绝重复活动 ID，并保留 completed/stopped/failed 终态。
- [x] 用两个本地 peer 完成服务层双 torrent 同时下载测试，并验证共享 manifest 保留两个任务。

## BEP 5：DHT

状态：进行中；在独立 `bep05` 分支实现。核心 IPv4 DHT/KRPC、查询、announce、
actor runtime 和 magnet 接入已完成；完成度审查确认仍有下列 BEP 5 原文范围，
因此尚未收尾提交。

完成度审查：

- [x] KRPC query/response/error 主动携带顶层二进制客户端版本 `v = "RB01"`；解码不依赖该字段，并兼容缺失或未知二进制版本。
- [x] 为 BT 标准握手增加 DHT reserved bit API：检查或设置 `reserved[7] & 0x01`，开启时不覆盖 BEP 10 或其他 reserved bits，并通过 wire 往返保留。
- [x] 在统一 `PeerMessage` codec 中编解码 `PORT`：帧为四字节大端长度 `3`、消息 ID `0x09`、两字节大端 UDP 端口；拒绝错误长度和零端口。
- [x] 为 outbound session 握手入口增加可选本地 DHT UDP 端口：配置时声明 BEP 5 能力，且仅在远端也声明能力后发送 `PORT`；无配置或远端不支持时不发送，并保持 bitfield 仍先于其他 peer message。
- [x] `DhtRuntimeHandle` 在 actor 取得 socket 所有权前保存实际 IPv4 UDP 绑定地址，并通过 `local_address()` 向所有 clone 暴露同一地址；IPv6 socket 在 BEP 5 runtime 启动边界明确拒绝。
- [x] `TorrentTaskInput` 保存可选 `local_dht_port`：共享且长驻的 runtime 使用实际绑定端口；无 DHT 或 discovery 后退出的 Direct 临时 actor 保持 `None`，避免公布已关闭端口。
- [x] 将任务中的 DHT UDP 端口经 tracker/static lifecycle 传入生产 outbound connector；本地 mock peer 验证握手声明 DHT 能力并发送实际 `PORT`。
- [x] 将任务中的 DHT UDP 端口传入生产 inbound accept loop；本地 mock peer 验证服务端握手声明 DHT 能力，并只向声明能力的远端发送实际 `PORT`。
- [x] `PeerSession` 按 wire 顺序缓存 codec 已校验的远端 `PORT`，并通过 `take_received_dht_port()` 一次性取出，避免连续消息覆盖尚未消费的端口。
- [x] 生产 session loop 可将远端 TCP IP 与收到的 `PORT` 组合成 UDP `SocketAddr`，通过独立无界 channel 上报；channel 关闭不终止 BT 会话，且不误用 TCP 临时源端口。
- [x] `TorrentTaskInput` 保留共享 `DhtRuntimeHandle`；这类任务为 session loop 创建 DHT 候选 channel 并并发收集地址到 `TorrentTaskResult`，无共享 runtime 的任务不创建 collector。
- [x] 任务候选消费者按地址去重，使用共享 runtime ping IPv4 候选；只将合法 `PingResponse` 记录为已验证 `CompactNode`，KRPC/超时/runtime 错误不终止 BT 会话，IPv6 明确留给 BEP 32。
- [x] runtime 提供“记录已验证节点”actor 请求；`PORT` 候选 ping 成功后由 actor 调用 `record_response_from` 串行写入路由表，并可通过 `node_health()` 观察为 `Good`。
- [x] 解析并编码 trackerless torrent 顶层 `nodes = [[host, port], ...]`：host 接受 UTF-8 字节/文本，port 限定 `1..=65535`；有 `nodes` 时允许省略 `announce`，tracker tiers 为空。
- [x] `Metainfo::ipv4_node_addresses()` 将 `nodes` 中的 IPv4 字面 host 转为 `SocketAddrV4`，按首次出现顺序对完整 IP+port 去重；DNS host 与 IPv6 不误判且原值仍保留。
- [x] 可替换的异步 `MetainfoNodeResolver` 只解析 DNS host；IPv4 字面量直接使用、IPv6 字面量/解析结果暂时过滤，完整地址去重，单 host 失败单独返回而不丢弃其他结果；生产实现使用 Tokio DNS。
- [x] 共享 runtime 在 torrent 初始化时逐个 ping 已解析的顶层 `nodes` 地址；合法响应复用 `PORT` 候选验证函数，经 actor 记录为 `Good` 路由节点，单节点失败继续其他 seed，不触发 `get_peers`，也不自动加入公共 router。
- [x] 仅以已验证 torrent `nodes` 为起点对当前 info hash 执行迭代 `get_peers`；返回 IPv4 peers 转为 `PeerInfo`，与已有静态候选按 IP+port 去重合并，不使用公共 seeds，也不执行 `announce_peer`。
- [x] torrent-nodes discovery 保留响应 tokens，并只向对应响应节点发送 `announce_peer`，公布当前任务 TCP 监听端口；单节点 announce 失败不丢弃已发现 peers，magnet 路径继续复用默认 seeds 行为。
- [x] routing bucket 维护可选 `last_changed_at`：新增、替换坏节点和 split 时更新；同 node 地址、查询或响应健康状态刷新不改变成员集合时间。
- [x] `RoutingTable::stale_buckets(now)` 选择恰好或超过 15 分钟未变化的 bucket；健康/地址刷新不重置窗口，未来时间戳不下溢，未变化过的初始空 bucket 暂不选择。
- [x] `refresh_target_from_entropy` 用 bucket 固定前缀覆盖输入 target 的对应位，其余位保留调用方熵，确保 target 位于该 bucket 的 160-bit 范围且单元测试可确定。
- [x] `plan_stale_bucket_refreshes` 为每个 stale bucket 消费一次可注入熵并生成 `(range, target)`；无 stale bucket 不取熵，计划生成不修改 `last_changed_at`。
- [x] `DhtRuntimeHandle::plan_bucket_refreshes_at(now)` 通过 actor 在内部路由表上使用随机 160-bit 熵生成 plans；无 stale bucket 返回空，规划本身不重置变化时间，也不发送 UDP。
- [x] actor 支持单节点 `find_node_from(remote, target)` waiter：请求携带本地 ID/target，只接受来源和 transaction 匹配的 `FindNodeResponse` 或 KRPC error，超时清理 pending，合法响应者记为 `Good`。
- [x] `find_node_iterative(target, seeds)` 按 XOR shortlist 顺序查询未访问候选；合法响应者和返回 nodes 按 ID 去重加入候选，失败/超时跳过，最终返回距离排序且限制 K 个的节点与查询计数。
- [x] `refresh_bucket(plan)` 通过 actor 读取 target 附近的当前 `Good` 路由节点快照，并以其为显式 seeds 执行 `find_node_iterative`；无额外公共 seed，尚不重置 bucket 时间。
- [x] 为 `FindNodeResult` 增加 `successful_responses`，与 `queried_nodes` 分别统计合法响应和已尝试候选；KRPC error、超时或非法响应不计为成功。
- [x] `record_bucket_refresh(range, successful_responses, now)` 仅在至少收到一个合法响应且原 range 仍精确存在时更新对应 bucket 时间；`refresh_bucket` lookup 完成后经 actor 回写，旧 plan 不会误更新 split 后的新 bucket，暂不接入周期 timer。
- [x] DHT runtime 配置 seeds 非空时派生一次启动 lookup，复用 `find_node_iterative` 以自身 node ID 为 target；空 seeds 不发 UDP，合法响应继续经 actor 记录路由节点。
- [x] `routing_snapshot_at(now)` 通过 actor 导出当前所有 Good 路由节点；专用 `RoutingNodeSnapshot` 保留原始 20-byte node ID 和 IPv4 地址、支持 serde，并按 node ID/地址稳定排序，暂不写文件。
- [x] `RuntimeDataManager::save_dht_routing_snapshot` 将快照以 pretty JSON 保存到状态目录的 `dht-routing.json`；独立写锁串行化共享 runtime 写入，同目录临时文件经 rename 替换目标，暂不读取。
- [x] `RuntimeDataManager::load_dht_routing_snapshot` 在文件缺失时返回空；JSON 解码后复用边界校验，拒绝零端口、重复 node ID 和重复 endpoint，并稳定排序；保存入口也拒绝同类无效数据。
- [x] Direct runtime 启动前读取快照并与显式 seeds 合并；显式项优先，后续相同 node ID 或 endpoint 跳过，合并结果仅进入启动 self lookup，合法响应前不会成为 Good。
- [x] Direct runtime 完成 magnet discovery 后、关闭前通过 actor 导出并原子保存最终 Good 路由快照；即使保存失败也先 drop handle 并等待 actor 退出，再传播错误。
- [x] `refresh_stale_buckets_at(now)` 先快照当前 stale plans，再顺序复用 `refresh_bucket`；返回每个 `BucketRefreshPlan` 与 `FindNodeResult` 的关联结果，无 stale bucket 时不发 UDP。
- [x] 可配置周期 refresh 驱动在完整 interval 后开始 tick，顺序等待 `refresh_stale_buckets_at(now)`，不会与自身前一轮重叠；仅持有 request channel weak sender，不阻止 actor 在外部 handle 释放后退出，目前默认关闭。
- [x] 普通 `spawn_dht_runtime` 默认使用 `BucketRefreshConfig::bep5_default()`，按 routing stale window 的 15 分钟周期启用 refresh；options API 传 `None` 仍可显式关闭。
- [x] BEP 5 分支收尾审计与验证：`tools/bep05-lab` 正负实战通过；589 个 lib 测试与 `tests/` 下 10 个集成 target 全部通过；旧 mock 已按消息类型处理启动 self `find_node`，runner 集成显式停止任务以释放共享 runtime。
- [x] IPv6 compact peer/node 与 IPv6 DHT 交互属于后续 BEP 32，不计入 BEP 5 收尾。
- [x] 公网 bootstrap 是部署时提供初始 seed 的配置选择；当前继续暂缓，不作为本地 BEP 5 wire 实现的完成阻塞项。

- [x] 实现 KRPC envelope 与 `ping` query/response 的二进制编解码；transaction ID 保持原始字节，node ID 必须恰好 20 字节。
- [x] 实现 IPv4 compact peer（6 字节）和 compact node（26 字节）编解码。
- [x] 实现 160-bit XOR distance、节点健康分类和单个 K=8 bucket：15 分钟 good window、两次失败判定 bad、满桶仅替换 bad node。
- [x] 实现基于共享前缀的 `BucketRange`，可覆盖完整 160-bit ID 空间、判断 node 归属并按下一位二分范围。
- [x] 将 `BucketRange` 接入 `RoutingTable`：满桶时仅对包含本地 node ID 的范围分裂，并把已有 node 重新分配到两个子 bucket；远端满桶保持不分裂。
- [x] 为 `RoutingTable` 增加按完整 160-bit XOR distance 排序的查询：跨 bucket 过滤出 good node，并返回目标附近最多 K=8 个节点。
- [x] 实现 KRPC `find_node` query/response 编解码：`target` 严格保持 20 字节，`nodes` 使用连续 26 字节 compact node；response 可由路由表的最近 good node 查询生成。
- [x] 实现 KRPC `get_peers` query，以及包含原始字节 `token`、并以枚举保证 `values`/`nodes` 二选一的 response 编解码；`info_hash` 保持严格 20 字节。
- [x] 实现基于请求方 IP 与 SHA-1(`IP || secret`) 的 token 生成和校验；secret 每 5 分钟轮换，并接受当前与上一代 secret，跳过多个周期时不保留过期 secret。
- [x] 实现 `announce_peer` query 编解码：校验 20 字节 `info_hash`、原始 token、1–65535 端口及可选 0/1 `implied_port`；提供按来源地址解析最终 peer 地址的方法，并复用 wire 上不可区分的 ID-only 成功响应。
- [x] 将 token 校验与 `announce_peer` 处理连接到内存 `PeerStore`：无效 token 不写入；根据 `implied_port` 保存最终 IPv4 地址；按 info hash 隔离并去重。
- [x] 实现纯内存 `get_peers` 请求处理：签发绑定来源 IP 的 token；peer store 命中时返回 `values`，未命中时以 info hash 为 XOR 目标从路由表返回最近 good `nodes`。
- [x] 实现 KRPC error message 编解码：`e` 严格为 `[code, message]`，支持 201 Generic、202 Server、203 Protocol、204 Method Unknown，transaction ID 保持原始字节。
- [x] 实现纯内存 `DhtService` dispatcher：统一持有路由表、token manager 和 peer store，分发四类 query、回显 transaction ID，并把 bad token 映射为 203 Protocol Error。
- [x] 实现原始 KRPC datagram 处理边界：宽松预读原始 transaction ID 与 query 名，严格解码成功后交给 dispatcher；malformed packet 映射为 203，未知 query method 映射为 204，完全不可解析时使用空 transaction ID。
- [x] 实现只处理单个 IPv4 datagram 的本地 UDP DHT server：`recv_from → handle_query_datagram → send_to`；模块内测试验证真实来源地址、响应目标和原始 transaction ID。
- [x] 实现可由 `watch` shutdown signal 停止的长驻 UDP receive loop；逐个处理 query、统计数据报并在退出时归还服务状态，模块测试验证 malformed datagram 返回 error 后仍可继续响应 ping。
- [x] 实现纯状态 outbound KRPC `TransactionManager`：分配 2 字节大端 transaction ID，以 `(remote, transaction ID)` 登记截止时间；只允许 response/error 完成匹配，并支持单项超时和批量过期清理。
- [x] 实现单次 outbound UDP query：登记并写入 transaction ID、发送 query，忽略 malformed、来源/ID 不匹配及非 response 数据报；返回匹配 response/error，发送失败或 timeout 时取消 pending transaction。
- [x] 实现从显式 seed 开始的串行迭代 `find_node`：持续查询当前最近 K=8 中尚未访问的候选，合并响应节点并更新路由表；最近 shortlist 全部访问后收敛，单节点 timeout 不终止查找。
- [x] 实现串行迭代 `get_peers`：按 info hash 收敛最近 K 候选，`nodes` 扩展候选集，`values` 收集并去重 peer；保留每个响应节点地址及其原始 token，响应者写入路由表并标记 good。
- [x] 使用迭代 `get_peers` 保存的 `(node, token)` 逐个发送 `announce_peer`；token 仅发回签发节点，单节点失败不中止批次，并分别汇总成功、KRPC error、意外响应、I/O error 与 timeout。
- [x] 增加显式 seed 的本地端到端 BEP 5 集成测试：客户端 A 从节点 B 获取 token 并 announce，客户端 C 随后通过同一 seed 的 get_peers 获得 A 的 compact peer；验证三次 UDP 交互和服务端 peer store。
- [x] 实现本地 UDP DHT 服务、transaction 匹配和串行迭代查询。
- [x] 增加 trackerless magnet 的显式 DHT seed 发现接口：迭代查询 magnet info hash，将 compact peer 转为现有 metadata `PeerInfo` 候选，同时保留 lookup token/节点结果供后续 announce。
- [x] 将预先完成的 DHT discovery 作为可选输入注入 `bootstrap_magnet`：与 cached/explicit/tracker 候选按 `(IP, port)` 合并去重，以 `PeerSource::Dht` 缓存；无 tracker、无 `x.pe` 的 magnet 已通过本地 DHT metadata peer 完成 bootstrap。
- [x] 在 torrent runner 的 magnet 路径增加可选 `DhtRuntimeConfig`（已绑定 UDP socket、显式 seeds、query timeout）；bootstrap 前执行 discovery，结果进入现有 static peer 候选；原 `prepare_torrent`/CLI 默认传 `None`，行为不变。
- [x] 定义可克隆 `DhtRuntimeHandle` 与单 actor runtime：actor 独占一个 UDP socket、路由表和 transaction manager，多任务通过 channel 提交 `discover(info_hash)`，请求串行执行以避免并发 `recv_from` 抢响应；最后一个 handle 释放后归还 runtime 状态。
- [x] 让 `TorrentTaskManager` 可选持有共享 `DhtRuntimeHandle`；`start_torrent` 将 handle 克隆给 runner，magnet 通过 actor discovery 后注入 bootstrap。普通 torrent、`TorrentTaskManager::new()` 与 CLI 的无 handle 路径保持不变。
- [x] 让共享 DHT runtime 支持原子 `discover_and_announce(info_hash, peer_port)` 请求：discovery 保存的 token 仅发回签发节点；使用任务实际 TCP listener 端口且 `implied_port=false`，避免误公布 DHT UDP 端口；announce 部分失败仅记录，不丢弃发现结果。
- [x] 为共享 runtime 增加一次可请求的 maintenance tick：仅扫描 questionable node 并串行 ping；node ID 匹配的响应刷新为 good，timeout/KRPC error/异常响应记录失败，连续两次失败变为 bad。
- [x] 在 actor 中增加可选 maintenance interval：定时 tick 与 discovery 请求在同一 `tokio::select!` 循环串行使用 socket，missed tick 采用 Skip；最后 handle 释放后优先检测 channel 关闭并退出，返回维护次数。
- [x] 为 peer store 增加 `last_announced_at` 与参数化 TTL cleanup：重复 announce 刷新时间，年龄恰好等于 TTL 仍保留，超过后删除地址、时间戳及空 info-hash 分组；BEP 5 未规定固定 TTL，暂不写死策略。
- [x] 将 peer store cleanup 接入共享 actor 的可选 maintenance interval，并用 `MaintenanceConfig` 明确 interval 与 peer TTL；路由 ping 与 peer cleanup 在同一 tick 执行，结果分别统计。
- [x] 增加 actor 入站 KRPC 数据报的纯分类器：严格解码后区分 query、来源地址与 transaction ID 均匹配的 response/error，以及 malformed/未知响应；只有匹配响应会完成 pending transaction。
- [x] 将纯分类器接入 actor 的 `recv_from` 分支：actor 空闲时可在自有 socket 上响应 IPv4 `ping` query，回显原始 transaction ID 和本地 node ID，并统计成功响应数；迭代查询仍暂时自行等待响应。
- [x] 将 actor 入站 query 处理扩展到 `find_node`：复用 actor 持有的 routing table，按 target 的 XOR 距离返回最多 K=8 个 good nodes；本地 UDP 测试先经 discovery 验证 seed，再确认 compact node 响应。
- [x] 将 actor 入站 query 处理扩展到 `get_peers` miss：actor 独占 token manager，复用 peer store 与 routing table；以来源 IP 签发 token，并按 info hash 的 XOR 距离返回最近 good nodes。
- [x] 覆盖 actor 入站 `get_peers` 的 peer store hit：测试通过合法 token/announce handler 受控写入 peer，再以本地 UDP 验证响应切换为 compact `values`；KRPC 枚举保证不会同时携带 `nodes`。
- [x] 将 actor 入站 query 处理扩展到 `announce_peer`：用同一 actor 的 token manager 校验来源 IP 绑定 token，显式端口成功时写入 peer store 并返回 ID-only response；无效 token 不写入并返回 203 Protocol Error。
- [x] 覆盖 actor 入站 `announce_peer` 的 `implied_port=1` 路径：消息仍携带合法 port，但保存时改用 UDP 来源端口；随后通过同一 actor 的 `get_peers values` 验证 compact peer 地址。
- [x] 复用 `DhtService` 的宽松 envelope 预读，让 actor 对可提取 transaction ID 的 malformed query 返回 203，对未知 query method 返回 204；非 query 或完全不可解析的数据报继续静默忽略。
- [x] 收到合法入站 query 时，将请求方 node ID 与 UDP 来源地址写入 actor routing table：新节点仅记录曾查询本机，因此为 questionable；maintenance ping 收到匹配响应后变为 good，重复 query 更新地址且保留已有响应历史。
- [x] 从 `send_query` 拆出可复用的 `send_registered_query`：只登记 transaction、写入二进制 ID、编码并发送，立即返回 transaction ID；原同步查询复用该函数，测试用独立收包/分类阶段完成 ping transaction 并唤醒 oneshot 等待者。
- [x] 在共享 actor 中增加 pending response waiter 表和最小 `ping(remote)` 请求：发送后不阻塞事件循环，唯一 `recv_from` 按 `(source, transaction ID)` 完成 transaction 并唤醒 oneshot；等待期间仍可响应入站 ping。
- [x] 为 actor pending response waiter 增加 timeout event：UDP 响应分支优先于同轮 ready 的超时；到期时取消 transaction、移除 waiter并返回 timeout error，迟到响应因无法匹配而忽略；transaction 秒级截止边界仍由既有测试保证。
- [x] 将 maintenance ping 迁移到 actor waiter：tick 只调度尚未 pending 的 questionable node，不等待网络；匹配 ping response 后标记 good，异常响应或 timeout 记录失败，并防止短维护周期对同一节点重复并发 ping。
- [x] 覆盖非阻塞 maintenance 的两次 timeout：第一次失败后节点仍为 questionable，下一次 tick 可重新调度，第二次失败后变为 bad；两个 timeout 之间 actor 仍响应同节点的入站 ping，且不会重置失败计数。
- [x] 将单 seed outbound `get_peers` 迁移到 actor waiter：`get_peers_from(remote, info_hash)` 只发送并登记 Caller waiter，唯一收包分支返回匹配 KRPC response；等待 seed 时 actor 仍响应入站 query。
- [x] 为单 seed `get_peers_from` 增加专用 waiter 语义：仅 nodes/values response 成功并将响应 node ID/seed 地址标记 good；KRPC error 原样返回，ping/find_node 等意外响应转为明确错误且不写路由表。
- [x] 新增单响应到 `GetPeersResult` 的转换并接入 `get_peers_result_from`：values 排序去重，token 绑定响应 node ID/seed 地址，nodes 与响应者按 info hash 距离保留为候选，queried_nodes=1。
- [x] 用 actor waiter 实现固定两跳 `get_peers_two_hop`：seed 的 nodes response 中选择最近非响应者候选，再查询其 values；合并时 peers/token/node 去重，候选按 XOR 距离截断 K=8，queried_nodes 累加。
- [x] 把固定两跳扩展为 actor 外部 `get_peers_iterative` 串行收敛循环：共享 shortlist helper，维护 candidate/queried，持续查询最近 K=8 中未访问节点；timeout/KRPC error 跳过单节点，最终汇总成功结果并保留失败候选。
- [x] 用 waiter 版 `get_peers_iterative` 替换 `discover(info_hash)` 的旧 actor 内阻塞 lookup：handle 共享只读 seeds 并在 actor 外驱动循环，公开签名保持不变；等待 seed 时 actor 仍响应入站 ping。
- [x] 迁移 `discover_and_announce` 的 discovery 阶段：handle 先执行 waiter 版 discovery，再把 tokens 作为 `AnnounceToNodes` 请求提交 actor；token 仅发回签发节点，使用任务 peer port 和 `implied_port=false`，announce 仍串行汇总。
- [x] 将单节点 outbound `announce_peer` 迁移到专用 actor waiter：`announce_to_node` 只接受 node ID 匹配的 ID-only success；KRPC error、意外响应、timeout 和发送错误映射到现有 `AnnounceFailureKind`。
- [x] 用 `announce_to_node` 替换批量 `AnnounceToNodes` 的旧阻塞循环：handle 侧按 discovery tokens 串行 await，并汇总 successful_nodes/failures；测试确认等待单节点响应时 actor 仍可服务入站 query。
- [x] 补齐手动维护批次的完成回执：maintenance ping 原本已经使用非阻塞 waiter；现在 `maintain()` 会等该批次全部 waiter 完成，并返回真实 responded/failed 统计，等待期间 actor 仍可服务入站 query；定时维护继续使用无调用方回执的同类 waiter。
- [x] 为手动维护批次补多节点混合结果测试：一个节点成功、一个节点超时；批次在两者都完成后返回 `pinged=2/responded=1/failed=1`，成功节点标记 good，单次超时节点仍为 questionable。
- [x] 补 maintenance ping 的错误响应边界：transaction 匹配但响应 node ID 不匹配时计为 failed，目标节点保持 questionable，冒充 ID 不写入路由表；批次正常完成并清理 waiter/transaction。
- [x] 补空 maintenance 批次边界：路由表没有 questionable 节点时 `maintain()` 在 100ms 上限内返回全零统计，不创建 waiter，也不遗留 transaction。
- [x] 覆盖重叠手动维护请求：第一批已有节点 ping 在等待响应时，第二次 `maintain()` 跳过 pending 节点、立即返回全零且不重复发包；第一批未被提前完成或覆盖，仍由原响应返回 responded=1。
- [x] 补 maintenance 收到 KRPC error 的边界：匹配 transaction 的 error response 在 100ms 上限内立即把 ping 计为 failed 并完成批次，不等待 1s query timeout，节点保持 questionable，waiter/transaction 均清理。
- [x] 移除 runtime 模块中仅供旧测试使用的阻塞式 `maintenance_tick` helper：节点健康语义由 actor waiter 测试覆盖；peer TTL 测试迁移到真实 `get_peers → announce_peer → maintain()` actor 链路，验证 expired_peers 与 PeerStore 清理。
- [x] 删除 lookup 模块中已不再被 runtime 使用的阻塞式 `announce_to_nodes` helper：BEP 5 端到端测试改走两个真实 runtime，第一端 `discover_and_announce`、第二端 `discover`，继续验证公布 peer 可被后续客户端发现；错误/超时汇总由 actor waiter 测试覆盖。
- [x] 迁移 magnet bootstrap 的阻塞式 `iterative_get_peers` 调用：`discover_magnet_peers_from_dht` 只依赖 `DhtRuntimeHandle::discover`；Direct 配置按值启动临时 actor，Shared 配置复用共享 actor，compact peer 转换、token 保留及后续 tracker/显式 peer 合并语义不变。
- [x] 删除仅被 lookup 单元测试调用的阻塞式 `iterative_get_peers` helper、响应者记录函数和重复 mock；runtime waiter 测试继续覆盖两跳收敛、peer/token 去重、XOR 排序、timeout 后继续及 transaction 清理。
- [x] 删除仅被自身单元测试调用的阻塞式 `iterative_find_node`、专用结果类型和重复 UDP mock；保留 runtime 使用的纯 `next_get_peers_candidate` shortlist/XOR helper，收敛与 timeout 后继续由 actor 测试覆盖。
- [x] 在 `tools/bep05-lab` 增加本地实战探针：启动本地 DHT server 与两个 runtime，执行 `discover_and_announce → discover`，打印原始阶段结果并断言第二个节点发现公布 peer；不依赖公网 bootstrap。
- [x] 给 `tools/bep05-lab` 增加负向实战：使用错误 token 发送 `announce_peer`，确认 server 返回 KRPC protocol error，且 peer store 不记录该地址；合法 peer 仍保留。
- [x] 在真实 magnet + 局域网 `x.pe` 下载中修复恢复阻塞：当前显式端点清除同地址缓存旧 peer ID，避免动态 peer ID 被误当作 tracker 身份约束；静态 peer 会话结束且活跃数归零后按 1 秒退避重新入队，同时保留 tracker/PEX 候选的生命周期内去重。回归测试覆盖旧 ID 覆盖和同一 mock peer 二次连接；实战从 2 pieces 自动恢复的完整下载继续验证。
- [x] 修复 PEX session loop 的 wire 读取 cancellation-safety：原 1 秒 PEX tick 会取消已读入部分长度前缀/payload 的 `receive_next` future，导致下一轮从帧中间解析并随机报超长消息或错误 `PORT` 长度；现在由 `PeerSession` 跨 future 保存未完成帧字节和原始超时截止点，tick/PEX event 可以立即发送待处理 PEX，而后续读取仍从原半帧继续，且事件不会重置慢速 peer 的消息超时。回归测试覆盖分段 frame、即时 added/dropped、连续多帧缓冲和截断帧 EOF；真实 magnet 最终下载并校验 4,649,386,210/4,649,386,210 字节、4,435/4,435 pieces，中途一次静默会话由静态 peer 自动重连恢复，修复后未再出现 wire 帧错位。
- [x] 收紧静态生命周期的候选重试范围：仅启动时配置的 static/`x.pe` 端点可以在会话归零后重试，tracker/PEX 后续候选继续使用生命周期内地址去重；真实下载中 PEX 回传的本机实际网卡地址因此不会随每轮静态重连反复自连，本地 peer ID 握手保护仍保留。纯策略测试及真实 `connect_peer_batches` 四批输入测试均覆盖“static 尝试两次、PEX 只尝试一次”，3 个静态生命周期测试继续通过。
- [x] 修复重连握手宣告过期 bitfield：outbound batch connector 不再持有任务启动时的 `verified_pieces` 克隆，而是在每批 TCP 连接前从共享下载状态短暂加锁并复制最新 bitmap，网络 I/O 不持锁。动态快照测试覆盖同一来源从 `[false]` 更新为 `[true]`，connector/PEX cancellation-safety 与 3 个静态生命周期测试继续通过。
- [x] 限制静态重连失败状态与日志增长：outbound batch connector 按 `(IP, port)` 保留一条最新失败，首次失败记录 `error`，同端点后续失败只记录 `debug` 并原位替换；内存上限由重试次数改为生命周期内唯一端点数。四批输入测试确认 static 虽尝试两次但结果仅一条，PEX 仍保留自己的独立失败；2 个 direct connector 与 3 个静态生命周期测试通过。
- [x] 防止慢连接期间重复排入 static batch：connector 用共享 `AtomicBool` 覆盖整批 TCP connect/握手期，重连 watcher 仅在 active sessions 为 0 且没有连接进行中时补充候选；失败后下一次 tick 仍可重试，成功后由 active-session 状态接管。四种 active/connecting 组合边界测试、真实 tick/channel 测试（in-flight 期间不发送，清零后发送）与 3 个本地 TCP 静态生命周期测试通过。
- [x] 对照 BEP 5 原文和当前路线完成审查：发现 KRPC `v`、BT `PORT` 扩展、torrent `nodes`、bucket refresh、启动 self lookup 与路由持久化尚未覆盖；BEP 32 和公网 bootstrap 边界已明确，BEP 5 暂不提交。

## BEP 32：DHT IPv6

- [x] 实现 `nodes6` 的 compact IPv6 node 基础格式：每项为 20 字节原始 node ID、16 字节 IPv6 地址和 2 字节大端端口，共 38 字节；支持单项与列表编解码，拒绝错误记录长度和零端口。当前尚未接入 KRPC `want`/`nodes6`、独立 IPv6 routing table 或 UDP runtime。
- [x] 为 `find_node` 和 `get_peers` query 增加可选 `want` 参数：编码 `n4`/`n6` 列表，解码时静默忽略未来未知 flag；拒绝空列表、非列表值和非字节字符串 flag。缺省 `want` 保持既有 BEP 5 wire 编码不变；响应端尚未按该字段生成 `nodes`/`nodes6`。
- [x] 扩展 `find_node` 与带 token 的 `get_peers` node response codec：保留既有 IPv4 `nodes` 集合并增加 IPv6 `nodes6` 集合，支持仅 IPv4、仅 IPv6 或两者同时往返；两者都缺失时明确报错，38 字节记录继续复用 compact IPv6 边界校验。当前服务层仍只构造 IPv4 `nodes`，尚未依据请求 `want` 选择响应字段。
- [x] 在 IPv4 `DhtService` 和 actor runtime 中应用请求 `want`：缺省请求保持仅 `nodes`，`n6` 返回存在但可为空的 `nodes6`，`n4+n6` 同时返回两字段；response 显式保存字段 presence，编码时拒绝“未声明地址族却携带非空节点”的矛盾状态。当前 `nodes6` 为空，因为独立 IPv6 routing table 尚未实现。
- [x] 实现通用 compact IPv6 peer contact：16 字节 IPv6 地址加 2 字节大端端口，共 18 字节；支持编解码往返，拒绝错误长度和零端口。此 helper 尚未接入 KRPC `values` 的 IPv4/IPv6 混合列表。
- [x] 扩展 `get_peers` values response codec：消息模型分别保留 IPv4 `values` 与 IPv6 `values6`，wire 上仍编码为同一个列表；解码按6/18字节逐项分流并接受 IPv6 在前的任意混合顺序，其他长度明确拒绝。现有 IPv4 lookup 继续只消费 `values`，IPv6 peers 留待 IPv6 runtime 接入。
- [x] 扩展 `GetPeersResult` 保留 `peers6`：单响应转换分别对 IPv4/IPv6 peer 排序去重，多响应合并独立汇总两个地址族；既有 IPv4 `peers`、token 与 closest-node 语义不变。当前结果层已保留 IPv6 peer，但 magnet/outbound 连接尚未消费它们。
- [x] 将 lookup 的 `peers`/`peers6` 都转换为 magnet `PeerInfo` 候选，保留原地址文本、端口和空 peer ID，并继续复用 bootstrap 的 `(IP, port)` 去重；纯转换测试覆盖双地址族，原本地 UDP actor→lookup→magnet IPv4 回归继续通过。此步不新增 IPv6 DHT socket。
- [x] 扩展 `GetPeersResult` 保留 `closest_nodes6`：单响应按 node ID 去重、按 info hash 的 XOR 距离排序并截断 K=8，多响应合并独立汇总 IPv6 nodes；IPv4 responder/token 仍只进入原 IPv4 路径。actor 当前保存但不继续查询这些 IPv6 候选。
- [x] 增加 IPv6 lookup shortlist 纯函数：对 `CompactNode6` 候选按完整 160 位 XOR 距离排序，只在最近 K=8 中选择首个未查询 node；前 K 项均已查询时不越界选择第 9 名。当前 helper 已可复用，尚未接入 IPv6 UDP waiter。
- [x] 增加 IPv6 单节点 `get_peers` 响应转换：`AnnounceToken6` 将 token 绑定签发它的 `CompactNode6` responder，`GetPeersResult.tokens6` 与 IPv4 token 独立去重合并；IPv6 responder 加入 `closest_nodes6`，响应携带的双地址族 peers/nodes 均保留。当前只完成纯转换，尚未发送 IPv6 UDP query。
- [x] 增加基于注入 `UdpSocket` 的 IPv6 单节点 `get_peers` wire helper：向目标发送带 `want=[n6]` 的 query，在 timeout 内校验响应源地址和 transaction id，再复用单响应转换保留 IPv6 peer、responder 与 token；本地 `::1` 测试覆盖正常往返和错误 transaction id。当前尚未接入共享 transaction manager、IPv6 actor lookup 循环或独立 routing table。
- [x] 将共享 `TransactionManager` 的远端键从 `SocketAddrV4` 扩展为 `SocketAddr`：IPv4 调用方继续直接传原地址类型，IPv6 transaction 也能按“远端地址 + 两字节 transaction id”登记、匹配、取消和超时；测试覆盖 IPv6 正确匹配与同 transaction id 错误端口不误取。当前 IPv6 UDP helper 尚未通过 actor waiter 使用该 manager。
- [x] 将 actor 的 response waiter、timeout event 与 datagram classifier 键扩展为双地址族 `SocketAddr`：IPv6 response 只有来源地址和 transaction id 同时匹配时才被分类为 `MatchedResponse`，错误端口保持 pending transaction；既有 actor 在构造 key 时显式包装 IPv4。当前 actor 仍只拥有 IPv4 socket，尚未发送或接收 IPv6 datagram。
- [x] 为 actor 增加兼容的双 socket 启动入口：既有构造继续使用 IPv4 socket 且 `local_address6()` 返回 `None`，新入口校验并持有独立 IPv6 socket、通过 handle 暴露绑定地址，并在最后一个 handle 释放后正常退出；测试覆盖 clone 间地址一致性和生命周期。当前 IPv6 socket 仅由 actor 持有，尚未加入 receive loop 或发送 query。
- [x] 将 actor 的 IPv6 socket 接入 receive loop，并增加最小 `ping6` 请求路径：query 通过 IPv6 socket 使用共享 transaction manager 登记，响应按 IPv6 来源地址和 transaction id 唤醒同一个 response waiter，错误来源先到达时保持等待目标响应；IPv4-only runtime 调用 `ping6` 会明确报缺少 IPv6 socket。当前 IPv6 路径只支持 outbound ping，不服务入站 query，也不更新独立 routing table。
- [x] 将 IPv6 单节点 `get_peers` 接入 actor waiter：通过 IPv6 socket 发送 `want=[n6]`，只接受 get_peers nodes/values/error 响应，再复用 `single_get_peers_result6` 将 responder 地址绑定 token 并返回 `peers6`/`closest_nodes6`/`tokens6`；本地测试覆盖 values+token 正常转换和 PingResponse 类型拒绝。当前尚未遍历 `closest_nodes6` 形成 iterative lookup。
- [x] 实现 actor IPv6 iterative `get_peers`：从显式 `CompactNode6` seeds 建立 K=8 shortlist，按 XOR 距离逐个查询未访问 node，合并响应中的双地址族 peers/nodes/token，并把实际尝试数写入 `queried_nodes`；本地两跳测试验证跟随更近 `nodes6` 找到 peer，超时测试验证静默节点不终止后续查询且 waiter/transaction 清理完成。当前 seeds 尚未来自 IPv6 routing table 或 bootstrap。
- [x] 为双 socket runtime 增加独立 IPv6 seed 配置与 `discover6(info_hash)`：handle 使用 `Arc<Vec<CompactNode6>>` 在 clone 间共享 seeds，旧构造保持空 IPv6 seeds，新构造可注入 seeds 并驱动既有 IPv6 iterative lookup；本地测试验证配置 seed 收到 `want=[n6]` 后返回 peer，空 seed 立即返回零查询结果。当前 magnet discovery 尚未合并 `discover` 与 `discover6`。
- [x] magnet DHT discovery 并发执行 runtime 的 IPv4 `discover` 与 IPv6 `discover6`，再用统一 lookup 合并器汇总、去重和排序 peers/nodes/tokens，最终转换为双地址族 metadata peer candidates；本地双 socket 测试验证两族各返回一个 peer，原 IPv4-only 测试同时覆盖空 IPv6 seeds 不丢失 IPv4 结果。当前生产 runtime 启动仍未绑定 IPv6 socket 或配置 IPv6 seeds。
- [x] 扩展 direct `DhtRuntimeConfig` 接收独立 `seeds6`，生产 magnet 构造先照旧合并 IPv4 显式/持久化 seeds；仅当 IPv6 seeds 非空时绑定 `[::]:0` 并启动双 socket runtime，空列表继续使用原 IPv4-only 构造。测试覆盖两条构造分支及 runtime 生命周期；`cargo check --all-targets` 同时发现并修复旧 BEP 5 runner fixture 缺少 `families`/`nodes6`/`values6` 的编译回归，集成测试通过。当前默认 CLI 尚未提供 IPv6 seed 配置来源，公网 bootstrap 仍暂缓。
- [x] 默认 CLI 增加可重复的显式 `--dht-seed6 <40-hex-node-id>@[IPv6]:port`：严格校验 20 字节 node ID、IPv6 socket 格式和非零端口；有 seed 时创建 direct DHT 配置并进入双地址族 magnet discovery，无 seed 时继续原下载路径。单元测试覆盖多 seed、错误 hex、错误长度、IPv4 地址和零端口；不自动联系公网 bootstrap。
- [x] IPv6 actor receive loop 服务入站 `ping`：保留 query transaction id，以本地 node ID 返回 `PingResponse` 并计入 `served_queries`；`::1` 测试覆盖 ping 往返和不支持 query 无响应边界。后续步骤已加入 `find_node` 与 `get_peers`，当前仍以 `announce_peer` 验证未实现 query 不会误响应。
- [x] 增加独立 `RoutingTable6` 基础层：IPv6 node 沿用 BEP 5 的 15 分钟 good window、两次失败为 bad、K=8 容量和完整 160 位 XOR 排序；支持响应/入站 query 更新、坏节点替换、local node 拒绝与 closest good nodes。4 个纯单元测试覆盖新增、重复更新、健康过滤、距离排序、坏节点替换和满表拒绝。当前只实现单 bucket，尚未按本地 node ID 分裂，因此还未接 actor 入站 `find_node/get_peers`。
- [x] 补齐 `RoutingTable6` 的本地 bucket 分裂：满且无 bad node 时，仅包含本地 node ID 的 range 可按下一个最高有效位拆分并重分配既有节点，支持连续分裂；远离本地 ID 的满 bucket 保持拒绝。7 个 IPv6 routing 测试覆盖一次/连续分裂、远端不分裂，以及既有 health/closest 行为。当前尚未实现 IPv6 bucket refresh/持久化，也未接 actor 入站 `find_node/get_peers`。
- [x] 将 `RoutingTable6` 接入 actor state 与 IPv6 receive loop：合法入站 ping/find_node 记录查询方，匹配的 outbound PingResponse 将 responder 记为 good；入站 `find_node` 返回仅含 `nodes6` 的 K=8 closest-good 结果。`::1` 测试先验证空表返回存在但为空的 `nodes6`，再通过 `ping6` 验证节点并确认后续查询返回该 compact node。当前尚未接 IPv6 `get_peers` 入站服务、refresh 或持久化。
- [x] 实现 IPv6 入站 `get_peers` miss：记录查询方，按完整 IPv6 源 IP 使用共享 rotating `TokenManager` 签发 announce token，并返回仅含 `nodes6` 的 closest-good 节点响应；匹配的 outbound IPv6 get_peers node/values response 也会将 responder 记为 good。token 单元测试验证完整 128 位地址隔离和 IPv4/IPv6 隔离，`::1` runtime 测试验证 token、nodes6 与清理状态。当前尚无 IPv6 peer values store 或 announce_peer。
- [x] 增加独立 `PeerStore6` 并接入 IPv6 actor：有效 token 的 `announce_peer` 按显式端口或 `implied_port` 保存、去重并刷新时间，无效 token 返回 protocol error；后续同 info hash 的 `get_peers` 命中时返回仅含 `values6` 的响应，miss 继续返回 `nodes6`。3 个 store 测试覆盖端口、token、去重与 TTL 边界，`::1` 实战覆盖 get_peers→announce→values6 闭环。当前 actor maintenance 尚未调用 IPv6 peer TTL cleanup。
- [x] actor maintenance 统一清理 IPv4/IPv6 peer stores，并将两族过期数量汇总进 `MaintenanceResult.expired_peers`；手动 maintenance 与周期 tick 使用同一显式 `now/ttl` helper。纯测试验证 TTL 边界同时保留两族、下一秒合计清理 2 条，原 IPv4 actor maintenance/ping batch 回归继续通过。
- [x] 增加 IPv6 routing snapshot 导出与独立原子缓存：actor 只导出稳定排序的 good `RoutingNodeSnapshot6`，`RuntimeDataManager` 使用 `dht-routing6.json` 与 `.routing.tmp` 保存/替换，校验非零端口及重复 node ID/地址；缺失文件返回空列表。独立文件保持旧 `dht-routing.json` 裸数组 schema 完全不变。当前尚未在生产启动时加载/合并 IPv6 snapshot。
- [x] 完成生产 IPv6 routing snapshot 恢复闭环：direct magnet 启动同时加载 IPv4/IPv6 快照，IPv6 显式 seeds 按 node ID 或 endpoint 冲突优先于缓存；只要合并后存在 IPv6 seed（包括仅缓存恢复）就绑定 IPv6 socket，退出前分别原子保存两族 good nodes。11 个 `torrent_runner` 测试覆盖双族显式优先、仅 IPv6 缓存触发 socket，以及 verified IPv6 node 保存/加载。
- [x] 为 `RoutingTable6` 补齐陈旧桶刷新状态与计划：bucket 在新增、坏节点替换或分裂时记录变化时间，恰好 15 分钟后为每个 stale range 生成范围内随机 target；只有至少一个合法响应且原 range 仍精确存在时才确认刷新，避免旧 plan 误更新已 split 的新桶。2 个新增纯测试覆盖时间边界、target 范围、零响应和旧 range；当前尚未接 IPv6 runtime refresh 驱动。
- [x] 接入 IPv6 单桶 refresh actor 路径：从 `RoutingTable6` 选择 target 最近的 good seeds，以 `want=[n6]` 逐步发送 `find_node`，跟随响应 `nodes6`，按成功响应数回写原 bucket range；匹配响应的 responder 同时刷新为 good。`::1` UDP 测试先用 `ping6` 建立 verified routing seed，再确认 refresh 查询、结果与回写链路；当前尚未增加 stale bucket coordinator 或周期 timer。
- [x] 增加 IPv6 stale bucket coordinator：actor 先快照 `RoutingTable6` 当前全部 refresh plans，再由 handle 顺序执行每个 `refresh_bucket6` 并保留 plan/result 关联；空表不生成计划也不发送 UDP，同一轮不会因 lookup 引发的 routing 变化重新规划。扩展 `::1` 测试覆盖空计划与单桶成功执行；当前尚未启动周期 timer。
- [x] 将周期 bucket refresh 驱动扩展为双地址族：每个 tick 先完整执行 IPv4 coordinator，再执行 IPv6 coordinator，二者共享同一轮显式 `now`，下一次 tick 必须等待本轮两族 lookup 完成，因此不会产生重叠 refresh；IPv4-only runtime 的 IPv6 空计划保持零 UDP。双族 coordinator 测试验证 IPv4 空结果与 IPv6 成功结果独立返回，既有 weak sender 生命周期测试确认 timer 不阻止 actor 退出。
- [x] 修复 peer wire `PORT` 候选 collector 遗留的 IPv6 硬拒绝：按 `SocketAddr` 地址族分别调用 `ping`/`ping6`，IPv6 匹配响应由 actor 更新 `RoutingTable6`，任务结果独立保留 `verified_dht_nodes6`；两族 endpoint 均在 ping 前去重，失败继续保留原地址与错误。双 loopback 测试验证各发送一次 ping、分别记录 compact node 且无误报失败。下一步进行 `values6` peer 到真实 TCP 下载的本地实战。
- [x] 完成 `values6` IPv6 peer 本地下载实战：CLI 通过 `--dht-seed6` 联系 `[::1]` DHT seed，请求携带 `want=[n6]`，将响应中的 compact IPv6 peer 转为候选；同一 `[::1]` TCP peer 先完成 BEP 10/BEP 9 metadata 交换，再建立下载 session 返回一个 SHA-1 正确的 piece。端到端测试确认文件完整落盘，并将远端 peer ID、IPv6 地址、DHT 来源与成功时间写入 peer cache。
- [x] 修复 shared runtime magnet 发现仍只遍历 IPv4 seeds 的缺口：`discover_and_announce` 并发执行 `discover`/`discover6`，再用统一 lookup 合并器分别保留 peers/nodes/tokens 与查询数；IPv4 token 继续沿用既有 announce 路径，IPv6 token 暂只保留。双 socket 测试验证仅配置 IPv6 seed 时 shared 调用仍返回 `values6` peer 和 token；下一步实现 outbound IPv6 `announce_peer`。
- [x] 实现 outbound IPv6 `announce_peer`：`AnnounceToken6` 保持 token 与签发它的 `CompactNode6` 绑定，通过 IPv6 socket 发送显式 peer port，复用双地址族 transaction key 与统一 announce waiter 校验 responder node ID；结果使用独立 `AnnounceResult6`/`AnnounceFailure6`，runner 分开报告两族失败。`::1` 往返测试验证 info hash、原始 token、端口与成功节点，IPv4-only runtime 测试验证缺少 IPv6 socket 返回带目标节点的 IO failure。
- [x] 让 direct magnet runtime 与 shared runtime 保持双族 announce 一致：CLI `--dht-seed6` 路径不再只调用 discovery，而是在持久化 routing snapshot 和关闭临时 actor 前执行 `discover_and_announce`，并分别报告 IPv4/IPv6 announce failure。扩展端到端测试确认 `[::1]` seed 在返回 `values6`/`token6` 后收到携带原 token 与非零监听端口的 announce，随后 IPv6 TCP metadata/piece 下载仍完整落盘。
- [x] 完成 BEP 32 分支收尾审计：646 个 lib 测试与 `tests/` 下 10 个集成 target 全部通过。审计同时修复 `task_manager_tools_test` 固定占用 8101 的隔离问题：动态预留同时可用的 TCP/UDP 端口，并只改临时 torrent 顶层 announce/announce-list，保持原始 `info` 内容不变；在 8101 已被外部 lab 占用时仍通过。计划内 BEP 32 到此完成，公网 bootstrap 继续暂缓。

## BEP 7：IPv6 Tracker Extension

- [x] 增加独立 `parse_compact_ipv6_peers`：将 `peers6` 的连续 18 字节记录解析为 16 字节 IPv6 地址与 2 字节大端端口，复用 BEP 32 compact contact 校验并拒绝非 18 倍数长度和零端口。2 个纯测试覆盖双 peer、网络字节序、截断和零端口；当前尚未接入 tracker response 字段。
- [x] 将可选 `peers6` 接入 HTTP tracker 成功响应：保留既有必需 `peers` 语义，先转换 IPv4 候选，再把 compact IPv6 endpoint 追加为无 peer ID 的统一 `PeerInfo`；字段出现但不是原始字节串、记录截断或零端口时拒绝响应。2 个 response 测试覆盖双族顺序合并与错误输入。
- [x] 增加本地 HTTP tracker 到 IPv6 TCP peer 的 CLI 级 magnet 实战：tracker 返回必需的空 `peers` 与单条 18 字节 `peers6`，客户端通过 `[::1]` 依次完成 BEP 9 metadata 和文件 piece 下载、SHA-1 校验及 tracker 来源 peer 缓存，证明 `peers6` 已进入生产连接路径。当前 tracker 本身仍使用 IPv4 HTTP 监听。
- [x] 验证 IPv6 literal HTTP tracker：真实 reqwest client 请求 `http://[::1]:port/announce`，本地 tracker 确认 IPv6 TCP 来源、announce 路径、`started` 和监听端口，再返回 IPv4 compact peer 并完成统一响应解析。测试 client 显式 `no_proxy`，避免本机代理截获 loopback 请求；生产默认 client 继续尊重用户代理配置。
- [x] 将 UDP tracker URL 和 DNS 解析扩展为双地址族：接受带方括号的 `udp://[IPv6]:port/announce` literal 并直接构造 `SocketAddrV6`，域名继续优先首个 IPv4 结果、无 IPv4 时回退首个 IPv6，空结果明确报错。4 个定向测试覆盖 IPv4 回归、IPv6 literal 绕过 DNS、IPv4 优先和 IPv6-only DNS。
- [x] 将真实 UDP tracker transport 扩展为双地址族：按目标 `SocketAddr` 对 IPv4 绑定 `0.0.0.0:0`、对 IPv6 绑定 `[::]:0`，发送与来源地址精确匹配逻辑保持不变。IPv4/IPv6 loopback 测试分别完成单次 datagram 请求响应。
- [x] 用默认 UDP tracker client 对本地 `udp://[::1]:port/announce` 完成真实 connect→announce：mock tracker 校验 IPv6 来源、16 字节 connect、返回 connection ID 后的 98 字节 announce、started 事件、info hash、peer ID、left 与监听端口，证明两阶段 IPv6 transport 闭环。
- [x] 对照 BEP 7 英文原文纠正 UDP response 边界：18 字节 `peers6` 是 bencoded compact tracker response 字段，不是 BEP 15 UDP announce response 的地址族切换规则；撤回按 IPv6 UDP tracker 解析 18 字节 peers 的错误推断，保留正确的 IPv6 UDP connect→announce transport，响应继续按 BEP 15 的 6 字节 IPv4 peer 记录解析。
- [x] 增加 UDP transport 显式 source bind 原语：`exchange_from` 接受本地 `IpAddr`，先绑定 `source_ip:0` 再向 tracker 发包，源地址与目标地址族不一致时在网络 I/O 前拒绝；默认 `exchange` 继续按目标地址族绑定 unspecified 地址并复用同一收发实现。4 个定向测试覆盖默认 IPv4/IPv6、本地 `[::1]` 来源实测及跨族错误；尚未接入多地址 announce 调度。
- [x] 增加固定来源的 `SourceBoundUdpTrackerClient`：每个实例拥有独立 `UdpTrackerClient` connection-ID 状态和固定 source transport，connect 与 announce 因而始终从同一 IP 发出，不同本地地址通过不同实例避免错误共享 connection ID。`[::1]` 真实两阶段测试确认 tracker 在两个请求上观察到相同 IPv6 来源并正常返回 peer；本地地址枚举与多实例调度尚未接入。
- [x] 修复 UDP announce `key` 生命周期：`RandomUdpTrackerIdGenerator` 在创建时生成并保存一个 32-bit 随机 key，后续 announce 始终复用，transaction ID 仍逐次随机；`with_key` 允许多个 source-bound client 共享同一 torrent-session key。稳定性测试覆盖同一 generator 连续读取；多来源 client 的共享构造留待调度步骤。
- [x] 为固定来源 UDP client 增加地址族感知的 tracker 解析：IPv4 source 从双栈 DNS 选择首个 IPv4 目标，IPv6 source 选择首个 IPv6 目标，literal 或 DNS 缺少同族地址时明确拒绝；默认 client 仍保留 IPv4 优先、无 IPv4 时回退 IPv6 的兼容策略。2 个 mock DNS 测试覆盖双栈选择与缺族错误，`[::1]` 真实 source-bound 生命周期回归通过。
- [x] 增加 `SourceBoundUdpTrackerClients` pool：pool 创建一次 torrent-session key，按 tracker URL 与 source `IpAddr` 懒创建并长期复用固定来源 client；相同组合共享 client/connection ID，不同组合隔离 connection ID，但全部注入相同 announce key。纯状态测试覆盖复用、双地址族/双 tracker 隔离、client 数量及共享 key。
- [x] 为 source-bound pool 增加批量 `request_all`：按输入首次出现顺序去重来源，并发复用对应 client 发起 announce；`join_all` 仍按输入顺序返回带 source IP 的独立 `Result`，单个来源失败不丢弃其他成功响应。真实 `[::1]` 测试输入 IPv6、重复 IPv6 和不兼容 IPv4，确认只发送一次 IPv6 两阶段请求，最终有序保留一项成功和一项错误；自动枚举本地监听地址尚未接入。
- [x] 修正 source-bound pool 的 connection-ID 隔离键：BEP 15 connection ID 同时属于 tracker 与来源地址，client cache 从仅 `source IP` 改为 `(tracker URL, source IP)`；同 tracker/同 source 复用，不同 source 或不同 tracker 均隔离，所有组合仍共享 torrent-session announce key。状态测试覆盖 3 个组合，真实批量 announce 回归通过；现在可安全由单个 torrent 的 TrackerManager 持有该 pool。
- [x] 将 source-bound pool 接入 `TrackerManager`：每个 torrent manager 持有一个共享 pool，并公开 `request_udp_from_sources` 批量入口；方法先强制校验 UDP scheme，目录锁内仅取得按 `(tracker URL, source IP)` 隔离的 client handle，随后由每个 client 自己的锁保护 connection-ID 并在池锁外等待网络。边界测试覆盖 UDP 空来源无网络返回及 HTTP URL 拒绝；现有单地址 `request()` API 保持不变，生命周期尚未提供来源列表。
- [x] 增加 torrent runner 的显式 tracker source 验证：只接受 specified unicast 地址，拒绝 unspecified、multicast、IPv4 broadcast 和与 listener 不同地址族的来源；wildcard listener 可覆盖同族显式 IP，具体 listener 只能发布自身 IP，重复项按首次出现去重。2 个纯测试覆盖 wildcard/具体绑定、顺序去重、跨族、非法地址与空列表；默认流程尚未提供显式来源，因此不会盲目枚举或发布网卡地址。
- [x] 增加可重复 CLI `--tracker-source <IP>`：与 `--dht-seed6` 可任意交错，保留输入顺序；只接受无端口的 IPv4/IPv6 specified unicast，拒绝主机名、socket、unspecified、multicast 和 IPv4 broadcast。2 个 CLI 测试覆盖双地址族重复参数、与 DHT seed 混排及全部错误边界。
- [x] 将 CLI tracker sources 传入 torrent preparation：新增带来源列表的 run/prepare 兼容入口，旧 API 继续传空列表；listener 绑定成功后立即执行 scope 验证，验证结果存入 `TorrentTaskInput`，DHT 与非 DHT CLI 分支均已接线。配置错误会在 lifecycle 启动前返回。
- [x] 将显式来源接入初始 UDP tracker tier announce：`request_tiers_from_sources` 保留原 tier 顺序、started 去重、成功 tracker 前移和失败 fallback；每个 UDP 候选执行批量来源请求，成功响应取最短 interval 并按 endpoint 合并 peers，部分来源失败不阻塞、全部失败才尝试下一 tracker。纯测试覆盖 interval/peer 合并、部分失败和空结果；`run_torrent_task` 仅在来源列表非空时切换初始 announce，旧路径不变。
- [x] 将显式来源接入 peer replenishment：`run_bep03_lifecycle` 把来源列表传给 watcher，低于 outbound session 目标且满足限频条件时，非空来源使用 `request_tiers_from_sources`，空列表继续原请求路径。4 个 replenishment 定向测试全部通过，覆盖 session 阈值、active 降低、初始零连接和配置来源时切换 source-aware tiers。
- [x] 将显式来源接入常规周期 announce：`run_periodic_announces` 保存 lifecycle 传入的来源列表，每次 interval 到期时非空来源经 `request_tiers_from_sources` 发起 UDP announce，空列表保持原 tier 请求。真实本地 UDP tracker 测试确认周期请求使用配置的回环来源、connect/announce 来源 IP 一致且 event 为 none；受限沙箱禁止本地 UDP bind，因此该测试需在允许 loopback socket 的环境运行。
- [x] 将显式来源接入 completed announce：保留原 `request_completed` 兼容入口，新增 `request_completed_from_sources`，两者复用只筛选已成功 started tracker、更新最新 transfer stats 和成功 tracker 前移的事件路径；周期 lifecycle 在 `left` 首次变为 0 时按来源列表选择入口，原有状态机继续保证 completed 只发送一次。真实本地 UDP tracker 测试确认来源 IP、`downloaded/uploaded/left = 5/2/0` 及 event code 1。
- [x] 将显式来源接入 stopped announce：`run_periodic_announces` 的两个 shutdown 出口在来源列表非空时把 source slice 传给 started-tracker 事件路径，空列表继续原请求；进入循环前已停止与 interval 等待中停止都会先刷新最新 transfer stats。真实本地 UDP tracker 测试覆盖前一出口，确认来源 IP、`downloaded/uploaded/left = 5/2/3` 及 event code 3；既有等待中停止测试继续回归后一出口。至此 UDP tracker 的显式来源 lifecycle 已闭环。
- [x] 增加 HTTP tracker 单来源 bind 原语：`TrackerHttpClient::get_from` 为 source-aware client 能力，默认实现明确拒绝；reqwest 实现使用 `ClientBuilder::local_address` 并禁用代理后直连 tracker，避免来源地址只绑定到代理 hop。`TrackerManager::request_http_from_source` 复用原 URL 参数、bencode 与 response 解析。真实 `[::1]` HTTP tracker 测试确认远端观察到 IPv6 loopback 来源并成功解析空 `peers`/`peers6`。
- [x] 将 HTTP 多来源请求接入 tier/lifecycle：`request_http_from_sources` 按首次出现去重来源并逐项调用 source-bound HTTP 原语，复用 UDP 的合并规则取成功响应最短 interval、按 peer endpoint 去重，保留部分成功，全部失败才由 tier 尝试下一 tracker。初始、peer replenishment、常规周期、completed 和 stopped 已共用 `request_tiers_from_sources`，无需增加分叉。mock source client 测试覆盖 4 项输入中的重复来源、2 项成功、1 项失败、started event、interval 和 peer 合并。
- [x] 补齐 BEP 7 多地址 announce key：`TrackerManager` 为每个 torrent session 生成一次随机 `u32`，同时注入 source-bound UDP client pool，并在每个 source-aware HTTP URL 上追加同一个十进制 `key`；普通未配置来源的 HTTP 路径保持不变。HTTP 多来源测试确认 3 个去重来源的 key 存在、相等且可解析为 32-bit 整数，满足多接口统计身份稳定性。
- [x] 修复 IPv6 `--tracker-source` 被默认 IPv4 peer listener 拒绝的问题：preparation 根据来源地址族选择 wildcard listener，空列表/纯 IPv4 保持 `0.0.0.0`，纯 IPv6 改为 `[::]`；共享 listener 当前仍只绑定一个地址族，因此混合 IPv4/IPv6 来源在绑定前明确拒绝，不依赖平台相关的 IPv4-mapped IPv6 行为。纯函数测试覆盖三种选择及混合错误，真实 `[::]:0` 测试确认 `::1` 来源通过 listener scope 校验。
- [x] 将进程内多 torrent 改为共用一个 `TcpListener`：`SharedPeerListener` 以 `Arc` 持有唯一 socket 和 info-hash 路由表，后台统一 accept 并预读 68 字节 handshake，再把 stream、远端地址和原始 handshake 投递给对应 torrent；torrent continuation 不重复读取 handshake，继续复用 bitfield、DHT `PORT`、扩展握手及 session 状态机。`TorrentTaskManager` 首次启动时在异步锁内 bind，后续任务 clone 同一句柄并注册独立有界 receiver，任务结束注销路由。真实 TCP 测试覆盖单端口双 info hash 路由、continuation 回写和 manager listener 复用。
- [x] 完成 BEP 7 分支收尾审计并提交 `b84a42a`：674 个 lib 测试、5 个 CLI 测试及 `tests/` 下 10 个集成 target 全部通过。完整回归覆盖 IPv4/IPv6 tracker、source-aware started/periodic/completed/stopped、magnet CLI、双 torrent 并发下载与共享 listener 路由；计划内 BEP 7 到此完成。

测试速度优化（不缩短生产 timeout）：

- [x] `ReqwestTrackerHttpClient` 改为第一次真实 HTTP announce 时才构造 `reqwest::Client`；`start_prepared` 测试通过可控 runner 聚焦共享状态与停止状态机，耗时由约 11.26s 降为 0.00s。
- [x] 拆分 `manager_starts_torrent_from_source_and_does_not_register_invalid_source`：missing source 与“不注册任务”保留为模块单元测试；有效 source 迁到 `tests/task_manager_tools_test.rs`，测试内启动 `tools/bep03-lab/tracker.mjs`，使用工具已有的 BEP 15 UDP fixture 等待真实 `peer started` announce 后验证注册/共享状态。原 HTTP fixture 的约 13.5s 耗时来自 `reqwest::Client::new()` 读取系统代理而非测试行为；改用同一真实工具的 UDP 路径后约 0.39s，且不改变生产代理配置或 timeout。
- [x] 优化 lifecycle 的 PEX 集成式单元测试：初始 peer 不再固定保活 1s，而是通过共享 `Notify` 等待 introduced peer 完成握手；保持“初始连接在线直到 PEX peer 连通”的因果关系，不缩短生产 timeout。
- [x] 重新测量全部单元测试：550 个测试由约 10.8s 降至约 0.59s（约 94.5%）；剩余波动主要来自真实 DHT TTL 跨秒验证。为避免仅追求计时而引入测试时钟架构，速度专项到此结束，恢复 `tools/bep05-lab`。
- [x] 修复 magnet CLI 二次启动测试的持久化竞态：piece 文件写入先于 `.rbittorrent` 状态保存，原测试只等待输出文件后立即杀进程，可能打断状态原子保存；cached-peer resume 与 BEP 53 selection 两条测试现在同时等待输出内容和最终持久化字段，再终止子进程。
- [x] 开始逐项清理严格 clippy：piece 随机写入的两个 `OpenOptions` 明确使用 `truncate(false)`，记录必须保留同一文件内其他 piece 的语义；单文件乱序 piece 与多文件跨边界回归测试覆盖两条路径。
- [x] 统一 compact peer/contact 记录长度校验：IPv4 6 字节与 IPv6 18 字节列表改用 `usize::is_multiple_of` 表达整记录边界，保留截断记录与零端口拒绝语义，并消除 3 个 `manual_is_multiple_of` lint。
- [x] 将 BEP 15 UDP tracker protocol ID 的 `u64` 十六进制字面量按等宽组改写为 `0x0417_2710_1980`；数值与 connect request 的 8 字节大端 wire 格式不变，消除 `unusual_byte_groupings` lint。

## BEP 14：Local Service Discovery

- [x] 实现 LSD announce 纯 codec：编码和解析 `BT-SEARCH * HTTP/1.1`、固定 IPv4/IPv6 multicast `Host`、非零十进制 `Port`、一个或多个 40 字符十六进制 `Infohash` 及可选原始字节 `cookie`；未知 header 忽略、header 名大小写不敏感，并拒绝 CR/LF 注入和超过 1400 字节的数据包。4 个纯测试覆盖双地址族、多 info hash、正常往返与错误边界；尚未接 UDP multicast socket。
- [x] 增加进程共享的 IPv4/IPv6 LSD socket 原语：生产构造器分别绑定 UDP 6771 并加入 `239.192.152.143` 或指定 interface index 的 `ff15::efc0:988f`，发送目标固定为对应 multicast group；接收候选使用 UDP source IP 与 announce `Port`，不传播临时 UDP 源端口，并按原始 cookie 过滤自身回环。双 loopback UDP 测试覆盖两族真实 send/recv 和统一候选转换。
- [x] 实现纯 `LsdAnnounceScheduler`：活跃 info hash 按首次出现去重，尽量合并进不超过 1400 字节的单包；装不下时按游标分批且至少间隔 1 分钟，完整覆盖一轮后等待 5 分钟，空集合不发送。显式时钟测试覆盖两项完整周期、30 项分包、59/60 秒边界和轮询推进；尚未接任务注册与后台循环。
- [x] 实现共享 LSD runtime 与 info-hash router：torrent 注册取得独立有界 peer receiver，未知/重复 info hash 不串线，注销后停止投递；后台在首个注册或周期 tick 上用共享 scheduler 发包，接收端过滤自身 cookie、非法来源及错误地址族，再按 UDP source IP + announce Port 转为统一 `PeerInfo`。真实 loopback UDP 测试覆盖首包发送、入站路由、注销、双 torrent 隔离与 runtime shutdown。
- [x] 将 LSD receiver 接入 tracker/static 两类下载 lifecycle 的统一 peer batch sender，继续复用 endpoint 去重、连接上限、握手校验和失败记录；转发任务随 torrent shutdown 同步退出。`TorrentTaskManager` 与共享 `TcpListener` 同样只持有一个 `SharedLsdService`，prepared task 成功、失败或停止时注销 info-hash route。
- [x] 为 multicast listener 使用 `SO_REUSEADDR`，Unix 同时使用 `SO_REUSEPORT`，IPv6 socket 设为 v6-only；发送前明确选择加入 group 的同一 interface。两个真实 IPv4 socket 同时复用 UDP 6771，并在 loopback `239.192.152.143` group 成功交换 announce。
- [x] 完成 BEP 14 IPv4 本地端到端实战：本地 UDP tracker 明确返回 error，唯一 peer 通过真实 LSD multicast announce 被发现；manager 使用共享 TCP/LSD services 完成 handshake、piece 请求、SHA-1 校验、21 字节文件与任务状态持久化，约 0.13 秒完成，证明 LSD 可作为 primary peer source。IPv6 wire、socket 和 runtime 路径由 `[::1]` 双 socket 测试覆盖；实际 site-local multicast 仍依赖部署环境提供有效 interface index。
- [x] 完成 BEP 14 分支收尾审计：693 个 lib 测试、5 个 CLI 测试及 `tests/` 下 11 个集成 target 全部通过；`cargo check --all-targets`、`cargo fmt --check` 与 `git diff --check` 通过，当前待提交。

## BEP 27：Private Torrents

- [x] 在原始 `info` 字典内严格解析和编码 `private`：缺失或 `0` 视为公开，`1` 视为私有，拒绝其他整数与非整数字段；info hash 继续基于原始 bencode 字节计算。
- [x] 私有 torrent 禁用 DHT、PEX 与 LSD：不注册共享发现服务、不发送 DHT `PORT`、扩展握手不广告 `ut_pex`，但保留 BEP 9 `ut_metadata` 上传能力；公开 torrent 行为保持不变。
- [x] 私有任务只连接当前 tracker 返回的 peer：tracker observation 由单一 reducer 串行归并，同 tracker 响应累积 peer，切换 tracker 时替换允许集合；连接前和握手后都检查当前 scope，过滤排队或连接中的旧来源。
- [x] 多 tracker 私有 torrent 同一时刻只运行一个周期 announce 调度链；当前 tracker 失败后才按 BEP 12 tier 顺序切换，不再并行运行独立 peer replenishment tracker loop。
- [x] tracker 切换使用递增 generation 关闭所有旧会话；outbound、普通 inbound 与共享 `TcpListener` routed inbound 均在握手完成时记录来源 generation，修复“握手完成但 scheduler 尚未接收”窗口把旧连接误认作新 generation 的竞态。
- [x] 私有 magnet 在 metadata 确认 `private=1` 后必须已有成功 tracker announce，否则立即拒绝，不会继续使用 `x.pe`、peer cache 或 DHT 候选。
- [x] 验证公开与私有 torrent 可同时共享进程级 TCP listener、DHT runtime 和 LSD service：公开任务正常注册 DHT/LSD，私有任务不注册且不接收其候选。
- [x] 完成本地实战：真实私有 `.torrent` 通过 UDP tracker 取得唯一 TCP peer，完成 started/completed/stopped、握手、piece SHA-1 校验和文件落盘；双 tracker/双 TCP peer 测试验证旧 tracker 失败后旧连接关闭并只连接新 tracker peer。
- [x] 完成 BEP 27 分支收尾审计：707 个 lib 测试、5 个 CLI 测试及 `tests/` 下 12 个集成 target 全部通过；`cargo check --offline --tests`、`cargo fmt --check` 与 `git diff --check` 通过。计划内 BEP 27 到此完成。

## BEP 47：Padding Files and Extended File Attributes

- [x] 实现独立 `MetainfoFileAttributes` codec：从原始字节串或文本解析 `l/x/h/p` 四个已知标志，允许任意顺序和重复字符，忽略未知字符，拒绝非字符串字段；编码使用稳定 `lxhp` 顺序。2 个纯测试覆盖全部标志、未知/重复字符、空属性与错误类型。当前尚未接入单文件和多文件 metainfo 字段。
- [x] 将 `attr` 接入多文件 `files[]` 条目：字段缺失时使用空属性且重新编码不写出 `attr`，避免改变旧 torrent 表示；字段存在时复用 codec 并保留四个已知语义。新测试覆盖 `p/x` 与未知字符的解析、稳定编码，既有 11 个目录条目解析/往返测试继续通过。当前单文件顶层 `info.attr` 尚未接入。
- [x] 将 `attr` 接入单文件顶层 `info`：`MetainfoFileInfo` 保存属性，缺失时默认空并保持旧编码不新增字段；新增 `MetainfoFileInfo::new(length)` 统一旧调用点的默认构造。有属性测试覆盖 `h/x`、未知字符与稳定编码，旧单文件编码回归确认无属性时省略字段。
- [x] 将可选 `sha1` 提示接入单文件 `info` 与多文件 `files[]`：只接受恰好 20 个原始字节，拒绝错误长度和非字符串类型；存在时按原始 20 字节编码，缺失时不新增字段。测试覆盖两种文件模式、文本恰好 20 字节兼容输入及 19/21 字节边界；下载完整性仍只以 `pieces` 哈希为准。
- [x] 增加多文件 symlink 条目解析与编码：`attr` 含 `l` 时允许省略 `length` 并归一化为 0，显式非零长度拒绝，且必须提供非空安全的 `symlink path`；目标组件复用普通路径规则，拒绝 `.`、`..`、空组件、路径分隔符和 NUL。2 个测试覆盖省略长度往返、非零长度、缺失目标和逃逸目标；目标是否存在于 torrent 内留待下一步跨条目校验。
- [x] 增加 symlink 跨条目目标校验：完整多文件 `info` 解析后，`symlink path` 必须精确匹配同一 `files[]` 中的普通文件；拒绝缺失目标、自身、另一 symlink 与 padding 条目，避免悬空链接和链接环。3 个测试覆盖合法嵌套路径、各类非法目标，以及完整 `MetainfoContent` 确实执行该校验。普通零长度文件仍可作为目标；下一步实现 padding 文件行为。
- [x] 将 padding 文件接入多文件磁盘映射：padding 长度继续占据连续 piece 空间并参与 canonical piece SHA-1，验证成功后不创建目录或文件、不写入磁盘；上传读取同一 piece 时直接合成对应零字节，从而继续服务旧客户端对 padding 区间的请求。真实临时目录测试覆盖普通文件 + padding + 普通文件的 piece 边界、落盘结果和零字节回读；下一步让下载请求调度跳过纯 padding block。
- [x] 让 piece 下载计划跳过完全位于 padding 区间内的 16 KiB block：计划创建时将这些 block 作为零字节预填进既有 `PieceAssembler`，首次发送与断线重发都只使用 `pending_requests()`；跨普通数据/padding 边界的 block 仍完整请求，最终整 piece 继续按 canonical `pieces` SHA-1 校验。测试覆盖 32 KiB piece 的边界 block 请求与零块合并；下一步补 padding 元数据一致性和省略 path 的解析规则。
- [x] 补齐 padding 元数据边界：`attr=p` 条目允许按 BEP 47 省略 `path`，内部以空路径表示且往返继续省略；完整 `files[]` 校验累计偏移，padding 必须从非边界偏移恰好填满当前 piece 的剩余空间，拒绝零长度、piece 起点 padding、未填满和越过边界。2 个测试覆盖省略路径往返及合法/非法长度组合；项目自身创建 metainfo 时仍保留 BEP 3 兼容路径。
- [x] 实现 symlink 安全落盘：仅在全部 piece 均已验证后创建链接，不把“已完成所选 piece”误当成整个 torrent 完成；将 torrent-root-relative `symlink path` 转换为相对链接所在目录的目标，创建所需父目录，并拒绝覆盖已有普通文件或不同目标的链接。Unix 临时目录测试覆盖嵌套链接可读及已有文件保持不变；非 Unix 平台对含 symlink 的 torrent 明确返回不支持。
- [x] 实现 executable 权限语义：Unix 上仅在全部 piece 验证完成后，对单文件 `info.attr=x` 或多文件普通条目增加 owner/group/other 执行位，保留既有读写和特殊权限，并跳过 symlink/padding；非 Unix 保留属性元数据但不修改权限。真实文件测试验证 `0640 -> 0751`。`h` 按协议保留为平台/UI 提示，不重命名 torrent 路径，也不调用未由 BEP 定义的平台隐藏 API。
- [x] 完成 BEP 47 本地 TCP/UDP 端到端下载：32 KiB 首 piece 由 1 字节普通文件和 32767 字节 padding 构成，本地 peer 只收到跨边界的首个 16 KiB request，纯 padding block 由客户端补零；第二个真实 piece 完成后验证两个普通文件内容、padding 未落盘、嵌套 symlink 可读且 executable 文件具有全部执行位。当前发现 `downloaded` 仍按组装后 piece 长度计数，会包含本地补零，下一步修正为实际接收 block 流量。
- [x] 修正 padding 流量统计：`PieceDownloadPlan` 单独累计首次实际收到的 peer block 字节，排除预填零块和重复 block；session 将该计数随完整逻辑 piece 传给 `FileManager`，而 `left` 仍按包含 padding 的 piece 空间推进。单元测试验证预填后为 0、收到跨边界 block 后为 16 KiB，端到端验证逻辑大小 32769 字节时 `downloaded=16385`。
- [x] 完成 BEP 47 分支收尾审计：724 个 lib 测试、5 个 CLI 测试及 `tests/` 下 13 个集成 target 全部通过；`cargo check --offline --all-targets`、`cargo fmt --check` 与 `git diff --check` 通过。计划内 BEP 47 到此完成。

## BEP 29：uTorrent Transport Protocol

- [x] 实现 uTP version 1 固定 20 字节基础头 codec：首字节按高 4 位 packet type、低 4 位 version 编解码，支持 `DATA/FIN/STATE/RESET/SYN` 五种类型，其余整数使用网络字节序。首个小步骤只编码 `extension=0`；2 个纯测试覆盖精确 wire bytes、往返、短包、未知 type 和错误 version，扩展链由下一步骤接入。
- [x] 实现 uTP extension 链与 Selective ACK wire codec：基础头指向首扩展，每项按 `next type + u8 length + payload` 串联，链结束后的剩余字节作为 DATA payload；SACK 类型 1 强制至少 4 字节且为 4 的倍数，未知非零扩展按长度安全解析并原样保留。2 个测试覆盖 SACK→未知扩展→payload 精确布局和往返，以及非法 SACK 长度、截断扩展头/数据；尚未把 SACK bitmask 映射为 packet sequence ACK。
- [x] 实现 Selective ACK bitmask 到 16-bit packet sequence 的映射：每字节最低位起按 wire 顺序映射，首 bit 对应 `ack_nr + 2`，明确跳过假定缺失的 `ack_nr + 1`，并使用 wrapping addition 支持 `65535 -> 0`。2 个测试覆盖同一字节稀疏 bit、跨字节 bit、序号回绕及错误扩展类型；发送窗口外序号留给连接状态过滤。
- [x] 实现纯 SYN→STATE 发起/接受握手状态：发起方固定从 `seq_nr=1` 开始并派生方向连接 ID，接收方按 SYN ID 反向配置 send/receive ID、使用注入的随机初始序号回复 STATE，发起方严格校验空 STATE、连接 ID 与 ACK 后进入 Connected；所有 16-bit ID/sequence 加法支持回绕。2 个测试覆盖完整状态与 `65535 -> 0`、错误 type、SYN payload、STATE ID/ACK；接收方收到首个 DATA 后的 Connected 转换及真实 UDP 交换留待下一步。
- [x] 实现接收方首 DATA 状态转换与一次性 UDP 握手原语：`connect_once` 在调用方 socket 上发送 SYN 并只接受指定 endpoint 的 STATE，`accept_once` 从首个 datagram 派生连接并回复；接收方仅在首个非空 DATA 的 connection ID、连续 sequence 与 ACK 全部正确后进入 Connected。纯状态测试覆盖成功与四类错误；本地 `127.0.0.1` SYN→STATE→DATA 测试已实跑通过。当前没有 timeout 或重传。
- [x] 实现单包发送窗口的 DATA→STATE ACK 状态：发送非空 DATA 时消耗一个 packet sequence 并记录待确认序号，接收连续 DATA 后用空 STATE 累计确认且不消耗自身 sequence，发送方严格校验 packet type、方向 connection ID 和 ACK number 后释放窗口。2 个纯测试覆盖成功往返、序号不变、第二个未确认 DATA、错误 type/ID/ACK；扩展后的本地 `127.0.0.1` UDP ACK 往返已实跑通过。
- [x] 将单包待确认状态扩展为按发送顺序保存完整 DATA packet 的 in-flight 队列：允许连续生成多个 DATA，收到累计 `ack_nr` 后释放队首到该序号的全部 packet，并通过队列位置而非普通整数大小判断顺序，从而正确支持 `65535 → 0` 回绕。3 个定向测试覆盖三包部分/最终确认、回绕累计确认及错误 STATE；暂未根据远端 `wnd_size` 或拥塞窗口限制队列，下一步处理乱序 DATA 与 SACK ACK。
- [x] 实现 32-packet 乱序接收窗口与 Selective ACK 状态：超前 DATA 暂存且不推进累计 `ack_nr`，STATE 用 4 字节 LSB-first SACK 标记已收到序号；缺口补齐后连续消费缓存并按序交付 payload。发送方组合累计 ACK 与 SACK 从完整 in-flight 队列移除已确认包，并接受 `ack_nr = 队首 - 1` 的合法重复 ACK。3 个定向测试覆盖 `2,4,3` 乱序/重复/顺序交付、窗口外拒绝，以及 ACK 2 + SACK 4 仅留下 3；下一步根据 ACK/SACK 识别丢包并选择重传 packet。
- [x] 实现快速丢包识别与待重传选择：若某个 in-flight DATA 后已有至少 3 个包被 SACK，则将该原始 packet 加入待重传队列；连续收到 3 个相同累计 ACK 时同样选择 `ack_nr + 1`。待重传队列按 sequence 去重，取出时返回原 sequence/payload，已确认 packet 会失效。2 个定向测试覆盖 SACK 3/4/5 选择缺失 2，以及第三个重复 ACK 1 选择 2；尚未实际重新发送、记录发送次数或将拥塞窗口减半，下一步实现 retransmit 发送状态与次数。
- [x] 实现重传 packet 准备与发送次数状态：每个新 DATA 记录首次发送次数 1；准备重传时保留原 sequence/payload，刷新 timestamp、timestamp difference、advertised window 与当前反向 ACK，并将次数增至 2；packet 被累计 ACK/SACK 清除时同步删除次数，避免 sequence 回绕复用旧状态。快速丢包测试同时验证刷新字段、计数及重传队列只取一次；下一步用本地 UDP 主动丢弃一个 DATA，走通 SACK 检测、真实重发和最终累计 ACK。
- [x] 完成本地 UDP 主动丢包与真实重传：客户端生成 DATA 2–6、故意不发送 3，服务端收到 2/4/5/6 后渐进返回 SACK，客户端在第三个后继确认后重发原 DATA 3，服务端补齐缺口并累计 ACK 到 6，payload 最终按 2/3/4/5/6 交付。实测修复了稀疏 in-flight 的累计 ACK 校验：单独保存最后累计确认号，并按已发送 sequence 范围接受跨越已被 SACK 删除 packet 的 ACK。下一步实现 RTT/RTO 计算和 timeout 重传。
- [x] 实现 RTT/RTT variance 与基础 RTO 估算：ACK 处理可注入当前微秒时间，对累计 ACK 和 SACK 新确认、且只发送过一次的 DATA 计算 packet RTT；依 BEP 公式以 1/8 平滑 RTT、1/4 平滑偏差，RTO 取 `max(rtt + 4*rtt_var, 500ms)`，初始值为 1000ms。测试验证 800ms、400ms 两个样本得到 100/200/900ms 与 137/225/1037ms，并确认重传包 ACK 不更新估算；下一步实现无包到达超过 RTO 时的 timeout 检测、翻倍和最旧包重传。
- [x] 实现纯 timeout 检测、指数退避和最旧 DATA 重传：每次发送及有效接收刷新 32-bit wrapping 微秒活动时间；有 in-flight DATA 且静默时间达到 RTO 时重传队首 packet、刷新头字段和发送次数，并将连续 timeout 的 RTO 翻倍；有效 ACK/接收 DATA 将连续 timeout 计数归零。测试覆盖 1000ms 边界前后、第二次 2000ms 等待、RTO 1000→2000→4000、始终重传 oldest，以及 ACK 后无 in-flight 不再触发。下一步接 Tokio timeout 驱动，并按 BEP 在超时时把 packet size/max window 降到 150 字节。
- [x] 实现 timeout 后的最小发送探测窗口：连接保存 packet size 与 max window，新 DATA 必须同时满足单 packet payload 上限及 `cur_window + payload <= max_window`；timeout 将两者降为 BEP 规定的 150 字节，已有较大 DATA 仍保持原 packet 边界重传。测试验证 4096→150 状态变化、151 字节 packet 拒绝，以及 140 字节 packet 因现有 11 字节 in-flight 导致总窗口 151 而拒绝。当前构造参数暂作为初始 packet/max window，后续拥塞控制步骤再拆分远端 advertised window 与本地 max window；下一步接 Tokio timeout 驱动。
- [x] 接入单 DATA 的 Tokio timeout/ACK 驱动：先发送编码后的 DATA，再按可注入等待策略等待指定 endpoint 的 UDP datagram；超时调用纯状态机重传 oldest DATA，收到响应后解码并以注入微秒时钟处理 ACK。首版本 `start_paused` 与 OS UDP 投递存在汇总测试竞态，改为真实 20ms 测试等待、协议时钟仍注入 1000ms 后，单测与 23 个 BEP 29 汇总测试均通过。生产调用应传入当前连接 RTO；当前原语独占 socket 接收并把意外 endpoint 视为错误，共享 UDP listener/demux 留到可靠 stream 集成阶段。
- [x] 实现 delay-based 拥塞控制的两分钟基线：收到 packet 时计算 `reply_micro = now - peer timestamp`，按本地 wrapping 微秒时间保存最近 120 秒的 `timestamp_difference_microseconds` 样本，最低值作为 `base_delay`，当前样本减基线得到 `our_delay`。测试覆盖 50/80/90ms 样本、30/10/0ms 排队延迟，以及最低样本越过两分钟边界后的基线上移；本步只建立测量，不调整 max window。下一步把 timing observation 接入 ACK/DATA 收包路径，并实现 100ms target 的窗口增减公式。
- [x] 将 timing observation 接入 DATA 与带本地时钟的 STATE ACK 收包，并实现 100ms target 窗口公式：使用 3000 bytes/RTT 最大增长，按 `3000 × (target-our_delay)/target × acked_bytes/max_window` 调整并将负窗口钳制为 0；低延迟确认 1000/4000 bytes 时窗口增至 4750，高于目标 100ms 时降至 3250。快速丢包新入重传队列时另将 max window 减半，测试验证 4096→2048；timeout 降到 150 后确认 5 字节低延迟 packet 可恢复到 250。规范公式与其后关于 off_target 正负效果的英文句子互相矛盾，本实现依据公式、`target-our_delay` 定义及高延迟应 throttle back 的目标。下一步拆分并应用远端 advertised `wnd_size`，限制实际发送窗口。
- [x] 拆分并应用远端 advertised `wnd_size`：发起方从握手 STATE、接受方从 SYN 初始化 peer window，之后每个有效 DATA/STATE 更新；新 DATA 要求 `cur_window + payload <= min(local max_window, peer_wnd_size)`，而函数参数继续只写入本端 header 的 advertised receive window。测试验证本地窗口 4000/远端 500 时 in-flight 400 后拒绝 101，以及 ACK 将远端窗口更新为 200 后拒绝 201、允许 200；下一步处理 zero-window probe/persist 行为，再进入 FIN/RESET 关闭状态。
- [x] 实现保守 zero-window probe/update：BEP 29 没有定义 TCP 式越过 `wnd_size=0` 发送 1 字节 DATA，因此远端零窗口继续严格阻止应用数据；仅在 Connected、peer window 为 0 且没有 in-flight DATA 时构造空 ST_STATE probe，不消耗 sequence。对应 STATE update 严格校验 connection ID 与当前累计 ACK，更新 peer window/timing；测试验证窗口 0 时 DATA 拒绝、probe `seq_nr` 不变，以及窗口恢复到 200 后发送恢复。该 probe 是不违反 wire/flow-control 的保守互操作策略，不宣称是 BEP 强制行为；下一步实现 FIN/RESET 关闭状态。
- [x] 实现首个有序优雅关闭闭环：发送端发送空 ST_FIN，FIN 消耗一个 sequence 并进入 `FinSent`；接收端严格校验 type、空 payload、connection ID、sequence window 与 ACK，回复不消耗 sequence 的空 ST_STATE，发送端收到对 FIN sequence 的 ACK 后关闭。测试覆盖正常关闭、关闭后禁止 DATA 及错误 payload/ID/sequence。
- [x] 实现 `eof_pkt` 与乱序 FIN 收尾：允许发送端在尚有 in-flight DATA 时把 FIN 排在最后；接收端若先收到窗口内 FIN，记录其 sequence、进入 `FinReceived`，保持累计 ACK 在缺口前并用 SACK 同时标记已缓存 DATA 与 FIN。缺失 DATA 补齐并排空到 `eof_pkt - 1` 后，累计 ACK 才越过 FIN 并关闭；FIN 之后更大的 DATA 被拒绝。发送端收到最终 FIN ACK 时同步清空已累计确认的 DATA 状态。测试覆盖 DATA 4、FIN 5 先于 DATA 3 到达以及有序 FIN 也记录 EOF；下一步实现 FIN timeout 重传，之后实现 ST_RESET。
- [x] 实现 FIN timeout 重传：发送端保存待确认的完整 ST_FIN 并纳入 transmission count；`handle_timeout` 保持最旧 DATA 优先，DATA 队列为空时重传 FIN，保留原 packet type/connection ID/sequence/payload，仅刷新 timestamp、timestamp difference、advertised window 与当前 ACK。FIN timeout 沿用指数 RTO 和拥塞窗口回落，测试验证边界前不触发、sequence 不变、发送次数 1→2→3、RTO 1000→2000→4000，以及 FIN ACK 后清除 timeout 状态并停止重传。下一步实现 ST_RESET。
- [x] 实现 ST_RESET 强制终止：本端可从任意未终止 phase 构造空 RESET，使用最后发送 sequence 与当前累计 ACK、不消耗 sequence、不进入可靠重传队列，随后立即进入独立 `Reset` 终态；收到 RESET 时严格校验 type、空 payload 与接收 connection ID，不回复 ACK，并统一丢弃 in-flight DATA/FIN、乱序缓存、未读取 payload、SACK/重传/timeout 状态。2 个测试覆盖主动及被动立即终止、无后续 timeout，以及错误 type/payload/ID 不污染原状态。下一步扩展可靠字节流与共享 UDP demux。
- [x] 实现可靠字节流的首个 packet queue 原语：`queue_bytes` 借用应用字节，按当前 `packet_size` 分段，并将本轮总量限制为 `min(max_window, peer_wnd_size) - in_flight_bytes`；返回拥有 DATA packets 和 `bytes_queued` 偏移的 `UtpSendBatch`，调用者可在 ACK 释放窗口后从未排队尾部继续。空输入或零可用窗口返回空 batch 且不消耗 sequence，非 Connected phase 明确报错；内部复用 `send_data` 作为 sequence、tracking 和单包校验的唯一实现。2 个测试覆盖 4 字节分段/7 字节部分窗口/ACK 后续传，以及零窗口暂停和 RESET 后拒绝。下一步把 batch 接入 UDP send/ACK/timeout 驱动，再设计共享 UDP demux。
- [x] 将 `UtpSendBatch` 接入 UDP send/ACK/timeout 驱动：`send_batch_until_ack_with_clock` 先验证每个非空 DATA 仍属于当前 in-flight 队列，再一次发送 batch 全部 packet；接收循环只接受指定 endpoint，处理累计/SACK ACK，并在 ACK 触发 fast-loss 时立即发送 pending retransmission，等待超时时复用 `handle_timeout`。完成条件只检查本 batch sequence；空 batch 无 I/O 成功返回，已确认的 stale batch 在发送前拒绝。2 个 Tokio 本地端口测试覆盖 sequence 3–6 批量发送、丢 3 后由 4/5/6 三次 SACK 触发快速重传并最终累计 ACK，以及空/stale 边界。当前驱动仍独占 socket 的 `recv_from`；下一步实现多批次自动续传，再设计共享 UDP demux。
- [x] 实现应用字节的多批次自动续传：`send_bytes_until_ack_with_clock` 循环调用 `queue_bytes`，将一个窗口 batch 交给 UDP batch 驱动并等待全部 ACK，再按 `bytes_queued` 推进应用切片，所有批次共享同一可注入 clock/timeout 源。若仍有数据但当前窗口排不进 1 字节，则明确返回无可用窗口，避免异步忙循环；成功返回值是已发送且确认的应用字节数。Tokio 本地端口测试固定 packet size 2、双窗口 4，将 10 字节按 4+4+2 三批、sequence 3–7 自动发送并确认，同时覆盖后续 zero-window 暂停。当前仍由单一调用独占 socket receive；下一步设计共享 UDP listener/demux。
- [x] 实现共享 UDP demux 的纯路由核心：`UtpRouteKey` 使用 `(remote SocketAddr, connection_id)`，避免不同 peer 复用 16-bit ID 时碰撞；`UtpDemux` 注册/注销现有 session，并将解码后的 datagram 分为 `Session`、未知 `IncomingSyn` 和未知非 SYN `Unmatched`。已注册 session 优先于 SYN 新建路径，畸形包直接保留 codec 错误。2 个纯测试覆盖相同 ID/不同 endpoint、重复注册、注销、未知 SYN/DATA 和短包。下一步把路由核心接到唯一 `UdpSocket::recv_from` 循环及 per-session channel。
- [x] 接入共享 UDP listener actor：`spawn_utp_listener` 在唯一 Tokio task 中独占 `recv_from` 和 demux/session sender 表，`UtpListenerHandle` 通过 command channel 注册、注销和 shutdown；每个 session 获得独占 `UnboundedReceiver<UtpPacket>`，未知 SYN 进入单独 incoming channel，malformed/unmatched datagram 不终止 listener。`Arc<UdpSocket>` 仅共享并发发送能力，连接状态无需 `Arc<Mutex<_>>`。本地端口测试以一个 server socket 隔离两个相同 connection ID/不同 endpoint 的 session，验证重复注册不替换 channel、短包后继续路由、第三端未知 SYN、注销关闭 receiver 和显式退出。无界 channel 暂无背压，且旧 handshake/batch 驱动仍直接 `recv_from`，不能与 listener 并用；下一步将驱动接到 session receiver。
- [x] 将双向握手迁移到共享 listener channel：`connect_via_listener` 在发送 SYN 前注册响应 route 并从 session receiver 等 STATE；`accept_via_listener` 从 incoming-SYN receiver 取包，先注册 `syn_id+1` 的后续 DATA route，再发送 STATE，消除快速响应竞态。`UtpRegisteredSession` 绑定 connection、remote、route key 和 receiver；握手/发送失败会注销预注册 route。codec 在 socket `.await` 前完成，避免 `Box<dyn Error>` 跨 await 令 spawned future 非 Send。两个双 listener 本地测试验证正常 SYN/STATE 后 DATA/ACK 全程无额外 `recv_from`，以及错误 STATE 失败后同 key 可重新注册。旧 batch/stream driver 仍直接读 socket；下一步迁移到 session receiver。
- [x] 将 batch ACK/重传驱动迁移到 session receiver：提取共享的 batch validation 与 pending-sequence 完成条件，`send_batch_via_session_with_clock` 只通过共享 socket 发送，从 `UtpRegisteredSession.packets` 等累计/SACK ACK；fast retransmit、timeout/RTO 路径与旧驱动一致，channel 关闭立即报错而不回退到 `recv_from`。双 listener 本地测试完成两个 3 字节 DATA 的 channel-only ACK 闭环，并验证注销 route 后复用旧 session 明确返回 channel closed。下一步迁移多批次 stream 包装，再审计/收敛旧的直接 reader API。
- [x] 将多批次 stream 驱动迁移到 session receiver：`send_bytes_via_session_with_clock` 循环从 `session.connection` 按当前 packet size/双窗口排 batch，调用 channel-based batch 驱动等待全部 ACK，再推进应用切片；所有批次共享连续 clock/timeout 源，零窗口保持无进展错误。双 listener 本地测试以 packet size 2、窗口 4 将 10 字节按 4+4+2 三批、sequence 2–6 全部发送确认，且双方只有 listener 读取 socket。共享路径的 handshake、batch、stream 均已 channel-only；下一步审计并收敛旧的直接 `recv_from` 兼容 API。
- [x] 收敛单 reader API：全仓审计确认旧 `connect/accept`、single DATA、batch 和 stream 的直接 `recv_from` 函数仅被 `utp.rs` 单元测试使用；现已全部改为 `#[cfg(test)]` 私有 fixture，并统一使用 `exclusive_socket` 命名。普通 `cargo check --lib` 中 uTP 生产路径只有 listener actor 调用 `recv_from`，公开 handshake/batch/stream 均为 session-channel 版本；旧本地协议 fixture 继续保留并通过。其他模块的 UDP reader 属于独立 DHT/tracker/LSD socket，不与 uTP listener 共享。下一步审计 listener 生命周期、channel 背压和 unmatched/RESET 策略。
- [x] 为共享 listener 增加有界 channel 背压：session 与 incoming-SYN 默认容量均为 64，listener 使用非等待 `try_send`；Full 只丢当前 datagram，依赖 uTP 重传恢复且不注销 route，Closed 才自动移除 sender 与 demux key，避免慢连接阻塞全局 reader 或无限占用内存。测试专用可配置容量入口以 capacity 1 验证 A 队列溢出不阻塞 B，A 清出容量后仍可继续收包；所有共享握手/batch/stream 测试通过，代码中已无 unbounded channel。incoming SYN 溢出同样会丢包，下一步补共享 connect 的 SYN timeout/retransmit，之后完善显式 session 生命周期和 unmatched RESET。
- [x] 为共享 connect 增加 SYN timeout/retransmit：初次发送后按连接当前 RTO 等待 STATE，超时保持原 connection ID 与 sequence，只刷新 32-bit timestamp 后重发，并对 RTO 指数退避；生产入口默认最多重传 3 次，可注入 clock/timeout 的入口用于确定性测试。首个 SYN 被丢弃的本地双 listener 测试验证第二个 SYN 成功建连，重试耗尽测试验证明确报错并注销预注册 route，使同 key 可再次注册。下一步完善显式 session 生命周期和 unmatched RESET。
- [x] 增加共享 session 的显式优雅关闭生命周期：`close_via_session_with_clock` 发送占用最后一个 sequence 的 ST_FIN，只从 session channel 等待累计确认该 FIN 的空 ST_STATE；等待超时时复用 FIN timeout 状态机按原 sequence 重传，并由调用方限制重试次数。无论成功、timeout、channel 关闭或 wire/I/O 错误，函数最后都异步注销 listener route。双 listener 测试覆盖 DATA 后 FIN/ACK 令双方 Closed 且 key 可复用，以及无 ACK 超时后仍释放 key；下一步处理异常中止 API 和 listener unmatched ST_RESET。
- [x] 增加共享 session 异常中止 API：`abort_via_session` 复用纯状态机生成一次空 ST_RESET，使用最后发送 sequence 和当前累计 ACK，不等待确认、不进入可靠重传；本端在 UDP I/O 前即丢弃可靠状态并进入 Reset，最后无条件通过 listener command channel 注销 route。双 listener 测试验证远端 session 收到 RESET 后立即终止且 key 可复用，并验证本端已终止导致 RESET 构造失败时仍释放 route。下一步实现 listener 对 unmatched 非 SYN packet 的 ST_RESET 响应策略。
- [x] 实现 listener 的 stateless unmatched RESET：成功解码但没有 `(remote, connection_id)` route 的 DATA/STATE/FIN 会收到一次空 ST_RESET；connection ID 原样保留，sequence/ACK 对调，window、timestamp difference 和 payload 置零。listener 使用非等待 `try_send_to`，发送背压时允许丢弃，避免未知连接阻塞全局 reader；unmatched RESET 与 SYN 明确不进入 builder，分别防止 RESET 循环并保留 incoming-SYN 路径。BEP 29 只定义 RESET 语义，字段策略依据 libutp 的 unknown-socket RST 与 librqbit-utp stateless RST 形状作保守推导。纯测试覆盖三类响应与 SYN/RESET 排除，真实 UDP 测试验证 DATA 收到精确 RESET、回送该 RESET 后静默。下一步审计 listener/session 生命周期的剩余缺口。
- [x] 为 `UtpRegisteredSession` 增加 Drop route guard：listener handle 用共享 atomic 为每次注册分配 generation ID，session guard 被丢弃时通过有界 command channel 非阻塞请求注销；listener 仅在 key 与 generation 同时匹配时删除，防止旧 session 的延迟 Drop 误删复用同 key 的新 route。显式 close/abort 在成功提交确定性注销后解除 guard，错误时保留 Drop 兜底。双 listener 测试直接 drop 已连接 session 后立即注册同 key，并用真实 UDP packet 验证替代 generation 仍可接收；command channel 满时 Drop 不阻塞，后续 datagram 的 closed-receiver 检测继续兜底。下一步审计连接空闲超时与 keepalive 行为。
- [x] 补齐 timeout 后 packet-size 恢复：连接保存初始 packet-size 上限，每次有效 ACK 完成 delay-control/丢包窗口调整后，将当前 packet size 钳制为不超过 `max_window` 和初始上限、且不低于 `min(150, 初始上限)`；timeout 立即降至该最小值。测试验证 4096 上限连接 timeout 后 150，低延迟 ACK 随窗口恢复到 2150，高于目标的延迟再同步缩到 754；测试 fixture 的 1–4 字节上限保持稳定。审计确认 BEP 29 未规定 idle timeout 或 keepalive，29 秒 keepalive 属于 libutp 策略，因此不加入会误杀健康静默连接的隐式回收。下一步审计接收端对 STATE/RESET/FIN 的统一 session 驱动缺口。
- [x] 实现统一的 session 单包接收驱动：`receive_via_session` 是共享 listener channel 的统一接收入口，按 packet type 分派连接状态机；DATA 自动发送累计 ACK/SACK 后返回新交付 payload，乱序缺口返回 `Pending`，STATE 根据当前 phase 处理 DATA ACK、FIN ACK 或 window update，并立即发送 fast retransmit，FIN 自动回复 STATE 并区分待补缺口与 EOF，RESET 清空可靠状态后返回明确的 peer-reset 错误，已连接 session 收到 SYN 则拒绝。两个双 listener 本地 UDP 测试覆盖 DATA→STATE→FIN 双方 EOF 与 RESET 错误/终态；下一步审计 send 驱动和 receive 驱动同时争抢同一 session receiver 的 API 所有权边界。
- [x] 收敛 batch send 与 receive 的单消费者边界：session packet receiver 改为私有，`process_session_packet` 成为内部 packet-type 分派入口；batch send 等待自身 ACK 时若先收到对端 DATA，会完成 DATA 状态更新与 ACK，并把 `Data`/`DataAndEof`/`Eof` 事件保存到 session FIFO，发送结束后 `receive_via_session` 优先交付缓存事件。真实双 listener 测试先以首个 DATA 将 acceptor 从 `SynReceived` 推进到 `Connected`，再让双方同时发送，验证 send driver 处理对端 DATA 后仍完成本端 ACK、对端发送状态也被确认且应用数据不丢失。codec 在 UDP `.await` 前完成，保证统一驱动 future 为 `Send`；下一步把 close 等待循环也迁移到统一分派，并审计 `FinSent` 下接收在途 DATA 的半关闭语义。
- [x] 将 close 等待循环迁移到统一 packet 分派并补齐 `FinSent` 半关闭：本端 FIN 是本方向最后一个 packet，但 FIN ACK 到达前仍接受、确认并缓存反方向已在途 DATA；`FinSent` 收到 STATE 时，仅当 `ack_nr` 等于 FIN sequence 才完成关闭，否则有旧 DATA in-flight 时按普通 DATA ACK 释放并保持 `FinSent`。真实双 listener 测试让 close 依次收到 delayed DATA 和 FIN ACK，验证 route 注销后应用 FIFO 仍交付数据；纯状态机测试验证 DATA ACK 与 FIN ACK 分步转换。下一步审计双方几乎同时发送 FIN 时的交叉关闭语义。
- [x] 实现双方同时 FIN 的交叉关闭：新增 `Closing` phase 表示本端 FIN 尚待确认且已收到对端 FIN；收到对端 FIN 后先确认并缓存反方向 EOF，close 循环不会把该 EOF 误当成本端 FIN ACK，直到 STATE 的 `ack_nr` 覆盖本端 FIN sequence 才进入 `Closed`。若对端 FIN 先于缺失 DATA 到达，确认本端 FIN 后退回 `FinReceived` 继续补齐反方向缺口。FIN 携带的累计 ACK 从“必须等于最后发送 sequence”放宽为“不得越过已发送范围”，允许交叉 FIN 合法携带发送时刻的较旧 ACK。真实双 listener 测试让两端同时 close，验证双方均完成 FIN/STATE、进入 Closed 并各自保留一个 EOF 应用事件；下一步审计交叉 FIN 丢包与 timeout 重传路径。
- [x] 验证交叉 FIN 中本端 FIN ACK 丢失的 timeout 恢复：peer 收到首个 FIN 后只发自己的 FIN、故意不确认本端 FIN；本端进入 `Closing`、先回复 peer FIN，然后 RTO 到期复用 `handle_timeout` 重传原 FIN。真实双 listener 测试验证重传保持 connection ID/sequence、刷新 timestamp，peer 最终 STATE 覆盖本端 FIN 后才进入 Closed，先前缓存的 peer EOF 仍可读取。下一步处理我方 STATE 丢失时 peer 重发同一 FIN 的幂等 ACK。
- [x] 实现重复 FIN 的幂等 ACK：`FinReceived`、`Closing` 或 `Closed` 状态收到与已记录 `eof_pkt` 相同 sequence 的 FIN 时，重新验证 type/payload/connection ID/ACK 范围，保持 phase、EOF 与 sequence 状态不变，仅刷新 peer window/timing 并再次发送当前累计 STATE/SACK。session dispatcher 对重复 FIN 返回 `Pending`，不重复投递 EOF。真实双 listener 测试故意丢弃首个 FIN ACK，验证发送端 RTO 重传后接收端在 Closed 状态再次确认、发送端成功关闭且接收端仍只有一个 EOF。下一步审计关闭 route 立即注销后对更晚 FIN 重传的短暂 linger 策略。
- [x] 增加显式、有限的 close linger：BEP 29 未规定 TCP 2MSL 或固定 linger，因此新增 `close_via_session_with_linger_and_clock` 由调用方选择时长，原 close API 以零时长委托以保持兼容。完成本端 FIN ACK 后，route 在 deadline 前只处理与已记录 `eof_pkt` 相同的重复 FIN并再次 ACK，不因其他 packet 延长期限；到期后统一注销 route。真实双 listener 测试以 30ms linger 丢弃首个 peer-FIN ACK，验证 5ms 后重复 FIN 获得再次确认且到期后 key 可复用。实战同时修复 FIN ACK 将 `last_cumulative_data_ack_nr` 错设为 FIN sequence 的问题：DATA 累计确认现停在 `fin_seq - 1`，避免重复 peer FIN 的合法旧 ACK 被 wrapping 比较误判。下一步确定生产默认 linger 策略，并审计 linger 期间 RESET/畸形包行为。
- [x] 确定生产 close linger 策略与异常包行为：新增生产 `close_via_session`，默认最多重传 3 次，linger 跟随 close 开始时的自适应 RTO，并钳制在 500ms–5s，覆盖一次典型 peer FIN 重传且限制 route 资源占用；显式 linger API 继续允许调用方覆盖，原测试时钟 API 保持零 linger。纯测试覆盖 100/1000/3000/30000ms 输入映射到 500/1000/3000/5000ms。linger 只消费相同 EOF sequence 的 FIN；RESET、无关 DATA/STATE 被忽略且不延长 deadline，畸形 datagram 在 listener codec 层即丢弃。真实 UDP 测试在最终 ACK 后插入 RESET，再重发 FIN，验证成功关闭不被改写且重复 FIN 仍获 ACK。下一步审计公开生产 API 的连接建立、收发、关闭组合是否具备完整易用闭环。
- [x] 补齐可靠字节发送的生产入口：新增 `send_bytes_via_session`，内部复用现有多 batch/ACK/fast-retransmit/timeout 驱动，自动从进程级 `OnceLock<Instant>` 生成 wrapping 32-bit 单调微秒 timestamp，以连接最近 `reply_microseconds` 写 timestamp difference，并把当前自适应 RTO映射为 Tokio timeout；调用方只需提供 socket、session、bytes 和 advertised receive window。真实双 listener 测试验证单调时钟推进、`hello` DATA/STATE 闭环、in-flight 清零及空切片零 I/O 返回。下一步为 `receive_via_session` 增加相同的生产时钟包装，继续收敛调用参数。
- [x] 补齐 session 接收的生产时钟包装：原显式 timestamp 入口重命名为 `receive_via_session_at`，保留确定性测试和协议实验能力；新的 `receive_via_session` 只接收 socket、session 与 advertised window，自动读取进程单调微秒时钟和连接最近 `reply_microseconds`，再复用统一 DATA/STATE/FIN/RESET dispatcher。真实双 listener 测试由生产 send/receive API直接完成 `hello` DATA/STATE 闭环；全部旧测试机械迁移到 `_at` 后保持语义。下一步补齐 accept 的生产 timestamp/initial-sequence 策略或用高层 session factory 收敛握手参数。
- [x] 补齐 accept 的生产握手参数：原可注入 initial sequence/timestamp/reply delay 的入口重命名为 `accept_via_listener_at`；新的 `accept_via_listener` 在取到 incoming SYN 后，以进程单调时钟记录接收时刻，用 wrapping `now - SYN.timestamp` 生成首个 STATE 的 timestamp difference，并依 BEP 29 使用 `rand::random::<u16>()` 初始化返回方向 sequence，再复用共享注册/STATE 发送 helper。真实双 listener 测试由生产 accept→receive 与 connect→send 直接完成握手和 DATA/STATE 闭环。下一步收敛 initiator connect 仍需手工提供 connection ID/timestamp 的生产参数。
- [x] 补齐 initiator connect 的生产握手参数：原可注入 receive connection ID/timestamp 的入口重命名为 `connect_via_listener_at`；新的 `connect_via_listener` 依 BEP 29 用 `rand::random::<u16>()` 生成 connection ID，以进程单调时钟生成 SYN timestamp，SYN sequence 继续固定为 1，并复用默认最多 3 次、保持相同 ID/sequence 的 RTO 重传驱动。真实双 listener 测试现在两端均使用生产 connect/accept 默认值，再通过生产 send/receive 完成数据闭环；各 `_at`/`with_clock` API继续支持确定性测试。下一步收敛 abort 的 timestamp/reply-delay 生产参数，并增加完整生产 close/abort 生命周期测试。
- [x] 补齐 abort 的生产参数：原显式 timestamp/timestamp-difference 入口重命名为 `abort_via_session_at`；新的 `abort_via_session` 自动使用进程单调微秒时间与连接最近 `reply_microseconds`，仍复用一次性 ST_RESET、无 ACK 等待、无可靠重传及无条件 route 注销逻辑。真实双 listener 测试切换到生产 abort 后验证远端立即进入 Reset、本端 key 可复用；显式 `_at` 错误测试继续验证已终止 session 无法构造 RESET 时仍释放 route。下一步用生产 connect/accept/send/receive/close 跑通完整优雅生命周期（包含默认 linger）。
- [x] 完成全生产 API 的优雅生命周期闭环：生产 `close_via_session` 进一步移除 timestamp/timestamp-difference 参数，自动使用进程单调时钟和连接 reply delay，并保留 3 次 FIN 重传与 500ms–5s 默认 linger。真实双 listener 测试两端仅调用生产 connect/accept/send/receive/close：客户端发送 `complete`，服务端依次收到 DATA 与 EOF 并回 STATE，客户端完成 FIN ACK、默认最短 500ms linger、进入 Closed 并释放 route，同 key 随后可重新注册。至此生产 API 不要求调用方构造任何 wire 时间或 sequence/connection ID。下一步进入 BEP 29 分支收尾审计：公开 API、规范偏差、TODO/死代码、文档与完整测试。
- [x] 收尾审计第一项：确认生产代码无 `TODO/FIXME`、无 `unwrap` panic，普通 library build 只有共享 listener actor 调用 `recv_from`，其余直读 socket 均为 `#[cfg(test)]` fixture。发现 `UtpConnection` 的 directional IDs、next sequence、ACK 与 phase 公开可写会允许调用方绕过状态机制造非法组合，现已全部私有化，并提供 `send_connection_id()`、`receive_connection_id()`、`next_sequence_number()`、`acknowledgement_number()`、`phase()` 只读 accessor；全仓无外部字段依赖，握手测试已改走公开 API。下一步审计公共 async API 的 `Box<dyn Error>` 非 Send/Sync 是否妨碍直接 `tokio::spawn`。
- [x] 收尾审计第二项：uTP 49 处 Result/error associated type 原使用 `Box<dyn Error>`，其值和 async 输出不能安全跨 Tokio worker；现统一为公开别名 `UtpError = Box<dyn Error + Send + Sync + 'static>`，覆盖 codec、纯状态机、listener handle、握手、收发、close/abort 与测试 fixture。保持动态错误的教学简洁性，同时允许公共 async API结果直接作为 `tokio::spawn` 的 Send 输出。编译期测试约束 `UtpError` 和 `Result<(), UtpError>` 均为 Send+Sync，普通 library build 与 codec 测试通过。下一步审计 public API 文档、命名与 `#[must_use]`/可见性边界。
- [x] 收尾审计第三项：将绑定 listener route 的 `UtpRegisteredSession.remote/key` 和绑定 in-flight 状态的 `UtpSendBatch.packets/bytes_queued` 私有化，分别提供 `remote()`/`route_key()` 与 `packets()`/`bytes_queued()`/`is_empty()` 只读 accessor，防止外部修改后破坏 demux 或 ACK 完成条件；全仓无其他模块依赖旧字段。`UtpSendBatch` 与 `UtpSessionReceive` 增加 `#[must_use]`，审计由此发现 close linger 有意忽略 duplicate-FIN dispatcher event，现以显式 `let _ =` 记录意图；普通 library build 恢复零 warning，batch/accessor 定向测试通过。`UtpRegisteredSession.connection` 暂保留公开，用于学习者操作低层纯状态机；生产高层 API不要求直接修改。下一步运行 clippy/rustdoc 审计公开命名和文档 warning。
- [x] 收尾审计第四项：严格 rustdoc（`-D warnings`）与格式检查通过；Clippy 发现的 4 个 uTP lint 已处理，其中 stateless RESET 编码条件合并，3 个显式时钟/timeout 注入入口保留扁平协议参数并用局部注释说明测试目的，避免在协议完成前引入配置抽象。再次运行全部 69 个 uTP 测试均通过。全库 Clippy 仍被既有 `src/bencode.rs` `never_loop` 拒绝，并报告其他旧模块 warning，本步骤按范围约束未修改；下一步执行完整 lib、CLI 与集成测试，完成 BEP 29 分支收尾。
- [x] 完成 BEP 29 分支收尾：793 个 lib 测试、5 个 binary/CLI 测试及 `tests/` 下 13 个集成 target 全部通过；`cargo check --all-targets`、严格 rustdoc、`cargo fmt --check` 与 `git diff --check` 通过。至此本地计划内 BEP 全部完成，当前待提交；全库严格 Clippy 的既有 lint 留到后续集中重构。
- [x] 修复 qBittorrent/libtorrent uTP 互操作中的方向状态混用：按参考实现将 STATE 的 `seq_nr` 解释为下一 DATA sequence，空 STATE 不递增发送序号；处理对方累计/SACK ACK 只释放我方发送窗口，不再推进反向接收 `ack_nr`；ST_DATA 包头捎带 ACK 后仍按序接收其 payload，并接受首个 DATA 前的合法 stale ACK。acceptor 的 STATE 与首个 DATA 统一使用同一 next sequence，仅 DATA/FIN 消耗序号。回归后的 71 个 uTP 测试、严格 lib Clippy、格式及 diff 检查通过；真实 qBittorrent `192.0.2.214:6881` 已经通过 uTP 返回完整 BitTorrent handshake，识别 `-qB5210-...`、扩展协议/DHT 位和目标 info hash，并完成 FIN/ACK 正常关闭。
- [x] 将 qBittorrent uTP 实战推进到真实数据面：目标 info hash `3f9aac158c7de8dfcab171ea58a17aabdf7fbc93` 的会话解析到远端 extended handshake，发送 interested 后收到 unchoke，再发送 `piece=0/begin=0/length=16384` request 并完整收到 16 KiB Piece block；一次性探针完成目标后使用 ST_RESET 主动结束，最终退出码为 0。下一步通过 `ut_metadata` 获取并校验原始 info 字典，再按 piece SHA-1 驱动完整文件下载。
- [x] 完成 qBittorrent uTP 的 BEP 9 metadata 实战并扩大 SACK 接收窗口：远端公布 `ut_metadata=2`、`metadata_size=432359`，探针先消费完整 bitfield，再逐块请求 27 个 metadata block，`MetadataCollector` 合并后的 432,359 个原始 info 字节 SHA-1 与 magnet info hash完全一致。实战发现大响应会形成超过 64 包的乱序跨度；依据 BEP 29 的 SACK bitmask 长度不限于 32 位，将乱序 DATA/FIN 接收窗口扩到有界 128 包，并按实际最高序号生成 4/8/12/16 字节 SACK，超过 128 包仍明确拒绝。71 个 uTP 测试、严格 lib Clippy、格式与 diff 检查通过。
- [x] 修复 qBittorrent 长流量暴露的接收与流控边界：SACK/乱序窗口扩为 1024 包并让共享 listener 的有界 session queue 同步覆盖该窗口；迟到的已累计确认 DATA 现在只重发当前 ACK，不再因 wrapping distance 被误判为遥远未来包；advertised receive window 会扣除跨调用保留的乱序缓存；丢包减半后的 congestion window 保持至少一个 150 字节 packet；`send_bytes_via_session` 在 peer 零窗口时等待 STATE 更新并发送 persist probe。新增边界与本地双 listener 测试后 74 个 uTP 汇总测试、严格 lib Clippy、格式与 diff 检查通过。真实下载以 32 KiB 接收窗口和单 block 在途模式完成 metadata，并对前 4 个 256 KiB pieces 做 SHA-1 校验后写入稀疏 `.part` 文件；断点值为 4。单连接在后续 block 丢失时仍可能停滞，下一步增加连接级重建并从已验证 piece 断点继续。
- [x] 验证 qBittorrent 长下载的连接级恢复闭环：临时实战监管器为单会话设置 120 秒上限、连续 5 次无进展熔断、65 秒旧 socket 冷却和每次随机 20-byte peer id；会话失败后读取只在 piece SHA-1 成功并落盘后更新的 progress，已实测跨多条 uTP 连接从 piece 4 恢复并推进到 piece 27。重连若每次重新请求 27 个 BEP 9 block 会显著放大丢包，因此仅在完整 432,359-byte metadata 通过 magnet info-hash 后保存 `.info`；下一连接已实测打印 `using verified metadata cache` 并直接进入 interested/unchoke/piece 下载。曾尝试跨连接缓存未整体认证的 metadata block，混合后被最终 info-hash 正确拒绝，该不安全缓存已撤回并删除。当前稀疏 `.part` 物理占用约 6.8 MiB，下一步把已验证的监管/缓存策略从临时探针迁入正式下载生命周期。
- [x] 修复 review 发现的 established `ST_STATE` 方向状态混用：没有本方 in-flight DATA 时，session dispatcher 仍可用空 STATE 更新 peer advertised window 和 timing，但不再把 `STATE.seq_nr` 写入反向 DATA 累计 `ack_nr`。纯状态机回归构造 `ack_nr=39`、`STATE.seq_nr=40` 的窗口更新，验证随后真实 DATA 40 仍被首次交付；shared listener 本地 UDP 回归同时验证零窗口恢复并继续发送后反向 ACK 保持 39。下一步统一审计 16-bit ACK/DATA/FIN 序号比较。
- [x] 为累计 DATA ACK 引入统一的 16-bit 半空间序号比较：equal 为当前重复 ACK，1–32767 为 ahead，32769–65535 为 behind，恰差 32768 因方向不明确而拒绝。ahead 仍必须不越过最后已发送 sequence；behind 作为迟到 ACK 不推进累计确认，也清零 duplicate-ACK 计数，避免旧 ACK 连续到达触发伪快速重传。测试覆盖普通关系、`65535 → 0` 回绕、累计 ACK 3 后连续三次迟到 ACK 1 仍保留 DATA 4，以及非法未来 ACK；下一步把同一比较接入 DATA 接收窗口。
- [x] 将统一的 16-bit 半空间序号比较接入 DATA 接收窗口：equal/behind 作为重复或迟到 DATA 只回复当前累计 ACK，ahead 才参与 1024-packet 窗口与已记录 FIN 边界检查，恰差 32768 继续作为方向不明确输入拒绝。回归测试覆盖累计 ACK 2、乱序 DATA 4 与 FIN 5 已缓存后迟到 DATA 1，确认旧包不再因 wrapping distance `65535` 被误判为越过 FIN，也不会重复交付 payload；下一步统一审计 FIN 接收序号比较。
- [x] 将统一的 16-bit 半空间序号比较接入 FIN 接收：仅 ahead 1 立即确认 EOF，ahead 2–1025 记录乱序 EOF，并以同一比较器确认 FIN 不位于已缓存 DATA 之前；equal（非已记录的重复 FIN）、behind、半空间歧义值及更远 ahead 统一拒绝。新增测试固定 `65535 → 0` 合法回绕、旧 FIN 与恰差 32768 拒绝；改动前边界测试已通过，表明本步是移除重复判断而非修复已复现行为。下一步审计 FIN 包头捎带的累计/SACK ACK 是否完整处理。
- [x] 修复 `ST_FIN` 包头捎带 ACK 只校验不生效的问题：先完整验证 FIN wire、phase 与接收序号，再让既有 DATA ACK 状态机处理其 `ack_nr` 和 selective ACK，最后提交 EOF 状态，确保非法 FIN 不会先改变发送状态。双向测试复现并验证 FIN 累计 ACK 可释放反向在途 DATA；SACK 测试验证累计确认 packet 40、选择确认 packet 42 后仅保留缺失 packet 41，同时复用 RTT、拥塞窗口、重复 ACK 与 transmission bookkeeping。下一步审计 DATA/FIN 发送时是否应携带当前 selective ACK extension。
- [x] 修复出站 DATA/FIN 丢失当前 selective ACK 的问题：uTP 扩展链属于通用 packet header，接收流存在缺口时，反向 DATA 与 FIN 现在和专用 STATE 一样调用统一 SACK 生成器；无缺口时仍保持空扩展。双向测试先缓存 packet 4、保持累计 ACK 2，复现 STATE 带 `[1,0,0,0]` 而 DATA 扩展为空，再验证修复后的 DATA 与 FIN 均携带相同 `ack_nr=2` 和 bitmask。下一步审计 DATA/FIN 捎带 ACK 的 session dispatcher 是否在所有关闭 phase 都能消费。
- [x] 修复 `FinReceived` 阶段拒绝反向 DATA ACK 的问题：该阶段只表示已记录乱序 EOF、仍等待缺失接收包，并非连接已完全终止；ACK 状态机与 STATE dispatcher 现在允许在此阶段消费 DATA/STATE/FIN 包头的累计/SACK ACK，`Closed/Reset` 仍拒绝。真实 dispatcher 回归复现 DATA 4、FIN 5 先到后缺失 DATA 3 捎带确认反向 DATA 40，验证释放在途包、依序交付 3/4 并完成 EOF；独立 STATE 回归验证确认在途包后保持 `FinReceived`。下一步审计 `FinReceived` 无在途 DATA 时收到合法 STATE/window update 的处理。
- [x] 修复 `FinReceived` 清空本方在途 DATA 后拒绝空 STATE 的问题：dispatcher 与既有 window-update helper 允许该仍在等待缺失接收包的阶段更新 peer advertised window、timing 与活动时间，累计 ACK 仍必须等于最后已确认序号；`Closed/Reset` 不放开。回归测试先用 STATE 确认最后一个在途 DATA，再发送 `wnd_size=123` 的空 STATE，复现 phase 错误并验证窗口更新后仍保持 `FinReceived`。下一步审计 `FinSent/Closing` 中不确认本端 FIN 的迟到 STATE 应忽略、更新还是报错。
- [x] 修复 `FinSent/Closing` 将未确认本端 FIN 的合法迟到 STATE 误判为 phase 错误：dispatcher 仍优先用精确 `ack_nr == local FIN.seq_nr` 识别 FIN ACK，其余空 STATE 在无 DATA 在途时复用严格 window-update 校验；ACK 必须等于最后 DATA 累计确认值，错误旧值继续拒绝。真实 dispatcher 测试验证 `FinSent` 更新窗口到 123、交叉 FIN 后 `Closing` 更新到 456，两个阶段均不被提前终止且本端 FIN 继续等待确认。下一步审计 Closed linger 内迟到 STATE/FIN ACK 的幂等处理边界。
- [x] 审计 Closed linger 的迟到 STATE/重复 FIN 边界：现有 loop 使用创建时固定 deadline，只将 sequence 等于已记录 `eof_pkt` 的重复 FIN 交给状态机重发 ACK，其余 STATE/RESET/其他 packet 静默丢弃且不延长期限。增强真实 UDP 测试在 Closed 后注入 `wnd_size=123` 的重复 FIN ACK，验证客户端不回复、peer window 保持 4096，随后仍对重复 peer FIN 重发精确 ACK 并按原 deadline 注销 route；生产逻辑无需修改。下一步审计 FIN timeout/retransmission 在交叉关闭与 DATA ACK 混合时的计数和状态清理。
- [x] 修复 `FinSent` 处理迟到 DATA ACK 时误删 FIN transmission count：ACK 清理现在保留所有仍在途 DATA sequence，并额外保留当前 `in_flight_fin.seq_nr`；FIN ACK/RESET 仍按原路径清空。扩展纯状态测试复现 DATA ACK 后 FIN count 从 `Some(1)` 变 `None`，验证修复后 DATA count 清除、FIN count 保持 1，timeout 重传同一 FIN 后递增到 2，最终 FIN ACK 进入 Closed、清除计数并重置连续 timeout。下一步审计 DATA timeout 优先于 FIN 时的 RTO 起点和 last-activity 语义。
- [x] 纠正 timeout 审计中的错误假设：BEP 29 英文原文明确定义 socket 级 timeout counter，并要求每次发送或接收 packet 都重置；因此撤回按最老 packet timestamp 计时的试验，恢复以 wrapping `last_activity` 计算静默时间。规范测试验证 DATA `100000µs` 后发送 FIN `900000µs` 会把最老 DATA deadline 重置到 `1900000µs`；DATA 重传令 RTO=2s 后，`2000000µs` 收到 ACK 又把 FIN deadline 重置到 `4000000µs`。本次纠正发生在提交前，没有保留错误生产逻辑。
- [x] 验证累计/SACK ACK 改变在途队列后仍遵循 socket timeout counter：DATA 2/3/4 经单个 ACK 累计删除 2、SACK 删除 4，仅剩 DATA 3；有效 ACK 的接收时间 `600000µs` 重置连接活动计数，测试按 ACK 更新后的动态 RTO 计算 deadline，边界前不触发、边界时精确重传 sequence 3。下一步审计 32-bit timestamp 回绕附近的 socket timeout 与重传更新。
- [x] 验证 32-bit timestamp 回绕附近的 socket timeout：DATA 在 `u32::MAX - 499999` 发送，wrapping elapsed 在回绕后的 `499999µs` 为 999999、`500000µs` 精确达到初始 1s RTO；重传 timestamp 更新为 500000、RTO 翻倍为 2s 后，在 2500000 再次精确触发并将 transmission count 增至 3。现有 `wrapping_sub` 行为正确，生产代码无需修改。下一步审计指数退避是否需要受 32-bit counter 可表达范围约束。
- [x] 修复 RTO 可超过 32-bit 微秒活动计数范围的问题：统一上限为可表达的最大整毫秒 `4294967ms`；timeout 指数翻倍与 RTT/RTT variance 公式两条更新路径均钳制到该值，避免 RTO 超过 wrapping elapsed 上限后永远无法触发。边界测试从最大 RTO 连续触发两次跨回绕重传，确认 RTO 保持上限且 count 递增到 3，并以超大 RTT/variance 验证公式路径同样受限。下一步审计 timeout counter 在仅收到无效/拒绝 packet 时是否错误刷新。
- [x] 验证被拒绝 packet 不会刷新 socket timeout counter：从 `last_activity=100000µs` 且 DATA 在途的同一基线分别注入错误 ACK 的 STATE、错误 connection ID 的 DATA、窗口外 FIN 与错误 connection ID 的 RESET，四条路径均返回错误、保持活动时间不变，并在原 `1100000µs` deadline 精确重传 DATA。现有校验先于 timing/activity 更新，生产逻辑无需修改。下一步审计合法重复/迟到 DATA、STATE、FIN 是否按 BEP 重置 timeout counter。
- [x] 验证合法重复/迟到 packet 会刷新 socket timeout counter：迟到 DATA、behind 的迟到 STATE ACK 与已记录 `eof_pkt` 的重复 FIN 均成功处理，将 `last_activity` 更新到 `900000µs` 并把连续 timeout 从 2 清零，同时不重复推进累计序号或交付 payload。现有成功路径符合 BEP 29“每次有效收发 packet 重置 timeout counter”的规则，生产逻辑无需修改。下一步审计 unknown extension 与畸形 selective ACK 在 activity/timing 更新前后的事务边界。
- [x] 修复 DATA ACK 状态机跳过 unknown extension 自身校验的问题：真实 wire decode 原本会验证全部扩展，但公开 API 可接收手工构造的 `UtpPacket`；现在任何累计/SACK 计算前统一验证整条 extension chain。事务测试验证 1-byte malformed SACK 与 type 0 unknown extension 均失败且不释放 DATA、不更新 window/activity；合法 type 9 unknown extension 仍被跳过并正常确认 DATA。codec round-trip 与错误长度/截断测试保持通过。下一步审计无本方 DATA 在途时，入站 DATA/FIN 上的手工构造非法 extension 是否也应在状态机边界拒绝。
- [x] 修复无本方 DATA 在途时 DATA/FIN 可绕过扩展校验的问题：新增 packet 级 `validate_extensions`，由 encode、首个 DATA、已连接 DATA、FIN 与 ACK 共用；各接收路径在 type/connection/基础序号校验后、任何状态写入前调用。测试复现 malformed SACK 首个 DATA 原会推进 `SynReceived → Connected`，并验证修复后不推进 ACK/phase、不交付 payload、不刷新 activity；type 0 unknown extension 的 FIN 同样不记录 EOF或关闭。下一步补齐 SYN、握手 STATE、window-update STATE 与 RESET 的公开状态机扩展校验。
- [x] 补齐 SYN、握手 STATE、window-update STATE 与 RESET 的公开状态机扩展校验：四个入口均在自身 type/payload/connection/ACK 基本校验后、构造连接或写入 phase/window/reliable state 前调用 packet validator。组合测试验证 malformed SACK SYN 不创建 acceptor、type 0 extension 的握手 STATE 不推进 `SynSent`、malformed window update 不修改 peer window/activity、非法 RESET 不终止 Connected；对应正常路径测试保持通过。下一步审计 `accept_fin_ack` 及其他仅 STATE 类型入口是否仍有扩展校验缺口。
- [x] 补齐最后一个 STATE-only 接收缺口 `accept_fin_ack`：精确匹配本端 FIN sequence 后、清理可靠状态前验证 extension chain。扩展既有 DATA ACK/FIN ACK 区分测试，复现 type 0 extension 原会直接进入 Closed；修复后保持 `FinSent`、FIN count=2、连续 timeout=1 与 peer window 不变，随后合法 FIN ACK 才完成清理。枚举全部公开接收入口确认扩展校验闭环。下一步审计 zero-window probe 等出站 STATE 是否也应携带当前 selective ACK。
- [x] 修复 zero-window probe 丢失当前 selective ACK：persist probe 是空 `ST_STATE`，现在与普通 ACK/DATA/FIN 一样调用统一 SACK 生成器；无接收缺口时扩展仍为空。扩展既有零窗口测试，在 `ack_nr=39` 时缓存 sequence 41，复现普通 ACK 已报告 `[1,0,0,0]` 而 probe 扩展为空，并验证修复后 probe 携带相同 bitmask、仍不消耗 sequence。下一步审计 DATA/FIN 重传刷新 `ack_nr` 时是否同步重建 SACK extension。
- [x] 修复 DATA/FIN 重传沿用旧 selective ACK：重传现在把当前累计 `ack_nr` 与基于当前乱序缓存重建的 SACK extension 作为同一接收状态快照写回 packet。回归测试分别覆盖 DATA 和 FIN：sequence 41 先到、40 缺失时重传新增 `[1,0,0,0]`，40 到达并排空缺口后再次重传更新 `ack_nr=41` 且清除旧 SACK。下一步审计重传包 advertised receive window 是否同样扣除乱序缓存。
- [x] 修复 DATA/FIN 重传高报 advertised receive window：两个重传路径现在和普通 STATE ACK 一样，通过 `available_receive_window` 从配置窗口扣除跨调用保留的乱序 payload。扩展上一回归测试验证缓存 1 字节时 DATA/FIN 重传均从 `4096` 降为 `4095`，缺口补齐、缓存排空后恢复 `4096`。下一步审计 zero-window probe 的窗口字段是否仍绕过同一计算。
- [x] 修复 zero-window probe 高报 advertised receive window：probe 虽用于探测对端发送窗口，但自身 header 仍必须报告本端当前接收容量；现在与普通 ACK、重传共用 `available_receive_window`。既有乱序/SACK probe 测试新增窗口断言，缓存 1 字节时从配置值 `4000` 降为 `3999`，无缓存 probe 保持 `4000`。下一步审计首次发送的 DATA/FIN 是否也仍直接写入配置窗口。
- [x] 修复首次发送 DATA/FIN 高报 advertised receive window：`send_data` 与 `send_fin` 现在和各自重传路径一样，从配置窗口扣除本端乱序 payload；发送拥塞窗口及 peer window 限制保持独立。扩展既有反向 DATA/FIN 捎带 SACK 测试，验证缓存 1 字节时两类 packet 的 `wnd_size` 都从 `4096` 降为 `4095`。下一步系统枚举所有出站 packet 构造点，确认仅握手前和终止型 RESET 可合理不依赖接收缓存。
- [x] 完成全部生产出站 packet 构造点审计：逐项核对 unmatched RESET、SYN、握手 STATE、首次 DATA/FIN、FIN/DATA ACK、主动 RESET、zero-window probe 以及 DATA/FIN 重传。所有可在已连接且保留乱序缓存时继续传输的路径均已使用当前累计 ACK、SACK 与 `available_receive_window`；SYN/握手 STATE 发生在缓存建立前，RESET 是不承诺后续接收的终止包，保持无扩展且不引入无意义的缓存窗口耦合。下一步审计 SYN 重传的 RTO 翻倍是否和连接内 DATA/FIN timeout 一样受 32-bit 微秒时钟上限约束。
- [x] 修复 SYN 重传 RTO 未受 32-bit 微秒时钟上限约束：共享 listener 握手的指数退避现在与 DATA/FIN timeout 共用 `4,294,967 ms` 上限，避免等待区间超过 wrapping `u32` 微秒时钟可表达范围。真实本地 UDP 测试以零时长虚拟 timeout 连续丢弃 14 次 SYN，修复前记录到 `16,384,000 ms`，修复后最后两轮稳定封顶；既有同 sequence 重传与 timeout 注销 route 测试保持通过。下一步审计 SYN 重传达到默认次数后连接计数和 route 清理是否在所有失败分支一致。
- [x] 完成 SYN 握手失败生命周期审计：注册冲突不会取得 route；初次/重传 send 错误、非法 STATE 与重试耗尽统一进入注销尾部；listener 停止会同时关闭 session channel 并销毁 route 表。既有测试已验证重复注册拒绝且原 route 可用、非法 STATE/timeout 后同 key 可立即复用；成功经历一次丢 SYN 的测试新增 `consecutive_timeouts=0` 断言。未发现需要修改的清理分支。下一步审计成功握手是否记录 STATE timing，并让首个出站 DATA 使用正确 `reply_microseconds`。
- [x] 修复发起方成功握手未记录 STATE timing：新增 `complete_initiator_handshake_at(state, now)`，在原有 wire/phase/extension 校验全部成功后提交 timing、socket activity 并清零 timeout 计数；共享 listener 握手驱动改用该入口，原无时钟 API 保留给纯状态机调用。真实丢首个 SYN 测试固定 STATE timestamp `210`、接收时刻 `260`，修复前 `reply_microseconds=0`，修复后为 `50`；非法握手测试验证错误输入不会污染 phase、timing 或 activity。下一步审计握手 STATE 是否也应参与初始 RTT/RTO 采样，避免首个 DATA 仍固定使用 1 秒 RTO。
- [x] 实现首次 SYN ACK 的初始 RTT/RTO 采样并遵守 Karn 原则：共享握手驱动在合法 STATE 确认只发送一次的 SYN 后，以 wrapping 微秒差生成 RTT 样本并复用 DATA ACK 的更新公式；若 SYN 已重传则跳过歧义样本，保留指数退避 RTO。两个真实本地 UDP 测试验证 400ms 首次样本得到 `rtt=50ms`、`rtt_var=100ms`、`RTO=500ms`，而丢首包后成功仍保持 `rtt=0`、`RTO=2000ms`。下一步审计 SYN RTT 的亚毫秒样本与 32-bit timestamp 回绕边界。
- [x] 固定 SYN/DATA RTT 的亚毫秒与 32-bit timestamp 回绕语义：提取共享 `packet_rtt_milliseconds(sent, now)`，统一使用 `u32::wrapping_sub` 后转换为整毫秒。边界测试验证 999µs 按 BEP 的毫秒 RTO 单位截断为 0ms、1000µs 为 1ms，以及 `u32::MAX - 499 → 500` 跨界仍得到 1ms；既有 DATA RTT/Karn 与真实 SYN RTT 测试保持通过。下一步审计零毫秒 RTT 样本进入整数 EWMA 后是否仍由 500ms RTO 下限安全约束。
- [x] 验证零毫秒 RTT 样本的整数 EWMA 安全边界：按 BEP 公式，首个 0ms 样本得到 `rtt=0`、`rtt_var=0`，但 RTO 始终被下限钳为 `500ms`；随后输入正常 800ms 样本可恢复为 `rtt=100`、`rtt_var=200`、`RTO=900`。因此保留真实毫秒截断语义，不人为把亚毫秒 RTT 改成 1ms。下一步审计只发送一次的 FIN 被 STATE 确认时是否也参与 RTT/RTO 更新。
- [x] 修复 FIN ACK 未参与 RTT/timing/activity 更新：新增 `accept_fin_ack_at(state, now)`，复用原事务校验和关闭逻辑，并在成功后记录 STATE timing 与 socket activity；仅 transmission count 为 1 的 FIN 更新 RTT，重传 FIN 按 Karn 原则跳过样本。首次 FIN 的 800ms 样本得到 `rtt=100`、`rtt_var=200`、`RTO=900`；重传两次的 FIN ACK 保留退避后的 `RTO=4000`，但仍更新 `reply_microseconds` 和 activity。session dispatcher 已统一使用带时钟入口。下一步验证非法 FIN ACK 不会通过新入口污染 timing/RTT/activity。
- [x] 验证带时钟 FIN ACK 入口的事务边界：在 FIN 已重传一次、`RTO=2000ms` 的状态下注入 type-0 非法 extension，确认 phase、FIN transmission count、timeout count、peer window、RTT/RTO、reply timing 与 socket activity 全部保持不变；随后合法 ACK 更新 timing/activity并关闭，但按 Karn 原则仍保留退避 RTO。由于 `accept_fin_ack_at` 的全部新副作用都发生在原校验入口成功之后，其他 type/payload/ID/ACK 错误共享同一事务保证。下一步审计 FIN ACK 累计确认到 FIN sequence 时，对更早 in-flight DATA 的清理与 RTT 采样是否完整。
- [x] 修复 FIN ACK 清理更早 in-flight DATA 前漏掉 RTT 样本：合法 `ack_nr=FIN` 会累计确认所有更早 DATA；带时钟入口现在在事务清理前按发送顺序收集 transmission count 为 1 的 DATA 时间戳，再追加只发送一次的 FIN，校验成功后逐个更新 RTT，重传过的各包独立遵守 Karn。丢弃 DATA 独立 ACK 后以最终 FIN ACK 同时确认 800ms DATA 与 700ms FIN，修复前只得到 `rtt=87`，修复后连续更新为 `rtt=175`、`rtt_var=300`、`RTO=1375`；FIN 重传与非法 ACK 测试保持通过。下一步审计同一累计 FIN ACK 是否还漏掉 DATA acknowledged bytes 对拥塞窗口的正向调整。
- [x] 修复累计 FIN ACK 漏掉 DATA acknowledged bytes 的拥塞窗口调整：带时钟 FIN ACK 入口在清理前汇总仍在途 DATA payload，合法 ACK 记录 delay 后复用 `adjust_max_window` 和 packet-size 同步逻辑。零排队延迟、2048 字节 DATA 的最终 FIN ACK 现在将 `max_window` 从 4096 增至 5596；修复前保持 4096。非法 FIN ACK 不执行调整，FIN 重传与无 DATA 的关闭路径保持通过。下一步审计 FIN ACK 关闭清理后 `last_cumulative_data_ack_nr`、pending retransmission 和 transmission count 的最终一致性。
- [x] 修复 FIN ACK 后残留重复 ACK/loss-detection 状态：累计 FIN ACK 原本已清空 in-flight DATA/FIN、pending retransmission 和 transmission count，并把 `last_cumulative_data_ack_nr` 定位到 `FIN-1`，但遗漏 `last_duplicate_ack_nr` 与 `duplicate_ack_count`。测试先制造两次旧 ACK 和待处理重传，再验证 FIN ACK 后全部发送侧 bookkeeping 归零、无法再构造重传；crossed-FIN 的 Closing→FinReceived 路径保持通过。下一步验证 sequence wrap 附近 `FIN-1` 的累计 ACK 清理边界。
- [x] 验证累计 FIN ACK 的 16-bit sequence 回绕清理：测试固定最后 DATA sequence 为 65535、FIN sequence 为 0，并以 `ack_nr=0` 收尾；现有 wrapping 逻辑正确把 `last_cumulative_data_ack_nr` 保存为 65535，同时清空 DATA/FIN、pending retransmission 与 transmission count 并进入 Closed。该边界无需生产代码修改。下一步审计 FIN ACK STATE 的 peer `seq_nr` 在 crossed-FIN/乱序接收方向是否只作为远端发送序号而不误推进本端累计 ACK。
- [x] 验证 crossed-FIN 中 STATE `seq_nr` 与反向累计 ACK 隔离：本端 FIN 发出后先记录对端乱序 FIN 41，累计接收 ACK 保持 39；随后以任意 `seq_nr=50000` 的合法 STATE 确认本端 FIN，只从 Closing 转入 FinReceived，不推进反向 `ack_nr`。缺失 DATA 40 到达后才依序推进并跨过 EOF 41 关闭。现有实现无需修改。下一步审计 FIN ACK STATE 更新 peer window 后，在 FinReceived 等待缺失数据期间是否仍正确影响可能存在的反向流控状态。
- [x] 验证 crossed-FIN 等待缺失数据时的 peer window 更新：确认本端 FIN 的 STATE 将远端窗口从 4096 更新为 123，同时保持反向累计 ACK 39；随后补到的 DATA 再将窗口更新为 456，且仅此时 ACK 才跨过 DATA 40 与已缓存 FIN 41 并关闭。现有实现正确将每个有效入站包的 advertised window 与接收序号/EOF 推进解耦，无需修改生产代码。下一步审计 FinReceived 中重复到达的本端 FIN ACK 是否能幂等处理，而不会被当成普通 window update 因 ACK 基准不同而拒绝。
- [x] 修复 `FinReceived` 中重复本端 FIN ACK 被误判为普通 window update：首次确认清空 `in_flight_fin` 后显式保留已确认 FIN sequence，dispatcher 仅以该精确值识别重复 ACK；重复包继续校验 STATE/type/payload/connection/extension，更新时间与 peer window，但保持 `FinReceived`、反向 ACK 和 EOF 不变，并返回 `State` 而不重复上报 EOF。只收到对端 FIN、从未确认本端 FIN 的连接没有该标记，不会误分类。下一步审计重复 FIN ACK 的错误输入是否在更新窗口、timing 与 phase 前保持完整事务性。
- [x] 验证重复 FIN ACK 的错误输入事务边界：在 `FinReceived` 注入 sequence 正确、`wnd_size=123` 但 extension type 为 0 的重复 STATE，确认错误返回前 peer window 保持 4096、reply timing 保持 10、activity 保持 40，phase、反向 ACK 与 EOF 均不变；随后合法重包才将窗口更新为 123、timing 更新为 20、activity 更新为 90。现有 `accept_fin_ack` 先完成全部 wire 校验再写状态，无需修改生产代码。下一步审计已确认本端 FIN 的显式 sequence 标记在 RESET/终止清理和普通关闭路径中的生命周期是否完整。
- [x] 补齐已确认本端 FIN sequence 标记的终止生命周期：该标记只在 `FinReceived` 等待缺失数据时保留，用于识别重复 FIN ACK；普通 FIN ACK 直接进入 `Closed` 以及 crossed-FIN 补齐缺失 DATA 后进入 `Closed` 时立即清除，RESET 继续通过统一 `discard_reliable_state` 清除。测试覆盖 `FinReceived` 中 `Some(FIN)`、两条 Closed 路径与 RESET 后 `None`，避免终止连接残留只对活跃关闭状态有意义的协议状态。下一步审计重复 FIN ACK 在 16-bit FIN sequence 回绕到 0 时的显式标记和 dispatcher 分类。
- [x] 验证重复 FIN ACK 的 16-bit sequence 回绕：将本端 FIN sequence 固定为 0，首次 ACK 后显式标记保存 `Some(0)` 而非与 `None` 混淆，最后 DATA 累计 ACK 通过 `wrapping_sub` 保存为 65535；dispatcher 仍精确识别 `ack_nr=0` 的非法/合法重复 FIN ACK，事务性、窗口更新、timing 与 RESET 清理断言全部通过。现有实现无需修改。下一步审计从未发送本端 FIN、仅因对端乱序 FIN 进入 `FinReceived` 时，`ack_nr=last_data_ack+1` 的 STATE 不会被误识别为重复 FIN ACK。
- [x] 验证仅收到对端乱序 FIN 的 `FinReceived` 不猜测重复本端 FIN ACK：此路径的显式标记保持 `None`，`ack_nr=last_data_ack+1`、`wnd_size=123` 的 STATE 不进入 FIN ACK 分支，而由普通 window-update 校验以 wrong ACK 拒绝，phase、peer window 与 activity 均不变；随后 `ack_nr=last_data_ack`、窗口 456 的合法更新正常生效。现有基于 `Option<u16>` 精确标记的 dispatcher 分类无需修改。下一步审计重复 FIN ACK 与仍在途 DATA 不可能同时存在的状态不变量，避免标记分支绕过 DATA ACK 处理。
- [x] 验证重复 FIN ACK 标记与在途 DATA 的互斥不变量：测试让 DATA sequence 65535 与 FIN sequence 0 同时在途，首次累计 FIN ACK 原子清空 DATA/FIN 及两者 transmission count 后才在 `FinReceived` 保留 `Some(0)`；该 phase 的 `send_data` 又会以 connected-socket 前置条件拒绝新 DATA，因此后续重复 FIN ACK dispatcher 分支不可能绕过尚待处理的 DATA ACK。现有实现无需修改。下一步审计首次 FIN ACK 返回 `Eof` 的语义：crossed-FIN 尚有接收缺口时是否应立即向上层报告 EOF，还是只在反向累计 ACK 到达记录的 peer FIN 后报告。
- [x] 修复 crossed-FIN 接收缺口期间过早上报 EOF：STATE 确认本端 FIN 后，dispatcher 现在只有在状态机已进入 `Closed` 时才返回 `Eof`；若仍为 `FinReceived`，仅返回 `State` 并继续等待缺失 peer DATA。测试验证本端 FIN ACK 时保持反向 ACK 39 且不上报 EOF，缺失 DATA 40 到达、累计 ACK 跨过 peer FIN 41 后才按顺序返回 `DataAndEof` 并关闭，避免 pending receive 队列把 EOF 排在最后数据之前。下一步审计无 payload 的最后缺口场景是否可能需要独立 EOF，而不会被 DATA 分支的空 payload 判断吞掉。
- [x] 验证 crossed-FIN 的“无 payload 最后缺口”不可达：本端 FIN 已确认且 peer FIN 41 等待 sequence 40 时，空 ST_DATA 40 在任何 ACK/EOF/timing 写入前以 non-empty DATA 规则拒绝，保持 `FinReceived`、ACK 39 与 activity 不变；随后非空 DATA 40 才交付 payload、跨过 peer FIN 并返回 `DataAndEof`。因此 DATA dispatcher 的空交付 `Pending` 分支不会吞掉合法最终 EOF，生产代码无需修改。下一步审计完成关闭后迟到的最终 DATA 重传，在 linger 期间是否应被静默忽略而非产生重复 payload/EOF。
- [x] 验证 Closed linger 静默忽略迟到最终 DATA：真实 UDP 测试在关闭后注入最终 DATA sequence 的重传，客户端不发送 ACK、peer window 保持 4096，pending receive 仍精确只有先前真实 peer FIN 产生的单个 `Eof`，没有重复 payload/EOF；随后相同 peer FIN 的重传仍按设计获得 ACK，固定 linger 到期后 route 正常注销。现有只重放重复 FIN、丢弃其他 packet 的 linger 逻辑无需修改。下一步审计 linger 到期、route 已注销后再到达的迟到 DATA 是否由共享 listener 生成 unmatched RESET，且不会重新创建 session。
- [x] 验证 route 注销后迟到 DATA 的 unmatched 处理：共享 listener 先注册再注销指定 remote/connection ID，旧 session channel 随即关闭；相同 key 的迟到 DATA 被回复字段对应的 ST_RESET，incoming SYN 队列保持为空，RESET 回送不形成 reset loop，随后同一 key 可重新注册并注销。现有 demux 不会因迟到 DATA 重建幽灵 session。下一步审计 linger 内重复 FIN 获 ACK、linger 后相同 FIN 获 RESET 的边界切换，确认同一 wire packet 在 route 生命周期两侧行为一致且可解释。
- [x] 验证同一重复 FIN 穿越 linger 注销边界的响应切换：用 oneshot 精确同步 route 生命周期，同一 `peer_fin` 在 Closed route 仍存活时获得累计 STATE ACK；close 返回并注销 route 后再次发送，则获得 connection ID 不变、`seq_nr=原 ack_nr`、`ack_nr=原 seq_nr` 的 unmatched RESET。测试通过临时注册反向 connection ID route 捕获 RESET，并在断言后清理；现有共享 listener 行为符合“linger 内可恢复 ACK、linger 后明确终止”的边界，无需修改生产代码。下一步审计 route 注销与同 key 新 session 注册并发时的 registration generation，确保旧 session 的 detached cleanup 不会删除新 route。
- [x] 验证迟到 detached cleanup 不会删除同 key 新 generation：真实 UDP 测试先完成新 route 注册，再显式注入旧 registration ID 的 `UnregisterDetached`，随后用有响应的 command 作为 FIFO 屏障确认 cleanup 已被 listener 处理；新 route 仍能收到目标 STATE，最终可正常注销。现有 `(registration_id, sender)` 比较正确隔离 route generation。下一步审计 `Drop` 使用 `try_send` 提交 detached cleanup 时 command queue 已满的资源泄漏边界。
- [x] 修复 listener command queue 满时 `Drop` 丢失 detached cleanup：原容量 64 的 bounded queue 配合 `try_send` 会在 Full 时静默遗留 route；内部 register/unregister/shutdown/cleanup 控制通道改为 unbounded channel，使 `Drop` 可同步、非阻塞且不存在 Full 分支地提交 generation-aware cleanup。网络 datagram、session packet 与 incoming SYN 队列仍保持有界；直接 cleanup 投递测试及 stale generation FIFO 屏障真实 UDP 测试通过。下一步审计 listener 已停止、command receiver closed 时 session Drop 的清理行为，确认静默 send failure 不会造成活跃资源泄漏或 panic。
- [x] 验证 listener 停止后 detached cleanup 的 closed-channel 边界：真实 listener 先注册 route，再执行 shutdown 并等待 task 退出；task 持有的 session map 被销毁，packet channel 随即关闭，command sender 显示 closed。此后 Drop RAII cleanup 的 send failure 被安全忽略且不 panic，再注册明确返回 `uTP listener has stopped`；由于 receiver/task 与 route map 均已释放，不存在活跃资源泄漏，生产代码无需修改。下一步审计 shutdown command 与已排队 register/unregister 的 FIFO 收尾语义，避免请求方 oneshot 因 listener 提前退出而悬挂。
- [x] 验证 listener shutdown 的 FIFO 收尾语义：同一 unbounded command channel 依次排入 register、unregister、shutdown 与 shutdown 后 register；前三项按序获得成功响应，已注销 route 的 packet channel 关闭，listener 在 shutdown 处退出；最后一个 command 的 oneshot sender 随 receiver/队列销毁，使请求方立即得到 cancellation 而非悬挂。现有公开 API 会把该 cancellation 映射为 `uTP listener has stopped`，无需修改生产代码。下一步审计并发调用多个 shutdown 时只有首个请求得到成功响应、其余请求稳定返回 listener stopped 且不会 panic。
- [x] 验证并发 listener shutdown 的单赢家语义：两个 cloned handle 同时调用公开 `shutdown()`，恰好一个请求获得成功响应并触发 task 退出，另一个请求随剩余 command/oneshot sender 销毁而稳定返回 `uTP listener has stopped`；listener task 正常 join、command channel 关闭，全程无悬挂或 panic。现有实现无需修改。下一步审计 shutdown 与 UDP datagram 同时 ready 时的 select 边界，确认最多只处理 shutdown 前被选中的单包且 task 退出后 socket/route 不残留。
- [x] 验证 shutdown 与 UDP datagram 同时 ready 的无偏 select 边界：预先就绪的单个 DATA 允许在 shutdown 被选择前路由一次，或留在 socket 中，两种结果均合法；listener task join 后 route packet channel 必然关闭。随后发送带不同 timestamp 的新 DATA，可由仍持有 socket 的调用方直接读取，证明已退出 listener 不再消费 datagram、也没有残留 route task。现有实现无需修改。下一步审计 shutdown 后 incoming SYN receiver 与所有注册 session receiver 是否同时关闭，确保等待方都能退出。
- [x] 验证 listener shutdown 关闭全部等待通道：注册两个独立 session route 并保留 incoming SYN receiver，shutdown 且 join listener task 后，task 持有的 incoming sender 与 session map 中所有 packet sender 同时释放，三个 receiver 均返回 `None`。等待 accept 或 session packet 的任务可自然退出，无需额外取消信号，生产代码无需修改。下一步审计 shutdown 前已缓冲 incoming SYN/session packet 的 drain 语义：receiver 应先交付既有缓冲，再返回 `None`，避免悄然丢失已路由事件。
- [x] 验证 shutdown 保留已缓冲的 incoming/session 事件：两个本地 peer 分别发送 ST_SYN 与已注册 route 的 STATE，测试先等待两个 channel 的缓冲长度均为 1，再 shutdown 并 join listener；receiver 仍各自完整交付原事件一次，随后才返回 `None`。因此 shutdown 只阻止新路由，不会清空已经成功路由的事件，生产代码无需修改。下一步审计 incoming SYN channel 满时的显式丢弃策略，确认不会阻塞现有 session datagram 分发，且后续腾出容量后可继续接收新 SYN。
- [x] 验证 incoming SYN 队列满载不阻塞 session 分发且容量可恢复：capacity=1 时先缓冲 SYN1，再从同一 UDP peer 顺序发送 SYN2 与已注册 route 的 STATE；SYN2 因 `try_send` Full 被丢弃，STATE 仍正常路由。取走 SYN1 后发送 SYN3 可正常入队，且队列无残留 SYN2。现有 listener 保持数据面非阻塞，生产代码无需修改。下一步审计 incoming SYN receiver 被调用方提前 drop 时，Closed send error 是否只丢弃新 SYN而不终止 listener 或影响现有 session route。
- [x] 验证 incoming SYN receiver 提前 drop 不影响 listener 与现有 session route：关闭 accept 消费端后，从同一 UDP peer 先发送未知 SYN 触发 `try_send` Closed，再连续发送两个已注册 connection ID 的 STATE；两包仍按序进入原 route，随后 unregister、shutdown 与 listener join 均正常。Closed 只使新 SYN 静默丢弃，不会终止共享 listener，生产代码无需修改。下一步审计 session packet receiver 提前 drop 时 route 的自清理与后续 unmatched RESET，确认其他 route 不受影响。
- [x] 修复 session packet receiver 提前 drop 后首包被静默吞掉：BEP 29 将 ST_RESET 定义为远端无该 connection 状态、旧连接应终止；listener 现在从 `TrySendError::Closed(packet)` 取回原包，删除对应 route 后立即按 unmatched 规则回复 RESET，避免对端等待重传超时。`Full` 仍保持非阻塞丢包，RESET 输入仍不形成 reset loop；同一 peer 的另一 connection ID 正常分发，后续同 key 包也继续获得 RESET。下一步审计 closed receiver 的首个 ST_RESET 是否只清理 route 而不回送 RESET，确保修复没有引入 reset loop。
- [x] 使用已验证 metadata 解析真实资源布局：名称 `ubuntu-24.10-desktop-amd64.iso`，总大小 5,665,497,088 字节（约 5.28 GiB），标准 piece 长度 262,144 字节，共 21,613 pieces。探针对 piece 0 逐个发送 16 KiB request，完整组装 262,144 字节并通过 metadata 中首个 piece SHA-1；随后 ST_RESET 主动结束，退出码为 0。完整落盘前已检查工作盘约剩 13 GiB，而构建 `target/` 已占约 42 GiB。
- [x] 完成新一轮 listener/时序互操作修复：控制命令改为不会因队列满而遗失 route cleanup 的 unbounded channel；重复 SYN 复用缓存 STATE，已注册 route 的碰撞 SYN 静默忽略，session 数据队列满时的 RESET 仍能终止 route；所有 production 收包路径使用 listener 记录的 datagram 到达时刻计算 timestamp difference、RTT 与 activity，避免 actor 排队延迟污染拥塞状态。
- [x] 补齐长流状态机与流控边界：DATA payload 上限与 advertised receive window 分离，默认 payload 钳为 1200 字节；一次 SACK 可调度所有已有三个更晚 ACK 的缺口，重复/重叠 SACK 不重复减窗；peer FIN 可捎带确认本地 FIN；接收窗口同时扣除乱序、connection 待取、session 待交付及应用尚未读取的 stream payload，实际 byte-stream 窗口上限 1 MiB，应用消费后主动发送 STATE window update；`max_window=0` 且 peer 窗口非零时，idle timeout 恢复一个受 peer window 限制的最小发送窗口。合法 RESET 使用独立优先通道抢占满队列、pending payload 及已阻塞的 stream write，并清空旧数据；畸形 RESET 不终止 route，stream 将远端终止明确映射为 `ConnectionReset`。126 个 uTP 定向测试全部通过。
- [x] 增加 uTP 字节流与真实 peer session 桥接：`connect_stream_via_listener` 将注册 session 驱动为自定义 `UtpStream`（实现 `AsyncRead + AsyncWrite`），通用 `establish_outbound_peer_session_with_policy` 让 TCP/uTP 复用同一 BitTorrent handshake、bitfield、DHT/extension 与下载状态机。新增本地 WebTorrent/`utp-native` seeder 和 ignored 集成测试，关闭 DHT/LSD/tracker/NAT 后经 `utpIncoming` 下载 5 个 piece、65,573 字节，验证 raw info hash、全部 piece、落盘状态及源/目标逐字节一致。生产 torrent lifecycle 的 mixed TCP/uTP transport channel 与 fallback 策略仍作为独立重构任务，不在本轮协议修复中扩张。
- [x] 修复 BitTorrent peer wire 的健康静默误判：完整空闲一个消息超时窗口后先发送 4 字节零长度 keep-alive，并重新等待一个完整窗口；只有第二次持续静默才返回原 `TimedOut` 供上层重连。已读入部分长度前缀或 payload 时仍立即超时，绝不向半帧中插入发送侧字节。测试覆盖探测后恢复、连续静默和部分帧三条边界；该策略同时作用于 TCP 与 uTP 承载的统一 `PeerSession`。
- [x] 增加 peer keep-alive 经真实本地 uTP 字节流传输的集成测试：两个 loopback UDP listener 建立 `UtpStream`，客户端 `PeerSession` 空闲超时后令服务端读到精确 `00 00 00 00`，服务端再回送 keep-alive 与 `Unchoke`，客户端跳过 keep-alive 并恢复返回 `Unchoke`。测试证明上一修复不只在内存 duplex 生效，也穿过共享 listener、uTP packet/ACK 驱动和字节流桥接。
- [x] 增加统一 `PeerTransport::{Tcp,Utp}` 字节流边界：enum 对两种具体 stream 完整转发 `AsyncRead + AsyncWrite`，不使用 trait object、额外锁或后台任务，并满足调度器要求的 `Unpin + Send + 'static`。真实 loopback TCP 测试经该类型运行通用 `PeerSession` 并收到 `Unchoke`；既有真实本地 uTP keep-alive 测试也改经 `PeerTransport::Utp` 运行。当前生产 channel 尚未从 `PeerSession<TcpStream>` 切换，下一步只迁移 outbound session channel 与连接结果。
- [x] 将生产 peer scheduler channel 迁移为 `PeerSession<PeerTransport>`：outbound TCP 建连后在握手边界包装为 `PeerTransport::Tcp`，tracker/private-scope/admission permit 与失败记录逻辑不变；共享 channel 的 inbound TCP accept 同样只在调度入口包装，公开低层 inbound TCP helper 继续返回 `PeerSession<TcpStream>`。真实 TCP 定向测试覆盖 outbound channel 变体、DHT `PORT`、inbound service、tracker peer 会话与公开 accept API。当前仍只建立 TCP；下一步为 outbound connector 注入共享 uTP runtime 并定义明确的 transport 尝试顺序。
- [x] 修复共享 uTP listener 在出站 SYN future 被取消时遗留 route 的问题：注册成功后立即安装携带 `registration_id` 的 RAII cleanup guard，握手成功后把 guard 转交给 `UtpRegisteredSession`，超时、任务取消和错误返回均通过同一代际校验的 detached unregister 清理。真实 UDP 回归测试以外层 20ms timeout 取消内部 1s 握手，随后同 key 能立即重新注册，不再出现 `uTP session route is already registered`。
- [x] 增加可复用的 `SharedUtpService` 与 `OutboundPeerConnector`：同一 torrent 的所有出站 uTP 会话共用一个 UDP socket/listener actor，策略显式区分 `TcpOnly`、`UtpOnly` 和 `UtpThenTcp`；生产 torrent lifecycle 使用 uTP 优先、TCP 回退，tracker/private-scope/permit、BitTorrent handshake 和统一 peer scheduler 均保持原路径。真实 loopback 测试覆盖纯 uTP 建连、TCP 回退和两种 transport 进入同一 `PeerSession`。
- [x] 将 WebTorrent uTP 实战从手工 stream 探针升级为正式 `run_static_peer_lifecycle` 下载：peer batch 经生产 connector 建立 `PeerTransport::Utp`，再由统一调度器完成 interested/unchoke、piece claim、SHA-1 校验、落盘和共享状态更新；本地 `utp-native` seeder 报告 `utpIncoming`，5 个 pieces、65,573 字节全部完成，目标文件与源数据逐字节一致。
- [x] 修复混合传输策略对 TCP-only peer 的 10 秒阻塞回归：`UtpThenTcp` 仅使用最多 500ms 的 uTP 优先探测窗口，失败后立即按原连接超时尝试 TCP；`UtpOnly` 仍保留调用方给出的完整 timeout 和 SYN 重传空间。新增 10 秒总超时下 2 秒内必须完成 TCP fallback 的行为测试，原失败的 BEP 14 LSD 端到端下载恢复为约 0.62 秒完成。
- [x] 修复 uTP 探测延迟放大的优雅停止/完成 announce 竞态：`TorrentTaskManager::stop` 先锁定共享下载状态并同步发布最新 transfer stats，再广播 shutdown；tracker lifecycle 收尾若发现 `left=0` 且尚未 announce，则先补发 `completed` 再发送 `stopped`。两个纯状态测试分别覆盖停止前统计屏障和收尾事件顺序，BEP 27 私有 torrent 端到端测试连续 10 次稳定按 `started → completed → stopped` 完成。
- [x] 完成生产 uTP 接入收尾验证：严格 `cargo clippy --all-targets -- -D warnings` 与格式/diff 检查通过；默认测试共 864 个 lib 测试和 36 个 binary/集成测试通过、0 失败（2 个外部实战默认忽略）。另行执行 ignored WebTorrent/`utp-native` 实战，正式 lifecycle 经 `utpIncoming` 在约 0.53 秒内完成 5 pieces、65,573 字节下载并逐字节校验一致。
- [x] 将出站 uTP listener 从“每个 torrent 一个”提升为 `TorrentTaskManager` 级共享服务：manager 只绑定一次 UDP socket/listener actor，准备公开或私有 torrent 时都把同一 `SharedUtpService` clone 注入各自 connector；独立 prepare API 未提供共享服务时仍自行绑定，保持调用隔离。测试验证 manager 重复获取的 UDP 地址一致、public/private connector 指向同一地址且发现策略不串流，并以一个客户端 UDP listener 同时连接两个远端 peer，确认 connection key demux 正常。最终完整默认回归为 865 个 lib 测试和 37 个 binary/集成测试通过；ignored WebTorrent/`utp-native` 实战再次在约 0.54 秒内完成。
- [x] 为 manager 级共享 uTP listener 接入入站 peer 路由：UDP 与共享 TCP listener 绑定同一端口号，incoming SYN 由单 reader actor 接收后按连接并发完成 uTP accept，再读取 68 字节 BitTorrent handshake 并按原始 20-byte info hash 投递到既有 `InboundPeerRouter`。`RoutedInboundPeer` 改为承载统一 `PeerTransport`，torrent 侧继续完成返回 handshake 和 `PeerSession` 初始化；未知 info hash 明确拒绝。accept loop 仅持有 service inner 的 `Weak`，manager 与最后一个 clone 释放后 listener actor 会退出且 UDP 端口可立即重新绑定，避免异步引用环。真实 loopback 测试覆盖 manager 同端口入口、uTP route、双向 BitTorrent handshake、未知 torrent 和端口释放边界；最终完整默认回归为 868 个 lib 测试和 37 个 binary/集成测试通过。
- [x] 审计共享 TCP/uTP listener 的公网端口语义：tracker 与 DHT 都只宣告同一个数字端口，当前 manager 已让 TCP 和 UDP 在本机绑定该端口；仓库尚未实现 UPnP、NAT-PMP 或 PCP，因此不会自动为公网入站分别建立 TCP/UDP NAT 映射，这属于独立的 NAT 穿透能力而非 uTP 状态机缺陷。重新运行 ignored WebTorrent/`utp-native` 正式 lifecycle，0.68 秒内完成 5 pieces、65,573 字节下载并逐字节校验一致。
- [x] 复验 qBittorrent uTP 实战产物：使用 info hash `3f9aac158c7de8dfcab171ea58a17aabdf7fbc93` 的原始 metadata 扫描 `/private/tmp` 中 Ubuntu 24.10 ISO，恢复路径确认 21,613 个 pieces、5,665,497,088 字节全部 SHA-1 匹配，随后独立逐 piece 磁盘校验再次通过。由于恢复后 `left=0`，本轮测试按设计未重新连接 `192.0.2.214:6881`；当前在线互操作应由后续无落盘单 piece 探针独立验证。
- [x] 完成一次 qBittorrent 实时无落盘 uTP 单-piece 手工互操作：依次完成 uTP 与 BitTorrent handshake、`interested/unchoke`，再按 16 KiB block 请求并在内存组装 Ubuntu 24.10 的 piece 0；262,144 字节 SHA-1 与原始 metadata 匹配，0.32 秒完成且不创建或修改 ISO。在线 peer 不纳入自动 test case；可重复回归继续使用本地 WebTorrent/`utp-native` fixture，避免 CI 和开发测试依赖局域网服务。
- [x] 补齐 IPv6 loopback uTP 字节流集成覆盖：客户端与服务端分别在 `::1` 绑定独立共享 UDP listener，经 `UtpOnly` connector 建连后完成 `ping/pong` 双向 `AsyncRead/AsyncWrite` 和双方 shutdown；测试证明 listener demux、connection ID 与 `PeerTransport` 没有 IPv4 专属假设，生产代码无需修改。默认 binary/集成测试增至 38 个。
- [x] 补齐 manager 级 IPv6 入站 uTP 路由覆盖：向 manager 注入绑定 `::1` 的共享 TCP listener，确认其共享 UDP/uTP service 使用相同 IPv6 地址族和数字端口；IPv6 客户端完成 uTP 连接并发送 BitTorrent handshake 后，既有 router 按原始 20-byte info hash 投递 `PeerTransport::Utp`。生产代码无需修改，lib 测试增至 869 个。
- [x] 完成生产 uTP 接入的最终默认回归：`cargo test --all-targets` 中 869 个 lib 测试、5 个 CLI 测试及 `tests/` 下 33 个默认集成测试全部通过，共 907 个测试、0 失败；在线 real-peer 与本地 Node WebTorrent 两个外部实战保持 ignored。`cargo clippy --all-targets -- -D warnings`、`cargo fmt --check` 与 `git diff --check` 同时通过。
- [x] 在独立 `codex/utp-test-hardening` 分支增加首个无依赖 codec robustness corpus：固定 xorshift64 种子生成长度 0–512、每种长度 16 个样本，并显式注入合法 version 1 header，共 8,208 个 datagrams；`UtpPacket::decode` 对任意样本均不 panic，所有被接受的 packet 经 canonical encode 后再次 decode 与原结构一致。默认 binary/集成测试增至 39 个。
- [x] 增加 extension-chain 结构截断 corpus：构造 1–4 层合法 SACK/unknown extension 并验证完整 round-trip，再对每条 wire 从 header 起到扩展结构末端前逐字节截断，所有半条 extension header/payload 均返回错误且不 panic，完整结构后的任意 bytes 继续按协议作为 DATA payload。生产 codec 无需修改，默认 binary/集成测试增至 40 个。
- [x] 增加 SACK bit mapping 确定性边界 corpus：对 `ack_nr=0/1/32767/65534/65535` 与 4/8/12-byte bitmask 的每一个单独 bit 组合验证最低位对应 `ack+2`、跨字节偏移及 `u16` wrapping，共 960 个合法映射；0、非 4 倍数等 7 个非法长度全部拒绝。生产实现无需修改，默认 binary/集成测试增至 41 个。
- [x] 穷举 uTP header 首字节的全部 256 种 type/version nibble 组合：仅 BEP 29 version 1 与 `ST_DATA/FIN/STATE/RESET/SYN` 对应的 `0x01/0x11/0x21/0x31/0x41` 被接受并保持首字节 round-trip；其余组合按实现的事务前置顺序精确返回 unknown type 或 unsupported version。生产实现无需修改，默认 binary/集成测试增至 42 个。
- [x] 穷举 extension wire 的 type/length 一字节边界：unknown type `2..=255` 共 254 种及 payload length `0..=255` 全部 round-trip，256-byte payload 在编码前拒绝；SACK length `0..=255` 中只有 4–252 的正 4 倍数被接受，其余全部拒绝。生产实现无需修改，默认 binary/集成测试增至 43 个。
- [x] 完成 uTP codec robustness 分支收尾：`cargo test --all-targets` 共 869 个 lib 测试和 43 个 binary/集成测试通过，总计 912 个、0 失败，两个外部实战保持 ignored；`cargo clippy --all-targets -- -D warnings`、`cargo fmt --check` 与 `git diff --check` 全部通过。五项新测试仅增加离线确定性输入覆盖，没有修改生产 codec 或引入新依赖。
- [x] 增加完全离线的双向 uTP byte-stream soak：两个 loopback listener 同时交换并逐字节校验各 256 KiB，再由 barrier 对齐双方 shutdown，不依赖 `192.0.2.214` 或公网服务。测试暴露 acceptor 尚处于 `SynReceived` 时，stream driver 会抢先读取应用写入并以“byte stream requires a connected socket”退出；现在该阶段禁用应用 read 分支，先处理首个合法 `ST_DATA` 完成防伪握手。127 个 BEP 29 定向测试和新集成测试通过，默认 binary/集成测试增至 44 个；当时完整回归仅被既有 `multi_torrent_download_test` manifest 竞态阻挡（单独复跑通过、两次全量运行分别在 first/second torrent 断言失败），严格 Clippy、格式与 diff 检查通过。该测试扩大到 1 MiB/方向后暴露的活性退化由下一步骤解决。
- [x] 修复大 receive window 被误用作初始 congestion window：BEP 29 明确 `max_window` 与远端 advertised `wnd_size` 是两个独立上限，参考 libutp 初始化 socket 时只允许一个 packet；initiator/acceptor 现在均以 `min(wnd_size, 1200)` 初始化 `max_window`，不再因 1 MiB receive window 瞬间突发约 874 个 UDP DATA。纯状态机测试固定首批仅一个 1200-byte packet，原离线 soak 提升为双方各 1 MiB 后从超过 120 秒降至约 0.29 秒，并完成逐字节校验和同时 shutdown。128 个 BEP 29 定向测试及完整默认回归全部通过：870 个 lib、44 个 binary/集成，共 914 个；两个外部实战保持 ignored。
- [x] 将确定性丢包恢复覆盖提升到完整 `UtpStream`：测试专用 loopback UDP 中继按 wire packet type 只丢客户端第二个 `ST_DATA`，其余 SYN/STATE/DATA/FIN 原样双向转发；256 KiB 应用 payload 最终逐字节、有序到达并正常 EOF，中继断言目标 DATA 确实被丢弃，证明 SACK/fast retransmit 已贯通共享 listener、session channel、拥塞控制与字节流适配层。生产代码无需修改，默认 binary/集成测试增至 45 个；本 target 与 128 个 BEP 29 测试通过。完整套件随后再次命中既有 `multi_torrent_download_test` manifest 持久化竞态，失败 target 单独复跑通过；严格 Clippy、格式和 diff 检查通过。
- [x] 将 ACK 丢失后的 RTO 恢复覆盖提升到完整 `UtpStream`：中继记录首个客户端 DATA sequence，并持续丢弃服务端所有确认该 sequence 的 `ST_STATE`（包括专用 ACK 与 receive-window update），直到 wire 上观察到相同 DATA sequence 重传才放行确认。256 KiB payload 最终只交付一次且正常 EOF，证明 timeout 重传、重复 DATA 去重与重新 ACK 闭环正常；原单 DATA 丢失测试也同步要求观察到重复 sequence。生产代码无需修改，默认 binary/集成测试增至 46 个；本 target 通过，完整套件仍仅命中既有 `multi_torrent_download_test` manifest 竞态且单独复跑通过，严格 Clippy、格式和 diff 检查通过。
- [x] 修复多 torrent 停止时恢复清单的持久化竞态：`TorrentTaskManager::stop` 现在在共享状态锁内取得不可变 `FileItem` 快照并发布最新 tracker 统计，释放锁后通过 `RuntimeDataManager::save_file_state` 原子更新 manifest/sidecar，最后才广播 shutdown；磁盘 I/O 不跨 `MutexGuard.await`。确定性回归先把磁盘保持在未完成状态、仅在内存标记 piece 已验证，再断言 `stop()` 返回时落盘已同步；原双 torrent 集成测试连续两次通过。完整默认回归为 871 个 lib 测试和 46 个 binary/集成测试，共 917 个、0 失败（2 个外部实战 ignored）；严格 Clippy、格式与 diff 检查通过。
- [x] 修复 BEP 53 magnet CLI 两阶段选择测试的夹具竞态：第一次下载的 sidecar 会先于协议层 `Have(0)` 可见，旧测试据此立即杀进程，可能令模拟 peer 在读取 `Have` 时 EOF/panic，无法进入第二次 `accept`，最终表现为第二次下载 10 秒超时。现在用 oneshot 明确等待 peer 收到 `Have` 并关闭第一会话后才终止首次 CLI，不延长轮询超时；定向用例连续两次通过。
- [x] 将 FIN 丢失恢复覆盖提升到完整 `UtpStream`：loopback UDP 中继丢弃客户端首个 `ST_FIN`，并按 sequence 记录后续 wire packet；256 KiB payload 仍完整、有序到达，对端最终读取一次 EOF，代理明确观察到相同 FIN sequence 重传。证明 `AsyncWrite::shutdown`、FIN RTO、累计确认和 `AsyncRead::read_to_end` 的关闭闭环已贯通；生产代码无需修改，默认 binary/集成测试增至 47 个。
- [x] 将 FIN 确认丢失恢复覆盖提升到完整 `UtpStream`：中继在首个客户端 FIN 到达后，持续丢弃服务端所有以 `ack_nr` 累计确认该 FIN 的非 RESET packet，覆盖专用 STATE ACK 与对端 FIN 的捎带 ACK，直到观察到相同 FIN sequence 重传才放行。测试同时明确 `AsyncWrite::shutdown` 只关闭用户侧 duplex、并非等待远端确认的 barrier；调用方随后立即 drop `UtpStream`，独立后台 driver 仍持有注册 session 并完成 FIN RTO 重传，oneshot 在 wire 上观察到重传后才关闭共享 service；对端 payload/EOF 仍只交付一次。生产代码无需修改，默认 binary/集成测试增至 48 个。
- [x] 完成 uTP stream 丢包与生命周期收尾复验：完整默认回归为 871 个 lib 与 48 个 binary/集成测试，共 919 个、0 失败（2 个外部实战 ignored）；严格 Clippy、格式与 diff 检查全部通过。另行运行本地 WebTorrent 2.8.5/`utp-native` ignored 实战，正式 lifecycle 经 uTP 在约 0.65 秒内完成 5 pieces、65,573 字节下载。real-peer 测试继续要求显式 torrent/output/peer 环境变量，不纳入自动套件。
- [x] 验证 `UtpStream` 的 drop-only RAII 关闭路径：调用方写完 256 KiB 后不执行 `AsyncWrite::shutdown`、直接 drop stream，独立 driver 从 duplex EOF 发出 FIN；中继丢弃首个 FIN 后明确观察到相同 sequence 重传，对端完整读取 payload 后正常 EOF。自然作用域退出不会取消注册 session 或可靠关闭，生产代码无需修改；默认 binary/集成测试增至 49 个。

本地资料目前收录的 16 个计划内 BEP 已全部完成。下一阶段先集中处理路线中暂缓的代码重构、性能与测试基础设施问题，再决定是否扩展到本地目录之外的 BEP。

## 协议完成后的集中重构

- [x] 清除全库 Clippy 的首个硬阻断：`decode_dict_entry` 原有 `loop` 的所有分支都会立即返回，现改为一次顺序解析 key/value，并直接使用调用方的 `&mut usize`，不再构造 `&mut &mut usize`。新增非字符串字典 key 回归测试，27 个 bencode 测试通过；普通 lib Clippy 从编译失败恢复为成功并报告 46 个待处理 warning。下一步继续选择一个无需架构改动的 lint 小组。
- [x] 清理 bencode 剩余的类型复杂度 lint：用私有 `ByteRange` 和 `DecodedDictEntry` 别名表达 value 原始字节范围与单条字典解析结果，不改变返回数据或公开 API。27 个 bencode 测试继续通过，普通 lib Clippy 剩余 warning 从 46 降至 45，`src/bencode.rs` 已无报告。下一步处理另一个模块的低风险机械 lint。
- [x] 清理 `file_manager` 的 4 个纯机械 lint：路径转换直接传 `PathBuf::from`，格式化参数移除冗余引用，单文件读取和写入的 `u64` 长度移除同类型 cast；piece size、offset 与磁盘 I/O 语义不变。32 个 file_manager 测试通过，普通 lib Clippy warning 从 45 降至 41。类型复杂度与 `div_ceil` 分开处理。
- [x] 将单文件 piece 数量的手写向上取整替换为标准 `u64::div_ceil`，避免 `length + piece_length - 1` 的中间加法，并新增零长度、精确整除和末 piece 不完整三类映射测试。33 个 file_manager 测试通过，普通 lib Clippy warning 从 41 降至 40。下一步收敛 `piece_to_files_map` 的复杂 tuple 类型。
- [x] 将 `piece_to_files_map` 的 `(usize, u64, u64)` 替换为具名 `PieceFileChunk { file_index, file_offset, length }`：字段私有并提供只读 accessor，构造与读写路径不再依赖三个整数的位置记忆。缓存字段暂保持公开以兼容各模块的 `FileItem` 字面量初始化，后续构造器重构时再私有化。33 个 file_manager 测试通过，该模块已无 Clippy 报告，全库 warning 从 40 降至 39。
- [x] 清理 lifecycle 结果汇合处的冗余错误闭包：`latest_tracker_response.map_err` 直接使用 `std::io::Error::other`，与相邻 peer result 转换保持一致，不改变错误类型或调度时序。停止生命周期结果测试通过，`src/lifecycle.rs` 已无 Clippy 报告，全库 warning 从 39 降至 38。
- [x] 清理 metainfo 单文件与目录创建路径的 2 个冗余字段初始化：`pieces: pieces` 改为 Rust 字段简写 `pieces`，不改变 bencode 内容、piece hash 或 raw info bytes。79 个 metainfo 测试通过，全库 Clippy warning 从 38 降至 36；该模块其余控制流、集合参数和向上取整 lint 分步处理。
- [x] 清理 metainfo Debug 输出中的冗余 hex 编码闭包：pieces 迭代器直接使用 `hex::encode` 函数项，SHA-1 原始字节和输出字符串不变。79 个 metainfo 测试通过，全库 Clippy warning 从 36 降至 35。
- [x] 清理 metainfo 三个 `TryFrom<BittorrentValue>` 实现末尾 match 分支的多余 `return`：非字典输入仍返回相同 `not a dict` 错误，字段提取和验证顺序不变。79 个 metainfo 测试通过，全库 Clippy warning 从 35 降至 32。
- [x] 将 metainfo `calc_pieces` 的只读文件列表从 `&Vec<PathBuf>` 改为 `&[PathBuf]`，并把单文件调用从临时 Vec 收敛为单元素切片；目录调用可继续透明借用 Vec。文件顺序、跨文件 piece 拼接和哈希计算不变，79 个 metainfo 测试通过，全库 Clippy warning 从 32 降至 31。
- [x] 将 metainfo 预分配 piece 容量的手写向上取整替换为 `total_size.div_ceil(piece_size)`，保持空文件、整除与末 piece 不完整时的数量语义，并避免 `total_size + piece_size - 1` 的中间加法溢出。79 个 metainfo 测试通过，全库 Clippy warning 从 31 降至 30；`piece_size=0` 的非法调用行为本步不扩展。
- [x] 将 metainfo 目录遍历从“Vec 非空检查后 `pop().unwrap()`”改为 `while let Some(dir) = dirs.pop()`：仍以同一 Vec 作为 LIFO 栈，目录发现和压栈顺序不变，因此文件列表与跨文件 piece 拼接顺序不变，同时移除检查/取值分离的 panic 点。79 个 metainfo 测试通过，`src/metainfo.rs` 已无 Clippy 报告，全库 warning 从 30 降至 29。
- [x] 清理 torrent 文件准备路径的 fallible conversion lint：`BencodeValue -> BittorrentValue` 已由 `From` 保证不可失败，现直接使用 `BittorrentValue::from`；外层 `BittorrentValue -> Metainfo` 的真实字段验证仍保留 `TryFrom` 与错误传播。公开/私有 torrent 共用服务的本地测试通过，`src/torrent_runner.rs` 已无 Clippy 报告，全库 warning 从 29 降至 28。
- [x] 清理 tracker manager 两个 HTTP response 路径的不可失败转换：`BencodeValue -> BittorrentValue` 改用 `From`，真正会失败的 `TrackerResponse::try_from` 保持验证；source-bound 入口同时直接返回该 `Result`，移除多余 `Ok(...?)`。34 个 tracker manager 测试通过，覆盖 HTTP/UDP、source binding、tier fallback 与周期 announce，全库 Clippy warning 从 28 降至 25。
- [x] 为 `TrackerManager<ReqwestTrackerHttpClient>` 实现 `Default` 并严格委托 `new()`：每次默认构造仍生成独立随机 announce key，初始化空 HTTP/UDP client cache，并把同一 key 传给 source-bound UDP clients。34 个 tracker manager 测试通过，全库 Clippy warning 从 25 降至 24。
- [x] 将 tracker tier 外层索引循环改为直接 `tiers.iter_mut()`：当前 tier 的尝试顺序、内层 tracker index 和成功后的 `remove/insert(0)` promotion 完全保留，同时缩小可变访问范围。tier 顺序、空列表和成功 promotion 的 3 个测试通过，全库 Clippy warning 从 24 降至 23。
- [x] 将 `ReqwestTrackerHttpClient::get_from` 实现从显式 `impl Future + Send` 包裹改为等价的 `async fn`：trait 仍声明返回 future 必须为 `Send`，编译器已验证实现满足该契约；`ClientBuilder::local_address`、`.no_proxy()` 与响应读取流程不变。真实 IPv6 loopback source-bind 测试通过，全库 Clippy warning 从 23 降至 22。
- [x] 将 `TokioUdpTrackerTimeout::timeout` 实现从显式 `impl Future + Send` 包裹改为等价的泛型 `async fn`：trait 的 `F: Future + Send` 与返回 future 的 `Send` 契约保持不变，生产实现仍直接把 Tokio deadline 的 `Elapsed` 映射为 `None`。新增正常完成返回 `Some(output)` 和零时限 pending future 返回 `None` 的边界测试，全库 Clippy warning 从 22 降至 21。
- [x] 将 `TokioUdpTrackerResolver::resolve` 实现从显式 `impl Future + Send` 包裹改为等价的 `async fn`：trait 仍要求返回 future 为 `Send`，`lookup_host((host, port))` 的输入与结果收集保持不变。新增生产 resolver 的 `localhost` 测试，确认结果非空且所有地址保留请求端口；既有 mock 测试继续覆盖空结果、IPv4 优先和来源地址族边界，全库 Clippy warning 从 21 降至 20。
- [x] 将 `TokioUdpTrackerTransport::exchange` 实现从显式 `impl Future + Send` 包裹改为等价的 `async fn`：trait 的 `Send` 契约保持不变，仍按 tracker 地址族选择 IPv4/IPv6 unspecified source，再调用统一 datagram 交换函数。IPv4、IPv6、显式 IPv6 source bind 与来源地址族不匹配共 4 个真实本地 UDP 测试通过，全库 Clippy warning 从 20 降至 19；`src/tracker/udp.rs` 只剩一个高参数函数提示。
- [x] 将 peer `Piece` 接收路径的三层嵌套判断合并为等价 let-chain：消息必须是 `Piece`、piece index 必须匹配 active download plan，且该 block 必须使 piece 完整，才写入 `completed_piece` 并清空 active plan。匹配 piece 完成与错误 piece index 延迟 block 被忽略的两个定向测试通过，全库 Clippy warning 从 19 降至 17。
- [x] 将 `configure_piece_availability` 的 deferred bitfield 取出与校验失败分支合并为等价 let-chain：失败时仍先把原始 bytes 放回 session 再返回原错误，成功时才安装新的 availability。新增“错误 0-piece 配置失败后以 1-piece 重试成功”的恢复测试，全库 Clippy warning 从 17 降至 16；`src/peer/session.rs` 的可合并控制流提示已清空。
- [x] 将 DHT maintenance 调度收尾的“无剩余 ping”与“response sender 尚存在”判断合并为等价 let-chain：仍有在途 ping 时保留 sender，空批次才发送一次汇总并消费 sender。空 maintenance 立即返回与重叠 maintenance 跳过已占用节点的两个真实本地 UDP 测试通过，全库 Clippy warning 从 16 降至 15。
- [x] 将单个 DHT maintenance ping 收尾的“remaining 归零”与“response sender 尚存在”判断合并为等价 let-chain。新增纯状态测试：两个在途 ping 的首个成功结果不会提前发送，第二个失败结果完成后才收到 `responded=1, failed=1` 的一次性汇总。全库 Clippy warning 从 15 降至 14；可简化控制流 lint 已清空，剩余为一个类型复杂度和高参数函数提示。
- [x] 用私有 `DecodedNodeFields` 类型别名表达 KRPC node response 解码结果 `(families, IPv4 nodes, IPv6 nodes)`，不改变 tuple 解构、compact node 原始字节或公开 API。IPv4/IPv6/both round-trip 与错误 compact-node 长度测试通过，全库 Clippy warning 从 14 降至 13；剩余全部为高参数函数提示。
- [x] 审计 UDP tracker adapter 的高参数提示：尝试改为 `UdpTrackerClient` method 后确认 Clippy 仍计入 receiver，无法降低参数数且会无收益地改变公开 API，因此撤回试验。最终保留 `request_udp` 的扁平依赖注入，并以局部注释和 `allow` 说明 transport、timeout、clock、DNS 与 ID generator 必须可独立替换以支持确定性 BEP 15 测试。正常 connect+announce 与非法 scheme 在生成 ID/发包前拒绝的测试通过，全库 warning 从 13 降至 12，`src/tracker/udp.rs` 已无报告。
- [x] 审计 tracker periodic announce 的高参数提示：tracker tiers、started 集合、source IP 与最近响应是循环持有的初始状态，sleeper、transfer stats、peer observations 与 shutdown 则有彼此独立的更新/关闭语义，不强塞入无行为参数袋；保留公开签名并添加带理由的局部 `allow`。按最新 interval 等待并停止、下载完成只发送一次 completed 的生命周期测试通过，全库 warning 从 12 降至 11，`src/tracker/tracker_manager.rs` 已无报告。
- [x] 将 DHT runtime 内部构造器的 maintenance 与 bucket refresh 两个后台定时配置归入私有 `DhtRuntimeSchedules`，socket、local node ID、双栈 seeds 与 query timeout 继续显式传递；三个公开 spawn API 不变。IPv4 空 maintenance 与 IPv4/IPv6 socket clone 生命周期测试通过，全库 Clippy warning 从 11 降至 10。
- [x] 将 IPv4 入站 KRPC 查询共享的 routing table、peer store、token manager、local node ID 与当前协议时间归入私有 `IncomingQueryContext`，socket、已分类消息和远端地址继续作为 I/O 输入显式传递；生产 actor 与测试 helper 共用该边界。get_peers 命中返回 values 与 announce_peer 显式端口/错误 token 测试通过，全库 Clippy warning 从 10 降至 9；DHT runtime 只剩 maintenance 调度器一处高参数提示。
- [x] 审计 DHT maintenance 调度器的高参数提示：各参数是 actor loop 分别拥有的 transaction、routing、waiter、pending-node 与 timeout 状态，只在单次调度中短期借用；不把多组 `&mut` 隐藏进跨 `await` 的临时参数袋，保留扁平签名并添加带理由的局部 `allow`。成功+超时批次汇合及 KRPC error 无需等待 timeout 的测试通过，全库 warning 从 9 降至 8，DHT 模块已无报告。
- [x] 审计 `connect_peer_session` 高参数提示：该函数是下层 listen-port/transport-policy 连接 API 的默认便捷包装，peer identity、metadata 能力、verified pieces、wire limit 与 connection/handshake/message 三阶段 timeout 必须保持一一对应；不单独引入不一致的配置对象，保留签名并添加带理由的局部 `allow`。本地 outbound handshake 成功与 tracker self-peer 连接前拒绝测试通过，全库 warning 从 8 降至 7。
- [x] 审计 `accept_peer_session` 高参数提示：该函数与下层 inbound listen-port/DHT-port/PEX-policy API 对齐，并提供三项默认值；info hash、peer ID、metadata 能力、verified pieces、wire limit 与 handshake/message timeout 保持显式，不为单个 wrapper 引入配置对象。添加带理由的局部 `allow`，inbound 握手+bitfield 成功及错误 info hash 拒绝测试通过，全库 warning 从 7 降至 6。
- [x] 审计 `accept_next_peer_session` 高参数提示：该函数仅负责从 listener accept 一个 TCP stream、保留 remote address，并从 listener 派生广播端口后把相同 inbound 协议限制交给底层 helper；不引入无状态 listener wrapper。添加带理由的局部 `allow`，成功握手/bitfield 与 local peer ID 回复前拒绝测试通过，全库 warning 从 6 降至 5。
- [x] 审计 `accept_peer_sessions_until_shutdown` 的 14 参数提示：前半是与 routed inbound 对称的握手/扩展能力，后半 admission channel、session semaphore、tracker generation 与 shutdown 是独立关闭和更新的并发信号；本步不同时破坏两条公开入口的对称签名，保留显式生命周期并添加局部理由。配置 DHT `PORT` 与在 accept 前预留 channel capacity 的本地 TCP 测试通过，全库 warning 从 5 降至 4。
- [x] 审计 `run_peer_sessions` 高参数提示：accepted-session 输入、共享下载状态、并发上限、active-count 输出，以及 PEX batch、DHT candidate、tracker generation、shutdown 均有独立 clone/关闭/更新语义；不以通道参数袋隐藏 scheduler 状态，保留签名并添加局部理由。响应 peer 不被沉默 peer 阻塞与零并发上限拒绝测试通过，全库 warning 从 4 降至 3。
- [x] 审计 `run_inbound_peer_service` 高参数提示：该函数是统一 `run_peer_service` 的 inbound/initial-session 便捷包装，只负责从 `FileItem` 建立默认 transfer/active watch 通道并并发注入 initial sessions；不单独改变与统一入口对齐的协议参数。添加局部理由，listener accept、握手、scheduler 与 shutdown 全生命周期测试通过，全库 warning 从 3 降至 2。
- [x] 为 outbound 初始握手引入私有 `PeerHandshakeConfig<'a>`：集中 info hash、本机 peer ID、metadata size、listen/DHT port、PEX policy 与 verified pieces 等本机身份/能力声明；expected remote peer ID、是否发送 interested 与 handshake timeout 继续作为阶段策略显式传入。扩展握手 metadata/listen-port 与 tracker peer ID 不匹配拒绝测试通过，全库 warning 从 2 降至 1；下一步由 inbound helper 复用同一配置类型。
- [x] 让 inbound exchange、pre-read routed inbound complete helper 与 outbound 路径统一复用 `PeerHandshakeConfig`，remote handshake 与 handshake timeout 继续作为阶段输入；移除 complete helper 原有的高参数局部 `allow`。配置 DHT `PORT` 与错误 info hash 拒绝测试通过，普通 `cargo clippy --lib` 从 1 个 warning 降至零；下一步审计 `cargo clippy --all-targets`。
- [x] 完成 `cargo clippy --all-targets` 首轮审计：所有 target 编译通过，普通 lib 继续零 warning；测试代码共 28 条，精确分组为 Default 后字段赋值 6、字面量/`expect`/slice/`vec!` 表达式 13、mock `manual_async_fn` 4、不可失败转换 1、仅测试构建可见的高参数 helper 4。下一步从独立 `tests/bep47_end_to_end_test.rs` 的 3 条初始化 lint 开始。
- [x] 清理 BEP 47 端到端测试的 3 条 Default 后字段赋值：executable、padding、symlink 属性分别使用 struct update syntax 一次性置位，其余属性继续来自 `Default`。本地 UDP tracker + TCP peer 下载、padding 跳过及文件属性物化测试通过，`cargo clippy --all-targets` warning 从 28 降至 25，BEP 47 集成 target 已无报告。
- [x] 规范 BEP 03 端到端测试中的 BEP 15 protocol ID 十六进制字面量：补前导零并按 4 位等宽分组为 `0x0417_2710_1980_u64`，数值及 big-endian wire bytes 不变。本地 UDP tracker、TCP peer 与文件写入完整下载流测试通过，`cargo clippy --all-targets` warning 从 25 降至 24，BEP 03 集成 target 已无报告。
- [x] 清理 tracker mock 中的不可失败转换：测试构造的 `BencodeValue -> BittorrentValue` 改用 `From`，真正可能失败的 `BittorrentValue -> Metainfo` 继续使用 `TryFrom`。BEP 12 tier fallback 与成功 tracker promotion 测试通过，`cargo clippy --all-targets` warning 从 24 降至 23；tracker mock 仅余一条 `manual_async_fn`。
- [x] 将 `RecordingMockHttpClient::get` 的显式 `impl Future + Send` 包裹改为等价的 `async fn`，URL 仍在 future 被 await 时写入共享记录，响应仍从预设 bytes 克隆；BEP 03 tracker URL/字典 peers 与 BEP 23 compact peers 两条测试通过，`cargo clippy --all-targets` warning 从 23 降至 22，tracker mock target 已无报告。
- [x] 将多文件 fixture 批量解析测试的 3 个动态 `expect(&format!(...))` 改为惰性 `unwrap_or_else`，读取、bencode 解码、metainfo 解析的中文 panic 文本保持不变，成功路径不再构造消息字符串。两个 torrent fixture 均解析通过，`cargo clippy --all-targets` warning 从 22 降至 19；所有独立集成测试 target 已无报告，剩余均为 `lib test` lint。
- [x] 将 private tracker scope 测试的 3 个单元素 `&[peer.clone()]` 改为 `std::slice::from_ref(&peer)`：scope 仍从 slice 复制 `(IP, port)` 身份，测试变量继续用于预期集合，不再克隆完整 `PeerInfo`。同 tracker 累计与切换 tracker 清空替换测试通过，`cargo clippy --all-targets` warning 从 19 降至 16，lifecycle 测试已无报告。
- [x] 将 metainfo 测试中 6 个仅包含一个 20-byte piece hash 的临时 `Vec` 改为单元素数组：`.concat()` 产生的原始 pieces bytes、解析路径与断言不变，同时避免无意义堆分配。79 个 metainfo 测试通过，`cargo clippy --all-targets` warning 从 16 降至 10，metainfo 测试已无报告。
- [x] 将 magnet bootstrap 测试的 `UnusedTrackerClient::get` 从显式 `impl Future + Send` 包裹改为等价 `async fn`：mock 仍在任何 tracker 调用时立即返回相同错误，生产 bootstrap 与 DHT/metadata 路径不变。6 个 magnet bootstrap 测试通过，`cargo clippy --all-targets` warning 从 10 降至 9，magnet bootstrap 测试已无报告。
- [x] 将 tracker manager 测试中 `MockTrackerHttpClient` 与 `SourceAwareTrackerHttpClient` 的默认 `get` 从显式 `impl Future + Send` 包裹改为等价 `async fn`：前者仍克隆预设响应，后者仍拒绝不应触发的默认 HTTP 路径，source-bound override 不变。34 个 tracker manager 测试通过，`cargo clippy --all-targets` warning 从 9 降至 7，`manual_async_fn` 已清空。
- [x] 将 peer download 的 BEP 47 padding 属性测试夹具从 `Default` 后赋值改为 struct update syntax：`padding=true` 一次性构造，其余 executable/hidden/symlink 位仍取默认 false。padding 跨 piece 边界时预填零并跳过完整 padding block 的定向测试通过，`cargo clippy --all-targets` warning 从 7 降至 6。
- [x] 将 file manager 测试的 BEP 47 symlink 与 padding 属性夹具从 `Default` 后赋值改为 struct update syntax：分别只置 `symlink=true` 或 `padding=true`，其余属性位保持默认 false。symlink 安全物化、既有文件保护、execute bits 与 padding piece-space 共 4 个测试通过，`cargo clippy --all-targets` warning 从 6 降至 4；剩余均为仅测试 helper 的高参数提示。
- [x] 将 DHT runtime 的 `serve_incoming_query` 测试 helper 改为复用已有 `IncomingQueryContext`：socket、wire bytes、来源地址与 transaction manager 保持为分类阶段输入，routing/peer/token/local ID/time 作为 query 处理上下文传入，参数从 9 降至 5。get_peers 命中返回 values 的本地 UDP 测试通过，`cargo clippy --all-targets` warning 从 4 降至 3；剩余均为 uTP 测试 helper。
- [x] 将三个 uTP exclusive-socket 测试 helper 共用的 timestamp difference 与 receive window 归入仅测试可见的 `UtpSendTestConfig`：socket、remote、connection、payload/batch、clock 与 timeout 仍保持独立，三个 helper 均由 8 参数降至 7。batch fast retransmit、空/过期 batch、window-limited stream 与 timeout retransmit 共 4 个本地 UDP 测试通过，`cargo clippy --all-targets` warning 从 3 降至零。
- [x] 完成首轮集中 Clippy 重构的完整本地回归：799 个 lib 测试、5 个 CLI 测试及 `tests/` 下 13 个集成 target 的 24 个测试全部通过，共 828 个测试；覆盖 DHT、tracker、TCP peer、uTP、magnet、多 torrent、BEP 47 文件属性与恢复路径。严格 Clippy 保持零 warning，下一步只整理提交边界。

## 暂缓的优化清单

- 更大的读缓冲、并行哈希和内存预分配策略。
- 多 peer 会话并发和排他 claim 已具备；稀有优先、endgame 按第四阶段逐步实现。
- 错误类型统一、模块重构和公共 API 美化。
- 清理严格 `cargo clippy --all-targets -- -D warnings` 报告的历史 lint；当前包含旧模块的类型复杂度、参数数量、可简化控制流和 API 风格提示，不在 BEP 9 收尾中穿插重构。
- 数据库/更复杂的任务持久化。

这些项目现在可按独立、可测试的小步骤逐项推进。

## 第二阶段：现代协议与公网可用性

第二阶段先补齐公网发现、BitTorrent v2/hybrid、自动端口映射和 peer 协议加密；这些能力完成后，再进入集中模块重构和性能优化。仍然保持一次只实现一个可独立测试的小功能。

建议顺序：

1. 公网 DHT bootstrap。
2. BEP 52 BitTorrent v2，再实现 hybrid torrent。
3. NAT-PMP、PCP、UPnP IGD 自动 TCP/UDP 端口映射。
4. MSE/PE peer 协议加密。

### NAT 穿透

- [x] 实现 UPnP IGD 的 SSDP 协议原语：编码发往 `239.255.255.250:1900` 的合法 `M-SEARCH`，限制 `MX` 为 1..=5 秒；解析大小写不敏感的 200 响应，校验必需的绝对 HTTP(S) `LOCATION`，并将 ST/USN 保持为原始字节。离线测试覆盖精确 wire 格式、非法 MX、大小写、非 UTF-8 USN、缺少 LOCATION、错误状态与可忽略响应 body。
- [x] 实现可注入 UDP socket 的 SSDP 设备发现：同一 M-SEARCH 发送两次、统一 deadline 收集响应、忽略畸形报文并按 LOCATION 去重；生产 socket 显式设置 IPv4 组播出口和 TTL=2。真实 loopback UDP 测试覆盖重发、畸形响应与重复响应。
- [x] 解析 UPnP 设备描述并按 `WANIPConnection:2`、`WANIPConnection:1`、`WANPPPConnection:1` 顺序选择服务；支持 URLBase 与相对 controlURL，拒绝超过 1 MiB、非法 XML、非法 URL和缺少受支持服务的描述。
- [x] 实现 SOAP `GetExternalIPAddress`、`AddPortMapping` 与 `DeletePortMapping`；TCP/UDP 使用相同监听端口，映射描述做 XML escape，HTTP/SOAP 请求有连接和总超时，SOAP fault 保留 errorDescription。双协议 lease 支持续期和显式关闭；UDP 添加失败会回滚 TCP，删除一项失败仍继续删除另一项。
- [x] CLI 增加显式 `--upnp`：在共享 TCP/uTP 监听端口建立永久 TCP/UDP 映射，正常完成、错误及 Ctrl-C 均尝试删除；发现或映射失败只警告并继续下载。真实 loopback HTTP+SOAP 实战覆盖描述下载、公网 IP、添加、续期和删除共 8 次请求；本机 `192.0.2.1` 路由器在显式 `en0/192.0.2.2` 组播出口下未返回 SSDP 响应，因此未产生真实路由器映射，ignored 探针保留供开启 UPnP 后复测。下一步实现 NAT-PMP。
- [x] 完成 UPnP IGD 收尾回归：946 个 lib、9 个 CLI 与 44 个默认集成测试串行全部通过，共 999 个默认测试；5 个 ignored 实战覆盖真实路由器 UPnP、公网 BEP 29 peer、WebTorrent/`utp-native`、公网 DHT bootstrap 与公网 BEP 52 magnet。严格 `cargo clippy --all-targets -- -D warnings`、格式和 diff 检查通过。
- [x] 实现 RFC 6886 NAT-PMP codec：公网地址请求固定 2 字节，TCP/UDP 映射请求固定 12 字节，响应分别为 12/16 字节；严格校验 version、response opcode、network byte order、internal port、result code，以及删除成功必须返回 external port/lifetime 均为零。正常和错误 wire fixture 均有测试。
- [x] 实现 NAT-PMP UDP client 与默认网关发现：macOS 解析 `route -n get default`，Linux 解析 `/proc/net/route`；连接网关 UDP 5351 后按 request opcode/internal port 过滤无 transaction ID 的响应。协议 client 支持 RFC 的 250ms 起始、最多 9 次指数退避；CLI 初始探针限制为 4 次，避免不支持的网关阻塞过久。
- [x] 实现 NAT-PMP TCP/UDP 双映射生命周期：查询公网 IPv4，先申请 TCP，再用实际 TCP external port 请求 UDP；两者端口不同或 UDP 失败时删除已创建映射。采用 RFC 推荐 7200 秒租期，按网关实际授予租期的一半自动续租；下载完成、错误和 Ctrl-C 均删除两条映射，一条删除失败不阻止另一条。
- [x] CLI 增加显式 `--nat-pmp`，可与 `--upnp` 同时启用形成 NAT-PMP→UPnP 回退链；两者均失败时只警告并继续下载。真实 loopback UDP 实战覆盖首包丢失重试、公网地址、添加、续租、删除和 result code；本机默认网关 `192.0.2.1:5351` 返回 `Connection refused`，未创建真实映射，ignored 探针保留供网关启用后复测。下一步实现 PCP。
- [x] 完成 NAT-PMP 收尾回归：954 个 lib、10 个 CLI 与 44 个默认集成测试串行全部通过，共 1008 个默认测试；6 个 ignored 实战包含真实 UPnP/NAT-PMP 路由器探针。严格 `cargo clippy --all-targets -- -D warnings`、格式和 diff 检查通过。
- [x] 实现 RFC 6887 PCP MAP codec：version 2、MAP opcode 1、24 字节公共头与 36 字节 MAP payload，共 60 字节；IPv4 使用 IPv4-mapped IPv6 地址，初始建议公网地址和删除 endpoint 使用全零。严格校验响应长度、R/opcode、nonce、protocol、internal port 与 result code，并按 RFC 忽略 reserved 字段；正常、错误与畸形 wire fixture 均有测试。
- [x] 实现 PCP UDP client 与 TCP/UDP 双映射生命周期：向默认网关 UDP 5351 发送请求，采用 RFC 建议的 3 秒初始退避、±10% 抖动和 1024 秒上限，CLI 探针缩短为 500ms 起始、3 次尝试；每条映射生成不可预测的 96-bit nonce，重传、续租与删除始终复用，续租落在实际租期的 1/2..=5/8。UDP 失败或 TCP/UDP endpoint 不一致时回滚，删除一条失败不阻止另一条。
- [x] CLI 增加显式 `--pcp`，可与 `--nat-pmp`、`--upnp` 组成 PCP→NAT-PMP→UPnP 回退链；均失败时只警告并继续下载。由于当前 tracker/DHT 仍宣告本地 listener port，PCP 若分配不同 external port 会立即删除并回退，避免发布不可达端口。loopback UDP 实战覆盖首包丢失、添加、续租、删除和错误 result；本机默认网关 `192.0.2.1:5351` 返回 `Connection refused`，未创建真实映射，ignored 探针保留供网关启用后复测。
- [x] 完成 PCP 收尾回归：959 个 lib、11 个 CLI 与 44 个默认集成测试串行全部通过，共 1014 个默认测试；7 个 ignored 实战包含真实 UPnP/NAT-PMP/PCP 路由器探针。严格 `cargo clippy --all-targets -- -D warnings`、格式和 diff 检查通过。NAT 穿透阶段完成，下一步实现 peer 协议加密。

### Peer 协议加密（MSE/PE）

- [x] 实现 MSE 密钥交换与派生原语：固定 768-bit DH group、160-bit 随机私钥、96 字节大端补零公钥/共享密钥，拒绝私钥零值和远端 `0`、`1`、`p-1` 等退化公钥；实现 `SHA1("req1" || S)`、`SHA1("req2" || SKEY) XOR SHA1("req3" || S)` 及方向性 `keyA`/`keyB` 派生。独立固定向量验证双方共享密钥和四个 SHA-1 结果。下一步实现 RC4 状态并丢弃前 1024 字节密钥流。
- [x] 实现 MSE RC4 字节流状态：KSA/PRGA 支持跨任意分段 buffer 连续原地变换，拒绝空 key 和超过 256 字节的 key；MSE 初始化固定丢弃前 1024 字节密钥流，并按 initiator `out=keyA/in=keyB`、responder 反向配对。RFC 6229 offset 0/1024、分段一致性、双向往返和 drop-1024 对照测试通过。下一步实现 `crypto_provide`/`crypto_select`、VC、Pad 与 IA 的握手 payload codec。
- [x] 实现 MSE 加密协商 payload codec：initiator 严格编码/解析 `VC || crypto_provide || len(PadC) || PadC || len(IA) || IA`，responder 处理 `VC || crypto_select || len(PadD) || PadD`；支持 plaintext/RC4 offer bitmask，但 select 必须恰好选择一种已知模式。长度使用大端 u16，PadC/PadD 上限 512 字节，项目内 IA 上限为标准 peer handshake 的 68 字节；错误 VC、未知 bit、组合 select、截断和声明长度不符均有测试。下一步实现带上限的 PadA/PadB、req1/VC 流同步扫描器。
- [x] 完成 MSE initiator/responder 异步握手：双方发送 96 字节 DH 公钥与 0..=512 字节随机 PadA/PadB，responder 在有界窗口扫描 `req1` 并以 obfuscated SKEY 从已注册 raw info hash 中匹配 torrent，initiator 扫描加密 VC 跳过 PadB；PadC/PadD、RC4-only 协商、空 IA 与所有同步上限均在真实双工分片流测试中验证。未知 torrent、退化公钥、过长 padding、错误 VC 和非空 IA 均拒绝。
- [x] 实现 `MseEncryptedStream<S>`：在 `AsyncRead/AsyncWrite` 边界持续解密/加密 peer wire 字节；partial write 只推进实际写入长度的 RC4 状态，Pending/错误不消耗密钥流。`PeerTransport` 增加 boxed `MseTcp` 变体并复用既有 handshake、`PeerSession`、piece lifecycle；出站 `connect_for_torrent` 优先尝试 TCP MSE，失败后重新建连并按既有 uTP/TCP 策略回退明文，避免在已污染字节流上降级。
- [x] 将 MSE 接入共享入站 listener 和 CLI：`--mse` 同时启用 v1/v2 出站加密尝试，入站 listener 无需开关即可接受明文或 MSE，并按 MSE SKEY 匹配的 raw 20-byte wire info hash 路由 torrent。明文探测会 `peek` 并校验完整 68 字节 handshake，不会因 DH 公钥首字节偶然为 19 而误判；MSE 内层 handshake 的 info hash 必须再次与 SKEY 一致。uTP 保持原路径，MSE 仅包装 TCP 字节流。
- [x] 完成真实 TCP 与外部实现互操作：本地 socket 上完成 MSE 双向加密、标准 BitTorrent handshake 和共享 `PeerSession` 的 `Unchoke` 消息；WebTorrent `bittorrent-protocol` 4.1.21 作为独立 initiator 连跑 3 次通过。为兼容其非标准 `crypto_provide = 00 00 01 02`，仅对白名单值归一化为 plaintext+RC4，其他未知位继续拒绝；Node 探针局部补齐旧包依赖的 Buffer 语义，不修改第三方源码。生产协商始终选择 RC4，不提供 MSE 握手后的 plaintext 模式；`--mse` 是“优先加密、失败回退”，不是“强制加密”。下一步完成全量回归与阶段收尾。
- [x] 完成 peer 协议加密收尾回归：977 个 lib、12 个 CLI 与 45 个默认集成测试串行全部通过，共 1034 个默认测试；8 个 ignored 外部实战包含 WebTorrent MSE/uTP、公网 tracker/DHT/BEP 52 与真实 NAT 网关探针。WebTorrent MSE ignored 实战另行连续 3 次通过；严格 `cargo clippy --all-targets -- -D warnings`、格式和 diff 检查通过。第二阶段的公网 DHT bootstrap、BEP 52 v2/hybrid、NAT 穿透与 MSE/PE 均已完成，下一阶段进入集中模块重构与性能优化。

### 公网 DHT bootstrap

- [x] 在现有 DHT actor 上增加未知 node ID 的 IPv4 bootstrap endpoint 入口：向 endpoint 发送以本机 node ID 为 target 的 `find_node`，仅接受来源地址和 transaction ID 匹配的合法响应；响应者记录为 Good，响应携带的 `nodes` 只作为后续待验证候选。KRPC error 不创建 seed，正常和错误路径均由本地 UDP 测试覆盖。
- [x] 抽象可注入的 bootstrap 域名解析器，将 `host:port` 解析为去重后的 IPv4 endpoint；数值 IPv4 绕过 DNS，空 host、零端口、DNS 错误和 IPv6-only 结果明确拒绝并逐项记录，不丢弃其他成功地址。
- [x] 将解析后的 endpoint 依次交给 bootstrap 入口，按 node ID 和地址合并成功候选并继续 K=8 的 bounded iterative `find_node`；单个 endpoint 的 DNS、KRPC error 或超时不阻断后续 endpoint。后续 `discover/get_peers` 在没有显式或持久化静态 seed 时从路由表读取 Good 节点，使纯 bootstrap 结果进入 magnet 发现链路，同时保持既有静态 seed 的请求顺序。
- [x] CLI 默认启用 `dht.transmissionbt.com:6881`、`router.bittorrent.com:6881`、`dht.libtorrent.org:25401`，重复 `--dht-bootstrap <host:port>` 可整体覆盖默认列表，`--no-dht-bootstrap` 可显式禁用；离线 CLI 测试全部使用禁用开关，不依赖公网。默认公网测试标记为 ignored，2026-08-23 实战成功解析并通过合法 `find_node` 响应建立 Good 路由节点。

### BEP 52：BitTorrent v2

- [x] 区分缺省 v1 与 `meta version=2`，未知未来版本优先返回明确错误；新增统一 metainfo 解析入口，v2 同时保留完整 32 字节 SHA-256 info hash 和 tracker/DHT/handshake 使用的前 20 字节。
- [x] 解析并验证 v2 `file tree`、安全 UTF-8 路径、每文件 `pieces root` 与顶层二进制 `piece layers`；piece length 限制为至少 16KiB 的 2 的幂，空文件及多 piece 文件边界均有错误测试。
- [x] 实现固定 16KiB leaf block 的 SHA-256 Merkle 计算、零哈希平衡、piece-layer 反推根与逐 piece 校验；piece 索引按文件边界对齐，不复用 v1 的跨文件拼接布局。
- [x] 增加纯 v2 本地落盘与恢复原语：校验成功后才写入对应文件偏移，路径再次做 traversal 防护；恢复扫描将缺失、截断或哈希不符的 piece 保持为未完成。
- [x] 扩展 peer wire codec 支持 message id 21/22/23 的 `hash request`、`hashes`、`hash reject`，验证固定字段、32 字节哈希边界、请求长度和索引对齐；标准握手可检查/设置 BEP 52 reserved 能力位。
- [x] 将 block 下载组装器的哈希模型从固定 SHA-1 扩展为 v1 SHA-1、v2 单 piece 文件根和 v2 piece-layer 三种显式模式，现有 request/piece 分块流程可复用 SHA-256 校验。
- [x] 新增 `TorrentIdentity` 值对象，显式区分 v1、纯 v2 与 hybrid 的完整持久身份和 20 字节 wire 路由身份；纯 v2 tracker request 已复用截断 hash，任务 ID 保持完整 64 hex。
- [x] 新增独立 `V2FileItem/V2FileManager` 状态聚合与本地 prepare API：错误 piece 不更新进度，校验落盘后才更新 finished/verified/left；启动时从磁盘逐 piece 重验恢复，不直接信任旧状态。
- [x] 打通首条纯 v2 peer 数据实战链：`PieceClaims → Request → PieceAssembler → SHA-256/Merkle → V2FileManager → 磁盘`，并完成 BEP 52 reserved 位、bitfield/unchoke/request/piece/have 的真实 loopback TCP 下载；connector 可直接复用 TCP 或既有 uTP 优先/TCP 回退 transport。
- [x] 实现纯 v2 tracker runner：started announce 使用截断 wire hash并保留 source-bound tracker 配置，验证 tracker peer ID后顺序尝试候选，通过现有 connector 下载完成再发送 completed；mock HTTP tracker + 真实 loopback TCP peer 端到端通过。
- [x] CLI 自动解析本地 torrent 的 meta version：v2 进入独立 runner，v1 与 magnet 保持原路径；v2 绑定真实 TCP/UDP 同端口，使用 uTP 优先/TCP 回退，并可由 Ctrl-C 取消在途 I/O。
- [x] 接入纯 v2 DHT 发现与 announce：完整 32 字节 SHA-256 身份只用于持久化，BEP 5 `get_peers`/`announce_peer` 使用前 20 字节 wire hash；本地 UDP actor 验证 compact peer、token 与 announce 端口，CLI 复用公网 bootstrap 配置。
- [x] 接入纯 v2 inbound 与候选 refill：共享 TCP/uTP listener 按 wire hash 路由预读握手，inbound 回写 v2 能力位后复用同一 claim/校验/落盘状态机；tracker/DHT 候选耗尽后按周期补充并按地址去重，保持单 owner 顺序写盘。
- [x] 接入纯 v2 原子恢复状态：每个完整 info hash 在统一 `.rbittorrent` 目录保存紧凑 sidecar，piece 校验、落盘、内存更新后才以临时文件 rename 提交；恢复时验证完整身份和 piece 数量，并重新扫描磁盘 SHA-256，使磁盘内容优先于 JSON 位图。
- [x] 完成纯 v2 torrent-file 生产接入收尾：34 个 v2 定向测试、917 个 lib 测试、8 个 CLI 测试及 44 个默认集成测试全部通过，共 969 个默认测试；严格 `cargo clippy --all-targets -- -D warnings`、格式与 diff 检查通过。下一步独立实现 `urn:btmh` magnet，再进入 hybrid torrent。
- [x] 支持 `urn:btmh` SHA-256 multihash：严格验证 `1220` multihash code/length，类型层分离完整 32 字节身份与 20 字节 wire hash，并在解析层保留 hybrid 双 topic 身份而不提前启用 hybrid 下载。
- [x] 接入纯 v2 magnet metadata 与在线 hash tree：tracker/DHT/`x.pe` 提供 metadata peer，BEP 9 raw `info` 以完整 SHA-256 校验；多-piece 文件按最多 512 个 hash 的对齐块发送 BEP 52 `hash request`，每块用 uncle proof 验证到 `pieces root`，全部文件通过后才完成 `MetainfoV2Skeleton` 并进入既有 v2 runner。mock tracker + 真实 TCP metadata/hash peer 端到端通过。
- [x] 为 v2 magnet 增加已验证 metadata/piece-layers 原子缓存：文件名使用完整 32 字节身份，加载时重新校验 raw `info` 的 SHA-256、重复 layer 与 metainfo 结构；真实 TCP peer 首次退出后，第二次 prepare 已验证无需重新连接 metadata peer 即可恢复 hash tree。
- [x] 完成 `urn:btmh` 默认回归收尾：926 个 lib、8 个 CLI 与 44 个默认集成测试串行全部通过，共 978 个；并行全量曾有两个既有 magnet 恢复用例超时，整个 target 单独复跑及串行全量均通过。严格 Clippy、格式与 diff 检查通过。
- [x] 解析并校验 hybrid metainfo 双视图：同一份 raw `info` 分别保留 SHA-1 v1 topic 与完整 SHA-256 v2 topic，`TorrentIdentity::Hybrid` 使用 v1 wire hash 和双哈希持久 ID；v1 `files` 去除 padding 后必须与 v2 `file tree` 的路径、长度和顺序一致，每个真实文件必须由 BEP 47 padding 对齐到 piece 边界。
- [x] 增加 hybrid piece 双哈希模型：先对包含 BEP 47 padding 的完整 wire piece 做 v1 SHA-1，再只取真实文件数据前缀做 v2 file-root 或 piece-layer SHA-256；测试分别证明 padding 被篡改时 v1 拒绝、文件数据在重新匹配 v1 后仍会被 v2 拒绝，任一失败都不会返回可写入 piece。
- [x] 将 hybrid 双哈希 plan 接入共享 peer session 核心：`SharedDownloadState` 以已校验 piece 数量的可选 v2 metainfo 显式区分纯 v1/hybrid，claim 调度在 hybrid 下构造双哈希 plan；mock peer 的真实 `Unchoke → Request → Piece → Have → 写盘` 路径已验证，纯 v1 调用保持原入口。
- [x] 完成本地 hybrid `.torrent` 生产下载：CLI 将 hybrid 路由到 v1 swarm lifecycle，tracker/DHT/inbound 使用 v1 SHA-1 topic，outbound/inbound 握手声明 BEP 52 reserved 位，共享状态保留 v2 校验视图，任务 sidecar ID 使用 `v1-v2` 双哈希。真实 TCP peer 端到端验证 `v1 handshake + v2 capability → Request/Piece → SHA-1/SHA-256 → 写盘/left=0`。
- [x] 接入 hybrid magnet 双 topic bootstrap：tracker/DHT/BEP 9 metadata 使用 v1 topic，raw `info` 同时校验 SHA-1 与 btmh SHA-256；多-piece 文件再以 v1 swarm handshake + v2 reserved 位请求并验证在线 hash tree。单-piece hybrid magnet 已通过“真实 TCP metadata 连接 + 第二条真实 TCP data 连接”端到端下载，多-piece helper 也验证了 `hash request/hashes`。
- [x] 增加环境变量驱动的 ignored 公网 BEP 52 实战入口：显式要求 v2/hybrid magnet、目标相对路径和预期 SHA-256，最多等待 10 分钟并只在最终文件摘要一致时通过；仓库不写死不稳定或版权不明确的公共资源。
- [x] 使用 libtorrent 2.1.1 独立生成并做种 98,377 字节 hybrid fixture，rbittorrent 从双 topic magnet 经真实 TCP 完成 BEP 9 metadata、v1→v2 handshake upgrade、7-piece hash layer、双哈希校验和落盘，约 6 秒完成且 SHA-256 为 `aeb742409b0cd311b587744d4a3e44431840cb98fa749eb363233ca9088d28ac`。实战修复了升级 hash 校验、hash-layer session 接收早期 bitfield，以及 `proof_layers` 应为 Merkle 总层数减请求块层数三项互操作问题；可用 `tools/bep52-libtorrent-seed.py` 重复验证。
- [x] 完成 BEP 52 分支最终严格回归：933 个 lib、8 个 CLI 与 44 个默认集成测试串行全部通过，共 985 个默认测试；4 个 ignored 实战分别覆盖 BEP 29 公网 peer、WebTorrent/`utp-native`、公网 DHT bootstrap 和环境变量驱动的 BEP 52 公网 magnet。严格 Clippy、格式与 diff 检查通过，纯 v2 与 hybrid 接入到此闭环。

## 第四阶段计划：下载调度策略

本阶段以已验证的性能优化提交 `bdf2e0a` 为基线，在独立分支 `codex/rarest-first` 推进。现有多 peer 并发和排他 claim 已具备，不重复实现。下面状态独立于第三阶段的历史记录。

- [x] 实现稀有优先领取核心 `PieceClaims::claim_rarest_selected`：从当前 peer 拥有、用户选中、未完成且未领取的 piece 中，选择已知 peer 副本数最少者；同值暂按索引排序。统计必须包含当前 peer；长度错误、peer 声明拥有却统计为零均在写入 claim 前拒绝。沿用 `release`/`complete` 状态迁移。先新增 4 个测试确认缺少实现，再完成规则；piece availability 全部 15 个定向测试通过。尚未接入生产 session，不改变当前下载顺序或 wire 字节。
- [x] 汇总各连接的 bitfield/have：每个 session 使用单调 ID 保存完整 availability 快照，启动时先登记握手阶段预读的 bitfield，后续 bitfield/have 以新快照替换旧快照，重复 have 不重复计数。正常断线、错误、shutdown 及 private tracker generation 切换均撤销该 session 最后快照；重复移除幂等、长度错误事务性拒绝。
- [x] 将共享副本快照与 rarest-first claim 接入 v1/hybrid 的统一多 peer 生产 session。本地双 peer 测试中 A 拥有 0/2、B 拥有 0/1/2，B 解 choke 后首个 Request 稳定选择唯一稀有的 piece 1；重复 have 不改变结果，两连接退出后计数归零。纯 v2 当前为单 peer 串行 runner，不存在同时在线的稀有度比较集；其多 peer 化是后续独立功能，届时可直接复用本统计与 claim 规则。
- [x] 完成 rarest-first 收尾：18 个 availability/claim 测试、135 个 peer session 定向测试通过；989 个 lib、18 个 CLI 与 45 个默认集成测试串行全部通过，共 1052 个，8 个外部/公网实战 ignored。严格 `cargo clippy --all-targets -- -D warnings`、格式与 diff 检查通过。rarest-first 功能至此闭环，下一项独立功能为 endgame。
- [x] 独立实现 endgame 重复请求、首个有效 piece 胜出和 cancel 清理。
  - [x] 扩展 `PieceClaims` endgame 核心：只有所有选中未完成 piece 都已在途时，才能为当前 peer 拥有的 piece 建立一个额外 claim；仍使用 rarest-first 及索引 tie-break，每个 piece 最多两个并行 claim。release 每次只减一个，complete 清空所有重复 claim。测试先证明缺少 API，再覆盖过早进入、稀有度、重复上限、release/complete 和错误事务性。尚未接入 session/wire。
  - [x] 将 endgame 接入 v1/hybrid 共享多 peer session：普通 claim 耗尽后才申请额外 claim 并发送重复 Request；每块最多两个并行下载。首个通过哈希校验且成功落盘的 session 清空全部 claim，并广播完成事件；其他 session 仅对尚未收到的 block 发送对应 wire Cancel，忽略迟到 Piece，并立即继续调度。broadcast lag 时以共享完成 bitmap 兜底。纯 v2 runner 仍是单 peer 串行，当前没有可触发 endgame 的并发场景。
  - [x] 完成 endgame 实战与收尾：本地双 peer 真实 session 同时请求唯一 piece，首个有效响应成功落盘并发送 Have，败者收到精确 Cancel；败者随后发送迟到 Piece 不会重复落盘或记账。22 个 availability/claim、9 个 piece download、136 个 peer session 定向测试通过；995 个 lib、18 个 CLI 与 45 个默认集成测试串行全部通过，共 1058 个，8 个外部/公网实战 ignored。严格 `cargo clippy --all-targets -- -D warnings`、格式与 diff 检查通过。

## 第五阶段计划：纯 v2 多 peer 调度

本阶段从已完成的 endgame 基线 `1d38d06` 新建 `codex/v2-multi-peer`。目标是移除纯 v2 runner 的单 peer 串行限制，并复用现有 availability、rarest-first、claim 与 endgame 状态机。

- [x] 扩展纯 v2 piece 领取入口，使其接受可选的共享副本计数：有计数时按 rarest-first 选择；普通 claim 耗尽时进入 endgame。原 `start_next_v2_claimed_piece` 继续传入 `None`，保持单 peer 顺序与公开 API 行为。两块 v2 fixture 验证副本数 `[2, 1]` 时首先请求 piece 1；原 v2 claim/校验/落盘测试保持通过。
- [x] 建立 `SharedV2DownloadState`，统一持有 `V2FileManager`、从 finished bitmap 初始化的 `PieceClaims`、按单调 session ID 更新/移除的 availability 快照，以及 piece 完成 broadcast。定向测试验证已完成 piece 不会重新领取、可领取 piece 与副本计数一致、ID 单调且完成事件可订阅。该步骤只建立并发状态边界，尚未改变 runner 行为。
- [x] 为单个纯 v2 session 建立共享状态运行循环：启动时登记握手阶段得到的 bitfield，后续 bitfield/have 替换对应 session 快照；Request 使用共享 claims 和副本计数，完成 piece 走 v2 哈希、落盘、claim complete、完成事件和 Have 顺序。正常 shutdown、读取/写入错误都会释放当前 claim 并移除 availability。双 session duplex 测试验证两端同时拥有两块时各自请求不同 piece，退出后 claims/计数归零；断开 peer 导致初始 Interested 写失败时也不会遗留计数。该循环尚未替换生产 runner。
- [x] 新增纯 v2 ready-session scheduler：使用 `JoinSet` 在显式上限内运行共享 v2 session，为每个 task 分配 availability ID，发布活动 session 数，并统一汇总远端地址、peer ID、统计或错误。测试覆盖上限为 1 时第二个 ready session 不会提前启动、shutdown 会等待活动 task 清理，以及零并发配置被拒绝。任务内部错误在清理 await 前收敛为 `String`，保证 future 满足 Tokio `Send` 约束。
- [x] 将生产 `run_prepared_v2_torrent` 从逐 peer 独占 `&mut V2FileManager` 的串行循环改为 ready-session 生产者与共享 scheduler：outbound TCP/uTP 握手和 routed inbound 握手均转换为同一种 `PeerSession<PeerTransport>`，持续接收 tracker/DHT refill 与 inbound peer；文件完成或候选耗尽时关闭 scheduler，并从唯一共享状态取回 `V2FileManager`。tracker started/refill/completed、DHT、MSE connector、v2 capability、resume 和返回结果语义保持。
- [x] 接入纯 v2 rarest-first/endgame 完成竞争：session 订阅共享完成事件，首个通过 SHA-256/Merkle 校验并落盘的 piece 清空全部 claim；重复下载者只为未收到的 block 发送 Cancel，broadcast lag 以 finished bitmap 兜底，迟到 Piece 不重复落盘或计数，取消后可立即继续领取。
- [x] 完成纯 v2 多 peer 实战与收尾：双 session duplex 覆盖普通 claim 排他、availability/claim 清理、初始写失败和 endgame Cancel/迟到 Piece；双真实 TCP peer 生产 runner 使用 barrier 要求两条连接同时建立，并验证分别请求、校验、落盘两个不同 piece。58 个 v2 定向测试通过；1003 个 lib、18 个 CLI 与 45 个默认集成测试串行全部通过，共 1066 个，8 个外部/公网实战 ignored。严格 `cargo clippy --all-targets -- -D warnings`、格式与 diff 检查通过。第五阶段至此闭环。

## 第六阶段计划：上传槽位与 choking 策略

本阶段从纯 v2 多 peer 完成提交 `c02e423` 新建 `codex/upload-choking`。当前 session 在收到 Interested 后立即 Unchoke，没有 torrent 级上传槽上限；本阶段逐步实现 regular 与 optimistic unchoke，再接入共享 peer lifecycle。

- [x] 新增纯 `UploadSlotSelector` 状态机：只考虑 interested peers，regular slots 按最近窗口内对方上传给我们的字节数降序选择，同值按 session ID；regular 集合外额外选择一个 optimistic peer，并按 session ID 循环轮换。测试覆盖贡献排序、稳定 tie-break、过滤未感兴趣 peer、候选不足、optimistic 轮换和零槽位拒绝。该步骤不发送 wire 消息。
- [x] 建立共享上传槽 registry：每个 session 注册一个单调 ID 和 `watch<bool>` 目标，Interested/NotInterested 更新候选资格，收到的 Piece payload 累加为当前统计窗口的下载贡献；重复注册、未知 session 和字节计数溢出均明确拒绝。interest 变化和退出会立即重算可用槽位，unregister 幂等撤销 session 并关闭其 watch sender。
- [x] 以 10 秒 regular、30 秒 optimistic 周期驱动生产 choking：v1/hybrid 与纯 v2 的共享 scheduler 每 10 秒按最近窗口贡献重选 4 个 regular slots、清零窗口，每第三次 tick 将 regular 集合外的 optimistic slot 按 session ID 轮换。session 只观察自己的 watch target 并在状态变化时写 Choke/Unchoke，registry mutex 不跨 socket I/O；旧单 session 教学 API 保留即时回应行为。
- [x] 完成多 peer 实战、退出清理与阶段收尾：三条真实 duplex peer wire 在 1 个 regular + 1 个 optimistic 配置下验证第三条连接初始保持 choked，30 秒后旧 optimistic 收到 Choke、新连接收到 Unchoke；正常断线、错误、shutdown 和 private tracker 切换均由 task 收尾撤销 registry 状态。7 个上传槽定向测试和 wire rotation 测试通过；完整串行回归为 1011 个 lib、18 个 CLI 与 45 个默认集成测试，共 1074 个通过、8 个外部/公网实战 ignored。首轮中既有 magnet resume 用例超时，单独复跑及第二轮完整回归通过。严格 Clippy 与格式检查通过，第六阶段 choking 功能至此闭环。

## 第七阶段计划：做种态 choking

本阶段从上传 choking 完成提交 `0837ff8` 新建 `codex/seeding-choking`。下载态可以按 peer 最近贡献执行 tit-for-tat；本地完成下载后不再接收 Piece，若仍按贡献排序，regular slots 会退化为固定 session ID，因此做种态需要独立的公平轮换策略。

- [x] 为纯 `UploadSlotSelector` 增加显式 `Downloading/Seeding` 模式：Downloading 保持贡献降序；Seeding 忽略历史下载贡献，在 interested session ID 稳定圆环上每轮前进 regular slot 数量，并继续从 regular 集合之外选择 optimistic peer。测试覆盖两轮 regular 公平轮换、未 interested 过滤、optimistic 选择，以及下载态排序不回归。该步骤尚未接入 registry 与生产 session。
- [x] 让 registry 根据 torrent 是否完成切换选择模式：`left > 0` 为 Downloading，`left == 0` 为 Seeding；初始共享状态、piece 成功落盘后的完成瞬间及每次 scheduler tick 都同步该模式。模式实际变化时清空旧下载贡献、regular tick、optimistic 与做种游标，立即建立新模式的第一组槽；重复设置同一模式不扰动当前选择。Interest/退出只保留仍合格的 regular peers 并填补空位，不推进公平轮次。
- [x] 将做种态周期接入 v1/hybrid/v2 scheduler 并完成收尾：每个 10 秒 tick 推进 seeding regular 圆环，optimistic 仍按每第三个 tick 轮换；下载态原 30 秒 optimistic 行为保持。三 peer duplex wire 分别验证下载态贡献策略和完成 torrent 的做种公平轮换，旧 regular 收到 Choke、新 peer 收到 Unchoke，shutdown 后 registry 无残留 session。11 个上传槽测试、111 个无公网 session 定向测试通过；完整串行回归为 1016 个 lib、18 个 CLI 与 45 个默认集成测试，共 1079 个通过、8 个外部/公网实战 ignored。严格 Clippy、格式与 diff 检查通过，第七阶段做种态 choking 至此闭环。

## 第八阶段计划：peer snubbing

本阶段从做种态 choking 完成提交 `caf4ec7` 新建 `codex/peer-snubbing`。目标是识别已有 block 请求在途、但长时间没有交付有效数据的 peer，使其不再占用 regular upload slot，同时保留通过 optimistic unchoke 恢复的机会。

- [x] 新增纯 `PeerSnubTracker` 状态机：只有存在在途 Request 且连续 60 秒没有 Piece block 进展时才判定 snubbed，连接空闲本身不触发；发送 Request 增加在途数，收到 block 消耗一个请求并刷新剩余请求的计时，Cancel 只消耗请求，在途归零立即清除计时。测试覆盖 59/60 秒边界、进展重置、多请求、取消、零超时、计数溢出和 underflow，错误保持状态不变。尚未接入下载 plan、slot selector 或 wire。
- [x] 将 tracker 接入 `PeerSession` 的真实下载生命周期：首次发送的每个逻辑 Request 增加一个在途项；choke 后 unchoke 重发只重启等待窗口，不重复计数；assembler 仅在接受此前缺失的匹配 Piece block 时消耗一项并刷新剩余请求的 60 秒窗口，错误 piece、其他 piece 和重复 block 都不算进展；endgame 收到共享完成事件后，每个实际发送的 Cancel 对应撤销一个在途项。Tokio 单调时钟让生产定时检查与确定性边界测试使用同一时间类型。v1、hybrid 与纯 v2 共用这套 session/plan 路径。
- [x] 将 snubbed 状态接入下载态 upload registry：每个 v1/hybrid/v2 session 每秒发布当前状态，有有效 block 时立即恢复；peer 正在 choke 我方时不判 snub，并在 unchoke 重发后重新等待完整窗口。regular slots 会排除 snubbed peer，optimistic 候选仍包含它，既不让无响应连接持续占用 tit-for-tat 槽，又保留恢复机会；贡献统计也只接纳下载 assembler 真正接受的 block，避免错误或重复 Piece 获得信用。做种态没有在途下载请求，原公平轮换不变。
- [x] 完成 peer snubbing 收尾：5 个 tracker、14 个 upload-slot 和 146 个 peer-session 定向测试覆盖 59/60 秒边界、多请求进展、Cancel、unchoke 重发、错误/重复 wire Piece、regular 排除与 optimistic 恢复资格；相同 snub 状态不重选、相同 slot target 不唤醒 session，避免每秒检查造成无效广播。完整串行回归为 1025 个 lib、18 个 CLI 与 45 个默认集成测试，共 1088 个通过、8 个外部/公网实战 ignored。严格 `cargo clippy --all-targets -- -D warnings` 与格式检查通过，第八阶段 peer snubbing 至此闭环。

## 第九阶段计划：BEP 6 Fast Extension

本阶段从 peer snubbing 完成提交 `d1b1805` 新建 `bep06`。Fast Extension 只有在连接双方均设置握手最后一个 reserved byte 的 `0x04` 位时启用；它用明确请求响应、allowed-fast 和紧凑 availability 消息改善 choke 竞态与新 peer 冷启动。

- [x] 增加握手 fast-extension 能力位检查/设置，并为 message ID 13–17 建立 wire codec：`Suggest Piece`/`Allowed Fast` 携带一个大端 piece index，`Have All`/`Have None` 无 payload，`Reject Request` 携带与 Request 相同的 index/begin/length。测试覆盖 reserved bit 不破坏 BEP 5/BEP 52 位、五类消息往返及所有固定长度错误。该步骤只建立字节边界，尚未在未协商连接中接受这些消息。
- [x] 接入双方能力协商，并实现 Have All/Have None 的首消息与 availability 语义：所有出入站握手均声明 fast 位，只有双方都声明时才启用扩展；fast peer 必须紧接握手发送 Bitfield、Have All 或 Have None 三者之一，未协商的 fast 消息、重复/迟到声明及越界索引都会终止 session。三种声明统一更新共享副本统计，并支持 metadata 阶段延迟配置 piece 数量。
- [x] 实现 Reject Request 的一请求一响应、choke/cancel 竞态与下载 plan 清理：session 以 `(piece, begin, length)` 记录每个 fast Request，Piece/Reject 精确消费账本，未请求响应终止连接，Cancel 后的合法迟到响应仍可被识别。Reject 会释放当前 claim 并让该 peer 的对应 piece 暂时不可选；发送 Choke 时先写 Choke，再拒绝普通排队请求，但保留 Allowed Fast 请求；choked 状态收到普通 Request 会立即 Reject，上传读取失败也以 Reject 收尾。
- [x] 实现 Allowed Fast 与 Suggest Piece 并完成生产接线：按 BEP 6 的 IPv4 `/24 + raw info hash` SHA-1 链生成默认 10 个稳定、无重复索引，官方 1313-piece 向量精确匹配；IPv6 因规范未定义而不生成。v1/hybrid/v2 的 outbound lifecycle 与 routed inbound session 均按真实远端 IP 发送集合；choked 下载/上传只开放对端/本地许可集合，Suggest Piece 优先于普通及 rarest-first 选择但仍服从 selected、finished、availability 和 claim 约束。真实 TCP loopback 验证 fast 握手、Have None 和完整 Allowed Fast 集合。分支收尾完整回归为 1040 个 lib、18 个 CLI 与 43 个默认集成测试，共 1101 个通过、8 个外部/公网实战 ignored；严格 `cargo clippy --all-targets -- -D warnings`、格式与 diff 检查通过。BEP 6 至此闭环。

## 第十阶段计划：BEP 16 Superseeding

本阶段从 BEP 6 完成提交 `010489a` 新建 `bep16`。Super-seed 仅适合初始做种者：对新 peer 伪装为无库存，每次只暴露一个 piece，并在确认该 piece 已由接收者传播给另一 peer 后才继续暴露，从而减少首发种子的重复上传。

- [x] 新增纯 `SuperSeedScheduler`：保存 peer availability 快照、每个 peer 当前被暴露的 piece 及每片累计暴露次数。选择时优先从未暴露且目标 peer 缺少的 piece，全部暴露后按当前副本数、暴露次数、索引稳定选择；接收者自身 Have 不足以推进，必须观察到另一在线 peer 也拥有该片。快照长度和索引错误不改变状态，peer 退出会幂等撤销其快照与 assignment。5 个定向测试通过；该步骤尚未发送 Have/Suggest Piece，也未接入生产做种 lifecycle。
- [x] 将 super-seed assignment 接入共享 peer session：握手使用全 false availability，Fast peer 收到 `Have None`，普通 peer 不收到虚假的完整 Bitfield；注册后每个 session 只用 `Have` 暴露当前 assignment，协商 BEP 6 时再发送 `Suggest Piece`。Bitfield/Have/Have All/Have None 更新 torrent 级快照并通过 `watch` 唤醒目标 session；仅接收者 Have 不推进，观察到另一在线 peer 也拥有该片后才分配下一片。未暴露 piece 的 Request 不进入上传队列，Fast peer 会收到 Reject Request；assignment 切换也会清理旧请求，连接退出会撤销快照、assignment 和通知 sender。双 session wire 测试覆盖完整传播门槛，v1/hybrid 与纯 v2 共用同一规则。
- [x] 增加显式 `--super-seed` 并完成生产接入：仅允许 `left == 0` 的完整 torrent 启用，否则在启动 peer lifecycle 前明确失败；v1 与 hybrid 在共享状态启用，纯 v2 runner 保留原 API 并由独立 super-seed 入口启用，完成态 session 不再按下载完成条件提前退出。真实 TCP loopback 已验证 Fast handshake 后依次发送 `Have None → Have(0) → Suggest Piece(0)`，纯 v2 共享 session 也验证只暴露单片。分支收尾完整串行回归为 1052 个 lib、19 个 CLI 与 45 个默认集成测试，共 1116 个通过、8 个外部/公网实战 ignored；严格 `cargo clippy --all-targets -- -D warnings`、格式与 diff 检查通过。BEP 16 至此闭环。

## 第十一阶段计划：BEP 17 HTTP Seeding

本阶段从 BEP 16 完成提交 `99a2276` 新建 `bep17`。HTTP seed 是受 torrent 元数据约束的辅助 piece 来源，不替代 tracker 或 peer wire；下载结果仍必须经过既有 piece 哈希校验后才能落盘。

- [x] 建立无网络依赖的 BEP 17 请求/响应边界：在 HTTP(S) seed URL 的既有 query 后追加 raw 20-byte `info_hash` 百分号编码与十进制 `piece`；拒绝非 HTTP(S)、缺少 host 和 fragment URL。响应只接受长度与目标完整 piece 精确一致的 200 body，或 body 为正 ASCII 整数秒数的 503 Retry-After；其他状态、错误长度、零值和非整数延迟均拒绝。4 个定向测试通过；本步尚未实现可选 `ranges`、解析顶层 `httpseeds` 或执行 HTTP I/O。
- [x] 解析 v1/hybrid `.torrent` 顶层 `httpseeds`：字段必须是 byte-string URL 列表，每项必须是无 fragment、带 host 的 HTTP(S) 地址；缺省字段保持空列表。解析直接读取完整 metainfo 的顶层字典，不把 `httpseeds` 混入 raw `info` 或 info hash；magnet 只有 BEP 9 raw info，无法携带该顶层字段，因此保持无 HTTP seed。
- [x] 实现异步 HTTP client 与完整 piece 校验：响应按 Content-Length 和流式累计长度双重限制，避免超过目标 piece（503 body 单独限 32 bytes）；200 数据按 16 KiB block 输入既有 `PieceDownloadPlan`，v1 校验 SHA-1，hybrid 同时校验 SHA-1/SHA-256。损坏数据和连接错误转向下一 seed，503 严格采用 body 指定的正整数秒数并最多重试三次；只有验证成功才交给 `FileManager` 写盘和更新 downloaded/left/bitmap。
- [x] 接入本地 torrent 生产 prepare：HTTP seed 在 peer session 启动前预填所有 selected、unfinished 的完整 pieces，因此与 peer claims 不会并发重复；未取得的 piece 原样留给后续 tracker/DHT/PEX peer 调度。真实 loopback HTTP server 端到端验证顶层元数据、raw info-hash query、piece 下载、哈希、落盘与 `left=0`。分支收尾完整串行回归为 1058 个 lib、19 个 CLI 与 46 个默认集成测试，共 1123 个通过、8 个外部/公网实战 ignored；严格 Clippy、格式与 diff 检查通过。BEP 17 至此闭环；本实现始终请求完整 piece，不使用可选 `ranges`。

## 第十二阶段计划：BEP 19 WebSeed

本阶段从 BEP 17 完成提交 `66ae3d7` 新建 `bep19`。BEP 19 使用普通 HTTP/FTP 文件服务器和 byte ranges 提供 torrent 数据，与 BEP 17 的脚本式 `info_hash + piece` 请求不同；当前客户端先实现 HTTP(S)，按规范忽略尚不支持的 FTP。

- [x] 建立顶层 `url-list` 与文件 URL 边界：兼容单 byte string 和 URL 列表，只保留无 fragment、带 host 的 HTTP(S) URL；单文件完整 URL 原样使用，目录 URL 追加 torrent name，多文件追加 torrent name 与逐段编码的文件路径。4 个无网络定向测试覆盖正常和错误输入；本步尚未发起 Range 请求或组装跨文件 piece。
- [x] 实现严格 HTTP Range 数据边界：请求发送闭区间 `Range: bytes=start-end`，只接受 206，并要求 `Content-Range` 起止精确匹配；声明长度、流式累计长度与目标区间必须一致，错误状态、缺失/越界 header、过长或截断 body 均不进入 piece 校验。真实 loopback server 验证 wire 请求和响应。
- [x] 完成单文件、多文件与生产接入：piece 通过既有映射拆为文件区间，BEP 47 padding 原位补零且不计网络流量，真实文件逐段请求并按序组装；v1 校验 SHA-1，hybrid 同时校验 SHA-1/SHA-256，哈希失败按规范弃用该 URL，成功后才写盘和更新状态。HTTP/连接失败保留镜像并让其他 seed 或常规 peer 接手。真实多文件实战验证一个 piece 跨两文件的两条 Range 与落盘，生产 prepare 实战贯通 `url-list → Range → hash → left=0`。首次完整回归命中既有 magnet resume 超时，单测和第二轮全量均通过；最终 1064 个 lib、19 个 CLI 与 48 个默认集成测试，共 1131 个通过、8 个外部/公网实战 ignored，严格 Clippy、格式和 diff 检查通过。BEP 19 至此闭环；FTP 与长 gap 批量 Range 属于可选的后续能力，当前以正确性优先按 piece/file chunk 请求。

## 客户端功能：公共 Tracker 列表发现

该功能不对应 BEP，只在运行时为公开 torrent/magnet 补充低优先级 tracker 候选；不得改写原始元数据，且 BEP 27 private torrent 必须禁用。

- [x] 新增无网络依赖的公共 tracker 文本解析器：响应上限 256 KiB、单 URL 上限 2 KiB；逐行忽略空白、注释、非法 URL、含凭据 URL 和重复项，只接受带 host 的 HTTP(S) 及带显式端口的 UDP tracker，并保持首次出现顺序。非 UTF-8 与响应整体超限明确报错。条目数量不再截断，运行时工作集合独立有界。
- [x] 增加 `--public-tracker-list <HTTPS-URL>` 与可注入下载边界：列表源必须是无凭据、无 fragment 的 HTTPS URL，重定向不得降级到 HTTP；请求最长等待 15 秒，Content-Length 和流式响应均执行 256 KiB 上限。HTTP、解析或超时失败只记录 warning，不阻止原下载流程。
- [x] 完成 v1、hybrid、纯 v2 的 torrent/magnet 接入：公共条目去除与原 tiers 重复的 URL 后组成单个最低优先级 fallback tier，不改写 metainfo 或 magnet。torrent 在 metadata 已知后合并；magnet 也只在 metadata 到手并确认 `private=false` 后合并，因此公共 tracker 不参与未知 private 状态的 metadata bootstrap。private torrent 保持原 tiers，公共列表完全不参与 announce。
- [x] 完成功能收尾：6 个公共列表单测与 13 个 CLI 定向测试通过，严格全目标 Clippy、格式和 diff 检查通过；完整回归中的 1070 个 lib 与 20 个 CLI 测试通过。既有两个 magnet 二次启动用例在完整套件中各发生一次超时，均在失败后单独精确复跑通过，与本次仅追加 tracker tier 的路径无稳定关联。

## 客户端功能：可用 Tracker 注册表

外部公共列表保持静态、只读候选；内部注册表只收集公开 torrent 运行中实际 announce 成功的 tracker，并供后续任务复用。private torrent 不读取候选、不写入注册表。

- [x] 新增 `.rbittorrent/trackers.json` 状态模型：每项保存 URL 与 Unix 秒级最近成功时间，同 URL 保留最新时间并按时间降序加载；只接受无凭据、无 fragment 的 HTTP(S) 或带显式端口 UDP URL，最多保留最近 4096 项。缺失文件视为空，非法记录明确报错。
- [x] 实现并发安全的 read-merge-write 与临时文件原子 rename：每次成功记录先读取磁盘最新快照，再合并和写回，避免同进程多个 registry 实例互相覆盖。3 个无网络测试覆盖缺失加载、重复更新时间、无临时文件残留、非法输入不改文件及并发合并。
- [x] 将成功观察器接入 `TrackerManager::request_tiers_inner`：首次、周期、completed 和 stopped announce 只要返回成功响应就更新注册表；持久化失败仅记录 warning，不把网络成功改判为下载失败。公开 magnet 在 metadata 确认后补记 bootstrap 阶段成功的 tracker，再启用后续观察；private torrent 始终不挂观察器。
- [x] 启动时加载历史已验证 tracker，并与本次外部公共列表合并为最低优先级 fallback 候选；静态候选只有 announce 成功后才进入内部注册表。v1、hybrid 与纯 v2 共用同一规则。
- [x] 完成功能收尾：3 个注册表状态测试、1 个 tracker manager 成功观察测试及 13 个 CLI 定向测试通过；完整串行默认回归为 1074 个 lib、20 个 CLI 与 48 个集成测试，共 1142 个通过、8 个外部/公网实战 ignored。严格全目标 Clippy、格式和 diff 检查通过。

## 客户端功能：Tracker 健康管理

内部注册表从“曾经成功”扩展为带恢复语义的健康状态；外部公共列表仍是静态、未验证候选，失败不会让它进入持久化注册表。

- [x] 向 `SavedTracker` 增加向前兼容的 `consecutive_failures` 与 `retry_after`：旧 JSON 缺失字段时按健康状态加载。传输类失败采用 1、5、15、60 分钟封顶的指数退避，成功会刷新最近成功时间并清零失败状态；冷却中的历史 tracker 启动时不进入候选。
- [x] 增加长期淘汰：只有连续失败达到 5 次且距离最近一次成功至少 30 天才从磁盘注册表删除，避免一次短暂故障丢失已验证地址。淘汰后的外部静态地址未来仍能作为未验证候选重新进入。
- [x] tracker manager 同时维护本次运行的内存冷却表，覆盖尚未入库的外部静态候选和刚被淘汰的地址；候选冷却期间跳过网络请求，成功后立即解除。磁盘注册表继续提供跨进程健康状态。
- [x] 健康失败只统计连接、DNS、超时和协议/响应解析错误；明确的 tracker `failure reason` 证明端点可达，不因当前 torrent 被拒绝而降低全局健康。关闭阶段 `stopped` 失败不计入，避免退出网络环境变化污染下一次启动。
- [x] 完成健康管理收尾：6 个注册表状态测试与 3 个 manager 健康边界测试覆盖旧格式、退避、恢复、淘汰、未验证静态候选、明确拒绝和 stopped；完整串行默认回归为 1080 个 lib、20 个 CLI 与 48 个集成测试，共 1148 个通过、8 个外部/公网实战 ignored。严格全目标 Clippy、格式和 diff 检查通过。

## 第十三阶段计划：BEP 28 Tracker Exchange

BEP 28 通过 BEP 10 的 `lt_tex` 扩展在同一 swarm 的 peer 间交换已验证 tracker。握手中的 `tr` 是规范化 tracker 列表按字节排序并直接拼接后的 20-byte binary SHA-1；消息只发送 `added` 增量。远端消息属于不可信输入，收到的 URL 在成功 announce 前不得向其他 peer 传播。

- [x] 实现 URL 规范化、tracker 列表摘要与 TEX wire codec：协议和主机名转小写，RFC 2396 unreserved 百分号编码解码，其余编码统一小写十六进制；排序、去重后直接输入 SHA-1。单 URL 限 2 KiB、单消息限 256 项，拒绝空列表、重复、错误扩展 ID、非 UTF-8、含凭据/fragment 及不支持的 scheme。
- [x] 实现 torrent 级 verified/candidate 状态：元数据与 magnet 自带 tracker 作为初始 verified；外部公共列表和历史注册表仅作为本地 fallback，必须在当前 torrent announce 成功后才晋升。TEX 接收项按 session 保存来源集合，session 退出只撤销自己的来源；只有 announce 成功才进入 `tr` 和后续增量传播。
- [x] 接入 BEP 10 session 生命周期：公开 v1、hybrid、纯 v2 在收到远端扩展握手后广告本地 `lt_tex=3` 与 binary `tr`；发送使用远端声明的 ID。摘要相同省略冗余完整列表，摘要不同时发送 verified 全量，之后只发新增项且至少间隔 120 秒，每包最多 256 项。
- [x] 接入低信任候选探测：v1/hybrid 使用独立 worker，纯 v2 在 refill 路径探测；候选自身 announce 成功后，响应中的 peers 进入既有连接调度，同时由 TrackerManager 写入全局注册表并清除健康退避。private torrent 不创建 TEX 状态、不广告、不收集、不探测或传播。
- [x] 完成 BEP 28 收尾：URL/codec、摘要、候选来源、session 增量与公开/private 生产边界测试通过；完整串行回归为 1093 个 lib、20 个 CLI 与 48 个默认集成测试，共 1161 个通过、8 个外部/公网实战 ignored。首轮命中既有 BEP 53 magnet 二次启动超时，精确复跑及第二轮完整回归通过；严格全目标 Clippy、格式与 diff 检查通过。
- [x] 完成 trackerless 启动审计：仅靠 DHT、LSD 或显式 peer 进入静态生命周期的公开 v1/hybrid 任务，也保留元数据中的 verified tracker 集合并启动 TEX 候选探测；成功响应通过独立 batch 通道回流既有连接调度。该路径不再出现“能够接收候选但没有 TrackerManager 消费者”的半接入状态。
- [x] 修正 verified 来源审计：外部公共列表和全局历史注册表虽然仍可作为本地 fallback tier，但不再因合并进 tier 就进入 TEX `tr`；初始传播集合仅包含 torrent/magnet 自带 Tracker，以及本 torrent 本次已经成功 started 的地址。这样静态候选只有对当前 swarm announce 成功后才可能传播，符合 BEP 28 的 verified 定义。
- [x] 完成传播活性与资源边界审计：v1/hybrid 与纯 v2 peer session 每秒检查共享 verified 快照，实际 TEX 发送仍严格服从 120 秒间隔，因此后台 announce 晋升即使发生在空闲连接上也能传播；torrent 级未验证候选池最多保留 4096 个不同 URL，达到上限后仍允许已有候选记录新的 session 来源。
- [x] 加固后的完整串行回归为 1095 个 lib、20 个 CLI 与 48 个默认集成测试，共 1163 个通过、8 个外部/公网实战 ignored；严格全目标 Clippy、格式与 diff 检查通过。

## 第十四阶段计划：BEP 24 Tracker Returns External IP

BEP 24 允许 HTTP Tracker 在成功响应字典中用 `external ip` 返回请求方公网地址。该值是 4 字节 IPv4 或 16 字节 IPv6 packed binary，不是文本；UDP Tracker announce 响应没有这个扩展字段。

- [x] 为 `TrackerResponseSuccessInfo` 增加可选 `IpAddr`，从 bencode `Bytes` 严格解析 4/16 字节并按原 packed binary 形式编码；字段缺失保持兼容，文本及其他长度明确拒绝，JSON 中缺失字段也按 `None` 加载。
- [x] 接入 TrackerManager 生产路径：每次成功 HTTP announce 保留并记录 Tracker 观察到的外部 IP。多 source HTTP 合并只保留一致或唯一的非空观察；不同出口返回冲突地址时降为 `None`，不将单个观察值用于监听、NAT 映射或其他对外通告。UDP 转换明确返回 `None`。
- [x] 完成 BEP 24 收尾：3 个定向测试覆盖 IPv4/IPv6、字段缺失、错误类型/长度及多 source 一致/冲突合并；完整串行回归为 1098 个 lib、20 个 CLI 与 48 个默认集成测试，共 1166 个通过、8 个外部/公网实战 ignored。严格全目标 Clippy、格式与 diff 检查通过。

## 第十五阶段计划：BEP 21 Extension for partial seeds

BEP 21 将“已完成全部选中内容、但有意不下载其余文件”的客户端定义为 partial seed。它通过 BEP 10 扩展握手中的 `upload_only=1` 告知 peer，并要求 HTTP Tracker announce 在该状态下持续使用 `event=paused`，避免将其误计为仍在下载。

- [x] 统一 v1/hybrid 与纯 v2 的 partial-seed 判定：`left == 0`，且 piece 选择中同时存在选中和未选中项；未完成下载、全选、全不选和空选择均不属于 partial seed。
- [x] 接入 peer wire：在远端确认支持 BEP 10 后，v1、hybrid 和纯 v2 共享 session 都会发送带 `upload_only=1` 的扩展握手更新；解码兼容字段缺失和 `0`，拒绝非 0/1 整数及错误类型。
- [x] 接入 Tracker 生命周期：partial seed 的初始、tier fallback、周期 refill 和完成态 HTTP announce 均保持 `paused`；显式 `stopped` 仍有更高优先级。BEP 15 UDP announce 没有 paused 事件码，因此使用事件码 0 兼容，不扩造 wire 值。
- [x] 完成 BEP 21 收尾：5 个定向测试覆盖 partial-seed 边界、HTTP paused、UDP 兼容映射、upload-only codec 与真实共享 session 广告；完整串行回归为 1103 个 lib、20 个 CLI 与 48 个默认集成测试，共 1171 个通过、8 个外部/公网实战 ignored。严格全目标 Clippy、格式与 diff 检查通过。当前项目没有 Tracker scrape 客户端，因此规范新增的 scrape `downloaders` 字段留待 scrape 功能接入时实现。

## 第十六阶段计划：BEP 22 Local Tracker Discovery

BEP 22 允许客户端根据公网 IP 的 PTR 域名逐级查询 `_bittorrent-tracker._tcp` SRV 记录，发现 ISP 提供的本地 Tracker。该协议状态为 Deferred、客户端实现可选；private torrent 必须完全禁用本地 Tracker announce。

- [x] 实现无网络依赖的 SRV 查询名规划：规范化 PTR 尾点与大小写，从完整主机名逐级删除最左标签；普通顶级域名不查询，规范明确允许的两字符国家域名保留。拒绝 IP 字面量、单标签、空标签、超长或非法 DNS 标签。2 个定向测试覆盖规范示例、ccTLD 与不可信 PTR 边界，严格全目标 Clippy、格式与 diff 检查通过。
- [x] 增加可注入的 PTR/SRV resolver 与 Hickory 系统 DNS 实现：按顺序在每个 PTR 名称的首个非空 SRV 响应处停止；拒绝非公网单播地址、非法目标、零端口和表示服务不可用的根目标。合法记录按 priority、weight 稳定排序、去重并转换为 `http://host:port/announce`。
- [x] 用显式 `--local-tracker-discovery` 开关接入 v1/hybrid/纯 v2 生命周期。仅公开 torrent 启用；BEP 24 `external ip` 驱动首次发现，初始、paused、周期、completed、stopped 均同步 announce。公共 Tracker 后续故障时，已发现的本地 Tracker仍可独立返回 peers；发现及 announce 失败不阻断原 tracker/DHT/peer 路径。
- [x] 隔离本地范围：发现的 Tracker 只保存在当前 TrackerManager 内存中，不写全局 Tracker 注册表、不进入 BEP 28 TEX，也不改写 metainfo。private torrent 在 Manager 层强制关闭，即使 CLI 请求启用也不会进行 PTR/SRV 或本地 announce。BEP 10 `yourip` 是规范允许但非必需的另一公网地址来源，当前使用已完成的 BEP 24 来源。
- [x] 完成 BEP 22 收尾：7 个 lib 定向测试与 1 个 CLI 测试覆盖查询规划、SRV 转换、非公网地址、显式启用、public 故障回退和 private 隔离；完整串行回归为 1110 个 lib、21 个 CLI 与 48 个默认集成测试，共 1179 个通过、8 个外部/公网实战 ignored。严格全目标 Clippy、格式与 diff 检查通过。

## 第十七阶段计划：BEP 25 Alternate Cache Discovery

BEP 25 是 BEP 22 的简化替代：公网 IP 仍先做 PTR，但随后逐级查询 `bittorrent-tracker.<domain>` 的 A/AAAA，而不是 `_bittorrent-tracker._tcp` SRV。命中的主机作为普通 HTTP Tracker 使用；private torrent 同样不得参与。

- [x] 复用 BEP 22 的 PTR 域名校验和父域停止规则，生成 BEP 25 `bittorrent-tracker.<domain>` A/AAAA 查询序列。1 个定向测试覆盖规范示例、IP 字面量和非法标签；格式与 diff 检查通过。
- [x] 扩展可注入 resolver 与 Hickory 生产实现，按顺序在首个非空 A/AAAA 响应处停止；返回地址用于确认缓存 Tracker存在，HTTP URL 保留规范查询主机名 `http://bittorrent-tracker.<domain>/announce`，不把某个 A/AAAA 地址固化进 URL。
- [x] 将 BEP 25 作为 BEP 22 所有 SRV 查询均无有效结果时的替代路径接入现有显式 `--local-tracker-discovery` 开关。发现结果复用初始、paused、周期、completed、stopped announce、peer 合并和公共 Tracker故障回退。
- [x] 保持安全边界：只有客户端外部 IP 必须是公网单播；ISP 缓存自身允许解析到内网地址。private torrent 仍在 Manager 层强制禁用；缓存 Tracker只存在当前 torrent 内存，不写全局注册表、不进入 BEP 28 TEX、不改 metainfo。
- [x] 完成 BEP 25 收尾：2 个定向测试覆盖规范查询序列、SRV 优先、A/AAAA 首次命中、主机名 URL 和错误边界；BEP 22 的 7 个定向测试原样通过。完整串行回归为 1112 个 lib、21 个 CLI 与 48 个默认集成测试，共 1181 个通过、8 个外部/公网实战 ignored。严格全目标 Clippy、格式与 diff 检查通过。

## Web Service：纯 v2 Manager 状态边界

- [x] 将 `TorrentTaskEntry` 中写死的 v1 `SharedDownloadState` 改为显式 `V1 | V2` 状态枚举；列表与详情快照可从两种文件状态读取名称、路径、进度和 piece 计数，旧 `shared_state` 查询对 v2 明确返回空，并提供独立的类型安全 v2 查询入口。新增纯 v2 stopped 恢复正常测试和 task ID 不匹配边界测试。当前 v2 文件状态没有实时速度字段，因此 stopped 快照速度为零；活动 v2 runner 生命周期及 service `.v2.json` 恢复留在下一小步，上传入口继续返回 422，避免形成只能登记却不能可靠停止的半接入状态。
- [x] 将纯 v2 checkpoint 接入 service 冷启动恢复：只有受管 torrent source、匹配 ID 的 `<id>.v2.json` 和源文件同时存在时，才复用 `prepare_v2_torrent_file` 完成本地 metainfo 解析、恢复状态加载、磁盘 piece 重验及 stopped 登记，全程不启动 tracker/peer。缺失 checkpoint 与 v1 orphan 一样跳过且不创建状态，损坏 checkpoint 明确报错且不登记任务；source identity 在 prepare 写状态前校验，不匹配时不会产生另一个 ID 的 sidecar。活动纯 v2 生命周期尚未接入，上传入口继续返回 422。
- [x] 增加 Manager 级纯 v2 活动任务原语：`start_v2` 校验 task ID 与 32-byte v2 identity 后登记同一个 `SharedV2DownloadState` 并向可注入 runner 提供 shutdown sender；统一 `stop` 现在同时处理 v1/v2。v2 停止会在共享锁内取得轻量 checkpoint copy，释放锁后原子持久化，完成后才发送 shutdown，避免磁盘 I/O 跨 `MutexGuard.await`。确定性 barrier 测试验证 runner 观察到 shutdown 时磁盘已包含最新 downloaded/uploaded，另有 ID 不匹配边界测试。生产 v2 runner 尚未改为注入共享状态。
- [x] 拆分纯 v2 runner 的状态所有权：共享执行核心接收调用方提供的 `Arc<Mutex<SharedV2DownloadState>>`，不再要求结束时独占 `Arc::try_unwrap`；旧 CLI API 在兼容外层创建 checkpoint copy、调用共享核心并取回 `V2FileManager`，返回类型和行为保持不变。核心在任何 tracker/peer I/O 前校验注入状态的完整 32-byte identity。无网络 mismatch 测试、既有本地 TCP 单 peer announce/下载测试及双 peer 并发领取不同 piece 测试通过。外部 shutdown 尚未接入共享核心。
- [x] 为纯 v2 共享 runner 接入外部 `watch` shutdown：信号与整个 peer feed future 竞速，可打断出站连接、active-session 等待及最长 30 秒的 routed inbound 等待；退出 feed 后始终通知同一 scheduler 关闭。用户停止时保留未完成 `left`，不走“候选耗尽”的失败判断，也不发送 completed announce。无 socket 测试以 200ms 上限验证 30 秒等待被立即中断且共享状态仍可读取；旧 CLI 外层持有永不触发的 sender，原完成语义不变。Manager 与 prepare/listener 的生产编排留在下一步。
- [x] 新增 Manager 生产 `start_v2_torrent`：本地纯 v2 source 先走既有 prepare/恢复，再复用 Manager 唯一 TCP listener 与同端口 uTP service，按 v2 truncated wire hash 注册 inbound route，并将同一共享状态及 shutdown receiver 交给 v2 runner；每个任务仍使用独立 TrackerManager，DHT handle 可复用 Manager 配置。为满足 Tokio 多线程任务的 `Send` 边界，runner 在可能跨后续 await 的连接、入站握手、TEX tracker 错误处立即收敛为字符串，不改变对外错误文本。无 tracker/DHT 的合法 torrent 测试验证任务登记后明确 failed、v2 状态仍可查询且 route 已注销并可重新注册；checkpoint-before-shutdown 回归通过。Web upload/restart 类型分派尚未接入。
- [x] 让统一 restart 按 Manager 已登记的状态变体分派：`V1` 保持现有 `start_torrent`，`V2` 使用 `start_v2_torrent`，不根据文件名、source 文本或 checkpoint 后缀重新猜测协议类型。恢复的纯 v2 stopped 任务经 restart 后仍只暴露 v2 shared state，并进入生产 v2 runner；无 tracker/DHT fixture 最终按预期 failed。既有 unknown、active、source-less 类型化错误测试原样通过。纯 v2 Web 上传仍未开放。
- [x] 开放纯 v2 Web `.torrent` 上传：请求仍先执行 Content-Type、非空、4 MiB body limit 和严格 metainfo 解析，再以解析出的 `MetainfoDocument::V2` 选择 `start_v2_torrent`；v1/hybrid 继续走原 Manager 入口，不使用扩展名猜测后端协议。纯 v2 路由测试验证 201、64-hex task ID、仅 v2 shared state、受管 uploads source 映射及 `<id>.v2.json` checkpoint；既有 v1 上传测试原样通过。删除过期的 422 `unsupported_torrent_version` API 错误，前端 raw-file 上传协议无需变化。
- [x] 强化 Web 上传的受管 source 事务边界：注册表替换会返回旧映射；若 Manager 同步拒绝启动，仅在当前映射仍等于本请求写入值时原子恢复旧值，避免较晚失败的请求覆盖并发成功请求。注册表测试覆盖正常恢复与并发新值保护，重复 pure-v2 上传验证 422 后原映射仍存在。内容寻址上传文件不在失败路径删除，因为另一并发请求可能已在登记前引用同一路径；未来独立 GC 只能清理确认未被任务、注册表或在途请求引用的文件。
- [x] 增加启动期受管上传孤儿清理：任务恢复完成后、HTTP 开始监听前，扫描 `.rbittorrent/uploads/`，只删除没有任何注册表映射的顶层普通 `.torrent` 文件；已引用文件、其他扩展名、目录及目录内文件均保留，uploads 不存在时视为空。清理持有注册表写锁，但安全性的关键仍是仅在无上传请求的启动窗口调用；运行期禁止复用该扫描。两个定向测试覆盖删除/保留边界与缺失目录。
- [x] 将终态 Remove 扩展为受管任务完整遗忘：Manager 成功移除记录后，删除 source 映射；内容寻址上传文件只有在最后一个映射消失时才删除，同时移除 v1 `files.json` 条目、v1 单任务 `.rbittorrent` 和 v2 `<id>.v2.json` checkpoint，下载内容文件保持不变。`AppState` 用同一异步互斥锁串行化 add/upload/stop/restart/remove 的任务身份变更，避免旧 Remove 清理同 ID 的新启动状态。路由测试覆盖全部恢复数据删除与下载内容保留，注册表测试覆盖共享 source 的最后引用规则。
- [x] 让 Remove 的磁盘清理失败可按同一 ID 重试：Manager 已无记录但注册表或 checkpoint 仍存在时，DELETE 继续执行幂等清理并返回 204；全部状态均不存在才维持 404。清理顺序改为 v1/v2 checkpoint 在前、source 映射在后，因此可重试错误仍保留身份锚点；映射成功删除后的上传文件删除降级为 best-effort，失败只留下可由启动期 GC 识别的孤儿。路由测试覆盖“Manager 已消失但遗留状态仍可删除”以及清理完成后的再次 404。
- [x] 补齐 Web TypeScript 编译护栏：`TorrentSummary` 测试 fixture 显式使用领域类型，避免对象字面量的 `status` 被推宽成任意 string；详情 validator 在基础 summary 校验后以未知字段 record 读取详情专属字段，保持运行时边界与静态类型一致。新增 `npm run typecheck` 固定执行 `tsc --noEmit`。46 个 Vitest 测试、ESLint、TypeScript 检查及 Vinext 生产构建全部通过。
- [x] 完成本地 Web/service 真实进程冒烟：开发首页返回完整 HTML，service `/health` 返回 ok、空任务列表返回 `[]`。Remove 二次确认现在向视觉用户显示“删除任务状态、保留下载文件”，不再只依赖无障碍标签；首页 API 能力说明同步覆盖 inspect/add/upload/stop/restart/remove。应用内浏览器受 URL 策略限制无法访问 loopback，本轮使用只读本机 HTTP 检查确认热更新文案；46 个前端测试、ESLint、TypeScript 与生产构建继续通过。
- [x] 完成 Web 代理到 Rust service 的真实上传/删除闭环：带尾随换行的临时 bencode 经 `/api` 代理得到结构化 400 `invalid_torrent_file`；仓库 BEP 03 fixture 上传得到 201 和稳定 info-hash ID，tracker fixture 未运行时任务按预期进入 failed 并在列表暴露独立错误。随后 DELETE 返回 204，列表恢复 `[]`，受管上传源消失，`managed-sources.json` 与 v1 `files.json` 均为空对象。全过程仅使用 loopback 与临时下载目录，不依赖公网或修改下载内容。
- [x] 将 Web/service 闭环固化为可执行 `tools/web-service-smoke.sh`：脚本无需 jq，自动创建临时目录、启动 Rust service 与 Vinext dev server、等待健康状态、执行非法/有效上传、轮询 failed、删除任务并校验两个 JSON 清单，任何错误打印两端日志并以非零退出。EXIT/INT/TERM trap 关闭两个子进程并清理临时文件；`sh -n` 与首次完整执行通过，结束后 3000/5173 均无 listener 残留。
- [x] 将 pure-v2 纳入真实 Web smoke：`tools/web-smoke-v2-fixture.mjs` 使用 Node 标准库计算单叶 SHA-256 file root，以 raw Buffer key 排序生成 canonical bencode，并输出完整 SHA-256 info identity；重复生成的 torrent bytes 完全一致。Smoke 验证 v2 上传返回 201 与 64 位小写 hex ID、对应 `.v2.json` 创建、无 tracker 时进入 failed、Remove 204 后 checkpoint 与列表清空。扩展后完整脚本通过且 3000/5173 无 listener 残留。
- [x] 将 v1/v2 跨进程冷恢复纳入真实 Web smoke：脚本先构建并直接启动 service binary，使记录的 PID 可接收 SIGINT 走优雅关闭；每种 torrent 在进入 failed 后停止 service，再以同一临时下载目录重启，并通过持续运行的 Vinext `/api` 代理确认原 ID 恢复为 stopped，之后才执行 Remove。完整脚本通过，Shell 语法/可用时 ShellCheck/diff 检查通过，结束后 3000/5173 无 listener 残留。
- [x] 为 Web smoke 增加依赖与端口安全预检：启动前检查 cargo/curl/node/npm；再用 Node 标准库对 `127.0.0.1:3000` 和 `:5173` 做独占 bind，任一占用立即打印明确错误并在创建自身 listener 前退出。边界测试用临时 HTTP server 占用 3000，脚本返回非零后原服务仍能响应，证明不会误用或误杀用户进程；释放端口后的完整 v1/v2 smoke 继续通过。
- [x] 将桌面侧栏从装饰性 span 改为语义化页内导航：Overview、Torrents、Settings 分别指向已有 intro、任务列表和只读 service settings/status section，不伪装为尚未实现的多页面路由；链接补齐 hover 与 focus-visible，HTML 平滑滚动继续由 reduced-motion 全局规则关闭。Smoke 读取真实 SSR HTML，逐项验证三个 `href` 都有同名 `id` 目标；46 个 Vitest、ESLint、TypeScript、Vinext 生产构建和完整 v1/v2 smoke 通过。
- [x] 补齐窄屏 section 导航：原 760px breakpoint 隐藏 desktop rail 后会同时移除全部入口；现在 workspace 顶部提供默认隐藏、仅窄屏显示的语义化 mobile nav，复用 Overview/Torrents/Settings 三个锚点，支持横向溢出、hover 和 focus-visible，不引入第二份路由状态。Smoke 增加 mobile nav aria-label 的 SSR 契约检查；46 个 Vitest、ESLint、TypeScript、生产构建及完整 v1/v2 smoke 通过。
- [x] 为任务状态筛选器增加完整快照计数：All 使用任务总数，Active 与现有语义一致合并 running/stopping，其余终态独立计数；计数不受当前筛选或搜索词影响，避免把隐藏行误解为任务消失。计数由纯函数单次遍历派生，不新增 React 状态或后端字段；正常混合状态和空列表均有测试覆盖。
- [x] 在任务行进度条下显示“有效完成字节 / 总字节”：有效完成值统一由 `totalBytes - min(leftBytes, totalBytes)` 派生，百分比复用同一 helper；不读取可能因重试而大于文件大小的累计下载流量。测试覆盖重复流量不影响完成值，以及异常 `left > total` 时钳制为零。
- [x] 增加任务列表 `Reset view`：仅当状态筛选、trim 后搜索词或排序任一偏离默认值时显示，一次恢复 All、空搜索和 Service order；动作只更新已有的 React 视图状态，不刷新 API，也不修改 torrent。纯 helper 覆盖默认、空白搜索及三类独立覆盖条件。
- [x] 增加 `Remaining bytes` 排序：使用列表 DTO 已有的 `leftBytes` 将当前可见任务按剩余下载量降序排列，同值按 task ID 升序，保持轮询更新时的确定顺序；不改变 service 原始顺序或任务状态。测试覆盖降序和同值边界。
- [x] 在全局任务汇总增加 `Remaining`：从完整任务快照累计所有状态的 `min(leftBytes, totalBytes)`，不受筛选、搜索和排序影响；下载/上传速度仍只累计 running/stopping，避免混淆“尚未完成的数据量”和“当前活动速率”。测试覆盖空列表、混合状态及异常 `left > total` 钳制。
- [x] 在全局汇总增加按字节加权的 `Overall` 完成百分比：使用所有任务的总字节与已钳制总剩余量计算，而不是平均各任务百分比；空列表显示 0%，非空且全部 completed 的零字节任务显示 100%。六项汇总在中等宽度改为三列，窄屏继续两列。测试覆盖混合大小、异常剩余量和零字节边界。
- [x] 将 `.torrent` 文件选择校验提前到 change 事件：错误扩展名、空文件和超过 4 MiB 的文件会立即显示错误并清空 input；合法文件清除旧反馈。浏览器 `accept` 仍只用于选择器提示，真正上传前复用同一纯校验函数再次检查，不能依赖 UI 防护。测试覆盖大小上限恰好允许、三类非法输入，以及非法输入不发请求。
- [x] 收紧添加表单的提交意图：纯空白 source 时禁用 Add，未选择有效文件时禁用 Upload；请求期间两条入口共同锁定以避免重复提交，但 submitting state 记录 source/file 模式，仅对应按钮显示 Adding/Uploading。底层函数继续保留独立校验，按钮禁用不作为安全边界；空白和非空 source helper 有测试覆盖。
- [x] 完成本轮 Web 列表与添加表单功能切片的阶段验证：Vinext/Vite 生产构建成功；真实 `tools/web-service-smoke.sh` 覆盖 SSR、代理、非法上传、v1/v2 上传、failed、跨进程 stopped 冷恢复与 Remove 清理并通过。测试结束后脚本自己的 3000/5173 listener 均已退出，临时下载目录由 trap 清理。
- [x] 增加 service 批量停止入口 `POST /api/v1/torrents/stop`：要求 JSON Content-Type，并在 Web 身份变更锁内复用 Manager `stop_all()`，逐项执行既有 checkpoint 与 shutdown；无活动任务保持 204 幂等，部分失败聚合 task ID 与类型化错误返回 `stop_all_failed` 500。路由测试覆盖两个并发运行任务都收到停止信号、空列表幂等和简单跨站 POST 拒绝。Web 控件留待下一小步。
- [x] 接入 Web `Stop all` 控件：仅当完整列表含 running/stopping 时与轮询状态一同显示，向 collection stop endpoint 发送非简单 JSON POST；pending 时防重复点击，成功沿用 workspace 刷新，失败优先显示结构化 service message。客户端测试覆盖 204、结构化批量错误和非 JSON fallback；不根据当前筛选决定按钮可见性。
- [x] 为批量恢复增加 Manager `restart_all`：只在短锁内收集 stopped/failed ID，排序后释放 mutex，再逐项复用类型感知的 `restart()`；completed 跳过以免批量操作意外重新做种，running/stopping 跳过，并发期间已变 Active 视为目标达成。其他错误携带 task ID 按顺序返回。测试覆盖 stopped/failed 选择、确定顺序、active/completed 排除和启动失败聚合；service API 留待下一步。
- [x] 暴露 service 批量恢复入口 `POST /api/v1/torrents/restart`：要求 JSON Content-Type，在共享 Web 身份变更锁内调用 Manager `restart_all()`；无 stopped/failed 时幂等返回 204，部分失败按确定 ID 顺序聚合为 `restart_all_failed` 500。路由测试覆盖空批次、两个失败 ID 与简单跨站 POST 拒绝；Web 控件留待下一步。
- [x] 接入 Web `Restart interrupted`：仅当完整列表含 stopped/failed 时显示，明确不包含 completed；pending 时防重复点击，成功沿用 workspace 刷新，失败优先显示 service message。候选判定测试覆盖 stopped、failed、completed、running 和空列表；HTTP 客户端覆盖 204、结构化批量错误及非 JSON fallback。Stop/Restart 批量按钮复用通用样式类。
- [x] 让 Web 批量 Stop/Restart 互斥：pending 状态提升到 `TorrentList`，任一批量请求开始时同时禁用另一个批量按钮与手动 Refresh，成功或失败均先释放父级锁；按钮仍保留各自 pending 文案和错误状态。避免混合 running/failed 列表中 Stop 尚未完成就排队 Restart，service 身份锁继续作为最终并发边界。
- [x] 将批量 pending 边界传到每个任务行：Stop/Restart/Remove 在批量请求期间统一禁用，避免单项变更排队到批量操作之后造成反向状态变化；只读 Details 保持可用。禁用状态作为显式必需 prop 传入三个 mutation 组件，由 TypeScript 保证新调用点不能遗漏。
- [x] 处理批量操作部分成功：Stop/Restart 的错误状态提升到 `TorrentList`；500 响应后保留结构化错误提示，同时递增 reload key 重新读取真实任务快照，且不切到会卸载提示的 loading UI。开始下一批操作或手动 Refresh 时清除旧错误。页面明确告知部分任务可能已成功，避免把整体非 2xx 误解为零变更。
- [x] 串行化同一任务行的写操作：每个 `TorrentRow` 持有独立 mutation pending，Stop/Restart/Remove 真正发请求时上报父行，使该行其他 mutation 同时禁用；成功和失败均在回调前释放。Remove 第一次进入确认态不占用 pending，Details 始终可用，不同 torrent 行仍可独立操作；service 身份锁继续兜底极短的同事件竞态。
- [x] 让单项 mutation 反向锁住全局操作：每行开始/结束请求时更新 `TorrentList` 的在途计数，任意行仍 pending 时禁用 Stop all、Restart interrupted 和 Refresh；不同任务行继续允许并发。计数而非 boolean 可避免两个重叠请求中首个完成就提前解锁，纯函数测试覆盖 0→2→1→0 及下限钳制。
- [x] 将任务刷新从 remount 改为原位 reload：`TorrentWorkspace` 不再用 React `key` 重建列表，而是传递仅用于 effect 依赖的外部刷新令牌；Add 成功和列表内 Stop/Restart/Remove/批量成功都只触发新快照请求。筛选、搜索、排序、详情和其他在途请求状态因此不会被无关 mutation 卸载；并发完成可各自递增内部 reload key。
- [x] 将批量 Stop/Restart 纳入真实代理冒烟：空任务列表经 Web `/api` 代理分别 POST collection stop/restart，均验证幂等 204；缺失 JSON Content-Type 的 batch stop 验证 415 与结构化 `unsupported_media_type`。扩展后的完整 v1/v2 上传、冷恢复和删除闭环继续通过，退出后端口无残留。
- [x] 完成批量操作 Web 切片的生产构建：Vinext 依次通过 client/server reference 分析、RSC、client 与 SSR 五阶段打包；新增 Stop all、Restart interrupted、父级/行级 pending 计数和原位 reload 均通过生产 TypeScript/RSC 边界。动态首页被 Vinext 标记为 `Unknown` 是当前静态路由分类限制，不影响构建成功或真实冒烟。
- [x] 将 magnet 添加改为 service 持有的真实异步任务：Manager 从 magnet v1/v2/hybrid exact topic 推导稳定 ID，先登记 `resolving_metadata` 零进度快照并让 POST 立即返回，后台继续复用原 prepare/run 生命周期；成功后同一 ID 进入 running，失败后保留为 failed。Web 将 resolving 纳入 Active 与 2 秒轮询，但在可取消 worker 接入前不显示 Stop、Stop all 或 Details，也不再保存刷新即丢失的客户端 pending 行。Manager barrier 测试覆盖“先可见、后失败”，边界测试覆盖非法 magnet 不登记，service 路由测试以 1 秒上限证明响应不等待 metadata。
- [x] 将相同的立即登记契约扩展到本地 `.torrent` 路径和 HTTP source：在读取或获取 metainfo 前，用完整 source 的 SHA-256 生成确定性 `pending-` 请求 ID，并从文件名或 URL 末段生成临时名称；后台 prepare 成功后移除请求 ID，由真实 info-hash Manager 任务替换，失败则保留原行为 failed。空白输入和非法 magnet topic 继续同步拒绝；缺失文件、HTTP 及 metainfo 错误现在作为任务结果呈现。测试覆盖两类 source 的稳定身份和名称、缺失文件先返回 201 后失败。
- [x] 浏览器 `.torrent` 上传也改为立即登记：HTTP 层仍先完成 Content-Type、4 MiB、严格 bencode/metainfo 和受管 source 写入，再以已解析出的真实 v1/hybrid/v2 identity 与名称创建 resolving 任务并返回 201；实际 prepare、listener、tracker/peer 启动转入后台，错误保留在任务行。v1 上传测试验证立即可见，pure-v2 测试等待并确认后台仍选择 v2 shared state；重复 ID 的同步登记失败继续回滚 source 注册表。
- [x] 闭环 Web 添加期间的显示竞态：source/file 请求发出后、HTTP 响应返回前，列表以 250ms 短轮询读取 service 真实快照，即使首次查询早于 Manager 登记也会继续重试；请求结束后恢复仅对活动任务执行的 2 秒轮询。前端不创建临时任务，因此刷新、失败和真实 task ID 始终以 service 为准。
- [x] 在 Web 任务行展示 piece 下载进度：Manager 已有的 selected/verified piece 计数现在进入列表 DTO，前端运行时校验非负整数及 `verified <= selected`，并在字节进度旁显示 `verified / selected pieces`。字节百分比仍从 `left/total` 推导；大 torrent 尚不足 1% 时也能通过已校验 piece 数观察实际推进。
- [x] Web 在 service 暂停或重启期间保留最后一次成功任务快照：轮询失败切换为明确的 offline/stale 提示而不清空列表，禁用所有写操作并每 2 秒重连；service 恢复后的首次成功响应自动替换旧快照。手动刷新同样不卸载任务行，因此筛选和已加载详情继续保留。
- [x] 修复 Web peer/Tracker/速度观测口径：peer 明确显示当前已握手存活连接，不冒充 swarm 总数；Tracker URL 不再仅因存在于 metainfo 就标为 working，只保留真实成功 announce；v1/hybrid/pure-v2 从共享累计下载上传量与真实采样间隔计算 API 瞬时速度，500ms 内的列表/详情重复读取沿用上一采样而不错误归零。Ubuntu 24.04.4 官方 torrent 隔离实战确认 Tracker 当前只返回 1 个 peer，该连接在约 14 秒下载并校验 3 个 256 KiB piece。
- [x] 为 Web service 增加可持久化公共 Tracker 设置：settings API 与页面支持每行一个 Tracker endpoint，严格校验、保序去重且不限制保存条数，以 owner-only 原子文件保存到 `.rbittorrent/public-trackers.json`；读取旧文件时自动原子回写去重结果。独立的 `maxWorkingTrackers`（默认 32）限制公开任务实际注入的公共工作集合，原列表不被截断；private torrent 保持隔离。设置更新串行停止并等待活动任务完成 checkpoint 与 Tracker Stopped，保存后复用现有 Restart lifecycle 动态应用，失败时恢复旧设置和已停止任务，不重建共享 DHT、listener 或缓存；Web 同步刷新规范化设置和任务快照。
- [x] 增加 Web 当前连接 peer 数：v1/hybrid 与纯 v2 共享状态持有 runner session scheduler 原有 active-session watch receiver，Manager 快照和列表 DTO 只读暴露 `connectedPeers`，任务行显示 Peers。计数随同一 scheduler 的 session 加入/退出更新，不在 Web 或 Manager 重复累计；Tracker/DHT/PEX 已发现候选总数尚未建立统一去重快照。
- [x] 将任务详情扩展为 qBittorrent 风格 `General / Trackers / Peers / Content`：General 展示协议、private、piece size、文件数、连接、进度、速度、流量、ETA、来源与路径；Tracker URL 强制脱敏并区分 working/not contacted；peer scheduler 按 availability session ID 实时登记 endpoint 与 raw peer ID、退出即撤销；Content 从 v1/v2 metainfo 返回真实路径和长度。详情仍按展开动作懒加载，不让列表轮询产生 N+1 请求。
- [x] 修复详细信息与 service 冷启动回归：嵌套 peer DTO 显式使用 camelCase，确保有活动连接时返回 `peerId` 而非令前端拒绝的 `peer_id`；service 在受管 checkpoint 恢复后加载 `pending-tasks.json`，resolving/waiting 因原 worker 已随进程退出而规范化为 stopped，failed 保留原因，全部保留 source、类型和创建时间供显式 Restart。与已恢复真实任务冲突的陈旧 pending 记录由真实 checkpoint 胜出并清理。
- [x] 为安全自动恢复建立停止原因持久化：Manager 的普通 Stop/Stop all 记录 `user_stopped`，service Ctrl-C 使用独立批量入口记录 `service_shutdown`；原因以 0600、随机 `create_new` 临时文件、flush/`sync_data`、rename 保存到 `.rbittorrent/task-stop-reasons.json`，读取拒绝 symlink。v1、pure-v2 与 pending 冷启动恢复会重新关联原因，成功 Restart 或 Remove 清除陈旧值；本步尚不自动启动任何恢复任务。
- [x] 接通 service 重启后的自动任务恢复：启动顺序固定为加载设置、恢复 v1/v2 checkpoint、恢复 pending 请求，再只对 `stopped + service_shutdown` 调用既有 Restart lifecycle；`user_stopped`、未知旧任务、failed 与 completed 保持不动。settings API 和 Web 设置页持久化 `autoResumeInterrupted` 开关，缺失字段的旧公共 Tracker 配置默认开启；任务列表和 General 详情显示停止原因。Manager 冷启动测试贯通中断 pending 任务重新进入 prepare、清除旧原因并转为真实失败结果；独立进程集成测试以动态 loopback 端口启动真实 service 和静默本地 Tracker，覆盖默认自动恢复及关闭开关后保持 stopped 两条路径。
- [x] 为 magnet metadata 增加可取消自动重试：首次失败进入 `waiting_for_retry`，退避依次为 15 秒、1 分钟、5 分钟、15 分钟，后续封顶 30 分钟；每轮重新调用完整 prepare/discovery，而不是只连接旧 peer。状态向 API 暴露 retryAttempt、nextRetryAt 和最后错误，Web 持续轮询并显示下次本地时间。单项 Stop 与 Stop all 覆盖 resolving/waiting，watch 信号可同时打断在途 prepare future 和退避 timer；start 注册边界禁止已停止的 pending worker 竞态复活。暂停时间测试验证一次失败、15 秒后第二次尝试及等待态停止；本地路径、HTTP 和已上传 metainfo 的准备错误保持直接 failed。
- [x] 建立 pending task 持久化基础层：`PendingTaskStore` 在下载目录 `.rbittorrent/pending-tasks.json` 保存 source、来源类型、可选 v2 分派、创建时间及 resolving/waiting/stopped/failed 状态，waiting 完整保留 attempt、next retry time 与最后错误。克隆 Store 共享异步写锁，read-modify-write 使用同目录临时文件加 rename；缺失文件视为空，损坏 JSON 明确失败且原内容不被覆盖。3 个定向测试覆盖往返/删除、损坏边界和并发更新无丢失。
- [x] 将 pending store 接入添加与后台状态转换：service 的 Manager 使用下载目录构造 store；resolving 初始记录必须在 POST 返回前落盘，写入失败回滚内存任务；magnet waiting 和本地/HTTP 永久 failed 更新同一记录，重试状态无法落盘时终止 worker；prepare 成功且真实 info-hash 任务接管后删除 pending 记录。Manager 测试通过受控 worker 验证 resolving 与 failed 的磁盘转换。Stop/stopped 写入和 service 冷启动恢复留在下一小步。
- [x] 在 magnet metadata 来源合并边界过滤不可连接 peer endpoint：缓存、显式 peer、Tracker 与 DHT 统一拒绝零端口、未指定 IP、IPv4 广播及 IPv4/IPv6 多播地址，并在写回 peer cache 前再次执行同一规则；域名、公网、局域网、loopback 与 IPv6 单播保持可用。纯策略测试覆盖正常与错误边界，真实 loopback bootstrap 证明广播 DHT peer 被跳过且有效 peer 仍能完成 BEP 9 metadata。
- [x] 完成公网 magnet Tracker 与 metadata 获取的资源和隐私边界：Tracker bootstrap 由 20 秒整体预算包住 HTTP/UDP 尝试，HTTP Tracker 另有连接、读取、总时限及 256 KiB 流式 body 上限；Tracker、magnet、公共列表和 HTTP/Web seed 的诊断统一删除 credentials、passkey path、query 与 fragment。metadata 未知 private 状态时，仅真正 trackerless 且无显式/缓存 metadata peer 的 magnet 可查询 DHT；Tracker 或其返回的 metadata peer 失败不再回退 DHT。metadata 候选调度最多并发 8 个，统一通过支持 hostname 的 connector 继承 uTP/TCP/MSE 策略。
- [x] 将超长 Magnet Tracker 列表改为有界有序竞速：按原 tier/index 顺序填充最多 16 个在途 endpoint，每项网络预算 3 秒，整体仍受 20 秒硬上限；首个含可连接 peer 的响应立即获胜且只提升其原 tier 内顺序，全部为空时稳定保留原顺序最早的真实响应。source-bound UDP 池只在短临界区内取得 `(tracker, source IP)` client handle，网络等待移到池锁外，保证不同 endpoint 仍能并发。每个已经成功 Started 的 endpoint 都先写入按 info-hash/peer-id 隔离的统一 registry，后续 Completed/Stopped 会覆盖 winner、empty-success、TEX、replenishment 和本地发现来源。
- [x] 将同一预算扩展到 metadata cache 命中的公开 magnet：v1 cached peer 与延后 DHT 不等待 Tracker 即进入 peer service，后台 Tracker coordinator 完成有界 bootstrap 后再生成周期与 replenishment 状态；pure-v2 cached metadata 的首次发现同样不再退回串行 tiers，已有 metadata/initial peer 时会先启动同一个 session scheduler，并继续并发驱动 Tracker Started 与 DHT announce。replenishment 继续越过 empty-success 寻找可连接 peer，周期 announce 接受真实空响应，普通 `.torrent` 和 private lifecycle 仍保持原 tier 语义。
- [x] 收紧 prepare 与 peer 生命周期的退出和背压语义：CLI source inspection、v1 prepare 与 v2 prepare 均可被 Ctrl-C 或预先 shutdown 打断，watch sender 意外关闭不会伪装成用户取消；peer/discovery receiver 仅在 shutdown 期间允许正常关闭，其他关闭明确报错。周期 announce、Tracker replenishment 与 TEX 探测的临时失败降级而不终止现有 peer，会继续后续重试；待连接 peer 队列实行容量上限、endpoint 去重和溢出处理，避免发现源无限积压。
- [x] 明确 prepare 到 runner 的 Tracker announce 责任交接：v1/v2 CLI、service pending worker 与共享启动入口在可取消 prepare 外持有相同 TrackerManager 和 peer ID；取消、准备错误、任务身份冲突或 runner 启动失败会在 5 秒上限内 best-effort 清理统一 registry 中的 Started，只有 runner 注册成功后才移交最终 announce 责任。prepare 成功时无论真实 ID 是否等于 pending ID，磁盘 pending 记录都必须删除。
- [x] 完成恢复与落盘安全收尾：v1 会对所有声明 verified 的 piece（包括当前未选择项）从真实单/多文件及 padding 布局重读并做 SHA-1，纯 v2 同样以磁盘哈希为准；缺失、短读或哈希错误清除完成位并重算选择进度，但累计流量不回退。恢复前逐级拒绝普通 payload 的父目录/leaf symlink 与尾随额外字节，BEP 47 声明 symlink 仍须核对相对 target；完成态会补齐零字节普通文件。fresh v1 拒绝覆盖既有 payload 或穿越 symlink；fresh v2 只接管布局完整且哈希全部正确的既有 payload。piece 只有按 hash→payload flush/`sync_data`→内存 verified→checkpoint 的顺序提交；v1/shared-v2 checkpoint JSON I/O 已移出 torrent shared mutex，运行期和停止期乱序快照单调合并位图与累计计数，恢复重验仍可精确持久化清位。
- [x] 统一 payload 和敏感状态的本地所有权边界：v1、hybrid 与纯 v2 FileManager 以 canonical 下载根目录和非 padding 路径共享进程级原子 reservation，不同 torrent identity 无法并发接管同一文件，pure-v2 终态 Remove 成功后按 owner 释放 reservation。所有固定临时文件写改为同目录唯一名称、`create_new`、flush/`sync_data`、rename 和错误清理，旧 fixed-temp symlink 会安全删除而不跟随；Unix 上 v1 manifest/sidecar、pending task store 与 Tracker registry 的旧文件和新文件均强制 owner-only `0600`。
- [x] 闭环 pending stop、remove 与真实任务交接：resolving/waiting Stop 先持久化 stopped 再发 shutdown，失败时不谎报停止；终态 Remove 同步删除可能含私有 source 的 pending 记录，失败保留内存项供重试。same-ID 与 different-ID handoff 复用 pending shutdown sender，显式 Stop 会传递到已启动 runner，而 sender 因任务替换关闭不会被误判为取消。
- [x] 闭环短时实战暴露的增量持久化竞态：peer cache 的成功连接与延后 DHT 候选通过同一写锁原子合并，避免并发 load/merge/save 丢失 endpoint；HTTP Seed 与 WebSeed 每个校验、同步落盘成功的 piece 都立即保存 checkpoint，中途取消或后续 seed 卡住时仍可从最后提交的 piece 恢复；pending restart 的同步持久化失败会恢复原 stopped 任务。
- [x] 增加运行中任务手动添加 peer 的后端入口：`POST /api/v1/torrents/{id}/peers` 接收 magnet `x.pe` 风格的 `host:port`、`IPv4:port` 或 `[IPv6]:port`，复用显式 peer 的零端口/未指定/广播/多播过滤，并作为有界 external peer batch 注入现有 v1/hybrid outbound peer 调度；请求只表示候选已入队，不等待或保证连接成功。非 running、未知任务、非法 endpoint 和纯 v2 暂未接入分别返回类型化错误；Web 表单与 pure-v2 手动 peer 留待后续小步。
- [x] 接入 Web 手动 peer 表单：任务详情 Peers tab 顶部可向 running 且非 pure-v2 的任务提交显式 peer，前端发送 JSON 到 `/api/v1/torrents/{id}/peers`，提交期间复用行级 pending 锁并在成功后刷新当前详情与列表快照；离线、非 running、pure-v2 或空白输入均禁用提交。新增 HTTP helper 测试，前端 86 项测试、lint 与 typecheck 通过。
- [x] 增加任务级 peer 连接诊断：Manager 为每个任务保留最近 64 条有界记录，手动候选显示 queued/rejected，统一出站连接器实时上报 network connecting/connected/failed，覆盖 Tracker、DHT/LSD、PEX、TEX、静态与手动来源的实际 socket 尝试且不反压下载。详情 Peers 页签展示时间、来源、endpoint、状态和消息；当前 connected 表示 TCP/uTP/MSE transport 已建立，BitTorrent handshake 失败仍由既有 outbound failure 日志与任务结果记录，后续若需要可再细分握手阶段。
- [x] 在任务详情增加 Copy magnet：直接从已验证任务 identity 生成规范磁力链接；v1 使用 `urn:btih`，pure-v2 使用 BEP 52 `urn:btmh:1220`，hybrid 同时保留两种 exact topic，并附带 URL 编码显示名称。链接追加去重后的 working、无凭据 Tracker 和当前已握手 peer；因详情 API 强制脱敏路径，只有仍构成可用 endpoint 的 Tracker（如带端口 UDP）会保留，避免输出无效 HTTP origin 或泄露 passkey。未知协议或异常 identity 禁用复制，剪贴板成功或失败提供原位反馈。
- [x] 收紧 Web 公共 Tracker 设置提交：客户端在 PUT 前 trim、忽略空行、过滤暂不支持的协议并按首次出现顺序去重，与 service 持久化规则一致；所有唯一合法项均保存，运行数量由独立设置控制。400 等错误优先展示 service 的结构化 message，不再只显示状态码。
- [x] 支持 WebTorrent Tracker 与 peer transport：公共列表、service 和 Web 接受 WS/WSS；announce 保留 raw 20-byte 标识，按轮并发生成 5 个 offer，处理乱序 answer 与远端 offer，并在 interval 返回后保持后台信令连接。ordered reliable WebRTC DataChannel 适配到统一 `PeerTransport`，v1/hybrid/pure-v2 均复用既有 BitTorrent handshake、调度和 checkpoint；本地中继测试贯通双客户端 announce、offer/answer、DataChannel 与双向 BitTorrent handshake。生产 ICE 使用 host 与公共 STUN 候选，未配置 TURN 时严格 NAT 仍可能连接失败。

## 第三阶段：集中重构与性能优化

协议功能已闭环；本阶段只做可验证的结构整理和有基准依据的性能优化，不改变 wire 行为、恢复格式或 CLI 语义。

- [x] 将纯命令行参数模型与解析 helper 从 `src/main.rs` 提取到私有 `src/cli.rs`，入口文件由 824 行降至 727 行；字段和 helper 仅使用 `pub(crate)` 服务同一 binary crate，未扩大 library API。既有 12 个 CLI 测试原样通过，严格 binary/test Clippy、格式和 diff 检查通过。下一步继续拆分 `main` 的 NAT 映射编排，或先为热点路径建立基准后再选择性能改动。
- [x] 将 CLI 的 PCP→NAT-PMP→UPnP 建立回退、PCP/NAT-PMP 定时续租及三种 lease 关闭清理提取到私有 `src/port_mapping.rs`，`main.rs` 由 727 行降至 618 行；下载 future 仍由 wrapper 独占，完成或错误后才关闭映射，未改变 Ctrl-C 传播和失败只警告的语义。新增禁用映射与无映射 future 两个边界测试，14 个 binary 测试、26 个 NAT 默认测试通过，3 个真实网关探针保持 ignored；严格 Clippy、格式和 diff 检查通过。下一步先为可疑热点建立基准，避免无数据支撑的性能改写。
- [x] 建立首个 Criterion release 基准 `benches/mse_write.rs`，分别测量 1 KiB、16 KiB、64 KiB 的纯 `Rc4State::apply` 与当前 MSE 完整写成功路径等价成本；依赖仅存在于 dev/bench，关闭 plotters/rayon 默认特性。首次 50-sample 基线中，16 KiB 单次 RC4 中位约 16.878 µs / 925.76 MiB/s，完整写路径约 34.292 µs / 455.64 MiB/s，耗时约 2.03 倍；1 KiB 同样约 2.07 倍，证明写适配层的双次 RC4 推进和临时分配值得优化。下一步在保持 Pending、错误与 partial write cipher 状态正确的前提下复用加密缓冲，并用同一基准报告前后差异。
- [x] 优化并收尾 MSE 写路径：`MseEncryptedStream` 复用内部 ciphertext buffer；完整写直接提交预演后的 RC4 状态，partial write 仅无分配推进实际写入的字节数，Pending/错误仍不消耗密钥流。新增脚本化 writer 覆盖 Pending 后重试、partial write、buffer 复用和错误恢复。相同 50-sample release 基准中，16 KiB 完整写由约 34.598 µs / 451.62 MiB/s 降至 16.475 µs / 948.42 MiB/s，耗时降低约 52.4%、吞吐约 2.10 倍；64 KiB 吞吐也约为旧路径 2.01 倍，并接近纯 RC4 成本。MSE 定向单测、共享 peer lifecycle、真实 TCP 与 WebTorrent 外部互操作均通过；979 个 lib、14 个 CLI 与 45 个默认集成测试串行全部通过，共 1038 个默认测试，8 个外部实战 ignored。加密事项至此完成，下一步继续非加密模块的集中重构与性能优化。
- [x] 将纯 v2 CLI 生命周期提取到私有 `src/v2_cli.rs`：listener/uTP connector、可选 DHT runtime、torrent/magnet 准备、inbound route、Ctrl-C 竞速、NAT mapping 与资源收尾顺序原样迁移，tracker source 继续以切片借用，未扩大 library API。`main.rs` 从 618 行降至 487 行；14 个 binary 测试和 50 个 v2 定向测试通过，严格 binary/test Clippy、格式与 diff 检查通过。下一步继续从入口拆分 v1/hybrid CLI 编排或统一两条 CLI 的只读结果输出。
- [x] 将 v1/hybrid CLI 生命周期提取到私有 `src/v1_cli.rs`：无 DHT 与自建 DHT runtime 两条准备路径、MSE connector、NAT mapping、下载执行和最终统计输出原样迁移；source、下载目录、DHT 与 tracker 配置继续按值移入 prepared input，未增加共享状态或公开 API。`main.rs` 从 487 行降至 436 行；14 个 binary、5 个真实 CLI magnet、1 个 BEP 03 端到端和 10 个 hybrid 定向测试通过，严格全目标 Clippy、格式与 diff 检查通过。下一步整理入口中的 v1/v2 类型探测和通用启动配置，或为另一个可疑热点先建立基准。
- [x] 将 CLI source 探测提取到私有 `src/source.rs`，用 `CliSource::{V1Compatible,V2Torrent,V2Magnet}` 集中表达分派规则：纯 v2 magnet 保留解析后的 32-byte identity payload，纯 v2 torrent 进入 v2 生命周期，v1 与 hybrid 均进入保持 v1 swarm identity 的兼容生命周期。新增真实 v2 torrent 文件及纯 v1/v2/hybrid magnet 分类测试，原 v2 路由测试随职责迁移；`main.rs` 从 436 行降至 369 行，15 个 binary 与 5 个真实 magnet CLI 测试通过，严格全目标 Clippy、格式与 diff 检查通过。下一步整理启动参数到两个 runner 的重复网络配置，或以基准选择新的性能热点。
- [x] 用私有 owned `PeerNetworkOptions` 统一 v1/v2 runner 重复的 tracker source、NAT mapping 与 MSE 启动配置，删除两套仅所有权形式不同的结构。v1 准备阶段继续无克隆移交 tracker IP 列表，v2 在自身生命周期内借用同一列表；15 个 binary、5 个真实 magnet CLI 与 50 个 v2 定向测试通过，严格全目标 Clippy、格式与 diff 检查通过。下一步整理 DHT bootstrap/seeds 的重复配置，或为新的可疑热点建立基准。
- [x] 用私有 owned `DhtOptions` 统一 v1/v2 runner 重复的 DHT 启动逻辑：空 seeds/bootstrap 返回 `None` 且不绑定 socket；启用时只绑定一次 IPv4 UDP ephemeral socket，并原样移交 IPv6 seeds、bootstrap hosts 和固定 5 秒 query timeout。v1 的 `None` 路径仍落到原 helper 的同一底层实现，未改变 discovery 行为。新增禁用及配置保真测试；17 个 binary、5 个真实 magnet CLI 与 v2 DHT announce 定向测试通过，严格全目标 Clippy、格式与 diff 检查通过。下一步继续整理顶层运行配置，或为新的可疑热点建立基准。
- [x] 将 `CliArguments` 到运行时配置的转换、默认 DHT bootstrap 选择、下载目录/日志初始化、Ctrl-C signal 和 v1/v2 分派提取到私有 `src/app.rs`；日志 guard 保持到 fatal error 已记录后才释放，入口错误传播和进程退出语义不变。新增 bootstrap 禁用/默认/显式覆盖测试；`main.rs` 从约 370 行降至 277 行，18 个 binary、5 个真实 magnet CLI 与 BEP 03 端到端测试通过，严格全目标 Clippy、格式与 diff 检查通过。下一步将仍留在 `main.rs` 的 CLI 测试随解析职责迁入 `cli.rs`，使入口文件只保留模块声明与进程入口。
- [x] 将 `main.rs` 中 11 个 CLI 参数解析测试逐字迁入 `cli.rs` 的私有 test module，测试可直接访问同模块 parser，不再由 crate root 导入测试专用符号；其余 app、DHT、NAT 与 source 测试已各自在职责模块。18 个 binary 测试数量和断言保持不变，`main.rs` 从 277 行降至 17 行，只保留私有模块声明、参数解析和 `app::run`。严格全目标 Clippy、格式与 diff 检查通过。入口结构整理至此完成；下一步停止拆文件，先为另一个可疑热点建立基准。
- [x] 建立第二个 Criterion release 基准 `benches/peer_message.rs`，测量共享 TCP/uTP 数据面的 1 KiB、16 KiB、64 KiB `PeerMessage::Piece` encode/decode，并以 block payload 字节报告吞吐。相同 1 秒 warm-up、3 秒 measurement、50 samples 下，16 KiB encode 中位约 485.61 ns / 31.42 GiB/s，decode 约 411.36 ns / 37.09 GiB/s；64 KiB 仍约 41.88/55.35 GiB/s。当前分配和 payload copy 成本已远低于实际网络传输，不值得为亚微秒路径增加复杂度；保留基准作为回归护栏，下一步换一个有更大潜在收益的候选再测量。
- [x] 建立第三个 Criterion release 基准 `benches/piece_hash.rs`，对 256 KiB、1 MiB、4 MiB piece 比较真实 v1 SHA-1 校验与 v2 16 KiB SHA-256 leaf + Merkle reduction。相同测量参数下，1 MiB v1 中位约 475.55 µs / 2.05 GiB/s，v2 约 3.147 ms / 317.76 MiB/s，耗时约 6.6 倍；4 MiB v2 稳定约 322 MiB/s。v1 哈希不是瓶颈，v2 已接近 2.5GbE payload 上限，是后续优化候选。下一步先在 benchmark 内比较当前逐层 `collect` 与原地 Merkle reduction，只有差异显著才修改生产实现。
- [x] 完成 v2 Merkle 热点拆分：bench 内原地 reduction 对当前逐层实现只有约 0–3% 差异，证明主成本在 SHA-256 leaf 而非中间 `Vec`，因此不修改更易读的生产 Merkle 逻辑。为 `sha2 0.10.9` 启用其官方 `asm` feature 后，arm64 上 1 MiB v2 从约 3.147 ms / 317.76 MiB/s 降至 491.40 µs / 1.99 GiB/s，4 MiB 约 1.969 ms / 1.98 GiB/s，与 v1 SHA-1 的约 2.12 GiB/s 接近。在此吞吐下引入并行哈希会增加线程池、小 piece 调度和过度并行风险，当前不采用。
- [x] 建立 piece 组装 release 基准并消除完成时的第二次全 piece copy：`PieceAssembler` 预分配精确长度的连续缓冲，首次收到 block 时按 `begin` 直接写入，重复 block 仍幂等忽略；完成后 `take_assembled_piece` 将所有权移交给哈希/落盘路径。1 MiB 中位由旧实现约 59.62 µs / 16.38 GiB/s 降至 34.64 µs / 28.19 GiB/s，4 MiB 由约 444.79 µs / 8.78 GiB/s 降至 143.59 µs / 27.21 GiB/s。正常、重复、未完成和只能 take 一次均有回归覆盖。
- [x] 完成 peer 读取缓冲分析：Tokio `read_buf` 面对空 `Vec` 会从小容量逐步扩容，而生产流量最常见帧是 `4-byte length + 9-byte Piece header + 16 KiB block`。`PeerSession` 现在一次预留 16,397 bytes，但以 `max_message_length + 4` 为上限；小消息限制不会过度分配，大 bitfield/扩展帧仍按需增长。容量边界有直接单测，wire 解析与限制语义不变。
- [x] 完成本轮性能分析收尾：四组 Criterion 基准统一复跑，MSE、Piece codec、v1/v2 哈希和 piece 组装均有可重复护栏；BEP 03 真实 loopback 下载及 50 个 v2 定向测试通过。完整串行回归为 981 个 lib、18 个 CLI 和 45 个默认集成测试，共 1044 个通过、8 个外部实战 ignored。首轮中 magnet resume 用例超时，单独复跑和第二轮完整回归均通过，与本轮数据路径改动无稳定关联。性能事项至此闭环；多 peer 并行、rarest-first 和 endgame 作为会改变调度行为的后续功能，不混入本轮等价优化。

- [x] Web 页面改为紧凑管理后台：移除顶部宣传标题与底部功能介绍，采用深色侧栏、浅色面板、连续任务行；首屏展示添加入口和任务，服务设置移至下方，保留窄屏导航。78 个前端测试、lint、typecheck 与生产 build 通过。
- [x] Web 管理台拆成三个独立页面：`/` 只展示 Torrent 添加与列表，`/discovery` 展示 DHT catalogue/collector，`/settings` 展示 service 健康与公共 Tracker 设置；桌面侧栏和移动导航改为页面链接并标记当前页，登录保护继续包裹全部页面。前端 100 项测试、lint、typecheck 与生产 build 通过。
- [x] 公开 Tracker 发现从首个非空响应竞速改为多响应聚合：最多 16 个并发、19 秒内部预算、4096 个去重候选，保留预算结束前已完成响应。公开 v1/hybrid 的首次发现与公开任务补充发现使用该路径，metadata magnet 竞速保持不变。 2026-10-01 后续改为每个成功响应即时投递有界小批次，整轮仍继续聚合，见[公共 Tracker 流式投递](public-tracker-pipeline-2026-10-01.md)。按 peer ID 或 BEP 24 external ip 加 announce 端口过滤明确自身候选，保留同 NAT 其他端口。peer 连接及 Tracker 竞速取消后收尾诊断状态，service 初始化协议日志以暴露连接和握手失败原因。
- [x] Debian qBittorrent 对照发现 Fast Extension 在连续 Unchoke 后重复发送在途 Request，首个 2 MiB 分片落盘后迟到的重复 Piece 导致断线；新增 wire 回归复现并修复 Fast 会话恢复逻辑，Unchoke 不再重发仍等待 Piece/Reject 的请求，非 Fast 重发策略不变。
- [x] 完善任务 Tracker/发现信息：TrackerManager 为 torrent、公共、TEX 与本地 Tracker 保存本次生命周期的 tier、请求状态、最近响应的 `complete/incomplete/downloaded`、返回 endpoint 数和下次 announce 时间，失败信息继续脱敏；service 详情透传并在 Web Trackers 页签与 DHT/PeX/LSD/TEX 的真实配置状态一起展示。Seeds/Leechers 明确表示 Tracker 的完整/未完整 swarm 估算，Returned 才是最近 announce 返回的 endpoint 数，缺失统计显示未知而不是零。

### DHT / uTP 共用 UDP 端口

- [x] 新增单接收 owner 的 UDP 分发入口，DHT 字典数据报交给 KRPC 校验，uTP 校验 wire packet 后交给既有 session demux；每协议 256 项有界队列，满队列不阻塞另一协议。
- [x] Manager 使用 DHT 实际绑定地址和端口建立 TCP listener，并复用对应 IPv4/IPv6 UDP 入口运行 uTP；无 DHT runtime 的独立 uTP 路径继续可用。`--dht-listen 0.0.0.0:6881` 可让 service 的默认 peer listener 使用 TCP/UDP 6881；端口 0 则使用系统为 DHT 分配的实际端口。
- [x] 本地回归覆盖 DHT/uTP 同时交互、IPv6 共用、DHT 停止后 uTP 继续传输、队列背压隔离及最后消费者释放端口。UDP Tracker 仍使用独立客户端 socket。

- [x] 独立集成测试 `tests/udp_port_sharing_test.rs` 以公开 Manager API 和 pure-v2 runner 对照 IPv4/IPv6 的共享与分离 UDP 端口：每项真实 uTP 下载 64 KiB，在 block 请求间交错 KRPC ping 并核对响应源地址，完全停止 DHT 后继续提交最后一个 block，校验 verified 状态、payload 内容及两种模式的端口释放差异。4 项全部通过；运行命令为 `cargo test --test udp_port_sharing_test`，无需公网或 LSD 组播。

- [x] DHT bootstrap 分阶段诊断：保留 DNS、入口查询和迭代的结果与耗时，整体超时保留部分进展；service/Web 将本次 bootstrap、worker 错误和当前路由证据分离。路由状态由 actor 同一快照提供 IPv4/IPv6 good 节点总数与保留节点最近响应时间，原 20 秒预算和五分钟重试周期不变。
- 验证：完整串行 `cargo test -- --test-threads=1` 共 1457 项通过、8 项外部环境测试 ignored；前端 80 项测试、lint、typecheck、生产 build、全目标严格 Clippy、格式与 diff 检查通过。首轮默认并行回归有 9 项失败，其中 6 项明确为端口占用，另有错误断言和 metadata 等待超时；这些用例在完整串行回归中全部通过，并行端口竞争尚未修复。

- [x] 修复普通 peer 启动只检查 TCP 候选端口、同号 UDP 占用便直接失败的问题：独立 prepare 与无 DHT Manager 成对预留 TCP/UDP，失败同步释放未交给 actor 的 socket 后继续回退；随机端口最多尝试 8 次，DHT 固定共享端口保持原约束。新增 IPv4/IPv6 UDP 占用回退、失败释放 TCP、错误地址及 16 组并发成对绑定回归。
- 此修复仅针对默认同号端口策略；显式传入 TCP/uTP 服务仍允许不同端口，新增真实 prepare 回归确认地址原样保留。4 项端口回归、全目标严格 Clippy、格式与 diff 检查通过。最终完整默认并行 `cargo test --no-fail-fast` 为 1460 通过、1 失败、8 ignored：原端口占用失败消失，剩余 `cli_downloads_magnet_file_from_ipv6_dht_peer` 为 peer cache 断言失败，单独复跑通过，尚未修复。

- [x] 修复 IPv6 DHT/HTTP Tracker CLI 集成测试过早强杀子进程的竞态：10 秒整体等待内同时核对 payload 与原有 peer cache 条件，保留结束后的全部断言；超时输出缓存原文/读取错误与 payload 就绪状态，并用 kill_on_drop 清理失败路径的子进程。仅修改测试同步，不改生产下载或缓存逻辑。
- 本次验证：两个 IPv6 定向用例通过；完整默认并行 `cargo test --no-fail-fast` 共 1461 通过、0 失败、8 项外部环境测试 ignored，包含全部 5 项 magnet CLI 用例。全目标严格 Clippy、格式与 diff 检查通过。

- [x] 成功 peer 保存移到 outbound session 交付前；record_successful_peer 内部负责 1 秒超时，覆盖锁等待与写入，交付层只等待保存结果；失败或超时只 warning，不阻断下载。shutdown 后不再交付并有界等待保存收尾。获得缓存锁后的写入由独立任务持锁至完成，避免超时取消造成迟到 rename 覆盖新缓存。覆盖保存先于交付、真实文件系统失败仍交付、超时、预先 shutdown 和保存期间 shutdown。
- 验证：完整默认并行回归 1465 通过、0 失败、8 ignored；随后将 PEX fixture 的固定 50ms 等待替换为收到 Interested 后再停止，最终 lifecycle 42 项定向回归通过；缓存相关 25 项测试、全目标严格 Clippy、格式和 diff 检查通过。
- 保存超时归属调整验证：record_successful_peer 内部超时测试通过；lifecycle 42 项通过；完整默认回归 1466 通过、0 失败、8 ignored，全目标严格 Clippy、格式及 diff 检查通过。


2026-09-13 新 Ubuntu torrent 同步公网对照已完成（详见 `docs/simultaneous-download-analysis-2026-09-13.md`）：相同 34 Tracker、20 连接上限、空目录，180 秒 qBittorrent 5710 片、rbittorrent 659 片；收尾后独立 SHA-1 分别 5765/672 片通过。发现空 PEX 与零端口候选会使 rbittorrent 直接结束 session，包含 qBittorrent 实际下载约 457 MiB 的相同 seed；此为待修复问题，不能标记已完成。256 KiB piece 受每 session 单 active_download 限制，128 请求窗口实际只能填入 16 个 block，跨 piece 预取是后续独立步骤。实验服务已恢复，未修改二进制。

### 并发 checkpoint 合并（2026-09-13）

- 前轮公网连接、PEX 与紧凑 JSON 等全部已有修改已提交为 `8f50ff7`（`codex/dht-discovery`）。
- 后续独立步骤：v1/hybrid 将同一管理器中已排队的快照按 torrent 合并，最多 64 个；不添加 debounce，不启动后台写入任务，所有调用者仍等 manifest/sidecar 完成可靠保存。
- 已覆盖旧快照合并、确认后不重复写、取消恢复、错误传播和队列容量；完整 lib 1379 passed / 3 ignored，service 78 passed，文件管理 83 passed，checkpoint 13 passed，严格 Clippy 通过。
- 基准与 Debian 实战结果见 [并发 checkpoint 分析](checkpoint-batching-2026-09-13.md)。本步骤不改变每 session 单 active_download，也未实现静态元数据分离。
- Debian 20 并发 checkpoint 从 1895.3 ms 降至 180.8 ms；180 秒公网有效完成 470 MiB，收尾 1884 个标记分片逐片复验全部正确。同期开新目录串行 qBittorrent 为 1269.75 MiB，仍约快 2.7 倍。
- 优化版已部署，service active、health 正常，构建/安装/运行进程 SHA-256 一致；回滚目录 `backup-batchcheck.sqlmmf4r`。新优化尚未再次提交。

### 普通 torrent 共享 DHT 发现补全（2026-09-13）

- [x] 修复公开普通 v1/hybrid `.torrent` 没有 metainfo nodes 时未查询共享 DHT 的入口缺口；后台查询不阻塞 prepare，每轮完成后 60 秒重试，覆盖共享节点冷 bootstrap 和 swarm 变化。候选复用原有过滤、缓存、队列与连接退避，private 与 magnet metadata 隐私边界不变。
- [x] 合并发现队列在下游关闭后释放闲置上游，取消当前下载的 DHT 查询/间隔等待，保留其他共享节点使用者。
- [x] 先失败后通过的回归覆盖 raw info hash、token announce、候选交付、重复查询及闲置来源取消；runner 53 项通过，完整默认和集成测试 1555 passed / 8 ignored。
- 现场根因与最新部署结果见 [普通 torrent DHT 恢复报告](public-torrent-dht-recovery-2026-09-13.md)。本步不宣称已解决所有公网连接超时或已追平 qBittorrent；自适应请求窗口、代理与 uTP 性能仍是独立课题。

- [x] 本步严格 Clippy、fmt、diff 检查通过；Debian DHT-only Ubuntu 旧版 0 peer/0片，新版采样峰值7 peers、末次132片，停止后147片全部独立SHA-1和冷恢复通过。修复版已部署，API/Web均active且HTTP健康；正式 `cd56…5394c` 由0片推进至至少3片，其他任务不保证供数。
- 最终正式现场复查：两个原零片任务 `cd56…5394c`、`cd5f…8005` 均达到5片；API/Web及健康检查正常。

### BEP 10 非规范键顺序接收兼容（2026-09-13）

- [x] 现场乱序 m 映射回归先失败后通过；仅扩展握手五个读取入口放宽字典键顺序，重复 key、畸形内容和严格 metainfo/hash 校验保留。
- [x] 本地 wire 贯通握手、库存、Unchoke、Request、Piece 哈希落盘；完整测试 1558 passed / 8 ignored，严格 Clippy、fmt、diff 通过。
- 真实生产库探针已解析原失败端点的扩展握手，随后因远端 Interested → Bitfield 顺序触发现有检查；尚未证明该端点供数，初始化消息顺序兼容作为独立后续步骤。详见 [扩展握手兼容报告](extension-handshake-compatibility-2026-09-13.md)。

本步 Debian 隔离 DHT-only Ubuntu 120 秒测试峰值 4 peers，最后运行态采样 9 片，停止后 11 片独立 SHA-1 与冷恢复通过；这不构成吞吐改善结论。当前部署 SHA-256 `05d7ca7acf97f69d6e434a05656b7b1923b243bdc322aace830cf3540eeae7ff`，新备份 `backup-extension-txxhyx9v`，API/Web active、健康检查正常、Web 200。现场目标 peer 的下一处 Bitfield 顺序兼容仍待独立测试设计，本步不声称其已恢复供数。

### 2026-09-13 继续排查 peer 连接及供数中断

非 Fast Bitfield 允许有限控制消息前置，库存/数据开始后仍禁止重新声明。真实 peer 已能解析完整库存，但保持 choke 后主动关闭，不能宣称其必定供数。进一步用本地真实 uTP fixture 复现发送等待与 FIN 竞态导致尾部接收数据丢失；顺序和乱序 FIN 均先交付 DATA，再 EOF，复用有界关闭路由清理，保留 RESET 语义。最终验收及部署记录见 `docs/peer-connection-final-repair-2026-09-13.md`。

最终完整测试 1561 passed / 8 ignored、严格 Clippy 通过；Debian SHA-256 `df321b50914f482b1557c687cf69da4e20332906ce395d3d88c7a5501140ac52` 已部署。180 秒隔离 DHT-only 下载峰值 7 peers，停止后 204 片独立哈希及冷恢复通过。新备份 `backup-peer-complete-44tjqpag` 保留部署前二进制、checkpoint 及引用元数据；API/Web 均 active，健康检查正常、Web 200。

正式观察继续发现两个 Fast peer 先 Interested 后 Have All，旧 Fast 初始检查仍拒绝，因此继续补测试修复该分支。控制消息前置兼容最终同时覆盖 Fast/非 Fast，但首次库存唯一性、发送顺序及 Fast 请求账本不放宽；这一步的最终测试和部署结果见同一报告末尾，不能沿用上一中间版本验收。

后续真实供数会话又暴露 FIN payload 被错误拒绝，已补顺序/乱序/重复与窗口计数及真实 stream 测试；公开普通 torrent 不加载已持久化 peer 缓存的启动缺口也已补测试修复，缓存走普通有界退避队列，private 不加载。最终试验不再依赖本地 Tracker fixture；结果以报告末尾的最后构建与正式观察为准。

最终验收：1566 passed / 8 ignored、严格 Clippy 通过。无 Tracker 的缓存启动公网测试峰值 19 peers，停止后 1259 片独立哈希和冷恢复通过，七类目标协议错误为 0。Debian 当前部署 SHA-256 `8e20125e2a6cb177ad688e0828aac3ffdc8de604c690bcfca6a91604d52a1ac0`，新备份 `backup-peer-final-k0ir7l8i`，API/Web active、health=ok、Web 200。正式内容、恢复状态和原 qBittorrent 保留。

### 2026-09-14 缓存身份过期修复及最终部署

旧缓存 peer ID 不再约束当前 endpoint 的握手，磁盘历史身份、Tracker 当次身份和显式 peer 校验保留。测试先失败后通过；完整测试 1566 passed / 8 ignored、严格 Clippy 通过。无 Tracker 且注入合成旧 ID 的 90 秒公网测试峰值 13 peers，556 片独立哈希和冷恢复通过，旧 ID 握手失配为 0。停止阶段同一零供数会话有 FIN 诊断，详见报告，未把它写成下载中断根因。

Debian 当前部署 SHA-256 `6aafa9f03ba2cf5c8e6651b68a9a6bbb23ef5681e87c13b42b842e298a7fa9c6`；备份 `backup-peer-accepted-8pwx68lm`，API/Web active、health=ok、Web 200。上述先前 SHA 均为中间版本，最终正式观察结果见 [完整报告](peer-connection-final-repair-2026-09-13.md)。

最终正式 300 秒观察：两个未完成任务分别 2450→2888/5337 与 145→151/1484，八类目标协议错误为零；进程未重启，API/Web active、health=ok、Web 200。公网 reset/截断帧仍可发生，不代表保证所有 peer 供数。

### 2026-09-14 新任务 Port 前置兼容

新任务 cc50…2cd2 能发现 300+ 候选，但 203.0.113.41:23222 的 Port→扩展握手→Bitfield 被首次库存检查拒绝。仅扩展接收端首次库存允许的前置消息，保留 Port 验证与重复库存拒绝；194 项会话测试通过。大任务由用户手动停止，保持停止，不作为故障恢复。验收与持续监控见 [报告](dht-port-preamble-2026-09-14.md)。

本步完整回归 1567 passed / 8 ignored、严格 Clippy 通过。已部署 SHA-256 `93ec79e4697a5e4d081aa2968af3ac9727c110d04a5887c739aecdb05ffdfdc6`；Port 前置真实探针通过。正式 5 分钟两目标任务仍为 0/1439 与 174/1484，不能称为供数恢复；服务正常，大任务手动停止保持，持续监控已启用。

### 2026-09-14 用户授权并行 qB 对照

同一 cc50…2cd2 任务并行 240 秒：qB 5.2.1/libtorrent 2.0.12 从零完成 2 片（1 MiB，独立哈希通过），rb 从 34→41 片（新增 3.5 MiB），两者均出现供数停滞。两个实例实际均无 peer proxy；非公平速度基准。发现同一 BitComet supplier 曾触发 rb 整片哈希失败，需独立验证坏数据/部分缓存/组装路径，不能先认定根因。临时实例已移除，原实例及正式服务保留，详见 [并行对照报告](qb-parallel-comparison-2026-09-14.md)。


### 2026-09-14 发现来源详情与实时速度

DHT、PeX、LSD、TEX 已接入任务级真实观测并排在普通 Tracker 前面；空结果、尚无事件与禁用分别显示，TEX 的 Tracker 数不混作 peer 数。接收有效新 block 和上传写出后即时计入有界滚动窗口，页面每秒刷新，完成进度仍只来自 verified pieces。仅展开的活跃详情持续轮询，请求串行且可取消。

先补充来源生命周期、实际半片 wire 传输和轮询回归，再完成实现。Rust 1573 passed / 8 ignored、Web 109 tests、严格 Clippy、格式及 Web lint/typecheck/build 通过。Debian 隔离 90 秒下载停止后 1020 片独立 SHA-1 与冷恢复一致，DHT 返回 25 个候选，完整片数不变时仍有非零速度样本。详见 [验收报告](discovery-detail-realtime-rates-2026-09-14.md)。


### 2026-09-14 采集数据库重复同步脚本

按用户选择，实现源 203.0.113.10 完整覆盖 Debian 采集数据库的脚本；默认只读预演，显式 apply 才备份并替换。SQLite 在线快照、传输校验、排他锁、原子替换、服务恢复与失败回滚均已实现，9 项离线测试及两端真实预演通过。本次未执行生产覆盖。使用方法及边界见 [同步指南](sync-discovery.md)。

同步工具增加当前目录快照和 `--local-only`，保留本地旧副本备份；11 项离线测试通过。数据库副本与备份忽略入 Git。

获取 Debian 当前库的本地副本可用 `python3 tools/sync-discovery.py --from-debian --apply`，通过局域网只读快照、不停止 Debian；不可把此副本说成已完成公网→Debian 覆盖。12 项同步工具测试通过，37,097,472 字节本地实拷校验通过。

同步工具支持在 Debian 上 `--target-local` 直接拉取公网源；固定源读取视图避免持续写入导致 backup 重启，随后 XZ 压缩、最多 8 路读取同一固定文件，重组必须校验字节数和源 SHA-256。15 项定向测试通过；禁止将旧 Debian 库的本地复制冒充公网同步。

2026-09-15 已实际完成公网采集库→Debian 全量覆盖及当前项目目录副本：217,198,592 字节，源/安装前候选/本地快照 SHA-256 `233c48c19dd634a6ee79a947f8904f81c771a844ffa9b7a399942b7fc7039a6d`。Debian ready 545→2484，完整性及 API/Web 健康通过；备份及详细验证见 `docs/sync-discovery.md`，先前未覆盖声明已是历史状态。

### 2026-09-15 Peer 发现延迟优化

逐项处理 DHT 即时投递、IPv4/IPv6 三路滑窗、共享路由缓存恢复与首次空查询就绪补查，以及近期成功 peer 缓存优先。保留 BEP 5 token、private、Stop、统一 endpoint 候选和退避边界；仅减少本地等待，不将连接成功等同于远端供数。定向回归及最终验收见 [报告](peer-discovery-latency-2026-09-15.md)。

完整 Rust 回归 1583 passed / 8 ignored，严格 Clippy、格式及 diff 检查通过。补齐旧采集测试对 ready-only 列表的断言，不改回过滤逻辑。本轮尚未提交或部署，未改动生产任务状态；公网速度提升仍需部署后独立对照。


2026-09-19 Web 导航兼容：用户报告左侧 Discovery 点击不切换；三个控制台入口及品牌链接改为原生 a 文档导航，避开客户端路由，切换会重新加载页面。lint/typecheck/build 和 test:production 通过，已备份并部署 Debian Web，下载服务 PID 910113 未变。页面/RSC/静态资源原先均 HTTP 200，未证明框架内部根因；浏览器工具超时/空白，实际点击验收未完成。见 `docs/web-navigation-2026-09-19.md`。

2026-09-20 DHT 配置与采集器解耦：服务层初始化同一 SharedDhtPool 并传给下载 Manager 与 Collector；手动节点入口 /api/v1/dht/nodes（旧 discovery/nodes 兼容）独立持有惰性 lease，添加后直到服务关闭才释放，不启动采集。4 路验证并发、原 endpoint/DNS/find_node 校验保持；Collector Stop/选项变更不销毁手动 DHT lease。Web 独立 DHT settings 同时位于 Settings 与 Discovery，不受目录轮询/采集状态禁用。节点不保存为静态 bootstrap；验证与部署见 docs/dht-independent-settings-2026-09-20.md。

2026-09-20 采集目录两天过期：未获得 raw metadata 的 pending/fetching/retry_wait 按 first_seen 满 48 小时删除，last_seen 更新不延期；ready 和 private excluded 标记保留。每批最多 5000 条，积压每秒续批、空闲每分钟检查；删除别名、取消对应在途 job 与内存 peer，迟到结果不重建无主别名。旧 failedRetentionDays 字段兼容接受但规范为 2，不再允许无限保留。Collector 与 worker 共用一个 DiscoveryStore 连接，写事务用 Immediate，领取/过期/别名反查专用索引；无配额时不扫描全库统计 raw bytes。此段替代旧“仅显式保留天数清理 retry_wait”的限制。见 docs/oracle-discovery-retention-2026-09-20.md。

### 2026-09-23 Web 独立部署与后台切换

- Web 运行期 `RBITTORRENT_BACKENDS` 白名单，开发/生产统一代理；未设置保持本机默认。
- 登录前可切换后台，标签页独立选择，整页刷新隔离旧界面；地址身份隔离 Bearer 会话，代理双向剔除 Cookie。
- 配置、部署、验证与边界见 [web-backend-deployment.md](web-backend-deployment.md)。不涉及 Rust 下载协议变更，尚未部署。
- 后台选择进一步改为 localStorage 持久保存，关闭浏览器/重启可恢复；保留页面运行期目标隔离及登录令牌有效期。
- Debian 已部署本步 Web，API PID 774 未变；浏览器确认登录前选择入口，线上健康/认证通过，备份和验收边界见部署说明。
- 页面 Add backend service 已支持经默认后台认证后保存服务器目录，Web/系统重启可恢复；Debian 前后端已部署。后端 1567e31 冷启动找回五任务并选择四个非手动暂停自动恢复，原生恢复回归通过。详情与限制见 web-backend-deployment.md。
- Oracle 同步部署后端 1567e31 并启用用户指定的持久化认证；10,439 条 ready 元数据哈希与采集配置保留，健康/登录/401 验证通过，HTTP 仍仅本机监听。见 oracle-recovery-auth-2026-09-23.md。
- 后台不可达 UI 已修复并部署 Debian Web：首次连接失败明确提示，不进入工作区；运行中断连保留组件状态并隐藏操作区，支持切换、手动重试及自动恢复。138 tests 与生产断连回归通过。
- Oracle 公网 API 按授权放行 TCP 3000，并修复认证开启后的远程 Host 421；Debian 已实测 http://203.0.113.10:3000 可达，认证保留。36 项服务路由回归与严格 Clippy 通过。

### 2026-09-26 惰性 DHT 池端口复用

SharedDhtPool 现在沿用直接 runtime 的共享 UDP 入口，默认 TCP/uTP 与 DHT 共用实际端口；listener 租约保证采集器停止后连接继续工作。固定端口失败不回退，最后消费者释放端口。2 项生命周期和 6 项真实协议集成回归通过，完整 1717 passed / 9 ignored、严格 Clippy 通过。原理、部署及验收边界见 [记录](shared-dht-peer-port-2026-09-26.md)。

本步已部署 Debian（共享端口 16881）和 Oracle（共享端口 6881），实际 2/3 个任务、进度、暂停记录和认证保留；Oracle 原 13,948 条 ready 哈希全部保留。公网同一 UDP 6881 的 DHT/uTP 验收通过；用户追加授权后 Oracle TCP 6881 已放行并持久化，Debian 公网连接和目标 torrent 握手通过；不将端口/握手成功视为实际供数。

### 2026-09-26 Web peer 连接明细

按连接展示客户端、协议/方向、对端库存进度、上下行累计和五秒加权速度、连接时长、状态标志；支持排序、筛选与展开双方 choke/interest。学习重点是区分对端声明、有效 block、整片校验和连接生命周期，未知字段不伪造。2919bdf 已部署 Debian API/Web 与 Oracle API，2/4 任务状态保留，Oracle 真实连接字段已验证；实现、验证与边界见 [记录](web-peer-details-2026-09-26.md)。

### 2026-09-26 Discovery 搜索恢复

为 ready 目录建立搜索/排序覆盖索引，避免工作队列索引回表扫描；前端按请求身份隔离旧结果，搜索失败明确报告、取消过时请求、搜索结果停止自动重排。保持点击/回车提交。89b5734 已部署 Debian API/Web 与 Oracle API，任务和采集数据保持；Oracle 真实空查询及 hash/零匹配查询恢复。证据与验证见 [记录](discovery-search-2026-09-26.md)。
