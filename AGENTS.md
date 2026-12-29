# rbittorrent 协作指南

2026-11-23 Oracle API v0.4.5（ddf4ee6）发布完成，在线 dirty=false；修复停止时候选 sender 所有权死锁及路由入站握手取消/期限。原停止卡住任务现 stopped/user_stopped、871/871，9 项自动恢复 9/9 零失败；10 任务/配置/进度保留，切换前 67157 条 ready 原始哈希全保留（最终 67166），正式 158 文件进度字段和稳定性通过。候选 71 项及跨文件样本通过；首轮旧进程 90 秒超时后工具自动回滚记录保留，第二轮 4.501 秒正常停止后切换成功。Debian API/Web 未改，未推送。见[发布记录](docs/deployment-0.4.5-2026-11-23.md)。

2026-11-01 文件进度 v0.4.4（19f310f）已部署 Debian API/Web 与 Oracle API，在线 dirty=false。两机候选各 71 项和跨文件片重验样本通过，Web 331/类型检查/lint/构建/生产代理 1 通过；Debian 1 个手动暂停任务及配置保留，正式密码仍不可用，以空持久恢复计划验收。Oracle ready 11/11 零失败、11 任务/配置/进度保留，43063 条原有 ready 哈希全保留（最终 43065）；正式登录验证 153 个文件进度字段。Web 双后台复验及 88 文件产物比对通过；版本同步误改的开发依赖锁文件标注已单独以 3775fbc 修正，实际包内容与编译产物不变、v0.4.4 标签不移动。构建及回执在 Debian work/rbittorrent-files-20261101；未推送。见[部署记录](docs/deployment-0.4.4-2026-11-01.md)。

2026-10-31 Oracle API v0.4.3（34d5ee4）发布完成，在线 dirty=false；本机候选 71 项、正式 startup ready 11/11 零失败、11 任务及配置/进度保全通过，发布前 43052 条 ready 原始哈希全保留（最终 43055）。真实统计返回有效 0，匿名 401/稳定性通过。Debian 新地址 192.0.2.214，Web 仍 v0.4.3、API 仍 v0.4.0；保留前轮审计索引问题、启动超时及程序回滚记录，未覆盖任务数据、未推送。见[发布记录](docs/oracle-deployment-0.4.3-2026-10-31.md)。

2026-10-31 发现列表取消自动轮询，增加保留搜索条件和页码的刷新按钮。Web v0.4.3（34d5ee4）已更新 Debian；本地 Web 330/类型检查/lint/构建/生产代理 1，Debian 候选及正式 Web 身份/代理/稳定性检查通过，API v0.4.0 PID 未变。正式登录后浏览器交互未验收。见[更新记录](docs/deployment-0.4.3-2026-10-31.md)。

2026-10-30 发现首页列表/发现状态自动读取和失败重试从 5 秒改为上一轮完成后等待 30 秒；手动搜索即时、搜索结果及非首页不轮询的规则保持。Web v0.4.2（9d5a624）已更新 Debian，API 保持 v0.4.0 且 PID 未变；Web 330/类型检查/lint/构建/生产代理 1、候选及正式 Web 身份/代理/稳定性检查通过。见[更新记录](docs/deployment-0.4.2-2026-10-30.md)。

2026-10-30 发现详情改为对应列表项下方展开，加载提示跟随所选条目，切换隐藏旧详情；Web v0.4.1（6856cf9）已更新 Debian，API 保持 v0.4.0 且 PID 未变。Web 330/类型检查/lint/生产构建/生产代理 1、多条目隔离浏览器展开/切换/关闭及正式 Web 身份/代理/稳定性检查通过，正式密码限制沿用上次记录。见[更新记录](docs/deployment-0.4.1-2026-10-30.md)。

2026-10-30 已将 v0.4.0（97e9525）部署 Debian API/Web，在线身份一致且 dirty=false；原 1 个任务完整 JSON、空 pending、2484 条 ready 元数据原始哈希及配置保留。Debian native release、Web 330、65+42 项隔离候选验收、合成数据真实浏览器和 Web 双后台通过；真实 3 条发现样本得到 1 个有效 0、2 个未知。用户授权后已有环境密码仍返回 401，未改认证，不声称正式登录后验收。构建位于用户指定 `/data/repository/user/work/rbittorrent-tracker-stats-20261029`；Oracle 仍 v0.3.1。详见[部署记录](docs/deployment-0.4.0-2026-10-30.md)。

2026-10-29 发现详情 Tracker 统计完成（0.4.0）：HTTP/UDP 只读 scrape，按需显示最高报告做种数、同来源下载中 peer 数、脱敏来源与查询时间，未知与 0 区分；验证公开元数据并遵守公共 Tracker 开关，16 endpoint/4 并发/3 秒端点/约 6 秒轮次，全进程 2 轮，成功/失败缓存 300/60 秒、最多 256 项。无发现数据库迁移，未实现 DHT scrape。新增 Rust 11 项，完整 Rust 2087 通过/10 忽略、全目标严格 Clippy、改动格式、Web 330/生产 1/类型检查/lint/构建通过。详见[说明](docs/discovery-tracker-stats.md)；Debian 部署另行记录。

2026-10-15 已将 v0.3.1（60e6bc7）部署 Debian API/Web 与 Oracle API，在线版本/提交/dirty=false 一致；两机候选各 65 项及最终 Web 双后台验收通过。Oracle ready 10/10、0 失败，Debian 唯一手动暂停任务保留（空持久恢复计划，非正式登录验收）。数据/配置/限速保留，按用户要求无备份。见[部署记录](docs/deployment-0.3.1-2026-10-15.md)。

2026-10-14 前端进度修复：任务列表/详情/总览统一保留最多两位小数，剩余字节大于 0 时最高 99.99%，仅无剩余时显示 100%；空任务原有完成状态判定保持。任务行新增剩余字节提示，避免总量格式化后看似相等。以 909a 最后缺片及极小剩余量回归；Web 326、生产模式 1、类型检查/lint/构建通过。未部署。

2026-10-14 uTP 越窗恢复完成：参考 libtorrent/rqbit，仅 Connected 无 FIN 的明确超窗 DATA 丢弃并回当前 ACK/SACK，不扩容、不推进接收 ACK；反向合法 ACK 保留，无新确认字节不伪造进展。公共批次发送采用绝对重传期限，持续来包不延后重传。失败会话摘要新增上传量/待请求/双方 choke 与 interest。6 项新回归、uTP 149、完整 Rust 2076 通过/10 忽略、全目标严格 Clippy 和改动格式通过。Oracle 909a 仅缺最后一片；已观察到超时/停滞，但不是已证实的越窗受害任务，上传中断原因尚不确定。见[修复与诊断](docs/utp-receive-window-recovery-2026-10-14.md)。未部署。

2026-10-14 已按 v0.3.0（69d4612）部署 Debian API/Web 与 Oracle API，在线 version/commit/dirty=false 一致；两机候选各 65 项、最终健康/认证边界/Web 双后台通过。Oracle startup ready 10/10、0 失败；Debian 唯一手动暂停任务保留，以空持久恢复计划验收，未冒充正式登录验证。按用户要求不新增备份，保留数据/配置/端口，未运行 Oracle 性能探针。见[部署记录](docs/deployment-0.3.0-2026-10-14.md)。

2026-10-13 全局传输限速已完成（0.3.0）：进程级上下行独立额度，CLI KiB/s、API 持久整数 bytes/s 与 Web Settings 共用；0 不限速，旧文件默认 0、旧 PUT 省略字段保留当前值，成功保存后才应用。仅修改限速不停止/重启任务，Tracker 变更仍走原收尾流程。每方向共享 16 KiB 突发，在途数据及 HTTP/TCP 缓冲可造成瞬时超额，不承诺网卡精确整形；控制消息不计入 payload 限速。完整 Rust 2070 通过 / 10 忽略；Web 324 与生产回归 1 通过，全目标严格 Clippy、18 个改动 Rust 文件格式、Web 类型检查/静态检查/构建和版本一致性通过。未推送部署。见[用法与边界](docs/transfer-limits.md)。

2026-10-05 新增统一版本管理：VERSION 0.2.0 与 Rust/Web 清单同步，构建冻结 version/commit/dirty；CLI --version/--version-json、API /api/v1/version 和 Web /version.json 分别报告自身身份。后续部署使用不可移动的 vMAJOR.MINOR.PATCH 标签、发布源码包及产物 SHA-256，分别核对 API/Web 在线身份；旧部署不能据新仓库版本追认升级。发布工具提供 check/archive/compare，说明见[版本管理](docs/versioning.md)。本轮不推送、不部署。

2026-10-05 准备与写入边界四项完成：PreparationResources 随 owned 准备结果交接，注册 token 防止迟到清理误删；StartupAttempt 集中启动、取消与运行交接；下载运行时使用同步窄接口；PayloadWritePlan 捕获单片写入信息，避免完整运行快照复制。旧公开 API、协议/ACK/持久化顺序保持，兼容 receiver 生命周期限制仍保留。新增 17 项测试；完整 Rust 2035 通过 / 10 忽略，诊断存储 169 通过。全目标编译、默认和诊断配置严格 Clippy、22 个改动源码格式检查通过。旧诊断内容保留，未推送部署。见[架构验收](docs/resource-boundaries-architecture-2026-10-05.md)。

2026-10-05 下载运行所有权四项完成：共享状态迁至 download_runtime，PieceCompletion 集中 payload/checkpoint 协调，DiscoveryPipeline 持有转发与合流任务，TaskExecution/TaskOperations 封装任务状态与操作身份。旧公开路径、ACK与停止顺序保持；forwarder新增全组1秒合作退出+1秒取消回收预算，receiver兼容supervisor仍不能由调用者直接join。新增15测试；干净候选完整Rust2018/10忽略、诊断存储162及双配置严格Clippy通过；首轮端口冲突和最终串行复验记录保留。旧诊断内容保留，未推送部署。见[架构验收](docs/download-ownership-architecture-2026-10-05.md)。

2026-10-05 已将固定提交4110ba5部署Debian API/Web及Oracle API；原生release Rust1912通过/5忽略、Web302及生产模式1、两机最终候选各45项隔离检查通过。任务/进度/暂停/认证配置保留；Oracle startup9/9完成零失败，原15985条ready哈希全保留。Debian正式密码不可用，以1个全手停任务证明空恢复计划，不声称正式登录/startup API验收。双机健康与匿名401、进程指纹、零重启及Web双后台通过；备份与边界见[部署记录](docs/architecture-deployment-2026-10-05.md)。未提交恢复诊断内容未部署，未推送。

2026-10-05 运行边界四项完成：TaskManager内部runtime窄口、owned查询快照与锁外DTO、专用checkpoint模型、来源显式的discovery_ingress；公开入口/旧保存格式/ACK/取消与来源策略保持。新增14项测试，完整Rust 2007/10忽略，诊断存储166/example8及双配置严格Clippy通过；20文件格式通过、133原公开函数声明保持。原诊断内容保留且不纳入本轮提交，未推送部署。见[架构验收](docs/runtime-boundaries-architecture-2026-10-05.md)。

2026-10-04 peer 会话四项职责拆分完成：DownloadRequestState 集中请求账本/窗口/snub/retry，PieceSelection 集中同步选片/预取，session 内部 scheduler/metadata_fetch 分离编排；旧公开入口、写后记账、Fast迟到响应、claims与4MiB预算、退出顺序和日志target保持。新增12项测试，Peer 463、完整Rust 1993/10忽略、严格Clippy及改动格式通过；146个原函数声明保持。既有诊断改动保留，未推送部署。见[架构验收](docs/peer-session-architecture-2026-10-04.md)。

2026-10-04 任务生命周期与 peer 登记边界完成：task_manager/lifecycle 集中停止/checkpoint及运行、恢复终态规则，用户停止先保存意图再取消、服务退出先全量通知再等待的顺序保持；PeerMembership 持有共同登记资源，旧公开API、v1逐锁/v2持锁与TEX/遥测后置阶段保持。新增11项边界测试，TaskManager138、Peer451、完整Rust1981/10忽略与严格Clippy通过；改动文件格式通过，全仓仅既有两处差异。旧诊断内容原样保留，未推送部署。见[架构与验收](docs/lifecycle-membership-architecture-2026-10-04.md)。

2026-10-04 四项架构优化完成：普通 v1/v2 worker 由 RunningTasks 持有并统一发布终态，TaskRegistry 完成通知替代 10ms 轮询；有界 delivery 接口与 SessionAdmission 明确交付和资源归属；PeerWire 独立完整帧 I/O；DHT 路由缓存与快照脱离 FileManager，原子文件操作下沉。取消/代际/checkpoint 优先级、背压、缓存交付顺序、半帧 deadline 和旧 API/文件格式保持；普通运行任务 panic 新增 Failed 发布。新增27项边界测试，完整Rust1970/10忽略、诊断存储163/trace8、双配置严格Clippy通过；改动文件格式通过，全仓仅既有两处差异。旧性能诊断改动及证据保留、延后，未推送部署。见[架构与验收](docs/architecture-four-optimizations-2026-10-04.md)。

2026-10-04 架构主线恢复：按用户要求，既有恢复性能诊断保留记录，暂不阻塞架构优化。入站监听/路由提取到 peer/inbound，底层流到 peer/stream，共享握手超时归入 handshake；消除入口对 session 的反向依赖并保留旧 API 重导出。锁外发送、最后 listener owner 释放和 TCP/uTP/MSE 行为保持；新增两项并发生命周期边界回归。完整 Rust 1943/10 忽略、端口/协议集成 13、严格 Clippy及改动文件格式通过；全仓 fmt 仅既有 discovery/store 两处。旧诊断改动另留工作区，未推送部署。见[架构说明](docs/peer-inbound-architecture-2026-10-04.md)。本段覆盖下方历史继续性能调查的优先级安排。

2026-10-03 Linux恢复验证：Debian固定864次/2592原始阶段及18次真实服务启动通过独立数据审计，48/48性能门槛通过；16KiB暖/冷CPU中位下降16.235%–23.704%，最差单对耗时+100.237%仍保留。取消仅v1 Stop通过，v1 SIGTERM在零片时取消不满足活动扫描条件，后4项未执行，整体验收未通过；按计划未启动Oracle正式矩阵。最终Python三地各116、归档器各17及额外6次服务工具资格通过，修复FD采样结束记录异常漏报；原失败/工具版本均保留。生产Rust与两台部署未改，未推送。见[报告](docs/recovery-linux-2026-10-03.md)；下一步先用可验证读片信号补全Debian取消矩阵，再验证Oracle。

2026-10-03 小片恢复读取调度合并完成：声明片长≤16KiB恢复每片合并一次blocking读，较大准入片保留原async读，>2MiB/异常v1几何保留serial；schema4明确三种read_mode，完整重验/两payload缓冲4MiB/取消排空/checkpoint ACK保持。16 KiB 的 12 个场景配对中位数：elapsed -29.62%～-25.38%，CPU -20.93%～-18.32%；256 KiB 的 12 个保护场景：elapsed -2.21%～+1.90%，CPU -0.64%～+0.98%。广域400次因256KiB门槛失败未采纳，窄域592次独立通过；两轮992次/2976raw与各6cancel分别归档，未推送部署。详见[报告](docs/recovery-read-2026-10-03.md)。

2026-10-03 恢复慢尾诊断完成：默认关闭schema3新增hash提交→worker→验证返回→await观察的守恒计时，t3在hash分支冻结，算法/两payload缓冲4MiB/完整重验/取消排空/可靠ACK保持。初轮356有系统休眠，全部保留；明确补充计划后无休眠独立284确认，四组off耗时中位−0.85%～+2.71%、CPU−0.77%～+2.25%均过5%门槛，on耗时+1.03%～+3.17%。仍保留off单对+36.54%；初轮323ms跨休眠且同时hash/checkpoint增大，不能只归因排队。总640/1920原始阶段及6真实取消验收通过；Rust1930/10忽略、存储151、example5、Python58、双严格Clippy通过，fmt仅原两处。下一项优先评估小片open/seek调度合并，未改恢复算法或证明旧慢尾消除；见docs/recovery-tail-2026-10-03.md，未推送、未部署。

2026-10-03 Tracker并行测试稳定性修复完成：固定全局同hash16permit注入复现两处测试缺陷，虚拟时钟fixture共享配额及Started首轮错误未通知；原故障输入红→绿。15个模拟/虚拟时钟fixture显式cfg(test)独立预算，真实64/16与控制16限制和释放保持；正常cleanup真实HTTP/global准入、错误通知和有限收尾，生产行为未改。三轮默认库各1707/4忽略，Tracker线程1/4各319，完整默认Rust1925/10忽略、双配置严格Clippy通过；fmt仅原两处。新基线未自然复现，不能追认旧缺失panic或502唯一根因。见docs/tracker-test-stability-2026-10-03.md，未推送、未部署。

2026-10-02 小片恢复串行阈值评估完成，候选未采纳：固定16/32/64/128/256KiB五档300次对照及24烟雾，独立审计972阶段/5508证据SHA。16KiB CPU中位−9.36%～−14.26%，但hybrid单文件耗时+4.16%超预设3%，其余档也失败，最差配对+192.10%完整保留。生产Rust/harness逐字节恢复0790e07；仅保留预期阈值校验及取消前后checkpoint SHA归档工具，Python43和原策略6次真实取消通过。未运行候选独立确认或最终完整Rust，fmt仍仅既有两处。小片CPU与Tracker并行测试问题未解决；见docs/recovery-small-piece-threshold-2026-10-02.md，未推送、未部署。

2026-10-02 有界恢复读取→哈希流水线完成：一个hash worker与一个预读，scanner最多两个payload Vec/4MiB，2MiB以上及异常v1几何串行回退；完整重验、协作取消排空与exact checkpoint ACK保持。schema2主阶段守恒、重叠worker计时分列。396次固定release对照及84烟雾、6次真实取消通过；256KiB完整恢复中位−21.58%～−29.45%，16KiB小片CPU+9.47%～+13.96%，主矩阵仍保留+79.22%单对慢尾。Rust1922/10忽略、example5、Python38、双配置严格Clippy通过；首轮并行Tracker一失败一挂起，原样单项及完整四线程复验通过，根因未确认；fmt仅既有两处。详见docs/recovery-pipeline-2026-10-02.md及独立审计，未推送、未部署。

2026-10-02 恢复扫描计时与基准完成：默认关闭DEBUG target rbittorrent::recovery_timing，十阶段互斥纳秒守恒，计数明确区分完整读取与logical checkpoint ACK，恢复算法/并发/取消边界不变。312次固定release对照（56预热/256正式）及6次真实Stop/SIGTERM全部内容/状态验收通过，独立审计逐项重算；完整恢复hash占比中位58.1%–69.0%。性能未宣称无回退：主hybrid单文件损坏+6.50%，固定复验v1同场景+11.32%/CPU+0.18%，归因未闭环，全部慢尾保留。Rust1913 passed/10 ignored、example5、Python28、双配置严格Clippy通过；fmt仅既有两处。共享target旧binary复用由烟雾拒收并清理重建；测量后仅fixture类型别名修正，原源码/二进制与最终36烟雾分别绑定。详细口径及原始证据见docs/recovery-scan-baseline-2026-10-02.md，未部署、未推送。

2026-10-02 启动恢复与HTTP解耦完成：先登记清单，再由服务持有的串行恢复worker准备任务；认证读取与Stop/StopAll可用，冲突写入409。排队/准备/pending交接均受代际和持久暂停保护，SIGTERM先取消队列再完整收尾。纯v2库存只读历史claim，运行前仍完整重验；片读取边界可取消，已开始checkpoint不丢ACK。HTTP/Web seed纯网络可取消并有30秒片请求预算。旧二进制同用例HTTP阻塞红、新实现进程绿；最终Rust1909 passed/10 ignored、双配置严格Clippy、Web302及生产回归/契约通过，fmt仅既有两处。未部署、未推送；边界与原始失败记录见docs/startup-recovery-2026-10-02.md。

2026-10-01 用户授权部署完成：源码45c4d85已部署Debian API/Web及Oracle API；分别保留1个手动暂停v1、8个任务（5v1+3pending），Oracle原15976条ready原始元数据哈希全部保持。API/Web健康、匿名401、进程指纹及零自动重启通过，Oracle正式登录清单通过；Debian旧环境密码不可用，使用磁盘/启动清单验收且认证文件保持，不称已登录UI验证。Linux库1674/4忽略、service116/1忽略、流水线1通过；恢复首轮5/1超时保留，原样单项及三轮6/0复验通过但根因未定。Web277及生产回归、双平台各39隔离检查通过。Oracle冷恢复HTTP曾超时，等待完成后验收成功；不称公网提速。完整备份/原始证据见docs/pipeline-deployment-2026-10-01.md。此部署记录覆盖下方历史“未部署”；未推送。

2026-10-01 下载流水线后续五项收尾：metadata单owner并发Tracker与最多8个peer、公开未完成纯v2 Tracker/DHT/TEX持续有界投递、DEBUG阶段诊断及进程公平准入预算已完成；配额及UDP客户端锁等待不再误冷却Tracker，真实网络失败保持。请求窗口候选固定模型read-pause耗时+33.523%未达门槛，淘汰候选，生产窗口不变。最终Rust1886 passed/10 ignored、严格Clippy、Python61、example5、13对真实流水线阶段与持久ACK通过；fmt仅既有两处。最终120次/300任务/9.375GiB固定release对照单任务中位-1.466%～+0.260%，四任务-0.454%～+1.456%，保留最差-6.688%配对；修健康前另一完整120次也保留。本文覆盖下方历史metadata/v2未优化状态，取消时v2只保留已进入队列的批次，不称公网提速。见docs/pipeline-optimization-2026-10-01.md及独立审计证据，未推送、未部署。

2026-10-01 公共 Tracker 候选流式投递完成：v1/hybrid 首次公共发现与运行期公共补充发现每响应即时投递，最多128 peer/批，经既有有界队列及持久候选进入连接/下载；16并发、3秒endpoint、19秒轮次及4096候选上限保持，首批到达不截断后续查询。截止显式保留未发送后缀并仅补后缀；private/tier与初始失败降级保持。producer错误先shutdown并完整join有界Stopped清理，TEX已验证库存增量回填不丢候选/虚增计数。真实HTTP/TCP旧入口红、流式入口绿；首轮完整测试暴露组合future默认栈溢出，Box::pin修复后原测试不变。新增19回归、完整Rust1864 passed/10 ignored、严格Clippy及12次30任务60MiB release下载通过；fmt仅既有两处。metadata sweep与纯v2 bootstrap未改，不称公网吞吐提升，见docs/public-tracker-pipeline-2026-10-01.md及44文件证据。未推送、未部署。

2026-10-01 框架后续四项完成：设置应用用例持有最多16项FIFO更新，HTTP取消不丢已受理操作；与任务控制共用managed→reload锁，临时Stop保留ServiceShutdown，用户暂停不重启，停止后checkpoint失败也补偿当前任务，保存/补偿/重启错误均保留。关闭先拒新，再与下载/采集器并行排空；新后台日志不记录可能含凭据的原始设置错误。真实Rust序列化105组共享fixture，默认双端检查只读，显式更新须前端通过；测试导出入口明确忽略但已单独执行。10个SIGKILL切点验证上传/删除真实用例及同身份metadata存储快照，非断电/跨文件原子事务保证。纯v2 runtime独立模块保留旧入口和日志target。完整Rust1845 passed/10 ignored（9既有外部边界+1导出工具）、最终service116/1、Web277、双构建严格Clippy、诊断8及12下载60MiB通过，fmt仍仅既有两处。四项分开提交，未推送/部署，详见docs/architecture-followup-2026-10-01.md。

2026-10-01 优化收尾验收完成：A跳过已为0600/0700的重复chmod（每次新metadata完整07777校验、atomic temp fchmod保持），B借用进度编码（精确字节和metadata准备顺序保持）已保留；C固定80次未达至少3/4单任务≥+2%的预设门槛，生产快路径完整撤回，保留双文件失败重试回归。四矩阵430次（86预热/344正式）、70GiB内容校验及1993输入SHA独立审计通过。最终历史global对照主矩阵单任务中位比−3.025%～+4.291%、四任务+6.776%～+31.356%；long v1/hybrid/v2为+0.600%/+3.838%/+1.663%，全部满足预设底线，最差配对−20.192%/−9.078%原样保留，不称消除波动或证明公网提速。最终Rust1827 passed/9 ignored、Python43、诊断8、双构建严格Clippy、90烟雾405MiB通过；fmt仍仅既有两处。系统栈确认Apple F_FULLFSYNC路径，未证明内核/设备根因。九阶段迁移及本轮列明优化已闭环；详细口径与全部证据见docs/checkpoint-optimization-closeout-2026-10-01.md，未推送、未部署。

2026-10-01 checkpoint blocking诊断完成：默认关闭feature，只观测原Tokio sync_data/rename，不改I/O/锁/权限/可靠ACK；按文件角色保存原始时间点，第一对enter/exit与销毁回调区分，取消/错误/缺cfg/溢出拒收。完整默认Rust1815 passed/9 ignored、feature存储117、诊断8、Python39、双构建严格Clippy及18烟雾45MiB、3拒绝检查通过；首次测试worker缺default Dispatch导致closed断言失败，修正测试环境后通过，fmt仍仅既有两处。固定42次2.625GiB、173输入SHA独立审计通过；正式12288phase中10项≥10ms，9sync的poll区间占99.21–99.86%，1rename主要在poll后恢复，不能归为统一磁盘/排队原因。开启采集吞吐配对中位v1/hybrid −2.211%/−0.269%，整进程CPU中位+21.28%/+12.31%含导出；本项非提速对照，旧回退未解决。见docs/checkpoint-blocking-diagnostics-2026-10-01.md，未推送、未部署。

2026-10-01 checkpoint写入等待定位完成：零生产Rust/Cargo/fixture/运行器改动，新增严格单任务on配对后处理及10项Python回归，既有23+7通过。原global与当前批解析直接固定56次（8预热、48正式）/3.5GiB与193输入SHA独立审计通过。off v1/hybrid吞吐中位比+0.35%/−1.13%，无≤−5%配对；on三对满足预定慢标签。最慢hybrid−12.797%，sync等待增501.057ms，前48组增519.007ms、后段抵消17.950ms，gate/资源锁仅0→0.118ms；另两慢样本是多阶段增量。只能定位await区间，不能区分blocking队列/syscall/恢复或断言优化致慢，单任务回退未解决。下步独立诊断考虑真实blocking分段与文件角色，不放松sync/ACK。未重跑Rust/Clippy、未推送部署，见docs/checkpoint-write-latency-2026-10-01.md。

2026-10-01 v1/hybrid 目录身份批解析完成：每批只读目录检查合并为一次 spawn_blocking，临时句柄不持 gate/请求/注册表，存活 async 调用者才登记资源；身份逐次重查、取消/全局回退和双文件可靠 ACK 保持。完整 Rust1815 passed/9 ignored、8线程存储117/资源13、严格Clippy、Python23+分析器7及24烟雾通过，fmt仅既有两处。固定120次（24预热、96正式）/18.75GiB与独立原始数据审计通过；解析均值中位约降48.4%/51.0%，64MiB单任务吞吐无一致改善，256MiB shared中位+1.86%/+1.38%，四任务约持平。保留窄优化，不称已修复上轮单任务回退；两个版本都是资源锁，不与历史global直接比较。后续先取慢样本同次写入/排队分段；见docs/v1-directory-batch-resolution-2026-10-01.md，未推送、未部署。

2026-10-01 v1/hybrid单任务复核：生产实现与fixture不改，使用固定前后release对照76次（12预热、64正式）/8.5GiB，原始日志/指纹/统计独立审计及Python23+分析器7测试通过。64MiB单任务v1/hybrid吞吐中位−4.75%/−4.15%，256MiB仍−3.98%/−1.31%；新最差配对−24.51%，回退已复现，不能只称短时噪声。on诊断每组新增解析约0.48–0.50ms，具体off大慢样本根因仍未定；下一步优先实验减少解析调度次数，保留每次目录身份验证和可靠ACK，再单独定位大慢样本。未重跑Rust/Clippy、未改生产代码、未推送/部署，见docs/v1-single-task-review-2026-10-01.md。

2026-09-30 v1/hybrid checkpoint 资源集合锁完成：Unix completed 批次按 manifest/sidecar 的实际父目录及 metadata 目录 dev/ino 排序共锁；缺失/不可读目录与非Unix回退全局，exact/Remove保持独占gate。Weak候选规划不跨等待保留取消请求，manifest+sidecar可靠完成才ACK。完整Rust1812 passed/9 ignored、8线程存储114、最终定向10、Python23、严格Clippy通过，fmt仅既有两处。44烟雾110MiB与104次固定测量15.5GiB全通过，子agent重解析审计通过。独立四任务v1/hybrid吞吐中位+29.60%/+26.52%，shared四任务约+1.79%/+1.53%；单任务无一致收益且保留最差−14.85%配对，不宣称无回退或公网提速。当前实现取代下方历史的v1/hybrid全局限制，详见docs/v1-hybrid-checkpoint-lock-isolation-2026-09-30.md，未推送、未部署。

2026-09-30 纯 v2 单任务慢样本复核完成：新增显式双源码/二进制的平衡配对工具，子 agent 实现并独立核验，主 agent 统一测量。256 MiB/任务、INFO 主组单任务中位变化 +1.14% / −1.83%，最差配对 −5.80%；四任务64 MiB/任务对照约 +21% / +21%。46次（10预热、36正式）、11.5GiB内容校验及22 Python测试通过；另有1容量试跑和8烟雾。未复现旧约−28%降幅，不表示已消除；诊断目录解析约1.3%粗略上界，不引入身份缓存，OS/Tokio根因未确认。生产Rust与fixture不改，本轮不重跑Rust/Clippy；后续待复现再窄化排队/syscall诊断。详见docs/v2-single-task-latency-analysis-2026-09-30.md，未推送、未部署。

2026-09-30 纯 v2 checkpoint 资源锁隔离完成：Unix 规范文件名使用父目录 dev/ino+basename 共锁，exact/completed 保持语义；异常文件名、非Unix、目录不可读时全局 gate 回退，Weak 注册表与目录句柄按操作释放。修复0300权限兼容及测试并行持锁/日志capture边界。最终Rust 1801 passed/9 ignored、v2并行130、Python13、严格Clippy与9烟雾通过，fmt仅既有两处。三轮112次、8.75GiB内容校验；最终平衡组四任务吞吐中位数约+21%/+17%，单任务无稳定收益且保留慢样本，不外推公网。下一项长时低日志配对定位单任务慢样本与sync延迟；v1/hybrid锁不变。详见docs/v2-checkpoint-lock-isolation-2026-09-30.md，未推送、未部署。

2026-09-30 Checkpoint 细分定位完成：专用 DEBUG target rbittorrent::checkpoint_timing 分别记录 caller/batch/storage，主原子写细分 prepare/write_flush/sync_data/rename；默认 INFO 不输出，锁/I/O顺序/权限/ACK不变。基线增加isolated/shared与on/off、schema2及严格守恒，shared的v1/hybrid验证完整共享manifest，v2仍独立resume。24烟雾、48主矩阵、4关闭对照均通过，主矩阵与关闭对照合计4.25GiB校验；完整Rust复跑1792 passed/9 ignored、运行器11测试与严格Clippy通过，首次旧DHT good节点断言失败后定向和全量复跑通过，原因未确认。四任务v2每组全局锁等待18.65–20.06ms、主写8.37–8.96ms，下一项仅实验按实际checkpoint资源身份隔离v2写锁，exact/completed同锁、路径别名与Remove生命周期需验证；v1/hybrid暂保留全局。计时是重叠集合，不作墙钟占比；state_writes不含metadata blob，sync_data不是父目录fsync。报告docs/checkpoint-cost-analysis-2026-09-30.md，未推送、未部署。

2026-09-30 下载数据通路基线：在源码目录 codex/extract-transfer-rate 完成 release loopback v1/hybrid/v2 × 1/4 任务 × 256/1024 KiB piece，32 MiB/任务；12 次预热、36 次正式样本全部成功，共 3.75 GiB 独立内容校验。新增 examples/download_baseline.rs 与 tools/download-baseline，原始数据及口径见 docs/download-performance-baseline-2026-09-30.md。试跑修复合法 hybrid 二进制 piece-layer 键的 v1 投影解析，以及 private Tracker generation 通道关闭与 Stop 同时就绪时误报切换；保留真实切换及收尾错误。完整 Rust 1789 passed / 9 ignored、6 项运行器测试、严格全目标 Clippy 通过，fmt 仅既有两处差异。下一项优先细分 checkpoint 排队/原子持久化成本，再验证独立存储路径写锁范围；不得把跨会话累计等待当墙钟占比，不得据此放松同 manifest 的串行和可靠 ACK。CPU/RSS 包括 seed/fixture，未证明公网提速，未部署。

2026-09-29 架构九阶段验收完成：用户授权子 agent 实现全部迁移阶段，主 agent 统一审查；当前继续在源码目录 codex/extract-transfer-rate 开发。应用用例、每任务控制、typed preparation/metadata worker收尾、网络资源/窄采集策略、片提交/上传规则、仓储与 Web 请求生命周期均已整合。完整串行 Rust 1781 passed / 9 ignored、严格全目标 Clippy、Web 168 单测及生产代理/真实隔离浏览器通过；fmt 仅起始既有两处差异。修复了布局失败丢重试字节及取消/并发 shutdown 丢 join 所有权；新增 WorkerFailed Rust enum variant，HTTP 契约保持。第四及后续切片由本次架构优化提交收录，未推送、未部署；当前事实与兼容边界见 docs/architecture-optimization-progress-2026-09-29.md，下列逐步记录为历史快照。

2026-09-29 架构第五步：仅 Stopped/Failed pending magnet 的手动 peer 保存改为独立 worker，全局 tasks 锁外落盘，成功后校验 shutdown 代际及操作通知再更新来源/诊断。重复添加、Restart/Remove/运行态替换在锁外等待同任务完成通知；请求取消不截断已接收保存，服务停机先通知全部下载再排空保存。metadata 交接清理共用通知并拒绝旧代际删除新记录。活跃解析/重试路径仍保留旧锁内 I/O，不宣称全局锁迁移完成。阻塞回归先失败后通过，97 项任务/存储、16 项上传、6 项串行进程回归及严格 Clippy 通过；首次并行进程回归一项超时，单项及串行复跑通过，根因未定。第四/五步均未提交、未部署，见 docs/terminal-pending-peer-control-2026-09-29.md。

2026-09-29 架构第四步：源码目录 codex/extract-transfer-rate 继续开发，旧 dca0 worktree 已在确认干净后删除。HTTP 上传的解析、文件保存、来源登记、Manager 注册和失败回滚提取到 application/upload.rs；AppState 仅装配四个借用依赖，handler 保留 Content-Type 与响应映射，4 MiB 路由上限保持。沿用同一任务锁、原 ID/文件名/落盘顺序及条件回滚；错误枚举映射回原状态/code/文案。迁移前 15、后 16 项上传/存储/错误测试，前后各 2 项真实服务重启测试及严格全目标 Clippy 通过；全库 fmt 仅原有两处差异。本步未提交、未部署，二次回滚 I/O 失败仅验证错误映射，见 docs/upload-registration-extraction-2026-09-29.md。

2026-09-29 架构第三步：按用户要求，开发分支 codex/extract-transfer-rate 已切到源码目录 /home/user/rbittorrent，后续直接在该目录修改；前两步提交为 0eacd28、8166fb9。Tracker URL/错误脱敏函数、私有辅助函数与常量、5 项纯测试原样提取到私有 tracker/redaction.rs；registry 直接引用策略模块，Manager 重导出保留旧公开路径。前后各 10 项策略/错误日志/公开接口测试及严格全目标 Clippy 通过；本步格式/diff 通过，全库 fmt 仍为原有 discovery/store.rs 两处差异。第三步已提交为 `8698e08`，未部署，见 docs/tracker-redaction-extraction-2026-09-29.md。

2026-09-28 架构第二步：第一步已提交 0eacd28；同一 codex/extract-transfer-rate 分支原样提取 TorrentTaskSourceType 到私有 task_source.rs，task_manager 以 pub use 保留旧公开路径，pending_task_store 直接依赖独立类型。四种 JSON 名称、来源分类及 pending 字段/状态不变，不需数据迁移。迁移前后 3 项固定 JSON/公开路径兼容测试与 8 项既有存储/分类测试、严格全目标 Clippy 通过；本步格式/diff 通过，全库 fmt 仍仅原有 discovery/store.rs 两处差异。第二步代码与验证文档已提交为 `8166fb9`，未部署，见 docs/task-source-type-extraction-2026-09-28.md。

2026-09-28 架构第一步：在从 codex/dht-discovery 同提交 e560477 建立的 codex/extract-transfer-rate 分支，将 TransferRateSampler、五秒窗口常量与 5 项既有算法测试原样提取到私有 peer/transfer_rate.rs；session 与 telemetry 共同依赖该模块，pub(super) 边界、算法与生产调用时机保持。迁移前后 7 项定向测试、严格全目标 Clippy 通过；本步格式/diff 检查通过，全库 fmt 仅保留修改前 discovery/store.rs 两处差异。本次提交收录代码与验证文档，未部署，见 docs/transfer-rate-extraction-2026-09-28.md。

2026-09-28 架构分析：基于 e560477 当前源码完成模块边界、数据流、状态所有权、持久化一致性及渐进迁移设计，见 docs/architecture-analysis-2026-09-28.md。建议保留模块化单体，先独立提取速度采样器，再分步收拢应用用例与每任务控制；仅分析和文档，未实施运行代码重构、回归测试或部署，后续建议不构成一次性实施授权。

2026-09-28 peer 库存同步：入站 TCP/共享路由（含 uTP）与 v1/hybrid WebTorrent 每连接重新读取最新已验证库存；会话记录已公告片，启动交接及片完成广播（含 Lagged）按差异补发 Have，成功写出后记账，网络写入锁外，超级做种受控库存保持。修复 Oracle 已完成却向 qB 公告 HaveNone 的启动快照问题。5 项库存回归、231 项会话（1 ignored）及完整 1723 passed / 9 ignored 与严格 Clippy 通过；e47efb0 已部署 Debian 与 Oracle，切换时 1/12 个任务、进度、暂停及认证保留，Oracle 原 15,969 条 ready 哈希保持。新握手正确公告 839 片，新版本窗口内 Debian qB 从 Oracle 新增接收 103,166 字节；速度仍间歇，见 docs/peer-inventory-sync-2026-09-28.md。

2026-09-26 Discovery loading：搜索按钮与结果区显示旋转加载提示，同查询等待期间阻止重复提交，改关键词仍可发起新查询；成功/空结果/失败结束 loading，支持中英文及减少动态效果。Web 156 tests、lint/typecheck/build 通过，本地生产浏览器点击/回车、空结果和失败验收通过；a3515cb 已部署 Debian Web，页面/health 200、匿名 API 401，API PID 1523433 不变；Oracle 复用此 Web，无后端更新。

2026-09-26 Discovery 搜索：Oracle 空列表只读请求超过 40 秒，执行计划为 work 索引回表及临时排序。新增 ready 搜索覆盖索引并在旧库自动创建；Web 提交搜索按 query/offset/刷新序号隔离，取消旧请求，非空结果不重刷，失败不显示旧列表；采集设置失败不丢弃搜索。仍使用点击搜索/回车提交。89b5734 已部署 Debian API/Web 与 Oracle API，启动自动建索引；1/4 个任务、进度、暂停和认证保留，Oracle 原 14,323 条 ready 哈希保持。生产空查询由 40 秒超时降为一次采样 0.225 秒，hash/无匹配 0.089/0.109 秒。验证见 docs/discovery-search-2026-09-26.md。

2026-09-26 Web peer 明细：v1/hybrid/v2 每连接输出客户端 v、协议/方向、对端库存、payload 累计与五秒加权速度、连接时长、双方 choke/interest 和待完成请求。未知值保持 null/缺失；客户端自报信息不是身份验证，下载累计不是整片校验结果。Web 支持排序/筛选/展开、中英文与旧后台，沿用详情轮询和手动 peer 流程。完整 1719 passed / 9 ignored、严格 Clippy、151 Web tests 与生产代理/浏览器交互验收通过。2919bdf 已部署 Debian API/Web 与 Oracle API，2/4 个任务、进度、暂停和认证保留，Oracle 原 13,957 条 ready 哈希保持，生产真实 peer 新字段通过。Debian 旧初始化密码失效、远端浏览器超时，未完成其登录后页面验收。验证及部署边界见 docs/web-peer-details-2026-09-26.md。

2026-09-26 惰性 DHT 池端口复用：默认 peer listener 使用 SharedDhtPool 实际 IPv4 地址/端口，TCP 固定绑定、uTP 接入既有 SharedUdp，不再排除 DHT 端口后选 6882。Manager 持有 listener 的池租约，采集器停止/重启不改变节点身份；固定 TCP 冲突不回退且释放失败租约。显式同端口 IPv6 listener 同样共享，默认仍为 IPv4。2 项生命周期回归、6 项真实 TCP/KRPC/uTP 集成测试、完整 1717 passed / 9 ignored 与严格 Clippy 通过；已部署 Debian（共享 16881）和 Oracle（共享 6881），分别 2/3 任务、进度、暂停及认证保留，Oracle 原 13,948 条 ready 哈希保留。Debian→Oracle 公网 UDP 同端口 KRPC/uTP 响应通过，用户追加授权后已持久化放行 Oracle TCP 6881，Debian 公网 TCP 连接及目标 torrent 握手通过；实际目标供数未确认。详见 docs/shared-dht-peer-port-2026-09-26.md。

2026-09-25 FIN 容错：用户授权替代此前“所有 FIN 窗口错误直接退出”的处理。生产分发先检查 ID/扩展，仅 Connected 且无 FIN/EOF 时丢弃明显过旧 ACK（落后超过 3）、确认未发包的 ACK、Equal/Behind 或超出原窗口的 FIN；歧义序号、关闭中状态、RESET 保持原逻辑。整包丢弃不回 ACK、不交付 payload、不更新任何连接字段，合法 FIN 仍走严格转换。143 项 uTP、完整 1713 passed / 9 ignored、严格 Clippy 通过；ccaf390 已在 Debian 原生 143 项 uTP 回归后部署，五任务/进度/手动暂停/认证保留，SHA 62f08068b26003710697e3ba2f1cbe1e7f6816ed39a72c13754c05b2607275c9；初始观察无异常 FIN 样本，公网效果待观察，见 docs/deployment-fin-tolerance-2026-09-25.md。

2026-09-25 连接修复：Fast Reject 保留部分片/claim/库存，仅重排被拒请求，一秒退避，v1/hybrid/v2 生产循环定时唤醒；服务 Tracker 无 registry 也执行有界健康退避。生产 UDP Tracker 每次公告的 Connect/Announce 共用 socket，下一次新端口重新取 cookie。peer cache 按 hash 串行，DHT 快照按 endpoint 保留最新身份，补充错误与握手/FIN 诊断。完整 1711 passed / 9 ignored、严格 Clippy 通过；89d7677 已在 Debian 原生 1534 passed / 4 ignored 后部署，五任务/进度/手动暂停/认证保留，SHA d5609e87d7f56fb503bfa019b4d1dff5f34ade4a5c328483205b3677b2b5e5d9，见 docs/deployment-connection-repair-2026-09-25.md。一次授权公网探针只收到合法 FIN，历史异常集中于约十秒且 ACK=1，半开连接假设未证实，不放宽 FIN 校验。见 docs/connection-repair-2026-09-25.md。

2026-09-25 连接审计（修复前快照）：Debian 保留约 31.6 小时日志，cd55061 有 360.84 MiB accepted/48 MiB committed。双工流复现 RejectRequest 删除带数据的计划且标记片不可用；服务 TrackerManager 未附加 registry，健康退避直接跳过。FIN 窗口错误集中在主要供数端点，根因未定，不放宽窗口。只读现场、临时诊断测试已移除，报告见 docs/connection-audit-2026-09-25.md。

2026-09-25 Web 多语言：支持 English/简体中文，顶部与设置页共用语言选择器，登录前可切换；localStorage 独立保存浏览器语言，跨标签同步，不重置后台/认证/表单/详情。任务、发现、设置、常见提示及时间/ETA 本地化，用户文件名/URL/未知服务诊断保留原文。默认英文，SSR 使用稳定英文快照再应用已保存语言；存储失败明确提示。145 项 Web 测试、lint/typecheck/build 与生产接口回归通过，浏览器验证登录、切换、刷新、导航及跨标签同步；已部署 Debian Web，API PID 不变，页面/健康/401 验证通过；远端浏览器超时，点击验收未完成，见 docs/web-i18n-2026-09-25.md。
2026-09-24 上传链路对齐：生产入站/出站共用 uTP actor，v1/hybrid 已继承双向读写、固定重传截止时间及 ACK/FIN/RESET 修复；纯 v2 原主循环仅入队 Request、不发送 Piece，现补齐边下载边上传与超级做种。两种布局共用上传准入、Fast/超级做种限制、有界 write_wire 和成功后记账；v2 按 piece_location 读取最多 16 KiB 已验证 block，拒绝越界、短读及父目录/叶子 symlink。文件快照锁内读取、磁盘/网络锁外、增量短锁合并。普通 v2 完成退出策略及 metadata/hash-tree 供应范围不变。224 项 peer session（1 ignored）、141 项 uTP、6 项 stream soak 与严格 Clippy 通过；真实 uTP v1/v2 各 128 KiB 背压上传通过。尚未部署，详见 docs/utp-upload-alignment-2026-09-24.md。

2026-09-23 停止检查点竞态修复：使用 watch wait_for 在 tasks 锁外等待最终结果，通道关闭仍优先读取最后更新，无结果关闭才判取消；重新加锁后校验通道身份，旧结果不得清除新检查点。两项定向回归、完整 1695 passed / 9 ignored 与严格 Clippy 通过；尚未部署，验证见 docs/restart-recovery-2026-09-22.md。

2026-09-23 pending 注册错误回滚：替换时保留旧值；运行意图保存失败时校验并恢复原 pending，新任务则删除。只有回滚成功才返回注册失败；回滚也失败则保留可见 Failed 与来源登记，不启动 worker，避免上传来源回滚造成孤立任务。最终完整 1693 passed / 9 ignored、严格 Clippy 通过；首次两项服务启动超时，补启动诊断后定向及全量复跑通过，初次超时根因未确认。尚未部署，验证见 docs/restart-recovery-2026-09-22.md。

2026-09-23 第二轮停机 review 修复：v1/v2 运行态注册的停止原因 I/O 移出 tasks 锁，落盘后复核屏障；pending 交接不重复清除已保存运行意图。已完成持久化但遇到停机的新增任务以 stopped 接受并返回成功，上传来源登记不得回滚，防止下次孤儿清理删除 pending 引用的 torrent。完整 1690 passed / 9 ignored、严格 Clippy 通过，尚未部署，验证见 docs/restart-recovery-2026-09-22.md。

2026-09-22 停机 review 修复：HTTP 从收到停机信号起最多等待五秒，不完整请求体不能无限延长进程退出；下载、partial、checkpoint 与已准入注册的持久化仍独立等待。pending 注册使用独立互斥锁串行化，磁盘写入不持有全局 tasks 锁；落盘后重新检查停机屏障，禁止迟到 worker，保留已保存运行意图供下次启动恢复。完整 1688 passed / 9 ignored、严格 Clippy 通过，半截 HTTP 请求真实进程约 5.01 秒退出。尚未部署，验证见 docs/restart-recovery-2026-09-22.md。

2026-09-22 快速停止追加：服务停机先一次性取消全部活动任务，再并行批量保存停止原因与最多八路 checkpoint；原因保存失败不得阻止其他任务取消。服务停机的 pending 原解析/重试记录足以恢复，无需逐条改写 stopped；用户手动暂停仍须先可靠持久化。停机期间禁止 Remove。采集 worker 共用五秒截止时间，合作退出立即返回；Tracker 采集周期及手动 DHT lease 与其他组件同时停止。五秒不是整个服务强杀期限，不截断 payload/partial/checkpoint 必要落盘。完整 1685 passed / 9 ignored、严格 Clippy 通过；本地临时服务 INT/TERM 为 7–61 ms，不代表生产耗时。尚未部署，见 docs/restart-recovery-2026-09-22.md。

2026-09-22 停机与恢复规则更新（用户明确要求，替代旧“缺少 service_shutdown 不自动恢复”的限制）：开启 autoResumeInterrupted 时，冷恢复 stopped/failed 中除明确 user_stopped 外均尝试恢复，包含缺少停止原因及旧 Init 检查点；已完成检查点也可能恢复做种，关闭开关仍保持停止。开始运行前持久化清除暂停标记，取消中的 metadata 交接保留停止原因，不得在 restart 返回后清除并发用户暂停。INT/TERM 立即停止 HTTP 接收，封闭任务注册；下载与采集器并行收尾，先通知全部下载再最多八路保存 stop checkpoint，worker 与 checkpoint 均结束才发布终态。保留 partial 缓存等待及持久化错误，不新增内部强杀超时；阶段日志标记阻塞位置。完整 1681 passed / 9 ignored、严格 Clippy 与 Web 验证通过；本步尚未部署，见 docs/restart-recovery-2026-09-22.md。

2026-09-22 uTP 空 DATA 队列迟到 STATE ACK：先验证类型/ID/扩展，仅 Connected 且无在途 DATA/FIN 的 Behind ACK 丢弃整包，所有连接字段不变；Equal 原逻辑、Ahead/Ambiguous/FIN/RESET/DATA 边界保持。新增 DEBUG idle STATE ACK disposition 区分 rejected/ignored_stale，记录序号关系/窗口/phase，不记录 payload。普通与环绕、无状态突变及后续 DATA 回归通过；uTP 141 项、完整 1674 passed / 9 ignored 及严格 Clippy 通过。已部署 Debian 与 Oracle；五个下载任务/进度/手动停止/认证及 Oracle 7388 条 ready 哈希保持。Oracle 验收时曾出现 SQLite 锁错误，后续写入恢复，历史 error 未自动清除；不得声称公网 ACK 根因已证实。见 docs/deployment-idle-ack-2026-09-22.md。

2026-09-22 请求窗口：首个成功写出的 Request 起最多三秒启动增长，随后用最近三个完整秒的有效 payload 估计三秒工作量（固定四桶，2..128，再受 reqq 限制）；不取消旧请求、不重置单请求 60 秒期限，不改五秒显示速度。慢速/快速真实会话虚拟时间定向回归、完整 1671 passed / 9 ignored 及严格 Clippy 通过；Debian 原生 398 passed / 1 ignored 后连同 PEX 隔离部署，SHA fe62d5a66d1a328c6abc6604af3a922739c4f2ecf9fbec5a88a9fbd8c84151c2。五个任务/进度/认证/手动停止保留，213 同一 TCP 会话持续超过 160 秒且 8→9 片，639 为 289→290；短观察无 stalled，独立 uTP zero-window wrong ACK 仍出现。见 docs/adaptive-request-window-2026-09-22.md。

2026-09-21 PEX 冲突隔离：added/dropped 相交仍由编解码器拒绝，下载 session 仅识别专用冲突错误；每会话前两次丢弃整条消息并有界告警，第三次退出，合法消息不重置次数。丢弃首包也消耗 initial 数量豁免，不泄漏非冲突候选；其他结构错误和发送端严格性保持。23 项 PEX 定向回归、完整 1667 passed / 9 ignored 及严格 Clippy 通过，尚未部署；窗口未改，开源策略比较见 docs/pex-conflict-isolation-2026-09-21.md。

2026-09-21 公开 metadata 供应者交接：校验身份/private 后，先原子保留公开供应者，再保存 metadata 和 supplied 状态，最后恢复 Tracker 公告；失败/取消不得留下新 metadata 却丢失供应者。满 4096 项缓存须预留供应者位置，不伪造 last_verified_at；private 仍须当前 Tracker 确认。34 项定向回归、完整 1665 passed / 9 ignored 及严格 Clippy 通过，已在 Debian 原生 34 项回归后部署，SHA-256 abd0f59b805b8cfec0e9f3b28f1f33a1abdc9165df06de8f67284b3bbf753ce4，五个任务/进度/认证/手动停止记录保留。213bb2… 候选补回并由用户启动后实际供数 1,392,640 字节；85 秒因 stalled 退出，重连又因 PEX added/dropped 同联系人退出，整片尚未验收。缺少 service_shutdown 标记仍不自动恢复；见 docs/metadata-supplier-handoff-2026-09-21.md。

2026-09-21 metadata Fast 提示：尚无 piece_count 的 metadata-only 会话忽略 Allowed Fast/Suggest Piece，不保存提示索引；保持 Fast 协商、wire 长度、普通下载索引与 metadata hash/大小校验。真实 seed 复现旧错误，修复后 Rust 入口 2.053 秒获得 213bb2… 的 28,815 字节元数据；完整 1661 passed / 9 ignored，严格 Clippy 通过。12f0d8e 已部署，213bb2… 由正常 worker 取得 metadata 并初始化；文件供数仍为零，另发现 metadata 保存早于 Tracker handoff/供应者缓存导致的候选缺失边界，尚未修复。详见 docs/metadata-fast-hints-2026-09-21.md。

2026-09-20 peer 诊断：已建立 v1/hybrid/v2 会话日志保留 task_id、wire_info_hash、session_id、peer、transport，JoinSet 收尾须携带相同 span；uTP DATA 拒收仅增加序号/窗口状态日志，不放宽校验。历史窗口错误集中于实际供数的单一远端，不能归因于 FD 或指定 torrent；2026-09-21 已部署 f4aee59 的诊断改动，API/Web、5 个任务与进度/认证核对通过；目标下载待 Web 认证启动后观察，见 docs/peer-session-diagnostics-2026-09-20.md。

2026-09-20 WebTorrent 资源生命周期：PeerConnection 默认 Drop 不关闭 driver，必须由独占 owner 的清理 worker 执行 close；取消库 build 的调用者也要等 worker 拿到连接后关闭。全进程 WebRTC 连接（含构造/协商/活跃/关闭）最多 32；未应答 offer 与 DataChannel 等待 30 秒过期，answer 子任务随 Tracker continuation 取消。Stopped 先撤销本地协商再联系远端，stream Drop 取消其 I/O task。保留手动停止及缺少 stop reason 的保守恢复规则，不从旧 Downloading checkpoint 推断自动续下。完整回归 1658 passed / 9 ignored，严格 Clippy 通过；已在 Debian 4fe05fc 基线上叠加部署本步修复，正常停机与 5 个任务/进度/认证核对通过；Web 的 Requires 依赖会随 API 停止，切换及回滚后须显式恢复 Web。验证记录见 docs/webrtc-resource-lifecycle-2026-09-20.md。

2026-09-20 采集目录两天过期：未获得 raw metadata 的 pending/fetching/retry_wait 按 first_seen 满 48 小时删除，last_seen 更新不延期；ready 和 private excluded 标记保留。每批最多 5000 条，积压每秒续批、空闲每分钟检查；删除别名、取消对应在途 job 与内存 peer，迟到结果不重建无主别名。旧 failedRetentionDays 字段兼容接受但规范为 2，不再允许无限保留。Collector 与 worker 共用一个 DiscoveryStore 连接，写事务用 Immediate，领取/过期/别名反查专用索引；无配额时不扫描全库统计 raw bytes。此段替代旧“仅显式保留天数清理 retry_wait”的限制。Oracle 已部署，历史过期积压清空，原 5999 条 ready 哈希核对通过；见 docs/oracle-discovery-retention-2026-09-20.md。

2026-09-20 DHT 配置与采集器解耦：服务层初始化同一 SharedDhtPool 并传给下载 Manager 与 Collector；手动节点入口 /api/v1/dht/nodes（旧 discovery/nodes 兼容）独立持有惰性 lease，添加后直到服务关闭才释放，不启动采集。4 路验证并发、原 endpoint/DNS/find_node 校验保持；Collector Stop/选项变更不销毁手动 DHT lease。Web 独立 DHT settings 同时位于 Settings 与 Discovery，不受目录轮询/采集状态禁用。节点不保存为静态 bootstrap；验证与部署见 docs/dht-independent-settings-2026-09-20.md。

2026-09-19 Web 导航兼容：用户报告左侧 Discovery 点击不切换；三个控制台入口及品牌链接改为原生 a 文档导航，避开客户端路由，切换会重新加载页面。lint/typecheck/build 和 test:production 通过，已备份并部署 Debian Web，下载服务 PID 910113 未变。页面/RSC/静态资源原先均 HTTP 200，未证明框架内部根因；浏览器工具超时/空白，实际点击验收未完成。见 `docs/web-navigation-2026-09-19.md`。

2026-09-19 服务冷恢复必须包含 files.json 中未登记 managed-sources 的 v1/hybrid 检查点：magnet 解析成功后 pending 记录删除，不能因此从任务列表消失。保留进度和 stop reason，从持久化身份与 Tracker 构造重启来源；private 无 Tracker 或身份不可用时仍显示停止任务但不允许无来源重启。不得从 peer cache/metadata cache 扫描复活任务。启动记录恢复 ID 集合，部署须核对清单，不仅验活。见 `docs/checkpoint-task-recovery-2026-09-19.md`。

2026-09-19 元数据遍历续接：v1/hybrid SQLite sweep 的 60 秒轮次预算耗尽且仍有 Tracker/peer 未完成时，pending worker 保持 ResolvingMetadata，立即续接游标，不增加退避次数；完整遍历失败后才按 15/60/300/900/1800 秒等待并开始下一遍。普通非遍历错误保留原退避，Tracker cleanup 与 Stop 取消边界不变。实现和验证见 `docs/metadata-continuous-traversal-2026-09-19.md`。

2026-09-19 metadata 详情统计：pending 任务在 worker 启动前注册同一 TrackerTelemetry，解析中/等待重试快照也合并真实 Tracker 行；metadata sweep 预注册全部候选并标识公共来源。DHT、PeX、LSD、TEX 固定各一行，缺少配置/telemetry 或 private 禁用时仍显示禁用且不泄露历史数量；metadata 阶段只按实际策略启用 DHT，其余来源保持禁用，查询 guard 表示 updating 并在完成/取消后收尾。详情已有每秒轮询，无需新增 Web 请求。本步尚未部署。

2026-09-19 元数据公共发现已部署：`f0004a9`，Debian SHA-256 `1dbb45b7f6803c8f0fdf274bc219035ca22f209113ca7e680d3e2a69260fe0c3`。目标 213bb2d74ba2ccd0424eb2a35436a1548c49176a 实际重新查询 DHT（本轮零新候选）并加入 349 公共 Tracker，首轮已遍历 13、余 336；peer 2→4，仍等待重试，尚未取得 metadata。API/Web 健康、手动停止保留。本段更新下方“尚未部署”的阶段快照，详见 `docs/metadata-public-discovery-2026-09-19.md`。

2026-09-19 元数据公共发现修复：v1/hybrid 无显式 tr/x.pe 且合法缓存均为 DHT 来源时，缓存不再阻断后续 DHT 查询；Manager 全局公共 Tracker 在 metadata 前进入原 SQLite sweep，原磁力链接保持不变。来源判断发生在加入自动 Tracker 前，不因公共 Tracker 关闭本轮 DHT；当前顺序仍是 DHT lookup 后 metadata sweep。公共入口返回 private 元数据时保存身份并拒绝交接，下次重试禁止公共查询、要求显式 Tracker。显式/非 DHT 来源缓存与已知 private 继续隔离，纯 v2 独立入口不变。此段替代旧“任何缓存阻止 DHT、公共 Tracker 一律等 metadata”的约束。详见 `docs/metadata-public-discovery-2026-09-19.md`，本步尚未部署。

2026-09-19 Web 首次访问：Debian Web 已从 `vinext dev` 切换为 `vinext build` 产物 + `vinext start`、NODE_ENV=production。升级 Web 必须先构建并同步 dist，不能仅复制 app。生产 `/api/[...path]` 固定转发 loopback API，4 MiB 请求体上限与上传接口一致，保留认证头/Cookie/状态码，不缓存认证与 API 响应。使用 `npm run test:production` 在本地空闲 3000/5188 端口验证生产页面、GET/POST、401 与超限拒绝；126 Web 单测与 lint/typecheck/build 通过。切换未重启下载服务；完整浏览器首次交互耗时尚未测定，见 `docs/web-production-startup-2026-09-19.md`。

2026-09-19 部署：peer 优先级完整遍历及 Web 运行期流量提交 `5d2a1da` 已部署 Debian，运行 SHA-256 `3fe402c2643f13fb89404a51e9fbee8979ae11ee6bdcc7568b0eba8dc91940be`。API/Web active、LAN HTTP 200、停止记录不变、DEBUG 保留。首次旧进程 FD 耗尽导致停机超时强杀，重启后正常切换；不能宣称该故障已修复或公网供数改善。登录后流量增长尚未验收。详见 `docs/deployment-priority-traffic-2026-09-19.md`，替代下列本步“尚未部署”快照。

2026-09-19 Web 运行期流量：任务列表上方以独立“本次服务运行”统计区展示总下载量和总上传量，复用 `/api/v1/traffic` 每次请求完成后间隔 1 秒刷新；不汇总任务历史 checkpoint。删除任务不清零、服务重启清零，仅统计文件 payload；获取失败保留最后快照并标记，首次失败不伪造零值。Web 126 tests、lint/typecheck/build 通过，尚未部署。

2026-09-19 下载期完整 peer 遍历：v1/hybrid/v2 使用独立 SQLite 候选队列保存高/低分组、连续失败、遍历次数及退避；记录数不按 4096 淘汰，4096 仅约束内存活跃 lease。两组独立遍历、交替调度，同组优先未完成本遍者，失败全部覆盖后继续下一遍；重启释放在途标记并续接，不重置降级。会话退出等待反馈持久化，同次尝试只记一次；连接结果未被 JoinSet 接收前不复用 endpoint。正常停止保存已经进入发现通道的候选。private 历史记录重启先禁用，仅当前 Tracker 确认后再启用；scope 与 endpoint 过滤不放宽。数据库 I/O 不持有 torrent shared mutex，独立锁文件防止同队列并行所有者。此段替代旧“下载候选与失败历史均限 4096、下载分组不持久化”的限制，旧 JSON peer cache 仍保持原上限。完整回归 1634 passed / 9 ignored，严格 Clippy 通过，尚未部署。验证见 `docs/peer-complete-traversal-2026-09-19.md`。

2026-09-18 peer 双优先级调度：v1/hybrid/v2 普通出站候选按高/低两组独立游标遍历，以高先、1:1 交替分配连接机会，无可用候选的一组让出名额。有效供数会话提升并清零连续失败，握手成功不算供数，坏片不提升；连接失败或无供数退出连续五次降为低，取消/停机不计失败。静态 x.pe 固定高，缓存/DHT 候选不得冒充静态来源；冷却、lease 去重、private 隔离和 4096 上限保持。v1/hybrid metadata SQLite 保存分组与失败次数，旧 schema 原位迁移保留进度；下载期分组/失败次数保存在运行池内，v1/hybrid 重建池可由 verified supplier cache 初始化高优先级。完整 1632 passed / 9 ignored、严格 Clippy 通过，尚未部署。细节见 `docs/peer-priority-pools-2026-09-18.md`。

2026-09-18 v1/hybrid magnet 元数据完整遍历：未取得 metadata 时使用 `<hash>.metadata-sweep.sqlite` 保存 Tracker/peer 待尝试与完成记录，记录数不按 peer cache 的 4096 项上限截断。每轮 60 秒、peer 最多 8 路且每项 20 秒，按一批 peer/一个 Tracker 交替推进；Tracker 复用原有单端点预算。只有得到结果才标记完成，轮末取消的在途项下轮重试；全部 Tracker 与 peer 完成后标记周期结束，下一次重试重新遍历。新增 Tracker/显式 peer 保留进度，移除来源时丢弃旧 scope，重复发现不清除 done。数据库 owner-only，I/O 在 blocking pool，无网络事务；保留 Tracker peer 身份约束，旧周期 Tracker 身份不跨周期强制。private 隔离、原始 tier 与公告收尾不变。验证见 docs/metadata-tracker-fallback-2026-09-18.md；仅 v1/hybrid，尚未部署。

2026-09-17 metadata 手动 peer：未解析 magnet（resolving_metadata/waiting_for_retry/failed/stopped）的 Details → Peers 可添加地址；规范化去重后写入原始 magnet x.pe，并先持久化 pending store 再更新内存。自动重试逐轮读取最新 source，状态落盘保留新地址；failed/stopped 需 Restart，当前解析不中断。最多 4096 个 x.pe，保持 endpoint 过滤与 private metadata 规则。已解析任务的原有运行态 peer 投递行为不变。定向 task_manager 63 tests、Web add-peer 9 tests 通过。

2026-09-17 peer/uTP 双向阻塞修复：生产 uTP stream 用单一状态 actor 独立推进收包、应用读写和重传，不等待整批 ACK 才交付 DATA。接收 backlog 总字节最多 1 MiB，发送连续重试最多 6 次、30 秒无 ACK 进展退出；应用 drop 后最多 5 秒收尾并释放路由。peer 写入时按原帧顺序保留最多 4 MiB 原始接收字节，不提前应用消息；Request 批次仍有统一截止时间且发送成功后记账。FIN/RESET 严格校验不变。完整验证见 docs/peer-full-duplex-repair-2026-09-17.md；本步尚未部署。

2026-09-17 uTP 零窗口恢复：发送窗口受阻时使用固定 Tokio 截止时间，入站 DATA/STATE 不重置恢复时钟；到期仍先处理排队 RESET。实际成功排队发送或执行恢复/探测后才重建期限，不修改拥塞窗口公式、远端流控和 wire 写时限。

2026-09-17 peer 写阻塞诊断：wire 写超时仅附加 message_id、frame_bytes、timeout_ms，保留 TimedOut 与原期限；uTP ACK/发送窗口等待超时记录连接 ID、窗口、在途包数、待交付队列和序号，不记录 payload。不得将此诊断视为 FIN/RESET 根因修复。

2026-09-17 实时速度平滑：v1/hybrid/v2 的显示采样使用 5 个完整的一秒窗口，权重从旧到新为 1/2/3/4/5，固定除以 15，缺失秒按零；首秒保持初始值；替代历史 2 秒硬移出窗口，避免间歇供数频繁跳零。累计流量、有效 block、整片提交与 checkpoint 记账不变；没有新 payload 最迟 6 秒归零，Stopped/Completed/Failed 快照立即归零。Web 仍在上次请求结束 1 秒后刷新，查询频率不得重置采样或重复计数。验证见 `docs/smoothed-transfer-rates-2026-09-17.md`。

2026-09-16 Tracker/流量/删除：Service 每 5 秒收集已解析公开任务的原始 Tracker 与已验证 TEX，过滤凭据、query/fragment、非公共路径和显式本机/内网 IP，去重原子保存公共库；不得用脱敏 UI URL 反推真实地址，不重启活动任务。Web 显示任务累计流量及 `/api/v1/traffic` 进程 payload 总量，进程计数不从 checkpoint 恢复、不因 Remove 清零。`DELETE ?deleteFiles=true` 仅允许终态任务，默认保留文件；持有路径 reservation 锁校验所有权，按 metainfo 删除 payload/本任务 partial 缓存，拒绝父目录 symlink，仅删除 leaf 链接，只清理空目录，失败保留记录供重试。实现与限制见 `docs/tracker-traffic-removal-2026-09-16.md`。

2026-09-16 peer 成功分级：握手仅记录连接证据，不清零候选失败历史。v1/hybrid/v2 出站 endpoint 租约携带会话结果；无有效新 block 的下载会话退出累计 30/60/120/240/480/600 秒退避，匹配请求的新 block 可恢复普通重连，但整片校验失败不得获得该奖励。shutdown、private scope 切换、做种及本地提交等待/错误不按零供数惩罚，显式 static peer 快速重连保持不变。公开 v1/hybrid 的 peer cache 另存 `last_verified_at`，仅在整片哈希、payload 同步和 checkpoint 后每会话一次更新；排序只使用该字段，旧 `last_successful_at` 保留为握手历史，旧 JSON 缺字段按无供数证据读取。详情见 `docs/peer-supply-evidence-2026-09-16.md`。

2026-09-16 正常停机的未完成 piece 缓存：v1/hybrid/v2 scheduler 在会话全部收尾后，将完整已收 block 写到下载根目录 `.rbittorrent/partial-pieces/<SHA256(task-id)>/<piece-index>.json`；不写入正式 payload、不设置 verified。停机时在途计划不受平时 64 片/32 MiB 缓存淘汰限制，按片串行落盘，文件 0600、新目录 0700、原子替换并同步目录。恢复按需读取、按当前 metainfo 验证长度/ExpectedPieceHash/block 布局与 SHA-256，再消费缓存；补齐仍须整片哈希，损坏或身份不匹配降级重下，不缓存半帧。I/O 不持有 shared mutex；落盘失败保留为任务 Failed，不能被停止状态掩盖。SIGINT/SIGTERM 均等待任务收尾，不再用内部 15 秒截止提前退出；SIGKILL/断电及外部 supervisor 强杀不保证最新缓存。实现与验证见 `docs/partial-piece-persistence-2026-09-16.md`。

2026-09-16 已建立 peer 排查：TCP 握手成功不等于拥有目标种子，随机 hash 同样应答后 RESET 的端点不得据此认定为有效供数者。半帧 EOF 仅增加 buffered_bytes、declared_length、message_id，保持 UnexpectedEof；uTP FIN 分发失败增加连接 ID、序号、ACK、phase 与队列数量上下文，不记录 payload，不放宽窗口或更改 EOF/RESET 优先级。现场已捕获连续 DATA 后远端 FIN 截断 Piece，具体证据、未解 FIN 窗口错误与诊断部署状态见 `docs/deployment-peer-session-cases-2026-09-16.md`。

2026-09-16 BEP 10 发送兼容：确认公开的下载会话首次同时公告 ut_metadata/ut_pex/lt_tex，metadata 解析阶段不额外开启 TEX，private 不公告 PEX/TEX。会话保存本地扩展表、metadata_size、监听端口、Tracker 摘要与 upload_only；后续 TEX 摘要及 upload_only 握手发送完整状态并保持 ID 不变，重复 upload_only 不重发。接收端仍按 BEP 10 增量合并，不为适配 libtorrent 改成覆盖语义。现场原因及验证边界见 `docs/qb-lan-discovery-disconnect-2026-09-16.md`；LSD 多网卡与 MSE 为独立待修项。

2026-09-15 peer 发现延迟：公开下载 DHT 的单响应 peers 经 256 项有界通道即时投递，每轮 endpoint 去重最多 4096，不等待整轮 lookup/announce/cache；IPv4/IPv6 get_peers 各最多 3 路滑窗。共享 DHT 可在惰性 acquire 后恢复已验证路由提示，find_node 重验后才入表，恢复最多 10 秒/3 并发/每族 512 项/输入 1 MiB 检查；缓存 worker 随最后 lease 取消，空表不覆盖旧提示。IPv6 无静态 seeds 时也使用动态路由表。首次空查询可在路由就绪后提前补查一次，距该轮开始至少 5 秒，其余保持正常周期；peer cache 始终按最近成功时间稳定排序，但不绕过普通候选退避、private 隔离或身份清除。实现及验证边界见 `docs/peer-discovery-latency-2026-09-15.md`，不代表公网供数问题已解决。

2026-09-14 发现来源与实时速度：详情按 DHT、PeX、LSD、TEX、普通 Tracker 顺序显示。任务级来源统计最多四项，区分等待、查询中、空结果、成功、失败与禁用；候选观察次数可重复，不等于连接数，TEX 单独统计 Tracker 候选与验证数。private/不可用来源不暴露历史结果；取消查询不得留下 updating 或覆盖较新结果。有效新 block 接收、上传 payload 成功写出后即计入 2 秒滚动速度窗口（250 毫秒桶），整片提交不得重复计速，verified 与 checkpoint 顺序不变。列表与已展开的活跃详情每次请求结束后间隔 1 秒刷新，详情关闭/终态/卸载取消轮询，不为折叠行额外拉取详情。完整测试 1573 passed / 8 ignored，Web 109 tests，严格 Clippy 及 Web lint/typecheck/build 通过；部署与实战见 `docs/discovery-detail-realtime-rates-2026-09-14.md`。下列部署 SHA 与验收数字属于各自历史阶段。

2026-09-14 用户授权 qB 并行对照只证明同一 swarm 两客户端均间歇供数，不作速度胜负结论。rb 同一 BitComet supplier 历史整片哈希失败需独立验证远端数据、部分缓存及组装；不得在抓取/回归前认定根因。证据见 `docs/qb-parallel-comparison-2026-09-14.md`。

BEP 5 Port（消息 ID 9，两字节端口）也允许在首次 Bitfield/Have All/Have None 前接收；只保持首次库存窗口，不跳过 Port 候选验证或 private 隔离，库存重复与 Have/数据前置限制不变。2026-09-14 新增任务端点实测 Port→Extended(0)→Bitfield，独立回归先失败后通过，194 项会话测试、完整 1567 passed / 8 ignored 与严格 Clippy 通过。当前 Debian SHA-256 `93ec79e4697a5e4d081aa2968af3ac9727c110d04a5887c739aecdb05ffdfdc6`，API/Web 正常；两个目标任务仍有供数停滞，不能沿用历史下载成功样本宣称当前恢复。用户手动停止的大任务不得自动恢复；最终验收见 `docs/dht-port-preamble-2026-09-14.md`。

公开普通 torrent 从磁盘缓存生成连接候选时只复用 endpoint，清除历史 peer_id 约束；保留磁盘历史身份，以及当次 Tracker/显式 peer 的身份校验。缓存仍走有界普通候选退避，private 不加载。

peer（含 Fast）的首次 Bitfield/Have All/Have None 接收可兼容前置 Choke/Unchoke/Interested/NotInterested；Have、库存声明及数据交换关闭首次窗口，重复初始库存仍拒绝。Fast 的 Request 等交换仍必须在库存声明后，Fast 账本与发送端排序不变。uTP 发送等待收到有效 FIN 后必须先交付已收 DATA；乱序 FIN 的缺口补齐后才发布 EOF，不得因 Closed/FinReceived 的写入错误丢弃接收队列。Closed 复用有界 linger 回应重复 FIN，不再发送新 FIN；RESET 仍优先中断。FIN 可以携带 payload 并同时确认本地 DATA；顺序时先交付 payload 再 EOF，乱序时最多缓存一份 FIN payload 并计入接收窗口，缺口补齐后交付；重复 FIN 不得重复交付，RESET 清除待收 FIN payload。STATE/RESET 的原有空载荷限制不变。2026-09-14 最终完整测试 1566 passed / 8 ignored，严格 Clippy 通过；Debian 当前部署 SHA-256 `6aafa9f03ba2cf5c8e6651b68a9a6bbb23ef5681e87c13b42b842e298a7fa9c6`，无 Tracker、合成旧 peer ID 的缓存启动公网测试 556 片独立哈希及冷恢复通过。正式 5 分钟观察两个未完成任务新增 438/6 片，八类目标协议错误为零，API/Web 正常。现场复现与验收见 `docs/peer-connection-final-repair-2026-09-13.md`。

BEP 10 扩展握手接收端可兼容顶层与嵌套字典键乱序，但必须拒绝非相邻重复 key，保留整数、字符串长度、结构、字段类型及尾随数据校验。仅 ExtendedHandshake 的五个字段读取入口使用专用 decode_peer_extension；普通 decode、decode_prefix、location_value 和 torrent/metainfo/raw info hash 路径仍严格排序，发送端仍输出规范字典。PEX/TEX、DHT 和 metadata header 不隐式放宽。本段仅描述扩展握手兼容；后续初始库存控制消息前置兼容见上段。2026-09-13 本步完整回归 1558 passed / 8 ignored，严格 Clippy 通过；当时 Debian 部署 SHA-256 `05d7ca7acf97f69d6e434a05656b7b1923b243bdc322aace830cf3540eeae7ff`，隔离公网 11 片独立哈希及冷恢复通过，API/Web 均已恢复。验证与真实端点的后续限制见 `docs/extension-handshake-compatibility-2026-09-13.md`。

公开普通 v1/hybrid `.torrent` 解析确认非 private 后应加载本 hash 已持久化的合法 peer 候选，经有界发现通道进入普通退避池，不得转成显式 static peer；缓存读取错误降级为无缓存，private 不使用此入口。

公开普通 v1/hybrid `.torrent` 即使没有 metainfo `nodes`，也必须查询下载所持有的共享 DHT 路由表；`nodes` 仅作 bootstrap 提示。完成 metainfo/private 检查后后台查询并按 token announce，每轮完成后间隔 60 秒重试以覆盖冷 bootstrap，不阻塞 prepare、不重建共享节点。候选继续进入有界队列、统一 endpoint 过滤和退避调度。合并 LSD/DHT 接收器必须在下游关闭时释放闲置上游，使 Stop/drop 取消查询及间隔等待，不停止其他 DHT 使用者。magnet metadata 隐私规则和纯 v2 路径保持原约束。历史 DHT 修复验收：2026-09-13 本步回归 1555 passed / 8 ignored，严格 Clippy 通过；正式部署 SHA-256 `a3af50126f74667cbe5a1fb6b245a981c1e58e097c75241b193d729fc6cb6547`。现场、部署及证据见 `docs/public-torrent-dht-recovery-2026-09-13.md`。

历史基线：2026-09-13 下载流水优化最终验收：lib 1391、service 78，全部默认与集成测试 1553 passed / 8 ignored，严格 Clippy 通过；Debian 已部署 SHA-256 `8fa06704d0800a98b6b7b85fcb6ed52360d584c7176bbde9ece981626776d9b9`。性能、两次现场收尾问题及回滚状态备份见 `docs/download-pipeline-results-2026-09-13.md`；旧阶段段落中的计数和“待实现”均属历史快照。

v1/hybrid 生产 checkpoint 使用 version 2 动态进度与 `.checkpoint-meta/<SHA-256>.json` 不可变元数据引用，manifest/sidecar 各自邻接元数据目录；旧完整 pretty/compact JSON 必须可读，恢复仍从 payload 重验。blob 先持久化并 sync 目录，再原子发布进度；目录 0700、文件 0600，冷读校验 SHA-256 并拒绝 symlink。元数据内存缓存最多 16 项，移除任务仅删除恢复引用，未引用 blob 暂作为缓存保留，不得误删其他任务共享的 blob。回滚旧二进制必须同时恢复升级前 manifest 与 sidecar。`checkpoint-bench` 只读 fixture 并写专属临时目录，支持 `concurrent split` 测量。

共享 v1/hybrid/v2 session 的网络发送与 payload I/O 不得持有 torrent shared mutex。piece 用固定 8 路提交锁完成 hash、write/flush/sync_data，相同索引严格同路互斥，不同片有界并行；再短锁逐片增加累计计数及合并 verified/claims/广播，并在后续 wire 动作前 checkpoint；private scope 变更与 Stop 要等待在途提交收尾；最后完成片必须在发布完成前物化空文件、symlink 和 executable 属性。每个 session 最多 active + 一个预取 piece，预取要求两片合计不超过 4 MiB，共用最多 128 及远端 reqq 请求上限；多 peer 初始调度先公平分片，获得有效 block 后才预取。所有退出路径释放本 session 的全部 claims。断线部分 piece 缓存最多 64 片且按完整 piece 容量计最多 32 MiB，仅接收不完整计划，完整坏片不得复用；下个 claimant 只请求缺失 block，最终仍做整片哈希。unchoked 单个请求超过 60 秒也触发退出，其他 block 进展不能掩盖它；非 Fast 重发刷新时间，Fast 不重发。单次 wire 写及 Request 批次最多 10 秒（或更小配置时限），失败后关闭会话，不能在部分帧之后重试。会话退出汇总 accepted/committed bytes、payload 排队/I/O、checkpoint 等待与 transport，uTP 保留有界 driver 原因；不保存每 block 明细。

下载任务从 BEP 5 Port 收到的 DHT 验证候选使用最多 256 个 pending endpoint 的非阻塞通道，去重及结果最多 4096 项；Stop 必须取消当前 ping 等待并丢弃待验证队列，不得等全部超时后才结束任务。此限制仅属于下载辅助验证，不能限制采集目录或停止其他使用者共享的 DHT 节点。

Tracker 的聚合、普通 tier、周期、本地发现和 Completed/Stopped 公告必须共用 attempt guard；批量事件的 guard 要随响应保存到结果处理完成。任一 future 因预算或取消丢弃后不能留下 updating，旧 attempt 的取消不能覆盖较新 attempt 的状态。

接收 BEP 11 PEX 的合法空 dictionary 或空联系人列表必须作为无变化处理，不能终止供数 peer。compact 地址先保留原始位置并验证 flags 长度与原始数量限制，再过滤零端口、未指定、广播与多播地址；合法地址与 flags 不得因过滤错位。接收的重复联系人按 endpoint 幂等去重并保留首次 flags，原始数量限制先于去重执行；发送端继续拒绝重复。空结果不进入 session 的发现队列。畸形字节布局、数量超限等错误仍有原有边界，不得一概吞掉所有协议错误。

v1/hybrid 与纯 v2 出站 peer 统一使用最多 4096 项候选池，连接或握手失败按 30/60/120/240/480/600 秒封顶退避，首次尝试的新 endpoint 优先，重复发现不能绕过冷却。连接任务向 session 移交 endpoint lease，正在连接或存活的 endpoint 不可重复入队；成功清除失败计数，成功后断线释放 lease 并延迟 30 秒重新可尝试。显式静态 peer 保留既有快速重试语义。private Tracker 切换必须撤销旧候选及旧 generation 的连接；同一 scope 的临时失败或空响应不清空重试历史。待连接池、失败历史、session 结果历史和磁盘 peer cache 均最多 4096 项，peer cache 输入最多 8 MiB；这些边界不得限制采集目录 hash 入库。

共享下载状态记录最近有效新 block：v1/hybrid 即使连接数已满，60 秒无 block 仍允许按 30 秒周期补充发现；纯 v2 连接尝试最多 16 并发，活动连接不阻断 Tracker/DHT/PEX 候选补充。未完成的 session 在有在途请求且 unchoked 时按既有 60 秒 snub 判定退出，其他连续 180 秒无有效 block 的下载连接也释放 claims；重复 Piece/KeepAlive 不刷新时钟，做种态不淘汰。

下载 Request 窗口初始 16，随有效 block 增长但最多 128，且不得超过远端 BEP 10 `reqq`。未发出的请求不进入 Fast/snub 账本，也不得发送 Cancel；补充 Request 必须在可取消的读取 select 之外执行，避免未来取消丢失已记账但未写出的请求。Fast Cancel 保留迟到 Piece/Reject 的协议账本，累计账本有明确上限。uTP 优先策略给予 500 毫秒先发机会后启动 TCP，uTP 最多保留 3 秒完成重传；先成功传输获胜，整个竞速仍受连接总预算限制。

真实客户端对照必须同时核对任务是否处于做种/运行态，不能以“全部分片已完成”推断其会回应握手。2026-09-13 的 qBittorrent 任务保存了全部 5337 片但 paused=1；可用独立配置、只读数据挂载的临时同版本实例验证互操作，并保留原任务状态。当前验收为 lib 1371、service 78、全部默认测试与集成测试合计 1533 passed / 8 ignored，严格 Clippy 通过；同机隔离实例连续 1663 个 2 MiB 分片及独立 10 片 SHA-1 复核成功，不代表公网 swarm 下载已恢复。

采集目录不得设置记录条数或持久化待处理队列数量上限；网络并发和内存 peer 缓存必须独立有界，不能以缓存容量阻止 hash 入库。原始 metadata 总量默认不限，单份上限默认 4 MiB 且可配置；显式配额不足须持久化暂停领取，不能无限拉取后保存失败。修改配置先停止旧 worker，再原子保存并重启，不重建共享 DHT。失败记录清理仅按显式保留天数删除过期 retry_wait，不删除 ready。未知 20-byte wire hash 不预判版本；按原始 info 校验 v1 SHA-1 或 v2 SHA-256 前缀，保存完整 v2 身份，hybrid 校验两种文件布局并合并别名。目录 ready 仅表示 info 校验完成，v2/hybrid 下载必须由已有 magnet 生命周期补齐 piece layers，不得伪造完整 torrent。

采集器默认关闭；旧 enabled 设置、`--dht-listen` 和 bootstrap 参数不得隐式启动嗅探，来源开关首次全部 false。下载任务和采集器通过惰性共享入口使用同一 DHT 节点；LSD 按地址族共用 socket，下载 router 只分发已注册 hash，采集通过有界广播订阅公告，观察到的 hash 不得自动注册或公告。CollectorManager 的 Stop 只取消并等待采集 worker，释放自己的订阅和服务句柄；下载使用者仍持有句柄时网络服务继续运行，最后一个使用者退出后释放资源。来源变更不得重置共享 DHT 节点及路由表。目录读取不启动网络。公共 Tracker 回退只接受 Manager 已解析为公开 v1/hybrid 的 hash，未知/pending/private 禁止；PEX 只扩充当前 hash 的有界候选。

## 项目目标

这是一个面向 Rust 初学者的 BitTorrent 下载器练习项目。

- 按 BEP 逐个学习和实现协议，本地计划内 BEP 03、BEP 20、BEP 23、BEP 12、BEP 15、BEP 10、BEP 9、BEP 11、BEP 53、BEP 5、BEP 32、BEP 7、BEP 14、BEP 47、BEP 29、BEP 28、BEP 24、BEP 21、BEP 22 和 BEP 25 已完成；多 torrent 并发下载也已完成。
- 协议正确性和可理解性优先于代码抽象、性能和功能数量。
- 所有计划内 BEP 完成后，再集中进行代码重构与性能优化。

## 协作方式

1. 每次只推进一个范围清晰、可以独立测试的小步骤。
2. 开始编码前，先说明该步骤解决什么问题、对应的协议字段/字节布局和 Rust 知识点。
3. 默认由学习者编写核心代码；agent 提供文件定位、数据结构建议、伪代码、测试案例和 review。只有用户明确要求代为实现时，agent 才直接完成实现。
4. 每一步都先写或补充测试，再只运行与本次改动直接相关的定向测试；当前 BEP 分支开发结束、准备收尾时才运行完整 `cargo test` 和全部集成测试。网络交互优先使用本地 fixture 或本地 mock，避免测试依赖公网 tracker/peer。
5. 不提前引入复杂架构、泛型抽象或性能优化。若发现优化机会，记录下来，暂不打断当前协议实现。
6. 保留用户尚未提交的改动，不覆盖、不回滚、不顺手重构无关代码。
7. 协议字段必须区分“原始字节”和“文本”；哈希、peer id、pieces、wire payload 不得经过 UTF-8 或 URL 文本往返。
8. 每个新 BEP 开始实现前，先从合适的已验证基线新建独立分支；分支使用 `bepNN` 命名（例如 `bep03`、`bep20`），不要直接在其他 BEP 的分支上混入实现。

Magnet metadata peer 在缓存、显式参数、Tracker 与 DHT 来源合并后必须经过统一 endpoint 过滤；零端口、IP 未指定地址、IPv4 广播地址和 IPv4/IPv6 多播地址不得进入连接尝试或写回 peer cache。域名以及公网、局域网、loopback 和 IPv6 单播地址保持可用。

Magnet Tracker bootstrap 必须受 20 秒整体预算约束，以原 tier/index 顺序进入最多 16 个并发尝试的滑窗，单 endpoint 网络预算为 3 秒；首个返回可连接 peer 的响应获胜，只在其原 tier 内提升，全部为空时按原始顺序保留最早的真实成功响应。HTTP/UDP Tracker 尝试均包含在整体预算内；HTTP Tracker 同时保留连接、读取、总时限和 256 KiB 流式响应上限。source-bound UDP 客户端池的目录锁只能用于取得 `(tracker, source IP)` 句柄，不得跨 DNS 或网络 `await`，不同 endpoint 必须保持真正并发。所有成功发送 Started 的 endpoint 都必须先登记到统一 session registry，prepare、正常下载和退出清理均从同一 registry 发送 Completed/Stopped。Tracker、magnet、公共列表及 HTTP/Web seed URL 的日志和错误不得暴露 credentials、任何长度的 path passkey、query 或 fragment，只能使用脱敏后的 origin/source 标签。metadata 尚未揭示 private 状态时，只有真正 trackerless 且没有显式或缓存 metadata peer 的 magnet 才可使用 DHT 寻找 metadata；已有 Tracker 或其他 metadata 来源失败不得回退 DHT，以免 private swarm 在确认前泄露。metadata 候选下载最多并发 8 个，并统一复用支持 hostname 的 `OutboundPeerConnector`，从而继承 uTP 优先、TCP 回退和可选 MSE 策略。

公开 magnet 命中 metadata cache 后也必须复用同一有界 Tracker 生命周期，不能退回逐项串行 announce：缓存 peer 与 DHT 转发应立即进入 peer service，Tracker bootstrap 与之并行；pure-v2 已有 metadata/initial peer 时也必须先启动该 peer session，并继续在后台驱动 Tracker Started 与 DHT announce。peer replenishment 只有得到可连接 peer 才算获胜，前置 empty-success 不能截断后部候选；周期 announce 则允许真实 empty-success 作为合法响应，并继续受单 endpoint 与整体预算约束。普通 `.torrent` 与 private torrent 保持 BEP 12 tier 顺序，不启用该 magnet 竞速模式。

CLI 的 source inspection 与 v1/v2 prepare 必须可被 Ctrl-C 或预先发出的 shutdown 打断；shutdown watch sender 被意外释放本身不应伪装成用户取消。prepare 开始后到 runner 成功接管前，调用方必须持有相同 TrackerManager、peer ID 与有界 Stopped cleanup；取消、prepare 错误、注册冲突或启动失败都要清理已经发送的 Started，成功交接后才由 runner 负责最终 announce。peer/discovery batch receiver 在未 shutdown 时关闭必须显式报错，shutdown 期间关闭才是正常收尾；周期 Tracker 或补充发现的临时传输失败应降级并继续既有 peer 生命周期。待连接 peer 队列必须有确定上限、endpoint 去重和溢出处理，不能让 Tracker、DHT、LSD、PEX 或 TEX 持续推高内存。

恢复状态中的 verified piece 只是待验证声明：v1（包括已取消选择的历史 piece）与纯 v2 都必须从实际 payload 重新读取并校验哈希，缺失、短读或不匹配时清除完成位并重算选择进度，累计 `downloaded` 不回退。恢复读取前必须逐级拒绝普通 payload 的父目录或 leaf symlink，并拒绝超过 metainfo 精确长度的文件；BEP 47 只允许 metainfo 声明的 symlink，且必须核对其相对 target。完成布局要安全物化零字节普通文件。没有有效恢复状态时，v1 必须拒绝覆盖既有 payload 或穿越 symlink；fresh v2 只能接管布局完整且全部 piece 哈希正确的既有 payload，否则拒绝。同一进程内所有 v1、hybrid 与纯 v2 FileManager 必须按 canonical 下载根目录和非 padding payload 路径共享原子 reservation，不同 torrent identity 不得写入同一路径；终态任务移除后必须按 owner 释放 pure-v2 reservation。piece 提交顺序固定为 hash 验证、payload flush/`sync_data`、内存 verified、checkpoint；HTTP Seed 与 WebSeed 也必须在每个成功 piece 后立即执行同一 checkpoint，不能等整个 seed 批次结束。checkpoint JSON I/O 不得持有 torrent shared mutex，运行期和停止期的并发快照必须单调合并完成位及累计计数，而恢复重验清位继续使用精确保存。peer cache 的连接成功与 DHT 候选合并必须在同一写锁内完成 load/merge/save，不能由并发 read-modify-write 相互覆盖。原子状态写必须使用同目录唯一临时文件、`create_new`、flush/`sync_data` 和 rename，不能跟随可预测临时 symlink；Unix 上可能保存 passkey/source 的 v1 manifest/sidecar、pending task 与 Tracker registry 的旧文件、新临时文件和成品都必须仅 owner 可读写。

## 协议资料

- 本地资料目录：`/home/user/Documents/obsidian/BitTorrent/BEPs`
- 实现时以英文原文（如 `bep_0003.md`）为准，中文翻译（如 `bep_0003.zh.md`）用于辅助理解。
- 若本地资料与测试或现有代码冲突，先指出冲突并解释，再决定修改方式。

## 当前阶段

详细状态和路线见 `docs/learning-roadmap.md`。本地计划内 16 个 BEP 已全部完成并提交；首轮集中 Clippy 重构及 BEP 29 生产下载接入已完成。TCP/uTP 通过 `PeerTransport` 复用同一 peer lifecycle，出站策略为 uTP 优先、TCP 回退；`TorrentTaskManager` 内所有 torrent 共用一个 UDP socket/listener actor，该 UDP listener 与共享 TCP listener 使用同一端口，并在入站 uTP handshake 后按 raw info hash 路由到 torrent。取消中的 SYN route、peer keep-alive、未知入站 torrent、listener 释放、完成/停止 announce 与多 torrent 状态落盘竞态均有回归测试。严格 `cargo clippy --all-targets -- -D warnings` 已零 warning。离线 uTP stream soak 覆盖双向 1 MiB 传输、DATA/ACK/FIN/FIN-ACK 丢失，以及 shutdown 后立即 drop 与 drop-only 的可靠关闭；六项均通过。第一阶段路线图已经闭环；第二阶段公网 DHT bootstrap、BEP 52 v2/hybrid、UPnP IGD/NAT-PMP/PCP 与 MSE/PE 已全部完成。MSE 支持 TCP initiator/responder、RC4 全流加密、共享 inbound/outbound peer lifecycle、CLI `--mse` 加密优先/明文回退，以及 v1/v2 raw 20-byte wire info hash 路由；真实 TCP peer 与 WebTorrent `bittorrent-protocol` 互操作均已验证。第三阶段入口重构已完成，`main.rs` 仅剩 17 行；本轮性能分析也已闭环。MSE 16 KiB 写吞吐由约 451.62 提升至 948.42 MiB/s；Piece codec 达 31+ GiB/s，不是热点；v2 SHA-256/Merkle 启用 arm64 后端后由约 318 MiB/s 提升至约 1.99 GiB/s，不再需要并行哈希；1 MiB piece 组装由约 59.62 降至 34.64 µs，peer 读缓冲现预留一个 16,397-byte 标准 Piece 帧。完整默认回归现有 1044 个通过、8 个外部实战 ignored。多 peer 调度、rarest-first 和 endgame 会改变下载策略，属于后续功能阶段，不作为本轮等价性能优化。

第四阶段的 rarest-first 已在 `codex/rarest-first` 完成。现有多 peer 会话并发与 claim 排他机制无需重做；`PieceAvailabilityCounts` 以 session ID 保存每个 peer 的完整快照，从握手阶段预读 bitfield 及后续 bitfield/have 幂等更新副本数，并在正常断线、错误、shutdown 或 private tracker 切换时撤销贡献。`PieceClaims::claim_rarest_selected` 在用户选中、当前 peer 拥有、未完成且未领取的 pieces 中选副本数最少者，同值按索引排序。v1 与 hybrid 的共享多 peer 生产路径已启用；纯 v2 runner 仍是单 peer 串行，没有同时在线的可比 peer 集合，待其独立完成多 peer 并发后才能应用同一策略。完整默认回归现有 1052 个通过、8 个外部实战 ignored。

BEP 11 PEX 已完成：支持 IPv4/IPv6 wire 编解码、接收候选调度与安全过滤、按分钟限频的发送生命周期、可靠 added/dropped 状态，以及基于 BEP 10 `p` 的可连接入站地址；本地实战探针已验证远端扩展 ID 和监听端口。

Endgame 已在独立分支 `codex/endgame` 完成。只有所有选中且未完成的 piece 都已在途时，`PieceClaims` 才允许同一 piece 的一个额外 claim；候选仍按稀有度及索引排序，每块最多两个并行 claim。v1/hybrid 共享多 peer session 在普通 claim 耗尽后会发送重复 Request；首个通过哈希校验并成功落盘的 session 原子完成该 piece，并通过共享完成事件通知其他 session。败者只为尚未收到的 block 发送 wire Cancel，忽略已经抵达的重复数据，并立即继续调度下一块；事件积压时以共享完成 bitmap 兜底。纯 v2 runner 仍是单 peer 串行，因此暂不存在可触发 endgame 的并发下载。完整默认回归现有 1058 个通过、8 个外部实战 ignored。

第五阶段纯 v2 多 peer 调度已在 `codex/v2-multi-peer` 完成。`SharedV2DownloadState` 统一持有 `V2FileManager`、claims、按 session ID 维护的 availability 计数和完成 broadcast；`run_v2_peer_sessions` 管理并发上限、task 生命周期、活动数和结果汇总。生产 `run_prepared_v2_torrent` 会并行接纳 outbound TCP/uTP 与 routed inbound ready sessions，并复用 rarest-first 和 endgame：首个有效 piece 落盘后广播完成，败者发送缺失 block 的 Cancel，忽略迟到 Piece。双真实 TCP peer 通过 barrier 证明生产连接并发且分别领取不同 piece；完整默认回归现有 1066 个通过、8 个外部实战 ignored。

第六阶段上传 choking 已在 `codex/upload-choking` 完成。torrent 级 `UploadSlotRegistry` 记录每个 session 的 interest、最近 10 秒 Piece payload 贡献和独立 `watch<bool>` 目标；4 个 regular slots 按贡献降序选择，同值按 session ID，regular 集合外另有一个每 30 秒轮换的 optimistic slot。v1/hybrid 与纯 v2 共享 scheduler 驱动重选，session 在不持有 registry mutex 时发送 Choke/Unchoke；断线、错误、shutdown 和 private tracker 切换都会撤销注册。三 peer duplex wire 已验证 optimistic rotation；完整默认回归现有 1074 个通过、8 个外部实战 ignored。

第七阶段做种态 choking 已在 `codex/seeding-choking` 完成。`UploadSlotSelector` 显式区分 Downloading 与 Seeding：下载态保持最近贡献排序；做种态在 interested session ID 圆环上按 regular slot 数量逐轮前进。共享 registry 在 `left == 0` 时切换做种态，清空旧贡献和轮换状态，并由 v1/hybrid/v2 scheduler 每 10 秒推进 regular 轮次、每 30 秒轮换 optimistic；Interest/退出只填补空位，不意外推进轮次。三 peer duplex wire 已验证 Choke/Unchoke 公平切换及退出清理；完整默认回归现有 1079 个通过、8 个外部实战 ignored。

第八阶段 peer snubbing 已在 `codex/peer-snubbing` 完成。`PeerSession` 对首次发送的逻辑 Request 计数，unchoke 重发只重启 60 秒等待窗口；只有 assembler 接受的匹配且此前缺失 Piece block 才消耗请求并刷新进展，错误、其他 piece 和重复 block 不会解除 snub，endgame Cancel 会撤销对应在途项。v1/hybrid/v2 session 每秒向共享 upload registry 发布状态，有效 block 立即恢复；下载态 regular slots 排除 snubbed peer，但 optimistic slot 仍允许其恢复，做种公平轮换不受影响。相同状态和相同 slot target 不产生无效 watch 唤醒。完整默认回归现有 1088 个通过、8 个外部实战 ignored。

第九阶段 BEP 6 Fast Extension 已在 `bep06` 完成。所有 TCP/uTP、v1/hybrid/v2 出入站 session 均协商 `reserved[7] & 0x04`，使用 Bitfield/Have All/Have None 唯一初始 availability 声明；fast Request 账本保证 Piece/Reject 对应并容纳 Cancel 竞态，Choke 会在保留 Allowed Fast 请求的同时显式拒绝其他排队请求。Allowed Fast 按远端 IPv4 `/24` 与 raw wire info hash 的规范 SHA-1 算法生成默认 10 项，IPv6 不生成；Suggest Piece 会优先调度但仍服从选择、完成、availability 和 claim 约束。真实 TCP loopback 已验证协商、Have None 和官方向量一致的 Allowed Fast 集合。完整默认回归现有 1101 个通过、8 个外部/公网实战 ignored，严格 Clippy 零 warning。

第十阶段 BEP 16 Superseeding 已在 `bep16` 完成。显式 `--super-seed` 仅接受 `left == 0` 的完整 torrent；v1、hybrid 与纯 v2 在握手阶段伪装为无库存，Fast peer 收到 Have None，随后每个 session 只通过 Have 和可选 Suggest Piece 暴露一个 assignment。torrent 级 registry 复用 peer availability 快照，只有接收者拥有且另一在线 peer 也出现同一 piece 才推进；未暴露 piece 不可上传，切换和退出都会清理旧请求、快照与通知。真实 TCP loopback 已验证 Have None、Have、Suggest Piece 顺序，完整默认回归现有 1116 个通过、8 个外部/公网实战 ignored，严格 Clippy 零 warning。

第十一阶段 BEP 17 HTTP Seeding 已在 `bep17` 完成。v1/hybrid `.torrent` 顶层 `httpseeds` 解析为经校验的 HTTP(S) URL；请求携带 raw 20-byte info hash 和 piece index，200 body 有严格长度上限，503 正整数秒数最多重试三次。HTTP seed 在 peer session 前预填 selected/unfinished 完整 pieces，v1 走 SHA-1，hybrid 走 SHA-1/SHA-256 双校验，验证成功后才由 `FileManager` 落盘；失败 piece 保留给常规 peer。真实 loopback HTTP server 已贯通元数据、请求、哈希和落盘，完整默认回归现有 1123 个通过、8 个外部/公网实战 ignored，严格 Clippy 零 warning。可选 `ranges` 未使用，客户端始终请求完整 piece。

第十二阶段 BEP 19 WebSeed 已在 `bep19` 完成。顶层 `url-list` 兼容单 URL/列表，当前按规范忽略未支持的 FTP；HTTP(S) 单文件目录补 name，多文件逐段追加 name/path。Range 请求只接受起止、声明长度和实际 body 全部匹配的 206；跨文件 piece 按既有映射分段请求，padding 补零，v1/hybrid 哈希成功后才落盘，哈希失败弃用镜像，其他失败保留给 seed/peer 回退。真实 loopback 已验证生产单文件和跨两文件 piece，完整默认回归现有 1131 个通过、8 个外部/公网实战 ignored，严格 Clippy 零 warning。FTP 与长 gap 批量 Range 未实现，当前按 piece/file chunk 请求。

非 BEP 的公共 Tracker 列表发现已完成。CLI `--public-tracker-list <HTTPS-URL>` 使用 15 秒超时和 256 KiB 流式上限获取纯文本列表，只保留 HTTP(S)、WebTorrent WS(S) 与带端口 UDP tracker，去除非法、含凭据、fragment、超长及重复 URL，不限制解析后的条目数量。公共条目作为单个最低优先级 fallback tier 接入 v1、hybrid 与纯 v2 torrent/magnet，不改写元数据；magnet 仅在 metadata 到手并确认公开后合并，BEP 27 private torrent 完全禁用。列表失败只记录 warning。

可用 Tracker 注册表已在 `codex/tracker-registry` 完成。公开 torrent 运行中实际 announce 成功的 URL 及最近成功时间会并发安全、原子地写入 `.rbittorrent/trackers.json`，后续启动将历史已验证地址与本次外部静态公共列表合并为 fallback 候选；静态候选只有成功后才持久化。首次、周期、completed、stopped 共享 tracker manager 成功观察点，magnet bootstrap 成功项在 metadata 确认公开后补登记。BEP 27 private torrent 不加载候选、不挂观察器、不写全局注册表。注册表最多保留最近 4096 项。

Tracker 健康管理已在 `codex/tracker-health` 完成。注册表用向前兼容字段保存连续传输失败次数与下次重试时间，按 1/5/15/60 分钟退避；成功清零，冷却期跳过，连续失败至少 5 次且超过 30 天未成功才淘汰。本次运行另有内存冷却覆盖尚未入库或刚淘汰的静态候选。明确 `failure reason` 不惩罚端点全局健康，`stopped` 失败也不计入；private torrent 仍完全隔离。

BEP 28 Tracker Exchange 已在 `bep28` 完成。公开 v1、hybrid 与纯 v2 peer 通过 BEP 10 `lt_tex` 交换 verified tracker；binary `tr` 按规范化、排序、拼接后的 SHA-1 计算，相同摘要省略首个全量消息，后续 `added` 至少间隔 120 秒。会话独立检查共享 verified 快照，所以后台 announce 晋升在连接空闲时也会传播。远端 URL 按 session 维护为未验证候选，torrent 级最多保留 4096 个不同候选；来源仍在时，候选请求失败或被拒绝后按 1、5、15、60 分钟退避，后续每次最多等待 60 分钟再进入可选队列。仅候选自身 announce 成功后才晋升、传播并写入全局 Tracker 注册表。最后一个来源退出时清除候选及其重试状态。外部公共列表和全局历史地址只是本地 fallback，不会在当前 swarm announce 成功前进入 TEX。仅靠 DHT/LSD/显式 peer 启动的 trackerless v1/hybrid 静态生命周期也运行同一候选探测，并将成功响应的 peers 回流连接调度。private torrent 完全禁用 TEX。完整默认回归现有 1163 个通过、8 个外部/公网实战 ignored，严格 Clippy 零 warning。

BEP 24 Tracker Returns External IP 已在 `bep24` 完成。HTTP Tracker 成功响应中的可选 `external ip` 以 4 字节 IPv4 或 16 字节 IPv6 packed binary 严格解析并保存在 `TrackerResponseSuccessInfo::external_ip`；缺失字段兼容，错误类型或长度拒绝。TrackerManager 会记录每次成功观察，多 source 合并仅保留无冲突地址；观察值不会直接改写监听、NAT 映射或对外通告。UDP Tracker wire 不含该字段，因此转换结果为 `None`。完整默认回归现有 1166 个通过、8 个外部/公网实战 ignored，严格 Clippy 零 warning。

BEP 21 Extension for partial seeds 已在 `bep21` 完成。v1/hybrid 与纯 v2 在 `left == 0` 且选择集合同时包含选中和未选中 piece 时进入 partial-seed 状态；远端确认 BEP 10 后发送 `upload_only=1` 扩展握手更新。HTTP Tracker 的初始、fallback、周期与完成 announce 持续使用 `event=paused`，显式 stopped 优先；BEP 15 UDP 没有 paused 事件码，因此兼容映射为 0。当前没有 scrape 客户端，`downloaders` 字段暂不适用。完整默认回归现有 1171 个通过、8 个外部/公网实战 ignored，严格 Clippy 零 warning。

BEP 22 Local Tracker Discovery 已在 `bep22` 完成。显式 `--local-tracker-discovery` 仅对公开 v1、hybrid 和纯 v2 生效；BEP 24 公网地址经严格公网单播过滤后执行 PTR，并从具体主机域名逐级查询 `_bittorrent-tracker._tcp` SRV。发现的 HTTP Tracker参与完整 announce 生命周期和 peer 合并，但只保存在 torrent 当前内存，不写全局注册表、不通过 TEX 传播、不改 metainfo；失败不阻断原发现路径，private torrent 在 Manager 层强制禁用。完整默认回归现有 1179 个通过、8 个外部/公网实战 ignored，严格 Clippy 零 warning。

BEP 25 Alternate Cache Discovery 已在 `bep25` 完成。启用本地 Tracker发现时，只有 BEP 22 的 SRV 路径全部无结果才逐级查询 `bittorrent-tracker.<domain>` A/AAAA；首个命中主机名转为普通 HTTP Tracker并复用相同 announce 生命周期。客户端外部地址仍要求公网单播，ISP 缓存地址允许位于内网；private、全局注册表、TEX 和 metainfo 隔离规则保持不变。完整默认回归现有 1181 个通过、8 个外部/公网实战 ignored，严格 Clippy 零 warning。

统一调度 inbound 和 outbound session 的入口及结果类型分别命名为 `run_peer_service`、`PeerServiceResult`；`run_inbound_peer_service` 仅保留为面向 inbound/initial sessions 的便捷包装。

程序入口开始拆分为 CLI 与 service 两种形态：现有 CLI 专属模块集中在 `src/bin/rbittorrent/`，可复用的下载、协议、任务管理和持久化代码继续保留在 library crate。`src/bin/rbittorrent-service/` 已提供默认仅监听 `127.0.0.1:3000` 的 Axum 骨架，通过 `AppState` 持有 `TorrentTaskManager`，并提供健康检查、任务列表、单任务详情、使用 service 统一下载目录的任务添加、停止任务以及移除终态任务记录 API；列表和详情复用同一个包含名称、字节统计和速度的 DTO，前端进度必须由 `left` 与 `total` 推导，不能把累计流量 `downloaded` 当作唯一完成字节。移除操作只接受 stopped/completed/failed，并删除 manager 记录、受管 source 映射和 v1/v2 恢复状态；下载得到的内容文件始终保留，running/stopping 必须返回类型化冲突。Manager 记录已消失但同 ID 恢复元数据尚存时，重复 DELETE 必须继续清理并返回成功；完全无记录和元数据才返回 404。后续 API 必须继续复用 manager，不得复制 torrent lifecycle，未加入认证前不得默认监听非 loopback 地址，也不得允许请求直接选择任意服务端下载路径；Web 错误映射必须依赖 manager 的类型化错误，不得匹配错误文案。

前端位于独立的 `web/` 工程，使用 React/TypeScript 与 Vite/Vinext；开发服务器固定在 `127.0.0.1:5173`，并将 `/api` 代理到本地 service 的 `127.0.0.1:3000`。前端测试使用独立 `vitest.config.ts`，避免加载 Cloudflare/Vinext 生产插件；每个小步骤必须同时通过 `npm test`、`npm run lint`、`npm run typecheck`，阶段收尾再执行生产 `npm run build`，不能用运行时测试代替 TypeScript 编译检查。服务器响应必须先做运行时形状校验，连接失败、非 2xx 或错误 payload 都按离线/错误状态处理。Torrent 列表进度使用 `(totalBytes - min(leftBytes, totalBytes)) / totalBytes`，不能使用可能因重试而超过总大小的累计 `downloadedBytes`；零字节任务只有 completed 且 left 为零时显示 100%。添加任务只向 service 发送规范化后的 `source`，下载目录继续由 service 控制；成功后应刷新列表。停止操作只对 running 状态开放，task ID 必须作为单个 URL path segment 编码，成功后刷新列表，失败优先显示 service 的结构化错误消息。stopped/completed/failed 任务提供两次点击确认的 Remove 操作；第二次确认旁必须向普通视觉用户明确说明任务状态会删除而下载内容保留，不能只把该信息放在 `aria-label`。列表仅在存在 running/stopping 任务时以 1 秒间隔轮询，必须在上次请求完成后再安排下一次并在组件卸载时清理；全部终态或空列表停止轮询。单任务详情按用户展开动作懒加载并复用列表基础字段校验，不得在每轮列表刷新时为每项额外发送详情请求；`startedAt` 是 manager 登记任务时记录的 Unix 秒时间戳，`downloadPath` 由任务 `dir_path` 与 torrent name 组合，两者只由详情 DTO 暴露且均为只读。`sourceType` 在 manager 接收原始 source 时分类为 magnet/http/torrent_file；没有原始 source 的低层启动明确使用 unknown。详情的 verified/selected piece 计数只统计用户选中集合；peer 活跃数仍只存在 runner 内部 watch 通道，未建立可靠共享快照前不得复制计数器。ETA 仅由当前 `leftBytes / downloadBytesPerSecond` 向上取整推导，剩余为零显示 Done，速度为零显示未知，不作为持久化状态。全局汇总从同一列表快照派生；任务总数包含所有状态，活动数及总速度只累计 running/stopping，避免终态残留速度污染统计。All/Active/Stopped/Completed/Failed 筛选只改变可见行，不得改变完整列表汇总或基于完整列表的轮询判定；名称/任务 ID 搜索先 trim 并统一小写，再与状态筛选组合，同样只作用于可见数组。可见数组可按 service/name/progress/speed 排序，排序必须复制数组；名称升序，进度和下载速度降序，同值按 ID 保持确定顺序。

Torrent 列表必须保留最后一次成功的 service 快照；后续轮询失败只切换为明确的离线/陈旧状态，不得清空已显示任务。离线期间禁用所有任务 mutation，继续定时重连，恢复后的首次成功响应自动替换旧快照。

Web 的 peer 数只表示已完成握手且当前仍存活的 session，不得伪装为 Tracker swarm 总量。Tracker 只有本次 torrent 生命周期真实 announce 成功后才显示 working，不能仅因 URL 出现在 metainfo 中就标记成功。v1、hybrid 与 pure-v2 的 Web 瞬时速度统一从共享累计传输计数按真实采样间隔计算；高频详情读取不得把已有速率重置为零。

Tracker 详情中的 seeds/leechers 分别来自 announce 响应的 `complete/incomplete`，returned peers 只表示最近响应携带的 endpoint 数；字段缺失必须显示未知而不是零。DHT、PeX、LSD 与 TEX 只显示该任务的真实配置状态，不得以“enabled”冒充已发现节点或 peer。

Service 的公共 Tracker 设置保存在统一下载根目录 `.rbittorrent/public-trackers.json`，Web 可通过 settings API 读取和替换任意数量经过校验、去重的 Tracker endpoint；保存数量不得用运行容量截断，读取旧文件时也必须原子回写去重结果。独立的 `maxWorkingTrackers` 设置限制每个新准备或 Restart 的公开 torrent 实际注入最高优先级公共 tier 的数量，默认 32；底层网络并发和超时预算继续独立有界。公共端点失败后仍回退 torrent 原有 BEP 12 tiers。private torrent 不得注入。设置变更必须串行停止并等待当前活动任务完成 checkpoint 与 Tracker Stopped，原子保存后通过既有 Restart lifecycle 恢复；保存失败回滚旧设置并恢复已停止任务。该过程不得重建共享 DHT、listener 或缓存，Web 必须用服务端返回的规范化设置和刷新后的任务快照更新页面。

公开 torrent 注入公共 Tracker 后，首次 peer discovery 与连接不足时的 replenishment 必须使用最多 16 个并发的有界滑窗，19 秒内处理各成功响应并立即经有界队列按最多 128 个候选一批交付，最多保留 4096 个去重候选；查询与 peer 连接/下载并行，合法地址不代表握手成功，首个非空响应不得截断后续候选。轮次截止与队列背压共用预算，已观察但未投递的候选必须显式保留后缀并仅补发后缀；shutdown 与接收端关闭不得挂住生产者。初始失败的降级规则、Started/Stopped 清理及 TEX 已成功公告列表须随并行启动保留。自身过滤仅凭相同 peer ID 或 Tracker external ip 与 announce 端口同时匹配，不能排除同公网 IP 的其他端口。取消连接与 Tracker 请求必须收尾诊断状态。周期状态 announce 仍可接受真实空响应；未注入公共 Tracker 的普通 `.torrent` 与 private torrent 继续保持原 BEP 12 tier 顺序语义。

BEP 6 会话的 Choke/Unchoke 不隐式撤销在途 Request，Unchoke 不得重发尚未收到 Piece/Reject 的请求；否则真实客户端可能返回两次 Piece，导致本地 Fast 账本误判未请求响应并断线。非 Fast 会话继续只重发未完成 block。

WebTorrent Tracker 已支持 WS/WSS announce、raw 20-byte info hash/peer ID、每轮最多 5 个 SDP offer、乱序 answer 与远端 offer 回答；Tracker WebSocket 在 interval 返回后继续作为有界后台信令会话，周期 announce 替换旧会话，stopped 与 Manager drop 终止会话。WebRTC ordered reliable DataChannel 适配为 `PeerTransport`，v1、hybrid 与 pure-v2 复用既有 BitTorrent handshake 和 peer scheduler；生产 ICE 包含 host 与公共 STUN 候选，不内置 TURN，因此严格 NAT 下仍可能无法连接。

任务停止原因由 Manager 区分为 `user_stopped` 与 `service_shutdown`，并以 owner-only 原子文件保存到统一下载根目录 `.rbittorrent/task-stop-reasons.json`。Web 的单项/批量 Stop 使用前者，service Ctrl-C graceful shutdown 使用后者；v1、v2 和 pending 任务冷启动恢复时必须重新关联原因，成功 Restart 或 Remove 后清除旧记录。默认启用的 `autoResumeInterrupted` 设置使 service 在完整恢复快照后只 Restart `stopped + service_shutdown` 任务；用户停止、未知旧记录、failed 和 completed 不得自动启动。

状态筛选器显示的数量必须从完整任务快照派生，不受当前筛选、搜索词或排序影响；Active 数量与筛选规则一致，同时包含 running 和 stopping。该显示不得新增一份可漂移的 React 状态。

任务行显示的有效完成字节与进度百分比必须复用同一套 `total - min(left, total)` 计算；`downloadedBytes` 是包含失败重试的累计网络流量，只能作为详情统计，不能作为有效完成量。列表 DTO 同时携带只统计用户选中集合的 `verifiedPieces/selectedPieces`，任务行直接显示该计数，让不足 1% 的大 torrent 也能呈现 piece 级推进。

任务列表的 `Reset view` 只恢复客户端筛选、搜索和排序默认值，不得触发任务状态变更或额外 API 请求；纯空白搜索仍视为默认状态。

`Remaining bytes` 排序使用 `leftBytes` 降序；与其他非 service 排序相同，主键相等时必须按 task ID 升序，避免轮询刷新造成不确定重排。

顶部 `Remaining` 从完整任务快照累计每项 `min(leftBytes, totalBytes)`，包含终态任务且不受可见列表控制；速度汇总仍只包含 running/stopping，二者不得复用同一状态过滤条件。

顶部 `Overall` 必须按完整快照的字节总量加权，不能平均每项百分比；空列表为 0%，只有非空且全部 completed 的零字节任务集合为 100%。

浏览器文件 input 的 `accept` 只提供选择提示，不是校验边界；选择文件时应立即复用上传前的 `.torrent` 扩展名、非空和 4 MiB 上限校验，非法选择清空 input，真正发请求前仍必须再次校验。

添加表单在空白 source 或没有有效文件时应禁用对应提交按钮；请求期间锁定两条入口，但 source/file 提交模式必须分开表达以显示准确的进行中文案。底层请求函数仍必须自行校验输入。

Service 创建的任务会在 manager 内私下保留原始 source，以支持终态任务在同一进程内 restart；source 不得进入快照或 Web API。Restart 必须复用统一 prepare/start 与已有恢复清单，不能复制下载 lifecycle；活动任务、无 source 的低层任务和重新准备失败分别使用类型化错误。Service 收到 Ctrl-C 后必须先对全部 running 任务复用 Stop 的 checkpoint/shutdown 流程，并在有界时间内等待活动任务进入终态，再允许 Tokio runtime 退出。Service 的监听地址和统一下载目录由独立配置模块解析；未实现认证前，即使显式传参也只接受 IPv4/IPv6 loopback 地址。下载目录必须在 bind 前创建并规范化为绝对目录，路径错误不得延迟到首次添加任务。Web 可通过只读 settings API 展示统一下载根目录，但不得在线修改 service 文件系统配置。浏览器上传的 torrent 必须先受 body 大小限制并完成严格 metainfo 解析，再保存到 service 管理的隐藏目录；后续启动仍调用 manager，不能新增旁路 lifecycle。

批量停止 API 为 `POST /api/v1/torrents/stop`，必须要求 JSON Content-Type，并在共享任务身份锁内调用 Manager `stop_all()`；没有 running 任务时幂等返回 204，任何 checkpoint/shutdown 失败必须带 task ID 聚合为类型化 `stop_all_failed`，不得报告全部成功。

Web `Stop all` 只由完整列表是否包含 running/stopping 决定显示，不得受当前筛选或搜索影响；请求期间禁止重复点击，成功刷新 workspace，失败优先显示 service 的结构化错误。

Manager `restart_all` 只选择 stopped/failed，completed 不批量重新做种；必须在短锁内复制并排序 ID，释放任务 mutex 后才逐项 await 既有 `restart()`。并发导致的 Active 表示任务已被恢复，可忽略；其他错误必须保留 task ID 返回。

批量恢复 API 为 `POST /api/v1/torrents/restart`，必须要求 JSON Content-Type，并在共享 Web 身份变更锁内调用 Manager `restart_all()`；无候选时幂等返回 204，失败按 task ID 聚合为类型化 `restart_all_failed`。

Web 批量恢复按钮命名为 `Restart interrupted`，只由完整列表的 stopped/failed 决定显示，completed 不属于候选；请求期间禁止重复点击，成功刷新 workspace，失败显示结构化 service 错误。

Web 的 Stop all 与 Restart interrupted 必须共享父级 pending 状态；任一批量请求期间同时禁用另一个批量按钮和手动 Refresh，成功或失败都释放该状态。service 共享身份锁仍是最终并发正确性边界。

批量请求 pending 时，任务行的 Stop/Restart/Remove 也必须禁用；Details 是只读请求，可以继续使用。mutation 组件必须通过显式 prop 接收该父级禁用状态。

批量 Stop/Restart 返回错误时仍可能已有部分任务成功；Web 必须保留结构化错误并重新读取列表快照，不能只显示错误或假设零变更。刷新不得通过临时卸载错误所属组件而丢失提示；下一批操作或手动 Refresh 可清除旧错误。

每个任务行必须共享独立 mutation pending：Stop/Restart/Remove 发请求期间禁用同一行的其他写操作，但不阻塞其他任务行和只读 Details。Remove 的首次确认不算在途请求；成功或失败都应先释放 pending 再通知刷新。

任意单项 mutation pending 时必须反向禁用批量 Stop/Restart 和手动 Refresh。不同任务行允许并发，因此父级必须使用不会低于零的在途计数而非 boolean，直到所有行请求完成才解锁全局控件。

Add 或任务 mutation 成功后必须通过刷新令牌/内部 reload 重新读取列表，不能用变化的 React `key` remount `TorrentList`；刷新应保留筛选、搜索、排序、已展开详情及其他仍在途操作的组件状态。

Web 添加任何 source 时，service 必须先登记真实 `resolving_metadata` 任务并立即返回，不能让 HTTP 请求等待文件读取、HTTP 获取或网络元数据解析。magnet 使用 exact topic 中可验证的 info hash 作为稳定 ID；浏览器上传先完成请求体安全校验和 metainfo identity 解析，再以真实 ID 异步启动；尚不知道 identity 的本地路径和 HTTP URL 使用 source SHA-256 派生的 `pending-` ID，后台 prepare 成功后删除请求行并以真实 info-hash 任务替换，失败后原请求行转为 failed 并保留错误。Web 直接轮询 service 快照，不维护会随刷新丢失的客户端 pending 任务。magnet metadata 获取失败进入 `waiting_for_retry`，按 15 秒、1 分钟、5 分钟、15 分钟、30 分钟封顶自动重试，并暴露 attempt、next retry time 和最后错误；本地/HTTP metainfo 错误仍直接 failed。resolving/waiting 必须可被单项或批量 Stop 取消，停止后旧 worker 不得重新激活任务。

待解析任务的持久化格式位于下载目录 `.rbittorrent/pending-tasks.json`，必须通过 `PendingTaskStore` 的同一异步写锁执行 read-modify-write，并使用临时文件加 rename 原子替换。记录包含 ID、临时名称、原始 source、source type、可选 v2 分派、created time，以及 resolving/waiting/stopped/failed 状态；原始 source 可能包含私有 tracker passkey，不得通过 Web API 或日志暴露。损坏 JSON 必须明确报错且不得静默覆盖。

启用 pending store 的 Manager 必须在返回添加成功前先持久化 resolving 记录；waiting 与永久 failed 转换必须更新同一记录，prepare 成功并由真实任务接管后必须删除 pending 记录。初始写入失败要回滚内存登记，retry 状态写入失败要终止继续重试，不能让内存和磁盘各自声称不同的可恢复状态。

pending stop 必须先将 stopped 状态持久化成功再发送 shutdown，终态 Remove 必须同步删除可能含原始 source 的记录；同 ID 和不同 ID 的 prepare→runner 交接都要复用原 pending shutdown token，确保窗口内的 Stop 能传递到真实任务。watch sender 被任务替换而关闭不等于取消，只有显式 `true` 才能停止 worker。

Web 添加任务同时支持文本 source 和本机 `.torrent` 文件；文件上传必须以 `application/x-bittorrent` 发送原始 bytes，前后端共同执行 4 MiB 上限，service 完成媒体类型检查和严格 metainfo 解析后才能写入受管隐藏目录并调用 manager。受管上传源只以 torrent ID 到隐藏目录相对路径的映射持久化，不能把可能含 passkey 的任意 magnet/HTTP URL 写入该注册表；注册表更新必须原子且并发安全。未实现认证与明确来源策略前不得为 loopback API 开放 CORS；所有改变状态的 POST 必须要求非 CORS-safelisted Content-Type，不能接受简单表单请求。所有真实 HTTP 请求的 Host 必须标识 localhost 或 IPv4/IPv6 loopback，防止 DNS rebinding 绕过仅监听本机的假设。

Service 启动只恢复同时存在受管 source、对应 checkpoint 和实际上传文件的任务，状态固定为 stopped 且不得自动联网；受管相对路径必须拒绝绝对路径和目录逃逸。Manager 任务条目用 `V1 | V2` 状态枚举统一两种文件状态；纯 v2 恢复要求 `<id>.v2.json` 已存在，并复用本地 prepare 路径严格解析 source、加载状态及重验磁盘 piece，缺失 checkpoint 只跳过，损坏 checkpoint 明确中止启动。Manager 的 `start_v2_torrent` 已连接本地 prepare、共享 TCP/uTP listener、wire-hash route、共享状态 runner 与 shutdown；任务结束及登记失败都必须注销 route。统一 restart 会按已有任务的 `V1 | V2` 状态选择对应入口，不依赖 source 后缀或重新猜测协议版本。Web `.torrent` 上传在严格解析后按 `MetainfoDocument::V2` 分派到纯 v2 入口，v1/hybrid 保持原入口；媒体类型、4 MiB、Host、受管目录和 source 注册安全边界不变。上传写入受管 source 后若 Manager 同步拒绝启动，只能在注册表当前值仍等于本次写入值时恢复旧映射，不得覆盖并发请求的新值；内容寻址的上传文件此时保留，因为另一并发请求可能已读取或引用同一路径。Service 只在恢复完成且 HTTP 尚未开始监听的启动窗口清理 `uploads/` 中没有注册表引用的顶层普通 `.torrent` 文件；其他扩展名、目录和注册表引用文件一律保留，运行期间不得执行同一扫描以免与在途上传竞态。

Web 与 service 的真实代理闭环使用 `tools/web-service-smoke.sh`。它固定占用 loopback `3000/5173`，使用临时下载目录、仓库 BEP 03 fixture 和 `tools/web-smoke-v2-fixture.mjs` 生成的 canonical pure-v2 fixture，覆盖 SSR 页面导航契约、非法上传 400、v1/v2 有效上传 201、failed 列表、service 重启后 stopped 冷恢复、Remove 204 及两类恢复状态清空。脚本必须在启动前用独占 TCP bind 探针确认两个端口空闲，占用时非零退出且不得请求、终止或复用已有 listener；退出时必须自动停止自己的子进程并删除临时目录。Service 必须先完成 `cargo build` 再直接运行 binary，确保脚本持有的 PID 就是接收 SIGINT 并执行优雅关闭的进程。桌面侧栏只提供 Torrents、Discovery、Settings 三个语义化页面链接，移动端隐藏桌面 rail 时也必须显示相同页面入口；当前页面用 `aria-current="page"` 标记，键盘 focus 清晰。

真实代理 smoke 还必须在空任务列表验证 collection stop/restart 的 JSON POST 均幂等返回 204，并验证缺少 JSON Content-Type 的批量写请求返回结构化 415；不得只依赖 Axum 内存 Router 测试证明前端代理可达。

## 完成一个小步骤的标准

- 对应协议行为和边界条件已经解释清楚。
- 正常输入和至少一个错误/边界输入有测试覆盖。
- `cargo fmt --check` 和本步骤直接相关的定向测试通过；分支收尾阶段再要求完整 `cargo test` 和全部集成测试通过。
- 路线文档中的状态得到更新。


Web service 的 DHT discovery 独立于下载任务：常驻 runtime 注入 Manager，生产 IPv4/IPv6 get_peers 只提供原始 20-byte key，announce_peer 必须通过 token 校验并遵守 implied_port 才提供候选；不得将 get_peers 查询者当作下载 peer。观察通道为有界且非阻塞，不能在 DHT actor 内执行数据库 I/O。目录保存在下载根目录 `.rbittorrent/discovery.sqlite`，单连接通过阻塞线程访问、事务去重和保存原始 info；数据库必须 owner-only，损坏不得覆盖。采集器最多并发 4 个 hash/8 个 metadata 连接，每 hash 30 秒，metadata 4 MiB 上限；复用 uTP 优先/TCP 回退 connector，只收集 metadata，不创建 payload、不对收集的 hash 宣告拥有内容。已知 private 不采集，补齐后发现 private 必须从公开目录排除。第一版仅支持 v1 补齐，未解析 DHT key 不得伪装为已验证 v1。Web Discovery 的观察次数不是 swarm 规模；失败保留快照，禁用 mutation 并自动重连，文件详情懒加载。Add download 必须复用受管上传源与 Manager，Pause collection 持久化并取消在途采集，停止采集不关闭 DHT 协议服务。

运行时添加 DHT node 使用 `POST /api/v1/discovery/nodes`，JSON 地址必须带 UDP 端口。DNS 和 find_node 验证共享 8 秒预算，全服务最多并发 4 次；复用现有 runtime 的事务/来源校验，只有响应节点确实保留在路由表中才报告成功，不直接信任响应附带的未验证 nodes。Web 应显示验证中与结构化失败，空输入/离线/在途 mutation 禁止重复提交；节点只进入当前运行的路由表，不隐式保存为启动 bootstrap。

Web 采用紧凑管理工作区布局：`/` 首屏直接展示添加入口与任务列表，不再展示宣传标题或底部功能介绍；`/discovery` 独立展示 DHT catalogue/collector；`/settings` 独立展示 service 健康、下载根目录与公共 Tracker 设置。桌面侧栏和窄屏导航都使用页面链接。

DHT runtime 与任务管理器的 uTP 在地址和端口一致时必须共用一个 UDP 接收 owner，通过各 256 项有界队列分发；队列满时丢弃该协议数据报，不能阻塞另一协议。DHT handle 仅弱引用共享入口，协议停止不得关闭仍被另一协议使用的入口；最后一个消费者退出后释放 socket。Manager 有 DHT runtime 时，默认 TCP listener 使用其实际 IPv4 地址和端口，不递增回退；UDP Tracker 暂保留独立客户端 socket。

UDP 接收入口变更须运行独立集成测试 `cargo test --test udp_port_sharing_test`，同时覆盖 IPv4/IPv6 共享和不同端口模式的真实 KRPC/uTP 下载及端口释放；fixture 使用 pure-v2 Manager 入口以免依赖 LSD 组播环境。

DHT discovery 诊断必须将本次 bootstrap 与当前路由证据分开：20 秒整体预算耗尽仍保留 DNS、入口查询与迭代阶段的目标、耗时和结果；bootstrap 不得覆盖或清空 worker 错误。Web 单独显示 IPv4/IPv6 good 节点总数及保留节点的最近响应时间，不把非空路由表或历史收录等同于当前联网。

默认同号端口的 peer 启动必须按候选端口成对预留 TCP/UDP socket，两者均成功后才启动 listener actor；任一 AddrInUse 都先释放本次 socket 再尝试下一候选，随机端口重试有界，错误包含协议与地址。独立 prepare 和无 DHT Manager 复用同一入口。显式提供独立 TCP/uTP 服务时允许端口不同，不强制同号。已有 DHT runtime 的固定共享端口不得静默回退或重复绑定 UDP。

CLI 集成测试若要断言 peer cache 的成功 peer ID/时间戳，必须在同一有界等待内确认 payload 内容和缓存条件，再结束子进程；不能以文件可读代替缓存已持久化。超时报告最近缓存内容或读取错误，子进程启用 kill_on_drop 防止断言失败后遗留进程。

Outbound peer 握手完成后，必须在交付 session 前等待 record_successful_peer 返回；该保存接口内部设置 1 秒整体超时（含等待缓存锁）；失败或超时 warning 后继续交付。收到 shutdown 不再交付，已开始的保存尝试在原预算内收尾。成功记录取得缓存锁后，写入任务必须持锁到原子替换结束，调用方超时不能提前释放锁导致迟到写入覆盖后续合并；等待锁阶段可取消。此策略不承诺磁盘故障或强杀时一定保存成功。


2026-09-13 新 Ubuntu torrent 同步公网对照已完成（详见 `docs/simultaneous-download-analysis-2026-09-13.md`）：相同 34 Tracker、20 连接上限、空目录，180 秒 qBittorrent 5710 片、rbittorrent 659 片；收尾后独立 SHA-1 分别 5765/672 片通过。发现空 PEX 与零端口候选会使 rbittorrent 直接结束 session，包含 qBittorrent 实际下载约 457 MiB 的相同 seed；此为待修复问题，不能标记已完成。256 KiB piece 受每 session 单 active_download 限制，128 请求窗口实际只能填入 16 个 block，跨 piece 预取是后续独立步骤。实验服务已恢复，未修改二进制。

v1/hybrid 的并发 checkpoint 可合并同一 RuntimeDataManager 中已经等待的快照，但不得引入定时延迟或脱离任务生命周期的后台保存。最多持有 64 个排队快照，容量在复制前获取，取消请求以弱引用失效；资源规划阶段只保留 Weak 候选，取得完整目录资源集合锁（gate 读准入）或全局回退写锁后才能升级保留批次，避免与精确恢复和 Remove 交错；资源规划后的新请求留到下一批。Unix 锁集合覆盖 manifest/sidecar 的实际父目录及各自现存 metadata 目录，排序去重后获取；任一身份无法确认即释放读准入后回退全局，不提前创建目录或更改权限。目录查询每批合并为一次只读 spawn_blocking，闭包不得持 gate、请求或资源注册表；只有存活的异步调用者可以登记 Weak 资源。取消后的晚返回只释放目录句柄，身份每次重新验证，不缓存或后台写状态。相同 torrent 继续按完成位并集、累计计数最大值合并，identity/selection 必须一致；manifest 与 sidecar 都可靠保存后才可向相关调用者返回成功。失败或取消不得让 follower 永久等待，也不得复用未确认的内存快照冒充磁盘持久化。

采集数据库跨主机完整覆盖使用 `tools/sync-discovery.py`，默认只读预演、`--apply` 才执行；SQLite 在线快照包含 WAL，经 SHA-256 校验后在目标停服务、备份旧库、同目录原子替换并恢复原 active 的 API/Web，失败尝试回滚。完整数据库覆盖包含采集设置，不合并目标独有记录；不能同步覆盖下载 payload、任务 JSON、认证或 `.checkpoint-meta`。备份不自动删除。运维与验证见 `docs/sync-discovery.md`。

同步脚本同时保留当前工作目录的独立 `discovery.sqlite` 快照，`--local-only --apply` 只更新本地；默认预演不写文件。已有本地副本先备份，输出禁止指向 `.rbittorrent` 服务运行目录；本地与远端不是跨主机原子事务，远端失败不删除已成功下载的本地副本。

获取 Debian 当前库的本地副本可用 `python3 tools/sync-discovery.py --from-debian --apply`，通过局域网只读快照、不停止 Debian；不可把此副本说成已完成公网→Debian 覆盖。12 项同步工具测试通过，37,097,472 字节本地实拷校验通过。

同步工具支持在 Debian 上 `--target-local` 直接拉取公网源；固定源读取视图避免持续写入导致 backup 重启，随后 XZ 压缩、最多 8 路读取同一固定文件，重组必须校验字节数和源 SHA-256。15 项定向测试通过；禁止将旧 Debian 库的本地复制冒充公网同步。

2026-09-15 已实际完成公网采集库→Debian 全量覆盖及当前项目目录副本：217,198,592 字节，源/安装前候选/本地快照 SHA-256 `233c48c19dd634a6ee79a947f8904f81c771a844ffa9b7a399942b7fc7039a6d`。Debian ready 545→2484，完整性及 API/Web 健康通过；备份及详细验证见 `docs/sync-discovery.md`，先前未覆盖声明已是历史状态。

2026-09-23 Web 独立部署：开发与生产均通过 route handler 代理到运行期 RBITTORRENT_BACKENDS 白名单，未设置默认本机 3000；页面登录前可选择后台，sessionStorage 标签页隔离，切换整页刷新。后台身份按规范化 origin SHA-256，令牌按身份隔离；代理不转发 Cookie/Set-Cookie，保持 Bearer、4 MiB 请求限制、30 秒超时和 no-store。不得接受客户端任意上游 URL，不得因未知 ID 静默切换后台。部署说明见 docs/web-backend-deployment.md；尚未部署。

2026-09-23 后台选择持久化补充：用户要求重启保留记录，选择改存 localStorage，并迁移旧 sessionStorage；已打开页面仍固定加载时的后台，其他页面保存选择不改变在途请求目标。新页面/刷新恢复最近选择，已移除后台回退到配置首项并保存。各后台令牌原有持久化与有效期保持。

2026-09-23 Web 后台切换与持久化已部署 Debian：仅重启 Web，Rust API PID 774 保持；保留默认本机后台，三个页面/目录/health/认证边界通过，浏览器已确认登录前选择入口。备份 backup-web-backends-gm5fqp4u，最终 Web 130 tests 与生产双后台测试通过；真实远端双后台及操作系统重启未验收。见 docs/web-backend-deployment.md。

2026-09-23 页面新增后台及 Debian 后端恢复已部署：Add backend service 经环境配置首个后台启用认证且验证 Bearer 后写入 Web 本地目录；名称/HTTP(S) origin 校验、拒绝匿名/跨域/重复/超限，串行原子写并同步目录，坏文件不得覆盖。Debian 存储固定 /home/user/.config/rbittorrent/web-backends.json，更新不得删除；当前为单 Web 进程，不支持多副本共享写。135 Web tests 与真实 Web 重启目录保留通过。后端 1567e31 已部署，6 项恢复进程测试、80 项任务管理回归通过；恢复五任务、选择四个非手动暂停自动重启，进度/认证/手动暂停保留。备份 backup-backend-register-recovery-jss2tvaz，详见 docs/web-backend-deployment.md；未整机重启或登录后列表验收。

2026-09-23 Oracle 后端 1567e31 已部署并按用户请求启用持久化认证；密码不记录在文档。glibc 2.31 二进制 SHA-256 e35cfe4e7a59d1135be847996d1aba1b141ef8c5a2dbf65b6c8b6bdd6e3426c0，PID 678834，正常停机 0.624 秒，备份 /var/backups/rbittorrent-recovery-auth-mblu8rh8。10,439 条 ready 哈希全部保留、下载任务仍 0、采集 enabled；正确密码登录及匿名/错误密码 401 通过。隔离两次启动验证认证持久化。API 保持 loopback，未开放公网 HTTP。见 docs/oracle-recovery-auth-2026-09-23.md。

2026-09-23 Web 断连提示：认证探测失败不得放行初始管理界面；八秒超时、每次结束五秒后重查，失败卡片提供重试并保留外层后台选择。运行中断连隐藏但不卸载原工作区，保留状态并提示操作可能已执行；连接失败不清 token，401 仍要求登录。138 Web tests 和真实后台关闭的生产代理回归通过，已仅更新 Debian Web，备份 backup-web-offline-qj6e6xrn；见 docs/web-backend-deployment.md。

2026-09-23 Oracle 公网访问：用户明确批准 TCP 3000 放行，iptables 规则持久化，监听 0.0.0.0:3000；密码认证保持。修复服务 Host guard，仅启用认证时接受合法远程 authority，无认证仍限制 loopback。36 项 app tests 与 bin 严格 Clippy 通过；Oracle 已部署 SHA 27d46cff46f2ef870b1157ee49b57309ee5ec5c4d9a915fc0bb7a6207786226c。Debian 公网 health/auth-status 200、匿名 torrents 401，原密码登录与采集正常；见 docs/oracle-recovery-auth-2026-09-23.md。
