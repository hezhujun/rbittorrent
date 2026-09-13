# Peer 连接与 uTP 关闭数据交付修复（2026-09-13）

最终验收于 2026-09-14 完成：已修复公开 torrent 的共享 DHT/缓存启动、历史 peer ID 约束、扩展握手键顺序、Fast/非 Fast 初始库存控制前置，以及 uTP FIN 数据交付问题。最终 Debian SHA-256 `6aafa9f03ba2cf5c8e6651b68a9a6bbb23ef5681e87c13b42b842e298a7fa9c6`。完整测试 1566 passed / 0 failed / 8 ignored，严格 Clippy 通过。最终隔离公网 556 片独立哈希及冷恢复通过；正式 5 分钟观察两个未完成任务分别新增 438 片（876 MiB）和 6 片（1.5 MiB），八类目标协议错误为零，API/Web 正常。以下各中间 SHA、计数和失败试验按时间保留，不代表当前部署。

## 已确认的故障链

前两轮已修复普通公开 torrent 无 metainfo nodes 时不查询共享 DHT，以及 BEP 10 扩展握手非规范字典序导致退出。本轮继续处理真实端点的下一处顺序兼容，并检查供数 uTP 会话的退出原因。保留原有未提交工作，没有提交或覆盖用户改动。

### 非 Fast Bitfield 控制消息前置

本地 BEP 3 原文要求 Bitfield 为第一条消息，旧实现符合规范；现场 203.0.113.43:31943 的扩展握手之后先发 Interested，再发 Bitfield。这是对非规范发送者的有限兼容：非 Fast 接收端允许 Choke/Unchoke/Interested/NotInterested 控制消息在前，但 Have、Bitfield 或数据交换等仍关闭首次库存窗口，重复 Bitfield 继续拒绝。Fast 初始声明、发送顺序、Bitfield 长度与尾部位检查不变。

先补控制前置/重复库存测试，旧代码因 first peer message 失败。现有 Have 前置拒绝测试保留；真实乱序扩展握手 wire fixture 增加 Interested，再贯通 Request/Piece/哈希落盘。192 项会话定向测试通过（沙箱第一次的网络 fixture PermissionDenied 在允许网络环境重跑）。

Debian 生产库探针读出 ut_metadata=2、ut_pex=1 和 5336 片库存，随后 peer 保持 choke 并在完整消息边界主动关闭，没有再触发握手解析或 Bitfield 顺序错误。这不表示该 peer 承诺供数，不能由其库存数量推断可下载。

### uTP FIN 到达时已接收数据丢失

现场有效供数连接出现 frame ended before declared length，以及 uTP STATE invalid phase、byte stream requires connected socket 等退出日志。新增真实 loopback fixture：应用仍在发送 8 KiB，远端小窗口下发送 final payload 后 FIN。旧 driver 报 ConnectionAborted/STATE invalid phase，应用未能正常读出尾部 payload。该本地复现证明存在数据交付缺陷，但不能据此归因所有公网截断。

修复发送等待在收到 EOF 时及时回到 driver；只有已验证远端 FIN、状态为 FinReceived/Closed 的关闭路径才继续接收与交付队列。已接收 DATA 先写给应用，再发布 EOF。Closed 不再重复发送本地 FIN；复用原有有界 linger 响应重复 FIN 并清理 route。RESET 的优先中断及其他协议错误不变。fixture 要求远端完成 FIN 确认，不能靠 abort 掩盖关闭问题；第一轮 130 项 uTP 定向测试通过。进一步新增 FIN 先于最后 DATA 的乱序 fixture，复现原先未等待缺口便退出的问题；修复后顺序与乱序两项都通过。FinReceived 不再发送新数据，同时仍观察应用 drop，避免等待缺口时失去退出路径。

## 阶段实战与验证边界

Bitfield 单项版本 SHA-256 `bbd6913937704e18616cf0c9425b7a05c8ae9dbd9f87becdcad2836e26ec2107` 的隔离 DHT-only Ubuntu 180 秒测试峰值 9 peers，停止后 53 片独立 SHA-1 校验通过，冷恢复一致。证据目录 `/home/user/rbittorrent-peerdiag.7bUkCs/bitfield-dht`。它尚不包含 uTP 修复，不能替代最终版本验收。

首轮完整测试出现 discovery worker 的 PEX metadata fixture 失败，单独复跑通过；最终仍需重跑全部套件，不能仅用定向结果宣称完整通过。

## 最终本地验收

最终源码执行 `cargo test -- --test-threads=4`：30 个套件，1561 passed / 0 failed / 8 ignored；lib 1399 passed / 3 ignored，service 78 passed。完整套件包含 6 项真实 uTP 丢包 soak；严格 `cargo clippy --all-targets -- -D warnings`、格式与 diff 检查通过。限制测试并行数用于减少网络 fixture 的时序竞争，未跳过任何默认测试。此前失败的 PEX fixture 在此次完整运行通过。

本地日志 `/tmp/rb-peer-complete-full.log`、`/tmp/rb-peer-complete-clippy.log`。Debian 原生 release 构建通过，128 个 Rust/Cargo 文件与本地逐项 SHA-256 一致。最终二进制 SHA-256 `df321b50914f482b1557c687cf69da4e20332906ce395d3d88c7a5501140ac52`。

## 最终隔离公网验收

最终 SHA `df321b50914f482b1557c687cf69da4e20332906ce395d3d88c7a5501140ac52` 在独立目录/端口运行 DHT-only 官方 Ubuntu torrent 180 秒，峰值 7 peers；最后运行态采样 198 片，停止后 204 片（51 MiB），全部独立 SHA-1 校验通过，冷启动恢复一致且为 stopped。隔离进程已退出。该样本验证连接、供数及恢复，不用于归因吞吐差异，也不代表与 qBittorrent 的性能比较。

证据目录 `/home/user/rbittorrent-peerdiag.7bUkCs/complete-dht/`。service.log 中扩展握手字典排序、Bitfield 首消息、uTP STATE invalid phase、byte stream requires connected socket、FIN requires connected socket 五类目标错误计数均为 0。零计数只是该样本的观测，不意味着所有远端协议行为均已覆盖。

## 正式部署

安装及运行中二进制 SHA-256 均为 `df321b50914f482b1557c687cf69da4e20332906ce395d3d88c7a5501140ac52`。部署前新建 `/home/user/.local/opt/rbittorrent/backup-peer-complete-44tjqpag`，保存旧二进制及停止后的 manifest/sidecar/引用 metadata。正式数据与原 qBittorrent 保留。API 和 Web 均显式启动并验证 active，health=ok、Web HTTP 200；审计 `/home/user/rbittorrent-peerdiag.7bUkCs/deployment-complete.json`。部署前完成位为 1968、129、363。

## 正式观察发现的 Fast 分支及继续修复

`df321b...` 部署后的 5 分钟观察有 9 个已结束会话接收有效数据，三个任务分别新增 0、3、60 片；仍出现 27 次 Fast 初始声明错误，因此没有把该阶段当作全部修复完成。原始记录 `production-complete-observation.json`。

对 `203.0.113.36:31944` 与 `203.0.113.37:31942` 分别探测三个正式 hash，协商 Fast 后均收到消息 ID 20/extension 0（长度 47）、Interested ID 2（长度 1）、Have All ID 14（长度 1）。先前非 Fast 修复未覆盖这一分支。

新增 Fast wire 回归在旧规则上明确失败；最终把同一四种控制消息的前置兼容用于 Fast 与非 Fast。Bitfield/Have All/Have None 仍只能首次声明一次，Fast Request 等交换仍必须在库存声明后，Allowed Fast/Request/Cancel/Reject 账本及发送顺序不变。测试覆盖三种 Fast 库存声明与重复拒绝，并贯通 Interested→Have All→Unchoke→Request→Piece→哈希落盘。193 项会话定向测试通过，最终完整套件另行重跑。此前段落中的 1561 测试数和 df321b SHA 属于本轮中间验收。

## 包含 Fast 分支的最终验收

最终源码完整 `cargo test -- --test-threads=4` 为 1562 passed / 0 failed / 8 ignored，30 个套件；lib 1400 passed / 3 ignored，service 78 passed。严格 Clippy 通过，128 个 Rust/Cargo 文件与 Debian 构建逐项一致。最终 SHA-256 `c37bb96aadf6dad09c555081645388265cd14f0369e9de2bd43564f421cb3b6f`。日志 `/tmp/rb-peer-fast-final-full.log`、`/tmp/rb-peer-fast-final-clippy.log`。

最终真实探针使用公开生产 `connect_peer_session` 入口（自动协商与初始化 Fast），得到 fast negotiated=true、扩展映射成功、have_all accepted；对端随后在消息边界主动关闭，仍处于 choke。记录 `/home/user/rbittorrent-peerdiag.7bUkCs/fast-session-probe.log`。非 Fast 与 Fast 两种已抓获的控制消息前置行为均不再被本地校验提前断开，但接收库存不等于远端愿意提供数据。

## 持续公网验证发现 FIN payload 限制

包含 Fast 修复的 c37bb96a 候选在 180 秒冷 DHT 样本中只有一个有效供数端点，最终 8 片通过独立哈希和冷恢复；后半程无在线 peer。检查证据发现 `203.0.113.52:41310` 两次因 `uTP ST_FIN packet must not contain payload` 退出，正好是该样本的有效供数端点，因此没有把低下载量直接归因网络，也没有部署该候选。记录 `fast-final-dht/service.log`。

[BEP 29](https://www.bittorrent.org/beps/bep_0029.html) 将 FIN 定义为最后一个序号，并要求等待乱序缺口，没有声明 FIN payload 必须为空。[libutp 接收代码](https://github.com/bittorrent/libutp/blob/master/utp_internal.cpp) 在记录 FIN 后继续交付包内数据，再发布 EOF（本轮读取的 master 接收路径约 2149–2194 行；不是对某个 qBittorrent 构建源码的推断）。原实现同时在 FIN 接收与 DATA ACK 处理两处拒绝带 payload 的 FIN，属于额外限制。

先补三个失败回归：顺序 FIN payload、乱序/重复 FIN 与窗口计数、发送进行中的真实 stream FIN payload。修复增加最多一个待排序 FIN payload，计入接收窗口；顺序包直接排入接收队列，乱序包等前置 DATA 缺口填齐后交付，再 EOF；重复 FIN 不重复交付，RESET 清理待收状态。FIN 同时携带 ACK 与 payload 也能处理，STATE/RESET 原有空载荷限制不放宽；发送端仍发送原有空 FIN。全部 134 项 uTP 定向测试通过。后续验收使用包含此修复的新 SHA，不能沿用 c37bb96a 的结果。

反复失败的 PEX fixture 已定位为测试收发顺序问题：mock 回显 Fast 协商，却只读取一帧，未消费 Have None 之后的扩展握手；带未读字节关闭 TCP 可触发 RST，造成已发送响应丢失。仅修改该测试，明确读取 Have None、扩展握手与真实 metadata 请求，不修改 discovery worker 生产逻辑，也不增加 sleep 或放宽断言。此前“单独重跑通过”的记录不足以作为最终验收，最终套件在此修正后重新运行。

## 全部已复现问题修复后的验证版本

最终源码完整测试 1565 passed / 0 failed / 8 ignored，30 个套件；lib 1403 passed / 3 ignored，service 78 passed。严格 Clippy 通过，全部 128 个 Rust/Cargo 文件与 Debian 构建匹配。二进制 SHA-256 `b0d44c9d5204063cd4c1987292cf8dbe78d53d73ae0469c7fc435f6979d136d1`；本地验证日志 `/tmp/rb-final-verified-full.log`、`/tmp/rb-final-verified-clippy.log`。

## 公开 torrent 缓存启动缺口

包含 FIN payload 修复的 b0d44c9d 版本，在预置 13 个历史供数端点的普通 `.torrent` 冷 DHT 试验中仍为 0 peers/0 pieces。核对代码确认普通 `.torrent` 从未调用 load_peers，预置缓存没有进入调度，因此不能把该实验称为成功使用缓存。随后使用本地 HTTP Tracker fixture 返回同样的实际公开端点，10 秒 11 peers，180 秒峰值 27 peers，停止后 2137 片（534.25 MiB）全部独立 SHA-1/冷恢复通过。记录 `payload-final-cached` 与 `payload-final-tracker`，不是 qBittorrent 性能对比，也没有修改正式任务的 Tracker。

继续补正常 torrent 读取缓存的独立测试：无 Tracker/DHT 的公开 torrent 应立即从普通发现 receiver 收到缓存候选，private torrent 保持无去中心化 receiver；static_peers 必须仍为空，避免获得显式 peer 的快速重试语义。旧代码测试超时。修复仅在普通公开 v1/hybrid metainfo 已解析后读取本 hash 的缓存，复用既有 8 MiB/4096 项过滤与去重边界，经 256 容量通道合入发现队列；下游关闭结束转发，缓存不可读降级为无缓存，不阻断下载。magnet 原路径和 private 隔离不变。最终版本另行验收，不沿用 b0d44c9d 结果。

最后包含缓存启动的源码完整测试为 1566 passed / 0 failed / 8 ignored，30 个套件；lib 1404 passed / 3 ignored，service 78 passed。严格 Clippy、格式、diff 检查通过，128 个 Rust/Cargo 文件与 Debian 构建匹配。最终 SHA-256 `8e20125e2a6cb177ad688e0828aac3ffdc8de604c690bcfca6a91604d52a1ac0`；日志 `/tmp/rb-cache-final-full.log`、`/tmp/rb-cache-final-clippy.log`。

最终不含 Tracker 的缓存启动实战：`cache-final-dht` 使用同 hash 历史真实供数端点（13 个）和正常 DHT/PEX 补充，无本地 Tracker fixture。10 秒 8 peers/12 片，30 秒 101 片；180 秒峰值 19 peers，最后运行态采样 1230 片，停止后 1259 片（314.75 MiB），全部独立 SHA-1 与冷恢复通过，隔离服务已退出。扩展握手排序、Bitfield/Fast 初始顺序、FIN payload 拒绝、uTP 关闭态三个错误共七类目标错误计数均为 0。该结果验证缓存可进入真实连接和下载路径，不作为与 qBittorrent 的性能比较。

最终部署：安装及运行 SHA-256 均为 `8e20125e2a6cb177ad688e0828aac3ffdc8de604c690bcfca6a91604d52a1ac0`，备份 `/home/user/.local/opt/rbittorrent/backup-peer-final-k0ir7l8i`。API/Web 均 active，health=ok、Web 200；审计 `deployment-final.json`。部署前正式完成片数 1968、145、806，小任务已经 806/806 完成，后续零增量不能当作停滞。

## 缓存身份过期及最后回归（2026-09-14）

8e20125e 部署后正式任务持续供数，但日志出现历史 peer ID 与当前握手不一致。缓存只应提供 endpoint，远端重启后身份可能改变。先将缓存测试改为保存非空旧 ID，旧实现明确失败；修复仅在普通公开 torrent 从缓存生成候选时清除 peer_id，磁盘历史身份、Tracker 当前返回身份和显式 peer 校验均保留。定向测试通过，最终完整回归另行记录。

该阶段观察脚本因已完成小任务从 manifest 移除而出现 KeyError，未生成完整观察报告；270 秒可见大任务已到 2296 片。不能将该脚本失败作为客户端故障或宣称该次观察完整通过。后续观察脚本对期间移除的任务单独记录，不把缺失条目算作零进展。

最终候选 `6aafa9f03ba2cf5c8e6651b68a9a6bbb23ef5681e87c13b42b842e298a7fa9c6` 完整测试 1566 passed / 0 failed / 8 ignored（30 套件，lib 1404/service 78），严格 Clippy、fmt、diff 通过；128 个 Rust/Cargo 文件与 Debian 构建匹配。日志 `/tmp/rb-accepted-tests.log`、`/tmp/rb-accepted-clippy.log`。

`id-final-cache` 在无 Tracker、保留 DHT/PEX 的隔离环境，给 13 个历史真实供数 endpoint 注入合成旧 ID `[7; 20]`，90 秒峰值 13 peers，停止后 556 片（139 MiB）全部独立 SHA-1 校验及冷恢复通过。旧 peer ID 失配、扩展握手排序、Bitfield/Fast 初始顺序、FIN payload 拒绝、STATE phase 与 byte-stream connected 错误均为零。主动停止时同一个零供数会话产生一条 FIN connected 终止原因及一条 driver debug（文本计数 2）；这是停止边界的待观察诊断，没有证据将其归因于运行态下载中断，不把本次写成全部诊断零错误。隔离服务已退出；`stop_seconds` 包含校验/恢复流程，不能当作纯停止延迟。

最终部署审计 `deployment-accepted.json`：安装及运行 SHA-256 均为 `6aafa9f03ba2cf5c8e6651b68a9a6bbb23ef5681e87c13b42b842e298a7fa9c6`。新备份 `/home/user/.local/opt/rbittorrent/backup-peer-accepted-8pwx68lm` 保存旧二进制与停止后的恢复状态及引用元数据；API/Web active、health=ok、Web 200。正式数据与原 qBittorrent 保留。

正式最终观察 `production-accepted-observation.json` 连续运行 300 秒、每 10 秒采样：最后 290 秒采样大任务由 2450→2888/5337，小任务由 145→151/1484；分别新增 438/6 片。PID 1136336 在观察期间不变，八类目标错误（包括缓存 ID 失配）计数全部为零。已结束的 5 个供数会话统计不含仍运行会话，因此不能用其 accepted bytes 当总下载量。另有远端 reset、截断帧和无数据淘汰，保留为正常错误分类观察，不声称所有公网 peer 都可用。最终 API/Web 均 active，health=ok、Web 200；此前已完成任务不在本次 manifest 中，没有重新添加或改动其下载内容。

`AGENTS.md` 和 `docs/learning-roadmap.md` 已更新。所有修改保持未提交；没有运行新的 qBittorrent 串行性能对照，不能把本轮连接恢复结果解释为已追平 libtorrent。
