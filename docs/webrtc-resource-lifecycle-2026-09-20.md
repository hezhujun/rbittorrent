# WebTorrent / WebRTC socket 生命周期修复（2026-09-20）

## 现场与可确认原因

修复前 Debian 二进制基线为 `4fe05fc`，SHA-256 `df24f290da7af9c3e30810a94151abe250c7aeb6bfed80c30f4963dce89e8305`，PID 1098297。只读检查发现 1019 个文件描述符，进程实际 soft limit 1024、hard limit 524288；1005 个 UDP socket、4 个 TCP socket。多个 LAN/loopback/Docker 网桥地址各有约 100 个 UDP socket。历史保留日志内 `Too many open files` 共 564138 行，其中 peer session failed 679 行，还影响 Tracker 查询、SQLite 打开与状态保存。错误统计为全服务，不可全部归属某个 hash。

实际依赖 webrtc 0.20.5 的默认（非 dedicated reactor）PeerConnection Drop 不终止后台 driver；close() 才设置 closing 并 abort driver。原 PendingOffer、PendingAnswer 和 WebTorrentStream 只保存 Arc，没有 close 路径。错误 SDP、未获 answer、超时取消、Tracker 后台任务 abort 均可留下 driver/ICE socket。原 WebTorrentStream 的读写 task 也未保存 JoinHandle，读端可能永久等待 channel 事件。

真实本机 ICE 回归在修改前失败：drop offer 后等待 3 秒仍无法重新 bind SDP 中的 host candidate 地址。最初 sandbox 内没有 socket 权限导致的是环境失败；允许本机网络后得到上述真实泄漏失败，不能混淆两者。

## 修复边界与实现

- `WebRtcConnection` 通过 oneshot sender 表示独占生命周期所有权，从构造、offer/answer 到正常 stream 逐步移交。
- 独立 worker 持有 PeerConnection，owner 丢弃即执行 close。即使 caller 在库 build 返回前取消，worker 也会完成短暂初始化，再关闭未交接的连接；不会取消在已启动 driver、尚未拿到 handle 的窗口。
- 全进程最多 32 个 WebRTC 连接，覆盖构造、协商、活跃 stream 与关闭；仅 close 完成后释放许可。达到上限返回明确错误，不限制 torrent 目录或普通 TCP/uTP 候选。
- 未应答 offer 在 Tracker continuation 中 30 秒过期；answer 等待 DataChannel 最多 30 秒。Tracker 应答任务由 JoinSet 拥有，每会话有界，主任务结束/取消时一并取消，向满 peer 通道交接也受预算约束。
- WebSocket announce 全过程共用 15 秒预算；Stopped 在请求远端前撤销对应本地 continuation，远端离线也不阻止清理。
- stream Drop abort 本 stream 的两个 I/O task，并通过 owner 关闭连接。BEP 29 信令字段、SDP 内容和正常 peer wire 交换不改变。

## 目标下载任务的恢复结论

6394a8c1804740e59134e48d5ac1ea01dfc691ba 的磁盘 78/831 片（312 MiB）与旧 Downloading 字段不代表当前在运行。9 月 20 日 00:11（北京时间）启动日志只记录任务恢复清单，未出现该任务下载启动。2977312862496cd7e596e431f6b71de92ef0b150 已完成 4620/4620 片。

当前恢复入口先恢复 Stopped，仅明确记录 service_shutdown 的任务自动续下。两个目标没有停止原因标记；这是既有保守恢复边界，不据磁盘 Downloading 推断运行意图，也不把缺失标记伪造为 service_shutdown。cc50d0cfda1b616b32742c35c25a3b36d1782cd2 的 user_stopped 保留。本步不改变恢复策略或自行启动这些任务。

## 验证

- 修改前失败：`abandoned_offer_releases_ice_sockets` 在允许本机 socket 的环境中因 ICE 地址 3 秒后仍被占用而失败。
- 定向 `cargo test --lib webtorrent` 10 passed；`cargo test --lib websocket` 5 passed（包含 1 项重叠互操作测试）。新增回归共 7 项，原正常双向数据交换测试补充 drop 后端口释放断言。
- 重复创建/关闭 33 个 offer（超过 32 个连接配额）全部重新绑定成功，验证 socket 和许可均被回收。
- 完整 `cargo test --locked`：1658 passed / 0 failed / 9 ignored，包含默认集成测试和 IPv4/IPv6 DHT/uTP 端口共享测试。忽略项为原有需外部环境的测试。
- `cargo clippy --all-targets --locked -- -D warnings` 通过；本次三个 Rust 文件 rustfmt check 与 `git diff --check` 通过。
- 全库 `cargo fmt --all -- --check` 仍报告 HEAD 已有的 `src/discovery/store.rs:336` 格式差异。本步未保留该无关格式化修改；不宣称全库格式检查通过。
- 测试日志位于本机 `/tmp/rb-webrtc-directed.log`、`/tmp/rb-websocket-directed.log`、`/tmp/rb-webrtc-full-tests.log`、`/tmp/rb-webrtc-clippy.log`。以上是本机验证，不是 Debian 新二进制或公网吞吐验收。

## Debian 部署与验收

用户随后明确授权上传与部署。2026-09-20 23:33（北京时间）已完成切换。

- 部署源码仅为当前 Debian 基线 `4fe05fc` 加本次三个 Rust 修复文件；本地 HEAD 的采集目录保留期改动未夹带部署。
- 原生 release 构建通过；Debian 两组定向回归分别 10 passed、5 passed（1 项重叠）。离线测试最初缺少 alloca，按锁文件补齐依赖后通过。
- 实际运行 SHA-256：`87ed832bb33aaccba64e0c66e1936beee0fb00fbc5c572b6c32a99dbc209e63e`，PID `1609121`。
- 旧进程软上限临时提高到 4096 以保证收尾，正常停机成功；新进程 soft/hard 为 1024/524288，没有依赖永久提高限额掩盖问题。
- 5 个任务 ID 清单完整，已验证分片及累计进度无回退；user_stopped 和认证文件保持。未自动启动 6394a8… 或 297731…。
- API health 正常、Web HTTP 200，受保护接口匿名访问仍为 401。
- 首次切换校验 Web PID 未变化失败后自动回滚；核实 Web unit 的 Requires=rbittorrent.service 会使停止 rb 连带停止 Web。部署脚本已修正为切换/回滚后显式恢复 Web，第二次成功；未修改 Web 代码、认证或 unit 配置。最终 Web PID `1609134`。
- 最终回滚备份：`/home/user/.local/opt/rbittorrent/backup-webrtc-r1h00lz3`，包含旧二进制、unit 与停机前后 JSON/元数据快照；首次尝试另有 `backup-webrtc-91cj0vl0`。
- 远端构建、部署脚本和验收报告：`/home/user/rbittorrent-build-webrtc-fix/`。

部署后完成 180 秒、每 10 秒一次的 19 次采样：FD 为 17–24，IPv4/IPv6 UDP 分别为 3/1；进程 PID 不变，API/Web 均 active。新进程日志共 4 次 download starting / metadata discovery sources prepared，Too many open files、WebTorrent connection close failed 和 panic 均为 0。采样报告为远端同目录 observation.json。

这提供了 Linux 真实 socket 回归和部署后短窗口证据，不承诺长期不再发生其他资源问题；没有自动启动两个目标下载，也没有重新测量公网下载吞吐。
