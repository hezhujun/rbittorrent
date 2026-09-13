# 新任务 BEP 5 Port 前置兼容（2026-09-14）

上轮修复已提交为 `0fbb2b8`，提交后工作区干净。继续检查两个未供数任务：cc50d0cfda1b616b32742c35c25a3b36d1782cd2 为 0/1439，cd56c6d74244c6bf6a10ff8e484bdf78c015394c 为 151/1484。大任务 cc9c…9d10 由用户手动停止，停止记录已确认，不自动恢复。API/Web 均 active。

新任务 DHT 返回 300+ 候选，不能称为无发现。真实端点 203.0.113.41:23222 握手 hash 正确，reserved=0000000000100001；发送长度 3 的 Port(ID 9)、长度 139 的扩展握手(ID 20/ext 0)、长度 181 的 Bitfield(ID 5)，库存置位 1429。当前实现将 Port 计入首次库存窗口关闭，导致 Bitfield 被提前拒绝。该探针只证明消息序列，不证明端点会供数；不同任务可能共享 endpoint，不能仅凭 endpoint 将日志归属某 hash。

独立测试覆盖非 Fast Bitfield 与 Fast Bitfield/Have All/Have None 的 Port 前置和重复库存拒绝，旧代码明确失败。修复仅在接收端两个首次库存判断中允许 Port；继续收集 DHT port 候选，不改变后续验证、private 隔离、发送顺序、请求账本或 Have/数据前置限制。原 wire 测试增加 Port 并贯通 Request/Piece/哈希落盘。194 项会话测试通过。

已设置本任务每 10 分钟心跳监控，仅在恢复供数、服务异常或新可操作证据时通知；大任务保持用户停止状态。

完整回归为 1567 passed / 0 failed / 8 ignored，30 套件，严格 Clippy/fmt/diff 通过；日志 `/tmp/rb-port-full.log`、`/tmp/rb-port-clippy.log`。128 个 Rust/Cargo 文件与 Debian 构建一致。候选二进制 SHA-256 `93ec79e4697a5e4d081aa2968af3ac9727c110d04a5887c739aecdb05ffdfdc6`。

真实端点生产 `connect_peer_session` 探针接受扩展握手和 1429 片库存，收到 Unchoke，12 秒观察结束时 peer_choking=false；不发送下载 Request，因此该探针不声称实际供数。远端证据 `/home/user/rbittorrent-peerdiag.7bUkCs/port-probe.log`。

部署备份 `/home/user/.local/opt/rbittorrent/backup-peer-port-rmsd582_`，安装与运行 hash 均为上述 93ec79e4；审计 `deployment-port.json`，API/Web active、health=ok、Web 200。部署前旧任务已经间歇增长到 174 片，该增长不能归因于本次 Port 修复。大任务停止原因保持一致，新进程日志没有为该 hash 初始化下载，完成位仍为 3169。

该真实端点在新服务中会话持续 105179 ms，received_messages=4、accepted_bytes=0，随后正常关闭；已消除本地 Bitfield 提前拒绝，但未证明其供数。不能把库存、Unchoke 或连接存活等同于实际下载。

最终 300 秒正式观察（`production-port-observation.json`）：新任务 0/1439、旧任务 174/1484 均无新增已验证分片；已结束会话也无有效 bytes。八类目标协议错误为零，但仍有远端 reset、超时与无数据淘汰，因此仅可判定本次 Port 提前拒绝已修复，不能宣称公网供数已恢复。API/Web 正常，PID 1144850 未变。后续心跳监控以此为基线，继续分析而非重复报告相同停滞。
