# 惰性 DHT 池与 peer 端口复用（2026-09-26）

## 问题与修复

Oracle 的 DHT 配置为 UDP 6881，但服务通过 SharedDhtPool 注入 Manager 时没有设置旧的 dht_runtime 字段。peer_listener 因此主动排除 DHT 预留端口，从 6882 起寻找独立 TCP/UDP 端口。直接注入 DhtRuntimeHandle 的旧路径本来支持共享，这解释了旧集成测试通过而生产服务仍分端口的差异。

默认 peer listener 现在先取得池的实际 runtime，以其实际 IPv4 地址/端口绑定 TCP，将 uTP 订阅接到已有 SharedUdp 接收入口；随机 DHT 端口也使用运行时实际值。固定 TCP 端口冲突时返回错误，释放此次临时租约，不递增回退。TCP 与 uTP 初始化均成功后才发布缓存服务。

Manager 为共享 peer listener 保留独立 DHT 租约；采集器停止、重新启动不会销毁该 runtime 或改变节点身份。Manager 释放后，最后消费者退出才释放 UDP。显式提供同地址/端口的 peer listener 也接入池的共享入口，包括 IPv6；显式不同端口和未配置 DHT 的路径保持原行为。UDP Tracker 的独立 socket 不在本次范围。

本次没有把默认服务改为双栈 peer listener：默认仍按 DHT IPv4 地址绑定 TCP/uTP；IPv6 共享通过显式 IPv6 listener 验证。private torrent 不向 DHT 公告自己的 hash；服务级 DHT 监听生命周期与单任务发现策略分开。

## 本地验收

- 修复前新增回归在允许网络的环境真实失败：池地址 `127.0.0.1:55645`，peer listener 却为 `0.0.0.0:6881`。首次沙箱运行仅因 socket 权限失败，不将其计作缺陷复现。
- 新增 2 项 Manager 回归通过：并发初始化、实际端口一致、采集租约释放/重新获取、节点身份和最终端口释放；固定 TCP 冲突无回退、失败清理后重试成功。
- `cargo test --test udp_port_sharing_test`：6 passed，覆盖 IPv4/IPv6 共享/独立模式及惰性池；真实 TCP 握手、KRPC ping 与 64 KiB uTP 下载，校验文件内容和端口释放。采集器释放租约后继续供数。
- `cargo test --all-targets`：1717 passed / 9 ignored；随后仅增加测试内的 TCP 握手验收，6 项集成测试再次通过。
- `cargo clippy --all-targets -- -D warnings`：通过，最终测试补充后再次通过。
- macOS 测试链接器仍有既有 compact unwind 大小警告，不影响运行。
- 本地独立服务进程：HTTP 上传合成公开任务后，同一端口 TCP 握手、DHT ping、uTP SYN/STATE 均通过，正常退出 0.042 秒。初次 private fixture 被既有 Tracker 准入正确拒绝，后改为公开合成 fixture；不修改 private 规则。

## 部署

用户授权本地验收后部署 Debian 与 Oracle。Debian 保持配置 DHT 16881，peer TCP/uTP 随之共用 16881；Oracle 保持 DHT 6881，peer TCP/uTP 共用 6881。部署二进制以当前主线加本次修复构建，Oracle 同时包含其旧基线之后已经验证的连接、上传与 FIN 修复。

### Debian

- 原生新增 Manager 回归 2 passed；最终 UDP 端口集成 6 passed，包含真实 TCP 握手。首次源码包遗漏 Cargo 声明的 tools 目标，补齐后构建及测试通过。
- release SHA-256 `36383646cafe5c7b97ecb3b190d7b46756d79ae167658efab9db0d35c99ad9d4`。
- 隔离服务 TCP/DHT/uTP 验收通过，正常退出 0.016 秒。
- 备份 `/home/user/.local/opt/rbittorrent/backup-shared-port-gbvt4ohz`；生产正常停机 5.932 秒，新 PID 1361755。
- 部署时实际为 2 个任务，清单、已验证片/进度、手动暂停和认证全部保留；Web 已恢复，health/auth-status 与匿名 401 通过。不能沿用旧五任务快照。
- `ss` 确认 TCP 0.0.0.0:16881、UDP 0.0.0.0:16881；目标任务初始化日志为 peer_listener=0.0.0.0:16881。

### Oracle

- glibc 2.31/Zig 0.13 交叉 release SHA-256 `ad83664b049a82d7df156dd4918d773ad86d52b98b9fb69ab64624b7a91adf99`；临时 Zig 目录缺失文件，从同版缓存 wheel 恢复，系统库未改。
- 独立服务 TCP/DHT/uTP 验收通过，正常退出 0.068 秒。
- 备份 `/var/backups/rbittorrent-shared-port-xinuwswt`；新 PID 695865，TCP/UDP 均监听 0.0.0.0:6881，旧 peer 6882 不再监听。
- 部署前后 3 个任务清单一致，已验证片/进度、手动暂停和认证保留；health/auth-status 与匿名 401 通过。原有 **13,948 条 ready 元数据哈希全部保留**，校验时共 13,957 条。
- 初次采集哈希分页查询使用 work 索引并临时排序，导致校验较慢；准备改为主键索引时原预检已进入切换，保护条件阻止了中断，原部署继续运行。最终在确认新二进制已运行且完整备份存在后，暂停本次旧校验进程，改用显式主键索引重验所有任务/进度/认证和 ready 哈希，107.083 秒完成；通过后结束冗余旧校验进程并写入部署记录。生产 PID 始终为 695865，没有再次重启，也未改变服务数据库 schema。

### 公网验证

Debian 向 Oracle 公网 UDP 6881 分别发送真实 KRPC ping 和 uTP SYN，收到同一端口的合法 KRPC reply 与 uTP STATE；这证明共享接收分发已在生产生效。TCP 6881 最初被既有主机防火墙拒绝；用户随后明确允许开放，已添加仅 TCP 6881 的 ACCEPT 规则并保存至 `/etc/iptables/rules.v4`，`netfilter-persistent.service` 已启用。原规则备份于同一部署备份目录的 `rules.v4` 和 `iptables-before.txt`。放行后 Debian 公网实测 TCP 连接及目标 `cd55061a21e3ded54a0fbd1fa803e9e21a1bac70` 的 BitTorrent 握手均通过，DHT/uTP 同时复核通过。Oracle PID 保持 695865，未重启服务。端口和握手成功不等于文件已经供数，实际目标 payload 尚待观察。

源代码基线 `543cc9dc5ca5cc54d6de2d878ce4cda49877d1f2` 加本次工作区修复，源码归档 SHA-256 `6d3de2ebefa140da99374592cd13da3b1a2285706dce9dc68b5c841551cad62c`。
