# qBittorrent 并行供数对照（2026-09-14）

用户明确允许并行。本次针对远端当时唯一保留的下载任务 `cc50d0cfda1b616b32742c35c25a3b36d1782cd2`，不重建已被用户移除的其他任务，不修改原 qBittorrent 配置或任务。

使用原容器相同 image ID 的临时 qBittorrent 5.2.1 / libtorrent 2.0.12.0，独立配置与空 payload，读取同一原始 torrent。API 只监听 loopback；原实例有效 API 配置和临时实例均为 proxy_type=None、proxy_peer_connections=false，原实例没有配置 proxy host。历史 Proxy Profiles 开关不能作为代理已启用的证据；未读取认证凭据。

临时实例开启 DHT/PEX、关闭 LSD/UPnP，连接上限 100，并向其加入 rbittorrent 已持久化的 482 个合法公网 endpoint。屏蔽本机地址及获取到的公网出口地址，逐次检查 peer client，未观察到本机互供。并行共享带宽和远端上传额度；rbittorrent 已有进度/运行态，qBittorrent 从零启动，两者请求策略、候选池热度和连接上限不同，因此不是严格吞吐基准。

## 240 秒观测

| 客户端 | 开始完整片 | 最后采样完整片 | 新增验证内容 |
|---|---:|---:|---:|
| qBittorrent | 0 | 2 | 1 MiB |
| rbittorrent | 34 | 41 | 3.5 MiB |

piece 为 512 KiB。qBittorrent 峰值 6 个已连接 peer，累计 downloaded 1,836,318 bytes（含未完成片等，不能当完成内容），最后进入 stalledDL；rbittorrent 约 60 秒后到 41 片并保持。qB 两片在停止后逐片从实际 payload 读取，按 API 返回 piece SHA-1 独立校验通过。rb 增量来自生产 manifest，本次未额外重新读取正式 payload 做独立哈希。

qB 的有效供数主要来自 `203.0.113.47:21345`（BitComet 2.20 Mac，TCP，采样观察加密连接），采样该连接最多 received 1,523,712 bytes；另一个 uTP endpoint 仅 1310 bytes，不能将这些 peer 字段与全局 payload 完成量混同。`203.0.113.22:18423`（BitSpirit 3.6.0）在 qB 中也无供数，flags 描述为本地 interested、远端 choked、snubbed。

## 判断及新线索

本轮没有复现“qB 持续高速而 rb 完全无数据”的差异；两个客户端均主要依赖少量供数者并出现停滞。这支持 swarm 供数不稳定是因素之一，但不能排除 rb 实现缺陷，更不能宣称性能胜过 libtorrent。先前 TCP reset 探针的三个 endpoint 没有在本轮 qB 采样中显示稳定供数，未抓取 qB TCP RST 包，所以不能宣称已证明 qB 在相同阶段同样 reset。

核对同一 BitComet supplier 的 rb 历史日志，16:48:53 UTC 与 16:51:30 UTC 两次出现 `assembled piece hash does not match metainfo`，此前分别提交 17 片和 4 片；随后另一会话提交 20 片并正常结束。这是需要独立定位的线索：远端坏数据、断线部分 piece 缓存及多 peer 组装均需用原始 block/完整 piece 对照验证，不能只凭日志认定任一方有错。qB 本次 total_wasted=1310，未见整片规模的 wasted 增量；两个客户端请求 piece 不一致，该观测不能直接证明 rb 哈希/组装有错。优先后续测试这个可破坏有效供数会话的路径。

## 收尾与证据

远端证据 `/home/user/rbittorrent-peerdiag.7bUkCs/qb-parallel-89mrfa_d/`：samples.json、validation-input.json、summary.json、source.torrent 和隔离 payload。脚本 rb-qb-parallel.py / rb-qb-validate.py 保留。临时容器 `rb-qb-parallel-mrfa_d` 已停止并移除，隔离证据保留。原 qbittorrent 容器继续运行，API/Web 两 unit active；没有重启正式 rb 服务或恢复用户手动停止任务。本次没有生产代码修改，不重复运行无关测试。

API 字段依据 [qBittorrent 5.0+ 官方 Web API 文档](https://github.com/qbittorrent/qBittorrent/wiki/WebUI-API-%28qBittorrent-5.0%29)，结果以现场返回值为准。
