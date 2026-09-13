# 普通 torrent 的共享 DHT 发现补全（2026-09-13）

## 现场与根因

基线是 `codex/dht-discovery` 的 `78afe4f`，开始时工作树干净。Debian 正式 API/Web 均 active，运行二进制 SHA-256 与交接记录一致。历史实验与回滚目录已删除，本轮创建独立目录及新备份，没有把旧报告路径当作现存证据。

三个正式任务均为公开 v1 `.torrent`，没有内置 announce、announce-list 或 nodes。公共 Tracker 设置有 289 项，实际有响应和返回候选；多数候选连接超时，少数 uTP transport 成功后 BitTorrent handshake EOF。最近会话日志仅见一个 TCP peer 供数，多次收到不完整 block 后无进展退出。大任务完成位从 1712 增至 1713，说明不能将现场描述为“完全无法连接”或“部分分片缓存完全失效”。另两个任务仍为零片。

代码确认：普通 `.torrent` prepare 只在 `initial_dht_collection.verified_nodes` 非空时查询 DHT；没有 nodes 的任务未查询服务的共享路由表。magnet 另有 deferred DHT 路径，因此以前 Ubuntu magnet/Tracker 下载成绩不能证明普通 torrent 的 DHT 路径正常。该缺口是确定的发现能力缺陷，但不是每个候选连接失败的完整解释。

## 协议与改动

[BEP 5](https://www.bittorrent.org/beps/bep_0005.html) 的 get_peers 使用 raw 20-byte info hash，从当前路由表迭代查找；announce_peer 必须回传对应节点的 token 和本地 peer 端口。metainfo nodes 是 bootstrap 提示，不是使用已有路由表的必要条件。[libtorrent 设置文档](https://www.libtorrent.org/reference-Settings.html#use_dht_as_fallback)也区分 DHT 是否仅作为 Tracker 失败后的回退；文档当前版本不能当作 Debian qBittorrent 的实际设置。

公开普通 v1/hybrid torrent 在完成 metainfo/private 检查后，复用 deferred shared DHT worker，候选进入原有 256 项发现队列、endpoint 过滤、peer cache 和出站退避调度。prepare 不等待查询；每轮完成后等待 60 秒再查，覆盖共享节点后台 bootstrap 尚未就绪和后来 swarm 变化。每任务只有一个串行查询，不重建共享 DHT。磁力 metadata 的隐私边界及原有单次查询策略不变，纯 v2 保持原路径。

合并 LSD/DHT 接收器增加下游关闭分支：即使上游没有发消息，下载 Stop/drop 也会释放接收器，使查询或间隔等待及时取消；不会关闭其他消费者持有的共享 DHT。没有修改 Request 窗口、uTP 拥塞算法、payload 提交或 checkpoint 格式。

日志增加按 info hash 汇总的 DHT 候选数量，没有打印 source、Tracker URL、认证内容或每 block 明细。

## 测试

先写回归，再修改生产代码：

- 普通无 nodes torrent 的 prepare 返回后必须发出 get_peers、按 token announce，并交付响应 peer；旧版在等待 get_peers 时超时，修复后通过，另覆盖下一轮查询。
- 合并发现接收器被 drop 后，两个闲置上游必须在 200 ms 内观察到关闭；旧版超时，修复后通过。
- torrent runner 定向测试 53 passed，包含已有 private/magnet/v2 测试。

本地首次测试被沙箱禁止 socket，不能作为协议失败证据；允许 loopback 后重新复现了上述确定失败。

## 部署与实战

本轮 Debian 构建/实战目录：`/home/user/rbittorrent-peerdiag.7bUkCs`。调试前新备份：`/home/user/.local/opt/rbittorrent/backup-peerdiag-1rpe79e1`，含二进制、manifest、sidecar 及 metadata blob。临时 debug drop-in：`/run/user/1000/systemd/user/rbittorrent.service.d/90-peer-diagnostics.conf`。

实战使用官方 Ubuntu 24.04.4 Server torrent，校验原始 info SHA-1 为 `62a4d9e139f3315f8716bcccca0cc984a9809da1`，保留原始 info 字节，删除顶层 Tracker、nodes、WebSeed 等来源，仅保留空 announce 和 info。旧版、新版串行运行于各自新目录，API 为随机 loopback 端口，DHT/peer 为独立端口。此实验验证 DHT 下载通路，不是吞吐公平基准。

验证结果：lib 1393 passed / 3 ignored，service 78 passed；完整默认与集成测试共 1555 passed / 0 failed / 8 ignored，30 个套件。严格 `cargo clippy --all-targets -- -D warnings`、`cargo fmt --all -- --check`、`git diff --check` 通过。128 个 Rust/Cargo 源文件的本地与 Debian SHA-256 一致。

| 120 秒隔离实战 | 最后一次采样完成片 | 采样最高连接数 | 停止收尾后的独立 SHA-1 验证 |
| --- | ---: | ---: | ---: |
| 旧版普通 torrent 路径 | 0 | 0 | 0 |
| 修复版共享 DHT 路径 | 132（33 MiB） | 7 | 147（36.75 MiB），全部正确 |

新版首次冷查询返回 0 候选，第二轮于启动约 76 秒后返回 217 个候选，之后出现 TCP/uTP 连接和真实分片下载。两版均正常 Stop，冷启动恢复 stopped；新版恢复完成位仍为 147。收尾的 15 片没有计入采样成绩。脚本 `stop_seconds` 包含停止、独立哈希和冷恢复，不能作为纯 Stop 延迟。

证据为目录下的 `before-dht/`、`after-dht/`，各含 samples、final、validation 和 service.log。这个结果证明普通 torrent 的共享 DHT 下载通路恢复，不能解释为请求调度吞吐提升，也没有进行本轮 qBittorrent 速度对比。

### 正式部署确认

安装与运行二进制 SHA-256：`a3af50126f74667cbe5a1fb6b245a981c1e58e097c75241b193d729fc6cb6547`。部署前新建一致性备份 `/home/user/.local/opt/rbittorrent/backup-dhtfix-npmggmzi`，包含旧二进制和最新恢复状态；本步没有 checkpoint schema 迁移。部署审计在 `deployment.json`。

API 与 Web 最终均 active，health 返回 `{"status":"ok"}`，Web HTTP 200。Web unit 的 `Requires=rbittorrent.service` 使其随 API stop 停止，API start 不会自动带起 Web；本轮收尾已显式启动 Web。后续部署须在恢复 API 后显式恢复原本活动的 Web，并分别验证。

正式大任务 `cc9c…9d10` 部署前为 1716 片，首轮 DHT 返回 86 候选、第二轮 116；`cd56…5394c` 首轮返回 28 候选，完成位由 0 增至至少 3；`cd5f…8005` 首轮返回 13 候选，有 2 个成功握手缓存记录，但观察时仍为 0 片。peer cache 成功记录是历史握手证据，不等于当前在线连接数。新日志仍有远端 reset、未读完的 frame、少量 uTP STATE phase 错误和无进展退出；本步不宣称这些都已解决。

原正式数据、恢复状态、认证配置和 qBittorrent 实例保留。调试 drop-in 仅在 `/run` 下，重启主机后失效，当前仍启用 peer transport/uTP/lifecycle debug；不要在它仍引用 debug.env 时删除对应备份目录。实战及构建缓存本轮新生成，未按旧清理指令自动删除。

正式 API 的认证读取没有执行：自动审批拒绝了从进程环境提取密码，之后没有绕过该限制；正式现场证据来自 journal、恢复状态和服务健康检查。隔离实战服务使用自身全新目录及本地测试 API，与正式认证无关。

最终收尾复查：两个此前为零片的正式任务 `cd56…5394c` 与 `cd5f…8005` 均已推进到 5 个 verified pieces；大任务为 1716 片。API/Web 均 active，health ok，Web 200。因此本轮已观察到两个受影响任务从零进度恢复真实分片下载，仍不能保证所有 swarm 的持续速度。
