# 下载流水、存储与公网验证（2026-09-13）

## 范围

在 `/home/user/rbittorrent`、`codex/dht-discovery`、`8f50ff7` 及已有未提交 checkpoint 合并优化上继续实现，没有切换工作树或覆盖历史修复。随后按用户要求将本轮代码、测试和报告一起提交。

本报告落实 `download-next-improvements-2026-09-13.md` 的六个改进方向。所有性能数字是具体机器、fixture 或短时公网样本，不表示所有 swarm 已追平 libtorrent。

## 代码变化与下载影响

1. **共享锁与网络解耦。** v1/hybrid/v2 在锁内选择分片、登记 claim、更新 availability，锁外发送 Interested/Request/Have/上传 Piece。慢 socket 不再占住其他 session 的调度锁。单次 wire 写及请求批次有最多 10 秒截止，失败关闭会话而不重发部分帧。
2. **锁外磁盘提交。** 每 torrent 固定 8 路索引分组提交锁，相同 piece 严格互斥、不同 piece 有界并行；短共享锁取快照，锁外校验及 write/flush/sync_data，再合并 verified、claims 和完成广播。checkpoint 在后续 wire 动作前完成。endgame 败者不能重复写盘；private scope 切换等待正在进行的提交，不直接丢弃该 future。每片保留 sync_data；最后完成片等待布局/权限收尾，再发布完成。这仍不是完整的异步磁盘队列或磁盘批量事务。
3. **有界两片流水。** active + 一个预取 piece 共用 reqq 与最多 128 个在途请求；只有两片合计不超过 4 MiB 才预取。多 peer 初始领取先公平分配，取得有效 block 后才预取。乱序 Piece 按索引路由，完成、Reject、Cancel 仅撤销对应 piece 的请求；session 退出释放所有自有 claims。
4. **部分分片接力。** 断线计划最多缓存 64 片、按整片容量计 32 MiB；下一位 claimant 复用已经收到的 block，只请求缺失内容。完整坏片不得缓存，最终仍做整片 hash 校验。unchoked 请求自身超过 60 秒时退出，其他分片的进展不能无限掩盖缺块；非 Fast 重发更新请求时间，Fast 不重发。当前采取连接退出后的接力，不支持多个在线 peer 同时写同一个共享 assembler。
5. **静态 metadata 分离。** 生产 v1/hybrid 使用 checkpoint version 2，动态进度引用相邻 `.checkpoint-meta/<sha256>.json`；metadata 不再随每片重复写入。manifest 与 sidecar 各保存一份静态 blob，保持各自可恢复。旧 pretty/compact 完整 JSON 可读，纯 v2 原有持久化不迁移。新 blob 先持久化并 sync 目录再发布引用；冷读验证 SHA-256、拒绝 symlink，目录 0700、文件 0600。每 manager 最多缓存 16 份 metadata。任务移除删除恢复引用，未引用 blob 暂作为缓存保留，避免误删其他任务共享 metadata。
6. **有界诊断。** session 退出汇总 transport、存活时长、有效/提交字节、payload 排队及 I/O、checkpoint 等待、退出阶段；uTP 保留截断到 256 字符的 driver 原因，checkpoint 记录批量合并数量。未引入每 block 永久日志，也未记录认证信息。

恢复文件升级意味着旧二进制无法直接读取新 version 2 checkpoint；部署必须同时备份二进制、manifest 和 sidecar，回滚一起恢复。所有恢复完成位依然只是待验证声明，冷启动仍重读实际 payload 校验。

## 回归证据

先补测试再实现。阻塞 Request 的 fixture 复现共享锁占用；锁外提交 fixture 验证另一个 session 可以取得共享状态及重复完成幂等；两片 fixture 覆盖 reqq 总上限、乱序完成和仅取消目标片。断线 fixture 证明下一会话只请求缺失 block。完整坏片缓存和“其他进展掩盖旧请求超时”测试均先失败后通过。

新格式测试覆盖旧 JSON 迁移、恢复一致性、metadata 摘要损坏和目录 symlink；wire 写截止与 uTP 原因保留有独立回归。

- `cargo test --lib`：1391 passed、3 ignored。
- `cargo test --bin rbittorrent-service`：78 passed。
- 全部默认测试与集成测试：1553 passed、8 ignored，30 个测试套件完成。CLI fixture 通过正式恢复 API 读取新旧格式，接受合法的预取消息顺序，并隔离默认监听端口和 LSD。
- `cargo clippy --all-targets -- -D warnings`：通过。
- `cargo fmt --all`、`git diff --check`：通过。
- Debian 原机构建 `release --locked --offline`；124 个 Rust/Cargo 文件 SHA-256 与当前工作树一致。

## Debian checkpoint 测量

使用同一个 Ubuntu 12991-piece 的只读旧格式 fixture；输出写入专属临时目录。20 次保存，每次累计计数都通过重新恢复检查。

| 指标 | 紧凑完整 metadata | metadata 拆分 |
| --- | ---: | ---: |
| 每次 manifest + sidecar | 2,347,387 bytes | 439,647 bytes |
| 串行中位 | 前轮 91.5 ms | 59.7 ms |
| 20 并发墙钟，同机复测 | 207.2 ms | 102.6 ms |

拆分的第一次并发样本为 319.3 ms，不能忽略；复测显示存储和调度波动明显。体积下降约 81.3% 是稳定结构性变化，耗时不是固定收益承诺。原先“每片重写约 9.57 MB 状态”指 manifest 与 sidecar 的全量 pretty JSON 总输出，包含重复 metadata 和进度，不是分片 payload 大小，也不是网络重下 9.57 MB。

## 实战发现并追加修复的磁盘串行瓶颈

第一版仅将 payload I/O 移到共享锁外，但使用整 torrent 单一提交锁。本轮 180 秒完成 1977 片 / 494.25 MiB，收尾独立验证 2007 片。192 条 session 汇总记录显示：40 条会话收到有效数据；payload I/O 累计 157.1 秒，等待提交锁累计 3307.7 秒，checkpoint 等待累计 472.7 秒。等待时长跨 session 累加，不能当作单次墙钟耗时；但串行磁盘操作几乎占满试验时段，足以确认新的队头阻塞。

随后先增加阻塞 piece 0、要求 piece 1 仍能落盘的失败回归，再改为固定 8 路提交。累计网络计数按每片增量更新，而不是对并发旧快照取 max；完成位只更新对应索引。最终片判断与普通完成发布保持同一短锁临界区，避免两个最后片都误以为对方未完成而遗漏布局收尾。

当轮 qBittorrent 对照 5800 片 / 1450 MiB / 180.01 秒，收尾独立验证 5832 片。最终并行版复测见下。

## 实战发现并修复的 Stop 辅助工作积压

并行版所有 peer 已退出，但首次严格等待 Stop 终态仍超时。原因位于 `start_dht_candidate_collector`：BEP 5 Port 提示进入无界通道，辅助验证器串行 ping 且未订阅任务 shutdown，runner 退出后仍等待其耗尽队列。

黑洞 UDP fixture 在确认 ping 已发出后请求 Stop，旧代码超过 300 ms 仍不返回；修复为 256 项有界非阻塞候选通道、最多 4096 项去重和结果，并在接收及验证期间监听 shutdown。停止只取消当前下载的验证等待，共享 DHT 节点继续由其他使用者持有。该限制不涉及采集目录记录数量。

首次并行试验的 Stop 超时不能作为通过验收；其 4862 个持久化完成位已经独立逐片 SHA-1 校验，冷启动新格式准确恢复为 stopped / 4862 片 / 0 连接。部署使用加入 DHT 取消修复并重新实测的版本。

## 公网与部署

使用新临时下载目录、同一官方 Ubuntu torrent、34 个 Tracker，qBittorrent 5.2.1 / libtorrent 2.0.12.0；测试客户端串行启动，排除同机 qB 数据来源。qB 限制 20 个总连接，rb 的出站和入站上限独立，不能称连接限制完全相等。

| 版本/实战 | 180 秒已验证分片 | 有效完成量 | 全程平均 |
| --- | ---: | ---: | ---: |
| 前轮 checkpoint 合并版 | 1880 | 470 MiB | 2.61 MiB/s |
| 本轮单路磁盘提交 | 1977 | 494.25 MiB | 2.75 MiB/s |
| 本轮八路提交 | 4858 | 1214.5 MiB | 6.75 MiB/s |
| 加入 DHT Stop 修复 | 4990 | 1247.5 MiB | 6.93 MiB/s |
| 本轮 qBittorrent 对照 | 5800 | 1450 MiB | 8.06 MiB/s |

最终数据路径相对前轮完成量约 2.65 倍，达到当轮 qB 样本约 86%；公网 peer 池会变化，rb 最多在线 37 个、qB 为 20 个，不能据此宣称已全面追平 libtorrent。

`serial-finalio-v02qq3zx` 停止收尾后独立 SHA-1 校验 4998 片 / 1,310,195,712 bytes，全部标记完成位正确；冷启动也恢复 4998 片、stopped、0 个连接。另一边 qB 始终 stopped、0 bytes。8 次可观察失败重试间隔为 75–77 秒，均没有绕过冷却；新 endpoint 优先与重复租约由定向回归覆盖。末态没有 connecting，DHT 验证器正常退出，不再有任务停止超时。

最终数据路径累计 payload 排队 114.8 秒（前一单路版 3307.7 秒），payload I/O 424.1 秒、checkpoint 等待 1169.3 秒；这些跨 session 累加且处理了更多分片，不能直接当墙钟或独立瓶颈比例。排队大幅下降与本地阻塞 fixture 一起支持“整 torrent 单路提交是主要瓶颈”的判断。

严格 Stop 诊断另发现 6 个 Tracker updating 残留：原 attempt guard 只在聚合发现生效。新增现有 Stopped 取消测试断言后先失败，再把 guard 扩展到全部公告路径，并让批量响应持有 guard 至处理完成。该诊断修复不改变分片下载/持久化策略；部署版本另做短公网下载与严格 Stop 复核。

uTP 原因日志中有大量 `FIN requires a connected socket`，以及少量非法阶段 STATE、FIN ACK 超时、broken pipe。它们包含传输竞速失败者和关闭过程，不能把每条都算作供数 peer 退出，更不能直接推出某个拥塞算法缺陷。当前结果没有 Fast outstanding 账本错误。仍未实现 SOCKS/HTTP peer proxy、TURN、`ut_holepunch`、在线共享 assembler 或 libtorrent 式速率/RTT 请求队列；这些属于独立能力差异，不是本轮已经修复的内容。

部署版本短实战 `serial-releasecheck-51h4ut4z`：60 秒完成 788 片 / 197 MiB，收尾 803 片 / 210,501,632 bytes 全部独立 SHA-1 匹配，冷启动恢复为 803 片、stopped、0 连接。终态 Tracker 为 9 empty、25 failed、4 enabled，updating 为零；最新 endpoint connecting 为零，Fast outstanding 错误为零，DHT 验证器正常退出，无 Stop timeout。

全量回归还暴露并修正两处测试同步假设：UDP 用例在下载已 Completed 后调用 Stop 可以合法返回 NotRunning，测试必须核对真实 Completed 而非无条件 unwrap；private 用例须等待 Completed 公告再要求 Stopped，不能把 payload 刚可读当成协议完成。这些改动不改变生产 Stop 或私有 torrent 规则。

## 最终部署

- Debian 本机 `cargo build --release --locked --offline` 完成，124 个源码/Cargo/测试文件与当前工作树 SHA-256 一致。
- 正式服务 `systemctl --user is-active rbittorrent.service` 为 `active`，`/api/v1/health` 为 `{"status":"ok"}`。
- 构建、安装路径与 `/proc/<MainPID>/exe` 三份 SHA-256 一致：`8fa06704d0800a98b6b7b85fcb6ed52360d584c7176bbde9ece981626776d9b9`。
- 已替换的旧版 SHA-256：`3fde7d21e181a9ecbf4ab216ac810526a4378489aa926b93e4cf6c59d519d4b0`。
- 回滚备份：`/home/user/.local/opt/rbittorrent/backup-downloadio._fo67e2g`，含旧二进制、4 个升级前恢复文件，以及 `state-paths.json` 路径清单。回滚时先停止服务，恢复二进制及 `states/` 中对应 manifest/sidecar，再启动；不能仅替换旧二进制而保留 version 2 状态。
- 部署脚本与校验结果保存在 Debian 构建目录 `rb-download-io-deploy.py`、`download-io-deployment.json`；异常会恢复二进制与状态备份。原 qBittorrent 配置和任务未修改，临时对照容器已清理。
- `AGENTS.md` 和 `docs/learning-roadmap.md` 已更新。本轮代码、测试和报告随本次提交保存，没有替换或遗漏此前未提交修改。

原始实战目录均位于 Debian `/home/user/rbittorrent-publicfix.mZPziT/`；本地未保存大体积 payload。

2026-09-13 收尾：用户要求提交代码并删除旧测试缓存和备份。上述实战原始目录及旧回滚备份按此要求清理，历史路径仅保留用于说明实验来源；测量结果保存在本报告。正式下载数据、当前恢复状态和安装二进制保留。
