# Oracle 采集目录过期清理与锁竞争

## 现场

Oracle 203.0.113.10 的 rb 进程自 9 月 12 日启动，IPv4/IPv6 UDP 6881 正常，Debian 原始 ping/find_node 及当前 rb 隔离节点接口均收到有效响应。不能把先前 Web 的笼统节点错误认定为 Oracle 协议故障。

采集状态有 `database is locked`，仍持续新增记录，但广播丢弃计数增长。现场同一进程有两条 discovery.sqlite FD；CollectorManager 持有配置 store，RunningDht 又 open 一次，两个 mutex 无法串行化同库写事务。领取 SQL 的查询计划使用 work 索引后 `USE TEMP B-TREE FOR ORDER BY`。数据库约 1,398,619 条，其中约 951,350 条 pending/fetching/retry_wait 首次发现已超过两天，ready 约 5994；数字随采集变化。旧 failedRetentionDays=null 永不清理，旧显式策略也只清理 last_seen 过期的 retry_wait。

## 新规则

- 未取得 raw_info 的 pending/fetching/retry_wait，自 first_seen 满 48 小时删除；新观察只更新 last_seen，不延长生命周期。
- ready/raw metadata 与 private excluded 隔离标记保留。数据条数仍无硬上限。
- 每批最多 5000 条并删除相关别名，整批一个短事务。满批每秒续接，否则一分钟检查；错误五秒后重试。仅采集运行时执行，不隐式启动采集。
- 清理返回 ID 以取消对应 metadata job 和内存 peer 缓存；迟到 save_metadata 对已删除记录不建立无主别名。重新收到该 hash 的新观察可建立新记录，不做永久黑名单。
- 旧 failedRetentionDays API 字段继续接受，读取和保存规范化为 2；Web 移除无限保留/自定义失败天数输入，说明固定规则。

## 锁与性能

Collector 与 RunningDht 共用同一 DiscoveryStore 连接；读取后写入的事务使用 Immediate，避免两个独立 writer 从读事务竞争升级。仍保留 DELETE journal、FULL 同步及既有备份兼容性，没有扩大并发或减少持久化保证。专用 partial indexes 覆盖领取顺序和到期检索；别名 canonical 索引用于批量清理。不设置 metadata 容量配额时不再每次保存全表求和。

不执行在线 VACUUM：删除释放的 SQLite 页由后续写入复用，文件大小不保证立即下降。此步不宣称所有网络丢包或外部进程造成的锁竞争均已消失。

## 验证

新增保留策略回归先在旧实现失败。最终采集相关 30 tests、service 85 tests、严格 lib/service Clippy 通过；Web lint/typecheck/build 通过。覆盖两天边界、最近观察不延期、ready/排除标记保留、旧 null 配置、5000+1 分批、过期任务不再领取、查询计划无临时排序、删除后迟到 metadata 无孤儿别名，以及 metadataFetch=false 时后台仍清理。

Oracle 为 x86_64/glibc 2.31，使用 Zig 0.13/cargo-zigbuild 0.23.4 和服务器只读复制的 OpenSSL 1.1 头文件/动态库交叉编译，未修改服务器系统库。首轮 Oracle 隔离验证删除 6001 条旧记录耗时 1.39 秒、ready 保留且 metadataFetch 仍关闭。正式升级前备份全部状态，原有 5999 条 ready 元数据逐条哈希保持；下载恢复任务为 0。观察到新版无 database locked、dropped=0，但首轮过期 SQL 的 planner 仍选旧 work 索引并临时排序。新增对实际 PRUNE_QUERY 的执行计划回归复现失败，随后显式 INDEXED BY discovery_expiry；这是现场验收中继续修正的清理性能问题。

最终索引修正版 SHA-256 `263e48e6a0a3b27b3f667aa5262de6ade992b9b70d6522c00f271e50e979112d`，Oracle PID 651280。新版在 Oracle 的第二次隔离测试清除 6001 条过期记录耗时 1.38 秒。最终执行计划测试（实际 PRUNE_QUERY）先失败后通过，9 项 store 回归及严格 Clippy 再次通过。

正式库观察：database 连接数由 2 降到 1，error=null、dropped=0，metadata active=4。ready 从部署前 5999 增至观察时 6002；过期队列从约 95 万下降到约 25 万，修正后约每 2 秒删除 5000 条。完整初始备份位于 `/var/backups/rbittorrent-cleanup-q6g_4a1q`，含旧二进制、原状态及 ready 元数据哈希清单；首轮和最终版本部署报告存于该目录。

最终核对（2026-09-20 00:50 北京时间）：升级开始时的历史过期积压为 0；日志已累计清理至少 954926 条。当前 pending=447031、fetching=4、retry_wait=8、ready=6003。原始 5999 条 ready 元数据均逐条 SHA-256 核对通过。观察当时另有 89 条刚满两天的记录，按空闲一分钟周期处理，不能将动态过期计数误称永远为零。

运行状态 goodNodes=103、active=4、dropped=0、error=null、DB 连接数=1。完整结果保存在备份目录 cleanup-result.json；没有更改 Oracle 系统库、防火墙、来源开关或下载目录。此次部署仅 Oracle，Debian 服务未变；Web 的固定策略说明已在本地构建验证，尚未同步 Debian。
