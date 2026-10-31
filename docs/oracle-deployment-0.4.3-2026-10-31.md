# Oracle v0.4.3 发布（2026-10-31）

Oracle API 已发布 v0.4.3，提交 `34d5ee4d2216cd3a9f74e54fb9a802016ed9b5ea`，在线 dirty=false。正式启动恢复 11/11 完成、0 失败；11 个任务、配置与既有 ready 原始元数据全部保留。此结果覆盖[准备记录](oracle-0.4.3-preparation-2026-10-31.md)的“尚未发布”状态。

## 发布来源与连接恢复

用户要求发布到 Oracle，并授权使用 Oracle 进程已有密码验收。固定源码为 v0.4.3 / `34d5ee4d2216cd3a9f74e54fb9a802016ed9b5ea` / dirty=false；源码与 ELF 指纹、Oracle sysroot 兼容构建过程见[准备记录](oracle-0.4.3-preparation-2026-10-31.md)。正式部署仅替换 Oracle API，Debian Web 已为 v0.4.3。

用户提示 Debian 地址改变后，实测其新地址为 `192.0.2.214/24`、网关 `192.0.2.1`，原 `192.0.2.214` 保留为 /32 别名；SSH 主机密钥与原记录一致。已有代理为 `192.0.2.211:7893`。传统 netcat 不支持 CONNECT 的 `-X`，改用 Python 转发；最终经 Debian 直连 Oracle 并对该 SSH socket 设置 TCP_MAXSEG=1200。仍有握手前关闭，不能声称仅地址变更解释了全部连接失败。未修改路由、防火墙、SSH 服务配置或认证。

候选在 Oracle 本机通过 71 项隔离检查，含版本、认证、限速持久化、重启、SIGINT 和统计接口边界。ELF SHA-256 为 `8e7f3fb489e2d231eddd601cda42709085cfcc14b81024af4847c5192742172f`，旧 ELF 为 `4d0f784525e6e9d9bfb71af7bc0e7ccade328cdee140b3233c27003391096201`。安装路径 `/opt/rbittorrent/rbittorrent-service`，系统级 `rbittorrent.service`，数据目录 `/var/lib/rbittorrent/.rbittorrent`。

## 验收工具修正与失败记录

1. 第一轮只读 ready 审计的批量 SQL 被优化器选成 `work(status=?)`，重复读取大型 ready 集合。只读 EXPLAIN 确认后安全终止维护进程，正式 API PID 900849 保持。强制该 blob 查询使用原有主键索引 `sqlite_autoindex_torrents_1`，没有修改数据库 schema 或内容。
2. 第二轮主键审计完成完整 ready 哈希基线并切换新程序。维护期间额外登录查看恢复进度，刷新了服务的单会话令牌，可能使原验证器持有失效令牌；原脚本会把 401 当临时错误继续轮询，最终达到启动验收期限，最终记录 `startup_verify / GateFailure`。随后正常停止新程序并恢复旧 ELF，旧程序 PID 1004619、回滚完成，未覆盖任务数据。未捕获完整逐轮状态，不能确定令牌失效是超时的唯一原因，也不能把它认定为已证实的生产恢复故障。
3. 修正工具在 401 时于原请求截止时间内重新登录一次，后续请求复用新令牌，非 401 继续报错；本地模拟验证通过。第三轮复用第二轮完整 ready-before 哈希基线，检查基线 ID 仍存在并补查新增 ready；发布后仍不使用缓存，全量读取所有原始 raw_info 重算 SHA-256，逐项比较。SQLite 模拟验证补查及最终检测旧条目改变通过。

三个发布进程均独立于 SSH 会话，连接丢失不会中断维护或触发不完整重试。每次启动前检查前轮维护进程已退出、失败/回滚终态明确。原失败回执与最终回执全部保留。

## 数据边界与最终验收

仅保留旧程序硬链接与脱敏哈希/清单证据以支持程序回滚；未备份或覆盖任务、认证、payload 数据。任务 ID、手动暂停、来源 torrent 哈希、选择片、已有完成/验证片保留；下载/上传量单调，剩余字节不增加。认证/unit/设置摘要保持，允许既有公共 Tracker 集合自然新增。

第三轮于 UTC 05:40:22 开始，05:56:31 完成，正常停机约 39.813 秒；发布后 PID 1004985。正式 startup API ready，total=completed=11、failed=0，等待恢复约 400.108 秒。正式登录清单 11 项（9 个 v1 manifest、2 个 pending）与原任务 ID 一致，进度、手动暂停和配置保全检查全部通过。

完整基线 43,044 条；第三轮补查后发布前为 43,052 条 ready。最终重新读取所有 raw_info，43,055 条 ready 中每个原有 ID 的 SHA-256 均一致。基线文件 SHA-256 `56e93d764ffea173189ee22c7e326d956540739d020adf5b2938744bc8d7e821`，未修改发现数据库或使用数据库迁移。

独立最终检查再次确认运行 ELF/在线身份、startup ready 11/11、清单 11 项、匿名任务与统计请求均 401、两轮 service active/Result=success/NRestarts=0、日志 fatal/panic/stack-overflow 为 0。真实发现样本的 Tracker scrape 返回 status=ok、seeders=0、leechers=0，来源 `http://1337.abcvg.info`；这是有效 0，不是未知，也不代表所有 Tracker 或整个网络没有做种。

Debian Web 页面和双后台代理在切换过程中通过；Oracle 首次检查失败后重试通过，原失败保留。发布完成后再次独立复验，双后台健康 200、版本身份、匿名任务 401 及 Web 稳定性均通过，两个后台均无失败重试。Web 仍 v0.4.3、Debian API 仍 v0.4.0，均 dirty=false。未推送 Git；未完成正式登录后的浏览器交互验收。

回执与执行过的维护工具见 [validation/oracle-0.4.3](validation/oracle-0.4.3/)。脚本为本次发布的审计证据，包含固定 PID/路径/指纹，不能直接当通用部署入口。`python3 docs/validation/oracle-0.4.3/test-maintenance.py` 可离线检查会话更新与基线/最终重算行为。程序回滚引用位于 `/var/backups/rb-oracle-043-_4mzn1xb`；前两轮目录和失败回执均保留。
