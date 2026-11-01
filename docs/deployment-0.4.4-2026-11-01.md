# 文件进度 v0.4.4 双机部署（2026-11-01）

Debian API/Web 与 Oracle API 均已部署 v0.4.4，在线身份 dirty=false。任务、配置及进度保全验收通过；Oracle 正式文件进度字段已验收。

固定源码 v0.4.4 / `19f310f9743b8bd3e65dae0df96d1851d606f770` / dirty=false。源码归档 SHA-256 `f6b8041bad70b043f95637a0704de27011238eae8b466d88c7ccb11f25db5332`。新增每文件 completedBytes，按已验证分片与文件字节交集计算；v1 跨文件分片、v2 文件间对齐分别处理。Web 显示完成大小和最多两位百分比，有剩余最多 99.99%；旧 API 缺少字段显示“—”，空文件为 100%。不把接收流量或未验证缓存计入完成进度。

## 构建与候选

Debian 新地址 `192.0.2.214`，构建与回执均位于 `/data/repository/user/work/rbittorrent-files-20261101`。分别构建 Debian 原生 API 与 Oracle glibc 2.31/OpenSSL 1.1 sysroot 兼容 API：

- Debian ELF SHA-256 `537e24a5cc15865a1fbdeffbec93cd7a775871c42f54919b286eb536e1236896`，首次 release 构建约 4 分 45 秒。
- Oracle ELF SHA-256 `5beb2eb68f93419e8e4a5c40538a5ea5be7ae7e7060c4e5649203dc5d9a90aef`，兼容构建约 6 分 33 秒，Oracle 本机加载及冻结身份检查通过。
- 原功能验证：Rust 文件交集计算回归通过；由 Rust 实际序列化更新共享 fixture，TypeScript 113 项契约验证通过；Web 331、类型检查/lint/生产构建通过。部署时在 Debian 再次运行 Web 全量检查及生产代理回归 1 项，通过。没有声称本次重跑完整 Rust 测试集。
- 两机原生候选各 71 项隔离检查通过，涵盖身份、认证、限速持久化、重启、SIGINT、统计接口边界。
- 两机独立合成文件任务通过：先由临时服务注册托管任务，再正常停止，构造 9 字节、3/6/0 字节文件的历史完成声明与部分损坏 payload；启动完整重验后 API 返回 a=3、b=1、empty=0 已完成字节。仅临时数据设置历史声明和对应字节计数，未读写正式 checkpoint。

NFS 上复制依赖耗时较长，保留部分副本并移出候选目录；副本曾误入类型扫描，原检查拒绝后移出并重验。旧部署依赖缓存类型检查失败，改为独立本地目录 npm ci；离线缓存缺包、镜像源 TLS 失败，最终通过已有 `192.0.2.211:7893` 代理从 npm 官方源获取锁定包（replace-registry-host=always，仅运行参数），npm ci 期间未改源码锁文件、实际依赖内容或放宽类型检查。生产运行引用独立本地依赖目录 `/home/user/.local/opt/rbittorrent/build044-clean/node_modules`，需与该 Web 一起保留。

合成样本初次直接预放文件被“禁止覆盖未托管 payload”保护拒绝；随后未声明完成片时返回 0，证明磁盘字节不会直接成为完成进度；不一致的临时完成声明也曾使恢复失败。修正合成 fixture 的生命周期与完整历史计数后才通过，原日志全部保留。

## 正式切换与边界

仅更新程序/Web，正常停止、原子替换；程序回滚引用与脱敏证据保留，未备份或覆盖任务、认证或 payload。暂停、来源哈希、完成/验证片、选择片、配置保全；流量计数单调。用户授权的 Oracle 已有密码只在主机内使用，密码/token 不输出。Oracle 验收期间不额外登录轮换其单会话令牌；等待成功终态后才独立登录核验每个文件字段。

Debian 从 API v0.4.0 / Web v0.4.3 更新至二者 v0.4.4，原 API PID 667313 → 3663634。1 个手动暂停 v1、空 pending、配置/进度保留，正常停止约 3.549 秒。原有环境密码仍不可用，用全手动暂停的持久清单证明空恢复计划；不声称正式 startup API 或登录后浏览器验收。独立最终 API/Web 身份、运行 ELF、健康/匿名 401、两轮稳定性检查及 88 个正式 Web 产物逐项 SHA-256 比对通过。旧程序和 Web 位于 `/home/user/.local/opt/rbittorrent/rb-files-044-ta4pip42`。

Oracle 本机候选通过后，由独立后台发布；API v0.4.3 → v0.4.4、PID 1004985 → 1010369。正常停止约 5.516 秒，正式 startup ready 11/11、failed=0，等待恢复约 423.247 秒；11 项清单（9 个 v1、2 个 pending）、暂停/进度/来源/配置全部保留。独立最终登录再次确认 ready 11/11，并读取 153 个文件，全部存在整数 completedBytes 且处于 [0,size]；运行 ELF、健康/匿名 401、两轮 active/Result=success/NRestarts=0 通过。程序回滚引用 `/var/backups/rb-files-044-boqtkttd`。

复用上轮 43,055 条全量 ready-after 原始哈希基线，文件 SHA-256 `8a5507c8bc9a864b7ecc7d3794be9bed3a55ead13abbc193919e6700e2ef8943`；补查新增后发布前 43,063 条，最终重新读取所有原始 raw_info，共 43,065 条 ready，原有每个 ID 的 SHA-256 全部相同，没有用缓存代替最终重算。SSH 间歇性握手前断开及监控连接关闭均未中断后台发布，通过 Debian 已有代理继续，未修改网络规则。

最终 Web 双后台复验通过：两机 API 与 Web 均为 v0.4.4 / 19f310f / dirty=false，健康 200、匿名任务 401、页面与 Web 稳定性通过，两后台均无失败重试。Debian 正式登录及真实浏览器交互仍未验收，不冒充已完成这两项。

回执和一次性执行脚本见 [validation/deployment-0.4.4](validation/deployment-0.4.4/)。这些脚本含固定路径/指纹，仅供本次审计，不能直接作为通用部署入口。原始失败与构建日志保留在 Debian 指定 work 目录。未推送 Git。

## 锁文件标注修正

归档检查发现版本同步时对 version 字符串替换范围过大，将 `@humanwhocodes/retry` 的锁文件版本标注从 0.4.3 误写为 0.4.4；resolved URL 和 integrity 始终指向 0.4.3。已核实正式安装包实际版本为 0.4.3，随后单独修正仓库及正式 Web 的这一条元数据，其他字段逐项相等；不改依赖内容、编译 dist、服务进程或 v0.4.4 标签。此修正单独提交为 `3775fbc`，不追改 19f310f 的历史。`web-artifacts.json` 记录的是切换时与原归档一致的状态；修正后的锁文件摘要见 `lock-metadata.json`，不能据前者声称修正后锁文件仍逐字节等于原标签。Web/API 报告的 19f310f 是编译产物冻结身份，锁文件元数据补丁明确另记。
