# Debian / Oracle 架构版本部署（2026-10-05）

本次部署固定源码提交 `4110ba596f801ab0bc627dfc2e807cf03de3b282`，从 `codex/extract-transfer-rate` 的 Git 提交生成完整源码归档，SHA-256 为 `3dc87b6b4318dee4f4a2969187c1b7abcecf9cad17a7b135500b7765529a26c2`。现有未提交恢复诊断改动及其证据未纳入部署，也未覆盖或删除。无推送。

Debian 更新用户 systemd API 与 Web；Oracle 更新系统 systemd API，继续使用 Debian Web 的既有后台目录。端口、下载目录、认证、采集配置及服务 unit 保持。

## 构建与部署前验证

- Debian：本机 x86_64/glibc 2.41、Rust 1.96.0，locked/offline release 构建；原生库测试 1785 passed/4 ignored，服务测试 120 passed/1 ignored，流水线及重启恢复集成 7 passed，共 1912 passed/5 ignored/0 failed。这是本次选择的 Linux 验证范围，不冒充全部 Rust 集成测试。
- Web：既有 nvm Node v26.3.1，lint、typecheck、302 项测试、生产构建及 1 项独立生产模式回归通过。锁文件与旧线上版本相同，复用现有 node_modules。
- Oracle：Rust 1.97.0-nightly、Zig 0.13.0/cargo-zigbuild 0.23.4，以该主机 OpenSSL 1.1 sysroot 构建 x86_64-unknown-linux-gnu.2.31 release。
- 两种最终程序分别在对应 Linux 主机通过 45 项隔离检查，覆盖 health、匿名 401、正确/错误密码、持久化密码、去除密码环境后重启、startup ready 空计划和 SIGINT 正常退出。隔离实例使用随机端口、临时数据与临时凭据。
- Cargo 测试重新生成 Debian 服务程序，最终 SHA 与最初构建不同；已针对最终实际部署 SHA 重跑 45 项隔离检查，保留两次回执。
- 部署脚本 20 项本地测试通过，包含失败回滚和新增恢复门槛。最初旧烟雾测试脚本引用历史 `/tmp` 路径失败；修正测试路径后 5 项通过，保留原失败日志。构建存在 Cargo、Zig、Node 弃用及 vinext 路由分析提示，无编译失败。

## 切换与验收规则

各主机由独立 transient systemd 单元执行切换，正常 SIGINT 停机后备份完整 `.rbittorrent`、外部 v1 sidecar 与引用元数据；原子替换 API，Debian Web 在同一文件系统目录改名切换。失败时恢复旧程序和 Web，保留最新任务状态，不自动以旧快照覆盖新增进度。

新版本在后台恢复时即提供 health 和任务登记日志，因此不能以 HTTP 200 证明恢复结束。认证可用时，必须等待 `/api/v1/startup` 为 ready、completed=total、failed=0、当前任务为空且队列为空，并核对 PID、日志和持久化清单。无可用正式凭据时，只允许从持久化设置和全部任务暂停标记证明空恢复计划；回执明确不声称验证了 startup API。

## 实际结果

| 项目 | Debian | Oracle |
| --- | --- | --- |
| API PID | 1863393 | 828866 |
| Web PID | 1863442 | 使用 Debian Web |
| 正常停机耗时 | 1.605 秒 | 5.442 秒 |
| 原任务清单 | 1 个 v1 | 10 个：6 v1、4 pending |
| 原手动暂停 | 1 个，保留 | 1 个，保留 |
| 恢复验收 | 全部任务为手动暂停，空恢复计划 | startup ready，9/9 完成，0 失败 |
| 自动重启 | 0 | 0 |
| 最终 health / 匿名任务 | 200 / 401 | 200 / 401 |

最终实际程序 SHA-256：

- Debian：`54cfae108dcccd547466f3351aa04e3128e392c867d51be3fed7a2c38e1efdd9`
- Oracle：`d45ef49ff25c706b5520e594e9357af603f581ffda43bdea638eaca1c94448ff`

两台部署均成功，未触发回滚。任务身份、选择状态、完成/验证位、累计计数、手动暂停、源文件及认证/配置通过保全检查。Oracle 原有 15,985 条 ready 元数据原始内容哈希全部保留，后审时共 15,989 条；Debian 本轮未做 ready 全目录哈希审计。两个服务均通过相隔十秒的两次健康及认证边界检查，进程 SHA 匹配，目标启动恢复错误/panic/fatal/stack overflow 日志计数为零。Web 三个页面均 200，既有两个后台代理均通过 health/auth-status/匿名 401。

Debian 切换流程为 01:10:07–01:10:18，Oracle 完整检查、备份、切换、恢复和后审为 01:12:14–01:26:06（Asia/Shanghai）；后者不是 HTTP 停机时长。Oracle 新进程的认证恢复门槛等待 403.471 秒。期间本地进度 SSH 曾关闭/超时；部署由远端 systemd 独立完成，没有重新触发切换。随后取回成功回执并完成最终验收。两次只读命令的自动审批超时后，使用较小的只读命令重试成功；没有未解决的审批阻碍。

## 备份与边界

备份保留于目标主机的 0700 目录，包含任务数据和认证，不上传仓库：

- Debian：`/home/user/.local/opt/rbittorrent/rb-pipeline-4110ba5-3tttejo6`
- Oracle：`/var/backups/rb-pipeline-4110ba5-hp37vaue`

回滚优先正常停止服务、恢复该目录的旧程序（Debian 同时恢复旧 Web）并启动，保留当前任务状态；不自动覆盖为部署前数据。实际 unit、环境文件及端口保持原配置。

Debian 原环境密码无法完成正式登录，本轮没有重置凭据。其正式验收是磁盘任务/暂停标记、完整登记日志、配置保全与匿名认证边界；不声称完成正式已登录任务 API、startup API 或浏览器点击验收。Oracle 正式登录、任务清单和 startup API 验收通过。9/9 表示启动恢复计划完成，4 个 pending 仍可能继续元数据重试；不等于所有下载完成。本次没有公网吞吐对照，健康和恢复检查不证明下载性能提升。

[验证摘要](validation/architecture-deployment-2026-10-05/summary.json)、[脱敏证据](validation/architecture-deployment-2026-10-05/evidence.tar.gz)和[逐文件 SHA](validation/architecture-deployment-2026-10-05/evidence-sha256.json)保存构建/测试日志、候选与正式验收、脚本及独立审查。归档不包含源码包、可执行文件、生产备份、环境文件、密码/token 或正式任务 ID/ready 清单。原部署回执仅以移除任务 ID 清单的版本入库，并保留原回执 SHA 以便关联。
