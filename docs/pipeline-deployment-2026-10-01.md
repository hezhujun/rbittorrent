# Debian / Oracle 流水线版本部署（2026-10-01）

用户授权将当前版本部署至两个既有主机。部署源码固定为 `45c4d855ceed1bed6b76a9108a830b3cc29873fe`，来自原源码目录的 `codex/extract-transfer-rate`，归档时工作区干净。此前优化报告中的“未部署”描述实现验收时的历史状态，当前部署状态以本记录为准；无推送操作。

## 范围与构建

Debian 更新用户 systemd API 与 Web；Oracle 更新系统 systemd API，仍通过 Debian Web 的既有后台目录访问。使用既有端口、下载目录、环境文件、认证和采集设置，不创建容器或额外正式实例。

完整 `git archive HEAD` 包含 tests、benches、examples、共享契约样本和 Web；SHA-256 为 `e78ed7701b242aa23181ebd97d1459c78bfae204fe4509296becf71108516615`。Debian 使用本机 x86_64/glibc 2.41 离线 locked release 构建，Web 使用既有 nvm Node v26.3.1。Oracle 使用 Zig 0.13.0 / cargo-zigbuild 0.23.4，以目标 `x86_64-unknown-linux-gnu.2.31` 及该主机实际 OpenSSL 1.1 头文件/库交叉构建，并在目标主机执行隔离启动验收。首次 Zig 缓存不完整导致构建失败；恢复固定版本工具链后构建成功，失败记录保留。

| 目标 | 部署程序 SHA-256 |
| --- | --- |
| Debian API | `36a39e67259e555a745fbd3916f16595679e684edb02095b18fded0a6213c313` |
| Oracle API | `8916911dd660ef647721a5639992b41aebf72c48663e43b033f108756de88089` |

## 部署前验收

- 已提交源码的完整 Rust 1886 passed / 10 ignored、严格 Clippy 和下载对照详见[优化验收](pipeline-optimization-2026-10-01.md)，本次没有将历史数字作为新跑的 Linux 全量结果。
- Debian 原生 release 库 1674 passed / 4 ignored、服务 116 passed / 1 ignored、真实公共 Tracker 流水线 1 passed。
- 恢复集成测试首轮 5 passed / 1 failed：`sigkill_restart_resumes_unmarked_task_and_preserves_manual_pause` 在五秒精确状态轮询超时。原测试原样单独复测通过，随后完整六项连续三轮通过。首次没有精确调用位置和最后状态，不能断言已经证明是测试抖动；保留失败日志与独立源码分析。没有据此修改生产代码或放宽断言。
- Web lint/typecheck、277 项测试、构建及独立生产模式回归通过。
- 两种最终二进制分别在对应主机通过 39 项隔离检查：随机端口和临时数据、认证/匿名 401、持久化密码、无密码环境重启、SIGINT 正常退出、清理测试子进程。隔离测试没有复用正式认证或任务数据。
- 部署脚本经过独立状态/回滚审查；自动回滚针对二进制和 Web 构建，不将历史状态覆盖当前进度。

## 切换与保全

独立 transient systemd 单元执行，避免 SSH 会话中断终止切换。切换前确认磁盘及运行中旧二进制 SHA，正常 SIGINT 停机后备份完整 `.rbittorrent`、外部 v1 sidecar 与引用元数据，再原子替换二进制；Debian Web 在同一文件系统预置完整目录后改名切换。现有 units、drop-ins、EnvironmentFiles、认证文件、Web 后台目录和采集设置哈希保持。公共 Tracker 允许合法新增，但原集合及其他设置必须保留。

任务清单包括 v1 manifest、pending，以及有源文件支撑的纯 v2 resume，允许同 ID 的 pending→checkpoint 转换。前后比对任务身份、手动暂停、已完成/已验证片、选择状态、累计计数及源文件。Oracle 对升级前每条 ready 原始元数据做 SHA-256 并检查升级后仍存在且内容一致。

| 验收 | Debian | Oracle |
| --- | --- | --- |
| 新 API PID | 4163442 | 741542 |
| Web PID | 4163536 | 使用 Debian Web |
| 任务 | 1 个 v1；原手动暂停保持 | 8 个：5 v1、3 pending |
| 正常停机耗时 | 1.727 秒 | 6.090 秒 |
| ready 元数据 | 本次未做全目录哈希审计 | 15,976 条原记录全部保留，验收时 15,985 条 |
| 正式认证清单 | 不可用，见下方限制 | 登录及 8 个任务清单核对通过 |
| 稳定性 | API/Web active，零自动重启 | API active，零自动重启 |
| 最终 HTTP | health 200、匿名任务 401 | health 200、匿名任务 401 |

两次部署均成功退出，未触发回滚。Debian 切换流程 22:44:38–22:44:48；Oracle 完整预审、备份、启动恢复及后审 22:45:50–22:57:42（Asia/Shanghai），该区间不等于精确 HTTP 停机时长。最终 Web 的 `/`、`/discovery`、`/settings` 均 200，两个后台分别通过 health/auth-status/匿名 401。

备份位置：

- Debian：`/home/user/.local/opt/rbittorrent/rb-pipeline-45c4d85-w63hv9ks`
- Oracle：`/var/backups/rb-pipeline-45c4d85-zf9qfzx7`


## 启动观察与验收边界

Oracle 新进程启动早期，TCP 已绑定但 HTTP 请求超时。源码路径是 `restore_inventory → restart_interrupted → prepare → add_file → revalidate_restored_pieces`，恢复准备结束后才开始 HTTP 服务；旧 `e47efb0` 也有这个顺序。现场十秒进程磁盘读取新增 640,897,024 bytes，并出现多个 `torrent initialized`；这是进程总体读取量，不能全部归因于分片重验或当作下载速度。保留启动探针失败和阶段计数，不能将初次 HTTP 超时记为一次通过。

Debian 旧启动环境中的密码无法用于正式登录，脚本明确记录 `authenticated_inventory_available=false`。其正式恢复验收使用磁盘清单和启动日志，认证文件保持且匿名请求仍被拒绝；不宣称完成 Debian 已登录任务 API 或浏览器点击验收。Oracle 的正式认证结果见上表。隔离候选认证测试与正式凭据验证分别记录。

所有备份保留在目标机的 0700 目录，包含认证和任务数据，不上传至仓库。回滚优先正常停机并恢复旧二进制/旧 Web，保留最新任务数据；只有单独确认需要恢复快照时才考虑完整状态恢复，不自动用部署前状态抹掉新增进度。该相邻版本兼容审查未发现 schema 迁移，但旧程序对新接受的多片 hybrid 有原有解析限制，不宣称任意版本无条件回滚兼容。

最终检查覆盖进程指纹、两次相隔十秒的健康及认证边界、零自动重启、启动恢复清单，以及 Web 三个页面和两个后台代理。未进行这次部署前后的公网吞吐对照，也没有用健康响应替代下载供数证明。

## 可复核证据

[验证摘要](validation/pipeline-deployment-2026-10-01/summary.json)、[证据归档](validation/pipeline-deployment-2026-10-01/evidence.tar.gz)和[逐文件 SHA](validation/pipeline-deployment-2026-10-01/evidence-sha256.json)保存构建/测试日志（含首次失败）、隔离验收、部署结果、状态探针、源码审查及实际部署/验收脚本。已删除正式 torrent ID 清单，只保留数量及原清单哈希；未包含密码、token、环境文件内容、数据库、备份数据、候选二进制、工具链或完整源码包。证据 SHA 用于完整性复核，不代表对实际部署执行自动重演。
