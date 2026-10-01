# 启动恢复与 HTTP 服务解耦

本轮在原源码目录的 `codex/extract-transfer-rate` 分支实现启动恢复优化，基线为 `649c6bb`。此前服务在启动 HTTP 请求处理之前串行执行任务恢复；Oracle 上约 20 GB 的冷恢复曾使 HTTP 健康检查等待。现在先加载任务清单，再由服务持有的后台任务逐项准备和恢复，HTTP 可在 payload 重验期间响应。

## 运行与取消规则

- 启动仍先完成认证、采集数据库打开、设置、任务元数据清单和孤立上传清理；这些工作也可能耗时。改动不承诺任意环境下的固定启动秒数。
- Manager 一次登记恢复队列，排除明确的 `user_stopped`；保留原任务状态枚举，以独立的 Queued/Preparing 标记保护准备中的记录。恢复默认串行，不增加磁盘并发。
- 服务持有恢复 worker；HTTP 请求断开不会销毁其所有权。Stop 覆盖排队及准备中的任务，持久保存暂停意图；关闭先取消整个队列，再等待真实准备、metadata、下载及检查点工作收尾。SIGINT/SIGTERM 监听在启动 I/O 之前安装。
- 已接受的同任务控制先于新运行态发布。pending ID 变为实际 ID 时也等待原代际的控制完成。晚到的准备结果不得复活用户停止的任务。
- v1/hybrid 和纯 v2 仍完整重验内容。取消在片读取边界检查；已经开始的精确检查点保存完整执行，返回的新快照保留清除的损坏位，避免旧内存快照重新写回这些位。
- 纯 v2 的清单恢复只读 metainfo/resume JSON，验证身份、大小和位图长度，不读 payload、不预约路径、不写状态。清单显示的已保存验证位属于历史声明，运行前仍必须重新验证磁盘内容。
- HTTP/Web seed 的纯网络读取和退避等待可取消，每次片请求有 30 秒预算，公开旧入口同样适用。BEP 17 要求等待至少 30 秒的响应会跳过当前来源，不提前重试；已开始的 payload 写入和 checkpoint ACK 不能因取消而被丢弃。

## API 与 Web

新增受认证保护的 `GET /api/v1/startup`，包含 `phase`（recovering/ready/stopping）、`total`、`completed`、`failed`、`currentTaskId`、`queuedTaskIds`。计数表示恢复计划已处理项，并非下载完成量。pending 任务交给 metadata worker 后仍可继续解析或重试。健康接口仍返回原 `{ "status": "ok" }`。

恢复期间允许读取、认证、Stop/StopAll 和停止采集；添加、重启、删除、修改设置等冲突操作返回 HTTP 409 与 `startup_recovery_in_progress`。详细恢复错误仍由任务原接口表示，启动日志不复制可能含来源凭据的错误内容。

Web 全局共享恢复状态轮询，显示处理进度及失败数，并在任务列表标记准备中/排队中任务，保持列表和详情刷新。恢复状态未知或读取失败时暂停冲突操作；旧后台明确返回 404 时兼容放行，不把恢复状态错误当作服务离线。后台切换仍通过整页刷新隔离请求。

## 验收方法与边界

真实服务进程使用本地种子、一个已验证片和一个缺失片、不会返回响应的 loopback HTTP seed。基线二进制在 5 秒健康检查期限内无法响应；相同用例在新实现中能登录、读取任务、拒绝冲突写入，并取消当前及排队恢复。另一个用例在请求阻塞时发送 SIGTERM，不释放远端响应，验证进程收尾、手动暂停、分片位与累计计数保持。

存储回归通过实际读取损坏片后的受控暂停验证取消；Manager 使用持久化锁控制交错，覆盖请求取消、StopAll、代际隔离、不同 ID 的 pending 交接、意图落盘期间关闭。seed 测试分别覆盖无响应头、部分响应体、超时、长退避，以及写入后等待检查点 ACK 时的取消。

早期测试夹具错误（缺少 announce、Tracker 上限为零、macOS `/var` 与 `/private/var` 路径不一致）与编译错误均保留在原始证据中；它们不作为产品问题的红测试。最终旧版本失败记录为 `process-baseline-confirmed.log`。v2 取消错误类型被转换成 Other 的真实回归失败已修正，保持 Interrupted。

metadata 的 Tracker/DHT 等准备仍按已有轮次预算收尾；文件系统已开始的 I/O 和可靠持久化仍需等待。后续准备阶段若另有错误，内存进度可能暂时保留恢复前快照，但恢复 Stop 不会用该快照改写检查点。不承诺所有取消即时完成、不绕过完整校验，也不声称磁盘扫描或公网下载提速。本轮未部署、未推送。

## 最终验收

- 完整 `cargo test --locked --offline -- --test-threads=1`：34 组、1909 passed / 0 failed / 10 ignored。包含库1691项、service120项、原有服务重启6项与新增启动恢复2项。
- 默认及 `checkpoint-blocking-diagnostics` 两配置严格全目标 Clippy 均通过。
- Web 302项测试、lint、无缓存类型检查、生产构建和真实生产代理回归通过。
- 官方 `tools/check-api-contracts.py --update` 已由Rust实际DTO生成候选、前端113项共享契约测试接受后原子替换，再经Rust只读检查；新增3种startup状态。
- 所有修改文件格式及 `git diff --check` 通过。全库 `cargo fmt --check` 仍只有未修改的 `src/discovery/store.rs` 两处既有差异。
- 273项源码/测试/配置SHA在验收后再次核对一致，测试期间未改动代码。子agent实现及交叉复核，主agent统一验收与提交。

[验证摘要](validation/startup-recovery-2026-10-02/summary.json)、[原始日志与开发失败记录](validation/startup-recovery-2026-10-02/raw-evidence.tar.gz)、[归档文件SHA](validation/startup-recovery-2026-10-02/raw-file-sha256.json)。归档不包含基线二进制、依赖、生产数据或凭据；基线二进制SHA及干净提交绑定保存在baseline.json。
