# Oracle v0.4.5 发布完成

用户授权后已完成 Oracle API 发布。在线 v0.4.5 / ddf4ee6 / dirty=false，正式恢复、数据保全和独立验收全部通过；未发布 Debian API/Web，未推送。

## 固定输入

- 标签 `v0.4.5`，提交 `ddf4ee6f1629fd7ccce899ee454cd312b74f99ab`，归档身份 dirty=false，未推送。
- 源码包 SHA-256：`0ac609006066ea22661ac7cc381de8ab02f9253df141db953fde6e7cc82c9e7a`；构建机收到的包已逐字节核对。
- 修复与完整本地验收见 [停止调查](routed-inbound-stop-2026-11-23.md)：2091 Rust 通过 / 10 忽略、全目标严格 Clippy；全仓格式仅保留原 `discovery/store.rs` 两处差异。
- 版本文件同步仅修改本包及 Web 根版本；未误改 Cargo 锁文件中第三方同号依赖。发布工具 7 项测试通过。
- 构建目录 `/data/repository/user/work/rbittorrent-stop-20261123`；复用既有 Oracle glibc 2.31 / OpenSSL 1.1 sysroot，在 Debian 构建，不在 Oracle 编译。

## 现场与发布边界

- 发布前 Oracle v0.4.4 / `19f310f9743b8bd3e65dae0df96d1851d606f770` / dirty=false，PID 1082430，active/running，NRestarts=0。
- 实际数据目录 `/home/ubuntu/rbittorrent/.rbittorrent`，程序 `/opt/rbittorrent/rbittorrent-service`。既有旧维护脚本的 `/var/lib/rbittorrent` 路径已在本次副本中修正。
- 认证任务预检共 10 项，仅 `45c46812029fc043e269b2f050e5031778d07ed7` 为 stopping；该任务的 user_stopped 意图需要保留。
- 本次只发布 Oracle API，不发布 Debian API/Web，不改认证、配置、端口，不覆盖任务/payload/候选库；保留旧 ELF 回滚引用。密码和 token 仅在 Oracle 本机内存中使用，不输出。
- 已知旧进程可能无法完成优雅关闭。仅此旧 PID、此已诊断任务允许接受 systemd 既有的 90 秒停止超时；必须显式记录，不冒充优雅停止。候选程序和回滚不得使用同一例外；所有原任务的关闭/暂停意图及 checkpoint 必须保全。
- 新程序启动后等待完整恢复 ready、零失败，核对任务 ID、手动暂停、分片/进度、来源哈希、配置及 ready 元数据原始哈希，并独立复核在线冻结身份和运行 ELF。

## 工具与验收

本次独立脚本见 [validation/deployment-0.4.5](validation/deployment-0.4.5/)。停止例外及重试的 7 项 Python 回归通过，覆盖正常停止、仅已知旧任务超时、systemctl 非零退出、拒绝候选/回滚超时及缺失关闭意图。

候选 ELF SHA-256：`2ec7e785fe8fbdb2f73bdf72f4e675605f839135f7fd00df7a622ab5d5eaac61`；gzip SHA-256：`f60abbbbddfc847ee486b8c337e0ab29a61a59ef315cd6dd08b468cc8e543029`。

Debian 兼容加载器候选检查 71/71、Oracle 原生候选检查 71/71 均通过，两端跨文件样本 `a=3,b=1,empty=0` 通过。compat 报告的 candidate_sha256 是加载器包装脚本哈希 `f8271b353cf12e6d2bbe440bae750abd9f4405dcd182b424517f3de71432438c`，native 报告绑定真实 ELF。

## 首轮停止与回滚

首轮发布记录 [attempt1.json](validation/deployment-0.4.5/attempt1.json)：旧 PID 1082430 确实触发 systemd 90 秒超时并被 SIGKILL；没有把它记为优雅退出。程序替换前，验收脚本要求其他 9 个任务已持久化 service_shutdown 而失败，自动恢复旧 ELF/PID 1107549，无任务状态覆盖。

这是工具假设过严：`stop_all_for_service_shutdown` 在 `running_tasks.wait()` 之后才统一写 service_shutdown，已知任务 join 死锁使该阶段永远不到达。磁盘仍只有原任务的 user_stopped。`admit_interrupted_recovery` 对没有 user_stopped 的任务进行冷恢复，因此缺失 service_shutdown 不会使 9 个任务变成手动暂停。旧版 API 恢复后确认原任务 stopped、其余任务进入恢复、无失败。

修正工具：仅已诊断旧 PID 的超时路径允许其他任务 reason 缺失，显式标记需要 crash recovery，并继续保留手动暂停精确核对；正常关闭仍走严格规则。重试时没有 stopping 任务也允许正常停止，超时例外不会扩展到候选或回滚。7 项回归通过。未更改发布源码、标签或产物。

## 正式结果

第二轮正常停止 PID 1107549，用时 4.501 秒，未触发停止超时；启动 v0.4.5 PID 1108489。完整回执见 [deployment.json](validation/deployment-0.4.5/deployment.json) 和 [final.json](validation/deployment-0.4.5/final.json)。

- 在线 version/commit/dirty 与冻结输入一致，安装文件和运行 ELF 的 SHA-256 均匹配候选。
- 认证 startup API：ready，9/9 完成、0 失败；10 项任务 ID 保留，9 项 running，原 PPPD-728-LTX stopped/user_stopped，871/871、leftBytes=0。
- 任务进度、选片、来源哈希、认证和配置核对通过，未覆盖任务状态或 payload。
- 初始 67,152 条 ready 基线全部保留；第二轮切换前 67,157 条原始 raw_info 哈希全部保持，最终审计 67,166 条。完整清单保留于 Oracle 回滚目录的 ready-before.json/ready-after.json。
- 独立正式登录核对 158 个文件 completedBytes 的整数类型和字节边界；匿名任务 API 401、健康 API 通过，间隔 10 秒的两次稳定性检查 active/Result=success/NRestarts=0，PID 未变。
- 程序回滚引用 `/var/backups/rb-files-045-e5_ggtqb`；首轮失败证据 `/var/backups/rb-files-045-7qsof9zy`。只保留旧 ELF 和脱敏核对证据，不覆盖 task/auth/payload 数据。

首轮超时关闭与工具回滚不计为成功发布；上述结果来自第二轮正常切换及独立验收。没有通过重新启动原手动暂停任务来验收线上 Stop；停止回归和真实网络候选检查见修复记录及 native 回执。
