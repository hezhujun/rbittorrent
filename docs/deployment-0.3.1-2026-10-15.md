# v0.3.1 Debian / Oracle 部署（2026-10-15）

发布标签 `v0.3.1`，完整提交 `60e6bc7d23109aa5f402b7848416b6f856704aba`，源码归档 SHA-256 `3f87ad5177fe5b560c71b178a69a0410e15cd8f9f72ab48d51b150428c81bcdb`。API 和 Web 在线身份均为 version `0.3.1`、该 commit、`dirty: false`。

本次发布包含 uTP 有界越窗丢弃及 ACK/SACK 恢复、绝对重传期限、会话上传诊断，以及前端未完成进度最高 99.99% 和剩余字节显示。发布提交和标签于 10 月 14 日创建，部署于北京时间 10 月 15 日完成。

按用户要求没有创建旧程序或数据备份。通过正常停机、替换应用及启动完成部署；下载数据、任务状态、认证与采集配置、限速、Tracker 设置和 Web 后台目录均保留。未修改端口、unit 或防火墙，未在 Oracle 运行性能探针。

## 构建与验收

- 提交前完整 Rust 2076 通过 / 10 忽略、uTP 149、严格 Clippy；Web 326、生产回归 1、类型检查、lint 与构建通过。
- Debian 使用固定发布源码独立构建，native offline locked release 4 分 47 秒；再次完成 Web 326、lint、类型检查及生产构建。
- Oracle 在本机复用 glibc 2.31 / OpenSSL 1.1 sysroot 交叉构建，耗时 2 分 46 秒；仅既有 linker 优化设置弃用警告。
- 两台最终候选各通过 65 项隔离检查，包含精确版本、健康、认证、限速持久化、二次启动及 SIGINT 回收。候选实例未使用正式任务或凭据。
- 此次 Linux 构建没有再次执行完整 Rust 协议回归或 Web 生产回归；不将本地测试计作 Linux 重测。

## 实际结果

| 项目 | Debian | Oracle |
| --- | --- | --- |
| 更新内容 | API + Web | API，继续使用 Debian Web |
| API PID | 2121607 | 900849 |
| Web PID | 2121609 | 无独立 Web |
| 正常停机收尾 | 0.722 秒 | 55.258 秒 |
| 任务 | 1 个 v1，手动暂停 | 10 个，切换前 7 v1 + 3 pending |
| 启动恢复 | 空持久恢复计划 | ready，10/10，失败 0 |

Oracle 启动恢复验收等待 278.334 秒。任务身份、已完成/验证分片、选择、累计计数、源文件身份及手动暂停标记通过前后保全门槛。恢复完成不等于所有 torrent 下载完成，也不证明 909a 最后一片已获得或公网吞吐已提高。

Debian 环境密码仍不能完成正式登录，没有重置密码；通过持久任务和完整启动登记日志确认唯一手动暂停任务不需恢复，不声称已登录任务或 startup API 验收。Oracle 正式认证及 startup API 已验证。

最终程序 SHA-256：

- Debian：`800d70d7843ce1715b5e11adca5847dc5b46b33ab2db69487578e8c87136961c`
- Oracle：`4d0f784525e6e9d9bfb71af7bc0e7ccade328cdee140b3233c27003391096201`

实际进程指纹与候选一致；两次间隔十秒检查 active、Result=success、NRestarts=0，指定 panic/fatal/stack overflow/恢复失败日志计数为零。Debian Web 的 `/`、`/discovery`、`/settings` 成功，两个后台经 Web 代理均 health/auth-status/version 200、匿名 torrents 401；API/Web 完整发布身份一致。

## 验收过程与记录

Debian 构建后的证据汇总最初引用了不存在的 `web/build/index.js`；实际产物在 `web/dist`，修正汇总路径并校验 88 个产物后通过，构建和测试未重跑。首次双后台检查在 Oracle 恢复期间发生 10 秒超时，原检查未输出具体上游，因此不据此断定原因；恢复结束后同一检查完整通过，失败摘要保留。

脱敏回执见 [validation/deployment-0.3.1](validation/deployment-0.3.1/)。构建原日志在本机 `/tmp/rb-deploy-031/` 和 Debian `/var/tmp/rb-build-031/`。这些是构建与验收产物，没有备份正式数据或旧程序。Git 未推送；后续部署文档提交不改变已固定 v0.3.1 的运行身份。
