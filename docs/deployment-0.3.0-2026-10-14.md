# v0.3.0 Debian / Oracle 部署（2026-10-14）

固定发布标签 `v0.3.0`，提交 `69d46126f3c17eb951397f3a3140c0ab86085760`。发布源码包 SHA-256：`2f79aa673ae7a5c21f5f67a9c26f325874f53f116bccdbc4f3319507ab5883ac`。API/Web 运行身份均须为 version `0.3.0`、该完整 commit、`dirty: false`。

按用户明确要求，本轮不新增旧版本或数据备份。只正常停止、替换应用程序并启动，未复制/覆盖下载状态、认证、数据库或源文件；既有备份未清理。未改端口、防火墙、service unit 或限速值。

## 构建与候选验收

- Debian：从带 `.release.json` 的完整发布归档独立解压，使用既有 Rust 1.96.0 和离线 locked 依赖构建 release，耗时 5 分 03 秒；Web 使用 nvm Node 26.3.1，生产构建和生产服务回归通过。
- Oracle：在本机使用 cargo-zigbuild 0.23.4 / Zig 0.13.0 交叉构建 `x86_64-unknown-linux-gnu.2.31`，OpenSSL 1.1 头文件和库只读取自 Oracle，耗时 6 分 33 秒。未在 1 核 1 GB Oracle 上编译或运行持续性能探针。
- 两种最终 API 程序均在对应主机通过 65 项隔离检查：固定版本、健康、认证边界、密码持久化、限速默认零、设置非零、重启保留及恢复零、SIGINT 正常退出。随机密码、随机端口与临时数据仅用于候选实例，不改变正式配置。
- 源码在提交前已通过完整 Rust 2070 项 / 10 忽略、Web 324 项及严格 Clippy；本次 Linux 构建后运行的是上述隔离验收，不冒充再次执行完整 Linux 协议回归。

## 实际部署

| 项目 | Debian | Oracle |
| --- | --- | --- |
| 更新内容 | API + Web | API，继续使用 Debian Web |
| API PID | 1528749 | 890843 |
| Web PID | 1528751 | 无独立 Web |
| 正常停机 | 1.693 秒 | 54.991 秒 |
| 原任务 | 1 个 v1，手动暂停 | 10 个，6 v1 + 4 pending，无手动暂停 |
| 版本 | 0.3.0 | 0.3.0 |

最终程序 SHA-256：

- Debian：`1ca19fd1e95e9a5ab1ea77cb6978be26190ba394db6fd2e2e95b0aeab4208694`
- Oracle：`20f694422aa1b2a0e7aa56356bc95df03957bcd1843586011545920adbe56423`

Debian API/Web 版本与预期身份完全一致，实际任务页 `/`、`/discovery`、`/settings` 均成功。现有 Local service / Oracle 两个后台保持；从 Web 代理访问两后台均 health 200、auth/status 200、version 200、匿名 torrents 401。两台 API 两次间隔十秒检查均 active、Result=success、NRestarts=0，进程程序 SHA 一致，目标 panic/fatal/stack overflow/恢复失败日志计数为零。

Debian 唯一任务与手动暂停标记保留。现有环境密码无法完成正式登录，未重置用户密码；依持久任务和完整启动登记日志证明空恢复计划，不声称完成正式已登录任务或 startup API 验收。

Oracle 正式认证与 startup API 验收通过：ready，10/10 完成，失败 0，等待 179.25 秒。任务身份、选择、完成/验证位、累计进度、源文件、暂停标记及认证/采集配置均通过保全门槛，限速值保持原值。启动恢复结束不代表所有下载完成；pending 任务仍可继续元数据重试。

## 验收修正与证据

Debian 首轮切换后，脚本将任务页误写成不存在的 `/torrents`，导致最后页面检查 404；API/Web 版本及之前的数据/配置保全门槛已通过，服务保持运行。修正为 `/` 后只读复验通过，未重复部署。第一次两后台代理检查恰逢 Oracle 停机，未通过；Oracle 启动后复验通过。原失败回执保留，不以失败验收宣称部署成功。

脱敏结果见 `validation/deployment-0.3.0/`。构建/部署原日志留在 Debian `/var/tmp/rb-build-030/`、Oracle `/var/tmp/rb-v030-*` 和本机 `/tmp/rb-deploy-030/`。这些是构建与验收记录，不是数据备份。既有 `v0.3.0` 标签保持固定，无 Git 推送。

## 后续旧备份清理（2026-10-14）

部署验收后，用户明确要求删除之前的备份。已清理 Debian 安装目录下 31 个 `backup-*` / `rb-pipeline-*` 旧部署备份，以及 Oracle `/var/backups` 下 13 个 `rbittorrent-*` / `rb-pipeline-*` 备份。对应清理目录的原磁盘占用分别为 6,771,752,960 与 9,598,779,392 字节，共约 15.2 GiB；清理后两处匹配目录均为零。

删除前核对现用路径、symlink 引用及挂载点；未触及当前程序、下载数据或其他应用备份。删除后两台 API 与 Debian Web 的 PID/active 状态保持，health 和 0.3.0 冻结版本检查通过。历史部署文档中上述目录的回滚路径现已失效，不应继续用于恢复。远端清理回执保留在各主机 `/var/tmp/rb-delete-old-backups.jsonl`。
