# v0.4.0 Debian 部署（2026-10-30）

Debian API/Web 已部署 `v0.4.0`，完整提交 `97e9525c540418dbf33d4add40487803e3355247`，在线均为 `dirty: false`。本次只更新 Debian；Oracle API 仍为 v0.3.1，Web 双后台的健康、版本查询及匿名任务访问边界均通过。

本版本新增[发现详情 Tracker 做种数](discovery-tracker-stats.md)：只读 HTTP/UDP scrape、最高报告值与来源、查询时间及成功/失败缓存。没有发现数据库迁移。功能提交和发布标签在 10 月 29 日固定，Debian 部署于北京时间 10 月 30 日完成；Git 未推送。

## 产物与目录

- 按用户指定，源码、构建缓存、脚本和测试回执位于 Debian `/data/repository/user/work/rbittorrent-tracker-stats-20261029`。
- 发布源码 SHA-256：`3782f9a4d918a6b4ac50d057f46145e9b149e80eb921d7411a23adf920e8ac98`。
- Debian 程序 SHA-256：`08a009fe7e0914effaa70a02a9af6800962d95b589ffc119492215338cbbc6de`。正式进程 `/proc/667313/exe` 与候选完全一致。
- Web 新构建共 88 个文件，暂存文件逐项 SHA-256 与候选一致；在线 `/version.json` 单独核对通过。
- 正式程序路径继续为 `/home/user/.local/opt/rbittorrent`，数据目录仍为 `/data/repository/user/Videos/_videos/rbittorrent`。端口、systemd unit、Node/nvm、认证、Tracker、采集和限速设置保留。

根分区仅余约 542 MB，因此没有在根分区新增构建缓存；用户指定的 NFS work 目录可用约 3.2 TB。复制已有 native 缓存到本次 work 子目录；依赖锁除根版本号外完全一致，复用既有 node_modules，没有新增依赖。

## 验证与实际效果

- 本地完整 Rust **2087 通过 / 10 忽略**；新增 Rust 11 项，全目标严格 Clippy、改动格式与 diff 检查通过。
- 本地 Web **330 项**、生产代理回归 **1 项**、类型检查、lint、生产构建通过。
- Debian offline locked native release 构建 **4 分 44 秒**；只保留既有 Cargo config 文件名弃用警告。Debian Web 再次完成 **330 项**、类型检查、lint、生产构建。
- Debian 固定候选通过既有 **65 项**隔离检查（版本、认证、限速持久化、二次启动、SIGINT 等）及新增 **42 项**统计检查（0、来源脱敏、缓存、设置变化、私有种子、公开样本等）。本轮没有把本地完整 Rust 回归记作 Linux 完整重测。
- 只读抽取正式目录的 3 条 ready 原始元数据，在独立候选目录用公共 Tracker 查询；没有启动下载任务或修改正式数据库。其中 1 条得到 `seeders=0 / leechers=0`，来源 `http://1337.abcvg.info`；另外 2 条为 unknown。三轮各约 6.004 秒，重复读取均命中缓存。**这证明区分了有效 0 与未知，不表示已找到可连接的做种者。**
- 另用合成元数据和本地测试 Tracker，在 Debian 新编译的生产模式 Web 中完成真实浏览器登录、详情打开和重复查询。页面显示做种 7、下载中 peer 2、来源和查询时间，中文正常，重复查询时间保持。下图是合成数据，不是正式目录的做种数。

![Debian 隔离页面，合成数据](validation/deployment-0.4.0/isolated-browser.png)

## 切换与保全

应用先暂存并校验，再正常停止服务、替换 API 和 Web dist、启动并核对在线身份。停止耗时约 0.165 秒。保留旧 Web dist 于 `web/dist.031-rollback`；已验证留存的 v0.3.1 程序与切换前正式程序指纹一致，脚本包含失败回滚路径。

前后检查结果：

- 唯一持久任务的完整 JSON、空 pending 清单保持一致，没有冒充正式登录后的任务/启动恢复验收。
- 原 **2484 条 ready 元数据逐条原始字节哈希全部保留**，切换后仍为 2484 条。
- 采集开关和选项、Tracker/限速设置、Web 后台目录保持；认证及环境文件 inode、大小、mtime、权限保持。
- 正式 API 健康 200，匿名 torrents 和新统计接口 401；Web 首页、发现、设置 200。
- 间隔 10 秒两次服务 active、Result=success、NRestarts=0；最终 panic/fatal/stack overflow 匹配为 0。

没有备份完整正式数据库、任务或认证文件。隔离样本及合成页面使用独立目录；测试结束后 API、Web、测试 Tracker 和本机 SSH 隧道均已关闭，三个测试端口已确认不再监听。

## 正式登录限制

读取环境密码并登录最初被自动审批拒绝；用户明确授权后，在主机内部使用已有环境密码尝试，返回 **401**。没有显示密码/token，没有重置或修改持久认证。正式登录后的统计页面和 startup API 未验收；隔离候选的真实登录、统计接口、生产模式浏览器及正式程序身份/保全检查已通过。正式站点可用用户当前密码登录后，在“发现 → 详情”查看本功能。

脱敏回执见 [validation/deployment-0.4.0](validation/deployment-0.4.0/)，原生构建原日志和部署脚本保留在指定 work 子目录。
