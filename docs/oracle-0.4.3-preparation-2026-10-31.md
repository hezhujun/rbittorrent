# Oracle v0.4.3 发布准备（2026-10-31，历史快照）

后续连接恢复并已发布成功，最终状态见[发布记录](oracle-deployment-0.4.3-2026-10-31.md)。下文保留当时的阻断与准备事实。

用户要求发布到 Oracle。已完成固定 v0.4.3 候选构建和兼容环境检查，但 Oracle SSH 后续持续在握手前关闭连接；直连、经 Debian 中转、终端模式及有限间隔重试均未恢复。因此没有停止、替换或重启 Oracle 正式程序，没有修改任务、数据、认证、unit 或防火墙。

最初只读预检确认 Oracle 为 x86_64、系统级 `/etc/systemd/system/rbittorrent.service`，API v0.3.1（60e6bc7），PID 900849；可用内存约 239 MiB、无 swap，因此选择 Debian 构建。后续经 Debian 的公开 health 检查曾返回 200，但 version 新连接超时；不能把最初的版本快照声称为最终在线复核。

## 已完成

- 源码标签 v0.4.3，提交 `34d5ee4d2216cd3a9f74e54fb9a802016ed9b5ea`，冻结身份 dirty=false。归档 SHA-256 `4bba20c3d5b54300fe482a1889f4fd90e75ec7f4136a40f04128d1fecd512193`。
- Debian 构建目录 `/data/repository/user/work/rbittorrent-oracle-20261031`。使用 Oracle 标准头文件、glibc 2.31/OpenSSL 1.1 系统库的 sysroot，未在 Oracle 正式机编译。
- 初次因缺少 libmvec/libutil 链接失败；补齐后发现绝对符号链接混入宿主系统库，转为 sysroot 内部相对链接并固定 CRT 搜索路径。成功构建轮次用时 12 分 29 秒。
- 产物 `rbittorrent-service` SHA-256 `8e7f3fb489e2d231eddd601cda42709085cfcc14b81024af4847c5192742172f`。readelf 确认最低 glibc 需求 2.30，动态依赖 OpenSSL 1.1；Oracle 兼容加载器读取冻结身份一致。
- 在 Debian 使用 sysroot 旧加载器运行隔离检查，共 71 项通过：版本、认证、限速持久化、重启、SIGINT，以及新统计接口的匿名 401、非法 ID 400 和未知 ID 404。候选未使用正式任务、密码或公共网络。
- `sysroot-smoke.json` 的 candidate_sha256 是启动器脚本指纹，不是 ELF 指纹；真实 ELF 指纹以 `artifact-summary.json` 为准。这些不是 Oracle 本机运行验收。

回执见 [validation/oracle-0.4.3-preparation](validation/oracle-0.4.3-preparation/)。原始构建日志、源归档、sysroot、旧加载器启动器、候选和发布脚本均保留在上述 Debian work 目录。

## 待完成

恢复可靠的 Oracle SSH 连接后：先执行获授权的已有密码登录预检，再传输候选并在 Oracle 本机运行隔离检查；核对现有程序指纹、任务/暂停、配置和 ready 元数据，正常停机、原子替换、重启；通过正式 startup API、任务保全、运行程序指纹及 Debian Web 双后台验收后才记录发布成功。

用户已明确授权使用 Oracle 进程已有服务密码验收，密码/token 不显示、不修改认证。因连接阻断，正式登录预检未执行成功。准备脚本 `rb-oracle-preflight043.py`、`rb-oracle-deploy043.py` 已保存于 Debian work 目录；发布脚本只保留旧程序回滚引用及脱敏哈希/清单证据，不备份或覆盖正式任务/认证数据。当前脚本尚未在 Oracle 执行，不应绕过它的预检或恢复门槛。

Debian Web 保持已部署的 v0.4.3。本轮未推送 Git。
