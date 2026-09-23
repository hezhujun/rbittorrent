# Oracle 后端恢复更新与认证（2026-09-23）

用户授权更新 Oracle VPS 203.0.113.10 后端并设置指定密码。更新源码为 1567e31，不包含本地未提交 Web 修改。原服务二进制 SHA-256 c8bfa35b71acbc241cf9f9c930d8b7053129a09bc72373a40728c5e28879a19b，原认证 disabled、无 auth.json，下载任务清单为空。

沿用 x86_64/glibc 2.31，使用既有 Zig/cargo-zigbuild 与 Oracle OpenSSL 1.1 副本交叉构建，目标 x86_64-unknown-linux-gnu.2.31。构建通过，只有既有 linker deprecated optimization 警告；初次沙箱拒绝 Zig 缓存访问，授权后重跑完成。新二进制 SHA-256 e35cfe4e7a59d1135be847996d1aba1b141ef8c5a2dbf65b6c8b6bdd6e3426c0，上传后远端哈希一致。

Oracle 隔离 smoke 通过：两次启动读取同一持久化认证，正确密码可登录和查询空任务列表，匿名受保护接口 401，正常终止退出码 0。前一 Debian 部署已经对同一 Rust 源码执行 6 项服务进程恢复与 80 项任务管理回归。

密码通过 SSH 标准输入传入，不写入脚本或文档；按现有服务格式生成随机盐及 SHA-256 哈希，写入 0600、rbittorrent 所有的 auth.json，文件同步后原子替换并同步父目录。保留 HTTP loopback 127.0.0.1:3000、DHT UDP 6881、systemd 开机自启和采集启动配置。本次未开放公网 HTTP 端口，远程 Web 如需连接，应使用现有隧道或另行配置受控入口。

正式更新成功：新 PID 678834，旧服务正常停机 0.624 秒。回滚备份位于 `/var/backups/rbittorrent-recovery-auth-mblu8rh8`，包含旧二进制和完整状态目录，目录权限 0700。新版本健康正常；指定密码登录成功、受保护任务列表可读，匿名及错误密码均 401，auth enabled=true。下载任务保持 0；采集 enabled=true，原有 10,439 条 ready raw_info 哈希全部保持，校验结束仍为 10,439 条。采集选项、公共 Tracker 和停止原因配置（存在者）哈希保持。校验采用分页读取完成后计算哈希，避免在长读事务内计算。

密码已持久保存，但本次没有再次重启正式服务；同一格式在隔离实例完成两次启动验证。没有修改公网入口或防火墙，API 仍是 VPS 本机 `127.0.0.1:3000`。

## 外部监听调整

按后续用户请求，systemd 最后加载的 `zz-listen.conf` 覆盖 ExecStart 为 `--listen 0.0.0.0:3000`，保留下载目录、UDP 6881 和采集开关。初次 `40-listen.conf` 被 collector.conf 覆盖；改为最后加载后，发现 CLI 的非 loopback 启动校验只检查启动密码配置，未读取现有 auth.json，因此一度启动失败。补齐 root-only 0600 `/etc/rbittorrent/listen-auth.env`，沿用用户此前指定密码后服务恢复。未将密码写入本文档。监听调整备份 `/var/backups/rbittorrent-listen-ouyxqtgn`。

主机 INPUT 链尚未允许 TCP 3000。自动审批拒绝了向所有公网来源持久化放行 3000 的操作，理由为用户仅授权修改监听，建议仅允许 Debian 来源；该规则未执行。尝试查询 Debian 出口地址失败，没有自行猜测地址或更改防火墙。因此外部 URL 尚不可达，不能把监听成功等同于公网连通。

## 公网端口放行与 Host 兼容

用户随后明确批准公网 TCP 3000，主机 INPUT 增加带 rbittorrent-api 注释的允许规则，保存 `/etc/iptables/rules.v4`，netfilter-persistent 为 enabled；原防火墙备份 `/var/backups/rbittorrent-api-firewall-he1ebmtv`。Debian 首次测试由不可达变为 HTTP 421，证明还存在后端 Host 限制。

修复 app.rs Host guard：未认证服务继续只接受 loopback authority，启用认证时接受合法 HTTP authority；身份认证中间件不变。回归覆盖公网 IPv4、域名与 IPv6 Host 的 health 200、匿名受保护接口 401，以及远程 Host 登录后访问任务成功。36 项 app tests 通过，service bin 严格 Clippy 通过；首次沙箱测试有一项既有 v2 上传准备超时，在允许网络环境重跑全部通过。

Oracle 交叉 release SHA-256 `27d46cff46f2ef870b1157ee49b57309ee5ec5c4d9a915fc0bb7a6207786226c`。隔离实例使用公网 Host header 完成两次启动、密码登录和任务读取验证。无协议/数据库格式修改。

修复已部署 Oracle，回滚备份 `/var/backups/rbittorrent-remote-host-uuqjk_ls`。认证文件保持，原密码登录正常，下载任务保持 0、采集 enabled。Debian 通过 `http://203.0.113.10:3000` 实际访问 health 200、auth/status 200 且 enabled=true、匿名 torrents 401。公网入口已打通；没有改为 HTTPS。
