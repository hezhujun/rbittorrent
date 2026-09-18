# Debian 部署验收（2026-09-19）

- 代码提交：`5d2a1da`，包含 peer 高低优先级持久化完整遍历与 Web 运行期流量统计区。
- Debian 原生 `cargo build --release --locked --offline --bin rbittorrent-service` 成功；本机交叉编译因缺少 Zig 未执行成功。
- 已运行二进制 SHA-256：`3fe402c2643f13fb89404a51e9fbee8979ae11ee6bdcc7568b0eba8dc91940be`；验收 PID 585391。
- API、Web 用户服务均 active，NRestarts=0；API 健康、Web 本机及 LAN HTTP 200，Web 代理健康接口正常。
- Web app 文件与提交源码逐文件哈希一致，依赖锁文件未变；保留原有 nvm 启动方式、端口及认证配置。
- 停止记录与正常停机后的快照完全一致；DEBUG 继续启用。新进程验收时文件描述符 11，无 `Too many open files` 或 panic。
- 流量接口通过 Web 代理对未认证请求返回 401；未取得当前有效登录凭据，因此没有宣称已完成登录后真实流量增长验收。未进行下载速度对照，验收时未观察到新下载候选数据库。

## 切换过程中的问题

首次停止旧 PID 57305 时发现旧服务已发生文件描述符耗尽，systemd 等待 90 秒后 SIGKILL。安装脚本拒绝在非正常停机结果后继续替换，并重启旧程序；强杀前最新未落盘缓存不保证保留，未据此认定根因已修复。

随后正常停机成功，新版健康检查通过，但脚本使用环境中的旧密码登录得到 401，触发程序回滚。修正验收为检查原有认证保护、不修改密码后再次部署成功。最终切换正常完成。

最终正常停机状态、旧二进制及旧 Web app 的恢复快照：`/home/user/.local/opt/rbittorrent/backup-priority-5d2a1da-l65maq_h`。远端构建及验收报告：`/home/user/rbittorrent-build-5d2a1da/deployment.json`。此前文档的“尚未部署”属于实现时状态，以此记录为准。
