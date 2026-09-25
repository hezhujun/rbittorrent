# Debian FIN 容错部署（2026-09-25）

源码提交 `ccaf390`，实现与验证范围见 [FIN 容错说明](utp-fin-tolerance-2026-09-25.md)。仅替换后端二进制，保留 Web 文件及原配置。

部署前 API PID 896714、Web PID 896806，均 active。旧二进制 SHA-256 `d5609e87d7f56fb503bfa019b4d1dff5f34ade4a5c328483205b3677b2b5e5d9`，已现场核对。使用 Git 提交的完整源码，Debian 原生 locked/offline release 构建及 uTP 定向回归后切换。

本地验证：143 项 uTP、完整 1713 passed / 9 ignored、严格 Clippy 通过。

切换保留旧二进制、unit、停止前 JSON 及正常停止后的完整 `.rbittorrent`。原子替换后核对实际运行二进制、五任务清单、已完成片、累计进度、手动暂停及认证指纹；启动 API 后显式恢复依赖它的 Web。校验失败恢复旧二进制。

2026-09-25 北京时间 16:28 切换成功。Debian release 构建 2 分 58 秒，原生 143 项 uTP 回归通过。

- 备份：`/home/user/.local/opt/rbittorrent/backup-fin-tolerance-tw4_zxzd`，含完整停止状态与 `deployment.json` 验收记录。
- 新二进制 SHA-256：`62f08068b26003710697e3ba2f1cbe1e7f6816ed39a72c13754c05b2607275c9`，已核对实际 `/proc/924209/exe`。
- API PID 924209、Web PID 924283，旧服务正常退出；API health ok，Web 本机/LAN HTTP 200，匿名接口 401。
- 恢复五个任务 ID 与部署前完全一致；已完成片、downloaded/left 进度、手动暂停记录、认证文件指纹核对通过。
- FD 21，soft limit 1024，未修改配置或资源上限。
- 初始 353 行日志无 panic、restore failed、checkpoint failed；未见 FIN 越界错误或 FIN 丢弃，也暂未见新 block 供数，样本不足以验证公网容错效果。

FIN 容错通过本地回归不代表历史异常 FIN 的远端来源已确定，公网有效供数改善需要另行观察。
