# Debian 连接修复部署（2026-09-25）

## 版本与范围

源码提交 `89d7677`，修复说明见 [连接修复记录](connection-repair-2026-09-25.md)。同时包含此前已提交、尚未进入旧后端的纯 v2 上传修复。此次只替换 Rust 服务；保留已上线中英文 Web 文件与服务配置。

部署前 API PID 27594，旧二进制 SHA-256 `9c3a8bac827cf03d11815824aaa78ffb6b057b5dd562488ebaf7d85d3cb4a716`。API/Web active，磁盘空间充足。从 Git 提交导出完整源码，Debian 使用 locked/offline 原生 release 构建成功，耗时 5 分 19 秒。

本地完整测试 1711 passed / 9 ignored，严格 Clippy 通过。Debian 原生 release 库回归 1534 passed / 4 ignored。

## 切换及回滚规则

核对旧二进制指纹后备份旧程序、unit 与停止前 JSON；正常停止 API 后再完整备份 `.rbittorrent`（含检查点、partial 缓存、SQLite 与认证）。原子替换二进制，恢复 API，并显式恢复受 Requires 影响的 Web。核对启动恢复任务 ID、逐片进度、手动暂停及认证指纹，检查实际运行程序 SHA 与匿名接口 401。失败恢复旧二进制；完整停机状态保留作人工状态回滚依据。

FIN 探针仅捕获合法关闭，历史异常根因尚未证实。部署诊断不代表已修复 FIN，也不保证公网 Tracker 或 peer 持续供数。

## 验收结果

- 2026-09-25 北京时间 15:15 切换成功，旧进程正常退出。
- 备份：`/home/user/.local/opt/rbittorrent/backup-connection-8lrlf_co`；`deployment.json` 保存机器可读验收记录，`after-stop` 为完整停止状态。
- 新二进制 SHA-256：`d5609e87d7f56fb503bfa019b4d1dff5f34ade4a5c328483205b3677b2b5e5d9`，已与 `/proc/896714/exe` 核对。
- API PID 896714，Web PID 896806；API health ok，Web 本机及 LAN HTTP 200，匿名流量接口 401。
- 五个任务 ID 完全一致：213bb2…、297731…、6394a8…、cc50d0…、cd55061…。逐片已完成标记、downloaded/left 进度、手动暂停记录和认证文件指纹均通过核对。
- 初始 FD 21，soft limit 1024，未修改资源上限。首轮 575 行启动观察无 panic、restore failed、checkpoint failed；新增 FIN 诊断已有输出。
- 短观察尚未记录文件 block 供数，不据此宣称下载速度改善或 FIN 根因已解决。
