# uTP 迟到 ACK 双机部署（2026-09-22）

用户授权部署至 Debian 和 Oracle VPS 203.0.113.10。功能提交 cfa1631；本地完整回归 1674 passed / 9 ignored，严格 Clippy 通过。

## Debian

在既有部署源码上仅更新 src/utp.rs，原生 uTP 141 passed，release 构建成功。旧进程 41327 正常退出，新 API PID 54589、Web PID 54722。因 Web Requires API，切换后显式恢复 Web。API health ok、Web HTTP 200、受保护 API 匿名 401。

- SHA-256：29e644a1e782aea967f757bc2a81d01eb779198c9e1a5a6bd3caa0ee07460319
- 回滚备份：/home/user/.local/opt/rbittorrent/backup-idle-ack-iefn_6wa
- 五个任务身份完全一致，逐片 verified 位不减少，downloaded 不减少、left 不增加；手动停止与认证哈希不变。
- 文件描述符限制保持 1024/524288，启动后 FD 63。没有通过改限制掩盖故障。

## Oracle

旧 SHA 263e48e6a0a3b27b3f667aa5262de6ade992b9b70d6522c00f271e50e979112d。使用当前 cfa1631 源码、既有 Zig/cargo-zigbuild 与 Oracle OpenSSL 1.1 副本，目标 x86_64-unknown-linux-gnu.2.31。此次一并补齐 Oracle 基线之后的 WebRTC 清理、会话诊断、metadata/Fast/supplier、PEX 与请求窗口修复；保留采集过期清理。

隔离实例验证启动/正常退出及清理 6001 条过期数据，ready 保留，用时 1.26 秒。正式服务正常停机，完整状态目录备份后原子替换。

- SHA-256：c8bfa35b71acbc241cf9f9c930d8b7053129a09bc72373a40728c5e28879a19b
- 新 PID：664006；API health ok。
- 回滚备份：/var/backups/rbittorrent-idle-ack-iohgzj6d
- 恢复下载任务数 0，与切换前一致；7388 条 ready 的 raw_info 哈希全部保持。
- 现有 auth/public-trackers/discovery-options/task-stop-reasons JSON（存在者）哈希不变。
- 采集恢复 enabled=true、active=4、goodNodes=53、dropped=0。

验收状态曾出现 database is locked；全表 ready 校验在读取游标内计算哈希，可能暂时阻塞写事务，但尚不能单凭时间顺序证明来源。随后 17:00:19Z、17:01:19Z 连续成功清理 359/340 条，写入已恢复。worker error 字段只在错误时赋值，成功不会自动清除，因此状态接口仍显示历史错误。后续验收应避免长读事务，使用分页或先取出数据再哈希；该历史错误显示问题仍待单独处理。

## 验证边界

本次完成部署和状态保全验证，未对公网吞吐作胜负结论。需要现场出现 idle STATE ACK disposition 数值日志，才能判断原远端 wrong ACK 是否属于 Behind；未触发不代表公网故障已消失。备份中含运行状态与认证配置，保持私有权限，不作为公开附件。

短观察中 6394… 已收到 TCP 新 block（日志 verified 295/831）；213… 的 uTP session 1 收到 81920 bytes 后于 17:02:05Z 因 peer download stalled 退出，生存 62203ms，并非 wrong ACK。请求停滞仍是剩余问题，不能因部署完成宣称解决。
