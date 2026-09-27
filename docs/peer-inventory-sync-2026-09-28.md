# Peer 库存同步修复（2026-09-28）

## 问题与范围

Oracle 目标 82d0ca2345a9676c33125ea3e1e995df64c72b8d 已验证 839/839 片，Debian qB 却看到其库存 0%，新 TCP 控制握手也收到 HaveNone。现场证据见 [排查](oracle-upload-inventory-audit-2026-09-27.md)。本次仅修复库存公告，不改变 peer 发现、上传槽、速率限制或用户任务状态。

## 实现

- 普通 TCP 和共享路由（TCP/MSE/uTP）的生产接受循环使用共享库存源，每接受一个连接重新读取 `advertised_pieces`；独立协议测试/调用者仍可传固定切片。
- v1/hybrid WebTorrent 转发不再保存启动时的 Vec，每个新会话使用既有 VerifiedPiecesSource 获取最新库存。纯 v2 的生产连接入口原已逐连接读取库存，保持该行为。
- PeerSession 保存已成功公告的库存，握手完成时按实际初始公告初始化；成功写出 Have 后才更新记录。
- 共享 v1/hybrid/v2 会话订阅已有片完成广播，然后对照当前库存补齐握手交接间隙；普通通知和 Lagged 都触发差异补发。重复通知不会重复 Have，不在中途发送 Bitfield/HaveAll。
- 网络写入发生在共享锁外，超级做种沿用受控分配，不泄露完整库存。所有新增库存均来自已验证共享状态，未校验 block/partial 不会公告。

## 验证

定向 5 项库存测试通过，完整 peer 会话 231 passed / 1 ignored，完整 Rust 回归 1723 passed / 9 ignored；`cargo clippy --offline --all-targets -- -D warnings` 通过。新增回归覆盖同一个监听器先空库存、后完成的新连接；已有连接收到片完成广播、广播积压和启动交接后补发 Have；随后 peer Interested → Unchoke → Request → Piece 实际上传；纯 v2 的外部片完成通知。

首轮会话回归有 7 项测试因新增 Have 而失败：这些测试直接构造会话，省略初始库存握手。已增加明确的 Have 断言，原 Unchoke/PEX/上传/并发断言继续保留，复跑全部通过。

本步已提交并部署两台服务，线上 qB 供数验收见下文。

## 部署（2026-09-28）

用户授权提交、部署。修复提交 `e47efb0`，源码归档 SHA-256 `f10cab8018be9c1a5b927e7ffcdf8fe2f1b8a4828bc051c1936c87b8297f16b5`。

### Debian

- 原生 5 项库存回归通过，release SHA-256 `e1c5714c4d8ed49433907b11a67da84c8043759e21264f5f282ff430420f072e`。
- 备份 `/home/user/.local/opt/rbittorrent/backup-inventory-sync-sd4ryfkb`；正常停止 1.233 秒，新 PID `2143383`。
- 原 1 个任务、进度、手动暂停、认证保留；API/Web active，Web 页面和代理 health 200、匿名任务接口 401。
- Web 代码无变更，后端切换后恢复原 Web unit。

### Oracle

- 兼容 glibc 2.31 构建 SHA-256 `5fd57112704f0fe6a68ca5b85701a6a3cd138a59e4e148d23725c96cfe361ed0`。
- 隔离临时服务启动、旧目录迁移、名称/hash/空/无匹配 API 冒烟通过。
- 上传后 SSH 和公网 API 曾短暂超时，未执行正式切换；连接恢复后确认原版本仍 active，再继续部署。
- 首次尝试在目录审计期间任务清单由 13 变为 12，停止后的清单保护检查拒绝切换，重新启动原二进制；没有恢复已经移除的任务。保留首次备份 `/var/backups/rbittorrent-inventory-sync-3al6nw8j`。随后将部署基线采样移至目录审计之后、实际停机之前，重新执行全部保护检查。
- 最终备份 `/var/backups/rbittorrent-inventory-sync-j5hvcpix`；正常停止 5.732 秒，新 PID `707420`，运行二进制 SHA 与候选一致，NRestarts=0。
- 切换时的 12 个任务、进度、手动暂停及认证保留；原 15,969 条 ready 的身份和 raw_info 哈希全部保留，最终目录 15,976 条。API 健康与匿名接口 401 检查通过。
- 启动后曾有本机健康及认证请求超时，后续健康采样 200 / 0.089 秒；最终校验通过。短暂超时根因未确定，不据此宣称此前 Web 离线问题全部解决。

### 真实互供验收

- Debian 到 Oracle 的新 TCP 握手：Fast 收到 HaveAll（ID 14），普通连接收到 Bitfield（ID 5），均表示完整 839 片。
- 在确认新 PID 707420 与新二进制 SHA 的运行窗口内，Debian qB 5.2.1 对 Oracle peer 的库存显示 100%；2026-09-27 16:44:49 至 16:46:10 UTC，接收累计从 1,059,667 增至 1,162,833 字节，即新增 103,166 字节，证明新版本实际向 Debian qB 供数。
- 累计值包含较早连接历史，不能全归于新版本；qB 整片进度还受其他 peer 影响。速度仍间歇，不能据此承诺吞吐改善。首次原版本重启后出现的 247,368 字节不作为新版本证据。
- Oracle 同时记录另一 qB 5.1.0 peer 的上传，该 peer 不属于 Debian qB，未混入上述验收。
