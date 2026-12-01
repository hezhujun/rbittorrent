# Oracle v0.4.6 发布完成

用户授权后已完成 Oracle API 发布。在线 v0.4.6 / a7c5ab5 / dirty=false；重启等待由 5 分 28 秒降为 3 秒。未发布 Debian API/Web，未推送。

## 固定输入

- 标签 `v0.4.6`，提交 `a7c5ab53c09d987bc57b95cd4c3da074adecf8e6`，归档身份 dirty=false，未推送。
- 源码包 SHA-256：`e98271ee6a109e3e5054da0e02a6c9ba3bb1d3be9f05082b0b3da69bdc0cfa13`；构建机解压前逐字节核对一致。
- 变更：发现库旧版本回填改为按 `PRAGMA user_version` 一次性迁移，不再在每次 open 时全表扫描。
- 完整默认回归 1852 通过 / 0 失败 / 4 忽略（macOS 本机，含定向 11 项 `discovery::store`）；`cargo fmt` 仅保留原 `discovery/store.rs` 两处既有差异。**未运行全目标严格 Clippy**，本次发布不以该检查作为已通过声明。
- 构建目录 `/data/repository/user/work/rbittorrent-scan-20261201`；在 Debian 复用既有 Oracle glibc 2.31 / OpenSSL 1.1 sysroot 编译，不在 Oracle 编译。

## 现场与发布边界

- 发布前 Oracle v0.4.5 / `ddf4ee6` / dirty=false，PID 4774，active/running，NRestarts=0，ELF SHA-256 `2ec7e785…`。
- 只发布 Oracle API，不改认证、配置、端口与 unit drop-in，不覆盖任务、payload、候选库与发现数据库。
- 旧 ELF 回滚副本：`/var/backups/rb-scan-046-20261130-165932/rbittorrent-service`。
- 停止为正常优雅路径：`systemctl stop` 用时 5 秒，日志 `download tasks stopped and checkpoints finished`，未触发 90 秒超时。

## 构建与产物

- Debian 构建机 `debian.invalid`（192.0.2.214），rustc 1.96.0，`cargo build --release --locked --offline --target x86_64-unknown-linux-gnu`，用时 6 分 02 秒。
- 候选 ELF SHA-256：`eab8a4d108eb0847faed17e5f6cc704275e678eeb157ab6cc6757010c42c0240`（与安装文件、运行 ELF 一致）。
- 兼容性：最高符号需求 `GLIBC_2.30`，NEEDED 为 `libssl.so.1.1`/`libcrypto.so.1.1` 等，符合 Ubuntu 20.04。

## 问题与测量

发现库已增长到 533,359 行 / 3.9 GiB。旧代码每次 open 都执行 `UPDATE torrents SET version='v1',v1_hash=id WHERE status='ready' AND version='unknown'`；匹配集为 0，但计划器只能走 `work(status)` 前缀索引并逐行回表（行内含最大 4 MiB 的 `raw_info`），因此每次启动都要读约 3.9 GiB。

| 场景 | 修复前 | 修复后 |
| --- | --- | --- |
| 重启到 HTTP 可服务 | 5 分 28 秒（15:51:08→15:56:36 实测） | 3 分 23 秒（首次，仍执行一次性迁移） |
| 再次重启 | 同上 | **3 秒** |

一次性迁移写入 `PRAGMA user_version=1`，线上已核对为 1；之后 open 不再扫描目录表。崩溃恢复语句 `UPDATE … WHERE status='fetching'` 每次仍执行，未改变。

## 正式结果

- 在线 identity `0.4.6` / `a7c5ab53c09d987bc57b95cd4c3da074adecf8e6` / `dirty=false`，匿名任务 API 401，健康 API `{"status":"ok"}`。
- 启动日志 `restored checkpoint tasks restored=12`，12 项任务 ID 全部保留；`user_version=1` 已核对。
- TCP/UDP 6881 监听恢复，进程 active/running，NRestarts=0。
- 未做认证登录后的任务进度逐项复验，不以健康检查代替。

## 遗留

- 发现库 3.9 GiB 仍会随采集增长；未来体积继续上升时，`VACUUM`/保留策略需要独立评估。
- 启动时若发现库被外部连接短暂占用，服务会以 `database is locked` 退出并被 systemd 三次后放弃；本次切换未复现，但该脆性未修复。
