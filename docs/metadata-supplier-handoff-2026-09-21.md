# 公开元数据供应者的 Tracker 交接持久化

## 问题与修复

213bb2d74ba2ccd0424eb2a35436a1548c49176a 在前一步修复后取得了 28,815 字节 metadata，但下载候选未保留实际供应者。原路径先保存 metadata，再等待恢复 Tracker 公告，最后才写入供应者缓存；公告失败或任务取消时，下一次重试命中 metadata 缓存，绕过尚未完成的供应者保存。

本步在校验 raw info 身份和 private 标记之后，公开任务先原子保存供应者，再发布 metadata 和 SQLite supplied 状态，最后沿用原有 Tracker 交接。缓存写入失败不发布 metadata。缓存已满 4096 项时预留一个位置，仍保留原上限和已有供应证据；新供应者不设置 last_verified_at，元数据成功不等于文件 payload 供数。

private 任务仍等待当前 Tracker 确认后保存候选。公共回退发现 private metadata 时的隔离路径保持不变。此修改不改变 BEP 消息、请求窗口或 uTP 校验。

## 回归

本地 TCP fixture 模拟真实 metadata 请求与响应，SQLite 保存前一轮 Tracker 来源。两个公开交接回归在修复前均因供应者丢失失败。修复后覆盖公告失败、交接取消、4096 项满缓存、历史 verified 证据保留、private 不提前缓存，以及缓存写入失败不发布 metadata。

定向 `cargo test --locked --lib magnet_bootstrap`：34 passed。完整 `cargo test --locked`：1665 passed / 9 ignored，零失败。`cargo clippy --locked --all-targets -- -D warnings`、本次 Rust 文件 rustfmt 检查及 `git diff --check` 通过。测试构建产生 macOS 链接器既有 unwind table 尺寸警告，未影响测试完成。

## 部署状态

本步尚未部署。Debian 192.0.2.214 的 SSH 连续超时并返回 Host is down，无法核对当前下载状态。前一步已部署版本及其现场数据见 [Fast 提示报告](metadata-fast-hints-2026-09-21.md)。

已有 metadata 的任务不会自动重走修复后的解析路径。恢复连接后，需要在备份和正常停止服务后，将已经独立验证的公开供应者合并进 213bb2… 候选缓存，再恢复原运行任务；保留手动停止记录。只有观察到有效 block 和校验分片增长，才能确认公网下载恢复。

## 2026-09-21 生产部署

23:25（Asia/Shanghai）恢复连接后，在既有生产源码基线上仅覆盖本步两个 Rust 文件。Debian 原生 metadata 定向回归 34 passed，离线 release 构建通过。旧服务 PID 780 正常停止，供应者修复工具重新校验现有 raw info 与先前独立取得的 metadata 一致且为公开任务，合并 203.0.113.38:44037 后缓存为 4 项，未设置 payload verified 证据。

- 新二进制 SHA-256：`abd0f59b805b8cfec0e9f3b28f1f33a1abdc9165df06de8f67284b3bbf753ce4`。
- 备份：`/home/user/.local/opt/rbittorrent/backup-handoff-tgr4k7bi`，含旧程序和停机前后状态。
- API PID 17830，Web PID 17868；health 正常、Web HTTP 200、受保护接口匿名访问 401。
- 五个恢复 ID 一致，持久化分片/下载量未回退，认证摘要及 user_stopped 记录一致。
- 启动后 213bb2… 为 0/1430，6394… 为 272/831。task-stop-reasons 只有原 user_stopped 任务，没有 service_shutdown 标记；本次正常停机也未产生新标记，说明切换前这些任务并未运行。旧 checkpoint 的 Downloading 状态不是当前活跃证据，不据此自动启动。

部署和供应者缓存修复已完成。由于当前没有可用 API 登录凭据，已请用户在 Web 启动目标任务；实际供数及分片增长尚待验收。上文 Debian 不可达属于部署前状态。

## 用户启动后的公网验证

用户从 Web 启动后，23:27–23:29 的 213bb2… session 0 确实由补回的 203.0.113.38:44037 TCP 供应数据。85,094 毫秒内 accepted_bytes=1,392,640、committed_bytes=0，piece 1288 长 4 MiB；最后一个 block 后约 0.4 秒触发 `peer download stalled; freeing connection slot`。这证明候选交接修复恢复了供数，但不能宣称整片下载已恢复。需继续检查持续供数时的单请求年龄与请求窗口，不能简单取消超时边界。

约 32 秒后 session 1 重连并重新选择 piece 1288，但约 0.6 秒因 `PEX contact must not be added and dropped in the same message` 退出，未取得新数据。尚未取得该 PEX 的原始联系人内容，不能认定是远端畸形消息或本地兼容性问题，也未验证本次重连实际缺失块请求范围。两个后续问题独立于供应者缓存修复。观察结束 API/Web 均 active。

## 持续供数停滞与 PEX 下钻

### 请求窗口与超时相互作用

`PeerSession::download_stalled_at` 有三个条件：未 choke 且有在途请求、60 秒没有有效新 block；未 choke 且任意已发 Request 年龄达到 60 秒（其他 block 进展不刷新）；未完成下载连续 180 秒无有效 block。任一满足就退出，做种不适用。

窗口初始 16，每个有效 block 增加 1，最多 128 且受远端 reqq 限制，没有按速度限制排队时间。session 0 连续收到 85 个 16 KiB block（begin 0 至 1,376,256）。最后一次供数为 15:29:16.900370Z，断开为 15:29:17.307083Z，间隔 0.407 秒，因此前述无进展条件不成立。按窗口算法，第 35 个 block 返回后会发送第 85 号（从零计）请求；对应 block 34 接收于 15:28:17.148039Z，距退出 60.159 秒。代码与时间线高度吻合：约 16 KiB/s 的持续供数，被不断增长的排队窗口推入单请求超时。该请求实际发送时间未单独记录，60.159 秒属于基于发送算法和 block 日志的重建。

session 2 从 begin=1,392,640 继续收到 81 个 block，末尾 begin=2,703,360，证明没有重下已接受的前缀。后续现场 checkpoint 达到 1/1430、downloaded=4,194,304，首次整片校验成功。

处理方向：保留单请求超时与真实无进展边界，按供数速率/响应时间控制目标在途数量，防止慢速连接被主动排入超过期限的工作量。不能简单让任意新 block 刷新所有请求时钟，否则真正丢失的块可无限挂起；也不宜全局固定小窗口伤害高速连接。本步仅定位，尚未修改调度。

### PEX 独立 wire 复核

对同一已知公开 hash 和供应者，用独立 Python TCP 客户端协商 ut_pex，逐帧读取并独立解析 compact 地址，3 次各最多 20 秒。不请求 payload、不改生产状态。第三次抓到 IPv4 added=2、dropped=2，两集合交集=1；IPv6 均为零。前两次只见无冲突 dropped，说明问题不是每次出现。

[BEP 11](https://www.bittorrent.org/beps/bep_0011.html) 明确禁止同一联系人在同一消息同时 added/dropped，允许对严重违规断开。独立解析复现证实远端确实发送了冲突联系人，而非仅凭 rb 错误推断。现有 rb 直接将该 PEX 错误传播为整个会话失败，放大为 payload 断流。后续可对这一个已识别错误丢弃整条 PEX、记录有界诊断并限制重复违规次数，保持发送端严格性及长度/数量/private 等边界；不将不可信联系人加入候选，也不宽泛吞掉所有协议错误。本步未实现此策略。
