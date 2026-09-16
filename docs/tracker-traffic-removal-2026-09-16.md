# 公共 Tracker 收集、流量显示与可选文件删除

## 行为

Service 每 5 秒从已解析的公开 v1/hybrid/v2 任务收集原始 Tracker URL 和已验证的 TEX Tracker，正常关闭前及删除任务前再保存一次。候选去重后合并到 `.rbittorrent/public-trackers.json`，使用原有 owner-only 原子保存，并同步父目录；与手动设置修改共用 reload 锁。新列表对后续启动/重启任务生效，后台收集不停止正在下载的任务。Web Settings 读取同一列表。

private 和 metadata 尚未解析的任务不会进入收集入口。自动收集只接受常见公共路径（空路径、`/`、`/announce`、`/announce/`、`/announce.php`），拒绝用户名、密码、query、fragment、任意其他路径及显式本机/内网 IP。不能以公开 torrent 为依据将其中的 passkey URL 共享到其他 swarm。自定义路径仍可手工配置；自动收录不代表 Tracker 已在线或必然供数。

任务行直接显示原有 `downloadedBytes` / `uploadedBytes` 累计计数，与详情一致，历史值随 checkpoint 恢复。下载进度仍来自 verified/left。新增 `GET /api/v1/traffic` 返回服务进程期间的 `downloadedBytes` / `uploadedBytes`：有效新 peer block 和成功写出的上传 payload 在收发点记账，HTTP/Web seed 的有效 piece 也记账；不包括协议头、metadata、DHT、Tracker 请求。原子计数不会因查询、删除任务或任务重启清零，服务进程重启才归零，恢复已有 payload 不计为新下载。任务累计下载目前按完整 piece 提交，而运行期间总量按有效 block 接收，未完成/丢弃 piece 会使两种口径不同。

Web 每秒刷新运行期间总量，离线显示最后快照及离线标记，卸载取消请求。Remove 的确认步骤增加默认不勾选的 `Also delete downloaded files`，并可取消确认。勾选发送 `DELETE /api/v1/torrents/{id}?deleteFiles=true`；省略参数继续保留文件。仍须先停止活动任务。

删除只操作 metainfo 声明的非 padding payload 和该 task-id 命名空间中的 partial-piece JSON。按 v1/hybrid 与 v2 各自路径规则解析，持有统一 payload reservation 锁检查其他任务所有权，不持有 torrent shared mutex 执行 I/O。预检所有父目录与 leaf 类型，拒绝目录穿越、父目录 symlink、以目录冒充文件；leaf symlink 仅删除链接本身。只尝试清理空目录，不递归删除任务目录、下载根目录或其他文件。发生 I/O 错误保留任务条目供重试；文件删除本身不是可回滚事务，重试容忍已删除的文件。沿用项目路径预检方式，不承诺抵抗其他本地进程在预检与删除间恶意替换目录。

## 验证

- `cargo fmt --check`、`git diff --check` 通过。
- 当前工作区完整 `cargo test`：1611 passed / 0 failed / 9 ignored；其中 lib 1446 passed、CLI 26 passed、service 81 passed，其余为集成测试。ignored 沿用各用例的外部环境/公网限制。
- `cargo clippy --all-targets -- -D warnings` 通过。
- Web 112 项测试通过，typecheck、lint、生产 build 通过。
- 新增定向覆盖：Tracker 敏感 URL 排除、private 隔离、TEX 收集、去重与重启读取；v1/v2 payload/partial 缓存删除、父目录 symlink 拒绝、leaf symlink 不跟随、共享文件保护、失败保留任务及可重试、活动任务拒绝；DELETE 默认保留与显式删除；运行计数累计与饱和。
- 浏览器只读 fixture 实测任务累计数字、运行总量、默认不勾选删除、勾选后的永久删除提示、取消恢复；未操作真实任务。
- 两次临时目录/随机 loopback 端口的真实 service 启动均验证 `/api/v1/traffic` 初始零值、空任务列表及 SIGTERM 正常退出。此 smoke 未生成非零流量；非零累计由计数器及既有 peer/seed 回归覆盖。
- macOS 测试链接阶段出现已有大型测试二进制的 `__eh_frame section too large` 工具链提示，所有测试与严格 Clippy 均通过。

本次未部署远端，也未提交已有工作区改动。
