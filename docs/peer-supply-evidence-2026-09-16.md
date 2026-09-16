# Peer 握手与供数成功分级

本步对应 cd55061 对照中的第 2 项，不改变新候选优先的调度顺序，也不改变 BT wire 格式。

## 行为

连接/握手成功仍可保存 endpoint、peer ID 与 `last_successful_at`，但不再据此清零候选的失败次数。候选池持有 endpoint 租约的一份 Arc，连接任务和 session 持有另一份；最后一个 session 引用释放后，pool 读取原子结果再决定退避，活动 endpoint 仍不可重复调度。

- 零供数下载会话：退避按连续失败增加至 30/60/120/240/480/600 秒，最多 600 秒，不永久封禁。
- 收到匹配请求且此前缺失的完整 block：会话结束后可清零失败历史，保持普通 30 秒重连。重复、非请求 block、半帧不构成供数；后续整片校验失败也不得获得奖励。
- shutdown、private generation 变化、做种和本地 payload/checkpoint 错误：不以零供数计罚。显式 static peer 继续使用原有快速重试策略。
- v1/hybrid/v2 共用会话结果机制；纯 v2 的立即启动 peer 也保留相同租约语义。

公开 v1/hybrid 下载现有磁盘 peer cache 增加可选 `last_verified_at`。只有整片哈希验证、payload 同步、内存提交及 checkpoint 完成后才写入，每会话最多一次，沿用有界 1 秒缓存写入和原子 merge。缓存 I/O 不持有 torrent shared mutex，失败不关闭供数连接。只完成部分片可改善当次重连，但不能提升磁盘排名。纯 v2 本步只接入会话退避反馈，不新增原先没有的成功 peer 落盘入口。

排序依据为最近 `last_verified_at`，同值保持稳定顺序。旧 JSON 缺少新字段时为 None，不把旧握手记录冒充供数历史；旧字段继续保留，新旧观测各自单调合并。旧版本读取 JSON 会忽略新增字段，但回写可能丢失供数证据，因此回滚后缓存排序退回旧语义。

## Debian DEBUG

已安装持久 user unit drop-in `~/.config/systemd/user/rbittorrent.service.d/20-debug.conf`，加载 owner-only `~/.config/rbittorrent/debug.env`：

```
RUST_LOG=rbittorrent=debug,rbittorrent_service=debug
```

已 daemon-reload、重启 rb、重新启动其依赖 Web。PID 16352 的 journal 实际出现 `DEBUG rbittorrent::peer::candidates`；两服务 active，health=ok，Web HTTP 200，手动停止记录前后均为 `{}`。没有改动认证文件、qB 配置或任务。检查新 PID 的 `/proc/.../environ` 被内核拒绝读取，改由实际 DEBUG 日志与持久配置验收。

`tools/deploy-service.sh` 生成的服务也包含相同 RUST_LOG。既有 Debian 服务本次只调整日志，peer 行为的新代码尚未替换线上二进制。

## 验证

修改前，`handshake_only_sessions_accumulate_backoff` 与 `handshake_timestamps_do_not_promote_download_candidates` 均失败，分别复现固定重试与握手缓存提升问题。

覆盖累计退避与封顶、有效供数重置、租约排他、scope 移除、取消保留历史、显式重连、旧 JSON、证据合并排序、请求匹配/损坏分片、真实 scheduler 的零数据与做种退出、完整片 checkpoint 后更新缓存。

工作区同时存在其他功能修改。验证使用 HEAD `87611f0` 的临时快照叠加本次修改及既有 peer EOF/uTP 诊断补丁，排除正在开发的 payload 删除和全局流量模块；不回滚用户工作区。收尾时逐文件核对，六个相关 Rust 文件在排除这些已知独立改动后与验证快照完全一致。

最终默认与集成回归合计 **1602 passed / 9 ignored**，无未解决失败；严格 `cargo clippy --offline --all-targets -j 2 -- -D warnings` 通过。部署脚本 5 项测试、相关 Rust 格式检查与 `git diff --check` 通过。

第一次完整运行在 `task_manager_tools_test` 因隔离目录缺少 `bittorrent-tracker` Node 依赖而停止，此前 1590 项通过。链接已有本地 `tools/bep03-lab/node_modules` 并补齐现有 torrent fixture 后，仅重跑该项及尚未运行的 `torrent_reading_test`、`tracker_mock_test`、`udp_port_sharing_test`，共 12 项通过；doc tests 为 0。没有通过修改协议代码或跳过失败测试掩盖环境问题。

验证源码与日志目录：`/var/folders/8x/bmmb3pd51zn29g60dpx2p4040000gn/T/rb-peer-supply-validation-_hmrfrtd`，日志为 `full-test.log`、`remaining-test.log`、`doc-test.log`、`clippy.log`。临时克隆的构建目录在验收后清理，原工作区构建缓存不受影响。

这项修改减少零供数 endpoint 的重复优先尝试，不保证 cd55061 的供数端口恢复可达，也不构成公网速度提升的实测证明。
