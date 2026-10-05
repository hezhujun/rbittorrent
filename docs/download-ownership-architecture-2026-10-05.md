# 下载运行所有权与任务状态优化（2026-10-05）

本轮从 e4056c8 开始，在 codex/extract-transfer-rate 分支完成四项架构改造。验收使用干净 HEAD 加本轮 23 个源码文件构建，排除工作区已有恢复诊断改动；未推送或部署。

## 1. 共享下载运行时

`peer/download_runtime` 持有 v1/v2 的 torrent 共享状态、partial cache、上传槽和观察通知，session 聚焦协议会话。TaskManager、lifecycle、torrent_runner 改用新模块；旧 `peer::session` 类型路径继续重导出兼容。没有引入 runtime 到 session 的反向依赖，也没有扩大公开可变字段。

## 2. 分片完成协调

`PieceCompletion` 借用当前会话的已完成 payload、claims 和计时账本，集中两版的 payload 提交及 checkpoint 等待。每片提交锁、布局失败恢复、重复完成不重复记账、释放 claim、完成通知顺序保留。payload 发布与 checkpoint 成功确认仍是两个阶段；两版各自的 Have、供数确认及取消位置不移动。协调器不持有新任务或后台队列。

## 3. 发现流水线生命周期

`DiscoveryPipeline` 持有 v1 发现转发、WebTorrent、TEX/manual 合流及 v2 WebTorrent 的任务句柄。等待取消后保留未交付的退出结果与任务句柄；按完成顺序回收，按启动顺序保持错误优先级。

新增预算只作用于这些交付任务：全组最多一秒合作退出，再最多一秒取消回收。超时仍可能保留未完成句柄；Drop 仅请求 abort，不承诺已 join。Tracker、DHT 查询、peer cache 和 checkpoint 持久化不纳入这个预算。

准备期旧接口仅返回 receiver，因此继续使用持有子任务的兼容 supervisor，调用者不能直接 join supervisor。单 peer 合流主动检测下游关闭，batch 合流保留等待上游关闭/活动的行为。这一轮没有宣称彻底消除所有脱离调用者的 supervisor。

## 4. 任务状态与操作身份

`TaskExecution` 封装可见阶段、恢复阶段和运行 owner，`TaskOperations` 分别持有 control、source write、stop checkpoint 的身份。状态只经明确入口修改，旧代际检查和操作 channel 身份检查留在原发布点。终态不会提前丢失运行 owner；Failed+Queued、Preparing+Stopping 以及不同操作并行仍合法。用户 Stop 先持久化意图再取消，服务关闭先通知全部任务再等待。

## 验收

最终修正版全套 Rust：2018 通过、10 忽略、0 失败（`cargo test --locked --offline -- --test-threads=1`）。诊断 feature 的 file_manager 测试 162 通过、0 忽略；默认与 `RUSTFLAGS='--cfg tokio_unstable' --features checkpoint-blocking-diagnostics` 两种配置均通过 `cargo clippy --locked --offline --all-targets -- -D warnings`。23 个改动源码文件的 scoped rustfmt 与 diff 检查通过。169 个原公开函数声明文本检查无缺失，不代替完整 semver 验证。

首轮定向 Peer482、TaskManager145、lifecycle56 通过。首轮全套发现测试专用 FileManager 导入警告，已改为 cfg(test)；随后 service_restart_recovery_test 的 disabled_auto_resume 用例因启动端口 AddrInUse 失败。fixture 先探测端口再释放、子进程稍后重绑存在空窗，日志无法确定竞争者；原错误保留，未据此修改生产代码。串行复验通过该重启用例后，工具集成因候选缺少未跟踪的本地 Node 依赖而失败；已链接既有 node_modules 并复制原 BEP15 fixture（未安装依赖），随后重新执行最终串行全套。两次失败日志均保留。

macOS 测试链接出现 __eh_frame 超过16MiB的 unwind 表警告，构建及测试完成；这不是严格 Clippy 的源码警告。机器可读验收摘要和源码 SHA 见 [记录](validation/download-ownership-2026-10-05.json)。

新增 15 项行为测试：共享运行时 2、分片协调 3、流水线 8、任务交错 2。交叉代码审查未发现阻断问题。最终集成状态统一验收；四个中间提交没有各自重复全量测试。

收益是依赖方向、资源归属和状态修改边界更明确；未执行吞吐基准，不宣称下载速度提升。本轮无 Web 代码改动，未重跑 Web 测试。原有恢复性能诊断及历史失败保持原样，不纳入本轮提交。
