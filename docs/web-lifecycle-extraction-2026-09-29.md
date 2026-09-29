# Web 请求生命周期与 DTO 契约提取

日期：2026-09-29。实施目录为 `/home/user/rbittorrent`，分支为 `codex/extract-transfer-rate`。本项对应架构路线阶段 9；与此前未提交工作共存，没有提交或部署。

## 结果与范围

`web/app/lib/watch-request.ts` 统一 effect 所属请求、计时器和取消：默认立即加载；可指定首次延迟、成功后的固定/动态间隔、失败重试间隔；`null` 表示停止。请求完成后才安排下一轮，不累积重叠请求。cleanup 同步 abort 并清除 timer，响应及错误交付前再次检查取消，即使底层 transport 无视 abort，旧结果也不能覆盖新页面/查询。

迁移的调用方及保留策略：

| 调用方 | 策略 |
|---|---|
| 任务列表 | 立即获取；活跃任务完成请求后 1 秒刷新；添加提交中 250 ms；无活跃任务且无提交时停止；失败保留快照并重试 |
| 任务详情 | 旧 `pollTorrentDetail` 兼容 wrapper 保留首次及后续 1 秒间隔；关闭或离开 live 状态取消；错误保留已有详情 |
| Discovery | 旧 `watchDiscovery` wrapper 保留首次 timer；仅无搜索词的第一页每 5 秒刷新；提交搜索/翻页固定结果；新查询清理旧请求 |
| AuthGate | 立即探测，每 5 秒重试；保持断连时隐藏已挂载子页面，保留表单/详情和 mutation pending 状态 |
| 进程流量 | 立即获取、完成后 1 秒刷新；失败保留旧计数；进程重启零计数直接展示 |
| 后台目录、Collector 选项 | 一次读取，取消与迟到结果使用同一 helper |
| 服务设置检查 | 健康与设置作为一次读取流程，重新检查或卸载清理旧流程；设置保存仍走独立 mutation |

生命周期 helper 只编排读取。停止、重启、添加、删除、设置保存等 mutation 仍等待实际 API 结果；没有把 abort 当成功，也没有引入乐观状态或自动重放 mutation。路由、文案、双语和按后台刷新整页选择方式保持原有设计。

## 契约边界

新增 `web/app/lib/contracts/`，放置 peer、任务概要/详情、Discovery/Collector、服务设置/流量/健康、认证及后台目录的 DTO 与运行时校验。网络请求及业务展示留在原 lib 文件，旧类型和函数导出路径兼容保留，现有 DTO fixture 测试继续通过请求入口覆盖新契约。

请求结果仍先按 `unknown` 校验。网络 DTO 不再由展示/排序模块拥有，任务详情校验直接依赖 peer 契约；后端目录登录复用认证 session 校验，并验证目录列表。设置读取要求非空下载目录，设置更新保留原校验边界。没有服务端 API 或持久化格式变化，也没有声称这些 TypeScript 契约由 Rust DTO 自动生成。

## 401 与后台隔离

迁移检查发现，原 `apiFetch` 的迟到 401 使用响应到达时的后台选择清 token；旧登录/改密响应也可能写入到新的后台。现在每个请求捕获发出时的 backend/token：

- 真实当前会话的 401 仍清除 token 并派发 `rbittorrent:auth-required`。
- 切换后台后，旧后台的 401 只处理旧后台 token，不驱逐当前后台。
- 同一后台已换 token 后，旧 token 的 401 不清除新 token。
- 已取消的读取即使返回 401，也不触发全局认证副作用。
- 登录和改密结果写入发起请求的后台，不向后来选中的后台写入凭据。

没有跨后台共享 Bearer，也没有修改代理白名单、Cookie 隔离或 Host 边界。

## 验证

以下均在本轮实际执行：

- `npm --prefix web test`：26 个文件、168 项通过。新增生命周期回归覆盖慢请求无重叠、完成后间隔、迟到成功/失败、替换 effect 隔离、首次 timer 取消、receive 中取消不复活 timer、断连保留快照/恢复/停止、提交 pending 时空列表继续刷新；认证回归覆盖旧后台、旧 token、abort、真实 401，以及登录/改密迟到结果。
- `npm --prefix web run lint`：通过，无警告。
- `npm --prefix web run typecheck`：通过。
- `npm --prefix web run build`：通过，实际生成 vinext 生产产物。仍有 vinext 自带的页面静态分类提示，不影响构建。
- `npm --prefix web run test:production`：1 项实际生产服务器测试通过；验证编译页面、代理 method/body、401、后台选择和未知后台拒绝、Bearer/Cookie 隔离、目录保存/重启恢复、上传与 4 MiB 限制、后台断连 502。
- `git diff --check -- web`：通过。

生产测试改用临时 loopback 端口与临时后台目录，避免原固定 3000/5188 端口与现有服务冲突；仅结束本测试启动的 child 进程并清理自己的临时目录。

主 agent 随后发现本地 Chrome，并通过隔离临时 profile、CDP 和生产 vinext 补充真实浏览器验收，实际通过：打开任务详情；后台任务读取失败时保留任务快照、详情和输入内容；恢复连接后输入不丢失；Discovery 真实 Enter 和点击 Search 请求；空搜索结果；切换中文；导航 Settings。证据为 `/tmp/rb-architecture-browser.log`、脚本 `/tmp/rb-architecture-browser.mjs` 和截图 `/tmp/rb-architecture-browser.png`。

浏览器使用隔离 mock API，因此该验收证明实际浏览器交互及生产页面行为，不是实际下载或真实 Rust 后台协议实战。切后台、迟到响应和 401 的竞态由单测/生产代理测试覆盖，本次浏览器脚本没有模拟全部认证竞态。没有公网探针和生产部署。

日志位于 `/tmp/rb-web-stage9-{test,lint,typecheck,build,production}.log`。
