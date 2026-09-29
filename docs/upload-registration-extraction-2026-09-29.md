# 第四项架构优化：上传登记应用用例

## 分支与范围

Tracker 脱敏提取已提交为 `8698e08`。本步继续在源码目录 `/home/user/rbittorrent` 的 `codex/extract-transfer-rate` 分支实施；旧 `dca0` worktree 已确认干净并通过 `git worktree remove` 删除。构建使用源码目录的 `target`，不再依赖旧 worktree。

本步进入[架构分析](architecture-analysis-2026-09-28.md)迁移阶段 3，只提取上传 torrent 的登记用例，不移动删除、恢复、设置或整个任务控制层。

## 责任与调用路径

`POST /api/v1/torrents/upload` → [HTTP handler](../src/bin/rbittorrent-service/torrents.rs) → [AppState 装配](../src/bin/rbittorrent-service/state.rs) → [UploadTorrent::execute](../src/bin/rbittorrent-service/application/upload.rs)。

HTTP handler 保留 Content-Type 检查与 `201 {id}` 响应；路由的 4 MiB body 限制保持原位置。AppState 仅借出现有 Manager、来源登记表、下载目录和任务锁。用例不依赖 Axum、ApiError、HTTP DTO 或整个 AppState，也不复制共享状态。

用例负责空文件与 metainfo 校验、v1/hybrid/v2 分类、持久身份与显示名提取、上传文件保存、来源登记、Manager 注册及失败补偿。Rust 边界是借用窄依赖的用例对象与显式错误枚举，没有增加 trait 框架或新运行时任务。

```mermaid
flowchart LR
  HTTP[HTTP 头与 body 限制] --> UseCase[UploadTorrent]
  UseCase --> File[保存原始 torrent 字节]
  File --> Source[替换 managed source]
  Source --> Manager[Manager 登记 pending]
  Manager -->|失败| Rollback[条件恢复旧来源]
  Manager -->|成功| Response[返回原 task ID]
```

## 保持的不变量

- 解析发生在获取任务锁之前；从创建上传目录到注册/回滚结束仍持有同一个 `managed_task_lock`，与 Stop/Restart/Remove 共用原锁。未宣称减少锁等待或提高吞吐。
- 上传文件名继续使用原始 body 的 SHA-256，任务 ID 继续来自 metainfo identity，v1/hybrid 使用原路径，纯 v2 保持独立分派。无协议字节、数据格式或路径变化。
- 先保存文件，再登记来源，最后注册 Manager。注册失败时仅回滚本次期望路径；原来有来源则恢复原值，没有则移除新映射。成功或停机中已被 Manager 接受的登记不回滚。
- `UploadTorrentError` 区分 InvalidFile、StartFailed、SourceFailed、RollbackFailed，HTTP 映射维持原有 400/422/500、code 和 message；二次回滚失败仍同时保留启动与回滚原因。
- 原有上传文件写入方式、失败后残留上传文件和启动时孤儿清理策略保持，不引入新的删除或原子写承诺。4 MiB 属于现有 HTTP 路由约束；内部用例当前只有该入口调用。

## 验证设计与结果

迁移前补充四项 HTTP 回归，再用同样的场景验证新实现：非法与超限 body 不写文件；损坏来源登记不创建任务；pending 保存失败恢复旧来源或移除新映射；同一 info、不同 raw metainfo 的并发上传只接受一次，登记表指向成功请求的文件。

- 迁移前 15 项上传/来源存储测试通过；迁移后相同 15 项加 1 项错误映射契约测试，共 16 项通过。
- 两项真实服务进程测试覆盖“已接受 pending 来源在重启清理后仍保留”与“运行意图落盘失败的上传不得在重启后复活”，迁移前后均通过。
- 严格全目标 Clippy、七个修改/新增 Rust 文件的定向格式检查及 `git diff --check` 通过。全库格式检查仍只有原先 `discovery/store.rs` 的两处差异，迁移前后报告完全一致。
- 双重失败验证覆盖 typed error 到原 HTTP 状态/code/完整文案的映射；本步未对回滚时的二次磁盘 I/O 失败增加实际故障注入，不声称完成该故障场景的进程级实测。既有条件回滚测试继续验证不能覆盖更新的来源。

```sh
cargo test --offline --bin rbittorrent-service -- upload_torrent managed_sources::tests
cargo test --offline --test service_restart_recovery_test -- accepted_upload_pending_source_survives_startup_cleanup failed_upload_running_intent_does_not_leave_a_recoverable_task
cargo clippy --offline --all-targets -- -D warnings
```

本步尚未提交或部署。只运行相关定向测试和静态检查；完整 Rust/Web 回归留待分支收尾，未做公网下载或性能基准。
