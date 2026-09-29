# 恢复与删除应用用例提取

日期：2026-09-29。分支：`codex/extract-transfer-rate`。延续尚未提交的上传用例与 pending peer 控制优化。

## 改动

- `application/restore.rs` 通过明确的 `restore_inventory`、`resume_interrupted`、`cleanup_orphaned_uploads` 阶段封装冷恢复。先 managed source 与 checkpoint，再 pending 去重；`main` 保留清单日志及 collector 启动的中间时点，之后才按设置恢复运行并清理 orphan。
- checkpoint 的重启来源推导整体移动；private 且无 Tracker 时仍不生成公开 magnet。managed source 映射存在但文件丢失时仍跳过，不擅自退回 checkpoint magnet。纯 v2 仍先验证 source identity 与 checkpoint。
- `application/remove.rs` 统一持有 managed task 锁，先尽力保存发现的 Tracker，再执行 Manager 删除，最后清理恢复产物和来源。传入的 harvest future 仅在取得该锁后首次执行，保留原锁顺序。
- Manager NotFound 仍继续清理残留；清理失败后再次 DELETE 可完成残留删除。payload 默认保留，只有 `deleteFiles=true` 请求 Manager 删除。HTTP 状态与 error code 由 adapter 保持原映射。
- AppState 只组装用例依赖；上传实现、原始字节、4 MiB 路由限制及来源补偿不变。

## 验证

新增 4 个行为回归：checkpoint 优先于重复 pending 且禁用 autoResume 时保持 stopped；坏 managed registry 在 pending 恢复前失败；丢失 managed source 不回退为 magnet；Manager 已删除但 source 清理失败后 HTTP 重试完成并最终返回 404。

继续复用恢复纯 v2、损坏 checkpoint、来源身份不匹配、private magnet 来源、删除默认保留/显式删除 payload、运行中拒绝删除与进程重启测试。定向 rustfmt 通过。主 agent 统一验收：`cargo check --offline --all-targets` 零警告通过；service 恢复、删除、DTO、错误映射共 27 项测试通过。最终验收已完成：完整默认 Rust 测试串行运行，共 1781 项通过、0 失败、9 项沿用 ignored；其中 service 98 项全部通过，新增 4 项应用回归及服务进程恢复测试均通过。已核对日志 `/tmp/rbittorrent-architecture-full-test.log`。严格全目标 Clippy 已通过；最终汇总见 [集中执行与验收进度](architecture-optimization-progress-2026-09-29.md)。

建议命令：`cargo test --offline --bin rbittorrent-service -- state::tests remove_torrent torrents::tests error::tests`；`cargo test --offline --test service_restart_recovery_test -- --test-threads=1`。

## 边界

这次是应用一致性顺序的提取，不引入跨文件事务，也没有更改启动失败后回滚或 orphan 删除既有边界。设置重载等后续编排仍保持既有实现。
