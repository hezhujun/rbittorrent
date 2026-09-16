# 未完成 Piece 停机持久化

## 行为

正常停止下载任务或关闭服务时，v1、hybrid 和纯 v2 scheduler 等待所有 peer 会话交回 active/prefetched 下载计划，再逐片保存未完成 piece。已经存在的内存部分缓存也一起保存。在 shutdown 已发出时，交回计划不再被平时的 64 片/按整片容量 32 MiB 缓存上限淘汰；不会为此复制所有在途 piece，写盘时一次处理一片。

缓存位于下载根目录：

```text
.rbittorrent/partial-pieces/<SHA256(task-id)>/<piece-index>.json
```

格式 version 1 保存 piece 索引、精确长度、ExpectedPieceHash，以及完整收到的 block 的 begin、hex 字节和 SHA-256。JSON/hex 便于核对，数据部分占约两倍原始 block 大小。半条 wire Piece 消息仍不保存。

新目录 0700，文件 0600。复用现有同目录唯一临时文件/create_new/flush/sync_data/rename 写入器，再同步缓存目录；拒绝缓存目录或文件符号链接。缓存保存失败会报告错误，并保留任务 Failed 状态，而不是因 shutdown 把错误改成 Stopped。

## 恢复和验证

新会话领取 piece 后，在 shared mutex 之外按需读取缓存，不在启动时把全部缓存加载到内存。输入大小受当前 piece 大小推导的边界限制；验证版本、索引、长度、当前 metainfo 的期望哈希、block 对齐/长度/重复位置和校验和后再修改 assembler。

缓存只是未验证的下载中间状态。它不能把 piece 标为完成，也不直接写入正式文件。补齐后继续现有整片 SHA-1、v2 Merkle/SHA-256 或 hybrid 双校验，再走原有 payload flush/sync_data、verified、checkpoint 路径。

缓存成功领取时被消费，避免以后哈希失败还反复加载同一份坏数据。正在运行时主要仍使用内存部分缓存；正常停机再次写入最新状态。其他尚未领取的磁盘缓存仍保留，不扫描并预加载整份目录。已结束的任务可能留下未领取缓存文件，暂不做后台全目录清理。

## 关闭边界

- 支持正常任务 Stop、SIGINT，以及新增的 SIGTERM 关闭路径。
- 服务等待所有任务终态，不再在 15 秒后丢弃仍在写缓存的任务。外部 systemd/supervisor 的停止超时仍可能强制杀死进程，应给磁盘写入留足时间。
- 不保证 kill -9、进程崩溃或断电前的最新 block；本步不是逐 block 的实时 WAL。
- 保存的是停机时仍保留的缓存和在途计划，不能恢复此前已被常规内存缓存淘汰的数据；同一 piece 的多个计划沿用现有“保留收到字节更多者”策略，不新增跨 peer 组装合并。

## 测试

- 新增 shutdown 缓存目录断言在实现前失败，接入后通过。
- 真实调度器上的 duplex 会话收到一个 16 KiB block 后 Stop，正式 payload 不存在、finished 仍 false；新计划冷恢复后只请求另一个 block。
- 缓存写入/重新创建 store/恢复/补齐/整片验证通过；v2 scheduler 保存/恢复通过，v2 与 hybrid 的错误补齐数据仍被哈希校验拒绝。
- 三个 16 MiB 在途计划超过 32 MiB 常规上限，正常停机均保存并可恢复。
- 校验和损坏、不同任务身份、期望哈希变化、缓存目录/文件 symlink 拒绝，以及文件/目录权限验证。
- 构造写盘路径冲突，服务 shutdown 后任务保持 Failed，不掩盖保存失败。
- 现有服务进程重启集成测试扩展为 SIGTERM 停止第一实例，验证 shutdown stop reason 与重启恢复；其他测试保留 SIGINT 路径。

完整 `cargo test`：1596 passed / 9 ignored，零失败；严格 `cargo clippy --all-targets -- -D warnings`、`cargo fmt --check` 和 `git diff --check` 通过。首次完整回归暴露并发下载测试在 payload 可读后立即断言 verified 的竞态，测试现等待 verified 发布后再断言，重跑全部通过。本功能尚未提交或部署，原有诊断改动保留。
