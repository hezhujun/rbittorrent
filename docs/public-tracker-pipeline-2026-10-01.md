# 公共 Tracker 候选流式投递

本轮基于 `4a1da19`，在源码目录 `codex/extract-transfer-rate` 实现用户批准的第一步：让已有 v1/hybrid 公共 Tracker 查询在每个响应完成时交付 peer，下载端不用等待整轮查询结束。子 agent 分别实现 TrackerManager 与 lifecycle，主 agent 负责 runner 接线、独立 HTTP/TCP 下载验收及最终提交。

## 范围与行为

```mermaid
flowchart LR
  T[公共 Tracker 并发查询] -->|每次成功响应| F[过滤和整轮去重]
  F -->|每批最多 128 peer| Q[有界候选队列]
  Q --> D[持久候选与重试调度]
  D --> H[并发连接和握手]
  H --> P[片请求、校验和 checkpoint]
```

- 查询仍最多并发 16 个端点、单端点预算 3 秒、整轮 19 秒、整轮最多 4096 个合法去重 peer。第一个 peer 到达后继续查询其他 Tracker。
- 新接口共用原公共轮次实现，同时返回完整汇总、已投递前缀长度和结束原因。保留旧聚合接口的返回形状与策略。
- 队列背压服从轮次截止和 shutdown；截止时保留已收到但未发出的后缀，lifecycle 只补发该后缀，不重复发送已经交付的候选。
- 首次公共发现由 lifecycle 持有，与连接及下载并行。Tracker 全失败时保留原入口的失败/发现来源降级策略，并先通知停止再执行已登记 Tracker 的 Stopped 清理。
- 公共轮次的运行期补充发现也直接投递。候选的持久化、重试租约、握手和片调度继续复用原实现。
- private 不进入此公共路径，Tracker tier/切换隔离保持。magnet-only 元数据后 bootstrap 的旧策略、metadata sweep 和纯 v2 独立入口不属于本轮改造。

## 验收方法

真实入口回归使用本地 HTTP Tracker、TCP seed 和普通公开 `.torrent`。慢 Tracker 的响应由测试门闩阻塞；测试必须在放行前完成握手、首片哈希校验和文件字节核对。旧入口已实际失败：2.08 秒后首片条件超时，之后正常停止。这是行为回归对照，不是吞吐基准或公网测速。

额外回归覆盖后到候选、整轮去重、self 地址过滤、显式源 IP、4096 上限、小批次、满队列的取消/截止、接收端提前关闭、截止后仅补发后缀、初始全部失败、private 隔离及 Stopped 清理。

跨文件复核还修复了接收端关闭错误被重试分支吞掉的问题：非停机时立即返回错误，各生产者失败先通知 shutdown，再完整等待周期 Tracker 清理，避免 `try_join!` 提前丢弃 Stopped 所有者。Stopped 保留原 5 秒 grace；这不是全部存储/任务收尾的总时限，也不保证远端收到公告。并行启动后的已成功公告 Tracker 增量合入 TEX，不清除早期候选、不虚增 TEX 验证计数。

完整测试首轮暴露了新增组合 future 在默认线程栈上的栈溢出；修复仅将公开 wrapper 的内部调用及三个 Tracker worker future 置于 `Box::pin`，未增加 `RUST_MIN_STACK`、未删改对应测试。失败原始日志一并保留。

## 最终验收

| 检查 | 结果 |
| --- | --- |
| 新增回归 | TrackerManager 9 项、lifecycle 9 项、真实 HTTP/TCP runner 1 项，均通过 |
| 完整默认 Rust | 33 组，1864 passed / 0 failed / 10 ignored |
| 栈修复后 lifecycle 定向 | 默认线程栈，9 passed；测试及栈配置未放宽 |
| 严格 Clippy | `--all-targets -- -D warnings` 通过 |
| fmt / diff | fmt 与既有 baseline 逐字节一致，仅原有 `discovery/store.rs` 两处差异；diff check 通过 |
| release 三格式下载 | v1/hybrid/v2 × isolated/shared × 1/4 任务，共 12 次、30 任务、60 MiB 内容与最终 checkpoint 校验通过 |
| 独立代码复核 | Tracker/runner/lifecycle 的取消、背压、private、TEX 及错误收尾无剩余阻断 |

10 项 ignored 沿用原有 9 项外部网络/网关/WebTorrent 边界测试和 1 项显式契约导出工具，本轮未将其计为通过。Web/API 契约及存储格式未改；本轮不运行前端检查，也不把本地数据通路烟雾视为公共发现的性能测量。Apple 大型 debug 测试二进制仍有原有 unwind 表尺寸链接提示。

真实入口旧实现的失败日志、首轮流式入口约 533 ms 的功能验证、后续默认栈失败及修复后的完整结果均保留在[证据目录](validation/public-tracker-pipeline-2026-10-01/summary.json)：44 个原始文件归档附 SHA-256，含最终源码指纹。早期验证说明首片校验与 payload 可见，不证明慢 Tracker 返回前 checkpoint ACK 已完成；最终下载收尾由完整测试与 release 烟雾单独检查。

本次完成 v1/hybrid 公共 Tracker 首次/补充发现的流式投递。metadata sweep 与纯 v2 bootstrap 的进一步并行化留作后续独立步骤。未推送、未部署。
