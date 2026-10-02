# Tracker 并行测试稳定性修复（2026-10-03）

在源码目录 `codex/extract-transfer-rate` 完成，由子 agent 分工实现和独立审查，主 agent 统一复现、构建与验收。基线 `842e2edc81d8c89d76c530c0273f0524eea5b861`，未推送、未部署。

本轮修复两处可确定复现的测试缺陷：虚拟时钟 fixture 共用进程配额，以及 Started 首轮失败后不通知等待方。生产 Tracker 的配额、调度、重试、代理策略和 Started/Stopped 语义保持。完整默认并行回归 **1925 passed / 10 ignored**，三轮默认并行库测试每轮 **1707 passed / 4 ignored**，本轮按默认并行模式完成验收。

## 复现和根因边界

旧实验记录中的 Tracker58 失败缺少最终 panic 明细；pending cleanup 测试一直未结束。旧命令总耗时约 2519.42 秒，其中包含编译，不能据此推断某个 future 精确卡住了多久。新基线保持源码不变，默认并行 1704 passed / 4 ignored，约 16.95 秒，**本次没有自然复现旧故障**。

采用两个独立子进程的固定故障输入，先验红再修复：

| 回归 | 固定输入 | 修复前结果 | 修复后要求 |
|---|---|---|---|
| Tracker58 窗口 | 持有真实全局同 hash 的 16 个 permit，再暂停子进程 Tokio 时间并运行原场景 | started=[]、max_active=0、12.004 秒虚拟时间后准入超时，退出 101 | 原 winner58、64候选、最大16并发、结束active=0、虚拟耗时[9,12)秒断言全部通过 |
| pending Started 错误 | 持有真实全局同 hash 的 16 个 permit，服务器期限仍为2秒 | 服务器先失败；3秒准入超时进入WaitingForRetry；Stop/drain完成后通知仍未到达，退出101 | 同样观察服务器错误、重试错误及零HTTP请求；首轮Err送达；Stop/drain后为Stopped |

第一个缺陷源于独立测试 runtime 的虚拟时间与同一进程真实配额生命周期混用。FairBudget 正确限制了并发，但测试错误地假设自己独占16个名额；其他 runtime 持有 permit 时，本 runtime 可以先跳到3秒截止。

第二个缺陷是 fixture 的错误传播：原 Started 请求用 `?` 提前返回，而 oneshot sender 仍保存在可重试 worker factory 的 Arc 中；调用方一直等待成功通知，既不会看到错误，也不会因 sender 释放而结束。原服务器2秒 accept期限还短于3秒准入预算，且其JoinError在等到Started/Stop之后才读取。

这些红测证明了具体测试弱点，不足以追认旧日志中未记录的断言或解释没有绑定到测试的 HTTP 502；不宣称找到历史故障的唯一原因。

## 修复内容

- `src/network_budget.rs` 增加显式、仅 `cfg(test)` 的 Tracker预算scope，复制真实64总量/每hash16与控制16/16配置，继续使用原FairBudget排队与RAII归还。默认构造器、普通未scope测试及生产构建仍走进程级配额。
- `tracker_manager.rs` 的14个虚拟时钟fixture和1个精确16并发fixture显式使用该scope。请求通过await/select/FuturesUnordered直接轮询；scope不会自动继承到spawn，未依赖这种不存在的继承。
- 新scope回归真实占满普通64、同hash16和控制16，检查排队、控制独立、取消及释放后的空状态。既有真实HTTP/UDP与生产全局路由测试保留；没有绕过准入或放宽协议期限。
- `task_manager.rs` 测试helper首轮发送 `Result<(), String>`，成功失败均通知且只发送一次。正常cleanup保留真实全局准入和Started→Stopped两个HTTP请求断言；使用既有source-bound接口显式绑定loopback，避免此fixture依赖机器代理配置，生产代理策略未改。
- recording server现在以整个exchange期限覆盖accept/header/write/Stop gate；目标测试同时观察Started结果与server JoinError，并在断言前尝试停止和排空。正常workflow/server期限20秒、排空8秒、未join server的abort回收1秒。故障回归仍显式使用原2秒输入，绿色结果并非延长故障期限得到。
- 新子进程探针20秒运行期限后显式终止，5秒回收、2秒日志采集；共享缓冲保留超时前输出。根验收另设进程级外部截止并记录即时panic、PID、行接收时间和退出状态。

改动集中于测试模块和条件编译入口。两个主要文件的生产模块前缀SHA与基线一致；网络预算新增选择分支也仅在 `cfg(test)` 下编译。不需要为这次测试修复部署服务。

## 固定验收

| 验证 | 结果 |
|---|---|
| 两项红测 | 均在原故障机制上失败，退出101；没有外部超时，完整保留 |
| 同输入绿色回归、scope限额、正常cleanup | 各1项通过 |
| 原生产全局配额路由 | 2项通过 |
| Tracker过滤测试，线程数1 / 4 | 各319项通过 |
| 完整库测试，默认并行，连续三次独立进程 | 每次1707通过、4忽略 |
| 完整 `cargo test --locked --offline -- --nocapture`，默认并行 | 1925通过、10忽略 |
| 默认和checkpoint-blocking-diagnostics全目标严格Clippy | 均通过 |
| 三个改动Rust文件rustfmt、git diff检查 | 通过 |

全库 `cargo fmt --check` 仍只报告 `src/discovery/store.rs` 既有两处格式差异，未修改。部分大型debug libtest链接报告macOS `__eh_frame`超过compact unwind编码上限的链接器警告；严格Clippy没有Rust warning，保留构建原输出，不把该警告隐藏为检查完全无输出。

基线构建后曾短暂应用测试补丁，冻结脚本的干净工作区检查拒绝，未启动任何基线样本；补丁先保存再恢复。构建完成早于补丁约69秒，冻结二进制的1708项清单不含新增红测，随后才执行上述未改源码基线；这一编排错误亦保留，没有替换失败样本。

计划、原始日志、红绿源码diff、源码/二进制SHA、独立静态及动态审计见 [证据目录](validation/tracker-test-stability-2026-10-03/README.md)。本机8逻辑CPU、默认测试并行变量未设置。有限次数通过不保证所有机器及任意负载永不失败；本轮不提供下载吞吐提升或冷启动性能结论。小片CPU成本和恢复慢尾归因仍是后续独立工作。
