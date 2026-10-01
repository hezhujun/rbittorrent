# 框架后续四项优化（2026-10-01）

用户授权完成此前列出的四项改进。开发目录为 `/home/user/rbittorrent`，分支 `codex/extract-transfer-rate`，起点 `b198e4a`，起始工作区干净。沿用子agent实现、主agent验收和分项提交，不推送或部署。

## 固定范围

- [x] 设置更新应用用例：收拢停止、保存、运行状态发布、重启与补偿；明确已受理操作的取消和停机收尾，保留HTTP契约及设置格式。
- [x] 前后端契约自动校验：由真实Rust DTO序列化绑定共享fixture，TypeScript运行时校验读取同一fixture，默认检查不自动更新期望值。
- [x] 跨文件恢复验证：覆盖上传、metadata交接、删除的持久化切点、真实进程中断、冷恢复和幂等重试；区分实际操作中断与重建持久化中间状态，不声称模拟断电。
- [x] v2准备与执行分离：提取纯v2执行模块，保持公开路径、签名、调度/清理顺序及协议行为，保留v1/v2差异。

## 验收边界

每项先定向测试和独立审查，再统一完整Rust/集成回归、严格all-targets Clippy、Web契约/单测/typecheck/build及生产代理验证。不改变磁盘格式、持久化ACK、private隔离或片提交顺序。fmt沿用既有discovery/store.rs两处差异，不夹带无关格式化。本轮结构/可靠性改动不宣称公网或吞吐提升，无需重跑上一轮430次性能矩阵；执行器迁移仍进行本地真实下载验证。

## 实现与边界

### 设置更新应用用例

`AppState::save_settings` 只装配 `UpdateSettings`，`SettingsUpdates` 持有已受理事务。最多16项已受理更新按受理顺序执行；等待容量期间可取消，受理后HTTP断开不再丢失保存/恢复操作。与Stop/Restart/Add/Upload/Remove共用 managed→settings 锁顺序。关闭先封闭准入，再与下载/采集器并行排空；取消一个排空等待者不丢失操作所有权。

临时停止沿用 `ServiceShutdown` 保留自动恢复意图，已手动暂停任务保持 `UserStopped`。停止前持久化失败且仍运行的任务不会被误等或重启；检查点失败后已经停止的当前任务也纳入补偿。部分重启失败逐项尝试并聚合错误，保留最初停止/保存错误。设置文件可能在rename成功、目录sync失败后返回错误：用变更前读取并验证的旧磁盘值补偿，无法确认当前文件时明确报告而不盲目覆盖。后台日志不复制可能含Tracker凭据的设置错误，HTTP错误契约保持。

这不是任意panic、进程硬杀或外部程序同时改写文件的事务保证；补偿自身也可能失败。GET设置的多项读取不宣称原子快照。

### Rust与TypeScript共享响应契约

新增105组真实Rust响应序列化样本，覆盖任务七状态、两个暂停原因、可选字段、peer/Tracker/diagnostic、Discovery、Collector、设置、流量和认证；现有TypeScript校验器读取同一文件并执行109项正反检查。正常Rust/Web测试均验证固定样本，`python3 tools/check-api-contracts.py` 串联双方且默认只读。显式 `--update` 先导出独占候选、通过前端校验，再展示差异并替换，最后重验Rust。前端拒绝时保留原样本。

只新增一个显式忽略的Rust导出工具测试；更新命令已实际运行它。不是生成客户端或完整请求schema，不覆盖Web自有backend目录，不保证任意u64均可被JavaScript安全表示。HTTP/认证/路由仍由既有测试验证。

### 跨文件进程崩溃恢复

新增测试子进程在10个切点发布到达标记，再由父进程SIGKILL并核对signal=9，然后执行真实restore_inventory和再次冷恢复。上传3处、删除4处直接暂停真实应用用例；钩子只存在于Unix测试构建。metadata交接3处用真实store重建同一v1身份的持久化中间态，不冒称中断实际metadata worker。

仅source落盘的上传会被启动清理；已登记source、尚未受理的窗口保留源文件但不虚构任务。检查点已接管时清理同ID残留pending，手动暂停保留。删除在manifest清除前中断允许任务再次出现，重试可继续清理；默认保留payload，其他任务的手动暂停不受影响。验证的是进程崩溃恢复，不是断电持久性、跨文件原子事务或所有v2/异身份交接窗口。

### 纯v2准备与运行分离

`src/torrent_runner/v2_runtime.rs` 承担纯v2运行、peer来源竞争、Tracker轮次及收尾；父模块保留准备、metadata cache、PreparedV2Torrent及共享DHT装配。三个public运行入口、DHT helper及结果类型保持旧模块导出路径，crate共享运行入口也保持。16处日志显式保留旧target。

迁移1512行生产代码；10个函数及一个迁移测试经指定归一化规则核对文本相同，并人工检查控制流、await/参数与清理顺序。哈希不是单独的语义证明，配合63项runner回归和真实loopback下载验收。不统一v1/v2协议循环、不宣称吞吐提升。

## 验收记录

| 检查 | 结果 |
|---|---|
| 完整Rust，32组含集成与文档测试 | 1845 passed / 10 ignored / 0 failed |
| 设置最终定向回归 | 18 passed，其中12项为本轮边界测试 |
| 最终服务全套复验 | 116 passed / 1 ignored |
| runner定向回归 | 63 passed |
| 崩溃恢复组 | 4 passed，含子进程入口及10个SIGKILL切点 |
| 契约只读检查 | Rust 2 passed + Web 109 passed；显式导出另1 passed |
| 契约更新工具控制流程 | Python 4 passed |
| Web全套 | 277 passed；lint、typecheck、build、生产代理1项均通过 |
| 默认/诊断feature+tokio_unstable严格all-targets Clippy | 均通过 |
| 真实blocking诊断回归 | 8 passed |
| fmt | 与旧baseline逐字节一致，仅既有discovery/store.rs两处差异 |
| release三格式真实loopback下载 | 12次，30任务，60MiB；内容/最终checkpoint/会话校验均通过 |

完整Rust首轮通过；严格Clippy随后发现三处测试辅助函数放在测试模块之后，按规则仅移位、函数内容保持，最终服务全套和Clippy再次通过。源文件指纹记录了这一测试组织变化。Apple大debug测试二进制仍显示既有unwind表尺寸链接提示，release和Clippy验收独立执行。

10项ignored中9项是已有真实网关/公网peer/外部WebTorrent依赖测试，另1项为显式契约导出工具，已通过更新命令实际执行。本轮不把这些外部环境测试称为已通过。

先红后绿记录：旧设置实现复现取消中断、原错误被掩盖、绕过任务控制锁三个失败；后续真实checkpoint失败回归17通过/1失败，补偿修复后最终18项全部通过。首次契约更新暴露测试构造了HTTP JSON不可能包含的稀疏数组，修正为JSON往返后109项通过，未放宽生产校验器或黄金样本。首次Clippy错误和编译过程记录一并保留。

本轮不更改协议/磁盘格式/持久化ACK/private隔离，不宣称公网或吞吐收益。已在原开发目录完成四项并分项提交，未推送、未部署。


## 分项提交与证据

- `7642b9c`：设置更新所有权、取消/关闭和失败补偿。
- `e3ec8b9`：真实Rust响应与Web共享契约检查。
- `10a11bc`：上传/交接/删除的进程崩溃恢复验证。
- `4b9c64e`：纯v2执行模块拆分。

[原始验收日志及下载结果归档](validation/architecture-followup-2026-10-01/raw-evidence.tar.gz)、[文件SHA-256清单](validation/architecture-followup-2026-10-01/raw-file-sha256.json)、[独立验收审计](validation/architecture-followup-2026-10-01/evidence-audit.json)一并保存。归档包含初始失败与最终通过日志、两阶段源码指纹、检查命令/退出状态、12次下载的stdout/stderr/资源记录；下载时HEAD仍为起点b198e4a，完整dirty生产diff另存，不能误认是只测试了起点代码。分项提交后20个验收源码文件SHA再次核对全部一致。
