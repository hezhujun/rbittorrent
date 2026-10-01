# Checkpoint 优化收尾（2026-10-01）

本轮承接九阶段架构迁移、checkpoint 计时和资源锁优化。用户授权子 agent 实现、主 agent 验收，测试通过后提交，直到已识别优化项全部闭环。开发目录仍为 `/home/user/rbittorrent`，分支 `codex/extract-transfer-rate`，起点 `69ce79b`。下列计划在候选吞吐测量前固定；失败样本和被否决候选同样保留。

## 范围与不变量

1. A：用当次 `symlink_metadata` 的实际 mode 判断是否需要 chmod，跳过已为 owner-only 的重复设置；不跨操作缓存权限，原子临时文件仍无条件 fchmod。
2. B：split checkpoint 直接借用进度字段序列化，减少 bitmap 克隆和中间 JSON Value；输出字节、metadata blob 准备顺序、摘要校验及持久化顺序保持。
3. C：只对 v1/hybrid 实验一次非阻塞 `GATE.try_write()`；成功在完整事务结束前持有原全局独占门，失败走已有资源锁。以 A+B 为独立对照，按预定结果决定保留或撤回。
4. 最终验收：保留版本与历史全局锁 `9e3d4a3` 以相同最新 fixture 做默认构建、关闭细分计时的端到端对照，更新当前状态并提交。

不改变 hash→payload sync→verified→checkpoint 顺序、双状态文件可靠完成才 ACK、resource路径的目录身份逐次检查、exact/Remove 独占协调和取消生命周期。默认不开 blocking diagnostics；不放松 macOS `sync_data`，不增加身份缓存或延迟检查点，不扩大至新下载策略、公网部署或无限期内核研究。

## 预定测量与判据

所有正式组使用 release、默认 feature、INFO、checkpoint timing off、相同 fixture、每次新 payload、完整内容与状态及退出检查；不驱逐 OS cache。每配置 1 对预热 + 4 对正式，正式前后顺序各 2 对。吞吐是独立验证字节/下载阶段时间；整进程 CPU/RSS 包括 seed/setup/校验。分别报告中位吞吐比与配对比中位数，不混同二者，不选择性删慢样本或追测到满意。四对是描述性验收而非统计显著性证明；A+B组合对照不拆分归因于A或B。

- A+B 对 `69ce79b`：v1/hybrid × 1/4任务 × isolated/shared，64 MiB/任务，256 KiB piece，共8配置80次。正确性和可确认的减少权限调用/进度分配为必要条件；若任一配置吞吐中位数下降超过5%，先分析并撤回有问题候选，不能以多任务增益掩盖单任务回退。
- C 对 A+B：同上8配置80次。保留要求：四个单任务配置中至少三个吞吐中位数提高≥2%，且所有单任务及四任务配置的中位数下降均不超过5%；所有并发/取消/权限/恢复测试通过。否则撤回C生产代码，保留实验记录和合法混合scope测量兼容。
- 最终历史全局锁对保留版本：v1/hybrid/v2 × 1/4任务 × isolated/shared × 256/1024 KiB piece，64 MiB/任务，共24配置240次；另做三格式shared单任务256 MiB/任务、256 KiB piece，3配置30次。不得把短样本与长样本合并为一个总体百分比。最终若单任务仍有>5%中位回退，按具体路径复核/撤回，不宣称全部完成。
- 默认全Rust回归、严格all-targets Clippy、Python测量工具全回归，feature诊断的相关测试；fmt仅允许已记录的 `src/discovery/store.rs` 两处历史差异。每步先定向测试，阶段末全量。

## 当前进度

- [x] 同进程系统栈采样和本地 Rust 实现核对。
- [x] A 权限重复调用消除：6项先3红3绿，修改后123项存储回归全通过；独立复核通过。warm双文件保存从6次已有路径chmod降至0，2次atomic temp fchmod保持。
- [x] B 借用进度编码：5项兼容测试旧/新算法均通过，新版128项存储回归通过；独立复核无阻断。保持15字段及manifest key的旧字典顺序，metadata准备仍按原HashMap迭代执行。
- [ ] C 快路径实验及取舍。
- [ ] 固定矩阵性能验收与独立原始数据复核。
- [ ] 全量回归、文档收尾、提交。

## 系统采样边界

对自己的256 MiB v1单任务fixture执行3秒 `sample`，完整内容与退出校验成功。栈中出现 Tokio `File::sync_data` blocking closure→std文件同步→`fcntl`→`__fcntl`。当前安装的 Rust Apple实现中 `fsync` 与 `datasync` 均调用 `fcntl(F_FULLFSYNC)`；这解释同步路径调用种类，不能把采样线程等待计数当作CPU占用、单次syscall耗时或整次墙钟比例，也不能据此宣称历史所有慢样本根因已定位。`fs_usage`要求root，本轮未启用内核跟踪；证据将随验收归档。此次受采样影响的下载速度不进入性能对照。
