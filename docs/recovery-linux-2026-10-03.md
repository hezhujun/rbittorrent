# Linux 恢复验证（2026-10-03）

**Debian 性能 48/48 场景通过，864 次基准和 18 次服务启动数据有效；取消覆盖不足，整体验收未通过。Oracle 正式测试按预定顺序未启动。**

本轮只验证已提交的小片读取调度合并：基线 `cef68672a3d167bc7d94bc16c52391bf01981c6b`，候选 `5f12f276e36dda68b6889e531fabe5e4ed88a85a`。生产 Rust、现有部署及 Git 远端均不修改。工具与独立审计单独归档。

## 预定计划与口径

每主机固定 864 次 fixture 恢复：144 次诊断 off/on、48 次缺失文件检查，以及 672 次主对照（96 次预热、576 次正式）。主矩阵覆盖冷/暖、16/256 KiB、v1/hybrid/v2、单/多文件、完整/损坏，每格一对预热、六对平衡 AB/BA。另有 9 场景、各两次真实 service 启动，以及 6 次主动恢复中的 Stop/SIGTERM。资格检查不计入正式样本。

每主机 48 个场景门槛各自判断，不跨主机、缓存或场景合并：16 KiB 要求 elapsed 或 CPU 的配对比中位数至少降低 10%，且两者均不回退超过 5%；256 KiB 两者均不回退超过 5%。固定正式矩阵不重试、删慢尾、放宽门槛或以成功子集宣称通过。六对不估计 p95。Debian 验收后才进入 Oracle 正式测量。

冷缓存仅指测试 payload 的 Linux 客户端页缓存：逐文件 fsync、DONTNEED，并以 mincore 确认观测时所有现存页零驻留。该观测是快照，不能保证随后没有其他活动使页重新驻留。未清除 NFS 服务端、设备或元数据缓存。准备及独立内容校验不计入恢复运行时间；CPU/RSS 是整个恢复子进程的统计。暖缓存是新写入 fixture 后立即恢复，不保证完整驻留。固定计划 SHA-256：`b681ee8d1df92c9a01c32e90066f0d09944dd9f5875b282c6bab8d8a870c15e7`。

## 环境和隔离

Debian 13.5 / x86_64 / glibc 2.41 / Python 3.13.5 / Rust 1.96.0，约 8 GiB 内存。使用原生 release 构建；每切换源码显式清理本包 release 产物并绑定构建前后源码 SHA、命令、日志和二进制 SHA。数据位于 `/data` 的 NFS 挂载（`192.0.2.210:/data`），不使用 tmpfs `/tmp`。

Oracle Ubuntu 20.04.6 / x86_64 / glibc 2.31 / Python 3.8.10，约 952 MiB 内存、无 swap。使用同一 rustc 1.97.0-nightly（d3cd04068）、Zig 0.13.0、cargo-zigbuild 0.23.4 和实际 Oracle OpenSSL 1.1 sysroot 交叉构建两个版本，避免本机编译挤占小内存。运行测试仍必须在 Oracle 执行，构建成功与动态库可加载不能替代实际验收。

真实 service 和取消探针使用独立 user/network namespace，仅 loopback、无外部路由；父进程在 unshare 前记录原 host network namespace FD 的类型和身份；service 探针进一步验证继承 FD 与当前 namespace 不同，取消探针依赖同一固定 unshare 启动及父进程回执，并未自行重复 FD 验证。生产服务持续运行，只读取健康状态码、PID、启动身份、重启数及可执行文件指纹；不访问生产任务元数据或凭据。

## 工具资格问题与修正

- Debian 的 user namespace 无权读取 `/proc/1/ns/net`，最初资格探针在启动 service 前拒绝。改为强制继承父进程打开的 host namespace FD；原错误与预定计划修订保留，样本数/门槛不变。
- 首次 service 资格探针已完成 API 验证并正常退出，但 FD 采样收尾失败；旧日志未记录异常类型，不能追认 ESRCH 为唯一根因。最终采样先停止并 join，再 SIGTERM 和 reap，退出后单独检查 FD 目录不存在；权限错误拒绝。保留旧失败目录、原工具 bundle 和日志，旧目录内绝对路径保持历史值。
- Oracle Python 3.8 不具备较新的 digest/wait-status API：改用流式 SHA 和终态 wait 状态解析，在真实 Python 3.8 执行工具测试。取消探针也采用流式 SHA，避免整文件读入小内存。
- 本机一次测试因沙箱禁止 socket bind 失败，允许网络后通过；交叉构建一次因沙箱禁止既有 Zig cache 访问失败，授权访问后通过。原失败日志保留。

FD 峰值来自每 20 ms 的启动/恢复/HTTP 采样，不包含关闭阶段，也不是连续瞬时峰值。服务恢复 API 校验片数/left，完整 bitmap 由独立磁盘验证核对，不能声称 API 返回逐片 bitmap。SIGTERM/Stop 是协作关闭，不代表断电或 SIGKILL 恢复证明。

生产服务与系统后台负载保持运行；每条测量命令前后保留 CPU、内存、PSI 和 I/O 快照，但未隔离 CPU 或控制全部后台活动。配对轮转可减少顺序偏差，不能证明慢样本的唯一系统根因。这里只评估指定机器、存储和合成 fixture，不外推公网下载吞吐或其他硬件。

各主机内部的基线/候选使用相同工具链；两主机构建工具链不同，不跨主机比较绝对耗时或聚合性能比。

网络隔离限定 BitTorrent 服务进程的外部 peer/Tracker/Web seed 访问；Debian NFS 存储读取可能仍使用挂载所属网络，不能称整个实验零网络 I/O。工具资格修正后的重跑单独记录，不替换固定正式矩阵的失败或慢样本。

## Debian 实测结果

| Matrix | Passed | elapsed median change | CPU median change | RSS median change | Worst elapsed pair |
|---|---:|---:|---:|---:|---|
| primary-warm-16 | 12/12 | -41.411%..-6.109% | -23.704%..-16.235% | +0.000%..+0.000% | v2/single/complete pair 75 +9.199% |
| primary-warm-256 | 12/12 | -4.411%..+3.821% | -0.709%..+3.451% | +0.000%..+0.000% | v1/multi/corrupt pair 15 +44.387% |
| primary-cold-16 | 12/12 | -37.964%..-14.353% | -23.090%..-16.921% | -0.142%..+0.000% | hybrid/single/complete pair 49 +14.555% |
| primary-cold-256 | 12/12 | -6.361%..+3.183% | -0.859%..+0.632% | +0.000%..+0.007% | hybrid/multi/corrupt pair 63 +100.237% |

变化为每场景六对正式样本的候选/基线配对中位变化。16 KiB 暖缓存有场景耗时仅下降 6.109%，但 CPU 下降超过 10%，符合预设的至少一项改善门槛。256 KiB 全部通过两指标最多回退 5% 的保护门槛。最差单对仍有耗时 +100.237%；未删除慢样本，不能称慢尾已消除。

独立解析重新校验 2,592 个 prepare/run/verify 原始阶段、360 份正式冷缓存回执和 18,637 个证据文件哈希。保留的服务/取消 payload 共 939,524,096 字节重新哈希；已在成对独立验证后删除的主矩阵 payload 依赖原始验证和删除回执，不伪称再次哈希。

18 次真实服务启动全部通过：ready 116.825–2134.048 ms；记录 345 次 HTTP 请求，单次最慢 1032.829 ms（包含初始连接、认证、轮询与调度，不是稳态 API SLA）。FD 采样峰值 15–18；54 条采样生命周期事件与 974 条 FD 观测独立核对。

## 取消覆盖未完成

- v1 Stop：在实际读入 632 片、完成验证 631 片时取消，无 checkpoint 写入；原始 checkpoint SHA 保持，独立文件验证通过。HTTP ACK 64.655 ms，观察到终态 85.999 ms。
- v1 SIGTERM：原错误为 `pipeline mode disagrees with piece-size bound`。原始事件实际为 `outcome=cancelled`、`pipeline=0`、`read_mode=serial`、读取/考虑/验证片数均为 0。它在读片前取消，未覆盖所要求的活动中断。不是有效的扫描中取消验收，也不能由此判断生产取消逻辑存在故障。
- hybrid Stop/SIGTERM、v2 Stop/SIGTERM 四项按原失败即停止策略未执行。原固定样本没有补跑、替换或改延迟。

失败样本没有原始 `result.json` 和独立 verify 输出，checkpoint 记录的 after/unchanged 为 null。审计时重新读取的 checkpoint 与原 before SHA 相同、256 MiB payload 哈希符合 fixture；这只是后验观察，不能补造当时缺失回执。`service_shutdown` 在启动前已经写入，其当前存在也不能单独证明关闭时持久化。

根本测试边界是：`startup.phase=recovering` 加固定 50 ms 不能保证已经开始读片。下一步应让取消探针等待可验证的首次读片信号，再按新固定计划覆盖三种格式的 Stop/SIGTERM；先完成 Debian，再执行 Oracle。不能简单放宽为零片也通过，或反复调延迟挑成功样本。

## Oracle 范围

两个版本的 glibc 2.31 交叉构建成功，动态库解析和 Python 3.8 工具兼容性验证已执行；服务二进制 `--help` 返回不支持参数的用法错误，只证明到达参数解析，不作为真实恢复测试。Debian 整体验收未通过，因此 Oracle 冷缓存资格、真实 service 资格及 864 次正式矩阵都未启动。

## 收尾与证据

Debian API PID 4163442、Web unit 主进程 PID 4163536、Oracle API PID 741542 的启动身份、NRestarts=0、可执行文件 SHA 与测量前相同，API health 均为 200。Debian Web 指纹对应 unit 的 bash 主进程，不单凭它断言所有内部 Node 子进程状态。仅检查了生产身份与健康，没有读取生产任务元数据。Debian 测试 bin 目录无存活进程。未推送、未部署。

最终工具测试：本机、Debian Python 3.13.5、Oracle Python 3.8.10 各 116 项通过。归档器在三处各 17 项合成回归通过；外层 namespace wrapper 4 项、独立审计和失败模式的定向检查另行保留。未修改生产 Rust，未重跑完整 Rust/Web 测试；两个版本均完成对应目标的 release fixture/service 构建。

正式实验使用冻结 `tools.tar.gz`；复核发现 `sampler_ended` 记录写盘失败可能在线程内逃逸而未将结果置失败。独立审计强制三事件完整且无线程 traceback，因此正式成功样本仍可核验。收尾仅修正该异常分支、增加两项回归及使用说明，最终 `service.py` SHA `8b29d400a6eaf709b7399475adeb779b99d1ede0c456cd025550547df9e4dce0`。新包 `tools.final.tar.gz` 写入独立 `tools-final/`，没有替换原测量工具；9 文件及仅 3 文件变化均绑定。额外 3 场景/6 次 Debian 1 MiB 服务资格复验及独立审计通过，明确不作为性能或取消复验。

归档器一次 Oracle 合成测试未观察到同长度相邻写入的元数据变化；旧失败保留，测试改为确定的长度变化。归档器的元数据比较不是文件系统快照，同大小/同时间戳并发改写可能漏检，因此只在所有写入者结束、输入冻结后归档，流式 SHA 与重读核对证明实际存入的字节。复核同时补充保留 `fixture/download/.checkpoint-meta/<sha>.json` 内容寻址元数据，验证内容 SHA 与文件名一致，不能将这些检查点块误当 payload 排除。

[固定计划](validation/recovery-linux-2026-10-03/plan.json)、[独立逐项门槛](validation/recovery-linux-2026-10-03/debian-audit.md)、[数值摘要](validation/recovery-linux-2026-10-03/debian-summary.md)、[最终工具资格审计](validation/recovery-linux-2026-10-03/final-tool-qualification-audit.json)。完整 `report.json`、18,637 个输入 SHA 及全部原始数据在 Debian 归档 `host/independent-audit/` 与各 `data/` 目录。

| 归档 | 字节 | 重读验证成员 | SHA-256 |
|---|---:|---:|---|
| [debian-evidence.tar.xz](validation/recovery-linux-2026-10-03/debian-evidence.tar.xz) | 22449592 | 17829 | `00706d351d26ce63192e3bcf70e3a1579e5dfa4220960094be7bf9686f833d26` |
| [oracle-preparation.tar.xz](validation/recovery-linux-2026-10-03/oracle-preparation.tar.xz) | 5644092 | 77 | `ed226c439d8c955482d469e6857bbab89c8cafe186c79a807b24542805e84aa4` |
| [local-supplement.tar.xz](validation/recovery-linux-2026-10-03/local-supplement.tar.xz) | 6570268 | 164 | `9d702a49b00a628f6f1ada4fd06160a6c103d3d226f266f487686f4da228299f` |

每包保留内部清单和旁置 `.integrity.json`，成员原始字节重读校验，本机取回再核对整包 SHA。Debian 包含正式矩阵、资格失败历史、正式服务/取消及独立审计，`final-tools/` 单独保存收尾资格。Oracle 包仅为构建/工具准备，不包含正式性能结果。本机补充包包含构建、工具版本、红绿复现、审查、最终三地测试及资格报告，历史草稿明确与本报告分开。

生成 payload 按各 fixture 的精确清单排除，记录存在性、长度和声明 SHA；压缩包不包含编译二进制及 Oracle ELF 传输包、重复展开源码、Python 缓存或生成的认证文件。二进制仍保留在主机隔离目录，并由构建日志与 SHA 绑定；源码 bundle 保存选定 246/248 个源码文件及原提交相关对象，不是完整仓库或完整 Git 历史。工具、检查点及内容寻址块、原始命令/输出、取消失败和未执行范围均保留。归档不删除远端测试文件。
