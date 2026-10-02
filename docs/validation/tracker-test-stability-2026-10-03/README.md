# Tracker 并行测试稳定性证据

对应源码基线 `842e2edc81d8c89d76c530c0273f0524eea5b861`。本轮只修改测试模块及 `cfg(test)` 预算scope；生产规则保持，未部署、未推送。

- `plan.json` 与 `acceptance-supplement.json`：执行前固定的复现与验收范围。
- `validation-summary.json`：原始测试结果摘要。红测log包含子进程失败输出，不将子/父相同失败重复计为两个独立回归。
- `independent-static-audit.*`：旧故障证据和机制审计；其中较大的测试矩阵是最初建议，实际执行范围以上述plan为准。
- `independent-final-review.*`：编译前对精确冻结源码的静态审查，文内动态pending描述的是审查当时状态。
- `independent-validation-audit.*`：最终动态日志、源码/二进制绑定与验收统计的独立复核。
- `green-source-sha256.json`、`green-binary.json`、`production-boundary-review.json`：最终代码指纹、编译产物以及生产边界检查。
- `raw-evidence.tar.xz`：所有原始日志/行时间戳、命令与截止/退出码、基线与红绿源码/patch、构建记录、实际测试清单、环境信息、编排脚本、初始冻结guard失败及全部独立审计。
- `archive-integrity.json`：归档SHA及逐成员SHA；创建后已重新逐成员读取核对。

基线默认并行1704通过/4忽略，未自然复现；两项固定注入红测退出101，修复后同输入通过。最终默认库三轮各1707/4，Tracker过滤1/4线程各319，完整默认Rust1925/10，双配置严格Clippy通过；fmt仅src/discovery/store.rs两处既有差异。故意注入server超时会产生panic文本，应按测试最终结果判断，不应把已预期并观察到的JoinError误计成验收失败。

原始目录 `/tmp/rb-tracker-stability-20261003`。仓库压缩档排除三个大型libtest可执行文件，保留其实际SHA与构建证明；其余依赖源码可由基线提交及锁文件重建。临时路径不是永久可用保证。旧Tracker58确切断言和502来源仍无证据，有限重复通过不等于所有负载永不失败。
