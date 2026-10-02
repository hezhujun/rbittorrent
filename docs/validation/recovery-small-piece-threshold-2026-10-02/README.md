# 小片恢复阈值实验原始证据

候选已按预定规则拒绝，生产保持 `0790e0743a4e6ad8104a966461e449f251dcc9fe`。本目录不能作为候选性能确认或生产提速证明。

- `plan.json`：测量前冻结的选择、确认与停止规则；首档失败即拒绝。
- `selection.json`：主 agent 计算的全部30场景结果，阈值为空。
- `independent-audit.md/json`：独立重建全部324运行/972阶段、5508证据SHA、AB/BA顺序及120正式配对，全部慢尾保留。
- `tool-validation-plan.json`、`tool-validation-audit.md/json`：拒绝候选后的6次原策略工具验收；10个checkpoint与1.5GiB payload重新SHA验证。
- `final-tool-code-review.md`：最终5个工具文件的独立静态审查。
- `production-restored.json`：只撤回本轮3个Rust文件的记录，生产及harness diff为空。
- `calibration-binding.json`、`final-tool-binding.json`：候选构建/二进制与最终工具指纹。
- `raw-evidence.tar.xz`：全部运行原始输出、资源数据、checkpoint和metadata、验证输出、保留/移除清单、构建/测试/格式检查日志、候选150源码快照、最终工具源码、编排/审计脚本与初始工具导入失败记录。
- `archive-integrity.json`：压缩文件SHA和逐成员SHA；生成后已重新解压读取并核对每个成员。

原始目录为 `/tmp/rb-recovery-threshold-20261002`。归档排除可执行文件、重复baseline checkout及大payload；二进制SHA和构建记录保留，baseline可由Git提交恢复。校准/烟雾payload按预定规则在整对内容验证通过后移除，无法再次读取，但其原始验证输出及移除清单仍在；六次取消payload仍在临时目录，归档中的 `archive-excluded-payload.json` 记录实际大小和SHA。档内 `final-tools` 保存测量工具源码；所有绝对路径反映执行现场，不暗示临时目录永久可用。

最终工具43项Python与6次真实取消通过。候选已撤回，因此未执行候选独立性能确认，也未重跑完整Rust；fmt仅原有两处差异。无样本因慢而剔除，没有部署或推送。
