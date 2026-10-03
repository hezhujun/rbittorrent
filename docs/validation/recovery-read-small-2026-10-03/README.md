# 恢复小片读取任务合并的最终候选证据

基线为 `cef6867`，证据根目录 `/tmp/rb-recovery-read-small-20261003`，临时目录不保证永久存在。

应用按torrent声明片长选择路径：`0 < piece_length <= 16 KiB`使用合并blocking读取；较大准入片仍使用原async读取；大于2MiB与异常v1几何仍serial。短末片不会改变模式。独立审计中的performance_accepted字段提供固定门槛结论。

- `plan.json`：测量前固定592次release对照/烟雾。首轮宽候选的400次与失败门槛另存于 ../recovery-read-wide-2026-10-03，不混合统计。
- `awake-session.json`：整轮墙钟/单调时钟与休眠事件校验。
- `final-independent-audit.md`：独立核对原始数据、配对统计、源码/二进制、持久化与六项取消，未导入运行器。
- `current-binding.json`、`tools-source-sha256.json`：最终源码、实际构建、二进制和工具绑定。基线复用上轮已确认release构建，冻结前逐文件与干净cef6867核对。
- `test-totals.json`：最终测试计数；原始日志、命令、退出码另在归档。首次存储测试和后继首次完整库测试的diagnostic off断言失败分别保留为recovery-tests-initial-failure、full-rust-initial-failure；三个测试捕获helper统一为subscriber全局LevelFilter后完整复验。保留强断言，具体注册交错未捕获，不声称已证明唯一根因。首次debug测试链接器警告也保留，不混称最终release警告。
- `implementation-review.md`、`tests-independent-review.md`：实现边界与独立测试复核。
- `raw-evidence.tar.xz`：全部raw阶段、资源/命令/退出、配对、fixture/checkpoint/retention、tail重解析、六取消、source bundles、全部验证日志和编排/审计脚本。
- `archive-integrity.json`：归档SHA与每个member大小/mtime_ns/SHA，归档后逐member重新读取核验。编译二进制、重复baseline checkout与6个共1.5GiB取消payload不入Git包，但指纹/来源及独立内容验证保留。成功测量payload已按计划清理，不声称仍能重hash。

只验证本机macOS prepare后温缓存，不外推更小v1片长的性能、冷盘、Debian/Oracle或公网。read/hash重叠不可相加；blocking worker内阶段与async await阶段口径不同。源码bundle包括项目源码与fixture，不包含第三方依赖镜像；其余构建文件由Git基线提供。未推送、未部署。
