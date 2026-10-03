# 恢复单片读取任务合并首轮宽候选证据（未采纳）

首轮候选未通过固定性能门槛：256 KiB v1/single/corrupt 耗时配对中位 +5.514968%。保留全部400次及6取消证据，不混入后续窄候选统计。

基线为 `cef6867`，证据根目录 `/tmp/rb-recovery-read-20261003`，临时目录不保证永久存在。

- `plan.json`：测量前冻结的400次release对照/烟雾及验收门槛。
- `awake-session.json`：整轮墙钟/单调时钟与休眠事件校验。
- `final-independent-audit.md`：不导入运行器的原始数据、配对统计、源码/二进制、持久化与六取消独立复核。
- `current-binding.json`、`tools-source-sha256.json`：实际测试/测量源码、构建和二进制绑定。基线复用上轮已确认release构建，冻结前逐文件与干净cef6867核对。
- `test-totals.json`：测试计数；原始日志、命令、退出码在压缩包内。
- `implementation-review.md`：取消、缓冲、padding、边界与错误顺序的静态复核。
- `raw-evidence.tar.xz`：全部原始阶段、资源/命令/退出、配对、fixture/checkpoint/retention、tail重解析、六取消、源码bundle、验证日志与所有编排/审计脚本。
- `archive-integrity.json`：归档SHA及每个member的大小/mtime_ns/SHA。归档后重新读取每个member验证。可执行文件、重复源码checkout与6个共1.5GiB取消payload不入Git归档；其指纹/来源和独立校验保留。成功测量payload按计划验证后清理，不声称可重新hash已删除内容。

仅本机macOS prepare后温缓存，未证明冷盘、Debian/Oracle或公网收益。主阶段分割墙钟，read/hash重叠不相加。schema4 worker内阶段与历史async await阶段不同口径。源码bundle含项目源码及fixture，不含第三方依赖镜像；其他构建文件由Git基线提供。未推送、未部署。
