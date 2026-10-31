# v0.4.3 Debian Web 更新（2026-10-31）

发现列表关闭自动轮询，增加独立刷新按钮；手动刷新保留已提交搜索和页码。初次进入、分页、提交搜索及操作完成后的必要读取保持。共享启动恢复状态的轮询没有改变。

Web 发布 v0.4.3，提交 `34d5ee4d2216cd3a9f74e54fb9a802016ed9b5ea`。本地 Web 330 项、类型检查、lint、生产构建及生产代理回归 1 项通过，未重跑 Rust。

在 Debian 指定 work 目录校验源码/产物包和 88 个 Web 文件，启动回环候选验证版本与发现页，再仅切换正式 Web。在线版本 dirty=false、页面、代理健康/匿名 401 和两轮稳定性检查通过，API v0.4.0 及 PID 保持不变。没有修改任务、数据、认证或采集配置。正式账号登录限制沿用前次记录，本次未完成正式登录后的浏览器交互验收。

产物及脚本位于 `/data/repository/user/work/rbittorrent-discovery-manual-20261031`，旧 Web 保留在 `web/dist.042-rollback`。回执见 [validation/deployment-0.4.3](validation/deployment-0.4.3/)。Git 未推送。
